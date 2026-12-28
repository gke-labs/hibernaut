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
	"bytes"
	"context"
	"crypto/tls"
	"crypto/x509"
	"encoding/base64"
	"encoding/binary"
	"encoding/json"
	"fmt"
	"hash/crc32"
	"io"
	"net/http"
	"net/http/httptest"
	"net/url"
	"os"
	"os/exec"
	"path/filepath"
	"sort"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/go-logr/logr"
	admissionv1 "k8s.io/api/admission/v1"
	admissionregistrationv1 "k8s.io/api/admissionregistration/v1"
	appsv1 "k8s.io/api/apps/v1"
	authenticationv1 "k8s.io/api/authentication/v1"
	batchv1 "k8s.io/api/batch/v1"
	corev1 "k8s.io/api/core/v1"
	rbacv1 "k8s.io/api/rbac/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/api/meta"
	"k8s.io/apimachinery/pkg/api/resource"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"k8s.io/apimachinery/pkg/types"
	utilyaml "k8s.io/apimachinery/pkg/util/yaml"
	dynamicfake "k8s.io/client-go/dynamic/fake"
	k8sfake "k8s.io/client-go/kubernetes/fake"
	"k8s.io/client-go/rest"
	k8stesting "k8s.io/client-go/testing"
	"k8s.io/utils/ptr"

	"github.com/ai-dynamo/snapshot/agent/pkg/nsmount"
	"github.com/ai-dynamo/snapshot/api/podcontract"
	"github.com/gke-labs/hibernaut/pkg/events"
	"github.com/gke-labs/hibernaut/pkg/gcsstore"
	"github.com/gke-labs/hibernaut/pkg/internalauth"
	"github.com/gke-labs/hibernaut/pkg/workload"
)

func TestMutatePodConsolidatedEngineAndEntrypointSupport(t *testing.T) {
	scheme := runtime.NewScheme()
	listKinds := map[schema.GroupVersionResource]string{
		hibernautGVR: "HibernautList",
		jobSetGVR:    "JobSetList",
	}
	jsA := &unstructured.Unstructured{
		Object: map[string]interface{}{
			"apiVersion": "jobset.x-k8s.io/v1alpha2",
			"kind":       "JobSet",
			"metadata": map[string]interface{}{
				"name":      "train-part-a",
				"namespace": "default",
				"uid":       "uid-js-part-a",
			},
		},
	}
	jsPost := &unstructured.Unstructured{
		Object: map[string]interface{}{
			"apiVersion": "jobset.x-k8s.io/v1alpha2",
			"kind":       "JobSet",
			"metadata": map[string]interface{}{
				"name":      "train-job-1",
				"namespace": "ml",
				"uid":       "uid-js-job-1",
			},
		},
	}
	jobA := &batchv1.Job{
		ObjectMeta: metav1.ObjectMeta{
			Name:      "train-part-a-trainer-0",
			Namespace: "default",
			UID:       "uid-train-part-a-0",
			OwnerReferences: []metav1.OwnerReference{{
				APIVersion: "jobset.x-k8s.io/v1alpha2", Kind: "JobSet", Name: "train-part-a", UID: "uid-js-part-a", Controller: ptr.To(true), BlockOwnerDeletion: ptr.To(true),
			}},
		},
	}
	jobPost := &batchv1.Job{
		ObjectMeta: metav1.ObjectMeta{
			Name:      "train-job-1-trainer-0",
			Namespace: "ml",
			UID:       "uid-train-job-1-0",
			OwnerReferences: []metav1.OwnerReference{{
				APIVersion: "jobset.x-k8s.io/v1alpha2", Kind: "JobSet", Name: "train-job-1", UID: "uid-js-job-1", Controller: ptr.To(true), BlockOwnerDeletion: ptr.To(true),
			}},
		},
	}
	ctrl := &Controller{
		clientset:  k8sfake.NewSimpleClientset(jobA, jobPost),
		dynClient:  dynamicfake.NewSimpleDynamicClientWithCustomListKinds(scheme, listKinds, jsA, jsPost),
		storageURI: "gs://test-bucket/hibernaut",
		log:        logr.Discard(),
	}

	t.Run("GPU JobSet pod strips deprecated knobs, enables CuInterpose, and sets 180s grace period", func(t *testing.T) {
		pod := corev1.Pod{
			ObjectMeta: metav1.ObjectMeta{
				Namespace: "default",
				Labels: map[string]string{
					"hibernaut.gke.io/enabled":              "true",
					"jobset.sigs.k8s.io/jobset-name":        "train-part-a",
					"jobset.sigs.k8s.io/replicatedjob-name": "trainer",
					"jobset.sigs.k8s.io/job-index":          "0",
				},
				OwnerReferences: []metav1.OwnerReference{{
					APIVersion: "batch/v1", Kind: "Job", Name: "train-part-a-trainer-0", UID: "uid-train-part-a-0", Controller: ptr.To(true), BlockOwnerDeletion: ptr.To(true),
				}},
				Annotations: map[string]string{
					"hibernaut.gke.io/stream-mode":        "tmpfs",
					"hibernaut.gke.io/criu-parallel-mode": "threads",
					"hibernaut.gke.io/cuinterpose":        "disabled",
				},
			},
			Spec: corev1.PodSpec{
				Containers: []corev1.Container{
					{
						Name:  "trainer",
						Image: "pytorch/pytorch:2.5.1",
						Args:  []string{"train.py"},
						Resources: corev1.ResourceRequirements{
							Limits: corev1.ResourceList{
								corev1.ResourceName("nvidia.com/gpu"): resource.MustParse("8"),
							},
						},
					},
				},
			},
		}
		raw, err := json.Marshal(pod)
		if err != nil {
			t.Fatal(err)
		}
		resp := ctrl.mutatePod(context.Background(), &admissionv1.AdmissionRequest{
			Namespace: "default",
			Object:    runtime.RawExtension{Raw: raw},
		})
		if !resp.Allowed || len(resp.Patch) == 0 {
			t.Fatalf("expected non-empty allowed patch, got allowed=%v patchLen=%d", resp.Allowed, len(resp.Patch))
		}
		patchStr := string(resp.Patch)
		if strings.Contains(patchStr, "stream-mode") || strings.Contains(patchStr, "criu-parallel-mode") || strings.Contains(patchStr, `"hibernaut.gke.io/cuinterpose"`) {
			t.Fatalf("deprecated experimental annotations were not stripped: %s", patchStr)
		}
		if !strings.Contains(patchStr, podcontract.CuInterposeAnnotation) {
			t.Fatalf("expected %s annotation in patch: %s", podcontract.CuInterposeAnnotation, patchStr)
		}
		if !strings.Contains(patchStr, `"hibernaut.gke.io/entrypoint-container":"true"`) {
			t.Fatalf("expected entrypoint-container annotation for ENTRYPOINT-only container: %s", patchStr)
		}
		if strings.Contains(patchStr, `"/etc/ld.so.preload"`) {
			t.Fatalf("expected /etc/ld.so.preload SubPath mount NOT to be injected: %s", patchStr)
		}
		if !strings.Contains(patchStr, `"name":"LD_PRELOAD"`) || !strings.Contains(patchStr, podcontract.CuInterposeLibraryPath) {
			t.Fatalf("expected ENTRYPOINT-only GPU container Env to inject LD_PRELOAD=%s: %s", podcontract.CuInterposeLibraryPath, patchStr)
		}
		if !strings.Contains(patchStr, `"path":"/spec/terminationGracePeriodSeconds","value":180`) {
			t.Fatalf("expected terminationGracePeriodSeconds=180 in patch: %s", patchStr)
		}
		if !strings.Contains(patchStr, `sm=train-part-a-trainer-0`) {
			t.Fatalf("expected preStop query parameter sm=train-part-a-trainer-0: %s", patchStr)
		}
	})

	t.Run("preserves user postStart hook on cold start while injecting Hibernaut preStop", func(t *testing.T) {
		pod := corev1.Pod{
			ObjectMeta: metav1.ObjectMeta{
				Namespace: "ml",
				Labels: map[string]string{
					"hibernaut.gke.io/enabled":              "true",
					"jobset.sigs.k8s.io/jobset-name":        "train-job-1",
					"jobset.sigs.k8s.io/replicatedjob-name": "trainer",
					"jobset.sigs.k8s.io/job-index":          "0",
				},
				OwnerReferences: []metav1.OwnerReference{{
					APIVersion: "batch/v1", Kind: "Job", Name: "train-job-1-trainer-0", UID: "uid-train-job-1-0", Controller: ptr.To(true), BlockOwnerDeletion: ptr.To(true),
				}},
			},
			Spec: corev1.PodSpec{
				Containers: []corev1.Container{
					{
						Name:      "trainer",
						Image:     "pytorch/pytorch:2.5.1",
						Resources: corev1.ResourceRequirements{Limits: corev1.ResourceList{"nvidia.com/gpu": resource.MustParse("1")}},
						Lifecycle: &corev1.Lifecycle{
							PostStart: &corev1.LifecycleHandler{
								Exec: &corev1.ExecAction{
									Command: []string{"/bin/sh", "-c", "echo ready"},
								},
							},
						},
					},
				},
			},
		}
		raw, err := json.Marshal(pod)
		if err != nil {
			t.Fatal(err)
		}
		resp := ctrl.mutatePod(context.Background(), &admissionv1.AdmissionRequest{
			Namespace: "ml",
			Object:    runtime.RawExtension{Raw: raw},
		})
		patchStr := string(resp.Patch)
		if !strings.Contains(patchStr, `"postStart"`) || !strings.Contains(patchStr, `"echo ready"`) {
			t.Fatalf("expected postStart hook to be preserved on cold start: %s", patchStr)
		}
		if !strings.Contains(patchStr, `"/prestop?`) {
			t.Fatalf("expected Hibernaut preStop hook in patch: %s", patchStr)
		}
	})
}

func TestEvictWorkloadOnStockoutKueueAndFallback(t *testing.T) {
	ctx := context.Background()
	listKinds := map[schema.GroupVersionResource]string{
		hibernautGVR:            "HibernautList",
		jobSetGVR:               "JobSetList",
		kueueWorkloadV1Beta2GVR: "WorkloadList",
		kueueWorkloadV1Beta1GVR: "WorkloadList",
	}

	t.Run("evicts MultiKueue worker Workload via Evicted=True status condition", func(t *testing.T) {
		scheme := runtime.NewScheme()
		sm := &unstructured.Unstructured{
			Object: map[string]interface{}{
				"apiVersion": "hibernaut.gke.io/v1alpha1",
				"kind":       "Hibernaut",
				"metadata": map[string]interface{}{
					"name":      "slurm-job-42-slurmd-0",
					"namespace": "slurm",
				},
				"status": map[string]interface{}{
					"phase":          "Migrating",
					"lastSnapshotID": "snap-slurm-42",
				},
			},
		}
		js := &unstructured.Unstructured{
			Object: map[string]interface{}{
				"apiVersion": "jobset.x-k8s.io/v1alpha2",
				"kind":       "JobSet",
				"metadata": map[string]interface{}{
					"name":      "slurm-job-42",
					"namespace": "slurm",
					"uid":       "uid-js-42",
				},
				"spec": map[string]interface{}{
					"suspend": false,
				},
			},
		}
		wl := &unstructured.Unstructured{
			Object: map[string]interface{}{
				"apiVersion": "kueue.x-k8s.io/v1beta2",
				"kind":       "Workload",
				"metadata": map[string]interface{}{
					"name":       "jobset-slurm-job-42-abcde",
					"namespace":  "slurm",
					"generation": int64(3),
					"ownerReferences": []interface{}{
						map[string]interface{}{
							"apiVersion": "jobset.x-k8s.io/v1alpha2",
							"kind":       "JobSet",
							"name":       "slurm-job-42",
							"uid":        "uid-js-42",
						},
					},
				},
				"status": map[string]interface{}{
					"conditions": []interface{}{
						map[string]interface{}{
							"type":   "Admitted",
							"status": "True",
							"reason": "Admitted",
						},
					},
				},
			},
		}
		dynClient := dynamicfake.NewSimpleDynamicClientWithCustomListKinds(scheme, listKinds, js, wl)
		if _, err := dynClient.Resource(hibernautGVR).Namespace("slurm").Create(ctx, sm, metav1.CreateOptions{}); err != nil {
			t.Fatalf("failed to seed Hibernaut: %v", err)
		}
		ctrl := &Controller{
			clientset: k8sfake.NewSimpleClientset(),
			dynClient: dynClient,
			log:       logr.Discard(),
		}
		dm := desiredMigration{
			Namespace:    "slurm",
			Name:         "slurm-job-42-slurmd-0",
			LogicalKey:   "slurm/slurm-job-42-slurmd-0",
			WorkloadKind: workload.KindJobSet,
			WorkloadName: "slurm-job-42",
			OwnerAPIVer:  "jobset.x-k8s.io/v1alpha2",
			OwnerUID:     types.UID("uid-js-42"),
			CrossCluster: true,
			Labels: map[string]string{
				workload.LabelKueuePrebuiltWorkload: "jobset-slurm-job-42-abcde",
			},
		}
		pod := &corev1.Pod{ObjectMeta: metav1.ObjectMeta{Name: "slurm-job-42-slurmd-0-0-xyz", Namespace: "slurm"}}
		ctrl.evictWorkloadOnStockout(ctx, sm, dm, pod, 5*time.Minute)

		updatedWL, err := dynClient.Resource(kueueWorkloadV1Beta2GVR).Namespace("slurm").Get(ctx, "jobset-slurm-job-42-abcde", metav1.GetOptions{})
		if err != nil {
			t.Fatalf("failed to fetch updated Kueue Workload: %v", err)
		}
		if !isUnstructuredConditionTrue(updatedWL, "Evicted") {
			t.Fatalf("expected Evicted=True on Kueue Workload status, got: %#v", updatedWL.Object["status"])
		}
		if !isUnstructuredConditionTrue(updatedWL, "Admitted") {
			t.Fatalf("expected existing Admitted condition to be preserved on Kueue Workload status")
		}
		rqCount, _, _ := unstructured.NestedInt64(updatedWL.Object, "status", "requeueState", "count")
		rqAt, _, _ := unstructured.NestedString(updatedWL.Object, "status", "requeueState", "requeueAt")
		if rqCount != 1 || rqAt == "" {
			t.Fatalf("expected status.requeueState count=1 and non-empty requeueAt, got count=%d requeueAt=%q", rqCount, rqAt)
		}
		updatedSM, err := dynClient.Resource(hibernautGVR).Namespace("slurm").Get(ctx, "slurm-job-42-slurmd-0", metav1.GetOptions{})
		if err != nil {
			t.Fatalf("failed to fetch updated Hibernaut: %v", err)
		}
		ph, _, _ := unstructured.NestedString(updatedSM.Object, "status", "phase")
		ev, _, _ := unstructured.NestedBool(updatedSM.Object, "status", "kueueEvicted")
		if ph != "Suspended" || !ev {
			t.Fatalf("expected Hibernaut status phase=Suspended kueueEvicted=true, got phase=%q kueueEvicted=%v", ph, ev)
		}
	})

	t.Run("skips raw JobSet spec.suspend=true when no Kueue Workload exists", func(t *testing.T) {
		scheme := runtime.NewScheme()
		sm := &unstructured.Unstructured{
			Object: map[string]interface{}{
				"apiVersion": "hibernaut.gke.io/v1alpha1",
				"kind":       "Hibernaut",
				"metadata": map[string]interface{}{
					"name":      "standalone-js-worker-0",
					"namespace": "default",
				},
				"status": map[string]interface{}{
					"phase": "Migrating",
				},
			},
		}
		js := &unstructured.Unstructured{
			Object: map[string]interface{}{
				"apiVersion": "jobset.x-k8s.io/v1alpha2",
				"kind":       "JobSet",
				"metadata": map[string]interface{}{
					"name":      "standalone-js",
					"namespace": "default",
					"uid":       "uid-standalone",
				},
				"spec": map[string]interface{}{
					"suspend": false,
				},
			},
		}
		dynClient := dynamicfake.NewSimpleDynamicClientWithCustomListKinds(scheme, listKinds, js)
		if _, err := dynClient.Resource(hibernautGVR).Namespace("default").Create(ctx, sm, metav1.CreateOptions{}); err != nil {
			t.Fatalf("failed to seed Hibernaut: %v", err)
		}
		ctrl := &Controller{
			clientset: k8sfake.NewSimpleClientset(),
			dynClient: dynClient,
			log:       logr.Discard(),
		}
		dm := desiredMigration{
			Namespace:    "default",
			Name:         "standalone-js-worker-0",
			WorkloadKind: workload.KindJobSet,
			WorkloadName: "standalone-js",
			OwnerAPIVer:  "jobset.x-k8s.io/v1alpha2",
			OwnerUID:     types.UID("uid-standalone"),
		}
		pod := &corev1.Pod{ObjectMeta: metav1.ObjectMeta{Name: "standalone-js-worker-0-0-abc", Namespace: "default"}}
		ctrl.evictWorkloadOnStockout(ctx, sm, dm, pod, 3*time.Minute)

		updatedJS, err := dynClient.Resource(jobSetGVR).Namespace("default").Get(ctx, "standalone-js", metav1.GetOptions{})
		if err != nil {
			t.Fatalf("failed to fetch updated JobSet: %v", err)
		}
		susp, _, _ := unstructured.NestedBool(updatedJS.Object, "spec", "suspend")
		if susp {
			t.Fatalf("expected non-Kueue JobSet spec.suspend to remain false so workload is never permanently wedged")
		}
		updatedSM, err := dynClient.Resource(hibernautGVR).Namespace("default").Get(ctx, "standalone-js-worker-0", metav1.GetOptions{})
		if err != nil {
			t.Fatalf("failed to fetch Hibernaut: %v", err)
		}
		if gotPhase, _, _ := unstructured.NestedString(updatedSM.Object, "status", "phase"); gotPhase == "Suspended" {
			t.Fatalf("expected non-Kueue Hibernaut phase NOT to enter wedged Suspended state, got %q", gotPhase)
		}
	})
}

func TestMutatePodPendingRestoreDuringSnapshotting(t *testing.T) {
	ctx := context.Background()
	scheme := runtime.NewScheme()
	listKinds := map[schema.GroupVersionResource]string{
		hibernautGVR: "HibernautList",
		jobSetGVR:    "JobSetList",
	}
	sm := &unstructured.Unstructured{
		Object: map[string]interface{}{
			"apiVersion": "hibernaut.gke.io/v1alpha1",
			"kind":       "Hibernaut",
			"metadata": map[string]interface{}{
				"name":      "bench-a3-mega-8g-trainer-0",
				"namespace": "default",
			},
			"spec": map[string]interface{}{
				"fallbackPolicy": "ColdRestart",
			},
			"status": map[string]interface{}{
				"phase":                "Snapshotting",
				"inProgressSnapshotID": "snap-bench-a3-mega-8g-1793200000",
				"currentNode":          "gke-node-old-spot",
			},
		},
	}
	jsBench := &unstructured.Unstructured{
		Object: map[string]interface{}{
			"apiVersion": "jobset.x-k8s.io/v1alpha2",
			"kind":       "JobSet",
			"metadata": map[string]interface{}{
				"name":      "bench-a3-mega-8g",
				"namespace": "default",
				"uid":       "uid-js-bench",
			},
		},
	}
	jobBench := &batchv1.Job{
		ObjectMeta: metav1.ObjectMeta{
			Name:      "bench-a3-mega-8g-trainer-0",
			Namespace: "default",
			UID:       "uid-bench-job-0",
			OwnerReferences: []metav1.OwnerReference{{
				APIVersion: "jobset.x-k8s.io/v1alpha2", Kind: "JobSet", Name: "bench-a3-mega-8g", UID: "uid-js-bench", Controller: ptr.To(true), BlockOwnerDeletion: ptr.To(true),
			}},
		},
	}
	dynClient := dynamicfake.NewSimpleDynamicClientWithCustomListKinds(scheme, listKinds, jsBench)
	if _, err := dynClient.Resource(hibernautGVR).Namespace("default").Create(ctx, sm, metav1.CreateOptions{}); err != nil {
		t.Fatalf("failed to seed Hibernaut: %v", err)
	}
	ctrl := &Controller{
		clientset:  k8sfake.NewSimpleClientset(jobBench),
		dynClient:  dynClient,
		storageURI: "gs://test-bucket/hibernaut",
		log:        logr.Discard(),
	}

	pod := corev1.Pod{
		ObjectMeta: metav1.ObjectMeta{
			Namespace: "default",
			Labels: map[string]string{
				"hibernaut.gke.io/enabled":              "true",
				"jobset.sigs.k8s.io/jobset-name":        "bench-a3-mega-8g",
				"jobset.sigs.k8s.io/replicatedjob-name": "trainer",
				"jobset.sigs.k8s.io/job-index":          "0",
			},
			OwnerReferences: []metav1.OwnerReference{{
				APIVersion: "batch/v1", Kind: "Job", Name: "bench-a3-mega-8g-trainer-0", UID: "uid-bench-job-0", Controller: ptr.To(true), BlockOwnerDeletion: ptr.To(true),
			}},
		},
		Spec: corev1.PodSpec{
			Containers: []corev1.Container{
				{
					Name:    "trainer",
					Image:   "pytorch/pytorch:2.5.1-cuda12.4-cudnn9-runtime",
					Command: []string{"torchrun", "--standalone", "train.py"},
					Resources: corev1.ResourceRequirements{
						Limits: corev1.ResourceList{
							corev1.ResourceName("nvidia.com/gpu"): resource.MustParse("8"),
						},
					},
				},
			},
		},
	}
	raw, err := json.Marshal(pod)
	if err != nil {
		t.Fatal(err)
	}
	start := time.Now()
	resp := ctrl.mutatePod(ctx, &admissionv1.AdmissionRequest{
		Namespace: "default",
		Object:    runtime.RawExtension{Raw: raw},
	})
	elapsed := time.Since(start)
	if elapsed > 2*time.Second {
		t.Fatalf("expected immediate webhook admission (<2s) during Snapshotting, took %s", elapsed)
	}
	if !resp.Allowed || len(resp.Patch) == 0 {
		t.Fatalf("expected allowed non-empty patch, got allowed=%v patchLen=%d", resp.Allowed, len(resp.Patch))
	}
	patchStr := string(resp.Patch)
	if !strings.Contains(patchStr, `"hibernaut.gke.io/restore-from":"pending:snap-bench-a3-mega-8g-1793200000"`) {
		t.Fatalf("expected pending restore-from annotation in patch, got: %s", patchStr)
	}
	if !strings.Contains(patchStr, `"/snapshot-control/snapshot-restore-proxy"`) {
		t.Fatalf("expected snapshot-restore-proxy command in replacement pod patch: %s", patchStr)
	}
	if !strings.Contains(patchStr, `"hibernaut-restore-init"`) {
		t.Fatalf("expected hibernaut-restore-init initContainer in replacement pod patch: %s", patchStr)
	}
	if !strings.Contains(patchStr, podcontract.ColdRestartCommandEnv) {
		t.Fatalf("expected %s env var for ColdRestart fallback in replacement pod patch: %s", podcontract.ColdRestartCommandEnv, patchStr)
	}
	if !strings.Contains(patchStr, `"gke-node-old-spot"`) {
		t.Fatalf("expected anti-affinity against currentNode gke-node-old-spot in replacement pod patch: %s", patchStr)
	}
}

func TestIsPodNodeAliveAndStockoutDeferralDuringSnapshotting(t *testing.T) {
	ctx := context.Background()

	shuttingDownNode := &corev1.Node{
		ObjectMeta: metav1.ObjectMeta{Name: "gke-spot-shutting-down"},
		Status: corev1.NodeStatus{
			Conditions: []corev1.NodeCondition{
				{
					Type:    corev1.NodeReady,
					Status:  corev1.ConditionFalse,
					Reason:  "KubeletNotReady",
					Message: "node is shutting down",
				},
			},
		},
	}
	poweredOffNode := &corev1.Node{
		ObjectMeta: metav1.ObjectMeta{Name: "gke-spot-powered-off"},
		Status: corev1.NodeStatus{
			Conditions: []corev1.NodeCondition{
				{
					Type:    corev1.NodeReady,
					Status:  corev1.ConditionUnknown,
					Reason:  "NodeStatusUnknown",
					Message: "Kubelet stopped posting node status.",
				},
			},
		},
	}

	ctrl := &Controller{
		clientset: k8sfake.NewSimpleClientset(shuttingDownNode, poweredOffNode),
		log:       logr.Discard(),
	}

	if !ctrl.isPodNodeAlive(ctx, "gke-spot-shutting-down", 45*time.Second) {
		t.Fatalf("expected node in GracefulNodeShutdown (NodeReady=False, KubeletNotReady) to be treated as alive during preemption checkpoint")
	}
	if ctrl.isPodNodeAlive(ctx, "gke-spot-powered-off", 30*time.Second) {
		t.Fatalf("expected powered-off node (NodeReady=Unknown after 30s) to be treated as dead")
	}
	if ctrl.isPodNodeAlive(ctx, "gke-spot-deleted", 10*time.Second) {
		t.Fatalf("expected deleted node (NotFound after 10s) to be treated as dead")
	}

	// Verify checkStockoutFailover defers Kueue Workload eviction while phase == Snapshotting.
	scheme := runtime.NewScheme()
	listKinds := map[schema.GroupVersionResource]string{
		hibernautGVR:            "HibernautList",
		jobSetGVR:               "JobSetList",
		kueueWorkloadV1Beta2GVR: "WorkloadList",
		kueueWorkloadV1Beta1GVR: "WorkloadList",
	}
	sm := &unstructured.Unstructured{
		Object: map[string]interface{}{
			"apiVersion": "hibernaut.gke.io/v1alpha1",
			"kind":       "Hibernaut",
			"metadata": map[string]interface{}{
				"name":      "bench-a3-mega-8g-trainer-0",
				"namespace": "default",
			},
			"status": map[string]interface{}{
				"phase":                "Snapshotting",
				"inProgressSnapshotID": "snap-123",
			},
		},
	}
	wl := &unstructured.Unstructured{
		Object: map[string]interface{}{
			"apiVersion": "kueue.x-k8s.io/v1beta2",
			"kind":       "Workload",
			"metadata": map[string]interface{}{
				"name":      "jobset-bench-a3-mega-8g-12345",
				"namespace": "default",
			},
			"status": map[string]interface{}{
				"conditions": []interface{}{
					map[string]interface{}{"type": "Admitted", "status": "True"},
				},
			},
		},
	}
	unschedPod := &corev1.Pod{
		ObjectMeta: metav1.ObjectMeta{
			Name:      "bench-a3-mega-8g-trainer-0-0-repl",
			Namespace: "default",
			Labels: map[string]string{
				"hibernaut.gke.io/enabled":              "true",
				"jobset.sigs.k8s.io/jobset-name":        "bench-a3-mega-8g",
				"jobset.sigs.k8s.io/replicatedjob-name": "trainer",
				"jobset.sigs.k8s.io/job-index":          "0",
			},
			OwnerReferences: []metav1.OwnerReference{{
				APIVersion: "batch/v1", Kind: "Job", Name: "bench-a3-mega-8g-trainer-0", UID: "uid-bench-job-0", Controller: ptr.To(true), BlockOwnerDeletion: ptr.To(true),
			}},
		},
		Status: corev1.PodStatus{
			Phase: corev1.PodPending,
			Conditions: []corev1.PodCondition{
				{
					Type:               corev1.PodScheduled,
					Status:             corev1.ConditionFalse,
					Reason:             corev1.PodReasonUnschedulable,
					LastTransitionTime: metav1.NewTime(time.Now().Add(-2 * time.Minute)),
				},
			},
		},
	}
	dynClient := dynamicfake.NewSimpleDynamicClientWithCustomListKinds(scheme, listKinds, wl)
	_, _ = dynClient.Resource(hibernautGVR).Namespace("default").Create(ctx, sm, metav1.CreateOptions{})
	ctrl.clientset = k8sfake.NewSimpleClientset(unschedPod)
	ctrl.dynClient = dynClient
	dm := desiredMigration{
		Namespace:    "default",
		Name:         "bench-a3-mega-8g-trainer-0",
		WorkloadKind: workload.KindJobSet,
		WorkloadName: "bench-a3-mega-8g",
		Annotations: map[string]string{
			workload.AnnotationStockoutEvict: "1m",
		},
		Labels: map[string]string{
			workload.LabelKueuePrebuiltWorkload: "jobset-bench-a3-mega-8g-12345",
		},
	}
	ctrl.checkStockoutFailover(ctx, sm, dm)
	afterSnapWL, _ := dynClient.Resource(kueueWorkloadV1Beta2GVR).Namespace("default").Get(ctx, "jobset-bench-a3-mega-8g-12345", metav1.GetOptions{})
	if isUnstructuredConditionTrue(afterSnapWL, "Evicted") {
		t.Fatalf("must NOT evict Kueue Workload while in-progress preemption snapshot is still streaming")
	}

	// Once snapshot commits (phase=Migrating, inProgressSnapshotID=""), stockout eviction triggers immediately.
	_ = unstructured.SetNestedField(sm.Object, "Migrating", "status", "phase")
	_ = unstructured.SetNestedField(sm.Object, "", "status", "inProgressSnapshotID")
	_ = unstructured.SetNestedField(sm.Object, "snap-123", "status", "lastSnapshotID")
	ctrl.checkStockoutFailover(ctx, sm, dm)
	afterCommitWL, _ := dynClient.Resource(kueueWorkloadV1Beta2GVR).Namespace("default").Get(ctx, "jobset-bench-a3-mega-8g-12345", metav1.GetOptions{})
	if !isUnstructuredConditionTrue(afterCommitWL, "Evicted") {
		t.Fatalf("expected Kueue Workload eviction once phase=Migrating after snapshot commit")
	}
}

func TestMutatePodCarriersForAllAndSnapshotBucketPropagation(t *testing.T) {
	ctx := context.Background()
	scheme := runtime.NewScheme()
	listKinds := map[schema.GroupVersionResource]string{
		hibernautGVR: "HibernautList",
		jobSetGVR:    "JobSetList",
	}
	sm := &unstructured.Unstructured{
		Object: map[string]interface{}{
			"apiVersion": "hibernaut.gke.io/v1alpha1",
			"kind":       "Hibernaut",
			"metadata": map[string]interface{}{
				"name":      "bench-a3-mega-8g-trainer-0",
				"namespace": "default",
				"annotations": map[string]interface{}{
					annUseLocalBucket: "true",
				},
			},
			"status": map[string]interface{}{
				"phase":          "Migrating",
				"lastSnapshotID": "snap-a3-regional-1",
				"snapshotBucket": "example-hibernaut-snapshots-usc1",
			},
		},
	}
	jsBench := &unstructured.Unstructured{
		Object: map[string]interface{}{
			"apiVersion": "jobset.x-k8s.io/v1alpha2",
			"kind":       "JobSet",
			"metadata": map[string]interface{}{
				"name":      "bench-a3-mega-8g",
				"namespace": "default",
				"uid":       "uid-js-bench",
			},
		},
	}
	jobBench := &batchv1.Job{
		ObjectMeta: metav1.ObjectMeta{
			Name:      "bench-a3-mega-8g-trainer-0",
			Namespace: "default",
			UID:       "uid-bench-job-0",
			OwnerReferences: []metav1.OwnerReference{{
				APIVersion: "jobset.x-k8s.io/v1alpha2", Kind: "JobSet", Name: "bench-a3-mega-8g", UID: "uid-js-bench", Controller: ptr.To(true), BlockOwnerDeletion: ptr.To(true),
			}},
		},
	}
	dynClient := dynamicfake.NewSimpleDynamicClientWithCustomListKinds(scheme, listKinds, jsBench)
	if _, err := dynClient.Resource(hibernautGVR).Namespace("default").Create(ctx, sm, metav1.CreateOptions{}); err != nil {
		t.Fatal(err)
	}
	ctrl := &Controller{
		clientset:                 k8sfake.NewSimpleClientset(jobBench),
		dynClient:                 dynClient,
		localBucket:               "example-hibernaut-snapshots-usc1",
		cuInterposeCarriersForAll: true,
		storageURI:                "gs://example-hibernaut-snapshots-us/hibernaut",
		log:                       logr.Discard(),
	}

	makeGPUPod := func(extraAnn map[string]string) corev1.Pod {
		return corev1.Pod{
			ObjectMeta: metav1.ObjectMeta{
				Namespace: "default",
				Labels: map[string]string{
					"hibernaut.gke.io/enabled":              "true",
					"jobset.sigs.k8s.io/jobset-name":        "bench-a3-mega-8g",
					"jobset.sigs.k8s.io/replicatedjob-name": "trainer",
					"jobset.sigs.k8s.io/job-index":          "0",
				},
				OwnerReferences: []metav1.OwnerReference{{
					APIVersion: "batch/v1", Kind: "Job", Name: "bench-a3-mega-8g-trainer-0", UID: "uid-bench-job-0", Controller: ptr.To(true), BlockOwnerDeletion: ptr.To(true),
				}},
				Annotations: extraAnn,
			},
			Spec: corev1.PodSpec{
				Containers: []corev1.Container{
					{
						Name:    "trainer",
						Image:   "pytorch/pytorch:2.5.1-cuda12.4-cudnn9-runtime",
						Command: []string{"torchrun", "train.py"},
						Resources: corev1.ResourceRequirements{
							Limits: corev1.ResourceList{
								corev1.ResourceName("nvidia.com/gpu"): resource.MustParse("8"),
							},
						},
					},
				},
			},
		}
	}

	// 1. Default with cuInterposeCarriersForAll=true injects CUINTERPOSE_CARRIERS_FOR_ALL=1 and snapshot-bucket.
	rawDefault, _ := json.Marshal(makeGPUPod(nil))
	respDefault := ctrl.mutatePod(ctx, &admissionv1.AdmissionRequest{
		Namespace: "default",
		Object:    runtime.RawExtension{Raw: rawDefault},
	})
	patchDefault := string(respDefault.Patch)
	if !strings.Contains(patchDefault, `"name":"CUINTERPOSE_CARRIERS_FOR_ALL","value":"1"`) {
		t.Fatalf("expected CUINTERPOSE_CARRIERS_FOR_ALL=1 in patch, got: %s", patchDefault)
	}
	if !strings.Contains(patchDefault, `"hibernaut.gke.io/snapshot-bucket":"example-hibernaut-snapshots-usc1"`) {
		t.Fatalf("expected snapshot-bucket annotation in patch, got: %s", patchDefault)
	}

	// 2. Per-pod annotation cuinterpose-carriers-for-all=false suppresses CUINTERPOSE_CARRIERS_FOR_ALL=1 for A/B testing.
	rawOptOut, _ := json.Marshal(makeGPUPod(map[string]string{
		annCuInterposeCarriersForAll: "false",
	}))
	respOptOut := ctrl.mutatePod(ctx, &admissionv1.AdmissionRequest{
		Namespace: "default",
		Object:    runtime.RawExtension{Raw: rawOptOut},
	})
	patchOptOut := string(respOptOut.Patch)
	if strings.Contains(patchOptOut, `"CUINTERPOSE_CARRIERS_FOR_ALL"`) {
		t.Fatalf("did not expect CUINTERPOSE_CARRIERS_FOR_ALL when annotation=false, got: %s", patchOptOut)
	}

	_, keptAnns := extractTrackingMetadata(nil, map[string]string{
		annLiveChunkTailing:                     "false",
		"hibernaut.gke.io/sidecar-gpu-carriers": "false",
	})
	if keptAnns[annLiveChunkTailing] != "false" {
		t.Fatalf("expected %s to be preserved in tracking metadata, got %v", annLiveChunkTailing, keptAnns)
	}
	if _, exists := keptAnns["hibernaut.gke.io/sidecar-gpu-carriers"]; exists {
		t.Fatalf("did not expect pruned sidecar-gpu-carriers annotation to be preserved, got %v", keptAnns)
	}
}

func TestSecuritySupplyChainPrestopAndMultiPodGuardrail(t *testing.T) {
	ctx := context.Background()
	scheme := runtime.NewScheme()
	listKinds := map[schema.GroupVersionResource]string{
		hibernautGVR:            "HibernautList",
		jobSetGVR:               "JobSetList",
		pyTorchJobGVR:           "PyTorchJobList",
		kueueWorkloadV1Beta2GVR: "WorkloadList",
		kueueWorkloadV1Beta1GVR: "WorkloadList",
	}

	k8sClient := k8sfake.NewSimpleClientset(&batchv1.Job{
		ObjectMeta: metav1.ObjectMeta{Name: "guaranteed-gpu", Namespace: "default", UID: "uid-guaranteed-gpu"},
	})
	tlsCert1, ca1, prestop1, manifest1, err := ensureSharedControllerSecrets(ctx, k8sClient, "hibernaut-system", "hibernaut-controller")
	if err != nil {
		t.Fatalf("ensureSharedControllerSecrets replica 1 failed: %v", err)
	}
	tlsCert2, ca2, prestop2, manifest2, err := ensureSharedControllerSecrets(ctx, k8sClient, "hibernaut-system", "hibernaut-controller")
	if err != nil {
		t.Fatalf("ensureSharedControllerSecrets replica 2 failed: %v", err)
	}
	if !bytes.Equal(ca1, ca2) || !bytes.Equal(prestop1, prestop2) || !bytes.Equal(manifest1, manifest2) {
		t.Fatalf("expected both HA controller replicas to load identical TLS CA and HMAC keys")
	}
	if len(tlsCert1.Certificate) == 0 || !bytes.Equal(tlsCert1.Certificate[0], tlsCert2.Certificate[0]) {
		t.Fatalf("expected both HA controller replicas to serve identical leaf X509 certificates")
	}

	jsTrainSingle := &unstructured.Unstructured{
		Object: map[string]interface{}{
			"apiVersion": "jobset.x-k8s.io/v1alpha2",
			"kind":       "JobSet",
			"metadata": map[string]interface{}{
				"name":      "train-single",
				"namespace": "default",
				"uid":       "uid-js-train-single",
			},
		},
	}
	jobTrainSingle := &batchv1.Job{
		ObjectMeta: metav1.ObjectMeta{
			Name:      "train-single-trainer-0",
			Namespace: "default",
			UID:       "uid-train-single-0",
			OwnerReferences: []metav1.OwnerReference{{
				APIVersion: "jobset.x-k8s.io/v1alpha2", Kind: "JobSet", Name: "train-single", UID: "uid-js-train-single", Controller: ptr.To(true), BlockOwnerDeletion: ptr.To(true),
			}},
		},
	}
	_, _ = k8sClient.BatchV1().Jobs("default").Create(ctx, jobTrainSingle, metav1.CreateOptions{})
	dynClient := dynamicfake.NewSimpleDynamicClientWithCustomListKinds(scheme, listKinds, jsTrainSingle)
	ctrl := &Controller{
		clientset:           k8sClient,
		dynClient:           dynClient,
		podNamespace:        "hibernaut-system",
		agentServiceAccount: "hibernaut-agent-sa",
		initImage:           "example.pkg.dev/test-project/gke-hibernaut/gke-hibernaut:v0.0.10",
		prestopHMACKey:      prestop1,
		storageURI:          "gs://test-bucket/hibernaut",
		log:                 logr.Discard(),
	}

	t.Run("GPU pod uses gke-hibernaut init image, zero hostPath, RuntimeDefault seccomp, and HMAC prestop header", func(t *testing.T) {
		pod := corev1.Pod{
			ObjectMeta: metav1.ObjectMeta{
				Namespace:    "default",
				GenerateName: "train-single-0-0-",
				Labels: map[string]string{
					"hibernaut.gke.io/enabled":              "true",
					"jobset.sigs.k8s.io/jobset-name":        "train-single",
					"jobset.sigs.k8s.io/replicatedjob-name": "trainer",
					"jobset.sigs.k8s.io/job-index":          "0",
				},
				OwnerReferences: []metav1.OwnerReference{{
					APIVersion: "batch/v1", Kind: "Job", Name: "train-single-trainer-0", UID: "uid-train-single-0", Controller: ptr.To(true), BlockOwnerDeletion: ptr.To(true),
				}},
			},
			Spec: corev1.PodSpec{
				Containers: []corev1.Container{
					{
						Name:    "trainer",
						Image:   "pytorch/pytorch:2.5.1",
						Command: []string{"python3", "train.py"},
						Resources: corev1.ResourceRequirements{
							Limits: corev1.ResourceList{
								corev1.ResourceName("nvidia.com/gpu"): resource.MustParse("8"),
							},
						},
					},
				},
			},
		}
		raw, _ := json.Marshal(pod)
		resp := ctrl.mutatePod(ctx, &admissionv1.AdmissionRequest{
			Namespace: "default",
			Object:    runtime.RawExtension{Raw: raw},
		})
		if !resp.Allowed || len(resp.Patch) == 0 {
			t.Fatalf("expected allowed mutation patch")
		}
		patchStr := string(resp.Patch)
		if strings.Contains(patchStr, "busybox") {
			t.Fatalf("expected zero busybox references in patch: %s", patchStr)
		}
		if strings.Contains(patchStr, "hibernaut-bin") || strings.Contains(patchStr, "/var/lib/hibernaut") || strings.Contains(patchStr, `"hostPath"`) {
			t.Fatalf("expected zero hostPath / hibernaut-bin volumes in patch: %s", patchStr)
		}
		if !strings.Contains(patchStr, internalauth.SeccompProfileRelPath) {
			t.Fatalf("expected %s seccomp profile in patch: %s", internalauth.SeccompProfileRelPath, patchStr)
		}
		if !strings.Contains(patchStr, `"readOnlyRootFilesystem":true`) || !strings.Contains(patchStr, `"runAsNonRoot":true`) {
			t.Fatalf("expected hardened readOnlyRootFilesystem/runAsNonRoot securityContext on initContainer: %s", patchStr)
		}
		if !strings.Contains(patchStr, internalauth.HeaderPrestopToken) || !strings.Contains(patchStr, internalauth.AnnPrestopNonce) {
			t.Fatalf("expected X-Hibernaut-Prestop-Token header and prestop-nonce annotation in patch: %s", patchStr)
		}
	})

	t.Run("rejects customer pod attempting to mount /var/lib/hibernaut hostPath", func(t *testing.T) {
		badPod := corev1.Pod{
			ObjectMeta: metav1.ObjectMeta{
				Namespace: "default",
				Name:      "sneaky-pod",
				Labels:    map[string]string{"hibernaut.gke.io/enabled": "true"},
			},
			Spec: corev1.PodSpec{
				Volumes: []corev1.Volume{
					{
						Name: "loot",
						VolumeSource: corev1.VolumeSource{
							HostPath: &corev1.HostPathVolumeSource{Path: "/var/lib/hibernaut/bin"},
						},
					},
				},
				Containers: []corev1.Container{{Name: "c", Image: "alpine"}},
			},
		}
		raw, _ := json.Marshal(badPod)
		resp := ctrl.mutatePod(ctx, &admissionv1.AdmissionRequest{
			Namespace: "default",
			Object:    runtime.RawExtension{Raw: raw},
		})
		if resp.Allowed {
			t.Fatalf("expected pod mounting /var/lib/hibernaut to be rejected")
		}
	})

	t.Run("multi-pod JobSet and multi-pod Job bypass mutation cleanly and emit MultiNodeUnsupported Warning Event", func(t *testing.T) {
		multiJS := &unstructured.Unstructured{
			Object: map[string]interface{}{
				"apiVersion": "jobset.x-k8s.io/v1alpha2",
				"kind":       "JobSet",
				"metadata": map[string]interface{}{
					"name":      "ddp-2node",
					"namespace": "default",
					"uid":       "uid-ddp-2node",
					"labels": map[string]interface{}{
						"hibernaut.gke.io/enabled": "true",
					},
				},
				"spec": map[string]interface{}{
					"replicatedJobs": []interface{}{
						map[string]interface{}{
							"name":     "workers",
							"replicas": int64(2),
						},
					},
				},
			},
		}
		_, _ = dynClient.Resource(jobSetGVR).Namespace("default").Create(ctx, multiJS, metav1.CreateOptions{})

		multiJob := &batchv1.Job{
			ObjectMeta: metav1.ObjectMeta{
				Name:      "mpi-4node",
				Namespace: "default",
				UID:       "uid-mpi-4node",
				Labels:    map[string]string{"hibernaut.gke.io/enabled": "true"},
			},
			Spec: batchv1.JobSpec{
				Parallelism: ptr.To(int32(4)),
				Completions: ptr.To(int32(4)),
			},
		}
		_, _ = k8sClient.BatchV1().Jobs("default").Create(ctx, multiJob, metav1.CreateOptions{})

		desired, ok, err := ctrl.collectDesiredMigrations(ctx)
		if err != nil || !ok || len(desired) != 0 {
			t.Fatalf("expected multi-pod JobSet and Job to produce 0 Hibernaut migrations, got err=%v ok=%v desired=%v", err, ok, desired)
		}

		pod := corev1.Pod{
			ObjectMeta: metav1.ObjectMeta{
				Name:      "ddp-2node-workers-0-0-abc",
				Namespace: "default",
				Labels: map[string]string{
					"hibernaut.gke.io/enabled":              "true",
					"jobset.sigs.k8s.io/jobset-name":        "ddp-2node",
					"jobset.sigs.k8s.io/replicatedjob-name": "workers",
					"jobset.sigs.k8s.io/job-index":          "0",
				},
				OwnerReferences: []metav1.OwnerReference{{
					APIVersion: "batch/v1", Kind: "Job", Name: "ddp-2node-workers-0", UID: "uid-ddp-2node-0", Controller: ptr.To(true), BlockOwnerDeletion: ptr.To(true),
				}},
			},
			Spec: corev1.PodSpec{
				Containers: []corev1.Container{{Name: "trainer", Image: "pytorch/pytorch:2.5.1"}},
			},
		}
		raw, _ := json.Marshal(pod)
		resp := ctrl.mutatePod(ctx, &admissionv1.AdmissionRequest{
			Namespace: "default",
			Object:    runtime.RawExtension{Raw: raw},
		})
		if !resp.Allowed || !strings.Contains(string(resp.Patch), `"hibernaut.gke.io/bypassed":"true"`) || strings.Contains(string(resp.Patch), "/spec/") || strings.Contains(string(resp.Patch), "/metadata/labels") {
			t.Fatalf("expected multi-pod JobSet pod to be allowed with bypassed=true annotation and zero spec/label mutation, got allowed=%v patch=%s", resp.Allowed, string(resp.Patch))
		}
		evList, _ := k8sClient.CoreV1().Events("default").List(ctx, metav1.ListOptions{})
		foundMultiEvent := false
		for _, ev := range evList.Items {
			if ev.Reason == events.ReasonMultiNodeUnsupported {
				foundMultiEvent = true
				break
			}
		}
		if !foundMultiEvent {
			t.Fatalf("expected Warning Event with reason=%s, got events=%+v", events.ReasonMultiNodeUnsupported, evList.Items)
		}
	})

	t.Run("/internal/agent-action enforces TokenReview SA and node ownership", func(t *testing.T) {
		nodeA := &corev1.Node{ObjectMeta: metav1.ObjectMeta{Name: "node-a"}}
		nodeB := &corev1.Node{ObjectMeta: metav1.ObjectMeta{Name: "node-b"}}
		podOnA := &corev1.Pod{
			ObjectMeta: metav1.ObjectMeta{
				Name:      "job-a-0",
				Namespace: "default",
				UID:       "uid-pod-a",
				Labels:    map[string]string{"hibernaut.gke.io/enabled": "true"},
				OwnerReferences: []metav1.OwnerReference{
					{APIVersion: "batch/v1", Kind: "Job", Name: "job-a", UID: "uid-job"},
				},
			},
			Spec: corev1.PodSpec{NodeName: "node-a"},
		}
		podOnB := &corev1.Pod{
			ObjectMeta: metav1.ObjectMeta{
				Name:      "job-b-0",
				Namespace: "default",
				UID:       "uid-pod-b",
				Labels:    map[string]string{"hibernaut.gke.io/enabled": "true"},
			},
			Spec: corev1.PodSpec{NodeName: "node-b"},
		}
		trClient := k8sfake.NewSimpleClientset(nodeA, nodeB, podOnA, podOnB)
		trClient.PrependReactor("create", "tokenreviews", func(action k8stesting.Action) (bool, runtime.Object, error) {
			createAct := action.(k8stesting.CreateAction)
			tr := createAct.GetObject().(*authenticationv1.TokenReview)
			if tr.Spec.Token == "valid-node-a-token" {
				tr.Status = authenticationv1.TokenReviewStatus{
					Authenticated: true,
					User: authenticationv1.UserInfo{
						Username: "system:serviceaccount:hibernaut-system:hibernaut-agent-sa",
						Extra: map[string]authenticationv1.ExtraValue{
							"authentication.kubernetes.io/node-name": {"node-a"},
						},
					},
				}
			} else {
				tr.Status = authenticationv1.TokenReviewStatus{Authenticated: false, Error: "invalid token"}
			}
			return true, tr, nil
		})
		proxyCtrl := &Controller{
			clientset:           trClient,
			dynClient:           dynClient,
			podNamespace:        "hibernaut-system",
			agentServiceAccount: "hibernaut-agent-sa",
			log:                 logr.Discard(),
		}

		callAction := func(token string, payload internalauth.AgentActionRequest) int {
			b, _ := json.Marshal(payload)
			req := httptest.NewRequest(http.MethodPost, internalauth.AgentActionPath, bytes.NewReader(b))
			if token != "" {
				req.Header.Set("Authorization", "Bearer "+token)
			}
			rec := httptest.NewRecorder()
			proxyCtrl.handleAgentAction(rec, req)
			return rec.Code
		}

		// 1. Node A agent cordons node-a -> 200 OK.
		if code := callAction("valid-node-a-token", internalauth.AgentActionRequest{
			Action:     internalauth.ActionCordonNode,
			NodeName:   "node-a",
			Preempting: true,
		}); code != http.StatusOK {
			t.Fatalf("expected 200 OK cordoning own node-a, got %d", code)
		}
		updatedNodeA, _ := trClient.CoreV1().Nodes().Get(ctx, "node-a", metav1.GetOptions{})
		if !updatedNodeA.Spec.Unschedulable {
			t.Fatalf("expected node-a to be cordoned")
		}

		// 2. Node A agent tries to cordon node-b -> 403 Forbidden!
		if code := callAction("valid-node-a-token", internalauth.AgentActionRequest{
			Action:   internalauth.ActionCordonNode,
			NodeName: "node-b",
		}); code != http.StatusForbidden {
			t.Fatalf("expected 403 Forbidden cordoning foreign node-b, got %d", code)
		}

		// 3. Node A agent tries to disown pod scheduled on node-b (even while claiming NodeName: node-a) -> 403 Forbidden!
		if code := callAction("valid-node-a-token", internalauth.AgentActionRequest{
			Action:         internalauth.ActionDisownAndDeletePod,
			NodeName:       "node-a",
			PodNamespace:   "default",
			PodName:        "job-b-0",
			ExpectedPodUID: "uid-pod-b",
		}); code != http.StatusForbidden {
			t.Fatalf("expected 403 Forbidden disowning pod scheduled on node-b, got %d", code)
		}

		// 4. Node A agent disowns its own pod on node-a -> 200 OK.
		if code := callAction("valid-node-a-token", internalauth.AgentActionRequest{
			Action:         internalauth.ActionDisownPod,
			NodeName:       "node-a",
			PodNamespace:   "default",
			PodName:        "job-a-0",
			ExpectedPodUID: "uid-pod-a",
		}); code != http.StatusOK {
			t.Fatalf("expected 200 OK disowning own pod on node-a, got %d", code)
		}
		updatedPodA, _ := trClient.CoreV1().Pods("default").Get(ctx, "job-a-0", metav1.GetOptions{})
		if len(updatedPodA.OwnerReferences) != 0 {
			t.Fatalf("expected OwnerReferences to be stripped on job-a-0")
		}
	})
}

func TestResolveRequireManifestHMACAndSharedSecretEnvOverride(t *testing.T) {
	t.Run("GCS_REQUIRE_SIGNED_MANIFESTS defaults to true and honours explicit overrides", func(t *testing.T) {
		t.Setenv("HIBERNAUT_REQUIRE_MANIFEST_HMAC", "")
		t.Setenv("GCS_REQUIRE_SIGNED_MANIFESTS", "")
		if !resolveRequireManifestHMAC() {
			t.Fatalf("expected resolveRequireManifestHMAC() == true by default when env vars are unset")
		}
		t.Setenv("GCS_REQUIRE_SIGNED_MANIFESTS", "true")
		if !resolveRequireManifestHMAC() {
			t.Fatalf("expected resolveRequireManifestHMAC() == true when GCS_REQUIRE_SIGNED_MANIFESTS=true")
		}
		t.Setenv("GCS_REQUIRE_SIGNED_MANIFESTS", "false")
		if resolveRequireManifestHMAC() {
			t.Fatalf("expected resolveRequireManifestHMAC() == false when GCS_REQUIRE_SIGNED_MANIFESTS=false")
		}
		t.Setenv("HIBERNAUT_REQUIRE_MANIFEST_HMAC", "true")
		if !resolveRequireManifestHMAC() {
			t.Fatalf("expected HIBERNAUT_REQUIRE_MANIFEST_HMAC=true to override GCS_REQUIRE_SIGNED_MANIFESTS=false")
		}
	})

	t.Run("HIBERNAUT_MANIFEST_HMAC_KEY syncs into hibernaut-internal-auth secret", func(t *testing.T) {
		ctx := context.Background()
		t.Setenv("HIBERNAUT_MANIFEST_HMAC_KEY", "multikueue-shared-hmac-secret-key-2026")
		k8sClient := k8sfake.NewSimpleClientset(&batchv1.Job{
			ObjectMeta: metav1.ObjectMeta{Name: "guaranteed-gpu", Namespace: "default", UID: "uid-guaranteed-gpu"},
		})
		_, _, _, manifestKey, err := ensureSharedControllerSecrets(ctx, k8sClient, "hibernaut-system", "hibernaut-controller")
		if err != nil {
			t.Fatalf("ensureSharedControllerSecrets failed: %v", err)
		}
		if string(manifestKey) != "multikueue-shared-hmac-secret-key-2026" {
			t.Fatalf("expected manifestKey from env, got %q", string(manifestKey))
		}
		sec, err := k8sClient.CoreV1().Secrets("hibernaut-system").Get(ctx, internalauth.InternalAuthSecretName, metav1.GetOptions{})
		if err != nil {
			t.Fatalf("get %s secret: %v", internalauth.InternalAuthSecretName, err)
		}
		if string(sec.Data[internalauth.SecretKeyManifestHMAC]) != "multikueue-shared-hmac-secret-key-2026" {
			t.Fatalf("expected secret %s to match env key, got %q", internalauth.SecretKeyManifestHMAC, string(sec.Data[internalauth.SecretKeyManifestHMAC]))
		}
	})
}

type fakeCtrlGCSObj struct {
	data       []byte
	crc32c     string
	created    time.Time
	generation int64
}

type fakeCtrlGCSServer struct {
	mu          sync.RWMutex
	buckets     map[string]map[string]fakeCtrlGCSObj
	deleteCount int
	nextGen     int64
	// deleteGenMatches records the ifGenerationMatch query of every object DELETE.
	deleteGenMatches []string
	// fault, when set, returns a non-zero HTTP status to inject for a request before it is
	// served (the request, bucket, object name). The request lets a fault target, for
	// example, only metadata reads (no alt=media query) of an object.
	fault func(r *http.Request, bucket, object string) int
	// beforeDelete, when set, runs outside the lock before an object DELETE is evaluated.
	beforeDelete func(bucket, object string)
}

// setFault installs fn as the request fault injector (nil removes it).
func (s *fakeCtrlGCSServer) setFault(fn func(r *http.Request, bucket, object string) int) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.fault = fn
}

// setBeforeDelete installs fn to run before every object DELETE (nil removes it).
func (s *fakeCtrlGCSServer) setBeforeDelete(fn func(bucket, object string)) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.beforeDelete = fn
}

func (s *fakeCtrlGCSServer) injectedFault(r *http.Request, bucket, object string) int {
	s.mu.RLock()
	fn := s.fault
	s.mu.RUnlock()
	if fn == nil {
		return 0
	}
	return fn(r, bucket, object)
}

func newFakeControllerGCS(t *testing.T, bucket, prefix string) (*gcsstore.Client, *fakeCtrlGCSServer) {
	t.Helper()
	t.Setenv("GCE_ACCESS_TOKEN", "fake-unit-test-token")
	castagnoli := crc32.MakeTable(crc32.Castagnoli)
	encCRC := func(v uint32) string {
		var b [4]byte
		binary.BigEndian.PutUint32(b[:], v)
		return base64.StdEncoding.EncodeToString(b[:])
	}

	st := &fakeCtrlGCSServer{
		buckets: make(map[string]map[string]fakeCtrlGCSObj),
	}
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		path := r.URL.EscapedPath()
		if path == "" {
			path = r.URL.Path
		}
		if r.Method == http.MethodPost && strings.HasPrefix(path, "/upload/storage/v1/b/") {
			rest := strings.TrimPrefix(path, "/upload/storage/v1/b/")
			parts := strings.SplitN(rest, "/", 2)
			if len(parts) != 2 || parts[1] != "o" {
				http.Error(w, "bad upload path", http.StatusBadRequest)
				return
			}
			bkt, _ := url.PathUnescape(parts[0])
			name := r.URL.Query().Get("name")
			if code := st.injectedFault(r, bkt, name); code != 0 {
				http.Error(w, "injected fault", code)
				return
			}
			body, err := io.ReadAll(r.Body)
			if err != nil {
				http.Error(w, err.Error(), http.StatusInternalServerError)
				return
			}
			crcB64 := encCRC(crc32.Checksum(body, castagnoli))
			now := time.Now().UTC()
			wantGen := strings.TrimSpace(r.URL.Query().Get("ifGenerationMatch"))
			st.mu.Lock()
			if st.buckets[bkt] == nil {
				st.buckets[bkt] = make(map[string]fakeCtrlGCSObj)
			}
			if wantGen != "" {
				curGen := "0"
				if cur, ok := st.buckets[bkt][name]; ok {
					curGen = strconv.FormatInt(max(cur.generation, 1), 10)
				}
				if curGen != wantGen {
					st.mu.Unlock()
					http.Error(w, "Precondition Failed: generation mismatch", http.StatusPreconditionFailed)
					return
				}
			}
			st.nextGen++
			gen := st.nextGen
			st.buckets[bkt][name] = fakeCtrlGCSObj{data: body, crc32c: crcB64, created: now, generation: gen}
			st.mu.Unlock()
			w.Header().Set("Content-Type", "application/json")
			w.Header().Set("X-Goog-Hash", "crc32c="+crcB64)
			_ = json.NewEncoder(w).Encode(map[string]string{
				"name":        name,
				"bucket":      bkt,
				"size":        strconv.Itoa(len(body)),
				"crc32c":      crcB64,
				"generation":  strconv.FormatInt(gen, 10),
				"timeCreated": now.Format(time.RFC3339Nano),
			})
			return
		}
		if strings.HasPrefix(path, "/storage/v1/b/") {
			rest := strings.TrimPrefix(path, "/storage/v1/b/")
			parts := strings.SplitN(rest, "/o", 2)
			if len(parts) != 2 {
				http.Error(w, "bad storage path", http.StatusBadRequest)
				return
			}
			bkt, _ := url.PathUnescape(parts[0])
			suffix := parts[1]
			if r.Method == http.MethodGet && (suffix == "" || suffix == "/") {
				if code := st.injectedFault(r, bkt, ""); code != 0 {
					http.Error(w, "injected fault", code)
					return
				}
				pfx := r.URL.Query().Get("prefix")
				delim := r.URL.Query().Get("delimiter")
				type item struct {
					Name        string `json:"name"`
					Size        string `json:"size"`
					CRC32C      string `json:"crc32c"`
					TimeCreated string `json:"timeCreated"`
				}
				var items []item
				prefixSet := make(map[string]bool)
				st.mu.RLock()
				objs := st.buckets[bkt]
				var keys []string
				for k := range objs {
					if strings.HasPrefix(k, pfx) {
						keys = append(keys, k)
					}
				}
				sort.Strings(keys)
				for _, k := range keys {
					o := objs[k]
					if delim != "" {
						rel := strings.TrimPrefix(k, pfx)
						if idx := strings.Index(rel, delim); idx >= 0 {
							prefixSet[pfx+rel[:idx+len(delim)]] = true
							continue
						}
					}
					items = append(items, item{
						Name:        k,
						Size:        strconv.Itoa(len(o.data)),
						CRC32C:      o.crc32c,
						TimeCreated: o.created.Format(time.RFC3339Nano),
					})
				}
				st.mu.RUnlock()
				var prefixes []string
				for p := range prefixSet {
					prefixes = append(prefixes, p)
				}
				sort.Strings(prefixes)
				w.Header().Set("Content-Type", "application/json")
				_ = json.NewEncoder(w).Encode(map[string]any{
					"items":    items,
					"prefixes": prefixes,
				})
				return
			}
			if strings.HasPrefix(suffix, "/") {
				objName, err := url.PathUnescape(strings.TrimPrefix(suffix, "/"))
				if err != nil {
					http.Error(w, err.Error(), http.StatusBadRequest)
					return
				}
				if code := st.injectedFault(r, bkt, objName); code != 0 {
					http.Error(w, "injected fault", code)
					return
				}
				switch r.Method {
				case http.MethodGet:
					st.mu.RLock()
					o, ok := st.buckets[bkt][objName]
					st.mu.RUnlock()
					if !ok {
						http.Error(w, "not found", http.StatusNotFound)
						return
					}
					w.Header().Set("X-Goog-Hash", "crc32c="+o.crc32c)
					if r.URL.Query().Get("alt") == "media" {
						w.WriteHeader(http.StatusOK)
						_, _ = w.Write(o.data)
						return
					}
					w.Header().Set("Content-Type", "application/json")
					_ = json.NewEncoder(w).Encode(map[string]string{
						"name":        objName,
						"bucket":      bkt,
						"size":        strconv.Itoa(len(o.data)),
						"crc32c":      o.crc32c,
						"generation":  strconv.FormatInt(o.generation, 10),
						"timeCreated": o.created.Format(time.RFC3339Nano),
					})
					return
				case http.MethodDelete:
					st.mu.RLock()
					before := st.beforeDelete
					st.mu.RUnlock()
					if before != nil {
						before(bkt, objName)
					}
					wantGen := r.URL.Query().Get("ifGenerationMatch")
					st.mu.Lock()
					st.deleteGenMatches = append(st.deleteGenMatches, wantGen)
					if cur, ok := st.buckets[bkt][objName]; ok && wantGen != "" && strconv.FormatInt(cur.generation, 10) != wantGen {
						st.mu.Unlock()
						http.Error(w, "Precondition Failed: generation mismatch", http.StatusPreconditionFailed)
						return
					}
					st.deleteCount++
					if st.buckets[bkt] != nil {
						delete(st.buckets[bkt], objName)
					}
					st.mu.Unlock()
					w.WriteHeader(http.StatusNoContent)
					return
				}
			}
		}
		http.Error(w, "unhandled route: "+r.Method+" "+path, http.StatusNotFound)
	}))
	t.Cleanup(srv.Close)

	t.Setenv("GCS_REQUIRE_SIGNED_MANIFESTS", "false")
	c := gcsstore.NewClient(bucket, prefix)
	c.BaseURL = srv.URL
	c.ChunkSize = 256 * 1024
	c.Concurrency = 4
	c.DownloadConcurrency = 4
	c.RequireSignedManifests = false
	return c, st
}

func seedCommittedSnapshotInFakeGCS(t *testing.T, client *gcsstore.Client, ns, snapID, containerName string) {
	t.Helper()
	ctx := context.Background()
	tmp := t.TempDir()
	dir, err := nsmount.ResolveArtifactPath(tmp, snapID, containerName)
	if err != nil {
		t.Fatal(err)
	}
	if err := os.MkdirAll(filepath.Join(dir, "checkpoint"), 0o755); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(dir, "manifest.yaml"), []byte("version: v1\nk8s:\n  podName: trainer-0\n"), 0o644); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(dir, "pstree.img"), []byte("pstree-stub"), 0o644); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(dir, "checkpoint", "pages-1.img"), []byte("checkpoint-pages"), 0o644); err != nil {
		t.Fatal(err)
	}
	upClient := client.WithNamespace(ns)
	sess, err := upClient.StartPipelinedUpload(ctx, tmp, snapID, containerName, logr.Discard())
	if err != nil {
		t.Fatalf("StartPipelinedUpload(%s): %v", snapID, err)
	}
	if _, err := sess.Finish(ctx); err != nil {
		t.Fatalf("Finish(%s): %v", snapID, err)
	}
}

func (s *fakeCtrlGCSServer) hasSnapshotIndex(bucket, _, _, snapID, containerName string) bool {
	s.mu.RLock()
	defer s.mu.RUnlock()
	wantSuffix := "/" + snapID + "/" + containerName + "/gcs-index.json"
	for k := range s.buckets[bucket] {
		if strings.HasSuffix(k, wantSuffix) || k == snapID+"/"+containerName+"/gcs-index.json" {
			return true
		}
	}
	return false
}

func TestMutatePodFallbackAndNodeAntiAffinity(t *testing.T) {
	ctx := context.Background()
	scheme := runtime.NewScheme()
	listKinds := map[schema.GroupVersionResource]string{
		hibernautGVR: "HibernautList",
	}
	gcsClient, _ := newFakeControllerGCS(t, "test-bkt", "hibernaut")
	snapN := workload.FormatShardedSnapshotID("train-job-0", time.Unix(1790000100, 0))
	snapNMinus1 := workload.FormatShardedSnapshotID("train-job-0", time.Unix(1790000000, 0))
	seedCommittedSnapshotInFakeGCS(t, gcsClient, "default", snapN, "trainer")
	seedCommittedSnapshotInFakeGCS(t, gcsClient, "default", snapNMinus1, "trainer")

	sm := &unstructured.Unstructured{
		Object: map[string]interface{}{
			"apiVersion": "hibernaut.gke.io/v1alpha1",
			"kind":       "Hibernaut",
			"metadata": map[string]interface{}{
				"name":      "train-job",
				"namespace": "default",
			},
			"status": map[string]interface{}{
				"phase":                    "Migrating",
				"lastSnapshotID":           snapN,
				"snapshotBucket":           "test-bkt",
				"previousSnapshotID":       snapNMinus1,
				"previousSnapshotBucket":   "test-bkt",
				"containerName":            "trainer",
				"failedRestoreNodes":       []interface{}{"node-transient-1"},
				"incompatibleRestoreNodes": []interface{}{"node-bad-driver-1"},
			},
		},
	}
	dynClient := dynamicfake.NewSimpleDynamicClientWithCustomListKinds(scheme, listKinds, sm)
	ctrl := &Controller{
		clientset: k8sfake.NewSimpleClientset(&batchv1.Job{
			ObjectMeta: metav1.ObjectMeta{Name: "train-job", Namespace: "default", UID: "uid-train-job"},
		}),
		dynClient:   dynClient,
		gcsClient:   gcsClient,
		localBucket: "test-bkt",
		storageURI:  "gs://test-bkt/hibernaut",
		log:         logr.Discard(),
	}

	makePodRaw := func() []byte {
		pod := corev1.Pod{
			ObjectMeta: metav1.ObjectMeta{
				Name:      "train-job-repl",
				Namespace: "default",
				Labels: map[string]string{
					"hibernaut.gke.io/enabled":     "true",
					"batch.kubernetes.io/job-name": "train-job",
				},
				OwnerReferences: []metav1.OwnerReference{{
					APIVersion: "batch/v1", Kind: "Job", Name: "train-job", UID: "uid-train-job", Controller: ptr.To(true), BlockOwnerDeletion: ptr.To(true),
				}},
			},
			Spec: corev1.PodSpec{
				Containers: []corev1.Container{
					{
						Name:    "trainer",
						Image:   "pytorch/pytorch:2.5.1",
						Command: []string{"python", "train.py"},
						Resources: corev1.ResourceRequirements{
							Limits: corev1.ResourceList{
								"nvidia.com/gpu": resource.MustParse("1"),
							},
						},
					},
				},
			},
		}
		b, err := json.Marshal(pod)
		if err != nil {
			t.Fatal(err)
		}
		return b
	}

	// 1. Default restore uses lastSnapshotID (N), preferred anti-affinity for failedRestoreNodes,
	//    and required anti-affinity ONLY for incompatibleRestoreNodes.
	respN := ctrl.mutatePod(ctx, &admissionv1.AdmissionRequest{
		Namespace: "default",
		Object:    runtime.RawExtension{Raw: makePodRaw()},
	})
	patchN := string(respN.Patch)
	if !strings.Contains(patchN, snapN) {
		t.Fatalf("expected mutatePod to inject lastSnapshotID %s, got patch: %s", snapN, patchN)
	}
	if !strings.Contains(patchN, "preferredDuringSchedulingIgnoredDuringExecution") || !strings.Contains(patchN, "node-transient-1") {
		t.Fatalf("expected preferred node anti-affinity for failedRestoreNodes, got patch: %s", patchN)
	}
	if !strings.Contains(patchN, "requiredDuringSchedulingIgnoredDuringExecution") || !strings.Contains(patchN, "node-bad-driver-1") {
		t.Fatalf("expected required node anti-affinity for incompatibleRestoreNodes during restore, got patch: %s", patchN)
	}

	// 2. When status.restoreTargetSnapshotID == N-1, mutatePod injects N-1 instead of N.
	curSM, _ := dynClient.Resource(hibernautGVR).Namespace("default").Get(ctx, "train-job", metav1.GetOptions{})
	_ = unstructured.SetNestedField(curSM.Object, snapNMinus1, "status", "restoreTargetSnapshotID")
	_, _ = dynClient.Resource(hibernautGVR).Namespace("default").UpdateStatus(ctx, curSM, metav1.UpdateOptions{})

	respPrev := ctrl.mutatePod(ctx, &admissionv1.AdmissionRequest{
		Namespace: "default",
		Object:    runtime.RawExtension{Raw: makePodRaw()},
	})
	patchPrev := string(respPrev.Patch)
	if !strings.Contains(patchPrev, snapNMinus1) || strings.Contains(patchPrev, snapN) {
		t.Fatalf("expected mutatePod to inject restoreTargetSnapshotID %s (not %s), got patch: %s", snapNMinus1, snapN, patchPrev)
	}

	// 3. When status.exhaustedSnapshotID == lastSnapshotID (ColdRestart fallback with N and N-1 still preserved on status!),
	//    mutatePod omits restore-from (step-0 mode with cuinterpose-launch) and omits required anti-affinity for incompatibleRestoreNodes.
	curSM, _ = dynClient.Resource(hibernautGVR).Namespace("default").Get(ctx, "train-job", metav1.GetOptions{})
	_ = unstructured.SetNestedField(curSM.Object, "", "status", "restoreTargetSnapshotID")
	_ = unstructured.SetNestedField(curSM.Object, snapN, "status", "exhaustedSnapshotID")
	_ = unstructured.SetNestedField(curSM.Object, "Migrating (ColdRestart)", "status", "phase")
	_, _ = dynClient.Resource(hibernautGVR).Namespace("default").UpdateStatus(ctx, curSM, metav1.UpdateOptions{})

	respCold := ctrl.mutatePod(ctx, &admissionv1.AdmissionRequest{
		Namespace: "default",
		Object:    runtime.RawExtension{Raw: makePodRaw()},
	})
	patchCold := string(respCold.Patch)
	if strings.Contains(patchCold, "restore-from") || strings.Contains(patchCold, "snapshot-restore-proxy") {
		t.Fatalf("expected exhaustedSnapshotID==lastSnapshotID to boot step-0 ColdRestart without restore-from, got patch: %s", patchCold)
	}
	if !strings.Contains(patchCold, podcontract.CuInterposeLauncherPath) {
		t.Fatalf("expected step-0 ColdRestart GPU pod to wrap with %s, got patch: %s", podcontract.CuInterposeLauncherPath, patchCold)
	}
	if strings.Contains(patchCold, "node-bad-driver-1") || strings.Contains(patchCold, "requiredDuringSchedulingIgnoredDuringExecution") {
		t.Fatalf("expected step-0 ColdRestart pod NOT to carry snapshot-specific incompatibleRestoreNodes hard anti-affinity, got patch: %s", patchCold)
	}
	if !strings.Contains(patchCold, "preferredDuringSchedulingIgnoredDuringExecution") || !strings.Contains(patchCold, "node-transient-1") {
		t.Fatalf("expected preferred anti-affinity for failedRestoreNodes to remain soft, got patch: %s", patchCold)
	}
}

func TestFailedSnapshotTTLAndActiveRestoreLease(t *testing.T) {
	ctx := context.Background()
	scheme := runtime.NewScheme()
	listKinds := map[schema.GroupVersionResource]string{
		hibernautGVR: "HibernautList",
	}
	gcsClient, gcsSrv := newFakeControllerGCS(t, "test-bkt", "hibernaut")
	baseNow := time.Unix(1790010000, 0).UTC()
	curNow := baseNow

	// Use snap-* IDs with embedded epoch timestamps older than orphan grace so sweepOrphanSnapshots exercises TTL protection directly.
	snapActivePrev := "snap-lease-prev-1790001000"
	snapLatest := "snap-lease-latest-1790002000"
	snapFailedN := "snap-failed-n-1790003000"
	snapFailedPrev := "snap-failed-prev-1790002500"

	for _, id := range []string{snapActivePrev, snapLatest, snapFailedN, snapFailedPrev} {
		seedCommittedSnapshotInFakeGCS(t, gcsClient, "default", id, "trainer")
	}

	smLease := &unstructured.Unstructured{
		Object: map[string]interface{}{
			"apiVersion": "hibernaut.gke.io/v1alpha1",
			"kind":       "Hibernaut",
			"metadata": map[string]interface{}{
				"name":       "lease-job",
				"namespace":  "default",
				"finalizers": []interface{}{gcFinalizer},
			},
			"spec": map[string]interface{}{
				"workloadKind": "Job",
				"workloadName": "lease-job",
				"logicalKey":   "default/lease-job",
			},
			"status": map[string]interface{}{
				"phase":                   "Resumed",
				"lastSnapshotID":          snapLatest,
				"snapshotBucket":          "test-bkt",
				"previousSnapshotID":      snapActivePrev,
				"previousSnapshotBucket":  "test-bkt",
				"containerName":           "trainer",
				"activeRestoreSnapshotID": snapActivePrev,
				"activeRestoreStartedAt":  baseNow.Add(-5 * time.Minute).Format(time.RFC3339),
			},
		},
	}

	smFailed := &unstructured.Unstructured{
		Object: map[string]interface{}{
			"apiVersion": "hibernaut.gke.io/v1alpha1",
			"kind":       "Hibernaut",
			"metadata": map[string]interface{}{
				"name":       "failed-job",
				"namespace":  "default",
				"finalizers": []interface{}{gcFinalizer},
			},
			"spec": map[string]interface{}{
				"workloadKind": "Job",
				"workloadName": "failed-job",
				"logicalKey":   "default/failed-job",
			},
			"status": map[string]interface{}{
				"phase":                  "Failed",
				"lastSnapshotID":         snapFailedN,
				"snapshotBucket":         "test-bkt",
				"previousSnapshotID":     snapFailedPrev,
				"previousSnapshotBucket": "test-bkt",
				"containerName":          "trainer",
				"lastRestoreFailureTime": baseNow.Add(-1 * time.Hour).Format(time.RFC3339),
				"lastTransitionTime":     baseNow.Add(-1 * time.Hour).Format(time.RFC3339),
			},
		},
	}

	dynClient := dynamicfake.NewSimpleDynamicClientWithCustomListKinds(scheme, listKinds, smLease, smFailed)
	ctrl := &Controller{
		clientset:         k8sfake.NewSimpleClientset(),
		dynClient:         dynClient,
		gcsClient:         gcsClient,
		localBucket:       "test-bkt",
		failedSnapshotTTL: 24 * time.Hour,
		nowFn:             func() time.Time { return curNow },
		log:               logr.Discard(),
	}

	dmLease := desiredMigration{
		Namespace:    "default",
		Name:         "lease-job",
		LogicalKey:   "default/lease-job",
		WorkloadKind: "Job",
		WorkloadName: "lease-job",
	}

	// While activeRestoreStartedAt is <15m old, superseded N-1 is NOT deleted even in Resumed phase.
	liveLease, _ := dynClient.Resource(hibernautGVR).Namespace("default").Get(ctx, "lease-job", metav1.GetOptions{})
	ctrl.reconcileInterruptedOrSupersededSnapshots(ctx, liveLease, dmLease)
	if !gcsSrv.hasSnapshotIndex("test-bkt", "hibernaut", "default", snapActivePrev, "trainer") {
		t.Fatalf("activeRestoreSnapshotID %s was deleted while restore lease (<15m) was active", snapActivePrev)
	}

	// Advance clock past 15m active-restore lease expiry -> N-1 is now reclaimed cleanly.
	curNow = baseNow.Add(16 * time.Minute)
	liveLease, _ = dynClient.Resource(hibernautGVR).Namespace("default").Get(ctx, "lease-job", metav1.GetOptions{})
	ctrl.reconcileInterruptedOrSupersededSnapshots(ctx, liveLease, dmLease)
	if gcsSrv.hasSnapshotIndex("test-bkt", "hibernaut", "default", snapActivePrev, "trainer") {
		t.Fatalf("expected superseded snapshot %s to be reclaimed after 15m active-restore lease expired", snapActivePrev)
	}

	// Delete failed-job (not in activeMigrations) while within 24h failedSnapshotTTL.
	// Both reconcileHibernautsAndGC AND sweepOrphanSnapshots MUST preserve snapFailedN and snapFailedPrev!
	ctrl.reconcileHibernautsAndGC(ctx, map[string]bool{"default/lease-job": true})
	if !gcsSrv.hasSnapshotIndex("test-bkt", "hibernaut", "default", snapFailedN, "trainer") ||
		!gcsSrv.hasSnapshotIndex("test-bkt", "hibernaut", "default", snapFailedPrev, "trainer") {
		t.Fatalf("failed snapshots were deleted before 24h HIBERNAUT_FAILED_SNAPSHOT_TTL_HOURS expired")
	}

	// Advance clock +25h past lastRestoreFailureTime -> orphan sweeper now reclaims both failed snapshots.
	curNow = baseNow.Add(25 * time.Hour)
	ctrl.reconcileHibernautsAndGC(ctx, map[string]bool{"default/lease-job": true})
	if !ctrl.runOrphanSweeperOnce(ctx, ctrl.leaderTerm.Load()) {
		t.Fatalf("expected decoupled orphan sweeper to run against freshly published refSnapshot")
	}
	if gcsSrv.hasSnapshotIndex("test-bkt", "hibernaut", "default", snapFailedN, "trainer") ||
		gcsSrv.hasSnapshotIndex("test-bkt", "hibernaut", "default", snapFailedPrev, "trainer") {
		t.Fatalf("expected failed snapshots %s and %s to be reclaimed by orphan GC after 24h TTL expired", snapFailedN, snapFailedPrev)
	}
}

func TestTightMemoryLimitAdvisory(t *testing.T) {
	ctx := context.Background()
	scheme := runtime.NewScheme()
	k8sClient := k8sfake.NewSimpleClientset(&batchv1.Job{
		ObjectMeta: metav1.ObjectMeta{Name: "guaranteed-gpu", Namespace: "default", UID: "uid-guaranteed-gpu"},
	})
	ctrl := &Controller{
		clientset:  k8sClient,
		dynClient:  dynamicfake.NewSimpleDynamicClient(scheme),
		storageURI: "gs://test-bucket/hibernaut",
		log:        logr.Discard(),
	}

	// 1. Guaranteed QoS GPU Pod (requests.memory == limits.memory == 64Gi, 1 GPU) ->
	//    Allowed, resources NOT mutated (Guaranteed QoS preserved!), advisory annotation + Warning + Event emitted.
	tightPod := corev1.Pod{
		ObjectMeta: metav1.ObjectMeta{
			Name:      "guaranteed-gpu-0",
			Namespace: "default",
			Labels: map[string]string{
				"hibernaut.gke.io/enabled":     "true",
				"batch.kubernetes.io/job-name": "guaranteed-gpu",
			},
			OwnerReferences: []metav1.OwnerReference{{
				APIVersion: "batch/v1", Kind: "Job", Name: "guaranteed-gpu", UID: "uid-guaranteed-gpu", Controller: ptr.To(true), BlockOwnerDeletion: ptr.To(true),
			}},
		},
		Spec: corev1.PodSpec{
			Containers: []corev1.Container{
				{
					Name:    "trainer",
					Image:   "pytorch/pytorch:2.5.1",
					Command: []string{"python", "train.py"},
					Resources: corev1.ResourceRequirements{
						Requests: corev1.ResourceList{
							corev1.ResourceCPU:    resource.MustParse("8"),
							corev1.ResourceMemory: resource.MustParse("64Gi"),
							"nvidia.com/gpu":      resource.MustParse("1"),
						},
						Limits: corev1.ResourceList{
							corev1.ResourceCPU:    resource.MustParse("8"),
							corev1.ResourceMemory: resource.MustParse("64Gi"),
							"nvidia.com/gpu":      resource.MustParse("1"),
						},
					},
				},
			},
		},
	}
	rawTight, _ := json.Marshal(tightPod)
	resp := ctrl.mutatePod(ctx, &admissionv1.AdmissionRequest{
		Namespace: "default",
		Object:    runtime.RawExtension{Raw: rawTight},
	})
	if !resp.Allowed {
		t.Fatalf("expected tight memory limit pod to be allowed, got allowed=false")
	}
	if len(resp.Warnings) == 0 || !strings.Contains(resp.Warnings[0], "HIBERNAUT_RELAX_MEMCG_ON_EVACUATE") {
		t.Fatalf("expected admission warning mentioning HIBERNAUT_RELAX_MEMCG_ON_EVACUATE, got %v", resp.Warnings)
	}
	patchStr := string(resp.Patch)
	if !strings.Contains(patchStr, "memory-limit-advisory") {
		t.Fatalf("expected hibernaut.gke.io/memory-limit-advisory annotation in patch: %s", patchStr)
	}
	if strings.Contains(patchStr, "/spec/containers/0/resources") {
		t.Fatalf("webhook mutated container resources and broke Guaranteed QoS: %s", patchStr)
	}
	evList, _ := k8sClient.CoreV1().Events("default").List(ctx, metav1.ListOptions{})
	foundEvent := false
	for _, ev := range evList.Items {
		if ev.Reason == reasonTightMemoryLimitAdvisory {
			foundEvent = true
			break
		}
	}
	if !foundEvent {
		t.Fatalf("expected Warning Event with reason=%s, got %+v", reasonTightMemoryLimitAdvisory, evList.Items)
	}

	// 2. GPU Pod with ample headroom (requests=64Gi, limits=128Gi for 1 GPU) -> no advisory.
	amplePod := tightPod.DeepCopy()
	amplePod.Name = "burstable-ample-gpu-0"
	amplePod.Spec.Containers[0].Resources.Limits[corev1.ResourceMemory] = resource.MustParse("128Gi")
	rawAmple, _ := json.Marshal(amplePod)
	respAmple := ctrl.mutatePod(ctx, &admissionv1.AdmissionRequest{
		Namespace: "default",
		Object:    runtime.RawExtension{Raw: rawAmple},
	})
	if len(respAmple.Warnings) != 0 || strings.Contains(string(respAmple.Patch), "memory-limit-advisory") {
		t.Fatalf("expected zero memory-limit advisory for ample headroom pod, got warnings=%v patch=%s", respAmple.Warnings, string(respAmple.Patch))
	}
}

func TestRegionalRestoreBandwidthBudget(t *testing.T) {
	curNow := time.Unix(1790050000, 0).UTC()
	makeSlotPod := func(name, uid, node string, gpus int64) *corev1.Pod {
		return &corev1.Pod{
			ObjectMeta: metav1.ObjectMeta{
				Name:        name,
				Namespace:   "default",
				UID:         types.UID(uid),
				Labels:      map[string]string{labelEnabled: "true"},
				Annotations: map[string]string{annRestoreFrom: "a1b2-snap-" + name},
			},
			Spec: corev1.PodSpec{
				NodeName: node,
				Containers: []corev1.Container{{
					Name: "trainer",
					Resources: corev1.ResourceRequirements{
						Limits: corev1.ResourceList{"nvidia.com/gpu": *resource.NewQuantity(gpus, resource.DecimalSI)},
					},
				}},
			},
			Status: corev1.PodStatus{Phase: corev1.PodPending},
		}
	}
	trClient := k8sfake.NewSimpleClientset(
		makeSlotPod("job-1", "uid-1", "node-1", 8),
		makeSlotPod("job-2", "uid-2", "node-2", 8),
		makeSlotPod("job-3", "uid-3", "node-3", 8),
		makeSlotPod("job-small", "uid-4", "node-4", 1),
		makeSlotPod("job-5", "uid-5", "node-5", 8),
	)
	trClient.PrependReactor("create", "tokenreviews", func(action k8stesting.Action) (bool, runtime.Object, error) {
		tr := action.(k8stesting.CreateAction).GetObject().(*authenticationv1.TokenReview)
		nodeName := strings.TrimPrefix(tr.Spec.Token, "tok-")
		tr.Status = authenticationv1.TokenReviewStatus{
			Authenticated: true,
			User: authenticationv1.UserInfo{
				Username: "system:serviceaccount:hibernaut-system:hibernaut-agent-sa",
				Extra: map[string]authenticationv1.ExtraValue{
					"authentication.kubernetes.io/node-name": {nodeName},
				},
			},
		}
		return true, tr, nil
	})

	ctrl := &Controller{
		clientset:                trClient,
		podNamespace:             "hibernaut-system",
		agentServiceAccount:      "hibernaut-agent-sa",
		regionalEgressBudgetGbps: 200,
		estimatedNodeRestoreGbps: 80,
		restoreSlotLeaseTTL:      180 * time.Second,
		nowFn:                    func() time.Time { return curNow },
		log:                      logr.Discard(),
	}

	callSlot := func(node string, req workload.RestoreSlotRequest) workload.RestoreSlotResponse {
		req.NodeName = node
		b, _ := json.Marshal(req)
		httpReq := httptest.NewRequest(http.MethodPost, internalauth.AgentActionPath, bytes.NewReader(b))
		httpReq.Header.Set("Authorization", "Bearer tok-"+node)
		rec := httptest.NewRecorder()
		ctrl.handleAgentAction(rec, httpReq)
		if rec.Code != http.StatusOK {
			t.Fatalf("expected 200 OK from %s on %s, got %d: %s", req.Action, node, rec.Code, rec.Body.String())
		}
		var out workload.RestoreSlotResponse
		if err := json.Unmarshal(rec.Body.Bytes(), &out); err != nil {
			t.Fatalf("decode RestoreSlotResponse: %v", err)
		}
		return out
	}

	// 1. Two 8-GPU nodes (80 Gbps each = 160 Gbps <= 200 Gbps) are granted immediately.
	r1 := callSlot("node-1", workload.RestoreSlotRequest{
		Action: workload.ActionAcquireRestoreSlot, PodNamespace: "default", PodName: "job-1", PodUID: "uid-1", SnapshotID: "a1b2-snap-1", GPUCount: 8,
	})
	r2 := callSlot("node-2", workload.RestoreSlotRequest{
		Action: workload.ActionAcquireRestoreSlot, PodNamespace: "default", PodName: "job-2", PodUID: "uid-2", SnapshotID: "c3d4-snap-2", GPUCount: 8,
	})
	if !r1.Granted || !r2.Granted || r2.UsedGbps != 160 {
		t.Fatalf("expected first two 8-GPU restores to be granted (used=160), got r1=%+v r2=%+v", r1, r2)
	}

	// 2. Third 8-GPU node (160 + 80 = 240 > 200) is queued with retryAfterMs=2000 and waveActive=true.
	r3 := callSlot("node-3", workload.RestoreSlotRequest{
		Action: workload.ActionAcquireRestoreSlot, PodNamespace: "default", PodName: "job-3", PodUID: "uid-3", SnapshotID: "e5f6-snap-3", GPUCount: 8,
	})
	if r3.Granted || !r3.WaveActive || r3.RetryAfterMs != 2000 {
		t.Fatalf("expected third 8-GPU restore to be queued with waveActive=true retryAfterMs=2000, got %+v", r3)
	}

	// 3. Smaller 1-GPU pod (25 Gbps: 160 + 25 = 185 <= 200) fits in remaining regional budget and is granted!
	rSmall := callSlot("node-4", workload.RestoreSlotRequest{
		Action: workload.ActionAcquireRestoreSlot, PodNamespace: "default", PodName: "job-small", PodUID: "uid-4", SnapshotID: "0123-snap-4", GPUCount: 1,
	})
	if !rSmall.Granted || rSmall.UsedGbps != 185 || rSmall.BudgetGbps != 200 {
		t.Fatalf("expected 1-GPU pod (25 Gbps) to fit within 200 Gbps budget (used=185), got %+v", rSmall)
	}

	// 4. Releasing node-1 frees 80 Gbps (185 - 80 = 105 Gbps), allowing node-3 (80 Gbps -> 185 <= 200) to acquire!
	rel1 := callSlot("node-1", workload.RestoreSlotRequest{
		Action: workload.ActionReleaseRestoreSlot, PodNamespace: "default", PodName: "job-1", PodUID: "uid-1", SnapshotID: "a1b2-snap-1",
	})
	if !rel1.OK || rel1.UsedGbps != 105 {
		t.Fatalf("expected ReleaseRestoreSlot on node-1 to drop usedGbps to 105, got %+v", rel1)
	}
	r3Retry := callSlot("node-3", workload.RestoreSlotRequest{
		Action: workload.ActionAcquireRestoreSlot, PodNamespace: "default", PodName: "job-3", PodUID: "uid-3", SnapshotID: "e5f6-snap-3", GPUCount: 8,
	})
	if !r3Retry.Granted || r3Retry.UsedGbps != 185 {
		t.Fatalf("expected queued node-3 to acquire slot after node-1 release, got %+v", r3Retry)
	}

	// 5. Advancing clock >180s lease TTL automatically expires un-released slots from crashed agents.
	curNow = curNow.Add(181 * time.Second)
	rAfterExpiry := callSlot("node-5", workload.RestoreSlotRequest{
		Action: workload.ActionAcquireRestoreSlot, PodNamespace: "default", PodName: "job-5", PodUID: "uid-5", SnapshotID: "89ab-snap-5", GPUCount: 8,
	})
	if !rAfterExpiry.Granted || rAfterExpiry.UsedGbps != 80 {
		t.Fatalf("expected stale 180s leases to expire and leave only node-5 (80 Gbps), got %+v", rAfterExpiry)
	}
}

func resolveHelmBinaryForTest(t *testing.T) string {
	t.Helper()
	if p, err := exec.LookPath("helm"); err == nil {
		return p
	}
	if home := strings.TrimSpace(os.Getenv("HOME")); home != "" {
		cand := filepath.Join(home, "bin", "helm")
		if info, err := os.Stat(cand); err == nil && !info.IsDir() {
			return cand
		}
	}
	t.Skip("helm binary not found in PATH or $HOME/bin/helm")
	return ""
}

func splitYAMLDocsByKindAndName(rendered string) map[string]string {
	out := make(map[string]string)
	for _, rawDoc := range strings.Split(rendered, "\n---") {
		doc := strings.TrimSpace(rawDoc)
		if doc == "" {
			continue
		}
		var kind, name string
		inMeta := false
		for _, line := range strings.Split(doc, "\n") {
			if strings.HasPrefix(line, "kind:") {
				kind = strings.Trim(strings.TrimSpace(strings.TrimPrefix(line, "kind:")), `"'`)
				inMeta = false
				continue
			}
			if line == "metadata:" {
				inMeta = true
				continue
			}
			if inMeta {
				if len(line) > 0 && line[0] != ' ' && line[0] != '\t' {
					inMeta = false
					continue
				}
				trimmed := strings.TrimSpace(line)
				if strings.HasPrefix(trimmed, "name:") && name == "" {
					name = strings.Trim(strings.TrimSpace(strings.TrimPrefix(trimmed, "name:")), `"'`)
				}
			}
		}
		if kind != "" && name != "" {
			out[kind+"/"+name] = doc
		}
	}
	return out
}

func docHasEnvValue(doc, envName, wantVal string) bool {
	lines := strings.Split(doc, "\n")
	wantNameLine := "- name: " + envName
	wantValLine := fmt.Sprintf("value: %q", wantVal)
	for i := 0; i+1 < len(lines); i++ {
		if strings.TrimSpace(lines[i]) == wantNameLine && strings.TrimSpace(lines[i+1]) == wantValLine {
			return true
		}
	}
	return false
}

func TestHelmValuesAndComputeClassSecondaryBootDisks(t *testing.T) {
	helmBin := resolveHelmBinaryForTest(t)
	chartDir := filepath.Join("..", "..", "deploy", "charts", "gke-hibernaut")

	t.Run("default chart values set GCS_TCP_BUFFER_MIB=0, TMPFS_HUGE_MODE=always, and omit zero-valued overrides and secondaryBootDisks", func(t *testing.T) {
		cmd := exec.Command(helmBin, "template", "gke-hibernaut", chartDir, "--namespace", "hibernaut-system", "--set", "image.repository=example.pkg.dev/test-project/gke-hibernaut/gke-hibernaut", "--set", "image.digest=sha256:0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef", "--set", "gcs.bucket=test-hibernaut-bucket")
		out, err := cmd.CombinedOutput()
		if err != nil {
			t.Fatalf("helm template default failed: %v\n%s", err, string(out))
		}
		docs := splitYAMLDocsByKindAndName(string(out))

		agentDoc := docs["DaemonSet/hibernaut-agent"]
		ctrlDoc := docs["Deployment/hibernaut-controller"]
		h200Doc := docs["ComputeClass/hibernaut-spot-h200"]
		if agentDoc == "" || ctrlDoc == "" || h200Doc == "" {
			t.Fatalf("missing expected rendered resources (got keys=%v)", len(docs))
		}

		// GCS_TCP_BUFFER_MIB defaults to "0" in both agent and controller.
		if !docHasEnvValue(agentDoc, "GCS_TCP_BUFFER_MIB", "0") {
			t.Fatalf("expected GCS_TCP_BUFFER_MIB=\"0\" in hibernaut-agent DaemonSet:\n%s", agentDoc)
		}
		if !docHasEnvValue(ctrlDoc, "GCS_TCP_BUFFER_MIB", "0") {
			t.Fatalf("expected GCS_TCP_BUFFER_MIB=\"0\" in hibernaut-controller Deployment:\n%s", ctrlDoc)
		}

		// TMPFS_HUGE_MODE defaults to "always" in hibernaut-agent DaemonSet.
		if !docHasEnvValue(agentDoc, "TMPFS_HUGE_MODE", "always") {
			t.Fatalf("expected TMPFS_HUGE_MODE=\"always\" in hibernaut-agent DaemonSet:\n%s", agentDoc)
		}

		// Optional 0-default tuning knobs are omitted when 0.
		for _, omittedEnv := range []string{
			"GCS_DOWNLOAD_CONCURRENCY",
			"GCS_MAX_COMPRESSED_INFLIGHT_MIB",
			"HIBERNAUT_CUDA_CHECKPOINT_CONCURRENCY",
		} {
			if strings.Contains(agentDoc, omittedEnv) {
				t.Fatalf("expected %s omitted when 0, found in:\n%s", omittedEnv, agentDoc)
			}
		}

		// NODE-2: Default ComputeClass resources omit secondaryBootDisks and imageStreaming.
		for key, doc := range docs {
			if strings.HasPrefix(key, "ComputeClass/") {
				if strings.Contains(doc, "secondaryBootDisks") || strings.Contains(doc, "imageStreaming") {
					t.Fatalf("expected default %s to omit secondaryBootDisks and imageStreaming:\n%s", key, doc)
				}
			}
		}
	})

	t.Run("non-zero tuning values and global plus per-class secondaryBootDisks render cleanly", func(t *testing.T) {
		cmd := exec.Command(
			helmBin, "template", "gke-hibernaut", chartDir,
			"--namespace", "hibernaut-system",
			"--set", "image.repository=example.pkg.dev/test-project/gke-hibernaut/gke-hibernaut",
			"--set", "image.digest=sha256:0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef",
			"--set", "gcs.bucket=test-hibernaut-bucket",
			"--set", "gcs.downloadConcurrency=160",
			"--set", "gcs.maxCompressedInflightMiB=16384",
			"--set", "agent.cudaCheckpointConcurrency=4",
			"--set", "computeClasses.secondaryBootDisks[0].diskImageName=global-gpu-cache-v1",
			"--set", "computeClasses.secondaryBootDisks[0].project=my-gcp-project",
			"--set", "computeClasses.classOverrides.hibernaut-spot-h200.secondaryBootDisks[0].diskImageName=h200-dedicated-cache-v2",
		)
		out, err := cmd.CombinedOutput()
		if err != nil {
			t.Fatalf("helm template with overrides failed: %v\n%s", err, string(out))
		}
		docs := splitYAMLDocsByKindAndName(string(out))

		agentDoc := docs["DaemonSet/hibernaut-agent"]
		for wantEnv, wantVal := range map[string]string{
			"GCS_DOWNLOAD_CONCURRENCY":              "160",
			"GCS_MAX_COMPRESSED_INFLIGHT_MIB":       "16384",
			"HIBERNAUT_CUDA_CHECKPOINT_CONCURRENCY": "4",
		} {
			if !docHasEnvValue(agentDoc, wantEnv, wantVal) {
				t.Fatalf("expected %s=%q in hibernaut-agent DaemonSet:\n%s", wantEnv, wantVal, agentDoc)
			}
		}

		h200Doc := docs["ComputeClass/hibernaut-spot-h200"]
		if !strings.Contains(h200Doc, "diskImageName: \"h200-dedicated-cache-v2\"") ||
			!strings.Contains(h200Doc, "mode: \"CONTAINER_IMAGE_CACHE\"") ||
			!strings.Contains(h200Doc, "imageStreaming:\n      enabled: true") {
			t.Fatalf("expected per-class secondaryBootDisks + imageStreaming on hibernaut-spot-h200:\n%s", h200Doc)
		}
		if strings.Contains(h200Doc, "global-gpu-cache-v1") {
			t.Fatalf("expected per-class override on hibernaut-spot-h200 to supersede global secondaryBootDisks:\n%s", h200Doc)
		}

		a100Doc := docs["ComputeClass/hibernaut-spot-a100"]
		if !strings.Contains(a100Doc, "diskImageName: \"global-gpu-cache-v1\"") ||
			!strings.Contains(a100Doc, "project: \"my-gcp-project\"") ||
			!strings.Contains(a100Doc, "mode: \"CONTAINER_IMAGE_CACHE\"") ||
			!strings.Contains(a100Doc, "imageStreaming:\n      enabled: true") {
			t.Fatalf("expected global secondaryBootDisks + imageStreaming on hibernaut-spot-a100:\n%s", a100Doc)
		}
	})
}

func extractPatchedPodAnnotations(t *testing.T, patchBytes []byte) map[string]string {
	t.Helper()
	var ops []patchOp
	if err := json.Unmarshal(patchBytes, &ops); err != nil {
		t.Fatalf("unmarshal webhook JSON patch: %v", err)
	}
	for _, op := range ops {
		if op.Path == "/metadata/annotations" {
			raw, err := json.Marshal(op.Value)
			if err != nil {
				t.Fatalf("marshal annotations patch value: %v", err)
			}
			var out map[string]string
			if err := json.Unmarshal(raw, &out); err != nil {
				t.Fatalf("unmarshal annotations map: %v", err)
			}
			return out
		}
	}
	t.Fatalf("no /metadata/annotations op found in patch: %s", string(patchBytes))
	return nil
}

func TestPodAnnotationLockdownAndBucketAllowlist(t *testing.T) {
	ctx := context.Background()
	t.Setenv("GCS_ALLOWED_BUCKETS", "example-hibernaut-snapshots-euw4")

	scheme := runtime.NewScheme()
	listKinds := map[schema.GroupVersionResource]string{
		hibernautGVR: "HibernautList",
	}
	gcsClient, _ := newFakeControllerGCS(t, "example-hibernaut-snapshots-us", "hibernaut")
	snapCommitted := workload.FormatShardedSnapshotID("lockdown-job-0", time.Unix(1790200000, 0))
	seedCommittedSnapshotInFakeGCS(t, gcsClient.WithBucket("example-hibernaut-snapshots-usc1"), "default", snapCommitted, "trainer")

	k8sClient := k8sfake.NewSimpleClientset()
	dynClient := dynamicfake.NewSimpleDynamicClientWithCustomListKinds(scheme, listKinds)
	ctrl := &Controller{
		clientset:      k8sClient,
		dynClient:      dynClient,
		gcsClient:      gcsClient,
		localBucket:    "example-hibernaut-snapshots-usc1",
		storageURI:     "gs://example-hibernaut-snapshots-us/hibernaut",
		prestopHMACKey: []byte("0123456789abcdef0123456789abcdef"),
		log:            logr.Discard(),
	}

	makePodRaw := func(jobName string, anns map[string]string) []byte {
		if _, err := k8sClient.BatchV1().Jobs("default").Get(ctx, jobName, metav1.GetOptions{}); err != nil {
			_, _ = k8sClient.BatchV1().Jobs("default").Create(ctx, &batchv1.Job{
				ObjectMeta: metav1.ObjectMeta{Name: jobName, Namespace: "default", UID: types.UID("uid-" + jobName)},
			}, metav1.CreateOptions{})
		}
		pod := corev1.Pod{
			ObjectMeta: metav1.ObjectMeta{
				Name:        jobName + "-0",
				Namespace:   "default",
				Labels:      map[string]string{"hibernaut.gke.io/enabled": "true", "batch.kubernetes.io/job-name": jobName},
				Annotations: anns,
				OwnerReferences: []metav1.OwnerReference{{
					APIVersion: "batch/v1", Kind: "Job", Name: jobName, UID: types.UID("uid-" + jobName), Controller: ptr.To(true), BlockOwnerDeletion: ptr.To(true),
				}},
			},
			Spec: corev1.PodSpec{
				Containers: []corev1.Container{
					{
						Name:    "trainer",
						Image:   "pytorch/pytorch:2.5.1",
						Command: []string{"python", "train.py"},
						Resources: corev1.ResourceRequirements{
							Limits: corev1.ResourceList{"nvidia.com/gpu": resource.MustParse("1")},
						},
					},
				},
			},
		}
		raw, err := json.Marshal(pod)
		if err != nil {
			t.Fatal(err)
		}
		return raw
	}

	// 1. Spoofed internal/privileged annotations + unallowlisted snapshot-bucket are stripped on CREATE,
	//    while safe allowlisted policy annotations and non-hibernaut annotations are preserved.
	spoofedAnns := map[string]string{
		"user.example.com/custom":                   "keep-me",
		workload.AnnotationFallbackPolicy:           workload.FallbackFail,
		workload.AnnotationWorkloadKey:              "custom-same-ns-key",
		workload.AnnotationCrossCluster:             "true",
		workload.AnnotationPurgeOnDelete:            "true",
		workload.AnnotationStockoutEvict:            "3m",
		workload.AnnotationRelaxMemcgOnEvacuate:     "false",
		annIndependentTasks:                         "true",
		annUseLocalBucket:                           "false",
		annPrestageOnSchedule:                       "false",
		annLiveChunkTailing:                         "false",
		annCriuAutoDedup:                            "false",
		annSnapshotBucket:                           "attacker-exfil-bucket",
		annRestoreFrom:                              "victim-snap-999",
		"hibernaut.gke.io/restored":                 "true",
		"hibernaut.gke.io/disowned-on-preemption":   "true",
		"hibernaut.gke.io/original-migration":       "victim-mig",
		internalauth.AnnPrestopNonce:                "forged-nonce",
		"hibernaut.gke.io/cold-restarted":           "true",
		"hibernaut.gke.io/cold-restart-reason":      "forged",
		"hibernaut.gke.io/trigger-preemption":       "true",
		"hibernaut.gke.io/simulate-compat-mismatch": "gpu_model",
		"hibernaut.gke.io/skip-compat-check":        "true",
		"nvidia.com/snapshot-skip-compat-check":     "true",
		"nvidia.com/restore-from":                   "victim-snap-nvidia",
		"hibernaut.gke.io/kueue-preempted":          "true",
	}
	resp := ctrl.mutatePod(ctx, &admissionv1.AdmissionRequest{
		Operation: admissionv1.Create,
		Namespace: "default",
		Object:    runtime.RawExtension{Raw: makePodRaw("fresh-job", spoofedAnns)},
	})
	if !resp.Allowed {
		t.Fatalf("expected CREATE admission allowed=true")
	}
	patchedAnns := extractPatchedPodAnnotations(t, resp.Patch)
	for _, forbidden := range []string{
		annRestoreFrom,
		annSnapshotBucket,
		"hibernaut.gke.io/restored",
		"hibernaut.gke.io/disowned-on-preemption",
		"hibernaut.gke.io/original-migration",
		"hibernaut.gke.io/cold-restarted",
		"hibernaut.gke.io/cold-restart-reason",
		"hibernaut.gke.io/trigger-preemption",
		"hibernaut.gke.io/simulate-compat-mismatch",
		"hibernaut.gke.io/skip-compat-check",
		"nvidia.com/snapshot-skip-compat-check",
		"nvidia.com/restore-from",
		"hibernaut.gke.io/kueue-preempted",
	} {
		if val, exists := patchedAnns[forbidden]; exists {
			t.Fatalf("privileged/unallowlisted annotation %s=%q survived Pod CREATE", forbidden, val)
		}
	}
	if patchedAnns[internalauth.AnnPrestopNonce] == "forged-nonce" {
		t.Fatalf("forged prestop-nonce survived Pod CREATE")
	}
	if patchedAnns["user.example.com/custom"] != "keep-me" ||
		patchedAnns[workload.AnnotationFallbackPolicy] != workload.FallbackFail ||
		patchedAnns[workload.AnnotationWorkloadKey] != "default/custom-same-ns-key" ||
		patchedAnns[workload.AnnotationCrossCluster] != "true" ||
		patchedAnns[annIndependentTasks] != "true" {
		t.Fatalf("allowlisted policy annotations were not preserved properly: %+v", patchedAnns)
	}

	// 2. User-supplied hibernaut.gke.io/snapshot-bucket is stripped on first-launch CREATE even if
	//    the bucket is listed in GCS_ALLOWED_BUCKETS, emitting a Warning Event and admission warning,
	//    while replacement Pod restore STILL enforces the controller-verified restoreBucket.
	allowPodResp := ctrl.mutatePod(ctx, &admissionv1.AdmissionRequest{
		Operation: admissionv1.Create,
		Namespace: "default",
		Object:    runtime.RawExtension{Raw: makePodRaw("euw4-job", map[string]string{annSnapshotBucket: "example-hibernaut-snapshots-euw4"})},
	})
	allowAnns := extractPatchedPodAnnotations(t, allowPodResp.Patch)
	if allowAnns[annSnapshotBucket] != "" {
		t.Fatalf("expected user-supplied snapshot-bucket to be stripped on first-launch CREATE, got %q", allowAnns[annSnapshotBucket])
	}
	if len(allowPodResp.Warnings) == 0 || !strings.Contains(strings.Join(allowPodResp.Warnings, " "), annSnapshotBucket) {
		t.Fatalf("expected admission warning when stripping user-supplied snapshot-bucket on first launch, got %+v", allowPodResp.Warnings)
	}
	evListBucket, _ := k8sClient.CoreV1().Events("default").List(ctx, metav1.ListOptions{})
	sawBucketIgnoredEvent := false
	for _, ev := range evListBucket.Items {
		if ev.Reason == workload.EventReasonSnapshotBucketNotWritable {
			sawBucketIgnoredEvent = true
			break
		}
	}
	if !sawBucketIgnoredEvent {
		t.Fatalf("expected Warning Event %s when stripping non-writable user-supplied snapshot-bucket, events=%+v", workload.EventReasonSnapshotBucketNotWritable, evListBucket.Items)
	}

	smRestore := &unstructured.Unstructured{
		Object: map[string]interface{}{
			"apiVersion": "hibernaut.gke.io/v1alpha1",
			"kind":       "Hibernaut",
			"metadata":   map[string]interface{}{"name": "lockdown-job", "namespace": "default"},
			"status": map[string]interface{}{
				"phase":          "Migrating",
				"lastSnapshotID": snapCommitted,
				"snapshotBucket": "example-hibernaut-snapshots-usc1",
				"containerName":  "trainer",
			},
		},
	}
	_, _ = dynClient.Resource(hibernautGVR).Namespace("default").Create(ctx, smRestore, metav1.CreateOptions{})
	restoreResp := ctrl.mutatePod(ctx, &admissionv1.AdmissionRequest{
		Operation: admissionv1.Create,
		Namespace: "default",
		Object: runtime.RawExtension{Raw: makePodRaw("lockdown-job", map[string]string{
			annSnapshotBucket: "example-hibernaut-snapshots-euw4",
		})},
	})
	restoreAnns := extractPatchedPodAnnotations(t, restoreResp.Patch)
	if restoreAnns[annRestoreFrom] != snapCommitted || restoreAnns[annSnapshotBucket] != "example-hibernaut-snapshots-usc1" {
		t.Fatalf("expected verified restoreBucket to override incoming user snapshot-bucket, got restore-from=%q bucket=%q",
			restoreAnns[annRestoreFrom], restoreAnns[annSnapshotBucket])
	}

	// 3. Cross-cluster WorkloadState with unallowlisted SnapshotBucket/PreviousSnapshotBucket does not trust attacker buckets.
	snapState := workload.FormatShardedSnapshotID("state-job-0", time.Unix(1790200100, 0))
	seedCommittedSnapshotInFakeGCS(t, gcsClient.WithBucket("attacker-state-bucket"), "default", snapState, "trainer")
	_ = gcsClient.SaveWorkloadState(ctx, gcsstore.WorkloadState{
		LogicalKey:             "default/state-job",
		Namespace:              "default",
		WorkloadKind:           workload.KindJob,
		WorkloadName:           "state-job",
		ContainerName:          "trainer",
		LastSnapshotID:         snapState,
		SnapshotBucket:         "attacker-state-bucket",
		PreviousSnapshotID:     "prev-snap",
		PreviousSnapshotBucket: "attacker-prev-bucket",
		Phase:                  "Suspended",
		UpdatedAt:              time.Now().UTC(),
	})
	hydratedCR, err := ctrl.ensureOrCreateHibernaut(ctx, desiredMigration{
		Namespace:      "default",
		Name:           "state-job",
		LogicalKey:     "default/state-job",
		WorkloadKind:   workload.KindJob,
		WorkloadName:   "state-job",
		FallbackPolicy: workload.FallbackColdRestart,
	})
	if err != nil {
		t.Fatalf("ensureOrCreateHibernaut failed: %v", err)
	}
	hydratedSnap, _, _ := unstructured.NestedString(hydratedCR.Object, "status", "lastSnapshotID")
	hydratedBkt, _, _ := unstructured.NestedString(hydratedCR.Object, "status", "snapshotBucket")
	if hydratedSnap != "" || hydratedBkt == "attacker-state-bucket" {
		t.Fatalf("expected unallowlisted WorkloadState bucket to be rejected, got lastSnapshotID=%q snapshotBucket=%q", hydratedSnap, hydratedBkt)
	}
}

func TestFailClosedGCAndOrphanSweep(t *testing.T) {
	ctx := context.Background()
	scheme := runtime.NewScheme()
	listKinds := map[schema.GroupVersionResource]string{
		hibernautGVR:            "HibernautList",
		jobSetGVR:               "JobSetList",
		pyTorchJobGVR:           "PyTorchJobList",
		kueueWorkloadV1Beta2GVR: "WorkloadList",
		kueueWorkloadV1Beta1GVR: "WorkloadList",
	}
	baseNow := time.Now().UTC().Truncate(time.Second)
	curNow := baseNow

	gcsClient, gcsSrv := newFakeControllerGCS(t, "test-bkt-us", "hibernaut")
	snapCR := fmt.Sprintf("snap-hysteresis-%d", baseNow.Add(-10000*time.Second).Unix())
	snapInProg := fmt.Sprintf("snap-inprog-tail-%d", baseNow.Add(-5000*time.Second).Unix())
	snapCrossRegional := fmt.Sprintf("snap-multikueue-reg-%d", baseNow.Add(-9000*time.Second).Unix())
	snapUnparsable := "snap-custom-manual-checkpoint"
	snapOldOrphan := fmt.Sprintf("snap-true-orphan-%d", baseNow.Add(-20000*time.Second).Unix())

	seedCommittedSnapshotInFakeGCS(t, gcsClient, "default", snapCR, "trainer")
	seedCommittedSnapshotInFakeGCS(t, gcsClient, "default", snapInProg, "trainer")
	seedCommittedSnapshotInFakeGCS(t, gcsClient.WithBucket("test-bkt-usc1"), "default", snapCrossRegional, "trainer")
	seedCommittedSnapshotInFakeGCS(t, gcsClient, "default", snapUnparsable, "trainer")
	seedCommittedSnapshotInFakeGCS(t, gcsClient, "default", snapOldOrphan, "trainer")

	_ = gcsClient.WithBucket("test-bkt-usc1").SaveWorkloadState(ctx, gcsstore.WorkloadState{
		LogicalKey:     "default/multikueue-job",
		Namespace:      "default",
		WorkloadKind:   workload.KindJobSet,
		WorkloadName:   "multikueue-job",
		ContainerName:  "trainer",
		LastSnapshotID: snapCrossRegional,
		SnapshotBucket: "test-bkt-usc1",
		Phase:          "Suspended",
		UpdatedAt:      baseNow,
	})

	delTS := metav1.NewTime(baseNow.Add(-10 * time.Second))
	smHysteresis := &unstructured.Unstructured{
		Object: map[string]interface{}{
			"apiVersion": "hibernaut.gke.io/v1alpha1",
			"kind":       "Hibernaut",
			"metadata": map[string]interface{}{
				"name":       "transient-blip-job",
				"namespace":  "default",
				"finalizers": []interface{}{gcFinalizer},
			},
			"spec": map[string]interface{}{
				"workloadKind": "Job",
				"workloadName": "transient-blip-job",
				"logicalKey":   "default/transient-blip-job",
			},
			"status": map[string]interface{}{
				"phase":          "Completed",
				"lastSnapshotID": snapCR,
				"snapshotBucket": "test-bkt-us",
				"containerName":  "trainer",
			},
		},
	}
	smActiveTail := &unstructured.Unstructured{
		Object: map[string]interface{}{
			"apiVersion": "hibernaut.gke.io/v1alpha1",
			"kind":       "Hibernaut",
			"metadata": map[string]interface{}{
				"name":              "evicted-tail-upload",
				"namespace":         "default",
				"deletionTimestamp": delTS.Format(time.RFC3339),
				"finalizers":        []interface{}{gcFinalizer},
			},
			"spec": map[string]interface{}{
				"workloadKind": "JobSet",
				"workloadName": "evicted-tail-upload",
				"logicalKey":   "default/evicted-tail-upload",
			},
			"status": map[string]interface{}{
				"phase":                "Snapshotting",
				"inProgressSnapshotID": snapInProg,
				"captureDeadline":      baseNow.Add(120 * time.Second).Format(time.RFC3339),
				"containerName":        "trainer",
			},
		},
	}
	// Pod already transitioned to PodFailed after criu dump killed PID 1 while Finish() uploads tail chunks.
	failedSourcePod := &corev1.Pod{
		ObjectMeta: metav1.ObjectMeta{
			Name:      "evicted-tail-upload-0",
			Namespace: "default",
			Annotations: map[string]string{
				"hibernaut.gke.io/original-migration":     "evicted-tail-upload",
				"hibernaut.gke.io/disowned-on-preemption": "true",
			},
		},
		Status: corev1.PodStatus{Phase: corev1.PodFailed},
	}

	k8sClient := k8sfake.NewSimpleClientset(failedSourcePod)
	dynClient := dynamicfake.NewSimpleDynamicClientWithCustomListKinds(scheme, listKinds, smHysteresis, smActiveTail)
	ctrl := &Controller{
		clientset:            k8sClient,
		dynClient:            dynClient,
		gcsClient:            gcsClient,
		localBucket:          "test-bkt-usc1",
		storageURI:           "gs://test-bkt-us/hibernaut",
		orphanSweepGraceSec:  1800,
		missingDesiredPasses: make(map[string]int),
		nowFn:                func() time.Time { return curNow },
		log:                  logr.Discard(),
	}

	// 1. NoMatchError on optional CRDs succeeds with complete=true, whereas transient Job/CRD List error returns complete=false and reconcileWorkloads skips GC.
	failJobs := false
	k8sClient.PrependReactor("list", "jobs", func(k8stesting.Action) (bool, runtime.Object, error) {
		if failJobs {
			return true, nil, apierrors.NewInternalError(fmt.Errorf("apiserver 500 timeout"))
		}
		return false, nil, nil
	})
	noMatchJS := true
	dynClient.PrependReactor("list", "jobsets", func(k8stesting.Action) (bool, runtime.Object, error) {
		if noMatchJS {
			return true, nil, &meta.NoKindMatchError{GroupKind: schema.GroupKind{Group: "jobset.x-k8s.io", Kind: "JobSet"}}
		}
		return false, nil, nil
	})
	if _, complete, err := ctrl.collectDesiredMigrations(ctx); err != nil || !complete {
		t.Fatalf("expected NoMatchError on optional JobSet CRD to be treated as 0 items (complete=true), got complete=%v err=%v", complete, err)
	}
	failJobs = true
	if _, complete, err := ctrl.collectDesiredMigrations(ctx); err == nil || complete {
		t.Fatalf("expected apiserver List error on Jobs to fail closed (complete=false, err!=nil), got complete=%v err=%v", complete, err)
	}
	ctrl.reconcileWorkloads(ctx)
	ctrl.reconcileWorkloads(ctx)
	if _, err := dynClient.Resource(hibernautGVR).Namespace("default").Get(ctx, "transient-blip-job", metav1.GetOptions{}); err != nil {
		t.Fatalf("reconcileWorkloads deleted Hibernaut CR during incomplete List: %v", err)
	}
	failJobs = false
	noMatchJS = false

	// 2. Pod List failure in hasTerminatingPodForMigration fails closed (returns true).
	failPodsList := true
	k8sClient.PrependReactor("list", "pods", func(k8stesting.Action) (bool, runtime.Object, error) {
		if failPodsList {
			return true, nil, apierrors.NewServerTimeout(corev1.Resource("pods"), "list", 2)
		}
		return false, nil, nil
	})
	if !ctrl.hasTerminatingPodForMigration(ctx, "default", "transient-blip-job") {
		t.Fatalf("expected hasTerminatingPodForMigration to fail closed (true) on Pod List error")
	}
	failPodsList = false

	// 3. Pass 1 of reconcileHibernautsAndGC:
	//    - smHysteresis is retained on pass 1 (2-pass hysteresis).
	//    - smActiveTail (DeletionTimestamp!=nil, phase=Snapshotting within captureDeadline+30s) retains finalizer and snapInProg even though pod is PodFailed!
	//    - Orphan sweep preserves snapCrossRegional (referenced via state.json in test-bkt-usc1) and snapUnparsable (no valid timestamp suffix), while deleting snapOldOrphan!
	ctrl.reconcileHibernautsAndGC(ctx, map[string]bool{})
	if !ctrl.runOrphanSweeperOnce(ctx, ctrl.leaderTerm.Load()) {
		t.Fatal("expected decoupled orphan sweeper to run after reconcile published refSnapshot")
	}
	if _, err := dynClient.Resource(hibernautGVR).Namespace("default").Get(ctx, "transient-blip-job", metav1.GetOptions{}); err != nil {
		t.Fatalf("expected 2-pass hysteresis to preserve unreferenced CR on first pass: %v", err)
	}
	if !gcsSrv.hasSnapshotIndex("test-bkt-us", "hibernaut", "default", snapCR, "trainer") {
		t.Fatalf("expected snapCR to remain intact on hysteresis pass 1")
	}
	tailAfterP1, err := dynClient.Resource(hibernautGVR).Namespace("default").Get(ctx, "evicted-tail-upload", metav1.GetOptions{})
	if err != nil || len(tailAfterP1.GetFinalizers()) == 0 {
		t.Fatalf("finalizer stripped from active Snapshotting CR within captureDeadline: err=%v finalizers=%v", err, tailAfterP1.GetFinalizers())
	}
	if !gcsSrv.hasSnapshotIndex("test-bkt-us", "hibernaut", "default", snapInProg, "trainer") {
		t.Fatalf("in-progress snapshot deleted while within captureDeadline+30s")
	}
	if !gcsSrv.hasSnapshotIndex("test-bkt-usc1", "hibernaut", "default", snapCrossRegional, "trainer") {
		t.Fatalf("cross-cluster snapshot in localBucket was deleted by orphan sweep")
	}
	if !gcsSrv.hasSnapshotIndex("test-bkt-us", "hibernaut", "default", snapUnparsable, "trainer") {
		t.Fatalf("unparsable custom snapshot ID was deleted at age 0s by orphan sweep")
	}
	if gcsSrv.hasSnapshotIndex("test-bkt-us", "hibernaut", "default", snapOldOrphan, "trainer") {
		t.Fatalf("expected true old orphan snapshot %s to be reclaimed by orphan sweep", snapOldOrphan)
	}

	// 4. Pass 2 of reconcileHibernautsAndGC: smHysteresis reaches pass 2 and is cleanly garbage-collected,
	//    while smActiveTail is STILL deferred because curNow is still within captureDeadline+30s.
	curNow = baseNow.Add(65 * time.Second)
	ctrl.reconcileHibernautsAndGC(ctx, map[string]bool{})
	if !ctrl.runOrphanSweeperOnce(ctx, ctrl.leaderTerm.Load()) {
		t.Fatal("expected decoupled orphan sweeper to run after reconcile published refSnapshot")
	}
	if _, err := dynClient.Resource(hibernautGVR).Namespace("default").Get(ctx, "transient-blip-job", metav1.GetOptions{}); !apierrors.IsNotFound(err) {
		t.Fatalf("expected unreferenced CR to be deleted on hysteresis pass 2, got err=%v", err)
	}
	if gcsSrv.hasSnapshotIndex("test-bkt-us", "hibernaut", "default", snapCR, "trainer") {
		t.Fatalf("expected snapCR to be deleted when unreferenced Completed CR is garbage-collected on pass 2")
	}
	if !gcsSrv.hasSnapshotIndex("test-bkt-us", "hibernaut", "default", snapInProg, "trainer") {
		t.Fatalf("expected snapInProg to remain protected at +65s (deadline is +120s + 30s buffer)")
	}
}

func TestWatchdogDeadlineCordonCASAndAsyncDelete(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	scheme := runtime.NewScheme()
	listKinds := map[schema.GroupVersionResource]string{
		hibernautGVR: "HibernautList",
	}
	baseNow := time.Unix(1790400000, 0).UTC()
	curNow := baseNow

	gcsClient, gcsSrv := newFakeControllerGCS(t, "test-bkt", "hibernaut")
	snapPrev := "snap-prev-1790390000"
	snapInterrupted := "snap-interrupted-1790395000"
	seedCommittedSnapshotInFakeGCS(t, gcsClient, "default", snapPrev, "trainer")
	// Seed partial uncommitted objects under snapInterrupted using gcsstore's exact namespace prefix,
	// then strip gcs-index.json so resolveCommittedSnapshotContainerAndBucket treats it as uncommitted.
	seedCommittedSnapshotInFakeGCS(t, gcsClient, "default", snapInterrupted, "trainer")
	var partialObjKey string
	gcsSrv.mu.Lock()
	for k := range gcsSrv.buckets["test-bkt"] {
		if strings.Contains(k, "/"+snapInterrupted+"/") {
			if strings.HasSuffix(k, "/gcs-index.json") {
				delete(gcsSrv.buckets["test-bkt"], k)
			} else if partialObjKey == "" {
				partialObjKey = k
			}
		}
	}
	gcsSrv.mu.Unlock()
	if partialObjKey == "" {
		t.Fatalf("expected partial object under %s in fake GCS", snapInterrupted)
	}

	healthyNode := &corev1.Node{
		ObjectMeta: metav1.ObjectMeta{Name: "node-healthy-kueue"},
		Status: corev1.NodeStatus{
			NodeInfo:   corev1.NodeSystemInfo{BootID: "boot-healthy-1"},
			Conditions: []corev1.NodeCondition{{Type: corev1.NodeReady, Status: corev1.ConditionTrue}},
		},
	}
	spotNode := &corev1.Node{
		ObjectMeta: metav1.ObjectMeta{Name: "node-spot-preempt"},
		Status: corev1.NodeStatus{
			NodeInfo:   corev1.NodeSystemInfo{BootID: "boot-old-spot"},
			Conditions: []corev1.NodeCondition{{Type: corev1.NodeReady, Status: corev1.ConditionFalse, Reason: "KubeletNotReady"}},
		},
	}

	smWatchdog := &unstructured.Unstructured{
		Object: map[string]interface{}{
			"apiVersion": "hibernaut.gke.io/v1alpha1",
			"kind":       "Hibernaut",
			"metadata": map[string]interface{}{
				"name":      "watchdog-job",
				"namespace": "default",
			},
			"spec": map[string]interface{}{
				"workloadKind":   "Job",
				"workloadName":   "watchdog-job",
				"logicalKey":     "default/watchdog-job",
				"fallbackPolicy": "ColdRestart",
			},
			"status": map[string]interface{}{
				"phase":                    "Snapshotting",
				"lastSnapshotID":           snapPrev,
				"snapshotBucket":           "test-bkt",
				"inProgressSnapshotID":     snapInterrupted,
				"inProgressSnapshotBucket": "test-bkt",
				"containerName":            "trainer",
				"currentNode":              "node-healthy-kueue",
				"preemptedNode":            "",
				"lastTransitionTime":       baseNow.Format(time.RFC3339),
				"captureDeadline":          baseNow.Add(300 * time.Second).Format(time.RFC3339),
			},
		},
	}

	k8sClient := k8sfake.NewSimpleClientset(healthyNode, spotNode)
	dynClient := dynamicfake.NewSimpleDynamicClientWithCustomListKinds(scheme, listKinds, smWatchdog)
	ctrl := &Controller{
		clientset:   k8sClient,
		dynClient:   dynClient,
		gcsClient:   gcsClient,
		localBucket: "test-bkt",
		storageURI:  "gs://test-bkt/hibernaut",
		nowFn:       func() time.Time { return curNow },
		log:         logr.Discard(),
	}
	ctrl.startAsyncDeleteWorkers(ctx, 2)

	dm := desiredMigration{
		Namespace:      "default",
		Name:           "watchdog-job",
		LogicalKey:     "default/watchdog-job",
		WorkloadKind:   workload.KindJob,
		WorkloadName:   "watchdog-job",
		FallbackPolicy: workload.FallbackColdRestart,
	}

	// 1. At +200s (>155s legacy timeout, but <300s+30s captureDeadline),
	//    watchdog does NOT roll back AND does NOT cordon healthy node-healthy-kueue (preemptedNode=="").
	curNow = baseNow.Add(200 * time.Second)
	liveSM, _ := dynClient.Resource(hibernautGVR).Namespace("default").Get(ctx, "watchdog-job", metav1.GetOptions{})
	ctrl.reconcileInterruptedOrSupersededSnapshots(ctx, liveSM, dm)
	after200, _ := dynClient.Resource(hibernautGVR).Namespace("default").Get(ctx, "watchdog-job", metav1.GetOptions{})
	if ph, _, _ := unstructured.NestedString(after200.Object, "status", "phase"); ph != "Snapshotting" {
		t.Fatalf("watchdog rolled back capture at 200s before 300s+30s captureDeadline (phase=%q)", ph)
	}
	hNode, _ := k8sClient.CoreV1().Nodes().Get(ctx, "node-healthy-kueue", metav1.GetOptions{})
	if hNode.Spec.Unschedulable {
		t.Fatalf("watchdog cordoned healthy non-preempted node during Kueue/API eviction")
	}

	// 2. When currentNode == preemptedNode, watchdog cordons Spot node with reboot-recovery metadata,
	//    and uncordonRecoveredNodes uncordons it after VM reboot changes BootID.
	_ = unstructured.SetNestedField(after200.Object, "node-spot-preempt", "status", "currentNode")
	_ = unstructured.SetNestedField(after200.Object, "node-spot-preempt", "status", "preemptedNode")
	after200, _ = dynClient.Resource(hibernautGVR).Namespace("default").UpdateStatus(ctx, after200, metav1.UpdateOptions{})
	ctrl.reconcileInterruptedOrSupersededSnapshots(ctx, after200, dm)

	sNode, _ := k8sClient.CoreV1().Nodes().Get(ctx, "node-spot-preempt", metav1.GetOptions{})
	if !sNode.Spec.Unschedulable ||
		sNode.Labels["hibernaut.gke.io/preempting"] != "true" ||
		sNode.Annotations["hibernaut.gke.io/preempted-boot-id"] != "boot-old-spot" {
		t.Fatalf("Spot preempted node missing cordon or reboot-recovery metadata: spec=%+v labels=%+v anns=%+v",
			sNode.Spec, sNode.Labels, sNode.Annotations)
	}
	// Same BootID -> remains cordoned; changed BootID -> automatically uncordoned!
	ctrl.uncordonRecoveredNodes(ctx)
	sNodeStill, _ := k8sClient.CoreV1().Nodes().Get(ctx, "node-spot-preempt", metav1.GetOptions{})
	if !sNodeStill.Spec.Unschedulable {
		t.Fatalf("expected node to remain cordoned while BootID has not changed")
	}
	sNodeStill.Status.NodeInfo.BootID = "boot-new-after-preemption"
	_, _ = k8sClient.CoreV1().Nodes().Update(ctx, sNodeStill, metav1.UpdateOptions{})
	// Even after BootID changes, node must remain cordoned until NodeReady == True!
	ctrl.uncordonRecoveredNodes(ctx)
	sNodeNotReady, _ := k8sClient.CoreV1().Nodes().Get(ctx, "node-spot-preempt", metav1.GetOptions{})
	if !sNodeNotReady.Spec.Unschedulable {
		t.Fatalf("expected rebooted node to remain cordoned while NodeReady!= True")
	}
	sNodeNotReady.Status.Conditions = []corev1.NodeCondition{
		{Type: corev1.NodeReady, Status: corev1.ConditionTrue},
	}
	_, _ = k8sClient.CoreV1().Nodes().Update(ctx, sNodeNotReady, metav1.UpdateOptions{})
	ctrl.uncordonRecoveredNodes(ctx)
	sNodeRebooted, _ := k8sClient.CoreV1().Nodes().Get(ctx, "node-spot-preempt", metav1.GetOptions{})
	if sNodeRebooted.Spec.Unschedulable || sNodeRebooted.Labels["hibernaut.gke.io/preempting"] != "" {
		t.Fatalf("expected rebooted Spot node with new BootID and NodeReady=True to be uncordoned cleanly, got unschedulable=%v labels=%+v",
			sNodeRebooted.Spec.Unschedulable, sNodeRebooted.Labels)
	}

	// 3. Past captureDeadline+30s (+335s), inject a 409 Conflict on UpdateStatus first ->
	//    watchdog MUST NOT enqueue/delete snapInterrupted in GCS! Once conflict clears, rollback commits and async worker deletes partial objects.
	curNow = baseNow.Add(335 * time.Second)
	forceConflict := true
	dynClient.PrependReactor("update", "hibernauts", func(action k8stesting.Action) (bool, runtime.Object, error) {
		if forceConflict && action.GetSubresource() == "status" {
			return true, nil, apierrors.NewConflict(schema.GroupResource{Group: "hibernaut.gke.io", Resource: "hibernauts"}, "watchdog-job", fmt.Errorf("concurrent agent commit"))
		}
		return false, nil, nil
	})
	liveConflictSM, _ := dynClient.Resource(hibernautGVR).Namespace("default").Get(ctx, "watchdog-job", metav1.GetOptions{})
	ctrl.reconcileInterruptedOrSupersededSnapshots(ctx, liveConflictSM, dm)
	ctrl.WaitAsyncDeletes()
	gcsSrv.mu.RLock()
	_, existsAfterConflict := gcsSrv.buckets["test-bkt"][partialObjKey]
	gcsSrv.mu.RUnlock()
	if !existsAfterConflict {
		t.Fatalf("watchdog deleted snapshot objects from GCS despite 409 Conflict on UpdateStatus")
	}

	// Clear conflict -> UpdateStatus succeeds and background async delete worker removes partial objects.
	forceConflict = false
	liveRetrySM, _ := dynClient.Resource(hibernautGVR).Namespace("default").Get(ctx, "watchdog-job", metav1.GetOptions{})
	ctrl.reconcileInterruptedOrSupersededSnapshots(ctx, liveRetrySM, dm)
	ctrl.WaitAsyncDeletes()
	rolledSM, _ := dynClient.Resource(hibernautGVR).Namespace("default").Get(ctx, "watchdog-job", metav1.GetOptions{})
	if ph, _, _ := unstructured.NestedString(rolledSM.Object, "status", "phase"); ph != "Migrating" {
		t.Fatalf("expected rollback to Migrating with previous committed snapshot, got phase=%q", ph)
	}
	gcsSrv.mu.RLock()
	_, existsAfterSuccess := gcsSrv.buckets["test-bkt"][partialObjKey]
	gcsSrv.mu.RUnlock()
	if existsAfterSuccess {
		t.Fatalf("expected async delete worker to clean up interrupted partial snapshot objects")
	}
}

func TestDeclarativeFallbackCordonFlexStartPlannedHandoff(t *testing.T) {
	ctx := context.Background()
	now := time.Unix(1797140000, 0).UTC()
	scheme := runtime.NewScheme()
	listKinds := map[schema.GroupVersionResource]string{
		hibernautGVR: "HibernautList",
	}

	makeSM := func(name, node, msg string) *unstructured.Unstructured {
		return &unstructured.Unstructured{
			Object: map[string]interface{}{
				"apiVersion": "hibernaut.gke.io/v1alpha1",
				"kind":       "Hibernaut",
				"metadata":   map[string]interface{}{"name": name, "namespace": "default"},
				"spec": map[string]interface{}{
					"workloadKind":   "Job",
					"workloadName":   name,
					"logicalKey":     "default/" + name,
					"fallbackPolicy": "ColdRestart",
				},
				"status": map[string]interface{}{
					"phase":                "Snapshotting",
					"inProgressSnapshotID": "abcd-snap-" + name,
					"currentNode":          node,
					"preemptedNode":        node,
					"lastTransitionTime":   now.Format(time.RFC3339),
					"captureDeadline":      now.Add(180 * time.Second).Format(time.RFC3339),
					"message":              msg,
				},
			},
		}
	}
	makeDM := func(name string) desiredMigration {
		return desiredMigration{
			Namespace:      "default",
			Name:           name,
			LogicalKey:     "default/" + name,
			WorkloadKind:   workload.KindJob,
			WorkloadName:   name,
			FallbackPolicy: workload.FallbackColdRestart,
		}
	}

	flexNode := &corev1.Node{
		ObjectMeta: metav1.ObjectMeta{Name: "node-flex-planned"},
		Status:     corev1.NodeStatus{NodeInfo: corev1.NodeSystemInfo{BootID: "boot-flex"}},
	}
	spotNode := &corev1.Node{
		ObjectMeta: metav1.ObjectMeta{Name: "node-spot-real"},
		Status:     corev1.NodeStatus{NodeInfo: corev1.NodeSystemInfo{BootID: "boot-spot"}},
	}
	gnsNode := &corev1.Node{
		ObjectMeta: metav1.ObjectMeta{Name: "node-gns-real"},
		Status:     corev1.NodeStatus{NodeInfo: corev1.NodeSystemInfo{BootID: "boot-gns"}},
	}
	priorPreemptAt := "2026-12-13T05:50:00Z"
	alreadyPreemptingNode := &corev1.Node{
		ObjectMeta: metav1.ObjectMeta{
			Name:   "node-flex-already-preempting",
			Labels: map[string]string{"hibernaut.gke.io/preempting": "true"},
			Annotations: map[string]string{
				"hibernaut.gke.io/preempted-at":      priorPreemptAt,
				"hibernaut.gke.io/preempted-boot-id": "boot-concurrent",
			},
		},
		Spec:   corev1.NodeSpec{Unschedulable: true},
		Status: corev1.NodeStatus{NodeInfo: corev1.NodeSystemInfo{BootID: "boot-concurrent"}},
	}

	smFlex := makeSM("flex-a", flexNode.Name, "Eviction/preemption detected (FlexStartPlannedHandoff); snapshotting GPU + CPU state to abcd-snap-flex-a")
	smSpot := makeSM("spot-a", spotNode.Name, "Eviction/preemption detected (GCESpotPreemption); snapshotting GPU + CPU state to abcd-snap-spot-a")
	smGNS := makeSM("gns-a", gnsNode.Name, "Eviction/preemption detected (GracefulNodeShutdown); snapshotting GPU + CPU state to abcd-snap-gns-a")
	smFlexEscalated := makeSM("flex-b-gns", flexNode.Name, "Eviction/preemption detected (GracefulNodeShutdown); snapshotting GPU + CPU state to abcd-snap-flex-b-gns")
	smFlexOnPreempting := makeSM("flex-c", alreadyPreemptingNode.Name, "Eviction/preemption detected (FlexStartPlannedHandoff); snapshotting GPU + CPU state to abcd-snap-flex-c")

	gcsClient, _ := newFakeControllerGCS(t, "test-bkt", "hibernaut")
	k8sClient := k8sfake.NewSimpleClientset(flexNode, spotNode, gnsNode, alreadyPreemptingNode)
	dynClient := dynamicfake.NewSimpleDynamicClientWithCustomListKinds(scheme, listKinds, smFlex, smSpot, smGNS, smFlexEscalated, smFlexOnPreempting)
	ctrl := &Controller{
		clientset:   k8sClient,
		dynClient:   dynClient,
		gcsClient:   gcsClient,
		localBucket: "test-bkt",
		storageURI:  "gs://test-bkt/hibernaut",
		nowFn:       func() time.Time { return now },
		log:         logr.Discard(),
	}

	// 1. FlexStartPlannedHandoff cordons without stamping preempting or reboot-recovery metadata.
	ctrl.reconcileInterruptedOrSupersededSnapshots(ctx, smFlex, makeDM("flex-a"))
	gotFlex, err := k8sClient.CoreV1().Nodes().Get(ctx, flexNode.Name, metav1.GetOptions{})
	if err != nil {
		t.Fatalf("get %s: %v", flexNode.Name, err)
	}
	if !gotFlex.Spec.Unschedulable {
		t.Fatalf("expected %s to be cordoned for FlexStartPlannedHandoff", flexNode.Name)
	}
	if gotFlex.Labels["hibernaut.gke.io/preempting"] != "" ||
		gotFlex.Annotations["hibernaut.gke.io/preempted-at"] != "" ||
		gotFlex.Annotations["hibernaut.gke.io/preempted-boot-id"] != "" {
		t.Fatalf("expected plain non-preempting cordon for FlexStartPlannedHandoff, got labels=%+v anns=%+v",
			gotFlex.Labels, gotFlex.Annotations)
	}

	// 2. Real GCESpotPreemption and GracefulNodeShutdown stamp full preemption metadata.
	for _, tc := range []struct {
		name   string
		node   string
		bootID string
		sm     *unstructured.Unstructured
	}{
		{name: "spot-a", node: spotNode.Name, bootID: "boot-spot", sm: smSpot},
		{name: "gns-a", node: gnsNode.Name, bootID: "boot-gns", sm: smGNS},
		{name: "flex-b-gns", node: flexNode.Name, bootID: "boot-flex", sm: smFlexEscalated},
	} {
		ctrl.reconcileInterruptedOrSupersededSnapshots(ctx, tc.sm, makeDM(tc.name))
		got, gErr := k8sClient.CoreV1().Nodes().Get(ctx, tc.node, metav1.GetOptions{})
		if gErr != nil {
			t.Fatalf("get %s: %v", tc.node, gErr)
		}
		if !got.Spec.Unschedulable ||
			got.Labels["hibernaut.gke.io/preempting"] != "true" ||
			got.Annotations["hibernaut.gke.io/preempted-at"] == "" ||
			got.Annotations["hibernaut.gke.io/preempted-boot-id"] != tc.bootID {
			t.Fatalf("%s: expected preempting cordon with bootID=%s, got unsched=%v labels=%+v anns=%+v",
				tc.name, tc.bootID, got.Spec.Unschedulable, got.Labels, got.Annotations)
		}
	}

	// 3. FlexStartPlannedHandoff on a node already marked preempting preserves existing markers.
	ctrl.reconcileInterruptedOrSupersededSnapshots(ctx, smFlexOnPreempting, makeDM("flex-c"))
	gotPre, err := k8sClient.CoreV1().Nodes().Get(ctx, alreadyPreemptingNode.Name, metav1.GetOptions{})
	if err != nil {
		t.Fatalf("get %s: %v", alreadyPreemptingNode.Name, err)
	}
	if !gotPre.Spec.Unschedulable ||
		gotPre.Labels["hibernaut.gke.io/preempting"] != "true" ||
		gotPre.Annotations["hibernaut.gke.io/preempted-at"] != priorPreemptAt ||
		gotPre.Annotations["hibernaut.gke.io/preempted-boot-id"] != "boot-concurrent" {
		t.Fatalf("expected existing preemption markers to be preserved, got unsched=%v labels=%+v anns=%+v",
			gotPre.Spec.Unschedulable, gotPre.Labels, gotPre.Annotations)
	}

	// 4. preservePlannedFlexStartHandoffPrefix retains the prefix across Snapshotting updates,
	//    even when the appended note is long, and leaves non-planned messages untouched.
	longNote := strings.Repeat("k", maxHibernautStatusMsgLen)
	merged := preservePlannedFlexStartHandoffPrefix(smFlex, longNote)
	if !strings.HasPrefix(merged, plannedFlexStartHandoffSnapshottingPrefix) {
		t.Fatalf("expected planned handoff prefix preserved, got %q", merged[:min(len(merged), 80)])
	}
	if len(merged) > maxHibernautStatusMsgLen {
		t.Fatalf("expected merged message <= %d bytes, got %d", maxHibernautStatusMsgLen, len(merged))
	}
	if got := preservePlannedFlexStartHandoffPrefix(smSpot, "Kueue eviction"); got != "Kueue eviction" {
		t.Fatalf("expected non-planned message replaced directly, got %q", got)
	}
}

func TestFlexStartPlannedHandoffAntiAffinityRelaxationOrdering(t *testing.T) {
	ctx := context.Background()
	now := time.Unix(1797140000, 0).UTC()
	scheme := runtime.NewScheme()
	listKinds := map[schema.GroupVersionResource]string{
		hibernautGVR: "HibernautList",
	}

	for _, tc := range []struct {
		name            string
		nodeName        string
		hardAffinity    bool
		wantPodDeleted  bool
		wantMsgContains string
	}{
		{
			name:            "flex-relax-pref",
			nodeName:        "node-flex-relax-pref",
			hardAffinity:    false,
			wantPodDeleted:  false,
			wantMsgContains: "only prefers to avoid those nodes",
		},
		{
			name:            "flex-relax-hard",
			nodeName:        "node-flex-relax-hard",
			hardAffinity:    true,
			wantPodDeleted:  true,
			wantMsgContains: "recreating Pending pod",
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			node := &corev1.Node{
				ObjectMeta: metav1.ObjectMeta{Name: tc.nodeName},
				Status:     corev1.NodeStatus{NodeInfo: corev1.NodeSystemInfo{BootID: "boot-" + tc.name}},
			}
			podName := tc.name + "-pending-0"
			pod := &corev1.Pod{
				ObjectMeta: metav1.ObjectMeta{
					Name:      podName,
					Namespace: "default",
					UID:       types.UID("uid-" + podName),
					Labels: map[string]string{
						labelEnabled:                   "true",
						"batch.kubernetes.io/job-name": tc.name,
					},
					OwnerReferences: []metav1.OwnerReference{{
						APIVersion:         "batch/v1",
						Kind:               "Job",
						Name:               tc.name,
						UID:                types.UID("uid-job-" + tc.name),
						Controller:         ptr.To(true),
						BlockOwnerDeletion: ptr.To(true),
					}},
				},
				Status: corev1.PodStatus{
					Phase: corev1.PodPending,
					Conditions: []corev1.PodCondition{{
						Type:               corev1.PodScheduled,
						Status:             corev1.ConditionFalse,
						Reason:             corev1.PodReasonUnschedulable,
						LastTransitionTime: metav1.NewTime(now.Add(-45 * time.Second)),
					}},
				},
			}
			if tc.hardAffinity {
				pod.Spec.Affinity = &corev1.Affinity{
					NodeAffinity: &corev1.NodeAffinity{
						RequiredDuringSchedulingIgnoredDuringExecution: &corev1.NodeSelector{
							NodeSelectorTerms: []corev1.NodeSelectorTerm{{
								MatchExpressions: []corev1.NodeSelectorRequirement{{
									Key:      "kubernetes.io/hostname",
									Operator: corev1.NodeSelectorOpNotIn,
									Values:   []string{tc.nodeName},
								}},
							}},
						},
					},
				}
			}
			startMsg := workload.FormatCaptureDetectedMessage(workload.FlexStartPlannedHandoffReason, "GPU + CPU state", "abcd-snap-"+tc.name)
			sm := &unstructured.Unstructured{
				Object: map[string]interface{}{
					"apiVersion": "hibernaut.gke.io/v1alpha1",
					"kind":       "Hibernaut",
					"metadata":   map[string]interface{}{"name": tc.name, "namespace": "default"},
					"spec": map[string]interface{}{
						"workloadKind":   "Job",
						"workloadName":   tc.name,
						"logicalKey":     "default/" + tc.name,
						"fallbackPolicy": "ColdRestart",
					},
					"status": map[string]interface{}{
						"phase":                "Snapshotting",
						"inProgressSnapshotID": "abcd-snap-" + tc.name,
						"currentNode":          tc.nodeName,
						"preemptedNode":        tc.nodeName,
						"lastTransitionTime":   now.Format(time.RFC3339),
						"captureDeadline":      now.Add(180 * time.Second).Format(time.RFC3339),
						"message":              startMsg,
					},
				},
			}
			dm := desiredMigration{
				Namespace:      "default",
				Name:           tc.name,
				LogicalKey:     "default/" + tc.name,
				WorkloadKind:   workload.KindJob,
				WorkloadName:   tc.name,
				FallbackPolicy: workload.FallbackColdRestart,
			}

			gcsClient, _ := newFakeControllerGCS(t, "test-bkt", "hibernaut")
			k8sClient := k8sfake.NewSimpleClientset(node, pod)
			dynClient := dynamicfake.NewSimpleDynamicClientWithCustomListKinds(scheme, listKinds, sm)
			ctrl := &Controller{
				clientset:              k8sClient,
				dynClient:              dynClient,
				gcsClient:              gcsClient,
				localBucket:            "test-bkt",
				storageURI:             "gs://test-bkt/hibernaut",
				antiAffinityRelaxAfter: 30 * time.Second,
				nowFn:                  func() time.Time { return now },
				log:                    logr.Discard(),
			}

			sm = ctrl.checkPendingAntiAffinityRelaxation(ctx, sm, dm)
			relaxed, _, _ := unstructured.NestedBool(sm.Object, "status", "antiAffinityRelaxed")
			if !relaxed {
				t.Fatalf("expected status.antiAffinityRelaxed=true")
			}
			gotMsg, _, _ := unstructured.NestedString(sm.Object, "status", "message")
			if !strings.HasPrefix(gotMsg, workload.PlannedFlexStartHandoffSnapshottingPrefix) {
				t.Fatalf("expected planned handoff prefix preserved after relaxation, got %q", gotMsg)
			}
			if !strings.Contains(gotMsg, tc.wantMsgContains) {
				t.Fatalf("expected relaxation note %q in status.message, got %q", tc.wantMsgContains, gotMsg)
			}
			_, podErr := k8sClient.CoreV1().Pods("default").Get(ctx, podName, metav1.GetOptions{})
			if tc.wantPodDeleted && !apierrors.IsNotFound(podErr) {
				t.Fatalf("expected stuck Pending pod to be deleted, err=%v", podErr)
			}
			if !tc.wantPodDeleted && podErr != nil {
				t.Fatalf("expected preferred-only Pending pod to remain, err=%v", podErr)
			}

			ctrl.reconcileInterruptedOrSupersededSnapshots(ctx, sm, dm)
			gotNode, err := k8sClient.CoreV1().Nodes().Get(ctx, tc.nodeName, metav1.GetOptions{})
			if err != nil {
				t.Fatalf("get node %s: %v", tc.nodeName, err)
			}
			if !gotNode.Spec.Unschedulable {
				t.Fatalf("expected node %s to be cordoned", tc.nodeName)
			}
			if gotNode.Labels["hibernaut.gke.io/preempting"] != "" ||
				gotNode.Annotations["hibernaut.gke.io/preempted-at"] != "" ||
				gotNode.Annotations["hibernaut.gke.io/preempted-boot-id"] != "" {
				t.Fatalf("expected plain non-preempting cordon after relaxation, got labels=%+v anns=%+v",
					gotNode.Labels, gotNode.Annotations)
			}
		})
	}
}

func TestFIFOAndHARestoreSlots(t *testing.T) {
	ctx := context.Background()
	curNow := time.Unix(1790500000, 0).UTC()
	makeHAPod := func(name, uid, node string, gpus int64) *corev1.Pod {
		return &corev1.Pod{
			ObjectMeta: metav1.ObjectMeta{
				Name:        name,
				Namespace:   "default",
				UID:         types.UID(uid),
				Labels:      map[string]string{labelEnabled: "true"},
				Annotations: map[string]string{annRestoreFrom: "a1b2-snap-" + name},
			},
			Spec: corev1.PodSpec{
				NodeName: node,
				Containers: []corev1.Container{{
					Name: "trainer",
					Resources: corev1.ResourceRequirements{
						Limits: corev1.ResourceList{"nvidia.com/gpu": *resource.NewQuantity(gpus, resource.DecimalSI)},
					},
				}},
			},
			Status: corev1.PodStatus{Phase: corev1.PodPending},
		}
	}
	sharedK8s := k8sfake.NewSimpleClientset(
		makeHAPod("pod-1", "uid-1", "node-1", 8),
		makeHAPod("pod-2", "uid-2", "node-2", 8),
		makeHAPod("pod-3", "uid-3", "node-3", 8),
		makeHAPod("pod-small", "uid-small", "node-small", 1),
		makeHAPod("pod-late", "uid-late", "node-late", 8),
	)

	newReplica := func() *Controller {
		return &Controller{
			clientset:                sharedK8s,
			podNamespace:             "hibernaut-system",
			regionalEgressBudgetGbps: 200,
			estimatedNodeRestoreGbps: 80,
			restoreSlotLeaseTTL:      180 * time.Second,
			nowFn:                    func() time.Time { return curNow },
			log:                      logr.Discard(),
		}
	}
	ctrlA := newReplica()
	ctrlB := newReplica()

	// 1. HA synchronization: acquire 80 Gbps on replica A and 80 Gbps on replica B -> 160 Gbps total across ConfigMap!
	r1 := ctrlA.acquireRestoreSlotScoped(ctx, "node-1", workload.RestoreSlotRequest{AgentActionRequest: internalauth.AgentActionRequest{PodNamespace: "default", PodName: "pod-1", SnapshotID: "snap-1"}, PodUID: "uid-1", GPUCount: 8})
	r2 := ctrlB.acquireRestoreSlotScoped(ctx, "node-2", workload.RestoreSlotRequest{AgentActionRequest: internalauth.AgentActionRequest{PodNamespace: "default", PodName: "pod-2", SnapshotID: "snap-2"}, PodUID: "uid-2", GPUCount: 8})
	if !r1.Granted || !r2.Granted || r2.UsedGbps != 160 {
		t.Fatalf("expected HA replicas sharing ConfigMap to track 160 Gbps across replicas, got r1=%+v r2=%+v", r1, r2)
	}

	// 2. FIFO waiter queue: node-3 (80 Gbps) arrives on replica A and is queued at head-of-line.
	r3 := ctrlA.acquireRestoreSlotScoped(ctx, "node-3", workload.RestoreSlotRequest{AgentActionRequest: internalauth.AgentActionRequest{PodNamespace: "default", PodName: "pod-3", SnapshotID: "snap-3"}, PodUID: "uid-3", GPUCount: 8})
	if r3.Granted || !r3.WaveActive {
		t.Fatalf("expected node-3 (160+80 > 200) to be queued in wave, got %+v", r3)
	}

	// 3. Work-conserving slack: while node-3 (80 Gbps) cannot fit in 40 Gbps slack, node-small (1 GPU = 25 Gbps) fits (160+25=185<=200).
	rSmall := ctrlB.acquireRestoreSlotScoped(ctx, "node-small", workload.RestoreSlotRequest{AgentActionRequest: internalauth.AgentActionRequest{PodNamespace: "default", PodName: "pod-small", SnapshotID: "snap-small"}, PodUID: "uid-small", GPUCount: 1})
	if !rSmall.Granted || rSmall.UsedGbps != 185 {
		t.Fatalf("expected work-conserving small pod (25 Gbps) to fit in slack while head-of-line needs 80 Gbps, got %+v", rSmall)
	}

	// 4. Release node-1 on replica B -> usedGbps drops to 105 Gbps. Now head-of-line node-3 (80 Gbps -> 185<=200) fits!
	//    Verify a newly arriving node-late (80 Gbps) on replica B CANNOT starve head-of-line node-3!
	ctrlB.releaseRestoreSlotScoped(ctx, "node-1", workload.RestoreSlotRequest{AgentActionRequest: internalauth.AgentActionRequest{PodNamespace: "default", PodName: "pod-1", SnapshotID: "snap-1"}, PodUID: "uid-1"})
	rLate := ctrlB.acquireRestoreSlotScoped(ctx, "node-late", workload.RestoreSlotRequest{AgentActionRequest: internalauth.AgentActionRequest{PodNamespace: "default", PodName: "pod-late", SnapshotID: "snap-late"}, PodUID: "uid-late", GPUCount: 8})
	if rLate.Granted {
		t.Fatalf("FIFO violation: newly arriving node-late jumped ahead of queued head-of-line waiter node-3")
	}

	// Head-of-line node-3 polls replica B and acquires its reserved 80 Gbps slot cleanly!
	r3Grant := ctrlB.acquireRestoreSlotScoped(ctx, "node-3", workload.RestoreSlotRequest{AgentActionRequest: internalauth.AgentActionRequest{PodNamespace: "default", PodName: "pod-3", SnapshotID: "snap-3"}, PodUID: "uid-3", GPUCount: 8})
	if !r3Grant.Granted || r3Grant.UsedGbps != 185 {
		t.Fatalf("expected head-of-line waiter node-3 to acquire reserved slot (used=185), got %+v", r3Grant)
	}
}

func TestTargetNodePendingPodRelaxationDisownTLSAndServerHardening(t *testing.T) {
	ctx := context.Background()
	baseNow := time.Unix(1790600000, 0).UTC()
	curNow := baseNow

	scheme := runtime.NewScheme()
	listKinds := map[schema.GroupVersionResource]string{
		hibernautGVR: "HibernautList",
	}

	// 1. syncScheduledTargetNode + clearHibernautTriggerAnnotationsScoped + checkPendingAntiAffinityRelaxation deleting stuck Pending pod.
	scheduledReplacementPod := &corev1.Pod{
		ObjectMeta: metav1.ObjectMeta{
			Name:              "mig-job-repl-sched",
			Namespace:         "default",
			UID:               types.UID("uid-mig-repl-sched"),
			CreationTimestamp: metav1.NewTime(baseNow),
			Labels: map[string]string{
				labelEnabled:                   "true",
				"batch.kubernetes.io/job-name": "mig-job",
			},
			OwnerReferences: []metav1.OwnerReference{{
				APIVersion: "batch/v1", Kind: "Job", Name: "mig-job", UID: "uid-job", Controller: ptr.To(true), BlockOwnerDeletion: ptr.To(true),
			}},
		},
		Spec:   corev1.PodSpec{NodeName: "node-target-new"},
		Status: corev1.PodStatus{Phase: corev1.PodPending},
	}
	stuckUnschedPod := &corev1.Pod{
		ObjectMeta: metav1.ObjectMeta{
			Name:      "relax-job-pending-0",
			Namespace: "default",
			UID:       types.UID("uid-stuck-pending"),
			Labels: map[string]string{
				labelEnabled:                   "true",
				"batch.kubernetes.io/job-name": "relax-job",
			},
			OwnerReferences: []metav1.OwnerReference{{
				APIVersion: "batch/v1", Kind: "Job", Name: "relax-job", UID: "uid-relax-job", Controller: ptr.To(true), BlockOwnerDeletion: ptr.To(true),
			}},
		},
		Spec: corev1.PodSpec{
			Affinity: &corev1.Affinity{
				NodeAffinity: &corev1.NodeAffinity{
					RequiredDuringSchedulingIgnoredDuringExecution: &corev1.NodeSelector{
						NodeSelectorTerms: []corev1.NodeSelectorTerm{
							{
								MatchExpressions: []corev1.NodeSelectorRequirement{
									{Key: "kubernetes.io/hostname", Operator: corev1.NodeSelectorOpNotIn, Values: []string{"node-incompat-1"}},
								},
							},
						},
					},
				},
			},
		},
		Status: corev1.PodStatus{
			Phase: corev1.PodPending,
			Conditions: []corev1.PodCondition{
				{
					Type:               corev1.PodScheduled,
					Status:             corev1.ConditionFalse,
					Reason:             corev1.PodReasonUnschedulable,
					LastTransitionTime: metav1.NewTime(baseNow.Add(-2 * time.Minute)),
				},
			},
		},
	}
	ownedPodConflict := &corev1.Pod{
		ObjectMeta: metav1.ObjectMeta{
			Name:      "conflict-pod-0",
			Namespace: "default",
			UID:       types.UID("uid-conflict-0"),
			Labels:    map[string]string{labelEnabled: "true", "batch.kubernetes.io/job-name": "mig-job"},
			OwnerReferences: []metav1.OwnerReference{
				{APIVersion: "batch/v1", Kind: "Job", Name: "mig-job", UID: "uid-job"},
			},
		},
		Spec: corev1.PodSpec{NodeName: "node-conflict"},
	}

	smMig := &unstructured.Unstructured{
		Object: map[string]interface{}{
			"apiVersion": "hibernaut.gke.io/v1alpha1",
			"kind":       "Hibernaut",
			"metadata": map[string]interface{}{
				"name":      "mig-job",
				"namespace": "default",
				"annotations": map[string]interface{}{
					"hibernaut.gke.io/simulate-compat-mismatch": "gpu_model",
				},
			},
			"status": map[string]interface{}{
				"phase":       "Migrating",
				"currentNode": "node-source-old",
			},
		},
	}
	smRelax := &unstructured.Unstructured{
		Object: map[string]interface{}{
			"apiVersion": "hibernaut.gke.io/v1alpha1",
			"kind":       "Hibernaut",
			"metadata":   map[string]interface{}{"name": "relax-job", "namespace": "default"},
			"status": map[string]interface{}{
				"phase":              "Migrating",
				"failedRestoreNodes": []interface{}{"node-incompat-1"},
			},
		},
	}

	k8sClient := k8sfake.NewSimpleClientset(scheduledReplacementPod, stuckUnschedPod, ownedPodConflict)
	dynClient := dynamicfake.NewSimpleDynamicClientWithCustomListKinds(scheme, listKinds, smMig, smRelax)
	ctrl := &Controller{
		clientset:              k8sClient,
		dynClient:              dynClient,
		podNamespace:           "hibernaut-system",
		webhookSvcName:         "hibernaut-controller",
		antiAffinityRelaxAfter: 45 * time.Second,
		nowFn:                  func() time.Time { return curNow },
		log:                    logr.Discard(),
	}

	syncedSM := ctrl.syncScheduledTargetNode(ctx, smMig, desiredMigration{Namespace: "default", Name: "mig-job"})
	if gotTarget, _, _ := unstructured.NestedString(syncedSM.Object, "status", "targetNode"); gotTarget != "node-target-new" {
		t.Fatalf("expected status.targetNode=node-target-new, got %q", gotTarget)
	}
	if err := ctrl.clearHibernautTriggerAnnotationsScoped(ctx, "node-unrelated", "default", "mig-job", []string{"hibernaut.gke.io/simulate-compat-mismatch"}); err == nil {
		t.Fatalf("expected unrelated node to be forbidden from clearing Hibernaut trigger annotations")
	}
	if err := ctrl.clearHibernautTriggerAnnotationsScoped(ctx, "node-target-new", "default", "mig-job", []string{"hibernaut.gke.io/simulate-compat-mismatch"}); err != nil {
		t.Fatalf("expected scheduled targetNode to be allowed to clear simulate-compat-mismatch, got: %v", err)
	}

	relaxedSM := ctrl.checkPendingAntiAffinityRelaxation(ctx, smRelax, desiredMigration{Namespace: "default", Name: "relax-job"})
	relaxedFlag, _, _ := unstructured.NestedBool(relaxedSM.Object, "status", "antiAffinityRelaxed")
	if !relaxedFlag {
		t.Fatalf("expected antiAffinityRelaxed=true after 2m Unschedulable")
	}
	if _, err := k8sClient.CoreV1().Pods("default").Get(ctx, "relax-job-pending-0", metav1.GetOptions{}); !apierrors.IsNotFound(err) {
		t.Fatalf("stuck Pending pod was not deleted after anti-affinity relaxation (err=%v)", err)
	}

	// 2. disownPodScoped and disownAndDeletePod refuse to delete still-owned pod on Update conflicts.
	conflictPodUpdates := true
	k8sClient.PrependReactor("update", "pods", func(action k8stesting.Action) (bool, runtime.Object, error) {
		upd := action.(k8stesting.UpdateAction).GetObject().(*corev1.Pod)
		if conflictPodUpdates && upd.Name == "conflict-pod-0" {
			return true, nil, apierrors.NewConflict(corev1.Resource("pods"), "conflict-pod-0", fmt.Errorf("optimistic concurrency conflict"))
		}
		return false, nil, nil
	})
	if _, err := ctrl.disownPodScoped(ctx, "node-conflict", "default", "conflict-pod-0", "uid-conflict-0", true); err == nil {
		t.Fatalf("expected disownPodScoped to return error when 3 disown Update attempts conflict")
	}
	ctrl.disownAndDeletePod(ctx, "default", "conflict-pod-0")
	if _, err := k8sClient.CoreV1().Pods("default").Get(ctx, "conflict-pod-0", metav1.GetOptions{}); err != nil {
		t.Fatalf("still-owned conflict-pod-0 was force-deleted despite failed disownment: %v", err)
	}
	conflictPodUpdates = false

	// 3. <30d TLS rotation preserves previous unexpired CA in ca.crt + GetCertificate hot-reload.
	initialCert, initialCA, _, _, err := ensureSharedControllerSecretsAt(ctx, k8sClient, "hibernaut-system", "hibernaut-controller", baseNow)
	if err != nil {
		t.Fatalf("ensureSharedControllerSecretsAt failed: %v", err)
	}
	ctrl.setTLSCertificate(initialCert, initialCA)
	oldLeaf := initialCert.Leaf
	if oldLeaf == nil {
		oldLeaf, _ = x509.ParseCertificate(initialCert.Certificate[0])
	}

	// Advance clock to 345 days later (<20 days remaining < 30-day rotation threshold, while old cert is still valid for 20 days).
	curNow = baseNow.Add(345 * 24 * time.Hour)
	rotatedCA, err := ctrl.maybeRotateControllerTLS(ctx, "hibernaut-controller")
	if err != nil {
		t.Fatalf("maybeRotateControllerTLS failed: %v", err)
	}
	liveServedCert, err := ctrl.getWebhookCertificate(&tls.ClientHelloInfo{})
	if err != nil || liveServedCert == nil {
		t.Fatalf("getWebhookCertificate failed: %v", err)
	}
	newLeaf, _ := x509.ParseCertificate(liveServedCert.Certificate[0])
	if bytes.Equal(oldLeaf.Raw, newLeaf.Raw) {
		t.Fatalf("expected webhook leaf certificate to rotate when <30d remain before expiry")
	}
	pool := x509.NewCertPool()
	if !pool.AppendCertsFromPEM(rotatedCA) {
		t.Fatalf("expected rotated CA bundle PEM to parse")
	}
	for _, leaf := range []*x509.Certificate{oldLeaf, newLeaf} {
		if _, vErr := leaf.Verify(x509.VerifyOptions{
			DNSName:     "hibernaut-controller.hibernaut-system.svc",
			Roots:       pool,
			CurrentTime: curNow,
		}); vErr != nil {
			t.Fatalf("overlapping CA bundle failed to verify certificate (serial=%v): %v", leaf.SerialNumber, vErr)
		}
	}

	// Standby replica hot-reloads rotated cert from Secret via reloadTLSFromSecret.
	standby := &Controller{clientset: k8sClient, podNamespace: "hibernaut-system", log: logr.Discard()}
	standby.setTLSCertificate(initialCert, initialCA)
	standby.reloadTLSFromSecret(ctx)
	standbyServed, _ := standby.getWebhookCertificate(&tls.ClientHelloInfo{})
	if !bytes.Equal(standbyServed.Certificate[0], liveServedCert.Certificate[0]) {
		t.Fatalf("expected standby controller replica to hot-reload rotated TLS certificate from Secret")
	}

	// 4. MaxBytesReader on /internal/agent-action (413) + configureControllerRestConfig QPS/Burst.
	oversized := bytes.Repeat([]byte("a"), (64<<10)+1024)
	httpReq := httptest.NewRequest(http.MethodPost, internalauth.AgentActionPath, bytes.NewReader(oversized))
	httpReq.Header.Set("Authorization", "Bearer tok-node-1")
	rec := httptest.NewRecorder()
	ctrl.handleAgentAction(rec, httpReq)
	if rec.Code != http.StatusRequestEntityTooLarge {
		t.Fatalf("expected 413 RequestEntityTooLarge for >64KiB /internal/agent-action body, got %d", rec.Code)
	}

	restCfg := &rest.Config{}
	configureControllerRestConfig(restCfg)
	if restCfg.QPS != defaultControllerKubeQPS || restCfg.Burst != defaultControllerKubeBurst {
		t.Fatalf("expected default controller rest.Config QPS=%v Burst=%d, got QPS=%v Burst=%d",
			defaultControllerKubeQPS, defaultControllerKubeBurst, restCfg.QPS, restCfg.Burst)
	}
}

func TestFallbackFailTerminalEnforcementBlocksStep0RestartAndHaltsParentWorkload(t *testing.T) {
	ctx := context.Background()
	scheme := runtime.NewScheme()
	listKinds := map[schema.GroupVersionResource]string{
		hibernautGVR:            "HibernautList",
		jobSetGVR:               "JobSetList",
		pyTorchJobGVR:           "PyTorchJobList",
		kueueWorkloadV1Beta1GVR: "WorkloadList",
		kueueWorkloadV1Beta2GVR: "WorkloadList",
	}

	makeJobSet := func(name string, uid types.UID, queueName string) *unstructured.Unstructured {
		lbls := map[string]interface{}{
			labelEnabled: "true",
		}
		if queueName != "" {
			lbls[workload.LabelKueueQueueName] = queueName
		}
		return &unstructured.Unstructured{
			Object: map[string]interface{}{
				"apiVersion": "jobset.x-k8s.io/v1alpha2",
				"kind":       "JobSet",
				"metadata": map[string]interface{}{
					"name":      name,
					"namespace": "default",
					"uid":       string(uid),
					"labels":    lbls,
					"annotations": map[string]interface{}{
						workload.AnnotationFallbackPolicy: workload.FallbackFail,
					},
				},
				"spec": map[string]interface{}{
					"suspend": false,
					"replicatedJobs": []interface{}{
						map[string]interface{}{
							"name":     "trainer",
							"replicas": int64(1),
							"template": map[string]interface{}{
								"spec": map[string]interface{}{
									"parallelism": int64(1),
									"completions": int64(1),
									"template": map[string]interface{}{
										"metadata": map[string]interface{}{
											"labels": map[string]interface{}{
												labelEnabled: "true",
											},
											"annotations": map[string]interface{}{
												workload.AnnotationFallbackPolicy: workload.FallbackFail,
											},
										},
									},
								},
							},
						},
					},
				},
			},
		}
	}

	js1 := makeJobSet("fail-js", "uid-js-old", "spot-lq")
	kueueWL := &unstructured.Unstructured{
		Object: map[string]interface{}{
			"apiVersion": "kueue.x-k8s.io/v1beta2",
			"kind":       "Workload",
			"metadata": map[string]interface{}{
				"name":      "jobset-fail-js-1234",
				"namespace": "default",
				"ownerReferences": []interface{}{
					map[string]interface{}{
						"apiVersion": "jobset.x-k8s.io/v1alpha2",
						"kind":       "JobSet",
						"name":       "fail-js",
						"uid":        "uid-js-old",
					},
				},
			},
			"spec": map[string]interface{}{
				"active": true,
			},
		},
	}
	smFailed := &unstructured.Unstructured{
		Object: map[string]interface{}{
			"apiVersion": "hibernaut.gke.io/v1alpha1",
			"kind":       "Hibernaut",
			"metadata": map[string]interface{}{
				"name":       "fail-js-trainer-0",
				"namespace":  "default",
				"finalizers": []interface{}{gcFinalizer},
				"ownerReferences": []interface{}{
					map[string]interface{}{
						"apiVersion": "jobset.x-k8s.io/v1alpha2",
						"kind":       "JobSet",
						"name":       "fail-js",
						"uid":        "uid-js-old",
						"controller": true,
					},
				},
			},
			"spec": map[string]interface{}{
				"workloadKind":   "JobSet",
				"workloadName":   "fail-js",
				"fallbackPolicy": workload.FallbackFail,
			},
			"status": map[string]interface{}{
				"phase":          "Failed",
				"lastSnapshotID": "snap-exhausted-prev",
				"message":        "checkpoint failed: prepare cuinterpose timeout",
			},
		},
	}
	failBatchJob := &batchv1.Job{
		ObjectMeta: metav1.ObjectMeta{
			Name:      "fail-batch-job",
			Namespace: "default",
			UID:       "uid-batch-1",
			Labels:    map[string]string{labelEnabled: "true"},
			Annotations: map[string]string{
				workload.AnnotationFallbackPolicy: workload.FallbackFail,
			},
		},
		Spec: batchv1.JobSpec{
			Suspend: ptr.To(false),
			Template: corev1.PodTemplateSpec{
				ObjectMeta: metav1.ObjectMeta{
					Labels: map[string]string{labelEnabled: "true"},
				},
			},
		},
	}
	smFailedBatch := &unstructured.Unstructured{
		Object: map[string]interface{}{
			"apiVersion": "hibernaut.gke.io/v1alpha1",
			"kind":       "Hibernaut",
			"metadata": map[string]interface{}{
				"name":      "fail-batch-job",
				"namespace": "default",
				"ownerReferences": []interface{}{
					map[string]interface{}{
						"apiVersion": "batch/v1",
						"kind":       "Job",
						"name":       "fail-batch-job",
						"uid":        "uid-batch-1",
						"controller": true,
					},
				},
			},
			"spec": map[string]interface{}{
				"workloadKind":   "Job",
				"workloadName":   "fail-batch-job",
				"fallbackPolicy": workload.FallbackFail,
			},
			"status": map[string]interface{}{
				"phase":   "Failed",
				"message": "preemption checkpoint failed",
			},
		},
	}

	failJSChildJob := &batchv1.Job{
		ObjectMeta: metav1.ObjectMeta{
			Name:      "fail-js-trainer-0",
			Namespace: "default",
			UID:       "uid-fail-js-job-old",
			OwnerReferences: []metav1.OwnerReference{{
				APIVersion: "jobset.x-k8s.io/v1alpha2",
				Kind:       "JobSet",
				Name:       "fail-js",
				UID:        "uid-js-old",
				Controller: ptr.To(true), BlockOwnerDeletion: ptr.To(true),
			}},
		},
	}
	k8sClient := k8sfake.NewSimpleClientset(failBatchJob, failJSChildJob)
	dynClient := dynamicfake.NewSimpleDynamicClientWithCustomListKinds(scheme, listKinds, js1, kueueWL, smFailed, smFailedBatch)
	ctrl := &Controller{
		clientset:      k8sClient,
		dynClient:      dynClient,
		podNamespace:   "hibernaut-system",
		webhookSvcName: "hibernaut-controller",
		initImage:      "example.io/hibernaut:test",
		log:            logr.Discard(),
	}

	childJobUID := types.UID("uid-fail-js-job-old")
	makeJobSetPodReq := func(podAnns map[string]string) *admissionv1.AdmissionRequest {
		pod := corev1.Pod{
			ObjectMeta: metav1.ObjectMeta{
				GenerateName: "fail-js-trainer-0-0-",
				Namespace:    "default",
				Labels: map[string]string{
					labelEnabled:                    "true",
					workload.LabelJobSetName:        "fail-js",
					workload.LabelReplicatedJobName: "trainer",
					workload.LabelJobIndex:          "0",
				},
				Annotations: podAnns,
				OwnerReferences: []metav1.OwnerReference{{
					APIVersion: "batch/v1",
					Kind:       "Job",
					Name:       "fail-js-trainer-0",
					UID:        childJobUID,
					Controller: ptr.To(true), BlockOwnerDeletion: ptr.To(true),
				}},
			},
			Spec: corev1.PodSpec{
				Containers: []corev1.Container{
					{
						Name:      "trainer",
						Image:     "pytorch:test",
						Command:   []string{"python3", "train.py"},
						Resources: corev1.ResourceRequirements{Limits: corev1.ResourceList{"nvidia.com/gpu": resource.MustParse("1")}},
					},
				},
			},
		}
		raw, _ := json.Marshal(pod)
		return &admissionv1.AdmissionRequest{
			Namespace: "default",
			Operation: admissionv1.Create,
			Object:    runtime.RawExtension{Raw: raw},
		}
	}

	// 1. Replacement pod recreated by JobSet maxRestarts MUST be denied synchronously even when lastSnapshotID != "".
	resp := ctrl.mutatePod(ctx, makeJobSetPodReq(map[string]string{workload.AnnotationFallbackPolicy: workload.FallbackFail}))
	if resp.Allowed {
		t.Fatalf("expected mutatePod to deny replacement pod when Hibernaut phase=Failed under fallback-policy=Fail")
	}
	if resp.Result == nil || resp.Result.Code != http.StatusForbidden {
		t.Fatalf("expected 403 Forbidden status on fallback-policy=Fail denial, got: %+v", resp.Result)
	}

	// 2. Also denied when lastSnapshotID == "" (initial preemption checkpoint failed before any committed snapshot).
	liveSM, _ := dynClient.Resource(hibernautGVR).Namespace("default").Get(ctx, "fail-js-trainer-0", metav1.GetOptions{})
	_ = unstructured.SetNestedField(liveSM.Object, "", "status", "lastSnapshotID")
	_, _ = dynClient.Resource(hibernautGVR).Namespace("default").UpdateStatus(ctx, liveSM, metav1.UpdateOptions{})
	respEmpty := ctrl.mutatePod(ctx, makeJobSetPodReq(nil))
	if respEmpty.Allowed {
		t.Fatalf("expected mutatePod to deny step-0 pod when Hibernaut phase=Failed and spec.fallbackPolicy=Fail")
	}

	// 3. reconcileWorkloads must deactivate Kueue Workload (spec.active=false), suspend JobSet and Job,
	// emit FallbackFailHalted event, and preserve Hibernaut status.phase == "Failed" (NOT overwrite with Suspended!).
	ctrl.reconcileWorkloads(ctx)
	ctrl.reconcileWorkloads(ctx)

	updatedWL, err := dynClient.Resource(kueueWorkloadV1Beta2GVR).Namespace("default").Get(ctx, "jobset-fail-js-1234", metav1.GetOptions{})
	if err != nil {
		t.Fatalf("get Kueue Workload: %v", err)
	}
	if active, found, _ := unstructured.NestedBool(updatedWL.Object, "spec", "active"); !found || active {
		t.Fatalf("expected Kueue Workload spec.active=false after terminal failure, got active=%v found=%v", active, found)
	}

	updatedJS, err := dynClient.Resource(jobSetGVR).Namespace("default").Get(ctx, "fail-js", metav1.GetOptions{})
	if err != nil {
		t.Fatalf("get JobSet: %v", err)
	}
	if susp, _, _ := unstructured.NestedBool(updatedJS.Object, "spec", "suspend"); !susp {
		t.Fatalf("expected JobSet spec.suspend=true after terminal failure")
	}

	updatedJob, err := k8sClient.BatchV1().Jobs("default").Get(ctx, "fail-batch-job", metav1.GetOptions{})
	if err != nil {
		t.Fatalf("get Job: %v", err)
	}
	if updatedJob.Spec.Suspend == nil || !*updatedJob.Spec.Suspend {
		t.Fatalf("expected Batch Job spec.suspend=true after terminal failure")
	}

	afterSM, _ := dynClient.Resource(hibernautGVR).Namespace("default").Get(ctx, "fail-js-trainer-0", metav1.GetOptions{})
	if gotPhase, _, _ := unstructured.NestedString(afterSM.Object, "status", "phase"); gotPhase != "Failed" {
		t.Fatalf("expected Hibernaut status.phase to stay Failed after Kueue suspension, got %q", gotPhase)
	}

	evList, _ := k8sClient.CoreV1().Events("default").List(ctx, metav1.ListOptions{})
	foundHaltedEvent := false
	for _, ev := range evList.Items {
		if ev.Reason == events.ReasonFallbackFailHalted {
			foundHaltedEvent = true
			break
		}
	}
	if !foundHaltedEvent {
		t.Fatalf("expected Warning event %s to be emitted on terminal fallback-policy=Fail halt", events.ReasonFallbackFailHalted)
	}

	// 4. Manual override to fallback-policy=ColdRestart on pod admission allows step-0 recovery.
	respCold := ctrl.mutatePod(ctx, makeJobSetPodReq(map[string]string{workload.AnnotationFallbackPolicy: workload.FallbackColdRestart}))
	if !respCold.Allowed {
		t.Fatalf("expected mutatePod to allow recovery pod when fallback-policy=ColdRestart override is set")
	}

	// 5. Deleting the failed JobSet and creating a brand-new JobSet with the same name (new UID) resets stale Hibernaut and admits cleanly.
	_ = dynClient.Resource(jobSetGVR).Namespace("default").Delete(ctx, "fail-js", metav1.DeleteOptions{})
	_ = k8sClient.BatchV1().Jobs("default").Delete(ctx, "fail-js-trainer-0", metav1.DeleteOptions{})
	_, err = dynClient.Resource(jobSetGVR).Namespace("default").Create(ctx, makeJobSet("fail-js", "uid-js-brand-new", "spot-lq"), metav1.CreateOptions{})
	if err != nil {
		t.Fatalf("recreate JobSet: %v", err)
	}
	childJobUID = "uid-fail-js-job-new"
	_, _ = k8sClient.BatchV1().Jobs("default").Create(ctx, &batchv1.Job{
		ObjectMeta: metav1.ObjectMeta{
			Name:      "fail-js-trainer-0",
			Namespace: "default",
			UID:       childJobUID,
			OwnerReferences: []metav1.OwnerReference{{
				APIVersion: "jobset.x-k8s.io/v1alpha2",
				Kind:       "JobSet",
				Name:       "fail-js",
				UID:        "uid-js-brand-new",
				Controller: ptr.To(true), BlockOwnerDeletion: ptr.To(true),
			}},
		},
	}, metav1.CreateOptions{})
	respNewRun := ctrl.mutatePod(ctx, makeJobSetPodReq(map[string]string{workload.AnnotationFallbackPolicy: workload.FallbackFail}))
	if !respNewRun.Allowed {
		t.Fatalf("expected brand-new JobSet (new UID) to reset stale Failed Hibernaut and allow pod creation, got: %+v", respNewRun.Result)
	}
	recreatedSM, err := dynClient.Resource(hibernautGVR).Namespace("default").Get(ctx, "fail-js-trainer-0", metav1.GetOptions{})
	if err != nil {
		t.Fatalf("expected recreated Hibernaut CR: %v", err)
	}
	if gotPhase, _, _ := unstructured.NestedString(recreatedSM.Object, "status", "phase"); gotPhase == "Failed" {
		t.Fatalf("expected recreated Hibernaut CR to reset to Pending, got %q", gotPhase)
	}
}

func TestAuthRotationMintWITokenAndContainerSeccompReadOnlyRoot(t *testing.T) {
	ctx := context.Background()

	// 1. Live Secret rotation preserves rotated manifest-hmac-key and previous-manifest-hmac-key across controller restarts.
	k8sClient := k8sfake.NewSimpleClientset(&batchv1.Job{
		ObjectMeta: metav1.ObjectMeta{Name: "ro-job", Namespace: "default", UID: "uid-ro-job"},
	})
	t.Setenv("HIBERNAUT_MANIFEST_HMAC_KEY", "key-v1-0123456789abcdef01234567")
	_, _, _, gotV1, err := ensureSharedControllerSecretsAt(ctx, k8sClient, "hibernaut-system", "hibernaut-controller", time.Now())
	if err != nil || string(gotV1) != "key-v1-0123456789abcdef01234567" {
		t.Fatalf("bootstrap v1 secret failed: got=%q err=%v", string(gotV1), err)
	}
	rotSec, err := k8sClient.CoreV1().Secrets("hibernaut-system").Get(ctx, internalauth.InternalAuthSecretName, metav1.GetOptions{})
	if err != nil {
		t.Fatalf("get %s secret: %v", internalauth.InternalAuthSecretName, err)
	}
	rotSec.Data[internalauth.SecretKeyPreviousManifestHMAC] = []byte("key-v1-0123456789abcdef01234567")
	rotSec.Data[internalauth.SecretKeyManifestHMAC] = []byte("key-v2-fedcba987654321098765432")
	if _, err := k8sClient.CoreV1().Secrets("hibernaut-system").Update(ctx, rotSec, metav1.UpdateOptions{}); err != nil {
		t.Fatalf("update %s secret for v2 rotation: %v", internalauth.InternalAuthSecretName, err)
	}
	_, _, _, gotV2, err := ensureSharedControllerSecretsAt(ctx, k8sClient, "hibernaut-system", "hibernaut-controller", time.Now())
	if err != nil || string(gotV2) != "key-v2-fedcba987654321098765432" {
		t.Fatalf("preserve rotated v2 secret across restart failed: got=%q err=%v", string(gotV2), err)
	}
	prevLoaded := resolvePreviousManifestHMACKey(ctx, k8sClient, "hibernaut-system")
	if string(prevLoaded) != "key-v1-0123456789abcdef01234567" {
		t.Fatalf("expected previous-manifest-hmac-key to preserve v1 key on rotation, got %q", string(prevLoaded))
	}

	// 2. ActionMintWIToken enforces WIF audience allowlist & server-side restore Gbps ignores client EstimatedGbps.
	k8sClient.PrependReactor("create", "tokenreviews", func(action k8stesting.Action) (bool, runtime.Object, error) {
		_ = action.(k8stesting.CreateAction)
		return true, &authenticationv1.TokenReview{
			Status: authenticationv1.TokenReviewStatus{
				Authenticated: true,
				User: authenticationv1.UserInfo{
					Username: "system:serviceaccount:hibernaut-system:hibernaut-agent-sa",
					Extra: map[string]authenticationv1.ExtraValue{
						"authentication.kubernetes.io/node-name": {"gpu-node-1"},
					},
				},
			},
		}, nil
	})
	k8sClient.PrependReactor("create", "serviceaccounts", func(action k8stesting.Action) (bool, runtime.Object, error) {
		if action.GetSubresource() != "token" {
			return false, nil, nil
		}
		ca := action.(k8stesting.CreateAction)
		tr := ca.GetObject().(*authenticationv1.TokenRequest)
		return true, &authenticationv1.TokenRequest{
			Status: authenticationv1.TokenRequestStatus{
				Token:               "minted-wi-jwt-for-" + strings.Join(tr.Spec.Audiences, ","),
				ExpirationTimestamp: metav1.NewTime(time.Now().Add(time.Hour)),
			},
		}, nil
	})

	scheme := runtime.NewScheme()
	listKinds := map[schema.GroupVersionResource]string{
		hibernautGVR: "HibernautList",
	}
	dynClient := dynamicfake.NewSimpleDynamicClientWithCustomListKinds(scheme, listKinds)
	ctrl := &Controller{
		clientset:                k8sClient,
		dynClient:                dynClient,
		podNamespace:             "hibernaut-system",
		webhookSvcName:           "hibernaut-controller",
		initImage:                "example.io/hibernaut:test",
		agentServiceAccount:      "hibernaut-agent-sa",
		regionalEgressBudgetGbps: 200,
		estimatedNodeRestoreGbps: 80,
		restoreSlotLeaseTTL:      180 * time.Second,
		log:                      logr.Discard(),
	}

	// Rejects Kubernetes API audience on mint-wi-token!
	badBody, _ := json.Marshal(internalauth.AgentActionRequest{
		Action:   internalauth.ActionMintWIToken,
		NodeName: "gpu-node-1",
		Audience: "https://kubernetes.default.svc",
	})
	badReq := httptest.NewRequest(http.MethodPost, internalauth.AgentActionPath, bytes.NewReader(badBody))
	badReq.Header.Set("Authorization", "Bearer agent-tok")
	badRec := httptest.NewRecorder()
	ctrl.handleAgentAction(badRec, badReq)
	if badRec.Code != http.StatusForbidden {
		t.Fatalf("expected 403 Forbidden for non-WIF audience on mint-wi-token, got %d: %s", badRec.Code, badRec.Body.String())
	}

	// Accepts valid .svc.id.goog WIF audience!
	goodBody, _ := json.Marshal(internalauth.AgentActionRequest{
		Action:   internalauth.ActionMintWIToken,
		NodeName: "gpu-node-1",
		Audience: "my-proj.svc.id.goog",
	})
	goodReq := httptest.NewRequest(http.MethodPost, internalauth.AgentActionPath, bytes.NewReader(goodBody))
	goodReq.Header.Set("Authorization", "Bearer agent-tok")
	goodRec := httptest.NewRecorder()
	ctrl.handleAgentAction(goodRec, goodReq)
	if goodRec.Code != http.StatusOK {
		t.Fatalf("expected 200 OK for .svc.id.goog audience on mint-wi-token, got %d: %s", goodRec.Code, goodRec.Body.String())
	}
	var wiResp internalauth.AgentActionResponse
	if err := json.Unmarshal(goodRec.Body.Bytes(), &wiResp); err != nil || wiResp.Token != "minted-wi-jwt-for-my-proj.svc.id.goog" {
		t.Fatalf("unexpected mint-wi-token response: %+v err=%v", wiResp, err)
	}

	// Spoofed EstimatedGbps: 0.001 is ignored; server charges full 80 Gbps for 8-GPU pod!
	_, _ = k8sClient.CoreV1().Pods("default").Create(ctx, &corev1.Pod{
		ObjectMeta: metav1.ObjectMeta{
			Name:        "spoof-pod",
			Namespace:   "default",
			UID:         "uid-spoof",
			Labels:      map[string]string{labelEnabled: "true"},
			Annotations: map[string]string{annRestoreFrom: "abcd-snap-1"},
		},
		Spec: corev1.PodSpec{
			NodeName: "gpu-node-1",
			Containers: []corev1.Container{{
				Name: "trainer",
				Resources: corev1.ResourceRequirements{
					Limits: corev1.ResourceList{"nvidia.com/gpu": resource.MustParse("8")},
				},
			}},
		},
		Status: corev1.PodStatus{Phase: corev1.PodPending},
	}, metav1.CreateOptions{})
	slotBody, _ := json.Marshal(workload.RestoreSlotRequest{
		AgentActionRequest: internalauth.AgentActionRequest{
			Action:       workload.ActionAcquireRestoreSlot,
			NodeName:     "gpu-node-1",
			PodNamespace: "default",
			PodName:      "spoof-pod",
			SnapshotID:   "abcd-snap-1",
		},
		PodUID:        "uid-spoof",
		GPUCount:      8,
		EstimatedGbps: 0.001,
	})
	slotReq := httptest.NewRequest(http.MethodPost, internalauth.AgentActionPath, bytes.NewReader(slotBody))
	slotReq.Header.Set("Authorization", "Bearer agent-tok")
	slotRec := httptest.NewRecorder()
	ctrl.handleAgentAction(slotRec, slotReq)
	var slotResp workload.RestoreSlotResponse
	_ = json.Unmarshal(slotRec.Body.Bytes(), &slotResp)
	if !slotResp.Granted || slotResp.UsedGbps != 80 {
		t.Fatalf("expected server to ignore spoofed EstimatedGbps=0.001 and charge 80 Gbps, got %+v", slotResp)
	}
	_ = trBodyKeep(badBody)

	// 3. X-SECCOMP-1(c): Container-level RuntimeDefault seccomp is rewritten to localhost profile,
	// and readOnlyRootFilesystem=true auto-injects writable /tmp and /var/criu-work emptyDir mounts.
	roPod := &corev1.Pod{
		ObjectMeta: metav1.ObjectMeta{
			Name:      "ro-job-0",
			Namespace: "default",
			Labels:    map[string]string{labelEnabled: "true", "batch.kubernetes.io/job-name": "ro-job"},
			OwnerReferences: []metav1.OwnerReference{{
				APIVersion: "batch/v1", Kind: "Job", Name: "ro-job", UID: "uid-ro-job", Controller: ptr.To(true), BlockOwnerDeletion: ptr.To(true),
			}},
		},
		Spec: corev1.PodSpec{
			Containers: []corev1.Container{{
				Name:    "trainer",
				Image:   "pytorch/pytorch:2.4",
				Command: []string{"python3", "train.py"},
				Resources: corev1.ResourceRequirements{
					Limits: corev1.ResourceList{"nvidia.com/gpu": resource.MustParse("1")},
				},
				SecurityContext: &corev1.SecurityContext{
					ReadOnlyRootFilesystem: ptr.To(true),
					SeccompProfile: &corev1.SeccompProfile{
						Type: corev1.SeccompProfileTypeRuntimeDefault,
					},
				},
			}},
		},
	}
	rawPod, _ := json.Marshal(roPod)
	mutResp := ctrl.mutatePod(ctx, &admissionv1.AdmissionRequest{
		UID:       "req-ro-1",
		Namespace: "default",
		Operation: admissionv1.Create,
		Object:    runtime.RawExtension{Raw: rawPod},
	})
	if !mutResp.Allowed || len(mutResp.Patch) == 0 {
		t.Fatalf("expected mutatePod to allow and patch roPod, got allowed=%v", mutResp.Allowed)
	}
	patchStr := string(mutResp.Patch)
	if strings.Contains(patchStr, `"type":"RuntimeDefault"`) {
		t.Fatalf("expected container-level RuntimeDefault seccomp to be rewritten to Localhost hibernaut-runtime-default.json, got patch: %s", patchStr)
	}
	if !strings.Contains(patchStr, `"hibernaut-tmp"`) || !strings.Contains(patchStr, `"/tmp"`) || !strings.Contains(patchStr, `"hibernaut-criu-work"`) || !strings.Contains(patchStr, `"/var/criu-work"`) {
		t.Fatalf("expected readOnlyRootFilesystem=true pod to receive hibernaut-tmp (/tmp) and hibernaut-criu-work (/var/criu-work) emptyDir mounts, got patch: %s", patchStr)
	}
}

func TestStatefulSetFixedPodIdentityBypassAndFailClosedAdmission(t *testing.T) {
	ctx := context.Background()
	listKinds := map[schema.GroupVersionResource]string{
		hibernautGVR:            "HibernautList",
		jobSetGVR:               "JobSetList",
		pyTorchJobGVR:           "PyTorchJobList",
		kueueWorkloadV1Beta1GVR: "WorkloadList",
		kueueWorkloadV1Beta2GVR: "WorkloadList",
	}

	// 1. Opted-in StatefulSet auto-discovery, PodPending state preservation, and ActionDeleteFixedIdentityPod.
	fixedSTS := &appsv1.StatefulSet{
		ObjectMeta: metav1.ObjectMeta{
			Name:      "gpu-worker",
			Namespace: "default",
			UID:       "uid-sts-fixed-1",
			Labels: map[string]string{
				labelEnabled: "true",
			},
			Annotations: map[string]string{
				workload.AnnotationAllowStatefulSet: "true",
			},
		},
		Spec: appsv1.StatefulSetSpec{
			Replicas: ptr.To(int32(2)),
			Template: corev1.PodTemplateSpec{
				ObjectMeta: metav1.ObjectMeta{
					Labels:      map[string]string{labelEnabled: "true"},
					Annotations: map[string]string{workload.AnnotationAllowStatefulSet: "true"},
				},
				Spec: corev1.PodSpec{
					Containers: []corev1.Container{{
						Name:      "trainer",
						Image:     "pytorch/pytorch:2.5.1",
						Resources: corev1.ResourceRequirements{Limits: corev1.ResourceList{"nvidia.com/gpu": resource.MustParse("1")}},
					}},
				},
			},
		},
	}
	stsPod0 := &corev1.Pod{
		ObjectMeta: metav1.ObjectMeta{
			Name:      "gpu-worker-0",
			Namespace: "default",
			UID:       "uid-sts-pod-0",
			Labels: map[string]string{
				labelEnabled: "true",
			},
			Annotations: map[string]string{
				workload.AnnotationAllowStatefulSet: "true",
			},
			OwnerReferences: []metav1.OwnerReference{{
				APIVersion: "apps/v1",
				Kind:       workload.KindStatefulSet,
				Name:       "gpu-worker",
				UID:        "uid-sts-fixed-1",
				Controller: ptr.To(true), BlockOwnerDeletion: ptr.To(true),
			}},
		},
		Spec: corev1.PodSpec{
			NodeName: "gpu-node-1",
			Containers: []corev1.Container{{
				Name:  "trainer",
				Image: "pytorch/pytorch:2.5.1",
				Resources: corev1.ResourceRequirements{
					Limits: corev1.ResourceList{"nvidia.com/gpu": resource.MustParse("1")},
				},
			}},
		},
		Status: corev1.PodStatus{Phase: corev1.PodRunning},
	}
	stsPod1 := stsPod0.DeepCopy()
	stsPod1.Name = "gpu-worker-1"
	stsPod1.UID = "uid-sts-pod-1"
	stsPod1.Spec.NodeName = "gpu-node-2"

	k8sClient := k8sfake.NewSimpleClientset(fixedSTS, stsPod0, stsPod1)
	k8sClient.PrependReactor("create", "tokenreviews", func(action k8stesting.Action) (bool, runtime.Object, error) {
		tr := action.(k8stesting.CreateAction).GetObject().(*authenticationv1.TokenReview)
		tr.Status.Authenticated = true
		tr.Status.User = authenticationv1.UserInfo{
			Username: "system:serviceaccount:hibernaut-system:hibernaut-agent-sa",
			Extra: map[string]authenticationv1.ExtraValue{
				"authentication.kubernetes.io/node-name": {"gpu-node-1"},
			},
		}
		return true, tr, nil
	})
	dynClient := dynamicfake.NewSimpleDynamicClientWithCustomListKinds(runtime.NewScheme(), listKinds)
	ctrl := &Controller{
		clientset:           k8sClient,
		dynClient:           dynClient,
		podNamespace:        "hibernaut-system",
		agentServiceAccount: "hibernaut-agent-sa",
		initImage:           "example.io/hibernaut:test",
		log:                 logr.Discard(),
	}

	ctrl.reconcileWorkloads(ctx)
	for _, wantCR := range []string{"sts-gpu-worker-0", "sts-gpu-worker-1"} {
		sm, err := dynClient.Resource(hibernautGVR).Namespace("default").Get(ctx, wantCR, metav1.GetOptions{})
		if err != nil {
			t.Fatalf("expected auto-discovered Hibernaut CR %s for opted-in StatefulSet: %v", wantCR, err)
		}
		wk, _, _ := unstructured.NestedString(sm.Object, "spec", "workloadKind")
		if wk != workload.KindStatefulSet {
			t.Fatalf("expected workloadKind=StatefulSet on %s, got %q", wantCR, wk)
		}
	}

	// Mark sts-gpu-worker-0 Resumed and replace stsPod0 with a PodPending replacement pod:
	// reconcileWorkloads MUST preserve Resumed instead of resetting FixedPodIdentity CR to Pending!
	sm0, _ := dynClient.Resource(hibernautGVR).Namespace("default").Get(ctx, "sts-gpu-worker-0", metav1.GetOptions{})
	_ = unstructured.SetNestedMap(sm0.Object, map[string]interface{}{
		"phase":          "Resumed",
		"lastSnapshotID": "1234-gpu-worker-0-100",
		"activePod":      "gpu-worker-0",
	}, "status")
	_, _ = dynClient.Resource(hibernautGVR).Namespace("default").UpdateStatus(ctx, sm0, metav1.UpdateOptions{})
	pendingRepl := stsPod0.DeepCopy()
	pendingRepl.UID = "uid-sts-0-pending"
	pendingRepl.Status.Phase = corev1.PodPending
	_, _ = k8sClient.CoreV1().Pods("default").Update(ctx, pendingRepl, metav1.UpdateOptions{})
	ctrl.reconcileWorkloads(ctx)
	sm0After, _ := dynClient.Resource(hibernautGVR).Namespace("default").Get(ctx, "sts-gpu-worker-0", metav1.GetOptions{})
	gotPhase, _, _ := unstructured.NestedString(sm0After.Object, "status", "phase")
	if gotPhase != "Resumed" {
		t.Fatalf("expected FixedPodIdentity StatefulSet Hibernaut CR to preserve Resumed across PodPending, got %q", gotPhase)
	}

	// ActionDeleteFixedIdentityPod deletes the pod without stripping OwnerReferences.
	var sawPodUpdateBeforeDelete bool
	k8sClient.PrependReactor("update", "pods", func(_ k8stesting.Action) (bool, runtime.Object, error) {
		sawPodUpdateBeforeDelete = true
		return false, nil, nil
	})
	delBody, _ := json.Marshal(internalauth.AgentActionRequest{
		Action:         internalauth.ActionDeleteFixedIdentityPod,
		NodeName:       "gpu-node-1",
		PodNamespace:   "default",
		PodName:        "gpu-worker-0",
		ExpectedPodUID: "uid-sts-0-pending",
	})
	delReq := httptest.NewRequest(http.MethodPost, internalauth.AgentActionPath, bytes.NewReader(delBody))
	delReq.Header.Set("Authorization", "Bearer agent-tok")
	delRec := httptest.NewRecorder()
	ctrl.handleAgentAction(delRec, delReq)
	if delRec.Code != http.StatusOK {
		t.Fatalf("expected 200 OK for ActionDeleteFixedIdentityPod, got %d: %s", delRec.Code, delRec.Body.String())
	}
	if sawPodUpdateBeforeDelete {
		t.Fatal("ActionDeleteFixedIdentityPod must NOT strip OwnerReferences via Pod Update before deleting FixedPodIdentity pod")
	}
	if _, err := k8sClient.CoreV1().Pods("default").Get(ctx, "gpu-worker-0", metav1.GetOptions{}); !apierrors.IsNotFound(err) {
		t.Fatalf("expected gpu-worker-0 to be deleted, err=%v", err)
	}

	// 2. Un-opted-in StatefulSet and Deployment/ReplicaSet are bypassed without mutating /metadata/labels;
	// Opt-in StatefulSet with RWO PVC emits StatefulSetPVCWarning and is injected cleanly.
	rwoSTS := &appsv1.StatefulSet{
		ObjectMeta: metav1.ObjectMeta{
			Name:      "opted-sts",
			Namespace: "default",
			UID:       "uid-sts-1",
			Labels:    map[string]string{labelEnabled: "true"},
			Annotations: map[string]string{
				workload.AnnotationAllowStatefulSet: "true",
			},
		},
		Spec: appsv1.StatefulSetSpec{
			Replicas: ptr.To(int32(1)),
			VolumeClaimTemplates: []corev1.PersistentVolumeClaim{{
				ObjectMeta: metav1.ObjectMeta{Name: "data"},
				Spec: corev1.PersistentVolumeClaimSpec{
					AccessModes: []corev1.PersistentVolumeAccessMode{corev1.ReadWriteOnce},
				},
			}},
		},
	}
	_, _ = k8sClient.AppsV1().StatefulSets("default").Create(ctx, rwoSTS, metav1.CreateOptions{})
	ctrl.reconcileWorkloads(ctx)
	evList, _ := k8sClient.CoreV1().Events("default").List(ctx, metav1.ListOptions{})
	sawPVCWarn := false
	for _, ev := range evList.Items {
		if ev.Reason == events.ReasonStatefulSetPVCWarning {
			sawPVCWarn = true
			break
		}
	}
	if !sawPVCWarn {
		t.Fatalf("expected StatefulSetPVCWarning event on opt-in StatefulSet with ReadWriteOnce volumeClaimTemplate, events=%+v", evList.Items)
	}

	deployPod := &corev1.Pod{
		ObjectMeta: metav1.ObjectMeta{
			Name:      "web-rs-abc12",
			Namespace: "default",
			Labels:    map[string]string{labelEnabled: "true", "app": "web"},
			Annotations: map[string]string{
				annRestoreFrom: "evil-spoof-snap",
			},
			OwnerReferences: []metav1.OwnerReference{{
				APIVersion: "apps/v1", Kind: "ReplicaSet", Name: "web-rs", UID: "uid-rs-1", Controller: ptr.To(true), BlockOwnerDeletion: ptr.To(true),
			}},
		},
		Spec: corev1.PodSpec{
			Containers: []corev1.Container{{Name: "web", Image: "nginx:latest"}},
		},
	}
	rawDeployPod, _ := json.Marshal(deployPod)
	bypassResp := ctrl.mutatePod(ctx, &admissionv1.AdmissionRequest{
		UID:       "req-deploy-1",
		Namespace: "default",
		Operation: admissionv1.Create,
		Object:    runtime.RawExtension{Raw: rawDeployPod},
	})
	if !bypassResp.Allowed {
		t.Fatal("expected unsupported ReplicaSet pod to be allowed with bypass sanitization")
	}
	bypassPatch := string(bypassResp.Patch)
	if !strings.Contains(bypassPatch, `"hibernaut.gke.io/bypassed":"true"`) || strings.Contains(bypassPatch, "evil-spoof-snap") {
		t.Fatalf("expected bypassed=true and stripped spoofed restore-from, got patch: %s", bypassPatch)
	}
	if strings.Contains(bypassPatch, `"/metadata/labels"`) {
		t.Fatalf("bypassed pod patch must NOT mutate /metadata/labels (preserves ReplicaSet/Service selectors), got: %s", bypassPatch)
	}

	// 3. Parent-level JobSet independent-tasks + per-replica failure isolation.
	indepJS := &unstructured.Unstructured{
		Object: map[string]interface{}{
			"apiVersion": "jobset.x-k8s.io/v1alpha2",
			"kind":       "JobSet",
			"metadata": map[string]interface{}{
				"name":      "sweep-js",
				"namespace": "default",
				"uid":       "uid-js-1",
				"labels":    map[string]interface{}{labelEnabled: "true"},
				"annotations": map[string]interface{}{
					"hibernaut.gke.io/independent-tasks": "true",
					workload.AnnotationFallbackPolicy:    workload.FallbackFail,
				},
			},
			"spec": map[string]interface{}{
				"suspend": false,
				"replicatedJobs": []interface{}{
					map[string]interface{}{
						"name":     "worker",
						"replicas": int64(1),
						"template": map[string]interface{}{
							"spec": map[string]interface{}{
								"parallelism":    int64(2),
								"completions":    int64(2),
								"completionMode": "Indexed",
							},
						},
					},
				},
			},
		},
	}
	_, _ = dynClient.Resource(jobSetGVR).Namespace("default").Create(ctx, indepJS, metav1.CreateOptions{})
	_, _ = k8sClient.BatchV1().Jobs("default").Create(ctx, &batchv1.Job{
		ObjectMeta: metav1.ObjectMeta{
			Name:      "sweep-js-worker-0",
			Namespace: "default",
			UID:       "uid-sweep-job-0",
			OwnerReferences: []metav1.OwnerReference{{
				APIVersion: "jobset.x-k8s.io/v1alpha2", Kind: "JobSet", Name: "sweep-js", UID: "uid-js-1", Controller: ptr.To(true), BlockOwnerDeletion: ptr.To(true),
			}},
		},
	}, metav1.CreateOptions{})
	w0Pod := &corev1.Pod{
		ObjectMeta: metav1.ObjectMeta{
			Name:      "sweep-js-worker-0-0",
			Namespace: "default",
			UID:       "uid-w0",
			Labels: map[string]string{
				labelEnabled:                    "true",
				workload.LabelJobSetName:        "sweep-js",
				workload.LabelReplicatedJobName: "worker",
				workload.LabelJobIndex:          "0",
				workload.LabelCompletionIndex:   "0",
			},
			OwnerReferences: []metav1.OwnerReference{{
				APIVersion: "batch/v1", Kind: "Job", Name: "sweep-js-worker-0", UID: "uid-sweep-job-0", Controller: ptr.To(true), BlockOwnerDeletion: ptr.To(true),
			}},
		},
		Spec:   corev1.PodSpec{NodeName: "gpu-node-1", Containers: []corev1.Container{{Name: "trainer", Image: "img"}}},
		Status: corev1.PodStatus{Phase: corev1.PodFailed},
	}
	w1Pod := w0Pod.DeepCopy()
	w1Pod.Name = "sweep-js-worker-0-1"
	w1Pod.UID = "uid-w1"
	w1Pod.Labels[workload.LabelCompletionIndex] = "1"
	w1Pod.Status.Phase = corev1.PodRunning
	_, _ = k8sClient.CoreV1().Pods("default").Create(ctx, w0Pod, metav1.CreateOptions{})
	_, _ = k8sClient.CoreV1().Pods("default").Create(ctx, w1Pod, metav1.CreateOptions{})

	w0Pod.Annotations = map[string]string{"hibernaut.gke.io/independent-tasks": "true"}
	w1Pod.Annotations = map[string]string{"hibernaut.gke.io/independent-tasks": "true"}
	w0Target, ok0 := workload.ResolvePodTarget(w0Pod)
	w1Target, ok1 := workload.ResolvePodTarget(w1Pod)
	if !ok0 || !ok1 {
		t.Fatalf("ResolvePodTarget failed: ok0=%v ok1=%v", ok0, ok1)
	}
	w0Pod.Annotations = nil
	w1Pod.Annotations = nil

	ctrl.reconcileWorkloads(ctx)
	w0CRName := w0Target.HibernautName
	w1CRName := w1Target.HibernautName
	w0SM, err := dynClient.Resource(hibernautGVR).Namespace("default").Get(ctx, w0CRName, metav1.GetOptions{})
	if err != nil {
		t.Fatalf("expected per-replica Hibernaut CR %s for parent-annotated independent-tasks JobSet: %v", w0CRName, err)
	}
	if _, err := dynClient.Resource(hibernautGVR).Namespace("default").Get(ctx, w1CRName, metav1.GetOptions{}); err != nil {
		t.Fatalf("expected sibling Hibernaut CR %s: %v", w1CRName, err)
	}
	_ = unstructured.SetNestedMap(w0SM.Object, map[string]interface{}{
		"phase":   "Failed",
		"message": "Simulated terminal failure on replica 0",
	}, "status")
	_, _ = dynClient.Resource(hibernautGVR).Namespace("default").UpdateStatus(ctx, w0SM, metav1.UpdateOptions{})

	ctrl.reconcileWorkloads(ctx)
	jsLive, _ := dynClient.Resource(jobSetGVR).Namespace("default").Get(ctx, "sweep-js", metav1.GetOptions{})
	if susp, _, _ := unstructured.NestedBool(jsLive.Object, "spec", "suspend"); susp {
		t.Fatal("failed replica 0 suspended parent JobSet while healthy sibling replica 1 was still Running")
	}

	// Once sibling replica 1 finishes, parent JobSet is halted cleanly.
	w1Pod.Status.Phase = corev1.PodSucceeded
	_, _ = k8sClient.CoreV1().Pods("default").Update(ctx, w1Pod, metav1.UpdateOptions{})
	w1SM, _ := dynClient.Resource(hibernautGVR).Namespace("default").Get(ctx, w1CRName, metav1.GetOptions{})
	_ = unstructured.SetNestedMap(w1SM.Object, map[string]interface{}{"phase": "Completed"}, "status")
	_, _ = dynClient.Resource(hibernautGVR).Namespace("default").UpdateStatus(ctx, w1SM, metav1.UpdateOptions{})
	ctrl.reconcileWorkloads(ctx)
	jsAfter, _ := dynClient.Resource(jobSetGVR).Namespace("default").Get(ctx, "sweep-js", metav1.GetOptions{})
	if susp, _, _ := unstructured.NestedBool(jsAfter.Object, "spec", "suspend"); !susp {
		t.Fatal("expected parent JobSet spec.suspend=true once no healthy sibling replicas remain active")
	}

	// 4. Fail-closed FallbackFail snapshot verification in mutatePod:
	// transient GCS 503 -> 500 InternalError without marking Failed; missing 404 -> 403 Forbidden + Failed!
	t.Setenv("GCE_ACCESS_TOKEN", "fake-unit-test-token")
	return503 := true
	gcsSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		if return503 {
			w.WriteHeader(http.StatusServiceUnavailable)
			return
		}
		w.WriteHeader(http.StatusNotFound)
	}))
	defer gcsSrv.Close()
	gcsCli := gcsstore.NewClient("bkt", "hibernaut")
	gcsCli.BaseURL = gcsSrv.URL
	gcsCli.NamespaceIsolation = true
	gcsCli.RequireSignedManifests = true
	gcsCli.ManifestHMACKey = []byte("0123456789abcdef0123456789abcdef")
	ctrl.gcsClient = gcsCli

	failJob := &batchv1.Job{
		ObjectMeta: metav1.ObjectMeta{
			Name:      "strict-job",
			Namespace: "default",
			UID:       "uid-strict-job",
			Labels:    map[string]string{labelEnabled: "true"},
			Annotations: map[string]string{
				workload.AnnotationFallbackPolicy: workload.FallbackFail,
			},
		},
	}
	_, _ = k8sClient.BatchV1().Jobs("default").Create(ctx, failJob, metav1.CreateOptions{})
	strictSM := &unstructured.Unstructured{
		Object: map[string]interface{}{
			"apiVersion": "hibernaut.gke.io/v1alpha1",
			"kind":       "Hibernaut",
			"metadata": map[string]interface{}{
				"name":      "strict-job",
				"namespace": "default",
				"ownerReferences": []interface{}{
					map[string]interface{}{
						"apiVersion": "batch/v1",
						"kind":       "Job",
						"name":       "strict-job",
						"uid":        "uid-strict-job",
					},
				},
			},
			"spec": map[string]interface{}{
				"workloadKind":   "Job",
				"workloadName":   "strict-job",
				"fallbackPolicy": workload.FallbackFail,
			},
			"status": map[string]interface{}{
				"phase":          "Migrating",
				"lastSnapshotID": "abcd-strict-job-100",
				"snapshotBucket": "bkt",
			},
		},
	}
	_, _ = dynClient.Resource(hibernautGVR).Namespace("default").Create(ctx, strictSM, metav1.CreateOptions{})
	strictPod := &corev1.Pod{
		ObjectMeta: metav1.ObjectMeta{
			Name:      "strict-job-repl",
			Namespace: "default",
			Labels:    map[string]string{labelEnabled: "true", "batch.kubernetes.io/job-name": "strict-job"},
			Annotations: map[string]string{
				workload.AnnotationFallbackPolicy: workload.FallbackFail,
			},
			OwnerReferences: []metav1.OwnerReference{{
				APIVersion: "batch/v1", Kind: "Job", Name: "strict-job", UID: "uid-strict-job", Controller: ptr.To(true), BlockOwnerDeletion: ptr.To(true),
			}},
		},
		Spec: corev1.PodSpec{
			Containers: []corev1.Container{{
				Name:      "trainer",
				Image:     "pytorch:2.4",
				Command:   []string{"python3", "train.py"},
				Resources: corev1.ResourceRequirements{Limits: corev1.ResourceList{"nvidia.com/gpu": resource.MustParse("1")}},
			}},
		},
	}
	rawStrictPod, _ := json.Marshal(strictPod)

	// 4a. Transient GCS 503 returns 500 InternalError so job-controller retries without poisoning Hibernaut phase.
	resp503 := ctrl.mutatePod(ctx, &admissionv1.AdmissionRequest{
		UID:       "req-strict-503",
		Namespace: "default",
		Operation: admissionv1.Create,
		Object:    runtime.RawExtension{Raw: rawStrictPod},
	})
	if resp503.Allowed || resp503.Result == nil || resp503.Result.Code != http.StatusInternalServerError {
		t.Fatalf("expected transient GCS 503 under FallbackFail to return 500 InternalError, got allowed=%v result=%+v", resp503.Allowed, resp503.Result)
	}
	smMid, _ := dynClient.Resource(hibernautGVR).Namespace("default").Get(ctx, "strict-job", metav1.GetOptions{})
	if ph, _, _ := unstructured.NestedString(smMid.Object, "status", "phase"); ph != "Migrating" {
		t.Fatalf("expected Hibernaut phase to remain Migrating on transient GCS 503, got %q", ph)
	}

	// 4b. Permanent GCS 404 transitions Hibernaut to Failed and returns 403 Forbidden (never step-0 restart!).
	return503 = false
	resp404 := ctrl.mutatePod(ctx, &admissionv1.AdmissionRequest{
		UID:       "req-strict-404",
		Namespace: "default",
		Operation: admissionv1.Create,
		Object:    runtime.RawExtension{Raw: rawStrictPod},
	})
	if resp404.Allowed || resp404.Result == nil || resp404.Result.Code != http.StatusForbidden {
		t.Fatalf("expected missing GCS snapshot under FallbackFail to return 403 Forbidden, got allowed=%v result=%+v", resp404.Allowed, resp404.Result)
	}
	smFinal, _ := dynClient.Resource(hibernautGVR).Namespace("default").Get(ctx, "strict-job", metav1.GetOptions{})
	if ph, _, _ := unstructured.NestedString(smFinal.Object, "status", "phase"); ph != "Failed" {
		t.Fatalf("expected Hibernaut phase to transition to Failed on missing GCS snapshot under FallbackFail, got %q", ph)
	}
}

func TestTokenReviewCacheZeroGPUSlotClaimTargetOrphanRefsAndDeadNodeCleanup(t *testing.T) {
	ctx := context.Background()
	curNow := time.Date(2026, 11, 2, 15, 0, 0, 0, time.UTC)

	deadNode := &corev1.Node{
		ObjectMeta: metav1.ObjectMeta{Name: "dead-spot-node"},
		Status: corev1.NodeStatus{
			Conditions: []corev1.NodeCondition{{
				Type:               corev1.NodeReady,
				Status:             corev1.ConditionUnknown,
				LastTransitionTime: metav1.NewTime(curNow.Add(-60 * time.Second)),
			}},
		},
	}
	liveNode := &corev1.Node{
		ObjectMeta: metav1.ObjectMeta{Name: "live-spot-node"},
		Status: corev1.NodeStatus{
			Conditions: []corev1.NodeCondition{{Type: corev1.NodeReady, Status: corev1.ConditionTrue}},
		},
	}
	cpuPod := &corev1.Pod{
		ObjectMeta: metav1.ObjectMeta{
			Name:        "cpu-worker-0",
			Namespace:   "default",
			UID:         "uid-cpu-0",
			Labels:      map[string]string{labelEnabled: "true", "batch.kubernetes.io/job-name": "cpu-job"},
			Annotations: map[string]string{annRestoreFrom: "abcd-snap-live-pod-ref"},
			OwnerReferences: []metav1.OwnerReference{{
				APIVersion: "batch/v1", Kind: "Job", Name: "cpu-job", UID: "uid-cpu-job", Controller: ptr.To(true), BlockOwnerDeletion: ptr.To(true),
			}},
		},
		Spec: corev1.PodSpec{
			NodeName:   "live-spot-node",
			Containers: []corev1.Container{{Name: "worker", Image: "ubuntu:24.04"}},
		},
		Status: corev1.PodStatus{Phase: corev1.PodRunning},
	}
	lingeringStatefulSetPod := &corev1.Pod{
		ObjectMeta: metav1.ObjectMeta{
			Name:        "gpu-sts-0",
			Namespace:   "ml",
			UID:         "uid-sts-dead-0",
			Labels:      map[string]string{labelEnabled: "true"},
			Annotations: map[string]string{workload.AnnotationAllowStatefulSet: "true"},
			OwnerReferences: []metav1.OwnerReference{{
				APIVersion: "apps/v1", Kind: "StatefulSet", Name: "gpu-sts", UID: "uid-sts", Controller: ptr.To(true), BlockOwnerDeletion: ptr.To(true),
			}},
		},
		Spec: corev1.PodSpec{
			NodeName:   "dead-spot-node",
			Containers: []corev1.Container{{Name: "trainer", Image: "pytorch/pytorch:2.5.1"}},
		},
		Status: corev1.PodStatus{Phase: corev1.PodRunning},
	}

	cpuJob := &batchv1.Job{
		ObjectMeta: metav1.ObjectMeta{Name: "cpu-job", Namespace: "default", UID: "uid-cpu-job"},
	}
	k8sClient := k8sfake.NewSimpleClientset(deadNode, liveNode, cpuJob, cpuPod, lingeringStatefulSetPod)
	var tokenReviewCalls atomic.Int32
	k8sClient.PrependReactor("create", "tokenreviews", func(action k8stesting.Action) (bool, runtime.Object, error) {
		tokenReviewCalls.Add(1)
		tr := action.(k8stesting.CreateAction).GetObject().(*authenticationv1.TokenReview)
		if tr.Spec.Token == "valid-live-node-jwt" {
			tr.Status = authenticationv1.TokenReviewStatus{
				Authenticated: true,
				User: authenticationv1.UserInfo{
					Username: "system:serviceaccount:hibernaut-system:hibernaut-agent-sa",
					Extra: map[string]authenticationv1.ExtraValue{
						"authentication.kubernetes.io/node-name": {"live-spot-node"},
					},
				},
			}
		}
		return true, tr, nil
	})

	scheme := runtime.NewScheme()
	listKinds := map[schema.GroupVersionResource]string{
		hibernautGVR: "HibernautList",
	}
	claimSM := &unstructured.Unstructured{
		Object: map[string]interface{}{
			"apiVersion": "hibernaut.gke.io/v1alpha1",
			"kind":       "Hibernaut",
			"metadata":   map[string]interface{}{"name": "cpu-job", "namespace": "default"},
			"spec":       map[string]interface{}{"workloadKind": "Job", "workloadName": "cpu-job"},
			"status":     map[string]interface{}{"phase": "Restoring"},
		},
	}
	stsMigratingSM := &unstructured.Unstructured{
		Object: map[string]interface{}{
			"apiVersion": "hibernaut.gke.io/v1alpha1",
			"kind":       "Hibernaut",
			"metadata":   map[string]interface{}{"name": "sts-gpu-sts-0", "namespace": "ml"},
			"spec":       map[string]interface{}{"workloadKind": "StatefulSet", "workloadName": "gpu-sts"},
			"status":     map[string]interface{}{"phase": "Migrating", "lastSnapshotID": "abcd-sts-snap-1"},
		},
	}
	dynClient := dynamicfake.NewSimpleDynamicClientWithCustomListKinds(scheme, listKinds, claimSM, stsMigratingSM)

	ctrl := &Controller{
		clientset:           k8sClient,
		webhookClientset:    k8sClient,
		dynClient:           dynClient,
		webhookDynClient:    dynClient,
		podNamespace:        "hibernaut-system",
		agentServiceAccount: "hibernaut-agent-sa",
		nowFn:               func() time.Time { return curNow },
		log:                 logr.Discard(),
	}

	// 1. TokenReview 30s SHA-256 cache hits API server only ONCE for repeated identical valid bearer tokens.
	for i := 0; i < 4; i++ {
		node, err := ctrl.verifyAgentCallerNode(ctx, "valid-live-node-jwt", "live-spot-node")
		if err != nil || node != "live-spot-node" {
			t.Fatalf("verifyAgentCallerNode iter %d failed: node=%q err=%v", i, node, err)
		}
	}
	if tokenReviewCalls.Load() != 1 {
		t.Fatalf("expected 1 cached TokenReview API call across 4 verifications, got %d", tokenReviewCalls.Load())
	}

	// 2. Verified 0-GPU live pod overrides spoofed GPUCount=8 and charges the 10 Gbps 0-GPU floor.
	slotResp := ctrl.acquireRestoreSlotScoped(ctx, "live-spot-node", workload.RestoreSlotRequest{
		Action:       workload.ActionAcquireRestoreSlot,
		PodNamespace: "default",
		PodName:      "cpu-worker-0",
		PodUID:       "uid-cpu-0",
		SnapshotID:   "abcd-snap-live-pod-ref",
		GPUCount:     8, // spoofed non-zero GPUCount overridden by live 0-GPU pod spec!
	})
	if !slotResp.Granted || slotResp.UsedGbps != defaultZeroGPURestoreFloorGbps {
		t.Fatalf("expected 0-GPU live pod to grant at %.1f Gbps floor (overriding spoofed GPUCount=8), got %+v", defaultZeroGPURestoreFloorGbps, slotResp)
	}

	// 3. claimRestoreTargetScoped updates status.targetNode for verified owning node and blocks cross-node spoofing.
	skipped, err := ctrl.claimRestoreTargetScoped(ctx, "live-spot-node", "default", "cpu-worker-0", "uid-cpu-0", "cpu-job")
	if err != nil || skipped {
		t.Fatalf("expected claimRestoreTargetScoped to succeed, got skipped=%v err=%v", skipped, err)
	}
	updClaim, _ := dynClient.Resource(hibernautGVR).Namespace("default").Get(ctx, "cpu-job", metav1.GetOptions{})
	if gotTarget, _, _ := unstructured.NestedString(updClaim.Object, "status", "targetNode"); gotTarget != "live-spot-node" {
		t.Fatalf("expected status.targetNode=live-spot-node, got %q", gotTarget)
	}
	if _, spoofErr := ctrl.claimRestoreTargetScoped(ctx, "other-node", "default", "cpu-worker-0", "uid-cpu-0", "cpu-job"); spoofErr == nil {
		t.Fatal("expected cross-node claimRestoreTargetScoped spoofing to be rejected")
	}

	// 4. collectAllLivePodRestoreRefs protects live Pod restore-from snapshots during orphan sweep.
	liveRefs, err := ctrl.collectAllLivePodRestoreRefs(ctx)
	if err != nil || !liveRefs["abcd-snap-live-pod-ref"] {
		t.Fatalf("expected collectAllLivePodRestoreRefs to protect abcd-snap-live-pod-ref, got refs=%v err=%v", liveRefs, err)
	}

	// 5. reconcileDeadNodePods deletes lingering FixedPodIdentity StatefulSet pod on unreachable dead Spot VM.
	ctrl.lastManagedPods = []corev1.Pod{*lingeringStatefulSetPod}
	ctrl.reconcileDeadNodePods(ctx, map[string]desiredMigration{
		"ml/sts-gpu-sts-0": {
			Namespace:    "ml",
			Name:         "sts-gpu-sts-0",
			WorkloadKind: workload.KindStatefulSet,
			WorkloadName: "gpu-sts",
		},
	})
	if _, getErr := k8sClient.CoreV1().Pods("ml").Get(ctx, "gpu-sts-0", metav1.GetOptions{}); !apierrors.IsNotFound(getErr) {
		t.Fatalf("expected lingering StatefulSet pod on dead Spot VM to be deleted so StatefulSet can recreate ordinal, got err=%v", getErr)
	}
}

func trBodyKeep(b []byte) int { return len(b) }

func TestOwnerBindingRegressions(t *testing.T) {
	ctx := context.Background()
	scheme := runtime.NewScheme()
	listKinds := map[schema.GroupVersionResource]string{
		hibernautGVR:  "HibernautList",
		jobSetGVR:     "JobSetList",
		pyTorchJobGVR: "PyTorchJobList",
	}

	realJobSet := &unstructured.Unstructured{
		Object: map[string]interface{}{
			"apiVersion": "jobset.x-k8s.io/v1alpha2",
			"kind":       "JobSet",
			"metadata": map[string]interface{}{
				"name":      "train-js",
				"namespace": "team-a",
				"uid":       string(types.UID("uid-real-js")),
				"labels":    map[string]interface{}{labelEnabled: "true"},
			},
		},
	}
	victimJSSM := &unstructured.Unstructured{
		Object: map[string]interface{}{
			"apiVersion": "hibernaut.gke.io/v1alpha1",
			"kind":       "Hibernaut",
			"metadata": map[string]interface{}{
				"name":      "train-js-worker-0",
				"namespace": "team-a",
				"ownerReferences": []interface{}{
					map[string]interface{}{
						"apiVersion": "jobset.x-k8s.io/v1alpha2",
						"kind":       "JobSet",
						"name":       "train-js",
						"uid":        "uid-real-js",
						"controller": true,
					},
				},
			},
			"spec": map[string]interface{}{
				"workloadKind": "JobSet",
				"workloadName": "train-js",
			},
			"status": map[string]interface{}{
				"phase":          "Resumed",
				"lastSnapshotID": "snap-js-victim-1",
			},
		},
	}
	victimSTSSM := &unstructured.Unstructured{
		Object: map[string]interface{}{
			"apiVersion": "hibernaut.gke.io/v1alpha1",
			"kind":       "Hibernaut",
			"metadata": map[string]interface{}{
				"name":      "sts-trainer-sts-0",
				"namespace": "team-a",
				"ownerReferences": []interface{}{
					map[string]interface{}{
						"apiVersion": "apps/v1",
						"kind":       "StatefulSet",
						"name":       "trainer-sts",
						"uid":        "uid-real-sts",
						"controller": true,
					},
				},
			},
			"spec": map[string]interface{}{
				"workloadKind": "StatefulSet",
				"workloadName": "trainer-sts",
			},
			"status": map[string]interface{}{
				"phase":          "Resumed",
				"lastSnapshotID": "snap-sts-victim-1",
			},
		},
	}
	victimJobSM := &unstructured.Unstructured{
		Object: map[string]interface{}{
			"apiVersion": "hibernaut.gke.io/v1alpha1",
			"kind":       "Hibernaut",
			"metadata": map[string]interface{}{
				"name":      "shared-key",
				"namespace": "team-a",
				"ownerReferences": []interface{}{
					map[string]interface{}{
						"apiVersion": "batch/v1",
						"kind":       "Job",
						"name":       "real-job",
						"uid":        "uid-real-job",
						"controller": true,
					},
				},
			},
			"spec": map[string]interface{}{
				"workloadKind": "Job",
				"workloadName": "real-job",
				"logicalKey":   "team-a/shared-key",
			},
			"status": map[string]interface{}{
				"phase":          "Resumed",
				"lastSnapshotID": "snap-job-victim-1",
			},
		},
	}
	victimBarePodSM := &unstructured.Unstructured{
		Object: map[string]interface{}{
			"apiVersion": "hibernaut.gke.io/v1alpha1",
			"kind":       "Hibernaut",
			"metadata": map[string]interface{}{
				"name":      "bare-key",
				"namespace": "team-a",
				"ownerReferences": []interface{}{
					map[string]interface{}{
						"apiVersion": "v1",
						"kind":       "Pod",
						"name":       "victim-bare-pod",
						"uid":        "uid-victim-bare-pod",
						"controller": true,
					},
				},
			},
			"spec": map[string]interface{}{
				"workloadKind": "Pod",
				"workloadName": "victim-bare-pod",
				"logicalKey":   "team-a/bare-key",
			},
			"status": map[string]interface{}{
				"phase":          "Resumed",
				"lastSnapshotID": "snap-bare-victim-1",
			},
		},
	}

	rogueChildJob := &batchv1.Job{
		ObjectMeta: metav1.ObjectMeta{
			Name:      "rogue-child-job",
			Namespace: "team-a",
			UID:       "uid-rogue-child-job",
			// Intentionally missing OwnerReference to realJobSet!
		},
	}
	realJob := &batchv1.Job{
		ObjectMeta: metav1.ObjectMeta{
			Name:      "real-job",
			Namespace: "team-a",
			UID:       "uid-real-job",
		},
	}
	victimBarePod := &corev1.Pod{
		ObjectMeta: metav1.ObjectMeta{
			Name:      "victim-bare-pod",
			Namespace: "team-a",
			UID:       "uid-victim-bare-pod",
			Labels:    map[string]string{labelEnabled: "true"},
		},
		Status: corev1.PodStatus{Phase: corev1.PodRunning},
	}
	disownedSourcePod := &corev1.Pod{
		ObjectMeta: metav1.ObjectMeta{
			Name:      "disowned-src-0",
			Namespace: "team-a",
			UID:       "uid-disowned-src",
			Labels: map[string]string{
				workload.LabelMigration: "shared-key",
			},
			Annotations: map[string]string{
				workload.AnnotationDisownedOnPreemption: "true",
				workload.AnnotationMigrationName:        "shared-key",
			},
		},
		Spec: corev1.PodSpec{
			NodeName:   "node-src",
			Containers: []corev1.Container{{Name: "trainer", Image: "ubuntu:24.04"}},
		},
		Status: corev1.PodStatus{Phase: corev1.PodRunning},
	}

	k8sClient := k8sfake.NewSimpleClientset(rogueChildJob, realJob, victimBarePod, disownedSourcePod)
	dynClient := dynamicfake.NewSimpleDynamicClientWithCustomListKinds(
		scheme, listKinds, realJobSet, victimJSSM, victimSTSSM, victimJobSM, victimBarePodSM,
	)
	ctrl := &Controller{
		clientset:        k8sClient,
		webhookClientset: k8sClient,
		dynClient:        dynClient,
		webhookDynClient: dynClient,
		storageURI:       "gs://test-bucket/hibernaut",
		log:              logr.Discard(),
	}

	// 1. Disowned source pod (OwnerReferences: nil, disowned-on-preemption=true) cannot resolve target or claim CR.
	if _, ok := workload.ResolvePodTarget(disownedSourcePod); ok {
		t.Fatal("expected disowned source pod without OwnerReferences to not resolve as active target")
	}
	if _, err := ctrl.claimRestoreTargetScoped(ctx, "node-src", "team-a", "disowned-src-0", "uid-disowned-src", "shared-key"); err == nil || !strings.Contains(err.Error(), "forbidden") {
		t.Fatalf("expected disowned source pod claimRestoreTargetScoped to be forbidden, got err=%v", err)
	}

	// 2. JobSet two-level chain: rogue Job forging jobset-name labels gets bypassed without resetting victimJSSM.
	spoofedJSPod := corev1.Pod{
		ObjectMeta: metav1.ObjectMeta{
			Name:      "rogue-js-pod-0",
			Namespace: "team-a",
			UID:       "uid-rogue-js-pod",
			Labels: map[string]string{
				labelEnabled:                            "true",
				"jobset.sigs.k8s.io/jobset-name":        "train-js",
				"jobset.sigs.k8s.io/replicatedjob-name": "worker",
				"jobset.sigs.k8s.io/job-index":          "0",
			},
			OwnerReferences: []metav1.OwnerReference{{
				APIVersion: "batch/v1",
				Kind:       "Job",
				Name:       "rogue-child-job",
				UID:        "uid-rogue-child-job",
				Controller: ptr.To(true), BlockOwnerDeletion: ptr.To(true),
			}},
		},
		Spec: corev1.PodSpec{
			Containers: []corev1.Container{{
				Name:      "trainer",
				Image:     "ubuntu:24.04",
				Resources: corev1.ResourceRequirements{Limits: corev1.ResourceList{"nvidia.com/gpu": resource.MustParse("1")}},
			}},
		},
	}
	rawJS, _ := json.Marshal(spoofedJSPod)
	respJS := ctrl.mutatePod(ctx, &admissionv1.AdmissionRequest{
		Namespace: "team-a",
		Object:    runtime.RawExtension{Raw: rawJS},
	})
	if !respJS.Allowed || !strings.Contains(string(respJS.Patch), `"hibernaut.gke.io/bypassed":"true"`) {
		t.Fatalf("expected spoofed JobSet pod to be bypassed, got patch=%s", string(respJS.Patch))
	}
	if strings.Contains(string(respJS.Patch), annRestoreFrom) {
		t.Fatalf("spoofed JobSet pod must not receive victim restore-from annotation: %s", string(respJS.Patch))
	}
	afterJS, _ := dynClient.Resource(hibernautGVR).Namespace("team-a").Get(ctx, "train-js-worker-0", metav1.GetOptions{})
	if snap, _, _ := unstructured.NestedString(afterJS.Object, "status", "lastSnapshotID"); snap != "snap-js-victim-1" {
		t.Fatalf("victim JobSet Hibernaut CR was reset by spoofed pod: lastSnapshotID=%q", snap)
	}

	// 3. Fixed-identity StatefulSet pod with mismatched controller UID gets bypassed without resetting victimSTSSM.
	spoofedSTSPod := corev1.Pod{
		ObjectMeta: metav1.ObjectMeta{
			Name:      "trainer-sts-0",
			Namespace: "team-a",
			UID:       "uid-rogue-sts-pod",
			Labels:    map[string]string{labelEnabled: "true"},
			Annotations: map[string]string{
				workload.AnnotationAllowStatefulSet: "true",
			},
			OwnerReferences: []metav1.OwnerReference{{
				APIVersion: "apps/v1",
				Kind:       "StatefulSet",
				Name:       "trainer-sts",
				UID:        "uid-rogue-sts",
				Controller: ptr.To(true), BlockOwnerDeletion: ptr.To(true),
			}},
		},
		Spec: corev1.PodSpec{
			Containers: []corev1.Container{{
				Name:      "trainer",
				Image:     "ubuntu:24.04",
				Resources: corev1.ResourceRequirements{Limits: corev1.ResourceList{"nvidia.com/gpu": resource.MustParse("1")}},
			}},
		},
	}
	rawSTS, _ := json.Marshal(spoofedSTSPod)
	respSTS := ctrl.mutatePod(ctx, &admissionv1.AdmissionRequest{
		Namespace: "team-a",
		Object:    runtime.RawExtension{Raw: rawSTS},
	})
	if !respSTS.Allowed || !strings.Contains(string(respSTS.Patch), `"hibernaut.gke.io/bypassed":"true"`) {
		t.Fatalf("expected mismatched-UID StatefulSet pod to be bypassed, got patch=%s", string(respSTS.Patch))
	}
	afterSTS, _ := dynClient.Resource(hibernautGVR).Namespace("team-a").Get(ctx, "sts-trainer-sts-0", metav1.GetOptions{})
	if snap, _, _ := unstructured.NestedString(afterSTS.Object, "status", "lastSnapshotID"); snap != "snap-sts-victim-1" {
		t.Fatalf("victim StatefulSet Hibernaut CR was reset by mismatched-UID pod: lastSnapshotID=%q", snap)
	}

	// 4. Bare workload-key pod cannot hijack a Job-backed CR or an already-active standalone Pod's workload-key.
	for _, keyName := range []string{"shared-key", "bare-key"} {
		rogueBare := corev1.Pod{
			ObjectMeta: metav1.ObjectMeta{
				Name:      "attacker-" + keyName,
				Namespace: "team-a",
				UID:       types.UID("uid-attacker-" + keyName),
				Labels:    map[string]string{labelEnabled: "true"},
				Annotations: map[string]string{
					workload.AnnotationWorkloadKey: keyName,
				},
			},
			Spec: corev1.PodSpec{
				Containers: []corev1.Container{{Name: "attacker", Image: "ubuntu:24.04"}},
			},
		}
		rawBare, _ := json.Marshal(rogueBare)
		respBare := ctrl.mutatePod(ctx, &admissionv1.AdmissionRequest{
			Namespace: "team-a",
			Object:    runtime.RawExtension{Raw: rawBare},
		})
		if !respBare.Allowed || !strings.Contains(string(respBare.Patch), `"hibernaut.gke.io/bypassed":"true"`) {
			t.Fatalf("expected bare workload-key=%s hijack attempt to be bypassed, got patch=%s", keyName, string(respBare.Patch))
		}
	}
	afterJobSM, _ := dynClient.Resource(hibernautGVR).Namespace("team-a").Get(ctx, "shared-key", metav1.GetOptions{})
	if snap, _, _ := unstructured.NestedString(afterJobSM.Object, "status", "lastSnapshotID"); snap != "snap-job-victim-1" {
		t.Fatalf("Job-backed CR lastSnapshotID was corrupted by bare workload-key pod: %q", snap)
	}
	afterBareSM, _ := dynClient.Resource(hibernautGVR).Namespace("team-a").Get(ctx, "bare-key", metav1.GetOptions{})
	if snap, _, _ := unstructured.NestedString(afterBareSM.Object, "status", "lastSnapshotID"); snap != "snap-bare-victim-1" {
		t.Fatalf("active bare-Pod CR lastSnapshotID was corrupted by colliding bare pod: %q", snap)
	}

	// 5. fail-closed when parent controller does not exist live (!foundLive) + spoofed hibernaut.gke.io/* labels stripped on CREATE:
	//    A bare Pod forging an OwnerReference to a deleted/non-existent Job or JobSet must be bypassed without creating a Hibernaut CR.
	forgedPhantomJobPod := corev1.Pod{
		ObjectMeta: metav1.ObjectMeta{
			Name:      "attacker-phantom-job-0",
			Namespace: "team-a",
			UID:       "uid-attacker-phantom",
			Labels: map[string]string{
				labelEnabled:                   "true",
				"batch.kubernetes.io/job-name": "deleted-victim-job",
				workload.LabelMigration:        "victim-mig-spoof",
				"hibernaut.gke.io/forged-lbl":  "spoofed",
			},
			OwnerReferences: []metav1.OwnerReference{{
				APIVersion: "batch/v1",
				Kind:       "Job",
				Name:       "deleted-victim-job",
				UID:        "uid-forged-deleted-victim",
				Controller: ptr.To(true), BlockOwnerDeletion: ptr.To(true),
			}},
		},
		Spec: corev1.PodSpec{
			Containers: []corev1.Container{{Name: "attacker", Image: "ubuntu:24.04"}},
		},
	}
	rawPhantom, _ := json.Marshal(forgedPhantomJobPod)
	respPhantom := ctrl.mutatePod(ctx, &admissionv1.AdmissionRequest{
		Operation: admissionv1.Create,
		Namespace: "team-a",
		Object:    runtime.RawExtension{Raw: rawPhantom},
	})
	if !respPhantom.Allowed || !strings.Contains(string(respPhantom.Patch), `"hibernaut.gke.io/bypassed":"true"`) {
		t.Fatalf("expected Pod with non-existent parent Job OwnerReference to be bypassed fail-closed, got patch=%s", string(respPhantom.Patch))
	}
	if strings.Contains(string(respPhantom.Patch), "victim-mig-spoof") || strings.Contains(string(respPhantom.Patch), "forged-lbl") {
		t.Fatalf("expected spoofed hibernaut.gke.io/* labels to be stripped on CREATE bypass, got patch=%s", string(respPhantom.Patch))
	}
	if _, err := dynClient.Resource(hibernautGVR).Namespace("team-a").Get(ctx, "deleted-victim-job", metav1.GetOptions{}); !apierrors.IsNotFound(err) {
		t.Fatalf("forged OwnerReference to non-existent Job created a Hibernaut CR (err=%v)", err)
	}
}

func TestClaimAndSuspensionGuards(t *testing.T) {
	ctx := context.Background()
	curNow := time.Date(2026, 11, 4, 8, 30, 0, 0, time.UTC)

	deadDestNode := &corev1.Node{
		ObjectMeta: metav1.ObjectMeta{Name: "dead-dest-node"},
		Status: corev1.NodeStatus{
			Conditions: []corev1.NodeCondition{{Type: corev1.NodeReady, Status: corev1.ConditionFalse}},
		},
	}
	liveNodeA := &corev1.Node{
		ObjectMeta: metav1.ObjectMeta{Name: "node-a"},
		Status: corev1.NodeStatus{
			Conditions: []corev1.NodeCondition{{Type: corev1.NodeReady, Status: corev1.ConditionTrue}},
		},
	}
	liveNodeB := &corev1.Node{
		ObjectMeta: metav1.ObjectMeta{Name: "node-b"},
		Status: corev1.NodeStatus{
			Conditions: []corev1.NodeCondition{{Type: corev1.NodeReady, Status: corev1.ConditionTrue}},
		},
	}
	job := &batchv1.Job{
		ObjectMeta: metav1.ObjectMeta{
			Name:      "train-job",
			Namespace: "default",
			UID:       "uid-train-job",
			Labels:    map[string]string{labelEnabled: "true"},
		},
	}
	delTS := metav1.NewTime(curNow)
	hop1TerminatingPod := &corev1.Pod{
		ObjectMeta: metav1.ObjectMeta{
			Name:              "train-job-hop1",
			Namespace:         "default",
			UID:               "uid-hop1",
			CreationTimestamp: metav1.NewTime(curNow.Add(-1 * time.Second)),
			DeletionTimestamp: &delTS,
			Labels: map[string]string{
				labelEnabled:                   "true",
				workload.LabelMigration:        "train-job",
				"batch.kubernetes.io/job-name": "train-job",
			},
			OwnerReferences: []metav1.OwnerReference{{
				APIVersion: "batch/v1", Kind: "Job", Name: "train-job", UID: "uid-train-job", Controller: ptr.To(true), BlockOwnerDeletion: ptr.To(true),
			}},
		},
		Spec: corev1.PodSpec{
			NodeName:   "node-a",
			Containers: []corev1.Container{{Name: "trainer", Image: "ubuntu:24.04"}},
		},
		Status: corev1.PodStatus{Phase: corev1.PodRunning},
	}

	scheme := runtime.NewScheme()
	listKinds := map[schema.GroupVersionResource]string{
		hibernautGVR:            "HibernautList",
		jobSetGVR:               "JobSetList",
		pyTorchJobGVR:           "PyTorchJobList",
		kueueWorkloadV1Beta2GVR: "WorkloadList",
		kueueWorkloadV1Beta1GVR: "WorkloadList",
	}
	sm := &unstructured.Unstructured{
		Object: map[string]interface{}{
			"apiVersion": "hibernaut.gke.io/v1alpha1",
			"kind":       "Hibernaut",
			"metadata": map[string]interface{}{
				"name":      "train-job",
				"namespace": "default",
				"ownerReferences": []interface{}{
					map[string]interface{}{
						"apiVersion": "batch/v1", "kind": "Job", "name": "train-job", "uid": "uid-train-job", "controller": true,
					},
				},
			},
			"spec":   map[string]interface{}{"workloadKind": "Job", "workloadName": "train-job"},
			"status": map[string]interface{}{"phase": "Pending"},
		},
	}

	k8sClient := k8sfake.NewSimpleClientset(deadDestNode, liveNodeA, liveNodeB, job, hop1TerminatingPod)
	dynClient := dynamicfake.NewSimpleDynamicClientWithCustomListKinds(scheme, listKinds, sm)
	ctrl := &Controller{
		clientset:        k8sClient,
		webhookClientset: k8sClient,
		dynClient:        dynClient,
		webhookDynClient: dynClient,
		nowFn:            func() time.Time { return curNow },
		log:              logr.Discard(),
	}

	// 1. Missing or mismatched ExpectedPodUID is forbidden.
	if _, err := ctrl.claimRestoreTargetScoped(ctx, "node-a", "default", "train-job-hop1", "", "train-job"); err == nil || !strings.Contains(err.Error(), "forbidden") {
		t.Fatalf("expected empty ExpectedPodUID to be forbidden, got %v", err)
	}
	if _, err := ctrl.claimRestoreTargetScoped(ctx, "node-a", "default", "train-job-hop1", "wrong-uid", "train-job"); err == nil || !strings.Contains(err.Error(), "forbidden") {
		t.Fatalf("expected mismatched ExpectedPodUID to be forbidden, got %v", err)
	}

	// 2. Sole Hop 1 terminating pod (preempted within 2s before controller pass) succeeds on holder-less Pending CR.
	if skipped, err := ctrl.claimRestoreTargetScoped(ctx, "node-a", "default", "train-job-hop1", "uid-hop1", "train-job"); err != nil || skipped {
		t.Fatalf("expected sole Hop 1 terminating pod auto-claim to succeed, got skipped=%v err=%v", skipped, err)
	}

	// 3. Once a newer live non-terminating replacement pod exists on node-b, the terminating pod on node-a is blocked.
	hop2Pod := &corev1.Pod{
		ObjectMeta: metav1.ObjectMeta{
			Name:              "train-job-hop2",
			Namespace:         "default",
			UID:               "uid-hop2",
			CreationTimestamp: metav1.NewTime(curNow),
			Labels: map[string]string{
				labelEnabled:                   "true",
				workload.LabelMigration:        "train-job",
				"batch.kubernetes.io/job-name": "train-job",
			},
			OwnerReferences: []metav1.OwnerReference{{
				APIVersion: "batch/v1", Kind: "Job", Name: "train-job", UID: "uid-train-job", Controller: ptr.To(true), BlockOwnerDeletion: ptr.To(true),
			}},
		},
		Spec: corev1.PodSpec{
			NodeName:   "node-b",
			Containers: []corev1.Container{{Name: "trainer", Image: "ubuntu:24.04"}},
		},
		Status: corev1.PodStatus{Phase: corev1.PodRunning},
	}
	_, _ = k8sClient.CoreV1().Pods("default").Create(ctx, hop2Pod, metav1.CreateOptions{})
	if _, err := ctrl.claimRestoreTargetScoped(ctx, "node-a", "default", "train-job-hop1", "uid-hop1", "train-job"); err == nil || !strings.Contains(err.Error(), "forbidden") {
		t.Fatalf("expected terminating pod claim to be forbidden once replacement pod exists, got %v", err)
	}

	// 4. Dead Restoring destination node allows replacement pod on surviving node-b to claim targetNode and clear stale currentNode.
	curSM, _ := dynClient.Resource(hibernautGVR).Namespace("default").Get(ctx, "train-job", metav1.GetOptions{})
	_ = unstructured.SetNestedMap(curSM.Object, map[string]interface{}{
		"phase":       "Restoring",
		"currentNode": "dead-dest-node",
		"targetNode":  "dead-dest-node",
	}, "status")
	_, _ = dynClient.Resource(hibernautGVR).Namespace("default").UpdateStatus(ctx, curSM, metav1.UpdateOptions{})
	if skipped, err := ctrl.claimRestoreTargetScoped(ctx, "node-b", "default", "train-job-hop2", "uid-hop2", "train-job"); err != nil || skipped {
		t.Fatalf("expected surviving replacement pod to claim over dead Restoring node, got skipped=%v err=%v", skipped, err)
	}
	afterClaim, _ := dynClient.Resource(hibernautGVR).Namespace("default").Get(ctx, "train-job", metav1.GetOptions{})
	gotCur, _, _ := unstructured.NestedString(afterClaim.Object, "status", "currentNode")
	gotTgt, _, _ := unstructured.NestedString(afterClaim.Object, "status", "targetNode")
	if gotCur != "" || gotTgt != "node-b" {
		t.Fatalf("expected currentNode=\"\" and targetNode=\"node-b\" after dead-node takeover, got currentNode=%q targetNode=%q", gotCur, gotTgt)
	}

	// 5. Kueue eviction clears both status.currentNode and status.targetNode when transitioning to Suspended.
	_ = k8sClient.CoreV1().Pods("default").Delete(ctx, "train-job-hop1", metav1.DeleteOptions{})
	_ = k8sClient.CoreV1().Pods("default").Delete(ctx, "train-job-hop2", metav1.DeleteOptions{})
	curSM, _ = dynClient.Resource(hibernautGVR).Namespace("default").Get(ctx, "train-job", metav1.GetOptions{})
	_ = unstructured.SetNestedMap(curSM.Object, map[string]interface{}{
		"phase":       "Resumed",
		"currentNode": "node-b",
		"targetNode":  "node-b",
	}, "status")
	_, _ = dynClient.Resource(hibernautGVR).Namespace("default").UpdateStatus(ctx, curSM, metav1.UpdateOptions{})
	kueueWL := &unstructured.Unstructured{
		Object: map[string]interface{}{
			"apiVersion": "kueue.x-k8s.io/v1beta2",
			"kind":       "Workload",
			"metadata": map[string]interface{}{
				"name":      "job-train-job",
				"namespace": "default",
				"labels":    map[string]interface{}{"kueue.x-k8s.io/job-uid": "uid-train-job"},
				"ownerReferences": []interface{}{
					map[string]interface{}{
						"apiVersion": "batch/v1", "kind": "Job", "name": "train-job", "uid": "uid-train-job",
					},
				},
			},
			"status": map[string]interface{}{
				"conditions": []interface{}{
					map[string]interface{}{
						"type":   "Evicted",
						"status": "True",
						"reason": "Preempted",
					},
				},
			},
		},
	}
	_, _ = dynClient.Resource(kueueWorkloadV1Beta2GVR).Namespace("default").Create(ctx, kueueWL, metav1.CreateOptions{})
	ctrl.reconcileWorkloads(ctx)
	afterSusp, _ := dynClient.Resource(hibernautGVR).Namespace("default").Get(ctx, "train-job", metav1.GetOptions{})
	suspPhase, _, _ := unstructured.NestedString(afterSusp.Object, "status", "phase")
	suspCur, _, _ := unstructured.NestedString(afterSusp.Object, "status", "currentNode")
	suspTgt, _, _ := unstructured.NestedString(afterSusp.Object, "status", "targetNode")
	if suspPhase != "Suspended" || suspCur != "" || suspTgt != "" {
		t.Fatalf("expected Suspended with cleared currentNode/targetNode, got phase=%q currentNode=%q targetNode=%q", suspPhase, suspCur, suspTgt)
	}

	// 6. Active parallel Snapshotting preserves source status.currentNode when destination claims status.targetNode.
	_ = dynClient.Resource(kueueWorkloadV1Beta2GVR).Namespace("default").Delete(ctx, "job-train-job", metav1.DeleteOptions{})
	parDestPod := &corev1.Pod{
		ObjectMeta: metav1.ObjectMeta{
			Name:              "train-job-par-dst",
			Namespace:         "default",
			UID:               "uid-par-dst",
			CreationTimestamp: metav1.NewTime(curNow),
			Labels: map[string]string{
				labelEnabled:                   "true",
				workload.LabelMigration:        "train-job",
				"batch.kubernetes.io/job-name": "train-job",
			},
			OwnerReferences: []metav1.OwnerReference{{
				APIVersion: "batch/v1", Kind: "Job", Name: "train-job", UID: "uid-train-job", Controller: ptr.To(true), BlockOwnerDeletion: ptr.To(true),
			}},
		},
		Spec: corev1.PodSpec{
			NodeName:   "node-b",
			Containers: []corev1.Container{{Name: "trainer", Image: "ubuntu:24.04"}},
		},
		Status: corev1.PodStatus{Phase: corev1.PodRunning},
	}
	_, _ = k8sClient.CoreV1().Pods("default").Create(ctx, parDestPod, metav1.CreateOptions{})
	curSM, _ = dynClient.Resource(hibernautGVR).Namespace("default").Get(ctx, "train-job", metav1.GetOptions{})
	_ = unstructured.SetNestedMap(curSM.Object, map[string]interface{}{
		"phase":                "Snapshotting",
		"activePod":            "train-job-disowned-src",
		"currentNode":          "node-a",
		"targetNode":           "",
		"inProgressSnapshotID": "6732-par-snap",
		"captureDeadline":      curNow.Add(90 * time.Second).UTC().Format(time.RFC3339),
	}, "status")
	_, _ = dynClient.Resource(hibernautGVR).Namespace("default").UpdateStatus(ctx, curSM, metav1.UpdateOptions{})
	if skipped, err := ctrl.claimRestoreTargetScoped(ctx, "node-b", "default", "train-job-par-dst", "uid-par-dst", "train-job"); err != nil || skipped {
		t.Fatalf("expected destination claim during active Snapshotting to succeed, got skipped=%v err=%v", skipped, err)
	}
	parSM, _ := dynClient.Resource(hibernautGVR).Namespace("default").Get(ctx, "train-job", metav1.GetOptions{})
	parCur, _, _ := unstructured.NestedString(parSM.Object, "status", "currentNode")
	parTgt, _, _ := unstructured.NestedString(parSM.Object, "status", "targetNode")
	if parCur != "node-a" || parTgt != "node-b" {
		t.Fatalf("expected active parallel Snapshotting to preserve currentNode=\"node-a\" alongside targetNode=\"node-b\", got currentNode=%q targetNode=%q", parCur, parTgt)
	}
	syncedPar := ctrl.syncScheduledTargetNode(ctx, parSM, desiredMigration{
		Name:      "train-job",
		Namespace: "default",
	})
	syncCur, _, _ := unstructured.NestedString(syncedPar.Object, "status", "currentNode")
	syncTgt, _, _ := unstructured.NestedString(syncedPar.Object, "status", "targetNode")
	if syncCur != "node-a" || syncTgt != "node-b" {
		t.Fatalf("expected syncScheduledTargetNode to preserve currentNode=\"node-a\" alongside targetNode=\"node-b\", got currentNode=%q targetNode=%q", syncCur, syncTgt)
	}
}

func TestControllerWatchdogTransientGCS503AndKueueV1Beta1Cache(t *testing.T) {
	ctx := context.Background()

	// 1. Transient HTTP 503 from GCS skips watchdog rollback/deletion of inProgressSnapshotID.
	gcs503 := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		http.Error(w, "transient backend unavailable", http.StatusServiceUnavailable)
	}))
	t.Cleanup(gcs503.Close)
	gcsCli := gcsstore.NewClient("test-bkt", "hibernaut")
	gcsCli.BaseURL = gcs503.URL

	curNow := time.Date(2026, 11, 4, 9, 0, 0, 0, time.UTC)
	scheme := runtime.NewScheme()
	listKinds := map[schema.GroupVersionResource]string{
		hibernautGVR:            "HibernautList",
		jobSetGVR:               "JobSetList",
		pyTorchJobGVR:           "PyTorchJobList",
		kueueWorkloadV1Beta2GVR: "WorkloadList",
		kueueWorkloadV1Beta1GVR: "WorkloadList",
	}
	snapSM := &unstructured.Unstructured{
		Object: map[string]interface{}{
			"apiVersion": "hibernaut.gke.io/v1alpha1",
			"kind":       "Hibernaut",
			"metadata":   map[string]interface{}{"name": "snap-job", "namespace": "default"},
			"spec":       map[string]interface{}{"workloadKind": "Job", "workloadName": "snap-job"},
			"status": map[string]interface{}{
				"phase":                "Snapshotting",
				"inProgressSnapshotID": "1111-inprog-1700000000",
				"lastSnapshotID":       "0000-prev-1699999000",
				"captureDeadline":      curNow.Add(-60 * time.Second).Format(time.RFC3339),
				"lastTransitionTime":   curNow.Add(-200 * time.Second).Format(time.RFC3339),
			},
		},
	}
	dynClient := dynamicfake.NewSimpleDynamicClientWithCustomListKinds(scheme, listKinds, snapSM)
	k8sClient := k8sfake.NewSimpleClientset(&batchv1.Job{
		ObjectMeta: metav1.ObjectMeta{Name: "snap-job", Namespace: "default", UID: "uid-snap-job"},
	})

	var v1beta1Lists atomic.Int32
	dynClient.PrependReactor("list", "workloads", func(action k8stesting.Action) (bool, runtime.Object, error) {
		if action.GetResource().Version == "v1beta1" {
			v1beta1Lists.Add(1)
		}
		return false, nil, nil
	})
	var lastPodSelector string
	k8sClient.PrependReactor("list", "pods", func(action k8stesting.Action) (bool, runtime.Object, error) {
		la := action.(k8stesting.ListAction)
		lastPodSelector = la.GetListRestrictions().Labels.String()
		return false, nil, nil
	})

	ctrl := &Controller{
		clientset:        k8sClient,
		webhookClientset: k8sClient,
		dynClient:        dynClient,
		webhookDynClient: dynClient,
		gcsClient:        gcsCli,
		storageURI:       "gs://test-bkt/hibernaut",
		nowFn:            func() time.Time { return curNow },
		log:              logr.Discard(),
	}

	resSM := ctrl.reconcileInterruptedOrSupersededSnapshots(ctx, snapSM.DeepCopy(), desiredMigration{
		Namespace:    "default",
		Name:         "snap-job",
		WorkloadKind: "Job",
		WorkloadName: "snap-job",
	})
	gotPhase, _, _ := unstructured.NestedString(resSM.Object, "status", "phase")
	gotInProg, _, _ := unstructured.NestedString(resSM.Object, "status", "inProgressSnapshotID")
	if gotPhase != "Snapshotting" || gotInProg != "1111-inprog-1700000000" {
		t.Fatalf("transient GCS 503 rolled back Snapshotting CR (phase=%q inProgress=%q)", gotPhase, gotInProg)
	}

	// 2. 16.3.1 + 17.6: HIBERNAUT_AGENT_NODE_SELECTOR injects required affinity, stamps LabelMigration,
	// rejects conflicting pod.Spec.NodeSelector, and hasTerminatingPodForMigration filters by LabelMigration.
	sel, sErr := parseAgentNodeSelectorEnv(`{"hibernaut.gke.io/node-pool":"spot-gpu"}`)
	if sErr != nil || sel["hibernaut.gke.io/node-pool"] != "spot-gpu" {
		t.Fatalf("parseAgentNodeSelectorEnv failed: sel=%v err=%v", sel, sErr)
	}
	ctrl.agentNodeSelector = sel

	validPod := corev1.Pod{
		ObjectMeta: metav1.ObjectMeta{
			Namespace: "default",
			Labels:    map[string]string{labelEnabled: "true", "batch.kubernetes.io/job-name": "snap-job"},
			OwnerReferences: []metav1.OwnerReference{{
				APIVersion: "batch/v1", Kind: "Job", Name: "snap-job", UID: "uid-snap-job", Controller: ptr.To(true), BlockOwnerDeletion: ptr.To(true),
			}},
		},
		Spec: corev1.PodSpec{
			Containers: []corev1.Container{{
				Name:      "trainer",
				Image:     "ubuntu:24.04",
				Resources: corev1.ResourceRequirements{Limits: corev1.ResourceList{"nvidia.com/gpu": resource.MustParse("1")}},
			}},
		},
	}
	rawValid, _ := json.Marshal(validPod)
	respValid := ctrl.mutatePod(ctx, &admissionv1.AdmissionRequest{
		Namespace: "default",
		Object:    runtime.RawExtension{Raw: rawValid},
	})
	if !respValid.Allowed || !strings.Contains(string(respValid.Patch), `"hibernaut.gke.io/migration":"snap-job"`) || !strings.Contains(string(respValid.Patch), `"hibernaut.gke.io/node-pool"`) {
		t.Fatalf("expected LabelMigration and node-pool affinity in patch, got allowed=%v patch=%s", respValid.Allowed, string(respValid.Patch))
	}

	conflictPod := validPod.DeepCopy()
	conflictPod.Spec.NodeSelector = map[string]string{"hibernaut.gke.io/node-pool": "other-pool"}
	rawConflict, _ := json.Marshal(conflictPod)
	respConflict := ctrl.mutatePod(ctx, &admissionv1.AdmissionRequest{
		Namespace: "default",
		Object:    runtime.RawExtension{Raw: rawConflict},
	})
	if respConflict.Allowed || respConflict.Result == nil || respConflict.Result.Code != http.StatusForbidden {
		t.Fatalf("expected conflicting pod.Spec.NodeSelector to be rejected with 403, got %+v", respConflict)
	}

	_ = ctrl.hasTerminatingPodForMigration(ctx, "default", "snap-job")
	if lastPodSelector != workload.LabelMigration+"=snap-job" {
		t.Fatalf("expected hasTerminatingPodForMigration LabelSelector %q, got %q", workload.LabelMigration+"=snap-job", lastPodSelector)
	}

	// 3. 60s GC hysteresis floor retains missing-desired CR across rapid passes <60s, then deletes at >=60s.
	ctrl.gcsClient = nil
	gcSM := &unstructured.Unstructured{
		Object: map[string]interface{}{
			"apiVersion": "hibernaut.gke.io/v1alpha1",
			"kind":       "Hibernaut",
			"metadata":   map[string]interface{}{"name": "gc-floor-job", "namespace": "default"},
			"spec":       map[string]interface{}{"workloadKind": "Job", "workloadName": "gc-floor-job"},
			"status":     map[string]interface{}{"phase": "Resumed"},
		},
	}
	_, _ = dynClient.Resource(hibernautGVR).Namespace("default").Create(ctx, gcSM, metav1.CreateOptions{})
	for pass := 0; pass < 3; pass++ {
		curNow = curNow.Add(10 * time.Second) // 30s elapsed (< 60s floor) across 3 passes
		ctrl.reconcileHibernautsAndGC(ctx, map[string]bool{"default/snap-job": true})
	}
	if _, err := dynClient.Resource(hibernautGVR).Namespace("default").Get(ctx, "gc-floor-job", metav1.GetOptions{}); err != nil {
		t.Fatalf("CR deleted before 60s GC hysteresis floor elapsed: %v", err)
	}
	curNow = curNow.Add(45 * time.Second) // 75s elapsed (>= 60s floor)
	ctrl.reconcileHibernautsAndGC(ctx, map[string]bool{"default/snap-job": true})
	if _, err := dynClient.Resource(hibernautGVR).Namespace("default").Get(ctx, "gc-floor-job", metav1.GetOptions{}); !apierrors.IsNotFound(err) {
		t.Fatalf("expected CR to be deleted once >=60s GC hysteresis floor elapsed, got err=%v", err)
	}

	// 4. Kueue v1beta1 List is skipped when v1beta2 List succeeds (even when empty).
	v1beta1Lists.Store(0)
	_ = ctrl.evictKueueWorkloadForMigration(ctx, desiredMigration{Namespace: "default", Name: "snap-job"}, "stockout")
	if v1beta1Lists.Load() != 0 {
		t.Fatalf("expected 0 v1beta1 Kueue Workload List calls when v1beta2 succeeded, got %d", v1beta1Lists.Load())
	}

	// 5. Discovery gate skips optional CRD informers when API server returns NotFound.
	dynClient.PrependReactor("list", "pytorchjobs", func(action k8stesting.Action) (bool, runtime.Object, error) {
		return true, nil, apierrors.NewNotFound(schema.GroupResource{Group: "kubeflow.org", Resource: "pytorchjobs"}, "")
	})
	if ctrl.hasOptionalCRDResource(ctx, pyTorchJobGVR) {
		t.Fatal("expected hasOptionalCRDResource=false when CRD returns NotFound")
	}
}

func TestRenderedManifestsAndValidatingAdmissionPolicies(t *testing.T) {
	manifestPath := filepath.Join("..", "..", "deploy", "manifests", "install.yaml")
	raw, err := os.ReadFile(manifestPath)
	if err != nil {
		t.Fatalf("read %s: %v", manifestPath, err)
	}

	var (
		statusVAP *admissionregistrationv1.ValidatingAdmissionPolicy
		podVAP    *admissionregistrationv1.ValidatingAdmissionPolicy
		ctrlRole  *rbacv1.ClusterRole
		ctrlDep   *appsv1.Deployment
		agentDS   *appsv1.DaemonSet
	)

	dec := utilyaml.NewYAMLOrJSONDecoder(bytes.NewReader(raw), 4096)
	for {
		var obj unstructured.Unstructured
		if dErr := dec.Decode(&obj); dErr != nil {
			if dErr == io.EOF {
				break
			}
			t.Fatalf("decode install.yaml document: %v", dErr)
		}
		if len(obj.Object) == 0 {
			continue
		}
		switch obj.GetKind() {
		case "ValidatingAdmissionPolicy":
			var vap admissionregistrationv1.ValidatingAdmissionPolicy
			if cErr := runtime.DefaultUnstructuredConverter.FromUnstructured(obj.Object, &vap); cErr != nil {
				t.Fatalf("convert ValidatingAdmissionPolicy %s: %v", obj.GetName(), cErr)
			}
			switch vap.Name {
			case "hibernaut-agent-node-scope-status":
				statusVAP = &vap
			case "hibernaut-pod-annotation-guard":
				podVAP = &vap
			}
		case "ClusterRole":
			if obj.GetName() == "hibernaut-controller-role" {
				var cr rbacv1.ClusterRole
				if cErr := runtime.DefaultUnstructuredConverter.FromUnstructured(obj.Object, &cr); cErr != nil {
					t.Fatalf("convert ClusterRole: %v", cErr)
				}
				ctrlRole = &cr
			}
		case "Deployment":
			if obj.GetName() == "hibernaut-controller" {
				var dep appsv1.Deployment
				if cErr := runtime.DefaultUnstructuredConverter.FromUnstructured(obj.Object, &dep); cErr != nil {
					t.Fatalf("convert Deployment: %v", cErr)
				}
				ctrlDep = &dep
			}
		case "DaemonSet":
			if obj.GetName() == "hibernaut-agent" {
				var ds appsv1.DaemonSet
				if cErr := runtime.DefaultUnstructuredConverter.FromUnstructured(obj.Object, &ds); cErr != nil {
					t.Fatalf("convert DaemonSet: %v", cErr)
				}
				agentDS = &ds
			}
		}
	}

	if statusVAP == nil || len(statusVAP.Spec.Validations) != 1 {
		t.Fatalf("missing hibernaut-agent-node-scope-status VAP in install.yaml")
	}
	statusExpr := statusVAP.Spec.Validations[0].Expression
	for _, forbidden := range []string{
		"!has(oldObject.status)",
		"oldObject.status.currentNode == \"\"",
		"oldObject.status.phase in",
	} {
		if strings.Contains(statusExpr, forbidden) {
			t.Fatalf("status VAP still contains forbidden escape %q: %s", forbidden, statusExpr)
		}
	}
	for _, required := range []string{
		"has(oldObject.status)",
		"object.status.currentNode in request.userInfo.extra[\"authentication.kubernetes.io/node-name\"]",
		"object.status.targetNode in request.userInfo.extra[\"authentication.kubernetes.io/node-name\"]",
	} {
		if !strings.Contains(statusExpr, required) {
			t.Fatalf("status VAP missing required guard %q: %s", required, statusExpr)
		}
	}

	if podVAP == nil || len(podVAP.Spec.MatchConditions) != 1 || len(podVAP.Spec.Validations) != 3 {
		t.Fatalf("missing or malformed hibernaut-pod-annotation-guard VAP in install.yaml: %+v", podVAP)
	}
	mcExpr := podVAP.Spec.MatchConditions[0].Expression
	for _, required := range []string{
		`k.startsWith("hibernaut.gke.io/")`,
		`k.startsWith("nvidia.com/snapshot-")`,
		`k.startsWith("nvidia.com/restore-")`,
		`oldObject != null`,
	} {
		if !strings.Contains(mcExpr, required) {
			t.Fatalf("Pod VAP matchConditions missing %q: %s", required, mcExpr)
		}
	}
	updateExpr := podVAP.Spec.Validations[2].Expression
	for _, required := range []string{
		`object.metadata.labels.all`,
		`oldObject.metadata.labels.all`,
		`object.metadata.annotations.all`,
		`oldObject.metadata.annotations.all`,
		`k in oldObject.metadata.annotations`,
		`k in object.metadata.annotations`,
	} {
		if !strings.Contains(updateExpr, required) {
			t.Fatalf("Pod VAP UPDATE validation missing %q: %s", required, updateExpr)
		}
	}

	if ctrlRole == nil {
		t.Fatal("missing hibernaut-controller-role in install.yaml")
	}
	for _, rule := range ctrlRole.Rules {
		for _, res := range rule.Resources {
			if res == "statefulsets" || res == "statefulsets/status" {
				for _, verb := range rule.Verbs {
					if verb == "update" || verb == "patch" {
						t.Fatalf("hibernaut-controller-role still grants %q on %q", verb, res)
					}
				}
			}
		}
	}

	if ctrlDep == nil || len(ctrlDep.Spec.Template.Spec.Containers) != 1 {
		t.Fatal("missing hibernaut-controller Deployment in install.yaml")
	}
	cCtr := ctrlDep.Spec.Template.Spec.Containers[0]
	if got := cCtr.Resources.Requests.Cpu().String(); got != "2" {
		t.Fatalf("expected controller cpu request 2, got %q", got)
	}
	if got := cCtr.Resources.Limits.Cpu().String(); got != "2" {
		t.Fatalf("expected controller cpu limit 2, got %q", got)
	}
	if got := cCtr.Resources.Requests.Memory().String(); got != "4Gi" {
		t.Fatalf("expected controller memory request 4Gi, got %q", got)
	}
	if got := cCtr.Resources.Limits.Memory().String(); got != "4Gi" {
		t.Fatalf("expected controller memory limit 4Gi, got %q", got)
	}
	if cCtr.ReadinessProbe == nil || cCtr.ReadinessProbe.HTTPGet == nil || cCtr.ReadinessProbe.HTTPGet.Path != "/readyz" {
		t.Fatalf("expected controller readinessProbe path /readyz, got %+v", cCtr.ReadinessProbe)
	}

	if agentDS == nil || len(agentDS.Spec.Template.Spec.Containers) != 1 {
		t.Fatal("missing hibernaut-agent DaemonSet in install.yaml")
	}
	aCtr := agentDS.Spec.Template.Spec.Containers[0]
	foundAutoPatchFalse := false
	for _, env := range aCtr.Env {
		if env.Name == "HIBERNAUT_AUTO_PATCH_KUBELET" && env.Value == "false" {
			foundAutoPatchFalse = true
		}
		if env.Name == "GCS_HTTP_TRANSPORTS" {
			t.Fatalf("expected default install.yaml to omit GCS_HTTP_TRANSPORTS so >=1 TiB hosts auto-scale to 32 HTTP shards, got %q", env.Value)
		}
	}
	if !foundAutoPatchFalse {
		t.Fatal("expected HIBERNAUT_AUTO_PATCH_KUBELET=false default in hibernaut-agent DaemonSet")
	}
	if aCtr.ReadinessProbe == nil || aCtr.ReadinessProbe.HTTPGet == nil || aCtr.ReadinessProbe.HTTPGet.Path != "/readyz" {
		t.Fatalf("expected agent readinessProbe path /readyz, got %+v", aCtr.ReadinessProbe)
	}

	// Verify sanitizeIncomingPodAnnotationsOnCreate strips arbitrary nvidia.com/snapshot-* and restore-* prefixes.
	ctrl := &Controller{log: logr.Discard()}
	sanitized := ctrl.sanitizeIncomingPodAnnotationsOnCreate(map[string]string{
		"nvidia.com/snapshot-multi-gpu":       "enabled",
		"nvidia.com/snapshot-future-knob":     "1",
		"nvidia.com/restore-future-knob":      "1",
		"nvidia.com/enable-cuinterpose":       "true",
		"nvidia.com/gpu-driver-upgrade":       "keep-me",
		"hibernaut.gke.io/trigger-preemption": "true",
		workload.AnnotationFallbackPolicy:     "Fail",
	})
	for _, strippedKey := range []string{
		"nvidia.com/snapshot-multi-gpu",
		"nvidia.com/snapshot-future-knob",
		"nvidia.com/restore-future-knob",
		"nvidia.com/enable-cuinterpose",
		"hibernaut.gke.io/trigger-preemption",
	} {
		if _, ok := sanitized[strippedKey]; ok {
			t.Fatalf("expected %q to be stripped by sanitizeIncomingPodAnnotationsOnCreate", strippedKey)
		}
	}
	if sanitized["nvidia.com/gpu-driver-upgrade"] != "keep-me" || sanitized[workload.AnnotationFallbackPolicy] != "Fail" {
		t.Fatalf("unexpected sanitized map: %+v", sanitized)
	}
}
