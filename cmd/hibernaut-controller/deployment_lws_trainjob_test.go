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
	"errors"
	"fmt"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/go-logr/logr"
	admissionv1 "k8s.io/api/admission/v1"
	appsv1 "k8s.io/api/apps/v1"
	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/api/resource"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/apimachinery/pkg/util/intstr"
	dynamicfake "k8s.io/client-go/dynamic/fake"
	k8sfake "k8s.io/client-go/kubernetes/fake"
	appslisters "k8s.io/client-go/listers/apps/v1"
	corelisters "k8s.io/client-go/listers/core/v1"
	k8stesting "k8s.io/client-go/testing"
	"k8s.io/client-go/tools/cache"
	"k8s.io/utils/ptr"

	"github.com/gke-labs/hibernaut/pkg/events"
	"github.com/gke-labs/hibernaut/pkg/gcsstore"
	"github.com/gke-labs/hibernaut/pkg/workload"
)

func makeControllerDeployPod(name, ns, hash, image string) (*appsv1.Deployment, *appsv1.ReplicaSet, *corev1.Pod) {
	tmpl := corev1.PodTemplateSpec{
		ObjectMeta: metav1.ObjectMeta{
			Labels: map[string]string{
				"app":                 name,
				workload.LabelEnabled: "true",
			},
		},
		Spec: corev1.PodSpec{
			Containers: []corev1.Container{{
				Name:      "worker",
				Image:     image,
				Resources: corev1.ResourceRequirements{Limits: corev1.ResourceList{"nvidia.com/gpu": resource.MustParse("1")}},
			}},
		},
	}
	dep := &appsv1.Deployment{
		ObjectMeta: metav1.ObjectMeta{Name: name, Namespace: ns, UID: types.UID("uid-dep-" + name)},
		Spec: appsv1.DeploymentSpec{
			Replicas: ptr.To[int32](1),
			Strategy: appsv1.DeploymentStrategy{Type: appsv1.RecreateDeploymentStrategyType},
			Selector: &metav1.LabelSelector{MatchLabels: map[string]string{"app": name}},
			Template: tmpl,
		},
	}
	rs := &appsv1.ReplicaSet{
		ObjectMeta: metav1.ObjectMeta{
			Name:      name + "-" + hash,
			Namespace: ns,
			UID:       types.UID("uid-rs-" + hash),
			Labels:    map[string]string{"app": name, workload.LabelPodTemplateHash: hash},
			OwnerReferences: []metav1.OwnerReference{{
				APIVersion:         "apps/v1",
				Kind:               workload.KindDeployment,
				Name:               name,
				UID:                dep.UID,
				Controller:         ptr.To(true),
				BlockOwnerDeletion: ptr.To(true),
			}},
		},
		Spec: appsv1.ReplicaSetSpec{Template: tmpl},
	}
	pod := &corev1.Pod{
		ObjectMeta: metav1.ObjectMeta{
			Name:      name + "-" + hash + "-pod",
			Namespace: ns,
			Labels: map[string]string{
				"app":                         name,
				workload.LabelEnabled:         "true",
				workload.LabelPodTemplateHash: hash,
			},
			OwnerReferences: []metav1.OwnerReference{{
				APIVersion:         "apps/v1",
				Kind:               workload.KindReplicaSet,
				Name:               rs.Name,
				UID:                rs.UID,
				Controller:         ptr.To(true),
				BlockOwnerDeletion: ptr.To(true),
			}},
		},
		Spec: tmpl.Spec,
	}
	return dep, rs, pod
}

func makeDynamicFakeForWorkloads(objs ...runtime.Object) *dynamicfake.FakeDynamicClient {
	scheme := runtime.NewScheme()
	return dynamicfake.NewSimpleDynamicClientWithCustomListKinds(scheme, map[schema.GroupVersionResource]string{
		hibernautGVR:            "HibernautList",
		jobSetGVR:               "JobSetList",
		pyTorchJobGVR:           "PyTorchJobList",
		kueueWorkloadV1Beta2GVR: "WorkloadList",
		kueueWorkloadV1Beta1GVR: "WorkloadList",
	}, objs...)
}

func callMutatePod(t *testing.T, c *Controller, pod *corev1.Pod, dryRun bool) *admissionv1.AdmissionResponse {
	t.Helper()
	raw, err := json.Marshal(pod)
	if err != nil {
		t.Fatal(err)
	}
	return c.mutatePod(context.Background(), &admissionv1.AdmissionRequest{
		Namespace: pod.Namespace,
		Object:    runtime.RawExtension{Raw: raw},
		DryRun:    ptr.To(dryRun),
	})
}

func TestDeploymentAdmissionEligibilityAndStandbyInformer(t *testing.T) {
	dep, rs, pod := makeControllerDeployPod("app1", "default", "hasha", "img:v1")

	// Standby RS informer serves ReplicaSet from cache while Deployment performs strictly ONE live Get (0 Lists).
	depIdx := cache.NewIndexer(cache.MetaNamespaceKeyFunc, cache.Indexers{cache.NamespaceIndex: cache.MetaNamespaceIndexFunc})
	rsIdx := cache.NewIndexer(cache.MetaNamespaceKeyFunc, cache.Indexers{cache.NamespaceIndex: cache.MetaNamespaceIndexFunc})
	_ = depIdx.Add(dep)
	_ = rsIdx.Add(rs)

	podIdx := cache.NewIndexer(cache.MetaNamespaceKeyFunc, cache.Indexers{
		cache.NamespaceIndex:  cache.MetaNamespaceIndexFunc,
		podByMigrationIndex:   podMigrationIndexFunc,
		podByRestoreFromIndex: podRestoreFromIndexFunc,
	})
	disPodIdx := cache.NewIndexer(cache.MetaNamespaceKeyFunc, cache.Indexers{
		cache.NamespaceIndex:  cache.MetaNamespaceIndexFunc,
		podByMigrationIndex:   podMigrationIndexFunc,
		podByRestoreFromIndex: podRestoreFromIndexFunc,
	})

	k8sClient := k8sfake.NewSimpleClientset(dep)
	dynClient := makeDynamicFakeForWorkloads()
	c := &Controller{
		clientset:                        k8sClient,
		dynClient:                        dynClient,
		standbyDeployLister:              appslisters.NewDeploymentLister(depIdx),
		standbyDeployInformerSynced:      func() bool { return true },
		standbyRSLister:                  appslisters.NewReplicaSetLister(rsIdx),
		standbyRSInformerSynced:          func() bool { return true },
		standbyPodIndexer:                podIdx,
		standbyPodInformerSynced:         func() bool { return true },
		standbyDisownedPodIndexer:        disPodIdx,
		standbyDisownedPodInformerSynced: func() bool { return true },
		log:                              logr.Discard(),
	}
	resp := callMutatePod(t, c, pod, false)
	if !resp.Allowed {
		t.Fatalf("expected eligible Deployment pod allowed, got %+v", resp.Result)
	}
	deployGets := 0
	for _, act := range k8sClient.Actions() {
		if act.GetVerb() == "list" {
			t.Fatalf("unexpected live API list on standby informer path: %+v", act)
		}
		if act.GetResource().Resource == "replicasets" {
			t.Fatalf("expected standby ReplicaSet cache hit without API call, got %+v", act)
		}
		if act.GetResource().Resource == "deployments" && act.GetVerb() == "get" {
			deployGets++
		}
	}
	if deployGets != 1 {
		t.Fatalf("expected exactly 1 live Deployment Get reused across admission, got %d", deployGets)
	}
	sm, err := dynClient.Resource(hibernautGVR).Namespace("default").Get(context.Background(), "deploy-app1", metav1.GetOptions{})
	if err != nil {
		t.Fatalf("expected deploy-app1 CR created: %v", err)
	}
	gotHash, _, _ := unstructured.NestedString(sm.Object, "status", "templateHash")
	if gotHash != "hasha" {
		t.Fatalf("status.templateHash = %q, want hasha", gotHash)
	}

	// Ineligible cases (replicas=2, maxSurge=1, default strategy, transient API error) fail open with warning.
	intOne := intstr.FromInt32(1)
	badCases := []struct {
		name   string
		mutate func(*appsv1.Deployment, *appsv1.ReplicaSet)
		apiErr bool
	}{
		{"replicas_2", func(d *appsv1.Deployment, _ *appsv1.ReplicaSet) { d.Spec.Replicas = ptr.To[int32](2) }, false},
		{"rs_replicas_2", func(_ *appsv1.Deployment, r *appsv1.ReplicaSet) { r.Spec.Replicas = ptr.To[int32](2) }, false},
		{"maxsurge_1", func(d *appsv1.Deployment, _ *appsv1.ReplicaSet) {
			d.Spec.Strategy = appsv1.DeploymentStrategy{
				Type:          appsv1.RollingUpdateDeploymentStrategyType,
				RollingUpdate: &appsv1.RollingUpdateDeployment{MaxSurge: &intOne},
			}
		}, false},
		{"default_strategy", func(d *appsv1.Deployment, _ *appsv1.ReplicaSet) { d.Spec.Strategy = appsv1.DeploymentStrategy{} }, false},
		{"transient_error", func(_ *appsv1.Deployment, _ *appsv1.ReplicaSet) {}, true},
	}
	for _, tc := range badCases {
		t.Run(tc.name, func(t *testing.T) {
			d, r, p := makeControllerDeployPod("bad", "default", "h1", "img:v1")
			tc.mutate(d, r)
			fc := k8sfake.NewSimpleClientset(d, r)
			if tc.apiErr {
				fc.PrependReactor("get", "deployments", func(k8stesting.Action) (bool, runtime.Object, error) {
					return true, nil, errors.New("apiserver timeout")
				})
			}
			ctrl := &Controller{clientset: fc, dynClient: makeDynamicFakeForWorkloads(), log: logr.Discard()}
			res := callMutatePod(t, ctrl, p, false)
			if !res.Allowed || len(res.Warnings) == 0 {
				t.Fatalf("expected fail-open allowed with warning, got allowed=%v warnings=%v", res.Allowed, res.Warnings)
			}
		})
	}
}

func TestDeploymentRolloutAbandonsOwnedBucketsOnlyAndDryRunSafe(t *testing.T) {
	t.Setenv("GCS_ALLOWED_BUCKETS", "peer-ro-bkt")
	t.Setenv("GCE_ACCESS_TOKEN", "fake-tok")
	gcsSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(http.StatusOK)
		_, _ = w.Write([]byte(`{}`))
	}))
	defer gcsSrv.Close()
	t.Setenv("STORAGE_EMULATOR_HOST", gcsSrv.URL)
	dep, rsNew, podNew := makeControllerDeployPod("svc", "default", "hash-new", "img:v2")
	oldFP := workload.ComputePodSpecFingerprint(workload.KindDeployment, &corev1.PodSpec{
		Containers: []corev1.Container{{Name: "worker", Image: "img:v1"}},
	})
	makeExistingSM := func() *unstructured.Unstructured {
		return &unstructured.Unstructured{
			Object: map[string]interface{}{
				"apiVersion": "hibernaut.gke.io/v1alpha1",
				"kind":       "Hibernaut",
				"metadata": map[string]interface{}{
					"name":      "deploy-svc",
					"namespace": "default",
					"ownerReferences": []interface{}{
						map[string]interface{}{
							"apiVersion": "apps/v1",
							"kind":       workload.KindDeployment,
							"name":       "svc",
							"uid":        string(dep.UID),
							"controller": true,
						},
					},
				},
				"spec": map[string]interface{}{
					"workloadKind":    workload.KindDeployment,
					"workloadName":    "svc",
					"logicalKey":      "default/deploy-svc",
					"specFingerprint": oldFP,
				},
				"status": map[string]interface{}{
					"phase":                  "Suspended",
					"templateHash":           "hash-old",
					"lastSnapshotID":         "aaaa-snap-deploy-svc-2",
					"snapshotBucket":         "owned-bkt",
					"previousSnapshotID":     "bbbb-snap-deploy-svc-1",
					"previousSnapshotBucket": "peer-ro-bkt",
				},
			},
		}
	}

	// Dry-run performs zero UpdateStatus writes and zero async deletes.
	dynDry := makeDynamicFakeForWorkloads(makeExistingSM())
	delCh := make(chan asyncDeleteTask, 8)
	cDry := &Controller{
		clientset:          k8sfake.NewSimpleClientset(dep, rsNew),
		dynClient:          dynDry,
		gcsClient:          gcsstore.NewClient("owned-bkt", "hibernaut"),
		localBucket:        "owned-bkt",
		asyncDeleteCh:      delCh,
		asyncDeletePending: make(map[string]bool),
		log:                logr.Discard(),
	}
	respDry := callMutatePod(t, cDry, podNew, true)
	if !respDry.Allowed {
		t.Fatalf("dry-run rollout denied: %+v", respDry.Result)
	}
	if len(delCh) != 0 {
		t.Fatalf("dry-run enqueued %d deletes, want 0", len(delCh))
	}
	for _, act := range dynDry.Actions() {
		if act.GetVerb() == "update" {
			t.Fatalf("dry-run performed unexpected update: %+v", act)
		}
	}

	// UpdateStatus failure returns HTTP 500 with zero deletes enqueued (status-first barrier).
	dynFail := makeDynamicFakeForWorkloads(makeExistingSM())
	dynFail.PrependReactor("update", "hibernauts", func(k8stesting.Action) (bool, runtime.Object, error) {
		return true, nil, errors.New("status write failed")
	})
	cFail := &Controller{
		clientset:          k8sfake.NewSimpleClientset(dep, rsNew),
		dynClient:          dynFail,
		gcsClient:          gcsstore.NewClient("owned-bkt", "hibernaut"),
		localBucket:        "owned-bkt",
		asyncDeleteCh:      delCh,
		asyncDeletePending: make(map[string]bool),
		log:                logr.Discard(),
	}
	wireSyncedEmptyPodIndexerForTest(cFail)
	respFail := callMutatePod(t, cFail, podNew, false)
	if respFail.Allowed || respFail.Result == nil || respFail.Result.Code != 500 {
		t.Fatalf("expected HTTP 500 on UpdateStatus failure, got %+v", respFail)
	}
	if len(delCh) != 0 {
		t.Fatalf("UpdateStatus failure still enqueued %d deletes", len(delCh))
	}

	// Live rollout succeeds despite image change (immutable specFingerprint), abandons owned-bkt only,
	// leaves peer-ro-bkt untouched, updates templateHash, and admits clean ColdRestart.
	dynOK := makeDynamicFakeForWorkloads(makeExistingSM())
	cOK := &Controller{
		clientset:          k8sfake.NewSimpleClientset(dep, rsNew),
		dynClient:          dynOK,
		gcsClient:          gcsstore.NewClient("owned-bkt", "hibernaut"),
		localBucket:        "owned-bkt",
		asyncDeleteCh:      delCh,
		asyncDeletePending: make(map[string]bool),
		log:                logr.Discard(),
	}
	wireSyncedEmptyPodIndexerForTest(cOK)
	respOK := callMutatePod(t, cOK, podNew, false)
	if !respOK.Allowed {
		t.Fatalf("rollout admission denied: %+v", respOK.Result)
	}
	if strings.Contains(string(respOK.Patch), "restore-from") {
		t.Fatalf("expected clean ColdRestart without restore-from patch, got %s", string(respOK.Patch))
	}
	gotSM, err := dynOK.Resource(hibernautGVR).Namespace("default").Get(context.Background(), "deploy-svc", metav1.GetOptions{})
	if err != nil {
		t.Fatal(err)
	}
	if h, _, _ := unstructured.NestedString(gotSM.Object, "status", "templateHash"); h != "hash-new" {
		t.Fatalf("status.templateHash = %q, want hash-new", h)
	}
	if ls, _, _ := unstructured.NestedString(gotSM.Object, "status", "lastSnapshotID"); ls != "" {
		t.Fatalf("expected lastSnapshotID cleared, got %q", ls)
	}
	if ps, _, _ := unstructured.NestedString(gotSM.Object, "status", "previousSnapshotID"); ps != "" {
		t.Fatalf("expected previousSnapshotID cleared, got %q", ps)
	}
	abandoned, _, _ := unstructured.NestedString(gotSM.Object, "status", "abandonedSnapshots")
	if !strings.Contains(abandoned, "aaaa-snap-deploy-svc-2") || strings.Contains(abandoned, "bbbb-snap-deploy-svc-1") {
		t.Fatalf("abandonedSnapshots = %q, want only owned aaaa-snap-deploy-svc-2", abandoned)
	}
	cOK.waitForAdmissionGCTail()
	close(delCh)
	var deleted []asyncDeleteTask
	for task := range delCh {
		deleted = append(deleted, task)
	}
	if len(deleted) != 1 || deleted[0].bucket != "owned-bkt" || deleted[0].snapID != "aaaa-snap-deploy-svc-2" {
		t.Fatalf("unexpected async delete tasks: %+v", deleted)
	}
}

func wireSyncedEmptyPodIndexerForTest(ctrl *Controller) {
	ctrl.podIndexer = cache.NewIndexer(cache.MetaNamespaceKeyFunc, cache.Indexers{
		cache.NamespaceIndex:  cache.MetaNamespaceIndexFunc,
		podByMigrationIndex:   podMigrationIndexFunc,
		podByRestoreFromIndex: podRestoreFromIndexFunc,
	})
	ctrl.podInformerSynced = func() bool { return true }
	ctrl.informersSynced.Store(true)
}

func TestDeploymentRolloutSnapshottingIneligibleBypassCollisionAndHydration(t *testing.T) {
	t.Setenv("GCS_ALLOWED_BUCKETS", "peer-ro-bkt")
	t.Setenv("GCE_ACCESS_TOKEN", "fake-tok")
	now := time.Date(2026, 12, 12, 12, 0, 0, 0, time.UTC)
	var gcsHits atomic.Int64
	gcsSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		gcsHits.Add(1)
		w.WriteHeader(http.StatusOK)
		_, _ = w.Write([]byte(`{}`))
	}))
	defer gcsSrv.Close()
	t.Setenv("STORAGE_EMULATOR_HOST", gcsSrv.URL)

	dep, rsNew, podNew := makeControllerDeployPod("svc", "default", "hash-new", "img:v2")
	makeSnapSM := func(deadline time.Time) *unstructured.Unstructured {
		return &unstructured.Unstructured{
			Object: map[string]interface{}{
				"apiVersion": "hibernaut.gke.io/v1alpha1",
				"kind":       "Hibernaut",
				"metadata": map[string]interface{}{
					"name":      "deploy-svc",
					"namespace": "default",
					"ownerReferences": []interface{}{
						map[string]interface{}{"apiVersion": "apps/v1", "kind": workload.KindDeployment, "name": "svc", "uid": string(dep.UID), "controller": true},
					},
				},
				"spec": map[string]interface{}{
					"workloadKind": workload.KindDeployment,
					"workloadName": "svc",
					"logicalKey":   "default/deploy-svc",
				},
				"status": map[string]interface{}{
					"phase":                    "Snapshotting",
					"kueueEvicted":             true,
					"templateHash":             "hash-old",
					"activePod":                "svc-hash-old-pod",
					"lastSnapshotID":           "aaaa-snap-deploy-svc-1",
					"snapshotBucket":           "owned-bkt",
					"previousSnapshotID":       "bbbb-snap-deploy-svc-0",
					"previousSnapshotBucket":   "peer-ro-bkt",
					"inProgressSnapshotID":     "cccc-snap-deploy-svc-2",
					"inProgressSnapshotBucket": "owned-bkt",
					"captureDeadline":          deadline.Format(time.RFC3339),
				},
			},
		}
	}

	// 1. In-flight Snapshotting within captureDeadline + 30s returns HTTP 500 with 0 writes and 0 deletes.
	delCh := make(chan asyncDeleteTask, 8)
	dynActive := makeDynamicFakeForWorkloads(makeSnapSM(now.Add(10 * time.Second)))
	cActive := &Controller{
		clientset:          k8sfake.NewSimpleClientset(dep, rsNew),
		dynClient:          dynActive,
		gcsClient:          gcsstore.NewClient("owned-bkt", "hibernaut"),
		localBucket:        "owned-bkt",
		asyncDeleteCh:      delCh,
		asyncDeletePending: make(map[string]bool),
		nowFn:              func() time.Time { return now },
		log:                logr.Discard(),
	}
	wireSyncedEmptyPodIndexerForTest(cActive)
	resActive := callMutatePod(t, cActive, podNew, false)
	if resActive.Allowed || resActive.Result == nil || resActive.Result.Code != 500 {
		t.Fatalf("expected HTTP 500 during active Snapshotting rollout, got %+v", resActive)
	}
	if len(delCh) != 0 {
		t.Fatalf("expected 0 deletes during active Snapshotting rollout, got %d", len(delCh))
	}
	for _, act := range dynActive.Actions() {
		if act.GetVerb() == "update" {
			t.Fatalf("unexpected UpdateStatus during active Snapshotting rollout: %+v", act)
		}
	}

	// 2. Expired captureDeadline (> +30s) clears inProgressSnapshotID (status-only, NEVER in ownedDeletes) and kueueEvicted=false.
	dynExp := makeDynamicFakeForWorkloads(makeSnapSM(now.Add(-45 * time.Second)))
	cExp := &Controller{
		clientset:          k8sfake.NewSimpleClientset(dep, rsNew),
		dynClient:          dynExp,
		gcsClient:          gcsstore.NewClient("owned-bkt", "hibernaut"),
		localBucket:        "owned-bkt",
		asyncDeleteCh:      delCh,
		asyncDeletePending: make(map[string]bool),
		nowFn:              func() time.Time { return now },
		log:                logr.Discard(),
	}
	wireSyncedEmptyPodIndexerForTest(cExp)
	resExp := callMutatePod(t, cExp, podNew, false)
	if !resExp.Allowed {
		t.Fatalf("expected rollout allowed past captureDeadline grace, got %+v", resExp.Result)
	}
	gotExp, _ := dynExp.Resource(hibernautGVR).Namespace("default").Get(context.Background(), "deploy-svc", metav1.GetOptions{})
	if ip, _, _ := unstructured.NestedString(gotExp.Object, "status", "inProgressSnapshotID"); ip != "" {
		t.Fatalf("expected inProgressSnapshotID cleared, got %q", ip)
	}
	if ke, _, _ := unstructured.NestedBool(gotExp.Object, "status", "kueueEvicted"); ke {
		t.Fatal("expected kueueEvicted reset to false on rollout")
	}
	ab, _, _ := unstructured.NestedString(gotExp.Object, "status", "abandonedSnapshots")
	if strings.Contains(ab, "cccc-snap-deploy-svc-2") || !strings.Contains(ab, "aaaa-snap-deploy-svc-1") {
		t.Fatalf("abandonedSnapshots = %q, want aaaa only (never inProgress cccc)", ab)
	}
	cExp.waitForAdmissionGCTail()
	if len(delCh) != 1 {
		t.Fatalf("expected 1 owned delete (lastSnapshotID only), got %d", len(delCh))
	}
	task := <-delCh
	if task.snapID != "aaaa-snap-deploy-svc-1" || task.bucket != "owned-bkt" {
		t.Fatalf("unexpected delete task: %+v", task)
	}

	// 3. Ineligible Deployment bypass clears last/previous (owned-only to abandonedSnapshots) and preserves templateHash/activePod/phase.
	dep2 := dep.DeepCopy()
	dep2.Spec.Replicas = ptr.To[int32](2)
	smReady := makeSnapSM(now)
	_ = unstructured.SetNestedField(smReady.Object, "Running", "status", "phase")
	_ = unstructured.SetNestedField(smReady.Object, "", "status", "inProgressSnapshotID")
	dynInelig := makeDynamicFakeForWorkloads(smReady)
	cInelig := &Controller{
		clientset:          k8sfake.NewSimpleClientset(dep2, rsNew),
		dynClient:          dynInelig,
		gcsClient:          gcsstore.NewClient("owned-bkt", "hibernaut"),
		localBucket:        "owned-bkt",
		asyncDeleteCh:      delCh,
		asyncDeletePending: make(map[string]bool),
		nowFn:              func() time.Time { return now },
		log:                logr.Discard(),
	}
	wireSyncedEmptyPodIndexerForTest(cInelig)
	resInelig := callMutatePod(t, cInelig, podNew, false)
	if !resInelig.Allowed {
		t.Fatalf("expected ineligible Deployment bypassed cleanly, got %+v", resInelig.Result)
	}
	gotInelig, _ := dynInelig.Resource(hibernautGVR).Namespace("default").Get(context.Background(), "deploy-svc", metav1.GetOptions{})
	if h, _, _ := unstructured.NestedString(gotInelig.Object, "status", "templateHash"); h != "hash-old" {
		t.Fatalf("expected templateHash preserved as hash-old, got %q", h)
	}
	if ap, _, _ := unstructured.NestedString(gotInelig.Object, "status", "activePod"); ap != "svc-hash-old-pod" {
		t.Fatalf("expected activePod preserved, got %q", ap)
	}
	if ph, _, _ := unstructured.NestedString(gotInelig.Object, "status", "phase"); ph != "Running" {
		t.Fatalf("expected phase preserved as Running, got %q", ph)
	}
	if ls, _, _ := unstructured.NestedString(gotInelig.Object, "status", "lastSnapshotID"); ls != "" {
		t.Fatalf("expected lastSnapshotID cleared, got %q", ls)
	}
	cInelig.waitForAdmissionGCTail()
	if len(delCh) != 1 || (<-delCh).snapID != "aaaa-snap-deploy-svc-1" {
		t.Fatal("expected only owned lastSnapshotID queued on ineligible bypass")
	}

	// 3b. Ineligible bypass while Snapshotting leaves CR untouched.
	dynIneligSnap := makeDynamicFakeForWorkloads(makeSnapSM(now.Add(60 * time.Second)))
	cIneligSnap := &Controller{
		clientset:          k8sfake.NewSimpleClientset(dep2, rsNew),
		dynClient:          dynIneligSnap,
		gcsClient:          gcsstore.NewClient("owned-bkt", "hibernaut"),
		localBucket:        "owned-bkt",
		asyncDeleteCh:      delCh,
		asyncDeletePending: make(map[string]bool),
		nowFn:              func() time.Time { return now },
		log:                logr.Discard(),
	}
	wireSyncedEmptyPodIndexerForTest(cIneligSnap)
	_ = callMutatePod(t, cIneligSnap, podNew, false)
	for _, act := range dynIneligSnap.Actions() {
		if act.GetVerb() == "update" {
			t.Fatalf("expected Snapshotting CR untouched on ineligible bypass, got %+v", act)
		}
	}

	// 4. KindDeployment collision with differing pod-template-hash returns retriable HTTP 500 (not bypass).
	_, rsOld, podOld := makeControllerDeployPod("svc", "default", "hash-old", "img:v1")
	podOld.Labels[workload.LabelMigration] = "deploy-svc"
	podOld.Status.Phase = corev1.PodRunning
	podIdx := cache.NewIndexer(cache.MetaNamespaceKeyFunc, cache.Indexers{
		cache.NamespaceIndex:  cache.MetaNamespaceIndexFunc,
		podByMigrationIndex:   podMigrationIndexFunc,
		podByRestoreFromIndex: podRestoreFromIndexFunc,
	})
	_ = podIdx.Add(podOld)
	cCol := &Controller{
		clientset:                k8sfake.NewSimpleClientset(dep, rsNew, rsOld, podOld),
		dynClient:                makeDynamicFakeForWorkloads(smReady),
		standbyPodIndexer:        podIdx,
		standbyPodInformerSynced: func() bool { return true },
		log:                      logr.Discard(),
	}
	resCol := callMutatePod(t, cCol, podNew, false)
	if resCol.Allowed || resCol.Result == nil || resCol.Result.Code != 500 {
		t.Fatalf("expected retriable HTTP 500 on Deployment rollout hash collision, got %+v", resCol)
	}

	// 5. KindDeployment skips WorkloadState hydration completely (zero GCS requests).
	gcsHits.Store(0)
	gcsCli := gcsstore.NewClient("owned-bkt", "hibernaut")
	gcsCli.BaseURL = gcsSrv.URL
	cHyd := &Controller{gcsClient: gcsCli, nowFn: func() time.Time { return now }, log: logr.Discard()}
	_, _, hydratedSnap, hErr := cHyd.buildHydratedHibernautInMemory(context.Background(), desiredMigration{
		Namespace:    "default",
		Name:         "deploy-svc",
		LogicalKey:   "default/deploy-svc",
		WorkloadKind: workload.KindDeployment,
		WorkloadName: "svc",
		TemplateHash: "hash-new",
	}, false)
	if hErr != nil || hydratedSnap != "" || gcsHits.Load() != 0 {
		t.Fatalf("expected Deployment hydration skipped with 0 GCS calls, got snap=%q hits=%d err=%v", hydratedSnap, gcsHits.Load(), hErr)
	}
}

func TestShouldRetainHibernatedDeploymentAndNativeLWSDesired(t *testing.T) {
	now := time.Date(2026, 12, 12, 12, 0, 0, 0, time.UTC)
	dep, _, _ := makeControllerDeployPod("hib", "default", "h1", "img:v1")
	dep.Spec.Replicas = ptr.To[int32](0)
	sm := &unstructured.Unstructured{
		Object: map[string]interface{}{
			"apiVersion": "hibernaut.gke.io/v1alpha1",
			"kind":       "Hibernaut",
			"metadata": map[string]interface{}{
				"name":      "deploy-hib",
				"namespace": "default",
				"ownerReferences": []interface{}{
					map[string]interface{}{"kind": workload.KindDeployment, "name": "hib", "uid": string(dep.UID), "controller": true},
				},
			},
			"spec": map[string]interface{}{
				"workloadKind": workload.KindDeployment,
				"workloadName": "hib",
			},
			"status": map[string]interface{}{
				"phase":              "Suspended",
				"lastSnapshotID":     "1234-snap-deploy-hib-1",
				"lastTransitionTime": now.Add(-1 * time.Hour).Format(time.RFC3339),
			},
		},
	}
	c := &Controller{
		clientset:             k8sfake.NewSimpleClientset(dep),
		suspendedPodRetention: 24 * time.Hour,
		log:                   logr.Discard(),
	}
	if !c.shouldRetainHibernatedDeployment(context.Background(), sm, now) {
		t.Fatal("expected hibernated Deployment retained within 24h window")
	}
	if c.shouldRetainHibernatedDeployment(context.Background(), sm, now.Add(25*time.Hour)) {
		t.Fatal("expected hibernated Deployment released after 24h window")
	}
	depDel := dep.DeepCopy()
	delTS := metav1.NewTime(now)
	depDel.DeletionTimestamp = &delTS
	if c.shouldRetainHibernatedDeploymentWithObj(context.Background(), sm, depDel, now) {
		t.Fatal("expected deleting Deployment not retained")
	}
	if preserve, _ := c.shouldPreserveSnapshotsOnDelete(context.Background(), sm); preserve {
		t.Fatal("expected hibernated Deployment CR (kueueEvicted=false, phase=Suspended) to drop snapshots on delete")
	}

	// Native single-worker LWS StatefulSet (no allow-statefulset) emits lws-<name>-0 in desired and live check.
	lwsSTS := &appsv1.StatefulSet{
		ObjectMeta: metav1.ObjectMeta{Name: "vllm", Namespace: "default", UID: "uid-sts-lws"},
		Spec: appsv1.StatefulSetSpec{
			Replicas: ptr.To[int32](1),
			Template: corev1.PodTemplateSpec{
				ObjectMeta: metav1.ObjectMeta{
					Labels: map[string]string{
						workload.LabelEnabled: "true",
						workload.LabelLWSName: "vllm",
					},
					Annotations: map[string]string{workload.LabelLWSSize: "1"},
				},
				Spec: corev1.PodSpec{
					Containers: []corev1.Container{{
						Name:      "vllm",
						Image:     "vllm:latest",
						Resources: corev1.ResourceRequirements{Limits: corev1.ResourceList{"nvidia.com/gpu": resource.MustParse("1")}},
					}},
				},
			},
		},
	}
	lwsLegacySTS := lwsSTS.DeepCopy()
	lwsLegacySTS.Name = "vllm-legacy"
	lwsLegacySTS.UID = "uid-sts-lws-legacy"
	lwsLegacySTS.Spec.Template.Labels[workload.LabelLWSName] = "vllm-legacy"
	lwsLegacySTS.Spec.Template.Annotations[workload.AnnotationAllowStatefulSet] = "true"
	cLWS := &Controller{
		clientset: k8sfake.NewSimpleClientset(lwsSTS, lwsLegacySTS),
		dynClient: makeDynamicFakeForWorkloads(),
		log:       logr.Discard(),
	}
	desired, _, err := cLWS.collectDesiredMigrations(context.Background())
	if err != nil {
		t.Fatalf("collectDesiredMigrations: %v", err)
	}
	if _, ok := desired["default/lws-vllm-0"]; !ok {
		t.Fatalf("expected default/lws-vllm-0 in desired, got keys %v", desired)
	}
	if _, ok := desired["default/sts-vllm-legacy-0"]; !ok {
		t.Fatalf("expected legacy default/sts-vllm-legacy-0 when allow-statefulset=true, got keys %v", desired)
	}
	lwsSM := &unstructured.Unstructured{
		Object: map[string]interface{}{
			"metadata": map[string]interface{}{"name": "lws-vllm-0", "namespace": "default"},
			"spec":     map[string]interface{}{"workloadKind": workload.KindStatefulSet, "workloadName": "vllm"},
		},
	}
	if live, err := cLWS.isMigrationDesiredLiveInAPIServer(context.Background(), lwsSM); err != nil || !live {
		t.Fatalf("isMigrationDesiredLiveInAPIServer(lws-vllm-0) = (%v, %v), want (true, nil)", live, err)
	}
	lwsLegacySM := &unstructured.Unstructured{
		Object: map[string]interface{}{
			"metadata": map[string]interface{}{"name": "sts-vllm-legacy-0", "namespace": "default"},
			"spec":     map[string]interface{}{"workloadKind": workload.KindStatefulSet, "workloadName": "vllm-legacy"},
		},
	}
	if live, err := cLWS.isMigrationDesiredLiveInAPIServer(context.Background(), lwsLegacySM); err != nil || !live {
		t.Fatalf("isMigrationDesiredLiveInAPIServer(sts-vllm-legacy-0) = (%v, %v), want (true, nil)", live, err)
	}
}

func TestTwoHopKueueOwnerWalk(t *testing.T) {
	evictions := map[string]kueueEvictionInfo{
		"ns/LeaderWorkerSet/my-lws": {evicted: true, reason: "preempted-lws"},
		"ns/TrainJob/my-tj":         {evicted: true, reason: "preempted-tj"},
		"ns/RayJob/my-rj":           {evicted: true, reason: "preempted-rj"},
	}
	resolver := func(ns, kind, name string, wantUID types.UID) []metav1.OwnerReference {
		switch kind + "/" + name + "/" + string(wantUID) {
		case "StatefulSet/my-lws/uid-sts":
			return []metav1.OwnerReference{{Kind: workload.KindLeaderWorkerSet, Name: "my-lws", UID: "uid-lws"}}
		case "JobSet/my-tj/uid-js":
			return []metav1.OwnerReference{{Kind: "TrainJob", Name: "my-tj", UID: "uid-tj"}}
		case "RayCluster/my-rc/uid-rc":
			return []metav1.OwnerReference{{Kind: workload.KindRayJob, Name: "my-rj", UID: "uid-rj"}}
		}
		return nil
	}

	// Pod -> StatefulSet -> LeaderWorkerSet.
	podLWS := &corev1.Pod{
		ObjectMeta: metav1.ObjectMeta{
			Name:            "my-lws-0",
			Namespace:       "ns",
			OwnerReferences: []metav1.OwnerReference{{Kind: workload.KindStatefulSet, Name: "my-lws", UID: "uid-sts"}},
		},
	}
	if got := lookupKindPodKueueEvictionWithResolver(evictions, podLWS, "", resolver); !got.evicted || got.reason != "preempted-lws" {
		t.Fatalf("LWS 2-hop got %+v", got)
	}
	// UID mismatch ignored.
	podBadUID := podLWS.DeepCopy()
	podBadUID.OwnerReferences[0].UID = "uid-stale"
	if got := lookupKindPodKueueEvictionWithResolver(evictions, podBadUID, "", resolver); got.evicted {
		t.Fatalf("expected UID mismatch ignored, got %+v", got)
	}
	// Job -> JobSet -> TrainJob.
	if got := lookupOwnerRefsKueueEviction(evictions, "ns", []metav1.OwnerReference{{Kind: workload.KindJobSet, Name: "my-tj", UID: "uid-js"}}, resolver); !got.evicted || got.reason != "preempted-tj" {
		t.Fatalf("TrainJob 2-hop got %+v", got)
	}
	// Pod -> RayCluster -> RayJob.
	podRay := &corev1.Pod{
		ObjectMeta: metav1.ObjectMeta{
			Name:            "my-rc-worker",
			Namespace:       "ns",
			OwnerReferences: []metav1.OwnerReference{{Kind: workload.KindRayCluster, Name: "my-rc", UID: "uid-rc"}},
		},
	}
	if got := lookupKindPodKueueEvictionWithResolver(evictions, podRay, "", resolver); !got.evicted || got.reason != "preempted-rj" {
		t.Fatalf("RayJob 2-hop got %+v", got)
	}
}

func TestIsMultiPodJobSetTrainJobDependsOn(t *testing.T) {
	makeRJ := func(name string, enabled bool, replicas, parallelism int64, deps ...[2]string) interface{} {
		podLabels := map[string]interface{}{}
		if enabled {
			podLabels[labelEnabled] = "true"
		}
		rj := map[string]interface{}{
			"name":     name,
			"replicas": replicas,
			"template": map[string]interface{}{
				"spec": map[string]interface{}{
					"parallelism": parallelism,
					"template": map[string]interface{}{
						"metadata": map[string]interface{}{"labels": podLabels},
					},
				},
			},
		}
		if len(deps) > 0 {
			rawDeps := make([]interface{}, 0, len(deps))
			for _, d := range deps {
				rawDeps = append(rawDeps, map[string]interface{}{"name": d[0], "status": d[1]})
			}
			rj["dependsOn"] = rawDeps
		}
		return rj
	}
	makeJS := func(topEnabled bool, rjs ...interface{}) *unstructured.Unstructured {
		labels := map[string]interface{}{}
		if topEnabled {
			labels[labelEnabled] = "true"
		}
		return &unstructured.Unstructured{
			Object: map[string]interface{}{
				"metadata": map[string]interface{}{"name": "tj", "namespace": "default", "labels": labels},
				"spec":     map[string]interface{}{"replicatedJobs": rjs},
			},
		}
	}

	cases := []struct {
		name      string
		js        *unstructured.Unstructured
		wantMulti bool
	}{
		{
			name: "single_initializer_complete_allowed",
			js: makeJS(false,
				makeRJ("dataset-initializer", false, 1, 1),
				makeRJ("node", true, 1, 1, [2]string{"dataset-initializer", "Complete"}),
			),
			wantMulti: false,
		},
		{
			name: "two_initializers_complete_allowed",
			js: makeJS(false,
				makeRJ("dataset-initializer", false, 1, 1),
				makeRJ("model-initializer", false, 1, 1),
				makeRJ("node", true, 1, 1, [2]string{"dataset-initializer", "Complete"}, [2]string{"model-initializer", "Complete"}),
			),
			wantMulti: false,
		},
		{
			name: "status_ready_blocked",
			js: makeJS(false,
				makeRJ("dataset-initializer", false, 1, 1),
				makeRJ("node", true, 1, 1, [2]string{"dataset-initializer", "Ready"}),
			),
			wantMulti: true,
		},
		{
			name: "no_depends_on_blocked",
			js: makeJS(false,
				makeRJ("sidecar-job", false, 1, 1),
				makeRJ("node", true, 1, 1),
			),
			wantMulti: true,
		},
		{
			name: "reversed_depends_on_blocked",
			js: makeJS(false,
				makeRJ("post-hook", false, 1, 1, [2]string{"node", "Complete"}),
				makeRJ("node", true, 1, 1),
			),
			wantMulti: true,
		},
		{
			name: "cycle_blocked",
			js: makeJS(false,
				makeRJ("init", false, 1, 1, [2]string{"node", "Complete"}),
				makeRJ("node", true, 1, 1, [2]string{"init", "Complete"}),
			),
			wantMulti: true,
		},
		{
			name: "upstream_torch_distributed_chain_allowed",
			js: makeJS(false,
				makeRJ("dataset-initializer", false, 1, 1),
				makeRJ("model-initializer", false, 1, 1, [2]string{"dataset-initializer", "Complete"}),
				makeRJ("node", true, 1, 1, [2]string{"model-initializer", "Complete"}),
			),
			wantMulti: false,
		},
		{
			name: "multi_hop_with_ready_blocked",
			js: makeJS(false,
				makeRJ("dataset-initializer", false, 1, 1),
				makeRJ("model-initializer", false, 1, 1, [2]string{"dataset-initializer", "Ready"}),
				makeRJ("node", true, 1, 1, [2]string{"model-initializer", "Complete"}),
			),
			wantMulti: true,
		},
		{
			name: "intermediate_cycle_blocked",
			js: makeJS(false,
				makeRJ("init-1", false, 1, 1, [2]string{"init-2", "Complete"}),
				makeRJ("init-2", false, 1, 1, [2]string{"init-1", "Complete"}),
				makeRJ("node", true, 1, 1, [2]string{"init-2", "Complete"}),
			),
			wantMulti: true,
		},
		{
			name: "opted_in_intermediate_blocked",
			js: makeJS(false,
				makeRJ("init-1", false, 1, 1),
				makeRJ("node-1", true, 1, 1, [2]string{"init-1", "Complete"}),
				makeRJ("node-2", true, 1, 1, [2]string{"node-1", "Complete"}),
			),
			wantMulti: true,
		},
		{
			name: "duplicate_intermediate_blocked",
			js: makeJS(false,
				makeRJ("init-leaf", false, 1, 1),
				makeRJ("dup", false, 1, 1, [2]string{"init-leaf", "Complete"}),
				makeRJ("dup", false, 1, 1, [2]string{"init-leaf", "Complete"}),
				makeRJ("node", true, 1, 1, [2]string{"dup", "Complete"}),
			),
			wantMulti: true,
		},
		{
			name: "pod_rj_name_treated_as_enabled_allowed",
			js: makeJS(false,
				makeRJ("dataset-initializer", false, 1, 1),
				makeRJ("model-initializer", false, 1, 1, [2]string{"dataset-initializer", "Complete"}),
				makeRJ("node", false, 1, 1, [2]string{"model-initializer", "Complete"}),
			),
			wantMulti: false,
		},
		{
			name: "opted_in_initializer_blocked",
			js: makeJS(false,
				makeRJ("dataset-initializer", true, 1, 1),
				makeRJ("node", true, 1, 1, [2]string{"dataset-initializer", "Complete"}),
			),
			wantMulti: true,
		},
		{
			name: "top_enabled_blocked",
			js: makeJS(true,
				makeRJ("dataset-initializer", false, 1, 1),
				makeRJ("node", false, 1, 1, [2]string{"dataset-initializer", "Complete"}),
			),
			wantMulti: true,
		},
		{
			name: "trainer_replicas_2_blocked",
			js: makeJS(false,
				makeRJ("dataset-initializer", false, 1, 1),
				makeRJ("node", true, 2, 1, [2]string{"dataset-initializer", "Complete"}),
			),
			wantMulti: true,
		},
		{
			name: "trainer_parallelism_2_blocked",
			js: makeJS(false,
				makeRJ("dataset-initializer", false, 1, 1),
				makeRJ("node", true, 1, 2, [2]string{"dataset-initializer", "Complete"}),
			),
			wantMulti: true,
		},
		{
			name: "duplicate_initializer_name_blocked",
			js: makeJS(false,
				makeRJ("init", false, 1, 1),
				makeRJ("init", false, 1, 1),
				makeRJ("node", true, 1, 1, [2]string{"init", "Complete"}),
			),
			wantMulti: true,
		},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			got, reason := isMultiPodJobSetWithPodOptIn(tc.js, "node", false)
			if got != tc.wantMulti {
				t.Fatalf("isMultiPodJobSetWithPodOptIn = (%v, %q), want %v", got, reason, tc.wantMulti)
			}
		})
	}
}

func TestOrphanSweepCycleBudget(t *testing.T) {
	cases := []struct {
		name     string
		nA, nO   int
		explicit time.Duration
		want     time.Duration
	}{
		{"13_all_8_owned", 13, 8, 0, 100 * time.Second},
		{"2_all_2_owned", 2, 2, 0, 55 * time.Second},
		{"explicit_override", 13, 8, 42 * time.Second, 42 * time.Second},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			if got := orphanSweepCycleBudget(tc.nA, tc.nO, tc.explicit); got != tc.want {
				t.Fatalf("orphanSweepCycleBudget(%d, %d, %v) = %v, want %v", tc.nA, tc.nO, tc.explicit, got, tc.want)
			}
		})
	}
}

func TestDeploymentNonAdmissionLookupCacheFirst(t *testing.T) {
	ctx := context.Background()
	dep, rs, basePod := makeControllerDeployPod("nb1", "default", "hash1", "img:v1")
	runPod := basePod.DeepCopy()
	runPod.Name = "nb1-hash1-run"
	runPod.UID = "uid-pod-run"
	runPod.Spec.NodeName = "node-ready-1"
	runPod.Status.Phase = corev1.PodRunning
	runPod.Annotations = map[string]string{
		"hibernaut.gke.io/injected": "true",
		workload.LabelMigration:     "deploy-nb1",
	}
	runPod.Labels[workload.LabelMigration] = "deploy-nb1"

	pendPod := basePod.DeepCopy()
	pendPod.Name = "nb1-hash1-pend"
	pendPod.UID = "uid-pod-pend"
	pendPod.Status.Phase = corev1.PodPending
	pendPod.Labels[workload.LabelMigration] = "deploy-nb1"

	readyNode := &corev1.Node{
		ObjectMeta: metav1.ObjectMeta{Name: "node-ready-1"},
		Status: corev1.NodeStatus{
			Conditions: []corev1.NodeCondition{{Type: corev1.NodeReady, Status: corev1.ConditionTrue}},
		},
	}
	existingCR := &unstructured.Unstructured{
		Object: map[string]interface{}{
			"apiVersion": "hibernaut.gke.io/v1alpha1",
			"kind":       "Hibernaut",
			"metadata":   map[string]interface{}{"name": "deploy-nb1", "namespace": "default"},
			"spec":       map[string]interface{}{"workloadKind": workload.KindDeployment, "workloadName": "nb1"},
			"status":     map[string]interface{}{"phase": "Running"},
		},
	}

	depIdx := cache.NewIndexer(cache.MetaNamespaceKeyFunc, cache.Indexers{cache.NamespaceIndex: cache.MetaNamespaceIndexFunc})
	rsIdx := cache.NewIndexer(cache.MetaNamespaceKeyFunc, cache.Indexers{cache.NamespaceIndex: cache.MetaNamespaceIndexFunc})
	nodeIdx := cache.NewIndexer(cache.MetaNamespaceKeyFunc, cache.Indexers{})
	podIdx := cache.NewIndexer(cache.MetaNamespaceKeyFunc, cache.Indexers{
		cache.NamespaceIndex:  cache.MetaNamespaceIndexFunc,
		podByMigrationIndex:   podMigrationIndexFunc,
		podByRestoreFromIndex: podRestoreFromIndexFunc,
	})
	_ = depIdx.Add(dep)
	_ = rsIdx.Add(rs)
	_ = nodeIdx.Add(readyNode)
	_ = podIdx.Add(runPod)
	_ = podIdx.Add(pendPod)

	regClient := k8sfake.NewSimpleClientset(dep, rs, readyNode)
	whClient := k8sfake.NewSimpleClientset(dep, rs)
	dynClient := makeDynamicFakeForWorkloads(existingCR)
	c := &Controller{
		clientset:            regClient,
		webhookClientset:     whClient,
		dynClient:            dynClient,
		webhookDynClient:     dynClient,
		deployLister:         appslisters.NewDeploymentLister(depIdx),
		deployInformerSynced: func() bool { return true },
		rsLister:             appslisters.NewReplicaSetLister(rsIdx),
		rsInformerSynced:     func() bool { return true },
		nodeLister:           corelisters.NewNodeLister(nodeIdx),
		nodeInformerSynced:   func() bool { return true },
		podIndexer:           podIdx,
		podInformerSynced:    func() bool { return true },
		lastManagedPods:      []corev1.Pod{*runPod},
		log:                  logr.Discard(),
	}
	c.informersSynced.Store(true)

	countGets := func(fc *k8sfake.Clientset, resource string) int {
		n := 0
		for _, act := range fc.Actions() {
			if act.GetVerb() == "get" && act.GetResource().Resource == resource {
				n++
			}
		}
		return n
	}

	dm := desiredMigration{
		Name:         "deploy-nb1",
		Namespace:    "default",
		WorkloadKind: workload.KindDeployment,
		WorkloadName: "nb1",
		Labels:       map[string]string{"kueue.x-k8s.io/queue-name": "q1"},
		Annotations:  map[string]string{workload.AnnotationStockoutEvict: "5m"},
	}
	desired := map[string]desiredMigration{"default/deploy-nb1": dm}
	for i := 0; i < 5; i++ {
		c.reconcileDeadNodePods(ctx, desired)
		c.checkStockoutFailover(ctx, existingCR, dm)
		c.adoptRunningInjectedPods(ctx)
	}
	if got := countGets(regClient, "deployments") + countGets(whClient, "deployments"); got != 0 {
		t.Fatalf("expected 0 live Deployment GETs across 5 reconcile passes, got reg=%d webhook=%d",
			countGets(regClient, "deployments"), countGets(whClient, "deployments"))
	}
	if got := countGets(regClient, "replicasets") + countGets(whClient, "replicasets"); got != 0 {
		t.Fatalf("expected 0 live ReplicaSet GETs across 5 reconcile passes, got reg=%d webhook=%d",
			countGets(regClient, "replicasets"), countGets(whClient, "replicasets"))
	}

	// Ready-node short-circuit skips RS-owned Pods in reconcileDeadNodePods even on empty caches.
	emptyDepIdx := cache.NewIndexer(cache.MetaNamespaceKeyFunc, cache.Indexers{cache.NamespaceIndex: cache.MetaNamespaceIndexFunc})
	emptyRSIdx := cache.NewIndexer(cache.MetaNamespaceKeyFunc, cache.Indexers{cache.NamespaceIndex: cache.MetaNamespaceIndexFunc})
	c.deployLister = appslisters.NewDeploymentLister(emptyDepIdx)
	c.rsLister = appslisters.NewReplicaSetLister(emptyRSIdx)
	for i := 0; i < 3; i++ {
		c.reconcileDeadNodePods(ctx, desired)
	}
	if got := countGets(regClient, "deployments") + countGets(whClient, "deployments") + countGets(regClient, "replicasets") + countGets(whClient, "replicasets"); got != 0 {
		t.Fatalf("expected 0 live RS/Deployment GETs for Ready-node Deployment Pods on cold cache, got %d", got)
	}

	// Non-admission cache miss falls back to regular clientset (never webhookClientset) and handles NotFound cleanly.
	if tgt, ok, _, _, _ := c.resolvePodTargetDetailed(ctx, runPod); !ok || tgt.HibernautName != "deploy-nb1" {
		t.Fatalf("expected cache-miss resolvePodTargetDetailed to succeed via regular clientset, got ok=%v tgt=%+v", ok, tgt)
	}
	if countGets(regClient, "deployments") != 1 || countGets(whClient, "deployments") != 0 {
		t.Fatalf("expected 1 regular Deployment GET and 0 webhook GET on cache miss, got reg=%d webhook=%d",
			countGets(regClient, "deployments"), countGets(whClient, "deployments"))
	}
	_ = regClient.AppsV1().Deployments("default").Delete(ctx, "nb1", metav1.DeleteOptions{})
	if _, ok, _, _, reason := c.resolvePodTargetDetailed(ctx, runPod); ok || reason != "" {
		t.Fatalf("expected NotFound resolvePodTargetDetailed to return (false, empty reason), got ok=%v reason=%q", ok, reason)
	}

	// Admission resolver forces a live Deployment GET on webhookClientset even when the cache is warm.
	c.deployLister = appslisters.NewDeploymentLister(depIdx)
	c.rsLister = appslisters.NewReplicaSetLister(rsIdx)
	if tgt, ok, _, _, reason := c.resolvePodTargetForAdmission(ctx, runPod); !ok || tgt.HibernautName != "deploy-nb1" {
		t.Fatalf("expected resolvePodTargetForAdmission success, got ok=%v tgt=%+v reason=%q", ok, tgt, reason)
	}
	if countGets(whClient, "deployments") != 1 {
		t.Fatalf("expected 1 webhook Deployment GET on admission path, got %d", countGets(whClient, "deployments"))
	}

	// Owner-chain verification treats a NotFound returning a non-nil zero-value Deployment as missing.
	nfClient := k8sfake.NewSimpleClientset(rs)
	nfClient.PrependReactor("get", "deployments", func(k8stesting.Action) (bool, runtime.Object, error) {
		return true, &appsv1.Deployment{}, apierrors.NewNotFound(schema.GroupResource{Group: "apps", Resource: "deployments"}, "nb1")
	})
	cNF := &Controller{clientset: nfClient, webhookClientset: nfClient, log: logr.Discard()}
	tgt, _ := workload.ResolveDeploymentPodTarget(runPod, "nb1")
	_, spoofReason, vErr := cNF.verifyIncomingPodOwnerChain(ctx, tgt, runPod, nil)
	if vErr != nil || !strings.Contains(spoofReason, "not found") {
		t.Fatalf("expected not-found spoofReason with nil err, got reason=%q err=%v", spoofReason, vErr)
	}
}

func TestDeploymentActiveRestoreGuardOrphanCollisionBypassAndDetachedGCTail(t *testing.T) {
	t.Setenv("GCE_ACCESS_TOKEN", "fake-tok")
	now := time.Date(2026, 12, 12, 12, 0, 0, 0, time.UTC)
	releaseGCS := make(chan struct{})
	released := false
	releaseOnce := func() {
		if !released {
			released = true
			close(releaseGCS)
		}
	}
	t.Cleanup(releaseOnce)
	gcsSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		select {
		case <-releaseGCS:
		case <-r.Context().Done():
			return
		}
		w.WriteHeader(http.StatusOK)
		_, _ = w.Write([]byte(`{}`))
	}))
	defer gcsSrv.Close()
	t.Setenv("STORAGE_EMULATOR_HOST", gcsSrv.URL)

	dep, rsNew, podNew := makeControllerDeployPod("svc", "default", "hash-new", "img:v2")
	makeSM := func(activeRestoreID string) *unstructured.Unstructured {
		return &unstructured.Unstructured{
			Object: map[string]interface{}{
				"apiVersion": "hibernaut.gke.io/v1alpha1",
				"kind":       "Hibernaut",
				"metadata": map[string]interface{}{
					"name":      "deploy-svc",
					"namespace": "default",
					"ownerReferences": []interface{}{
						map[string]interface{}{"apiVersion": "apps/v1", "kind": workload.KindDeployment, "name": "svc", "uid": string(dep.UID), "controller": true},
					},
				},
				"spec": map[string]interface{}{
					"workloadKind": workload.KindDeployment,
					"workloadName": "svc",
					"logicalKey":   "default/deploy-svc",
				},
				"status": map[string]interface{}{
					"phase":                   "Restoring",
					"templateHash":            "hash-old",
					"lastSnapshotID":          "aaaa-snap-deploy-svc-2",
					"snapshotBucket":          "owned-bkt",
					"previousSnapshotID":      "bbbb-snap-deploy-svc-1",
					"previousSnapshotBucket":  "owned-bkt",
					"activeRestoreSnapshotID": activeRestoreID,
					"activeRestoreStartedAt":  now.Add(-1 * time.Minute).Format(time.RFC3339),
				},
			},
		}
	}

	// 1. Ineligible 1->2 bypass defers actively restoring snapshot (both activeRestoreSnapshotID and informer restore-from)
	//    while clearing status, recording abandonedSnapshots, and enqueuing only the non-restoring snapshot.
	fastSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(http.StatusOK)
		_, _ = w.Write([]byte(`{}`))
	}))
	defer fastSrv.Close()
	t.Setenv("STORAGE_EMULATOR_HOST", fastSrv.URL)
	fastGCS := gcsstore.NewClient("owned-bkt", "hibernaut")
	dep2 := dep.DeepCopy()
	dep2.Spec.Replicas = ptr.To[int32](2)
	delCh := make(chan asyncDeleteTask, 8)
	dynInelig := makeDynamicFakeForWorkloads(makeSM("aaaa-snap-deploy-svc-2"))
	cInelig := &Controller{
		clientset:          k8sfake.NewSimpleClientset(dep2, rsNew),
		dynClient:          dynInelig,
		gcsClient:          fastGCS,
		localBucket:        "owned-bkt",
		asyncDeleteCh:      delCh,
		asyncDeletePending: make(map[string]bool),
		nowFn:              func() time.Time { return now },
		log:                logr.Discard(),
	}
	wireSyncedEmptyPodIndexerForTest(cInelig)
	res := callMutatePod(t, cInelig, podNew, false)
	if !res.Allowed {
		t.Fatalf("expected ineligible bypass allowed, got %+v", res.Result)
	}
	cInelig.waitForAdmissionGCTail()
	gotSM, _ := dynInelig.Resource(hibernautGVR).Namespace("default").Get(context.Background(), "deploy-svc", metav1.GetOptions{})
	if ls, _, _ := unstructured.NestedString(gotSM.Object, "status", "lastSnapshotID"); ls != "" {
		t.Fatalf("expected lastSnapshotID cleared, got %q", ls)
	}
	ab, _, _ := unstructured.NestedString(gotSM.Object, "status", "abandonedSnapshots")
	if !strings.Contains(ab, "aaaa-snap-deploy-svc-2") || !strings.Contains(ab, "bbbb-snap-deploy-svc-1") {
		t.Fatalf("expected both owned IDs recorded in abandonedSnapshots, got %q", ab)
	}
	if len(delCh) != 1 || (<-delCh).snapID != "bbbb-snap-deploy-svc-1" {
		t.Fatalf("expected only non-restoring bbbb enqueued immediately")
	}

	// 2. Rollout abandon skips immediate enqueue for snapshot referenced by informer podByRestoreFromIndex,
	//    and returns promptly without waiting on a slow GCS server (detached 5s GC tail).
	restoringPod := &corev1.Pod{
		ObjectMeta: metav1.ObjectMeta{
			Name:        "svc-restoring",
			Namespace:   "default",
			UID:         "uid-restoring",
			Annotations: map[string]string{annRestoreFrom: "aaaa-snap-deploy-svc-2"},
		},
		Status: corev1.PodStatus{Phase: corev1.PodPending},
	}
	podIdx := cache.NewIndexer(cache.MetaNamespaceKeyFunc, cache.Indexers{
		cache.NamespaceIndex:  cache.MetaNamespaceIndexFunc,
		podByMigrationIndex:   podMigrationIndexFunc,
		podByRestoreFromIndex: podRestoreFromIndexFunc,
	})
	_ = podIdx.Add(restoringPod)
	t.Setenv("STORAGE_EMULATOR_HOST", gcsSrv.URL)
	slowGCS := gcsstore.NewClient("owned-bkt", "hibernaut")
	dynRoll := makeDynamicFakeForWorkloads(makeSM(""))
	cRoll := &Controller{
		clientset:          k8sfake.NewSimpleClientset(dep, rsNew),
		dynClient:          dynRoll,
		gcsClient:          slowGCS,
		localBucket:        "owned-bkt",
		podIndexer:         podIdx,
		podInformerSynced:  func() bool { return true },
		asyncDeleteCh:      delCh,
		asyncDeletePending: make(map[string]bool),
		nowFn:              func() time.Time { return now },
		log:                logr.Discard(),
	}
	cRoll.informersSynced.Store(true)
	start := time.Now()
	resRoll := callMutatePod(t, cRoll, podNew, false)
	if !resRoll.Allowed {
		t.Fatalf("expected rollout allowed with slow GCS, got %+v", resRoll.Result)
	}
	if elapsed := time.Since(start); elapsed > 1*time.Second {
		t.Fatalf("rollout admission blocked on slow GCS for %v", elapsed)
	}
	releaseOnce()
	cRoll.waitForAdmissionGCTail()
	if len(delCh) != 1 {
		t.Fatalf("expected 1 delete enqueued after rollout abandon, got %d", len(delCh))
	}
	if task := <-delCh; task.snapID != "bbbb-snap-deploy-svc-1" {
		t.Fatalf("expected only non-restoring bbbb enqueued after rollout abandon, got %+v", task)
	}

	// 3. Orphaned colliding Pod (no controller ownerRef) and foreign-Deployment Pod fall through to bypass (not HTTP 500).
	for _, kind := range []string{"orphaned", "foreign"} {
		var objs []runtime.Object
		objs = append(objs, dep, rsNew)
		_, foreignRS, colPod := makeControllerDeployPod("other-svc", "default", "hash-old", "img:v1")
		colPod.Labels[workload.LabelMigration] = "deploy-svc"
		colPod.Status.Phase = corev1.PodRunning
		if kind == "orphaned" {
			colPod.OwnerReferences = nil
		} else {
			objs = append(objs, foreignRS)
		}
		objs = append(objs, colPod)
		colIdx := cache.NewIndexer(cache.MetaNamespaceKeyFunc, cache.Indexers{
			cache.NamespaceIndex:  cache.MetaNamespaceIndexFunc,
			podByMigrationIndex:   podMigrationIndexFunc,
			podByRestoreFromIndex: podRestoreFromIndexFunc,
		})
		_ = colIdx.Add(colPod)
		cCol := &Controller{
			clientset:                k8sfake.NewSimpleClientset(objs...),
			dynClient:                makeDynamicFakeForWorkloads(makeSM("")),
			standbyPodIndexer:        colIdx,
			standbyPodInformerSynced: func() bool { return true },
			log:                      logr.Discard(),
		}
		resCol := callMutatePod(t, cCol, podNew, false)
		if !resCol.Allowed {
			t.Fatalf("%s colliding Pod should fall through to bypass (allowed=true), got %+v", kind, resCol.Result)
		}
	}
}

func TestFailedSnapshotClearedTombstoneBlocksStaleRepin(t *testing.T) {
	now := time.Date(2026, 12, 12, 12, 0, 0, 0, time.UTC)
	c := &Controller{nowFn: func() time.Time { return now }, log: logr.Discard()}
	sm := &unstructured.Unstructured{
		Object: map[string]interface{}{
			"status": map[string]interface{}{
				"phase":                  "Migrating",
				"lastRestoreFailureTime": now.Add(-1 * time.Minute).Format(time.RFC3339),
				"lastSnapshotID":         "aaaa-snap-cleared-1",
				"previousSnapshotID":     "bbbb-snap-other-2",
			},
		},
	}
	// Clear even when failedSnapshotProtectedTill starts empty, blocking stale CR re-pinning for 10m.
	c.clearFailedSnapshotProtectionByIDs("aaaa-snap-cleared-1")
	c.recordFailedSnapshotProtection(sm, now)
	if c.isProtectedFailedSnapshot("aaaa-snap-cleared-1", now) {
		t.Fatal("expected tombstoned snapshot ID skipped by recordFailedSnapshotProtection")
	}
	if !c.isProtectedFailedSnapshot("bbbb-snap-other-2", now) {
		t.Fatal("expected non-tombstoned snapshot ID still protected")
	}
	// After 10m tombstone expiry, protection can be recorded again.
	later := now.Add(failedSnapshotClearedTombstoneTTL + time.Second)
	c.recordFailedSnapshotProtection(sm, later)
	if !c.isProtectedFailedSnapshot("aaaa-snap-cleared-1", later) {
		t.Fatal("expected protection allowed after tombstone expiry")
	}
	// Map size stays bounded at maxFailedSnapshotClearedEntries.
	ids := make([]string, maxFailedSnapshotClearedEntries+20)
	for i := range ids {
		ids[i] = fmt.Sprintf("snap-cap-%05d", i)
	}
	c.clearFailedSnapshotProtectionByIDs(ids...)
	c.failedSnapshotProtectedMu.Lock()
	gotLen := len(c.failedSnapshotClearedTill)
	c.failedSnapshotProtectedMu.Unlock()
	if gotLen != maxFailedSnapshotClearedEntries {
		t.Fatalf("failedSnapshotClearedTill len = %d, want %d", gotLen, maxFailedSnapshotClearedEntries)
	}
}

func TestMultiGroupLWSPerOrdinalKueueEvictionIsolation(t *testing.T) {
	lwsOwner := metav1.OwnerReference{
		APIVersion: "leaderworkerset.x-k8s.io/v1",
		Kind:       workload.KindLeaderWorkerSet,
		Name:       "my-lws",
		UID:        "uid-lws",
		Controller: ptr.To(true),
	}
	makeLWSSTS := func(name string, reps int32) *appsv1.StatefulSet {
		return &appsv1.StatefulSet{
			ObjectMeta: metav1.ObjectMeta{
				Name:            name,
				Namespace:       "default",
				UID:             types.UID("uid-sts-" + name),
				OwnerReferences: []metav1.OwnerReference{lwsOwner},
			},
			Spec: appsv1.StatefulSetSpec{
				Replicas: ptr.To(reps),
				Template: corev1.PodTemplateSpec{
					ObjectMeta: metav1.ObjectMeta{
						Labels:      map[string]string{workload.LabelEnabled: "true", workload.LabelLWSName: name},
						Annotations: map[string]string{workload.LabelLWSSize: "1"},
					},
					Spec: corev1.PodSpec{Containers: []corev1.Container{{
						Name:      "vllm",
						Image:     "vllm:latest",
						Resources: corev1.ResourceRequirements{Limits: corev1.ResourceList{"nvidia.com/gpu": resource.MustParse("1")}},
					}}},
				},
			},
		}
	}
	stsMulti := makeLWSSTS("my-lws", 2)
	stsSingle := makeLWSSTS("single-lws", 1)
	stsSingle.OwnerReferences[0].Name = "single-lws"
	stsSingle.OwnerReferences[0].UID = "uid-lws-single"

	pod0 := &corev1.Pod{
		ObjectMeta: metav1.ObjectMeta{
			Name:        "my-lws-0",
			Namespace:   "default",
			UID:         "uid-pod-0",
			Labels:      map[string]string{workload.LabelEnabled: "true", workload.LabelKueuePrebuiltWorkload: "wl-group-0"},
			Annotations: map[string]string{workload.LabelKueuePrebuiltWorkload: "wl-group-1"}, // annotation must be ignored
		},
	}
	pod1 := &corev1.Pod{
		ObjectMeta: metav1.ObjectMeta{
			Name:      "my-lws-1",
			Namespace: "default",
			UID:       "uid-pod-1",
			Labels:    map[string]string{workload.LabelEnabled: "true", workload.LabelKueuePrebuiltWorkload: "wl-group-1"},
		},
	}
	makeEvictedWL := func(name, ownerName string, ownerUID types.UID) *unstructured.Unstructured {
		return &unstructured.Unstructured{
			Object: map[string]interface{}{
				"apiVersion": "kueue.x-k8s.io/v1beta1",
				"kind":       "Workload",
				"metadata": map[string]interface{}{
					"name":      name,
					"namespace": "default",
					"ownerReferences": []interface{}{
						map[string]interface{}{"apiVersion": "leaderworkerset.x-k8s.io/v1", "kind": workload.KindLeaderWorkerSet, "name": ownerName, "uid": string(ownerUID)},
					},
				},
				"status": map[string]interface{}{
					"conditions": []interface{}{
						map[string]interface{}{"type": "Evicted", "status": "True", "reason": "Preempted"},
					},
				},
			},
		}
	}
	kueueIdx := &kueueEvictionIndex{}
	kueueIdx.Upsert(makeEvictedWL("wl-group-1", "my-lws", "uid-lws"))
	kueueIdx.Upsert(makeEvictedWL("wl-single", "single-lws", "uid-lws-single"))
	stsCache := cache.NewIndexer(cache.MetaNamespaceKeyFunc, cache.Indexers{cache.NamespaceIndex: cache.MetaNamespaceIndexFunc})
	_ = stsCache.Add(stsMulti)
	_ = stsCache.Add(stsSingle)
	c := &Controller{
		clientset:                   k8sfake.NewSimpleClientset(stsMulti, stsSingle, pod0, pod1),
		dynClient:                   makeDynamicFakeForWorkloads(),
		stsLister:                   appslisters.NewStatefulSetLister(stsCache),
		stsInformerSynced:           func() bool { return true },
		kueueEvictionIdx:            kueueIdx,
		kueueWorkloadInformerSynced: func() bool { return true },
		log:                         logr.Discard(),
	}
	c.informersSynced.Store(true)
	c.kueueEvictionIdxReady.Store(true)
	desired, _, err := c.collectDesiredMigrations(context.Background())
	if err != nil {
		t.Fatalf("collectDesiredMigrations: %v", err)
	}
	if _, ok := desired["default/lws-my-lws-0"]; !ok {
		t.Fatalf("missing default/lws-my-lws-0 in desired: %+v", desired)
	}
	if desired["default/lws-my-lws-0"].KueueEvicted {
		t.Fatalf("expected group 0 unaffected when only group 1 is evicted: %+v", desired["default/lws-my-lws-0"])
	}
	if d1, ok := desired["default/lws-my-lws-1"]; !ok || !d1.KueueEvicted || d1.EvictionReason != "Preempted" {
		t.Fatalf("expected group 1 evicted, ok=%v got %+v (all=%+v)", ok, d1, desired)
	}
	if !desired["default/lws-single-lws-0"].KueueEvicted {
		t.Fatalf("expected replicas=1 LWS eviction intact, got %+v", desired["default/lws-single-lws-0"])
	}
	if refs := c.ownerRefsForCachedParent("default", workload.KindStatefulSet, "my-lws", stsMulti.UID); hasOwnerRefKind(refs, workload.KindLeaderWorkerSet) {
		t.Fatalf("expected LeaderWorkerSet omitted for replicas=2 cached StatefulSet, got %+v", refs)
	}
	if refs := c.ownerRefsForCachedParent("default", workload.KindStatefulSet, "single-lws", stsSingle.UID); !hasOwnerRefKind(refs, workload.KindLeaderWorkerSet) {
		t.Fatalf("expected LeaderWorkerSet kept for replicas=1 cached StatefulSet, got %+v", refs)
	}
}

func TestLayer2CollisionSkipsDeferredKillExemptPod(t *testing.T) {
	now := time.Date(2026, 12, 12, 12, 0, 0, 0, time.UTC)
	srcPod := &corev1.Pod{
		ObjectMeta: metav1.ObjectMeta{
			Name:      "job-src",
			Namespace: "default",
			UID:       "uid-src",
			Labels:    map[string]string{workload.LabelEnabled: "true", workload.LabelMigration: "job-demo"},
		},
		Status: corev1.PodStatus{Phase: corev1.PodRunning},
	}
	newPod := &corev1.Pod{
		ObjectMeta: metav1.ObjectMeta{
			Name:        "job-new",
			Namespace:   "default",
			UID:         "uid-new",
			Labels:      map[string]string{workload.LabelEnabled: "true", workload.LabelMigration: "job-demo"},
			Annotations: map[string]string{annRestoreFrom: pendingRestorePrefix + "aaaa-snap-1"},
		},
		Status: corev1.PodStatus{Phase: corev1.PodPending},
	}
	sm := &unstructured.Unstructured{
		Object: map[string]interface{}{
			"apiVersion": "hibernaut.gke.io/v1alpha1",
			"kind":       "Hibernaut",
			"metadata":   map[string]interface{}{"name": "job-demo", "namespace": "default"},
			"status": map[string]interface{}{
				"phase":                "Snapshotting",
				"activePod":            "job-src",
				"activePodUID":         "uid-src",
				"inProgressSnapshotID": "aaaa-snap-1",
				"captureDeadline":      now.Add(30 * time.Second).Format(time.RFC3339),
			},
		},
	}
	c := &Controller{
		clientset:       k8sfake.NewSimpleClientset(srcPod, newPod),
		dynClient:       makeDynamicFakeForWorkloads(sm),
		lastManagedPods: []corev1.Pod{*srcPod, *newPod},
		nowFn:           func() time.Time { return now },
		log:             logr.Discard(),
	}
	out := c.reconcileWorkloadKeyCollision(context.Background(), sm, desiredMigration{Namespace: "default", Name: "job-demo"})
	if col, _, _ := unstructured.NestedBool(out.Object, "status", "collision"); col {
		t.Fatalf("expected deferred-kill exempt source Pod excluded from Layer-2 collision")
	}
}

func TestABISkewManifestLookupFailsFastOnNonNotFound(t *testing.T) {
	t.Setenv("GCE_ACCESS_TOKEN", "fake-tok")
	t.Setenv("GCS_ALLOWED_BUCKETS", "bkt-2,bkt-3")
	var hits atomic.Int32
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		hits.Add(1)
		w.WriteHeader(http.StatusForbidden)
	}))
	defer srv.Close()
	gcs := gcsstore.NewClient("bkt-1", "hibernaut")
	gcs.BaseURL = srv.URL
	c := &Controller{gcsClient: gcs, localBucket: "bkt-1", log: logr.Discard()}
	sm := &unstructured.Unstructured{
		Object: map[string]interface{}{
			"metadata": map[string]interface{}{"name": "job-demo", "namespace": "default"},
		},
	}
	_, _, notFound, err := c.loadManifestForABISkewGC(context.Background(), "default", sm, "aaaa-snap-1", "bkt-1", "trainer")
	if err == nil || notFound {
		t.Fatalf("expected non-NotFound error, got notFound=%v err=%v", notFound, err)
	}
	if got := hits.Load(); got != 1 {
		t.Fatalf("expected immediate fail-closed return after 1 non-NotFound error, got %d requests", got)
	}
}

func TestOrphanSweepAdaptiveStalenessAndWarning(t *testing.T) {
	t.Setenv("GCE_ACCESS_TOKEN", "fake-tok")
	gcsSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(http.StatusOK)
		_, _ = w.Write([]byte(`{}`))
	}))
	defer gcsSrv.Close()
	gcs := gcsstore.NewClient("owned-bkt", "hibernaut")
	gcs.BaseURL = gcsSrv.URL
	curNow := time.Date(2026, 12, 12, 12, 0, 0, 0, time.UTC)
	k8sClient := k8sfake.NewSimpleClientset()
	c := &Controller{
		clientset:                  k8sClient,
		gcsClient:                  gcs,
		localBucket:                "owned-bkt",
		orphanSweepReconcilePeriod: 5 * time.Second,
		nowFn:                      func() time.Time { return curNow },
		log:                        logr.Discard(),
	}
	c.leaderTerm.Store(1)
	c.publishOrphanRefSnapshotWithDuration(nil, nil, curNow.Add(-20*time.Second), 12*time.Second)
	// maxAge = max(10s, 2*12s+2s) = 26s; age=20s must NOT be skipped as stale (check counter stays 0).
	if !c.runOrphanSweeperOnce(context.Background(), 1) {
		t.Fatal("expected sweep to proceed under adaptive maxAge=26s with age=20s")
	}
	// Cap at 5m: passDuration=10m still caps maxAge at 5m, and 5 consecutive stale skips emit OrphanSweepFailed Warning.
	c.publishOrphanRefSnapshotWithDuration(nil, nil, curNow.Add(-6*time.Minute), 10*time.Minute)
	for i := 0; i < orphanSweepStaleWarnThreshold; i++ {
		if c.runOrphanSweeperOnce(context.Background(), 1) {
			t.Fatalf("skip %d: expected stale skip past 5m cap", i+1)
		}
	}
	evs, _ := k8sClient.CoreV1().Events("").List(context.Background(), metav1.ListOptions{})
	var found bool
	for _, ev := range evs.Items {
		if ev.Reason == events.ReasonOrphanSweepFailed {
			found = true
			break
		}
	}
	if !found {
		t.Fatalf("expected OrphanSweepFailed Warning after %d consecutive stale skips, got %+v", orphanSweepStaleWarnThreshold, evs.Items)
	}
}
