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
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/go-logr/logr"
	appsv1 "k8s.io/api/apps/v1"
	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/runtime/schema"
	dynamicfake "k8s.io/client-go/dynamic/fake"
	k8sfake "k8s.io/client-go/kubernetes/fake"
	k8stesting "k8s.io/client-go/testing"
	"k8s.io/utils/ptr"

	"github.com/gke-labs/hibernaut/pkg/gcsstore"
	"github.com/gke-labs/hibernaut/pkg/workload"
)

func makeDeploymentHibernateFixtures(replicas int32, hash string) (*appsv1.Deployment, *appsv1.ReplicaSet, *corev1.Pod, *unstructured.Unstructured) {
	now := metav1.NewTime(time.Now())
	tmpl := corev1.PodTemplateSpec{
		ObjectMeta: metav1.ObjectMeta{
			Labels: map[string]string{
				"app":                 "demo",
				workload.LabelEnabled: "true",
			},
		},
		Spec: corev1.PodSpec{
			Containers: []corev1.Container{{Name: "worker", Image: "img:v1"}},
		},
	}
	dep := &appsv1.Deployment{
		ObjectMeta: metav1.ObjectMeta{
			Name:        "demo",
			Namespace:   "default",
			UID:         "uid-dep-1",
			Annotations: map[string]string{"deployment.kubernetes.io/revision": "1"},
		},
		Spec: appsv1.DeploymentSpec{
			Replicas: ptr.To(replicas),
			Strategy: appsv1.DeploymentStrategy{Type: appsv1.RecreateDeploymentStrategyType},
			Selector: &metav1.LabelSelector{MatchLabels: map[string]string{"app": "demo"}},
			Template: tmpl,
		},
	}
	rsTmpl := *tmpl.DeepCopy()
	rsTmpl.Labels[workload.LabelPodTemplateHash] = hash
	rs := &appsv1.ReplicaSet{
		ObjectMeta: metav1.ObjectMeta{
			Name:              "demo-" + hash,
			Namespace:         "default",
			UID:               "uid-rs-1",
			CreationTimestamp: metav1.NewTime(now.Add(-2 * time.Minute)),
			Labels:            map[string]string{"app": "demo", workload.LabelPodTemplateHash: hash},
			Annotations:       map[string]string{"deployment.kubernetes.io/revision": "1"},
			OwnerReferences: []metav1.OwnerReference{{
				APIVersion:         "apps/v1",
				Kind:               workload.KindDeployment,
				Name:               "demo",
				UID:                "uid-dep-1",
				Controller:         ptr.To(true),
				BlockOwnerDeletion: ptr.To(true),
			}},
		},
		Spec: appsv1.ReplicaSetSpec{Template: rsTmpl},
	}
	pod := &corev1.Pod{
		ObjectMeta: metav1.ObjectMeta{
			Name:              "demo-" + hash + "-abc",
			Namespace:         "default",
			UID:               "uid-pod-1",
			DeletionTimestamp: &now,
			Labels: map[string]string{
				"app":                         "demo",
				workload.LabelEnabled:         "true",
				workload.LabelPodTemplateHash: hash,
			},
			Annotations: map[string]string{
				annMigrationName: "deploy-demo",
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
		Spec: corev1.PodSpec{
			Containers: []corev1.Container{{Name: "worker", Image: "img:v1"}},
		},
	}
	sm := &unstructured.Unstructured{
		Object: map[string]interface{}{
			"apiVersion": "hibernaut.gke.io/v1alpha1",
			"kind":       "Hibernaut",
			"metadata": map[string]interface{}{
				"name":      "deploy-demo",
				"namespace": "default",
				"ownerReferences": []interface{}{
					map[string]interface{}{
						"apiVersion": "apps/v1",
						"kind":       workload.KindDeployment,
						"name":       "demo",
						"uid":        "uid-dep-1",
						"controller": true,
					},
				},
			},
			"spec": map[string]interface{}{
				"workloadKind": workload.KindDeployment,
				"workloadName": "demo",
			},
			"status": map[string]interface{}{
				"phase":          "Running",
				"templateHash":   hash,
				"lastSnapshotID": "1234-snap-deploy-demo-1",
			},
		},
	}
	return dep, rs, pod, sm
}

func newAgentForDeployTest(k8sObjs []runtime.Object, sm *unstructured.Unstructured) *HibernautAgent {
	scheme := runtime.NewScheme()
	dyn := dynamicfake.NewSimpleDynamicClientWithCustomListKinds(scheme, map[schema.GroupVersionResource]string{
		hibernautGVR: "HibernautList",
	}, sm)
	return &HibernautAgent{
		nodeName:  "node-1",
		clientset: k8sfake.NewSimpleClientset(k8sObjs...),
		dynClient: dyn,
		log:       logr.Discard(),
	}
}

func TestClassifyCaptureIntentDeploymentHibernate(t *testing.T) {
	t.Setenv("STORAGE_PROVIDER", "s3") // avoid real GCE metadata HTTP calls in unit test
	origMeta := gceMetadataBaseURL
	gceMetadataBaseURL = "http://127.0.0.1:1"
	defer func() { gceMetadataBaseURL = origMeta }()

	ctx := context.Background()

	// 1. Scale to zero on current RS -> capture as DeploymentHibernate / Suspended without kueueEvicted.
	dep, rs, pod, sm := makeDeploymentHibernateFixtures(0, "hash1")
	a := newAgentForDeployTest([]runtime.Object{dep, rs, pod}, sm)
	intent := a.classifyCaptureIntent(ctx, pod, "")
	if !intent.shouldCapture || intent.isKueueSuspend || intent.disownPod || intent.postPhase != "Suspended" || intent.reasonLabel != "DeploymentHibernate" {
		t.Fatalf("scale-to-zero intent = %+v, want DeploymentHibernate Suspended with isKueueSuspend=false", intent)
	}

	// 2. Opt-out annotation on Deployment or Pod skips capture.
	depOptOut, rs, pod, sm := makeDeploymentHibernateFixtures(0, "hash1")
	depOptOut.Annotations[workload.AnnotationHibernateOnScaleZero] = "false"
	a = newAgentForDeployTest([]runtime.Object{depOptOut, rs, pod}, sm)
	if intent := a.classifyCaptureIntent(ctx, pod, ""); intent.shouldCapture {
		t.Fatalf("expected Deployment opt-out to skip capture, got %+v", intent)
	}
	dep, rs, podOptOut, sm := makeDeploymentHibernateFixtures(0, "hash1")
	podOptOut.Annotations[workload.AnnotationHibernateOnScaleZero] = "false"
	a = newAgentForDeployTest([]runtime.Object{dep, rs, podOptOut}, sm)
	if intent := a.classifyCaptureIntent(ctx, podOptOut, ""); intent.shouldCapture {
		t.Fatalf("expected Pod opt-out to skip capture, got %+v", intent)
	}

	// 3. Deployment deletion skips capture.
	depDel, rs, pod, sm := makeDeploymentHibernateFixtures(0, "hash1")
	now := metav1.Now()
	depDel.DeletionTimestamp = &now
	a = newAgentForDeployTest([]runtime.Object{depDel, rs, pod}, sm)
	if intent := a.classifyCaptureIntent(ctx, pod, ""); intent.shouldCapture {
		t.Fatalf("expected deleting Deployment to skip capture, got %+v", intent)
	}

	// 4. Stale RS revision skips capture.
	depRev, rs, pod, sm := makeDeploymentHibernateFixtures(0, "hash1")
	depRev.Annotations["deployment.kubernetes.io/revision"] = "2"
	a = newAgentForDeployTest([]runtime.Object{depRev, rs, pod}, sm)
	if intent := a.classifyCaptureIntent(ctx, pod, ""); intent.shouldCapture {
		t.Fatalf("expected stale RS revision to skip capture, got %+v", intent)
	}

	// 5. Newer sibling RS skips capture.
	dep, rs, pod, sm = makeDeploymentHibernateFixtures(0, "hash1")
	newerRS := rs.DeepCopy()
	newerRS.Name = "demo-hash2"
	newerRS.UID = "uid-rs-2"
	newerRS.Labels[workload.LabelPodTemplateHash] = "hash2"
	newerRS.Annotations["deployment.kubernetes.io/revision"] = "2"
	newerRS.CreationTimestamp = metav1.NewTime(time.Now())
	a = newAgentForDeployTest([]runtime.Object{dep, rs, newerRS, pod}, sm)
	if intent := a.classifyCaptureIntent(ctx, pod, ""); intent.shouldCapture {
		t.Fatalf("expected newer sibling RS to skip capture, got %+v", intent)
	}

	// 6. Simultaneous template edit + scale-to-zero skips capture.
	depEdit, rs, pod, sm := makeDeploymentHibernateFixtures(0, "hash1")
	depEdit.Spec.Template.Spec.Containers[0].Image = "img:v2"
	a = newAgentForDeployTest([]runtime.Object{depEdit, rs, pod}, sm)
	if intent := a.classifyCaptureIntent(ctx, pod, ""); intent.shouldCapture {
		t.Fatalf("expected simultaneous template edit + scale-to-zero to skip capture, got %+v", intent)
	}

	// 7. ReplicaSet lookup error fails safe to no-capture.
	dep, rs, pod, sm = makeDeploymentHibernateFixtures(0, "hash1")
	fc := k8sfake.NewSimpleClientset(dep, pod)
	fc.PrependReactor("get", "replicasets", func(k8stesting.Action) (bool, runtime.Object, error) {
		return true, nil, errors.New("boom")
	})
	a = newAgentForDeployTest(nil, sm)
	a.clientset = fc
	if intent := a.classifyCaptureIntent(ctx, pod, ""); intent.shouldCapture {
		t.Fatalf("expected RS lookup error to fail safe to no-capture, got %+v", intent)
	}

	// 8. Unmarked API delete at replicas=1 (rollout) skips capture.
	dep, rs, pod, sm = makeDeploymentHibernateFixtures(1, "hash1")
	a = newAgentForDeployTest([]runtime.Object{dep, rs, pod}, sm)
	if intent := a.classifyCaptureIntent(ctx, pod, ""); intent.shouldCapture {
		t.Fatalf("expected replicas=1 unmarked delete to skip capture, got %+v", intent)
	}

	// 9. Explicit DisruptionTarget eviction at replicas=1 captures.
	dep, rs, podEvict, sm := makeDeploymentHibernateFixtures(1, "hash1")
	podEvict.Status.Conditions = []corev1.PodCondition{{
		Type:   corev1.DisruptionTarget,
		Status: corev1.ConditionTrue,
		Reason: "PreemptionByScheduler",
	}}
	a = newAgentForDeployTest([]runtime.Object{dep, rs, podEvict}, sm)
	if intent := a.classifyCaptureIntent(ctx, podEvict, ""); !intent.shouldCapture || !intent.disownPod {
		t.Fatalf("expected replicas=1 DisruptionTarget to capture with disown, got %+v", intent)
	}

	// 10. Ineligible replicas=2 skips capture, including on Spot preemption and planned handoff.
	dep2, rs, pod, sm := makeDeploymentHibernateFixtures(2, "hash1")
	a = newAgentForDeployTest([]runtime.Object{dep2, rs, pod}, sm)
	if intent := a.classifyCaptureIntent(ctx, pod, ""); intent.shouldCapture {
		t.Fatalf("expected replicas=2 Deployment to skip capture, got %+v", intent)
	}
	if intent := a.classifyCaptureIntent(ctx, pod, "GCESpotPreemption"); intent.shouldCapture {
		t.Fatalf("expected replicas=2 Deployment to skip GCESpotPreemption capture, got %+v", intent)
	}
	if intent := a.classifyCaptureIntent(ctx, pod, reasonFlexStartPlannedHandoff); intent.shouldCapture {
		t.Fatalf("expected replicas=2 Deployment to skip FlexStartPlannedHandoff capture, got %+v", intent)
	}

	// 10b. Rollout undo: RS revision 3 (older timestamp) beats sibling RS revision 2 (newer timestamp).
	depUndo, rsRev3, podUndo, smUndo := makeDeploymentHibernateFixtures(0, "hash-v1")
	depUndo.Annotations["deployment.kubernetes.io/revision"] = "3"
	rsRev3.Annotations["deployment.kubernetes.io/revision"] = "3"
	rsRev3.CreationTimestamp = metav1.NewTime(time.Now().Add(-15 * time.Minute))
	rsRev2 := rsRev3.DeepCopy()
	rsRev2.Name = "demo-hash-v2"
	rsRev2.UID = "uid-rs-2"
	rsRev2.Labels[workload.LabelPodTemplateHash] = "hash-v2"
	rsRev2.Annotations["deployment.kubernetes.io/revision"] = "2"
	rsRev2.CreationTimestamp = metav1.NewTime(time.Now().Add(-1 * time.Minute))
	a = newAgentForDeployTest([]runtime.Object{depUndo, rsRev3, rsRev2, podUndo}, smUndo)
	intentUndo := a.classifyCaptureIntent(ctx, podUndo, "")
	if !intentUndo.shouldCapture || intentUndo.reasonLabel != "DeploymentHibernate" {
		t.Fatalf("expected rollout-undo rev 3 to capture DeploymentHibernate, got %+v", intentUndo)
	}

	// 11. isWorkloadCurrentlyKueueSuspended reflects replicas <= 0 vs >= 1.
	dep0, rs, pod, sm := makeDeploymentHibernateFixtures(0, "hash1")
	a = newAgentForDeployTest([]runtime.Object{dep0, rs, pod}, sm)
	if !a.isWorkloadCurrentlyKueueSuspended(ctx, pod) {
		t.Fatal("expected replicas=0 Deployment treated as suspended")
	}
	dep1, rs, pod, sm := makeDeploymentHibernateFixtures(1, "hash1")
	a = newAgentForDeployTest([]runtime.Object{dep1, rs, pod}, sm)
	if a.isWorkloadCurrentlyKueueSuspended(ctx, pod) {
		t.Fatal("expected replicas=1 Deployment treated as active (not suspended)")
	}
}

func TestVerifyRestorePodOwnerChainDeploymentTemplateHash(t *testing.T) {
	ctx := context.Background()
	dep, rs, pod, sm := makeDeploymentHibernateFixtures(1, "hash1")
	a := newAgentForDeployTest([]runtime.Object{dep, rs, pod}, sm)
	tgt, ok := workload.ResolveDeploymentPodTarget(pod, "demo")
	if !ok {
		t.Fatal("expected valid Deployment target")
	}
	if err := a.verifyRestorePodOwnerChain(ctx, pod, tgt, sm, "1234-snap-deploy-demo-1"); err != nil {
		t.Fatalf("expected matching templateHash + owner chain authorized, got %v", err)
	}
	// Mismatched pod-template-hash denied.
	podMismatch := pod.DeepCopy()
	podMismatch.Labels[workload.LabelPodTemplateHash] = "hash2"
	if err := a.verifyRestorePodOwnerChain(ctx, podMismatch, tgt, sm, "1234-snap-deploy-demo-1"); err == nil {
		t.Fatal("expected mismatched pod-template-hash rejected")
	}
	// Mismatched Deployment UID denied.
	depWrong := dep.DeepCopy()
	depWrong.UID = "uid-dep-other"
	aWrong := newAgentForDeployTest([]runtime.Object{depWrong, rs, pod}, sm)
	if err := aWrong.verifyRestorePodOwnerChain(ctx, pod, tgt, sm, "1234-snap-deploy-demo-1"); err == nil {
		t.Fatal("expected mismatched Deployment UID rejected")
	}
}

func TestDeploymentHibernateCommitClearsKueueEvictedAndRecoversWorkloadKind(t *testing.T) {
	ctx := context.Background()
	t.Setenv("GCE_ACCESS_TOKEN", "fake-tok")
	var mu sync.Mutex
	var savedState gcsstore.WorkloadState
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		body, _ := io.ReadAll(r.Body)
		if r.Method == http.MethodPost || r.Method == http.MethodPut {
			var ws gcsstore.WorkloadState
			if json.Unmarshal(body, &ws) == nil && ws.LogicalKey != "" {
				mu.Lock()
				savedState = ws
				mu.Unlock()
			}
		}
		w.WriteHeader(http.StatusOK)
		_, _ = w.Write([]byte(`{}`))
	}))
	defer srv.Close()
	t.Setenv("STORAGE_EMULATOR_HOST", srv.URL)

	dep, rs, pod, sm := makeDeploymentHibernateFixtures(0, "hash1")
	_ = unstructured.SetNestedField(sm.Object, true, "status", "kueueEvicted")
	_ = unstructured.SetNestedField(sm.Object, "Snapshotting", "status", "phase")
	_ = unstructured.SetNestedField(sm.Object, "5678-snap-deploy-demo-2", "status", "inProgressSnapshotID")
	a := newAgentForDeployTest([]runtime.Object{dep, rs, pod}, sm)
	a.gcsClient = gcsstore.NewClient("owned-bkt", "hibernaut")
	a.gcsClient.BaseURL = srv.URL

	intent := captureIntent{
		shouldCapture:  true,
		isKueueSuspend: false,
		disownPod:      false,
		postPhase:      "Suspended",
		reasonLabel:    "DeploymentHibernate",
	}
	a.promoteCommittedCapture(ctx, pod, "5678-snap-deploy-demo-2", "owned-bkt", "1234-snap-deploy-demo-1", "owned-bkt", "", "", "worker", time.Now().Add(-time.Second), 500*time.Millisecond, 1024, 10.0, "", intent)

	gotSM, err := a.dynClient.Resource(hibernautGVR).Namespace("default").Get(ctx, "deploy-demo", metav1.GetOptions{})
	if err != nil {
		t.Fatal(err)
	}
	phase, _, _ := unstructured.NestedString(gotSM.Object, "status", "phase")
	kueueEv, _, _ := unstructured.NestedBool(gotSM.Object, "status", "kueueEvicted")
	msg, _, _ := unstructured.NestedString(gotSM.Object, "status", "message")
	if phase != "Suspended" || kueueEv {
		t.Fatalf("committed hibernate CR phase=%q kueueEvicted=%v, want Suspended/false", phase, kueueEv)
	}
	if !strings.Contains(msg, "Deployment hibernated") {
		t.Fatalf("unexpected hibernate status message: %q", msg)
	}
	if workload.ShouldPreserveSnapshotOnDelete(gotSM) {
		t.Fatal("expected committed DeploymentHibernate CR to NOT preserve snapshots on delete")
	}
	evList, _ := a.clientset.CoreV1().Events("default").List(ctx, metav1.ListOptions{})
	for _, ev := range evList.Items {
		if ev.Reason == "KueueSuspended" {
			t.Fatalf("unexpected KueueSuspended event emitted for DeploymentHibernate: %+v", ev)
		}
	}
	mu.Lock()
	gotKind, gotName := savedState.WorkloadKind, savedState.WorkloadName
	mu.Unlock()
	if gotKind != workload.KindDeployment || gotName != "demo" {
		t.Fatalf("persisted WorkloadState kind/name = %q/%q, want Deployment/demo", gotKind, gotName)
	}
}

func TestDeploymentCasPromoteSupersededOnRolloutWithDisownedPod(t *testing.T) {
	ctx := context.Background()
	dep, rs, podStart, sm := makeDeploymentHibernateFixtures(1, "hash1")
	_ = unstructured.SetNestedField(sm.Object, "Pending", "status", "phase")
	_ = unstructured.SetNestedField(sm.Object, "hash2", "status", "templateHash")
	_ = unstructured.SetNestedField(sm.Object, "", "status", "activePod")
	_ = unstructured.SetNestedField(sm.Object, "", "status", "activePodUID")

	disowned := podStart.DeepCopy()
	workload.StripControllerOwnershipKeepFinalizers(disowned)
	a := newAgentForDeployTest([]runtime.Object{dep, rs, disowned}, sm)
	a.activeCapturePods = map[string]*corev1.Pod{string(podStart.UID): podStart.DeepCopy()}

	_, outcome := a.casPromoteCommittedCapture(ctx, disowned, "5678-snap-deploy-demo-2", map[string]interface{}{"phase": "Migrating"})
	if outcome != promoteSuperseded {
		t.Fatalf("casPromote outcome = %v, want promoteSuperseded", outcome)
	}
}

func TestClassifyCaptureIntentDeploymentTransientGetFallback(t *testing.T) {
	t.Setenv("STORAGE_PROVIDER", "s3")
	origMeta := gceMetadataBaseURL
	gceMetadataBaseURL = "http://127.0.0.1:1"
	defer func() { gceMetadataBaseURL = origMeta }()

	ctx := context.Background()
	err500 := apierrors.NewInternalError(errors.New("apiserver unavailable"))
	delNow := metav1.Now()

	// 1. RS GET 500 with DisruptionTarget (non-shutdown preemption) captures using sm.spec.workloadName.
	dep, rs, pod, sm := makeDeploymentHibernateFixtures(1, "hash1")
	pod.DeletionTimestamp = &delNow
	pod.Status.Conditions = []corev1.PodCondition{{
		Type:   corev1.DisruptionTarget,
		Status: corev1.ConditionTrue,
		Reason: "PreemptionByScheduler",
	}}
	fc := k8sfake.NewSimpleClientset(dep, pod)
	fc.PrependReactor("get", "replicasets", func(k8stesting.Action) (bool, runtime.Object, error) {
		return true, nil, err500
	})
	a := newAgentForDeployTest(nil, sm)
	a.clientset = fc
	if intent := a.classifyCaptureIntent(ctx, pod, ""); !intent.shouldCapture || intent.isKueueSuspend {
		t.Fatalf("RS 500 + DisruptionTarget intent = %+v, want shouldCapture=true isKueueSuspend=false", intent)
	}

	// 2. RS GET 500 with dynClient=nil derives Deployment name from RS minus -<pod-template-hash>.
	aNoDyn := &HibernautAgent{nodeName: "node-1", clientset: fc, log: logr.Discard()}
	if intent := aNoDyn.classifyCaptureIntent(ctx, pod, ""); !intent.shouldCapture {
		t.Fatalf("RS 500 (no dynClient) + DisruptionTarget intent = %+v, want shouldCapture=true", intent)
	}

	// 3. RS GET 500 with mismatched migration-name annotation fails closed (skip).
	podMismatch := pod.DeepCopy()
	podMismatch.Annotations[annMigrationName] = "deploy-other"
	fcMismatch := k8sfake.NewSimpleClientset(dep, podMismatch)
	fcMismatch.PrependReactor("get", "replicasets", func(k8stesting.Action) (bool, runtime.Object, error) {
		return true, nil, err500
	})
	aMismatch := &HibernautAgent{nodeName: "node-1", clientset: fcMismatch, log: logr.Discard()}
	if intent := aMismatch.classifyCaptureIntent(ctx, podMismatch, ""); intent.shouldCapture {
		t.Fatalf("RS 500 with mismatched migration name should skip, got %+v", intent)
	}

	// 4. RS GET 500 with Kueue eviction captures as Suspended (isKueueSuspend=true).
	smKueue := sm.DeepCopy()
	_ = unstructured.SetNestedField(smKueue.Object, true, "status", "kueueEvicted")
	podKueue := pod.DeepCopy()
	podKueue.Status.Conditions = nil
	fcKueue := k8sfake.NewSimpleClientset(dep, podKueue)
	fcKueue.PrependReactor("get", "replicasets", func(k8stesting.Action) (bool, runtime.Object, error) {
		return true, nil, err500
	})
	aKueue := newAgentForDeployTest(nil, smKueue)
	aKueue.clientset = fcKueue
	if intent := aKueue.classifyCaptureIntent(ctx, podKueue, ""); !intent.shouldCapture || !intent.isKueueSuspend || intent.postPhase != "Suspended" {
		t.Fatalf("RS 500 + Kueue eviction intent = %+v, want Suspended Kueue capture", intent)
	}

	// 5. RS GET 500 on plain non-eviction deletion still skips capture.
	podPlain := pod.DeepCopy()
	podPlain.Status.Conditions = nil
	fcPlain := k8sfake.NewSimpleClientset(dep, podPlain)
	fcPlain.PrependReactor("get", "replicasets", func(k8stesting.Action) (bool, runtime.Object, error) {
		return true, nil, err500
	})
	aPlain := newAgentForDeployTest(nil, sm)
	aPlain.clientset = fcPlain
	if intent := aPlain.classifyCaptureIntent(ctx, podPlain, ""); intent.shouldCapture {
		t.Fatalf("RS 500 on plain delete should skip, got %+v", intent)
	}

	// 6. Deployment GET 500 with DisruptionTarget also captures.
	fcDep := k8sfake.NewSimpleClientset(rs, pod)
	fcDep.PrependReactor("get", "deployments", func(k8stesting.Action) (bool, runtime.Object, error) {
		return true, nil, err500
	})
	aDep := newAgentForDeployTest(nil, sm)
	aDep.clientset = fcDep
	if intent := aDep.classifyCaptureIntent(ctx, pod, ""); !intent.shouldCapture {
		t.Fatalf("Deployment 500 + DisruptionTarget intent = %+v, want shouldCapture=true", intent)
	}
}
