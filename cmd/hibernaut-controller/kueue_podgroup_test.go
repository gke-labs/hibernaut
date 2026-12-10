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
	"maps"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/go-logr/logr"
	admissionv1 "k8s.io/api/admission/v1"
	batchv1 "k8s.io/api/batch/v1"
	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/api/resource"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"k8s.io/apimachinery/pkg/types"
	dynamicfake "k8s.io/client-go/dynamic/fake"
	k8sfake "k8s.io/client-go/kubernetes/fake"
	k8stesting "k8s.io/client-go/testing"
	"k8s.io/client-go/tools/cache"
	k8syaml "sigs.k8s.io/yaml"

	"github.com/gke-labs/hibernaut/pkg/events"
	"github.com/gke-labs/hibernaut/pkg/gcsstore"
	"github.com/gke-labs/hibernaut/pkg/workload"
)

func TestKueuePodGroupEvictionAndQueueWaitRetentionBeyond60s(t *testing.T) {
	ctx := context.Background()
	now := time.Date(2026, 11, 25, 18, 0, 0, 0, time.UTC)
	var curNow time.Time
	var nowMu sync.Mutex
	curNow = now
	getNow := func() time.Time { nowMu.Lock(); defer nowMu.Unlock(); return curNow }
	setNow := func(ts time.Time) { nowMu.Lock(); curNow = ts; nowMu.Unlock() }

	scheme := runtime.NewScheme()
	listKinds := map[schema.GroupVersionResource]string{
		hibernautGVR:            "HibernautList",
		kueueWorkloadV1Beta2GVR: "WorkloadList",
		kueueWorkloadV1Beta1GVR: "WorkloadList",
		jobSetGVR:               "JobSetList",
		pyTorchJobGVR:           "PyTorchJobList",
	}

	// 1. Verify matchesKueueWorkload matches KindPod via PodGroup name and Pod OwnerReference.
	wlPG := &unstructured.Unstructured{
		Object: map[string]interface{}{
			"apiVersion": "kueue.x-k8s.io/v1beta2",
			"kind":       "Workload",
			"metadata": map[string]interface{}{
				"name":      "pod-my-pg-abc12",
				"namespace": "ml",
				"labels": map[string]interface{}{
					workload.LabelKueuePodGroupName: "my-pg",
				},
			},
			"status": map[string]interface{}{
				"conditions": []interface{}{
					map[string]interface{}{"type": "Evicted", "status": "True", "reason": "Preempted"},
				},
			},
		},
	}
	dmPG := desiredMigration{
		Namespace:     "ml",
		Name:          "podgroup-my-pg-0",
		WorkloadKind:  workload.KindPod,
		WorkloadName:  "pg-worker-0",
		ActivePodName: "pg-worker-0",
		ActivePodUID:  "uid-pg-pod-0",
		Labels: map[string]string{
			workload.LabelKueuePodGroupName: "my-pg",
		},
	}
	if !matchesKueueWorkload(wlPG, dmPG) {
		t.Fatal("expected matchesKueueWorkload=true for Kueue PodGroup KindPod")
	}

	// 2. Verify custom CRD OwnerReference passes verifyIncomingPodOwnerChain while ReplicaSet is rejected.
	isCtrl := true
	customPod := &corev1.Pod{
		ObjectMeta: metav1.ObjectMeta{
			Name:      "custom-worker-0",
			Namespace: "ml",
			Labels:    map[string]string{labelEnabled: "true"},
			Annotations: map[string]string{
				workload.AnnotationWorkloadKey:  "custom-run",
				workload.AnnotationReplicaIndex: "0",
			},
			OwnerReferences: []metav1.OwnerReference{{
				APIVersion: "ml.example.io/v1",
				Kind:       "CustomTraining",
				Name:       "custom-run",
				UID:        "uid-custom-1",
				Controller: &isCtrl,
			}},
		},
	}
	customTgt, ok := workload.ResolvePodTarget(customPod)
	if !ok {
		t.Fatal("expected customPod to resolve")
	}

	// 3. Queue-wait retention guard: Suspended/evicted KindPod CR survives +2h with NO live Pod,
	// whereas a PodSucceeded KindPod CR is GC'd promptly!
	smSuspended := &unstructured.Unstructured{
		Object: map[string]interface{}{
			"apiVersion": "hibernaut.gke.io/v1alpha1",
			"kind":       "Hibernaut",
			"metadata": map[string]interface{}{
				"name":              "podgroup-my-pg-0",
				"namespace":         "ml",
				"uid":               "uid-sm-susp",
				"creationTimestamp": now.Format(time.RFC3339),
				"labels": map[string]interface{}{
					workload.LabelKueuePodGroupName: "my-pg",
				},
			},
			"spec": map[string]interface{}{
				"workloadKind": workload.KindPod,
				"workloadName": "pg-worker-0",
				"logicalKey":   "ml/podgroup-my-pg-0",
			},
			"status": map[string]interface{}{
				"phase":              "Suspended",
				"kueueEvicted":       true,
				"lastSnapshotID":     "snap-pg-1",
				"snapshotBucket":     "bkt",
				"lastTransitionTime": now.Format(time.RFC3339),
			},
		},
	}

	// Succeeded KindPod CR (pod exited 0 -> should NOT be retained past 60s!).
	smSucceeded := &unstructured.Unstructured{
		Object: map[string]interface{}{
			"apiVersion": "hibernaut.gke.io/v1alpha1",
			"kind":       "Hibernaut",
			"metadata": map[string]interface{}{
				"name":              "pod-done-run",
				"namespace":         "ml",
				"uid":               "uid-sm-done",
				"creationTimestamp": now.Format(time.RFC3339),
			},
			"spec": map[string]interface{}{
				"workloadKind": workload.KindPod,
				"workloadName": "done-worker",
				"logicalKey":   "ml/done-run",
			},
			"status": map[string]interface{}{
				"phase":              "Running",
				"activePod":          "done-worker",
				"lastSnapshotID":     "snap-done-1",
				"lastTransitionTime": now.Format(time.RFC3339),
			},
		},
	}
	succeededPod := &corev1.Pod{
		ObjectMeta: metav1.ObjectMeta{
			Name:              "done-worker",
			Namespace:         "ml",
			CreationTimestamp: metav1.NewTime(now.Add(time.Second)),
			Labels: map[string]string{
				labelEnabled:            "true",
				workload.LabelMigration: "pod-done-run",
			},
			Annotations: map[string]string{
				workload.AnnotationWorkloadKey: "done-run",
			},
		},
		Spec: corev1.PodSpec{
			Containers: []corev1.Container{{Name: "trainer"}},
		},
		Status: corev1.PodStatus{
			Phase: corev1.PodSucceeded,
			ContainerStatuses: []corev1.ContainerStatus{{
				Name: "trainer",
				State: corev1.ContainerState{
					Terminated: &corev1.ContainerStateTerminated{ExitCode: 0},
				},
			}},
		},
	}

	k8s := k8sfake.NewSimpleClientset(succeededPod)
	dyn := dynamicfake.NewSimpleDynamicClientWithCustomListKinds(scheme, listKinds, smSuspended, smSucceeded, wlPG)
	ctrl := &Controller{
		clientset:             k8s,
		dynClient:             dyn,
		webhookClientset:      k8s,
		webhookDynClient:      dyn,
		suspendedPodRetention: 24 * time.Hour,
		nowFn:                 getNow,
		log:                   logr.Discard(),
	}
	ctrl.informersSynced.Store(true)

	if _, spoofReason, err := ctrl.verifyIncomingPodOwnerChain(ctx, customTgt, customPod, nil); err != nil || spoofReason != "" {
		t.Fatalf("expected custom CRD owner Pod to pass verifyIncomingPodOwnerChain, got spoof=%q err=%v", spoofReason, err)
	}
	rsPod := customPod.DeepCopy()
	rsPod.OwnerReferences[0] = metav1.OwnerReference{APIVersion: "apps/v1", Kind: "ReplicaSet", Name: "rs-1", UID: "uid-rs", Controller: &isCtrl}
	if _, spoofReason, _ := ctrl.verifyIncomingPodOwnerChain(ctx, customTgt, rsPod, nil); spoofReason == "" {
		t.Fatal("expected ReplicaSet-owned Pod to still be rejected by verifyIncomingPodOwnerChain")
	}

	// Run reconcileHibernautsAndGC at t=0 and again at t=+2h with empty activeMigrations (simulating >60s & >2h queue wait).
	ctrl.reconcileHibernautsAndGC(ctx, map[string]bool{})
	setNow(now.Add(2 * time.Hour))
	ctrl.reconcileHibernautsAndGC(ctx, map[string]bool{})

	// Suspended/evicted KindPod MUST still exist with its snapshot intact!
	gotSusp, err := dyn.Resource(hibernautGVR).Namespace("ml").Get(ctx, "podgroup-my-pg-0", metav1.GetOptions{})
	if err != nil || gotSusp == nil {
		t.Fatalf("expected suspended KindPod Hibernaut CR to survive +2h queue wait, got err=%v", err)
	}
	if snap, _, _ := unstructured.NestedString(gotSusp.Object, "status", "lastSnapshotID"); snap != "snap-pg-1" {
		t.Fatalf("expected suspended KindPod snapshot intact, got %q", snap)
	}

	// Completed (PodSucceeded) KindPod MUST have been garbage-collected!
	if _, err := dyn.Resource(hibernautGVR).Namespace("ml").Get(ctx, "pod-done-run", metav1.GetOptions{}); err == nil {
		t.Fatal("expected PodSucceeded KindPod Hibernaut CR to be garbage-collected after 60s")
	}
}

func TestHibernautSpecGuardProtectsControllerAnnotations(t *testing.T) {
	helmBin := resolveHelmBinaryForAgentMountsTest(t)
	_, docs, _ := renderHelmChartForAgentMountsTest(t, helmBin, "../../deploy/charts/gke-hibernaut")
	vapYAML := docs["ValidatingAdmissionPolicy/hibernaut-spec-guard"]
	if vapYAML == "" {
		t.Fatal("missing ValidatingAdmissionPolicy/hibernaut-spec-guard in rendered chart")
	}

	var vapObj map[string]interface{}
	if err := k8syaml.Unmarshal([]byte(vapYAML), &vapObj); err != nil {
		t.Fatalf("unmarshal hibernaut-spec-guard: %v", err)
	}
	vals, found, err := unstructured.NestedSlice(vapObj, "spec", "validations")
	if err != nil || !found || len(vals) < 2 {
		t.Fatalf("expected >=2 validations in hibernaut-spec-guard, got len=%d err=%v", len(vals), err)
	}
	exprs := make([]string, 0, len(vals))
	for i, raw := range vals {
		e, _ := raw.(map[string]interface{})["expression"].(string)
		if strings.TrimSpace(e) == "" {
			t.Fatalf("validation[%d] expression is empty", i)
		}
		exprs = append(exprs, e)
	}

	evalAll := func(op, user string, oldObj interface{}, newObj map[string]interface{}) (bool, error) {
		for _, expr := range exprs {
			ok, err := evalK8sCELExpr(expr, map[string]interface{}{
				"request": map[string]interface{}{
					"operation": op,
					"namespace": "tester-alice",
					"userInfo":  map[string]interface{}{"username": user},
				},
				"oldObject": oldObj,
				"object":    newObj,
			})
			if err != nil {
				return false, err
			}
			if !ok {
				return false, nil
			}
		}
		return true, nil
	}

	origSpec := map[string]interface{}{
		"workloadKind":   "Pod",
		"workloadName":   "worker-0",
		"logicalKey":     "tester-alice/worker-0",
		"fallbackPolicy": "ColdRestart",
	}
	makeCR := func(anns, lbls map[string]interface{}, finalizers []interface{}) map[string]interface{} {
		md := map[string]interface{}{
			"name":      "worker-0",
			"namespace": "tester-alice",
		}
		if anns != nil {
			md["annotations"] = anns
		}
		if lbls != nil {
			md["labels"] = lbls
		}
		if finalizers != nil {
			md["finalizers"] = finalizers
		}
		return map[string]interface{}{
			"metadata": md,
			"spec":     maps.Clone(origSpec),
		}
	}

	ctrlSA := "system:serviceaccount:hibernaut-system:hibernaut-controller-sa"
	testerUser := "alice@example.com"
	baseAnns := map[string]interface{}{
		annOwnerUID:          "uid-crd-123",
		annExpiredSnapshotID: "snap-old-1",
	}
	baseLbls := map[string]interface{}{
		workload.LabelKueuePodGroupName: "pg-train",
	}

	cases := []struct {
		name      string
		op        string
		user      string
		oldObj    interface{}
		newObj    map[string]interface{}
		wantAllow bool
	}{
		{
			name:      "tester_add_expired_snapshot_id_denied",
			op:        "UPDATE",
			user:      testerUser,
			oldObj:    makeCR(nil, nil, nil),
			newObj:    makeCR(map[string]interface{}{annExpiredSnapshotID: "snap-forged"}, nil, nil),
			wantAllow: false,
		},
		{
			name:      "tester_modify_expired_snapshot_id_denied",
			op:        "UPDATE",
			user:      testerUser,
			oldObj:    makeCR(maps.Clone(baseAnns), nil, nil),
			newObj:    makeCR(map[string]interface{}{annOwnerUID: "uid-crd-123", annExpiredSnapshotID: "snap-forged"}, nil, nil),
			wantAllow: false,
		},
		{
			name:      "tester_delete_expired_snapshot_id_denied",
			op:        "UPDATE",
			user:      testerUser,
			oldObj:    makeCR(maps.Clone(baseAnns), nil, nil),
			newObj:    makeCR(map[string]interface{}{annOwnerUID: "uid-crd-123"}, nil, nil),
			wantAllow: false,
		},
		{
			name:      "tester_add_owner_uid_denied",
			op:        "UPDATE",
			user:      testerUser,
			oldObj:    makeCR(nil, nil, nil),
			newObj:    makeCR(map[string]interface{}{annOwnerUID: "uid-forged"}, nil, nil),
			wantAllow: false,
		},
		{
			name:      "tester_modify_owner_uid_denied",
			op:        "UPDATE",
			user:      testerUser,
			oldObj:    makeCR(maps.Clone(baseAnns), nil, nil),
			newObj:    makeCR(map[string]interface{}{annOwnerUID: "uid-other", annExpiredSnapshotID: "snap-old-1"}, nil, nil),
			wantAllow: false,
		},
		{
			name:      "tester_delete_owner_uid_denied",
			op:        "UPDATE",
			user:      testerUser,
			oldObj:    makeCR(maps.Clone(baseAnns), nil, nil),
			newObj:    makeCR(map[string]interface{}{annExpiredSnapshotID: "snap-old-1"}, nil, nil),
			wantAllow: false,
		},
		{
			name:      "tester_wipe_all_annotations_removing_owner_uid_denied",
			op:        "UPDATE",
			user:      testerUser,
			oldObj:    makeCR(maps.Clone(baseAnns), nil, nil),
			newObj:    makeCR(nil, nil, nil),
			wantAllow: false,
		},
		{
			name:      "tester_spoof_max_fallback_snapshots_on_CR_denied",
			op:        "UPDATE",
			user:      testerUser,
			oldObj:    makeCR(maps.Clone(baseAnns), nil, nil),
			newObj:    makeCR(map[string]interface{}{annOwnerUID: "uid-crd-123", annExpiredSnapshotID: "snap-old-1", workload.AnnotationMaxFallbackSnapshots: "0"}, nil, nil),
			wantAllow: false,
		},
		{
			name:      "tester_mutate_kueue_pod_group_label_denied",
			op:        "UPDATE",
			user:      testerUser,
			oldObj:    makeCR(maps.Clone(baseAnns), maps.Clone(baseLbls), nil),
			newObj:    makeCR(maps.Clone(baseAnns), map[string]interface{}{workload.LabelKueuePodGroupName: "pg-hijacked"}, nil),
			wantAllow: false,
		},
		{
			name:      "tester_delete_kueue_pod_group_label_denied",
			op:        "UPDATE",
			user:      testerUser,
			oldObj:    makeCR(maps.Clone(baseAnns), maps.Clone(baseLbls), nil),
			newObj:    makeCR(maps.Clone(baseAnns), nil, nil),
			wantAllow: false,
		},
		{
			name:      "tester_add_kueue_multikueue_origin_annotation_denied",
			op:        "UPDATE",
			user:      testerUser,
			oldObj:    makeCR(maps.Clone(baseAnns), maps.Clone(baseLbls), nil),
			newObj:    makeCR(map[string]interface{}{annOwnerUID: "uid-crd-123", annExpiredSnapshotID: "snap-old-1", "kueue.x-k8s.io/multikueue-origin": "spoofed-mgr"}, maps.Clone(baseLbls), nil),
			wantAllow: false,
		},
		{
			name:      "tester_modify_kueue_annotation_denied",
			op:        "UPDATE",
			user:      testerUser,
			oldObj:    makeCR(map[string]interface{}{annOwnerUID: "uid-crd-123", "kueue.x-k8s.io/queue-name": "lq-a"}, nil, nil),
			newObj:    makeCR(map[string]interface{}{annOwnerUID: "uid-crd-123", "kueue.x-k8s.io/queue-name": "lq-b"}, nil, nil),
			wantAllow: false,
		},
		{
			name:      "tester_delete_kueue_annotation_denied",
			op:        "UPDATE",
			user:      testerUser,
			oldObj:    makeCR(map[string]interface{}{annOwnerUID: "uid-crd-123", "kueue.x-k8s.io/queue-name": "lq-a"}, nil, nil),
			newObj:    makeCR(map[string]interface{}{annOwnerUID: "uid-crd-123"}, nil, nil),
			wantAllow: false,
		},
		{
			name:      "controller_sa_modify_kueue_annotation_allowed",
			op:        "UPDATE",
			user:      ctrlSA,
			oldObj:    makeCR(map[string]interface{}{annOwnerUID: "uid-crd-123", "kueue.x-k8s.io/queue-name": "lq-a"}, nil, nil),
			newObj:    makeCR(map[string]interface{}{annOwnerUID: "uid-crd-123", "kueue.x-k8s.io/queue-name": "lq-b"}, nil, nil),
			wantAllow: true,
		},
		{
			name:      "tester_add_trigger_preemption_preserving_internal_annotations_allowed",
			op:        "UPDATE",
			user:      testerUser,
			oldObj:    makeCR(maps.Clone(baseAnns), maps.Clone(baseLbls), nil),
			newObj:    makeCR(map[string]interface{}{annOwnerUID: "uid-crd-123", annExpiredSnapshotID: "snap-old-1", "hibernaut.gke.io/trigger-preemption": "true"}, maps.Clone(baseLbls), nil),
			wantAllow: true,
		},
		{
			name:      "tester_remove_trigger_preemption_preserving_internal_annotations_allowed",
			op:        "UPDATE",
			user:      testerUser,
			oldObj:    makeCR(map[string]interface{}{annOwnerUID: "uid-crd-123", "hibernaut.gke.io/trigger-preemption": "true"}, nil, nil),
			newObj:    makeCR(map[string]interface{}{annOwnerUID: "uid-crd-123"}, nil, nil),
			wantAllow: true,
		},
		{
			name:      "tester_add_purge_on_delete_preserving_internal_annotations_allowed",
			op:        "UPDATE",
			user:      testerUser,
			oldObj:    makeCR(maps.Clone(baseAnns), maps.Clone(baseLbls), nil),
			newObj:    makeCR(map[string]interface{}{annOwnerUID: "uid-crd-123", annExpiredSnapshotID: "snap-old-1", workload.AnnotationPurgeOnDelete: "true"}, maps.Clone(baseLbls), nil),
			wantAllow: true,
		},
		{
			name:      "tester_remove_purge_on_delete_preserving_internal_annotations_allowed",
			op:        "UPDATE",
			user:      testerUser,
			oldObj:    makeCR(map[string]interface{}{annOwnerUID: "uid-crd-123", workload.AnnotationPurgeOnDelete: "true"}, nil, nil),
			newObj:    makeCR(map[string]interface{}{annOwnerUID: "uid-crd-123"}, nil, nil),
			wantAllow: true,
		},
		{
			name:      "tester_add_purge_on_delete_label_denied",
			op:        "UPDATE",
			user:      testerUser,
			oldObj:    makeCR(maps.Clone(baseAnns), maps.Clone(baseLbls), nil),
			newObj:    makeCR(maps.Clone(baseAnns), map[string]interface{}{workload.LabelKueuePodGroupName: "pg-train", workload.AnnotationPurgeOnDelete: "true"}, nil),
			wantAllow: false,
		},
		{
			name:      "tester_non_hibernaut_annotation_and_finalizer_clear_allowed",
			op:        "UPDATE",
			user:      testerUser,
			oldObj:    makeCR(maps.Clone(baseAnns), maps.Clone(baseLbls), []interface{}{gcFinalizer}),
			newObj:    makeCR(map[string]interface{}{annOwnerUID: "uid-crd-123", annExpiredSnapshotID: "snap-old-1", "example.com/audit-note": "ok"}, maps.Clone(baseLbls), []interface{}{}),
			wantAllow: true,
		},
		{
			name:      "controller_sa_modify_expired_snapshot_id_and_owner_uid_allowed",
			op:        "UPDATE",
			user:      ctrlSA,
			oldObj:    makeCR(maps.Clone(baseAnns), maps.Clone(baseLbls), nil),
			newObj:    makeCR(map[string]interface{}{annOwnerUID: "uid-crd-456", annExpiredSnapshotID: "snap-old-2"}, map[string]interface{}{workload.LabelKueuePodGroupName: "pg-new"}, nil),
			wantAllow: true,
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			got, err := evalAll(tc.op, tc.user, tc.oldObj, tc.newObj)
			if err != nil {
				t.Fatalf("CEL eval failed: %v", err)
			}
			if got != tc.wantAllow {
				t.Fatalf("hibernaut-spec-guard allowed=%t, want %t", got, tc.wantAllow)
			}
		})
	}
}

func TestControllerPodGroupSpoofStaleCRDSchemaAndFallbackPrune(t *testing.T) {
	ctx := context.Background()

	// 1. matchesKueueWorkload must NOT allow a KindPod with a forged kueue.x-k8s.io/pod-group-name
	// label to match an unrelated Job or another standalone Pod's Kueue Workload.
	t.Run("matchesKueueWorkload_blocks_podgroup_cross_workload_spoofing", func(t *testing.T) {
		victimJobWL := &unstructured.Unstructured{
			Object: map[string]interface{}{
				"apiVersion": "kueue.x-k8s.io/v1beta2",
				"kind":       "Workload",
				"metadata": map[string]interface{}{
					"name":      "job-victim-train-a1b2c",
					"namespace": "ml",
					"labels": map[string]interface{}{
						"kueue.x-k8s.io/job-uid": "uid-victim-job",
					},
					"ownerReferences": []interface{}{
						map[string]interface{}{
							"apiVersion": "batch/v1",
							"kind":       "Job",
							"name":       "victim-train",
							"uid":        "uid-victim-job",
						},
					},
				},
			},
		}
		spoofAgainstJob := desiredMigration{
			Namespace:     "ml",
			Name:          "podgroup-job-victim-train-a1b2c-0",
			WorkloadKind:  workload.KindPod,
			WorkloadName:  "attacker-pod",
			ActivePodName: "attacker-pod",
			ActivePodUID:  "uid-attacker-pod",
			OwnerUID:      "uid-attacker-pod",
			Labels: map[string]string{
				workload.LabelKueuePodGroupName: "job-victim-train-a1b2c",
			},
		}
		if matchesKueueWorkload(victimJobWL, spoofAgainstJob) {
			t.Fatal("forged KindPod pod-group-name matched victim Job Workload")
		}

		victimPodWL := &unstructured.Unstructured{
			Object: map[string]interface{}{
				"apiVersion": "kueue.x-k8s.io/v1beta2",
				"kind":       "Workload",
				"metadata": map[string]interface{}{
					"name":      "pod-victim-pod-a1b2c",
					"namespace": "ml",
					"labels": map[string]interface{}{
						"kueue.x-k8s.io/job-uid": "uid-victim-pod",
					},
					"ownerReferences": []interface{}{
						map[string]interface{}{
							"apiVersion": "v1",
							"kind":       "Pod",
							"name":       "victim-pod",
							"uid":        "uid-victim-pod",
						},
					},
				},
			},
		}
		spoofAgainstPod := desiredMigration{
			Namespace:     "ml",
			Name:          "podgroup-victim-pod-0",
			WorkloadKind:  workload.KindPod,
			WorkloadName:  "attacker-pod",
			ActivePodName: "attacker-pod",
			ActivePodUID:  "uid-attacker-pod",
			OwnerUID:      "uid-attacker-pod",
			Labels: map[string]string{
				workload.LabelKueuePodGroupName: "victim-pod",
			},
		}
		if matchesKueueWorkload(victimPodWL, spoofAgainstPod) {
			t.Fatal("forged KindPod pod-group-name matched another standalone Pod Workload")
		}

		// Also reject even if victim single-Pod Workload omits job-uid label.
		victimPodWLNoJobUID := victimPodWL.DeepCopy()
		victimPodWLNoJobUID.SetLabels(nil)
		if matchesKueueWorkload(victimPodWLNoJobUID, spoofAgainstPod) {
			t.Fatal("forged KindPod pod-group-name matched another standalone Pod Workload without job-uid")
		}

		// Legitimate multi-pod Kueue PodGroup Workload (job-uid="unknown", wlName==pgName) must still match
		// both live and suspended replicas!
		realMultiPodPGWL := &unstructured.Unstructured{
			Object: map[string]interface{}{
				"apiVersion": "kueue.x-k8s.io/v1beta2",
				"kind":       "Workload",
				"metadata": map[string]interface{}{
					"name":      "real-pg",
					"namespace": "ml",
					"labels": map[string]interface{}{
						"kueue.x-k8s.io/job-uid": "unknown",
					},
					"ownerReferences": []interface{}{
						map[string]interface{}{
							"apiVersion": "v1",
							"kind":       "Pod",
							"name":       "real-pg-0",
							"uid":        "uid-real-pg-0",
						},
					},
				},
			},
		}
		dmReplica1 := desiredMigration{
			Namespace:     "ml",
			Name:          "podgroup-real-pg-1",
			WorkloadKind:  workload.KindPod,
			WorkloadName:  "real-pg-1",
			ActivePodName: "real-pg-1",
			ActivePodUID:  "uid-real-pg-1",
			Labels: map[string]string{
				workload.LabelKueuePodGroupName: "real-pg",
			},
		}
		if !matchesKueueWorkload(realMultiPodPGWL, dmReplica1) {
			t.Fatal("expected real multi-pod Kueue PodGroup Workload (job-uid=unknown) to match replica 1")
		}
	})

	// 2. Stale v0.1.1 CRD schema dropping lastSnapshotCreatedAt/previousSnapshotCreatedAt must emit
	// Warning StaleHibernautCRDSchema.
	t.Run("detectAndWarnStaleCRDSchema_warns_on_v012_timestamp_fields_dropped", func(t *testing.T) {
		k8s := k8sfake.NewSimpleClientset()
		ctrl := &Controller{
			clientset: k8s,
			nowFn:     func() time.Time { return time.Date(2026, 11, 26, 12, 0, 0, 0, time.UTC) },
			log:       logr.Discard(),
		}
		desiredStatus := map[string]interface{}{
			"phase":                     "Migrating",
			"lastSnapshotID":            "snap-v012",
			"lastSnapshotCreatedAt":     "2026-11-26T11:55:00Z",
			"previousSnapshotCreatedAt": "2026-11-26T11:50:00Z",
			"crossCluster":              false,
		}
		// Simulate v0.1.1 CRD server read-back where crossCluster exists, but v0.1.2 timestamp fields were pruned.
		pruned := &unstructured.Unstructured{
			Object: map[string]interface{}{
				"apiVersion": "hibernaut.gke.io/v1alpha1",
				"kind":       "Hibernaut",
				"metadata": map[string]interface{}{
					"name":      "job-stale-crd",
					"namespace": "ml",
					"uid":       "uid-stale-crd",
				},
				"status": map[string]interface{}{
					"phase":          "Migrating",
					"lastSnapshotID": "snap-v012",
					"crossCluster":   false,
				},
			},
		}
		ctrl.detectAndWarnStaleCRDSchema(ctx, "ml", "job-stale-crd", desiredStatus, pruned)
		evList, err := k8s.CoreV1().Events("ml").List(ctx, metav1.ListOptions{})
		if err != nil {
			t.Fatalf("list events: %v", err)
		}
		found := false
		for _, ev := range evList.Items {
			if ev.Reason == events.ReasonStaleHibernautCRDSchema &&
				strings.Contains(ev.Message, "lastSnapshotCreatedAt") &&
				strings.Contains(ev.Message, "previousSnapshotCreatedAt") {
				found = true
				break
			}
		}
		if !found {
			t.Fatalf("expected Warning %s mentioning v0.1.2 timestamp fields, got events=%v", events.ReasonStaleHibernautCRDSchema, evList.Items)
		}
	})

	// 3. Unrestored placeholder Pod (Status.Phase == PodRunning with restore-from annotation while
	// Hibernaut.status.phase == Migrating and not actively restoring) must STILL expire a stale
	// snapshot past maxSnapshotAge (whereas a running non-restore Pod must NOT expire).
	t.Run("expireStaleSnapshotsIfNeeded_expires_for_unrestored_placeholder_pod_running", func(t *testing.T) {
		t0 := time.Date(2026, 11, 26, 10, 0, 0, 0, time.UTC)
		tExpired := t0.Add(2 * time.Minute)
		sm := &unstructured.Unstructured{
			Object: map[string]interface{}{
				"apiVersion": "hibernaut.gke.io/v1alpha1",
				"kind":       "Hibernaut",
				"metadata": map[string]interface{}{
					"name":      "placeholder-exp-job",
					"namespace": "ml",
					"uid":       "uid-ph-exp",
					"annotations": map[string]interface{}{
						workload.AnnotationMaxSnapshotAge: "1m",
					},
				},
				"spec": map[string]interface{}{
					"workloadKind":   workload.KindJob,
					"workloadName":   "placeholder-exp-job",
					"logicalKey":     "ml/placeholder-exp-job",
					"fallbackPolicy": workload.FallbackColdRestart,
				},
				"status": map[string]interface{}{
					"phase":                 "Migrating",
					"lastSnapshotID":        "snap-stale-ph",
					"lastSnapshotCreatedAt": t0.Format(time.RFC3339),
					"snapshotBucket":        "bkt-ph",
				},
			},
		}
		placeholderPod := &corev1.Pod{
			ObjectMeta: metav1.ObjectMeta{
				Name:      "placeholder-exp-job-abc",
				Namespace: "ml",
				Labels:    map[string]string{workload.LabelMigration: "placeholder-exp-job"},
				Annotations: map[string]string{
					annRestoreFrom:                    "snap-stale-ph",
					workload.AnnotationMaxSnapshotAge: "1m",
				},
			},
			Status: corev1.PodStatus{Phase: corev1.PodRunning},
		}
		dyn := dynamicfake.NewSimpleDynamicClientWithCustomListKinds(runtime.NewScheme(), map[schema.GroupVersionResource]string{hibernautGVR: "HibernautList"}, sm)
		k8s := k8sfake.NewSimpleClientset(placeholderPod)
		ctrl := &Controller{
			clientset: k8s,
			dynClient: dyn,
			nowFn:     func() time.Time { return tExpired },
			log:       logr.Discard(),
		}
		dm := desiredMigration{
			Namespace:      "ml",
			Name:           "placeholder-exp-job",
			LogicalKey:     "ml/placeholder-exp-job",
			WorkloadKind:   workload.KindJob,
			WorkloadName:   "placeholder-exp-job",
			FallbackPolicy: workload.FallbackColdRestart,
		}
		updated, expired, failClosed, _ := ctrl.expireStaleSnapshotsIfNeeded(ctx, sm, "ml", placeholderPod, &dm, false)
		if !expired || failClosed {
			t.Fatalf("expected unrestored placeholder Pod to expire stale snapshot under ColdRestart, got expired=%v failClosed=%v", expired, failClosed)
		}
		if gotAnn := updated.GetAnnotations()[annExpiredSnapshotID]; gotAnn != "snap-stale-ph" {
			t.Fatalf("expected annExpiredSnapshotID=snap-stale-ph stamped on CR, got %q", gotAnn)
		}

		// Also verify reconcileInterruptedOrSupersededSnapshots step 1c does not suppress proactive expiry
		// when the only Running pod is an unrestored restore-from placeholder!
		srv1c, _, _ := newMockStorageServerForControllerTests(t)
		gcs1c := newTestGCSClientForController(t, srv1c.URL, "bkt-ph")
		smStep1c := sm.DeepCopy()
		dyn1c := dynamicfake.NewSimpleDynamicClientWithCustomListKinds(runtime.NewScheme(), map[schema.GroupVersionResource]string{hibernautGVR: "HibernautList"}, smStep1c)
		k8s1c := k8sfake.NewSimpleClientset(placeholderPod.DeepCopy())
		ctrl1c := &Controller{
			clientset: k8s1c,
			dynClient: dyn1c,
			gcsClient: gcs1c,
			nowFn:     func() time.Time { return tExpired },
			log:       logr.Discard(),
		}
		after1c := ctrl1c.reconcileInterruptedOrSupersededSnapshots(ctx, smStep1c, dm)
		if gotLast, _, _ := unstructured.NestedString(after1c.Object, "status", "lastSnapshotID"); gotLast != "" {
			t.Fatalf("expected step 1c to proactively expire stale snapshot despite unrestored placeholder PodRunning, got lastSnapshotID=%q", gotLast)
		}
		if gotAnn := after1c.GetAnnotations()[annExpiredSnapshotID]; gotAnn != "snap-stale-ph" {
			t.Fatalf("expected step 1c to stamp annExpiredSnapshotID=snap-stale-ph, got %q", gotAnn)
		}

		// Non-restore running Pod (no restore-from) must NOT expire its snapshot while running.
		smFreshRun := sm.DeepCopy()
		normalRunningPod := &corev1.Pod{
			ObjectMeta: metav1.ObjectMeta{Name: "normal-pod", Namespace: "ml"},
			Status:     corev1.PodStatus{Phase: corev1.PodRunning},
		}
		if _, expNormal, _, _ := ctrl.expireStaleSnapshotsIfNeeded(ctx, smFreshRun, "ml", normalRunningPod, &dm, true); expNormal {
			t.Fatal("non-restore Running pod must not expire snapshot")
		}
	})

	// 4. pruneFallbackSnapshotIfZeroOnResume must wait until all spec.containers report Ready=true.
	t.Run("pruneFallbackSnapshotIfZeroOnResume_waits_for_all_spec_containers", func(t *testing.T) {
		now := time.Date(2026, 11, 26, 12, 0, 0, 0, time.UTC)
		srv, _, _ := newMockStorageServerForControllerTests(t)
		gcsCli := newTestGCSClientForController(t, srv.URL, "prune-multi-bkt")
		sm := &unstructured.Unstructured{
			Object: map[string]interface{}{
				"apiVersion": "hibernaut.gke.io/v1alpha1",
				"kind":       "Hibernaut",
				"metadata": map[string]interface{}{
					"name":        "multi-cont-job",
					"namespace":   "ml",
					"annotations": map[string]interface{}{workload.AnnotationMaxFallbackSnapshots: "0"},
				},
				"spec": map[string]interface{}{
					"workloadKind": workload.KindJob,
					"workloadName": "multi-cont-job",
					"logicalKey":   "ml/multi-cont-job",
				},
				"status": map[string]interface{}{
					"phase":          "Resumed",
					"activePod":      "multi-cont-pod",
					"lastSnapshotID": "snap-multi-1",
					"snapshotBucket": "prune-multi-bkt",
				},
			},
		}
		partialPod := &corev1.Pod{
			ObjectMeta: metav1.ObjectMeta{Name: "multi-cont-pod", Namespace: "ml"},
			Spec: corev1.PodSpec{
				NodeName: "node-ok",
				Containers: []corev1.Container{
					{Name: "trainer", Image: "pytorch:2.5"},
					{Name: "sidecar", Image: "busybox"},
				},
			},
			Status: corev1.PodStatus{
				Phase: corev1.PodRunning,
				ContainerStatuses: []corev1.ContainerStatus{
					{Name: "trainer", Ready: true},
				},
			},
		}
		okNode := &corev1.Node{ObjectMeta: metav1.ObjectMeta{Name: "node-ok"}}
		dyn := dynamicfake.NewSimpleDynamicClientWithCustomListKinds(runtime.NewScheme(), map[schema.GroupVersionResource]string{hibernautGVR: "HibernautList"}, sm)
		k8s := k8sfake.NewSimpleClientset(partialPod, okNode)
		ctrl := &Controller{
			clientset: k8s,
			dynClient: dyn,
			gcsClient: gcsCli,
			nowFn:     func() time.Time { return now },
			log:       logr.Discard(),
		}
		out := ctrl.pruneFallbackSnapshotIfZeroOnResume(ctx, sm, desiredMigration{Namespace: "ml", Name: "multi-cont-job", LogicalKey: "ml/multi-cont-job"})
		if lastID, _, _ := unstructured.NestedString(out.Object, "status", "lastSnapshotID"); lastID != "snap-multi-1" {
			t.Fatalf("expected lastSnapshotID preserved while only 1/2 spec.containers has ContainerStatus, got %q", lastID)
		}
	})
}

func TestKindPodImmediateGCAndColdRestartAndPendingRetention(t *testing.T) {
	ctx := context.Background()
	curNow := time.Date(2026, 11, 27, 6, 0, 0, 0, time.UTC)

	seedSnapshotAndState := func(t *testing.T, objs *sync.Map, gcsCli *gcsstore.Client, ns, key, snapID string) {
		t.Helper()
		idxBytes, _ := json.Marshal(gcsstore.SnapshotIndex{
			ContentUID:    snapID,
			Namespace:     ns,
			ContainerName: "trainer",
			ChunkSize:     64 * 1024,
			TotalBytes:    16,
			TotalChunks:   2,
			CreatedAt:     curNow.Add(-30 * time.Minute),
			Files: []gcsstore.FileEntry{
				{RelPath: "manifest.yaml", Size: 8},
				{RelPath: "pstree.img", Size: 8},
			},
		})
		objs.Store(gcsCli.WithNamespace(ns).SnapshotIndexObjectName(snapID, "trainer"), idxBytes)
		objs.Store("hibernaut/ns/"+ns+"/"+snapID+"/trainer/pages-1.img.chunk0", []byte("chunk"))
		if err := gcsCli.SaveWorkloadState(ctx, gcsstore.WorkloadState{
			LogicalKey:     key,
			Namespace:      ns,
			WorkloadKind:   workload.KindPod,
			WorkloadName:   "pod-0",
			ContainerName:  "trainer",
			LastSnapshotID: snapID,
			SnapshotBucket: gcsCli.Bucket,
			Phase:          "Suspended",
			UpdatedAt:      curNow.Add(-30 * time.Minute),
		}); err != nil {
			t.Fatalf("seed WorkloadState: %v", err)
		}
	}

	// 1(a): Explicit `kubectl delete hibernaut` on a Suspended ownerless KindPod CR MUST delete snapshots + WorkloadState immediately.
	t.Run("explicit_delete_ownerless_kindpod_deletes_snapshot_and_state_immediately", func(t *testing.T) {
		srv, objs, deleteCalls := newMockStorageServerForControllerTests(t)
		gcsCli := newTestGCSClientForController(t, srv.URL, "kp-gc-bkt")
		seedSnapshotAndState(t, objs, gcsCli, "ml", "ml/podgroup-g1-0", "abcd-snap-kp-del-1")

		delTS := metav1.NewTime(curNow.Add(-5 * time.Second))
		sm := &unstructured.Unstructured{
			Object: map[string]interface{}{
				"apiVersion": "hibernaut.gke.io/v1alpha1",
				"kind":       "Hibernaut",
				"metadata": map[string]interface{}{
					"name":       "podgroup-g1-0",
					"namespace":  "ml",
					"uid":        "uid-kp-del-1",
					"finalizers": []interface{}{gcFinalizer},
				},
				"spec": map[string]interface{}{
					"workloadKind": workload.KindPod,
					"workloadName": "pod-0",
					"logicalKey":   "ml/podgroup-g1-0",
				},
				"status": map[string]interface{}{
					"phase":          "Suspended",
					"kueueEvicted":   true,
					"crossCluster":   true,
					"containerName":  "trainer",
					"lastSnapshotID": "abcd-snap-kp-del-1",
					"snapshotBucket": "kp-gc-bkt",
				},
			},
		}
		sm.SetDeletionTimestamp(&delTS)

		dyn := dynamicfake.NewSimpleDynamicClientWithCustomListKinds(runtime.NewScheme(), map[schema.GroupVersionResource]string{
			hibernautGVR:            "HibernautList",
			kueueWorkloadV1Beta2GVR: "WorkloadList",
			kueueWorkloadV1Beta1GVR: "WorkloadList",
		}, sm)
		ctrl := &Controller{
			clientset:             k8sfake.NewSimpleClientset(),
			dynClient:             dyn,
			gcsClient:             gcsCli,
			suspendedPodRetention: 24 * time.Hour,
			nowFn:                 func() time.Time { return curNow },
			log:                   logr.Discard(),
		}
		ctrl.reconcileHibernautsAndGC(ctx, map[string]bool{})

		if deleteCalls.Load() == 0 {
			t.Fatalf("expected explicit delete on ownerless KindPod CR to delete snapshot objects immediately, got 0 delete calls")
		}
		if ws, _ := gcsCli.LoadWorkloadState(ctx, "ml/podgroup-g1-0"); ws != nil {
			t.Fatalf("expected WorkloadState deleted on explicit delete of ownerless KindPod CR, got %+v", ws)
		}
	})

	// 1(b): Single-cluster Suspended KindPod CR past orphan-grace-period MUST delete snapshots + WorkloadState immediately
	// (instead of leaking them for 7 days via shouldPreserveSnapshotsOnDelete).
	t.Run("orphan_grace_expired_single_cluster_kindpod_deletes_snapshot_and_state", func(t *testing.T) {
		srv, objs, deleteCalls := newMockStorageServerForControllerTests(t)
		gcsCli := newTestGCSClientForController(t, srv.URL, "kp-orphan-bkt")
		seedSnapshotAndState(t, objs, gcsCli, "ml", "ml/podgroup-orphan-0", "abcd-snap-kp-orphan-1")

		sm := &unstructured.Unstructured{
			Object: map[string]interface{}{
				"apiVersion": "hibernaut.gke.io/v1alpha1",
				"kind":       "Hibernaut",
				"metadata": map[string]interface{}{
					"name":       "podgroup-orphan-0",
					"namespace":  "ml",
					"uid":        "uid-kp-orphan-1",
					"finalizers": []interface{}{gcFinalizer},
					"annotations": map[string]interface{}{
						workload.AnnotationOrphanGracePeriod: "5m",
					},
				},
				"spec": map[string]interface{}{
					"workloadKind": workload.KindPod,
					"workloadName": "pod-0",
					"logicalKey":   "ml/podgroup-orphan-0",
				},
				"status": map[string]interface{}{
					"phase":              "Suspended",
					"kueueEvicted":       true,
					"containerName":      "trainer",
					"lastSnapshotID":     "abcd-snap-kp-orphan-1",
					"snapshotBucket":     "kp-orphan-bkt",
					"lastTransitionTime": curNow.Add(-10 * time.Minute).Format(time.RFC3339),
				},
			},
		}
		dyn := dynamicfake.NewSimpleDynamicClientWithCustomListKinds(runtime.NewScheme(), map[schema.GroupVersionResource]string{
			hibernautGVR:            "HibernautList",
			kueueWorkloadV1Beta2GVR: "WorkloadList",
			kueueWorkloadV1Beta1GVR: "WorkloadList",
		}, sm)
		nowVar := curNow
		ctrl := &Controller{
			clientset:             k8sfake.NewSimpleClientset(),
			dynClient:             dyn,
			gcsClient:             gcsCli,
			suspendedPodRetention: 24 * time.Hour,
			nowFn:                 func() time.Time { return nowVar },
			log:                   logr.Discard(),
		}
		// Pass 1 records missingDesiredSince; Pass 2 at +65s runs orphan GC.
		ctrl.reconcileHibernautsAndGC(ctx, map[string]bool{})
		nowVar = curNow.Add(65 * time.Second)
		ctrl.reconcileHibernautsAndGC(ctx, map[string]bool{})

		if deleteCalls.Load() == 0 {
			t.Fatalf("expected orphan-grace-expired single-cluster Suspended KindPod to delete snapshot objects immediately, got 0 delete calls")
		}
		if ws, _ := gcsCli.LoadWorkloadState(ctx, "ml/podgroup-orphan-0"); ws != nil {
			t.Fatalf("expected WorkloadState deleted on orphan-grace expiry of single-cluster KindPod CR, got %+v", ws)
		}
		if _, err := dyn.Resource(hibernautGVR).Namespace("ml").Get(ctx, "podgroup-orphan-0", metav1.GetOptions{}); !apierrors.IsNotFound(err) {
			t.Fatalf("expected Hibernaut CR deleted after orphan-grace expiry, err=%v", err)
		}
	})

	// 2 (Item 7b3): shouldRetainSuspendedKindPod MUST retain phase == "Migrating (ColdRestart)".
	t.Run("shouldRetainSuspendedKindPod_retains_Migrating_ColdRestart", func(t *testing.T) {
		smCold := &unstructured.Unstructured{
			Object: map[string]interface{}{
				"apiVersion": "hibernaut.gke.io/v1alpha1",
				"kind":       "Hibernaut",
				"metadata":   map[string]interface{}{"name": "kp-cold", "namespace": "ml"},
				"spec":       map[string]interface{}{"workloadKind": workload.KindPod},
				"status": map[string]interface{}{
					"phase":              "Migrating (ColdRestart)",
					"lastTransitionTime": curNow.Add(-2 * time.Minute).Format(time.RFC3339),
				},
			},
		}
		ctrl := &Controller{
			suspendedPodRetention: 24 * time.Hour,
			nowFn:                 func() time.Time { return curNow },
			log:                   logr.Discard(),
		}
		if !ctrl.shouldRetainSuspendedKindPod(ctx, smCold, curNow) {
			t.Fatalf("expected shouldRetainSuspendedKindPod=true for phase=\"Migrating (ColdRestart)\" within retention grace")
		}
	})

	// 3 (Item 12): expireStaleSnapshotsIfNeeded on ColdRestart MUST clear kueueEvicted=false so an empty
	// "Pending" KindPod CR with no snapshots and no unfinished Kueue Workload is NOT retained for 24h.
	t.Run("expireStaleSnapshots_ColdRestart_clears_kueueEvicted_and_does_not_retain_empty_Pending_CR", func(t *testing.T) {
		staleTime := curNow.Add(-3 * time.Hour)
		sm := &unstructured.Unstructured{
			Object: map[string]interface{}{
				"apiVersion": "hibernaut.gke.io/v1alpha1",
				"kind":       "Hibernaut",
				"metadata": map[string]interface{}{
					"name":      "kp-empty-pending",
					"namespace": "ml",
					"annotations": map[string]interface{}{
						workload.AnnotationMaxSnapshotAge: "1h",
					},
				},
				"spec": map[string]interface{}{
					"workloadKind":   workload.KindPod,
					"workloadName":   "pod-0",
					"logicalKey":     "ml/kp-empty-pending",
					"fallbackPolicy": workload.FallbackColdRestart,
				},
				"status": map[string]interface{}{
					"phase":                 "Suspended",
					"kueueEvicted":          true,
					"lastSnapshotID":        "abcd-snap-stale-kp",
					"lastSnapshotCreatedAt": staleTime.Format(time.RFC3339),
					"lastTransitionTime":    staleTime.Format(time.RFC3339),
				},
			},
		}
		dyn := dynamicfake.NewSimpleDynamicClientWithCustomListKinds(runtime.NewScheme(), map[schema.GroupVersionResource]string{
			hibernautGVR:            "HibernautList",
			kueueWorkloadV1Beta2GVR: "WorkloadList",
			kueueWorkloadV1Beta1GVR: "WorkloadList",
		}, sm)
		ctrl := &Controller{
			clientset:             k8sfake.NewSimpleClientset(),
			dynClient:             dyn,
			suspendedPodRetention: 24 * time.Hour,
			nowFn:                 func() time.Time { return curNow },
			log:                   logr.Discard(),
		}
		updated, expired, failClosed, _ := ctrl.expireStaleSnapshotsIfNeeded(ctx, sm, "ml", nil, nil, false)
		if !expired || failClosed {
			t.Fatalf("expected expired=true failClosed=false, got expired=%v failClosed=%v", expired, failClosed)
		}
		gotKueueEvicted, _, _ := unstructured.NestedBool(updated.Object, "status", "kueueEvicted")
		if gotKueueEvicted {
			t.Fatalf("expected status.kueueEvicted cleared to false when all snapshots expire under ColdRestart")
		}
		if ctrl.shouldRetainSuspendedKindPod(ctx, updated, curNow) {
			t.Fatalf("expected shouldRetainSuspendedKindPod=false on empty Pending KindPod CR with no snapshots and no Kueue Workload")
		}
	})
}

func TestKindPodSucceededImmediateGCAndTombstonesAndStaleActivePod(t *testing.T) {
	ctx := context.Background()
	curNow := time.Date(2026, 11, 27, 6, 30, 0, 0, time.UTC)
	crCreated := metav1.NewTime(curNow.Add(-20 * time.Minute))

	// 1. PodSucceeded KindPod emits Completed: true in collectDesiredMigrations and reconcileWorkloads
	// transitions Hibernaut to "Completed" and garbage-collects snapshots immediately (without waiting 60s),
	// even when status.activePod still references an earlier preempted Pod name!
	srv, objs, deleteCalls := newMockStorageServerForControllerTests(t)
	gcsCli := newTestGCSClientForController(t, srv.URL, "kp-done-bkt")
	idxBytes, _ := json.Marshal(gcsstore.SnapshotIndex{
		ContentUID:    "abcd-snap-kp-done-1",
		Namespace:     "ml",
		ContainerName: "trainer",
		ChunkSize:     64 * 1024,
		TotalBytes:    16,
		TotalChunks:   2,
		CreatedAt:     curNow.Add(-15 * time.Minute),
		Files: []gcsstore.FileEntry{
			{RelPath: "manifest.yaml", Size: 8},
			{RelPath: "pstree.img", Size: 8},
		},
	})
	objs.Store(gcsCli.WithNamespace("ml").SnapshotIndexObjectName("abcd-snap-kp-done-1", "trainer"), idxBytes)
	objs.Store("hibernaut/ns/ml/abcd-snap-kp-done-1/trainer/pages-1.img.chunk0", []byte("chunk"))

	isFalse := false
	succeededReplacementPod := &corev1.Pod{
		ObjectMeta: metav1.ObjectMeta{
			Name:              "pg-worker-0-replacement",
			Namespace:         "ml",
			UID:               types.UID("uid-pg-replacement"),
			CreationTimestamp: metav1.NewTime(curNow.Add(-5 * time.Minute)),
			Labels: map[string]string{
				workload.LabelEnabled:                 "true",
				workload.LabelKueuePodGroupName:       "train-pg",
				workload.LabelKueuePodGroupTotalCount: "1",
				workload.LabelReplicaIndex:            "0",
			},
			Annotations: map[string]string{
				"hibernaut.gke.io/injected": "true",
			},
			OwnerReferences: []metav1.OwnerReference{{
				APIVersion: "kueue.x-k8s.io/v1beta2",
				Kind:       "Workload",
				Name:       "pod-train-pg-1a2b3",
				UID:        "uid-kueue-wl-train-pg",
				Controller: &isFalse,
			}},
		},
		Spec: corev1.PodSpec{
			NodeName: "gpu-node-2",
			Containers: []corev1.Container{{
				Name:      "trainer",
				Resources: corev1.ResourceRequirements{Limits: corev1.ResourceList{"nvidia.com/gpu": resource.MustParse("1")}},
			}},
		},
		Status: corev1.PodStatus{
			Phase: corev1.PodSucceeded,
			ContainerStatuses: []corev1.ContainerStatus{{
				Name: "trainer",
				State: corev1.ContainerState{
					Terminated: &corev1.ContainerStateTerminated{
						ExitCode:   0,
						FinishedAt: metav1.NewTime(curNow.Add(-10 * time.Second)),
					},
				},
			}},
		},
	}
	target, ok := workload.ResolvePodTarget(succeededReplacementPod)
	if !ok {
		t.Fatalf("ResolvePodTarget failed on succeededReplacementPod")
	}

	sm := &unstructured.Unstructured{
		Object: map[string]interface{}{
			"apiVersion": "hibernaut.gke.io/v1alpha1",
			"kind":       "Hibernaut",
			"metadata": map[string]interface{}{
				"name":       target.HibernautName,
				"namespace":  "ml",
				"uid":        "uid-sm-kp-done",
				"finalizers": []interface{}{gcFinalizer},
			},
			"spec": map[string]interface{}{
				"workloadKind": workload.KindPod,
				"workloadName": "pg-worker-0-old-preempted",
				"logicalKey":   target.LogicalKey,
			},
			"status": map[string]interface{}{
				"phase":          "Resumed",
				"activePod":      succeededReplacementPod.Name,
				"containerName":  "trainer",
				"lastSnapshotID": "abcd-snap-kp-done-1",
				"snapshotBucket": "kp-done-bkt",
			},
		},
	}
	sm.SetCreationTimestamp(crCreated)

	dyn := dynamicfake.NewSimpleDynamicClientWithCustomListKinds(runtime.NewScheme(), map[schema.GroupVersionResource]string{
		hibernautGVR:              "HibernautList",
		jobSetGVR:                 "JobSetList",
		pyTorchJobGVR:             "PyTorchJobList",
		kueueWorkloadV1Beta2GVR:   "WorkloadList",
		kueueWorkloadV1Beta1GVR:   "WorkloadList",
		kueueLocalQueueV1Beta2GVR: "LocalQueueList",
		kueueLocalQueueV1Beta1GVR: "LocalQueueList",
	}, sm)
	k8s := k8sfake.NewSimpleClientset(succeededReplacementPod)
	ctrl := &Controller{
		clientset: k8s,
		dynClient: dyn,
		gcsClient: gcsCli,
		nowFn:     func() time.Time { return curNow },
		log:       logr.Discard(),
	}

	// Verify succeededPodForMigration matches the replacement Pod despite stale status.activePod.
	if gotPod := ctrl.succeededPodForMigration(ctx, sm, workload.KindPod, "pg-worker-0-old-preempted", ""); gotPod != succeededReplacementPod.Name {
		t.Fatalf("succeededPodForMigration with stale status.activePod = %q, want %q", gotPod, succeededReplacementPod.Name)
	}

	desired, complete, err := ctrl.collectDesiredMigrations(ctx)
	if err != nil || !complete {
		t.Fatalf("collectDesiredMigrations: complete=%v err=%v", complete, err)
	}
	dm, exists := desired["ml/"+target.HibernautName]
	if !exists || !dm.Completed {
		t.Fatalf("expected Completed: true desired entry for PodSucceeded KindPod, got exists=%v dm=%+v", exists, dm)
	}

	ctrl.reconcileWorkloads(ctx)
	gotSM, err := dyn.Resource(hibernautGVR).Namespace("ml").Get(ctx, target.HibernautName, metav1.GetOptions{})
	if err != nil {
		t.Fatalf("get Hibernaut after reconcileWorkloads: %v", err)
	}
	gotPhase, _, _ := unstructured.NestedString(gotSM.Object, "status", "phase")
	gotCleaned, _, _ := unstructured.NestedBool(gotSM.Object, "status", "gcCleanedUp")
	if gotPhase != "Completed" || !gotCleaned || deleteCalls.Load() == 0 {
		t.Fatalf("expected immediate Completed transition and snapshot GC, got phase=%q gcCleanedUp=%v deleteCalls=%d",
			gotPhase, gotCleaned, deleteCalls.Load())
	}

	// 2. recordParentTombstone on a deleted PodSucceeded KindPod MUST record completion so <60s Pod cleanup
	// never preserves snapshots on a cross-cluster CR.
	ctrlTomb := &Controller{
		nowFn: func() time.Time { return curNow },
		log:   logr.Discard(),
	}
	ctrlTomb.recordParentTombstone(workload.KindPod, succeededReplacementPod)
	ccSM := sm.DeepCopy()
	_ = unstructured.SetNestedField(ccSM.Object, "Suspended", "status", "phase")
	_ = unstructured.SetNestedField(ccSM.Object, true, "status", "crossCluster")
	if preserve, why := ctrlTomb.shouldPreserveSnapshotsOnDelete(ctx, ccSM); preserve || why == "" {
		t.Fatalf("expected Pod tombstone to prevent preserving completed KindPod snapshots, got preserve=%v why=%q", preserve, why)
	}
}

func TestCustomCRDKindPodPendingRelaxationAndAccelFallback(t *testing.T) {
	ctx := context.Background()
	curNow := time.Date(2026, 11, 27, 7, 0, 0, 0, time.UTC)
	unschedSince := metav1.NewTime(curNow.Add(-10 * time.Minute))
	isCtrl := true

	mkPendingKindPod := func(name string, withController bool, hardNodeTerm corev1.NodeSelectorRequirement) *corev1.Pod {
		p := &corev1.Pod{
			ObjectMeta: metav1.ObjectMeta{
				Name:      name,
				Namespace: "ml",
				UID:       types.UID("uid-" + name),
				Labels: map[string]string{
					workload.LabelEnabled:   "true",
					workload.LabelMigration: "custom-crd-worker-0",
				},
				Annotations: map[string]string{
					workload.AnnotationWorkloadKey:   "custom-crd-worker-0",
					workload.AnnotationMigrationName: "custom-crd-worker-0",
				},
			},
			Spec: corev1.PodSpec{
				Containers: []corev1.Container{{Name: "trainer"}},
				Affinity: &corev1.Affinity{
					NodeAffinity: &corev1.NodeAffinity{
						RequiredDuringSchedulingIgnoredDuringExecution: &corev1.NodeSelector{
							NodeSelectorTerms: []corev1.NodeSelectorTerm{{
								MatchExpressions: []corev1.NodeSelectorRequirement{hardNodeTerm},
							}},
						},
					},
				},
			},
			Status: corev1.PodStatus{
				Phase: corev1.PodPending,
				Conditions: []corev1.PodCondition{{
					Type:               corev1.PodScheduled,
					Status:             corev1.ConditionFalse,
					Reason:             corev1.PodReasonUnschedulable,
					LastTransitionTime: unschedSince,
				}},
			},
		}
		if withController {
			p.OwnerReferences = []metav1.OwnerReference{{
				APIVersion: "training.example.com/v1",
				Kind:       "CustomBatchRun",
				Name:       "run-1",
				UID:        "uid-custom-run-1",
				Controller: &isCtrl,
			}}
		}
		return p
	}

	// 1. Custom-CRD-owned KindPod stuck Pending on relaxable hostname anti-affinity MUST be recreated,
	// whereas an ownerless KindPod MUST NOT be deleted and MUST emit PendingPodNotRecreated.
	t.Run("anti_affinity_relaxation_recreates_custom_crd_kindpod_and_warns_ownerless", func(t *testing.T) {
		ownedPod := mkPendingKindPod("crd-aa-pod", true, corev1.NodeSelectorRequirement{
			Key:      "kubernetes.io/hostname",
			Operator: corev1.NodeSelectorOpNotIn,
			Values:   []string{"transient-failed-node-1"},
		})
		sm := &unstructured.Unstructured{
			Object: map[string]interface{}{
				"apiVersion": "hibernaut.gke.io/v1alpha1",
				"kind":       "Hibernaut",
				"metadata":   map[string]interface{}{"name": "custom-crd-worker-0", "namespace": "ml", "uid": "uid-sm-aa-1"},
				"spec":       map[string]interface{}{"workloadKind": workload.KindPod, "workloadName": "crd-aa-pod"},
				"status": map[string]interface{}{
					"phase":              "Migrating",
					"failedRestoreNodes": []interface{}{"transient-failed-node-1"},
				},
			},
		}
		dyn := dynamicfake.NewSimpleDynamicClientWithCustomListKinds(runtime.NewScheme(), map[schema.GroupVersionResource]string{
			hibernautGVR: "HibernautList",
		}, sm)
		k8s := k8sfake.NewSimpleClientset(ownedPod)
		ctrl := &Controller{
			clientset:              k8s,
			dynClient:              dyn,
			antiAffinityRelaxAfter: 30 * time.Second,
			nowFn:                  func() time.Time { return curNow },
			log:                    logr.Discard(),
		}
		dm := desiredMigration{Namespace: "ml", Name: "custom-crd-worker-0", WorkloadKind: workload.KindPod}
		updated := ctrl.checkPendingAntiAffinityRelaxation(ctx, sm, dm)
		relaxed, _, _ := unstructured.NestedBool(updated.Object, "status", "antiAffinityRelaxed")
		if !relaxed {
			t.Fatalf("expected status.antiAffinityRelaxed=true for custom-CRD KindPod")
		}
		if _, err := k8s.CoreV1().Pods("ml").Get(ctx, ownedPod.Name, metav1.GetOptions{}); !apierrors.IsNotFound(err) {
			t.Fatalf("expected custom-CRD-owned stuck Pending KindPod to be deleted for recreation, err=%v", err)
		}

		// Ownerless KindPod must NOT be deleted and must emit PendingPodNotRecreated.
		ownerlessPod := mkPendingKindPod("bare-aa-pod", false, corev1.NodeSelectorRequirement{
			Key:      "kubernetes.io/hostname",
			Operator: corev1.NodeSelectorOpNotIn,
			Values:   []string{"transient-failed-node-1"},
		})
		smBare := sm.DeepCopy()
		dynBare := dynamicfake.NewSimpleDynamicClientWithCustomListKinds(runtime.NewScheme(), map[schema.GroupVersionResource]string{
			hibernautGVR: "HibernautList",
		}, smBare)
		k8sBare := k8sfake.NewSimpleClientset(ownerlessPod)
		ctrlBare := &Controller{
			clientset:              k8sBare,
			dynClient:              dynBare,
			antiAffinityRelaxAfter: 30 * time.Second,
			nowFn:                  func() time.Time { return curNow },
			log:                    logr.Discard(),
		}
		ctrlBare.checkPendingAntiAffinityRelaxation(ctx, smBare, dm)
		if _, err := k8sBare.CoreV1().Pods("ml").Get(ctx, ownerlessPod.Name, metav1.GetOptions{}); err != nil {
			t.Fatalf("expected ownerless KindPod to remain intact, got err=%v", err)
		}
		evs, _ := k8sBare.CoreV1().Events("ml").List(ctx, metav1.ListOptions{})
		sawWarn := false
		for _, ev := range evs.Items {
			if ev.Reason == reasonPendingPodNotRecreated {
				sawWarn = true
			}
		}
		if !sawWarn {
			t.Fatalf("expected %s Warning Event on ownerless KindPod", reasonPendingPodNotRecreated)
		}
	})

	// 2. Custom-CRD-owned KindPod stuck Pending on incompatibleAccelerators MUST trigger fallback + recreation,
	// whereas an ownerless KindPod MUST NOT be deleted and MUST emit PendingPodNotRecreated.
	t.Run("incompatible_accelerator_fallback_recreates_custom_crd_kindpod", func(t *testing.T) {
		ownedAccelPod := mkPendingKindPod("crd-accel-pod", true, corev1.NodeSelectorRequirement{
			Key:      "cloud.google.com/gke-accelerator",
			Operator: corev1.NodeSelectorOpNotIn,
			Values:   []string{"nvidia-l4"},
		})
		ownedAccelPod.Annotations[annRestoreFrom] = "abcd-snap-acc-1"
		smAccel := &unstructured.Unstructured{
			Object: map[string]interface{}{
				"apiVersion": "hibernaut.gke.io/v1alpha1",
				"kind":       "Hibernaut",
				"metadata":   map[string]interface{}{"name": "custom-crd-worker-0", "namespace": "ml", "uid": "uid-sm-acc-1"},
				"spec": map[string]interface{}{
					"workloadKind":   workload.KindPod,
					"workloadName":   "crd-accel-pod",
					"fallbackPolicy": workload.FallbackColdRestart,
				},
				"status": map[string]interface{}{
					"phase":                    "Migrating",
					"lastSnapshotID":           "abcd-snap-acc-1",
					"incompatibleAccelerators": []interface{}{"nvidia-l4"},
				},
			},
		}
		dynAccel := dynamicfake.NewSimpleDynamicClientWithCustomListKinds(runtime.NewScheme(), map[schema.GroupVersionResource]string{
			hibernautGVR: "HibernautList",
		}, smAccel)
		k8sAccel := k8sfake.NewSimpleClientset(ownedAccelPod)
		ctrlAccel := &Controller{
			clientset:                       k8sAccel,
			dynClient:                       dynAccel,
			incompatibleAccelPendingTimeout: time.Minute,
			nowFn:                           func() time.Time { return curNow },
			log:                             logr.Discard(),
		}
		dm := desiredMigration{
			Namespace:      "ml",
			Name:           "custom-crd-worker-0",
			WorkloadKind:   workload.KindPod,
			FallbackPolicy: workload.FallbackColdRestart,
		}
		updated := ctrlAccel.checkPendingIncompatibleAcceleratorFallback(ctx, smAccel, dm)
		gotPhase, _, _ := unstructured.NestedString(updated.Object, "status", "phase")
		if gotPhase != "Migrating (ColdRestart)" {
			t.Fatalf("expected phase=\"Migrating (ColdRestart)\" for custom-CRD KindPod incompatible-accel fallback, got %q", gotPhase)
		}
		if _, err := k8sAccel.CoreV1().Pods("ml").Get(ctx, ownedAccelPod.Name, metav1.GetOptions{}); !apierrors.IsNotFound(err) {
			t.Fatalf("expected custom-CRD-owned stuck Pending KindPod to be deleted for ColdRestart recreation, err=%v", err)
		}

		bareAccelPod := mkPendingKindPod("bare-accel-pod", false, corev1.NodeSelectorRequirement{
			Key:      "cloud.google.com/gke-accelerator",
			Operator: corev1.NodeSelectorOpNotIn,
			Values:   []string{"nvidia-l4"},
		})
		bareAccelPod.Annotations[annRestoreFrom] = "abcd-snap-acc-1"
		smBareAcc := smAccel.DeepCopy()
		dynBareAcc := dynamicfake.NewSimpleDynamicClientWithCustomListKinds(runtime.NewScheme(), map[schema.GroupVersionResource]string{
			hibernautGVR: "HibernautList",
		}, smBareAcc)
		k8sBareAcc := k8sfake.NewSimpleClientset(bareAccelPod)
		ctrlBareAcc := &Controller{
			clientset:                       k8sBareAcc,
			dynClient:                       dynBareAcc,
			incompatibleAccelPendingTimeout: time.Minute,
			nowFn:                           func() time.Time { return curNow },
			log:                             logr.Discard(),
		}
		ctrlBareAcc.checkPendingIncompatibleAcceleratorFallback(ctx, smBareAcc, dm)
		if _, err := k8sBareAcc.CoreV1().Pods("ml").Get(ctx, bareAccelPod.Name, metav1.GetOptions{}); err != nil {
			t.Fatalf("expected ownerless KindPod on incompatibleAccelerators to remain intact, err=%v", err)
		}
	})
}

func TestKindPodCompletionSafetyKueueOwnerRefAndSecondBoundary(t *testing.T) {
	ctx := context.Background()
	curNow := time.Date(2026, 11, 27, 10, 10, 0, 0, time.UTC)
	isFalse := false

	allListKinds := map[schema.GroupVersionResource]string{
		hibernautGVR:              "HibernautList",
		jobSetGVR:                 "JobSetList",
		pyTorchJobGVR:             "PyTorchJobList",
		kueueWorkloadV1Beta2GVR:   "WorkloadList",
		kueueWorkloadV1Beta1GVR:   "WorkloadList",
		kueueLocalQueueV1Beta2GVR: "LocalQueueList",
		kueueLocalQueueV1Beta1GVR: "LocalQueueList",
	}

	kueueWLRef := metav1.OwnerReference{
		APIVersion: "kueue.x-k8s.io/v1beta2",
		Kind:       "Workload",
		Name:       "pod-r13-pg-4f2a1",
		UID:        "uid-kueue-wl-r13",
		Controller: &isFalse,
	}

	// 1. Uninjected Pods must never trigger completion GC, succeededPodForMigration, or tombstones.
	t.Run("uninjected_pod_never_triggers_completion_or_tombstone", func(t *testing.T) {
		uninjected := &corev1.Pod{
			ObjectMeta: metav1.ObjectMeta{
				Name:              "pg-uninjected-0",
				Namespace:         "ml",
				UID:               "uid-pg-uninjected",
				CreationTimestamp: metav1.NewTime(curNow.Add(-5 * time.Minute)),
				Labels: map[string]string{
					workload.LabelEnabled:                 "true",
					workload.LabelKueuePodGroupName:       "r13-pg",
					workload.LabelKueuePodGroupTotalCount: "1",
					workload.LabelReplicaIndex:            "0",
				},
				OwnerReferences: []metav1.OwnerReference{kueueWLRef},
			},
			Spec: corev1.PodSpec{Containers: []corev1.Container{{Name: "trainer"}}},
			Status: corev1.PodStatus{
				Phase: corev1.PodSucceeded,
				ContainerStatuses: []corev1.ContainerStatus{{
					Name:  "trainer",
					State: corev1.ContainerState{Terminated: &corev1.ContainerStateTerminated{ExitCode: 0, FinishedAt: metav1.NewTime(curNow.Add(-time.Minute))}},
				}},
			},
		}
		target, ok := workload.ResolvePodTarget(uninjected)
		if !ok {
			t.Fatalf("ResolvePodTarget failed")
		}
		sm := &unstructured.Unstructured{
			Object: map[string]interface{}{
				"apiVersion": "hibernaut.gke.io/v1alpha1",
				"kind":       "Hibernaut",
				"metadata":   map[string]interface{}{"name": target.HibernautName, "namespace": "ml", "uid": "uid-sm-uninj"},
				"spec":       map[string]interface{}{"workloadKind": workload.KindPod, "workloadName": "pg-active", "logicalKey": target.LogicalKey},
				"status":     map[string]interface{}{"phase": "Suspended", "kueueEvicted": true, "lastSnapshotID": "abcd-snap-keep"},
			},
		}
		sm.SetCreationTimestamp(metav1.NewTime(curNow.Add(-10 * time.Minute)))
		dyn := dynamicfake.NewSimpleDynamicClientWithCustomListKinds(runtime.NewScheme(), allListKinds, sm)
		ctrl := &Controller{
			clientset: k8sfake.NewSimpleClientset(uninjected),
			dynClient: dyn,
			nowFn:     func() time.Time { return curNow },
			log:       logr.Discard(),
		}
		desired, complete, err := ctrl.collectDesiredMigrations(ctx)
		if err != nil || !complete {
			t.Fatalf("collectDesiredMigrations: complete=%v err=%v", complete, err)
		}
		if _, found := desired["ml/"+target.HibernautName]; found {
			t.Fatalf("uninjected Pod must not produce a Completed desired entry")
		}
		if got := ctrl.succeededPodForMigration(ctx, sm, workload.KindPod, "pg-active", ""); got != "" {
			t.Fatalf("uninjected Pod must not match succeededPodForMigration, got %q", got)
		}
		ctrl.recordParentTombstone(workload.KindPod, uninjected)
		if ctrl.completedKindPodRemembered("ml", target.HibernautName, "", sm.GetCreationTimestamp().Time) {
			t.Fatalf("uninjected Pod must not record completion tombstone")
		}
	})

	// 2. Non-controller Kueue Workload OwnerReferences on PodGroup Pods must be ignored by kindPodEffectiveOwnerUID
	// across live & succeeded reconcile loops, and must never trigger disownAndDeletePod on controllerless KindPod Pods.
	t.Run("podgroup_non_controller_kueue_ownerref_consistency_and_no_disown", func(t *testing.T) {
		pgLive := &corev1.Pod{
			ObjectMeta: metav1.ObjectMeta{
				Name:              "pg-worker-0",
				Namespace:         "ml",
				UID:               "uid-pg-worker-0",
				CreationTimestamp: metav1.NewTime(curNow.Add(-10 * time.Minute)),
				Labels: map[string]string{
					workload.LabelEnabled:                 "true",
					workload.LabelKueuePodGroupName:       "r13-pg",
					workload.LabelKueuePodGroupTotalCount: "1",
					workload.LabelReplicaIndex:            "0",
				},
				Annotations:     map[string]string{"hibernaut.gke.io/injected": "true"},
				OwnerReferences: []metav1.OwnerReference{kueueWLRef},
			},
			Spec: corev1.PodSpec{
				NodeName: "dead-gpu-node",
				Containers: []corev1.Container{{
					Name:      "trainer",
					Resources: corev1.ResourceRequirements{Limits: corev1.ResourceList{"nvidia.com/gpu": resource.MustParse("1")}},
				}},
			},
			Status: corev1.PodStatus{Phase: corev1.PodRunning},
		}
		if gotUID := kindPodEffectiveOwnerUID(pgLive); gotUID != "" {
			t.Fatalf("kindPodEffectiveOwnerUID on PodGroup Pod with non-controller Kueue Workload OwnerRef = %q, want empty", gotUID)
		}
		customNonCtrlPod := pgLive.DeepCopy()
		customNonCtrlPod.OwnerReferences = []metav1.OwnerReference{
			kueueWLRef,
			{APIVersion: "custom.example.io/v1", Kind: "TrainerGroup", Name: "tg-1", UID: "uid-tg-1", Controller: &isFalse},
		}
		if gotUID := kindPodEffectiveOwnerUID(customNonCtrlPod); gotUID != "uid-tg-1" {
			t.Fatalf("kindPodEffectiveOwnerUID with Kueue + custom OwnerRef = %q, want uid-tg-1", gotUID)
		}

		target, _ := workload.ResolvePodTarget(pgLive)
		deadNode := &corev1.Node{
			ObjectMeta: metav1.ObjectMeta{Name: "dead-gpu-node"},
			Status: corev1.NodeStatus{
				Conditions: []corev1.NodeCondition{{
					Type:               corev1.NodeReady,
					Status:             corev1.ConditionUnknown,
					LastTransitionTime: metav1.NewTime(curNow.Add(-5 * time.Minute)),
				}},
			},
		}
		srv, objs, _ := newMockStorageServerForControllerTests(t)
		defer srv.Close()
		gcsCli := newTestGCSClientForController(t, srv.URL, "r13-bkt")
		idxBytes, _ := json.Marshal(gcsstore.SnapshotIndex{
			ContentUID:    "abcd-snap-pg-1",
			ContainerName: "trainer",
			Namespace:     "ml",
			ChunkSize:     64 * 1024,
			TotalBytes:    16,
			TotalChunks:   2,
			CreatedAt:     curNow.Add(-5 * time.Minute),
			Files: []gcsstore.FileEntry{
				{RelPath: "manifest.yaml", Size: 8},
				{RelPath: "pstree.img", Size: 8},
			},
		})
		objs.Store(gcsCli.WithNamespace("ml").SnapshotIndexObjectName("abcd-snap-pg-1", "trainer"), idxBytes)

		dyn := dynamicfake.NewSimpleDynamicClientWithCustomListKinds(runtime.NewScheme(), allListKinds)
		k8s := k8sfake.NewSimpleClientset(pgLive, deadNode)
		ctrl := &Controller{
			clientset: k8s,
			dynClient: dyn,
			gcsClient: gcsCli,
			nowFn:     func() time.Time { return curNow },
			log:       logr.Discard(),
		}
		ctrl.reconcileWorkloads(ctx)
		smLive, err := dyn.Resource(hibernautGVR).Namespace("ml").Get(ctx, target.HibernautName, metav1.GetOptions{})
		if err != nil {
			t.Fatalf("get Hibernaut: %v", err)
		}
		if gotOwnerAnn := smLive.GetAnnotations()[annOwnerUID]; gotOwnerAnn != "" {
			t.Fatalf("PodGroup Pod with Kueue non-controller OwnerRef must not stamp annOwnerUID, got %q", gotOwnerAnn)
		}

		// Verify reconcileInterruptedOrSupersededSnapshots (Migrating source-pod cleanup) and reconcileDeadNodePods
		// do NOT disown or delete pgLive despite len(pgLive.OwnerReferences) > 0 (Kueue Workload OwnerRef)!
		_ = unstructured.SetNestedField(smLive.Object, "Migrating", "status", "phase")
		_ = unstructured.SetNestedField(smLive.Object, pgLive.Name, "status", "activePod")
		_ = unstructured.SetNestedField(smLive.Object, "abcd-snap-pg-1", "status", "lastSnapshotID")
		smLive, _ = dyn.Resource(hibernautGVR).Namespace("ml").UpdateStatus(ctx, smLive, metav1.UpdateOptions{})
		ctrl.lastManagedPods = []corev1.Pod{*pgLive}
		dmLive := desiredMigration{Namespace: "ml", Name: target.HibernautName, WorkloadKind: workload.KindPod, WorkloadName: pgLive.Name}
		ctrl.reconcileInterruptedOrSupersededSnapshots(ctx, smLive, dmLive)
		ctrl.reconcileDeadNodePods(ctx, map[string]desiredMigration{"ml/" + target.HibernautName: dmLive})

		stillLivePod, gErr := k8s.CoreV1().Pods("ml").Get(ctx, pgLive.Name, metav1.GetOptions{})
		if gErr != nil {
			t.Fatalf("PodGroup Pod was erroneously deleted by controller disown path: %v", gErr)
		}
		if len(stillLivePod.OwnerReferences) != 1 || stillLivePod.OwnerReferences[0].UID != kueueWLRef.UID {
			t.Fatalf("Kueue non-controller Workload OwnerReference was stripped: %+v", stillLivePod.OwnerReferences)
		}

		// Transition pgLive to PodSucceeded -> must complete cleanly with zero annOwnerUID mismatch.
		stillLivePod.Status.Phase = corev1.PodSucceeded
		stillLivePod.Status.ContainerStatuses = []corev1.ContainerStatus{{
			Name:  "trainer",
			State: corev1.ContainerState{Terminated: &corev1.ContainerStateTerminated{ExitCode: 0, FinishedAt: metav1.NewTime(curNow.Add(5 * time.Second))}},
		}}
		_, _ = k8s.CoreV1().Pods("ml").UpdateStatus(ctx, stillLivePod, metav1.UpdateOptions{})
		_ = unstructured.SetNestedField(smLive.Object, "Resumed", "status", "phase")
		_, _ = dyn.Resource(hibernautGVR).Namespace("ml").UpdateStatus(ctx, smLive, metav1.UpdateOptions{})
		desiredDone, _, _ := ctrl.collectDesiredMigrations(ctx)
		if !desiredDone["ml/"+target.HibernautName].Completed {
			t.Fatalf("expected PodSucceeded PodGroup Pod with Kueue Workload OwnerRef to emit Completed: true")
		}
	})

	// 3. Prior Succeeded Pods left in the namespace must NEVER complete a newer checkpoint or unfinished Kueue Workload.
	t.Run("prior_succeeded_pod_guards_activePod_newer_checkpoint_and_unfinished_kueue_workload", func(t *testing.T) {
		priorPod := &corev1.Pod{
			ObjectMeta: metav1.ObjectMeta{
				Name:              "pg-worker-0-run1",
				Namespace:         "ml",
				UID:               "uid-pg-run1",
				CreationTimestamp: metav1.NewTime(curNow.Add(-8 * time.Minute)),
				Labels: map[string]string{
					workload.LabelEnabled:                 "true",
					workload.LabelKueuePodGroupName:       "guard-pg",
					workload.LabelKueuePodGroupTotalCount: "1",
					workload.LabelReplicaIndex:            "0",
				},
				Annotations:     map[string]string{"hibernaut.gke.io/injected": "true"},
				OwnerReferences: []metav1.OwnerReference{kueueWLRef},
			},
			Spec: corev1.PodSpec{Containers: []corev1.Container{{Name: "trainer"}}},
			Status: corev1.PodStatus{
				Phase: corev1.PodSucceeded,
				ContainerStatuses: []corev1.ContainerStatus{{
					Name:  "trainer",
					State: corev1.ContainerState{Terminated: &corev1.ContainerStateTerminated{ExitCode: 0, FinishedAt: metav1.NewTime(curNow.Add(-5 * time.Minute))}},
				}},
			},
		}
		target, _ := workload.ResolvePodTarget(priorPod)
		mkSM := func(status map[string]interface{}) *unstructured.Unstructured {
			u := &unstructured.Unstructured{
				Object: map[string]interface{}{
					"apiVersion": "hibernaut.gke.io/v1alpha1",
					"kind":       "Hibernaut",
					"metadata": map[string]interface{}{
						"name":      target.HibernautName,
						"namespace": "ml",
						"uid":       "uid-sm-guard",
						"labels":    map[string]interface{}{workload.LabelKueuePodGroupName: "guard-pg"},
					},
					"spec":   map[string]interface{}{"workloadKind": workload.KindPod, "workloadName": "pg-worker-0-run2", "logicalKey": target.LogicalKey},
					"status": status,
				},
			}
			u.SetCreationTimestamp(metav1.NewTime(curNow.Add(-10 * time.Minute)))
			return u
		}

		// (a) activePod != priorPod.Name
		smActiveMismatch := mkSM(map[string]interface{}{
			"phase":          "Suspended",
			"activePod":      "pg-worker-0-run2",
			"lastSnapshotID": "abcd-snap-r2",
		})
		dynA := dynamicfake.NewSimpleDynamicClientWithCustomListKinds(runtime.NewScheme(), allListKinds, smActiveMismatch)
		ctrlA := &Controller{clientset: k8sfake.NewSimpleClientset(priorPod), dynClient: dynA, nowFn: func() time.Time { return curNow }, log: logr.Discard()}
		desA, _, _ := ctrlA.collectDesiredMigrations(ctx)
		if _, found := desA["ml/"+target.HibernautName]; found {
			t.Fatalf("(a) prior Succeeded Pod must not complete existingSM when status.activePod != p.Name")
		}
		if got := ctrlA.succeededPodForMigration(ctx, smActiveMismatch, workload.KindPod, "pg-worker-0-run2", ""); got != "" {
			t.Fatalf("(a) succeededPodForMigration matched mismatched activePod: %q", got)
		}

		// (b) Newer lastSnapshotCreatedAt / lastTransitionTime on Suspended/Migrating CR with empty activePod
		smNewerSnap := mkSM(map[string]interface{}{
			"phase":                 "Suspended",
			"kueueEvicted":          true,
			"lastSnapshotID":        "abcd-snap-r2-new",
			"lastSnapshotCreatedAt": curNow.Add(-1 * time.Minute).Format(time.RFC3339),
			"lastTransitionTime":    curNow.Add(-1 * time.Minute).Format(time.RFC3339),
		})
		dynB := dynamicfake.NewSimpleDynamicClientWithCustomListKinds(runtime.NewScheme(), allListKinds, smNewerSnap)
		ctrlB := &Controller{clientset: k8sfake.NewSimpleClientset(priorPod), dynClient: dynB, nowFn: func() time.Time { return curNow }, log: logr.Discard()}
		desB, _, _ := ctrlB.collectDesiredMigrations(ctx)
		if _, found := desB["ml/"+target.HibernautName]; found {
			t.Fatalf("(b) prior Succeeded Pod finished before lastSnapshotCreatedAt must not complete existingSM")
		}
		if got := ctrlB.succeededPodForMigration(ctx, smNewerSnap, workload.KindPod, "pg-worker-0-run2", ""); got != "" {
			t.Fatalf("(b) succeededPodForMigration matched Pod older than lastSnapshotCreatedAt: %q", got)
		}

		// (c) Unfinished Kueue Workload exists for existingSM
		smWithUnfinishedWL := mkSM(map[string]interface{}{
			"phase":                 "Resumed",
			"activePod":             priorPod.Name,
			"lastSnapshotID":        "abcd-snap-r1",
			"lastSnapshotCreatedAt": curNow.Add(-9 * time.Minute).Format(time.RFC3339),
		})
		unfinishedWL := &unstructured.Unstructured{
			Object: map[string]interface{}{
				"apiVersion": "kueue.x-k8s.io/v1beta2",
				"kind":       "Workload",
				"metadata": map[string]interface{}{
					"name":      "pod-guard-pg-12345",
					"namespace": "ml",
					"labels":    map[string]interface{}{"kueue.x-k8s.io/job-uid": "unknown"},
				},
				"status": map[string]interface{}{"conditions": []interface{}{}},
			},
		}
		dynC := dynamicfake.NewSimpleDynamicClientWithCustomListKinds(runtime.NewScheme(), allListKinds, smWithUnfinishedWL, unfinishedWL)
		ctrlC := &Controller{clientset: k8sfake.NewSimpleClientset(priorPod), dynClient: dynC, nowFn: func() time.Time { return curNow }, log: logr.Discard()}
		desC, _, _ := ctrlC.collectDesiredMigrations(ctx)
		if _, found := desC["ml/"+target.HibernautName]; found {
			t.Fatalf("(c) Succeeded Pod must not complete existingSM while Kueue Workload is still unfinished")
		}
		if got := ctrlC.succeededPodForMigration(ctx, smWithUnfinishedWL, workload.KindPod, priorPod.Name, ""); got != "" {
			t.Fatalf("(c) succeededPodForMigration matched while Kueue Workload is unfinished: %q", got)
		}
	})

	// 4. Second-boundary CR creation (10:00:01Z vs 10:00:00Z), UpdateFunc resync guard, and post-Completed reset.
	t.Run("second_boundary_cr_creation_and_post_completed_reset", func(t *testing.T) {
		podT0 := time.Date(2026, 11, 27, 10, 0, 0, 0, time.UTC)
		crT1 := time.Date(2026, 11, 27, 10, 0, 1, 0, time.UTC)
		secPod := &corev1.Pod{
			ObjectMeta: metav1.ObjectMeta{
				Name:              "sec-pod-1",
				Namespace:         "ml",
				UID:               "uid-sec-pod-1",
				CreationTimestamp: metav1.NewTime(podT0),
				Labels:            map[string]string{workload.LabelEnabled: "true"},
				Annotations: map[string]string{
					workload.AnnotationWorkloadKey: "sec-key",
					"hibernaut.gke.io/injected":    "true",
				},
			},
			Spec: corev1.PodSpec{Containers: []corev1.Container{{
				Name:      "trainer",
				Image:     "pytorch:v1",
				Resources: corev1.ResourceRequirements{Limits: corev1.ResourceList{"nvidia.com/gpu": resource.MustParse("1")}},
			}}},
			Status: corev1.PodStatus{
				Phase: corev1.PodSucceeded,
				ContainerStatuses: []corev1.ContainerStatus{{
					Name:  "trainer",
					State: corev1.ContainerState{Terminated: &corev1.ContainerStateTerminated{ExitCode: 0, FinishedAt: metav1.NewTime(curNow.Add(-10 * time.Second))}},
				}},
			},
		}
		target, _ := workload.ResolvePodTarget(secPod)
		secSM := &unstructured.Unstructured{
			Object: map[string]interface{}{
				"apiVersion": "hibernaut.gke.io/v1alpha1",
				"kind":       "Hibernaut",
				"metadata":   map[string]interface{}{"name": target.HibernautName, "namespace": "ml", "uid": "uid-sm-sec", "finalizers": []interface{}{gcFinalizer}},
				"spec": map[string]interface{}{
					"workloadKind":        workload.KindPod,
					"workloadName":        secPod.Name,
					"logicalKey":          target.LogicalKey,
					"explicitWorkloadKey": true,
					"specFingerprint":     workload.ComputePodSpecFingerprint(workload.KindPod, &secPod.Spec),
				},
				"status": map[string]interface{}{
					"phase":        "Resumed",
					"activePodUID": string(secPod.UID),
				},
			},
		}
		secSM.SetCreationTimestamp(metav1.NewTime(crT1))

		dyn := dynamicfake.NewSimpleDynamicClientWithCustomListKinds(runtime.NewScheme(), allListKinds, secSM)
		ctrl := &Controller{
			clientset: k8sfake.NewSimpleClientset(secPod),
			dynClient: dyn,
			nowFn:     func() time.Time { return curNow },
			log:       logr.Discard(),
		}
		if got := ctrl.succeededPodForMigration(ctx, secSM, workload.KindPod, secPod.Name, ""); got != secPod.Name {
			t.Fatalf("second-boundary CR (10:00:01Z vs 10:00:00Z with matching activePodUID) rejected by succeededPodForMigration: got %q", got)
		}
		desSec, _, _ := ctrl.collectDesiredMigrations(ctx)
		if !desSec["ml/"+target.HibernautName].Completed {
			t.Fatalf("second-boundary CR rejected by collectDesiredMigrations")
		}
		ctrl.recordParentTombstone(workload.KindPod, secPod)
		if !ctrl.completedKindPodRemembered("ml", target.HibernautName, "", crT1) {
			t.Fatalf("rememberKindPodCompletion failed to clamp podCreated >= crCreated (10:00:01Z)")
		}

		// Transition secSM to Completed and admit a new KindPod run (sec-pod-2 with updated image pytorch:v2) via mutatePod:
		// must reset Completed status cleanly instead of bypassing on specFingerprint mismatch or leaving phase=Completed!
		ctrl.reconcileWorkloads(ctx)
		newRunPod := &corev1.Pod{
			ObjectMeta: metav1.ObjectMeta{
				Name:        "sec-pod-2",
				Namespace:   "ml",
				Labels:      map[string]string{workload.LabelEnabled: "true"},
				Annotations: map[string]string{workload.AnnotationWorkloadKey: "sec-key"},
			},
			Spec: corev1.PodSpec{
				Containers: []corev1.Container{{
					Name:      "trainer",
					Image:     "pytorch:v2",
					Command:   []string{"python", "train.py"},
					Resources: corev1.ResourceRequirements{Limits: corev1.ResourceList{"nvidia.com/gpu": resource.MustParse("1")}},
				}},
			},
		}
		rawPod, _ := json.Marshal(newRunPod)
		admResp := ctrl.mutatePod(ctx, &admissionv1.AdmissionRequest{
			UID:       "req-sec-pod-2",
			Namespace: "ml",
			Operation: admissionv1.Create,
			Object:    runtime.RawExtension{Raw: rawPod},
		})
		if !admResp.Allowed || len(admResp.Patch) == 0 || strings.Contains(string(admResp.Patch), workload.AnnotationBypassed) {
			t.Fatalf("expected post-Completed KindPod run to reset CR and inject cleanly, got allowed=%v patch=%s", admResp.Allowed, string(admResp.Patch))
		}
		refreshedSM, err := dyn.Resource(hibernautGVR).Namespace("ml").Get(ctx, target.HibernautName, metav1.GetOptions{})
		if err != nil {
			t.Fatalf("get refreshed Hibernaut after post-Completed admission: %v", err)
		}
		refPhase, _, _ := unstructured.NestedString(refreshedSM.Object, "status", "phase")
		if refPhase != "Pending" {
			t.Fatalf("expected refreshed Hibernaut phase=Pending after post-Completed run, got %q", refPhase)
		}
	})
}

func TestControllerSyncedListerKindPodLookupAndStandbyParity(t *testing.T) {
	ctx := context.Background()
	curNow := time.Date(2026, 11, 27, 12, 0, 0, 0, time.UTC)

	// 1. hibernautRecordsKindPod returns authoritatively from synced lister without calling dynClient.Get on NotFound.
	smInAPIServerOnly := &unstructured.Unstructured{
		Object: map[string]interface{}{
			"apiVersion": "hibernaut.gke.io/v1alpha1",
			"kind":       "Hibernaut",
			"metadata":   map[string]interface{}{"name": "missing-in-lister", "namespace": "ml"},
			"spec":       map[string]interface{}{"workloadKind": workload.KindPod},
		},
	}
	var dynGetCalls atomic.Int32
	dyn := dynamicfake.NewSimpleDynamicClientWithCustomListKinds(runtime.NewScheme(), map[schema.GroupVersionResource]string{
		hibernautGVR:              "HibernautList",
		jobSetGVR:                 "JobSetList",
		pyTorchJobGVR:             "PyTorchJobList",
		kueueWorkloadV1Beta2GVR:   "WorkloadList",
		kueueWorkloadV1Beta1GVR:   "WorkloadList",
		kueueLocalQueueV1Beta2GVR: "LocalQueueList",
		kueueLocalQueueV1Beta1GVR: "LocalQueueList",
	}, smInAPIServerOnly)
	dyn.PrependReactor("get", "hibernauts", func(action k8stesting.Action) (bool, runtime.Object, error) {
		dynGetCalls.Add(1)
		return false, nil, nil
	})
	hibIndexer := cache.NewIndexer(cache.MetaNamespaceKeyFunc, cache.Indexers{cache.NamespaceIndex: cache.MetaNamespaceIndexFunc})
	syncedTrue := func() bool { return true }
	ctrl := &Controller{
		dynClient:               dyn,
		hibernautLister:         cache.NewGenericLister(hibIndexer, hibernautGVR.GroupResource()),
		hibernautInformerSynced: syncedTrue,
		nowFn:                   func() time.Time { return curNow },
		log:                     logr.Discard(),
	}
	ctrl.informersSynced.Store(true)
	if ctrl.hibernautRecordsKindPod("ml", "missing-in-lister") || dynGetCalls.Load() != 0 {
		t.Fatalf("expected authoritative synced leader lister NotFound with 0 dynClient.Get calls, got calls=%d", dynGetCalls.Load())
	}
	ctrlStandby := &Controller{
		dynClient:                      dyn,
		standbyHibernautLister:         cache.NewGenericLister(hibIndexer, hibernautGVR.GroupResource()),
		standbyHibernautInformerSynced: syncedTrue,
		nowFn:                          func() time.Time { return curNow },
		log:                            logr.Discard(),
	}
	if ctrlStandby.hibernautRecordsKindPod("ml", "missing-in-lister") || dynGetCalls.Load() != 0 {
		t.Fatalf("expected authoritative synced standby lister NotFound with 0 dynClient.Get calls, got calls=%d", dynGetCalls.Load())
	}
	ctrlUnsynced := &Controller{dynClient: dyn, log: logr.Discard()}
	if !ctrlUnsynced.hibernautRecordsKindPod("ml", "missing-in-lister") || dynGetCalls.Load() == 0 {
		t.Fatalf("expected fallback dynClient.Get when listers are unsynced, calls=%d", dynGetCalls.Load())
	}

	// 2. isNodeDeletedOrConfirmedPreempted detects cloud.google.com/gke-spot-termination taint.
	spotTaintedNode := &corev1.Node{
		ObjectMeta: metav1.ObjectMeta{Name: "spot-term-node"},
		Spec: corev1.NodeSpec{
			Taints: []corev1.Taint{{Key: "cloud.google.com/gke-spot-termination", Effect: corev1.TaintEffectNoSchedule}},
		},
	}
	ctrlNode := &Controller{clientset: k8sfake.NewSimpleClientset(spotTaintedNode), log: logr.Discard()}
	if !ctrlNode.isNodeDeletedOrConfirmedPreempted(ctx, "spot-term-node") {
		t.Fatalf("expected isNodeDeletedOrConfirmedPreempted=true for cloud.google.com/gke-spot-termination taint")
	}

	// 3. expireStaleSnapshotsIfNeeded: clears kueueEvicted on targeted-prevSnap ColdRestart AND preserves
	// coldRestartCount/preemptionCount within orphanGracePeriod when pod == nil without resetting the 24h clock!
	origEvictTS := curNow.Add(-90 * time.Minute).Format(time.RFC3339)
	smTargetedPrev := &unstructured.Unstructured{
		Object: map[string]interface{}{
			"apiVersion": "hibernaut.gke.io/v1alpha1",
			"kind":       "Hibernaut",
			"metadata": map[string]interface{}{
				"name":        "kp-exp-retain",
				"namespace":   "ml",
				"annotations": map[string]interface{}{workload.AnnotationMaxSnapshotAge: "1h"},
			},
			"spec": map[string]interface{}{"workloadKind": workload.KindPod, "fallbackPolicy": workload.FallbackColdRestart},
			"status": map[string]interface{}{
				"phase":                     "Suspended",
				"kueueEvicted":              true,
				"preemptionCount":           int64(2),
				"coldRestartCount":          int64(1),
				"lastSnapshotID":            "abcd-snap-fresh",
				"lastSnapshotCreatedAt":     curNow.Add(-10 * time.Minute).Format(time.RFC3339),
				"previousSnapshotID":        "abcd-snap-stale-prev",
				"previousSnapshotCreatedAt": curNow.Add(-2 * time.Hour).Format(time.RFC3339),
				"restoreTargetSnapshotID":   "abcd-snap-stale-prev",
				"lastTransitionTime":        origEvictTS,
			},
		},
	}
	dynExp := dynamicfake.NewSimpleDynamicClientWithCustomListKinds(runtime.NewScheme(), map[schema.GroupVersionResource]string{
		hibernautGVR:              "HibernautList",
		kueueWorkloadV1Beta2GVR:   "WorkloadList",
		kueueWorkloadV1Beta1GVR:   "WorkloadList",
		kueueLocalQueueV1Beta2GVR: "LocalQueueList",
		kueueLocalQueueV1Beta1GVR: "LocalQueueList",
	}, smTargetedPrev)
	ctrlExp := &Controller{
		dynClient:             dynExp,
		suspendedPodRetention: 24 * time.Hour,
		nowFn:                 func() time.Time { return curNow },
		log:                   logr.Discard(),
	}
	updatedPrev, expired, _, _ := ctrlExp.expireStaleSnapshotsIfNeeded(ctx, smTargetedPrev, "ml", nil, nil, false)
	if !expired || updatedPrev == nil {
		t.Fatalf("expected targeted stale prevSnap to expire")
	}
	gotKE, _, _ := unstructured.NestedBool(updatedPrev.Object, "status", "kueueEvicted")
	gotPhase, _, _ := unstructured.NestedString(updatedPrev.Object, "status", "phase")
	gotLTT, _, _ := unstructured.NestedString(updatedPrev.Object, "status", "lastTransitionTime")
	if gotKE || gotPhase != "Migrating (ColdRestart)" || gotLTT != origEvictTS {
		t.Fatalf("targeted prevSnap ColdRestart (pod==nil): kueueEvicted=%v phase=%q ltt=%q (want false, Migrating (ColdRestart), %q)",
			gotKE, gotPhase, gotLTT, origEvictTS)
	}

	// All-snapshots-expired with pod == nil and 24h orphan grace: retained within remaining 24h window from origEvictTS,
	// and expires at origEvictTS + 24h without an extra 24h clock reset!
	smAllExp := &unstructured.Unstructured{
		Object: map[string]interface{}{
			"apiVersion": "hibernaut.gke.io/v1alpha1",
			"kind":       "Hibernaut",
			"metadata": map[string]interface{}{
				"name":      "kp-all-exp",
				"namespace": "ml",
				"annotations": map[string]interface{}{
					workload.AnnotationMaxSnapshotAge:    "1h",
					workload.AnnotationOrphanGracePeriod: "24h",
				},
			},
			"spec": map[string]interface{}{"workloadKind": workload.KindPod, "fallbackPolicy": workload.FallbackColdRestart},
			"status": map[string]interface{}{
				"phase":                 "Suspended",
				"kueueEvicted":          true,
				"preemptionCount":       int64(3),
				"coldRestartCount":      int64(1),
				"lastSnapshotID":        "abcd-snap-stale-only",
				"lastSnapshotCreatedAt": curNow.Add(-2 * time.Hour).Format(time.RFC3339),
				"lastTransitionTime":    origEvictTS,
			},
		},
	}
	_, _ = dynExp.Resource(hibernautGVR).Namespace("ml").Create(ctx, smAllExp, metav1.CreateOptions{})
	updatedAll, allExpired, _, _ := ctrlExp.expireStaleSnapshotsIfNeeded(ctx, smAllExp, "ml", nil, nil, false)
	if !allExpired || updatedAll == nil {
		t.Fatalf("expected all snapshots to expire")
	}
	if !ctrlExp.shouldRetainSuspendedKindPod(ctx, updatedAll, curNow.Add(2*time.Hour)) {
		t.Fatalf("expected KindPod CR retained within 24h orphanGracePeriod after maxSnapshotAge ColdRestart")
	}
	if ctrlExp.shouldRetainSuspendedKindPod(ctx, updatedAll, curNow.Add(23*time.Hour)) {
		t.Fatalf("expected KindPod CR NOT retained past original lastTransitionTime + 24h (no extra 24h clock reset)")
	}

	// Also verify implicit orphanGracePeriod (no AnnotationOrphanGracePeriod, clamped to maxSnapshotAge=1h):
	// when snapshot was taken at -70m and Pod was evicted at -20m, ColdRestart expiry at T=0 preserves the CR
	// for the remaining 40m of the 1h grace window without resetting lastTransitionTime!
	smImplicitExp := &unstructured.Unstructured{
		Object: map[string]interface{}{
			"apiVersion": "hibernaut.gke.io/v1alpha1",
			"kind":       "Hibernaut",
			"metadata": map[string]interface{}{
				"name":        "kp-implicit-exp",
				"namespace":   "ml",
				"annotations": map[string]interface{}{workload.AnnotationMaxSnapshotAge: "1h"},
			},
			"spec": map[string]interface{}{"workloadKind": workload.KindPod, "fallbackPolicy": workload.FallbackColdRestart},
			"status": map[string]interface{}{
				"phase":                 "Suspended",
				"kueueEvicted":          true,
				"preemptionCount":       int64(2),
				"lastSnapshotID":        "abcd-snap-implicit",
				"lastSnapshotCreatedAt": curNow.Add(-70 * time.Minute).Format(time.RFC3339),
				"lastTransitionTime":    curNow.Add(-20 * time.Minute).Format(time.RFC3339),
			},
		},
	}
	_, _ = dynExp.Resource(hibernautGVR).Namespace("ml").Create(ctx, smImplicitExp, metav1.CreateOptions{})
	updatedImp, impExpired, _, _ := ctrlExp.expireStaleSnapshotsIfNeeded(ctx, smImplicitExp, "ml", nil, nil, false)
	if !impExpired || updatedImp == nil {
		t.Fatalf("expected implicit-grace stale snapshot to expire")
	}
	if !ctrlExp.shouldRetainSuspendedKindPod(ctx, updatedImp, curNow.Add(15*time.Minute)) {
		t.Fatalf("expected KindPod CR retained within remaining 1h implicit grace window (-20m + 15m = 35m < 1h)")
	}
	if ctrlExp.shouldRetainSuspendedKindPod(ctx, updatedImp, curNow.Add(45*time.Minute)) {
		t.Fatalf("expected KindPod CR NOT retained past original eviction + 1h (-20m + 45m = 65m > 1h)")
	}
}

func TestKindPodActivePodUIDPostCompletedReuseAndExternalFinalizers(t *testing.T) {
	ctx := context.Background()
	curNow := time.Date(2026, 11, 27, 14, 0, 0, 0, time.UTC)

	allListKinds := map[schema.GroupVersionResource]string{
		hibernautGVR:              "HibernautList",
		jobSetGVR:                 "JobSetList",
		pyTorchJobGVR:             "PyTorchJobList",
		kueueWorkloadV1Beta2GVR:   "WorkloadList",
		kueueWorkloadV1Beta1GVR:   "WorkloadList",
		kueueLocalQueueV1Beta2GVR: "LocalQueueList",
		kueueLocalQueueV1Beta1GVR: "LocalQueueList",
	}

	// 2A: status.activePodUID populated on creation, updated across transitions, and strict binding check.
	t.Run("2A_activePodUID_lifecycle_and_binding_guards", func(t *testing.T) {
		pod1 := &corev1.Pod{
			ObjectMeta: metav1.ObjectMeta{
				Name:              "kp-uid-pod-1",
				Namespace:         "ml",
				UID:               "uid-kp-1",
				CreationTimestamp: metav1.NewTime(curNow.Add(-2 * time.Minute)),
				Labels:            map[string]string{workload.LabelEnabled: "true"},
				Annotations: map[string]string{
					workload.AnnotationWorkloadKey: "kp-uid-key",
					"hibernaut.gke.io/injected":    "true",
				},
			},
			Spec: corev1.PodSpec{NodeName: "node-1", Containers: []corev1.Container{{
				Name:      "trainer",
				Image:     "pytorch:v1",
				Resources: corev1.ResourceRequirements{Limits: corev1.ResourceList{"nvidia.com/gpu": resource.MustParse("1")}},
			}}},
			Status: corev1.PodStatus{Phase: corev1.PodRunning},
		}
		target, _ := workload.ResolvePodTarget(pod1)
		dyn := dynamicfake.NewSimpleDynamicClientWithCustomListKinds(runtime.NewScheme(), allListKinds)
		k8s := k8sfake.NewSimpleClientset(pod1)
		ctrl := &Controller{
			clientset: k8s,
			dynClient: dyn,
			nowFn:     func() time.Time { return curNow },
			log:       logr.Discard(),
		}

		// Creation populates BOTH status.activePod and status.activePodUID.
		ctrl.reconcileWorkloads(ctx)
		sm, err := dyn.Resource(hibernautGVR).Namespace("ml").Get(ctx, target.HibernautName, metav1.GetOptions{})
		if err != nil {
			t.Fatalf("get KindPod CR: %v", err)
		}
		gotActive, _, _ := unstructured.NestedString(sm.Object, "status", "activePod")
		gotUID, _, _ := unstructured.NestedString(sm.Object, "status", "activePodUID")
		if gotActive != pod1.Name || gotUID != string(pod1.UID) {
			t.Fatalf("expected activePod=%q activePodUID=%q on creation, got %q / %q", pod1.Name, pod1.UID, gotActive, gotUID)
		}

		// kindPodMatchesActiveSMBinding MUST NOT fall through to p.Name == activePod when UID mismatches!
		staleSameNamePod := pod1.DeepCopy()
		staleSameNamePod.UID = "uid-old-stale"
		if kindPodMatchesActiveSMBinding(staleSameNamePod, sm) {
			t.Fatalf("kindPodMatchesActiveSMBinding fell through to p.Name == activePod despite activePodUID mismatch")
		}
		if !kindPodMatchesActiveSMBinding(pod1, sm) {
			t.Fatalf("kindPodMatchesActiveSMBinding failed to match matching activePodUID")
		}

		// When both activePod and activePodUID are empty, fast-exiting Pod matching spec.workloadName matches!
		smEmptyActive := sm.DeepCopy()
		_ = unstructured.SetNestedField(smEmptyActive.Object, "", "status", "activePod")
		_ = unstructured.SetNestedField(smEmptyActive.Object, "", "status", "activePodUID")
		smEmptyActive.SetCreationTimestamp(metav1.NewTime(curNow.Add(-2*time.Minute + time.Second)))
		if !kindPodMatchesActiveSMBinding(pod1, smEmptyActive) {
			t.Fatalf("expected fast-exiting second-boundary Pod matching spec.workloadName to match when activePod/activePodUID are empty")
		}

		// Replacement pod updates activePodUID via syncScheduledTargetNode (never stays stale!).
		pod2 := pod1.DeepCopy()
		pod2.Name = "kp-uid-pod-2"
		pod2.UID = "uid-kp-2"
		pod2.Spec.NodeName = "node-2"
		pod2.Labels["hibernaut.gke.io/migration"] = target.HibernautName
		_ = k8s.CoreV1().Pods("ml").Delete(ctx, pod1.Name, metav1.DeleteOptions{})
		_, _ = k8s.CoreV1().Pods("ml").Create(ctx, pod2, metav1.CreateOptions{})
		_ = unstructured.SetNestedField(sm.Object, "Migrating", "status", "phase")
		_ = unstructured.SetNestedField(sm.Object, "abcd-snap-1", "status", "lastSnapshotID")
		sm, _ = dyn.Resource(hibernautGVR).Namespace("ml").UpdateStatus(ctx, sm, metav1.UpdateOptions{})
		dm := desiredMigration{Namespace: "ml", Name: target.HibernautName, WorkloadKind: workload.KindPod, WorkloadName: pod2.Name}
		smAfterSync := ctrl.syncScheduledTargetNode(ctx, sm, dm)
		gotActive2, _, _ := unstructured.NestedString(smAfterSync.Object, "status", "activePod")
		gotUID2, _, _ := unstructured.NestedString(smAfterSync.Object, "status", "activePodUID")
		if gotActive2 != pod2.Name || gotUID2 != string(pod2.UID) {
			t.Fatalf("syncScheduledTargetNode left stale activePod/activePodUID: got %q/%q, want %q/%q", gotActive2, gotUID2, pod2.Name, pod2.UID)
		}
	})

	// 2B: Webhook race right after pod-1 PodSucceeded (before reconcile marks Completed) + reconcileWorkloads Completed reset.
	t.Run("2B_webhook_race_after_pod_succeeded_and_reconcile_post_completed_reset", func(t *testing.T) {
		pod1 := &corev1.Pod{
			ObjectMeta: metav1.ObjectMeta{
				Name:              "race-pod-1",
				Namespace:         "ml",
				UID:               "uid-race-1",
				CreationTimestamp: metav1.NewTime(curNow.Add(-5 * time.Minute)),
				Labels:            map[string]string{workload.LabelEnabled: "true"},
				Annotations: map[string]string{
					workload.AnnotationWorkloadKey: "race-key",
					"hibernaut.gke.io/injected":    "true",
				},
			},
			Spec: corev1.PodSpec{NodeName: "node-1", Containers: []corev1.Container{{
				Name:      "trainer",
				Image:     "pytorch:v1",
				Resources: corev1.ResourceRequirements{Limits: corev1.ResourceList{"nvidia.com/gpu": resource.MustParse("1")}},
			}}},
			Status: corev1.PodStatus{
				Phase: corev1.PodSucceeded,
				ContainerStatuses: []corev1.ContainerStatus{{
					Name: "trainer",
					State: corev1.ContainerState{
						Terminated: &corev1.ContainerStateTerminated{ExitCode: 0, FinishedAt: metav1.NewTime(curNow.Add(-1 * time.Second))},
					},
				}},
			},
		}
		target, _ := workload.ResolvePodTarget(pod1)
		smStillResumed := &unstructured.Unstructured{
			Object: map[string]interface{}{
				"apiVersion": "hibernaut.gke.io/v1alpha1",
				"kind":       "Hibernaut",
				"metadata": map[string]interface{}{
					"name":       target.HibernautName,
					"namespace":  "ml",
					"uid":        "uid-sm-race",
					"finalizers": []interface{}{gcFinalizer},
				},
				"spec": map[string]interface{}{
					"workloadKind":        workload.KindPod,
					"workloadName":        pod1.Name,
					"logicalKey":          target.LogicalKey,
					"explicitWorkloadKey": true,
					"specFingerprint":     workload.ComputePodSpecFingerprint(workload.KindPod, &pod1.Spec),
				},
				"status": map[string]interface{}{
					"phase":          "Resumed",
					"activePod":      pod1.Name,
					"activePodUID":   string(pod1.UID),
					"lastSnapshotID": "abcd-snap-run1",
				},
			},
		}
		smStillResumed.SetCreationTimestamp(metav1.NewTime(curNow.Add(-5 * time.Minute)))
		dynRace := dynamicfake.NewSimpleDynamicClientWithCustomListKinds(runtime.NewScheme(), allListKinds, smStillResumed)
		ctrlRace := &Controller{
			clientset: k8sfake.NewSimpleClientset(pod1),
			dynClient: dynRace,
			nowFn:     func() time.Time { return curNow },
			log:       logr.Discard(),
		}
		// New pod-2 arrives immediately after pod-1 PodSucceeded, BEFORE reconcile marks sm Completed!
		pod2Incoming := &corev1.Pod{
			ObjectMeta: metav1.ObjectMeta{
				Name:        "race-pod-2",
				Namespace:   "ml",
				Labels:      map[string]string{workload.LabelEnabled: "true"},
				Annotations: map[string]string{workload.AnnotationWorkloadKey: "race-key"},
			},
			Spec: corev1.PodSpec{Containers: []corev1.Container{{
				Name:      "trainer",
				Image:     "pytorch:v1",
				Command:   []string{"python", "train.py"},
				Resources: corev1.ResourceRequirements{Limits: corev1.ResourceList{"nvidia.com/gpu": resource.MustParse("1")}},
			}}},
		}
		rawPod2, _ := json.Marshal(pod2Incoming)
		admResp := ctrlRace.mutatePod(ctx, &admissionv1.AdmissionRequest{
			UID:       "req-race-pod-2",
			Namespace: "ml",
			Operation: admissionv1.Create,
			Object:    runtime.RawExtension{Raw: rawPod2},
		})
		if !admResp.Allowed {
			t.Fatalf("expected pod-2 allowed, got %+v", admResp.Result)
		}
		if strings.Contains(string(admResp.Patch), "abcd-snap-run1") {
			t.Fatalf("webhook race injected stale Run 1 snapshot abcd-snap-run1 into pod-2! patch=%s", string(admResp.Patch))
		}
		if strings.Contains(string(admResp.Patch), workload.AnnotationBypassed) {
			t.Fatalf("expected pod-2 cleanly injected, not bypassed: patch=%s", string(admResp.Patch))
		}

		// Now test reconcileWorkloads resetting a Completed KindPod CR:
		// (i) Fail closed when !gcCleanedUp and storage GC fails (HTTP 500)!
		var failStorageDelete atomic.Bool
		srvErr := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			if failStorageDelete.Load() {
				http.Error(w, "injected GCS 500", http.StatusInternalServerError)
				return
			}
			if r.Method == http.MethodGet && strings.Contains(r.URL.Path, "/o") {
				w.Header().Set("Content-Type", "application/json")
				_, _ = w.Write([]byte(`{"items":[]}`))
				return
			}
			w.WriteHeader(http.StatusNotFound)
		}))
		defer srvErr.Close()
		gcsErrCli := newTestGCSClientForController(t, srvErr.URL, "reset-bkt")

		run2Pod := &corev1.Pod{
			ObjectMeta: metav1.ObjectMeta{
				Name:              "reset-pod-run2",
				Namespace:         "ml",
				UID:               "uid-reset-run2",
				CreationTimestamp: metav1.NewTime(curNow),
				Labels:            map[string]string{workload.LabelEnabled: "true"},
				Annotations: map[string]string{
					workload.AnnotationWorkloadKey: "reset-key",
					"hibernaut.gke.io/injected":    "true",
				},
			},
			Spec: corev1.PodSpec{NodeName: "node-2", Containers: []corev1.Container{{
				Name:      "trainer",
				Image:     "pytorch:v2",
				Resources: corev1.ResourceRequirements{Limits: corev1.ResourceList{"nvidia.com/gpu": resource.MustParse("1")}},
			}}},
			Status: corev1.PodStatus{Phase: corev1.PodRunning},
		}
		resetTarget, _ := workload.ResolvePodTarget(run2Pod)
		completedRun1SM := &unstructured.Unstructured{
			Object: map[string]interface{}{
				"apiVersion": "hibernaut.gke.io/v1alpha1",
				"kind":       "Hibernaut",
				"metadata": map[string]interface{}{
					"name":       resetTarget.HibernautName,
					"namespace":  "ml",
					"uid":        "uid-sm-reset-1",
					"finalizers": []interface{}{gcFinalizer},
					"annotations": map[string]interface{}{
						annOwnerUID:            "uid-old-owner",
						annAuthorizedGC:        `{"nodes":{"node-1":{"expiresAt":9999999999,"snapshotIDs":["abcd-snap-r1"]}}}`,
						annRecordedGCSnapshots: "abcd-snap-r1",
						annExpiredSnapshotID:   "abcd-snap-r1-exp",
					},
				},
				"spec": map[string]interface{}{
					"workloadKind":        workload.KindPod,
					"workloadName":        "reset-pod-run1",
					"logicalKey":          resetTarget.LogicalKey,
					"explicitWorkloadKey": true,
					"specFingerprint":     "old-run1-fingerprint",
				},
				"status": map[string]interface{}{
					"phase":                    "Completed",
					"gcCleanedUp":              false,
					"lastSnapshotID":           "abcd-snap-r1",
					"previousSnapshotID":       "abcd-snap-r1-prev",
					"inProgressSnapshotID":     "abcd-snap-r1-wip",
					"restoreTargetSnapshotID":  "abcd-snap-r1-prev",
					"exhaustedSnapshotID":      "abcd-snap-r1",
					"activeRestoreSnapshotID":  "abcd-snap-r1",
					"activeRestoreStartedAt":   curNow.Add(-10 * time.Minute).Format(time.RFC3339),
					"preemptedNode":            "node-1",
					"failedRestoreNodes":       []interface{}{"node-bad"},
					"incompatibleRestoreNodes": []interface{}{"node-inc"},
					"incompatibleAccelerators": []interface{}{"nvidia-l4"},
					"targetAccelerator":        "nvidia-h100-80gb",
					"gcFirstFailedAt":          curNow.Add(-5 * time.Minute).Format(time.RFC3339),
					"abandonedSnapshots":       []interface{}{"abcd-snap-aband"},
					"kueueEvicted":             true,
				},
			},
		}
		dynReset := dynamicfake.NewSimpleDynamicClientWithCustomListKinds(runtime.NewScheme(), allListKinds, completedRun1SM)
		ctrlReset := &Controller{
			clientset: k8sfake.NewSimpleClientset(run2Pod),
			dynClient: dynReset,
			gcsClient: gcsErrCli,
			nowFn:     func() time.Time { return curNow },
			log:       logr.Discard(),
		}
		ctrlReset.rememberKindPodCompletion("ml", resetTarget.HibernautName, "uid-old-owner", curNow)
		ctrlReset.rememberKindPodCompletion("ml", resetTarget.HibernautName, "", curNow)

		// Pass 1: GCS fails -> MUST fail closed and stay Completed!
		failStorageDelete.Store(true)
		ctrlReset.reconcileWorkloads(ctx)
		smStillCompleted, _ := dynReset.Resource(hibernautGVR).Namespace("ml").Get(ctx, resetTarget.HibernautName, metav1.GetOptions{})
		if ph, _, _ := unstructured.NestedString(smStillCompleted.Object, "status", "phase"); ph != "Completed" {
			t.Fatalf("expected Completed CR to stay Completed when storage GC fails, got phase=%q", ph)
		}

		// Pass 2: GCS succeeds -> must clear ALL Run 1 status/annotations, refresh spec (via delete+recreate
		// for CEL-immutable specFingerprint/workloadName), delete annOwnerUID, and clear BOTH tombstones!
		failStorageDelete.Store(false)
		ctrlReset.reconcileWorkloads(ctx)
		smRun2, err := dynReset.Resource(hibernautGVR).Namespace("ml").Get(ctx, resetTarget.HibernautName, metav1.GetOptions{})
		if err != nil {
			t.Fatalf("get Run 2 Hibernaut after Completed reset: %v", err)
		}
		if ph, _, _ := unstructured.NestedString(smRun2.Object, "status", "phase"); ph != "Pending" {
			t.Fatalf("expected Run 2 phase=Pending, got %q", ph)
		}
		if wName, _, _ := unstructured.NestedString(smRun2.Object, "spec", "workloadName"); wName != run2Pod.Name {
			t.Fatalf("expected Run 2 spec.workloadName=%q, got %q", run2Pod.Name, wName)
		}
		wantFP := workload.ComputePodSpecFingerprint(workload.KindPod, &run2Pod.Spec)
		if gotFP, _, _ := unstructured.NestedString(smRun2.Object, "spec", "specFingerprint"); gotFP != wantFP {
			t.Fatalf("expected Run 2 spec.specFingerprint=%q, got %q", wantFP, gotFP)
		}
		if gotAP, _, _ := unstructured.NestedString(smRun2.Object, "status", "activePod"); gotAP != run2Pod.Name {
			t.Fatalf("expected Run 2 status.activePod=%q, got %q", run2Pod.Name, gotAP)
		}
		if gotUID, _, _ := unstructured.NestedString(smRun2.Object, "status", "activePodUID"); gotUID != string(run2Pod.UID) {
			t.Fatalf("expected Run 2 status.activePodUID=%q, got %q", run2Pod.UID, gotUID)
		}
		for _, staleField := range []string{
			"lastSnapshotID", "previousSnapshotID", "inProgressSnapshotID", "restoreTargetSnapshotID",
			"exhaustedSnapshotID", "activeRestoreSnapshotID", "activeRestoreStartedAt",
			"preemptedNode", "targetAccelerator", "gcFirstFailedAt",
		} {
			if val, _, _ := unstructured.NestedString(smRun2.Object, "status", staleField); val != "" {
				t.Fatalf("expected Run 1 status.%s cleared, got %q", staleField, val)
			}
		}
		for _, annKey := range []string{annOwnerUID, annRecordedGCSnapshots, annExpiredSnapshotID} {
			if v := smRun2.GetAnnotations()[annKey]; v != "" {
				t.Fatalf("expected Run 1 annotation %s cleared, got %q", annKey, v)
			}
		}
		run2Auth := smRun2.GetAnnotations()[annAuthorizedGC]
		if strings.Contains(run2Auth, "node-1") || strings.Contains(run2Auth, "abcd-snap-r1") {
			t.Fatalf("expected Run 1 authorized-gc entries cleared, got %q", run2Auth)
		}
		if ctrlReset.completedKindPodRemembered("ml", resetTarget.HibernautName, "uid-old-owner", curNow) ||
			ctrlReset.completedKindPodRemembered("ml", resetTarget.HibernautName, "", curNow) {
			t.Fatalf("expected Run 1 completion tombstones cleared for both old and new ownerUIDs")
		}

		// (iii) In-place reset when immutable spec fields match (gcCleanedUp=true): keeps the same CR UID
		// and clears ALL Run 1 status + stale hibernaut.gke.io/* annotations (including retention overrides)!
		smSameSpec := completedRun1SM.DeepCopy()
		smSameSpec.SetUID("uid-same-spec-inplace")
		_ = unstructured.SetNestedField(smSameSpec.Object, run2Pod.Name, "spec", "workloadName")
		_ = unstructured.SetNestedField(smSameSpec.Object, run2Pod.Name, "spec", "jobName")
		_ = unstructured.SetNestedField(smSameSpec.Object, wantFP, "spec", "specFingerprint")
		_ = unstructured.SetNestedField(smSameSpec.Object, true, "status", "gcCleanedUp")
		sameAnns := smSameSpec.GetAnnotations()
		sameAnns[workload.AnnotationMaxFallbackSnapshots] = "0"
		smSameSpec.SetAnnotations(sameAnns)
		dynInPlace := dynamicfake.NewSimpleDynamicClientWithCustomListKinds(runtime.NewScheme(), allListKinds, smSameSpec)
		ctrlInPlace := &Controller{
			clientset: k8sfake.NewSimpleClientset(run2Pod),
			dynClient: dynInPlace,
			gcsClient: gcsErrCli,
			nowFn:     func() time.Time { return curNow },
			log:       logr.Discard(),
		}
		ctrlInPlace.reconcileWorkloads(ctx)
		smInPlaceAfter, err := dynInPlace.Resource(hibernautGVR).Namespace("ml").Get(ctx, resetTarget.HibernautName, metav1.GetOptions{})
		if err != nil {
			t.Fatalf("get in-place reset Hibernaut: %v", err)
		}
		if smInPlaceAfter.GetUID() != "uid-same-spec-inplace" {
			t.Fatalf("expected in-place reset to preserve CR UID %q (not delete+recreate), got %q", "uid-same-spec-inplace", smInPlaceAfter.GetUID())
		}
		if ph, _, _ := unstructured.NestedString(smInPlaceAfter.Object, "status", "phase"); ph != "Pending" {
			t.Fatalf("expected in-place reset phase=Pending, got %q", ph)
		}
		for _, staleField := range []string{
			"lastSnapshotID", "previousSnapshotID", "inProgressSnapshotID", "restoreTargetSnapshotID",
			"exhaustedSnapshotID", "activeRestoreSnapshotID", "activeRestoreStartedAt",
			"preemptedNode", "targetAccelerator", "gcFirstFailedAt",
		} {
			if val, _, _ := unstructured.NestedString(smInPlaceAfter.Object, "status", staleField); val != "" {
				t.Fatalf("in-place reset left stale status.%s=%q", staleField, val)
			}
		}
		if ke, _, _ := unstructured.NestedBool(smInPlaceAfter.Object, "status", "kueueEvicted"); ke {
			t.Fatalf("in-place reset left status.kueueEvicted=true")
		}
		for _, annKey := range []string{annOwnerUID, annRecordedGCSnapshots, annExpiredSnapshotID, workload.AnnotationMaxFallbackSnapshots} {
			if v := smInPlaceAfter.GetAnnotations()[annKey]; v != "" {
				t.Fatalf("in-place reset left stale annotation %s=%q", annKey, v)
			}
		}
		inPlaceAuth := smInPlaceAfter.GetAnnotations()[annAuthorizedGC]
		if strings.Contains(inPlaceAuth, "node-1") || strings.Contains(inPlaceAuth, "abcd-snap-r1") {
			t.Fatalf("in-place reset left stale Run 1 authorized-gc entries: %q", inPlaceAuth)
		}

		// (iv) Immutable-spec Completed KindPod CR with an external finalizer: reconcileWorkloads strips ONLY
		// gcFinalizer, requests Delete (setting DeletionTimestamp so the external controller wakes up),
		// and subsequent reconcileWorkloads skips the terminating CR without mutating status!
		smExtReset := completedRun1SM.DeepCopy()
		smExtReset.SetUID("uid-ext-reset-run1")
		smExtReset.SetFinalizers([]string{gcFinalizer, "external.controller.io/hold"})
		_ = unstructured.SetNestedField(smExtReset.Object, true, "status", "gcCleanedUp")
		dynExtReset := dynamicfake.NewSimpleDynamicClientWithCustomListKinds(runtime.NewScheme(), allListKinds, smExtReset)
		var extResetDeleteCalls atomic.Int32
		dynExtReset.PrependReactor("delete", "hibernauts", func(action k8stesting.Action) (bool, runtime.Object, error) {
			extResetDeleteCalls.Add(1)
			cur, gErr := dynExtReset.Tracker().Get(hibernautGVR, "ml", resetTarget.HibernautName)
			if gErr == nil {
				if u, ok := cur.(*unstructured.Unstructured); ok && len(u.GetFinalizers()) > 0 {
					cp := u.DeepCopy()
					delTS := metav1.NewTime(curNow)
					cp.SetDeletionTimestamp(&delTS)
					_ = dynExtReset.Tracker().Update(hibernautGVR, cp, "ml")
					return true, nil, nil
				}
			}
			return false, nil, nil
		})
		ctrlExtReset := &Controller{
			clientset: k8sfake.NewSimpleClientset(run2Pod),
			dynClient: dynExtReset,
			gcsClient: gcsErrCli,
			nowFn:     func() time.Time { return curNow },
			log:       logr.Discard(),
		}
		ctrlExtReset.reconcileWorkloads(ctx)
		if extResetDeleteCalls.Load() != 1 {
			t.Fatalf("expected reconcileWorkloads to request Delete once to wake external finalizer, got %d", extResetDeleteCalls.Load())
		}
		smExtResetAfter, err := dynExtReset.Resource(hibernautGVR).Namespace("ml").Get(ctx, resetTarget.HibernautName, metav1.GetOptions{})
		if err != nil {
			t.Fatalf("get terminating Hibernaut with external finalizer: %v", err)
		}
		if smExtResetAfter.GetDeletionTimestamp() == nil {
			t.Fatalf("expected DeletionTimestamp != nil so external finalizer controller wakes up instead of deadlocking")
		}
		if fins := smExtResetAfter.GetFinalizers(); len(fins) != 1 || fins[0] != "external.controller.io/hold" {
			t.Fatalf("expected only external finalizer preserved, got %v", fins)
		}
		// Second reconcile pass while CR is terminating must not re-delete or mutate status.targetNode.
		ctrlExtReset.reconcileWorkloads(ctx)
		if extResetDeleteCalls.Load() != 1 {
			t.Fatalf("expected no duplicate Delete calls while CR is already terminating, got %d", extResetDeleteCalls.Load())
		}
		smExtResetPass2, _ := dynExtReset.Resource(hibernautGVR).Namespace("ml").Get(ctx, resetTarget.HibernautName, metav1.GetOptions{})
		if tn, _, _ := unstructured.NestedString(smExtResetPass2.Object, "status", "targetNode"); tn != "" {
			t.Fatalf("expected terminating CR not mutated with targetNode=%q", tn)
		}
	})

	// 2C: resetStaleHibernautForRecreatedWorkload removes ONLY gcFinalizer, requests Delete to wake
	// third-party finalizer controllers (setting DeletionTimestamp), and preserves external finalizers.
	t.Run("2C_resetStaleHibernautForRecreatedWorkload_preserves_external_finalizers", func(t *testing.T) {
		smExt := &unstructured.Unstructured{
			Object: map[string]interface{}{
				"apiVersion": "hibernaut.gke.io/v1alpha1",
				"kind":       "Hibernaut",
				"metadata": map[string]interface{}{
					"name":       "ext-fin-recreate",
					"namespace":  "ml",
					"uid":        "uid-ext-fin-recreate",
					"finalizers": []interface{}{gcFinalizer, "external.controller.io/protect"},
				},
				"spec":   map[string]interface{}{"workloadKind": workload.KindPod, "workloadName": "pod-old"},
				"status": map[string]interface{}{"phase": "Completed", "gcCleanedUp": true},
			},
		}
		dynExt := dynamicfake.NewSimpleDynamicClientWithCustomListKinds(runtime.NewScheme(), allListKinds, smExt)
		// Simulate real Kubernetes apiserver finalizer semantics: Delete sets DeletionTimestamp
		// while leaving the CR present until external finalizers are removed.
		var delCalls atomic.Int32
		dynExt.PrependReactor("delete", "hibernauts", func(action k8stesting.Action) (bool, runtime.Object, error) {
			delCalls.Add(1)
			cur, gErr := dynExt.Tracker().Get(hibernautGVR, "ml", "ext-fin-recreate")
			if gErr == nil {
				if u, ok := cur.(*unstructured.Unstructured); ok && len(u.GetFinalizers()) > 0 {
					cp := u.DeepCopy()
					delTS := metav1.NewTime(curNow)
					cp.SetDeletionTimestamp(&delTS)
					_ = dynExt.Tracker().Update(hibernautGVR, cp, "ml")
					return true, nil, nil
				}
			}
			return false, nil, nil
		})
		ctrlExt := &Controller{dynClient: dynExt, nowFn: func() time.Time { return curNow }, log: logr.Discard()}
		podNew := &corev1.Pod{
			ObjectMeta: metav1.ObjectMeta{Name: "pod-new", Namespace: "ml"},
			Spec:       corev1.PodSpec{Containers: []corev1.Container{{Name: "trainer"}}},
		}
		_, err := ctrlExt.resetStaleHibernautForRecreatedWorkload(ctx, smExt, workload.Target{
			Namespace:     "ml",
			HibernautName: "ext-fin-recreate",
			WorkloadKind:  workload.KindPod,
			WorkloadName:  "pod-new",
			LogicalKey:    "ml/ext-fin-recreate",
		}, podNew, false)
		if err == nil || !strings.Contains(err.Error(), "external finalizers") {
			t.Fatalf("expected retryable external finalizers error, got %v", err)
		}
		if delCalls.Load() != 1 {
			t.Fatalf("expected Delete requested once to trigger external finalizer cleanup, got %d", delCalls.Load())
		}
		afterSM, getErr := dynExt.Resource(hibernautGVR).Namespace("ml").Get(ctx, "ext-fin-recreate", metav1.GetOptions{})
		if getErr != nil {
			t.Fatalf("expected CR still present while external finalizer remains, err=%v", getErr)
		}
		if afterSM.GetDeletionTimestamp() == nil {
			t.Fatalf("expected DeletionTimestamp != nil so external finalizer controller wakes up instead of deadlocking")
		}
		fins := afterSM.GetFinalizers()
		if len(fins) != 1 || fins[0] != "external.controller.io/protect" {
			t.Fatalf("expected only external finalizer preserved (gcFinalizer removed), got %v", fins)
		}
	})

	// 3F (controller): handleMutatePod selects restoreTargetSnapshotID == previousSnapshotID even when exhaustedSnapshotID == lastSnapshotID.
	t.Run("3F_mutatePod_selects_previousSnapshotID_when_lastSnapshotID_exhausted", func(t *testing.T) {
		isCtrl := true
		pod := &corev1.Pod{
			ObjectMeta: metav1.ObjectMeta{
				Name:      "job-fb-pod-2",
				Namespace: "ml",
				Labels:    map[string]string{workload.LabelEnabled: "true", "batch.kubernetes.io/job-name": "job-fb"},
				OwnerReferences: []metav1.OwnerReference{{
					APIVersion: "batch/v1", Kind: "Job", Name: "job-fb", UID: "uid-job-fb",
					Controller: &isCtrl, BlockOwnerDeletion: &isCtrl,
				}},
			},
			Spec: corev1.PodSpec{Containers: []corev1.Container{{
				Name:    "trainer",
				Image:   "pytorch:v1",
				Command: []string{"python", "train.py"},
				Resources: corev1.ResourceRequirements{
					Limits: corev1.ResourceList{corev1.ResourceName("nvidia.com/gpu"): resource.MustParse("1")},
				},
			}}},
		}
		jobFB := &batchv1.Job{
			ObjectMeta: metav1.ObjectMeta{Name: "job-fb", Namespace: "ml", UID: "uid-job-fb"},
		}
		target, _ := workload.ResolvePodTarget(pod)
		smFB := &unstructured.Unstructured{
			Object: map[string]interface{}{
				"apiVersion": "hibernaut.gke.io/v1alpha1",
				"kind":       "Hibernaut",
				"metadata": map[string]interface{}{
					"name":        target.HibernautName,
					"namespace":   "ml",
					"uid":         "uid-sm-fb",
					"annotations": map[string]interface{}{annOwnerUID: "uid-job-fb"},
				},
				"spec": map[string]interface{}{
					"workloadKind":    workload.KindJob,
					"workloadName":    "job-fb",
					"logicalKey":      target.LogicalKey,
					"specFingerprint": workload.ComputePodSpecFingerprint(workload.KindJob, &pod.Spec),
				},
				"status": map[string]interface{}{
					"phase":                   "Migrating",
					"lastSnapshotID":          "abcd-snap-n",
					"previousSnapshotID":      "abcd-snap-n-1",
					"restoreTargetSnapshotID": "abcd-snap-n-1",
					"exhaustedSnapshotID":     "abcd-snap-n",
				},
			},
		}
		dynFB := dynamicfake.NewSimpleDynamicClientWithCustomListKinds(runtime.NewScheme(), allListKinds, smFB)
		ctrlFB := &Controller{clientset: k8sfake.NewSimpleClientset(jobFB), dynClient: dynFB, nowFn: func() time.Time { return curNow }, log: logr.Discard()}
		rawPod, _ := json.Marshal(pod)
		resp := ctrlFB.mutatePod(ctx, &admissionv1.AdmissionRequest{
			UID:       "req-fb-prev",
			Namespace: "ml",
			Operation: admissionv1.Create,
			Object:    runtime.RawExtension{Raw: rawPod},
		})
		if !resp.Allowed || !strings.Contains(string(resp.Patch), "abcd-snap-n-1") {
			t.Fatalf("expected mutatePod to inject restore-from=abcd-snap-n-1 despite exhaustedSnapshotID==lastSnapshotID, allowed=%v patch=%s", resp.Allowed, string(resp.Patch))
		}
	})
}
