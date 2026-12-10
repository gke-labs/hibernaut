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
	"slices"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/go-logr/logr"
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
	"k8s.io/client-go/informers"
	k8sfake "k8s.io/client-go/kubernetes/fake"
	k8stesting "k8s.io/client-go/testing"
	"k8s.io/utils/ptr"

	"github.com/gke-labs/hibernaut/pkg/gcsstore"
	"github.com/gke-labs/hibernaut/pkg/internalauth"
	"github.com/gke-labs/hibernaut/pkg/workload"
)

func TestAgentActionEndpointHardeningAndGCGuards(t *testing.T) {
	ctx := context.Background()
	curNow := time.Date(2026, 11, 27, 16, 0, 0, 0, time.UTC)
	listKinds := map[schema.GroupVersionResource]string{
		hibernautGVR: "HibernautList",
	}

	makeJobPod := func(name, uid, node, jobName string) *corev1.Pod {
		return &corev1.Pod{
			ObjectMeta: metav1.ObjectMeta{
				Name:      name,
				Namespace: "ml",
				UID:       types.UID(uid),
				Labels: map[string]string{
					workload.LabelEnabled:          "true",
					workload.LabelMigration:        jobName,
					"batch.kubernetes.io/job-name": jobName,
				},
				OwnerReferences: []metav1.OwnerReference{{
					APIVersion:         "batch/v1",
					Kind:               "Job",
					Name:               jobName,
					UID:                types.UID("uid-job-" + jobName),
					Controller:         ptr.To(true),
					BlockOwnerDeletion: ptr.To(true),
				}},
			},
			Spec: corev1.PodSpec{
				NodeName: node,
				Containers: []corev1.Container{{
					Name: "trainer",
					Resources: corev1.ResourceRequirements{
						Limits: corev1.ResourceList{"nvidia.com/gpu": resource.MustParse("8")},
					},
				}},
			},
			Status: corev1.PodStatus{Phase: corev1.PodRunning},
		}
	}

	// A1: patchPodAnnotationsScopedWithRestoredCID rejects disowned, terminating, Completed/Failed CR,
	// forbids matchesSM and skips persistAuthorizedGCOnHibernaut on activePod/activePodUID mismatch,
	// and orphan GC skips disowned Pods in both lister and direct clientset paths.
	t.Run("A1_patchPodAnnotations_and_orphanGC_disowned_guards", func(t *testing.T) {
		sm := &unstructured.Unstructured{
			Object: map[string]interface{}{
				"apiVersion": "hibernaut.gke.io/v1alpha1",
				"kind":       "Hibernaut",
				"metadata":   map[string]interface{}{"name": "a1-job", "namespace": "ml", "uid": "uid-sm-a1"},
				"spec":       map[string]interface{}{"workloadKind": workload.KindJob, "workloadName": "a1-job"},
				"status": map[string]interface{}{
					"phase":          "Resumed",
					"currentNode":    "",
					"targetNode":     "",
					"activePod":      "a1-pod-active",
					"activePodUID":   "uid-a1-active",
					"lastSnapshotID": "abcd-snap-a1-active",
				},
			},
		}
		podDisownedPreempt := makeJobPod("a1-pod-dis-preempt", "uid-dis-preempt", "node-a", "a1-job")
		podDisownedPreempt.Annotations = map[string]string{
			workload.AnnotationDisownedOnPreemption: "true",
			annRestoreFrom:                          "abcd-snap-dis-preempt",
		}
		podDisownedReason := makeJobPod("a1-pod-dis-reason", "uid-dis-reason", "node-a", "a1-job")
		podDisownedReason.Annotations = map[string]string{
			workload.AnnotationDisownedReason: workload.DisownedReasonStuckPendingRecreate,
			annRestoreFrom:                    "abcd-snap-dis-reason",
		}
		delTS := metav1.NewTime(curNow)
		podDeleting := makeJobPod("a1-pod-deleting", "uid-deleting", "node-a", "a1-job")
		podDeleting.DeletionTimestamp = &delTS
		podDeleting.Annotations = map[string]string{annRestoreFrom: "abcd-snap-deleting"}

		podStale := makeJobPod("a1-pod-stale", "uid-a1-stale", "node-a", "a1-job")
		podStale.Annotations = map[string]string{annRestoreFrom: "abcd-snap-a1-stale"}

		podActive := makeJobPod("a1-pod-active", "uid-a1-active", "node-b", "a1-job")
		podActive.Annotations = map[string]string{annRestoreFrom: "abcd-snap-a1-live"}

		k8s := k8sfake.NewSimpleClientset(podDisownedPreempt, podDisownedReason, podDeleting, podStale, podActive)
		dyn := dynamicfake.NewSimpleDynamicClientWithCustomListKinds(runtime.NewScheme(), listKinds, sm)
		ctrl := &Controller{
			clientset: k8s,
			dynClient: dyn,
			nowFn:     func() time.Time { return curNow },
			log:       logr.Discard(),
		}

		// 1. Disowned and deleting pods rejected (403 forbidden).
		for _, p := range []*corev1.Pod{podDisownedPreempt, podDisownedReason, podDeleting} {
			if _, err := ctrl.patchPodAnnotationsScoped(ctx, "node-a", "ml", p.Name, string(p.UID), map[string]string{
				"hibernaut.gke.io/restored": "true",
			}, nil); err == nil || !strings.Contains(err.Error(), "forbidden") {
				t.Fatalf("expected forbidden for pod %s, got %v", p.Name, err)
			}
		}

		// 2. Stale pod mismatching status.activePod/activePodUID (even with empty currentNode/targetNode)
		// cannot adopt sm's snapshot via matchesSM and cannot harvest sm's snapshots into annAuthorizedGC.
		if _, err := ctrl.patchPodAnnotationsScoped(ctx, "node-a", "ml", podStale.Name, string(podStale.UID), map[string]string{
			"hibernaut.gke.io/restored": "true",
			annRestoreFrom:              "abcd-snap-a1-active",
		}, nil); err == nil || !strings.Contains(err.Error(), "forbidden") {
			t.Fatalf("expected forbidden adopting activePod's snapshot on mismatched pod, got %v", err)
		}
		if _, err := ctrl.patchPodAnnotationsScoped(ctx, "node-a", "ml", podStale.Name, string(podStale.UID), map[string]string{
			"hibernaut.gke.io/restored": "true",
			annRestoreFrom:              "abcd-snap-a1-stale",
		}, nil); err == nil || !strings.Contains(err.Error(), "forbidden") {
			t.Fatalf("expected forbidden patching mismatched activePod even for its own snapshot, got %v", err)
		}
		smAfterStale, _ := dyn.Resource(hibernautGVR).Namespace("ml").Get(ctx, "a1-job", metav1.GetOptions{})
		if authRaw := smAfterStale.GetAnnotations()[annAuthorizedGC]; strings.Contains(authRaw, "node-a") || strings.Contains(authRaw, "abcd-snap-a1-active") {
			t.Fatalf("mismatched activePod leaked GC authorization into annAuthorizedGC: %q", authRaw)
		}

		// 3. Terminal Completed / Failed CRs rejected (403 forbidden).
		for _, termPhase := range []string{"Completed", "Failed"} {
			smTerm, _ := dyn.Resource(hibernautGVR).Namespace("ml").Get(ctx, "a1-job", metav1.GetOptions{})
			_ = unstructured.SetNestedField(smTerm.Object, termPhase, "status", "phase")
			_, _ = dyn.Resource(hibernautGVR).Namespace("ml").UpdateStatus(ctx, smTerm, metav1.UpdateOptions{})
			if _, err := ctrl.patchPodAnnotationsScoped(ctx, "node-b", "ml", podActive.Name, string(podActive.UID), map[string]string{
				"hibernaut.gke.io/restored": "true",
			}, nil); err == nil || !strings.Contains(err.Error(), "forbidden") {
				t.Fatalf("expected forbidden when CR phase=%s, got %v", termPhase, err)
			}
		}

		// 4. collectAllLivePodRestoreRefs (direct clientset AND informer lister) + isSnapshotReferencedLiveInAPIServer
		// MUST skip disowned pods while keeping live non-disowned pod refs.
		refsDirect, err := ctrl.collectAllLivePodRestoreRefs(ctx)
		if err != nil {
			t.Fatalf("collectAllLivePodRestoreRefs direct: %v", err)
		}
		if refsDirect["abcd-snap-dis-preempt"] || refsDirect["abcd-snap-dis-reason"] || !refsDirect["abcd-snap-a1-live"] {
			t.Fatalf("direct collectAllLivePodRestoreRefs mismatch: %v", refsDirect)
		}
		if ctrl.isSnapshotReferencedLiveInAPIServer(ctx, "ml", "abcd-snap-dis-preempt") ||
			ctrl.isSnapshotReferencedLiveInAPIServer(ctx, "ml", "abcd-snap-dis-reason") {
			t.Fatalf("expected disowned pods skipped by isSnapshotReferencedLiveInAPIServer")
		}
		if !ctrl.isSnapshotReferencedLiveInAPIServer(ctx, "ml", "abcd-snap-a1-live") {
			t.Fatalf("expected live non-disowned pod ref protected by isSnapshotReferencedLiveInAPIServer")
		}

		factory := informers.NewSharedInformerFactory(k8s, 0)
		podInf := factory.Core().V1().Pods()
		stopCh := make(chan struct{})
		defer close(stopCh)
		factory.Start(stopCh)
		factory.WaitForCacheSync(stopCh)
		ctrl.podLister = podInf.Lister()
		ctrl.podInformerSynced = podInf.Informer().HasSynced
		ctrl.nodeInformerSynced = func() bool { return true }
		ctrl.hibernautInformerSynced = func() bool { return true }
		refsLister, err := ctrl.collectAllLivePodRestoreRefs(ctx)
		if err != nil {
			t.Fatalf("collectAllLivePodRestoreRefs lister: %v", err)
		}
		if refsLister["abcd-snap-dis-preempt"] || refsLister["abcd-snap-dis-reason"] || !refsLister["abcd-snap-a1-live"] {
			t.Fatalf("lister collectAllLivePodRestoreRefs mismatch: %v", refsLister)
		}
	})

	// A2: recordSnapshotGCScoped ALWAYS fences callers where currentNode != verifiedNode && targetNode != verifiedNode
	// (even with a live pod), distinguishes active vs departing pods, and fences terminal CRs.
	t.Run("A2_recordSnapshotGC_always_fenced_without_active_node_slot", func(t *testing.T) {
		sm := &unstructured.Unstructured{
			Object: map[string]interface{}{
				"apiVersion": "hibernaut.gke.io/v1alpha1",
				"kind":       "Hibernaut",
				"metadata": map[string]interface{}{
					"name":      "a2-job",
					"namespace": "ml",
					"uid":       "uid-sm-a2",
					"annotations": map[string]interface{}{
						annExpiredSnapshotID: "abcd-snap-other-exp",
					},
				},
				"spec": map[string]interface{}{"workloadKind": workload.KindJob, "workloadName": "a2-job"},
				"status": map[string]interface{}{
					"phase":          "Migrating",
					"currentNode":    "",
					"targetNode":     "",
					"activePod":      "a2-pod-a",
					"activePodUID":   "uid-a2-pod-a",
					"lastSnapshotID": "abcd-snap-live-n",
				},
			},
		}
		podA := makeJobPod("a2-pod-a", "uid-a2-pod-a", "node-a", "a2-job")
		podA.Annotations = map[string]string{annRestoreFrom: "abcd-snap-own-a"}

		podDeparting := makeJobPod("a2-pod-dep", "uid-a2-pod-dep", "node-dep", "a2-job")
		podDeparting.Annotations = map[string]string{
			workload.AnnotationDisownedOnPreemption: "true",
			workload.AnnotationOriginalMigration:    "a2-job",
			annRestoreFrom:                          "abcd-snap-dep-own",
		}
		k8s := k8sfake.NewSimpleClientset(podA, podDeparting)
		dyn := dynamicfake.NewSimpleDynamicClientWithCustomListKinds(runtime.NewScheme(), listKinds, sm)
		ctrl := &Controller{
			clientset: k8s,
			dynClient: dyn,
			nowFn:     func() time.Time { return curNow },
			log:       logr.Discard(),
		}

		// Even with an active live pod on node-a, empty currentNode/targetNode MUST fence node-a:
		// recording unrelated annExpiredSnapshotID MUST be forbidden, while recording its own livePodSnapID succeeds.
		if _, err := ctrl.recordSnapshotGCScoped(ctx, "node-a", internalauth.AgentActionRequest{
			PodNamespace: "ml", HibernautName: "a2-job", PodName: podA.Name, ExpectedPodUID: string(podA.UID),
			SnapshotIDs: []string{"abcd-snap-other-exp"}, DeletedObjects: 1, ReclaimedBytes: 100,
		}); err == nil || !strings.Contains(err.Error(), "forbidden") {
			t.Fatalf("expected fenced live-pod caller with empty currentNode/targetNode to be forbidden for unrelated snapshot, got %v", err)
		}
		if skipped, err := ctrl.recordSnapshotGCScoped(ctx, "node-a", internalauth.AgentActionRequest{
			PodNamespace: "ml", HibernautName: "a2-job", PodName: podA.Name, ExpectedPodUID: string(podA.UID),
			SnapshotIDs: []string{"abcd-snap-own-a"}, DeletedObjects: 1, ReclaimedBytes: 100,
		}); err != nil || skipped {
			t.Fatalf("expected fenced live-pod caller to succeed for its own livePodSnapID, got skipped=%v err=%v", skipped, err)
		}

		// Departing/disowned pod on node-dep MUST NOT rely on livePodSnapID without a valid
		// annAuthorizedGC.Nodes["node-dep"] binding (rejecting both unrelated and unknown/unbound snapshots).
		if _, err := ctrl.recordSnapshotGCScoped(ctx, "node-dep", internalauth.AgentActionRequest{
			PodNamespace: "ml", HibernautName: "a2-job", PodName: podDeparting.Name, ExpectedPodUID: string(podDeparting.UID),
			SnapshotIDs: []string{"abcd-snap-other-exp"}, DeletedObjects: 1, ReclaimedBytes: 100,
		}); err == nil || !strings.Contains(err.Error(), "forbidden") {
			t.Fatalf("expected departing disowned pod to be forbidden for unrelated snapshot, got %v", err)
		}
		if _, err := ctrl.recordSnapshotGCScoped(ctx, "node-dep", internalauth.AgentActionRequest{
			PodNamespace: "ml", HibernautName: "a2-job", PodName: podDeparting.Name, ExpectedPodUID: string(podDeparting.UID),
			SnapshotIDs: []string{"abcd-snap-dep-own"}, DeletedObjects: 1, ReclaimedBytes: 100,
		}); err == nil || !strings.Contains(err.Error(), "forbidden") {
			t.Fatalf("expected departing pod without annAuthorizedGC.Nodes[node-dep] binding to be forbidden, got %v", err)
		}
		// Expired prior-run binding on node-dep MUST also be rejected.
		expiredDepAuth, _ := json.Marshal(persistedGCAuthState{
			Nodes: map[string]persistedNodeGCAuth{
				"node-dep": {ExpiresUnix: curNow.Add(-time.Minute).Unix(), SnapshotIDs: []string{"abcd-snap-dep-own"}},
			},
			KnownIDs: []string{"abcd-snap-dep-own"},
		})
		smDepExp, _ := dyn.Resource(hibernautGVR).Namespace("ml").Get(ctx, "a2-job", metav1.GetOptions{})
		depAnns := smDepExp.GetAnnotations()
		depAnns[annAuthorizedGC] = string(expiredDepAuth)
		smDepExp.SetAnnotations(depAnns)
		_, _ = dyn.Resource(hibernautGVR).Namespace("ml").Update(ctx, smDepExp, metav1.UpdateOptions{})
		if _, err := ctrl.recordSnapshotGCScoped(ctx, "node-dep", internalauth.AgentActionRequest{
			PodNamespace: "ml", HibernautName: "a2-job", PodName: podDeparting.Name, ExpectedPodUID: string(podDeparting.UID),
			SnapshotIDs: []string{"abcd-snap-dep-own"}, DeletedObjects: 1, ReclaimedBytes: 100,
		}); err == nil || !strings.Contains(err.Error(), "forbidden") {
			t.Fatalf("expected departing pod with expired annAuthorizedGC binding to be forbidden, got %v", err)
		}
		// With a valid non-expired annAuthorizedGC.Nodes["node-dep"] binding, departing pod succeeds
		// strictly for its bound snapshot while staying forbidden for unrelated snapshots.
		validDepAuth, _ := json.Marshal(persistedGCAuthState{
			Nodes: map[string]persistedNodeGCAuth{
				"node-dep": {ExpiresUnix: curNow.Add(5 * time.Minute).Unix(), SnapshotIDs: []string{"abcd-snap-dep-own"}},
			},
			KnownIDs: []string{"abcd-snap-dep-own"},
		})
		smDepValid, _ := dyn.Resource(hibernautGVR).Namespace("ml").Get(ctx, "a2-job", metav1.GetOptions{})
		depValidAnns := smDepValid.GetAnnotations()
		depValidAnns[annAuthorizedGC] = string(validDepAuth)
		smDepValid.SetAnnotations(depValidAnns)
		_, _ = dyn.Resource(hibernautGVR).Namespace("ml").Update(ctx, smDepValid, metav1.UpdateOptions{})
		if skipped, err := ctrl.recordSnapshotGCScoped(ctx, "node-dep", internalauth.AgentActionRequest{
			PodNamespace: "ml", HibernautName: "a2-job", PodName: podDeparting.Name, ExpectedPodUID: string(podDeparting.UID),
			SnapshotIDs: []string{"abcd-snap-dep-own"}, DeletedObjects: 1, ReclaimedBytes: 100,
		}); err != nil || skipped {
			t.Fatalf("expected departing pod with valid annAuthorizedGC binding to succeed, got skipped=%v err=%v", skipped, err)
		}

		// Terminal CR with currentNode == verifiedNode is ALSO fenced against unrelated snapshots.
		smCur, _ := dyn.Resource(hibernautGVR).Namespace("ml").Get(ctx, "a2-job", metav1.GetOptions{})
		_ = unstructured.SetNestedField(smCur.Object, "Completed", "status", "phase")
		_ = unstructured.SetNestedField(smCur.Object, "node-a", "status", "currentNode")
		_, _ = dyn.Resource(hibernautGVR).Namespace("ml").UpdateStatus(ctx, smCur, metav1.UpdateOptions{})
		if _, err := ctrl.recordSnapshotGCScoped(ctx, "node-a", internalauth.AgentActionRequest{
			PodNamespace: "ml", HibernautName: "a2-job", PodName: podA.Name, ExpectedPodUID: string(podA.UID),
			SnapshotIDs: []string{"abcd-snap-other-exp"}, DeletedObjects: 1, ReclaimedBytes: 100,
		}); err == nil || !strings.Contains(err.Error(), "forbidden") {
			t.Fatalf("expected Completed CR to fence caller against unrelated snapshots, got %v", err)
		}
	})

	// A3: verifyAcquireRestoreSlotPod requires non-empty PodNamespace/PodName/PodUID, checks Hibernaut-managed,
	// rejects disowned/dead/restored pods, isPodDeadDeletedOrAlreadyRestored checks disowned, and st.Waiters is bounded.
	t.Run("A3_acquireRestoreSlot_validation_disowned_prune_and_bounded_waiters", func(t *testing.T) {
		unmanagedPod := &corev1.Pod{
			ObjectMeta: metav1.ObjectMeta{Name: "unmanaged", Namespace: "ml", UID: "uid-unmanaged"},
			Spec:       corev1.PodSpec{NodeName: "node-1", Containers: []corev1.Container{{Name: "app"}}},
			Status:     corev1.PodStatus{Phase: corev1.PodPending},
		}
		disPreempt := makeJobPod("dis-preempt", "uid-dis-p", "node-1", "slot-job")
		disPreempt.Annotations = map[string]string{workload.AnnotationDisownedOnPreemption: "true", annRestoreFrom: "abcd-snap-dis-p"}
		disReason := makeJobPod("dis-reason", "uid-dis-r", "node-1", "slot-job")
		disReason.Annotations = map[string]string{workload.AnnotationDisownedReason: workload.DisownedReasonStuckPendingRecreate, annRestoreFrom: "abcd-snap-dis-r"}
		alreadyRestored := makeJobPod("already-restored", "uid-rest", "node-1", "slot-job")
		alreadyRestored.Annotations = map[string]string{"hibernaut.gke.io/restored": "true", annRestoreFrom: "abcd-snap-rest"}

		validHolder := makeJobPod("holder-1", "uid-h1", "node-h1", "slot-job")
		validHolder.Annotations = map[string]string{annRestoreFrom: "abcd-snap-h1"}
		validHolder2 := makeJobPod("holder-2", "uid-h2", "node-h2", "slot-job")
		validHolder2.Annotations = map[string]string{annRestoreFrom: "abcd-snap-h2"}
		objs := []runtime.Object{unmanagedPod, disPreempt, disReason, alreadyRestored, validHolder, validHolder2}
		// Create 70 valid pods on node-spam to test per-node cap (64).
		for i := 0; i < 70; i++ {
			sp := makeJobPod(fmt.Sprintf("spam-%d", i), fmt.Sprintf("uid-spam-%d", i), "node-spam", "slot-job")
			sp.Annotations = map[string]string{annRestoreFrom: fmt.Sprintf("abcd-snap-sp-%d", i)}
			objs = append(objs, sp)
		}
		k8s := k8sfake.NewSimpleClientset(objs...)
		ctrl := &Controller{
			clientset:                k8s,
			podNamespace:             "hibernaut-system",
			regionalEgressBudgetGbps: 160,
			estimatedNodeRestoreGbps: 80,
			restoreSlotLeaseTTL:      180 * time.Second,
			nowFn:                    func() time.Time { return curNow },
			log:                      logr.Discard(),
		}

		if !isPodDeadDeletedOrAlreadyRestored(disPreempt, "uid-dis-p") || !isPodDeadDeletedOrAlreadyRestored(disReason, "uid-dis-r") {
			t.Fatal("expected isPodDeadDeletedOrAlreadyRestored to return true for disowned pods")
		}

		badReqs := []workload.RestoreSlotRequest{
			// Eliminated podName == "" bypass!
			{AgentActionRequest: internalauth.AgentActionRequest{PodNamespace: "ml", PodName: "", SnapshotID: "abcd-s1"}, PodUID: "uid-x"},
			{AgentActionRequest: internalauth.AgentActionRequest{PodNamespace: "", PodName: "holder-1", SnapshotID: "abcd-s1"}, PodUID: "uid-h1"},
			{AgentActionRequest: internalauth.AgentActionRequest{PodNamespace: "ml", PodName: "holder-1", SnapshotID: "abcd-s1"}, PodUID: ""},
			{AgentActionRequest: internalauth.AgentActionRequest{PodNamespace: "ml", PodName: "holder-1", ExpectedPodUID: "uid-wrong", SnapshotID: "abcd-s1"}, PodUID: "uid-h1"},
			{AgentActionRequest: internalauth.AgentActionRequest{PodNamespace: "ml", PodName: "holder-1", SnapshotID: strings.Repeat("a", 129)}, PodUID: "uid-h1"},
			{AgentActionRequest: internalauth.AgentActionRequest{PodNamespace: "ml", PodName: "unmanaged", SnapshotID: "abcd-s1"}, PodUID: "uid-unmanaged"},
			{AgentActionRequest: internalauth.AgentActionRequest{PodNamespace: "ml", PodName: "dis-preempt", SnapshotID: "abcd-s1"}, PodUID: "uid-dis-p"},
			{AgentActionRequest: internalauth.AgentActionRequest{PodNamespace: "ml", PodName: "dis-reason", SnapshotID: "abcd-s1"}, PodUID: "uid-dis-r"},
			{AgentActionRequest: internalauth.AgentActionRequest{PodNamespace: "ml", PodName: "already-restored", SnapshotID: "abcd-s1"}, PodUID: "uid-rest"},
		}
		for i, br := range badReqs {
			node := "node-1"
			if br.PodName == "holder-1" {
				node = "node-h1"
			}
			resp := ctrl.acquireRestoreSlotScoped(ctx, node, br)
			if resp.Granted || !strings.Contains(resp.Error, "forbidden") {
				t.Fatalf("case %d: expected forbidden for %+v, got %+v", i, br, resp)
			}
		}

		// Stale informer cache bypass check: cache holds a healthy pod, while apiserver has already
		// disowned it. verifyAcquireRestoreSlotPod MUST read live apiserver state and reject!
		stalePod := makeJobPod("stale-cached-pod", "uid-stale-cache", "node-cache", "slot-job")
		stalePod.Annotations = map[string]string{annRestoreFrom: "abcd-snap-cache"}
		staleCacheK8s := k8sfake.NewSimpleClientset(stalePod.DeepCopy())
		cacheFactory := informers.NewSharedInformerFactory(staleCacheK8s, 0)
		cachePodInf := cacheFactory.Core().V1().Pods()
		cacheStop := make(chan struct{})
		cacheFactory.Start(cacheStop)
		cacheFactory.WaitForCacheSync(cacheStop)
		close(cacheStop) // Freeze informer cache at pre-disown snapshot.

		disownedLive := stalePod.DeepCopy()
		disownedLive.Annotations = map[string]string{workload.AnnotationDisownedOnPreemption: "true", annRestoreFrom: "abcd-snap-cache"}
		_, _ = k8s.CoreV1().Pods("ml").Create(ctx, disownedLive, metav1.CreateOptions{})
		ctrl.podLister = cachePodInf.Lister()
		ctrl.podInformerSynced = cachePodInf.Informer().HasSynced
		staleResp := ctrl.acquireRestoreSlotScoped(ctx, "node-cache", workload.RestoreSlotRequest{
			AgentActionRequest: internalauth.AgentActionRequest{PodNamespace: "ml", PodName: stalePod.Name, SnapshotID: "abcd-s1"},
			PodUID:             string(stalePod.UID),
		})
		ctrl.podLister = nil
		ctrl.podInformerSynced = nil
		if staleResp.Granted || !strings.Contains(staleResp.Error, "forbidden") {
			t.Fatalf("expected live apiserver check to reject disowned pod despite stale informer cache, got %+v", staleResp)
		}

		// Fill 160 Gbps budget with 2 valid holders, then enqueue 70 pods from node-spam:
		// Waiters MUST cap at maxRestoreSlotWaitersPerNode (64).
		r1 := ctrl.acquireRestoreSlotScoped(ctx, "node-h1", workload.RestoreSlotRequest{
			AgentActionRequest: internalauth.AgentActionRequest{PodNamespace: "ml", PodName: "holder-1", SnapshotID: "abcd-h1"}, PodUID: "uid-h1", GPUCount: 8,
		})
		r2 := ctrl.acquireRestoreSlotScoped(ctx, "node-h2", workload.RestoreSlotRequest{
			AgentActionRequest: internalauth.AgentActionRequest{PodNamespace: "ml", PodName: "holder-2", SnapshotID: "abcd-h2"}, PodUID: "uid-h2", GPUCount: 8,
		})
		if !r1.Granted || !r2.Granted {
			t.Fatalf("expected both holders granted, got r1=%+v r2=%+v", r1, r2)
		}
		for i := 0; i < 70; i++ {
			rw := ctrl.acquireRestoreSlotScoped(ctx, "node-spam", workload.RestoreSlotRequest{
				AgentActionRequest: internalauth.AgentActionRequest{PodNamespace: "ml", PodName: fmt.Sprintf("spam-%d", i), SnapshotID: fmt.Sprintf("abcd-sp-%d", i)},
				PodUID:             fmt.Sprintf("uid-spam-%d", i),
				GPUCount:           8,
			})
			if rw.Granted || !rw.OK {
				t.Fatalf("expected waiter %d deferred cleanly with OK=true Granted=false, got %+v", i, rw)
			}
		}
		if len(ctrl.restoreSlotWaiters) != maxRestoreSlotWaitersPerNode {
			t.Fatalf("expected waiters capped at per-node max %d, got %d", maxRestoreSlotWaitersPerNode, len(ctrl.restoreSlotWaiters))
		}
		// Total cap check via upsertRestoreSlotWaiter.
		var many []restoreSlotWaiter
		for i := 0; i < maxRestoreSlotWaitersTotal+25; i++ {
			var added bool
			many, added = upsertRestoreSlotWaiter(many, restoreSlotWaiter{
				Key:      fmt.Sprintf("n%d/p%d", i/10, i),
				NodeName: fmt.Sprintf("n%d", i/10),
			})
			if i < maxRestoreSlotWaitersTotal && !added {
				t.Fatalf("expected waiter %d accepted under total cap", i)
			}
			if i >= maxRestoreSlotWaitersTotal && added {
				t.Fatalf("expected waiter %d rejected above total cap %d", i, maxRestoreSlotWaitersTotal)
			}
		}
		if len(many) != maxRestoreSlotWaitersTotal {
			t.Fatalf("expected total waiters capped at %d, got %d", maxRestoreSlotWaitersTotal, len(many))
		}
	})

	// A4: nodeOwnsLivePodForMigration skips deleting/disowned pods, and clearHibernautTriggerAnnotationsScoped
	// rejects Completed/Failed CRs and only consults nodeOwnsLivePodForMigration when curNode=="" && targetNode=="".
	t.Run("A4_clearTriggerAnnotations_and_nodeOwnsLivePod_guards", func(t *testing.T) {
		sm := &unstructured.Unstructured{
			Object: map[string]interface{}{
				"apiVersion": "hibernaut.gke.io/v1alpha1",
				"kind":       "Hibernaut",
				"metadata": map[string]interface{}{
					"name":        "a4-job",
					"namespace":   "ml",
					"annotations": map[string]interface{}{"hibernaut.gke.io/trigger-preemption": "true"},
				},
				"status": map[string]interface{}{
					"phase":       "Running",
					"currentNode": "node-b",
					"targetNode":  "",
				},
			},
		}
		delTS := metav1.NewTime(curNow)
		podLiveA := makeJobPod("a4-pod-a", "uid-a4-a", "node-a", "a4-job")
		podDelC := makeJobPod("a4-pod-c", "uid-a4-c", "node-c", "a4-job")
		podDelC.DeletionTimestamp = &delTS
		podDisD := makeJobPod("a4-pod-d", "uid-a4-d", "node-d", "a4-job")
		podDisD.Annotations = map[string]string{workload.AnnotationDisownedReason: workload.DisownedReasonStuckPendingRecreate}

		k8s := k8sfake.NewSimpleClientset(podLiveA, podDelC, podDisD)
		dyn := dynamicfake.NewSimpleDynamicClientWithCustomListKinds(runtime.NewScheme(), listKinds, sm)
		ctrl := &Controller{clientset: k8s, dynClient: dyn, nowFn: func() time.Time { return curNow }, log: logr.Discard()}

		if ctrl.nodeOwnsLivePodForMigration(ctx, "node-c", "ml", "a4-job", "", "") {
			t.Fatal("expected deleting pod skipped by nodeOwnsLivePodForMigration")
		}
		if ctrl.nodeOwnsLivePodForMigration(ctx, "node-d", "ml", "a4-job", "", "") {
			t.Fatal("expected disowned-reason pod skipped by nodeOwnsLivePodForMigration")
		}
		// While currentNode == "node-b", node-a MUST be rejected even though podLiveA is still on node-a!
		if err := ctrl.clearHibernautTriggerAnnotationsScoped(ctx, "node-a", "ml", "a4-job", []string{"hibernaut.gke.io/trigger-preemption"}); err == nil || !strings.Contains(err.Error(), "forbidden") {
			t.Fatalf("expected node-a forbidden while currentNode=node-b, got %v", err)
		}
		// Terminal Completed / Failed CRs MUST be rejected even for currentNode == "node-b".
		for _, termPhase := range []string{"Completed", "Failed"} {
			curSM, _ := dyn.Resource(hibernautGVR).Namespace("ml").Get(ctx, "a4-job", metav1.GetOptions{})
			_ = unstructured.SetNestedField(curSM.Object, termPhase, "status", "phase")
			_, _ = dyn.Resource(hibernautGVR).Namespace("ml").UpdateStatus(ctx, curSM, metav1.UpdateOptions{})
			if err := ctrl.clearHibernautTriggerAnnotationsScoped(ctx, "node-b", "ml", "a4-job", []string{"hibernaut.gke.io/trigger-preemption"}); err == nil || !strings.Contains(err.Error(), "forbidden") {
				t.Fatalf("expected forbidden for terminal CR phase=%s, got %v", termPhase, err)
			}
		}
	})

	// A5: claimRestoreTargetScoped rejects Completed/Failed CR, rejects AnnotationDisownedReason != "",
	// and restricts terminating-pod claims strictly to valid preemption-capture cases.
	t.Run("A5_claimRestoreTarget_terminal_disowned_and_terminating_guards", func(t *testing.T) {
		job := &batchv1.Job{ObjectMeta: metav1.ObjectMeta{Name: "a5-job", Namespace: "ml", UID: "uid-job-a5-job"}}
		delTS := metav1.NewTime(curNow)
		podTerm := makeJobPod("a5-pod-term", "uid-a5-term", "node-a", "a5-job")
		podTerm.DeletionTimestamp = &delTS
		podDisReason := makeJobPod("a5-pod-dis", "uid-a5-dis", "node-a", "a5-job")
		podDisReason.Annotations = map[string]string{workload.AnnotationDisownedReason: workload.DisownedReasonStuckPendingRecreate}
		podLive := makeJobPod("a5-pod-live", "uid-a5-live", "node-a", "a5-job")

		sm := &unstructured.Unstructured{
			Object: map[string]interface{}{
				"apiVersion": "hibernaut.gke.io/v1alpha1",
				"kind":       "Hibernaut",
				"metadata":   map[string]interface{}{"name": "a5-job", "namespace": "ml", "uid": "uid-sm-a5"},
				"spec":       map[string]interface{}{"workloadKind": workload.KindJob, "workloadName": "a5-job"},
				"status":     map[string]interface{}{"phase": "Completed"},
			},
		}
		k8s := k8sfake.NewSimpleClientset(job, podTerm, podDisReason)
		dyn := dynamicfake.NewSimpleDynamicClientWithCustomListKinds(runtime.NewScheme(), listKinds, sm)
		ctrl := &Controller{clientset: k8s, dynClient: dyn, nowFn: func() time.Time { return curNow }, log: logr.Discard()}

		// DisownedReason pod rejected immediately.
		if _, err := ctrl.claimRestoreTargetScoped(ctx, "node-a", "ml", podDisReason.Name, string(podDisReason.UID), "a5-job"); err == nil || !strings.Contains(err.Error(), "forbidden") {
			t.Fatalf("expected AnnotationDisownedReason pod forbidden, got %v", err)
		}

		// Live pod on Completed / Failed CR rejected.
		_, _ = k8s.CoreV1().Pods("ml").Create(ctx, podLive, metav1.CreateOptions{})
		for _, termPhase := range []string{"Completed", "Failed"} {
			cur, _ := dyn.Resource(hibernautGVR).Namespace("ml").Get(ctx, "a5-job", metav1.GetOptions{})
			_ = unstructured.SetNestedField(cur.Object, termPhase, "status", "phase")
			_, _ = dyn.Resource(hibernautGVR).Namespace("ml").UpdateStatus(ctx, cur, metav1.UpdateOptions{})
			if _, err := ctrl.claimRestoreTargetScoped(ctx, "node-a", "ml", podLive.Name, string(podLive.UID), "a5-job"); err == nil || !strings.Contains(err.Error(), "forbidden") {
				t.Fatalf("expected live pod claim forbidden on phase=%s, got %v", termPhase, err)
			}
		}
		_ = k8s.CoreV1().Pods("ml").Delete(ctx, podLive.Name, metav1.DeleteOptions{})

		// Terminating pod rejected in Migrating, Migrating (ColdRestart), Suspended, Restoring, Failed, Completed,
		// and in Pending when lastSnapshotID != "" (non-Hop-1).
		for _, badPhase := range []string{"Migrating", "Migrating (ColdRestart)", "Suspended", "Restoring", "Failed", "Completed"} {
			cur, _ := dyn.Resource(hibernautGVR).Namespace("ml").Get(ctx, "a5-job", metav1.GetOptions{})
			_ = unstructured.SetNestedMap(cur.Object, map[string]interface{}{
				"phase":       badPhase,
				"currentNode": "",
				"targetNode":  "node-a",
			}, "status")
			_, _ = dyn.Resource(hibernautGVR).Namespace("ml").UpdateStatus(ctx, cur, metav1.UpdateOptions{})
			if _, err := ctrl.claimRestoreTargetScoped(ctx, "node-a", "ml", podTerm.Name, string(podTerm.UID), "a5-job"); err == nil || !strings.Contains(err.Error(), "forbidden") {
				t.Fatalf("expected terminating pod claim forbidden in phase=%s, got %v", badPhase, err)
			}
		}
		cur, _ := dyn.Resource(hibernautGVR).Namespace("ml").Get(ctx, "a5-job", metav1.GetOptions{})
		_ = unstructured.SetNestedMap(cur.Object, map[string]interface{}{
			"phase":          "Pending",
			"lastSnapshotID": "abcd-prior-snap",
		}, "status")
		_, _ = dyn.Resource(hibernautGVR).Namespace("ml").UpdateStatus(ctx, cur, metav1.UpdateOptions{})
		if _, err := ctrl.claimRestoreTargetScoped(ctx, "node-a", "ml", podTerm.Name, string(podTerm.UID), "a5-job"); err == nil || !strings.Contains(err.Error(), "forbidden") {
			t.Fatalf("expected terminating pod claim forbidden in Pending with non-empty lastSnapshotID, got %v", err)
		}

		// Permitted: terminating pod matching status.activePodUID with empty currentNode.
		cur, _ = dyn.Resource(hibernautGVR).Namespace("ml").Get(ctx, "a5-job", metav1.GetOptions{})
		_ = unstructured.SetNestedMap(cur.Object, map[string]interface{}{
			"phase":        "Running",
			"activePod":    podTerm.Name,
			"activePodUID": string(podTerm.UID),
		}, "status")
		_, _ = dyn.Resource(hibernautGVR).Namespace("ml").UpdateStatus(ctx, cur, metav1.UpdateOptions{})
		if skipped, err := ctrl.claimRestoreTargetScoped(ctx, "node-a", "ml", podTerm.Name, string(podTerm.UID), "a5-job"); err != nil || skipped {
			t.Fatalf("expected terminating activePod claim to succeed, got skipped=%v err=%v", skipped, err)
		}
	})

	// A6: disownPodScoped rejects PodSucceeded, isNodeFencedOnHibernaut & persistAuthorizedGCOnHibernautWithClient
	// block terminal CRs, and disownPodScoped with empty currentNode/targetNode never harvests sm's other snapshots.
	t.Run("A6_disownPod_PodSucceeded_terminal_fence_and_no_empty_node_harvest", func(t *testing.T) {
		podSucc := makeJobPod("a6-pod-succ", "uid-a6-succ", "node-a", "a6-job")
		podSucc.Status.Phase = corev1.PodSucceeded

		podStale := makeJobPod("a6-pod-stale", "uid-a6-stale", "node-a", "a6-job")
		podStale.Annotations = map[string]string{annRestoreFrom: "abcd-snap-own-stale"}

		podSuperseded := makeJobPod("a6-pod-super", "uid-a6-super", "node-c", "a6-job")
		podSuperseded.Annotations = map[string]string{annRestoreFrom: "abcd-snap-own-super"}

		initA6Auth, _ := json.Marshal(persistedGCAuthState{
			KnownIDs: []string{"abcd-snap-own-stale"},
		})
		sm := &unstructured.Unstructured{
			Object: map[string]interface{}{
				"apiVersion": "hibernaut.gke.io/v1alpha1",
				"kind":       "Hibernaut",
				"metadata": map[string]interface{}{
					"name":      "a6-job",
					"namespace": "ml",
					"uid":       "uid-sm-a6",
					"annotations": map[string]interface{}{
						annExpiredSnapshotID: "abcd-snap-secret-exp",
						annAuthorizedGC:      string(initA6Auth),
					},
				},
				"spec": map[string]interface{}{"workloadKind": workload.KindJob, "workloadName": "a6-job"},
				"status": map[string]interface{}{
					"phase":              "Migrating",
					"currentNode":        "",
					"targetNode":         "",
					"lastSnapshotID":     "abcd-snap-secret-last",
					"previousSnapshotID": "abcd-snap-secret-prev",
				},
			},
		}
		k8s := k8sfake.NewSimpleClientset(podSucc, podStale, podSuperseded)
		dyn := dynamicfake.NewSimpleDynamicClientWithCustomListKinds(runtime.NewScheme(), listKinds, sm)
		ctrl := &Controller{clientset: k8s, dynClient: dyn, nowFn: func() time.Time { return curNow }, log: logr.Discard()}

		// 1. PodSucceeded immediately forbidden with OwnerReferences untouched (both disownPodScoped
		// and direct deleteFixedIdentityPodScoped!).
		if _, err := ctrl.disownPodScoped(ctx, "node-a", "ml", podSucc.Name, string(podSucc.UID), false); err == nil || !strings.Contains(err.Error(), "forbidden") {
			t.Fatalf("expected PodSucceeded disown forbidden, got %v", err)
		}
		gotSucc, _ := k8s.CoreV1().Pods("ml").Get(ctx, podSucc.Name, metav1.GetOptions{})
		if len(gotSucc.OwnerReferences) == 0 {
			t.Fatal("PodSucceeded OwnerReferences were stripped despite forbidden")
		}
		fixedSucc := &corev1.Pod{
			ObjectMeta: metav1.ObjectMeta{
				Name:      "a6-sts-0",
				Namespace: "ml",
				UID:       "uid-a6-sts-0",
				Labels:    map[string]string{workload.LabelEnabled: "true"},
				Annotations: map[string]string{
					workload.AnnotationAllowStatefulSet: "true",
				},
				OwnerReferences: []metav1.OwnerReference{{
					APIVersion:         "apps/v1",
					Kind:               "StatefulSet",
					Name:               "a6-sts",
					UID:                "uid-sts-a6",
					Controller:         ptr.To(true),
					BlockOwnerDeletion: ptr.To(true),
				}},
			},
			Spec:   corev1.PodSpec{NodeName: "node-a", Containers: []corev1.Container{{Name: "trainer"}}},
			Status: corev1.PodStatus{Phase: corev1.PodSucceeded},
		}
		_, _ = k8s.CoreV1().Pods("ml").Create(ctx, fixedSucc, metav1.CreateOptions{})
		if _, err := ctrl.deleteFixedIdentityPodScoped(ctx, "node-a", "ml", fixedSucc.Name, string(fixedSucc.UID)); err == nil || !strings.Contains(err.Error(), "forbidden") {
			t.Fatalf("expected direct deleteFixedIdentityPodScoped on PodSucceeded forbidden, got %v", err)
		}
		if _, gErr := k8s.CoreV1().Pods("ml").Get(ctx, fixedSucc.Name, metav1.GetOptions{}); gErr != nil {
			t.Fatalf("expected PodSucceeded FixedPodIdentity pod to remain intact, got %v", gErr)
		}

		// 2. Empty currentNode/targetNode binds ONLY restoreSnapID, NEVER sm's other snapshots!
		if _, err := ctrl.disownPodScoped(ctx, "node-a", "ml", podStale.Name, string(podStale.UID), false); err != nil {
			t.Fatalf("disownPodScoped(podStale): %v", err)
		}
		gotSM, _ := dyn.Resource(hibernautGVR).Namespace("ml").Get(ctx, "a6-job", metav1.GetOptions{})
		st := parsePersistedGCAuthState(gotSM.GetAnnotations()[annAuthorizedGC], curNow.Unix())
		entryA := st.Nodes["node-a"]
		if !slices.Contains(entryA.SnapshotIDs, "abcd-snap-own-stale") {
			t.Fatalf("expected node-a bound to its own restoreSnapID, got %+v", entryA.SnapshotIDs)
		}
		for _, secret := range []string{"abcd-snap-secret-last", "abcd-snap-secret-prev", "abcd-snap-secret-exp"} {
			if slices.Contains(entryA.SnapshotIDs, secret) {
				t.Fatalf("disownPodScoped with empty currentNode/targetNode harvested secret snapshot %q: %+v", secret, entryA.SnapshotIDs)
			}
		}

		// 3. Superseded pod (status.activePodUID != pod.UID) binds NOTHING even for its own restoreSnapID.
		_ = unstructured.SetNestedField(gotSM.Object, "other-active-pod", "status", "activePod")
		_ = unstructured.SetNestedField(gotSM.Object, "uid-other-active", "status", "activePodUID")
		_, _ = dyn.Resource(hibernautGVR).Namespace("ml").UpdateStatus(ctx, gotSM, metav1.UpdateOptions{})
		if _, err := ctrl.disownPodScoped(ctx, "node-c", "ml", podSuperseded.Name, string(podSuperseded.UID), false); err != nil {
			t.Fatalf("disownPodScoped(podSuperseded): %v", err)
		}
		gotSM2, _ := dyn.Resource(hibernautGVR).Namespace("ml").Get(ctx, "a6-job", metav1.GetOptions{})
		st2 := parsePersistedGCAuthState(gotSM2.GetAnnotations()[annAuthorizedGC], curNow.Unix())
		if _, hasC := st2.Nodes["node-c"]; hasC {
			t.Fatalf("superseded pod on node-c should not bind GC auth, got %+v", st2.Nodes["node-c"])
		}

		// 4. Terminal Completed/Failed CR fenced in isNodeFencedOnHibernaut and skipped in persistAuthorizedGCOnHibernautWithClient.
		for _, termPhase := range []string{"Completed", "Failed"} {
			curSM, _ := dyn.Resource(hibernautGVR).Namespace("ml").Get(ctx, "a6-job", metav1.GetOptions{})
			_ = unstructured.SetNestedField(curSM.Object, termPhase, "status", "phase")
			_ = unstructured.SetNestedField(curSM.Object, "node-term", "status", "currentNode")
			_, _ = dyn.Resource(hibernautGVR).Namespace("ml").UpdateStatus(ctx, curSM, metav1.UpdateOptions{})
			if !ctrl.isNodeFencedOnHibernaut(ctx, dyn, "ml", "a6-job", "node-term") {
				t.Fatalf("expected isNodeFencedOnHibernaut=true for phase=%s", termPhase)
			}
			ctrl.persistAuthorizedGCOnHibernautWithClient(ctx, dyn, "ml", "a6-job", "node-term", "abcd-snap-term-new")
			ctrl.persistAuthorizedGCOnHibernautWithClient(ctx, dyn, "ml", "a6-job", "", "abcd-snap-term-known")
			afterTerm, _ := dyn.Resource(hibernautGVR).Namespace("ml").Get(ctx, "a6-job", metav1.GetOptions{})
			stTerm := parsePersistedGCAuthState(afterTerm.GetAnnotations()[annAuthorizedGC], curNow.Unix())
			if _, hasTerm := stTerm.Nodes["node-term"]; hasTerm {
				t.Fatalf("persistAuthorizedGCOnHibernautWithClient bound node-term on terminal phase=%s", termPhase)
			}
			if !slices.Contains(stTerm.KnownIDs, "abcd-snap-term-known") {
				t.Fatalf("expected controller-side verifiedNode==\"\" call on terminal phase=%s to still record KnownIDs, got %+v", termPhase, stTerm.KnownIDs)
			}
		}
	})

	// A7: syncScheduledTargetNode terminal/disowned/unrestored-placeholder guards, curTarget >10m GC refresh,
	// pruneFallbackSnapshotIfZeroOnResume unrestored-placeholder refusal + dynClient refreshed return.
	t.Run("A7_syncScheduledTargetNode_targetNode_refresh_and_pruneFallback_guards", func(t *testing.T) {
		var now atomic.Value
		now.Store(curNow)

		// 1. Terminal CR returns immediately with 0 UpdateStatus calls.
		smDone := &unstructured.Unstructured{
			Object: map[string]interface{}{
				"apiVersion": "hibernaut.gke.io/v1alpha1",
				"kind":       "Hibernaut",
				"metadata":   map[string]interface{}{"name": "a7-done", "namespace": "ml", "uid": "uid-a7-done"},
				"spec":       map[string]interface{}{"workloadKind": workload.KindJob, "workloadName": "a7-done"},
				"status":     map[string]interface{}{"phase": "Failed"},
			},
		}
		podDone := makeJobPod("a7-done-0", "uid-a7-done-0", "node-1", "a7-done")
		dynDone := dynamicfake.NewSimpleDynamicClientWithCustomListKinds(runtime.NewScheme(), listKinds, smDone)
		var doneUpdates atomic.Int32
		dynDone.PrependReactor("update", "hibernauts", func(k8stesting.Action) (bool, runtime.Object, error) {
			doneUpdates.Add(1)
			return false, nil, nil
		})
		ctrlDone := &Controller{
			clientset: k8sfake.NewSimpleClientset(podDone),
			dynClient: dynDone,
			nowFn:     func() time.Time { return now.Load().(time.Time) },
			log:       logr.Discard(),
		}
		ctrlDone.syncScheduledTargetNode(ctx, smDone, desiredMigration{Namespace: "ml", Name: "a7-done", WorkloadKind: workload.KindJob})
		if doneUpdates.Load() != 0 {
			t.Fatalf("expected 0 updates on terminal Failed CR in syncScheduledTargetNode, got %d", doneUpdates.Load())
		}

		// 2. AnnotationDisownedReason pod skipped; unrestored placeholder does NOT sync activePodUID while Resumed
		// and does NOT allow pruneFallbackSnapshotIfZeroOnResume!
		healthyNode := &corev1.Node{
			ObjectMeta: metav1.ObjectMeta{Name: "node-resumed"},
			Status:     corev1.NodeStatus{Conditions: []corev1.NodeCondition{{Type: corev1.NodeReady, Status: corev1.ConditionTrue}}},
		}
		unrestoredPlaceholder := makeJobPod("a7-sts-0", "uid-new-placeholder", "node-resumed", "a7-resumed")
		unrestoredPlaceholder.Annotations = map[string]string{annRestoreFrom: "abcd-snap-keep"}
		unrestoredPlaceholder.Status = corev1.PodStatus{
			Phase:             corev1.PodRunning,
			ContainerStatuses: []corev1.ContainerStatus{{Name: "trainer", Ready: true}},
		}
		disownedReasonPod := makeJobPod("a7-sts-dis", "uid-dis-reason-a7", "node-other", "a7-resumed")
		disownedReasonPod.CreationTimestamp = metav1.NewTime(curNow.Add(time.Minute))
		disownedReasonPod.Annotations = map[string]string{workload.AnnotationDisownedReason: workload.DisownedReasonStuckPendingRecreate}

		smResumed := &unstructured.Unstructured{
			Object: map[string]interface{}{
				"apiVersion": "hibernaut.gke.io/v1alpha1",
				"kind":       "Hibernaut",
				"metadata": map[string]interface{}{
					"name":        "a7-resumed",
					"namespace":   "ml",
					"uid":         "uid-a7-resumed",
					"annotations": map[string]interface{}{workload.AnnotationMaxFallbackSnapshots: "0"},
				},
				"spec": map[string]interface{}{"workloadKind": workload.KindStatefulSet, "workloadName": "a7-sts"},
				"status": map[string]interface{}{
					"phase":          "Resumed",
					"activePod":      "a7-sts-0",
					"activePodUID":   "",
					"currentNode":    "node-resumed",
					"targetNode":     "node-resumed",
					"lastSnapshotID": "abcd-snap-keep",
				},
			},
		}
		srvRes, _, _ := newMockStorageServerForControllerTests(t)
		defer srvRes.Close()
		gcsRes := newTestGCSClientForController(t, srvRes.URL, "a7-resumed-bkt")
		dynRes := dynamicfake.NewSimpleDynamicClientWithCustomListKinds(runtime.NewScheme(), listKinds, smResumed)
		k8sRes := k8sfake.NewSimpleClientset(healthyNode, unrestoredPlaceholder, disownedReasonPod)
		ctrlRes := &Controller{
			clientset:  k8sRes,
			dynClient:  dynRes,
			gcsClient:  gcsRes,
			storageURI: "gs://a7-resumed-bkt/hibernaut",
			nowFn:      func() time.Time { return now.Load().(time.Time) },
			log:        logr.Discard(),
		}
		dmRes := desiredMigration{
			Namespace:   "ml",
			Name:        "a7-resumed",
			LogicalKey:  "ml/a7-resumed",
			Annotations: map[string]string{workload.AnnotationMaxFallbackSnapshots: "0"},
		}
		outSync := ctrlRes.syncScheduledTargetNode(ctx, smResumed, dmRes)
		if gotUID, _, _ := unstructured.NestedString(outSync.Object, "status", "activePodUID"); gotUID != "" {
			t.Fatalf("expected unrestored placeholder NOT to populate activePodUID while Resumed, got %q", gotUID)
		}
		if gotTarget, _, _ := unstructured.NestedString(outSync.Object, "status", "targetNode"); gotTarget != "node-resumed" {
			t.Fatalf("expected disowned-reason pod skipped (targetNode staying node-resumed), got %q", gotTarget)
		}
		outPrune := ctrlRes.pruneFallbackSnapshotIfZeroOnResume(ctx, outSync, dmRes)
		if gotLast, _, _ := unstructured.NestedString(outPrune.Object, "status", "lastSnapshotID"); gotLast != "abcd-snap-keep" {
			t.Fatalf("expected pruneFallbackSnapshotIfZeroOnResume to refuse pruning on unrestored placeholder, got lastSnapshotID=%q", gotLast)
		}

		// Once restored="true" is stamped, pruneFallbackSnapshotIfZeroOnResume prunes AND returns refreshed SM with annAuthorizedGC!
		unrestoredPlaceholder.Annotations["hibernaut.gke.io/restored"] = "true"
		_, _ = k8sRes.CoreV1().Pods("ml").Update(ctx, unrestoredPlaceholder, metav1.UpdateOptions{})
		outPruned := ctrlRes.pruneFallbackSnapshotIfZeroOnResume(ctx, outSync, dmRes)
		if gotLast, _, _ := unstructured.NestedString(outPruned.Object, "status", "lastSnapshotID"); gotLast != "" {
			t.Fatalf("expected restored pod to prune lastSnapshotID, got %q", gotLast)
		}
		if !strings.Contains(outPruned.GetAnnotations()[annAuthorizedGC], "abcd-snap-keep") {
			t.Fatalf("expected pruneFallbackSnapshotIfZeroOnResume to return refreshed SM carrying annAuthorizedGC, got %q", outPruned.GetAnnotations()[annAuthorizedGC])
		}

		// 3. >10m slow image pull with curCurrent=="" and curTarget=="node-pull" refreshes Nodes["node-pull"]!
		initAuth, _ := json.Marshal(persistedGCAuthState{
			Nodes: map[string]persistedNodeGCAuth{
				"node-pull": {ExpiresUnix: curNow.Add(10 * time.Minute).Unix(), SnapshotIDs: []string{"abcd-snap-pull"}},
			},
			KnownIDs: []string{"abcd-snap-pull"},
		})
		smPull := &unstructured.Unstructured{
			Object: map[string]interface{}{
				"apiVersion": "hibernaut.gke.io/v1alpha1",
				"kind":       "Hibernaut",
				"metadata": map[string]interface{}{
					"name":        "a7-pull",
					"namespace":   "ml",
					"uid":         "uid-a7-pull",
					"annotations": map[string]interface{}{annAuthorizedGC: string(initAuth)},
				},
				"spec": map[string]interface{}{"workloadKind": workload.KindJob, "workloadName": "a7-pull"},
				"status": map[string]interface{}{
					"phase":          "Migrating",
					"currentNode":    "",
					"targetNode":     "node-pull",
					"activePod":      "a7-pull-pod",
					"activePodUID":   "uid-a7-pull-pod",
					"lastSnapshotID": "abcd-snap-pull",
				},
			},
		}
		podPull := makeJobPod("a7-pull-pod", "uid-a7-pull-pod", "node-pull", "a7-pull")
		podPull.Status.Phase = corev1.PodPending
		dynPull := dynamicfake.NewSimpleDynamicClientWithCustomListKinds(runtime.NewScheme(), listKinds, smPull)
		ctrlPull := &Controller{
			clientset: k8sfake.NewSimpleClientset(podPull),
			dynClient: dynPull,
			nowFn:     func() time.Time { return now.Load().(time.Time) },
			log:       logr.Discard(),
		}
		now.Store(curNow.Add(6 * time.Minute))
		refreshedPull := ctrlPull.syncScheduledTargetNode(ctx, smPull, desiredMigration{Namespace: "ml", Name: "a7-pull", WorkloadKind: workload.KindJob})
		stPull := parsePersistedGCAuthState(refreshedPull.GetAnnotations()[annAuthorizedGC], curNow.Add(6*time.Minute).Unix())
		if entry, ok := stPull.Nodes["node-pull"]; !ok || entry.ExpiresUnix <= curNow.Add(10*time.Minute).Unix() {
			t.Fatalf("expected curCurrent==\"\" curTarget==node-pull GC lease refreshed past +10m during slow image pull, got %+v", entry)
		}
	})
}

func TestPostCompletedKindPodAtomicityAndHydration(t *testing.T) {
	ctx := context.Background()
	curNow := time.Date(2026, 11, 27, 17, 0, 0, 0, time.UTC)
	allListKinds := map[schema.GroupVersionResource]string{
		hibernautGVR:              "HibernautList",
		jobSetGVR:                 "JobSetList",
		pyTorchJobGVR:             "PyTorchJobList",
		kueueWorkloadV1Beta2GVR:   "WorkloadList",
		kueueWorkloadV1Beta1GVR:   "WorkloadList",
		kueueLocalQueueV1Beta2GVR: "LocalQueueList",
		kueueLocalQueueV1Beta1GVR: "LocalQueueList",
	}

	makeRun2Pod := func(name, uid string) *corev1.Pod {
		return &corev1.Pod{
			ObjectMeta: metav1.ObjectMeta{
				Name:              name,
				Namespace:         "ml",
				UID:               types.UID(uid),
				CreationTimestamp: metav1.NewTime(curNow),
				Labels: map[string]string{
					workload.LabelEnabled: "true",
				},
				Annotations: map[string]string{
					workload.AnnotationWorkloadKey: "b-key",
					"hibernaut.gke.io/injected":    "true",
				},
			},
			Spec: corev1.PodSpec{
				NodeName: "node-2",
				Containers: []corev1.Container{{
					Name:      "trainer",
					Image:     "pytorch:v2",
					Resources: corev1.ResourceRequirements{Limits: corev1.ResourceList{"nvidia.com/gpu": resource.MustParse("1")}},
				}},
			},
			Status: corev1.PodStatus{Phase: corev1.PodRunning},
		}
	}

	// B1: Step 1 GC deletes Run 1 WorkloadState using Run 1's CR spec.logicalKey (validatedCRLogicalKey).
	t.Run("B1_step1_gc_uses_run1_cr_logicalKey", func(t *testing.T) {
		srv, objs, _ := newMockStorageServerForControllerTests(t)
		defer srv.Close()
		gcsCli := newTestGCSClientForController(t, srv.URL, "b1-bkt")
		if err := gcsCli.SaveWorkloadState(ctx, gcsstore.WorkloadState{
			Namespace:      "ml",
			LogicalKey:     "ml/run1-old-logical-key",
			HibernautUID:   "uid-sm-b1",
			LastSnapshotID: "abcd-snap-b1-r1",
			SnapshotBucket: "b1-bkt",
			Phase:          "Completed",
			UpdatedAt:      curNow.Add(-time.Minute),
		}); err != nil {
			t.Fatalf("seed Run 1 WorkloadState: %v", err)
		}
		pod2 := makeRun2Pod("b1-pod-r2", "uid-b1-r2")
		target, _ := workload.ResolvePodTarget(pod2)
		sm := &unstructured.Unstructured{
			Object: map[string]interface{}{
				"apiVersion": "hibernaut.gke.io/v1alpha1",
				"kind":       "Hibernaut",
				"metadata": map[string]interface{}{
					"name":       target.HibernautName,
					"namespace":  "ml",
					"uid":        "uid-sm-b1",
					"finalizers": []interface{}{gcFinalizer},
				},
				"spec": map[string]interface{}{
					"workloadKind":        workload.KindPod,
					"workloadName":        pod2.Name,
					"jobName":             pod2.Name,
					"logicalKey":          "ml/run1-old-logical-key",
					"explicitWorkloadKey": true,
				},
				"status": map[string]interface{}{
					"phase":          "Completed",
					"gcCleanedUp":    false,
					"lastSnapshotID": "abcd-snap-b1-r1",
					"snapshotBucket": "b1-bkt",
				},
			},
		}
		dyn := dynamicfake.NewSimpleDynamicClientWithCustomListKinds(runtime.NewScheme(), allListKinds, sm)
		ctrl := &Controller{
			clientset:  k8sfake.NewSimpleClientset(pod2),
			dynClient:  dyn,
			gcsClient:  gcsCli,
			storageURI: "gs://b1-bkt/hibernaut",
			nowFn:      func() time.Time { return curNow },
			log:        logr.Discard(),
		}
		ctrl.reconcileWorkloads(ctx)
		if st, err := gcsCli.LoadWorkloadState(ctx, "ml/run1-old-logical-key"); err != nil {
			t.Fatalf("LoadWorkloadState unexpected error: %v", err)
		} else if st != nil {
			t.Fatalf("expected Step 1 GC to delete Run 1 WorkloadState using CR spec.logicalKey ml/run1-old-logical-key, still got %+v", st)
		}
		_ = objs
	})

	// B2: immutableSpecChanged recreates CR when workloadKind, OwnerReferences, explicitWorkloadKey (false->true),
	// or storagePVC differ.
	t.Run("B2_immutableSpecChanged_expanded_triggers_recreate", func(t *testing.T) {
		pod2 := makeRun2Pod("b2-pod-r2", "uid-b2-r2")
		target, _ := workload.ResolvePodTarget(pod2)
		wantFP := workload.ComputePodSpecFingerprint(workload.KindPod, &pod2.Spec)

		baseSM := func(uid string) *unstructured.Unstructured {
			return &unstructured.Unstructured{
				Object: map[string]interface{}{
					"apiVersion": "hibernaut.gke.io/v1alpha1",
					"kind":       "Hibernaut",
					"metadata": map[string]interface{}{
						"name":       target.HibernautName,
						"namespace":  "ml",
						"uid":        uid,
						"finalizers": []interface{}{gcFinalizer},
					},
					"spec": map[string]interface{}{
						"workloadKind":        workload.KindPod,
						"workloadName":        pod2.Name,
						"jobName":             pod2.Name,
						"logicalKey":          target.LogicalKey,
						"storagePVC":          "gs://new-bkt/hibernaut",
						"explicitWorkloadKey": true,
						"specFingerprint":     wantFP,
					},
					"status": map[string]interface{}{
						"phase":       "Completed",
						"gcCleanedUp": true,
					},
				},
			}
		}

		cases := []struct {
			name   string
			mutate func(*unstructured.Unstructured)
		}{
			{
				name: "workloadKind_changed",
				mutate: func(u *unstructured.Unstructured) {
					_ = unstructured.SetNestedField(u.Object, workload.KindJob, "spec", "workloadKind")
				},
			},
			{
				name: "ownerReferences_present",
				mutate: func(u *unstructured.Unstructured) {
					u.SetOwnerReferences([]metav1.OwnerReference{{
						APIVersion: "batch/v1", Kind: "Job", Name: "old-job", UID: "uid-old-job",
					}})
				},
			},
			{
				name: "explicitWorkloadKey_false_to_true",
				mutate: func(u *unstructured.Unstructured) {
					_ = unstructured.SetNestedField(u.Object, false, "spec", "explicitWorkloadKey")
				},
			},
			{
				name: "storagePVC_changed",
				mutate: func(u *unstructured.Unstructured) {
					_ = unstructured.SetNestedField(u.Object, "gs://old-bkt/hibernaut", "spec", "storagePVC")
				},
			},
		}
		for _, tc := range cases {
			t.Run(tc.name, func(t *testing.T) {
				oldUID := "uid-old-" + tc.name
				sm := baseSM(oldUID)
				tc.mutate(sm)
				dyn := dynamicfake.NewSimpleDynamicClientWithCustomListKinds(runtime.NewScheme(), allListKinds, sm)
				var deleted atomic.Bool
				dyn.PrependReactor("delete", "hibernauts", func(k8stesting.Action) (bool, runtime.Object, error) {
					deleted.Store(true)
					return false, nil, nil
				})
				ctrl := &Controller{
					clientset:  k8sfake.NewSimpleClientset(pod2),
					dynClient:  dyn,
					storageURI: "gs://new-bkt/hibernaut",
					nowFn:      func() time.Time { return curNow },
					log:        logr.Discard(),
				}
				ctrl.reconcileWorkloads(ctx)
				if !deleted.Load() {
					t.Fatalf("%s: expected immutableSpecChanged to delete and recreate CR, but Delete was not called", tc.name)
				}
				recreated, err := dyn.Resource(hibernautGVR).Namespace("ml").Get(ctx, target.HibernautName, metav1.GetOptions{})
				if err != nil {
					t.Fatalf("%s: get recreated CR: %v", tc.name, err)
				}
				if string(recreated.GetUID()) == oldUID {
					t.Fatalf("%s: expected new CR (not old UID %q)", tc.name, oldUID)
				}
				if len(recreated.GetOwnerReferences()) != 0 {
					t.Fatalf("%s: expected recreated KindPod CR to have 0 OwnerReferences, got %v", tc.name, recreated.GetOwnerReferences())
				}
			})
		}
	})

	// B3: In-place reset cleans Run 1 metadata/labels/annotations (including kueue.x-k8s.io/* labels & annotations,
	// hibernaut.gke.io/* labels & annotations, annOwnerUID, annAuthorizedGC, annRecordedGCSnapshots, annExpiredSnapshotID)
	// BEFORE UpdateStatus, failing closed if metadata Update fails; regular sync also strips stale annOwnerUID.
	t.Run("B3_inplace_reset_atomic_metadata_before_status_and_stale_ownerUID_cleanup", func(t *testing.T) {
		pod2 := makeRun2Pod("b3-pod-r2", "uid-b3-r2")
		target, _ := workload.ResolvePodTarget(pod2)
		wantFP := workload.ComputePodSpecFingerprint(workload.KindPod, &pod2.Spec)

		sm := &unstructured.Unstructured{
			Object: map[string]interface{}{
				"apiVersion": "hibernaut.gke.io/v1alpha1",
				"kind":       "Hibernaut",
				"metadata": map[string]interface{}{
					"name":       target.HibernautName,
					"namespace":  "ml",
					"uid":        "uid-sm-b3",
					"finalizers": []interface{}{gcFinalizer},
					"labels": map[string]interface{}{
						"user-keep-label":            "yes",
						"hibernaut.gke.io/stale-lbl": "run1",
						"kueue.x-k8s.io/queue-name":  "old-lq",
					},
					"annotations": map[string]interface{}{
						"user-keep-ann":                "yes",
						annOwnerUID:                    "uid-stale-owner",
						annAuthorizedGC:                `{"nodes":{"node-1":{"exp":9999999999,"snaps":["abcd-snap-r1"]}}}`,
						annRecordedGCSnapshots:         "abcd-snap-r1",
						annExpiredSnapshotID:           "abcd-snap-r1-exp",
						"hibernaut.gke.io/stale-ann":   "run1",
						"kueue.x-k8s.io/old-kueue-ann": "run1",
					},
				},
				"spec": map[string]interface{}{
					"workloadKind":        workload.KindPod,
					"workloadName":        pod2.Name,
					"jobName":             pod2.Name,
					"logicalKey":          target.LogicalKey,
					"explicitWorkloadKey": true,
					"specFingerprint":     wantFP,
				},
				"status": map[string]interface{}{
					"phase":       "Completed",
					"gcCleanedUp": true,
				},
			},
		}

		var failMetaUpdate atomic.Bool
		var callOrder []string
		failMetaUpdate.Store(true)
		dyn := dynamicfake.NewSimpleDynamicClientWithCustomListKinds(runtime.NewScheme(), allListKinds, sm)
		dyn.PrependReactor("update", "hibernauts", func(action k8stesting.Action) (bool, runtime.Object, error) {
			if action.GetSubresource() == "" {
				callOrder = append(callOrder, "meta")
				if failMetaUpdate.Load() {
					return true, nil, apierrors.NewInternalError(errors.New("injected metadata update error"))
				}
				return false, nil, nil
			}
			callOrder = append(callOrder, "status")
			return false, nil, nil
		})
		ctrl := &Controller{
			clientset: k8sfake.NewSimpleClientset(pod2),
			dynClient: dyn,
			nowFn:     func() time.Time { return curNow },
			log:       logr.Discard(),
		}

		// Pass 1: metadata Update fails -> MUST fail closed (0 status updates, stays Completed).
		ctrl.reconcileWorkloads(ctx)
		if slices.Contains(callOrder, "status") {
			t.Fatalf("expected 0 status updates when metadata cleanup Update failed, got order=%v", callOrder)
		}
		stillDone, _ := dyn.Resource(hibernautGVR).Namespace("ml").Get(ctx, target.HibernautName, metav1.GetOptions{})
		if ph, _, _ := unstructured.NestedString(stillDone.Object, "status", "phase"); ph != "Completed" {
			t.Fatalf("expected CR to remain Completed on metadata cleanup failure, got %q", ph)
		}

		// Pass 2: metadata Update succeeds -> MUST run meta BEFORE status, strip all Run 1 labels/annotations,
		// preserve user labels/annotations, and transition to Pending.
		callOrder = nil
		failMetaUpdate.Store(false)
		ctrl.reconcileWorkloads(ctx)
		if len(callOrder) < 2 || callOrder[0] != "meta" || callOrder[1] != "status" {
			t.Fatalf("expected metadata Update strictly before UpdateStatus, got order=%v", callOrder)
		}
		after, _ := dyn.Resource(hibernautGVR).Namespace("ml").Get(ctx, target.HibernautName, metav1.GetOptions{})
		if after.GetLabels()["user-keep-label"] != "yes" ||
			after.GetLabels()["hibernaut.gke.io/stale-lbl"] != "" ||
			after.GetLabels()["kueue.x-k8s.io/queue-name"] != "" {
			t.Fatalf("unexpected labels after in-place reset: %v", after.GetLabels())
		}
		for _, stripped := range []string{annOwnerUID, annRecordedGCSnapshots, annExpiredSnapshotID, "hibernaut.gke.io/stale-ann", "kueue.x-k8s.io/old-kueue-ann"} {
			if after.GetAnnotations()[stripped] != "" {
				t.Fatalf("expected annotation %s stripped on in-place reset, got %q", stripped, after.GetAnnotations()[stripped])
			}
		}
		if after.GetAnnotations()["user-keep-ann"] != "yes" {
			t.Fatalf("expected non-Hibernaut user annotation preserved, got %v", after.GetAnnotations())
		}
		if strings.Contains(after.GetAnnotations()[annAuthorizedGC], "abcd-snap-r1") {
			t.Fatalf("expected Run 1 annAuthorizedGC stripped, got %q", after.GetAnnotations()[annAuthorizedGC])
		}

		// Regular sync (non-reset Pending CR) MUST also strip stale annOwnerUID when wantOwnerUIDAnn == "".
		staleCopy := after.DeepCopy()
		anns := staleCopy.GetAnnotations()
		anns[annOwnerUID] = "uid-stale-later"
		staleCopy.SetAnnotations(anns)
		_, _ = dyn.Resource(hibernautGVR).Namespace("ml").Update(ctx, staleCopy, metav1.UpdateOptions{})
		ctrl.reconcileWorkloads(ctx)
		cleaned, _ := dyn.Resource(hibernautGVR).Namespace("ml").Get(ctx, target.HibernautName, metav1.GetOptions{})
		if cleaned.GetAnnotations()[annOwnerUID] != "" {
			t.Fatalf("expected regular reconcile sync to delete stale annOwnerUID on ownerless KindPod, got %q", cleaned.GetAnnotations()[annOwnerUID])
		}

		// Conflict retry guard: if another writer concurrently transitions the CR out of Completed
		// into an active Running Run 2 with fresh annAuthorizedGC, metadata cleanup 409 Conflict MUST
		// abort without stripping Run 2's annAuthorizedGC or resetting phase back to Pending!
		smRace := sm.DeepCopy()
		smRace.SetResourceVersion("1")
		dynRace := dynamicfake.NewSimpleDynamicClientWithCustomListKinds(runtime.NewScheme(), allListKinds, smRace)
		var injectedConflict atomic.Bool
		dynRace.PrependReactor("update", "hibernauts", func(action k8stesting.Action) (bool, runtime.Object, error) {
			if action.GetSubresource() == "" && injectedConflict.CompareAndSwap(false, true) {
				// Simulate another replica completing the reset and starting Run 2 before our Update.
				obj, _ := dynRace.Tracker().Get(hibernautGVR, "ml", target.HibernautName)
				live := obj.(*unstructured.Unstructured).DeepCopy()
				liveAnns := live.GetAnnotations()
				liveAnns[annAuthorizedGC] = `{"nodes":{"node-2":{"exp":9999999999,"snaps":["abcd-snap-run2"]}}}`
				live.SetAnnotations(liveAnns)
				_ = unstructured.SetNestedField(live.Object, "Running", "status", "phase")
				_ = unstructured.SetNestedField(live.Object, false, "status", "gcCleanedUp")
				_ = dynRace.Tracker().Update(hibernautGVR, live, "ml")
				return true, nil, apierrors.NewConflict(schema.GroupResource{Group: "hibernaut.gke.io", Resource: "hibernauts"}, target.HibernautName, errors.New("concurrent reset"))
			}
			return false, nil, nil
		})
		ctrlRace := &Controller{
			clientset: k8sfake.NewSimpleClientset(pod2),
			dynClient: dynRace,
			nowFn:     func() time.Time { return curNow },
			log:       logr.Discard(),
		}
		ctrlRace.reconcileWorkloads(ctx)
		afterRace, _ := dynRace.Resource(hibernautGVR).Namespace("ml").Get(ctx, target.HibernautName, metav1.GetOptions{})
		if ph, _, _ := unstructured.NestedString(afterRace.Object, "status", "phase"); ph != "Running" {
			t.Fatalf("expected concurrent Run 2 phase Running preserved after 409 conflict, got %q", ph)
		}
		if !strings.Contains(afterRace.GetAnnotations()[annAuthorizedGC], "abcd-snap-run2") {
			t.Fatalf("expected concurrent Run 2 annAuthorizedGC preserved after 409 conflict, got %q", afterRace.GetAnnotations()[annAuthorizedGC])
		}
	})

	// B4: resetStaleHibernautForRecreatedWorkload passes skipStateHydration = !preserve (matching dry-run).
	t.Run("B4_resetStaleHibernaut_skips_hydration_when_not_preserving", func(t *testing.T) {
		var mediaLoadCalls atomic.Int32
		srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			// deleteOwnedWorkloadState checks metadata via GET without alt=media (returns 404 = already deleted).
			// Hydration calls LoadWorkloadState which downloads via GET ?alt=media.
			if r.Method == http.MethodGet && strings.Contains(r.URL.Path, "state.json") && r.URL.Query().Get("alt") == "media" {
				mediaLoadCalls.Add(1)
				http.Error(w, "unexpected hydration GET alt=media when !preserve", http.StatusServiceUnavailable)
				return
			}
			w.WriteHeader(http.StatusNotFound)
		}))
		defer srv.Close()
		gcsCli := newTestGCSClientForController(t, srv.URL, "b4-bkt")

		job := &batchv1.Job{ObjectMeta: metav1.ObjectMeta{Name: "b4-job", Namespace: "ml", UID: "uid-b4-run2"}}
		pod := &corev1.Pod{
			ObjectMeta: metav1.ObjectMeta{
				Name:      "b4-job-0",
				Namespace: "ml",
				UID:       "uid-b4-pod-2",
				Labels:    map[string]string{workload.LabelEnabled: "true", "batch.kubernetes.io/job-name": "b4-job"},
				OwnerReferences: []metav1.OwnerReference{{
					APIVersion: "batch/v1", Kind: "Job", Name: "b4-job", UID: "uid-b4-run2", Controller: ptr.To(true), BlockOwnerDeletion: ptr.To(true),
				}},
			},
			Spec: corev1.PodSpec{Containers: []corev1.Container{{
				Name:  "trainer",
				Image: "pytorch:v2",
				Resources: corev1.ResourceRequirements{
					Limits: corev1.ResourceList{corev1.ResourceName("nvidia.com/gpu"): resource.MustParse("1")},
				},
			}}},
		}
		target, _ := workload.ResolvePodTarget(pod)
		staleCompletedSM := &unstructured.Unstructured{
			Object: map[string]interface{}{
				"apiVersion": "hibernaut.gke.io/v1alpha1",
				"kind":       "Hibernaut",
				"metadata": map[string]interface{}{
					"name":       target.HibernautName,
					"namespace":  "ml",
					"uid":        "uid-sm-b4-old",
					"finalizers": []interface{}{gcFinalizer},
				},
				"spec": map[string]interface{}{
					"workloadKind": workload.KindJob,
					"workloadName": "b4-job",
					"logicalKey":   "ml/b4-job",
				},
				"status": map[string]interface{}{
					"phase":       "Completed",
					"gcCleanedUp": true,
				},
			},
		}
		dyn := dynamicfake.NewSimpleDynamicClientWithCustomListKinds(runtime.NewScheme(), allListKinds, staleCompletedSM)
		ctrl := &Controller{
			clientset:        k8sfake.NewSimpleClientset(job, pod),
			webhookClientset: k8sfake.NewSimpleClientset(job, pod),
			dynClient:        dyn,
			webhookDynClient: dyn,
			gcsClient:        gcsCli,
			storageURI:       "gs://b4-bkt/hibernaut",
			nowFn:            func() time.Time { return curNow },
			log:              logr.Discard(),
		}

		// Because staleCompletedSM has preserve==false, resetStaleHibernautForRecreatedWorkload MUST pass
		// skipStateHydration=true and succeed with 0 GCS state.json hydration Load calls (matching dry-run)!
		recreated, err := ctrl.resetStaleHibernautForRecreatedWorkload(ctx, staleCompletedSM, target, pod, false)
		if err != nil || recreated == nil {
			t.Fatalf("expected resetStaleHibernautForRecreatedWorkload to skip GCS hydration when !preserve, got sm=%v err=%v", recreated, err)
		}
		if mediaLoadCalls.Load() != 0 {
			t.Fatalf("expected 0 GCS WorkloadState hydration Load calls when !preserve, got %d", mediaLoadCalls.Load())
		}
	})

	// D3: HIBERNAUT_FAILED_SNAPSHOT_TTL_HOURS="0" disables failed-snapshot TTL consistently on
	// controller (matching agent's isAgentWithinFailedSnapshotTTL), while Go durations and empty
	// defaults also behave consistently.
	t.Run("D3_parseFailedSnapshotTTLEnv_zero_and_duration_parity", func(t *testing.T) {
		t.Setenv("HIBERNAUT_FAILED_SNAPSHOT_TTL_HOURS", "0")
		if got := parseFailedSnapshotTTLEnv(); got != 0 {
			t.Fatalf("expected HIBERNAUT_FAILED_SNAPSHOT_TTL_HOURS=0 to return 0, got %s", got)
		}
		t.Setenv("HIBERNAUT_FAILED_SNAPSHOT_TTL_HOURS", "0s")
		if got := parseFailedSnapshotTTLEnv(); got != 0 {
			t.Fatalf("expected HIBERNAUT_FAILED_SNAPSHOT_TTL_HOURS=0s to return 0, got %s", got)
		}
		t.Setenv("HIBERNAUT_FAILED_SNAPSHOT_TTL_HOURS", "2h")
		if got := parseFailedSnapshotTTLEnv(); got != 2*time.Hour {
			t.Fatalf("expected HIBERNAUT_FAILED_SNAPSHOT_TTL_HOURS=2h to return 2h, got %s", got)
		}
		t.Setenv("HIBERNAUT_FAILED_SNAPSHOT_TTL_HOURS", "")
		if got := parseFailedSnapshotTTLEnv(); got != defaultFailedSnapshotTTL {
			t.Fatalf("expected empty HIBERNAUT_FAILED_SNAPSHOT_TTL_HOURS to return %s, got %s", defaultFailedSnapshotTTL, got)
		}
	})
}
