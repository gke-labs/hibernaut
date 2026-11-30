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
	"errors"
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
	k8sfake "k8s.io/client-go/kubernetes/fake"
	k8stesting "k8s.io/client-go/testing"
	"k8s.io/utils/ptr"

	"github.com/GoogleCloudPlatform/gke-hibernaut/pkg/internalauth"
	"github.com/GoogleCloudPlatform/gke-hibernaut/pkg/workload"
)

func TestV012Round16Workgroup1SecurityHAAndResetParity(t *testing.T) {
	ctx := context.Background()
	curNow := time.Date(2026, 11, 27, 19, 0, 0, 0, time.UTC)
	allListKinds := map[schema.GroupVersionResource]string{
		hibernautGVR:              "HibernautList",
		jobSetGVR:                 "JobSetList",
		pyTorchJobGVR:             "PyTorchJobList",
		kueueWorkloadV1Beta2GVR:   "WorkloadList",
		kueueWorkloadV1Beta1GVR:   "WorkloadList",
		kueueLocalQueueV1Beta2GVR: "LocalQueueList",
		kueueLocalQueueV1Beta1GVR: "LocalQueueList",
	}

	makeJobPod := func(name, uid, node, jobName string) *corev1.Pod {
		return &corev1.Pod{
			ObjectMeta: metav1.ObjectMeta{
				Name:              name,
				Namespace:         "ml",
				UID:               types.UID(uid),
				CreationTimestamp: metav1.NewTime(curNow),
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

	makeControllerlessPod := func(name, uid, node, key string, restartPolicy corev1.RestartPolicy) *corev1.Pod {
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
					workload.AnnotationWorkloadKey: key,
					"hibernaut.gke.io/injected":    "true",
				},
			},
			Spec: corev1.PodSpec{
				NodeName:      node,
				RestartPolicy: restartPolicy,
				Containers: []corev1.Container{{
					Name:  "trainer",
					Image: "pytorch:v2",
					Resources: corev1.ResourceRequirements{
						Limits: corev1.ResourceList{"nvidia.com/gpu": resource.MustParse("1")},
					},
				}},
			},
			Status: corev1.PodStatus{Phase: corev1.PodRunning},
		}
	}

	makeReadyNode := func(name string) *corev1.Node {
		return &corev1.Node{
			ObjectMeta: metav1.ObjectMeta{Name: name},
			Status:     corev1.NodeStatus{Conditions: []corev1.NodeCondition{{Type: corev1.NodeReady, Status: corev1.ConditionTrue}}},
		}
	}

	// 1A: recordSnapshotGCScoped rejects unmanaged pods, departing pods without persisted binding,
	// active restoreTargetSnapshotID / activeRestoreSnapshotID, and Phase 2 retry after in-place Run 2 reset.
	t.Run("1A_recordSnapshotGC_managed_activeRestore_and_phase2_reset_guard", func(t *testing.T) {
		sm := &unstructured.Unstructured{
			Object: map[string]interface{}{
				"apiVersion": "hibernaut.gke.io/v1alpha1",
				"kind":       "Hibernaut",
				"metadata": map[string]interface{}{
					"name":      "gc1a-job",
					"namespace": "ml",
					"uid":       "uid-gc1a",
					"annotations": map[string]interface{}{
						annExpiredSnapshotID: "abcd-snap-evicted",
					},
				},
				"spec": map[string]interface{}{"workloadKind": workload.KindJob, "workloadName": "gc1a-job"},
				"status": map[string]interface{}{
					"phase":                   "Restoring",
					"currentNode":             "node-active",
					"targetNode":              "",
					"activePod":               "gc1a-pod-active",
					"activePodUID":            "uid-gc1a-active",
					"lastSnapshotID":          "abcd-snap-last",
					"restoreTargetSnapshotID": "abcd-snap-rtgt",
					"activeRestoreSnapshotID": "abcd-snap-actrest",
				},
			},
		}
		podBypassed := makeJobPod("gc1a-pod-bypass", "uid-gc1a-bypass", "node-bypass", "gc1a-job")
		podBypassed.Annotations = map[string]string{
			workload.AnnotationBypassed: "true",
			annRestoreFrom:              "abcd-snap-bypass-own",
		}
		podActive := makeJobPod("gc1a-pod-active", "uid-gc1a-active", "node-active", "gc1a-job")
		podActive.Annotations = map[string]string{annRestoreFrom: "abcd-snap-evicted"}

		k8s := k8sfake.NewSimpleClientset(podBypassed, podActive)
		dyn := dynamicfake.NewSimpleDynamicClientWithCustomListKinds(runtime.NewScheme(), allListKinds, sm)
		ctrl := &Controller{
			clientset: k8s,
			dynClient: dyn,
			nowFn:     func() time.Time { return curNow },
			log:       logr.Discard(),
		}

		// Bypassed/unmanaged pod cannot be verifiedLivePod or authorize GC.
		if _, err := ctrl.recordSnapshotGCScoped(ctx, "node-bypass", internalauth.AgentActionRequest{
			PodNamespace: "ml", HibernautName: "gc1a-job", PodName: podBypassed.Name, ExpectedPodUID: string(podBypassed.UID),
			SnapshotIDs: []string{"abcd-snap-bypass-own"}, DeletedObjects: 1, ReclaimedBytes: 100,
		}); err == nil || !strings.Contains(err.Error(), "forbidden") {
			t.Fatalf("expected bypassed/unmanaged pod forbidden in recordSnapshotGCScoped, got %v", err)
		}

		// Active restoreTargetSnapshotID and activeRestoreSnapshotID MUST be rejected even for active holder node.
		for _, activeID := range []string{"abcd-snap-rtgt", "abcd-snap-actrest"} {
			if _, err := ctrl.recordSnapshotGCScoped(ctx, "node-active", internalauth.AgentActionRequest{
				PodNamespace: "ml", HibernautName: "gc1a-job", PodName: podActive.Name, ExpectedPodUID: string(podActive.UID),
				SnapshotIDs: []string{activeID}, DeletedObjects: 1, ReclaimedBytes: 100,
			}); err == nil || !strings.Contains(err.Error(), "currently active") {
				t.Fatalf("expected active snapshot %q forbidden, got %v", activeID, err)
			}
		}

		// Phase 2 conflict retry: simulate in-place Run 2 reset wiping annRecordedGCSnapshots and
		// resetting gcDeletedSnapshots / gcReclaimedBytes to 0 before Phase 2 retry runs.
		var statusAttempts atomic.Int32
		dyn.PrependReactor("update", "hibernauts", func(action k8stesting.Action) (bool, runtime.Object, error) {
			if action.GetSubresource() != "status" {
				return false, nil, nil
			}
			if statusAttempts.Add(1) == 1 {
				obj, _ := dyn.Tracker().Get(hibernautGVR, "ml", "gc1a-job")
				live := obj.(*unstructured.Unstructured).DeepCopy()
				anns := live.GetAnnotations()
				delete(anns, annRecordedGCSnapshots)
				live.SetAnnotations(anns)
				_ = unstructured.SetNestedField(live.Object, "Pending", "status", "phase")
				_ = unstructured.SetNestedField(live.Object, int64(0), "status", "gcDeletedSnapshots")
				_ = unstructured.SetNestedField(live.Object, int64(0), "status", "gcReclaimedBytes")
				_ = unstructured.SetNestedField(live.Object, "Run 2 reset", "status", "message")
				_ = dyn.Tracker().Update(hibernautGVR, live, "ml")
				return true, nil, apierrors.NewConflict(schema.GroupResource{Group: "hibernaut.gke.io", Resource: "hibernauts"}, "gc1a-job", errors.New("concurrent reset"))
			}
			return false, nil, nil
		})
		if skipped, err := ctrl.recordSnapshotGCScoped(ctx, "node-active", internalauth.AgentActionRequest{
			PodNamespace: "ml", HibernautName: "gc1a-job", PodName: podActive.Name, ExpectedPodUID: string(podActive.UID),
			SnapshotIDs: []string{"abcd-snap-evicted"}, DeletedObjects: 5, ReclaimedBytes: 4096,
		}); err != nil || skipped {
			t.Fatalf("expected Phase 2 conflict retry after Run 2 reset to exit cleanly, got skipped=%v err=%v", skipped, err)
		}
		if statusAttempts.Load() != 1 {
			t.Fatalf("expected Phase 2 NOT to retry UpdateStatus once reservedID disappeared from annRecordedGCSnapshots, got %d status attempts", statusAttempts.Load())
		}
		afterReset, _ := dyn.Resource(hibernautGVR).Namespace("ml").Get(ctx, "gc1a-job", metav1.GetOptions{})
		if gotDel, _, _ := unstructured.NestedInt64(afterReset.Object, "status", "gcDeletedSnapshots"); gotDel != 0 {
			t.Fatalf("Run 1 GC stats leaked into Run 2 gcDeletedSnapshots=%d", gotDel)
		}
		if gotBytes, _, _ := unstructured.NestedInt64(afterReset.Object, "status", "gcReclaimedBytes"); gotBytes != 0 {
			t.Fatalf("Run 1 GC stats leaked into Run 2 gcReclaimedBytes=%d", gotBytes)
		}
	})

	// 1B: verifyAcquireRestoreSlotPod & isPodDeadDeletedOrAlreadyRestored require annRestoreFrom != "",
	// allow N-1 rollback snapshotID != annRestoreFrom, and reject Completed/Failed Hibernaut CRs.
	t.Run("1B_restoreSlot_requires_restoreFrom_allows_rollback_and_blocks_terminal_CR", func(t *testing.T) {
		coldPod := makeJobPod("slot1b-cold", "uid-slot1b-cold", "node-1", "slot1b-job")
		rollbackPod := makeJobPod("slot1b-rb", "uid-slot1b-rb", "node-1", "slot1b-job")
		rollbackPod.Annotations = map[string]string{annRestoreFrom: "abcd-snap-n"}

		sm := &unstructured.Unstructured{
			Object: map[string]interface{}{
				"apiVersion": "hibernaut.gke.io/v1alpha1",
				"kind":       "Hibernaut",
				"metadata":   map[string]interface{}{"name": "slot1b-job", "namespace": "ml"},
				"spec":       map[string]interface{}{"workloadKind": workload.KindJob, "workloadName": "slot1b-job"},
				"status":     map[string]interface{}{"phase": "Migrating"},
			},
		}
		k8s := k8sfake.NewSimpleClientset(coldPod, rollbackPod)
		dyn := dynamicfake.NewSimpleDynamicClientWithCustomListKinds(runtime.NewScheme(), allListKinds, sm)
		ctrl := &Controller{
			clientset:                k8s,
			dynClient:                dyn,
			podNamespace:             "hibernaut-system",
			regionalEgressBudgetGbps: 200,
			estimatedNodeRestoreGbps: 80,
			restoreSlotLeaseTTL:      180 * time.Second,
			nowFn:                    func() time.Time { return curNow },
			log:                      logr.Discard(),
		}

		if !isPodDeadDeletedOrAlreadyRestored(coldPod, string(coldPod.UID)) {
			t.Fatal("expected cold-start pod without annRestoreFrom to be pruned by isPodDeadDeletedOrAlreadyRestored")
		}
		coldResp := ctrl.acquireRestoreSlotScoped(ctx, "node-1", workload.RestoreSlotRequest{
			AgentActionRequest: internalauth.AgentActionRequest{PodNamespace: "ml", PodName: coldPod.Name, SnapshotID: "abcd-snap-n"},
			PodUID:             string(coldPod.UID), GPUCount: 8,
		})
		if coldResp.Granted || !strings.Contains(coldResp.Error, "forbidden") {
			t.Fatalf("expected cold-start pod without annRestoreFrom forbidden, got %+v", coldResp)
		}

		// N-1 rollback: req.SnapshotID differs from pod's annRestoreFrom, MUST still be granted!
		rbResp := ctrl.acquireRestoreSlotScoped(ctx, "node-1", workload.RestoreSlotRequest{
			AgentActionRequest: internalauth.AgentActionRequest{PodNamespace: "ml", PodName: rollbackPod.Name, SnapshotID: "ef01-snap-n-minus-1"},
			PodUID:             string(rollbackPod.UID), GPUCount: 8,
		})
		if !rbResp.Granted {
			t.Fatalf("expected N-1 rollback restore slot granted, got %+v", rbResp)
		}

		// Terminal Completed / Failed CR MUST reject acquireRestoreSlotScoped!
		for _, termPhase := range []string{"Completed", "Failed"} {
			curSM, _ := dyn.Resource(hibernautGVR).Namespace("ml").Get(ctx, "slot1b-job", metav1.GetOptions{})
			_ = unstructured.SetNestedField(curSM.Object, termPhase, "status", "phase")
			_, _ = dyn.Resource(hibernautGVR).Namespace("ml").UpdateStatus(ctx, curSM, metav1.UpdateOptions{})
			termResp := ctrl.acquireRestoreSlotScoped(ctx, "node-1", workload.RestoreSlotRequest{
				AgentActionRequest: internalauth.AgentActionRequest{PodNamespace: "ml", PodName: rollbackPod.Name, SnapshotID: "abcd-snap-n"},
				PodUID:             string(rollbackPod.UID), GPUCount: 8,
			})
			if termResp.Granted || !strings.Contains(termResp.Error, "forbidden") {
				t.Fatalf("expected terminal phase=%s to reject restore slot, got %+v", termPhase, termResp)
			}
		}

		// Transient non-NotFound Hibernaut Get errors MUST fail closed (never grant slot).
		dynErr := dynamicfake.NewSimpleDynamicClientWithCustomListKinds(runtime.NewScheme(), allListKinds)
		dynErr.PrependReactor("get", "hibernauts", func(k8stesting.Action) (bool, runtime.Object, error) {
			return true, nil, apierrors.NewInternalError(errors.New("apiserver transient error"))
		})
		ctrl.dynClient = dynErr
		errResp := ctrl.acquireRestoreSlotScoped(ctx, "node-1", workload.RestoreSlotRequest{
			AgentActionRequest: internalauth.AgentActionRequest{PodNamespace: "ml", PodName: rollbackPod.Name, SnapshotID: "abcd-snap-n"},
			PodUID:             string(rollbackPod.UID), GPUCount: 8,
		})
		if errResp.Granted || errResp.Error == "" || strings.Contains(errResp.Error, "forbidden") {
			t.Fatalf("expected transient Hibernaut Get error to fail closed without granting slot, got %+v", errResp)
		}
	})

	// 1C: patchPodAnnotationsScopedWithRestoredCID strict per-action preconditions for
	// ActionMarkPodRestoreDone, ActionClearPodRestoreDone, and ActionMarkPodColdRestarted.
	t.Run("1C_patchPodAnnotations_strict_per_action_preconditions", func(t *testing.T) {
		sm := &unstructured.Unstructured{
			Object: map[string]interface{}{
				"apiVersion": "hibernaut.gke.io/v1alpha1",
				"kind":       "Hibernaut",
				"metadata":   map[string]interface{}{"name": "p1c-job", "namespace": "ml"},
				"spec":       map[string]interface{}{"workloadKind": workload.KindJob, "workloadName": "p1c-job"},
				"status": map[string]interface{}{
					"phase":              "Restoring",
					"currentNode":        "",
					"targetNode":         "",
					"lastSnapshotID":     "abcd-snap-n",
					"previousSnapshotID": "ef01-snap-prev",
				},
			},
		}

		// ActionMarkPodRestoreDone preconditions
		podNoSnap := makeJobPod("p1c-nosnap", "uid-p1c-nosnap", "node-a", "p1c-job")
		podColdAlready := makeJobPod("p1c-cold", "uid-p1c-cold", "node-a", "p1c-job")
		podColdAlready.Annotations = map[string]string{annRestoreFrom: "abcd-snap-n", "hibernaut.gke.io/cold-restarted": "true"}
		podRollback := makeJobPod("p1c-rb", "uid-p1c-rb", "node-a", "p1c-job")
		podRollback.Annotations = map[string]string{annRestoreFrom: "abcd-snap-n"}
		podJobRestored := makeJobPod("p1c-job-rest", "uid-p1c-job-rest", "node-a", "p1c-job")
		podJobRestored.Annotations = map[string]string{annRestoreFrom: "abcd-snap-n", "hibernaut.gke.io/restored": "true"}
		podJobRestored.Status.ContainerStatuses = []corev1.ContainerStatus{{Name: "trainer", RestartCount: 1}}

		// Controllerless KindPod variants for ActionClearPodRestoreDone and ActionMarkPodColdRestarted
		clessLive := makeControllerlessPod("p1c-cless-live", "uid-cless-live", "node-a", "k-1c-cless", corev1.RestartPolicyOnFailure)
		clessLive.Annotations[annRestoreFrom] = "abcd-snap-n"
		clessLive.Annotations["hibernaut.gke.io/restored"] = "true"
		clessLive.Status.ContainerStatuses = []corev1.ContainerStatus{{Name: "trainer", RestartCount: 0}}
		tCless, _ := workload.ResolvePodTarget(clessLive)

		clessNever := makeControllerlessPod("p1c-cless-never", "uid-cless-never", "node-a", "k-1c-cless", corev1.RestartPolicyNever)
		clessNever.Annotations[annRestoreFrom] = "abcd-snap-n"
		clessNever.Annotations["hibernaut.gke.io/restored"] = "true"
		clessNever.Status.ContainerStatuses = []corev1.ContainerStatus{{Name: "trainer", RestartCount: 1}}

		clessEntry := makeControllerlessPod("p1c-cless-entry", "uid-cless-entry", "node-a", "k-1c-cless", corev1.RestartPolicyOnFailure)
		clessEntry.Annotations[annRestoreFrom] = "abcd-snap-n"
		clessEntry.Annotations["hibernaut.gke.io/restored"] = "true"
		clessEntry.Annotations[annEntrypointContainer] = "true"
		clessEntry.Status.ContainerStatuses = []corev1.ContainerStatus{{Name: "trainer", RestartCount: 1}}

		clessExited := makeControllerlessPod("p1c-cless-exited", "uid-cless-exited", "node-a", "k-1c-cless", corev1.RestartPolicyOnFailure)
		clessExited.Annotations[annRestoreFrom] = "abcd-snap-n"
		clessExited.Annotations["hibernaut.gke.io/restored"] = "true"
		clessExited.Status.ContainerStatuses = []corev1.ContainerStatus{{Name: "trainer", RestartCount: 1}}

		smCless := &unstructured.Unstructured{
			Object: map[string]interface{}{
				"apiVersion": "hibernaut.gke.io/v1alpha1",
				"kind":       "Hibernaut",
				"metadata":   map[string]interface{}{"name": tCless.HibernautName, "namespace": "ml"},
				"spec":       map[string]interface{}{"workloadKind": workload.KindPod, "logicalKey": tCless.LogicalKey},
				"status": map[string]interface{}{
					"phase":          "Resumed",
					"currentNode":    "node-a",
					"lastSnapshotID": "abcd-snap-n",
				},
			},
		}

		k8s := k8sfake.NewSimpleClientset(podNoSnap, podColdAlready, podRollback, podJobRestored, clessLive, clessNever, clessEntry, clessExited)
		dyn := dynamicfake.NewSimpleDynamicClientWithCustomListKinds(runtime.NewScheme(), allListKinds, sm, smCless)
		ctrl := &Controller{clientset: k8s, dynClient: dyn, nowFn: func() time.Time { return curNow }, log: logr.Discard()}

		// MarkPodRestoreDone rejects empty liveSnap and cold-restarted="true".
		if _, err := ctrl.patchPodAnnotationsScopedWithRestoredCID(ctx, "node-a", internalauth.ActionMarkPodRestoreDone, "ml", podNoSnap.Name, string(podNoSnap.UID), map[string]string{"hibernaut.gke.io/restored": "true"}, nil, ""); err == nil || !strings.Contains(err.Error(), "forbidden") {
			t.Fatalf("expected ActionMarkPodRestoreDone without liveSnap forbidden, got %v", err)
		}
		if _, err := ctrl.patchPodAnnotationsScopedWithRestoredCID(ctx, "node-a", internalauth.ActionMarkPodRestoreDone, "ml", podColdAlready.Name, string(podColdAlready.UID), map[string]string{"hibernaut.gke.io/restored": "true"}, nil, ""); err == nil || !strings.Contains(err.Error(), "forbidden") {
			t.Fatalf("expected ActionMarkPodRestoreDone on cold-restarted pod forbidden, got %v", err)
		}
		// matchesSM (N-1 rollback) forbidden when curCurrent=="" && curTarget=="".
		if _, err := ctrl.patchPodAnnotationsScopedWithRestoredCID(ctx, "node-a", internalauth.ActionMarkPodRestoreDone, "ml", podRollback.Name, string(podRollback.UID), map[string]string{"hibernaut.gke.io/restored": "true", annRestoreFrom: "ef01-snap-prev"}, nil, ""); err == nil || !strings.Contains(err.Error(), "forbidden") {
			t.Fatalf("expected N-1 rollback matchesSM forbidden when curCurrent==\"\" && curTarget==\"\", got %v", err)
		}
		// MarkPodRestoreDone with empty curCurrent/curTarget matching own liveSnap succeeds WITHOUT persisting GC auth.
		if _, err := ctrl.patchPodAnnotationsScopedWithRestoredCID(ctx, "node-a", internalauth.ActionMarkPodRestoreDone, "ml", podRollback.Name, string(podRollback.UID), map[string]string{"hibernaut.gke.io/restored": "true", annRestoreFrom: "abcd-snap-n"}, nil, ""); err != nil {
			t.Fatalf("expected own liveSnap mark-restore-done to succeed, got %v", err)
		}
		smAfterEmpty, _ := dyn.Resource(hibernautGVR).Namespace("ml").Get(ctx, "p1c-job", metav1.GetOptions{})
		if smAfterEmpty.GetAnnotations()[annAuthorizedGC] != "" {
			t.Fatalf("expected no persistAuthorizedGCOnHibernaut when curCurrent==\"\" && curTarget==\"\", got %q", smAfterEmpty.GetAnnotations()[annAuthorizedGC])
		}
		// Assign currentNode=node-a: already-restored pod STILL cannot adopt wantSnap != liveSnap via matchesSM!
		_ = unstructured.SetNestedField(smAfterEmpty.Object, "node-a", "status", "currentNode")
		_, _ = dyn.Resource(hibernautGVR).Namespace("ml").UpdateStatus(ctx, smAfterEmpty, metav1.UpdateOptions{})
		if _, err := ctrl.patchPodAnnotationsScopedWithRestoredCID(ctx, "node-a", internalauth.ActionMarkPodRestoreDone, "ml", podRollback.Name, string(podRollback.UID), map[string]string{"hibernaut.gke.io/restored": "true", annRestoreFrom: "ef01-snap-prev"}, nil, ""); err == nil || !strings.Contains(err.Error(), "forbidden") {
			t.Fatalf("expected matchesSM forbidden once wasRestored==true, got %v", err)
		}

		// ActionClearPodRestoreDone preconditions
		clearDel := []string{"hibernaut.gke.io/restored", workload.AnnotationRestoredAt, workload.AnnotationRestoredContainer}
		if _, err := ctrl.patchPodAnnotationsScopedWithRestoredCID(ctx, "node-a", internalauth.ActionClearPodRestoreDone, "ml", podJobRestored.Name, string(podJobRestored.UID), nil, clearDel, ""); err == nil || !strings.Contains(err.Error(), "forbidden") {
			t.Fatalf("expected clear-pod-restore-done forbidden for controller-owned Job pod, got %v", err)
		}
		for _, badCless := range []*corev1.Pod{clessLive, clessNever, clessEntry} {
			if _, err := ctrl.patchPodAnnotationsScopedWithRestoredCID(ctx, "node-a", internalauth.ActionClearPodRestoreDone, "ml", badCless.Name, string(badCless.UID), nil, clearDel, ""); err == nil || !strings.Contains(err.Error(), "forbidden") {
				t.Fatalf("expected clear-pod-restore-done forbidden for %s, got %v", badCless.Name, err)
			}
		}
		// Exited non-ENTRYPOINT RestartPolicy=OnFailure controllerless pod succeeds WITHOUT persisting GC auth.
		if _, err := ctrl.patchPodAnnotationsScopedWithRestoredCID(ctx, "node-a", internalauth.ActionClearPodRestoreDone, "ml", clessExited.Name, string(clessExited.UID), nil, clearDel, ""); err != nil {
			t.Fatalf("expected clear-pod-restore-done to succeed for exited controllerless pod, got %v", err)
		}
		smClessAfter, _ := dyn.Resource(hibernautGVR).Namespace("ml").Get(ctx, tCless.HibernautName, metav1.GetOptions{})
		if smClessAfter.GetAnnotations()[annAuthorizedGC] != "" {
			t.Fatalf("ActionClearPodRestoreDone must NEVER call persistAuthorizedGCOnHibernaut, got %q", smClessAfter.GetAnnotations()[annAuthorizedGC])
		}

		// ActionMarkPodColdRestarted preconditions
		coldSet := map[string]string{"hibernaut.gke.io/cold-restarted": "true"}
		coldDel := []string{annRestoreFrom, "hibernaut.gke.io/restored", workload.AnnotationRestoredAt, workload.AnnotationRestoredContainer}
		// Controller-owned restored pod (even exited!) rejected.
		if _, err := ctrl.patchPodAnnotationsScopedWithRestoredCID(ctx, "node-a", internalauth.ActionMarkPodColdRestarted, "ml", podJobRestored.Name, string(podJobRestored.UID), coldSet, coldDel, ""); err == nil || !strings.Contains(err.Error(), "forbidden") {
			t.Fatalf("expected ActionMarkPodColdRestarted forbidden on restored Job pod, got %v", err)
		}
		// Non-exited restored controllerless pod rejected.
		if _, err := ctrl.patchPodAnnotationsScopedWithRestoredCID(ctx, "node-a", internalauth.ActionMarkPodColdRestarted, "ml", clessLive.Name, string(clessLive.UID), coldSet, coldDel, ""); err == nil || !strings.Contains(err.Error(), "forbidden") {
			t.Fatalf("expected ActionMarkPodColdRestarted forbidden on healthy running restored controllerless pod, got %v", err)
		}
		// RestartPolicy=Never and ENTRYPOINT-only restored controllerless pods rejected.
		for _, badCless := range []*corev1.Pod{clessNever, clessEntry} {
			if _, err := ctrl.patchPodAnnotationsScopedWithRestoredCID(ctx, "node-a", internalauth.ActionMarkPodColdRestarted, "ml", badCless.Name, string(badCless.UID), coldSet, coldDel, ""); err == nil || !strings.Contains(err.Error(), "forbidden") {
				t.Fatalf("expected ActionMarkPodColdRestarted forbidden on restored %s, got %v", badCless.Name, err)
			}
		}
		// Healthy restored container #2 with prior RestartCount=1 (rc=1;cid=ctr-2;last=ctr-1) MUST be rejected
		// for BOTH ActionClearPodRestoreDone and ActionMarkPodColdRestarted (cannot spoof exit via prior RestartCount).
		clessHealthyR1 := makeControllerlessPod("p1c-cless-healthy-r1", "uid-cless-healthy-r1", "node-a", "k-1c-cless", corev1.RestartPolicyOnFailure)
		clessHealthyR1.Annotations[annRestoreFrom] = "abcd-snap-n"
		clessHealthyR1.Annotations["hibernaut.gke.io/restored"] = "true"
		clessHealthyR1.Annotations[workload.AnnotationRestoredContainer] = "rc=1;cid=ctr-2;last=ctr-1"
		clessHealthyR1.Status.ContainerStatuses = []corev1.ContainerStatus{{
			Name:         "trainer",
			ContainerID:  "containerd://ctr-2",
			RestartCount: 1,
			State:        corev1.ContainerState{Running: &corev1.ContainerStateRunning{}},
			LastTerminationState: corev1.ContainerState{
				Terminated: &corev1.ContainerStateTerminated{ExitCode: 1, ContainerID: "containerd://ctr-1"},
			},
		}}
		_, _ = k8s.CoreV1().Pods("ml").Create(ctx, clessHealthyR1, metav1.CreateOptions{})
		if _, err := ctrl.patchPodAnnotationsScopedWithRestoredCID(ctx, "node-a", internalauth.ActionClearPodRestoreDone, "ml", clessHealthyR1.Name, string(clessHealthyR1.UID), nil, clearDel, ""); err == nil || !strings.Contains(err.Error(), "forbidden") {
			t.Fatalf("expected ActionClearPodRestoreDone forbidden on healthy restored container #2 (rc=1;cid=ctr-2), got %v", err)
		}
		if _, err := ctrl.patchPodAnnotationsScopedWithRestoredCID(ctx, "node-a", internalauth.ActionMarkPodColdRestarted, "ml", clessHealthyR1.Name, string(clessHealthyR1.UID), coldSet, coldDel, ""); err == nil || !strings.Contains(err.Error(), "forbidden") {
			t.Fatalf("expected ActionMarkPodColdRestarted forbidden on healthy restored container #2 (rc=1;cid=ctr-2), got %v", err)
		}
		// Clean exit (ExitCode=0) on restored container MUST also be rejected for both actions.
		clessExit0 := makeControllerlessPod("p1c-cless-exit0", "uid-cless-exit0", "node-a", "k-1c-cless", corev1.RestartPolicyAlways)
		clessExit0.Annotations[annRestoreFrom] = "abcd-snap-n"
		clessExit0.Annotations["hibernaut.gke.io/restored"] = "true"
		clessExit0.Annotations[workload.AnnotationRestoredContainer] = "rc=0;cid=ctr-1"
		clessExit0.Status.ContainerStatuses = []corev1.ContainerStatus{{
			Name:        "trainer",
			ContainerID: "containerd://ctr-1",
			State:       corev1.ContainerState{Terminated: &corev1.ContainerStateTerminated{ExitCode: 0, ContainerID: "containerd://ctr-1"}},
		}}
		_, _ = k8s.CoreV1().Pods("ml").Create(ctx, clessExit0, metav1.CreateOptions{})
		if _, err := ctrl.patchPodAnnotationsScopedWithRestoredCID(ctx, "node-a", internalauth.ActionClearPodRestoreDone, "ml", clessExit0.Name, string(clessExit0.UID), nil, clearDel, ""); err == nil || !strings.Contains(err.Error(), "forbidden") {
			t.Fatalf("expected ActionClearPodRestoreDone forbidden on ExitCode=0 container, got %v", err)
		}
		if _, err := ctrl.patchPodAnnotationsScopedWithRestoredCID(ctx, "node-a", internalauth.ActionMarkPodColdRestarted, "ml", clessExit0.Name, string(clessExit0.UID), coldSet, coldDel, ""); err == nil || !strings.Contains(err.Error(), "forbidden") {
			t.Fatalf("expected ActionMarkPodColdRestarted forbidden on ExitCode=0 container, got %v", err)
		}
		// Once container #2 genuinely exits non-zero (restarted to ctr-3, RestartCount=2, lastTerm=ctr-2),
		// ActionMarkPodColdRestarted succeeds cleanly.
		clessHealthyR1.Status.ContainerStatuses = []corev1.ContainerStatus{{
			Name:         "trainer",
			ContainerID:  "containerd://ctr-3",
			RestartCount: 2,
			State:        corev1.ContainerState{Running: &corev1.ContainerStateRunning{}},
			LastTerminationState: corev1.ContainerState{
				Terminated: &corev1.ContainerStateTerminated{ExitCode: 1, ContainerID: "containerd://ctr-2"},
			},
		}}
		_, _ = k8s.CoreV1().Pods("ml").Update(ctx, clessHealthyR1, metav1.UpdateOptions{})
		if _, err := ctrl.patchPodAnnotationsScopedWithRestoredCID(ctx, "node-a", internalauth.ActionMarkPodColdRestarted, "ml", clessHealthyR1.Name, string(clessHealthyR1.UID), coldSet, coldDel, ""); err != nil {
			t.Fatalf("expected ActionMarkPodColdRestarted to succeed once ctr-2 genuinely crashed into ctr-3, got %v", err)
		}
		// Exited restartable non-ENTRYPOINT controllerless pod (prepareControllerlessInPlaceColdRestart flow) succeeds.
		clessColdOK := makeControllerlessPod("p1c-cless-cold-ok", "uid-cless-cold-ok", "node-a", "k-1c-cless", corev1.RestartPolicyOnFailure)
		clessColdOK.Annotations[annRestoreFrom] = "abcd-snap-n"
		clessColdOK.Annotations["hibernaut.gke.io/restored"] = "true"
		clessColdOK.Status.ContainerStatuses = []corev1.ContainerStatus{{Name: "trainer", RestartCount: 1}}
		_, _ = k8s.CoreV1().Pods("ml").Create(ctx, clessColdOK, metav1.CreateOptions{})
		if _, err := ctrl.patchPodAnnotationsScopedWithRestoredCID(ctx, "node-a", internalauth.ActionMarkPodColdRestarted, "ml", clessColdOK.Name, string(clessColdOK.UID), coldSet, coldDel, ""); err != nil {
			t.Fatalf("expected ActionMarkPodColdRestarted to succeed for exited restartable non-ENTRYPOINT controllerless pod, got %v", err)
		}
		// Unrestored pod with curCurrent=="" && curTarget=="" succeeds WITHOUT persisting GC auth.
		podColdOK := makeJobPod("p1c-cold-ok", "uid-p1c-cold-ok", "node-a", "p1c-job")
		podColdOK.Annotations = map[string]string{annRestoreFrom: "abcd-snap-n"}
		_, _ = k8s.CoreV1().Pods("ml").Create(ctx, podColdOK, metav1.CreateOptions{})
		smEmptyNode, _ := dyn.Resource(hibernautGVR).Namespace("ml").Get(ctx, "p1c-job", metav1.GetOptions{})
		_ = unstructured.SetNestedField(smEmptyNode.Object, "", "status", "currentNode")
		_, _ = dyn.Resource(hibernautGVR).Namespace("ml").UpdateStatus(ctx, smEmptyNode, metav1.UpdateOptions{})
		if _, err := ctrl.patchPodAnnotationsScopedWithRestoredCID(ctx, "node-a", internalauth.ActionMarkPodColdRestarted, "ml", podColdOK.Name, string(podColdOK.UID), coldSet, coldDel, ""); err != nil {
			t.Fatalf("expected ActionMarkPodColdRestarted to succeed when curCurrent==\"\" && curTarget==\"\", got %v", err)
		}
		smAfterCold, _ := dyn.Resource(hibernautGVR).Namespace("ml").Get(ctx, "p1c-job", metav1.GetOptions{})
		if smAfterCold.GetAnnotations()[annAuthorizedGC] != "" {
			t.Fatalf("ActionMarkPodColdRestarted with empty currentNode/targetNode must not persist GC auth, got %q", smAfterCold.GetAnnotations()[annAuthorizedGC])
		}
		// ActionMarkPodColdRestarted explicitly rejects Running (ColdRestart) with activePodMismatch.
		podColdRace := makeJobPod("p1c-cold-race", "uid-p1c-cold-race", "node-a", "p1c-job")
		podColdRace.Annotations = map[string]string{annRestoreFrom: "abcd-snap-n"}
		_, _ = k8s.CoreV1().Pods("ml").Create(ctx, podColdRace, metav1.CreateOptions{})
		_ = unstructured.SetNestedField(smAfterCold.Object, "Running (ColdRestart)", "status", "phase")
		_ = unstructured.SetNestedField(smAfterCold.Object, "other-active-pod", "status", "activePod")
		_ = unstructured.SetNestedField(smAfterCold.Object, "uid-other-active", "status", "activePodUID")
		_, _ = dyn.Resource(hibernautGVR).Namespace("ml").UpdateStatus(ctx, smAfterCold, metav1.UpdateOptions{})
		if _, err := ctrl.patchPodAnnotationsScopedWithRestoredCID(ctx, "node-a", internalauth.ActionMarkPodColdRestarted, "ml", podColdRace.Name, string(podColdRace.UID), coldSet, coldDel, ""); err == nil || !strings.Contains(err.Error(), "forbidden") {
			t.Fatalf("expected ActionMarkPodColdRestarted forbidden on Running (ColdRestart) with activePodMismatch, got %v", err)
		}
		// Transient non-NotFound Hibernaut Get error MUST fail closed (never bypass terminal/fencing checks).
		dynTransient := dynamicfake.NewSimpleDynamicClientWithCustomListKinds(runtime.NewScheme(), allListKinds)
		dynTransient.PrependReactor("get", "hibernauts", func(k8stesting.Action) (bool, runtime.Object, error) {
			return true, nil, apierrors.NewInternalError(errors.New("transient apiserver error"))
		})
		ctrlTransient := &Controller{clientset: k8s, dynClient: dynTransient, nowFn: func() time.Time { return curNow }, log: logr.Discard()}
		if _, err := ctrlTransient.patchPodAnnotationsScopedWithRestoredCID(ctx, "node-a", internalauth.ActionMarkPodColdRestarted, "ml", podColdRace.Name, string(podColdRace.UID), coldSet, coldDel, ""); err == nil || strings.Contains(err.Error(), "forbidden") {
			t.Fatalf("expected transient Hibernaut Get error to fail closed with non-forbidden retryable error, got %v", err)
		}
	})

	// 1D: claimRestoreTargetScoped checks unscheduled newer pods, reachable curTarget in holderless phases,
	// non-restoring/already-restored claims in Migrating/Suspended/Restoring/Migrating(ColdRestart), and activePod ownership.
	t.Run("1D_claimRestoreTarget_unscheduled_supersede_reachable_target_and_phase_guards", func(t *testing.T) {
		job := &batchv1.Job{ObjectMeta: metav1.ObjectMeta{Name: "c1d-job", Namespace: "ml", UID: "uid-job-c1d-job"}}
		nodeA := makeReadyNode("node-a")
		nodeB := makeReadyNode("node-b")

		podOld := makeJobPod("c1d-pod-old", "uid-c1d-old", "node-a", "c1d-job")
		podOld.Annotations = map[string]string{annRestoreFrom: "abcd-snap-1d"}
		podOld.CreationTimestamp = metav1.NewTime(curNow)

		podUnschedNewer := makeJobPod("c1d-pod-new", "uid-c1d-new", "", "c1d-job")
		podUnschedNewer.Annotations = map[string]string{annRestoreFrom: "abcd-snap-1d"}
		podUnschedNewer.CreationTimestamp = metav1.NewTime(curNow.Add(10 * time.Second))

		sm := &unstructured.Unstructured{
			Object: map[string]interface{}{
				"apiVersion": "hibernaut.gke.io/v1alpha1",
				"kind":       "Hibernaut",
				"metadata":   map[string]interface{}{"name": "c1d-job", "namespace": "ml"},
				"spec":       map[string]interface{}{"workloadKind": workload.KindJob, "workloadName": "c1d-job"},
				"status": map[string]interface{}{
					"phase":          "Migrating",
					"lastSnapshotID": "abcd-snap-1d",
				},
			},
		}
		k8s := k8sfake.NewSimpleClientset(job, nodeA, nodeB, podOld, podUnschedNewer)
		dyn := dynamicfake.NewSimpleDynamicClientWithCustomListKinds(runtime.NewScheme(), allListKinds, sm)
		ctrl := &Controller{clientset: k8s, dynClient: dyn, nowFn: func() time.Time { return curNow }, log: logr.Discard()}

		// (1) Unscheduled newer pod supersedes older scheduled pod.
		if _, err := ctrl.claimRestoreTargetScoped(ctx, "node-a", "ml", podOld.Name, string(podOld.UID), "c1d-job"); err == nil || !strings.Contains(err.Error(), "superseded") {
			t.Fatalf("expected unscheduled newer pod to supersede podOld, got %v", err)
		}
		_ = k8s.CoreV1().Pods("ml").Delete(ctx, podUnschedNewer.Name, metav1.DeleteOptions{})

		// (2) Reachable curTarget="node-b" with another reachable live pod is NOT holderless in Migrating.
		podPeerB := makeJobPod("c1d-pod-b", "uid-c1d-b", "node-b", "c1d-job")
		podPeerB.Annotations = map[string]string{annRestoreFrom: "abcd-snap-1d"}
		podPeerB.CreationTimestamp = metav1.NewTime(curNow)
		_, _ = k8s.CoreV1().Pods("ml").Create(ctx, podPeerB, metav1.CreateOptions{})
		smCur, _ := dyn.Resource(hibernautGVR).Namespace("ml").Get(ctx, "c1d-job", metav1.GetOptions{})
		_ = unstructured.SetNestedField(smCur.Object, "node-b", "status", "targetNode")
		_, _ = dyn.Resource(hibernautGVR).Namespace("ml").UpdateStatus(ctx, smCur, metav1.UpdateOptions{})
		if _, err := ctrl.claimRestoreTargetScoped(ctx, "node-a", "ml", podOld.Name, string(podOld.UID), "c1d-job"); err == nil || !strings.Contains(err.Error(), "forbidden") {
			t.Fatalf("expected Migrating with reachable curTarget=node-b and reachable live pod NOT to be holderless, got %v", err)
		}
		_ = k8s.CoreV1().Pods("ml").Delete(ctx, podPeerB.Name, metav1.DeleteOptions{})

		// (3) Non-restoring pod cannot claim Migrating/Suspended/Restoring when lastSnapshotID != "" (and node not assigned).
		podCold := makeJobPod("c1d-pod-cold", "uid-c1d-cold", "node-a", "c1d-job")
		podCold.CreationTimestamp = metav1.NewTime(curNow.Add(time.Minute))
		_, _ = k8s.CoreV1().Pods("ml").Create(ctx, podCold, metav1.CreateOptions{})
		_ = k8s.CoreV1().Pods("ml").Delete(ctx, podOld.Name, metav1.DeleteOptions{})
		for _, ph := range []string{"Migrating", "Suspended", "Restoring"} {
			smPh, _ := dyn.Resource(hibernautGVR).Namespace("ml").Get(ctx, "c1d-job", metav1.GetOptions{})
			_ = unstructured.SetNestedMap(smPh.Object, map[string]interface{}{
				"phase":          ph,
				"lastSnapshotID": "abcd-snap-1d",
			}, "status")
			_, _ = dyn.Resource(hibernautGVR).Namespace("ml").UpdateStatus(ctx, smPh, metav1.UpdateOptions{})
			if _, err := ctrl.claimRestoreTargetScoped(ctx, "node-a", "ml", podCold.Name, string(podCold.UID), "c1d-job"); err == nil || !strings.Contains(err.Error(), "forbidden") {
				t.Fatalf("expected non-restoring pod forbidden in phase=%s with lastSnapshotID, got %v", ph, err)
			}
		}

		// (4) Already-restored / cold-restarted pod cannot claim Migrating (ColdRestart) when not assigned.
		podCold.Annotations = map[string]string{"hibernaut.gke.io/cold-restarted": "true"}
		_, _ = k8s.CoreV1().Pods("ml").Update(ctx, podCold, metav1.UpdateOptions{})
		smCR, _ := dyn.Resource(hibernautGVR).Namespace("ml").Get(ctx, "c1d-job", metav1.GetOptions{})
		_ = unstructured.SetNestedMap(smCR.Object, map[string]interface{}{"phase": "Migrating (ColdRestart)"}, "status")
		_, _ = dyn.Resource(hibernautGVR).Namespace("ml").UpdateStatus(ctx, smCR, metav1.UpdateOptions{})
		if _, err := ctrl.claimRestoreTargetScoped(ctx, "node-a", "ml", podCold.Name, string(podCold.UID), "c1d-job"); err == nil || !strings.Contains(err.Error(), "forbidden") {
			t.Fatalf("expected cold-restarted pod forbidden in Migrating (ColdRestart), got %v", err)
		}

		// (5) ActivePod mismatch in Running/Running (ColdRestart)/Resumed/Restoring/Pending rejected while active pod is alive.
		podActiveB := makeJobPod("c1d-active-b", "uid-c1d-active-b", "node-b", "c1d-job")
		podActiveB.CreationTimestamp = metav1.NewTime(curNow)
		podClaimA := makeJobPod("c1d-claim-a", "uid-c1d-claim-a", "node-a", "c1d-job")
		podClaimA.Annotations = map[string]string{annRestoreFrom: "abcd-snap-1d"}
		podClaimA.CreationTimestamp = metav1.NewTime(curNow.Add(2 * time.Minute))
		_ = k8s.CoreV1().Pods("ml").Delete(ctx, podCold.Name, metav1.DeleteOptions{})
		_, _ = k8s.CoreV1().Pods("ml").Create(ctx, podActiveB, metav1.CreateOptions{})
		_, _ = k8s.CoreV1().Pods("ml").Create(ctx, podClaimA, metav1.CreateOptions{})
		for _, ph := range []string{"Running", "Running (ColdRestart)", "Resumed", "Restoring", "Pending"} {
			smAct, _ := dyn.Resource(hibernautGVR).Namespace("ml").Get(ctx, "c1d-job", metav1.GetOptions{})
			_ = unstructured.SetNestedMap(smAct.Object, map[string]interface{}{
				"phase":        ph,
				"activePod":    podActiveB.Name,
				"activePodUID": string(podActiveB.UID),
			}, "status")
			_, _ = dyn.Resource(hibernautGVR).Namespace("ml").UpdateStatus(ctx, smAct, metav1.UpdateOptions{})
			if _, err := ctrl.claimRestoreTargetScoped(ctx, "node-a", "ml", podClaimA.Name, string(podClaimA.UID), "c1d-job"); err == nil || !strings.Contains(err.Error(), "forbidden") {
				t.Fatalf("expected activePod mismatch in phase=%s rejected while activePod is alive, got %v", ph, err)
			}
		}
		// Deleting activePodB allows podClaimA to claim cleanly.
		_ = k8s.CoreV1().Pods("ml").Delete(ctx, podActiveB.Name, metav1.DeleteOptions{})
		if skipped, err := ctrl.claimRestoreTargetScoped(ctx, "node-a", "ml", podClaimA.Name, string(podClaimA.UID), "c1d-job"); err != nil || skipped {
			t.Fatalf("expected claim to succeed once old activePod is gone, got skipped=%v err=%v", skipped, err)
		}
	})

	// 1E: persistAuthorizedGCOnHibernautWithClient filters extraSnapIDs to smKnown in the else branch
	// and does not mutate KnownIDs, Nodes, or recentAgentAuthNodes when no extraSnapIDs are known.
	t.Run("1E_persistAuthorizedGC_filters_unknown_snaps_when_unheld", func(t *testing.T) {
		sm := &unstructured.Unstructured{
			Object: map[string]interface{}{
				"apiVersion": "hibernaut.gke.io/v1alpha1",
				"kind":       "Hibernaut",
				"metadata":   map[string]interface{}{"name": "e1e-job", "namespace": "ml"},
				"spec":       map[string]interface{}{"workloadKind": workload.KindJob, "workloadName": "e1e-job"},
				"status": map[string]interface{}{
					"phase":          "Migrating",
					"currentNode":    "",
					"targetNode":     "",
					"lastSnapshotID": "abcd-snap-known",
				},
			},
		}
		dyn := dynamicfake.NewSimpleDynamicClientWithCustomListKinds(runtime.NewScheme(), allListKinds, sm)
		ctrl := &Controller{dynClient: dyn, nowFn: func() time.Time { return curNow }, log: logr.Discard()}

		// Unknown snapshot ID must NOT be injected into KnownIDs, Nodes, or recentAgentAuthNodes.
		if res := ctrl.persistAuthorizedGCOnHibernautWithClient(ctx, dyn, "ml", "e1e-job", "node-rogue", "abcd-snap-forged-unknown"); res != nil {
			t.Fatalf("expected nil return for unknown extraSnapID on unheld CR, got %v", res)
		}
		if ctrl.wasNodeRecentlyAuthorizedForHibernaut("ml", "e1e-job", "node-rogue") {
			t.Fatal("expected unknown extraSnapID NOT to populate recentAgentAuthNodes")
		}
		gotSM, _ := dyn.Resource(hibernautGVR).Namespace("ml").Get(ctx, "e1e-job", metav1.GetOptions{})
		if raw := gotSM.GetAnnotations()[annAuthorizedGC]; raw != "" {
			t.Fatalf("expected annAuthorizedGC untouched for unknown extraSnapID, got %q", raw)
		}

		// Known snapshot ID succeeds and binds ONLY that snapshot (not forged IDs).
		if res := ctrl.persistAuthorizedGCOnHibernautWithClient(ctx, dyn, "ml", "e1e-job", "node-legit", "abcd-snap-known", "abcd-snap-forged-unknown"); res == nil {
			t.Fatal("expected known extraSnapID to bind cleanly")
		}
		gotSM2, _ := dyn.Resource(hibernautGVR).Namespace("ml").Get(ctx, "e1e-job", metav1.GetOptions{})
		st := parsePersistedGCAuthState(gotSM2.GetAnnotations()[annAuthorizedGC], curNow.Unix())
		if !slices.Contains(st.Nodes["node-legit"].SnapshotIDs, "abcd-snap-known") || slices.Contains(st.KnownIDs, "abcd-snap-forged-unknown") {
			t.Fatalf("unexpected persisted GC auth state: %+v", st)
		}
	})

	// 1F: nodeOwnsLivePodForMigration enforces curActivePod/curActivePodUID or newest-pod supersession,
	// and Run 2 post-Completed KindPod reset zeroes gcDeletedSnapshots/gcReclaimedBytes and prunes recentAgentAuthNodes.
	t.Run("1F_nodeOwnsLivePod_activePod_and_run2_reset_gc_counters_and_auth_cache", func(t *testing.T) {
		podA := makeJobPod("f1f-pod-a", "uid-f1f-a", "node-a", "f1f-job")
		podA.CreationTimestamp = metav1.NewTime(curNow)
		podB := makeJobPod("f1f-pod-b", "uid-f1f-b", "node-b", "f1f-job")
		podB.CreationTimestamp = metav1.NewTime(curNow.Add(30 * time.Second))
		k8s := k8sfake.NewSimpleClientset(podA, podB)
		ctrl := &Controller{clientset: k8s, nowFn: func() time.Time { return curNow }, log: logr.Discard()}

		if ctrl.nodeOwnsLivePodForMigration(ctx, "node-a", "ml", "f1f-job", "f1f-pod-b", "uid-f1f-b") {
			t.Fatal("expected node-a rejected when activePod is f1f-pod-b")
		}
		if !ctrl.nodeOwnsLivePodForMigration(ctx, "node-b", "ml", "f1f-job", "f1f-pod-b", "uid-f1f-b") {
			t.Fatal("expected node-b accepted when activePod matches f1f-pod-b")
		}
		if ctrl.nodeOwnsLivePodForMigration(ctx, "node-a", "ml", "f1f-job", "", "") {
			t.Fatal("expected older pod on node-a superseded by newer pod on node-b when activePod is empty")
		}
		if !ctrl.nodeOwnsLivePodForMigration(ctx, "node-b", "ml", "f1f-job", "", "") {
			t.Fatal("expected newest pod on node-b accepted when activePod is empty")
		}

		// Run 2 post-Completed KindPod in-place reset parity
		podRun2 := makeControllerlessPod("f1f-run2", "uid-f1f-run2", "node-2", "k-f1f-reset", corev1.RestartPolicyOnFailure)
		tRun2, _ := workload.ResolvePodTarget(podRun2)
		wantFP := workload.ComputePodSpecFingerprint(workload.KindPod, &podRun2.Spec)
		smDone := &unstructured.Unstructured{
			Object: map[string]interface{}{
				"apiVersion": "hibernaut.gke.io/v1alpha1",
				"kind":       "Hibernaut",
				"metadata": map[string]interface{}{
					"name":       tRun2.HibernautName,
					"namespace":  "ml",
					"uid":        "uid-sm-f1f",
					"finalizers": []interface{}{gcFinalizer},
				},
				"spec": map[string]interface{}{
					"workloadKind":        workload.KindPod,
					"workloadName":        podRun2.Name,
					"jobName":             podRun2.Name,
					"logicalKey":          tRun2.LogicalKey,
					"explicitWorkloadKey": true,
					"specFingerprint":     wantFP,
				},
				"status": map[string]interface{}{
					"phase":              "Completed",
					"gcCleanedUp":        true,
					"gcDeletedSnapshots": int64(4),
					"gcReclaimedBytes":   int64(987654321),
				},
			},
		}
		dynReset := dynamicfake.NewSimpleDynamicClientWithCustomListKinds(runtime.NewScheme(), allListKinds, smDone)
		ctrlReset := &Controller{
			clientset: k8sfake.NewSimpleClientset(podRun2),
			dynClient: dynReset,
			nowFn:     func() time.Time { return curNow },
			log:       logr.Discard(),
		}
		ctrlReset.rememberAuthorizedNodeForHibernaut("ml", tRun2.HibernautName, "node-run1")
		ctrlReset.reconcileWorkloads(ctx)

		afterReset, _ := dynReset.Resource(hibernautGVR).Namespace("ml").Get(ctx, tRun2.HibernautName, metav1.GetOptions{})
		if gotDel, _, _ := unstructured.NestedInt64(afterReset.Object, "status", "gcDeletedSnapshots"); gotDel != 0 {
			t.Fatalf("expected Run 2 reset to zero gcDeletedSnapshots, got %d", gotDel)
		}
		if gotBytes, _, _ := unstructured.NestedInt64(afterReset.Object, "status", "gcReclaimedBytes"); gotBytes != 0 {
			t.Fatalf("expected Run 2 reset to zero gcReclaimedBytes, got %d", gotBytes)
		}
		if ctrlReset.wasNodeRecentlyAuthorizedForHibernaut("ml", tRun2.HibernautName, "node-run1") {
			t.Fatal("expected Run 2 reset to prune recentAgentAuthNodes for Run 1 node")
		}
	})

	// 4A: claimRestoreTargetScoped permits an evicted terminating activePod (or Hop-1 unstamped Pod)
	// to claim targetNode during Kueue priority preemption after controller reflected phase=Suspended
	// + kueueEvicted=true + cleared currentNode/targetNode, while still rejecting unauthorized,
	// non-Kueue-evicted, already-claimed, or superseded terminating Pods.
	t.Run("4A_claimRestoreTarget_kueue_eviction_suspended_capture_allowed", func(t *testing.T) {
		delTS := metav1.NewTime(curNow)
		podEvicted := makeControllerlessPod("pg-worker-0-a", "uid-pg-0-a", "node-a", "pg-kueue", corev1.RestartPolicyNever)
		podEvicted.DeletionTimestamp = &delTS
		podOther := makeControllerlessPod("pg-worker-other", "uid-pg-other", "node-b", "pg-kueue", corev1.RestartPolicyNever)
		podOther.DeletionTimestamp = &delTS
		tPG, _ := workload.ResolvePodTarget(podEvicted)

		sm := &unstructured.Unstructured{
			Object: map[string]interface{}{
				"apiVersion": "hibernaut.gke.io/v1alpha1",
				"kind":       "Hibernaut",
				"metadata":   map[string]interface{}{"name": tPG.HibernautName, "namespace": "ml"},
				"spec":       map[string]interface{}{"workloadKind": workload.KindPod, "logicalKey": tPG.LogicalKey},
				"status": map[string]interface{}{
					"phase":        "Suspended",
					"kueueEvicted": true,
					"activePod":    podEvicted.Name,
					"activePodUID": string(podEvicted.UID),
					"currentNode":  "",
					"targetNode":   "",
				},
			},
		}
		k8s := k8sfake.NewSimpleClientset(podEvicted, podOther)
		dyn := dynamicfake.NewSimpleDynamicClientWithCustomListKinds(runtime.NewScheme(), allListKinds, sm)
		ctrl := &Controller{clientset: k8s, dynClient: dyn, nowFn: func() time.Time { return curNow }, log: logr.Discard()}

		// Unrelated terminating pod MUST remain rejected.
		if _, err := ctrl.claimRestoreTargetScoped(ctx, "node-b", "ml", podOther.Name, string(podOther.UID), tPG.HibernautName); err == nil || !strings.Contains(err.Error(), "forbidden") {
			t.Fatalf("expected unrelated terminating pod forbidden on Suspended Kueue CR, got %v", err)
		}
		// Active Kueue-evicted terminating pod MUST be permitted (both Hop 1 and Hop 2+).
		if skipped, err := ctrl.claimRestoreTargetScoped(ctx, "node-a", "ml", podEvicted.Name, string(podEvicted.UID), tPG.HibernautName); err != nil || skipped {
			t.Fatalf("expected evicted activePod claim to succeed during Kueue Suspended capture, got skipped=%v err=%v", skipped, err)
		}
		// Reset targetNode and test Hop-2+ (non-empty lastSnapshotID) for activePod: still permitted.
		curSM, _ := dyn.Resource(hibernautGVR).Namespace("ml").Get(ctx, tPG.HibernautName, metav1.GetOptions{})
		_ = unstructured.SetNestedField(curSM.Object, "", "status", "targetNode")
		_ = unstructured.SetNestedField(curSM.Object, "abcd-prior-snap", "status", "lastSnapshotID")
		_, _ = dyn.Resource(hibernautGVR).Namespace("ml").UpdateStatus(ctx, curSM, metav1.UpdateOptions{})
		if skipped, err := ctrl.claimRestoreTargetScoped(ctx, "node-a", "ml", podEvicted.Name, string(podEvicted.UID), tPG.HibernautName); err != nil || skipped {
			t.Fatalf("expected Hop-2+ evicted activePod claim to succeed, got skipped=%v err=%v", skipped, err)
		}
		// Non-Kueue-evicted Suspended CR MUST remain rejected even for activePod.
		curSM, _ = dyn.Resource(hibernautGVR).Namespace("ml").Get(ctx, tPG.HibernautName, metav1.GetOptions{})
		_ = unstructured.SetNestedField(curSM.Object, "", "status", "targetNode")
		_ = unstructured.SetNestedField(curSM.Object, false, "status", "kueueEvicted")
		_, _ = dyn.Resource(hibernautGVR).Namespace("ml").UpdateStatus(ctx, curSM, metav1.UpdateOptions{})
		if _, err := ctrl.claimRestoreTargetScoped(ctx, "node-a", "ml", podEvicted.Name, string(podEvicted.UID), tPG.HibernautName); err == nil || !strings.Contains(err.Error(), "forbidden") {
			t.Fatalf("expected non-Kueue-evicted Suspended CR to reject terminating pod, got %v", err)
		}
		// Once a newer live replacement Pod exists, terminating pod MUST be rejected even with kueueEvicted=true.
		curSM, _ = dyn.Resource(hibernautGVR).Namespace("ml").Get(ctx, tPG.HibernautName, metav1.GetOptions{})
		_ = unstructured.SetNestedField(curSM.Object, true, "status", "kueueEvicted")
		_, _ = dyn.Resource(hibernautGVR).Namespace("ml").UpdateStatus(ctx, curSM, metav1.UpdateOptions{})
		podRepl := makeControllerlessPod("pg-worker-0-b", "uid-pg-0-b", "node-b", "pg-kueue", corev1.RestartPolicyNever)
		_, _ = k8s.CoreV1().Pods("ml").Create(ctx, podRepl, metav1.CreateOptions{})
		if _, err := ctrl.claimRestoreTargetScoped(ctx, "node-a", "ml", podEvicted.Name, string(podEvicted.UID), tPG.HibernautName); err == nil || !strings.Contains(err.Error(), "forbidden") {
			t.Fatalf("expected superseded terminating pod rejected when replacement pod exists, got %v", err)
		}
	})

	// 4B: patchPodAnnotationsScopedWithRestoredCID permits ActionMarkPodColdRestarted for an unrestored
	// replacement Pod during holderless migration phases (Migrating, Migrating (ColdRestart), Suspended)
	// when status.activePod still references the old preempted Pod and no other node holds the CR.
	t.Run("4B_patchPodAnnotations_cold_restart_in_holderless_migration", func(t *testing.T) {
		pod2 := makeJobPod("c4b-pod-2", "uid-c4b-pod-2", "node-b", "c4b-job")
		pod2.Annotations = map[string]string{annRestoreFrom: "abcd-snap-exp"}
		sm := &unstructured.Unstructured{
			Object: map[string]interface{}{
				"apiVersion": "hibernaut.gke.io/v1alpha1",
				"kind":       "Hibernaut",
				"metadata":   map[string]interface{}{"name": "c4b-job", "namespace": "ml"},
				"spec":       map[string]interface{}{"workloadKind": workload.KindJob, "workloadName": "c4b-job"},
				"status": map[string]interface{}{
					"phase":          "Migrating",
					"activePod":      "c4b-pod-1",
					"activePodUID":   "uid-c4b-pod-1",
					"currentNode":    "",
					"targetNode":     "",
					"lastSnapshotID": "abcd-snap-exp",
				},
			},
		}
		k8s := k8sfake.NewSimpleClientset(pod2)
		dyn := dynamicfake.NewSimpleDynamicClientWithCustomListKinds(runtime.NewScheme(), allListKinds, sm)
		ctrl := &Controller{clientset: k8s, dynClient: dyn, nowFn: func() time.Time { return curNow }, log: logr.Discard()}
		coldSet := map[string]string{"hibernaut.gke.io/cold-restarted": "true"}
		coldDel := []string{annRestoreFrom}
		if _, err := ctrl.patchPodAnnotationsScopedWithRestoredCID(ctx, "node-b", internalauth.ActionMarkPodColdRestarted, "ml", pod2.Name, string(pod2.UID), coldSet, coldDel, ""); err != nil {
			t.Fatalf("expected ActionMarkPodColdRestarted to succeed in holderless Migrating with prior activePod, got %v", err)
		}
		// Still rejected when another node holds targetNode.
		pod3 := makeJobPod("c4b-pod-3", "uid-c4b-pod-3", "node-b", "c4b-job")
		pod3.Annotations = map[string]string{annRestoreFrom: "abcd-snap-exp"}
		_, _ = k8s.CoreV1().Pods("ml").Create(ctx, pod3, metav1.CreateOptions{})
		curSM, _ := dyn.Resource(hibernautGVR).Namespace("ml").Get(ctx, "c4b-job", metav1.GetOptions{})
		_ = unstructured.SetNestedField(curSM.Object, "node-c", "status", "targetNode")
		_, _ = dyn.Resource(hibernautGVR).Namespace("ml").UpdateStatus(ctx, curSM, metav1.UpdateOptions{})
		if _, err := ctrl.patchPodAnnotationsScopedWithRestoredCID(ctx, "node-b", internalauth.ActionMarkPodColdRestarted, "ml", pod3.Name, string(pod3.UID), coldSet, coldDel, ""); err == nil || !strings.Contains(err.Error(), "forbidden") {
			t.Fatalf("expected ActionMarkPodColdRestarted rejected when another node holds targetNode, got %v", err)
		}
	})
}

func TestV012Round16Workgroup2FAndWorkgroup3ControllerParsers(t *testing.T) {
	ctx := context.Background()
	t0 := time.Date(2026, 11, 27, 10, 0, 0, 0, time.UTC)
	tExpired := t0.Add(5 * time.Minute)
	listKinds := map[schema.GroupVersionResource]string{hibernautGVR: "HibernautList"}

	// 2F: expireStaleSnapshotsIfNeeded called with dm != nil and pod carrying annRestoreFrom
	// sets phase="Migrating (ColdRestart)" and clears stale activePod/activePodUID (both all-expired
	// and targeted previousSnapshotID-expired paths), while dm == nil (webhook) sets "Pending".
	t.Run("2F_expireStaleSnapshotsIfNeeded_syncScheduledTargetNode_vs_webhook", func(t *testing.T) {
		dm := desiredMigration{
			Namespace:      "ml",
			Name:           "exp2f-job",
			LogicalKey:     "ml/exp2f-job",
			WorkloadKind:   workload.KindJob,
			WorkloadName:   "exp2f-job",
			FallbackPolicy: workload.FallbackColdRestart,
		}
		restorePod := &corev1.Pod{
			ObjectMeta: metav1.ObjectMeta{
				Name:      "exp2f-pod-1",
				Namespace: "ml",
				UID:       "uid-exp2f-1",
				Annotations: map[string]string{
					annRestoreFrom:                    "abcd-snap-old",
					workload.AnnotationMaxSnapshotAge: "1m",
				},
			},
			Status: corev1.PodStatus{Phase: corev1.PodPending},
		}

		// Case 1: All snapshots expired, dm != nil + pod with annRestoreFrom -> Migrating (ColdRestart) & activePod cleared.
		smAll := &unstructured.Unstructured{
			Object: map[string]interface{}{
				"apiVersion": "hibernaut.gke.io/v1alpha1",
				"kind":       "Hibernaut",
				"metadata": map[string]interface{}{
					"name":        "exp2f-job",
					"namespace":   "ml",
					"annotations": map[string]interface{}{workload.AnnotationMaxSnapshotAge: "1m"},
				},
				"spec": map[string]interface{}{"workloadKind": workload.KindJob, "workloadName": "exp2f-job", "fallbackPolicy": workload.FallbackColdRestart},
				"status": map[string]interface{}{
					"phase":                 "Migrating",
					"activePod":             "stale-old-pod",
					"activePodUID":          "uid-stale-old",
					"lastSnapshotID":        "abcd-snap-old",
					"lastSnapshotCreatedAt": t0.Format(time.RFC3339),
				},
			},
		}
		dyn1 := dynamicfake.NewSimpleDynamicClientWithCustomListKinds(runtime.NewScheme(), listKinds, smAll)
		ctrl1 := &Controller{dynClient: dyn1, nowFn: func() time.Time { return tExpired }, log: logr.Discard()}
		out1, expired1, fail1, _ := ctrl1.expireStaleSnapshotsIfNeeded(ctx, smAll, "ml", restorePod, &dm, false)
		if !expired1 || fail1 {
			t.Fatalf("expected all-expired ColdRestart, got expired=%v fail=%v", expired1, fail1)
		}
		if ph, _, _ := unstructured.NestedString(out1.Object, "status", "phase"); ph != "Migrating (ColdRestart)" {
			t.Fatalf("expected phase=Migrating (ColdRestart) when dm!=nil and pod carries annRestoreFrom, got %q", ph)
		}
		if ap, _, _ := unstructured.NestedString(out1.Object, "status", "activePod"); ap != "" {
			t.Fatalf("expected stale activePod cleared, got %q", ap)
		}
		if apUID, _, _ := unstructured.NestedString(out1.Object, "status", "activePodUID"); apUID != "" {
			t.Fatalf("expected stale activePodUID cleared, got %q", apUID)
		}

		// Case 2: Targeted previousSnapshotID expired while lastSnapshotID is fresh, dm != nil + pod with annRestoreFrom.
		smPrev := &unstructured.Unstructured{
			Object: map[string]interface{}{
				"apiVersion": "hibernaut.gke.io/v1alpha1",
				"kind":       "Hibernaut",
				"metadata": map[string]interface{}{
					"name":        "exp2f-job",
					"namespace":   "ml",
					"annotations": map[string]interface{}{workload.AnnotationMaxSnapshotAge: "1m"},
				},
				"spec": map[string]interface{}{"workloadKind": workload.KindJob, "workloadName": "exp2f-job", "fallbackPolicy": workload.FallbackColdRestart},
				"status": map[string]interface{}{
					"phase":                     "Migrating",
					"activePod":                 "stale-old-pod",
					"activePodUID":              "uid-stale-old",
					"lastSnapshotID":            "abcd-snap-fresh",
					"lastSnapshotCreatedAt":     tExpired.Add(-10 * time.Second).Format(time.RFC3339),
					"previousSnapshotID":        "ef01-snap-prev-old",
					"previousSnapshotCreatedAt": t0.Format(time.RFC3339),
					"restoreTargetSnapshotID":   "ef01-snap-prev-old",
				},
			},
		}
		dyn2 := dynamicfake.NewSimpleDynamicClientWithCustomListKinds(runtime.NewScheme(), listKinds, smPrev)
		ctrl2 := &Controller{dynClient: dyn2, nowFn: func() time.Time { return tExpired }, log: logr.Discard()}
		out2, expired2, fail2, _ := ctrl2.expireStaleSnapshotsIfNeeded(ctx, smPrev, "ml", restorePod, &dm, false)
		if !expired2 || fail2 {
			t.Fatalf("expected targeted-prev expired ColdRestart, got expired=%v fail=%v", expired2, fail2)
		}
		if ph, _, _ := unstructured.NestedString(out2.Object, "status", "phase"); ph != "Migrating (ColdRestart)" {
			t.Fatalf("expected phase=Migrating (ColdRestart) on targeted-prev expiry with dm!=nil + restorePod, got %q", ph)
		}
		if ap, _, _ := unstructured.NestedString(out2.Object, "status", "activePod"); ap != "" {
			t.Fatalf("expected stale activePod cleared on targeted-prev expiry, got %q", ap)
		}

		// Case 3: Webhook admission (dm == nil) still sets phase="Pending".
		smWH := smAll.DeepCopy()
		dyn3 := dynamicfake.NewSimpleDynamicClientWithCustomListKinds(runtime.NewScheme(), listKinds, smWH)
		ctrl3 := &Controller{dynClient: dyn3, webhookDynClient: dyn3, nowFn: func() time.Time { return tExpired }, log: logr.Discard()}
		freshPod := restorePod.DeepCopy()
		delete(freshPod.Annotations, annRestoreFrom)
		out3, expired3, _, _ := ctrl3.expireStaleSnapshotsIfNeeded(ctx, smWH, "ml", freshPod, nil, false)
		if !expired3 {
			t.Fatal("expected webhook expiry")
		}
		if ph, _, _ := unstructured.NestedString(out3.Object, "status", "phase"); ph != "Pending" {
			t.Fatalf("expected webhook admission expiry to set phase=Pending, got %q", ph)
		}
	})

	// 3B: parseDefaultCrossClusterStockoutEnv treats any d == 0 ("0m", "0h", "0ms", "0S", "none", etc.) as disabled.
	t.Run("3B_parseDefaultCrossClusterStockoutEnv_zero_durations", func(t *testing.T) {
		for _, raw := range []string{"0", "0s", "0S", "0m", "0h", "0ms", "0us", "0ns", "false", "off", "disabled", "none"} {
			t.Setenv("HIBERNAUT_DEFAULT_CROSS_CLUSTER_STOCKOUT_EVICT_AFTER", raw)
			d, disabled := parseDefaultCrossClusterStockoutEnv()
			if !disabled || d != 0 {
				t.Fatalf("raw=%q: expected (0, true), got (%s, %v)", raw, d, disabled)
			}
		}
		t.Setenv("HIBERNAUT_DEFAULT_CROSS_CLUSTER_STOCKOUT_EVICT_AFTER", "5m")
		if d, disabled := parseDefaultCrossClusterStockoutEnv(); disabled || d != 5*time.Minute {
			t.Fatalf("expected (5m, false), got (%s, %v)", d, disabled)
		}
		for _, bad := range []string{"true", "-5m", "10", "bogus"} {
			t.Setenv("HIBERNAUT_DEFAULT_CROSS_CLUSTER_STOCKOUT_EVICT_AFTER", bad)
			d, disabled := parseDefaultCrossClusterStockoutEnv()
			if disabled || d != defaultCrossClusterStockoutEvictAfter {
				t.Fatalf("invalid raw=%q: expected default (%s, false), got (%s, %v)", bad, defaultCrossClusterStockoutEvictAfter, d, disabled)
			}
		}
	})

	// 3C: parseFailedSnapshotTTLEnv guards against NaN, +/-Inf, and int64 overflow (1e15).
	t.Run("3C_parseFailedSnapshotTTLEnv_overflow_and_nonfinite_guards", func(t *testing.T) {
		for _, bad := range []string{"+Inf", "-Inf", "Inf", "NaN", "1e15", "1e309", "1e400", "2562047.7880152157", "2562048", "-1", "-0.5", "bogus"} {
			t.Setenv("HIBERNAUT_FAILED_SNAPSHOT_TTL_HOURS", bad)
			if got := parseFailedSnapshotTTLEnv(); got != defaultFailedSnapshotTTL {
				t.Fatalf("raw=%q: expected fallback defaultFailedSnapshotTTL (%s), got %s", bad, defaultFailedSnapshotTTL, got)
			}
		}
		t.Setenv("HIBERNAUT_FAILED_SNAPSHOT_TTL_HOURS", "0.5")
		if got := parseFailedSnapshotTTLEnv(); got != 30*time.Minute {
			t.Fatalf("expected 30m for 0.5, got %s", got)
		}
	})
}
