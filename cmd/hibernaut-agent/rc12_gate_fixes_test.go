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
	"fmt"
	"slices"
	"sync/atomic"
	"testing"
	"time"

	"github.com/go-logr/logr"
	batchv1 "k8s.io/api/batch/v1"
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

	"github.com/ai-dynamo/snapshot/agent/pkg/types"

	"github.com/GoogleCloudPlatform/gke-hibernaut/pkg/workload"
)

func TestRC12Gate2AgentTwoPhasePodDisown(t *testing.T) {
	ctx := context.Background()
	origDelay := agentDisownWatchFlushDelay
	agentDisownWatchFlushDelay = time.Millisecond
	defer func() { agentDisownWatchFlushDelay = origDelay }()

	isCtrl := true
	now := metav1.Now()
	zeroGrace := int64(0)

	pod := &corev1.Pod{
		ObjectMeta: metav1.ObjectMeta{
			Name:                       "agent-disown-pod-0",
			Namespace:                  "default",
			UID:                        "uid-agent-disown-0",
			DeletionTimestamp:          &now,
			DeletionGracePeriodSeconds: &zeroGrace,
			Labels: map[string]string{
				workload.LabelEnabled:      "true",
				workload.LabelBatchJobName: "agent-disown-job",
			},
			Annotations: map[string]string{
				annMigrationName: "agent-disown-job",
			},
			OwnerReferences: []metav1.OwnerReference{{
				APIVersion:         "batch/v1",
				Kind:               workload.KindJob,
				Name:               "agent-disown-job",
				UID:                "uid-job-disown",
				Controller:         &isCtrl,
				BlockOwnerDeletion: &isCtrl,
			}},
			Finalizers: []string{workload.JobTrackingFinalizer},
		},
		Spec: corev1.PodSpec{
			NodeName:   "node-1",
			Containers: []corev1.Container{{Name: "trainer"}},
		},
	}

	k8sClient := k8sfake.NewSimpleClientset(pod)
	var updateHasFin []bool
	var conflictOnce atomic.Bool
	conflictOnce.Store(true)
	k8sClient.PrependReactor("update", "pods", func(action k8stesting.Action) (bool, runtime.Object, error) {
		upd := action.(k8stesting.UpdateAction).GetObject().(*corev1.Pod)
		hasFin := slices.Contains(upd.Finalizers, workload.JobTrackingFinalizer)
		if len(updateHasFin) == 0 && !hasFin {
			t.Fatalf("agent Update #1 stripped %s in the same call as OwnerReferences",
				workload.JobTrackingFinalizer)
		}
		if len(updateHasFin) == 1 && !hasFin && conflictOnce.CompareAndSwap(true, false) {
			return true, nil, apierrors.NewConflict(corev1.Resource("pods"), upd.Name, fmt.Errorf("simulated conflict"))
		}
		updateHasFin = append(updateHasFin, hasFin)
		return false, nil, nil
	})

	agent := &HibernautAgent{
		cfg:       &types.AgentConfig{NodeName: "node-1"},
		nodeName:  "node-1",
		clientset: k8sClient,
		log:       logr.Discard(),
	}

	agent.disownAndDeletePod(ctx, pod)

	if !slices.Equal(updateHasFin, []bool{true, false}) {
		t.Fatalf("expected 2-phase Pods.Update [true, false], got %v", updateHasFin)
	}
	if _, err := k8sClient.CoreV1().Pods("default").Get(ctx, "agent-disown-pod-0", metav1.GetOptions{}); !apierrors.IsNotFound(err) {
		t.Fatalf("expected agent-disown-pod-0 deleted after 2-phase disown, got %v", err)
	}
}

func TestRC12Gate2AgentMidCaptureKueueReadmissionPromotesMigrating(t *testing.T) {
	ctx := context.Background()
	origDelay := agentDisownWatchFlushDelay
	agentDisownWatchFlushDelay = time.Millisecond
	defer func() { agentDisownWatchFlushDelay = origDelay }()

	listKinds := map[schema.GroupVersionResource]string{
		hibernautGVR:  "HibernautList",
		jobSetGVR:     "JobSetList",
		pyTorchJobGVR: "PyTorchJobList",
	}

	t.Run("mid_capture_unsuspended_Job_promotes_Migrating_and_clears_kueueEvicted", func(t *testing.T) {
		gcsClient, _ := newFakeAgentGCS(t, "test-bkt", "hibernaut")
		snapID := "a1b2-snap-mid-readmit"
		seedAgentCommittedSnapshot(t, gcsClient, "default", snapID, "trainer", 2048)

		job := &batchv1.Job{
			ObjectMeta: metav1.ObjectMeta{
				Name:      "kueue-readmit-job",
				Namespace: "default",
				UID:       "uid-kueue-readmit-job",
			},
			Spec: batchv1.JobSpec{
				Suspend: ptr.To(false), // Kueue re-admitted Job mid-capture!
			},
		}
		now := metav1.Now()
		pod := &corev1.Pod{
			ObjectMeta: metav1.ObjectMeta{
				Name:              "kueue-readmit-job-0",
				Namespace:         "default",
				UID:               "uid-src-pod-0",
				DeletionTimestamp: &now,
				Labels: map[string]string{
					workload.LabelEnabled:      "true",
					workload.LabelBatchJobName: "kueue-readmit-job",
				},
				Annotations: map[string]string{
					annMigrationName: "kueue-readmit-job",
				},
				OwnerReferences: []metav1.OwnerReference{{
					APIVersion:         "batch/v1",
					Kind:               workload.KindJob,
					Name:               "kueue-readmit-job",
					UID:                "uid-kueue-readmit-job",
					Controller:         ptr.To(true),
					BlockOwnerDeletion: ptr.To(true),
				}},
				Finalizers: []string{workload.JobTrackingFinalizer},
			},
			Spec: corev1.PodSpec{
				NodeName:   "node-a",
				Containers: []corev1.Container{{Name: "trainer", Image: "pytorch:2.5"}},
			},
		}
		sm := &unstructured.Unstructured{
			Object: map[string]interface{}{
				"apiVersion": "hibernaut.gke.io/v1alpha1",
				"kind":       "Hibernaut",
				"metadata": map[string]interface{}{
					"name":      "kueue-readmit-job",
					"namespace": "default",
				},
				"spec": map[string]interface{}{
					"workloadKind": workload.KindJob,
					"workloadName": "kueue-readmit-job",
					"logicalKey":   "default/kueue-readmit-job",
				},
				"status": map[string]interface{}{
					"phase":                "Snapshotting",
					"inProgressSnapshotID": snapID,
					"activePod":            pod.Name,
					"currentNode":          "node-a",
					"kueueEvicted":         true,
				},
			},
		}

		k8sClient := k8sfake.NewSimpleClientset(job, pod)
		dynClient := dynamicfake.NewSimpleDynamicClientWithCustomListKinds(runtime.NewScheme(), listKinds, sm)
		agent := &HibernautAgent{
			cfg:       &types.AgentConfig{NodeName: "node-a", Storage: types.StorageSpec{BasePath: t.TempDir()}},
			nodeName:  "node-a",
			clientset: k8sClient,
			dynClient: dynClient,
			gcsClient: gcsClient,
			log:       logr.Discard(),
		}

		agent.promoteCommittedCapture(ctx, pod, snapID, "test-bkt", "", "", "", "", "trainer",
			time.Now().Add(-5*time.Second), time.Second, 2048, 250, "",
			captureIntent{
				shouldCapture:  true,
				isKueueSuspend: true,
				disownPod:      false,
				postPhase:      "Suspended",
				reasonLabel:    "KueuePreemption",
			})

		afterSM, err := dynClient.Resource(hibernautGVR).Namespace("default").Get(ctx, "kueue-readmit-job", metav1.GetOptions{})
		if err != nil {
			t.Fatal(err)
		}
		gotPhase, _, _ := unstructured.NestedString(afterSM.Object, "status", "phase")
		gotKE, _, _ := unstructured.NestedBool(afterSM.Object, "status", "kueueEvicted")
		gotLast, _, _ := unstructured.NestedString(afterSM.Object, "status", "lastSnapshotID")
		if gotPhase != "Migrating" || gotKE || gotLast != snapID {
			t.Fatalf("expected phase=Migrating kueueEvicted=false lastSnapshotID=%q, got phase=%q kueueEvicted=%v last=%q",
				snapID, gotPhase, gotKE, gotLast)
		}
		ws, err := gcsClient.LoadWorkloadState(ctx, "default/kueue-readmit-job")
		if err != nil || ws == nil || ws.Phase != "Migrating" {
			t.Fatalf("expected WorkloadState Phase=Migrating, got err=%v ws=%+v", err, ws)
		}
		if _, pErr := k8sClient.CoreV1().Pods("default").Get(ctx, pod.Name, metav1.GetOptions{}); !apierrors.IsNotFound(pErr) {
			t.Fatalf("expected finished source Pod disowned and deleted on mid-capture re-admission, got %v", pErr)
		}
	})

	t.Run("genuine_suspended_Job_still_promotes_Suspended", func(t *testing.T) {
		gcsClient, _ := newFakeAgentGCS(t, "test-bkt", "hibernaut")
		snapID := "c3d4-snap-still-suspended"
		seedAgentCommittedSnapshot(t, gcsClient, "default", snapID, "trainer", 2048)

		job := &batchv1.Job{
			ObjectMeta: metav1.ObjectMeta{
				Name:      "kueue-still-susp",
				Namespace: "default",
				UID:       "uid-kueue-still-susp",
			},
			Spec: batchv1.JobSpec{
				Suspend: ptr.To(true),
			},
		}
		pod := &corev1.Pod{
			ObjectMeta: metav1.ObjectMeta{
				Name:      "kueue-still-susp-0",
				Namespace: "default",
				UID:       "uid-susp-pod-0",
				Labels: map[string]string{
					workload.LabelEnabled:      "true",
					workload.LabelBatchJobName: "kueue-still-susp",
				},
				OwnerReferences: []metav1.OwnerReference{{
					APIVersion:         "batch/v1",
					Kind:               workload.KindJob,
					Name:               "kueue-still-susp",
					UID:                "uid-kueue-still-susp",
					Controller:         ptr.To(true),
					BlockOwnerDeletion: ptr.To(true),
				}},
			},
			Spec: corev1.PodSpec{
				NodeName:   "node-a",
				Containers: []corev1.Container{{Name: "trainer", Image: "pytorch:2.5"}},
			},
		}
		sm := &unstructured.Unstructured{
			Object: map[string]interface{}{
				"apiVersion": "hibernaut.gke.io/v1alpha1",
				"kind":       "Hibernaut",
				"metadata": map[string]interface{}{
					"name":      "kueue-still-susp",
					"namespace": "default",
				},
				"spec": map[string]interface{}{
					"workloadKind": workload.KindJob,
					"workloadName": "kueue-still-susp",
					"logicalKey":   "default/kueue-still-susp",
				},
				"status": map[string]interface{}{
					"phase":                "Snapshotting",
					"inProgressSnapshotID": snapID,
					"activePod":            pod.Name,
					"currentNode":          "node-a",
					"kueueEvicted":         true,
				},
			},
		}

		k8sClient := k8sfake.NewSimpleClientset(job, pod)
		dynClient := dynamicfake.NewSimpleDynamicClientWithCustomListKinds(runtime.NewScheme(), listKinds, sm)
		agent := &HibernautAgent{
			cfg:       &types.AgentConfig{NodeName: "node-a", Storage: types.StorageSpec{BasePath: t.TempDir()}},
			nodeName:  "node-a",
			clientset: k8sClient,
			dynClient: dynClient,
			gcsClient: gcsClient,
			log:       logr.Discard(),
		}

		agent.promoteCommittedCapture(ctx, pod, snapID, "test-bkt", "", "", "", "", "trainer",
			time.Now().Add(-5*time.Second), time.Second, 2048, 250, "",
			captureIntent{
				shouldCapture:  true,
				isKueueSuspend: true,
				disownPod:      false,
				postPhase:      "Suspended",
				reasonLabel:    "KueuePreemption",
			})

		afterSM, err := dynClient.Resource(hibernautGVR).Namespace("default").Get(ctx, "kueue-still-susp", metav1.GetOptions{})
		if err != nil {
			t.Fatal(err)
		}
		gotPhase, _, _ := unstructured.NestedString(afterSM.Object, "status", "phase")
		gotKE, _, _ := unstructured.NestedBool(afterSM.Object, "status", "kueueEvicted")
		if gotPhase != "Suspended" || !gotKE {
			t.Fatalf("expected genuinely suspended Job to promote phase=Suspended kueueEvicted=true, got phase=%q kueueEvicted=%v",
				gotPhase, gotKE)
		}
	})
}

func TestRC12Batch3AgentPreemptionDisownClearsStaleDisownedReason(t *testing.T) {
	ctx := context.Background()
	origDelay := agentDisownWatchFlushDelay
	agentDisownWatchFlushDelay = time.Millisecond
	t.Cleanup(func() { agentDisownWatchFlushDelay = origDelay })

	pod := &corev1.Pod{
		ObjectMeta: metav1.ObjectMeta{
			Name:      "readopted-runner-0",
			Namespace: "default",
			UID:       "uid-readopted-runner-0",
			Labels: map[string]string{
				workload.LabelEnabled:      "true",
				workload.LabelMigration:    "readopted-runner",
				workload.LabelBatchJobName: "readopted-runner",
			},
			Annotations: map[string]string{
				workload.AnnotationDisownedReason: workload.DisownedReasonStuckPendingRecreate,
			},
			OwnerReferences: []metav1.OwnerReference{{
				APIVersion:         "batch/v1",
				Kind:               workload.KindJob,
				Name:               "readopted-runner",
				UID:                "uid-job-readopted-runner",
				Controller:         ptr.To(true),
				BlockOwnerDeletion: ptr.To(true),
			}},
			Finalizers: []string{workload.JobTrackingFinalizer},
		},
		Spec: corev1.PodSpec{
			NodeName:   "node-a",
			Containers: []corev1.Container{{Name: "trainer", Image: "pytorch:2.5"}},
		},
		Status: corev1.PodStatus{Phase: corev1.PodRunning},
	}

	k8sClient := k8sfake.NewSimpleClientset(pod)
	agent := &HibernautAgent{
		cfg:       &types.AgentConfig{NodeName: "node-a", Storage: types.StorageSpec{BasePath: t.TempDir()}},
		nodeName:  "node-a",
		clientset: k8sClient,
		log:       logr.Discard(),
	}
	if !agent.disownPodMetadataOnly(ctx, pod) {
		t.Fatalf("expected agent disownPodMetadataOnly to succeed")
	}
	updated, err := k8sClient.CoreV1().Pods("default").Get(ctx, pod.Name, metav1.GetOptions{})
	if err != nil {
		t.Fatalf("Get Pod: %v", err)
	}
	if updated.Annotations[workload.AnnotationDisownedOnPreemption] != "true" {
		t.Fatalf("expected %s=true after preemption disown, got %+v", workload.AnnotationDisownedOnPreemption, updated.Annotations)
	}
	if got := updated.Annotations[workload.AnnotationDisownedReason]; got != "" {
		t.Fatalf("agent preemption disown must strip stale %s, got %q", workload.AnnotationDisownedReason, got)
	}
}
