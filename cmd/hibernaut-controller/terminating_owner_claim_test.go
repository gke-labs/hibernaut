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
	"sync/atomic"
	"testing"
	"time"

	"github.com/go-logr/logr"
	appsv1 "k8s.io/api/apps/v1"
	batchv1 "k8s.io/api/batch/v1"
	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"k8s.io/apimachinery/pkg/types"
	dynamicfake "k8s.io/client-go/dynamic/fake"
	k8sfake "k8s.io/client-go/kubernetes/fake"
	k8stesting "k8s.io/client-go/testing"
	"k8s.io/utils/ptr"

	"github.com/gke-labs/hibernaut/pkg/workload"
)

func TestClaimRestoreTargetTerminatingMissingOwner(t *testing.T) {
	ctx := context.Background()
	now := metav1.NewTime(time.Date(2026, 12, 15, 16, 0, 0, 0, time.UTC))
	listKinds := map[schema.GroupVersionResource]string{
		hibernautGVR:  "HibernautList",
		jobSetGVR:     "JobSetList",
		pyTorchJobGVR: "PyTorchJobList",
	}

	makePod := func(terminating bool, ownerUID types.UID) *corev1.Pod {
		p := &corev1.Pod{
			ObjectMeta: metav1.ObjectMeta{
				Name:      "train-1-abc",
				Namespace: "default",
				UID:       types.UID("pod-uid-1"),
				Labels: map[string]string{
					"hibernaut.gke.io/enabled": "true",
					workload.LabelMigration:    "job-train-1",
				},
				Annotations: map[string]string{
					"hibernaut.gke.io/enabled":       "true",
					"hibernaut.gke.io/injected":      "true",
					workload.AnnotationMigrationName: "job-train-1",
				},
				OwnerReferences: []metav1.OwnerReference{{
					APIVersion:         "batch/v1",
					Kind:               workload.KindJob,
					Name:               "train-1",
					UID:                ownerUID,
					Controller:         ptr.To(true),
					BlockOwnerDeletion: ptr.To(true),
				}},
			},
			Spec: corev1.PodSpec{
				NodeName: "node-a",
				Containers: []corev1.Container{{
					Name:  "trainer",
					Image: "ubuntu:24.04",
				}},
			},
		}
		if terminating {
			p.DeletionTimestamp = &now
		}
		return p
	}

	makeSM := func(pod *corev1.Pod, ownerUID types.UID, activePodUID string, overrideFP string) *unstructured.Unstructured {
		fp := workload.ComputePodSpecFingerprint(workload.KindJob, &pod.Spec)
		if overrideFP != "" {
			fp = overrideFP
		}
		return &unstructured.Unstructured{
			Object: map[string]interface{}{
				"apiVersion": "hibernaut.gke.io/v1alpha1",
				"kind":       "Hibernaut",
				"metadata": map[string]interface{}{
					"name":      "job-train-1",
					"namespace": "default",
					"ownerReferences": []interface{}{
						map[string]interface{}{
							"apiVersion": "batch/v1",
							"kind":       workload.KindJob,
							"name":       "train-1",
							"uid":        string(ownerUID),
						},
					},
				},
				"spec": map[string]interface{}{
					"workloadKind":    workload.KindJob,
					"workloadName":    "train-1",
					"specFingerprint": fp,
				},
				"status": map[string]interface{}{
					"phase":        "Running",
					"currentNode":  "node-a",
					"activePodUID": activePodUID,
				},
			},
		}
	}

	// Happy path: terminating Job Pod with NotFound root Job and matching Hibernaut CR succeeds.
	t.Run("terminating_job_pod_with_matching_cr_allowed", func(t *testing.T) {
		pod := makePod(true, "job-uid-1")
		sm := makeSM(pod, "job-uid-1", "pod-uid-1", "")
		kc := k8sfake.NewSimpleClientset(pod)
		dc := dynamicfake.NewSimpleDynamicClientWithCustomListKinds(runtime.NewScheme(), listKinds, sm)
		ctrl := &Controller{clientset: kc, dynClient: dc, log: logr.Discard()}
		notFound, err := ctrl.claimRestoreTargetScoped(ctx, "node-a", "default", pod.Name, "pod-uid-1", "job-train-1")
		if err != nil || notFound {
			t.Fatalf("expected claim allowed, got notFound=%v err=%v", notFound, err)
		}
	})

	// Negative cases must all return typed 403 (isAgentActionForbiddenError).
	for _, tc := range []struct {
		name         string
		terminating  bool
		includeSM    bool
		podOwnerUID  types.UID
		smOwnerUID   types.UID
		activePodUID string
		overrideFP   string
	}{
		{name: "non_terminating_denied", terminating: false, includeSM: true, podOwnerUID: "job-uid-1", smOwnerUID: "job-uid-1", activePodUID: "pod-uid-1"},
		{name: "missing_cr_denied", terminating: true, includeSM: false, podOwnerUID: "job-uid-1"},
		{name: "owner_uid_mismatch_denied", terminating: true, includeSM: true, podOwnerUID: "job-uid-1", smOwnerUID: "job-uid-other", activePodUID: "pod-uid-1"},
		{name: "active_pod_uid_mismatch_denied", terminating: true, includeSM: true, podOwnerUID: "job-uid-1", smOwnerUID: "job-uid-1", activePodUID: "pod-uid-other"},
		{name: "spec_fingerprint_mismatch_denied", terminating: true, includeSM: true, podOwnerUID: "job-uid-1", smOwnerUID: "job-uid-1", activePodUID: "pod-uid-1", overrideFP: "deadbeef"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			pod := makePod(tc.terminating, tc.podOwnerUID)
			var objs []runtime.Object
			if tc.includeSM {
				objs = append(objs, makeSM(pod, tc.smOwnerUID, tc.activePodUID, tc.overrideFP))
			}
			kc := k8sfake.NewSimpleClientset(pod)
			dc := dynamicfake.NewSimpleDynamicClientWithCustomListKinds(runtime.NewScheme(), listKinds, objs...)
			ctrl := &Controller{clientset: kc, dynClient: dc, log: logr.Discard()}
			_, err := ctrl.claimRestoreTargetScoped(ctx, "node-a", "default", pod.Name, "pod-uid-1", "job-train-1")
			if err == nil {
				t.Fatalf("expected error for %s, got nil", tc.name)
			}
			if !isAgentActionForbiddenError(err) {
				t.Fatalf("expected typed 403 agent-action denial for %s, got %T: %v", tc.name, err, err)
			}
		})
	}

	// A live Job with a different UID must NOT trigger missing-owner fallback (returns typed 403).
	t.Run("live_job_uid_mismatch_denied", func(t *testing.T) {
		pod := makePod(true, "job-uid-1")
		sm := makeSM(pod, "job-uid-1", "pod-uid-1", "")
		liveJob := &batchv1.Job{
			ObjectMeta: metav1.ObjectMeta{
				Name:      "train-1",
				Namespace: "default",
				UID:       types.UID("job-uid-different"),
			},
		}
		kc := k8sfake.NewSimpleClientset(pod, liveJob)
		dc := dynamicfake.NewSimpleDynamicClientWithCustomListKinds(runtime.NewScheme(), listKinds, sm)
		ctrl := &Controller{clientset: kc, dynClient: dc, log: logr.Discard()}
		_, err := ctrl.claimRestoreTargetScoped(ctx, "node-a", "default", pod.Name, "pod-uid-1", "job-train-1")
		if err == nil || !isAgentActionForbiddenError(err) {
			t.Fatalf("expected typed 403 denial on live Job UID mismatch, got %T: %v", err, err)
		}
	})

	// NoMatchError on PyTorchJob CRD does not count as NotFound and fails closed with typed 403.
	t.Run("no_match_error_does_not_trigger_fallback", func(t *testing.T) {
		ptjPod := &corev1.Pod{
			ObjectMeta: metav1.ObjectMeta{
				Name:              "ptj-1-master-0",
				Namespace:         "default",
				UID:               types.UID("pod-ptj-1"),
				DeletionTimestamp: &now,
				Labels: map[string]string{
					"hibernaut.gke.io/enabled":       "true",
					workload.LabelPyTorchJobName:     "ptj-1",
					workload.LabelPyTorchReplicaType: "master",
				},
				Annotations: map[string]string{
					"hibernaut.gke.io/enabled":  "true",
					"hibernaut.gke.io/injected": "true",
				},
				OwnerReferences: []metav1.OwnerReference{{
					APIVersion:         "kubeflow.org/v1",
					Kind:               workload.KindPyTorchJob,
					Name:               "ptj-1",
					UID:                types.UID("ptj-uid-1"),
					Controller:         ptr.To(true),
					BlockOwnerDeletion: ptr.To(true),
				}},
			},
			Spec: corev1.PodSpec{
				NodeName:   "node-a",
				Containers: []corev1.Container{{Name: "trainer", Image: "ubuntu:24.04"}},
			},
		}
		target, ok := workload.ResolvePodTarget(ptjPod)
		if !ok {
			t.Fatal("failed to resolve PyTorchJob pod target")
		}
		ptjPod.Annotations[workload.AnnotationMigrationName] = target.HibernautName
		sm := &unstructured.Unstructured{
			Object: map[string]interface{}{
				"apiVersion": "hibernaut.gke.io/v1alpha1",
				"kind":       "Hibernaut",
				"metadata": map[string]interface{}{
					"name":      target.HibernautName,
					"namespace": "default",
					"ownerReferences": []interface{}{
						map[string]interface{}{
							"apiVersion": "kubeflow.org/v1",
							"kind":       workload.KindPyTorchJob,
							"name":       "ptj-1",
							"uid":        "ptj-uid-1",
						},
					},
				},
				"spec": map[string]interface{}{
					"workloadKind":    workload.KindPyTorchJob,
					"workloadName":    "ptj-1",
					"specFingerprint": workload.ComputePodSpecFingerprint(workload.KindPyTorchJob, &ptjPod.Spec),
				},
				"status": map[string]interface{}{
					"phase":        "Migrating",
					"activePodUID": "pod-ptj-1",
				},
			},
		}
		kc := k8sfake.NewSimpleClientset(ptjPod)
		dc := dynamicfake.NewSimpleDynamicClientWithCustomListKinds(runtime.NewScheme(), listKinds, sm)
		dc.PrependReactor("get", "pytorchjobs", func(action k8stesting.Action) (bool, runtime.Object, error) {
			return true, nil, &meta.NoResourceMatchError{PartialResource: pyTorchJobGVR}
		})
		ctrl := &Controller{clientset: kc, dynClient: dc, log: logr.Discard()}
		_, err := ctrl.claimRestoreTargetScoped(ctx, "node-a", "default", ptjPod.Name, "pod-ptj-1", target.HibernautName)
		if err == nil || !isAgentActionForbiddenError(err) {
			t.Fatalf("expected typed 403 denial on NoResourceMatchError, got %T: %v", err, err)
		}
	})

	// Empty activePodUID is allowed when ownerReference UID and specFingerprint match.
	t.Run("terminating_job_pod_empty_active_pod_uid_allowed", func(t *testing.T) {
		pod := makePod(true, "job-uid-1")
		sm := makeSM(pod, "job-uid-1", "", "")
		kc := k8sfake.NewSimpleClientset(pod)
		dc := dynamicfake.NewSimpleDynamicClientWithCustomListKinds(runtime.NewScheme(), listKinds, sm)
		ctrl := &Controller{clientset: kc, dynClient: dc, log: logr.Discard()}
		notFound, err := ctrl.claimRestoreTargetScoped(ctx, "node-a", "default", pod.Name, "pod-uid-1", "job-train-1")
		if err != nil || notFound {
			t.Fatalf("expected claim allowed with empty activePodUID, got notFound=%v err=%v", notFound, err)
		}
	})

	// StatefulSet with direct controller ownerReference and matching CR is allowed when missing.
	t.Run("terminating_statefulset_pod_allowed", func(t *testing.T) {
		stsPod := &corev1.Pod{
			ObjectMeta: metav1.ObjectMeta{
				Name:              "sts-train-0",
				Namespace:         "default",
				UID:               types.UID("pod-sts-1"),
				DeletionTimestamp: &now,
				Labels: map[string]string{
					workload.LabelEnabled:            "true",
					workload.LabelAllowStatefulSet:   "true",
					workload.LabelStatefulSetPodName: "sts-train-0",
				},
				Annotations: map[string]string{
					workload.LabelEnabled:       "true",
					"hibernaut.gke.io/injected": "true",
				},
				OwnerReferences: []metav1.OwnerReference{{
					APIVersion:         "apps/v1",
					Kind:               workload.KindStatefulSet,
					Name:               "sts-train",
					UID:                types.UID("sts-uid-1"),
					Controller:         ptr.To(true),
					BlockOwnerDeletion: ptr.To(true),
				}},
			},
			Spec: corev1.PodSpec{
				NodeName:   "node-a",
				Containers: []corev1.Container{{Name: "trainer", Image: "ubuntu:24.04"}},
			},
		}
		target, ok := workload.ResolvePodTarget(stsPod)
		if !ok || target.WorkloadKind != workload.KindStatefulSet {
			t.Fatalf("expected StatefulSet target, got ok=%v target=%+v", ok, target)
		}
		stsPod.Annotations[workload.AnnotationMigrationName] = target.HibernautName
		sm := &unstructured.Unstructured{
			Object: map[string]interface{}{
				"apiVersion": "hibernaut.gke.io/v1alpha1",
				"kind":       "Hibernaut",
				"metadata": map[string]interface{}{
					"name":      target.HibernautName,
					"namespace": "default",
					"ownerReferences": []interface{}{
						map[string]interface{}{
							"apiVersion": "apps/v1",
							"kind":       workload.KindStatefulSet,
							"name":       "sts-train",
							"uid":        "sts-uid-1",
						},
					},
				},
				"spec": map[string]interface{}{
					"workloadKind":    workload.KindStatefulSet,
					"workloadName":    "sts-train",
					"specFingerprint": workload.ComputePodSpecFingerprint(workload.KindStatefulSet, &stsPod.Spec),
				},
				"status": map[string]interface{}{
					"phase":        "Running",
					"currentNode":  "node-a",
					"activePodUID": "pod-sts-1",
				},
			},
		}
		kc := k8sfake.NewSimpleClientset(stsPod)
		dc := dynamicfake.NewSimpleDynamicClientWithCustomListKinds(runtime.NewScheme(), listKinds, sm)
		ctrl := &Controller{clientset: kc, dynClient: dc, log: logr.Discard()}
		notFound, err := ctrl.claimRestoreTargetScoped(ctx, "node-a", "default", stsPod.Name, "pod-sts-1", target.HibernautName)
		if err != nil || notFound {
			t.Fatalf("expected StatefulSet terminating claim allowed, got notFound=%v err=%v", notFound, err)
		}
	})

	// JobSet fails closed with typed 403 (Pod's direct controller owner is child Job, not JobSet).
	t.Run("terminating_jobset_pod_denied", func(t *testing.T) {
		jsPod := &corev1.Pod{
			ObjectMeta: metav1.ObjectMeta{
				Name:              "js-1-worker-0-0-abc",
				Namespace:         "default",
				UID:               types.UID("pod-js-1"),
				DeletionTimestamp: &now,
				Labels: map[string]string{
					workload.LabelEnabled:           "true",
					workload.LabelJobSetName:        "js-1",
					workload.LabelReplicatedJobName: "worker",
					workload.LabelJobIndex:          "0",
					workload.LabelBatchJobName:      "js-1-worker-0",
					workload.LabelCompletionIndex:   "0",
				},
				Annotations: map[string]string{
					workload.LabelEnabled:       "true",
					"hibernaut.gke.io/injected": "true",
				},
				OwnerReferences: []metav1.OwnerReference{{
					APIVersion:         "batch/v1",
					Kind:               workload.KindJob,
					Name:               "js-1-worker-0",
					UID:                types.UID("child-job-uid-1"),
					Controller:         ptr.To(true),
					BlockOwnerDeletion: ptr.To(true),
				}},
			},
			Spec: corev1.PodSpec{
				NodeName:   "node-a",
				Containers: []corev1.Container{{Name: "trainer", Image: "ubuntu:24.04"}},
			},
		}
		target, ok := workload.ResolvePodTarget(jsPod)
		if !ok || target.WorkloadKind != workload.KindJobSet {
			t.Fatalf("expected JobSet target, got ok=%v target=%+v", ok, target)
		}
		jsPod.Annotations[workload.AnnotationMigrationName] = target.HibernautName
		childJob := &batchv1.Job{
			ObjectMeta: metav1.ObjectMeta{
				Name:      "js-1-worker-0",
				Namespace: "default",
				UID:       types.UID("child-job-uid-1"),
				OwnerReferences: []metav1.OwnerReference{{
					APIVersion:         "jobset.x-k8s.io/v1alpha2",
					Kind:               workload.KindJobSet,
					Name:               "js-1",
					UID:                types.UID("js-uid-1"),
					Controller:         ptr.To(true),
					BlockOwnerDeletion: ptr.To(true),
				}},
			},
		}
		sm := &unstructured.Unstructured{
			Object: map[string]interface{}{
				"apiVersion": "hibernaut.gke.io/v1alpha1",
				"kind":       "Hibernaut",
				"metadata": map[string]interface{}{
					"name":      target.HibernautName,
					"namespace": "default",
					"ownerReferences": []interface{}{
						map[string]interface{}{
							"apiVersion": "jobset.x-k8s.io/v1alpha2",
							"kind":       workload.KindJobSet,
							"name":       "js-1",
							"uid":        "js-uid-1",
						},
					},
				},
				"spec": map[string]interface{}{
					"workloadKind":    workload.KindJobSet,
					"workloadName":    "js-1",
					"specFingerprint": workload.ComputePodSpecFingerprint(workload.KindJobSet, &jsPod.Spec),
				},
				"status": map[string]interface{}{
					"phase":        "Running",
					"currentNode":  "node-a",
					"activePodUID": "pod-js-1",
				},
			},
		}
		kc := k8sfake.NewSimpleClientset(jsPod, childJob)
		dc := dynamicfake.NewSimpleDynamicClientWithCustomListKinds(runtime.NewScheme(), listKinds, sm)
		ctrl := &Controller{clientset: kc, dynClient: dc, log: logr.Discard()}
		_, err := ctrl.claimRestoreTargetScoped(ctx, "node-a", "default", jsPod.Name, "pod-js-1", target.HibernautName)
		if err == nil || !isAgentActionForbiddenError(err) {
			t.Fatalf("expected typed 403 denial for terminating JobSet Pod, got %T: %v", err, err)
		}
	})

	// Deployment fails closed with typed 403 (Pod's direct controller owner is ReplicaSet, not Deployment).
	t.Run("terminating_deployment_pod_denied", func(t *testing.T) {
		depPod := &corev1.Pod{
			ObjectMeta: metav1.ObjectMeta{
				Name:              "dep-train-rs-abc",
				Namespace:         "default",
				UID:               types.UID("pod-dep-1"),
				DeletionTimestamp: &now,
				Labels: map[string]string{
					workload.LabelEnabled: "true",
				},
				Annotations: map[string]string{
					workload.LabelEnabled:       "true",
					"hibernaut.gke.io/injected": "true",
				},
				OwnerReferences: []metav1.OwnerReference{{
					APIVersion:         "apps/v1",
					Kind:               workload.KindReplicaSet,
					Name:               "dep-train-rs",
					UID:                types.UID("rs-uid-1"),
					Controller:         ptr.To(true),
					BlockOwnerDeletion: ptr.To(true),
				}},
			},
			Spec: corev1.PodSpec{
				NodeName:   "node-a",
				Containers: []corev1.Container{{Name: "trainer", Image: "ubuntu:24.04"}},
			},
		}
		rs := &appsv1.ReplicaSet{
			ObjectMeta: metav1.ObjectMeta{
				Name:      "dep-train-rs",
				Namespace: "default",
				UID:       types.UID("rs-uid-1"),
				OwnerReferences: []metav1.OwnerReference{{
					APIVersion:         "apps/v1",
					Kind:               workload.KindDeployment,
					Name:               "dep-train",
					UID:                types.UID("dep-uid-1"),
					Controller:         ptr.To(true),
					BlockOwnerDeletion: ptr.To(true),
				}},
			},
		}
		dep := &appsv1.Deployment{
			ObjectMeta: metav1.ObjectMeta{
				Name:      "dep-train",
				Namespace: "default",
				UID:       types.UID("dep-uid-1"),
				Labels:    map[string]string{workload.LabelEnabled: "true"},
			},
			Spec: appsv1.DeploymentSpec{
				Replicas: ptr.To(int32(1)),
				Strategy: appsv1.DeploymentStrategy{Type: appsv1.RecreateDeploymentStrategyType},
				Template: corev1.PodTemplateSpec{Spec: *depPod.Spec.DeepCopy()},
			},
		}
		target, ok := workload.ResolveDeploymentPodTarget(depPod, dep.Name)
		if !ok || target.WorkloadKind != workload.KindDeployment {
			t.Fatalf("expected Deployment target, got ok=%v target=%+v", ok, target)
		}
		depPod.Annotations[workload.AnnotationMigrationName] = target.HibernautName
		kc := k8sfake.NewSimpleClientset(depPod, rs, dep)
		// First GET succeeds so resolvePodTargetDetailed resolves the Deployment target;
		// subsequent GET returns NotFound to simulate Deployment deletion before owner-chain check.
		var depGets atomic.Int32
		kc.PrependReactor("get", "deployments", func(action k8stesting.Action) (bool, runtime.Object, error) {
			if depGets.Add(1) > 1 {
				return true, nil, apierrors.NewNotFound(appsv1.Resource("deployments"), "dep-train")
			}
			return false, nil, nil
		})
		sm := &unstructured.Unstructured{
			Object: map[string]interface{}{
				"apiVersion": "hibernaut.gke.io/v1alpha1",
				"kind":       "Hibernaut",
				"metadata": map[string]interface{}{
					"name":      target.HibernautName,
					"namespace": "default",
					"ownerReferences": []interface{}{
						map[string]interface{}{
							"apiVersion": "apps/v1",
							"kind":       workload.KindDeployment,
							"name":       "dep-train",
							"uid":        "dep-uid-1",
						},
					},
				},
				"spec": map[string]interface{}{
					"workloadKind":    workload.KindDeployment,
					"workloadName":    "dep-train",
					"specFingerprint": workload.ComputePodSpecFingerprint(workload.KindDeployment, &depPod.Spec),
				},
				"status": map[string]interface{}{
					"phase":        "Running",
					"currentNode":  "node-a",
					"activePodUID": "pod-dep-1",
				},
			},
		}
		dc := dynamicfake.NewSimpleDynamicClientWithCustomListKinds(runtime.NewScheme(), listKinds, sm)
		ctrl := &Controller{clientset: kc, dynClient: dc, log: logr.Discard()}
		if reason := verifyTerminatingMissingOwnerClaim(target, depPod, sm, "pod-dep-1"); reason == "" {
			t.Fatal("expected verifyTerminatingMissingOwnerClaim to reject Deployment Pod without direct Deployment ownerReference")
		}
		_, err := ctrl.claimRestoreTargetScoped(ctx, "node-a", "default", depPod.Name, "pod-dep-1", target.HibernautName)
		if err == nil || !isAgentActionForbiddenError(err) {
			t.Fatalf("expected typed 403 denial for terminating Deployment Pod, got %T: %v", err, err)
		}
		if depGets.Load() < 2 {
			t.Fatalf("expected Deployment GET in both target resolution and owner-chain check, got %d", depGets.Load())
		}
	})

	// KindPod (standalone Pod with no controller ownerReference) cannot use missing-owner fallback.
	t.Run("terminating_kind_pod_no_missing_owner_fallback", func(t *testing.T) {
		standalonePod := &corev1.Pod{
			ObjectMeta: metav1.ObjectMeta{
				Name:              "standalone-train",
				Namespace:         "default",
				UID:               types.UID("pod-standalone-1"),
				DeletionTimestamp: &now,
				Labels:            map[string]string{workload.LabelEnabled: "true"},
				Annotations: map[string]string{
					workload.LabelEnabled:          "true",
					"hibernaut.gke.io/injected":    "true",
					workload.AnnotationWorkloadKey: "standalone-key",
				},
			},
			Spec: corev1.PodSpec{
				NodeName:   "node-a",
				Containers: []corev1.Container{{Name: "trainer", Image: "ubuntu:24.04"}},
			},
		}
		target, ok := workload.ResolvePodTarget(standalonePod)
		if !ok || target.WorkloadKind != workload.KindPod {
			t.Fatalf("expected KindPod target, got ok=%v target=%+v", ok, target)
		}
		sm := &unstructured.Unstructured{
			Object: map[string]interface{}{
				"apiVersion": "hibernaut.gke.io/v1alpha1",
				"kind":       "Hibernaut",
				"metadata":   map[string]interface{}{"name": target.HibernautName, "namespace": "default"},
				"spec": map[string]interface{}{
					"workloadKind":    workload.KindPod,
					"workloadName":    target.WorkloadName,
					"specFingerprint": workload.ComputePodSpecFingerprint(workload.KindPod, &standalonePod.Spec),
				},
				"status": map[string]interface{}{
					"phase":        "Running",
					"currentNode":  "node-a",
					"activePodUID": "pod-standalone-1",
				},
			},
		}
		if reason := verifyTerminatingMissingOwnerClaim(target, standalonePod, sm, "pod-standalone-1"); reason == "" {
			t.Fatal("expected verifyTerminatingMissingOwnerClaim to reject KindPod without controller ownerReference")
		}
	})
}
