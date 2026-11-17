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
	"os"
	"path/filepath"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/go-logr/logr"
	admissionv1 "k8s.io/api/admission/v1"
	batchv1 "k8s.io/api/batch/v1"
	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/api/resource"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/runtime/schema"
	k8syaml "k8s.io/apimachinery/pkg/util/yaml"
	dynamicfake "k8s.io/client-go/dynamic/fake"
	k8sfake "k8s.io/client-go/kubernetes/fake"
	"k8s.io/utils/ptr"

	"github.com/GoogleCloudPlatform/gke-hibernaut/pkg/gcsstore"
	"github.com/GoogleCloudPlatform/gke-hibernaut/pkg/workload"
	"github.com/ai-dynamo/snapshot/agent/pkg/nsmount"
)

func newAlpha12DynamicScheme(t *testing.T) (*runtime.Scheme, map[schema.GroupVersionResource]string) {
	t.Helper()
	scheme := runtime.NewScheme()
	if err := corev1.AddToScheme(scheme); err != nil {
		t.Fatal(err)
	}
	if err := batchv1.AddToScheme(scheme); err != nil {
		t.Fatal(err)
	}
	listKinds := map[schema.GroupVersionResource]string{
		hibernautGVR: "HibernautList",
		jobSetGVR:    "JobSetList",
	}
	return scheme, listKinds
}

func seedCommittedSnapshotFlatWithIndexNamespace(t *testing.T, client *gcsstore.Client, indexNS, snapID, containerName string) {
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
	origIso, origNS := client.NamespaceIsolation, client.Namespace
	client.NamespaceIsolation = false
	client.Namespace = indexNS
	defer func() {
		client.NamespaceIsolation = origIso
		client.Namespace = origNS
	}()
	sess, err := client.StartPipelinedUpload(ctx, tmp, snapID, containerName, logr.Discard())
	if err != nil {
		t.Fatalf("StartPipelinedUpload(%s): %v", snapID, err)
	}
	if _, err := sess.Finish(ctx); err != nil {
		t.Fatalf("Finish(%s): %v", snapID, err)
	}
}

func TestAlpha12CrossNamespaceLogicalKeyDeleteProtection(t *testing.T) {
	ctx := context.Background()
	scheme, listKinds := newAlpha12DynamicScheme(t)
	gcsClient, _ := newFakeControllerGCS(t, "shared-state-bkt", "hibernaut")

	bobSnap := workload.FormatShardedSnapshotID("bob-job-0", time.Unix(1792000001, 0))
	seedCommittedSnapshotInFakeGCS(t, gcsClient, "tester-bob", bobSnap, "trainer")
	if err := gcsClient.SaveWorkloadState(ctx, gcsstore.WorkloadState{
		LogicalKey:      "tester-bob/bob-job",
		Namespace:       "tester-bob",
		WorkloadKind:    "Job",
		WorkloadName:    "bob-job",
		ContainerName:   "trainer",
		LastSnapshotID:  bobSnap,
		SnapshotBucket:  "shared-state-bkt",
		Phase:           "Migrating",
		PreemptionCount: 3,
		UpdatedAt:       time.Now().UTC(),
	}); err != nil {
		t.Fatalf("SaveWorkloadState(bob): %v", err)
	}

	delTime := metav1.NewTime(time.Now().UTC().Add(-10 * time.Second))
	forgedAliceSM := &unstructured.Unstructured{
		Object: map[string]interface{}{
			"apiVersion": "hibernaut.gke.io/v1alpha1",
			"kind":       "Hibernaut",
			"metadata": map[string]interface{}{
				"name":              "alice-job",
				"namespace":         "tester-alice",
				"deletionTimestamp": delTime.Format(time.RFC3339),
				"finalizers":        []interface{}{gcFinalizer},
			},
			"spec": map[string]interface{}{
				"logicalKey":   "tester-bob/bob-job",
				"workloadKind": "Job",
				"workloadName": "alice-job",
			},
			"status": map[string]interface{}{
				"phase": "Resumed",
			},
		},
	}

	k8sClient := k8sfake.NewSimpleClientset()
	dynClient := dynamicfake.NewSimpleDynamicClientWithCustomListKinds(scheme, listKinds, forgedAliceSM)
	ctrl := &Controller{
		clientset:           k8sClient,
		dynClient:           dynClient,
		gcsClient:           gcsClient,
		stateBucketExplicit: true,
		storageURI:          "gs://shared-state-bkt/hibernaut",
		log:                 logr.Discard(),
	}

	ctrl.reconcileHibernautsAndGC(ctx, map[string]bool{})

	bobWS, err := gcsClient.LoadWorkloadState(ctx, "tester-bob/bob-job")
	if err != nil {
		t.Fatalf("LoadWorkloadState(tester-bob/bob-job) after forged alice delete: %v", err)
	}
	if bobWS == nil || bobWS.LastSnapshotID != bobSnap || bobWS.Namespace != "tester-bob" || bobWS.PreemptionCount != 3 {
		t.Fatalf("expected tester-bob/bob-job state.json to remain intact (%q), got %+v", bobSnap, bobWS)
	}

	updatedAlice, err := dynClient.Resource(hibernautGVR).Namespace("tester-alice").Get(ctx, "alice-job", metav1.GetOptions{})
	if err != nil {
		t.Fatalf("expected alice-job CR to still exist in fake client after finalizer update: %v", err)
	}
	if slices.Contains(updatedAlice.GetFinalizers(), gcFinalizer) {
		t.Fatalf("expected gcFinalizer to be stripped from forged alice-job CR so deletion completes, got %v", updatedAlice.GetFinalizers())
	}

	// Also verify stale-CR reset path (resetStaleHibernautForRecreatedWorkload) refuses cross-namespace DeleteWorkloadState.
	staleForgedAlice := &unstructured.Unstructured{
		Object: map[string]interface{}{
			"apiVersion": "hibernaut.gke.io/v1alpha1",
			"kind":       "Hibernaut",
			"metadata": map[string]interface{}{
				"name":       "alice-recreated",
				"namespace":  "tester-alice",
				"uid":        "uid-alice-stale",
				"finalizers": []interface{}{gcFinalizer},
			},
			"spec": map[string]interface{}{
				"logicalKey":   "tester-bob/bob-job",
				"workloadKind": "Job",
				"workloadName": "alice-recreated",
			},
		},
	}
	if _, err := dynClient.Resource(hibernautGVR).Namespace("tester-alice").Create(ctx, staleForgedAlice, metav1.CreateOptions{}); err != nil {
		t.Fatalf("create staleForgedAlice: %v", err)
	}
	ctrl.resetStaleHibernautForRecreatedWorkload(ctx, staleForgedAlice, workload.Target{
		Namespace:     "tester-alice",
		HibernautName: "alice-recreated",
		WorkloadKind:  "Job",
		WorkloadName:  "alice-recreated",
		LogicalKey:    "tester-alice/alice-recreated",
	}, nil, false)

	bobWSAfterReset, err := gcsClient.LoadWorkloadState(ctx, "tester-bob/bob-job")
	if err != nil || bobWSAfterReset == nil || bobWSAfterReset.LastSnapshotID != bobSnap {
		t.Fatalf("expected tester-bob/bob-job state.json to survive stale-CR reset of forged alice CR, got ws=%+v err=%v", bobWSAfterReset, err)
	}
}

func TestAlpha12CrossNamespaceLogicalKeyCrossClusterOverwriteProtection(t *testing.T) {
	ctx := context.Background()
	scheme, listKinds := newAlpha12DynamicScheme(t)
	gcsClient, _ := newFakeControllerGCS(t, "shared-state-bkt", "hibernaut")

	bobSnap := workload.FormatShardedSnapshotID("bob-job-0", time.Unix(1792000010, 0))
	aliceSnap := workload.FormatShardedSnapshotID("alice-job-0", time.Unix(1792000020, 0))
	seedCommittedSnapshotInFakeGCS(t, gcsClient, "tester-bob", bobSnap, "trainer")
	seedCommittedSnapshotInFakeGCS(t, gcsClient, "tester-alice", aliceSnap, "trainer")

	if err := gcsClient.SaveWorkloadState(ctx, gcsstore.WorkloadState{
		LogicalKey:     "tester-bob/bob-job",
		Namespace:      "tester-bob",
		WorkloadKind:   "Job",
		WorkloadName:   "bob-job",
		ContainerName:  "trainer",
		LastSnapshotID: bobSnap,
		SnapshotBucket: "shared-state-bkt",
		Phase:          "Migrating",
		UpdatedAt:      time.Now().UTC(),
	}); err != nil {
		t.Fatalf("SaveWorkloadState(bob): %v", err)
	}

	delTime := metav1.NewTime(time.Now().UTC().Add(-5 * time.Second))
	forgedCrossClusterAlice := &unstructured.Unstructured{
		Object: map[string]interface{}{
			"apiVersion": "hibernaut.gke.io/v1alpha1",
			"kind":       "Hibernaut",
			"metadata": map[string]interface{}{
				"name":              "alice-job",
				"namespace":         "tester-alice",
				"deletionTimestamp": delTime.Format(time.RFC3339),
				"finalizers":        []interface{}{gcFinalizer},
				"annotations": map[string]interface{}{
					workload.AnnotationCrossCluster: "true",
				},
			},
			"spec": map[string]interface{}{
				"logicalKey":   "tester-bob/bob-job",
				"workloadKind": "Job",
				"workloadName": "alice-job",
			},
			"status": map[string]interface{}{
				"phase":          "Migrating",
				"crossCluster":   true,
				"lastSnapshotID": aliceSnap,
				"snapshotBucket": "shared-state-bkt",
				"containerName":  "trainer",
			},
		},
	}

	k8sClient := k8sfake.NewSimpleClientset()
	dynClient := dynamicfake.NewSimpleDynamicClientWithCustomListKinds(scheme, listKinds, forgedCrossClusterAlice)
	ctrl := &Controller{
		clientset:           k8sClient,
		dynClient:           dynClient,
		gcsClient:           gcsClient,
		stateBucketExplicit: true,
		storageURI:          "gs://shared-state-bkt/hibernaut",
		log:                 logr.Discard(),
	}

	// Direct sync calls (both empty logicalKey reading spec.logicalKey and explicit cross-namespace logicalKey) must refuse.
	ctrl.syncWorkloadStateToGCS(ctx, forgedCrossClusterAlice, "")
	ctrl.syncWorkloadStateToGCS(ctx, forgedCrossClusterAlice, "tester-bob/bob-job")
	// Delete/GC preservation path with cross-cluster: "true" must also refuse overwriting bob's state.json.
	ctrl.reconcileHibernautsAndGC(ctx, map[string]bool{})

	bobWS, err := gcsClient.LoadWorkloadState(ctx, "tester-bob/bob-job")
	if err != nil {
		t.Fatalf("LoadWorkloadState(tester-bob/bob-job): %v", err)
	}
	if bobWS == nil || bobWS.LastSnapshotID != bobSnap || bobWS.Namespace != "tester-bob" {
		t.Fatalf("forged cross-cluster alice CR overwrote tester-bob/bob-job state.json: got %+v, want snap=%q ns=tester-bob", bobWS, bobSnap)
	}
}

func TestAlpha12HydrationRejectsPoisonedWorkloadStateNamespace(t *testing.T) {
	ctx := context.Background()
	scheme, listKinds := newAlpha12DynamicScheme(t)
	gcsClient, _ := newFakeControllerGCS(t, "shared-state-bkt", "hibernaut")
	gcsClient.NamespaceIsolation = true

	aliceSnap := workload.FormatShardedSnapshotID("alice-secret-0", time.Unix(1792000030, 0))
	seedCommittedSnapshotInFakeGCS(t, gcsClient, "tester-alice", aliceSnap, "trainer")

	// Simulate pre-populated/poisoned state.json at tester-bob/bob-job pointing to Namespace: "tester-alice" and aliceSnap.
	if err := gcsClient.SaveWorkloadState(ctx, gcsstore.WorkloadState{
		LogicalKey:     "tester-bob/bob-job",
		Namespace:      "tester-alice",
		WorkloadKind:   "Job",
		WorkloadName:   "bob-job",
		ContainerName:  "trainer",
		LastSnapshotID: aliceSnap,
		SnapshotBucket: "shared-state-bkt",
		Phase:          "Migrating",
		UpdatedAt:      time.Now().UTC(),
	}); err != nil {
		t.Fatalf("SaveWorkloadState(poisoned bob): %v", err)
	}

	k8sClient := k8sfake.NewSimpleClientset()
	dynClient := dynamicfake.NewSimpleDynamicClientWithCustomListKinds(scheme, listKinds)
	ctrl := &Controller{
		clientset:           k8sClient,
		dynClient:           dynClient,
		gcsClient:           gcsClient,
		stateBucketExplicit: true,
		storageURI:          "gs://shared-state-bkt/hibernaut",
		log:                 logr.Discard(),
	}

	dmBob := desiredMigration{
		Namespace:      "tester-bob",
		Name:           "bob-job",
		LogicalKey:     "tester-bob/bob-job",
		WorkloadKind:   "Job",
		WorkloadName:   "bob-job",
		FallbackPolicy: "ColdRestart",
	}
	_, status, hydratedSnap, hydErr := ctrl.buildHydratedHibernautInMemory(ctx, dmBob, false)
	if hydErr != nil {
		t.Fatalf("unexpected error ignoring cross-namespace WorkloadState: %v", hydErr)
	}
	phase, _ := status["phase"].(string)
	lastSnap, _ := status["lastSnapshotID"].(string)
	if phase != "Pending" || lastSnap != "" || hydratedSnap != "" {
		t.Fatalf("expected buildHydratedHibernautInMemory in tester-bob to reject WorkloadState with Namespace=tester-alice (phase=Pending, lastSnapshotID=\"\"), got phase=%q lastSnapshotID=%q hydratedSnap=%q", phase, lastSnap, hydratedSnap)
	}
}

func TestAlpha12SnapshotResolutionEnforcesIndexNamespaceWhenIsolationDisabled(t *testing.T) {
	ctx := context.Background()
	scheme, listKinds := newAlpha12DynamicScheme(t)
	gcsClient, _ := newFakeControllerGCS(t, "shared-flat-bkt", "hibernaut")
	gcsClient.NamespaceIsolation = false
	gcsClient.Namespace = ""

	aliceSnap := workload.FormatShardedSnapshotID("alice-flat-0", time.Unix(1792000040, 0))
	seedCommittedSnapshotFlatWithIndexNamespace(t, gcsClient, "tester-alice", aliceSnap, "trainer")

	bobJob := &batchv1.Job{
		ObjectMeta: metav1.ObjectMeta{
			Name:      "bob-job",
			Namespace: "tester-bob",
			UID:       "uid-bob-flat-job",
		},
	}
	bobSM := &unstructured.Unstructured{
		Object: map[string]interface{}{
			"apiVersion": "hibernaut.gke.io/v1alpha1",
			"kind":       "Hibernaut",
			"metadata": map[string]interface{}{
				"name":      "bob-job",
				"namespace": "tester-bob",
				"ownerReferences": []interface{}{
					map[string]interface{}{
						"apiVersion": "batch/v1",
						"kind":       "Job",
						"name":       "bob-job",
						"uid":        "uid-bob-flat-job",
						"controller": true,
					},
				},
			},
			"spec": map[string]interface{}{
				"logicalKey":     "tester-bob/bob-job",
				"workloadKind":   "Job",
				"workloadName":   "bob-job",
				"fallbackPolicy": "ColdRestart",
			},
			"status": map[string]interface{}{
				"phase":          "Migrating",
				"lastSnapshotID": aliceSnap,
				"snapshotBucket": "shared-flat-bkt",
				"containerName":  "trainer",
			},
		},
	}

	k8sClient := k8sfake.NewSimpleClientset(bobJob)
	dynClient := dynamicfake.NewSimpleDynamicClientWithCustomListKinds(scheme, listKinds, bobSM)
	ctrl := &Controller{
		clientset:           k8sClient,
		dynClient:           dynClient,
		gcsClient:           gcsClient,
		stateBucketExplicit: true,
		storageURI:          "gs://shared-flat-bkt/hibernaut",
		prestopHMACKey:      []byte("0123456789abcdef0123456789abcdef"),
		log:                 logr.Discard(),
	}

	// Same-namespace lookup for tester-alice succeeds even with NamespaceIsolation=false.
	if cand, bkt, ok, err := ctrl.resolveCommittedSnapshotContainerAndBucketWithNSChecked(ctx, "tester-alice", nil, aliceSnap, "trainer"); !ok || err != nil || cand != "trainer" || bkt != "shared-flat-bkt" {
		t.Fatalf("expected tester-alice snapshot resolution to succeed, got cand=%q bkt=%q ok=%v err=%v", cand, bkt, ok, err)
	}

	// Cross-namespace lookup for tester-bob MUST refuse a snapshot whose SnapshotIndex.Namespace == "tester-alice".
	if cand, bkt, ok, err := ctrl.resolveCommittedSnapshotContainerAndBucketWithNSChecked(ctx, "tester-bob", nil, aliceSnap, "trainer"); ok || err != nil {
		t.Fatalf("expected tester-bob snapshot resolution to reject tester-alice SnapshotIndex when NamespaceIsolation=false, got cand=%q bkt=%q ok=%v err=%v", cand, bkt, ok, err)
	}

	// Admission (mutatePod) in tester-bob must also refuse to inject restore-from for tester-alice's snapshot.
	bobPod := &corev1.Pod{
		ObjectMeta: metav1.ObjectMeta{
			Name:      "bob-job-0",
			Namespace: "tester-bob",
			Labels:    map[string]string{labelEnabled: "true", "job-name": "bob-job"},
			OwnerReferences: []metav1.OwnerReference{
				{
					APIVersion:         "batch/v1",
					Kind:               "Job",
					Name:               "bob-job",
					UID:                "uid-bob-flat-job",
					Controller:         ptr.To(true),
					BlockOwnerDeletion: ptr.To(true),
				},
			},
		},
		Spec: corev1.PodSpec{
			Containers: []corev1.Container{
				{
					Name:  "trainer",
					Image: "pytorch/pytorch:latest",
					Resources: corev1.ResourceRequirements{
						Limits: corev1.ResourceList{
							corev1.ResourceMemory:                 resource.MustParse("16Gi"),
							corev1.ResourceName("nvidia.com/gpu"): resource.MustParse("1"),
						},
					},
				},
			},
		},
	}
	rawBobPod, err := runtime.Encode(unstructured.UnstructuredJSONScheme, &unstructured.Unstructured{
		Object: mustPodToMap(t, bobPod),
	})
	if err != nil {
		t.Fatalf("encode bobPod: %v", err)
	}
	resp := ctrl.mutatePod(ctx, &admissionv1.AdmissionRequest{
		Namespace: "tester-bob",
		Operation: admissionv1.Create,
		Object:    runtime.RawExtension{Raw: rawBobPod},
	})
	if !resp.Allowed {
		t.Fatalf("expected ColdRestart admission for bobPod to be allowed without restore-from, got denied: %+v", resp.Result)
	}
	patchedAnns := extractPatchedPodAnnotations(t, resp.Patch)
	if got := patchedAnns[annRestoreFrom]; got != "" {
		t.Fatalf("expected mutatePod in tester-bob to omit cross-namespace restore-from %q when NamespaceIsolation=false, got restore-from=%q", aliceSnap, got)
	}
}

func mustPodToMap(t *testing.T, pod *corev1.Pod) map[string]interface{} {
	t.Helper()
	obj, err := runtime.DefaultUnstructuredConverter.ToUnstructured(pod)
	if err != nil {
		t.Fatalf("ToUnstructured(pod): %v", err)
	}
	obj["apiVersion"] = "v1"
	obj["kind"] = "Pod"
	return obj
}

func TestAlpha12CRDSpecIdentityImmutabilityValidations(t *testing.T) {
	crdPath := filepath.Join("..", "..", "deploy", "charts", "gke-hibernaut", "crds", "hibernauts.yaml")
	raw, err := os.ReadFile(crdPath)
	if err != nil {
		t.Fatalf("read %s: %v", crdPath, err)
	}
	var doc map[string]interface{}
	if err := k8syaml.Unmarshal(raw, &doc); err != nil {
		t.Fatalf("unmarshal %s: %v", crdPath, err)
	}

	versions, found, err := unstructured.NestedSlice(doc, "spec", "versions")
	if err != nil || !found || len(versions) == 0 {
		t.Fatalf("expected spec.versions in %s, found=%v err=%v", crdPath, found, err)
	}
	ver0, ok := versions[0].(map[string]interface{})
	if !ok {
		t.Fatalf("unexpected spec.versions[0] type %T", versions[0])
	}

	// Top-level openAPIV3Schema.properties.spec must NOT lock the entire spec (self == oldSelf)
	// because hibernaut-controller syncs spec.fallbackPolicy on existing CRs.
	validations, found, err := unstructured.NestedSlice(ver0, "schema", "openAPIV3Schema", "properties", "spec", "x-kubernetes-validations")
	if err != nil || !found {
		t.Fatalf("expected spec.x-kubernetes-validations in %s, found=%v err=%v", crdPath, found, err)
	}

	wantRules := map[string]string{
		"logicalKey":   "has(self.logicalKey) == has(oldSelf.logicalKey) && (!has(self.logicalKey) || self.logicalKey == oldSelf.logicalKey)",
		"workloadKind": "has(self.workloadKind) == has(oldSelf.workloadKind) && (!has(self.workloadKind) || self.workloadKind == oldSelf.workloadKind)",
		"workloadName": "has(self.workloadName) == has(oldSelf.workloadName) && (!has(self.workloadName) || self.workloadName == oldSelf.workloadName)",
		"jobName":      "has(self.jobName) == has(oldSelf.jobName) && (!has(self.jobName) || self.jobName == oldSelf.jobName)",
		"storagePVC":   "has(self.storagePVC) == has(oldSelf.storagePVC) && (!has(self.storagePVC) || self.storagePVC == oldSelf.storagePVC)",
	}

	seenRules := make(map[string]string)
	for _, item := range validations {
		m, ok := item.(map[string]interface{})
		if !ok {
			t.Fatalf("unexpected validation entry %T", item)
		}
		rule, _ := m["rule"].(string)
		msg, _ := m["message"].(string)
		if strings.Contains(rule, "fallbackPolicy") || strings.Contains(msg, "fallbackPolicy") {
			t.Fatalf("spec.x-kubernetes-validations must NOT lock fallbackPolicy, found rule=%q message=%q", rule, msg)
		}
		if strings.TrimSpace(rule) == "self == oldSelf" {
			t.Fatalf("spec.x-kubernetes-validations must NOT lock entire spec via 'self == oldSelf'")
		}
		seenRules[rule] = msg
	}

	for field, expectedRule := range wantRules {
		msg, ok := seenRules[expectedRule]
		if !ok {
			t.Fatalf("missing expected CEL immutability rule for spec.%s: %q (got rules: %+v)", field, expectedRule, seenRules)
		}
		wantMsg := "spec." + field + " is immutable"
		if msg != wantMsg {
			t.Fatalf("unexpected validation message for spec.%s: got %q, want %q", field, msg, wantMsg)
		}
	}

	// Ensure fallbackPolicy property itself also has no x-kubernetes-validations immutability lock.
	if fbVal, fbFound, _ := unstructured.NestedSlice(ver0, "schema", "openAPIV3Schema", "properties", "spec", "properties", "fallbackPolicy", "x-kubernetes-validations"); fbFound && len(fbVal) > 0 {
		t.Fatalf("spec.properties.fallbackPolicy must remain mutable without x-kubernetes-validations, got %+v", fbVal)
	}
}
