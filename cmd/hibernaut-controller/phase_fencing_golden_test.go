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
	"strings"
	"testing"
	"time"

	"github.com/go-logr/logr"
	appsv1 "k8s.io/api/apps/v1"
	batchv1 "k8s.io/api/batch/v1"
	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/api/resource"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/types"
	k8sfake "k8s.io/client-go/kubernetes/fake"
	"k8s.io/utils/ptr"

	"github.com/gke-labs/hibernaut/pkg/internalauth"
	"github.com/gke-labs/hibernaut/pkg/workload"
)

// TestPhaseFencingGoldenCharacterizationMatrix verifies holder fencing,
// terminal-phase rejection, and fenced snapshot allowlist invariants across
// every Hibernaut CR lifecycle phase, caller node role, and scoped agent action.
func TestPhaseFencingGoldenCharacterizationMatrix(t *testing.T) {
	ctx := context.Background()
	now := time.Unix(1797000000, 0).UTC()

	allPhases := []string{
		"Pending",
		"Running",
		"Running (ColdRestart)",
		"Snapshotting",
		"Migrating",
		"Migrating (ColdRestart)",
		"Suspended",
		"Restoring",
		"Resumed",
		"Completed",
		"Failed",
	}

	isTerminalPhase := func(phase string) bool {
		return phase == "Completed" || phase == "Failed"
	}

	// 1. Golden table for isNodeFencedOnHibernaut across all 11 phase states x
	//    {currentNode, targetNode, otherNode} in both held and holderless configurations.
	t.Run("isNodeFencedOnHibernaut_all_phases_and_roles", func(t *testing.T) {
		type holderConfig struct {
			name        string
			currentNode string
			targetNode  string
		}
		configs := []holderConfig{
			{name: "current_only", currentNode: "node-cur", targetNode: ""},
			{name: "target_only", currentNode: "", targetNode: "node-tgt"},
			{name: "dual_handoff", currentNode: "node-cur", targetNode: "node-tgt"},
			{name: "same_node_both", currentNode: "node-cur", targetNode: "node-cur"},
			{name: "holderless", currentNode: "", targetNode: ""},
		}
		callers := []string{"node-cur", "node-tgt", "node-other"}

		scheme, listKinds := newAdmissionFencingDynamicScheme(t)
		for _, phase := range allPhases {
			for _, cfg := range configs {
				sm := &unstructured.Unstructured{
					Object: map[string]interface{}{
						"apiVersion": "hibernaut.gke.io/v1alpha1",
						"kind":       "Hibernaut",
						"metadata":   map[string]interface{}{"name": "golden-job", "namespace": "ml", "uid": "uid-sm-golden"},
						"spec":       map[string]interface{}{"workloadKind": workload.KindJob, "workloadName": "golden-job"},
						"status": map[string]interface{}{
							"phase":       phase,
							"currentNode": cfg.currentNode,
							"targetNode":  cfg.targetNode,
						},
					},
				}
				dyn := dynamicfakeClientForTest(scheme, listKinds, sm)
				ctrl := &Controller{dynClient: dyn, webhookDynClient: dyn, nowFn: func() time.Time { return now }, log: logr.Discard()}
				for _, caller := range callers {
					wantFenced := isTerminalPhase(phase) ||
						(cfg.currentNode != "" && cfg.currentNode != caller) ||
						(cfg.targetNode != "" && cfg.targetNode != caller)
					gotFenced := ctrl.isNodeFencedOnHibernaut(ctx, dyn, "ml", "golden-job", caller)
					if gotFenced != wantFenced {
						t.Fatalf("phase=%q cfg=%s caller=%q: isNodeFencedOnHibernaut=%v, want %v",
							phase, cfg.name, caller, gotFenced, wantFenced)
					}
				}
			}
		}
	})

	// 2. Golden table for scoped agent actions across all 11 phases x {currentNode, targetNode, otherNode}.
	t.Run("scoped_agent_actions_phase_x_caller_matrix", func(t *testing.T) {
		const (
			ns            = "ml"
			smName        = "matrix-job"
			snapCur       = "aaaa-snap-matrix-1700000100"
			snapPrev      = "bbbb-snap-matrix-1700000050"
			snapEvict     = "cccc-snap-matrix-1700000010"
			snapKnownOnly = "dddd-snap-matrix-1700000005"
		)

		makeReadyNode := func(name string) *corev1.Node {
			return &corev1.Node{
				ObjectMeta: metav1.ObjectMeta{Name: name},
				Status: corev1.NodeStatus{
					Conditions: []corev1.NodeCondition{{Type: corev1.NodeReady, Status: corev1.ConditionTrue}},
				},
			}
		}

		makePodOnNode := func(name, uid, node string, anns map[string]string) *corev1.Pod {
			podAnns := map[string]string{
				workload.AnnotationMigrationName: smName,
			}
			for k, v := range anns {
				podAnns[k] = v
			}
			return &corev1.Pod{
				ObjectMeta: metav1.ObjectMeta{
					Name:              name,
					Namespace:         ns,
					UID:               types.UID(uid),
					CreationTimestamp: metav1.NewTime(now.Add(-30 * time.Second)),
					Labels: map[string]string{
						labelEnabled:                   "true",
						workload.LabelMigration:        smName,
						"batch.kubernetes.io/job-name": smName,
					},
					Annotations: podAnns,
					OwnerReferences: []metav1.OwnerReference{{
						APIVersion: "batch/v1",
						Kind:       "Job",
						Name:       smName,
						UID:        "uid-job-matrix",
						Controller: ptr.To(true),
					}},
				},
				Spec: corev1.PodSpec{
					NodeName: node,
					Containers: []corev1.Container{{
						Name: "trainer",
						Resources: corev1.ResourceRequirements{
							Limits: corev1.ResourceList{"nvidia.com/gpu": resource.MustParse("1")},
						},
					}},
				},
				Status: corev1.PodStatus{Phase: corev1.PodRunning},
			}
		}

		parentJob := &batchv1.Job{
			ObjectMeta: metav1.ObjectMeta{Name: smName, Namespace: ns, UID: "uid-job-matrix"},
		}
		scheme, listKinds := newAdmissionFencingDynamicScheme(t)

		type roleSpec struct {
			role       string
			callerNode string
			smCurrent  string
			smTarget   string
		}
		roles := []roleSpec{
			{role: "currentNode", callerNode: "node-cur", smCurrent: "node-cur", smTarget: ""},
			{role: "targetNode", callerNode: "node-tgt", smCurrent: "", smTarget: "node-tgt"},
			{role: "dual_handoff_current", callerNode: "node-cur", smCurrent: "node-cur", smTarget: "node-tgt"},
			{role: "dual_handoff_target", callerNode: "node-tgt", smCurrent: "node-cur", smTarget: "node-tgt"},
			{role: "otherNode", callerNode: "node-other", smCurrent: "node-cur", smTarget: "node-tgt"},
		}

		for _, phase := range allPhases {
			for _, role := range roles {
				t.Run(phase+"/"+role.role, func(t *testing.T) {
					term := isTerminalPhase(phase)
					isSoleHolder := role.role == "currentNode" || role.role == "targetNode"
					isEitherHolder := isSoleHolder || role.role == "dual_handoff_current" || role.role == "dual_handoff_target"

					buildFixture := func(podAnns map[string]string, activePodName, activePodUID string, extraPod *corev1.Pod) (*Controller, *corev1.Pod) {
						pod := makePodOnNode("pod-caller", "uid-pod-caller", role.callerNode, podAnns)
						sm := &unstructured.Unstructured{
							Object: map[string]interface{}{
								"apiVersion": "hibernaut.gke.io/v1alpha1",
								"kind":       "Hibernaut",
								"metadata": map[string]interface{}{
									"name":      smName,
									"namespace": ns,
									"uid":       "uid-sm-matrix",
									"annotations": map[string]interface{}{
										"hibernaut.gke.io/trigger-preemption": "true",
										annAuthorizedGC:                       marshalAuthorizedGCAnnotationWithKnown(role.callerNode, now.Add(time.Hour).Unix(), snapEvict, snapKnownOnly),
									},
								},
								"spec": map[string]interface{}{
									"workloadKind": workload.KindJob,
									"workloadName": smName,
								},
								"status": map[string]interface{}{
									"phase":              phase,
									"currentNode":        role.smCurrent,
									"targetNode":         role.smTarget,
									"activePod":          activePodName,
									"activePodUID":       activePodUID,
									"lastSnapshotID":     snapCur,
									"previousSnapshotID": snapPrev,
									"snapshotBucket":     "owned-bkt",
								},
							},
						}
						k8sObjs := []runtime.Object{
							parentJob.DeepCopy(),
							makeReadyNode("node-cur"),
							makeReadyNode("node-tgt"),
							makeReadyNode("node-other"),
							pod,
						}
						if extraPod != nil {
							k8sObjs = append(k8sObjs, extraPod)
						}
						k8s := k8sfake.NewSimpleClientset(k8sObjs...)
						dyn := dynamicfakeClientForTest(scheme, listKinds, sm)
						ctrl := &Controller{
							clientset:        k8s,
							webhookClientset: k8s,
							dynClient:        dyn,
							webhookDynClient: dyn,
							nowFn:            func() time.Time { return now },
							log:              logr.Discard(),
						}
						return ctrl, pod
					}

					// Action A: mark-pod-restore-done
					{
						ctrl, pod := buildFixture(map[string]string{annRestoreFrom: snapCur}, "pod-caller", "uid-pod-caller", nil)
						_, err := ctrl.patchPodAnnotationsScopedWithRestoredCID(
							ctx, role.callerNode, internalauth.ActionMarkPodRestoreDone,
							ns, pod.Name, string(pod.UID),
							map[string]string{"hibernaut.gke.io/restored": "true", annRestoreFrom: snapCur},
							nil, "",
						)
						wantAllowed := !term && isSoleHolder
						if (err == nil) != wantAllowed {
							t.Fatalf("mark-pod-restore-done phase=%q role=%s: err=%v, wantAllowed=%v", phase, role.role, err, wantAllowed)
						}
					}

					// Action B: mark-pod-cold-restarted
					{
						ctrl, pod := buildFixture(map[string]string{annRestoreFrom: snapCur}, "pod-caller", "uid-pod-caller", nil)
						_, err := ctrl.patchPodAnnotationsScopedWithRestoredCID(
							ctx, role.callerNode, internalauth.ActionMarkPodColdRestarted,
							ns, pod.Name, string(pod.UID),
							map[string]string{"hibernaut.gke.io/cold-restarted": "true"},
							[]string{annRestoreFrom}, "",
						)
						wantAllowed := !term && isSoleHolder
						if (err == nil) != wantAllowed {
							t.Fatalf("mark-pod-cold-restarted phase=%q role=%s: err=%v, wantAllowed=%v", phase, role.role, err, wantAllowed)
						}
					}

					// Action C: clear-hibernaut-annotations (permits either currentNode or targetNode while non-terminal)
					{
						ctrl, _ := buildFixture(nil, "pod-caller", "uid-pod-caller", nil)
						err := ctrl.clearHibernautTriggerAnnotationsScoped(ctx, role.callerNode, ns, smName, []string{"hibernaut.gke.io/trigger-preemption"})
						wantAllowed := !term && isEitherHolder
						if (err == nil) != wantAllowed {
							t.Fatalf("clear-hibernaut-annotations phase=%q role=%s: err=%v, wantAllowed=%v", phase, role.role, err, wantAllowed)
						}
					}

					// Action D: acquire-restore-slot
					{
						ctrl, pod := buildFixture(map[string]string{annRestoreFrom: snapCur}, "pod-caller", "uid-pod-caller", nil)
						err := ctrl.verifyAcquireRestoreSlotPod(ctx, role.callerNode, workload.RestoreSlotRequest{
							PodNamespace: ns,
							PodName:      pod.Name,
							PodUID:       string(pod.UID),
							SnapshotID:   snapCur,
						})
						wantAllowed := !term
						if (err == nil) != wantAllowed {
							t.Fatalf("acquire-restore-slot phase=%q role=%s: err=%v, wantAllowed=%v", phase, role.role, err, wantAllowed)
						}
					}

					// Action E: record-snapshot-gc (evicted snapshot in fenced allowlist vs unauthorized snapshot)
					{
						ctrl, pod := buildFixture(map[string]string{annRestoreFrom: snapCur}, "pod-caller", "uid-pod-caller", nil)
						// Active snapshot MUST always be rejected regardless of phase/role.
						if _, err := ctrl.recordSnapshotGCScoped(ctx, role.callerNode, internalauth.AgentActionRequest{
							PodNamespace:   ns,
							PodName:        pod.Name,
							ExpectedPodUID: string(pod.UID),
							HibernautName:  smName,
							SnapshotID:     snapCur,
						}); err == nil {
							t.Fatalf("record-snapshot-gc allowed active snapshot %s in phase=%q role=%s", snapCur, phase, role.role)
						}
						// Evicted snapshot explicitly authorized for role.callerNode in annAuthorizedGC is permitted
						// (even for fenced/terminal callers) because it sits inside the fenced allowlist.
						if _, err := ctrl.recordSnapshotGCScoped(ctx, role.callerNode, internalauth.AgentActionRequest{
							PodNamespace:   ns,
							PodName:        pod.Name,
							ExpectedPodUID: string(pod.UID),
							HibernautName:  smName,
							SnapshotID:     snapEvict,
							DeletedObjects: 4,
							ReclaimedBytes: 4096,
						}); err != nil {
							t.Fatalf("record-snapshot-gc rejected allowlisted evicted snapshot in phase=%q role=%s: %v", phase, role.role, err)
						}
						// Known-only snapshot (in KnownIDs but NOT in Nodes[caller].SnapshotIDs):
						// allowed ONLY for an unfenced non-terminal sole holder; denied for dual-handoff,
						// otherNode, and terminal phases.
						_, knownErr := ctrl.recordSnapshotGCScoped(ctx, role.callerNode, internalauth.AgentActionRequest{
							PodNamespace:   ns,
							PodName:        pod.Name,
							ExpectedPodUID: string(pod.UID),
							HibernautName:  smName,
							SnapshotID:     snapKnownOnly,
							DeletedObjects: 2,
							ReclaimedBytes: 2048,
						})
						wantKnownAllowed := !term && isSoleHolder
						if (knownErr == nil) != wantKnownAllowed {
							t.Fatalf("record-snapshot-gc (known-only non-allowlisted) phase=%q role=%s: err=%v, wantAllowed=%v",
								phase, role.role, knownErr, wantKnownAllowed)
						}
					}

					// Action F: claim-restore-target (1) when held by currentNode/targetNode, and (2) when holderless
					{
						holderPod := makePodOnNode("pod-holder", "uid-pod-holder", "node-cur", map[string]string{annRestoreFrom: snapCur})
						holderPod.CreationTimestamp = metav1.NewTime(now.Add(-60 * time.Second))
						var extra *corev1.Pod
						activeName, activeUID := "pod-caller", "uid-pod-caller"
						if role.role == "otherNode" {
							extra = holderPod
							activeName, activeUID = "pod-holder", "uid-pod-holder"
						}
						ctrl, pod := buildFixture(map[string]string{annRestoreFrom: snapCur}, activeName, activeUID, extra)
						_, err := ctrl.claimRestoreTargetScoped(ctx, role.callerNode, ns, pod.Name, string(pod.UID), smName)
						wantAllowed := !term && isEitherHolder
						if (err == nil) != wantAllowed {
							t.Fatalf("claim-restore-target (held) phase=%q role=%s: err=%v, wantAllowed=%v", phase, role.role, err, wantAllowed)
						}

						// Holderless variant (currentNode="", targetNode="") with no other live pod:
						// any non-terminal phase allows claiming targetNode; terminal phases reject.
						if role.role == "otherNode" {
							ctrlHL, podHL := buildFixture(map[string]string{annRestoreFrom: snapCur}, "old-pod", "uid-old-pod", nil)
							smHL, _ := ctrlHL.dynClient.Resource(hibernautGVR).Namespace(ns).Get(ctx, smName, metav1.GetOptions{})
							_ = unstructured.SetNestedField(smHL.Object, "", "status", "currentNode")
							_ = unstructured.SetNestedField(smHL.Object, "", "status", "targetNode")
							_, _ = ctrlHL.dynClient.Resource(hibernautGVR).Namespace(ns).UpdateStatus(ctx, smHL, metav1.UpdateOptions{})
							_, hlErr := ctrlHL.claimRestoreTargetScoped(ctx, role.callerNode, ns, podHL.Name, string(podHL.UID), smName)
							if (hlErr == nil) != !term {
								t.Fatalf("claim-restore-target (holderless) phase=%q role=%s: err=%v, wantAllowed=%v", phase, role.role, hlErr, !term)
							}

							// Holderless-migration-phase variant (currentNode="node-cur", targetNode="", holderPod live):
							// ONLY Migrating, Migrating (ColdRestart), and Suspended allow a new node to claim targetNode.
							ctrlMig, podMig := buildFixture(map[string]string{annRestoreFrom: snapCur}, "pod-holder", "uid-pod-holder", holderPod)
							smMig, _ := ctrlMig.dynClient.Resource(hibernautGVR).Namespace(ns).Get(ctx, smName, metav1.GetOptions{})
							_ = unstructured.SetNestedField(smMig.Object, "", "status", "targetNode")
							_, _ = ctrlMig.dynClient.Resource(hibernautGVR).Namespace(ns).UpdateStatus(ctx, smMig, metav1.UpdateOptions{})
							_, migErr := ctrlMig.claimRestoreTargetScoped(ctx, role.callerNode, ns, podMig.Name, string(podMig.UID), smName)
							wantMig := phase == "Migrating" || phase == "Migrating (ColdRestart)" || phase == "Suspended"
							if (migErr == nil) != wantMig {
								t.Fatalf("claim-restore-target (currentNode-held, targetNode-empty) phase=%q role=%s: err=%v, wantAllowed=%v", phase, role.role, migErr, wantMig)
							}
						}
					}

					// Action G: disown-pod (always node-scoped to caller's pod; GC auth persisted when caller
					// matches either currentNode or targetNode in a non-terminal phase).
					{
						ctrl, pod := buildFixture(map[string]string{annRestoreFrom: snapCur}, "pod-caller", "uid-pod-caller", nil)
						_, err := ctrl.disownPodScoped(ctx, role.callerNode, ns, pod.Name, string(pod.UID), false)
						if err != nil {
							t.Fatalf("disown-pod phase=%q role=%s unexpected err: %v", phase, role.role, err)
						}
						smAfter, _ := ctrl.dynClient.Resource(hibernautGVR).Namespace(ns).Get(ctx, smName, metav1.GetOptions{})
						authRaw := smAfter.GetAnnotations()[annAuthorizedGC]
						gotSnapCurPersisted := strings.Contains(authRaw, snapCur)
						wantPersisted := !term && isEitherHolder
						if gotSnapCurPersisted != wantPersisted {
							t.Fatalf("disown-pod GC auth persistence phase=%q role=%s: persisted=%v, want %v (ann=%q)",
								phase, role.role, gotSnapCurPersisted, wantPersisted, authRaw)
						}
					}

					// Action H: clear-pod-restore-done (controllerless KindPod with RestartPolicy=Always)
					{
						ctrl, _ := buildFixture(nil, "pod-standalone", "uid-pod-standalone", nil)
						standalonePod := &corev1.Pod{
							ObjectMeta: metav1.ObjectMeta{
								Name:      "pod-standalone",
								Namespace: ns,
								UID:       "uid-pod-standalone",
								Labels: map[string]string{
									labelEnabled:              "true",
									workload.LabelMigration:   smName,
									workload.LabelWorkloadKey: smName,
								},
								Annotations: map[string]string{
									workload.AnnotationMigrationName: smName,
									"hibernaut.gke.io/restored":      "true",
									annRestoreFrom:                   snapCur,
								},
							},
							Spec: corev1.PodSpec{
								NodeName:      role.callerNode,
								RestartPolicy: corev1.RestartPolicyAlways,
								Containers:    []corev1.Container{{Name: "trainer"}},
							},
							Status: corev1.PodStatus{Phase: corev1.PodRunning},
						}
						_, _ = ctrl.clientset.CoreV1().Pods(ns).Create(ctx, standalonePod, metav1.CreateOptions{})
						_, err := ctrl.patchPodAnnotationsScopedWithRestoredCID(
							ctx, role.callerNode, internalauth.ActionClearPodRestoreDone,
							ns, standalonePod.Name, string(standalonePod.UID),
							nil, []string{"hibernaut.gke.io/restored"}, "",
						)
						wantAllowed := !term && isSoleHolder && (phase == "Migrating" || phase == "Migrating (ColdRestart)")
						if (err == nil) != wantAllowed {
							t.Fatalf("clear-pod-restore-done (running container) phase=%q role=%s: err=%v, wantAllowed=%v",
								phase, role.role, err, wantAllowed)
						}
					}

					// Action I: disown-and-delete-pod (node-scoped delete; GC auth persisted when caller
					// matches either currentNode or targetNode in a non-terminal phase).
					{
						ctrl, pod := buildFixture(map[string]string{annRestoreFrom: snapCur}, "pod-caller", "uid-pod-caller", nil)
						_, err := ctrl.disownPodScoped(ctx, role.callerNode, ns, pod.Name, string(pod.UID), true)
						if err != nil {
							t.Fatalf("disown-and-delete-pod phase=%q role=%s unexpected err: %v", phase, role.role, err)
						}
						if _, gErr := ctrl.clientset.CoreV1().Pods(ns).Get(ctx, pod.Name, metav1.GetOptions{}); !apierrors.IsNotFound(gErr) {
							t.Fatalf("disown-and-delete-pod phase=%q role=%s expected pod deleted, got err=%v", phase, role.role, gErr)
						}
						smAfter, _ := ctrl.dynClient.Resource(hibernautGVR).Namespace(ns).Get(ctx, smName, metav1.GetOptions{})
						authRaw := smAfter.GetAnnotations()[annAuthorizedGC]
						gotSnapCurPersisted := strings.Contains(authRaw, snapCur)
						wantPersisted := !term && isEitherHolder
						if gotSnapCurPersisted != wantPersisted {
							t.Fatalf("disown-and-delete-pod GC auth persistence phase=%q role=%s: persisted=%v, want %v (ann=%q)",
								phase, role.role, gotSnapCurPersisted, wantPersisted, authRaw)
						}
					}

					// Action J: delete-fixed-identity-pod (StatefulSet FixedPodIdentity pod; uses
					// isNodeFencedOnHibernaut so GC auth is persisted ONLY for an unfenced non-terminal sole holder).
					{
						stsPodName := smName + "-0"
						stsSMName := workload.FixedPodMigrationName(workload.KindStatefulSet, stsPodName)
						ctrl, _ := buildFixture(nil, stsPodName, "uid-sts-pod", nil)
						stsSM := &unstructured.Unstructured{
							Object: map[string]interface{}{
								"apiVersion": "hibernaut.gke.io/v1alpha1",
								"kind":       "Hibernaut",
								"metadata": map[string]interface{}{
									"name":      stsSMName,
									"namespace": ns,
									"uid":       "uid-sm-sts-matrix",
									"annotations": map[string]interface{}{
										annAuthorizedGC: marshalAuthorizedGCAnnotationWithKnown(role.callerNode, now.Add(time.Hour).Unix(), snapEvict, snapKnownOnly),
									},
								},
								"spec": map[string]interface{}{
									"workloadKind": workload.KindStatefulSet,
									"workloadName": smName,
								},
								"status": map[string]interface{}{
									"phase":              phase,
									"currentNode":        role.smCurrent,
									"targetNode":         role.smTarget,
									"activePod":          stsPodName,
									"activePodUID":       "uid-sts-pod",
									"lastSnapshotID":     snapCur,
									"previousSnapshotID": snapPrev,
									"snapshotBucket":     "owned-bkt",
								},
							},
						}
						_, _ = ctrl.dynClient.Resource(hibernautGVR).Namespace(ns).Create(ctx, stsSM, metav1.CreateOptions{})
						sts := &appsv1.StatefulSet{
							ObjectMeta: metav1.ObjectMeta{Name: smName, Namespace: ns, UID: "uid-sts-matrix"},
						}
						_, _ = ctrl.clientset.AppsV1().StatefulSets(ns).Create(ctx, sts, metav1.CreateOptions{})
						stsPod := &corev1.Pod{
							ObjectMeta: metav1.ObjectMeta{
								Name:      stsPodName,
								Namespace: ns,
								UID:       "uid-sts-pod",
								Labels: map[string]string{
									labelEnabled:            "true",
									workload.LabelMigration: stsSMName,
								},
								Annotations: map[string]string{
									workload.AnnotationMigrationName:    stsSMName,
									workload.AnnotationAllowStatefulSet: "true",
									annRestoreFrom:                      snapCur,
								},
								OwnerReferences: []metav1.OwnerReference{{
									APIVersion:         "apps/v1",
									Kind:               "StatefulSet",
									Name:               smName,
									UID:                "uid-sts-matrix",
									Controller:         ptr.To(true),
									BlockOwnerDeletion: ptr.To(true),
								}},
							},
							Spec:   corev1.PodSpec{NodeName: role.callerNode, Containers: []corev1.Container{{Name: "trainer"}}},
							Status: corev1.PodStatus{Phase: corev1.PodRunning},
						}
						_, _ = ctrl.clientset.CoreV1().Pods(ns).Create(ctx, stsPod, metav1.CreateOptions{})
						_, err := ctrl.deleteFixedIdentityPodScoped(ctx, role.callerNode, ns, stsPod.Name, string(stsPod.UID))
						if err != nil {
							t.Fatalf("delete-fixed-identity-pod phase=%q role=%s unexpected err: %v", phase, role.role, err)
						}
						if _, gErr := ctrl.clientset.CoreV1().Pods(ns).Get(ctx, stsPod.Name, metav1.GetOptions{}); !apierrors.IsNotFound(gErr) {
							t.Fatalf("delete-fixed-identity-pod phase=%q role=%s expected pod deleted, got err=%v", phase, role.role, gErr)
						}
						smAfter, _ := ctrl.dynClient.Resource(hibernautGVR).Namespace(ns).Get(ctx, stsSMName, metav1.GetOptions{})
						authRaw := smAfter.GetAnnotations()[annAuthorizedGC]
						gotSnapCurPersisted := strings.Contains(authRaw, snapCur)
						wantPersisted := !term && isSoleHolder
						if gotSnapCurPersisted != wantPersisted {
							t.Fatalf("delete-fixed-identity-pod GC auth persistence phase=%q role=%s: persisted=%v, want %v (ann=%q)",
								phase, role.role, gotSnapCurPersisted, wantPersisted, authRaw)
						}
					}
				})
			}
		}
	})

	// 3. Lifecycle transition scenarios: N-1 rollback, MultiKueue failover, and disowned readmission.
	t.Run("lifecycle_scenarios_n1_rollback_multikueue_failover_disowned_readmission", func(t *testing.T) {
		const (
			ns       = "ml"
			smName   = "lifecycle-job"
			snapN    = "1111-snap-lc-1700000200"
			snapN1   = "2222-snap-lc-1700000100"
			snapPrev = "3333-snap-lc-1700000050"
		)
		scheme, listKinds := newAdmissionFencingDynamicScheme(t)
		parentJob := &batchv1.Job{ObjectMeta: metav1.ObjectMeta{Name: smName, Namespace: ns, UID: "uid-job-lc"}}

		// Scenario A: N-1 rollback via pending:<snapN> authorized against status.restoreTargetSnapshotID=snapN1
		// while exhaustedSnapshotID=snapN is rejected!
		t.Run("n1_rollback_pending_restore_authorization", func(t *testing.T) {
			sm := &unstructured.Unstructured{
				Object: map[string]interface{}{
					"apiVersion": "hibernaut.gke.io/v1alpha1",
					"kind":       "Hibernaut",
					"metadata":   map[string]interface{}{"name": smName, "namespace": ns, "uid": "uid-sm-n1"},
					"spec":       map[string]interface{}{"workloadKind": workload.KindJob, "workloadName": smName},
					"status": map[string]interface{}{
						"phase":                   "Restoring",
						"targetNode":              "node-n1",
						"activePod":               "pod-n1",
						"activePodUID":            "uid-pod-n1",
						"lastSnapshotID":          snapN,
						"previousSnapshotID":      snapN1,
						"restoreTargetSnapshotID": snapN1,
						"exhaustedSnapshotID":     snapN,
					},
				},
			}
			pod := &corev1.Pod{
				ObjectMeta: metav1.ObjectMeta{
					Name:      "pod-n1",
					Namespace: ns,
					UID:       "uid-pod-n1",
					Labels: map[string]string{
						labelEnabled:                   "true",
						workload.LabelMigration:        smName,
						"batch.kubernetes.io/job-name": smName,
					},
					Annotations: map[string]string{
						workload.AnnotationMigrationName: smName,
						annRestoreFrom:                   pendingRestorePrefix + snapN,
					},
					OwnerReferences: []metav1.OwnerReference{{
						APIVersion: "batch/v1", Kind: "Job", Name: smName, UID: "uid-job-lc", Controller: ptr.To(true),
					}},
				},
				Spec:   corev1.PodSpec{NodeName: "node-n1"},
				Status: corev1.PodStatus{Phase: corev1.PodRunning},
			}
			k8s := k8sfake.NewSimpleClientset(parentJob, pod)
			dyn := dynamicfakeClientForTest(scheme, listKinds, sm)
			ctrl := &Controller{clientset: k8s, webhookClientset: k8s, dynClient: dyn, webhookDynClient: dyn, nowFn: func() time.Time { return now }, log: logr.Discard()}

			// Exhausted snapN MUST be denied.
			if _, err := ctrl.patchPodAnnotationsScopedWithRestoredCID(
				ctx, "node-n1", internalauth.ActionMarkPodRestoreDone,
				ns, pod.Name, string(pod.UID),
				map[string]string{"hibernaut.gke.io/restored": "true", annRestoreFrom: snapN},
				nil, "",
			); err == nil {
				t.Fatal("expected mark-pod-restore-done to reject exhausted snapshot during N-1 rollback")
			}
			// Authorized N-1 fallback snapN1 MUST succeed.
			if _, err := ctrl.patchPodAnnotationsScopedWithRestoredCID(
				ctx, "node-n1", internalauth.ActionMarkPodRestoreDone,
				ns, pod.Name, string(pod.UID),
				map[string]string{"hibernaut.gke.io/restored": "true", annRestoreFrom: snapN1},
				nil, "",
			); err != nil {
				t.Fatalf("expected mark-pod-restore-done to accept N-1 restoreTargetSnapshotID=%s, got: %v", snapN1, err)
			}
		})

		// Scenario B: MultiKueue failover in holderless Suspended phase allows new cluster node
		// to claim targetNode (and holderless in-place ColdRestart) while blocking already-restored pods.
		t.Run("multikueue_failover_holderless_suspended_claim_and_cold_restart", func(t *testing.T) {
			sm := &unstructured.Unstructured{
				Object: map[string]interface{}{
					"apiVersion": "hibernaut.gke.io/v1alpha1",
					"kind":       "Hibernaut",
					"metadata":   map[string]interface{}{"name": smName, "namespace": ns, "uid": "uid-sm-mk"},
					"spec":       map[string]interface{}{"workloadKind": workload.KindJob, "workloadName": smName},
					"status": map[string]interface{}{
						"phase":          "Suspended",
						"currentNode":    "",
						"targetNode":     "",
						"activePod":      "old-cluster-pod",
						"activePodUID":   "uid-old-cluster-pod",
						"lastSnapshotID": snapN,
					},
				},
			}
			newPod := &corev1.Pod{
				ObjectMeta: metav1.ObjectMeta{
					Name:              "mk-repl-pod",
					Namespace:         ns,
					UID:               "uid-mk-repl",
					CreationTimestamp: metav1.NewTime(now),
					Labels: map[string]string{
						labelEnabled:                   "true",
						workload.LabelMigration:        smName,
						"batch.kubernetes.io/job-name": smName,
					},
					Annotations: map[string]string{
						workload.AnnotationMigrationName: smName,
						annRestoreFrom:                   snapN,
					},
					OwnerReferences: []metav1.OwnerReference{{
						APIVersion: "batch/v1", Kind: "Job", Name: smName, UID: "uid-job-lc", Controller: ptr.To(true),
					}},
				},
				Spec:   corev1.PodSpec{NodeName: "node-mk-new"},
				Status: corev1.PodStatus{Phase: corev1.PodRunning},
			}
			k8s := k8sfake.NewSimpleClientset(parentJob, newPod)
			dyn := dynamicfakeClientForTest(scheme, listKinds, sm)
			ctrl := &Controller{clientset: k8s, webhookClientset: k8s, dynClient: dyn, webhookDynClient: dyn, nowFn: func() time.Time { return now }, log: logr.Discard()}

			// Holderless ColdRestart on unrestored replacement Pod succeeds even though status.activePod points to old-cluster-pod.
			if _, err := ctrl.patchPodAnnotationsScopedWithRestoredCID(
				ctx, "node-mk-new", internalauth.ActionMarkPodColdRestarted,
				ns, newPod.Name, string(newPod.UID),
				map[string]string{"hibernaut.gke.io/cold-restarted": "true"},
				[]string{annRestoreFrom}, "",
			); err != nil {
				t.Fatalf("expected holderless Suspended MultiKueue ColdRestart allowed, got: %v", err)
			}

			// Re-seed unrestored pod and verify claim-restore-target succeeds on new cluster node.
			newPod2 := newPod.DeepCopy()
			newPod2.Name = "mk-repl-pod-2"
			newPod2.UID = "uid-mk-repl-2"
			newPod2.CreationTimestamp = metav1.NewTime(now.Add(5 * time.Second))
			_, _ = k8s.CoreV1().Pods(ns).Create(ctx, newPod2, metav1.CreateOptions{})
			if _, err := ctrl.claimRestoreTargetScoped(ctx, "node-mk-new", ns, newPod2.Name, string(newPod2.UID), smName); err != nil {
				t.Fatalf("expected claim-restore-target allowed for MultiKueue failover pod in Suspended phase, got: %v", err)
			}
		})

		// Scenario C: Disowned pod on readmission is permanently fenced out of claim-restore-target,
		// mark-pod-restore-done, acquire-restore-slot, and non-allowlisted snapshot GC.
		t.Run("disowned_readmission_fencing", func(t *testing.T) {
			sm := &unstructured.Unstructured{
				Object: map[string]interface{}{
					"apiVersion": "hibernaut.gke.io/v1alpha1",
					"kind":       "Hibernaut",
					"metadata": map[string]interface{}{
						"name":      smName,
						"namespace": ns,
						"uid":       "uid-sm-dis",
						"annotations": map[string]interface{}{
							annAuthorizedGC: marshalAuthorizedGCAnnotation("node-new", now.Add(time.Hour).Unix(), snapPrev),
						},
					},
					"spec": map[string]interface{}{"workloadKind": workload.KindJob, "workloadName": smName},
					"status": map[string]interface{}{
						"phase":          "Restoring",
						"currentNode":    "",
						"targetNode":     "node-new",
						"activePod":      "readmitted-pod",
						"activePodUID":   "uid-readmitted",
						"lastSnapshotID": snapN,
					},
				},
			}
			disownedPod := &corev1.Pod{
				ObjectMeta: metav1.ObjectMeta{
					Name:      "disowned-old-pod",
					Namespace: ns,
					UID:       "uid-disowned-old",
					Labels: map[string]string{
						labelEnabled:            "true",
						workload.LabelMigration: smName,
					},
					Annotations: map[string]string{
						workload.AnnotationMigrationName:        smName,
						workload.AnnotationDisownedOnPreemption: "true",
						annRestoreFrom:                          snapN,
					},
				},
				Spec:   corev1.PodSpec{NodeName: "node-old"},
				Status: corev1.PodStatus{Phase: corev1.PodRunning},
			}
			k8s := k8sfake.NewSimpleClientset(parentJob, disownedPod)
			dyn := dynamicfakeClientForTest(scheme, listKinds, sm)
			ctrl := &Controller{clientset: k8s, webhookClientset: k8s, dynClient: dyn, webhookDynClient: dyn, nowFn: func() time.Time { return now }, log: logr.Discard()}

			if _, err := ctrl.claimRestoreTargetScoped(ctx, "node-old", ns, disownedPod.Name, string(disownedPod.UID), smName); err == nil {
				t.Fatal("expected disowned pod rejected on claim-restore-target")
			}
			if _, err := ctrl.patchPodAnnotationsScopedWithRestoredCID(
				ctx, "node-old", internalauth.ActionMarkPodRestoreDone,
				ns, disownedPod.Name, string(disownedPod.UID),
				map[string]string{"hibernaut.gke.io/restored": "true"},
				nil, "",
			); err == nil {
				t.Fatal("expected disowned pod rejected on mark-pod-restore-done")
			}
			if err := ctrl.verifyAcquireRestoreSlotPod(ctx, "node-old", workload.RestoreSlotRequest{
				PodNamespace: ns,
				PodName:      disownedPod.Name,
				PodUID:       string(disownedPod.UID),
				SnapshotID:   snapN,
			}); err == nil {
				t.Fatal("expected disowned pod rejected on acquire-restore-slot")
			}
			if _, err := ctrl.recordSnapshotGCScoped(ctx, "node-old", internalauth.AgentActionRequest{
				PodNamespace:   ns,
				PodName:        disownedPod.Name,
				ExpectedPodUID: string(disownedPod.UID),
				HibernautName:  smName,
				SnapshotID:     snapPrev,
			}); err == nil {
				t.Fatal("expected fenced disowned pod on node-old rejected from recording GC for node-new's snapshot")
			}
		})
	})
}

func marshalAuthorizedGCAnnotation(node string, expUnix int64, snapID string) string {
	return marshalAuthorizedGCAnnotationWithKnown(node, expUnix, snapID)
}

func marshalAuthorizedGCAnnotationWithKnown(node string, expUnix int64, snapID string, extraKnown ...string) string {
	known := append([]string{snapID}, extraKnown...)
	raw, _ := json.Marshal(persistedGCAuthState{
		Nodes: map[string]persistedNodeGCAuth{
			node: {
				ExpiresUnix: expUnix,
				SnapshotIDs: []string{snapID},
			},
		},
		KnownIDs: known,
	})
	return string(raw)
}
