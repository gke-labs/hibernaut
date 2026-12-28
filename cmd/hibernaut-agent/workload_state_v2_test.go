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
	"net/http"
	"strings"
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
	k8stypes "k8s.io/apimachinery/pkg/types"
	dynamicfake "k8s.io/client-go/dynamic/fake"
	k8sfake "k8s.io/client-go/kubernetes/fake"
	"k8s.io/client-go/tools/cache"
	"k8s.io/utils/ptr"

	"github.com/ai-dynamo/snapshot/agent/pkg/executor"
	"github.com/ai-dynamo/snapshot/agent/pkg/types"
	"github.com/ai-dynamo/snapshot/api/compat"
	"github.com/gke-labs/hibernaut/pkg/gcsstore"
	"github.com/gke-labs/hibernaut/pkg/workload"
)

func newAgentWorkloadStateV2Fixture(
	t *testing.T,
	jobName, snapID string,
	restoreAttempts int64,
	smAnns map[string]string,
) (*HibernautAgent, *gcsstore.Client, *corev1.Pod, workload.Target) {
	t.Helper()
	gcsCli, _ := newFakeAgentGCS(t, "mk-bkt", "hibernaut")
	gcsCli.NamespaceIsolation = true
	gcsCli.SetManifestHMACKey([]byte("agent-v2-hmac-key-01234567890123"), true)

	job := &batchv1.Job{
		ObjectMeta: metav1.ObjectMeta{
			Name:      jobName,
			Namespace: "default",
			UID:       k8stypes.UID("job-uid-" + jobName),
		},
	}
	pod := &corev1.Pod{
		ObjectMeta: metav1.ObjectMeta{
			Name:      jobName + "-pod-1",
			Namespace: "default",
			UID:       k8stypes.UID("pod-uid-" + jobName),
			Labels: map[string]string{
				labelEnabled: "true",
				"job-name":   jobName,
			},
			Annotations: map[string]string{
				annRestoreFrom:                    snapID,
				workload.AnnotationFallbackPolicy: workload.FallbackFail,
				workload.AnnotationCrossCluster:   "true",
			},
			OwnerReferences: []metav1.OwnerReference{{
				APIVersion:         "batch/v1",
				Kind:               workload.KindJob,
				Name:               jobName,
				UID:                job.UID,
				Controller:         ptr.To(true),
				BlockOwnerDeletion: ptr.To(true),
			}},
		},
		Spec: corev1.PodSpec{
			NodeName:      "node-1",
			RestartPolicy: corev1.RestartPolicyNever,
			Containers:    []corev1.Container{{Name: "trainer", Image: "img:v1"}},
		},
		Status: corev1.PodStatus{
			Phase: corev1.PodRunning,
		},
	}
	target, ok := workload.ResolvePodTarget(pod)
	if !ok {
		t.Fatalf("failed to resolve pod target for %s", jobName)
	}
	anns := make(map[string]interface{}, len(smAnns))
	for k, v := range smAnns {
		anns[k] = v
	}
	sm := &unstructured.Unstructured{
		Object: map[string]interface{}{
			"apiVersion": "hibernaut.gke.io/v1alpha1",
			"kind":       "Hibernaut",
			"metadata": map[string]interface{}{
				"name":        target.HibernautName,
				"namespace":   "default",
				"uid":         "sm-uid-" + jobName,
				"annotations": anns,
			},
			"spec": map[string]interface{}{
				"workloadKind":   workload.KindJob,
				"workloadName":   jobName,
				"logicalKey":     target.LogicalKey,
				"fallbackPolicy": workload.FallbackFail,
			},
			"status": map[string]interface{}{
				"phase":           "Restoring",
				"lastSnapshotID":  snapID,
				"snapshotBucket":  "mk-bkt",
				"restoreAttempts": restoreAttempts,
				"activePod":       pod.Name,
				"activePodUID":    string(pod.UID),
				"crossCluster":    true,
			},
		},
	}
	dyn := dynamicfake.NewSimpleDynamicClientWithCustomListKinds(runtime.NewScheme(), map[schema.GroupVersionResource]string{
		hibernautGVR: "HibernautList",
	}, sm)
	k8s := k8sfake.NewSimpleClientset(job, pod)
	agent := &HibernautAgent{
		cfg:       &types.AgentConfig{NodeName: "node-1"},
		nodeName:  "node-1",
		clientset: k8s,
		dynClient: dyn,
		gcsClient: gcsCli,
		log:       logr.Discard(),
	}
	return agent, gcsCli, pod, target
}

func TestWorkloadStateV2AgentFailurePersistenceAndExhaustion(t *testing.T) {
	ctx := context.Background()
	snap1 := workload.FormatShardedSnapshotID("mk-agent-0", time.Unix(1797000300, 0))

	t.Run("cuinterpose_skew_persists_failed_without_global_exhaustion", func(t *testing.T) {
		agent, gcsCli, pod, target := newAgentWorkloadStateV2Fixture(t, "cui-job", snap1, 0, nil)
		cuiErr := &compat.IncompatibleError{
			Mismatches: []compat.Mismatch{{Check: executor.CheckCuInterposeSHA256}},
		}
		agent.handleRestoreAttemptFailure(ctx, pod, "", snap1, "trainer", "50ms", cuiErr, false, false, true)

		gotSM, err := agent.dynClient.Resource(hibernautGVR).Namespace("default").Get(ctx, target.HibernautName, metav1.GetOptions{})
		if err != nil {
			t.Fatal(err)
		}
		if ph, _, _ := unstructured.NestedString(gotSM.Object, "status", "phase"); ph != "Failed" {
			t.Fatalf("expected phase Failed, got %q", ph)
		}
		ws, err := gcsCli.LoadWorkloadState(ctx, target.LogicalKey)
		if err != nil || ws == nil {
			t.Fatalf("expected persisted WorkloadState even with no excluded previous snapshots, got ws=%+v err=%v", ws, err)
		}
		if ws.Phase != "Failed" || !ws.V2Verified || ws.Ext == nil {
			t.Fatalf("expected signed v2 Failed WorkloadState, got %+v", ws)
		}
		slot, ok := ws.Ext.FindSlot(snap1, "mk-bkt")
		if !ok || slot.Exhausted || slot.Attempts != 1 {
			t.Fatalf("expected cluster-local skew slot attempts=1 exhausted=false, got ok=%v slot=%+v", ok, slot)
		}
	})

	t.Run("security_fingerprint_mismatch_marks_globally_exhausted", func(t *testing.T) {
		agent, gcsCli, pod, target := newAgentWorkloadStateV2Fixture(t, "secfp-job", snap1, 0, nil)
		secErr := &securityFingerprintMismatchError{snapshotID: snap1, sourceFP: "1111", targetFP: "2222"}
		agent.handleRestoreAttemptFailure(ctx, pod, "", snap1, "trainer", "50ms", secErr, false, false, true)

		ws, err := gcsCli.LoadWorkloadState(ctx, target.LogicalKey)
		if err != nil || ws == nil || ws.Ext == nil {
			t.Fatalf("expected persisted v2 WorkloadState, got ws=%+v err=%v", ws, err)
		}
		slot, ok := ws.Ext.FindSlot(snap1, "mk-bkt")
		if !ok || !slot.Exhausted || slot.Reason != workload.EventReasonSecurityFingerprintMismatch {
			t.Fatalf("expected exhausted SecurityFingerprintMismatch slot, got ok=%v slot=%+v", ok, slot)
		}
	})

	t.Run("hydrated_base_2_allows_2_local_attempts_without_global_exhaustion", func(t *testing.T) {
		agent, gcsCli, pod, target := newAgentWorkloadStateV2Fixture(t, "base2-job", snap1, 2, map[string]string{
			workload.AnnotationHydratedRestoreSnapshot: snap1,
			workload.AnnotationHydratedRestoreAttempts: "2",
			workload.AnnotationHydratedResetEpoch:      "3",
		})
		if _, err := gcsCli.SaveWorkloadStateWithOptions(ctx, gcsstore.WorkloadState{
			LogicalKey: target.LogicalKey, Namespace: "default", WorkloadKind: workload.KindJob, WorkloadName: "base2-job",
			ContainerName: "trainer", LastSnapshotID: snap1, SnapshotBucket: "mk-bkt", Phase: "Migrating",
			UpdatedAt: time.Now().UTC(),
			Ext: &gcsstore.WorkloadStateExt{
				V: 2, ResetEpoch: 3,
				Slots: []gcsstore.WorkloadStateSlot{{SnapshotID: snap1, Bucket: "mk-bkt", Attempts: 2}},
			},
		}, gcsstore.WorkloadStateSaveOptions{}); err != nil {
			t.Fatal(err)
		}
		agent.handleRestoreAttemptFailure(ctx, pod.DeepCopy(), "", snap1, "trainer", "100ms", errors.New("criu fail 1"), false, false, true)
		sm1, err := agent.dynClient.Resource(hibernautGVR).Namespace("default").Get(ctx, target.HibernautName, metav1.GetOptions{})
		if err != nil {
			t.Fatal(err)
		}
		ph1, _, _ := unstructured.NestedString(sm1.Object, "status", "phase")
		att1, _, _ := unstructured.NestedInt64(sm1.Object, "status", "restoreAttempts")
		if ph1 != "Migrating" || att1 != 3 {
			t.Fatalf("after local failure 1/2: got phase=%q attempts=%d, want Migrating/3", ph1, att1)
		}
		ws1, err := gcsCli.LoadWorkloadState(ctx, target.LogicalKey)
		if err != nil || ws1 == nil || ws1.Ext == nil {
			t.Fatalf("expected persisted WorkloadState after retryable failure, got ws=%+v err=%v", ws1, err)
		}
		if slot1, ok := ws1.Ext.FindSlot(snap1, "mk-bkt"); !ok || slot1.Attempts != 3 || slot1.Exhausted || ws1.Ext.ResetEpoch != 3 {
			t.Fatalf("unexpected slot after failure 1: epoch=%d ok=%v slot=%+v", ws1.Ext.ResetEpoch, ok, slot1)
		}

		pod2 := pod.DeepCopy()
		pod2.Name = "base2-job-pod-2"
		pod2.UID = "pod-uid-base2-job-2"
		_, _ = agent.clientset.CoreV1().Pods("default").Create(ctx, pod2, metav1.CreateOptions{})
		_ = unstructured.SetNestedField(sm1.Object, "Restoring", "status", "phase")
		_ = unstructured.SetNestedField(sm1.Object, pod2.Name, "status", "activePod")
		_ = unstructured.SetNestedField(sm1.Object, string(pod2.UID), "status", "activePodUID")
		if _, err := agent.dynClient.Resource(hibernautGVR).Namespace("default").UpdateStatus(ctx, sm1, metav1.UpdateOptions{}); err != nil {
			t.Fatal(err)
		}
		agent.handleRestoreAttemptFailure(ctx, pod2, "", snap1, "trainer", "100ms", errors.New("criu fail 2"), false, false, true)
		sm2, err := agent.dynClient.Resource(hibernautGVR).Namespace("default").Get(ctx, target.HibernautName, metav1.GetOptions{})
		if err != nil {
			t.Fatal(err)
		}
		ph2, _, _ := unstructured.NestedString(sm2.Object, "status", "phase")
		att2, _, _ := unstructured.NestedInt64(sm2.Object, "status", "restoreAttempts")
		if ph2 != "Failed" || att2 != 4 {
			t.Fatalf("after local failure 2/2: got phase=%q attempts=%d, want Failed/4", ph2, att2)
		}
		ws2, err := gcsCli.LoadWorkloadState(ctx, target.LogicalKey)
		if err != nil || ws2 == nil || ws2.Ext == nil {
			t.Fatalf("expected persisted WorkloadState on terminal Failed, got ws=%+v err=%v", ws2, err)
		}
		if slot2, ok := ws2.Ext.FindSlot(snap1, "mk-bkt"); !ok || slot2.Attempts != 4 || slot2.Exhausted {
			t.Fatalf("expected attempts=4 exhausted=false (below global cap 6), got ok=%v slot=%+v", ok, slot2)
		}
	})

	t.Run("hydrated_base_5_hits_global_cap_6_and_exhausts", func(t *testing.T) {
		agent, gcsCli, pod, target := newAgentWorkloadStateV2Fixture(t, "base5-job", snap1, 5, map[string]string{
			workload.AnnotationHydratedRestoreSnapshot: snap1,
			workload.AnnotationHydratedRestoreAttempts: "5",
			workload.AnnotationHydratedResetEpoch:      "1",
		})
		agent.handleRestoreAttemptFailure(ctx, pod, "", snap1, "trainer", "100ms", errors.New("criu fail 6"), false, false, true)
		gotSM, err := agent.dynClient.Resource(hibernautGVR).Namespace("default").Get(ctx, target.HibernautName, metav1.GetOptions{})
		if err != nil {
			t.Fatal(err)
		}
		ph, _, _ := unstructured.NestedString(gotSM.Object, "status", "phase")
		if ph != "Failed" {
			t.Fatalf("expected phase Failed at global cap 6, got %q", ph)
		}
		ws, err := gcsCli.LoadWorkloadState(ctx, target.LogicalKey)
		if err != nil || ws == nil || ws.Ext == nil {
			t.Fatalf("expected persisted WorkloadState, got ws=%+v err=%v", ws, err)
		}
		if slot, ok := ws.Ext.FindSlot(snap1, "mk-bkt"); !ok || slot.Attempts != 6 || !slot.Exhausted {
			t.Fatalf("expected attempts=6 exhausted=true, got ok=%v slot=%+v", ok, slot)
		}
	})
}

func TestEnsureRunningStatusBumpsResetEpochOnlyAfterHealthyWindow(t *testing.T) {
	ctx := context.Background()
	snap1 := workload.FormatShardedSnapshotID("mk-healthy-0", time.Unix(1797000400, 0))
	agent, gcsCli, pod, target := newAgentWorkloadStateV2Fixture(t, "healthy-job", snap1, 0, nil)

	sm, err := agent.dynClient.Resource(hibernautGVR).Namespace("default").Get(ctx, target.HibernautName, metav1.GetOptions{})
	if err != nil {
		t.Fatal(err)
	}
	_ = unstructured.SetNestedField(sm.Object, "Resumed", "status", "phase")
	_ = unstructured.SetNestedField(sm.Object, int64(3), "status", "restoreAttempts")
	_ = unstructured.SetNestedField(sm.Object, int64(2), "status", "restoreInterruptions")
	_ = unstructured.SetNestedField(sm.Object, int64(1), "status", "postRestoreCrashCount")
	if _, err := agent.dynClient.Resource(hibernautGVR).Namespace("default").UpdateStatus(ctx, sm, metav1.UpdateOptions{}); err != nil {
		t.Fatal(err)
	}

	if _, err := gcsCli.SaveWorkloadStateWithOptions(ctx, gcsstore.WorkloadState{
		LogicalKey: target.LogicalKey, Namespace: "default", WorkloadKind: workload.KindJob, WorkloadName: "healthy-job",
		ContainerName: "trainer", LastSnapshotID: snap1, SnapshotBucket: "mk-bkt", Phase: "Resumed",
		UpdatedAt: time.Now().UTC(),
		Ext: &gcsstore.WorkloadStateExt{
			V: 2, ResetEpoch: 4,
			Slots: []gcsstore.WorkloadStateSlot{{SnapshotID: snap1, Bucket: "mk-bkt", Attempts: 3, PostRestoreCrashCount: 1}},
		},
	}, gcsstore.WorkloadStateSaveOptions{}); err != nil {
		t.Fatal(err)
	}

	pod.Annotations[annRestoreDone] = "true"
	pod.Annotations[workload.AnnotationRestoredAt] = time.Now().UTC().Add(-10 * time.Second).Format(time.RFC3339Nano)
	agent.ensureRunningStatus(ctx, pod)
	agent.waitHealthyResets()

	wsEarly, err := gcsCli.LoadWorkloadState(ctx, target.LogicalKey)
	if err != nil || wsEarly == nil || wsEarly.Ext == nil {
		t.Fatalf("load early state: ws=%+v err=%v", wsEarly, err)
	}
	if wsEarly.Ext.ResetEpoch != 4 {
		t.Fatalf("expected resetEpoch unchanged (4) at 10s post-restore, got %d", wsEarly.Ext.ResetEpoch)
	}
	if slot, ok := wsEarly.Ext.FindSlot(snap1, "mk-bkt"); !ok || slot.Attempts != 3 {
		t.Fatalf("expected slot preserved at 10s post-restore, got ok=%v slot=%+v", ok, slot)
	}
	smEarly, _ := agent.dynClient.Resource(hibernautGVR).Namespace("default").Get(ctx, target.HibernautName, metav1.GetOptions{})
	if att, _, _ := unstructured.NestedInt64(smEarly.Object, "status", "restoreAttempts"); att != 3 {
		t.Fatalf("expected CR restoreAttempts=3 preserved at 10s, got %d", att)
	}
	if intr, _, _ := unstructured.NestedInt64(smEarly.Object, "status", "restoreInterruptions"); intr != 2 {
		t.Fatalf("expected CR restoreInterruptions=2 preserved at 10s, got %d", intr)
	}

	pod.Annotations[workload.AnnotationRestoredAt] = time.Now().UTC().Add(-75 * time.Second).Format(time.RFC3339Nano)
	agent.ensureRunningStatus(ctx, pod)
	agent.waitHealthyResets()

	wsLate, err := gcsCli.LoadWorkloadState(ctx, target.LogicalKey)
	if err != nil || wsLate == nil || wsLate.Ext == nil {
		t.Fatalf("load late state: ws=%+v err=%v", wsLate, err)
	}
	if wsLate.Ext.ResetEpoch != 5 {
		t.Fatalf("expected resetEpoch bumped to 5 after 75s healthy window, got %d", wsLate.Ext.ResetEpoch)
	}
	if slot, ok := wsLate.Ext.FindSlot(snap1, "mk-bkt"); ok && (slot.Attempts != 0 || slot.Exhausted || slot.PostRestoreCrashCount != 0) {
		t.Fatalf("expected slot cleared after healthy window, got %+v", slot)
	}
	smLate, _ := agent.dynClient.Resource(hibernautGVR).Namespace("default").Get(ctx, target.HibernautName, metav1.GetOptions{})
	lateAtt, _, _ := unstructured.NestedInt64(smLate.Object, "status", "restoreAttempts")
	lateIntr, _, _ := unstructured.NestedInt64(smLate.Object, "status", "restoreInterruptions")
	lateCrash, _, _ := unstructured.NestedInt64(smLate.Object, "status", "postRestoreCrashCount")
	if lateAtt != 0 || lateIntr != 0 || lateCrash != 0 {
		t.Fatalf("expected CR counters zeroed after 75s healthy window, got att=%d intr=%d crash=%d", lateAtt, lateIntr, lateCrash)
	}

	// Missing state.json must not be resurrected by healthy-window reset.
	agentMissing, gcsMissing, podMissing, targetMissing := newAgentWorkloadStateV2Fixture(t, "missing-job", snap1, 0, nil)
	smM, _ := agentMissing.dynClient.Resource(hibernautGVR).Namespace("default").Get(ctx, targetMissing.HibernautName, metav1.GetOptions{})
	_ = unstructured.SetNestedField(smM.Object, "Resumed", "status", "phase")
	_, _ = agentMissing.dynClient.Resource(hibernautGVR).Namespace("default").UpdateStatus(ctx, smM, metav1.UpdateOptions{})
	podMissing.Annotations[annRestoreDone] = "true"
	podMissing.Annotations[workload.AnnotationRestoredAt] = time.Now().UTC().Add(-75 * time.Second).Format(time.RFC3339Nano)
	agentMissing.ensureRunningStatus(ctx, podMissing)
	agentMissing.waitHealthyResets()
	if wsM, err := gcsMissing.LoadWorkloadState(ctx, targetMissing.LogicalKey); err == nil && wsM != nil {
		t.Fatalf("expected missing state.json not to be created on healthy reset, got %+v", wsM)
	}
}

func TestVerifyRestorePodOwnerChainDeploymentTemplateHashV2(t *testing.T) {
	ctx := context.Background()
	dep, rs, pod, sm := makeDeploymentHibernateFixtures(1, "hash1")
	th2, err := workload.ComputeTemplateHashV2(&rs.Spec.Template)
	if err != nil {
		t.Fatal(err)
	}
	a := newAgentForDeployTest([]runtime.Object{dep, rs, pod}, sm)
	tgt, ok := workload.ResolveDeploymentPodTarget(pod, "demo")
	if !ok {
		t.Fatal("expected valid Deployment target")
	}
	smMatch := sm.DeepCopy()
	anns := smMatch.GetAnnotations()
	if anns == nil {
		anns = map[string]string{}
	}
	anns[workload.AnnotationTemplateHashV2] = th2
	smMatch.SetAnnotations(anns)
	if err := a.verifyRestorePodOwnerChain(ctx, pod, tgt, smMatch, "1234-snap-deploy-demo-1"); err != nil {
		t.Fatalf("expected matching template-hash-v2 authorized, got %v", err)
	}

	smBad := smMatch.DeepCopy()
	badAnns := smBad.GetAnnotations()
	badAnns[workload.AnnotationTemplateHashV2] = "th2-0000000000000000000000000000000000000000"
	smBad.SetAnnotations(badAnns)
	if err := a.verifyRestorePodOwnerChain(ctx, pod, tgt, smBad, "1234-snap-deploy-demo-1"); err == nil {
		t.Fatal("expected mismatched template-hash-v2 rejected")
	}
}

func TestWorkloadStateV2AgentEpochBindingCrashFloorFallbackAndRetry(t *testing.T) {
	ctx := context.Background()
	origSleep := restoreBackoffSleepFn
	origRetry := workloadStateRetryBackoffs
	t.Cleanup(func() {
		restoreBackoffSleepFn = origSleep
		workloadStateRetryBackoffs = origRetry
	})
	restoreBackoffSleepFn = func(context.Context, time.Duration) error { return nil }
	workloadStateRetryBackoffs = []time.Duration{time.Millisecond, time.Millisecond}

	if gcsstore.WorkloadStateReasonSecurityFingerprintMismatch != workload.EventReasonSecurityFingerprintMismatch {
		t.Fatalf("reason constant drift: %q != %q", gcsstore.WorkloadStateReasonSecurityFingerprintMismatch, workload.EventReasonSecurityFingerprintMismatch)
	}

	snap0 := workload.FormatShardedSnapshotID("mk-agent-0", time.Unix(1797000500, 0))
	snap1 := workload.FormatShardedSnapshotID("mk-agent-0", time.Unix(1797000600, 0))

	t.Run("stale_hydrated_epoch_annotation_does_not_drop_charge_after_restart", func(t *testing.T) {
		agent, gcsCli, pod, target := newAgentWorkloadStateV2Fixture(t, "stale-ep", snap1, 0, map[string]string{
			workload.AnnotationHydratedResetEpoch: "1",
		})
		if _, err := gcsCli.SaveWorkloadStateWithOptions(ctx, gcsstore.WorkloadState{
			LogicalKey: target.LogicalKey, Namespace: "default", WorkloadKind: workload.KindJob, WorkloadName: "stale-ep",
			ContainerName: "trainer", LastSnapshotID: snap1, SnapshotBucket: "mk-bkt", Phase: "Migrating",
			UpdatedAt: time.Now().UTC(),
			Ext:       &gcsstore.WorkloadStateExt{V: 2, ResetEpoch: 3},
		}, gcsstore.WorkloadStateSaveOptions{}); err != nil {
			t.Fatal(err)
		}
		agent.handleRestoreAttemptFailure(ctx, pod.DeepCopy(), "", snap1, "trainer", "20ms", errors.New("criu boom"), false, false, true)
		ws, err := gcsCli.LoadWorkloadState(ctx, target.LogicalKey)
		if err != nil || ws == nil || ws.Ext == nil || ws.Ext.ResetEpoch != 3 {
			t.Fatalf("expected epoch 3 state, got ws=%+v err=%v", ws, err)
		}
		if slot, ok := ws.Ext.FindSlot(snap1, "mk-bkt"); !ok || slot.Attempts != 1 {
			t.Fatalf("expected charge kept at epoch 3, got ok=%v slot=%+v", ok, slot)
		}

		// Absent state.json uses 0 + InheritResetEpoch rather than stale annotation.
		agentAbs, gcsAbs, podAbs, targetAbs := newAgentWorkloadStateV2Fixture(t, "absent-ep", snap1, 0, map[string]string{
			workload.AnnotationHydratedResetEpoch: "9",
		})
		agentAbs.handleRestoreAttemptFailure(ctx, podAbs.DeepCopy(), "", snap1, "trainer", "20ms", errors.New("criu boom"), false, false, true)
		wsAbs, err := gcsAbs.LoadWorkloadState(ctx, targetAbs.LogicalKey)
		if err != nil || wsAbs == nil || wsAbs.Ext == nil || wsAbs.Ext.ResetEpoch != 0 {
			t.Fatalf("expected epoch 0 when state.json absent, got ws=%+v err=%v", wsAbs, err)
		}
	})

	t.Run("observed_attempt_epoch_superseded_by_advanced_epoch_except_secfp", func(t *testing.T) {
		agent, gcsCli, pod, target := newAgentWorkloadStateV2Fixture(t, "sup-ep", snap1, 0, nil)
		// Bind attempt to epoch 0, then advance GCS to epoch 1 (must not inherit epoch 1).
		agent.recordRestoreAttemptEpoch(string(pod.UID), "sm-uid-sup-ep", snap1, "mk-bkt", 0, 0)
		if _, err := gcsCli.SaveWorkloadStateWithOptions(ctx, gcsstore.WorkloadState{
			LogicalKey: target.LogicalKey, Namespace: "default", WorkloadKind: workload.KindJob, WorkloadName: "sup-ep",
			ContainerName: "trainer", LastSnapshotID: snap1, SnapshotBucket: "mk-bkt", Phase: "Resumed",
			UpdatedAt: time.Now().UTC(),
			Ext:       &gcsstore.WorkloadStateExt{V: 2, ResetEpoch: 1},
		}, gcsstore.WorkloadStateSaveOptions{}); err != nil {
			t.Fatal(err)
		}
		agent.handleRestoreAttemptFailure(ctx, pod.DeepCopy(), "", snap1, "trainer", "20ms", errors.New("stale fail"), false, false, true)
		ws, err := gcsCli.LoadWorkloadState(ctx, target.LogicalKey)
		if err != nil || ws == nil || ws.Ext == nil || ws.Ext.ResetEpoch != 1 {
			t.Fatalf("expected epoch 1, got ws=%+v err=%v", ws, err)
		}
		if slot, ok := ws.Ext.FindSlot(snap1, "mk-bkt"); ok {
			t.Fatalf("expected stale epoch-0 attempt charge dropped at epoch 1, got %+v", slot)
		}

		// SecurityFingerprintMismatch from an older observed epoch is still preserved.
		agentSec, gcsSec, podSec, targetSec := newAgentWorkloadStateV2Fixture(t, "sup-sec", snap1, 0, nil)
		agentSec.recordRestoreAttemptEpoch(string(podSec.UID), "sm-uid-sup-sec", snap1, "mk-bkt", 0, 1)
		if _, err := gcsSec.SaveWorkloadStateWithOptions(ctx, gcsstore.WorkloadState{
			LogicalKey: targetSec.LogicalKey, Namespace: "default", WorkloadKind: workload.KindJob, WorkloadName: "sup-sec",
			ContainerName: "trainer", LastSnapshotID: snap1, SnapshotBucket: "mk-bkt", Phase: "Resumed",
			UpdatedAt: time.Now().UTC(),
			Ext:       &gcsstore.WorkloadStateExt{V: 2, ResetEpoch: 3},
		}, gcsstore.WorkloadStateSaveOptions{}); err != nil {
			t.Fatal(err)
		}
		secErr := &securityFingerprintMismatchError{snapshotID: snap1, sourceFP: "a", targetFP: "b"}
		agentSec.handleRestoreAttemptFailure(ctx, podSec.DeepCopy(), "", snap1, "trainer", "20ms", secErr, false, false, true)
		wsSec, err := gcsSec.LoadWorkloadState(ctx, targetSec.LogicalKey)
		if err != nil || wsSec == nil || wsSec.Ext == nil || wsSec.Ext.ResetEpoch != 3 {
			t.Fatalf("expected epoch 3, got ws=%+v err=%v", wsSec, err)
		}
		if slot, ok := wsSec.Ext.FindSlot(snap1, "mk-bkt"); !ok || !slot.Exhausted || slot.Reason != workload.EventReasonSecurityFingerprintMismatch {
			t.Fatalf("expected SecurityFingerprintMismatch preserved at epoch 3, got ok=%v slot=%+v", ok, slot)
		}
	})

	t.Run("pod_delete_evicts_healthy_reset_and_attempt_epoch", func(t *testing.T) {
		agent := &HibernautAgent{
			healthyResetPersisted: map[string]string{"u1": snap1, "u2": snap1, "u3": snap1},
			healthyResetBaseline: map[string]healthyResetBaselineEntry{
				"u1": {key: healthyResetKey{podUID: "u1", snapshotID: snap1}, epoch: 2, hasSlot: true},
				"u2": {key: healthyResetKey{podUID: "u2", snapshotID: snap1}, epoch: 2, hasSlot: true},
				"u3": {key: healthyResetKey{podUID: "u3", snapshotID: snap1}, epoch: 2, hasSlot: true},
			},
			activeRestores: map[string]bool{"u3": true},
		}
		agent.recordRestoreAttemptEpoch("u1", "cr1", snap1, "mk-bkt", 0, 2)
		agent.recordRestoreAttemptEpoch("u2", "cr2", snap1, "mk-bkt", 0, 2)
		agent.recordRestoreAttemptEpoch("u3", "cr3", snap1, "mk-bkt", 0, 2)
		agent.evictPodWorkloadStateMemo(&corev1.Pod{ObjectMeta: metav1.ObjectMeta{UID: "u1"}})
		agent.evictPodWorkloadStateMemo(cache.DeletedFinalStateUnknown{Obj: &corev1.Pod{ObjectMeta: metav1.ObjectMeta{UID: "u2"}}})
		agent.evictPodWorkloadStateMemo(&corev1.Pod{ObjectMeta: metav1.ObjectMeta{UID: "u3"}})
		if len(agent.healthyResetPersisted) != 0 {
			t.Fatalf("expected all healthyResetPersisted entries evicted, got %+v", agent.healthyResetPersisted)
		}
		if len(agent.healthyResetBaseline) != 0 {
			t.Fatalf("expected all healthyResetBaseline entries evicted, got %+v", agent.healthyResetBaseline)
		}
		if _, ok := agent.restoreAttemptEpochs["u1"]; ok {
			t.Fatal("expected u1 attempt epoch evicted")
		}
		if _, ok := agent.restoreAttemptEpochs["u2"]; ok {
			t.Fatal("expected u2 attempt epoch evicted via tombstone")
		}
		if _, ok := agent.restoreAttemptEpochs["u3"]; !ok {
			t.Fatal("expected active restore u3 attempt epoch kept until restore finishes")
		}
	})

	t.Run("post_restore_crash_floors_from_slot_and_hits_global_cap_6", func(t *testing.T) {
		// Simulate 5 prior attempts in GCS and a short crash even if CR counters were 0.
		agent, gcsCli, pod, target := newAgentWorkloadStateV2Fixture(t, "crash5", snap1, 0, map[string]string{
			workload.AnnotationHydratedRestoreSnapshot: snap1,
			workload.AnnotationHydratedRestoreAttempts: "5",
		})
		sm, _ := agent.dynClient.Resource(hibernautGVR).Namespace("default").Get(ctx, target.HibernautName, metav1.GetOptions{})
		_ = unstructured.SetNestedField(sm.Object, "Resumed", "status", "phase")
		_, _ = agent.dynClient.Resource(hibernautGVR).Namespace("default").UpdateStatus(ctx, sm, metav1.UpdateOptions{})
		if _, err := gcsCli.SaveWorkloadStateWithOptions(ctx, gcsstore.WorkloadState{
			LogicalKey: target.LogicalKey, Namespace: "default", WorkloadKind: workload.KindJob, WorkloadName: "crash5",
			ContainerName: "trainer", LastSnapshotID: snap1, SnapshotBucket: "mk-bkt", Phase: "Resumed",
			UpdatedAt: time.Now().UTC(),
			Ext: &gcsstore.WorkloadStateExt{
				V: 2, ResetEpoch: 2,
				Slots: []gcsstore.WorkloadStateSlot{{SnapshotID: snap1, Bucket: "mk-bkt", Attempts: 5, Interruptions: 2}},
			},
		}, gcsstore.WorkloadStateSaveOptions{}); err != nil {
			t.Fatal(err)
		}
		agent.handleRestoreAttemptFailure(ctx, pod.DeepCopy(), "", snap1, "trainer", "5s", errors.New("crashed after 5s"), true, false, true)
		gotSM, _ := agent.dynClient.Resource(hibernautGVR).Namespace("default").Get(ctx, target.HibernautName, metav1.GetOptions{})
		ph, _, _ := unstructured.NestedString(gotSM.Object, "status", "phase")
		att, _, _ := unstructured.NestedInt64(gotSM.Object, "status", "restoreAttempts")
		crashes, _, _ := unstructured.NestedInt64(gotSM.Object, "status", "postRestoreCrashCount")
		if ph != "Failed" || att != 6 || crashes != 1 {
			t.Fatalf("expected 5 + short crash -> Failed/6/1, got phase=%q att=%d crashes=%d", ph, att, crashes)
		}
		ws, err := gcsCli.LoadWorkloadState(ctx, target.LogicalKey)
		if err != nil || ws == nil || ws.Ext == nil {
			t.Fatalf("load state: %v", err)
		}
		if slot, ok := ws.Ext.FindSlot(snap1, "mk-bkt"); !ok || slot.Attempts != 6 || !slot.Exhausted || slot.Interruptions != 2 {
			t.Fatalf("expected exhausted slot at 6/2, got ok=%v slot=%+v", ok, slot)
		}
	})

	t.Run("gang_terminal_helper_matches_hydrated_base_and_global_cap", func(t *testing.T) {
		cases := []struct {
			name     string
			prev     int64
			baseSnap string
			baseAtt  string
			wantTerm bool
		}{
			{"hydrated_1_first_local_retryable", 1, snap1, "1", false},
			{"hydrated_1_second_local_terminal", 2, snap1, "1", true},
			{"hydrated_5_hits_global_cap_6", 5, snap1, "5", true},
			{"mismatched_snapshot_ignores_base", 1, snap0, "1", true},
			{"prev_below_base_ignores_base", 1, snap1, "3", true},
		}
		for _, tc := range cases {
			agent, _, pod, _ := newAgentWorkloadStateV2Fixture(t, "gt-"+strings.ReplaceAll(tc.name, "_", "-"), snap1, tc.prev, map[string]string{
				workload.AnnotationHydratedRestoreSnapshot: tc.baseSnap,
				workload.AnnotationHydratedRestoreAttempts: tc.baseAtt,
			})
			if got := agent.isGangRestoreAttemptTerminal(ctx, pod, false); got != tc.wantTerm {
				t.Errorf("%s: isGangRestoreAttemptTerminal=%v want %v", tc.name, got, tc.wantTerm)
			}
		}
	})

	t.Run("sixth_interruption_exempt_seventh_charges_attempt", func(t *testing.T) {
		agent, gcsCli, pod, target := newAgentWorkloadStateV2Fixture(t, "intr6", snap1, 0, nil)
		sm, _ := agent.dynClient.Resource(hibernautGVR).Namespace("default").Get(ctx, target.HibernautName, metav1.GetOptions{})
		_ = unstructured.SetNestedField(sm.Object, int64(5), "status", "restoreInterruptions")
		_, _ = agent.dynClient.Resource(hibernautGVR).Namespace("default").UpdateStatus(ctx, sm, metav1.UpdateOptions{})

		agent.handleRestoreAttemptFailure(ctx, pod.DeepCopy(), "", snap1, "trainer", "1s", errors.New("spot 6"), false, true, false)
		ws6, err := gcsCli.LoadWorkloadState(ctx, target.LogicalKey)
		if err != nil || ws6 == nil || ws6.Ext == nil {
			t.Fatalf("load ws6: %v", err)
		}
		if slot, ok := ws6.Ext.FindSlot(snap1, "mk-bkt"); !ok || slot.Interruptions != 6 || slot.Attempts != 0 || slot.Exhausted {
			t.Fatalf("expected 6th interruption exempt and not exhausted, got ok=%v slot=%+v", ok, slot)
		}

		pod2 := pod.DeepCopy()
		pod2.Name = "intr6-pod-2"
		pod2.UID = "pod-uid-intr6-2"
		_, _ = agent.clientset.CoreV1().Pods("default").Create(ctx, pod2, metav1.CreateOptions{})
		agent.handleRestoreAttemptFailure(ctx, pod2, "", snap1, "trainer", "1s", errors.New("spot 7"), false, true, false)
		ws7, err := gcsCli.LoadWorkloadState(ctx, target.LogicalKey)
		if err != nil || ws7 == nil || ws7.Ext == nil {
			t.Fatalf("load ws7: %v", err)
		}
		if slot, ok := ws7.Ext.FindSlot(snap1, "mk-bkt"); !ok || slot.Interruptions != 7 || slot.Attempts != 1 || slot.Exhausted {
			t.Fatalf("expected 7th interruption to charge attempt 1, got ok=%v slot=%+v", ok, slot)
		}
	})

	t.Run("n_minus_1_fallback_rejects_exhausted_and_seeds_slot_counters", func(t *testing.T) {
		setupPrev := func(name string, nAtt, prevAtt int64, prevIntr, prevCrash int64, smAnns map[string]string) (*HibernautAgent, *gcsstore.Client, *corev1.Pod, workload.Target) {
			agent, gcsCli, pod, target := newAgentWorkloadStateV2Fixture(t, name, snap1, nAtt, smAnns)
			seedAgentCommittedSnapshot(t, gcsCli, "default", snap0, "trainer", 128)
			sm, _ := agent.dynClient.Resource(hibernautGVR).Namespace("default").Get(ctx, target.HibernautName, metav1.GetOptions{})
			_ = unstructured.SetNestedField(sm.Object, snap0, "status", "previousSnapshotID")
			_ = unstructured.SetNestedField(sm.Object, "mk-bkt", "status", "previousSnapshotBucket")
			_, _ = agent.dynClient.Resource(hibernautGVR).Namespace("default").UpdateStatus(ctx, sm, metav1.UpdateOptions{})
			if _, err := gcsCli.SaveWorkloadStateWithOptions(ctx, gcsstore.WorkloadState{
				LogicalKey: target.LogicalKey, Namespace: "default", WorkloadKind: workload.KindJob, WorkloadName: name,
				ContainerName: "trainer", LastSnapshotID: snap1, SnapshotBucket: "mk-bkt",
				PreviousSnapshotID: snap0, PreviousSnapshotBucket: "mk-bkt",
				Phase: "Migrating", UpdatedAt: time.Now().UTC(),
				Ext: &gcsstore.WorkloadStateExt{
					V: 2, ResetEpoch: 2,
					Slots: []gcsstore.WorkloadStateSlot{
						{SnapshotID: snap1, Bucket: "mk-bkt", Attempts: nAtt},
						{SnapshotID: snap0, Bucket: "mk-bkt", Attempts: prevAtt, Interruptions: prevIntr, PostRestoreCrashCount: prevCrash},
					},
				},
			}, gcsstore.WorkloadStateSaveOptions{}); err != nil {
				t.Fatal(err)
			}
			return agent, gcsCli, pod, target
		}

		// N=viable, prev=6: canFallbackToPreviousSnapshot and attempt-exhaustion both reject prev.
		agExh, _, podExh, tgtExh := setupPrev("fb-exh", 1, 6, 0, 0, nil)
		if _, ok := agExh.canFallbackToPreviousSnapshot(ctx, podExh, snap0, "mk-bkt", "trainer"); ok {
			t.Fatal("expected canFallbackToPreviousSnapshot to reject exhausted prev=6")
		}
		agExh.handleRestoreAttemptFailure(ctx, podExh.DeepCopy(), "", snap1, "trainer", "10ms", errors.New("fail 2"), false, false, true)
		smExh, _ := agExh.dynClient.Resource(hibernautGVR).Namespace("default").Get(ctx, tgtExh.HibernautName, metav1.GetOptions{})
		if ph, _, _ := unstructured.NestedString(smExh.Object, "status", "phase"); ph != "Failed" {
			t.Fatalf("expected Failed when prev=6 is exhausted, got %q", ph)
		}

		// CuInterpose fallback also rejects prev=6 and seeds prev=2 counters + baseline.
		agCui, _, podCui, tgtCui := setupPrev("fb-cui", 0, 2, 3, 1, nil)
		cuiErr := &compat.IncompatibleError{Mismatches: []compat.Mismatch{{Check: executor.CheckCuInterposeSHA256}}}
		agCui.handleRestoreAttemptFailure(ctx, podCui.DeepCopy(), "", snap1, "trainer", "10ms", cuiErr, false, false, true)
		smCui, _ := agCui.dynClient.Resource(hibernautGVR).Namespace("default").Get(ctx, tgtCui.HibernautName, metav1.GetOptions{})
		rt, _, _ := unstructured.NestedString(smCui.Object, "status", "restoreTargetSnapshotID")
		att, _, _ := unstructured.NestedInt64(smCui.Object, "status", "restoreAttempts")
		intr, _, _ := unstructured.NestedInt64(smCui.Object, "status", "restoreInterruptions")
		cr, _, _ := unstructured.NestedInt64(smCui.Object, "status", "postRestoreCrashCount")
		if rt != snap0 || att != 2 || intr != 3 || cr != 1 {
			t.Fatalf("expected CuInterpose fallback seeded from prev slot (2/3/1), got rt=%q att=%d intr=%d cr=%d", rt, att, intr, cr)
		}
		if smCui.GetAnnotations()[workload.AnnotationHydratedRestoreSnapshot] != snap0 || smCui.GetAnnotations()[workload.AnnotationHydratedRestoreAttempts] != "2" {
			t.Fatalf("expected local baseline seeded to %s=2, got %+v", snap0, smCui.GetAnnotations())
		}

		// N hits 6, prev=5: stamps exhaustedSnapshotID=N, seeds prev=5, next failure on prev hits 6 and halts.
		ag5, gcs5, pod5, tgt5 := setupPrev("fb-n6p5", 5, 5, 1, 0, map[string]string{
			workload.AnnotationHydratedRestoreSnapshot: snap1,
			workload.AnnotationHydratedRestoreAttempts: "5",
		})
		ag5.handleRestoreAttemptFailure(ctx, pod5.DeepCopy(), "", snap1, "trainer", "10ms", errors.New("fail 6"), false, false, true)
		sm5, _ := ag5.dynClient.Resource(hibernautGVR).Namespace("default").Get(ctx, tgt5.HibernautName, metav1.GetOptions{})
		rt5, _, _ := unstructured.NestedString(sm5.Object, "status", "restoreTargetSnapshotID")
		exh5, _, _ := unstructured.NestedString(sm5.Object, "status", "exhaustedSnapshotID")
		att5, _, _ := unstructured.NestedInt64(sm5.Object, "status", "restoreAttempts")
		if rt5 != snap0 || exh5 != snap1 || att5 != 5 {
			t.Fatalf("expected rt=%s exh=%s att=5, got rt=%q exh=%q att=%d", snap0, snap1, rt5, exh5, att5)
		}
		ws5, _ := gcs5.LoadWorkloadState(ctx, tgt5.LogicalKey)
		if nSlot, ok := ws5.Ext.FindSlot(snap1, "mk-bkt"); !ok || !nSlot.Exhausted || nSlot.Attempts != 6 {
			t.Fatalf("expected N slot saved as exhausted=6, got ok=%v slot=%+v", ok, nSlot)
		}
		pod5b := pod5.DeepCopy()
		pod5b.Name = "fb-n6p5-pod-2"
		pod5b.UID = "pod-uid-fb-n6p5-2"
		pod5b.Annotations[annRestoreFrom] = snap0
		_, _ = ag5.clientset.CoreV1().Pods("default").Create(ctx, pod5b, metav1.CreateOptions{})
		ag5.handleRestoreAttemptFailure(ctx, pod5b, "", snap0, "trainer", "10ms", errors.New("prev fail 6"), false, false, true)
		sm5b, _ := ag5.dynClient.Resource(hibernautGVR).Namespace("default").Get(ctx, tgt5.HibernautName, metav1.GetOptions{})
		if ph, _, _ := unstructured.NestedString(sm5b.Object, "status", "phase"); ph != "Failed" {
			t.Fatalf("expected prev=5 + 1 failure -> Failed, got %q", ph)
		}
		ws5b, _ := gcs5.LoadWorkloadState(ctx, tgt5.LogicalKey)
		if pSlot, ok := ws5b.Ext.FindSlot(snap0, "mk-bkt"); !ok || !pSlot.Exhausted || pSlot.Attempts != 6 {
			t.Fatalf("expected prev slot exhausted at 6, got ok=%v slot=%+v", ok, pSlot)
		}
	})

	t.Run("bounded_save_retry_only_when_not_preempted_and_never_blocks_recreation", func(t *testing.T) {
		attachFaultGCS := func(ag *HibernautAgent, failCount int32) (*gcsstore.Client, *atomic.Int32) {
			cli, srv := newFakeAgentGCS(t, "mk-bkt", "hibernaut")
			cli.NamespaceIsolation = true
			cli.RetryMaxAttempts = 1
			cli.SetManifestHMACKey([]byte("agent-v2-hmac-key-01234567890123"), true)
			var uploads atomic.Int32
			var rem atomic.Int32
			rem.Store(failCount)
			srv.mu.Lock()
			srv.uploadFault = func(_, name string) int {
				if strings.HasSuffix(name, "state.json") {
					uploads.Add(1)
					if rem.Add(-1) >= 0 {
						return http.StatusServiceUnavailable
					}
				}
				return 0
			}
			srv.mu.Unlock()
			ag.gcsClient = cli
			return cli, &uploads
		}

		// Transient 503 when !preempted retries and succeeds.
		agOK, _, podOK, tgtOK := newAgentWorkloadStateV2Fixture(t, "retry-ok", snap1, 0, nil)
		gcsOK, upOK := attachFaultGCS(agOK, 1)
		agOK.handleRestoreAttemptFailure(ctx, podOK.DeepCopy(), "", snap1, "trainer", "10ms", errors.New("fail"), false, false, true)
		if upOK.Load() != 2 {
			t.Fatalf("expected 2 upload attempts on transient 503, got %d", upOK.Load())
		}
		if ws, err := gcsOK.LoadWorkloadState(ctx, tgtOK.LogicalKey); err != nil || ws == nil {
			t.Fatalf("expected WorkloadState saved after retry, got ws=%+v err=%v", ws, err)
		}

		// Persistent 503 when !preempted does NOT block local Pod deletion/recreation.
		agFail, _, podFail, _ := newAgentWorkloadStateV2Fixture(t, "retry-fail", snap1, 0, nil)
		_, upFail := attachFaultGCS(agFail, 10)
		agFail.handleRestoreAttemptFailure(ctx, podFail.DeepCopy(), "", snap1, "trainer", "10ms", errors.New("fail"), false, false, true)
		if upFail.Load() != 3 {
			t.Fatalf("expected bounded 3 upload attempts, got %d", upFail.Load())
		}
		if _, err := agFail.clientset.CoreV1().Pods("default").Get(ctx, podFail.Name, metav1.GetOptions{}); !apierrors.IsNotFound(err) {
			t.Fatalf("expected local pod still deleted for recreation despite GCS outage, got err=%v", err)
		}

		// Preempted path does NOT retry.
		agPre, _, podPre, _ := newAgentWorkloadStateV2Fixture(t, "retry-pre", snap1, 0, nil)
		_, upPre := attachFaultGCS(agPre, 10)
		agPre.handleRestoreAttemptFailure(ctx, podPre.DeepCopy(), "", snap1, "trainer", "10ms", errors.New("spot"), false, true, false)
		if upPre.Load() != 1 {
			t.Fatalf("expected 1 upload attempt (no retry) when preempted, got %d", upPre.Load())
		}
	})
}
