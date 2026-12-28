// Copyright 2026 Google LLC
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//     http://www.apache.org/licenses/LICENSE-2.0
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
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/go-logr/logr/funcr"
	appsv1 "k8s.io/api/apps/v1"
	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/client-go/dynamic/fake"
	"k8s.io/client-go/kubernetes"
	k8sfake "k8s.io/client-go/kubernetes/fake"
	corelisters "k8s.io/client-go/listers/core/v1"
	"k8s.io/client-go/rest"
	k8stesting "k8s.io/client-go/testing"
	"k8s.io/client-go/tools/cache"
	"k8s.io/utils/ptr"

	"github.com/gke-labs/hibernaut/pkg/gang"
	"github.com/gke-labs/hibernaut/pkg/gcsstore"
	"github.com/gke-labs/hibernaut/pkg/internalauth"
	"github.com/gke-labs/hibernaut/pkg/workload"
)

func TestGangLWSWorkerRPCDetachedAndRootDeleted(t *testing.T) {
	ctx := context.Background()
	nowMeta := metav1.Now()
	gangID := gang.LWSGroupGangID("lws-1", 0)
	listKinds := map[schema.GroupVersionResource]string{
		lwsGVR:                  "LeaderWorkerSetList",
		hibernautGVR:            "HibernautList",
		kueueWorkloadV1Beta2GVR: "WorkloadList",
		kueueWorkloadV1Beta1GVR: "WorkloadList",
	}
	makeLWS := func(uid string, deleting bool) *unstructured.Unstructured {
		metaObj := map[string]any{
			"name":        "run",
			"namespace":   "ml",
			"uid":         uid,
			"annotations": map[string]any{gang.AnnMultiNode: "true"},
		}
		if deleting {
			metaObj["deletionTimestamp"] = nowMeta.UTC().Format(time.RFC3339)
		}
		return &unstructured.Unstructured{Object: map[string]any{
			"apiVersion": "leaderworkerset.x-k8s.io/v1",
			"kind":       workload.KindLWS,
			"metadata":   metaObj,
			"spec": map[string]any{
				"replicas": int64(1),
				"leaderWorkerTemplate": map[string]any{
					"size":          int64(3),
					"restartPolicy": "None",
					"workerTemplate": map[string]any{
						"spec": map[string]any{
							"containers": []any{map[string]any{"name": "trainer", "image": "example.invalid/t:1"}},
						},
					},
				},
			},
		}}
	}
	makeSM := func(lwsUID string) *unstructured.Unstructured {
		return &unstructured.Unstructured{Object: map[string]any{
			"apiVersion": "hibernaut.gke.io/v1alpha1",
			"kind":       "Hibernaut",
			"metadata": map[string]any{
				"name":      "sts-run-0-1",
				"namespace": "ml",
				"ownerReferences": []any{map[string]any{
					"apiVersion": "leaderworkerset.x-k8s.io/v1",
					"kind":       workload.KindLWS,
					"name":       "run",
					"uid":        lwsUID,
					"controller": true,
				}},
			},
			"spec": map[string]any{
				"workloadKind": workload.KindStatefulSet,
				"workloadName": "run-0",
			},
			"status": map[string]any{
				"phase":          "Snapshotting",
				"currentNode":    "n1",
				"activePod":      "run-0-1",
				"activePodUID":   "u-1",
				"lastSnapshotID": "snap-w1",
				"snapshotBucket": "bkt-b",
			},
		}}
	}
	makeWorkerPod := func() *corev1.Pod {
		return &corev1.Pod{
			ObjectMeta: metav1.ObjectMeta{
				Name:              "run-0-1",
				Namespace:         "ml",
				UID:               "u-1",
				DeletionTimestamp: &nowMeta,
				Labels: map[string]string{
					labelEnabled:                   "true",
					workload.LabelAllowStatefulSet: "true",
					workload.LabelMigration:        "sts-run-0-1",
					workload.LabelLWSName:          "run",
					workload.LabelLWSGroupIndex:    "0",
					workload.LabelLWSWorkerIndex:   "1",
					workload.LabelLWSSize:          "3",
				},
				Annotations: map[string]string{
					"hibernaut.gke.io/injected":      "true",
					workload.AnnotationMigrationName: "sts-run-0-1",
					gang.AnnGangID:                   string(gangID),
					gang.AnnGangIndex:                "1",
					gang.AnnGangGen:                  "2",
				},
				OwnerReferences: []metav1.OwnerReference{{
					APIVersion: "apps/v1", Kind: workload.KindStatefulSet, Name: "run-0", UID: "wsts-1",
					Controller: ptr.To(true), BlockOwnerDeletion: ptr.To(true),
				}},
			},
			Spec: corev1.PodSpec{
				NodeName:   "n1",
				Containers: []corev1.Container{{Name: "trainer", Image: "example.invalid/t:1"}},
			},
			Status: corev1.PodStatus{Phase: corev1.PodRunning, PodIP: "10.0.0.11"},
		}
	}
	setup := func(t *testing.T, lws *unstructured.Unstructured, sm *unstructured.Unstructured, workerSTS *appsv1.StatefulSet, leaderPod *corev1.Pod, crossCluster bool, recordedUID string, gcs *gcsstore.Client) (*Controller, *fake.FakeDynamicClient) {
		t.Helper()
		kubeObjs := []runtime.Object{makeWorkerPod()}
		if workerSTS != nil {
			kubeObjs = append(kubeObjs, workerSTS)
		}
		if leaderPod != nil {
			kubeObjs = append(kubeObjs, leaderPod)
		}
		var dynObjs []runtime.Object
		if lws != nil {
			dynObjs = append(dynObjs, lws)
		}
		if sm != nil {
			dynObjs = append(dynObjs, sm)
		}
		dyn := fake.NewSimpleDynamicClientWithCustomListKinds(runtime.NewScheme(), listKinds, dynObjs...)
		c := newTestGangController(t, k8sfake.NewSimpleClientset(kubeObjs...), dyn, gcs, true)
		now := c.now()
		gIdx := 0
		_, _, err := c.mutateGangRecord(ctx, gangID, func(*gang.Record) (*gang.Record, bool, error) {
			spec := &gang.Spec{ID: gangID, RootUID: "lws-1", GroupIndex: &gIdx, WKey: "ml/lws/run/group-0", Namespace: "ml", RootKind: workload.KindLWS, RootName: "run", Size: 3, SurvivorHold: true}
			r := gang.NewRecord(spec, gang.DefaultVIPCIDR, gang.ModeAuto, gang.DefaultHoldTimeout, "fp", crossCluster, now)
			r.Gen = 2
			r.Phase = gang.PhaseCutting
			r.CutMode = gang.ModeFullGang
			r.Members[0] = &gang.MemberRecord{Index: 0, PodUID: "u-0", PodName: "run-0", Namespace: "ml", NodeName: "n0", Victim: true, State: gang.MemberCommitted, SnapshotID: "snap-0", SnapshotGen: 2}
			r.Members[1] = &gang.MemberRecord{Index: 1, PodUID: recordedUID, PodName: "run-0-1", Namespace: "ml", NodeName: "n1", Victim: true, State: gang.MemberAligned}
			r.Members[2] = &gang.MemberRecord{Index: 2, PodUID: "u-2", PodName: "run-0-2", Namespace: "ml", NodeName: "n2", Victim: true, State: gang.MemberAligned}
			return r, true, nil
		})
		if err != nil {
			t.Fatal(err)
		}
		return c, dyn
	}
	sendReport := func(c *Controller, state gang.MemberState, snapID string) (int, string) {
		body, _ := json.Marshal(gang.ReportRequest{
			PodNamespace: "ml", PodName: "run-0-1", ExpectedPodUID: "u-1",
			Gang:       gang.ActionRef{ID: string(gangID), Index: 1, Gen: 2},
			State:      state,
			SnapshotID: snapID,
		})
		code := 0
		errMsg := ""
		c.handleGangAgentAction(ctx, internalauth.ActionGangReport, "n1", body, func(sc int, _ any, msg string, _ bool) { code, errMsg = sc, msg })
		return code, errMsg
	}
	deletingWorkerSTS := &appsv1.StatefulSet{
		ObjectMeta: metav1.ObjectMeta{
			Name: "run-0", Namespace: "ml", UID: "wsts-1", DeletionTimestamp: &nowMeta,
			Labels: map[string]string{workload.LabelLWSName: "run", workload.LabelLWSGroupIndex: "0"},
			OwnerReferences: []metav1.OwnerReference{{
				APIVersion: "v1", Kind: workload.KindPod, Name: "run-0", UID: "u-0", Controller: ptr.To(true),
			}},
		},
	}
	replacedLeaderPod := &corev1.Pod{
		ObjectMeta: metav1.ObjectMeta{Name: "run-0", Namespace: "ml", UID: "u-0-new"},
	}
	replacedWorkerSTS := &appsv1.StatefulSet{
		ObjectMeta: metav1.ObjectMeta{
			Name: "run-0", Namespace: "ml", UID: "wsts-2",
			Labels: map[string]string{workload.LabelLWSName: "run", workload.LabelLWSGroupIndex: "0"},
			OwnerReferences: []metav1.OwnerReference{{
				APIVersion: "v1", Kind: workload.KindPod, Name: "run-0", UID: "u-0-new", Controller: ptr.To(true),
			}},
		},
	}

	// 1. leaderPod vanished (NotFound) while LWS live -> plugged and committed succeed.
	c, _ := setup(t, makeLWS("lws-1", false), makeSM("lws-1"), deletingWorkerSTS, nil, false, "u-1", nil)
	if code, msg := sendReport(c, gang.MemberPlugged, ""); code != http.StatusOK {
		t.Fatalf("leader missing plugged: got %d (%s)", code, msg)
	}
	if code, msg := sendReport(c, gang.MemberCommitted, "snap-w1"); code != http.StatusOK {
		t.Fatalf("leader missing committed: got %d (%s)", code, msg)
	}
	if rec := mustGetGang(t, c, gangID); rec.Members[1].State != gang.MemberCommitted || rec.Members[1].SnapshotID != "snap-w1" {
		t.Fatalf("expected member 1 committed with snap-w1, got %+v", rec.Members[1])
	}

	// 2. workerSTS and leaderPod both vanished while LWS live -> committed and claimRestoreTargetScoped succeed.
	c, _ = setup(t, makeLWS("lws-1", false), makeSM("lws-1"), nil, nil, false, "u-1", nil)
	if code, msg := sendReport(c, gang.MemberCommitted, "snap-w1"); code != http.StatusOK {
		t.Fatalf("workerSTS missing committed: got %d (%s)", code, msg)
	}
	if skipped, err := c.claimRestoreTargetScoped(ctx, "n1", "ml", "run-0-1", "u-1", "sts-run-0-1"); err != nil || skipped {
		t.Fatalf("workerSTS missing claimRestoreTargetScoped: skipped=%v err=%v", skipped, err)
	}

	// 3. leaderPod replaced with new UID (Resolver decline) while LWS live -> succeeds.
	c, _ = setup(t, makeLWS("lws-1", false), makeSM("lws-1"), deletingWorkerSTS, replacedLeaderPod, false, "u-1", nil)
	if code, msg := sendReport(c, gang.MemberCommitted, "snap-w1"); code != http.StatusOK {
		t.Fatalf("leader replaced committed: got %d (%s)", code, msg)
	}

	// 4. workerSTS replaced with new UID while LWS live -> committed and claimRestoreTargetScoped succeed.
	c, _ = setup(t, makeLWS("lws-1", false), makeSM("lws-1"), replacedWorkerSTS, replacedLeaderPod, false, "u-1", nil)
	if code, msg := sendReport(c, gang.MemberCommitted, "snap-w1"); code != http.StatusOK {
		t.Fatalf("workerSTS replaced committed: got %d (%s)", code, msg)
	}
	if skipped, err := c.claimRestoreTargetScoped(ctx, "n1", "ml", "run-0-1", "u-1", "sts-run-0-1"); err != nil || skipped {
		t.Fatalf("workerSTS replaced claimRestoreTargetScoped: skipped=%v err=%v", skipped, err)
	}
	// workerSTS replaced while LWS UID mismatched must still be rejected by claimRestoreTargetScoped.
	cBad, _ := setup(t, makeLWS("lws-2", false), makeSM("lws-1"), replacedWorkerSTS, replacedLeaderPod, false, "u-1", nil)
	if _, err := cBad.claimRestoreTargetScoped(ctx, "n1", "ml", "run-0-1", "u-1", "sts-run-0-1"); err == nil || !strings.Contains(err.Error(), "forbidden") {
		t.Fatalf("workerSTS replaced with LWS UID mismatch: expected forbidden, got %v", err)
	}

	// 5. LWS NotFound / deleting / UID mismatch -> 403 for non-cross-cluster, 200 for cross-cluster when absent/deleting.
	for _, tc := range []struct {
		name string
		lws  *unstructured.Unstructured
		sm   *unstructured.Unstructured
		wsts *appsv1.StatefulSet
		ldr  *corev1.Pod
		uid  string
		want int
	}{
		{"lws_not_found", nil, makeSM("lws-1"), nil, nil, "u-1", http.StatusForbidden},
		{"lws_deleting", makeLWS("lws-1", true), makeSM("lws-1"), deletingWorkerSTS, nil, "u-1", http.StatusForbidden},
		{"lws_uid_mismatch", makeLWS("lws-2", false), makeSM("lws-1"), deletingWorkerSTS, nil, "u-1", http.StatusForbidden},
		{"lws_uid_mismatch_on_decline", makeLWS("lws-2", false), makeSM("lws-1"), deletingWorkerSTS, replacedLeaderPod, "u-1", http.StatusForbidden},
		{"sm_owner_uid_mismatch", makeLWS("lws-1", false), makeSM("lws-other"), nil, nil, "u-1", http.StatusForbidden},
		{"member_uid_mismatch", makeLWS("lws-1", false), makeSM("lws-1"), nil, nil, "u-1-other", http.StatusForbidden},
	} {
		c, _ = setup(t, tc.lws, tc.sm, tc.wsts, tc.ldr, false, tc.uid, nil)
		if code, msg := sendReport(c, gang.MemberPlugged, ""); code != tc.want {
			t.Fatalf("%s: got %d (%s), want %d", tc.name, code, msg, tc.want)
		}
	}

	// Cross-cluster deleted LWS still permits rootDeleted RPC.
	c, _ = setup(t, nil, makeSM("lws-1"), nil, nil, true, "u-1", nil)
	if code, msg := sendReport(c, gang.MemberPlugged, ""); code != http.StatusOK {
		t.Fatalf("cross-cluster deleted LWS: got %d (%s), want 200", code, msg)
	}

	// Transient GetLWS error returns 503 rather than misclassifying as rootDeleted.
	c, dyn := setup(t, makeLWS("lws-1", false), makeSM("lws-1"), nil, nil, false, "u-1", nil)
	dyn.PrependReactor("get", "leaderworkersets", func(k8stesting.Action) (bool, runtime.Object, error) {
		return true, nil, errors.New("apiserver timeout")
	})
	if code, msg := sendReport(c, gang.MemberPlugged, ""); code != http.StatusServiceUnavailable {
		t.Fatalf("transient GetLWS: got %d (%s), want 503", code, msg)
	}

	// Non-LWS IndexedJob rootDeleted keeps returning 403 for non-cross-cluster and 200 for cross-cluster.
	for _, cc := range []bool{false, true} {
		_, jp := makeIndexedGangJobAndPod("ml", "ij", "job-uid", 2, 0, "jp-0", "ij-0", "n0", "10.0.0.20", false)
		jp.DeletionTimestamp = &nowMeta
		jp.Annotations["hibernaut.gke.io/injected"] = "true"
		jp.Annotations[gang.AnnGangID] = "job-uid"
		jp.Annotations[gang.AnnGangIndex] = "0"
		jp.Annotations[gang.AnnGangGen] = "2"
		jc := newTestGangController(t, k8sfake.NewSimpleClientset(jp), fake.NewSimpleDynamicClient(runtime.NewScheme()), nil, true)
		_, _, err := jc.mutateGangRecord(ctx, "job-uid", func(*gang.Record) (*gang.Record, bool, error) {
			r := gang.NewRecord(&gang.Spec{ID: "job-uid", WKey: "ml/ij", Namespace: "ml", RootKind: workload.KindJob, RootName: "ij", Size: 2}, gang.DefaultVIPCIDR, gang.ModeFullGang, gang.DefaultHoldTimeout, "fp", cc, jc.now())
			r.Gen = 2
			r.Phase = gang.PhaseCutting
			r.Members[0] = &gang.MemberRecord{Index: 0, PodUID: "jp-0", PodName: "ij-0", Namespace: "ml", NodeName: "n0", Victim: true, State: gang.MemberAligned}
			return r, true, nil
		})
		if err != nil {
			t.Fatal(err)
		}
		body, _ := json.Marshal(gang.ReportRequest{
			PodNamespace: "ml", PodName: "ij-0", ExpectedPodUID: "jp-0",
			Gang:  gang.ActionRef{ID: "job-uid", Index: 0, Gen: 2},
			State: gang.MemberPlugged,
		})
		code := 0
		jc.handleGangAgentAction(ctx, internalauth.ActionGangReport, "n0", body, func(sc int, _ any, _ string, _ bool) { code = sc })
		want := http.StatusForbidden
		if cc {
			want = http.StatusOK
		}
		if code != want {
			t.Fatalf("non-LWS crossCluster=%v: got %d, want %d", cc, code, want)
		}
	}
}

func TestGangReplacementLeaderGatedInFullGangCuttingAndUnblockedOnAbort(t *testing.T) {
	ctx := context.Background()
	gangID := gang.LWSGroupGangID("lws-1", 0)
	spec := &gang.Spec{ID: gangID, Namespace: "ml", RootKind: workload.KindLWS, RootName: "run", RootUID: "lws-1", GroupIndex: ptr.To(0), Size: 2, Index: 0}
	lws := &unstructured.Unstructured{Object: map[string]any{
		"apiVersion": "leaderworkerset.x-k8s.io/v1",
		"kind":       workload.KindLWS,
		"metadata":   map[string]any{"name": "run", "namespace": "ml", "uid": "lws-1"},
		"spec":       map[string]any{"replicas": int64(1)},
	}}
	listKinds := map[schema.GroupVersionResource]string{
		lwsGVR:                  "LeaderWorkerSetList",
		kueueWorkloadV1Beta2GVR: "WorkloadList",
		kueueWorkloadV1Beta1GVR: "WorkloadList",
	}
	dyn := fake.NewSimpleDynamicClientWithCustomListKinds(runtime.NewScheme(), listKinds, lws)
	var workloadLists atomic.Int32
	dyn.PrependReactor("list", "workloads", func(k8stesting.Action) (bool, runtime.Object, error) {
		workloadLists.Add(1)
		return false, nil, nil
	})
	makeGatedPod := func(name string, uid types.UID) *corev1.Pod {
		return &corev1.Pod{
			ObjectMeta: metav1.ObjectMeta{
				Name:        name,
				Namespace:   "ml",
				UID:         uid,
				Labels:      map[string]string{labelEnabled: "true"},
				Annotations: map[string]string{gang.AnnGangID: string(gangID), gang.AnnGangIndex: "0"},
			},
			Spec:   corev1.PodSpec{SchedulingGates: []corev1.PodSchedulingGate{{Name: gang.SchedulingGateRestore}}},
			Status: corev1.PodStatus{Phase: corev1.PodPending},
		}
	}
	podSusp := makeGatedPod("run-0", "u-susp")
	kube := k8sfake.NewSimpleClientset(podSusp)
	c := newTestGangController(t, kube, dyn, nil, true)

	rec := &gang.Record{
		ID: string(gangID), Gen: 3, Phase: gang.PhaseCutting, CutMode: gang.ModeFullGang, Size: 2,
		Members: map[int]*gang.MemberRecord{
			0: {Index: 0, Victim: true, State: gang.MemberCommitted, SnapshotID: "snap-0", SnapshotGen: 3},
			1: {Index: 1, Victim: true, State: gang.MemberAligned},
		},
	}
	if !gang.AllowsRestoreOf(rec, 0, "snap-0", false) {
		t.Fatal("expected AllowsRestoreOf=true for committed leader in PhaseCutting ModeFullGang")
	}
	for _, tc := range []struct {
		name     string
		phase    gang.Phase
		mode     string
		rt       string
		wantGate bool
	}{
		{"cutting_fullgang", gang.PhaseCutting, gang.ModeFullGang, "snap-0", true},
		{"escalating", gang.PhaseEscalating, gang.ModeFullGang, "snap-0", true},
		{"cutting_survivor_hold", gang.PhaseCutting, gang.ModeSurvivorHold, "snap-0", false},
		{"cutting_fullgang_cold", gang.PhaseCutting, gang.ModeFullGang, "", false},
		{"running_non_gated", gang.PhaseRunning, gang.ModeFullGang, "snap-0", false},
	} {
		workloadLists.Store(0)
		rCopy := *rec
		rCopy.Phase = tc.phase
		rCopy.CutMode = tc.mode
		gctx := &gangAdmissionContext{spec: spec, rec: &rCopy}
		rt, rb := tc.rt, "bkt-b"
		var warns []string
		if _, err := c.gangConstrainRestoreTarget(ctx, gctx, nil, nil, workload.Target{}, "", false, &rt, &rb, &warns); err != nil {
			t.Fatalf("%s: unexpected error: %v", tc.name, err)
		}
		if gctx.addRestoreGate != tc.wantGate {
			t.Fatalf("%s: addRestoreGate=%v, want %v", tc.name, gctx.addRestoreGate, tc.wantGate)
		}
		if !tc.wantGate && workloadLists.Load() != 0 {
			t.Fatalf("%s: expected 0 Kueue workload LISTs on non-gated admission, got %d", tc.name, workloadLists.Load())
		}
		if tc.wantGate && workloadLists.Load() == 0 {
			t.Fatalf("%s: expected Kueue workload LIST check on gated admission", tc.name)
		}
		if tc.rt != "" && tc.phase != gang.PhaseRunning && rt != tc.rt {
			t.Fatalf("%s: expected restoreTarget %q kept, got %q", tc.name, tc.rt, rt)
		}
	}

	podIdx := cache.NewIndexer(cache.MetaNamespaceKeyFunc, cache.Indexers{cache.NamespaceIndex: cache.MetaNamespaceIndexFunc})
	c.podLister = corelisters.NewPodLister(podIdx)
	c.podInformerSynced = func() bool { return true }
	c.informersSynced.Store(true)
	seedAndTick := func(phase gang.Phase, escSusp bool, lastAborted uint64, preempted []int) {
		t.Helper()
		if curPod, pErr := kube.CoreV1().Pods("ml").Get(ctx, "run-0", metav1.GetOptions{}); pErr == nil {
			_ = podIdx.Update(curPod.DeepCopy())
		}
		_, _, err := c.mutateGangRecord(ctx, gangID, func(*gang.Record) (*gang.Record, bool, error) {
			r := gang.NewRecord(spec, gang.DefaultVIPCIDR, gang.ModeFullGang, gang.DefaultHoldTimeout, "fp", false, c.now())
			r.Gen = 3
			r.Phase = phase
			r.EscalationSuspended = escSusp
			r.LastAbortedGen = lastAborted
			r.PreemptedIndexes = preempted
			if phase == gang.PhaseAborting {
				r.AbortDeadlineUnix = c.now().Add(time.Minute).Unix()
			}
			if phase == gang.PhaseForming {
				r.FormingDeadlineUnix = c.now().Add(time.Minute).Unix()
			}
			return r, true, nil
		})
		if err != nil {
			t.Fatal(err)
		}
		c.runGangTickOnce(ctx)
	}

	// Gate lifted in PhaseSuspended (EscalationSuspended=true).
	seedAndTick(gang.PhaseSuspended, true, 0, nil)
	got, _ := kube.CoreV1().Pods("ml").Get(ctx, "run-0", metav1.GetOptions{})
	if hasSchedulingGate(got, gang.SchedulingGateRestore) {
		t.Fatal("expected restore scheduling gate lifted in PhaseSuspended")
	}

	// Gate lifted in PhaseAborting and PhaseForming (LastAbortedGen > 0) even with unscheduled PreemptedIndexes.
	for _, tc := range []struct {
		name        string
		phase       gang.Phase
		lastAborted uint64
	}{
		{"aborting", gang.PhaseAborting, 3},
		{"forming_after_abort", gang.PhaseForming, 3},
	} {
		reGated := got.DeepCopy()
		reGated.Spec.SchedulingGates = []corev1.PodSchedulingGate{{Name: gang.SchedulingGateRestore}}
		if _, err := kube.CoreV1().Pods("ml").Update(ctx, reGated, metav1.UpdateOptions{}); err != nil {
			t.Fatal(err)
		}
		seedAndTick(tc.phase, false, tc.lastAborted, []int{1})
		got, _ = kube.CoreV1().Pods("ml").Get(ctx, "run-0", metav1.GetOptions{})
		if hasSchedulingGate(got, gang.SchedulingGateRestore) {
			t.Fatalf("%s: expected restore scheduling gate lifted on abort", tc.name)
		}
	}
}

func TestGangFanOutDirectivesDetachedFromRequestContext(t *testing.T) {
	job, p0 := makeIndexedGangJobAndPod("default", "t", "job-fo", 2, 0, "u0", "t-0", "n0", "10.0.0.1", false)
	_, p1 := makeIndexedGangJobAndPod("default", "t", "job-fo", 2, 1, "u1", "t-1", "n1", "10.0.0.2", false)
	for i, p := range []*corev1.Pod{p0, p1} {
		p.Annotations["hibernaut.gke.io/injected"] = "true"
		p.Annotations[gang.AnnGangID] = "job-fo"
		p.Annotations[gang.AnnGangIndex] = string(rune('0' + i))
		p.Annotations[gang.AnnGangGen] = "1"
		p.Status.Phase = corev1.PodRunning
	}
	reqCtx, cancelReq := context.WithCancel(context.Background())
	defer cancelReq()

	var (
		mu       sync.Mutex
		cmObj    *corev1.ConfigMap
		pods     = map[string]*corev1.Pod{"t-0": p0.DeepCopy(), "t-1": p1.DeepCopy()}
		podPuts  atomic.Int32
		canceled atomic.Bool
	)
	writeJSON := func(w http.ResponseWriter, v any) {
		w.Header().Set("Content-Type", "application/json")
		_ = json.NewEncoder(w).Encode(v)
	}
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		mu.Lock()
		defer mu.Unlock()
		switch {
		case strings.HasPrefix(r.URL.Path, "/apis/batch/v1/namespaces/default/jobs/t"):
			writeJSON(w, job)
		case r.Method == http.MethodGet && strings.HasPrefix(r.URL.Path, "/api/v1/namespaces/hibernaut-system/configmaps/"):
			if cmObj == nil {
				w.Header().Set("Content-Type", "application/json")
				w.WriteHeader(http.StatusNotFound)
				writeJSON(w, metav1.Status{Status: "Failure", Reason: metav1.StatusReasonNotFound, Code: http.StatusNotFound})
				return
			}
			writeJSON(w, cmObj)
		case (r.Method == http.MethodPost || r.Method == http.MethodPut) && strings.HasPrefix(r.URL.Path, "/api/v1/namespaces/hibernaut-system/configmaps"):
			var cm corev1.ConfigMap
			_ = json.NewDecoder(r.Body).Decode(&cm)
			cmObj = cm.DeepCopy()
			writeJSON(w, cmObj)
		case r.Method == http.MethodGet && strings.HasPrefix(r.URL.Path, "/api/v1/namespaces/default/pods/"):
			name := strings.TrimPrefix(r.URL.Path, "/api/v1/namespaces/default/pods/")
			if name == "t-1" && canceled.CompareAndSwap(false, true) {
				cancelReq()
				time.Sleep(10 * time.Millisecond)
			}
			writeJSON(w, pods[name])
		case r.Method == http.MethodPut && strings.HasPrefix(r.URL.Path, "/api/v1/namespaces/default/pods/"):
			name := strings.TrimPrefix(r.URL.Path, "/api/v1/namespaces/default/pods/")
			var p corev1.Pod
			_ = json.NewDecoder(r.Body).Decode(&p)
			pods[name] = p.DeepCopy()
			podPuts.Add(1)
			writeJSON(w, pods[name])
		default:
			w.WriteHeader(http.StatusNotFound)
		}
	}))
	defer srv.Close()

	realKube, err := kubernetes.NewForConfig(&rest.Config{Host: srv.URL, ContentConfig: rest.ContentConfig{ContentType: "application/json"}})
	if err != nil {
		t.Fatal(err)
	}
	c := newTestGangController(t, nil, fake.NewSimpleDynamicClient(runtime.NewScheme()), nil, true)
	c.clientset = realKube
	c.webhookClientset = realKube
	_, _, err = c.mutateGangRecord(context.Background(), "job-fo", func(*gang.Record) (*gang.Record, bool, error) {
		r := gang.NewRecord(&gang.Spec{ID: "job-fo", WKey: "default/t", Namespace: "default", RootKind: workload.KindJob, RootName: "t", Size: 2}, gang.DefaultVIPCIDR, gang.ModeFullGang, gang.DefaultHoldTimeout, "fp", false, c.now())
		r.Gen = 1
		r.Phase = gang.PhaseRunning
		r.Members[0] = &gang.MemberRecord{Index: 0, PodUID: "u0", PodName: "t-0", Namespace: "default", NodeName: "n0", PodIP: "10.0.0.1", State: gang.MemberReady}
		r.Members[1] = &gang.MemberRecord{Index: 1, PodUID: "u1", PodName: "t-1", Namespace: "default", NodeName: "n1", PodIP: "10.0.0.2", State: gang.MemberReady}
		return r, true, nil
	})
	if err != nil {
		t.Fatal(err)
	}
	body, _ := json.Marshal(gang.CutRequest{
		PodNamespace: "default", PodName: "t-0", ExpectedPodUID: "u0",
		Gang: gang.ActionRef{ID: "job-fo", Index: 0, Gen: 1}, Reason: "spot",
	})
	code := 0
	c.handleGangAgentAction(reqCtx, internalauth.ActionGangCutRequest, "n0", body, func(sc int, _ any, _ string, _ bool) { code = sc })
	if code != http.StatusOK {
		t.Fatalf("expected HTTP 200, got %d", code)
	}
	waitCtx, cancelWait := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancelWait()
	c.waitGangFanOut(waitCtx)
	if reqCtx.Err() != context.Canceled {
		t.Fatal("expected request context to be canceled during fan-out")
	}
	if podPuts.Load() != 2 {
		t.Fatalf("expected both pod directive PUTs to succeed after request cancel, got %d", podPuts.Load())
	}
	mu.Lock()
	defer mu.Unlock()
	for _, name := range []string{"t-0", "t-1"} {
		if !strings.Contains(pods[name].Annotations[gang.AnnGangDirective], `"phase":"Quiescing"`) {
			t.Fatalf("expected %s updated to Quiescing after request cancel, got %q", name, pods[name].Annotations[gang.AnnGangDirective])
		}
	}
}

func TestGangLWSWorkerLivePodDetachedActiveCutOnly(t *testing.T) {
	ctx := context.Background()
	gangID := gang.LWSGroupGangID("lws-1", 0)
	listKinds := map[schema.GroupVersionResource]string{
		lwsGVR:       "LeaderWorkerSetList",
		hibernautGVR: "HibernautList",
	}
	lws := &unstructured.Unstructured{Object: map[string]any{
		"apiVersion": "leaderworkerset.x-k8s.io/v1",
		"kind":       workload.KindLWS,
		"metadata":   map[string]any{"name": "run", "namespace": "ml", "uid": "lws-1"},
	}}
	sm := &unstructured.Unstructured{Object: map[string]any{
		"apiVersion": "hibernaut.gke.io/v1alpha1",
		"kind":       "Hibernaut",
		"metadata": map[string]any{
			"name": "sts-run-0-1", "namespace": "ml",
			"ownerReferences": []any{map[string]any{
				"apiVersion": "leaderworkerset.x-k8s.io/v1", "kind": workload.KindLWS,
				"name": "run", "uid": "lws-1", "controller": true,
			}},
		},
	}}
	liveWorker := &corev1.Pod{
		ObjectMeta: metav1.ObjectMeta{
			Name: "run-0-1", Namespace: "ml", UID: "u-1",
			Labels: map[string]string{
				labelEnabled: "true", workload.LabelAllowStatefulSet: "true",
				workload.LabelLWSName: "run", workload.LabelLWSGroupIndex: "0",
			},
			Annotations: map[string]string{
				"hibernaut.gke.io/injected":      "true",
				workload.AnnotationMigrationName: "sts-run-0-1",
				gang.AnnGangID:                   string(gangID),
				gang.AnnGangIndex:                "1",
				gang.AnnGangGen:                  "2",
			},
			OwnerReferences: []metav1.OwnerReference{{
				APIVersion: "apps/v1", Kind: workload.KindStatefulSet, Name: "run-0", UID: "wsts-1", Controller: ptr.To(true), BlockOwnerDeletion: ptr.To(true),
			}},
		},
		Spec: corev1.PodSpec{NodeName: "n1"},
	}
	workerSTS := &appsv1.StatefulSet{
		ObjectMeta: metav1.ObjectMeta{
			Name: "run-0", Namespace: "ml", UID: "wsts-1",
			OwnerReferences: []metav1.OwnerReference{{
				APIVersion: "v1", Kind: workload.KindPod, Name: "run-0", UID: "u-0", Controller: ptr.To(true),
			}},
		},
	}
	replacedLeader := &corev1.Pod{ObjectMeta: metav1.ObjectMeta{Name: "run-0", Namespace: "ml", UID: "u-0-new"}}

	runCase := func(phase gang.Phase, state gang.MemberState, includeLWS, crossCluster bool, includeReplacedLeader bool) int {
		t.Helper()
		kubeObjs := []runtime.Object{liveWorker.DeepCopy(), workerSTS.DeepCopy()}
		if includeReplacedLeader {
			kubeObjs = append(kubeObjs, replacedLeader.DeepCopy())
		}
		dynObjs := []runtime.Object{sm.DeepCopy()}
		if includeLWS {
			dynObjs = append(dynObjs, lws.DeepCopy())
		}
		dyn := fake.NewSimpleDynamicClientWithCustomListKinds(runtime.NewScheme(), listKinds, dynObjs...)
		c := newTestGangController(t, k8sfake.NewSimpleClientset(kubeObjs...), dyn, nil, true)
		gIdx := 0
		_, _, err := c.mutateGangRecord(ctx, gangID, func(*gang.Record) (*gang.Record, bool, error) {
			spec := &gang.Spec{ID: gangID, RootUID: "lws-1", GroupIndex: &gIdx, WKey: "ml/lws/run/group-0", Namespace: "ml", RootKind: workload.KindLWS, RootName: "run", Size: 2}
			r := gang.NewRecord(spec, gang.DefaultVIPCIDR, gang.ModeFullGang, gang.DefaultHoldTimeout, "fp", crossCluster, c.now())
			r.Gen = 2
			r.Phase = phase
			r.CutMode = gang.ModeFullGang
			r.Members[0] = &gang.MemberRecord{Index: 0, PodUID: "u-0", PodName: "run-0", Namespace: "ml", NodeName: "n0", Victim: true, State: gang.MemberCommitted}
			r.Members[1] = &gang.MemberRecord{Index: 1, PodUID: "u-1", PodName: "run-0-1", Namespace: "ml", NodeName: "n1", Victim: true, State: gang.MemberAligned}
			return r, true, nil
		})
		if err != nil {
			t.Fatal(err)
		}
		body, _ := json.Marshal(gang.ReportRequest{
			PodNamespace: "ml", PodName: "run-0-1", ExpectedPodUID: "u-1",
			Gang:  gang.ActionRef{ID: string(gangID), Index: 1, Gen: 2},
			State: state,
		})
		code := 0
		c.handleGangAgentAction(ctx, internalauth.ActionGangReport, "n1", body, func(sc int, _ any, _ string, _ bool) { code = sc })
		return code
	}

	// Non-terminating worker succeeds in Cutting (both leader missing and leader UID-replaced).
	if code := runCase(gang.PhaseCutting, gang.MemberPlugged, true, false, false); code != http.StatusOK {
		t.Fatalf("live worker Cutting leader-missing: got %d, want 200", code)
	}
	if code := runCase(gang.PhaseCutting, gang.MemberPlugged, true, false, true); code != http.StatusOK {
		t.Fatalf("live worker Cutting leader-replaced: got %d, want 200", code)
	}
	// resolveDetachedLWSWorkerSpec allows all 4 active cut phases and rejects all others for non-terminating workers.
	dyn := fake.NewSimpleDynamicClientWithCustomListKinds(runtime.NewScheme(), listKinds, lws.DeepCopy(), sm.DeepCopy())
	c := newTestGangController(t, k8sfake.NewSimpleClientset(liveWorker.DeepCopy()), dyn, nil, true)
	ref := gang.ActionRef{ID: string(gangID), Index: 1, Gen: 2}
	gIdx := 0
	for _, tc := range []struct {
		phase gang.Phase
		want  bool
	}{
		{gang.PhaseQuiescing, true},
		{gang.PhaseCutting, true},
		{gang.PhaseEscalating, true},
		{gang.PhaseHoldM1, true},
		{gang.PhaseForming, false},
		{gang.PhaseRunning, false},
		{gang.PhaseSuspended, false},
		{gang.PhaseResuming, false},
		{gang.PhaseAborting, false},
	} {
		_, _, _ = c.mutateGangRecord(ctx, gangID, func(*gang.Record) (*gang.Record, bool, error) {
			spec := &gang.Spec{ID: gangID, RootUID: "lws-1", GroupIndex: &gIdx, WKey: "ml/lws/run/group-0", Namespace: "ml", RootKind: workload.KindLWS, RootName: "run", Size: 2}
			r := gang.NewRecord(spec, gang.DefaultVIPCIDR, gang.ModeFullGang, gang.DefaultHoldTimeout, "fp", false, c.now())
			r.Gen = 2
			r.Phase = tc.phase
			r.Members[1] = &gang.MemberRecord{Index: 1, PodUID: "u-1", PodName: "run-0-1", Namespace: "ml", NodeName: "n1"}
			return r, true, nil
		})
		spec, dead, err := c.resolveDetachedLWSWorkerSpec(ctx, liveWorker, "n1", "u-1", ref)
		if err != nil || dead || (spec != nil) != tc.want {
			t.Fatalf("phase=%s: spec=%v dead=%v err=%v wantRecovered=%v", tc.phase, spec != nil, dead, err, tc.want)
		}
	}
	// Even for cross-cluster gang, rootDeleted must NOT trigger when DeletionTimestamp == nil.
	if code := runCase(gang.PhaseCutting, gang.MemberPlugged, false, true, false); code != http.StatusForbidden {
		t.Fatalf("live worker cross-cluster deleted LWS: got %d, want 403", code)
	}
}

func TestGangDirectiveRepairPhasesAndLogs(t *testing.T) {
	ctx := context.Background()
	for _, ph := range []gang.Phase{gang.PhaseQuiescing, gang.PhaseCutting, gang.PhaseHoldM1, gang.PhaseEscalating, gang.PhaseResuming, gang.PhaseAborting} {
		if !needsDirectiveRepair(&gang.Record{Phase: ph, Gen: 2}) {
			t.Fatalf("expected needsDirectiveRepair=true for %s", ph)
		}
	}
	for _, ph := range []gang.Phase{gang.PhaseRunning, gang.PhaseSuspended} {
		if needsDirectiveRepair(&gang.Record{Phase: ph, Gen: 2}) {
			t.Fatalf("expected needsDirectiveRepair=false for %s", ph)
		}
	}

	var (
		logMu sync.Mutex
		logs  []string
	)
	logger := funcr.New(func(prefix, args string) {
		logMu.Lock()
		logs = append(logs, prefix+" "+args)
		logMu.Unlock()
	}, funcr.Options{})

	pConflict := &corev1.Pod{ObjectMeta: metav1.ObjectMeta{Name: "p-conflict", Namespace: "ml", UID: "u-c"}}
	pGetErr := &corev1.Pod{ObjectMeta: metav1.ObjectMeta{Name: "p-geterr", Namespace: "ml", UID: "u-g"}}
	kube := k8sfake.NewSimpleClientset(pConflict, pGetErr)
	var conflictUpdates atomic.Int32
	kube.PrependReactor("get", "pods", func(act k8stesting.Action) (bool, runtime.Object, error) {
		ga := act.(k8stesting.GetAction)
		if ga.GetName() == "p-geterr" {
			return true, nil, errors.New("transient get error")
		}
		return false, nil, nil
	})
	kube.PrependReactor("update", "pods", func(act k8stesting.Action) (bool, runtime.Object, error) {
		conflictUpdates.Add(1)
		return true, nil, apierrors.NewConflict(schema.GroupResource{Resource: "pods"}, "p-conflict", errors.New("rv conflict"))
	})
	c := newTestGangController(t, kube, fake.NewSimpleDynamicClient(runtime.NewScheme()), nil, true)
	c.log = logger

	rec := &gang.Record{
		ID: "g-log", WKey: "ml/g", Namespace: "ml", RootKind: workload.KindJob, RootName: "g",
		Size: 3, VIPCIDR: gang.DefaultVIPCIDR, Gen: 2, Rev: 5, Phase: gang.PhaseCutting,
		Members: map[int]*gang.MemberRecord{
			0: {Index: 0, Namespace: "ml", PodName: "p-conflict", PodUID: "u-c"},
			1: {Index: 1, Namespace: "ml", PodName: "p-geterr", PodUID: "u-g"},
			2: {Index: 2, Namespace: "ml", PodName: "p-missing", PodUID: "u-m"},
		},
	}
	c.fanOutGangDirectives(ctx, rec)
	if conflictUpdates.Load() != 4 {
		t.Fatalf("expected 4 conflict attempts, got %d", conflictUpdates.Load())
	}

	// Verify gang state transition logging on phase/gen change, silent on rev-only update.
	spec := &gang.Spec{ID: "g-tr", WKey: "ml/g-tr", Namespace: "ml", RootKind: workload.KindJob, RootName: "g-tr", Size: 2}
	_, _, _ = c.mutateGangRecord(ctx, "g-tr", func(*gang.Record) (*gang.Record, bool, error) {
		r := gang.NewRecord(spec, gang.DefaultVIPCIDR, gang.ModeFullGang, gang.DefaultHoldTimeout, "fp", false, c.now())
		r.Gen = 1
		r.Rev = 1
		r.Phase = gang.PhaseRunning
		return r, true, nil
	})
	_, _, _ = c.mutateGangRecord(ctx, "g-tr", func(cur *gang.Record) (*gang.Record, bool, error) {
		cur.Rev = 2
		return cur, true, nil
	})
	_, _, _ = c.mutateGangRecord(ctx, "g-tr", func(cur *gang.Record) (*gang.Record, bool, error) {
		cur.Gen = 2
		cur.Rev = 3
		cur.Phase = gang.PhaseQuiescing
		cur.LastReason = "spot"
		return cur, true, nil
	})

	logMu.Lock()
	joined := strings.Join(logs, "\n")
	logMu.Unlock()
	if !strings.Contains(joined, "Failed to get pod for gang directive annotation") || !strings.Contains(joined, "ml/p-geterr") {
		t.Fatalf("expected GET error log, got:\n%s", joined)
	}
	if strings.Contains(joined, "ml/p-missing") {
		t.Fatalf("expected NotFound GET not logged, got:\n%s", joined)
	}
	if !strings.Contains(joined, "Gave up updating gang directive annotation after repeated conflicts") || !strings.Contains(joined, "ml/p-conflict") {
		t.Fatalf("expected conflict exhaustion log, got:\n%s", joined)
	}
	if strings.Count(joined, "Gang state transition") != 2 {
		t.Fatalf("expected exactly 2 transition logs (create + Running->Quiescing, skipping rev-only), got:\n%s", joined)
	}
	if !strings.Contains(joined, `"old"="Running"`) || !strings.Contains(joined, `"new"="Quiescing"`) || !strings.Contains(joined, `"reason"="spot"`) {
		t.Fatalf("expected old/new/reason fields in transition log, got:\n%s", joined)
	}

	// Verify runGangTickOnce repairs a missing directive in PhaseCutting even when no state change occurs.
	job, pRepair := makeIndexedGangJobAndPod("ml", "rep", "job-rep", 2, 0, "u-r0", "rep-0", "n0", "10.0.0.30", false)
	kubeRep := k8sfake.NewSimpleClientset(job, pRepair)
	cRep := newTestGangController(t, kubeRep, fake.NewSimpleDynamicClient(runtime.NewScheme()), nil, true)
	_, _, _ = cRep.mutateGangRecord(ctx, "job-rep", func(*gang.Record) (*gang.Record, bool, error) {
		r := gang.NewRecord(&gang.Spec{ID: "job-rep", WKey: "ml/rep", Namespace: "ml", RootKind: workload.KindJob, RootName: "rep", Size: 2}, gang.DefaultVIPCIDR, gang.ModeFullGang, gang.DefaultHoldTimeout, "fp", false, cRep.now())
		r.Gen = 2
		r.Rev = 4
		r.Phase = gang.PhaseCutting
		r.CutDeadlineUnix = cRep.now().Add(time.Minute).Unix()
		r.Members[0] = &gang.MemberRecord{Index: 0, Namespace: "ml", PodName: "rep-0", PodUID: "u-r0", State: gang.MemberAligned}
		return r, true, nil
	})
	cRep.runGangTickOnce(ctx)
	gotRep, _ := kubeRep.CoreV1().Pods("ml").Get(ctx, "rep-0", metav1.GetOptions{})
	if !strings.Contains(gotRep.Annotations[gang.AnnGangDirective], `"phase":"Cutting"`) {
		t.Fatalf("expected runGangTickOnce to repair missing Cutting directive, got %q", gotRep.Annotations[gang.AnnGangDirective])
	}
}
