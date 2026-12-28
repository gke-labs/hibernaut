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
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/go-logr/logr/funcr"
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/client-go/dynamic/fake"
	k8sfake "k8s.io/client-go/kubernetes/fake"
	k8stesting "k8s.io/client-go/testing"
	"k8s.io/utils/ptr"

	"github.com/gke-labs/hibernaut/pkg/gang"
	"github.com/gke-labs/hibernaut/pkg/internalauth"
	"github.com/gke-labs/hibernaut/pkg/workload"
)

func countSuspendedReclaimLogs(mu *sync.Mutex, lines *[]string, source, podUID string) int {
	mu.Lock()
	defer mu.Unlock()
	n := 0
	for _, line := range *lines {
		if strings.Contains(line, "Reclaimed dead restored gang member in Suspended phase") &&
			strings.Contains(line, source) &&
			strings.Contains(line, podUID) {
			n++
		}
	}
	return n
}

func TestGangAllocateRaySlotReclaimsDeadSuspendedRestored(t *testing.T) {
	ctx := context.Background()
	now := time.Now().UTC()
	migName := workload.BuildMultiNodeRayPodTarget("ml", workload.KindRayCluster, "demo-ray", "workers", 1, "").HibernautName
	runCase := func(name string, workerPod *corev1.Pod, wantErr bool, wantNamePrefix string) {
		t.Run(name, func(t *testing.T) {
			rc := makeCtrlRayCluster("ml", "demo-ray", "rc-1", 1, true, true)
			dyn := fake.NewSimpleDynamicClientWithCustomListKinds(runtime.NewScheme(), newTestRayListKinds(), rc)
			var kubeObjs []runtime.Object
			if workerPod != nil {
				kubeObjs = append(kubeObjs, workerPod)
			}
			kube := k8sfake.NewSimpleClientset(kubeObjs...)
			c := newTestRayGangController(t, kube, dyn, true, true)
			var logMu sync.Mutex
			var logLines []string
			c.log = funcr.New(newCapturedGangLogger(&logMu, &logLines), funcr.Options{})

			seed := &gang.Record{
				ID:              "rc-1",
				WKey:            "ml/raycluster/demo-ray",
				Namespace:       "ml",
				RootKind:        workload.KindRayCluster,
				RootName:        "demo-ray",
				RootUID:         "rc-1",
				ChildRootName:   "demo-ray",
				ChildRootUID:    "rc-1",
				HeadServiceName: "demo-ray-head-svc",
				Phase:           gang.PhaseSuspended,
				CutMode:         gang.ModeFullGang,
				Gen:             4,
				Rev:             10,
				Size:            2,
				VIPCIDR:         gang.DefaultVIPCIDR,
				Members: map[int]*gang.MemberRecord{
					0: {Index: 0, Namespace: "ml", PodUID: "h-0", PodName: "demo-ray-head-h0g4", State: gang.MemberRestored, SnapshotGen: 4, SnapshotID: "snap-h0"},
					1: {Index: 1, Namespace: "ml", PodUID: "w-1", PodName: "demo-ray-workers-worker-h1g4", PodIP: "10.0.0.5", NodeName: "node-1", HibernautName: migName, State: gang.MemberRestored, SnapshotGen: 4, SnapshotID: "snap-w1", ReservedPodName: "demo-ray-workers-worker-h1g4", ReservedGen: 4, ReservedAtUnix: now.Unix()},
				},
			}
			if _, _, err := c.mutateGangRecord(ctx, "rc-1", func(*gang.Record) (*gang.Record, bool, error) { return seed.Clone(), true, nil }); err != nil {
				t.Fatal(err)
			}
			gctx := &gangAdmissionContext{
				spec: &gang.Spec{
					ID: "rc-1", WKey: "ml/raycluster/demo-ray", Namespace: "ml",
					RootKind: workload.KindRayCluster, RootName: "demo-ray", RootUID: "rc-1",
					ChildRootName: "demo-ray", ChildRootUID: "rc-1", HeadServiceName: "demo-ray-head-svc",
					Size: 2, Index: -1, SlotGroup: "workers", SlotOffset: 1, SlotCount: 1, SlotHint: -1,
					MemberIdentity: func(i int) (string, string) {
						if i == 0 {
							return "h", "head/0"
						}
						return migName, "workers/1"
					},
				},
			}
			pod := makeCtrlRayPod("ml", "demo-ray", "rc-1", "worker", "workers", true, true)
			_, err := c.gangAllocateRaySlot(ctx, gctx, pod, rayPass1State{slot: -1}, false, false)
			after, _ := c.getGangRecord(ctx, "rc-1")
			if wantErr {
				if !errors.Is(err, gang.ErrNoAvailableRaySlot) {
					t.Fatalf("expected ErrNoAvailableRaySlot, got %v", err)
				}
				if after.Members[1].State != gang.MemberRestored || after.Members[1].PodUID != "w-1" {
					t.Fatalf("expected member 1 untouched, got %+v", after.Members[1])
				}
				if got := countSuspendedReclaimLogs(&logMu, &logLines, "admission", "w-1"); got != 0 {
					t.Fatalf("expected 0 reclaim logs, got %d (%v)", got, logLines)
				}
				return
			}
			if err != nil {
				t.Fatalf("expected allocation to succeed, got %v", err)
			}
			if gctx.spec.Index != 1 || !strings.HasPrefix(gctx.rayAssignedName, wantNamePrefix) {
				t.Fatalf("unexpected slot=%d assignedName=%q", gctx.spec.Index, gctx.rayAssignedName)
			}
			m1 := after.Members[1]
			if m1.State != gang.MemberCommitted || m1.PodUID != "" || m1.PodIP != "" || m1.NodeName != "" || m1.ReservedGen != 4 || m1.SnapshotID != "snap-w1" {
				t.Fatalf("unexpected member 1 state after reclaim: %+v", m1)
			}
			// Confirm reclaimed slot produces a restore allocation in AllocateRaySlot.
			checkRec := after.Clone()
			checkRec.Members[1].ReservedPodName = ""
			checkRec.Members[1].ReservedGen = 0
			checkRec.Members[1].ReservedAtUnix = 0
			alloc, aErr := gang.AllocateRaySlot(checkRec, gang.RaySlotRequest{Group: "workers", Offset: 1, Count: 1, Hint: -1, Pass1Slot: -1, GenerateName: pod.GenerateName}, now)
			if aErr != nil || !alloc.IsRestore || alloc.Slot != 1 {
				t.Fatalf("expected IsRestore=true on slot 1, got alloc=%+v err=%v", alloc, aErr)
			}
			if got := countSuspendedReclaimLogs(&logMu, &logLines, "admission", "w-1"); got != 1 {
				t.Fatalf("expected 1 admission reclaim log, got %d (%v)", got, logLines)
			}
		})
	}

	runCase("dead_deleted", nil, false, "demo-ray-workers-worker-h1g4")
	failedOwned := &corev1.Pod{
		ObjectMeta: metav1.ObjectMeta{
			Name: "demo-ray-workers-worker-h1g4", Namespace: "ml", UID: "w-1",
			OwnerReferences: []metav1.OwnerReference{{APIVersion: "ray.io/v1", Kind: "RayCluster", Name: "demo-ray", UID: "rc-1", Controller: ptr.To(true), BlockOwnerDeletion: ptr.To(true)}},
		},
		Status: corev1.PodStatus{Phase: corev1.PodFailed},
	}
	runCase("dead_failed_same_owner_suffixed", failedOwned, false, "demo-ray-workers-worker-h1g4-r")
	livePod := &corev1.Pod{
		ObjectMeta: metav1.ObjectMeta{Name: "demo-ray-workers-worker-h1g4", Namespace: "ml", UID: "w-1"},
		Status:     corev1.PodStatus{Phase: corev1.PodRunning},
	}
	runCase("live_untouched", livePod, true, "")
	delTime := metav1.NewTime(now.Add(30 * time.Second))
	termPod := &corev1.Pod{
		ObjectMeta: metav1.ObjectMeta{
			Name: "demo-ray-workers-worker-h1g4", Namespace: "ml", UID: "w-1",
			DeletionTimestamp: &delTime, DeletionGracePeriodSeconds: ptr.To(int64(30)),
		},
		Status: corev1.PodStatus{Phase: corev1.PodRunning},
	}
	runCase("terminating_active_untouched", termPod, true, "")
}

func TestHandleGangAgentActionRestoredReclaimsDeadSuspendedPeer(t *testing.T) {
	ctx := context.Background()
	now := time.Now().UTC()
	gangID := types.UID("job-susp-rpc")
	job, p0 := makeIndexedGangJobAndPod("default", "train", gangID, 3, 0, "uid-0", "train-0-a", "node-0", "10.116.0.5", false)
	_, p2 := makeIndexedGangJobAndPod("default", "train", gangID, 3, 2, "uid-2-new", "train-2-b", "node-2", "10.116.2.5", false)
	p0.Status.Phase = corev1.PodRunning
	p2.Status.Phase = corev1.PodRunning
	p2.Annotations["hibernaut.gke.io/injected"] = "true"
	p2.Annotations[gang.AnnGangID] = string(gangID)
	p2.Annotations[gang.AnnGangIndex] = strconv.Itoa(2)
	p2.Annotations[gang.AnnGangSize] = "3"
	p2.Annotations[gang.AnnGangVIP] = "198.18.0.3"
	p2.Annotations[gang.AnnGangGen] = "4"
	p2.Annotations[workload.AnnotationMigrationName] = "job-train-2"
	p2.Annotations[annRestoreFrom] = "snap-2"

	sm2 := &unstructured.Unstructured{Object: map[string]any{
		"apiVersion": "hibernaut.gke.io/v1alpha1",
		"kind":       "Hibernaut",
		"metadata":   map[string]any{"name": "job-train-2", "namespace": "default"},
		"status":     map[string]any{"lastSnapshotID": "snap-2", "snapshotBucket": "bkt-a"},
	}}
	// Peer 1 pod ("train-1-a", "uid-1-dead") is intentionally omitted (NotFound).
	kube := k8sfake.NewSimpleClientset(job, p0, p2, makeTestNode("node-0", "10.116.0.0/24"), makeTestNode("node-2", "10.116.2.0/24"))
	dyn := fake.NewSimpleDynamicClient(runtime.NewScheme(), sm2)
	c := newTestGangController(t, kube, dyn, nil, true)
	var logMu sync.Mutex
	var logLines []string
	c.log = funcr.New(newCapturedGangLogger(&logMu, &logLines), funcr.Options{})

	spec := &gang.Spec{ID: gangID, WKey: "default/train", Namespace: "default", RootKind: workload.KindJob, RootName: "train", Size: 3}
	if _, _, err := c.mutateGangRecord(ctx, gangID, func(*gang.Record) (*gang.Record, bool, error) {
		r := gang.NewRecord(spec, gang.DefaultVIPCIDR, gang.ModeAuto, 60*time.Second, "fp", false, now)
		r.Phase = gang.PhaseSuspended
		r.Gen = 4
		r.Rev = 8
		r.Members[0] = &gang.MemberRecord{Index: 0, Namespace: "default", PodUID: "uid-0", PodName: "train-0-a", PodIP: "10.116.0.5", NodeName: "node-0", State: gang.MemberRestored, SnapshotGen: 4, SnapshotID: "snap-0"}
		r.Members[1] = &gang.MemberRecord{Index: 1, Namespace: "default", PodUID: "uid-1-dead", PodName: "train-1-a", PodIP: "10.116.1.5", NodeName: "node-1", State: gang.MemberRestored, SnapshotGen: 4, SnapshotID: "snap-1"}
		r.Members[2] = &gang.MemberRecord{Index: 2, Namespace: "default", PodUID: "", PodName: "train-2-a", State: gang.MemberCommitted, SnapshotGen: 4, SnapshotID: "snap-2"}
		return r, true, nil
	}); err != nil {
		t.Fatal(err)
	}

	raw, _ := json.Marshal(gang.ReportRequest{
		PodNamespace: "default", PodName: "train-2-b", ExpectedPodUID: "uid-2-new",
		Gang: gang.ActionRef{ID: string(gangID), Index: 2, Gen: 4}, State: gang.MemberRestored, SnapshotID: "snap-2",
	})
	var code int
	var errMsg string
	c.handleGangAgentAction(ctx, internalauth.ActionGangReport, "node-2", raw, func(sc int, _ any, msg string, _ bool) {
		code, errMsg = sc, msg
	})
	if code != http.StatusOK {
		t.Fatalf("expected 200, got %d (%s)", code, errMsg)
	}
	after, _ := c.getGangRecord(ctx, gangID)
	if after.Phase != gang.PhaseSuspended {
		t.Fatalf("expected gang to stay PhaseSuspended, got %s", after.Phase)
	}
	if after.Members[0].State != gang.MemberRestored || after.Members[0].PodUID != "uid-0" {
		t.Fatalf("expected live peer 0 untouched, got %+v", after.Members[0])
	}
	if after.Members[1].State != gang.MemberCommitted || after.Members[1].PodUID != "" || after.Members[1].PodIP != "" || after.Members[1].NodeName != "" {
		t.Fatalf("expected dead peer 1 reclaimed to MemberCommitted, got %+v", after.Members[1])
	}
	if after.Members[2].State != gang.MemberRestored || after.Members[2].PodUID != "uid-2-new" {
		t.Fatalf("expected reporting peer 2 MemberRestored, got %+v", after.Members[2])
	}
	if got := countSuspendedReclaimLogs(&logMu, &logLines, "report", "uid-1-dead"); got != 1 {
		t.Fatalf("expected 1 report reclaim log, got %d (%v)", got, logLines)
	}
}

func TestRunGangTickOnceReclaimsDeadSuspendedRestoredNonRay(t *testing.T) {
	ctx := context.Background()
	now := time.Now().UTC()
	gangID := types.UID("job-susp-tick")
	job, p1 := makeIndexedGangJobAndPod("default", "train", gangID, 3, 1, "uid-1-live", "train-1-a", "node-1", "10.116.1.5", false)
	p1.Status.Phase = corev1.PodRunning
	kube := k8sfake.NewSimpleClientset(job, p1)
	kube.PrependReactor("get", "pods", func(a k8stesting.Action) (bool, runtime.Object, error) {
		if ga, ok := a.(k8stesting.GetAction); ok && ga.GetName() == "train-2-err" {
			return true, nil, errors.New("transient apiserver error")
		}
		return false, nil, nil
	})
	dyn := fake.NewSimpleDynamicClient(runtime.NewScheme())
	c := newTestGangController(t, kube, dyn, nil, true)
	var logMu sync.Mutex
	var logLines []string
	c.log = funcr.New(newCapturedGangLogger(&logMu, &logLines), funcr.Options{})

	spec := &gang.Spec{ID: gangID, WKey: "default/train", Namespace: "default", RootKind: workload.KindJob, RootName: "train", Size: 4}
	if _, _, err := c.mutateGangRecord(ctx, gangID, func(*gang.Record) (*gang.Record, bool, error) {
		r := gang.NewRecord(spec, gang.DefaultVIPCIDR, gang.ModeAuto, 60*time.Second, "fp", false, now)
		r.Phase = gang.PhaseSuspended
		r.Gen = 3
		r.Rev = 6
		r.Members[0] = &gang.MemberRecord{Index: 0, Namespace: "default", PodUID: "uid-0-dead", PodName: "train-0-a", PodIP: "10.116.0.5", NodeName: "node-0", State: gang.MemberRestored, SnapshotGen: 3, SnapshotID: "snap-0"}
		r.Members[1] = &gang.MemberRecord{Index: 1, Namespace: "default", PodUID: "uid-1-live", PodName: "train-1-a", PodIP: "10.116.1.5", NodeName: "node-1", State: gang.MemberRestored, SnapshotGen: 3, SnapshotID: "snap-1"}
		r.Members[2] = &gang.MemberRecord{Index: 2, Namespace: "default", PodUID: "uid-2-err", PodName: "train-2-err", PodIP: "10.116.2.5", NodeName: "node-2", State: gang.MemberRestored, SnapshotGen: 3, SnapshotID: "snap-2"}
		r.Members[3] = &gang.MemberRecord{Index: 3, Namespace: "default", PodUID: "uid-3-noname", PodName: "", State: gang.MemberRestored, SnapshotGen: 3, SnapshotID: "snap-3"}
		return r, true, nil
	}); err != nil {
		t.Fatal(err)
	}

	c.runGangTickOnce(ctx)
	after, _ := c.getGangRecord(ctx, gangID)
	if after.Phase != gang.PhaseSuspended {
		t.Fatalf("expected PhaseSuspended, got %s", after.Phase)
	}
	if after.Members[0].State != gang.MemberCommitted || after.Members[0].PodUID != "" || after.Members[0].PodIP != "" || after.Members[0].NodeName != "" || after.Members[0].PodName != "train-0-a" {
		t.Fatalf("expected member 0 reclaimed, got %+v", after.Members[0])
	}
	for _, idx := range []int{1, 2, 3} {
		if after.Members[idx].State != gang.MemberRestored {
			t.Fatalf("expected member %d left MemberRestored, got %+v", idx, after.Members[idx])
		}
	}
	if got := countSuspendedReclaimLogs(&logMu, &logLines, "tick", "uid-0-dead"); got != 1 {
		t.Fatalf("expected 1 tick reclaim log, got %d (%v)", got, logLines)
	}
}
