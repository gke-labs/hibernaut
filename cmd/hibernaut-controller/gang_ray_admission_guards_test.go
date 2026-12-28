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
	"encoding/base64"
	"encoding/binary"
	"encoding/json"
	"errors"
	"fmt"
	"hash/crc32"
	"io"
	"net/http"
	"net/http/httptest"
	"net/url"
	"slices"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/go-logr/logr/funcr"
	admissionv1 "k8s.io/api/admission/v1"
	batchv1 "k8s.io/api/batch/v1"
	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/api/resource"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/client-go/dynamic/fake"
	k8sfake "k8s.io/client-go/kubernetes/fake"
	k8stesting "k8s.io/client-go/testing"
	"k8s.io/utils/ptr"

	"github.com/gke-labs/hibernaut/pkg/events"
	"github.com/gke-labs/hibernaut/pkg/gang"
	"github.com/gke-labs/hibernaut/pkg/workload"
)

func makeCtrlRayJob(ns, name, uid string, rcSpec map[string]any, status map[string]any, deleting bool) *unstructured.Unstructured {
	meta := map[string]any{
		"name":        name,
		"namespace":   ns,
		"uid":         uid,
		"annotations": map[string]any{gang.AnnMultiNode: "true"},
	}
	if deleting {
		meta["deletionTimestamp"] = time.Unix(1700000100, 0).UTC().Format(time.RFC3339)
	}
	obj := map[string]any{
		"apiVersion": "ray.io/v1",
		"kind":       workload.KindRayJob,
		"metadata":   meta,
		"spec": map[string]any{
			"submissionMode": "HTTPMode",
			"rayClusterSpec": rcSpec,
		},
	}
	if status != nil {
		obj["status"] = status
	}
	return &unstructured.Unstructured{Object: obj}
}

func TestVerifyTerminatingMissingOwnerClaimRayJob(t *testing.T) {
	ctx := context.Background()
	rc := makeCtrlRayCluster("ml", "demo-rj-c2", "rc-c2", 1, true, true)
	target := workload.BuildMultiNodeRayPodTarget("ml", workload.KindRayJob, "demo-rj", "workers", 1, "")
	now := metav1.NewTime(time.Unix(1700000000, 0))

	makePod := func(rcName, rcUID string) *corev1.Pod {
		p := makeCtrlRayPod("ml", rcName, rcUID, "worker", "workers", true, true)
		p.Name = rcName + "-workers-worker-h1g1"
		p.UID = "pod-u1"
		p.Spec.NodeName = "n1"
		p.DeletionTimestamp = &now
		p.Annotations["hibernaut.gke.io/injected"] = "true"
		p.Annotations[gang.AnnGangID] = "rj-1"
		p.Annotations[gang.AnnGangIndex] = "1"
		p.Annotations[gang.AnnGangGen] = "1"
		return p
	}
	makeSM := func(withOwner bool) *unstructured.Unstructured {
		meta := map[string]any{"name": target.HibernautName, "namespace": "ml"}
		if withOwner {
			meta["ownerReferences"] = []any{map[string]any{
				"apiVersion": "ray.io/v1",
				"kind":       workload.KindRayJob,
				"name":       "demo-rj",
				"uid":        "rj-1",
			}}
		}
		return &unstructured.Unstructured{Object: map[string]any{
			"apiVersion": "hibernaut.gke.io/v1alpha1",
			"kind":       "Hibernaut",
			"metadata":   meta,
			"spec": map[string]any{
				"workloadKind": workload.KindRayJob,
				"workloadName": "demo-rj",
			},
		}}
	}
	seedRec := func(t *testing.T, c *Controller, crossCluster bool, nodeName string) {
		t.Helper()
		rec := &gang.Record{
			ID:                    "rj-1",
			Namespace:             "ml",
			RootKind:              workload.KindRayJob,
			RootName:              "demo-rj",
			RootUID:               "rj-1",
			ChildRootName:         "demo-rj-c2",
			ChildRootUID:          "rc-c2",
			PreviousChildRootName: "demo-rj-c1",
			PreviousChildRootUID:  "rc-c1",
			CrossCluster:          crossCluster,
			Phase:                 gang.PhaseCutting,
			Gen:                   1,
			Size:                  2,
			Members: map[int]*gang.MemberRecord{
				1: {Index: 1, PodUID: "pod-u1", PodName: "demo-rj-c2-workers-worker-h1g1", NodeName: nodeName},
			},
		}
		if _, _, err := c.mutateGangRecord(ctx, "rj-1", func(*gang.Record) (*gang.Record, bool, error) {
			return rec, true, nil
		}); err != nil {
			t.Fatal(err)
		}
	}

	// Empty rayJobUID fails closed.
	liveRJ := makeCtrlRayJob("ml", "demo-rj", "rj-1", rc.Object["spec"].(map[string]any), nil, false)
	c := newTestRayGangController(t, k8sfake.NewSimpleClientset(), fake.NewSimpleDynamicClientWithCustomListKinds(runtime.NewScheme(), newTestRayListKinds(), liveRJ), true, true)
	seedRec(t, c, false, "n1")
	if reason, err := c.verifyTerminatingMissingOwnerClaim(ctx, target, makePod("demo-rj-c2", "rc-c2"), makeSM(false), "n1", "pod-u1"); err != nil || reason == "" {
		t.Fatalf("expected empty rayJobUID denied, got reason=%q err=%v", reason, err)
	}

	// Live RayJob + single-cluster matching current child UID succeeds.
	if reason, err := c.verifyTerminatingMissingOwnerClaim(ctx, target, makePod("demo-rj-c2", "rc-c2"), makeSM(true), "n1", "pod-u1"); err != nil || reason != "" {
		t.Fatalf("expected live RayJob current child allowed, got reason=%q err=%v", reason, err)
	}

	// Live RayJob + single-cluster matching previous child UID during rollover succeeds.
	if reason, err := c.verifyTerminatingMissingOwnerClaim(ctx, target, makePod("demo-rj-c1", "rc-c1"), makeSM(true), "n1", "pod-u1"); err != nil || reason != "" {
		t.Fatalf("expected live RayJob previous child allowed, got reason=%q err=%v", reason, err)
	}

	// Live RayJob + mismatched child UID is rejected without falling back to cross-cluster.
	seedRec(t, c, true, "n1")
	if reason, err := c.verifyTerminatingMissingOwnerClaim(ctx, target, makePod("demo-rj-c9", "rc-c9"), makeSM(true), "n1", "pod-u1"); err != nil || reason == "" {
		t.Fatalf("expected mismatched child UID denied even when CrossCluster=true, got reason=%q err=%v", reason, err)
	}

	// Live RayJob + wrong node is rejected.
	if reason, err := c.verifyTerminatingMissingOwnerClaim(ctx, target, makePod("demo-rj-c2", "rc-c2"), makeSM(true), "n2", "pod-u1"); err != nil || reason == "" {
		t.Fatalf("expected wrong node denied, got reason=%q err=%v", reason, err)
	}

	// Missing or deleting RayJob falls back to cross-cluster only.
	for _, tc := range []struct {
		name         string
		deleting     bool
		crossCluster bool
		wantAllow    bool
	}{
		{name: "missing_single", deleting: false, crossCluster: false, wantAllow: false},
		{name: "missing_cross", deleting: false, crossCluster: true, wantAllow: true},
		{name: "deleting_single", deleting: true, crossCluster: false, wantAllow: false},
		{name: "deleting_cross", deleting: true, crossCluster: true, wantAllow: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			var objs []runtime.Object
			if tc.deleting {
				objs = append(objs, makeCtrlRayJob("ml", "demo-rj", "rj-1", rc.Object["spec"].(map[string]any), nil, true))
			}
			cc := newTestRayGangController(t, k8sfake.NewSimpleClientset(), fake.NewSimpleDynamicClientWithCustomListKinds(runtime.NewScheme(), newTestRayListKinds(), objs...), true, true)
			seedRec(t, cc, tc.crossCluster, "n1")
			reason, err := cc.verifyTerminatingMissingOwnerClaim(ctx, target, makePod("demo-rj-c2", "rc-c2"), makeSM(true), "n1", "pod-u1")
			if err != nil {
				t.Fatalf("unexpected err: %v", err)
			}
			if (reason == "") != tc.wantAllow {
				t.Fatalf("allow=%v (reason=%q), want %v", reason == "", reason, tc.wantAllow)
			}
		})
	}
}

func TestRayCrossClusterHeadServicePreservation(t *testing.T) {
	var mu sync.Mutex
	objs := make(map[string][]byte)
	gen := int64(1)
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		mu.Lock()
		defer mu.Unlock()
		if r.Method == http.MethodPost {
			name := r.URL.Query().Get("name")
			b, _ := io.ReadAll(r.Body)
			objs[name] = b
			gen++
			sum := crc32.Checksum(b, crc32.MakeTable(crc32.Castagnoli))
			var sumBuf [4]byte
			binary.BigEndian.PutUint32(sumBuf[:], sum)
			_ = json.NewEncoder(w).Encode(map[string]any{"name": name, "generation": strconv.FormatInt(gen, 10), "size": strconv.Itoa(len(b)), "crc32c": base64.StdEncoding.EncodeToString(sumBuf[:])})
			return
		}
		if idx := strings.Index(r.URL.Path, "/o/"); idx >= 0 {
			rawName := r.URL.Path[idx+3:]
			name, _ := url.PathUnescape(rawName)
			b, ok := objs[name]
			if !ok {
				http.NotFound(w, r)
				return
			}
			if r.URL.Query().Get("alt") == "media" {
				_, _ = w.Write(b)
				return
			}
			sum := crc32.Checksum(b, crc32.MakeTable(crc32.Castagnoli))
			var sumBuf [4]byte
			binary.BigEndian.PutUint32(sumBuf[:], sum)
			_ = json.NewEncoder(w).Encode(map[string]any{"name": name, "generation": strconv.FormatInt(gen, 10), "size": strconv.Itoa(len(b)), "crc32c": base64.StdEncoding.EncodeToString(sumBuf[:])})
			return
		}
		_ = json.NewEncoder(w).Encode(map[string]any{"items": []any{}})
	}))
	defer srv.Close()

	key := []byte("0123456789abcdef0123456789abcdef")
	gcs := newTestGCSClientForController(t, srv.URL, "bkt-a")
	gcs.ManifestHMACKey = key
	gcs.RequireSignedManifests = true

	ctx := context.Background()
	cA := newTestGangController(t, k8sfake.NewSimpleClientset(), nil, gcs, true)
	cA.gang.rayEnabled = true
	cA.gang.clusterID = "cluster-a"

	specB := &gang.Spec{
		ID:              "rj-b",
		WKey:            "ml/rayjob/demo",
		Namespace:       "ml",
		RootKind:        workload.KindRayJob,
		RootName:        "demo",
		Size:            2,
		HeadServiceName: "rc-b-head-svc",
		MemberIdentity: func(i int) (string, string) {
			return fmt.Sprintf("rj-demo-%d", i), fmt.Sprintf("slot-%d", i)
		},
	}
	lk0 := cA.gangMemberLogicalKey(specB, 0)
	lk1 := cA.gangMemberLogicalKey(specB, 1)
	recA := &gang.Record{
		ID:                       "rj-a",
		WKey:                     "ml/rayjob/demo",
		Namespace:                "ml",
		RootKind:                 workload.KindRayJob,
		RootName:                 "demo",
		Size:                     2,
		VIPCIDR:                  gang.DefaultVIPCIDR,
		SpecFingerprint:          "fp-ray",
		CrossCluster:             true,
		Phase:                    gang.PhaseSuspended,
		Gen:                      2,
		ManifestDirty:            true,
		HeadServiceName:          "rc-a-head-svc",
		PreviousHeadServiceNames: []string{"rc-1", "rc-2", "rc-3", "rc-4", "rc-5", "rc-6", "rc-7", "rc-b-head-svc", "rc-2", "rc-8"},
		Members: map[int]*gang.MemberRecord{
			0: {Index: 0, LogicalKey: lk0, SnapshotID: "s0", SnapshotGen: 2, SnapshotBucket: "bkt-a"},
			1: {Index: 1, LogicalKey: lk1, SnapshotID: "s1", SnapshotGen: 2, SnapshotBucket: "bkt-a"},
		},
	}
	if _, _, err := cA.mutateGangRecord(ctx, "rj-a", func(*gang.Record) (*gang.Record, bool, error) {
		return recA, true, nil
	}); err != nil {
		t.Fatal(err)
	}
	if err := cA.syncGangManifest(ctx, recA); err != nil {
		t.Fatalf("syncGangManifest: %v", err)
	}

	cB := newTestGangController(t, k8sfake.NewSimpleClientset(), nil, gcs, true)
	cB.gang.rayEnabled = true
	cB.gang.clusterID = "cluster-b"
	hyd, _, _, warn, _, err := cB.hydrateGangFromBucket(ctx, nil, specB, gang.ModeAuto, gang.DefaultHoldTimeout, "fp-ray", false)
	if err != nil || hyd == nil {
		t.Fatalf("hydrateGangFromBucket: hyd=%+v warn=%q err=%v", hyd, warn, err)
	}
	wantPrev := []string{"rc-1", "rc-3", "rc-4", "rc-5", "rc-6", "rc-7", "rc-8", "rc-a-head-svc"}
	if !slices.Equal(hyd.PreviousHeadServiceNames, wantPrev) {
		t.Fatalf("PreviousHeadServiceNames=%v, want %v", hyd.PreviousHeadServiceNames, wantPrev)
	}
	if hyd.HeadServiceName != "rc-b-head-svc" {
		t.Fatalf("HeadServiceName=%q, want rc-b-head-svc", hyd.HeadServiceName)
	}
}

func TestResolveDetachedRayPodSpecGuards(t *testing.T) {
	ctx := context.Background()
	rc := makeCtrlRayCluster("ml", "demo-rj-c1", "rc-c1", 1, true, true)
	rj := makeCtrlRayJob("ml", "demo-rj", "rj-1", rc.Object["spec"].(map[string]any), nil, false)
	now := metav1.NewTime(time.Unix(1700000000, 0))

	// (a) Live Pod phase guard: rejected in PhaseRunning, accepted in PhaseCutting.
	c := newTestRayGangController(t, k8sfake.NewSimpleClientset(), fake.NewSimpleDynamicClientWithCustomListKinds(runtime.NewScheme(), newTestRayListKinds(), rj), true, true)
	rec := &gang.Record{
		ID:            "rj-1",
		Namespace:     "ml",
		RootKind:      workload.KindRayJob,
		RootName:      "demo-rj",
		RootUID:       "rj-1",
		ChildRootName: "demo-rj-c1",
		ChildRootUID:  "rc-c1",
		Phase:         gang.PhaseRunning,
		Gen:           1,
		Size:          2,
		Members:       map[int]*gang.MemberRecord{1: {Index: 1, PodUID: "pod-u1", PodName: "demo-rj-c1-w-h1g1", NodeName: "n1"}},
	}
	_, _, _ = c.mutateGangRecord(ctx, "rj-1", func(*gang.Record) (*gang.Record, bool, error) { return rec.Clone(), true, nil })
	livePod := makeCtrlRayPod("ml", "demo-rj-c1", "rc-c1", "worker", "workers", true, true)
	livePod.Name = "demo-rj-c1-w-h1g1"
	livePod.UID = "pod-u1"
	if spec, dead, err := c.resolveDetachedRayPodSpec(ctx, livePod, "n1", "pod-u1", gang.ActionRef{ID: "rj-1", Index: 1, Gen: 1}); err != nil || dead || spec != nil {
		t.Fatalf("expected live Pod rejected in PhaseRunning, got spec=%v dead=%v err=%v", spec, dead, err)
	}
	rec.Phase = gang.PhaseCutting
	gang.RecordRayHeadService(rec, "demo-rj-c2", "rc-c2", "demo-rj-c2-head-svc")
	_, _, _ = c.mutateGangRecord(ctx, "rj-1", func(*gang.Record) (*gang.Record, bool, error) { return rec.Clone(), true, nil })
	// (c) Also verifies rollover (RC_1 -> RC_2) keeps RC_1 worker verifiable via PreviousChildRootUID/Name.
	if spec, dead, err := c.resolveDetachedRayPodSpec(ctx, livePod, "n1", "pod-u1", gang.ActionRef{ID: "rj-1", Index: 1, Gen: 1}); err != nil || dead || spec == nil {
		t.Fatalf("expected live RC_1 Pod accepted in PhaseCutting during rollover, got spec=%v dead=%v err=%v", spec, dead, err)
	}

	// (b) KindRayCluster live lookup: live RC -> rootDead=false; deleting / NotFound / UID mismatch -> rootDead=true.
	for _, tc := range []struct {
		name     string
		rcUID    string
		deleting bool
		present  bool
		wantDead bool
	}{
		{name: "live", rcUID: "rc-1", present: true, wantDead: false},
		{name: "deleting", rcUID: "rc-1", deleting: true, present: true, wantDead: true},
		{name: "uid_mismatch", rcUID: "rc-other", present: true, wantDead: true},
		{name: "not_found", present: false, wantDead: true},
	} {
		t.Run("raycluster_"+tc.name, func(t *testing.T) {
			var objs []runtime.Object
			if tc.present {
				obj := makeCtrlRayCluster("ml", "demo-rc", tc.rcUID, 1, true, true)
				if tc.deleting {
					obj.SetDeletionTimestamp(&now)
				}
				objs = append(objs, obj)
			}
			cc := newTestRayGangController(t, k8sfake.NewSimpleClientset(), fake.NewSimpleDynamicClientWithCustomListKinds(runtime.NewScheme(), newTestRayListKinds(), objs...), true, true)
			rcRec := &gang.Record{
				ID:            "rc-1",
				Namespace:     "ml",
				RootKind:      workload.KindRayCluster,
				RootName:      "demo-rc",
				RootUID:       "rc-1",
				ChildRootName: "demo-rc",
				ChildRootUID:  "rc-1",
				Phase:         gang.PhaseCutting,
				Gen:           1,
				Size:          2,
				Members:       map[int]*gang.MemberRecord{1: {Index: 1, PodUID: "p1", PodName: "demo-rc-w-h1g1", NodeName: "n1"}},
			}
			_, _, _ = cc.mutateGangRecord(ctx, "rc-1", func(*gang.Record) (*gang.Record, bool, error) { return rcRec, true, nil })
			p := makeCtrlRayPod("ml", "demo-rc", "rc-1", "worker", "workers", true, true)
			p.Name = "demo-rc-w-h1g1"
			p.UID = "p1"
			p.DeletionTimestamp = &now
			spec, dead, err := cc.resolveDetachedRayPodSpec(ctx, p, "n1", "p1", gang.ActionRef{ID: "rc-1", Index: 1, Gen: 1})
			if err != nil || spec != nil || dead != tc.wantDead {
				t.Fatalf("spec=%v dead=%v err=%v, want dead=%v", spec, dead, err, tc.wantDead)
			}
		})
	}
}

func TestGangAllocateRaySlotAdoptsCommittedSnapshot(t *testing.T) {
	ctx := context.Background()
	migName := workload.BuildMultiNodeRayPodTarget("ml", workload.KindRayCluster, "demo-ray", "workers", 1, "").HibernautName
	now := time.Now().UTC()
	sm := &unstructured.Unstructured{Object: map[string]any{
		"apiVersion": "hibernaut.gke.io/v1alpha1",
		"kind":       "Hibernaut",
		"metadata":   map[string]any{"name": migName, "namespace": "ml"},
		"status": map[string]any{
			"phase":                 "Suspended",
			"lastSnapshotID":        "snap-ray-1",
			"lastSnapshotCreatedAt": now.Format(time.RFC3339),
			"snapshotBucket":        "bkt-a",
		},
	}}
	rc := makeCtrlRayCluster("ml", "demo-ray", "rc-1", 1, true, true)
	dyn := fake.NewSimpleDynamicClientWithCustomListKinds(runtime.NewScheme(), newTestRayListKinds(), rc, sm)
	kube := k8sfake.NewSimpleClientset()
	c := newTestRayGangController(t, kube, dyn, true, true)
	var logMu sync.Mutex
	var logLines []string
	c.log = funcr.New(newCapturedGangLogger(&logMu, &logLines), funcr.Options{})

	seed := &gang.Record{
		ID:               "rc-1",
		WKey:             "ml/raycluster/demo-ray",
		Namespace:        "ml",
		RootKind:         workload.KindRayCluster,
		RootName:         "demo-ray",
		RootUID:          "rc-1",
		ChildRootName:    "demo-ray",
		ChildRootUID:     "rc-1",
		HeadServiceName:  "demo-ray-head-svc",
		Phase:            gang.PhaseCutting,
		CutMode:          gang.ModeFullGang,
		Gen:              2,
		Rev:              4,
		Size:             2,
		VIPCIDR:          gang.DefaultVIPCIDR,
		CutStartedAtUnix: now.Add(-10 * time.Second).Unix(),
		CutDeadlineUnix:  now.Add(5 * time.Minute).Unix(),
		Members: map[int]*gang.MemberRecord{
			0: {Index: 0, Namespace: "ml", PodUID: "h-0", PodName: "demo-ray-head-h0g2", Victim: true, State: gang.MemberCommitted, SnapshotGen: 2, SnapshotID: "snap-head"},
			1: {Index: 1, Namespace: "ml", PodUID: "w-1", PodName: "demo-ray-workers-worker-h1g2", HibernautName: migName, Victim: true, State: gang.MemberPlugged, PriorSnapshotID: "snap-old"},
		},
	}
	if _, _, err := c.mutateGangRecord(ctx, "rc-1", func(*gang.Record) (*gang.Record, bool, error) { return seed.Clone(), true, nil }); err != nil {
		t.Fatal(err)
	}
	gctx := &gangAdmissionContext{
		spec: &gang.Spec{
			ID:              "rc-1",
			WKey:            "ml/raycluster/demo-ray",
			Namespace:       "ml",
			RootKind:        workload.KindRayCluster,
			RootName:        "demo-ray",
			RootUID:         "rc-1",
			ChildRootName:   "demo-ray",
			ChildRootUID:    "rc-1",
			HeadServiceName: "demo-ray-head-svc",
			Size:            2,
			Index:           -1,
			SlotGroup:       "workers",
			SlotOffset:      1,
			SlotCount:       1,
			SlotHint:        -1,
			MemberIdentity: func(i int) (string, string) {
				if i == 0 {
					return "h", "head/0"
				}
				return migName, "workers/1"
			},
		},
	}
	pod := makeCtrlRayPod("ml", "demo-ray", "rc-1", "worker", "workers", true, true)
	tgt, err := c.gangAllocateRaySlot(ctx, gctx, pod, rayPass1State{slot: -1}, false, false)
	if err != nil {
		t.Fatalf("expected immediate slot allocation after commit adoption, got %v", err)
	}
	if tgt.HibernautName != migName || gctx.spec.Index != 1 {
		t.Fatalf("unexpected target=%+v index=%d", tgt, gctx.spec.Index)
	}
	if got := countAdoptionLogs(&logMu, &logLines, "admission", "snap-ray-1"); got != 1 {
		t.Fatalf("expected 1 admission adoption log for snap-ray-1, got %d (%v)", got, logLines)
	}
	after, _ := c.getGangRecord(ctx, "rc-1")
	if after.Members[1].State != gang.MemberCommitted || after.Members[1].SnapshotID != "snap-ray-1" {
		t.Fatalf("member 1 not persisted as committed: %+v", after.Members[1])
	}
}

func TestRayAdmissionWholeGangTemplateDeclineAndResolverError(t *testing.T) {
	ctx := context.Background()

	// Mismatched templates: clean head declined when worker has NCCL_NET=IB or privileged=true; clean worker declined when head has hostNetwork=true.
	cases := []struct {
		name       string
		mutateRC   func(rc *unstructured.Unstructured)
		admitRole  string
		wantReason string
	}{
		{
			name: "worker_nccl_net_declines_clean_head",
			mutateRC: func(rc *unstructured.Unstructured) {
				w := rc.Object["spec"].(map[string]any)["workerGroupSpecs"].([]any)[0].(map[string]any)
				c0 := w["template"].(map[string]any)["spec"].(map[string]any)["containers"].([]any)[0].(map[string]any)
				c0["env"] = []any{map[string]any{"name": "NCCL_NET", "value": "IB"}}
			},
			admitRole:  "head",
			wantReason: workload.EventReasonRDMAUnsupported,
		},
		{
			name: "worker_privileged_declines_clean_head",
			mutateRC: func(rc *unstructured.Unstructured) {
				w := rc.Object["spec"].(map[string]any)["workerGroupSpecs"].([]any)[0].(map[string]any)
				c0 := w["template"].(map[string]any)["spec"].(map[string]any)["containers"].([]any)[0].(map[string]any)
				c0["securityContext"] = map[string]any{"privileged": true}
			},
			admitRole:  "head",
			wantReason: events.ReasonPrivilegedUnsupported,
		},
		{
			name: "head_hostnetwork_declines_clean_worker",
			mutateRC: func(rc *unstructured.Unstructured) {
				h := rc.Object["spec"].(map[string]any)["headGroupSpec"].(map[string]any)
				h["template"].(map[string]any)["spec"].(map[string]any)["hostNetwork"] = true
			},
			admitRole:  "worker",
			wantReason: events.ReasonHostNamespaceUnsupported,
		},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			rc := makeCtrlRayCluster("ml", "demo-ray", "rc-1", 1, true, true)
			tc.mutateRC(rc)
			grp := workload.RayHeadGroupName
			if tc.admitRole == "worker" {
				grp = "workers"
			}
			pod := makeCtrlRayPod("ml", "demo-ray", "rc-1", tc.admitRole, grp, true, false)
			kube := k8sfake.NewSimpleClientset(makeTestNode("n1", "10.116.0.0/24"))
			dyn := fake.NewSimpleDynamicClientWithCustomListKinds(runtime.NewScheme(), newTestRayListKinds(), rc)
			c := newTestRayGangController(t, kube, dyn, true, true)
			raw, _ := json.Marshal(pod)
			resp := c.mutatePod(ctx, &admissionv1.AdmissionRequest{Operation: admissionv1.Create, Namespace: "ml", Object: runtime.RawExtension{Raw: raw}})
			if !resp.Allowed {
				t.Fatalf("expected fail-open bypass, got %+v", resp)
			}
			mut := applyGangTestJSONPatch(t, pod, resp.Patch)
			if mut.Annotations[workload.AnnotationBypassed] != "true" || mut.Annotations[gang.AnnGangID] != "" {
				t.Fatalf("expected clean sibling bypassed without gang-id, anns=%v", mut.Annotations)
			}
			evs, _ := kube.CoreV1().Events("ml").List(ctx, metav1.ListOptions{})
			sawReason := false
			for _, e := range evs.Items {
				if e.Reason == tc.wantReason {
					sawReason = true
				}
			}
			if !sawReason {
				t.Fatalf("expected event reason %s, got %+v", tc.wantReason, evs.Items)
			}
			desired := make(map[string]desiredMigration)
			if err := c.collectRayDesiredMigrations(ctx, desired, func(string, string, string, types.UID, []metav1.OwnerReference, map[string]string, map[string]string) kueueEvictionInfo {
				return kueueEvictionInfo{}
			}); err != nil {
				t.Fatalf("collectRayDesiredMigrations: %v", err)
			}
			if len(desired) != 0 {
				t.Fatalf("expected 0 desired migrations for declined RayCluster, got %v", desired)
			}
		})
	}

	// Resolver transient error returns retryable 500 even when opt-in sits only on RayCluster (not on Pod).
	dynErr := fake.NewSimpleDynamicClientWithCustomListKinds(runtime.NewScheme(), newTestRayListKinds())
	dynErr.PrependReactor("get", "rayclusters", func(k8stesting.Action) (bool, runtime.Object, error) {
		return true, nil, errors.New("apiserver temporary timeout")
	})
	cErr := newTestRayGangController(t, k8sfake.NewSimpleClientset(), dynErr, true, true)
	pod := makeCtrlRayPod("ml", "demo-ray", "rc-1", "worker", "workers", true, false)
	raw, _ := json.Marshal(pod)
	resp := cErr.mutatePod(ctx, &admissionv1.AdmissionRequest{Operation: admissionv1.Create, Namespace: "ml", Object: runtime.RawExtension{Raw: raw}})
	if resp.Allowed || resp.Result == nil || resp.Result.Code != http.StatusInternalServerError {
		t.Fatalf("expected retryable 500 on Ray resolver error, got %+v", resp)
	}
}

func TestNonRayGangDeclineDryRunAndEvents(t *testing.T) {
	ctx := context.Background()
	job, pod := makeIndexedGangJobAndPod("default", "t", "job-uid-1", 2, 0, "", "t-0", "", "", true)
	pod.Spec.Containers[0].Env = append(pod.Spec.Containers[0].Env, corev1.EnvVar{Name: "NCCL_NET", Value: "IB"})
	kube := k8sfake.NewSimpleClientset(job, makeTestNode("n1", "10.116.0.0/24"))
	dyn := fake.NewSimpleDynamicClientWithCustomListKinds(runtime.NewScheme(), newTestRayListKinds())
	c := newTestGangController(t, kube, dyn, nil, true)
	raw, _ := json.Marshal(pod)

	dryResp := c.mutatePod(ctx, &admissionv1.AdmissionRequest{Operation: admissionv1.Create, Namespace: "default", DryRun: ptr.To(true), Object: runtime.RawExtension{Raw: raw}})
	if !dryResp.Allowed || len(dryResp.Warnings) != 1 || !strings.Contains(dryResp.Warnings[0], "NCCL_NET") || strings.Contains(dryResp.Warnings[0], "MultiNode") {
		t.Fatalf("unexpected dry-run warnings: %+v", dryResp)
	}

	liveResp := c.mutatePod(ctx, &admissionv1.AdmissionRequest{Operation: admissionv1.Create, Namespace: "default", Object: runtime.RawExtension{Raw: raw}})
	if !liveResp.Allowed {
		t.Fatalf("expected fail-open bypass, got %+v", liveResp)
	}
	evs, _ := kube.CoreV1().Events("default").List(ctx, metav1.ListOptions{})
	rdmaKinds := make(map[string]int)
	multiCnt := 0
	for _, e := range evs.Items {
		if e.Reason == workload.EventReasonRDMAUnsupported {
			rdmaKinds[e.InvolvedObject.Kind]++
		}
		if e.Reason == events.ReasonMultiNodeUnsupported {
			multiCnt++
		}
	}
	if rdmaKinds["Job"] != 1 || rdmaKinds["Pod"] != 1 || len(rdmaKinds) != 2 || multiCnt != 0 {
		t.Fatalf("expected 1 Job + 1 Pod RDMAUnsupported and 0 MultiNodeUnsupported, got rdmaKinds=%v multi=%d", rdmaKinds, multiCnt)
	}
}

func TestGangCommitAdmitTransientCRErrorReturnsRetryable(t *testing.T) {
	ctx := context.Background()
	c, _, gctx, replPod, _, logMu, logLines := setupGangAdoptFixture(t, "g-err", gang.PhaseCutting, gang.MemberPlugged, true, gang.MemberReady, false, map[string]any{}, -10*time.Second, false)
	dyn := c.dynClient.(*fake.FakeDynamicClient)
	dyn.PrependReactor("get", "hibernauts", func(k8stesting.Action) (bool, runtime.Object, error) {
		return true, nil, errors.New("etcd timeout")
	})
	err := c.gangCommitAdmit(ctx, gctx, replPod, false, false)
	if err == nil || !strings.Contains(err.Error(), "etcd timeout") {
		t.Fatalf("expected retryable error wrapping etcd timeout, got %v", err)
	}
	logMu.Lock()
	joined := strings.Join(*logLines, "\n")
	logMu.Unlock()
	if strings.Contains(joined, "Gang tick") || !strings.Contains(joined, "admission") {
		t.Fatalf("expected admission source in log without hardcoded 'Gang tick', got: %s", joined)
	}
}

func TestRayGhostLimitCapWarningAndEvent(t *testing.T) {
	ctx := context.Background()
	rc := makeCtrlRayCluster("ml", "demo-cap", "rc-cap", 1, true, true)
	rc.Object["spec"].(map[string]any)["headGroupSpec"].(map[string]any)["rayStartParams"] = map[string]any{"object-store-memory": "5368709120"}
	pod := makeCtrlRayPod("ml", "demo-cap", "rc-cap", "head", workload.RayHeadGroupName, true, true)
	kube := k8sfake.NewSimpleClientset(makeTestNode("n1", "10.116.0.0/24"))
	dyn := fake.NewSimpleDynamicClientWithCustomListKinds(runtime.NewScheme(), newTestRayListKinds(), rc)
	c := newTestRayGangController(t, kube, dyn, true, true)
	raw, _ := json.Marshal(pod)

	dryResp := c.mutatePod(ctx, &admissionv1.AdmissionRequest{Operation: admissionv1.Create, Namespace: "ml", DryRun: ptr.To(true), Object: runtime.RawExtension{Raw: raw}})
	if !dryResp.Allowed || !slices.ContainsFunc(dryResp.Warnings, func(w string) bool { return strings.Contains(w, "4294967295") }) {
		t.Fatalf("expected ghost limit clamp warning on dry-run, got %+v", dryResp)
	}
	dryEvs, _ := kube.CoreV1().Events("ml").List(ctx, metav1.ListOptions{})
	if len(dryEvs.Items) != 0 {
		t.Fatalf("expected 0 events on dry-run, got %+v", dryEvs.Items)
	}

	liveResp := c.mutatePod(ctx, &admissionv1.AdmissionRequest{Operation: admissionv1.Create, Namespace: "ml", Object: runtime.RawExtension{Raw: raw}})
	if !liveResp.Allowed {
		t.Fatalf("expected allowed admission, got %+v", liveResp)
	}
	mut := applyGangTestJSONPatch(t, pod, liveResp.Patch)
	if mut.Annotations[gang.AnnGangGhostLimit] != "4294967295" {
		t.Fatalf("ghost limit=%q, want 4294967295", mut.Annotations[gang.AnnGangGhostLimit])
	}
	evs, _ := kube.CoreV1().Events("ml").List(ctx, metav1.ListOptions{})
	if !slices.ContainsFunc(evs.Items, func(e corev1.Event) bool { return e.Reason == gang.ReasonRayGhostLimitCapped }) {
		t.Fatalf("expected %s Warning event, got %+v", gang.ReasonRayGhostLimitCapped, evs.Items)
	}
}

func TestConfirmWorkloadLiveCompletedRayJob(t *testing.T) {
	ctx := context.Background()
	rc := makeCtrlRayCluster("ml", "c1", "u1", 1, true, true)
	rjRun := makeCtrlRayJob("ml", "rj-run", "rj-1", rc.Object["spec"].(map[string]any), map[string]any{"jobDeploymentStatus": "Running", "jobStatus": "RUNNING"}, false)
	rjDone := makeCtrlRayJob("ml", "rj-done", "rj-2", rc.Object["spec"].(map[string]any), map[string]any{"jobDeploymentStatus": "Complete", "jobStatus": "SUCCEEDED"}, false)
	dyn := fake.NewSimpleDynamicClientWithCustomListKinds(runtime.NewScheme(), newTestRayListKinds(), rjRun, rjDone)

	cOff := newTestRayGangController(t, k8sfake.NewSimpleClientset(), dyn, true, false)
	if cOff.confirmWorkloadLiveCompleted(ctx, desiredMigration{Namespace: "ml", WorkloadKind: workload.KindRayJob, WorkloadName: "rj-done"}) {
		t.Fatalf("expected false when multiNode.ray is disabled")
	}
	cOn := newTestRayGangController(t, k8sfake.NewSimpleClientset(), dyn, true, true)
	if cOn.confirmWorkloadLiveCompleted(ctx, desiredMigration{Namespace: "ml", WorkloadKind: workload.KindRayJob, WorkloadName: "rj-run"}) {
		t.Fatalf("expected false for running RayJob")
	}
	if cOn.confirmWorkloadLiveCompleted(ctx, desiredMigration{Namespace: "ml", WorkloadKind: workload.KindRayJob, WorkloadName: "rj-missing"}) {
		t.Fatalf("expected false for missing RayJob")
	}
	if !cOn.confirmWorkloadLiveCompleted(ctx, desiredMigration{Namespace: "ml", WorkloadKind: workload.KindRayJob, WorkloadName: "rj-done"}) {
		t.Fatalf("expected true for succeeded RayJob")
	}
}

func TestNonRaySingleNodeFallbackWithMultiNodeAnnotation(t *testing.T) {
	ctx := context.Background()
	gpuQty := resource.MustParse("1")
	gpuRes := corev1.ResourceRequirements{
		Requests: corev1.ResourceList{"nvidia.com/gpu": gpuQty},
		Limits:   corev1.ResourceList{"nvidia.com/gpu": gpuQty},
	}
	listKinds := newTestRayListKinds()
	listKinds[jobSetGVR] = "JobSetList"
	listKinds[pyTorchJobGVR] = "PyTorchJobList"

	cases := []struct {
		name       string
		wantBypass bool
		kubeObjs   func() ([]runtime.Object, *corev1.Pod)
		dynObjs    func() []runtime.Object
	}{
		{
			name: "one_pod_jobset",
			kubeObjs: func() ([]runtime.Object, *corev1.Pod) {
				mode := batchv1.IndexedCompletion
				job := &batchv1.Job{
					ObjectMeta: metav1.ObjectMeta{
						Name: "js-one-worker-0", Namespace: "default", UID: "j-js-1",
						Labels: map[string]string{
							"jobset.sigs.k8s.io/jobset-name":            "js-one",
							"jobset.sigs.k8s.io/replicatedjob-name":     "worker",
							"jobset.sigs.k8s.io/replicatedjob-replicas": "1",
							"jobset.sigs.k8s.io/job-index":              "0",
						},
						Annotations: map[string]string{gang.AnnMultiNode: "true"},
						OwnerReferences: []metav1.OwnerReference{{
							APIVersion: "jobset.x-k8s.io/v1alpha2", Kind: "JobSet", Name: "js-one", UID: "js-1",
							Controller: ptr.To(true), BlockOwnerDeletion: ptr.To(true),
						}},
					},
					Spec: batchv1.JobSpec{Parallelism: ptr.To[int32](1), Completions: ptr.To[int32](1), CompletionMode: &mode},
				}
				pod := &corev1.Pod{
					ObjectMeta: metav1.ObjectMeta{
						Name: "js-one-worker-0-0", Namespace: "default",
						Labels: map[string]string{
							labelEnabled:                                "true",
							"job-name":                                  "js-one-worker-0",
							"jobset.sigs.k8s.io/jobset-name":            "js-one",
							"jobset.sigs.k8s.io/replicatedjob-name":     "worker",
							"jobset.sigs.k8s.io/replicatedjob-replicas": "1",
							"jobset.sigs.k8s.io/job-index":              "0",
							"batch.kubernetes.io/job-completion-index":  "0",
						},
						Annotations: map[string]string{gang.AnnMultiNode: "true"},
						OwnerReferences: []metav1.OwnerReference{{
							APIVersion: "batch/v1", Kind: "Job", Name: "js-one-worker-0", UID: "j-js-1",
							Controller: ptr.To(true), BlockOwnerDeletion: ptr.To(true),
						}},
					},
					Spec: corev1.PodSpec{Containers: []corev1.Container{{Name: "main", Image: "example.invalid/t:1", Resources: gpuRes}}},
				}
				return []runtime.Object{job}, pod
			},
			dynObjs: func() []runtime.Object {
				js := &unstructured.Unstructured{Object: map[string]any{
					"apiVersion": "jobset.x-k8s.io/v1alpha2",
					"kind":       "JobSet",
					"metadata":   map[string]any{"name": "js-one", "namespace": "default", "uid": "js-1", "annotations": map[string]any{gang.AnnMultiNode: "true"}},
					"spec": map[string]any{
						"replicatedJobs": []any{map[string]any{
							"name":     "worker",
							"replicas": int64(1),
							"template": map[string]any{
								"spec": map[string]any{
									"parallelism":    int64(1),
									"completions":    int64(1),
									"completionMode": "Indexed",
									"template": map[string]any{
										"metadata": map[string]any{"annotations": map[string]any{gang.AnnMultiNode: "true"}},
										"spec": map[string]any{"containers": []any{map[string]any{
											"name":  "main",
											"image": "example.invalid/t:1",
											"resources": map[string]any{
												"requests": map[string]any{"nvidia.com/gpu": "1"},
												"limits":   map[string]any{"nvidia.com/gpu": "1"},
											},
										}}},
									},
								},
							},
						}},
					},
				}}
				return []runtime.Object{js}
			},
		},
		{
			name: "one_replica_pytorchjob",
			kubeObjs: func() ([]runtime.Object, *corev1.Pod) {
				pod := &corev1.Pod{
					ObjectMeta: metav1.ObjectMeta{
						Name: "pt-one-master-0", Namespace: "default",
						Labels: map[string]string{
							labelEnabled:                          "true",
							"training.kubeflow.org/job-name":      "pt-one",
							"training.kubeflow.org/replica-type":  "master",
							"training.kubeflow.org/replica-index": "0",
						},
						Annotations: map[string]string{gang.AnnMultiNode: "true"},
						OwnerReferences: []metav1.OwnerReference{{
							APIVersion: "kubeflow.org/v1", Kind: "PyTorchJob", Name: "pt-one", UID: "pt-1",
							Controller: ptr.To(true), BlockOwnerDeletion: ptr.To(true),
						}},
					},
					Spec: corev1.PodSpec{Containers: []corev1.Container{{Name: "pytorch", Image: "example.invalid/t:1", Resources: gpuRes}}},
				}
				return nil, pod
			},
			dynObjs: func() []runtime.Object {
				pt := &unstructured.Unstructured{Object: map[string]any{
					"apiVersion": "kubeflow.org/v1",
					"kind":       "PyTorchJob",
					"metadata":   map[string]any{"name": "pt-one", "namespace": "default", "uid": "pt-1", "annotations": map[string]any{gang.AnnMultiNode: "true"}},
					"spec": map[string]any{
						"pytorchReplicaSpecs": map[string]any{
							"Master": map[string]any{
								"replicas": int64(1),
								"template": map[string]any{
									"metadata": map[string]any{"annotations": map[string]any{gang.AnnMultiNode: "true"}},
									"spec": map[string]any{"containers": []any{map[string]any{
										"name":  "pytorch",
										"image": "example.invalid/t:1",
										"resources": map[string]any{
											"requests": map[string]any{"nvidia.com/gpu": "1"},
											"limits":   map[string]any{"nvidia.com/gpu": "1"},
										},
									}}},
								},
							},
						},
					},
				}}
				return []runtime.Object{pt}
			},
		},
		{
			name: "plain_job",
			kubeObjs: func() ([]runtime.Object, *corev1.Pod) {
				job := &batchv1.Job{
					ObjectMeta: metav1.ObjectMeta{
						Name: "plain-j", Namespace: "default", UID: "pj-1",
						Annotations: map[string]string{gang.AnnMultiNode: "true"},
					},
					Spec: batchv1.JobSpec{Parallelism: ptr.To[int32](1), Completions: ptr.To[int32](1)},
				}
				pod := &corev1.Pod{
					ObjectMeta: metav1.ObjectMeta{
						Name:        "plain-j-abc",
						Namespace:   "default",
						Labels:      map[string]string{labelEnabled: "true", "job-name": "plain-j"},
						Annotations: map[string]string{gang.AnnMultiNode: "true"},
						OwnerReferences: []metav1.OwnerReference{{
							APIVersion: "batch/v1", Kind: "Job", Name: "plain-j", UID: "pj-1",
							Controller: ptr.To(true), BlockOwnerDeletion: ptr.To(true),
						}},
					},
					Spec: corev1.PodSpec{Containers: []corev1.Container{{Name: "main", Image: "example.invalid/t:1", Resources: gpuRes}}},
				}
				return []runtime.Object{job}, pod
			},
			dynObjs: func() []runtime.Object { return nil },
		},
		{
			name:       "independent_tasks_job",
			wantBypass: true,
			kubeObjs: func() ([]runtime.Object, *corev1.Pod) {
				job, pod := makeIndexedGangJobAndPod("default", "indep-j", "ij-1", 2, 0, "", "indep-j-0", "", "", true)
				job.Annotations[gang.AnnIndependentTasks] = "true"
				pod.Annotations[gang.AnnIndependentTasks] = "true"
				return []runtime.Object{job}, pod
			},
			dynObjs: func() []runtime.Object { return nil },
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			kObjs, pod := tc.kubeObjs()
			kObjs = append(kObjs, makeTestNode("n1", "10.116.0.0/24"))
			kube := k8sfake.NewSimpleClientset(kObjs...)
			dyn := fake.NewSimpleDynamicClientWithCustomListKinds(runtime.NewScheme(), listKinds, tc.dynObjs()...)
			c := newTestGangController(t, kube, dyn, nil, true)
			raw, _ := json.Marshal(pod)
			resp := c.mutatePod(ctx, &admissionv1.AdmissionRequest{Operation: admissionv1.Create, Namespace: "default", Object: runtime.RawExtension{Raw: raw}})
			if !resp.Allowed {
				t.Fatalf("expected allowed single-node injection, got %+v", resp)
			}
			mut := applyGangTestJSONPatch(t, pod, resp.Patch)
			if tc.wantBypass {
				if mut.Annotations[workload.AnnotationBypassed] != "true" || mut.Annotations["hibernaut.gke.io/injected"] != "" {
					t.Fatalf("expected GangConfigConflict bypass (not injection), anns=%v warnings=%v", mut.Annotations, resp.Warnings)
				}
				if !hasEventReasonInNS(t, kube, "default", gang.ReasonConfigConflict) {
					t.Fatal("expected GangConfigConflict warning event")
				}
			} else if mut.Annotations["hibernaut.gke.io/injected"] != "true" || mut.Annotations[workload.AnnotationBypassed] == "true" {
				t.Fatalf("expected single-node injection (not bypass), anns=%v warnings=%v", mut.Annotations, resp.Warnings)
			}
			if mut.Annotations[gang.AnnGangID] != "" {
				t.Fatalf("expected no gang-id on single-node fallback, anns=%v", mut.Annotations)
			}
		})
	}
}

func TestRayWholeGangCPUWorkerDecline(t *testing.T) {
	ctx := context.Background()
	rc := makeCtrlRayCluster("ml", "demo-cpuw", "rc-cpuw", 1, true, true)
	// Strip GPU from worker group so head is GPU and workers are 0-GPU with no CPU checkpointing configured.
	w := rc.Object["spec"].(map[string]any)["workerGroupSpecs"].([]any)[0].(map[string]any)
	w["template"].(map[string]any)["spec"].(map[string]any)["containers"].([]any)[0].(map[string]any)["resources"] = map[string]any{}

	kube := k8sfake.NewSimpleClientset(makeTestNode("n1", "10.116.0.0/24"))
	dyn := fake.NewSimpleDynamicClientWithCustomListKinds(runtime.NewScheme(), newTestRayListKinds(), rc)
	c := newTestRayGangController(t, kube, dyn, true, true)

	for _, tc := range []struct {
		role string
		grp  string
		gpu  bool
	}{
		{role: "head", grp: workload.RayHeadGroupName, gpu: true},
		{role: "worker", grp: "workers", gpu: false},
	} {
		t.Run(tc.role, func(t *testing.T) {
			pod := makeCtrlRayPod("ml", "demo-cpuw", "rc-cpuw", tc.role, tc.grp, tc.gpu, false)
			raw, _ := json.Marshal(pod)
			resp := c.mutatePod(ctx, &admissionv1.AdmissionRequest{Operation: admissionv1.Create, Namespace: "ml", Object: runtime.RawExtension{Raw: raw}})
			if !resp.Allowed {
				t.Fatalf("expected fail-open bypass, got %+v", resp)
			}
			mut := applyGangTestJSONPatch(t, pod, resp.Patch)
			if mut.Annotations[workload.AnnotationBypassed] != "true" || mut.Annotations[gang.AnnGangID] != "" {
				t.Fatalf("expected %s bypassed without gang-id, anns=%v", tc.role, mut.Annotations)
			}
			if !slices.ContainsFunc(resp.Warnings, func(w string) bool {
				return strings.Contains(w, "declining entire Ray gang") && strings.Contains(w, `"workers"`)
			}) {
				t.Fatalf("expected whole-gang CPU worker decline warning for %s, got %v", tc.role, resp.Warnings)
			}
		})
	}
}

func TestGangAllocateRaySlotStopsAtFirstCommittedProbe(t *testing.T) {
	ctx := context.Background()
	mig1 := workload.BuildMultiNodeRayPodTarget("ml", workload.KindRayCluster, "demo-ray", "workers", 1, "").HibernautName
	mig2 := workload.BuildMultiNodeRayPodTarget("ml", workload.KindRayCluster, "demo-ray", "workers", 2, "").HibernautName
	now := time.Now().UTC()
	makeSM := func(name, snap string) *unstructured.Unstructured {
		return &unstructured.Unstructured{Object: map[string]any{
			"apiVersion": "hibernaut.gke.io/v1alpha1",
			"kind":       "Hibernaut",
			"metadata":   map[string]any{"name": name, "namespace": "ml"},
			"status":     map[string]any{"phase": "Suspended", "lastSnapshotID": snap, "lastSnapshotCreatedAt": now.Format(time.RFC3339)},
		}}
	}
	rc := makeCtrlRayCluster("ml", "demo-ray", "rc-1", 2, true, true)
	dyn := fake.NewSimpleDynamicClientWithCustomListKinds(runtime.NewScheme(), newTestRayListKinds(), rc, makeSM(mig1, "snap-1"), makeSM(mig2, "snap-2"))
	var gets atomic.Int32
	dyn.PrependReactor("get", "hibernauts", func(k8stesting.Action) (bool, runtime.Object, error) {
		gets.Add(1)
		return false, nil, nil
	})
	c := newTestRayGangController(t, k8sfake.NewSimpleClientset(), dyn, true, true)
	seed := &gang.Record{
		ID: "rc-1", WKey: "ml/raycluster/demo-ray", Namespace: "ml", RootKind: workload.KindRayCluster, RootName: "demo-ray",
		RootUID: "rc-1", ChildRootName: "demo-ray", ChildRootUID: "rc-1", HeadServiceName: "demo-ray-head-svc",
		Phase: gang.PhaseCutting, CutMode: gang.ModeFullGang, Gen: 2, Rev: 4, Size: 3, VIPCIDR: gang.DefaultVIPCIDR,
		CutStartedAtUnix: now.Add(-10 * time.Second).Unix(), CutDeadlineUnix: now.Add(5 * time.Minute).Unix(),
		Members: map[int]*gang.MemberRecord{
			0: {Index: 0, Namespace: "ml", PodUID: "h-0", PodName: "demo-ray-head-h0g2", Victim: true, State: gang.MemberCommitted, SnapshotGen: 2, SnapshotID: "snap-h"},
			1: {Index: 1, Namespace: "ml", PodUID: "w-1", PodName: "demo-ray-workers-worker-h1g2", HibernautName: mig1, Victim: true, State: gang.MemberPlugged},
			2: {Index: 2, Namespace: "ml", PodUID: "w-2", PodName: "demo-ray-workers-worker-h2g2", HibernautName: mig2, Victim: true, State: gang.MemberPlugged},
		},
	}
	_, _, _ = c.mutateGangRecord(ctx, "rc-1", func(*gang.Record) (*gang.Record, bool, error) { return seed, true, nil })
	gctx := &gangAdmissionContext{spec: &gang.Spec{
		ID: "rc-1", WKey: "ml/raycluster/demo-ray", Namespace: "ml", RootKind: workload.KindRayCluster, RootName: "demo-ray",
		RootUID: "rc-1", ChildRootName: "demo-ray", ChildRootUID: "rc-1", HeadServiceName: "demo-ray-head-svc",
		Size: 3, Index: -1, SlotGroup: "workers", SlotOffset: 1, SlotCount: 2, SlotHint: -1,
		MemberIdentity: func(i int) (string, string) { return fmt.Sprintf("m-%d", i), fmt.Sprintf("w/%d", i) },
	}}
	pod := makeCtrlRayPod("ml", "demo-ray", "rc-1", "worker", "workers", true, true)
	if _, err := c.gangAllocateRaySlot(ctx, gctx, pod, rayPass1State{slot: -1}, false, false); err != nil {
		t.Fatalf("gangAllocateRaySlot: %v", err)
	}
	if gets.Load() != 1 {
		t.Fatalf("expected 1 Hibernaut GET (break at first commit), got %d", gets.Load())
	}
}

func TestRayStickyBypassAndLiveMemberCPUDecision(t *testing.T) {
	ctx := context.Background()

	// Scenario A: bypassed live Pod on same RayCluster UID blocks starting a new gang (live and dry-run),
	// while a bypassed Pod from a different RayCluster UID or no bypassed Pods admits normally.
	t.Run("scenario_a_bypassed_pod_blocks_new_gang", func(t *testing.T) {
		for _, tc := range []struct {
			name        string
			bypassedUID string
			addBypassed bool
			dryRun      bool
			wantBypass  bool
		}{
			{name: "same_uid_live", bypassedUID: "rc-sticky", addBypassed: true, dryRun: false, wantBypass: true},
			{name: "same_uid_dryrun", bypassedUID: "rc-sticky", addBypassed: true, dryRun: true, wantBypass: true},
			{name: "different_uid_allows", bypassedUID: "rc-old", addBypassed: true, dryRun: false, wantBypass: false},
			{name: "no_bypassed_allows", addBypassed: false, dryRun: false, wantBypass: false},
		} {
			t.Run(tc.name, func(t *testing.T) {
				rc := makeCtrlRayCluster("ml", "demo-sticky", "rc-sticky", 1, true, true)
				var kObjs []runtime.Object
				kObjs = append(kObjs, makeTestNode("n1", "10.116.0.0/24"))
				if tc.addBypassed {
					bp := makeCtrlRayPod("ml", "demo-sticky", tc.bypassedUID, "head", workload.RayHeadGroupName, true, false)
					bp.Name = "demo-sticky-head-old"
					bp.UID = "bp-uid-1"
					bp.Annotations[workload.AnnotationBypassed] = "true"
					bp.Status.Phase = corev1.PodRunning
					kObjs = append(kObjs, bp)
				}
				kube := k8sfake.NewSimpleClientset(kObjs...)
				dyn := fake.NewSimpleDynamicClientWithCustomListKinds(runtime.NewScheme(), newTestRayListKinds(), rc)
				c := newTestRayGangController(t, kube, dyn, true, true)

				worker := makeCtrlRayPod("ml", "demo-sticky", "rc-sticky", "worker", "workers", true, false)
				raw, _ := json.Marshal(worker)
				req := &admissionv1.AdmissionRequest{Operation: admissionv1.Create, Namespace: "ml", Object: runtime.RawExtension{Raw: raw}}
				if tc.dryRun {
					req.DryRun = ptr.To(true)
				}
				resp := c.mutatePod(ctx, req)
				if !resp.Allowed {
					t.Fatalf("expected allowed response, got %+v", resp)
				}
				rec, _ := c.getGangRecord(ctx, "rc-sticky")
				if tc.wantBypass {
					if rec != nil {
						t.Fatalf("expected no gang record created, got %+v", rec)
					}
					if !slices.ContainsFunc(resp.Warnings, func(w string) bool {
						return strings.Contains(w, "recreate the RayCluster to enable Hibernaut protection")
					}) {
						t.Fatalf("expected recreate warning, got %v", resp.Warnings)
					}
					if !tc.dryRun {
						mut := applyGangTestJSONPatch(t, worker, resp.Patch)
						if mut.Annotations[workload.AnnotationBypassed] != "true" || mut.Annotations[gang.AnnGangID] != "" {
							t.Fatalf("expected bypassed without gang-id, anns=%v", mut.Annotations)
						}
					}
				} else {
					if rec == nil {
						t.Fatalf("expected gang record created")
					}
					mut := applyGangTestJSONPatch(t, worker, resp.Patch)
					if mut.Annotations[gang.AnnGangID] != "rc-sticky" || mut.Annotations[workload.AnnotationBypassed] == "true" {
						t.Fatalf("expected gang admission, anns=%v", mut.Annotations)
					}
				}
			})
		}
	})

	// Scenario B: dynamic CPU refusal keeps replacement as a member when existing Running gang has a bound live member.
	t.Run("scenario_b_dynamic_cpu_refusal_sticky_with_live_member", func(t *testing.T) {
		headSpec := corev1.PodSpec{
			NodeSelector: map[string]string{"hibernaut-enabled": "true"},
			Containers:   []corev1.Container{{Name: "ray-head", Image: "example.invalid/ray:1"}},
		}
		gctx := &gangAdmissionContext{spec: &gang.Spec{
			ID: "rc-dyn", Namespace: "ml", RootKind: workload.KindRayCluster, RootName: "demo-dyn",
			RootUID: "rc-dyn", ChildRootName: "demo-dyn", ChildRootUID: "rc-dyn",
			RayGroups: []gang.RayGroupSlot{{Name: workload.RayHeadGroupName, IsHead: true, Replicas: 1, TemplatePodSpec: headSpec}},
		}}
		seed := &gang.Record{
			ID: "rc-dyn", Namespace: "ml", RootKind: workload.KindRayCluster, RootName: "demo-dyn",
			Phase: gang.PhaseRunning, Gen: 1, Size: 2,
			Members: map[int]*gang.MemberRecord{
				0: {Index: 0, Namespace: "ml", PodUID: "head-live-1", PodName: "demo-dyn-head-h0g1", State: gang.MemberReady},
			},
		}

		for _, tc := range []struct {
			name       string
			podPhase   corev1.PodPhase
			podUID     string
			includePod bool
			wantBypass bool
		}{
			{name: "live_running_member_stays", podPhase: corev1.PodRunning, podUID: "head-live-1", includePod: true, wantBypass: false},
			{name: "failed_member_declines", podPhase: corev1.PodFailed, podUID: "head-live-1", includePod: true, wantBypass: true},
			{name: "uid_mismatch_declines", podPhase: corev1.PodRunning, podUID: "head-other", includePod: true, wantBypass: true},
			{name: "missing_member_declines", includePod: false, wantBypass: true},
		} {
			t.Run(tc.name, func(t *testing.T) {
				var kObjs []runtime.Object
				if tc.includePod {
					p := makeCtrlRayPod("ml", "demo-dyn", "rc-dyn", "head", workload.RayHeadGroupName, false, true)
					p.Name = "demo-dyn-head-h0g1"
					p.UID = "head-live-1"
					if tc.podUID != "" {
						p.UID = p.UID[:0]
						p.ObjectMeta.UID = makeCtrlRayPod("ml", "demo-dyn", tc.podUID, "head", workload.RayHeadGroupName, false, true).OwnerReferences[0].UID
					}
					p.Status.Phase = tc.podPhase
					kObjs = append(kObjs, p)
				}
				c := newTestRayGangController(t, k8sfake.NewSimpleClientset(kObjs...), fake.NewSimpleDynamicClientWithCustomListKinds(runtime.NewScheme(), newTestRayListKinds()), true, true)
				c.cpuAgentNodeSelector = map[string]string{"hibernaut-enabled": "true"}
				_, _, _ = c.mutateGangRecord(ctx, "rc-dyn", func(*gang.Record) (*gang.Record, bool, error) { return seed.Clone(), true, nil })
				bypass, reason, err := c.gangValidateRayWholeGangCPUHead(ctx, gctx)
				if err != nil {
					t.Fatalf("unexpected err: %v", err)
				}
				if bypass != tc.wantBypass {
					t.Fatalf("bypass=%v (reason=%q), want %v", bypass, reason, tc.wantBypass)
				}
			})
		}
	})
}

func TestRootOptedInMultiPodDeclineEmitsEventAndCounter(t *testing.T) {
	ctx := context.Background()
	job, pod := makeIndexedGangJobAndPod("default", "root-opt-bad", "job-ro-1", 2, 0, "", "root-opt-bad-0", "", "", true)
	job.Spec.Completions = ptr.To[int32](4) // completions != parallelism -> ReasonOptInDeclined
	job.Annotations[gang.AnnMultiNode] = "true"
	delete(pod.Annotations, gang.AnnMultiNode)

	kube := k8sfake.NewSimpleClientset(job, makeTestNode("n1", "10.116.0.0/24"))
	dyn := fake.NewSimpleDynamicClientWithCustomListKinds(runtime.NewScheme(), newTestRayListKinds())
	c := newTestGangController(t, kube, dyn, nil, true)

	beforeDecline := webhookBypassedCount(gang.ReasonOptInDeclined)
	beforeMulti := webhookBypassedCount(events.ReasonMultiNodeUnsupported)
	raw, _ := json.Marshal(pod)
	resp := c.mutatePod(ctx, &admissionv1.AdmissionRequest{Operation: admissionv1.Create, Namespace: "default", Object: runtime.RawExtension{Raw: raw}})
	if !resp.Allowed {
		t.Fatalf("expected fail-open bypass, got %+v", resp)
	}
	mut := applyGangTestJSONPatch(t, pod, resp.Patch)
	if mut.Annotations[workload.AnnotationBypassed] != "true" || mut.Annotations[gang.AnnGangID] != "" {
		t.Fatalf("expected bypassed without gang-id, anns=%v", mut.Annotations)
	}
	if got := webhookBypassedCount(gang.ReasonOptInDeclined); got != beforeDecline+1 {
		t.Fatalf("bypass counter %s=%d, want %d", gang.ReasonOptInDeclined, got, beforeDecline+1)
	}
	if got := webhookBypassedCount(events.ReasonMultiNodeUnsupported); got != beforeMulti {
		t.Fatalf("unexpected MultiNodeUnsupported counter increment: got %d, want %d", got, beforeMulti)
	}
	evs, _ := kube.CoreV1().Events("default").List(ctx, metav1.ListOptions{})
	declineKinds := make(map[string]int)
	multiCnt := 0
	for _, e := range evs.Items {
		if e.Reason == gang.ReasonOptInDeclined {
			declineKinds[e.InvolvedObject.Kind]++
		}
		if e.Reason == events.ReasonMultiNodeUnsupported {
			multiCnt++
		}
	}
	if declineKinds["Job"] != 1 || declineKinds["Pod"] != 1 || len(declineKinds) != 2 || multiCnt != 0 {
		t.Fatalf("expected 1 Job + 1 Pod %s and 0 MultiNodeUnsupported, got declineKinds=%v multi=%d", gang.ReasonOptInDeclined, declineKinds, multiCnt)
	}
}
