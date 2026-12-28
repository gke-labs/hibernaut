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
	"net/netip"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/client-go/dynamic/fake"
	"k8s.io/client-go/kubernetes"
	k8sfake "k8s.io/client-go/kubernetes/fake"
	corelisters "k8s.io/client-go/listers/core/v1"
	"k8s.io/client-go/rest"
	k8stesting "k8s.io/client-go/testing"
	"k8s.io/client-go/tools/cache"

	"github.com/gke-labs/hibernaut/pkg/gang"
	"github.com/gke-labs/hibernaut/pkg/workload"
)

func TestGangShardBatchCompactionRollbackPreservesSiblingsAndSyncsRevs(t *testing.T) {
	now := time.Unix(1700000000, 0)
	mkRec := func(id, detail string) *gang.Record {
		spec := &gang.Spec{ID: types.UID(id), Namespace: "default", RootKind: workload.KindJob, RootName: id, Size: 2}
		r := gang.NewRecord(spec, gang.DefaultVIPCIDR, gang.ModeFullGang, gang.DefaultHoldTimeout, "fp", false, now)
		r.Phase = gang.PhaseRunning
		r.Members[0].State = gang.MemberReady
		r.Members[0].Detail = detail
		return r
	}
	recA := mkRec("gang-a", "")
	recB := mkRec("gang-b", strings.Repeat("d", 100))
	rawA, err := marshalGangRecord(recA, "gang-a")
	if err != nil {
		t.Fatal(err)
	}
	rawB, err := marshalGangRecord(recB, "gang-b")
	if err != nil {
		t.Fatal(err)
	}
	base := map[string]string{
		"gang-a": string(rawA),
		"gang-b": string(rawB),
	}
	padLen := gang.ShardHardGrowthLimitBytes - configMapDataBytes(base, nil) - len("pad") - 10
	base["pad"] = strings.Repeat("x", padLen)

	var sawB *gang.Record
	batch := []*gangMutateReq{
		{
			ctx: context.Background(),
			key: "gang-a",
			fn: func(cur *gang.Record) (*gang.Record, bool, error) {
				// Grow by 500 bytes (more than stripping B's 100-byte detail can reclaim).
				cur.LastReason = strings.Repeat("g", 500)
				cur.Rev++
				return cur, true, nil
			},
		},
		{
			ctx: context.Background(),
			key: "gang-b",
			fn: func(cur *gang.Record) (*gang.Record, bool, error) {
				sawB = cur.Clone()
				if cur == nil {
					return nil, false, errors.New("sibling B appeared as nil")
				}
				cur.Members[0].Detail = ""
				cur.Rev++
				return cur, true, nil
			},
		},
		{
			ctx: context.Background(),
			key: "pad",
			fn: func(cur *gang.Record) (*gang.Record, bool, error) {
				return cur, false, nil
			},
		},
	}

	_, outcomes, _, anyPersist, _ := applyGangShardBatch("hibernaut-gang-state-1", true, base, nil, batch, true)
	var capErr *gangStateCapacityError
	if !errors.As(outcomes[0].err, &capErr) {
		t.Fatalf("expected gang-a capacity error, got %v", outcomes[0].err)
	}
	if outcomes[1].err != nil || !outcomes[1].changed || !anyPersist || sawB == nil || sawB.Members[0].Detail != strings.Repeat("d", 100) {
		t.Fatalf("expected sibling B loaded intact and updated cleanly, got outcome=%+v sawB=%+v persist=%v", outcomes[1], sawB, anyPersist)
	}
	if outcomes[2].err == nil {
		t.Fatal("expected corrupt sibling decode error preserved")
	}

	// Direct non-Advance mutation in a non-strict multi-request batch syncs DirectiveRev on outcome.
	smallBase := map[string]string{"gang-a": string(rawA), "gang-b": string(rawB)}
	directBatch := []*gangMutateReq{
		{
			ctx: context.Background(),
			key: "gang-a",
			fn: func(cur *gang.Record) (*gang.Record, bool, error) {
				cur.LastReason = "updated-directly"
				cur.Rev = 42
				return cur, true, nil
			},
		},
		{
			ctx: context.Background(),
			key: "gang-b",
			fn:  func(cur *gang.Record) (*gang.Record, bool, error) { return cur, false, nil },
		},
	}
	_, dOut, _, _, retry := applyGangShardBatch("hibernaut-gang-state-1", true, smallBase, nil, directBatch, false)
	if retry || dOut[0].err != nil || dOut[0].rec.Members[0].DirectiveRev != 42 {
		t.Fatalf("expected synced DirectiveRev=42 on direct mutation outcome, got retry=%v out=%+v", retry, dOut[0])
	}
}

func TestGangShard0RecreationRefreshesClusterIDAndClearsOverlay(t *testing.T) {
	ctx := context.Background()
	shard0Name := gang.StateShardPrefix + "0"
	cm1 := &corev1.ConfigMap{
		ObjectMeta: metav1.ObjectMeta{
			Name: shard0Name, Namespace: "hibernaut-system",
			UID: "uid-old", ResourceVersion: "10", Labels: gangStateShardLabels(),
		},
		Data: map[string]string{"ghost": "{}"},
	}
	kube := k8sfake.NewSimpleClientset(cm1)
	c := newTestGangController(t, kube, fake.NewSimpleDynamicClient(runtime.NewScheme()), nil, true)
	c.gang.clusterID = ""

	if got, err := c.effectiveGangClusterID(ctx); err != nil || got != "uid-old" {
		t.Fatalf("initial clusterID = %q err=%v, want uid-old", got, err)
	}
	c.gang.recordLastShardCM(0, cm1)

	// Delete event matching uid-old clears overlay and cached clusterID.
	if err := kube.CoreV1().ConfigMaps("hibernaut-system").Delete(ctx, shard0Name, metav1.DeleteOptions{}); err != nil {
		t.Fatal(err)
	}
	c.gang.handleShardInformerDelete(cm1)
	if c.gang.lastShardCM[0] != nil || c.gang.clusterID != "" {
		t.Fatalf("expected overlay and clusterID cleared, got last=%v cid=%q", c.gang.lastShardCM[0], c.gang.clusterID)
	}

	// Recreate shard-0 with uid-new; effectiveGangClusterID refreshes.
	cm2 := &corev1.ConfigMap{
		ObjectMeta: metav1.ObjectMeta{
			Name: shard0Name, Namespace: "hibernaut-system",
			UID: "uid-new", ResourceVersion: "20", Labels: gangStateShardLabels(),
		},
	}
	if _, err := kube.CoreV1().ConfigMaps("hibernaut-system").Create(ctx, cm2, metav1.CreateOptions{}); err != nil {
		t.Fatal(err)
	}
	if got, err := c.effectiveGangClusterID(ctx); err != nil || got != "uid-new" {
		t.Fatalf("refreshed clusterID = %q err=%v, want uid-new", got, err)
	}
	c.gang.recordLastShardCM(0, cm2)

	// Stale delete event for uid-old is ignored after recreation.
	c.gang.handleShardInformerDelete(cache.DeletedFinalStateUnknown{Key: "hibernaut-system/" + shard0Name, Obj: cm1})
	if c.gang.lastShardCM[0] == nil || c.gang.lastShardCM[0].UID != "uid-new" || c.gang.clusterID != "uid-new" {
		t.Fatalf("stale delete event clobbered recreated shard-0: last=%v cid=%q", c.gang.lastShardCM[0], c.gang.clusterID)
	}

	// pickNewerShardCM prefers higher-RV recreated last over stale cached UID.
	if chosen := pickNewerShardCM(cm1, cm2); chosen == nil || chosen.UID != "uid-new" {
		t.Fatalf("expected pickNewerShardCM to prefer uid-new (RV 20), got %v", chosen)
	}

	// newGangBatchAttemptContext bounds a background caller without canceling parent.
	opCtx, cancel := newGangBatchAttemptContext([]*gangMutateReq{{ctx: context.Background()}}, 20*time.Millisecond)
	defer cancel()
	select {
	case <-opCtx.Done():
		if !errors.Is(opCtx.Err(), context.DeadlineExceeded) {
			t.Fatalf("expected DeadlineExceeded, got %v", opCtx.Err())
		}
	case <-time.After(time.Second):
		t.Fatal("expected bounded batch attempt context to expire")
	}
}

func TestGangDroppedRunningRollbackRepairedAndSkipsDeletedVictim(t *testing.T) {
	ctx := context.Background()
	now := time.Unix(1700000000, 0)
	id := types.UID("job-run-repair")
	job, _ := makeIndexedGangJobAndPod("default", "rr", id, 3, 0, "", "", "", "", false)
	spec := &gang.Spec{ID: id, RootUID: id, Namespace: "default", RootKind: workload.KindJob, RootName: "rr", Size: 3, SurvivorHold: true}

	rec := gang.NewRecord(spec, gang.DefaultVIPCIDR, gang.ModeAuto, gang.DefaultHoldTimeout, "fp", false, now)
	rec.Gen = 2
	rec.Rev = 7
	rec.Phase = gang.PhaseRunning
	rec.LastReason = "rolled back"
	for i := 0; i < 3; i++ {
		rec.Members[i].PodName = "rr-" + string(rune('0'+i))
		rec.Members[i].PodUID = "u-" + string(rune('0'+i))
		rec.Members[i].PodIP = "10.0.0." + string(rune('1'+i))
		rec.Members[i].State = gang.MemberReady
	}
	gang.SyncDirectiveRevs(rec)
	if needsDirectiveRepair(rec) {
		t.Fatal("needsDirectiveRepair must stay false for PhaseRunning")
	}

	// rr-0 has stale gate=hold rev=6; rr-1 is current rev=7; rr-2 is absent from cache.
	staleDir, _ := json.Marshal(gang.Directive{Gen: 2, Rev: 6, Phase: gang.PhaseQuiescing, Gate: gang.GateHold})
	curDir1, _ := gang.DirectiveFor(rec, 1)
	curDir1Raw, _ := json.Marshal(curDir1)
	p0 := &corev1.Pod{
		ObjectMeta: metav1.ObjectMeta{
			Name: "rr-0", Namespace: "default", UID: "u-0",
			Annotations: map[string]string{gang.AnnGangDirective: string(staleDir)},
		},
		Status: corev1.PodStatus{Phase: corev1.PodRunning},
	}
	p1 := &corev1.Pod{
		ObjectMeta: metav1.ObjectMeta{
			Name: "rr-1", Namespace: "default", UID: "u-1",
			Annotations: map[string]string{gang.AnnGangDirective: string(curDir1Raw)},
		},
		Status: corev1.PodStatus{Phase: corev1.PodRunning},
	}
	kube := k8sfake.NewSimpleClientset(job, p0, p1)
	var failOnce atomic.Bool
	failOnce.Store(true)
	kube.PrependReactor("update", "pods", func(action k8stesting.Action) (bool, runtime.Object, error) {
		if failOnce.CompareAndSwap(true, false) {
			return true, nil, apierrors.NewServiceUnavailable("transient 503")
		}
		return false, nil, nil
	})
	c := newTestGangController(t, kube, fake.NewSimpleDynamicClient(runtime.NewScheme()), nil, true)
	c.nowFn = func() time.Time { return now }
	podIdx := cache.NewIndexer(cache.MetaNamespaceKeyFunc, cache.Indexers{cache.NamespaceIndex: cache.MetaNamespaceIndexFunc})
	_ = podIdx.Add(p0.DeepCopy())
	_ = podIdx.Add(p1.DeepCopy())
	c.podLister = corelisters.NewPodLister(podIdx)
	c.podInformerSynced = func() bool { return true }
	c.informersSynced.Store(true)

	if _, _, err := c.mutateGangRecord(ctx, id, func(_ *gang.Record) (*gang.Record, bool, error) {
		return rec.Clone(), true, nil
	}); err != nil {
		t.Fatal(err)
	}
	kube.ClearActions()
	c.runGangTickOnce(ctx)
	c.waitGangFanOut(ctx)

	for _, act := range kube.Actions() {
		if act.GetResource().Resource == "pods" && act.GetVerb() == "get" {
			name := act.(k8stesting.GetAction).GetName()
			if name != "rr-0" {
				t.Fatalf("unexpected live Pod GET for non-stale/absent pod %q", name)
			}
		}
	}
	got0, err := kube.CoreV1().Pods("default").Get(ctx, "rr-0", metav1.GetOptions{})
	if err != nil {
		t.Fatal(err)
	}
	var gotDir gang.Directive
	if err := json.Unmarshal([]byte(got0.Annotations[gang.AnnGangDirective]), &gotDir); err != nil {
		t.Fatal(err)
	}
	if gotDir.Phase != gang.PhaseRunning || gotDir.Gate != gang.GateOpen || gotDir.Rev < 7 {
		t.Fatalf("expected rr-0 repaired to Running/open rev>=7 after 503 retry, got %+v", gotDir)
	}

	// Deleted MemberCommitted source victim in HoldM1 (absent from synced cache) causes 0 live 404 GETs.
	holdRec := rec.Clone()
	holdRec.Phase = gang.PhaseHoldM1
	holdRec.Rev = 8
	holdRec.Members[2].Victim = true
	holdRec.Members[2].State = gang.MemberCommitted
	_ = podIdx.Update(got0.DeepCopy())
	kube.ClearActions()
	c.fanOutGangDirectives(ctx, holdRec)
	for _, act := range kube.Actions() {
		if act.GetResource().Resource == "pods" && act.GetVerb() == "get" {
			if act.(k8stesting.GetAction).GetName() == "rr-2" {
				t.Fatal("expected 0 live GETs for deleted MemberCommitted source victim rr-2")
			}
		}
	}
}

func TestGangMetadataBudgetProjectionAndFanOutOverride(t *testing.T) {
	ctx := context.Background()
	now := time.Unix(1700000000, 0)
	cidr := netip.MustParsePrefix(gang.DefaultVIPCIDR)

	// Raw annotations fit under 240 KiB, but projected AnnGangRayOrig pushes it over.
	raySpec := &gang.Spec{
		ID: "ray-1", Namespace: "ml", RootKind: workload.KindRayJob, RootName: "rj",
		Size: 2, Index: 0, SlotGroup: "head", HeadServiceName: "rj-head-new",
		Hostnames: func(i int) []string { return []string{"rj-pod-" + string(rune('0'+i))} },
	}
	rayPod := &corev1.Pod{
		ObjectMeta: metav1.ObjectMeta{
			Name: "rj-0", Namespace: "ml",
			Annotations: map[string]string{"user/pad": strings.Repeat("a", gang.MaxPodMetadataBytes-10*1024)},
		},
		Spec: corev1.PodSpec{
			Containers: []corev1.Container{{
				Name:    "ray-head",
				Command: []string{"/bin/bash", "-lc"},
				Args:    []string{"ray start --head #" + strings.Repeat("x", 12*1024)},
			}},
		},
	}
	if err := validateProjectedGangPodMetadata(rayPod, raySpec, cidr, "", nil, 1, 0); err == nil {
		t.Fatal("expected projected AnnGangRayOrig overflow rejected")
	}

	// PreviousHeadServiceNames overflow is also rejected before commit/claim.
	rayPod.Spec.Containers[0].Args = []string{"ray start --head"}
	rayPod.Annotations["user/pad"] = strings.Repeat("a", gang.MaxPodMetadataBytes-gang.EstimateDirectiveBytes(2)-900)
	if err := validateProjectedGangPodMetadata(rayPod, raySpec, cidr, "", nil, 1, 0); err != nil {
		t.Fatalf("expected baseline without previous head services to fit, got %v", err)
	}
	prevSvcs := []string{
		strings.Repeat("old-head-a-", 10),
		strings.Repeat("old-head-b-", 10),
	}
	if err := validateProjectedGangPodMetadata(rayPod, raySpec, cidr, "", prevSvcs, 1, 0); err == nil {
		t.Fatal("expected PreviousHeadServiceNames overflow rejected")
	}

	// Fan-out above 240 KiB blocks growing GateHold, allows PhaseAborting/GateOpen up to 256 KiB, blocks > 256 KiB.
	id := types.UID("job-budget")
	job, _ := makeIndexedGangJobAndPod("default", "bg", id, 2, 0, "", "", "", "", false)
	pod := &corev1.Pod{
		ObjectMeta: metav1.ObjectMeta{
			Name: "bg-0", Namespace: "default", UID: "u-0",
			Annotations: map[string]string{"user/pad": strings.Repeat("p", gang.MaxPodMetadataBytes+1024)},
		},
		Status: corev1.PodStatus{Phase: corev1.PodRunning},
	}
	kube := k8sfake.NewSimpleClientset(job, pod)
	c := newTestGangController(t, kube, fake.NewSimpleDynamicClient(runtime.NewScheme()), nil, true)
	c.nowFn = func() time.Time { return now }
	spec := &gang.Spec{ID: id, RootUID: id, Namespace: "default", RootKind: workload.KindJob, RootName: "bg", Size: 2}
	rec := gang.NewRecord(spec, gang.DefaultVIPCIDR, gang.ModeFullGang, gang.DefaultHoldTimeout, "fp", false, now)
	rec.Gen = 2
	rec.Rev = 5
	rec.Phase = gang.PhaseQuiescing
	rec.Members[0].PodName, rec.Members[0].PodUID = "bg-0", "u-0"
	c.fanOutGangDirectives(ctx, rec)
	got, _ := kube.CoreV1().Pods("default").Get(ctx, "bg-0", metav1.GetOptions{})
	if got.Annotations[gang.AnnGangDirective] != "" {
		t.Fatal("expected growing GateHold directive above 240 KiB blocked")
	}

	rec.Phase = gang.PhaseAborting
	rec.Rev = 6
	c.fanOutGangDirectives(ctx, rec)
	got, _ = kube.CoreV1().Pods("default").Get(ctx, "bg-0", metav1.GetOptions{})
	if got.Annotations[gang.AnnGangDirective] == "" {
		t.Fatal("expected PhaseAborting directive delivered between 240 KiB and 256 KiB")
	}

	got.Annotations["user/pad"] = strings.Repeat("p", gang.MaxK8sAnnotationsBytes)
	delete(got.Annotations, gang.AnnGangDirective)
	_, _ = kube.CoreV1().Pods("default").Update(ctx, got, metav1.UpdateOptions{})
	rec.Rev = 7
	c.fanOutGangDirectives(ctx, rec)
	got, _ = kube.CoreV1().Pods("default").Get(ctx, "bg-0", metav1.GetOptions{})
	if got.Annotations[gang.AnnGangDirective] != "" {
		t.Fatal("expected directive above 256 KiB hard cap blocked")
	}
}

func TestPodDirectiveAtLeastFastPrefix(t *testing.T) {
	mkPod := func(raw string) *corev1.Pod {
		return &corev1.Pod{ObjectMeta: metav1.ObjectMeta{Annotations: map[string]string{gang.AnnGangDirective: raw}}}
	}
	canon, err := json.Marshal(gang.Directive{
		V: 1, Gang: "g-1", WKey: "ml/job/j1", Gen: 2, Rev: 10,
		Phase: gang.PhaseQuiescing, Peers: map[string]gang.PeerEntry{"1": {IP: "10.0.0.2"}},
	})
	if err != nil {
		t.Fatal(err)
	}
	if g, r, ok := parseDirectiveVersionPrefix(string(canon)); !ok || g != 2 || r != 10 {
		t.Fatalf("canonical prefix parse = (%d, %d, %v), want (2, 10, true)", g, r, ok)
	}
	noWKey, _ := json.Marshal(gang.Directive{V: 1, Gang: "g-1", Gen: 3, Rev: 0, Phase: gang.PhaseRunning, Peers: map[string]gang.PeerEntry{}})
	if g, r, ok := parseDirectiveVersionPrefix(string(noWKey)); !ok || g != 3 || r != 0 {
		t.Fatalf("no-wkey prefix parse = (%d, %d, %v), want (3, 0, true)", g, r, ok)
	}
	for _, nonCanon := range []string{
		`{"v":1,"gang":"g\"1","gen":2,"rev":10,"phase":"Running"}`,
		`{"v":1,"gang":"g","gen":02,"rev":10,"phase":"Running"}`,
		`{"v":1,"gang":"g","gen":99999999999999999999999,"rev":10,"phase":"Running"}`,
		`{ "v": 1, "gen": 2, "rev": 10 }`,
		`{"gen":2,"rev":10}`,
	} {
		if _, _, ok := parseDirectiveVersionPrefix(nonCanon); ok {
			t.Fatalf("expected fast prefix to decline %q", nonCanon)
		}
	}

	p := mkPod(string(canon))
	if !podDirectiveAtLeast(p, 2, 10) || !podDirectiveAtLeast(p, 2, 9) || !podDirectiveAtLeast(p, 1, 99) {
		t.Fatal("expected canonical (2,10) to satisfy <= (2,10)")
	}
	if podDirectiveAtLeast(p, 2, 11) || podDirectiveAtLeast(p, 3, 1) {
		t.Fatal("expected canonical (2,10) to reject > (2,10)")
	}
	// Escaped and reordered valid JSON still fall back cleanly to json.Unmarshal.
	if !podDirectiveAtLeast(mkPod(`{"v":1,"gang":"g\"1","gen":2,"rev":10,"phase":"Running"}`), 2, 10) {
		t.Fatal("expected escaped valid JSON fallback to return true")
	}
	if !podDirectiveAtLeast(mkPod(`{"rev":10,"gen":2}`), 2, 10) {
		t.Fatal("expected reordered valid JSON fallback to return true")
	}
	// Corrupt trailing payload must never suppress an update even when the prefix claims >= (gen, rev).
	corrupt := `{"v":1,"gang":"g-1","gen":9,"rev":99,"phase":"Running",INVALID`
	if podDirectiveAtLeast(mkPod(corrupt), 2, 10) || podDirectiveAtLeastFull(mkPod(corrupt), 2, 10) {
		t.Fatal("expected corrupt trailing JSON to return false")
	}
	// Live-GET full header decode honors a later duplicate gen/rev key (including case-folded).
	dupRev := `{"v":1,"gang":"g-1","gen":2,"rev":1,"phase":"Running","rev":12}`
	if !podDirectiveAtLeastFull(mkPod(dupRev), 2, 10) {
		t.Fatal("expected podDirectiveAtLeastFull to honor trailing duplicate rev")
	}
	dupGen := `{"v":1,"gang":"g-1","gen":1,"rev":1,"phase":"Running","GEN":3}`
	if !podDirectiveAtLeastFull(mkPod(dupGen), 2, 10) {
		t.Fatal("expected podDirectiveAtLeastFull to honor trailing case-folded duplicate gen")
	}
}

func TestGangFanOutWorkerHonorsLiveDuplicateDirectiveHeader(t *testing.T) {
	ctx := context.Background()
	now := time.Unix(1700000000, 0)
	id := types.UID("g-dup")
	spec := &gang.Spec{ID: id, RootUID: id, Namespace: "default", RootKind: workload.KindJob, RootName: "dup", Size: 3}
	rec := gang.NewRecord(spec, gang.DefaultVIPCIDR, gang.ModeFullGang, gang.DefaultHoldTimeout, "fp", false, now)
	rec.Gen = 2
	rec.Rev = 10
	rec.Phase = gang.PhaseRunning
	for i := 0; i < 3; i++ {
		rec.Members[i].PodName = "dup-" + string(rune('0'+i))
		rec.Members[i].PodUID = "u-" + string(rune('0'+i))
		rec.Members[i].PodIP = "10.0.0." + string(rune('1'+i))
		rec.Members[i].State = gang.MemberReady
	}
	gang.SyncDirectiveRevs(rec)

	// Fast prefix reports strictly older (gen, rev) for all three, so cache filtering
	// lets them reach the live-GET overwrite guard in writeGangPodDirective.
	dupRevNewer := `{"v":1,"gang":"g-dup","gen":2,"rev":1,"phase":"Running","rev":12}`
	dupGenNewer := `{"v":1,"gang":"g-dup","gen":1,"rev":1,"phase":"Running","GEN":3}`
	dupRevOlder := `{"v":1,"gang":"g-dup","gen":2,"rev":1,"phase":"Running","rev":5}`
	mkLive := func(name, uid, raw string) *corev1.Pod {
		return &corev1.Pod{
			ObjectMeta: metav1.ObjectMeta{
				Name: name, Namespace: "default", UID: types.UID(uid),
				Annotations: map[string]string{gang.AnnGangDirective: raw},
			},
			Status: corev1.PodStatus{Phase: corev1.PodRunning},
		}
	}
	p0 := mkLive("dup-0", "u-0", dupRevNewer)
	p1 := mkLive("dup-1", "u-1", dupGenNewer)
	p2 := mkLive("dup-2", "u-2", dupRevOlder)
	if podDirectiveAtLeast(p0, 2, 10) || podDirectiveAtLeast(p1, 2, 10) {
		t.Fatal("expected fast prefix prefilter to report duplicate-key pods as potentially stale")
	}

	kube := k8sfake.NewSimpleClientset(p0.DeepCopy(), p1.DeepCopy(), p2.DeepCopy())
	c := newTestGangController(t, kube, fake.NewSimpleDynamicClient(runtime.NewScheme()), nil, true)
	podIdx := cache.NewIndexer(cache.MetaNamespaceKeyFunc, cache.Indexers{cache.NamespaceIndex: cache.MetaNamespaceIndexFunc})
	_ = podIdx.Add(p0.DeepCopy())
	_ = podIdx.Add(p1.DeepCopy())
	_ = podIdx.Add(p2.DeepCopy())
	c.informersMu.Lock()
	c.podLister = corelisters.NewPodLister(podIdx)
	c.podInformerSynced = func() bool { return true }
	c.informersMu.Unlock()
	c.informersSynced.Store(true)

	kube.ClearActions()
	c.enqueueGangFanOut(rec)
	c.waitGangFanOut(ctx)

	updated := map[string]int{}
	for _, act := range kube.Actions() {
		if act.GetVerb() == "update" && act.GetResource().Resource == "pods" {
			if ua, ok := act.(k8stesting.UpdateAction); ok {
				if pod, ok := ua.GetObject().(*corev1.Pod); ok {
					updated[pod.Name]++
				}
			}
		}
	}
	if updated["dup-0"] != 0 || updated["dup-1"] != 0 {
		t.Fatalf("expected fan-out worker not to overwrite newer duplicate-key directives, got updates=%v", updated)
	}
	if updated["dup-2"] != 1 {
		t.Fatalf("expected fan-out worker to overwrite genuinely older duplicate-key directive, got updates=%v", updated)
	}
	got0, err := kube.CoreV1().Pods("default").Get(ctx, "dup-0", metav1.GetOptions{})
	if err != nil || got0.Annotations[gang.AnnGangDirective] != dupRevNewer {
		t.Fatalf("dup-0 directive overwritten: got=%q err=%v", got0.Annotations[gang.AnnGangDirective], err)
	}
	got1, err := kube.CoreV1().Pods("default").Get(ctx, "dup-1", metav1.GetOptions{})
	if err != nil || got1.Annotations[gang.AnnGangDirective] != dupGenNewer {
		t.Fatalf("dup-1 directive overwritten: got=%q err=%v", got1.Annotations[gang.AnnGangDirective], err)
	}
	got2, err := kube.CoreV1().Pods("default").Get(ctx, "dup-2", metav1.GetOptions{})
	if err != nil {
		t.Fatal(err)
	}
	var hdr directiveVersionHeader
	if err := json.Unmarshal([]byte(got2.Annotations[gang.AnnGangDirective]), &hdr); err != nil || hdr.Gen != 2 || hdr.Rev != 10 {
		t.Fatalf("dup-2 directive = %q (hdr=%+v err=%v), want (2, 10)", got2.Annotations[gang.AnnGangDirective], hdr, err)
	}
}

func TestGangShardBatchReadOnlyAndDecodedCache(t *testing.T) {
	now := time.Unix(1700000000, 0)
	spec := &gang.Spec{ID: "g-ro", Namespace: "ml", RootKind: workload.KindJob, RootName: "j", Size: 2}
	rec := gang.NewRecord(spec, gang.DefaultVIPCIDR, gang.ModeFullGang, gang.DefaultHoldTimeout, "fp", false, now)
	rec.Phase = gang.PhaseRunning
	for i := 0; i < 2; i++ {
		rec.Members[i].PodUID = "u-" + string(rune('0'+i))
		rec.Members[i].PodName = "p-" + string(rune('0'+i))
		rec.Members[i].PodIP = "10.0.0." + string(rune('1'+i))
		rec.Members[i].State = gang.MemberReady
	}
	raw, err := marshalGangRecord(rec, "g-ro")
	if err != nil {
		t.Fatal(err)
	}
	base := map[string]string{"g-ro": string(raw)}

	// Two batchReadOnly mutations share the final synced Record and preserve scalar transitions.
	var sawSyncedRev uint64
	batch := []*gangMutateReq{
		{
			ctx: context.Background(), key: "g-ro", batchReadOnly: true,
			fn: func(cur *gang.Record) (*gang.Record, bool, error) {
				ch, _ := gang.AdvanceDeferredSync(cur, gang.Event{Kind: gang.EventCutRequest, Index: 0, Gen: 1, Reason: "spot"}, now)
				return cur, ch, nil
			},
		},
		{
			ctx: context.Background(), key: "g-ro", batchReadOnly: true,
			fn: func(cur *gang.Record) (*gang.Record, bool, error) {
				ch, _ := gang.AdvanceDeferredSync(cur, gang.Event{Kind: gang.EventReport, Index: 0, Gen: 2, State: gang.MemberHeld}, now)
				return cur, ch, nil
			},
		},
		{
			ctx: context.Background(), key: "g-ro", batchReadOnly: false,
			fn: func(cur *gang.Record) (*gang.Record, bool, error) {
				sawSyncedRev = cur.Members[0].DirectiveRev
				return cur, false, nil
			},
		},
	}
	_, outs, trs, persist, retry := applyGangShardBatch("hibernaut-gang-state-0", true, base, nil, batch, false)
	if retry || !persist || outs[0].err != nil || outs[1].err != nil || outs[2].err != nil {
		t.Fatalf("unexpected batch result: retry=%v persist=%v outs=%+v", retry, persist, outs)
	}
	if outs[0].rec != outs[1].rec || outs[0].rec == outs[2].rec {
		t.Fatal("expected batchReadOnly outcomes to share final record and normal outcome to receive a clone")
	}
	if outs[0].rec.Phase != gang.PhaseQuiescing || outs[0].rec.Members[0].State != gang.MemberHeld {
		t.Fatalf("unexpected final shared record: phase=%s m0=%s", outs[0].rec.Phase, outs[0].rec.Members[0].State)
	}
	if sawSyncedRev != outs[0].rec.Members[0].DirectiveRev || sawSyncedRev == 0 {
		t.Fatalf("expected normal caller after batchReadOnly to see synced DirectiveRev=%d, got %d", outs[0].rec.Members[0].DirectiveRev, sawSyncedRev)
	}
	if len(trs) != 1 || trs[0].oldPhase != gang.PhaseRunning || trs[0].newPhase != gang.PhaseQuiescing || trs[0].oldGen != 1 || trs[0].newGen != 2 {
		t.Fatalf("unexpected transitions: %+v", trs)
	}

	// Deleting a key after a deferred batchReadOnly mutation triggers strict replay.
	_, _, _, _, retryDel := applyGangShardBatch("hibernaut-gang-state-0", true, base, nil, []*gangMutateReq{
		batch[0],
		{ctx: context.Background(), key: "g-ro", fn: func(*gang.Record) (*gang.Record, bool, error) { return nil, true, nil }},
	}, false)
	if !retryDel {
		t.Fatal("expected delete after deferred batchReadOnly to request strict replay")
	}

	// Invalid schemaVersion or errGangBatchRetryStrict triggers strict replay; strict mode replays sentinel once.
	_, _, _, _, retrySchema := applyGangShardBatch("hibernaut-gang-state-0", true, base, nil, []*gangMutateReq{
		{ctx: context.Background(), key: "g-ro", batchReadOnly: true, fn: func(cur *gang.Record) (*gang.Record, bool, error) {
			cur.SchemaVersion = 999
			return cur, true, nil
		}},
		{ctx: context.Background(), key: "g-ro", fn: func(cur *gang.Record) (*gang.Record, bool, error) { return cur, false, nil }},
	}, false)
	if !retrySchema {
		t.Fatal("expected invalid schemaVersion on in-place req to request strict replay")
	}
	// Stateless errGangBatchRetryStrict: in-place triggers strict replay; cloned input
	// discards the dirty clone without calling req.fn a second time and preserves
	// caller-captured rejection state, including across a 409 CAS retry.
	var (
		sentCalls int
		sentCode  int
		sentMsg   string
	)
	sentinelReq := &gangMutateReq{
		ctx: context.Background(), key: "g-ro", batchReadOnly: true,
		fn: func(cur *gang.Record) (*gang.Record, bool, error) {
			sentCalls++
			cur.LastReason = "dirty"
			sentCode = http.StatusConflict
			sentMsg = "rejected after mutation"
			return cur, false, errGangBatchRetryStrict
		},
	}
	_, _, _, _, retrySent := applyGangShardBatch("hibernaut-gang-state-0", true, base, nil, []*gangMutateReq{sentinelReq}, false)
	if !retrySent || sentCalls != 1 {
		t.Fatalf("expected in-place errGangBatchRetryStrict to request strict replay in 1 call, got retry=%v calls=%d", retrySent, sentCalls)
	}
	sentCalls, sentCode, sentMsg = 0, 0, ""
	_, sOuts, _, sPersist, sRetry := applyGangShardBatch("hibernaut-gang-state-0", true, base, nil, []*gangMutateReq{sentinelReq}, true)
	if sRetry || sPersist || sentCalls != 1 || sOuts[0].err != nil || sOuts[0].changed ||
		sOuts[0].rec.LastReason == "dirty" || sentCode != http.StatusConflict || sentMsg != "rejected after mutation" {
		t.Fatalf("expected strict-mode sentinel to discard clone in 1 call, got retry=%v persist=%v calls=%d code=%d msg=%q out=%+v",
			sRetry, sPersist, sentCalls, sentCode, sentMsg, sOuts[0])
	}
	// Non-strict cloned input (batchReadOnly=false) also discards clone without retrying strict.
	clonedCalls := 0
	clonedReq := &gangMutateReq{
		ctx: context.Background(), key: "g-ro", batchReadOnly: false,
		fn: func(cur *gang.Record) (*gang.Record, bool, error) {
			clonedCalls++
			cur.LastReason = "dirty-clone"
			return cur, true, errGangBatchRetryStrict
		},
	}
	_, cOuts, _, cPersist, cRetry := applyGangShardBatch("hibernaut-gang-state-0", true, base, nil, []*gangMutateReq{clonedReq}, false)
	if cRetry || cPersist || clonedCalls != 1 || cOuts[0].err != nil || cOuts[0].changed || cOuts[0].rec.LastReason == "dirty-clone" {
		t.Fatalf("expected cloned sentinel to discard without strict replay, got retry=%v persist=%v calls=%d out=%+v",
			cRetry, cPersist, clonedCalls, cOuts[0])
	}

	// End-to-end commitGangShardBatch: changed-rejected + strict replay + 409 conflict +
	// fresh non-strict attempt -> strict replay again, never leaking "dirty" into the
	// sibling persisted mutation and preserving 409 rejection fields.
	{
		retryID := types.UID("g-ro")
		rShardIdx := gang.ShardIndex(retryID)
		rShardName := gang.ShardName(retryID)
		rKube := k8sfake.NewSimpleClientset(&corev1.ConfigMap{
			ObjectMeta: metav1.ObjectMeta{Name: rShardName, Namespace: "hibernaut-system", UID: "u-r", ResourceVersion: "1"},
			Data:       map[string]string{"g-ro": string(raw)},
		})
		var updCount atomic.Int32
		rKube.PrependReactor("update", "configmaps", func(action k8stesting.Action) (bool, runtime.Object, error) {
			if updCount.Add(1) == 1 {
				return true, nil, apierrors.NewConflict(corev1.Resource("configmaps"), rShardName, errors.New("cas conflict"))
			}
			return false, nil, nil
		})
		rc := newTestGangController(t, rKube, nil, nil, true)
		var rejCalls, rejCode int
		var rejMsg string
		rejReq := &gangMutateReq{
			ctx: context.Background(), key: "g-ro", batchReadOnly: true,
			done: make(chan struct{}),
			fn: func(cur *gang.Record) (*gang.Record, bool, error) {
				rejCalls++
				cur.LastReason = "dirty"
				rejCode = http.StatusConflict
				rejMsg = "stale generation"
				return cur, false, errGangBatchRetryStrict
			},
		}
		var sibCalls int
		sibReq := &gangMutateReq{
			ctx: context.Background(), key: "g-ro", batchReadOnly: true,
			done: make(chan struct{}),
			fn: func(cur *gang.Record) (*gang.Record, bool, error) {
				sibCalls++
				if cur.LastReason == "dirty" {
					t.Errorf("sibling saw leaked dirty mutation on call %d", sibCalls)
				}
				cur.Rev++
				return cur, true, nil
			},
		}
		rc.commitGangShardBatch(rc.gang, rShardIdx, rShardName, "hibernaut-system", []*gangMutateReq{rejReq, sibReq})
		<-rejReq.done
		<-sibReq.done
		// Each of the 2 CAS attempts runs non-strict (rejReq triggers strict) then strict (rejReq + sibReq).
		if updCount.Load() != 2 || rejCalls != 4 || sibCalls != 2 {
			t.Fatalf("expected 2 updates, 4 rejCalls, 2 sibCalls; got upd=%d rej=%d sib=%d", updCount.Load(), rejCalls, sibCalls)
		}
		if rejReq.err != nil || rejReq.changed || rejReq.rec.LastReason == "dirty" || rejCode != http.StatusConflict || rejMsg != "stale generation" {
			t.Fatalf("unexpected rejected result: err=%v changed=%v rec=%+v code=%d msg=%q", rejReq.err, rejReq.changed, rejReq.rec, rejCode, rejMsg)
		}
		if sibReq.err != nil || !sibReq.changed || sibReq.rec.LastReason == "dirty" {
			t.Fatalf("unexpected sibling result: err=%v changed=%v rec=%+v", sibReq.err, sibReq.changed, sibReq.rec)
		}
		if stored := mustGetGang(t, rc, retryID); stored.LastReason == "dirty" || stored.Rev != rec.Rev+1 {
			t.Fatalf("unexpected stored record: reason=%q rev=%d want=%d", stored.LastReason, stored.Rev, rec.Rev+1)
		}
	}

	// Decoded shard cache shares read-only pointer per (UID, RV, raw), clones for getCachedGangRecord, and invalidates.
	id := types.UID("g-ro")
	shardIdx := gang.ShardIndex(id)
	shardName := gang.ShardName(id)
	cmIdx := cache.NewIndexer(cache.MetaNamespaceKeyFunc, cache.Indexers{cache.NamespaceIndex: cache.MetaNamespaceIndexFunc})
	cm1 := &corev1.ConfigMap{
		ObjectMeta: metav1.ObjectMeta{Name: shardName, Namespace: "hibernaut-system", UID: "u1", ResourceVersion: "10"},
		Data:       map[string]string{"g-ro": string(raw)},
	}
	_ = cmIdx.Add(cm1)
	c := newTestGangController(t, k8sfake.NewSimpleClientset(), nil, nil, true)
	c.gang.shardInfStarted = true
	c.gang.shardLister = corelisters.NewConfigMapLister(cmIdx)
	c.gang.shardSynced = func() bool { return true }

	r1 := c.getCachedGangRecordReadOnly(id)
	r2 := c.getCachedGangRecordReadOnly(id)
	rc := c.getCachedGangRecord(id)
	if r1 == nil || r1 != r2 || rc == nil || rc == r1 {
		t.Fatalf("expected shared read-only pointer and distinct clone: r1=%p r2=%p rc=%p", r1, r2, rc)
	}
	rec2 := rec.Clone()
	rec2.Rev = 77
	raw2, _ := marshalGangRecord(rec2, "g-ro")
	cm2 := &corev1.ConfigMap{
		ObjectMeta: metav1.ObjectMeta{Name: shardName, Namespace: "hibernaut-system", UID: "u1", ResourceVersion: "11"},
		Data:       map[string]string{"g-ro": string(raw2)},
	}
	_ = cmIdx.Update(cm2)
	r3 := c.getCachedGangRecordReadOnly(id)
	if r3 == nil || r3 == r1 || r3.Rev != 77 {
		t.Fatalf("expected cache refresh on RV change, got %+v", r3)
	}
	c.gang.clearLastShardCM(shardIdx, "u1")
	c.gang.decodedShards[shardIdx].mu.RLock()
	nEntries := len(c.gang.decodedShards[shardIdx].entries)
	c.gang.decodedShards[shardIdx].mu.RUnlock()
	if nEntries != 0 {
		t.Fatalf("expected decoded cache cleared on shard delete, got %d entries", nEntries)
	}
}

func TestUpdateGangPodDiscardResponse(t *testing.T) {
	ctx := context.Background()
	var (
		wantCode   atomic.Int32
		wantReason atomic.Value
		sawMethod  atomic.Value
	)
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		sawMethod.Store(r.Method)
		code := int(wantCode.Load())
		if code == http.StatusOK {
			w.Header().Set("Content-Type", "application/json")
			w.WriteHeader(http.StatusOK)
			_, _ = w.Write([]byte(`{"apiVersion":"v1","kind":"Pod","metadata":{"name":"p0","resourceVersion":"2"}}`))
			return
		}
		reason, _ := wantReason.Load().(metav1.StatusReason)
		writeFakeK8sStatus(w, code, reason, "err")
	}))
	defer srv.Close()

	cs, err := kubernetes.NewForConfig(&rest.Config{
		Host:          srv.URL,
		ContentConfig: rest.ContentConfig{ContentType: "application/json"},
	})
	if err != nil {
		t.Fatal(err)
	}
	pod := &corev1.Pod{ObjectMeta: metav1.ObjectMeta{Name: "p0", Namespace: "ml", ResourceVersion: "1"}}

	wantCode.Store(http.StatusOK)
	if err := updateGangPodDiscardResponse(ctx, cs, "ml", pod); err != nil {
		t.Fatalf("expected 200 OK, got %v", err)
	}
	if got, _ := sawMethod.Load().(string); got != http.MethodPut {
		t.Fatalf("expected PUT, got %q", got)
	}
	wantCode.Store(http.StatusConflict)
	wantReason.Store(metav1.StatusReasonConflict)
	if err := updateGangPodDiscardResponse(ctx, cs, "ml", pod); !apierrors.IsConflict(err) {
		t.Fatalf("expected Conflict, got %v", err)
	}
	wantCode.Store(http.StatusNotFound)
	wantReason.Store(metav1.StatusReasonNotFound)
	if err := updateGangPodDiscardResponse(ctx, cs, "ml", pod); !apierrors.IsNotFound(err) {
		t.Fatalf("expected NotFound, got %v", err)
	}
	wantCode.Store(http.StatusTooManyRequests)
	wantReason.Store(metav1.StatusReasonTooManyRequests)
	if err := updateGangPodDiscardResponse(ctx, cs, "ml", pod); !apierrors.IsTooManyRequests(err) {
		t.Fatalf("expected TooManyRequests, got %v", err)
	}

	fk := k8sfake.NewSimpleClientset(pod.DeepCopy())
	upd := pod.DeepCopy()
	upd.Annotations = map[string]string{"k": "v"}
	if err := updateGangPodDiscardResponse(ctx, fk, "ml", upd); err != nil {
		t.Fatalf("fake fallback failed: %v", err)
	}
	got, err := fk.CoreV1().Pods("ml").Get(ctx, "p0", metav1.GetOptions{})
	if err != nil || got.Annotations["k"] != "v" {
		t.Fatalf("fake fallback did not persist annotation: got=%+v err=%v", got, err)
	}
}
