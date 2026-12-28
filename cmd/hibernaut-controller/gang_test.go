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
	"hash/crc32"
	"io"
	"net/http"
	"net/http/httptest"
	"net/netip"
	"reflect"
	"sort"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/go-logr/logr"
	admissionv1 "k8s.io/api/admission/v1"
	appsv1 "k8s.io/api/apps/v1"
	batchv1 "k8s.io/api/batch/v1"
	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/api/resource"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/client-go/dynamic/fake"
	k8sfake "k8s.io/client-go/kubernetes/fake"
	batchlisters "k8s.io/client-go/listers/batch/v1"
	corelisters "k8s.io/client-go/listers/core/v1"
	k8stesting "k8s.io/client-go/testing"
	"k8s.io/client-go/tools/cache"
	"k8s.io/utils/ptr"

	"github.com/gke-labs/hibernaut/pkg/gang"
	"github.com/gke-labs/hibernaut/pkg/gcsstore"
	"github.com/gke-labs/hibernaut/pkg/internalauth"
	"github.com/gke-labs/hibernaut/pkg/workload"
)

func newTestGangController(t *testing.T, kube *k8sfake.Clientset, dyn *fake.FakeDynamicClient, gcs *gcsstore.Client, enabled bool) *Controller {
	t.Helper()
	now := time.Unix(1700000000, 0)
	c := &Controller{
		clientset:         kube,
		webhookClientset:  kube,
		dynClient:         nil,
		webhookDynClient:  nil,
		gcsClient:         gcs,
		podNamespace:      "hibernaut-system",
		podName:           "ctrl-0",
		initImage:         "example.invalid/hibernaut:test",
		nowFn:             func() time.Time { return now },
		multiNodeWarned:   make(map[string]time.Time),
		unsupportedWarned: make(map[string]time.Time),
		rateLimitedWarned: make(map[string]time.Time),
		log:               logr.Discard(),
	}
	if dyn != nil {
		c.dynClient = dyn
		c.webhookDynClient = dyn
	}
	if gcs != nil {
		c.gcsClientPtr.Store(gcs)
	}
	if enabled {
		c.gang = &gangController{
			enabled:        true,
			vipCIDR:        netip.MustParsePrefix(gang.DefaultVIPCIDR),
			registry:       gang.NewDefaultRegistry(),
			clusterID:      "cluster-a",
			pinCacheErrTTL: gangPinCacheErrorDefaultTTL,
		}
	}
	return c
}

func makeIndexedGangJobAndPod(ns, name string, jobUID types.UID, size, idx int, podUID types.UID, podName, node, podIP string, gpu bool) (*batchv1.Job, *corev1.Pod) {
	res := corev1.ResourceList{}
	if gpu {
		res["nvidia.com/gpu"] = resource.MustParse("1")
	}
	job := &batchv1.Job{
		ObjectMeta: metav1.ObjectMeta{
			Name:        name,
			Namespace:   ns,
			UID:         jobUID,
			Annotations: map[string]string{gang.AnnMultiNode: "true"},
		},
		Spec: batchv1.JobSpec{
			Completions:    ptr.To(int32(size)),
			Parallelism:    ptr.To(int32(size)),
			CompletionMode: ptr.To(batchv1.IndexedCompletion),
			Template: corev1.PodTemplateSpec{
				ObjectMeta: metav1.ObjectMeta{
					Labels:      map[string]string{labelEnabled: "true"},
					Annotations: map[string]string{gang.AnnMultiNode: "true"},
				},
				Spec: corev1.PodSpec{
					Subdomain: "headless",
					Containers: []corev1.Container{
						{Name: "trainer", Image: "example.invalid/train:latest", Command: []string{"python3", "train.py"}, Resources: corev1.ResourceRequirements{Limits: res}},
					},
				},
			},
		},
	}
	pod := &corev1.Pod{
		ObjectMeta: metav1.ObjectMeta{
			Name:        podName,
			Namespace:   ns,
			UID:         podUID,
			Labels:      map[string]string{labelEnabled: "true", batchv1.JobNameLabel: name, batchv1.JobCompletionIndexAnnotation: strconv.Itoa(idx)},
			Annotations: map[string]string{gang.AnnMultiNode: "true"},
			OwnerReferences: []metav1.OwnerReference{
				{APIVersion: "batch/v1", Kind: "Job", Name: name, UID: jobUID, Controller: ptr.To(true), BlockOwnerDeletion: ptr.To(true)},
			},
		},
		Spec: corev1.PodSpec{
			NodeName:  node,
			Subdomain: "headless",
			Containers: []corev1.Container{
				{Name: "trainer", Image: "example.invalid/train:latest", Command: []string{"python3", "train.py"}, Resources: corev1.ResourceRequirements{Limits: res}},
			},
		},
		Status: corev1.PodStatus{PodIP: podIP},
	}
	return job, pod
}

func makeTestNode(name, cidr string) *corev1.Node {
	return &corev1.Node{
		ObjectMeta: metav1.ObjectMeta{Name: name},
		Spec:       corev1.NodeSpec{PodCIDR: cidr, PodCIDRs: []string{cidr}},
		Status:     corev1.NodeStatus{Addresses: []corev1.NodeAddress{{Type: corev1.NodeInternalIP, Address: "10.128.0.2"}}},
	}
}

func TestGangStoreCASConcurrencyAndFailover(t *testing.T) {
	kube := k8sfake.NewSimpleClientset()
	var rvMu sync.Mutex
	curRVs := make(map[string]int64)
	kube.PrependReactor("create", "configmaps", func(action k8stesting.Action) (bool, runtime.Object, error) {
		cm := action.(k8stesting.CreateAction).GetObject().(*corev1.ConfigMap)
		rvMu.Lock()
		defer rvMu.Unlock()
		key := cm.Namespace + "/" + cm.Name
		if _, exists := curRVs[key]; exists {
			return true, nil, apierrors.NewAlreadyExists(schema.GroupResource{Resource: "configmaps"}, cm.Name)
		}
		curRVs[key] = 1
		cm.ResourceVersion = "1"
		return false, cm, nil
	})
	kube.PrependReactor("update", "configmaps", func(action k8stesting.Action) (bool, runtime.Object, error) {
		cm := action.(k8stesting.UpdateAction).GetObject().(*corev1.ConfigMap)
		rvMu.Lock()
		defer rvMu.Unlock()
		key := cm.Namespace + "/" + cm.Name
		want := strconv.FormatInt(curRVs[key], 10)
		if cm.ResourceVersion != want {
			return true, nil, apierrors.NewConflict(schema.GroupResource{Resource: "configmaps"}, cm.Name, nil)
		}
		curRVs[key]++
		cm.ResourceVersion = strconv.FormatInt(curRVs[key], 10)
		return false, cm, nil
	})
	c1 := newTestGangController(t, kube, nil, nil, true)
	c2 := newTestGangController(t, kube, nil, nil, true)
	c1.isLeader.Store(true)
	c2.isLeader.Store(false)

	id := types.UID("gang-concurrent")
	spec := &gang.Spec{ID: id, WKey: "default/j", Namespace: "default", RootKind: "Job", RootName: "j", Size: 2, SurvivorHold: true}
	_, _, err := c1.mutateGangRecord(context.Background(), id, func(_ *gang.Record) (*gang.Record, bool, error) {
		return gang.NewRecord(spec, gang.DefaultVIPCIDR, gang.ModeAuto, gang.DefaultHoldTimeout, "fp", false, c1.now()), true, nil
	})
	if err != nil {
		t.Fatalf("seed record: %v", err)
	}

	var wg sync.WaitGroup
	var okCount atomic.Int32
	for i := 0; i < 16; i++ {
		wg.Add(1)
		ctrl := c1
		if i%2 == 1 {
			ctrl = c2
		}
		go func() {
			defer wg.Done()
			_, changed, mErr := ctrl.mutateGangRecord(context.Background(), id, func(cur *gang.Record) (*gang.Record, bool, error) {
				cur.Rev++
				return cur, true, nil
			})
			if mErr == nil && changed {
				okCount.Add(1)
			}
		}()
	}
	wg.Wait()
	if okCount.Load() != 16 {
		t.Fatalf("expected all 16 concurrent CAS updates to commit, got %d", okCount.Load())
	}
	got, err := c2.getGangRecord(context.Background(), id)
	if err != nil || got.Rev != 17 {
		t.Fatalf("expected Rev 17 visible on standby replica c2, got rec=%+v err=%v", got, err)
	}
}

func TestGangAdmissionMatrix(t *testing.T) {
	job, pod := makeIndexedGangJobAndPod("default", "train", "job-1", 2, 0, "p0", "train-0-x", "", "", true)
	pod.Spec.Containers[0].Env = []corev1.EnvVar{{Name: "NCCL_SOCKET_IFNAME", Value: "eth0"}}
	kube := k8sfake.NewSimpleClientset(job, makeTestNode("n1", "10.116.0.0/24"))
	dyn := fake.NewSimpleDynamicClient(runtime.NewScheme())

	// Flag off leaves Pod untouched by gangValidateOptIn.
	cOff := newTestGangController(t, kube, dyn, nil, false)
	if g, err := cOff.gangValidateOptIn(context.Background(), pod.DeepCopy(), captureGangRawPodShape(pod), false); err != nil || g != nil {
		t.Fatalf("expected nil gangAdmissionContext when disabled, got g=%v err=%v", g, err)
	}

	// Flag on accepts, stamps annotations, overrides env with warning, appends LD_PRELOAD, emits hostAliases incl. self-alias.
	cOn := newTestGangController(t, kube, dyn, nil, true)
	rawPod, _ := json.Marshal(pod)
	resp := cOn.mutatePod(context.Background(), &admissionv1.AdmissionRequest{
		Operation: admissionv1.Create,
		Namespace: "default",
		Object:    runtime.RawExtension{Raw: rawPod},
	})
	if !resp.Allowed || len(resp.Patch) == 0 {
		t.Fatalf("expected allowed mutation patch, got %+v", resp)
	}
	patchStr := string(resp.Patch)
	for _, want := range []string{
		gang.AnnGangID,
		gang.AnnGangVIP,
		"198.18.0.1",
		"198.18.0.2",
		"=hvn0",
		gang.GateLibPath,
		gang.InitContainerName,
		gang.VolumeName,
		"/spec/hostAliases",
	} {
		if !strings.Contains(patchStr, want) {
			t.Fatalf("mutation patch missing %q\npatch=%s", want, patchStr)
		}
	}
	if strings.Contains(patchStr, "NCCL_RUNTIME_CONNECT") {
		t.Fatalf("mutation patch must not inject NCCL_RUNTIME_CONNECT")
	}
	if len(resp.Warnings) == 0 {
		t.Fatalf("expected override warning for user NCCL_SOCKET_IFNAME")
	}

	// Conflict with independent-tasks declined.
	podIndep := pod.DeepCopy()
	podIndep.Annotations[gang.AnnIndependentTasks] = "true"
	if g, err := cOn.gangValidateOptIn(context.Background(), podIndep, captureGangRawPodShape(podIndep), false); err != nil || g != nil {
		t.Fatalf("expected conflict decline when independent-tasks=true, got g=%v err=%v", g, err)
	}

	// Multi-network and TCPX declined.
	podMultiNet := pod.DeepCopy()
	podMultiNet.Annotations["networking.gke.io/interfaces"] = `[{"interfaceName":"eth0"},{"interfaceName":"eth1"}]`
	if g, err := cOn.gangValidateOptIn(context.Background(), podMultiNet, captureGangRawPodShape(podMultiNet), false); err != nil || g != nil {
		t.Fatalf("expected decline for multi-network pod, got g=%v err=%v", g, err)
	}
	podTCPX := pod.DeepCopy()
	podTCPX.Spec.Containers[0].Env = append(podTCPX.Spec.Containers[0].Env, corev1.EnvVar{Name: "NCCL_NET_PLUGIN", Value: "tcpxo"})
	if g, err := cOn.gangValidateOptIn(context.Background(), podTCPX, captureGangRawPodShape(podTCPX), false); err != nil || g != nil {
		t.Fatalf("expected decline for NCCL_NET_PLUGIN, got g=%v err=%v", g, err)
	}

	// gangConstrainRestoreTarget clears snapshot outside active cut generation and gates escalated Suspended pods.
	gctx := &gangAdmissionContext{
		spec: &gang.Spec{ID: "job-1", Namespace: "default", RootKind: "Job", RootName: "train", Size: 2, Index: 0},
		rec:  &gang.Record{ID: "job-1", Gen: 2, Phase: gang.PhaseRunning, Size: 2, Members: map[int]*gang.MemberRecord{0: {Index: 0, SnapshotID: "s0", SnapshotGen: 2}}},
	}
	rt, rb := "s0", "bkt"
	var warns []string
	if _, err := cOn.gangConstrainRestoreTarget(context.Background(), gctx, nil, nil, workload.Target{}, "", false, &rt, &rb, &warns); err != nil {
		t.Fatalf("unexpected error in Running: %v", err)
	}
	if rt != "" || rb != "" {
		t.Fatalf("expected restoreTarget cleared in Running, got %q/%q", rt, rb)
	}
	gctx.rec.Phase = gang.PhaseSuspended
	gctx.rec.EscalationSuspended = true
	rt = "s0"
	if _, err := cOn.gangConstrainRestoreTarget(context.Background(), gctx, nil, nil, workload.Target{}, "", false, &rt, &rb, &warns); err != nil {
		t.Fatalf("unexpected error in Suspended: %v", err)
	}
	if rt != "s0" || !gctx.addRestoreGate {
		t.Fatalf("expected restoreTarget kept and restore scheduling gate enabled, got rt=%q gate=%v", rt, gctx.addRestoreGate)
	}
}

func TestGangRPCAuthzMatrixAndDisownedPodAndLeaderlessTick(t *testing.T) {
	job, p0 := makeIndexedGangJobAndPod("default", "train", "job-2", 2, 0, "uid-0", "train-0-a", "node-0", "10.116.0.5", false)
	_, p1 := makeIndexedGangJobAndPod("default", "train", "job-2", 2, 1, "uid-1", "train-1-a", "node-1", "10.116.1.5", false)
	for i, p := range []*corev1.Pod{p0, p1} {
		p.Annotations["hibernaut.gke.io/injected"] = "true"
		p.Annotations[gang.AnnGangID] = "job-2"
		p.Annotations[gang.AnnGangIndex] = strconv.Itoa(i)
		p.Annotations[gang.AnnGangSize] = "2"
		p.Annotations[gang.AnnGangVIP] = "198.18.0." + strconv.Itoa(i+1)
		p.Annotations[gang.AnnGangGen] = "1"
		p.Annotations[workload.AnnotationMigrationName] = "job-train-" + strconv.Itoa(i)
	}
	sm0 := &unstructured.Unstructured{Object: map[string]any{
		"apiVersion": "hibernaut.gke.io/v1alpha1",
		"kind":       "Hibernaut",
		"metadata":   map[string]any{"name": "job-train-0", "namespace": "default"},
		"status":     map[string]any{"lastSnapshotID": "snap-real", "snapshotBucket": "bkt-a"},
	}}
	scheme := runtime.NewScheme()
	dyn := fake.NewSimpleDynamicClient(scheme, sm0)
	kube := k8sfake.NewSimpleClientset(job, p0, p1, makeTestNode("node-0", "10.116.0.0/24"), makeTestNode("node-1", "10.116.1.0/24"))
	c := newTestGangController(t, kube, dyn, nil, true)
	c.leaderElectionEnabled.Store(true)
	c.isLeader.Store(false) // Standby replica drives active RPCs and deadline ticks.

	spec := &gang.Spec{ID: "job-2", WKey: "default/train", Namespace: "default", RootKind: "Job", RootName: "train", Size: 2, SurvivorHold: true}
	_, _, _ = c.mutateGangRecord(context.Background(), "job-2", func(_ *gang.Record) (*gang.Record, bool, error) {
		r := gang.NewRecord(spec, gang.DefaultVIPCIDR, gang.ModeAuto, 60*time.Second, "fp", false, c.now())
		r.HoldTimeoutExplicit = true
		r.Members[0].PodUID = "uid-0"
		r.Members[0].PodName = "train-0-a"
		r.Members[1].PodUID = "uid-1"
		r.Members[1].PodName = "train-1-a"
		return r, true, nil
	})

	call := func(action, node string, payload any) (int, gang.RPCResponse) {
		raw, _ := json.Marshal(payload)
		var code int
		var resp gang.RPCResponse
		c.handleGangAgentAction(context.Background(), action, node, raw, func(sc int, r any, _ string, _ bool) {
			code = sc
			b, _ := json.Marshal(r)
			_ = json.Unmarshal(b, &resp)
		})
		return code, resp
	}

	// Wrong node -> 403.
	code, _ := call(internalauth.ActionGangReport, "node-1", gang.ReportRequest{
		PodNamespace: "default", PodName: "train-0-a", ExpectedPodUID: "uid-0",
		Gang: gang.ActionRef{ID: "job-2", Index: 0, Gen: 1}, State: gang.MemberReady,
	})
	if code != http.StatusForbidden {
		t.Fatalf("wrong node got %d, want 403", code)
	}

	// Wrong UID -> 403.
	code, _ = call(internalauth.ActionGangReport, "node-0", gang.ReportRequest{
		PodNamespace: "default", PodName: "train-0-a", ExpectedPodUID: "uid-wrong",
		Gang: gang.ActionRef{ID: "job-2", Index: 0, Gen: 1}, State: gang.MemberReady,
	})
	if code != http.StatusForbidden {
		t.Fatalf("wrong UID got %d, want 403", code)
	}

	// Both ready -> Running (extra forged podIP field in body is ignored; live Pod.Status.PodIP used).
	code, _ = call(internalauth.ActionGangReport, "node-0", map[string]any{
		"podNamespace": "default", "podName": "train-0-a", "expectedPodUID": "uid-0",
		"podIP": "1.2.3.4", "gang": map[string]any{"id": "job-2", "index": 0, "gen": 1}, "state": "ready",
	})
	if code != http.StatusOK {
		t.Fatalf("ready 0 got %d", code)
	}
	code, resp := call(internalauth.ActionGangReport, "node-1", gang.ReportRequest{
		PodNamespace: "default", PodName: "train-1-a", ExpectedPodUID: "uid-1",
		Gang: gang.ActionRef{ID: "job-2", Index: 1, Gen: 1}, State: gang.MemberReady,
	})
	if code != http.StatusOK || resp.Directive == nil || resp.Directive.Phase != gang.PhaseRunning || resp.Directive.Peers["0"].IP != "10.116.0.5" {
		t.Fatalf("ready 1 unexpected: code=%d resp=%+v", code, resp)
	}

	// Cut request -> Quiescing gen 2; stale gen 1 report -> 409 with directive.
	code, _ = call(internalauth.ActionGangCutRequest, "node-0", gang.CutRequest{
		PodNamespace: "default", PodName: "train-0-a", ExpectedPodUID: "uid-0",
		Gang: gang.ActionRef{ID: "job-2", Index: 0, Gen: 1}, Reason: "spot",
	})
	if code != http.StatusOK {
		t.Fatalf("cut request got %d", code)
	}
	code, resp = call(internalauth.ActionGangReport, "node-0", gang.ReportRequest{
		PodNamespace: "default", PodName: "train-0-a", ExpectedPodUID: "uid-0",
		Gang: gang.ActionRef{ID: "job-2", Index: 0, Gen: 1}, State: gang.MemberHeld,
	})
	if code != http.StatusConflict || resp.Directive == nil || resp.Directive.Gen != 2 {
		t.Fatalf("stale gen got code=%d resp=%+v, want 409 gen=2", code, resp)
	}

	// Advance CPU gang to Cutting.
	for i, name := range []string{"train-0-a", "train-1-a"} {
		call(internalauth.ActionGangReport, "node-"+strconv.Itoa(i), gang.ReportRequest{
			PodNamespace: "default", PodName: name, ExpectedPodUID: "uid-" + strconv.Itoa(i),
			Gang: gang.ActionRef{ID: "job-2", Index: i, Gen: 2}, State: gang.MemberHeld,
		})
	}
	for i, name := range []string{"train-0-a", "train-1-a"} {
		call(internalauth.ActionGangReport, "node-"+strconv.Itoa(i), gang.ReportRequest{
			PodNamespace: "default", PodName: name, ExpectedPodUID: "uid-" + strconv.Itoa(i),
			Gang: gang.ActionRef{ID: "job-2", Index: i, Gen: 2}, State: gang.MemberAligned,
		})
	}

	// Drain async directive fan-out before mutating p0 because k8sfake does not enforce
	// resourceVersion conflicts on concurrent Pod updates.
	c.waitGangFanOut(context.Background())

	// Disown p0 (strip OwnerReferences + set disowned-on-preemption=true), matching disownPodMetadataOnly.
	live0, _ := kube.CoreV1().Pods("default").Get(context.Background(), "train-0-a", metav1.GetOptions{})
	live0.OwnerReferences = nil
	live0.Annotations[workload.AnnotationDisownedOnPreemption] = "true"
	_, _ = kube.CoreV1().Pods("default").Update(context.Background(), live0, metav1.UpdateOptions{})

	// Disowned pod sending wrong snapshotId -> 403.
	code, _ = call(internalauth.ActionGangReport, "node-0", gang.ReportRequest{
		PodNamespace: "default", PodName: "train-0-a", ExpectedPodUID: "uid-0",
		Gang: gang.ActionRef{ID: "job-2", Index: 0, Gen: 2}, State: gang.MemberCommitted, SnapshotID: "snap-forged",
	})
	if code != http.StatusForbidden {
		t.Fatalf("forged snapshotId got %d, want 403", code)
	}

	// Disowned pod sending non-committed/failed state -> 403.
	code, _ = call(internalauth.ActionGangReport, "node-0", gang.ReportRequest{
		PodNamespace: "default", PodName: "train-0-a", ExpectedPodUID: "uid-0",
		Gang: gang.ActionRef{ID: "job-2", Index: 0, Gen: 2}, State: gang.MemberReady,
	})
	if code != http.StatusForbidden {
		t.Fatalf("disowned ready got %d, want 403", code)
	}

	// Disowned pod sending verified snapshotId -> 200 and HoldM1.
	code, resp = call(internalauth.ActionGangReport, "node-0", gang.ReportRequest{
		PodNamespace: "default", PodName: "train-0-a", ExpectedPodUID: "uid-0",
		Gang: gang.ActionRef{ID: "job-2", Index: 0, Gen: 2}, State: gang.MemberCommitted, SnapshotID: "snap-real",
	})
	if code != http.StatusOK || resp.Directive.Phase != gang.PhaseHoldM1 {
		t.Fatalf("disowned committed got code=%d resp=%+v, want 200 HoldM1", code, resp)
	}

	// Standby replica executes hold deadline escalation tick (no leader lease required).
	c.nowFn = func() time.Time { return time.Unix(1700000000, 0).Add(90 * time.Second) }
	c.runGangTickOnce(context.Background())
	rec, _ := c.getGangRecord(context.Background(), "job-2")
	if rec.Phase != gang.PhaseEscalating {
		t.Fatalf("expected standby tick to escalate HoldM1 -> Escalating, got %s", rec.Phase)
	}
}

func TestGangRPCDisownedLateMemberCommittedIdempotent(t *testing.T) {
	cases := []struct {
		name         string
		phase        gang.Phase
		recGen       uint64
		reqGen       uint64
		memberState  gang.MemberState
		memberUID    string
		memberSnapID string
		crLastSnapID string
		reqSnapID    string
		reqState     gang.MemberState
		wantCode     int
	}{
		{
			name:  "holdm1_matching_committed_returns_200",
			phase: gang.PhaseHoldM1, recGen: 2, reqGen: 2,
			memberState: gang.MemberCommitted, memberUID: "uid-0",
			memberSnapID: "snap-real", crLastSnapID: "snap-real", reqSnapID: "snap-real",
			reqState: gang.MemberCommitted, wantCode: http.StatusOK,
		},
		{
			name:  "suspended_matching_committed_returns_200",
			phase: gang.PhaseSuspended, recGen: 2, reqGen: 2,
			memberState: gang.MemberCommitted, memberUID: "uid-0",
			memberSnapID: "snap-real", crLastSnapID: "snap-real", reqSnapID: " snap-real ",
			reqState: gang.MemberCommitted, wantCode: http.StatusOK,
		},
		{
			name:  "holdm1_empty_member_snapshot_returns_200",
			phase: gang.PhaseHoldM1, recGen: 2, reqGen: 2,
			memberState: gang.MemberCommitted, memberUID: "uid-0",
			memberSnapID: "", crLastSnapID: "snap-real", reqSnapID: "snap-real",
			reqState: gang.MemberCommitted, wantCode: http.StatusOK,
		},
		{
			name:  "holdm1_member_not_committed_plugged_returns_403",
			phase: gang.PhaseHoldM1, recGen: 2, reqGen: 2,
			memberState: gang.MemberPlugged, memberUID: "uid-0",
			memberSnapID: "snap-real", crLastSnapID: "snap-real", reqSnapID: "snap-real",
			reqState: gang.MemberCommitted, wantCode: http.StatusForbidden,
		},
		{
			name:  "suspended_member_restored_returns_403",
			phase: gang.PhaseSuspended, recGen: 2, reqGen: 2,
			memberState: gang.MemberRestored, memberUID: "uid-0",
			memberSnapID: "snap-real", crLastSnapID: "snap-real", reqSnapID: "snap-real",
			reqState: gang.MemberCommitted, wantCode: http.StatusForbidden,
		},
		{
			name:  "holdm1_wrong_member_uid_returns_403",
			phase: gang.PhaseHoldM1, recGen: 2, reqGen: 2,
			memberState: gang.MemberCommitted, memberUID: "uid-other",
			memberSnapID: "snap-real", crLastSnapID: "snap-real", reqSnapID: "snap-real",
			reqState: gang.MemberCommitted, wantCode: http.StatusForbidden,
		},
		{
			name:  "holdm1_snapshot_mismatch_against_cr_returns_403",
			phase: gang.PhaseHoldM1, recGen: 2, reqGen: 2,
			memberState: gang.MemberCommitted, memberUID: "uid-0",
			memberSnapID: "snap-real", crLastSnapID: "snap-real", reqSnapID: "snap-other",
			reqState: gang.MemberCommitted, wantCode: http.StatusForbidden,
		},
		{
			name:  "suspended_snapshot_mismatch_against_member_returns_403",
			phase: gang.PhaseSuspended, recGen: 2, reqGen: 2,
			memberState: gang.MemberCommitted, memberUID: "uid-0",
			memberSnapID: "snap-real", crLastSnapID: "snap-other", reqSnapID: "snap-other",
			reqState: gang.MemberCommitted, wantCode: http.StatusForbidden,
		},
		{
			name:  "holdm1_member_failed_still_returns_403",
			phase: gang.PhaseHoldM1, recGen: 2, reqGen: 2,
			memberState: gang.MemberCommitted, memberUID: "uid-0",
			memberSnapID: "snap-real", crLastSnapID: "snap-real", reqSnapID: "",
			reqState: gang.MemberFailed, wantCode: http.StatusForbidden,
		},
		{
			name:  "running_phase_returns_403",
			phase: gang.PhaseRunning, recGen: 2, reqGen: 2,
			memberState: gang.MemberCommitted, memberUID: "uid-0",
			memberSnapID: "snap-real", crLastSnapID: "snap-real", reqSnapID: "snap-real",
			reqState: gang.MemberCommitted, wantCode: http.StatusForbidden,
		},
		{
			name:  "stale_gen_returns_409",
			phase: gang.PhaseHoldM1, recGen: 2, reqGen: 1,
			memberState: gang.MemberCommitted, memberUID: "uid-0",
			memberSnapID: "snap-real", crLastSnapID: "snap-real", reqSnapID: "snap-real",
			reqState: gang.MemberCommitted, wantCode: http.StatusConflict,
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			ctx := context.Background()
			job, p0 := makeIndexedGangJobAndPod("default", "train", "job-late", 2, 0, "uid-0", "train-0-a", "node-0", "10.116.0.5", false)
			p0.OwnerReferences = nil
			p0.Annotations["hibernaut.gke.io/injected"] = "true"
			p0.Annotations[gang.AnnGangID] = "job-late"
			p0.Annotations[gang.AnnGangIndex] = "0"
			p0.Annotations[gang.AnnGangSize] = "2"
			p0.Annotations[gang.AnnGangVIP] = "198.18.0.1"
			p0.Annotations[gang.AnnGangGen] = strconv.FormatUint(tc.recGen, 10)
			p0.Annotations[workload.AnnotationMigrationName] = "job-train-0"
			p0.Annotations[workload.AnnotationDisownedOnPreemption] = "true"

			sm0 := &unstructured.Unstructured{Object: map[string]any{
				"apiVersion": "hibernaut.gke.io/v1alpha1",
				"kind":       "Hibernaut",
				"metadata":   map[string]any{"name": "job-train-0", "namespace": "default"},
				"status":     map[string]any{"lastSnapshotID": tc.crLastSnapID, "snapshotBucket": "bkt-a"},
			}}
			dyn := fake.NewSimpleDynamicClient(runtime.NewScheme(), sm0)
			kube := k8sfake.NewSimpleClientset(job, p0, makeTestNode("node-0", "10.116.0.0/24"))
			c := newTestGangController(t, kube, dyn, nil, true)

			spec := &gang.Spec{ID: "job-late", WKey: "default/train", Namespace: "default", RootKind: "Job", RootName: "train", Size: 2, SurvivorHold: true}
			_, _, err := c.mutateGangRecord(ctx, "job-late", func(_ *gang.Record) (*gang.Record, bool, error) {
				r := gang.NewRecord(spec, gang.DefaultVIPCIDR, gang.ModeAuto, 60*time.Second, "fp", false, c.now())
				r.Gen = tc.recGen
				r.Phase = tc.phase
				r.Members[0].PodUID = tc.memberUID
				r.Members[0].PodName = "train-0-a"
				r.Members[0].State = tc.memberState
				r.Members[0].SnapshotID = tc.memberSnapID
				return r, true, nil
			})
			if err != nil {
				t.Fatalf("seed gang record: %v", err)
			}
			beforeRec, err := c.getGangRecord(ctx, "job-late")
			if err != nil {
				t.Fatalf("get gang record before: %v", err)
			}
			beforeDir, err := gang.DirectiveFor(beforeRec, 0)
			if err != nil {
				t.Fatalf("directive before: %v", err)
			}

			raw, _ := json.Marshal(gang.ReportRequest{
				PodNamespace:   "default",
				PodName:        "train-0-a",
				ExpectedPodUID: "uid-0",
				Gang:           gang.ActionRef{ID: "job-late", Index: 0, Gen: tc.reqGen},
				State:          tc.reqState,
				SnapshotID:     tc.reqSnapID,
			})
			var code int
			var resp gang.RPCResponse
			c.handleGangAgentAction(ctx, internalauth.ActionGangReport, "node-0", raw, func(sc int, r any, _ string, _ bool) {
				code = sc
				b, _ := json.Marshal(r)
				_ = json.Unmarshal(b, &resp)
			})
			if code != tc.wantCode {
				t.Fatalf("got code=%d resp=%+v, want %d", code, resp, tc.wantCode)
			}
			afterRec, err := c.getGangRecord(ctx, "job-late")
			if err != nil {
				t.Fatalf("get gang record after: %v", err)
			}
			afterDir, err := gang.DirectiveFor(afterRec, 0)
			if err != nil {
				t.Fatalf("directive after: %v", err)
			}
			if afterDir.Rev != beforeDir.Rev || afterRec.Phase != beforeRec.Phase {
				t.Fatalf("expected no mutation, before=(phase=%s rev=%d) after=(phase=%s rev=%d)", beforeRec.Phase, beforeDir.Rev, afterRec.Phase, afterDir.Rev)
			}
			if tc.wantCode == http.StatusOK {
				if !resp.OK || resp.Error != "" || resp.Directive == nil || resp.Directive.Phase != tc.phase || resp.Directive.Gen != tc.recGen {
					t.Fatalf("unexpected 200 response: %+v", resp)
				}
			}
		})
	}
}

func TestGangCrossClusterHydrationAndGCPin(t *testing.T) {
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
		if strings.Contains(r.URL.Path, "/o/") {
			name := r.URL.Path[strings.Index(r.URL.Path, "/o/")+3:]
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
		var items []map[string]any
		for k := range objs {
			items = append(items, map[string]any{"name": k})
		}
		_ = json.NewEncoder(w).Encode(map[string]any{"items": items})
	}))
	defer srv.Close()

	key := []byte("0123456789abcdef0123456789abcdef")
	gcs := newTestGCSClientForController(t, srv.URL, "bkt-a")
	gcs.ManifestHMACKey = key
	gcs.RequireSignedManifests = true
	kube := k8sfake.NewSimpleClientset()
	cB := newTestGangController(t, kube, nil, gcs, true)
	cB.gang.clusterID = "cluster-b"
	spec := &gang.Spec{ID: "job-b", WKey: "default/mk", Namespace: "default", RootKind: "Job", RootName: "mk", Size: 2, SurvivorHold: true}

	st := gcsstore.GangState{
		WKey:            "default/mk",
		Namespace:       "default",
		RootKind:        "Job",
		RootName:        "mk",
		Gen:             4,
		Target:          99,
		Size:            2,
		VIPCIDR:         gang.DefaultVIPCIDR,
		SpecFingerprint: "fp-match",
		Complete:        true,
		Members: []gcsstore.GangStateMember{
			{Index: 0, LogicalKey: cB.gangMemberLogicalKey(spec, 0), SnapshotID: "s-0", Bucket: "bkt-a"},
			{Index: 1, LogicalKey: cB.gangMemberLogicalKey(spec, 1), SnapshotID: "s-1", Bucket: "bkt-a"},
		},
		UpdatedAtUnix: cB.now().Unix(),
	}
	if err := gcs.SaveGangStateCAS(context.Background(), st, "0"); err != nil {
		t.Fatal(err)
	}

	// Pin blocks snapshot deletion.
	pinned, err := cB.isSnapshotPinnedByGangManifest(context.Background(), "s-0")
	if err != nil || !pinned {
		t.Fatalf("expected s-0 pinned, got pinned=%v err=%v", pinned, err)
	}

	// Fingerprint mismatch skips hydration without transient error.
	if rec, _, _, _, _, hErr := cB.hydrateGangFromBucket(context.Background(), nil, spec, gang.ModeAuto, gang.DefaultHoldTimeout, "fp-other", false); hErr != nil || rec != nil {
		t.Fatalf("expected nil record on specFingerprint mismatch, got rec=%v err=%v", rec, hErr)
	}

	// Matching fingerprint hydrates Suspended record and claims lease.
	rec, _, _, _, _, hErr := cB.hydrateGangFromBucket(context.Background(), nil, spec, gang.ModeAuto, gang.DefaultHoldTimeout, "fp-match", false)
	if hErr != nil || rec == nil || rec.Phase != gang.PhaseSuspended || rec.Gen != 4 || rec.Members[1].SnapshotID != "s-1" {
		t.Fatalf("unexpected hydrated record: %+v err=%v", rec, hErr)
	}

	// Cluster A refuses to tombstone while cluster B holds active unexpired claim.
	cA := newTestGangController(t, kube, nil, gcs, true)
	cA.gang.clusterID = "cluster-a"
	if err := cA.tombstoneGangManifest(context.Background(), gcs, rec, cA.now()); err != nil {
		t.Fatal(err)
	}
	loaded, _, _, err := gcs.LoadGangState(context.Background(), "default/mk")
	if err != nil || loaded.Tombstone {
		t.Fatalf("expected active claim to block tombstone, loaded=%+v err=%v", loaded, err)
	}

	// Cluster B (claim owner) succeeds tombstoning.
	if err := cB.tombstoneGangManifest(context.Background(), gcs, rec, cB.now()); err != nil {
		t.Fatal(err)
	}
	loaded, _, _, _ = gcs.LoadGangState(context.Background(), "default/mk")
	if !loaded.Tombstone {
		t.Fatalf("expected claim owner tombstone to succeed")
	}
}

func applyGangTestJSONPatch(t *testing.T, base *corev1.Pod, patchBytes []byte) *corev1.Pod {
	t.Helper()
	raw, err := json.Marshal(base)
	if err != nil {
		t.Fatal(err)
	}
	var doc map[string]any
	if err := json.Unmarshal(raw, &doc); err != nil {
		t.Fatal(err)
	}
	var ops []struct {
		Op    string `json:"op"`
		Path  string `json:"path"`
		Value any    `json:"value"`
	}
	if err := json.Unmarshal(patchBytes, &ops); err != nil {
		t.Fatal(err)
	}
	for _, op := range ops {
		parts := strings.Split(strings.TrimPrefix(op.Path, "/"), "/")
		cur := doc
		for _, p := range parts[:len(parts)-1] {
			p = strings.ReplaceAll(strings.ReplaceAll(p, "~1", "/"), "~0", "~")
			next, ok := cur[p].(map[string]any)
			if !ok {
				next = make(map[string]any)
				cur[p] = next
			}
			cur = next
		}
		leaf := strings.ReplaceAll(strings.ReplaceAll(parts[len(parts)-1], "~1", "/"), "~0", "~")
		switch op.Op {
		case "add":
			cur[leaf] = op.Value
		case "replace":
			if _, exists := cur[leaf]; !exists {
				t.Fatalf("JSON patch replace target %q does not exist", op.Path)
			}
			cur[leaf] = op.Value
		case "remove":
			delete(cur, leaf)
		default:
			t.Fatalf("unsupported patch op %q", op.Op)
		}
	}
	outBytes, err := json.Marshal(doc)
	if err != nil {
		t.Fatal(err)
	}
	var out corev1.Pod
	if err := json.Unmarshal(outBytes, &out); err != nil {
		t.Fatal(err)
	}
	return &out
}

func TestGangAdmissionPass2ReinvocationGraceAndLDPreload(t *testing.T) {
	job, pod := makeIndexedGangJobAndPod("default", "train", "job-p2", 2, 0, "", "train-0-a", "", "", true)
	pod.Spec.TerminationGracePeriodSeconds = ptr.To(int64(600))
	pod.Spec.Containers[0].Env = []corev1.EnvVar{
		{Name: "NCCL_SOCKET_IFNAME", Value: "eth0"},
		{Name: "LD_PRELOAD", ValueFrom: &corev1.EnvVarSource{FieldRef: &corev1.ObjectFieldSelector{FieldPath: "metadata.name"}}},
	}
	kube := k8sfake.NewSimpleClientset(job, makeTestNode("n1", "10.116.0.0/24"))
	dyn := fake.NewSimpleDynamicClient(runtime.NewScheme())
	c := newTestGangController(t, kube, dyn, nil, true)
	c.prestopHMACKey = []byte("0123456789abcdef0123456789abcdef")

	raw1, _ := json.Marshal(pod)
	resp1 := c.mutatePod(context.Background(), &admissionv1.AdmissionRequest{
		UID:       "req-uid-must-not-be-stored",
		Operation: admissionv1.Create,
		Namespace: "default",
		Object:    runtime.RawExtension{Raw: raw1},
	})
	if !resp1.Allowed || len(resp1.Patch) == 0 {
		t.Fatalf("pass 1 failed: %+v", resp1)
	}
	mut1 := applyGangTestJSONPatch(t, pod, resp1.Patch)
	if mut1.Spec.TerminationGracePeriodSeconds == nil || *mut1.Spec.TerminationGracePeriodSeconds != 600 {
		t.Fatalf("expected grace 600 preserved, got %v", mut1.Spec.TerminationGracePeriodSeconds)
	}
	for _, e := range mut1.Spec.Containers[0].Env {
		if e.Name == "LD_PRELOAD" && e.ValueFrom != nil {
			t.Fatalf("expected LD_PRELOAD ValueFrom cleared, got %+v", e)
		}
	}
	rec1, err := c.getGangRecord(context.Background(), "job-p2")
	if err != nil || rec1 == nil {
		t.Fatalf("missing gang record after pass 1: %+v err=%v", rec1, err)
	}
	if rec1.Members[0].PodUID != "" {
		t.Fatalf("must never store admission request UID, got %q", rec1.Members[0].PodUID)
	}

	// Pass 2 reinvocation with the Pass-1 mutated Pod must not bypass, double-admit, or duplicate spec entries.
	raw2, _ := json.Marshal(mut1)
	resp2 := c.mutatePod(context.Background(), &admissionv1.AdmissionRequest{
		UID:       "req-uid-pass-2",
		Operation: admissionv1.Create,
		Namespace: "default",
		Object:    runtime.RawExtension{Raw: raw2},
	})
	if !resp2.Allowed || len(resp2.Patch) == 0 {
		t.Fatalf("pass 2 failed: %+v", resp2)
	}
	mut2 := applyGangTestJSONPatch(t, mut1, resp2.Patch)
	if mut2.Annotations[workload.AnnotationBypassed] == "true" || mut2.Annotations[gang.AnnGangID] != "job-p2" {
		t.Fatalf("pass 2 unexpectedly bypassed: anns=%v", mut2.Annotations)
	}
	spec1 := mut1.Spec.DeepCopy()
	spec2 := mut2.Spec.DeepCopy()
	normSpec := func(s *corev1.PodSpec) {
		sort.Slice(s.Volumes, func(i, j int) bool { return s.Volumes[i].Name < s.Volumes[j].Name })
		sort.Slice(s.Containers[0].Env, func(i, j int) bool { return s.Containers[0].Env[i].Name < s.Containers[0].Env[j].Name })
		sort.Slice(s.Containers[0].VolumeMounts, func(i, j int) bool {
			return s.Containers[0].VolumeMounts[i].Name < s.Containers[0].VolumeMounts[j].Name
		})
		if s.Containers[0].Lifecycle != nil && s.Containers[0].Lifecycle.PreStop != nil && s.Containers[0].Lifecycle.PreStop.HTTPGet != nil {
			for i := range s.Containers[0].Lifecycle.PreStop.HTTPGet.HTTPHeaders {
				h := &s.Containers[0].Lifecycle.PreStop.HTTPGet.HTTPHeaders[i]
				if h.Name == "X-Hibernaut-Prestop-Token" && h.Value != "" {
					h.Value = "<redacted-nonce-token>"
				}
			}
		}
	}
	normSpec(spec1)
	normSpec(spec2)
	if !reflect.DeepEqual(spec1, spec2) {
		b1, _ := json.Marshal(spec1)
		b2, _ := json.Marshal(spec2)
		t.Fatalf("pass 2 Spec drifted:\npass1=%s\npass2=%s", b1, b2)
	}
	rec2, _ := c.getGangRecord(context.Background(), "job-p2")
	if rec2.Rev != rec1.Rev {
		t.Fatalf("pass 2 re-ran EventAdmit: rev %d -> %d", rec1.Rev, rec2.Rev)
	}

	// Pass 2 bypass unwind (late webhook sets hostNetwork) strips gang annotations and VIP hostAliases.
	bypassIn := mut1.DeepCopy()
	bypassIn.Spec.HostNetwork = true
	rawBypass, _ := json.Marshal(bypassIn)
	respBypass := c.mutatePod(context.Background(), &admissionv1.AdmissionRequest{
		Operation: admissionv1.Create,
		Namespace: "default",
		Object:    runtime.RawExtension{Raw: rawBypass},
	})
	mutBypass := applyGangTestJSONPatch(t, bypassIn, respBypass.Patch)
	if mutBypass.Annotations[workload.AnnotationBypassed] != "true" || mutBypass.Annotations[gang.AnnGangID] != "" || len(mutBypass.Spec.HostAliases) != 0 {
		t.Fatalf("pass 2 bypass failed to unwind gang mutations: anns=%v aliases=%v", mutBypass.Annotations, mutBypass.Spec.HostAliases)
	}
	for _, e := range mutBypass.Spec.Containers[0].Env {
		if _, isTransport := gangTransportDefaultValue(e.Name); isTransport && e.Value != "eth0" {
			t.Fatalf("pass 2 bypass leaked gang transport env %s=%q", e.Name, e.Value)
		}
	}
	if mutBypass.Annotations[annGangOrigEnv] != "" {
		t.Fatalf("pass 2 bypass leaked %s", annGangOrigEnv)
	}

	// Pass-2 reinvocation with a user-supplied NCCL_SOCKET_IFNAME=eth0 preserves specFP and restores eth0 on bypass.
	origPod := pod.DeepCopy()
	origPod.Spec.Containers[0].Env = append(origPod.Spec.Containers[0].Env, corev1.EnvVar{Name: "NCCL_SOCKET_IFNAME", Value: "eth0"})
	wantFP := workload.ComputePodSpecFingerprint(workload.KindJob, &origPod.Spec)
	rawOrig, _ := json.Marshal(origPod)
	respOrig1 := c.mutatePod(context.Background(), &admissionv1.AdmissionRequest{
		UID:       "req-orig-1",
		Operation: admissionv1.Create,
		Namespace: "default",
		Object:    runtime.RawExtension{Raw: rawOrig},
	})
	mutOrig1 := applyGangTestJSONPatch(t, origPod, respOrig1.Patch)
	stripped := mutOrig1.DeepCopy()
	c.stripPass1GangSpecMutations(stripped)
	stripPass1HibernautSpecMutations(stripped, false)
	if gotFP := workload.ComputePodSpecFingerprint(workload.KindJob, &stripped.Spec); gotFP != wantFP {
		t.Fatalf("pass-2 stripped specFP mismatch: got %q want %q", gotFP, wantFP)
	}
	var gotIF string
	for _, e := range stripped.Spec.Containers[0].Env {
		if e.Name == "NCCL_SOCKET_IFNAME" {
			gotIF = e.Value
		}
	}
	if gotIF != "eth0" {
		t.Fatalf("expected user NCCL_SOCKET_IFNAME=eth0 restored on pass-2 strip, got %q", gotIF)
	}

	// respondCPUOnlyAdmissionBypass unwinds gang hostAliases, schedulingGates, and transport envs.
	cpuBypassOrig := mut1.DeepCopy()
	cpuBypassOrig.Spec.SchedulingGates = []corev1.PodSchedulingGate{{Name: gang.SchedulingGateRestore}}
	cpuBypassIn := cpuBypassOrig.DeepCopy()
	rawShape := captureGangRawPodShape(cpuBypassIn)
	c.stripPass1GangSpecMutations(cpuBypassIn)
	stripPass1HibernautSpecMutations(cpuBypassIn, false)
	cpuResp := c.respondCPUOnlyAdmissionBypass(context.Background(), cpuBypassIn, "default", workload.Target{}, true, true, rawShape, false, "cpu-unsupported")
	mutCPUBypass := applyGangTestJSONPatch(t, cpuBypassOrig, cpuResp.Patch)
	if len(mutCPUBypass.Spec.HostAliases) != 0 || len(mutCPUBypass.Spec.SchedulingGates) != 0 {
		t.Fatalf("CPU-only bypass failed to unwind aliases/gates: aliases=%v gates=%v", mutCPUBypass.Spec.HostAliases, mutCPUBypass.Spec.SchedulingGates)
	}
	var cpuIF string
	for _, e := range mutCPUBypass.Spec.Containers[0].Env {
		if e.Name == "NCCL_SOCKET_IFNAME" {
			cpuIF = e.Value
			continue
		}
		if _, isTransport := gangTransportDefaultValue(e.Name); isTransport {
			t.Fatalf("CPU-only bypass leaked gang transport env %s=%q", e.Name, e.Value)
		}
	}
	if cpuIF != "eth0" {
		t.Fatalf("CPU-only bypass expected user NCCL_SOCKET_IFNAME=eth0 restored, got %q", cpuIF)
	}
}

func TestGangAdmissionEmptyUIDReplacementBypassDeferralAndTransientDeny(t *testing.T) {
	job, pod0 := makeIndexedGangJobAndPod("default", "train", "job-rep", 2, 0, "", "train-0-new", "", "", true)
	job.Spec.Template.Labels = map[string]string{
		labelEnabled:                        "true",
		workload.LabelKueueMultiKueueOrigin: "mgr",
	}
	deadPod := &corev1.Pod{
		ObjectMeta: metav1.ObjectMeta{Name: "train-0-old", Namespace: "default", UID: "uid-old"},
		Status:     corev1.PodStatus{Phase: corev1.PodFailed},
	}
	livePod := &corev1.Pod{
		ObjectMeta: metav1.ObjectMeta{Name: "train-1-old", Namespace: "default", UID: "uid-1"},
		Status:     corev1.PodStatus{Phase: corev1.PodRunning},
	}
	kube := k8sfake.NewSimpleClientset(job, deadPod, livePod, makeTestNode("n1", "10.116.0.0/24"))
	dyn := fake.NewSimpleDynamicClient(runtime.NewScheme())
	c := newTestGangController(t, kube, dyn, nil, true)
	now := c.now()
	_, _, err := c.mutateGangRecord(context.Background(), "job-rep", func(_ *gang.Record) (*gang.Record, bool, error) {
		r := gang.NewRecord(&gang.Spec{ID: "job-rep", WKey: "default/train", Namespace: "default", RootKind: "Job", RootName: "train", Size: 2, SurvivorHold: true}, gang.DefaultVIPCIDR, gang.ModeAuto, gang.DefaultHoldTimeout, "fp", true, now)
		gang.Advance(r, gang.Event{Kind: gang.EventReport, Index: 0, Gen: 1, PodUID: "uid-old", PodName: "train-0-old", PodIP: "10.116.0.1", State: gang.MemberReady}, now)
		gang.Advance(r, gang.Event{Kind: gang.EventReport, Index: 1, Gen: 1, PodUID: "uid-1", PodName: "train-1-old", PodIP: "10.116.0.2", State: gang.MemberReady}, now)
		return r, true, nil
	})
	if err != nil {
		t.Fatal(err)
	}

	// Empty-UID replacement for failed slot 0 resets Running -> Forming without storing a fake UID.
	gctx, vErr := c.gangValidateOptIn(context.Background(), pod0.DeepCopy(), captureGangRawPodShape(pod0), false)
	if vErr != nil || gctx == nil || !gctx.crossCluster {
		t.Fatalf("expected valid crossCluster gangCtx via template label, got gctx=%+v err=%v", gctx, vErr)
	}
	if err := c.gangCommitAdmit(context.Background(), gctx, pod0.DeepCopy(), false, false); err != nil {
		t.Fatalf("gangCommitAdmit failed: %v", err)
	}
	updated, _ := c.getGangRecord(context.Background(), "job-rep")
	if updated.Phase != gang.PhaseForming || updated.Gen != 2 || updated.Members[0].PodUID != "" {
		t.Fatalf("expected reset to Forming gen 2 with empty UID, got phase=%s gen=%d m0=%+v", updated.Phase, updated.Gen, updated.Members[0])
	}

	// Downstream CPU-only static bypass leaves ConfigMap untouched (no premature gangCommitAdmit).
	jobCPU, podCPU := makeIndexedGangJobAndPod("default", "cpu-job", "job-cpu", 2, 0, "", "cpu-0", "", "", false)
	kube2 := k8sfake.NewSimpleClientset(jobCPU)
	cCPU := newTestGangController(t, kube2, fake.NewSimpleDynamicClient(runtime.NewScheme()), nil, true)
	rawCPU, _ := json.Marshal(podCPU)
	respCPU := cCPU.mutatePod(context.Background(), &admissionv1.AdmissionRequest{
		Operation: admissionv1.Create,
		Namespace: "default",
		Object:    runtime.RawExtension{Raw: rawCPU},
	})
	if !respCPU.Allowed {
		t.Fatalf("expected CPU-only bypass allowed, got %+v", respCPU)
	}
	if recCPU, _ := cCPU.getGangRecord(context.Background(), "job-cpu"); recCPU != nil {
		t.Fatalf("expected no gang ConfigMap written when bypassed, got %+v", recCPU)
	}

	// Transient Job resolver error denies admission retryably instead of creating a mixed gang.
	kubeErr := k8sfake.NewSimpleClientset()
	kubeErr.PrependReactor("get", "jobs", func(_ k8stesting.Action) (bool, runtime.Object, error) {
		return true, nil, errors.New("apiserver timeout")
	})
	cErr := newTestGangController(t, kubeErr, fake.NewSimpleDynamicClient(runtime.NewScheme()), nil, true)
	raw0, _ := json.Marshal(pod0)
	respErr := cErr.mutatePod(context.Background(), &admissionv1.AdmissionRequest{
		Operation: admissionv1.Create,
		Namespace: "default",
		Object:    runtime.RawExtension{Raw: raw0},
	})
	if respErr.Allowed {
		t.Fatalf("expected transient resolver error to deny admission")
	}

	// Incomplete fresh cross-cluster manifest denies admission instead of fabricating pending:gang-*.
	var srvMu sync.Mutex
	var rawManifest []byte
	var casCalls int
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		srvMu.Lock()
		defer srvMu.Unlock()
		if r.Method == http.MethodPost {
			casCalls++
			if casCalls == 1 {
				// Simulate concurrent claim by cluster-c between load and CAS write.
				var cur gcsstore.GangState
				_ = json.Unmarshal(rawManifest, &cur)
				cur.Claim = &gcsstore.GangStateClaim{ClusterID: "cluster-c", ClaimExpiresUnix: now.Add(time.Hour).Unix()}
				rawManifest, _ = json.Marshal(cur)
				http.Error(w, "conflict", http.StatusPreconditionFailed)
				return
			}
			t.Errorf("unexpected second CAS write after cluster-c claimed manifest")
			http.Error(w, "unexpected", http.StatusInternalServerError)
			return
		}
		if strings.Contains(r.URL.Path, "/o/") {
			if r.URL.Query().Get("alt") == "media" {
				_, _ = w.Write(rawManifest)
				return
			}
			_ = json.NewEncoder(w).Encode(map[string]any{"name": "obj", "generation": strconv.Itoa(casCalls + 1), "size": strconv.Itoa(len(rawManifest))})
			return
		}
		http.NotFound(w, r)
	}))
	defer srv.Close()
	gcs := newTestGCSClientForController(t, srv.URL, "bkt")
	cHyd := newTestGangController(t, kube, dyn, gcs, true)
	spec := &gang.Spec{ID: "job-h", WKey: "default/h", Namespace: "default", RootKind: "Job", RootName: "h", Size: 2, SurvivorHold: true}
	rawManifest, _ = json.Marshal(gcsstore.GangState{
		SchemaVersion: gcsstore.GangStateSchemaVersion,
		WKey:          "default/h",
		Namespace:     "default",
		Gen:           3,
		Size:          2,
		VIPCIDR:       gang.DefaultVIPCIDR,
		Complete:      false,
		UpdatedAtUnix: now.Unix(),
	})
	if _, pSnap, _, _, _, hErr := cHyd.hydrateGangFromBucket(context.Background(), nil, spec, gang.ModeAuto, gang.DefaultHoldTimeout, "", false); hErr == nil || pSnap != "" {
		t.Fatalf("expected retryable error and empty pendingSnapID for fresh incomplete manifest, got pSnap=%q err=%v", pSnap, hErr)
	}

	// Claim CAS retry resets claimed=false when another cluster wins the race.
	rawManifest, _ = json.Marshal(gcsstore.GangState{
		SchemaVersion: gcsstore.GangStateSchemaVersion,
		WKey:          "default/h",
		Namespace:     "default",
		Gen:           3,
		Size:          2,
		VIPCIDR:       gang.DefaultVIPCIDR,
		Complete:      true,
		Members: []gcsstore.GangStateMember{
			{Index: 0, LogicalKey: cHyd.gangMemberLogicalKey(spec, 0), SnapshotID: "s0", Bucket: "bkt"},
			{Index: 1, LogicalKey: cHyd.gangMemberLogicalKey(spec, 1), SnapshotID: "s1", Bucket: "bkt"},
		},
		UpdatedAtUnix: now.Unix(),
	})
	recHyd, _, _, _, _, hErr := cHyd.hydrateGangFromBucket(context.Background(), nil, spec, gang.ModeAuto, gang.DefaultHoldTimeout, "", false)
	var retryErr *gangRetryableAdmissionError
	if recHyd != nil || !errors.As(hErr, &retryErr) {
		t.Fatalf("expected retryable 503 error (no cold start) after CAS claim loss, got rec=%+v err=%v", recHyd, hErr)
	}
	if reason, code := gangAdmissionErrorStatus(hErr); code != http.StatusServiceUnavailable || reason != metav1.StatusReasonServiceUnavailable {
		t.Fatalf("expected 503 ServiceUnavailable status, got code=%d reason=%s", code, reason)
	}
}

func TestGangRPCBackstopsTickReconcileClusterIDAndPinnedDeleteRetry(t *testing.T) {
	// effectiveGangClusterID gets or creates hibernaut-gang-state-0, fails closed on
	// transient errors and empty UID, ignores CLUSTER_NAME and pod-name fallbacks, and
	// caches the shard-0 UID once recovered.
	t.Setenv("CLUSTER_NAME", "must-not-be-used")
	mode := "get-err"
	kube := k8sfake.NewSimpleClientset()
	kube.PrependReactor("get", "configmaps", func(action k8stesting.Action) (bool, runtime.Object, error) {
		ga, ok := action.(k8stesting.GetAction)
		if !ok || ga.GetName() != gang.StateShardPrefix+"0" {
			return false, nil, nil
		}
		switch mode {
		case "get-err":
			return true, nil, errors.New("transient shard-0 error")
		case "empty-uid":
			return true, &corev1.ConfigMap{ObjectMeta: metav1.ObjectMeta{Name: gang.StateShardPrefix + "0", Namespace: "hibernaut-system"}}, nil
		case "not-found-create":
			return true, nil, apierrors.NewNotFound(schema.GroupResource{Resource: "configmaps"}, gang.StateShardPrefix+"0")
		default:
			return true, nil, errors.New("unexpected get after cache")
		}
	})
	kube.PrependReactor("create", "configmaps", func(action k8stesting.Action) (bool, runtime.Object, error) {
		ca := action.(k8stesting.CreateAction)
		cm := ca.GetObject().(*corev1.ConfigMap).DeepCopy()
		if cm.Name != gang.StateShardPrefix+"0" {
			return false, nil, nil
		}
		cm.UID = "shard0-uid-1"
		return true, cm, nil
	})
	c := newTestGangController(t, kube, fake.NewSimpleDynamicClient(runtime.NewScheme()), nil, true)
	c.gang.clusterID = ""
	if got, err := c.effectiveGangClusterID(context.Background()); err == nil || got != "" {
		t.Fatalf("expected fail-closed error on transient shard-0 GET failure, got id=%q err=%v", got, err)
	}
	mode = "empty-uid"
	if got, err := c.effectiveGangClusterID(context.Background()); err == nil || got != "" {
		t.Fatalf("expected fail-closed error on empty shard-0 UID, got id=%q err=%v", got, err)
	}
	mode = "not-found-create"
	if got, err := c.effectiveGangClusterID(context.Background()); err != nil || got != "shard0-uid-1" {
		t.Fatalf("expected created shard-0 UID after recovery, got id=%q err=%v", got, err)
	}
	mode = "cached"
	if got, err := c.effectiveGangClusterID(context.Background()); err != nil || got != "shard0-uid-1" {
		t.Fatalf("expected cached shard-0 UID, got id=%q err=%v", got, err)
	}

	// authorizeMemberPodUID allows pending-restore via verified Hibernaut snapshot and rejects PriorSnapshotID.
	rec := &gang.Record{
		ID:    "g1",
		Gen:   2,
		Phase: gang.PhaseCutting,
		Size:  2,
		Members: map[int]*gang.MemberRecord{
			0: {Index: 0, PodUID: "old-0", Victim: true, State: gang.MemberPlugged, PriorSnapshotID: "snap-g1"},
		},
	}
	if msg := authorizeMemberPodUID(rec, rec.Members[0], "new-0", "snap-g2", true, false, gang.MemberRestored); msg != "" {
		t.Fatalf("expected verified pending-restore authorized, got %q", msg)
	}
	if msg := authorizeMemberPodUID(rec, rec.Members[0], "new-0", "snap-g1", true, false, gang.MemberRestored); msg == "" {
		t.Fatalf("expected PriorSnapshotID rejected")
	}

	// runGangTickOnce skips shard update when idle, skips directive repair in Suspended, and reconciles lastSnapshotID.
	job, _ := makeIndexedGangJobAndPod("default", "t", "g-tick", 2, 0, "u0", "t-0", "n0", "10.116.0.1", false)
	termPod := &corev1.Pod{
		ObjectMeta: metav1.ObjectMeta{
			Name: "t-0-dead", Namespace: "default",
			Labels:      map[string]string{labelEnabled: "true"},
			Annotations: map[string]string{gang.AnnGangID: "g-tick", gang.AnnGangIndex: "0"},
		},
		Spec:   corev1.PodSpec{SchedulingGates: []corev1.PodSchedulingGate{{Name: gang.SchedulingGateRestore}}},
		Status: corev1.PodStatus{Phase: corev1.PodFailed},
	}
	kubeTick := k8sfake.NewSimpleClientset(job, termPod)
	var cmUpdates atomic.Int32
	kubeTick.PrependReactor("update", "configmaps", func(_ k8stesting.Action) (bool, runtime.Object, error) {
		cmUpdates.Add(1)
		return false, nil, nil
	})
	migName := workload.ReplicaMigrationName(workload.KindJob, "t", "", 0, 0)
	sm := &unstructured.Unstructured{Object: map[string]any{
		"apiVersion": "hibernaut.gke.io/v1alpha1",
		"kind":       "Hibernaut",
		"metadata":   map[string]any{"name": migName, "namespace": "default"},
		"status": map[string]any{
			"phase":          "Migrating",
			"lastSnapshotID": "snap-old",
		},
	}}
	dynTick := fake.NewSimpleDynamicClient(runtime.NewScheme(), sm)
	cTick := newTestGangController(t, kubeTick, dynTick, nil, true)
	now := cTick.now()
	_, _, err := cTick.mutateGangRecord(context.Background(), "g-tick", func(_ *gang.Record) (*gang.Record, bool, error) {
		r := gang.NewRecord(&gang.Spec{ID: "g-tick", WKey: "default/t", Namespace: "default", RootKind: "Job", RootName: "t", Size: 2, SurvivorHold: true}, gang.DefaultVIPCIDR, gang.ModeAuto, gang.DefaultHoldTimeout, "fp", false, now)
		r.Gen = 2
		r.Phase = gang.PhaseCutting
		r.CutStartedAtUnix = now.Unix()
		r.CutDeadlineUnix = now.Add(5 * time.Minute).Unix()
		r.Members[0] = &gang.MemberRecord{Index: 0, PodUID: "u0", PodName: "t-0", Namespace: "default", Victim: true, State: gang.MemberPlugged, PriorSnapshotID: "snap-old"}
		r.Members[1] = &gang.MemberRecord{Index: 1, PodUID: "u1", PodName: "t-1", Namespace: "default", State: gang.MemberPlugged}
		return r, true, nil
	})
	if err != nil {
		t.Fatal(err)
	}
	cmUpdates.Store(0)
	cTick.runGangTickOnce(context.Background())
	if cmUpdates.Load() != 0 {
		t.Fatalf("expected 0 configmap updates when no deadline due and snapshot equals PriorSnapshotID, got %d", cmUpdates.Load())
	}
	// Publishing a fresh lastSnapshotID advances victim 0 to MemberCommitted -> PhaseHoldM1 on tick.
	_ = unstructured.SetNestedField(sm.Object, "snap-new", "status", "lastSnapshotID")
	_, _ = dynTick.Resource(hibernautGVR).Namespace("default").Update(context.Background(), sm, metav1.UpdateOptions{})
	cTick.runGangTickOnce(context.Background())
	afterTick, _ := cTick.getGangRecord(context.Background(), "g-tick")
	if afterTick.Phase != gang.PhaseHoldM1 || afterTick.Members[0].SnapshotID != "snap-new" {
		t.Fatalf("expected tick commit reconciliation -> HoldM1 with snap-new, got phase=%s m0=%+v", afterTick.Phase, afterTick.Members[0])
	}

	// driveEscalationRestoreGates skips terminal Failed Pods.
	cTick.driveEscalationRestoreGates(context.Background(), &gang.Record{ID: "g-tick", Size: 2, PreemptedIndexes: []int{0}}, &gang.Spec{Namespace: "default"})
	gotTerm, _ := kubeTick.CoreV1().Pods("default").Get(context.Background(), "t-0-dead", metav1.GetOptions{})
	if !hasSchedulingGate(gotTerm, gang.SchedulingGateRestore) {
		t.Fatalf("expected terminal Failed pod skipped by driveEscalationRestoreGates")
	}

	// Non-leader replica does not lift restore scheduling gates.
	pendingPod := termPod.DeepCopy()
	pendingPod.Name = "t-0-live"
	pendingPod.Status.Phase = corev1.PodPending
	_, _ = kubeTick.CoreV1().Pods("default").Create(context.Background(), pendingPod, metav1.CreateOptions{})
	cTick.leaderElectionEnabled.Store(true)
	cTick.isLeader.Store(false)
	_, _, _ = cTick.mutateGangRecord(context.Background(), "g-tick", func(cur *gang.Record) (*gang.Record, bool, error) {
		cur.Phase = gang.PhaseSuspended
		cur.EscalationSuspended = true
		return cur, true, nil
	})
	cTick.runGangTickOnce(context.Background())
	gotPend, _ := kubeTick.CoreV1().Pods("default").Get(context.Background(), "t-0-live", metav1.GetOptions{})
	if !hasSchedulingGate(gotPend, gang.SchedulingGateRestore) {
		t.Fatalf("expected non-leader replica to skip driveEscalationRestoreGates")
	}

	// Pinned async delete re-queues with backoff and succeeds once unpinned.
	origBase := gangPinDeleteBaseDelay
	gangPinDeleteBaseDelay = 15 * time.Millisecond
	t.Cleanup(func() { gangPinDeleteBaseDelay = origBase })
	var pinCalls atomic.Int32
	var deleted atomic.Bool
	delSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Method == http.MethodGet && strings.HasSuffix(r.URL.Path, "/o") {
			prefix := r.URL.Query().Get("prefix")
			if strings.Contains(prefix, "gangs/") {
				if pinCalls.Add(1) == 1 {
					_ = json.NewEncoder(w).Encode(map[string]any{"items": []map[string]any{{"name": "hibernaut/gangs/g/state.json"}}})
					return
				}
				_ = json.NewEncoder(w).Encode(map[string]any{"items": []map[string]any{}})
				return
			}
			_ = json.NewEncoder(w).Encode(map[string]any{"items": []map[string]any{{"name": "hibernaut/default/snap-pin/m.yaml"}}})
			return
		}
		if r.Method == http.MethodGet && strings.Contains(r.URL.Path, "/o/") {
			b, _ := json.Marshal(gcsstore.GangState{
				SchemaVersion: gcsstore.GangStateSchemaVersion,
				WKey:          "g",
				Gen:           1,
				Size:          1,
				Members:       []gcsstore.GangStateMember{{Index: 0, SnapshotID: "snap-pin"}},
				UpdatedAtUnix: now.Unix(),
			})
			_, _ = w.Write(b)
			return
		}
		if r.Method == http.MethodDelete {
			deleted.Store(true)
			w.WriteHeader(http.StatusNoContent)
			return
		}
		http.NotFound(w, r)
	}))
	defer delSrv.Close()
	delGCS := newTestGCSClientForController(t, delSrv.URL, "bkt")
	cDel := newTestGangController(t, k8sfake.NewSimpleClientset(), nil, delGCS, true)
	delCtx, delCancel := context.WithCancel(context.Background())
	defer delCancel()
	cDel.startAsyncDeleteWorkers(delCtx, 1)
	cDel.enqueueAsyncDeleteTaskWithStatus(delCtx, "bkt", "default", "snap-pin", false)
	deadline := time.Now().Add(2 * time.Second)
	for time.Now().Before(deadline) && !deleted.Load() {
		time.Sleep(15 * time.Millisecond)
	}
	if !deleted.Load() {
		t.Fatalf("expected pinned async delete to retry and delete after unpin (pinCalls=%d)", pinCalls.Load())
	}

	// Cycle 2 guards: nil controller safe on pinned delete retry, terminating Running pod waits < 45s,
	// non-opted-in IndexedJob ignores resolver errors, reconcileCommittedSnapshots accepts Restoring/Resumed,
	// verifyMemberRestoreSnapshot returns snapshotBucket, and gang init wait uses 300s/6000 ticks.
	var nilCtrl *Controller
	nilCtrl.schedulePinnedAsyncDeleteRetry(asyncDeleteTask{pinRetryCount: gangPinDeleteMaxRetries + 1})

	jobTerm, podTermNew := makeIndexedGangJobAndPod("default", "tterm", "job-term", 2, 0, "", "tterm-0-new", "", "", true)
	termRecent := metav1.NewTime(now.Add(-10 * time.Second))
	termOld := metav1.NewTime(now.Add(-60 * time.Second))
	runningTerm := &corev1.Pod{
		ObjectMeta: metav1.ObjectMeta{Name: "tterm-0-old", Namespace: "default", UID: "uid-term", DeletionTimestamp: &termRecent},
		Status:     corev1.PodStatus{Phase: corev1.PodRunning},
	}
	kubeTerm := k8sfake.NewSimpleClientset(jobTerm, runningTerm)
	cTerm := newTestGangController(t, kubeTerm, fake.NewSimpleDynamicClient(runtime.NewScheme()), nil, true)
	_, _, _ = cTerm.mutateGangRecord(context.Background(), "job-term", func(_ *gang.Record) (*gang.Record, bool, error) {
		r := gang.NewRecord(&gang.Spec{ID: "job-term", WKey: "default/tterm", Namespace: "default", RootKind: "Job", RootName: "tterm", Size: 2, SurvivorHold: true}, gang.DefaultVIPCIDR, gang.ModeAuto, gang.DefaultHoldTimeout, "fp", false, now)
		gang.Advance(r, gang.Event{Kind: gang.EventReport, Index: 0, Gen: 1, PodUID: "uid-term", PodName: "tterm-0-old", PodIP: "10.116.0.1", State: gang.MemberReady}, now)
		gang.Advance(r, gang.Event{Kind: gang.EventReport, Index: 1, Gen: 1, PodUID: "uid-term-1", PodName: "tterm-1-old", PodIP: "10.116.0.2", State: gang.MemberReady}, now)
		return r, true, nil
	})
	gctxTerm, vErr := cTerm.gangValidateOptIn(context.Background(), podTermNew.DeepCopy(), captureGangRawPodShape(podTermNew), false)
	if vErr != nil || gctxTerm == nil {
		t.Fatalf("unexpected validate error: %v", vErr)
	}
	if err := cTerm.gangCommitAdmit(context.Background(), gctxTerm, podTermNew.DeepCopy(), false, false); err == nil {
		t.Fatalf("expected retryable denial while old Running member terminates < 45s")
	}
	stillRun, _ := cTerm.getGangRecord(context.Background(), "job-term")
	if stillRun.Phase != gang.PhaseRunning || stillRun.Gen != 1 {
		t.Fatalf("gang unexpectedly reset during terminating grace window: phase=%s gen=%d", stillRun.Phase, stillRun.Gen)
	}
	runningTerm.DeletionTimestamp = &termOld
	_, _ = kubeTerm.CoreV1().Pods("default").Update(context.Background(), runningTerm, metav1.UpdateOptions{})
	if status, _, err := cTerm.isRecordedGangMemberDead(context.Background(), "default", "tterm-0-old", "uid-term"); err != nil || status != gangSlotDead {
		t.Fatalf("expected gangSlotDead after 60s terminating, got status=%v err=%v", status, err)
	}

	// IndexedJob Pod without a Pod-level annotation fails retryably on transient Job GET error
	// because the owning Job may carry root-only opt-in; explicit opt-out and independent-tasks pass through.
	_, plainPod := makeIndexedGangJobAndPod("default", "plain", "job-plain", 2, 0, "", "plain-0", "", "", false)
	delete(plainPod.Annotations, gang.AnnMultiNode)
	kubePlain := k8sfake.NewSimpleClientset()
	kubePlain.PrependReactor("get", "jobs", func(_ k8stesting.Action) (bool, runtime.Object, error) {
		return true, nil, errors.New("transient job lookup failure")
	})
	cPlain := newTestGangController(t, kubePlain, fake.NewSimpleDynamicClient(runtime.NewScheme()), nil, true)
	if gctxPlain, err := cPlain.gangValidateOptIn(context.Background(), plainPod, captureGangRawPodShape(plainPod), false); err == nil || gctxPlain != nil {
		t.Fatalf("expected retryable error on transient resolver failure for unannotated IndexedJob, got gctx=%+v err=%v", gctxPlain, err)
	}
	plainPod.Annotations[gang.AnnMultiNode] = "false"
	if gctxPlain, err := cPlain.gangValidateOptIn(context.Background(), plainPod, captureGangRawPodShape(plainPod), false); err != nil || gctxPlain != nil {
		t.Fatalf("expected explicitly opted-out IndexedJob untouched on resolver error, got gctx=%+v err=%v", gctxPlain, err)
	}
	delete(plainPod.Annotations, gang.AnnMultiNode)
	plainPod.Annotations[gang.AnnIndependentTasks] = "true"
	if gctxPlain, err := cPlain.gangValidateOptIn(context.Background(), plainPod, captureGangRawPodShape(plainPod), false); err != nil || gctxPlain != nil {
		t.Fatalf("expected independent-tasks IndexedJob untouched on resolver error, got gctx=%+v err=%v", gctxPlain, err)
	}

	// reconcileCommittedSnapshots accepts Restoring and Resumed phases, and verifyMemberRestoreSnapshot returns bucket.
	for _, ph := range []string{"Restoring", "Resumed"} {
		_ = unstructured.SetNestedField(sm.Object, ph, "status", "phase")
		_ = unstructured.SetNestedField(sm.Object, "bkt-r", "status", "snapshotBucket")
		_, _ = dynTick.Resource(hibernautGVR).Namespace("default").Update(context.Background(), sm, metav1.UpdateOptions{})
		recPh := &gang.Record{
			ID: "g-tick", Namespace: "default", RootKind: "Job", RootName: "t", Size: 2, Gen: 2, Phase: gang.PhaseCutting,
			CutStartedAtUnix: now.Unix(),
			Members: map[int]*gang.MemberRecord{
				0: {Index: 0, PodUID: "u0", PodName: "t-0", Namespace: "default", Victim: true, State: gang.MemberPlugged, PriorSnapshotID: "snap-old"},
			},
		}
		got := cTick.reconcileCommittedSnapshots(context.Background(), recPh)
		if len(got) != 1 || got[0].snapID != "snap-new" {
			t.Fatalf("expected commit discovered in phase %s, got %+v", ph, got)
		}
	}
	bkt, ok, vSnapErr := cTick.verifyMemberRestoreSnapshot(context.Background(), &corev1.Pod{
		ObjectMeta: metav1.ObjectMeta{Name: "t-0", Namespace: "default", Annotations: map[string]string{workload.AnnotationMigrationName: migName}},
	}, "snap-new")
	if vSnapErr != nil || !ok || bkt != "bkt-r" {
		t.Fatalf("expected verifyMemberRestoreSnapshot=(bkt-r, true, nil), got (%q, %v, %v)", bkt, ok, vSnapErr)
	}
	_ = unstructured.SetNestedField(sm.Object, "snap-inprog", "status", "inProgressSnapshotID")
	_ = unstructured.SetNestedField(sm.Object, "bkt-inprog", "status", "inProgressSnapshotBucket")
	_, _ = dynTick.Resource(hibernautGVR).Namespace("default").Update(context.Background(), sm, metav1.UpdateOptions{})
	bktIP, okIP, errIP := cTick.verifyMemberRestoreSnapshot(context.Background(), &corev1.Pod{
		ObjectMeta: metav1.ObjectMeta{Name: "t-0", Namespace: "default", Annotations: map[string]string{workload.AnnotationMigrationName: migName}},
	}, "snap-inprog")
	if errIP != nil || !okIP || bktIP != "bkt-inprog" {
		t.Fatalf("expected inProgressSnapshotBucket bkt-inprog, got (%q, %v, %v)", bktIP, okIP, errIP)
	}

	// DeletionTimestamp includes DeletionGracePeriodSeconds; compute elapsed from delete request time.
	grace300 := int64(300)
	req10sAgo := metav1.NewTime(now.Add(290 * time.Second))
	req60sAgo := metav1.NewTime(now.Add(240 * time.Second))
	runningTerm.DeletionGracePeriodSeconds = &grace300
	runningTerm.DeletionTimestamp = &req10sAgo
	_, _ = kubeTerm.CoreV1().Pods("default").Update(context.Background(), runningTerm, metav1.UpdateOptions{})
	if status, _, err := cTerm.isRecordedGangMemberDead(context.Background(), "default", "tterm-0-old", "uid-term"); err != nil || status != gangSlotTerminatingActive {
		t.Fatalf("expected gangSlotTerminatingActive 10s after delete request, got status=%v err=%v", status, err)
	}
	runningTerm.DeletionTimestamp = &req60sAgo
	_, _ = kubeTerm.CoreV1().Pods("default").Update(context.Background(), runningTerm, metav1.UpdateOptions{})
	if status, _, err := cTerm.isRecordedGangMemberDead(context.Background(), "default", "tterm-0-old", "uid-term"); err != nil || status != gangSlotDead {
		t.Fatalf("expected gangSlotDead 60s after delete request, got status=%v err=%v", status, err)
	}
}

func TestGangCrossClusterHydrationSyncAndColdAdmitAbort(t *testing.T) {
	now := time.Unix(1797143000, 0)
	kube := k8sfake.NewSimpleClientset(&corev1.Namespace{ObjectMeta: metav1.ObjectMeta{Name: "hibernaut-system"}})
	scheme := runtime.NewScheme()
	migName := "train"
	sm := &unstructured.Unstructured{
		Object: map[string]interface{}{
			"apiVersion": "hibernaut.gke.io/v1alpha1",
			"kind":       "Hibernaut",
			"metadata":   map[string]interface{}{"name": migName, "namespace": "default"},
			"status":     map[string]interface{}{"phase": "Pending"},
		},
	}
	dyn := fake.NewSimpleDynamicClient(scheme, sm)
	var conflicts atomic.Int32
	dyn.PrependReactor("update", "hibernauts", func(action k8stesting.Action) (bool, runtime.Object, error) {
		if action.GetSubresource() == "status" && conflicts.Add(1) == 1 {
			return true, nil, apierrors.NewConflict(hibernautGVR.GroupResource(), migName, errors.New("rv conflict"))
		}
		return false, nil, nil
	})
	gcsCalls := 0
	gcsSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		gcsCalls++
		http.Error(w, "unexpected gcs call", http.StatusInternalServerError)
	}))
	defer gcsSrv.Close()
	c := newTestGangController(t, kube, dyn, newTestGCSClientForController(t, gcsSrv.URL, "bkt-a"), true)
	c.nowFn = func() time.Time { return now }

	// syncGangManifest is a no-op for CrossCluster=false records.
	localRec := &gang.Record{ID: "g-local", WKey: "default/local", Gen: 2, CrossCluster: false, ManifestDirty: true}
	if err := c.syncGangManifest(context.Background(), localRec); err != nil {
		t.Fatalf("syncGangManifest local failed: %v", err)
	}
	if gcsCalls != 0 {
		t.Fatalf("expected 0 GCS calls for CrossCluster=false gang, got %d", gcsCalls)
	}

	// MultiKueue mirror Job label sets crossCluster=true in gangValidateOptIn.
	mkJob, mkPod := makeIndexedGangJobAndPod("default", "mktrain", "job-mk", 2, 0, "uid-mk0", "mktrain-0", "node-0", "10.116.0.10", false)
	mkJob.Labels = map[string]string{workload.LabelKueueMultiKueueOrigin: "multikueue"}
	_, _ = kube.BatchV1().Jobs("default").Create(context.Background(), mkJob, metav1.CreateOptions{})
	mkCtx, err := c.gangValidateOptIn(context.Background(), mkPod, captureGangRawPodShape(mkPod), false)
	if err != nil || mkCtx == nil || !mkCtx.crossCluster {
		t.Fatalf("expected crossCluster=true for MultiKueue mirror Job, got ctx=%+v err=%v", mkCtx, err)
	}

	// hydrated CrossCluster Suspended gang syncs companion Hibernaut status (retrying conflict).
	spec := &gang.Spec{ID: "job-cc", WKey: "default/train", Namespace: "default", RootKind: "Job", RootName: "train", Size: 2, Index: 0}
	ccRec := &gang.Record{
		ID: "job-cc", WKey: "default/train", Namespace: "default", RootKind: "Job", RootName: "train",
		Size: 2, VIPCIDR: gang.DefaultVIPCIDR, Gen: 2, Phase: gang.PhaseSuspended,
		CrossCluster: true, ManifestWritten: true, ManifestGen: 2,
		Members: map[int]*gang.MemberRecord{
			0: {Index: 0, SnapshotID: "snap-cc-0", SnapshotBucket: "bkt-a", SnapshotGen: 2, Victim: true, State: gang.MemberCommitted},
			1: {Index: 1, SnapshotID: "snap-cc-1", SnapshotBucket: "bkt-a", SnapshotGen: 2, Victim: true, State: gang.MemberCommitted},
		},
	}
	_, _, err = c.mutateGangRecord(context.Background(), spec.ID, func(*gang.Record) (*gang.Record, bool, error) {
		return ccRec.Clone(), true, nil
	})
	if err != nil {
		t.Fatal(err)
	}
	podCC := &corev1.Pod{ObjectMeta: metav1.ObjectMeta{Name: "train-0", Namespace: "default"}}
	gctxCC := &gangAdmissionContext{spec: spec, rec: ccRec.Clone(), crossCluster: true}
	rt, rb := "", ""
	var warns []string
	if _, err := c.gangConstrainRestoreTarget(context.Background(), gctxCC, podCC, nil, workload.Target{}, migName, false, &rt, &rb, &warns); err != nil {
		t.Fatalf("gangConstrainRestoreTarget hydrate failed: %v", err)
	}
	if rt != "snap-cc-0" || rb != "bkt-a" || conflicts.Load() < 2 {
		t.Fatalf("unexpected hydrated restore target rt=%q rb=%q attempts=%d", rt, rb, conflicts.Load())
	}
	gotSM, err := dyn.Resource(hibernautGVR).Namespace("default").Get(context.Background(), migName, metav1.GetOptions{})
	if err != nil {
		t.Fatal(err)
	}
	gotLast, _, _ := unstructured.NestedString(gotSM.Object, "status", "lastSnapshotID")
	gotBkt, _, _ := unstructured.NestedString(gotSM.Object, "status", "snapshotBucket")
	gotPhase, _, _ := unstructured.NestedString(gotSM.Object, "status", "phase")
	gotCC, _, _ := unstructured.NestedBool(gotSM.Object, "status", "crossCluster")
	if gotLast != "snap-cc-0" || gotBkt != "bkt-a" || gotPhase != "Migrating" || !gotCC {
		t.Fatalf("unexpected synced Hibernaut status: last=%q bkt=%q phase=%q crossCluster=%v", gotLast, gotBkt, gotPhase, gotCC)
	}

	// exhausted snapshot is not re-stamped and aborts the Suspended gang to Aborting.
	_ = unstructured.SetNestedField(gotSM.Object, "snap-cc-0", "status", "exhaustedSnapshotID")
	_, _ = dyn.Resource(hibernautGVR).Namespace("default").UpdateStatus(context.Background(), gotSM, metav1.UpdateOptions{})
	rt, rb = "", ""
	gctxCC2 := &gangAdmissionContext{spec: spec, rec: ccRec.Clone(), crossCluster: true, slotTakeover: true}
	if _, err := c.gangConstrainRestoreTarget(context.Background(), gctxCC2, podCC, nil, workload.Target{}, migName, false, &rt, &rb, &warns); err != nil {
		t.Fatalf("gangConstrainRestoreTarget exhausted failed: %v", err)
	}
	if rt != "" || gctxCC2.rec.Phase != gang.PhaseAborting {
		t.Fatalf("expected empty target and PhaseAborting for exhausted snapshot, got rt=%q phase=%s", rt, gctxCC2.rec.Phase)
	}
	if !strings.Contains(podCC.Annotations[gang.AnnGangDirective], `"phase":"Aborting"`) {
		t.Fatalf("expected Aborting directive stamped on cold pod, got %q", podCC.Annotations[gang.AnnGangDirective])
	}

	// cold replacement admitted during HoldM1 aborts the cut instead of stranding survivor.
	specHold := &gang.Spec{ID: "job-hold", WKey: "default/hold", Namespace: "default", RootKind: "Job", RootName: "hold", Size: 2, Index: 1}
	holdRec := &gang.Record{
		ID: "job-hold", WKey: "default/hold", Namespace: "default", RootKind: "Job", RootName: "hold",
		Size: 2, VIPCIDR: gang.DefaultVIPCIDR, Gen: 2, Phase: gang.PhaseHoldM1,
		Members: map[int]*gang.MemberRecord{
			0: {Index: 0, PodUID: "u0", PodName: "hold-0", Namespace: "default", State: gang.MemberPlugged},
			1: {Index: 1, PodUID: "u1-old", PodName: "hold-1-old", Namespace: "default", Victim: true, State: gang.MemberCommitted, SnapshotID: "snap-h1", SnapshotGen: 2},
		},
	}
	_, _, err = c.mutateGangRecord(context.Background(), specHold.ID, func(*gang.Record) (*gang.Record, bool, error) {
		return holdRec.Clone(), true, nil
	})
	if err != nil {
		t.Fatal(err)
	}
	podCold := &corev1.Pod{ObjectMeta: metav1.ObjectMeta{Name: "hold-1-cold", Namespace: "default"}}
	gctxHold := &gangAdmissionContext{spec: specHold, rec: holdRec.Clone(), slotTakeover: true, checkedDeadUID: "u1-old"}
	rt, rb = "", ""
	if _, err := c.gangConstrainRestoreTarget(context.Background(), gctxHold, podCold, nil, workload.Target{}, "hold-1", false, &rt, &rb, &warns); err != nil {
		t.Fatalf("gangConstrainRestoreTarget HoldM1 cold admit failed: %v", err)
	}
	if gctxHold.rec.Phase != gang.PhaseAborting {
		t.Fatalf("expected PhaseAborting on cold admit in HoldM1, got %s", gctxHold.rec.Phase)
	}
	storedHold, err := c.getGangRecord(context.Background(), specHold.ID)
	if err != nil || storedHold == nil || storedHold.Phase != gang.PhaseAborting {
		t.Fatalf("expected persisted PhaseAborting, got rec=%+v err=%v", storedHold, err)
	}
	// After abort grace tick resets to Forming, authorizeMemberPodUID accepts MemberReady for the new pod.
	gang.Advance(storedHold, gang.Event{Kind: gang.EventTick}, now.Add(gang.DefaultAbortGrace+time.Second))
	if storedHold.Phase != gang.PhaseForming {
		t.Fatalf("expected PhaseForming after abort grace, got %s", storedHold.Phase)
	}
	if authErr := authorizeMemberPodUID(storedHold, storedHold.Members[1], "u1-cold", "", false, false, gang.MemberReady); authErr != "" {
		t.Fatalf("expected MemberReady authorized after reset to Forming, got %q", authErr)
	}
}

func TestGangGateAndCrossClusterRetentionRegressions(t *testing.T) {
	ctx := context.Background()

	// driveEscalationRestoreGates sees SchedulingGates through slimPodForCache and updates full live Pod.
	fullPod := &corev1.Pod{
		ObjectMeta: metav1.ObjectMeta{
			Name: "esc-1", Namespace: "default", UID: "uid-esc-1",
			Labels:      map[string]string{labelEnabled: "true"},
			Annotations: map[string]string{gang.AnnGangID: "g-esc", gang.AnnGangIndex: "1"},
		},
		Spec: corev1.PodSpec{
			HostAliases:     []corev1.HostAlias{{IP: "198.18.0.1", Hostnames: []string{"esc-0"}}},
			SchedulingGates: []corev1.PodSchedulingGate{{Name: gang.SchedulingGateRestore}},
		},
	}
	kubeGate := k8sfake.NewSimpleClientset(fullPod)
	cGate := newTestGangController(t, kubeGate, nil, nil, true)
	cGate.isLeader.Store(true)
	cGate.informersSynced.Store(true)
	idxer := cache.NewIndexer(cache.MetaNamespaceKeyFunc, cache.Indexers{cache.NamespaceIndex: cache.MetaNamespaceIndexFunc})
	if err := idxer.Add(cGate.slimPodForCache(fullPod.DeepCopy())); err != nil {
		t.Fatal(err)
	}
	cGate.podLister = corelisters.NewPodLister(idxer)
	cGate.podInformerSynced = func() bool { return true }
	cGate.driveEscalationRestoreGates(ctx, &gang.Record{ID: "g-esc", Size: 2, PreemptedIndexes: []int{1}}, &gang.Spec{Namespace: "default"})
	gotGatePod, err := kubeGate.CoreV1().Pods("default").Get(ctx, "esc-1", metav1.GetOptions{})
	if err != nil {
		t.Fatal(err)
	}
	if len(gotGatePod.Spec.SchedulingGates) != 0 {
		t.Fatalf("expected restore scheduling gate removed, got %+v", gotGatePod.Spec.SchedulingGates)
	}
	if len(gotGatePod.Spec.HostAliases) != 1 || gotGatePod.Spec.HostAliases[0].IP != "198.18.0.1" {
		t.Fatalf("expected full live Pod preserved (HostAliases), got %+v", gotGatePod.Spec.HostAliases)
	}

	// terminating pod reports MemberCommitted when MultiKueue already deleted owning Job.
	_, podLive := makeIndexedGangJobAndPod("default", "mk", "g-mk", 1, 0, "u-mk-0", "mk-0", "n0", "10.116.0.5", false)
	podLive.Annotations["hibernaut.gke.io/injected"] = "true"
	podLive.Annotations[gang.AnnGangID] = "g-mk"
	podLive.Annotations[gang.AnnGangIndex] = "0"
	migMK := workload.ReplicaMigrationName(workload.KindJob, "mk", "", 0, 0)
	smMK := &unstructured.Unstructured{Object: map[string]any{
		"apiVersion": "hibernaut.gke.io/v1alpha1",
		"kind":       "Hibernaut",
		"metadata":   map[string]any{"name": migMK, "namespace": "default"},
		"status": map[string]any{
			"phase":          "Suspended",
			"lastSnapshotID": "snap-mk-0",
			"snapshotBucket": "bkt-a",
		},
	}}
	kubeMK := k8sfake.NewSimpleClientset(podLive) // owning Job intentionally absent (NotFound)
	dynMK := fake.NewSimpleDynamicClient(runtime.NewScheme(), smMK)
	cMK := newTestGangController(t, kubeMK, dynMK, nil, true)
	cMK.isLeader.Store(true)
	now := cMK.now()
	seedMK := func(phase gang.Phase, crossCluster, dirty bool, deadline time.Time) {
		_, _, sErr := cMK.mutateGangRecord(ctx, "g-mk", func(*gang.Record) (*gang.Record, bool, error) {
			r := gang.NewRecord(&gang.Spec{ID: "g-mk", WKey: "default/mk", Namespace: "default", RootKind: "Job", RootName: "mk", Size: 1}, gang.DefaultVIPCIDR, gang.ModeFullGang, gang.DefaultHoldTimeout, "fp", crossCluster, now)
			r.Gen = 2
			r.Phase = phase
			r.CutMode = gang.ModeFullGang
			r.CutStartedAtUnix = now.Unix()
			r.CutDeadlineUnix = deadline.Unix()
			r.ManifestDirty = dirty
			r.Members[0] = &gang.MemberRecord{Index: 0, PodUID: "u-mk-0", PodName: "mk-0", Namespace: "default", LogicalKey: "default/mk", Victim: true, State: gang.MemberPlugged}
			return r, true, nil
		})
		if sErr != nil {
			t.Fatal(sErr)
		}
	}
	callReport := func(state gang.MemberState, snap string) int {
		raw, _ := json.Marshal(gang.ReportRequest{
			PodNamespace: "default", PodName: "mk-0", ExpectedPodUID: "u-mk-0",
			Gang: gang.ActionRef{ID: "g-mk", Index: 0, Gen: 2}, State: state, SnapshotID: snap,
		})
		code := 0
		cMK.handleGangAgentAction(ctx, "gang-report", "n0", raw, func(sc int, _ any, _ string, _ bool) { code = sc })
		return code
	}
	seedMK(gang.PhaseCutting, true, true, now.Add(5*time.Minute))
	if sc := callReport(gang.MemberCommitted, "snap-mk-0"); sc != http.StatusForbidden {
		t.Fatalf("expected 403 for non-terminating pod with missing Job, got %d", sc)
	}
	delTS := metav1.NewTime(now)
	podLive.DeletionTimestamp = &delTS
	_, _ = kubeMK.CoreV1().Pods("default").Update(ctx, podLive, metav1.UpdateOptions{})
	if sc := callReport(gang.MemberReady, ""); sc != http.StatusForbidden {
		t.Fatalf("expected 403 for terminating pod reporting MemberReady with missing Job, got %d", sc)
	}
	if sc := callReport(gang.MemberCommitted, "snap-mk-0"); sc != http.StatusOK {
		t.Fatalf("expected 200 for terminating pod reporting MemberCommitted with missing Job, got %d", sc)
	}
	gotMK, _ := cMK.getGangRecord(ctx, "g-mk")
	if gotMK == nil || gotMK.Phase != gang.PhaseSuspended || gotMK.Members[0].SnapshotID != "snap-mk-0" {
		t.Fatalf("expected Suspended with snap-mk-0, got %+v", gotMK)
	}

	// deleted cross-cluster root retains shard while Cutting or Suspended+ManifestDirty, deletes once flushed or expired.
	seedMK(gang.PhaseCutting, true, true, now.Add(5*time.Minute))
	cMK.runGangTickOnce(ctx)
	gotMK, _ = cMK.getGangRecord(ctx, "g-mk")
	if gotMK == nil || gotMK.Phase != gang.PhaseSuspended || !gotMK.ManifestDirty {
		t.Fatalf("expected retained shard reconciled to Suspended+ManifestDirty, got %+v", gotMK)
	}
	seedMK(gang.PhaseSuspended, true, false, now.Add(5*time.Minute))
	cMK.runGangTickOnce(ctx)
	if rec, _ := cMK.getGangRecord(ctx, "g-mk"); rec != nil {
		t.Fatalf("expected flushed Suspended shard deleted, got %+v", rec)
	}
	seedMK(gang.PhaseCutting, true, true, now.Add(-time.Second))
	cMK.runGangTickOnce(ctx)
	if rec, _ := cMK.getGangRecord(ctx, "g-mk"); rec != nil {
		t.Fatalf("expected expired Cutting shard deleted past CutDeadlineUnix, got %+v", rec)
	}
	seedMK(gang.PhaseCutting, false, false, now.Add(5*time.Minute))
	cMK.runGangTickOnce(ctx)
	if rec, _ := cMK.getGangRecord(ctx, "g-mk"); rec != nil {
		t.Fatalf("expected non-cross-cluster shard deleted immediately, got %+v", rec)
	}

	// Replacement MemberFailed authz across Cutting|HoldM1|Escalating|Suspended.
	// PhaseResuming requires the reporting Pod UID to match the already-restored bound member.
	for _, ph := range []gang.Phase{gang.PhaseCutting, gang.PhaseHoldM1, gang.PhaseEscalating, gang.PhaseSuspended} {
		recPend := &gang.Record{Gen: 2, Phase: ph}
		mPend := &gang.MemberRecord{PodUID: "old", Victim: true, PriorSnapshotID: "snap-g1"}
		if msg := authorizeMemberPodUID(recPend, mPend, "new", "snap-g2", true, false, gang.MemberFailed); msg != "" {
			t.Fatalf("expected verified pending MemberFailed allowed in %s, got %q", ph, msg)
		}
		if msg := authorizeMemberPodUID(recPend, mPend, "new", "snap-g2", false, false, gang.MemberFailed); msg == "" {
			t.Fatalf("expected unverified MemberFailed rejected in %s", ph)
		}
		if msg := authorizeMemberPodUID(recPend, mPend, "new", "snap-g1", true, false, gang.MemberFailed); msg == "" {
			t.Fatalf("expected PriorSnapshotID MemberFailed rejected in %s", ph)
		}
		mRec := &gang.MemberRecord{PodUID: "old", Victim: true, SnapshotGen: 2, SnapshotID: "snap-g2"}
		if msg := authorizeMemberPodUID(recPend, mRec, "new", "snap-g2", false, false, gang.MemberFailed); msg != "" {
			t.Fatalf("expected recorded-snap MemberFailed allowed in %s, got %q", ph, msg)
		}
	}
	recResuming := &gang.Record{Gen: 2, Phase: gang.PhaseResuming}
	mResuming := &gang.MemberRecord{PodUID: "old", Victim: true, SnapshotGen: 2, SnapshotID: "snap-g2", State: gang.MemberRestored}
	if msg := authorizeMemberPodUID(recResuming, mResuming, "new", "snap-g2", true, false, gang.MemberFailed); msg == "" {
		t.Fatalf("expected unbound replacement MemberFailed rejected in Resuming")
	}
	if msg := authorizeMemberPodUID(recResuming, mResuming, "old", "snap-g2", true, false, gang.MemberFailed); msg != "" {
		t.Fatalf("expected bound member MemberFailed allowed in Resuming, got %q", msg)
	}
	nonVictim := &gang.MemberRecord{PodUID: "old", Victim: false, SnapshotGen: 2, SnapshotID: "snap-g2"}
	if msg := authorizeMemberPodUID(&gang.Record{Gen: 2, Phase: gang.PhaseResuming}, nonVictim, "new", "snap-g2", true, false, gang.MemberFailed); msg == "" {
		t.Fatalf("expected non-victim MemberFailed rejected in Resuming")
	}

	// duplicate Pod CREATE while recorded member Pod is alive must not abort an active cut.
	jobDup, alivePod := makeIndexedGangJobAndPod("default", "dup", "g-dup", 2, 1, "u-alive", "dup-1", "n1", "10.116.0.9", false)
	alivePod.Status.Phase = corev1.PodRunning
	kubeDup := k8sfake.NewSimpleClientset(jobDup, alivePod)
	cDup := newTestGangController(t, kubeDup, nil, nil, true)
	specDup := &gang.Spec{ID: "g-dup", WKey: "default/dup", Namespace: "default", RootKind: "Job", RootName: "dup", Size: 2, Index: 1}
	_, _, err = cDup.mutateGangRecord(ctx, "g-dup", func(*gang.Record) (*gang.Record, bool, error) {
		r := gang.NewRecord(specDup, gang.DefaultVIPCIDR, gang.ModeAuto, gang.DefaultHoldTimeout, "fp", false, now)
		r.Gen = 2
		r.Phase = gang.PhaseHoldM1
		r.Members[1] = &gang.MemberRecord{Index: 1, PodUID: "u-alive", PodName: "dup-1", Namespace: "default", Victim: true, State: gang.MemberCommitted, SnapshotID: "snap-d1", SnapshotGen: 2}
		return r, true, nil
	})
	if err != nil {
		t.Fatal(err)
	}
	dupCreate := &corev1.Pod{ObjectMeta: metav1.ObjectMeta{Name: "dup-1-dup", Namespace: "default"}, Spec: corev1.PodSpec{Containers: []corev1.Container{{Name: "trainer"}}}}
	gctxDup := &gangAdmissionContext{spec: specDup, vip: "198.18.0.2", mode: gang.ModeAuto, holdTimeout: gang.DefaultHoldTimeout}
	if err := cDup.gangCommitAdmit(ctx, gctxDup, dupCreate, false, false); err != nil {
		t.Fatalf("gangCommitAdmit duplicate failed: %v", err)
	}
	rt, rb := "", ""
	var warns []string
	if _, err := cDup.gangConstrainRestoreTarget(ctx, gctxDup, dupCreate, nil, workload.Target{}, "dup-1", false, &rt, &rb, &warns); err != nil {
		t.Fatalf("gangConstrainRestoreTarget duplicate failed: %v", err)
	}
	if gotDup, _ := cDup.getGangRecord(ctx, "g-dup"); gotDup.Phase != gang.PhaseHoldM1 {
		t.Fatalf("expected PhaseHoldM1 preserved on duplicate CREATE with live member, got %s", gotDup.Phase)
	}

	// syncGangHydratedHibernautStatus clears stale lastSnapshotCreatedAt when overwriting lastSnapshotID.
	smStale := &unstructured.Unstructured{Object: map[string]any{
		"apiVersion": "hibernaut.gke.io/v1alpha1",
		"kind":       "Hibernaut",
		"metadata":   map[string]any{"name": "stale-1", "namespace": "default"},
		"status": map[string]any{
			"phase":                 "Migrating",
			"lastSnapshotID":        "snap-old",
			"lastSnapshotCreatedAt": "2026-01-01T00:00:00Z",
		},
	}}
	dynStale := fake.NewSimpleDynamicClient(runtime.NewScheme(), smStale)
	cStale := newTestGangController(t, k8sfake.NewSimpleClientset(), dynStale, nil, true)
	ok, err := cStale.syncGangHydratedHibernautStatus(ctx, "default", "stale-1", "snap-new", "bkt-a", true, false)
	if err != nil || !ok {
		t.Fatalf("syncGangHydratedHibernautStatus = (%v, %v), want (true, nil)", ok, err)
	}
	gotStale, err := dynStale.Resource(hibernautGVR).Namespace("default").Get(ctx, "stale-1", metav1.GetOptions{})
	if err != nil {
		t.Fatal(err)
	}
	if _, exists, _ := unstructured.NestedString(gotStale.Object, "status", "lastSnapshotCreatedAt"); exists {
		t.Fatalf("expected stale lastSnapshotCreatedAt cleared, got %+v", gotStale.Object["status"])
	}
}

func TestGangCrossClusterCutAndResumeRaces(t *testing.T) {
	ctx := context.Background()
	gcsCli, _ := newFakeControllerGCS(t, "bkt-a", "hibernaut")
	_, pod := makeIndexedGangJobAndPod("default", "mk2", "g-mk2", 2, 0, "u-0", "mk2-0", "n0", "10.116.0.10", false)
	pod.Annotations["hibernaut.gke.io/injected"] = "true"
	pod.Annotations[gang.AnnGangID] = "g-mk2"
	pod.Annotations[gang.AnnGangIndex] = "0"
	pod.Annotations[workload.AnnotationWorkloadKey] = "default/mk2"

	kube := k8sfake.NewSimpleClientset(pod) // owning Job intentionally absent (NotFound)
	dyn := fake.NewSimpleDynamicClient(runtime.NewScheme())
	c := newTestGangController(t, kube, dyn, gcsCli, true)
	c.isLeader.Store(true)
	now := c.now()
	delGrace := int64(120)
	delTS := metav1.NewTime(now.Add(time.Duration(delGrace) * time.Second))
	pod.DeletionTimestamp = &delTS
	pod.DeletionGracePeriodSeconds = &delGrace
	_, _ = kube.CoreV1().Pods("default").Update(ctx, pod, metav1.UpdateOptions{})

	seed := func(phase gang.Phase, crossCluster bool, gen uint64, alignDL, cutDL time.Time) {
		_, _, err := c.mutateGangRecord(ctx, "g-mk2", func(*gang.Record) (*gang.Record, bool, error) {
			r := gang.NewRecord(&gang.Spec{ID: "g-mk2", WKey: "default/mk2", Namespace: "default", RootKind: "Job", RootName: "mk2", Size: 2, SurvivorHold: true}, gang.DefaultVIPCIDR, gang.ModeAuto, gang.DefaultHoldTimeout, "fp", crossCluster, now)
			r.Gen = gen
			r.Phase = phase
			r.CutMode = gang.ModeFullGang
			r.CutStartedAtUnix = now.Unix()
			r.AlignDeadlineUnix = alignDL.Unix()
			r.CutDeadlineUnix = cutDL.Unix()
			r.Members[0] = &gang.MemberRecord{Index: 0, PodUID: "u-0", PodName: "mk2-0", Namespace: "default", NodeName: "n0", LogicalKey: "default/mk2", Victim: true, State: gang.MemberPlugged, PriorSnapshotID: "snap-old"}
			r.Members[1] = &gang.MemberRecord{Index: 1, PodUID: "u-1", PodName: "mk2-1", Namespace: "default", NodeName: "n1", LogicalKey: "default/mk2-1", Victim: true, State: gang.MemberCommitted, SnapshotID: "snap-1", SnapshotBucket: "bkt-a", SnapshotGen: gen}
			return r, true, nil
		})
		if err != nil {
			t.Fatal(err)
		}
	}

	// CR is 404 NotFound -> stale WorkloadState rejected, fresh Migrating/Suspended WorkloadState reconciles commit.
	seed(gang.PhaseCutting, true, 2, now.Add(time.Minute), now.Add(5*time.Minute))
	if err := gcsCli.SaveWorkloadState(ctx, gcsstore.WorkloadState{
		LogicalKey: "default/mk2", Phase: "Migrating", LastSnapshotID: "snap-stale",
		SnapshotBucket: "bkt-a", LastSnapshotCreatedAt: now.Add(-30 * time.Second).Format(time.RFC3339),
	}); err != nil {
		t.Fatal(err)
	}
	if got := c.reconcileCommittedSnapshots(ctx, mustGetGang(t, c, "g-mk2")); len(got) != 0 {
		t.Fatalf("expected stale WorkloadState skipped, got %+v", got)
	}
	if err := gcsCli.SaveWorkloadState(ctx, gcsstore.WorkloadState{
		LogicalKey: "default/mk2", Phase: "Migrating", LastSnapshotID: "snap-0",
		SnapshotBucket: "bkt-a", LastSnapshotCreatedAt: now.Format(time.RFC3339),
	}); err != nil {
		t.Fatal(err)
	}
	gotCommits := c.reconcileCommittedSnapshots(ctx, mustGetGang(t, c, "g-mk2"))
	if len(gotCommits) != 1 || gotCommits[0].snapID != "snap-0" || gotCommits[0].bucket != "bkt-a" {
		t.Fatalf("expected WorkloadState commit snap-0/bkt-a, got %+v", gotCommits)
	}

	// MemberCommitted RPC with missing CR verifies against GCS WorkloadState for cross-cluster gang, rejects non-cross-cluster.
	repRaw, _ := json.Marshal(gang.ReportRequest{
		PodNamespace: "default", PodName: "mk2-0", ExpectedPodUID: "u-0",
		Gang: gang.ActionRef{ID: "g-mk2", Index: 0, Gen: 2}, State: gang.MemberCommitted, SnapshotID: "snap-0",
	})
	seed(gang.PhaseCutting, false, 2, now.Add(time.Minute), now.Add(5*time.Minute))
	code := 0
	c.handleGangAgentAction(ctx, "gang-report", "n0", repRaw, func(sc int, _ any, _ string, _ bool) { code = sc })
	if code != http.StatusForbidden {
		t.Fatalf("expected 403 for non-cross-cluster rootDeleted report, got %d", code)
	}
	seed(gang.PhaseCutting, true, 2, now.Add(time.Minute), now.Add(5*time.Minute))
	c.handleGangAgentAction(ctx, "gang-report", "n0", repRaw, func(sc int, _ any, _ string, _ bool) { code = sc })
	if code != http.StatusOK {
		t.Fatalf("expected 200 for cross-cluster rootDeleted MemberCommitted via WorkloadState, got %d", code)
	}

	// rootDeleted terminating pod may send gang-cut-request (forcing full-gang) and MemberHeld/Aligned/Plugged in Quiescing.
	seed(gang.PhaseRunning, true, 1, now.Add(time.Minute), now.Add(5*time.Minute))
	_, _, _ = c.mutateGangRecord(ctx, "g-mk2", func(r *gang.Record) (*gang.Record, bool, error) {
		r.CutMode = gang.ModeSurvivorHold
		return r, true, nil
	})
	cutRaw, _ := json.Marshal(gang.CutRequest{
		PodNamespace: "default", PodName: "mk2-0", ExpectedPodUID: "u-0",
		Gang: gang.ActionRef{ID: "g-mk2", Index: 0, Gen: 1}, Reason: "multikueue-evict",
	})
	c.handleGangAgentAction(ctx, "gang-cut-request", "n0", cutRaw, func(sc int, _ any, _ string, _ bool) { code = sc })
	if code != http.StatusOK {
		t.Fatalf("expected 200 for cross-cluster rootDeleted cut request, got %d", code)
	}
	afterCut := mustGetGang(t, c, "g-mk2")
	if afterCut.CutMode != gang.ModeFullGang {
		t.Fatalf("expected forceFullGang on rootDeleted cut request, got %s", afterCut.CutMode)
	}
	for _, st := range []gang.MemberState{gang.MemberHeld, gang.MemberAligned, gang.MemberPlugged} {
		seed(gang.PhaseQuiescing, true, 2, now.Add(time.Minute), now.Add(5*time.Minute))
		_, _, _ = c.mutateGangRecord(ctx, "g-mk2", func(r *gang.Record) (*gang.Record, bool, error) {
			r.Members[0].State = gang.MemberPending
			if st == gang.MemberAligned {
				r.TargetSet = true
			}
			if st == gang.MemberPlugged {
				r.Phase = gang.PhaseCutting
			}
			return r, true, nil
		})
		raw, _ := json.Marshal(gang.ReportRequest{
			PodNamespace: "default", PodName: "mk2-0", ExpectedPodUID: "u-0",
			Gang: gang.ActionRef{ID: "g-mk2", Index: 0, Gen: 2}, State: st,
		})
		c.handleGangAgentAction(ctx, "gang-report", "n0", raw, func(sc int, _ any, _ string, _ bool) { code = sc })
		if code != http.StatusOK {
			t.Fatalf("expected 200 for rootDeleted %s, got %d", st, code)
		}
	}
	// shouldRetainDeletedCrossClusterGang retains Quiescing until AlignDeadlineUnix, then drops it.
	seed(gang.PhaseQuiescing, true, 2, now.Add(time.Minute), now.Add(5*time.Minute))
	c.runGangTickOnce(ctx)
	if rec, _ := c.getGangRecord(ctx, "g-mk2"); rec == nil {
		t.Fatalf("expected cross-cluster Quiescing shard retained before AlignDeadlineUnix")
	}
	seed(gang.PhaseQuiescing, true, 2, now.Add(-time.Second), now.Add(5*time.Minute))
	c.runGangTickOnce(ctx)
	if rec, _ := c.getGangRecord(ctx, "g-mk2"); rec != nil {
		t.Fatalf("expected cross-cluster Quiescing shard deleted after AlignDeadlineUnix, got %+v", rec)
	}
}

func mustGetGang(t *testing.T, c *Controller, id types.UID) *gang.Record {
	t.Helper()
	rec, err := c.getGangRecord(context.Background(), id)
	if err != nil || rec == nil {
		t.Fatalf("getGangRecord(%s) = (%v, %v)", id, rec, err)
	}
	return rec
}

func TestClaimRestoreTargetTerminatingMissingOwnerGang(t *testing.T) {
	ctx := context.Background()
	now := time.Unix(1700000100, 0)
	delTS := metav1.NewTime(now)
	jobUID := types.UID("uid-job-mk-1")
	isCtrl := true
	mkPod := func(name string, uid types.UID, node, image string, terminating bool) *corev1.Pod {
		p := &corev1.Pod{
			ObjectMeta: metav1.ObjectMeta{
				Name:      name,
				Namespace: "default",
				UID:       uid,
				Labels: map[string]string{
					labelEnabled:                               "true",
					workload.LabelMigration:                    "mk-job-2",
					"batch.kubernetes.io/job-name":             "mk-job",
					"batch.kubernetes.io/job-completion-index": "2",
				},
				Annotations: map[string]string{
					"hibernaut.gke.io/injected":      "true",
					workload.AnnotationMigrationName: "mk-job-2",
					gang.AnnGangID:                   string(jobUID),
					gang.AnnGangIndex:                "2",
					gang.AnnGangGen:                  "2",
				},
				OwnerReferences: []metav1.OwnerReference{{
					APIVersion:         "batch/v1",
					Kind:               workload.KindJob,
					Name:               "mk-job",
					UID:                jobUID,
					Controller:         &isCtrl,
					BlockOwnerDeletion: &isCtrl,
				}},
			},
			Spec: corev1.PodSpec{
				NodeName:   node,
				Containers: []corev1.Container{{Name: "trainer", Image: image}},
			},
		}
		if terminating {
			p.DeletionTimestamp = &delTS
		}
		return p
	}
	termPod := mkPod("mk-job-2-old", "u-old", "node-a", "img:v1", true)
	if tgt, ok := workload.ResolvePodTarget(termPod); !ok || tgt.WorkloadKind != workload.KindJob || tgt.HibernautName != "mk-job-2" {
		t.Fatalf("unexpected ResolvePodTarget: ok=%v tgt=%+v", ok, tgt)
	}
	fp := workload.ComputePodSpecFingerprint(workload.KindJob, &termPod.Spec)
	mkSM := func(ownerUID types.UID, specFP, activeUID string, withOwner bool) *unstructured.Unstructured {
		metaObj := map[string]interface{}{"name": "mk-job-2", "namespace": "default"}
		if withOwner {
			metaObj["ownerReferences"] = []interface{}{map[string]interface{}{
				"apiVersion": "batch/v1",
				"kind":       workload.KindJob,
				"name":       "mk-job",
				"uid":        string(ownerUID),
				"controller": true,
			}}
		}
		return &unstructured.Unstructured{Object: map[string]interface{}{
			"apiVersion": "hibernaut.gke.io/v1alpha1",
			"kind":       "Hibernaut",
			"metadata":   metaObj,
			"spec": map[string]interface{}{
				"workloadKind":    workload.KindJob,
				"workloadName":    "mk-job",
				"specFingerprint": specFP,
			},
			"status": map[string]interface{}{
				"phase":        "Running",
				"currentNode":  "node-a",
				"activePod":    "mk-job-2-old",
				"activePodUID": activeUID,
			},
		}}
	}
	newCtrl := func(objs []runtime.Object, sm *unstructured.Unstructured, withGang bool) (*Controller, *k8sfake.Clientset, *fake.FakeDynamicClient) {
		k8s := k8sfake.NewSimpleClientset(objs...)
		var dynObjs []runtime.Object
		if sm != nil {
			dynObjs = append(dynObjs, sm)
		}
		dyn := fake.NewSimpleDynamicClient(runtime.NewScheme(), dynObjs...)
		c := newTestGangController(t, k8s, dyn, nil, withGang)
		c.nowFn = func() time.Time { return now }
		return c, k8s, dyn
	}

	// 1. Terminating pod with deleted Job and matching existingSM owner UID + specFingerprint succeeds.
	c, _, dyn := newCtrl([]runtime.Object{termPod}, mkSM(jobUID, fp, "u-old", true), false)
	if skipped, err := c.claimRestoreTargetScoped(ctx, "node-a", "default", termPod.Name, "u-old", "mk-job-2"); err != nil || skipped {
		t.Fatalf("expected terminating claim with matching existingSM to succeed, got skipped=%v err=%v", skipped, err)
	}
	gotSM, _ := dyn.Resource(hibernautGVR).Namespace("default").Get(ctx, "mk-job-2", metav1.GetOptions{})
	if tn, _, _ := unstructured.NestedString(gotSM.Object, "status", "targetNode"); tn != "node-a" {
		t.Fatalf("expected targetNode=node-a, got %q", tn)
	}

	// 2. Non-terminating pod with deleted Job stays forbidden.
	livePod := mkPod("mk-job-2-old", "u-old", "node-a", "img:v1", false)
	c, _, _ = newCtrl([]runtime.Object{livePod}, mkSM(jobUID, fp, "u-old", true), false)
	if _, err := c.claimRestoreTargetScoped(ctx, "node-a", "default", livePod.Name, "u-old", "mk-job-2"); err == nil || !strings.Contains(err.Error(), "forbidden") {
		t.Fatalf("expected non-terminating claim forbidden when Job missing, got %v", err)
	}

	// 3. Mismatched owner UID, missing ownerReference, mismatched specFingerprint, and mismatched activePodUID stay forbidden.
	for name, sm := range map[string]*unstructured.Unstructured{
		"wrong_owner_uid":  mkSM("uid-other-job", fp, "u-old", true),
		"missing_ownerref": mkSM(jobUID, fp, "u-old", false),
		"wrong_fp":         mkSM(jobUID, "deadbeef", "u-old", true),
		"wrong_active_uid": mkSM(jobUID, fp, "u-other", true),
	} {
		c, _, _ = newCtrl([]runtime.Object{termPod}, sm, false)
		if _, err := c.claimRestoreTargetScoped(ctx, "node-a", "default", termPod.Name, "u-old", "mk-job-2"); err == nil || !strings.Contains(err.Error(), "forbidden") {
			t.Fatalf("%s: expected forbidden, got %v", name, err)
		}
	}

	// 4. Superseded terminating pod (newer live non-terminating matching pod exists) stays forbidden.
	replPod := mkPod("mk-job-2-new", "u-new", "node-b", "img:v1", false)
	c, _, _ = newCtrl([]runtime.Object{termPod, replPod}, mkSM(jobUID, fp, "u-old", true), false)
	if _, err := c.claimRestoreTargetScoped(ctx, "node-a", "default", termPod.Name, "u-old", "mk-job-2"); err == nil || !strings.Contains(err.Error(), "superseded") {
		t.Fatalf("expected superseded claim forbidden, got %v", err)
	}

	// 5. Recreated live Job with different UID (not NotFound) stays forbidden even while terminating.
	recreatedJob := &batchv1.Job{ObjectMeta: metav1.ObjectMeta{Name: "mk-job", Namespace: "default", UID: "uid-job-mk-2"}}
	c, _, _ = newCtrl([]runtime.Object{termPod, recreatedJob}, mkSM(jobUID, fp, "u-old", true), false)
	if _, err := c.claimRestoreTargetScoped(ctx, "node-a", "default", termPod.Name, "u-old", "mk-job-2"); err == nil || !strings.Contains(err.Error(), "forbidden") {
		t.Fatalf("expected recreated Job UID mismatch forbidden, got %v", err)
	}

	// 6. Missing existingSM fails closed unless an active cross-cluster gang record matches UID/node/gen.
	c, _, _ = newCtrl([]runtime.Object{termPod}, nil, false)
	if _, err := c.claimRestoreTargetScoped(ctx, "node-a", "default", termPod.Name, "u-old", "mk-job-2"); err == nil || !strings.Contains(err.Error(), "forbidden") {
		t.Fatalf("expected nil existingSM without gang mode forbidden, got %v", err)
	}
	seedGang := func(cross bool, gen uint64, phase gang.Phase, node, uid string) *Controller {
		cc, _, _ := newCtrl([]runtime.Object{termPod}, nil, true)
		rec := gang.NewRecord(&gang.Spec{ID: jobUID, WKey: "default/mk-job", Namespace: "default", RootKind: workload.KindJob, RootName: "mk-job", Size: 4, SurvivorHold: true}, gang.DefaultVIPCIDR, gang.ModeAuto, gang.DefaultHoldTimeout, fp, cross, now)
		rec.Gen = gen
		rec.Phase = phase
		rec.Members[2] = &gang.MemberRecord{Index: 2, PodUID: uid, PodName: termPod.Name, Namespace: "default", NodeName: node, State: gang.MemberPlugged}
		_, _, err := cc.mutateGangRecord(ctx, jobUID, func(_ *gang.Record) (*gang.Record, bool, error) { return rec, true, nil })
		if err != nil {
			t.Fatalf("seed gang: %v", err)
		}
		return cc
	}
	for name, cc := range map[string]*Controller{
		"non_cross_cluster": seedGang(false, 2, gang.PhaseCutting, "node-a", "u-old"),
		"wrong_gen":         seedGang(true, 3, gang.PhaseCutting, "node-a", "u-old"),
		"wrong_node":        seedGang(true, 2, gang.PhaseCutting, "node-b", "u-old"),
		"wrong_uid":         seedGang(true, 2, gang.PhaseCutting, "node-a", "u-other"),
		"suspended_phase":   seedGang(true, 2, gang.PhaseSuspended, "node-a", "u-old"),
	} {
		if _, err := cc.claimRestoreTargetScoped(ctx, "node-a", "default", termPod.Name, "u-old", "mk-job-2"); err == nil || !strings.Contains(err.Error(), "forbidden") {
			t.Fatalf("nil existingSM %s: expected forbidden, got %v", name, err)
		}
	}
	c = seedGang(true, 2, gang.PhaseCutting, "node-a", "u-old")
	if skipped, err := c.claimRestoreTargetScoped(ctx, "node-a", "default", termPod.Name, "u-old", "mk-job-2"); err != nil || !skipped {
		t.Fatalf("expected nil existingSM matching active cross-cluster gang to return skipped=true, got skipped=%v err=%v", skipped, err)
	}
}

func TestGangCutRollbackReportsReasonAndEvent(t *testing.T) {
	ctx := context.Background()
	job, p0 := makeIndexedGangJobAndPod("default", "train-rb", "job-rb", 2, 0, "uid-0", "train-rb-0", "node-0", "10.116.0.5", true)
	_, p1 := makeIndexedGangJobAndPod("default", "train-rb", "job-rb", 2, 1, "uid-1", "train-rb-1", "node-1", "10.116.1.5", true)
	for i, p := range []*corev1.Pod{p0, p1} {
		p.Annotations["hibernaut.gke.io/injected"] = "true"
		p.Annotations[gang.AnnGangID] = "job-rb"
		p.Annotations[gang.AnnGangIndex] = strconv.Itoa(i)
		p.Annotations[gang.AnnGangSize] = "2"
		p.Annotations[gang.AnnGangVIP] = "198.18.0." + strconv.Itoa(i+1)
		p.Annotations[gang.AnnGangGen] = "2"
	}
	kube := k8sfake.NewSimpleClientset(job, p0, p1, makeTestNode("node-0", "10.116.0.0/24"), makeTestNode("node-1", "10.116.1.0/24"))
	dyn := fake.NewSimpleDynamicClient(runtime.NewScheme())
	c := newTestGangController(t, kube, dyn, nil, true)
	spec := &gang.Spec{ID: "job-rb", WKey: "default/train-rb", Namespace: "default", RootKind: "Job", RootName: "train-rb", Size: 2, SurvivorHold: true}
	_, _, err := c.mutateGangRecord(ctx, "job-rb", func(_ *gang.Record) (*gang.Record, bool, error) {
		r := gang.NewRecord(spec, gang.DefaultVIPCIDR, gang.ModeAuto, 60*time.Second, "fp", false, c.now())
		r.Gen = 2
		r.Phase = gang.PhaseQuiescing
		r.Members[0] = &gang.MemberRecord{Index: 0, PodUID: "uid-0", PodName: "train-rb-0", Namespace: "default", NodeName: "node-0", PodIP: "10.116.0.5", HasGPU: true, Victim: true, State: gang.MemberReady}
		r.Members[1] = &gang.MemberRecord{Index: 1, PodUID: "uid-1", PodName: "train-rb-1", Namespace: "default", NodeName: "node-1", PodIP: "10.116.1.5", HasGPU: true, State: gang.MemberReady}
		return r, true, nil
	})
	if err != nil {
		t.Fatalf("seed gang: %v", err)
	}
	raw, _ := json.Marshal(gang.ReportRequest{
		PodNamespace: "default", PodName: "train-rb-0", ExpectedPodUID: "uid-0",
		Gang:     gang.ActionRef{ID: "job-rb", Index: 0, Gen: 2},
		State:    gang.MemberHeld,
		Counters: gang.Counters{Ranks: 8, Min: 10, Max: 10, Flags: gang.GateFlagNCCLSeen | gang.GateFlagConcurrentLaunch},
	})
	var code int
	var resp gang.RPCResponse
	c.handleGangAgentAction(ctx, internalauth.ActionGangReport, "node-0", raw, func(sc int, r any, _ string, _ bool) {
		code = sc
		b, _ := json.Marshal(r)
		_ = json.Unmarshal(b, &resp)
	})
	if code != http.StatusOK || !resp.OK || resp.Directive == nil || resp.Directive.Phase != gang.PhaseRunning {
		t.Fatalf("expected HTTP 200 rollback to Running, got code=%d resp=%+v", code, resp)
	}
	if !strings.Contains(resp.Error, "concurrent NCCL") {
		t.Fatalf("expected rollback reason in RPCResponse.Error, got %q", resp.Error)
	}
	evList, err := kube.CoreV1().Events("default").List(ctx, metav1.ListOptions{})
	if err != nil {
		t.Fatalf("list events: %v", err)
	}
	found := false
	for _, ev := range evList.Items {
		if ev.Reason == "GangCutRolledBack" && ev.Type == corev1.EventTypeWarning && strings.Contains(ev.Message, "flags=0x3") {
			found = true
			break
		}
	}
	if !found {
		t.Fatalf("expected Warning event GangCutRolledBack with flags=0x3, got %+v", evList.Items)
	}
}

func TestGangResetToFormingFanOutReachesUnboundSurvivor(t *testing.T) {
	ctx := context.Background()
	now := metav1.Now()
	mk := func(name, uid, gangID, idx string, phase corev1.PodPhase, deleting bool) *corev1.Pod {
		p := &corev1.Pod{
			ObjectMeta: metav1.ObjectMeta{
				Name: name, Namespace: "default", UID: types.UID(uid),
				Annotations: map[string]string{
					gang.AnnGangID:    gangID,
					gang.AnnGangIndex: idx,
					gang.AnnGangGen:   "6",
				},
			},
			Status: corev1.PodStatus{Phase: phase},
		}
		if deleting {
			p.DeletionTimestamp = &now
		}
		return p
	}
	survivor := mk("train-1", "uid-1", "job-f", "1", corev1.PodRunning, false)
	wrongGang := mk("train-2", "uid-2", "other", "2", corev1.PodRunning, false)
	pending := mk("train-3", "uid-3", "job-f", "3", corev1.PodPending, false)
	deleting := mk("train-4", "uid-4", "job-f", "4", corev1.PodRunning, true)
	kube := k8sfake.NewSimpleClientset(survivor, wrongGang, pending, deleting)
	c := newTestGangController(t, kube, fake.NewSimpleDynamicClient(runtime.NewScheme()), nil, true)
	rec := &gang.Record{
		ID: "job-f", WKey: "default/train", Namespace: "default", RootKind: "Job", RootName: "train",
		Size: 5, VIPCIDR: gang.DefaultVIPCIDR, Gen: 7, Rev: 16, Phase: gang.PhaseForming,
		Members: map[int]*gang.MemberRecord{
			0: {Index: 0, Namespace: "default", PodName: "train-0-new", PodUID: "uid-0-new", State: gang.MemberReady},
			1: {Index: 1, Namespace: "default", PodName: "train-1", PodUID: "", State: gang.MemberPending},
			2: {Index: 2, Namespace: "default", PodName: "train-2", PodUID: "", State: gang.MemberPending},
			3: {Index: 3, Namespace: "default", PodName: "train-3", PodUID: "", State: gang.MemberPending},
			4: {Index: 4, Namespace: "default", PodName: "train-4", PodUID: "", State: gang.MemberPending},
		},
	}
	c.fanOutGangDirectives(ctx, rec)
	got1, _ := kube.CoreV1().Pods("default").Get(ctx, "train-1", metav1.GetOptions{})
	if got1.Annotations[gang.AnnGangGen] != "7" || !strings.Contains(got1.Annotations[gang.AnnGangDirective], `"phase":"Forming"`) {
		t.Fatalf("expected live survivor updated to gen 7 Forming, got %+v", got1.Annotations)
	}
	for _, skip := range []string{"train-2", "train-3", "train-4"} {
		gp, _ := kube.CoreV1().Pods("default").Get(ctx, skip, metav1.GetOptions{})
		if gp.Annotations[gang.AnnGangGen] != "6" {
			t.Fatalf("expected %s skipped, got gen=%s", skip, gp.Annotations[gang.AnnGangGen])
		}
	}
	if !needsDirectiveRepair(rec) {
		t.Fatalf("expected needsDirectiveRepair true for PhaseForming gen>1 with unbound named member")
	}
	recBound := &gang.Record{
		ID: "job-f", Gen: 7, Phase: gang.PhaseForming,
		Members: map[int]*gang.MemberRecord{
			0: {Index: 0, PodName: "train-0-new", PodUID: "uid-0-new"},
			1: {Index: 1, PodName: "train-1", PodUID: "uid-1"},
		},
	}
	if needsDirectiveRepair(recBound) {
		t.Fatalf("expected needsDirectiveRepair false for PhaseForming gen>1 when all members have PodUID")
	}
	recGen1 := *rec
	recGen1.Gen = 1
	if needsDirectiveRepair(&recGen1) {
		t.Fatalf("expected needsDirectiveRepair false for PhaseForming gen=1")
	}

	// Steady-state PhaseForming with synced cached Pods performs 0 live Pods.Get calls for:
	// (a) a bound member with matching UID and synced directive, and
	// (b) unbound slots that are synced, Pending, or absent from cache.
	boundDir, err := gang.DirectiveFor(rec, 0)
	if err != nil {
		t.Fatalf("DirectiveFor bound: %v", err)
	}
	boundRaw, _ := json.Marshal(boundDir)
	boundPod := mk("train-0-new", "uid-0-new", "job-f", "0", corev1.PodRunning, false)
	boundPod.Annotations[gang.AnnGangGen] = "7"
	boundPod.Annotations[gang.AnnGangDirective] = string(boundRaw)
	pendingUnbound := mk("train-3", "uid-3", "job-f", "3", corev1.PodPending, false)
	if _, err := kube.CoreV1().Pods("default").Create(ctx, boundPod, metav1.CreateOptions{}); err != nil {
		t.Fatalf("create boundPod: %v", err)
	}
	podIdx := cache.NewIndexer(cache.MetaNamespaceKeyFunc, cache.Indexers{cache.NamespaceIndex: cache.MetaNamespaceIndexFunc})
	for _, cp := range []*corev1.Pod{boundPod, got1, pendingUnbound} {
		if err := podIdx.Add(cp.DeepCopy()); err != nil {
			t.Fatalf("index cached pod %s: %v", cp.Name, err)
		}
	}
	c.podLister = corelisters.NewPodLister(podIdx)
	c.podInformerSynced = func() bool { return true }
	c.informersSynced.Store(true)
	var liveGets atomic.Int32
	kube.PrependReactor("get", "pods", func(k8stesting.Action) (bool, runtime.Object, error) {
		liveGets.Add(1)
		return false, nil, nil
	})
	recSynced := &gang.Record{
		ID: "job-f", WKey: "default/train", Namespace: "default", RootKind: "Job", RootName: "train",
		Size: 5, VIPCIDR: gang.DefaultVIPCIDR, Gen: 7, Rev: 16, Phase: gang.PhaseForming,
		Members: map[int]*gang.MemberRecord{
			0: {Index: 0, Namespace: "default", PodName: "train-0-new", PodUID: "uid-0-new", State: gang.MemberReady},
			1: {Index: 1, Namespace: "default", PodName: "train-1", PodUID: "", State: gang.MemberPending},
			2: {Index: 2, Namespace: "default", PodName: "train-absent", PodUID: "", State: gang.MemberPending},
			3: {Index: 3, Namespace: "default", PodName: "train-3", PodUID: "", State: gang.MemberPending},
		},
	}
	c.fanOutGangDirectives(ctx, recSynced)
	if liveGets.Load() != 0 {
		t.Fatalf("expected 0 live Pods.Get when cached bound/unbound slots are synced/pending/absent, got %d", liveGets.Load())
	}

	// Once the previously Pending unbound slot flips to Running with a stale directive, fan-out updates it.
	runningNow := pendingUnbound.DeepCopy()
	runningNow.Status.Phase = corev1.PodRunning
	if _, err := kube.CoreV1().Pods("default").Update(ctx, runningNow, metav1.UpdateOptions{}); err != nil {
		t.Fatalf("update train-3 live: %v", err)
	}
	if err := podIdx.Update(runningNow.DeepCopy()); err != nil {
		t.Fatalf("update train-3 cache: %v", err)
	}
	c.fanOutGangDirectives(ctx, recSynced)
	if liveGets.Load() != 1 {
		t.Fatalf("expected exactly 1 live Pods.Get (for train-3 only), got %d", liveGets.Load())
	}
	got3, _ := kube.CoreV1().Pods("default").Get(ctx, "train-3", metav1.GetOptions{})
	if got3.Annotations[gang.AnnGangGen] != "7" || !strings.Contains(got3.Annotations[gang.AnnGangDirective], `"phase":"Forming"`) {
		t.Fatalf("expected train-3 updated to gen 7 Forming after flipping Running, got %+v", got3.Annotations)
	}
}

func TestMultiControllerGangAdmissionAndReconcile(t *testing.T) {
	ctx := context.Background()
	js := &unstructured.Unstructured{
		Object: map[string]interface{}{
			"apiVersion": "jobset.x-k8s.io/v1alpha2",
			"kind":       "JobSet",
			"metadata": map[string]interface{}{
				"name":      "tj-run",
				"namespace": "default",
				"uid":       "js-child-1",
				"ownerReferences": []interface{}{
					map[string]interface{}{
						"apiVersion": "trainer.kubeflow.org/v1alpha1",
						"kind":       "TrainJob",
						"name":       "tj-run",
						"uid":        "tj-uid-1",
						"controller": true,
					},
				},
			},
			"spec": map[string]interface{}{
				"replicatedJobs": []interface{}{
					map[string]interface{}{
						"name":     "init",
						"replicas": int64(1),
						"template": map[string]interface{}{
							"spec": map[string]interface{}{
								"parallelism":    int64(1),
								"completions":    int64(1),
								"completionMode": "Indexed",
								"template":       map[string]interface{}{"spec": map[string]interface{}{}},
							},
						},
					},
					map[string]interface{}{
						"name":      "node",
						"replicas":  int64(1),
						"dependsOn": []interface{}{map[string]interface{}{"name": "init", "status": "Complete"}},
						"template": map[string]interface{}{
							"spec": map[string]interface{}{
								"parallelism":    int64(2),
								"completions":    int64(2),
								"completionMode": "Indexed",
								"template": map[string]interface{}{
									"metadata": map[string]interface{}{
										"annotations": map[string]interface{}{gang.AnnMultiNode: "true"},
									},
									"spec": map[string]interface{}{
										"containers": []interface{}{map[string]interface{}{"name": "main", "image": "example.com/train:v1"}},
									},
								},
							},
						},
					},
				},
			},
		},
	}
	tj := &unstructured.Unstructured{
		Object: map[string]interface{}{
			"apiVersion": "trainer.kubeflow.org/v1alpha1",
			"kind":       "TrainJob",
			"metadata": map[string]interface{}{
				"name":      "tj-run",
				"namespace": "default",
				"uid":       "tj-uid-1",
			},
			"spec": map[string]interface{}{},
		},
	}
	childJob := &batchv1.Job{
		ObjectMeta: metav1.ObjectMeta{
			Name:      "tj-run-node-0",
			Namespace: "default",
			UID:       "job-node-0",
			OwnerReferences: []metav1.OwnerReference{{
				APIVersion: "jobset.x-k8s.io/v1alpha2",
				Kind:       workload.KindJobSet,
				Name:       "tj-run",
				UID:        "js-child-1",
				Controller: ptr.To(true),
			}},
		},
	}
	sm0 := &unstructured.Unstructured{
		Object: map[string]interface{}{
			"apiVersion": "hibernaut.gke.io/v1alpha1",
			"kind":       "Hibernaut",
			"metadata":   map[string]interface{}{"name": "tj-run-node-0", "namespace": "default"},
			"status":     map[string]interface{}{"phase": "Migrating", "lastSnapshotID": "snap-tj-0"},
		},
	}
	kube := k8sfake.NewSimpleClientset(childJob)
	dyn := fake.NewSimpleDynamicClientWithCustomListKinds(runtime.NewScheme(), map[schema.GroupVersionResource]string{
		jobSetGVR:    "JobSetList",
		trainJobGVR:  "TrainJobList",
		hibernautGVR: "HibernautList",
		lwsGVR:       "LeaderWorkerSetList",
	}, js, tj, sm0)
	c := newTestGangController(t, kube, dyn, nil, true)

	pod0 := &corev1.Pod{
		ObjectMeta: metav1.ObjectMeta{
			Name:        "tj-run-node-0-0-xyz",
			Namespace:   "default",
			Annotations: map[string]string{gang.AnnMultiNode: "true"},
			Labels: map[string]string{
				workload.LabelJobSetName:        "tj-run",
				workload.LabelReplicatedJobName: "node",
				workload.LabelJobIndex:          "0",
				workload.LabelCompletionIndex:   "0",
			},
			OwnerReferences: []metav1.OwnerReference{{
				APIVersion:         "batch/v1",
				Kind:               workload.KindJob,
				Name:               "tj-run-node-0",
				UID:                "job-node-0",
				Controller:         ptr.To(true),
				BlockOwnerDeletion: ptr.To(true),
			}},
		},
		Spec: corev1.PodSpec{Containers: []corev1.Container{{Name: "main", Image: "example.com/train:v1"}}},
	}
	gctx, err := c.gangValidateOptIn(ctx, pod0, gangRawPodShape{}, false)
	if err != nil || gctx == nil || gctx.spec.RootKind != workload.KindTrainJob || gctx.hibernautName != "tj-run-node-0" {
		t.Fatalf("unexpected TrainJob gangValidateOptIn: gctx=%+v err=%v", gctx, err)
	}
	rec := gang.NewRecord(gctx.spec, gang.DefaultVIPCIDR, gang.ModeAuto, gang.DefaultHoldTimeout, gctx.specFP, true, time.Now())
	rec.Phase = gang.PhaseCutting
	rec.Gen = 2
	rec.Members[0].Victim = true
	rec.Members[0].PodUID = "pod-uid-0"
	commits := c.reconcileCommittedSnapshots(ctx, rec)
	if len(commits) != 1 || commits[0].snapID != "snap-tj-0" {
		t.Fatalf("expected reconcileCommittedSnapshots to resolve MemberRecord.HibernautName, got %+v", commits)
	}
	// Verify cross-cluster target matching accepts TrainJob -> child JobSet and rejects wrong child UID.
	tgt, ok := workload.ResolvePodTarget(pod0)
	if !ok {
		t.Fatal("expected ResolvePodTarget for TrainJob pod")
	}
	if !matchesCrossClusterGangTarget(rec, tgt, pod0, "js-child-1") {
		t.Fatal("expected matchesCrossClusterGangTarget=true for matching child JobSet UID")
	}
	if matchesCrossClusterGangTarget(rec, tgt, pod0, "wrong-uid") {
		t.Fatal("expected matchesCrossClusterGangTarget=false for mismatched child JobSet UID")
	}

	// Verify multi-worker LWS target resolution stays gated to stamped gang Pods.
	lwsPod := &corev1.Pod{
		ObjectMeta: metav1.ObjectMeta{
			Name:      "serve-0-1",
			Namespace: "default",
			Labels: map[string]string{
				workload.LabelLWSName:        "serve",
				workload.LabelLWSSize:        "2",
				workload.LabelLWSGroupIndex:  "0",
				workload.LabelLWSWorkerIndex: "1",
			},
			OwnerReferences: []metav1.OwnerReference{{
				APIVersion:         "apps/v1",
				Kind:               workload.KindStatefulSet,
				Name:               "serve-0",
				UID:                "sts-0",
				Controller:         ptr.To(true),
				BlockOwnerDeletion: ptr.To(true),
			}},
		},
	}
	if _, ok, _, _, _ := c.resolvePodTargetDetailed(ctx, lwsPod); ok {
		t.Fatal("expected unstamped multi-worker LWS pod to be rejected by resolvePodTargetDetailed")
	}
	lwsPod.Annotations = map[string]string{gang.AnnGangID: string(gang.LWSGroupGangID("lws-1", 0))}
	lt, ok, _, _, _ := c.resolvePodTargetDetailed(ctx, lwsPod)
	if !ok || !lt.FixedPodIdentity || lt.WorkloadKind != workload.KindStatefulSet || lt.WorkloadName != "serve-0" {
		t.Fatalf("expected stamped multi-worker LWS pod to resolve with FixedPodIdentity, got ok=%v target=%+v", ok, lt)
	}
}

func TestGangHardeningRetentionAuthzAndColdRestart(t *testing.T) {
	now := time.Unix(1800000000, 0).UTC()
	ctx := context.Background()

	// HoldM1 retention is bounded strictly by HoldDeadlineUnix.
	holdRec := &gang.Record{CrossCluster: true, Phase: gang.PhaseHoldM1, HoldDeadlineUnix: now.Add(60 * time.Second).Unix()}
	if !shouldRetainDeletedCrossClusterGang(holdRec, now, gang.DefaultSuspendedRetention) {
		t.Fatal("expected active HoldM1 cross-cluster gang retained")
	}
	if shouldRetainDeletedCrossClusterGang(holdRec, now.Add(61*time.Second), gang.DefaultSuspendedRetention) {
		t.Fatal("expected expired HoldM1 cross-cluster gang released")
	}

	// Suspended retention is bounded by SuspendedDeadlineUnix.
	suspRec := &gang.Record{CrossCluster: true, Phase: gang.PhaseSuspended, ManifestDirty: true, SuspendedDeadlineUnix: now.Add(time.Hour).Unix()}
	if !shouldRetainDeletedCrossClusterGang(suspRec, now, gang.DefaultSuspendedRetention) {
		t.Fatal("expected active dirty Suspended gang retained")
	}
	if shouldRetainDeletedCrossClusterGang(suspRec, now.Add(time.Hour), gang.DefaultSuspendedRetention) {
		t.Fatal("expected expired Suspended gang released")
	}

	// Unbound replacement may not report MemberFailed in PhaseResuming or after MemberRestored.
	resumingRec := &gang.Record{Phase: gang.PhaseResuming, Gen: 2}
	member := &gang.MemberRecord{PodUID: "winner-uid", Victim: true, SnapshotGen: 2, SnapshotID: "snap-2", State: gang.MemberRestored}
	if msg := authorizeMemberPodUID(resumingRec, member, "stale-uid", "snap-2", true, false, gang.MemberFailed); msg == "" {
		t.Fatal("expected unbound caller rejected for MemberFailed in PhaseResuming")
	}
	if msg := authorizeMemberPodUID(resumingRec, member, "winner-uid", "snap-2", true, false, gang.MemberFailed); msg != "" {
		t.Fatalf("expected bound caller allowed in PhaseResuming, got %q", msg)
	}
	suspAuthRec := &gang.Record{Phase: gang.PhaseSuspended, Gen: 2}
	if msg := authorizeMemberPodUID(suspAuthRec, member, "stale-uid", "snap-2", true, false, gang.MemberFailed); msg == "" {
		t.Fatal("expected unbound caller rejected for MemberFailed once MemberRestored in PhaseSuspended")
	}

	// Cold restart annotation/status update fires when gangConstrainRestoreTarget clears a snapshot.
	sm := &unstructured.Unstructured{
		Object: map[string]interface{}{
			"apiVersion": "hibernaut.gke.io/v1alpha1",
			"kind":       "Hibernaut",
			"metadata":   map[string]interface{}{"name": "train-0", "namespace": "default"},
			"status":     map[string]interface{}{"phase": "Migrating", "lastSnapshotID": "snap-old"},
		},
	}
	dyn := fake.NewSimpleDynamicClientWithCustomListKinds(runtime.NewScheme(), map[schema.GroupVersionResource]string{
		hibernautGVR: "HibernautList",
	}, sm)
	c := newTestGangController(t, k8sfake.NewSimpleClientset(), dyn, nil, true)
	c.nowFn = func() time.Time { return now }
	spec := &gang.Spec{ID: "g-cold", Namespace: "default", RootKind: workload.KindJob, RootName: "train", Size: 2, Index: 0}
	rec := gang.NewRecord(spec, gang.DefaultVIPCIDR, gang.ModeAuto, gang.DefaultHoldTimeout, "fp", false, now)
	rec.Phase = gang.PhaseRunning
	gctx := &gangAdmissionContext{spec: spec, rec: rec}
	rt, rb := "snap-old", "bkt-a"
	var warns []string
	tgt := workload.Target{Namespace: "default", HibernautName: "train-0", LogicalKey: "default/train-0", WorkloadKind: workload.KindJob, WorkloadName: "train"}
	updatedSM, err := c.gangConstrainRestoreTarget(ctx, gctx, nil, sm, tgt, "train-0", false, &rt, &rb, &warns)
	if err != nil {
		t.Fatalf("gangConstrainRestoreTarget: %v", err)
	}
	if rt != "" || len(warns) == 0 {
		t.Fatalf("expected restore target cleared with warning, got rt=%q warns=%v", rt, warns)
	}
	coldCount, _, _ := unstructured.NestedInt64(updatedSM.Object, "status", "coldRestartCount")
	if coldCount != 1 {
		t.Fatalf("expected coldRestartCount=1, got %d", coldCount)
	}

	// Unclaimed complete manifest expires after UnclaimedManifestTTL.
	expired := &gcsstore.GangState{Complete: true, UpdatedAtUnix: now.Add(-gang.UnclaimedManifestTTL - time.Second).Unix()}
	if !isUnclaimedGangManifestExpired(expired, now, gang.UnclaimedManifestTTL) {
		t.Fatal("expected unclaimed complete manifest past TTL to expire")
	}
	claimed := &gcsstore.GangState{
		Complete:      true,
		UpdatedAtUnix: expired.UpdatedAtUnix,
		Claim:         &gcsstore.GangStateClaim{ClusterID: "c1", ClaimExpiresUnix: now.Add(time.Minute).Unix()},
	}
	if isUnclaimedGangManifestExpired(claimed, now, gang.UnclaimedManifestTTL) {
		t.Fatal("expected actively claimed manifest not to expire")
	}

	// verifyTerminatingMissingOwnerClaim enforces injected=true even when existingSM != nil.
	delNow := metav1.NewTime(now)
	uninjectedPod := &corev1.Pod{
		ObjectMeta: metav1.ObjectMeta{
			Name:              "train-0-abc",
			Namespace:         "default",
			DeletionTimestamp: &delNow,
			OwnerReferences: []metav1.OwnerReference{{
				APIVersion:         "batch/v1",
				Kind:               workload.KindJob,
				Name:               "train",
				UID:                "job-uid",
				Controller:         ptr.To(true),
				BlockOwnerDeletion: ptr.To(true),
			}},
		},
	}
	if reason, err := c.verifyTerminatingMissingOwnerClaim(ctx, tgt, uninjectedPod, sm, "node-1", "pod-uid"); err != nil || !strings.Contains(reason, "not an injected") {
		t.Fatalf("expected uninjected pod rejected with existingSM != nil, got reason=%q err=%v", reason, err)
	}
}

func TestLWSWorkerCROwnershipAcrossRestartAndSingleNodeOrdinals(t *testing.T) {
	ctx := context.Background()
	lws := &unstructured.Unstructured{
		Object: map[string]interface{}{
			"apiVersion": "leaderworkerset.x-k8s.io/v1",
			"kind":       workload.KindLWS,
			"metadata": map[string]interface{}{
				"name":        "run",
				"namespace":   "ml",
				"uid":         "lws-1",
				"annotations": map[string]interface{}{gang.AnnMultiNode: "true"},
			},
			"spec": map[string]interface{}{
				"replicas": int64(2),
				"leaderWorkerTemplate": map[string]interface{}{
					"size": int64(2),
					"workerTemplate": map[string]interface{}{
						"metadata": map[string]interface{}{"labels": map[string]interface{}{labelEnabled: "true"}},
						"spec":     map[string]interface{}{"containers": []interface{}{map[string]interface{}{"name": "c", "image": "img"}}},
					},
				},
			},
		},
	}
	reps1 := int32(1)
	reps2 := int32(2)
	gpuRes := corev1.ResourceRequirements{Limits: corev1.ResourceList{"nvidia.com/gpu": resource.MustParse("1")}}
	leaderSTS := &appsv1.StatefulSet{
		ObjectMeta: metav1.ObjectMeta{
			Name: "run", Namespace: "ml", UID: "lsts-1",
			OwnerReferences: []metav1.OwnerReference{{
				APIVersion: "leaderworkerset.x-k8s.io/v1", Kind: workload.KindLWS, Name: "run", UID: "lws-1", Controller: ptr.To(true),
			}},
		},
		Spec: appsv1.StatefulSetSpec{
			Replicas: &reps2,
			Template: corev1.PodTemplateSpec{
				ObjectMeta: metav1.ObjectMeta{Labels: map[string]string{labelEnabled: "true"}},
				Spec:       corev1.PodSpec{Containers: []corev1.Container{{Name: "c", Image: "img", Resources: gpuRes}}},
			},
		},
	}
	leaderPod1 := &corev1.Pod{
		ObjectMeta: metav1.ObjectMeta{
			Name: "run-1", Namespace: "ml", UID: "lpod-1",
			Labels: map[string]string{workload.LabelLWSName: "run", workload.LabelLWSGroupIndex: "1"},
			OwnerReferences: []metav1.OwnerReference{{
				APIVersion: "apps/v1", Kind: workload.KindStatefulSet, Name: "run", UID: "lsts-1", Controller: ptr.To(true),
			}},
		},
	}
	workerSTS1 := &appsv1.StatefulSet{
		ObjectMeta: metav1.ObjectMeta{
			Name: "run-1", Namespace: "ml", UID: "wsts-1",
			Labels: map[string]string{workload.LabelLWSName: "run", workload.LabelLWSGroupIndex: "1"},
			OwnerReferences: []metav1.OwnerReference{{
				APIVersion: "v1", Kind: workload.KindPod, Name: "run-1", UID: "lpod-1", Controller: ptr.To(true),
			}},
		},
		Spec: appsv1.StatefulSetSpec{
			Replicas: &reps1,
			Ordinals: &appsv1.StatefulSetOrdinals{Start: 1},
			Template: corev1.PodTemplateSpec{
				ObjectMeta: metav1.ObjectMeta{Labels: map[string]string{labelEnabled: "true"}},
				Spec:       corev1.PodSpec{Containers: []corev1.Container{{Name: "c", Image: "img", Resources: gpuRes}}},
			},
		},
	}
	singleSTS := &appsv1.StatefulSet{
		ObjectMeta: metav1.ObjectMeta{
			Name: "solo", Namespace: "ml", UID: "solo-1",
			Annotations: map[string]string{workload.AnnotationAllowStatefulSet: "true"},
		},
		Spec: appsv1.StatefulSetSpec{
			Replicas: &reps1,
			Ordinals: &appsv1.StatefulSetOrdinals{Start: 2},
			Template: corev1.PodTemplateSpec{
				ObjectMeta: metav1.ObjectMeta{Labels: map[string]string{labelEnabled: "true"}},
				Spec:       corev1.PodSpec{Containers: []corev1.Container{{Name: "c", Image: "img", Resources: gpuRes}}},
			},
		},
	}
	scheme := runtime.NewScheme()
	dyn := fake.NewSimpleDynamicClientWithCustomListKinds(scheme, map[schema.GroupVersionResource]string{
		jobSetGVR:               "JobSetList",
		pyTorchJobGVR:           "PyTorchJobList",
		trainJobGVR:             "TrainJobList",
		lwsGVR:                  "LeaderWorkerSetList",
		kueueWorkloadV1Beta2GVR: "WorkloadList",
		kueueWorkloadV1Beta1GVR: "WorkloadList",
		hibernautGVR:            "HibernautList",
	}, lws)
	kube := k8sfake.NewSimpleClientset(leaderSTS, leaderPod1, workerSTS1, singleSTS)
	c := newTestGangController(t, kube, dyn, nil, true)

	desired, _, err := c.collectDesiredMigrations(ctx)
	if err != nil {
		t.Fatalf("collectDesiredMigrations: %v", err)
	}
	wSMName := workload.FixedPodMigrationName(workload.KindStatefulSet, "run-1-1")
	wDM, ok := desired["ml/"+wSMName]
	if !ok {
		t.Fatalf("expected worker desired migration %s, got keys %v", wSMName, reflect.ValueOf(desired).MapKeys())
	}
	if wDM.OwnerKind != workload.KindLWS || wDM.OwnerName != "run" || wDM.OwnerUID != "lws-1" {
		t.Fatalf("expected worker CR anchored on LeaderWorkerSet run/lws-1, got %s/%s/%s", wDM.OwnerKind, wDM.OwnerName, wDM.OwnerUID)
	}
	// Single-node StatefulSet honors absolute spec.ordinals.start for CR naming.
	soloSM2 := workload.FixedPodMigrationName(workload.KindStatefulSet, "solo-2")
	soloSM0 := workload.FixedPodMigrationName(workload.KindStatefulSet, "solo-0")
	if _, ok := desired["ml/"+soloSM2]; !ok {
		t.Fatalf("expected single-node StatefulSet CR %s with ordinals.start=2", soloSM2)
	}
	if _, ok := desired["ml/"+soloSM0]; ok {
		t.Fatalf("unexpected 0-based single-node StatefulSet CR %s with ordinals.start=2", soloSM0)
	}

	workerSM, _, _, _, bErr := c.buildHydratedHibernautDeferringCleanup(ctx, wDM, true, false)
	if bErr != nil {
		t.Fatalf("buildHydratedHibernautDeferringCleanup: %v", bErr)
	}
	// Worker CR stays live during group restart even while workerSTS is deleted.
	_ = kube.AppsV1().StatefulSets("ml").Delete(ctx, "run-1", metav1.DeleteOptions{})
	if live, lErr := c.isMigrationDesiredLiveInAPIServer(ctx, workerSM); lErr != nil || !live {
		t.Fatalf("expected worker CR preserved while workerSTS absent under live LWS, got live=%v err=%v", live, lErr)
	}
	// Recreating leaderPod and workerSTS with new UIDs matches the existing worker CR without reset.
	leaderPod2 := leaderPod1.DeepCopy()
	leaderPod2.UID = "lpod-2"
	_, _ = kube.CoreV1().Pods("ml").Update(ctx, leaderPod2, metav1.UpdateOptions{})
	workerSTS2 := workerSTS1.DeepCopy()
	workerSTS2.UID = "wsts-2"
	workerSTS2.OwnerReferences[0].UID = "lpod-2"
	_, _ = kube.AppsV1().StatefulSets("ml").Create(ctx, workerSTS2, metav1.CreateOptions{})
	workerPod2 := &corev1.Pod{
		ObjectMeta: metav1.ObjectMeta{
			Name: "run-1-1", Namespace: "ml", UID: "wpod-2",
			Labels: map[string]string{workload.LabelLWSName: "run", workload.LabelLWSGroupIndex: "1", workload.LabelLWSWorkerIndex: "1", workload.LabelLWSSize: "2"},
			OwnerReferences: []metav1.OwnerReference{{
				APIVersion: "apps/v1", Kind: workload.KindStatefulSet, Name: "run-1", UID: "wsts-2", Controller: ptr.To(true), BlockOwnerDeletion: ptr.To(true),
			}},
		},
		Spec: corev1.PodSpec{Containers: []corev1.Container{{Name: "c", Image: "img", Resources: gpuRes}}},
	}
	target := workload.Target{Namespace: "ml", HibernautName: wSMName, WorkloadKind: workload.KindStatefulSet, WorkloadName: "run-1", ReplicaKey: "run-1-1", FixedPodIdentity: true}
	matches, recreated, spoof, oErr := c.evaluateHibernautWorkloadOwnerMatch(ctx, workerSM, target, workerPod2)
	if oErr != nil || !matches || recreated || spoof != "" {
		t.Fatalf("expected worker CR preserved across workerSTS UID recreate, got matches=%v recreated=%v spoof=%q err=%v", matches, recreated, spoof, oErr)
	}
	// Scaling LWS replicas from 2 to 1 drops group 1 worker CR from live desired set.
	lwsScaled := lws.DeepCopy()
	_ = unstructured.SetNestedField(lwsScaled.Object, int64(1), "spec", "replicas")
	_, _ = dyn.Resource(lwsGVR).Namespace("ml").Update(ctx, lwsScaled, metav1.UpdateOptions{})
	if live, lErr := c.isMigrationDesiredLiveInAPIServer(ctx, workerSM); lErr != nil || live {
		t.Fatalf("expected group-1 worker CR GC-eligible after scale to 1, got live=%v err=%v", live, lErr)
	}
	// Deleting LWS marks worker CR eligible for GC; recreating LWS with a new UID flags recreated=true.
	lwsRecreated := lws.DeepCopy()
	lwsRecreated.SetUID("lws-2")
	_, _ = dyn.Resource(lwsGVR).Namespace("ml").Update(ctx, lwsRecreated, metav1.UpdateOptions{})
	leaderSTS2 := leaderSTS.DeepCopy()
	leaderSTS2.OwnerReferences[0].UID = "lws-2"
	_, _ = kube.AppsV1().StatefulSets("ml").Update(ctx, leaderSTS2, metav1.UpdateOptions{})
	if matches, recreated, spoof, oErr := c.evaluateHibernautWorkloadOwnerMatch(ctx, workerSM, target, workerPod2); oErr != nil || matches || !recreated || spoof != "" {
		t.Fatalf("expected recreated=true on new LWS UID, got matches=%v recreated=%v spoof=%q err=%v", matches, recreated, spoof, oErr)
	}
	_ = dyn.Resource(lwsGVR).Namespace("ml").Delete(ctx, "run", metav1.DeleteOptions{})
	if live, lErr := c.isMigrationDesiredLiveInAPIServer(ctx, workerSM); lErr != nil || live {
		t.Fatalf("expected worker CR GC-eligible after LWS delete, got live=%v err=%v", live, lErr)
	}
}

func TestCrossClusterManifestTenantIsolationAndLongTTL(t *testing.T) {
	ctx := context.Background()
	now := time.Unix(1800000000, 0).UTC()
	var (
		mu      sync.Mutex
		objects = map[string][]byte{}
	)
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		mu.Lock()
		defer mu.Unlock()
		switch r.Method {
		case http.MethodGet:
			if strings.HasSuffix(r.URL.Path, "/o") {
				var items []map[string]any
				for name := range objects {
					items = append(items, map[string]any{"name": name, "generation": "1", "updated": now.Format(time.RFC3339)})
				}
				_ = json.NewEncoder(w).Encode(map[string]any{"items": items})
				return
			}
			key := r.URL.Path[strings.Index(r.URL.Path, "/o/")+3:]
			data, ok := objects[key]
			if !ok {
				http.NotFound(w, r)
				return
			}
			if r.URL.Query().Get("alt") == "media" {
				w.Header().Set("x-goog-generation", "1")
				_, _ = w.Write(data)
				return
			}
			_ = json.NewEncoder(w).Encode(map[string]any{"name": key, "generation": "1"})
		case http.MethodPost:
			name := r.URL.Query().Get("name")
			body, _ := io.ReadAll(r.Body)
			objects[name] = body
			sum := crc32.Checksum(body, crc32.MakeTable(crc32.Castagnoli))
			var sumBuf [4]byte
			binary.BigEndian.PutUint32(sumBuf[:], sum)
			_ = json.NewEncoder(w).Encode(map[string]any{"name": name, "generation": "1", "size": strconv.Itoa(len(body)), "crc32c": base64.StdEncoding.EncodeToString(sumBuf[:])})
		default:
			http.Error(w, "unsupported", http.StatusMethodNotAllowed)
		}
	}))
	defer srv.Close()

	gcs := newTestGCSClientForController(t, srv.URL, "bkt")
	c := newTestGangController(t, k8sfake.NewSimpleClientset(), nil, gcs, true)
	c.nowFn = func() time.Time { return now }
	c.defaultMaxSnapshotAge = 72 * time.Hour

	victimSpec := &gang.Spec{ID: "v-uid", WKey: "ns-b/train", Namespace: "ns-b", RootKind: workload.KindJob, RootName: "train", Size: 1, SurvivorHold: true}
	victimState := gcsstore.GangState{
		WKey:          "ns-b/train",
		Namespace:     "ns-b",
		RootKind:      workload.KindJob,
		RootName:      "train",
		Gen:           2,
		Size:          1,
		VIPCIDR:       gang.DefaultVIPCIDR,
		Complete:      true,
		Members:       []gcsstore.GangStateMember{{Index: 0, LogicalKey: c.gangMemberLogicalKey(victimSpec, 0), SnapshotID: "snap-v", Bucket: "bkt"}},
		UpdatedAtUnix: now.Add(-36 * time.Hour).Unix(),
	}
	if err := gcs.SaveGangStateCAS(ctx, victimState, "0"); err != nil {
		t.Fatal(err)
	}

	// Attacker in ns-a cannot hydrate, overwrite, or tombstone ns-b's manifest.
	attackerSpec := &gang.Spec{ID: "a-uid", WKey: "ns-b/train", Namespace: "ns-a", RootKind: workload.KindJob, RootName: "train", Size: 1}
	if rec, _, _, _, _, err := c.hydrateGangFromBucket(ctx, nil, attackerSpec, gang.ModeAuto, gang.DefaultHoldTimeout, "", false); err != nil || rec != nil {
		t.Fatalf("expected cross-ns hydration rejected, got rec=%+v err=%v", rec, err)
	}
	attackerRec := &gang.Record{ID: "a-uid", WKey: "ns-b/train", Namespace: "ns-a", RootKind: workload.KindJob, RootName: "train", Gen: 3, Size: 1, CrossCluster: true, ManifestDirty: true, Members: map[int]*gang.MemberRecord{0: {SnapshotID: "evil", SnapshotGen: 3}}}
	if err := c.syncGangManifest(ctx, attackerRec); err == nil {
		t.Fatal("expected syncGangManifest to refuse cross-ns overwrite")
	}
	attackerRec.ManifestDirty = false
	attackerRec.ManifestTombstone = true
	attackerRec.ManifestGen = 2
	if err := c.syncGangManifest(ctx, attackerRec); err == nil {
		t.Fatal("expected tombstoneGangManifest to refuse cross-ns tombstone")
	}
	otherRoot := &gang.Record{ID: "b2-uid", WKey: "ns-b/train", Namespace: "ns-b", RootKind: workload.KindJob, RootName: "other", Gen: 3, Size: 1, CrossCluster: true, ManifestDirty: true, Members: map[int]*gang.MemberRecord{0: {SnapshotID: "evil", SnapshotGen: 3}}}
	if err := c.syncGangManifest(ctx, otherRoot); err == nil {
		t.Fatal("expected syncGangManifest to refuse different RootName overwrite")
	}

	// 36h unclaimed manifest stays pinned and hydrates with 72h SuspendedDeadlineUnix when defaultMaxSnapshotAge=72h.
	if pinned, err := c.isSnapshotPinnedByGangManifest(ctx, "snap-v"); err != nil || !pinned {
		t.Fatalf("expected 36h manifest pinned with 72h defaultMaxSnapshotAge, got pinned=%v err=%v", pinned, err)
	}
	rec, _, _, _, _, err := c.hydrateGangFromBucket(ctx, nil, victimSpec, gang.ModeAuto, gang.DefaultHoldTimeout, "", false)
	if err != nil || rec == nil {
		t.Fatalf("expected 36h manifest hydrated under 72h TTL, got rec=%+v err=%v", rec, err)
	}
	if want := now.Add(72 * time.Hour).Unix(); rec.SuspendedDeadlineUnix != want {
		t.Fatalf("expected SuspendedDeadlineUnix=%d, got %d", want, rec.SuspendedDeadlineUnix)
	}
	c.defaultMaxSnapshotAge = 12 * time.Hour
	if got := c.effectiveGangUnclaimedTTL(); got != gang.UnclaimedManifestTTL {
		t.Fatalf("expected 24h floor for 12h defaultMaxSnapshotAge, got %s", got)
	}
}

func TestFullGangPhaseCuttingDrivesEscalation(t *testing.T) {
	ctx := context.Background()
	now := time.Unix(1800000000, 0).UTC()
	comp := int32(2)
	job := &batchv1.Job{
		ObjectMeta: metav1.ObjectMeta{Name: "fg", Namespace: "default", UID: "fg-uid"},
		Spec:       batchv1.JobSpec{Parallelism: &comp, Completions: &comp},
	}
	survivor := &corev1.Pod{
		ObjectMeta: metav1.ObjectMeta{
			Name:        "fg-1",
			Namespace:   "default",
			UID:         "pod-1",
			Annotations: map[string]string{gang.AnnGangDirective: `{"gen":2,"phase":"Cutting","capture":true}`},
		},
	}
	kube := k8sfake.NewSimpleClientset(job, survivor)
	c := newTestGangController(t, kube, nil, nil, true)
	c.nowFn = func() time.Time { return now }
	spec := &gang.Spec{ID: "fg-uid", WKey: "default/fg", Namespace: "default", RootKind: workload.KindJob, RootName: "fg", Size: 2}
	rec := gang.NewRecord(spec, gang.DefaultVIPCIDR, gang.ModeFullGang, gang.DefaultHoldTimeout, "fp", false, now)
	rec.Phase = gang.PhaseCutting
	rec.CutMode = gang.ModeFullGang
	rec.Gen = 2
	rec.CutDeadlineUnix = now.Add(5 * time.Minute).Unix()
	rec.Members[0] = &gang.MemberRecord{Index: 0, Namespace: "default", PodName: "fg-0", PodUID: "pod-0", Victim: true, State: gang.MemberCommitted, SnapshotID: "s0", SnapshotGen: 2}
	rec.Members[1] = &gang.MemberRecord{Index: 1, Namespace: "default", PodName: "fg-1", PodUID: "pod-1", Victim: true, State: gang.MemberPlugged}
	if _, _, err := c.mutateGangRecord(ctx, "fg-uid", func(*gang.Record) (*gang.Record, bool, error) { return rec, true, nil }); err != nil {
		t.Fatal(err)
	}
	c.runGangTickOnce(ctx)
	if _, err := kube.CoreV1().Pods("default").Get(ctx, "fg-1", metav1.GetOptions{}); !apierrors.IsNotFound(err) {
		t.Fatalf("expected full-gang PhaseCutting tick to delete survivor pod fg-1, err=%v", err)
	}
}

func TestTrainJobMetadataEvictionAndTombstone(t *testing.T) {
	ctx := context.Background()
	tj := &unstructured.Unstructured{
		Object: map[string]interface{}{
			"apiVersion": "trainer.kubeflow.org/v1alpha1",
			"kind":       workload.KindTrainJob,
			"metadata": map[string]interface{}{
				"name":      "tj-run",
				"namespace": "ml",
				"uid":       "tj-1",
				"labels":    map[string]interface{}{labelEnabled: "true"},
				"annotations": map[string]interface{}{
					gang.AnnMultiNode:               "true",
					workload.AnnotationCrossCluster: "true",
					workload.AnnotationWorkloadKey:  "ml/shared-tj",
				},
			},
			"status": map[string]interface{}{
				"conditions": []interface{}{map[string]interface{}{"type": "Complete", "status": "True"}},
			},
		},
	}
	js := &unstructured.Unstructured{
		Object: map[string]interface{}{
			"apiVersion": "jobset.x-k8s.io/v1alpha2",
			"kind":       workload.KindJobSet,
			"metadata": map[string]interface{}{
				"name":      "tj-run",
				"namespace": "ml",
				"uid":       "js-1",
				"ownerReferences": []interface{}{map[string]interface{}{
					"apiVersion": "trainer.kubeflow.org/v1alpha1",
					"kind":       workload.KindTrainJob,
					"name":       "tj-run",
					"uid":        "tj-1",
					"controller": true,
				}},
			},
			"spec": map[string]interface{}{
				"replicatedJobs": []interface{}{
					map[string]interface{}{
						"name":     "node",
						"replicas": int64(1),
						"template": map[string]interface{}{
							"spec": map[string]interface{}{
								"parallelism":    int64(2),
								"completions":    int64(2),
								"completionMode": "Indexed",
								"template": map[string]interface{}{
									"spec": map[string]interface{}{
										"containers": []interface{}{map[string]interface{}{
											"name":      "c",
											"image":     "img",
											"resources": map[string]interface{}{"limits": map[string]interface{}{"nvidia.com/gpu": "1"}},
										}},
									},
								},
							},
						},
					},
				},
			},
		},
	}
	kw := &unstructured.Unstructured{
		Object: map[string]interface{}{
			"apiVersion": "kueue.x-k8s.io/v1beta2",
			"kind":       "Workload",
			"metadata": map[string]interface{}{
				"name":      "wl-tj",
				"namespace": "ml",
				"ownerReferences": []interface{}{map[string]interface{}{
					"apiVersion": "trainer.kubeflow.org/v1alpha1",
					"kind":       workload.KindTrainJob,
					"name":       "tj-run",
					"uid":        "tj-1",
					"controller": true,
				}},
			},
			"status": map[string]interface{}{
				"conditions": []interface{}{map[string]interface{}{"type": "Evicted", "status": "True", "reason": "Preempted"}},
			},
		},
	}
	scheme := runtime.NewScheme()
	dyn := fake.NewSimpleDynamicClientWithCustomListKinds(scheme, map[schema.GroupVersionResource]string{
		jobSetGVR:               "JobSetList",
		pyTorchJobGVR:           "PyTorchJobList",
		trainJobGVR:             "TrainJobList",
		lwsGVR:                  "LeaderWorkerSetList",
		kueueWorkloadV1Beta2GVR: "WorkloadList",
		kueueWorkloadV1Beta1GVR: "WorkloadList",
		hibernautGVR:            "HibernautList",
	}, tj, js, kw)
	c := newTestGangController(t, k8sfake.NewSimpleClientset(), dyn, nil, true)

	desired, _, err := c.collectDesiredMigrations(ctx)
	if err != nil {
		t.Fatalf("collectDesiredMigrations: %v", err)
	}
	sm0 := workload.ReplicaMigrationName(workload.KindJobSet, "tj-run", "node", 0, 0)
	dm, ok := desired["ml/"+sm0]
	if !ok {
		t.Fatalf("expected TrainJob child migration %s, got %v", sm0, reflect.ValueOf(desired).MapKeys())
	}
	if !dm.CrossCluster || !dm.KueueEvicted || dm.LogicalKey != "ml/shared-tj/node-0" {
		t.Fatalf("expected TrainJob metadata and eviction inherited, got cross=%v evicted=%v lk=%q", dm.CrossCluster, dm.KueueEvicted, dm.LogicalKey)
	}
	tjSM, _, _, _, bErr := c.buildHydratedHibernautDeferringCleanup(ctx, dm, true, false)
	if bErr != nil {
		t.Fatalf("buildHydratedHibernautDeferringCleanup: %v", bErr)
	}
	if live, lErr := c.isMigrationDesiredLiveInAPIServer(ctx, tjSM); lErr != nil || !live {
		t.Fatalf("expected TrainJob child migration live via inherited enabled label, got live=%v err=%v", live, lErr)
	}
	if !unstructuredParentSucceeded(workload.KindTrainJob, tj) {
		t.Fatal("expected unstructuredParentSucceeded=true for Complete TrainJob")
	}
	c.recordParentTombstone(workload.KindTrainJob, tj)
	if !c.completedWorkloadRemembered(workload.KindTrainJob, "ml", "tj-run", "tj-1") {
		t.Fatal("expected TrainJob completion tombstone recorded")
	}
	tjTpl := &unstructured.Unstructured{
		Object: map[string]interface{}{
			"spec": map[string]interface{}{
				"labels": map[string]interface{}{labelEnabled: "true"},
			},
		},
	}
	if !unstructuredParentTemplateEnabled(workload.KindTrainJob, tjTpl) {
		t.Fatal("expected unstructuredParentTemplateEnabled=true for TrainJob spec.labels")
	}
}

func TestControllerGangReaderLiveGetOnStaleCacheUID(t *testing.T) {
	ctx := context.Background()
	staleJob := &batchv1.Job{ObjectMeta: metav1.ObjectMeta{Name: "j", Namespace: "default", UID: "old-uid"}}
	freshJob := &batchv1.Job{ObjectMeta: metav1.ObjectMeta{Name: "j", Namespace: "default", UID: "new-uid"}}
	kube := k8sfake.NewSimpleClientset(freshJob)
	var liveGets atomic.Int32
	kube.PrependReactor("get", "jobs", func(k8stesting.Action) (bool, runtime.Object, error) {
		liveGets.Add(1)
		return false, nil, nil
	})
	indexer := cache.NewIndexer(cache.MetaNamespaceKeyFunc, cache.Indexers{cache.NamespaceIndex: cache.MetaNamespaceIndexFunc})
	if err := indexer.Add(staleJob); err != nil {
		t.Fatal(err)
	}
	c := newTestGangController(t, kube, nil, nil, true)
	c.jobLister = batchlisters.NewJobLister(indexer)
	c.jobInformerSynced = func() bool { return true }
	c.informersSynced.Store(true)

	r := controllerGangReader{c: c}
	gotCached, err := r.GetJob(ctx, "default", "j", "old-uid")
	if err != nil || gotCached.UID != "old-uid" || liveGets.Load() != 0 {
		t.Fatalf("expected cache hit with 0 live GETs, got uid=%s gets=%d err=%v", gotCached.UID, liveGets.Load(), err)
	}
	gotFresh, err := r.GetJob(ctx, "default", "j", "new-uid")
	if err != nil || gotFresh.UID != "new-uid" || liveGets.Load() != 1 {
		t.Fatalf("expected 1 live GET on UID mismatch returning new-uid, got uid=%s gets=%d err=%v", gotFresh.UID, liveGets.Load(), err)
	}
}

func TestGangDriveEscalationSkipsKueueWhenSuspendedOrDeleted(t *testing.T) {
	ctx := context.Background()
	now := time.Unix(1800000000, 0).UTC()
	wl := &unstructured.Unstructured{
		Object: map[string]interface{}{
			"apiVersion": "kueue.x-k8s.io/v1beta2",
			"kind":       "Workload",
			"metadata": map[string]interface{}{
				"name":      "wl-fg",
				"namespace": "default",
				"ownerReferences": []interface{}{map[string]interface{}{
					"apiVersion": "batch/v1",
					"kind":       workload.KindJob,
					"name":       "fg",
					"uid":        "fg-uid",
					"controller": true,
				}},
			},
			"status": map[string]interface{}{},
		},
	}
	scheme := runtime.NewScheme()
	dyn := fake.NewSimpleDynamicClientWithCustomListKinds(scheme, map[schema.GroupVersionResource]string{
		kueueWorkloadV1Beta2GVR: "WorkloadList",
		kueueWorkloadV1Beta1GVR: "WorkloadList",
	}, wl)
	var updates atomic.Int32
	dyn.PrependReactor("update", "workloads", func(k8stesting.Action) (bool, runtime.Object, error) {
		updates.Add(1)
		return false, nil, nil
	})
	c := newTestGangController(t, k8sfake.NewSimpleClientset(), dyn, nil, true)
	spec := &gang.Spec{ID: "fg-uid", WKey: "default/fg", Namespace: "default", RootKind: workload.KindJob, RootName: "fg", Size: 2}
	rec := gang.NewRecord(spec, gang.DefaultVIPCIDR, gang.ModeFullGang, gang.DefaultHoldTimeout, "fp", false, now)
	rec.Phase = gang.PhaseCutting
	rec.CutMode = gang.ModeFullGang

	for _, rs := range []gang.RootState{
		{Exists: true, Evicted: true},
		{Exists: true, Suspended: true},
		{Exists: true, Deleted: true},
	} {
		c.driveGangEscalation(ctx, rec, spec, rs)
	}
	if updates.Load() != 0 {
		t.Fatalf("expected 0 Kueue workload updates for evicted/suspended/deleted root, got %d", updates.Load())
	}
	c.driveGangEscalation(ctx, rec, spec, gang.RootState{Exists: true})
	if updates.Load() != 1 {
		t.Fatalf("expected 1 Kueue workload update for active non-evicted root, got %d", updates.Load())
	}
}

func TestEvictKueueWorkloadForMigrationWithBackoff(t *testing.T) {
	ctx := context.Background()
	newWL := func(extraStatus map[string]interface{}) *unstructured.Unstructured {
		st := map[string]interface{}{
			"conditions": []interface{}{
				map[string]interface{}{"type": "Admitted", "status": "True", "reason": "Admitted"},
			},
		}
		for k, v := range extraStatus {
			st[k] = v
		}
		return &unstructured.Unstructured{
			Object: map[string]interface{}{
				"apiVersion": "kueue.x-k8s.io/v1beta2",
				"kind":       "Workload",
				"metadata": map[string]interface{}{
					"name":      "wl-ray",
					"namespace": "default",
					"ownerReferences": []interface{}{map[string]interface{}{
						"apiVersion": "ray.io/v1",
						"kind":       "RayCluster",
						"name":       "rc-1",
						"uid":        "rc-uid",
						"controller": true,
					}},
				},
				"status": st,
			},
		}
	}
	assertEvictedPodsReadyTimeout := func(t *testing.T, wl *unstructured.Unstructured) {
		t.Helper()
		conds, _, _ := unstructured.NestedSlice(wl.Object, "status", "conditions")
		for _, raw := range conds {
			cm, ok := raw.(map[string]interface{})
			if ok && cm["type"] == "Evicted" && cm["status"] == "True" && cm["reason"] == "PodsReadyTimeout" {
				return
			}
		}
		t.Fatalf("expected Evicted=True reason=PodsReadyTimeout, got conditions=%#v", conds)
	}
	listKinds := map[schema.GroupVersionResource]string{
		kueueWorkloadV1Beta2GVR: "WorkloadList",
		kueueWorkloadV1Beta1GVR: "WorkloadList",
	}
	dm := desiredMigration{
		Namespace:    "default",
		Name:         "rc-1-headgroup-0",
		WorkloadKind: "RayCluster",
		WorkloadName: "rc-1",
		OwnerUID:     "rc-uid",
	}

	t.Run("no backoff omits requeueState", func(t *testing.T) {
		dyn := fake.NewSimpleDynamicClientWithCustomListKinds(runtime.NewScheme(), listKinds, newWL(nil))
		c := newTestGangController(t, k8sfake.NewSimpleClientset(), dyn, nil, true)
		if !c.evictKueueWorkloadForMigrationWithBackoff(ctx, dm, "spot", false) {
			t.Fatal("expected eviction to succeed")
		}
		got, err := dyn.Resource(kueueWorkloadV1Beta2GVR).Namespace("default").Get(ctx, "wl-ray", metav1.GetOptions{})
		if err != nil {
			t.Fatalf("get workload: %v", err)
		}
		assertEvictedPodsReadyTimeout(t, got)
		if rq, found, _ := unstructured.NestedMap(got.Object, "status", "requeueState"); found {
			t.Fatalf("expected status.requeueState omitted, got %#v", rq)
		}
	})

	t.Run("no backoff preserves pre-existing requeueState", func(t *testing.T) {
		const prevAt = "2026-12-14T15:00:00Z"
		dyn := fake.NewSimpleDynamicClientWithCustomListKinds(runtime.NewScheme(), listKinds, newWL(map[string]interface{}{
			"requeueState": map[string]interface{}{"count": int64(2), "requeueAt": prevAt},
		}))
		c := newTestGangController(t, k8sfake.NewSimpleClientset(), dyn, nil, true)
		if !c.evictKueueWorkloadForMigrationWithBackoff(ctx, dm, "spot", false) {
			t.Fatal("expected eviction to succeed")
		}
		got, err := dyn.Resource(kueueWorkloadV1Beta2GVR).Namespace("default").Get(ctx, "wl-ray", metav1.GetOptions{})
		if err != nil {
			t.Fatalf("get workload: %v", err)
		}
		assertEvictedPodsReadyTimeout(t, got)
		cnt, _, _ := unstructured.NestedInt64(got.Object, "status", "requeueState", "count")
		at, _, _ := unstructured.NestedString(got.Object, "status", "requeueState", "requeueAt")
		if cnt != 2 || at != prevAt {
			t.Fatalf("expected existing requeueState preserved (2, %s), got (%d, %s)", prevAt, cnt, at)
		}
	})

	t.Run("with backoff writes 90s requeueState", func(t *testing.T) {
		dyn := fake.NewSimpleDynamicClientWithCustomListKinds(runtime.NewScheme(), listKinds, newWL(nil))
		c := newTestGangController(t, k8sfake.NewSimpleClientset(), dyn, nil, true)
		before := c.now().UTC().Truncate(time.Second)
		if !c.evictKueueWorkloadForMigrationWithBackoff(ctx, dm, "spot", true) {
			t.Fatal("expected eviction to succeed")
		}
		got, err := dyn.Resource(kueueWorkloadV1Beta2GVR).Namespace("default").Get(ctx, "wl-ray", metav1.GetOptions{})
		if err != nil {
			t.Fatalf("get workload: %v", err)
		}
		assertEvictedPodsReadyTimeout(t, got)
		cnt, _, _ := unstructured.NestedInt64(got.Object, "status", "requeueState", "count")
		atStr, _, _ := unstructured.NestedString(got.Object, "status", "requeueState", "requeueAt")
		at, err := time.Parse(time.RFC3339, atStr)
		if err != nil || cnt != 1 || at.Before(before.Add(89*time.Second)) {
			t.Fatalf("expected requeueState count=1 and requeueAt>=+89s, got count=%d requeueAt=%q err=%v", cnt, atStr, err)
		}
	})
}

func TestDriveGangEscalationRequeueBackoffByCrossCluster(t *testing.T) {
	ctx := context.Background()
	now := time.Unix(1800000000, 0).UTC()
	listKinds := map[schema.GroupVersionResource]string{
		kueueWorkloadV1Beta2GVR: "WorkloadList",
		kueueWorkloadV1Beta1GVR: "WorkloadList",
	}
	for _, crossCluster := range []bool{false, true} {
		wl := &unstructured.Unstructured{
			Object: map[string]interface{}{
				"apiVersion": "kueue.x-k8s.io/v1beta2",
				"kind":       "Workload",
				"metadata": map[string]interface{}{
					"name":      "wl-fg",
					"namespace": "default",
					"ownerReferences": []interface{}{map[string]interface{}{
						"apiVersion": "ray.io/v1",
						"kind":       "RayCluster",
						"name":       "fg",
						"uid":        "fg-uid",
						"controller": true,
					}},
				},
				"status": map[string]interface{}{},
			},
		}
		dyn := fake.NewSimpleDynamicClientWithCustomListKinds(runtime.NewScheme(), listKinds, wl)
		c := newTestGangController(t, k8sfake.NewSimpleClientset(), dyn, nil, true)
		spec := &gang.Spec{ID: "fg-uid", WKey: "default/fg", Namespace: "default", RootKind: "RayCluster", RootName: "fg", Size: 2}
		rec := gang.NewRecord(spec, gang.DefaultVIPCIDR, gang.ModeFullGang, gang.DefaultHoldTimeout, "fp", crossCluster, now)
		rec.Phase = gang.PhaseCutting
		rec.CutMode = gang.ModeFullGang
		rec.LastReason = "spot"
		c.driveGangEscalation(ctx, rec, spec, gang.RootState{Exists: true})

		got, err := dyn.Resource(kueueWorkloadV1Beta2GVR).Namespace("default").Get(ctx, "wl-fg", metav1.GetOptions{})
		if err != nil {
			t.Fatalf("crossCluster=%v: get workload: %v", crossCluster, err)
		}
		_, found, _ := unstructured.NestedMap(got.Object, "status", "requeueState")
		if found != crossCluster {
			t.Fatalf("crossCluster=%v: requeueState found=%v, want %v", crossCluster, found, crossCluster)
		}
	}
}

func TestGangLWSLeaderCutForcesFullGangAndWorkerKeepsSurvivorHold(t *testing.T) {
	ctx := context.Background()
	lws := &unstructured.Unstructured{
		Object: map[string]interface{}{
			"apiVersion": "leaderworkerset.x-k8s.io/v1",
			"kind":       workload.KindLWS,
			"metadata": map[string]interface{}{
				"name":        "run",
				"namespace":   "ml",
				"uid":         "lws-1",
				"annotations": map[string]interface{}{gang.AnnMultiNode: "true"},
			},
			"spec": map[string]interface{}{
				"replicas": int64(1),
				"leaderWorkerTemplate": map[string]interface{}{
					"size":           int64(3),
					"restartPolicy":  "None",
					"workerTemplate": map[string]interface{}{"spec": map[string]interface{}{}},
				},
			},
		},
	}
	gangID := gang.LWSGroupGangID("lws-1", 0)
	leaderSTS := &appsv1.StatefulSet{
		ObjectMeta: metav1.ObjectMeta{
			Name: "run", Namespace: "ml", UID: "lsts-1",
			OwnerReferences: []metav1.OwnerReference{{
				APIVersion: "leaderworkerset.x-k8s.io/v1", Kind: workload.KindLWS, Name: "run", UID: "lws-1", Controller: ptr.To(true),
			}},
		},
	}
	leaderPod := &corev1.Pod{
		ObjectMeta: metav1.ObjectMeta{
			Name: "run-0", Namespace: "ml", UID: "u-0",
			Labels: map[string]string{workload.LabelLWSName: "run", workload.LabelLWSGroupIndex: "0", workload.LabelLWSSize: "3"},
			Annotations: map[string]string{
				"hibernaut.gke.io/injected": "true",
				gang.AnnGangID:              string(gangID),
				gang.AnnGangIndex:           "0",
				gang.AnnGangGen:             "1",
			},
			OwnerReferences: []metav1.OwnerReference{{
				APIVersion: "apps/v1", Kind: workload.KindStatefulSet, Name: "run", UID: "lsts-1", Controller: ptr.To(true), BlockOwnerDeletion: ptr.To(true),
			}},
		},
		Spec:   corev1.PodSpec{NodeName: "n0"},
		Status: corev1.PodStatus{PodIP: "10.0.0.10"},
	}
	workerSTS := &appsv1.StatefulSet{
		ObjectMeta: metav1.ObjectMeta{
			Name: "run-0", Namespace: "ml", UID: "wsts-1",
			Labels: map[string]string{workload.LabelLWSName: "run", workload.LabelLWSGroupIndex: "0"},
			OwnerReferences: []metav1.OwnerReference{{
				APIVersion: "v1", Kind: workload.KindPod, Name: "run-0", UID: "u-0", Controller: ptr.To(true),
			}},
		},
	}
	workerPod := &corev1.Pod{
		ObjectMeta: metav1.ObjectMeta{
			Name: "run-0-1", Namespace: "ml", UID: "u-1",
			Labels: map[string]string{workload.LabelLWSName: "run", workload.LabelLWSGroupIndex: "0", workload.LabelLWSWorkerIndex: "1", workload.LabelLWSSize: "3"},
			Annotations: map[string]string{
				"hibernaut.gke.io/injected": "true",
				gang.AnnGangID:              string(gangID),
				gang.AnnGangIndex:           "1",
				gang.AnnGangGen:             "1",
			},
			OwnerReferences: []metav1.OwnerReference{{
				APIVersion: "apps/v1", Kind: workload.KindStatefulSet, Name: "run-0", UID: "wsts-1", Controller: ptr.To(true), BlockOwnerDeletion: ptr.To(true),
			}},
		},
		Spec:   corev1.PodSpec{NodeName: "n1"},
		Status: corev1.PodStatus{PodIP: "10.0.0.11"},
	}
	scheme := runtime.NewScheme()
	dyn := fake.NewSimpleDynamicClientWithCustomListKinds(scheme, map[schema.GroupVersionResource]string{
		lwsGVR:                  "LeaderWorkerSetList",
		kueueWorkloadV1Beta2GVR: "WorkloadList",
		kueueWorkloadV1Beta1GVR: "WorkloadList",
	}, lws)
	kube := k8sfake.NewSimpleClientset(leaderSTS, workerSTS, leaderPod, workerPod)
	c := newTestGangController(t, kube, dyn, nil, true)
	now := c.now()
	gIdx := 0
	seedRunning := func() {
		_, _, err := c.mutateGangRecord(ctx, gangID, func(*gang.Record) (*gang.Record, bool, error) {
			spec := &gang.Spec{ID: gangID, RootUID: "lws-1", GroupIndex: &gIdx, WKey: "ml/lws/run/group-0", Namespace: "ml", RootKind: workload.KindLWS, RootName: "run", Size: 3, SurvivorHold: true}
			r := gang.NewRecord(spec, gang.DefaultVIPCIDR, gang.ModeAuto, gang.DefaultHoldTimeout, "fp", false, now)
			r.Gen = 1
			r.Phase = gang.PhaseRunning
			r.Members[0] = &gang.MemberRecord{Index: 0, PodUID: "u-0", PodName: "run-0", Namespace: "ml", NodeName: "n0", PodIP: "10.0.0.10", State: gang.MemberReady}
			r.Members[1] = &gang.MemberRecord{Index: 1, PodUID: "u-1", PodName: "run-0-1", Namespace: "ml", NodeName: "n1", PodIP: "10.0.0.11", State: gang.MemberReady}
			r.Members[2] = &gang.MemberRecord{Index: 2, PodUID: "u-2", PodName: "run-0-2", Namespace: "ml", NodeName: "n2", PodIP: "10.0.0.12", State: gang.MemberReady}
			return r, true, nil
		})
		if err != nil {
			t.Fatal(err)
		}
	}

	// Worker victim (index 1) under restartPolicy=None keeps ModeSurvivorHold.
	seedRunning()
	workerCut, _ := json.Marshal(gang.CutRequest{
		PodNamespace: "ml", PodName: "run-0-1", ExpectedPodUID: "u-1",
		Gang: gang.ActionRef{ID: string(gangID), Index: 1, Gen: 1}, Reason: "spot",
	})
	code := 0
	errMsg := ""
	c.handleGangAgentAction(ctx, "gang-cut-request", "n1", workerCut, func(sc int, _ any, msg string, _ bool) { code, errMsg = sc, msg })
	if code != http.StatusOK {
		t.Fatalf("worker cut returned %d (%s)", code, errMsg)
	}
	if got := mustGetGang(t, c, gangID).CutMode; got != gang.ModeSurvivorHold {
		t.Fatalf("expected ModeSurvivorHold for LWS worker cut under restartPolicy=None, got %s", got)
	}

	// Leader victim (index 0) under restartPolicy=None forces ModeFullGang.
	seedRunning()
	leaderCut, _ := json.Marshal(gang.CutRequest{
		PodNamespace: "ml", PodName: "run-0", ExpectedPodUID: "u-0",
		Gang: gang.ActionRef{ID: string(gangID), Index: 0, Gen: 1}, Reason: "spot",
	})
	code = 0
	errMsg = ""
	c.handleGangAgentAction(ctx, "gang-cut-request", "n0", leaderCut, func(sc int, _ any, msg string, _ bool) { code, errMsg = sc, msg })
	if code != http.StatusOK {
		t.Fatalf("leader cut returned %d (%s)", code, errMsg)
	}
	if got := mustGetGang(t, c, gangID).CutMode; got != gang.ModeFullGang {
		t.Fatalf("expected ModeFullGang for LWS leader cut, got %s", got)
	}
}

func TestGangTransportGuardHardeningAndGPUEnvPinning(t *testing.T) {
	basePod := func() *corev1.Pod {
		return &corev1.Pod{
			ObjectMeta: metav1.ObjectMeta{Name: "train-0", Namespace: "default"},
			Spec: corev1.PodSpec{
				Containers: []corev1.Container{{Name: "trainer", Image: "pytorch:latest"}},
			},
		}
	}
	vf := &corev1.EnvVarSource{FieldRef: &corev1.ObjectFieldSelector{FieldPath: "metadata.name"}}
	declineCases := []struct {
		name string
		mod  func(*corev1.Pod)
	}{
		{"pod_resource_claims", func(p *corev1.Pod) { p.Spec.ResourceClaims = []corev1.PodResourceClaim{{Name: "net-0"}} }},
		{"ctr_resource_claims", func(p *corev1.Pod) { p.Spec.Containers[0].Resources.Claims = []corev1.ResourceClaim{{Name: "net-0"}} }},
		{"gke_interfaces_2", func(p *corev1.Pod) {
			p.Annotations = map[string]string{"networking.gke.io/interfaces": `[{"interfaceName":"eth0","network":"default"},{"interfaceName":"eth1","network":"net1"}]`}
		}},
		{"gke_networks_2", func(p *corev1.Pod) { p.Annotations = map[string]string{"networking.gke.io/networks": "default,net1"} }},
		{"multus_networks_2", func(p *corev1.Pod) { p.Annotations = map[string]string{"k8s.v1.cni.cncf.io/networks": "net1, net2"} }},
		{"cross_annotation_2_distinct", func(p *corev1.Pod) {
			p.Annotations = map[string]string{
				"networking.gke.io/interfaces": `[{"interfaceName":"eth0","network":"default"}]`,
				"k8s.v1.cni.cncf.io/networks":  "extra-net",
			}
		}},
		{"nccl_fastrak", func(p *corev1.Pod) {
			p.Spec.Containers[0].Env = []corev1.EnvVar{{Name: "NCCL_FASTRAK_IFNAME", Value: "eth1"}}
		}},
		{"nccl_fastrak_vf", func(p *corev1.Pod) {
			p.Spec.Containers[0].Env = []corev1.EnvVar{{Name: "NCCL_FASTRAK_IFNAME", ValueFrom: vf}}
		}},
		{"nccl_gpudirecttcpx", func(p *corev1.Pod) {
			p.Spec.Containers[0].Env = []corev1.EnvVar{{Name: "NCCL_GPUDIRECTTCPX_FORCE_ACK", Value: "0"}}
		}},
		{"nccl_net_ib", func(p *corev1.Pod) { p.Spec.Containers[0].Env = []corev1.EnvVar{{Name: "NCCL_NET", Value: "IB"}} }},
		{"nccl_net_custom", func(p *corev1.Pod) { p.Spec.Containers[0].Env = []corev1.EnvVar{{Name: "NCCL_NET", Value: "custom"}} }},
		{"nccl_net_vf", func(p *corev1.Pod) { p.Spec.Containers[0].Env = []corev1.EnvVar{{Name: "NCCL_NET", ValueFrom: vf}} }},
		{"nccl_net_plugin_tcpxo", func(p *corev1.Pod) {
			p.Spec.Containers[0].Env = []corev1.EnvVar{{Name: "NCCL_NET_PLUGIN", Value: "tcpxo"}}
		}},
		{"nccl_net_plugin_vf", func(p *corev1.Pod) {
			p.Spec.Containers[0].Env = []corev1.EnvVar{{Name: "NCCL_NET_PLUGIN", ValueFrom: vf}}
		}},
		{"nccl_ib_disable_0", func(p *corev1.Pod) { p.Spec.Containers[0].Env = []corev1.EnvVar{{Name: "NCCL_IB_DISABLE", Value: "0"}} }},
		{"path_tcpx", func(p *corev1.Pod) {
			p.Spec.Containers[0].VolumeMounts = []corev1.VolumeMount{{Name: "v", MountPath: "/run/tcpx"}}
		}},
		{"path_fastrak", func(p *corev1.Pod) {
			p.Spec.Containers[0].VolumeMounts = []corev1.VolumeMount{{Name: "v", MountPath: "/opt/fastrak"}}
		}},
		{"path_rxdm", func(p *corev1.Pod) {
			p.Spec.Containers[0].VolumeMounts = []corev1.VolumeMount{{Name: "v", MountPath: "/var/run/rxdm"}}
		}},
		{"path_aperture", func(p *corev1.Pod) {
			p.Spec.Volumes = []corev1.Volume{{Name: "v", VolumeSource: corev1.VolumeSource{HostPath: &corev1.HostPathVolumeSource{Path: "/dev/aperture_devices"}}}}
		}},
		{"path_dmabuf_helper", func(p *corev1.Pod) {
			p.Spec.Containers[0].VolumeMounts = []corev1.VolumeMount{{Name: "v", MountPath: "/dev/dmabuf_import_helper"}}
		}},
		{"path_usr_local_gib", func(p *corev1.Pod) {
			p.Spec.Containers[0].VolumeMounts = []corev1.VolumeMount{{Name: "v", MountPath: "/usr/local/gib"}}
		}},
		{"path_nccl_gib", func(p *corev1.Pod) {
			p.Spec.Containers[0].VolumeMounts = []corev1.VolumeMount{{Name: "v", MountPath: "/opt/nccl-gib/lib"}}
		}},
		{"sidecar_tcpxo", func(p *corev1.Pod) {
			p.Spec.Containers = append(p.Spec.Containers, corev1.Container{Name: "tcpxo-daemon"})
		}},
		{"sidecar_rxdm", func(p *corev1.Pod) {
			p.Spec.InitContainers = append(p.Spec.InitContainers, corev1.Container{Name: "rxdm"})
		}},
		{"res_nvidia_rdma", func(p *corev1.Pod) {
			p.Spec.Containers[0].Resources.Limits = corev1.ResourceList{"nvidia.com/rdma0": resource.MustParse("1")}
		}},
		{"res_mellanox", func(p *corev1.Pod) {
			p.Spec.Containers[0].Resources.Requests = corev1.ResourceList{"mellanox.com/hca": resource.MustParse("1")}
		}},
		{"res_devices_gke_rdma", func(p *corev1.Pod) {
			p.Spec.Containers[0].Resources.Limits = corev1.ResourceList{"devices.gke.io/my-rdma": resource.MustParse("1")}
		}},
	}
	for _, tc := range declineCases {
		t.Run("decline_"+tc.name, func(t *testing.T) {
			p := basePod()
			tc.mod(p)
			reason, msg := checkGangTransportAndVolumeGuards(p)
			if reason != workload.EventReasonRDMAUnsupported {
				t.Fatalf("expected %s, got reason=%q msg=%q", workload.EventReasonRDMAUnsupported, reason, msg)
			}
		})
	}

	allowCases := []struct {
		name string
		mod  func(*corev1.Pod)
	}{
		{"nccl_socket_and_none", func(p *corev1.Pod) {
			p.Spec.Containers[0].Env = []corev1.EnvVar{
				{Name: "NCCL_NET", Value: "Socket"},
				{Name: "NCCL_NET_PLUGIN", Value: "none"},
			}
		}},
		{"nccl_socket_and_none_mixed_case", func(p *corev1.Pod) {
			p.Spec.Containers[0].Env = []corev1.EnvVar{
				{Name: "NCCL_NET", Value: "socket"},
				{Name: "NCCL_NET_PLUGIN", Value: "NONE"},
			}
		}},
		{"single_nic_same_across_two_anns", func(p *corev1.Pod) {
			p.Annotations = map[string]string{
				"networking.gke.io/interfaces": `[{"interfaceName":"eth0","network":"default"}]`,
				"networking.gke.io/networks":   "default",
			}
		}},
		{"bare_gib_path_allowed", func(p *corev1.Pod) {
			p.Spec.Containers[0].VolumeMounts = []corev1.VolumeMount{{Name: "v", MountPath: "/usr/local/gibberish"}}
		}},
		{"non_rdma_devices_gke_allowed", func(p *corev1.Pod) {
			p.Spec.Containers[0].Resources.Limits = corev1.ResourceList{"devices.gke.io/other": resource.MustParse("1")}
		}},
	}
	for _, tc := range allowCases {
		t.Run("allow_"+tc.name, func(t *testing.T) {
			p := basePod()
			tc.mod(p)
			if reason, msg := checkGangTransportAndVolumeGuards(p); reason != "" {
				t.Fatalf("expected allow, got reason=%q msg=%q", reason, msg)
			}
		})
	}

	// GPU gang Pod receives NCCL socket-pinning defaults; 0-GPU gang Pod does not.
	envMap := func(envs []corev1.EnvVar) map[string]string {
		m := make(map[string]string, len(envs))
		for _, e := range envs {
			m[e.Name] = e.Value
		}
		return m
	}
	gpuPod := basePod()
	gpuPod.Annotations = map[string]string{}
	gpuPod.Spec.Containers[0].Env = []corev1.EnvVar{{Name: "NCCL_NET", Value: "socket"}}
	warns := applyGangEnvVars(&gpuPod.Spec.Containers[0], gpuPod.Annotations, &gangAdmissionContext{
		spec: &gang.Spec{Index: 0, Size: 2}, vip: "198.18.0.1", hasGPU: true,
	})
	if len(warns) != 0 {
		t.Fatalf("expected 0 override warnings for user NCCL_NET=socket, got %v", warns)
	}
	gm := envMap(gpuPod.Spec.Containers[0].Env)
	if gm["NCCL_NET"] != "Socket" || gm["NCCL_NET_PLUGIN"] != "none" ||
		gm["NCCL_IB_DISABLE"] != "1" || gm["NCCL_NVLS_ENABLE"] != "0" || gm["NCCL_RAS_ENABLE"] != "0" {
		t.Fatalf("unexpected GPU gang envs: %+v", gm)
	}
	// Pass-2 strip restores user's original NCCL_NET=socket and removes injected GPU NCCL defaults.
	c := &Controller{}
	gpuPod.Annotations[gang.AnnGangID] = "g1"
	c.stripPass1GangSpecMutations(gpuPod)
	gmAfter := envMap(gpuPod.Spec.Containers[0].Env)
	if gmAfter["NCCL_NET"] != "socket" {
		t.Fatalf("expected original NCCL_NET=socket restored, got %q", gmAfter["NCCL_NET"])
	}
	for _, k := range []string{"NCCL_NET_PLUGIN", "NCCL_IB_DISABLE", "NCCL_NVLS_ENABLE", "NCCL_RAS_ENABLE"} {
		if _, exists := gmAfter[k]; exists {
			t.Fatalf("expected injected %s stripped on Pass-2 unwind", k)
		}
	}

	// Overriding user NCCL_RAS_ENABLE=1 warns and restores cleanly on Pass-2 unwind.
	rasPod := basePod()
	rasPod.Annotations = map[string]string{}
	rasPod.Spec.Containers[0].Env = []corev1.EnvVar{{Name: "NCCL_RAS_ENABLE", Value: "1"}}
	rasWarns := applyGangEnvVars(&rasPod.Spec.Containers[0], rasPod.Annotations, &gangAdmissionContext{
		spec: &gang.Spec{Index: 0, Size: 2}, vip: "198.18.0.1", hasGPU: true,
	})
	if len(rasWarns) != 1 || envMap(rasPod.Spec.Containers[0].Env)["NCCL_RAS_ENABLE"] != "0" {
		t.Fatalf("expected 1 warning and NCCL_RAS_ENABLE=0, got warns=%v env=%+v", rasWarns, rasPod.Spec.Containers[0].Env)
	}
	rasPod.Annotations[gang.AnnGangID] = "g1"
	c.stripPass1GangSpecMutations(rasPod)
	if got := envMap(rasPod.Spec.Containers[0].Env)["NCCL_RAS_ENABLE"]; got != "1" {
		t.Fatalf("expected original NCCL_RAS_ENABLE=1 restored, got %q", got)
	}

	cpuPod := basePod()
	cpuPod.Annotations = map[string]string{}
	applyGangEnvVars(&cpuPod.Spec.Containers[0], cpuPod.Annotations, &gangAdmissionContext{
		spec: &gang.Spec{Index: 0, Size: 2}, vip: "198.18.0.1", hasGPU: false,
	})
	cm := envMap(cpuPod.Spec.Containers[0].Env)
	for _, k := range []string{"NCCL_NET", "NCCL_NET_PLUGIN", "NCCL_IB_DISABLE", "NCCL_NVLS_ENABLE", "NCCL_RAS_ENABLE"} {
		if _, exists := cm[k]; exists {
			t.Fatalf("did not expect %s injected on 0-GPU gang Pod", k)
		}
	}
}
