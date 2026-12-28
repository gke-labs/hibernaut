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
	"math"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/go-logr/logr"
	"golang.org/x/sys/unix"
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/runtime/schema"
	k8stypes "k8s.io/apimachinery/pkg/types"
	"k8s.io/client-go/dynamic/fake"
	k8sfake "k8s.io/client-go/kubernetes/fake"
	"k8s.io/utils/ptr"

	"github.com/ai-dynamo/snapshot/agent/pkg/types"
	"github.com/gke-labs/hibernaut/pkg/gang"
	"github.com/gke-labs/hibernaut/pkg/gang/gate"
	"github.com/gke-labs/hibernaut/pkg/workload"
)

func makeAgentRayCluster(ns, name, uid string, ownerRJ *metav1.OwnerReference) *unstructured.Unstructured {
	meta := map[string]interface{}{
		"name":        name,
		"namespace":   ns,
		"uid":         uid,
		"annotations": map[string]interface{}{gang.AnnMultiNode: "true"},
	}
	if ownerRJ != nil {
		meta["ownerReferences"] = []interface{}{map[string]interface{}{
			"apiVersion":         ownerRJ.APIVersion,
			"kind":               ownerRJ.Kind,
			"name":               ownerRJ.Name,
			"uid":                string(ownerRJ.UID),
			"controller":         true,
			"blockOwnerDeletion": true,
		}}
	}
	return &unstructured.Unstructured{Object: map[string]interface{}{
		"apiVersion": "ray.io/v1",
		"kind":       workload.KindRayCluster,
		"metadata":   meta,
		"spec": map[string]interface{}{
			"headGroupSpec": map[string]interface{}{
				"template": map[string]interface{}{
					"metadata": map[string]interface{}{"labels": map[string]interface{}{labelEnabled: "true"}},
					"spec": map[string]interface{}{
						"containers": []interface{}{map[string]interface{}{"name": "ray-head", "image": "example.invalid/ray:1"}},
					},
				},
			},
			"workerGroupSpecs": []interface{}{map[string]interface{}{
				"groupName": "workers",
				"replicas":  int64(2),
				"template": map[string]interface{}{
					"metadata": map[string]interface{}{"labels": map[string]interface{}{labelEnabled: "true"}},
					"spec": map[string]interface{}{
						"containers": []interface{}{map[string]interface{}{"name": "ray-worker", "image": "example.invalid/ray:1"}},
					},
				},
			}},
		},
	}}
}

func makeAgentRayPod(ns, rcName, rcUID, slotAnn, group string) *corev1.Pod {
	return &corev1.Pod{
		ObjectMeta: metav1.ObjectMeta{
			Name:      rcName + "-workers-worker-h1g1",
			Namespace: ns,
			UID:       "pod-u1",
			Labels: map[string]string{
				labelEnabled:              "true",
				workload.LabelRayCluster:  rcName,
				workload.LabelRayNodeType: "worker",
				workload.LabelRayGroup:    group,
			},
			Annotations: map[string]string{
				gang.AnnGangID:   rcUID,
				gang.AnnGangSlot: slotAnn,
			},
			OwnerReferences: []metav1.OwnerReference{{
				APIVersion: "ray.io/v1", Kind: workload.KindRayCluster, Name: rcName, UID: k8stypes.UID(rcUID), Controller: ptr.To(true), BlockOwnerDeletion: ptr.To(true),
			}},
		},
		Spec:   corev1.PodSpec{Containers: []corev1.Container{{Name: "ray-worker", Image: "example.invalid/ray:1"}}},
		Status: corev1.PodStatus{ContainerStatuses: []corev1.ContainerStatus{{Name: "ray-worker", ContainerID: "containerd://ctr-1"}}},
	}
}

func TestVerifyRayRestorePodOwnerChain(t *testing.T) {
	ctx := context.Background()
	listKinds := map[schema.GroupVersionResource]string{
		rayClusterGVR: "RayClusterList",
		rayJobGVR:     "RayJobList",
	}
	rc := makeAgentRayCluster("ml", "demo-ray", "rc-1", nil)
	rj := &unstructured.Unstructured{Object: map[string]interface{}{
		"apiVersion": "ray.io/v1",
		"kind":       workload.KindRayJob,
		"metadata": map[string]interface{}{
			"name":        "demo-rj",
			"namespace":   "ml",
			"uid":         "rj-1",
			"annotations": map[string]interface{}{gang.AnnMultiNode: "true"},
		},
		"spec": map[string]interface{}{
			"submissionMode": "HTTPMode",
			"rayClusterSpec": rc.Object["spec"],
		},
	}}
	childRC := makeAgentRayCluster("ml", "demo-rj-c1", "rc-c1", &metav1.OwnerReference{
		APIVersion: "ray.io/v1", Kind: workload.KindRayJob, Name: "demo-rj", UID: "rj-1",
	})
	dyn := fake.NewSimpleDynamicClientWithCustomListKinds(runtime.NewScheme(), listKinds, rc, rj, childRC)

	pod := makeAgentRayPod("ml", "demo-ray", "rc-1", "RayCluster|demo-ray|workers|1", "workers")
	target := workload.BuildMultiNodeRayPodTarget("ml", workload.KindRayCluster, "demo-ray", "workers", 1, "")
	smRefs := []metav1.OwnerReference{{APIVersion: "ray.io/v1", Kind: workload.KindRayCluster, Name: "demo-ray", UID: "rc-1"}}

	// Flag off fails closed.
	aOff := &HibernautAgent{dynClient: dyn, log: logr.Discard()}
	if err := aOff.verifyRayRestorePodOwnerChain(ctx, pod, target, smRefs, "snap-1"); err == nil {
		t.Fatalf("expected failure when rayEnabled=false")
	}

	aOn := &HibernautAgent{dynClient: dyn, gangMgr: &gangManager{rayEnabled: true}, log: logr.Discard()}
	if err := aOn.verifyRayRestorePodOwnerChain(ctx, pod, target, smRefs, "snap-1"); err != nil {
		t.Fatalf("expected valid RayCluster owner chain accepted, got %v", err)
	}
	// Wrong slot range.
	badSlotPod := makeAgentRayPod("ml", "demo-ray", "rc-1", "RayCluster|demo-ray|workers|5", "workers")
	if err := aOn.verifyRayRestorePodOwnerChain(ctx, badSlotPod, target, smRefs, "snap-1"); err == nil {
		t.Fatalf("expected out-of-range slot rejected")
	}
	// UID mismatch.
	badUIDPod := makeAgentRayPod("ml", "demo-ray", "rc-wrong", "RayCluster|demo-ray|workers|1", "workers")
	if err := aOn.verifyRayRestorePodOwnerChain(ctx, badUIDPod, target, smRefs, "snap-1"); err == nil {
		t.Fatalf("expected UID mismatch rejected")
	}
	// Wrong group.
	badGrpPod := makeAgentRayPod("ml", "demo-ray", "rc-1", "RayCluster|demo-ray|headgroup|0", "workers")
	if err := aOn.verifyRayRestorePodOwnerChain(ctx, badGrpPod, target, smRefs, "snap-1"); err == nil {
		t.Fatalf("expected group mismatch rejected")
	}
	// Valid RayJob chain.
	rjPod := makeAgentRayPod("ml", "demo-rj-c1", "rc-c1", "RayJob|demo-rj|workers|2", "workers")
	rjTarget := workload.BuildMultiNodeRayPodTarget("ml", workload.KindRayJob, "demo-rj", "workers", 2, "")
	rjRefs := []metav1.OwnerReference{{APIVersion: "ray.io/v1", Kind: workload.KindRayJob, Name: "demo-rj", UID: "rj-1"}}
	if err := aOn.verifyRayRestorePodOwnerChain(ctx, rjPod, rjTarget, rjRefs, "snap-2"); err != nil {
		t.Fatalf("expected valid RayJob owner chain accepted, got %v", err)
	}
}

func TestApplyRayGhostLimitOverride(t *testing.T) {
	base := &types.AgentConfig{CRIU: types.CRIUSettings{GhostLimit: 512 * 1024 * 1024}}
	pod := &corev1.Pod{ObjectMeta: metav1.ObjectMeta{Annotations: map[string]string{gang.AnnGangGhostLimit: "1073741824"}}}

	// Flag off returns original pointer untouched.
	if got := applyRayGhostLimitOverride(base, pod, false); got != base {
		t.Fatalf("expected original cfg when rayEnabled=false")
	}
	// Larger value copies without mutating base.
	got := applyRayGhostLimitOverride(base, pod, true)
	if got == base || got.CRIU.GhostLimit != 1073741824 || base.CRIU.GhostLimit != 512*1024*1024 {
		t.Fatalf("unexpected override: got=%d base=%d", got.CRIU.GhostLimit, base.CRIU.GhostLimit)
	}
	// Smaller value never shrinks default.
	smallPod := &corev1.Pod{ObjectMeta: metav1.ObjectMeta{Annotations: map[string]string{gang.AnnGangGhostLimit: "1024"}}}
	if gotSmall := applyRayGhostLimitOverride(base, smallPod, true); gotSmall != base {
		t.Fatalf("expected smaller ghost limit ignored")
	}
	// Value > MaxUint32 clamps to MaxUint32.
	hugePod := &corev1.Pod{ObjectMeta: metav1.ObjectMeta{Annotations: map[string]string{gang.AnnGangGhostLimit: "17179869184"}}}
	if gotHuge := applyRayGhostLimitOverride(base, hugePod, true); gotHuge.CRIU.GhostLimit != math.MaxUint32 {
		t.Fatalf("expected clamp to MaxUint32, got %d", gotHuge.CRIU.GhostLimit)
	}
}

func TestShouldSkipOrphanEpoll(t *testing.T) {
	manifest := &types.GangManifest{ID: "rc-1"}
	workerPod := makeAgentRayPod("ml", "demo-ray", "rc-1", "RayCluster|demo-ray|workers|1", "workers")
	headPod := workerPod.DeepCopy()
	headPod.Labels[workload.LabelRayNodeType] = "head"

	cleanupPod := workerPod.DeepCopy()
	cleanupPod.Labels[workload.LabelRayNodeType] = "redis-cleanup"

	singleNodeRayPod := workerPod.DeepCopy()
	delete(singleNodeRayPod.Annotations, gang.AnnGangID)

	nonRayGangPod := &corev1.Pod{
		ObjectMeta: metav1.ObjectMeta{
			Name:        "js-worker-0",
			Namespace:   "ml",
			Labels:      map[string]string{workload.LabelRayNodeType: "worker", workload.LabelRayCluster: "spoof"},
			Annotations: map[string]string{gang.AnnGangID: "js-1"},
			OwnerReferences: []metav1.OwnerReference{{
				APIVersion: "batch/v1", Kind: "Job", Name: "js-worker", UID: "j-1", Controller: ptr.To(true),
			}},
		},
	}

	cases := []struct {
		name       string
		pod        *corev1.Pod
		manifest   *types.GangManifest
		rayEnabled bool
		want       bool
	}{
		{name: "ray_worker_gang_enabled", pod: workerPod, manifest: manifest, rayEnabled: true, want: true},
		{name: "ray_head_gang_enabled", pod: headPod, manifest: manifest, rayEnabled: true, want: true},
		{name: "ray_flag_disabled", pod: workerPod, manifest: manifest, rayEnabled: false, want: false},
		{name: "nil_manifest", pod: workerPod, manifest: nil, rayEnabled: true, want: false},
		{name: "single_node_no_gang_id", pod: singleNodeRayPod, manifest: manifest, rayEnabled: true, want: false},
		{name: "ray_cleanup_node_type", pod: cleanupPod, manifest: manifest, rayEnabled: true, want: false},
		{name: "non_ray_gang_spoofed_labels", pod: nonRayGangPod, manifest: manifest, rayEnabled: true, want: false},
		{name: "nil_pod", pod: nil, manifest: manifest, rayEnabled: true, want: false},
	}
	for _, tc := range cases {
		if got := shouldSkipOrphanEpoll(tc.pod, tc.manifest, tc.rayEnabled); got != tc.want {
			t.Errorf("%s: got %t, want %t", tc.name, got, tc.want)
		}
	}
}

func TestShouldSkipOrphanEpollForPodZeroWorkerHead(t *testing.T) {
	ctx := context.Background()
	listKinds := map[schema.GroupVersionResource]string{rayClusterGVR: "RayClusterList"}
	gangHead := makeAgentRayPod("ml", "demo-ray", "rc-1", "RayCluster|demo-ray|headgroup|0", "headgroup")
	gangHead.Labels[workload.LabelRayNodeType] = "head"
	soloHead := gangHead.DeepCopy()
	delete(soloHead.Annotations, gang.AnnGangID)
	soloWorker := makeAgentRayPod("ml", "demo-ray", "rc-1", "RayCluster|demo-ray|workers|1", "workers")
	delete(soloWorker.Annotations, gang.AnnGangID)

	makeRC := func(uid string, workers []any) *unstructured.Unstructured {
		spec := map[string]any{}
		if workers != nil {
			spec["workerGroupSpecs"] = workers
		}
		return &unstructured.Unstructured{Object: map[string]any{
			"apiVersion": "ray.io/v1",
			"kind":       workload.KindRayCluster,
			"metadata":   map[string]any{"name": "demo-ray", "namespace": "ml", "uid": uid},
			"spec":       spec,
		}}
	}
	cases := []struct {
		name       string
		pod        *corev1.Pod
		manifest   *types.GangManifest
		rayEnabled bool
		rc         *unstructured.Unstructured
		want       bool
	}{
		{name: "gang_head_enabled", pod: gangHead, manifest: &types.GangManifest{ID: "rc-1"}, rayEnabled: true, rc: makeRC("rc-1", []any{map[string]any{"replicas": int64(2)}}), want: true},
		{name: "non_gang_head_no_worker_groups", pod: soloHead, rayEnabled: true, rc: makeRC("rc-1", nil), want: true},
		{name: "non_gang_head_explicit_zero_workers", pod: soloHead, rayEnabled: true, rc: makeRC("rc-1", []any{map[string]any{"replicas": int64(0), "minReplicas": int64(0), "maxReplicas": int64(0)}}), want: true},
		{name: "non_gang_head_with_worker", pod: soloHead, rayEnabled: true, rc: makeRC("rc-1", []any{map[string]any{"replicas": int64(1)}}), want: false},
		{name: "non_gang_head_positive_max_replicas", pod: soloHead, rayEnabled: true, rc: makeRC("rc-1", []any{map[string]any{"replicas": int64(0), "maxReplicas": int64(2)}}), want: false},
		{name: "non_gang_head_uid_mismatch", pod: soloHead, rayEnabled: true, rc: makeRC("rc-other", nil), want: false},
		{name: "non_gang_head_ray_disabled", pod: soloHead, rayEnabled: false, rc: makeRC("rc-1", nil), want: false},
		{name: "non_gang_worker_zero_workers", pod: soloWorker, rayEnabled: true, rc: makeRC("rc-1", nil), want: false},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			dyn := fake.NewSimpleDynamicClientWithCustomListKinds(runtime.NewScheme(), listKinds, tc.rc)
			a := &HibernautAgent{
				dynClient: dyn,
				gangMgr:   &gangManager{podsRootFD: -1, rayEnabled: tc.rayEnabled},
				log:       logr.Discard(),
			}
			if got := a.shouldSkipOrphanEpollForPod(ctx, tc.pod, tc.manifest); got != tc.want {
				t.Fatalf("got %t, want %t", got, tc.want)
			}
		})
	}
}

func TestVerifySilentGPUPodAndCaching(t *testing.T) {
	procRoot := t.TempDir()
	origProc := rayProcRootFn
	origStart := readHostPIDStartTimeFn
	t.Cleanup(func() {
		rayProcRootFn = origProc
		readHostPIDStartTimeFn = origStart
	})
	rayProcRootFn = func() string { return procRoot }
	readHostPIDStartTimeFn = func(pid int) (uint64, bool) { return uint64(pid * 100), true }

	writeProc := func(pid int, env, cmdline string) {
		dir := filepath.Join(procRoot, strconv.Itoa(pid))
		_ = os.MkdirAll(dir, 0o755)
		_ = os.WriteFile(filepath.Join(dir, "environ"), []byte(env), 0o600)
		_ = os.WriteFile(filepath.Join(dir, "cmdline"), []byte(cmdline), 0o600)
	}

	pod := makeAgentRayPod("ml", "demo-ray", "rc-1", "RayCluster|demo-ray|workers|1", "workers")
	var reads atomic.Int32
	writeProc(500, "LD_PRELOAD="+gang.GateLibPath+"\x00FOO=bar\x00", "python\x00worker.py\x00")
	mgr := &gangManager{
		rayEnabled:          true,
		containerHostPIDsFn: func(context.Context, *corev1.Pod) []int { return []int{500} },
		filterCUDAPIDs:      func(context.Context, []int) ([]int, error) { return []int{500}, nil },
		readGateStatusFn: func(int) (gate.Status, bool, error) {
			reads.Add(1)
			return gate.Status{Magic: gate.StatusMagic, Version: gate.StatusVersion}, true, nil
		},
	}
	cache := map[int]gateCheckCacheEntry{}
	if ok, _, _, reason := mgr.verifySilentGPUPod(context.Background(), pod, cache); !ok {
		t.Fatalf("expected verified silent GPU, got %q", reason)
	}
	if ok, _, _, reason := mgr.verifySilentGPUPod(context.Background(), pod, cache); !ok {
		t.Fatalf("expected cached verified silent GPU, got %q", reason)
	}
	if reads.Load() != 1 {
		t.Fatalf("expected cache hit (1 read), got %d", reads.Load())
	}

	// Uncovered CUDA PID fails closed.
	mgrUncov := &gangManager{
		rayEnabled:          true,
		containerHostPIDsFn: func(context.Context, *corev1.Pod) []int { return []int{500} },
		filterCUDAPIDs:      func(context.Context, []int) ([]int, error) { return []int{500}, nil },
		readGateStatusFn:    func(int) (gate.Status, bool, error) { return gate.Status{}, false, nil },
	}
	if ok, det, _, _ := mgrUncov.verifySilentGPUPod(context.Background(), pod, nil); ok || !det {
		t.Fatalf("expected deterministic refusal for uncovered CUDA PID")
	}

	// runtime_env LD_PRELOAD override fails closed (including JSON unicode escape).
	writeProc(501, "LD_PRELOAD="+gang.GateLibPath+"\x00RAY_RUNTIME_ENV_HOOK={\"env_vars\":{\"\\u004cD_PRELOAD\":\"\"}}\x00", "python\x00")
	mgrRT := &gangManager{
		rayEnabled:          true,
		containerHostPIDsFn: func(context.Context, *corev1.Pod) []int { return []int{501} },
		filterCUDAPIDs:      func(context.Context, []int) ([]int, error) { return nil, nil },
	}
	if ok, det, _, _ := mgrRT.verifySilentGPUPod(context.Background(), pod, nil); ok || !det {
		t.Fatalf("expected deterministic refusal for runtime_env LD_PRELOAD override")
	}
}

func TestDeferredResumeSignalingSkewAndCleanup(t *testing.T) {
	origSig := signalProcessFn
	origPGID := getProcessGroupIDFn
	origState := readHostPIDStateFn
	origKill := sigkillHostPIDFn
	origResolveCg := resolveCgroupRootFromHostPIDFn
	origStart := readHostPIDStartTimeFn
	origKillCg := killContainerCgroupFn
	t.Cleanup(func() {
		signalProcessFn = origSig
		getProcessGroupIDFn = origPGID
		readHostPIDStateFn = origState
		sigkillHostPIDFn = origKill
		resolveCgroupRootFromHostPIDFn = origResolveCg
		readHostPIDStartTimeFn = origStart
		killContainerCgroupFn = origKillCg
	})

	var signaled []int
	signalProcessFn = func(pid int, sig unix.Signal) error {
		if sig != unix.SIGCONT {
			t.Errorf("unexpected signal %v", sig)
		}
		signaled = append(signaled, pid)
		return nil
	}
	getProcessGroupIDFn = func(pid int) (int, error) { return pid, nil }
	readHostPIDStateFn = func(int) (string, bool, error) { return "R", true, nil }
	var killed []int
	sigkillHostPIDFn = func(pid int) error {
		killed = append(killed, pid)
		return nil
	}
	resolveCgroupRootFromHostPIDFn = func(int) (string, error) { return "", nil }
	startTimes := map[int]uint64{200: 1000, 301: 2000, 302: 3000}
	readHostPIDStartTimeFn = func(pid int) (uint64, bool) {
		st, ok := startTimes[pid]
		return st, ok
	}
	terminated := false
	rt := &fakeTestRuntime{
		pid: 200,
		onTerminate: func(string) error {
			terminated = true
			return nil
		},
	}
	kube := k8sfake.NewSimpleClientset()
	agent := &HibernautAgent{clientset: kube, rt: rt, log: logr.Discard()}
	mgr := &gangManager{
		agent:               agent,
		rayEnabled:          true,
		containerHostPIDsFn: func(context.Context, *corev1.Pod) []int { return []int{200, 301, 302} },
	}
	agent.gangMgr = mgr
	pod := makeAgentRayPod("ml", "demo-ray", "rc-1", "RayCluster|demo-ray|workers|1", "workers")

	if err := mgr.resumeDeferredContainerPIDs(context.Background(), pod); err != nil {
		t.Fatalf("resumeDeferredContainerPIDs failed: %v", err)
	}
	// Placeholder PID 200 skipped; 301 and 302 (and their PGIDs) signaled.
	for _, p := range signaled {
		if p == 200 || p == -200 {
			t.Fatalf("placeholder PID 200 must not be signaled: %v", signaled)
		}
	}
	if len(signaled) < 2 {
		t.Fatalf("expected workload PIDs signaled, got %v", signaled)
	}

	// Skew > 10s emits GangResumeSkewHigh warning event.
	mgr.checkDeferredResumeSkew(pod, &gang.Directive{
		Gang:                   "rc-1",
		Gen:                    1,
		OpenDispatchedAtUnixMs: time.Now().Add(-(gang.DeferredResumeSkewWarnThreshold + 2*time.Second)).UnixMilli(),
	})
	deadline := time.Now().Add(time.Second)
	sawSkew := false
	for time.Now().Before(deadline) && !sawSkew {
		evs, _ := kube.CoreV1().Events("ml").List(context.Background(), metav1.ListOptions{})
		for _, e := range evs.Items {
			if e.Reason == gang.ReasonResumeSkewHigh {
				sawSkew = true
				break
			}
		}
		if !sawSkew {
			time.Sleep(5 * time.Millisecond)
		}
	}
	if !sawSkew {
		t.Fatalf("expected %s warning event", gang.ReasonResumeSkewHigh)
	}

	// Error-path cleanup terminates container and SIGKILLs remaining verified host PIDs when cgroup kill is skipped.
	agent.killDeferredStoppedContainer(context.Background(), pod, "containerd://ctr-1")
	if !terminated || len(killed) != 3 {
		t.Fatalf("expected TerminateContainer + 3 SIGKILLs, terminated=%v killed=%v", terminated, killed)
	}

	// Reused PID (changed startTime) is skipped on fallback SIGKILL.
	killed = nil
	rt.onTerminate = func(string) error {
		startTimes[302] = 9999
		return nil
	}
	agent.killDeferredStoppedContainer(context.Background(), pod, "containerd://ctr-1")
	for _, p := range killed {
		if p == 302 {
			t.Fatalf("expected reused PID 302 skipped, killed=%v", killed)
		}
	}
	if len(killed) != 2 {
		t.Fatalf("expected 2 verified SIGKILLs, got %v", killed)
	}

	// Successful KillContainerCgroup suppresses raw SIGKILL fallback.
	killed = nil
	startTimes[302] = 3000
	rt.onTerminate = func(string) error { return nil }
	leafCg := "kubepods.slice/kubepods-besteffort.slice/kubepods-besteffort-pod1234.slice/cri-containerd-abcdef1234567890.scope"
	resolveCgroupRootFromHostPIDFn = func(int) (string, error) { return leafCg, nil }
	killContainerCgroupFn = func(string, string) error { return nil }
	agent.killDeferredStoppedContainer(context.Background(), pod, "containerd://ctr-1")
	if len(killed) != 0 {
		t.Fatalf("expected 0 fallback SIGKILLs after cgroup kill succeeded, got %v", killed)
	}

	// Failed KillContainerCgroup falls back to verified SIGKILLs.
	killContainerCgroupFn = func(string, string) error { return errors.New("busy") }
	agent.killDeferredStoppedContainer(context.Background(), pod, "containerd://ctr-1")
	if len(killed) != 3 {
		t.Fatalf("expected 3 fallback SIGKILLs after cgroup kill failed, got %v", killed)
	}

	// hostPID == 1 must never trigger cgroup lookup.
	var cgLookedUp int
	resolveCgroupRootFromHostPIDFn = func(pid int) (string, error) {
		cgLookedUp = pid
		return "", nil
	}
	rt.pid = 1
	mgr.containerHostPIDsFn = func(context.Context, *corev1.Pod) []int { return nil }
	agent.killDeferredStoppedContainer(context.Background(), pod, "containerd://ctr-1")
	if cgLookedUp == 1 {
		t.Fatalf("expected hostPID=1 to skip cgroup lookup")
	}
}

func TestRunAlignHoldAndTargetMixedProcessRaySilentGPU(t *testing.T) {
	runCase := func(t *testing.T, mode string, verified bool, extraEnv string, transientMiss bool) []gang.ReportRequest {
		t.Helper()
		procRoot := t.TempDir()
		origProc := rayProcRootFn
		origStart := readHostPIDStartTimeFn
		t.Cleanup(func() {
			rayProcRootFn = origProc
			readHostPIDStartTimeFn = origStart
		})
		rayProcRootFn = func() string { return procRoot }
		readHostPIDStartTimeFn = func(pid int) (uint64, bool) { return uint64(pid * 10), true }

		writeEnv := func(pid int, env string) {
			d := filepath.Join(procRoot, strconv.Itoa(pid))
			_ = os.MkdirAll(d, 0o755)
			_ = os.WriteFile(filepath.Join(d, "environ"), []byte(env), 0o600)
			_ = os.WriteFile(filepath.Join(d, "cmdline"), []byte("python\x00"), 0o600)
		}
		writeEnv(701, "LD_PRELOAD="+gang.GateLibPath+"\x00")
		writeEnv(702, extraEnv)

		tokFile := filepath.Join(t.TempDir(), "token")
		_ = os.WriteFile(tokFile, []byte("tok"), 0o600)
		var mu sync.Mutex
		var reqs []gang.ReportRequest
		srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			var req gang.ReportRequest
			if err := json.NewDecoder(r.Body).Decode(&req); err == nil {
				mu.Lock()
				reqs = append(reqs, req)
				mu.Unlock()
			}
			_ = json.NewEncoder(w).Encode(gang.RPCResponse{OK: true})
		}))
		defer srv.Close()

		pod := makeAgentRayPod("ml", "demo-ray", "rc-1", "RayCluster|demo-ray|workers|1", "workers")
		pod.Annotations[gang.AnnGangIndex] = "1"
		pod.Annotations[gang.AnnGangSize] = "2"
		pod.Annotations[gang.AnnGangVIP] = "198.18.0.2"
		pod.Annotations[gang.AnnGangGen] = "1"
		ident, _ := parsePodGangIdentity(pod)
		st, _ := newGangPodState(pod, ident)
		st.hasGPU = true
		st.directive = &gang.Directive{Gen: 1, AllowSilentGPU: true}

		agent := &HibernautAgent{
			nodeName: "n1", clientset: k8sfake.NewSimpleClientset(),
			controllerServiceURL: srv.URL, saTokenPath: tokFile,
			customControllerHTTPClient: srv.Client(), log: logr.Discard(),
		}
		gatedStatus := gate.Status{
			Magic: gate.StatusMagic, Version: gate.StatusVersion,
			Entered: 5, Issued: 5, Waiting: 1, SyncedAt: 5,
			Flags: gang.GateFlagNCCLSeen,
		}
		var pidCalls atomic.Int32
		mgr := &gangManager{
			agent:      agent,
			rayEnabled: true,
			podsRootFD: -1,
			containerHostPIDsFn: func(context.Context, *corev1.Pod) []int {
				n := pidCalls.Add(1)
				if transientMiss && n == 3 {
					return nil
				}
				return []int{701, 702}
			},
			filterCUDAPIDs: func(context.Context, []int) ([]int, error) { return []int{701, 702}, nil },
			readGateStatusFn: func(pid int) (gate.Status, bool, error) {
				if pid == 701 {
					return gatedStatus, true, nil
				}
				if verified {
					return gate.Status{Magic: gate.StatusMagic, Version: gate.StatusVersion}, true, nil
				}
				return gate.Status{}, false, nil
			},
		}
		agent.gangMgr = mgr
		ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
		defer cancel()
		if mode == "hold" {
			mgr.runAlignHold(ctx, st, 1)
		} else {
			mgr.runAlignTarget(ctx, st, 1, 5)
		}
		mu.Lock()
		defer mu.Unlock()
		return append([]gang.ReportRequest(nil), reqs...)
	}

	cleanEnv := "LD_PRELOAD=" + gang.GateLibPath + "\x00"
	if reqs := runCase(t, "hold", true, cleanEnv, false); len(reqs) != 1 || reqs[0].State != gang.MemberHeld || reqs[0].Counters.Flags&gang.GateFlagSilentGPUVerified != 0 {
		t.Fatalf("hold clean mixed: unexpected %+v", reqs)
	}
	if reqs := runCase(t, "hold", true, cleanEnv, true); len(reqs) != 1 || reqs[0].State != gang.MemberHeld || reqs[0].Counters.Flags&gang.GateFlagSilentGPUVerified != 0 {
		t.Fatalf("hold transient empty PIDs retry: unexpected %+v", reqs)
	}
	if reqs := runCase(t, "hold", false, cleanEnv, false); len(reqs) != 1 || reqs[0].State != gang.MemberFailed || !strings.Contains(reqs[0].Detail, "uncovered CUDA pid 702") {
		t.Fatalf("hold uncovered CUDA PID: unexpected %+v", reqs)
	}
	if reqs := runCase(t, "target", true, cleanEnv, false); len(reqs) != 1 || reqs[0].State != gang.MemberAligned || reqs[0].Counters.Flags&gang.GateFlagSilentGPUVerified != 0 {
		t.Fatalf("target clean mixed: unexpected %+v", reqs)
	}
	overrideEnv := cleanEnv + "RAY_RUNTIME_ENV_HOOK={\"env_vars\":{\"LD_PRELOAD\":\"\"}}\x00"
	if reqs := runCase(t, "target", true, overrideEnv, false); len(reqs) != 1 || reqs[0].State != gang.MemberFailed || !strings.Contains(reqs[0].Detail, "LD_PRELOAD") {
		t.Fatalf("target runtime_env override: unexpected %+v", reqs)
	}
}
