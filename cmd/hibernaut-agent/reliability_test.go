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
	"errors"
	"math"
	"net/http"
	"net/http/httptest"
	"net/netip"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/go-logr/logr"
	specs "github.com/opencontainers/runtime-spec/specs-go"
	"golang.org/x/sys/unix"
	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/api/resource"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/runtime/schema"
	k8stypes "k8s.io/apimachinery/pkg/types"
	dynamicfake "k8s.io/client-go/dynamic/fake"
	k8sfake "k8s.io/client-go/kubernetes/fake"
	k8stesting "k8s.io/client-go/testing"
	"k8s.io/utils/ptr"

	"github.com/ai-dynamo/snapshot/agent/pkg/types"
	"github.com/gke-labs/hibernaut/pkg/gang"
	"github.com/gke-labs/hibernaut/pkg/gang/dataplane"
	"github.com/gke-labs/hibernaut/pkg/gang/gate"
	"github.com/gke-labs/hibernaut/pkg/internalauth"
	"github.com/gke-labs/hibernaut/pkg/workload"
)

func TestRayGhostLimitCheckedAndDeletedFDScan640MiBAnd5GiB(t *testing.T) {
	base := &types.AgentConfig{CRIU: types.CRIUSettings{GhostLimit: 256 << 20}}
	// Floor raises 1024 to 512 MiB.
	lowPod := &corev1.Pod{ObjectMeta: metav1.ObjectMeta{Annotations: map[string]string{gang.AnnGangGhostLimit: "1024"}}}
	gotLow, clamped, err := applyRayGhostLimitOverrideChecked(base, lowPod, true)
	if err != nil || clamped || gotLow.CRIU.GhostLimit != uint32(gang.MinRayGhostLimitBytes) {
		t.Fatalf("expected 512 MiB floor, got=%d clamped=%v err=%v", gotLow.CRIU.GhostLimit, clamped, err)
	}
	// 5 GiB clamps to uint32 max with clamped=true.
	fiveGiB := uint64(5) << 30
	hugePod := &corev1.Pod{ObjectMeta: metav1.ObjectMeta{Annotations: map[string]string{gang.AnnGangGhostLimit: strconv.FormatUint(fiveGiB, 10)}}}
	gotHuge, clamped, err := applyRayGhostLimitOverrideChecked(base, hugePod, true)
	if err != nil || !clamped || gotHuge.CRIU.GhostLimit != math.MaxUint32 {
		t.Fatalf("expected uint32 clamp, got=%d clamped=%v err=%v", gotHuge.CRIU.GhostLimit, clamped, err)
	}
	// Malformed annotation is rejected.
	for _, bad := range []string{"0", "-5", "abc", "5Gi", "99999999999999999999999"} {
		badPod := &corev1.Pod{ObjectMeta: metav1.ObjectMeta{Annotations: map[string]string{gang.AnnGangGhostLimit: bad}}}
		if _, _, err := applyRayGhostLimitOverrideChecked(base, badPod, true); err == nil {
			t.Fatalf("expected malformed ghost limit %q rejected", bad)
		}
	}

	// Real sparse unlinked files inspected via /proc/self/fd (0 disk blocks used).
	dir := t.TempDir()
	openSparseUnlinked := func(name string, size int64) *os.File {
		t.Helper()
		p := filepath.Join(dir, name)
		f, cErr := os.Create(p)
		if cErr != nil {
			t.Fatal(cErr)
		}
		if tErr := f.Truncate(size); tErr != nil {
			_ = f.Close()
			t.Fatal(tErr)
		}
		if rErr := os.Remove(p); rErr != nil {
			_ = f.Close()
			t.Fatal(rErr)
		}
		return f
	}

	// 640 MiB passes against a 1 GiB (and 640 MiB) ghost limit, and fails against 512 MiB.
	f640 := openSparseUnlinked("plasma-640m", 640<<20)
	if viol, found, timedOut := scanDeletedGhostFilesAt("/proc", []int{os.Getpid()}, 640<<20, time.Now().Add(5*time.Second), nil); found || timedOut {
		_ = f640.Close()
		t.Fatalf("expected 640 MiB deleted file to pass 640 MiB limit, got found=%v timedOut=%v viol=%+v", found, timedOut, viol)
	}
	if viol, found, _ := scanDeletedGhostFilesAt("/proc", []int{os.Getpid()}, 512<<20, time.Now().Add(5*time.Second), nil); !found || viol.size != 640<<20 {
		_ = f640.Close()
		t.Fatalf("expected 640 MiB deleted file to fail 512 MiB limit, got found=%v viol=%+v", found, viol)
	}
	_ = f640.Close()

	// 5 GiB fails even against the clamped uint32 max (4294967295).
	f5g := openSparseUnlinked("plasma-5g", int64(fiveGiB))
	viol, found, timedOut := scanDeletedGhostFilesAt("/proc", []int{os.Getpid()}, math.MaxUint32, time.Now().Add(5*time.Second), nil)
	_ = f5g.Close()
	if !found || timedOut || viol.size != fiveGiB || viol.limit != math.MaxUint32 {
		t.Fatalf("expected 5 GiB deleted file rejected at uint32 cap, got found=%v timedOut=%v viol=%+v", found, timedOut, viol)
	}

	// /memfd: (deleted) is ignored by the ghost-file scanner.
	fakeProc := t.TempDir()
	fdDir := filepath.Join(fakeProc, "4242", "fd")
	if err := os.MkdirAll(fdDir, 0o755); err != nil {
		t.Fatal(err)
	}
	if err := os.Symlink("/memfd:torch_shm (deleted)", filepath.Join(fdDir, "7")); err != nil {
		t.Fatal(err)
	}
	if _, found, _ := scanDeletedGhostFilesAt(fakeProc, []int{4242}, 512<<20, time.Time{}, func(_ string, st *unix.Stat_t) error {
		st.Mode = unix.S_IFREG
		st.Nlink = 0
		st.Size = int64(fiveGiB)
		return nil
	}); found {
		t.Fatal("expected /memfd: entry to be excluded from ghost_limit check")
	}
}

func TestVerifyRayRestorePodOwnerChainZeroWorkerHead(t *testing.T) {
	ctx := context.Background()
	makeRC := func(name, uid string, workers []interface{}, optedIn bool) *unstructured.Unstructured {
		anns := map[string]interface{}{}
		if optedIn {
			anns[gang.AnnMultiNode] = "true"
		}
		return &unstructured.Unstructured{Object: map[string]interface{}{
			"apiVersion": "ray.io/v1",
			"kind":       workload.KindRayCluster,
			"metadata":   map[string]interface{}{"name": name, "namespace": "default", "uid": uid, "annotations": anns},
			"spec": map[string]interface{}{
				"headGroupSpec": map[string]interface{}{
					"template": map[string]interface{}{
						"metadata": map[string]interface{}{"labels": map[string]interface{}{labelEnabled: "true"}},
						"spec": map[string]interface{}{
							"containers": []interface{}{map[string]interface{}{"name": "ray-head", "image": "example.invalid/ray:1"}},
						},
					},
				},
				"workerGroupSpecs": workers,
			},
		}}
	}
	soloRC := makeRC("solo", "rc-solo", []interface{}{}, false)
	multiRC := makeRC("multi", "rc-multi", []interface{}{map[string]interface{}{
		"groupName": "wg", "replicas": int64(1),
		"template": map[string]interface{}{
			"metadata": map[string]interface{}{"labels": map[string]interface{}{labelEnabled: "true"}},
			"spec": map[string]interface{}{
				"containers": []interface{}{map[string]interface{}{"name": "ray-worker", "image": "example.invalid/ray:1"}},
			},
		},
	}}, true)
	dyn := dynamicfake.NewSimpleDynamicClientWithCustomListKinds(runtime.NewScheme(), map[schema.GroupVersionResource]string{
		rayClusterGVR: "RayClusterList",
		rayJobGVR:     "RayJobList",
	}, soloRC, multiRC)
	a := &HibernautAgent{dynClient: dyn, gangMgr: &gangManager{rayEnabled: true}, log: logr.Discard()}

	makeHeadPod := func(rcName, uid string) *corev1.Pod {
		return &corev1.Pod{
			ObjectMeta: metav1.ObjectMeta{
				Name: rcName + "-head", Namespace: "default", UID: "pod-1",
				Labels: map[string]string{
					workload.LabelRayCluster:  rcName,
					workload.LabelRayNodeType: "head",
					workload.LabelRayGroup:    workload.RayHeadGroupName,
				},
				Annotations: map[string]string{
					"hibernaut.gke.io/injected": "true",
					gang.AnnGangSlot:            workload.FormatRayGangSlotAnnotation(workload.KindRayCluster, rcName, workload.RayHeadGroupName, 0),
				},
				OwnerReferences: []metav1.OwnerReference{{
					APIVersion: "ray.io/v1", Kind: workload.KindRayCluster, Name: rcName, UID: k8stypes.UID(uid),
					Controller: ptr.To(true), BlockOwnerDeletion: ptr.To(true),
				}},
			},
		}
	}
	soloPod := makeHeadPod("solo", "rc-solo")
	tgt, ok := a.resolveGangStampedPodTarget(soloPod)
	if !ok || tgt.WorkloadKind != workload.KindRayCluster || !tgt.FixedPodIdentity {
		t.Fatalf("expected 0-worker head target resolved, got ok=%v tgt=%+v", ok, tgt)
	}
	if err := a.verifyRayRestorePodOwnerChain(ctx, soloPod, tgt, []metav1.OwnerReference{{Kind: workload.KindRayCluster, Name: "solo", UID: "rc-solo"}}, "snap-1"); err != nil {
		t.Fatalf("expected 0-worker head restore authorized, got %v", err)
	}
	// Non-gang Pod must NOT be authorized to restore a multi-node RayCluster slot.
	multiPod := makeHeadPod("multi", "rc-multi")
	multiTgt := workload.BuildMultiNodeRayPodTarget("default", workload.KindRayCluster, "multi", workload.RayHeadGroupName, 0, "")
	if err := a.verifyRayRestorePodOwnerChain(ctx, multiPod, multiTgt, nil, "snap-2"); err == nil {
		t.Fatal("expected non-gang pod rejected on multi-node RayCluster")
	}
}

func TestGangSocketTuplesDiffAndRefresh(t *testing.T) {
	v0 := netip.MustParseAddr("198.18.0.1")
	v1 := netip.MustParseAddr("198.18.0.2")
	s1 := dataplane.TCPSocket{SrcIP: v0, SrcPort: 40001, DstIP: v1, DstPort: 29500}
	s2 := dataplane.TCPSocket{SrcIP: v0, SrcPort: 40002, DstIP: v1, DstPort: 29501}
	s3 := dataplane.TCPSocket{SrcIP: v0, SrcPort: 40003, DstIP: v1, DstPort: 29501}

	tuples, trunc := formatGangSocketTuples([]dataplane.TCPSocket{s2, s1}, 2)
	if trunc || len(tuples) != 2 || tuples[0] != "198.18.0.1:40001->198.18.0.2:29500" {
		t.Fatalf("unexpected tuples=%v trunc=%v", tuples, trunc)
	}
	missing, extra := diffGangSocketTuples(tuples, false, []dataplane.TCPSocket{s1, s3})
	if len(missing) != 1 || missing[0] != "198.18.0.1:40002->198.18.0.2:29501" ||
		len(extra) != 1 || extra[0] != "198.18.0.1:40003->198.18.0.2:29501" {
		t.Fatalf("unexpected diff: missing=%v extra=%v", missing, extra)
	}
	// Truncated manifest still flags missing, suppresses spurious extra.
	tTrunc, isTrunc := formatGangSocketTuples([]dataplane.TCPSocket{s1, s2}, 1)
	if !isTrunc {
		t.Fatal("expected truncated=true")
	}
	m2, e2 := diffGangSocketTuples(tTrunc, true, []dataplane.TCPSocket{s2, s3})
	if len(m2) != 1 || m2[0] != "198.18.0.1:40001->198.18.0.2:29500" || len(e2) != 0 {
		t.Fatalf("unexpected truncated diff: missing=%v extra=%v", m2, e2)
	}

	// RefreshSocketSnapshot updates manifest right before CRIU dump.
	sess := &gangCutSession{
		mgr: &gangManager{
			agent: &HibernautAgent{log: logr.Discard()},
			listVIPSocketsFn: func(*dataplane.NetNS, netip.Addr, map[netip.Addr]struct{}) ([]dataplane.TCPSocket, error) {
				return []dataplane.TCPSocket{s1}, nil
			},
		},
		st:       &gangPodState{netns: &dataplane.NetNS{}, vip: v0},
		pod:      &corev1.Pod{ObjectMeta: metav1.ObjectMeta{Name: "p-0"}},
		manifest: &types.GangManifest{PeerVIPs: []string{v1.String()}, SocketCount: 2, SocketTuples: tuples},
	}
	sess.RefreshSocketSnapshot()
	if sess.manifest.SocketCount != 1 || len(sess.manifest.SocketTuples) != 1 {
		t.Fatalf("expected refreshed manifest count=1, got %+v", sess.manifest)
	}
}

type orderRecordingRuntime struct {
	fakeTestRuntime
	mu    *sync.Mutex
	order *[]string
}

func (r *orderRecordingRuntime) TerminateContainer(_ context.Context, _ string) error {
	r.mu.Lock()
	*r.order = append(*r.order, "terminate")
	r.mu.Unlock()
	return nil
}

type uidAwareOrderRuntime struct {
	orderRecordingRuntime
	wantUID string
	cid     string
}

func (r *uidAwareOrderRuntime) ResolveContainerIDByPodUID(_ context.Context, _, _, podUID, _ string) (string, error) {
	if podUID != r.wantUID {
		return "", errors.New("pod uid mismatch")
	}
	return r.cid, nil
}

func (r *uidAwareOrderRuntime) ResolveContainerByPodUID(_ context.Context, _, _, _, _ string) (int, *specs.Spec, error) {
	return 0, nil, errors.New("unused")
}

func TestDisownAndDeleteFixedIdentityDeletesFirstAndKillsOnlyOnFailure(t *testing.T) {
	ctx := context.Background()
	makeSTSPod := func() *corev1.Pod {
		return &corev1.Pod{
			ObjectMeta: metav1.ObjectMeta{
				Name: "sts-0", Namespace: "default", UID: "uid-sts-0",
				Labels:      map[string]string{labelEnabled: "true"},
				Annotations: map[string]string{workload.AnnotationAllowStatefulSet: "true"},
				OwnerReferences: []metav1.OwnerReference{{
					APIVersion: "apps/v1", Kind: workload.KindStatefulSet, Name: "sts", UID: "uid-sts",
					Controller: ptr.To(true), BlockOwnerDeletion: ptr.To(true),
				}},
			},
			Spec: corev1.PodSpec{
				RestartPolicy: corev1.RestartPolicyAlways,
				Containers:    []corev1.Container{{Name: "trainer", Image: "img:v1"}},
			},
			Status: corev1.PodStatus{
				ContainerStatuses: []corev1.ContainerStatus{{Name: "trainer", ContainerID: "containerd://cid-1"}},
			},
		}
	}

	// Success: delete runs with GracePeriodSeconds=5, container is NOT pre-killed.
	var mu sync.Mutex
	var order []string
	var gotGrace int64 = -1
	pod := makeSTSPod()
	kubeOK := k8sfake.NewSimpleClientset(pod)
	kubeOK.PrependReactor("delete", "pods", func(action k8stesting.Action) (bool, runtime.Object, error) {
		if del, ok := action.(k8stesting.DeleteActionImpl); ok && del.DeleteOptions.GracePeriodSeconds != nil {
			gotGrace = *del.DeleteOptions.GracePeriodSeconds
		}
		mu.Lock()
		order = append(order, "delete")
		mu.Unlock()
		return false, nil, nil
	})
	aOK := &HibernautAgent{clientset: kubeOK, rt: &orderRecordingRuntime{mu: &mu, order: &order}, log: logr.Discard()}
	if !aOK.disownAndDeletePod(ctx, pod) {
		t.Fatal("expected disownAndDeletePod to return true on delete success")
	}
	if gotGrace != 5 {
		t.Fatalf("expected non-proxy FixedPodIdentity delete GracePeriodSeconds=5, got %d", gotGrace)
	}
	if strings.Join(order, ",") != "delete" {
		t.Fatalf("expected [delete] without pre-kill, got %v", order)
	}

	// Failure: delete runs first, then container is terminated.
	order = nil
	kubeFail := k8sfake.NewSimpleClientset(pod)
	kubeFail.PrependReactor("delete", "pods", func(k8stesting.Action) (bool, runtime.Object, error) {
		mu.Lock()
		order = append(order, "delete")
		mu.Unlock()
		return true, nil, apierrors.NewInternalError(errors.New("apiserver down"))
	})
	aFail := &HibernautAgent{clientset: kubeFail, rt: &orderRecordingRuntime{mu: &mu, order: &order}, log: logr.Discard()}
	if aFail.disownAndDeletePod(ctx, pod) {
		t.Fatal("expected disownAndDeletePod to return false on delete failure")
	}
	if strings.Join(order, ",") != "delete,terminate" {
		t.Fatalf("expected [delete,terminate], got %v", order)
	}

	// Empty containerID must never resolve by Pod name alone without PodUIDRuntime.
	noCIDPod := makeSTSPod()
	noCIDPod.Status.ContainerStatuses = nil
	order = nil
	aNoUID := &HibernautAgent{rt: &orderRecordingRuntime{mu: &mu, order: &order}, log: logr.Discard()}
	aNoUID.terminateFixedIdentityContainerBestEffort(ctx, noCIDPod)
	if len(order) != 0 {
		t.Fatalf("expected no name-only terminate without PodUIDRuntime, got %v", order)
	}
	aWrongUID := &HibernautAgent{
		rt:  &uidAwareOrderRuntime{orderRecordingRuntime: orderRecordingRuntime{mu: &mu, order: &order}, wantUID: "uid-replacement", cid: "cid-new"},
		log: logr.Discard(),
	}
	aWrongUID.terminateFixedIdentityContainerBestEffort(ctx, noCIDPod)
	if len(order) != 0 {
		t.Fatalf("expected no terminate on mismatched Pod UID, got %v", order)
	}
	aMatchUID := &HibernautAgent{
		rt:  &uidAwareOrderRuntime{orderRecordingRuntime: orderRecordingRuntime{mu: &mu, order: &order}, wantUID: "uid-sts-0", cid: "cid-1"},
		log: logr.Discard(),
	}
	aMatchUID.terminateFixedIdentityContainerBestEffort(ctx, noCIDPod)
	if strings.Join(order, ",") != "terminate" {
		t.Fatalf("expected terminate on matching Pod UID, got %v", order)
	}

	// Proxy Skipped=true must return false so capture never treats it as deleted.
	tokPath := filepath.Join(t.TempDir(), "token")
	if err := os.WriteFile(tokPath, []byte("tok"), 0o600); err != nil {
		t.Fatal(err)
	}
	skipSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		_ = json.NewEncoder(w).Encode(internalauth.AgentActionResponse{OK: true, Skipped: true})
	}))
	t.Cleanup(skipSrv.Close)
	aSkip := &HibernautAgent{
		nodeName:                   "n1",
		controllerServiceURL:       skipSrv.URL,
		customControllerHTTPClient: skipSrv.Client(),
		saTokenPath:                tokPath,
		log:                        logr.Discard(),
	}
	if aSkip.disownAndDeletePod(ctx, pod) {
		t.Fatal("expected disownAndDeletePod to return false when proxy returns Skipped=true")
	}

	// waitForPodDeletionObserved handles DeletionTimestamp, NotFound, UID change, and timeout.
	origInterval := fixedIdentityDeleteObserveInterval
	fixedIdentityDeleteObserveInterval = 10 * time.Millisecond
	t.Cleanup(func() { fixedIdentityDeleteObserveInterval = origInterval })
	liveKube := k8sfake.NewSimpleClientset(pod.DeepCopy())
	aWait := &HibernautAgent{clientset: liveKube, log: logr.Discard()}
	shortCtx, cancelShort := context.WithTimeout(ctx, 30*time.Millisecond)
	if aWait.waitForPodDeletionObserved(shortCtx, pod) {
		cancelShort()
		t.Fatal("expected timeout while Pod has no DeletionTimestamp")
	}
	cancelShort()
	delPod := pod.DeepCopy()
	delTS := metav1.Now()
	delPod.DeletionTimestamp = &delTS
	_, _ = liveKube.CoreV1().Pods("default").Update(ctx, delPod, metav1.UpdateOptions{})
	if !aWait.waitForPodDeletionObserved(ctx, pod) {
		t.Fatal("expected true when DeletionTimestamp is set")
	}
	replPod := pod.DeepCopy()
	replPod.UID = "uid-sts-0-new"
	aRepl := &HibernautAgent{clientset: k8sfake.NewSimpleClientset(replPod), log: logr.Discard()}
	if !aRepl.waitForPodDeletionObserved(ctx, pod) {
		t.Fatal("expected true when Pod UID changed")
	}
	aGone := &HibernautAgent{clientset: k8sfake.NewSimpleClientset(), log: logr.Discard()}
	if !aGone.waitForPodDeletionObserved(ctx, pod) {
		t.Fatal("expected true when Pod is NotFound")
	}
}

func TestGangCutDeadlineFitAndTighteningContext(t *testing.T) {
	ctx := context.Background()
	pod := &corev1.Pod{
		ObjectMeta: metav1.ObjectMeta{Name: "g-0", Namespace: "default", UID: "u0"},
		Spec:       corev1.PodSpec{Containers: []corev1.Container{{Name: "trainer", Image: "img:1"}}},
	}
	// Default estimate never sets observedSaveEst; huge duration does not overflow.
	if sec, obs := estimateGangSaveDuration(pod, nil); sec <= 0 || obs != 0 {
		t.Fatalf("expected default sec>0 obs=0, got sec=%d obs=%s", sec, obs)
	}
	sm60 := &unstructured.Unstructured{Object: map[string]any{
		"status": map[string]any{"lastSnapshotDuration": "60s"},
	}}
	if sec, obs := estimateGangSaveDuration(pod, sm60); sec != 60 || obs != 60*time.Second {
		t.Fatalf("expected 60s observed, got sec=%d obs=%s", sec, obs)
	}
	smHuge := &unstructured.Unstructured{Object: map[string]any{
		"status": map[string]any{"lastSnapshotDuration": "2562047h47m16.5s"},
	}}
	if sec, obs := estimateGangSaveDuration(pod, smHuge); sec <= 0 || obs <= 0 {
		t.Fatalf("expected non-overflowing huge duration, got sec=%d obs=%s", sec, obs)
	}

	now := time.Unix(1700000000, 0)
	st := &gangPodState{
		pod:       pod,
		ident:     gangPodIdentity{id: "gid", index: 0, size: 2, gen: 2},
		directive: &gang.Directive{Gang: "gid", Gen: 2, Phase: gang.PhaseCutting, Capture: true, DeadlineUnix: now.Add(3 * time.Second).Unix()},
		notifyCh:  make(chan struct{}),
	}
	// Hardcoded default (observedSaveEst == 0) never rejects a 3s remaining window.
	sessDefault := &gangCutSession{st: st, pod: pod, cutGen: 2, saveEstSec: 60}
	if err := sessDefault.checkDeadlineFit(now); err != nil {
		t.Fatalf("expected default estimate not to reject 3s remaining, got %v", err)
	}
	// Observed 60s rejects 3s (< 30s) and allows 30s close call.
	sessObs := &gangCutSession{st: st, pod: pod, cutGen: 2, saveEstSec: 60, observedSaveEst: 60 * time.Second}
	if err := sessObs.checkDeadlineFit(now); err == nil {
		t.Fatal("expected observed 60s to reject 3s remaining")
	}
	st.directive.DeadlineUnix = now.Add(30 * time.Second).Unix()
	if err := sessObs.checkDeadlineFit(now); err != nil {
		t.Fatalf("expected observed 60s to allow 30s close call, got %v", err)
	}
	st.directive.DeadlineUnix = now.Unix()
	if err := sessDefault.checkDeadlineFit(now); err == nil || !strings.Contains(err.Error(), "deadline expired") {
		t.Fatalf("expected expired deadline rejected, got %v", err)
	}

	// withDeadlineContext clamps to initial deadline and tightens on 2nd victim for same cutGen.
	initDL := time.Now().Add(60 * time.Second).Unix()
	st.mu.Lock()
	st.directive = &gang.Directive{Gang: "gid", Gen: 2, Phase: gang.PhaseCutting, Capture: true, DeadlineUnix: initDL}
	st.mu.Unlock()
	dCtx, cancel := sessDefault.withDeadlineContext(ctx)
	defer cancel()
	if gotDL, ok := dCtx.Deadline(); !ok || gotDL.Unix() != initDL {
		t.Fatalf("expected initial deadline %d, got ok=%v dl=%v", initDL, ok, gotDL)
	}
	// Different gen must not cancel.
	st.mu.Lock()
	st.directive = &gang.Directive{Gang: "gid", Gen: 3, Phase: gang.PhaseEscalating, Capture: true, DeadlineUnix: time.Now().Add(-5 * time.Second).Unix()}
	st.broadcastLocked()
	st.mu.Unlock()
	time.Sleep(20 * time.Millisecond)
	if dCtx.Err() != nil {
		t.Fatalf("expected different-gen directive not to cancel, got %v", dCtx.Err())
	}
	// Same-gen shorter deadline cancels promptly with DeadlineExceeded cause.
	st.mu.Lock()
	st.directive = &gang.Directive{Gang: "gid", Gen: 2, Phase: gang.PhaseEscalating, Capture: true, DeadlineUnix: time.Now().Add(-1 * time.Second).Unix()}
	st.broadcastLocked()
	st.mu.Unlock()
	select {
	case <-dCtx.Done():
		if !errors.Is(context.Cause(dCtx), context.DeadlineExceeded) {
			t.Fatalf("expected DeadlineExceeded cause, got %v", context.Cause(dCtx))
		}
	case <-time.After(2 * time.Second):
		t.Fatal("timed out waiting for tightened cut deadline cancellation")
	}

	// runAttempt rejects before plugAndBuildManifest when remaining budget < observedSaveEst/2.
	var (
		mu          sync.Mutex
		failedCalls int
		listedSocks bool
	)
	mgr := &gangManager{
		agent: &HibernautAgent{nodeName: "n1", log: logr.Discard()},
		listVIPSocketsFn: func(*dataplane.NetNS, netip.Addr, map[netip.Addr]struct{}) ([]dataplane.TCPSocket, error) {
			mu.Lock()
			listedSocks = true
			mu.Unlock()
			return nil, nil
		},
		reportFn: func(_ context.Context, req gang.ReportRequest) (gang.RPCResponse, int, error) {
			if req.State == gang.MemberFailed {
				mu.Lock()
				failedCalls++
				mu.Unlock()
			}
			return gang.RPCResponse{OK: true}, http.StatusOK, nil
		},
	}
	stRun := &gangPodState{
		pod:   pod,
		ident: gangPodIdentity{id: "gid", index: 0, size: 2, gen: 2},
		directive: &gang.Directive{
			Gang: "gid", Gen: 2, Phase: gang.PhaseCutting, Capture: true,
			DeadlineUnix: time.Now().Add(3 * time.Second).Unix(),
		},
		notifyCh: make(chan struct{}),
	}
	sessRun := &gangCutSession{mgr: mgr, st: stRun, pod: pod, observedSaveEst: 60 * time.Second}
	retry, _, err := sessRun.runAttempt(ctx, "spot", 1)
	if retry || err == nil || !strings.Contains(err.Error(), "cannot fit observed save estimate") {
		t.Fatalf("expected pre-plug deadline-fit rejection, got retry=%v err=%v", retry, err)
	}
	if listedSocks || failedCalls != 1 {
		t.Fatalf("expected no plug/socket listing and 1 MemberFailed report, got listed=%v failed=%d", listedSocks, failedCalls)
	}
}

func TestReversibleGangNCCLNotInterceptedWatch(t *testing.T) {
	ctx := context.Background()
	pmon := "# gpu pid type sm mem enc dec command\n0 100 C 0 0 - - python\n1 200 C 72 30 - - python\n"
	if parseNvidiaSMIPmonBusyPIDs(pmon, map[int]struct{}{100: {}}, ncclBusyGPUUtilMinPct) {
		t.Fatal("expected idle pid 100 not busy")
	}
	if !parseNvidiaSMIPmonBusyPIDs(pmon, map[int]struct{}{200: {}}, ncclBusyGPUUtilMinPct) {
		t.Fatal("expected pid 200 at 72% SM busy")
	}

	kube := k8sfake.NewSimpleClientset()
	pod := &corev1.Pod{
		ObjectMeta: metav1.ObjectMeta{Name: "g-0", Namespace: "default", UID: "u0"},
		Spec: corev1.PodSpec{Containers: []corev1.Container{{
			Name: "trainer",
			Resources: corev1.ResourceRequirements{
				Limits: corev1.ResourceList{"nvidia.com/gpu": resource.MustParse("1")},
			},
		}}},
	}
	var (
		mu          sync.Mutex
		busy        bool
		probeOK     = true
		intercepted bool
		reported    []bool
	)
	mgr := &gangManager{
		agent:               &HibernautAgent{clientset: kube, nodeName: "n1", log: logr.Discard()},
		containerHostPIDsFn: func(context.Context, *corev1.Pod) []int { return []int{200} },
		readGateStatusFn: func(int) (gate.Status, bool, error) {
			mu.Lock()
			ok := intercepted
			mu.Unlock()
			if ok {
				return gate.Status{Entered: 1, Issued: 1, Flags: gang.GateFlagNCCLSeen}, true, nil
			}
			return gate.Status{}, true, nil
		},
		probePodGPUBusyFn: func(context.Context, *corev1.Pod, []int) (bool, bool) {
			mu.Lock()
			defer mu.Unlock()
			return busy, probeOK
		},
		reportFn: func(_ context.Context, req gang.ReportRequest) (gang.RPCResponse, int, error) {
			if req.NCCLUnprotected != nil {
				mu.Lock()
				reported = append(reported, *req.NCCLUnprotected)
				mu.Unlock()
			}
			return gang.RPCResponse{OK: true}, http.StatusOK, nil
		},
	}
	st := &gangPodState{
		pod:           pod,
		ident:         gangPodIdentity{id: "gid", index: 0, size: 2, gen: 1},
		hasGPU:        true,
		readyReported: true,
		directive:     &gang.Directive{Gang: "gid", Gen: 1, Phase: gang.PhaseRunning},
		notifyCh:      make(chan struct{}),
	}
	t0 := time.Date(2026, 12, 24, 12, 0, 0, 0, time.UTC)

	// Busy for 100s (< 120s), then failed probe (!ok) resets timer, then idle resets timer.
	busy = true
	mgr.checkPodNCCLInterception(ctx, st, t0.Add(-150*time.Second))
	mgr.checkPodNCCLInterception(ctx, st, t0.Add(-50*time.Second))
	probeOK = false
	mgr.checkPodNCCLInterception(ctx, st, t0.Add(-10*time.Second))
	if !st.ncclBusySince.IsZero() {
		t.Fatalf("expected probe !ok to reset ncclBusySince, got %v", st.ncclBusySince)
	}
	probeOK = true
	mgr.checkPodNCCLInterception(ctx, st, t0)
	mgr.checkPodNCCLInterception(ctx, st, t0.Add(100*time.Second))
	if st.ncclUnprotected || len(reported) != 0 {
		t.Fatalf("expected still protected at 100s, reported=%v", reported)
	}
	busy = false
	mgr.checkPodNCCLInterception(ctx, st, t0.Add(110*time.Second))
	busy = true
	mgr.checkPodNCCLInterception(ctx, st, t0.Add(130*time.Second))
	mgr.checkPodNCCLInterception(ctx, st, t0.Add(249*time.Second))
	if st.ncclUnprotected || len(reported) != 0 {
		t.Fatalf("expected idle reset to keep pod protected at 119s since restart, reported=%v", reported)
	}

	// >= 120s busy with 0 NCCL calls marks unprotected and emits Warning once.
	mgr.checkPodNCCLInterception(ctx, st, t0.Add(250*time.Second))
	mgr.checkPodNCCLInterception(ctx, st, t0.Add(260*time.Second))
	if !st.ncclUnprotected || len(reported) != 1 || !reported[0] {
		t.Fatalf("expected single unprotected=true report, got unprotected=%v reported=%v", st.ncclUnprotected, reported)
	}
	if !mgr.refreshNCCLProtectionBeforeCut(ctx, st, pod) {
		t.Fatal("expected pre-cut check to remain unprotected with 0 NCCL calls")
	}

	// Wait briefly for async event creation.
	deadline := time.Now().Add(2 * time.Second)
	sawWarn := false
	for time.Now().Before(deadline) {
		evs, _ := kube.CoreV1().Events("default").List(ctx, metav1.ListOptions{})
		for _, ev := range evs.Items {
			if ev.Reason == gang.ReasonNCCLNotIntercepted && ev.Type == corev1.EventTypeWarning {
				sawWarn = true
			}
		}
		if sawWarn {
			break
		}
		time.Sleep(10 * time.Millisecond)
	}
	if !sawWarn {
		t.Fatal("expected Warning GangNCCLNotIntercepted event")
	}

	// 1st intercepted NCCL call clears unprotected and reports false.
	mu.Lock()
	intercepted = true
	mu.Unlock()
	mgr.checkPodNCCLInterception(ctx, st, t0.Add(270*time.Second))
	if st.ncclUnprotected || !st.ncclIntercepted || len(reported) != 2 || reported[1] {
		t.Fatalf("expected recovery report [true,false], got unprotected=%v reported=%v", st.ncclUnprotected, reported)
	}

	// Verify AllowSilentGPU (Ray only) via verifySilentGPUPod:
	// 1. Busy Ray GPU actor with libnccl.so.2 mapped, trusted gate, and 0 collectives
	//    stays protected past 120s and proceeds through a successful cut.
	procRoot := t.TempDir()
	origProcRoot := rayProcRootFn
	rayProcRootFn = func() string { return procRoot }
	t.Cleanup(func() { rayProcRootFn = origProcRoot })
	writeProc := func(pid int, env, cmdline, maps string) {
		dir := filepath.Join(procRoot, strconv.Itoa(pid))
		if err := os.MkdirAll(dir, 0o755); err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(filepath.Join(dir, "environ"), []byte(env), 0o644); err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(filepath.Join(dir, "cmdline"), []byte(cmdline), 0o644); err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(filepath.Join(dir, "maps"), []byte(maps), 0o644); err != nil {
			t.Fatal(err)
		}
	}
	ncclMaps := "7f0000000000-7f0000100000 r-xp 00000000 08:01 123 /usr/lib/x86_64-linux-gnu/libnccl.so.2\n"
	writeProc(200, "LD_PRELOAD="+gang.GateLibPath+"\x00", "python\x00ray_actor.py\x00", ncclMaps)

	mgr.rayEnabled = true
	mgr.filterCUDAPIDs = func(context.Context, []int) ([]int, error) { return []int{200}, nil }
	mu.Lock()
	intercepted = false
	busy = true
	probeOK = true
	mu.Unlock()
	raySt := &gangPodState{
		pod:           pod,
		ident:         gangPodIdentity{id: "rid", index: 1, size: 2, gen: 1},
		hasGPU:        true,
		readyReported: true,
		directive:     &gang.Directive{Gang: "rid", Gen: 1, Phase: gang.PhaseRunning, AllowSilentGPU: true},
		notifyCh:      make(chan struct{}),
	}
	mgr.checkPodNCCLInterception(ctx, raySt, t0)
	mgr.checkPodNCCLInterception(ctx, raySt, t0.Add(200*time.Second))
	if raySt.ncclUnprotected || mgr.refreshNCCLProtectionBeforeCut(ctx, raySt, pod) {
		t.Fatal("expected verified Ray GPU actor with libnccl.so.2 mapped and 0 collectives to stay protected")
	}
	if ok, _, _, reason := mgr.verifySilentGPUPod(ctx, pod, nil); !ok {
		t.Fatalf("expected verifySilentGPUPod=true for Ray actor, got %q", reason)
	}
	rayRec := &gang.Record{
		SchemaVersion: 1, ID: "rid", RootUID: "rid", Namespace: "default",
		RootKind: workload.KindRayCluster, RootName: "rc", Size: 2,
		Mode: gang.ModeFullGang, VIPCIDR: gang.DefaultVIPCIDR,
		Gen: 1, Rev: 1, Phase: gang.PhaseRunning, AllowSilentGPU: true,
		Members: map[int]*gang.MemberRecord{
			0: {Index: 0, PodName: "rc-head", PodUID: "uh", PodIP: "10.0.0.1", State: gang.MemberReady, HasGPU: false},
			1: {Index: 1, PodName: "g-0", PodUID: "u0", PodIP: "10.0.0.2", State: gang.MemberReady, HasGPU: true},
		},
	}
	if _, res := gang.Advance(rayRec, gang.Event{Kind: gang.EventCutRequest, Index: 1, Gen: 1, Reason: "spot", CutDeadlineUnix: t0.Add(300 * time.Second).Unix()}, t0.Add(200*time.Second)); !res.Accepted || rayRec.Phase != gang.PhaseQuiescing {
		t.Fatalf("expected Ray cut accepted after 200s busy 0-NCCL actor, got phase=%s res=%+v", rayRec.Phase, res)
	}
	_, _ = gang.Advance(rayRec, gang.Event{Kind: gang.EventReport, Index: 0, Gen: 2, State: gang.MemberHeld}, t0.Add(201*time.Second))
	_, _ = gang.Advance(rayRec, gang.Event{Kind: gang.EventReport, Index: 1, Gen: 2, State: gang.MemberHeld, Counters: gang.Counters{Flags: gang.GateFlagSilentGPUVerified}}, t0.Add(201*time.Second))
	_, _ = gang.Advance(rayRec, gang.Event{Kind: gang.EventReport, Index: 0, Gen: 2, State: gang.MemberAligned}, t0.Add(202*time.Second))
	_, _ = gang.Advance(rayRec, gang.Event{Kind: gang.EventReport, Index: 1, Gen: 2, State: gang.MemberAligned, Counters: gang.Counters{Flags: gang.GateFlagSilentGPUVerified}}, t0.Add(202*time.Second))
	if rayRec.Phase != gang.PhaseCutting {
		t.Fatalf("expected Ray silent-GPU cut to reach Cutting, got %s (reason=%q)", rayRec.Phase, rayRec.LastReason)
	}

	// 2. Stripped-LD_PRELOAD Ray actor stays fail-closed and is flagged unprotected.
	writeProc(200, "FOO=bar\x00", "python\x00ray_actor.py\x00", ncclMaps)
	strippedSt := &gangPodState{
		pod:           pod,
		ident:         gangPodIdentity{id: "rid2", index: 1, size: 2, gen: 1},
		hasGPU:        true,
		readyReported: true,
		directive:     &gang.Directive{Gang: "rid2", Gen: 1, Phase: gang.PhaseRunning, AllowSilentGPU: true},
		notifyCh:      make(chan struct{}),
	}
	mgr.checkPodNCCLInterception(ctx, strippedSt, t0)
	mgr.checkPodNCCLInterception(ctx, strippedSt, t0.Add(120*time.Second))
	if !strippedSt.ncclUnprotected {
		t.Fatal("expected stripped-LD_PRELOAD Ray actor to be flagged unprotected")
	}

	// 3. Non-Ray bypass (AllowSilentGPU=false) stays fail-closed even with gate mapped and LD_PRELOAD intact.
	writeProc(200, "LD_PRELOAD="+gang.GateLibPath+"\x00", "python\x00train.py\x00", ncclMaps)
	nonRaySt := &gangPodState{
		pod:           pod,
		ident:         gangPodIdentity{id: "jid", index: 0, size: 2, gen: 1},
		hasGPU:        true,
		readyReported: true,
		directive:     &gang.Directive{Gang: "jid", Gen: 1, Phase: gang.PhaseRunning, AllowSilentGPU: false},
		notifyCh:      make(chan struct{}),
	}
	mgr.checkPodNCCLInterception(ctx, nonRaySt, t0)
	mgr.checkPodNCCLInterception(ctx, nonRaySt, t0.Add(120*time.Second))
	if !nonRaySt.ncclUnprotected {
		t.Fatal("expected non-Ray busy 0-NCCL pod to be flagged unprotected")
	}

	// 4. Genuine DDP & agent restart recovery: first intercepted status sends
	//    NCCLUnprotected=false even when !recovered; retries on 200 OK=false;
	//    refreshNCCLProtectionBeforeCut flushes unreported false and clears Record.
	ddpRec := &gang.Record{
		SchemaVersion: 1, ID: "ddp", RootUID: "ddp", Namespace: "default",
		RootKind: workload.KindJob, RootName: "ddp", Size: 2,
		Mode: gang.ModeFullGang, VIPCIDR: gang.DefaultVIPCIDR,
		Gen: 1, Rev: 1, Phase: gang.PhaseRunning, NCCLUnprotected: true,
		Members: map[int]*gang.MemberRecord{
			0: {Index: 0, PodName: "g-0", PodUID: "u0", PodIP: "10.0.0.1", State: gang.MemberReady, HasGPU: true, NCCLUnprotected: true},
			1: {Index: 1, PodName: "g-1", PodUID: "u1", PodIP: "10.0.0.2", State: gang.MemberReady, HasGPU: true},
		},
	}
	var (
		ackOK      bool
		ddpReports []bool
	)
	mgr.reportFn = func(_ context.Context, req gang.ReportRequest) (gang.RPCResponse, int, error) {
		if req.NCCLUnprotected != nil {
			ddpReports = append(ddpReports, *req.NCCLUnprotected)
			if ackOK {
				v := *req.NCCLUnprotected
				_, _ = gang.Advance(ddpRec, gang.Event{
					Kind: gang.EventReport, Index: req.Gang.Index, Gen: req.Gang.Gen,
					PodName: "g-0", PodUID: "u0", PodIP: "10.0.0.1", HasGPU: true,
					State: gang.MemberReady, NCCLUnprotected: &v,
				}, t0)
			}
		}
		return gang.RPCResponse{OK: ackOK}, http.StatusOK, nil
	}
	mu.Lock()
	intercepted = true
	mu.Unlock()
	restartedSt := &gangPodState{
		pod:           pod,
		ident:         gangPodIdentity{id: "ddp", index: 0, size: 2, gen: 1},
		hasGPU:        true,
		readyReported: true,
		directive:     &gang.Directive{Gang: "ddp", Gen: 1, Phase: gang.PhaseRunning},
		notifyCh:      make(chan struct{}),
	}
	// First report gets HTTP 200 with OK=false -> must NOT be marked reported.
	mgr.checkPodNCCLInterception(ctx, restartedSt, t0)
	if len(ddpReports) != 1 || ddpReports[0] || restartedSt.ncclUnprotectedReported || !ddpRec.Members[0].NCCLUnprotected {
		t.Fatalf("expected unacked false report on 200 OK=false, got reports=%v reported=%v rec=%v",
			ddpReports, restartedSt.ncclUnprotectedReported, ddpRec.Members[0].NCCLUnprotected)
	}
	// Pre-cut refresh flushes unreported false once server acks OK=true.
	ackOK = true
	if mgr.refreshNCCLProtectionBeforeCut(ctx, restartedSt, pod) {
		t.Fatal("expected refreshNCCLProtectionBeforeCut=false for intercepted DDP pod")
	}
	if len(ddpReports) != 2 || ddpReports[1] || !restartedSt.ncclUnprotectedReported || ddpRec.IsNCCLUnprotected() {
		t.Fatalf("expected acked false flush to clear Record, got reports=%v reported=%v rec=%v",
			ddpReports, restartedSt.ncclUnprotectedReported, ddpRec.IsNCCLUnprotected())
	}
	// Same gen does not re-report; advancing to gen 2 sends one more false.
	mgr.checkPodNCCLInterception(ctx, restartedSt, t0.Add(10*time.Second))
	if len(ddpReports) != 2 {
		t.Fatalf("expected no duplicate false report in same gen, got %v", ddpReports)
	}
	restartedSt.directive = &gang.Directive{Gang: "ddp", Gen: 2, Phase: gang.PhaseRunning}
	mgr.checkPodNCCLInterception(ctx, restartedSt, t0.Add(20*time.Second))
	if len(ddpReports) != 3 || ddpReports[2] {
		t.Fatalf("expected one false report on new gen 2, got %v", ddpReports)
	}

	// 5. newGangPodState excludes restored and cold-restarted Pods from isRestorePod.
	for _, tc := range []struct {
		name string
		anns map[string]string
		want bool
	}{
		{"pending_restore", map[string]string{annRestoreFrom: "s1"}, true},
		{"already_restored", map[string]string{annRestoreFrom: "s1", annRestoreDone: "true"}, false},
		{"cold_restarted", map[string]string{annRestoreFrom: "s1", "hibernaut.gke.io/cold-restarted": "true"}, false},
		{"fresh", nil, false},
	} {
		p := makeAgentTestGangPod("p-" + tc.name)
		for k, v := range tc.anns {
			p.Annotations[k] = v
		}
		id, ok := parsePodGangIdentity(p)
		if !ok {
			t.Fatal("parsePodGangIdentity failed")
		}
		ps, err := newGangPodState(p, id)
		if err != nil {
			t.Fatal(err)
		}
		if ps.isRestorePod != tc.want {
			t.Fatalf("%s: isRestorePod=%v, want %v", tc.name, ps.isRestorePod, tc.want)
		}
	}
}

func TestAllRanksStillGateHeldChecksZeroTarget(t *testing.T) {
	ctx := context.Background()
	pod := makeAgentTestGangPod("train-0")
	var entered uint64
	mgr := &gangManager{
		agent:               &HibernautAgent{nodeName: "n1", log: logr.Discard()},
		containerHostPIDsFn: func(context.Context, *corev1.Pod) []int { return []int{300} },
		readGateStatusFn: func(int) (gate.Status, bool, error) {
			return gate.Status{Magic: gate.StatusMagic, Version: gate.StatusVersion, Entered: entered, Issued: entered, Waiting: 1, Flags: gang.GateFlagNCCLSeen}, true, nil
		},
	}
	st := &gangPodState{
		pod:            pod,
		hasGPU:         true,
		netns:          openTestDummyNetNS(t),
		cmdPage:        openTestCmdPage(t),
		plugged:        true,
		pluggedGen:     2,
		lastAlignRanks: 1,
		directive: &gang.Directive{
			Gang: "g1", Gen: 2, Phase: gang.PhaseCutting, Target: 0,
			DeadlineUnix: time.Now().Add(60 * time.Second).Unix(),
		},
		notifyCh: make(chan struct{}),
	}
	sess := &gangCutSession{mgr: mgr, st: st, pod: pod, cutGen: 2, manifest: &types.GangManifest{ID: "g1", Gen: 2}}
	entered = 0
	if !sess.allRanksStillGateHeld(ctx) {
		t.Fatal("expected allRanksStillGateHeld=true when target=0 and entered=0")
	}
	entered = 1
	if sess.allRanksStillGateHeld(ctx) {
		t.Fatal("expected allRanksStillGateHeld=false when target=0 and entered=1")
	}
	entered = 0
	mgr.readGateStatusFn = func(int) (gate.Status, bool, error) {
		return gate.Status{Magic: gate.StatusMagic, Version: gate.StatusVersion, Waiting: 1, Flags: gang.GateFlagNCCLSeen | gang.GateFlagMultiProvider}, true, nil
	}
	if sess.allRanksStillGateHeld(ctx) {
		t.Fatal("expected allRanksStillGateHeld=false when GateFlagMultiProvider is set")
	}
}

func TestGangNCCLUnalignableSteadyStateAndPreCut(t *testing.T) {
	ctx := context.Background()
	t0 := time.Date(2026, 12, 26, 12, 0, 0, 0, time.UTC)

	if !isActiveGateRank(gate.Status{Flags: gang.GateFlagMultiProvider}) {
		t.Fatal("expected flag-only GateFlagMultiProvider to count as active gate rank")
	}
	if !isActiveGateRank(gate.Status{Flags: gang.GateFlagConcurrentLaunch}) {
		t.Fatal("expected flag-only GateFlagConcurrentLaunch to count as active gate rank")
	}
	if !isDeterministicRollback(abnormalGateReason(gang.GateFlagMultiProvider, 1)) {
		t.Fatal("expected GateFlagMultiProvider reason to be a deterministic rollback")
	}

	countEventCreates := func(kube *k8sfake.Clientset, evType, reason, wantSubstr string) int {
		count := 0
		for _, act := range kube.Actions() {
			if act.GetVerb() != "create" || act.GetResource().Resource != "events" {
				continue
			}
			ca, ok := act.(k8stesting.CreateAction)
			if !ok {
				continue
			}
			ev, ok := ca.GetObject().(*corev1.Event)
			if ok && ev.Reason == reason && ev.Type == evType && strings.Contains(ev.Message, wantSubstr) {
				count++
			}
		}
		return count
	}
	waitWarn := func(t *testing.T, kube *k8sfake.Clientset, wantSubstr string) int {
		t.Helper()
		deadline := time.Now().Add(2 * time.Second)
		for time.Now().Before(deadline) {
			if count := countEventCreates(kube, corev1.EventTypeWarning, gang.ReasonNCCLUnalignable, wantSubstr); count > 0 {
				return count
			}
			time.Sleep(10 * time.Millisecond)
		}
		t.Fatalf("timed out waiting for Warning %s containing %q", gang.ReasonNCCLUnalignable, wantSubstr)
		return 0
	}

	t.Run("healthy_then_concurrent_retries_report_and_recovers_only_after_exit", func(t *testing.T) {
		pod := makeAgentTestGangPod("unalign-0")
		kube := k8sfake.NewSimpleClientset(pod)
		var (
			mu         sync.Mutex
			statuses   = map[int]gate.Status{100: {Entered: 1, Issued: 1, Flags: gang.GateFlagNCCLSeen}}
			probeCalls int
			reported   []bool
			failNext   bool
		)
		mgr := &gangManager{
			agent: &HibernautAgent{clientset: kube, nodeName: "n1", log: logr.Discard()},
			containerHostPIDsFn: func(context.Context, *corev1.Pod) []int {
				mu.Lock()
				defer mu.Unlock()
				pids := make([]int, 0, len(statuses))
				for pid := range statuses {
					pids = append(pids, pid)
				}
				return pids
			},
			readGateStatusFn: func(pid int) (gate.Status, bool, error) {
				mu.Lock()
				defer mu.Unlock()
				s, ok := statuses[pid]
				return s, ok, nil
			},
			pidIdentityFn: func(pid int) (uint64, bool, error) {
				mu.Lock()
				defer mu.Unlock()
				if _, ok := statuses[pid]; !ok {
					return 0, false, nil
				}
				return uint64(pid * 10), true, nil
			},
			probePodGPUBusyFn: func(context.Context, *corev1.Pod, []int) (bool, bool) {
				mu.Lock()
				probeCalls++
				mu.Unlock()
				return false, true
			},
			reportFn: func(_ context.Context, req gang.ReportRequest) (gang.RPCResponse, int, error) {
				mu.Lock()
				defer mu.Unlock()
				if req.NCCLUnprotected != nil {
					reported = append(reported, *req.NCCLUnprotected)
				}
				if failNext {
					failNext = false
					return gang.RPCResponse{}, http.StatusServiceUnavailable, nil
				}
				return gang.RPCResponse{OK: true}, http.StatusOK, nil
			},
		}
		st := &gangPodState{
			pod:                   pod,
			ident:                 gangPodIdentity{id: "gid", index: 0, size: 2, gen: 1},
			hasGPU:                true,
			readyReported:         true,
			ncclUnprotectedWarned: true, // prior GangNCCLNotIntercepted must not suppress GangNCCLUnalignable
			directive:             &gang.Directive{Gang: "gid", Gen: 1, Phase: gang.PhaseRunning},
			notifyCh:              make(chan struct{}),
		}

		// Healthy interception latches and reports false; next clean poll skips pmon and RPCs.
		mgr.checkPodNCCLInterception(ctx, st, t0)
		mgr.checkPodNCCLInterception(ctx, st, t0.Add(10*time.Second))
		if !st.ncclIntercepted || st.ncclUnprotected || probeCalls != 0 || len(reported) != 1 || reported[0] {
			t.Fatalf("expected settled healthy state, intercepted=%v unprot=%v probes=%d reported=%v",
				st.ncclIntercepted, st.ncclUnprotected, probeCalls, reported)
		}

		// Later concurrent launch on the settled pod must be caught immediately (no 120s wait),
		// emit one Warning, and retry a failed unprotected=true report.
		mu.Lock()
		statuses[100] = gate.Status{Entered: 5, Issued: 4, Flags: gang.GateFlagNCCLSeen | gang.GateFlagConcurrentLaunch}
		failNext = true
		mu.Unlock()
		mgr.checkPodNCCLInterception(ctx, st, t0.Add(20*time.Second))
		if !st.ncclUnprotected || st.ncclIntercepted || st.ncclUnprotectedReported || len(reported) != 2 || !reported[1] {
			t.Fatalf("expected immediate unprotected with pending retry, unprot=%v reportedFlag=%v reported=%v",
				st.ncclUnprotected, st.ncclUnprotectedReported, reported)
		}
		firstWarns := waitWarn(t, kube, "concurrent NCCL launching threads")

		// Next poll retries the failed report and deduplicates the warning; third poll sends no RPC.
		mgr.checkPodNCCLInterception(ctx, st, t0.Add(30*time.Second))
		mgr.checkPodNCCLInterception(ctx, st, t0.Add(40*time.Second))
		if !st.ncclUnprotectedReported || len(reported) != 3 || !reported[2] || probeCalls != 0 {
			t.Fatalf("expected single retry and no pmon probes, reportedFlag=%v reported=%v probes=%d",
				st.ncclUnprotectedReported, reported, probeCalls)
		}
		if !mgr.refreshNCCLProtectionBeforeCut(ctx, st, pod) {
			t.Fatal("expected pre-cut check to stay unprotected while concurrent rank is alive")
		}
		time.Sleep(30 * time.Millisecond)
		if got := waitWarn(t, kube, "concurrent NCCL launching threads"); firstWarns != 1 || got != 1 {
			t.Fatalf("expected deduplicated warning create count 1, got first=%d total=%d", firstWarns, got)
		}

		// Once the bad process exits and a clean rank runs, protection recovers with unalignable recovery text.
		mu.Lock()
		delete(statuses, 100)
		statuses[101] = gate.Status{Entered: 1, Issued: 1, Flags: gang.GateFlagNCCLSeen}
		mu.Unlock()
		mgr.checkPodNCCLInterception(ctx, st, t0.Add(50*time.Second))
		if st.ncclUnprotected || !st.ncclIntercepted || len(reported) != 4 || reported[3] {
			t.Fatalf("expected recovery after bad process exit, unprot=%v reported=%v", st.ncclUnprotected, reported)
		}
		deadline := time.Now().Add(2 * time.Second)
		for time.Now().Before(deadline) && countEventCreates(kube, corev1.EventTypeNormal, gang.ReasonNCCLIntercepted, "after unalignable process cleared") == 0 {
			time.Sleep(10 * time.Millisecond)
		}
		if countEventCreates(kube, corev1.EventTypeNormal, gang.ReasonNCCLIntercepted, "after unalignable process cleared") != 1 {
			t.Fatal("expected unalignable recovery event message")
		}
	})

	t.Run("mixed_ranks_healthy_plus_unalignable_and_pre_cut", func(t *testing.T) {
		pod := makeAgentTestGangPod("mixed-0")
		kube := k8sfake.NewSimpleClientset(pod)
		statuses := map[int]gate.Status{
			201: {Entered: 10, Issued: 10, Flags: gang.GateFlagNCCLSeen},
			202: {Entered: 2, Issued: 2, Flags: gang.GateFlagNCCLSeen | gang.GateFlagConcurrentLaunch},
		}
		var (
			repMu       sync.Mutex
			reported    []bool
			unalignable []bool
		)
		mgr := &gangManager{
			agent:               &HibernautAgent{clientset: kube, nodeName: "n1", log: logr.Discard()},
			containerHostPIDsFn: func(context.Context, *corev1.Pod) []int { return []int{201, 202} },
			readGateStatusFn:    func(pid int) (gate.Status, bool, error) { return statuses[pid], true, nil },
			pidIdentityFn:       func(pid int) (uint64, bool, error) { return uint64(pid * 10), true, nil },
			probePodGPUBusyFn: func(context.Context, *corev1.Pod, []int) (bool, bool) {
				t.Fatal("unexpected pmon probe")
				return false, false
			},
			reportFn: func(_ context.Context, req gang.ReportRequest) (gang.RPCResponse, int, error) {
				repMu.Lock()
				defer repMu.Unlock()
				if req.NCCLUnprotected != nil {
					reported = append(reported, *req.NCCLUnprotected)
					unalignable = append(unalignable, req.NCCLUnalignable)
				}
				return gang.RPCResponse{OK: true}, http.StatusOK, nil
			},
		}
		st := &gangPodState{
			pod:                     pod,
			ident:                   gangPodIdentity{id: "gid", index: 0, size: 2, gen: 1},
			hasGPU:                  true,
			readyReported:           true,
			ncclIntercepted:         true,
			ncclUnprotectedReported: true,
			ncclReportedGen:         1,
			directive:               &gang.Directive{Gang: "gid", Gen: 1, Phase: gang.PhaseRunning},
			notifyCh:                make(chan struct{}),
		}
		t.Cleanup(func() {
			st.mu.Lock()
			st.closeLocked()
			st.mu.Unlock()
		})
		if !mgr.refreshNCCLProtectionBeforeCut(ctx, st, pod) {
			t.Fatal("expected pre-cut check to reject mixed healthy+unalignable ranks even when previously intercepted")
		}
		deadline := time.Now().Add(2 * time.Second)
		for time.Now().Before(deadline) {
			repMu.Lock()
			n := len(reported)
			repMu.Unlock()
			if n >= 1 {
				break
			}
			time.Sleep(5 * time.Millisecond)
		}
		repMu.Lock()
		gotRep := append([]bool(nil), reported...)
		gotUnalign := append([]bool(nil), unalignable...)
		repMu.Unlock()
		if !mgr.currentNCCLUnprotected(st) || len(gotRep) != 1 || !gotRep[0] || !gotUnalign[0] {
			t.Fatalf("expected unprotected=true unalignable=true report, unprot=%v reported=%v unalign=%v",
				mgr.currentNCCLUnprotected(st), gotRep, gotUnalign)
		}
		_ = waitWarn(t, kube, "concurrent NCCL launching threads")
	})

	t.Run("multi_provider_flag_only_beats_silent_gpu_and_timer", func(t *testing.T) {
		procRoot := t.TempDir()
		origProcRoot := rayProcRootFn
		rayProcRootFn = func() string { return procRoot }
		t.Cleanup(func() { rayProcRootFn = origProcRoot })
		pidDir := filepath.Join(procRoot, "301")
		if err := os.MkdirAll(pidDir, 0o755); err != nil {
			t.Fatal(err)
		}
		_ = os.WriteFile(filepath.Join(pidDir, "environ"), []byte("LD_PRELOAD="+gang.GateLibPath+"\x00"), 0o644)
		_ = os.WriteFile(filepath.Join(pidDir, "cmdline"), []byte("python\x00worker.py\x00"), 0o644)
		_ = os.WriteFile(filepath.Join(pidDir, "maps"), []byte("7f0000000000-7f0000100000 r-xp 00000000 08:01 1 /usr/lib/libnccl.so.2\n"), 0o644)

		pod := makeAgentTestGangPod("mp-0")
		kube := k8sfake.NewSimpleClientset(pod)
		var reported []bool
		mgr := &gangManager{
			agent:               &HibernautAgent{clientset: kube, nodeName: "n1", log: logr.Discard()},
			rayEnabled:          true,
			containerHostPIDsFn: func(context.Context, *corev1.Pod) []int { return []int{301} },
			filterCUDAPIDs:      func(context.Context, []int) ([]int, error) { return []int{301}, nil },
			readGateStatusFn: func(int) (gate.Status, bool, error) {
				return gate.Status{Flags: gang.GateFlagMultiProvider}, true, nil
			},
			pidIdentityFn: func(pid int) (uint64, bool, error) { return uint64(pid * 10), true, nil },
			probePodGPUBusyFn: func(context.Context, *corev1.Pod, []int) (bool, bool) {
				t.Fatal("unexpected pmon probe on multi-provider flag-only status")
				return false, false
			},
			reportFn: func(_ context.Context, req gang.ReportRequest) (gang.RPCResponse, int, error) {
				if req.NCCLUnprotected != nil {
					reported = append(reported, *req.NCCLUnprotected)
				}
				return gang.RPCResponse{OK: true}, http.StatusOK, nil
			},
		}
		if ok, det, cmdUnmapped, reason := mgr.verifySilentGPUPod(ctx, pod, nil); ok || !det || cmdUnmapped || !strings.Contains(reason, "multiple NCCL providers") {
			t.Fatalf("expected verifySilentGPUPod to deny GateFlagMultiProvider, got ok=%v det=%v cmdUnmapped=%v reason=%q",
				ok, det, cmdUnmapped, reason)
		}
		st := &gangPodState{
			pod:           pod,
			ident:         gangPodIdentity{id: "rid", index: 0, size: 2, gen: 1},
			hasGPU:        true,
			readyReported: true,
			directive:     &gang.Directive{Gang: "rid", Gen: 1, Phase: gang.PhaseRunning, AllowSilentGPU: true},
			notifyCh:      make(chan struct{}),
		}
		mgr.checkPodNCCLInterception(ctx, st, t0)
		if !st.ncclUnprotected || len(reported) != 1 || !reported[0] {
			t.Fatalf("expected immediate unprotected=true on flag-only multi-provider, unprot=%v reported=%v", st.ncclUnprotected, reported)
		}
		if !mgr.refreshNCCLProtectionBeforeCut(ctx, st, pod) {
			t.Fatal("expected pre-cut check to deny silent-GPU recovery on multi-provider")
		}
		_ = waitWarn(t, kube, "multiple NCCL providers")
	})
}

func TestGangNCCLFatalPIDLifecycleAndIncompleteScan(t *testing.T) {
	ctx := context.Background()
	t0 := time.Date(2026, 12, 26, 12, 0, 0, 0, time.UTC)

	type pidRead struct {
		st     gate.Status
		mapped bool
		err    error
	}
	type pidID struct {
		start  uint64
		exists bool
		err    error
	}
	newHarness := func(name string) (*gangManager, *gangPodState, *corev1.Pod, *sync.Mutex, *[]int, *bool, map[int]pidRead, map[int]pidID, *[]gang.ReportRequest) {
		pod := makeAgentTestGangPod(name)
		kube := k8sfake.NewSimpleClientset(pod)
		mu := &sync.Mutex{}
		pids := []int{}
		incomplete := false
		reads := map[int]pidRead{}
		ids := map[int]pidID{}
		var reps []gang.ReportRequest
		mgr := &gangManager{
			agent: &HibernautAgent{clientset: kube, nodeName: "n1", log: logr.Discard()},
			containerHostPIDsStatusFn: func(context.Context, *corev1.Pod) ([]int, bool) {
				mu.Lock()
				defer mu.Unlock()
				return append([]int(nil), pids...), incomplete
			},
			readGateStatusFn: func(pid int) (gate.Status, bool, error) {
				mu.Lock()
				defer mu.Unlock()
				r := reads[pid]
				return r.st, r.mapped, r.err
			},
			pidIdentityFn: func(pid int) (uint64, bool, error) {
				mu.Lock()
				defer mu.Unlock()
				id, ok := ids[pid]
				if !ok {
					return 0, false, nil
				}
				return id.start, id.exists, id.err
			},
			probePodGPUBusyFn: func(context.Context, *corev1.Pod, []int) (bool, bool) { return false, true },
			reportFn: func(_ context.Context, req gang.ReportRequest) (gang.RPCResponse, int, error) {
				mu.Lock()
				reps = append(reps, req)
				mu.Unlock()
				return gang.RPCResponse{OK: true}, http.StatusOK, nil
			},
		}
		st := &gangPodState{
			pod:           pod,
			ident:         gangPodIdentity{id: "gid", index: 0, size: 2, gen: 1},
			hasGPU:        true,
			readyReported: true,
			directive:     &gang.Directive{Gang: "gid", Gen: 1, Rev: 1, Phase: gang.PhaseRunning},
			notifyCh:      make(chan struct{}),
		}
		return mgr, st, pod, mu, &pids, &incomplete, reads, ids, &reps
	}

	t.Run("mixed_rank_transient_error_missing_map_and_silent_gpu_blocked", func(t *testing.T) {
		mgr, st, pod, mu, pids, incomplete, reads, ids, reps := newHarness("fatal-err-0")
		// Distinct host PIDs sharing container-namespace Status.PID=1 to verify host-PID keying.
		*pids = []int{201, 202}
		reads[201] = pidRead{st: gate.Status{PID: 1, Entered: 3, Issued: 3, Flags: gang.GateFlagNCCLSeen}, mapped: true}
		reads[202] = pidRead{st: gate.Status{PID: 1, Entered: 1, Issued: 1, Flags: gang.GateFlagMultiProvider}, mapped: true}
		ids[201] = pidID{start: 400, exists: true}
		ids[202] = pidID{start: 500, exists: true}

		mgr.checkPodNCCLInterception(ctx, st, t0)
		if !st.ncclUnprotected || !st.ncclUnalignable || len(*reps) != 1 || !(*reps)[0].NCCLUnalignable {
			t.Fatalf("expected unalignable report, unprot=%v unalign=%v reps=%+v", st.ncclUnprotected, st.ncclUnalignable, *reps)
		}

		// Transient read error on fatal rank alongside healthy peer must not clear.
		mu.Lock()
		reads[202] = pidRead{err: unix.EIO}
		mu.Unlock()
		mgr.checkPodNCCLInterception(ctx, st, t0.Add(10*time.Second))
		if !st.ncclUnalignable || !mgr.refreshNCCLProtectionBeforeCut(ctx, st, pod) {
			t.Fatal("transient read error cleared unalignable state")
		}

		// Missing gate map while host PID is still alive must not clear.
		mu.Lock()
		reads[202] = pidRead{mapped: false}
		mu.Unlock()
		mgr.checkPodNCCLInterception(ctx, st, t0.Add(20*time.Second))
		if !st.ncclUnalignable || !mgr.refreshNCCLProtectionBeforeCut(ctx, st, pod) {
			t.Fatal("missing gate map cleared unalignable state")
		}

		// Omitted PID with transient identity error must not clear, and blocks recordVerifiedSilentGPU.
		mu.Lock()
		*pids = []int{201}
		ids[202] = pidID{exists: true, err: unix.EIO}
		mu.Unlock()
		mgr.checkPodNCCLInterception(ctx, st, t0.Add(30*time.Second))
		if !st.ncclUnalignable {
			t.Fatal("transient pidIdentityFn error cleared unalignable state")
		}
		if mgr.recordVerifiedSilentGPU(ctx, st, pod, st.ident, 1, st.ncclObsSeq, false, ncclReportRunIfIdle) {
			t.Fatal("expected recordVerifiedSilentGPU blocked while fatal PID remains")
		}

		// Even after PID 202 exits, an incomplete scan still blocks clearing (including silent GPU).
		mu.Lock()
		ids[202] = pidID{exists: false}
		*incomplete = true
		mu.Unlock()
		mgr.checkPodNCCLInterception(ctx, st, t0.Add(40*time.Second))
		if len(st.ncclFatalPIDs) != 0 || !st.ncclUnalignable || !mgr.refreshNCCLProtectionBeforeCut(ctx, st, pod) {
			t.Fatalf("expected retired PID yet blocked clear on incomplete scan, fatal=%v unalign=%v", st.ncclFatalPIDs, st.ncclUnalignable)
		}
		if mgr.recordVerifiedSilentGPU(ctx, st, pod, st.ident, 1, st.ncclObsSeq, true, ncclReportRunIfIdle) {
			t.Fatal("expected recordVerifiedSilentGPU blocked on incomplete scan")
		}

		// Complete scan recovers via pre-cut with adjusted recovery message.
		mu.Lock()
		*incomplete = false
		mu.Unlock()
		if mgr.refreshNCCLProtectionBeforeCut(ctx, st, pod) {
			t.Fatal("expected pre-cut recovery once fatal PID exited and scan is complete")
		}
		if st.ncclUnprotected || st.ncclUnalignable || len(*reps) != 2 || *(*reps)[1].NCCLUnprotected ||
			!strings.Contains((*reps)[1].Detail, "after unalignable process cleared") {
			t.Fatalf("unexpected recovery state/report: unprot=%v unalign=%v reps=%+v", st.ncclUnprotected, st.ncclUnalignable, *reps)
		}
	})

	t.Run("partial_cgroup_walk_and_root_pid_fallback", func(t *testing.T) {
		root := t.TempDir()
		if err := os.WriteFile(filepath.Join(root, "cgroup.procs"), []byte("201\n"), 0o644); err != nil {
			t.Fatal(err)
		}
		sub := filepath.Join(root, "sub")
		if err := os.MkdirAll(sub, 0o755); err != nil {
			t.Fatal(err)
		}
		subProcs := filepath.Join(sub, "cgroup.procs")
		if err := os.WriteFile(subProcs, []byte("202\n"), 0o644); err != nil {
			t.Fatal(err)
		}
		if pids, inc := readCgroupTreePIDs(root); inc || len(pids) != 2 {
			t.Fatalf("expected complete cgroup walk of 2 PIDs, got pids=%v incomplete=%v", pids, inc)
		}
		if _, inc := readCgroupTreePIDs(filepath.Join(root, "missing")); !inc {
			t.Fatal("expected missing cgroup root to be incomplete")
		}
		if err := os.WriteFile(subProcs, []byte("not-a-pid\n"), 0o644); err != nil {
			t.Fatal(err)
		}
		if pids, inc := readCgroupTreePIDs(root); !inc || len(pids) != 1 || pids[0] != 201 {
			t.Fatalf("expected malformed cgroup.procs to mark incomplete, got pids=%v incomplete=%v", pids, inc)
		}
		if os.Geteuid() != 0 {
			if err := os.WriteFile(subProcs, []byte("202\n"), 0o644); err != nil {
				t.Fatal(err)
			}
			if err := os.Chmod(sub, 0o000); err != nil {
				t.Fatal(err)
			}
			t.Cleanup(func() { _ = os.Chmod(sub, 0o755) })
			if pids, inc := readCgroupTreePIDs(root); !inc || len(pids) != 1 || pids[0] != 201 {
				t.Fatalf("expected unreadable subdir to mark incomplete, got pids=%v incomplete=%v", pids, inc)
			}
		}

		// Root-PID fallback via runtime.ResolveContainer reports incomplete=true.
		cid := strings.Repeat("a", 64)
		pod := makeAgentTestGangPod("fallback-0")
		pod.Status.ContainerStatuses = []corev1.ContainerStatus{{
			Name:        pod.Spec.Containers[0].Name,
			ContainerID: "containerd://" + cid,
			State:       corev1.ContainerState{Running: &corev1.ContainerStateRunning{}},
		}}
		mgr := &gangManager{agent: &HibernautAgent{rt: &stubGangRuntime{pids: map[string]int{cid: 4242}}, log: logr.Discard()}}
		if pids, inc := mgr.containerHostPIDsWithStatus(ctx, pod); !inc || len(pids) != 1 || pids[0] != 4242 {
			t.Fatalf("expected root-PID fallback incomplete=true, got pids=%v incomplete=%v", pids, inc)
		}
	})

	t.Run("execve_clean_read_retirement", func(t *testing.T) {
		mgr, st, _, mu, pids, _, reads, ids, reps := newHarness("fatal-exec-0")
		*pids = []int{202}
		reads[202] = pidRead{st: gate.Status{Entered: 2, Issued: 2, Flags: gang.GateFlagConcurrentLaunch}, mapped: true}
		ids[202] = pidID{start: 500, exists: true}
		mgr.checkPodNCCLInterception(ctx, st, t0)
		if !st.ncclUnalignable || len(st.ncclFatalPIDs) != 1 {
			t.Fatalf("expected tracked fatal PID 202, got %+v", st.ncclFatalPIDs)
		}
		// Same host PID and start ticks after in-place execve, now mapping a clean gate page.
		mu.Lock()
		reads[202] = pidRead{st: gate.Status{Entered: 1, Issued: 1, Flags: gang.GateFlagNCCLSeen}, mapped: true}
		mu.Unlock()
		mgr.checkPodNCCLInterception(ctx, st, t0.Add(10*time.Second))
		if st.ncclUnprotected || st.ncclUnalignable || len(st.ncclFatalPIDs) != 0 || len(*reps) != 2 || *(*reps)[1].NCCLUnprotected {
			t.Fatalf("expected clean mapped read to retire execve PID, unprot=%v unalign=%v fatal=%v",
				st.ncclUnprotected, st.ncclUnalignable, st.ncclFatalPIDs)
		}
	})

	t.Run("true_exit_pid_reuse_and_unknown_start", func(t *testing.T) {
		mgr, st, _, mu, pids, _, reads, ids, _ := newHarness("fatal-reuse-0")
		*pids = []int{201, 202, 203}
		reads[201] = pidRead{st: gate.Status{Entered: 1, Issued: 1, Flags: gang.GateFlagNCCLSeen}, mapped: true}
		reads[202] = pidRead{st: gate.Status{Flags: gang.GateFlagMultiProvider}, mapped: true}
		reads[203] = pidRead{st: gate.Status{Flags: gang.GateFlagMultiProvider}, mapped: true}
		ids[201] = pidID{start: 100, exists: true}
		ids[202] = pidID{exists: true, err: unix.EACCES} // unknown start ticks
		ids[203] = pidID{start: 700, exists: true}
		mgr.checkPodNCCLInterception(ctx, st, t0)
		if st.ncclFatalPIDs[202].hasStart || !st.ncclFatalPIDs[203].hasStart {
			t.Fatalf("unexpected tracked entries: %+v", st.ncclFatalPIDs)
		}

		// Omit 202 and 203: unknown-start 202 with readable start stays; same-start 203 stays.
		mu.Lock()
		*pids = []int{201}
		ids[202] = pidID{start: 999, exists: true}
		ids[203] = pidID{start: 700, exists: true}
		mu.Unlock()
		mgr.checkPodNCCLInterception(ctx, st, t0.Add(10*time.Second))
		if len(st.ncclFatalPIDs) != 2 || !st.ncclUnalignable {
			t.Fatalf("expected both 202 and 203 retained, got %+v", st.ncclFatalPIDs)
		}

		// PID 203 reused (start 701) retires 203; 202 still blocks until positive exit.
		mu.Lock()
		ids[203] = pidID{start: 701, exists: true}
		mu.Unlock()
		mgr.checkPodNCCLInterception(ctx, st, t0.Add(20*time.Second))
		if _, ok := st.ncclFatalPIDs[203]; ok {
			t.Fatal("expected reused PID 203 retired")
		}
		if _, ok := st.ncclFatalPIDs[202]; !ok || !st.ncclUnalignable {
			t.Fatalf("expected unknown-start PID 202 to keep blocking, got %+v", st.ncclFatalPIDs)
		}

		// PID 202 positively exits -> recovers.
		mu.Lock()
		ids[202] = pidID{exists: false}
		mu.Unlock()
		mgr.checkPodNCCLInterception(ctx, st, t0.Add(30*time.Second))
		if st.ncclUnprotected || st.ncclUnalignable || len(st.ncclFatalPIDs) != 0 {
			t.Fatalf("expected recovery after 202 exit, unprot=%v fatal=%+v", st.ncclUnprotected, st.ncclFatalPIDs)
		}
	})
}

func TestGangNCCLOrderedReportingAndPhaseGuard(t *testing.T) {
	ctx := context.Background()
	t0 := time.Date(2026, 12, 26, 12, 0, 0, 0, time.UTC)

	t.Run("delayed_clean_false_rpc_racing_fatal_pre_cut", func(t *testing.T) {
		pod := makeAgentTestGangPod("race-0")
		kube := k8sfake.NewSimpleClientset(pod)
		rec := &gang.Record{
			SchemaVersion: 1, ID: "gid", Namespace: "default", Size: 1, Gen: 1, Rev: 1,
			Phase: gang.PhaseRunning,
			Members: map[int]*gang.MemberRecord{
				0: {Index: 0, PodName: pod.Name, PodUID: string(pod.UID), PodIP: "10.0.0.1", State: gang.MemberReady, HasGPU: true},
			},
		}
		var (
			mu          sync.Mutex
			curStatus   = gate.Status{Entered: 1, Issued: 1, Flags: gang.GateFlagNCCLSeen}
			inFlight    int
			maxInFlight int
			sent        []gang.ReportRequest
		)
		falseStarted := make(chan struct{})
		releaseFalse := make(chan struct{})
		mgr := &gangManager{
			agent:               &HibernautAgent{clientset: kube, nodeName: "n1", log: logr.Discard()},
			containerHostPIDsFn: func(context.Context, *corev1.Pod) []int { return []int{100} },
			readGateStatusFn: func(int) (gate.Status, bool, error) {
				mu.Lock()
				defer mu.Unlock()
				return curStatus, true, nil
			},
			pidIdentityFn: func(int) (uint64, bool, error) { return 1000, true, nil },
			reportFn: func(_ context.Context, req gang.ReportRequest) (gang.RPCResponse, int, error) {
				mu.Lock()
				inFlight++
				if inFlight > maxInFlight {
					maxInFlight = inFlight
				}
				idx := len(sent)
				sent = append(sent, req)
				mu.Unlock()
				if idx == 0 && req.NCCLUnprotected != nil && !*req.NCCLUnprotected {
					close(falseStarted)
					<-releaseFalse
				}
				mu.Lock()
				if req.NCCLUnprotected != nil {
					v := *req.NCCLUnprotected
					_, _ = gang.Advance(rec, gang.Event{
						Kind: gang.EventReport, Index: 0, Gen: req.Gang.Gen,
						PodUID: string(pod.UID), PodIP: "10.0.0.1", HasGPU: true,
						State: gang.MemberReady, NCCLUnprotected: &v, NCCLUnalignable: req.NCCLUnalignable,
					}, t0)
				}
				inFlight--
				mu.Unlock()
				return gang.RPCResponse{OK: true}, http.StatusOK, nil
			},
		}
		st := &gangPodState{
			pod:           pod,
			ident:         gangPodIdentity{id: "gid", index: 0, size: 1, gen: 1},
			hasGPU:        true,
			readyReported: true,
			directive:     &gang.Directive{Gang: "gid", Gen: 1, Rev: 1, Phase: gang.PhaseRunning},
			notifyCh:      make(chan struct{}),
		}
		pollDone := make(chan struct{})
		go func() {
			defer close(pollDone)
			mgr.checkPodNCCLInterception(ctx, st, t0)
		}()
		select {
		case <-falseStarted:
		case <-time.After(2 * time.Second):
			t.Fatal("timed out waiting for clean false RPC to start")
		}

		// Fatal pre-cut must return true immediately while the clean false RPC is still blocked.
		mu.Lock()
		curStatus = gate.Status{Entered: 2, Issued: 2, Flags: gang.GateFlagNCCLSeen | gang.GateFlagMultiProvider}
		mu.Unlock()
		preCutDone := make(chan bool, 1)
		go func() {
			preCutDone <- mgr.refreshNCCLProtectionBeforeCut(ctx, st, pod)
		}()
		select {
		case declined := <-preCutDone:
			if !declined {
				t.Fatal("expected fatal pre-cut to decline (true)")
			}
		case <-time.After(500 * time.Millisecond):
			t.Fatal("fatal pre-cut blocked behind in-flight clean RPC")
		}

		close(releaseFalse)
		select {
		case <-pollDone:
		case <-time.After(2 * time.Second):
			t.Fatal("timed out waiting for coalesced sender to finish")
		}

		mu.Lock()
		defer mu.Unlock()
		if maxInFlight != 1 || len(sent) != 2 || *sent[0].NCCLUnprotected || !*sent[1].NCCLUnprotected || !sent[1].NCCLUnalignable {
			t.Fatalf("expected serialized [false, true(unalignable)], maxInFlight=%d sent=%+v", maxInFlight, sent)
		}
		if !rec.IsNCCLUnprotected() || !rec.IsNCCLUnalignable() {
			t.Fatalf("expected final controller state unprotected+unalignable, got %+v", rec.Members[0])
		}
		st.mu.Lock()
		reported := st.ncclUnprotectedReported
		st.mu.Unlock()
		if !reported {
			t.Fatal("expected final fatal report latched as reported")
		}
	})

	t.Run("synchronous_pre_cut_clear_waits_for_sender", func(t *testing.T) {
		pod := makeAgentTestGangPod("sync-clear-0")
		kube := k8sfake.NewSimpleClientset(pod)
		rec := &gang.Record{
			SchemaVersion: 1, ID: "gid", Namespace: "default", Size: 1, Gen: 1, Rev: 1,
			Phase: gang.PhaseRunning, NCCLUnprotected: true,
			Members: map[int]*gang.MemberRecord{
				0: {Index: 0, PodName: pod.Name, PodUID: string(pod.UID), PodIP: "10.0.0.1", State: gang.MemberReady, HasGPU: true, NCCLUnprotected: true},
			},
		}
		var (
			mu        sync.Mutex
			curStatus gate.Status
			sent      []bool
		)
		firstStarted := make(chan struct{})
		releaseFirst := make(chan struct{})
		secondStarted := make(chan struct{})
		releaseSecond := make(chan struct{})
		mgr := &gangManager{
			agent:               &HibernautAgent{clientset: kube, nodeName: "n1", log: logr.Discard()},
			containerHostPIDsFn: func(context.Context, *corev1.Pod) []int { return []int{100} },
			readGateStatusFn: func(int) (gate.Status, bool, error) {
				mu.Lock()
				defer mu.Unlock()
				return curStatus, true, nil
			},
			pidIdentityFn: func(int) (uint64, bool, error) { return 1000, true, nil },
			reportFn: func(_ context.Context, req gang.ReportRequest) (gang.RPCResponse, int, error) {
				mu.Lock()
				idx := len(sent)
				v := *req.NCCLUnprotected
				sent = append(sent, v)
				mu.Unlock()
				switch idx {
				case 0:
					close(firstStarted)
					<-releaseFirst
				case 1:
					close(secondStarted)
					<-releaseSecond
				}
				mu.Lock()
				_, _ = gang.Advance(rec, gang.Event{
					Kind: gang.EventReport, Index: 0, Gen: req.Gang.Gen,
					PodUID: string(pod.UID), PodIP: "10.0.0.1", HasGPU: true,
					State: gang.MemberReady, NCCLUnprotected: &v,
				}, t0)
				mu.Unlock()
				return gang.RPCResponse{OK: true}, http.StatusOK, nil
			},
		}
		st := &gangPodState{
			pod:             pod,
			ident:           gangPodIdentity{id: "gid", index: 0, size: 1, gen: 1},
			hasGPU:          true,
			readyReported:   true,
			ncclUnprotected: true,
			directive:       &gang.Directive{Gang: "gid", Gen: 1, Rev: 1, Phase: gang.PhaseRunning},
			notifyCh:        make(chan struct{}),
		}
		pollDone := make(chan struct{})
		go func() {
			defer close(pollDone)
			mgr.checkPodNCCLInterception(ctx, st, t0)
		}()
		<-firstStarted

		mu.Lock()
		curStatus = gate.Status{Entered: 1, Issued: 1, Flags: gang.GateFlagNCCLSeen}
		mu.Unlock()
		clearDone := make(chan bool, 1)
		go func() {
			clearDone <- mgr.refreshNCCLProtectionBeforeCut(ctx, st, pod)
		}()
		// Wait until pre-cut cleared local state, then release first (true) RPC.
		deadline := time.Now().Add(2 * time.Second)
		for time.Now().Before(deadline) && mgr.currentNCCLUnprotected(st) {
			time.Sleep(5 * time.Millisecond)
		}
		close(releaseFirst)
		<-secondStarted

		// While the coalesced false RPC is still in flight, pre-cut must not return yet.
		select {
		case got := <-clearDone:
			t.Fatalf("pre-cut clear returned early (%v) before false RPC completed", got)
		case <-time.After(30 * time.Millisecond):
		}

		// A caller with a short ctx deadline is bounded and does not hang forever.
		shortCtx, shortCancel := context.WithTimeout(ctx, 20*time.Millisecond)
		_ = mgr.refreshNCCLProtectionBeforeCut(shortCtx, st, pod)
		shortCancel()

		close(releaseSecond)
		select {
		case got := <-clearDone:
			if got {
				t.Fatal("expected pre-cut clear to return false")
			}
		case <-time.After(2 * time.Second):
			t.Fatal("timed out waiting for pre-cut clear")
		}
		<-pollDone
		mu.Lock()
		defer mu.Unlock()
		if len(sent) != 2 || !sent[0] || sent[1] || rec.IsNCCLUnprotected() {
			t.Fatalf("expected [true, false] and cleared controller record, sent=%v unprot=%v", sent, rec.IsNCCLUnprotected())
		}
	})

	t.Run("phase_quiescing_noop_200_then_same_gen_rollback_and_gen_retry", func(t *testing.T) {
		pod := makeAgentTestGangPod("phase-0")
		kube := k8sfake.NewSimpleClientset(pod)
		var (
			mu        sync.Mutex
			nextDir   *gang.Directive
			curStatus = gate.Status{Flags: gang.GateFlagMultiProvider}
			sent      []gang.ReportRequest
		)
		mgr := &gangManager{
			agent:               &HibernautAgent{clientset: kube, nodeName: "n1", log: logr.Discard()},
			containerHostPIDsFn: func(context.Context, *corev1.Pod) []int { return []int{100} },
			readGateStatusFn: func(int) (gate.Status, bool, error) {
				mu.Lock()
				defer mu.Unlock()
				return curStatus, true, nil
			},
			pidIdentityFn:     func(int) (uint64, bool, error) { return 1000, true, nil },
			ensureDataplaneFn: func(context.Context, *gangPodState, *corev1.Pod, bool) error { return errors.New("skip") },
			probePodGPUBusyFn: func(context.Context, *corev1.Pod, []int) (bool, bool) { return false, true },
			filterCUDAPIDs:    func(context.Context, []int) ([]int, error) { return nil, errors.New("no-cuda") },
			reportFn: func(_ context.Context, req gang.ReportRequest) (gang.RPCResponse, int, error) {
				mu.Lock()
				defer mu.Unlock()
				sent = append(sent, req)
				return gang.RPCResponse{OK: true, Directive: nextDir}, http.StatusOK, nil
			},
		}
		st := &gangPodState{
			pod:           pod,
			ident:         gangPodIdentity{id: "gid", index: 0, size: 2, gen: 2},
			hasGPU:        true,
			readyReported: true,
			directive:     &gang.Directive{Gang: "gid", Gen: 2, Rev: 1, Phase: gang.PhaseQuiescing},
			notifyCh:      make(chan struct{}),
		}
		t.Cleanup(func() {
			st.mu.Lock()
			st.closeLocked()
			st.mu.Unlock()
		})

		// 1. Skip sending while local directive is PhaseQuiescing.
		if !mgr.refreshNCCLProtectionBeforeCut(ctx, st, pod) {
			t.Fatal("expected fatal pre-cut to decline in PhaseQuiescing")
		}
		st.mu.Lock()
		rep := st.ncclUnprotectedReported
		st.mu.Unlock()
		if rep || len(sent) != 0 {
			t.Fatalf("expected 0 RPCs and unreported in PhaseQuiescing, reported=%v sent=%d", rep, len(sent))
		}

		// 2. Running locally, but controller returns 200 OK with PhaseQuiescing (no-op): must not latch.
		st.mu.Lock()
		st.directive = &gang.Directive{Gang: "gid", Gen: 2, Rev: 2, Phase: gang.PhaseRunning}
		st.mu.Unlock()
		mu.Lock()
		nextDir = &gang.Directive{Gang: "gid", Gen: 2, Rev: 3, Phase: gang.PhaseQuiescing}
		mu.Unlock()
		mgr.checkPodNCCLInterception(ctx, st, t0)
		st.mu.Lock()
		rep = st.ncclUnprotectedReported
		st.mu.Unlock()
		if rep || len(sent) != 1 {
			t.Fatalf("expected PhaseQuiescing 200 OK not to latch, reported=%v sent=%d", rep, len(sent))
		}

		// 3. Same-gen rollbackToRunning: mismatched-gen 200 OK also does not latch; matching-gen 200 OK latches.
		st.mu.Lock()
		st.directive = &gang.Directive{Gang: "gid", Gen: 2, Rev: 4, Phase: gang.PhaseRunning}
		st.mu.Unlock()
		mu.Lock()
		nextDir = &gang.Directive{Gang: "gid", Gen: 1, Rev: 1, Phase: gang.PhaseRunning}
		mu.Unlock()
		mgr.checkPodNCCLInterception(ctx, st, t0.Add(10*time.Second))
		st.mu.Lock()
		rep = st.ncclUnprotectedReported
		st.mu.Unlock()
		if rep || len(sent) != 2 {
			t.Fatalf("expected mismatched-gen 200 OK not to latch, reported=%v sent=%d", rep, len(sent))
		}

		mu.Lock()
		nextDir = &gang.Directive{Gang: "gid", Gen: 2, Rev: 4, Phase: gang.PhaseRunning}
		mu.Unlock()
		mgr.checkPodNCCLInterception(ctx, st, t0.Add(20*time.Second))
		st.mu.Lock()
		rep = st.ncclUnprotectedReported
		repGen := st.ncclReportedGen
		st.mu.Unlock()
		if !rep || repGen != 2 || len(sent) != 3 || !sent[2].NCCLUnalignable {
			t.Fatalf("expected same-gen rollback retry to latch, reported=%v gen=%d sent=%+v", rep, repGen, sent)
		}

		// 4. reportedGen != gen retries when wasUnprotected and no NCCL seen (both !allowSilentGPU and allowSilentGPU).
		mu.Lock()
		curStatus = gate.Status{}
		nextDir = nil
		mu.Unlock()
		st.mu.Lock()
		st.ncclUnalignable = false
		st.ncclFatalPIDs = nil
		st.directive = &gang.Directive{Gang: "gid", Gen: 3, Rev: 1, Phase: gang.PhaseRunning}
		st.mu.Unlock()
		mgr.checkPodNCCLInterception(ctx, st, t0.Add(30*time.Second))
		if len(sent) != 4 || sent[3].Gang.Gen != 3 || !*sent[3].NCCLUnprotected {
			t.Fatalf("expected retry on gen bump (!allowSilentGPU), sent=%+v", sent)
		}

		mgr.rayEnabled = true
		st.mu.Lock()
		st.directive = &gang.Directive{Gang: "gid", Gen: 4, Rev: 1, Phase: gang.PhaseRunning, AllowSilentGPU: true}
		st.mu.Unlock()
		mgr.checkPodNCCLInterception(ctx, st, t0.Add(40*time.Second))
		if len(sent) != 5 || sent[4].Gang.Gen != 4 || !*sent[4].NCCLUnprotected {
			t.Fatalf("expected retry on gen bump (allowSilentGPU), sent=%+v", sent)
		}
	})
}

func TestGangAlignMultiProviderEarlyExit(t *testing.T) {
	for _, tc := range []struct {
		name      string
		isTarget  bool
		status    gate.Status
		wantState gang.MemberState
	}{
		{
			name:      "align_hold",
			status:    gate.Status{PID: 100, Entered: 5, Issued: 4, Flags: gang.GateFlagNCCLSeen | gang.GateFlagMultiProvider},
			wantState: gang.MemberHeld,
		},
		{
			name:      "align_target",
			isTarget:  true,
			status:    gate.Status{PID: 100, Entered: 1, Issued: 1, Waiting: 0, Flags: gang.GateFlagNCCLSeen | gang.GateFlagMultiProvider},
			wantState: gang.MemberAligned,
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			pod := makeAgentTestGangPod(tc.name + "-0")
			var (
				reads int
				reqs  []gang.ReportRequest
			)
			mgr := &gangManager{
				agent:               &HibernautAgent{log: logr.Discard()},
				containerHostPIDsFn: func(context.Context, *corev1.Pod) []int { return []int{100} },
				readGateStatusFn: func(int) (gate.Status, bool, error) {
					reads++
					return tc.status, true, nil
				},
				reportFn: func(_ context.Context, req gang.ReportRequest) (gang.RPCResponse, int, error) {
					reqs = append(reqs, req)
					return gang.RPCResponse{OK: true}, http.StatusOK, nil
				},
			}
			st := &gangPodState{
				pod:       pod,
				ident:     gangPodIdentity{id: "gid", index: 0, size: 2, gen: 2},
				hasGPU:    true,
				cidr:      netip.MustParsePrefix(gang.DefaultVIPCIDR),
				directive: &gang.Directive{Gang: "gid", Gen: 2, Rev: 1, Phase: gang.PhaseQuiescing},
				notifyCh:  make(chan struct{}),
			}
			ctx, cancel := context.WithTimeout(context.Background(), 200*time.Millisecond)
			defer cancel()
			if tc.isTarget {
				mgr.runAlignTarget(ctx, st, 2, 10)
			} else {
				mgr.runAlignHold(ctx, st, 2)
			}
			if reads != 1 {
				t.Fatalf("expected immediate exit on first read, got %d reads", reads)
			}
			if len(reqs) != 1 || reqs[0].State != tc.wantState || reqs[0].Counters.Flags&gang.GateFlagMultiProvider == 0 {
				t.Fatalf("expected %s report with GateFlagMultiProvider, got %+v", tc.wantState, reqs)
			}
			if !strings.Contains(st.lastRollbackReason, "multiple NCCL providers") {
				t.Fatalf("expected rollback note for multiple NCCL providers, got %q", st.lastRollbackReason)
			}
		})
	}
}

type ncclProtectionTestEnv struct {
	mgr        *gangManager
	st         *gangPodState
	pod        *corev1.Pod
	mu         sync.Mutex
	pids       []int
	incomplete bool
	reads      map[int]gate.Status
	reports    []gang.ReportRequest
	code       int
	busy       bool
}

func newNCCLProtectionTestEnv(name string, phase gang.Phase, dirGen uint64) *ncclProtectionTestEnv {
	e := &ncclProtectionTestEnv{reads: map[int]gate.Status{}, code: http.StatusOK}
	e.pod = makeAgentTestGangPod(name)
	e.mgr = &gangManager{
		agent: &HibernautAgent{clientset: k8sfake.NewSimpleClientset(e.pod), nodeName: "n1", log: logr.Discard()},
		containerHostPIDsStatusFn: func(context.Context, *corev1.Pod) ([]int, bool) {
			e.mu.Lock()
			defer e.mu.Unlock()
			return append([]int(nil), e.pids...), e.incomplete
		},
		readGateStatusFn: func(p int) (gate.Status, bool, error) {
			e.mu.Lock()
			defer e.mu.Unlock()
			s, ok := e.reads[p]
			return s, ok, nil
		},
		pidIdentityFn: func(int) (uint64, bool, error) { return 7, true, nil },
		probePodGPUBusyFn: func(context.Context, *corev1.Pod, []int) (bool, bool) {
			e.mu.Lock()
			defer e.mu.Unlock()
			return e.busy, true
		},
		reportFn: func(_ context.Context, r gang.ReportRequest) (gang.RPCResponse, int, error) {
			e.mu.Lock()
			defer e.mu.Unlock()
			e.reports = append(e.reports, r)
			return gang.RPCResponse{OK: e.code == http.StatusOK}, e.code, nil
		},
	}
	e.st = &gangPodState{
		pod:           e.pod,
		ident:         gangPodIdentity{id: "gid", index: 0, size: 2, gen: 1},
		hasGPU:        true,
		readyReported: true,
		directive:     &gang.Directive{Gang: "gid", Gen: dirGen, Rev: 1, Phase: phase},
		notifyCh:      make(chan struct{}),
	}
	return e
}

func (e *ncclProtectionTestEnv) set(code int, incomplete bool) {
	e.mu.Lock()
	e.code = code
	e.incomplete = incomplete
	e.mu.Unlock()
}

func (e *ncclProtectionTestEnv) falseCount() int {
	e.mu.Lock()
	defer e.mu.Unlock()
	n := 0
	for _, r := range e.reports {
		if r.NCCLUnprotected != nil && !*r.NCCLUnprotected {
			n++
		}
	}
	return n
}

func (e *ncclProtectionTestEnv) confirmed() bool {
	e.st.mu.Lock()
	defer e.st.mu.Unlock()
	return e.st.ncclUnprotectedReported
}

func TestGangNCCLStrictIncompleteAndPreCutClear(t *testing.T) {
	clean := gate.Status{Entered: 3, Issued: 3, Flags: gang.GateFlagNCCLSeen}
	fatal := gate.Status{Entered: 1, Issued: 1, Flags: gang.GateFlagNCCLSeen | gang.GateFlagMultiProvider}
	t0 := time.Date(2026, 12, 27, 0, 0, 0, 0, time.UTC)

	// Shared read-only proc root for silent-GPU Ray subtests (parent is not parallel;
	// cleanup runs after all parallel subtests complete).
	silentProcRoot := t.TempDir()
	silentPIDDir := filepath.Join(silentProcRoot, "200")
	if err := os.MkdirAll(silentPIDDir, 0o755); err != nil {
		t.Fatal(err)
	}
	for name, content := range map[string]string{
		"environ": "LD_PRELOAD=" + gang.GateLibPath + "\x00",
		"cmdline": "python\x00ray_actor.py\x00",
		"maps":    "7f0000000000-7f0000100000 r-xp 00000000 08:01 123 /usr/lib/x86_64-linux-gnu/libnccl.so.2\n",
	} {
		if err := os.WriteFile(filepath.Join(silentPIDDir, name), []byte(content), 0o644); err != nil {
			t.Fatal(err)
		}
	}
	origRayProcRoot := rayProcRootFn
	rayProcRootFn = func() string { return silentProcRoot }
	t.Cleanup(func() { rayProcRootFn = origRayProcRoot })

	setupSilentRay := func(name string) *ncclProtectionTestEnv {
		e := newNCCLProtectionTestEnv(name, gang.PhaseRunning, 1)
		e.mgr.rayEnabled = true
		e.mgr.filterCUDAPIDs = func(context.Context, []int) ([]int, error) { return []int{200}, nil }
		e.pids = []int{200}
		e.reads[200] = gate.Status{} // trusted gate mapped, zero collectives
		e.busy = true
		e.st.directive.AllowSilentGPU = true
		e.st.ncclUnprotected = true
		e.st.ncclUnprotectedReported = true
		e.st.ncclReportedGen = 1
		return e
	}

	setupExitedFatal := func(t *testing.T, name string) *ncclProtectionTestEnv {
		t.Helper()
		e := newNCCLProtectionTestEnv(name, gang.PhaseRunning, 1)
		e.pids, e.reads[201], e.reads[202] = []int{201, 202}, clean, fatal
		e.mgr.checkPodNCCLInterception(context.Background(), e.st, t0)
		e.st.mu.Lock()
		unalign := e.st.ncclUnalignable
		e.st.mu.Unlock()
		if !unalign {
			t.Fatal("setup: expected ncclUnalignable=true")
		}
		e.mu.Lock()
		e.pids = []int{201}
		e.mu.Unlock()
		e.mgr.pidIdentityFn = func(p int) (uint64, bool, error) { return 7, p == 201, nil }
		return e
	}

	t.Run("restart_partial_scan_never_sends_false", func(t *testing.T) {
		t.Parallel()
		ctx := context.Background()
		a := newNCCLProtectionTestEnv("inc-poll", gang.PhaseRunning, 1)
		a.pids, a.incomplete, a.reads[201] = []int{201}, true, clean
		a.mgr.checkPodNCCLInterception(ctx, a.st, t0)
		if got := a.falseCount(); got != 0 {
			t.Fatalf("restart+incomplete poll sent %d false reports, want 0", got)
		}
		a.set(http.StatusOK, false)
		a.mgr.checkPodNCCLInterception(ctx, a.st, t0.Add(10*time.Second))
		if got := a.falseCount(); got != 1 || !a.confirmed() {
			t.Fatalf("next complete poll: false=%d confirmed=%v, want 1/true", got, a.confirmed())
		}
		// Even after a complete baseline, a later incomplete scan must not send false on gen bump.
		a.st.mu.Lock()
		a.st.directive = &gang.Directive{Gang: "gid", Gen: 2, Rev: 2, Phase: gang.PhaseRunning}
		a.st.mu.Unlock()
		a.set(http.StatusOK, true)
		a.mgr.checkPodNCCLInterception(ctx, a.st, t0.Add(20*time.Second))
		if got := a.falseCount(); got != 1 {
			t.Fatalf("incomplete gen-bump poll sent false report: got %d, want 1", got)
		}

		a2 := newNCCLProtectionTestEnv("inc-precut", gang.PhaseRunning, 1)
		a2.pids, a2.incomplete, a2.reads[201] = []int{201}, true, clean
		if dec := a2.mgr.refreshNCCLProtectionBeforeCut(ctx, a2.st, a2.pod); dec {
			t.Fatal("restart+incomplete pre-cut must not decline locally")
		}
		if got := a2.falseCount(); got != 0 {
			t.Fatalf("restart+incomplete pre-cut sent %d false reports, want 0", got)
		}
	})

	t.Run("prolonged_300s_partial_scans_reset_busy_timer", func(t *testing.T) {
		t.Parallel()
		ctx := context.Background()
		b := newNCCLProtectionTestEnv("inc-busy", gang.PhaseRunning, 1)
		b.busy = true
		b.pids, b.incomplete, b.reads[201] = []int{201}, true, clean
		b.st.ncclBusySince = t0.Add(-time.Minute)
		for i := range 31 {
			b.mgr.checkPodNCCLInterception(ctx, b.st, t0.Add(time.Duration(i)*10*time.Second))
		}
		b.st.mu.Lock()
		unprot := b.st.ncclUnprotected
		busySince := b.st.ncclBusySince
		b.st.mu.Unlock()
		if unprot || !busySince.IsZero() {
			t.Fatalf("expected unprotected=false and cleared busySince, got unprot=%v busySince=%v", unprot, busySince)
		}
		if dec := b.mgr.refreshNCCLProtectionBeforeCut(ctx, b.st, b.pod); dec {
			t.Fatal("expected pre-cut not to decline after 300s of partial intercepted scans")
		}
		if got := b.falseCount(); got != 0 {
			t.Fatalf("expected 0 false reports on partial scans, got %d", got)
		}
	})

	t.Run("verify_silent_gpu_fails_closed_on_incomplete", func(t *testing.T) {
		t.Parallel()
		e := newNCCLProtectionTestEnv("inc-silent", gang.PhaseRunning, 1)
		e.pids, e.incomplete = []int{201}, true
		ok, det, cmdUnmapped, reason := e.mgr.verifySilentGPUPod(context.Background(), e.pod, nil)
		if ok || det || cmdUnmapped || !strings.Contains(reason, "incomplete") {
			t.Fatalf("verifySilentGPUPod = (%v, %v, %v, %q), want (false, false, false, *incomplete*)", ok, det, cmdUnmapped, reason)
		}
	})

	t.Run("second_victim_in_quiescing_proceeds", func(t *testing.T) {
		t.Parallel()
		ctx := context.Background()
		c := newNCCLProtectionTestEnv("quiesce-2nd", gang.PhaseRunning, 1)
		c.pids, c.reads[201] = []int{201}, clean
		c.mgr.checkPodNCCLInterception(ctx, c.st, t0)
		before := c.falseCount()
		c.st.mu.Lock()
		c.st.directive = &gang.Directive{Gang: "gid", Gen: 2, Rev: 2, Phase: gang.PhaseQuiescing}
		c.st.mu.Unlock()
		if c.mgr.refreshNCCLProtectionBeforeCut(ctx, c.st, c.pod) {
			t.Fatal("healthy second victim in PhaseQuiescing must not decline")
		}
		if got := c.falseCount(); got != before {
			t.Fatalf("expected no report sent in PhaseQuiescing, got %d -> %d", before, got)
		}
	})

	t.Run("healthy_gen_bump_503_sends_once_without_wait", func(t *testing.T) {
		t.Parallel()
		ctx := context.Background()
		e := newNCCLProtectionTestEnv("genbump-503", gang.PhaseRunning, 1)
		e.pids, e.reads[201] = []int{201}, clean
		e.mgr.checkPodNCCLInterception(ctx, e.st, t0)
		before := e.falseCount()
		e.st.mu.Lock()
		e.st.directive = &gang.Directive{Gang: "gid", Gen: 2, Rev: 5, Phase: gang.PhaseRunning}
		e.st.mu.Unlock()
		e.set(http.StatusServiceUnavailable, false)
		cctx, cancel := context.WithTimeout(ctx, 8*time.Second)
		defer cancel()
		s := time.Now()
		dec := e.mgr.refreshNCCLProtectionBeforeCut(cctx, e.st, e.pod)
		if d := time.Since(s); dec || d > time.Second {
			t.Fatalf("healthy gen bump delayed or declined: declined=%v elapsed=%v", dec, d)
		}
		if got := e.falseCount(); got != before+1 {
			t.Fatalf("expected single gen-bump report attempt, got %d -> %d", before, got)
		}
	})

	t.Run("pre_cut_clear_503_then_recovery_1s", func(t *testing.T) {
		t.Parallel()
		e := setupExitedFatal(t, "clear-503")
		e.set(http.StatusServiceUnavailable, false)
		timer := time.AfterFunc(time.Second, func() { e.set(http.StatusOK, false) })
		defer timer.Stop()
		cctx, cancel := context.WithTimeout(context.Background(), 8*time.Second)
		defer cancel()
		s := time.Now()
		dec := e.mgr.refreshNCCLProtectionBeforeCut(cctx, e.st, e.pod)
		if d := time.Since(s); dec || !e.confirmed() || d < 900*time.Millisecond || d > 4*time.Second {
			t.Fatalf("expected confirmed clear after ~1s, got declined=%v confirmed=%v elapsed=%v", dec, e.confirmed(), d)
		}
	})

	t.Run("poll_clear_503_then_pre_cut_retries_until_confirmed", func(t *testing.T) {
		t.Parallel()
		e := setupExitedFatal(t, "poll-clear-503")
		e.set(http.StatusServiceUnavailable, false)
		e.mgr.checkPodNCCLInterception(context.Background(), e.st, t0.Add(10*time.Second))
		if e.mgr.currentNCCLUnprotected(e.st) || e.confirmed() {
			t.Fatal("poll must clear locally and stay unconfirmed")
		}
		timer := time.AfterFunc(time.Second, func() { e.set(http.StatusOK, false) })
		defer timer.Stop()
		if e.mgr.refreshNCCLProtectionBeforeCut(context.Background(), e.st, e.pod) || !e.confirmed() {
			t.Fatal("pre-cut must confirm the pending clear")
		}
	})

	t.Run("pending_clear_not_resent_from_partial_scan", func(t *testing.T) {
		t.Parallel()
		e := setupExitedFatal(t, "pending-partial")
		e.set(http.StatusServiceUnavailable, false)
		e.mgr.checkPodNCCLInterception(context.Background(), e.st, t0.Add(10*time.Second))
		n := e.falseCount()
		e.set(http.StatusOK, true)
		if e.mgr.refreshNCCLProtectionBeforeCut(context.Background(), e.st, e.pod) || e.falseCount() != n {
			t.Fatalf("declined or sent clean report from partial scan: %d -> %d", n, e.falseCount())
		}
		e.set(http.StatusOK, false)
		e.mgr.checkPodNCCLInterception(context.Background(), e.st, t0.Add(20*time.Second))
		if !e.confirmed() {
			t.Fatal("next complete poll must confirm pending clear")
		}
	})

	t.Run("partial_scan_joins_inflight_clear_without_new_send_on_cancel", func(t *testing.T) {
		t.Parallel()
		e := setupExitedFatal(t, "partial-join")
		started := make(chan struct{})
		e.mgr.reportFn = func(rCtx context.Context, r gang.ReportRequest) (gang.RPCResponse, int, error) {
			e.mu.Lock()
			idx := len(e.reports)
			e.reports = append(e.reports, r)
			e.mu.Unlock()
			if idx == 1 {
				close(started)
				<-rCtx.Done()
				return gang.RPCResponse{}, 0, rCtx.Err()
			}
			return gang.RPCResponse{OK: true}, http.StatusOK, nil
		}
		pollCtx, cancelPoll := context.WithCancel(context.Background())
		pollDone := make(chan struct{})
		go func() {
			defer close(pollDone)
			e.mgr.checkPodNCCLInterception(pollCtx, e.st, t0.Add(10*time.Second))
		}()
		<-started
		e.set(http.StatusOK, true)
		preDone := make(chan bool, 1)
		go func() {
			preDone <- e.mgr.refreshNCCLProtectionBeforeCut(context.Background(), e.st, e.pod)
		}()
		select {
		case got := <-preDone:
			t.Fatalf("partial pre-cut returned early (%v) before in-flight clear ended", got)
		case <-time.After(30 * time.Millisecond):
		}
		cancelPoll()
		<-pollDone
		if dec := <-preDone; dec {
			t.Fatal("partial pre-cut must not decline after canceled in-flight clear")
		}
		if got := e.falseCount(); got != 1 {
			t.Fatalf("partial pre-cut must not originate a second false report, got %d", got)
		}
		e.st.mu.Lock()
		hasAttempt := e.st.ncclReportHasAttempt
		e.st.mu.Unlock()
		if hasAttempt {
			t.Fatal("canceled sender must clear ncclReportHasAttempt")
		}
	})

	t.Run("silent_gpu_partial_pre_cut_joins_inflight_clear", func(t *testing.T) {
		t.Parallel()
		for _, tc := range []struct {
			name       string
			cancel     bool
			failVerify bool
		}{
			{name: "release_200"},
			{name: "cancel", cancel: true},
			{name: "failed_verify_release_200", failVerify: true},
			{name: "failed_verify_cancel", cancel: true, failVerify: true},
		} {
			t.Run(tc.name, func(t *testing.T) {
				t.Parallel()
				e := setupSilentRay("silent-join-" + tc.name)
				var verifyErr atomic.Bool
				e.mgr.filterCUDAPIDs = func(context.Context, []int) ([]int, error) {
					if verifyErr.Load() {
						return nil, errors.New("transient nvml failure")
					}
					return []int{200}, nil
				}
				started := make(chan struct{})
				release := make(chan struct{})
				e.mgr.reportFn = func(rCtx context.Context, r gang.ReportRequest) (gang.RPCResponse, int, error) {
					e.mu.Lock()
					idx := len(e.reports)
					e.reports = append(e.reports, r)
					e.mu.Unlock()
					if idx == 0 {
						close(started)
						select {
						case <-release:
							return gang.RPCResponse{OK: true}, http.StatusOK, nil
						case <-rCtx.Done():
							return gang.RPCResponse{}, 0, rCtx.Err()
						}
					}
					return gang.RPCResponse{OK: true}, http.StatusOK, nil
				}
				pollCtx, cancelPoll := context.WithCancel(context.Background())
				defer cancelPoll()
				pollDone := make(chan struct{})
				go func() {
					defer close(pollDone)
					e.mgr.checkPodNCCLInterception(pollCtx, e.st, t0)
				}()
				<-started
				e.st.mu.Lock()
				if e.st.ncclIntercepted || e.st.ncclUnprotected || !e.st.ncclClearPending || !e.st.ncclReportInFlight {
					e.st.mu.Unlock()
					t.Fatal("expected silent Ray clear pending and in flight without latching ncclIntercepted")
				}
				e.st.mu.Unlock()

				if tc.failVerify {
					verifyErr.Store(true)
				} else {
					e.set(http.StatusOK, true)
				}
				preDone := make(chan bool, 1)
				go func() {
					preDone <- e.mgr.refreshNCCLProtectionBeforeCut(context.Background(), e.st, e.pod)
				}()
				select {
				case got := <-preDone:
					t.Fatalf("silent-GPU pre-cut returned early (%v) before in-flight clear ended", got)
				case <-time.After(50 * time.Millisecond):
				}
				if tc.cancel {
					cancelPoll()
				} else {
					close(release)
				}
				<-pollDone
				if dec := <-preDone; dec {
					t.Fatal("silent-GPU pre-cut must not decline locally")
				}
				if got := e.falseCount(); got != 1 {
					t.Fatalf("expected exactly 1 false report, got %d", got)
				}
				if got := e.confirmed(); got != !tc.cancel {
					t.Fatalf("confirmed=%v, want %v", got, !tc.cancel)
				}
				e.st.mu.Lock()
				intercepted, hasAttempt := e.st.ncclIntercepted, e.st.ncclReportHasAttempt
				e.st.mu.Unlock()
				if intercepted {
					t.Fatal("silent-GPU pod must not latch ncclIntercepted")
				}
				if tc.cancel && hasAttempt {
					t.Fatal("canceled sender must clear ncclReportHasAttempt")
				}
			})
		}
	})

	t.Run("silent_gpu_failed_verify_idle_does_not_send_false", func(t *testing.T) {
		t.Parallel()
		e := setupSilentRay("silent-idle-fail-verify")
		e.st.ncclUnprotected = false
		e.st.ncclUnprotectedReported = false
		e.st.ncclClearPending = true
		var verifyCalls atomic.Int32
		e.mgr.filterCUDAPIDs = func(context.Context, []int) ([]int, error) {
			verifyCalls.Add(1)
			return nil, errors.New("transient nvml failure")
		}
		if dec := e.mgr.refreshNCCLProtectionBeforeCut(context.Background(), e.st, e.pod); dec {
			t.Fatal("silent-GPU pre-cut must not decline locally on failed re-check")
		}
		if got := verifyCalls.Load(); got != 1 {
			t.Fatalf("expected 1 silent-GPU verification call, got %d", got)
		}
		if got := e.falseCount(); got != 0 {
			t.Fatalf("failed silent-GPU re-check originated %d false reports, want 0", got)
		}
		if e.confirmed() {
			t.Fatal("failed silent-GPU re-check must not mark clear confirmed")
		}
		e.st.mu.Lock()
		pending := e.st.ncclClearPending
		e.st.mu.Unlock()
		if !pending {
			t.Fatal("expected ncclClearPending to remain true")
		}
	})

	t.Run("silent_gpu_pre_cut_hung_rpc_bounded_at_5s", func(t *testing.T) {
		t.Parallel()
		for _, wasUnprotected := range []bool{true, false} {
			label := "was_unprotected"
			if !wasUnprotected {
				label = "pending_unreported"
			}
			t.Run(label, func(t *testing.T) {
				t.Parallel()
				e := setupSilentRay("silent-hung-" + label)
				if !wasUnprotected {
					e.st.ncclUnprotected = false
					e.st.ncclUnprotectedReported = false
					e.st.ncclClearPending = true
				}
				e.mgr.reportFn = func(rCtx context.Context, r gang.ReportRequest) (gang.RPCResponse, int, error) {
					e.mu.Lock()
					e.reports = append(e.reports, r)
					e.mu.Unlock()
					<-rCtx.Done()
					return gang.RPCResponse{}, 0, rCtx.Err()
				}
				cctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
				defer cancel()
				s := time.Now()
				dec := e.mgr.refreshNCCLProtectionBeforeCut(cctx, e.st, e.pod)
				d := time.Since(s)
				e.st.mu.Lock()
				hasAttempt := e.st.ncclReportHasAttempt
				e.st.mu.Unlock()
				if dec || d < 4*time.Second || d > 6500*time.Millisecond || hasAttempt || e.falseCount() != 1 {
					t.Fatalf("declined=%v elapsed=%v hasAttempt=%v falses=%d", dec, d, hasAttempt, e.falseCount())
				}
			})
		}
	})

	t.Run("stale_unprotected_retry_does_not_send_false", func(t *testing.T) {
		t.Parallel()
		e := newNCCLProtectionTestEnv("stale-true", gang.PhaseRunning, 1)
		e.st.ncclUnprotected = false
		e.st.ncclUnprotectedReported = false
		e.st.ncclClearPending = true
		e.st.ncclObsSeq = 2
		if ok := e.mgr.reportNCCLUnprotectedState(context.Background(), e.st, e.pod, e.st.ident, 1, true, false, 1, "stale", ncclReportRunIfIdle); ok {
			t.Fatal("expected stale unprotected=true retry to return false")
		}
		if got := e.falseCount(); got != 0 {
			t.Fatalf("stale unprotected=true retry sent %d false reports, want 0", got)
		}
	})

	t.Run("canceled_sender_lets_live_waiter_retry_once", func(t *testing.T) {
		t.Parallel()
		e := setupExitedFatal(t, "cancel-waiter")
		started := make(chan struct{})
		e.mgr.reportFn = func(rCtx context.Context, r gang.ReportRequest) (gang.RPCResponse, int, error) {
			e.mu.Lock()
			idx := len(e.reports)
			e.reports = append(e.reports, r)
			e.mu.Unlock()
			if idx == 1 {
				close(started)
				<-rCtx.Done()
				return gang.RPCResponse{}, 0, rCtx.Err()
			}
			return gang.RPCResponse{OK: true}, http.StatusOK, nil
		}
		pollCtx, cancelPoll := context.WithCancel(context.Background())
		pollDone := make(chan struct{})
		go func() {
			defer close(pollDone)
			e.mgr.checkPodNCCLInterception(pollCtx, e.st, t0.Add(10*time.Second))
		}()
		<-started
		e.st.mu.Lock()
		seq := e.st.ncclObsSeq
		e.st.mu.Unlock()
		waitDone := make(chan bool, 1)
		go func() {
			waitDone <- e.mgr.reportNCCLUnprotectedState(context.Background(), e.st, e.pod, e.st.ident, 1, false, false, seq, "", ncclReportWaitSync)
		}()
		time.Sleep(20 * time.Millisecond)
		cancelPoll()
		<-pollDone
		if ok := <-waitDone; !ok || !e.confirmed() || e.falseCount() != 2 {
			t.Fatalf("expected live waiter retry to succeed: ok=%v confirmed=%v falses=%d", ok, e.confirmed(), e.falseCount())
		}
	})

	t.Run("hung_clear_rpc_bounded_at_5s_and_clears_attempt", func(t *testing.T) {
		t.Parallel()
		e := setupExitedFatal(t, "hung-clear")
		e.mgr.reportFn = func(rCtx context.Context, _ gang.ReportRequest) (gang.RPCResponse, int, error) {
			<-rCtx.Done()
			return gang.RPCResponse{}, 0, rCtx.Err()
		}
		s := time.Now()
		dec := e.mgr.refreshNCCLProtectionBeforeCut(context.Background(), e.st, e.pod)
		d := time.Since(s)
		e.st.mu.Lock()
		hasAttempt := e.st.ncclReportHasAttempt
		e.st.mu.Unlock()
		if dec || d < 4*time.Second || d > 6500*time.Millisecond || hasAttempt {
			t.Fatalf("declined=%v elapsed=%v hasAttempt=%v", dec, d, hasAttempt)
		}
	})

	t.Run("pending_clear_hung_rpc_uses_single_5s_budget", func(t *testing.T) {
		t.Parallel()
		e := setupExitedFatal(t, "hung-pending")
		e.set(http.StatusServiceUnavailable, false)
		e.mgr.checkPodNCCLInterception(context.Background(), e.st, t0.Add(10*time.Second))
		e.mgr.reportFn = func(rCtx context.Context, _ gang.ReportRequest) (gang.RPCResponse, int, error) {
			<-rCtx.Done()
			return gang.RPCResponse{}, 0, rCtx.Err()
		}
		s := time.Now()
		dec := e.mgr.refreshNCCLProtectionBeforeCut(context.Background(), e.st, e.pod)
		if d := time.Since(s); dec || d < 4*time.Second || d > 6500*time.Millisecond {
			t.Fatalf("declined=%v elapsed=%v", dec, d)
		}
	})

	t.Run("first_clean_report_after_restart_is_retried", func(t *testing.T) {
		t.Parallel()
		e := newNCCLProtectionTestEnv("restart-retry", gang.PhaseRunning, 1)
		e.pids, e.reads[201] = []int{201}, clean
		e.set(http.StatusServiceUnavailable, false)
		timer := time.AfterFunc(time.Second, func() { e.set(http.StatusOK, false) })
		defer timer.Stop()
		if e.mgr.refreshNCCLProtectionBeforeCut(context.Background(), e.st, e.pod) || !e.confirmed() {
			t.Fatal("first clean report after restart must retry to clear a possible prior flag")
		}
	})

	t.Run("known_fatal_still_declines_on_partial_scan", func(t *testing.T) {
		t.Parallel()
		e := setupExitedFatal(t, "fatal-partial")
		e.set(http.StatusOK, true)
		e.mgr.pidIdentityFn = func(int) (uint64, bool, error) { return 7, true, nil }
		if !e.mgr.refreshNCCLProtectionBeforeCut(context.Background(), e.st, e.pod) {
			t.Fatal("known fatal rank must decline on partial scan")
		}
	})

	t.Run("skip_redundant_identical_fatal_resend_on_ok", func(t *testing.T) {
		t.Parallel()
		e := newNCCLProtectionTestEnv("dedup-resend", gang.PhaseRunning, 1)
		e.pids, e.reads[202] = []int{202}, fatal
		started := make(chan struct{})
		release := make(chan struct{})
		e.mgr.reportFn = func(_ context.Context, r gang.ReportRequest) (gang.RPCResponse, int, error) {
			e.mu.Lock()
			idx := len(e.reports)
			e.reports = append(e.reports, r)
			e.mu.Unlock()
			if idx == 0 {
				close(started)
				<-release
			}
			return gang.RPCResponse{OK: true}, http.StatusOK, nil
		}
		done := make(chan struct{})
		go func() {
			defer close(done)
			e.mgr.checkPodNCCLInterception(context.Background(), e.st, t0)
		}()
		<-started
		// Second identical fatal poll bumps ncclObsSeq while the first (true, true) RPC is in flight.
		e.mgr.checkPodNCCLInterception(context.Background(), e.st, t0.Add(10*time.Second))
		close(release)
		<-done
		e.mu.Lock()
		n := len(e.reports)
		e.mu.Unlock()
		if n != 1 || !e.confirmed() {
			t.Fatalf("expected single (true,true) report latched without resend, got n=%d confirmed=%v", n, e.confirmed())
		}

		// When detail changes (new fatal flag) while in flight, it must still resend.
		e2 := newNCCLProtectionTestEnv("detail-resend", gang.PhaseRunning, 1)
		e2.pids, e2.reads[202] = []int{202}, fatal
		started2 := make(chan struct{})
		release2 := make(chan struct{})
		e2.mgr.reportFn = func(_ context.Context, r gang.ReportRequest) (gang.RPCResponse, int, error) {
			e2.mu.Lock()
			idx := len(e2.reports)
			e2.reports = append(e2.reports, r)
			e2.mu.Unlock()
			if idx == 0 {
				close(started2)
				<-release2
			}
			return gang.RPCResponse{OK: true}, http.StatusOK, nil
		}
		done2 := make(chan struct{})
		go func() {
			defer close(done2)
			e2.mgr.checkPodNCCLInterception(context.Background(), e2.st, t0)
		}()
		<-started2
		e2.mu.Lock()
		e2.reads[202] = gate.Status{Entered: 2, Issued: 2, Flags: gang.GateFlagNCCLSeen | gang.GateFlagConcurrentLaunch}
		e2.mu.Unlock()
		e2.mgr.checkPodNCCLInterception(context.Background(), e2.st, t0.Add(10*time.Second))
		close(release2)
		<-done2
		e2.mu.Lock()
		n2 := len(e2.reports)
		e2.mu.Unlock()
		if n2 != 2 || !e2.confirmed() {
			t.Fatalf("expected resend when detail changed, got n=%d confirmed=%v", n2, e2.confirmed())
		}
	})

	t.Run("nccl_report_cancel_on_delete_and_close_with_capture_refs", func(t *testing.T) {
		t.Parallel()
		for _, viaClose := range []bool{false, true} {
			pod := makeAgentTestGangPod("cancel-pod")
			rCtx, rCancel := context.WithCancel(context.Background())
			defer rCancel()
			st := &gangPodState{
				pod:              pod,
				captureRefs:      1,
				ncclReportCancel: rCancel,
				notifyCh:         make(chan struct{}),
			}
			mgr := &gangManager{
				pods: map[string]*gangPodState{string(pod.UID): st},
			}
			if viaClose {
				mgr.close()
			} else {
				mgr.onPodDelete(pod)
			}
			if rCtx.Err() == nil {
				t.Fatalf("viaClose=%v: expected ncclReportCancel invoked while captureRefs > 0", viaClose)
			}
			st.mu.Lock()
			cleared := st.ncclReportCancel == nil
			st.mu.Unlock()
			if !cleared {
				t.Fatalf("viaClose=%v: expected ncclReportCancel cleared", viaClose)
			}
		}
	})
}

func makeFakeProcStat(pid int, comm, state string, numThreads int, startTime uint64) string {
	fields := make([]string, 20)
	for i := range fields {
		fields[i] = "0"
	}
	fields[0] = state
	fields[17] = strconv.Itoa(numThreads)
	fields[19] = strconv.FormatUint(startTime, 10)
	return strconv.Itoa(pid) + " (" + comm + ") " + strings.Join(fields, " ") + "\n"
}

func TestGangNCCLFatalPIDIdentityZombieAndProcRoot(t *testing.T) {
	ctx := context.Background()
	t0 := time.Date(2026, 12, 27, 0, 0, 0, 0, time.UTC)
	clean := gate.Status{Entered: 3, Issued: 3, Flags: gang.GateFlagNCCLSeen}
	fatal := gate.Status{Entered: 1, Issued: 1, Flags: gang.GateFlagNCCLSeen | gang.GateFlagMultiProvider}

	t.Run("no_inherited_start_ticks_100_eio_200_unmapped", func(t *testing.T) {
		x := newNCCLProtectionTestEnv("id-eio", gang.PhaseRunning, 1)
		x.pids, x.reads[201], x.reads[202] = []int{201, 202}, clean, fatal
		start, idErr := uint64(100), error(nil)
		x.mgr.pidIdentityFn = func(int) (uint64, bool, error) { return start, true, idErr }
		x.mgr.checkPodNCCLInterception(ctx, x.st, t0)

		start, idErr = 200, errors.New("EIO")
		x.reads[202] = gate.Status{Entered: 1, Issued: 1, Flags: gang.GateFlagNCCLSeen | gang.GateFlagConcurrentLaunch}
		x.mgr.checkPodNCCLInterception(ctx, x.st, t0.Add(10*time.Second))
		entry := x.st.ncclFatalPIDs[202]
		wantFlags := gang.GateFlagMultiProvider | gang.GateFlagConcurrentLaunch
		if entry.hasStart || entry.startTime != 0 || entry.flags != wantFlags {
			t.Fatalf("expected hasStart=false startTime=0 flags=0x%x after EIO, got %+v", wantFlags, entry)
		}

		idErr = nil
		delete(x.reads, 202)
		x.mgr.checkPodNCCLInterception(ctx, x.st, t0.Add(20*time.Second))
		if !x.st.ncclUnalignable || len(x.st.ncclFatalPIDs) != 1 {
			t.Fatalf("second fatal process lost after 100->EIO->200+unmapped: %+v", x.st.ncclFatalPIDs)
		}
	})

	t.Run("stale_scan_does_not_overwrite_unknown_or_differing_start", func(t *testing.T) {
		x := newNCCLProtectionTestEnv("id-stale", gang.PhaseRunning, 1)
		x.st.ncclObsSeq = 5
		x.st.ncclFatalPIDs = map[int]ncclFatalPIDEntry{
			202: {hasStart: false, startTime: 0, flags: gang.GateFlagMultiProvider},
			203: {hasStart: true, startTime: 100, flags: gang.GateFlagMultiProvider},
		}
		x.mgr.pidIdentityFn = func(p int) (uint64, bool, error) {
			if p == 202 {
				return 100, true, nil
			}
			return 200, true, nil
		}
		x.mgr.recordUnalignableNCCL(ctx, x.st, x.pod, x.st.ident, 1, 4,
			gang.GateFlagConcurrentLaunch,
			map[int]uint32{202: gang.GateFlagConcurrentLaunch, 203: gang.GateFlagConcurrentLaunch},
			nil, ncclReportRunIfIdle)
		if e202 := x.st.ncclFatalPIDs[202]; e202.hasStart || e202.startTime != 0 ||
			e202.flags != (gang.GateFlagMultiProvider|gang.GateFlagConcurrentLaunch) {
			t.Fatalf("stale scan overwrote unknown-start PID 202: %+v", e202)
		}
		if e203 := x.st.ncclFatalPIDs[203]; e203.hasStart || e203.startTime != 0 ||
			e203.flags != (gang.GateFlagMultiProvider|gang.GateFlagConcurrentLaunch) {
			t.Fatalf("stale scan with differing startTime did not clear hasStart on PID 203: %+v", e203)
		}

		// Fresh scan with newer start ticks updates known incarnation.
		x.st.ncclFatalPIDs[204] = ncclFatalPIDEntry{hasStart: true, startTime: 100, flags: gang.GateFlagMultiProvider}
		freshSeq := x.st.ncclObsSeq
		x.mgr.recordUnalignableNCCL(ctx, x.st, x.pod, x.st.ident, 1, freshSeq,
			gang.GateFlagConcurrentLaunch,
			map[int]uint32{204: gang.GateFlagConcurrentLaunch},
			nil, ncclReportRunIfIdle)
		if e204 := x.st.ncclFatalPIDs[204]; !e204.hasStart || e204.startTime != 200 {
			t.Fatalf("fresh scan did not advance PID 204 start ticks to 200: %+v", e204)
		}
	})

	t.Run("zombie_listed_vs_omitted_complete_vs_partial", func(t *testing.T) {
		z := newNCCLProtectionTestEnv("id-zombie", gang.PhaseRunning, 1)
		z.pids, z.reads[201], z.reads[202] = []int{201, 202}, clean, fatal
		z.mgr.pidZombieFn = func(p int) bool { return p == 202 }
		z.mgr.checkPodNCCLInterception(ctx, z.st, t0)

		delete(z.reads, 202) // still in seenPIDs
		z.mgr.checkPodNCCLInterception(ctx, z.st, t0.Add(10*time.Second))
		if !z.st.ncclUnalignable || len(z.st.ncclFatalPIDs) != 1 {
			t.Fatalf("listed zombie leader was retired: unalignable=%v fatal=%+v", z.st.ncclUnalignable, z.st.ncclFatalPIDs)
		}
		z.pids, z.incomplete = []int{201}, true
		z.mgr.checkPodNCCLInterception(ctx, z.st, t0.Add(20*time.Second))
		if !z.st.ncclUnalignable || len(z.st.ncclFatalPIDs) != 1 {
			t.Fatalf("incomplete scan retired an omitted zombie: unalignable=%v fatal=%+v", z.st.ncclUnalignable, z.st.ncclFatalPIDs)
		}
		z.incomplete = false
		z.mgr.checkPodNCCLInterception(ctx, z.st, t0.Add(30*time.Second))
		if z.st.ncclUnprotected || z.st.ncclUnalignable || len(z.st.ncclFatalPIDs) != 0 {
			t.Fatalf("omitted zombie on complete scan was not retired: unprot=%v unalignable=%v fatal=%+v",
				z.st.ncclUnprotected, z.st.ncclUnalignable, z.st.ncclFatalPIDs)
		}
	})

	t.Run("proc_stat_parsing_zombie_threads_and_empty_proc_root", func(t *testing.T) {
		writeStat := func(root string, pid int, content string) {
			t.Helper()
			dir := filepath.Join(root, strconv.Itoa(pid))
			if err := os.MkdirAll(dir, 0o755); err != nil {
				t.Fatal(err)
			}
			if err := os.WriteFile(filepath.Join(dir, "stat"), []byte(content), 0o644); err != nil {
				t.Fatal(err)
			}
		}

		emptyRoot := t.TempDir()
		mountedRoot := t.TempDir()
		if err := os.MkdirAll(filepath.Join(mountedRoot, "1"), 0o755); err != nil {
			t.Fatal(err)
		}
		writeStat(mountedRoot, 301, makeFakeProcStat(301, "py ) worker", "Z", 1, 555))
		writeStat(mountedRoot, 302, makeFakeProcStat(302, "dead", "X", 0, 556))
		writeStat(mountedRoot, 303, makeFakeProcStat(303, "z-leader", "Z", 2, 557))
		writeStat(mountedRoot, 304, makeFakeProcStat(304, "alive", "S", 1, 558))
		writeStat(mountedRoot, 305, "Z 0 0 0 0 0 0 0 0 0 0 0 0 0 0 0 0 1 0 559\n") // missing ')'
		writeStat(mountedRoot, 306, "306 (short) Z 1 2\n")
		writeStat(mountedRoot, 307, makeFakeProcStat(307, "zero-start", "Z", 1, 0))

		if st, err := parseProcStatStartTime(makeFakeProcStat(301, "py ) worker", "Z", 1, 555)); err != nil || st != 555 {
			t.Fatalf("parseProcStatStartTime = (%d, %v), want (555, nil)", st, err)
		}
		for _, bad := range []string{"Z no paren", "1 (x)", "1 (x) Z 1", makeFakeProcStat(1, "x", "S", 1, 0)} {
			if _, err := parseProcStatStartTime(bad); err == nil {
				t.Fatalf("expected error for malformed stat %q", bad)
			}
		}

		// Empty/unmounted proc root alone must return an error, never confirmed exit.
		if _, exists, err := readHostPIDIdentityFromRoots(301, []string{emptyRoot}); err == nil || exists {
			t.Fatalf("empty proc root: got exists=%v err=%v, want (false, non-nil)", exists, err)
		}
		// Empty primary root falls through to mounted secondary root (including its errors and live PIDs).
		if st, exists, err := readHostPIDIdentityFromRoots(301, []string{emptyRoot, mountedRoot}); err != nil || !exists || st != 555 {
			t.Fatalf("fallback to mounted root: got (%d, %v, %v), want (555, true, nil)", st, exists, err)
		}
		if _, exists, err := readHostPIDIdentityFromRoots(305, []string{emptyRoot, mountedRoot}); err == nil || !exists {
			t.Fatalf("malformed stat via fallback: got exists=%v err=%v, want (true, non-nil)", exists, err)
		}
		if _, exists, err := readHostPIDIdentityFromRoots(999, []string{mountedRoot}); err != nil || exists {
			t.Fatalf("missing PID in mounted root: got exists=%v err=%v, want (false, nil)", exists, err)
		}

		// Zombie check enforces Z/X, num_threads <= 1, valid ')', and root/1 fallback.
		for _, tc := range []struct {
			pid  int
			want bool
		}{
			{301, true},
			{302, true},
			{303, false}, // num_threads == 2
			{304, false}, // state S
			{305, false}, // missing ')'
			{306, false}, // truncated
			{307, false}, // invalid starttime
			{999, false}, // missing
		} {
			if got := isZombiePIDInRoots(tc.pid, []string{emptyRoot, mountedRoot}); got != tc.want {
				t.Fatalf("isZombiePIDInRoots(%d) = %v, want %v", tc.pid, got, tc.want)
			}
		}

		// defaultReadHostPIDIdentity ignores readHostPIDStartTimeFn shortcut and uses root/1 fallback.
		origProc := agentProcRootPath
		origReadST := readHostPIDStartTimeFn
		t.Cleanup(func() {
			agentProcRootPath = origProc
			readHostPIDStartTimeFn = origReadST
		})
		readHostPIDStartTimeFn = func(int) (uint64, bool) {
			t.Error("defaultReadHostPIDIdentity must not call readHostPIDStartTimeFn shortcut")
			return 99999, true
		}
		agentProcRootPath = emptyRoot
		if st, exists, err := defaultReadHostPIDIdentity(os.Getpid()); err != nil || !exists || st == 0 {
			t.Fatalf("defaultReadHostPIDIdentity(self) with empty primary root: got (%d, %v, %v)", st, exists, err)
		}
		agentProcRootPath = mountedRoot
		if st, exists, err := defaultReadHostPIDIdentity(301); err != nil || !exists || st != 555 {
			t.Fatalf("defaultReadHostPIDIdentity(301) = (%d, %v, %v), want (555, true, nil)", st, exists, err)
		}
		if _, exists, err := defaultReadHostPIDIdentity(os.Getpid()); err != nil || exists {
			if os.Getpid() < 301 || os.Getpid() > 307 {
				t.Fatalf("mounted root must not fall back to /proc for missing PID: got exists=%v err=%v", exists, err)
			}
		}
		mgr := &gangManager{}
		if !mgr.isZombiePID(301) || mgr.isZombiePID(303) {
			t.Fatalf("mgr.isZombiePID(301)=%v (303)=%v, want true/false", mgr.isZombiePID(301), mgr.isZombiePID(303))
		}
	})

	t.Run("start_seq_interleaving_keeps_newer_fatal", func(t *testing.T) {
		q := newNCCLProtectionTestEnv("id-seq", gang.PhaseRunning, 1)
		q.pids, q.reads[202] = []int{202}, fatal
		q.mgr.checkPodNCCLInterception(ctx, q.st, t0)
		interleave := true
		cur := clean
		q.mgr.readGateStatusFn = func(int) (gate.Status, bool, error) {
			got := cur
			if interleave {
				interleave, cur = false, fatal
				if !q.mgr.refreshNCCLProtectionBeforeCut(ctx, q.st, q.pod) {
					t.Error("pre-cut must decline while fatal")
				}
			}
			return got, true, nil
		}
		q.mgr.checkPodNCCLInterception(ctx, q.st, t0.Add(10*time.Second))
		q.st.mu.Lock()
		defer q.st.mu.Unlock()
		if !q.st.ncclUnprotected || !q.st.ncclUnalignable || len(q.st.ncclFatalPIDs) != 1 {
			t.Fatalf("stale clean poll cleared newer fatal observation: unprot=%v unalign=%v fatal=%+v",
				q.st.ncclUnprotected, q.st.ncclUnalignable, q.st.ncclFatalPIDs)
		}
	})
}
