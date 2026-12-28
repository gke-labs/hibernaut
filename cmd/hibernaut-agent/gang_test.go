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
	"fmt"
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
	batchv1 "k8s.io/api/batch/v1"
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/runtime"
	k8stypes "k8s.io/apimachinery/pkg/types"
	"k8s.io/client-go/dynamic/fake"
	k8sfake "k8s.io/client-go/kubernetes/fake"
	"k8s.io/utils/ptr"

	"github.com/ai-dynamo/snapshot/agent/pkg/nsmount"
	"github.com/ai-dynamo/snapshot/agent/pkg/types"
	"github.com/gke-labs/hibernaut/pkg/gang"
	"github.com/gke-labs/hibernaut/pkg/gang/dataplane"
	"github.com/gke-labs/hibernaut/pkg/gang/gate"
	"github.com/gke-labs/hibernaut/pkg/workload"
)

func TestOnlyGangDirectiveChanged(t *testing.T) {
	base := &corev1.Pod{
		ObjectMeta: metav1.ObjectMeta{
			Name:            "train-0",
			Namespace:       "default",
			UID:             "u0",
			ResourceVersion: "1",
			Generation:      1,
			Labels:          map[string]string{"app": "train"},
			Annotations: map[string]string{
				gang.AnnGangID:        "g1",
				gang.AnnGangGen:       "1",
				gang.AnnGangDirective: `{"v":1,"gang":"g1","gen":1,"rev":1}`,
			},
		},
		Status: corev1.PodStatus{Phase: corev1.PodRunning, PodIP: "10.0.0.1"},
	}
	dirOnly := base.DeepCopy()
	dirOnly.ResourceVersion = "2"
	dirOnly.Annotations[gang.AnnGangGen] = "2"
	dirOnly.Annotations[gang.AnnGangDirective] = `{"v":1,"gang":"g1","gen":2,"rev":2}`
	if !onlyGangDirectiveChanged(base, dirOnly) {
		t.Fatalf("expected directive-only update to be skipped by single-node reconcile")
	}
	otherAnn := dirOnly.DeepCopy()
	otherAnn.Annotations["other"] = "x"
	if onlyGangDirectiveChanged(base, otherAnn) {
		t.Fatalf("expected unrelated annotation change to trigger single-node reconcile")
	}
	ipChanged := dirOnly.DeepCopy()
	ipChanged.Status.PodIP = "10.0.0.2"
	if onlyGangDirectiveChanged(base, ipChanged) {
		t.Fatalf("expected PodIP change to trigger single-node reconcile")
	}
}

func TestClassifyCaptureIntentGangEscalation(t *testing.T) {
	dir, _ := json.Marshal(gang.Directive{
		V:       gang.DirectiveVersion,
		Gang:    "g1",
		Gen:     2,
		Rev:     5,
		Phase:   gang.PhaseEscalating,
		Capture: true,
	})
	pod := &corev1.Pod{
		ObjectMeta: metav1.ObjectMeta{
			Name:      "train-1",
			Namespace: "default",
			UID:       "u1",
			OwnerReferences: []metav1.OwnerReference{
				{APIVersion: "batch/v1", Kind: "Job", Name: "train", UID: "g1", Controller: ptr.To(true), BlockOwnerDeletion: ptr.To(true)},
			},
			Labels: map[string]string{
				"batch.kubernetes.io/job-name":             "train",
				"batch.kubernetes.io/job-completion-index": "1",
			},
			Annotations: map[string]string{
				"hibernaut.gke.io/injected": "true",
				gang.AnnGangID:              "g1",
				gang.AnnGangIndex:           "1",
				gang.AnnGangSize:            "2",
				gang.AnnGangVIP:             "198.18.0.2",
				gang.AnnGangDirective:       string(dir),
			},
		},
		Spec: corev1.PodSpec{
			Containers: []corev1.Container{{Name: "trainer", Image: "example.invalid/img:latest"}},
		},
	}
	agent := &HibernautAgent{
		gangMgr: &gangManager{pods: make(map[string]*gangPodState)},
	}
	intent := agent.classifyCaptureIntent(context.Background(), pod, "prestop")
	if !intent.shouldCapture || intent.postPhase != "Suspended" || intent.reasonLabel != "GangEscalation" || !intent.isKueueSuspend {
		t.Fatalf("unexpected escalation capture intent: %+v", intent)
	}

	// Disabled gangMgr falls back (does not return GangEscalation).
	agentOff := &HibernautAgent{clientset: k8sfake.NewSimpleClientset()}
	intentOff := agentOff.classifyCaptureIntent(context.Background(), pod, "prestop")
	if intentOff.reasonLabel == "GangEscalation" {
		t.Fatalf("expected GangEscalation inactive when gangMgr is nil")
	}
}

func TestValidateGangManifestForRestore(t *testing.T) {
	gm := &types.GangManifest{ID: "g1", WKey: "default/train", Gen: 3, VIPCIDR: gang.DefaultVIPCIDR, GateSHA256: "abc"}
	// Cross-cluster restore succeeds when WKey, Gen, and VIPCIDR match even with a new cluster-local job UID.
	if err := validateGangManifestForRestore(gm, "default/train", "g-other-cluster", 3, gang.DefaultVIPCIDR, "198.18.0.1", true, false, "abc"); err != nil {
		t.Fatalf("unexpected cross-cluster restore error: %v", err)
	}
	if err := validateGangManifestForRestore(gm, "default/other", "g1", 3, gang.DefaultVIPCIDR, "198.18.0.1", true, false, "abc"); err == nil {
		t.Fatalf("expected error on wkey mismatch")
	}
	if err := validateGangManifestForRestore(gm, "default/train", "g1", 3, "198.19.0.0/24", "198.18.0.1", true, false, "abc"); err == nil {
		t.Fatalf("expected error on vipCIDR mismatch")
	}
	// Fallback to ID when WKey is empty.
	gmNoKey := &types.GangManifest{ID: "g1", Gen: 3, VIPCIDR: gang.DefaultVIPCIDR, GateSHA256: "abc"}
	if err := validateGangManifestForRestore(gmNoKey, "", "g1", 3, gang.DefaultVIPCIDR, "198.18.0.1", true, false, "abc"); err != nil {
		t.Fatalf("unexpected fallback error: %v", err)
	}
	if err := validateGangManifestForRestore(gmNoKey, "default/train", "g2", 3, gang.DefaultVIPCIDR, "198.18.0.1", true, false, "abc"); err == nil {
		t.Fatalf("expected error on id mismatch when manifest wkey empty")
	}
	if err := validateGangManifestForRestore(gm, "default/train", "g1", 2, gang.DefaultVIPCIDR, "198.18.0.1", true, false, "abc"); err == nil {
		t.Fatalf("expected error on gen mismatch")
	}
	if err := validateGangManifestForRestore(gm, "default/train", "g1", 3, gang.DefaultVIPCIDR, "198.18.0.1", true, false, "def"); err == nil {
		t.Fatalf("expected error on gate sha256 mismatch")
	}
	if err := validateGangManifestForRestore(gm, "default/train", "g1", 3, gang.DefaultVIPCIDR, "198.18.0.1", false, false, "def"); err != nil {
		t.Fatalf("CPU pod should ignore gate sha256: %v", err)
	}
}

func TestGangContainerIDStrippingPrimarySelectionAndPodState(t *testing.T) {
	hexMain := strings.Repeat("a", 64)
	hexSide := strings.Repeat("b", 64)
	hexInit := strings.Repeat("c", 64)
	pod := &corev1.Pod{
		ObjectMeta: metav1.ObjectMeta{
			Name:      "train-0",
			Namespace: "default",
			UID:       "u0",
			Annotations: map[string]string{
				gang.AnnGangID:        "g1",
				gang.AnnGangIndex:     "0",
				gang.AnnGangSize:      "2",
				gang.AnnGangVIP:       "198.18.0.1",
				gang.AnnGangDirective: `{"v":1,"gang":"g1","wkey":"default/train","gen":2,"rev":4,"phase":"HoldM1","gate":"hold","cidr":"198.18.0.0/24"}`,
			},
		},
		Spec: corev1.PodSpec{
			Containers: []corev1.Container{
				{Name: "trainer"},
				{Name: "aaa-sidecar"},
			},
		},
		Status: corev1.PodStatus{
			ContainerStatuses: []corev1.ContainerStatus{
				{Name: "aaa-sidecar", ContainerID: "containerd://" + hexSide, State: corev1.ContainerState{Running: &corev1.ContainerStateRunning{}}},
				{Name: "trainer", ContainerID: "containerd://" + hexMain, State: corev1.ContainerState{Running: &corev1.ContainerStateRunning{}}},
			},
			InitContainerStatuses: []corev1.ContainerStatus{
				{Name: gang.InitContainerName, ContainerID: "containerd://" + hexInit, State: corev1.ContainerState{Running: &corev1.ContainerStateRunning{}}},
			},
		},
	}
	if got := activePodContainerID(pod); got != hexMain {
		t.Fatalf("activePodContainerID = %q, want stripped primary %q", got, hexMain)
	}
	// Falls back to stripped init container ID while regular containers are not yet running.
	initOnly := pod.DeepCopy()
	initOnly.Status.ContainerStatuses = nil
	if got := activePodContainerID(initOnly); got != hexInit {
		t.Fatalf("activePodContainerID(initOnly) = %q, want %q", got, hexInit)
	}

	// containerHostPIDs resolves spec.containers[0].name (not slice index 0) with scheme stripped.
	fakeRT := &stubGangRuntime{pids: map[string]int{hexMain: 4242, hexSide: 9999}}
	mgr := &gangManager{agent: &HibernautAgent{rt: fakeRT, log: logr.Discard()}, statusReader: gate.NewStatusReaderForTest(t.TempDir(), gang.GateLibName)}
	pids := mgr.containerHostPIDs(context.Background(), pod)
	if len(pids) != 1 || pids[0] != 4242 {
		t.Fatalf("containerHostPIDs = %v, want [4242]", pids)
	}

	// newGangPodState populates directive immediately with directiveApplied=false.
	ident, ok := parsePodGangIdentity(pod)
	if !ok {
		t.Fatal("parsePodGangIdentity failed")
	}
	st, err := newGangPodState(pod, ident)
	if err != nil || st.directive == nil || st.directive.Gate != gang.GateHold || st.directive.Gen != 2 || st.directiveApplied {
		t.Fatalf("unexpected initial gangPodState: dir=%+v applied=%v err=%v", st.directive, st.directiveApplied, err)
	}

	// ensurePodDataplaneAndCmd returns early when !forceHold && restoreActive.
	st.restoreActive = true
	if err := mgr.ensurePodDataplaneAndCmd(context.Background(), st, pod, false); err != nil {
		t.Fatalf("expected early nil when restoreActive, got %v", err)
	}
	st.restoreActive = false

	// applyDirective clears readyReported when Forming arrives with a higher gen.
	st.readyReported = true
	mgr.applyDirective(context.Background(), st, &gang.Directive{V: 1, Gang: "g1", Gen: 3, Rev: 1, Phase: gang.PhaseForming, Gate: gang.GateOpen})
	if st.readyReported {
		t.Fatalf("expected readyReported cleared on higher-gen Forming directive")
	}

	// applyDirective clears isRestorePod on Forming when no restore is active so cold-started Pods report Ready.
	st.isRestorePod = true
	st.restoreActive = false
	mgr.applyDirective(context.Background(), st, &gang.Directive{V: 1, Gang: "g1", Gen: 3, Rev: 2, Phase: gang.PhaseForming, Gate: gang.GateOpen})
	if st.isRestorePod {
		t.Fatalf("expected isRestorePod cleared on Forming directive when restoreActive is false")
	}

	// waitGateUnparked rejects incomplete scans (even when requireRanks=false), rejects an empty
	// complete rank slice when requireRanks=true, and allows it for pre-NCCL cuts (requireRanks=false).
	if err := mgr.waitGateUnparked(context.Background(), st, 25*time.Millisecond, false); err == nil {
		t.Fatalf("expected waitGateUnparked timeout when gate scan is incomplete and requireRanks=false")
	}
	mgr.containerHostPIDsFn = func(context.Context, *corev1.Pod) []int { return nil }
	if err := mgr.waitGateUnparked(context.Background(), st, 25*time.Millisecond, true); err == nil {
		t.Fatalf("expected waitGateUnparked timeout when no gate ranks are readable and requireRanks=true")
	}
	if err := mgr.waitGateUnparked(context.Background(), st, 25*time.Millisecond, false); err != nil {
		t.Fatalf("expected waitGateUnparked nil when requireRanks=false, got %v", err)
	}

	// selectGangKubeletPodsDir prefers altHostKubeletPodsDir over read-only hostKubeletPodsDir.
	origHost, origAlt := hostKubeletPodsDir, altHostKubeletPodsDir
	t.Cleanup(func() {
		hostKubeletPodsDir = origHost
		altHostKubeletPodsDir = origAlt
	})
	dHost := t.TempDir()
	dAlt := t.TempDir()
	hostKubeletPodsDir = dHost
	altHostKubeletPodsDir = dAlt
	if got := selectGangKubeletPodsDir(); got != dAlt {
		t.Fatalf("selectGangKubeletPodsDir = %q, want alt %q", got, dAlt)
	}
	altHostKubeletPodsDir = filepath.Join(dHost, "missing")
	if got := selectGangKubeletPodsDir(); got != dHost {
		t.Fatalf("selectGangKubeletPodsDir fallback = %q, want %q", got, dHost)
	}
}

func TestGangTrustedGateFileFinishCommittedAndOpenRetry(t *testing.T) {
	dir := t.TempDir()
	good := filepath.Join(dir, gang.GateLibName)
	bad := filepath.Join(dir, "evil.so")
	_ = os.WriteFile(good, []byte("trusted-gate-bytes"), 0o644)
	_ = os.WriteFile(bad, []byte("evil-gate-bytes"), 0o644)
	goodHash, err := gate.HashBoundedGateFile(good)
	if err != nil {
		t.Fatal(err)
	}
	mgr := &gangManager{trustedGateHashes: make(map[string]struct{})}
	mgr.recordTrustedGateHash(goodHash)
	if err := mgr.verifyTrustedGateFile(1, 2, 0, 0o664, good); err == nil {
		t.Fatalf("expected group-writable rejection")
	}
	if err := mgr.verifyTrustedGateFile(1, 2, 0, 0o644, bad); err == nil {
		t.Fatalf("expected mismatched sha256 rejection for uid 0")
	}
	if err := mgr.verifyTrustedGateFile(1, 2, 65532, 0o644, bad); err == nil {
		t.Fatalf("expected mismatched sha256 rejection for uid 65532")
	}
	if err := mgr.verifyTrustedGateFile(1, 2, 0, 0o644, good); err != nil {
		t.Fatalf("expected trusted gate accepted for uid 0, got %v", err)
	}
	if err := mgr.verifyTrustedGateFile(1, 2, 65532, 0o644, good); err != nil {
		t.Fatalf("expected trusted gate accepted for non-root init uid 65532, got %v", err)
	}

	tokFile := filepath.Join(dir, "token")
	_ = os.WriteFile(tokFile, []byte("tok"), 0o600)
	var commitCalls atomic.Int32
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		n := commitCalls.Add(1)
		if n < 6 {
			http.Error(w, "retry", http.StatusServiceUnavailable)
			return
		}
		_ = json.NewEncoder(w).Encode(gang.RPCResponse{OK: true})
	}))
	defer srv.Close()
	agent := &HibernautAgent{
		controllerServiceURL:       srv.URL,
		saTokenPath:                tokFile,
		customControllerHTTPClient: srv.Client(),
		log:                        logr.Discard(),
	}
	mgr.agent = agent
	origCommitDelay := gangCommitRetryBaseDelay
	gangCommitRetryBaseDelay = 5 * time.Millisecond
	t.Cleanup(func() { gangCommitRetryBaseDelay = origCommitDelay })
	pod := &corev1.Pod{ObjectMeta: metav1.ObjectMeta{Name: "train-0", Namespace: "default", UID: "u0"}}
	sess := &gangCutSession{
		mgr:    mgr,
		st:     &gangPodState{pod: pod, ident: gangPodIdentity{id: "g1", index: 0, size: 2, gen: 2}},
		pod:    pod,
		cutGen: 2,
	}
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()
	committed, terminal := sess.FinishCommitted(ctx, "snap-1")
	if commitCalls.Load() < 6 || !sess.finished || !committed || !terminal {
		t.Fatalf("expected FinishCommitted to retry across transient errors until 200, calls=%d finished=%v committed=%v terminal=%v", commitCalls.Load(), sess.finished, committed, terminal)
	}

	// reportMemberOpenWithRetry warns and returns nil on exhausted transient error instead of killing container.
	failSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		http.Error(w, "unavailable", http.StatusServiceUnavailable)
	}))
	defer failSrv.Close()
	agent.controllerServiceURL = failSrv.URL
	origOpenBudget, origOpenDelay := gangOpenReportRetryBudget, gangOpenReportBaseDelay
	gangOpenReportRetryBudget = 30 * time.Millisecond
	gangOpenReportBaseDelay = 5 * time.Millisecond
	t.Cleanup(func() {
		gangOpenReportRetryBudget = origOpenBudget
		gangOpenReportBaseDelay = origOpenDelay
	})
	rs := &gangRestoreSession{mgr: mgr, st: sess.st, pod: pod}
	if err := rs.reportMemberOpenWithRetry(context.Background(), sess.st.ident, &gang.Directive{Gen: 2, Rev: 9}); err != nil {
		t.Fatalf("expected nil on transient open-report exhaustion, got %v", err)
	}
	conflictSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.WriteHeader(http.StatusConflict)
		_ = json.NewEncoder(w).Encode(gang.RPCResponse{OK: false, Error: "stale"})
	}))
	defer conflictSrv.Close()
	agent.controllerServiceURL = conflictSrv.URL
	if err := rs.reportMemberOpenWithRetry(context.Background(), sess.st.ident, &gang.Directive{Gen: 2, Rev: 9}); err == nil {
		t.Fatalf("expected error on 409 stale gen during open-report")
	}
}

func TestGangCaptureDoesNotDisownOrWriteStatusWhenCutFails(t *testing.T) {
	dir, _ := json.Marshal(gang.Directive{V: 1, Gang: "g1", Gen: 2, Rev: 5, Phase: gang.PhaseEscalating, Capture: true})
	hexCID := strings.Repeat("d", 64)
	pod := &corev1.Pod{
		ObjectMeta: metav1.ObjectMeta{
			Name:      "train-0",
			Namespace: "default",
			UID:       "u-nodisown",
			OwnerReferences: []metav1.OwnerReference{
				{APIVersion: "batch/v1", Kind: "Job", Name: "train", UID: "g1", Controller: ptr.To(true), BlockOwnerDeletion: ptr.To(true)},
			},
			Labels: map[string]string{
				"batch.kubernetes.io/job-name":             "train",
				"batch.kubernetes.io/job-completion-index": "0",
			},
			Annotations: map[string]string{
				"hibernaut.gke.io/injected": "true",
				gang.AnnGangID:              "g1",
				gang.AnnGangIndex:           "0",
				gang.AnnGangSize:            "2",
				gang.AnnGangVIP:             "198.18.0.1",
				gang.AnnGangDirective:       string(dir),
			},
		},
		Spec: corev1.PodSpec{
			NodeName:   "node-0",
			Containers: []corev1.Container{{Name: "trainer", Image: "example.invalid/img:latest"}},
		},
		Status: corev1.PodStatus{
			Phase: corev1.PodRunning,
			PodIP: "10.116.0.5",
			ContainerStatuses: []corev1.ContainerStatus{
				{Name: "trainer", ContainerID: "containerd://" + hexCID, State: corev1.ContainerState{Running: &corev1.ContainerStateRunning{}}},
			},
		},
	}
	migName := workload.ReplicaMigrationName(workload.KindJob, "train", "", 0, 0)
	sm := &unstructured.Unstructured{Object: map[string]any{
		"apiVersion": "hibernaut.gke.io/v1alpha1",
		"kind":       "Hibernaut",
		"metadata":   map[string]any{"name": migName, "namespace": "default"},
		"status":     map[string]any{"phase": "Running"},
	}}
	kube := k8sfake.NewSimpleClientset(pod)
	dyn := fake.NewSimpleDynamicClient(runtime.NewScheme(), sm)
	agent := &HibernautAgent{
		clientset:      kube,
		dynClient:      dyn,
		nodeName:       "node-0",
		activeCaptures: make(map[string]chan struct{}),
		capturedPods:   make(map[string]bool),
		log:            logr.Discard(),
	}
	agent.gangMgr = &gangManager{agent: agent, podsRootFD: -1, pods: make(map[string]*gangPodState)}
	agent.capturePodOnce(context.Background(), pod, "prestop")

	gotPod, err := kube.CoreV1().Pods("default").Get(context.Background(), "train-0", metav1.GetOptions{})
	if err != nil {
		t.Fatal(err)
	}
	if len(gotPod.OwnerReferences) != 1 || gotPod.Annotations[workload.AnnotationDisownedOnPreemption] == "true" {
		t.Fatalf("pod was unexpectedly disowned after failed gang cut: owners=%v anns=%v", gotPod.OwnerReferences, gotPod.Annotations)
	}
	gotSM, err := dyn.Resource(hibernautGVR).Namespace("default").Get(context.Background(), migName, metav1.GetOptions{})
	if err != nil {
		t.Fatal(err)
	}
	if phase, _, _ := unstructured.NestedString(gotSM.Object, "status", "phase"); phase != "Running" {
		t.Fatalf("hibernaut status mutated to %q after failed gang cut", phase)
	}
	if agent.capturedPods["u-nodisown"] {
		t.Fatalf("capturedPods latched true after aborted gang cut")
	}
}

func TestGangActiveRankFilterAlignedFlagsAndPlugFailureReportsFailed(t *testing.T) {
	// Wrapper processes (torchrun, shells, pre-NCCL workers) are ignored; active or unmapped ranks are checked.
	if isActiveGateRank(gate.Status{}) {
		t.Fatalf("expected zero gate status ignored as inactive wrapper process")
	}
	if !isActiveGateRank(gate.Status{Flags: gang.GateFlagNCCLSeen}) {
		t.Fatalf("expected NCCLSeen rank treated as active")
	}
	if !isActiveGateRank(gate.Status{Flags: gang.GateFlagCmdUnmapped}) {
		t.Fatalf("expected CmdUnmapped rank treated as active")
	}
	if !isActiveGateRank(gate.Status{Entered: 1}) {
		t.Fatalf("expected rank with Entered > 0 treated as active")
	}

	// aggregateAlignedGateStatuses strips stale sync-failure bits until a rank parks at target, while keeping concurrent/unmapped.
	stale := []gate.Status{
		{Entered: 4, Issued: 4, Waiting: 0, Flags: gang.GateFlagNCCLSeen | gang.GateFlagSyncTimeout | gang.GateFlagSyncUnavailable},
	}
	if c := aggregateAlignedGateStatuses(stale, 10); c.Flags&(gang.GateFlagSyncTimeout|gang.GateFlagSyncUnavailable) != 0 {
		t.Fatalf("expected stale sync flags ignored before target, got flags=%#x", c.Flags)
	}
	atTarget := []gate.Status{
		{Entered: 10, Issued: 10, Waiting: 1, Flags: gang.GateFlagNCCLSeen | gang.GateFlagSyncTimeout},
	}
	if c := aggregateAlignedGateStatuses(atTarget, 10); c.Flags&gang.GateFlagSyncTimeout == 0 {
		t.Fatalf("expected sync timeout preserved once parked at target, got flags=%#x", c.Flags)
	}
	concurrent := []gate.Status{
		{Entered: 4, Issued: 3, Waiting: 0, Flags: gang.GateFlagNCCLSeen | gang.GateFlagConcurrentLaunch},
	}
	if c := aggregateAlignedGateStatuses(concurrent, 10); c.Flags&gang.GateFlagConcurrentLaunch == 0 {
		t.Fatalf("expected concurrent launch preserved before target, got flags=%#x", c.Flags)
	}

	// plugAndBuildManifest sets cutGen before failing so FinishFailed emits MemberFailed.
	dir := t.TempDir()
	tokFile := filepath.Join(dir, "token")
	_ = os.WriteFile(tokFile, []byte("tok"), 0o600)
	var reported atomic.Value
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		var req gang.ReportRequest
		if err := json.NewDecoder(r.Body).Decode(&req); err == nil {
			reported.Store(req)
		}
		_ = json.NewEncoder(w).Encode(gang.RPCResponse{OK: true})
	}))
	defer srv.Close()
	agent := &HibernautAgent{
		controllerServiceURL:       srv.URL,
		saTokenPath:                tokFile,
		customControllerHTTPClient: srv.Client(),
		log:                        logr.Discard(),
	}
	mgr := &gangManager{agent: agent, podsRootFD: -1, pods: make(map[string]*gangPodState)}
	pod := &corev1.Pod{ObjectMeta: metav1.ObjectMeta{Name: "train-0", Namespace: "default", UID: "u-plug"}}
	st := &gangPodState{
		pod:    pod,
		ident:  gangPodIdentity{id: "g1", index: 0, size: 2, gen: 4},
		vip:    netip.MustParseAddr("198.18.0.1"),
		cidr:   netip.MustParsePrefix("198.18.0.0/24"),
		hasGPU: true,
	}
	sess := &gangCutSession{mgr: mgr, st: st, pod: pod, done: make(chan struct{})}
	cutDir := &gang.Directive{V: 1, Gang: "g1", Gen: 4, Rev: 2, Phase: gang.PhaseCutting, Capture: true}
	if err := sess.plugAndBuildManifest(context.Background(), cutDir); err == nil {
		t.Fatalf("expected plugAndBuildManifest failure with nil netns")
	}
	if sess.cutGen != 4 {
		t.Fatalf("expected cutGen=4 set before plugAndBuildManifest failure, got %d", sess.cutGen)
	}
	sess.FinishFailed(context.Background(), "plug failed")
	gotReq, ok := reported.Load().(gang.ReportRequest)
	if !ok || gotReq.State != gang.MemberFailed || gotReq.Gang.Gen != 4 {
		t.Fatalf("expected MemberFailed for gen 4, got %+v (ok=%v)", gotReq, ok)
	}
}

type stubGangRuntime struct {
	*fakeTestRuntime
	pids map[string]int
}

func (s *stubGangRuntime) ResolveContainer(_ context.Context, cid string) (int, *specs.Spec, error) {
	if pid, ok := s.pids[cid]; ok {
		return pid, nil, nil
	}
	return 0, nil, fmt.Errorf("unknown container %q", cid)
}

func TestGangBeforeRestoreResolvesArtifactAndReportsPreRestoreFailure(t *testing.T) {
	base := t.TempDir()
	snapID := "b74c-snap-train-1-100"
	ctr := "trainer"
	artifactDir, err := nsmount.ResolveArtifactPath(base, snapID, ctr)
	if err != nil {
		t.Fatalf("ResolveArtifactPath: %v", err)
	}
	if err := os.MkdirAll(artifactDir, 0o755); err != nil {
		t.Fatal(err)
	}
	manifest := &types.CheckpointManifest{
		Artifact: types.ArtifactManifest{ContentUID: snapID, ContainerName: ctr},
		Gang: &types.GangManifest{
			ID:      "g1",
			WKey:    "default/train",
			Gen:     2,
			VIPCIDR: "198.18.0.0/24",
			OwnVIP:  "198.18.0.2",
		},
	}
	if err := types.WriteManifest(artifactDir, manifest); err != nil {
		t.Fatalf("WriteManifest: %v", err)
	}
	agent := &HibernautAgent{
		cfg: &types.AgentConfig{Storage: types.StorageSpec{BasePath: base}},
		log: logr.Discard(),
	}
	// Non-gang pod reading a resolved gang snapshot must be rejected (proves nsmount.ResolveArtifact was hit).
	plainPod := &corev1.Pod{ObjectMeta: metav1.ObjectMeta{Name: "plain-0", Namespace: "default", UID: "u-plain"}}
	if _, err := agent.gangBeforeRestore(context.Background(), plainPod, snapID, ctr); err == nil || !strings.Contains(err.Error(), "non-gang pod") {
		t.Fatalf("expected non-gang pod rejection from resolved artifact dir, got err=%v", err)
	}
	// Gang pod reaches gangMgr-disabled guard only after successfully reading manifest.yaml from artifacts/<uid>/containers/<ctr>.
	gangPod := &corev1.Pod{
		ObjectMeta: metav1.ObjectMeta{
			Name:      "train-1",
			Namespace: "default",
			UID:       "u-g1",
			Annotations: map[string]string{
				"batch.kubernetes.io/job-completion-index": "1",
				gang.AnnGangID:        "g1",
				gang.AnnGangIndex:     "1",
				gang.AnnGangSize:      "2",
				gang.AnnGangGen:       "2",
				gang.AnnGangVIP:       "198.18.0.2",
				gang.AnnGangDirective: `{"v":1,"gang":"g1","gen":2,"rev":3,"phase":"HoldM1"}`,
			},
			OwnerReferences: []metav1.OwnerReference{
				{APIVersion: "batch/v1", Kind: "Job", Name: "train", UID: "g1", Controller: ptr.To(true), BlockOwnerDeletion: ptr.To(true)},
			},
			Labels: map[string]string{
				"batch.kubernetes.io/job-name":             "train",
				"batch.kubernetes.io/job-completion-index": "1",
			},
		},
	}
	if _, err := agent.gangBeforeRestore(context.Background(), gangPod, snapID, ctr); err == nil || !strings.Contains(err.Error(), "disabled on this node") {
		t.Fatalf("expected manifest read success followed by disabled gang manager error, got err=%v", err)
	}
	// Legacy flat layout <base>/<uid>/<ctr>/manifest.yaml is not accepted.
	flatID := "flat-snap-train-1-101"
	flatDir := filepath.Join(base, flatID, ctr)
	if err := os.MkdirAll(flatDir, 0o755); err != nil {
		t.Fatal(err)
	}
	flatManifest := *manifest
	flatManifest.Artifact.ContentUID = flatID
	if err := types.WriteManifest(flatDir, &flatManifest); err != nil {
		t.Fatal(err)
	}
	if _, err := agent.gangBeforeRestore(context.Background(), gangPod, flatID, ctr); err == nil || !strings.Contains(err.Error(), "resolve gang snapshot artifact") {
		t.Fatalf("expected legacy flat layout rejected, got err=%v", err)
	}

	// isGangRestoreAttemptTerminal tracks restoreAttempts vs HIBERNAUT_MAX_RESTORE_ATTEMPTS_PER_SNAPSHOT.
	t.Setenv("HIBERNAUT_MAX_RESTORE_ATTEMPTS_PER_SNAPSHOT", "2")
	migName := workload.ReplicaMigrationName(workload.KindJob, "train", "", 0, 1)
	sm := &unstructured.Unstructured{
		Object: map[string]interface{}{
			"apiVersion": "hibernaut.gke.io/v1alpha1",
			"kind":       "Hibernaut",
			"metadata":   map[string]interface{}{"name": migName, "namespace": "default"},
			"status":     map[string]interface{}{"restoreAttempts": int64(0)},
		},
	}
	scheme := runtime.NewScheme()
	agent.dynClient = fake.NewSimpleDynamicClient(scheme, sm)
	if agent.isGangRestoreAttemptTerminal(context.Background(), gangPod, false) {
		t.Fatalf("expected attempt 1/2 non-terminal")
	}
	_ = unstructured.SetNestedField(sm.Object, int64(1), "status", "restoreAttempts")
	if _, err := agent.dynClient.Resource(hibernautGVR).Namespace("default").UpdateStatus(context.Background(), sm, metav1.UpdateOptions{}); err != nil {
		t.Fatalf("UpdateStatus: %v", err)
	}
	if !agent.isGangRestoreAttemptTerminal(context.Background(), gangPod, false) {
		t.Fatalf("expected attempt 2/2 terminal")
	}
	if agent.isGangRestoreAttemptTerminal(context.Background(), gangPod, true) {
		t.Fatalf("expected preempted attempt non-terminal")
	}

	// reportGangPreRestoreFailed emits MemberFailed with SnapshotStillValid flag preserved.
	tokFile := filepath.Join(base, "token")
	if err := os.WriteFile(tokFile, []byte("tok"), 0o600); err != nil {
		t.Fatal(err)
	}
	var got atomic.Value
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		var req gang.ReportRequest
		if err := json.NewDecoder(r.Body).Decode(&req); err == nil {
			got.Store(req)
		}
		_ = json.NewEncoder(w).Encode(gang.RPCResponse{OK: true})
	}))
	defer srv.Close()
	agent.controllerServiceURL = srv.URL
	agent.saTokenPath = tokFile
	agent.customControllerHTTPClient = srv.Client()
	agent.gangMgr = &gangManager{agent: agent, podsRootFD: -1, pods: make(map[string]*gangPodState)}
	agent.reportGangPreRestoreFailed(context.Background(), gangPod, "missing manifest", false)
	req, ok := got.Load().(gang.ReportRequest)
	if !ok || req.State != gang.MemberFailed || req.Gang.Gen != 2 || req.SnapshotStillValid {
		t.Fatalf("unexpected pre-restore failure report: ok=%v req=%+v", ok, req)
	}
}

func TestGangCiliumLazyDetection(t *testing.T) {
	var calls atomic.Int32
	var ready atomic.Bool
	mgr := &gangManager{
		agent:      &HibernautAgent{log: logr.Discard()},
		primerMode: gang.PrimerAuto,
		detectCiliumFn: func() bool {
			calls.Add(1)
			return ready.Load()
		},
	}
	if mgr.isCiliumDetected() {
		t.Fatalf("expected false before Cilium map is pinned")
	}
	if calls.Load() != 1 {
		t.Fatalf("expected 1 detect call, got %d", calls.Load())
	}
	// Flips false -> true once Cilium map appears and caches true without re-checking.
	ready.Store(true)
	mgr.maybeStartPrimer(context.Background(), nil, nil) // triggers isCiliumDetected() before st==nil check
	if !mgr.ciliumDetected.Load() {
		t.Fatalf("expected ciliumDetected cached true after lazy re-check")
	}
	if !mgr.isCiliumDetected() || calls.Load() != 2 {
		t.Fatalf("expected cached true with exactly 2 detect calls, got calls=%d", calls.Load())
	}
}

func TestGangCutRollbackCooldownAndTransientRetry(t *testing.T) {
	origBackoff := gangTransientRollbackBackoff
	origDetCD := gangDeterministicRollbackCooldown
	origTrCD := gangTransientRollbackCooldown
	origWait := gangCutWaitTimeout
	t.Cleanup(func() {
		gangTransientRollbackBackoff = origBackoff
		gangDeterministicRollbackCooldown = origDetCD
		gangTransientRollbackCooldown = origTrCD
		gangCutWaitTimeout = origWait
	})
	gangTransientRollbackBackoff = 10 * time.Millisecond
	gangDeterministicRollbackCooldown = 5 * time.Second
	gangTransientRollbackCooldown = 200 * time.Millisecond
	gangCutWaitTimeout = 2 * time.Second

	tokFile := filepath.Join(t.TempDir(), "token")
	if err := os.WriteFile(tokFile, []byte("tok"), 0o600); err != nil {
		t.Fatal(err)
	}
	var cutCalls atomic.Int32
	var rollbackMsg atomic.Value
	rollbackMsg.Store("align deadline expired")
	var genSeq atomic.Uint64
	genSeq.Store(1)
	var mgr *gangManager
	var st *gangPodState
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		n := cutCalls.Add(1)
		g := genSeq.Add(1)
		_ = json.NewEncoder(w).Encode(gang.RPCResponse{
			OK:        true,
			Directive: &gang.Directive{Gen: g, Rev: uint64(n*2 - 1), Phase: gang.PhaseQuiescing, Gate: gang.GateHold},
		})
		go func() {
			time.Sleep(5 * time.Millisecond)
			mgr.setLocalRollbackNote(st, g, rollbackMsg.Load().(string), true)
			mgr.applyDirective(context.Background(), st, &gang.Directive{Gen: g, Rev: uint64(n * 2), Phase: gang.PhaseRunning, Gate: gang.GateOpen})
		}()
	}))
	defer srv.Close()

	agent := &HibernautAgent{
		log:                        logr.Discard(),
		controllerServiceURL:       srv.URL,
		saTokenPath:                tokFile,
		customControllerHTTPClient: srv.Client(),
	}
	pod := &corev1.Pod{
		ObjectMeta: metav1.ObjectMeta{
			Name: "train-0", Namespace: "default", UID: "uid-rb-0",
			Annotations: map[string]string{
				gang.AnnGangID: "job-rb", gang.AnnGangIndex: "0", gang.AnnGangSize: "2",
				gang.AnnGangVIP: "198.18.0.1", gang.AnnGangGen: "1",
			},
		},
	}
	ident, ok := parsePodGangIdentity(pod)
	if !ok {
		t.Fatal("parsePodGangIdentity failed")
	}
	var err error
	st, err = newGangPodState(pod, ident)
	if err != nil {
		t.Fatal(err)
	}
	st.directive = &gang.Directive{Gen: 1, Rev: 1, Phase: gang.PhaseRunning, Gate: gang.GateOpen}
	mgr = &gangManager{agent: agent, podsRootFD: -1, pods: map[string]*gangPodState{"uid-rb-0": st}}
	agent.gangMgr = mgr

	// Transient rollback retries gangCutMaxAttempts (3) times with no cooldown mid-retry;
	// cooldown is recorded only once retries are exhausted.
	sess := &gangCutSession{mgr: mgr, st: st, pod: pod, done: make(chan struct{})}
	var lastErr error
	var lastReason string
	for attempt := 0; attempt < gangCutMaxAttempts; attempt++ {
		if attempt > 0 {
			if rem, _ := mgr.rollbackCooldownRemaining("uid-rb-0"); rem != 0 {
				t.Fatalf("expected no cooldown mid-retry (attempt %d), got %v", attempt, rem)
			}
			time.Sleep(gangTransientRollbackBackoff)
		}
		rolledBack, rbReason, aErr := sess.runAttempt(context.Background(), "spot", attempt)
		lastErr = aErr
		lastReason = rbReason
		if !rolledBack || isDeterministicRollback(rbReason) || attempt+1 >= gangCutMaxAttempts {
			if rolledBack {
				mgr.recordCutRollback("uid-rb-0", rbReason)
			}
			break
		}
	}
	if cutCalls.Load() != int32(gangCutMaxAttempts) || lastErr == nil || lastReason != "align deadline expired" {
		t.Fatalf("expected %d transient attempts with error, got calls=%d reason=%q err=%v", gangCutMaxAttempts, cutCalls.Load(), lastReason, lastErr)
	}
	if rem, _ := mgr.rollbackCooldownRemaining("uid-rb-0"); rem <= 0 {
		t.Fatalf("expected transient cooldown recorded after retries exhausted")
	}

	// Concurrent caller (preStop) arriving while activeCaptures is held during retry backoff
	// blocks until the active capture finishes, even if a rollback cooldown is already present.
	activeCh := make(chan struct{})
	agent.mu.Lock()
	agent.activeCaptures = map[string]chan struct{}{"uid-rb-0": activeCh}
	agent.mu.Unlock()
	preStopDone := make(chan struct{})
	go func() {
		defer close(preStopDone)
		agent.capturePodOnce(context.Background(), pod, "KubeletPreStopHook")
	}()
	select {
	case <-preStopDone:
		t.Fatalf("expected concurrent capturePodOnce (preStop) to block while active capture is in retry backoff")
	case <-time.After(30 * time.Millisecond):
	}
	close(activeCh)
	select {
	case <-preStopDone:
	case <-time.After(time.Second):
		t.Fatalf("expected concurrent capturePodOnce to unblock once active capture ended")
	}
	agent.mu.Lock()
	delete(agent.activeCaptures, "uid-rb-0")
	agent.mu.Unlock()

	// Deterministic rollback stops after 1 attempt, enforces cooldown in capturePodOnce and notifyPreemption, and leaves capturedPods clean.
	mgr.mu.Lock()
	clear(mgr.rollbackUntil)
	mgr.mu.Unlock()
	cutCalls.Store(0)
	rollbackMsg.Store("member 0 detected concurrent NCCL launching threads")
	rolledBack, rbReason, aErr := sess.runAttempt(context.Background(), "spot", 0)
	if !rolledBack || !isDeterministicRollback(rbReason) || cutCalls.Load() != 1 || aErr == nil || !strings.Contains(aErr.Error(), "concurrent NCCL") {
		t.Fatalf("expected non-retryable deterministic rollback after 1 call, got rb=%v reason=%q calls=%d err=%v", rolledBack, rbReason, cutCalls.Load(), aErr)
	}
	mgr.recordCutRollback("uid-rb-0", rbReason)
	if rem, _ := mgr.rollbackCooldownRemaining("uid-rb-0"); rem <= 0 {
		t.Fatalf("expected active deterministic rollback cooldown")
	}
	agent.capturePodOnce(context.Background(), pod, "GCESpotPreemption")
	if agent.capturedPods["uid-rb-0"] {
		t.Fatalf("expected capturedPods untouched after deterministic rollback")
	}
	mgr.notifyPreemption(context.Background(), "spot")
	time.Sleep(30 * time.Millisecond)
	if cutCalls.Load() != 1 {
		t.Fatalf("expected notifyPreemption suppressed during cooldown, got calls=%d", cutCalls.Load())
	}

	// Active cut also suppresses notifyPreemption even after cooldown expires; close clears activeCuts.
	mgr.mu.Lock()
	clear(mgr.rollbackUntil)
	mgr.mu.Unlock()
	mgr.setCutActive("uid-rb-0", true)
	mgr.notifyPreemption(context.Background(), "spot")
	time.Sleep(30 * time.Millisecond)
	if cutCalls.Load() != 1 {
		t.Fatalf("expected notifyPreemption suppressed while cut active, got calls=%d", cutCalls.Load())
	}
	mgr.close()
	mgr.mu.Lock()
	activeLeft := len(mgr.activeCuts)
	mgr.mu.Unlock()
	if activeLeft != 0 {
		t.Fatalf("expected gangManager.close() to clear activeCuts, got %d", activeLeft)
	}
}

func TestGangDeterministicRollbackClassifier(t *testing.T) {
	detReasons := []string{
		"member 0 reported negative gate counters",
		"member 0 detected concurrent NCCL launching threads",
		"member 0 failed to map gate command page",
		"member 0 lost gate command page mapping",
		"GPU member 0 reported no intercepted NCCL calls",
		"member 0 reported inverted counter bounds (2 < 5)",
		"member 0 local counter spread 2000000 exceeds limit 1048576",
		"member 0 could not resolve CUDA stream sync symbols",
	}
	for _, r := range detReasons {
		if !isDeterministicRollback(r) {
			t.Fatalf("expected deterministic rollback match for %q", r)
		}
	}
	for _, r := range []string{"align deadline expired", "member 0 timed out draining CUDA streams at park", ""} {
		if isDeterministicRollback(r) {
			t.Fatalf("expected transient rollback for %q", r)
		}
	}
}

func TestGangRunAttemptSawCutAndPeerDirectiveReason(t *testing.T) {
	origWait := gangCutWaitTimeout
	t.Cleanup(func() { gangCutWaitTimeout = origWait })
	gangCutWaitTimeout = 200 * time.Millisecond

	tokFile := filepath.Join(t.TempDir(), "token")
	if err := os.WriteFile(tokFile, []byte("tok"), 0o600); err != nil {
		t.Fatal(err)
	}
	var mode atomic.Int32
	var mgr *gangManager
	var st *gangPodState
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch mode.Load() {
		case 0:
			// Already in Quiescing at gen 2; flips to Running gen 2 with peer reason.
			_ = json.NewEncoder(w).Encode(gang.RPCResponse{
				OK:        true,
				Directive: &gang.Directive{Gen: 2, Rev: 4, Phase: gang.PhaseRunning, Gate: gang.GateOpen, Reason: "member 1 could not resolve CUDA stream sync symbols"},
			})
		case 1:
			// Starts Running gen 3; resp gives Quiescing gen 4, immediately replaced by Running gen 4 with peer reason.
			go func() {
				mgr.applyDirective(context.Background(), st, &gang.Directive{Gen: 4, Rev: 8, Phase: gang.PhaseRunning, Gate: gang.GateOpen, Reason: "member 1 detected concurrent NCCL launching threads"})
			}()
			_ = json.NewEncoder(w).Encode(gang.RPCResponse{
				OK:        true,
				Directive: &gang.Directive{Gen: 4, Rev: 7, Phase: gang.PhaseQuiescing, Gate: gang.GateHold},
			})
		case 2:
			// Stale gen 4 Running while beforeGen is 5 must NOT match as rollback.
			_ = json.NewEncoder(w).Encode(gang.RPCResponse{
				OK:        false,
				Error:     "stale generation",
				Directive: &gang.Directive{Gen: 4, Rev: 8, Phase: gang.PhaseRunning, Gate: gang.GateOpen, Reason: "old reason"},
			})
		}
	}))
	defer srv.Close()

	agent := &HibernautAgent{log: logr.Discard(), controllerServiceURL: srv.URL, saTokenPath: tokFile, customControllerHTTPClient: srv.Client()}
	pod := &corev1.Pod{
		ObjectMeta: metav1.ObjectMeta{
			Name: "train-0", Namespace: "default", UID: "uid-sc-0",
			Annotations: map[string]string{
				gang.AnnGangID: "job-sc", gang.AnnGangIndex: "0", gang.AnnGangSize: "2",
				gang.AnnGangVIP: "198.18.0.1", gang.AnnGangGen: "2",
			},
		},
	}
	ident, _ := parsePodGangIdentity(pod)
	st, _ = newGangPodState(pod, ident)
	mgr = &gangManager{agent: agent, podsRootFD: -1, pods: map[string]*gangPodState{"uid-sc-0": st}}
	sess := &gangCutSession{mgr: mgr, st: st, pod: pod, done: make(chan struct{})}

	// Case 0: curDir starts in Quiescing (same gen=2 rollback carries peer dir.Reason).
	mode.Store(0)
	st.directive = &gang.Directive{Gen: 2, Rev: 3, Phase: gang.PhaseQuiescing, Gate: gang.GateHold}
	rb, reason, err := sess.runAttempt(context.Background(), "spot", 0)
	if !rb || !strings.Contains(reason, "CUDA stream sync symbols") || err == nil {
		t.Fatalf("case 0: expected rollback with peer reason, got rb=%v reason=%q err=%v", rb, reason, err)
	}

	// Case 1: resp.Directive is Quiescing gen 4, races straight to Running gen 4.
	mode.Store(1)
	st.directive = &gang.Directive{Gen: 3, Rev: 5, Phase: gang.PhaseRunning, Gate: gang.GateOpen}
	rb, reason, err = sess.runAttempt(context.Background(), "spot", 0)
	if !rb || !strings.Contains(reason, "concurrent NCCL") || err == nil {
		t.Fatalf("case 1: expected rollback with peer reason, got rb=%v reason=%q err=%v", rb, reason, err)
	}

	// Case 2: stale gen 4 Running when beforeGen is 5 times out rather than falsely matching rollback.
	mode.Store(2)
	st.directive = &gang.Directive{Gen: 5, Rev: 9, Phase: gang.PhaseRunning, Gate: gang.GateOpen}
	rb, _, _ = sess.runAttempt(context.Background(), "spot", 0)
	if rb {
		t.Fatalf("case 2: stale gen Running must not match as rollback")
	}
}

func TestGangRuntimeRDMAScanMemberReadyAndPreCapture(t *testing.T) {
	setupProc := func(t *testing.T, pid int, fds map[string]string, mapsContent, netUnixContent, netDevContent, hostNetUnix string) string {
		t.Helper()
		root := t.TempDir()
		pdir := filepath.Join(root, strconv.Itoa(pid))
		for _, sub := range []string{"fd", "net"} {
			if err := os.MkdirAll(filepath.Join(pdir, sub), 0o755); err != nil {
				t.Fatal(err)
			}
		}
		for fd, target := range fds {
			if err := os.Symlink(target, filepath.Join(pdir, "fd", fd)); err != nil {
				t.Fatal(err)
			}
		}
		if mapsContent != "" {
			if err := os.WriteFile(filepath.Join(pdir, "maps"), []byte(mapsContent), 0o600); err != nil {
				t.Fatal(err)
			}
		}
		if netUnixContent != "" {
			if err := os.WriteFile(filepath.Join(pdir, "net", "unix"), []byte(netUnixContent), 0o600); err != nil {
				t.Fatal(err)
			}
		}
		if netDevContent != "" {
			if err := os.WriteFile(filepath.Join(pdir, "net", "dev"), []byte(netDevContent), 0o600); err != nil {
				t.Fatal(err)
			}
		}
		if hostNetUnix != "" {
			if err := os.MkdirAll(filepath.Join(root, "net"), 0o755); err != nil {
				t.Fatal(err)
			}
			if err := os.WriteFile(filepath.Join(root, "net", "unix"), []byte(hostNetUnix), 0o600); err != nil {
				t.Fatal(err)
			}
		}
		return root
	}
	cleanNetDev := "Inter-|   Receive |  Transmit\n face |bytes |bytes\n    lo: 0 0\n  eth0: 10 0\n  hvn0: 0 0\nhvnrdy: 0 0\n"
	dirtyNetDev := cleanNetDev + "  eth1: 0 0\n"
	unixHdr := "Num RefCount Protocol Flags Type St Inode Path\n"

	hitCases := []struct {
		name     string
		fds      map[string]string
		maps     string
		netUnix  string
		netDev   string
		hostUnix string
		diag     []dataplane.UnixSocketInfo
	}{
		{name: "uverbs", fds: map[string]string{"7": "/dev/infiniband/uverbs0"}, netDev: cleanNetDev},
		{name: "rdma_cm", fds: map[string]string{"7": "/dev/infiniband/rdma_cm0"}, netDev: cleanNetDev},
		{name: "aperture_devices", fds: map[string]string{"7": "/dev/aperture_devices/dev0"}, netDev: cleanNetDev},
		{name: "mapped_libnccl_net", maps: "7f00-7f01 r-xp 0000 08:01 12 /usr/local/lib/libnccl-net-gib.so\n", netDev: cleanNetDev},
		{name: "unix_socket_same_netns", fds: map[string]string{"9": "socket:[5555]"}, netUnix: unixHdr + "0000 00000002 00000000 00000000 0001 03 5555 /run/tcpx/rxdm.sock\n", netDev: cleanNetDev},
		{name: "unix_socket_host_peer", fds: map[string]string{"9": "socket:[6001]"}, hostUnix: unixHdr + "0000 00000002 00000000 00000000 0001 03 6002 /tmp/fastrak/ctl.sock\n", diag: []dataplane.UnixSocketInfo{{Inode: 6001, PeerInode: 6002}}, netDev: cleanNetDev},
		{name: "secondary_netdev", netDev: dirtyNetDev},
	}

	makeGangPod := func(name, uid string) *corev1.Pod {
		return &corev1.Pod{
			ObjectMeta: metav1.ObjectMeta{
				Name: name, Namespace: "default", UID: k8stypes.UID(uid),
				Annotations: map[string]string{
					gang.AnnGangID: "g-rdma", gang.AnnGangIndex: "0", gang.AnnGangSize: "2",
					gang.AnnGangVIP: "198.18.0.1", gang.AnnGangGen: "3",
					"hibernaut.gke.io/injected": "true",
				},
			},
			Spec: corev1.PodSpec{
				NodeName:   "node-1",
				Containers: []corev1.Container{{Name: "trainer", Image: "pytorch:latest"}},
			},
			Status: corev1.PodStatus{
				PodIP: "10.0.0.5",
				ContainerStatuses: []corev1.ContainerStatus{{
					Name:        "trainer",
					ContainerID: "containerd://cid-trainer",
					State:       corev1.ContainerState{Running: &corev1.ContainerStateRunning{}},
				}},
			},
		}
	}

	for _, tc := range hitCases {
		t.Run("member_ready_"+tc.name, func(t *testing.T) {
			origProc := agentProcRootPath
			origDiag := listUnixSocketsForRDMAFn
			t.Cleanup(func() {
				agentProcRootPath = origProc
				listUnixSocketsForRDMAFn = origDiag
			})
			agentProcRootPath = setupProc(t, 5100, tc.fds, tc.maps, tc.netUnix, tc.netDev, tc.hostUnix)
			listUnixSocketsForRDMAFn = func(string, int, *dataplane.NetNS) []dataplane.UnixSocketInfo { return tc.diag }

			tokFile := filepath.Join(t.TempDir(), "token")
			_ = os.WriteFile(tokFile, []byte("tok"), 0o600)
			var mu sync.Mutex
			var states []gang.MemberState
			var lastGen uint64
			srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				var req gang.ReportRequest
				if err := json.NewDecoder(r.Body).Decode(&req); err == nil {
					mu.Lock()
					states = append(states, req.State)
					lastGen = req.Gang.Gen
					mu.Unlock()
				}
				_ = json.NewEncoder(w).Encode(gang.RPCResponse{OK: true})
			}))
			defer srv.Close()

			pod := makeGangPod("train-0", "uid-mr-"+tc.name)
			cs := k8sfake.NewSimpleClientset(pod)
			agent := &HibernautAgent{
				nodeName:                   "node-1",
				rt:                         &stubGangRuntime{fakeTestRuntime: &fakeTestRuntime{pid: 5100}, pids: map[string]int{"cid-trainer": 5100}},
				clientset:                  cs,
				controllerServiceURL:       srv.URL,
				saTokenPath:                tokFile,
				customControllerHTTPClient: srv.Client(),
				log:                        logr.Discard(),
			}
			ident, _ := parsePodGangIdentity(pod)
			st, _ := newGangPodState(pod, ident)
			mgr := &gangManager{agent: agent, podsRootFD: -1, pods: map[string]*gangPodState{string(pod.UID): st}}
			agent.gangMgr = mgr

			mgr.reportMemberReadyIfClean(context.Background(), st, pod, 3, false)
			if !st.readyReported {
				t.Fatalf("expected readyReported=true on RDMA hit (warn-only at MemberReady)")
			}
			mu.Lock()
			gotStates := append([]gang.MemberState(nil), states...)
			gotGen := lastGen
			mu.Unlock()
			if len(gotStates) != 1 || gotStates[0] != gang.MemberReady || gotGen != 3 {
				t.Fatalf("expected single MemberReady(gen=3), got states=%v gen=%d", gotStates, gotGen)
			}
			// Repeat call in same gen must deduplicate the Warning event.
			mgr.reportMemberReadyIfClean(context.Background(), st, pod, 3, false)
			evs := listAgentTestEventsByReason(t, cs, "default", workload.EventReasonRDMAUnsupported)
			if len(evs) != 1 {
				t.Fatalf("expected 1 deduplicated RDMAUnsupported Warning event, got %d", len(evs))
			}
		})
	}

	t.Run("precapture_gang_emits_RDMAUnsupported_and_MemberFailed_with_409_retry", func(t *testing.T) {
		origProc := agentProcRootPath
		origDiag := listUnixSocketsForRDMAFn
		t.Cleanup(func() {
			agentProcRootPath = origProc
			listUnixSocketsForRDMAFn = origDiag
		})
		agentProcRootPath = setupProc(t, 5200, map[string]string{"8": "/dev/infiniband/uverbs1"}, "", "", cleanNetDev, "")
		listUnixSocketsForRDMAFn = nil

		tokFile := filepath.Join(t.TempDir(), "token")
		_ = os.WriteFile(tokFile, []byte("tok"), 0o600)
		var calls atomic.Int32
		var finalReq atomic.Value
		srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			var req gang.ReportRequest
			_ = json.NewDecoder(r.Body).Decode(&req)
			if calls.Add(1) == 1 {
				w.WriteHeader(http.StatusConflict)
				_ = json.NewEncoder(w).Encode(gang.RPCResponse{Error: "stale generation", Directive: &gang.Directive{Gen: 4, Rev: 2, Phase: gang.PhaseCutting}})
				return
			}
			finalReq.Store(req)
			_ = json.NewEncoder(w).Encode(gang.RPCResponse{OK: true})
		}))
		defer srv.Close()

		job := &batchv1.Job{ObjectMeta: metav1.ObjectMeta{Name: "train", Namespace: "default", UID: "g-rdma"}}
		pod := makeGangPod("train-0", "uid-pre-0")
		pod.OwnerReferences = []metav1.OwnerReference{{APIVersion: "batch/v1", Kind: "Job", Name: "train", UID: "g-rdma"}}
		cs := k8sfake.NewSimpleClientset(job, pod)
		agent := &HibernautAgent{
			cfg:                        &types.AgentConfig{NodeName: "node-1", Storage: types.StorageSpec{BasePath: t.TempDir()}},
			nodeName:                   "node-1",
			rt:                         &stubGangRuntime{fakeTestRuntime: &fakeTestRuntime{pid: 5200}, pids: map[string]int{"cid-trainer": 5200}},
			clientset:                  cs,
			controllerServiceURL:       srv.URL,
			saTokenPath:                tokFile,
			customControllerHTTPClient: srv.Client(),
			log:                        logr.Discard(),
		}
		agent.gangMgr = &gangManager{agent: agent, podsRootFD: -1, pods: make(map[string]*gangPodState)}

		agent.capturePodOnce(context.Background(), pod, "SimulatedPreemption")

		got, ok := finalReq.Load().(gang.ReportRequest)
		if !ok || got.State != gang.MemberFailed || got.Gang.Gen != 4 {
			t.Fatalf("expected retried MemberFailed(gen=4), got %+v ok=%v calls=%d", got, ok, calls.Load())
		}
		evs := listAgentTestEventsByReason(t, cs, "default", workload.EventReasonRDMAUnsupported)
		if len(evs) != 1 {
			t.Fatalf("expected 1 RDMAUnsupported Warning event, got %d", len(evs))
		}
	})

	t.Run("allowed_netdevs_and_dmabuf_do_not_trigger", func(t *testing.T) {
		origProc := agentProcRootPath
		origDiag := listUnixSocketsForRDMAFn
		t.Cleanup(func() {
			agentProcRootPath = origProc
			listUnixSocketsForRDMAFn = origDiag
		})
		agentProcRootPath = setupProc(t, 5300,
			map[string]string{"3": "/dev/nvidia0", "4": "anon_inode:dmabuf", "5": "socket:[7001]"},
			"7f00-7f01 r-xp 0000 08:01 12 /usr/local/lib/libnccl.so.2\n",
			unixHdr+"0000 00000002 00000000 00000000 0001 03 7001 /run/containerd/normal.sock\n",
			cleanNetDev,
			"",
		)
		listUnixSocketsForRDMAFn = nil
		a := &HibernautAgent{}
		if hit, pid, src, tgt := a.scanRuntimeRDMA(5300, true, nil); hit {
			t.Fatalf("expected no RDMA hit for lo/eth0/hvn0/hvnrdy + anon_inode:dmabuf, got pid=%d src=%s tgt=%s", pid, src, tgt)
		}
	})

	t.Run("single_node_allows_secondary_netdev", func(t *testing.T) {
		origProc := agentProcRootPath
		origDiag := listUnixSocketsForRDMAFn
		t.Cleanup(func() {
			agentProcRootPath = origProc
			listUnixSocketsForRDMAFn = origDiag
		})
		agentProcRootPath = setupProc(t, 5400, map[string]string{"3": "/dev/nvidia0"}, "", "", dirtyNetDev, "")
		listUnixSocketsForRDMAFn = nil
		a := &HibernautAgent{}
		if hit, pid, src, tgt := a.scanRuntimeRDMA(5400, false, nil); hit {
			t.Fatalf("expected single-node scan to ignore secondary netdev, got pid=%d src=%s tgt=%s", pid, src, tgt)
		}
	})

	t.Run("single_node_skips_maps_and_unix_but_keeps_rdma_fds", func(t *testing.T) {
		origProc := agentProcRootPath
		origDiag := listUnixSocketsForRDMAFn
		t.Cleanup(func() {
			agentProcRootPath = origProc
			listUnixSocketsForRDMAFn = origDiag
		})
		var diagCalls atomic.Int32
		listUnixSocketsForRDMAFn = func(string, int, *dataplane.NetNS) []dataplane.UnixSocketInfo {
			diagCalls.Add(1)
			return []dataplane.UnixSocketInfo{{Inode: 8888, Path: "/run/tcpx/rxdm.sock"}}
		}
		agentProcRootPath = setupProc(t, 5500,
			map[string]string{"3": "/dev/nvidia0", "9": "socket:[8888]"},
			"7f00-7f01 r-xp 0000 08:01 12 /opt/hpcx/nccl/lib/libnccl-net.so\n",
			unixHdr+"0000 00000002 00000000 00000000 0001 03 8888 /run/tcpx/rxdm.sock\n",
			dirtyNetDev,
			"",
		)
		a := &HibernautAgent{}
		if hit, pid, src, tgt := a.scanRuntimeRDMA(5500, false, nil); hit {
			t.Fatalf("expected non-gang scan to ignore mapped libnccl-net.so and AF_UNIX, got pid=%d src=%s tgt=%s", pid, src, tgt)
		}
		if diagCalls.Load() != 0 {
			t.Fatalf("expected non-gang scan not to invoke listUnixSocketsForRDMAFn, got %d calls", diagCalls.Load())
		}
		// Non-gang still catches open RDMA/aperture FDs.
		for _, dev := range []string{"/dev/infiniband/uverbs0", "/dev/infiniband/rdma_cm0", "/dev/aperture_devices/dev0"} {
			agentProcRootPath = setupProc(t, 5501, map[string]string{"7": dev}, "", "", cleanNetDev, "")
			if hit, _, _, tgt := a.scanRuntimeRDMA(5501, false, nil); !hit || tgt != dev {
				t.Fatalf("expected non-gang scan to catch %s, got hit=%v tgt=%q", dev, hit, tgt)
			}
		}
	})

	t.Run("gang_scans_all_pids_fds_before_maps_and_rejects_rootpid_1", func(t *testing.T) {
		origProc := agentProcRootPath
		origDiag := listUnixSocketsForRDMAFn
		t.Cleanup(func() {
			agentProcRootPath = origProc
			listUnixSocketsForRDMAFn = origDiag
		})
		listUnixSocketsForRDMAFn = nil
		root := setupProc(t, 6000,
			map[string]string{"3": "/dev/nvidia0"},
			"7f00-7f01 r-xp 0000 08:01 12 /usr/local/lib/libnccl-net-gib.so\n",
			"", cleanNetDev, "",
		)
		if err := os.MkdirAll(filepath.Join(root, "6000", "task", "6000"), 0o755); err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(filepath.Join(root, "6000", "task", "6000", "children"), []byte("6001\n"), 0o600); err != nil {
			t.Fatal(err)
		}
		if err := os.MkdirAll(filepath.Join(root, "6001", "fd"), 0o755); err != nil {
			t.Fatal(err)
		}
		if err := os.Symlink("/dev/infiniband/uverbs2", filepath.Join(root, "6001", "fd", "7")); err != nil {
			t.Fatal(err)
		}
		agentProcRootPath = root
		a := &HibernautAgent{}
		if hit, pid, src, tgt := a.scanRuntimeRDMA(6000, true, nil); !hit || pid != 6001 || src != "7" || tgt != "/dev/infiniband/uverbs2" {
			t.Fatalf("expected child FD hit before parent maps hit, got hit=%v pid=%d src=%q tgt=%q", hit, pid, src, tgt)
		}

		// With clean FDs, gang netdev check runs before maps scan.
		agentProcRootPath = setupProc(t, 6002,
			map[string]string{"3": "/dev/nvidia0"},
			"7f00-7f01 r-xp 0000 08:01 12 /usr/local/lib/libnccl-net-gib.so\n",
			"", dirtyNetDev, "",
		)
		if hit, _, src, tgt := a.scanRuntimeRDMA(6002, true, nil); !hit || src != "netdev" || tgt != "eth1" {
			t.Fatalf("expected netdev hit before maps hit, got hit=%v src=%q tgt=%q", hit, src, tgt)
		}

		// rootPID == 1 must never be scanned.
		agentProcRootPath = setupProc(t, 1, map[string]string{"7": "/dev/infiniband/uverbs0"}, "", "", dirtyNetDev, "")
		if hit, pid, src, tgt := a.scanRuntimeRDMA(1, true, nil); hit {
			t.Fatalf("expected rootPID=1 to be skipped, got pid=%d src=%s tgt=%s", pid, src, tgt)
		}
	})

	t.Run("gang_ignores_kernel_fallback_tunnels_and_prefers_pid1_net_unix", func(t *testing.T) {
		origProc := agentProcRootPath
		origDiag := listUnixSocketsForRDMAFn
		t.Cleanup(func() {
			agentProcRootPath = origProc
			listUnixSocketsForRDMAFn = origDiag
		})
		tunnelNetDev := cleanNetDev +
			" tunl0: 0 0\n  sit0: 0 0\nip6tnl0: 0 0\n  gre0: 0 0\ngretap0: 0 0\nip6gre0: 0 0\nerspan0: 0 0\nip_vti0: 0 0\nip6_vti0: 0 0\n teql0: 0 0\n"
		root := setupProc(t, 6100,
			map[string]string{"9": "socket:[7101]"},
			"", "", tunnelNetDev,
			unixHdr+"0000 00000002 00000000 00000000 0001 03 7102 /tmp/fastrak/ctl.sock\n",
		)
		// Empty procRoot/1/net/unix takes precedence over procRoot/net/unix.
		if err := os.MkdirAll(filepath.Join(root, "1", "net"), 0o755); err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(filepath.Join(root, "1", "net", "unix"), []byte(unixHdr), 0o600); err != nil {
			t.Fatal(err)
		}
		listUnixSocketsForRDMAFn = func(string, int, *dataplane.NetNS) []dataplane.UnixSocketInfo {
			return []dataplane.UnixSocketInfo{{Inode: 7101, PeerInode: 7102}}
		}
		agentProcRootPath = root
		a := &HibernautAgent{}
		if hit, pid, src, tgt := a.scanRuntimeRDMA(6100, true, nil); hit {
			t.Fatalf("expected fallback tunnels ignored and procRoot/1/net/unix preferred, got pid=%d src=%s tgt=%s", pid, src, tgt)
		}
		// Writing the fastrak peer to procRoot/1/net/unix is detected.
		if err := os.WriteFile(filepath.Join(root, "1", "net", "unix"), []byte(unixHdr+"0000 00000002 00000000 00000000 0001 03 7102 /tmp/fastrak/ctl.sock\n"), 0o600); err != nil {
			t.Fatal(err)
		}
		if hit, _, _, tgt := a.scanRuntimeRDMA(6100, true, nil); !hit || tgt != "/tmp/fastrak/ctl.sock" {
			t.Fatalf("expected hit from procRoot/1/net/unix, got hit=%v tgt=%q", hit, tgt)
		}
	})
}
