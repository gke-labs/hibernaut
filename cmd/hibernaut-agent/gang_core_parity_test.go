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
	"net/netip"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/go-logr/logr"
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	k8sfake "k8s.io/client-go/kubernetes/fake"
	"k8s.io/client-go/tools/cache"
	"k8s.io/utils/ptr"

	"github.com/ai-dynamo/snapshot/agent/pkg/nsmount"
	snapshotruntime "github.com/ai-dynamo/snapshot/agent/pkg/runtime"
	"github.com/ai-dynamo/snapshot/agent/pkg/types"
	"github.com/ai-dynamo/snapshot/api/compat"
	"github.com/gke-labs/hibernaut/pkg/gang"
	"github.com/gke-labs/hibernaut/pkg/gang/dataplane"
	"github.com/gke-labs/hibernaut/pkg/workload"
)

func waitForEventReason(t *testing.T, kube *k8sfake.Clientset, ns, reason string) corev1.Event {
	t.Helper()
	deadline := time.Now().Add(2 * time.Second)
	for time.Now().Before(deadline) {
		evs, err := kube.CoreV1().Events(ns).List(context.Background(), metav1.ListOptions{})
		if err == nil {
			for _, ev := range evs.Items {
				if ev.Reason == reason {
					return ev
				}
			}
		}
		time.Sleep(10 * time.Millisecond)
	}
	t.Fatalf("timed out waiting for event reason %q in namespace %q", reason, ns)
	return corev1.Event{}
}

func makeAgentTestGangPod(name string) *corev1.Pod {
	return &corev1.Pod{
		ObjectMeta: metav1.ObjectMeta{
			Name:      name,
			Namespace: "default",
			Annotations: map[string]string{
				gang.AnnGangID:    "g1",
				gang.AnnGangIndex: "0",
				gang.AnnGangSize:  "2",
				gang.AnnGangVIP:   "198.18.0.1",
				gang.AnnGangGen:   "1",
			},
			Labels: map[string]string{
				"batch.kubernetes.io/job-name":             "train",
				"batch.kubernetes.io/job-completion-index": "0",
			},
			OwnerReferences: []metav1.OwnerReference{{
				APIVersion: "batch/v1", Kind: "Job", Name: "train", UID: "g1",
				Controller: ptr.To(true), BlockOwnerDeletion: ptr.To(true),
			}},
		},
		Spec: corev1.PodSpec{
			Containers: []corev1.Container{{Name: "trainer", Image: "example.invalid/t:1"}},
		},
	}
}

func TestGangApplyNFTAccumulatesAllFiveCountersAndCachesDropFallback(t *testing.T) {
	kube := k8sfake.NewSimpleClientset()
	agent := &HibernautAgent{clientset: kube, log: logr.Discard()}
	pod := makeAgentTestGangPod("train-0")
	pod.UID = "u0"
	pod.Status.PodIP = "10.1.0.1"

	ident, ok := parsePodGangIdentity(pod)
	if !ok {
		t.Fatal("parsePodGangIdentity failed")
	}
	st, err := newGangPodState(pod, ident)
	if err != nil {
		t.Fatalf("newGangPodState: %v", err)
	}
	st.netns = &dataplane.NetNS{}
	st.uplink = dataplane.UplinkInfo{Name: "eth0", MTU: 1460}

	reads := []dataplane.CounterSnapshot{
		{VIPLeak: 1, DirectSYN: 2, NonTCP: 3, BadSrc: 4, Unmapped: 5},
		{VIPLeak: 99, DirectSYN: 99, NonTCP: 99, BadSrc: 99, Unmapped: 99},
		{VIPLeak: 10, DirectSYN: 0, NonTCP: 30, BadSrc: 40, Unmapped: 50},
	}
	type applyOut struct {
		fb  bool
		err error
	}
	applies := []applyOut{
		{fb: false, err: nil},
		{fb: false, err: errors.New("netlink busy")},
		{fb: true, err: nil},
	}
	step := 0
	var sawReject []bool
	mgr := &gangManager{
		agent:      agent,
		podsRootFD: -1,
		pods:       map[string]*gangPodState{"u0": st},
		readCountersFn: func(*dataplane.NetNS) (dataplane.CounterSnapshot, error) {
			return reads[step], nil
		},
		applyRulesetFn: func(_ *dataplane.NetNS, plan *dataplane.RulesetPlan) (bool, error) {
			sawReject = append(sawReject, plan.Config.RejectSupported)
			out := applies[step]
			step++
			return out.fb, out.err
		},
	}
	mgr.rejectSupported.Store(true)

	dir := &gang.Directive{Gang: "g1", Gen: 1, Rev: 1, Peers: map[string]gang.PeerEntry{"1": {IP: "10.1.0.2"}}}
	st.mu.Lock()
	if err := mgr.applyNFTLocked(st, dir, false); err != nil {
		st.mu.Unlock()
		t.Fatalf("apply 1: %v", err)
	}
	if err := mgr.applyNFTLocked(st, dir, false); err == nil {
		st.mu.Unlock()
		t.Fatal("expected apply 2 error")
	}
	afterFail := st.totalCounters
	if err := mgr.applyNFTLocked(st, dir, false); err != nil {
		st.mu.Unlock()
		t.Fatalf("apply 3: %v", err)
	}
	st.mu.Unlock()

	if afterFail != reads[0] {
		t.Fatalf("failed apply must not accumulate counters: got %+v, want %+v", afterFail, reads[0])
	}
	want := dataplane.CounterSnapshot{VIPLeak: 11, DirectSYN: 2, NonTCP: 33, BadSrc: 44, Unmapped: 55}
	if got := st.cumulativeCounters(); got != want {
		t.Fatalf("cumulativeCounters = %+v, want %+v", got, want)
	}
	if mgr.rejectSupported.Load() {
		t.Fatal("expected rejectSupported cleared after usedDropFallback=true")
	}
	if !slices.Equal(sawReject, []bool{true, true, true}) {
		t.Fatalf("unexpected RejectSupported flags: %v", sawReject)
	}
	_ = waitForEventReason(t, kube, "default", gang.ReasonDirectPeerConnect)

	// Verify onPodDelete unwraps cache.DeletedFinalStateUnknown.
	st.netns = nil // avoid closing zero-value fd 0
	mgr.onPodDelete(cache.DeletedFinalStateUnknown{Key: "default/train-0", Obj: pod})
	mgr.mu.Lock()
	_, stillPresent := mgr.pods["u0"]
	mgr.mu.Unlock()
	if stillPresent {
		t.Fatal("expected tombstone delete to remove gangPodState")
	}
}

func TestGangStartupProbeOnceAndNonFatalDegrade(t *testing.T) {
	ctx := context.Background()
	origHost, origAlt := hostKubeletPodsDir, altHostKubeletPodsDir
	origProbe := probeGangRejectSupportFn
	t.Cleanup(func() {
		hostKubeletPodsDir, altHostKubeletPodsDir = origHost, origAlt
		probeGangRejectSupportFn = origProbe
	})

	var probeCalls atomic.Int32
	probeGangRejectSupportFn = func() bool {
		probeCalls.Add(1)
		return true
	}
	t.Setenv(gang.EnvMultiNodeEnabled, "true")
	t.Setenv(gang.EnvMultiNodeConntrackPrimer, "auto")
	t.Setenv(gang.EnvMultiNodeRestoreMSSFix, "criu")

	podsDir := t.TempDir()
	hostKubeletPodsDir = podsDir
	altHostKubeletPodsDir = ""
	agent := &HibernautAgent{
		cfg:       &types.AgentConfig{NodeName: "node-v4"},
		clientset: k8sfake.NewSimpleClientset(&corev1.Node{ObjectMeta: metav1.ObjectMeta{Name: "node-v4"}, Spec: corev1.NodeSpec{PodCIDR: "10.1.0.0/24"}}),
		log:       logr.Discard(),
	}
	if err := agent.initGangManagerWithRetry(ctx); err != nil {
		t.Fatalf("initGangManagerWithRetry: %v", err)
	}
	defer agent.gangMgr.close()
	if probeCalls.Load() != 1 || !agent.gangMgr.rejectSupported.Load() || agent.gangMgr.rayEnabled {
		t.Fatalf("unexpected startup state: probes=%d reject=%v ray=%v", probeCalls.Load(), agent.gangMgr.rejectSupported.Load(), agent.gangMgr.rayEnabled)
	}

	// Missing kubelet pods dir degrades quickly without retrying.
	hostKubeletPodsDir = filepath.Join(podsDir, "does-not-exist")
	kubeMissing := k8sfake.NewSimpleClientset()
	aMissing := &HibernautAgent{cfg: &types.AgentConfig{NodeName: "node-missing"}, clientset: kubeMissing, log: logr.Discard()}
	start := time.Now()
	err := aMissing.initGangManagerWithRetry(ctx)
	if err == nil || time.Since(start) > 2*time.Second {
		t.Fatalf("expected fast error on missing pods dir, got err=%v elapsed=%s", err, time.Since(start))
	}
	aMissing.recordGangManagerInitDegraded(ctx, err)
	if aMissing.gangMgr != nil || aMissing.gangDegradedReason == "" {
		t.Fatalf("expected degraded agent, mgr=%v reason=%q", aMissing.gangMgr, aMissing.gangDegradedReason)
	}
	ev := waitForEventReason(t, kubeMissing, "default", gang.ReasonDegraded)
	if ev.InvolvedObject.Kind != "Node" || ev.InvolvedObject.Name != "node-missing" || ev.InvolvedObject.Namespace != "" {
		t.Fatalf("unexpected Node event involvedObject: %+v", ev.InvolvedObject)
	}

	// IPv6-only node degrades quickly with Warning.
	hostKubeletPodsDir = podsDir
	kubeV6 := k8sfake.NewSimpleClientset(&corev1.Node{
		ObjectMeta: metav1.ObjectMeta{Name: "node-v6"},
		Spec:       corev1.NodeSpec{PodCIDR: "fd00:10::/112", PodCIDRs: []string{"fd00:10::/112"}},
	})
	aV6 := &HibernautAgent{cfg: &types.AgentConfig{NodeName: "node-v6"}, clientset: kubeV6, log: logr.Discard()}
	v6Err := aV6.initGangManagerWithRetry(ctx)
	if v6Err == nil || !strings.Contains(v6Err.Error(), "IPv6") {
		t.Fatalf("expected IPv6-only node error, got %v", v6Err)
	}
	aV6.recordGangManagerInitDegraded(ctx, v6Err)
	_ = waitForEventReason(t, kubeV6, "default", gang.ReasonDegraded)

	// gangBeginCut fails closed on a gang Pod when gangMgr is nil, and returns nil for single-node Pods.
	gangPod := makeAgentTestGangPod("train-0")
	gangPod.UID = "u0"
	sess := aMissing.gangBeginCut(ctx, gangPod, captureIntent{reasonLabel: "Spot"})
	if sess == nil {
		t.Fatal("expected non-nil failed gangCutSession for gang pod when gangMgr is nil")
	}
	if wErr := sess.Wait(ctx); wErr == nil || !strings.Contains(wErr.Error(), "disabled on this node") {
		t.Fatalf("expected disabled error, got %v", wErr)
	}
	sess.Close()
	plainPod := &corev1.Pod{ObjectMeta: metav1.ObjectMeta{Name: "solo-0", Namespace: "default", UID: "u-solo"}}
	if got := aMissing.gangBeginCut(ctx, plainPod, captureIntent{reasonLabel: "Spot"}); got != nil {
		t.Fatalf("expected nil session for non-gang pod, got %+v", got)
	}
}

func TestGangAgentDualStackSelectionAndDirectIPv6Decline(t *testing.T) {
	ctx := context.Background()
	livePod := makeAgentTestGangPod("train-0")
	livePod.UID = "u0"
	livePod.Status.PodIP = "fd00:10::5"
	livePod.Status.PodIPs = []corev1.PodIP{{IP: "fd00:10::5"}, {IP: "10.116.0.5"}}

	slimPod := livePod.DeepCopy()
	slimPod.Status.PodIPs = nil

	kube := k8sfake.NewSimpleClientset(livePod)
	agent := &HibernautAgent{clientset: kube, log: logr.Discard()}
	mgr := &gangManager{agent: agent, podsRootFD: -1, pods: make(map[string]*gangPodState)}

	st, err := mgr.getOrCreateState(slimPod)
	if err != nil || st == nil || st.podIP.IsValid() {
		t.Fatalf("expected invalid podIP from slim IPv6-only Pod, got st=%+v err=%v", st, err)
	}
	// ensurePodDataplaneAndCmd refreshes from live Pod and resolves 10.116.0.5 before stopping at missing container.
	if err := mgr.ensurePodDataplaneAndCmd(ctx, st, slimPod, false); err == nil || !strings.Contains(err.Error(), "no active container") {
		t.Fatalf("expected live IPv4 lookup to pass PodIP gate, got %v", err)
	}
	if st.podIP != netip.MustParseAddr("10.116.0.5") {
		t.Fatalf("st.podIP = %v, want 10.116.0.5", st.podIP)
	}

	// onlyGangDirectiveChanged detects Status.PodIPs changes.
	oldP := livePod.DeepCopy()
	oldP.Annotations[gang.AnnGangDirective] = `{"rev":1}`
	newP := livePod.DeepCopy()
	newP.Annotations[gang.AnnGangDirective] = `{"rev":2}`
	if !onlyGangDirectiveChanged(oldP, newP) {
		t.Fatal("expected onlyGangDirectiveChanged=true when only directive changed")
	}
	newP.Status.PodIPs = []corev1.PodIP{{IP: "fd00:10::5"}, {IP: "10.116.0.6"}}
	if onlyGangDirectiveChanged(oldP, newP) {
		t.Fatal("expected onlyGangDirectiveChanged=false when Status.PodIPs changed")
	}

	// Direct IPv6 peer socket declines cut and emits GangDirectPeerConnect; scan error fails closed.
	dir := &gang.Directive{
		Gang:  "g1",
		Gen:   1,
		Rev:   1,
		Phase: gang.PhaseRunning,
		Peers: map[string]gang.PeerEntry{"1": {IP: "10.116.1.6", IPv6: []string{"fd00:20::6"}}},
	}
	st.directive = dir
	st.netns = &dataplane.NetNS{}
	mgr.listDirectIPv6Fn = func(_ *dataplane.NetNS, peers map[netip.Addr]struct{}) ([]dataplane.TCPSocket, error) {
		if _, ok := peers[netip.MustParseAddr("fd00:20::6")]; !ok {
			t.Fatalf("missing peer IPv6 in set: %v", peers)
		}
		return []dataplane.TCPSocket{{
			SrcIP: netip.MustParseAddr("fd00:10::5"), SrcPort: 41234,
			DstIP: netip.MustParseAddr("fd00:20::6"), DstPort: 29500,
		}}, nil
	}
	sess := &gangCutSession{mgr: mgr, st: st, pod: livePod.DeepCopy()}
	rolledBack, _, cutErr := sess.runAttempt(ctx, "spot", 0)
	if rolledBack || cutErr == nil || !strings.Contains(cutErr.Error(), "direct IPv6") {
		t.Fatalf("expected direct IPv6 cut decline, got rolledBack=%v err=%v", rolledBack, cutErr)
	}
	_ = waitForEventReason(t, kube, "default", gang.ReasonDirectPeerConnect)

	mgr.listDirectIPv6Fn = func(*dataplane.NetNS, map[netip.Addr]struct{}) ([]dataplane.TCPSocket, error) {
		return nil, errors.New("sockdiag failed")
	}
	if err := mgr.checkNoDirectIPv6PeerSockets(st.netns, dir, livePod); err == nil {
		t.Fatal("expected fail-closed error when IPv6 sockdiag fails")
	}

	dirNoV6 := &gang.Directive{Peers: map[string]gang.PeerEntry{"1": {IP: "10.116.1.6"}}}
	if err := mgr.checkNoDirectIPv6PeerSockets(st.netns, dirNoV6, livePod); err != nil {
		t.Fatalf("expected no check when peers have no IPv6, got %v", err)
	}
}

func TestGangSecurityFingerprintGateSHAAndRestoreClassification(t *testing.T) {
	base := t.TempDir()
	agent := &HibernautAgent{
		cfg:       &types.AgentConfig{Storage: types.StorageSpec{BasePath: base}, NodeName: "node-1"},
		clientset: k8sfake.NewSimpleClientset(),
		log:       logr.Discard(),
	}
	agent.gangMgr = &gangManager{agent: agent, podsRootFD: -1, pods: make(map[string]*gangPodState)}

	plainPod := &corev1.Pod{
		ObjectMeta: metav1.ObjectMeta{Name: "solo-0", Namespace: "default", UID: "u-solo"},
		Spec:       corev1.PodSpec{Containers: []corev1.Container{{Name: "trainer", Image: "img:1"}}},
	}
	gangPod := makeAgentTestGangPod("train-0")
	gangPod.UID = "u-g0"

	legacySingle := &types.CheckpointManifest{Artifact: types.ArtifactManifest{ContentUID: "snap-legacy", ContainerName: "trainer"}}
	if err := agent.verifyManifestSecurityFingerprint(plainPod, legacySingle); err != nil {
		t.Fatalf("expected legacy single-node manifest accepted, got %v", err)
	}
	if err := agent.verifyManifestSecurityFingerprint(gangPod, legacySingle); !isSecurityFingerprintMismatchError(err) {
		t.Fatalf("expected gang pod missing securityFingerprint rejected, got %v", err)
	}
	gangManifest := &types.CheckpointManifest{
		Artifact: types.ArtifactManifest{ContentUID: "snap-gang", ContainerName: "trainer"},
		Gang:     &types.GangManifest{ID: "g1", Gen: 1, VIPCIDR: "198.18.0.0/24", OwnVIP: "198.18.0.1"},
	}
	if err := agent.verifyManifestSecurityFingerprint(plainPod, gangManifest); !isSecurityFingerprintMismatchError(err) {
		t.Fatalf("expected gang manifest missing securityFingerprint rejected, got %v", err)
	}
	artDir, err := nsmount.ResolveArtifactPath(base, "snap-gang", "trainer")
	if err != nil {
		t.Fatalf("ResolveArtifactPath: %v", err)
	}
	if err := os.MkdirAll(artDir, 0o755); err != nil {
		t.Fatal(err)
	}
	if err := types.WriteManifest(artDir, gangManifest); err != nil {
		t.Fatal(err)
	}
	if _, err := agent.gangBeforeRestore(context.Background(), gangPod, "snap-gang", "trainer"); !isSecurityFingerprintMismatchError(err) {
		t.Fatalf("expected gangBeforeRestore to reject missing securityFingerprint, got %v", err)
	}
	gangManifest.SecurityFingerprint = workload.ComputePodSecurityFingerprint(&gangPod.Spec)
	if err := agent.verifyManifestSecurityFingerprint(gangPod, gangManifest); err != nil {
		t.Fatalf("expected matching securityFingerprint accepted, got %v", err)
	}

	// Empty localGateSHA must fail closed for GPU gang snapshot with GateSHA256.
	gm := &types.GangManifest{ID: "g1", Gen: 1, VIPCIDR: "198.18.0.0/24", GateSHA256: "abc123"}
	if err := validateGangManifestForRestore(gm, "", "g1", 1, "198.18.0.0/24", "", true, false, ""); err == nil {
		t.Fatal("expected empty localGateSHA rejected when GPU snapshot records GateSHA256")
	}
	if err := validateGangManifestForRestore(gm, "", "g1", 1, "198.18.0.0/24", "", true, false, "abc123"); err != nil {
		t.Fatalf("expected matching localGateSHA accepted, got %v", err)
	}

	secErr := &securityFingerprintMismatchError{snapshotID: "s1", sourceFP: "<missing>", targetFP: "deadbeef"}
	rtErr := &unsupportedRuntimeError{reason: "runsc"}
	cmpErr := &compat.IncompatibleError{}
	if !isGangNonRetryableRestoreError(secErr) || !isGangNonRetryableRestoreError(rtErr) || !isGangNonRetryableRestoreError(cmpErr) {
		t.Fatal("expected compat, securityFingerprint, and unsupported runtime errors to be non-retryable")
	}
	if isGangNonRetryableRestoreError(errors.New("transient netlink error")) || isGangNonRetryableRestoreError(errGangRestoreWaitTimeout) {
		t.Fatal("expected transient error and waitTimeout to remain retryable")
	}

	// Pure pre-open barrier exits leave preemptActive=false and countAttempt=false
	// so neither restoreAttempts nor restoreInterruptions is charged.
	for _, bErr := range []error{errGangRestoreWaitTimeout, errGangRestorePodTerminating, errGangClaimFenced} {
		p, sh, cnt, keep := agent.classifyGangPostRestoreFailure(context.Background(), gangPod, "trainer", false, bErr)
		if p || sh || cnt || keep {
			t.Fatalf("pure barrier err %v = (p=%v sh=%v cnt=%v keep=%v), want (false, false, false, false)", bErr, p, sh, cnt, keep)
		}
	}

	// Agent SIGTERM preserves agentShutdown=true and countAttempt=false (even with waitTimeout),
	// while securityFingerprint mismatch stays non-retryable (countAttempt=true).
	shutCtx, cancel := context.WithCancel(context.Background())
	cancel()
	agent.markProcessShuttingDown()
	p, sh, cnt, keep := agent.classifyGangPostRestoreFailure(shutCtx, gangPod, "trainer", false, errGangRestoreWaitTimeout)
	if p || !sh || cnt || keep {
		t.Fatalf("shutdown waitTimeout = (p=%v sh=%v cnt=%v keep=%v), want (false, true, false, false)", p, sh, cnt, keep)
	}
	p, sh, cnt, keep = agent.classifyGangPostRestoreFailure(shutCtx, gangPod, "trainer", false, secErr)
	if p || sh || !cnt || keep {
		t.Fatalf("shutdown secErr = (p=%v sh=%v cnt=%v keep=%v), want (false, false, true, false)", p, sh, cnt, keep)
	}
}

type countingRuntimeName struct {
	snapshotruntime.Runtime
	calls   atomic.Int32
	results []struct {
		name string
		err  error
	}
}

func (c *countingRuntimeName) ResolveContainerRuntimeName(_ context.Context, _ string) (string, error) {
	idx := int(c.calls.Add(1)) - 1
	if idx >= len(c.results) {
		last := c.results[len(c.results)-1]
		return last.name, last.err
	}
	return c.results[idx].name, c.results[idx].err
}

func TestRuntimeNameCacheEvictionAndBoundedRetries(t *testing.T) {
	wantBackoffs := []time.Duration{250 * time.Millisecond, 500 * time.Millisecond, 1000 * time.Millisecond}
	if !slices.Equal(runtimeInfoRetryBackoffs, wantBackoffs) {
		t.Fatalf("runtimeInfoRetryBackoffs = %v, want %v", runtimeInfoRetryBackoffs, wantBackoffs)
	}
	orig := runtimeInfoRetryBackoffs
	runtimeInfoRetryBackoffs = []time.Duration{time.Millisecond, time.Millisecond, time.Millisecond}
	t.Cleanup(func() { runtimeInfoRetryBackoffs = orig })

	ctx := context.Background()
	pod := &corev1.Pod{
		ObjectMeta: metav1.ObjectMeta{Name: "p0", Namespace: "default", UID: "u0"},
		Spec:       corev1.PodSpec{RuntimeClassName: ptr.To("custom-runc")},
		Status: corev1.PodStatus{
			ContainerStatuses: []corev1.ContainerStatus{{ContainerID: "containerd://cid-retry"}},
		},
	}
	// Succeeds on 4th attempt (1 initial + 3 retries), then hits cache with and without CRI scheme.
	rt := &countingRuntimeName{
		results: []struct {
			name string
			err  error
		}{
			{err: errors.New("busy 1")},
			{err: errors.New("busy 2")},
			{err: errors.New("busy 3")},
			{name: snapshotruntime.ExpectedContainerdRuntimeName},
		},
	}
	agent := &HibernautAgent{rt: rt, allowedRuntimeClasses: []string{"custom-runc"}, log: logr.Discard()}
	if err := agent.verifyContainerRuntimeAllowedWithErr(ctx, pod, "containerd://cid-retry", "restore"); err != nil {
		t.Fatalf("expected success on 3rd retry, got %v", err)
	}
	if got := rt.calls.Load(); got != 4 {
		t.Fatalf("calls = %d, want 4", got)
	}
	if err := agent.verifyContainerRuntimeAllowedWithErr(ctx, pod, "cid-retry", "capture"); err != nil {
		t.Fatalf("expected cached success, got %v", err)
	}
	if got := rt.calls.Load(); got != 4 {
		t.Fatalf("expected cache hit with stripped CRI scheme, calls = %d", got)
	}

	// Eviction on Pod delete (direct and tombstone) forces fresh lookup.
	agent.evictPodRuntimeNameCache(pod)
	if err := agent.verifyContainerRuntimeAllowedWithErr(ctx, pod, "containerd://cid-retry", "capture"); err != nil {
		t.Fatalf("post-evict lookup: %v", err)
	}
	if got := rt.calls.Load(); got != 5 {
		t.Fatalf("expected fresh lookup after eviction, calls = %d", got)
	}
	agent.evictPodRuntimeNameCache(cache.DeletedFinalStateUnknown{Key: "default/p0", Obj: pod})
	if err := agent.verifyContainerRuntimeAllowedWithErr(ctx, pod, "cid-retry", "capture"); err != nil {
		t.Fatalf("post-tombstone lookup: %v", err)
	}
	if got := rt.calls.Load(); got != 6 {
		t.Fatalf("expected fresh lookup after tombstone eviction, calls = %d", got)
	}

	// Permanent failure stops after 1 + 3 = 4 attempts and returns retryable (non-unsupportedRuntimeError).
	failRT := &countingRuntimeName{
		results: []struct {
			name string
			err  error
		}{{err: errors.New("containerd unavailable")}},
	}
	agent.rt = failRT
	err := agent.verifyContainerRuntimeAllowedWithErr(ctx, pod, "cid-fail", "restore")
	if err == nil || isUnsupportedRuntimeError(err) {
		t.Fatalf("expected retryable error on transient failure, got %v", err)
	}
	if got := failRT.calls.Load(); got != 4 {
		t.Fatalf("failRT calls = %d, want 4", got)
	}

	// Canceled context stops immediately without calling containerd.
	canceledCtx, cancel := context.WithCancel(ctx)
	cancel()
	failRT.calls.Store(0)
	if err := agent.verifyContainerRuntimeAllowedWithErr(canceledCtx, pod, "cid-cancel", "restore"); err == nil {
		t.Fatal("expected error on canceled context")
	}
	if got := failRT.calls.Load(); got != 0 {
		t.Fatalf("expected 0 calls on canceled context, got %d", got)
	}
}
