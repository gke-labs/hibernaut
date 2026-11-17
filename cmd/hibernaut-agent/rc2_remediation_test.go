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
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"net/url"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/go-logr/logr"
	"github.com/go-logr/logr/funcr"
	"golang.org/x/sys/unix"
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/runtime/schema"
	dynamicfake "k8s.io/client-go/dynamic/fake"
	k8sfake "k8s.io/client-go/kubernetes/fake"
	"k8s.io/utils/ptr"

	"github.com/GoogleCloudPlatform/gke-hibernaut/pkg/events"
	"github.com/GoogleCloudPlatform/gke-hibernaut/pkg/metrics"
	"github.com/GoogleCloudPlatform/gke-hibernaut/pkg/workload"
	"github.com/ai-dynamo/snapshot/agent/pkg/executor"
	snapshotruntime "github.com/ai-dynamo/snapshot/agent/pkg/runtime"
	"github.com/ai-dynamo/snapshot/agent/pkg/types"
	"github.com/ai-dynamo/snapshot/api/podcontract"
)

func TestRC2Bug1KubeletGraceAuditAndAdaptiveCaptureTimeout(t *testing.T) {
	ctx := context.Background()
	origCfgPath := hostKubeletConfigPath
	t.Cleanup(func() {
		hostKubeletConfigPath = origCfgPath
	})

	tmpDir := t.TempDir()
	cfgFile := filepath.Join(tmpDir, "kubelet-config.yaml")
	hostKubeletConfigPath = cfgFile

	// 1. Default GKE 30s / 15s (nonCrit = 15s): emits KubeletShutdownGraceTooShort event,
	// sets gauge insufficient=1, and uses 2s margin (13s) instead of clamping 7s up to 15s.
	defaultKubeletYAML := "apiVersion: kubelet.config.k8s.io/v1beta1\nkind: KubeletConfiguration\nshutdownGracePeriod: 30s\nshutdownGracePeriodCriticalPods: 15s\n"
	if err := os.WriteFile(cfgFile, []byte(defaultKubeletYAML), 0o644); err != nil {
		t.Fatal(err)
	}
	reg := metrics.NewRegistry(false)
	k8sClient := k8sfake.NewSimpleClientset()
	agent := &HibernautAgent{
		cfg:       &types.AgentConfig{NodeName: "gpu-spot-node-1"},
		nodeName:  "gpu-spot-node-1",
		clientset: k8sClient,
		metrics:   reg,
		log:       logr.Discard(),
	}
	t.Setenv("HIBERNAUT_AUTO_PATCH_KUBELET", "false")
	agent.ensureNodeKubeletGracefulShutdown(ctx)

	rendered := reg.RenderText()
	if !strings.Contains(rendered, "hibernaut_kubelet_noncritical_grace_seconds 15.00") ||
		!strings.Contains(rendered, "hibernaut_kubelet_grace_insufficient 1") {
		t.Fatalf("expected kubelet grace gauges (15.00, insufficient=1) in /metrics, got:\n%s", rendered)
	}
	evList, err := k8sClient.CoreV1().Events("").List(ctx, metav1.ListOptions{})
	if err != nil {
		t.Fatal(err)
	}
	foundWarn := false
	for _, ev := range evList.Items {
		if ev.Reason == events.ReasonKubeletShutdownGraceTooShort {
			foundWarn = true
			break
		}
	}
	if !foundWarn {
		t.Fatalf("expected %s Warning event on short kubelet grace", events.ReasonKubeletShutdownGraceTooShort)
	}

	pod := &corev1.Pod{ObjectMeta: metav1.ObjectMeta{Name: "trainer-0", Namespace: "default"}}
	got15 := agent.computeCaptureTimeout(pod, captureIntent{preemptedNode: "gpu-spot-node-1"}, "GCESpotPreemption")
	if got15 != 13*time.Second {
		t.Fatalf("expected 13s capture budget on 30s/15s kubelet config, got %s", got15)
	}

	// 2. 30s / 5s config (nonCrit = 25s): proportional 2s margin yields 23s (not 17s).
	grace25YAML := "apiVersion: kubelet.config.k8s.io/v1beta1\nkind: KubeletConfiguration\nshutdownGracePeriod: 30s\nshutdownGracePeriodCriticalPods: 5s\n"
	if err := os.WriteFile(cfgFile, []byte(grace25YAML), 0o644); err != nil {
		t.Fatal(err)
	}
	got25 := agent.computeCaptureTimeout(pod, captureIntent{preemptedNode: "gpu-spot-node-1"}, "GCESpotPreemption")
	if got25 != 23*time.Second {
		t.Fatalf("expected 23s capture budget on 30s/5s kubelet config, got %s", got25)
	}

	// 3. 120s / 5s system-config.yaml (nonCrit = 115s): 8s safety margin yields 107s and insufficient=0.
	grace115YAML := "apiVersion: kubelet.config.k8s.io/v1beta1\nkind: KubeletConfiguration\nshutdownGracePeriod: 120s\nshutdownGracePeriodCriticalPods: 5s\n"
	if err := os.WriteFile(cfgFile, []byte(grace115YAML), 0o644); err != nil {
		t.Fatal(err)
	}
	got115 := agent.computeCaptureTimeout(pod, captureIntent{preemptedNode: "gpu-spot-node-1"}, "GCESpotPreemption")
	if got115 != 107*time.Second {
		t.Fatalf("expected 107s capture budget on 120s/5s kubelet config, got %s", got115)
	}
	renderedAfter := reg.RenderText()
	if !strings.Contains(renderedAfter, "hibernaut_kubelet_noncritical_grace_seconds 115.00") ||
		!strings.Contains(renderedAfter, "hibernaut_kubelet_grace_insufficient 0") {
		t.Fatalf("expected kubelet grace gauges updated to 115.00 / insufficient=0, got:\n%s", renderedAfter)
	}
}

func TestRC2Bug2FixedPodIdentityColdRestartAdvancesToRunning(t *testing.T) {
	ctx := context.Background()
	scheme := runtime.NewScheme()
	dynClient := dynamicfake.NewSimpleDynamicClientWithCustomListKinds(scheme, map[schema.GroupVersionResource]string{
		hibernautGVR: "HibernautList",
	})

	// Simulate an opted-in StatefulSet pod recreated with the SAME fixed pod name ("trainer-g2-0")
	// after an earlier ColdRestart fallback left phase="Migrating (ColdRestart)".
	sm := &unstructured.Unstructured{
		Object: map[string]interface{}{
			"apiVersion": "hibernaut.gke.io/v1alpha1",
			"kind":       "Hibernaut",
			"metadata": map[string]interface{}{
				"name":      "sts-trainer-g2-0",
				"namespace": "default",
			},
			"spec": map[string]interface{}{
				"workloadKind": "StatefulSet",
				"workloadName": "trainer-g2",
			},
			"status": map[string]interface{}{
				"phase":       "Migrating (ColdRestart)",
				"activePod":   "trainer-g2-0",
				"currentNode": "",
				"targetNode":  "spot-node-b",
			},
		},
	}
	if _, err := dynClient.Resource(hibernautGVR).Namespace("default").Create(ctx, sm, metav1.CreateOptions{}); err != nil {
		t.Fatal(err)
	}

	isCtrl := true
	pod := &corev1.Pod{
		ObjectMeta: metav1.ObjectMeta{
			Name:      "trainer-g2-0",
			Namespace: "default",
			UID:       "uid-recreated-pod-0",
			Labels: map[string]string{
				workload.LabelEnabled:            "true",
				workload.LabelAllowStatefulSet:   "true",
				workload.LabelStatefulSetPodName: "trainer-g2-0",
			},
			OwnerReferences: []metav1.OwnerReference{{
				APIVersion: "apps/v1",
				Kind:       workload.KindStatefulSet,
				Name:       "trainer-g2",
				UID:        "uid-sts-g2",
				Controller: &isCtrl, BlockOwnerDeletion: &isCtrl,
			}},
		},
		Spec: corev1.PodSpec{
			NodeName:   "spot-node-b",
			Containers: []corev1.Container{{Name: "trainer", Image: "trainer:latest"}},
		},
		Status: corev1.PodStatus{Phase: corev1.PodRunning},
	}

	agent := &HibernautAgent{
		cfg:       &types.AgentConfig{NodeName: "spot-node-b"},
		nodeName:  "spot-node-b",
		clientset: k8sfake.NewSimpleClientset(pod),
		dynClient: dynClient,
		log:       logr.Discard(),
	}
	agent.ensureRunningStatus(ctx, pod)

	updated, err := dynClient.Resource(hibernautGVR).Namespace("default").Get(ctx, "sts-trainer-g2-0", metav1.GetOptions{})
	if err != nil {
		t.Fatal(err)
	}
	gotPhase, _, _ := unstructured.NestedString(updated.Object, "status", "phase")
	if gotPhase != "Running (ColdRestart)" {
		t.Fatalf("expected FixedPodIdentity StatefulSet phase to advance to Running (ColdRestart), got %q", gotPhase)
	}
	gotNode, _, _ := unstructured.NestedString(updated.Object, "status", "currentNode")
	if gotNode != "spot-node-b" {
		t.Fatalf("expected currentNode=spot-node-b, got %q", gotNode)
	}
}

func TestRC2Bug3AutoScalesMultiTiBRestoreBudget(t *testing.T) {
	ctx := context.Background()
	gcsClient, st := newFakeAgentGCS(t, "test-bkt", "hibernaut")
	snap3TiB := workload.FormatShardedSnapshotID("a4-pod", time.Unix(1790300000, 0))
	seedAgentCommittedSnapshot(t, gcsClient, "default", snap3TiB, "trainer", 1024)

	// Rewrite gcs-index.json metadata to report 3.01 TiB (3,083 GiB) without allocating 3 TiB in RAM.
	const bytes301TiB = int64(3083) * 1024 * 1024 * 1024
	idx, err := gcsClient.WithNamespace("default").VerifySnapshotCommitted(ctx, snap3TiB, "trainer")
	if err != nil {
		t.Fatalf("VerifySnapshotCommitted: %v", err)
	}
	idx.TotalBytes = bytes301TiB
	rawIdx, err := json.Marshal(idx)
	if err != nil {
		t.Fatal(err)
	}
	var idxObjName string
	st.mu.RLock()
	for k := range st.buckets["test-bkt"] {
		if strings.HasSuffix(k, "/gcs-index.json") {
			idxObjName = k
			break
		}
	}
	st.mu.RUnlock()
	if idxObjName == "" {
		t.Fatal("failed to locate gcs-index.json in fake GCS bucket")
	}
	resp, err := http.Post(gcsClient.BaseURL+"/upload/storage/v1/b/test-bkt/o?uploadType=media&name="+url.QueryEscape(idxObjName), "application/json", bytes.NewReader(rawIdx))
	if err != nil {
		t.Fatal(err)
	}
	_ = resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("unexpected upload status %d", resp.StatusCode)
	}

	agent := &HibernautAgent{
		cfg:         &types.AgentConfig{Restore: types.RestoreSpec{RestoreTimeoutSeconds: 300}},
		gcsClient:   gcsClient,
		localBucket: "test-bkt",
		log:         logr.Discard(),
	}
	pod := &corev1.Pod{ObjectMeta: metav1.ObjectMeta{Name: "a4-pod", Namespace: "default"}}

	t.Setenv("HIBERNAUT_RESTORE_TIMEOUT_SECONDS", "300")
	t.Setenv("HIBERNAUT_DOWNLOAD_MIN_MBPS", "")
	t.Setenv("HIBERNAUT_RESTORE_TIMEOUT_STRICT", "")

	got := agent.computeRestoreDownloadTimeout(ctx, pod, "test-bkt", snap3TiB, "trainer")
	if got < 950*time.Second || got > 1800*time.Second {
		t.Fatalf("expected auto-scaled 3.01 TiB restore budget in [950s, 1800s], got %s", got)
	}

	// Strict mode disables auto-scaling and honors exact configured timeout.
	t.Setenv("HIBERNAUT_RESTORE_TIMEOUT_STRICT", "true")
	gotStrict := agent.computeRestoreDownloadTimeout(ctx, pod, "test-bkt", snap3TiB, "trainer")
	if gotStrict != 300*time.Second {
		t.Fatalf("expected strict restore timeout = 300s, got %s", gotStrict)
	}
}

func TestRC8AgentDefenseInDepthSlurmAndPrivilegedRefusal(t *testing.T) {
	ctx := context.Background()
	origCheckpointFn := checkpointExecutorFn
	origRestoreFn := restoreExecutorFn
	origStartInhibit := startShutdownInhibitorFn
	t.Cleanup(func() {
		checkpointExecutorFn = origCheckpointFn
		restoreExecutorFn = origRestoreFn
		startShutdownInhibitorFn = origStartInhibit
	})

	var captureCalls atomic.Int32
	var restoreCalls atomic.Int32
	var inhibitCalls atomic.Int32
	checkpointExecutorFn = func(context.Context, snapshotruntime.Runtime, logr.Logger, executor.CheckpointRequest, *types.AgentConfig) error {
		captureCalls.Add(1)
		return nil
	}
	restoreExecutorFn = func(context.Context, snapshotruntime.Runtime, logr.Logger, executor.RestoreRequest, executor.RestoreMounter) (executor.RestoreResult, error) {
		restoreCalls.Add(1)
		return executor.RestoreResult{}, fmt.Errorf("unexpected restore execution")
	}
	startShutdownInhibitorFn = func(inhibitCtx context.Context) <-chan struct{} {
		inhibitCalls.Add(1)
		done := make(chan struct{})
		close(done)
		return done
	}

	var logMu sync.Mutex
	var logLines []string
	testLogger := funcr.New(func(prefix, args string) {
		logMu.Lock()
		logLines = append(logLines, prefix+" "+args)
		logMu.Unlock()
	}, funcr.Options{})

	slurmPod := &corev1.Pod{
		ObjectMeta: metav1.ObjectMeta{
			Name:      "slurm-worker-0",
			Namespace: "slurm",
			UID:       "uid-slurm-worker-0",
			Labels: map[string]string{
				workload.LabelEnabled: "true",
			},
			Annotations: map[string]string{
				annRestoreFrom: "01aa-slurm-snap",
			},
			OwnerReferences: []metav1.OwnerReference{{
				APIVersion: "slinky.slurm.net/v1alpha1",
				Kind:       "NodeSet",
				Name:       "slurm-worker",
				UID:        "uid-nodeset-1",
				Controller: ptr.To(true), BlockOwnerDeletion: ptr.To(true),
			}},
		},
		Spec: corev1.PodSpec{
			NodeName:   "gpu-node-1",
			Containers: []corev1.Container{{Name: "slurmd", Image: "slurmd:latest"}},
		},
		Status: corev1.PodStatus{
			Phase:             corev1.PodRunning,
			ContainerStatuses: []corev1.ContainerStatus{{Name: "slurmd", ContainerID: "containerd://ctr-slurm-0"}},
		},
	}

	privPod := &corev1.Pod{
		ObjectMeta: metav1.ObjectMeta{
			Name:      "priv-trainer-0",
			Namespace: "default",
			UID:       "uid-priv-trainer-0",
			Labels: map[string]string{
				workload.LabelEnabled:          "true",
				"batch.kubernetes.io/job-name": "priv-job",
			},
			Annotations: map[string]string{
				annRestoreFrom: "01aa-priv-snap",
			},
		},
		Spec: corev1.PodSpec{
			NodeName: "gpu-node-1",
			InitContainers: []corev1.Container{{
				Name:            "priv-init",
				SecurityContext: &corev1.SecurityContext{Privileged: ptr.To(true)},
			}},
			Containers: []corev1.Container{{Name: "trainer", Image: "trainer:latest"}},
		},
		Status: corev1.PodStatus{
			Phase:             corev1.PodRunning,
			ContainerStatuses: []corev1.ContainerStatus{{Name: "trainer", ContainerID: "containerd://ctr-priv-0"}},
		},
	}

	listKinds := map[schema.GroupVersionResource]string{
		hibernautGVR: "HibernautList",
	}
	agent := &HibernautAgent{
		cfg:                    &types.AgentConfig{NodeName: "gpu-node-1", Storage: types.StorageSpec{BasePath: t.TempDir()}},
		nodeName:               "gpu-node-1",
		rt:                     &fakeTestRuntime{pid: 5100},
		clientset:              k8sfake.NewSimpleClientset(slurmPod, privPod),
		dynClient:              dynamicfake.NewSimpleDynamicClientWithCustomListKinds(runtime.NewScheme(), listKinds),
		log:                    testLogger,
		activeCaptures:         make(map[string]chan struct{}),
		activeCaptureSnapshots: make(map[string]int),
		capturedPods:           make(map[string]bool),
		activeRestores:         make(map[string]bool),
		restoredPods:           make(map[string]bool),
	}

	agent.reconcileNode(ctx)
	if intent := agent.classifyCaptureIntent(ctx, slurmPod, "GCESpotPreemption"); intent.shouldCapture {
		t.Fatalf("expected Slurm pod captureIntent refused, got %+v", intent)
	}
	if intent := agent.classifyCaptureIntent(ctx, privPod, "GCESpotPreemption"); intent.shouldCapture {
		t.Fatalf("expected privileged pod captureIntent refused, got %+v", intent)
	}
	agent.capturePodOnce(ctx, slurmPod, "GCESpotPreemption")
	agent.capturePodOnce(ctx, privPod, "GCESpotPreemption")
	agent.restorePodOnce(ctx, slurmPod, "slurmd")
	agent.restorePodOnce(ctx, privPod, "trainer")

	if captureCalls.Load() != 0 || restoreCalls.Load() != 0 || inhibitCalls.Load() != 0 {
		t.Fatalf("expected zero capture/restore/inhibitor actions for unsupported pods, got capture=%d restore=%d inhibit=%d",
			captureCalls.Load(), restoreCalls.Load(), inhibitCalls.Load())
	}

	logMu.Lock()
	joinedLogs := strings.Join(logLines, "\n")
	logMu.Unlock()
	if !strings.Contains(joinedLogs, "agent performs no Slurm action") {
		t.Fatalf("expected defense-in-depth Slurm refusal log message, got:\n%s", joinedLogs)
	}
	if !strings.Contains(joinedLogs, "Skipping unsupported privileged container pod in defense-in-depth preflight") {
		t.Fatalf("expected defense-in-depth privileged refusal log message, got:\n%s", joinedLogs)
	}
}

func TestRC8RegularSentinelExistsHardening(t *testing.T) {
	ctx := context.Background()
	origKubeletDir := hostKubeletPodsDir
	origAltKubeletDir := altHostKubeletPodsDir
	origProcRoot := agentProcRootPath
	t.Cleanup(func() {
		hostKubeletPodsDir = origKubeletDir
		altHostKubeletPodsDir = origAltKubeletDir
		agentProcRootPath = origProcRoot
	})

	tmpDir := t.TempDir()
	hostKubeletPodsDir = tmpDir
	altHostKubeletPodsDir = ""
	agentProcRootPath = filepath.Join(tmpDir, "empty-proc")

	// 1. Missing path -> false.
	if regularSentinelExists(filepath.Join(tmpDir, "missing")) {
		t.Fatal("expected missing path to return false")
	}

	// 2. Directory -> false.
	dirPath := filepath.Join(tmpDir, "sentinel-dir")
	if err := os.MkdirAll(dirPath, 0o755); err != nil {
		t.Fatal(err)
	}
	if regularSentinelExists(dirPath) {
		t.Fatal("expected directory to be rejected by regularSentinelExists")
	}

	// 3. Regular file -> true, and symlink to regular file -> false (O_NOFOLLOW).
	regPath := filepath.Join(tmpDir, "regular-sentinel")
	if err := os.WriteFile(regPath, []byte("PID=123\n"), 0o644); err != nil {
		t.Fatal(err)
	}
	if !regularSentinelExists(regPath) {
		t.Fatal("expected regular file to pass regularSentinelExists")
	}
	symPath := filepath.Join(tmpDir, "symlink-sentinel")
	if err := os.Symlink(regPath, symPath); err != nil {
		t.Fatal(err)
	}
	if regularSentinelExists(symPath) {
		t.Fatal("expected symlink sentinel to be rejected via O_NOFOLLOW")
	}

	// 4. Named pipe (FIFO) with no writer -> returns false immediately without blocking (O_NONBLOCK + IsRegular).
	fifoPath := filepath.Join(tmpDir, "fifo-sentinel")
	if err := unix.Mkfifo(fifoPath, 0o600); err != nil {
		t.Fatalf("mkfifo: %v", err)
	}
	doneCh := make(chan bool, 1)
	go func() {
		doneCh <- regularSentinelExists(fifoPath)
	}()
	select {
	case got := <-doneCh:
		if got {
			t.Fatal("expected FIFO sentinel to be rejected by Mode().IsRegular()")
		}
	case <-time.After(2 * time.Second):
		t.Fatal("regularSentinelExists blocked on FIFO without O_NONBLOCK")
	}

	// 5. End-to-end checkPodAlreadyRestored rejects symlink sentinel and accepts regular sentinel.
	pod := &corev1.Pod{
		ObjectMeta: metav1.ObjectMeta{
			Name:        "sentinel-pod-0",
			Namespace:   "default",
			UID:         "uid-sentinel-pod-0",
			Labels:      map[string]string{workload.LabelEnabled: "true"},
			Annotations: map[string]string{workload.AnnotationWorkloadKey: "sentinel-wk", annRestoreFrom: "01aa-snap"},
		},
		Spec: corev1.PodSpec{
			Containers: []corev1.Container{{
				Name:    "trainer",
				Command: []string{"/hibernaut/bin/snapshot-restore-proxy", "--", "python", "train.py"},
			}},
		},
	}
	ctrlDir := filepath.Join(tmpDir, string(pod.UID), "volumes/kubernetes.io~empty-dir", podcontract.SnapshotControlVolumeName)
	if err := os.MkdirAll(ctrlDir, 0o755); err != nil {
		t.Fatal(err)
	}
	sentinelFile := filepath.Join(ctrlDir, podcontract.RestoreCompleteFile)
	if err := os.Symlink(regPath, sentinelFile); err != nil {
		t.Fatal(err)
	}

	listKinds := map[schema.GroupVersionResource]string{hibernautGVR: "HibernautList"}
	agent := &HibernautAgent{
		dynClient: dynamicfake.NewSimpleDynamicClientWithCustomListKinds(runtime.NewScheme(), listKinds),
		log:       logr.Discard(),
	}
	if already, err := agent.checkPodAlreadyRestored(ctx, pod); err != nil || already {
		t.Fatalf("expected symlink restore-complete sentinel to be rejected, got (%v, %v)", already, err)
	}
	if err := os.Remove(sentinelFile); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(sentinelFile, []byte("PID=456\n"), 0o644); err != nil {
		t.Fatal(err)
	}
	if already, err := agent.checkPodAlreadyRestored(ctx, pod); err != nil || !already {
		t.Fatalf("expected regular restore-complete sentinel to be accepted, got (%v, %v)", already, err)
	}
}

func TestRC8CgroupFreezeSelfAndAncestorProtection(t *testing.T) {
	ctx := context.Background()
	origCgRoot := hostCgroupRootPath
	origSelfCg := agentSelfCgroupFilePath
	origResolveCg := resolveCgroupRootFromHostPIDFn
	origReadST := readHostPIDStartTimeFn
	origSigkill := sigkillHostPIDFn
	origProcRoot := agentProcRootPath
	t.Cleanup(func() {
		hostCgroupRootPath = origCgRoot
		agentSelfCgroupFilePath = origSelfCg
		resolveCgroupRootFromHostPIDFn = origResolveCg
		readHostPIDStartTimeFn = origReadST
		sigkillHostPIDFn = origSigkill
		agentProcRootPath = origProcRoot
	})

	cgRoot := t.TempDir()
	procRoot := t.TempDir()
	hostCgroupRootPath = cgRoot
	agentProcRootPath = procRoot

	selfCgRel := "kubepods.slice/kubepods-besteffort.slice/kubepods-besteffort-pod999.slice/cri-containerd-agent.scope"
	selfCgFile := filepath.Join(t.TempDir(), "self-cgroup")
	if err := os.WriteFile(selfCgFile, []byte("0::/"+selfCgRel+"\n"), 0o644); err != nil {
		t.Fatal(err)
	}
	agentSelfCgroupFilePath = selfCgFile

	rejectedCases := []string{
		"",
		"/",
		"   ///   ",
		".",
		"kubepods.slice/../etc",
		"kubepods.slice",
		"kubepods.slice/kubepods-besteffort.slice",
		"kubepods.slice/kubepods-besteffort.slice/kubepods-besteffort-pod999.slice",
		selfCgRel,
		"/" + selfCgRel,
	}
	for _, bad := range rejectedCases {
		if isSafeTargetContainerCgroup(bad) {
			t.Fatalf("expected isSafeTargetContainerCgroup(%q) = false", bad)
		}
	}

	siblingCgRel := "kubepods.slice/kubepods-burstable.slice/kubepods-burstable-pod111.slice/cri-containerd-trainer.scope"
	if !isSafeTargetContainerCgroup(siblingCgRel) {
		t.Fatalf("expected sibling workload cgroup %q to be accepted", siblingCgRel)
	}

	// Seed freeze files at root, ancestor, self, and sibling cgroups.
	for _, rel := range []string{"", "kubepods.slice", selfCgRel, siblingCgRel} {
		dir := filepath.Join(cgRoot, rel)
		if err := os.MkdirAll(dir, 0o755); err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(filepath.Join(dir, "cgroup.freeze"), []byte("1\n"), 0o644); err != nil {
			t.Fatal(err)
		}
	}

	sigkillHostPIDFn = func(int) error { return nil }
	readHostPIDStartTimeFn = func(int) (uint64, bool) { return 4242, true }

	// 1. forceKillUnsafeCheckpointedContainer refuses ancestor and self cgroups without touching cgroup.freeze.
	var currentCg string
	resolveCgroupRootFromHostPIDFn = func(int) (string, error) { return currentCg, nil }
	agent := &HibernautAgent{
		rt:  &fakeTestRuntime{pid: 6200},
		log: logr.Discard(),
	}
	for _, unsafeRel := range []string{"/", "kubepods.slice", selfCgRel} {
		currentCg = unsafeRel
		agent.forceKillUnsafeCheckpointedContainer(ctx, &corev1.Pod{ObjectMeta: metav1.ObjectMeta{Name: "p-unsafe"}}, "containerd://ctr-unsafe", fmt.Errorf("dump failed"))
	}
	for _, protectedRel := range []string{"", "kubepods.slice", selfCgRel} {
		raw, err := os.ReadFile(filepath.Join(cgRoot, protectedRel, "cgroup.freeze"))
		if err != nil {
			t.Fatal(err)
		}
		if string(raw) != "1\n" {
			t.Fatalf("protected cgroup %q cgroup.freeze was modified by forceKillUnsafeCheckpointedContainer: %q", protectedRel, string(raw))
		}
	}

	// 2. terminateStoppedCheckpointedContainer refuses self/ancestor cgroup even if PID/containerID matched,
	//    while unfreezing and killing a valid sibling workload container cgroup.
	if err := os.MkdirAll(filepath.Join(procRoot, "6200"), 0o755); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(procRoot, "6200", "cgroup"), []byte("0::/"+selfCgRel+"\n"), 0o644); err != nil {
		t.Fatal(err)
	}
	currentCg = selfCgRel
	agent.terminateStoppedCheckpointedContainer(ctx, &corev1.Pod{ObjectMeta: metav1.ObjectMeta{Name: "p-self"}}, "containerd://agent", []capturedHostPID{{
		pid:       6200,
		startTime: 4242,
		cgroupRel: selfCgRel,
		isInit:    true,
	}}, "post_commit")
	if raw, _ := os.ReadFile(filepath.Join(cgRoot, selfCgRel, "cgroup.freeze")); string(raw) != "1\n" {
		t.Fatalf("self cgroup.freeze was modified by terminateStoppedCheckpointedContainer: %q", string(raw))
	}
	if _, statErr := os.Stat(filepath.Join(cgRoot, selfCgRel, "cgroup.kill")); !os.IsNotExist(statErr) {
		t.Fatal("self cgroup.kill must never be written")
	}

	// Valid sibling container cgroup IS unfrozen and killed cleanly.
	if err := os.WriteFile(filepath.Join(procRoot, "6200", "cgroup"), []byte("0::/"+siblingCgRel+"\n"), 0o644); err != nil {
		t.Fatal(err)
	}
	currentCg = siblingCgRel
	agent.terminateStoppedCheckpointedContainer(ctx, &corev1.Pod{ObjectMeta: metav1.ObjectMeta{Name: "p-sibling"}}, "containerd://trainer", []capturedHostPID{{
		pid:       6200,
		startTime: 4242,
		cgroupRel: siblingCgRel,
		isInit:    true,
	}}, "post_commit")
	if raw, _ := os.ReadFile(filepath.Join(cgRoot, siblingCgRel, "cgroup.freeze")); string(raw) != "0" {
		t.Fatalf("expected sibling cgroup.freeze unfrozen to 0, got %q", string(raw))
	}
	if raw, _ := os.ReadFile(filepath.Join(cgRoot, siblingCgRel, "cgroup.kill")); string(raw) != "1" {
		t.Fatalf("expected sibling cgroup.kill set to 1, got %q", string(raw))
	}
}
