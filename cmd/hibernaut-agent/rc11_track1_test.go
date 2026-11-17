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
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"net/url"
	"os"
	"path/filepath"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/go-logr/logr"
	batchv1 "k8s.io/api/batch/v1"
	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/api/resource"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/runtime/schema"
	k8stypes "k8s.io/apimachinery/pkg/types"
	dynamicfake "k8s.io/client-go/dynamic/fake"
	"k8s.io/client-go/kubernetes"
	k8sfake "k8s.io/client-go/kubernetes/fake"
	"k8s.io/client-go/rest"
	k8stesting "k8s.io/client-go/testing"
	"k8s.io/utils/ptr"

	"github.com/GoogleCloudPlatform/gke-hibernaut/pkg/events"
	"github.com/GoogleCloudPlatform/gke-hibernaut/pkg/gcsstore"
	"github.com/GoogleCloudPlatform/gke-hibernaut/pkg/internalauth"
	"github.com/GoogleCloudPlatform/gke-hibernaut/pkg/workload"
	"github.com/ai-dynamo/snapshot/agent/pkg/cuda"
	"github.com/ai-dynamo/snapshot/agent/pkg/executor"
	snapshotruntime "github.com/ai-dynamo/snapshot/agent/pkg/runtime"
	"github.com/ai-dynamo/snapshot/agent/pkg/types"
	"github.com/ai-dynamo/snapshot/api/compat"
	"github.com/ai-dynamo/snapshot/api/podcontract"
)

func countPodEventsByReason(t *testing.T, k8sClient *k8sfake.Clientset, ns, podName, reason string) int {
	t.Helper()
	evList, err := k8sClient.CoreV1().Events(ns).List(context.Background(), metav1.ListOptions{})
	if err != nil {
		t.Fatalf("list events in %q: %v", ns, err)
	}
	n := 0
	for _, ev := range evList.Items {
		if ev.Reason == reason && ev.InvolvedObject.Kind == "Pod" && ev.InvolvedObject.Name == podName {
			n++
		}
	}
	return n
}

func TestRC10SEC2AgentPodRequiresSecurityBypassRefusal(t *testing.T) {
	k8sClient := k8sfake.NewSimpleClientset()
	agent := &HibernautAgent{
		cfg:       &types.AgentConfig{NodeName: "node-sec2"},
		nodeName:  "node-sec2",
		clientset: k8sClient,
		log:       logr.Discard(),
	}

	unmasked := corev1.UnmaskedProcMount
	makeBasePod := func(name, uid string) *corev1.Pod {
		return &corev1.Pod{
			ObjectMeta: metav1.ObjectMeta{
				Name:      name,
				Namespace: "default",
				UID:       k8stypes.UID(uid),
				Labels:    map[string]string{workload.LabelEnabled: "true"},
			},
			Spec: corev1.PodSpec{
				NodeName: "node-sec2",
				Containers: []corev1.Container{{
					Name:  "trainer",
					Image: "pytorch:2.5",
					Resources: corev1.ResourceRequirements{
						Limits: corev1.ResourceList{"nvidia.com/gpu": resource.MustParse("1")},
					},
				}},
			},
		}
	}

	// Supported: readOnlyRootFilesystem=true + harmless /etc/localtime & /etc/ssl/certs mounts.
	roSupported := makeBasePod("pod-ro-ok", "uid-ro-ok")
	roSupported.Spec.Containers[0].SecurityContext = &corev1.SecurityContext{
		ReadOnlyRootFilesystem: ptr.To(true),
	}
	roSupported.Spec.Containers[0].VolumeMounts = []corev1.VolumeMount{
		{Name: "tz", MountPath: "/etc/localtime", ReadOnly: true},
		{Name: "certs", MountPath: "/etc/ssl/certs", ReadOnly: true},
	}
	if isUnsupportedAgentPod(roSupported) || agent.refuseUnsupportedAgentPod(roSupported, "reconcile") {
		t.Fatal("expected single-container readOnlyRootFilesystem GPU pod with harmless /etc/localtime mount to be allowed")
	}

	refusalCases := []struct {
		name   string
		mutate func(*corev1.Pod)
	}{
		{
			name: "shareProcessNamespace",
			mutate: func(p *corev1.Pod) {
				p.Spec.ShareProcessNamespace = ptr.To(true)
			},
		},
		{
			name: "volumeMount_/etc",
			mutate: func(p *corev1.Pod) {
				p.Spec.Containers[0].VolumeMounts = []corev1.VolumeMount{{Name: "etc-vol", MountPath: "/etc"}}
			},
		},
		{
			name: "volumeMount_/etc/ld.so.preload",
			mutate: func(p *corev1.Pod) {
				p.Spec.Containers[0].VolumeMounts = []corev1.VolumeMount{{Name: "ld-vol", MountPath: "/etc/ld.so.preload"}}
			},
		},
		{
			name: "elevated_CAP_SYS_ADMIN",
			mutate: func(p *corev1.Pod) {
				p.Spec.Containers[0].SecurityContext = &corev1.SecurityContext{
					Capabilities: &corev1.Capabilities{Add: []corev1.Capability{"SYS_ADMIN"}},
				}
			},
		},
		{
			name: "procMount_Unmasked",
			mutate: func(p *corev1.Pod) {
				p.Spec.Containers[0].SecurityContext = &corev1.SecurityContext{ProcMount: &unmasked}
			},
		},
		{
			name: "hostPath_volume",
			mutate: func(p *corev1.Pod) {
				p.Spec.Volumes = []corev1.Volume{{
					Name:         "hp",
					VolumeSource: corev1.VolumeSource{HostPath: &corev1.HostPathVolumeSource{Path: "/var/lib/data"}},
				}}
			},
		},
	}

	for i, tc := range refusalCases {
		t.Run(tc.name, func(t *testing.T) {
			pod := makeBasePod(fmt.Sprintf("pod-bad-%d", i), fmt.Sprintf("uid-bad-%d", i))
			tc.mutate(pod)
			if !isUnsupportedAgentPod(pod) {
				t.Fatalf("isUnsupportedAgentPod(%s) = false, want true", tc.name)
			}
			before := countPodEventsByReason(t, k8sClient, "default", pod.Name, events.ReasonUnsupportedWorkload)
			if !agent.refuseUnsupportedAgentPod(pod, "reconcile") {
				t.Fatalf("refuseUnsupportedAgentPod(%s) = false, want true", tc.name)
			}
			// Second call for the same pod is rate-limited to 1 Warning Event.
			_ = agent.refuseUnsupportedAgentPod(pod, "capture-preflight")
			after := countPodEventsByReason(t, k8sClient, "default", pod.Name, events.ReasonUnsupportedWorkload)
			if after-before != 1 {
				t.Fatalf("expected exactly 1 rate-limited UnsupportedWorkload Warning Event for %s, got delta=%d", tc.name, after-before)
			}
		})
	}
}

func TestRC10SEC4HostSidePostCRIUCgroupKillBackstop(t *testing.T) {
	origCgRoot := hostCgroupRootPath
	origResolveCg := resolveCgroupRootFromHostPIDFn
	t.Cleanup(func() {
		hostCgroupRootPath = origCgRoot
		resolveCgroupRootFromHostPIDFn = origResolveCg
	})

	cgBase := filepath.Join(t.TempDir(), "host-cgroup")
	hostCgroupRootPath = cgBase

	const leafRel = "/kubepods.slice/kubepods-burstable.slice/kubepods-burstable-podabc.slice/cri-containerd-target.scope"
	leafDir := filepath.Join(cgBase, leafRel)
	rootKill := filepath.Join(cgBase, "cgroup.kill")
	podSliceKill := filepath.Join(cgBase, "kubepods.slice/kubepods-burstable.slice/kubepods-burstable-podabc.slice/cgroup.kill")
	leafKill := filepath.Join(leafDir, "cgroup.kill")
	if err := os.MkdirAll(leafDir, 0o755); err != nil {
		t.Fatal(err)
	}
	for _, p := range []string{rootKill, podSliceKill, leafKill} {
		if err := os.WriteFile(p, []byte("0"), 0o644); err != nil {
			t.Fatal(err)
		}
	}

	currentCgRel := leafRel
	resolveCgroupRootFromHostPIDFn = func(pid int) (string, error) {
		if pid != 4100 {
			return "", fmt.Errorf("unexpected pid %d", pid)
		}
		return currentCgRel, nil
	}

	agent := &HibernautAgent{
		rt:  &fakeTestRuntime{pid: 4100},
		log: logr.Discard(),
	}
	pod := &corev1.Pod{
		ObjectMeta: metav1.ObjectMeta{
			Name:      "pod-sec4",
			Namespace: "default",
			Annotations: map[string]string{
				// Production code MUST ignore pod annotations for cgroup paths.
				"hibernaut.gke.io/test-cgroup-relpath": "/",
			},
		},
	}

	// Non-security error must NOT trigger cgroup.kill backstop.
	if err := agent.enforcePostCRIUCgroupKillBackstop(context.Background(), pod, "cid-1", errors.New("network timeout")); err != nil {
		t.Fatalf("unexpected error on non-post-CRIU error: %v", err)
	}
	if b, _ := os.ReadFile(leafKill); string(b) != "0" {
		t.Fatalf("leaf cgroup.kill modified on non-post-CRIU error: %q", string(b))
	}

	// Parent slice path must be refused without touching any cgroup.kill file!
	currentCgRel = "/kubepods.slice/kubepods-burstable.slice/kubepods-burstable-podabc.slice"
	secErr := fmt.Errorf("%s: /proc/sys detach failed", executor.PostCRIUSecurityFailureMarker)
	if err := agent.enforcePostCRIUCgroupKillBackstop(context.Background(), pod, "cid-1", secErr); !errors.Is(err, snapshotruntime.ErrRefuseContainerCgroupKill) {
		t.Fatalf("expected ErrRefuseContainerCgroupKill on parent pod slice, got %v", err)
	}
	if b, _ := os.ReadFile(podSliceKill); string(b) != "0" {
		t.Fatalf("pod slice cgroup.kill was modified: %q", string(b))
	}

	// Valid container leaf cgroup resolved from hostPID receives "1" on PostCRIUSecurityFailureMarker!
	currentCgRel = leafRel
	if err := agent.enforcePostCRIUCgroupKillBackstop(context.Background(), pod, "cid-1", secErr); err != nil {
		t.Fatalf("enforcePostCRIUCgroupKillBackstop failed: %v", err)
	}
	if b, _ := os.ReadFile(leafKill); string(b) != "1" {
		t.Fatalf("leaf cgroup.kill = %q, want \"1\"", string(b))
	}
	if b, _ := os.ReadFile(rootKill); string(b) != "0" {
		t.Fatalf("root cgroup.kill was modified: %q", string(b))
	}
}

func sha256HexBytes(b []byte) string {
	sum := sha256.Sum256(b)
	return hex.EncodeToString(sum[:])
}

func TestRC10RT1PreflightCuInterposeMismatchFastColdRestartAndProactiveSkewWarning(t *testing.T) {
	ctx := context.Background()
	origProcRoot := agentProcRootPath
	origMeminfo := hostProcMeminfoPath
	origArchFn := hostCPUArchFn
	origFeatFn := readHostCPUFeaturesFn
	origBundleDir := agentCuInterposeBundleDir
	origSkewPIDFn := resolvePodHostPIDForSkewFn
	t.Cleanup(func() {
		agentProcRootPath = origProcRoot
		hostProcMeminfoPath = origMeminfo
		hostCPUArchFn = origArchFn
		readHostCPUFeaturesFn = origFeatFn
		agentCuInterposeBundleDir = origBundleDir
		resolvePodHostPIDForSkewFn = origSkewPIDFn
	})

	procRoot := t.TempDir()
	agentProcRootPath = procRoot
	writeFakeHostNVIDIAInventory(t, procRoot, "580.82", "NVIDIA H100 80GB HBM3", 1, 0)

	meminfoFile := filepath.Join(t.TempDir(), "meminfo")
	hostProcMeminfoPath = meminfoFile
	_ = os.WriteFile(meminfoFile, []byte("MemTotal:       134217728 kB\nMemAvailable:   100663296 kB\n"), 0o644)
	hostCPUArchFn = func() string { return "amd64" }
	readHostCPUFeaturesFn = func() []string { return []string{"sse2", "avx2"} }

	// Local upgraded agent CuInterpose bundle v2:
	localBundle := t.TempDir()
	agentCuInterposeBundleDir = localBundle
	v2Frontend := []byte("libcuinterpose-v2-bytes")
	v2Core := []byte("libcuinterpose-core-v2-bytes")
	if err := os.WriteFile(filepath.Join(localBundle, types.CuInterposeFrontend), v2Frontend, 0o644); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(localBundle, types.CuInterposeCore), v2Core, 0o644); err != nil {
		t.Fatal(err)
	}

	// Old checkpoint captured with CuInterpose v1 hashes:
	v1Frontend := []byte("libcuinterpose-v1-old")
	v1Core := []byte("libcuinterpose-core-v1-old")
	v1FrontHash := sha256HexBytes(v1Frontend)
	v1CoreHash := sha256HexBytes(v1Core)

	hmacKey := []byte("rc10-rt1-manifest-hmac-key-32b!!")
	baseGCS, _ := newFakeAgentGCS(t, "test-bkt", "hibernaut")
	baseGCS.ManifestHMACKey = hmacKey
	baseGCS.RequireSignedManifests = true

	var chunkGETs atomic.Int64
	backendURL, _ := url.Parse(baseGCS.BaseURL)
	proxySrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Method == http.MethodGet && r.URL.Query().Get("alt") == "media" {
			unesc, _ := url.PathUnescape(r.URL.Path)
			if strings.Contains(unesc, "/chunks/") || strings.Contains(unesc, ".chunk.") {
				chunkGETs.Add(1)
			}
		}
		outURL := *r.URL
		outURL.Scheme = backendURL.Scheme
		outURL.Host = backendURL.Host
		req, _ := http.NewRequestWithContext(r.Context(), r.Method, outURL.String(), r.Body)
		req.Header = r.Header.Clone()
		resp, err := http.DefaultClient.Do(req)
		if err != nil {
			http.Error(w, err.Error(), http.StatusBadGateway)
			return
		}
		defer resp.Body.Close()
		for k, vals := range resp.Header {
			for _, v := range vals {
				w.Header().Add(k, v)
			}
		}
		w.WriteHeader(resp.StatusCode)
		_, _ = io.Copy(w, resp.Body)
	}))
	t.Cleanup(proxySrv.Close)
	baseGCS.BaseURL = proxySrv.URL

	snapID := "01aa-snap-cuinterpose-v1"
	manifestYAML := strings.Join([]string{
		"artifact:",
		"  contentUID: " + snapID,
		"  containerName: trainer",
		"host:",
		"  kernelVersion: 6.6.72+",
		"  cpuArch: amd64",
		"  cpuFeatures: [avx2]",
		"k8s:",
		"  podName: trainer-0",
		"  podNamespace: default",
		"  memoryLimit: 32Gi",
		"cudaRestore:",
		"  pids: [101]",
		"  sourceDriverVersion: \"580.82\"",
		"  sourceGpuUuids: [GPU-0]",
		"  sourceGpus:",
		"    - uuid: GPU-0",
		"      productName: NVIDIA H100 80GB HBM3",
		"cuinterpose:",
		"  pids: [101]",
		"  libraries:",
		"    libcuinterpose.so:",
		"      sha256: " + v1FrontHash,
		"    libcuinterpose_core.so:",
		"      sha256: " + v1CoreHash,
		"",
	}, "\n")
	seedCustomManifestSnapshot(t, baseGCS.WithNamespace("default"), snapID, "trainer", manifestYAML, 1024*1024)

	node := &corev1.Node{
		ObjectMeta: metav1.ObjectMeta{
			Name:   "node-h100",
			Labels: map[string]string{"cloud.google.com/gke-accelerator": "nvidia-h100-80gb"},
		},
	}
	job := &batchv1.Job{
		ObjectMeta: metav1.ObjectMeta{Name: "rt1-job", Namespace: "default", UID: "uid-rt1-job"},
	}
	restorePod := &corev1.Pod{
		ObjectMeta: metav1.ObjectMeta{
			Name:      "rt1-restore-pod",
			Namespace: "default",
			UID:       "uid-rt1-restore-pod",
			Labels: map[string]string{
				workload.LabelEnabled:          "true",
				"batch.kubernetes.io/job-name": "rt1-job",
			},
			Annotations: map[string]string{
				annMigrationName:                  "rt1-job",
				annRestoreFrom:                    snapID,
				workload.AnnotationFallbackPolicy: workload.FallbackColdRestart,
			},
			OwnerReferences: []metav1.OwnerReference{{
				APIVersion:         "batch/v1",
				Kind:               "Job",
				Name:               "rt1-job",
				UID:                "uid-rt1-job",
				Controller:         ptr.To(true),
				BlockOwnerDeletion: ptr.To(true),
			}},
		},
		Spec: corev1.PodSpec{
			NodeName: "node-h100",
			Containers: []corev1.Container{{
				Name:  "trainer",
				Image: "pytorch:2.5",
				Resources: corev1.ResourceRequirements{
					Limits: corev1.ResourceList{"nvidia.com/gpu": resource.MustParse("1")},
				},
			}},
		},
		Status: corev1.PodStatus{Phase: corev1.PodRunning},
	}
	sm := &unstructured.Unstructured{
		Object: map[string]interface{}{
			"apiVersion": "hibernaut.gke.io/v1alpha1",
			"kind":       "Hibernaut",
			"metadata":   map[string]interface{}{"name": "rt1-job", "namespace": "default"},
			"spec":       map[string]interface{}{"workloadKind": "Job", "workloadName": "rt1-job"},
			"status": map[string]interface{}{
				"phase":          "Migrating",
				"lastSnapshotID": snapID,
				"snapshotBucket": "test-bkt",
			},
		},
	}
	listKinds := map[schema.GroupVersionResource]string{hibernautGVR: "HibernautList"}
	dynClient := dynamicfake.NewSimpleDynamicClientWithCustomListKinds(runtime.NewScheme(), listKinds, sm)
	k8sClient := k8sfake.NewSimpleClientset(node, job, restorePod)

	agent := &HibernautAgent{
		cfg: &types.AgentConfig{
			NodeName:          "node-h100",
			HostKernelVersion: "6.6.72+",
			Storage:           types.StorageSpec{BasePath: t.TempDir()},
		},
		nodeName:            "node-h100",
		clientset:           k8sClient,
		dynClient:           dynClient,
		gcsClient:           baseGCS,
		manifestHMACKey:     hmacKey,
		requireManifestHMAC: true,
		log:                 logr.Discard(),
	}

	// Keep real restoreBackoffSleepFn active: ColdRestartFallback MUST take < 0.5s with 0 chunk GETs!
	start := time.Now()
	agent.restorePodOnce(ctx, restorePod, snapID)
	elapsed := time.Since(start)
	if elapsed >= 500*time.Millisecond {
		t.Fatalf("expected < 0.5s ColdRestartFallback on CuInterpose SHA-256 mismatch, took %s", elapsed)
	}
	if gotChunks := chunkGETs.Load(); gotChunks != 0 {
		t.Fatalf("expected 0 chunk downloads on 4 KiB manifest preflight CuInterpose mismatch, got %d", gotChunks)
	}
	afterSM, err := dynClient.Resource(hibernautGVR).Namespace("default").Get(ctx, "rt1-job", metav1.GetOptions{})
	if err != nil {
		t.Fatal(err)
	}
	gotPhase, _, _ := unstructured.NestedString(afterSM.Object, "status", "phase")
	if !strings.Contains(gotPhase, "ColdRestart") {
		t.Fatalf("expected ColdRestart phase on Hibernaut CR, got %q", gotPhase)
	}
	if countPodEventsByReason(t, k8sClient, "default", restorePod.Name, events.ReasonColdRestartFallback) < 1 {
		t.Fatal("expected ColdRestartFallback Warning Event on CuInterpose preflight mismatch")
	}

	// Part 2: Proactive Warning Event (Reason: "CuInterposeVersionSkew") on running GPU pod!
	const runningHostPID = 4242
	podRootCuda := filepath.Join(procRoot, "4242", "root", strings.TrimPrefix(podcontract.CuInterposeMountPath, "/"))
	if err := os.MkdirAll(podRootCuda, 0o755); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(procRoot, "4242", "maps"), nil, 0o644); err != nil {
		t.Fatal(err)
	}
	// Stage old v1 CuInterpose libraries inside the running pod's /tmp/snapshot-cuda!
	if err := os.WriteFile(filepath.Join(podRootCuda, types.CuInterposeFrontend), v1Frontend, 0o644); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(podRootCuda, types.CuInterposeCore), v1Core, 0o644); err != nil {
		t.Fatal(err)
	}
	resolvePodHostPIDForSkewFn = func(_ context.Context, _ *HibernautAgent, _ *corev1.Pod, _ string) int {
		return runningHostPID
	}

	skewPod := restorePod.DeepCopy()
	skewPod.Name = "rt1-running-skew-pod"
	skewPod.UID = "uid-rt1-running-skew-pod"
	delete(skewPod.Annotations, annRestoreFrom)

	agent.inspectRunningPodCuInterposeVersionSkew(ctx, skewPod, "trainer")
	agent.inspectRunningPodCuInterposeVersionSkew(ctx, skewPod, "trainer")
	agent.inspectRunningPodCuInterposeVersionSkew(ctx, skewPod, "trainer")

	if got := countPodEventsByReason(t, k8sClient, "default", skewPod.Name, reasonCuInterposeVersionSkew); got != 1 {
		t.Fatalf("expected exactly 1 rate-limited %s Warning Event for skewed running pod, got %d", reasonCuInterposeVersionSkew, got)
	}

	// Matching pod (running v2 == agent v2) must emit 0 CuInterposeVersionSkew events.
	const matchingHostPID = 5252
	matchCuda := filepath.Join(procRoot, "5252", "root", strings.TrimPrefix(podcontract.CuInterposeMountPath, "/"))
	_ = os.MkdirAll(matchCuda, 0o755)
	_ = os.WriteFile(filepath.Join(procRoot, "5252", "maps"), nil, 0o644)
	_ = os.WriteFile(filepath.Join(matchCuda, types.CuInterposeFrontend), v2Frontend, 0o644)
	_ = os.WriteFile(filepath.Join(matchCuda, types.CuInterposeCore), v2Core, 0o644)
	resolvePodHostPIDForSkewFn = func(_ context.Context, _ *HibernautAgent, _ *corev1.Pod, _ string) int {
		return matchingHostPID
	}
	matchPod := skewPod.DeepCopy()
	matchPod.Name = "rt1-running-match-pod"
	matchPod.UID = "uid-rt1-running-match-pod"
	agent.inspectRunningPodCuInterposeVersionSkew(ctx, matchPod, "trainer")
	if got := countPodEventsByReason(t, k8sClient, "default", matchPod.Name, reasonCuInterposeVersionSkew); got != 0 {
		t.Fatalf("expected matching pod to emit 0 %s events, got %d", reasonCuInterposeVersionSkew, got)
	}
}

func TestRC10RT2AgentWritesAndRefreshesRestoreHeartbeat(t *testing.T) {
	origPodsDir := hostKubeletPodsDir
	origAltPodsDir := altHostKubeletPodsDir
	origProcRoot := agentProcRootPath
	origWriteSentinel := writeControlSentinelFn
	origInterval := restoreHeartbeatInterval
	t.Cleanup(func() {
		hostKubeletPodsDir = origPodsDir
		altHostKubeletPodsDir = origAltPodsDir
		agentProcRootPath = origProcRoot
		writeControlSentinelFn = origWriteSentinel
		restoreHeartbeatInterval = origInterval
	})

	podsRoot := t.TempDir()
	hostKubeletPodsDir = podsRoot
	altHostKubeletPodsDir = filepath.Join(t.TempDir(), "missing-alt")
	restoreHeartbeatInterval = 25 * time.Millisecond

	t.Setenv("HIBERNAUT_RESTORE_QUEUE_TIMEOUT_SECONDS", "2400")
	t.Setenv("HIBERNAUT_RESTORE_TIMEOUT_SECONDS", "2700")

	pod := &corev1.Pod{
		ObjectMeta: metav1.ObjectMeta{
			Name:      "hb-pod",
			Namespace: "default",
			UID:       "uid-hb-pod-1",
		},
		Spec: corev1.PodSpec{
			Containers: []corev1.Container{{
				Name: "trainer",
				VolumeMounts: []corev1.VolumeMount{{
					Name:      "snapshot-control",
					MountPath: podcontract.SnapshotControlMountPath,
				}},
			}},
		},
	}
	ctrlDir := filepath.Join(podsRoot, string(pod.UID), "volumes", "kubernetes.io~empty-dir", "snapshot-control")
	if err := os.MkdirAll(ctrlDir, 0o755); err != nil {
		t.Fatal(err)
	}
	hbFile := filepath.Join(ctrlDir, podcontract.RestoreHeartbeatFile)

	agent := &HibernautAgent{log: logr.Discard()}
	stop := agent.startPodRestoreHeartbeatLoop(context.Background(), pod, "trainer")

	st1, err := os.Stat(hbFile)
	if err != nil {
		stop()
		t.Fatalf("expected immediate .restore-heartbeat write, got %v", err)
	}
	hbPayload, err := os.ReadFile(hbFile)
	if err != nil {
		stop()
		t.Fatalf("read .restore-heartbeat: %v", err)
	}
	// max(3600, 2400 + 2*2700) = 7800s.
	if !strings.Contains(string(hbPayload), "ceiling_seconds=7800\n") {
		stop()
		t.Fatalf("expected ceiling_seconds=7800 in .restore-heartbeat, got %q", string(hbPayload))
	}
	time.Sleep(70 * time.Millisecond)
	st2, err := os.Stat(hbFile)
	if err != nil {
		stop()
		t.Fatalf("stat refreshed .restore-heartbeat: %v", err)
	}
	if !st2.ModTime().After(st1.ModTime()) {
		stop()
		t.Fatalf("expected .restore-heartbeat mtime to advance (%v -> %v)", st1.ModTime(), st2.ModTime())
	}

	stop()
	if _, err := os.Stat(hbFile); !os.IsNotExist(err) {
		t.Fatalf("expected .restore-heartbeat removed on stop, got err=%v", err)
	}

	// Symmetric /host/proc/<placeholderPID>/root/snapshot-control fallback when kubelet pod volume dirs are absent.
	hostKubeletPodsDir = filepath.Join(t.TempDir(), "no-kubelet-pods")
	fakeProc := t.TempDir()
	agentProcRootPath = fakeProc
	procCtrlDir := filepath.Join(fakeProc, "5150", "root", "snapshot-control")
	if err := os.MkdirAll(procCtrlDir, 0o755); err != nil {
		t.Fatal(err)
	}
	writeControlSentinelFn = func(hostPID int, name string, contents []byte) error {
		return os.WriteFile(filepath.Join(fakeProc, fmt.Sprintf("%d/root/snapshot-control/%s", hostPID, name)), contents, 0o644)
	}
	fallbackPod := pod.DeepCopy()
	fallbackPod.Status.ContainerStatuses = []corev1.ContainerStatus{{
		Name:        "trainer",
		ContainerID: "containerd://cid-5150",
	}}
	fallbackAgent := &HibernautAgent{
		rt:  &fakeTestRuntime{pid: 5150},
		log: logr.Discard(),
	}
	procHBFile := filepath.Join(procCtrlDir, podcontract.RestoreHeartbeatFile)
	stopFallback := fallbackAgent.startPodRestoreHeartbeatLoop(context.Background(), fallbackPod, "trainer")
	if _, err := os.Stat(procHBFile); err != nil {
		stopFallback()
		t.Fatalf("expected fallback .restore-heartbeat write via container root, got %v", err)
	}
	stopFallback()
	if _, err := os.Stat(procHBFile); !os.IsNotExist(err) {
		t.Fatalf("expected removePodRestoreHeartbeat to remove %s via /host/proc/<pid>/root fallback, got err=%v", procHBFile, err)
	}
}

func TestRC10RT5CapturePreflightHeadroomCgroupAndLocalSSDOnlySpillover(t *testing.T) {
	origMeminfo := hostProcMeminfoPath
	origIsTmpfs := isTmpfsStagingPathFn
	origStatfs := statfsAvailBytesFn
	origCgRoot := hostCgroupRootPath
	origResolveCg := resolveCgroupRootFromHostPIDFn
	origSysBlock := hostSysClassBlockPaths
	origMountInfo := hostMountInfoPaths
	origBootRoot := hostBootRootPathForDevCheck
	t.Cleanup(func() {
		hostProcMeminfoPath = origMeminfo
		isTmpfsStagingPathFn = origIsTmpfs
		statfsAvailBytesFn = origStatfs
		hostCgroupRootPath = origCgRoot
		resolveCgroupRootFromHostPIDFn = origResolveCg
		hostSysClassBlockPaths = origSysBlock
		hostMountInfoPaths = origMountInfo
		hostBootRootPathForDevCheck = origBootRoot
	})

	meminfoPath := filepath.Join(t.TempDir(), "meminfo")
	hostProcMeminfoPath = meminfoPath
	statfsAvailBytesFn = func(string) (int64, bool) { return 512 * 1024 * 1024 * 1024, true }

	pod8GPU := &corev1.Pod{
		ObjectMeta: metav1.ObjectMeta{
			Name:      "pod-8gpu",
			Namespace: "default",
			UID:       "uid-pod-8gpu",
		},
		Spec: corev1.PodSpec{
			Containers: []corev1.Container{{
				Name: "trainer",
				Resources: corev1.ResourceRequirements{
					Limits: corev1.ResourceList{"nvidia.com/gpu": resource.MustParse("8")},
				},
			}},
		},
	}

	t.Run("NVMe Local SSD (!isTmpfs) requires min(4 GiB, podGPUs*2 GiB) + ramReserve instead of 36 GiB", func(t *testing.T) {
		// 128 GiB total RAM -> gcsstore ramReserve = min(4 GiB, 6.4 GiB) = 4 GiB.
		// 8 GPUs on Local SSD requires 4 GiB + 4 GiB = 8 GiB (NOT 8*4 GiB + 4 GiB = 36 GiB!).
		// Give 10 GiB MemAvailable -> MUST SUCCEED!
		_ = os.WriteFile(meminfoPath, []byte("MemTotal:       134217728 kB\nMemAvailable:   10485760 kB\n"), 0o644)
		isTmpfsStagingPathFn = func(string) bool { return false }

		lssdDir := t.TempDir()
		agent := &HibernautAgent{
			cfg:      &types.AgentConfig{NodeName: "node-lssd", Storage: types.StorageSpec{BasePath: lssdDir}},
			nodeName: "node-lssd",
			log:      logr.Discard(),
		}
		if err := agent.checkCapturePreflightHeadroom(pod8GPU); err != nil {
			t.Fatalf("expected 8-GPU pod on !isTmpfs Local SSD with 10 GiB MemAvailable to pass preflight, got %v", err)
		}
	})

	t.Run("tmpfs enforces throttle and container cgroup memory.max - memory.current unless relaxed", func(t *testing.T) {
		// 64 GiB total RAM -> node_reserve = clamp(3.2 GiB, 3 GiB, 16 GiB) = 3.2 GiB.
		// 8 GPUs -> bounce_window = min(4 GiB, max(2 GiB, 4 GiB)) = 4 GiB, progress_floor = 0.5 GiB -> total = 7.7 GiB.
		// With 9 GiB MemAvailable, host RAM passes!
		_ = os.WriteFile(meminfoPath, []byte("MemTotal:       67108864 kB\nMemAvailable:   9437184 kB\n"), 0o644)
		isTmpfsStagingPathFn = func(string) bool { return true }

		cgBase := t.TempDir()
		hostCgroupRootPath = cgBase
		const cgRel = "/kubepods.slice/kubepods-burstable.slice/kubepods-burstable-pod8gpu.slice/cri-containerd-c1.scope"
		cgDir := filepath.Join(cgBase, cgRel)
		_ = os.MkdirAll(cgDir, 0o755)
		// 8 GPUs require bounceWindow (4 GiB) + max(512 MiB, 8*256 MiB) (2 GiB) + 256 MiB = 6400 MiB (6.25 GiB).
		// Set memory.max = 16 GiB, memory.current = 11.5 GiB -> 4.5 GiB available (> 4 GiB bounceWindow alone, < 6.25 GiB required)!
		_ = os.WriteFile(filepath.Join(cgDir, "memory.max"), fmt.Appendf(nil, "%d\n", 16*1024*1024*1024), 0o644)
		_ = os.WriteFile(filepath.Join(cgDir, "memory.current"), fmt.Appendf(nil, "%d\n", int64(11520)*1024*1024), 0o644)

		resolveCgroupRootFromHostPIDFn = func(pid int) (string, error) {
			if pid != 4200 {
				return "", fmt.Errorf("unexpected pid %d", pid)
			}
			return cgRel, nil
		}

		tmpfsDir := t.TempDir()
		agent := &HibernautAgent{
			cfg:      &types.AgentConfig{NodeName: "node-tmpfs", Storage: types.StorageSpec{BasePath: tmpfsDir}},
			nodeName: "node-tmpfs",
			rt:       &fakeTestRuntime{pid: 4200},
			log:      logr.Discard(),
		}

		// When relax-memcg-on-evacuate is disabled ("false"), 4.5 GiB (< 6.25 GiB) MUST fail!
		podNoRelax := pod8GPU.DeepCopy()
		podNoRelax.Annotations = map[string]string{
			workload.AnnotationRelaxMemcgOnEvacuate: "false",
		}
		_, _, err := agent.reserveCapturePreflightHeadroomForCapture(context.Background(), podNoRelax, "cid-1", false)
		if err == nil || !strings.Contains(err.Error(), "cgroup memory headroom") {
			t.Fatalf("expected tight container cgroup memory headroom error when relax-memcg=false (4.5 GiB < 6.25 GiB), got %v", err)
		}

		// Raise available cgroup memory to 6.5 GiB (>= 6.25 GiB) -> MUST PASS even with relax-memcg=false!
		_ = os.WriteFile(filepath.Join(cgDir, "memory.current"), fmt.Appendf(nil, "%d\n", int64(9728)*1024*1024), 0o644)
		resOK, _, err := agent.reserveCapturePreflightHeadroomForCapture(context.Background(), podNoRelax, "cid-1", false)
		if err != nil {
			t.Fatalf("expected 6.5 GiB cgroup headroom (>= 6.25 GiB) to pass with relax-memcg=false, got %v", err)
		}
		resOK.Release()

		// Restore tight memory.current (15.5 GiB): at 9 GiB host MemAvailable (<= 16 GiB reserve),
		// elevateMemcgForEvacuation cannot relax memory.max, so preflight MUST catch the shortfall!
		_ = os.WriteFile(filepath.Join(cgDir, "memory.current"), fmt.Appendf(nil, "%d\n", int64(15500)*1024*1024), 0o644)
		podRelax := pod8GPU.DeepCopy()
		if _, _, err := agent.reserveCapturePreflightHeadroomForCapture(context.Background(), podRelax, "cid-1", false); err == nil || !strings.Contains(err.Error(), "cgroup memory headroom") {
			t.Fatalf("expected preflight to fail when MemAvailable=9 GiB (<= 16 GiB reserve) prevents memcg elevation, got %v", err)
		}

		// When host MemAvailable (32 GiB) exceeds 16 GiB reserve + required headroom,
		// elevateMemcgForEvacuation relaxes memory.max -> MUST PASS!
		_ = os.WriteFile(meminfoPath, []byte("MemTotal:       67108864 kB\nMemAvailable:   33554432 kB\n"), 0o644)
		res, _, err := agent.reserveCapturePreflightHeadroomForCapture(context.Background(), podRelax, "cid-1", false)
		if err != nil {
			t.Fatalf("expected preflight to pass when !LeaveRunning && shouldRelaxMemcgOnEvacuate=true and host MemAvailable=32 GiB allows elevation, got %v", err)
		}
		res.Release()
	})

	t.Run("capture staging spillover strictly requires verified NVMe Local SSD and rejects pd-balanced/pd-standard", func(t *testing.T) {
		for _, wantTrue := range []string{"nvme_card", "nvme_card0", "nvme_card1", "nvme_card15", "nvme_card31"} {
			if !isGCENVMeLocalSSDModel(wantTrue) {
				t.Fatalf("isGCENVMeLocalSSDModel(%q) = false, want true", wantTrue)
			}
		}
		for _, wantFalse := range []string{"nvme_card-pd", "nvme_card0-pd", "nvme_card_pd", "nvme_cardx", "Google PersistentDisk", "hyperdisk-balanced"} {
			if isGCENVMeLocalSSDModel(wantFalse) {
				t.Fatalf("isGCENVMeLocalSSDModel(%q) = true, want false", wantFalse)
			}
		}

		fakeSysBlock := t.TempDir()
		hostSysClassBlockPaths = []string{fakeSysBlock}
		hostBootRootPathForDevCheck = ""

		// nvme0n1 = nvme_card-pd (GCE NVMe Persistent Disk)
		_ = os.MkdirAll(filepath.Join(fakeSysBlock, "nvme0n1/device"), 0o755)
		_ = os.MkdirAll(filepath.Join(fakeSysBlock, "nvme0n1/queue"), 0o755)
		_ = os.WriteFile(filepath.Join(fakeSysBlock, "nvme0n1/device/model"), []byte("nvme_card-pd\n"), 0o644)
		_ = os.WriteFile(filepath.Join(fakeSysBlock, "nvme0n1/queue/rotational"), []byte("0\n"), 0o644)

		// nvme1n1 = nvme_card0 and nvme2n1 = nvme_card15 (GCE NVMe Local SSDs) under md0 RAID-0
		_ = os.MkdirAll(filepath.Join(fakeSysBlock, "nvme1n1/device"), 0o755)
		_ = os.MkdirAll(filepath.Join(fakeSysBlock, "nvme1n1/queue"), 0o755)
		_ = os.WriteFile(filepath.Join(fakeSysBlock, "nvme1n1/device/model"), []byte("nvme_card0\n"), 0o644)
		_ = os.WriteFile(filepath.Join(fakeSysBlock, "nvme1n1/queue/rotational"), []byte("0\n"), 0o644)
		_ = os.MkdirAll(filepath.Join(fakeSysBlock, "nvme2n1/device"), 0o755)
		_ = os.MkdirAll(filepath.Join(fakeSysBlock, "nvme2n1/queue"), 0o755)
		_ = os.WriteFile(filepath.Join(fakeSysBlock, "nvme2n1/device/model"), []byte("nvme_card15\n"), 0o644)
		_ = os.WriteFile(filepath.Join(fakeSysBlock, "nvme2n1/queue/rotational"), []byte("0\n"), 0o644)
		_ = os.MkdirAll(filepath.Join(fakeSysBlock, "md0/slaves/nvme1n1"), 0o755)
		_ = os.MkdirAll(filepath.Join(fakeSysBlock, "md0/slaves/nvme2n1"), 0o755)

		pdSpillDir := t.TempDir()
		lssdSpillDir := t.TempDir()
		primaryTmpfs := t.TempDir()

		// Simulate host mountinfo having ONLY "/" while container /proc/self/mountinfo has the Local SSD mount!
		fakeHostMountInfoOnlyRoot := filepath.Join(t.TempDir(), "host-mountinfo")
		_ = os.WriteFile(fakeHostMountInfoOnlyRoot, []byte("20 1 259:1 / / rw,relatime - ext4 /dev/nvme0n1p1 rw\n"), 0o644)

		fakeSelfMountInfo := filepath.Join(t.TempDir(), "self-mountinfo")
		miText := fmt.Sprintf(
			"30 1 0:45 / / rw,relatime - overlay overlay rw\n"+
				"31 30 259:2 / %s rw,relatime - ext4 /dev/nvme0n1 rw\n"+
				"32 30 9:0 / %s rw,relatime - ext4 /dev/md0 rw\n",
			pdSpillDir, lssdSpillDir,
		)
		_ = os.WriteFile(fakeSelfMountInfo, []byte(miText), 0o644)
		// Even when a root-only mountinfo appears first in the slice, mp=="/" continues to fakeSelfMountInfo!
		hostMountInfoPaths = []string{fakeHostMountInfoOnlyRoot, fakeSelfMountInfo}

		if defaultIsVerifiedNVMeLocalSSDPath(pdSpillDir) {
			t.Fatal("nvme_card-pd PersistentDisk directory must NEVER be classified as NVMe Local SSD")
		}
		if !defaultIsVerifiedNVMeLocalSSDPath(lssdSpillDir) {
			t.Fatal("expected md0 RAID over nvme_card0+nvme_card15 in /proc/self/mountinfo to be verified as NVMe Local SSD even when first mountinfo only has /")
		}

		// Set MemAvailable = 8.5 GiB on 64 GiB host (MemTotal/20 = 3.2 GiB):
		// - Primary tmpfs needs 3.2 + 4 + 0.5 = 7.7 GiB, force primary tmpfs statfs full (512 MiB) so primary fails!
		// - pdSpillDir must be REFUSED!
		// - lssdSpillDir (!isTmpfs) needs 4 + 3.2 = 7.2 GiB <= 8.5 GiB -> MUST SUCCEED!
		_ = os.WriteFile(meminfoPath, []byte("MemTotal:       67108864 kB\nMemAvailable:   8912896 kB\n"), 0o644)
		isTmpfsStagingPathFn = func(p string) bool { return filepath.Clean(p) == filepath.Clean(primaryTmpfs) }
		statfsAvailBytesFn = func(p string) (int64, bool) {
			if filepath.Clean(p) == filepath.Clean(primaryTmpfs) {
				return 512 * 1024 * 1024, true
			}
			return 256 * 1024 * 1024 * 1024, true
		}

		gcsPD := gcsstore.NewClient("test-bkt", "hibernaut")
		gcsPD.EphemeralStagingBasePath = pdSpillDir
		agentPD := &HibernautAgent{
			cfg:       &types.AgentConfig{NodeName: "node-pd", Storage: types.StorageSpec{BasePath: primaryTmpfs}},
			nodeName:  "node-pd",
			gcsClient: gcsPD,
			log:       logr.Discard(),
		}
		if _, _, err := agentPD.reserveCapturePreflightHeadroomForCapture(context.Background(), pod8GPU, "", false); err == nil {
			t.Fatal("expected capture spillover onto pd-balanced PersistentDisk to be refused")
		}

		gcsLSSD := gcsstore.NewClient("test-bkt", "hibernaut")
		gcsLSSD.EphemeralStagingBasePath = lssdSpillDir
		agentLSSD := &HibernautAgent{
			cfg:       &types.AgentConfig{NodeName: "node-lssd", Storage: types.StorageSpec{BasePath: primaryTmpfs}},
			nodeName:  "node-lssd",
			gcsClient: gcsLSSD,
			log:       logr.Discard(),
		}
		res, chosenPath, err := agentLSSD.reserveCapturePreflightHeadroomForCapture(context.Background(), pod8GPU, "", false)
		if err != nil {
			t.Fatalf("expected capture spillover onto verified NVMe Local SSD to succeed, got %v", err)
		}
		defer res.Release()
		if filepath.Clean(chosenPath) != filepath.Clean(lssdSpillDir) {
			t.Fatalf("chosen capture base path = %q, want %q", chosenPath, lssdSpillDir)
		}

		// Verify cleanupLocalSnapshotAsync cleans HIBERNAUT_CAPTURE_SPILLOVER_DIR when distinct from BasePath and EphemeralStagingBasePath!
		distinctSpill := t.TempDir()
		t.Setenv("HIBERNAUT_CAPTURE_SPILLOVER_DIR", distinctSpill)
		snapCleanUID := "01aa-spill-cleanup"
		spillSnapDir := filepath.Join(distinctSpill, "artifacts", snapCleanUID, "containers", "trainer")
		if err := os.MkdirAll(spillSnapDir, 0o755); err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(filepath.Join(spillSnapDir, "pages-1.img"), []byte("data"), 0o600); err != nil {
			t.Fatal(err)
		}
		agentLSSD.cleanupLocalSnapshotAsync(snapCleanUID, "trainer")
		cleanWait := time.Now().Add(3 * time.Second)
		for time.Now().Before(cleanWait) {
			if _, stErr := os.Stat(filepath.Join(distinctSpill, "artifacts", snapCleanUID)); os.IsNotExist(stErr) {
				break
			}
			time.Sleep(20 * time.Millisecond)
		}
		if _, stErr := os.Stat(filepath.Join(distinctSpill, "artifacts", snapCleanUID)); !os.IsNotExist(stErr) {
			t.Fatalf("expected cleanupLocalSnapshotAsync to remove %s/artifacts/%s, stat err=%v", distinctSpill, snapCleanUID, stErr)
		}
	})
}

func TestRC10RT6UnrecognizedAcceleratorRateLimitedWarningEvent(t *testing.T) {
	origProcRoot := agentProcRootPath
	t.Cleanup(func() { agentProcRootPath = origProcRoot })
	agentProcRootPath = t.TempDir() // no /driver/nvidia so node labels are inspected

	node := &corev1.Node{
		ObjectMeta: metav1.ObjectMeta{
			Name: "node-future-gpu",
			Labels: map[string]string{
				"cloud.google.com/gke-accelerator": "nvidia-rubin-ultra-999gb",
			},
			Annotations: map[string]string{},
		},
		Status: corev1.NodeStatus{
			Allocatable: corev1.ResourceList{"nvidia.com/gpu": resource.MustParse("8")},
		},
	}
	k8sClient := k8sfake.NewSimpleClientset(node)
	agent := &HibernautAgent{
		cfg:       &types.AgentConfig{NodeName: "node-future-gpu"},
		nodeName:  "node-future-gpu",
		clientset: k8sClient,
		log:       logr.Discard(),
	}

	_ = agent.probeHostNVIDIAInventory(context.Background())
	_ = agent.probeHostNVIDIAInventory(context.Background())
	_ = agent.probeHostNVIDIAInventory(context.Background())

	// Node-scoped events are recorded in default namespace by events.Emit.
	evList, err := k8sClient.CoreV1().Events("").List(context.Background(), metav1.ListOptions{})
	if err != nil {
		t.Fatal(err)
	}
	matched := 0
	for _, ev := range evList.Items {
		if ev.Reason == reasonUnrecognizedAccelerator {
			matched++
		}
	}
	if matched != 1 {
		t.Fatalf("expected 1 rate-limited %s Warning Event, got %d", reasonUnrecognizedAccelerator, matched)
	}
}

func TestRC10RT8CustomManifestHMACSecretStrict2sTimeout(t *testing.T) {
	origTimeout := customManifestHMACLookupTimeout
	t.Cleanup(func() { customManifestHMACLookupTimeout = origTimeout })
	customManifestHMACLookupTimeout = 200 * time.Millisecond

	k8sClient := k8sfake.NewSimpleClientset()
	k8sClient.PrependReactor("get", "secrets", func(action k8stesting.Action) (bool, runtime.Object, error) {
		// Simulate stalled kube-apiserver blocking until the request context's deadline expires.
		// Note: client-go fake does not pass ctx into ReactionFunc, so verify via custom RoundTripper
		// on a real client OR inspect lookupCtx deadline via custom dynamic/k8s client wrapper!
		return true, nil, context.DeadlineExceeded
	})

	// Also test against a real httptest server stalling for 10s while caller passes a 107s capture ctx!
	customManifestHMACLookupTimeout = 2 * time.Second
	stalledServer := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		select {
		case <-r.Context().Done():
			return
		case <-time.After(15 * time.Second):
			w.WriteHeader(http.StatusGatewayTimeout)
		}
	}))
	t.Cleanup(stalledServer.Close)

	realClientset, err := kubernetes.NewForConfig(&rest.Config{Host: stalledServer.URL})
	if err != nil {
		t.Fatalf("kubernetes.NewForConfig: %v", err)
	}

	agent := &HibernautAgent{
		clientset:           realClientset,
		podNamespace:        "hibernaut-system",
		requireManifestHMAC: true,
		log:                 logr.Discard(),
	}
	pod := &corev1.Pod{
		ObjectMeta: metav1.ObjectMeta{
			Name:      "pod-hmac-timeout",
			Namespace: "default",
			Annotations: map[string]string{
				annManifestHMACSecretName: "custom-hmac-sec",
			},
		},
	}

	// Pass a 107s capture context (and context.Background() via clientForPodAndBucket) and verify
	// getManifestHMACKeysConfigForPod times out in ~2s per candidate namespace (<< 107s capture budget)!
	captureCtx, cancel := context.WithTimeout(context.Background(), 107*time.Second)
	defer cancel()

	start := time.Now()
	primary, prev, reqSig := agent.getManifestHMACKeysConfigForPod(captureCtx, pod)
	elapsed := time.Since(start)

	if primary != nil || prev != nil || !reqSig {
		t.Fatalf("expected fail-closed nil keys with reqSig=true, got primary=%v prev=%v reqSig=%t", primary, prev, reqSig)
	}
	if elapsed < 1800*time.Millisecond || elapsed > 3500*time.Millisecond {
		t.Fatalf("expected strict ~2s timeout on stalled apiserver Secret Get, elapsed=%s", elapsed)
	}
	_ = k8sClient
}

func TestStep3aHMACRefreshAndCRBrownoutHardening(t *testing.T) {
	ctx := context.Background()
	origTimeout := customManifestHMACLookupTimeout
	origCooldown := authForceRefreshCooldown
	origMaxStale := customManifestHMACMaxStaleAge
	t.Cleanup(func() {
		customManifestHMACLookupTimeout = origTimeout
		authForceRefreshCooldown = origCooldown
		customManifestHMACMaxStaleAge = origMaxStale
	})

	t.Run("refreshInternalAuthMaterial keeps custom keys on transient error and never resurrects previous env key", func(t *testing.T) {
		authForceRefreshCooldown = 0
		t.Setenv("HIBERNAUT_MANIFEST_HMAC_SECRET_NAME", "custom-cluster-hmac")
		t.Setenv("HIBERNAUT_MANIFEST_HMAC_KEY", "bootstrap-env-primary")
		t.Setenv("HIBERNAUT_PREVIOUS_MANIFEST_HMAC_KEY", "stale-env-previous-must-not-resurrect")

		internalSec := &corev1.Secret{
			ObjectMeta: metav1.ObjectMeta{Name: internalauth.InternalAuthSecretName, Namespace: "hibernaut-system"},
			Data: map[string][]byte{
				internalauth.SecretKeyPrestopHMAC:  []byte("prestop-key-1"),
				internalauth.SecretKeyManifestHMAC: []byte("wrong-default-cluster-key"),
			},
		}
		customSec := &corev1.Secret{
			ObjectMeta: metav1.ObjectMeta{Name: "custom-cluster-hmac", Namespace: "hibernaut-system"},
			Data: map[string][]byte{
				// Active primary key with intentionally empty previousKey!
				internalauth.SecretKeyManifestHMAC: []byte("custom-rotated-primary-only"),
			},
		}
		k8sClient := k8sfake.NewSimpleClientset(internalSec, customSec)
		agent := &HibernautAgent{
			clientset:    k8sClient,
			podNamespace: "hibernaut-system",
			log:          logr.Discard(),
		}

		if err := agent.refreshInternalAuthMaterial(ctx, true); err != nil {
			t.Fatalf("initial refreshInternalAuthMaterial failed: %v", err)
		}
		gotPrimary, gotPrev, _ := agent.getManifestHMACKeysConfig()
		if string(gotPrimary) != "custom-rotated-primary-only" {
			t.Fatalf("primary key = %q, want custom-rotated-primary-only", string(gotPrimary))
		}
		if len(gotPrev) != 0 {
			t.Fatalf("expected empty previous key when Secret intentionally omitted previousKey, got %q", string(gotPrev))
		}

		// Inject a transient API error ONLY on custom-cluster-hmac Get: existing custom key MUST stay intact!
		k8sClient.PrependReactor("get", "secrets", func(action k8stesting.Action) (bool, runtime.Object, error) {
			ga, ok := action.(k8stesting.GetAction)
			if ok && ga.GetName() == "custom-cluster-hmac" {
				return true, nil, apierrors.NewServiceUnavailable("apiserver overloaded")
			}
			return false, nil, nil
		})
		if err := agent.refreshInternalAuthMaterial(ctx, true); err == nil {
			t.Fatal("expected error when custom Secret Get fails with ServiceUnavailable")
		}
		gotPrimaryAfter, gotPrevAfter, _ := agent.getManifestHMACKeysConfig()
		if string(gotPrimaryAfter) != "custom-rotated-primary-only" || len(gotPrevAfter) != 0 {
			t.Fatalf("transient custom Secret error clobbered loaded keys: primary=%q prev=%q",
				string(gotPrimaryAfter), string(gotPrevAfter))
		}
	})

	t.Run("separate 2s budgets per call, warm 5m cache on brownout, and fail-closed on CR Get error", func(t *testing.T) {
		customManifestHMACLookupTimeout = 200 * time.Millisecond
		authForceRefreshCooldown = 10 * time.Millisecond
		customManifestHMACMaxStaleAge = 5 * time.Minute

		sm := &unstructured.Unstructured{
			Object: map[string]interface{}{
				"apiVersion": "hibernaut.gke.io/v1alpha1",
				"kind":       "Hibernaut",
				"metadata":   map[string]interface{}{"name": "brownout-job", "namespace": "default"},
				"spec": map[string]interface{}{
					"workloadKind": "Job",
					"workloadName": "brownout-job",
					"manifestHmacSecretRef": map[string]interface{}{
						"name": "tenant-hmac",
					},
				},
			},
		}
		listKinds := map[schema.GroupVersionResource]string{hibernautGVR: "HibernautList"}
		dynClient := dynamicfake.NewSimpleDynamicClientWithCustomListKinds(runtime.NewScheme(), listKinds, sm)

		var failCRGet atomic.Bool
		dynClient.PrependReactor("get", "hibernauts", func(action k8stesting.Action) (bool, runtime.Object, error) {
			if failCRGet.Load() {
				return true, nil, context.DeadlineExceeded
			}
			// Consume 120ms (< 200ms per-call timeout) on CR Get.
			time.Sleep(120 * time.Millisecond)
			return false, nil, nil
		})

		tenantSec := &corev1.Secret{
			ObjectMeta: metav1.ObjectMeta{Name: "tenant-hmac", Namespace: "default"},
			Data: map[string][]byte{
				internalauth.SecretKeyManifestHMAC: []byte("tenant-hmac-key-v1"),
			},
		}
		k8sClient := k8sfake.NewSimpleClientset(tenantSec)
		var secretFault atomic.Int32 // 0=ok (with 120ms per call), 1=timeout, 2=forbidden, 3=notfound
		k8sClient.PrependReactor("get", "secrets", func(action k8stesting.Action) (bool, runtime.Object, error) {
			switch secretFault.Load() {
			case 1:
				return true, nil, context.DeadlineExceeded
			case 2:
				return true, nil, apierrors.NewForbidden(corev1.Resource("secrets"), "tenant-hmac", errors.New("denied"))
			case 3:
				return true, nil, apierrors.NewNotFound(corev1.Resource("secrets"), "tenant-hmac")
			default:
				// Each call takes 120ms: CR (120ms) + default ns 200 (120ms) = 240ms > 200ms!
				// Only succeeds because each call has its own bounded 200ms timeout!
				time.Sleep(120 * time.Millisecond)
				return false, nil, nil
			}
		})

		agent := &HibernautAgent{
			clientset:           k8sClient,
			dynClient:           dynClient,
			podNamespace:        "hibernaut-system",
			manifestHMACKey:     []byte("static-cluster-hmac-must-never-leak"),
			requireManifestHMAC: true,
			log:                 logr.Discard(),
		}
		pod := &corev1.Pod{
			ObjectMeta: metav1.ObjectMeta{
				Name:        "brownout-pod",
				Namespace:   "default",
				Annotations: map[string]string{annMigrationName: "brownout-job"},
			},
		}

		// 1. Cold CR Get timeout MUST fail closed (never fall back to static-cluster-hmac-must-never-leak!).
		failCRGet.Store(true)
		if p, prev, req := agent.getManifestHMACKeysConfigForPod(ctx, pod); p != nil || prev != nil || !req {
			t.Fatalf("expected cold CR Get timeout to fail closed, got p=%q prev=%q req=%t", string(p), string(prev), req)
		}
		failCRGet.Store(false)

		// 2. Healthy lookup across 3 sequential 120ms calls succeeds with per-call 200ms budgets and warms cache.
		p, _, req := agent.getManifestHMACKeysConfigForPod(ctx, pod)
		if string(p) != "tenant-hmac-key-v1" || !req {
			t.Fatalf("expected tenant-hmac-key-v1 across separate per-call timeouts, got %q (req=%t)", string(p), req)
		}

		// Wait past 10ms cooldown so live apiserver calls execute again.
		time.Sleep(25 * time.Millisecond)

		// 3. Transient Secret Get timeout serves warm cached entry (<= 5m old).
		secretFault.Store(1)
		pBrownout, _, _ := agent.getManifestHMACKeysConfigForPod(ctx, pod)
		if string(pBrownout) != "tenant-hmac-key-v1" {
			t.Fatalf("expected warm cache to serve tenant-hmac-key-v1 during Secret Get timeout, got %q", string(pBrownout))
		}

		// 4. Transient CR Get timeout ALSO serves warm cached entry instead of failing or leaking cluster key!
		failCRGet.Store(true)
		pCRBrownout, _, _ := agent.getManifestHMACKeysConfigForPod(ctx, pod)
		if string(pCRBrownout) != "tenant-hmac-key-v1" {
			t.Fatalf("expected warm cache to serve tenant-hmac-key-v1 during CR Get timeout, got %q", string(pCRBrownout))
		}
		failCRGet.Store(false)

		// 5. Stale (> 5m old) cache entry MUST NOT be served on timeout!
		agent.authMu.Lock()
		for k, v := range agent.customManifestHMACCache {
			v.fetchedAt = time.Now().Add(-6 * time.Minute)
			agent.customManifestHMACCache[k] = v
		}
		agent.authMu.Unlock()
		if pExpired, _, _ := agent.getManifestHMACKeysConfigForPod(ctx, pod); pExpired != nil {
			t.Fatalf("expected >5m old cache entry to fail closed on timeout, got %q", string(pExpired))
		}

		// Re-warm cache, then verify Forbidden (and NotFound) NEVER serve warm cache!
		secretFault.Store(0)
		if pWarm2, _, _ := agent.getManifestHMACKeysConfigForPod(ctx, pod); string(pWarm2) != "tenant-hmac-key-v1" {
			t.Fatalf("re-warm failed: got %q", string(pWarm2))
		}
		time.Sleep(25 * time.Millisecond)
		secretFault.Store(2) // Forbidden
		if pForb, _, _ := agent.getManifestHMACKeysConfigForPod(ctx, pod); pForb != nil {
			t.Fatalf("expected Forbidden Secret Get to fail closed without serving warm cache, got %q", string(pForb))
		}

		secretFault.Store(0)
		if pWarm3, _, _ := agent.getManifestHMACKeysConfigForPod(ctx, pod); string(pWarm3) != "tenant-hmac-key-v1" {
			t.Fatalf("second re-warm failed: got %q", string(pWarm3))
		}
		time.Sleep(25 * time.Millisecond)
		secretFault.Store(3) // NotFound
		if pNF, _, _ := agent.getManifestHMACKeysConfigForPod(ctx, pod); pNF != nil {
			t.Fatalf("expected NotFound Secret Get to fail closed without serving warm cache, got %q", string(pNF))
		}
	})
}

func TestRC11RT1ReclaimAwarePodCgroupCaptureHeadroomAndUploaderReserve(t *testing.T) {
	origMeminfo := hostProcMeminfoPath
	origCgRoot := hostCgroupRootPath
	origResolveCg := resolveCgroupRootFromHostPIDFn
	t.Cleanup(func() {
		hostProcMeminfoPath = origMeminfo
		hostCgroupRootPath = origCgRoot
		resolveCgroupRootFromHostPIDFn = origResolveCg
	})

	const (
		mib = int64(1024 * 1024)
		gib = 1024 * mib
	)

	meminfoPath := filepath.Join(t.TempDir(), "meminfo")
	hostProcMeminfoPath = meminfoPath

	cgBase := t.TempDir()
	hostCgroupRootPath = cgBase
	const podRel = "kubepods.slice/kubepods-burstable.slice/kubepods-burstable-pod-rc11.slice"
	const ctrRel = podRel + "/cri-containerd-trainer.scope"
	podDir := filepath.Join(cgBase, podRel)
	ctrDir := filepath.Join(cgBase, ctrRel)
	if err := os.MkdirAll(ctrDir, 0o755); err != nil {
		t.Fatal(err)
	}
	resolveCgroupRootFromHostPIDFn = func(pid int) (string, error) {
		if pid != 7100 {
			return "", fmt.Errorf("unexpected pid %d", pid)
		}
		return "/" + ctrRel, nil
	}

	agent := &HibernautAgent{
		cfg:      &types.AgentConfig{NodeName: "node-g2-4", Storage: types.StorageSpec{BasePath: t.TempDir()}},
		nodeName: "node-g2-4",
		rt:       &fakeTestRuntime{pid: 7100},
		log:      logr.Discard(),
	}

	pod1GPU := &corev1.Pod{
		ObjectMeta: metav1.ObjectMeta{
			Name:      "pod-g2-4-trainer",
			Namespace: "default",
			UID:       "uid-pod-g2-4",
		},
		Spec: corev1.PodSpec{
			Containers: []corev1.Container{{
				Name: "trainer",
				Resources: corev1.ResourceRequirements{
					Limits: corev1.ResourceList{
						"nvidia.com/gpu":      resource.MustParse("1"),
						corev1.ResourceMemory: resource.MustParse("16Gi"),
					},
				},
			}},
		},
	}

	writeCgroupState := func(maxBytes, curBytes int64, statContent string) {
		for _, d := range []string{podDir, ctrDir} {
			if err := os.WriteFile(filepath.Join(d, "memory.max"), fmt.Appendf(nil, "%d\n", maxBytes), 0o644); err != nil {
				t.Fatal(err)
			}
			if err := os.WriteFile(filepath.Join(d, "memory.current"), fmt.Appendf(nil, "%d\n", curBytes), 0o644); err != nil {
				t.Fatal(err)
			}
			if statContent != "" {
				if err := os.WriteFile(filepath.Join(d, "memory.stat"), []byte(statContent), 0o644); err != nil {
					t.Fatal(err)
				}
			} else {
				_ = os.Remove(filepath.Join(d, "memory.stat"))
			}
		}
	}

	// Case 1: Pod with 16Gi limit + 15.8Gi memory.current where 12Gi is clean inactive_file page cache
	// passes preflight without false failure even on a 16Gi g2-standard-4 host where
	// elevateMemcgForEvacuation cannot relax memory.max!
	_ = os.WriteFile(meminfoPath, []byte("MemTotal:       16777216 kB\nMemAvailable:   12582912 kB\n"), 0o644)
	cleanStat := fmt.Sprintf("anon %d\nfile %d\nshmem 0\nfile_dirty 0\nfile_writeback 0\ninactive_anon 0\ninactive_file %d\n",
		3891*mib, 12*gib, 12*gib)
	writeCgroupState(16*gib, 16179*mib, cleanStat)
	if err := agent.checkPodCgroupCaptureHeadroom(context.Background(), pod1GPU, "cid-rc11", false); err != nil {
		t.Fatalf("expected 16Gi pod with 12Gi clean inactive_file page cache to pass on 16Gi g2-standard-4 host, got %v", err)
	}

	// Dirty/writeback file cache and shmem (inactive_anon) are NOT subtracted:
	dirtyStat := fmt.Sprintf("inactive_file %d\nfile_dirty %d\nfile_writeback %d\n", 12*gib, 8*gib, 4*gib)
	writeCgroupState(16*gib, 16179*mib, dirtyStat)
	if err := agent.checkPodCgroupCaptureHeadroom(context.Background(), pod1GPU, "cid-rc11", false); err == nil {
		t.Fatal("expected 12Gi dirty+writeback file cache not to be treated as reclaimable headroom")
	}

	// Case 2: Pod with 16Gi limit + 15.8Gi anonymous RSS (inactive_file = 0) on a 16Gi host
	// (MemAvailable = 4Gi <= 16Gi reserve) MUST fail preflight cleanly even when relaxMemcgOnEvacuate=true!
	_ = os.WriteFile(meminfoPath, []byte("MemTotal:       16777216 kB\nMemAvailable:   4194304 kB\n"), 0o644)
	anonStat := fmt.Sprintf("anon %d\nshmem %d\ninactive_anon %d\ninactive_file 0\nfile_dirty 0\nfile_writeback 0\n",
		3891*mib, 12*gib, 12*gib)
	writeCgroupState(16*gib, 16179*mib, anonStat)
	errTight := agent.checkPodCgroupCaptureHeadroom(context.Background(), pod1GPU, "cid-rc11", false)
	if errTight == nil || !strings.Contains(errTight.Error(), "cgroup memory headroom") {
		t.Fatalf("expected 16Gi pod with 15.8Gi anon RSS on 16Gi host (MemAvailable=4Gi) to fail preflight even with relaxMemcgOnEvacuate=true, got %v", errTight)
	}

	// Partial elevation (MemAvailable = 16.5Gi -> only 512MiB delta < 2816MiB required) ALSO fails cleanly!
	_ = os.WriteFile(meminfoPath, []byte("MemTotal:       33554432 kB\nMemAvailable:   17301504 kB\n"), 0o644)
	if errPartial := agent.checkPodCgroupCaptureHeadroom(context.Background(), pod1GPU, "cid-rc11", false); errPartial == nil {
		t.Fatal("expected partial 512 MiB elevation headroom (< 2816 MiB required) to fail preflight")
	}

	// Case 3: Pod with 16Gi limit + 15.8Gi anonymous RSS on a 64Gi host (MemAvailable = 40Gi)
	// passes preflight when relaxMemcgOnEvacuate=true because elevateMemcgForEvacuation has ample headroom!
	_ = os.WriteFile(meminfoPath, []byte("MemTotal:       67108864 kB\nMemAvailable:   41943040 kB\n"), 0o644)
	if err := agent.checkPodCgroupCaptureHeadroom(context.Background(), pod1GPU, "cid-rc11", false); err != nil {
		t.Fatalf("expected 16Gi pod with 15.8Gi anon RSS on 64Gi host (MemAvailable=40Gi) to pass with relaxMemcgOnEvacuate=true, got %v", err)
	}
	// Non-destructive capture (leaveRunning=true) never elevates memory.max, so 15.8Gi anon RSS still fails!
	if errLeave := agent.checkPodCgroupCaptureHeadroom(context.Background(), pod1GPU, "cid-rc11", true); errLeave == nil {
		t.Fatal("expected leaveRunning=true not to assume memcg elevation")
	}

	// Verify resolveCaptureUploaderReserveMiB + cuda.WithUploaderReserveMiB context wiring.
	prevBudget := gcsstore.NodeMemoryBudgetBytes()
	t.Cleanup(func() { gcsstore.SetNodeMemoryBudgetBytes(prevBudget) })
	gcsstore.SetNodeMemoryBudgetBytes(9 * gib)
	gotReserve := resolveCaptureUploaderReserveMiB(nil, nil)
	if gotReserve != 3686 {
		t.Fatalf("resolveCaptureUploaderReserveMiB(9 GiB budget) = %d, want 3686", gotReserve)
	}
	execCtx := cuda.WithUploaderReserveMiB(context.Background(), gotReserve)
	if fromCtx, ok := cuda.UploaderReserveMiBFromContext(execCtx); !ok || fromCtx != 3686 {
		t.Fatalf("UploaderReserveMiBFromContext = (%d, %t), want (3686, true)", fromCtx, ok)
	}
}

func TestP02AgentTargetAcceleratorStatusLifecycle(t *testing.T) {
	ctx := context.Background()
	origSleep := restoreBackoffSleepFn
	restoreBackoffSleepFn = func(_ context.Context, _ time.Duration) error { return nil }
	t.Cleanup(func() { restoreBackoffSleepFn = origSleep })

	rtxNode := &corev1.Node{
		ObjectMeta: metav1.ObjectMeta{
			Name: "gke-rtx-node-1",
			Labels: map[string]string{
				"cloud.google.com/gke-accelerator": "nvidia-rtx-pro-6000",
			},
		},
	}
	pod := &corev1.Pod{
		ObjectMeta: metav1.ObjectMeta{
			Name:      "accel-job-repl-1",
			Namespace: "default",
			UID:       "uid-accel-repl-1",
			Labels: map[string]string{
				workload.LabelEnabled:      "true",
				workload.LabelBatchJobName: "accel-job",
			},
			Annotations: map[string]string{
				workload.AnnotationFallbackPolicy: workload.FallbackColdRestart,
				"hibernaut.gke.io/migration-name": "accel-job",
			},
			OwnerReferences: []metav1.OwnerReference{{
				APIVersion:         "batch/v1",
				Kind:               "Job",
				Name:               "accel-job",
				UID:                "uid-accel-job",
				Controller:         ptr.To(true),
				BlockOwnerDeletion: ptr.To(true),
			}},
		},
		Spec: corev1.PodSpec{
			NodeName:   "gke-rtx-node-1",
			Containers: []corev1.Container{{Name: "trainer", Image: "pytorch:2.5"}},
		},
	}

	snapID := workload.FormatShardedSnapshotID("accel-job-0", time.Unix(1798000500, 0))
	sm := &unstructured.Unstructured{
		Object: map[string]interface{}{
			"apiVersion": "hibernaut.gke.io/v1alpha1",
			"kind":       "Hibernaut",
			"metadata": map[string]interface{}{
				"name":      "accel-job",
				"namespace": "default",
				"uid":       "uid-sm-accel",
			},
			"spec": map[string]interface{}{
				"workloadKind":   "Job",
				"workloadName":   "accel-job",
				"logicalKey":     "default/accel-job",
				"fallbackPolicy": "ColdRestart",
			},
			"status": map[string]interface{}{
				"phase":          "Migrating",
				"lastSnapshotID": snapID,
				"containerName":  "trainer",
			},
		},
	}

	scheme := runtime.NewScheme()
	listKinds := map[schema.GroupVersionResource]string{
		hibernautGVR: "HibernautList",
	}
	k8sClient := k8sfake.NewSimpleClientset(rtxNode, pod)
	dynClient := dynamicfake.NewSimpleDynamicClientWithCustomListKinds(scheme, listKinds, sm)

	agent := &HibernautAgent{
		cfg:       &types.AgentConfig{NodeName: "gke-rtx-node-1"},
		nodeName:  "gke-rtx-node-1",
		clientset: k8sClient,
		dynClient: dynClient,
		log:       logr.Discard(),
	}

	t.Setenv("HIBERNAUT_MAX_RESTORE_ATTEMPTS_PER_SNAPSHOT", "2")
	gpuMismatchErr := compat.NewIncompatibleError(compat.GatePreflight, []compat.Mismatch{{
		Check:  compat.CheckGPUModel,
		Source: "NVIDIA L4 x1",
		Target: "NVIDIA RTX PRO 6000 x1",
	}})

	// Attempt 1/2: records incompatibleAccelerators=["nvidia-rtx-pro-6000"] AND targetAccelerator="nvidia-l4".
	agent.handleRestoreAttemptFailure(ctx, pod, "", snapID, "trainer", "25ms", gpuMismatchErr, false, false, true)
	after1, err := dynClient.Resource(hibernautGVR).Namespace("default").Get(ctx, "accel-job", metav1.GetOptions{})
	if err != nil {
		t.Fatalf("Get Hibernaut after attempt 1: %v", err)
	}
	gotIncompat, _, _ := unstructured.NestedStringSlice(after1.Object, "status", "incompatibleAccelerators")
	gotTargetAccel, hasTargetAccel, _ := unstructured.NestedString(after1.Object, "status", "targetAccelerator")
	if len(gotIncompat) != 1 || gotIncompat[0] != "nvidia-rtx-pro-6000" {
		t.Fatalf("expected incompatibleAccelerators=[nvidia-rtx-pro-6000], got %v", gotIncompat)
	}
	if !hasTargetAccel || gotTargetAccel != "nvidia-l4" {
		t.Fatalf("expected targetAccelerator='nvidia-l4' inferred from checkpoint manifest mismatch, got (%q, %v)", gotTargetAccel, hasTargetAccel)
	}

	// Attempt 2/2 exhausts maxAttempts=2 -> ColdRestart clears both incompatibleAccelerators and targetAccelerator.
	pod2 := pod.DeepCopy()
	pod2.Name = "accel-job-repl-2"
	pod2.UID = "uid-accel-repl-2"
	if _, err := k8sClient.CoreV1().Pods("default").Create(ctx, pod2, metav1.CreateOptions{}); err != nil {
		t.Fatalf("Create pod2: %v", err)
	}
	agent.handleRestoreAttemptFailure(ctx, pod2, "", snapID, "trainer", "25ms", gpuMismatchErr, false, false, true)
	after2, err := dynClient.Resource(hibernautGVR).Namespace("default").Get(ctx, "accel-job", metav1.GetOptions{})
	if err != nil {
		t.Fatalf("Get Hibernaut after attempt 2: %v", err)
	}
	clearedIncompat, _, _ := unstructured.NestedStringSlice(after2.Object, "status", "incompatibleAccelerators")
	clearedTarget, hasClearedTarget, _ := unstructured.NestedString(after2.Object, "status", "targetAccelerator")
	if len(clearedIncompat) != 0 || hasClearedTarget || clearedTarget != "" {
		t.Fatalf("expected ColdRestart to clear incompatibleAccelerators and delete targetAccelerator, got incompat=%v target=(%q, %v)",
			clearedIncompat, clearedTarget, hasClearedTarget)
	}
}
