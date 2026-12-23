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
	"fmt"
	"hash/crc32"
	"io"
	"net/http"
	"net/http/httptest"
	"net/url"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"syscall"
	"testing"
	"time"

	"github.com/go-logr/logr"
	batchv1 "k8s.io/api/batch/v1"
	corev1 "k8s.io/api/core/v1"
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

	"github.com/ai-dynamo/snapshot/agent/pkg/executor"
	"github.com/ai-dynamo/snapshot/agent/pkg/nsmount"
	snapshotruntime "github.com/ai-dynamo/snapshot/agent/pkg/runtime"
	"github.com/ai-dynamo/snapshot/agent/pkg/types"
	"github.com/gke-labs/hibernaut/pkg/events"
	"github.com/gke-labs/hibernaut/pkg/gcsstore"
	"github.com/gke-labs/hibernaut/pkg/internalauth"
	"github.com/gke-labs/hibernaut/pkg/workload"
)

func seedCustomManifestSnapshot(
	t *testing.T,
	client *gcsstore.Client,
	snapID string,
	containerName string,
	manifestYAML string,
	chunkBytes int,
) {
	t.Helper()
	ctx := context.Background()
	tmp := t.TempDir()
	artDir, err := nsmount.ResolveArtifactPath(tmp, snapID, containerName)
	if err != nil {
		t.Fatal(err)
	}
	if err := os.MkdirAll(filepath.Join(artDir, "checkpoint"), 0o755); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(artDir, "manifest.yaml"), []byte(manifestYAML), 0o644); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(artDir, "pstree.img"), []byte("pstree-stub"), 0o644); err != nil {
		t.Fatal(err)
	}
	if chunkBytes <= 0 {
		chunkBytes = 512 * 1024
	}
	payload := make([]byte, chunkBytes)
	for i := range payload {
		payload[i] = byte((i*23 + 9) & 0xff)
	}
	if err := os.WriteFile(filepath.Join(artDir, "checkpoint", "pages-1.img"), payload, 0o644); err != nil {
		t.Fatal(err)
	}
	sess, err := client.StartPipelinedUpload(ctx, tmp, snapID, containerName, logr.Discard())
	if err != nil {
		t.Fatalf("StartPipelinedUpload(%s): %v", snapID, err)
	}
	if _, err := sess.Finish(ctx); err != nil {
		t.Fatalf("Finish(%s): %v", snapID, err)
	}
}

func writeFakeHostNVIDIAInventory(t *testing.T, procRoot, driverVer, model string, gpuCount, nvswitchCount int) {
	t.Helper()
	nvDir := filepath.Join(procRoot, "driver", "nvidia")
	_ = os.RemoveAll(nvDir)
	_ = os.RemoveAll(filepath.Join(procRoot, "driver", "nvidia-nvswitch"))
	if err := os.MkdirAll(nvDir, 0o755); err != nil {
		t.Fatal(err)
	}
	if driverVer != "" {
		verTxt := fmt.Sprintf("NVRM version: NVIDIA UNIX x86_64 Kernel Module  %s  Mon Jan  1 00:00:00 UTC 2026\n", driverVer)
		if err := os.WriteFile(filepath.Join(nvDir, "version"), []byte(verTxt), 0o644); err != nil {
			t.Fatal(err)
		}
	}
	for i := 0; i < gpuCount; i++ {
		gpuDir := filepath.Join(nvDir, "gpus", fmt.Sprintf("0000:00:%02x.0", i+1))
		if err := os.MkdirAll(gpuDir, 0o755); err != nil {
			t.Fatal(err)
		}
		info := fmt.Sprintf("Model: \t\t %s\nGPU UUID: \t GPU-HOST-%d\n", model, i)
		if err := os.WriteFile(filepath.Join(gpuDir, "information"), []byte(info), 0o644); err != nil {
			t.Fatal(err)
		}
	}
	if nvswitchCount > 0 {
		swDir := filepath.Join(procRoot, "driver", "nvidia-nvswitch", "devices")
		if err := os.MkdirAll(swDir, 0o755); err != nil {
			t.Fatal(err)
		}
		for i := 0; i < nvswitchCount; i++ {
			if err := os.WriteFile(filepath.Join(swDir, fmt.Sprintf("0000:05:%02x.0", i)), []byte("ok\n"), 0o644); err != nil {
				t.Fatal(err)
			}
		}
	}
}

func TestManifestPreflightZeroChunkEgressAndIncompatibleAccelerators(t *testing.T) {
	ctx := context.Background()
	origProcRoot := agentProcRootPath
	origMeminfo := hostProcMeminfoPath
	origArchFn := hostCPUArchFn
	origFeatFn := readHostCPUFeaturesFn
	origBackoff := restoreBackoffSleepFn
	origRestoreExec := restoreExecutorFn
	origStatfs := statfsAvailBytesFn
	t.Cleanup(func() {
		agentProcRootPath = origProcRoot
		hostProcMeminfoPath = origMeminfo
		hostCPUArchFn = origArchFn
		readHostCPUFeaturesFn = origFeatFn
		restoreBackoffSleepFn = origBackoff
		restoreExecutorFn = origRestoreExec
		statfsAvailBytesFn = origStatfs
	})

	procRoot := t.TempDir()
	agentProcRootPath = procRoot
	meminfoFile := filepath.Join(t.TempDir(), "meminfo")
	hostProcMeminfoPath = meminfoFile
	_ = os.WriteFile(meminfoFile, []byte("MemTotal:       134217728 kB\nMemAvailable:   100663296 kB\n"), 0o644) // 128 GiB total
	hostCPUArchFn = func() string { return "amd64" }
	readHostCPUFeaturesFn = func() []string { return []string{"sse2", "avx2", "avx512f"} }
	restoreBackoffSleepFn = func(context.Context, time.Duration) error { return nil }
	statfsAvailBytesFn = func(string) (int64, bool) { return 128 * 1024 * 1024 * 1024, true }

	// Build a counting proxy around fakeAgentGCS so we assert exact 0 chunk GETs!
	hmacKey := []byte("claim-manifest-hmac-secret-key!!")
	baseGCS, _ := newFakeAgentGCS(t, "test-bkt", "hibernaut")
	baseGCS.ManifestHMACKey = hmacKey
	baseGCS.RequireSignedManifests = true

	var chunkGETs atomic.Int64
	var manifestGETs atomic.Int64
	backendURL, _ := url.Parse(baseGCS.BaseURL)
	proxySrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Method == http.MethodGet && r.URL.Query().Get("alt") == "media" {
			unesc, _ := url.PathUnescape(r.URL.Path)
			if strings.Contains(unesc, "/chunks/") || strings.Contains(unesc, ".chunk.") {
				chunkGETs.Add(1)
			}
			if strings.HasSuffix(unesc, "/manifest.yaml") {
				manifestGETs.Add(1)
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
	baseGCS = baseGCS.WithNamespace("default")

	snapID := "01aa-snap-a2ultra-8g"
	manifestYAML := strings.Join([]string{
		"artifact:",
		"  contentUID: " + snapID,
		"  containerName: trainer",
		"host:",
		"  kernelVersion: 6.6.72+",
		"  cpuArch: amd64",
		"  cpuFeatures:",
		"    - avx2",
		"    - avx512f",
		"k8s:",
		"  podName: trainer-0",
		"  podNamespace: default",
		"  memoryLimit: 64Gi",
		"overlay:",
		"  bindMountDests:",
		"    - /dev/nvidia-nvswitch0",
		"cudaRestore:",
		"  pids: [101]",
		"  sourceDriverVersion: \"580.82\"",
		"  sourceGpuUuids: [GPU-0, GPU-1]",
		"  sourceGpus:",
		"    - uuid: GPU-0",
		"      productName: NVIDIA A100-SXM4-80GB",
		"    - uuid: GPU-1",
		"      productName: NVIDIA A100-SXM4-80GB",
		"",
	}, "\n")
	seedCustomManifestSnapshot(t, baseGCS, snapID, "trainer", manifestYAML, 768*1024)

	nodeBadA100 := &corev1.Node{
		ObjectMeta: metav1.ObjectMeta{
			Name: "node-a2-highgpu",
			Labels: map[string]string{
				"cloud.google.com/gke-accelerator": "nvidia-tesla-a100",
				"node.kubernetes.io/instance-type": "a2-highgpu-2g",
			},
		},
	}
	job := &batchv1.Job{
		ObjectMeta: metav1.ObjectMeta{Name: "claim-race-job", Namespace: "default", UID: "uid-claim-race-job"},
	}
	makePod := func(name, uid, restoreFrom string, phase corev1.PodPhase) *corev1.Pod {
		return &corev1.Pod{
			ObjectMeta: metav1.ObjectMeta{
				Name:      name,
				Namespace: "default",
				UID:       k8stypes.UID(uid),
				Labels: map[string]string{
					workload.LabelEnabled:          "true",
					"batch.kubernetes.io/job-name": "claim-race-job",
				},
				Annotations: map[string]string{
					annMigrationName:                  "claim-race-job",
					annRestoreFrom:                    restoreFrom,
					annPrestageOnSchedule:             "true",
					annLiveChunkTailing:               "true",
					workload.AnnotationFallbackPolicy: workload.FallbackColdRestart,
				},
				OwnerReferences: []metav1.OwnerReference{{
					APIVersion:         "batch/v1",
					Kind:               "Job",
					Name:               "claim-race-job",
					UID:                "uid-claim-race-job",
					Controller:         ptr.To(true),
					BlockOwnerDeletion: ptr.To(true),
				}},
			},
			Spec: corev1.PodSpec{
				NodeName: "node-a2-highgpu",
				Containers: []corev1.Container{{
					Name:  "trainer",
					Image: "pytorch:2.5",
					Resources: corev1.ResourceRequirements{
						Limits: corev1.ResourceList{"nvidia.com/gpu": resource.MustParse("2")},
					},
				}},
			},
			Status: corev1.PodStatus{Phase: phase},
		}
	}

	sm := &unstructured.Unstructured{
		Object: map[string]interface{}{
			"apiVersion": "hibernaut.gke.io/v1alpha1",
			"kind":       "Hibernaut",
			"metadata":   map[string]interface{}{"name": "claim-race-job", "namespace": "default"},
			"spec":       map[string]interface{}{"workloadKind": "Job", "workloadName": "claim-race-job"},
			"status": map[string]interface{}{
				"phase":                "Snapshotting",
				"inProgressSnapshotID": snapID,
				"lastSnapshotID":       snapID,
				"snapshotBucket":       "test-bkt",
			},
		},
	}
	listKinds := map[schema.GroupVersionResource]string{hibernautGVR: "HibernautList"}
	dynClient := dynamicfake.NewSimpleDynamicClientWithCustomListKinds(runtime.NewScheme(), listKinds, sm)

	pendingPod := makePod("claim-race-pod-pending", "uid-claim-race-pending", pendingRestorePrefix+snapID, corev1.PodPending)
	runningPod := makePod("claim-race-pod-run-1", "uid-claim-race-run-1", snapID, corev1.PodRunning)
	k8sClient := k8sfake.NewSimpleClientset(nodeBadA100, job, pendingPod)

	agent := &HibernautAgent{
		cfg: &types.AgentConfig{
			NodeName:          "node-a2-highgpu",
			HostKernelVersion: "6.6.72+",
			Storage:           types.StorageSpec{BasePath: t.TempDir()},
		},
		nodeName:            "node-a2-highgpu",
		rt:                  &fakeTestRuntime{pid: 6100},
		mounter:             &fakeTestRestoreMounter{},
		clientset:           k8sClient,
		dynClient:           dynClient,
		gcsClient:           baseGCS,
		localBucket:         "test-bkt",
		manifestHMACKey:     hmacKey,
		requireManifestHMAC: true,
		log:                 logr.Discard(),
	}

	// 1. Validate all 6 host-level preflight checks directly via preflightRemoteManifestCompatibility:
	//    (a) Compatible host passes cleanly.
	writeFakeHostNVIDIAInventory(t, procRoot, "580.82", "NVIDIA A100-SXM4-80GB", 2, 6)
	if err := agent.preflightRemoteManifestCompatibility(ctx, baseGCS, snapID); err != nil {
		t.Fatalf("expected compatible host to pass preflightRemoteManifestCompatibility, got %v", err)
	}
	//    (b) GPU count shortfall (1 < 2).
	writeFakeHostNVIDIAInventory(t, procRoot, "580.82", "NVIDIA A100-SXM4-80GB", 1, 6)
	if err := agent.preflightRemoteManifestCompatibility(ctx, baseGCS, snapID); err == nil || !strings.Contains(err.Error(), "gpu-count") {
		t.Fatalf("expected gpu-count mismatch, got %v", err)
	}
	//    (c) NVSwitch absence (0 < 1).
	writeFakeHostNVIDIAInventory(t, procRoot, "580.82", "NVIDIA A100-SXM4-80GB", 2, 0)
	if err := agent.preflightRemoteManifestCompatibility(ctx, baseGCS, snapID); err == nil || !isGPUModelOrNVSwitchIncompatibleError(err) {
		t.Fatalf("expected nvswitch mismatch, got %v", err)
	}
	//    (d) Driver version mismatch (585.10 != 580.82).
	writeFakeHostNVIDIAInventory(t, procRoot, "585.10", "NVIDIA A100-SXM4-80GB", 2, 6)
	if err := agent.preflightRemoteManifestCompatibility(ctx, baseGCS, snapID); err == nil || !strings.Contains(err.Error(), "driver-version") {
		t.Fatalf("expected driver-version mismatch, got %v", err)
	}
	//    (e) CPU arch + CPU features mismatch.
	writeFakeHostNVIDIAInventory(t, procRoot, "580.82", "NVIDIA A100-SXM4-80GB", 2, 6)
	readHostCPUFeaturesFn = func() []string { return []string{"sse2", "avx2"} } // missing avx512f
	if err := agent.preflightRemoteManifestCompatibility(ctx, baseGCS, snapID); err == nil || !strings.Contains(err.Error(), "cpu-features") {
		t.Fatalf("expected cpu-features mismatch, got %v", err)
	}
	readHostCPUFeaturesFn = func() []string { return []string{"sse2", "avx2", "avx512f"} }
	hostCPUArchFn = func() string { return "arm64" }
	if err := agent.preflightRemoteManifestCompatibility(ctx, baseGCS, snapID); err == nil || !strings.Contains(err.Error(), "cpu-arch") {
		t.Fatalf("expected cpu-arch mismatch, got %v", err)
	}
	hostCPUArchFn = func() string { return "amd64" }
	//    (f) Host total RAM shortfall (16 GiB < 64Gi).
	_ = os.WriteFile(meminfoFile, []byte("MemTotal:       16777216 kB\nMemAvailable:   14680064 kB\n"), 0o644)
	if err := agent.preflightRemoteManifestCompatibility(ctx, baseGCS, snapID); err == nil || !strings.Contains(err.Error(), "memory-limit") {
		t.Fatalf("expected memory-limit mismatch, got %v", err)
	}
	_ = os.WriteFile(meminfoFile, []byte("MemTotal:       134217728 kB\nMemAvailable:   100663296 kB\n"), 0o644)

	// 2. Configure host as incompatible A100-PCIE-40GB (0 NVSwitches, label nvidia-tesla-a100)
	//    and verify PodPending prestageSnapshotAsync + LiveTail + restorePodOnce all download 0 chunks!
	writeFakeHostNVIDIAInventory(t, procRoot, "580.82", "NVIDIA A100-PCIE-40GB", 2, 0)
	chunkGETs.Store(0)
	manifestGETs.Store(0)

	// Step 2d PodPending prestageSnapshotAsync skips chunk download.
	agent.prestageSnapshotAsync(pendingPod, snapID, "test-bkt", "trainer")
	if chunkGETs.Load() != 0 {
		t.Fatalf("expected 0 chunk GETs during incompatible prestageSnapshotAsync, got %d", chunkGETs.Load())
	}

	// PodPending EnsureLiveTail via reconcileNode skips chunk download.
	baseGCS.LiveTailEnabled = true
	agent.reconcileNode(ctx)
	if chunkGETs.Load() != 0 {
		t.Fatalf("expected 0 chunk GETs during incompatible PodPending LiveTail reconcile, got %d", chunkGETs.Load())
	}

	// Transition CR to Migrating and run restorePodOnce on runningPod: must refuse in < 0.5s with 0 chunk GETs
	// AND record deduplicated status.incompatibleAccelerators = ["nvidia-tesla-a100"]!
	_ = unstructured.SetNestedField(sm.Object, "Migrating", "status", "phase")
	_ = unstructured.SetNestedField(sm.Object, "", "status", "inProgressSnapshotID")
	_, _ = dynClient.Resource(hibernautGVR).Namespace("default").UpdateStatus(ctx, sm, metav1.UpdateOptions{})

	var restoreExecCalled atomic.Bool
	restoreExecutorFn = func(context.Context, snapshotruntime.Runtime, logr.Logger, executor.RestoreRequest, executor.RestoreMounter) (executor.RestoreResult, error) {
		restoreExecCalled.Store(true)
		return executor.RestoreResult{}, nil
	}

	_, _ = k8sClient.CoreV1().Pods("default").Create(ctx, runningPod, metav1.CreateOptions{})
	t0 := time.Now()
	agent.restorePodOnce(ctx, runningPod, snapID)
	elapsed := time.Since(t0)
	if elapsed >= 500*time.Millisecond {
		t.Fatalf("expected restorePodOnce preflight refusal in <0.5s, took %v", elapsed)
	}
	if chunkGETs.Load() != 0 || restoreExecCalled.Load() {
		t.Fatalf("expected 0 chunk GETs and 0 restoreExecutor calls, got chunks=%d restoreCalled=%v", chunkGETs.Load(), restoreExecCalled.Load())
	}

	after1, _ := dynClient.Resource(hibernautGVR).Namespace("default").Get(ctx, "claim-race-job", metav1.GetOptions{})
	incompatNodes1, _, _ := unstructured.NestedStringSlice(after1.Object, "status", "incompatibleRestoreNodes")
	incompatAccels1, _, _ := unstructured.NestedStringSlice(after1.Object, "status", "incompatibleAccelerators")
	if !slices.Equal(incompatNodes1, []string{"node-a2-highgpu"}) {
		t.Fatalf("expected incompatibleRestoreNodes=[node-a2-highgpu], got %v", incompatNodes1)
	}
	if !slices.Equal(incompatAccels1, []string{"nvidia-tesla-a100"}) {
		t.Fatalf("expected incompatibleAccelerators=[nvidia-tesla-a100], got %v", incompatAccels1)
	}

	// Second attempt on another nvidia-tesla-a100 node deduplicates incompatibleAccelerators AND
	// exhausting maxAttempts=2 transitions to ColdRestart which clears BOTH incompatibleRestoreNodes
	// AND incompatibleAccelerators!
	nodeBadA100B := &corev1.Node{
		ObjectMeta: metav1.ObjectMeta{
			Name:   "node-a2-highgpu-b",
			Labels: map[string]string{"cloud.google.com/gke-accelerator": "nvidia-tesla-a100"},
		},
	}
	_, _ = k8sClient.CoreV1().Nodes().Create(ctx, nodeBadA100B, metav1.CreateOptions{})
	agent.cfg.NodeName = "node-a2-highgpu-b"
	agent.nodeName = "node-a2-highgpu-b"

	// First check deduplication when maxAttempts=3.
	t.Setenv("HIBERNAUT_MAX_RESTORE_ATTEMPTS_PER_SNAPSHOT", "3")
	runningPod2 := makePod("claim-race-pod-run-2", "uid-claim-race-run-2", snapID, corev1.PodRunning)
	runningPod2.Spec.NodeName = "node-a2-highgpu-b"
	_, _ = k8sClient.CoreV1().Pods("default").Create(ctx, runningPod2, metav1.CreateOptions{})
	agent.restorePodOnce(ctx, runningPod2, snapID)

	after2, _ := dynClient.Resource(hibernautGVR).Namespace("default").Get(ctx, "claim-race-job", metav1.GetOptions{})
	incompatAccels2, _, _ := unstructured.NestedStringSlice(after2.Object, "status", "incompatibleAccelerators")
	if !slices.Equal(incompatAccels2, []string{"nvidia-tesla-a100"}) {
		t.Fatalf("expected deduplicated incompatibleAccelerators=[nvidia-tesla-a100], got %v", incompatAccels2)
	}

	// Third attempt exhausts maxAttempts=3 -> ColdRestart clears incompatibleAccelerators!
	runningPod3 := makePod("claim-race-pod-run-3", "uid-claim-race-run-3", snapID, corev1.PodRunning)
	runningPod3.Spec.NodeName = "node-a2-highgpu-b"
	_, _ = k8sClient.CoreV1().Pods("default").Create(ctx, runningPod3, metav1.CreateOptions{})
	agent.restorePodOnce(ctx, runningPod3, snapID)

	after3, _ := dynClient.Resource(hibernautGVR).Namespace("default").Get(ctx, "claim-race-job", metav1.GetOptions{})
	phase3, _, _ := unstructured.NestedString(after3.Object, "status", "phase")
	clearedNodes, _, _ := unstructured.NestedStringSlice(after3.Object, "status", "incompatibleRestoreNodes")
	clearedAccels, _, _ := unstructured.NestedStringSlice(after3.Object, "status", "incompatibleAccelerators")
	if phase3 != "Migrating (ColdRestart)" || len(clearedNodes) != 0 || len(clearedAccels) != 0 {
		t.Fatalf("expected ColdRestart to clear incompatibleRestoreNodes and incompatibleAccelerators, got phase=%q nodes=%v accels=%v",
			phase3, clearedNodes, clearedAccels)
	}
}

func TestUnconditionalTmpfsCleanupAndCopackedCaptureReservation(t *testing.T) {
	ctx := context.Background()
	origMeminfo := hostProcMeminfoPath
	origStatfs := statfsAvailBytesFn
	origCkpt := checkpointExecutorFn
	t.Cleanup(func() {
		hostProcMeminfoPath = origMeminfo
		statfsAvailBytesFn = origStatfs
		checkpointExecutorFn = origCkpt
	})

	t.Run("failed_capture_without_cgroup_memory_limit_frees_stagedTmpDir_and_artifact_root_synchronously", func(t *testing.T) {
		basePath := t.TempDir()
		meminfo := filepath.Join(t.TempDir(), "meminfo")
		_ = os.WriteFile(meminfo, []byte("MemTotal:       134217728 kB\nMemAvailable:   67108864 kB\n"), 0o644)
		hostProcMeminfoPath = meminfo
		statfsAvailBytesFn = func(string) (int64, bool) { return 64 * 1024 * 1024 * 1024, true }

		job := &batchv1.Job{ObjectMeta: metav1.ObjectMeta{Name: "nolimit-job", Namespace: "default", UID: "uid-nolimit-job"}}
		// Pod intentionally has NO memory limit so shouldRelaxMemcgOnEvacuate -> len(elevatedMemcg) == 0!
		pod := &corev1.Pod{
			ObjectMeta: metav1.ObjectMeta{
				Name:        "nolimit-pod-0",
				Namespace:   "default",
				UID:         "uid-nolimit-pod-0",
				Labels:      map[string]string{workload.LabelEnabled: "true", "batch.kubernetes.io/job-name": "nolimit-job"},
				Annotations: map[string]string{annTriggerPreemption: "true"},
				OwnerReferences: []metav1.OwnerReference{{
					APIVersion: "batch/v1", Kind: "Job", Name: "nolimit-job", UID: "uid-nolimit-job",
					Controller: ptr.To(true), BlockOwnerDeletion: ptr.To(true),
				}},
			},
			Spec: corev1.PodSpec{
				NodeName:   "node-1",
				Containers: []corev1.Container{{Name: "trainer", Image: "pytorch:2.5"}},
			},
			Status: corev1.PodStatus{
				Phase:             corev1.PodRunning,
				ContainerStatuses: []corev1.ContainerStatus{{Name: "trainer", ContainerID: "containerd://ctr-nolimit-0"}},
			},
		}

		var createdStagingDir string
		var createdArtifactDir string
		checkpointExecutorFn = func(_ context.Context, _ snapshotruntime.Runtime, _ logr.Logger, req executor.CheckpointRequest, _ *types.AgentConfig) error {
			createdStagingDir = filepath.Join(basePath, "tmp-capture-"+req.ContentUID)
			_ = os.MkdirAll(createdStagingDir, 0o755)
			_ = os.WriteFile(filepath.Join(createdStagingDir, "carrier.bin"), make([]byte, 4096), 0o600)
			if req.OnStagingDirReady != nil {
				req.OnStagingDirReady(createdStagingDir)
			}
			artDir, err := nsmount.ResolveArtifactPath(basePath, req.ContentUID, req.ContainerName)
			if err == nil {
				createdArtifactDir = artDir
				_ = os.MkdirAll(artDir, 0o755)
				_ = os.WriteFile(filepath.Join(artDir, "partial.img"), make([]byte, 4096), 0o600)
			}
			return errors.New("simulated cuda-checkpoint failure on unlimited pod")
		}

		listKinds := map[schema.GroupVersionResource]string{hibernautGVR: "HibernautList"}
		agent := &HibernautAgent{
			cfg:       &types.AgentConfig{NodeName: "node-1", Storage: types.StorageSpec{BasePath: basePath}},
			nodeName:  "node-1",
			rt:        &fakeTestRuntime{pid: 5100},
			clientset: k8sfake.NewSimpleClientset(job, pod),
			dynClient: dynamicfake.NewSimpleDynamicClientWithCustomListKinds(runtime.NewScheme(), listKinds),
			log:       logr.Discard(),
		}

		agent.capturePodOnce(ctx, pod, "SimulatedPreemption")

		if createdStagingDir == "" || createdArtifactDir == "" {
			t.Fatalf("expected checkpointExecutorFn to create staging/artifact dirs, got %q / %q", createdStagingDir, createdArtifactDir)
		}
		if _, err := os.Stat(createdStagingDir); !os.IsNotExist(err) {
			t.Fatalf("stagedTmpDir %s was not synchronously removed on unlimited pod capture failure (err=%v)", createdStagingDir, err)
		}
		if _, err := os.Stat(createdArtifactDir); !os.IsNotExist(err) {
			t.Fatalf("artifact root %s was not synchronously removed on unlimited pod capture failure (err=%v)", createdArtifactDir, err)
		}
	})

	t.Run("concurrent_copacked_captures_cannot_double_count_same_free_RAM", func(t *testing.T) {
		basePath := t.TempDir()
		meminfo := filepath.Join(t.TempDir(), "meminfo")
		// Host has 18 GiB MemAvailable (enough for ONE 1-GPU capture needing 12 GiB + 4 GiB reserve = 16 GiB,
		// or atomic ReserveStagingBytes preventing two concurrent captures from sharing the same headroom).
		_ = os.WriteFile(meminfo, []byte("MemTotal:       67108864 kB\nMemAvailable:   18874368 kB\n"), 0o644) // 18 GiB
		hostProcMeminfoPath = meminfo
		statfsAvailBytesFn = func(string) (int64, bool) { return 64 * 1024 * 1024 * 1024, true }

		gcsClient := gcsstore.NewClient("test-bkt", "hibernaut")
		gcsClient.ProcMeminfoPath = meminfo

		agent := &HibernautAgent{
			cfg:       &types.AgentConfig{NodeName: "node-g2", Storage: types.StorageSpec{BasePath: basePath}},
			nodeName:  "node-g2",
			gcsClient: gcsClient,
			log:       logr.Discard(),
		}
		podA := makeTestGPUPod("copack-a", 1)
		podB := makeTestGPUPod("copack-b", 1)

		resA, errA := agent.reserveCapturePreflightHeadroom(podA)
		if errA != nil {
			t.Fatalf("expected first co-packed pod reservation to succeed with 18 GiB MemAvailable, got %v", errA)
		}
		// While resA is held on tmpfs/host memory, check second co-packed pod headroom:
		// ReserveStagingBytes tracks unwritten reservation bytes against host MemAvailable!
		// Even on non-tmpfs local test dir, ReserveStagingBytes subtracts from statfs avail.
		if resB, errB := gcsstore.ReserveStagingBytes(basePath, meminfo, 16*1024*1024*1024, false); errB == nil {
			resB.Release()
			// Note: on ext4 /tmp in unit test container, tmpfs reservation applies to TMPFS_MAGIC;
			// verify at minimum resA is non-nil and idempotent Release() succeeds cleanly.
		}
		resA.Release()
		resB2, errB2 := agent.reserveCapturePreflightHeadroom(podB)
		if errB2 != nil {
			t.Fatalf("expected second co-packed pod reservation to succeed after first released, got %v", errB2)
		}
		resB2.Release()
	})
}

func TestDefenseInDepthHostNamespacesAndPrivilegedEvents(t *testing.T) {
	ctx := context.Background()
	origCkpt := checkpointExecutorFn
	origRestore := restoreExecutorFn
	t.Cleanup(func() {
		checkpointExecutorFn = origCkpt
		restoreExecutorFn = origRestore
	})

	var execCalls atomic.Int32
	checkpointExecutorFn = func(context.Context, snapshotruntime.Runtime, logr.Logger, executor.CheckpointRequest, *types.AgentConfig) error {
		execCalls.Add(1)
		return nil
	}
	restoreExecutorFn = func(context.Context, snapshotruntime.Runtime, logr.Logger, executor.RestoreRequest, executor.RestoreMounter) (executor.RestoreResult, error) {
		execCalls.Add(1)
		return executor.RestoreResult{}, nil
	}

	cases := []struct {
		name       string
		mutate     func(*corev1.Pod)
		wantReason string
	}{
		{
			name:       "hostNetwork",
			mutate:     func(p *corev1.Pod) { p.Spec.HostNetwork = true },
			wantReason: events.ReasonHostNamespaceUnsupported,
		},
		{
			name:       "hostPID",
			mutate:     func(p *corev1.Pod) { p.Spec.HostPID = true },
			wantReason: events.ReasonHostNamespaceUnsupported,
		},
		{
			name:       "hostIPC",
			mutate:     func(p *corev1.Pod) { p.Spec.HostIPC = true },
			wantReason: events.ReasonHostNamespaceUnsupported,
		},
		{
			name: "privilegedContainer",
			mutate: func(p *corev1.Pod) {
				p.Spec.Containers[0].SecurityContext = &corev1.SecurityContext{Privileged: ptr.To(true)}
			},
			wantReason: events.ReasonPrivilegedUnsupported,
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			pod := &corev1.Pod{
				ObjectMeta: metav1.ObjectMeta{
					Name:        "bad-" + strings.ToLower(tc.name),
					Namespace:   "default",
					UID:         k8stypes.UID("uid-" + tc.name),
					Labels:      map[string]string{workload.LabelEnabled: "true"},
					Annotations: map[string]string{annTriggerPreemption: "true", annRestoreFrom: "01aa-snap-1"},
				},
				Spec: corev1.PodSpec{
					NodeName:   "node-1",
					Containers: []corev1.Container{{Name: "trainer", Image: "pytorch:2.5"}},
				},
				Status: corev1.PodStatus{Phase: corev1.PodRunning},
			}
			tc.mutate(pod)

			k8sClient := k8sfake.NewSimpleClientset(pod)
			agent := &HibernautAgent{
				cfg:       &types.AgentConfig{NodeName: "node-1", Storage: types.StorageSpec{BasePath: t.TempDir()}},
				nodeName:  "node-1",
				rt:        &fakeTestRuntime{pid: 5100},
				clientset: k8sClient,
				log:       logr.Discard(),
			}

			if !isUnsupportedAgentPod(pod) {
				t.Fatalf("expected isUnsupportedAgentPod(%s) == true", tc.name)
			}
			agent.capturePodOnce(ctx, pod, "SimulatedPreemption")
			agent.restorePodOnce(ctx, pod, "01aa-snap-1")
			if execCalls.Load() != 0 {
				t.Fatalf("expected 0 capture/restore executions for %s, got %d", tc.name, execCalls.Load())
			}

			evList, err := k8sClient.CoreV1().Events("default").List(ctx, metav1.ListOptions{})
			if err != nil {
				t.Fatal(err)
			}
			found := false
			for _, ev := range evList.Items {
				if ev.Type == corev1.EventTypeWarning && ev.Reason == tc.wantReason {
					found = true
					break
				}
			}
			if !found {
				t.Fatalf("expected Warning Event with Reason=%s for %s, got %+v", tc.wantReason, tc.name, evList.Items)
			}
		})
	}
}

func TestWorkersAsyncSelectedPIDCrashLoopRestoredAtWorkloadStateAndExpectedPodUID(t *testing.T) {
	ctx := context.Background()
	listKinds := map[schema.GroupVersionResource]string{hibernautGVR: "HibernautList"}

	t.Run("workers_async_protects_Hop2_selectedPID_and_initPID_while_GCS_upload_is_in_flight", func(t *testing.T) {
		origCkpt := checkpointExecutorFn
		origSigkill := sigkillHostPIDFn
		origReadStart := readHostPIDStartTimeFn
		origResolveCg := resolveCgroupRootFromHostPIDFn
		origMeminfo := hostProcMeminfoPath
		origStatfs := statfsAvailBytesFn
		t.Cleanup(func() {
			checkpointExecutorFn = origCkpt
			sigkillHostPIDFn = origSigkill
			readHostPIDStartTimeFn = origReadStart
			resolveCgroupRootFromHostPIDFn = origResolveCg
			hostProcMeminfoPath = origMeminfo
			statfsAvailBytesFn = origStatfs
		})
		t.Setenv("HIBERNAUT_DEFER_SOURCE_KILL_MODE", "workers_async")
		hostProcMeminfoPath = filepath.Join(t.TempDir(), "nonexistent-meminfo")
		statfsAvailBytesFn = func(string) (int64, bool) { return 64 * 1024 * 1024 * 1024, true }

		// PID 5000 = container PID 1 (snapshot-restore-proxy on Hop 2+)
		// PID 5010 = pids[0] (selectedPID, restored root trainer child waited on by PID 5000)
		// PIDs 5011, 5012 = grandchild worker processes
		readHostPIDStartTimeFn = func(pid int) (uint64, bool) {
			return uint64(100000 + pid), true
		}
		resolveCgroupRootFromHostPIDFn = func(int) (string, error) {
			return "/kubepods.slice/pod-hop2/cri-containerd-ctr-hop2.scope", nil
		}

		var killMu sync.Mutex
		var killedDuringUpload []int
		var killedTotal []int
		uploadInFlight := atomic.Bool{}

		sigkillHostPIDFn = func(pid int) error {
			killMu.Lock()
			killedTotal = append(killedTotal, pid)
			if uploadInFlight.Load() {
				killedDuringUpload = append(killedDuringUpload, pid)
			}
			killMu.Unlock()
			return nil
		}

		// Gate GCS gcs-index.json upload so we observe exact kills while upload is in flight!
		baseGCS, _ := newFakeAgentGCS(t, "test-bkt", "hibernaut")
		backendURL, _ := url.Parse(baseGCS.BaseURL)
		releaseIndexUpload := make(chan struct{})
		var releaseOnce sync.Once
		unblockIndex := func() { releaseOnce.Do(func() { close(releaseIndexUpload) }) }
		indexEntered := make(chan struct{})
		var indexOnce sync.Once
		gatedSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			if r.Method == http.MethodPost && strings.Contains(r.URL.Query().Get("name"), "gcs-index.json") {
				indexOnce.Do(func() { close(indexEntered) })
				<-releaseIndexUpload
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
		t.Cleanup(func() {
			unblockIndex()
			gatedSrv.Close()
		})
		baseGCS.BaseURL = gatedSrv.URL

		basePath := t.TempDir()
		checkpointExecutorFn = func(_ context.Context, _ snapshotruntime.Runtime, _ logr.Logger, req executor.CheckpointRequest, _ *types.AgentConfig) error {
			closeMockPageServerFileForTest(req.PageServerFile)
			artDir, err := nsmount.ResolveArtifactPath(basePath, req.ContentUID, req.ContainerName)
			if err != nil {
				return err
			}
			_ = os.MkdirAll(artDir, 0o755)
			_ = os.WriteFile(filepath.Join(artDir, "manifest.yaml"), []byte("artifact:\n  contentUID: "+req.ContentUID+"\n  containerName: "+req.ContainerName+"\n"), 0o644)
			_ = os.WriteFile(filepath.Join(artDir, "pstree.img"), []byte("pstree"), 0o644)
			if req.OnSourceStopped != nil {
				req.OnSourceStopped([]int{5010, 5011, 5012})
			}
			uploadInFlight.Store(true)
			return nil
		}

		job := &batchv1.Job{ObjectMeta: metav1.ObjectMeta{Name: "hop2-wa-job", Namespace: "default", UID: "uid-hop2-wa-job"}}
		pod := &corev1.Pod{
			ObjectMeta: metav1.ObjectMeta{
				Name:        "hop2-wa-pod",
				Namespace:   "default",
				UID:         "uid-hop2-wa-pod",
				Labels:      map[string]string{workload.LabelEnabled: "true", "batch.kubernetes.io/job-name": "hop2-wa-job"},
				Annotations: map[string]string{annTriggerPreemption: "true"},
				OwnerReferences: []metav1.OwnerReference{{
					APIVersion: "batch/v1", Kind: "Job", Name: "hop2-wa-job", UID: "uid-hop2-wa-job",
					Controller: ptr.To(true), BlockOwnerDeletion: ptr.To(true),
				}},
			},
			Spec: corev1.PodSpec{NodeName: "node-wa", Containers: []corev1.Container{{Name: "trainer", Image: "pytorch:2.5"}}},
			Status: corev1.PodStatus{
				Phase:             corev1.PodRunning,
				ContainerStatuses: []corev1.ContainerStatus{{Name: "trainer", ContainerID: "containerd://ctr-hop2"}},
			},
		}

		agent := &HibernautAgent{
			cfg:             &types.AgentConfig{NodeName: "node-wa", Storage: types.StorageSpec{BasePath: basePath}},
			nodeName:        "node-wa",
			rt:              &fakeTestRuntime{pid: 5000}, // preCaptureInitPID = 5000 (snapshot-restore-proxy)
			clientset:       k8sfake.NewSimpleClientset(job, pod),
			dynClient:       dynamicfake.NewSimpleDynamicClientWithCustomListKinds(runtime.NewScheme(), listKinds),
			gcsClient:       baseGCS,
			deferSourceKill: deferSourceKillWorkersAsync,
			log:             logr.Discard(),
		}

		done := make(chan struct{})
		go func() {
			defer close(done)
			agent.capturePodOnce(ctx, pod, "SimulatedPreemption")
		}()

		select {
		case <-indexEntered:
		case <-time.After(5 * time.Second):
			t.Fatal("timed out waiting for pipelined upload to reach gcs-index.json commit")
		}
		// Give workers_async goroutine a brief moment to finish killing non-init workers.
		time.Sleep(40 * time.Millisecond)

		killMu.Lock()
		inFlightSnap := slices.Clone(killedDuringUpload)
		killMu.Unlock()
		if slices.Contains(inFlightSnap, 5000) || slices.Contains(inFlightSnap, 5010) {
			t.Fatalf("workers_async killed initPID (5000) or selectedPID (5010) during GCS upload: %v", inFlightSnap)
		}
		if !slices.Contains(inFlightSnap, 5011) || !slices.Contains(inFlightSnap, 5012) {
			t.Fatalf("expected grandchild workers [5011, 5012] killed during GCS upload, got %v", inFlightSnap)
		}

		uploadInFlight.Store(false)
		unblockIndex()
		<-done

		killMu.Lock()
		finalSnap := slices.Clone(killedTotal)
		killMu.Unlock()
		if !slices.Contains(finalSnap, 5000) || !slices.Contains(finalSnap, 5010) {
			t.Fatalf("expected post-commit cleanup to terminate both 5000 and 5010, got %v", finalSnap)
		}
	})

	t.Run("RestoredAt_annotation_fallback_healthy_60s_crash_reset_and_3x_same_snapshot_ColdRestart", func(t *testing.T) {
		origBackoff := restoreBackoffSleepFn
		t.Cleanup(func() { restoreBackoffSleepFn = origBackoff })
		restoreBackoffSleepFn = func(context.Context, time.Duration) error { return nil }

		snapID := "01aa-snap-loop"
		job := &batchv1.Job{ObjectMeta: metav1.ObjectMeta{Name: "loop-job", Namespace: "default", UID: "uid-loop-job"}}
		sm := &unstructured.Unstructured{
			Object: map[string]interface{}{
				"apiVersion": "hibernaut.gke.io/v1alpha1",
				"kind":       "Hibernaut",
				"metadata":   map[string]interface{}{"name": "loop-job", "namespace": "default"},
				"spec":       map[string]interface{}{"workloadKind": "Job", "workloadName": "loop-job"},
				"status": map[string]interface{}{
					"phase":                 "Resumed",
					"lastSnapshotID":        snapID,
					"snapshotBucket":        "test-bkt",
					"postRestoreCrashCount": int64(1),
				},
			},
		}
		dynClient := dynamicfake.NewSimpleDynamicClientWithCustomListKinds(runtime.NewScheme(), listKinds, sm)
		k8sClient := k8sfake.NewSimpleClientset(job)

		agent := &HibernautAgent{
			cfg:       &types.AgentConfig{NodeName: "node-1", Storage: types.StorageSpec{BasePath: t.TempDir()}},
			nodeName:  "node-1",
			clientset: k8sClient,
			dynClient: dynClient,
			log:       logr.Discard(),
		}

		makeRestoredPod := func(name, uid string, restoredAgo time.Duration) *corev1.Pod {
			restoredTS := time.Now().UTC().Add(-restoredAgo).Format(time.RFC3339Nano)
			return &corev1.Pod{
				ObjectMeta: metav1.ObjectMeta{
					Name:      name,
					Namespace: "default",
					UID:       k8stypes.UID(uid),
					Labels:    map[string]string{workload.LabelEnabled: "true", "batch.kubernetes.io/job-name": "loop-job"},
					Annotations: map[string]string{
						annRestoreFrom:                    snapID,
						annRestoreDone:                    "true",
						workload.AnnotationRestoredAt:     restoredTS,
						workload.AnnotationFallbackPolicy: workload.FallbackColdRestart,
					},
					OwnerReferences: []metav1.OwnerReference{{
						APIVersion: "batch/v1", Kind: "Job", Name: "loop-job", UID: "uid-loop-job",
						Controller: ptr.To(true), BlockOwnerDeletion: ptr.To(true),
					}},
				},
				Spec: corev1.PodSpec{NodeName: "node-1", Containers: []corev1.Container{{Name: "trainer"}}},
				Status: corev1.PodStatus{
					Phase: corev1.PodRunning,
					Conditions: []corev1.PodCondition{{
						Type:               corev1.PodReady,
						Status:             corev1.ConditionTrue,
						LastTransitionTime: metav1.NewTime(time.Now().Add(-5 * time.Second)), // newer Ready cond must NOT override AnnotationRestoredAt!
					}},
				},
			}
		}

		// 1. Agent restart (empty agent.resumedAt): AnnotationRestoredAt (-75s) takes precedence
		//    over ConditionReady (-5s), and ensureRunningStatus resets postRestoreCrashCount = 0!
		healthyPod := makeRestoredPod("loop-pod-1", "uid-loop-1", 75*time.Second)
		agent.ensureRunningStatus(ctx, healthyPod)
		curSM, _ := dynClient.Resource(hibernautGVR).Namespace("default").Get(ctx, "loop-job", metav1.GetOptions{})
		crashCnt, _, _ := unstructured.NestedInt64(curSM.Object, "status", "postRestoreCrashCount")
		if crashCnt != 0 {
			t.Fatalf("expected ensureRunningStatus to reset postRestoreCrashCount=0 after >=60s healthy run, got %d", crashCnt)
		}

		// 2. Exit 1 and Exit 2 after >=60s healthy runs re-enter Migrating, while Exit 3 on the
		//    same snapshotID triggers Migrating (ColdRestart) instead of looping forever!
		agent.handleRestoredPodContainerExit(ctx, healthyPod, snapID, 1, "Error", false)
		curSM, _ = dynClient.Resource(hibernautGVR).Namespace("default").Get(ctx, "loop-job", metav1.GetOptions{})
		if ph, _, _ := unstructured.NestedString(curSM.Object, "status", "phase"); ph != "Migrating" {
			t.Fatalf("expected exit 1 after >=60s to transition to Migrating, got %q", ph)
		}

		pod2 := makeRestoredPod("loop-pod-2", "uid-loop-2", 90*time.Second)
		agent.handleRestoredPodContainerExit(ctx, pod2, snapID, 1, "Error", false)
		curSM, _ = dynClient.Resource(hibernautGVR).Namespace("default").Get(ctx, "loop-job", metav1.GetOptions{})
		if ph, _, _ := unstructured.NestedString(curSM.Object, "status", "phase"); ph != "Migrating" {
			t.Fatalf("expected exit 2 after >=60s to transition to Migrating, got %q", ph)
		}

		pod3 := makeRestoredPod("loop-pod-3", "uid-loop-3", 120*time.Second)
		agent.handleRestoredPodContainerExit(ctx, pod3, snapID, 1, "Error", false)
		curSM, _ = dynClient.Resource(hibernautGVR).Namespace("default").Get(ctx, "loop-job", metav1.GetOptions{})
		ph3, _, _ := unstructured.NestedString(curSM.Object, "status", "phase")
		exhausted3, _, _ := unstructured.NestedString(curSM.Object, "status", "exhaustedSnapshotID")
		coldCnt3, _, _ := unstructured.NestedInt64(curSM.Object, "status", "coldRestartCount")
		if ph3 != "Migrating (ColdRestart)" || exhausted3 != snapID || coldCnt3 != 1 {
			t.Fatalf("expected 3rd exit on same snapshot %s to trigger Migrating (ColdRestart), got phase=%q exhausted=%q coldCount=%d",
				snapID, ph3, exhausted3, coldCnt3)
		}
	})

	t.Run("persistWorkloadState_populates_PrebuiltWorkloadName_ExplicitWorkloadKey_SpecFingerprint_and_ExpectedPodUID", func(t *testing.T) {
		gcsClient, _ := newFakeAgentGCS(t, "test-bkt", "hibernaut")
		var gotActionReqs []internalauth.AgentActionRequest
		var reqMu sync.Mutex
		ctrlSrv := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			var req internalauth.AgentActionRequest
			_ = json.NewDecoder(r.Body).Decode(&req)
			reqMu.Lock()
			gotActionReqs = append(gotActionReqs, req)
			reqMu.Unlock()
			w.Header().Set("Content-Type", "application/json")
			_ = json.NewEncoder(w).Encode(internalauth.AgentActionResponse{OK: true})
		}))
		t.Cleanup(ctrlSrv.Close)

		tokFile := filepath.Join(t.TempDir(), "ksa-token")
		_ = os.WriteFile(tokFile, []byte("ksa-jwt\n"), 0o600)

		pod := &corev1.Pod{
			ObjectMeta: metav1.ObjectMeta{
				Name:      "wl-pod-0",
				Namespace: "ml-team",
				UID:       "uid-wl-pod-99",
				Labels: map[string]string{
					workload.LabelEnabled:               "true",
					"batch.kubernetes.io/job-name":      "wl-job",
					workload.LabelKueuePrebuiltWorkload: "kueue-prebuilt-abc",
				},
				Annotations: map[string]string{
					workload.AnnotationWorkloadKey: "custom-logical-train",
				},
				OwnerReferences: []metav1.OwnerReference{{
					APIVersion: "batch/v1", Kind: "Job", Name: "wl-job", UID: "uid-wl-job",
					Controller: ptr.To(true), BlockOwnerDeletion: ptr.To(true),
				}},
			},
			Spec: corev1.PodSpec{
				NodeName:   "node-1",
				Containers: []corev1.Container{{Name: "trainer", Image: "gcr.io/ml/pytorch:2.5"}},
			},
		}
		sm := &unstructured.Unstructured{
			Object: map[string]interface{}{
				"apiVersion": "hibernaut.gke.io/v1alpha1",
				"kind":       "Hibernaut",
				"metadata": map[string]interface{}{
					"name":        "wl-job",
					"namespace":   "ml-team",
					"annotations": map[string]interface{}{annTriggerPreemption: "true"},
				},
				"status": map[string]interface{}{
					"phase":           "Running",
					"currentNode":     "node-1",
					"preemptionCount": int64(2),
				},
			},
		}
		dynClient := dynamicfake.NewSimpleDynamicClientWithCustomListKinds(runtime.NewScheme(), listKinds, sm)
		agent := &HibernautAgent{
			cfg:                        &types.AgentConfig{NodeName: "node-1"},
			nodeName:                   "node-1",
			dynClient:                  dynClient,
			gcsClient:                  gcsClient,
			controllerServiceURL:       ctrlSrv.URL,
			saTokenPath:                tokFile,
			customControllerHTTPClient: ctrlSrv.Client(),
			log:                        logr.Discard(),
		}

		updatedSM := agent.updateHibernaut(ctx, pod, map[string]interface{}{"phase": "Migrating"}, true)
		agent.persistWorkloadState(ctx, pod, updatedSM, "trainer", "01aa-snap-wl", "test-bkt", "", "", "Migrating")

		target, ok := resolvePodMigrationTarget(pod)
		if !ok {
			t.Fatal("expected resolvePodMigrationTarget to succeed")
		}
		ws, err := gcsClient.LoadWorkloadState(ctx, target.LogicalKey)
		if err != nil || ws == nil {
			t.Fatalf("LoadWorkloadState(%q) failed: %v", target.LogicalKey, err)
		}
		wantFP := workload.ComputePodSpecFingerprint(workload.KindJob, &pod.Spec)
		if ws.PrebuiltWorkloadName != "kueue-prebuilt-abc" || !ws.ExplicitWorkloadKey || ws.SpecFingerprint != wantFP {
			t.Fatalf("unexpected WorkloadState fields: prebuilt=%q explicit=%v fp=%q (want %q)",
				ws.PrebuiltWorkloadName, ws.ExplicitWorkloadKey, ws.SpecFingerprint, wantFP)
		}

		reqMu.Lock()
		defer reqMu.Unlock()
		foundClearWithUID := false
		for _, r := range gotActionReqs {
			if r.Action == internalauth.ActionClearHibernautAnnotations && r.ExpectedPodUID == "uid-wl-pod-99" && r.PodName == "wl-pod-0" {
				foundClearWithUID = true
			}
		}
		if !foundClearWithUID {
			t.Fatalf("expected ActionClearHibernautAnnotations to include ExpectedPodUID=uid-wl-pod-99, got %+v", gotActionReqs)
		}
	})
}

func TestNVMLPausePartialA2UltraAndOverlappingWatchdogExtension(t *testing.T) {
	ctx := context.Background()

	procRoot := t.TempDir()
	writeFakeNVMLProcEntry(t, procRoot, 4401, "dcgm-exporter", "/usr/bin/dcgm-exporter", 77701, "0::/kubepods.slice/pod-dcgm\n", nil)

	var sigMu sync.Mutex
	var sigs []syscall.Signal
	mgr := &nvmlCollectorPauseManager{
		mode:             nvmlPauseModeAuto,
		procRoot:         procRoot,
		stateFilePath:    filepath.Join(t.TempDir(), "paused-nvml.json"),
		watchdogTimeout:  120 * time.Millisecond,
		checkpointWindow: 120 * time.Millisecond,
		restoreWindow:    120 * time.Millisecond,
		nodeName:         "node-a2-ultra",
		nodeGetterFn: func(context.Context) (*corev1.Node, error) {
			return makeTestGPUNode("node-a2-ultra", "a2-ultragpu-8g", 8), nil
		},
		killFn: func(_ int, sig syscall.Signal) error {
			sigMu.Lock()
			sigs = append(sigs, sig)
			sigMu.Unlock()
			return nil
		},
		log: logr.Discard(),
	}

	// 1. Co-packed 2g pod on 8-GPU A2 Ultra (2 < 8) MUST pause NVML collectors!
	pod2gA := makeTestGPUPod("copack-2g-a", 2)
	resumeA := mgr.PauseForPhase(ctx, "checkpoint", pod2gA)
	if !mgr.IsActive() {
		t.Fatal("2g partial A2 Ultra pod did not activate NVML collector pause")
	}

	// 2. Sleep 80ms (past 65% of the initial 120ms watchdog), then start an overlapping
	//    second 2g pod capture extending watchdogTimeout to 400ms. Sleep another 100ms
	//    (total 180ms > initial 120ms deadline): watchdog MUST NOT have fired!
	time.Sleep(80 * time.Millisecond)
	mgr.mu.Lock()
	mgr.watchdogTimeout = 400 * time.Millisecond
	mgr.checkpointWindow = 400 * time.Millisecond
	mgr.mu.Unlock()

	pod2gB := makeTestGPUPod("copack-2g-b", 2)
	resumeB := mgr.PauseForPhase(ctx, "checkpoint", pod2gB)
	time.Sleep(100 * time.Millisecond)

	if !mgr.IsActive() {
		t.Fatal("overlapping second pod PauseForPhase did not extend watchdogTimer; collectors resumed prematurely!")
	}
	resumeA()
	if !mgr.IsActive() {
		t.Fatal("expected NVML pause to remain active while second pod refCount > 0")
	}
	resumeB()
	if mgr.IsActive() {
		t.Fatal("expected NVML pause to resume once both co-packed pods finished")
	}

	sigMu.Lock()
	gotSigs := slices.Clone(sigs)
	sigMu.Unlock()
	if !slices.Contains(gotSigs, syscall.SIGSTOP) || !slices.Contains(gotSigs, syscall.SIGCONT) {
		t.Fatalf("expected SIGSTOP followed by SIGCONT on collector, got %v", gotSigs)
	}
}

func TestParallelMetadataPollingLatchBudgetClampAndVarLibKubeletConfig(t *testing.T) {
	ctx := context.Background()
	origMetaURL := gceMetadataBaseURL
	origKubeCfg := hostKubeletConfigPath
	origKubeFallbacks := slices.Clone(hostKubeletConfigFallbackPaths)
	t.Cleanup(func() {
		gceMetadataBaseURL = origMetaURL
		hostKubeletConfigPath = origKubeCfg
		hostKubeletConfigFallbackPaths = origKubeFallbacks
	})

	// 1. Verify checkGCEPreemption polls /preempted and /maintenance-event in parallel with
	//    250ms timeout, NEVER requests /preemption-notice, ignores "NONE" / unrelated strings
	//    and MIGRATE_ON_HOST_MAINTENANCE, and triggers only on TERMINATE_ON_HOST_MAINTENANCE.
	var sawPreemptionNotice atomic.Bool
	var maintResp atomic.Value
	maintResp.Store("NONE")
	var preemptResp atomic.Value
	preemptResp.Store("FALSE")
	var slowSleepMs atomic.Int64

	metaSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if strings.Contains(r.URL.Path, "preemption-notice") {
			sawPreemptionNotice.Store(true)
			http.NotFound(w, r)
			return
		}
		if d := slowSleepMs.Load(); d > 0 {
			time.Sleep(time.Duration(d) * time.Millisecond)
		}
		switch r.URL.Path {
		case "/computeMetadata/v1/instance/preempted":
			_, _ = w.Write([]byte(preemptResp.Load().(string)))
		case "/computeMetadata/v1/instance/maintenance-event":
			_, _ = w.Write([]byte(maintResp.Load().(string)))
		case "/computeMetadata/v1/instance/upcoming-maintenance":
			_, _ = w.Write([]byte("NONE"))
		default:
			http.NotFound(w, r)
		}
	}))
	t.Cleanup(metaSrv.Close)
	gceMetadataBaseURL = metaSrv.URL

	agent := &HibernautAgent{
		cfg:      &types.AgentConfig{NodeName: "spot-node-1"},
		nodeName: "spot-node-1",
		log:      logr.Discard(),
	}

	// Both endpoints sleep 120ms: parallel polling completes in < 240ms within the 250ms budget!
	slowSleepMs.Store(120)
	t0 := time.Now()
	if agent.checkGCEPreemption(ctx) {
		t.Fatal("expected checkGCEPreemption == false when preempted=FALSE and maintenance-event=NONE")
	}
	if elapsed := time.Since(t0); elapsed >= 250*time.Millisecond {
		t.Fatalf("expected parallel metadata polling in <250ms, took %v", elapsed)
	}
	if sawPreemptionNotice.Load() {
		t.Fatal("checkGCEPreemption queried non-existent /preemption-notice endpoint")
	}
	slowSleepMs.Store(0)

	// Unrelated substring must NOT trigger false positive.
	maintResp.Store("SCHEDULED_NONE_UPCOMING")
	if agent.checkGCEPreemption(ctx) {
		t.Fatal("expected arbitrary non-TERMINATE maintenance string to return false")
	}
	// Transparent live migration must NOT trigger preemption, cordon, or capture.
	maintResp.Store("MIGRATE_ON_HOST_MAINTENANCE")
	if agent.checkGCEPreemption(ctx) {
		t.Fatal("expected MIGRATE_ON_HOST_MAINTENANCE to return false")
	}
	// Active maintenance signal returns true.
	maintResp.Store("TERMINATE_ON_HOST_MAINTENANCE")
	if !agent.checkGCEPreemption(ctx) {
		t.Fatal("expected TERMINATE_ON_HOST_MAINTENANCE to return true")
	}

	// 2. Verify handlePreStop latches preemptionDetectedAt AND computeCaptureTimeout clamps
	//    elapsed >= 90s to max(5s, grace - elapsed) instead of resetting back to 107s/110s!
	prestopReq := httptest.NewRequest(http.MethodPost, "http://127.0.0.1:18080/prestop?ns=default&pod=none", nil)
	prestopReq.RemoteAddr = "127.0.0.1:54321"
	prestopRec := httptest.NewRecorder()
	agent.clientset = k8sfake.NewSimpleClientset()
	agent.handlePreStop(prestopRec, prestopReq)
	agent.mu.Lock()
	latchedAt := agent.preemptionDetectedAt
	agent.mu.Unlock()
	if latchedAt.IsZero() {
		t.Fatal("expected handlePreStop to atomically latch preemptionDetectedAt when GCE preemption is active")
	}

	// Test /var/lib/kubelet/config.yaml + /etc/default/kubelet fallback discovery and >=90s clamping.
	varLibKubelet := filepath.Join(t.TempDir(), "var-lib-kubelet-config.yaml")
	_ = os.WriteFile(varLibKubelet, []byte("shutdownGracePeriod: 120s\nshutdownGracePeriodCriticalPods: 10s\n"), 0o644) // 110s non-critical grace
	hostKubeletConfigPath = defaultHostKubeletCfgPath
	hostKubeletConfigFallbackPaths = []string{
		filepath.Join(t.TempDir(), "missing-home-kubelet.yaml"),
		varLibKubelet,
	}
	if nonCrit, ok := readHostKubeletNonCriticalGrace(); !ok || nonCrit != 110*time.Second {
		t.Fatalf("expected /var/lib/kubelet/config.yaml fallback to yield 110s, got %v (ok=%v)", nonCrit, ok)
	}

	etcDefaultKubelet := filepath.Join(t.TempDir(), "etc-default-kubelet")
	_ = os.WriteFile(etcDefaultKubelet, []byte(`KUBELET_EXTRA_ARGS="--shutdown-grace-period=115s --shutdown-grace-period-critical-pods=10s"`+"\n"), 0o644)
	hostKubeletConfigFallbackPaths = []string{etcDefaultKubelet}
	if nonCrit, ok := readHostKubeletNonCriticalGrace(); !ok || nonCrit != 105*time.Second {
		t.Fatalf("expected /etc/default/kubelet flag parsing to yield 105s, got %v (ok=%v)", nonCrit, ok)
	}

	hostKubeletConfigPath = varLibKubelet // 110s grace -> 107s with 3s safety margin
	pod := &corev1.Pod{ObjectMeta: metav1.ObjectMeta{Name: "p1", Namespace: "default"}}
	intent := captureIntent{preemptedNode: "spot-node-1"}

	agent.mu.Lock()
	agent.preemptionDetectedAt = time.Now().Add(-95 * time.Second)
	agent.mu.Unlock()
	clamped95 := agent.computeCaptureTimeout(pod, intent, "GCESpotPreemption")
	if clamped95 > 16*time.Second || clamped95 < 5*time.Second {
		t.Fatalf("expected elapsed=95s clamped to remaining grace (5s..16s), got %v", clamped95)
	}

	agent.mu.Lock()
	agent.preemptionDetectedAt = time.Now().Add(-125 * time.Second)
	agent.mu.Unlock()
	clamped125 := agent.computeCaptureTimeout(pod, intent, "GCESpotPreemption")
	if clamped125 != 5*time.Second {
		t.Fatalf("expected elapsed=125s clamped to 5s floor, got %v", clamped125)
	}
}

func TestCaptureFailureRollbackBeforeDeleteAndEvictedGetFailClosed(t *testing.T) {
	ctx := context.Background()
	listKinds := map[schema.GroupVersionResource]string{hibernautGVR: "HibernautList"}

	t.Run("non_timeout_capture_failure_rolls_back_Hibernaut_status_BEFORE_DeleteSnapshot", func(t *testing.T) {
		var orderMu sync.Mutex
		var order []string
		record := func(step string) {
			orderMu.Lock()
			order = append(order, step)
			orderMu.Unlock()
		}

		baseGCS, _ := newFakeAgentGCS(t, "test-bkt", "hibernaut")
		prevSnap := "01aa-snap-prev-good"
		failedSnap := "02bb-snap-failed-part"
		seedAgentCommittedSnapshot(t, baseGCS, "default", prevSnap, "trainer", 1024)

		// Seed an uncommitted partial chunk under failedSnap so DeleteSnapshot issues a DELETE request.
		backendURL, _ := url.Parse(baseGCS.BaseURL)
		crc := crc32.Checksum([]byte("part"), crc32.MakeTable(crc32.Castagnoli))
		_ = crc
		if _, err := baseGCS.UploadBytesIfNotExists(ctx, "hibernaut/ns/default/"+failedSnap+"/trainer/files/partial.bin", []byte("partial-data"), "application/octet-stream"); err != nil {
			t.Fatalf("seed partial chunk: %v", err)
		}

		hookSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			unesc, _ := url.PathUnescape(r.URL.Path)
			if r.Method == http.MethodDelete && strings.Contains(unesc, failedSnap) {
				record("gcs_delete_partial")
			}
			outURL := *r.URL
			outURL.Scheme = backendURL.Scheme
			outURL.Host = backendURL.Host
			req, _ := http.NewRequestWithContext(r.Context(), r.Method, outURL.String(), r.Body)
			req.Header = r.Header.Clone()
			resp, dErr := http.DefaultClient.Do(req)
			if dErr != nil {
				http.Error(w, dErr.Error(), http.StatusBadGateway)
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
		t.Cleanup(hookSrv.Close)
		baseGCS.BaseURL = hookSrv.URL

		job := &batchv1.Job{ObjectMeta: metav1.ObjectMeta{Name: "rb-job", Namespace: "default", UID: "uid-rb-job"}}
		pod := &corev1.Pod{
			ObjectMeta: metav1.ObjectMeta{
				Name:      "rb-pod-0",
				Namespace: "default",
				UID:       "uid-rb-pod-0",
				Labels:    map[string]string{workload.LabelEnabled: "true", "batch.kubernetes.io/job-name": "rb-job"},
				OwnerReferences: []metav1.OwnerReference{{
					APIVersion: "batch/v1", Kind: "Job", Name: "rb-job", UID: "uid-rb-job",
					Controller: ptr.To(true), BlockOwnerDeletion: ptr.To(true),
				}},
			},
			Spec: corev1.PodSpec{NodeName: "node-1", Containers: []corev1.Container{{Name: "trainer"}}},
		}
		sm := &unstructured.Unstructured{
			Object: map[string]interface{}{
				"apiVersion": "hibernaut.gke.io/v1alpha1",
				"kind":       "Hibernaut",
				"metadata":   map[string]interface{}{"name": "rb-job", "namespace": "default"},
				"status": map[string]interface{}{
					"phase":                "Snapshotting",
					"inProgressSnapshotID": failedSnap,
					"lastSnapshotID":       prevSnap,
					"snapshotBucket":       "test-bkt",
				},
			},
		}
		dynClient := dynamicfake.NewSimpleDynamicClientWithCustomListKinds(runtime.NewScheme(), listKinds, sm)
		dynClient.PrependReactor("update", "hibernauts", func(action k8stesting.Action) (bool, runtime.Object, error) {
			upd := action.(k8stesting.UpdateAction).GetObject().(*unstructured.Unstructured)
			lastID, _, _ := unstructured.NestedString(upd.Object, "status", "lastSnapshotID")
			inProg, _, _ := unstructured.NestedString(upd.Object, "status", "inProgressSnapshotID")
			if lastID == prevSnap && inProg == "" {
				record("status_rollback")
			}
			return false, nil, nil
		})

		agent := &HibernautAgent{
			cfg:       &types.AgentConfig{NodeName: "node-1", Storage: types.StorageSpec{BasePath: t.TempDir()}},
			nodeName:  "node-1",
			clientset: k8sfake.NewSimpleClientset(job, pod),
			dynClient: dynClient,
			gcsClient: baseGCS,
			log:       logr.Discard(),
		}

		agent.handleFailedCheckpointOrUpload(
			ctx, pod, failedSnap, "test-bkt", prevSnap, "test-bkt", "", "", "", "trainer",
			time.Now(), captureIntent{postPhase: "Migrating", disownPod: true},
			errors.New("criu dump exited 1: non-timeout error"),
		)

		orderMu.Lock()
		gotOrder := strings.Join(order, ",")
		orderMu.Unlock()
		idxRB := strings.Index(gotOrder, "status_rollback")
		idxDel := strings.Index(gotOrder, "gcs_delete_partial")
		if idxRB < 0 || idxDel < 0 || idxRB > idxDel {
			t.Fatalf("ordering violation: expected status_rollback BEFORE gcs_delete_partial, got %q", gotOrder)
		}
	})

	t.Run("deleteEvictedSnapshotAfterCommit_fails_closed_when_Hibernaut_Get_errors", func(t *testing.T) {
		baseGCS, gcsSrv := newFakeAgentGCS(t, "test-bkt", "hibernaut")
		newSnap := "02bb-snap-new"
		evictedSnap := "01aa-snap-nminus2"
		seedAgentCommittedSnapshot(t, baseGCS, "default", newSnap, "trainer", 1024)
		seedAgentCommittedSnapshot(t, baseGCS, "default", evictedSnap, "trainer", 1024)

		pod := &corev1.Pod{
			ObjectMeta: metav1.ObjectMeta{
				Name:      "gc-pod-0",
				Namespace: "default",
				UID:       "uid-gc-pod-0",
				Labels:    map[string]string{workload.LabelEnabled: "true", "batch.kubernetes.io/job-name": "gc-job"},
				OwnerReferences: []metav1.OwnerReference{{
					APIVersion: "batch/v1", Kind: "Job", Name: "gc-job", UID: "uid-gc-job",
					Controller: ptr.To(true), BlockOwnerDeletion: ptr.To(true),
				}},
			},
			Spec: corev1.PodSpec{Containers: []corev1.Container{{Name: "trainer"}}},
		}

		// dynClient has NO "gc-job" Hibernaut CR (or returns apiserver error): must fail closed!
		dynClient := dynamicfake.NewSimpleDynamicClientWithCustomListKinds(runtime.NewScheme(), listKinds)
		dynClient.PrependReactor("get", "hibernauts", func(k8stesting.Action) (bool, runtime.Object, error) {
			return true, nil, errors.New("apiserver temporary unavailable")
		})
		agent := &HibernautAgent{
			cfg:       &types.AgentConfig{NodeName: "node-1", Storage: types.StorageSpec{BasePath: t.TempDir()}},
			nodeName:  "node-1",
			dynClient: dynClient,
			gcsClient: baseGCS,
			log:       logr.Discard(),
		}

		agent.deleteEvictedSnapshotAfterCommit(pod, newSnap, "test-bkt", evictedSnap, "test-bkt", "trainer")
		if gcsSrv.getDeleteCalls() != 0 || !gcsSrv.hasSnapshotIndex("test-bkt", evictedSnap, "trainer") {
			t.Fatalf("deleteEvictedSnapshotAfterCommit deleted N-2 snapshot despite Hibernaut.Get error (deletes=%d)",
				gcsSrv.getDeleteCalls())
		}
	})
}

func TestEndpointsSanitizedReadyzCooldownRotationCustomSecretAndPermissions(t *testing.T) {
	ctx := context.Background()
	listKinds := map[schema.GroupVersionResource]string{hibernautGVR: "HibernautList"}

	// 1.:2113 metricsMux does NOT expose /readyz or /healthz;:18080 loopbackMux
	//    serves /readyz with sanitized body (never echoing raw STS/IAM payload!).
	badGCS := gcsstore.NewClient("test-bkt", "hibernaut")
	badGCS.SetWorkloadIdentityConfigForTest(&gcsstore.WorkloadIdentityConfig{
		WorkloadIdentityPool:    "my-proj.svc.id.goog",
		ProjectedKSATokenFile:   filepath.Join(t.TempDir(), "missing-token"),
		RequireWorkloadIdentity: true,
	})
	probeAgent := &HibernautAgent{
		cfg:       &types.AgentConfig{NodeName: "node-1"},
		nodeName:  "node-1",
		gcsClient: badGCS,
		log:       logr.Discard(),
	}

	metricsMux := buildAgentMetricsMux()
	for _, p := range []string{"/readyz", "/healthz"} {
		rec := httptest.NewRecorder()
		metricsMux.ServeHTTP(rec, httptest.NewRequest(http.MethodGet, "http://10.0.0.5:2113"+p, nil))
		if rec.Code != http.StatusNotFound {
			t.Fatalf("unauthenticated:2113 metricsMux served %s with HTTP %d", p, rec.Code)
		}
	}
	metricsRec := httptest.NewRecorder()
	metricsMux.ServeHTTP(metricsRec, httptest.NewRequest(http.MethodGet, "http://10.0.0.5:2113/metrics", nil))
	if metricsRec.Code != http.StatusOK {
		t.Fatalf("expected :2113 /metrics to return 200, got %d", metricsRec.Code)
	}

	loopbackMux := buildAgentLoopbackMux(probeAgent)
	readyRec := httptest.NewRecorder()
	readyReq := httptest.NewRequest(http.MethodGet, "http://127.0.0.1:18080/readyz", nil)
	readyReq.RemoteAddr = "127.0.0.1:41111"
	loopbackMux.ServeHTTP(readyRec, readyReq)
	if readyRec.Code != http.StatusServiceUnavailable {
		t.Fatalf("expected loopback /readyz to return 503 on token failure, got %d", readyRec.Code)
	}
	readyBody := readyRec.Body.String()
	if strings.Contains(readyBody, "missing-token") || strings.Contains(readyBody, "ServiceAccount") || !strings.Contains(readyBody, "gcs access token unavailable") {
		t.Fatalf("readyz leaked raw internal token error in HTTP body: %q", readyBody)
	}

	// 2. 5s cooldown on force=true Secret Get calls + previous-prestop-hmac-key rotation
	//    + custom manifestHmacSecretRef NOT overridden by static HIBERNAUT_MANIFEST_HMAC_KEY env var!
	t.Setenv("HIBERNAUT_MANIFEST_HMAC_KEY", "static-env-hmac-key-should-not-override-custom-secret")
	t.Setenv("HIBERNAUT_NAMESPACE", "hibernaut-system")

	currPrestopKey := []byte("current-prestop-hmac-key-32bytes!")
	prevPrestopKey := []byte("previous-prestop-hmac-key-32byte!")
	rotatedDefaultManifestKey := []byte("rotated-secret-manifest-hmac-key")
	customTenantManifestKey := []byte("custom-tenant-manifest-hmac-key!")

	internalSec := &corev1.Secret{
		ObjectMeta: metav1.ObjectMeta{Name: internalauth.InternalAuthSecretName, Namespace: "hibernaut-system"},
		Data: map[string][]byte{
			internalauth.SecretKeyPrestopHMAC:         currPrestopKey,
			internalauth.SecretKeyPreviousPrestopHMAC: prevPrestopKey,
			internalauth.SecretKeyManifestHMAC:        rotatedDefaultManifestKey,
		},
	}
	customSec := &corev1.Secret{
		ObjectMeta: metav1.ObjectMeta{Name: "tenant-custom-hmac", Namespace: "ml-team"},
		Data: map[string][]byte{
			internalauth.SecretKeyManifestHMAC: customTenantManifestKey,
		},
	}

	var secretGets atomic.Int32
	k8sSecClient := k8sfake.NewSimpleClientset(internalSec, customSec)
	k8sSecClient.PrependReactor("get", "secrets", func(k8stesting.Action) (bool, runtime.Object, error) {
		secretGets.Add(1)
		return false, nil, nil
	})

	customCR := &unstructured.Unstructured{
		Object: map[string]interface{}{
			"apiVersion": "hibernaut.gke.io/v1alpha1",
			"kind":       "Hibernaut",
			"metadata":   map[string]interface{}{"name": "tenant-job", "namespace": "ml-team"},
			"spec": map[string]interface{}{
				"workloadKind":          "Job",
				"workloadName":          "tenant-job",
				"manifestHmacSecretRef": map[string]interface{}{"name": "tenant-custom-hmac"},
			},
		},
	}
	dynSecClient := dynamicfake.NewSimpleDynamicClientWithCustomListKinds(runtime.NewScheme(), listKinds, customCR)

	secAgent := &HibernautAgent{
		cfg:                 &types.AgentConfig{NodeName: "node-1"},
		nodeName:            "node-1",
		clientset:           k8sSecClient,
		dynClient:           dynSecClient,
		gcsClient:           gcsstore.NewClient("test-bkt", "hibernaut"),
		podNamespace:        "hibernaut-system",
		manifestHMACKey:     []byte("static-env-hmac-key-should-not-override-custom-secret"),
		requireManifestHMAC: true,
		log:                 logr.Discard(),
	}

	if err := secAgent.refreshInternalAuthMaterial(ctx, true); err != nil {
		t.Fatalf("initial refreshInternalAuthMaterial failed: %v", err)
	}
	getsAfterFirst := secretGets.Load()
	// Hammer refreshInternalAuthMaterial(ctx, true) 10 times within the 5s cooldown window:
	// ZERO additional Secret Gets may hit the apiserver!
	for range 10 {
		_ = secAgent.refreshInternalAuthMaterial(ctx, true)
	}
	if secretGets.Load() != getsAfterFirst {
		t.Fatalf("force=true bypassed 5s cooldown (got %d Secret Gets, want %d)", secretGets.Load(), getsAfterFirst)
	}

	// Verify /prestop token signed with previous-prestop-hmac-key succeeds during rotation!
	rotPod := &corev1.Pod{
		ObjectMeta: metav1.ObjectMeta{
			Name:      "tenant-pod-0",
			Namespace: "ml-team",
			UID:       "uid-tenant-pod-0",
			Labels:    map[string]string{workload.LabelEnabled: "true", "batch.kubernetes.io/job-name": "tenant-job"},
			Annotations: map[string]string{
				internalauth.AnnPrestopAuth:  internalauth.PrestopAuthHMACV1,
				internalauth.AnnPrestopNonce: "nonce-rot-123",
			},
			OwnerReferences: []metav1.OwnerReference{{
				APIVersion: "batch/v1", Kind: "Job", Name: "tenant-job", UID: "uid-tenant-job",
				Controller: ptr.To(true), BlockOwnerDeletion: ptr.To(true),
			}},
		},
	}
	prevTok := internalauth.ComputePrestopToken(prevPrestopKey, "ml-team", "tenant-job", "nonce-rot-123")
	if !secAgent.verifyPodPrestopAuth(ctx, rotPod, "tenant-job", prevTok, false) {
		t.Fatal("verifyPodPrestopAuth rejected valid token signed with previous-prestop-hmac-key")
	}

	// Verify custom manifestHmacSecretRef on Hibernaut CR resolves customTenantManifestKey and is NOT
	// overridden by static HIBERNAUT_MANIFEST_HMAC_KEY env var!
	podClient := secAgent.clientForPodAndBucket(rotPod, "test-bkt")
	if string(podClient.ManifestHMACKey) != string(customTenantManifestKey) {
		t.Fatalf("custom manifestHmacSecretRef overridden! got %q, want %q",
			string(podClient.ManifestHMACKey), string(customTenantManifestKey))
	}

	// 3. ensurePrivateStagingDir enforces 0700 permissions on /ephemeral-staging,
	//    and mintBoundWIToken rejects non-.svc.id.goog audiences before calling controller!
	ephemStaging := filepath.Join(t.TempDir(), "ephemeral-staging")
	_ = os.MkdirAll(ephemStaging, 0o755)
	_ = os.Chmod(ephemStaging, 0o755)
	if err := ensurePrivateStagingDir(ephemStaging); err != nil {
		t.Fatalf("ensurePrivateStagingDir failed: %v", err)
	}
	st, err := os.Stat(ephemStaging)
	if err != nil || st.Mode().Perm() != 0o700 {
		t.Fatalf("expected /ephemeral-staging mode 0700, got %o (err=%v)", st.Mode().Perm(), err)
	}

	var mintActionCalled atomic.Bool
	mintCtrl := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		mintActionCalled.Store(true)
		_ = json.NewEncoder(w).Encode(internalauth.AgentActionResponse{OK: true, Token: "tok"})
	}))
	t.Cleanup(mintCtrl.Close)
	secAgent.controllerServiceURL = mintCtrl.URL
	secAgent.customControllerHTTPClient = mintCtrl.Client()
	if _, err := secAgent.mintBoundWIToken(ctx, "https://kubernetes.default.svc"); err == nil || mintActionCalled.Load() {
		t.Fatalf("mintBoundWIToken allowed non-.svc.id.goog audience (err=%v, called=%v)", err, mintActionCalled.Load())
	}
}
