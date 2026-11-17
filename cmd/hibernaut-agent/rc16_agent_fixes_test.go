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
	"fmt"
	"os"
	"path/filepath"
	"slices"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/go-logr/logr"
	batchv1 "k8s.io/api/batch/v1"
	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/api/resource"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	k8sruntime "k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/runtime/schema"
	k8stypes "k8s.io/apimachinery/pkg/types"
	dynamicfake "k8s.io/client-go/dynamic/fake"
	k8sfake "k8s.io/client-go/kubernetes/fake"
	"k8s.io/utils/ptr"

	"github.com/ai-dynamo/snapshot/agent/pkg/executor"
	"github.com/ai-dynamo/snapshot/agent/pkg/nsmount"
	snapshotruntime "github.com/ai-dynamo/snapshot/agent/pkg/runtime"
	"github.com/ai-dynamo/snapshot/agent/pkg/types"

	"github.com/GoogleCloudPlatform/gke-hibernaut/pkg/workload"
)

func TestRC16M06CrashSafeMemcgMarkersBoundedRestoreAndSIGTERMDrain(t *testing.T) {
	const gib = int64(1024 * 1024 * 1024)
	ctx := context.Background()

	cgBase := t.TempDir()
	markerDir := t.TempDir()
	podSliceRel := "kubepods.slice/kubepods-podm06.slice"
	ctrRel := podSliceRel + "/cri-containerd-trainer.scope"
	podSliceDir := filepath.Join(cgBase, podSliceRel)
	ctrDir := filepath.Join(cgBase, ctrRel)
	if err := os.MkdirAll(ctrDir, 0o755); err != nil {
		t.Fatal(err)
	}

	origMax := 32 * gib
	origHigh := 30 * gib
	initCur := 10 * gib
	for _, kv := range []struct {
		dir  string
		name string
		val  int64
	}{
		{podSliceDir, "memory.max", origMax},
		{podSliceDir, "memory.high", origHigh},
		{podSliceDir, "memory.current", initCur},
		{ctrDir, "memory.max", origMax},
		{ctrDir, "memory.high", origHigh},
		{ctrDir, "memory.current", initCur},
	} {
		if err := os.WriteFile(filepath.Join(kv.dir, kv.name), fmt.Appendf(nil, "%d\n", kv.val), 0o644); err != nil {
			t.Fatal(err)
		}
	}

	// 1.5 TiB MemAvailable so an unbounded 8*192 GiB elevation would jump above 1 TiB!
	meminfo := filepath.Join(t.TempDir(), "meminfo")
	if err := os.WriteFile(meminfo, []byte("MemTotal:     1610612736 kB\nMemAvailable: 1500000000 kB\n"), 0o644); err != nil {
		t.Fatal(err)
	}

	origCgRoot := hostCgroupRootPath
	origMarkerDir := elevatedMemcgMarkerDir
	origMeminfo := hostProcMeminfoPath
	origResolveCg := resolveCgroupRootFromHostPIDFn
	origRestoreExec := restoreExecutorFn
	origWriteSentinel := writeControlSentinelFn
	t.Cleanup(func() {
		hostCgroupRootPath = origCgRoot
		elevatedMemcgMarkerDir = origMarkerDir
		hostProcMeminfoPath = origMeminfo
		resolveCgroupRootFromHostPIDFn = origResolveCg
		restoreExecutorFn = origRestoreExec
		writeControlSentinelFn = origWriteSentinel
	})
	hostCgroupRootPath = cgBase
	elevatedMemcgMarkerDir = markerDir
	hostProcMeminfoPath = meminfo
	resolveCgroupRootFromHostPIDFn = func(int) (string, error) { return "/" + ctrRel, nil }
	writeControlSentinelFn = func(int, string, []byte) error { return nil }

	pod := &corev1.Pod{
		ObjectMeta: metav1.ObjectMeta{
			Name:      "m06-pod-0",
			Namespace: "default",
			UID:       "uid-m06-pod-0",
		},
		Spec: corev1.PodSpec{
			NodeName: "node-m06",
			Containers: []corev1.Container{{
				Name:  "trainer",
				Image: "pytorch:2.5",
				Resources: corev1.ResourceRequirements{
					Limits: corev1.ResourceList{
						corev1.ResourceMemory:                 resource.MustParse("32Gi"),
						corev1.ResourceName("nvidia.com/gpu"): resource.MustParse("8"),
					},
				},
			}},
		},
	}

	basePath := t.TempDir()
	snapID := "snap-m06"
	artifactDir, err := nsmount.ResolveArtifactPath(basePath, snapID, "trainer")
	if err != nil {
		t.Fatal(err)
	}
	if err := os.MkdirAll(artifactDir, 0o755); err != nil {
		t.Fatal(err)
	}

	agent := &HibernautAgent{
		cfg: &types.AgentConfig{
			NodeName: "node-m06",
			Storage:  types.StorageSpec{BasePath: basePath},
		},
		nodeName: "node-m06",
		rt:       &fakeTestRuntime{pid: 8800},
		log:      logr.Discard(),
	}

	// 1. Bounded restore raise from 24 GiB snapshot bytes (not 8 * 192 GiB = 1.5 TiB):
	//    neededBytes = 24 GiB + max(8 GiB, 6 GiB) = 32 GiB -> target = 10 GiB + 32 GiB = 42 GiB (<< 100 GiB!).
	entries := agent.elevateMemcgForRestore(ctx, pod, "containerd://m06", snapID, "trainer", 24*gib)
	if len(entries) == 0 {
		t.Fatal("expected elevateMemcgForRestore to raise 32 GiB limit for 24 GiB 8-GPU snapshot")
	}
	elevatedCtrMax, ok := readCgroupUintFile(filepath.Join(ctrDir, "memory.max"))
	if !ok || elevatedCtrMax <= origMax || elevatedCtrMax > 96*gib {
		t.Fatalf("elevated container memory.max = %d GiB, want > 32 GiB and <= 96 GiB (bounded from snapshot size)", elevatedCtrMax/gib)
	}

	// 2. Simulate mid-restore agent crash (do NOT call restoreMemcgLimits), then a retry
	//    calling elevateMemcgForRestore AGAIN while memory.max is already 42 GiB -> existing
	//    disk marker MUST preserve origValue == 32 GiB instead of overwriting with 42 GiB!
	agentAfterCrash := &HibernautAgent{
		cfg:      agent.cfg,
		nodeName: "node-m06",
		rt:       &fakeTestRuntime{pid: 8800},
		log:      logr.Discard(),
	}
	retryEntries := agentAfterCrash.elevateMemcgForRestore(ctx, pod, "containerd://m06", snapID, "trainer", 40*gib)
	for _, e := range retryEntries {
		if filepath.Base(e.path) == "memory.max" && e.origValue != strconv.FormatInt(origMax, 10) {
			t.Fatalf("retry overwrote origValue with elevated limit: got %s, want %d", e.origValue, origMax)
		}
	}

	// 3. Startup reconciliation restores exact original 32 GiB / 30 GiB limits and deletes marker!
	if got := recoverStrandedElevatedMemcgOnStartup(logr.Discard()); got != 1 {
		t.Fatalf("recoverStrandedElevatedMemcgOnStartup = %d, want 1", got)
	}
	for _, check := range []struct {
		path string
		want int64
	}{
		{filepath.Join(ctrDir, "memory.max"), origMax},
		{filepath.Join(ctrDir, "memory.high"), origHigh},
		{filepath.Join(podSliceDir, "memory.max"), origMax},
		{filepath.Join(podSliceDir, "memory.high"), origHigh},
	} {
		got, ok := readCgroupUintFile(check.path)
		if !ok || got != check.want {
			t.Fatalf("startup reconciled %s = %d, want %d", check.path, got, check.want)
		}
	}
	leftover, _ := os.ReadDir(markerDir)
	if len(leftover) != 0 {
		t.Fatalf("expected 0 leftover memcg markers after startup recovery, got %d", len(leftover))
	}

	// 4. Verify waitForActiveRestores drains an in-flight restorePodOnce on SIGTERM so memory.max is restored before exit.
	gcsClient, _ := newFakeAgentGCS(t, "m06-bkt", "hibernaut")
	liveSnap := workload.FormatShardedSnapshotID("m06-pod", time.Unix(1790600000, 0))
	seedAgentCommittedSnapshot(t, gcsClient, "default", liveSnap, "trainer", 1024)
	job := &batchv1.Job{ObjectMeta: metav1.ObjectMeta{Name: "m06-job", Namespace: "default", UID: "uid-m06-job"}}
	livePod := &corev1.Pod{
		ObjectMeta: metav1.ObjectMeta{
			Name:        "m06-live-0",
			Namespace:   "default",
			UID:         k8stypes.UID("uid-m06-live-0"),
			Labels:      map[string]string{workload.LabelEnabled: "true", "batch.kubernetes.io/job-name": "m06-job"},
			Annotations: map[string]string{annEntrypointContainer: "true", annMigrationName: "m06-job"},
			OwnerReferences: []metav1.OwnerReference{{
				APIVersion: "batch/v1", Kind: "Job", Name: "m06-job", UID: "uid-m06-job", Controller: ptr.To(true), BlockOwnerDeletion: ptr.To(true),
			}},
		},
		Spec: pod.Spec,
		Status: corev1.PodStatus{
			Phase: corev1.PodRunning,
			ContainerStatuses: []corev1.ContainerStatus{{
				Name: "trainer", ContainerID: "containerd://m06-live", State: corev1.ContainerState{Running: &corev1.ContainerStateRunning{}},
			}},
		},
	}
	sm := &unstructured.Unstructured{
		Object: map[string]interface{}{
			"apiVersion": "hibernaut.gke.io/v1alpha1",
			"kind":       "Hibernaut",
			"metadata":   map[string]interface{}{"name": "m06-job", "namespace": "default", "uid": "uid-sm-m06"},
			"spec":       map[string]interface{}{"workloadKind": "Job", "workloadName": "m06-job", "logicalKey": "default/m06-job"},
			"status": map[string]interface{}{
				"phase": "Migrating", "lastSnapshotID": liveSnap, "snapshotBucket": "m06-bkt", "containerName": "trainer",
			},
		},
	}
	inRestore := make(chan struct{})
	releaseRestore := make(chan struct{})
	restoreExecutorFn = func(context.Context, snapshotruntime.Runtime, logr.Logger, executor.RestoreRequest, executor.RestoreMounter) (executor.RestoreResult, error) {
		close(inRestore)
		<-releaseRestore
		return executor.RestoreResult{RestoredPID: 9901, PlaceholderHostPID: 9900}, nil
	}
	drainAgent := &HibernautAgent{
		cfg: &types.AgentConfig{
			NodeName: "node-m06",
			Storage:  types.StorageSpec{BasePath: t.TempDir()},
			Restore:  types.RestoreSpec{SkipCompatCheck: true},
		},
		nodeName:    "node-m06",
		rt:          &fakeTestRuntime{pid: 9900},
		mounter:     &fakeTestRestoreMounter{},
		clientset:   k8sfake.NewSimpleClientset(job, livePod),
		dynClient:   dynamicfake.NewSimpleDynamicClientWithCustomListKinds(k8sruntime.NewScheme(), map[schema.GroupVersionResource]string{hibernautGVR: "HibernautList"}, sm),
		gcsClient:   gcsClient,
		localBucket: "m06-bkt",
		log:         logr.Discard(),
	}
	go drainAgent.restorePodOnce(ctx, livePod, liveSnap)
	<-inRestore
	go func() {
		time.Sleep(30 * time.Millisecond)
		close(releaseRestore)
	}()
	if !drainAgent.waitForActiveRestores(2 * time.Second) {
		t.Fatal("waitForActiveRestores timed out while in-flight restore completed within 30ms")
	}
	if got, ok := readCgroupUintFile(filepath.Join(ctrDir, "memory.max")); !ok || got != origMax {
		t.Fatalf("post-drain container memory.max = %d, want %d", got, origMax)
	}
}

func TestRC16M09HostPathSymlinkAndSourceFilter(t *testing.T) {
	procRoot := t.TempDir()
	const hostPID = 6460
	pidDir := filepath.Join(procRoot, strconv.Itoa(hostPID))
	for _, d := range []string{"var", "run/host-sock", "custom-link-target", "mnt/pd-ckpt"} {
		if err := os.MkdirAll(filepath.Join(pidDir, "root", d), 0o755); err != nil {
			t.Fatal(err)
		}
	}
	if err := os.Symlink("../run", filepath.Join(pidDir, "root", "var", "run")); err != nil {
		t.Fatal(err)
	}
	if err := os.Symlink("custom-link-target", filepath.Join(pidDir, "root", "symlinked-hp")); err != nil {
		t.Fatal(err)
	}

	mountinfo := strings.Join([]string{
		"100 80 0:55 / / rw,relatime - overlay overlay rw",
		"101 100 8:1 /var/lib/host-daemon /run/host-sock rw,relatime - ext4 /dev/sda1 rw",
		"102 100 8:1 /opt/node-cache /custom-link-target rw,relatime - ext4 /dev/sda1 rw",
		"103 100 8:16 / /mnt/pd-ckpt rw,relatime - ext4 /dev/sdb rw",
	}, "\n")
	if err := os.WriteFile(filepath.Join(pidDir, "mountinfo"), []byte(mountinfo), 0o644); err != nil {
		t.Fatal(err)
	}

	pod := &corev1.Pod{
		ObjectMeta: metav1.ObjectMeta{Name: "hp-symlink-pod", Namespace: "default"},
		Spec: corev1.PodSpec{
			Volumes: []corev1.Volume{
				{Name: "hp-varrun", VolumeSource: corev1.VolumeSource{HostPath: &corev1.HostPathVolumeSource{Path: "/var/lib/host-daemon"}}},
				{Name: "hp-custom", VolumeSource: corev1.VolumeSource{HostPath: &corev1.HostPathVolumeSource{Path: "/opt/node-cache"}}},
				{Name: "pd-vol", VolumeSource: corev1.VolumeSource{PersistentVolumeClaim: &corev1.PersistentVolumeClaimVolumeSource{ClaimName: "pd-claim"}}},
			},
			Containers: []corev1.Container{{
				Name: "trainer",
				VolumeMounts: []corev1.VolumeMount{
					{Name: "hp-varrun", MountPath: "/var/run/host-sock"},
					{Name: "hp-custom", MountPath: "/symlinked-hp"},
					{Name: "pd-vol", MountPath: "/mnt/pd-ckpt"},
				},
			}},
		},
	}

	origProc := agentProcRootPath
	origSyncfs := syncfsMountFunc
	t.Cleanup(func() {
		agentProcRootPath = origProc
		syncfsMountFunc = origSyncfs
	})
	agentProcRootPath = procRoot
	var synced []string
	syncfsMountFunc = func(p string) error {
		synced = append(synced, p)
		return nil
	}

	agent := &HibernautAgent{log: logr.Discard()}
	if err := agent.syncWritableExternalMountsBeforeCommit(context.Background(), pod, "trainer", hostPID); err != nil {
		t.Fatalf("syncWritableExternalMountsBeforeCommit: %v", err)
	}
	want := []string{filepath.Join(pidDir, "root", "mnt/pd-ckpt")}
	if !slices.Equal(synced, want) {
		t.Fatalf("synced = %v, want %v (symlinked HostPath mounts must be skipped)", synced, want)
	}
}

func TestRC16M18SimulateCompatMismatchRequiresTestEnvFlag(t *testing.T) {
	ctx := context.Background()
	manifest := &types.CheckpointManifest{
		Host: types.HostManifest{
			CPUArch:       "amd64",
			KernelVersion: "6.8.0-1020-gke",
		},
		CUDA: types.CUDAManifest{
			SourceDriverVersion: "580.82.07",
		},
	}
	pod := &corev1.Pod{
		ObjectMeta: metav1.ObjectMeta{
			Name:      "sim-pod",
			Namespace: "default",
			Annotations: map[string]string{
				"hibernaut.gke.io/simulate-compat-mismatch": "driver=999.00.00",
			},
		},
	}
	origArch := hostCPUArchFn
	t.Cleanup(func() { hostCPUArchFn = origArch })
	hostCPUArchFn = func() string { return "amd64" }

	agent := &HibernautAgent{
		cfg: &types.AgentConfig{HostKernelVersion: "6.8.0-1020-gke"},
		log: logr.Discard(),
	}

	// Default (unset): simulate-compat-mismatch annotation MUST be ignored!
	t.Setenv("HIBERNAUT_ENABLE_TEST_FAULT_ANNOTATIONS", "")
	if err := agent.verifyManifestCompatibility(ctx, pod, manifest, false); err != nil {
		t.Fatalf("expected simulate-compat-mismatch to be ignored when HIBERNAUT_ENABLE_TEST_FAULT_ANNOTATIONS is unset, got: %v", err)
	}

	// Explicit test mode: simulate-compat-mismatch triggers incompatibility error.
	t.Setenv("HIBERNAUT_ENABLE_TEST_FAULT_ANNOTATIONS", "true")
	if err := agent.verifyManifestCompatibility(ctx, pod, manifest, false); err == nil || !strings.Contains(err.Error(), "999.00.00") {
		t.Fatalf("expected simulate-compat-mismatch error when HIBERNAUT_ENABLE_TEST_FAULT_ANNOTATIONS=true, got: %v", err)
	}
}
