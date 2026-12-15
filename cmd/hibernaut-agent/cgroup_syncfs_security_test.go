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
	"os"
	"path/filepath"
	"slices"
	"strings"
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
	"k8s.io/utils/ptr"

	"github.com/ai-dynamo/snapshot/agent/pkg/executor"
	"github.com/ai-dynamo/snapshot/agent/pkg/nsmount"
	snapshotruntime "github.com/ai-dynamo/snapshot/agent/pkg/runtime"
	"github.com/ai-dynamo/snapshot/agent/pkg/types"
	"github.com/ai-dynamo/snapshot/api/compat"

	"github.com/gke-labs/hibernaut/pkg/internalauth"
	"github.com/gke-labs/hibernaut/pkg/workload"
)

func TestCgroupPageCacheAccountingAndProactiveMemoryReclaim(t *testing.T) {
	const (
		mib = int64(1024 * 1024)
		gib = int64(1024 * 1024 * 1024)
	)

	t.Run("multi-epoch active_file, file_mapped cap, and dirty/writeback subtraction", func(t *testing.T) {
		// Multi-epoch dataset re-read promotes clean dataset pages to active_file (inactive_file=0).
		statMultiEpoch := strings.Join([]string{
			"anon 4294967296",
			"inactive_file 0",
			"active_file 10737418240", // 10 GiB
			"file_dirty 104857600",    // 100 MiB
			"file_writeback 52428800", // 50 MiB
			"file_mapped 536870912",   // 512 MiB -> capped at 256 MiB hot guard
		}, "\n")
		got := parseCgroupMemoryStatReclaimableBytes(statMultiEpoch)
		want := 10*gib - (100*mib + 50*mib) - 256*mib
		if got != want {
			t.Fatalf("parseCgroupMemoryStatReclaimableBytes = %d, want %d", got, want)
		}

		// Small file_mapped (< 256 MiB) subtracts exact file_mapped without underflow.
		statSmallMapped := strings.Join([]string{
			"inactive_file 536870912", // 512 MiB
			"active_file 536870912",   // 512 MiB
			"file_dirty 67108864",     // 64 MiB
			"file_writeback 0",
			"file_mapped 33554432", // 32 MiB
		}, "\n")
		gotSmall := parseCgroupMemoryStatReclaimableBytes(statSmallMapped)
		wantSmall := 1*gib - 64*mib - 32*mib
		if gotSmall != wantSmall {
			t.Fatalf("parseCgroupMemoryStatReclaimableBytes(small mapped) = %d, want %d", gotSmall, wantSmall)
		}
	})

	t.Run("proactive memory.reclaim writes shortfall with swappiness=0 and falls back on EINVAL", func(t *testing.T) {
		ctx := context.Background()
		cgBase := t.TempDir()
		relCg := "kubepods.slice/kubepods-pod1234.slice/cri-containerd-trainer.scope"
		ctrDir := filepath.Join(cgBase, relCg)
		if err := os.MkdirAll(ctrDir, 0o755); err != nil {
			t.Fatal(err)
		}
		meminfo := filepath.Join(t.TempDir(), "meminfo")
		// Host MemAvailable <= 4 GiB safety reserve so elevationDelta == 0 (g2-standard-4 tight host).
		if err := os.WriteFile(meminfo, []byte("MemTotal:       16777216 kB\nMemAvailable:    3145728 kB\n"), 0o644); err != nil {
			t.Fatal(err)
		}

		// 1-GPU pod requires 1280 MiB cgroup headroom (bounceWindow=768 MiB + max(512 MiB, 256 MiB) + 256 MiB = 1536 MiB).
		// Set memory.max = 12 GiB, memory.current = 11.5 GiB (only 512 MiB raw free < requiredHeadroom),
		// with active_file = 8 GiB clean page cache.
		maxBytes := 12 * gib
		curBytes := 11*gib + 512*mib
		_ = os.WriteFile(filepath.Join(ctrDir, "memory.max"), []byte(fmt.Sprintf("%d\n", maxBytes)), 0o644)
		_ = os.WriteFile(filepath.Join(ctrDir, "memory.current"), []byte(fmt.Sprintf("%d\n", curBytes)), 0o644)
		_ = os.WriteFile(filepath.Join(ctrDir, "memory.stat"), []byte(fmt.Sprintf("inactive_file 0\nactive_file %d\nfile_dirty 0\nfile_writeback 0\nfile_mapped 0\n", 8*gib)), 0o644)

		origCgRoot := hostCgroupRootPath
		origMeminfo := hostProcMeminfoPath
		origResolveCg := resolveCgroupRootFromHostPIDFn
		origReclaimFn := writeCgroupMemoryReclaimFn
		t.Cleanup(func() {
			hostCgroupRootPath = origCgRoot
			hostProcMeminfoPath = origMeminfo
			resolveCgroupRootFromHostPIDFn = origResolveCg
			writeCgroupMemoryReclaimFn = origReclaimFn
		})
		hostCgroupRootPath = cgBase
		hostProcMeminfoPath = meminfo
		resolveCgroupRootFromHostPIDFn = func(int) (string, error) { return "/" + relCg, nil }

		var calls []string
		returnEINVALOnSwappiness := false
		writeCgroupMemoryReclaimFn = func(path string, content []byte) error {
			s := string(content)
			calls = append(calls, path+"|"+s)
			if returnEINVALOnSwappiness && strings.Contains(s, "swappiness=0") {
				return syscall.EINVAL
			}
			return nil
		}

		pod := &corev1.Pod{
			ObjectMeta: metav1.ObjectMeta{Name: "g2-tight-pod", Namespace: "default"},
			Spec: corev1.PodSpec{
				Containers: []corev1.Container{{
					Name:  "trainer",
					Image: "pytorch:2.5",
					Resources: corev1.ResourceRequirements{
						Limits: corev1.ResourceList{
							corev1.ResourceName("nvidia.com/gpu"): resource.MustParse("1"),
						},
					},
				}},
			},
		}
		agent := &HibernautAgent{
			cfg:      &types.AgentConfig{NodeName: "node-g2-4"},
			nodeName: "node-g2-4",
			rt:       &fakeTestRuntime{pid: 4242},
			log:      logr.Discard(),
		}

		if err := agent.checkPodCgroupCaptureHeadroom(ctx, pod, "cid-1", false); err != nil {
			t.Fatalf("expected headroom check to pass with 8 GiB active_file, got err=%v", err)
		}
		wantShortfall := requiredPodCgroupCaptureHeadroom(1) - (maxBytes - curBytes)
		wantFirst := filepath.Join(ctrDir, "memory.reclaim") + "|" + fmt.Sprintf("%d swappiness=0\n", wantShortfall)
		if len(calls) != 1 || calls[0] != wantFirst {
			t.Fatalf("expected single memory.reclaim write %q, got %v", wantFirst, calls)
		}

		// Verify EINVAL fallback onto plain "<shortfall>\n" on older kernels, and skip when leaveRunning=true.
		calls = nil
		returnEINVALOnSwappiness = true
		if err := agent.checkPodCgroupCaptureHeadroom(ctx, pod, "cid-1", false); err != nil {
			t.Fatalf("unexpected error on EINVAL fallback: %v", err)
		}
		wantPlain := filepath.Join(ctrDir, "memory.reclaim") + "|" + fmt.Sprintf("%d\n", wantShortfall)
		if len(calls) != 2 || calls[0] != wantFirst || calls[1] != wantPlain {
			t.Fatalf("expected swappiness=0 then plain fallback [%q, %q], got %v", wantFirst, wantPlain, calls)
		}

		calls = nil
		if err := agent.checkPodCgroupCaptureHeadroom(ctx, pod, "cid-1", true); err != nil {
			t.Fatalf("unexpected error with leaveRunning=true: %v", err)
		}
		if len(calls) != 0 {
			t.Fatalf("expected 0 memory.reclaim writes when leaveRunning=true, got %v", calls)
		}
	})
}

func TestSyncfsWritableExternalMountsBeforeGCSCommit(t *testing.T) {
	ctx := context.Background()
	procRoot := t.TempDir()
	const hostPID = 5150
	pidDir := filepath.Join(procRoot, "5150")
	if err := os.MkdirAll(filepath.Join(pidDir, "root", "mnt", "pd-ckpt"), 0o755); err != nil {
		t.Fatal(err)
	}
	if err := os.MkdirAll(filepath.Join(pidDir, "root", "mnt", "filestore"), 0o755); err != nil {
		t.Fatal(err)
	}

	mountinfo := strings.Join([]string{
		"100 80 0:55 / / rw,relatime - overlay overlay rw,lowerdir=/l,upperdir=/u,workdir=/w",
		"101 100 0:56 / /proc rw,nosuid,nodev,noexec - proc proc rw",
		"102 100 0:57 / /dev/shm rw,nosuid,nodev - tmpfs shm rw,size=65536k",
		"103 100 8:16 / /scratch rw,relatime - ext4 /dev/sdb rw",
		"104 100 8:1 /var/lib/kubelet/pods/u1/volumes/kubernetes.io~empty-dir/work /work rw,relatime - ext4 /dev/sda1 rw",
		"105 100 8:32 / /mnt/ro-dataset ro,relatime - ext4 /dev/sdc ro",
		"106 100 8:48 / /mnt/pd-ckpt rw,relatime - ext4 /dev/sdd rw",
		"107 100 0:99 /exports/shared /mnt/filestore rw,relatime - nfs4 10.0.0.2:/exports/shared rw",
	}, "\n")
	if err := os.WriteFile(filepath.Join(pidDir, "mountinfo"), []byte(mountinfo), 0o644); err != nil {
		t.Fatal(err)
	}

	pod := &corev1.Pod{
		ObjectMeta: metav1.ObjectMeta{Name: "csi-writer-0", Namespace: "default"},
		Spec: corev1.PodSpec{
			Volumes: []corev1.Volume{
				{Name: "scratch-empty", VolumeSource: corev1.VolumeSource{EmptyDir: &corev1.EmptyDirVolumeSource{}}},
				{Name: "pd-vol", VolumeSource: corev1.VolumeSource{PersistentVolumeClaim: &corev1.PersistentVolumeClaimVolumeSource{ClaimName: "pd-claim"}}},
				{Name: "nfs-vol", VolumeSource: corev1.VolumeSource{PersistentVolumeClaim: &corev1.PersistentVolumeClaimVolumeSource{ClaimName: "nfs-claim"}}},
			},
			Containers: []corev1.Container{{
				Name:  "trainer",
				Image: "pytorch:2.5",
				VolumeMounts: []corev1.VolumeMount{
					{Name: "scratch-empty", MountPath: "/scratch"},
					{Name: "pd-vol", MountPath: "/mnt/pd-ckpt"},
					{Name: "nfs-vol", MountPath: "/mnt/filestore"},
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

	var syncedPaths []string
	syncfsMountFunc = func(p string) error {
		syncedPaths = append(syncedPaths, p)
		return nil
	}

	agent := &HibernautAgent{log: logr.Discard()}
	if err := agent.syncWritableExternalMountsBeforeCommit(ctx, pod, "trainer", hostPID); err != nil {
		t.Fatalf("expected syncWritableExternalMountsBeforeCommit to succeed, got %v", err)
	}
	wantPaths := []string{
		filepath.Join(pidDir, "root", "mnt", "pd-ckpt"),
		filepath.Join(pidDir, "root", "mnt", "filestore"),
	}
	if !slices.Equal(syncedPaths, wantPaths) {
		t.Fatalf("synced mounts = %v, want %v (skipping /, proc, tmpfs, ro, and emptyDir)", syncedPaths, wantPaths)
	}

	// End-to-end capturePodOnce check: if Syncfs returns EIO, capture aborts BEFORE GCS gcs-index.json commit!
	gcsClient, gcsState := newFakeAgentGCS(t, "syncfs-bkt", "hibernaut")
	basePath := t.TempDir()
	job := &batchv1.Job{
		ObjectMeta: metav1.ObjectMeta{Name: "csi-job", Namespace: "default", UID: "uid-csi-job"},
	}
	pod.UID = "uid-csi-pod"
	pod.Spec.NodeName = "node-csi"
	pod.Labels = map[string]string{workload.LabelEnabled: "true", "batch.kubernetes.io/job-name": "csi-job"}
	pod.Annotations = map[string]string{"hibernaut.gke.io/injected": "true", annTriggerPreemption: "true"}
	pod.OwnerReferences = []metav1.OwnerReference{{
		APIVersion: "batch/v1", Kind: "Job", Name: "csi-job", UID: "uid-csi-job", Controller: ptr.To(true), BlockOwnerDeletion: ptr.To(true),
	}}
	pod.Status = corev1.PodStatus{
		Phase: corev1.PodRunning,
		ContainerStatuses: []corev1.ContainerStatus{{
			Name:        "trainer",
			ContainerID: "containerd://cid-syncfs",
			Ready:       true,
			State:       corev1.ContainerState{Running: &corev1.ContainerStateRunning{}},
		}},
	}
	sm := &unstructured.Unstructured{
		Object: map[string]interface{}{
			"apiVersion": "hibernaut.gke.io/v1alpha1",
			"kind":       "Hibernaut",
			"metadata":   map[string]interface{}{"name": "csi-job", "namespace": "default", "uid": "uid-sm-csi"},
			"spec":       map[string]interface{}{"workloadKind": "Job", "workloadName": "csi-job", "logicalKey": "default/csi-job"},
			"status":     map[string]interface{}{"phase": "Running"},
		},
	}

	origCkpt := checkpointExecutorFn
	t.Cleanup(func() { checkpointExecutorFn = origCkpt })
	var capturedUID string
	checkpointExecutorFn = func(_ context.Context, _ snapshotruntime.Runtime, _ logr.Logger, req executor.CheckpointRequest, cfg *types.AgentConfig) error {
		closeMockPageServerFileForTest(req.PageServerFile)
		capturedUID = req.ContentUID
		dir, err := nsmount.ResolveArtifactPath(cfg.Storage.BasePath, req.ContentUID, req.ContainerName)
		if err != nil {
			return err
		}
		if err := os.MkdirAll(filepath.Join(dir, "checkpoint"), 0o755); err != nil {
			return err
		}
		_ = os.WriteFile(filepath.Join(dir, "manifest.yaml"), []byte("version: v1\n"), 0o644)
		_ = os.WriteFile(filepath.Join(dir, "pstree.img"), []byte("pstree"), 0o644)
		_ = os.WriteFile(filepath.Join(dir, "checkpoint", "pstree.img"), []byte("pstree"), 0o644)
		_ = os.WriteFile(filepath.Join(dir, "checkpoint", "pages-1.img"), []byte("pages"), 0o644)
		return nil
	}

	syncfsMountFunc = func(p string) error {
		if strings.HasSuffix(p, "/mnt/filestore") {
			return syscall.EIO
		}
		return nil
	}

	dynClient := dynamicfake.NewSimpleDynamicClientWithCustomListKinds(
		runtime.NewScheme(),
		map[schema.GroupVersionResource]string{hibernautGVR: "HibernautList"},
		sm,
	)
	fullAgent := &HibernautAgent{
		cfg: &types.AgentConfig{
			NodeName: "node-csi",
			Storage:  types.StorageSpec{BasePath: basePath},
		},
		nodeName:  "node-csi",
		rt:        &fakeTestRuntime{pid: hostPID},
		clientset: k8sfake.NewSimpleClientset(job, pod),
		dynClient: dynClient,
		gcsClient: gcsClient,
		log:       logr.Discard(),
	}
	fullAgent.capturePodOnce(ctx, pod, "SimulatedPreemption")

	if capturedUID == "" {
		t.Fatal("expected checkpointExecutorFn to run before syncfs pre-commit gate")
	}
	if gcsState.hasSnapshotIndex("syncfs-bkt", capturedUID, "trainer") {
		t.Fatalf("gcs-index.json for %s was committed despite syncfs EIO", capturedUID)
	}

	// Positive control on identical fixture: when syncfs succeeds, gcs-index.json MUST commit!
	capturedUID = ""
	syncfsMountFunc = func(string) error { return nil }
	podOK := pod.DeepCopy()
	podOK.Name = "csi-writer-1"
	podOK.UID = "uid-csi-pod-ok"
	_, _ = fullAgent.clientset.CoreV1().Pods("default").Create(ctx, podOK, metav1.CreateOptions{})
	_ = unstructured.SetNestedField(sm.Object, "Running", "status", "phase")
	_, _ = dynClient.Resource(hibernautGVR).Namespace("default").UpdateStatus(ctx, sm, metav1.UpdateOptions{})
	fullAgent.capturePodOnce(ctx, podOK, "SimulatedPreemption")
	if capturedUID == "" || !gcsState.hasSnapshotIndex("syncfs-bkt", capturedUID, "trainer") {
		t.Fatalf("non-vacuity check failed: expected gcs-index.json committed when syncfs succeeds (capturedUID=%q)", capturedUID)
	}
}

func TestStartupRecoverStrandedFrozenPodCgroups(t *testing.T) {
	cgBase := t.TempDir()
	markerDir := t.TempDir()

	podSliceRel := "kubepods.slice/kubepods-burstable.slice/kubepods-burstable-podabc.slice"
	trainerRel := podSliceRel + "/cri-containerd-trainer.scope"
	sidecarThawRel := podSliceRel + "/cri-containerd-sidecar.scope"
	sidecarPreFrozenRel := podSliceRel + "/cri-containerd-prefrozen.scope"
	outsideSysRel := "system.slice/kubelet.service"

	for _, rel := range []string{trainerRel, sidecarThawRel, sidecarPreFrozenRel, outsideSysRel} {
		dir := filepath.Join(cgBase, rel)
		if err := os.MkdirAll(dir, 0o755); err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(filepath.Join(dir, "cgroup.freeze"), []byte("1\n"), 0o644); err != nil {
			t.Fatal(err)
		}
	}

	validMarker := frozenPodSliceMarker{
		CgroupRoot: "/" + trainerRel,
		PreFrozen:  []string{"/" + sidecarPreFrozenRel},
	}
	rawValid, _ := json.Marshal(validMarker)
	validMarkerPath := filepath.Join(markerDir, "podabc.json")
	if err := os.WriteFile(validMarkerPath, rawValid, 0o600); err != nil {
		t.Fatal(err)
	}

	evilMarker := frozenPodSliceMarker{
		CgroupRoot: "/kubepods.slice/../../system.slice/kubelet.service",
	}
	rawEvil, _ := json.Marshal(evilMarker)
	evilMarkerPath := filepath.Join(markerDir, "evil-traversal.json")
	if err := os.WriteFile(evilMarkerPath, rawEvil, 0o600); err != nil {
		t.Fatal(err)
	}

	origCgBase := hostCgroupRootPath
	origMarkerDir := frozenPodSlicesMarkerDir
	origFreezeFn := writeCgroupFreezeFn
	t.Cleanup(func() {
		hostCgroupRootPath = origCgBase
		frozenPodSlicesMarkerDir = origMarkerDir
		writeCgroupFreezeFn = origFreezeFn
	})
	hostCgroupRootPath = cgBase
	frozenPodSlicesMarkerDir = markerDir

	recovered := recoverStrandedFrozenPodCgroupsOnStartup(logr.Discard())
	if recovered != 1 {
		t.Fatalf("recoverStrandedFrozenPodCgroupsOnStartup = %d, want 1", recovered)
	}

	assertFreeze := func(rel, want string) {
		t.Helper()
		b, err := os.ReadFile(filepath.Join(cgBase, rel, "cgroup.freeze"))
		if err != nil {
			t.Fatal(err)
		}
		if strings.TrimSpace(string(b)) != want {
			t.Fatalf("cgroup.freeze for %s = %q, want %q", rel, strings.TrimSpace(string(b)), want)
		}
	}
	assertFreeze(trainerRel, "0")
	assertFreeze(sidecarThawRel, "0")
	assertFreeze(sidecarPreFrozenRel, "1")
	assertFreeze(outsideSysRel, "1")

	if _, err := os.Stat(validMarkerPath); !os.IsNotExist(err) {
		t.Fatalf("expected valid marker %s removed after thaw, got err=%v", validMarkerPath, err)
	}
}

func TestAgentRemountNosuidSeccompAndHMACSecretIsolation(t *testing.T) {
	ctx := context.Background()

	t.Run("host /var/lib/hibernaut/bin remount enforces nosuid,nodev and installs criu-seccomp.json", func(t *testing.T) {
		entries, err := os.ReadDir(".")
		if err != nil {
			t.Fatal(err)
		}
		var srcBuf strings.Builder
		for _, entry := range entries {
			name := entry.Name()
			if entry.IsDir() || !strings.HasSuffix(name, ".go") || strings.HasSuffix(name, "_test.go") {
				continue
			}
			b, rErr := os.ReadFile(name)
			if rErr != nil {
				t.Fatal(rErr)
			}
			srcBuf.Write(b)
			srcBuf.WriteByte('\n')
		}
		src := srcBuf.String()
		if !strings.Contains(src, "mount -o remount,exec,nosuid,nodev /var/lib/hibernaut/bin") {
			t.Fatal("expected mount -o remount,exec,nosuid,nodev /var/lib/hibernaut/bin in cmd/hibernaut-agent/*.go")
		}
		if strings.Contains(src, "remount,exec,suid") {
			t.Fatal("forbidden remount,exec,suid still present in cmd/hibernaut-agent/*.go")
		}

		secDir := t.TempDir()
		if err := installHostSeccompProfiles(secDir, logr.Discard()); err != nil {
			t.Fatalf("installHostSeccompProfiles failed: %v", err)
		}
		for _, fname := range []string{
			internalauth.SeccompProfileFileName,
			internalauth.LegacySeccompFileName,
			internalauth.CompatCRIUSeccompFileName,
		} {
			if _, sErr := os.Stat(filepath.Join(secDir, fname)); sErr != nil {
				t.Fatalf("expected seccomp profile %s installed: %v", fname, sErr)
			}
		}
	})

	t.Run("custom HMAC secret lookup blocks hibernaut-system and hibernaut-internal-auth confused deputy", func(t *testing.T) {
		if cands := customManifestHMACCandidateNamespaces("tenant-ns", "hibernaut-system", ""); !slices.Equal(cands, []string{"tenant-ns"}) {
			t.Fatalf("expected strictly [tenant-ns], got %v", cands)
		}
		if cands := customManifestHMACCandidateNamespaces("tenant-ns", "hibernaut-system", "hibernaut-system"); len(cands) != 0 {
			t.Fatalf("expected cross-namespace refNS=hibernaut-system to be rejected, got %v", cands)
		}
		if cands := customManifestHMACCandidateNamespaces("hibernaut-system", "hibernaut-system", ""); len(cands) != 0 {
			t.Fatalf("expected podNS=hibernaut-system to return empty candidate list, got %v", cands)
		}

		sysSecret := &corev1.Secret{
			ObjectMeta: metav1.ObjectMeta{Name: internalauth.InternalAuthSecretName, Namespace: "hibernaut-system"},
			Data: map[string][]byte{
				internalauth.SecretKeyCACert:       []byte("PUBLIC-CA-CERT-ORACLE"),
				internalauth.SecretKeyManifestHMAC: []byte("cluster-hmac-key"),
			},
		}
		sameNameInTenant := &corev1.Secret{
			ObjectMeta: metav1.ObjectMeta{Name: internalauth.InternalAuthSecretName, Namespace: "tenant-ns"},
			Data: map[string][]byte{
				internalauth.SecretKeyManifestHMAC: []byte("forged-internal-auth-name"),
			},
		}
		k8sClient := k8sfake.NewSimpleClientset(sysSecret, sameNameInTenant)
		agent := &HibernautAgent{
			clientset:           k8sClient,
			podNamespace:        "hibernaut-system",
			manifestHMACKey:     []byte("cluster-hmac-key"),
			requireManifestHMAC: true,
			log:                 logr.Discard(),
		}

		// Attempt 1: reference hibernaut-system/hibernaut-internal-auth key=ca.crt
		evilPod1 := &corev1.Pod{
			ObjectMeta: metav1.ObjectMeta{
				Name:      "attacker-pod-1",
				Namespace: "tenant-ns",
				Annotations: map[string]string{
					annManifestHMACSecretName: "hibernaut-system/hibernaut-internal-auth",
					annManifestHMACSecretKey:  "ca.crt",
				},
			},
		}
		p1, prev1, req1 := agent.getManifestHMACKeysConfigForPod(ctx, evilPod1)
		if p1 != nil || prev1 != nil || !req1 {
			t.Fatalf("expected nil keys + req=true for cross-ns hibernaut-internal-auth ca.crt oracle attempt, got p=%q prev=%q req=%t", p1, prev1, req1)
		}

		// Attempt 2: reference hibernaut-internal-auth even inside tenant-ns -> explicitly forbidden secret name!
		evilPod2 := &corev1.Pod{
			ObjectMeta: metav1.ObjectMeta{
				Name:      "attacker-pod-2",
				Namespace: "tenant-ns",
				Annotations: map[string]string{
					annManifestHMACSecretName: internalauth.InternalAuthSecretName,
				},
			},
		}
		p2, prev2, req2 := agent.getManifestHMACKeysConfigForPod(ctx, evilPod2)
		if p2 != nil || prev2 != nil || !req2 {
			t.Fatalf("expected nil keys + req=true for forbidden secret name %q, got p=%q prev=%q req=%t", internalauth.InternalAuthSecretName, p2, prev2, req2)
		}
	})

	t.Run("agent defaults isManifestHMACRequired to true when env vars are unset", func(t *testing.T) {
		t.Setenv("HIBERNAUT_REQUIRE_MANIFEST_HMAC", "")
		t.Setenv("GCS_REQUIRE_SIGNED_MANIFESTS", "")
		a := &HibernautAgent{log: logr.Discard()}
		if !a.isManifestHMACRequired() {
			t.Fatal("expected isManifestHMACRequired() == true by default when env vars are unset")
		}
	})
}

func TestRTXPro6000AndClusterWideKernelDriverSkewFastFail(t *testing.T) {
	ctx := context.Background()

	t.Run("RTX PRO 6000 is recognized without emitting UnrecognizedAccelerator", func(t *testing.T) {
		for _, model := range []string{
			"NVIDIA RTX PRO 6000 Blackwell Server Edition",
			"NVIDIA RTX PRO 6000",
		} {
			if !isKnownNVIDIAGPUProductName(model) {
				t.Fatalf("expected isKnownNVIDIAGPUProductName(%q) == true", model)
			}
		}
	})

	t.Run("pool-wide CheckDriverVersion skew fast-fails N to compatible N-1, or directly to ColdRestart when both N and N-1 mismatch all Ready GPU nodes", func(t *testing.T) {
		origSleep := restoreBackoffSleepFn
		t.Cleanup(func() { restoreBackoffSleepFn = origSleep })
		restoreBackoffSleepFn = func(context.Context, time.Duration) error { return nil }

		gcsClient, _ := newFakeAgentGCS(t, "skew-bkt", "hibernaut")
		basePath := t.TempDir()

		writeSnapWithDriver := func(snapID, driverVer, kernelVer string) {
			seedAgentCommittedSnapshot(t, gcsClient, "default", snapID, "trainer", 1024)
			artDir, err := nsmount.ResolveArtifactPath(basePath, snapID, "trainer")
			if err != nil {
				t.Fatal(err)
			}
			if err := os.MkdirAll(filepath.Join(artDir, "checkpoint"), 0o755); err != nil {
				t.Fatal(err)
			}
			m := &types.CheckpointManifest{
				Artifact: types.ArtifactManifest{ContentUID: snapID, ContainerName: "trainer"},
				Host:     types.HostManifest{CPUArch: "amd64", KernelVersion: kernelVer},
				CUDA:     types.CUDAManifest{PIDs: []int{100}, SourceDriverVersion: driverVer},
			}
			if err := types.WriteManifest(artDir, m); err != nil {
				t.Fatal(err)
			}
		}

		snapOldPool := "1111-snap-old-driver-1790000100"
		snapCompatiblePrev := "2222-snap-new-driver-1790000050"
		snapIncompatiblePrev := "3333-snap-also-old-1790000050"
		writeSnapWithDriver(snapOldPool, "580.82.07", "6.6.72+")
		writeSnapWithDriver(snapCompatiblePrev, "580.95.05", "6.6.87+")
		writeSnapWithDriver(snapIncompatiblePrev, "580.82.07", "6.6.72+")

		readyUpgradedNode1 := &corev1.Node{
			ObjectMeta: metav1.ObjectMeta{
				Name:   "g2-node-1",
				Labels: map[string]string{"cloud.google.com/gke-accelerator": "nvidia-l4", "nvidia.com/cuda.driver-version.full": "580.95.05"},
			},
			Status: corev1.NodeStatus{
				NodeInfo:    corev1.NodeSystemInfo{KernelVersion: "6.6.87+"},
				Allocatable: corev1.ResourceList{corev1.ResourceName("nvidia.com/gpu"): resource.MustParse("1")},
				Conditions:  []corev1.NodeCondition{{Type: corev1.NodeReady, Status: corev1.ConditionTrue}},
			},
		}
		readyUpgradedNode2 := readyUpgradedNode1.DeepCopy()
		readyUpgradedNode2.Name = "g2-node-2"

		job := &batchv1.Job{ObjectMeta: metav1.ObjectMeta{Name: "skew-job", Namespace: "default", UID: "uid-skew-job"}}
		makePod := func(name string) *corev1.Pod {
			return &corev1.Pod{
				ObjectMeta: metav1.ObjectMeta{
					Name:      name,
					Namespace: "default",
					UID:       k8stypes.UID("uid-" + name),
					Labels:    map[string]string{workload.LabelEnabled: "true", "batch.kubernetes.io/job-name": "skew-job"},
					Annotations: map[string]string{
						workload.AnnotationFallbackPolicy: workload.FallbackColdRestart,
						annEntrypointContainer:            "true",
					},
					OwnerReferences: []metav1.OwnerReference{{
						APIVersion: "batch/v1", Kind: "Job", Name: "skew-job", UID: "uid-skew-job", Controller: ptr.To(true), BlockOwnerDeletion: ptr.To(true),
					}},
				},
				Spec: corev1.PodSpec{
					NodeName:     "g2-node-1",
					NodeSelector: map[string]string{"cloud.google.com/gke-accelerator": "nvidia-l4"},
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

		// Case A: Snapshot N mismatches all Ready GPU nodes, but N-1 matches the upgraded pool -> immediate fallback to N-1!
		podA := makePod("skew-pod-a")
		smA := &unstructured.Unstructured{
			Object: map[string]interface{}{
				"apiVersion": "hibernaut.gke.io/v1alpha1",
				"kind":       "Hibernaut",
				"metadata":   map[string]interface{}{"name": "skew-job", "namespace": "default", "uid": "uid-sm-a"},
				"spec":       map[string]interface{}{"workloadKind": "Job", "workloadName": "skew-job", "logicalKey": "default/skew-job"},
				"status": map[string]interface{}{
					"phase":                  "Restoring",
					"lastSnapshotID":         snapOldPool,
					"snapshotBucket":         "skew-bkt",
					"previousSnapshotID":     snapCompatiblePrev,
					"previousSnapshotBucket": "skew-bkt",
				},
			},
		}
		dynA := dynamicfake.NewSimpleDynamicClientWithCustomListKinds(runtime.NewScheme(), map[schema.GroupVersionResource]string{hibernautGVR: "HibernautList"}, smA)
		agentA := &HibernautAgent{
			cfg:       &types.AgentConfig{NodeName: "g2-node-1", HostKernelVersion: "6.6.87+", Storage: types.StorageSpec{BasePath: basePath}},
			nodeName:  "g2-node-1",
			clientset: k8sfake.NewSimpleClientset(readyUpgradedNode1, readyUpgradedNode2, job, podA),
			dynClient: dynA,
			gcsClient: gcsClient,
			log:       logr.Discard(),
		}
		driverErr := compat.NewIncompatibleError(compat.GateInspect, []compat.Mismatch{{
			Check:  compat.CheckDriverVersion,
			Source: "580.82.07",
			Target: "580.95.05",
		}})
		agentA.handleRestoreAttemptFailure(ctx, podA, "cid-a", snapOldPool, "trainer", "10ms", driverErr, false, false, true)

		gotSMA, _ := dynA.Resource(hibernautGVR).Namespace("default").Get(ctx, "skew-job", metav1.GetOptions{})
		gotTargetA, _, _ := unstructured.NestedString(gotSMA.Object, "status", "restoreTargetSnapshotID")
		gotPhaseA, _, _ := unstructured.NestedString(gotSMA.Object, "status", "phase")
		gotIncompatA, _, _ := unstructured.NestedStringSlice(gotSMA.Object, "status", "incompatibleSnapshotIDs")
		if gotPhaseA != "Migrating" || gotTargetA != snapCompatiblePrev {
			t.Fatalf("expected immediate fallback to compatible N-1 (%s) in phase Migrating, got phase=%q target=%q", snapCompatiblePrev, gotPhaseA, gotTargetA)
		}
		if !slices.Contains(gotIncompatA, snapOldPool) {
			t.Fatalf("expected %s recorded in status.incompatibleSnapshotIDs, got %v", snapOldPool, gotIncompatA)
		}

		// Case B: BOTH Snapshot N and N-1 mismatch EVERY Ready GPU node -> immediate ColdRestartFallback on attempt 1 (0 extra retries)!
		podB := makePod("skew-pod-b")
		smB := &unstructured.Unstructured{
			Object: map[string]interface{}{
				"apiVersion": "hibernaut.gke.io/v1alpha1",
				"kind":       "Hibernaut",
				"metadata":   map[string]interface{}{"name": "skew-job", "namespace": "default", "uid": "uid-sm-b"},
				"spec":       map[string]interface{}{"workloadKind": "Job", "workloadName": "skew-job", "logicalKey": "default/skew-job"},
				"status": map[string]interface{}{
					"phase":                  "Restoring",
					"lastSnapshotID":         snapOldPool,
					"snapshotBucket":         "skew-bkt",
					"previousSnapshotID":     snapIncompatiblePrev,
					"previousSnapshotBucket": "skew-bkt",
				},
			},
		}
		dynB := dynamicfake.NewSimpleDynamicClientWithCustomListKinds(runtime.NewScheme(), map[schema.GroupVersionResource]string{hibernautGVR: "HibernautList"}, smB)
		agentB := &HibernautAgent{
			cfg:       &types.AgentConfig{NodeName: "g2-node-1", HostKernelVersion: "6.6.87+", Storage: types.StorageSpec{BasePath: basePath}},
			nodeName:  "g2-node-1",
			clientset: k8sfake.NewSimpleClientset(readyUpgradedNode1, readyUpgradedNode2, job, podB),
			dynClient: dynB,
			gcsClient: gcsClient,
			log:       logr.Discard(),
		}
		agentB.handleRestoreAttemptFailure(ctx, podB, "cid-b", snapOldPool, "trainer", "10ms", driverErr, false, false, true)

		gotSMB, _ := dynB.Resource(hibernautGVR).Namespace("default").Get(ctx, "skew-job", metav1.GetOptions{})
		gotPhaseB, _, _ := unstructured.NestedString(gotSMB.Object, "status", "phase")
		gotExhaustedB, _, _ := unstructured.NestedString(gotSMB.Object, "status", "exhaustedSnapshotID")
		gotCauseB, _, _ := unstructured.NestedString(gotSMB.Object, "status", "coldRestartCause")
		gotIncompatB, _, _ := unstructured.NestedStringSlice(gotSMB.Object, "status", "incompatibleSnapshotIDs")
		if gotPhaseB != "Migrating (ColdRestart)" || gotExhaustedB != snapOldPool {
			t.Fatalf("expected immediate ColdRestartFallback when both N and N-1 mismatch all Ready GPU nodes, got phase=%q exhausted=%q", gotPhaseB, gotExhaustedB)
		}
		if gotCauseB != workload.ColdRestartCauseClusterWideABISkew {
			t.Fatalf("expected coldRestartCause=%q, got %q", workload.ColdRestartCauseClusterWideABISkew, gotCauseB)
		}
		if !slices.Contains(gotIncompatB, snapOldPool) || !slices.Contains(gotIncompatB, snapIncompatiblePrev) {
			t.Fatalf("expected both %s and %s in status.incompatibleSnapshotIDs, got %v", snapOldPool, snapIncompatiblePrev, gotIncompatB)
		}

		// Case C: Rolling node-pool upgrade in progress (g2-node-old still has matching 580.82.07!) -> MUST NOT fast-fail!
		oldDriverNode := readyUpgradedNode1.DeepCopy()
		oldDriverNode.Name = "g2-node-old"
		oldDriverNode.Labels["nvidia.com/cuda.driver-version.full"] = "580.82.07"
		oldDriverNode.Status.NodeInfo.KernelVersion = "6.6.72+"

		podC := makePod("skew-pod-c")
		dynC := dynamicfake.NewSimpleDynamicClientWithCustomListKinds(runtime.NewScheme(), map[schema.GroupVersionResource]string{hibernautGVR: "HibernautList"}, smB.DeepCopy())
		agentC := &HibernautAgent{
			cfg:       &types.AgentConfig{NodeName: "g2-node-1", HostKernelVersion: "6.6.87+", Storage: types.StorageSpec{BasePath: basePath}},
			nodeName:  "g2-node-1",
			clientset: k8sfake.NewSimpleClientset(readyUpgradedNode1, oldDriverNode, job, podC),
			dynClient: dynC,
			gcsClient: gcsClient,
			log:       logr.Discard(),
		}
		agentC.handleRestoreAttemptFailure(ctx, podC, "cid-c", snapOldPool, "trainer", "10ms", driverErr, false, false, true)

		gotSMC, _ := dynC.Resource(hibernautGVR).Namespace("default").Get(ctx, "skew-job", metav1.GetOptions{})
		gotPhaseC, _, _ := unstructured.NestedString(gotSMC.Object, "status", "phase")
		gotIncompatNodesC, _, _ := unstructured.NestedStringSlice(gotSMC.Object, "status", "incompatibleRestoreNodes")
		if gotPhaseC != "Migrating" || !slices.Contains(gotIncompatNodesC, "g2-node-1") {
			t.Fatalf("expected normal incompatibleRestoreNodes reschedule onto compatible g2-node-old during rolling upgrade, got phase=%q incompatNodes=%v", gotPhaseC, gotIncompatNodesC)
		}

		_ = errors.New
	})
}
