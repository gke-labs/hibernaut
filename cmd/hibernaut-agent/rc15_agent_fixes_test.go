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
	"encoding/binary"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"os/exec"
	"os/signal"
	"path/filepath"
	"runtime"
	"slices"
	"strconv"
	"strings"
	"sync"
	"syscall"
	"testing"
	"time"
	"unsafe"

	"github.com/go-logr/logr"
	"github.com/go-logr/logr/funcr"
	"golang.org/x/sys/unix"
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

	"github.com/GoogleCloudPlatform/gke-hibernaut/pkg/internalauth"
	"github.com/GoogleCloudPlatform/gke-hibernaut/pkg/workload"
)

func installTestSeccompFailSyncfsEIO() error {
	var auditArch, sysSyncfs uint32
	switch runtime.GOARCH {
	case "amd64":
		auditArch = 0xc000003e
		sysSyncfs = uint32(unix.SYS_SYNCFS)
	case "arm64":
		auditArch = 0xc00000b7
		sysSyncfs = uint32(unix.SYS_SYNCFS)
	default:
		return fmt.Errorf("unsupported arch for seccomp test: %s", runtime.GOARCH)
	}
	if err := unix.Prctl(unix.PR_SET_NO_NEW_PRIVS, 1, 0, 0, 0); err != nil {
		return fmt.Errorf("PR_SET_NO_NEW_PRIVS: %w", err)
	}
	filter := []unix.SockFilter{
		{Code: unix.BPF_LD | unix.BPF_W | unix.BPF_ABS, K: 4},
		{Code: unix.BPF_JMP | unix.BPF_JEQ | unix.BPF_K, Jt: 0, Jf: 3, K: auditArch},
		{Code: unix.BPF_LD | unix.BPF_W | unix.BPF_ABS, K: 0},
		{Code: unix.BPF_JMP | unix.BPF_JEQ | unix.BPF_K, Jt: 0, Jf: 1, K: sysSyncfs},
		{Code: unix.BPF_RET | unix.BPF_K, K: unix.SECCOMP_RET_ERRNO | uint32(unix.EIO)},
		{Code: unix.BPF_RET | unix.BPF_K, K: unix.SECCOMP_RET_ALLOW},
	}
	prog := unix.SockFprog{
		Len:    uint16(len(filter)),
		Filter: &filter[0],
	}
	if err := unix.Prctl(unix.PR_SET_SECCOMP, unix.SECCOMP_MODE_FILTER, uintptr(unsafe.Pointer(&prog)), 0, 0); err != nil {
		return fmt.Errorf("PR_SET_SECCOMP: %w", err)
	}
	return nil
}

func TestMain(m *testing.M) {
	if len(os.Args) == 4 && os.Args[1] == "--syncfs-mount-in-root" {
		if os.Getenv("HIBERNAUT_TEST_SYNCFS_HANG_HELPER") == "1" {
			signal.Ignore(syscall.SIGTERM, syscall.SIGINT, syscall.SIGHUP)
			time.Sleep(30 * time.Second)
			os.Exit(0)
		}
		if os.Getenv("HIBERNAUT_TEST_SECCOMP_FAIL_SYNCFS") == "1" {
			if err := installTestSeccompFailSyncfsEIO(); err != nil {
				fmt.Fprintln(os.Stderr, err)
				os.Exit(2)
			}
		}
		if err := runSyncfsMountInRootHelper(os.Args[2], os.Args[3]); err != nil {
			fmt.Fprintln(os.Stderr, err)
			os.Exit(1)
		}
		os.Exit(0)
	}
	if len(os.Args) == 3 && os.Args[1] == "--syncfs-mount-path" {
		if os.Getenv("HIBERNAUT_TEST_SYNCFS_HANG_HELPER") == "1" {
			signal.Ignore(syscall.SIGTERM, syscall.SIGINT, syscall.SIGHUP)
			time.Sleep(30 * time.Second)
			os.Exit(0)
		}
		if os.Getenv("HIBERNAUT_TEST_SECCOMP_FAIL_SYNCFS") == "1" {
			if err := installTestSeccompFailSyncfsEIO(); err != nil {
				fmt.Fprintln(os.Stderr, err)
				os.Exit(2)
			}
		}
		if err := runSyncfsMountPathHelper(os.Args[2]); err != nil {
			fmt.Fprintln(os.Stderr, err)
			os.Exit(1)
		}
		os.Exit(0)
	}
	os.Exit(m.Run())
}

// closeMockPageServerFileForTest sends CRIU's PS_IOV_CLOSE (0x1023) frame and
// reads the 4-byte close status acknowledgment before closing f so mocked
// checkpointExecutorFn tests satisfy 's premature-EOF guard.
func closeMockPageServerFileForTest(f *os.File) {
	if f == nil {
		return
	}
	var closeHdr [32]byte
	binary.LittleEndian.PutUint32(closeHdr[0:4], 0x1023)
	if _, err := f.Write(closeHdr[:]); err == nil {
		var ack [4]byte
		_, _ = io.ReadFull(f, ack[:])
	}
	_ = f.Close()
}

func TestRC15RealNonMockedSubprocessSyncfsPositiveAndNegativeControl(t *testing.T) {
	if os.Getenv("HIBERNAUT_TEST_REAL_SYNCFS_USERNS") != "1" {
		cmd := exec.Command(os.Args[0], "-test.run=^TestRC15RealNonMockedSubprocessSyncfsPositiveAndNegativeControl$", "-test.v")
		cmd.Env = append(os.Environ(), "HIBERNAUT_TEST_REAL_SYNCFS_USERNS=1")
		cmd.SysProcAttr = &syscall.SysProcAttr{
			Cloneflags:  syscall.CLONE_NEWUSER | syscall.CLONE_NEWNS,
			UidMappings: []syscall.SysProcIDMap{{ContainerID: 0, HostID: os.Getuid(), Size: 1}},
			GidMappings: []syscall.SysProcIDMap{{ContainerID: 0, HostID: os.Getgid(), Size: 1}},
		}
		out, err := cmd.CombinedOutput()
		if errors.Is(err, syscall.EPERM) || strings.Contains(string(out), "operation not permitted") {
			t.Skipf("unprivileged userns unavailable: %v (%s)", err, out)
		}
		if err != nil {
			t.Fatalf("userns child failed: %v\n%s", err, out)
		}
		if !strings.Contains(string(out), "SECCOMP_SYNCFS_VERIFIED=1") {
			t.Fatalf("userns child exited 0 without seccomp verification marker:\n%s", out)
		}
		return
	}

	ctx := context.Background()
	procRoot := t.TempDir()
	const hostPID = 6160
	pidDir := filepath.Join(procRoot, strconv.Itoa(hostPID))
	pdDir := filepath.Join(pidDir, "root", "mnt", "pd-ckpt")
	nfsDir := filepath.Join(pidDir, "root", "mnt", "filestore")
	fileSubMount := filepath.Join(pidDir, "root", "mnt", "state.sqlite")
	if err := os.MkdirAll(pdDir, 0o755); err != nil {
		t.Fatal(err)
	}
	if err := os.MkdirAll(nfsDir, 0o755); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(fileSubMount, nil, 0o644); err != nil {
		t.Fatal(err)
	}

	// Bind-mount distinct mounts onto pdDir, nfsDir, and single-file subPath fileSubMount
	// so STATX_MNT_ID differs from container rootfs just like real container mounts.
	pdBacking := t.TempDir()
	nfsBacking := t.TempDir()
	sqliteBacking := filepath.Join(t.TempDir(), "backing-state.sqlite")
	if err := os.WriteFile(filepath.Join(pdBacking, "step-100.pt"), []byte("weights"), 0o644); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(sqliteBacking, []byte("sqlite-wal-bytes"), 0o644); err != nil {
		t.Fatal(err)
	}
	if err := unix.Mount(pdBacking, pdDir, "", unix.MS_BIND, ""); err != nil {
		t.Fatalf("bind mount pdDir: %v", err)
	}
	defer unix.Unmount(pdDir, unix.MNT_DETACH)
	if err := unix.Mount(nfsBacking, nfsDir, "", unix.MS_BIND, ""); err != nil {
		t.Fatalf("bind mount nfsDir: %v", err)
	}
	defer unix.Unmount(nfsDir, unix.MNT_DETACH)
	if err := unix.Mount(sqliteBacking, fileSubMount, "", unix.MS_BIND, ""); err != nil {
		t.Fatalf("bind mount file subPath: %v", err)
	}
	defer unix.Unmount(fileSubMount, unix.MNT_DETACH)

	mountinfo := strings.Join([]string{
		"100 80 0:55 / / rw,relatime - overlay overlay rw,lowerdir=/l,upperdir=/u,workdir=/w",
		"106 100 8:48 / /mnt/pd-ckpt rw,relatime - ext4 /dev/sdd rw",
		"107 100 0:99 /exports/shared /mnt/filestore rw,relatime - nfs4 10.0.0.2:/exports/shared rw",
		"108 100 8:48 /state.sqlite /mnt/state.sqlite rw,relatime - ext4 /dev/sdd rw",
	}, "\n")
	if err := os.WriteFile(filepath.Join(pidDir, "mountinfo"), []byte(mountinfo), 0o644); err != nil {
		t.Fatal(err)
	}

	origProc := agentProcRootPath
	origSyncfsFunc := syncfsMountFunc
	origSyncfsCtxFunc := syncfsMountContextFunc
	origTimeout := syncfsPerMountTimeout
	origCkpt := checkpointExecutorFn
	t.Cleanup(func() {
		agentProcRootPath = origProc
		syncfsMountFunc = origSyncfsFunc
		syncfsMountContextFunc = origSyncfsCtxFunc
		syncfsPerMountTimeout = origTimeout
		checkpointExecutorFn = origCkpt
	})
	agentProcRootPath = procRoot
	syncfsMountFunc = nil
	syncfsMountContextFunc = runBoundedSyncfsSubprocess
	syncfsPerMountTimeout = 5 * time.Second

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
		manifestYAML := fmt.Sprintf("artifact:\n  contentUID: %s\n  containerName: %s\nk8s:\n  podName: %s\n", req.ContentUID, req.ContainerName, req.PodName)
		if err := os.WriteFile(filepath.Join(dir, "manifest.yaml"), []byte(manifestYAML), 0o644); err != nil {
			return err
		}
		if err := os.WriteFile(filepath.Join(dir, "pstree.img"), []byte("pstree-top"), 0o644); err != nil {
			return err
		}
		if err := os.WriteFile(filepath.Join(dir, "checkpoint", "pstree.img"), []byte("pstree-sub"), 0o644); err != nil {
			return err
		}
		if err := os.WriteFile(filepath.Join(dir, "checkpoint", "pages-1.img"), []byte("pages-payload"), 0o644); err != nil {
			return err
		}
		return nil
	}

	gcsClient, gcsState := newFakeAgentGCS(t, "syncfs-real-bkt", "hibernaut")
	basePath := t.TempDir()
	job := &batchv1.Job{
		ObjectMeta: metav1.ObjectMeta{Name: "real-syncfs-job", Namespace: "default", UID: "uid-real-syncfs-job"},
	}
	makePod := func(name string) *corev1.Pod {
		return &corev1.Pod{
			ObjectMeta: metav1.ObjectMeta{
				Name:        name,
				Namespace:   "default",
				UID:         k8stypes.UID("uid-" + name),
				Labels:      map[string]string{workload.LabelEnabled: "true", "batch.kubernetes.io/job-name": "real-syncfs-job"},
				Annotations: map[string]string{"hibernaut.gke.io/injected": "true", annTriggerPreemption: "true"},
				OwnerReferences: []metav1.OwnerReference{{
					APIVersion: "batch/v1", Kind: "Job", Name: "real-syncfs-job", UID: "uid-real-syncfs-job", Controller: ptr.To(true), BlockOwnerDeletion: ptr.To(true),
				}},
			},
			Spec: corev1.PodSpec{
				NodeName: "node-real-syncfs",
				Volumes: []corev1.Volume{
					{Name: "pd-vol", VolumeSource: corev1.VolumeSource{PersistentVolumeClaim: &corev1.PersistentVolumeClaimVolumeSource{ClaimName: "pd-claim"}}},
					{Name: "nfs-vol", VolumeSource: corev1.VolumeSource{PersistentVolumeClaim: &corev1.PersistentVolumeClaimVolumeSource{ClaimName: "nfs-claim"}}},
				},
				Containers: []corev1.Container{{
					Name:  "trainer",
					Image: "pytorch:2.5",
					VolumeMounts: []corev1.VolumeMount{
						{Name: "pd-vol", MountPath: "/mnt/pd-ckpt"},
						{Name: "nfs-vol", MountPath: "/mnt/filestore"},
						{Name: "pd-vol", MountPath: "/mnt/state.sqlite", SubPath: "state.sqlite"},
					},
				}},
			},
			Status: corev1.PodStatus{
				Phase: corev1.PodRunning,
				ContainerStatuses: []corev1.ContainerStatus{{
					Name:        "trainer",
					ContainerID: "containerd://cid-" + name,
					Ready:       true,
					State:       corev1.ContainerState{Running: &corev1.ContainerStateRunning{}},
				}},
			},
		}
	}
	sm := &unstructured.Unstructured{
		Object: map[string]interface{}{
			"apiVersion": "hibernaut.gke.io/v1alpha1",
			"kind":       "Hibernaut",
			"metadata":   map[string]interface{}{"name": "real-syncfs-job", "namespace": "default", "uid": "uid-sm-real-syncfs"},
			"spec":       map[string]interface{}{"workloadKind": "Job", "workloadName": "real-syncfs-job", "logicalKey": "default/real-syncfs-job"},
			"status":     map[string]interface{}{"phase": "Running"},
		},
	}
	dynClient := dynamicfake.NewSimpleDynamicClientWithCustomListKinds(
		k8sruntime.NewScheme(),
		map[schema.GroupVersionResource]string{hibernautGVR: "HibernautList"},
		sm,
	)
	podOK := makePod("real-syncfs-pod-0")
	agent := &HibernautAgent{
		cfg: &types.AgentConfig{
			NodeName: "node-real-syncfs",
			Storage:  types.StorageSpec{BasePath: basePath},
		},
		nodeName:  "node-real-syncfs",
		rt:        &fakeTestRuntime{pid: hostPID},
		clientset: k8sfake.NewSimpleClientset(job, podOK),
		dynClient: dynClient,
		gcsClient: gcsClient,
		log:       logr.Discard(),
	}

	// 1. Positive control: real non-mocked subprocess syncfs on BOTH mounted directories AND single-file subPath mount succeeds!
	capturedUID = ""
	agent.capturePodOnce(ctx, podOK, "SimulatedPreemption")
	if capturedUID == "" || !gcsState.hasSnapshotIndex("syncfs-real-bkt", capturedUID, "trainer") {
		t.Fatalf("positive control failed: real subprocess syncfs did not commit gcs-index.json (capturedUID=%q)", capturedUID)
	}

	// 2. Revert-sensitive seccomp SYS_SYNCFS negative control:
	// With 4-instruction BPF seccomp filter returning EIO ONLY on __NR_syncfs, capture MUST
	// abort before committing gcs-index.json! If unix.Syncfs(fd) is removed, this assertion fails!
	t.Setenv("HIBERNAUT_TEST_SECCOMP_FAIL_SYNCFS", "1")
	curSM, err := dynClient.Resource(hibernautGVR).Namespace("default").Get(ctx, "real-syncfs-job", metav1.GetOptions{})
	if err != nil {
		t.Fatal(err)
	}
	_ = unstructured.SetNestedField(curSM.Object, "Running", "status", "phase")
	_, _ = dynClient.Resource(hibernautGVR).Namespace("default").UpdateStatus(ctx, curSM, metav1.UpdateOptions{})
	podSeccomp := makePod("real-syncfs-pod-seccomp")
	_, _ = agent.clientset.CoreV1().Pods("default").Create(ctx, podSeccomp, metav1.CreateOptions{})
	capturedUID = ""
	agent.capturePodOnce(ctx, podSeccomp, "SimulatedPreemption")
	if capturedUID == "" {
		t.Fatal("expected checkpointExecutorFn to run before seccomp SYS_SYNCFS EIO failure")
	}
	if gcsState.hasSnapshotIndex("syncfs-real-bkt", capturedUID, "trainer") {
		t.Fatalf("seccomp SYS_SYNCFS EIO failed open: gcs-index.json committed for %s (was unix.Syncfs removed?)", capturedUID)
	}
	t.Setenv("HIBERNAUT_TEST_SECCOMP_FAIL_SYNCFS", "")

	// 3. Negative control A: unmount /mnt/filestore and replace with a FIFO -> O_PATH + fstat rejects immediately without blocking!
	if err := unix.Unmount(nfsDir, unix.MNT_DETACH); err != nil {
		t.Fatal(err)
	}
	if err := os.RemoveAll(nfsDir); err != nil {
		t.Fatal(err)
	}
	if err := syscall.Mkfifo(nfsDir, 0o600); err != nil {
		t.Fatal(err)
	}
	directStart := time.Now()
	directErr := runSyncfsMountInRootHelper(filepath.Join(pidDir, "root"), "/mnt/filestore")
	if directErr == nil {
		t.Fatal("expected runSyncfsMountInRootHelper to reject FIFO at /mnt/filestore")
	}
	if dElapsed := time.Since(directStart); dElapsed >= 250*time.Millisecond {
		t.Fatalf("direct runSyncfsMountInRootHelper on FIFO blocked for %v, want < 250ms", dElapsed)
	}

	syncfsPerMountTimeout = 8 * time.Second
	curSM, _ = dynClient.Resource(hibernautGVR).Namespace("default").Get(ctx, "real-syncfs-job", metav1.GetOptions{})
	_ = unstructured.SetNestedField(curSM.Object, "Running", "status", "phase")
	_, _ = dynClient.Resource(hibernautGVR).Namespace("default").UpdateStatus(ctx, curSM, metav1.UpdateOptions{})

	podBad := makePod("real-syncfs-pod-1")
	_, _ = agent.clientset.CoreV1().Pods("default").Create(ctx, podBad, metav1.CreateOptions{})
	capturedUID = ""
	fifoStart := time.Now()
	agent.capturePodOnce(ctx, podBad, "SimulatedPreemption")
	fifoElapsed := time.Since(fifoStart)
	if fifoElapsed >= 6*time.Second {
		t.Fatalf("FIFO at mountpoint blocked up to 8s timeout (%v, want non-blocking O_PATH rejection)", fifoElapsed)
	}
	if capturedUID == "" {
		t.Fatal("expected checkpointExecutorFn to run before FIFO rejection")
	}
	if gcsState.hasSnapshotIndex("syncfs-real-bkt", capturedUID, "trainer") {
		t.Fatalf("negative control A failed: gcs-index.json committed for %s despite FIFO at /mnt/filestore", capturedUID)
	}

	// 4. Negative control B: restore mounted directory, make subprocess hang ignoring signals -> times out in 100ms and aborts BEFORE gcs-index.json!
	_ = os.Remove(nfsDir)
	if err := os.MkdirAll(nfsDir, 0o755); err != nil {
		t.Fatal(err)
	}
	if err := unix.Mount(nfsBacking, nfsDir, "", unix.MS_BIND, ""); err != nil {
		t.Fatal(err)
	}
	syncfsPerMountTimeout = 100 * time.Millisecond
	t.Setenv("HIBERNAUT_TEST_SYNCFS_HANG_HELPER", "1")
	curSM, _ = dynClient.Resource(hibernautGVR).Namespace("default").Get(ctx, "real-syncfs-job", metav1.GetOptions{})
	_ = unstructured.SetNestedField(curSM.Object, "Running", "status", "phase")
	_, _ = dynClient.Resource(hibernautGVR).Namespace("default").UpdateStatus(ctx, curSM, metav1.UpdateOptions{})

	podHang := makePod("real-syncfs-pod-2")
	_, _ = agent.clientset.CoreV1().Pods("default").Create(ctx, podHang, metav1.CreateOptions{})
	capturedUID = ""
	agent.capturePodOnce(ctx, podHang, "SimulatedPreemption")
	if capturedUID == "" {
		t.Fatal("expected checkpointExecutorFn to run before syncfs timeout")
	}
	if gcsState.hasSnapshotIndex("syncfs-real-bkt", capturedUID, "trainer") {
		t.Fatalf("negative control B failed: gcs-index.json committed for %s despite hung syncfs subprocess timeout", capturedUID)
	}
	fmt.Println("SECCOMP_SYNCFS_VERIFIED=1")
}

func TestRC15SyncfsHungSubprocessDeadlineAndHostPathSkipAndFUSEAdvisory(t *testing.T) {
	t.Run("hung subprocess ignoring signals returns within < 500ms without blocking on cmd.Wait", func(t *testing.T) {
		procRoot := t.TempDir()
		const hostPID = 6260
		pidDir := filepath.Join(procRoot, strconv.Itoa(hostPID))
		nfsDir := filepath.Join(pidDir, "root", "mnt", "dead-nfs")
		if err := os.MkdirAll(nfsDir, 0o755); err != nil {
			t.Fatal(err)
		}
		mountinfo := "107 100 0:99 /exports/dead /mnt/dead-nfs rw,relatime - nfs4 10.0.0.9:/exports/dead rw\n"
		if err := os.WriteFile(filepath.Join(pidDir, "mountinfo"), []byte(mountinfo), 0o644); err != nil {
			t.Fatal(err)
		}

		origProc := agentProcRootPath
		origSyncfsFunc := syncfsMountFunc
		origSyncfsCtxFunc := syncfsMountContextFunc
		origTimeout := syncfsPerMountTimeout
		t.Cleanup(func() {
			agentProcRootPath = origProc
			syncfsMountFunc = origSyncfsFunc
			syncfsMountContextFunc = origSyncfsCtxFunc
			syncfsPerMountTimeout = origTimeout
		})
		agentProcRootPath = procRoot
		syncfsMountFunc = nil
		syncfsMountContextFunc = runBoundedSyncfsSubprocess
		syncfsPerMountTimeout = 100 * time.Millisecond
		t.Setenv("HIBERNAUT_TEST_SYNCFS_HANG_HELPER", "1")

		agent := &HibernautAgent{log: logr.Discard()}
		start := time.Now()
		err := agent.syncWritableExternalMountsBeforeCommit(context.Background(), nil, "trainer", hostPID)
		elapsed := time.Since(start)
		if err == nil || !strings.Contains(err.Error(), "timed out") {
			t.Fatalf("expected timeout error from hung syncfs subprocess, got %v", err)
		}
		if elapsed >= 500*time.Millisecond {
			t.Fatalf("syncWritableExternalMountsBeforeCommit blocked for %v on hung child, want < 500ms", elapsed)
		}

		// Also verify clamping to shorter caller ctx deadline even when syncfsPerMountTimeout is 10s.
		syncfsPerMountTimeout = 10 * time.Second
		shortCtx, cancel := context.WithTimeout(context.Background(), 80*time.Millisecond)
		defer cancel()
		startShort := time.Now()
		errShort := agent.syncWritableExternalMountsBeforeCommit(shortCtx, nil, "trainer", hostPID)
		elapsedShort := time.Since(startShort)
		if errShort == nil || !errors.Is(errShort, context.DeadlineExceeded) {
			t.Fatalf("expected context.DeadlineExceeded on tight parent ctx, got %v", errShort)
		}
		if elapsedShort >= 500*time.Millisecond {
			t.Fatalf("clamped parent deadline took %v, want < 500ms", elapsedShort)
		}
	})

	t.Run("skips HostPath volumes and logs FUSE durability advisory", func(t *testing.T) {
		if !isPodLocalNonPersistentVolume(corev1.Volume{
			Name:         "node-hostpath",
			VolumeSource: corev1.VolumeSource{HostPath: &corev1.HostPathVolumeSource{Path: "/var/log"}},
		}) {
			t.Fatal("expected isPodLocalNonPersistentVolume(HostPath) == true")
		}

		procRoot := t.TempDir()
		const hostPID = 6360
		pidDir := filepath.Join(procRoot, strconv.Itoa(hostPID))
		for _, sub := range []string{"host-root", "mnt/pd-data", "mnt/gcs-fuse"} {
			if err := os.MkdirAll(filepath.Join(pidDir, "root", sub), 0o755); err != nil {
				t.Fatal(err)
			}
		}
		mountinfo := strings.Join([]string{
			"101 100 8:1 / /host-root rw,relatime - ext4 /dev/sda1 rw",
			"102 100 8:16 / /mnt/pd-data rw,relatime - ext4 /dev/sdb rw",
			"103 100 0:88 / /mnt/gcs-fuse rw,relatime - fuse.gcsfuse gcsfuse rw",
		}, "\n")
		if err := os.WriteFile(filepath.Join(pidDir, "mountinfo"), []byte(mountinfo), 0o644); err != nil {
			t.Fatal(err)
		}

		pod := &corev1.Pod{
			ObjectMeta: metav1.ObjectMeta{Name: "hostpath-fuse-pod", Namespace: "default"},
			Spec: corev1.PodSpec{
				Volumes: []corev1.Volume{
					{Name: "node-fs", VolumeSource: corev1.VolumeSource{HostPath: &corev1.HostPathVolumeSource{Path: "/"}}},
					{Name: "pd-vol", VolumeSource: corev1.VolumeSource{PersistentVolumeClaim: &corev1.PersistentVolumeClaimVolumeSource{ClaimName: "pd-claim"}}},
					{Name: "fuse-vol", VolumeSource: corev1.VolumeSource{CSI: &corev1.CSIVolumeSource{Driver: "gcsfuse.csi.storage.gke.io"}}},
				},
				Containers: []corev1.Container{{
					Name: "trainer",
					VolumeMounts: []corev1.VolumeMount{
						{Name: "node-fs", MountPath: "/host-root"},
						{Name: "pd-vol", MountPath: "/mnt/pd-data"},
						{Name: "fuse-vol", MountPath: "/mnt/gcs-fuse"},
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

		var logLines []string
		logger := funcr.New(func(prefix, args string) {
			logLines = append(logLines, prefix+" "+args)
		}, funcr.Options{})
		agent := &HibernautAgent{log: logger}
		if err := agent.syncWritableExternalMountsBeforeCommit(context.Background(), pod, "trainer", hostPID); err != nil {
			t.Fatalf("syncWritableExternalMountsBeforeCommit failed: %v", err)
		}

		wantSynced := []string{
			filepath.Join(pidDir, "root", "mnt/pd-data"),
			filepath.Join(pidDir, "root", "mnt/gcs-fuse"),
		}
		if !slices.Equal(synced, wantSynced) {
			t.Fatalf("synced mounts = %v, want %v (HostPath /host-root must be skipped)", synced, wantSynced)
		}

		joinedLogs := strings.Join(logLines, "\n")
		if !strings.Contains(joinedLogs, "FUSE mount syncfs flushes kernel page cache only") {
			t.Fatalf("expected FUSE durability advisory log, got logs:\n%s", joinedLogs)
		}
	})
}

func TestRC15RestorePodOnceElevatesReclaimsAndRestoresMemcgLimits(t *testing.T) {
	const (
		mib = int64(1024 * 1024)
		gib = int64(1024 * 1024 * 1024)
	)
	ctx := context.Background()

	for _, failRestore := range []bool{false, true} {
		mode := "success_reclaims_and_restores_limits"
		if failRestore {
			mode = "failure_reclaims_and_restores_limits"
		}
		t.Run(mode, func(t *testing.T) {
			cgBase := t.TempDir()
			podSliceRel := "kubepods.slice/kubepods-podddp8.slice"
			ctrRel := podSliceRel + "/cri-containerd-trainer.scope"
			podSliceDir := filepath.Join(cgBase, podSliceRel)
			ctrDir := filepath.Join(cgBase, ctrRel)
			if err := os.MkdirAll(ctrDir, 0o755); err != nil {
				t.Fatal(err)
			}

			origPodMax := 16 * gib
			origPodHigh := 15 * gib
			origCtrMax := 16 * gib
			origCtrHigh := 15 * gib
			initCur := 14 * gib

			writeCg := func(dir, name string, val int64) {
				if err := os.WriteFile(filepath.Join(dir, name), fmt.Appendf(nil, "%d\n", val), 0o644); err != nil {
					t.Fatal(err)
				}
			}
			writeCg(podSliceDir, "memory.max", origPodMax)
			writeCg(podSliceDir, "memory.high", origPodHigh)
			writeCg(podSliceDir, "memory.current", initCur)
			writeCg(ctrDir, "memory.max", origCtrMax)
			writeCg(ctrDir, "memory.high", origCtrHigh)
			writeCg(ctrDir, "memory.current", initCur)

			meminfo := filepath.Join(t.TempDir(), "meminfo")
			// 96 GiB MemAvailable so 80 GiB headroom above 16 GiB host safety reserve.
			if err := os.WriteFile(meminfo, []byte("MemTotal:      134217728 kB\nMemAvailable:  100663296 kB\n"), 0o644); err != nil {
				t.Fatal(err)
			}

			origCgRoot := hostCgroupRootPath
			origMeminfo := hostProcMeminfoPath
			origResolveCg := resolveCgroupRootFromHostPIDFn
			origQueryVRAM := queryPodVRAMUsedBytesFn
			origWriteMax := writeCgroupMemoryMaxFn
			origReclaim := writeCgroupMemoryReclaimFn
			origRestoreExec := restoreExecutorFn
			origWriteSentinel := writeControlSentinelFn
			origBackoff := restoreBackoffSleepFn
			t.Cleanup(func() {
				hostCgroupRootPath = origCgRoot
				hostProcMeminfoPath = origMeminfo
				resolveCgroupRootFromHostPIDFn = origResolveCg
				queryPodVRAMUsedBytesFn = origQueryVRAM
				writeCgroupMemoryMaxFn = origWriteMax
				writeCgroupMemoryReclaimFn = origReclaim
				restoreExecutorFn = origRestoreExec
				writeControlSentinelFn = origWriteSentinel
				restoreBackoffSleepFn = origBackoff
			})

			hostCgroupRootPath = cgBase
			hostProcMeminfoPath = meminfo
			resolveCgroupRootFromHostPIDFn = func(int) (string, error) { return "/" + ctrRel, nil }
			queryPodVRAMUsedBytesFn = func(context.Context, *corev1.Pod, int) (int64, bool) {
				return 32 * gib, true
			}
			restoreBackoffSleepFn = func(context.Context, time.Duration) error { return nil }
			writeControlSentinelFn = func(int, string, []byte) error { return nil }

			var mu sync.Mutex
			var ops []string
			writeCgroupMemoryMaxFn = func(path string, content []byte) error {
				mu.Lock()
				ops = append(ops, "max:"+path+"="+strings.TrimSpace(string(content)))
				mu.Unlock()
				return os.WriteFile(path, content, 0o644)
			}
			writeCgroupMemoryReclaimFn = func(path string, content []byte) error {
				s := strings.TrimSpace(string(content))
				mu.Lock()
				ops = append(ops, "reclaim:"+path+"="+s)
				mu.Unlock()
				if failRestore && strings.Contains(s, "swappiness=0") {
					// Exercise EINVAL fallback on older kernels in the failure leg.
					return syscall.EINVAL
				}
				return nil
			}

			gcsClient, _ := newFakeAgentGCS(t, "ddp-bkt", "hibernaut")
			snapID := workload.FormatShardedSnapshotID("ddp-pod", time.Unix(1790500100, 0))
			seedAgentCommittedSnapshot(t, gcsClient, "default", snapID, "trainer", 1024)

			job := &batchv1.Job{
				ObjectMeta: metav1.ObjectMeta{Name: "ddp-job", Namespace: "default", UID: "uid-ddp-job"},
			}
			pod := &corev1.Pod{
				ObjectMeta: metav1.ObjectMeta{
					Name:      "ddp-pod-0",
					Namespace: "default",
					UID:       k8stypes.UID("uid-ddp-" + mode),
					Labels:    map[string]string{workload.LabelEnabled: "true", "batch.kubernetes.io/job-name": "ddp-job"},
					Annotations: map[string]string{
						annEntrypointContainer: "true",
						annMigrationName:       "ddp-job",
					},
					OwnerReferences: []metav1.OwnerReference{{
						APIVersion: "batch/v1", Kind: "Job", Name: "ddp-job", UID: "uid-ddp-job", Controller: ptr.To(true), BlockOwnerDeletion: ptr.To(true),
					}},
				},
				Spec: corev1.PodSpec{
					NodeName: "node-ddp",
					Containers: []corev1.Container{{
						Name:  "trainer",
						Image: "pytorch:2.5",
						Resources: corev1.ResourceRequirements{
							Limits: corev1.ResourceList{
								corev1.ResourceMemory:                 resource.MustParse("16Gi"),
								corev1.ResourceName("nvidia.com/gpu"): resource.MustParse("8"),
							},
						},
					}},
				},
				Status: corev1.PodStatus{
					Phase: corev1.PodRunning,
					ContainerStatuses: []corev1.ContainerStatus{{
						Name:        "trainer",
						ContainerID: "containerd://ctr-ddp-8g",
						State:       corev1.ContainerState{Running: &corev1.ContainerStateRunning{}},
					}},
				},
			}
			sm := &unstructured.Unstructured{
				Object: map[string]interface{}{
					"apiVersion": "hibernaut.gke.io/v1alpha1",
					"kind":       "Hibernaut",
					"metadata":   map[string]interface{}{"name": "ddp-job", "namespace": "default", "uid": "uid-sm-ddp"},
					"spec":       map[string]interface{}{"workloadKind": "Job", "workloadName": "ddp-job", "logicalKey": "default/ddp-job"},
					"status": map[string]interface{}{
						"phase":          "Migrating",
						"lastSnapshotID": snapID,
						"snapshotBucket": "ddp-bkt",
						"containerName":  "trainer",
					},
				},
			}
			dynClient := dynamicfake.NewSimpleDynamicClientWithCustomListKinds(
				k8sruntime.NewScheme(),
				map[schema.GroupVersionResource]string{hibernautGVR: "HibernautList"},
				sm,
			)

			var sawElevatedDuringRestore bool
			restoreExecutorFn = func(context.Context, snapshotruntime.Runtime, logr.Logger, executor.RestoreRequest, executor.RestoreMounter) (executor.RestoreResult, error) {
				podMaxNow, ok1 := readCgroupUintFile(filepath.Join(podSliceDir, "memory.max"))
				ctrMaxNow, ok2 := readCgroupUintFile(filepath.Join(ctrDir, "memory.max"))
				if !ok1 || !ok2 || podMaxNow <= origPodMax || ctrMaxNow <= origCtrMax {
					return executor.RestoreResult{}, fmt.Errorf("expected elevated memory.max during restoreExecutorFn, got pod=%d ctr=%d (orig=%d)", podMaxNow, ctrMaxNow, origCtrMax)
				}
				sawElevatedDuringRestore = true
				// Simulate clean file page-cache pushing memory.current 512 MiB above origMax.
				writeCg(ctrDir, "memory.current", origCtrMax+512*mib)
				writeCg(podSliceDir, "memory.current", origPodMax+512*mib)
				if failRestore {
					return executor.RestoreResult{}, errors.New("simulated restore failure")
				}
				return executor.RestoreResult{RestoredPID: 7101, PlaceholderHostPID: 7100}, nil
			}

			agent := &HibernautAgent{
				cfg: &types.AgentConfig{
					NodeName: "node-ddp",
					Storage:  types.StorageSpec{BasePath: t.TempDir()},
					Restore:  types.RestoreSpec{SkipCompatCheck: true},
				},
				nodeName:    "node-ddp",
				rt:          &fakeTestRuntime{pid: 7100},
				mounter:     &fakeTestRestoreMounter{},
				clientset:   k8sfake.NewSimpleClientset(job, pod),
				dynClient:   dynClient,
				gcsClient:   gcsClient,
				localBucket: "ddp-bkt",
				log:         logr.Discard(),
			}

			agent.restorePodOnce(ctx, pod, snapID)

			if !sawElevatedDuringRestore {
				t.Fatal("restoreExecutorFn did not observe elevated pod/container memory.max")
			}
			if agent.memcgReservedBytes != 0 {
				t.Fatalf("memcgReservedBytes leaked: got %d, want 0", agent.memcgReservedBytes)
			}

			// Verify original Kubernetes limits are restored on both container and pod slice!
			for _, check := range []struct {
				path string
				want int64
			}{
				{filepath.Join(ctrDir, "memory.max"), origCtrMax},
				{filepath.Join(ctrDir, "memory.high"), origCtrHigh},
				{filepath.Join(podSliceDir, "memory.max"), origPodMax},
				{filepath.Join(podSliceDir, "memory.high"), origPodHigh},
			} {
				got, ok := readCgroupUintFile(check.path)
				if !ok || got != check.want {
					t.Fatalf("post-restore %s = %d (ok=%t), want %d", check.path, got, ok, check.want)
				}
			}

			// Verify memory.reclaim ran BEFORE memory.max restoration!
			mu.Lock()
			gotOps := slices.Clone(ops)
			mu.Unlock()
			wantExcess := fmt.Sprintf("%d", 512*mib)
			idxCtrReclaim := slices.IndexFunc(gotOps, func(s string) bool {
				return strings.HasPrefix(s, "reclaim:"+filepath.Join(ctrDir, "memory.reclaim")+"="+wantExcess)
			})
			idxCtrRestore := -1
			for i := len(gotOps) - 1; i >= 0; i-- {
				if gotOps[i] == fmt.Sprintf("max:%s=%d", filepath.Join(ctrDir, "memory.max"), origCtrMax) {
					idxCtrRestore = i
					break
				}
			}
			if idxCtrReclaim < 0 || idxCtrRestore < 0 || idxCtrReclaim >= idxCtrRestore {
				t.Fatalf("expected container memory.reclaim before memory.max restore, ops=%v", gotOps)
			}
			if failRestore {
				// Confirm EINVAL fallback issued plain "<excess>" after "<excess> swappiness=0".
				plainEntry := fmt.Sprintf("reclaim:%s=%d", filepath.Join(ctrDir, "memory.reclaim"), 512*mib)
				if !slices.Contains(gotOps, plainEntry) {
					t.Fatalf("expected EINVAL fallback %q in ops=%v", plainEntry, gotOps)
				}
			}
		})
	}
}

func TestRC15StartupRecoverStrandedFrozenPodCgroupsHostPrefixes(t *testing.T) {
	for _, prefix := range []string{
		"/host/sys/fs/cgroup",
		"/host/proc/1/root/sys/fs/cgroup",
		"/sys/fs/cgroup",
	} {
		t.Run("prefix="+strings.TrimPrefix(prefix, "/"), func(t *testing.T) {
			cgBase := t.TempDir()
			markerDir := t.TempDir()

			podSliceRel := "kubepods.slice/kubepods-burstable.slice/kubepods-burstable-podrc15.slice"
			trainerRel := podSliceRel + "/cri-containerd-trainer.scope"
			sidecarRel := podSliceRel + "/cri-containerd-sidecar.scope"
			preFrozenRel := podSliceRel + "/cri-containerd-prefrozen.scope"

			for _, rel := range []string{trainerRel, sidecarRel, preFrozenRel} {
				dir := filepath.Join(cgBase, rel)
				if err := os.MkdirAll(dir, 0o755); err != nil {
					t.Fatal(err)
				}
				if err := os.WriteFile(filepath.Join(dir, "cgroup.freeze"), []byte("1\n"), 0o644); err != nil {
					t.Fatal(err)
				}
			}

			marker := frozenPodSliceMarker{
				CgroupRoot:        prefix + "/" + trainerRel,
				PreFrozenSiblings: []string{prefix + "/" + preFrozenRel},
			}
			raw, err := json.Marshal(marker)
			if err != nil {
				t.Fatal(err)
			}
			markerPath := filepath.Join(markerDir, "prefixed.json")
			if err := os.WriteFile(markerPath, raw, 0o600); err != nil {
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

			if got := recoverStrandedFrozenPodCgroupsOnStartup(logr.Discard()); got != 1 {
				t.Fatalf("recoverStrandedFrozenPodCgroupsOnStartup(%s) = %d, want 1", prefix, got)
			}
			for _, tc := range []struct {
				rel  string
				want string
			}{
				{trainerRel, "0"},
				{sidecarRel, "0"},
				{preFrozenRel, "1"},
			} {
				b, rErr := os.ReadFile(filepath.Join(cgBase, tc.rel, "cgroup.freeze"))
				if rErr != nil {
					t.Fatal(rErr)
				}
				if strings.TrimSpace(string(b)) != tc.want {
					t.Fatalf("prefix %s: %s cgroup.freeze = %q, want %q", prefix, tc.rel, strings.TrimSpace(string(b)), tc.want)
				}
			}
		})
	}
}

func TestRC15AgentDriverSkewDeduplicationAndNodeDriverReporting(t *testing.T) {
	ctx := context.Background()

	t.Run("mixed GKE pool with channel label default does not falsely report cluster-wide skew", func(t *testing.T) {
		drvFile := filepath.Join(t.TempDir(), "nvidia-version")
		if err := os.WriteFile(drvFile, []byte("NVRM version: NVIDIA UNIX Open Kernel Module for x86_64  570.86.15  Release Build\n"), 0o644); err != nil {
			t.Fatal(err)
		}
		origDrvPath := hostNVIDIADriverVersionPath
		t.Cleanup(func() { hostNVIDIADriverVersionPath = origDrvPath })
		hostNVIDIADriverVersionPath = drvFile

		readyGPU := func(name string, anns map[string]string) *corev1.Node {
			return &corev1.Node{
				ObjectMeta: metav1.ObjectMeta{
					Name: name,
					Labels: map[string]string{
						"cloud.google.com/gke-accelerator":        "nvidia-l4",
						"cloud.google.com/gke-gpu-driver-version": "default",
					},
					Annotations: anns,
				},
				Status: corev1.NodeStatus{
					NodeInfo: corev1.NodeSystemInfo{KernelVersion: "6.8.0-1020-gke"},
					Conditions: []corev1.NodeCondition{{
						Type:   corev1.NodeReady,
						Status: corev1.ConditionTrue,
					}},
					Allocatable: corev1.ResourceList{
						corev1.ResourceName("nvidia.com/gpu"): resource.MustParse("1"),
					},
				},
			}
		}

		nodeSkew := readyGPU("node-skew", nil)
		nodeCompat := readyGPU("node-compat", nil)
		pod := &corev1.Pod{
			ObjectMeta: metav1.ObjectMeta{Name: "trainer-0", Namespace: "default", UID: "uid-tr-0"},
			Spec: corev1.PodSpec{
				NodeSelector: map[string]string{"cloud.google.com/gke-accelerator": "nvidia-l4"},
			},
		}

		agent := &HibernautAgent{
			cfg:       &types.AgentConfig{NodeName: "node-skew", HostKernelVersion: "6.8.0-1020-gke"},
			nodeName:  "node-skew",
			clientset: k8sfake.NewSimpleClientset(nodeSkew, nodeCompat),
			log:       logr.Discard(),
		}

		// Before node-compat reports an incompatible numeric driver, its "default" channel label
		// MUST be ignored so the pod reschedules instead of falsely triggering ColdRestart!
		if agent.isClusterWideKernelOrDriverSkew(ctx, pod, "6.8.0-1020-gke", "580.82.07", "", "") {
			t.Fatal("expected isClusterWideKernelOrDriverSkew == false when peer node only carries GKE channel label 'default'")
		}

		// Once node-compat also has an observed numeric driver mismatch (570.86.15 != 580.82.07),
		// cluster-wide skew fast-fail MUST return true!
		nodeCompatSkew := readyGPU("node-compat", map[string]string{
			workload.AnnotationObservedGPUDriverVersion: "570.86.15",
		})
		agentAllSkew := &HibernautAgent{
			cfg:       &types.AgentConfig{NodeName: "node-skew", HostKernelVersion: "6.8.0-1020-gke"},
			nodeName:  "node-skew",
			clientset: k8sfake.NewSimpleClientset(nodeSkew, nodeCompatSkew),
			log:       logr.Discard(),
		}
		if !agentAllSkew.isClusterWideKernelOrDriverSkew(ctx, pod, "6.8.0-1020-gke", "580.82.07", "", "") {
			t.Fatal("expected isClusterWideKernelOrDriverSkew == true when all Ready GPU nodes have observed numeric driver 570.86.15 != 580.82.07")
		}
	})

	t.Run("maybeReportNodeGPUDriver posts ActionReportNodeGPUDriver once and caches acknowledgment", func(t *testing.T) {
		drvFile := filepath.Join(t.TempDir(), "nvidia-version")
		if err := os.WriteFile(drvFile, []byte("NVRM version: NVIDIA UNIX Open Kernel Module for x86_64  580.82.07  Release Build\n"), 0o644); err != nil {
			t.Fatal(err)
		}
		tokFile := filepath.Join(t.TempDir(), "token")
		if err := os.WriteFile(tokFile, []byte("projected-ksa-jwt"), 0o600); err != nil {
			t.Fatal(err)
		}
		origDrvPath := hostNVIDIADriverVersionPath
		t.Cleanup(func() { hostNVIDIADriverVersionPath = origDrvPath })
		hostNVIDIADriverVersionPath = drvFile

		var mu sync.Mutex
		var gotReqs []internalauth.AgentActionRequest
		srv := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			if r.URL.Path != internalauth.AgentActionPath {
				http.NotFound(w, r)
				return
			}
			var req internalauth.AgentActionRequest
			if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
				http.Error(w, err.Error(), http.StatusBadRequest)
				return
			}
			mu.Lock()
			gotReqs = append(gotReqs, req)
			mu.Unlock()
			w.Header().Set("Content-Type", "application/json")
			_ = json.NewEncoder(w).Encode(internalauth.AgentActionResponse{OK: true})
		}))
		defer srv.Close()

		agent := &HibernautAgent{
			cfg:                        &types.AgentConfig{NodeName: "gpu-node-0", HostKernelVersion: "6.8.0-1020-gke"},
			nodeName:                   "gpu-node-0",
			controllerServiceURL:       srv.URL,
			saTokenPath:                tokFile,
			customControllerHTTPClient: srv.Client(),
			log:                        logr.Discard(),
		}

		agent.maybeReportNodeGPUDriver(ctx)
		agent.maybeReportNodeGPUDriver(ctx)

		mu.Lock()
		defer mu.Unlock()
		if len(gotReqs) != 1 {
			t.Fatalf("expected exactly 1 ActionReportNodeGPUDriver RPC, got %d: %+v", len(gotReqs), gotReqs)
		}
		if gotReqs[0].Action != internalauth.ActionReportNodeGPUDriver ||
			gotReqs[0].NodeName != "gpu-node-0" ||
			gotReqs[0].CallerNodeDriver != "580.82.07" {
			t.Fatalf("unexpected ActionReportNodeGPUDriver payload: %+v", gotReqs[0])
		}
	})
}

func TestRC15ClassifyCaptureIntentIgnoresSpoofedHibernautCRAnnotationsAndLabels(t *testing.T) {
	ctx := context.Background()
	now := metav1.Now()

	job := &batchv1.Job{
		ObjectMeta: metav1.ObjectMeta{
			Name:              "plain-job",
			Namespace:         "default",
			UID:               "uid-plain-job",
			DeletionTimestamp: &now,
			Finalizers:        []string{"batch.kubernetes.io/job-tracking"},
			// Spoofed prebuilt-workload-name in Annotations (not Labels) must also be ignored!
			Annotations: map[string]string{
				workload.LabelKueuePrebuiltWorkload: "spoofed-wl",
			},
		},
	}
	pod := &corev1.Pod{
		ObjectMeta: metav1.ObjectMeta{
			Name:              "plain-job-0",
			Namespace:         "default",
			UID:               "uid-plain-pod-0",
			DeletionTimestamp: &now,
			Finalizers:        []string{"test/hold"},
			Labels:            map[string]string{workload.LabelEnabled: "true", "batch.kubernetes.io/job-name": "plain-job"},
			Annotations:       map[string]string{"hibernaut.gke.io/injected": "true"},
			OwnerReferences: []metav1.OwnerReference{{
				APIVersion: "batch/v1", Kind: "Job", Name: "plain-job", UID: "uid-plain-job", Controller: ptr.To(true), BlockOwnerDeletion: ptr.To(true),
			}},
		},
		Spec:   corev1.PodSpec{NodeName: "node-a", Containers: []corev1.Container{{Name: "trainer", Image: "pytorch:2.5"}}},
		Status: corev1.PodStatus{Phase: corev1.PodRunning},
	}
	// Spoofed user-writable annotations & labels on Hibernaut CR while status.crossCluster=false and status.kueueEvicted=false:
	spoofedSM := &unstructured.Unstructured{
		Object: map[string]interface{}{
			"apiVersion": "hibernaut.gke.io/v1alpha1",
			"kind":       "Hibernaut",
			"metadata": map[string]interface{}{
				"name":      "plain-job",
				"namespace": "default",
				"uid":       "uid-sm-plain",
				"annotations": map[string]interface{}{
					workload.AnnotationCrossCluster:     "true",
					workload.AnnotationKueuePreempted:   "true",
					workload.LabelKueuePrebuiltWorkload: "spoofed-wl",
				},
				"labels": map[string]interface{}{
					workload.LabelCrossCluster:          "true",
					workload.LabelKueuePrebuiltWorkload: "spoofed-wl",
				},
			},
			"spec": map[string]interface{}{
				"workloadKind": "Job",
				"workloadName": "plain-job",
				"logicalKey":   "default/plain-job",
			},
			"status": map[string]interface{}{
				"phase":        "Running",
				"crossCluster": false,
				"kueueEvicted": false,
			},
		},
	}
	dynClient := dynamicfake.NewSimpleDynamicClientWithCustomListKinds(
		k8sruntime.NewScheme(),
		map[schema.GroupVersionResource]string{hibernautGVR: "HibernautList"},
		spoofedSM,
	)
	agent := &HibernautAgent{
		cfg:       &types.AgentConfig{NodeName: "node-a"},
		nodeName:  "node-a",
		clientset: k8sfake.NewSimpleClientset(job, pod),
		dynClient: dynClient,
		log:       logr.Discard(),
	}

	intent := agent.classifyCaptureIntent(ctx, pod, "prestop")
	if intent.shouldCapture {
		t.Fatalf("expected classifyCaptureIntent to skip capture on deleting non-crossCluster Job despite spoofed Hibernaut CR annotations/labels, got %+v", intent)
	}

	// Control: when controller-owned status.crossCluster == true, MultiKueue mirror deletion DOES capture!
	_ = unstructured.SetNestedField(spoofedSM.Object, true, "status", "crossCluster")
	if _, err := dynClient.Resource(hibernautGVR).Namespace("default").Update(ctx, spoofedSM, metav1.UpdateOptions{}); err != nil {
		t.Fatalf("Update spoofedSM failed: %v", err)
	}
	intentValid := agent.classifyCaptureIntent(ctx, pod, "prestop")
	if !intentValid.shouldCapture || intentValid.reasonLabel != "MultiKueueEviction" {
		t.Fatalf("expected controller-owned status.crossCluster=true to trigger MultiKueueEviction capture, got %+v", intentValid)
	}
}
