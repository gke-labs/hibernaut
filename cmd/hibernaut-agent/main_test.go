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
	"crypto/rand"
	"crypto/rsa"
	"crypto/tls"
	"crypto/x509"
	"crypto/x509/pkix"
	"encoding/base64"
	"encoding/binary"
	"encoding/json"
	"encoding/pem"
	"errors"
	"fmt"
	"hash/crc32"
	"io"
	"math/big"
	"net"
	"net/http"
	"net/http/httptest"
	"net/url"
	"os"
	"os/exec"
	"os/signal"
	"path/filepath"
	goruntime "runtime"
	rdebug "runtime/debug"
	"sort"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"syscall"
	"testing"
	"time"
	"unsafe"

	"github.com/go-logr/logr"
	"golang.org/x/sys/unix"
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
	k8sfake "k8s.io/client-go/kubernetes/fake"
	"k8s.io/client-go/rest"
	k8stesting "k8s.io/client-go/testing"
	"k8s.io/utils/ptr"

	"github.com/ai-dynamo/snapshot/agent/pkg/executor"
	"github.com/ai-dynamo/snapshot/agent/pkg/nsmount"
	snapshotruntime "github.com/ai-dynamo/snapshot/agent/pkg/runtime"
	"github.com/ai-dynamo/snapshot/agent/pkg/types"
	"github.com/ai-dynamo/snapshot/api/compat"
	"github.com/ai-dynamo/snapshot/api/podcontract"
	"github.com/gke-labs/hibernaut/pkg/events"
	"github.com/gke-labs/hibernaut/pkg/gcsstore"
	"github.com/gke-labs/hibernaut/pkg/internalauth"
	"github.com/gke-labs/hibernaut/pkg/metrics"
	"github.com/gke-labs/hibernaut/pkg/workload"
	specs "github.com/opencontainers/runtime-spec/specs-go"
)

func installTestSeccompFailSyncfsEIO() error {
	var auditArch, sysSyncfs uint32
	switch goruntime.GOARCH {
	case "amd64":
		auditArch = 0xc000003e
		sysSyncfs = uint32(unix.SYS_SYNCFS)
	case "arm64":
		auditArch = 0xc00000b7
		sysSyncfs = uint32(unix.SYS_SYNCFS)
	default:
		return fmt.Errorf("unsupported arch for seccomp test: %s", goruntime.GOARCH)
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

func TestHasRestoredContainerExitedInPlace(t *testing.T) {
	baseRestoredPod := func() *corev1.Pod {
		return &corev1.Pod{
			ObjectMeta: metav1.ObjectMeta{
				Name:      "spot-fleet-a2-4gpu-a-z55sg",
				Namespace: "default",
				Annotations: map[string]string{
					annRestoreFrom: "snap-spot-fleet-a2-4gpu-a-dv2pp-1793011779",
					annRestoreDone: "true",
				},
			},
			Status: corev1.PodStatus{
				Phase: corev1.PodRunning,
			},
		}
	}

	t.Run("healthy running restored pod", func(t *testing.T) {
		pod := baseRestoredPod()
		pod.Status.ContainerStatuses = []corev1.ContainerStatus{
			{
				Name:         "trainer",
				RestartCount: 0,
				State: corev1.ContainerState{
					Running: &corev1.ContainerStateRunning{},
				},
			},
		}
		exited, code, reason := hasRestoredContainerExitedInPlace(pod)
		if exited {
			t.Fatalf("expected exited=false, got true (code=%d, reason=%s)", code, reason)
		}
	})

	t.Run("restored pod completed with exitCode 0", func(t *testing.T) {
		pod := baseRestoredPod()
		pod.Status.ContainerStatuses = []corev1.ContainerStatus{
			{
				Name:         "trainer",
				RestartCount: 0,
				State: corev1.ContainerState{
					Terminated: &corev1.ContainerStateTerminated{
						ExitCode: 0,
						Reason:   "Completed",
					},
				},
			},
		}
		exited, _, _ := hasRestoredContainerExitedInPlace(pod)
		if exited {
			t.Fatalf("expected exited=false for clean exitCode 0")
		}
	})

	t.Run("restored pod in CrashLoopBackOff with exitCode 112 after in-place restart", func(t *testing.T) {
		pod := baseRestoredPod()
		pod.Status.ContainerStatuses = []corev1.ContainerStatus{
			{
				Name:         "trainer",
				RestartCount: 3,
				State: corev1.ContainerState{
					Waiting: &corev1.ContainerStateWaiting{
						Reason: "CrashLoopBackOff",
					},
				},
				LastTerminationState: corev1.ContainerState{
					Terminated: &corev1.ContainerStateTerminated{
						ExitCode: 112,
						Reason:   "Error",
					},
				},
			},
		}
		exited, code, reason := hasRestoredContainerExitedInPlace(pod)
		if !exited || code != 112 || reason != "Error" {
			t.Fatalf("expected exited=true, code=112, reason=Error; got exited=%v, code=%d, reason=%s", exited, code, reason)
		}
	})

	t.Run("non-restored initial pod with container restart is ignored", func(t *testing.T) {
		pod := &corev1.Pod{
			ObjectMeta: metav1.ObjectMeta{
				Name:      "spot-fleet-a3-mega-8gpu-gvtcz",
				Namespace: "default",
			},
			Status: corev1.PodStatus{
				Phase: corev1.PodRunning,
				ContainerStatuses: []corev1.ContainerStatus{
					{
						Name:         "trainer",
						RestartCount: 1,
						State: corev1.ContainerState{
							Running: &corev1.ContainerStateRunning{},
						},
					},
				},
			},
		}
		exited, _, _ := hasRestoredContainerExitedInPlace(pod)
		if exited {
			t.Fatalf("expected exited=false for non-restored initial pod")
		}
	})
}

func TestIsCuInterposeEnabledAutoGPU(t *testing.T) {
	gpuPod := &corev1.Pod{
		Spec: corev1.PodSpec{
			Containers: []corev1.Container{
				{
					Name: "trainer",
					Resources: corev1.ResourceRequirements{
						Limits: corev1.ResourceList{
							corev1.ResourceName("nvidia.com/gpu"): resource.MustParse("2"),
						},
					},
				},
			},
		},
	}
	if !isCuInterposeEnabled(gpuPod) {
		t.Fatalf("expected CuInterpose to be automatically enabled for GPU pod")
	}

	cpuPod := &corev1.Pod{
		Spec: corev1.PodSpec{
			Containers: []corev1.Container{{Name: "cpu-worker"}},
		},
	}
	if isCuInterposeEnabled(cpuPod) {
		t.Fatalf("expected CuInterpose to be disabled for CPU-only pod")
	}
}

func TestMultiKueueJobSetCaptureIntentAndSlurmRefusal(t *testing.T) {
	ctx := context.Background()
	now := metav1.NewTime(time.Now())

	makeMultiKueuePod := func(deleting bool) *corev1.Pod {
		p := &corev1.Pod{
			ObjectMeta: metav1.ObjectMeta{
				Name:      "mk-job-7-workers-0-0-abcde",
				Namespace: "default",
				Labels: map[string]string{
					workload.LabelEnabled:                      "true",
					workload.LabelKueuePrebuiltWorkload:        "jobset-mk-job-7-xyz",
					"jobset.sigs.k8s.io/jobset-name":           "mk-job-7",
					"jobset.sigs.k8s.io/replicatedjob-name":    "workers",
					"jobset.sigs.k8s.io/job-index":             "0",
					"batch.kubernetes.io/job-completion-index": "0",
				},
				OwnerReferences: []metav1.OwnerReference{{
					APIVersion: "batch/v1",
					Kind:       "Job",
					Name:       "mk-job-7-workers-0",
					UID:        "uid-mk-child-job",
					Controller: ptr.To(true), BlockOwnerDeletion: ptr.To(true),
				}},
			},
			Spec: corev1.PodSpec{
				Containers: []corev1.Container{{Name: "trainer"}},
			},
		}
		if deleting {
			p.DeletionTimestamp = &now
		}
		return p
	}

	listKinds := map[schema.GroupVersionResource]string{
		hibernautGVR: "HibernautList",
		jobSetGVR:    "JobSetList",
	}

	t.Run("active MultiKueue JobSet pod eviction is classified as Migrating with disownPod=true", func(t *testing.T) {
		pod := makeMultiKueuePod(true)
		js := &unstructured.Unstructured{
			Object: map[string]interface{}{
				"apiVersion": "jobset.x-k8s.io/v1alpha2",
				"kind":       "JobSet",
				"metadata": map[string]interface{}{
					"name":      "mk-job-7",
					"namespace": "default",
					"labels": map[string]interface{}{
						workload.LabelKueuePrebuiltWorkload: "jobset-mk-job-7-xyz",
					},
				},
				"spec": map[string]interface{}{"suspend": false},
			},
		}
		agent := &HibernautAgent{
			cfg:       &types.AgentConfig{NodeName: "worker-node-1"},
			clientset: k8sfake.NewSimpleClientset(pod),
			dynClient: dynamicfake.NewSimpleDynamicClientWithCustomListKinds(runtime.NewScheme(), listKinds, js),
			log:       logr.Discard(),
		}
		intent := agent.classifyCaptureIntent(ctx, pod, "PodEviction")
		if !intent.shouldCapture || intent.isKueueSuspend || !intent.disownPod || intent.postPhase != "Migrating" {
			t.Fatalf("unexpected captureIntent for active MultiKueue pod eviction: %+v", intent)
		}
	})

	t.Run("deleting MultiKueue JobSet captures and suspends on MultiKueue eviction", func(t *testing.T) {
		pod := makeMultiKueuePod(true)
		agent := &HibernautAgent{
			cfg:       &types.AgentConfig{NodeName: "worker-node-1"},
			clientset: k8sfake.NewSimpleClientset(pod),
			dynClient: dynamicfake.NewSimpleDynamicClientWithCustomListKinds(runtime.NewScheme(), listKinds),
			log:       logr.Discard(),
		}
		intent := agent.classifyCaptureIntent(ctx, pod, "PreStop")
		if !intent.shouldCapture || !intent.isKueueSuspend || intent.postPhase != "Suspended" || intent.reasonLabel != "MultiKueueEviction" {
			t.Fatalf("expected MultiKueueEviction Suspended captureIntent, got %+v", intent)
		}
	})

	t.Run("Slurm and K8s Bridge pods are refused in classifyCaptureIntent defense-in-depth", func(t *testing.T) {
		slurmPod := makeMultiKueuePod(true)
		slurmPod.Labels["k8s-bridge.x-k8s.io/slurm-job-id"] = "7"
		agent := &HibernautAgent{
			cfg:       &types.AgentConfig{NodeName: "worker-node-1"},
			clientset: k8sfake.NewSimpleClientset(slurmPod),
			dynClient: dynamicfake.NewSimpleDynamicClientWithCustomListKinds(runtime.NewScheme(), listKinds),
			log:       logr.Discard(),
		}
		intent := agent.classifyCaptureIntent(ctx, slurmPod, "PreStop")
		if intent.shouldCapture {
			t.Fatalf("expected shouldCapture=false for unsupported Slurm pod, got %+v", intent)
		}
	})
}

func TestPatchKubeletGracefulShutdownConfig(t *testing.T) {
	t.Run("rewrites GKE system-config 120s/30s (90s non-critical) to 120s/5s (115s non-critical)", func(t *testing.T) {
		in := "apiVersion: kubelet.config.k8s.io/v1beta1\nkind: KubeletConfiguration\nshutdownGracePeriod: 120s\nshutdownGracePeriodCriticalPods: 30s\n"
		out, changed := patchKubeletGracefulShutdownConfig(in)
		if !changed {
			t.Fatalf("expected changed=true")
		}
		want := "apiVersion: kubelet.config.k8s.io/v1beta1\nkind: KubeletConfiguration\nshutdownGracePeriod: 120s\nshutdownGracePeriodCriticalPods: 5s\n"
		if out != want {
			t.Fatalf("unexpected patched kubelet-config:\ngot:\n%s\nwant:\n%s", out, want)
		}
		_, changedAgain := patchKubeletGracefulShutdownConfig(out)
		if changedAgain {
			t.Fatalf("expected idempotent second pass (changed=false)")
		}
	})

	t.Run("appends keys when absent in kubelet-config", func(t *testing.T) {
		in := "apiVersion: kubelet.config.k8s.io/v1beta1\nkind: KubeletConfiguration\n"
		out, changed := patchKubeletGracefulShutdownConfig(in)
		if !changed {
			t.Fatalf("expected changed=true")
		}
		want := "apiVersion: kubelet.config.k8s.io/v1beta1\nkind: KubeletConfiguration\nshutdownGracePeriod: 120s\nshutdownGracePeriodCriticalPods: 5s\n"
		if out != want {
			t.Fatalf("unexpected patched kubelet-config:\ngot:\n%s\nwant:\n%s", out, want)
		}
	})
}

func TestResolvePendingRestoreLifecycle(t *testing.T) {
	ctx := context.Background()
	listKinds := map[schema.GroupVersionResource]string{
		hibernautGVR: "HibernautList",
	}
	pod := &corev1.Pod{
		ObjectMeta: metav1.ObjectMeta{
			Name:              "bench-a3-mega-8g-trainer-0-0-new",
			Namespace:         "default",
			UID:               "uid-new-pod",
			CreationTimestamp: metav1.NewTime(time.Now()),
			Annotations: map[string]string{
				annMigrationName: "bench-a3-mega-8g-trainer-0",
				annRestoreFrom:   "pending:snap-old-100",
			},
		},
	}
	sm := &unstructured.Unstructured{
		Object: map[string]interface{}{
			"apiVersion": "hibernaut.gke.io/v1alpha1",
			"kind":       "Hibernaut",
			"metadata": map[string]interface{}{
				"name":      "bench-a3-mega-8g-trainer-0",
				"namespace": "default",
			},
			"status": map[string]interface{}{
				"phase":                "Snapshotting",
				"inProgressSnapshotID": "snap-old-100",
			},
		},
	}
	dynClient := dynamicfake.NewSimpleDynamicClientWithCustomListKinds(runtime.NewScheme(), listKinds)
	if _, err := dynClient.Resource(hibernautGVR).Namespace("default").Create(ctx, sm, metav1.CreateOptions{}); err != nil {
		t.Fatal(err)
	}
	agent := &HibernautAgent{
		cfg:       &types.AgentConfig{NodeName: "node-new"},
		dynClient: dynClient,
		log:       logr.Discard(),
	}

	// 1. While phase == Snapshotting, replacement pod waits cleanly.
	resolved, ready, cold := agent.resolvePendingRestore(ctx, pod, "pending:snap-old-100")
	if ready || cold || resolved != "" {
		t.Fatalf("expected waiting state (ready=false), got resolved=%q ready=%v cold=%v", resolved, ready, cold)
	}

	// 2. Once snapshot commits to lastSnapshotID, replacement pod resolves immediately to snap-old-100.
	_ = unstructured.SetNestedMap(sm.Object, map[string]interface{}{
		"phase":                "Migrating",
		"lastSnapshotID":       "snap-old-100",
		"inProgressSnapshotID": "",
	}, "status")
	if _, err := dynClient.Resource(hibernautGVR).Namespace("default").UpdateStatus(ctx, sm, metav1.UpdateOptions{}); err != nil {
		t.Fatal(err)
	}
	resolved, ready, cold = agent.resolvePendingRestore(ctx, pod, "pending:snap-old-100")
	if !ready || cold || resolved != "snap-old-100" {
		t.Fatalf("expected resolved=snap-old-100 ready=true cold=false, got resolved=%q ready=%v cold=%v", resolved, ready, cold)
	}

	// 3. If snapshot failed with no prior committed snapshot, replacement pod triggers ColdRestart fallback.
	_ = unstructured.SetNestedMap(sm.Object, map[string]interface{}{
		"phase":                "Migrating (ColdRestart)",
		"lastSnapshotID":       "",
		"inProgressSnapshotID": "",
	}, "status")
	if _, err := dynClient.Resource(hibernautGVR).Namespace("default").UpdateStatus(ctx, sm, metav1.UpdateOptions{}); err != nil {
		t.Fatal(err)
	}
	resolved, ready, cold = agent.resolvePendingRestore(ctx, pod, "pending:snap-old-100")
	if !ready || !cold || resolved != "" {
		t.Fatalf("expected cold fallback (ready=true, cold=true), got resolved=%q ready=%v cold=%v", resolved, ready, cold)
	}
}

func TestParseNVIDIADriverMajorVersion(t *testing.T) {
	tests := []struct {
		name      string
		raw       string
		wantVer   string
		wantMajor int
		wantOK    bool
	}{
		{
			name:      "Ubuntu R550 proprietary format",
			raw:       "NVRM version: NVIDIA UNIX x86_64 Kernel Module  550.163.01  Tue Apr  8 12:00:00 UTC 2025\nGCC version:  gcc version 12.3.0\n",
			wantVer:   "550.163.01",
			wantMajor: 550,
			wantOK:    true,
		},
		{
			name:      "COS R580 open kernel module format",
			raw:       "NVRM version: NVIDIA UNIX Open Kernel Module for x86_64  580.126.20  Release Build\n",
			wantVer:   "580.126.20",
			wantMajor: 580,
			wantOK:    true,
		},
		{
			name:   "unrecognized input",
			raw:    "no nvidia driver present",
			wantOK: false,
		},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			gotVer, gotMaj, gotOK := parseNVIDIADriverMajorVersion(tc.raw)
			if gotOK != tc.wantOK || gotVer != tc.wantVer || gotMaj != tc.wantMajor {
				t.Fatalf("parseNVIDIADriverMajorVersion(%q) = (%q, %d, %v), want (%q, %d, %v)",
					tc.raw, gotVer, gotMaj, gotOK, tc.wantVer, tc.wantMajor, tc.wantOK)
			}
		})
	}
}

func TestPerfFeatureFlagsBucketSelectionAndEarlyManifestCompat(t *testing.T) {
	ctx := context.Background()
	shared := gcsstore.NewClient("example-hibernaut-snapshots-us", "hibernaut")
	agent := &HibernautAgent{
		cfg:         &types.AgentConfig{NodeName: "worker-usc1"},
		gcsClient:   shared,
		localBucket: "example-hibernaut-snapshots-usc1",
		log:         logr.Discard(),
	}

	defaultPod := &corev1.Pod{
		ObjectMeta: metav1.ObjectMeta{
			Name:      "bench-a3-mega-8g-trainer-0-0",
			Namespace: "default",
		},
	}
	if got := agent.selectUploadBucket(defaultPod); got != "example-hibernaut-snapshots-usc1" {
		t.Fatalf("expected regional localBucket by default, got %q", got)
	}
	if !agent.isPrestageEnabled(defaultPod) || !agent.isLiveTailEnabled(defaultPod) || !agent.isAutoDedupEnabled(defaultPod) {
		t.Fatalf("expected prestage, live-tail, and auto-dedup enabled by default")
	}

	customPolicyPod := &corev1.Pod{
		ObjectMeta: metav1.ObjectMeta{
			Name:      "bench-a3-mega-8g-custom-policy",
			Namespace: "default",
			Annotations: map[string]string{
				annUseLocalBucket:     "false",
				annLiveChunkTailing:   "false",
				annPrestageOnSchedule: "false",
				annCriuAutoDedup:      "false",
				annSnapshotBucket:     "example-hibernaut-snapshots-euw4",
			},
		},
	}
	if got := agent.selectUploadBucket(customPolicyPod); got != "example-hibernaut-snapshots-us" {
		t.Fatalf("expected shared multi-region bucket when use-local-bucket=false, got %q", got)
	}
	if agent.isPrestageEnabled(customPolicyPod) || agent.isLiveTailEnabled(customPolicyPod) || agent.isAutoDedupEnabled(customPolicyPod) {
		t.Fatalf("expected per-pod policy flags to disable prestage, livetail, and auto-dedup")
	}
	t.Setenv("GCS_ALLOWED_BUCKETS", "example-hibernaut-snapshots-euw4")
	c := agent.clientForPodAndBucket(customPolicyPod, agent.resolveCommittedSnapshotBucket(ctx, customPolicyPod, "snap-1"))
	if c.Bucket != "example-hibernaut-snapshots-euw4" || c.LiveTailEnabled {
		t.Fatalf("unexpected per-pod client overrides: bucket=%s tail=%v", c.Bucket, c.LiveTailEnabled)
	}
	untrustedBucketPod := customPolicyPod.DeepCopy()
	untrustedBucketPod.Annotations[annSnapshotBucket] = "attacker-untrusted-bucket"
	cUntrusted := agent.clientForPodAndBucket(untrustedBucketPod, agent.resolveCommittedSnapshotBucket(ctx, untrustedBucketPod, "snap-1"))
	if cUntrusted.Bucket != "example-hibernaut-snapshots-us" {
		t.Fatalf("expected unallowlisted bucket to fall back to default bucket, got %q", cUntrusted.Bucket)
	}

	// Step 2c: Early manifest compatibility check rejects mismatched snapshot identity / arch before bulk download.
	manifestRaw := []byte("artifact:\n  contentUID: snap-expected\n  containerName: trainer\nhost:\n  cpuArch: arm64\n")
	parsedManifest, err := types.ParseManifest(manifestRaw)
	if err != nil {
		t.Fatalf("ParseManifest failed: %v", err)
	}
	if err := executor.PreflightManifestCompatibility(ctx, nil, logr.Discard(), executor.RestoreRequest{
		ContentUID:            "snap-wrong-uid",
		ArtifactContainerName: "trainer",
	}, parsedManifest); err == nil {
		t.Fatalf("expected PreflightManifestCompatibility to reject mismatched ContentUID before bulk download")
	}
}

func seedBackdatedArtifactDir(t *testing.T, basePath, snapID string, modTime time.Time) string {
	t.Helper()
	dir := filepath.Join(basePath, "artifacts", snapID, "containers", "trainer")
	if err := os.MkdirAll(dir, 0o755); err != nil {
		t.Fatal(err)
	}
	manifestPath := filepath.Join(dir, "manifest.yaml")
	if err := os.WriteFile(manifestPath, []byte("version: v1\n"), 0o644); err != nil {
		t.Fatal(err)
	}
	for _, p := range []string{
		manifestPath,
		dir,
		filepath.Join(basePath, "artifacts", snapID, "containers"),
		filepath.Join(basePath, "artifacts", snapID),
	} {
		if err := os.Chtimes(p, modTime, modTime); err != nil {
			t.Fatal(err)
		}
	}
	return filepath.Join(basePath, "artifacts", snapID)
}

func TestGCOrphanLocalArtifactsAndStagingHeadroom(t *testing.T) {
	ctx := context.Background()
	basePath := t.TempDir()
	oldTime := time.Now().Add(-5 * time.Minute)
	recentTime := time.Now()

	pendingSnapDir := seedBackdatedArtifactDir(t, basePath, "snap-active-pending", oldTime)
	inProgSnapDir := seedBackdatedArtifactDir(t, basePath, "snap-inprog-live", oldTime)
	captureSnapDir := seedBackdatedArtifactDir(t, basePath, "snap-active-capture", oldTime)
	orphanOldDir := seedBackdatedArtifactDir(t, basePath, "snap-orphan-cancelled", oldTime)
	orphanRecentDir := seedBackdatedArtifactDir(t, basePath, "snap-orphan-fresh", recentTime)

	pendingPod := &corev1.Pod{
		ObjectMeta: metav1.ObjectMeta{
			Name:      "trainer-pending-0",
			Namespace: "default",
			UID:       "uid-pending-0",
			Labels: map[string]string{
				labelEnabled: "true",
			},
			Annotations: map[string]string{
				annRestoreFrom:   "pending:snap-active-pending",
				annMigrationName: "hibernaut-trainer",
			},
		},
		Spec: corev1.PodSpec{
			NodeName:   "worker-usc1",
			Containers: []corev1.Container{{Name: "trainer"}},
		},
		Status: corev1.PodStatus{
			Phase: corev1.PodPending,
		},
	}

	sm := &unstructured.Unstructured{
		Object: map[string]interface{}{
			"apiVersion": "hibernaut.gke.io/v1alpha1",
			"kind":       "Hibernaut",
			"metadata": map[string]interface{}{
				"name":      "hibernaut-trainer",
				"namespace": "default",
			},
			"status": map[string]interface{}{
				"phase":                "Snapshotting",
				"inProgressSnapshotID": "snap-inprog-live",
				"lastSnapshotID":       "snap-active-pending",
			},
		},
	}

	scheme := runtime.NewScheme()
	dynClient := dynamicfake.NewSimpleDynamicClientWithCustomListKinds(scheme, map[schema.GroupVersionResource]string{
		hibernautGVR: "HibernautList",
	}, sm)
	k8sClient := k8sfake.NewSimpleClientset(pendingPod)

	gcsClient := gcsstore.NewClient("example-hibernaut-snapshots-usc1", "hibernaut")
	agent := &HibernautAgent{
		cfg: &types.AgentConfig{
			NodeName: "worker-usc1",
			Storage:  types.StorageSpec{BasePath: basePath},
		},
		clientset: k8sClient,
		dynClient: dynClient,
		gcsClient: gcsClient,
		log:       logr.Discard(),
		prestagedStats: map[string]prestagedDownloadInfo{
			"snap-orphan-cancelled/trainer": {usedBucket: "bkt"},
			"snap-active-pending/trainer":   {usedBucket: "bkt"},
		},
	}
	agent.trackActiveCaptureSnapshot("snap-active-capture", 1)

	// Step 1: Simulate transient apiserver failure on Pod List -> GC MUST abort without deleting anything.
	failList := true
	k8sClient.PrependReactor("list", "pods", func(_ k8stesting.Action) (bool, runtime.Object, error) {
		if failList {
			return true, nil, fmt.Errorf("apiserver temporarily unavailable")
		}
		return false, nil, nil
	})
	if reclaimed := agent.gcOrphanLocalArtifacts(ctx, time.Minute); reclaimed != 0 {
		t.Fatalf("expected GC to abort (0 reclaimed) on apiserver error, got %d", reclaimed)
	}
	if _, err := os.Stat(orphanOldDir); err != nil {
		t.Fatalf("expected orphan dir untouched when apiserver fails, got %v", err)
	}

	// Step 2: Restore apiserver health -> GC must delete ONLY snap-orphan-cancelled (>1m old & unreferenced),
	// keeping snap-active-pending, snap-inprog-live, snap-active-capture, and fresh snap-orphan-fresh.
	failList = false
	reclaimed := agent.gcOrphanLocalArtifacts(ctx, time.Minute)
	if reclaimed != 1 {
		t.Fatalf("expected 1 orphan artifact reclaimed, got %d", reclaimed)
	}
	if _, err := os.Stat(orphanOldDir); !os.IsNotExist(err) {
		t.Fatalf("expected snap-orphan-cancelled to be removed, stat err=%v", err)
	}
	if _, stillCached := agent.prestagedStats["snap-orphan-cancelled/trainer"]; stillCached {
		t.Fatalf("expectedprestagedStats entry for snap-orphan-cancelled to be purged")
	}
	for _, keepDir := range []string{pendingSnapDir, inProgSnapDir, captureSnapDir, orphanRecentDir} {
		if _, err := os.Stat(keepDir); err != nil {
			t.Fatalf("expected active/recent directory %s to be preserved, got %v", keepDir, err)
		}
	}

	// Step 3: Cancel/delete the Pending pod before it ever runs -> both snap-active-pending and
	// snap-inprog-live become unreferenced and are reclaimed on the next sweep!
	if err := k8sClient.CoreV1().Pods("default").Delete(ctx, pendingPod.Name, metav1.DeleteOptions{}); err != nil {
		t.Fatal(err)
	}
	if reclaimed2 := agent.gcOrphanLocalArtifacts(ctx, time.Minute); reclaimed2 != 2 {
		t.Fatalf("expected 2 newly orphaned directories reclaimed after Pending pod cancellation, got %d", reclaimed2)
	}
	for _, goneDir := range []string{pendingSnapDir, inProgSnapDir} {
		if _, err := os.Stat(goneDir); !os.IsNotExist(err) {
			t.Fatalf("expected %s to be reclaimed after Pending pod deletion, stat err=%v", goneDir, err)
		}
	}
	if _, err := os.Stat(captureSnapDir); err != nil {
		t.Fatalf("expected active capture directory to remain protected, got %v", err)
	}
	agent.trackActiveCaptureSnapshot("snap-active-capture", -1)

	// Step 4: Verify hasBackgroundStagingHeadroom skips background staging on tight MemAvailable.
	meminfoPath := filepath.Join(t.TempDir(), "meminfo")
	_ = os.WriteFile(meminfoPath, []byte("MemTotal:       67108864 kB\nMemAvailable:    1048576 kB\n"), 0o644)
	gcsClient.ProcMeminfoPath = meminfoPath
	if agent.hasBackgroundStagingHeadroom(pendingPod, "snap-tight") {
		t.Fatal("expected hasBackgroundStagingHeadroom=false when MemAvailable is tight")
	}
	_ = os.WriteFile(meminfoPath, []byte("MemTotal:       67108864 kB\nMemAvailable:   33554432 kB\n"), 0o644)
	if !agent.hasBackgroundStagingHeadroom(pendingPod, "snap-tight") {
		t.Fatal("expected hasBackgroundStagingHeadroom=true when MemAvailable is ample")
	}
}

func TestKubeletSkipRestartPrestopHMACAndControllerProxy(t *testing.T) {
	ctx := context.Background()

	t.Run("declarative ComputeClass kubeletConfig (120s / 10s = 110s non-critical) skips rewrite and restart", func(t *testing.T) {
		declarativeCfg := "apiVersion: kubelet.config.k8s.io/v1beta1\nkind: KubeletConfiguration\nshutdownGracePeriod: 120s\nshutdownGracePeriodCriticalPods: 10s\n"
		out, changed := patchKubeletGracefulShutdownConfig(declarativeCfg)
		if changed || out != declarativeCfg {
			t.Fatalf("expected changed=false when declarative kubeletConfig already grants 110s non-critical grace, got changed=%v out=%s", changed, out)
		}

		quotedCfg := "shutdownGracePeriod: \"2m0s\"\nshutdownGracePeriodCriticalPods: \"5s\"\n"
		if _, changed2 := patchKubeletGracefulShutdownConfig(quotedCfg); changed2 {
			t.Fatalf("expected changed=false for quoted 2m0s/5s kubelet-config")
		}
	})

	t.Run("installHostSeccompProfiles writes RuntimeDefault + block-iouring JSON", func(t *testing.T) {
		dir := t.TempDir()
		if err := installHostSeccompProfiles(dir, logr.Discard()); err != nil {
			t.Fatalf("installHostSeccompProfiles failed: %v", err)
		}
		for _, name := range []string{"hibernaut-runtime-default.json", "block-iouring.json"} {
			raw, err := os.ReadFile(filepath.Join(dir, name))
			if err != nil {
				t.Fatalf("missing %s: %v", name, err)
			}
			s := string(raw)
			if !strings.Contains(s, `"SCMP_ACT_ERRNO"`) || !strings.Contains(s, `"io_uring_setup"`) {
				t.Fatalf("unexpected seccomp profile in %s", name)
			}
		}
	})

	t.Run("/prestop enforces loopback + per-pod HMAC-SHA256 token", func(t *testing.T) {
		hmacKey := []byte("0123456789abcdef0123456789abcdef")
		nonce := "aabbccddeeff00112233445566778899"
		validTok := internalauth.ComputePrestopToken(hmacKey, "default", "train-job", nonce)

		now := metav1.NewTime(time.Now())
		pod := &corev1.Pod{
			ObjectMeta: metav1.ObjectMeta{
				Name:              "train-job-0-abc",
				Namespace:         "default",
				UID:               "uid-prestop-1",
				DeletionTimestamp: &now,
				Labels: map[string]string{
					workload.LabelEnabled: "true",
					"job-name":            "train-job",
				},
				Annotations: map[string]string{
					internalauth.AnnPrestopAuth:  internalauth.PrestopAuthHMACV1,
					internalauth.AnnPrestopNonce: nonce,
				},
			},
			Spec: corev1.PodSpec{
				NodeName:   "gpu-node-1",
				Containers: []corev1.Container{{Name: "trainer"}},
			},
			Status: corev1.PodStatus{Phase: corev1.PodRunning},
		}
		authSecret := &corev1.Secret{
			ObjectMeta: metav1.ObjectMeta{
				Name:      internalauth.InternalAuthSecretName,
				Namespace: "hibernaut-system",
			},
			Data: map[string][]byte{
				internalauth.SecretKeyPrestopHMAC: hmacKey,
			},
		}
		k8sClient := k8sfake.NewSimpleClientset(pod, authSecret)
		agent := &HibernautAgent{
			cfg:            &types.AgentConfig{NodeName: "gpu-node-1"},
			clientset:      k8sClient,
			dynClient:      dynamicfake.NewSimpleDynamicClientWithCustomListKinds(runtime.NewScheme(), map[schema.GroupVersionResource]string{hibernautGVR: "HibernautList"}),
			podNamespace:   "hibernaut-system",
			activeCaptures: make(map[string]chan struct{}),
			capturedPods:   map[string]bool{"uid-prestop-1": true}, // short-circuit capture execution after auth passes
			log:            logr.Discard(),
		}

		// 1. Non-loopback caller -> 403 Forbidden.
		reqRemote := httptest.NewRequest(http.MethodGet, "/prestop?ns=default&sm=train-job&pod=train-job-0-abc", nil)
		reqRemote.RemoteAddr = "10.128.0.42:55555"
		reqRemote.Header.Set(internalauth.HeaderPrestopToken, validTok)
		recRemote := httptest.NewRecorder()
		agent.handlePreStop(recRemote, reqRemote)
		if recRemote.Code != http.StatusForbidden {
			t.Fatalf("expected 403 Forbidden for non-loopback caller, got %d", recRemote.Code)
		}

		// 2. Loopback caller with NO token -> 401 Unauthorized.
		reqNoTok := httptest.NewRequest(http.MethodGet, "/prestop?ns=default&sm=train-job&pod=train-job-0-abc", nil)
		reqNoTok.RemoteAddr = "127.0.0.1:41234"
		recNoTok := httptest.NewRecorder()
		agent.handlePreStop(recNoTok, reqNoTok)
		if recNoTok.Code != http.StatusUnauthorized {
			t.Fatalf("expected 401 Unauthorized when X-Hibernaut-Prestop-Token is missing, got %d", recNoTok.Code)
		}

		// 3. Bare /prestop probe without query params or token -> 401 Unauthorized.
		reqBare := httptest.NewRequest(http.MethodGet, "/prestop", nil)
		reqBare.RemoteAddr = "127.0.0.1:41235"
		recBare := httptest.NewRecorder()
		agent.handlePreStop(recBare, reqBare)
		if recBare.Code != http.StatusUnauthorized {
			t.Fatalf("expected 401 Unauthorized on bare /prestop probe, got %d", recBare.Code)
		}

		// 4. Loopback caller with WRONG token -> 401 Unauthorized.
		reqBadTok := httptest.NewRequest(http.MethodGet, "/prestop?ns=default&sm=train-job&pod=train-job-0-abc", nil)
		reqBadTok.RemoteAddr = "127.0.0.1:41236"
		reqBadTok.Header.Set(internalauth.HeaderPrestopToken, strings.Repeat("f", 64))
		recBadTok := httptest.NewRecorder()
		agent.handlePreStop(recBadTok, reqBadTok)
		if recBadTok.Code != http.StatusUnauthorized {
			t.Fatalf("expected 401 Unauthorized for invalid HMAC token, got %d", recBadTok.Code)
		}

		// 5. Loopback caller with VALID per-pod HMAC token -> 200 OK.
		reqOK := httptest.NewRequest(http.MethodGet, "/prestop?ns=default&sm=train-job&pod=train-job-0-abc", nil)
		reqOK.RemoteAddr = "127.0.0.1:41237"
		reqOK.Header.Set(internalauth.HeaderPrestopToken, validTok)
		recOK := httptest.NewRecorder()
		agent.handlePreStop(recOK, reqOK)
		if recOK.Code != http.StatusOK {
			t.Fatalf("expected 200 OK for valid X-Hibernaut-Prestop-Token, got %d (%s)", recOK.Code, recOK.Body.String())
		}
	})

	t.Run("agent routes node/pod/hibernaut mutations via controller proxy with Bearer SA token", func(t *testing.T) {
		var mu sync.Mutex
		var received []internalauth.AgentActionRequest
		var gotAuth string
		srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			mu.Lock()
			gotAuth = r.Header.Get("Authorization")
			var req internalauth.AgentActionRequest
			_ = json.NewDecoder(r.Body).Decode(&req)
			received = append(received, req)
			mu.Unlock()
			w.Header().Set("Content-Type", "application/json")
			_ = json.NewEncoder(w).Encode(internalauth.AgentActionResponse{OK: true})
		}))
		defer srv.Close()

		tokFile := filepath.Join(t.TempDir(), "token")
		_ = os.WriteFile(tokFile, []byte("projected-ksa-jwt-token\n"), 0o600)

		node := &corev1.Node{
			ObjectMeta: metav1.ObjectMeta{Name: "gpu-node-proxy"},
			Status:     corev1.NodeStatus{NodeInfo: corev1.NodeSystemInfo{BootID: "boot-1"}},
		}
		pod := &corev1.Pod{
			ObjectMeta: metav1.ObjectMeta{
				Name:      "trainer-0",
				Namespace: "ml-team",
				UID:       "uid-t0",
			},
			Spec: corev1.PodSpec{NodeName: "gpu-node-proxy"},
		}
		k8sClient := k8sfake.NewSimpleClientset(node, pod)
		// Forbid any direct Node/Pod writes on k8sClient to prove agent uses zero direct write RBAC!
		k8sClient.PrependReactor("update", "*", func(action k8stesting.Action) (bool, runtime.Object, error) {
			t.Fatalf("unexpected direct Kubernetes Update from agent: %+v", action)
			return true, nil, nil
		})
		k8sClient.PrependReactor("patch", "*", func(action k8stesting.Action) (bool, runtime.Object, error) {
			t.Fatalf("unexpected direct Kubernetes Patch from agent: %+v", action)
			return true, nil, nil
		})
		k8sClient.PrependReactor("delete", "*", func(action k8stesting.Action) (bool, runtime.Object, error) {
			t.Fatalf("unexpected direct Kubernetes Delete from agent: %+v", action)
			return true, nil, nil
		})

		agent := &HibernautAgent{
			cfg:                        &types.AgentConfig{NodeName: "gpu-node-proxy"},
			clientset:                  k8sClient,
			controllerServiceURL:       srv.URL,
			saTokenPath:                tokFile,
			customControllerHTTPClient: srv.Client(),
			log:                        logr.Discard(),
		}

		agent.cordonNodeOnPreemption(ctx, true)
		agent.disownAndDeletePod(ctx, pod)
		agent.markPodRestoreDone(ctx, pod, "snap-123")
		agent.markPodColdRestarted(ctx, pod, "compat-mismatch")
		agent.clearHibernautTriggerAnnotations(ctx, "ml-team", "trainer-sm", annTriggerPreemption)

		mu.Lock()
		defer mu.Unlock()
		if gotAuth != "Bearer projected-ksa-jwt-token" {
			t.Fatalf("expected Bearer projected-ksa-jwt-token, got %q", gotAuth)
		}
		if len(received) != 5 {
			t.Fatalf("expected 5 proxied actions, got %d: %+v", len(received), received)
		}
		wantActions := []string{
			internalauth.ActionCordonNode,
			internalauth.ActionDisownAndDeletePod,
			internalauth.ActionMarkPodRestoreDone,
			internalauth.ActionMarkPodColdRestarted,
			internalauth.ActionClearHibernautAnnotations,
		}
		for i, want := range wantActions {
			if received[i].Action != want || received[i].NodeName != "gpu-node-proxy" {
				t.Fatalf("action[%d] = %+v, want Action=%s NodeName=gpu-node-proxy", i, received[i], want)
			}
		}
	})
}

type fakeTestMountPoint struct {
	unmounted *bool
	released  *bool
	releaseEr error
}

func (f *fakeTestMountPoint) Unmount(context.Context) error {
	if f.unmounted != nil {
		*f.unmounted = true
	}
	return nil
}

func (f *fakeTestMountPoint) Release() error {
	if f.released != nil {
		*f.released = true
	}
	return f.releaseEr
}

func (f *fakeTestMountPoint) NsFd() *os.File { return nil }

type fakeTestRestoreMounter struct {
	bundleErr            error
	cuInterposeErr       error
	shimReleaseErr       error
	bundleCalled         bool
	cuInterposePIDCalled bool
	bundleUnmount        bool
	shimUnmount          bool
	shimReleased         bool
}

func (m *fakeTestRestoreMounter) MountBundle(context.Context, int) (nsmount.MountPoint, error) {
	m.bundleCalled = true
	if m.bundleErr != nil {
		return nil, m.bundleErr
	}
	return &fakeTestMountPoint{unmounted: &m.bundleUnmount}, nil
}

func (m *fakeTestRestoreMounter) MountCuInterposePID(context.Context, int) (nsmount.MountPoint, error) {
	m.cuInterposePIDCalled = true
	if m.cuInterposeErr != nil {
		return nil, m.cuInterposeErr
	}
	return &fakeTestMountPoint{
		unmounted: &m.shimUnmount,
		released:  &m.shimReleased,
		releaseEr: m.shimReleaseErr,
	}, nil
}

func (m *fakeTestRestoreMounter) MountCuInterpose(context.Context, nsmount.MountPoint) (nsmount.MountPoint, error) {
	if m.cuInterposeErr != nil {
		return nil, m.cuInterposeErr
	}
	return &fakeTestMountPoint{
		unmounted: &m.shimUnmount,
		released:  &m.shimReleased,
		releaseEr: m.shimReleaseErr,
	}, nil
}

func (m *fakeTestRestoreMounter) MountArtifact(context.Context, nsmount.MountPoint, string) (nsmount.MountPoint, error) {
	return &fakeTestMountPoint{}, nil
}

func (m *fakeTestRestoreMounter) MountPageBroker(context.Context, nsmount.MountPoint, string) (nsmount.MountPoint, error) {
	return &fakeTestMountPoint{}, nil
}

type fakeTestRuntime struct {
	pid         int
	err         error
	deadCID     string
	nextCID     string
	onTerminate func(string) error
}

func (r *fakeTestRuntime) ResolveContainer(_ context.Context, cid string) (int, *specs.Spec, error) {
	if r.deadCID != "" && snapshotruntime.StripCRIScheme(cid) == snapshotruntime.StripCRIScheme(r.deadCID) {
		return 0, nil, fmt.Errorf("container %s stopped after failed GPU restore", cid)
	}
	if r.err != nil {
		return 0, nil, r.err
	}
	return r.pid, &specs.Spec{}, nil
}

func (r *fakeTestRuntime) ResolveContainerIDByPod(context.Context, string, string, string) (string, error) {
	if r.nextCID != "" {
		return r.nextCID, nil
	}
	return "containerd://ctr-placeholder-1", nil
}

func (r *fakeTestRuntime) ResolveContainerByPod(context.Context, string, string, string) (int, *specs.Spec, error) {
	return r.pid, &specs.Spec{}, r.err
}

func (r *fakeTestRuntime) ResolveContainerImageID(context.Context, string) (string, error) {
	return "img-1", nil
}

func (r *fakeTestRuntime) ResolveContainerPodUID(context.Context, string) (string, error) {
	return "uid-1", nil
}

func (r *fakeTestRuntime) TerminateContainer(_ context.Context, containerID string) error {
	if r.onTerminate != nil {
		return r.onTerminate(containerID)
	}
	return nil
}
func (r *fakeTestRuntime) Close() error { return nil }

func TestAgentCaptureHardeningAndSpilloverGC(t *testing.T) {
	t.Run("agent metrics server binds loopback by default", func(t *testing.T) {
		if got := resolveAgentMetricsAddr("", ""); got != "127.0.0.1:2113" {
			t.Fatalf("resolveAgentMetricsAddr(\"\",\"\") = %q, want 127.0.0.1:2113", got)
		}
		if got := resolveAgentMetricsAddr("", "false"); got != "127.0.0.1:2113" {
			t.Fatalf("resolveAgentMetricsAddr(\"\",\"false\") = %q, want 127.0.0.1:2113", got)
		}
		if got := resolveAgentMetricsAddr("", "true"); got != ":2113" {
			t.Fatalf("resolveAgentMetricsAddr(\"\",\"true\") = %q, want :2113", got)
		}
		if got := resolveAgentMetricsAddr("0.0.0.0:9113", "false"); got != "0.0.0.0:9113" {
			t.Fatalf("resolveAgentMetricsAddr explicit = %q, want 0.0.0.0:9113", got)
		}
	})

	t.Run("MountCuInterpose failure during ColdRestart falls back to pod recreation", func(t *testing.T) {
		ctx := context.Background()
		origWriteSentinel := writeControlSentinelFn
		defer func() { writeControlSentinelFn = origWriteSentinel }()
		var sentinelWritten string
		writeControlSentinelFn = func(_ int, _ string, data []byte) error {
			sentinelWritten = string(data)
			return nil
		}

		var disowned bool
		srv := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			var req internalauth.AgentActionRequest
			_ = json.NewDecoder(r.Body).Decode(&req)
			if req.Action == internalauth.ActionDisownAndDeletePod {
				disowned = true
			}
			w.Header().Set("Content-Type", "application/json")
			_ = json.NewEncoder(w).Encode(internalauth.AgentActionResponse{OK: true})
		}))
		defer srv.Close()

		tokFile := filepath.Join(t.TempDir(), "token")
		_ = os.WriteFile(tokFile, []byte("ksa-jwt\n"), 0o600)

		pod := &corev1.Pod{
			ObjectMeta: metav1.ObjectMeta{
				Name:      "gpu-job-0",
				Namespace: "default",
				UID:       "uid-gpu-0",
				Labels: map[string]string{
					"hibernaut.gke.io/enabled":     "true",
					"batch.kubernetes.io/job-name": "gpu-job",
				},
				Annotations: map[string]string{
					annMigrationName:                  "gpu-job",
					workload.AnnotationFallbackPolicy: workload.FallbackColdRestart,
				},
			},
			Spec: corev1.PodSpec{
				NodeName: "node-gpu-1",
				Containers: []corev1.Container{
					{
						Name: "trainer",
						Resources: corev1.ResourceRequirements{
							Limits: corev1.ResourceList{
								"nvidia.com/gpu": resource.MustParse("1"),
							},
						},
					},
				},
			},
		}
		sm := &unstructured.Unstructured{
			Object: map[string]interface{}{
				"apiVersion": "hibernaut.gke.io/v1alpha1",
				"kind":       "Hibernaut",
				"metadata": map[string]interface{}{
					"name":      "gpu-job",
					"namespace": "default",
				},
				"status": map[string]interface{}{
					"phase": "Snapshotting",
				},
			},
		}
		scheme := runtime.NewScheme()
		dynClient := dynamicfake.NewSimpleDynamicClientWithCustomListKinds(scheme, map[schema.GroupVersionResource]string{
			hibernautGVR: "HibernautList",
		}, sm)

		failingMounter := &fakeTestRestoreMounter{cuInterposeErr: fmt.Errorf("ns-bind-mount failed")}
		agent := &HibernautAgent{
			cfg:                        &types.AgentConfig{NodeName: "node-gpu-1"},
			rt:                         &fakeTestRuntime{pid: 4242},
			mounter:                    failingMounter,
			clientset:                  k8sfake.NewSimpleClientset(pod),
			dynClient:                  dynClient,
			controllerServiceURL:       srv.URL,
			saTokenPath:                tokFile,
			customControllerHTTPClient: srv.Client(),
			log:                        logr.Discard(),
		}

		agent.handlePendingCheckpointFailedFallback(ctx, pod, "snap-interrupted-1")
		if !failingMounter.cuInterposePIDCalled {
			t.Fatalf("expected MountCuInterposePID to be called during ColdRestart")
		}
		if failingMounter.bundleCalled || failingMounter.bundleUnmount {
			t.Fatalf("MountBundle must NEVER be called during prepareInPlaceColdRestart (bundleCalled=%v bundleUnmount=%v)",
				failingMounter.bundleCalled, failingMounter.bundleUnmount)
		}
		if !disowned {
			t.Fatalf("expected pod recreation via ActionDisownAndDeletePod when MountCuInterposePID fails")
		}
		if sentinelWritten != "" {
			t.Fatalf("expected sentinel NOT to be written when MountCuInterposePID failed, got %q", sentinelWritten)
		}
		updatedSM, err := dynClient.Resource(hibernautGVR).Namespace("default").Get(ctx, "gpu-job", metav1.GetOptions{})
		if err != nil {
			t.Fatal(err)
		}
		gotPhase, _, _ := unstructured.NestedString(updatedSM.Object, "status", "phase")
		if gotPhase != "Migrating (ColdRestart)" {
			t.Fatalf("expected Hibernaut phase Migrating (ColdRestart), got %q", gotPhase)
		}

		// Release error path: shimMount.Unmount runs on Release failure without ever calling MountBundle.
		releaseFailMounter := &fakeTestRestoreMounter{shimReleaseErr: fmt.Errorf("release fd failed")}
		agent.mounter = releaseFailMounter
		if err := agent.prepareInPlaceColdRestart(ctx, pod, "containerd://ctr-placeholder-1", "test-reason", false); err == nil {
			t.Fatalf("expected prepareInPlaceColdRestart to return error when shimMount.Release fails")
		}
		if !releaseFailMounter.cuInterposePIDCalled || !releaseFailMounter.shimUnmount || releaseFailMounter.bundleCalled {
			t.Fatalf("expected shimUnmount=true and bundleCalled=false on Release error, got pidCalled=%v shimUnmount=%v bundleCalled=%v",
				releaseFailMounter.cuInterposePIDCalled, releaseFailMounter.shimUnmount, releaseFailMounter.bundleCalled)
		}

		// Positive path: MountCuInterposePID + Release succeed without MountBundle, keeping /tmp/snapshot-cuda attached.
		okMounter := &fakeTestRestoreMounter{}
		agent.mounter = okMounter
		if err := agent.prepareInPlaceColdRestart(ctx, pod, "containerd://ctr-placeholder-1", "test-reason", false); err != nil {
			t.Fatalf("prepareInPlaceColdRestart positive path failed: %v", err)
		}
		if !okMounter.cuInterposePIDCalled || !okMounter.shimReleased || okMounter.shimUnmount {
			t.Fatalf("expected cuInterposePIDCalled=true, shimReleased=true, shimUnmount=false, got pidCalled=%v released=%v shimUnmount=%v",
				okMounter.cuInterposePIDCalled, okMounter.shimReleased, okMounter.shimUnmount)
		}
		if okMounter.bundleCalled || okMounter.bundleUnmount {
			t.Fatalf("MountBundle must NEVER be called during prepareInPlaceColdRestart (bundleCalled=%v bundleUnmount=%v)",
				okMounter.bundleCalled, okMounter.bundleUnmount)
		}
		if !strings.Contains(sentinelWritten, "test-reason") {
			t.Fatalf("expected sentinel to contain test-reason, got %q", sentinelWritten)
		}
	})

	t.Run("O-1b gcOrphanLocalArtifacts sweeps ephemeral disk spillover directory", func(t *testing.T) {
		ctx := context.Background()
		baseDir := t.TempDir()
		ephemDir := t.TempDir()

		ephOrphan := filepath.Join(ephemDir, "artifacts", "snap-ephem-orphan-999", "containers", "trainer")
		if err := os.MkdirAll(ephOrphan, 0o755); err != nil {
			t.Fatal(err)
		}
		f := filepath.Join(ephOrphan, "pages-1.img")
		if err := os.WriteFile(f, []byte("spillover"), 0o600); err != nil {
			t.Fatal(err)
		}
		old := time.Now().Add(-5 * time.Minute)
		for p := ephOrphan; p != ephemDir; p = filepath.Dir(p) {
			_ = os.Chtimes(p, old, old)
		}
		_ = os.Chtimes(f, old, old)

		gcsClient := gcsstore.NewClient("bkt", "hibernaut")
		gcsClient.EphemeralStagingBasePath = ephemDir
		agent := &HibernautAgent{
			cfg:       &types.AgentConfig{NodeName: "node-1", Storage: types.StorageSpec{BasePath: baseDir}},
			clientset: k8sfake.NewSimpleClientset(),
			gcsClient: gcsClient,
			log:       logr.Discard(),
		}

		if reclaimed := agent.gcOrphanLocalArtifacts(ctx, time.Minute); reclaimed != 1 {
			t.Fatalf("expected 1 ephemeral spillover orphan reclaimed, got %d", reclaimed)
		}
		if _, err := os.Stat(filepath.Join(ephemDir, "artifacts", "snap-ephem-orphan-999")); !os.IsNotExist(err) {
			t.Fatalf("expected ephemeral spillover snapshot dir to be removed, err=%v", err)
		}
	})
}

func TestUnsafeCheckpointForceKillAndNodeTimeline(t *testing.T) {
	t.Run("unsafe checkpoint failure unfreezes cgroup and force-kills container before cleanup even on Kueue suspend", func(t *testing.T) {
		ctx := context.Background()

		origCheckpointFn := checkpointExecutorFn
		origCgroupRoot := hostCgroupRootPath
		origResolveCg := resolveCgroupRootFromHostPIDFn
		origSigkill := sigkillHostPIDFn
		defer func() {
			checkpointExecutorFn = origCheckpointFn
			hostCgroupRootPath = origCgroupRoot
			resolveCgroupRootFromHostPIDFn = origResolveCg
			sigkillHostPIDFn = origSigkill
		}()

		cgTemp := t.TempDir()
		hostCgroupRootPath = cgTemp
		cgSubdir := "kubepods.slice/pod-uid-kueue/ctr-trainer.scope"
		if err := os.MkdirAll(filepath.Join(cgTemp, cgSubdir), 0o755); err != nil {
			t.Fatal(err)
		}
		freezeFile := filepath.Join(cgTemp, cgSubdir, "cgroup.freeze")
		if err := os.WriteFile(freezeFile, []byte("1\n"), 0o644); err != nil {
			t.Fatal(err)
		}
		resolveCgroupRootFromHostPIDFn = func(pid int) (string, error) {
			if pid != 7788 {
				t.Fatalf("unexpected hostPID %d", pid)
			}
			return cgSubdir, nil
		}

		var eventsOrder []string
		var freezeValueAtTerminate string
		var terminatedID string
		var sigkilledPID int
		var sawLeaveRunning bool
		var sawOnPhaseTimings bool

		sigkillHostPIDFn = func(pid int) error {
			sigkilledPID = pid
			eventsOrder = append(eventsOrder, "sigkill")
			return nil
		}

		checkpointExecutorFn = func(_ context.Context, _ snapshotruntime.Runtime, _ logr.Logger, req executor.CheckpointRequest, _ *types.AgentConfig) error {
			sawLeaveRunning = req.LeaveRunning
			sawOnPhaseTimings = req.OnPhaseTimings != nil
			if req.OnPhaseTimings != nil {
				req.OnPhaseTimings(executor.CheckpointPhaseTimings{
					GPUDeviceMapDuration:   15 * time.Millisecond,
					CUDACheckpointDuration: 2400 * time.Millisecond,
				})
			}
			return executor.MarkCheckpointNeedsSourceKill(fmt.Errorf("criu dump failed after GPU memory unmap"))
		}

		job := &batchv1.Job{
			ObjectMeta: metav1.ObjectMeta{
				Name:      "kueue-job",
				Namespace: "default",
				UID:       "uid-kueue-job",
			},
			Spec: batchv1.JobSpec{
				Suspend: ptr.To(true),
			},
		}
		pod := &corev1.Pod{
			ObjectMeta: metav1.ObjectMeta{
				Name:      "kueue-job-0",
				Namespace: "default",
				UID:       "uid-kueue-0",
				Labels: map[string]string{
					workload.LabelEnabled:          "true",
					"batch.kubernetes.io/job-name": "kueue-job",
				},
				OwnerReferences: []metav1.OwnerReference{{
					APIVersion: "batch/v1",
					Kind:       "Job",
					Name:       "kueue-job",
					UID:        "uid-kueue-job",
					Controller: ptr.To(true), BlockOwnerDeletion: ptr.To(true),
				}},
				Annotations: map[string]string{
					annMigrationName:                  "kueue-job",
					workload.AnnotationFallbackPolicy: workload.FallbackFail,
				},
			},
			Spec: corev1.PodSpec{
				NodeName: "node-gpu-1",
				Containers: []corev1.Container{
					{Name: "trainer", Image: "pytorch:latest"},
				},
			},
			Status: corev1.PodStatus{
				PodIP: "10.0.0.15",
				ContainerStatuses: []corev1.ContainerStatus{
					{Name: "trainer", ContainerID: "containerd://ctr-kueue-1"},
				},
			},
		}
		sm := &unstructured.Unstructured{
			Object: map[string]interface{}{
				"apiVersion": "hibernaut.gke.io/v1alpha1",
				"kind":       "Hibernaut",
				"metadata": map[string]interface{}{
					"name":      "kueue-job",
					"namespace": "default",
				},
				"status": map[string]interface{}{
					"phase": "Running",
				},
			},
		}
		scheme := runtime.NewScheme()
		dynClient := dynamicfake.NewSimpleDynamicClientWithCustomListKinds(scheme, map[schema.GroupVersionResource]string{
			hibernautGVR: "HibernautList",
		}, sm)
		dynClient.PrependReactor("update", "hibernauts", func(action k8stesting.Action) (bool, runtime.Object, error) {
			upd := action.(k8stesting.UpdateAction).GetObject().(*unstructured.Unstructured)
			ph, _, _ := unstructured.NestedString(upd.Object, "status", "phase")
			if ph == "Failed" {
				eventsOrder = append(eventsOrder, "hibernaut_failed_update")
			}
			return false, nil, nil
		})

		rt := &fakeTestRuntime{
			pid: 7788,
			onTerminate: func(cid string) error {
				terminatedID = cid
				raw, _ := os.ReadFile(freezeFile)
				freezeValueAtTerminate = string(raw)
				eventsOrder = append(eventsOrder, "terminate_container")
				return nil
			},
		}

		agent := &HibernautAgent{
			cfg:                    &types.AgentConfig{NodeName: "node-gpu-1", Storage: types.StorageSpec{BasePath: t.TempDir()}},
			rt:                     rt,
			clientset:              k8sfake.NewSimpleClientset(job, pod),
			dynClient:              dynClient,
			log:                    logr.Discard(),
			activeCaptures:         make(map[string]chan struct{}),
			activeCaptureSnapshots: make(map[string]int),
			capturedPods:           make(map[string]bool),
		}

		agent.capturePodOnce(ctx, pod, "prestop")

		if sawLeaveRunning {
			t.Fatalf("expected req.LeaveRunning=false, got true")
		}
		if !sawOnPhaseTimings {
			t.Fatalf("expected req.OnPhaseTimings callback to be wired")
		}
		if terminatedID != "ctr-kueue-1" {
			t.Fatalf("expected TerminateContainer(\"ctr-kueue-1\"), got %q", terminatedID)
		}
		if freezeValueAtTerminate != "0" {
			t.Fatalf("expected cgroup.freeze to be unfrozen (\"0\") before TerminateContainer, got %q", freezeValueAtTerminate)
		}
		if sigkilledPID != 7788 {
			t.Fatalf("expected direct SIGKILL to hostPID 7788, got %d", sigkilledPID)
		}
		wantOrder := "terminate_container,sigkill,hibernaut_failed_update"
		if gotOrder := strings.Join(eventsOrder, ","); gotOrder != wantOrder {
			t.Fatalf("expected force-kill before handleFailedCheckpointOrUpload (%q), got %q", wantOrder, gotOrder)
		}

		// Negative case: pre-mutation error (CheckpointNeedsSourceKill == false) does not force-kill.
		eventsOrder = nil
		terminatedID = ""
		sigkilledPID = 0
		if err := os.WriteFile(freezeFile, []byte("1\n"), 0o644); err != nil {
			t.Fatal(err)
		}
		checkpointExecutorFn = func(_ context.Context, _ snapshotruntime.Runtime, _ logr.Logger, _ executor.CheckpointRequest, _ *types.AgentConfig) error {
			return fmt.Errorf("preflight validation failed before CUDA lock")
		}
		pod2 := pod.DeepCopy()
		pod2.Name = "kueue-job-1"
		pod2.UID = "uid-kueue-1"
		_, _ = agent.clientset.CoreV1().Pods("default").Create(ctx, pod2, metav1.CreateOptions{})
		agent.capturePodOnce(ctx, pod2, "prestop")
		if terminatedID != "" || sigkilledPID != 0 {
			t.Fatalf("expected no force-kill on safe preflight failure, got terminatedID=%q sigkilledPID=%d", terminatedID, sigkilledPID)
		}
		if raw, _ := os.ReadFile(freezeFile); string(raw) != "1\n" {
			t.Fatalf("expected cgroup.freeze untouched on safe preflight failure, got %q", string(raw))
		}
	})

	t.Run("NODE-1 and cold/warm node bring-up timeline and restore phase metrics", func(t *testing.T) {
		base := time.Date(2026, 10, 30, 10, 0, 0, 0, time.UTC)

		// Cold node: pod created at T+0s, node provisioned at T+12s, NodeReady at T+42s,
		// PodScheduled at T+43s, init done at T+51s, main running at T+54s, restore started at T+54.6s.
		coldNode := &corev1.Node{
			ObjectMeta: metav1.ObjectMeta{
				Name:              "gke-spot-cold-1",
				CreationTimestamp: metav1.NewTime(base.Add(12 * time.Second)),
			},
			Status: corev1.NodeStatus{
				Conditions: []corev1.NodeCondition{
					{
						Type:               corev1.NodeReady,
						Status:             corev1.ConditionTrue,
						LastTransitionTime: metav1.NewTime(base.Add(42 * time.Second)),
					},
				},
			},
		}
		coldPod := &corev1.Pod{
			ObjectMeta: metav1.ObjectMeta{
				Name:              "trainer-cold",
				Namespace:         "default",
				CreationTimestamp: metav1.NewTime(base),
			},
			Spec: corev1.PodSpec{
				NodeName:       "gke-spot-cold-1",
				InitContainers: []corev1.Container{{Name: "init-driver"}},
				Containers:     []corev1.Container{{Name: "trainer"}},
			},
			Status: corev1.PodStatus{
				Conditions: []corev1.PodCondition{
					{
						Type:               corev1.PodScheduled,
						Status:             corev1.ConditionTrue,
						LastTransitionTime: metav1.NewTime(base.Add(43 * time.Second)),
					},
				},
				InitContainerStatuses: []corev1.ContainerStatus{
					{
						Name: "init-driver",
						State: corev1.ContainerState{
							Terminated: &corev1.ContainerStateTerminated{
								FinishedAt: metav1.NewTime(base.Add(51 * time.Second)),
							},
						},
					},
				},
				ContainerStatuses: []corev1.ContainerStatus{
					{
						Name: "trainer",
						State: corev1.ContainerState{
							Running: &corev1.ContainerStateRunning{
								StartedAt: metav1.NewTime(base.Add(54 * time.Second)),
							},
						},
					},
				},
			},
		}
		coldTL, ok := computeNodeBringUpTimeline(coldNode, coldPod, "trainer", base.Add(54600*time.Millisecond))
		if !ok {
			t.Fatal("expected computeNodeBringUpTimeline ok=true")
		}
		if coldTL.WarmNode {
			t.Fatalf("expected WarmNode=false for newly provisioned cold node, got true")
		}
		if coldTL.NodeCreatedToReadyMs != 30000 ||
			coldTL.NodeReadyToPodScheduledMs != 1000 ||
			coldTL.PodScheduledToInitDoneMs != 8000 ||
			coldTL.InitDoneToMainRunningMs != 3000 ||
			coldTL.MainRunningToRestoreStartedMs != 600 ||
			coldTL.PodScheduledToRestoreStartedMs != 11600 {
			t.Fatalf("unexpected cold node timeline: %+v", coldTL)
		}

		// Warm node: node ready 1h before pod creation, no init containers.
		warmNode := &corev1.Node{
			ObjectMeta: metav1.ObjectMeta{
				Name:              "gke-warm-1",
				CreationTimestamp: metav1.NewTime(base.Add(-61 * time.Minute)),
			},
			Status: corev1.NodeStatus{
				Conditions: []corev1.NodeCondition{
					{
						Type:               corev1.NodeReady,
						Status:             corev1.ConditionTrue,
						LastTransitionTime: metav1.NewTime(base.Add(-60 * time.Minute)),
					},
				},
			},
		}
		warmPod := &corev1.Pod{
			ObjectMeta: metav1.ObjectMeta{
				Name:              "trainer-warm",
				Namespace:         "default",
				CreationTimestamp: metav1.NewTime(base),
			},
			Spec: corev1.PodSpec{
				NodeName:   "gke-warm-1",
				Containers: []corev1.Container{{Name: "trainer"}},
			},
			Status: corev1.PodStatus{
				Conditions: []corev1.PodCondition{
					{
						Type:               corev1.PodScheduled,
						Status:             corev1.ConditionTrue,
						LastTransitionTime: metav1.NewTime(base.Add(1 * time.Second)),
					},
				},
				ContainerStatuses: []corev1.ContainerStatus{
					{
						Name: "trainer",
						State: corev1.ContainerState{
							Running: &corev1.ContainerStateRunning{
								StartedAt: metav1.NewTime(base.Add(3 * time.Second)),
							},
						},
					},
				},
			},
		}
		warmTL, ok := computeNodeBringUpTimeline(warmNode, warmPod, "trainer", base.Add(3250*time.Millisecond))
		if !ok || !warmTL.WarmNode {
			t.Fatalf("expected WarmNode=true for pre-existing Ready node, got ok=%v tl=%+v", ok, warmTL)
		}
		if warmTL.PodScheduledToInitDoneMs != 0 || warmTL.InitDoneToMainRunningMs != 2000 || warmTL.MainRunningToRestoreStartedMs != 250 {
			t.Fatalf("unexpected warm node timeline: %+v", warmTL)
		}

		recordRestorePhaseMetrics(executor.RestorePhaseTimings{
			CRIURestoreDuration: 4200 * time.Millisecond,
			CUDARestoreDuration: 7800 * time.Millisecond,
		})
		req := httptest.NewRequest(http.MethodGet, "/metrics", nil)
		rec := httptest.NewRecorder()
		metrics.Default().Handler().ServeHTTP(rec, req)
		body := rec.Body.String()
		for _, want := range []string{
			`hibernaut_phase_duration_seconds_count{operation="checkpoint",phase="cuda_checkpoint"}`,
			`hibernaut_phase_duration_seconds_count{operation="restore",phase="criu_restore"}`,
			`hibernaut_phase_duration_seconds_count{operation="restore",phase="cuda_restore"}`,
		} {
			if !strings.Contains(body, want) {
				t.Fatalf("expected /metrics output to contain %s", want)
			}
		}
	})
}

type fakeAgentGCSObj struct {
	data       []byte
	crc32c     string
	created    time.Time
	generation int64
}

type fakeAgentGCSServer struct {
	mu                 sync.RWMutex
	buckets            map[string]map[string]fakeAgentGCSObj
	nextGen            int64
	deleteCalls        int
	transientGet503Rem atomic.Int32
	onUpload           func(bucket, name string, body []byte)
	uploadFault        func(bucket, name string) int
}

func newFakeAgentGCS(t *testing.T, bucket, prefix string) (*gcsstore.Client, *fakeAgentGCSServer) {
	t.Helper()
	t.Setenv("GCE_ACCESS_TOKEN", "fake-unit-test-token")
	castagnoli := crc32.MakeTable(crc32.Castagnoli)
	encCRC := func(v uint32) string {
		var b [4]byte
		binary.BigEndian.PutUint32(b[:], v)
		return base64.StdEncoding.EncodeToString(b[:])
	}

	st := &fakeAgentGCSServer{
		buckets: make(map[string]map[string]fakeAgentGCSObj),
	}
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		path := r.URL.EscapedPath()
		if path == "" {
			path = r.URL.Path
		}
		if r.Method == http.MethodPost && strings.HasPrefix(path, "/upload/storage/v1/b/") {
			rest := strings.TrimPrefix(path, "/upload/storage/v1/b/")
			parts := strings.SplitN(rest, "/", 2)
			if len(parts) != 2 || parts[1] != "o" {
				http.Error(w, "bad upload path", http.StatusBadRequest)
				return
			}
			bkt, _ := url.PathUnescape(parts[0])
			name := r.URL.Query().Get("name")
			st.mu.RLock()
			upFault := st.uploadFault
			st.mu.RUnlock()
			if upFault != nil {
				if code := upFault(bkt, name); code != 0 {
					http.Error(w, "injected upload fault", code)
					return
				}
			}
			body, err := io.ReadAll(r.Body)
			if err != nil {
				http.Error(w, err.Error(), http.StatusInternalServerError)
				return
			}
			crcB64 := encCRC(crc32.Checksum(body, castagnoli))
			now := time.Now().UTC()
			wantGen := strings.TrimSpace(r.URL.Query().Get("ifGenerationMatch"))
			st.mu.Lock()
			if st.buckets[bkt] == nil {
				st.buckets[bkt] = make(map[string]fakeAgentGCSObj)
			}
			if wantGen != "" {
				curGen := "0"
				if cur, ok := st.buckets[bkt][name]; ok {
					curGen = strconv.FormatInt(max(cur.generation, 1), 10)
				}
				if curGen != wantGen {
					st.mu.Unlock()
					http.Error(w, "Precondition Failed: generation mismatch", http.StatusPreconditionFailed)
					return
				}
			}
			st.nextGen++
			gen := st.nextGen
			genStr := strconv.FormatInt(gen, 10)
			st.buckets[bkt][name] = fakeAgentGCSObj{data: body, crc32c: crcB64, created: now, generation: gen}
			cb := st.onUpload
			st.mu.Unlock()
			if cb != nil {
				cb(bkt, name, body)
			}
			w.Header().Set("Content-Type", "application/json")
			w.Header().Set("X-Goog-Hash", "crc32c="+crcB64)
			w.Header().Set("X-Goog-Generation", genStr)
			_ = json.NewEncoder(w).Encode(map[string]string{
				"name":        name,
				"bucket":      bkt,
				"size":        strconv.Itoa(len(body)),
				"crc32c":      crcB64,
				"generation":  genStr,
				"timeCreated": now.Format(time.RFC3339Nano),
			})
			return
		}
		if strings.HasPrefix(path, "/storage/v1/b/") {
			rest := strings.TrimPrefix(path, "/storage/v1/b/")
			parts := strings.SplitN(rest, "/o", 2)
			if len(parts) != 2 {
				http.Error(w, "bad storage path", http.StatusBadRequest)
				return
			}
			bkt, _ := url.PathUnescape(parts[0])
			suffix := parts[1]
			if r.Method == http.MethodGet && (suffix == "" || suffix == "/") {
				pfx := r.URL.Query().Get("prefix")
				delim := r.URL.Query().Get("delimiter")
				type item struct {
					Name        string `json:"name"`
					Size        string `json:"size"`
					CRC32C      string `json:"crc32c"`
					TimeCreated string `json:"timeCreated"`
				}
				var items []item
				prefixSet := make(map[string]bool)
				st.mu.RLock()
				objs := st.buckets[bkt]
				var keys []string
				for k := range objs {
					if strings.HasPrefix(k, pfx) {
						keys = append(keys, k)
					}
				}
				sort.Strings(keys)
				for _, k := range keys {
					o := objs[k]
					if delim != "" {
						rel := strings.TrimPrefix(k, pfx)
						if idx := strings.Index(rel, delim); idx >= 0 {
							prefixSet[pfx+rel[:idx+len(delim)]] = true
							continue
						}
					}
					items = append(items, item{
						Name:        k,
						Size:        strconv.Itoa(len(o.data)),
						CRC32C:      o.crc32c,
						TimeCreated: o.created.Format(time.RFC3339Nano),
					})
				}
				st.mu.RUnlock()
				var prefixes []string
				for p := range prefixSet {
					prefixes = append(prefixes, p)
				}
				sort.Strings(prefixes)
				w.Header().Set("Content-Type", "application/json")
				_ = json.NewEncoder(w).Encode(map[string]any{
					"items":    items,
					"prefixes": prefixes,
				})
				return
			}
			if strings.HasPrefix(suffix, "/") {
				objName, err := url.PathUnescape(strings.TrimPrefix(suffix, "/"))
				if err != nil {
					http.Error(w, err.Error(), http.StatusBadRequest)
					return
				}
				switch r.Method {
				case http.MethodGet:
					if strings.HasSuffix(objName, "/gcs-index.json") {
						for {
							rem := st.transientGet503Rem.Load()
							if rem <= 0 {
								break
							}
							if st.transientGet503Rem.CompareAndSwap(rem, rem-1) {
								w.Header().Set("Retry-After", "0")
								http.Error(w, "transient 503", http.StatusServiceUnavailable)
								return
							}
						}
					}
					st.mu.RLock()
					o, ok := st.buckets[bkt][objName]
					st.mu.RUnlock()
					if !ok {
						http.Error(w, "not found", http.StatusNotFound)
						return
					}
					genStr := strconv.FormatInt(max(o.generation, 1), 10)
					w.Header().Set("X-Goog-Hash", "crc32c="+o.crc32c)
					w.Header().Set("X-Goog-Generation", genStr)
					if r.URL.Query().Get("alt") == "media" {
						w.WriteHeader(http.StatusOK)
						_, _ = w.Write(o.data)
						return
					}
					w.Header().Set("Content-Type", "application/json")
					_ = json.NewEncoder(w).Encode(map[string]string{
						"name":        objName,
						"bucket":      bkt,
						"size":        strconv.Itoa(len(o.data)),
						"crc32c":      o.crc32c,
						"generation":  genStr,
						"timeCreated": o.created.Format(time.RFC3339Nano),
					})
					return
				case http.MethodDelete:
					wantGen := strings.TrimSpace(r.URL.Query().Get("ifGenerationMatch"))
					st.mu.Lock()
					if cur, ok := st.buckets[bkt][objName]; ok && wantGen != "" && strconv.FormatInt(max(cur.generation, 1), 10) != wantGen {
						st.mu.Unlock()
						http.Error(w, "Precondition Failed: generation mismatch", http.StatusPreconditionFailed)
						return
					}
					if !strings.HasSuffix(objName, "/in-progress.json") {
						st.deleteCalls++
					}
					if st.buckets[bkt] != nil {
						delete(st.buckets[bkt], objName)
					}
					st.mu.Unlock()
					w.WriteHeader(http.StatusNoContent)
					return
				}
			}
		}
		http.Error(w, "unhandled route: "+r.Method+" "+path, http.StatusNotFound)
	}))
	t.Cleanup(srv.Close)

	t.Setenv("GCS_REQUIRE_SIGNED_MANIFESTS", "false")
	c := gcsstore.NewClient(bucket, prefix)
	c.BaseURL = srv.URL
	c.ChunkSize = 256 * 1024
	c.Concurrency = 4
	c.DownloadConcurrency = 4
	c.RequireSignedManifests = false
	return c, st
}

func seedAgentCommittedSnapshot(t *testing.T, client *gcsstore.Client, ns, snapID, containerName string, payloadBytes int) {
	t.Helper()
	ctx := context.Background()
	tmp := t.TempDir()
	dir, err := nsmount.ResolveArtifactPath(tmp, snapID, containerName)
	if err != nil {
		t.Fatal(err)
	}
	if err := os.MkdirAll(filepath.Join(dir, "checkpoint"), 0o755); err != nil {
		t.Fatal(err)
	}
	manifestYAML := fmt.Sprintf("artifact:\n  contentUID: %s\n  containerName: %s\nk8s:\n  podName: trainer-0\n", snapID, containerName)
	if err := os.WriteFile(filepath.Join(dir, "manifest.yaml"), []byte(manifestYAML), 0o644); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(dir, "pstree.img"), []byte("pstree-stub"), 0o644); err != nil {
		t.Fatal(err)
	}
	if payloadBytes <= 0 {
		payloadBytes = 1024
	}
	payload := make([]byte, payloadBytes)
	for i := range payload {
		payload[i] = byte((i*17 + 3) & 0xff)
	}
	if err := os.WriteFile(filepath.Join(dir, "checkpoint", "pages-1.img"), payload, 0o644); err != nil {
		t.Fatal(err)
	}
	sess, err := client.WithNamespace(ns).StartPipelinedUpload(ctx, tmp, snapID, containerName, logr.Discard())
	if err != nil {
		t.Fatalf("StartPipelinedUpload(%s): %v", snapID, err)
	}
	if _, err := sess.Finish(ctx); err != nil {
		t.Fatalf("Finish(%s): %v", snapID, err)
	}
}

func (s *fakeAgentGCSServer) getDeleteCalls() int {
	s.mu.RLock()
	defer s.mu.RUnlock()
	return s.deleteCalls
}

func (s *fakeAgentGCSServer) hasSnapshotIndex(bucket, snapID, containerName string) bool {
	s.mu.RLock()
	defer s.mu.RUnlock()
	wantSuffix := "/" + snapID + "/" + containerName + "/gcs-index.json"
	for k := range s.buckets[bucket] {
		if strings.HasSuffix(k, wantSuffix) || k == snapID+"/"+containerName+"/gcs-index.json" {
			return true
		}
	}
	return false
}

type configurableTestRuntime struct {
	fakeTestRuntime
	resolveIDFn func(ctx context.Context, podName, podNS, ctrName string) (string, error)
}

func (r *configurableTestRuntime) ResolveContainerIDByPod(ctx context.Context, podName, podNS, ctrName string) (string, error) {
	if r.resolveIDFn != nil {
		return r.resolveIDFn(ctx, podName, podNS, ctrName)
	}
	return r.fakeTestRuntime.ResolveContainerIDByPod(ctx, podName, podNS, ctrName)
}

func TestRestoreRetryFallbackNeverDeletesSnapshots(t *testing.T) {
	ctx := context.Background()
	origBackoff := restoreBackoffSleepFn
	origSlotSleep := restoreSlotPollSleepFn
	origRestoreExec := restoreExecutorFn
	origMeminfo := hostProcMeminfoPath
	origStatfs := statfsAvailBytesFn
	defer func() {
		restoreBackoffSleepFn = origBackoff
		restoreSlotPollSleepFn = origSlotSleep
		restoreExecutorFn = origRestoreExec
		hostProcMeminfoPath = origMeminfo
		statfsAvailBytesFn = origStatfs
	}()
	hostProcMeminfoPath = filepath.Join(t.TempDir(), "nonexistent-meminfo")
	statfsAvailBytesFn = func(string) (int64, bool) { return 64 * 1024 * 1024 * 1024, true }

	var recordedEvents []string
	var recordedBackoffs []time.Duration
	var eventsMu sync.Mutex
	recordEv := func(ev string) {
		eventsMu.Lock()
		recordedEvents = append(recordedEvents, ev)
		eventsMu.Unlock()
	}

	restoreBackoffSleepFn = func(_ context.Context, d time.Duration) error {
		eventsMu.Lock()
		recordedBackoffs = append(recordedBackoffs, d)
		recordedEvents = append(recordedEvents, fmt.Sprintf("backoff:%s", d))
		eventsMu.Unlock()
		return nil
	}
	restoreSlotPollSleepFn = func(_ context.Context, d time.Duration) error {
		recordEv(fmt.Sprintf("slot_wait:%s", d))
		return nil
	}

	gcsClient, gcsSrv := newFakeAgentGCS(t, "test-bkt", "hibernaut")
	snapN := workload.FormatShardedSnapshotID("trainer-pod", time.Unix(1790100200, 0))
	snapPrev := workload.FormatShardedSnapshotID("trainer-pod", time.Unix(1790100100, 0))
	seedAgentCommittedSnapshot(t, gcsClient, "default", snapN, "trainer", 2048)
	seedAgentCommittedSnapshot(t, gcsClient, "default", snapPrev, "trainer", 2048)

	var slotAcquireCalls atomic.Int32
	var slotReleaseCalls atomic.Int32
	ctrlSrv := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		body, _ := io.ReadAll(r.Body)
		var slotReq workload.RestoreSlotRequest
		_ = json.Unmarshal(body, &slotReq)
		w.Header().Set("Content-Type", "application/json")
		switch slotReq.Action {
		case workload.ActionAcquireRestoreSlot:
			c := slotAcquireCalls.Add(1)
			if c == 1 {
				_ = json.NewEncoder(w).Encode(workload.RestoreSlotResponse{
					AgentActionResponse: internalauth.AgentActionResponse{OK: true},
					Granted:             false,
					WaveActive:          true,
					RetryAfterMs:        50,
				})
				return
			}
			_ = json.NewEncoder(w).Encode(workload.RestoreSlotResponse{
				AgentActionResponse: internalauth.AgentActionResponse{OK: true},
				Granted:             true,
			})
			return
		case workload.ActionReleaseRestoreSlot:
			slotReleaseCalls.Add(1)
			recordEv("release_slot")
			_ = json.NewEncoder(w).Encode(workload.RestoreSlotResponse{
				AgentActionResponse: internalauth.AgentActionResponse{OK: true},
			})
			return
		case internalauth.ActionDisownAndDeletePod:
			recordEv("disown_and_delete")
		}
		_ = json.NewEncoder(w).Encode(internalauth.AgentActionResponse{OK: true})
	}))
	defer ctrlSrv.Close()

	tokFile := filepath.Join(t.TempDir(), "token")
	_ = os.WriteFile(tokFile, []byte("ksa-jwt\n"), 0o600)

	sm := &unstructured.Unstructured{
		Object: map[string]interface{}{
			"apiVersion": "hibernaut.gke.io/v1alpha1",
			"kind":       "Hibernaut",
			"metadata": map[string]interface{}{
				"name":      "train-job",
				"namespace": "default",
				"ownerReferences": []interface{}{
					map[string]interface{}{
						"apiVersion": "batch/v1",
						"kind":       "Job",
						"name":       "train-job",
						"uid":        "uid-train-job",
						"controller": true,
					},
				},
			},
			"spec": map[string]interface{}{
				"workloadKind":   "Job",
				"workloadName":   "train-job",
				"logicalKey":     "default/train-job",
				"fallbackPolicy": workload.FallbackColdRestart,
			},
			"status": map[string]interface{}{
				"phase":                  "Migrating",
				"lastSnapshotID":         snapN,
				"snapshotBucket":         "test-bkt",
				"previousSnapshotID":     snapPrev,
				"previousSnapshotBucket": "test-bkt",
				"containerName":          "trainer",
			},
		},
	}
	scheme := runtime.NewScheme()
	dynClient := dynamicfake.NewSimpleDynamicClientWithCustomListKinds(scheme, map[schema.GroupVersionResource]string{
		hibernautGVR: "HibernautList",
	}, sm)
	dynClient.PrependReactor("update", "hibernauts", func(action k8stesting.Action) (bool, runtime.Object, error) {
		upd := action.(k8stesting.UpdateAction).GetObject().(*unstructured.Unstructured)
		ph, _, _ := unstructured.NestedString(upd.Object, "status", "phase")
		if ph == "Migrating" || ph == "Migrating (ColdRestart)" {
			recordEv("status:" + ph)
		}
		return false, nil, nil
	})

	makePod := func(name, uid, node, restoreID string) *corev1.Pod {
		return &corev1.Pod{
			ObjectMeta: metav1.ObjectMeta{
				Name:      name,
				Namespace: "default",
				UID:       k8stypes.UID(uid),
				Labels: map[string]string{
					workload.LabelEnabled:          "true",
					"batch.kubernetes.io/job-name": "train-job",
				},
				OwnerReferences: []metav1.OwnerReference{{
					APIVersion: "batch/v1",
					Kind:       "Job",
					Name:       "train-job",
					UID:        "uid-train-job",
					Controller: ptr.To(true), BlockOwnerDeletion: ptr.To(true),
				}},
				Annotations: map[string]string{
					annMigrationName:                  "train-job",
					annRestoreFrom:                    restoreID,
					workload.AnnotationFallbackPolicy: workload.FallbackColdRestart,
				},
			},
			Spec: corev1.PodSpec{
				NodeName: node,
				Containers: []corev1.Container{
					{
						Name:  "trainer",
						Image: "pytorch:2.5.1",
						Resources: corev1.ResourceRequirements{
							Limits: corev1.ResourceList{"nvidia.com/gpu": resource.MustParse("8")},
						},
					},
				},
			},
		}
	}

	trainJob := &batchv1.Job{
		ObjectMeta: metav1.ObjectMeta{Name: "train-job", Namespace: "default", UID: "uid-train-job"},
	}
	pod1 := makePod("train-job-1", "uid-r1", "node-1", snapN)
	k8sClient := k8sfake.NewSimpleClientset(trainJob, pod1)
	agent := &HibernautAgent{
		cfg:                        &types.AgentConfig{NodeName: "node-1", Storage: types.StorageSpec{BasePath: t.TempDir()}},
		rt:                         &fakeTestRuntime{pid: 5100},
		mounter:                    &fakeTestRestoreMounter{},
		clientset:                  k8sClient,
		dynClient:                  dynClient,
		gcsClient:                  gcsClient,
		localBucket:                "test-bkt",
		controllerServiceURL:       ctrlSrv.URL,
		saTokenPath:                tokFile,
		customControllerHTTPClient: ctrlSrv.Client(),
		log:                        logr.Discard(),
	}

	// Attempt 1 on N (transient CRIU error on node-1) regional slot wait/release.
	restoreExecutorFn = func(context.Context, snapshotruntime.Runtime, logr.Logger, executor.RestoreRequest, executor.RestoreMounter) (executor.RestoreResult, error) {
		return executor.RestoreResult{}, fmt.Errorf("criu restore exited 1: transient pid collision")
	}
	agent.restorePodOnce(ctx, pod1, snapN)

	if slotAcquireCalls.Load() < 2 || slotReleaseCalls.Load() == 0 {
		t.Fatalf("expected restore slot queue+acquire (>=2 calls) and release (>=1), got acquire=%d release=%d", slotAcquireCalls.Load(), slotReleaseCalls.Load())
	}
	curSM, _ := dynClient.Resource(hibernautGVR).Namespace("default").Get(ctx, "train-job", metav1.GetOptions{})
	att1, _, _ := unstructured.NestedInt64(curSM.Object, "status", "restoreAttempts")
	failedNodes1, _, _ := unstructured.NestedStringSlice(curSM.Object, "status", "failedRestoreNodes")
	failTime1, _, _ := unstructured.NestedString(curSM.Object, "status", "lastRestoreFailureTime")
	if att1 != 1 || len(failedNodes1) != 1 || failedNodes1[0] != "node-1" || failTime1 == "" {
		t.Fatalf("unexpected status after attempt 1 on N: attempts=%d failedNodes=%v failTime=%q", att1, failedNodes1, failTime1)
	}
	// Verify Hibernaut status update and backoff happened BEFORE disown_and_delete!
	eventsMu.Lock()
	evSnapshot1 := strings.Join(recordedEvents, ",")
	recordedEvents = nil
	eventsMu.Unlock()
	idxStatus := strings.Index(evSnapshot1, "status:Migrating")
	idxBackoff := strings.Index(evSnapshot1, "backoff:2s")
	idxDisown := strings.Index(evSnapshot1, "disown_and_delete")
	if idxStatus < 0 || idxBackoff < idxStatus || idxDisown < idxBackoff {
		t.Fatalf("ordering violation (want status -> backoff:2s -> disown_and_delete): %s", evSnapshot1)
	}

	// Attempt 2 on N (deterministic hardware incompatibility on node-bad-gpu) -> exhausts N (2/2) and falls back to N-1!
	agent.cfg.NodeName = "node-bad-gpu"
	pod2 := makePod("train-job-2", "uid-r2", "node-bad-gpu", snapN)
	mismatches := compat.Compare(compat.GateInspect, compat.Environment{DriverVersion: "570.124"}, compat.Environment{DriverVersion: "550.90"})
	incompatErr := compat.NewIncompatibleError(compat.GateInspect, mismatches)
	agent.handleRestoreAttemptFailure(ctx, pod2, "ctr-2", snapN, "trainer", "120ms", incompatErr, false, false, true)

	curSM, _ = dynClient.Resource(hibernautGVR).Namespace("default").Get(ctx, "train-job", metav1.GetOptions{})
	targetSnap, _, _ := unstructured.NestedString(curSM.Object, "status", "restoreTargetSnapshotID")
	attAfterFallback, _, _ := unstructured.NestedInt64(curSM.Object, "status", "restoreAttempts")
	incompatNodes, _, _ := unstructured.NestedStringSlice(curSM.Object, "status", "incompatibleRestoreNodes")
	if targetSnap != snapPrev || attAfterFallback != 0 {
		t.Fatalf("expected fallback to N-1 (%s) with restoreAttempts=0, got target=%q attempts=%d", snapPrev, targetSnap, attAfterFallback)
	}
	if len(incompatNodes) != 1 || incompatNodes[0] != "node-bad-gpu" {
		t.Fatalf("expected incompatibleRestoreNodes=[node-bad-gpu], got %v", incompatNodes)
	}

	// Attempt 1 on N-1 via <60s post-restore container exit crash!
	agent.cfg.NodeName = "node-3"
	pod3 := makePod("train-job-3", "uid-r3", "node-3", snapPrev)
	agent.mu.Lock()
	agent.resumedAt = map[string]time.Time{"uid-r3": time.Now().Add(-5 * time.Second)}
	agent.mu.Unlock()
	agent.handleRestoredPodContainerExit(ctx, pod3, snapPrev, 139, "Error", false)

	curSM, _ = dynClient.Resource(hibernautGVR).Namespace("default").Get(ctx, "train-job", metav1.GetOptions{})
	attPrev1, _, _ := unstructured.NestedInt64(curSM.Object, "status", "restoreAttempts")
	if attPrev1 != 1 {
		t.Fatalf("expected <60s post-restore crash on N-1 to count as attempt 1, got %d", attPrev1)
	}

	// Attempt 2 on N-1 fails -> exhausts N-1 (2/2) and transitions to Migrating (ColdRestart) with exhaustedSnapshotID=snapN
	// while preserving BOTH lastSnapshotID (N) and previousSnapshotID (N-1) on Hibernaut.status and in GCS!
	agent.cfg.NodeName = "node-4"
	pod4 := makePod("train-job-4", "uid-r4", "node-4", snapPrev)
	agent.handleRestoreAttemptFailure(ctx, pod4, "ctr-4", snapPrev, "trainer", "300ms", fmt.Errorf("cuda restore failed"), false, false, true)

	curSM, _ = dynClient.Resource(hibernautGVR).Namespace("default").Get(ctx, "train-job", metav1.GetOptions{})
	finalPhase, _, _ := unstructured.NestedString(curSM.Object, "status", "phase")
	finalLast, _, _ := unstructured.NestedString(curSM.Object, "status", "lastSnapshotID")
	finalPrev, _, _ := unstructured.NestedString(curSM.Object, "status", "previousSnapshotID")
	finalExhausted, _, _ := unstructured.NestedString(curSM.Object, "status", "exhaustedSnapshotID")
	finalTarget, _, _ := unstructured.NestedString(curSM.Object, "status", "restoreTargetSnapshotID")
	finalIncompat, _, _ := unstructured.NestedStringSlice(curSM.Object, "status", "incompatibleRestoreNodes")
	coldCount, _, _ := unstructured.NestedInt64(curSM.Object, "status", "coldRestartCount")

	if finalPhase != "Migrating (ColdRestart)" || coldCount != 1 {
		t.Fatalf("expected Migrating (ColdRestart) with coldRestartCount=1, got phase=%q coldCount=%d", finalPhase, coldCount)
	}
	if finalLast != snapN || finalPrev != snapPrev || finalExhausted != snapN || finalTarget != "" {
		t.Fatalf("expected N (%s) and N-1 (%s) preserved with exhaustedSnapshotID=%s, got last=%q prev=%q exhausted=%q target=%q",
			snapN, snapPrev, snapN, finalLast, finalPrev, finalExhausted, finalTarget)
	}
	if len(finalIncompat) != 0 {
		t.Fatalf("expected incompatibleRestoreNodes cleared on ColdRestart transition, got %v", finalIncompat)
	}
	if gcsSrv.getDeleteCalls() != 0 {
		t.Fatalf("CRITICAL agent issued %d GCS DELETE requests during restore failures (must be 0)", gcsSrv.getDeleteCalls())
	}
	if !gcsSrv.hasSnapshotIndex("test-bkt", snapN, "trainer") || !gcsSrv.hasSnapshotIndex("test-bkt", snapPrev, "trainer") {
		t.Fatalf("CRITICAL committed snapshots N or N-1 missing from GCS after restore failures")
	}
	ws, wsErr := gcsClient.LoadWorkloadState(ctx, "default/train-job")
	if wsErr != nil || ws == nil || ws.LastSnapshotID != snapN || ws.PreviousSnapshotID != snapPrev {
		t.Fatalf("expected GCS WorkloadState to retain LastSnapshotID=%s and PreviousSnapshotID=%s, got %+v (err=%v)", snapN, snapPrev, ws, wsErr)
	}
}

func TestPreflightAndDynamicMemcgElevation(t *testing.T) {
	ctx := context.Background()
	origCheckpointFn := checkpointExecutorFn
	origMeminfo := hostProcMeminfoPath
	origStatfs := statfsAvailBytesFn
	origCgRoot := hostCgroupRootPath
	origResolveCg := resolveCgroupRootFromHostPIDFn
	origWriteCg := writeCgroupMemoryMaxFn
	origSigkill := sigkillHostPIDFn
	defer func() {
		checkpointExecutorFn = origCheckpointFn
		hostProcMeminfoPath = origMeminfo
		statfsAvailBytesFn = origStatfs
		hostCgroupRootPath = origCgRoot
		resolveCgroupRootFromHostPIDFn = origResolveCg
		writeCgroupMemoryMaxFn = origWriteCg
		sigkillHostPIDFn = origSigkill
	}()

	t.Run("preflight rejects capture when host MemAvailable or /checkpoints statfs is below floor", func(t *testing.T) {
		memFile := filepath.Join(t.TempDir(), "meminfo")
		// 2048 MiB MemAvailable (< 4096 MiB default floor).
		_ = os.WriteFile(memFile, []byte("MemTotal:       65536000 kB\nMemAvailable:    2097152 kB\n"), 0o644)
		hostProcMeminfoPath = memFile
		statfsAvailBytesFn = func(string) (int64, bool) { return 32 * 1024 * 1024 * 1024, true }

		agent := &HibernautAgent{
			cfg:                 &types.AgentConfig{NodeName: "node-1", Storage: types.StorageSpec{BasePath: t.TempDir()}},
			log:                 logr.Discard(),
			loggedTightHeadroom: make(map[string]bool),
		}
		pod := &corev1.Pod{ObjectMeta: metav1.ObjectMeta{Name: "p1", Namespace: "default", UID: "u1"}}
		if err := agent.checkCapturePreflightHeadroom(pod); err == nil || !strings.Contains(err.Error(), "MemAvailable") {
			t.Fatalf("expected MemAvailable preflight failure, got %v", err)
		}

		// Plenty of MemAvailable (64 GiB), but /checkpoints statfs has only 1 GiB (< 4 GiB floor).
		_ = os.WriteFile(memFile, []byte("MemTotal:       131072000 kB\nMemAvailable:   67108864 kB\n"), 0o644)
		statfsAvailBytesFn = func(string) (int64, bool) { return 1024 * 1024 * 1024, true }
		if err := agent.checkCapturePreflightHeadroom(pod); err == nil || !strings.Contains(err.Error(), "staging filesystem space") {
			t.Fatalf("expected /checkpoints statfs preflight failure, got %v", err)
		}
	})

	t.Run("elevates Pod slice FIRST, container scope SECOND, caps at hostMemAvail-16GiB, never lowers max, and kills+cleans BEFORE restoring on failure", func(t *testing.T) {
		const giB = int64(1024 * 1024 * 1024)
		memFile := filepath.Join(t.TempDir(), "meminfo")
		// Host MemAvailable = 56 GiB -> availHeadroom = 56 - 16 = 40 GiB (< 80 GiB per-GPU cap).
		_ = os.WriteFile(memFile, []byte(fmt.Sprintf("MemTotal: %d kB\nMemAvailable: %d kB\n", 128*1024*1024, 56*1024*1024)), 0o644)
		hostProcMeminfoPath = memFile
		statfsAvailBytesFn = func(string) (int64, bool) { return 64 * giB, true }

		cgBase := t.TempDir()
		hostCgroupRootPath = cgBase
		podRel := "kubepods.slice/kubepods-pod1234.slice"
		ctrRel := podRel + "/cri-containerd-trainer.scope"
		podDir := filepath.Join(cgBase, podRel)
		ctrDir := filepath.Join(cgBase, ctrRel)
		if err := os.MkdirAll(ctrDir, 0o755); err != nil {
			t.Fatal(err)
		}

		origLim := strconv.FormatInt(64*giB, 10)
		curUsage := 50 * giB
		_ = os.WriteFile(filepath.Join(podDir, "memory.max"), []byte(origLim+"\n"), 0o644)
		_ = os.WriteFile(filepath.Join(podDir, "memory.current"), []byte(strconv.FormatInt(curUsage, 10)+"\n"), 0o644)
		_ = os.WriteFile(filepath.Join(ctrDir, "memory.max"), []byte(origLim+"\n"), 0o644)
		_ = os.WriteFile(filepath.Join(ctrDir, "memory.current"), []byte(strconv.FormatInt(curUsage, 10)+"\n"), 0o644)
		_ = os.WriteFile(filepath.Join(ctrDir, "cgroup.freeze"), []byte("0\n"), 0o644)

		resolveCgroupRootFromHostPIDFn = func(pid int) (string, error) {
			return ctrRel, nil
		}

		var seq []string
		stagedFile := filepath.Join(t.TempDir(), "staged-cuda", "pages-1.img")
		writeCgroupMemoryMaxFn = func(path string, content []byte) error {
			val := strings.TrimSpace(string(content))
			role := "ctr"
			if filepath.Clean(filepath.Dir(path)) == filepath.Clean(podDir) {
				role = "pod"
			}
			// When restoring original limit after failure, verify staged file was ALREADY deleted!
			if val == origLim {
				if _, statErr := os.Stat(stagedFile); !os.IsNotExist(statErr) {
					t.Errorf("safety violation: restored %s memory.max before staged tmpfs file was removed", role)
				}
			}
			seq = append(seq, fmt.Sprintf("memcg:%s=%s", role, val))
			return os.WriteFile(path, content, 0o644)
		}
		sigkillHostPIDFn = func(pid int) error {
			seq = append(seq, fmt.Sprintf("sigkill:%d", pid))
			return nil
		}

		checkpointExecutorFn = func(_ context.Context, _ snapshotruntime.Runtime, _ logr.Logger, req executor.CheckpointRequest, _ *types.AgentConfig) error {
			_ = os.MkdirAll(filepath.Dir(stagedFile), 0o755)
			_ = os.WriteFile(stagedFile, []byte("evacuated-vram"), 0o644)
			if req.OnStagingDirReady != nil {
				req.OnStagingDirReady(filepath.Dir(stagedFile))
			}
			seq = append(seq, "checkpoint_exec_fail")
			return fmt.Errorf("simulated mid-evacuation failure")
		}

		job := &batchv1.Job{
			ObjectMeta: metav1.ObjectMeta{Name: "memcg-job", Namespace: "default", UID: "uid-memcg-job", Labels: map[string]string{workload.LabelEnabled: "true"}},
			Spec:       batchv1.JobSpec{Suspend: ptr.To(true)},
		}
		pod := &corev1.Pod{
			ObjectMeta: metav1.ObjectMeta{
				Name:      "memcg-job-0",
				Namespace: "default",
				UID:       "uid-memcg-pod",
				Labels: map[string]string{
					workload.LabelEnabled:          "true",
					"batch.kubernetes.io/job-name": "memcg-job",
				},
				OwnerReferences: []metav1.OwnerReference{{
					APIVersion: "batch/v1",
					Kind:       "Job",
					Name:       "memcg-job",
					UID:        "uid-memcg-job",
					Controller: ptr.To(true), BlockOwnerDeletion: ptr.To(true),
				}},
				Annotations: map[string]string{
					annMigrationName:                  "memcg-job",
					workload.AnnotationFallbackPolicy: workload.FallbackFail,
				},
			},
			Spec: corev1.PodSpec{
				NodeName: "node-1",
				Containers: []corev1.Container{
					{
						Name:  "trainer",
						Image: "pytorch:2.5.1",
						Resources: corev1.ResourceRequirements{
							Limits: corev1.ResourceList{"nvidia.com/gpu": resource.MustParse("1")},
						},
					},
				},
			},
			Status: corev1.PodStatus{
				ContainerStatuses: []corev1.ContainerStatus{{Name: "trainer", ContainerID: "containerd://ctr-memcg-1"}},
			},
		}
		sm := &unstructured.Unstructured{
			Object: map[string]interface{}{
				"apiVersion": "hibernaut.gke.io/v1alpha1",
				"kind":       "Hibernaut",
				"metadata":   map[string]interface{}{"name": "memcg-job", "namespace": "default"},
				"status":     map[string]interface{}{"phase": "Running"},
			},
		}
		dynClient := dynamicfake.NewSimpleDynamicClientWithCustomListKinds(runtime.NewScheme(), map[schema.GroupVersionResource]string{
			hibernautGVR: "HibernautList",
		}, sm)
		rt := &fakeTestRuntime{
			pid: 9901,
			onTerminate: func(cid string) error {
				seq = append(seq, "terminate:"+cid)
				return nil
			},
		}
		agent := &HibernautAgent{
			cfg:                    &types.AgentConfig{NodeName: "node-1", Storage: types.StorageSpec{BasePath: t.TempDir()}},
			rt:                     rt,
			clientset:              k8sfake.NewSimpleClientset(job, pod),
			dynClient:              dynClient,
			log:                    logr.Discard(),
			activeCaptures:         make(map[string]chan struct{}),
			activeCaptureSnapshots: make(map[string]int),
			capturedPods:           make(map[string]bool),
			loggedTightHeadroom:    make(map[string]bool),
		}

		agent.capturePodOnce(ctx, pod, "prestop")

		// Expected elevated ceiling: curUsage (50 GiB) + min(80 GiB, 56 GiB - 16 GiB) = 90 GiB.
		wantElevated := strconv.FormatInt(90*giB, 10)
		wantSeq := strings.Join([]string{
			"memcg:pod=" + wantElevated,
			"memcg:ctr=" + wantElevated,
			"checkpoint_exec_fail",
			"terminate:ctr-memcg-1",
			"sigkill:9901",
			"memcg:ctr=" + origLim,
			"memcg:pod=" + origLim,
		}, ",")
		if gotSeq := strings.Join(seq, ","); gotSeq != wantSeq {
			t.Fatalf("unexpected memcg sequence:\n got: %s\nwant: %s", gotSeq, wantSeq)
		}

		// Verify "max" and already-higher limits (200 GiB > 90 GiB) are NEVER lowered.
		seq = nil
		_ = os.WriteFile(filepath.Join(podDir, "memory.max"), []byte("max\n"), 0o644)
		_ = os.WriteFile(filepath.Join(ctrDir, "memory.max"), []byte(strconv.FormatInt(200*giB, 10)+"\n"), 0o644)
		entries := agent.elevateMemcgForEvacuation(ctx, pod, "ctr-memcg-1")
		if len(entries) != 0 || len(seq) != 0 {
			t.Fatalf("expected 'max' and higher memory.max limits never to be lowered, got entries=%+v seq=%v", entries, seq)
		}
	})

	t.Run("elevates up to 192 GiB per GPU, elevates finite memory.high, and partitions headroom across concurrent captures", func(t *testing.T) {
		const giB = int64(1024 * 1024 * 1024)
		memFile := filepath.Join(t.TempDir(), "meminfo")
		// Host MemAvailable = 266 GiB -> availHeadroom = 266 - 16 = 250 GiB.
		// Pod 1 (1 GPU) reserves min(192 GiB, 250 GiB) = 192 GiB; Pod 2 (1 GPU) gets remaining 58 GiB!
		_ = os.WriteFile(memFile, []byte(fmt.Sprintf("MemTotal: %d kB\nMemAvailable: %d kB\n", 512*1024*1024, 266*1024*1024)), 0o644)
		hostProcMeminfoPath = memFile
		writeCgroupMemoryMaxFn = func(path string, content []byte) error {
			return os.WriteFile(path, content, 0o644)
		}

		cgBase := t.TempDir()
		hostCgroupRootPath = cgBase
		pod1Rel := "kubepods.slice/kubepods-podA.slice"
		ctr1Rel := pod1Rel + "/cri-containerd-a.scope"
		pod2Rel := "kubepods.slice/kubepods-podB.slice"
		ctr2Rel := pod2Rel + "/cri-containerd-b.scope"
		if err := os.MkdirAll(filepath.Join(cgBase, ctr1Rel), 0o755); err != nil {
			t.Fatal(err)
		}
		if err := os.MkdirAll(filepath.Join(cgBase, ctr2Rel), 0o755); err != nil {
			t.Fatal(err)
		}
		seedCg := func(podRel, ctrRel string, curGiB, maxGiB, highGiB int64) {
			for _, rel := range []string{podRel, ctrRel} {
				dir := filepath.Join(cgBase, rel)
				_ = os.WriteFile(filepath.Join(dir, "memory.current"), []byte(strconv.FormatInt(curGiB*giB, 10)+"\n"), 0o644)
				_ = os.WriteFile(filepath.Join(dir, "memory.max"), []byte(strconv.FormatInt(maxGiB*giB, 10)+"\n"), 0o644)
				_ = os.WriteFile(filepath.Join(dir, "memory.high"), []byte(strconv.FormatInt(highGiB*giB, 10)+"\n"), 0o644)
			}
		}
		seedCg(pod1Rel, ctr1Rel, 50, 64, 60)
		seedCg(pod2Rel, ctr2Rel, 40, 64, 60)

		currentRel := ctr1Rel
		resolveCgroupRootFromHostPIDFn = func(pid int) (string, error) {
			return currentRel, nil
		}
		podSpec := func(name string) *corev1.Pod {
			return &corev1.Pod{
				ObjectMeta: metav1.ObjectMeta{Name: name, Namespace: "default"},
				Spec: corev1.PodSpec{
					Containers: []corev1.Container{{
						Name: "trainer",
						Resources: corev1.ResourceRequirements{
							Limits: corev1.ResourceList{"nvidia.com/gpu": resource.MustParse("1")},
						},
					}},
				},
			}
		}

		agent := &HibernautAgent{
			rt:  &fakeTestRuntime{pid: 9910},
			log: logr.Discard(),
		}

		entries1 := agent.elevateMemcgForEvacuation(ctx, podSpec("pod-a"), "ctr-a")
		if len(entries1) != 4 {
			t.Fatalf("expected 4 elevated entries (pod+ctr memory.max+memory.high), got %d", len(entries1))
		}
		// Pod 1 target = 50 GiB + 192 GiB = 242 GiB.
		wantPod1 := strconv.FormatInt(242*giB, 10)
		for _, p := range []string{
			filepath.Join(cgBase, pod1Rel, "memory.max"),
			filepath.Join(cgBase, pod1Rel, "memory.high"),
			filepath.Join(cgBase, ctr1Rel, "memory.max"),
			filepath.Join(cgBase, ctr1Rel, "memory.high"),
		} {
			got, _ := os.ReadFile(p)
			if strings.TrimSpace(string(got)) != wantPod1 {
				t.Fatalf("path %s = %q, want %s", p, strings.TrimSpace(string(got)), wantPod1)
			}
		}

		// Concurrent Pod 2 sees remaining headroom = 250 - 192 = 58 GiB -> target = 40 + 58 = 98 GiB.
		currentRel = ctr2Rel
		entries2 := agent.elevateMemcgForEvacuation(ctx, podSpec("pod-b"), "ctr-b")
		if len(entries2) != 4 {
			t.Fatalf("expected 4 elevated entries for concurrent pod-b, got %d", len(entries2))
		}
		wantPod2 := strconv.FormatInt(98*giB, 10)
		gotCtr2Max, _ := os.ReadFile(filepath.Join(cgBase, ctr2Rel, "memory.max"))
		if strings.TrimSpace(string(gotCtr2Max)) != wantPod2 {
			t.Fatalf("concurrent pod-b ctr memory.max = %q, want %s", strings.TrimSpace(string(gotCtr2Max)), wantPod2)
		}

		// Restoring Pod 1 and Pod 2 releases all reserved bytes and restores original memory.max / memory.high.
		agent.restoreMemcgLimits(podSpec("pod-a"), entries1)
		agent.restoreMemcgLimits(podSpec("pod-b"), entries2)
		if agent.memcgReservedBytes != 0 {
			t.Fatalf("expected memcgReservedBytes=0 after restoreMemcgLimits, got %d", agent.memcgReservedBytes)
		}
		gotCtr1High, _ := os.ReadFile(filepath.Join(cgBase, ctr1Rel, "memory.high"))
		if strings.TrimSpace(string(gotCtr1High)) != strconv.FormatInt(60*giB, 10) {
			t.Fatalf("restored ctr1 memory.high = %q, want 60 GiB", strings.TrimSpace(string(gotCtr1High)))
		}
	})
}

func TestDeadlinesUnlatchAndActiveRestoreLease(t *testing.T) {
	ctx := context.Background()

	t.Run("computeCaptureTimeout enforces 110s Spot deadline vs graceful terminationGrace-10s", func(t *testing.T) {
		cfgTimeout := 300
		agent := &HibernautAgent{
			cfg: &types.AgentConfig{
				Checkpoint: types.CheckpointSpec{CheckpointTimeoutSeconds: &cfgTimeout},
			},
		}
		pod := &corev1.Pod{
			Spec: corev1.PodSpec{TerminationGracePeriodSeconds: ptr.To(int64(180))},
		}
		spotDur := agent.computeCaptureTimeout(pod, captureIntent{preemptedNode: "spot-node-1"}, "GCESpotPreemption")
		if spotDur != 110*time.Second {
			t.Fatalf("expected 110s Spot capture budget, got %s", spotDur)
		}
		gracefulDur := agent.computeCaptureTimeout(pod, captureIntent{isKueueSuspend: true}, "prestop")
		if gracefulDur != 170*time.Second {
			t.Fatalf("expected min(300s, 180s-10s)=170s graceful capture budget, got %s", gracefulDur)
		}
	})

	t.Run("computeRestoreDownloadTimeout extends timeout when HIBERNAUT_DOWNLOAD_MIN_MBPS floor requires more time", func(t *testing.T) {
		t.Setenv("HIBERNAUT_RESTORE_TIMEOUT_SECONDS", "60")
		t.Setenv("HIBERNAUT_DOWNLOAD_MIN_MBPS", "1") // 1 MiB/s floor -> 100 MiB needs 100s + 15s = 115s > 60s
		gcsClient, _ := newFakeAgentGCS(t, "test-bkt", "hibernaut")
		snapBig := workload.FormatShardedSnapshotID("big-pod", time.Unix(1790200000, 0))
		// Seed 4 MiB snapshot and set HIBERNAUT_RESTORE_TIMEOUT_SECONDS=5, HIBERNAUT_DOWNLOAD_MIN_MBPS=0.2 (4/0.2 + 15 = 35s > 5s).
		t.Setenv("HIBERNAUT_RESTORE_TIMEOUT_SECONDS", "5")
		t.Setenv("HIBERNAUT_DOWNLOAD_MIN_MBPS", "0.2")
		seedAgentCommittedSnapshot(t, gcsClient, "default", snapBig, "trainer", 4*1024*1024)

		agent := &HibernautAgent{
			cfg:         &types.AgentConfig{Restore: types.RestoreSpec{RestoreTimeoutSeconds: 5}},
			gcsClient:   gcsClient,
			localBucket: "test-bkt",
			log:         logr.Discard(),
		}
		pod := &corev1.Pod{ObjectMeta: metav1.ObjectMeta{Name: "big-pod", Namespace: "default"}}
		got := agent.computeRestoreDownloadTimeout(ctx, pod, "test-bkt", snapBig, "trainer")
		if got < 34*time.Second {
			t.Fatalf("expected download timeout extended above 34s by HIBERNAUT_DOWNLOAD_MIN_MBPS floor, got %s", got)
		}
	})

	t.Run("transient pre-restore exit and container poll timeout unlatch restoredPods[uid] and clear activeRestoreSnapshotID", func(t *testing.T) {
		origPollTimeout := restoreContainerPollTimeout
		origPollInterval := restoreContainerPollInterval
		origRestoreExec := restoreExecutorFn
		origWriteSentinel := writeControlSentinelFn
		origMeminfo := hostProcMeminfoPath
		origStatfs := statfsAvailBytesFn
		defer func() {
			restoreContainerPollTimeout = origPollTimeout
			restoreContainerPollInterval = origPollInterval
			restoreExecutorFn = origRestoreExec
			writeControlSentinelFn = origWriteSentinel
			hostProcMeminfoPath = origMeminfo
			statfsAvailBytesFn = origStatfs
		}()
		restoreContainerPollTimeout = 40 * time.Millisecond
		restoreContainerPollInterval = 10 * time.Millisecond
		writeControlSentinelFn = func(int, string, []byte) error { return nil }
		hostProcMeminfoPath = filepath.Join(t.TempDir(), "nonexistent-meminfo")
		statfsAvailBytesFn = func(string) (int64, bool) { return 64 * 1024 * 1024 * 1024, true }

		gcsClient, _ := newFakeAgentGCS(t, "test-bkt", "hibernaut")
		snapID := workload.FormatShardedSnapshotID("unlatch-pod", time.Unix(1790210000, 0))
		seedAgentCommittedSnapshot(t, gcsClient, "default", snapID, "trainer", 1024)

		unlatchJob := &batchv1.Job{
			ObjectMeta: metav1.ObjectMeta{Name: "unlatch-job", Namespace: "default", UID: "uid-unlatch-job"},
		}
		pod := &corev1.Pod{
			ObjectMeta: metav1.ObjectMeta{
				Name:      "unlatch-pod-0",
				Namespace: "default",
				UID:       "uid-unlatch-0",
				Labels: map[string]string{
					workload.LabelEnabled:          "true",
					"batch.kubernetes.io/job-name": "unlatch-job",
				},
				OwnerReferences: []metav1.OwnerReference{{
					APIVersion: "batch/v1",
					Kind:       "Job",
					Name:       "unlatch-job",
					UID:        "uid-unlatch-job",
					Controller: ptr.To(true), BlockOwnerDeletion: ptr.To(true),
				}},
				Annotations: map[string]string{
					annMigrationName: "unlatch-job",
					annRestoreFrom:   snapID,
				},
			},
			Spec: corev1.PodSpec{
				NodeName:   "node-1",
				Containers: []corev1.Container{{Name: "trainer", Image: "pytorch:2.5.1"}},
			},
		}
		sm := &unstructured.Unstructured{
			Object: map[string]interface{}{
				"apiVersion": "hibernaut.gke.io/v1alpha1",
				"kind":       "Hibernaut",
				"metadata": map[string]interface{}{
					"name":      "unlatch-job",
					"namespace": "default",
					"ownerReferences": []interface{}{
						map[string]interface{}{
							"apiVersion": "batch/v1",
							"kind":       "Job",
							"name":       "unlatch-job",
							"uid":        "uid-unlatch-job",
							"controller": true,
						},
					},
				},
				"spec": map[string]interface{}{
					"workloadKind": "Job",
					"workloadName": "unlatch-job",
				},
				"status": map[string]interface{}{
					"phase":          "Migrating",
					"lastSnapshotID": snapID,
					"snapshotBucket": "test-bkt",
					"containerName":  "trainer",
				},
			},
		}
		dynClient := dynamicfake.NewSimpleDynamicClientWithCustomListKinds(runtime.NewScheme(), map[schema.GroupVersionResource]string{
			hibernautGVR: "HibernautList",
		}, sm)

		var failFirstGet atomic.Bool
		failFirstGet.Store(true)
		dynClient.PrependReactor("get", "hibernauts", func(action k8stesting.Action) (bool, runtime.Object, error) {
			if failFirstGet.CompareAndSwap(true, false) {
				return true, nil, fmt.Errorf("apiserver 504 gateway timeout")
			}
			return false, nil, nil
		})

		var allowContainerResolve atomic.Bool
		rt := &configurableTestRuntime{
			fakeTestRuntime: fakeTestRuntime{pid: 6001},
			resolveIDFn: func(context.Context, string, string, string) (string, error) {
				if !allowContainerResolve.Load() {
					return "", fmt.Errorf("container not created yet")
				}
				return "containerd://ctr-unlatch-1", nil
			},
		}
		restoreExecutorFn = func(context.Context, snapshotruntime.Runtime, logr.Logger, executor.RestoreRequest, executor.RestoreMounter) (executor.RestoreResult, error) {
			return executor.RestoreResult{RestoredPID: 6001, PlaceholderHostPID: 6000}, nil
		}

		agent := &HibernautAgent{
			cfg: &types.AgentConfig{
				NodeName: "node-1",
				Storage:  types.StorageSpec{BasePath: t.TempDir()},
				Restore:  types.RestoreSpec{SkipCompatCheck: true},
			},
			rt:          rt,
			mounter:     &fakeTestRestoreMounter{},
			clientset:   k8sfake.NewSimpleClientset(unlatchJob, pod),
			dynClient:   dynClient,
			gcsClient:   gcsClient,
			localBucket: "test-bkt",
			log:         logr.Discard(),
		}

		// 1. Transient Hibernaut Get failure -> must NOT latch restoredPods["uid-unlatch-0"].
		agent.restorePodOnce(ctx, pod, snapID)
		if agent.restoredPods["uid-unlatch-0"] {
			t.Fatal("restoredPods latched on transient Hibernaut CR lookup error")
		}

		// 2. Container ID poll timeout -> must NOT latch restoredPods["uid-unlatch-0"] and MUST clear activeRestoreSnapshotID!
		agent.restorePodOnce(ctx, pod, snapID)
		if agent.restoredPods["uid-unlatch-0"] {
			t.Fatal("restoredPods latched when container ID poll timed out")
		}
		curSM, _ := dynClient.Resource(hibernautGVR).Namespace("default").Get(ctx, "unlatch-job", metav1.GetOptions{})
		activeSnap, _, _ := unstructured.NestedString(curSM.Object, "status", "activeRestoreSnapshotID")
		if activeSnap != "" {
			t.Fatalf("expected activeRestoreSnapshotID to be cleared after container poll timeout, got %q", activeSnap)
		}

		// 3. Container now starts -> next poll succeeds and transitions Hibernaut to Resumed!
		allowContainerResolve.Store(true)
		agent.restorePodOnce(ctx, pod, snapID)
		if !agent.restoredPods["uid-unlatch-0"] {
			t.Fatal("expected restoredPods latched after successful restore")
		}
		curSM, _ = dynClient.Resource(hibernautGVR).Namespace("default").Get(ctx, "unlatch-job", metav1.GetOptions{})
		gotPhase, _, _ := unstructured.NestedString(curSM.Object, "status", "phase")
		gotActiveAfter, _, _ := unstructured.NestedString(curSM.Object, "status", "activeRestoreSnapshotID")
		if gotPhase != "Resumed" || gotActiveAfter != "" {
			t.Fatalf("expected phase=Resumed and cleared activeRestoreSnapshotID, got phase=%q active=%q", gotPhase, gotActiveAfter)
		}
	})

	t.Run("deleteEvictedSnapshotAfterCommit preserves N-2 while activeRestoreSnapshotID lease is fresh", func(t *testing.T) {
		gcsClient, gcsSrv := newFakeAgentGCS(t, "test-bkt", "hibernaut")
		snapN := workload.FormatShardedSnapshotID("lease-pod", time.Unix(1790220300, 0))
		snapNMinus1 := workload.FormatShardedSnapshotID("lease-pod", time.Unix(1790220200, 0))
		snapNMinus2 := workload.FormatShardedSnapshotID("lease-pod", time.Unix(1790220100, 0))
		seedAgentCommittedSnapshot(t, gcsClient, "default", snapN, "trainer", 512)
		seedAgentCommittedSnapshot(t, gcsClient, "default", snapNMinus1, "trainer", 512)
		seedAgentCommittedSnapshot(t, gcsClient, "default", snapNMinus2, "trainer", 512)

		pod := &corev1.Pod{
			ObjectMeta: metav1.ObjectMeta{
				Name:        "lease-pod-0",
				Namespace:   "default",
				Labels:      map[string]string{workload.LabelEnabled: "true", "batch.kubernetes.io/job-name": "lease-job"},
				Annotations: map[string]string{annMigrationName: "lease-job"},
				OwnerReferences: []metav1.OwnerReference{{
					APIVersion: "batch/v1",
					Kind:       "Job",
					Name:       "lease-job",
					UID:        "uid-lease-job",
					Controller: ptr.To(true), BlockOwnerDeletion: ptr.To(true),
				}},
			},
		}
		sm := &unstructured.Unstructured{
			Object: map[string]interface{}{
				"apiVersion": "hibernaut.gke.io/v1alpha1",
				"kind":       "Hibernaut",
				"metadata":   map[string]interface{}{"name": "lease-job", "namespace": "default"},
				"status": map[string]interface{}{
					"phase":                   "Migrating",
					"lastSnapshotID":          snapN,
					"previousSnapshotID":      snapNMinus1,
					"activeRestoreSnapshotID": snapNMinus2,
					"activeRestoreStartedAt":  time.Now().UTC().Format(time.RFC3339),
				},
			},
		}
		dynClient := dynamicfake.NewSimpleDynamicClientWithCustomListKinds(runtime.NewScheme(), map[schema.GroupVersionResource]string{
			hibernautGVR: "HibernautList",
		}, sm)
		agent := &HibernautAgent{
			cfg:         &types.AgentConfig{NodeName: "node-1", Storage: types.StorageSpec{BasePath: t.TempDir()}},
			dynClient:   dynClient,
			gcsClient:   gcsClient,
			localBucket: "test-bkt",
			log:         logr.Discard(),
		}

		agent.deleteEvictedSnapshotAfterCommit(pod, snapN, "test-bkt", snapNMinus2, "test-bkt", "trainer")
		if gcsSrv.getDeleteCalls() != 0 || !gcsSrv.hasSnapshotIndex("test-bkt", snapNMinus2, "trainer") {
			t.Fatalf("N-2 snapshot %s was deleted while activeRestoreSnapshotID lease was active", snapNMinus2)
		}
	})
}

func TestCommitVerificationRetryAndPromotion(t *testing.T) {
	ctx := context.Background()
	gcsClient, gcsSrv := newFakeAgentGCS(t, "test-bkt", "hibernaut")
	snapCommitted := workload.FormatShardedSnapshotID("commit-verify-pod", time.Unix(1790300100, 0))
	snapPrior := workload.FormatShardedSnapshotID("commit-verify-pod", time.Unix(1790300000, 0))
	seedAgentCommittedSnapshot(t, gcsClient, "default", snapCommitted, "trainer", 1024)
	seedAgentCommittedSnapshot(t, gcsClient, "default", snapPrior, "trainer", 1024)

	pod := &corev1.Pod{
		ObjectMeta: metav1.ObjectMeta{
			Name:      "commit-verify-pod-0",
			Namespace: "default",
			UID:       "uid-commit-verify-0",
			Labels: map[string]string{
				workload.LabelEnabled:          "true",
				"batch.kubernetes.io/job-name": "commit-verify-job",
			},
			OwnerReferences: []metav1.OwnerReference{{
				APIVersion: "batch/v1",
				Kind:       "Job",
				Name:       "commit-verify-job",
				UID:        "uid-commit-verify-job",
				Controller: ptr.To(true), BlockOwnerDeletion: ptr.To(true),
			}},
			Annotations: map[string]string{
				annMigrationName: "commit-verify-job",
			},
		},
		Spec: corev1.PodSpec{
			NodeName:   "node-1",
			Containers: []corev1.Container{{Name: "trainer", Image: "pytorch:2.5.1"}},
		},
	}
	sm := &unstructured.Unstructured{
		Object: map[string]interface{}{
			"apiVersion": "hibernaut.gke.io/v1alpha1",
			"kind":       "Hibernaut",
			"metadata":   map[string]interface{}{"name": "commit-verify-job", "namespace": "default"},
			"spec": map[string]interface{}{
				"workloadKind": "Job",
				"workloadName": "commit-verify-job",
				"logicalKey":   "default/commit-verify-job",
			},
			"status": map[string]interface{}{
				"phase":                "Snapshotting",
				"lastSnapshotID":       snapPrior,
				"snapshotBucket":       "test-bkt",
				"inProgressSnapshotID": snapCommitted,
			},
		},
	}
	dynClient := dynamicfake.NewSimpleDynamicClientWithCustomListKinds(runtime.NewScheme(), map[schema.GroupVersionResource]string{
		hibernautGVR: "HibernautList",
	}, sm)
	agent := &HibernautAgent{
		cfg:         &types.AgentConfig{NodeName: "node-1", Storage: types.StorageSpec{BasePath: t.TempDir()}},
		clientset:   k8sfake.NewSimpleClientset(pod),
		dynClient:   dynClient,
		gcsClient:   gcsClient,
		localBucket: "test-bkt",
		log:         logr.Discard(),
	}

	// 1. verifySnapshotCommittedWithRetry succeeds even when first 2 GETs return HTTP 503.
	gcsSrv.transientGet503Rem.Store(2)
	idx, err := agent.verifySnapshotCommittedWithRetry(ctx, gcsClient.WithNamespace("default"), snapCommitted, "trainer")
	if err != nil || idx == nil || idx.ContentUID != snapCommitted {
		t.Fatalf("expected verifySnapshotCommittedWithRetry to recover from transient 503s, got idx=%+v err=%v", idx, err)
	}

	// 2. handleFailedCheckpointOrUpload checks VerifySnapshotCommitted FIRST (#642):
	//    because snapCommitted actually wrote gcs-index.json before the late RPC error,
	//    it promotes snapCommitted to lastSnapshotID (and retains snapPrior as previousSnapshotID)
	//    with ZERO GCS DELETE calls!
	agent.handleFailedCheckpointOrUpload(
		ctx,
		pod,
		snapCommitted, "test-bkt",
		snapPrior, "test-bkt",
		"", "", "",
		"trainer",
		time.Now().Add(-3*time.Second),
		captureIntent{shouldCapture: true, postPhase: "Migrating", reasonLabel: "GCESpotPreemption"},
		context.DeadlineExceeded,
	)
	curSM, _ := dynClient.Resource(hibernautGVR).Namespace("default").Get(ctx, "commit-verify-job", metav1.GetOptions{})
	gotLast, _, _ := unstructured.NestedString(curSM.Object, "status", "lastSnapshotID")
	gotPrev, _, _ := unstructured.NestedString(curSM.Object, "status", "previousSnapshotID")
	gotPhase, _, _ := unstructured.NestedString(curSM.Object, "status", "phase")
	if gotLast != snapCommitted || gotPrev != snapPrior || gotPhase != "Migrating" {
		t.Fatalf("(#642) violation: expected committed snapshot %s promoted (prev=%s, phase=Migrating), got last=%q prev=%q phase=%q",
			snapCommitted, snapPrior, gotLast, gotPrev, gotPhase)
	}
	if gcsSrv.getDeleteCalls() != 0 {
		t.Fatalf("expected 0 GCS DELETE calls when promoting committed snapshot, got %d", gcsSrv.getDeleteCalls())
	}

	// 3. When an uncommitted snapshot times out (context.DeadlineExceeded), handleFailedCheckpointOrUpload
	//    skips synchronous DeleteSnapshot so preemption budget goes to rolling back to snapCommitted!
	snapUncommitted := workload.FormatShardedSnapshotID("commit-verify-pod", time.Unix(1790300200, 0))
	sess, sErr := gcsClient.WithNamespace("default").StartPipelinedUpload(ctx, t.TempDir(), snapUncommitted, "trainer", logr.Discard())
	if sErr != nil {
		t.Fatal(sErr)
	}
	sess.Abort()

	agent.handleFailedCheckpointOrUpload(
		ctx,
		pod,
		snapUncommitted, "test-bkt",
		snapCommitted, "test-bkt",
		snapPrior, "test-bkt", "",
		"trainer",
		time.Now().Add(-110*time.Second),
		captureIntent{shouldCapture: true, postPhase: "Migrating", reasonLabel: "GCESpotPreemption"},
		context.DeadlineExceeded,
	)
	if gcsSrv.getDeleteCalls() != 0 {
		t.Fatalf("expected 0 synchronous GCS DELETE calls on capture timeout, got %d", gcsSrv.getDeleteCalls())
	}
	curSM, _ = dynClient.Resource(hibernautGVR).Namespace("default").Get(ctx, "commit-verify-job", metav1.GetOptions{})
	gotAfterTimeout, _, _ := unstructured.NestedString(curSM.Object, "status", "lastSnapshotID")
	if gotAfterTimeout != snapCommitted {
		t.Fatalf("expected rollback to %s after timed-out uncommitted snapshot, got %q", snapCommitted, gotAfterTimeout)
	}
}

type testCaptureLogSink struct {
	mu   sync.Mutex
	msgs []string
}

func (s *testCaptureLogSink) Init(logr.RuntimeInfo) {}
func (s *testCaptureLogSink) Enabled(int) bool      { return true }
func (s *testCaptureLogSink) Info(_ int, msg string, keysAndValues ...interface{}) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.msgs = append(s.msgs, fmt.Sprintf("%s %v", msg, keysAndValues))
}
func (s *testCaptureLogSink) Error(err error, msg string, keysAndValues ...interface{}) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.msgs = append(s.msgs, fmt.Sprintf("ERR(%v): %s %v", err, msg, keysAndValues))
}
func (s *testCaptureLogSink) WithValues(...interface{}) logr.LogSink { return s }
func (s *testCaptureLogSink) WithName(string) logr.LogSink           { return s }
func (s *testCaptureLogSink) joined() string {
	s.mu.Lock()
	defer s.mu.Unlock()
	return strings.Join(s.msgs, "\n")
}

func TestEntrypointTmpfsHugeAlways(t *testing.T) {
	scriptBytes, err := os.ReadFile(filepath.Join("entrypoint", "hibernaut-agent-entrypoint.sh"))
	if err != nil {
		t.Fatalf("read entrypoint script: %v", err)
	}
	scriptText := string(scriptBytes)
	if !strings.Contains(scriptText, `TMPFS_HUGE_MODE="${TMPFS_HUGE_MODE:-always}"`) {
		t.Fatalf("expected default TMPFS_HUGE_MODE=always in entrypoint script:\n%s", scriptText)
	}

	runEntrypoint := func(t *testing.T, alreadyTmpfs bool, extraEnv ...string) string {
		t.Helper()
		tmpDir := t.TempDir()
		binDir := filepath.Join(tmpDir, "bin")
		if err := os.MkdirAll(binDir, 0o755); err != nil {
			t.Fatal(err)
		}
		mountLog := filepath.Join(tmpDir, "mount.log")
		dfOut := "Filesystem Type\noverlay overlay\n"
		if alreadyTmpfs {
			dfOut = "Filesystem Type\ntmpfs tmpfs\n"
		}
		dfStub := "#!/bin/sh\nprintf '%s' '" + dfOut + "'\n"
		mountStub := "#!/bin/sh\necho \"$*\" >> '" + mountLog + "'\nexit 0\n"
		lnStub := "#!/bin/sh\nexit 0\n"
		if err := os.WriteFile(filepath.Join(binDir, "df"), []byte(dfStub), 0o755); err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(filepath.Join(binDir, "mount"), []byte(mountStub), 0o755); err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(filepath.Join(binDir, "ln"), []byte(lnStub), 0o755); err != nil {
			t.Fatal(err)
		}

		patchedScript := strings.ReplaceAll(scriptText, "exec /usr/local/bin/hibernaut-agent \"$@\"", "exit 0")
		scriptPath := filepath.Join(tmpDir, "entrypoint.sh")
		if err := os.WriteFile(scriptPath, []byte(patchedScript), 0o755); err != nil {
			t.Fatal(err)
		}

		cmd := exec.Command("/bin/sh", scriptPath)
		env := []string{
			"PATH=" + binDir + ":" + os.Getenv("PATH"),
		}
		env = append(env, extraEnv...)
		cmd.Env = env
		if out, runErr := cmd.CombinedOutput(); runErr != nil {
			t.Fatalf("entrypoint execution failed: %v (output=%s)", runErr, string(out))
		}
		rawLog, readErr := os.ReadFile(mountLog)
		if readErr != nil {
			t.Fatalf("read mount log: %v", readErr)
		}
		return strings.TrimSpace(string(rawLog))
	}

	if got := runEntrypoint(t, false); got != "-t tmpfs -o size=85%,mode=0700,huge=always tmpfs /checkpoints" {
		t.Fatalf("unexpected fresh tmpfs mount args: %q", got)
	}
	if got := runEntrypoint(t, true); got != "-o remount,size=85%,mode=0700,huge=always /checkpoints" {
		t.Fatalf("unexpected remount tmpfs args: %q", got)
	}
	if got := runEntrypoint(t, false, "TMPFS_HUGE_MODE=within_size"); got != "-t tmpfs -o size=85%,mode=0700,huge=within_size tmpfs /checkpoints" {
		t.Fatalf("unexpected overridden TMPFS_HUGE_MODE mount args: %q", got)
	}
}

func TestConcurrentPreDumpMetadataAndZeroDisownSleep(t *testing.T) {
	ctx := context.Background()

	t.Run("disownPodMetadataOnly completes without fixed 150ms sleep on both direct and controller-proxy paths", func(t *testing.T) {
		pod := &corev1.Pod{
			ObjectMeta: metav1.ObjectMeta{
				Name:      "ckpt5-pod-0",
				Namespace: "default",
				UID:       "uid-ckpt5-0",
				Labels: map[string]string{
					workload.LabelEnabled:          "true",
					"batch.kubernetes.io/job-name": "ckpt5-job",
				},
				OwnerReferences: []metav1.OwnerReference{
					{APIVersion: "batch/v1", Kind: "Job", Name: "ckpt5-job", UID: "uid-job"},
				},
			},
		}
		directAgent := &HibernautAgent{
			cfg:       &types.AgentConfig{NodeName: "node-1"},
			clientset: k8sfake.NewSimpleClientset(pod.DeepCopy()),
			log:       logr.Discard(),
		}
		t0 := time.Now()
		if !directAgent.disownPodMetadataOnly(ctx, pod) {
			t.Fatal("expected direct disownPodMetadataOnly to succeed")
		}
		if elapsed := time.Since(t0); elapsed >= 75*time.Millisecond {
			t.Fatalf("expected direct disownPodMetadataOnly without 150ms sleep (<75ms), took %s", elapsed)
		}
		updatedPod, err := directAgent.clientset.CoreV1().Pods("default").Get(ctx, "ckpt5-pod-0", metav1.GetOptions{})
		if err != nil || len(updatedPod.OwnerReferences) != 0 || updatedPod.Annotations["hibernaut.gke.io/disowned-on-preemption"] != "true" {
			t.Fatalf("expected disowned pod metadata, got err=%v owners=%+v anns=%+v", err, updatedPod.OwnerReferences, updatedPod.Annotations)
		}

		proxySrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			w.Header().Set("Content-Type", "application/json")
			_ = json.NewEncoder(w).Encode(internalauth.AgentActionResponse{OK: true, Skipped: false})
		}))
		defer proxySrv.Close()

		tokFile := filepath.Join(t.TempDir(), "sa-token")
		if err := os.WriteFile(tokFile, []byte("test-bearer-tok"), 0o600); err != nil {
			t.Fatal(err)
		}
		proxyAgent := &HibernautAgent{
			cfg:                        &types.AgentConfig{NodeName: "node-1"},
			controllerServiceURL:       proxySrv.URL,
			saTokenPath:                tokFile,
			customControllerHTTPClient: proxySrv.Client(),
			log:                        logr.Discard(),
		}
		t1 := time.Now()
		if !proxyAgent.disownPodMetadataOnly(ctx, pod) {
			t.Fatal("expected proxy disownPodMetadataOnly to succeed")
		}
		if elapsed := time.Since(t1); elapsed >= 75*time.Millisecond {
			t.Fatalf("expected proxy disownPodMetadataOnly without 150ms sleep (<75ms), took %s", elapsed)
		}
	})

	t.Run("capturePodOnce overlaps pre-dump metadata RPCs with checkpoint start and joins before SIGKILL/rollback", func(t *testing.T) {
		origExec := checkpointExecutorFn
		origKill := sigkillHostPIDFn
		origMeminfo := hostProcMeminfoPath
		origStatfs := statfsAvailBytesFn
		defer func() {
			checkpointExecutorFn = origExec
			sigkillHostPIDFn = origKill
			hostProcMeminfoPath = origMeminfo
			statfsAvailBytesFn = origStatfs
		}()

		memFile := filepath.Join(t.TempDir(), "meminfo")
		if err := os.WriteFile(memFile, []byte("MemTotal:       67108864 kB\nMemAvailable:   33554432 kB\n"), 0o644); err != nil {
			t.Fatal(err)
		}
		hostProcMeminfoPath = memFile
		statfsAvailBytesFn = func(string) (int64, bool) { return 32 * 1024 * 1024 * 1024, true }

		var eventsMu sync.Mutex
		var order []string
		record := func(step string) {
			eventsMu.Lock()
			order = append(order, step)
			eventsMu.Unlock()
		}

		sigkillHostPIDFn = func(pid int) error {
			record(fmt.Sprintf("sigkill:%d", pid))
			return nil
		}

		execStartDelay := make(chan time.Duration, 1)
		captureBegin := time.Now()
		checkpointExecutorFn = func(_ context.Context, _ snapshotruntime.Runtime, _ logr.Logger, _ executor.CheckpointRequest, _ *types.AgentConfig) error {
			execStartDelay <- time.Since(captureBegin)
			record("checkpoint_exec_start")
			return executor.MarkCheckpointNeedsSourceKill(fmt.Errorf("cuda-checkpoint action checkpoint failed after lock"))
		}

		job := &batchv1.Job{
			ObjectMeta: metav1.ObjectMeta{Name: "overlap-job", Namespace: "default", UID: "uid-overlap-job"},
		}
		pod := &corev1.Pod{
			ObjectMeta: metav1.ObjectMeta{
				Name:      "overlap-job-0",
				Namespace: "default",
				UID:       "uid-overlap-pod-0",
				Labels: map[string]string{
					workload.LabelEnabled:          "true",
					"batch.kubernetes.io/job-name": "overlap-job",
				},
				OwnerReferences: []metav1.OwnerReference{
					{APIVersion: "batch/v1", Kind: "Job", Name: "overlap-job", UID: "uid-overlap-job", Controller: ptr.To(true), BlockOwnerDeletion: ptr.To(true)},
				},
			},
			Spec: corev1.PodSpec{
				NodeName:   "node-1",
				Containers: []corev1.Container{{Name: "trainer", Image: "pytorch:2.5.1"}},
			},
			Status: corev1.PodStatus{
				Phase:             corev1.PodRunning,
				ContainerStatuses: []corev1.ContainerStatus{{Name: "trainer", ContainerID: "containerd://ctr-overlap-0"}},
			},
		}
		sm := &unstructured.Unstructured{
			Object: map[string]interface{}{
				"apiVersion": "hibernaut.gke.io/v1alpha1",
				"kind":       "Hibernaut",
				"metadata":   map[string]interface{}{"name": "overlap-job", "namespace": "default"},
				"status": map[string]interface{}{
					"phase":          "Running",
					"lastSnapshotID": "a1b2-prior-committed",
				},
			},
		}
		dynClient := dynamicfake.NewSimpleDynamicClientWithCustomListKinds(runtime.NewScheme(), map[schema.GroupVersionResource]string{
			hibernautGVR: "HibernautList",
		}, sm)
		dynClient.PrependReactor("update", "hibernauts", func(action k8stesting.Action) (bool, runtime.Object, error) {
			upd := action.(k8stesting.UpdateAction).GetObject().(*unstructured.Unstructured)
			ph, _, _ := unstructured.NestedString(upd.Object, "status", "phase")
			if ph == "Snapshotting" {
				time.Sleep(180 * time.Millisecond)
				record("status:Snapshotting")
			} else if ph != "" {
				record("status:" + ph)
			}
			return false, nil, nil
		})
		k8sClient := k8sfake.NewSimpleClientset(job, pod)
		k8sClient.PrependReactor("update", "pods", func(action k8stesting.Action) (bool, runtime.Object, error) {
			upd := action.(k8stesting.UpdateAction).GetObject().(*corev1.Pod)
			if upd.Annotations["hibernaut.gke.io/disowned-on-preemption"] == "true" && len(upd.OwnerReferences) == 0 {
				record("pod:disowned")
			}
			return false, nil, nil
		})

		rt := &fakeTestRuntime{
			pid: 4242,
			onTerminate: func(cid string) error {
				record("terminate:" + cid)
				return nil
			},
		}
		agent := &HibernautAgent{
			cfg:                    &types.AgentConfig{NodeName: "node-1", Storage: types.StorageSpec{BasePath: t.TempDir()}},
			nodeName:               "node-1",
			rt:                     rt,
			clientset:              k8sClient,
			dynClient:              dynClient,
			log:                    logr.Discard(),
			activeCaptures:         make(map[string]chan struct{}),
			activeCaptureSnapshots: make(map[string]int),
			capturedPods:           make(map[string]bool),
			loggedTightHeadroom:    make(map[string]bool),
		}

		captureBegin = time.Now()
		agent.capturePodOnce(ctx, pod, "GCESpotPreemption")

		gotDelay := <-execStartDelay
		if gotDelay >= 100*time.Millisecond {
			t.Fatalf("expected checkpointExecutorFn to start immediately without waiting for 180ms Snapshotting RPC, got %s", gotDelay)
		}

		// Verify ordering: checkpoint_exec_start happens BEFORE status:Snapshotting finishes,
		// AND status:Snapshotting + pod:disowned complete BEFORE terminate/sigkill and BEFORE status:Migrating!
		joinedOrder := strings.Join(order, ",")
		idxExec := strings.Index(joinedOrder, "checkpoint_exec_start")
		idxSnap := strings.Index(joinedOrder, "status:Snapshotting")
		idxDisown := strings.Index(joinedOrder, "pod:disowned")
		idxTerm := strings.Index(joinedOrder, "terminate:ctr-overlap-0")
		idxMigrating := strings.Index(joinedOrder, "status:Migrating")
		if idxExec < 0 || idxSnap < 0 || idxDisown < 0 || idxTerm < 0 || idxMigrating < 0 {
			t.Fatalf("missing expected lifecycle markers in order: %s", joinedOrder)
		}
		if !(idxExec < idxSnap && idxSnap < idxTerm && idxDisown < idxTerm && idxTerm < idxMigrating) {
			t.Fatalf("invalid pre-dump barrier ordering (got %s)", joinedOrder)
		}

		finalSM, err := dynClient.Resource(hibernautGVR).Namespace("default").Get(ctx, "overlap-job", metav1.GetOptions{})
		if err != nil {
			t.Fatal(err)
		}
		finalPhase, _, _ := unstructured.NestedString(finalSM.Object, "status", "phase")
		finalLast, _, _ := unstructured.NestedString(finalSM.Object, "status", "lastSnapshotID")
		if finalPhase != "Migrating" || finalLast != "a1b2-prior-committed" {
			t.Fatalf("expected final rollback state phase=Migrating lastSnapshotID=a1b2-prior-committed, got phase=%q last=%q", finalPhase, finalLast)
		}
	})

	t.Run("waitPreDump is idempotent across concurrent callers and settles cleanly on canceled waitCtx", func(t *testing.T) {
		dynClient := dynamicfake.NewSimpleDynamicClientWithCustomListKinds(runtime.NewScheme(), map[schema.GroupVersionResource]string{
			hibernautGVR: "HibernautList",
		})
		var exited atomic.Bool
		dynClient.PrependReactor("get", "hibernauts", func(action k8stesting.Action) (bool, runtime.Object, error) {
			time.Sleep(60 * time.Millisecond)
			exited.Store(true)
			return false, nil, nil
		})
		pod := &corev1.Pod{
			ObjectMeta: metav1.ObjectMeta{
				Name:      "idem-pod-0",
				Namespace: "default",
				Labels:    map[string]string{"batch.kubernetes.io/job-name": "idem-job"},
				OwnerReferences: []metav1.OwnerReference{{
					APIVersion: "batch/v1",
					Kind:       "Job",
					Name:       "idem-job",
					UID:        "uid-idem-job",
					Controller: ptr.To(true), BlockOwnerDeletion: ptr.To(true),
				}},
			},
		}
		agent := &HibernautAgent{
			cfg:       &types.AgentConfig{NodeName: "node-1"},
			nodeName:  "node-1",
			clientset: k8sfake.NewSimpleClientset(pod),
			dynClient: dynClient,
			log:       logr.Discard(),
		}
		waitFn := agent.startPreDumpMetadataTasks(ctx, pod, map[string]interface{}{"phase": "Snapshotting"}, "snap", true)

		shortCtx, cancelShort := context.WithTimeout(ctx, 10*time.Millisecond)
		defer cancelShort()
		if err := waitFn(shortCtx); err == nil {
			t.Fatal("expected waitFn(shortCtx) to surface context deadline exceeded")
		}
		if !exited.Load() {
			t.Fatal("expected waitFn to wait for background goroutine settlement before returning on shortCtx timeout")
		}

		// Subsequent concurrent calls after completion must return nil immediately even with canceled contexts.
		var wg sync.WaitGroup
		for i := 0; i < 8; i++ {
			wg.Add(1)
			go func() {
				defer wg.Done()
				if err := waitFn(shortCtx); err != nil {
					t.Errorf("expected settled waitFn to return nil, got %v", err)
				}
			}()
		}
		wg.Wait()
	})
}

func TestAsyncStartupWarmupAndKubeletActivePodGuard(t *testing.T) {
	ctx := context.Background()

	t.Run("startStartupWarmupAsync never blocks startup and warms auth secret, controller TLS, and GCS STS in background", func(t *testing.T) {
		var healthzHits atomic.Int32
		tlsCtrlSrv := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			if r.URL.Path == "/healthz" {
				healthzHits.Add(1)
				w.WriteHeader(http.StatusOK)
				_, _ = w.Write([]byte("ok"))
				return
			}
			http.NotFound(w, r)
		}))
		defer tlsCtrlSrv.Close()

		var mdsTokenHits atomic.Int32
		mdsSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			switch r.URL.Path {
			case "/computeMetadata/v1/instance/service-accounts/default/email":
				_, _ = w.Write([]byte("hibernaut@test-proj.iam.gserviceaccount.com"))
			case "/computeMetadata/v1/instance/service-accounts/default/token":
				mdsTokenHits.Add(1)
				w.Header().Set("Content-Type", "application/json")
				_ = json.NewEncoder(w).Encode(map[string]interface{}{
					"access_token": "warmed-sts-token",
					"expires_in":   1800,
				})
			default:
				http.NotFound(w, r)
			}
		}))
		defer mdsSrv.Close()

		t.Setenv("GCE_ACCESS_TOKEN", "")
		gcsClient := gcsstore.NewClient("warm-bucket", "hibernaut")
		gcsClient.SetWorkloadIdentityConfigForTest(&gcsstore.WorkloadIdentityConfig{
			MetadataBaseURL: mdsSrv.URL,
		})

		k8sClient := k8sfake.NewSimpleClientset()
		agent := &HibernautAgent{
			cfg:                  &types.AgentConfig{NodeName: "node-1"},
			nodeName:             "node-1",
			clientset:            k8sClient,
			gcsClient:            gcsClient,
			podNamespace:         "hibernaut-system",
			controllerServiceURL: tlsCtrlSrv.URL,
			log:                  logr.Discard(),
		}

		warmCtx, cancelWarm := context.WithCancel(ctx)
		defer cancelWarm()

		startCall := time.Now()
		done := agent.startStartupWarmupAsync(warmCtx, 5*time.Second)
		if callElapsed := time.Since(startCall); callElapsed >= 50*time.Millisecond {
			t.Fatalf("expected startStartupWarmupAsync to return immediately (<50ms), took %s", callElapsed)
		}

		// Create hibernaut-internal-auth 120ms after startup (simulating parallel Helm rollout).
		caPEM := pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: tlsCtrlSrv.Certificate().Raw})
		go func() {
			time.Sleep(120 * time.Millisecond)
			_, _ = k8sClient.CoreV1().Secrets("hibernaut-system").Create(ctx, &corev1.Secret{
				ObjectMeta: metav1.ObjectMeta{
					Name:      internalauth.InternalAuthSecretName,
					Namespace: "hibernaut-system",
				},
				Data: map[string][]byte{
					internalauth.SecretKeyPrestopHMAC:  []byte("0123456789abcdef0123456789abcdef"),
					internalauth.SecretKeyManifestHMAC: []byte("fedcba9876543210fedcba9876543210"),
					internalauth.SecretKeyCACert:       caPEM,
				},
			}, metav1.CreateOptions{})
		}()

		select {
		case <-done:
		case <-time.After(4 * time.Second):
			t.Fatal("timed out waiting for background startup warmup to finish")
		}

		if healthzHits.Load() < 1 {
			t.Fatalf("expected background controller TLS /healthz warmup hit, got %d", healthzHits.Load())
		}
		if mdsTokenHits.Load() < 1 {
			t.Fatalf("expected background GCS STS/MDS token warmup hit, got %d", mdsTokenHits.Load())
		}
		if gotKey := agent.getPrestopHMACKey(ctx, false); string(gotKey) != "0123456789abcdef0123456789abcdef" {
			t.Fatalf("expected prestop HMAC key loaded in background, got %q", string(gotKey))
		}
	})

	t.Run("ensureNodeKubeletGracefulShutdown skips kubelet restart when active/pending managed pods exist or pod list fails", func(t *testing.T) {
		origCfgPath := hostKubeletConfigPath
		origLogindDir := hostLogindDropInDir
		origRestart := restartHostKubeletFn
		origSignal := signalHostLogindFn
		defer func() {
			hostKubeletConfigPath = origCfgPath
			hostLogindDropInDir = origLogindDir
			restartHostKubeletFn = origRestart
			signalHostLogindFn = origSignal
		}()

		tmpDir := t.TempDir()
		cfgFile := filepath.Join(tmpDir, "kubelet-config.yaml")
		logindDir := filepath.Join(tmpDir, "logind.conf.d")
		if err := os.MkdirAll(logindDir, 0o755); err != nil {
			t.Fatal(err)
		}
		shortGraceYAML := "apiVersion: kubelet.config.k8s.io/v1beta1\nkind: KubeletConfiguration\nshutdownGracePeriod: 30s\nshutdownGracePeriodCriticalPods: 10s\n"
		if err := os.WriteFile(cfgFile, []byte(shortGraceYAML), 0o644); err != nil {
			t.Fatal(err)
		}
		hostKubeletConfigPath = cfgFile
		hostLogindDropInDir = logindDir

		var restarts int
		restartHostKubeletFn = func() error {
			restarts++
			return nil
		}
		signalHostLogindFn = func() error { return nil }

		// Case 0 (16.3.1): When HIBERNAUT_AUTO_PATCH_KUBELET is unset, binary default is false (no-op even on idle node).
		t.Setenv("HIBERNAUT_AUTO_PATCH_KUBELET", "")
		defaultOffAgent := &HibernautAgent{
			cfg:       &types.AgentConfig{NodeName: "node-1"},
			nodeName:  "node-1",
			clientset: k8sfake.NewSimpleClientset(),
			log:       logr.Discard(),
		}
		defaultOffAgent.ensureNodeKubeletGracefulShutdown(ctx)
		if restarts != 0 {
			t.Fatalf("16.3.1 violation: expected 0 kubelet restarts when HIBERNAUT_AUTO_PATCH_KUBELET is unset, got %d", restarts)
		}
		t.Setenv("HIBERNAUT_AUTO_PATCH_KUBELET", "true")

		// Case 1: Pending restore pod already bound to node-1 -> skip restart and warn!
		pendingManagedPod := &corev1.Pod{
			ObjectMeta: metav1.ObjectMeta{
				Name:        "restore-trainer-0",
				Namespace:   "ml",
				Annotations: map[string]string{annRestoreFrom: "a1b2-snap-001"},
			},
			Spec:   corev1.PodSpec{NodeName: "node-1"},
			Status: corev1.PodStatus{Phase: corev1.PodPending},
		}
		sink1 := &testCaptureLogSink{}
		agentWithActive := &HibernautAgent{
			cfg:       &types.AgentConfig{NodeName: "node-1"},
			nodeName:  "node-1",
			clientset: k8sfake.NewSimpleClientset(pendingManagedPod),
			log:       logr.New(sink1),
		}
		agentWithActive.ensureNodeKubeletGracefulShutdown(ctx)
		if restarts != 0 {
			t.Fatalf("NODE-3 violation: expected 0 kubelet restarts when Pending managed pod is on node-1, got %d", restarts)
		}
		if !strings.Contains(sink1.joined(), "WARNING: Skipping host kubelet restart") {
			t.Fatalf("expected WARNING log when skipping kubelet restart, got:\n%s", sink1.joined())
		}
		rawAfterSkip, _ := os.ReadFile(cfgFile)
		if string(rawAfterSkip) != shortGraceYAML {
			t.Fatalf("expected kubelet-config.yaml untouched when restart is skipped, got:\n%s", string(rawAfterSkip))
		}

		// Case 2: Pod listing fails -> fail-safe skip restart and warn!
		errClient := k8sfake.NewSimpleClientset()
		errClient.PrependReactor("list", "pods", func(action k8stesting.Action) (bool, runtime.Object, error) {
			return true, nil, fmt.Errorf("apiserver temporarily unavailable")
		})
		sink2 := &testCaptureLogSink{}
		agentListErr := &HibernautAgent{
			cfg:       &types.AgentConfig{NodeName: "node-1"},
			nodeName:  "node-1",
			clientset: errClient,
			log:       logr.New(sink2),
		}
		agentListErr.ensureNodeKubeletGracefulShutdown(ctx)
		if restarts != 0 || !strings.Contains(sink2.joined(), "WARNING: Skipping host kubelet restart") {
			t.Fatalf("expected 0 restarts and WARNING on pod list failure, got restarts=%d logs=%s", restarts, sink2.joined())
		}

		// Case 3: Only Succeeded/Failed managed pods on node-1, Running managed pod on node-2,
		// and Running unmanaged DaemonSet pod on node-1 -> safe to patch and restart kubelet!
		succeededOnNode1 := &corev1.Pod{
			ObjectMeta: metav1.ObjectMeta{
				Name:      "done-trainer-0",
				Namespace: "ml",
				Labels:    map[string]string{workload.LabelEnabled: "true"},
			},
			Spec:   corev1.PodSpec{NodeName: "node-1"},
			Status: corev1.PodStatus{Phase: corev1.PodSucceeded},
		}
		runningOnNode2 := &corev1.Pod{
			ObjectMeta: metav1.ObjectMeta{
				Name:      "active-trainer-other-node",
				Namespace: "ml",
				Labels:    map[string]string{workload.LabelEnabled: "true"},
			},
			Spec:   corev1.PodSpec{NodeName: "node-2"},
			Status: corev1.PodStatus{Phase: corev1.PodRunning},
		}
		unmanagedDaemonOnNode1 := &corev1.Pod{
			ObjectMeta: metav1.ObjectMeta{
				Name:      "nvidia-driver-installer",
				Namespace: "kube-system",
			},
			Spec:   corev1.PodSpec{NodeName: "node-1"},
			Status: corev1.PodStatus{Phase: corev1.PodRunning},
		}
		idleAgent := &HibernautAgent{
			cfg:       &types.AgentConfig{NodeName: "node-1"},
			nodeName:  "node-1",
			clientset: k8sfake.NewSimpleClientset(succeededOnNode1, runningOnNode2, unmanagedDaemonOnNode1),
			log:       logr.Discard(),
		}
		idleAgent.ensureNodeKubeletGracefulShutdown(ctx)
		if restarts != 1 {
			t.Fatalf("expected 1 kubelet restart on idle custom node pool, got %d", restarts)
		}
		patchedBytes, _ := os.ReadFile(cfgFile)
		if !hasSufficientKubeletShutdownGrace(string(patchedBytes)) {
			t.Fatalf("expected patched kubelet-config.yaml to satisfy >=110s non-critical grace, got:\n%s", string(patchedBytes))
		}
	})

	t.Run("handlePreStop blocks on in-flight capture after early disown strips labelEnabled", func(t *testing.T) {
		key := []byte("0123456789abcdef0123456789abcdef")
		nonce := "deadbeef01020304"
		smName := "a3-b1a-noncoop-memcg-trainer-0"
		tok := internalauth.ComputePrestopToken(key, "default", smName, nonce)

		// Simulate a pod whose hibernaut.gke.io/enabled=true label and ownerReferences were
		// already stripped in the API server by pre-dump disownPodMetadataOnly,
		// while capturePodOnce is still actively running in the agent.
		disownedPodInAPI := &corev1.Pod{
			ObjectMeta: metav1.ObjectMeta{
				Name:      "a3-b1a-noncoop-memcg-trainer-0-0-nxrgr",
				Namespace: "default",
				UID:       k8stypes.UID("uid-early-disown-1"),
				Annotations: map[string]string{
					"hibernaut.gke.io/original-migration":     smName,
					"hibernaut.gke.io/disowned-on-preemption": "true",
					internalauth.AnnPrestopAuth:               internalauth.PrestopAuthHMACV1,
					internalauth.AnnPrestopNonce:              nonce,
				},
			},
			Spec:   corev1.PodSpec{NodeName: "node-1"},
			Status: corev1.PodStatus{Phase: corev1.PodRunning},
		}
		activeCaptureSnapshot := disownedPodInAPI.DeepCopy()
		activeCaptureSnapshot.Labels = map[string]string{workload.LabelEnabled: "true"}

		captureCh := make(chan struct{})
		agent := &HibernautAgent{
			cfg:            &types.AgentConfig{NodeName: "node-1"},
			nodeName:       "node-1",
			clientset:      k8sfake.NewSimpleClientset(disownedPodInAPI),
			prestopHMACKey: key,
			authLoadedAt:   time.Now(),
			activeCaptures: map[string]chan struct{}{
				string(disownedPodInAPI.UID): captureCh,
			},
			activeCapturePods: map[string]*corev1.Pod{
				string(disownedPodInAPI.UID): activeCaptureSnapshot,
			},
			log: logr.Discard(),
		}

		req := httptest.NewRequest(http.MethodGet, "/prestop?sm="+smName+"&ns=default", nil)
		req.RemoteAddr = "127.0.0.1:54321"
		req.Header.Set(internalauth.HeaderPrestopToken, tok)
		rec := httptest.NewRecorder()

		doneCh := make(chan struct{})
		go func() {
			agent.handlePreStop(rec, req)
			close(doneCh)
		}()

		select {
		case <-doneCh:
			t.Fatalf("handlePreStop returned prematurely before in-flight capture completed (status=%d)", rec.Code)
		case <-time.After(80 * time.Millisecond):
		}

		// Complete the in-flight capture and verify handlePreStop unblocks with 200 OK.
		agent.mu.Lock()
		delete(agent.activeCaptures, string(disownedPodInAPI.UID))
		delete(agent.activeCapturePods, string(disownedPodInAPI.UID))
		close(captureCh)
		agent.mu.Unlock()

		select {
		case <-doneCh:
		case <-time.After(2 * time.Second):
			t.Fatal("timed out waiting for handlePreStop to return after capture completed")
		}
		if rec.Code != http.StatusOK {
			t.Fatalf("expected 200 OK after in-flight capture completed, got %d: %s", rec.Code, rec.Body.String())
		}
	})
}

func generateTestCACertAndServerTLS(t *testing.T, commonName string) ([]byte, tls.Certificate) {
	t.Helper()
	caKey, err := rsa.GenerateKey(rand.Reader, 2048)
	if err != nil {
		t.Fatalf("GenerateKey CA: %v", err)
	}
	now := time.Now()
	caTmpl := &x509.Certificate{
		SerialNumber:          big.NewInt(1),
		Subject:               pkix.Name{CommonName: commonName},
		NotBefore:             now.Add(-time.Hour),
		NotAfter:              now.Add(24 * time.Hour),
		KeyUsage:              x509.KeyUsageCertSign | x509.KeyUsageDigitalSignature,
		BasicConstraintsValid: true,
		IsCA:                  true,
	}
	caDER, err := x509.CreateCertificate(rand.Reader, caTmpl, caTmpl, &caKey.PublicKey, caKey)
	if err != nil {
		t.Fatalf("CreateCertificate CA: %v", err)
	}
	caCert, err := x509.ParseCertificate(caDER)
	if err != nil {
		t.Fatalf("ParseCertificate CA: %v", err)
	}
	caPEM := pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: caDER})

	srvKey, err := rsa.GenerateKey(rand.Reader, 2048)
	if err != nil {
		t.Fatalf("GenerateKey leaf: %v", err)
	}
	srvTmpl := &x509.Certificate{
		SerialNumber: big.NewInt(2),
		Subject:      pkix.Name{CommonName: "127.0.0.1"},
		NotBefore:    now.Add(-time.Hour),
		NotAfter:     now.Add(24 * time.Hour),
		KeyUsage:     x509.KeyUsageDigitalSignature | x509.KeyUsageKeyEncipherment,
		ExtKeyUsage:  []x509.ExtKeyUsage{x509.ExtKeyUsageServerAuth},
		IPAddresses:  []net.IP{net.ParseIP("127.0.0.1")},
		DNSNames:     []string{"localhost"},
	}
	srvDER, err := x509.CreateCertificate(rand.Reader, srvTmpl, caCert, &srvKey.PublicKey, caKey)
	if err != nil {
		t.Fatalf("CreateCertificate leaf: %v", err)
	}
	srvPEM := pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: srvDER})
	srvKeyPEM := pem.EncodeToMemory(&pem.Block{Type: "RSA PRIVATE KEY", Bytes: x509.MarshalPKCS1PrivateKey(srvKey)})
	tlsCert, err := tls.X509KeyPair(srvPEM, srvKeyPEM)
	if err != nil {
		t.Fatalf("X509KeyPair: %v", err)
	}
	return caPEM, tlsCert
}

func TestSlurmAndPrivilegedRestorePreflightSkip(t *testing.T) {
	ctx := context.Background()
	origRestoreExec := restoreExecutorFn
	origWriteSentinel := writeControlSentinelFn
	defer func() {
		restoreExecutorFn = origRestoreExec
		writeControlSentinelFn = origWriteSentinel
	}()

	var restoreCalls atomic.Int32
	var sentinelCalls atomic.Int32
	restoreExecutorFn = func(context.Context, snapshotruntime.Runtime, logr.Logger, executor.RestoreRequest, executor.RestoreMounter) (executor.RestoreResult, error) {
		restoreCalls.Add(1)
		return executor.RestoreResult{}, fmt.Errorf("unexpected restore execution")
	}
	writeControlSentinelFn = func(int, string, []byte) error {
		sentinelCalls.Add(1)
		return nil
	}

	agent := &HibernautAgent{
		cfg:            &types.AgentConfig{NodeName: "node-1"},
		log:            logr.Discard(),
		activeRestores: make(map[string]bool),
		restoredPods:   make(map[string]bool),
	}

	slurmPod := &corev1.Pod{
		ObjectMeta: metav1.ObjectMeta{
			Name:      "slurm-worker-0",
			Namespace: "slurm",
			UID:       "uid-slurm-restore",
			Labels: map[string]string{
				workload.LabelEnabled:              "true",
				"k8s-bridge.x-k8s.io/slurm-job-id": "42",
			},
			Annotations: map[string]string{annRestoreFrom: "01aa-snap"},
		},
		Spec: corev1.PodSpec{
			Containers: []corev1.Container{{Name: "slurmd"}},
		},
		Status: corev1.PodStatus{Phase: corev1.PodRunning},
	}
	agent.restorePodOnce(ctx, slurmPod, "slurmd")

	privPod := &corev1.Pod{
		ObjectMeta: metav1.ObjectMeta{
			Name:        "priv-trainer-0",
			Namespace:   "default",
			UID:         "uid-priv-restore",
			Labels:      map[string]string{workload.LabelEnabled: "true"},
			Annotations: map[string]string{annRestoreFrom: "01aa-snap"},
		},
		Spec: corev1.PodSpec{
			Containers: []corev1.Container{{
				Name:            "trainer",
				SecurityContext: &corev1.SecurityContext{Privileged: ptr.To(true)},
			}},
		},
		Status: corev1.PodStatus{Phase: corev1.PodRunning},
	}
	agent.restorePodOnce(ctx, privPod, "trainer")

	if restoreCalls.Load() != 0 || sentinelCalls.Load() != 0 {
		t.Fatalf("expected 0 restore/sentinel calls for unsupported Slurm/privileged pods, got restore=%d sentinel=%d",
			restoreCalls.Load(), sentinelCalls.Load())
	}
}

func TestAgentRestoreAuthorizationBucketAllowlistAndCASPromotion(t *testing.T) {
	ctx := context.Background()

	t.Run("bucket allowlist and unauthorized restore-from rejection", func(t *testing.T) {
		origWriteSentinel := writeControlSentinelFn
		origRestoreExec := restoreExecutorFn
		defer func() {
			writeControlSentinelFn = origWriteSentinel
			restoreExecutorFn = origRestoreExec
		}()

		var sentinelFile, sentinelData string
		writeControlSentinelFn = func(_ int, fileName string, data []byte) error {
			sentinelFile = fileName
			sentinelData = string(data)
			return nil
		}
		restoreCalled := false
		restoreExecutorFn = func(context.Context, snapshotruntime.Runtime, logr.Logger, executor.RestoreRequest, executor.RestoreMounter) (executor.RestoreResult, error) {
			restoreCalled = true
			return executor.RestoreResult{}, nil
		}

		t.Setenv("GCS_ALLOWED_BUCKETS", "extra-allowed-bkt")
		gcsClient, _ := newFakeAgentGCS(t, "default-bkt", "hibernaut")
		snapLegit := "snap-train-0-1790200100"
		snapPrev := "snap-train-0-1790200050"

		sm := &unstructured.Unstructured{
			Object: map[string]interface{}{
				"apiVersion": "hibernaut.gke.io/v1alpha1",
				"kind":       "Hibernaut",
				"metadata": map[string]interface{}{
					"name":      "train-job",
					"namespace": "default",
					"ownerReferences": []interface{}{
						map[string]interface{}{
							"apiVersion": "batch/v1",
							"kind":       "Job",
							"name":       "train-job",
							"uid":        "uid-train-job",
							"controller": true,
						},
					},
				},
				"spec": map[string]interface{}{
					"workloadKind": "Job",
					"workloadName": "train-job",
				},
				"status": map[string]interface{}{
					"phase":              "Migrating",
					"lastSnapshotID":     snapLegit,
					"previousSnapshotID": snapPrev,
				},
			},
		}
		scheme := runtime.NewScheme()
		dynClient := dynamicfake.NewSimpleDynamicClientWithCustomListKinds(scheme, map[schema.GroupVersionResource]string{
			hibernautGVR: "HibernautList",
		}, sm)

		trainJob := &batchv1.Job{
			ObjectMeta: metav1.ObjectMeta{Name: "train-job", Namespace: "default", UID: "uid-train-job"},
		}
		forgedPod := &corev1.Pod{
			ObjectMeta: metav1.ObjectMeta{
				Name:      "train-job-0",
				Namespace: "default",
				UID:       "uid-forged-1",
				Labels: map[string]string{
					workload.LabelEnabled:          "true",
					"batch.kubernetes.io/job-name": "train-job",
				},
				OwnerReferences: []metav1.OwnerReference{{
					APIVersion: "batch/v1",
					Kind:       "Job",
					Name:       "train-job",
					UID:        "uid-train-job",
					Controller: ptr.To(true), BlockOwnerDeletion: ptr.To(true),
				}},
				Annotations: map[string]string{
					annMigrationName:  "train-job",
					annRestoreFrom:    "snap-victim-other-999",
					annSnapshotBucket: "attacker-evil-bkt",
				},
			},
			Spec: corev1.PodSpec{
				NodeName:   "node-1",
				Containers: []corev1.Container{{Name: "trainer"}},
			},
			Status: corev1.PodStatus{Phase: corev1.PodRunning},
		}

		agent := &HibernautAgent{
			cfg: &types.AgentConfig{
				NodeName: "node-1",
				Storage:  types.StorageSpec{BasePath: t.TempDir()},
			},
			rt:          &fakeTestRuntime{pid: 31337},
			clientset:   k8sfake.NewSimpleClientset(trainJob, forgedPod),
			dynClient:   dynClient,
			gcsClient:   gcsClient,
			localBucket: "local-bkt",
			log:         logr.Discard(),
		}

		if got := agent.clientForPodAndBucket(forgedPod, "attacker-evil-bkt").Bucket; got != "default-bkt" {
			t.Fatalf("expected unallowlisted bucket to fall back to default-bkt, got %q", got)
		}
		if got := agent.clientForPodAndBucket(forgedPod, "extra-allowed-bkt").Bucket; got != "extra-allowed-bkt" {
			t.Fatalf("expected allowlisted extra-allowed-bkt to be accepted, got %q", got)
		}
		if got := agent.resolveCommittedSnapshotBucket(ctx, forgedPod, snapLegit); got != "default-bkt" {
			t.Fatalf("expected forged pod bucket annotation to sanitize to default-bkt, got %q", got)
		}

		if err := agent.verifyAuthorizedRestoreSnapshot(ctx, forgedPod, snapLegit); err != nil {
			t.Fatalf("expected lastSnapshotID to be authorized, got: %v", err)
		}
		if err := agent.verifyAuthorizedRestoreSnapshot(ctx, forgedPod, snapPrev); err != nil {
			t.Fatalf("expected previousSnapshotID to be authorized, got: %v", err)
		}

		agent.restorePodOnce(ctx, forgedPod, "snap-victim-other-999")
		if restoreCalled {
			t.Fatal("expected restoreExecutorFn NOT to run for unauthorized restore-from snapshot")
		}
		if sentinelFile != podcontract.RestoreFailedFile || !strings.Contains(sentinelData, "unauthorized restore-from snapshot") {
			t.Fatalf("expected RestoreFailedFile sentinel for unauthorized snapshot, got file=%q data=%q", sentinelFile, sentinelData)
		}
		afterSM, err := dynClient.Resource(hibernautGVR).Namespace("default").Get(ctx, "train-job", metav1.GetOptions{})
		if err != nil {
			t.Fatal(err)
		}
		if attempts, _, _ := unstructured.NestedInt64(afterSM.Object, "status", "restoreAttempts"); attempts != 0 {
			t.Fatalf("expected restoreAttempts to remain 0 on unauthorized snapshot rejection, got %d", attempts)
		}
	})

	t.Run("updateHibernautWithStatus retries 409 Conflict and succeeds", func(t *testing.T) {
		sm := &unstructured.Unstructured{
			Object: map[string]interface{}{
				"apiVersion": "hibernaut.gke.io/v1alpha1",
				"kind":       "Hibernaut",
				"metadata": map[string]interface{}{
					"name":      "conflict-job",
					"namespace": "default",
				},
				"status": map[string]interface{}{
					"phase": "Running",
				},
			},
		}
		scheme := runtime.NewScheme()
		dynClient := dynamicfake.NewSimpleDynamicClientWithCustomListKinds(scheme, map[schema.GroupVersionResource]string{
			hibernautGVR: "HibernautList",
		}, sm)
		var conflicts atomic.Int32
		dynClient.PrependReactor("update", "hibernauts", func(action k8stesting.Action) (bool, runtime.Object, error) {
			if action.GetSubresource() == "status" && conflicts.Add(1) <= 2 {
				return true, nil, apierrors.NewConflict(hibernautGVR.GroupResource(), "conflict-job", fmt.Errorf("optimistic concurrency conflict"))
			}
			return false, nil, nil
		})
		pod := &corev1.Pod{
			ObjectMeta: metav1.ObjectMeta{
				Name:      "conflict-job-0",
				Namespace: "default",
				Labels:    map[string]string{"batch.kubernetes.io/job-name": "conflict-job"},
				OwnerReferences: []metav1.OwnerReference{{
					APIVersion: "batch/v1",
					Kind:       "Job",
					Name:       "conflict-job",
					UID:        "uid-conflict-job",
					Controller: ptr.To(true), BlockOwnerDeletion: ptr.To(true),
				}},
			},
		}
		agent := &HibernautAgent{
			cfg:       &types.AgentConfig{NodeName: "node-1"},
			dynClient: dynClient,
			log:       logr.Discard(),
		}
		updated, err := agent.updateHibernautWithStatus(ctx, pod, map[string]interface{}{
			"phase":                "Snapshotting",
			"inProgressSnapshotID": "snap-conflict-1",
		}, true)
		if err != nil || updated == nil {
			t.Fatalf("expected updateHibernautWithStatus to succeed after transient 409 retries, got err=%v", err)
		}
		if conflicts.Load() < 3 {
			t.Fatalf("expected 3 UpdateStatus attempts (2 conflicts + 1 success), got %d", conflicts.Load())
		}
		gotPhase, _, _ := unstructured.NestedString(updated.Object, "status", "phase")
		gotPreempts, _, _ := unstructured.NestedInt64(updated.Object, "status", "preemptionCount")
		if gotPhase != "Snapshotting" || gotPreempts != 1 {
			t.Fatalf("unexpected updated status: phase=%q preemptionCount=%d", gotPhase, gotPreempts)
		}
	})

	t.Run("and late capture CAS aborts after watchdog rollback", func(t *testing.T) {
		gcsClient, gcsSrv := newFakeAgentGCS(t, "default-bkt", "hibernaut")
		snapPrior := "snap-prior-1790200100"
		snapLate := "snap-late-1790200200"
		seedAgentCommittedSnapshot(t, gcsClient, "default", snapPrior, "trainer", 1024)
		seedAgentCommittedSnapshot(t, gcsClient, "default", snapLate, "trainer", 1024)
		if err := gcsClient.SaveWorkloadState(ctx, gcsstore.WorkloadState{
			LogicalKey:     "default/train-job",
			Namespace:      "default",
			WorkloadKind:   "Job",
			WorkloadName:   "train-job",
			ContainerName:  "trainer",
			LastSnapshotID: snapPrior,
			SnapshotBucket: "default-bkt",
			Phase:          "Migrating",
			UpdatedAt:      time.Now().UTC(),
		}); err != nil {
			t.Fatal(err)
		}

		// Watchdog already rolled Snapshotting back to Migrating with inProgressSnapshotID="".
		sm := &unstructured.Unstructured{
			Object: map[string]interface{}{
				"apiVersion": "hibernaut.gke.io/v1alpha1",
				"kind":       "Hibernaut",
				"metadata": map[string]interface{}{
					"name":      "train-job",
					"namespace": "default",
				},
				"status": map[string]interface{}{
					"phase":                "Migrating",
					"lastSnapshotID":       snapPrior,
					"snapshotBucket":       "default-bkt",
					"inProgressSnapshotID": "",
				},
			},
		}
		scheme := runtime.NewScheme()
		dynClient := dynamicfake.NewSimpleDynamicClientWithCustomListKinds(scheme, map[schema.GroupVersionResource]string{
			hibernautGVR: "HibernautList",
		}, sm)
		pod := &corev1.Pod{
			ObjectMeta: metav1.ObjectMeta{
				Name:      "train-job-old",
				Namespace: "default",
				UID:       "uid-old",
				Labels:    map[string]string{"batch.kubernetes.io/job-name": "train-job"},
				OwnerReferences: []metav1.OwnerReference{{
					APIVersion: "batch/v1",
					Kind:       "Job",
					Name:       "train-job",
					UID:        "uid-train-job",
					Controller: ptr.To(true), BlockOwnerDeletion: ptr.To(true),
				}},
			},
			Spec: corev1.PodSpec{NodeName: "node-old", Containers: []corev1.Container{{Name: "trainer"}}},
		}
		agent := &HibernautAgent{
			cfg:       &types.AgentConfig{NodeName: "node-old", Storage: types.StorageSpec{BasePath: t.TempDir()}},
			clientset: k8sfake.NewSimpleClientset(pod),
			dynClient: dynClient,
			gcsClient: gcsClient,
			log:       logr.Discard(),
		}

		agent.promoteCommittedCapture(
			ctx, pod, snapLate, "default-bkt", snapPrior, "default-bkt", "", "",
			"trainer", time.Now().Add(-4*time.Second), 2*time.Second, 1024, 50.0, "",
			captureIntent{postPhase: "Migrating", preemptedNode: "node-old"},
		)

		afterSM, err := dynClient.Resource(hibernautGVR).Namespace("default").Get(ctx, "train-job", metav1.GetOptions{})
		if err != nil {
			t.Fatal(err)
		}
		gotLast, _, _ := unstructured.NestedString(afterSM.Object, "status", "lastSnapshotID")
		if gotLast != snapPrior {
			t.Fatalf("expected CAS abort to preserve lastSnapshotID=%q, got %q", snapPrior, gotLast)
		}
		ws, err := gcsClient.LoadWorkloadState(ctx, "default/train-job")
		if err != nil || ws == nil || ws.LastSnapshotID != snapPrior {
			t.Fatalf("expected WorkloadState to remain on %q without late overwrite, got ws=%+v err=%v", snapPrior, ws, err)
		}
		if !gcsSrv.hasSnapshotIndex("default-bkt", snapLate, "trainer") {
			t.Fatalf("expected aborted late snapshot %s to be retained in GCS when lastSnapshotID=%q has no newer replacement", snapLate, snapPrior)
		}
		if !gcsSrv.hasSnapshotIndex("default-bkt", snapPrior, "trainer") {
			t.Fatalf("expected prior committed snapshot %s to remain intact in GCS", snapPrior)
		}
		evList, evErr := agent.clientset.CoreV1().Events("default").List(ctx, metav1.ListOptions{})
		if evErr != nil {
			t.Fatal(evErr)
		}
		foundRetainedEvent := false
		for _, ev := range evList.Items {
			if ev.Reason == events.ReasonSnapshotRetainedOnAbort {
				foundRetainedEvent = true
				break
			}
		}
		if !foundRetainedEvent {
			t.Fatalf("expected %s Warning Event when retaining committed snapshot on watchdog abort", events.ReasonSnapshotRetainedOnAbort)
		}
	})

	t.Run("and fail-closed Pod disownment", func(t *testing.T) {
		ownedPod := &corev1.Pod{
			ObjectMeta: metav1.ObjectMeta{
				Name:      "owned-pod-0",
				Namespace: "default",
				UID:       "uid-owned-0",
				Labels: map[string]string{
					workload.LabelEnabled:          "true",
					"batch.kubernetes.io/job-name": "owned-job",
				},
				OwnerReferences: []metav1.OwnerReference{
					{
						APIVersion: batchv1.SchemeGroupVersion.String(),
						Kind:       "Job",
						Name:       "owned-job",
						UID:        "job-uid-1",
						Controller: ptr.To(true), BlockOwnerDeletion: ptr.To(true),
					},
				},
			},
			Spec: corev1.PodSpec{NodeName: "node-1", Containers: []corev1.Container{{Name: "trainer"}}},
		}
		sm := &unstructured.Unstructured{
			Object: map[string]interface{}{
				"apiVersion": "hibernaut.gke.io/v1alpha1",
				"kind":       "Hibernaut",
				"metadata":   map[string]interface{}{"name": "owned-job", "namespace": "default"},
				"status":     map[string]interface{}{"phase": "Running"},
			},
		}
		scheme := runtime.NewScheme()
		dynClient := dynamicfake.NewSimpleDynamicClientWithCustomListKinds(scheme, map[schema.GroupVersionResource]string{
			hibernautGVR: "HibernautList",
		}, sm)
		dynClient.PrependReactor("update", "hibernauts", func(action k8stesting.Action) (bool, runtime.Object, error) {
			if action.GetSubresource() == "status" {
				return true, nil, apierrors.NewServiceUnavailable("apiserver overloaded")
			}
			return false, nil, nil
		})
		kubeClient := k8sfake.NewSimpleClientset(ownedPod)
		agent := &HibernautAgent{
			cfg:       &types.AgentConfig{NodeName: "node-1"},
			clientset: kubeClient,
			dynClient: dynClient,
			log:       logr.Discard(),
		}

		waitPre := agent.startPreDumpMetadataTasks(ctx, ownedPod, map[string]interface{}{
			"phase":                "Snapshotting",
			"inProgressSnapshotID": "snap-owned-1",
		}, "preemption", true)
		if err := waitPre(ctx); err != nil {
			t.Fatalf("waitPre failed: %v", err)
		}
		liveAfterPre, err := kubeClient.CoreV1().Pods("default").Get(ctx, "owned-pod-0", metav1.GetOptions{})
		if err != nil {
			t.Fatal(err)
		}
		if len(liveAfterPre.OwnerReferences) == 0 {
			t.Fatal("Pod was disowned even though Snapshotting status failed to persist")
		}

		// When disownPodMetadataOnly fails, disownAndDeletePod MUST NOT force-delete the still-owned Pod.
		var podDeleted atomic.Bool
		kubeClient.PrependReactor("update", "pods", func(k8stesting.Action) (bool, runtime.Object, error) {
			return true, nil, apierrors.NewServiceUnavailable("pod update failed")
		})
		kubeClient.PrependReactor("delete", "pods", func(k8stesting.Action) (bool, runtime.Object, error) {
			podDeleted.Store(true)
			return false, nil, nil
		})
		agent.disownAndDeletePod(ctx, ownedPod)
		if podDeleted.Load() {
			t.Fatal("still-owned Pod was force-deleted after disownment failed")
		}
	})
}

func TestAgentRestoreWaveQueueAndFailOpenGuard(t *testing.T) {
	ctx := context.Background()
	origSlotSleep := restoreSlotPollSleepFn
	defer func() { restoreSlotPollSleepFn = origSlotSleep }()

	tokFile := filepath.Join(t.TempDir(), "token")
	if err := os.WriteFile(tokFile, []byte("ksa-jwt\n"), 0o600); err != nil {
		t.Fatal(err)
	}

	makePod := func(name string, uid k8stypes.UID) *corev1.Pod {
		return &corev1.Pod{
			ObjectMeta: metav1.ObjectMeta{
				Name:      name,
				Namespace: "default",
				UID:       uid,
			},
			Spec: corev1.PodSpec{
				NodeName: "node-1",
				Containers: []corev1.Container{
					{
						Name: "trainer",
						Resources: corev1.ResourceRequirements{
							Limits: corev1.ResourceList{"nvidia.com/gpu": resource.MustParse("4")},
						},
					},
				},
			},
			Status: corev1.PodStatus{Phase: corev1.PodRunning},
		}
	}

	t.Run("queue polling grants slot cleanly and aborts if pod deleted in queue", func(t *testing.T) {
		var acquireCount, releaseCount, pollSleeps atomic.Int32
		restoreSlotPollSleepFn = func(_ context.Context, _ time.Duration) error {
			pollSleeps.Add(1)
			return nil
		}
		ctrlSrv := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			var req workload.RestoreSlotRequest
			_ = json.NewDecoder(r.Body).Decode(&req)
			w.Header().Set("Content-Type", "application/json")
			switch req.Action {
			case workload.ActionAcquireRestoreSlot:
				if acquireCount.Add(1) <= 2 {
					_ = json.NewEncoder(w).Encode(workload.RestoreSlotResponse{
						AgentActionResponse: internalauth.AgentActionResponse{OK: true},
						Granted:             false,
						WaveActive:          true,
						RetryAfterMs:        25,
					})
					return
				}
				_ = json.NewEncoder(w).Encode(workload.RestoreSlotResponse{
					AgentActionResponse: internalauth.AgentActionResponse{OK: true},
					Granted:             true,
					WaveActive:          true,
				})
			case workload.ActionReleaseRestoreSlot:
				releaseCount.Add(1)
				_ = json.NewEncoder(w).Encode(workload.RestoreSlotResponse{
					AgentActionResponse: internalauth.AgentActionResponse{OK: true},
				})
			}
		}))
		defer ctrlSrv.Close()

		pod := makePod("restore-pod-1", "uid-restore-1")
		kubeClient := k8sfake.NewSimpleClientset(pod)
		agent := &HibernautAgent{
			cfg:                        &types.AgentConfig{NodeName: "node-1"},
			clientset:                  kubeClient,
			controllerServiceURL:       ctrlSrv.URL,
			saTokenPath:                tokFile,
			customControllerHTTPClient: ctrlSrv.Client(),
			log:                        logr.Discard(),
		}

		releaseFn, err := agent.waitForRestoreSlot(ctx, pod, "snap-1")
		if err != nil {
			t.Fatalf("waitForRestoreSlot unexpected error: %v", err)
		}
		if pollSleeps.Load() != 2 || acquireCount.Load() != 3 {
			t.Fatalf("expected 2 poll sleeps and 3 acquire calls, got sleeps=%d acquires=%d", pollSleeps.Load(), acquireCount.Load())
		}
		releaseFn()
		releaseFn()
		if releaseCount.Load() != 1 {
			t.Fatalf("expected idempotent releaseFn to call release once, got %d", releaseCount.Load())
		}

		// Now verify pod deletion while queued returns errRestorePodTerminatedInQueue.
		acquireCount.Store(0)
		restoreSlotPollSleepFn = func(c context.Context, _ time.Duration) error {
			_ = kubeClient.CoreV1().Pods("default").Delete(c, pod.Name, metav1.DeleteOptions{})
			return nil
		}
		_, err = agent.waitForRestoreSlot(ctx, pod, "snap-1")
		if !errors.Is(err, errRestorePodTerminatedInQueue) {
			t.Fatalf("expected errRestorePodTerminatedInQueue when pod deleted in queue, got %v", err)
		}
	})

	t.Run("refuses fail-open on 403 Forbidden and fails open only after transient 503 retries", func(t *testing.T) {
		var statusToReturn atomic.Int32
		var calls atomic.Int32
		ctrlSrv := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
			calls.Add(1)
			code := int(statusToReturn.Load())
			http.Error(w, "simulated controller error", code)
		}))
		defer ctrlSrv.Close()

		pod := makePod("restore-pod-2", "uid-restore-2")
		agent := &HibernautAgent{
			cfg:                        &types.AgentConfig{NodeName: "node-1"},
			clientset:                  k8sfake.NewSimpleClientset(pod),
			controllerServiceURL:       ctrlSrv.URL,
			saTokenPath:                tokFile,
			customControllerHTTPClient: ctrlSrv.Client(),
			log:                        logr.Discard(),
		}

		statusToReturn.Store(http.StatusForbidden)
		calls.Store(0)
		resp, err := agent.acquireRestoreSlot(ctx, pod, "snap-1")
		if err == nil || !isPermanentControllerActionError(err) || resp.Granted {
			t.Fatalf("expected 403 Forbidden to refuse fail-open with permanent error, got resp=%+v err=%v", resp, err)
		}
		if calls.Load() != 1 {
			t.Fatalf("expected permanent 403 not to retry 3 times, got %d calls", calls.Load())
		}

		statusToReturn.Store(http.StatusServiceUnavailable)
		calls.Store(0)
		resp, err = agent.acquireRestoreSlot(ctx, pod, "snap-1")
		if err != nil || !resp.Granted {
			t.Fatalf("expected transient 503 retries exhaustion to fail open with Granted=true, got resp=%+v err=%v", resp, err)
		}
		if calls.Load() != 3 {
			t.Fatalf("expected 3 transient retry attempts before fail-open, got %d", calls.Load())
		}
	})
}

func TestAgentPreStopRaceColdRestartAtomicWriteAndCAPinning(t *testing.T) {
	ctx := context.Background()

	t.Run("Race 1a and handlePreStop blocks on activeCapturePods when List fails and bounds request body", func(t *testing.T) {
		key := []byte("0123456789abcdef0123456789abcdef")
		nonce := "wave3-nonce-1"
		smName := "train-job"
		tok := internalauth.ComputePrestopToken(key, "default", smName, nonce)

		activePod := &corev1.Pod{
			ObjectMeta: metav1.ObjectMeta{
				Name:      "train-job-0",
				Namespace: "default",
				UID:       "uid-prestop-active",
				Labels: map[string]string{
					workload.LabelEnabled:          "true",
					"batch.kubernetes.io/job-name": smName,
				},
				Annotations: map[string]string{
					internalauth.AnnPrestopAuth:  internalauth.PrestopAuthHMACV1,
					internalauth.AnnPrestopNonce: nonce,
				},
			},
			Spec:   corev1.PodSpec{NodeName: "node-1"},
			Status: corev1.PodStatus{Phase: corev1.PodRunning},
		}

		kubeClient := k8sfake.NewSimpleClientset()
		kubeClient.PrependReactor("list", "pods", func(k8stesting.Action) (bool, runtime.Object, error) {
			return true, nil, apierrors.NewServiceUnavailable("apiserver list timeout")
		})

		captureCh := make(chan struct{})
		agent := &HibernautAgent{
			cfg:            &types.AgentConfig{NodeName: "node-1"},
			nodeName:       "node-1",
			clientset:      kubeClient,
			prestopHMACKey: key,
			authLoadedAt:   time.Now(),
			activeCaptures: map[string]chan struct{}{
				string(activePod.UID): captureCh,
			},
			activeCapturePods: map[string]*corev1.Pod{
				string(activePod.UID): activePod,
			},
			log: logr.Discard(),
		}

		oversizedBody := bytes.NewReader(bytes.Repeat([]byte("x"), (64<<10)+512))
		req := httptest.NewRequest(http.MethodPost, "/prestop?pod=train-job-0&ns=default&sm="+smName, oversizedBody)
		req.RemoteAddr = "127.0.0.1:43210"
		req.Header.Set(internalauth.HeaderPrestopToken, tok)
		rec := httptest.NewRecorder()

		doneCh := make(chan struct{})
		go func() {
			agent.handlePreStop(rec, req)
			close(doneCh)
		}()

		select {
		case <-doneCh:
			t.Fatalf("Race 1a regression: handlePreStop returned early despite activeCapturePods entry when Pods().List failed (code=%d)", rec.Code)
		case <-time.After(80 * time.Millisecond):
		}

		agent.mu.Lock()
		delete(agent.activeCaptures, string(activePod.UID))
		delete(agent.activeCapturePods, string(activePod.UID))
		close(captureCh)
		agent.mu.Unlock()

		select {
		case <-doneCh:
		case <-time.After(2 * time.Second):
			t.Fatal("timed out waiting for handlePreStop to finish after captureCh closed")
		}
		if rec.Code != http.StatusOK {
			t.Fatalf("expected 200 OK from handlePreStop, got %d: %s", rec.Code, rec.Body.String())
		}

		// Verify MaxBytesReader wrapped r.Body to 64 KiB after handler returned.
		var maxBytesErr *http.MaxBytesError
		if _, rErr := io.ReadAll(req.Body); !errors.As(rErr, &maxBytesErr) {
			t.Fatalf("expected http.MaxBytesError when reading >64KiB body on /prestop, got %v", rErr)
		}
	})

	t.Run("Race 2 resolvePendingRestoreInfo cancels in-flight sharedDownload on pending rollback", func(t *testing.T) {
		sm := &unstructured.Unstructured{
			Object: map[string]interface{}{
				"apiVersion": "hibernaut.gke.io/v1alpha1",
				"kind":       "Hibernaut",
				"metadata":   map[string]interface{}{"name": "pending-job", "namespace": "default"},
				"status": map[string]interface{}{
					"phase":                "Migrating (ColdRestart)",
					"inProgressSnapshotID": "",
					"lastSnapshotID":       "",
				},
			},
		}
		scheme := runtime.NewScheme()
		dynClient := dynamicfake.NewSimpleDynamicClientWithCustomListKinds(scheme, map[schema.GroupVersionResource]string{
			hibernautGVR: "HibernautList",
		}, sm)
		pod := &corev1.Pod{
			ObjectMeta: metav1.ObjectMeta{
				Name:      "pending-job-repl",
				Namespace: "default",
				UID:       "uid-pending-repl",
				Labels:    map[string]string{"batch.kubernetes.io/job-name": "pending-job"},
				OwnerReferences: []metav1.OwnerReference{{
					APIVersion: "batch/v1",
					Kind:       "Job",
					Name:       "pending-job",
					UID:        "uid-pending-job",
					Controller: ptr.To(true), BlockOwnerDeletion: ptr.To(true),
				}},
			},
			Spec: corev1.PodSpec{Containers: []corev1.Container{{Name: "trainer"}}},
		}
		dlCtx, cancelDl := context.WithCancel(context.Background())
		defer cancelDl()
		agent := &HibernautAgent{
			cfg:       &types.AgentConfig{NodeName: "node-1", Storage: types.StorageSpec{BasePath: t.TempDir()}},
			dynClient: dynClient,
			inflightDownloads: map[string]*sharedDownload{
				downloadKey("snap-rolled-back-1", "trainer"): {
					done:   make(chan struct{}),
					cancel: cancelDl,
				},
			},
			log: logr.Discard(),
		}

		_, _, _, _, ready, shouldCold := agent.resolvePendingRestoreInfo(ctx, pod, "pending:snap-rolled-back-1")
		if !ready || !shouldCold {
			t.Fatalf("expected ready=true shouldCold=true after pending rollback, got ready=%v shouldCold=%v", ready, shouldCold)
		}
		select {
		case <-dlCtx.Done():
		default:
			t.Fatal("Race 2 regression: expected in-flight sharedDownload context to be cancelled on pending rollback")
		}
	})

	t.Run("prepareInPlaceColdRestart stamps cold-restarted before writing control sentinel", func(t *testing.T) {
		origSentinel := writeControlSentinelFn
		defer func() { writeControlSentinelFn = origSentinel }()

		pod := &corev1.Pod{
			ObjectMeta: metav1.ObjectMeta{
				Name:      "cold-order-pod",
				Namespace: "default",
				UID:       "uid-cold-order",
				Annotations: map[string]string{
					annRestoreFrom: "snap-failed-1",
				},
			},
			Spec: corev1.PodSpec{
				NodeName:   "node-1",
				Containers: []corev1.Container{{Name: "trainer"}},
			},
		}
		kubeClient := k8sfake.NewSimpleClientset(pod)
		agent := &HibernautAgent{
			cfg:       &types.AgentConfig{NodeName: "node-1"},
			rt:        &fakeTestRuntime{pid: 24680},
			clientset: kubeClient,
			log:       logr.Discard(),
		}

		observedMarkedBeforeSentinel := false
		writeControlSentinelFn = func(_ int, _ string, _ []byte) error {
			live, gErr := kubeClient.CoreV1().Pods("default").Get(ctx, "cold-order-pod", metav1.GetOptions{})
			if gErr != nil {
				return gErr
			}
			if live.Annotations["hibernaut.gke.io/cold-restarted"] == "true" && live.Annotations[annRestoreFrom] == "" {
				observedMarkedBeforeSentinel = true
			}
			return nil
		}

		if err := agent.prepareInPlaceColdRestart(ctx, pod, "containerd://ctr-1", "restore exhausted", false); err != nil {
			t.Fatalf("prepareInPlaceColdRestart failed: %v", err)
		}
		if !observedMarkedBeforeSentinel {
			t.Fatal("Pod was NOT stamped cold-restarted with restore-from cleared before sentinel write")
		}
	})

	t.Run("writeFileAtomicSameDir and configureAgentRestConfig", func(t *testing.T) {
		dir := t.TempDir()
		target := filepath.Join(dir, "99-hibernaut-120s.conf")
		if err := writeFileAtomicSameDir(target, []byte("first-v1\n"), 0o644); err != nil {
			t.Fatalf("first writeFileAtomicSameDir: %v", err)
		}
		if err := writeFileAtomicSameDir(target, []byte("second-v2\n"), 0o600); err != nil {
			t.Fatalf("second writeFileAtomicSameDir: %v", err)
		}
		gotBytes, err := os.ReadFile(target)
		if err != nil || string(gotBytes) != "second-v2\n" {
			t.Fatalf("unexpected atomic file contents %q (err=%v)", string(gotBytes), err)
		}
		info, err := os.Stat(target)
		if err != nil || info.Mode().Perm() != 0o600 {
			t.Fatalf("expected file mode 0600, got %v (err=%v)", info.Mode().Perm(), err)
		}
		entries, err := os.ReadDir(dir)
		if err != nil || len(entries) != 1 {
			t.Fatalf("expected zero leftover temp files in %s, got %d entries", dir, len(entries))
		}

		t.Setenv("HIBERNAUT_KUBE_QPS", "")
		t.Setenv("HIBERNAUT_KUBE_BURST", "")
		rc := &rest.Config{}
		configureAgentRestConfig(rc)
		if rc.QPS != 15 || rc.Burst != 30 {
			t.Fatalf("expected default agent QPS=15 Burst=30, got QPS=%v Burst=%d", rc.QPS, rc.Burst)
		}
		t.Setenv("HIBERNAUT_KUBE_QPS", "25")
		t.Setenv("HIBERNAUT_KUBE_BURST", "50")
		configureAgentRestConfig(rc)
		if rc.QPS != 25 || rc.Burst != 50 {
			t.Fatalf("expected overridden agent QPS=25 Burst=50, got QPS=%v Burst=%d", rc.QPS, rc.Burst)
		}
	})

	t.Run("strict CA pinning and transport rotation", func(t *testing.T) {
		ca1PEM, tlsCert1 := generateTestCACertAndServerTLS(t, "hibernaut-ca-1")
		ca2PEM, tlsCert2 := generateTestCACertAndServerTLS(t, "hibernaut-ca-2")

		startServerWithCert := func(cert tls.Certificate) *httptest.Server {
			s := httptest.NewUnstartedServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
				w.WriteHeader(http.StatusOK)
				_, _ = w.Write([]byte("ok"))
			}))
			s.TLS = &tls.Config{Certificates: []tls.Certificate{cert}}
			s.StartTLS()
			t.Cleanup(s.Close)
			return s
		}
		srv1 := startServerWithCert(tlsCert1)
		srv2 := startServerWithCert(tlsCert2)

		authSec := &corev1.Secret{
			ObjectMeta: metav1.ObjectMeta{
				Name:      internalauth.InternalAuthSecretName,
				Namespace: "hibernaut-system",
			},
			Data: map[string][]byte{
				internalauth.SecretKeyPrestopHMAC:  []byte("prestop-secret-key-1234567890"),
				internalauth.SecretKeyManifestHMAC: []byte("manifest-secret-key-1234567890"),
				internalauth.SecretKeyCACert:       ca1PEM,
			},
		}
		kubeClient := k8sfake.NewSimpleClientset(authSec)
		agent := &HibernautAgent{
			podNamespace: "hibernaut-system",
			clientset:    kubeClient,
			log:          logr.Discard(),
		}

		if err := agent.refreshInternalAuthMaterial(ctx, true); err != nil {
			t.Fatalf("refreshInternalAuthMaterial(CA1): %v", err)
		}
		agent.authMu.RLock()
		client1 := agent.controllerHTTPClient
		tr1 := agent.controllerTransport
		agent.authMu.RUnlock()
		if client1 == nil || tr1 == nil || tr1.TLSClientConfig.InsecureSkipVerify {
			t.Fatalf("expected non-nil pinned TLS transport with InsecureSkipVerify=false")
		}

		if resp, err := client1.Get(srv1.URL); err != nil {
			t.Fatalf("expected client1 pinned to CA1 to trust srv1, got: %v", err)
		} else {
			_ = resp.Body.Close()
		}
		if resp, err := client1.Get(srv2.URL); err == nil {
			_ = resp.Body.Close()
			t.Fatal("CA pinning regression: client1 pinned to CA1 trusted certificate signed by untrusted CA2")
		}

		// Rotate Secret ca.crt to CA2 and verify transport rotation rebuilds controllerTransport.
		authSec.Data[internalauth.SecretKeyCACert] = ca2PEM
		if _, err := kubeClient.CoreV1().Secrets("hibernaut-system").Update(ctx, authSec, metav1.UpdateOptions{}); err != nil {
			t.Fatal(err)
		}
		agent.authMu.Lock()
		agent.authLoadedAt = time.Now().Add(-10 * time.Second)
		agent.authMu.Unlock()
		if err := agent.refreshInternalAuthMaterial(ctx, true); err != nil {
			t.Fatalf("refreshInternalAuthMaterial(CA2): %v", err)
		}
		agent.authMu.RLock()
		client2 := agent.controllerHTTPClient
		tr2 := agent.controllerTransport
		agent.authMu.RUnlock()
		if tr2 == nil || tr2 == tr1 {
			t.Fatal("transport rotation regression: expected controllerTransport to be replaced upon CA bundle rotation")
		}
		if resp, err := client2.Get(srv2.URL); err != nil {
			t.Fatalf("expected rotated client2 pinned to CA2 to trust srv2, got: %v", err)
		} else {
			_ = resp.Body.Close()
		}
		if resp, err := client2.Get(srv1.URL); err == nil {
			_ = resp.Body.Close()
			t.Fatal("expected rotated client2 pinned to CA2 to reject retired CA1 server")
		}
	})
}

func TestDualKeyHMACRotationAndActiveRestoreSnapshotProtection(t *testing.T) {
	ctx := context.Background()
	gcsClient, _ := newFakeAgentGCS(t, "test-bkt", "hibernaut")
	gcsClient.NamespaceIsolation = true

	t.Run("dual-key manifest HMAC rotation from Secret verifies previous-key snapshots and signs with primary", func(t *testing.T) {
		oldKey := []byte("previous-rotation-hmac-key-0001")
		newKey := []byte("primary-rotation-hmac-key-00002")

		oldWriter := gcsClient.WithOptions("test-bkt", true).WithNamespace("ml")
		oldWriter.SetManifestHMACKeys(oldKey, nil, true)
		seedAgentCommittedSnapshot(t, oldWriter, "ml", "00aa-snap-oldkey-1000", "trainer", 2048)

		authSec := &corev1.Secret{
			ObjectMeta: metav1.ObjectMeta{
				Name:      internalauth.InternalAuthSecretName,
				Namespace: "hibernaut-system",
			},
			Data: map[string][]byte{
				internalauth.SecretKeyPrestopHMAC:          []byte("prestop-secret-key-1234567890"),
				internalauth.SecretKeyManifestHMAC:         newKey,
				internalauth.SecretKeyPreviousManifestHMAC: oldKey,
			},
		}
		t.Setenv("GCS_REQUIRE_SIGNED_MANIFESTS", "true")
		agent := &HibernautAgent{
			podNamespace: "hibernaut-system",
			clientset:    k8sfake.NewSimpleClientset(authSec),
			gcsClient:    gcsClient,
			log:          logr.Discard(),
		}
		pod := &corev1.Pod{ObjectMeta: metav1.ObjectMeta{Name: "trainer-0", Namespace: "ml"}}
		podClient := agent.clientForPodAndBucket(pod, "test-bkt")
		if _, err := podClient.VerifySnapshotCommitted(ctx, "00aa-snap-oldkey-1000", "trainer"); err != nil {
			t.Fatalf("expected rotated clientForPodAndBucket to accept snapshot signed with previous-manifest-hmac-key, got: %v", err)
		}
	})

	t.Run("persistWorkloadState records ActiveRestoreSnapshotID and ReferencedWorkloadSnapshots protects it", func(t *testing.T) {
		agent := &HibernautAgent{
			gcsClient: gcsClient,
			log:       logr.Discard(),
		}
		pod := &corev1.Pod{
			ObjectMeta: metav1.ObjectMeta{
				Name:      "worker-0",
				Namespace: "ml",
				Labels: map[string]string{
					labelEnabled: "true",
					"job-name":   "train-job",
				},
				OwnerReferences: []metav1.OwnerReference{{
					APIVersion: "batch/v1",
					Kind:       "Job",
					Name:       "train-job",
					UID:        "uid-train-job",
					Controller: ptr.To(true), BlockOwnerDeletion: ptr.To(true),
				}},
			},
		}
		sm := &unstructured.Unstructured{
			Object: map[string]interface{}{
				"apiVersion": "hibernaut.gke.io/v1alpha1",
				"kind":       "Hibernaut",
				"metadata": map[string]interface{}{
					"name":      "train-job",
					"namespace": "ml",
				},
				"status": map[string]interface{}{
					"phase":                   "Restoring",
					"lastSnapshotID":          "00bb-snap-latest-2000",
					"snapshotBucket":          "test-bkt",
					"activeRestoreSnapshotID": "00cc-snap-nminus2-1900",
					"preemptionCount":         int64(2),
				},
			},
		}
		agent.persistWorkloadState(ctx, pod, sm, "trainer", "00bb-snap-latest-2000", "test-bkt", "", "", "Restoring")

		refs, err := gcsClient.ReferencedWorkloadSnapshots(ctx, 24*time.Hour)
		if err != nil {
			t.Fatalf("ReferencedWorkloadSnapshots: %v", err)
		}
		if !refs["00cc-snap-nminus2-1900"] {
			t.Fatalf("expected ActiveRestoreSnapshotID to be protected in ReferencedWorkloadSnapshots, got: %v", refs)
		}
	})
}

func TestTerminalFailedAndUnrestoredPlaceholderCaptureGuards(t *testing.T) {
	ctx := context.Background()
	listKinds := map[schema.GroupVersionResource]string{
		hibernautGVR:  "HibernautList",
		jobSetGVR:     "JobSetList",
		pyTorchJobGVR: "PyTorchJobList",
	}

	t.Run("classifyCaptureIntent skips capture when Hibernaut CR is already in terminal Failed phase", func(t *testing.T) {
		pod := &corev1.Pod{
			ObjectMeta: metav1.ObjectMeta{
				Name:      "a6-noncoop-trainer-0-0-abc",
				Namespace: "default",
				UID:       "uid-failed-pod",
				Labels: map[string]string{
					labelEnabled: "true",
					"job-name":   "a6-noncoop-trainer-0",
				},
				OwnerReferences: []metav1.OwnerReference{{
					APIVersion: "batch/v1",
					Kind:       "Job",
					Name:       "a6-noncoop-trainer-0",
					UID:        "uid-failed-job",
					Controller: ptr.To(true), BlockOwnerDeletion: ptr.To(true),
				}},
			},
		}
		sm := &unstructured.Unstructured{
			Object: map[string]interface{}{
				"apiVersion": "hibernaut.gke.io/v1alpha1",
				"kind":       "Hibernaut",
				"metadata": map[string]interface{}{
					"name":      "a6-noncoop-trainer-0",
					"namespace": "default",
				},
				"status": map[string]interface{}{
					"phase":   "Failed",
					"message": "Terminal restore failure under fallback-policy=Fail",
				},
			},
		}
		agent := &HibernautAgent{
			cfg:       &types.AgentConfig{NodeName: "gpu-node-1"},
			clientset: k8sfake.NewSimpleClientset(pod),
			dynClient: dynamicfake.NewSimpleDynamicClientWithCustomListKinds(runtime.NewScheme(), listKinds, sm),
			log:       logr.Discard(),
		}
		for _, reason := range []string{"KubeletPreStopHook", "SimulatedPreemption", "PodEviction"} {
			if intent := agent.classifyCaptureIntent(ctx, pod, reason); intent.shouldCapture {
				t.Fatalf("expected shouldCapture=false for reason=%s when Hibernaut CR is Failed, got %+v", reason, intent)
			}
		}
	})

	t.Run("classifyCaptureIntent skips un-restored placeholder pod and allows restored pod", func(t *testing.T) {
		unrestoredPod := &corev1.Pod{
			ObjectMeta: metav1.ObjectMeta{
				Name:      "repl-pod-unrestored",
				Namespace: "default",
				UID:       "uid-placeholder-1",
				Labels: map[string]string{
					labelEnabled: "true",
					"job-name":   "train-job",
				},
				OwnerReferences: []metav1.OwnerReference{{
					APIVersion: "batch/v1",
					Kind:       "Job",
					Name:       "train-job",
					UID:        "uid-train-job",
					Controller: ptr.To(true), BlockOwnerDeletion: ptr.To(true),
				}},
				Annotations: map[string]string{
					annRestoreFrom: "abcd-snap-1000",
				},
			},
		}
		agent := &HibernautAgent{
			cfg:       &types.AgentConfig{NodeName: "gpu-node-2"},
			clientset: k8sfake.NewSimpleClientset(unrestoredPod),
			dynClient: dynamicfake.NewSimpleDynamicClientWithCustomListKinds(runtime.NewScheme(), listKinds),
			resumedAt: make(map[string]time.Time),
			log:       logr.Discard(),
		}
		if intent := agent.classifyCaptureIntent(ctx, unrestoredPod, "KubeletPreStopHook"); intent.shouldCapture {
			t.Fatalf("expected shouldCapture=false for un-restored placeholder pod, got %+v", intent)
		}

		// Once in-memory restore completes (even before annRestoreDone API patch lands), second-hop capture is allowed.
		agent.mu.Lock()
		agent.resumedAt["uid-placeholder-1"] = time.Now()
		agent.mu.Unlock()
		if intent := agent.classifyCaptureIntent(ctx, unrestoredPod, "SimulatedPreemption"); !intent.shouldCapture {
			t.Fatalf("expected shouldCapture=true after in-memory restore completion, got %+v", intent)
		}
	})

	t.Run("updateHibernautWithStatus refuses to overwrite terminal Failed or Completed phase", func(t *testing.T) {
		pod := &corev1.Pod{
			ObjectMeta: metav1.ObjectMeta{
				Name:      "worker-0",
				Namespace: "default",
				Labels: map[string]string{
					labelEnabled: "true",
					"job-name":   "train-job-terminal",
				},
				OwnerReferences: []metav1.OwnerReference{{
					APIVersion: "batch/v1",
					Kind:       "Job",
					Name:       "train-job-terminal",
					UID:        "uid-train-job-terminal",
					Controller: ptr.To(true), BlockOwnerDeletion: ptr.To(true),
				}},
			},
		}
		sm := &unstructured.Unstructured{
			Object: map[string]interface{}{
				"apiVersion": "hibernaut.gke.io/v1alpha1",
				"kind":       "Hibernaut",
				"metadata": map[string]interface{}{
					"name":      "train-job-terminal",
					"namespace": "default",
				},
				"status": map[string]interface{}{
					"phase":   "Failed",
					"message": "Original terminal failure",
				},
			},
		}
		dynClient := dynamicfake.NewSimpleDynamicClientWithCustomListKinds(runtime.NewScheme(), listKinds, sm)
		agent := &HibernautAgent{
			cfg:       &types.AgentConfig{NodeName: "gpu-node-1"},
			dynClient: dynClient,
			log:       logr.Discard(),
		}
		got, err := agent.updateHibernautWithStatus(ctx, pod, map[string]interface{}{
			"phase":   "Suspended",
			"message": "Spurious rollback from terminated placeholder preStop",
		}, true)
		if err != nil {
			t.Fatalf("updateHibernautWithStatus: %v", err)
		}
		gotPhase, _, _ := unstructured.NestedString(got.Object, "status", "phase")
		if gotPhase != "Failed" {
			t.Fatalf("expected terminal phase Failed to be preserved, got %q", gotPhase)
		}
		fetched, err := dynClient.Resource(hibernautGVR).Namespace("default").Get(ctx, "train-job-terminal", metav1.GetOptions{})
		if err != nil {
			t.Fatal(err)
		}
		persistedPhase, _, _ := unstructured.NestedString(fetched.Object, "status", "phase")
		persistedMsg, _, _ := unstructured.NestedString(fetched.Object, "status", "message")
		if persistedPhase != "Failed" || persistedMsg != "Original terminal failure" {
			t.Fatalf("persisted status = (%q, %q), want (Failed, Original terminal failure)", persistedPhase, persistedMsg)
		}
	})
}

func TestAgentLifecyclePrestopWatchdogAndFixedIdentity(t *testing.T) {
	ctx := context.Background()
	listKinds := map[schema.GroupVersionResource]string{
		hibernautGVR:  "HibernautList",
		jobSetGVR:     "JobSetList",
		pyTorchJobGVR: "PyTorchJobList",
	}

	t.Run("and dynamic kubelet grace budget and 99-zz-hibernaut.conf", func(t *testing.T) {
		tmpDir := t.TempDir()
		raw120 := "kind: KubeletConfiguration\nshutdownGracePeriod: 120s\nshutdownGracePeriodCriticalPods: 5s\n"
		nonCrit, ok := parseKubeletNonCriticalGrace(raw120)
		if !ok || nonCrit != 115*time.Second {
			t.Fatalf("parseKubeletNonCriticalGrace = (%v, %v), want (115s, true)", nonCrit, ok)
		}

		// Patching a short 30s/10s config produces 120s / 5s (115s non-critical) without restarting when already >= 110s.
		updated, changed := patchKubeletGracefulShutdownConfig("shutdownGracePeriod: 30s\nshutdownGracePeriodCriticalPods: 10s\n")
		if !changed {
			t.Fatalf("patchKubeletGracefulShutdownConfig(short) changed = false, want true")
		}
		patchedNonCrit, ok := parseKubeletNonCriticalGrace(updated)
		if !ok || patchedNonCrit != 115*time.Second {
			t.Fatalf("patched non-critical grace = (%v, %v), want (115s, true)", patchedNonCrit, ok)
		}

		kubeletCfg := filepath.Join(tmpDir, "kubelet-config.yaml")
		if err := os.WriteFile(kubeletCfg, []byte(raw120), 0o644); err != nil {
			t.Fatal(err)
		}
		origKubeletPath := hostKubeletConfigPath
		origLogindDir := hostLogindDropInDir
		origRestartFn := restartHostKubeletFn
		origSignalFn := signalHostLogindFn
		t.Cleanup(func() {
			hostKubeletConfigPath = origKubeletPath
			hostLogindDropInDir = origLogindDir
			restartHostKubeletFn = origRestartFn
			signalHostLogindFn = origSignalFn
		})
		hostKubeletConfigPath = kubeletCfg
		t.Setenv("HIBERNAUT_SPOT_CAPTURE_TIMEOUT_SECONDS", "110")

		agent := &HibernautAgent{
			cfg:       &types.AgentConfig{NodeName: "gpu-node-1"},
			clientset: k8sfake.NewSimpleClientset(),
			log:       logr.Discard(),
		}
		pod := &corev1.Pod{ObjectMeta: metav1.ObjectMeta{Name: "p1", Namespace: "default"}}
		// With 120s/5s -> 115s non-critical grace, dynamic Spot ceiling is min(110s, 115s - 8s) = 107s!
		budget := agent.computeCaptureTimeout(pod, captureIntent{shouldCapture: true, preemptedNode: "gpu-node-1", reasonLabel: "GCESpotPreemption"}, "GCESpotPreemption")
		if budget != 107*time.Second {
			t.Fatalf("computeCaptureTimeout = %v, want 107s", budget)
		}

		// 99-zz-hibernaut.conf removes legacy 99-hibernaut-120s.conf and NEVER touches 99-kubelet.conf.
		shortKubeletFile := filepath.Join(tmpDir, "short-kubelet.yaml")
		_ = os.WriteFile(shortKubeletFile, []byte("shutdownGracePeriod: 30s\nshutdownGracePeriodCriticalPods: 10s\n"), 0o644)
		hostKubeletConfigPath = shortKubeletFile
		logindDir := filepath.Join(tmpDir, "logind.conf.d")
		_ = os.MkdirAll(logindDir, 0o755)
		legacyConf := filepath.Join(logindDir, "99-hibernaut-120s.conf")
		kubeletLogindConf := filepath.Join(logindDir, "99-kubelet.conf")
		_ = os.WriteFile(legacyConf, []byte("[Login]\nInhibitDelayMaxSec=120s\n"), 0o644)
		_ = os.WriteFile(kubeletLogindConf, []byte("[Login]\nInhibitDelayMaxSec=30s\n"), 0o644)
		hostLogindDropInDir = logindDir
		restartHostKubeletFn = func() error { return nil }
		signalHostLogindFn = func() error { return nil }
		t.Setenv("HIBERNAUT_AUTO_PATCH_KUBELET", "true")

		agent.ensureNodeKubeletGracefulShutdown(ctx)
		if _, err := os.Stat(legacyConf); !os.IsNotExist(err) {
			t.Fatalf("expected legacy 99-hibernaut-120s.conf to be removed, stat err=%v", err)
		}
		zzRaw, err := os.ReadFile(filepath.Join(logindDir, "99-zz-hibernaut.conf"))
		if err != nil || !strings.Contains(string(zzRaw), "InhibitDelayMaxSec=150s") {
			t.Fatalf("expected 99-zz-hibernaut.conf with InhibitDelayMaxSec=150s, got %q err=%v", string(zzRaw), err)
		}
		kRaw, _ := os.ReadFile(kubeletLogindConf)
		if string(kRaw) != "[Login]\nInhibitDelayMaxSec=30s\n" {
			t.Fatalf("99-kubelet.conf must NEVER be modified, got %q", string(kRaw))
		}
	})

	t.Run("X-OPS-INHIBIT active-only shutdown inhibitor lifecycle", func(t *testing.T) {
		origStart := startShutdownInhibitorFn
		t.Cleanup(func() { startShutdownInhibitorFn = origStart })
		acquires := 0
		releases := 0
		startShutdownInhibitorFn = func(inhibitCtx context.Context) <-chan struct{} {
			acquires++
			done := make(chan struct{})
			go func() {
				<-inhibitCtx.Done()
				releases++
				close(done)
			}()
			return done
		}
		agent := &HibernautAgent{log: logr.Discard()}
		agent.syncShutdownInhibitor(false)
		if acquires != 0 {
			t.Fatalf("expected 0 inhibitor acquisitions when idle, got %d", acquires)
		}
		agent.syncShutdownInhibitor(true)
		agent.syncShutdownInhibitor(true)
		if acquires != 1 || releases != 0 {
			t.Fatalf("expected 1 acquisition while active, got acquires=%d releases=%d", acquires, releases)
		}
		agent.syncShutdownInhibitor(false)
		if releases != 1 {
			t.Fatalf("expected inhibitor release when returning to idle, got releases=%d", releases)
		}
	})

	t.Run("fail-closed verifyAuthorizedRestoreSnapshot and Live Bug 3 pending restore deadline", func(t *testing.T) {
		jobA := &batchv1.Job{
			ObjectMeta: metav1.ObjectMeta{Name: "job-a", Namespace: "default", UID: "uid-job-a"},
		}
		pod := &corev1.Pod{
			ObjectMeta: metav1.ObjectMeta{
				Name:              "job-a-repl",
				Namespace:         "default",
				CreationTimestamp: metav1.NewTime(time.Now().Add(-150 * time.Second)),
				Labels:            map[string]string{labelEnabled: "true", "batch.kubernetes.io/job-name": "job-a"},
				OwnerReferences: []metav1.OwnerReference{{
					APIVersion: "batch/v1",
					Kind:       "Job",
					Name:       "job-a",
					UID:        "uid-job-a",
					Controller: ptr.To(true), BlockOwnerDeletion: ptr.To(true),
				}},
				Annotations: map[string]string{"hibernaut.gke.io/injected": "true"},
			},
		}
		// Missing Hibernaut CR MUST fail closed even when hibernaut.gke.io/injected == "true"!
		agentMissing := &HibernautAgent{
			cfg:       &types.AgentConfig{NodeName: "gpu-node-1"},
			clientset: k8sfake.NewSimpleClientset(jobA, pod),
			dynClient: dynamicfake.NewSimpleDynamicClientWithCustomListKinds(runtime.NewScheme(), listKinds),
			log:       logr.Discard(),
		}
		err := agentMissing.verifyAuthorizedRestoreSnapshot(ctx, pod, "abcd-job-a-100")
		if err == nil || !isUnauthorizedRestoreSnapshotError(err) {
			t.Fatalf("expected unauthorized restore error when Hibernaut CR is missing, got %v", err)
		}

		// Empty status snapshot IDs MUST also fail closed!
		emptySM := &unstructured.Unstructured{
			Object: map[string]interface{}{
				"apiVersion": "hibernaut.gke.io/v1alpha1",
				"kind":       "Hibernaut",
				"metadata": map[string]interface{}{
					"name":      "job-a",
					"namespace": "default",
					"ownerReferences": []interface{}{
						map[string]interface{}{
							"apiVersion": "batch/v1",
							"kind":       "Job",
							"name":       "job-a",
							"uid":        "uid-job-a",
							"controller": true,
						},
					},
				},
				"spec": map[string]interface{}{
					"workloadKind": "Job",
					"workloadName": "job-a",
				},
				"status": map[string]interface{}{"phase": "Running"},
			},
		}
		agentEmpty := &HibernautAgent{
			cfg:       &types.AgentConfig{NodeName: "gpu-node-1"},
			clientset: k8sfake.NewSimpleClientset(jobA, pod),
			dynClient: dynamicfake.NewSimpleDynamicClientWithCustomListKinds(runtime.NewScheme(), listKinds, emptySM),
			log:       logr.Discard(),
		}
		err = agentEmpty.verifyAuthorizedRestoreSnapshot(ctx, pod, "abcd-job-a-100")
		if err == nil || !isUnauthorizedRestoreSnapshotError(err) {
			t.Fatalf("expected unauthorized restore error when Hibernaut CR has no authorized snapshot IDs, got %v", err)
		}

		// Live Bug #3 / resolvePendingRestoreInfo does NOT abort at 120s when captureDeadline is in the future!
		snapSM := &unstructured.Unstructured{
			Object: map[string]interface{}{
				"apiVersion": "hibernaut.gke.io/v1alpha1",
				"kind":       "Hibernaut",
				"metadata":   map[string]interface{}{"name": "job-a", "namespace": "default"},
				"status": map[string]interface{}{
					"phase":                "Snapshotting",
					"inProgressSnapshotID": "abcd-job-a-200",
					"captureDeadline":      time.Now().Add(45 * time.Second).UTC().Format(time.RFC3339),
				},
			},
		}
		agentPending := &HibernautAgent{
			cfg:       &types.AgentConfig{NodeName: "gpu-node-2"},
			dynClient: dynamicfake.NewSimpleDynamicClientWithCustomListKinds(runtime.NewScheme(), listKinds, snapSM),
			log:       logr.Discard(),
		}
		_, _, inProg, _, ready, cold := agentPending.resolvePendingRestoreInfo(ctx, pod, "abcd-job-a-200")
		if ready || cold || inProg != "abcd-job-a-200" {
			t.Fatalf("expected pending restore at 150s pod age with active captureDeadline to keep waiting, got ready=%v cold=%v inProg=%q", ready, cold, inProg)
		}
	})

	t.Run("and skip container restart without shutdown and never cordon on SimulatedPreemption", func(t *testing.T) {
		origRepoll := prestopShutdownRepollDelay
		origSchedPath := hostSystemdShutdownScheduledPath
		origStoppingFn := hostSystemStateStoppingFn
		t.Cleanup(func() {
			prestopShutdownRepollDelay = origRepoll
			hostSystemdShutdownScheduledPath = origSchedPath
			hostSystemStateStoppingFn = origStoppingFn
		})
		prestopShutdownRepollDelay = 0
		hostSystemdShutdownScheduledPath = filepath.Join(t.TempDir(), "no-shutdown-scheduled")
		hostSystemStateStoppingFn = func(context.Context) bool { return false }

		job := &batchv1.Job{
			ObjectMeta: metav1.ObjectMeta{Name: "active-job", Namespace: "default", UID: "uid-aj"},
			Spec:       batchv1.JobSpec{Suspend: ptr.To(false)},
		}
		pod := &corev1.Pod{
			ObjectMeta: metav1.ObjectMeta{
				Name:      "active-job-0",
				Namespace: "default",
				UID:       "uid-aj-0",
				Labels:    map[string]string{labelEnabled: "true", "batch.kubernetes.io/job-name": "active-job"},
				OwnerReferences: []metav1.OwnerReference{{
					APIVersion: "batch/v1",
					Kind:       "Job",
					Name:       "active-job",
					UID:        "uid-aj",
					Controller: ptr.To(true), BlockOwnerDeletion: ptr.To(true),
				}},
			},
			Spec: corev1.PodSpec{NodeName: "gpu-node-1", Containers: []corev1.Container{{Name: "trainer"}}},
		}
		sm := &unstructured.Unstructured{
			Object: map[string]interface{}{
				"apiVersion": "hibernaut.gke.io/v1alpha1",
				"kind":       "Hibernaut",
				"metadata":   map[string]interface{}{"name": "active-job", "namespace": "default"},
				"status":     map[string]interface{}{"phase": "Running"},
			},
		}
		agent := &HibernautAgent{
			cfg:       &types.AgentConfig{NodeName: "gpu-node-1"},
			clientset: k8sfake.NewSimpleClientset(job, pod),
			dynClient: dynamicfake.NewSimpleDynamicClientWithCustomListKinds(runtime.NewScheme(), listKinds, sm),
			log:       logr.Discard(),
		}

		// Container restart / liveness probe failure (DeletionTimestamp == nil, host not stopping) -> skipped!
		if intent := agent.classifyCaptureIntent(ctx, pod, "KubeletPreStopHook"); intent.shouldCapture {
			t.Fatalf("expected to skip preStop when DeletionTimestamp==nil and host is healthy, got %+v", intent)
		}

		// Verified systemd scheduled shutdown (e.g. DWS Flex-Start maxRunDuration) -> GracefulNodeShutdown capture!
		schedFile := filepath.Join(t.TempDir(), "scheduled")
		_ = os.WriteFile(schedFile, []byte("USEC=12345\nMODE=poweroff\n"), 0o644)
		hostSystemdShutdownScheduledPath = schedFile
		intent := agent.classifyCaptureIntent(ctx, pod, "KubeletPreStopHook")
		if !intent.shouldCapture || intent.preemptedNode != "gpu-node-1" || intent.reasonLabel != "KubeletPreStopHook" {
			t.Fatalf("expected verified host shutdown to trigger GracefulNodeShutdown capture, got %+v", intent)
		}

		// SimulatedPreemption must NEVER set preemptedNode (healthy node is not cordoned).
		simIntent := agent.classifyCaptureIntent(ctx, pod, "SimulatedPreemption")
		if !simIntent.shouldCapture || simIntent.preemptedNode != "" {
			t.Fatalf("expected SimulatedPreemption to leave preemptedNode empty, got %+v", simIntent)
		}
	})

	t.Run("FixedPodIdentity skips pre-dump disownment and calls delete-fixed-identity-pod post-commit", func(t *testing.T) {
		var actionsMu sync.Mutex
		var actionsCalled []string
		proxySrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			var req internalauth.AgentActionRequest
			_ = json.NewDecoder(r.Body).Decode(&req)
			actionsMu.Lock()
			actionsCalled = append(actionsCalled, req.Action)
			actionsMu.Unlock()
			_ = json.NewEncoder(w).Encode(internalauth.AgentActionResponse{OK: true})
		}))
		defer proxySrv.Close()

		stsPod := &corev1.Pod{
			ObjectMeta: metav1.ObjectMeta{
				Name:      "trainer-sts-0",
				Namespace: "default",
				UID:       "uid-sts-pod-0",
				Labels: map[string]string{
					labelEnabled:                   "true",
					workload.LabelAllowStatefulSet: "true",
				},
				OwnerReferences: []metav1.OwnerReference{{
					APIVersion: "apps/v1",
					Kind:       "StatefulSet",
					Name:       "trainer-sts",
					UID:        "uid-sts-1",
					Controller: ptr.To(true), BlockOwnerDeletion: ptr.To(true),
				}},
			},
		}
		sm := &unstructured.Unstructured{
			Object: map[string]interface{}{
				"apiVersion": "hibernaut.gke.io/v1alpha1",
				"kind":       "Hibernaut",
				"metadata":   map[string]interface{}{"name": "sts-trainer-sts-0", "namespace": "default"},
				"status":     map[string]interface{}{"phase": "Running", "currentNode": "gpu-node-1"},
			},
		}
		tokFile := filepath.Join(t.TempDir(), "sa-token")
		_ = os.WriteFile(tokFile, []byte("fake-sa-jwt"), 0o600)
		agent := &HibernautAgent{
			cfg:                        &types.AgentConfig{NodeName: "gpu-node-1"},
			clientset:                  k8sfake.NewSimpleClientset(stsPod),
			dynClient:                  dynamicfake.NewSimpleDynamicClientWithCustomListKinds(runtime.NewScheme(), listKinds, sm),
			controllerServiceURL:       proxySrv.URL,
			customControllerHTTPClient: proxySrv.Client(),
			saTokenPath:                tokFile,
			log:                        logr.Discard(),
		}

		waitPre := agent.startPreDumpMetadataTasks(ctx, stsPod, map[string]interface{}{
			"phase":                "Snapshotting",
			"inProgressSnapshotID": "1234-trainer-sts-0-99",
		}, "preempting", true)
		_ = waitPre(ctx)
		if len(actionsCalled) != 0 {
			t.Fatalf("FixedPodIdentity StatefulSet pod must NOT call disown-pod pre-dump, got actions=%v", actionsCalled)
		}

		agent.disownAndDeletePod(ctx, stsPod)
		if len(actionsCalled) != 1 || actionsCalled[0] != internalauth.ActionDeleteFixedIdentityPod {
			t.Fatalf("expected post-commit ActionDeleteFixedIdentityPod, got %v", actionsCalled)
		}
	})

	t.Run("tri-state CAS promotion and markPodRestoreDone retries plus sentinel check", func(t *testing.T) {
		pod := &corev1.Pod{
			ObjectMeta: metav1.ObjectMeta{
				Name:      "cas-job-0",
				Namespace: "default",
				UID:       "uid-cas-0",
				Labels:    map[string]string{labelEnabled: "true", "batch.kubernetes.io/job-name": "cas-job"},
				OwnerReferences: []metav1.OwnerReference{{
					APIVersion: "batch/v1",
					Kind:       "Job",
					Name:       "cas-job",
					UID:        "uid-cas-job",
					Controller: ptr.To(true), BlockOwnerDeletion: ptr.To(true),
				}},
			},
		}
		// Watchdog already moved phase to Running (ColdRestart): CAS returns promoteAbortedByWatchdog!
		watchdogSM := &unstructured.Unstructured{
			Object: map[string]interface{}{
				"apiVersion": "hibernaut.gke.io/v1alpha1",
				"kind":       "Hibernaut",
				"metadata":   map[string]interface{}{"name": "cas-job", "namespace": "default"},
				"status":     map[string]interface{}{"phase": "Running (ColdRestart)"},
			},
		}
		agentWD := &HibernautAgent{
			cfg:       &types.AgentConfig{NodeName: "gpu-node-1"},
			dynClient: dynamicfake.NewSimpleDynamicClientWithCustomListKinds(runtime.NewScheme(), listKinds, watchdogSM),
			log:       logr.Discard(),
		}
		_, outcome := agentWD.casPromoteCommittedCapture(ctx, pod, "abcd-cas-1", map[string]interface{}{"phase": "Migrating"})
		if outcome != promoteAbortedByWatchdog {
			t.Fatalf("expected promoteAbortedByWatchdog when watchdog advanced phase to Running (ColdRestart), got %v", outcome)
		}

		// Transient API Server 503 on UpdateStatus returns promoteFailedTransient (NOT watchdog abort!).
		snapSM := &unstructured.Unstructured{
			Object: map[string]interface{}{
				"apiVersion": "hibernaut.gke.io/v1alpha1",
				"kind":       "Hibernaut",
				"metadata":   map[string]interface{}{"name": "cas-job", "namespace": "default"},
				"status": map[string]interface{}{
					"phase":                "Snapshotting",
					"inProgressSnapshotID": "abcd-cas-1",
				},
			},
		}
		transientDyn := dynamicfake.NewSimpleDynamicClientWithCustomListKinds(runtime.NewScheme(), listKinds, snapSM)
		transientDyn.PrependReactor("update", "hibernauts", func(_ k8stesting.Action) (bool, runtime.Object, error) {
			return true, nil, apierrors.NewServiceUnavailable("apiserver overloaded")
		})
		agentTrans := &HibernautAgent{
			cfg:       &types.AgentConfig{NodeName: "gpu-node-1"},
			dynClient: transientDyn,
			log:       logr.Discard(),
		}
		_, outcome = agentTrans.casPromoteCommittedCapture(ctx, pod, "abcd-cas-1", map[string]interface{}{"phase": "Migrating"})
		if outcome != promoteFailedTransient {
			t.Fatalf("expected promoteFailedTransient on transient UpdateStatus error, got %v", outcome)
		}

		// markPodRestoreDone retries transient proxy errors and succeeds on attempt 3.
		attempts := 0
		proxySrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
			attempts++
			if attempts < 3 {
				w.WriteHeader(http.StatusServiceUnavailable)
				_, _ = w.Write([]byte("temporary apiserver error"))
				return
			}
			_ = json.NewEncoder(w).Encode(internalauth.AgentActionResponse{OK: true})
		}))
		defer proxySrv.Close()
		tokFile := filepath.Join(t.TempDir(), "sa-token")
		_ = os.WriteFile(tokFile, []byte("fake-sa-jwt"), 0o600)
		agentRetry := &HibernautAgent{
			cfg:                        &types.AgentConfig{NodeName: "gpu-node-1"},
			controllerServiceURL:       proxySrv.URL,
			customControllerHTTPClient: proxySrv.Client(),
			saTokenPath:                tokFile,
			log:                        logr.Discard(),
		}
		agentRetry.markPodRestoreDone(ctx, pod, "abcd-cas-1")
		if attempts != 3 {
			t.Fatalf("expected markPodRestoreDone to retry until attempt 3 succeeded, got %d attempts", attempts)
		}

		// checkPodAlreadyRestored detects host kubelet emptyDir restore-complete sentinel even when annotation is missing!
		origPodsDir := hostKubeletPodsDir
		t.Cleanup(func() { hostKubeletPodsDir = origPodsDir })
		fakeKubeletPods := t.TempDir()
		hostKubeletPodsDir = fakeKubeletPods
		sentinelDir := filepath.Join(fakeKubeletPods, string(pod.UID), "volumes/kubernetes.io~empty-dir", podcontract.SnapshotControlVolumeName)
		_ = os.MkdirAll(sentinelDir, 0o755)
		_ = os.WriteFile(filepath.Join(sentinelDir, podcontract.RestoreCompleteFile), []byte("ok\n"), 0o644)
		already, cErr := agentRetry.checkPodAlreadyRestored(ctx, pod)
		if cErr != nil || !already {
			t.Fatalf("expected checkPodAlreadyRestored=true from kubelet emptyDir restore-complete sentinel, got (%v, %v)", already, cErr)
		}
	})
}

func TestMultiPodScalingMemcgRefCountedSlotsAndNodeReadyUncordon(t *testing.T) {
	ctx := context.Background()

	t.Run("elevateMemcgForEvacuation skips 0-GPU pods, scales by VRAM/GPU count, and restoreMemcgLimits is idempotent", func(t *testing.T) {
		origMeminfo := hostProcMeminfoPath
		origCgRoot := hostCgroupRootPath
		origResolve := resolveCgroupRootFromHostPIDFn
		origWrite := writeCgroupMemoryMaxFn
		origVRAM := queryPodVRAMUsedBytesFn
		t.Cleanup(func() {
			hostProcMeminfoPath = origMeminfo
			hostCgroupRootPath = origCgRoot
			resolveCgroupRootFromHostPIDFn = origResolve
			writeCgroupMemoryMaxFn = origWrite
			queryPodVRAMUsedBytesFn = origVRAM
		})

		memFile := filepath.Join(t.TempDir(), "meminfo")
		// 512 GiB MemAvailable
		_ = os.WriteFile(memFile, []byte("MemTotal: 536870912 kB\nMemAvailable: 536870912 kB\n"), 0o644)
		hostProcMeminfoPath = memFile

		cgRoot := t.TempDir()
		hostCgroupRootPath = cgRoot
		podRel := "kubepods.slice/kubepods-pod123.slice"
		ctrRel := filepath.Join(podRel, "cri-containerd-abc.scope")
		_ = os.MkdirAll(filepath.Join(cgRoot, ctrRel), 0o755)
		const giB = int64(1024 * 1024 * 1024)
		_ = os.WriteFile(filepath.Join(cgRoot, podRel, "memory.max"), []byte(strconv.FormatInt(16*giB, 10)+"\n"), 0o644)
		_ = os.WriteFile(filepath.Join(cgRoot, podRel, "memory.current"), []byte(strconv.FormatInt(8*giB, 10)+"\n"), 0o644)
		_ = os.WriteFile(filepath.Join(cgRoot, ctrRel, "memory.max"), []byte(strconv.FormatInt(16*giB, 10)+"\n"), 0o644)
		_ = os.WriteFile(filepath.Join(cgRoot, ctrRel, "memory.current"), []byte(strconv.FormatInt(8*giB, 10)+"\n"), 0o644)

		resolveCgroupRootFromHostPIDFn = func(int) (string, error) { return "/" + ctrRel, nil }
		writeCgroupMemoryMaxFn = func(path string, data []byte) error { return os.WriteFile(path, data, 0o644) }
		queryPodVRAMUsedBytesFn = func(context.Context, *corev1.Pod, int) (int64, bool) { return 20 * giB, true }

		agent := &HibernautAgent{
			cfg: &types.AgentConfig{NodeName: "gpu-node-1"},
			rt:  &fakeTestRuntime{pid: 9001},
			log: logr.Discard(),
		}

		// 0-GPU pod without annotation -> must skip memcg elevation completely!
		cpuPod := &corev1.Pod{
			ObjectMeta: metav1.ObjectMeta{Name: "cpu-pod", Namespace: "default"},
			Spec:       corev1.PodSpec{Containers: []corev1.Container{{Name: "worker"}}},
		}
		if entries := agent.elevateMemcgForEvacuation(ctx, cpuPod, "ctr-cpu"); len(entries) != 0 {
			t.Fatalf("expected 0-GPU pod to skip memcg elevation, got %+v", entries)
		}

		// 1-GPU pod with 20 GiB live VRAM -> reserves 20 GiB + 5 GiB (25%) = 25 GiB (instead of 192 GiB)!
		gpuPod := &corev1.Pod{
			ObjectMeta: metav1.ObjectMeta{Name: "gpu-pod-1", Namespace: "default"},
			Spec: corev1.PodSpec{
				Containers: []corev1.Container{{
					Name: "trainer",
					Resources: corev1.ResourceRequirements{
						Limits: corev1.ResourceList{"nvidia.com/gpu": resource.MustParse("1")},
					},
				}},
			},
		}
		entries := agent.elevateMemcgForEvacuation(ctx, gpuPod, "ctr-gpu")
		if len(entries) == 0 || agent.memcgReservedBytes != 25*giB {
			t.Fatalf("expected VRAM-proportional 25 GiB reservation, got entries=%d reserved=%d", len(entries), agent.memcgReservedBytes)
		}
		// Calling restoreMemcgLimits twice (explicit + defer) must be idempotent and leave reservedBytes == 0.
		agent.restoreMemcgLimits(gpuPod, entries)
		agent.restoreMemcgLimits(gpuPod, entries)
		if agent.memcgReservedBytes != 0 {
			t.Fatalf("expected memcgReservedBytes=0 after double restoreMemcgLimits, got %d", agent.memcgReservedBytes)
		}
	})

	t.Run("waitForRestoreSlot shares ref-counted lease across prestage and restorePodOnce", func(t *testing.T) {
		var acquireHits, releaseHits atomic.Int32
		proxySrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			var raw map[string]interface{}
			_ = json.NewDecoder(r.Body).Decode(&raw)
			switch raw["action"] {
			case workload.ActionAcquireRestoreSlot:
				acquireHits.Add(1)
				_ = json.NewEncoder(w).Encode(workload.RestoreSlotResponse{
					AgentActionResponse: internalauth.AgentActionResponse{OK: true},
					Granted:             true,
					WaveActive:          true,
				})
			case workload.ActionReleaseRestoreSlot:
				releaseHits.Add(1)
				_ = json.NewEncoder(w).Encode(workload.RestoreSlotResponse{
					AgentActionResponse: internalauth.AgentActionResponse{OK: true},
					Granted:             true,
				})
			default:
				_ = json.NewEncoder(w).Encode(internalauth.AgentActionResponse{OK: true})
			}
		}))
		defer proxySrv.Close()

		tokFile := filepath.Join(t.TempDir(), "sa-tok")
		_ = os.WriteFile(tokFile, []byte("jwt"), 0o600)
		pod := &corev1.Pod{
			ObjectMeta: metav1.ObjectMeta{Name: "slot-pod-0", Namespace: "default", UID: "uid-slot-0"},
			Spec:       corev1.PodSpec{NodeName: "gpu-node-1", Containers: []corev1.Container{{Name: "trainer"}}},
			Status:     corev1.PodStatus{Phase: corev1.PodRunning},
		}
		agent := &HibernautAgent{
			cfg:                        &types.AgentConfig{NodeName: "gpu-node-1"},
			clientset:                  k8sfake.NewSimpleClientset(pod),
			controllerServiceURL:       proxySrv.URL,
			customControllerHTTPClient: proxySrv.Client(),
			saTokenPath:                tokFile,
			activeSlotLeases:           make(map[string]*agentRestoreSlotLease),
			log:                        logr.Discard(),
		}

		relPrestage, err := agent.waitForRestoreSlot(ctx, pod, "abcd-snap-slot")
		if err != nil {
			t.Fatalf("prestage waitForRestoreSlot failed: %v", err)
		}
		relRestore, err := agent.waitForRestoreSlot(ctx, pod, "abcd-snap-slot")
		if err != nil {
			t.Fatalf("restore waitForRestoreSlot failed: %v", err)
		}
		if acquireHits.Load() != 1 || releaseHits.Load() != 0 {
			t.Fatalf("expected 1 shared acquire and 0 releases while both refs held, got acq=%d rel=%d", acquireHits.Load(), releaseHits.Load())
		}
		relPrestage()
		if releaseHits.Load() != 0 {
			t.Fatalf("expected slot lease to remain held after prestage release while restore still holds ref, got rel=%d", releaseHits.Load())
		}
		relRestore()
		if releaseHits.Load() != 1 {
			t.Fatalf("expected 1 controller slot release once all refs dropped, got rel=%d", releaseHits.Load())
		}
	})

	t.Run("isNodeReadyForUncordon requires NodeReady=True and claimRestoreTargetNode sends ActionClaimRestoreTarget", func(t *testing.T) {
		notReadyNode := &corev1.Node{
			Status: corev1.NodeStatus{
				Conditions: []corev1.NodeCondition{{Type: corev1.NodeReady, Status: corev1.ConditionFalse}},
			},
		}
		readyNode := &corev1.Node{
			Status: corev1.NodeStatus{
				Conditions: []corev1.NodeCondition{{Type: corev1.NodeReady, Status: corev1.ConditionTrue}},
			},
		}
		if isNodeReadyForUncordon(nil) || isNodeReadyForUncordon(notReadyNode) {
			t.Fatal("expected nil and NodeReady=False nodes to return false")
		}
		if !isNodeReadyForUncordon(readyNode) {
			t.Fatal("expected NodeReady=True node to return true")
		}

		var gotClaim internalauth.AgentActionRequest
		proxySrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			_ = json.NewDecoder(r.Body).Decode(&gotClaim)
			_ = json.NewEncoder(w).Encode(internalauth.AgentActionResponse{OK: true})
		}))
		defer proxySrv.Close()
		tokFile := filepath.Join(t.TempDir(), "sa-tok-claim")
		_ = os.WriteFile(tokFile, []byte("jwt"), 0o600)
		pod := &corev1.Pod{
			ObjectMeta: metav1.ObjectMeta{
				Name:        "claim-pod-0",
				Namespace:   "default",
				UID:         "uid-claim-0",
				Labels:      map[string]string{workload.LabelEnabled: "true", "batch.kubernetes.io/job-name": "claim-job"},
				Annotations: map[string]string{annMigrationName: "claim-job"},
				OwnerReferences: []metav1.OwnerReference{{
					APIVersion: "batch/v1",
					Kind:       "Job",
					Name:       "claim-job",
					UID:        "uid-claim-job",
					Controller: ptr.To(true), BlockOwnerDeletion: ptr.To(true),
				}},
			},
		}
		agent := &HibernautAgent{
			cfg:                        &types.AgentConfig{NodeName: "gpu-node-2"},
			controllerServiceURL:       proxySrv.URL,
			customControllerHTTPClient: proxySrv.Client(),
			saTokenPath:                tokFile,
			log:                        logr.Discard(),
		}
		agent.claimRestoreTargetNode(ctx, pod)
		if gotClaim.Action != internalauth.ActionClaimRestoreTarget || gotClaim.HibernautName != "claim-job" || string(gotClaim.ExpectedPodUID) != "uid-claim-0" {
			t.Fatalf("unexpected ActionClaimRestoreTarget payload: %+v", gotClaim)
		}
	})
}

func TestConfigureAgentMemoryLimits(t *testing.T) {
	origCgroupPath := agentCgroupMemoryMaxPath
	origGoLimit := rdebug.SetMemoryLimit(-1)
	origBudget := gcsstore.NodeMemoryBudgetBytes()
	t.Cleanup(func() {
		agentCgroupMemoryMaxPath = origCgroupPath
		rdebug.SetMemoryLimit(origGoLimit)
		gcsstore.SetNodeMemoryBudgetBytes(origBudget)
	})

	t.Setenv("GOMEMLIMIT", "")
	t.Setenv("HIBERNAUT_GO_MEMLIMIT_MIB", "")
	t.Setenv("HIBERNAUT_NODE_MEMORY_BUDGET_MIB", "")

	// 1. Unlimited container cgroup ("max") applies host-scaled in-process defaults
	// so >= 1 TiB GPU hosts (50 GiB transfer pool -> 62.5 GiB GOMEMLIMIT) never clamp
	// page-server buffers or thrash GC, and multi-pod GPU restores never OOM-kill
	// hibernaut-agent via cgroup v2 /checkpoints tmpfs shmem accounting.
	if got := defaultAgentGoMemLimitBytes(50 * 1024 * 1024 * 1024); got != (50*1024*1024*1024*5)/4 {
		t.Fatalf("expected 62.5 GiB GOMEMLIMIT for 50 GiB >=1 TiB host transfer pool, got %d MiB", got/(1024*1024))
	}
	if got := defaultAgentGoMemLimitBytes(9 * 1024 * 1024 * 1024); got != defaultAgentGoMemLimitMiB*1024*1024 {
		t.Fatalf("expected 12 GiB GOMEMLIMIT floor for 9 GiB host transfer pool, got %d MiB", got/(1024*1024))
	}
	unboundedFile := filepath.Join(t.TempDir(), "memory.max")
	if err := os.WriteFile(unboundedFile, []byte("max\n"), 0o644); err != nil {
		t.Fatalf("write unbounded memory.max: %v", err)
	}
	agentCgroupMemoryMaxPath = unboundedFile
	configureAgentMemoryLimits(logr.Discard())
	wantDefaultBudget := gcsstore.DefaultNodeMemoryBudgetForHost()
	wantDefaultGoLimit := defaultAgentGoMemLimitBytes(wantDefaultBudget)
	if got := rdebug.SetMemoryLimit(-1); got != wantDefaultGoLimit {
		t.Fatalf("expected default GOMEMLIMIT %d MiB on unbounded cgroup, got %d MiB", wantDefaultGoLimit/(1024*1024), got/(1024*1024))
	}
	if got := gcsstore.NodeMemoryBudgetBytes(); got != wantDefaultBudget {
		t.Fatalf("expected default node transfer budget %d MiB on unbounded cgroup, got %d MiB", wantDefaultBudget/(1024*1024), got/(1024*1024))
	}

	// 2. Explicit env overrides take effect on unbounded cgroup.
	t.Setenv("HIBERNAUT_GO_MEMLIMIT_MIB", "10240")
	t.Setenv("HIBERNAUT_NODE_MEMORY_BUDGET_MIB", "6144")
	configureAgentMemoryLimits(logr.Discard())
	if got := rdebug.SetMemoryLimit(-1); got != 10240*1024*1024 {
		t.Fatalf("expected env GOMEMLIMIT 10240 MiB, got %d MiB", got/(1024*1024))
	}
	if got := gcsstore.NodeMemoryBudgetBytes(); got != 6144*1024*1024 {
		t.Fatalf("expected env node transfer budget 6144 MiB, got %d MiB", got/(1024*1024))
	}

	// 3. Explicit container cgroup memory.max clamps larger env budgets proportionally (80% GOMEMLIMIT, 55% transfer).
	boundedFile := filepath.Join(t.TempDir(), "memory-bounded.max")
	fourGiB := int64(4) * 1024 * 1024 * 1024
	if err := os.WriteFile(boundedFile, []byte(strconv.FormatInt(fourGiB, 10)+"\n"), 0o644); err != nil {
		t.Fatalf("write bounded memory.max: %v", err)
	}
	agentCgroupMemoryMaxPath = boundedFile
	configureAgentMemoryLimits(logr.Discard())
	wantGoCap := int64(float64(fourGiB) * 0.80)
	wantTransferCap := int64(float64(fourGiB) * 0.55)
	if got := rdebug.SetMemoryLimit(-1); got != wantGoCap {
		t.Fatalf("expected bounded cgroup GOMEMLIMIT %d, got %d", wantGoCap, got)
	}
	if got := gcsstore.NodeMemoryBudgetBytes(); got != wantTransferCap {
		t.Fatalf("expected bounded cgroup transfer budget %d, got %d", wantTransferCap, got)
	}
}

type podUIDScopedFakeRuntime struct {
	*fakeTestRuntime
	containersByUID map[string]string
	pidByUID        map[string]int
}

func (r *podUIDScopedFakeRuntime) ResolveContainerIDByPodUID(_ context.Context, _, _, podUID, _ string) (string, error) {
	if id, ok := r.containersByUID[podUID]; ok {
		return id, nil
	}
	return "", fmt.Errorf("no container for pod uid %q", podUID)
}

func (r *podUIDScopedFakeRuntime) ResolveContainerByPodUID(_ context.Context, _, _, podUID, _ string) (int, *specs.Spec, error) {
	if pid, ok := r.pidByUID[podUID]; ok {
		return pid, &specs.Spec{}, nil
	}
	return 0, nil, fmt.Errorf("no running pid for pod uid %q", podUID)
}

func TestResolvePodContainerScopesByPodUIDAndTerminatesFixedIdentityPredecessor(t *testing.T) {
	var terminated []string
	rt := &podUIDScopedFakeRuntime{
		fakeTestRuntime: &fakeTestRuntime{
			pid: 111,
			onTerminate: func(cid string) error {
				terminated = append(terminated, cid)
				return nil
			},
		},
		containersByUID: map[string]string{
			"uid-old": "ctr-old-ordinal",
			"uid-new": "ctr-new-ordinal",
		},
		pidByUID: map[string]int{
			"uid-old": 111,
			"uid-new": 222,
		},
	}

	newPod := &corev1.Pod{
		ObjectMeta: metav1.ObjectMeta{
			Name:      "trainer-sts-0",
			Namespace: "default",
			UID:       "uid-new",
		},
		Spec: corev1.PodSpec{
			Containers: []corev1.Container{{Name: "trainer"}},
		},
	}
	gotID, err := resolvePodContainerID(context.Background(), rt, newPod, "trainer")
	if err != nil || gotID != "ctr-new-ordinal" {
		t.Fatalf("resolvePodContainerID() = (%q, %v), want (\"ctr-new-ordinal\", nil)", gotID, err)
	}
	gotPID, err := resolvePodContainerHostPID(context.Background(), rt, newPod, "trainer")
	if err != nil || gotPID != 222 {
		t.Fatalf("resolvePodContainerHostPID() = (%d, %v), want (222, nil)", gotPID, err)
	}

	oldPod := &corev1.Pod{
		ObjectMeta: metav1.ObjectMeta{
			Name:      "trainer-sts-0",
			Namespace: "default",
			UID:       "uid-old",
			Labels: map[string]string{
				"hibernaut.gke.io/enabled":           "true",
				workload.LabelAllowStatefulSet:       "true",
				"statefulset.kubernetes.io/pod-name": "trainer-sts-0",
			},
			OwnerReferences: []metav1.OwnerReference{{
				APIVersion: "apps/v1",
				Kind:       "StatefulSet",
				Name:       "trainer-sts",
				UID:        "owner-1",
				Controller: ptr.To(true), BlockOwnerDeletion: ptr.To(true),
			}},
		},
		Spec: corev1.PodSpec{
			Containers: []corev1.Container{{Name: "trainer"}},
		},
	}
	agent := &HibernautAgent{rt: rt, log: logr.Discard()}
	agent.terminateFixedIdentityContainerBestEffort(context.Background(), oldPod)
	if len(terminated) != 1 || terminated[0] != "ctr-old-ordinal" {
		t.Fatalf("expected TerminateContainer on ctr-old-ordinal, got %v", terminated)
	}
}

func TestAgentAutoClaimAndDeparture(t *testing.T) {
	ctx := context.Background()
	listKinds := map[schema.GroupVersionResource]string{
		hibernautGVR: "HibernautList",
	}

	makeOwnedJobPod := func(name, uid, node, jobName, jobUID string) *corev1.Pod {
		return &corev1.Pod{
			ObjectMeta: metav1.ObjectMeta{
				Name:      name,
				Namespace: "default",
				UID:       k8stypes.UID(uid),
				Labels: map[string]string{
					workload.LabelEnabled:          "true",
					workload.LabelMigration:        jobName,
					"batch.kubernetes.io/job-name": jobName,
				},
				OwnerReferences: []metav1.OwnerReference{{
					APIVersion: "batch/v1",
					Kind:       "Job",
					Name:       jobName,
					UID:        k8stypes.UID(jobUID),
					Controller: ptr.To(true), BlockOwnerDeletion: ptr.To(true),
				}},
				Annotations: map[string]string{
					annMigrationName: jobName,
				},
			},
			Spec: corev1.PodSpec{
				NodeName:   node,
				Containers: []corev1.Container{{Name: "trainer", Image: "pytorch:2.5.1"}},
			},
			Status: corev1.PodStatus{Phase: corev1.PodRunning},
		}
	}

	// Enforce the tightened VAP invariant in fake UpdateStatus reactors:
	// oldObject.status must already hold currentNode==caller or targetNode==caller,
	// and object.status.targetNode cannot be delegated to a third node.
	attachD1VAPReactor := func(dynClient *dynamicfake.FakeDynamicClient, callerNode *string) {
		dynClient.PrependReactor("update", "hibernauts", func(action k8stesting.Action) (bool, runtime.Object, error) {
			if action.GetSubresource() != "status" {
				return false, nil, nil
			}
			upd := action.(k8stesting.UpdateAction).GetObject().(*unstructured.Unstructured)
			cur, err := dynClient.Tracker().Get(hibernautGVR, upd.GetNamespace(), upd.GetName())
			if err != nil {
				return false, nil, nil
			}
			oldSM := cur.(*unstructured.Unstructured)
			oldCur, _, _ := unstructured.NestedString(oldSM.Object, "status", "currentNode")
			oldTgt, _, _ := unstructured.NestedString(oldSM.Object, "status", "targetNode")
			node := *callerNode
			if node == "controller" {
				return false, nil, nil
			}
			if oldCur != node && oldTgt != node {
				return true, nil, apierrors.NewForbidden(hibernautGVR.GroupResource(), upd.GetName(),
					fmt.Errorf("VAP denied: caller %s holds neither currentNode (%q) nor targetNode (%q)", node, oldCur, oldTgt))
			}
			newCur, _, _ := unstructured.NestedString(upd.Object, "status", "currentNode")
			newTgt, _, _ := unstructured.NestedString(upd.Object, "status", "targetNode")
			if newCur != "" && newCur != oldCur && newCur != node {
				return true, nil, apierrors.NewForbidden(hibernautGVR.GroupResource(), upd.GetName(),
					fmt.Errorf("VAP denied: invalid currentNode %q for caller %s", newCur, node))
			}
			if newTgt != "" && newTgt != oldTgt && newTgt != node {
				return true, nil, apierrors.NewForbidden(hibernautGVR.GroupResource(), upd.GetName(),
					fmt.Errorf("VAP denied: invalid targetNode delegation %q for caller %s", newTgt, node))
			}
			return false, nil, nil
		})
	}

	t.Run("1_claim_denied_and_controller_unavailable", func(t *testing.T) {
		sm := &unstructured.Unstructured{
			Object: map[string]interface{}{
				"apiVersion": "hibernaut.gke.io/v1alpha1",
				"kind":       "Hibernaut",
				"metadata":   map[string]interface{}{"name": "d1-job-1", "namespace": "default"},
				"status": map[string]interface{}{
					"phase": "Migrating",
				},
			},
		}
		dynClient := dynamicfake.NewSimpleDynamicClientWithCustomListKinds(runtime.NewScheme(), listKinds, sm)
		callerNode := "node-a"
		attachD1VAPReactor(dynClient, &callerNode)

		mode := "denied"
		ctrlSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			if mode == "denied" {
				http.Error(w, "claim forbidden by controller", http.StatusForbidden)
				return
			}
			http.Error(w, "controller unavailable", http.StatusServiceUnavailable)
		}))
		defer ctrlSrv.Close()

		tokFile := filepath.Join(t.TempDir(), "sa-tok")
		_ = os.WriteFile(tokFile, []byte("jwt"), 0o600)
		pod := makeOwnedJobPod("d1-job-1-pod", "uid-d1-1", "node-a", "d1-job-1", "uid-job-1")
		agent := &HibernautAgent{
			cfg:                        &types.AgentConfig{NodeName: "node-a"},
			dynClient:                  dynClient,
			controllerServiceURL:       ctrlSrv.URL,
			customControllerHTTPClient: ctrlSrv.Client(),
			saTokenPath:                tokFile,
			log:                        logr.Discard(),
		}

		// Permanent 403 claim denial fails fast without calling UpdateStatus.
		_, err := agent.updateHibernautWithStatus(ctx, pod, map[string]interface{}{"phase": "Restoring"}, false)
		if err == nil || !isPermanentControllerActionError(err) {
			t.Fatalf("expected permanent controller claim denial error, got %v", err)
		}

		// Controller 503 unavailability returns promoteFailedTransient so watchdog recovers committed snapshot N.
		mode = "unavailable"
		_, outcome := agent.casPromoteCommittedCapture(ctx, pod, "abcd-snap-unavail", map[string]interface{}{
			"phase":          "Migrating",
			"lastSnapshotID": "abcd-snap-unavail",
			"currentNode":    "",
			"targetNode":     "",
		})
		if outcome != promoteFailedTransient {
			// Because phase is Migrating with empty inProgressSnapshotID, verify Snapshotting holderless fallback too:
			_ = unstructured.SetNestedField(sm.Object, "Pending", "status", "phase")
			callerNode = "controller"
			_, _ = dynClient.Resource(hibernautGVR).Namespace("default").UpdateStatus(ctx, sm, metav1.UpdateOptions{})
			callerNode = "node-a"
			_, outcome = agent.casPromoteCommittedCapture(ctx, pod, "abcd-snap-unavail", map[string]interface{}{
				"phase":          "Migrating",
				"lastSnapshotID": "abcd-snap-unavail",
				"currentNode":    "",
				"targetNode":     "",
			})
			if outcome != promoteFailedTransient {
				t.Fatalf("expected promoteFailedTransient when controller is unavailable on unstamped CR, got %v", outcome)
			}
		}
	})

	t.Run("2_hop1_preemption_within_2s_of_pod_start_auto_claims_holderless_CR", func(t *testing.T) {
		sm := &unstructured.Unstructured{
			Object: map[string]interface{}{
				"apiVersion": "hibernaut.gke.io/v1alpha1",
				"kind":       "Hibernaut",
				"metadata":   map[string]interface{}{"name": "d1-hop1", "namespace": "default"},
				"status": map[string]interface{}{
					"phase": "Pending",
				},
			},
		}
		dynClient := dynamicfake.NewSimpleDynamicClientWithCustomListKinds(runtime.NewScheme(), listKinds, sm)
		callerNode := "node-hop1"
		attachD1VAPReactor(dynClient, &callerNode)

		var claimCalls atomic.Int32
		ctrlSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			var req internalauth.AgentActionRequest
			_ = json.NewDecoder(r.Body).Decode(&req)
			if req.Action == internalauth.ActionClaimRestoreTarget {
				claimCalls.Add(1)
				cur, _ := dynClient.Resource(hibernautGVR).Namespace("default").Get(ctx, req.HibernautName, metav1.GetOptions{})
				_ = unstructured.SetNestedField(cur.Object, "node-hop1", "status", "targetNode")
				prevCaller := callerNode
				callerNode = "controller"
				_, _ = dynClient.Resource(hibernautGVR).Namespace("default").UpdateStatus(ctx, cur, metav1.UpdateOptions{})
				callerNode = prevCaller
			}
			_ = json.NewEncoder(w).Encode(internalauth.AgentActionResponse{OK: true})
		}))
		defer ctrlSrv.Close()

		tokFile := filepath.Join(t.TempDir(), "sa-tok-hop1")
		_ = os.WriteFile(tokFile, []byte("jwt"), 0o600)
		pod := makeOwnedJobPod("d1-hop1-pod", "uid-hop1", "node-hop1", "d1-hop1", "uid-job-hop1")
		agent := &HibernautAgent{
			cfg:                        &types.AgentConfig{NodeName: "node-hop1"},
			dynClient:                  dynClient,
			controllerServiceURL:       ctrlSrv.URL,
			customControllerHTTPClient: ctrlSrv.Client(),
			saTokenPath:                tokFile,
			log:                        logr.Discard(),
		}

		// Immediate Hop 1 preemption before ensureRunningStatus stamped currentNode/targetNode:
		// casPromoteCommittedCapture auto-claims targetNode=node-hop1, promotes N, and clears currentNode/targetNode on departure.
		updated, outcome := agent.casPromoteCommittedCapture(ctx, pod, "01ab-hop1-snap", map[string]interface{}{
			"phase":          "Migrating",
			"lastSnapshotID": "01ab-hop1-snap",
			"currentNode":    "",
			"targetNode":     "",
		})
		if outcome != promoteSucceeded || updated == nil || claimCalls.Load() != 1 {
			t.Fatalf("expected Hop 1 unstamped auto-claim promotion to succeed in 1 claim call, got outcome=%v claims=%d", outcome, claimCalls.Load())
		}
		gotCur, _, _ := unstructured.NestedString(updated.Object, "status", "currentNode")
		gotTgt, _, _ := unstructured.NestedString(updated.Object, "status", "targetNode")
		if gotCur != "" || gotTgt != "" {
			t.Fatalf("expected departure commit to clear currentNode and targetNode, got current=%q target=%q", gotCur, gotTgt)
		}
	})

	t.Run("3_kueue_move_off_surviving_node_clears_holder_and_transfers_cleanly", func(t *testing.T) {
		gcsClient, _ := newFakeAgentGCS(t, "test-bkt", "hibernaut")
		snapID := "02cd-kueue-snap"
		seedAgentCommittedSnapshot(t, gcsClient, "default", snapID, "trainer", 1024)

		sm := &unstructured.Unstructured{
			Object: map[string]interface{}{
				"apiVersion": "hibernaut.gke.io/v1alpha1",
				"kind":       "Hibernaut",
				"metadata":   map[string]interface{}{"name": "d1-kueue", "namespace": "default"},
				"status": map[string]interface{}{
					"phase":                "Snapshotting",
					"activePod":            "d1-kueue-src",
					"currentNode":          "node-surviving-src",
					"inProgressSnapshotID": snapID,
				},
			},
		}
		dynClient := dynamicfake.NewSimpleDynamicClientWithCustomListKinds(runtime.NewScheme(), listKinds, sm)
		callerNode := "node-surviving-src"
		attachD1VAPReactor(dynClient, &callerNode)

		ctrlSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			var req internalauth.AgentActionRequest
			_ = json.NewDecoder(r.Body).Decode(&req)
			if req.Action == internalauth.ActionClaimRestoreTarget {
				cur, _ := dynClient.Resource(hibernautGVR).Namespace("default").Get(ctx, req.HibernautName, metav1.GetOptions{})
				_ = unstructured.SetNestedField(cur.Object, req.NodeName, "status", "targetNode")
				prevCaller := callerNode
				callerNode = "controller"
				_, _ = dynClient.Resource(hibernautGVR).Namespace("default").UpdateStatus(ctx, cur, metav1.UpdateOptions{})
				callerNode = prevCaller
			}
			_ = json.NewEncoder(w).Encode(internalauth.AgentActionResponse{OK: true})
		}))
		defer ctrlSrv.Close()
		tokFile := filepath.Join(t.TempDir(), "sa-tok-kueue")
		_ = os.WriteFile(tokFile, []byte("jwt"), 0o600)

		srcPod := makeOwnedJobPod("d1-kueue-src", "uid-kueue-src", "node-surviving-src", "d1-kueue", "uid-job-kueue")
		srcAgent := &HibernautAgent{
			cfg:                        &types.AgentConfig{NodeName: "node-surviving-src", Storage: types.StorageSpec{BasePath: t.TempDir()}},
			clientset:                  k8sfake.NewSimpleClientset(srcPod),
			dynClient:                  dynClient,
			gcsClient:                  gcsClient,
			controllerServiceURL:       ctrlSrv.URL,
			customControllerHTTPClient: ctrlSrv.Client(),
			saTokenPath:                tokFile,
			log:                        logr.Discard(),
		}
		srcAgent.promoteCommittedCapture(ctx, srcPod, snapID, "test-bkt", "", "", "", "", "trainer",
			time.Now().Add(-2*time.Second), time.Second, 1024, 100, "",
			captureIntent{shouldCapture: true, isKueueSuspend: true, disownPod: true, postPhase: "Suspended", reasonLabel: "KueuePreemption"})

		afterSuspend, _ := dynClient.Resource(hibernautGVR).Namespace("default").Get(ctx, "d1-kueue", metav1.GetOptions{})
		sCur, _, _ := unstructured.NestedString(afterSuspend.Object, "status", "currentNode")
		sTgt, _, _ := unstructured.NestedString(afterSuspend.Object, "status", "targetNode")
		if sCur != "" || sTgt != "" {
			t.Fatalf("expected Kueue departure off surviving node to clear both currentNode and targetNode, got (%q, %q)", sCur, sTgt)
		}

		// Destination node-dest claims and transitions to Restoring cleanly.
		callerNode = "node-dest"
		destPod := makeOwnedJobPod("d1-kueue-dst", "uid-kueue-dst", "node-dest", "d1-kueue", "uid-job-kueue")
		destAgent := &HibernautAgent{
			cfg:                        &types.AgentConfig{NodeName: "node-dest"},
			dynClient:                  dynClient,
			controllerServiceURL:       ctrlSrv.URL,
			customControllerHTTPClient: ctrlSrv.Client(),
			saTokenPath:                tokFile,
			log:                        logr.Discard(),
		}
		updated, err := destAgent.updateHibernautWithStatus(ctx, destPod, map[string]interface{}{
			"phase":       "Restoring",
			"activePod":   destPod.Name,
			"currentNode": "node-dest",
			"targetNode":  "",
		}, false)
		if err != nil || updated == nil {
			t.Fatalf("expected destination node-dest auto-claim + Restoring write to succeed, got err=%v", err)
		}
	})

	t.Run("4_CR_stuck_in_Restoring_after_destination_node_died_is_reclaimed_by_replacement_node", func(t *testing.T) {
		sm := &unstructured.Unstructured{
			Object: map[string]interface{}{
				"apiVersion": "hibernaut.gke.io/v1alpha1",
				"kind":       "Hibernaut",
				"metadata":   map[string]interface{}{"name": "d1-stuck", "namespace": "default"},
				"status": map[string]interface{}{
					"phase":          "Restoring",
					"activePod":      "d1-stuck-dead-pod",
					"currentNode":    "dead-dest-node",
					"lastSnapshotID": "03ef-snap",
				},
			},
		}
		dynClient := dynamicfake.NewSimpleDynamicClientWithCustomListKinds(runtime.NewScheme(), listKinds, sm)
		callerNode := "replacement-node-2"
		attachD1VAPReactor(dynClient, &callerNode)

		ctrlSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			var req internalauth.AgentActionRequest
			_ = json.NewDecoder(r.Body).Decode(&req)
			if req.Action == internalauth.ActionClaimRestoreTarget {
				cur, _ := dynClient.Resource(hibernautGVR).Namespace("default").Get(ctx, req.HibernautName, metav1.GetOptions{})
				_ = unstructured.SetNestedField(cur.Object, req.NodeName, "status", "targetNode")
				prevCaller := callerNode
				callerNode = "controller"
				_, _ = dynClient.Resource(hibernautGVR).Namespace("default").UpdateStatus(ctx, cur, metav1.UpdateOptions{})
				callerNode = prevCaller
			}
			_ = json.NewEncoder(w).Encode(internalauth.AgentActionResponse{OK: true})
		}))
		defer ctrlSrv.Close()
		tokFile := filepath.Join(t.TempDir(), "sa-tok-stuck")
		_ = os.WriteFile(tokFile, []byte("jwt"), 0o600)

		replPod := makeOwnedJobPod("d1-stuck-repl-pod", "uid-repl-2", "replacement-node-2", "d1-stuck", "uid-job-stuck")
		replAgent := &HibernautAgent{
			cfg:                        &types.AgentConfig{NodeName: "replacement-node-2"},
			dynClient:                  dynClient,
			controllerServiceURL:       ctrlSrv.URL,
			customControllerHTTPClient: ctrlSrv.Client(),
			saTokenPath:                tokFile,
			log:                        logr.Discard(),
		}
		updated, err := replAgent.updateHibernautWithStatus(ctx, replPod, map[string]interface{}{
			"phase":       "Restoring",
			"activePod":   replPod.Name,
			"currentNode": "replacement-node-2",
			"targetNode":  "",
		}, false)
		if err != nil || updated == nil {
			t.Fatalf("expected replacement node to reclaim CR stuck in Restoring after dead destination node, got err=%v", err)
		}
		gotCur, _, _ := unstructured.NestedString(updated.Object, "status", "currentNode")
		if gotCur != "replacement-node-2" {
			t.Fatalf("expected currentNode=replacement-node-2, got %q", gotCur)
		}
	})

	t.Run("5_stale_source_pod_writing_after_destination_claimed_gets_403_and_does_not_delete_N", func(t *testing.T) {
		gcsClient, gcsSrv := newFakeAgentGCS(t, "test-bkt", "hibernaut")
		snapN := "04aa-stale-src-snap"
		seedAgentCommittedSnapshot(t, gcsClient, "default", snapN, "trainer", 1024)

		sm := &unstructured.Unstructured{
			Object: map[string]interface{}{
				"apiVersion": "hibernaut.gke.io/v1alpha1",
				"kind":       "Hibernaut",
				"metadata":   map[string]interface{}{"name": "d1-stale", "namespace": "default"},
				"status": map[string]interface{}{
					"phase":          "Restoring",
					"activePod":      "d1-stale-dest-pod",
					"currentNode":    "dest-node-new",
					"targetNode":     "dest-node-new",
					"lastSnapshotID": "0399-prev-snap",
				},
			},
		}
		dynClient := dynamicfake.NewSimpleDynamicClientWithCustomListKinds(runtime.NewScheme(), listKinds, sm)
		callerNode := "stale-src-node"
		attachD1VAPReactor(dynClient, &callerNode)

		ctrlSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			http.Error(w, "403 Forbidden: destination pod d1-stale-dest-pod owns Hibernaut d1-stale", http.StatusForbidden)
		}))
		defer ctrlSrv.Close()
		tokFile := filepath.Join(t.TempDir(), "sa-tok-stale")
		_ = os.WriteFile(tokFile, []byte("jwt"), 0o600)

		stalePod := makeOwnedJobPod("d1-stale-src-pod", "uid-stale-src", "stale-src-node", "d1-stale", "uid-job-stale")
		staleAgent := &HibernautAgent{
			cfg:                        &types.AgentConfig{NodeName: "stale-src-node", Storage: types.StorageSpec{BasePath: t.TempDir()}},
			clientset:                  k8sfake.NewSimpleClientset(stalePod),
			dynClient:                  dynClient,
			gcsClient:                  gcsClient,
			controllerServiceURL:       ctrlSrv.URL,
			customControllerHTTPClient: ctrlSrv.Client(),
			saTokenPath:                tokFile,
			log:                        logr.Discard(),
		}

		// Direct status write from stale source receives 403 Forbidden.
		_, err := staleAgent.updateHibernautWithStatus(ctx, stalePod, map[string]interface{}{"phase": "Snapshotting"}, false)
		if err == nil || !isPermanentControllerActionError(err) {
			t.Fatalf("expected stale source status write after destination claim to fail with 403, got %v", err)
		}

		// Late CAS promotion sees destination pod ownership -> promoteSuperseded, keeps N in GCS, and leaves CR untouched!
		staleAgent.promoteCommittedCapture(ctx, stalePod, snapN, "test-bkt", "0399-prev-snap", "test-bkt", "", "", "trainer",
			time.Now().Add(-5*time.Second), time.Second, 1024, 100, "",
			captureIntent{shouldCapture: true, postPhase: "Migrating", reasonLabel: "GCESpotPreemption"})
		if !gcsSrv.hasSnapshotIndex("test-bkt", snapN, "trainer") {
			t.Fatalf("expected superseded snapshot %s to be retained in GCS (never deleted)", snapN)
		}
		afterSM, _ := dynClient.Resource(hibernautGVR).Namespace("default").Get(ctx, "d1-stale", metav1.GetOptions{})
		gotActive, _, _ := unstructured.NestedString(afterSM.Object, "status", "activePod")
		if gotActive != "d1-stale-dest-pod" {
			t.Fatalf("expected destination activePod preserved, got %q", gotActive)
		}
	})

	t.Run("6_parallel_preemption_streaming_preserves_source_currentNode_and_destination_targetNode", func(t *testing.T) {
		gcsClient, _ := newFakeAgentGCS(t, "test-bkt", "hibernaut")
		snapN := "6732-parallel-stream-snap"
		seedAgentCommittedSnapshot(t, gcsClient, "default", snapN, "trainer", 2048)

		sm := &unstructured.Unstructured{
			Object: map[string]interface{}{
				"apiVersion": "hibernaut.gke.io/v1alpha1",
				"kind":       "Hibernaut",
				"metadata":   map[string]interface{}{"name": "d1-parallel", "namespace": "default"},
				"status": map[string]interface{}{
					"phase":                "Snapshotting",
					"activePod":            "d1-parallel-src",
					"currentNode":          "node-src-streaming",
					"targetNode":           "node-dst-waiting",
					"inProgressSnapshotID": snapN,
					"captureDeadline":      time.Now().Add(90 * time.Second).UTC().Format(time.RFC3339),
				},
			},
		}
		dynClient := dynamicfake.NewSimpleDynamicClientWithCustomListKinds(runtime.NewScheme(), listKinds, sm)
		callerNode := "node-src-streaming"
		attachD1VAPReactor(dynClient, &callerNode)

		srcPod := makeOwnedJobPod("d1-parallel-src", "uid-par-src", "node-src-streaming", "d1-parallel", "uid-job-par")
		srcAgent := &HibernautAgent{
			cfg:       &types.AgentConfig{NodeName: "node-src-streaming", Storage: types.StorageSpec{BasePath: t.TempDir()}},
			clientset: k8sfake.NewSimpleClientset(srcPod),
			dynClient: dynClient,
			gcsClient: gcsClient,
			log:       logr.Discard(),
		}

		// Source node finishes pipelined upload while destination node holds targetNode=node-dst-waiting:
		// promotion must succeed under VAP, clear currentNode, and preserve targetNode=node-dst-waiting.
		srcAgent.promoteCommittedCapture(ctx, srcPod, snapN, "test-bkt", "", "", "", "", "trainer",
			time.Now().Add(-30*time.Second), 10*time.Second, 2048, 250, "",
			captureIntent{shouldCapture: true, postPhase: "Migrating", preemptedNode: "node-src-streaming", reasonLabel: "GCESpotPreemption"})

		afterCommit, _ := dynClient.Resource(hibernautGVR).Namespace("default").Get(ctx, "d1-parallel", metav1.GetOptions{})
		gotPhase, _, _ := unstructured.NestedString(afterCommit.Object, "status", "phase")
		gotLast, _, _ := unstructured.NestedString(afterCommit.Object, "status", "lastSnapshotID")
		gotCur, _, _ := unstructured.NestedString(afterCommit.Object, "status", "currentNode")
		gotTgt, _, _ := unstructured.NestedString(afterCommit.Object, "status", "targetNode")
		if gotPhase != "Migrating" || gotLast != snapN || gotCur != "" || gotTgt != "node-dst-waiting" {
			t.Fatalf("expected Migrating with lastSnapshotID=%q currentNode=\"\" targetNode=\"node-dst-waiting\", got phase=%q last=%q cur=%q tgt=%q",
				snapN, gotPhase, gotLast, gotCur, gotTgt)
		}

		// Waiting destination node still holds targetNode=node-dst-waiting and can immediately write Restoring under VAP without extra claim.
		callerNode = "node-dst-waiting"
		dstPod := makeOwnedJobPod("d1-parallel-dst", "uid-par-dst", "node-dst-waiting", "d1-parallel", "uid-job-par")
		dstAgent := &HibernautAgent{
			cfg:       &types.AgentConfig{NodeName: "node-dst-waiting"},
			dynClient: dynClient,
			log:       logr.Discard(),
		}
		if _, err := dstAgent.updateHibernautWithStatus(ctx, dstPod, map[string]interface{}{
			"phase":       "Restoring",
			"activePod":   dstPod.Name,
			"currentNode": "node-dst-waiting",
			"targetNode":  "",
		}, false); err != nil {
			t.Fatalf("expected destination node-dst-waiting to transition directly to Restoring under VAP, got %v", err)
		}
	})
}

func TestAgentRestoreAuthorizationPreStopLatchAndPromoteGuards(t *testing.T) {
	ctx := context.Background()
	listKinds := map[schema.GroupVersionResource]string{
		hibernautGVR: "HibernautList",
	}

	t.Run("verifyAuthorizedRestoreSnapshot_rejects_disowned_unowned_and_UID_mismatched_pods", func(t *testing.T) {
		legitJob := &batchv1.Job{
			ObjectMeta: metav1.ObjectMeta{Name: "victim-job", Namespace: "shared", UID: "uid-legit-job"},
		}
		sm := &unstructured.Unstructured{
			Object: map[string]interface{}{
				"apiVersion": "hibernaut.gke.io/v1alpha1",
				"kind":       "Hibernaut",
				"metadata": map[string]interface{}{
					"name":      "victim-job",
					"namespace": "shared",
					"ownerReferences": []interface{}{
						map[string]interface{}{
							"apiVersion": "batch/v1",
							"kind":       "Job",
							"name":       "victim-job",
							"uid":        "uid-legit-job",
							"controller": true,
						},
					},
				},
				"spec": map[string]interface{}{
					"workloadKind": "Job",
					"workloadName": "victim-job",
				},
				"status": map[string]interface{}{
					"phase":          "Migrating",
					"lastSnapshotID": "1111-victim-snap",
				},
			},
		}
		agent := &HibernautAgent{
			cfg:       &types.AgentConfig{NodeName: "node-1"},
			clientset: k8sfake.NewSimpleClientset(legitJob),
			dynClient: dynamicfake.NewSimpleDynamicClientWithCustomListKinds(runtime.NewScheme(), listKinds, sm),
			log:       logr.Discard(),
		}

		// 1. Bare pod spoofing batch.kubernetes.io/job-name without controller OwnerReference -> rejected.
		spoofNoOwner := &corev1.Pod{
			ObjectMeta: metav1.ObjectMeta{
				Name:      "attacker-pod",
				Namespace: "shared",
				Labels:    map[string]string{workload.LabelEnabled: "true", "batch.kubernetes.io/job-name": "victim-job"},
			},
		}
		if err := agent.verifyAuthorizedRestoreSnapshot(ctx, spoofNoOwner, "1111-victim-snap"); err == nil || !isUnauthorizedRestoreSnapshotError(err) {
			t.Fatalf("expected spoofed label-only pod to be rejected, got %v", err)
		}

		// 2. Pod with forged OwnerReference UID mismatching live Job UID -> rejected.
		spoofWrongUID := &corev1.Pod{
			ObjectMeta: metav1.ObjectMeta{
				Name:      "attacker-wrong-uid",
				Namespace: "shared",
				Labels:    map[string]string{workload.LabelEnabled: "true", "batch.kubernetes.io/job-name": "victim-job"},
				OwnerReferences: []metav1.OwnerReference{{
					APIVersion: "batch/v1",
					Kind:       "Job",
					Name:       "victim-job",
					UID:        "uid-forged-other",
					Controller: ptr.To(true), BlockOwnerDeletion: ptr.To(true),
				}},
			},
		}
		if err := agent.verifyAuthorizedRestoreSnapshot(ctx, spoofWrongUID, "1111-victim-snap"); err == nil || !isUnauthorizedRestoreSnapshotError(err) {
			t.Fatalf("expected forged OwnerReference UID pod to be rejected, got %v", err)
		}

		// 3. Disowned preempted source pod -> rejected for restore.
		disowned := &corev1.Pod{
			ObjectMeta: metav1.ObjectMeta{
				Name:      "victim-disowned",
				Namespace: "shared",
				Labels:    map[string]string{workload.LabelMigration: "victim-job"},
				Annotations: map[string]string{
					"hibernaut.gke.io/disowned-on-preemption": "true",
					"hibernaut.gke.io/original-migration":     "victim-job",
				},
			},
		}
		if err := agent.verifyAuthorizedRestoreSnapshot(ctx, disowned, "1111-victim-snap"); err == nil || !isUnauthorizedRestoreSnapshotError(err) {
			t.Fatalf("expected disowned source pod to be rejected for restore, got %v", err)
		}
	})

	t.Run("unverified_preStop_does_not_latch_capturedPods_before_real_preemption", func(t *testing.T) {
		origCheckpointFn := checkpointExecutorFn
		origRepoll := prestopShutdownRepollDelay
		origSched := hostSystemdShutdownScheduledPath
		origStopping := hostSystemStateStoppingFn
		origMeminfo := hostProcMeminfoPath
		origStatfs := statfsAvailBytesFn
		t.Cleanup(func() {
			checkpointExecutorFn = origCheckpointFn
			prestopShutdownRepollDelay = origRepoll
			hostSystemdShutdownScheduledPath = origSched
			hostSystemStateStoppingFn = origStopping
			hostProcMeminfoPath = origMeminfo
			statfsAvailBytesFn = origStatfs
		})
		prestopShutdownRepollDelay = 0
		hostSystemdShutdownScheduledPath = filepath.Join(t.TempDir(), "none")
		hostSystemStateStoppingFn = func(context.Context) bool { return false }
		hostProcMeminfoPath = filepath.Join(t.TempDir(), "no-meminfo")
		statfsAvailBytesFn = func(string) (int64, bool) { return 64 * 1024 * 1024 * 1024, true }

		var captureRuns atomic.Int32
		checkpointExecutorFn = func(context.Context, snapshotruntime.Runtime, logr.Logger, executor.CheckpointRequest, *types.AgentConfig) error {
			captureRuns.Add(1)
			return nil
		}

		pod := &corev1.Pod{
			ObjectMeta: metav1.ObjectMeta{
				Name:      "trainer-sts-0",
				Namespace: "default",
				UID:       "uid-named-0",
				Labels: map[string]string{
					workload.LabelEnabled:          "true",
					workload.LabelAllowStatefulSet: "true",
				},
				OwnerReferences: []metav1.OwnerReference{{
					APIVersion: "apps/v1",
					Kind:       "StatefulSet",
					Name:       "trainer-sts",
					UID:        "uid-sts-0",
					Controller: ptr.To(true), BlockOwnerDeletion: ptr.To(true),
				}},
			},
			Spec: corev1.PodSpec{
				NodeName:   "node-1",
				Containers: []corev1.Container{{Name: "trainer", Image: "trainer:latest"}},
			},
			Status: corev1.PodStatus{
				Phase:             corev1.PodRunning,
				ContainerStatuses: []corev1.ContainerStatus{{Name: "trainer", ContainerID: "containerd://ctr-named-0"}},
			},
		}
		sm := &unstructured.Unstructured{
			Object: map[string]interface{}{
				"apiVersion": "hibernaut.gke.io/v1alpha1",
				"kind":       "Hibernaut",
				"metadata":   map[string]interface{}{"name": "sts-trainer-sts-0", "namespace": "default"},
				"status": map[string]interface{}{
					"phase":       "Running",
					"activePod":   "trainer-sts-0",
					"currentNode": "node-1",
				},
			},
		}
		agent := &HibernautAgent{
			cfg:                    &types.AgentConfig{NodeName: "node-1", Storage: types.StorageSpec{BasePath: t.TempDir()}},
			rt:                     &fakeTestRuntime{pid: 4100},
			clientset:              k8sfake.NewSimpleClientset(pod),
			dynClient:              dynamicfake.NewSimpleDynamicClientWithCustomListKinds(runtime.NewScheme(), listKinds, sm),
			log:                    logr.Discard(),
			activeCaptures:         make(map[string]chan struct{}),
			activeCaptureSnapshots: make(map[string]int),
			capturedPods:           make(map[string]bool),
		}

		// 1. Liveness-probe preStop with no shutdown evidence -> skipped AND must NOT latch capturedPods!
		agent.capturePodOnce(ctx, pod, "KubeletPreStopHook")
		if captureRuns.Load() != 0 || agent.capturedPods["uid-named-0"] {
			t.Fatalf("probe preStop ran=%d latched=%v", captureRuns.Load(), agent.capturedPods["uid-named-0"])
		}

		// 2. Subsequent real GCE Spot preemption on the same pod UID MUST capture!
		agent.capturePodOnce(ctx, pod, "GCESpotPreemption")
		if captureRuns.Load() != 1 || !agent.capturedPods["uid-named-0"] {
			t.Fatalf("expected subsequent GCESpotPreemption to capture and latch, got runs=%d latched=%v", captureRuns.Load(), agent.capturedPods["uid-named-0"])
		}
	})

	t.Run("annRestoreDone", func(t *testing.T) {
		origPodsDir := hostKubeletPodsDir
		origCheckpointFn := checkpointExecutorFn
		origRestoreFn := restoreExecutorFn
		origMeminfo := hostProcMeminfoPath
		origStatfs := statfsAvailBytesFn
		t.Cleanup(func() {
			hostKubeletPodsDir = origPodsDir
			checkpointExecutorFn = origCheckpointFn
			restoreExecutorFn = origRestoreFn
			hostProcMeminfoPath = origMeminfo
			statfsAvailBytesFn = origStatfs
		})
		fakePodsDir := t.TempDir()
		hostKubeletPodsDir = fakePodsDir
		hostProcMeminfoPath = filepath.Join(t.TempDir(), "no-meminfo")
		statfsAvailBytesFn = func(string) (int64, bool) { return 64 * 1024 * 1024 * 1024, true }

		pod := &corev1.Pod{
			ObjectMeta: metav1.ObjectMeta{
				Name:      "hop2-pod",
				Namespace: "default",
				UID:       "uid-hop2",
				Labels: map[string]string{
					workload.LabelEnabled:          "true",
					"batch.kubernetes.io/job-name": "hop2-job",
				},
				OwnerReferences: []metav1.OwnerReference{{
					APIVersion: "batch/v1",
					Kind:       "Job",
					Name:       "hop2-job",
					UID:        "uid-hop2-job",
					Controller: ptr.To(true), BlockOwnerDeletion: ptr.To(true),
				}},
				Annotations: map[string]string{
					annMigrationName:     "hop2-job",
					annRestoreFrom:       "01aa-hop1-snap",
					annTriggerPreemption: "true",
				},
			},
			Spec: corev1.PodSpec{
				NodeName:   "node-2",
				Containers: []corev1.Container{{Name: "trainer", Image: "pytorch:2.5.1"}},
			},
			Status: corev1.PodStatus{
				Phase:             corev1.PodRunning,
				ContainerStatuses: []corev1.ContainerStatus{{Name: "trainer", ContainerID: "containerd://ctr-hop2"}},
			},
		}
		// Seed restore-complete sentinel on kubelet emptyDir (simulating agent restart when annRestoreDone patch failed).
		sentinelDir := filepath.Join(fakePodsDir, string(pod.UID), "volumes/kubernetes.io~empty-dir", podcontract.SnapshotControlVolumeName)
		_ = os.MkdirAll(sentinelDir, 0o755)
		_ = os.WriteFile(filepath.Join(sentinelDir, podcontract.RestoreCompleteFile), []byte("PID=123\n"), 0o644)

		sm := &unstructured.Unstructured{
			Object: map[string]interface{}{
				"apiVersion": "hibernaut.gke.io/v1alpha1",
				"kind":       "Hibernaut",
				"metadata":   map[string]interface{}{"name": "hop2-job", "namespace": "default"},
				"status": map[string]interface{}{
					"phase":          "Resumed",
					"activePod":      "hop2-pod",
					"currentNode":    "node-2",
					"lastSnapshotID": "01aa-hop1-snap",
				},
			},
		}
		var restoreRuns atomic.Int32
		restoreExecutorFn = func(context.Context, snapshotruntime.Runtime, logr.Logger, executor.RestoreRequest, executor.RestoreMounter) (executor.RestoreResult, error) {
			restoreRuns.Add(1)
			return executor.RestoreResult{}, nil
		}
		capturedCh := make(chan struct{}, 1)
		checkpointExecutorFn = func(context.Context, snapshotruntime.Runtime, logr.Logger, executor.CheckpointRequest, *types.AgentConfig) error {
			select {
			case capturedCh <- struct{}{}:
			default:
			}
			return nil
		}

		agent := &HibernautAgent{
			cfg:                    &types.AgentConfig{NodeName: "node-2", Storage: types.StorageSpec{BasePath: t.TempDir()}},
			rt:                     &fakeTestRuntime{pid: 5500},
			clientset:              k8sfake.NewSimpleClientset(pod),
			dynClient:              dynamicfake.NewSimpleDynamicClientWithCustomListKinds(runtime.NewScheme(), listKinds, sm),
			log:                    logr.Discard(),
			activeCaptures:         make(map[string]chan struct{}),
			activeCaptureSnapshots: make(map[string]int),
			capturedPods:           make(map[string]bool),
		}

		// classifyCaptureIntent must allow second-hop capture even before reconcileNode populates in-memory maps!
		if intent := agent.classifyCaptureIntent(ctx, pod, "SimulatedPreemption"); !intent.shouldCapture {
			t.Fatalf("classifyCaptureIntent skipped restored pod lacking annRestoreDone: %+v", intent)
		}

		// reconcileNode must NOT re-enter restorePodOnce; it must fall through into preemption capture monitoring!
		agent.reconcileNode(ctx)
		select {
		case <-capturedCh:
		case <-time.After(2 * time.Second):
			t.Fatal("reconcileNode did not fall through to capture monitoring for already-restored pod")
		}
		if restoreRuns.Load() != 0 {
			t.Fatalf("expected 0 duplicate restore runs, got %d", restoreRuns.Load())
		}
	})

	t.Run("promote_after_failed_early_Snapshotting_and_skip_state_on_transient_failure", func(t *testing.T) {
		gcsClient, gcsSrv := newFakeAgentGCS(t, "test-bkt", "hibernaut")
		snapNMinus1 := "01aa-prev"
		snapN := "02bb-new"
		seedAgentCommittedSnapshot(t, gcsClient, "default", snapNMinus1, "trainer", 1024)
		seedAgentCommittedSnapshot(t, gcsClient, "default", snapN, "trainer", 1024)
		_ = gcsClient.SaveWorkloadState(ctx, gcsstore.WorkloadState{
			LogicalKey:     "default/cas1-job",
			Namespace:      "default",
			WorkloadKind:   "Job",
			WorkloadName:   "cas1-job",
			ContainerName:  "trainer",
			LastSnapshotID: snapNMinus1,
			SnapshotBucket: "test-bkt",
			Phase:          "Running",
			UpdatedAt:      time.Now().UTC(),
		})

		pod := &corev1.Pod{
			ObjectMeta: metav1.ObjectMeta{
				Name:      "cas1-pod",
				Namespace: "default",
				UID:       "uid-cas1",
				Labels:    map[string]string{workload.LabelEnabled: "true", "batch.kubernetes.io/job-name": "cas1-job"},
				OwnerReferences: []metav1.OwnerReference{{
					APIVersion: "batch/v1",
					Kind:       "Job",
					Name:       "cas1-job",
					UID:        "uid-cas1-job",
					Controller: ptr.To(true), BlockOwnerDeletion: ptr.To(true),
				}},
			},
			Spec: corev1.PodSpec{NodeName: "node-1", Containers: []corev1.Container{{Name: "trainer"}}},
		}

		// 1. Early Snapshotting status write failed: CR is still phase=Running, activePod=cas1-pod, inProgressSnapshotID="".
		sm := &unstructured.Unstructured{
			Object: map[string]interface{}{
				"apiVersion": "hibernaut.gke.io/v1alpha1",
				"kind":       "Hibernaut",
				"metadata":   map[string]interface{}{"name": "cas1-job", "namespace": "default"},
				"status": map[string]interface{}{
					"phase":          "Running",
					"activePod":      "cas1-pod",
					"currentNode":    "node-1",
					"lastSnapshotID": snapNMinus1,
				},
			},
		}
		dynClient := dynamicfake.NewSimpleDynamicClientWithCustomListKinds(runtime.NewScheme(), listKinds, sm)
		var forceTransient atomic.Bool
		forceTransient.Store(true)
		dynClient.PrependReactor("update", "hibernauts", func(action k8stesting.Action) (bool, runtime.Object, error) {
			if forceTransient.Load() {
				return true, nil, apierrors.NewServiceUnavailable("apiserver overloaded")
			}
			return false, nil, nil
		})

		agent := &HibernautAgent{
			cfg:       &types.AgentConfig{NodeName: "node-1", Storage: types.StorageSpec{BasePath: t.TempDir()}},
			clientset: k8sfake.NewSimpleClientset(pod),
			dynClient: dynClient,
			gcsClient: gcsClient,
			log:       logr.Discard(),
		}

		// Transient failure MUST NOT overwrite state.json and MUST retain snapN in GCS!
		agent.promoteCommittedCapture(ctx, pod, snapN, "test-bkt", snapNMinus1, "test-bkt", "", "", "trainer",
			time.Now().Add(-3*time.Second), time.Second, 1024, 100, "",
			captureIntent{shouldCapture: true, postPhase: "Migrating", reasonLabel: "GCESpotPreemption"})
		ws1, _ := gcsClient.LoadWorkloadState(ctx, "default/cas1-job")
		if ws1 == nil || ws1.LastSnapshotID != snapNMinus1 {
			t.Fatalf("state.json overwritten during transient API error: %+v", ws1)
		}
		if !gcsSrv.hasSnapshotIndex("test-bkt", snapN, "trainer") {
			t.Fatal("expected snapN retained in GCS after transient error")
		}

		// Once transient error clears, promotes snapN even though inProgressSnapshotID==""!
		forceTransient.Store(false)
		agent.promoteCommittedCapture(ctx, pod, snapN, "test-bkt", snapNMinus1, "test-bkt", "", "", "trainer",
			time.Now().Add(-3*time.Second), time.Second, 1024, 100, "",
			captureIntent{shouldCapture: true, postPhase: "Migrating", reasonLabel: "GCESpotPreemption"})
		afterSM, _ := dynClient.Resource(hibernautGVR).Namespace("default").Get(ctx, "cas1-job", metav1.GetOptions{})
		gotLast, _, _ := unstructured.NestedString(afterSM.Object, "status", "lastSnapshotID")
		ws2, _ := gcsClient.LoadWorkloadState(ctx, "default/cas1-job")
		if gotLast != snapN || ws2 == nil || ws2.LastSnapshotID != snapN {
			t.Fatalf("expected snapN promoted to CR (%q) and state.json (%+v)", gotLast, ws2)
		}
	})

	t.Run("helpers", func(t *testing.T) {
		// 1. busctl PreparingForShutdown parser + DisruptionTarget TerminationByKubelet condition.
		if !parseLogindPreparingForShutdownOutput("b true\n") || parseLogindPreparingForShutdownOutput("b false\n") {
			t.Fatal("unexpected parseLogindPreparingForShutdownOutput behavior")
		}
		podDisrupted := &corev1.Pod{
			Status: corev1.PodStatus{
				Conditions: []corev1.PodCondition{{
					Type:   corev1.DisruptionTarget,
					Status: corev1.ConditionTrue,
					Reason: "TerminationByKubelet",
				}},
			},
		}
		if !hasPodDisruptionTargetCondition(podDisrupted) || !hasKubeletShutdownDisruption(podDisrupted) {
			t.Fatal("expected TerminationByKubelet DisruptionTarget condition to be recognized as kubelet shutdown disruption")
		}

		// 2. X-OPS-INHIBIT pipe-bound child exits immediately when parent closes/cancels context.
		inhibitCtx, cancelInhibit := context.WithCancel(ctx)
		pidFile := filepath.Join(t.TempDir(), "child.pid")
		errCh := make(chan error, 1)
		go func() {
			errCh <- runPipeBoundInhibitorChild(inhibitCtx, func(cmdCtx context.Context) *exec.Cmd {
				return exec.CommandContext(cmdCtx, "sh", "-c", fmt.Sprintf("echo $$ > %q; cat >/dev/null", pidFile))
			})
		}()
		deadline := time.Now().Add(2 * time.Second)
		for time.Now().Before(deadline) {
			if _, sErr := os.Stat(pidFile); sErr == nil {
				break
			}
			time.Sleep(10 * time.Millisecond)
		}
		cancelInhibit()
		select {
		case <-errCh:
		case <-time.After(2 * time.Second):
			t.Fatal("runPipeBoundInhibitorChild did not exit promptly after context cancel")
		}

		// 3. sharedEmptyDirMountPaths returns only emptyDir mounts shared across >=2 concurrent containers.
		sidecarAlways := corev1.ContainerRestartPolicyAlways
		podShared := &corev1.Pod{
			Spec: corev1.PodSpec{
				Volumes: []corev1.Volume{
					{Name: "snapshot-control", VolumeSource: corev1.VolumeSource{EmptyDir: &corev1.EmptyDirVolumeSource{}}},
					{Name: "private-cache", VolumeSource: corev1.VolumeSource{EmptyDir: &corev1.EmptyDirVolumeSource{}}},
					{Name: "shared-scratch", VolumeSource: corev1.VolumeSource{EmptyDir: &corev1.EmptyDirVolumeSource{}}},
					{Name: "sidecar-logs", VolumeSource: corev1.VolumeSource{EmptyDir: &corev1.EmptyDirVolumeSource{}}},
				},
				InitContainers: []corev1.Container{
					{
						Name:          "otel-sidecar",
						RestartPolicy: &sidecarAlways,
						VolumeMounts:  []corev1.VolumeMount{{Name: "sidecar-logs", MountPath: "/var/log/shared"}},
					},
				},
				Containers: []corev1.Container{
					{
						Name: "trainer",
						VolumeMounts: []corev1.VolumeMount{
							{Name: "snapshot-control", MountPath: "/snapshot-control"},
							{Name: "private-cache", MountPath: "/cache"},
							{Name: "shared-scratch", MountPath: "/scratch"},
							{Name: "sidecar-logs", MountPath: "/var/log/shared"},
						},
					},
					{
						Name:         "helper",
						VolumeMounts: []corev1.VolumeMount{{Name: "shared-scratch", MountPath: "/scratch"}},
					},
				},
			},
		}
		gotShared := sharedEmptyDirMountPaths(podShared, "trainer")
		if strings.Join(gotShared, ",") != "/scratch,/var/log/shared" {
			t.Fatalf("sharedEmptyDirMountPaths = %v, want [/scratch /var/log/shared]", gotShared)
		}

		// 4. listenPrestopLoopback returns EADDRINUSE cleanly when port is already bound.
		ln1, err := listenPrestopLoopback("127.0.0.1:0", logr.Discard())
		if err != nil {
			t.Fatalf("first listenPrestopLoopback failed: %v", err)
		}
		defer ln1.Close()
		if _, err2 := listenPrestopLoopback(ln1.Addr().String(), logr.Discard()); err2 == nil {
			t.Fatal("expected second listenPrestopLoopback on bound port to fail with EADDRINUSE")
		}

		// 5. /readyz returns 503 when WIF token refresh fails and 200 when valid.
		t.Setenv("GCE_ACCESS_TOKEN", "")
		badClient := gcsstore.NewClient("valid-bucket", "hibernaut")
		badClient.SetWorkloadIdentityConfigForTest(&gcsstore.WorkloadIdentityConfig{
			RequireWorkloadIdentity: true,
			MetadataBaseURL:         "http://127.0.0.1:1",
			ProjectedKSATokenFile:   filepath.Join(t.TempDir(), "missing-token"),
			DefaultKSATokenFile:     filepath.Join(t.TempDir(), "missing-default-token"),
		})
		unreadyAgent := &HibernautAgent{gcsClient: badClient, log: logr.Discard()}
		rec503 := httptest.NewRecorder()
		unreadyAgent.handleReadyz(rec503, httptest.NewRequest(http.MethodGet, "/readyz", nil))
		if rec503.Code != http.StatusServiceUnavailable {
			t.Fatalf("expected /readyz 503 when WIF token unavailable, got %d", rec503.Code)
		}

		t.Setenv("GCE_ACCESS_TOKEN", "static-test-token")
		okClient := gcsstore.NewClient("valid-bucket", "hibernaut")
		readyAgent := &HibernautAgent{gcsClient: okClient, log: logr.Discard()}
		rec200 := httptest.NewRecorder()
		readyAgent.handleReadyz(rec200, httptest.NewRequest(http.MethodGet, "/readyz", nil))
		if rec200.Code != http.StatusOK {
			t.Fatalf("expected /readyz 200 when GCS token valid, got %d", rec200.Code)
		}

		// 6. terminateStoppedCheckpointedContainer unfreezes verified cgroup, SIGKILLs only starttime/cgroup-verified PIDs,
		//    refuses to unfreeze or SIGKILL recycled PIDs when ResolveContainer fails or starttime/cgroup changes, and calls TerminateContainer.
		origSigkill := sigkillHostPIDFn
		origResolveCg := resolveCgroupRootFromHostPIDFn
		origCgRoot := hostCgroupRootPath
		origReadST := readHostPIDStartTimeFn
		t.Cleanup(func() {
			sigkillHostPIDFn = origSigkill
			resolveCgroupRootFromHostPIDFn = origResolveCg
			hostCgroupRootPath = origCgRoot
			readHostPIDStartTimeFn = origReadST
		})
		cgRoot := t.TempDir()
		cgRel := "kubepods.slice/pod-defer.slice/cri-containerd-ctr-defer-1.scope"
		unrelatedCgRel := "system.slice/kubelet.service"
		if err := os.MkdirAll(filepath.Join(cgRoot, cgRel), 0o755); err != nil {
			t.Fatal(err)
		}
		if err := os.MkdirAll(filepath.Join(cgRoot, unrelatedCgRel), 0o755); err != nil {
			t.Fatal(err)
		}
		freezeFile := filepath.Join(cgRoot, cgRel, "cgroup.freeze")
		unrelatedFreezeFile := filepath.Join(cgRoot, unrelatedCgRel, "cgroup.freeze")
		if err := os.WriteFile(freezeFile, []byte("1\n"), 0o644); err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(unrelatedFreezeFile, []byte("1\n"), 0o644); err != nil {
			t.Fatal(err)
		}
		hostCgroupRootPath = cgRoot
		liveStartTimes := map[int]uint64{
			21523: 1001,
			21818: 1002,
			21825: 9999, // PID 21825 recycled by a newer process!
		}
		liveCgroups := map[int]string{
			21523: cgRel,
			21818: cgRel,
			21825: unrelatedCgRel,
		}
		readHostPIDStartTimeFn = func(pid int) (uint64, bool) {
			st, ok := liveStartTimes[pid]
			return st, ok
		}
		resolveCgroupRootFromHostPIDFn = func(pid int) (string, error) {
			if c, ok := liveCgroups[pid]; ok {
				return c, nil
			}
			return "", fmt.Errorf("no cgroup for %d", pid)
		}
		var killed []int
		sigkillHostPIDFn = func(pid int) error {
			killed = append(killed, pid)
			return nil
		}
		var terminatedCtr string
		rt := &fakeTestRuntime{
			pid: 21523,
			onTerminate: func(cid string) error {
				terminatedCtr = cid
				return nil
			},
		}
		killAgent := &HibernautAgent{rt: rt, log: logr.Discard()}
		capturedTargets := []capturedHostPID{
			{pid: 21523, startTime: 1001, cgroupRel: cgRel},
			{pid: 21818, startTime: 1002, cgroupRel: cgRel},
			{pid: 21825, startTime: 1003, cgroupRel: cgRel},
		}
		killAgent.terminateStoppedCheckpointedContainer(context.Background(), &corev1.Pod{ObjectMeta: metav1.ObjectMeta{Name: "p-defer"}}, "ctr-defer-1", capturedTargets, "post_commit_preempted_node")
		if raw, _ := os.ReadFile(freezeFile); strings.TrimSpace(string(raw)) != "0" {
			t.Fatalf("expected cgroup.freeze unfrozen to 0, got %q", string(raw))
		}
		if fmt.Sprint(killed) != "[21523 21818]" {
			t.Fatalf("killed PIDs = %v, want [21523 21818] (recycled PID 21825 must NOT be SIGKILLed)", killed)
		}
		if terminatedCtr != "ctr-defer-1" {
			t.Fatalf("terminatedCtr = %q, want ctr-defer-1", terminatedCtr)
		}

		// When ResolveContainer fails AND targets[0] has been recycled into an unrelated cgroup, neither unfreeze nor SIGKILL occurs.
		killed = nil
		reapedAgent := &HibernautAgent{rt: &fakeTestRuntime{pid: 0}, log: logr.Discard()}
		reapedAgent.terminateStoppedCheckpointedContainer(context.Background(), &corev1.Pod{ObjectMeta: metav1.ObjectMeta{Name: "p-reaped"}}, "ctr-reaped", []capturedHostPID{
			{pid: 21825, startTime: 1003, cgroupRel: cgRel},
		}, "reaped_container")
		if len(killed) != 0 {
			t.Fatalf("expected 0 SIGKILLs when ResolveContainer failed and recorded PID was recycled, got %v", killed)
		}
		if raw, _ := os.ReadFile(unrelatedFreezeFile); strings.TrimSpace(string(raw)) != "1" {
			t.Fatalf("recycled PID's unrelated cgroup.freeze was touched: %q", string(raw))
		}

		// 7. fail-closed restore owner-chain verification when clientset!= nil and claimed Job is NotFound.
		d5Agent := &HibernautAgent{
			clientset: k8sfake.NewSimpleClientset(),
			dynClient: dynamicfake.NewSimpleDynamicClientWithCustomListKinds(runtime.NewScheme(), map[schema.GroupVersionResource]string{
				hibernautGVR: "HibernautList",
				jobSetGVR:    "JobSetList",
			}),
			log: logr.Discard(),
		}
		phantomPod := &corev1.Pod{
			ObjectMeta: metav1.ObjectMeta{
				Name:      "forged-restore-0",
				Namespace: "default",
				UID:       "uid-forged-pod",
				Labels:    map[string]string{workload.LabelEnabled: "true", "batch.kubernetes.io/job-name": "deleted-victim-job"},
				OwnerReferences: []metav1.OwnerReference{{
					APIVersion: "batch/v1", Kind: "Job", Name: "deleted-victim-job", UID: "uid-deleted-victim", Controller: ptr.To(true), BlockOwnerDeletion: ptr.To(true),
				}},
			},
		}
		phantomTarget, ok := resolvePodMigrationTarget(phantomPod)
		if !ok {
			t.Fatal("expected phantomPod to syntactically resolve target")
		}
		if err := d5Agent.verifyRestorePodOwnerChain(context.Background(), phantomPod, phantomTarget, nil, "1234-snap-victim"); err == nil {
			t.Fatal("verifyRestorePodOwnerChain failed open when clientset!= nil and parent Job is NotFound")
		}

		// 8. handlePreStop matches sm= pod with TerminationByKubelet even when DeletionTimestamp is nil and hostShuttingDown is false.
		origStopFn := hostSystemStateStoppingFn
		origSysSched := hostSystemdShutdownScheduledPath
		t.Cleanup(func() {
			hostSystemStateStoppingFn = origStopFn
			hostSystemdShutdownScheduledPath = origSysSched
		})
		hostSystemStateStoppingFn = func(context.Context) bool { return false }
		hostSystemdShutdownScheduledPath = filepath.Join(t.TempDir(), "no-scheduled")
		prestopKey := []byte("0123456789abcdef0123456789abcdef")
		nonce := "aabbccdd11223344"
		tok := internalauth.ComputePrestopToken(prestopKey, "default", "term-job", nonce)
		termJob := &batchv1.Job{
			ObjectMeta: metav1.ObjectMeta{Name: "term-job", Namespace: "default", UID: "uid-term-job"},
		}
		termPod := &corev1.Pod{
			ObjectMeta: metav1.ObjectMeta{
				Name:      "term-job-0",
				Namespace: "default",
				UID:       "uid-term-pod-0",
				Labels:    map[string]string{workload.LabelEnabled: "true", "batch.kubernetes.io/job-name": "term-job"},
				Annotations: map[string]string{
					internalauth.AnnPrestopAuth:  internalauth.PrestopAuthHMACV1,
					internalauth.AnnPrestopNonce: nonce,
				},
				OwnerReferences: []metav1.OwnerReference{{
					APIVersion: "batch/v1", Kind: "Job", Name: "term-job", UID: "uid-term-job", Controller: ptr.To(true), BlockOwnerDeletion: ptr.To(true),
				}},
			},
			Spec: corev1.PodSpec{NodeName: "node-1", Containers: []corev1.Container{{Name: "trainer"}}},
			Status: corev1.PodStatus{
				Phase:  corev1.PodRunning,
				Reason: "TerminationByKubelet",
				ContainerStatuses: []corev1.ContainerStatus{{
					Name:        "trainer",
					ContainerID: "containerd://ctr-term-1",
					State:       corev1.ContainerState{Running: &corev1.ContainerStateRunning{StartedAt: metav1.Now()}},
				}},
			},
		}
		var capturedDisruptedPod atomic.Int32
		origCkpt := checkpointExecutorFn
		t.Cleanup(func() { checkpointExecutorFn = origCkpt })
		checkpointExecutorFn = func(context.Context, snapshotruntime.Runtime, logr.Logger, executor.CheckpointRequest, *types.AgentConfig) error {
			capturedDisruptedPod.Add(1)
			return nil
		}
		tmpBase := t.TempDir()
		cfgAgent := &types.AgentConfig{NodeName: "node-1"}
		cfgAgent.Storage.BasePath = tmpBase
		psAgent := &HibernautAgent{
			cfg:               cfgAgent,
			nodeName:          "node-1",
			clientset:         k8sfake.NewSimpleClientset(termJob, termPod),
			dynClient:         dynamicfake.NewSimpleDynamicClientWithCustomListKinds(runtime.NewScheme(), map[schema.GroupVersionResource]string{hibernautGVR: "HibernautList"}),
			rt:                &fakeTestRuntime{pid: 4321},
			prestopHMACKey:    prestopKey,
			authLoadedAt:      time.Now(),
			activeCaptures:    make(map[string]chan struct{}),
			activeCapturePods: make(map[string]*corev1.Pod),
			log:               logr.Discard(),
		}
		reqPS := httptest.NewRequest(http.MethodGet, "/prestop?ns=default&sm=term-job", nil)
		reqPS.RemoteAddr = "127.0.0.1:54322"
		reqPS.Header.Set(internalauth.HeaderPrestopToken, tok)
		recPS := httptest.NewRecorder()
		psAgent.handlePreStop(recPS, reqPS)
		if recPS.Code != http.StatusOK || capturedDisruptedPod.Load() == 0 {
			t.Fatalf("expected handlePreStop sm= with TerminationByKubelet to trigger capture even when busctl fails open, got code=%d body=%q captures=%d",
				recPS.Code, recPS.Body.String(), capturedDisruptedPod.Load())
		}

		// 9. Hop 1 KueuePreemption: ensureRunningStatus must not overwrite Suspended/inProgressSnapshotID while pod is terminating or preempted,
		//    and casPromoteCommittedCaptureWithEarlyStatus succeeds when curInProg == contentUID and curPhase == "Suspended".
		nowMeta := metav1.Now()
		kueuePod := &corev1.Pod{
			ObjectMeta: metav1.ObjectMeta{
				Name:              "s2-kueue-low-0",
				Namespace:         "default",
				UID:               "uid-s2-kueue-low",
				DeletionTimestamp: &nowMeta,
				Labels:            map[string]string{workload.LabelEnabled: "true", "batch.kubernetes.io/job-name": "s2-kueue-low"},
				OwnerReferences: []metav1.OwnerReference{{
					APIVersion: "batch/v1", Kind: "Job", Name: "s2-kueue-low", UID: "uid-job-s2-kueue-low", Controller: ptr.To(true), BlockOwnerDeletion: ptr.To(true),
				}},
			},
			Spec:   corev1.PodSpec{NodeName: "node-1", Containers: []corev1.Container{{Name: "trainer"}}},
			Status: corev1.PodStatus{Phase: corev1.PodRunning},
		}
		kueueSM := &unstructured.Unstructured{
			Object: map[string]interface{}{
				"apiVersion": "hibernaut.gke.io/v1alpha1",
				"kind":       "Hibernaut",
				"metadata": map[string]interface{}{
					"name":      "s2-kueue-low",
					"namespace": "default",
					"annotations": map[string]interface{}{
						workload.AnnotationKueuePreempted: "true",
					},
				},
				"status": map[string]interface{}{
					"phase":                "Suspended",
					"activePod":            "s2-kueue-low-0",
					"currentNode":          "node-1",
					"inProgressSnapshotID": "6e76-snap-s2-kueue-low",
					"kueueEvicted":         true,
				},
			},
		}
		kueueDyn := dynamicfake.NewSimpleDynamicClientWithCustomListKinds(runtime.NewScheme(), listKinds, kueueSM)
		kueueAgent := &HibernautAgent{
			cfg:            &types.AgentConfig{NodeName: "node-1"},
			nodeName:       "node-1",
			clientset:      k8sfake.NewSimpleClientset(kueuePod),
			dynClient:      kueueDyn,
			activeCaptures: make(map[string]chan struct{}),
			capturedPods:   make(map[string]bool),
			log:            logr.Discard(),
		}
		kueueAgent.ensureRunningStatus(ctx, kueuePod)
		afterEnsure, _ := kueueDyn.Resource(hibernautGVR).Namespace("default").Get(ctx, "s2-kueue-low", metav1.GetOptions{})
		if gotPhase, _, _ := unstructured.NestedString(afterEnsure.Object, "status", "phase"); gotPhase != "Suspended" {
			t.Fatalf("ensureRunningStatus overwrote Hop 1 KueuePreemption phase to %q", gotPhase)
		}
		promotedSM, outcome := kueueAgent.casPromoteCommittedCapture(ctx, kueuePod, "6e76-snap-s2-kueue-low", map[string]interface{}{
			"phase":                "Suspended",
			"lastSnapshotID":       "6e76-snap-s2-kueue-low",
			"inProgressSnapshotID": "",
			"currentNode":          "",
			"targetNode":           "",
		})
		if outcome != promoteSucceeded || promotedSM == nil {
			t.Fatalf("expected Hop 1 KueuePreemption promotion to succeed when curInProg matches and phase is Suspended, got %v", outcome)
		}
	})
}

func TestKindPodKueueTerminationTargetAndCustomCRDCaptureIntent(t *testing.T) {
	origMeta := gceMetadataBaseURL
	gceMetadataBaseURL = ""
	t.Cleanup(func() { gceMetadataBaseURL = origMeta })

	now := metav1.Now()
	// 1. Real upstream Kueue PodGroup Pod preempted with TerminationTarget=True (WorkloadEvictedDueToPreempted) -> capture as Suspended!
	pgPod := &corev1.Pod{
		ObjectMeta: metav1.ObjectMeta{
			Name:              "pg-worker-0",
			Namespace:         "ml",
			DeletionTimestamp: &now,
			Labels: map[string]string{
				workload.LabelEnabled:           "true",
				workload.LabelKueuePodGroupName: "my-pg",
				workload.LabelReplicaIndex:      "0",
			},
			Annotations: map[string]string{
				workload.LabelKueuePodGroupTotalCount: "1",
			},
		},
		Status: corev1.PodStatus{
			Phase: corev1.PodRunning,
			Conditions: []corev1.PodCondition{{
				Type:   corev1.PodConditionType("TerminationTarget"),
				Status: corev1.ConditionTrue,
				Reason: "WorkloadEvictedDueToPreempted",
			}},
		},
	}

	// 2. Custom CRD OwnerReference Pod with explicit workload-key -> capture as Suspended on eviction/delete!
	isCtrl := true
	crdPod := &corev1.Pod{
		ObjectMeta: metav1.ObjectMeta{
			Name:              "custom-worker-0",
			Namespace:         "ml",
			DeletionTimestamp: &now,
			Labels: map[string]string{
				workload.LabelEnabled: "true",
			},
			Annotations: map[string]string{
				workload.AnnotationWorkloadKey:  "custom-run",
				workload.AnnotationReplicaIndex: "0",
			},
			OwnerReferences: []metav1.OwnerReference{{
				APIVersion: "example.com/v1alpha1",
				Kind:       "CustomTrainingJob",
				Name:       "run-1",
				UID:        "uid-custom-1",
				Controller: &isCtrl,
			}},
		},
		Status: corev1.PodStatus{Phase: corev1.PodRunning},
	}

	// 3. Ownerless standalone Pod without DisruptionTarget/TerminationTarget -> skip on direct kubectl delete pod!
	standalonePod := &corev1.Pod{
		ObjectMeta: metav1.ObjectMeta{
			Name:              "standalone-0",
			Namespace:         "ml",
			DeletionTimestamp: &now,
			Labels: map[string]string{
				workload.LabelEnabled: "true",
			},
			Annotations: map[string]string{
				workload.AnnotationWorkloadKey: "standalone-key",
			},
		},
		Status: corev1.PodStatus{Phase: corev1.PodRunning},
	}

	agent := &HibernautAgent{
		cfg:       &types.AgentConfig{NodeName: "node-1"},
		nodeName:  "node-1",
		clientset: k8sfake.NewSimpleClientset(pgPod, crdPod, standalonePod),
		log:       logr.Discard(),
	}

	ctx := context.Background()
	if intent := agent.classifyCaptureIntent(ctx, pgPod, "KubeletPreStopHook"); !intent.shouldCapture || intent.postPhase != "Suspended" {
		t.Fatalf("expected Kueue PodGroup TerminationTarget preemption to capture as Suspended, got %+v", intent)
	}
	if intent := agent.classifyCaptureIntent(ctx, crdPod, "KubeletPreStopHook"); !intent.shouldCapture || intent.postPhase != "Suspended" {
		t.Fatalf("expected Custom CRD owned Pod eviction to capture as Suspended, got %+v", intent)
	}
	if intent := agent.classifyCaptureIntent(ctx, standalonePod, "KubeletPreStopHook"); intent.shouldCapture {
		t.Fatalf("expected ownerless standalone Pod unmarked delete to skip capture, got %+v", intent)
	}

	// 4. verifyAuthorizedRestoreSnapshot MUST allow custom CRD OwnerReference Pods with explicit
	// workload-key while continuing to reject built-in unsupported controllers (ReplicaSet/Deployment).
	customSM := &unstructured.Unstructured{
		Object: map[string]interface{}{
			"apiVersion": "hibernaut.gke.io/v1alpha1",
			"kind":       "Hibernaut",
			"metadata": map[string]interface{}{
				"name":      "custom-run-0",
				"namespace": "ml",
			},
			"spec": map[string]interface{}{
				"workloadKind": workload.KindPod,
				"logicalKey":   "ml/custom-run-0",
			},
			"status": map[string]interface{}{
				"lastSnapshotID": "1234-snap-custom-0",
			},
		},
	}
	listKinds := map[schema.GroupVersionResource]string{hibernautGVR: "HibernautList"}
	crdDyn := dynamicfake.NewSimpleDynamicClientWithCustomListKinds(runtime.NewScheme(), listKinds, customSM)
	crdRestorePod := crdPod.DeepCopy()
	crdRestorePod.DeletionTimestamp = nil
	crdRestorePod.Annotations[annRestoreFrom] = "1234-snap-custom-0"
	agentAuth := &HibernautAgent{
		cfg:       &types.AgentConfig{NodeName: "node-2"},
		nodeName:  "node-2",
		clientset: k8sfake.NewSimpleClientset(crdRestorePod),
		dynClient: crdDyn,
		log:       logr.Discard(),
	}
	if err := agentAuth.verifyAuthorizedRestoreSnapshot(ctx, crdRestorePod, "1234-snap-custom-0"); err != nil {
		t.Fatalf("expected custom CRD OwnerReference Pod to be authorized to restore its snapshot, got: %v", err)
	}
	blockedRS := crdRestorePod.DeepCopy()
	blockedRS.OwnerReferences = []metav1.OwnerReference{{
		APIVersion: "apps/v1",
		Kind:       "ReplicaSet",
		Name:       "evil-rs",
		UID:        "uid-rs-1",
		Controller: &isCtrl,
	}}
	if err := agentAuth.verifyAuthorizedRestoreSnapshot(ctx, blockedRS, "1234-snap-custom-0"); err == nil {
		t.Fatal("expected ReplicaSet-owned Pod to remain rejected by verifyAuthorizedRestoreSnapshot")
	}

	// 5. Controller-expired snapshot under ColdRestart returns expiredRestoreSnapshotError
	// (allowing clean in-place ColdRestart), while Fail policy or mismatched snapshot ID
	// still returns unauthorizedRestoreSnapshotError!
	expiredSM := &unstructured.Unstructured{
		Object: map[string]interface{}{
			"apiVersion": "hibernaut.gke.io/v1alpha1",
			"kind":       "Hibernaut",
			"metadata": map[string]interface{}{
				"name":      "custom-run-0",
				"namespace": "ml",
				"annotations": map[string]interface{}{
					annExpiredSnapshotID: "1234-snap-expired",
				},
			},
			"spec": map[string]interface{}{
				"workloadKind": workload.KindPod,
				"logicalKey":   "ml/custom-run-0",
			},
			"status": map[string]interface{}{
				"phase":          "Pending",
				"lastSnapshotID": "",
			},
		},
	}
	expDyn := dynamicfake.NewSimpleDynamicClientWithCustomListKinds(runtime.NewScheme(), listKinds, expiredSM)
	expAgent := &HibernautAgent{
		cfg:       &types.AgentConfig{NodeName: "node-2"},
		nodeName:  "node-2",
		clientset: k8sfake.NewSimpleClientset(crdRestorePod),
		dynClient: expDyn,
		log:       logr.Discard(),
	}
	coldPod := crdRestorePod.DeepCopy()
	coldPod.Annotations[workload.AnnotationFallbackPolicy] = workload.FallbackColdRestart
	if err := expAgent.verifyAuthorizedRestoreSnapshot(ctx, coldPod, "1234-snap-expired"); !isExpiredRestoreSnapshotError(err) {
		t.Fatalf("expected expiredRestoreSnapshotError for controller-expired snapshot under ColdRestart, got %v", err)
	}
	// Mismatched snapshot ID must still fail closed as unauthorized.
	if err := expAgent.verifyAuthorizedRestoreSnapshot(ctx, coldPod, "9999-forged-snap"); !isUnauthorizedRestoreSnapshotError(err) {
		t.Fatalf("expected unauthorizedRestoreSnapshotError for non-matching snapshot ID, got %v", err)
	}
	// Fail policy must still fail closed as unauthorized (never ColdRestart).
	failPod := crdRestorePod.DeepCopy()
	failPod.Annotations[workload.AnnotationFallbackPolicy] = workload.FallbackFail
	if err := expAgent.verifyAuthorizedRestoreSnapshot(ctx, failPod, "1234-snap-expired"); !isUnauthorizedRestoreSnapshotError(err) {
		t.Fatalf("expected unauthorizedRestoreSnapshotError for expired snapshot under Fail policy, got %v", err)
	}

	// 6. S3_ALLOWED_BUCKETS must be honored by agent.allowedBuckets().
	t.Setenv("S3_ALLOWED_BUCKETS", "peer-s3-bucket-a, peer-s3-bucket-b")
	allowed := expAgent.allowedBuckets()
	if !allowed["peer-s3-bucket-a"] || !allowed["peer-s3-bucket-b"] {
		t.Fatalf("expected S3_ALLOWED_BUCKETS in agent.allowedBuckets(), got %v", allowed)
	}
}

func TestAgentMaxSnapshotAgeFallbackNoDoubleCountAndEntrypointExpiry(t *testing.T) {
	ctx := context.Background()
	origWrite := writeControlSentinelFn
	origPollTimeout := restoreContainerPollTimeout
	origPollInterval := restoreContainerPollInterval
	var sentinels map[string]string
	var sentinelMu sync.Mutex
	sentinels = make(map[string]string)
	writeControlSentinelFn = func(_ int, fileName string, content []byte) error {
		sentinelMu.Lock()
		sentinels[fileName] = string(content)
		sentinelMu.Unlock()
		return nil
	}
	restoreContainerPollTimeout = 500 * time.Millisecond
	restoreContainerPollInterval = 10 * time.Millisecond
	t.Cleanup(func() {
		writeControlSentinelFn = origWrite
		restoreContainerPollTimeout = origPollTimeout
		restoreContainerPollInterval = origPollInterval
	})

	listKinds := map[schema.GroupVersionResource]string{hibernautGVR: "HibernautList"}
	isCtrl := true
	makeJobPod := func(uid, name, jobName, policy string, entrypoint bool) *corev1.Pod {
		anns := map[string]string{
			annMigrationName:                  jobName,
			workload.AnnotationFallbackPolicy: policy,
		}
		if entrypoint {
			anns[annEntrypointContainer] = "true"
		}
		return &corev1.Pod{
			ObjectMeta: metav1.ObjectMeta{
				Name:        name,
				Namespace:   "default",
				UID:         k8stypes.UID(uid),
				Labels:      map[string]string{workload.LabelEnabled: "true", workload.LabelBatchJobName: jobName},
				Annotations: anns,
				OwnerReferences: []metav1.OwnerReference{{
					APIVersion: "batch/v1", Kind: "Job", Name: jobName, UID: k8stypes.UID("uid-" + jobName), Controller: &isCtrl, BlockOwnerDeletion: &isCtrl,
				}},
			},
			Spec: corev1.PodSpec{
				NodeName: "node-gpu-1",
				Containers: []corev1.Container{{
					Name: "trainer",
					Resources: corev1.ResourceRequirements{
						Limits: corev1.ResourceList{"nvidia.com/gpu": resource.MustParse("1")},
					},
				}},
			},
			Status: corev1.PodStatus{
				Phase: corev1.PodRunning,
				ContainerStatuses: []corev1.ContainerStatus{{
					Name:        "trainer",
					ContainerID: "containerd://ctr-" + name,
				}},
			},
		}
	}

	// 1. handlePendingCheckpointFailedFallback after maxSnapshotAge expiry under ColdRestart:
	// MUST NOT double-increment coldRestartCount (stays 1) and MUST preserve maxSnapshotAge reason!
	t.Run("expired_snapshot_coldrestart_preserves_reason_and_does_not_double_count", func(t *testing.T) {
		pod1 := makeJobPod("uid-pod-exp-1", "age-job-pod-1", "age-job", workload.FallbackColdRestart, false)
		pod2 := makeJobPod("uid-pod-int-2", "age-job-pod-2", "age-job", workload.FallbackColdRestart, false)
		sm := &unstructured.Unstructured{
			Object: map[string]interface{}{
				"apiVersion": "hibernaut.gke.io/v1alpha1",
				"kind":       "Hibernaut",
				"metadata": map[string]interface{}{
					"name":      "age-job",
					"namespace": "default",
					"annotations": map[string]interface{}{
						annExpiredSnapshotID: "snap-exp-1",
					},
				},
				"status": map[string]interface{}{
					"phase":                 "Pending",
					"coldRestartCount":      int64(1),
					"lastColdRestartReason": "Snapshot snap-exp-1 (age 2m0s) exceeds maxSnapshotAge (1m0s)",
				},
			},
		}
		dyn := dynamicfake.NewSimpleDynamicClientWithCustomListKinds(runtime.NewScheme(), listKinds, sm)
		agent := &HibernautAgent{
			cfg:       &types.AgentConfig{NodeName: "node-gpu-1"},
			nodeName:  "node-gpu-1",
			rt:        &fakeTestRuntime{pid: 4242},
			mounter:   &fakeTestRestoreMounter{},
			clientset: k8sfake.NewSimpleClientset(pod1, pod2),
			dynClient: dyn,
			log:       logr.Discard(),
		}

		agent.handlePendingCheckpointFailedFallback(ctx, pod1, "snap-exp-1")
		got1, err := dyn.Resource(hibernautGVR).Namespace("default").Get(ctx, "age-job", metav1.GetOptions{})
		if err != nil {
			t.Fatal(err)
		}
		gotCount1, _, _ := unstructured.NestedInt64(got1.Object, "status", "coldRestartCount")
		gotReason1, _, _ := unstructured.NestedString(got1.Object, "status", "lastColdRestartReason")
		gotPhase1, _, _ := unstructured.NestedString(got1.Object, "status", "phase")
		if gotCount1 != 1 {
			t.Fatalf("expected coldRestartCount=1 (no double-count), got %d", gotCount1)
		}
		if !strings.Contains(gotReason1, "exceeds maxSnapshotAge") || strings.Contains(gotReason1, "did not commit before node termination") {
			t.Fatalf("expected lastColdRestartReason to preserve maxSnapshotAge reason, got %q", gotReason1)
		}
		if gotPhase1 != "Running (ColdRestart)" {
			t.Fatalf("expected phase=Running (ColdRestart), got %q", gotPhase1)
		}

		// Subsequent genuine interruption on a DIFFERENT snapshot (snap-int-2) after Hop 1 is
		// preempted (phase transitions out of Running (ColdRestart) into Migrating) MUST still
		// increment coldRestartCount to 2 and record the real interruption reason even though
		// Hop 1's annExpiredSnapshotID and lastColdRestartReason remain on the CR!
		smHop2, err := dyn.Resource(hibernautGVR).Namespace("default").Get(ctx, "age-job", metav1.GetOptions{})
		if err != nil {
			t.Fatal(err)
		}
		_ = unstructured.SetNestedField(smHop2.Object, "Migrating", "status", "phase")
		_ = unstructured.SetNestedField(smHop2.Object, "", "status", "activePod")
		_ = unstructured.SetNestedField(smHop2.Object, "", "status", "activePodUID")
		if _, err := dyn.Resource(hibernautGVR).Namespace("default").UpdateStatus(ctx, smHop2, metav1.UpdateOptions{}); err != nil {
			t.Fatal(err)
		}
		agent.handlePendingCheckpointFailedFallback(ctx, pod2, "snap-int-2")
		got2, err := dyn.Resource(hibernautGVR).Namespace("default").Get(ctx, "age-job", metav1.GetOptions{})
		if err != nil {
			t.Fatal(err)
		}
		gotCount2, _, _ := unstructured.NestedInt64(got2.Object, "status", "coldRestartCount")
		gotReason2, _, _ := unstructured.NestedString(got2.Object, "status", "lastColdRestartReason")
		if gotCount2 != 2 {
			t.Fatalf("expected genuine interruption on snap-int-2 to increment coldRestartCount to 2, got %d", gotCount2)
		}
		if !strings.Contains(gotReason2, "did not commit before node termination") {
			t.Fatalf("expected genuine interruption reason for snap-int-2, got %q", gotReason2)
		}
	})

	// 2. Under fallback-policy=Fail, expired snapshot preserves expiry reason in status.message and sentinel.
	t.Run("expired_snapshot_fail_policy_preserves_expiry_message", func(t *testing.T) {
		podFail := makeJobPod("uid-pod-fail-1", "fail-age-pod-1", "fail-age-job", workload.FallbackFail, false)
		smFail := &unstructured.Unstructured{
			Object: map[string]interface{}{
				"apiVersion": "hibernaut.gke.io/v1alpha1",
				"kind":       "Hibernaut",
				"metadata":   map[string]interface{}{"name": "fail-age-job", "namespace": "default"},
				"status": map[string]interface{}{
					"phase":   "Failed",
					"message": "Snapshot snap-fail-exp (age 2m0s) exceeds maxSnapshotAge (1m0s); refusing cold restart",
				},
			},
		}
		dyn := dynamicfake.NewSimpleDynamicClientWithCustomListKinds(runtime.NewScheme(), listKinds, smFail)
		agent := &HibernautAgent{
			cfg:       &types.AgentConfig{NodeName: "node-gpu-1"},
			nodeName:  "node-gpu-1",
			rt:        &fakeTestRuntime{pid: 4242},
			clientset: k8sfake.NewSimpleClientset(podFail),
			dynClient: dyn,
			log:       logr.Discard(),
		}
		agent.handlePendingCheckpointFailedFallback(ctx, podFail, "snap-fail-exp")
		got, _ := dyn.Resource(hibernautGVR).Namespace("default").Get(ctx, "fail-age-job", metav1.GetOptions{})
		gotMsg, _, _ := unstructured.NestedString(got.Object, "status", "message")
		if !strings.Contains(gotMsg, "exceeds maxSnapshotAge") {
			t.Fatalf("expected Fail-policy status.message to preserve maxSnapshotAge reason, got %q", gotMsg)
		}
	})

	// 3. restorePodOnce hitting isExpiredRestoreSnapshotError on an ENTRYPOINT-only container
	// disowns and deletes the Pod instead of calling prepareInPlaceColdRestart!
	t.Run("restorePodOnce_expired_snapshot_entrypoint_container_recreates_pod", func(t *testing.T) {
		var disowned atomic.Bool
		srv := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			var req internalauth.AgentActionRequest
			if err := json.NewDecoder(r.Body).Decode(&req); err == nil && req.Action == internalauth.ActionDisownAndDeletePod {
				disowned.Store(true)
			}
			w.Header().Set("Content-Type", "application/json")
			_ = json.NewEncoder(w).Encode(internalauth.AgentActionResponse{OK: true})
		}))
		defer srv.Close()
		tokFile := filepath.Join(t.TempDir(), "sa-token")
		if err := os.WriteFile(tokFile, []byte("test-sa-token"), 0o600); err != nil {
			t.Fatal(err)
		}

		epPod := makeJobPod("uid-ep-1", "ep-job-pod-1", "ep-job", workload.FallbackColdRestart, true)
		epPod.Annotations[annRestoreFrom] = "1234-snap-ep-expired"
		epJob := &batchv1.Job{
			ObjectMeta: metav1.ObjectMeta{
				Name:      "ep-job",
				Namespace: "default",
				UID:       k8stypes.UID("uid-ep-job"),
			},
		}
		smEP := &unstructured.Unstructured{
			Object: map[string]interface{}{
				"apiVersion": "hibernaut.gke.io/v1alpha1",
				"kind":       "Hibernaut",
				"metadata": map[string]interface{}{
					"name":        "ep-job",
					"namespace":   "default",
					"annotations": map[string]interface{}{annExpiredSnapshotID: "1234-snap-ep-expired"},
				},
				"spec": map[string]interface{}{
					"workloadKind": workload.KindJob,
					"workloadName": "ep-job",
					"logicalKey":   "default/ep-job",
				},
				"status": map[string]interface{}{
					"phase":            "Pending",
					"coldRestartCount": int64(1),
				},
			},
		}
		dyn := dynamicfake.NewSimpleDynamicClientWithCustomListKinds(runtime.NewScheme(), listKinds, smEP)
		mounter := &fakeTestRestoreMounter{}
		agent := &HibernautAgent{
			cfg:                        &types.AgentConfig{NodeName: "node-gpu-1"},
			nodeName:                   "node-gpu-1",
			rt:                         &fakeTestRuntime{pid: 4242},
			mounter:                    mounter,
			clientset:                  k8sfake.NewSimpleClientset(epJob, epPod),
			dynClient:                  dyn,
			controllerServiceURL:       srv.URL,
			saTokenPath:                tokFile,
			customControllerHTTPClient: srv.Client(),
			log:                        logr.Discard(),
		}

		agent.restorePodOnce(ctx, epPod, "1234-snap-ep-expired")
		if !disowned.Load() {
			t.Fatal("expected ENTRYPOINT-only Pod with expired restore-from snapshot to call ActionDisownAndDeletePod")
		}
		if mounter.cuInterposePIDCalled {
			t.Fatal("expected prepareInPlaceColdRestart NOT to be invoked on ENTRYPOINT-only Pod")
		}
		got, _ := dyn.Resource(hibernautGVR).Namespace("default").Get(ctx, "ep-job", metav1.GetOptions{})
		gotPhase, _, _ := unstructured.NestedString(got.Object, "status", "phase")
		gotReason, _, _ := unstructured.NestedString(got.Object, "status", "lastColdRestartReason")
		if gotPhase != "Migrating (ColdRestart)" || !strings.Contains(gotReason, "expired") {
			t.Fatalf("expected Migrating (ColdRestart) with expiry reason, got phase=%q reason=%q", gotPhase, gotReason)
		}
	})

	// 4. Direct restore-from Pod hitting expired snapshot preserves controller's exact lastColdRestartReason
	// (including snapshot age and "exceeds maxSnapshotAge"), and Fail-policy Failed phase returns
	// the true expiry reason instead of a misleading "unauthorized restore-from" message.
	t.Run("verifyAuthorizedRestoreSnapshot_preserves_rich_maxSnapshotAge_reasons", func(t *testing.T) {
		richReason := "Snapshot 1234-snap-direct-exp expired (age 1m15s exceeds maxSnapshotAge 1m0s)"
		directPod := makeJobPod("uid-dir-1", "dir-job-pod-1", "dir-job", workload.FallbackColdRestart, false)
		directPod.Annotations[annRestoreFrom] = "1234-snap-direct-exp"
		dirJob := &batchv1.Job{
			ObjectMeta: metav1.ObjectMeta{
				Name:      "dir-job",
				Namespace: "default",
				UID:       k8stypes.UID("uid-dir-job"),
			},
		}
		smDir := &unstructured.Unstructured{
			Object: map[string]interface{}{
				"apiVersion": "hibernaut.gke.io/v1alpha1",
				"kind":       "Hibernaut",
				"metadata": map[string]interface{}{
					"name":        "dir-job",
					"namespace":   "default",
					"annotations": map[string]interface{}{annExpiredSnapshotID: "1234-snap-direct-exp"},
				},
				"spec": map[string]interface{}{
					"workloadKind": workload.KindJob,
					"workloadName": "dir-job",
					"logicalKey":   "default/dir-job",
				},
				"status": map[string]interface{}{
					"phase":                 "Pending",
					"coldRestartCount":      int64(1),
					"lastColdRestartReason": richReason,
				},
			},
		}

		failMsg := "hibernaut default/fail-dir-job: Snapshot 5678-snap-fail-exp expired (age 2m0s exceeds maxSnapshotAge 1m0s) under fallback-policy=Fail; refusing step-0 cold restart"
		failPod := makeJobPod("uid-fdir-1", "fail-dir-job-pod-1", "fail-dir-job", workload.FallbackFail, false)
		failPod.Annotations[annRestoreFrom] = "5678-snap-fail-exp"
		failJob := &batchv1.Job{
			ObjectMeta: metav1.ObjectMeta{
				Name:      "fail-dir-job",
				Namespace: "default",
				UID:       k8stypes.UID("uid-fail-dir-job"),
			},
		}
		smFailDir := &unstructured.Unstructured{
			Object: map[string]interface{}{
				"apiVersion": "hibernaut.gke.io/v1alpha1",
				"kind":       "Hibernaut",
				"metadata":   map[string]interface{}{"name": "fail-dir-job", "namespace": "default"},
				"spec": map[string]interface{}{
					"workloadKind": workload.KindJob,
					"workloadName": "fail-dir-job",
					"logicalKey":   "default/fail-dir-job",
				},
				"status": map[string]interface{}{
					"phase":   "Failed",
					"message": failMsg,
				},
			},
		}

		dyn := dynamicfake.NewSimpleDynamicClientWithCustomListKinds(runtime.NewScheme(), listKinds, smDir, smFailDir)
		agent := &HibernautAgent{
			cfg:       &types.AgentConfig{NodeName: "node-gpu-1"},
			nodeName:  "node-gpu-1",
			clientset: k8sfake.NewSimpleClientset(dirJob, directPod, failJob, failPod),
			dynClient: dyn,
			log:       logr.Discard(),
		}

		errDir := agent.verifyAuthorizedRestoreSnapshot(ctx, directPod, "1234-snap-direct-exp")
		if !isExpiredRestoreSnapshotError(errDir) {
			t.Fatalf("expected expiredRestoreSnapshotError, got %v", errDir)
		}
		if errDir.Error() != richReason {
			t.Fatalf("expected rich lastColdRestartReason %q preserved, got %q", richReason, errDir.Error())
		}

		errFail := agent.verifyAuthorizedRestoreSnapshot(ctx, failPod, "5678-snap-fail-exp")
		if !isUnauthorizedRestoreSnapshotError(errFail) {
			t.Fatalf("expected fail-closed unauthorizedRestoreSnapshotError, got %v", errFail)
		}
		if !strings.Contains(errFail.Error(), "exceeds maxSnapshotAge") || strings.Contains(errFail.Error(), "with no recorded checkpoints") {
			t.Fatalf("expected fail-closed maxSnapshotAge reason, got %q", errFail.Error())
		}
	})

	// 5. persistWorkloadState propagates annOwnerUID for custom-CRD KindPod Hibernaut CRs.
	t.Run("persistWorkloadState_propagates_annOwnerUID_for_custom_CRD_KindPod", func(t *testing.T) {
		var savedWS gcsstore.WorkloadState
		var sawSave atomic.Bool
		srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			switch r.Method {
			case http.MethodHead:
				w.WriteHeader(http.StatusNotFound)
			case http.MethodPut:
				body, _ := io.ReadAll(r.Body)
				if err := json.Unmarshal(body, &savedWS); err == nil {
					sawSave.Store(true)
				}
				w.Header().Set("ETag", `"etag-1"`)
				w.WriteHeader(http.StatusOK)
			default:
				w.WriteHeader(http.StatusNotFound)
			}
		}))
		defer srv.Close()

		s3Cli := &gcsstore.Client{
			Provider:                     gcsstore.StorageProviderS3,
			Bucket:                       "s3-bkt",
			Prefix:                       "hibernaut",
			AllowLoopbackEndpointForTest: true,
			S3: gcsstore.S3Config{
				Region:            "us-east-1",
				Endpoint:          srv.URL,
				ForcePathStyle:    true,
				AllowInsecureHTTP: true,
				AccessKeyID:       "ak",
				SecretAccessKey:   "sk",
			},
		}
		ctrlTrue := true
		customPod := &corev1.Pod{
			ObjectMeta: metav1.ObjectMeta{
				Name:      "custom-worker-0",
				Namespace: "default",
				UID:       k8stypes.UID("pod-uid-1"),
				Labels: map[string]string{
					"hibernaut.gke.io/enabled": "true",
					workload.LabelReplicaIndex: "0",
				},
				Annotations: map[string]string{
					workload.AnnotationWorkloadKey: "custom-job",
				},
				OwnerReferences: []metav1.OwnerReference{
					{
						APIVersion: "example.ai/v1",
						Kind:       "CustomTrainingJob",
						Name:       "custom-job",
						UID:        k8stypes.UID("crd-uid-999"),
						Controller: &ctrlTrue,
					},
				},
			},
			Spec: corev1.PodSpec{
				Containers: []corev1.Container{{Name: "trainer", Image: "pytorch:latest"}},
			},
		}
		smCustom := &unstructured.Unstructured{
			Object: map[string]interface{}{
				"apiVersion": "hibernaut.gke.io/v1alpha1",
				"kind":       "Hibernaut",
				"metadata": map[string]interface{}{
					"name":        "custom-job-0",
					"namespace":   "default",
					"uid":         "hib-uid-custom",
					"annotations": map[string]interface{}{annOwnerUID: "crd-uid-999"},
				},
				"status": map[string]interface{}{
					"preemptionCount": int64(1),
				},
			},
		}
		agent := &HibernautAgent{
			cfg:       &types.AgentConfig{NodeName: "node-gpu-1"},
			nodeName:  "node-gpu-1",
			gcsClient: s3Cli,
			log:       logr.Discard(),
		}
		agent.persistWorkloadState(ctx, customPod, smCustom, "trainer", "snap-crd-1", "s3-bkt", "", "", "Suspended")
		if !sawSave.Load() {
			t.Fatal("expected persistWorkloadState to write WorkloadState to S3")
		}
		if savedWS.OwnerUID != "crd-uid-999" {
			t.Fatalf("expected WorkloadState.OwnerUID=crd-uid-999 from annOwnerUID, got %q", savedWS.OwnerUID)
		}
	})

	// 6. restorePodOnce MUST persist Resumed WorkloadState BEFORE updating Hibernaut.status.phase="Resumed",
	// preventing maxFallbackSnapshots=0 controller pruning from racing ahead and having its cleared state.json clobbered.
	t.Run("restorePodOnce_persists_Resumed_WorkloadState_before_publishing_Resumed_status", func(t *testing.T) {
		origExec := restoreExecutorFn
		origSentinel := writeControlSentinelFn
		defer func() {
			restoreExecutorFn = origExec
			writeControlSentinelFn = origSentinel
		}()
		restoreExecutorFn = func(context.Context, snapshotruntime.Runtime, logr.Logger, executor.RestoreRequest, executor.RestoreMounter) (executor.RestoreResult, error) {
			return executor.RestoreResult{RestoredPID: 42, PlaceholderHostPID: 4242}, nil
		}
		writeControlSentinelFn = func(int, string, []byte) error { return nil }

		gcsClient, gcsSrv := newFakeAgentGCS(t, "order-bkt", "hibernaut")
		snapN := workload.FormatShardedSnapshotID("order-pod", time.Unix(1790100500, 0))
		seedAgentCommittedSnapshot(t, gcsClient, "default", snapN, "trainer", 1024)

		var orderMu sync.Mutex
		var order []string
		recordStep := func(s string) {
			orderMu.Lock()
			order = append(order, s)
			orderMu.Unlock()
		}

		// Observe WorkloadState Resumed writes in sequence against Hibernaut status updates.
		gcsSrv.mu.Lock()
		gcsSrv.onUpload = func(_, name string, body []byte) {
			if strings.HasSuffix(name, "/state.json") || strings.Contains(name, "state.json") {
				var ws gcsstore.WorkloadState
				if json.Unmarshal(body, &ws) == nil && ws.Phase == "Resumed" {
					recordStep("workloadState:Resumed")
				}
			}
		}
		gcsSrv.mu.Unlock()

		ctrlSrv := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			w.Header().Set("Content-Type", "application/json")
			_ = json.NewEncoder(w).Encode(workload.RestoreSlotResponse{
				AgentActionResponse: internalauth.AgentActionResponse{OK: true},
				Granted:             true,
			})
		}))
		defer ctrlSrv.Close()
		tokFile := filepath.Join(t.TempDir(), "sa-token")
		if err := os.WriteFile(tokFile, []byte("test-sa-token"), 0o600); err != nil {
			t.Fatal(err)
		}

		orderJob := &batchv1.Job{
			ObjectMeta: metav1.ObjectMeta{Name: "order-job", Namespace: "default", UID: "uid-order-job"},
		}
		orderPod := makeJobPod("uid-order-pod", "order-job-pod-2", "order-job", workload.FallbackColdRestart, false)
		orderPod.Annotations[annRestoreFrom] = snapN
		smOrder := &unstructured.Unstructured{
			Object: map[string]interface{}{
				"apiVersion": "hibernaut.gke.io/v1alpha1",
				"kind":       "Hibernaut",
				"metadata": map[string]interface{}{
					"name":      "order-job",
					"namespace": "default",
					"uid":       "uid-sm-order",
					"ownerReferences": []interface{}{
						map[string]interface{}{
							"apiVersion": "batch/v1",
							"kind":       "Job",
							"name":       "order-job",
							"uid":        "uid-order-job",
							"controller": true,
						},
					},
				},
				"spec": map[string]interface{}{
					"workloadKind":   workload.KindJob,
					"workloadName":   "order-job",
					"logicalKey":     "default/order-job",
					"fallbackPolicy": workload.FallbackColdRestart,
				},
				"status": map[string]interface{}{
					"phase":           "Migrating",
					"lastSnapshotID":  snapN,
					"snapshotBucket":  "order-bkt",
					"containerName":   "trainer",
					"preemptionCount": int64(1),
				},
			},
		}
		dyn := dynamicfake.NewSimpleDynamicClientWithCustomListKinds(runtime.NewScheme(), listKinds, smOrder)
		dyn.PrependReactor("update", "hibernauts", func(action k8stesting.Action) (bool, runtime.Object, error) {
			if ua, ok := action.(k8stesting.UpdateAction); ok && ua.GetSubresource() == "status" {
				if obj, ok := ua.GetObject().(*unstructured.Unstructured); ok {
					if ph, _, _ := unstructured.NestedString(obj.Object, "status", "phase"); ph == "Resumed" {
						recordStep("status:Resumed")
					}
				}
			}
			return false, nil, nil
		})
		agent := &HibernautAgent{
			cfg: &types.AgentConfig{
				NodeName: "node-gpu-1",
				Storage:  types.StorageSpec{BasePath: t.TempDir()},
				Restore:  types.RestoreSpec{RestoreTimeoutSeconds: 30, SkipCompatCheck: true},
			},
			nodeName:                   "node-gpu-1",
			rt:                         &fakeTestRuntime{pid: 4242},
			mounter:                    &fakeTestRestoreMounter{},
			clientset:                  k8sfake.NewSimpleClientset(orderJob, orderPod),
			dynClient:                  dyn,
			gcsClient:                  gcsClient,
			localBucket:                "order-bkt",
			controllerServiceURL:       ctrlSrv.URL,
			saTokenPath:                tokFile,
			customControllerHTTPClient: ctrlSrv.Client(),
			log:                        logr.Discard(),
		}

		agent.restorePodOnce(ctx, orderPod, snapN)

		afterSM, _ := dyn.Resource(hibernautGVR).Namespace("default").Get(ctx, "order-job", metav1.GetOptions{})
		gotPhase, _, _ := unstructured.NestedString(afterSM.Object, "status", "phase")
		orderMu.Lock()
		seq := strings.Join(order, " -> ")
		orderMu.Unlock()
		wsIdx := strings.Index(seq, "workloadState:Resumed")
		stIdx := strings.Index(seq, "status:Resumed")
		if gotPhase != "Resumed" || wsIdx < 0 || stIdx < 0 || wsIdx > stIdx {
			t.Fatalf("expected phase=Resumed and workloadState:Resumed strictly before status:Resumed, got phase=%q sequence=%q status=%v", gotPhase, seq, afterSM.Object["status"])
		}
	})
}

func TestAgentKindPodLogicalKeyExplicitKeyAndRestoreFailedRetry(t *testing.T) {
	ctx := context.Background()
	ctrlTrue := true

	// 1. resolvePodMigrationTarget MUST match workload.ResolvePodTarget.LogicalKey for KindPod with replica-index
	// (no spurious "/0" appended onto already-indexed or mixed-case workload keys).
	t.Run("resolvePodMigrationTarget_KindPod_LogicalKey_matches_controller", func(t *testing.T) {
		unmutatedCustom := &corev1.Pod{
			ObjectMeta: metav1.ObjectMeta{
				Name:      "custom-worker-0",
				Namespace: "default",
				Labels: map[string]string{
					"hibernaut.gke.io/enabled": "true",
					workload.LabelReplicaIndex: "0",
				},
				Annotations: map[string]string{
					workload.AnnotationWorkloadKey: "custom-job",
				},
				OwnerReferences: []metav1.OwnerReference{{
					APIVersion: "example.ai/v1",
					Kind:       "CustomTrainingJob",
					Name:       "custom-job",
					UID:        k8stypes.UID("crd-uid-1"),
					Controller: &ctrlTrue,
				}},
			},
		}
		ctrlTarget, ok := workload.ResolvePodTarget(unmutatedCustom)
		if !ok {
			t.Fatal("expected controller ResolvePodTarget to succeed")
		}
		agentTarget, okA := resolvePodMigrationTarget(unmutatedCustom)
		if !okA {
			t.Fatal("expected agent resolvePodMigrationTarget to succeed")
		}
		if agentTarget.LogicalKey != ctrlTarget.LogicalKey {
			t.Fatalf("agent/controller LogicalKey mismatch on unmutated KindPod: agent=%q controller=%q", agentTarget.LogicalKey, ctrlTarget.LogicalKey)
		}

		mixedCaseCustom := unmutatedCustom.DeepCopy()
		mixedCaseCustom.Annotations[workload.AnnotationWorkloadKey] = "default/My_Train_Run-0"
		ctrlMixed, ok := workload.ResolvePodTarget(mixedCaseCustom)
		if !ok {
			t.Fatal("expected controller ResolvePodTarget to succeed on mixed-case key")
		}
		agentMixed, okA := resolvePodMigrationTarget(mixedCaseCustom)
		if !okA {
			t.Fatal("expected agent resolvePodMigrationTarget to succeed on mixed-case key")
		}
		if agentMixed.LogicalKey != ctrlMixed.LogicalKey {
			t.Fatalf("agent/controller LogicalKey mismatch on mixed-case KindPod: agent=%q controller=%q", agentMixed.LogicalKey, ctrlMixed.LogicalKey)
		}
	})

	// 2. persistWorkloadState MUST keep ExplicitWorkloadKey=true on webhook-injected standalone/custom-CRD KindPod.
	t.Run("persistWorkloadState_preserves_ExplicitWorkloadKey_on_injected_custom_CRD_Pod", func(t *testing.T) {
		var savedWS gcsstore.WorkloadState
		var sawSave atomic.Bool
		srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			switch r.Method {
			case http.MethodHead:
				w.WriteHeader(http.StatusNotFound)
			case http.MethodPut:
				body, _ := io.ReadAll(r.Body)
				if err := json.Unmarshal(body, &savedWS); err == nil {
					sawSave.Store(true)
				}
				w.Header().Set("ETag", `"etag-1"`)
				w.WriteHeader(http.StatusOK)
			default:
				w.WriteHeader(http.StatusNotFound)
			}
		}))
		defer srv.Close()

		s3Cli := &gcsstore.Client{
			Provider:                     gcsstore.StorageProviderS3,
			Bucket:                       "s3-bkt",
			Prefix:                       "hibernaut",
			AllowLoopbackEndpointForTest: true,
			S3: gcsstore.S3Config{
				Region:            "us-east-1",
				Endpoint:          srv.URL,
				ForcePathStyle:    true,
				AllowInsecureHTTP: true,
				AccessKeyID:       "ak",
				SecretAccessKey:   "sk",
			},
		}
		injectedCustom := &corev1.Pod{
			ObjectMeta: metav1.ObjectMeta{
				Name:      "custom-worker-0",
				Namespace: "default",
				UID:       k8stypes.UID("pod-uid-injected"),
				Labels: map[string]string{
					"hibernaut.gke.io/enabled": "true",
					workload.LabelReplicaIndex: "0",
				},
				Annotations: map[string]string{
					"hibernaut.gke.io/injected":      "true",
					workload.AnnotationMigrationName: "custom-job-0",
					workload.AnnotationWorkloadKey:   "default/custom-job-0",
				},
				OwnerReferences: []metav1.OwnerReference{{
					APIVersion: "example.ai/v1",
					Kind:       "CustomTrainingJob",
					Name:       "custom-job",
					UID:        k8stypes.UID("crd-uid-injected"),
					Controller: &ctrlTrue,
				}},
			},
			Spec: corev1.PodSpec{
				Containers: []corev1.Container{{Name: "trainer", Image: "pytorch:latest"}},
			},
		}
		smCustom := &unstructured.Unstructured{
			Object: map[string]interface{}{
				"apiVersion": "hibernaut.gke.io/v1alpha1",
				"kind":       "Hibernaut",
				"metadata": map[string]interface{}{
					"name":        "custom-job-0",
					"namespace":   "default",
					"uid":         "hib-uid-custom-injected",
					"annotations": map[string]interface{}{annOwnerUID: "crd-uid-injected"},
				},
				"status": map[string]interface{}{"preemptionCount": int64(1)},
			},
		}
		agent := &HibernautAgent{
			cfg:       &types.AgentConfig{NodeName: "node-gpu-1"},
			nodeName:  "node-gpu-1",
			gcsClient: s3Cli,
			log:       logr.Discard(),
		}
		agent.persistWorkloadState(ctx, injectedCustom, smCustom, "trainer", "snap-crd-2", "s3-bkt", "", "", "Suspended")
		if !sawSave.Load() {
			t.Fatal("expected persistWorkloadState to write WorkloadState")
		}
		if !savedWS.ExplicitWorkloadKey {
			t.Fatalf("expected ExplicitWorkloadKey=true for webhook-injected custom-CRD KindPod, got false (logicalKey=%q)", savedWS.LogicalKey)
		}
		if savedWS.LogicalKey != "default/custom-job-0" {
			t.Fatalf("expected LogicalKey=default/custom-job-0, got %q", savedWS.LogicalKey)
		}
	})

	// 3. restorePodOnce MUST NOT prematurely latch unauthorized/expired-Fail rejections before the container starts.
	t.Run("restorePodOnce_retries_RestoreFailed_sentinel_until_container_starts", func(t *testing.T) {
		origSentinel := writeControlSentinelFn
		defer func() { writeControlSentinelFn = origSentinel }()
		var wroteFile, wroteData string
		writeControlSentinelFn = func(_ int, filename string, data []byte) error {
			wroteFile = filename
			wroteData = string(data)
			return nil
		}

		listKinds := map[schema.GroupVersionResource]string{hibernautGVR: "HibernautList"}
		failJob := &batchv1.Job{
			ObjectMeta: metav1.ObjectMeta{
				Name:      "fail-late-job",
				Namespace: "default",
				UID:       k8stypes.UID("job-uid-fail-late"),
			},
		}
		failMsg := "hibernaut default/fail-late-job: Snapshot 5678-snap-fail-late expired (age 2m0s exceeds maxSnapshotAge 1m0s) under fallback-policy=Fail; refusing step-0 cold restart"
		smFail := &unstructured.Unstructured{
			Object: map[string]interface{}{
				"apiVersion": "hibernaut.gke.io/v1alpha1",
				"kind":       "Hibernaut",
				"metadata":   map[string]interface{}{"name": "fail-late-job", "namespace": "default"},
				"spec": map[string]interface{}{
					"workloadKind": workload.KindJob,
					"workloadName": "fail-late-job",
					"logicalKey":   "default/fail-late-job",
				},
				"status": map[string]interface{}{
					"phase":   "Failed",
					"message": failMsg,
				},
			},
		}
		creatingPod := &corev1.Pod{
			ObjectMeta: metav1.ObjectMeta{
				Name:      "fail-late-job-pod2",
				Namespace: "default",
				UID:       k8stypes.UID("pod-uid-fail-late"),
				Labels: map[string]string{
					"hibernaut.gke.io/enabled":     "true",
					"batch.kubernetes.io/job-name": "fail-late-job",
				},
				Annotations: map[string]string{
					annRestoreFrom:                    "5678-snap-fail-late",
					workload.AnnotationFallbackPolicy: workload.FallbackFail,
				},
				OwnerReferences: []metav1.OwnerReference{{
					APIVersion:         "batch/v1",
					Kind:               "Job",
					Name:               "fail-late-job",
					UID:                failJob.UID,
					Controller:         &ctrlTrue,
					BlockOwnerDeletion: &ctrlTrue,
				}},
			},
			Spec: corev1.PodSpec{
				NodeName:   "node-gpu-1",
				Containers: []corev1.Container{{Name: "trainer", Image: "pytorch:latest"}},
			},
			// ContainerStatuses intentionally empty on Call #1 (simulating ContainerCreating / image pull).
		}
		dyn := dynamicfake.NewSimpleDynamicClientWithCustomListKinds(runtime.NewScheme(), listKinds, smFail)
		fakeRT := &fakeTestRuntime{pid: 7777, err: errors.New("container not started yet")}
		agent := &HibernautAgent{
			cfg:       &types.AgentConfig{NodeName: "node-gpu-1"},
			nodeName:  "node-gpu-1",
			rt:        fakeRT,
			clientset: k8sfake.NewSimpleClientset(failJob, creatingPod),
			dynClient: dyn,
			log:       logr.Discard(),
		}

		// Call #1: container not running yet -> must NOT latch, so Call #2 can write RestoreFailedFile.
		agent.restorePodOnce(ctx, creatingPod, "5678-snap-fail-late")
		if wroteFile != "" {
			t.Fatalf("did not expect sentinel write while container not started, got %q", wroteFile)
		}

		// Call #2: container is now Running -> must write RestoreFailedFile and then latch.
		fakeRT.err = nil
		runningPod := creatingPod.DeepCopy()
		runningPod.Status.Phase = corev1.PodRunning
		runningPod.Status.ContainerStatuses = []corev1.ContainerStatus{{
			Name:        "trainer",
			ContainerID: "containerd://cid-fail-late",
			State:       corev1.ContainerState{Running: &corev1.ContainerStateRunning{}},
		}}
		agent.restorePodOnce(ctx, runningPod, "5678-snap-fail-late")
		if wroteFile != podcontract.RestoreFailedFile || !strings.Contains(wroteData, "exceeds maxSnapshotAge") {
			t.Fatalf("expected RestoreFailedFile with maxSnapshotAge message once container started, got file=%q data=%q", wroteFile, wroteData)
		}
	})
}

func TestKindPodInPlaceRestartSkipsCapture(t *testing.T) {
	origMeta := gceMetadataBaseURL
	gceMetadataBaseURL = ""
	origRepoll := prestopShutdownRepollDelay
	prestopShutdownRepollDelay = 0
	t.Cleanup(func() {
		gceMetadataBaseURL = origMeta
		prestopShutdownRepollDelay = origRepoll
	})

	isCtrl := true
	// 1. Custom CRD OwnerReference Pod with DeletionTimestamp == nil (e.g. liveness probe
	// failure / in-place container restart) must NOT trigger a bogus preemption capture.
	crdInPlaceRestart := &corev1.Pod{
		ObjectMeta: metav1.ObjectMeta{
			Name:      "custom-worker-0",
			Namespace: "ml",
			Labels: map[string]string{
				workload.LabelEnabled: "true",
			},
			Annotations: map[string]string{
				workload.AnnotationWorkloadKey:  "custom-run",
				workload.AnnotationReplicaIndex: "0",
			},
			OwnerReferences: []metav1.OwnerReference{{
				APIVersion: "example.com/v1alpha1",
				Kind:       "CustomTrainingJob",
				Name:       "run-1",
				UID:        "uid-custom-1",
				Controller: &isCtrl,
			}},
		},
		Status: corev1.PodStatus{Phase: corev1.PodRunning},
	}

	// 2. Cross-cluster standalone KindPod with DeletionTimestamp == nil must NOT trigger a
	// bogus preemption capture on an in-place container restart either.
	crossClusterInPlaceRestart := &corev1.Pod{
		ObjectMeta: metav1.ObjectMeta{
			Name:      "standalone-cc-0",
			Namespace: "ml",
			Labels: map[string]string{
				workload.LabelEnabled: "true",
			},
			Annotations: map[string]string{
				workload.AnnotationWorkloadKey:  "cc-run",
				workload.AnnotationCrossCluster: "true",
			},
		},
		Status: corev1.PodStatus{Phase: corev1.PodRunning},
	}

	// 3. Same custom CRD Pod WITH DeletionTimestamp set must still capture as Suspended.
	now := metav1.Now()
	crdDeleted := crdInPlaceRestart.DeepCopy()
	crdDeleted.Name = "custom-worker-deleted"
	crdDeleted.DeletionTimestamp = &now

	agent := &HibernautAgent{
		cfg:       &types.AgentConfig{NodeName: "node-1"},
		nodeName:  "node-1",
		clientset: k8sfake.NewSimpleClientset(crdInPlaceRestart, crossClusterInPlaceRestart, crdDeleted),
		log:       logr.Discard(),
	}

	ctx := context.Background()
	if intent := agent.classifyCaptureIntent(ctx, crdInPlaceRestart, "KubeletPreStopHook"); intent.shouldCapture {
		t.Fatalf("expected custom-CRD KindPod in-place restart (DeletionTimestamp==nil) to skip capture, got %+v", intent)
	}
	if intent := agent.classifyCaptureIntent(ctx, crossClusterInPlaceRestart, "KubeletPreStopHook"); intent.shouldCapture {
		t.Fatalf("expected cross-cluster KindPod in-place restart (DeletionTimestamp==nil) to skip capture, got %+v", intent)
	}
	if intent := agent.classifyCaptureIntent(ctx, crdDeleted, "KubeletPreStopHook"); !intent.shouldCapture || intent.postPhase != "Suspended" {
		t.Fatalf("expected deleted custom-CRD KindPod to capture as Suspended, got %+v", intent)
	}
}

// TestWorkloadStateSnapshotCreatedAtMatchesSnapshotIDs verifies that the
// agent-written WorkloadState never stamps a snapshot with a timestamp recorded for a different
// snapshot (a stale CR after promoteNotFound) or with an invented "now" (pre-v0.1.2 status or
// a nil CR), so maxSnapshotAge hydration on another cluster measures the real snapshot age.
func TestWorkloadStateSnapshotCreatedAtMatchesSnapshotIDs(t *testing.T) {
	ctx := context.Background()
	t0 := time.Date(2026, 11, 20, 8, 0, 0, 0, time.UTC).Format(time.RFC3339)
	t1 := time.Date(2026, 11, 21, 8, 0, 0, 0, time.UTC).Format(time.RFC3339)
	t2 := time.Date(2026, 11, 22, 8, 0, 0, 0, time.UTC).Format(time.RFC3339)
	newSM := func(status map[string]interface{}) *unstructured.Unstructured {
		return &unstructured.Unstructured{Object: map[string]interface{}{
			"apiVersion": "hibernaut.gke.io/v1alpha1",
			"kind":       "Hibernaut",
			"metadata":   map[string]interface{}{"name": "ws-created-job", "namespace": "default", "uid": "uid-hib-created"},
			"status":     status,
		}}
	}

	for _, tc := range []struct {
		name               string
		sm                 *unstructured.Unstructured
		lastID, prevID     string
		wantLast, wantPrev string
	}{
		{
			name:     "promoted_cr_records_both_timestamps",
			sm:       newSM(map[string]interface{}{"lastSnapshotID": "snap-x", "lastSnapshotCreatedAt": t2, "previousSnapshotID": "snap-w", "previousSnapshotCreatedAt": t1}),
			lastID:   "snap-x",
			prevID:   "snap-w",
			wantLast: t2,
			wantPrev: t1,
		},
		{
			// promoteNotFound returns the last CR seen before the commit (lastSnapshotID still
			// N), so the new snapshot N+1 must not inherit N's timestamp, while N (now the
			// previous snapshot) keeps its own.
			name:     "stale_cr_after_promote_not_found",
			sm:       newSM(map[string]interface{}{"lastSnapshotID": "snap-n", "lastSnapshotCreatedAt": t1, "previousSnapshotID": "snap-n-1", "previousSnapshotCreatedAt": t0}),
			lastID:   "snap-n-plus-1",
			prevID:   "snap-n",
			wantLast: "",
			wantPrev: t1,
		},
		{
			name:     "pre_v012_status_without_timestamps",
			sm:       newSM(map[string]interface{}{"lastSnapshotID": "snap-old"}),
			lastID:   "snap-old",
			wantLast: "",
		},
		{
			name:   "nil_cr",
			lastID: "snap-orphan",
		},
		{
			// Resumed from the N-1 fallback: the agent mirrors the promoted status onto the CR
			// copy it persists, so the restored snapshot keeps its own timestamp.
			name:     "resumed_from_previous_mirrored_status",
			sm:       newSM(map[string]interface{}{"lastSnapshotID": "snap-prev", "lastSnapshotCreatedAt": t0, "previousSnapshotID": "", "previousSnapshotCreatedAt": ""}),
			lastID:   "snap-prev",
			wantLast: t0,
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			gotLast, gotPrev := snapshotCreatedAtsForState(tc.sm, tc.lastID, tc.prevID)
			if gotLast != tc.wantLast || gotPrev != tc.wantPrev {
				t.Fatalf("snapshotCreatedAtsForState(%q, %q) = (%q, %q), want (%q, %q)", tc.lastID, tc.prevID, gotLast, gotPrev, tc.wantLast, tc.wantPrev)
			}

			gcsClient, _ := newFakeAgentGCS(t, "state-bkt", "hibernaut")
			pod := &corev1.Pod{
				ObjectMeta: metav1.ObjectMeta{
					Name:      "ws-created-pod",
					Namespace: "default",
					UID:       "uid-ws-created-pod",
					Labels:    map[string]string{workload.LabelEnabled: "true", "batch.kubernetes.io/job-name": "ws-created-job"},
					OwnerReferences: []metav1.OwnerReference{{
						APIVersion: "batch/v1", Kind: "Job", Name: "ws-created-job", UID: "uid-ws-created-job", Controller: ptr.To(true), BlockOwnerDeletion: ptr.To(true),
					}},
				},
			}
			agent := &HibernautAgent{
				nodeName:              "node-ws",
				clientset:             k8sfake.NewSimpleClientset(pod),
				dynClient:             dynamicfake.NewSimpleDynamicClientWithCustomListKinds(runtime.NewScheme(), map[schema.GroupVersionResource]string{hibernautGVR: "HibernautList"}),
				gcsClient:             gcsClient,
				metrics:               metrics.NewRegistry(false),
				lastWorkloadStateEvAt: make(map[string]time.Time),
				log:                   logr.Discard(),
			}
			agent.persistWorkloadState(ctx, pod, tc.sm, "trainer", tc.lastID, "state-bkt", tc.prevID, "", "Suspended")
			ws, err := gcsClient.WithNamespace("").LoadWorkloadState(ctx, "default/ws-created-job")
			if err != nil || ws == nil || ws.LastSnapshotID != tc.lastID {
				t.Fatalf("expected persisted WorkloadState for %q, got ws=%+v err=%v", tc.lastID, ws, err)
			}
			if ws.LastSnapshotCreatedAt != tc.wantLast || ws.PreviousSnapshotCreatedAt != tc.wantPrev {
				t.Fatalf("WorkloadState createdAt = (last %q, previous %q), want (last %q, previous %q)",
					ws.LastSnapshotCreatedAt, ws.PreviousSnapshotCreatedAt, tc.wantLast, tc.wantPrev)
			}
		})
	}
}

// TestAgentStatusMessagesNameS3Backend verifies that agent failure status messages
// and Events name the configured object store instead of always saying GCS.
func TestAgentStatusMessagesNameS3Backend(t *testing.T) {
	gcsClient := gcsstore.NewClient("label-bkt", "hibernaut")
	s3Client := gcsstore.NewClient("label-bkt", "hibernaut")
	s3Client.Provider = gcsstore.StorageProviderS3
	for _, tc := range []struct {
		name   string
		client *gcsstore.Client
		want   string
	}{
		{name: "nil", client: nil, want: "GCS"},
		{name: "gcs", client: gcsClient, want: "GCS"},
		{name: "s3", client: s3Client, want: "S3"},
	} {
		if got := storageLabelForClient(tc.client); got != tc.want {
			t.Errorf("storageLabelForClient(%s) = %q, want %q", tc.name, got, tc.want)
		}
	}

	ctx := context.Background()
	pod := &corev1.Pod{ObjectMeta: metav1.ObjectMeta{Name: "s3-label-pod", Namespace: "default", UID: "uid-s3-label-pod"}}
	k8sClient := k8sfake.NewSimpleClientset(pod)
	agent := &HibernautAgent{
		nodeName:              "node-s3",
		clientset:             k8sClient,
		gcsClient:             s3Client,
		metrics:               metrics.NewRegistry(false),
		lastWorkloadStateEvAt: make(map[string]time.Time),
		log:                   logr.Discard(),
	}
	agent.recordWorkloadStateSyncFailure(ctx, pod, nil, "default/s3-label-job", "snap-s3-label", errors.New("S3 upload hibernaut/workloads status 403"), false)
	evList, err := k8sClient.CoreV1().Events("default").List(ctx, metav1.ListOptions{})
	if err != nil {
		t.Fatalf("list events: %v", err)
	}
	found := false
	for _, ev := range evList.Items {
		if ev.Reason != events.ReasonWorkloadStateSyncFailed {
			continue
		}
		found = true
		if !strings.Contains(ev.Message, "to S3 bucket label-bkt") || strings.Contains(ev.Message, "GCS bucket") {
			t.Errorf("%s Event message = %q, want it to name the S3 bucket", events.ReasonWorkloadStateSyncFailed, ev.Message)
		}
	}
	if !found {
		t.Fatalf("expected a %s Event, got %d events", events.ReasonWorkloadStateSyncFailed, len(evList.Items))
	}
}

// TestCaptureSkipsContainerThatAlreadyCompleted verifies that a preemption signal
// arriving just after the workload container exited 0 on its own does not disown the finished
// Pod or cold-restart it, so the parent Job counts the completion instead of re-running it.
func TestCaptureSkipsContainerThatAlreadyCompleted(t *testing.T) {
	origExec := checkpointExecutorFn
	origWait := containerExitStatusWait
	origMeta := gceMetadataBaseURL
	t.Cleanup(func() {
		checkpointExecutorFn = origExec
		containerExitStatusWait = origWait
		gceMetadataBaseURL = origMeta
	})
	gceMetadataBaseURL = ""
	containerExitStatusWait = 2 * time.Second
	var execCalls atomic.Int32
	checkpointExecutorFn = func(context.Context, snapshotruntime.Runtime, logr.Logger, executor.CheckpointRequest, *types.AgentConfig) error {
		execCalls.Add(1)
		return errors.New("checkpoint must not start for a completed container")
	}
	taskGone := errors.New("failed to get task for container ctr-done-0: no running task found: task ctr-done-0 not found")

	newPod := func() *corev1.Pod {
		return &corev1.Pod{
			ObjectMeta: metav1.ObjectMeta{
				Name:        "done-job-0",
				Namespace:   "default",
				UID:         "uid-done-pod-0",
				Labels:      map[string]string{workload.LabelEnabled: "true", "batch.kubernetes.io/job-name": "done-job"},
				Annotations: map[string]string{annTriggerPreemption: "true"},
				OwnerReferences: []metav1.OwnerReference{
					{APIVersion: "batch/v1", Kind: "Job", Name: "done-job", UID: "uid-done-job", Controller: ptr.To(true), BlockOwnerDeletion: ptr.To(true)},
				},
			},
			Spec: corev1.PodSpec{
				NodeName:   "node-1",
				Containers: []corev1.Container{{Name: "trainer", Image: "pytorch:2.5.1"}},
			},
			Status: corev1.PodStatus{
				Phase: corev1.PodRunning,
				ContainerStatuses: []corev1.ContainerStatus{{
					Name:        "trainer",
					ContainerID: "containerd://ctr-done-0",
					State:       corev1.ContainerState{Running: &corev1.ContainerStateRunning{}},
				}},
			},
		}
	}
	terminated := func(code int32) corev1.ContainerState {
		return corev1.ContainerState{Terminated: &corev1.ContainerStateTerminated{ExitCode: code}}
	}

	t.Run("capture of an exit-0 container neither disowns nor cold-restarts the Pod", func(t *testing.T) {
		ctx := context.Background()
		cachedPod := newPod()
		livePod := cachedPod.DeepCopy()
		livePod.Status.ContainerStatuses[0].State = terminated(0)
		job := &batchv1.Job{ObjectMeta: metav1.ObjectMeta{Name: "done-job", Namespace: "default", UID: "uid-done-job"}}
		sm := &unstructured.Unstructured{Object: map[string]interface{}{
			"apiVersion": "hibernaut.gke.io/v1alpha1",
			"kind":       "Hibernaut",
			"metadata":   map[string]interface{}{"name": "done-job", "namespace": "default"},
			"status":     map[string]interface{}{"phase": "Running"},
		}}
		dynClient := dynamicfake.NewSimpleDynamicClientWithCustomListKinds(runtime.NewScheme(), map[schema.GroupVersionResource]string{
			hibernautGVR: "HibernautList",
		}, sm)
		var hibernautWrites atomic.Int32
		dynClient.PrependReactor("update", "hibernauts", func(k8stesting.Action) (bool, runtime.Object, error) {
			hibernautWrites.Add(1)
			return false, nil, nil
		})
		k8sClient := k8sfake.NewSimpleClientset(job, livePod)
		var podWrites atomic.Int32
		k8sClient.PrependReactor("update", "pods", func(k8stesting.Action) (bool, runtime.Object, error) {
			podWrites.Add(1)
			return false, nil, nil
		})
		agent := &HibernautAgent{
			cfg:                    &types.AgentConfig{NodeName: "node-1", Storage: types.StorageSpec{BasePath: t.TempDir()}},
			nodeName:               "node-1",
			rt:                     &fakeTestRuntime{err: taskGone},
			clientset:              k8sClient,
			dynClient:              dynClient,
			log:                    logr.Discard(),
			activeCaptures:         make(map[string]chan struct{}),
			activeCaptureSnapshots: make(map[string]int),
			capturedPods:           make(map[string]bool),
			loggedTightHeadroom:    make(map[string]bool),
		}

		agent.capturePodOnce(ctx, cachedPod, "SimulatedPreemption")

		if n := execCalls.Load(); n != 0 {
			t.Fatalf("checkpoint executor ran %d times for a container that already exited 0", n)
		}
		if n := podWrites.Load(); n != 0 {
			t.Fatalf("Pod was updated %d times (disowned) after its container already exited 0", n)
		}
		if n := hibernautWrites.Load(); n != 0 {
			t.Fatalf("Hibernaut was updated %d times (Snapshotting/ColdRestart) after its container already exited 0", n)
		}
		got, err := k8sClient.CoreV1().Pods("default").Get(ctx, "done-job-0", metav1.GetOptions{})
		if err != nil || len(got.OwnerReferences) != 1 {
			t.Fatalf("completed Pod must stay owned by its Job, got pod=%v err=%v", got, err)
		}
		agent.mu.Lock()
		latched := agent.capturedPods["uid-done-pod-0"]
		agent.mu.Unlock()
		if !latched {
			t.Fatal("expected the completed Pod UID to be latched so the signal is not re-processed")
		}
	})

	t.Run("only a confirmed exit 0 skips capture", func(t *testing.T) {
		containerExitStatusWait = 300 * time.Millisecond
		for _, tc := range []struct {
			name     string
			rtErr    error
			mutate   func(*corev1.Pod)
			want     bool
			minDelay time.Duration
			maxDelay time.Duration
		}{
			{name: "running task", rtErr: nil, mutate: func(*corev1.Pod) {}, want: false, maxDelay: 200 * time.Millisecond},
			{name: "pod succeeded", rtErr: taskGone, mutate: func(p *corev1.Pod) { p.Status.Phase = corev1.PodSucceeded }, want: true, maxDelay: 200 * time.Millisecond},
			{name: "exit 0", rtErr: taskGone, mutate: func(p *corev1.Pod) { p.Status.ContainerStatuses[0].State = terminated(0) }, want: true, maxDelay: 200 * time.Millisecond},
			{name: "non-zero exit", rtErr: taskGone, mutate: func(p *corev1.Pod) { p.Status.ContainerStatuses[0].State = terminated(1) }, want: false, maxDelay: 200 * time.Millisecond},
			{name: "restarted container", rtErr: taskGone, mutate: func(p *corev1.Pod) { p.Status.ContainerStatuses[0].ContainerID = "containerd://ctr-done-1" }, want: false, maxDelay: 200 * time.Millisecond},
			{name: "exit not yet reported", rtErr: taskGone, mutate: func(*corev1.Pod) {}, want: false, minDelay: 300 * time.Millisecond, maxDelay: 2 * time.Second},
		} {
			t.Run(tc.name, func(t *testing.T) {
				pod := newPod()
				livePod := pod.DeepCopy()
				tc.mutate(livePod)
				agent := &HibernautAgent{
					rt:        &fakeTestRuntime{pid: 4242, err: tc.rtErr},
					clientset: k8sfake.NewSimpleClientset(livePod),
					log:       logr.Discard(),
				}
				start := time.Now()
				got := agent.containerCompletedBeforeCapture(context.Background(), pod, "ctr-done-0", "trainer")
				elapsed := time.Since(start)
				if got != tc.want {
					t.Fatalf("containerCompletedBeforeCapture = %v, want %v", got, tc.want)
				}
				if elapsed < tc.minDelay || elapsed > tc.maxDelay {
					t.Fatalf("containerCompletedBeforeCapture took %s, want between %s and %s", elapsed, tc.minDelay, tc.maxDelay)
				}
			})
		}
	})
}

// TestAgentBucketConfigErrorsNameS3Bucket verifies that agent bucket configuration
// errors name S3_BUCKET as well as the GCS variables, since storage.provider=s3 sets S3_BUCKET.
func TestAgentBucketConfigErrorsNameS3Bucket(t *testing.T) {
	if _, _, err := resolveAgentBucketConfig("", ""); err == nil || !strings.Contains(err.Error(), "S3_BUCKET") {
		t.Fatalf("resolveAgentBucketConfig(\"\", \"\") error = %v, want it to mention S3_BUCKET", err)
	}
	_, _, err := resolveAgentBucketConfig("<YOUR_S3_BUCKET>", "")
	if err == nil || !strings.Contains(err.Error(), "S3_BUCKET") || strings.Contains(err.Error(), "real GCS bucket") {
		t.Fatalf("resolveAgentBucketConfig(placeholder) error = %v, want a provider-neutral message naming S3_BUCKET", err)
	}
	if bkt, _, err := resolveAgentBucketConfig("minio-snapshots", ""); err != nil || bkt != "minio-snapshots" {
		t.Fatalf("resolveAgentBucketConfig(minio-snapshots) = (%q, %v), want minio-snapshots", bkt, err)
	}

	// The startup log names the configured provider rather than implying GCS.
	s3Client := gcsstore.NewClient("minio-snapshots", "hibernaut")
	s3Client.Provider = gcsstore.StorageProviderS3
	for _, tc := range []struct {
		client *gcsstore.Client
		want   string
	}{
		{client: gcsstore.NewClient("gcs-snapshots", "hibernaut"), want: gcsstore.StorageProviderGCS},
		{client: s3Client, want: gcsstore.StorageProviderS3},
	} {
		kv := buildAgentGCSStartupLogKV(tc.client.Bucket, "", "hibernaut", tc.client)
		if len(kv) < 2 || kv[0] != "provider" || kv[1] != tc.want {
			t.Errorf("startup log KV = %v, want provider=%q first", kv, tc.want)
		}
	}
}

// TestAgentMaxSnapshotAgeEnforcement reproduces and verifies that hibernaut-agent
// enforces maxSnapshotAge across pending-restore resolution, failed-capture rollback, N-1 fallback,
// direct restore authorization, and multi-ID annExpiredSnapshotID matching.
func TestAgentMaxSnapshotAgeEnforcement(t *testing.T) {
	ctx := context.Background()
	staleTime := time.Now().UTC().Add(-4 * time.Hour)
	freshTime := time.Now().UTC().Add(-5 * time.Minute)

	makeJobPod := func(jobName, podName, policy, maxAge string) *corev1.Pod {
		anns := map[string]string{
			workload.AnnotationFallbackPolicy: policy,
		}
		if maxAge != "" {
			anns[workload.AnnotationMaxSnapshotAge] = maxAge
		}
		return &corev1.Pod{
			ObjectMeta: metav1.ObjectMeta{
				Name:      podName,
				Namespace: "default",
				UID:       k8stypes.UID("uid-" + podName),
				Labels: map[string]string{
					workload.LabelEnabled:          "true",
					"batch.kubernetes.io/job-name": jobName,
				},
				Annotations: anns,
				OwnerReferences: []metav1.OwnerReference{{
					APIVersion:         "batch/v1",
					Kind:               "Job",
					Name:               jobName,
					UID:                k8stypes.UID("uid-" + jobName),
					Controller:         ptr.To(true),
					BlockOwnerDeletion: ptr.To(true),
				}},
			},
			Spec: corev1.PodSpec{
				Containers: []corev1.Container{{Name: "trainer"}},
			},
		}
	}

	makeJobObj := func(jobName string) *batchv1.Job {
		return &batchv1.Job{
			ObjectMeta: metav1.ObjectMeta{
				Name:      jobName,
				Namespace: "default",
				UID:       k8stypes.UID("uid-" + jobName),
			},
		}
	}

	t.Run("resolvePendingRestoreInfo_refuses_expired_rollback_snapshot", func(t *testing.T) {
		jobName := "pend-stale-job"
		pod := makeJobPod(jobName, "pend-stale-pod-2", workload.FallbackColdRestart, "1h")
		sm := &unstructured.Unstructured{Object: map[string]interface{}{
			"apiVersion": "hibernaut.gke.io/v1alpha1",
			"kind":       "Hibernaut",
			"metadata": map[string]interface{}{
				"name":      jobName,
				"namespace": "default",
				"uid":       "uid-hib-pend",
				"annotations": map[string]interface{}{
					workload.AnnotationMaxSnapshotAge: "1h",
				},
			},
			"status": map[string]interface{}{
				"phase":                 "Migrating",
				"lastSnapshotID":        "snap-2wk-old",
				"snapshotBucket":        "bkt",
				"lastSnapshotCreatedAt": staleTime.Format(time.RFC3339),
			},
		}}
		agent := &HibernautAgent{
			nodeName:  "node-dest",
			cfg:       &types.AgentConfig{NodeName: "node-dest"},
			clientset: k8sfake.NewSimpleClientset(pod, makeJobObj(jobName)),
			dynClient: dynamicfake.NewSimpleDynamicClientWithCustomListKinds(runtime.NewScheme(), map[schema.GroupVersionResource]string{hibernautGVR: "HibernautList"}, sm),
			log:       logr.Discard(),
		}
		resolvedID, _, _, _, ready, shouldCold := agent.resolvePendingRestoreInfo(ctx, pod, "pending:snap-failed-n1")
		if !ready || !shouldCold || resolvedID != "" {
			t.Fatalf("expected resolvePendingRestoreInfo to refuse expired lastSnapshotID and request ColdFallback, got resolvedID=%q ready=%v shouldCold=%v",
				resolvedID, ready, shouldCold)
		}
	})

	t.Run("canFallbackToPreviousSnapshot_rejects_expired_previous_snapshot", func(t *testing.T) {
		jobName := "prev-stale-job"
		pod := makeJobPod(jobName, "prev-stale-pod-2", workload.FallbackColdRestart, "1h")
		sm := &unstructured.Unstructured{Object: map[string]interface{}{
			"apiVersion": "hibernaut.gke.io/v1alpha1",
			"kind":       "Hibernaut",
			"metadata": map[string]interface{}{
				"name":      jobName,
				"namespace": "default",
				"uid":       "uid-hib-prev",
			},
			"status": map[string]interface{}{
				"phase":                     "Migrating",
				"lastSnapshotID":            "snap-fresh-n",
				"lastSnapshotCreatedAt":     freshTime.Format(time.RFC3339),
				"previousSnapshotID":        "snap-expired-prev",
				"previousSnapshotCreatedAt": staleTime.Format(time.RFC3339),
			},
		}}
		agent := &HibernautAgent{
			nodeName:  "node-dest",
			clientset: k8sfake.NewSimpleClientset(pod, makeJobObj(jobName)),
			dynClient: dynamicfake.NewSimpleDynamicClientWithCustomListKinds(runtime.NewScheme(), map[schema.GroupVersionResource]string{hibernautGVR: "HibernautList"}, sm),
			log:       logr.Discard(),
		}
		if bkt, ok := agent.canFallbackToPreviousSnapshot(ctx, pod, "snap-expired-prev", "bkt", "trainer"); ok {
			t.Fatalf("expected canFallbackToPreviousSnapshot to reject expired previous snapshot, got ok=true bucket=%q", bkt)
		}
	})

	t.Run("verifyAuthorizedRestoreSnapshot_matches_multi_id_expired_annotation_and_direct_expiry", func(t *testing.T) {
		jobName := "multi-exp-job"
		pod := makeJobPod(jobName, "multi-exp-pod-2", workload.FallbackColdRestart, "1h")
		smMulti := &unstructured.Unstructured{Object: map[string]interface{}{
			"apiVersion": "hibernaut.gke.io/v1alpha1",
			"kind":       "Hibernaut",
			"metadata": map[string]interface{}{
				"name":      jobName,
				"namespace": "default",
				"uid":       "uid-hib-multi",
				"annotations": map[string]interface{}{
					annExpiredSnapshotID: "snap-stale-2,snap-stale-1",
				},
				"ownerReferences": []interface{}{
					map[string]interface{}{"apiVersion": "batch/v1", "kind": "Job", "name": jobName, "uid": "uid-" + jobName, "controller": true, "blockOwnerDeletion": true},
				},
			},
			"status": map[string]interface{}{
				"phase":                 "Pending",
				"lastColdRestartReason": "Snapshot snap-stale-1 expired (age 4h0m0s exceeds maxSnapshotAge 1h0m0s)",
			},
		}}
		agent := &HibernautAgent{
			nodeName:  "node-dest",
			clientset: k8sfake.NewSimpleClientset(pod, makeJobObj(jobName)),
			dynClient: dynamicfake.NewSimpleDynamicClientWithCustomListKinds(runtime.NewScheme(), map[schema.GroupVersionResource]string{hibernautGVR: "HibernautList"}, smMulti),
			log:       logr.Discard(),
		}
		err := agent.verifyAuthorizedRestoreSnapshot(ctx, pod, "snap-stale-1")
		if !isExpiredRestoreSnapshotError(err) {
			t.Fatalf("expected expiredRestoreSnapshotError for multi-ID annExpiredSnapshotID containing snap-stale-1, got %T: %v", err, err)
		}

		// Direct expiry before controller step 1c clears status.lastSnapshotID (also honoring HIBERNAUT_DEFAULT_MAX_SNAPSHOT_AGE env).
		t.Setenv("HIBERNAUT_DEFAULT_MAX_SNAPSHOT_AGE", "1h")
		podNoAnn := makeJobPod(jobName, "direct-exp-pod-2", workload.FallbackColdRestart, "")
		smDirect := &unstructured.Unstructured{Object: map[string]interface{}{
			"apiVersion": "hibernaut.gke.io/v1alpha1",
			"kind":       "Hibernaut",
			"metadata": map[string]interface{}{
				"name":      jobName,
				"namespace": "default",
				"uid":       "uid-hib-direct",
				"ownerReferences": []interface{}{
					map[string]interface{}{"apiVersion": "batch/v1", "kind": "Job", "name": jobName, "uid": "uid-" + jobName, "controller": true, "blockOwnerDeletion": true},
				},
			},
			"status": map[string]interface{}{
				"phase":                 "Migrating",
				"lastSnapshotID":        "snap-direct-stale",
				"lastSnapshotCreatedAt": staleTime.Format(time.RFC3339),
			},
		}}
		agentDirect := &HibernautAgent{
			nodeName:  "node-dest",
			clientset: k8sfake.NewSimpleClientset(podNoAnn, makeJobObj(jobName)),
			dynClient: dynamicfake.NewSimpleDynamicClientWithCustomListKinds(runtime.NewScheme(), map[schema.GroupVersionResource]string{hibernautGVR: "HibernautList"}, smDirect),
			log:       logr.Discard(),
		}
		errDirect := agentDirect.verifyAuthorizedRestoreSnapshot(ctx, podNoAnn, "snap-direct-stale")
		if !isExpiredRestoreSnapshotError(errDirect) {
			t.Fatalf("expected expiredRestoreSnapshotError when snap-direct-stale exceeds HIBERNAUT_DEFAULT_MAX_SNAPSHOT_AGE, got %T: %v", errDirect, errDirect)
		}
	})

	t.Run("handleFailedCheckpoint_refuses_rollback_to_expired_prior_snapshot", func(t *testing.T) {
		jobName := "src-fail-stale-job"
		pod := makeJobPod(jobName, "src-fail-pod-1", workload.FallbackColdRestart, "1h")
		gcsClient, fakeGCS := newFakeAgentGCS(t, "src-bkt", "hibernaut")
		gcsClient.RequireSignedManifests = false
		sm := &unstructured.Unstructured{Object: map[string]interface{}{
			"apiVersion": "hibernaut.gke.io/v1alpha1",
			"kind":       "Hibernaut",
			"metadata": map[string]interface{}{
				"name":      jobName,
				"namespace": "default",
				"uid":       "uid-hib-src",
				"annotations": map[string]interface{}{
					workload.AnnotationMaxSnapshotAge: "1h",
				},
			},
			"status": map[string]interface{}{
				"phase":                 "Snapshotting",
				"lastSnapshotID":        "snap-old-prior",
				"snapshotBucket":        "src-bkt",
				"lastSnapshotCreatedAt": staleTime.Format(time.RFC3339),
				"inProgressSnapshotID":  "snap-new-failed",
				"preemptionCount":       int64(1),
			},
		}}
		if err := gcsClient.WithNamespace("").SaveWorkloadState(ctx, gcsstore.WorkloadState{
			LogicalKey:            "default/" + jobName,
			Namespace:             "default",
			WorkloadKind:          workload.KindJob,
			WorkloadName:          jobName,
			LastSnapshotID:        "snap-old-prior",
			SnapshotBucket:        "src-bkt",
			LastSnapshotCreatedAt: staleTime.Format(time.RFC3339),
			Phase:                 "Resumed",
			PreemptionCount:       1,
			UpdatedAt:             staleTime,
		}); err != nil {
			t.Fatalf("seed state: %v", err)
		}
		dyn := dynamicfake.NewSimpleDynamicClientWithCustomListKinds(runtime.NewScheme(), map[schema.GroupVersionResource]string{hibernautGVR: "HibernautList"}, sm)
		k8s := k8sfake.NewSimpleClientset(pod, makeJobObj(jobName))
		agent := &HibernautAgent{
			nodeName:              "node-src",
			cfg:                   &types.AgentConfig{NodeName: "node-src"},
			clientset:             k8s,
			dynClient:             dyn,
			gcsClient:             gcsClient,
			metrics:               metrics.NewRegistry(false),
			lastWorkloadStateEvAt: make(map[string]time.Time),
			log:                   logr.Discard(),
		}
		// Seed a committed index for snap-old-prior with stale CreatedAt.
		idxBytes, err := json.Marshal(gcsstore.SnapshotIndex{
			ContentUID:    "snap-old-prior",
			Namespace:     "default",
			ContainerName: "trainer",
			ChunkSize:     64 * 1024,
			TotalBytes:    16,
			TotalChunks:   2,
			CreatedAt:     staleTime,
			Files: []gcsstore.FileEntry{
				{RelPath: "manifest.yaml", Size: 8},
				{RelPath: "pstree.img", Size: 8},
			},
		})
		if err != nil {
			t.Fatalf("marshal index: %v", err)
		}
		var crcBuf [4]byte
		binary.BigEndian.PutUint32(crcBuf[:], crc32.Checksum(idxBytes, crc32.MakeTable(crc32.Castagnoli)))
		fakeGCS.mu.Lock()
		if fakeGCS.buckets["src-bkt"] == nil {
			fakeGCS.buckets["src-bkt"] = make(map[string]fakeAgentGCSObj)
		}
		fakeGCS.buckets["src-bkt"][gcsClient.WithNamespace("default").SnapshotIndexObjectName("snap-old-prior", "trainer")] = fakeAgentGCSObj{
			data:    idxBytes,
			crc32c:  base64.StdEncoding.EncodeToString(crcBuf[:]),
			created: staleTime,
		}
		fakeGCS.mu.Unlock()

		intent := captureIntent{shouldCapture: true, postPhase: "Migrating", preemptedNode: "node-src"}
		agent.handleFailedCheckpointOrUploadWithEarlyStatus(ctx, pod, "snap-new-failed", "src-bkt", "snap-old-prior", "src-bkt", "", "", "", "trainer", time.Now(), intent, errors.New("checkpoint timed out"), nil, nil)

		gotSM, err := dyn.Resource(hibernautGVR).Namespace("default").Get(ctx, jobName, metav1.GetOptions{})
		if err != nil {
			t.Fatalf("get Hibernaut: %v", err)
		}
		gotPhase, _, _ := unstructured.NestedString(gotSM.Object, "status", "phase")
		gotLast, _, _ := unstructured.NestedString(gotSM.Object, "status", "lastSnapshotID")
		if gotPhase != "Migrating (ColdRestart)" || gotLast != "" {
			t.Fatalf("expected failed capture to ColdRestart without rolling back to expired snap-old-prior, got phase=%q lastSnapshotID=%q", gotPhase, gotLast)
		}
		ws, err := gcsClient.WithNamespace("").LoadWorkloadState(ctx, "default/"+jobName)
		if err != nil || ws == nil || ws.LastSnapshotID != "" {
			t.Fatalf("expected WorkloadState.LastSnapshotID cleared after expired rollback refusal, got %+v err=%v", ws, err)
		}
	})

	t.Run("verifyAuthorizedRestoreSnapshot_direct_expiry_fail_policy_and_partial_prev_expired_ann", func(t *testing.T) {
		jobName := "fail-direct-exp-job"
		podFail := makeJobPod(jobName, "fail-direct-pod-2", workload.FallbackFail, "1h")
		gcsClient, _ := newFakeAgentGCS(t, "fail-bkt", "hibernaut")
		gcsClient.RequireSignedManifests = false
		if err := gcsClient.WithNamespace("").SaveWorkloadState(ctx, gcsstore.WorkloadState{
			LogicalKey:            "default/" + jobName,
			Namespace:             "default",
			WorkloadKind:          workload.KindJob,
			WorkloadName:          jobName,
			LastSnapshotID:        "snap-fail-stale",
			SnapshotBucket:        "fail-bkt",
			LastSnapshotCreatedAt: staleTime.Format(time.RFC3339),
			Phase:                 "Migrating",
			PreemptionCount:       2,
			UpdatedAt:             staleTime,
		}); err != nil {
			t.Fatalf("seed WorkloadState: %v", err)
		}
		smFail := &unstructured.Unstructured{Object: map[string]interface{}{
			"apiVersion": "hibernaut.gke.io/v1alpha1",
			"kind":       "Hibernaut",
			"metadata": map[string]interface{}{
				"name":      jobName,
				"namespace": "default",
				"uid":       "uid-hib-fail-direct",
				"ownerReferences": []interface{}{
					map[string]interface{}{"apiVersion": "batch/v1", "kind": "Job", "name": jobName, "uid": "uid-" + jobName, "controller": true, "blockOwnerDeletion": true},
				},
			},
			"status": map[string]interface{}{
				"phase":                 "Migrating",
				"lastSnapshotID":        "snap-fail-stale",
				"snapshotBucket":        "fail-bkt",
				"lastSnapshotCreatedAt": staleTime.Format(time.RFC3339),
				"preemptionCount":       int64(2),
			},
		}}
		k8sFail := k8sfake.NewSimpleClientset(podFail, makeJobObj(jobName))
		dynFail := dynamicfake.NewSimpleDynamicClientWithCustomListKinds(runtime.NewScheme(), map[schema.GroupVersionResource]string{hibernautGVR: "HibernautList"}, smFail)
		agentFail := &HibernautAgent{
			nodeName:              "node-dest",
			cfg:                   &types.AgentConfig{NodeName: "node-dest"},
			clientset:             k8sFail,
			dynClient:             dynFail,
			gcsClient:             gcsClient,
			lastWorkloadStateEvAt: make(map[string]time.Time),
			log:                   logr.Discard(),
		}
		errFail := agentFail.verifyAuthorizedRestoreSnapshot(ctx, podFail, "snap-fail-stale")
		if !isUnauthorizedRestoreSnapshotError(errFail) || !strings.Contains(errFail.Error(), "exceeds maxSnapshotAge") {
			t.Fatalf("expected unauthorizedRestoreSnapshotError mentioning exceeds maxSnapshotAge under fallbackPolicy=Fail, got %T: %v", errFail, errFail)
		}
		gotSM, err := dynFail.Resource(hibernautGVR).Namespace("default").Get(ctx, jobName, metav1.GetOptions{})
		if err != nil {
			t.Fatalf("get Hibernaut: %v", err)
		}
		gotPhase, _, _ := unstructured.NestedString(gotSM.Object, "status", "phase")
		gotLast, _, _ := unstructured.NestedString(gotSM.Object, "status", "lastSnapshotID")
		if gotPhase != "Failed" || gotLast != "" {
			t.Fatalf("expected Hibernaut phase=Failed and lastSnapshotID=\"\", got phase=%q last=%q", gotPhase, gotLast)
		}
		ws, err := gcsClient.WithNamespace("").LoadWorkloadState(ctx, "default/"+jobName)
		if err != nil || ws == nil || ws.LastSnapshotID != "" || ws.PreemptionCount != 2 {
			t.Fatalf("expected WorkloadState cleared with PreemptionCount=2 preserved, got %+v err=%v", ws, err)
		}

		// Even when a fresh lastSnapshotID remains in status (allowedIDs non-empty), a Pod admitted
		// with an expired previousSnapshotID listed in annExpiredSnapshotID must get expiredRestoreSnapshotError.
		jobPartial := "partial-prev-ann-job"
		podPartial := makeJobPod(jobPartial, "partial-prev-pod-2", workload.FallbackColdRestart, "1h")
		smPartial := &unstructured.Unstructured{Object: map[string]interface{}{
			"apiVersion": "hibernaut.gke.io/v1alpha1",
			"kind":       "Hibernaut",
			"metadata": map[string]interface{}{
				"name":      jobPartial,
				"namespace": "default",
				"uid":       "uid-hib-partial-ann",
				"annotations": map[string]interface{}{
					annExpiredSnapshotID: "snap-old-prev",
				},
				"ownerReferences": []interface{}{
					map[string]interface{}{"apiVersion": "batch/v1", "kind": "Job", "name": jobPartial, "uid": "uid-" + jobPartial, "controller": true, "blockOwnerDeletion": true},
				},
			},
			"status": map[string]interface{}{
				"phase":                 "Migrating",
				"lastSnapshotID":        "snap-fresh-still-present",
				"lastSnapshotCreatedAt": freshTime.Format(time.RFC3339),
			},
		}}
		agentPartial := &HibernautAgent{
			nodeName:  "node-dest",
			clientset: k8sfake.NewSimpleClientset(podPartial, makeJobObj(jobPartial)),
			dynClient: dynamicfake.NewSimpleDynamicClientWithCustomListKinds(runtime.NewScheme(), map[schema.GroupVersionResource]string{hibernautGVR: "HibernautList"}, smPartial),
			log:       logr.Discard(),
		}
		errPartial := agentPartial.verifyAuthorizedRestoreSnapshot(ctx, podPartial, "snap-old-prev")
		if !isExpiredRestoreSnapshotError(errPartial) {
			t.Fatalf("expected expiredRestoreSnapshotError for annExpiredSnapshotID even when fresh lastSnapshotID remains in allowedIDs, got %T: %v", errPartial, errPartial)
		}
	})

	t.Run("handlePendingCheckpointFailedFallback_agent_detected_expiry_increments_coldRestart_and_clears_state", func(t *testing.T) {
		jobName := "pend-fb-exp-job"
		pod := makeJobPod(jobName, "pend-fb-pod-2", workload.FallbackColdRestart, "1h")
		pod.Annotations[annEntrypointContainer] = "true"
		gcsClient, _ := newFakeAgentGCS(t, "pend-bkt", "hibernaut")
		gcsClient.RequireSignedManifests = false
		if err := gcsClient.WithNamespace("").SaveWorkloadState(ctx, gcsstore.WorkloadState{
			LogicalKey:            "default/" + jobName,
			Namespace:             "default",
			WorkloadKind:          workload.KindJob,
			WorkloadName:          jobName,
			LastSnapshotID:        "snap-stale-retained",
			SnapshotBucket:        "pend-bkt",
			LastSnapshotCreatedAt: staleTime.Format(time.RFC3339),
			Phase:                 "Migrating",
			PreemptionCount:       2,
			ColdRestartCount:      1,
			UpdatedAt:             staleTime,
		}); err != nil {
			t.Fatalf("seed WorkloadState: %v", err)
		}
		sm := &unstructured.Unstructured{Object: map[string]interface{}{
			"apiVersion": "hibernaut.gke.io/v1alpha1",
			"kind":       "Hibernaut",
			"metadata": map[string]interface{}{
				"name":      jobName,
				"namespace": "default",
				"uid":       "uid-hib-pend-fb",
			},
			"status": map[string]interface{}{
				"phase":                 "Migrating",
				"lastSnapshotID":        "snap-stale-retained",
				"snapshotBucket":        "pend-bkt",
				"lastSnapshotCreatedAt": staleTime.Format(time.RFC3339),
				"preemptionCount":       int64(2),
				"coldRestartCount":      int64(1),
			},
		}}
		k8s := k8sfake.NewSimpleClientset(pod, makeJobObj(jobName))
		dyn := dynamicfake.NewSimpleDynamicClientWithCustomListKinds(runtime.NewScheme(), map[schema.GroupVersionResource]string{hibernautGVR: "HibernautList"}, sm)
		agent := &HibernautAgent{
			nodeName:              "node-dest",
			cfg:                   &types.AgentConfig{NodeName: "node-dest"},
			clientset:             k8s,
			dynClient:             dyn,
			gcsClient:             gcsClient,
			lastWorkloadStateEvAt: make(map[string]time.Time),
			log:                   logr.Discard(),
		}
		agent.handlePendingCheckpointFailedFallback(ctx, pod, "snap-failed-n1")

		gotSM, err := dyn.Resource(hibernautGVR).Namespace("default").Get(ctx, jobName, metav1.GetOptions{})
		if err != nil {
			t.Fatalf("get Hibernaut: %v", err)
		}
		gotPhase, _, _ := unstructured.NestedString(gotSM.Object, "status", "phase")
		gotLast, _, _ := unstructured.NestedString(gotSM.Object, "status", "lastSnapshotID")
		gotCold, _, _ := unstructured.NestedInt64(gotSM.Object, "status", "coldRestartCount")
		gotReason, _, _ := unstructured.NestedString(gotSM.Object, "status", "lastColdRestartReason")
		if gotPhase != "Migrating (ColdRestart)" || gotLast != "" || gotCold != 2 || !strings.Contains(gotReason, "exceeds maxSnapshotAge") {
			t.Fatalf("expected Migrating (ColdRestart) with last=\"\" coldRestartCount=2 and maxSnapshotAge reason, got phase=%q last=%q cold=%d reason=%q",
				gotPhase, gotLast, gotCold, gotReason)
		}
		ws, err := gcsClient.WithNamespace("").LoadWorkloadState(ctx, "default/"+jobName)
		if err != nil || ws == nil || ws.LastSnapshotID != "" || ws.PreemptionCount != 2 || ws.ColdRestartCount != 2 {
			t.Fatalf("expected WorkloadState cleared with PreemptionCount=2 ColdRestartCount=2, got %+v err=%v", ws, err)
		}
	})
}

func TestDeleteSnapshotBucketConfinementAndPeerTolerance(t *testing.T) {
	ctx := context.Background()
	t.Setenv("S3_ALLOWED_BUCKETS", "peer-ro-bkt")

	var evilHits atomic.Int64
	var peerHits atomic.Int64
	var ownedDeletes atomic.Int64

	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		path := r.URL.Path
		switch {
		case strings.Contains(path, "/b/evil-bkt/"):
			evilHits.Add(1)
			w.WriteHeader(http.StatusOK)
			_, _ = w.Write([]byte(`{"items":[]}`))
		case strings.Contains(path, "/b/peer-ro-bkt/"):
			peerHits.Add(1)
			w.WriteHeader(http.StatusForbidden)
			_, _ = w.Write([]byte(`{"error":{"code":403,"message":"read-only peer bucket"}}`))
		case strings.HasPrefix(path, "/storage/v1/b/owned-bkt/o") && r.Method == http.MethodGet:
			w.Header().Set("Content-Type", "application/json")
			_ = json.NewEncoder(w).Encode(map[string]interface{}{
				"items": []map[string]string{
					{"name": "hibernaut/ns/default/abcd-snap-del-1/trainer/gcs-index.json", "size": "1024"},
				},
			})
		case strings.HasPrefix(path, "/storage/v1/b/owned-bkt/o/") && r.Method == http.MethodDelete:
			ownedDeletes.Add(1)
			w.WriteHeader(http.StatusNoContent)
		default:
			w.WriteHeader(http.StatusNotFound)
		}
	}))
	defer srv.Close()

	t.Setenv("GCE_ACCESS_TOKEN", "fake-agent-tok")
	gcsCli := gcsstore.NewClient("owned-bkt", "hibernaut")
	gcsCli.BaseURL = srv.URL
	gcsCli.AllowLoopbackEndpointForTest = true
	gcsCli.RetryMaxAttempts = 1
	gcsCli.RetryBaseDelay = time.Millisecond

	agent := &HibernautAgent{
		gcsClient: gcsCli,
		log:       logr.Discard(),
	}

	stats, err := agent.deleteSnapshotFromBuckets(ctx, "default", "abcd-snap-del-1", "evil-bkt", "peer-ro-bkt")
	if err != nil {
		t.Fatalf("expected peer-bucket 403 to be best-effort without failing deleteSnapshotFromBuckets, got err=%v", err)
	}
	if evilHits.Load() != 0 {
		t.Fatalf("deleteSnapshotFromBuckets issued %d HTTP requests to unallowlisted bucket evil-bkt, want 0", evilHits.Load())
	}
	if peerHits.Load() != 0 {
		t.Fatalf("expected 0 HTTP requests against read-only peer bucket peer-ro-bkt, got %d hits", peerHits.Load())
	}
	if ownedDeletes.Load() != 1 || stats.DeletedObjects != 1 || stats.ReclaimedBytes != 1024 {
		t.Fatalf("expected owned-bkt object deleted (1 obj, 1024B), got ownedDeletes=%d stats=%+v", ownedDeletes.Load(), stats)
	}
}

func TestOwnerlessKindPodColdRestartAndInPlaceFallback(t *testing.T) {
	ctx := context.Background()
	origWriteSentinel := writeControlSentinelFn
	origBackoffSleep := restoreBackoffSleepFn
	defer func() {
		writeControlSentinelFn = origWriteSentinel
		restoreBackoffSleepFn = origBackoffSleep
	}()
	restoreBackoffSleepFn = func(context.Context, time.Duration) error { return nil }

	var sentinelFile string
	var sentinelData string
	writeControlSentinelFn = func(_ int, file string, data []byte) error {
		sentinelFile = file
		sentinelData = string(data)
		return nil
	}

	var disownCalls atomic.Int32
	ctrlSrv := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		var req internalauth.AgentActionRequest
		_ = json.NewDecoder(r.Body).Decode(&req)
		if req.Action == internalauth.ActionDisownAndDeletePod {
			disownCalls.Add(1)
		}
		w.Header().Set("Content-Type", "application/json")
		_ = json.NewEncoder(w).Encode(internalauth.AgentActionResponse{OK: true})
	}))
	defer ctrlSrv.Close()
	tokFile := filepath.Join(t.TempDir(), "token")
	_ = os.WriteFile(tokFile, []byte("ksa-jwt\n"), 0o600)

	mkOwnerlessPodGroupPod := func(name, uid, restoreFrom string, entrypoint bool) *corev1.Pod {
		anns := map[string]string{
			annRestoreFrom:                    restoreFrom,
			workload.AnnotationFallbackPolicy: workload.FallbackColdRestart,
		}
		if entrypoint {
			anns[annEntrypointContainer] = "true"
		}
		return &corev1.Pod{
			ObjectMeta: metav1.ObjectMeta{
				Name:      name,
				Namespace: "default",
				UID:       k8stypes.UID(uid),
				Labels: map[string]string{
					workload.LabelEnabled:                 "true",
					workload.LabelKueuePodGroupName:       "bare-pg",
					workload.LabelKueuePodGroupTotalCount: "1",
					workload.LabelReplicaIndex:            "0",
				},
				Annotations: anns,
			},
			Spec: corev1.PodSpec{
				NodeName: "node-gpu-1",
				Containers: []corev1.Container{{
					Name: "trainer",
					Resources: corev1.ResourceRequirements{
						Limits: corev1.ResourceList{
							"nvidia.com/gpu": resource.MustParse("1"),
						},
					},
				}},
			},
			Status: corev1.PodStatus{
				Phase: corev1.PodRunning,
				ContainerStatuses: []corev1.ContainerStatus{{
					Name:        "trainer",
					ContainerID: "containerd://ctr-placeholder-1",
					State:       corev1.ContainerState{Running: &corev1.ContainerStateRunning{}},
				}},
			},
		}
	}

	gcsCli, _ := newFakeAgentGCS(t, "bare-bkt", "hibernaut")
	snapN := workload.FormatShardedSnapshotID("bare-pg", time.Unix(1790300200, 0))
	snapPrev := workload.FormatShardedSnapshotID("bare-pg", time.Unix(1790300100, 0))
	seedAgentCommittedSnapshot(t, gcsCli, "default", snapN, "trainer", 1024)
	seedAgentCommittedSnapshot(t, gcsCli, "default", snapPrev, "trainer", 1024)

	podSample := mkOwnerlessPodGroupPod("bare-pg-0", "uid-bare-0", snapN, false)
	target, ok := workload.ResolvePodTarget(podSample)
	if !ok || target.WorkloadKind != workload.KindPod {
		t.Fatalf("expected ownerless PodGroup Pod to resolve as KindPod, got ok=%v target=%+v", ok, target)
	}

	// 1. Retry N and fallback to N-1 in place on ownerless KindPod without deleting the Pod.
	sm := &unstructured.Unstructured{
		Object: map[string]interface{}{
			"apiVersion": "hibernaut.gke.io/v1alpha1",
			"kind":       "Hibernaut",
			"metadata":   map[string]interface{}{"name": target.HibernautName, "namespace": "default"},
			"spec":       map[string]interface{}{"workloadKind": workload.KindPod, "logicalKey": target.LogicalKey},
			"status": map[string]interface{}{
				"phase":                  "Migrating",
				"lastSnapshotID":         snapN,
				"snapshotBucket":         "bare-bkt",
				"previousSnapshotID":     snapPrev,
				"previousSnapshotBucket": "bare-bkt",
			},
		},
	}
	dyn := dynamicfake.NewSimpleDynamicClientWithCustomListKinds(runtime.NewScheme(), map[schema.GroupVersionResource]string{
		hibernautGVR: "HibernautList",
	}, sm)
	mounter := &fakeTestRestoreMounter{}
	agent := &HibernautAgent{
		cfg:                        &types.AgentConfig{NodeName: "node-gpu-1"},
		nodeName:                   "node-gpu-1",
		rt:                         &fakeTestRuntime{pid: 99999999},
		mounter:                    mounter,
		clientset:                  k8sfake.NewSimpleClientset(podSample),
		dynClient:                  dyn,
		gcsClient:                  gcsCli,
		localBucket:                "bare-bkt",
		controllerServiceURL:       ctrlSrv.URL,
		saTokenPath:                tokFile,
		customControllerHTTPClient: ctrlSrv.Client(),
		log:                        logr.Discard(),
	}

	origPodsDir := hostKubeletPodsDir
	origAltPodsDir := altHostKubeletPodsDir
	tmpPodsDir := t.TempDir()
	hostKubeletPodsDir = tmpPodsDir
	altHostKubeletPodsDir = ""
	defer func() {
		hostKubeletPodsDir = origPodsDir
		altHostKubeletPodsDir = origAltPodsDir
	}()

	podCtrlDir := filepath.Join(tmpPodsDir, string(podSample.UID), "volumes/kubernetes.io~empty-dir", podcontract.SnapshotControlVolumeName)
	if err := os.MkdirAll(podCtrlDir, 0o755); err != nil {
		t.Fatalf("mkdir podCtrlDir: %v", err)
	}
	staleFailSentinel := filepath.Join(podCtrlDir, podcontract.RestoreFailedFile)
	if err := os.WriteFile(staleFailSentinel, []byte("restore failed\n"), 0o644); err != nil {
		t.Fatalf("seed stale restore-failed sentinel: %v", err)
	}

	// Attempt 1 on N -> unlatches in place without deleting Pod AND clears stale non-cold-restart restore-failed sentinel!
	agent.handleRestoreAttemptFailure(ctx, podSample, "containerd://ctr-placeholder-1", snapN, "trainer", "100ms", fmt.Errorf("transient err"), false, false, true)
	if disownCalls.Load() != 0 {
		t.Fatalf("expected 0 disownAndDeletePod calls on ownerless KindPod attempt 1, got %d", disownCalls.Load())
	}
	if _, statErr := os.Stat(staleFailSentinel); !os.IsNotExist(statErr) {
		t.Fatalf("expected stale non-cold-restart restore-failed sentinel unlinked before in-place retry, statErr=%v", statErr)
	}
	agent.mu.Lock()
	unlatched1 := agent.unlatchRestorePods[string(podSample.UID)]
	agent.unlatchRestorePods[string(podSample.UID)] = false
	agent.mu.Unlock()
	if !unlatched1 {
		t.Fatalf("expected ownerless KindPod attempt 1 to request in-place restore unlatch")
	}

	// Attempt 2 on N -> falls back to N-1 (snapPrev) in place without deleting Pod, and resolveControllerlessRestoreTarget switches to snapPrev!
	agent.handleRestoreAttemptFailure(ctx, podSample, "containerd://ctr-placeholder-1", snapN, "trainer", "100ms", fmt.Errorf("transient err 2"), false, false, true)
	if disownCalls.Load() != 0 {
		t.Fatalf("expected 0 disownAndDeletePod calls on ownerless KindPod N->N-1 fallback, got %d", disownCalls.Load())
	}
	effUID, terminal := agent.resolveControllerlessRestoreTarget(ctx, podSample, snapN)
	if terminal || effUID != snapPrev {
		t.Fatalf("resolveControllerlessRestoreTarget after N->N-1 fallback = (%q, terminal=%v), want (%q, false)", effUID, terminal, snapPrev)
	}

	// Exhaust N-1 (attempts 1 and 2 on snapPrev) when executor.Restore already terminated
	// ctr-terminated-gpu-1 and wrote "restore failed\n" -> must clear stale sentinel,
	// re-resolve kubelet's restarted container ctr-restarted-2, invoke prepareInPlaceColdRestart,
	// and transition to phase="Running (ColdRestart)" with 0 Pod deletes!
	agent.rt = &fakeTestRuntime{
		pid:     99999999,
		deadCID: "ctr-terminated-gpu-1",
		nextCID: "containerd://ctr-restarted-2",
	}
	if err := os.WriteFile(staleFailSentinel, []byte("restore failed\n"), 0o644); err != nil {
		t.Fatalf("seed stale restore-failed before ColdRestart: %v", err)
	}
	sentinelFile, sentinelData = "", ""
	agent.handleRestoreAttemptFailure(ctx, podSample, "containerd://ctr-placeholder-1", snapPrev, "trainer", "100ms", fmt.Errorf("prev err 1"), false, false, true)
	if err := os.WriteFile(staleFailSentinel, []byte("restore failed\n"), 0o644); err != nil {
		t.Fatalf("seed stale restore-failed before final ColdRestart: %v", err)
	}
	agent.handleRestoreAttemptFailure(ctx, podSample, "containerd://ctr-terminated-gpu-1", snapPrev, "trainer", "100ms", fmt.Errorf("prev err 2"), false, false, true)
	if disownCalls.Load() != 0 {
		t.Fatalf("expected 0 disownAndDeletePod calls on ownerless KindPod ColdRestart, got %d", disownCalls.Load())
	}
	if !mounter.cuInterposePIDCalled {
		t.Fatalf("expected prepareInPlaceColdRestart (MountCuInterposePID) on ownerless KindPod ColdRestart after dead container re-resolve")
	}
	if _, statErr := os.Stat(staleFailSentinel); !os.IsNotExist(statErr) {
		t.Fatalf("expected stale non-cold-restart restore-failed unlinked before controllerless ColdRestart, statErr=%v", statErr)
	}
	if sentinelFile != podcontract.RestoreFailedFile || !strings.HasPrefix(sentinelData, podcontract.ColdRestartSentinelPrefix) {
		t.Fatalf("expected COLD_RESTART sentinel written to restarted container, got file=%q data=%q", sentinelFile, sentinelData)
	}
	gotSM, _ := dyn.Resource(hibernautGVR).Namespace("default").Get(ctx, target.HibernautName, metav1.GetOptions{})
	gotPhase, _, _ := unstructured.NestedString(gotSM.Object, "status", "phase")
	if gotPhase != "Running (ColdRestart)" {
		t.Fatalf("expected ownerless KindPod ColdRestart phase=\"Running (ColdRestart)\", got %q", gotPhase)
	}

	// 2. handleRestoredPodContainerExit (exitCount >= 3) on ownerless KindPod also cold-restarts in place without deleting Pod.
	podExit := mkOwnerlessPodGroupPod("bare-pg-exit", "uid-bare-exit", snapN, false)
	_ = unstructured.SetNestedField(gotSM.Object, "Resumed", "status", "phase")
	_ = unstructured.SetNestedField(gotSM.Object, podExit.Name, "status", "activePod")
	_ = unstructured.SetNestedField(gotSM.Object, string(podExit.UID), "status", "activePodUID")
	_, _ = dyn.Resource(hibernautGVR).Namespace("default").UpdateStatus(ctx, gotSM, metav1.UpdateOptions{})
	mounterExit := &fakeTestRestoreMounter{}
	agent.mounter = mounterExit
	agent.recordSnapshotExitCount(podExit, snapN)
	agent.recordSnapshotExitCount(podExit, snapN)
	agent.mu.Lock()
	agent.resumedAt = map[string]time.Time{"uid-bare-exit": time.Now().Add(-2 * time.Minute)}
	agent.mu.Unlock()
	agent.handleRestoredPodContainerExit(ctx, podExit, snapN, 1, "Error", false)
	if disownCalls.Load() != 0 || !mounterExit.cuInterposePIDCalled {
		t.Fatalf("expected handleRestoredPodContainerExit (exitCount>=3) on ownerless KindPod to cold-restart in place with 0 Pod deletes, got disown=%d cuInterpose=%v",
			disownCalls.Load(), mounterExit.cuInterposePIDCalled)
	}

	// 3. Ownerless KindPod with entrypoint-container="true" (cannot unwrap in place) writes RestoreFailedFile sentinel
	// and transitions to non-deceptive "Migrating (ColdRestart)" message WITHOUT calling disownAndDeletePod!
	podEntrypoint := mkOwnerlessPodGroupPod("bare-pg-ep", "uid-bare-ep", snapN, true)
	smEP := &unstructured.Unstructured{
		Object: map[string]interface{}{
			"apiVersion": "hibernaut.gke.io/v1alpha1",
			"kind":       "Hibernaut",
			"metadata":   map[string]interface{}{"name": target.HibernautName, "namespace": "default"},
			"spec":       map[string]interface{}{"workloadKind": workload.KindPod, "logicalKey": target.LogicalKey},
			"status": map[string]interface{}{
				"phase":           "Migrating",
				"lastSnapshotID":  snapN,
				"snapshotBucket":  "bare-bkt",
				"restoreAttempts": int64(1),
			},
		},
	}
	agent.dynClient = dynamicfake.NewSimpleDynamicClientWithCustomListKinds(runtime.NewScheme(), map[schema.GroupVersionResource]string{
		hibernautGVR: "HibernautList",
	}, smEP)
	sentinelFile, sentinelData = "", ""
	agent.handleRestoreAttemptFailure(ctx, podEntrypoint, "containerd://ctr-placeholder-1", snapN, "trainer", "100ms", fmt.Errorf("fatal ep err"), false, false, true)
	if disownCalls.Load() != 0 {
		t.Fatalf("expected 0 disownAndDeletePod calls on entrypoint-container ownerless KindPod, got %d", disownCalls.Load())
	}
	if sentinelFile != podcontract.RestoreFailedFile {
		t.Fatalf("expected RestoreFailedFile sentinel on entrypoint-container ownerless KindPod, got %q (%q)", sentinelFile, sentinelData)
	}
	gotEP, _ := agent.dynClient.Resource(hibernautGVR).Namespace("default").Get(ctx, target.HibernautName, metav1.GetOptions{})
	epPhase, _, _ := unstructured.NestedString(gotEP.Object, "status", "phase")
	epMsg, _, _ := unstructured.NestedString(gotEP.Object, "status", "message")
	if epPhase != "Migrating (ColdRestart)" || !strings.Contains(epMsg, "without deleting pod") {
		t.Fatalf("expected non-deceptive Migrating (ColdRestart) message on entrypoint ownerless KindPod, got phase=%q msg=%q", epPhase, epMsg)
	}
}

func TestHostShutdownTaintsVsKueueVsCustomCRDDelete(t *testing.T) {
	ctx := context.Background()
	origMeta := gceMetadataBaseURL
	origStop := hostSystemStateStoppingFn
	origRepoll := prestopShutdownRepollDelay
	gceMetadataBaseURL = ""
	hostSystemStateStoppingFn = func(context.Context) bool { return false }
	prestopShutdownRepollDelay = 0
	t.Cleanup(func() {
		gceMetadataBaseURL = origMeta
		hostSystemStateStoppingFn = origStop
		prestopShutdownRepollDelay = origRepoll
	})

	// 1. isHostShuttingDown MUST detect all 4 disruption taints matching controller.
	for _, taintKey := range []string{
		"karpenter.sh/disrupted",
		"node.kubernetes.io/out-of-service",
		"cloud.google.com/impending-node-termination",
		"cloud.google.com/gke-spot-termination",
	} {
		node := &corev1.Node{
			ObjectMeta: metav1.ObjectMeta{Name: "gpu-node-taint"},
			Spec: corev1.NodeSpec{
				Taints: []corev1.Taint{{Key: taintKey, Effect: corev1.TaintEffectNoSchedule}},
			},
		}
		agent := &HibernautAgent{
			nodeName:  "gpu-node-taint",
			clientset: k8sfake.NewSimpleClientset(node),
			log:       logr.Discard(),
		}
		if !agent.isHostShuttingDown(ctx) {
			t.Fatalf("expected isHostShuttingDown=true for taint %q", taintKey)
		}
	}

	delTS := metav1.Now()
	isCtrl := true
	customGVR := schema.GroupVersionResource{Group: "training.example.com", Version: "v1", Resource: "customruns"}

	mkCustomPod := func(conds []corev1.PodCondition) *corev1.Pod {
		return &corev1.Pod{
			ObjectMeta: metav1.ObjectMeta{
				Name:              "custom-worker-0",
				Namespace:         "ml",
				UID:               "uid-custom-pod-0",
				DeletionTimestamp: &delTS,
				Labels:            map[string]string{workload.LabelEnabled: "true"},
				Annotations: map[string]string{
					workload.AnnotationWorkloadKey:  "custom-run",
					workload.AnnotationReplicaIndex: "0",
				},
				OwnerReferences: []metav1.OwnerReference{{
					APIVersion: "training.example.com/v1",
					Kind:       "CustomRun",
					Name:       "run-1",
					UID:        "uid-run-1",
					Controller: &isCtrl,
				}},
			},
			Spec: corev1.PodSpec{
				NodeName:   "gpu-node-1",
				Containers: []corev1.Container{{Name: "trainer"}},
			},
			Status: corev1.PodStatus{
				Phase:      corev1.PodRunning,
				Conditions: conds,
			},
		}
	}

	liveParent := &unstructured.Unstructured{
		Object: map[string]interface{}{
			"apiVersion": "training.example.com/v1",
			"kind":       "CustomRun",
			"metadata": map[string]interface{}{
				"name":      "run-1",
				"namespace": "ml",
				"uid":       "uid-run-1",
			},
			"spec": map[string]interface{}{},
		},
	}

	// 2. Node shutdown taint (karpenter.sh/disrupted) + DeletionTimestamp != nil + DisruptionTarget MUST classify
	// as node preemption (Migrating, isKueueSuspend=false, preemptedNode="gpu-node-1", disownPod=true) rather than KueuePreemption!
	taintedNode := &corev1.Node{
		ObjectMeta: metav1.ObjectMeta{Name: "gpu-node-1"},
		Spec:       corev1.NodeSpec{Taints: []corev1.Taint{{Key: "karpenter.sh/disrupted", Effect: corev1.TaintEffectNoSchedule}}},
	}
	podDisruptOnShutdown := mkCustomPod([]corev1.PodCondition{{Type: corev1.DisruptionTarget, Status: corev1.ConditionTrue}})
	dynLiveParent := dynamicfake.NewSimpleDynamicClientWithCustomListKinds(runtime.NewScheme(), map[schema.GroupVersionResource]string{
		hibernautGVR:     "HibernautList",
		kueueWorkloadGVR: "WorkloadList",
		customGVR:        "CustomRunList",
	}, liveParent)
	agentShutdown := &HibernautAgent{
		nodeName:  "gpu-node-1",
		clientset: k8sfake.NewSimpleClientset(taintedNode, podDisruptOnShutdown),
		dynClient: dynLiveParent,
		log:       logr.Discard(),
	}
	gotShutdown := agentShutdown.classifyCaptureIntent(ctx, podDisruptOnShutdown, "prestop")
	if !gotShutdown.shouldCapture || gotShutdown.isKueueSuspend || gotShutdown.postPhase != "Migrating" ||
		gotShutdown.preemptedNode != "gpu-node-1" || !gotShutdown.disownPod {
		t.Fatalf("expected Karpenter node shutdown on custom-CRD KindPod to classify as Migrating with preemptedNode=gpu-node-1 and disownPod=true, got %+v", gotShutdown)
	}

	// 3. `kubectl delete customrun run-1` (parent CustomRun has DeletionTimestamp != nil or is NotFound, healthy node, no Kueue eviction)
	// MUST skip capture immediately (shouldCapture=false) instead of setting rootSuspended=true!
	healthyNode := &corev1.Node{ObjectMeta: metav1.ObjectMeta{Name: "gpu-node-1"}}
	deletingParent := liveParent.DeepCopy()
	deletingParent.SetDeletionTimestamp(&delTS)
	podCascadeDel := mkCustomPod(nil)
	dynDeletingParent := dynamicfake.NewSimpleDynamicClientWithCustomListKinds(runtime.NewScheme(), map[schema.GroupVersionResource]string{
		hibernautGVR:     "HibernautList",
		kueueWorkloadGVR: "WorkloadList",
		customGVR:        "CustomRunList",
	}, deletingParent)
	agentCascade := &HibernautAgent{
		nodeName:  "gpu-node-1",
		clientset: k8sfake.NewSimpleClientset(healthyNode, podCascadeDel),
		dynClient: dynDeletingParent,
		log:       logr.Discard(),
	}
	if gotCascade := agentCascade.classifyCaptureIntent(ctx, podCascadeDel, "prestop"); gotCascade.shouldCapture {
		t.Fatalf("expected custom-CRD cascade deletion (parent DeletionTimestamp != nil) to skip capture, got %+v", gotCascade)
	}

	dynMissingParent := dynamicfake.NewSimpleDynamicClientWithCustomListKinds(runtime.NewScheme(), map[schema.GroupVersionResource]string{
		hibernautGVR:     "HibernautList",
		kueueWorkloadGVR: "WorkloadList",
		customGVR:        "CustomRunList",
	})
	agentMissing := &HibernautAgent{
		nodeName:  "gpu-node-1",
		clientset: k8sfake.NewSimpleClientset(healthyNode, podCascadeDel),
		dynClient: dynMissingParent,
		log:       logr.Discard(),
	}
	if gotMissing := agentMissing.classifyCaptureIntent(ctx, podCascadeDel, "prestop"); gotMissing.shouldCapture {
		t.Fatalf("expected custom-CRD missing parent (NotFound) without Kueue eviction to skip capture, got %+v", gotMissing)
	}

	// 4. True Kueue eviction (TerminationTarget=True on healthy node while parent CustomRun is alive) MUST capture as Suspended!
	podKueueEvict := mkCustomPod([]corev1.PodCondition{{Type: corev1.PodConditionType("TerminationTarget"), Status: corev1.ConditionTrue}})
	agentKueue := &HibernautAgent{
		nodeName:  "gpu-node-1",
		clientset: k8sfake.NewSimpleClientset(healthyNode, podKueueEvict),
		dynClient: dynLiveParent,
		log:       logr.Discard(),
	}
	gotKueue := agentKueue.classifyCaptureIntent(ctx, podKueueEvict, "prestop")
	if !gotKueue.shouldCapture || !gotKueue.isKueueSuspend || gotKueue.postPhase != "Suspended" || gotKueue.preemptedNode != "" {
		t.Fatalf("expected Kueue TerminationTarget on live custom-CRD KindPod to capture as Suspended, got %+v", gotKueue)
	}

	// 5. Real-cluster RBAC scenario: custom-CRD Get returns 403 Forbidden (since hibernaut-agent-role
	// has zero custom-CRD permissions) AND Pod has no TerminationTarget condition, while a live
	// kueue.x-k8s.io/v1beta2 Workload has Evicted=True (matched via kueue.x-k8s.io/job-uid) -> MUST capture as Suspended!
	evictedV1Beta2WL := &unstructured.Unstructured{
		Object: map[string]interface{}{
			"apiVersion": "kueue.x-k8s.io/v1beta2",
			"kind":       "Workload",
			"metadata": map[string]interface{}{
				"name":      "customrun-run-1-wl",
				"namespace": "ml",
				"labels": map[string]interface{}{
					"kueue.x-k8s.io/job-uid": "uid-run-1",
				},
			},
			"status": map[string]interface{}{
				"conditions": []interface{}{
					map[string]interface{}{
						"type":   "Evicted",
						"status": "True",
						"reason": "Preempted",
					},
				},
			},
		},
	}
	dynRBACSim := dynamicfake.NewSimpleDynamicClientWithCustomListKinds(runtime.NewScheme(), map[schema.GroupVersionResource]string{
		hibernautGVR:            "HibernautList",
		kueueWorkloadV1Beta2GVR: "WorkloadList",
		kueueWorkloadGVR:        "WorkloadList",
		customGVR:               "CustomRunList",
	}, evictedV1Beta2WL)
	dynRBACSim.PrependReactor("get", "customruns", func(action k8stesting.Action) (bool, runtime.Object, error) {
		return true, nil, apierrors.NewForbidden(schema.GroupResource{Group: "training.example.com", Resource: "customruns"}, "run-1", fmt.Errorf("RBAC forbidden"))
	})
	podKueueNoCond := mkCustomPod(nil)
	agentRBACKueue := &HibernautAgent{
		nodeName:  "gpu-node-1",
		clientset: k8sfake.NewSimpleClientset(healthyNode, podKueueNoCond),
		dynClient: dynRBACSim,
		log:       logr.Discard(),
	}
	gotRBACKueue := agentRBACKueue.classifyCaptureIntent(ctx, podKueueNoCond, "prestop")
	if !gotRBACKueue.shouldCapture || !gotRBACKueue.isKueueSuspend || gotRBACKueue.postPhase != "Suspended" {
		t.Fatalf("expected v1beta2 Workload Evicted=True to capture as Suspended even when custom-CRD Get returns 403 Forbidden, got %+v", gotRBACKueue)
	}
}

func TestAgentMaxSnapshotAgeStorageGCAndPreviousExpiry(t *testing.T) {
	ctx := context.Background()
	origBackoff := restoreBackoffSleepFn
	origSentinel := writeControlSentinelFn
	defer func() {
		restoreBackoffSleepFn = origBackoff
		writeControlSentinelFn = origSentinel
	}()
	restoreBackoffSleepFn = func(context.Context, time.Duration) error { return nil }
	writeControlSentinelFn = func(int, string, []byte) error { return nil }

	staleTime := time.Now().UTC().Add(-4 * time.Hour)
	freshTime := time.Now().UTC().Add(-5 * time.Minute)

	gcsCli, fakeSrv := newFakeAgentGCS(t, "age-gc-bkt", "hibernaut")
	gcsCli.RequireSignedManifests = false
	snapFreshN := workload.FormatShardedSnapshotID("age-job", freshTime)
	snapExpiredPrev := workload.FormatShardedSnapshotID("age-job-prev", staleTime)
	seedAgentCommittedSnapshot(t, gcsCli, "default", snapFreshN, "trainer", 2048)
	seedAgentCommittedSnapshot(t, gcsCli, "default", snapExpiredPrev, "trainer", 2048)

	jobName := "age-gc-job"
	jobObj := &batchv1.Job{
		ObjectMeta: metav1.ObjectMeta{Name: jobName, Namespace: "default", UID: "uid-age-gc-job"},
	}
	pod := &corev1.Pod{
		ObjectMeta: metav1.ObjectMeta{
			Name:      "age-gc-pod-1",
			Namespace: "default",
			UID:       "uid-age-gc-pod-1",
			Labels: map[string]string{
				workload.LabelEnabled:          "true",
				"batch.kubernetes.io/job-name": jobName,
			},
			Annotations: map[string]string{
				annRestoreFrom:                    snapFreshN,
				annEntrypointContainer:            "true",
				workload.AnnotationFallbackPolicy: workload.FallbackColdRestart,
				workload.AnnotationMaxSnapshotAge: "1h",
			},
			OwnerReferences: []metav1.OwnerReference{{
				APIVersion:         "batch/v1",
				Kind:               "Job",
				Name:               jobName,
				UID:                jobObj.UID,
				Controller:         ptr.To(true),
				BlockOwnerDeletion: ptr.To(true),
			}},
		},
		Spec: corev1.PodSpec{
			NodeName:   "node-1",
			Containers: []corev1.Container{{Name: "trainer"}},
		},
	}

	if err := gcsCli.WithNamespace("").SaveWorkloadState(ctx, gcsstore.WorkloadState{
		LogicalKey:                "default/" + jobName,
		Namespace:                 "default",
		WorkloadKind:              workload.KindJob,
		WorkloadName:              jobName,
		ContainerName:             "trainer",
		LastSnapshotID:            snapFreshN,
		SnapshotBucket:            "age-gc-bkt",
		LastSnapshotCreatedAt:     freshTime.Format(time.RFC3339),
		PreviousSnapshotID:        snapExpiredPrev,
		PreviousSnapshotBucket:    "age-gc-bkt",
		PreviousSnapshotCreatedAt: staleTime.Format(time.RFC3339),
		Phase:                     "Migrating",
		PreemptionCount:           2,
		UpdatedAt:                 freshTime,
	}); err != nil {
		t.Fatalf("seed WorkloadState: %v", err)
	}

	sm := &unstructured.Unstructured{
		Object: map[string]interface{}{
			"apiVersion": "hibernaut.gke.io/v1alpha1",
			"kind":       "Hibernaut",
			"metadata": map[string]interface{}{
				"name":      jobName,
				"namespace": "default",
				"uid":       "uid-sm-age-gc",
			},
			"spec": map[string]interface{}{
				"workloadKind": workload.KindJob,
				"workloadName": jobName,
				"logicalKey":   "default/" + jobName,
			},
			"status": map[string]interface{}{
				"phase":                     "Migrating",
				"containerName":             "trainer",
				"lastSnapshotID":            snapFreshN,
				"snapshotBucket":            "age-gc-bkt",
				"lastSnapshotCreatedAt":     freshTime.Format(time.RFC3339),
				"previousSnapshotID":        snapExpiredPrev,
				"previousSnapshotBucket":    "age-gc-bkt",
				"previousSnapshotCreatedAt": staleTime.Format(time.RFC3339),
				"restoreAttempts":           int64(1),
				"preemptionCount":           int64(2),
			},
		},
	}

	k8s := k8sfake.NewSimpleClientset(jobObj, pod)
	dyn := dynamicfake.NewSimpleDynamicClientWithCustomListKinds(runtime.NewScheme(), map[schema.GroupVersionResource]string{
		hibernautGVR: "HibernautList",
	}, sm)

	var podDisowned atomic.Bool
	var recordGCActionCalls atomic.Int32
	ctrlSrv := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		var req internalauth.AgentActionRequest
		_ = json.NewDecoder(r.Body).Decode(&req)
		w.Header().Set("Content-Type", "application/json")
		switch req.Action {
		case internalauth.ActionDisownAndDeletePod:
			podDisowned.Store(true)
			_ = json.NewEncoder(w).Encode(internalauth.AgentActionResponse{OK: true})
		case internalauth.ActionClaimRestoreTarget:
			if podDisowned.Load() {
				w.WriteHeader(http.StatusForbidden)
				_ = json.NewEncoder(w).Encode(internalauth.AgentActionResponse{Error: "forbidden: pod is disowned or deleted"})
				return
			}
			_ = json.NewEncoder(w).Encode(internalauth.AgentActionResponse{OK: true})
		case internalauth.ActionRecordSnapshotGC:
			recordGCActionCalls.Add(1)
			cur, err := dyn.Resource(hibernautGVR).Namespace(req.PodNamespace).Get(ctx, req.HibernautName, metav1.GetOptions{})
			if err == nil && cur != nil {
				st, _, _ := unstructured.NestedMap(cur.Object, "status")
				prevDel, _, _ := unstructured.NestedInt64(cur.Object, "status", "gcDeletedSnapshots")
				prevBytes, _, _ := unstructured.NestedInt64(cur.Object, "status", "gcReclaimedBytes")
				curMsg, _, _ := unstructured.NestedString(cur.Object, "status", "message")
				st["gcDeletedSnapshots"] = prevDel + int64(len(req.SnapshotIDs))
				st["gcReclaimedBytes"] = prevBytes + req.ReclaimedBytes
				st["message"] = curMsg + " " + req.Reason
				_ = unstructured.SetNestedMap(cur.Object, st, "status")
				_, _ = dyn.Resource(hibernautGVR).Namespace(req.PodNamespace).UpdateStatus(ctx, cur, metav1.UpdateOptions{})
			}
			_ = json.NewEncoder(w).Encode(internalauth.AgentActionResponse{OK: true, Applied: true})
		default:
			_ = json.NewEncoder(w).Encode(internalauth.AgentActionResponse{OK: true})
		}
	}))
	defer ctrlSrv.Close()
	tokFile := filepath.Join(t.TempDir(), "token")
	_ = os.WriteFile(tokFile, []byte("ksa-jwt\n"), 0o600)
	agent := &HibernautAgent{
		cfg:                        &types.AgentConfig{NodeName: "node-1"},
		nodeName:                   "node-1",
		clientset:                  k8s,
		dynClient:                  dyn,
		gcsClient:                  gcsCli,
		localBucket:                "age-gc-bkt",
		controllerServiceURL:       ctrlSrv.URL,
		saTokenPath:                tokFile,
		customControllerHTTPClient: ctrlSrv.Client(),
		log:                        logr.Discard(),
	}

	// Attempt 2 on snapFreshN exhausts N (2/2), inspects previousSnapshotID (snapExpiredPrev), finds it expired by maxSnapshotAge:
	// MUST emit Warning SnapshotExpired, clear previousSnapshotID / previousSnapshotBucket / previousSnapshotCreatedAt in status + WorkloadState,
	// delete snapExpiredPrev from object storage asynchronously, and update gcDeletedSnapshots / gcReclaimedBytes!
	agent.handleRestoreAttemptFailure(ctx, pod, "ctr-1", snapFreshN, "trainer", "150ms", fmt.Errorf("criu failed"), false, false, true)
	agent.bgDeleteWG.Wait()

	evs, _ := k8s.CoreV1().Events("default").List(ctx, metav1.ListOptions{})
	sawExpiredEv := false
	for _, ev := range evs.Items {
		if ev.Reason == events.ReasonSnapshotExpired && strings.Contains(ev.Message, snapExpiredPrev) {
			sawExpiredEv = true
		}
	}
	if !sawExpiredEv {
		t.Fatalf("expected Warning %s Event naming %s when N-1 fallback snapshot expired", events.ReasonSnapshotExpired, snapExpiredPrev)
	}

	gotSM, err := dyn.Resource(hibernautGVR).Namespace("default").Get(ctx, jobName, metav1.GetOptions{})
	if err != nil {
		t.Fatalf("get Hibernaut: %v", err)
	}
	gotPrevID, _, _ := unstructured.NestedString(gotSM.Object, "status", "previousSnapshotID")
	gotPrevBkt, _, _ := unstructured.NestedString(gotSM.Object, "status", "previousSnapshotBucket")
	gotPrevTS, _, _ := unstructured.NestedString(gotSM.Object, "status", "previousSnapshotCreatedAt")
	gotGCDel, _, _ := unstructured.NestedInt64(gotSM.Object, "status", "gcDeletedSnapshots")
	gotGCBytes, _, _ := unstructured.NestedInt64(gotSM.Object, "status", "gcReclaimedBytes")
	if gotPrevID != "" || gotPrevBkt != "" || gotPrevTS != "" {
		t.Fatalf("expected previousSnapshot* fields cleared in Hibernaut.status, got id=%q bkt=%q ts=%q", gotPrevID, gotPrevBkt, gotPrevTS)
	}
	if gotGCDel < 1 || gotGCBytes <= 0 {
		t.Fatalf("expected gcDeletedSnapshots>=1 and gcReclaimedBytes>0 after async storage GC of expired N-1, got del=%d bytes=%d", gotGCDel, gotGCBytes)
	}
	if recordGCActionCalls.Load() == 0 {
		t.Fatalf("expected ActionRecordSnapshotGC controller proxy call after Pod disown/delete")
	}
	if gotTarget, _, _ := unstructured.NestedString(gotSM.Object, "status", "targetNode"); gotTarget != "" {
		t.Fatalf("expected status.targetNode to remain empty after background GC accounting, got %q", gotTarget)
	}

	ws, err := gcsCli.WithNamespace("").LoadWorkloadState(ctx, "default/"+jobName)
	if err != nil || ws == nil || ws.PreviousSnapshotID != "" || ws.PreviousSnapshotBucket != "" || ws.PreviousSnapshotCreatedAt != "" {
		t.Fatalf("expected expired PreviousSnapshot* cleared in WorkloadState without resurrection, got %+v err=%v", ws, err)
	}
	if fakeSrv.hasSnapshotIndex("age-gc-bkt", snapExpiredPrev, "trainer") {
		t.Fatalf("expected expired N-1 snapshot %s deleted from storage bucket age-gc-bkt", snapExpiredPrev)
	}
	if !fakeSrv.hasSnapshotIndex("age-gc-bkt", snapFreshN, "trainer") {
		t.Fatalf("expected non-expired exhausted N snapshot %s preserved in storage for forensics", snapFreshN)
	}
}

func TestSnapshotControlFIFOSymlinkOExclAndCustomVol(t *testing.T) {
	ctx := context.Background()
	tmpDir := t.TempDir()
	origPodsDir := hostKubeletPodsDir
	origAltPodsDir := altHostKubeletPodsDir
	hostKubeletPodsDir = tmpDir
	altHostKubeletPodsDir = ""
	t.Cleanup(func() {
		hostKubeletPodsDir = origPodsDir
		altHostKubeletPodsDir = origAltPodsDir
	})

	customVolName := "hibernaut-snapshot-control"
	pod := &corev1.Pod{
		ObjectMeta: metav1.ObjectMeta{
			Name:      "ctrl-vol-pod",
			Namespace: "default",
			UID:       "uid-ctrl-vol-pod",
			Labels:    map[string]string{workload.LabelEnabled: "true"},
			Annotations: map[string]string{
				workload.AnnotationWorkloadKey: "ctrl-vol-key",
			},
		},
		Spec: corev1.PodSpec{
			Volumes: []corev1.Volume{{
				Name:         customVolName,
				VolumeSource: corev1.VolumeSource{EmptyDir: &corev1.EmptyDirVolumeSource{}},
			}},
			Containers: []corev1.Container{{
				Name: "trainer",
				VolumeMounts: []corev1.VolumeMount{{
					Name:      customVolName,
					MountPath: podcontract.SnapshotControlMountPath,
				}},
			}},
		},
	}

	ctrlDir := filepath.Join(tmpDir, string(pod.UID), "volumes/kubernetes.io~empty-dir", customVolName)
	if err := os.MkdirAll(ctrlDir, 0o755); err != nil {
		t.Fatalf("mkdir ctrlDir: %v", err)
	}
	failPath := filepath.Join(ctrlDir, podcontract.RestoreFailedFile)
	completePath := filepath.Join(ctrlDir, podcontract.RestoreCompleteFile)
	hbPath := filepath.Join(ctrlDir, podcontract.RestoreHeartbeatFile)

	// 1. Named FIFO at restore-failed MUST NOT block io.ReadAll and MUST be unlinked immediately.
	if err := unix.Mkfifo(failPath, 0o600); err != nil {
		t.Fatalf("mkfifo: %v", err)
	}
	if err := os.WriteFile(completePath, []byte("ok\n"), 0o644); err != nil {
		t.Fatalf("write restore-complete: %v", err)
	}
	agent := &HibernautAgent{log: logr.Discard()}
	doneCh := make(chan struct{})
	go func() {
		agent.clearPodControlSentinelsBestEffort(ctx, pod, "", "trainer", true)
		close(doneCh)
	}()
	select {
	case <-doneCh:
	case <-time.After(time.Second):
		t.Fatalf("clearPodControlSentinelsBestEffort hung on FIFO at %s", failPath)
	}
	if _, err := os.Lstat(failPath); !os.IsNotExist(err) {
		t.Fatalf("expected FIFO at %s unlinked via custom volume %s, statErr=%v", failPath, customVolName, err)
	}
	if _, err := os.Lstat(completePath); !os.IsNotExist(err) {
		t.Fatalf("expected restore-complete unlinked via custom volume %s, statErr=%v", customVolName, err)
	}

	// 2. Symlink at restore-failed MUST be unlinked without following or deleting target file.
	victimTarget := filepath.Join(t.TempDir(), "outside-cold-restart.txt")
	if err := os.WriteFile(victimTarget, []byte(podcontract.ColdRestartSentinelPrefix+" keep\n"), 0o644); err != nil {
		t.Fatalf("write victimTarget: %v", err)
	}
	if err := os.Symlink(victimTarget, failPath); err != nil {
		t.Fatalf("symlink: %v", err)
	}
	agent.clearPodControlSentinelsBestEffort(ctx, pod, "", "trainer", true)
	if _, err := os.Lstat(failPath); !os.IsNotExist(err) {
		t.Fatalf("expected symlink at %s unlinked, statErr=%v", failPath, err)
	}
	if _, err := os.Stat(victimTarget); err != nil {
		t.Fatalf("symlink target %s must remain intact: %v", victimTarget, err)
	}

	// 3. writeRestoreFailedSentinelBestEffort and writePodRestoreHeartbeat write regular files via CSPRNG + O_EXCL.
	agent.writeRestoreFailedSentinelBestEffort(ctx, pod, "", "trainer", "terminal failure reason")
	gotFail, err := os.ReadFile(failPath)
	if err != nil || !strings.Contains(string(gotFail), "terminal failure reason") {
		t.Fatalf("writeRestoreFailedSentinelBestEffort failed: data=%q err=%v", string(gotFail), err)
	}
	agent.writePodRestoreHeartbeat(ctx, pod, "trainer", "restore_active")
	if _, err := os.Stat(hbPath); err != nil {
		t.Fatalf("writePodRestoreHeartbeat failed to create %s: %v", hbPath, err)
	}
}

func TestControllerlessTerminalShortCircuitRequiresSentinel(t *testing.T) {
	ctx := context.Background()
	tmpDir := t.TempDir()
	origPodsDir := hostKubeletPodsDir
	origAltPodsDir := altHostKubeletPodsDir
	hostKubeletPodsDir = tmpDir
	altHostKubeletPodsDir = ""
	t.Cleanup(func() {
		hostKubeletPodsDir = origPodsDir
		altHostKubeletPodsDir = origAltPodsDir
	})

	isFalse := false
	pod := &corev1.Pod{
		ObjectMeta: metav1.ObjectMeta{
			Name:      "cless-term-pod",
			Namespace: "default",
			UID:       "uid-cless-term-pod",
			Labels: map[string]string{
				workload.LabelEnabled:                 "true",
				workload.LabelKueuePodGroupName:       "term-pg",
				workload.LabelKueuePodGroupTotalCount: "1",
				workload.LabelReplicaIndex:            "0",
			},
			Annotations: map[string]string{
				annRestoreFrom:                    "abcd-snap-term-1",
				workload.AnnotationFallbackPolicy: workload.FallbackFail,
			},
			OwnerReferences: []metav1.OwnerReference{{
				APIVersion: "kueue.x-k8s.io/v1beta2",
				Kind:       "Workload",
				Name:       "pod-term-pg-12345",
				UID:        "uid-kueue-wl-term",
				Controller: &isFalse,
			}},
		},
		Spec: corev1.PodSpec{Containers: []corev1.Container{{Name: "trainer"}}},
	}
	target, _ := workload.ResolvePodTarget(pod)
	ctrlDir := filepath.Join(tmpDir, string(pod.UID), "volumes/kubernetes.io~empty-dir", podcontract.SnapshotControlVolumeName)
	if err := os.MkdirAll(ctrlDir, 0o755); err != nil {
		t.Fatalf("mkdir ctrlDir: %v", err)
	}

	for _, phase := range []string{"Failed", "Completed", "Migrating (ColdRestart)", "Running (ColdRestart)"} {
		sm := &unstructured.Unstructured{
			Object: map[string]interface{}{
				"apiVersion": "hibernaut.gke.io/v1alpha1",
				"kind":       "Hibernaut",
				"metadata":   map[string]interface{}{"name": target.HibernautName, "namespace": "default"},
				"spec":       map[string]interface{}{"workloadKind": workload.KindPod, "logicalKey": target.LogicalKey},
				"status": map[string]interface{}{
					"phase":          phase,
					"lastSnapshotID": "abcd-snap-term-1",
					"message":        "terminal reason",
				},
			},
		}
		dyn := dynamicfake.NewSimpleDynamicClientWithCustomListKinds(runtime.NewScheme(), map[schema.GroupVersionResource]string{
			hibernautGVR: "HibernautList",
		}, sm)
		agent := &HibernautAgent{dynClient: dyn, log: logr.Discard()}
		if _, skip := agent.resolveControllerlessRestoreTarget(ctx, pod, "abcd-snap-term-1"); skip {
			t.Fatalf("resolveControllerlessRestoreTarget(phase=%q) returned skipTerminal=true when no sentinel or cold-restarted annotation exists", phase)
		}
	}

	// Verify restorePodOnce on a newly scheduled controllerless KindPod when CR phase="Failed" writes RestoreFailedFile
	// instead of hanging snapshot-restore-proxy for 15m, and subsequent resolveControllerlessRestoreTarget returns skipTerminal=true!
	smFailed := &unstructured.Unstructured{
		Object: map[string]interface{}{
			"apiVersion": "hibernaut.gke.io/v1alpha1",
			"kind":       "Hibernaut",
			"metadata":   map[string]interface{}{"name": target.HibernautName, "namespace": "default"},
			"spec":       map[string]interface{}{"workloadKind": workload.KindPod, "logicalKey": target.LogicalKey},
			"status": map[string]interface{}{
				"phase":          "Failed",
				"lastSnapshotID": "abcd-snap-term-1",
				"message":        "checkpoint corrupted",
			},
		},
	}
	dynFail := dynamicfake.NewSimpleDynamicClientWithCustomListKinds(runtime.NewScheme(), map[schema.GroupVersionResource]string{
		hibernautGVR: "HibernautList",
	}, smFailed)
	agentFail := &HibernautAgent{
		clientset: k8sfake.NewSimpleClientset(pod),
		dynClient: dynFail,
		log:       logr.Discard(),
	}
	agentFail.restorePodOnce(ctx, pod, "abcd-snap-term-1")
	failSentinel := filepath.Join(ctrlDir, podcontract.RestoreFailedFile)
	if _, err := os.Stat(failSentinel); err != nil {
		t.Fatalf("expected restorePodOnce to write %s on newly scheduled controllerless Pod when CR is Failed: %v", failSentinel, err)
	}
	if _, skipAfter := agentFail.resolveControllerlessRestoreTarget(ctx, pod, "abcd-snap-term-1"); !skipAfter {
		t.Fatalf("expected skipTerminal=true once %s exists", failSentinel)
	}
}

func TestKueueNonControllerOwnerRefAndCustomCRD403DisruptionTarget(t *testing.T) {
	ctx := context.Background()
	origMeta := gceMetadataBaseURL
	origStop := hostSystemStateStoppingFn
	origRepoll := prestopShutdownRepollDelay
	gceMetadataBaseURL = ""
	hostSystemStateStoppingFn = func(context.Context) bool { return false }
	prestopShutdownRepollDelay = 0
	t.Cleanup(func() {
		gceMetadataBaseURL = origMeta
		hostSystemStateStoppingFn = origStop
		prestopShutdownRepollDelay = origRepoll
	})

	delTS := metav1.Now()
	isFalse := false
	isTrue := true
	healthyNode := &corev1.Node{ObjectMeta: metav1.ObjectMeta{Name: "gpu-node-1"}}

	// 1. Kueue PodGroup Pod carrying upstream Kueue's non-controller Workload OwnerReference:
	//    - unmarked `kubectl delete pod` -> shouldCapture: false
	//    - GCE Spot preemption -> Migrating with disownPod: false (preserves Kueue Workload OwnerRef!)
	//    - upstream Workload named "pod-<pgName>-<5hex>" with Evicted=True -> Suspended!
	//    - empty v1beta2 WorkloadList breaks without querying v1beta1, and foreign job-uid / forged prebuilt is rejected!
	pgPod := &corev1.Pod{
		ObjectMeta: metav1.ObjectMeta{
			Name:              "pg-worker-0",
			Namespace:         "ml",
			UID:               "uid-pg-worker-0",
			DeletionTimestamp: &delTS,
			Labels: map[string]string{
				workload.LabelEnabled:                 "true",
				workload.LabelKueuePodGroupName:       "train-pg",
				workload.LabelKueuePodGroupTotalCount: "1",
				workload.LabelReplicaIndex:            "0",
			},
			OwnerReferences: []metav1.OwnerReference{{
				APIVersion: "kueue.x-k8s.io/v1beta2",
				Kind:       "Workload",
				Name:       "pod-train-pg-9a8b7",
				UID:        "uid-kueue-wl-pg",
				Controller: &isFalse,
			}},
		},
		Spec:   corev1.PodSpec{NodeName: "gpu-node-1", Containers: []corev1.Container{{Name: "trainer"}}},
		Status: corev1.PodStatus{Phase: corev1.PodRunning},
	}

	var v1beta1Lists atomic.Int32
	staleV1Beta1Evicted := &unstructured.Unstructured{
		Object: map[string]interface{}{
			"apiVersion": "kueue.x-k8s.io/v1beta1",
			"kind":       "Workload",
			"metadata":   map[string]interface{}{"name": "pod-train-pg-9a8b7", "namespace": "ml"},
			"status": map[string]interface{}{
				"conditions": []interface{}{map[string]interface{}{"type": "Evicted", "status": "True"}},
			},
		},
	}
	dynEmptyV1Beta2 := dynamicfake.NewSimpleDynamicClientWithCustomListKinds(runtime.NewScheme(), map[schema.GroupVersionResource]string{
		hibernautGVR:            "HibernautList",
		kueueWorkloadV1Beta2GVR: "WorkloadList",
		kueueWorkloadGVR:        "WorkloadList",
	}, staleV1Beta1Evicted)
	dynEmptyV1Beta2.PrependReactor("list", "workloads", func(action k8stesting.Action) (bool, runtime.Object, error) {
		if action.GetResource().Version == "v1beta1" {
			v1beta1Lists.Add(1)
		}
		return false, nil, nil
	})

	agentPG := &HibernautAgent{
		nodeName:  "gpu-node-1",
		clientset: k8sfake.NewSimpleClientset(healthyNode, pgPod),
		dynClient: dynEmptyV1Beta2,
		log:       logr.Discard(),
	}
	if got := agentPG.classifyCaptureIntent(ctx, pgPod, "prestop"); got.shouldCapture {
		t.Fatalf("expected unmarked kubectl delete pod on Kueue PodGroup Pod (with non-controller Kueue Workload OwnerRef) to skip capture, got %+v", got)
	}
	if v1beta1Lists.Load() != 0 {
		t.Fatalf("expected empty v1beta2 WorkloadList to break without listing v1beta1, got v1beta1Lists=%d", v1beta1Lists.Load())
	}

	spotIntent := agentPG.classifyCaptureIntent(ctx, pgPod, "GCESpotPreemption")
	if !spotIntent.shouldCapture || spotIntent.postPhase != "Migrating" || spotIntent.disownPod {
		t.Fatalf("expected GCE Spot preemption on PodGroup Pod to set disownPod=false, got %+v", spotIntent)
	}

	// Foreign job-uid Workload and forged prebuilt-workload-name on a standalone Pod must NOT match!
	foreignJobWL := &unstructured.Unstructured{
		Object: map[string]interface{}{
			"apiVersion": "kueue.x-k8s.io/v1beta2",
			"kind":       "Workload",
			"metadata": map[string]interface{}{
				"name":      "pod-train-pg-9a8b7",
				"namespace": "ml",
				"labels":    map[string]interface{}{"kueue.x-k8s.io/job-uid": "uid-foreign-batch-job"},
			},
			"status": map[string]interface{}{
				"conditions": []interface{}{map[string]interface{}{"type": "Evicted", "status": "True"}},
			},
		},
	}
	pgPodNoWLUID := pgPod.DeepCopy()
	pgPodNoWLUID.OwnerReferences = nil
	pgPodNoWLUID.Labels[workload.LabelKueuePrebuiltWorkload] = "pod-train-pg-9a8b7"
	dynForeign := dynamicfake.NewSimpleDynamicClientWithCustomListKinds(runtime.NewScheme(), map[schema.GroupVersionResource]string{
		hibernautGVR:            "HibernautList",
		kueueWorkloadV1Beta2GVR: "WorkloadList",
		kueueWorkloadGVR:        "WorkloadList",
	}, foreignJobWL)
	agentForeign := &HibernautAgent{nodeName: "gpu-node-1", dynClient: dynForeign, log: logr.Discard()}
	if agentForeign.hasLiveKueueWorkloadEvictedForPod(ctx, pgPodNoWLUID) {
		t.Fatalf("hasLiveKueueWorkloadEvictedForPod matched a foreign job-uid / spoofed prebuilt Workload")
	}

	// Legitimate upstream "pod-<pgName>-<5hex>" Workload (job-uid="unknown") MUST match!
	legitPGWL := foreignJobWL.DeepCopy()
	legitPGWL.SetLabels(map[string]string{"kueue.x-k8s.io/job-uid": "unknown"})
	dynLegitPG := dynamicfake.NewSimpleDynamicClientWithCustomListKinds(runtime.NewScheme(), map[schema.GroupVersionResource]string{
		hibernautGVR:            "HibernautList",
		kueueWorkloadV1Beta2GVR: "WorkloadList",
		kueueWorkloadGVR:        "WorkloadList",
	}, legitPGWL)
	agentLegitPG := &HibernautAgent{nodeName: "gpu-node-1", dynClient: dynLegitPG, log: logr.Discard()}
	if !agentLegitPG.hasLiveKueueWorkloadEvictedForPod(ctx, pgPodNoWLUID) {
		t.Fatalf("expected hasLiveKueueWorkloadEvictedForPod=true for upstream pod-<pgName>-<5hex> Workload")
	}

	// 2. Custom-CRD 403 Forbidden + non-Kueue DisruptionTarget (kubectl drain / PriorityClass preemption)
	//    MUST classify as Migrating (rootFound=true, rootSuspended=false, disownPod=true)!
	customGVR := schema.GroupVersionResource{Group: "training.example.com", Version: "v1", Resource: "customruns"}
	drainPod := &corev1.Pod{
		ObjectMeta: metav1.ObjectMeta{
			Name:              "custom-drain-0",
			Namespace:         "ml",
			UID:               "uid-custom-drain-0",
			DeletionTimestamp: &delTS,
			Labels:            map[string]string{workload.LabelEnabled: "true"},
			Annotations:       map[string]string{workload.AnnotationWorkloadKey: "custom-drain"},
			OwnerReferences: []metav1.OwnerReference{{
				APIVersion: "training.example.com/v1",
				Kind:       "CustomRun",
				Name:       "run-drain",
				UID:        "uid-run-drain",
				Controller: &isTrue,
			}},
		},
		Spec: corev1.PodSpec{NodeName: "gpu-node-1", Containers: []corev1.Container{{Name: "trainer"}}},
		Status: corev1.PodStatus{
			Phase:      corev1.PodRunning,
			Conditions: []corev1.PodCondition{{Type: corev1.DisruptionTarget, Status: corev1.ConditionTrue, Reason: "DeletionByTaintManager"}},
		},
	}
	dyn403 := dynamicfake.NewSimpleDynamicClientWithCustomListKinds(runtime.NewScheme(), map[schema.GroupVersionResource]string{
		hibernautGVR:            "HibernautList",
		kueueWorkloadV1Beta2GVR: "WorkloadList",
		kueueWorkloadGVR:        "WorkloadList",
		customGVR:               "CustomRunList",
	})
	dyn403.PrependReactor("get", "customruns", func(action k8stesting.Action) (bool, runtime.Object, error) {
		return true, nil, apierrors.NewForbidden(schema.GroupResource{Group: "training.example.com", Resource: "customruns"}, "run-drain", errors.New("forbidden"))
	})
	agent403Drain := &HibernautAgent{
		nodeName:  "gpu-node-1",
		clientset: k8sfake.NewSimpleClientset(healthyNode, drainPod),
		dynClient: dyn403,
		log:       logr.Discard(),
	}
	gotDrain := agent403Drain.classifyCaptureIntent(ctx, drainPod, "prestop")
	if !gotDrain.shouldCapture || gotDrain.isKueueSuspend || gotDrain.postPhase != "Migrating" || !gotDrain.disownPod {
		t.Fatalf("expected custom-CRD 403 + non-Kueue DisruptionTarget to classify as Migrating with disownPod=true, got %+v", gotDrain)
	}
}

func TestResolvePendingRestoreNMinusOneFallbackAndPostRestoreExitUnlatch(t *testing.T) {
	ctx := context.Background()

	// 1. resolvePendingRestoreInfo must prefer restoreTargetSnapshotID (N-1) BEFORE checking exhaustedSnapshotID == lastSnap!
	snapN := "abcd-snap-n-100"
	snapPrev := "ef01-snap-prev-90"
	pendingPod := &corev1.Pod{
		ObjectMeta: metav1.ObjectMeta{
			Name:        "pending-fb-pod",
			Namespace:   "default",
			UID:         "uid-pending-fb",
			Labels:      map[string]string{workload.LabelEnabled: "true"},
			Annotations: map[string]string{workload.AnnotationWorkloadKey: "pending-fb", annRestoreFrom: "pending:" + snapN},
		},
		Spec: corev1.PodSpec{Containers: []corev1.Container{{Name: "trainer"}}},
	}
	target, _ := workload.ResolvePodTarget(pendingPod)
	smFB := &unstructured.Unstructured{
		Object: map[string]interface{}{
			"apiVersion": "hibernaut.gke.io/v1alpha1",
			"kind":       "Hibernaut",
			"metadata":   map[string]interface{}{"name": target.HibernautName, "namespace": "default"},
			"spec":       map[string]interface{}{"workloadKind": workload.KindPod, "logicalKey": target.LogicalKey},
			"status": map[string]interface{}{
				"phase":                   "Migrating",
				"lastSnapshotID":          snapN,
				"snapshotBucket":          "bkt-main",
				"previousSnapshotID":      snapPrev,
				"previousSnapshotBucket":  "bkt-main",
				"restoreTargetSnapshotID": snapPrev,
				"exhaustedSnapshotID":     snapN,
			},
		},
	}
	dynFB := dynamicfake.NewSimpleDynamicClientWithCustomListKinds(runtime.NewScheme(), map[schema.GroupVersionResource]string{
		hibernautGVR: "HibernautList",
	}, smFB)
	gcsCli, _ := newFakeAgentGCS(t, "bkt-main", "hibernaut")
	gcsCli.RequireSignedManifests = false
	seedAgentCommittedSnapshot(t, gcsCli, "default", snapPrev, "trainer", 1024)
	agentFB := &HibernautAgent{
		cfg:         &types.AgentConfig{NodeName: "node-1"},
		dynClient:   dynFB,
		gcsClient:   gcsCli,
		localBucket: "bkt-main",
		log:         logr.Discard(),
	}
	resolvedID, resolvedBkt, _, _, ready, coldFB := agentFB.resolvePendingRestoreInfo(ctx, pendingPod, "pending:"+snapN)
	if !ready || coldFB || resolvedID != snapPrev || resolvedBkt != "bkt-main" {
		t.Fatalf("resolvePendingRestoreInfo N->N-1 fallback = (id=%q, bkt=%q, ready=%v, coldFB=%v), want (%q, bkt-main, true, false)",
			resolvedID, resolvedBkt, ready, coldFB, snapPrev)
	}

	// When restoreTargetSnapshotID is empty and exhaustedSnapshotID == lastSnap, shouldColdFallback MUST be true.
	_ = unstructured.SetNestedField(smFB.Object, "", "status", "restoreTargetSnapshotID")
	_, _ = dynFB.Resource(hibernautGVR).Namespace("default").UpdateStatus(ctx, smFB, metav1.UpdateOptions{})
	if _, _, _, _, ready2, coldFB2 := agentFB.resolvePendingRestoreInfo(ctx, pendingPod, "pending:"+snapN); !ready2 || !coldFB2 {
		t.Fatalf("expected shouldColdFallback=true when restoreTarget is empty and lastSnap is exhausted, got ready=%v coldFB=%v", ready2, coldFB2)
	}

	// 2. HibernautAgent.isAllowedBucket fails closed when allowedBuckets() is empty, and resolveAgentSnapshotCreatedAt
	//    checks GCS_ALLOWED_BUCKETS / S3_ALLOWED_BUCKETS when snapBucket == "".
	emptyAgent := &HibernautAgent{log: logr.Discard()}
	if emptyAgent.isAllowedBucket("any-bucket") {
		t.Fatalf("expected isAllowedBucket to fail closed (false) when allowedBuckets() is empty")
	}
	peerSnap := "0123-snap-peer-50"
	seedAgentCommittedSnapshot(t, gcsCli.WithBucket("peer-allowed-bkt"), "default", peerSnap, "trainer", 1024)
	t.Setenv("S3_ALLOWED_BUCKETS", "peer-allowed-bkt")
	gotCreated := agentFB.resolveAgentSnapshotCreatedAt(ctx, pendingPod, nil, peerSnap, "", "trainer")
	if gotCreated.IsZero() {
		t.Fatalf("resolveAgentSnapshotCreatedAt across S3_ALLOWED_BUCKETS returned zero time")
	}

	// 3. Controllerless KindPod (RestartPolicy: OnFailure) post-restore container exits:
	//    - deduplicates exitedRestoredPods by (pod.UID, containerID) rather than latching pod.UID forever
	//    - clears restore-complete sentinel, clears hibernaut.gke.io/restored, and unlatches restoredPods[uid]
	//    - reaches prepareControllerlessInPlaceColdRestart on exit #3!
	tmpDir := t.TempDir()
	origPodsDir := hostKubeletPodsDir
	origAltPodsDir := altHostKubeletPodsDir
	origBackoff := restoreBackoffSleepFn
	origSentinelFn := writeControlSentinelFn
	hostKubeletPodsDir = tmpDir
	altHostKubeletPodsDir = ""
	restoreBackoffSleepFn = func(context.Context, time.Duration) error { return nil }
	writeControlSentinelFn = func(int, string, []byte) error { return nil }
	t.Cleanup(func() {
		hostKubeletPodsDir = origPodsDir
		altHostKubeletPodsDir = origAltPodsDir
		restoreBackoffSleepFn = origBackoff
		writeControlSentinelFn = origSentinelFn
	})

	t0 := time.Now().UTC().Add(-5 * time.Minute)
	clessPod := &corev1.Pod{
		ObjectMeta: metav1.ObjectMeta{
			Name:      "cless-onfailure",
			Namespace: "default",
			UID:       "uid-cless-onfailure",
			Labels:    map[string]string{workload.LabelEnabled: "true"},
			Annotations: map[string]string{
				workload.AnnotationWorkloadKey:    "cless-onfailure",
				annRestoreFrom:                    snapPrev,
				annRestoreDone:                    "true",
				workload.AnnotationRestoredAt:     t0.Format(time.RFC3339Nano),
				workload.AnnotationFallbackPolicy: workload.FallbackColdRestart,
				podcontract.CuInterposeAnnotation: "enabled",
			},
		},
		Spec: corev1.PodSpec{
			RestartPolicy: corev1.RestartPolicyOnFailure,
			Containers:    []corev1.Container{{Name: "trainer", Command: []string{"python", "train.py"}}},
		},
		Status: corev1.PodStatus{
			Phase: corev1.PodRunning,
			ContainerStatuses: []corev1.ContainerStatus{{
				Name:         "trainer",
				RestartCount: 1,
				LastTerminationState: corev1.ContainerState{
					Terminated: &corev1.ContainerStateTerminated{
						ContainerID: "containerd://ctr-exit-1",
						ExitCode:    1,
						Reason:      "Error",
						FinishedAt:  metav1.NewTime(t0.Add(2 * time.Minute)),
					},
				},
			}},
		},
	}
	clessTarget, _ := workload.ResolvePodTarget(clessPod)
	ctrlDir := filepath.Join(tmpDir, string(clessPod.UID), "volumes/kubernetes.io~empty-dir", podcontract.SnapshotControlVolumeName)
	_ = os.MkdirAll(ctrlDir, 0o755)
	completeSentinel := filepath.Join(ctrlDir, podcontract.RestoreCompleteFile)
	_ = os.WriteFile(completeSentinel, []byte("ok\n"), 0o644)

	smCless := &unstructured.Unstructured{
		Object: map[string]interface{}{
			"apiVersion": "hibernaut.gke.io/v1alpha1",
			"kind":       "Hibernaut",
			"metadata":   map[string]interface{}{"name": clessTarget.HibernautName, "namespace": "default"},
			"spec":       map[string]interface{}{"workloadKind": workload.KindPod, "logicalKey": clessTarget.LogicalKey},
			"status":     map[string]interface{}{"phase": "Resumed", "lastSnapshotID": snapPrev, "snapshotBucket": "bkt-main"},
		},
	}
	k8sCless := k8sfake.NewSimpleClientset(clessPod)
	dynCless := dynamicfake.NewSimpleDynamicClientWithCustomListKinds(runtime.NewScheme(), map[schema.GroupVersionResource]string{
		hibernautGVR: "HibernautList",
	}, smCless)
	mounterCless := &fakeTestRestoreMounter{}
	agentCless := &HibernautAgent{
		cfg:                &types.AgentConfig{NodeName: "node-1"},
		nodeName:           "node-1",
		clientset:          k8sCless,
		dynClient:          dynCless,
		gcsClient:          gcsCli,
		localBucket:        "bkt-main",
		rt:                 &fakeTestRuntime{pid: 99999999, nextCID: "containerd://ctr-run-2"},
		mounter:            mounterCless,
		restoredPods:       map[string]bool{string(clessPod.UID): true},
		resumedAt:          map[string]time.Time{string(clessPod.UID): t0},
		exitedRestoredPods: make(map[string]bool),
		log:                logr.Discard(),
	}

	// Exit #1 (containerd://ctr-exit-1) -> unlinks restore-complete, clears hibernaut.gke.io/restored, unlatches restoredPods!
	agentCless.handleRestoredPodContainerExit(ctx, clessPod.DeepCopy(), snapPrev, 1, "Error", false)
	if _, err := os.Stat(completeSentinel); !os.IsNotExist(err) {
		t.Fatalf("expected restore-complete sentinel unlinked after OnFailure container exit #1, err=%v", err)
	}
	agentCless.mu.Lock()
	stillLatched := agentCless.restoredPods[string(clessPod.UID)]
	agentCless.mu.Unlock()
	if stillLatched {
		t.Fatalf("expected restoredPods[uid] unlatched after OnFailure container exit #1")
	}
	patchedPod, _ := k8sCless.CoreV1().Pods("default").Get(ctx, clessPod.Name, metav1.GetOptions{})
	if patchedPod.Annotations[annRestoreDone] != "" {
		t.Fatalf("expected %s cleared on Pod after OnFailure container exit #1, got %q", annRestoreDone, patchedPod.Annotations[annRestoreDone])
	}

	// Simulate warm restore of container #2 (RestoredAt > container #1 FinishedAt): healthy running container #2 must NOT falsely report exited!
	reRestoredTS := t0.Add(3 * time.Minute)
	patchedPod.Annotations[annRestoreDone] = "true"
	patchedPod.Annotations[workload.AnnotationRestoredAt] = reRestoredTS.Format(time.RFC3339Nano)
	if exited, _, _ := hasRestoredContainerExitedInPlaceOrVerified(patchedPod, true); exited {
		t.Fatalf("healthy re-restored container #2 falsely treated as exited due to prior RestartCount=1")
	}

	// Exit #2 (containerd://ctr-exit-2) and Exit #3 (containerd://ctr-exit-3) on the SAME Pod UID:
	// must NOT be ignored by exitedRestoredPods and must trigger prepareControllerlessInPlaceColdRestart on exit #3!
	agentCless.mu.Lock()
	agentCless.resumedAt[string(clessPod.UID)] = t0
	agentCless.mu.Unlock()
	exit2Pod := patchedPod.DeepCopy()
	exit2Pod.Status.ContainerStatuses[0].RestartCount = 2
	exit2Pod.Status.ContainerStatuses[0].LastTerminationState.Terminated = &corev1.ContainerStateTerminated{
		ContainerID: "containerd://ctr-exit-2",
		ExitCode:    1,
		FinishedAt:  metav1.NewTime(reRestoredTS.Add(90 * time.Second)),
	}
	agentCless.handleRestoredPodContainerExit(ctx, exit2Pod, snapPrev, 1, "Error", false)

	agentCless.mu.Lock()
	agentCless.resumedAt[string(clessPod.UID)] = t0
	agentCless.mu.Unlock()
	exit3Pod := exit2Pod.DeepCopy()
	exit3Pod.Status.ContainerStatuses[0].RestartCount = 3
	exit3Pod.Status.ContainerStatuses[0].LastTerminationState.Terminated = &corev1.ContainerStateTerminated{
		ContainerID: "containerd://ctr-exit-3",
		ExitCode:    1,
		FinishedAt:  metav1.NewTime(reRestoredTS.Add(180 * time.Second)),
	}
	agentCless.handleRestoredPodContainerExit(ctx, exit3Pod, snapPrev, 1, "Error", false)
	if !mounterCless.cuInterposePIDCalled {
		t.Fatalf("expected 3rd container exit on controllerless OnFailure Pod to reach prepareControllerlessInPlaceColdRestart")
	}
	patchedAfter3, _ := k8sCless.CoreV1().Pods("default").Get(ctx, clessPod.Name, metav1.GetOptions{})
	if patchedAfter3.Annotations["hibernaut.gke.io/cold-restarted"] != "true" {
		t.Fatalf("expected cold-restarted=true after 3rd exit ColdRestart, got %v", patchedAfter3.Annotations)
	}
	smAfter3, _ := dynCless.Resource(hibernautGVR).Namespace("default").Get(ctx, clessTarget.HibernautName, metav1.GetOptions{})
	if gotPhase, _, _ := unstructured.NestedString(smAfter3.Object, "status", "phase"); gotPhase != "Running (ColdRestart)" {
		t.Fatalf("expected phase=Running (ColdRestart) after 3rd exit, got %q", gotPhase)
	}
}

func TestControllerlessExitIdentitySentinelAndParity(t *testing.T) {
	ctx := context.Background()

	tmpDir := t.TempDir()
	origPodsDir := hostKubeletPodsDir
	origAltPodsDir := altHostKubeletPodsDir
	origBackoff := restoreBackoffSleepFn
	origSentinelFn := writeControlSentinelFn
	origClearDelay := clearRestoreDoneRetryDelay
	origPollTimeout := restoreContainerPollTimeout
	origPollInterval := restoreContainerPollInterval
	hostKubeletPodsDir = tmpDir
	altHostKubeletPodsDir = ""
	restoreBackoffSleepFn = func(context.Context, time.Duration) error { return nil }
	clearRestoreDoneRetryDelay = time.Millisecond
	restoreContainerPollTimeout = 40 * time.Millisecond
	restoreContainerPollInterval = 5 * time.Millisecond
	t.Cleanup(func() {
		hostKubeletPodsDir = origPodsDir
		altHostKubeletPodsDir = origAltPodsDir
		restoreBackoffSleepFn = origBackoff
		writeControlSentinelFn = origSentinelFn
		clearRestoreDoneRetryDelay = origClearDelay
		restoreContainerPollTimeout = origPollTimeout
		restoreContainerPollInterval = origPollInterval
	})

	// 3A: clearPodRestoreDoneForRetry must NOT leak unlatchRestorePods[uid] when activeRestores[uid] is false,
	// and restorePodOnce must clear stale unlatchRestorePods[uid] on entry.
	t.Run("3A_unlatchRestorePods_no_leak_and_clear_on_restore_entry", func(t *testing.T) {
		pod := &corev1.Pod{
			ObjectMeta: metav1.ObjectMeta{
				Name:      "pod-3a",
				Namespace: "default",
				UID:       "uid-pod-3a",
				Annotations: map[string]string{
					annRestoreDone:                       "true",
					workload.AnnotationRestoredAt:        time.Now().UTC().Format(time.RFC3339Nano),
					workload.AnnotationRestoredContainer: "rc=0;cid=ctr-1",
				},
			},
			Spec: corev1.PodSpec{Containers: []corev1.Container{{Name: "trainer"}}},
		}
		k8s := k8sfake.NewSimpleClientset(pod)
		agent := &HibernautAgent{
			clientset:          k8s,
			restoredPods:       map[string]bool{string(pod.UID): true},
			activeRestores:     map[string]bool{},
			unlatchRestorePods: map[string]bool{},
			restoredContainers: map[string]restoredContainerIdentity{string(pod.UID): {ContainerID: "ctr-1"}},
			log:                logr.Discard(),
		}
		if err := agent.clearPodRestoreDoneForRetry(ctx, pod, "", "trainer"); err != nil {
			t.Fatalf("clearPodRestoreDoneForRetry: %v", err)
		}
		if agent.unlatchRestorePods[string(pod.UID)] {
			t.Fatalf("clearPodRestoreDoneForRetry leaked unlatchRestorePods[%s]=true while activeRestores was false", pod.UID)
		}
		// When activeRestores[uid] IS true, clearPodRestoreDoneForRetry MUST set unlatchRestorePods[uid] = true.
		agent.activeRestores[string(pod.UID)] = true
		if err := agent.clearPodRestoreDoneForRetry(ctx, pod, "", "trainer"); err != nil {
			t.Fatalf("clearPodRestoreDoneForRetry(active): %v", err)
		}
		if !agent.unlatchRestorePods[string(pod.UID)] {
			t.Fatalf("expected unlatchRestorePods[%s]=true when activeRestores is true", pod.UID)
		}

		// Stale unlatchRestorePods[uid]=true must be cleared on restorePodOnce entry so restorePodOnce latches properly.
		podEntry := &corev1.Pod{
			ObjectMeta: metav1.ObjectMeta{
				Name:      "pod-3a-entry",
				Namespace: "default",
				UID:       "uid-pod-3a-entry",
				Labels:    map[string]string{workload.LabelEnabled: "true"},
				Annotations: map[string]string{
					workload.AnnotationWorkloadKey: "k-3a-entry",
					annRestoreFrom:                 "abcd-snap-3a",
					annEntrypointContainer:         "true",
				},
			},
			Spec: corev1.PodSpec{Containers: []corev1.Container{{Name: "trainer"}}},
		}
		tEntry, _ := workload.ResolvePodTarget(podEntry)
		smEntry := &unstructured.Unstructured{
			Object: map[string]interface{}{
				"apiVersion": "hibernaut.gke.io/v1alpha1",
				"kind":       "Hibernaut",
				"metadata":   map[string]interface{}{"name": tEntry.HibernautName, "namespace": "default"},
				"spec":       map[string]interface{}{"workloadKind": workload.KindPod, "logicalKey": tEntry.LogicalKey},
				"status":     map[string]interface{}{"phase": "Migrating (ColdRestart)", "lastSnapshotID": "abcd-snap-3a"},
			},
		}
		ctrlDir := filepath.Join(tmpDir, string(podEntry.UID), "volumes/kubernetes.io~empty-dir", podcontract.SnapshotControlVolumeName)
		_ = os.MkdirAll(ctrlDir, 0o755)
		writeControlSentinelFn = func(_ int, filename string, content []byte) error {
			return os.WriteFile(filepath.Join(ctrlDir, filename), content, 0o644)
		}
		dynEntry := dynamicfake.NewSimpleDynamicClientWithCustomListKinds(runtime.NewScheme(), map[schema.GroupVersionResource]string{
			hibernautGVR: "HibernautList",
		}, smEntry)
		k8sEntry := k8sfake.NewSimpleClientset(podEntry)
		agentEntry := &HibernautAgent{
			cfg:                &types.AgentConfig{NodeName: "node-1"},
			nodeName:           "node-1",
			clientset:          k8sEntry,
			dynClient:          dynEntry,
			rt:                 &fakeTestRuntime{pid: 4242, nextCID: "containerd://ctr-3a-2"},
			restoredPods:       map[string]bool{},
			activeRestores:     map[string]bool{},
			unlatchRestorePods: map[string]bool{string(podEntry.UID): true},
			log:                logr.Discard(),
		}
		agentEntry.restorePodOnce(ctx, podEntry, "abcd-snap-3a")
		if agentEntry.unlatchRestorePods[string(podEntry.UID)] {
			t.Fatalf("expected stale unlatchRestorePods cleared on restorePodOnce entry")
		}
		if !agentEntry.restoredPods[string(podEntry.UID)] {
			t.Fatalf("expected restorePodOnce to latch restoredPods[uid]=true after clearing stale unlatchRestorePods")
		}
	})

	// 3B: clearPodRestoreDoneForRetry retries transient failures and rolls back exitedRestoredPods on persistent failure.
	t.Run("3B_clearPodRestoreDoneForRetry_retries_and_rolls_back_on_failure", func(t *testing.T) {
		snap := "abcd-snap-3b"
		t0 := time.Now().UTC().Add(-5 * time.Minute)
		pod := &corev1.Pod{
			ObjectMeta: metav1.ObjectMeta{
				Name:      "pod-3b",
				Namespace: "default",
				UID:       "uid-pod-3b",
				Labels:    map[string]string{workload.LabelEnabled: "true"},
				Annotations: map[string]string{
					workload.AnnotationWorkloadKey: "k-3b",
					annRestoreFrom:                 snap,
					annRestoreDone:                 "true",
					workload.AnnotationRestoredAt:  t0.Format(time.RFC3339Nano),
				},
			},
			Spec: corev1.PodSpec{
				RestartPolicy: corev1.RestartPolicyOnFailure,
				Containers:    []corev1.Container{{Name: "trainer", Command: []string{"python", "train.py"}}},
			},
			Status: corev1.PodStatus{
				Phase: corev1.PodRunning,
				ContainerStatuses: []corev1.ContainerStatus{{
					Name:         "trainer",
					RestartCount: 1,
					LastTerminationState: corev1.ContainerState{
						Terminated: &corev1.ContainerStateTerminated{
							ContainerID: "containerd://ctr-3b-1",
							ExitCode:    1,
							Reason:      "Error",
							FinishedAt:  metav1.NewTime(t0.Add(2 * time.Minute)),
						},
					},
				}},
			},
		}
		var patchAttempts atomic.Int32
		var failCount atomic.Int32
		failCount.Store(2) // First 2 attempts fail, 3rd succeeds!
		k8s := k8sfake.NewSimpleClientset(pod)
		k8s.PrependReactor("patch", "pods", func(action k8stesting.Action) (bool, runtime.Object, error) {
			n := patchAttempts.Add(1)
			if n <= failCount.Load() {
				return true, nil, apierrors.NewInternalError(errors.New("transient apiserver 500"))
			}
			return false, nil, nil
		})
		agent := &HibernautAgent{
			clientset:          k8s,
			restoredPods:       map[string]bool{string(pod.UID): true},
			exitedRestoredPods: map[string]bool{},
			log:                logr.Discard(),
		}
		if err := agent.clearPodRestoreDoneForRetry(ctx, pod.DeepCopy(), "", "trainer"); err != nil {
			t.Fatalf("expected transient failure to succeed on retry #3, got %v", err)
		}
		if patchAttempts.Load() != 3 {
			t.Fatalf("expected 3 patch attempts (2 transient + 1 success), got %d", patchAttempts.Load())
		}

		// Now simulate persistent failure (all 4 retries fail) during handleRestoredPodContainerExit:
		// MUST roll back exitedRestoredPods[exitKey] so next reconcile can retry instead of wedging!
		patchAttempts.Store(0)
		failCount.Store(100)
		target3b, _ := workload.ResolvePodTarget(pod)
		sm3b := &unstructured.Unstructured{
			Object: map[string]interface{}{
				"apiVersion": "hibernaut.gke.io/v1alpha1",
				"kind":       "Hibernaut",
				"metadata":   map[string]interface{}{"name": target3b.HibernautName, "namespace": "default"},
				"spec":       map[string]interface{}{"workloadKind": workload.KindPod, "logicalKey": target3b.LogicalKey},
				"status":     map[string]interface{}{"phase": "Resumed", "lastSnapshotID": snap},
			},
		}
		dyn3b := dynamicfake.NewSimpleDynamicClientWithCustomListKinds(runtime.NewScheme(), map[schema.GroupVersionResource]string{
			hibernautGVR: "HibernautList",
		}, sm3b)
		agentFail := &HibernautAgent{
			cfg:                &types.AgentConfig{NodeName: "node-1"},
			nodeName:           "node-1",
			clientset:          k8s,
			dynClient:          dyn3b,
			restoredPods:       map[string]bool{string(pod.UID): true},
			resumedAt:          map[string]time.Time{string(pod.UID): t0},
			exitedRestoredPods: map[string]bool{},
			snapshotExitCounts: map[string]int64{},
			log:                logr.Discard(),
		}
		exitKey := restoredPodExitKey(pod)
		agentFail.handleRestoredPodContainerExit(ctx, pod.DeepCopy(), snap, 1, "Error", false)
		if agentFail.exitedRestoredPods[exitKey] {
			t.Fatalf("expected exitedRestoredPods[%q] rolled back when clearPodRestoreDoneForRetry failed", exitKey)
		}
		if patchAttempts.Load() != 4 {
			t.Fatalf("expected 4 bounded retry attempts on persistent failure, got %d", patchAttempts.Load())
		}
	})

	// 3C & 3E: Target-container-only (sidecar crash ignored) + identity-based exit detection (same-second crash & clock skew safe).
	t.Run("3C_and_3E_target_container_only_and_identity_based_exit_detection", func(t *testing.T) {
		restoredAt := time.Date(2026, 11, 27, 15, 0, 10, 0, time.UTC)
		// (i) Sidecar crash (Spec.Containers[1]) MUST be ignored by both hasRestoredContainerExited and restoredPodExitKey!
		podWithSidecar := &corev1.Pod{
			ObjectMeta: metav1.ObjectMeta{
				Name: "pod-sidecar",
				UID:  "uid-pod-sidecar",
				Annotations: map[string]string{
					annRestoreFrom:                       "abcd-snap-3c",
					annRestoreDone:                       "true",
					workload.AnnotationRestoredAt:        restoredAt.Format(time.RFC3339Nano),
					workload.AnnotationRestoredContainer: "rc=0;cid=ctr-trainer-0",
				},
			},
			Spec: corev1.PodSpec{
				Containers: []corev1.Container{
					{Name: "trainer"},
					{Name: "metrics-sidecar"},
				},
			},
			Status: corev1.PodStatus{
				Phase: corev1.PodRunning,
				ContainerStatuses: []corev1.ContainerStatus{
					{
						Name:         "metrics-sidecar",
						ContainerID:  "containerd://ctr-sidecar-3",
						RestartCount: 3,
						State: corev1.ContainerState{
							Terminated: &corev1.ContainerStateTerminated{ContainerID: "containerd://ctr-sidecar-3", ExitCode: 137, Reason: "OOMKilled"},
						},
					},
					{
						Name:         "trainer",
						ContainerID:  "containerd://ctr-trainer-0",
						RestartCount: 0,
						State:        corev1.ContainerState{Running: &corev1.ContainerStateRunning{}},
					},
				},
			},
		}
		agentID := &HibernautAgent{restoredContainers: map[string]restoredContainerIdentity{}, log: logr.Discard()}
		if exited, _, _ := agentID.hasRestoredContainerExited(podWithSidecar, true); exited {
			t.Fatalf("sidecar crash falsely detected as restored target container exit!")
		}
		keyBefore := restoredPodExitKey(podWithSidecar)
		podWithSidecar.Status.ContainerStatuses[0].RestartCount = 9
		podWithSidecar.Status.ContainerStatuses[0].ContainerID = "containerd://ctr-sidecar-9"
		keyAfter := restoredPodExitKey(podWithSidecar)
		if keyBefore != keyAfter || strings.Contains(keyBefore, "ctr-sidecar") {
			t.Fatalf("restoredPodExitKey polluted by sidecar status: before=%q after=%q", keyBefore, keyAfter)
		}

		// (ii) Same-second crash AND >= 1s backward kubelet clock skew on restored container #2 MUST be detected!
		crashedSameSec := podWithSidecar.DeepCopy()
		crashedSameSec.Annotations[workload.AnnotationRestoredContainer] = "rc=1;cid=ctr-trainer-2"
		crashedSameSec.Status.ContainerStatuses[1] = corev1.ContainerStatus{
			Name:         "trainer",
			ContainerID:  "containerd://ctr-trainer-3",
			RestartCount: 2,
			State:        corev1.ContainerState{Waiting: &corev1.ContainerStateWaiting{Reason: "CrashLoopBackOff"}},
			LastTerminationState: corev1.ContainerState{
				Terminated: &corev1.ContainerStateTerminated{
					ContainerID: "containerd://ctr-trainer-2",
					ExitCode:    1,
					Reason:      "Error",
					// 2 seconds BEFORE restoredAt (simulating backward cross-node kubelet clock skew!)
					FinishedAt: metav1.NewTime(restoredAt.Add(-2 * time.Second)),
				},
			},
		}
		if exited, code, _ := agentID.hasRestoredContainerExited(crashedSameSec, true); !exited || code != 1 {
			t.Fatalf("identity-based exit detection missed crashed container #2 with backward clock skew: exited=%v code=%d", exited, code)
		}

		// (iii) Healthy container #2 with prior container #1 in LastTerminationState MUST NOT false-positive
		// even when FinishedAt > restoredAt (forward clock skew)!
		healthyCtr2 := podWithSidecar.DeepCopy()
		healthyCtr2.Annotations[workload.AnnotationRestoredContainer] = "rc=1;cid=ctr-trainer-2"
		healthyCtr2.Status.ContainerStatuses[1] = corev1.ContainerStatus{
			Name:         "trainer",
			ContainerID:  "containerd://ctr-trainer-2",
			RestartCount: 1,
			State:        corev1.ContainerState{Running: &corev1.ContainerStateRunning{}},
			LastTerminationState: corev1.ContainerState{
				Terminated: &corev1.ContainerStateTerminated{
					ContainerID: "containerd://ctr-trainer-1",
					ExitCode:    1,
					Reason:      "Error",
					// 5 seconds AFTER restoredAt (forward clock skew!)
					FinishedAt: metav1.NewTime(restoredAt.Add(5 * time.Second)),
				},
			},
		}
		if exited, _, _ := agentID.hasRestoredContainerExited(healthyCtr2, true); exited {
			t.Fatalf("healthy container #2 falsely reported exited due to container #1 LastTerminationState under forward clock skew")
		}

		// (iv) Stale Pod status at restore completion (kubelet still reports container #1 Terminated with rc=0
		// while CRIU restored container #2 ctr-trainer-2): neither brief stale Terminated nor subsequent
		// healthy Running (rc=1, curCID=ctr-trainer-2, lastTermCID=ctr-trainer-1) may false-positive an exit,
		// while ctr-trainer-2 crashing into CrashLoopBackOff (curCID="", lastTermCID=ctr-trainer-2) MUST be detected!
		stalePodAtRestore := podWithSidecar.DeepCopy()
		stalePodAtRestore.UID = "uid-pod-stale-ctr2"
		delete(stalePodAtRestore.Annotations, workload.AnnotationRestoredContainer)
		stalePodAtRestore.Status.ContainerStatuses[1] = corev1.ContainerStatus{
			Name:         "trainer",
			ContainerID:  "containerd://ctr-trainer-1",
			RestartCount: 0,
			State: corev1.ContainerState{
				Terminated: &corev1.ContainerStateTerminated{
					ContainerID: "containerd://ctr-trainer-1",
					ExitCode:    1,
					Reason:      "Error",
				},
			},
		}
		agentID.recordRestoredContainerIdentity(stalePodAtRestore, "containerd://ctr-trainer-2")
		// Stale Terminated status for ctr-trainer-1 right after ctr-trainer-2 restored must NOT false-positive.
		if exited, _, _ := agentID.hasRestoredContainerExited(stalePodAtRestore, true); exited {
			t.Fatalf("stale prior container #1 State.Terminated falsely reported as container #2 exit")
		}
		// Intermediate kubelet status (ContainerCreating with empty curCID, RestartCount=1, LastTerminationState=ctr-trainer-1)
		// before ctr-trainer-2 publishes Running MUST NOT false-positive thanks to omitted stale rc and captured last=ctr-trainer-1!
		waitingCtr2BeforeSync := stalePodAtRestore.DeepCopy()
		waitingCtr2BeforeSync.Status.ContainerStatuses[1] = corev1.ContainerStatus{
			Name:         "trainer",
			ContainerID:  "",
			RestartCount: 1,
			State:        corev1.ContainerState{Waiting: &corev1.ContainerStateWaiting{Reason: "ContainerCreating"}},
			LastTerminationState: corev1.ContainerState{
				Terminated: &corev1.ContainerStateTerminated{
					ContainerID: "containerd://ctr-trainer-1",
					ExitCode:    1,
					Reason:      "Error",
				},
			},
		}
		if exited, _, _ := agentID.hasRestoredContainerExited(waitingCtr2BeforeSync, true); exited {
			t.Fatalf("intermediate kubelet status (rc=1, curCID=\"\", last=ctr-trainer-1) falsely reported ctr-trainer-2 exited")
		}
		// Once kubelet publishes Running ctr-trainer-2 with RestartCount=1 (even if annotation had stale rc=0):
		runningCtr2AfterSync := stalePodAtRestore.DeepCopy()
		runningCtr2AfterSync.Annotations[workload.AnnotationRestoredContainer] = workload.FormatRestoredContainerIdentity(stalePodAtRestore, "containerd://ctr-trainer-2")
		runningCtr2AfterSync.Status.ContainerStatuses[1] = corev1.ContainerStatus{
			Name:         "trainer",
			ContainerID:  "containerd://ctr-trainer-2",
			RestartCount: 1,
			State:        corev1.ContainerState{Running: &corev1.ContainerStateRunning{}},
			LastTerminationState: corev1.ContainerState{
				Terminated: &corev1.ContainerStateTerminated{
					ContainerID: "containerd://ctr-trainer-1",
					ExitCode:    1,
					Reason:      "Error",
				},
			},
		}
		if exited, _, _ := agentID.hasRestoredContainerExited(runningCtr2AfterSync, true); exited {
			t.Fatalf("healthy running container #2 (rc=1, cid=ctr-trainer-2) falsely reported exited when recorded from stale Pod status (rc=0)")
		}
		// Even after agent restart (in-memory map empty), annotation-only check MUST agree!
		agentRestarted := &HibernautAgent{restoredContainers: map[string]restoredContainerIdentity{}, log: logr.Discard()}
		if exited, _, _ := agentRestarted.hasRestoredContainerExited(runningCtr2AfterSync, true); exited {
			t.Fatalf("after agent restart, healthy running container #2 falsely reported exited via annotation %q", runningCtr2AfterSync.Annotations[workload.AnnotationRestoredContainer])
		}
		// Even if an older/stale annotation recorded rc=0 alongside cid=ctr-trainer-2 (without last=),
		// curCID == id.ContainerID MUST take precedence over RestartCount > id.RestartCount!
		staleRCAnnPod := runningCtr2AfterSync.DeepCopy()
		staleRCAnnPod.Annotations[workload.AnnotationRestoredContainer] = "rc=0;cid=ctr-trainer-2"
		if exited, _, _ := agentRestarted.hasRestoredContainerExited(staleRCAnnPod, true); exited {
			t.Fatalf("healthy running container #2 (curCID==id.ContainerID) falsely reported exited when annotation carried stale rc=0")
		}
		// Now ctr-trainer-2 itself crashes into CrashLoopBackOff with empty curCID and lastTermCID=ctr-trainer-2:
		crashedCtr2 := runningCtr2AfterSync.DeepCopy()
		crashedCtr2.Status.ContainerStatuses[1] = corev1.ContainerStatus{
			Name:         "trainer",
			ContainerID:  "",
			RestartCount: 1,
			State:        corev1.ContainerState{Waiting: &corev1.ContainerStateWaiting{Reason: "CrashLoopBackOff"}},
			LastTerminationState: corev1.ContainerState{
				Terminated: &corev1.ContainerStateTerminated{
					ContainerID: "containerd://ctr-trainer-2",
					ExitCode:    137,
					Reason:      "OOMKilled",
				},
			},
		}
		if exited, code, _ := agentRestarted.hasRestoredContainerExited(crashedCtr2, true); !exited || code != 137 {
			t.Fatalf("expected CrashLoopBackOff exit on ctr-trainer-2 detected via lastTermCID, got exited=%v code=%d", exited, code)
		}
	})

	// 3D: ENTRYPOINT-only post-restore crash writes .restore-failed; CrashLoopBackOff >45s timeout clears annRestoreDone
	// so subsequent restorePodOnce executes prepareInPlaceColdRestart cleanly.
	t.Run("3D_entrypoint_only_post_restore_crash_and_coldrestart_timeout_handoff", func(t *testing.T) {
		snap := "abcd-snap-3d"
		t0 := time.Now().UTC().Add(-10 * time.Second)

		// (a) ENTRYPOINT-only controllerless post-restore crash exhaustion -> unlinks .restore-complete & writes .restore-failed!
		epPod := &corev1.Pod{
			ObjectMeta: metav1.ObjectMeta{
				Name:      "cless-ep-3d",
				Namespace: "default",
				UID:       "uid-cless-ep-3d",
				Labels:    map[string]string{workload.LabelEnabled: "true"},
				Annotations: map[string]string{
					workload.AnnotationWorkloadKey:    "k-ep-3d",
					annRestoreFrom:                    snap,
					annRestoreDone:                    "true",
					annEntrypointContainer:            "true",
					workload.AnnotationFallbackPolicy: workload.FallbackColdRestart,
					workload.AnnotationRestoredAt:     t0.Format(time.RFC3339Nano),
				},
			},
			Spec: corev1.PodSpec{
				RestartPolicy: corev1.RestartPolicyOnFailure,
				Containers:    []corev1.Container{{Name: "trainer"}},
			},
		}
		epTarget, _ := workload.ResolvePodTarget(epPod)
		epCtrlDir := filepath.Join(tmpDir, string(epPod.UID), "volumes/kubernetes.io~empty-dir", podcontract.SnapshotControlVolumeName)
		_ = os.MkdirAll(epCtrlDir, 0o755)
		epComplete := filepath.Join(epCtrlDir, podcontract.RestoreCompleteFile)
		epFailed := filepath.Join(epCtrlDir, podcontract.RestoreFailedFile)
		_ = os.WriteFile(epComplete, []byte("ok\n"), 0o644)
		writeControlSentinelFn = func(_ int, filename string, content []byte) error {
			return os.WriteFile(filepath.Join(epCtrlDir, filename), content, 0o644)
		}
		smEP := &unstructured.Unstructured{
			Object: map[string]interface{}{
				"apiVersion": "hibernaut.gke.io/v1alpha1",
				"kind":       "Hibernaut",
				"metadata":   map[string]interface{}{"name": epTarget.HibernautName, "namespace": "default"},
				"spec":       map[string]interface{}{"workloadKind": workload.KindPod, "logicalKey": epTarget.LogicalKey},
				"status": map[string]interface{}{
					"phase":           "Resumed",
					"lastSnapshotID":  snap,
					"restoreAttempts": int64(2),
				},
			},
		}
		dynEP := dynamicfake.NewSimpleDynamicClientWithCustomListKinds(runtime.NewScheme(), map[schema.GroupVersionResource]string{
			hibernautGVR: "HibernautList",
		}, smEP)
		agentEP := &HibernautAgent{
			cfg:       &types.AgentConfig{NodeName: "node-1"},
			nodeName:  "node-1",
			clientset: k8sfake.NewSimpleClientset(epPod),
			dynClient: dynEP,
			rt:        &fakeTestRuntime{pid: 7777, nextCID: "containerd://ctr-ep-1"},
			log:       logr.Discard(),
		}
		agentEP.handleRestoreAttemptFailure(ctx, epPod, "containerd://ctr-ep-1", snap, "trainer", "10s", errors.New("post-restore crash"), true, false, true)
		if _, err := os.Stat(epComplete); !os.IsNotExist(err) {
			t.Fatalf("expected ENTRYPOINT-only .restore-complete unlinked, err=%v", err)
		}
		if data, err := os.ReadFile(epFailed); err != nil || len(data) == 0 {
			t.Fatalf("expected ENTRYPOINT-only .restore-failed written on post-restore crash exhaustion, err=%v", err)
		}

		// (b) Standard controllerless pod times out in prepareControllerlessInPlaceColdRestart (CrashLoopBackOff >45s):
		// clears hibernaut.gke.io/restored so later container restart enters restorePodOnce -> Migrating (ColdRestart) -> prepareInPlaceColdRestart!
		toPod := &corev1.Pod{
			ObjectMeta: metav1.ObjectMeta{
				Name:      "cless-timeout-3d",
				Namespace: "default",
				UID:       "uid-cless-timeout-3d",
				Labels:    map[string]string{workload.LabelEnabled: "true"},
				Annotations: map[string]string{
					workload.AnnotationWorkloadKey:    "k-timeout-3d",
					annRestoreFrom:                    snap,
					annRestoreDone:                    "true",
					workload.AnnotationFallbackPolicy: workload.FallbackColdRestart,
					workload.AnnotationRestoredAt:     t0.Format(time.RFC3339Nano),
					podcontract.CuInterposeAnnotation: "enabled",
				},
			},
			Spec: corev1.PodSpec{
				RestartPolicy: corev1.RestartPolicyOnFailure,
				Containers:    []corev1.Container{{Name: "trainer", Command: []string{"python", "train.py"}}},
			},
		}
		toTarget, _ := workload.ResolvePodTarget(toPod)
		toCtrlDir := filepath.Join(tmpDir, string(toPod.UID), "volumes/kubernetes.io~empty-dir", podcontract.SnapshotControlVolumeName)
		_ = os.MkdirAll(toCtrlDir, 0o755)
		toComplete := filepath.Join(toCtrlDir, podcontract.RestoreCompleteFile)
		_ = os.WriteFile(toComplete, []byte("ok\n"), 0o644)
		writeControlSentinelFn = func(_ int, filename string, content []byte) error {
			return os.WriteFile(filepath.Join(toCtrlDir, filename), content, 0o644)
		}
		smTO := &unstructured.Unstructured{
			Object: map[string]interface{}{
				"apiVersion": "hibernaut.gke.io/v1alpha1",
				"kind":       "Hibernaut",
				"metadata":   map[string]interface{}{"name": toTarget.HibernautName, "namespace": "default"},
				"spec":       map[string]interface{}{"workloadKind": workload.KindPod, "logicalKey": toTarget.LogicalKey},
				"status": map[string]interface{}{
					"phase":           "Resumed",
					"lastSnapshotID":  snap,
					"restoreAttempts": int64(2),
				},
			},
		}
		dynTO := dynamicfake.NewSimpleDynamicClientWithCustomListKinds(runtime.NewScheme(), map[schema.GroupVersionResource]string{
			hibernautGVR: "HibernautList",
		}, smTO)
		k8sTO := k8sfake.NewSimpleClientset(toPod)
		mounterTO := &fakeTestRestoreMounter{}
		// Runtime has pid=0 during CrashLoopBackOff so prepareControllerlessInPlaceColdRestart times out!
		rtTO := &fakeTestRuntime{pid: 0, nextCID: ""}
		agentTO := &HibernautAgent{
			cfg:                &types.AgentConfig{NodeName: "node-1"},
			nodeName:           "node-1",
			clientset:          k8sTO,
			dynClient:          dynTO,
			rt:                 rtTO,
			mounter:            mounterTO,
			restoredPods:       map[string]bool{string(toPod.UID): true},
			exitedRestoredPods: map[string]bool{},
			log:                logr.Discard(),
		}
		agentTO.handleRestoreAttemptFailure(ctx, toPod, "", snap, "trainer", "10s", errors.New("post-restore crash"), true, false, true)
		patchedTO, _ := k8sTO.CoreV1().Pods("default").Get(ctx, toPod.Name, metav1.GetOptions{})
		if patchedTO.Annotations[annRestoreDone] != "" {
			t.Fatalf("expected hibernaut.gke.io/restored cleared after ColdRestart timeout, got %q", patchedTO.Annotations[annRestoreDone])
		}
		if _, err := os.Stat(toComplete); !os.IsNotExist(err) {
			t.Fatalf("expected .restore-complete unlinked during ColdRestart timeout, err=%v", err)
		}
		// Now kubelet restarts container #2 later (pid > 0): restorePodOnce sees Migrating (ColdRestart)
		// and executes prepareInPlaceColdRestart cleanly!
		rtTO.pid = 8888
		rtTO.nextCID = "containerd://ctr-to-restarted"
		agentTO.restorePodOnce(ctx, patchedTO, snap)
		if !mounterTO.cuInterposePIDCalled {
			t.Fatalf("expected delayed container restart to execute prepareInPlaceColdRestart cleanly after ColdRestart timeout handoff")
		}
		afterHandoff, _ := k8sTO.CoreV1().Pods("default").Get(ctx, toPod.Name, metav1.GetOptions{})
		if afterHandoff.Annotations["hibernaut.gke.io/cold-restarted"] != "true" {
			t.Fatalf("expected cold-restarted=true after handoff, got %v", afterHandoff.Annotations)
		}

		// (c) Pre-restore ColdRestart timeout (isPostRestoreCrash=false) MUST unlatch activeRestores[uid]
		// even if Pod annotation patch fails transiently (never latching restoredPods[uid]=true).
		prePod := toPod.DeepCopy()
		prePod.Name = "cless-prerestore-timeout"
		prePod.UID = "uid-cless-prerestore-timeout"
		delete(prePod.Annotations, annRestoreDone)
		delete(prePod.Annotations, workload.AnnotationRestoredAt)
		prePod.Annotations[workload.AnnotationWorkloadKey] = "k-prerestore-to"
		preTarget, _ := workload.ResolvePodTarget(prePod)
		smPre := &unstructured.Unstructured{
			Object: map[string]interface{}{
				"apiVersion": "hibernaut.gke.io/v1alpha1",
				"kind":       "Hibernaut",
				"metadata":   map[string]interface{}{"name": preTarget.HibernautName, "namespace": "default"},
				"spec":       map[string]interface{}{"workloadKind": workload.KindPod, "logicalKey": preTarget.LogicalKey},
				"status": map[string]interface{}{
					"phase":           "Restoring",
					"lastSnapshotID":  snap,
					"restoreAttempts": int64(2),
				},
			},
		}
		dynPre := dynamicfake.NewSimpleDynamicClientWithCustomListKinds(runtime.NewScheme(), map[schema.GroupVersionResource]string{
			hibernautGVR: "HibernautList",
		}, smPre)
		k8sPre := k8sfake.NewSimpleClientset(prePod)
		k8sPre.PrependReactor("patch", "pods", func(action k8stesting.Action) (bool, runtime.Object, error) {
			return true, nil, apierrors.NewInternalError(errors.New("simulated transient 500 on patch"))
		})
		agentPre := &HibernautAgent{
			cfg:                &types.AgentConfig{NodeName: "node-1"},
			nodeName:           "node-1",
			clientset:          k8sPre,
			dynClient:          dynPre,
			rt:                 &fakeTestRuntime{pid: 0, nextCID: ""},
			activeRestores:     map[string]bool{string(prePod.UID): true},
			unlatchRestorePods: map[string]bool{},
			log:                logr.Discard(),
		}
		agentPre.handleRestoreAttemptFailure(ctx, prePod, "", snap, "trainer", "10s", errors.New("pre-restore criu err"), false, false, true)
		if !agentPre.unlatchRestorePods[string(prePod.UID)] {
			t.Fatalf("expected pre-restore ColdRestart timeout to set unlatchRestorePods[%s]=true despite failing pod patch", prePod.UID)
		}

		// (d) handleRestoredPodContainerExit exitCount>=3 with failing clearPodRestoreDoneForRetry must preserve
		// snapshotExitCounts at 2 on rollback so retry stays in ColdRestart instead of downgrading to Migrating!
		ex3Pod := toPod.DeepCopy()
		ex3Pod.Name = "cless-exit3-rollback"
		ex3Pod.UID = "uid-cless-exit3-rollback"
		ex3Pod.Annotations[workload.AnnotationWorkloadKey] = "k-exit3-rollback"
		ex3Pod.Annotations[workload.AnnotationRestoredAt] = time.Now().UTC().Add(-5 * time.Minute).Format(time.RFC3339Nano)
		ex3Target, _ := workload.ResolvePodTarget(ex3Pod)
		smEx3 := &unstructured.Unstructured{
			Object: map[string]interface{}{
				"apiVersion": "hibernaut.gke.io/v1alpha1",
				"kind":       "Hibernaut",
				"metadata":   map[string]interface{}{"name": ex3Target.HibernautName, "namespace": "default"},
				"spec":       map[string]interface{}{"workloadKind": workload.KindPod, "logicalKey": ex3Target.LogicalKey},
				"status": map[string]interface{}{
					"phase":          "Resumed",
					"lastSnapshotID": snap,
				},
			},
		}
		dynEx3 := dynamicfake.NewSimpleDynamicClientWithCustomListKinds(runtime.NewScheme(), map[schema.GroupVersionResource]string{
			hibernautGVR: "HibernautList",
		}, smEx3)
		k8sEx3 := k8sfake.NewSimpleClientset(ex3Pod)
		k8sEx3.PrependReactor("patch", "pods", func(action k8stesting.Action) (bool, runtime.Object, error) {
			return true, nil, apierrors.NewInternalError(errors.New("simulated transient 500 on clearPodRestoreDoneForRetry"))
		})
		agentEx3 := &HibernautAgent{
			cfg:                &types.AgentConfig{NodeName: "node-1"},
			nodeName:           "node-1",
			clientset:          k8sEx3,
			dynClient:          dynEx3,
			rt:                 &fakeTestRuntime{pid: 0, nextCID: ""},
			restoredPods:       map[string]bool{string(ex3Pod.UID): true},
			resumedAt:          map[string]time.Time{string(ex3Pod.UID): time.Now().Add(-5 * time.Minute)},
			exitedRestoredPods: map[string]bool{},
			snapshotExitCounts: map[string]int64{snapshotExitCounterPrefix(ex3Pod) + snap: 2},
			log:                logr.Discard(),
		}
		agentEx3.handleRestoredPodContainerExit(ctx, ex3Pod.DeepCopy(), snap, 1, "Error", false)
		if gotCnt := agentEx3.snapshotExitCounts[snapshotExitCounterPrefix(ex3Pod)+snap]; gotCnt != 2 {
			t.Fatalf("expected snapshotExitCounts preserved at 2 after clearPodRestoreDoneForRetry failure rollback, got %d", gotCnt)
		}
		if agentEx3.exitedRestoredPods[restoredPodExitKey(ex3Pod)] {
			t.Fatalf("expected exitedRestoredPods rolled back when clearPodRestoreDoneForRetry failed on exitCount>=3")
		}
	})

	// 3F (agent) + 2A (agent activePodUID):
	// - restorePodOnce confirms podHasTerminalControlSentinel before latching controllerless ENTRYPOINT-only pod
	// - direct-client markPodColdRestarted deletes annRestoreDone, AnnotationRestoredAt, AnnotationRestoredContainer
	// - resolvePendingRestoreInfo sets effectiveBkt = prevBkt even when prevBkt == ""
	// - ensureRunningStatus populates status.activePodUID alongside status.activePod
	t.Run("3F_agent_sentinel_latch_direct_coldrestart_prevBucket_and_2A_activePodUID", func(t *testing.T) {
		// (i) ENTRYPOINT-only expired snapshot sentinel verification before latchRestored=true.
		podLatch := &corev1.Pod{
			ObjectMeta: metav1.ObjectMeta{
				Name:      "pod-ep-latch",
				Namespace: "default",
				UID:       "uid-pod-ep-latch",
				Labels:    map[string]string{workload.LabelEnabled: "true"},
				Annotations: map[string]string{
					workload.AnnotationWorkloadKey: "k-ep-latch",
					annRestoreFrom:                 "abcd-snap-expired",
					annEntrypointContainer:         "true",
				},
			},
			Spec: corev1.PodSpec{Containers: []corev1.Container{{Name: "trainer"}}},
		}
		tLatch, _ := workload.ResolvePodTarget(podLatch)
		smLatch := &unstructured.Unstructured{
			Object: map[string]interface{}{
				"apiVersion": "hibernaut.gke.io/v1alpha1",
				"kind":       "Hibernaut",
				"metadata":   map[string]interface{}{"name": tLatch.HibernautName, "namespace": "default"},
				"spec":       map[string]interface{}{"workloadKind": workload.KindPod, "logicalKey": tLatch.LogicalKey},
				"status":     map[string]interface{}{"phase": "Migrating (ColdRestart)", "lastSnapshotID": "abcd-snap-expired"},
			},
		}
		latchCtrlDir := filepath.Join(tmpDir, string(podLatch.UID), "volumes/kubernetes.io~empty-dir", podcontract.SnapshotControlVolumeName)
		// Do not create latchCtrlDir yet so both writeControlSentinelFn and kubelet emptyDir fallback fail!
		writeControlSentinelFn = func(int, string, []byte) error { return errors.New("simulated EIO writing sentinel") }
		dynLatch := dynamicfake.NewSimpleDynamicClientWithCustomListKinds(runtime.NewScheme(), map[schema.GroupVersionResource]string{
			hibernautGVR: "HibernautList",
		}, smLatch)
		agentLatch := &HibernautAgent{
			cfg:            &types.AgentConfig{NodeName: "node-1"},
			nodeName:       "node-1",
			clientset:      k8sfake.NewSimpleClientset(podLatch),
			dynClient:      dynLatch,
			rt:             &fakeTestRuntime{pid: 9999, nextCID: "containerd://ctr-latch"},
			restoredPods:   map[string]bool{},
			activeRestores: map[string]bool{},
			log:            logr.Discard(),
		}
		agentLatch.restorePodOnce(ctx, podLatch, "abcd-snap-expired")
		if agentLatch.restoredPods[string(podLatch.UID)] {
			t.Fatalf("expected controllerless ENTRYPOINT-only pod NOT latched when terminal sentinel write failed")
		}
		// Create volume dir & succeed writing sentinel -> now latches cleanly!
		_ = os.MkdirAll(latchCtrlDir, 0o755)
		writeControlSentinelFn = func(_ int, filename string, content []byte) error {
			return os.WriteFile(filepath.Join(latchCtrlDir, filename), content, 0o644)
		}
		agentLatch.restorePodOnce(ctx, podLatch, "abcd-snap-expired")
		if !agentLatch.restoredPods[string(podLatch.UID)] {
			t.Fatalf("expected controllerless ENTRYPOINT-only pod latched once terminal sentinel exists")
		}

		// (ii) Direct-client markPodColdRestarted clears annRestoreFrom, annRestoreDone, AnnotationRestoredAt, AnnotationRestoredContainer.
		podCold := &corev1.Pod{
			ObjectMeta: metav1.ObjectMeta{
				Name:      "pod-direct-cold",
				Namespace: "default",
				UID:       "uid-direct-cold",
				Annotations: map[string]string{
					annRestoreFrom:                       "abcd-snap-x",
					annRestoreDone:                       "true",
					workload.AnnotationRestoredAt:        time.Now().UTC().Format(time.RFC3339Nano),
					workload.AnnotationRestoredContainer: "rc=0;cid=ctr-x",
				},
			},
			Spec: corev1.PodSpec{Containers: []corev1.Container{{Name: "trainer"}}},
		}
		k8sCold := k8sfake.NewSimpleClientset(podCold)
		agentCold := &HibernautAgent{
			clientset:          k8sCold,
			restoredContainers: map[string]restoredContainerIdentity{string(podCold.UID): {ContainerID: "ctr-x"}},
			log:                logr.Discard(),
		}
		agentCold.markPodColdRestarted(ctx, podCold, "step-0")
		gotCold, _ := k8sCold.CoreV1().Pods("default").Get(ctx, podCold.Name, metav1.GetOptions{})
		for _, delKey := range []string{annRestoreFrom, annRestoreDone, workload.AnnotationRestoredAt, workload.AnnotationRestoredContainer} {
			if gotCold.Annotations[delKey] != "" {
				t.Fatalf("direct-client markPodColdRestarted failed to delete %s (got %q)", delKey, gotCold.Annotations[delKey])
			}
		}
		if gotCold.Annotations["hibernaut.gke.io/cold-restarted"] != "true" {
			t.Fatalf("expected cold-restarted=true, got %v", gotCold.Annotations)
		}

		// (iii) resolvePendingRestoreInfo sets effectiveBkt = prevBkt even when prevBkt == ""!
		gcsCli, _ := newFakeAgentGCS(t, "bkt-default", "hibernaut")
		gcsCli.RequireSignedManifests = false
		snapN := "abcd-snap-n-3f"
		snapPrev := "ef01-snap-prev-3f"
		seedAgentCommittedSnapshot(t, gcsCli, "default", snapPrev, "trainer", 1024)
		podPrevBkt := &corev1.Pod{
			ObjectMeta: metav1.ObjectMeta{
				Name:        "pod-prev-bkt",
				Namespace:   "default",
				UID:         "uid-prev-bkt",
				Labels:      map[string]string{workload.LabelEnabled: "true"},
				Annotations: map[string]string{workload.AnnotationWorkloadKey: "k-prev-bkt", annRestoreFrom: "pending:" + snapN},
			},
			Spec: corev1.PodSpec{Containers: []corev1.Container{{Name: "trainer"}}},
		}
		tPB, _ := workload.ResolvePodTarget(podPrevBkt)
		smPB := &unstructured.Unstructured{
			Object: map[string]interface{}{
				"apiVersion": "hibernaut.gke.io/v1alpha1",
				"kind":       "Hibernaut",
				"metadata":   map[string]interface{}{"name": tPB.HibernautName, "namespace": "default"},
				"spec":       map[string]interface{}{"workloadKind": workload.KindPod, "logicalKey": tPB.LogicalKey},
				"status": map[string]interface{}{
					"phase":                   "Migrating",
					"lastSnapshotID":          snapN,
					"snapshotBucket":          "bkt-other-peer",
					"previousSnapshotID":      snapPrev,
					"previousSnapshotBucket":  "",
					"restoreTargetSnapshotID": snapPrev,
					"exhaustedSnapshotID":     snapN,
				},
			},
		}
		dynPB := dynamicfake.NewSimpleDynamicClientWithCustomListKinds(runtime.NewScheme(), map[schema.GroupVersionResource]string{
			hibernautGVR: "HibernautList",
		}, smPB)
		agentPB := &HibernautAgent{
			cfg:         &types.AgentConfig{NodeName: "node-1"},
			nodeName:    "node-1",
			dynClient:   dynPB,
			gcsClient:   gcsCli,
			localBucket: "bkt-default",
			log:         logr.Discard(),
		}
		gotID, gotBkt, _, _, ready, coldFB := agentPB.resolvePendingRestoreInfo(ctx, podPrevBkt, "pending:"+snapN)
		if !ready || coldFB || gotID != snapPrev || gotBkt != "" {
			t.Fatalf("resolvePendingRestoreInfo with empty previousSnapshotBucket = (id=%q, bkt=%q, ready=%v, coldFB=%v), want (%q, \"\", true, false)",
				gotID, gotBkt, ready, coldFB, snapPrev)
		}

		// (iv) 2A agent: ensureRunningStatus populates status.activePodUID alongside status.activePod!
		podRun := &corev1.Pod{
			ObjectMeta: metav1.ObjectMeta{
				Name:        "pod-run-uid",
				Namespace:   "default",
				UID:         "uid-pod-run-uid",
				Labels:      map[string]string{workload.LabelEnabled: "true"},
				Annotations: map[string]string{workload.AnnotationWorkloadKey: "k-run-uid"},
			},
			Spec:   corev1.PodSpec{NodeName: "node-1", Containers: []corev1.Container{{Name: "trainer"}}},
			Status: corev1.PodStatus{Phase: corev1.PodRunning},
		}
		tRun, _ := workload.ResolvePodTarget(podRun)
		smRun := &unstructured.Unstructured{
			Object: map[string]interface{}{
				"apiVersion": "hibernaut.gke.io/v1alpha1",
				"kind":       "Hibernaut",
				"metadata":   map[string]interface{}{"name": tRun.HibernautName, "namespace": "default"},
				"spec":       map[string]interface{}{"workloadKind": workload.KindPod, "logicalKey": tRun.LogicalKey},
				"status":     map[string]interface{}{"phase": "Pending"},
			},
		}
		dynRun := dynamicfake.NewSimpleDynamicClientWithCustomListKinds(runtime.NewScheme(), map[schema.GroupVersionResource]string{
			hibernautGVR: "HibernautList",
		}, smRun)
		agentRun := &HibernautAgent{
			cfg:       &types.AgentConfig{NodeName: "node-1"},
			nodeName:  "node-1",
			dynClient: dynRun,
			clientset: k8sfake.NewSimpleClientset(podRun),
			log:       logr.Discard(),
		}
		agentRun.ensureRunningStatus(ctx, podRun)
		gotSMRun, _ := dynRun.Resource(hibernautGVR).Namespace("default").Get(ctx, tRun.HibernautName, metav1.GetOptions{})
		gotAP, _, _ := unstructured.NestedString(gotSMRun.Object, "status", "activePod")
		gotUID, _, _ := unstructured.NestedString(gotSMRun.Object, "status", "activePodUID")
		if gotAP != podRun.Name || gotUID != string(podRun.UID) {
			t.Fatalf("ensureRunningStatus activePod/activePodUID = %q/%q, want %q/%q", gotAP, gotUID, podRun.Name, podRun.UID)
		}
	})
}
