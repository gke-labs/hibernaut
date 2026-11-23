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
	"path/filepath"
	rdebug "runtime/debug"
	"sort"
	"strconv"
	"strings"
	"sync"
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
	k8sfake "k8s.io/client-go/kubernetes/fake"
	"k8s.io/client-go/rest"
	k8stesting "k8s.io/client-go/testing"
	"k8s.io/utils/ptr"

	"github.com/GoogleCloudPlatform/gke-hibernaut/pkg/events"
	"github.com/GoogleCloudPlatform/gke-hibernaut/pkg/gcsstore"
	"github.com/GoogleCloudPlatform/gke-hibernaut/pkg/internalauth"
	"github.com/GoogleCloudPlatform/gke-hibernaut/pkg/metrics"
	"github.com/GoogleCloudPlatform/gke-hibernaut/pkg/workload"
	"github.com/ai-dynamo/snapshot/agent/pkg/executor"
	"github.com/ai-dynamo/snapshot/agent/pkg/nsmount"
	snapshotruntime "github.com/ai-dynamo/snapshot/agent/pkg/runtime"
	"github.com/ai-dynamo/snapshot/agent/pkg/types"
	"github.com/ai-dynamo/snapshot/api/compat"
	"github.com/ai-dynamo/snapshot/api/podcontract"
	specs "github.com/opencontainers/runtime-spec/specs-go"
)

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

func TestV0010KubeletSkipRestartPrestopHMACAndControllerProxy(t *testing.T) {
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

		agent.cordonNodeOnPreemption(ctx)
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
	onTerminate func(string) error
}

func (r *fakeTestRuntime) ResolveContainer(context.Context, string) (int, *specs.Spec, error) {
	if r.err != nil {
		return 0, nil, r.err
	}
	return r.pid, &specs.Spec{}, nil
}

func (r *fakeTestRuntime) ResolveContainerIDByPod(context.Context, string, string, string) (string, error) {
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

func TestV010Alpha2HardeningAndSpilloverGC(t *testing.T) {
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

func TestMilestone1UnsafeCheckpointForceKillAndNodeTimeline(t *testing.T) {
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
	data    []byte
	crc32c  string
	created time.Time
}

type fakeAgentGCSServer struct {
	mu                 sync.RWMutex
	buckets            map[string]map[string]fakeAgentGCSObj
	deleteCalls        int
	transientGet503Rem atomic.Int32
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
			body, err := io.ReadAll(r.Body)
			if err != nil {
				http.Error(w, err.Error(), http.StatusInternalServerError)
				return
			}
			crcB64 := encCRC(crc32.Checksum(body, castagnoli))
			now := time.Now().UTC()
			st.mu.Lock()
			if st.buckets[bkt] == nil {
				st.buckets[bkt] = make(map[string]fakeAgentGCSObj)
			}
			st.buckets[bkt][name] = fakeAgentGCSObj{data: body, crc32c: crcB64, created: now}
			st.mu.Unlock()
			w.Header().Set("Content-Type", "application/json")
			w.Header().Set("X-Goog-Hash", "crc32c="+crcB64)
			_ = json.NewEncoder(w).Encode(map[string]string{
				"name":        name,
				"bucket":      bkt,
				"size":        strconv.Itoa(len(body)),
				"crc32c":      crcB64,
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
					w.Header().Set("X-Goog-Hash", "crc32c="+o.crc32c)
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
						"timeCreated": o.created.Format(time.RFC3339Nano),
					})
					return
				case http.MethodDelete:
					st.mu.Lock()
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

func TestMilestone2REL2RestoreRetryFallbackNeverDeletesSnapshots(t *testing.T) {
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

func TestMilestone2REL4bAndREL4cPreflightAndDynamicMemcgElevation(t *testing.T) {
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

func TestMilestone2REL5DeadlinesUnlatchAndActiveRestoreLease(t *testing.T) {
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

func TestMilestone3CKPT5ConcurrentPreDumpMetadataAndZeroDisownSleep(t *testing.T) {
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

func TestMilestone3NODE3AsyncStartupWarmupAndKubeletActivePodGuard(t *testing.T) {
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

func generateWave3TestCACertAndServerTLS(t *testing.T, commonName string) ([]byte, tls.Certificate) {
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

func TestWave3SlurmAndPrivilegedRestorePreflightSkip(t *testing.T) {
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

func TestWave3AgentRestoreAuthorizationBucketAllowlistAndCASPromotion(t *testing.T) {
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

func TestWave3AgentRestoreWaveQueueAndFailOpenGuard(t *testing.T) {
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

func TestWave3AgentPreStopRaceColdRestartAtomicWriteAndCAPinning(t *testing.T) {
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
		ca1PEM, tlsCert1 := generateWave3TestCACertAndServerTLS(t, "hibernaut-ca-1")
		ca2PEM, tlsCert2 := generateWave3TestCACertAndServerTLS(t, "hibernaut-ca-2")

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

func TestCrossWaveIntegrationGlue(t *testing.T) {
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

func TestWave3AgentLifecyclePrestopWatchdogAndFixedIdentity(t *testing.T) {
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

func TestWave4MultiPodScalingMemcgRefCountedSlotsAndNodeReadyUncordon(t *testing.T) {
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

func TestWave2BD1AgentAutoClaimAndDeparture(t *testing.T) {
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

func TestWave2BAgentHardening(t *testing.T) {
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
