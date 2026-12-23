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
	"io"
	"net/http"
	"net/http/httptest"
	"net/url"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/go-logr/logr"
	batchv1 "k8s.io/api/batch/v1"
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"k8s.io/apimachinery/pkg/types"
	dynamicfake "k8s.io/client-go/dynamic/fake"
	k8sfake "k8s.io/client-go/kubernetes/fake"
	k8stesting "k8s.io/client-go/testing"
	"k8s.io/utils/ptr"

	snapshotruntime "github.com/ai-dynamo/snapshot/agent/pkg/runtime"
	snapshottypes "github.com/ai-dynamo/snapshot/agent/pkg/types"
	"github.com/ai-dynamo/snapshot/api/compat"
	"github.com/gke-labs/hibernaut/pkg/events"
	"github.com/gke-labs/hibernaut/pkg/internalauth"
	"github.com/gke-labs/hibernaut/pkg/metrics"
	"github.com/gke-labs/hibernaut/pkg/workload"
)

func waitForEventCount(t *testing.T, kc *k8sfake.Clientset, ns, reason string, want int) {
	t.Helper()
	deadline := time.Now().Add(3 * time.Second)
	for {
		evs, err := kc.CoreV1().Events(ns).List(context.Background(), metav1.ListOptions{})
		if err != nil {
			t.Fatalf("list events: %v", err)
		}
		count := 0
		for _, ev := range evs.Items {
			if ev.Reason == reason {
				count++
			}
		}
		if count == want {
			return
		}
		if time.Now().After(deadline) {
			t.Fatalf("timed out waiting for %d %q events in ns %q, got %d", want, reason, ns, count)
		}
		time.Sleep(5 * time.Millisecond)
	}
}

func TestGCELiveMigrationIgnoredAndRateLimited(t *testing.T) {
	ctx := context.Background()
	const maintEP = "/computeMetadata/v1/instance/maintenance-event"
	const upcomingEP = "/computeMetadata/v1/instance/upcoming-maintenance"

	// Exact match on /maintenance-event; contains on /upcoming-maintenance.
	if isActiveGCEMaintenanceSignal(maintEP, "MIGRATE_ON_HOST_MAINTENANCE") {
		t.Fatal("expected MIGRATE_ON_HOST_MAINTENANCE ignored on maintenance-event")
	}
	if !isGCELiveMigrationSignal(maintEP, "MIGRATE_ON_HOST_MAINTENANCE") {
		t.Fatal("expected MIGRATE_ON_HOST_MAINTENANCE recognized as live migration on maintenance-event")
	}
	if isActiveGCEMaintenanceSignal(maintEP, "prefix TERMINATE_ON_HOST_MAINTENANCE") {
		t.Fatal("expected maintenance-event to require exact TERMINATE_ON_HOST_MAINTENANCE match")
	}
	if !isActiveGCEMaintenanceSignal(maintEP, "TERMINATE_ON_HOST_MAINTENANCE") {
		t.Fatal("expected exact TERMINATE_ON_HOST_MAINTENANCE active on maintenance-event")
	}
	if isActiveGCEMaintenanceSignal(upcomingEP, "type SCHEDULED\ncan_reschedule TRUE\nmaintenance_status PENDING\nbehavior MIGRATE_ON_HOST_MAINTENANCE\n") {
		t.Fatal("expected MIGRATE upcoming-maintenance ignored")
	}
	if !isActiveGCEMaintenanceSignal(upcomingEP, "type SCHEDULED\nbehavior TERMINATE_ON_HOST_MAINTENANCE\n") {
		t.Fatal("expected TERMINATE upcoming-maintenance active via substring match")
	}
	if isGCELiveMigrationSignal(upcomingEP, "TERMINATE_ON_HOST_MAINTENANCE MIGRATE_ON_HOST_MAINTENANCE") {
		t.Fatal("expected TERMINATE to win over MIGRATE on upcoming-maintenance")
	}

	// End-to-end checkGCEPreemption with mock metadata server:
	// MIGRATE returns false, does not set spotPreempted, emits edge-triggered metric and once-per-boot Normal Event.
	var mu sync.Mutex
	responses := map[string]string{
		"/computeMetadata/v1/instance/preempted": "FALSE",
		maintEP:                                  "MIGRATE_ON_HOST_MAINTENANCE",
		upcomingEP:                               "NONE",
		gceShutdownDetailsEndpoint:               "NONE",
	}
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Header.Get("Metadata-Flavor") != "Google" {
			http.Error(w, "missing header", http.StatusForbidden)
			return
		}
		mu.Lock()
		body := responses[r.URL.Path]
		mu.Unlock()
		_, _ = w.Write([]byte(body))
	}))
	t.Cleanup(srv.Close)

	origBase := gceMetadataBaseURL
	gceMetadataBaseURL = srv.URL
	t.Cleanup(func() { gceMetadataBaseURL = origBase })

	bootFile := filepath.Join(t.TempDir(), "boot_id")
	if err := os.WriteFile(bootFile, []byte("boot-uuid-1\n"), 0o600); err != nil {
		t.Fatalf("write boot_id: %v", err)
	}
	origBootPath := hostBootIDPath
	hostBootIDPath = bootFile
	t.Cleanup(func() { hostBootIDPath = origBootPath })

	var nowMu sync.Mutex
	now := time.Date(2026, 12, 15, 16, 0, 0, 0, time.UTC)
	getNow := func() time.Time {
		nowMu.Lock()
		defer nowMu.Unlock()
		return now
	}
	advanceNow := func(d time.Duration) {
		nowMu.Lock()
		now = now.Add(d)
		nowMu.Unlock()
	}
	kc := k8sfake.NewSimpleClientset()
	reg := metrics.NewRegistry(false)
	agent := &HibernautAgent{
		nodeName:  "cpu-node-1",
		clientset: kc,
		metrics:   reg,
		log:       logr.Discard(),
		flexNowFn: getNow,
	}

	for i := 0; i < 3; i++ {
		if agent.checkGCEPreemption(ctx) {
			t.Fatalf("poll %d: expected checkGCEPreemption=false during MIGRATE_ON_HOST_MAINTENANCE", i)
		}
		advanceNow(2 * time.Second)
	}
	if agent.spotPreempted || !agent.preemptionDetectedAt.IsZero() {
		t.Fatalf("expected spotPreempted=false and zero preemptionDetectedAt, got %v / %v", agent.spotPreempted, agent.preemptionDetectedAt)
	}
	text := reg.RenderText()
	if !strings.Contains(text, `hibernaut_gce_live_migration_events_ignored_total{endpoint="maintenance_event"} 1`) {
		t.Fatalf("expected edge-triggered metric count 1, got:\n%s", text)
	}
	waitForEventCount(t, kc, "", events.ReasonLiveMigrationIgnored, 1)

	// Clearing back to NONE then observing MIGRATE again increments the edge-triggered metric to 2,
	// while keeping the once-per-boot Normal Event count at 1.
	mu.Lock()
	responses[maintEP] = "NONE"
	mu.Unlock()
	if agent.checkGCEPreemption(ctx) {
		t.Fatal("expected false on NONE")
	}
	mu.Lock()
	responses[maintEP] = "MIGRATE_ON_HOST_MAINTENANCE"
	mu.Unlock()
	if agent.checkGCEPreemption(ctx) {
		t.Fatal("expected false on second MIGRATE")
	}
	text = reg.RenderText()
	if !strings.Contains(text, `hibernaut_gce_live_migration_events_ignored_total{endpoint="maintenance_event"} 2`) {
		t.Fatalf("expected edge-triggered metric count 2 after NONE->MIGRATE, got:\n%s", text)
	}
	// Verify synchronously via waitForEventCount that count remains 1 (dedupe skips spawning a goroutine).
	waitForEventCount(t, kc, "", events.ReasonLiveMigrationIgnored, 1)

	// New host BootID (after reboot / fresh agent process) emits again.
	if err := os.WriteFile(bootFile, []byte("boot-uuid-2\n"), 0o600); err != nil {
		t.Fatalf("write boot_id 2: %v", err)
	}
	agentRebooted := &HibernautAgent{
		nodeName:  "cpu-node-1",
		clientset: kc,
		metrics:   metrics.NewRegistry(false),
		log:       logr.Discard(),
		flexNowFn: getNow,
	}
	if agentRebooted.checkGCEPreemption(ctx) {
		t.Fatal("expected false on rebooted agent during MIGRATE")
	}
	waitForEventCount(t, kc, "", events.ReasonLiveMigrationIgnored, 2)

	// Missing boot_id file falls back to a 1h rate limit per endpoint.
	hostBootIDPath = filepath.Join(t.TempDir(), "missing_boot_id")
	kcNoBoot := k8sfake.NewSimpleClientset()
	agentNoBoot := &HibernautAgent{
		nodeName:  "cpu-node-noboot",
		clientset: kcNoBoot,
		metrics:   metrics.NewRegistry(false),
		log:       logr.Discard(),
		flexNowFn: getNow,
	}
	if agentNoBoot.checkGCEPreemption(ctx) {
		t.Fatal("expected false on noboot agent during MIGRATE")
	}
	waitForEventCount(t, kcNoBoot, "", events.ReasonLiveMigrationIgnored, 1)
	advanceNow(30 * time.Minute)
	if agentNoBoot.checkGCEPreemption(ctx) {
		t.Fatal("expected false at +30m")
	}
	waitForEventCount(t, kcNoBoot, "", events.ReasonLiveMigrationIgnored, 1)
	advanceNow(31 * time.Minute)
	if agentNoBoot.checkGCEPreemption(ctx) {
		t.Fatal("expected false at +61m")
	}
	waitForEventCount(t, kcNoBoot, "", events.ReasonLiveMigrationIgnored, 2)

	// Async event emission must not block checkGCEPreemption when the API server stalls.
	kcSlow := k8sfake.NewSimpleClientset()
	evStarted := make(chan struct{})
	releaseEv := make(chan struct{})
	evDone := make(chan struct{})
	var startOnce sync.Once
	kcSlow.PrependReactor("create", "events", func(action k8stesting.Action) (bool, runtime.Object, error) {
		startOnce.Do(func() { close(evStarted) })
		<-releaseEv
		close(evDone)
		return false, nil, nil
	})
	agentSlow := &HibernautAgent{
		nodeName:  "cpu-node-slow",
		clientset: kcSlow,
		metrics:   metrics.NewRegistry(false),
		log:       logr.Discard(),
		flexNowFn: getNow,
	}
	if agentSlow.checkGCEPreemption(ctx) {
		t.Fatal("expected false on slow-event agent during MIGRATE")
	}
	select {
	case <-evStarted:
	case <-time.After(2 * time.Second):
		t.Fatal("expected async event emit goroutine to start")
	}
	close(releaseEv)
	<-evDone
	hostBootIDPath = bootFile

	// TERMINATE overrides MIGRATE when both appear across endpoints.
	mu.Lock()
	responses[upcomingEP] = "TERMINATE_ON_HOST_MAINTENANCE"
	mu.Unlock()
	if !agent.checkGCEPreemption(ctx) {
		t.Fatal("expected TERMINATE_ON_HOST_MAINTENANCE to override MIGRATE")
	}
}

type fakeRuntimeWithName struct {
	snapshotruntime.Runtime
	name     string
	err      error
	beforeFn func()
}

func (f *fakeRuntimeWithName) ResolveContainerRuntimeName(ctx context.Context, id string) (string, error) {
	if f.beforeFn != nil {
		f.beforeFn()
	}
	return f.name, f.err
}

func TestVerifyContainerRuntimeAllowedAndPodRefusal(t *testing.T) {
	ctx := context.Background()
	makePod := func(uid string, rc *string) *corev1.Pod {
		return &corev1.Pod{
			ObjectMeta: metav1.ObjectMeta{
				Name:      "pod-" + uid,
				Namespace: "default",
				UID:       types.UID(uid),
			},
			Spec: corev1.PodSpec{
				RuntimeClassName: rc,
				Containers:       []corev1.Container{{Name: "main", Image: "ubuntu:24.04"}},
			},
		}
	}

	// io.containerd.runc.v2 allowed.
	reg := metrics.NewRegistry(false)
	agent := &HibernautAgent{
		nodeName:  "node-1",
		clientset: k8sfake.NewSimpleClientset(),
		metrics:   reg,
		log:       logr.Discard(),
		rt:        &fakeRuntimeWithName{name: snapshotruntime.ExpectedContainerdRuntimeName},
	}
	if ok, reason := agent.verifyContainerRuntimeAllowed(ctx, makePod("u1", ptr.To("runc")), "cid-1", "capture"); !ok {
		t.Fatalf("expected runc.v2 allowed, got %q", reason)
	}

	// Non-runc shim (runsc) refused with *unsupportedRuntimeError even if runtimeClassName is "runc" (aliasing).
	agent.rt = &fakeRuntimeWithName{name: "io.containerd.runsc.v1"}
	rtErr := agent.verifyContainerRuntimeAllowedWithErr(ctx, makePod("u2", ptr.To("runc")), "cid-2", "restore")
	if !isUnsupportedRuntimeError(rtErr) {
		t.Fatalf("expected *unsupportedRuntimeError for io.containerd.runsc.v1, got %T: %v", rtErr, rtErr)
	}
	if !strings.Contains(reg.RenderText(), `hibernaut_runtime_name_refused_total{runtime="runsc"} 1`) {
		t.Fatalf("expected runtime refused metric for runsc, got:\n%s", reg.RenderText())
	}

	// Transient Info() error: default runtimeClassName falls back to allowlist + warning metric;
	// custom opted-in runtimeClassName fails closed with a regular (non-unsupportedRuntimeError) error
	// plus custom_fail_closed metric.
	agent.rt = &fakeRuntimeWithName{err: errors.New("containerd timeout")}
	agent.allowedRuntimeClasses = []string{"custom-runc"}
	if ok, reason := agent.verifyContainerRuntimeAllowed(ctx, makePod("u3", ptr.To("runc")), "cid-3", "capture"); !ok {
		t.Fatalf("expected default runc fallback allowed on transient Info error, got %q", reason)
	}
	customErr := agent.verifyContainerRuntimeAllowedWithErr(ctx, makePod("u4", ptr.To("custom-runc")), "cid-4", "restore")
	if customErr == nil || isUnsupportedRuntimeError(customErr) || isIncompatibleOrStuckRestoreError(customErr) {
		t.Fatalf("expected retryable non-unsupportedRuntimeError for transient custom RC Info error, got %T: %v", customErr, customErr)
	}
	mt := reg.RenderText()
	if !strings.Contains(mt, `hibernaut_runtime_info_errors_total{outcome="fallback_allowlist"} 1`) ||
		!strings.Contains(mt, `hibernaut_runtime_info_errors_total{outcome="custom_fail_closed"} 1`) {
		t.Fatalf("expected both fallback_allowlist and custom_fail_closed metrics, got:\n%s", mt)
	}

	// Agent-side pod refusal respects allowlist.
	if !isUnsupportedAgentPod(makePod("u5", ptr.To("nvidia"))) {
		t.Fatal("expected isUnsupportedAgentPod=true for nvidia by default")
	}
	if !agent.refuseUnsupportedAgentPod(makePod("u6", ptr.To("gvisor")), "capture") {
		t.Fatal("expected refuseUnsupportedAgentPod=true for gvisor")
	}
	if agent.isUnsupportedPod(makePod("u7", ptr.To("custom-runc"))) {
		t.Fatal("expected opted-in custom-runc accepted by isUnsupportedPod")
	}
}

func TestVerifyManifestSecurityFingerprint(t *testing.T) {
	ctx := context.Background()
	kc := k8sfake.NewSimpleClientset()
	agent := &HibernautAgent{
		nodeName:  "node-1",
		clientset: kc,
		log:       logr.Discard(),
	}
	pod := &corev1.Pod{
		ObjectMeta: metav1.ObjectMeta{
			Name:      "train-0",
			Namespace: "default",
			UID:       types.UID("pod-fp-1"),
		},
		Spec: corev1.PodSpec{
			RuntimeClassName: ptr.To("runc"),
			Containers: []corev1.Container{{
				Name: "main",
				SecurityContext: &corev1.SecurityContext{
					RunAsUser: ptr.To(int64(1000)),
				},
			}},
		},
	}

	// Legacy snapshot lacking securityFingerprint is accepted with a one-time async Warning Event,
	// and passing known sm avoids an extra Hibernaut GET.
	listKinds := map[schema.GroupVersionResource]string{hibernautGVR: "HibernautList"}
	sm := &unstructured.Unstructured{
		Object: map[string]interface{}{
			"apiVersion": "hibernaut.gke.io/v1alpha1",
			"kind":       "Hibernaut",
			"metadata":   map[string]interface{}{"name": "job-train", "namespace": "default", "uid": "sm-uid-1"},
		},
	}
	dc := dynamicfake.NewSimpleDynamicClientWithCustomListKinds(runtime.NewScheme(), listKinds, sm)
	var smGets atomic.Int32
	dc.PrependReactor("get", "hibernauts", func(action k8stesting.Action) (bool, runtime.Object, error) {
		smGets.Add(1)
		return false, nil, nil
	})
	agent.dynClient = dc
	pod.Annotations = map[string]string{annMigrationName: "job-train"}

	legacyManifest := &snapshottypes.CheckpointManifest{
		Artifact: snapshottypes.ArtifactManifest{ContentUID: "snap-legacy-1"},
	}
	if err := agent.verifyManifestSecurityFingerprintWithSM(pod, legacyManifest, sm); err != nil {
		t.Fatalf("expected legacy snapshot accepted, got %v", err)
	}
	if err := agent.verifyManifestSecurityFingerprintWithSM(pod, legacyManifest, sm); err != nil {
		t.Fatalf("expected second legacy call accepted, got %v", err)
	}
	// Wait for the pod + Hibernaut event copies emitted asynchronously.
	waitForEventCount(t, kc, "default", workload.EventReasonLegacySnapshotSecurityFingerprint, 2)
	if smGets.Load() != 0 {
		t.Fatalf("expected 0 Hibernaut GETs when sm is passed, got %d", smGets.Load())
	}

	// Matching fingerprint with advisory-only seccomp drift succeeds and emits warning event.
	matchManifest := &snapshottypes.CheckpointManifest{
		Artifact:            snapshottypes.ArtifactManifest{ContentUID: "snap-new-1"},
		SecurityFingerprint: workload.ComputePodSecurityFingerprint(&pod.Spec),
		SecurityAdvisory:    "pod.seccomp=Unconfined;ctr.seccomp=default;pod.apparmor=unset;ctr.apparmor=unset;pod.selinux=unset;ctr.selinux=unset",
	}
	if err := agent.verifyManifestSecurityFingerprint(pod, matchManifest); err != nil {
		t.Fatalf("expected matching fingerprint with advisory drift accepted, got %v", err)
	}

	// Mismatched fingerprint is strictly refused with securityFingerprintMismatchError.
	badManifest := &snapshottypes.CheckpointManifest{
		Artifact:            snapshottypes.ArtifactManifest{ContentUID: "snap-new-2"},
		SecurityFingerprint: "0000000000000000000000000000000000000000000000000000000000000000",
	}
	err := agent.verifyManifestSecurityFingerprint(pod, badManifest)
	if !isSecurityFingerprintMismatchError(err) || !isIncompatibleOrStuckRestoreError(err) {
		t.Fatalf("expected securityFingerprintMismatchError classified as incompatible, got %T: %v", err, err)
	}

	// skipCompat=true still enforces securityFingerprint in both verifyManifestCompatibility
	// and preflightRemoteManifestCompatibilityForPodWithSM, and securityFingerprint runs before
	// host-compat mismatches when skipCompat=false.
	origArchFn := hostCPUArchFn
	origFeatFn := readHostCPUFeaturesFn
	origMeminfo := hostProcMeminfoPath
	t.Cleanup(func() {
		hostCPUArchFn = origArchFn
		readHostCPUFeaturesFn = origFeatFn
		hostProcMeminfoPath = origMeminfo
	})
	hostCPUArchFn = func() string { return "amd64" }
	readHostCPUFeaturesFn = func() []string { return []string{"sse2"} }
	memFile := filepath.Join(t.TempDir(), "meminfo")
	_ = os.WriteFile(memFile, []byte("MemTotal:       134217728 kB\n"), 0o600)
	hostProcMeminfoPath = memFile

	badManifestBoth := badManifest
	badManifestBoth.Host.CPUArch = "arm64"
	if err := agent.verifyManifestCompatibility(ctx, pod, badManifestBoth, true); !isSecurityFingerprintMismatchError(err) {
		t.Fatalf("expected skipCompat=true verifyManifestCompatibility to refuse securityFingerprint mismatch, got %T: %v", err, err)
	}
	if err := agent.verifyManifestCompatibility(ctx, pod, badManifestBoth, false); !isSecurityFingerprintMismatchError(err) {
		t.Fatalf("expected securityFingerprint mismatch ahead of host-compat mismatch, got %T: %v", err, err)
	}

	baseGCS, _ := newFakeAgentGCS(t, "test-bkt", "hibernaut")
	baseGCS.ManifestHMACKey = []byte("secfp-preflight-hmac-secret-key!")
	baseGCS.RequireSignedManifests = true
	baseGCS = baseGCS.WithNamespace("default")
	wantFP := workload.ComputePodSecurityFingerprint(&pod.Spec)
	seedCustomManifestSnapshot(t, baseGCS, "snap-both-bad", "trainer", strings.Join([]string{
		"artifact:",
		"  contentUID: snap-both-bad",
		"  containerName: trainer",
		"host:",
		"  cpuArch: arm64",
		"securityFingerprint: " + strings.Repeat("0", 64),
		"",
	}, "\n"), 1024)
	seedCustomManifestSnapshot(t, baseGCS, "snap-host-only-bad", "trainer", strings.Join([]string{
		"artifact:",
		"  contentUID: snap-host-only-bad",
		"  containerName: trainer",
		"host:",
		"  cpuArch: arm64",
		"securityFingerprint: " + wantFP,
		"",
	}, "\n"), 1024)

	agent.cfg = &snapshottypes.AgentConfig{
		NodeName: "node-1",
		Restore:  snapshottypes.RestoreSpec{SkipCompatCheck: false},
	}
	pfErr := agent.preflightRemoteManifestCompatibilityForPodWithSM(ctx, pod, sm, baseGCS, "snap-both-bad", "trainer")
	if !isSecurityFingerprintMismatchError(pfErr) {
		t.Fatalf("expected preflight to return securityFingerprintMismatchError before compat error, got %T: %v", pfErr, pfErr)
	}
	var incompatErr *compat.IncompatibleError
	if errors.As(pfErr, &incompatErr) {
		t.Fatalf("expected securityFingerprintMismatchError, not compat.IncompatibleError: %v", pfErr)
	}
	agent.cfg.Restore.SkipCompatCheck = true
	if err := agent.preflightRemoteManifestCompatibilityForPodWithSM(ctx, pod, sm, baseGCS, "snap-both-bad", "trainer"); !isSecurityFingerprintMismatchError(err) {
		t.Fatalf("expected skipCompat=true preflight to still refuse securityFingerprint mismatch, got %T: %v", err, err)
	}
	if err := agent.preflightRemoteManifestCompatibilityForPodWithSM(ctx, pod, sm, baseGCS, "snap-host-only-bad", "trainer"); err != nil {
		t.Fatalf("expected skipCompat=true preflight to skip host-only arch mismatch, got %v", err)
	}
}

func TestHandleRestoreAttemptFailureSecurityAndRuntimeGuards(t *testing.T) {
	ctx := context.Background()
	origMeta := gceMetadataBaseURL
	origBackoff := restoreBackoffSleepFn
	t.Cleanup(func() {
		gceMetadataBaseURL = origMeta
		restoreBackoffSleepFn = origBackoff
	})
	gceMetadataBaseURL = ""
	restoreBackoffSleepFn = func(context.Context, time.Duration) error { return nil }

	listKinds := map[schema.GroupVersionResource]string{hibernautGVR: "HibernautList"}
	runCase := func(t *testing.T, policy string, prevAttempts int64, prevSnap string, failErr error, entrypointOnly bool) *unstructured.Unstructured {
		t.Helper()
		anns := map[string]string{
			annMigrationName:                  "guard",
			workload.AnnotationFallbackPolicy: policy,
		}
		if entrypointOnly {
			anns[annEntrypointContainer] = "true"
		}
		job := &batchv1.Job{
			ObjectMeta: metav1.ObjectMeta{Name: "guard", Namespace: "default", UID: "uid-job-guard"},
		}
		pod := &corev1.Pod{
			ObjectMeta: metav1.ObjectMeta{
				Name:        "guard-abc",
				Namespace:   "default",
				UID:         "uid-pod-guard",
				Labels:      map[string]string{workload.LabelEnabled: "true", "batch.kubernetes.io/job-name": "guard"},
				Annotations: anns,
				OwnerReferences: []metav1.OwnerReference{{
					APIVersion:         "batch/v1",
					Kind:               "Job",
					Name:               "guard",
					UID:                "uid-job-guard",
					Controller:         ptr.To(true),
					BlockOwnerDeletion: ptr.To(true),
				}},
			},
			Spec: corev1.PodSpec{
				NodeName:   "node-1",
				Containers: []corev1.Container{{Name: "trainer", Image: "ubuntu:24.04"}},
			},
		}
		sm := &unstructured.Unstructured{
			Object: map[string]interface{}{
				"apiVersion": "hibernaut.gke.io/v1alpha1",
				"kind":       "Hibernaut",
				"metadata":   map[string]interface{}{"name": "guard", "namespace": "default"},
				"spec":       map[string]interface{}{"workloadKind": workload.KindJob, "workloadName": "guard", "fallbackPolicy": policy},
				"status": map[string]interface{}{
					"phase":                  "Restoring",
					"lastSnapshotID":         "snap-cur",
					"snapshotBucket":         "test-bkt",
					"previousSnapshotID":     prevSnap,
					"previousSnapshotBucket": "test-bkt",
					"restoreAttempts":        prevAttempts,
					"activePodUID":           "uid-pod-guard",
				},
			},
		}
		baseGCS, _ := newFakeAgentGCS(t, "test-bkt", "hibernaut")
		baseGCS = baseGCS.WithNamespace("default")
		if prevSnap != "" {
			seedCustomManifestSnapshot(t, baseGCS, prevSnap, "trainer", "artifact:\n  contentUID: "+prevSnap+"\n  containerName: trainer\n", 1024)
		}
		dc := dynamicfake.NewSimpleDynamicClientWithCustomListKinds(runtime.NewScheme(), listKinds, sm)
		agent := &HibernautAgent{
			cfg:         &snapshottypes.AgentConfig{NodeName: "node-1", Storage: snapshottypes.StorageSpec{BasePath: t.TempDir()}},
			nodeName:    "node-1",
			clientset:   k8sfake.NewSimpleClientset(job, pod),
			dynClient:   dc,
			gcsClient:   baseGCS,
			localBucket: "test-bkt",
			log:         logr.Discard(),
		}
		agent.handleRestoreAttemptFailure(ctx, pod, "cid-1", "snap-cur", "trainer", "10ms", failErr, false, false, true)
		got, err := dc.Resource(hibernautGVR).Namespace("default").Get(ctx, "guard", metav1.GetOptions{})
		if err != nil {
			t.Fatalf("get hibernaut: %v", err)
		}
		return got
	}

	secErr := &securityFingerprintMismatchError{snapshotID: "snap-cur", sourceFP: strings.Repeat("a", 64), targetFP: strings.Repeat("b", 64)}
	gotSecFail := runCase(t, workload.FallbackFail, 2, "snap-prev", secErr, false)
	phase, _, _ := unstructured.NestedString(gotSecFail.Object, "status", "phase")
	fr, _, _ := unstructured.NestedString(gotSecFail.Object, "status", "failureReason")
	attempts, _, _ := unstructured.NestedInt64(gotSecFail.Object, "status", "restoreAttempts")
	targetSnap, _, _ := unstructured.NestedString(gotSecFail.Object, "status", "restoreTargetSnapshotID")
	if phase != "Failed" || fr != workload.EventReasonSecurityFingerprintMismatch || attempts != 3 || targetSnap != "" {
		t.Fatalf("secFP Fail mismatch: phase=%q fr=%q attempts=%d targetSnap=%q", phase, fr, attempts, targetSnap)
	}

	gotSecCold := runCase(t, workload.FallbackColdRestart, 2, "snap-prev", secErr, true)
	phase, _, _ = unstructured.NestedString(gotSecCold.Object, "status", "phase")
	attempts, _, _ = unstructured.NestedInt64(gotSecCold.Object, "status", "restoreAttempts")
	if phase != "Migrating (ColdRestart)" || attempts != 0 {
		t.Fatalf("secFP ColdRestart mismatch: phase=%q attempts=%d", phase, attempts)
	}

	rtErr := &unsupportedRuntimeError{reason: "unsupported shim io.containerd.runsc.v1"}
	gotRTFail := runCase(t, workload.FallbackFail, 2, "snap-prev", rtErr, false)
	phase, _, _ = unstructured.NestedString(gotRTFail.Object, "status", "phase")
	fr, _, _ = unstructured.NestedString(gotRTFail.Object, "status", "failureReason")
	attempts, _, _ = unstructured.NestedInt64(gotRTFail.Object, "status", "restoreAttempts")
	if phase != "Failed" || fr != workload.EventReasonRuntimeClassUnsupported || attempts != 3 {
		t.Fatalf("unsupRT Fail mismatch: phase=%q fr=%q attempts=%d", phase, fr, attempts)
	}

	gotTransient := runCase(t, workload.FallbackFail, 0, "", errors.New("containerd io timeout"), false)
	phase, _, _ = unstructured.NestedString(gotTransient.Object, "status", "phase")
	attempts, _, _ = unstructured.NestedInt64(gotTransient.Object, "status", "restoreAttempts")
	if phase != "Migrating" || attempts != 1 {
		t.Fatalf("transient error mismatch: expected retryable Migrating attempts=1, got phase=%q attempts=%d", phase, attempts)
	}
}

func TestRestorePodOnceRuntimeRefusalCancelsDownloadAndReleasesSlot(t *testing.T) {
	ctx := context.Background()
	origMeta := gceMetadataBaseURL
	origBackoff := restoreBackoffSleepFn
	origArchFn := hostCPUArchFn
	origFeatFn := readHostCPUFeaturesFn
	origMeminfo := hostProcMeminfoPath
	origStatfs := statfsAvailBytesFn
	t.Cleanup(func() {
		gceMetadataBaseURL = origMeta
		restoreBackoffSleepFn = origBackoff
		hostCPUArchFn = origArchFn
		readHostCPUFeaturesFn = origFeatFn
		hostProcMeminfoPath = origMeminfo
		statfsAvailBytesFn = origStatfs
	})
	gceMetadataBaseURL = ""
	restoreBackoffSleepFn = func(context.Context, time.Duration) error { return nil }
	hostCPUArchFn = func() string { return "amd64" }
	readHostCPUFeaturesFn = func() []string { return []string{"sse2"} }
	memFile := filepath.Join(t.TempDir(), "meminfo")
	_ = os.WriteFile(memFile, []byte("MemTotal:       134217728 kB\n"), 0o600)
	hostProcMeminfoPath = memFile
	statfsAvailBytesFn = func(string) (int64, bool) { return 128 * 1024 * 1024 * 1024, true }

	listKinds := map[schema.GroupVersionResource]string{hibernautGVR: "HibernautList"}
	for _, tc := range []struct {
		name           string
		rc             string
		allowed        []string
		rtName         string
		rtErr          error
		wantPhase      string
		wantFailReason string
	}{
		{
			name:           "wrong_shim_terminates_and_releases_slot_once",
			rc:             "runc",
			rtName:         "io.containerd.runsc.v1",
			wantPhase:      "Failed",
			wantFailReason: workload.EventReasonRuntimeClassUnsupported,
		},
		{
			name:      "transient_info_error_on_custom_runtime_retries",
			rc:        "custom-runc",
			allowed:   []string{"custom-runc"},
			rtErr:     errors.New("containerd io timeout"),
			wantPhase: "Migrating",
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			snapID := "snap-rt-guard-1"
			rcName := tc.rc
			job := &batchv1.Job{
				ObjectMeta: metav1.ObjectMeta{Name: "rt-job", Namespace: "default", UID: "uid-rt-job"},
			}
			pod := &corev1.Pod{
				ObjectMeta: metav1.ObjectMeta{
					Name:      "rt-job-abc",
					Namespace: "default",
					UID:       "uid-1",
					Labels:    map[string]string{workload.LabelEnabled: "true", "batch.kubernetes.io/job-name": "rt-job"},
					Annotations: map[string]string{
						annMigrationName:                  "rt-job",
						annRestoreFrom:                    snapID,
						workload.AnnotationFallbackPolicy: workload.FallbackFail,
					},
					OwnerReferences: []metav1.OwnerReference{{
						APIVersion:         "batch/v1",
						Kind:               "Job",
						Name:               "rt-job",
						UID:                "uid-rt-job",
						Controller:         ptr.To(true),
						BlockOwnerDeletion: ptr.To(true),
					}},
				},
				Spec: corev1.PodSpec{
					NodeName:         "node-1",
					RuntimeClassName: &rcName,
					Containers:       []corev1.Container{{Name: "trainer", Image: "ubuntu:24.04"}},
				},
			}
			sm := &unstructured.Unstructured{
				Object: map[string]interface{}{
					"apiVersion": "hibernaut.gke.io/v1alpha1",
					"kind":       "Hibernaut",
					"metadata": map[string]interface{}{
						"name":      "rt-job",
						"namespace": "default",
						"ownerReferences": []interface{}{
							map[string]interface{}{"apiVersion": "batch/v1", "kind": "Job", "name": "rt-job", "uid": "uid-rt-job", "controller": true, "blockOwnerDeletion": true},
						},
					},
					"spec": map[string]interface{}{
						"workloadKind":   workload.KindJob,
						"workloadName":   "rt-job",
						"fallbackPolicy": workload.FallbackFail,
					},
					"status": map[string]interface{}{
						"phase":          "Migrating",
						"lastSnapshotID": snapID,
						"snapshotBucket": "test-bkt",
					},
				},
			}
			baseGCS, _ := newFakeAgentGCS(t, "test-bkt", "hibernaut")
			baseGCS = baseGCS.WithNamespace("default")
			fp := workload.ComputePodSecurityFingerprint(&pod.Spec)
			seedCustomManifestSnapshot(t, baseGCS, snapID, "trainer", strings.Join([]string{
				"artifact:",
				"  contentUID: " + snapID,
				"  containerName: trainer",
				"host:",
				"  cpuArch: amd64",
				"securityFingerprint: " + fp,
				"",
			}, "\n"), 128*1024)

			backendURL, _ := url.Parse(baseGCS.BaseURL)
			dlStarted := make(chan struct{})
			var dlStartOnce sync.Once
			dlCanceledCh := make(chan struct{})
			var dlCancelOnce sync.Once
			var manifestCount atomic.Int32
			gcsProxy := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				if r.Method == http.MethodGet && r.URL.Query().Get("alt") == "media" {
					unesc, _ := url.PathUnescape(r.URL.Path)
					if strings.HasSuffix(unesc, "/manifest.yaml") {
						if manifestCount.Add(1) > 1 {
							dlStartOnce.Do(func() { close(dlStarted) })
							<-r.Context().Done()
							dlCancelOnce.Do(func() { close(dlCanceledCh) })
							return
						}
					} else if strings.Contains(unesc, "/chunks/") || strings.Contains(unesc, ".chunk.") {
						dlStartOnce.Do(func() { close(dlStarted) })
						<-r.Context().Done()
						dlCancelOnce.Do(func() { close(dlCanceledCh) })
						return
					}
				}
				outURL := *r.URL
				outURL.Scheme = backendURL.Scheme
				outURL.Host = backendURL.Host
				req, _ := http.NewRequestWithContext(r.Context(), r.Method, outURL.String(), r.Body)
				resp, err := http.DefaultClient.Do(req)
				if err != nil {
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
			t.Cleanup(gcsProxy.Close)
			baseGCS.BaseURL = gcsProxy.URL

			var slotReleased atomic.Int32
			ctrlProxy := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				var raw map[string]interface{}
				_ = json.NewDecoder(r.Body).Decode(&raw)
				switch raw["action"] {
				case workload.ActionAcquireRestoreSlot:
					_ = json.NewEncoder(w).Encode(workload.RestoreSlotResponse{
						AgentActionResponse: internalauth.AgentActionResponse{OK: true},
						Granted:             true,
					})
				case workload.ActionReleaseRestoreSlot:
					slotReleased.Add(1)
					_ = json.NewEncoder(w).Encode(workload.RestoreSlotResponse{
						AgentActionResponse: internalauth.AgentActionResponse{OK: true},
						Granted:             true,
					})
				default:
					_ = json.NewEncoder(w).Encode(internalauth.AgentActionResponse{OK: true})
				}
			}))
			t.Cleanup(ctrlProxy.Close)
			tokFile := filepath.Join(t.TempDir(), "sa-tok")
			_ = os.WriteFile(tokFile, []byte("jwt"), 0o600)

			dc := dynamicfake.NewSimpleDynamicClientWithCustomListKinds(runtime.NewScheme(), listKinds, sm)
			agent := &HibernautAgent{
				cfg:                        &snapshottypes.AgentConfig{NodeName: "node-1", Storage: snapshottypes.StorageSpec{BasePath: t.TempDir()}},
				nodeName:                   "node-1",
				clientset:                  k8sfake.NewSimpleClientset(job, pod),
				dynClient:                  dc,
				gcsClient:                  baseGCS,
				localBucket:                "test-bkt",
				controllerServiceURL:       ctrlProxy.URL,
				customControllerHTTPClient: ctrlProxy.Client(),
				saTokenPath:                tokFile,
				activeSlotLeases:           make(map[string]*agentRestoreSlotLease),
				allowedRuntimeClasses:      tc.allowed,
				rt: &fakeRuntimeWithName{
					Runtime: &fakeTestRuntime{pid: 5555},
					name:    tc.rtName,
					err:     tc.rtErr,
					beforeFn: func() {
						select {
						case <-dlStarted:
						case <-time.After(3 * time.Second):
						}
					},
				},
				log: logr.Discard(),
			}
			agent.restorePodOnce(ctx, pod, snapID)
			if slotReleased.Load() != 1 {
				t.Fatalf("expected restore slot released exactly once, got %d", slotReleased.Load())
			}
			select {
			case <-dlCanceledCh:
			case <-time.After(3 * time.Second):
				t.Fatal("expected in-flight shared download to be canceled on runtime refusal")
			}
			gotSM, err := dc.Resource(hibernautGVR).Namespace("default").Get(ctx, "rt-job", metav1.GetOptions{})
			if err != nil {
				t.Fatalf("get hibernaut: %v", err)
			}
			phase, _, _ := unstructured.NestedString(gotSM.Object, "status", "phase")
			fr, _, _ := unstructured.NestedString(gotSM.Object, "status", "failureReason")
			if phase != tc.wantPhase || fr != tc.wantFailReason {
				t.Fatalf("got phase=%q failureReason=%q, want %q / %q", phase, fr, tc.wantPhase, tc.wantFailReason)
			}
		})
	}
}

func TestRDMAInfinibandDeviceTargetAndRootPIDGuard(t *testing.T) {
	for _, target := range []string{
		"/dev/infiniband/uverbs0",
		"/dev/infiniband/rdma_cm",
		"/dev/aperture_devices",
		"/dev/aperture_devices/ap0",
		"/dev/aperture_devices/ap0 (deleted)",
	} {
		if !isRDMAInfinibandDeviceTarget(target) {
			t.Fatalf("expected isRDMAInfinibandDeviceTarget=true for %q", target)
		}
	}
	if isRDMAInfinibandDeviceTarget("/dev/null") {
		t.Fatal("expected false for /dev/null")
	}
	for _, pid := range []int{-1, 0, 1} {
		if found, _, _, _ := scanProcessTreeRDMAFDsAtWithDeadline(t.TempDir(), pid, time.Now().Add(time.Second)); found {
			t.Fatalf("expected scanProcessTreeRDMAFDsAtWithDeadline to ignore rootPID=%d", pid)
		}
	}
}
