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
	"math"
	"net/http"
	"net/netip"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/go-logr/logr"
	"golang.org/x/sys/unix"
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
	k8stesting "k8s.io/client-go/testing"

	"github.com/ai-dynamo/snapshot/agent/pkg/executor"
	"github.com/ai-dynamo/snapshot/agent/pkg/nsmount"
	"github.com/ai-dynamo/snapshot/agent/pkg/restoreproxy"
	"github.com/ai-dynamo/snapshot/agent/pkg/types"
	"github.com/ai-dynamo/snapshot/api/compat"
	"github.com/gke-labs/hibernaut/pkg/gang"
	"github.com/gke-labs/hibernaut/pkg/gang/dataplane"
	"github.com/gke-labs/hibernaut/pkg/gang/gate"
	"github.com/gke-labs/hibernaut/pkg/gcsstore"
	"github.com/gke-labs/hibernaut/pkg/workload"
)

func attachTestGangRestoreSM(t *testing.T, a *HibernautAgent, pod *corev1.Pod, attempts, interruptions int64, incompatNodes []string) *dynamicfake.FakeDynamicClient {
	t.Helper()
	target, ok := resolvePodMigrationTarget(pod)
	if !ok || target.HibernautName == "" {
		t.Fatalf("resolvePodMigrationTarget failed for %s/%s", pod.Namespace, pod.Name)
	}
	status := map[string]any{
		"phase":                "Restoring",
		"lastSnapshotID":       "snap-1",
		"activePod":            pod.Name,
		"activePodUID":         string(pod.UID),
		"restoreAttempts":      attempts,
		"restoreInterruptions": interruptions,
	}
	if len(incompatNodes) > 0 {
		raw := make([]any, len(incompatNodes))
		for i, n := range incompatNodes {
			raw[i] = n
		}
		status["incompatibleRestoreNodes"] = raw
	}
	sm := &unstructured.Unstructured{Object: map[string]any{
		"apiVersion": "hibernaut.gke.io/v1alpha1",
		"kind":       "Hibernaut",
		"metadata":   map[string]any{"name": target.HibernautName, "namespace": pod.Namespace},
		"status":     status,
	}}
	listKinds := map[schema.GroupVersionResource]string{hibernautGVR: "HibernautList"}
	dyn := dynamicfake.NewSimpleDynamicClientWithCustomListKinds(runtime.NewScheme(), listKinds, sm)
	a.dynClient = dyn
	return dyn
}

func disableTestGCEMetadata(t *testing.T) {
	t.Helper()
	orig := gceMetadataBaseURL
	gceMetadataBaseURL = ""
	t.Cleanup(func() { gceMetadataBaseURL = orig })
}

func TestGangAfterRestoreSnapshotValidityAndBarrierFailures(t *testing.T) {
	disableTestGCEMetadata(t)
	t.Setenv("HIBERNAUT_MAX_RESTORE_ATTEMPTS_PER_SNAPSHOT", "2")
	t.Setenv("HIBERNAUT_RESTORE_RETRY_BASE_BACKOFF_MS", "1")
	t.Setenv("HIBERNAUT_RESTORE_RETRY_MAX_BACKOFF_MS", "1")

	origVerify := verifyProcessCmdInodeFn
	t.Cleanup(func() { verifyProcessCmdInodeFn = origVerify })

	activeStatus := gate.Status{
		Magic: gate.StatusMagic, Version: gate.StatusVersion,
		Entered: 5, Issued: 5, Waiting: 1, SyncedAt: 5,
		Flags: gang.GateFlagNCCLSeen,
	}

	cases := []struct {
		name      string
		attempts  int64
		wantValid bool
		setup     func(mgr *gangManager, st *gangPodState, sess *gangRestoreSession)
	}{
		{
			name: "socket_count_zero_retryable", attempts: 0, wantValid: true,
			setup: func(_ *gangManager, _ *gangPodState, sess *gangRestoreSession) {
				sess.manifest.SocketCount = 2
			},
		},
		{
			name: "socket_count_zero_terminal", attempts: 1, wantValid: false,
			setup: func(_ *gangManager, _ *gangPodState, sess *gangRestoreSession) {
				sess.manifest.SocketCount = 2
			},
		},
		{
			name: "mapped_gate_read_error_retryable", attempts: 0, wantValid: true,
			setup: func(mgr *gangManager, st *gangPodState, _ *gangRestoreSession) {
				st.hasGPU = true
				mgr.containerHostPIDsFn = func(context.Context, *corev1.Pod) []int { return []int{401} }
				mgr.readGateStatusFn = func(int) (gate.Status, bool, error) {
					return gate.Status{}, true, errors.New("transient status read error")
				}
			},
		},
		{
			name: "mapped_gate_read_error_terminal", attempts: 1, wantValid: false,
			setup: func(mgr *gangManager, st *gangPodState, _ *gangRestoreSession) {
				st.hasGPU = true
				mgr.containerHostPIDsFn = func(context.Context, *corev1.Pod) []int { return []int{401} }
				mgr.readGateStatusFn = func(int) (gate.Status, bool, error) {
					return gate.Status{}, true, errors.New("transient status read error")
				}
			},
		},
		{
			name: "untrusted_gate_file_always_invalid", attempts: 0, wantValid: false,
			setup: func(mgr *gangManager, st *gangPodState, _ *gangRestoreSession) {
				st.hasGPU = true
				mgr.containerHostPIDsFn = func(context.Context, *corev1.Pod) []int { return []int{401} }
				mgr.readGateStatusFn = func(int) (gate.Status, bool, error) {
					return gate.Status{}, true, fmt.Errorf("%w: digest mismatch", errUntrustedGateFile)
				}
			},
		},
		{
			name: "cmd_inode_mismatch_retryable", attempts: 0, wantValid: true,
			setup: func(mgr *gangManager, st *gangPodState, _ *gangRestoreSession) {
				st.hasGPU = true
				mgr.containerHostPIDsFn = func(context.Context, *corev1.Pod) []int { return []int{401} }
				mgr.readGateStatusFn = func(int) (gate.Status, bool, error) { return activeStatus, true, nil }
				verifyProcessCmdInodeFn = func(int, uint64, uint64) error { return errors.New("cmd inode mismatch") }
			},
		},
		{
			name: "cmd_inode_mismatch_terminal", attempts: 1, wantValid: false,
			setup: func(mgr *gangManager, st *gangPodState, _ *gangRestoreSession) {
				st.hasGPU = true
				mgr.containerHostPIDsFn = func(context.Context, *corev1.Pod) []int { return []int{401} }
				mgr.readGateStatusFn = func(int) (gate.Status, bool, error) { return activeStatus, true, nil }
				verifyProcessCmdInodeFn = func(int, uint64, uint64) error { return errors.New("cmd inode mismatch") }
			},
		},
		{
			name: "zero_verified_ranks_retryable", attempts: 0, wantValid: true,
			setup: func(mgr *gangManager, st *gangPodState, _ *gangRestoreSession) {
				st.hasGPU = true
				st.directive = &gang.Directive{V: 1, Gang: "g1", Gen: 2, Rev: 1, Phase: gang.PhaseResuming, Gate: gang.GateHold, Target: 5}
				mgr.containerHostPIDsFn = func(context.Context, *corev1.Pod) []int { return nil }
			},
		},
		{
			name: "zero_verified_ranks_terminal", attempts: 1, wantValid: false,
			setup: func(mgr *gangManager, st *gangPodState, _ *gangRestoreSession) {
				st.hasGPU = true
				st.directive = &gang.Directive{V: 1, Gang: "g1", Gen: 2, Rev: 1, Phase: gang.PhaseResuming, Gate: gang.GateHold, Target: 5}
				mgr.containerHostPIDsFn = func(context.Context, *corev1.Pod) []int { return nil }
			},
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			verifyProcessCmdInodeFn = func(int, uint64, uint64) error { return nil }
			mgr, st, sess := newTestGangRestoreSession(t, tc.name, 2)
			attachTestGangRestoreSM(t, mgr.agent, sess.pod, tc.attempts, 0, nil)
			tc.setup(mgr, st, sess)

			var mu sync.Mutex
			var reports []gang.ReportRequest
			mgr.reportFn = func(_ context.Context, req gang.ReportRequest) (gang.RPCResponse, int, error) {
				mu.Lock()
				reports = append(reports, req)
				mu.Unlock()
				return gang.RPCResponse{OK: true}, http.StatusOK, nil
			}

			if err := sess.AfterRestore(context.Background(), 0); err == nil {
				t.Fatal("expected AfterRestore error")
			}
			mu.Lock()
			defer mu.Unlock()
			if len(reports) != 1 || reports[0].State != gang.MemberFailed {
				t.Fatalf("expected 1 MemberFailed report, got %+v", reports)
			}
			if reports[0].SnapshotStillValid != tc.wantValid {
				t.Fatalf("SnapshotStillValid = %v, want %v (detail=%q)", reports[0].SnapshotStillValid, tc.wantValid, reports[0].Detail)
			}
		})
	}

	t.Run("initial_and_reack_member_restored_failure_reporting", func(t *testing.T) {
		for _, tc := range []struct {
			name       string
			reack      bool
			failCode   int
			failResp   gang.RPCResponse
			wantFailed int
		}{
			{
				name: "initial_400_reports_once", failCode: http.StatusBadRequest,
				failResp: gang.RPCResponse{Error: "bad request"}, wantFailed: 1,
			},
			{
				name: "initial_fenced_claim_silent", failCode: http.StatusConflict,
				failResp: gang.RPCResponse{Error: gang.ErrMsgClaimFenced}, wantFailed: 0,
			},
			{
				name: "initial_superseded_gen_silent", failCode: http.StatusConflict,
				failResp: gang.RPCResponse{
					Error:     "stale gen",
					Directive: &gang.Directive{V: 1, Gang: "g1", Gen: 3, Rev: 1, Phase: gang.PhaseForming, Gate: gang.GateOpen},
				},
				wantFailed: 0,
			},
			{
				name: "reack_400_reports_once", reack: true, failCode: http.StatusBadRequest,
				failResp: gang.RPCResponse{Error: "bad reack"}, wantFailed: 1,
			},
			{
				name: "reack_fenced_claim_silent", reack: true, failCode: http.StatusConflict,
				failResp: gang.RPCResponse{Error: gang.ErrMsgClaimFenced}, wantFailed: 0,
			},
		} {
			t.Run(tc.name, func(t *testing.T) {
				mgr, st, sess := newTestGangRestoreSession(t, tc.name, 2)
				attachTestGangRestoreSM(t, mgr.agent, sess.pod, 0, 0, nil)
				st.directive = &gang.Directive{V: 1, Gang: "g1", Gen: 2, Rev: 1, Phase: gang.PhaseResuming, Gate: gang.GateHold, ClaimEpoch: 1}
				mgr.restoreBarrierTimeout = 500 * time.Millisecond

				var mu sync.Mutex
				var restoredCalls int
				var failed []gang.ReportRequest
				mgr.reportFn = func(_ context.Context, req gang.ReportRequest) (gang.RPCResponse, int, error) {
					mu.Lock()
					defer mu.Unlock()
					if req.State == gang.MemberFailed {
						failed = append(failed, req)
						return gang.RPCResponse{OK: true}, http.StatusOK, nil
					}
					if req.State == gang.MemberRestored {
						restoredCalls++
						if tc.reack && restoredCalls == 1 {
							st.mu.Lock()
							st.directive = &gang.Directive{V: 1, Gang: "g1", Gen: 2, Rev: 2, Phase: gang.PhaseResuming, Gate: gang.GateHold, ClaimEpoch: 2}
							st.mu.Unlock()
							return gang.RPCResponse{
								OK:        true,
								Directive: &gang.Directive{V: 1, Gang: "g1", Gen: 2, Rev: 1, Phase: gang.PhaseResuming, Gate: gang.GateHold, ClaimEpoch: 1},
							}, http.StatusOK, nil
						}
						return tc.failResp, tc.failCode, fmt.Errorf("controller %d: %s", tc.failCode, tc.failResp.Error)
					}
					return gang.RPCResponse{OK: true}, http.StatusOK, nil
				}

				if err := sess.AfterRestore(context.Background(), 0); err == nil {
					t.Fatal("expected AfterRestore failure")
				}
				mu.Lock()
				defer mu.Unlock()
				if len(failed) != tc.wantFailed {
					t.Fatalf("MemberFailed count = %d, want %d (%+v)", len(failed), tc.wantFailed, failed)
				}
			})
		}
	})

	t.Run("report_pre_open_barrier_failure_interruption_caps", func(t *testing.T) {
		for _, tc := range []struct {
			name         string
			prevIntr     int64
			prevAttempts int64
			wantPreserve bool
		}{
			{name: "sixth_interruption_last_attempt_preserved", prevIntr: 5, prevAttempts: 1, wantPreserve: true},
			{name: "seventh_interruption_non_terminal_preserved", prevIntr: 6, prevAttempts: 0, wantPreserve: true},
			{name: "seventh_interruption_terminal_clears_both", prevIntr: 6, prevAttempts: 1, wantPreserve: false},
		} {
			t.Run(tc.name, func(t *testing.T) {
				mgr, st, sess := newTestGangRestoreSession(t, tc.name, 2)
				attachTestGangRestoreSM(t, mgr.agent, sess.pod, tc.prevAttempts, tc.prevIntr, nil)
				mgr.agent.preemptionDetectedAt = time.Now()
				st.directive = &gang.Directive{V: 1, Gang: "g1", Gen: 2, Rev: 1, Phase: gang.PhaseResuming, Gate: gang.GateHold}

				var got []gang.ReportRequest
				mgr.reportFn = func(_ context.Context, req gang.ReportRequest) (gang.RPCResponse, int, error) {
					got = append(got, req)
					return gang.RPCResponse{OK: true}, http.StatusOK, nil
				}
				canceledCtx, cancel := context.WithCancel(context.Background())
				cancel()
				sess.reportPreOpenBarrierFailure(canceledCtx, st.ident, "preempted", context.Canceled)
				if len(got) != 1 {
					t.Fatalf("expected 1 report, got %d", len(got))
				}
				if got[0].SnapshotStillValid != tc.wantPreserve || got[0].WaitTimeout != tc.wantPreserve {
					t.Fatalf("got SnapshotStillValid=%v WaitTimeout=%v, want both %v",
						got[0].SnapshotStillValid, got[0].WaitTimeout, tc.wantPreserve)
				}
			})
		}
	})

	t.Run("pre_restore_failure_routing_keep_pod_and_handoff", func(t *testing.T) {
		for _, tc := range []struct {
			name       string
			prevIntr   int64
			keepPod    bool
			wantKept   bool
			wantReport int
			wantValid  bool
		}{
			{name: "kept_on_shutdown_silent", prevIntr: 0, keepPod: true, wantKept: true, wantReport: 0},
			{name: "not_kept_on_seventh_interruption_reports", prevIntr: 6, keepPod: true, wantKept: false, wantReport: 1, wantValid: false},
			{name: "handoff_expired_reports", prevIntr: 1, keepPod: false, wantKept: false, wantReport: 1, wantValid: true},
		} {
			t.Run(tc.name, func(t *testing.T) {
				mgr, _, sess := newTestGangRestoreSession(t, tc.name, 2)
				pod := sess.pod.DeepCopy()
				mgr.agent.cfg.Storage.BasePath = t.TempDir()
				mgr.agent.clientset = k8sfake.NewSimpleClientset(pod)
				attachTestGangRestoreSM(t, mgr.agent, pod, 1, tc.prevIntr, nil)
				var reports []gang.ReportRequest
				mgr.reportFn = func(_ context.Context, req gang.ReportRequest) (gang.RPCResponse, int, error) {
					reports = append(reports, req)
					return gang.RPCResponse{OK: true}, http.StatusOK, nil
				}
				err := errors.New("agent shutdown or expired handoff")
				kept := mgr.agent.handlePreRestoreFailureWithGang(
					context.Background(), pod, "", "snap-1", "trainer", "0s",
					err, err, false, false, true, tc.keepPod,
				)
				if kept != tc.wantKept {
					t.Fatalf("kept = %v, want %v", kept, tc.wantKept)
				}
				if len(reports) != tc.wantReport {
					t.Fatalf("reports = %d, want %d (%+v)", len(reports), tc.wantReport, reports)
				}
				if tc.wantReport == 1 && (reports[0].State != gang.MemberFailed || reports[0].SnapshotStillValid != tc.wantValid) {
					t.Fatalf("unexpected report: %+v (wantValid=%v)", reports[0], tc.wantValid)
				}
			})
		}

		src, err := os.ReadFile("restore.go")
		if err != nil {
			t.Fatalf("read restore.go: %v", err)
		}
		text := string(src)
		cut := strings.Index(text, "defer gangRestore.Close()")
		if cut < 0 {
			t.Fatal("missing defer gangRestore.Close() in restore.go")
		}
		if strings.Contains(text[:cut], "handleRestoreAttemptFailureWithShutdown(") {
			t.Fatal("found direct handleRestoreAttemptFailureWithShutdown call before gangRestore.Close() in restore.go")
		}
	})
}

func TestGangZeroGPUCPUFeaturesRetryableHelper(t *testing.T) {
	disableTestGCEMetadata(t)
	t.Setenv("HIBERNAUT_MAX_RESTORE_ATTEMPTS_PER_SNAPSHOT", "2")
	t.Setenv("HIBERNAUT_RESTORE_RETRY_BASE_BACKOFF_MS", "1")
	t.Setenv("HIBERNAUT_RESTORE_RETRY_MAX_BACKOFF_MS", "1")

	cpuErr := compat.NewIncompatibleError(compat.GatePreflight, []compat.Mismatch{{
		Check: compat.CheckCPUFeatureSet, Source: "avx512f", Target: "avx2",
	}})
	kernelErr := compat.NewIncompatibleError(compat.GatePreflight, []compat.Mismatch{{
		Check: compat.Check("kernel-version"), Source: "6.6", Target: "6.1",
	}})
	gateErr := compat.NewIncompatibleError(compat.GatePreflight, []compat.Mismatch{{
		Check: checkNCCLGateSHA256, Source: "aaa", Target: "bbb",
	}})
	cuErr := compat.NewIncompatibleError(compat.GatePreflight, []compat.Mismatch{{
		Check: executor.CheckCuInterposeSHA256, Source: "aaa", Target: "bbb",
	}})
	secErr := &securityFingerprintMismatchError{snapshotID: "snap-1", sourceFP: "a", targetFP: "b"}
	rtErr := &unsupportedRuntimeError{reason: "gvisor unsupported"}

	basePod := makeAgentTestGangPod("cpu-0")
	basePod.UID = "u-cpu-0"

	gpuPod := basePod.DeepCopy()
	gpuPod.Spec.Containers[0].Resources.Limits = corev1.ResourceList{"nvidia.com/gpu": resource.MustParse("1")}

	barePod := basePod.DeepCopy()
	barePod.OwnerReferences = nil
	delete(barePod.Labels, "batch.kubernetes.io/job-name")
	delete(barePod.Labels, "batch.kubernetes.io/job-completion-index")
	barePod.Annotations[workload.AnnotationWorkloadKey] = "bare-cpu-0"
	if !isControllerlessKindPod(barePod) {
		t.Fatal("expected barePod to be recognized as controllerless Kind=Pod")
	}

	for _, tc := range []struct {
		name      string
		pod       *corev1.Pod
		err       error
		incompat  []string
		prevIntr  int64
		wantRetry bool
	}{
		{name: "retryable_at_distinct_6_intr_5", pod: basePod, err: cpuErr, incompat: []string{"n1", "n2", "n3", "n4", "n5"}, prevIntr: 5, wantRetry: true},
		{name: "same_node_dedup_stays_6", pod: basePod, err: cpuErr, incompat: []string{"n1", "n2", "n3", "n4", "n5", "node-1"}, prevIntr: 5, wantRetry: true},
		{name: "distinct_7_rejected", pod: basePod, err: cpuErr, incompat: []string{"n1", "n2", "n3", "n4", "n5", "n6"}, prevIntr: 0, wantRetry: false},
		{name: "prev_intr_6_rejected", pod: basePod, err: cpuErr, incompat: []string{"n1"}, prevIntr: 6, wantRetry: false},
		{name: "gpu_pod_rejected", pod: gpuPod, err: cpuErr, wantRetry: false},
		{name: "controllerless_rejected", pod: barePod, err: cpuErr, wantRetry: false},
		{name: "kernel_mismatch_rejected", pod: basePod, err: kernelErr, wantRetry: false},
		{name: "gate_sha_rejected", pod: basePod, err: gateErr, wantRetry: false},
		{name: "cuinterpose_rejected", pod: basePod, err: cuErr, wantRetry: false},
		{name: "security_fingerprint_rejected", pod: basePod, err: secErr, wantRetry: false},
		{name: "unsupported_runtime_rejected", pod: basePod, err: rtErr, wantRetry: false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			got, _, _ := canRetryZeroGPUCPUFeaturesMismatch(tc.pod, tc.err, tc.incompat, "node-1", tc.prevIntr)
			if got != tc.wantRetry {
				t.Fatalf("canRetryZeroGPUCPUFeaturesMismatch = %v, want %v", got, tc.wantRetry)
			}
		})
	}

	// End-to-end through handlePreRestoreFailureWithGang with restoreAttempts=1 (otherwise terminal).
	mgr, _, sess := newTestGangRestoreSession(t, "cpu-feat-e2e", 2)
	pod := sess.pod.DeepCopy()
	mgr.agent.cfg.Storage.BasePath = t.TempDir()
	mgr.agent.clientset = k8sfake.NewSimpleClientset(pod)
	attachTestGangRestoreSM(t, mgr.agent, pod, 1, 5, []string{"n1", "n2", "n3", "n4", "n5", "node-1"})
	var reports []gang.ReportRequest
	mgr.reportFn = func(_ context.Context, req gang.ReportRequest) (gang.RPCResponse, int, error) {
		reports = append(reports, req)
		return gang.RPCResponse{OK: true}, http.StatusOK, nil
	}
	mgr.agent.handlePreRestoreFailureWithGang(context.Background(), pod, "cid-1", "snap-1", "trainer", "1s", cpuErr, cpuErr, false, true, false, false)
	if len(reports) != 1 || !reports[0].SnapshotStillValid {
		t.Fatalf("expected SnapshotStillValid=true for exempt 0-GPU cpu-features mismatch, got %+v", reports)
	}
}

func TestGangDeferredResumeValidationAndOpenOrdering(t *testing.T) {
	origTimeout := deferredResumeTimeout
	origPoll := deferredResumePollInterval
	origSig := signalProcessFn
	origPGID := getProcessGroupIDFn
	origState := readHostPIDStateFn
	origStart := readHostPIDStartTimeFn
	t.Cleanup(func() {
		deferredResumeTimeout = origTimeout
		deferredResumePollInterval = origPoll
		signalProcessFn = origSig
		getProcessGroupIDFn = origPGID
		readHostPIDStateFn = origState
		readHostPIDStartTimeFn = origStart
	})
	deferredResumeTimeout = 40 * time.Millisecond
	deferredResumePollInterval = 5 * time.Millisecond
	readHostPIDStartTimeFn = nil

	makePod := func() *corev1.Pod {
		p := makeAgentTestGangPod("ray-0")
		p.UID = "u-ray-0"
		p.Status.ContainerStatuses = []corev1.ContainerStatus{{
			Name: "trainer", ContainerID: "containerd://cid-ray-0",
		}}
		return p
	}

	t.Run("root_only_fallback_rejected", func(t *testing.T) {
		pod := makePod()
		a := &HibernautAgent{rt: &fakeTestRuntime{pid: 999999}, log: logr.Discard()}
		mgr := &gangManager{agent: a, podsRootFD: -1}
		_, err := mgr.resolveDeferredResumeTargets(context.Background(), pod, 0, 0)
		if err == nil || !strings.Contains(err.Error(), "incomplete") {
			t.Fatalf("expected incomplete error on root-only fallback, got %v", err)
		}
	})

	t.Run("nonempty_incomplete_list_rejected", func(t *testing.T) {
		pod := makePod()
		a := &HibernautAgent{rt: &fakeTestRuntime{pid: 100}, log: logr.Discard()}
		mgr := &gangManager{
			agent:      a,
			podsRootFD: -1,
			containerHostPIDsStatusFn: func(context.Context, *corev1.Pod) ([]int, bool) {
				return []int{100, 201, 202}, true
			},
		}
		if err := mgr.resumeDeferredContainerPIDs(context.Background(), pod); err == nil || !strings.Contains(err.Error(), "incomplete") {
			t.Fatalf("expected incomplete error, got %v", err)
		}
	})

	t.Run("placeholder_lookup_failure_and_invalid_pid", func(t *testing.T) {
		for _, rt := range []*fakeTestRuntime{{err: errors.New("containerd down")}, {pid: 1}, {pid: 0}} {
			pod := makePod()
			a := &HibernautAgent{rt: rt, log: logr.Discard()}
			mgr := &gangManager{
				agent:               a,
				podsRootFD:          -1,
				containerHostPIDsFn: func(context.Context, *corev1.Pod) []int { return []int{201} },
			}
			if err := mgr.resumeDeferredContainerPIDs(context.Background(), pod); err == nil || !strings.Contains(err.Error(), "placeholder") {
				t.Fatalf("rt=%+v: expected placeholder error, got %v", rt, err)
			}
		}
	})

	t.Run("partial_pgid_failure_fails_closed", func(t *testing.T) {
		pod := makePod()
		a := &HibernautAgent{rt: &fakeTestRuntime{pid: 100}, log: logr.Discard()}
		mgr := &gangManager{
			agent:               a,
			podsRootFD:          -1,
			containerHostPIDsFn: func(context.Context, *corev1.Pod) []int { return []int{100, 201, 202} },
		}
		getProcessGroupIDFn = func(pid int) (int, error) { return pid, nil }
		signalProcessFn = func(pid int, _ unix.Signal) error {
			if pid == -202 {
				return unix.EPERM
			}
			return nil
		}
		readHostPIDStateFn = func(int) (string, bool, error) { return "R", true, nil }
		err := mgr.resumeDeferredContainerPIDs(context.Background(), pod)
		if err == nil || !errors.Is(err, unix.EPERM) {
			t.Fatalf("expected EPERM on failed pgid SIGCONT, got %v", err)
		}
	})

	t.Run("esrch_peer_plus_live_resumed_succeeds", func(t *testing.T) {
		pod := makePod()
		a := &HibernautAgent{rt: &fakeTestRuntime{pid: 100}, log: logr.Discard()}
		mgr := &gangManager{
			agent:               a,
			podsRootFD:          -1,
			containerHostPIDsFn: func(context.Context, *corev1.Pod) []int { return []int{100, 201, 202} },
		}
		getProcessGroupIDFn = func(pid int) (int, error) { return pid, nil }
		signalProcessFn = func(pid int, _ unix.Signal) error {
			if pid == 201 {
				return unix.ESRCH
			}
			return nil
		}
		readHostPIDStateFn = func(pid int) (string, bool, error) {
			if pid == 202 {
				return "S", true, nil
			}
			return "", false, nil
		}
		if err := mgr.resumeDeferredContainerPIDs(context.Background(), pod); err != nil {
			t.Fatalf("expected success with one exited peer and one live resumed, got %v", err)
		}
	})

	t.Run("target_stuck_in_state_T_fails", func(t *testing.T) {
		pod := makePod()
		a := &HibernautAgent{rt: &fakeTestRuntime{pid: 100}, log: logr.Discard()}
		mgr := &gangManager{
			agent:               a,
			podsRootFD:          -1,
			containerHostPIDsFn: func(context.Context, *corev1.Pod) []int { return []int{100, 201} },
		}
		getProcessGroupIDFn = func(pid int) (int, error) { return pid, nil }
		signalProcessFn = func(int, unix.Signal) error { return nil }
		readHostPIDStateFn = func(int) (string, bool, error) { return "T", true, nil }
		err := mgr.resumeDeferredContainerPIDs(context.Background(), pod)
		if err == nil || !strings.Contains(err.Error(), "state T") {
			t.Fatalf("expected state T error, got %v", err)
		}
	})

	t.Run("complete_open_rejects_incomplete_before_nft_and_signals_after_nft", func(t *testing.T) {
		dir := &gang.Directive{V: 1, Gang: "g1", Gen: 2, Rev: 3, Phase: gang.PhaseResuming, Gate: gang.GateOpen}

		// Incomplete target fails before applyRulesetFn and ModeOpen.
		mgr, st, sess := newTestGangRestoreSession(t, "open-incomp", 2)
		st.directive = dir
		sess.deferredResume = true
		sess.bindPlaceholderHostPID(100)
		mgr.containerHostPIDsStatusFn = func(context.Context, *corev1.Pod) ([]int, bool) {
			return []int{100, 201}, true
		}
		var applied atomic.Int32
		mgr.applyRulesetFn = func(*dataplane.NetNS, *dataplane.RulesetPlan) (bool, error) {
			applied.Add(1)
			return false, nil
		}
		var reports []gang.ReportRequest
		mgr.reportFn = func(_ context.Context, req gang.ReportRequest) (gang.RPCResponse, int, error) {
			reports = append(reports, req)
			return gang.RPCResponse{OK: true}, http.StatusOK, nil
		}
		if err := sess.completeOpen(context.Background(), st.netns, st.cidr, st.vip, st.ident, false, dir, true); err == nil {
			t.Fatal("expected completeOpen failure on incomplete PIDs")
		}
		if applied.Load() != 0 || st.openAppliedRev != 0 {
			t.Fatalf("expected nft/open skipped, applied=%d openAppliedRev=%d", applied.Load(), st.openAppliedRev)
		}
		if len(reports) != 1 || reports[0].State != gang.MemberFailed || reports[0].SnapshotStillValid {
			t.Fatalf("expected single MemberFailed(SnapshotStillValid=false), got %+v", reports)
		}

		// Complete target opens nft before sending SIGCONT, then reports MemberOpen.
		mgr2, st2, sess2 := newTestGangRestoreSession(t, "open-ok", 2)
		st2.directive = dir
		sess2.deferredResume = true
		sess2.bindPlaceholderHostPID(100)
		mgr2.containerHostPIDsStatusFn = func(context.Context, *corev1.Pod) ([]int, bool) {
			return []int{100, 201, 202}, false
		}
		var mu sync.Mutex
		var order []string
		rec := func(ev string) {
			mu.Lock()
			order = append(order, ev)
			mu.Unlock()
		}
		mgr2.applyRulesetFn = func(*dataplane.NetNS, *dataplane.RulesetPlan) (bool, error) {
			rec("nft")
			return false, nil
		}
		getProcessGroupIDFn = func(pid int) (int, error) { return pid, nil }
		signalProcessFn = func(pid int, sig unix.Signal) error {
			if sig == unix.SIGCONT && pid > 0 {
				rec("sigcont")
			}
			return nil
		}
		readHostPIDStateFn = func(int) (string, bool, error) { return "R", true, nil }
		mgr2.reportFn = func(_ context.Context, req gang.ReportRequest) (gang.RPCResponse, int, error) {
			rec(string(req.State))
			return gang.RPCResponse{OK: true}, http.StatusOK, nil
		}
		if err := sess2.completeOpen(context.Background(), st2.netns, st2.cidr, st2.vip, st2.ident, false, dir, true); err != nil {
			t.Fatalf("expected completeOpen success, got %v", err)
		}
		nftIdx := slices.Index(order, "nft")
		sigIdx := slices.Index(order, "sigcont")
		openIdx := slices.Index(order, string(gang.MemberOpen))
		if nftIdx < 0 || sigIdx < 0 || openIdx < 0 || !(nftIdx < sigIdx && sigIdx < openIdx) {
			t.Fatalf("expected order nft < sigcont < MemberOpen, got %v", order)
		}
		if !sess2.resumed {
			t.Fatal("expected sess2.resumed=true")
		}
	})
}

func TestGangRestoreHeartbeatCeilingAndBarrierMargin(t *testing.T) {
	for _, k := range []string{
		"HIBERNAUT_RESTORE_QUEUE_TIMEOUT_SECONDS",
		restoreproxy.RestoreQueueTimeoutSecondsEnv,
		"HIBERNAUT_MAX_RESTORE_TIMEOUT_SECONDS",
		restoreproxy.MaxRestoreTimeoutSecondsEnv,
		"HIBERNAUT_RESTORE_TIMEOUT_STRICT",
	} {
		t.Setenv(k, "")
	}
	mgr, st, sess := newTestGangRestoreSession(t, "ceiling", 2)
	a := mgr.agent
	plainPod := &corev1.Pod{ObjectMeta: metav1.ObjectMeta{Name: "plain", Namespace: "default"}}
	base := a.computeRestoreHeartbeatCeilingSeconds()
	if base != 5400 {
		t.Fatalf("default base ceiling = %d, want 5400", base)
	}
	if got := a.computeRestoreHeartbeatCeilingSecondsForPod(plainPod); got != base {
		t.Fatalf("single-node ceiling = %d, want %d", got, base)
	}
	if got := a.computeRestoreHeartbeatCeilingSecondsForPod(sess.pod); got != base+1800 {
		t.Fatalf("default gang ceiling = %d, want %d", got, base+1800)
	}
	for _, tc := range []struct {
		sec  int64
		want int64
	}{
		{sec: int64((75 * time.Minute) / time.Second), want: 14400},
		{sec: int64((2 * time.Hour) / time.Second), want: 14400},
		{sec: math.MaxInt64, want: 14400},
	} {
		st.mu.Lock()
		st.directive = &gang.Directive{V: 1, Gang: "g1", Gen: 2, Rev: 1, Phase: gang.PhaseSuspended, RestoreBarrierTimeoutSec: tc.sec}
		st.mu.Unlock()
		if got := a.computeRestoreHeartbeatCeilingSecondsForPod(sess.pod); got != tc.want {
			t.Fatalf("barrierSec=%d: ceiling = %d, want %d", tc.sec, got, tc.want)
		}
	}

	now := time.Now()
	st.mu.Lock()
	st.directive = &gang.Directive{V: 1, Gang: "g1", Gen: 2, Rev: 1, Phase: gang.PhaseSuspended, RestoreBarrierTimeoutSec: int64((2 * time.Hour) / time.Second)}
	st.mu.Unlock()

	sess.proxyWaitStartedAt = now.Add(-91 * time.Minute)
	if got := sess.barrierWaitTimeout(now); got != 2*time.Hour {
		t.Fatalf("91m elapsed with 2h barrier: got %v, want 2h", got)
	}
	sess.proxyWaitStartedAt = now.Add(-3 * time.Hour)
	if got := sess.barrierWaitTimeout(now); got != 59*time.Minute+30*time.Second {
		t.Fatalf("3h elapsed with 2h barrier: got %v, want 59m30s", got)
	}
	sess.proxyWaitStartedAt = now.Add(-3*time.Hour - 59*time.Minute - 30*time.Second)
	if got := sess.barrierWaitTimeout(now); got != 0 {
		t.Fatalf("3h59m30s elapsed: got %v, want 0", got)
	}

	mgr.reportFn = func(ctx context.Context, req gang.ReportRequest) (gang.RPCResponse, int, error) {
		if req.State == gang.MemberFailed {
			return gang.RPCResponse{OK: true}, http.StatusOK, nil
		}
		return gang.RPCResponse{}, 0, ctx.Err()
	}
	if err := sess.WaitForRestoreGo(context.Background()); !errors.Is(err, errGangRestoreWaitTimeout) {
		t.Fatalf("expected errGangRestoreWaitTimeout at proxy margin, got %v", err)
	}
}

func TestGangPromotionOutcomeReporting(t *testing.T) {
	listKinds := map[schema.GroupVersionResource]string{hibernautGVR: "HibernautList"}
	idxBytes, err := json.Marshal(gcsstore.SnapshotIndex{
		ContentUID:    "snap-rec",
		ContainerName: "trainer",
		Namespace:     "default",
		TotalBytes:    256,
		TotalChunks:   2,
		Files: []gcsstore.FileEntry{
			{RelPath: "manifest.yaml", Size: 128},
			{RelPath: "pstree.img", Size: 128},
		},
	})
	if err != nil {
		t.Fatal(err)
	}

	for _, tc := range []struct {
		name        string
		status      map[string]any
		failUpdate  bool
		wantOutcome promoteOutcome
		wantStates  []gang.MemberState
	}{
		{
			name: "succeeded_reports_committed",
			status: map[string]any{
				"phase": "Snapshotting", "activePod": "run-0", "activePodUID": "uid-run-0",
				"inProgressSnapshotID": "snap-rec", "currentNode": "node-0",
			},
			wantOutcome: promoteSucceeded,
			wantStates:  []gang.MemberState{gang.MemberCommitted},
		},
		{
			name: "aborted_by_watchdog_reports_failed_only",
			status: map[string]any{
				"phase": "Failed", "activePod": "run-0", "activePodUID": "uid-run-0",
				"inProgressSnapshotID": "snap-rec", "currentNode": "node-0",
			},
			wantOutcome: promoteAbortedByWatchdog,
			wantStates:  []gang.MemberState{gang.MemberFailed},
		},
		{
			name: "superseded_reports_neither",
			status: map[string]any{
				"phase": "Running", "activePod": "run-0", "activePodUID": "uid-other",
				"currentNode": "node-1",
			},
			wantOutcome: promoteSuperseded,
			wantStates:  nil,
		},
		{
			name: "transient_failure_reports_neither",
			status: map[string]any{
				"phase": "Snapshotting", "activePod": "run-0", "activePodUID": "uid-run-0",
				"inProgressSnapshotID": "snap-rec", "currentNode": "node-0",
			},
			failUpdate:  true,
			wantOutcome: promoteFailedTransient,
			wantStates:  nil,
		},
	} {
		for _, recoveredPath := range []bool{false, true} {
			sub := tc.name
			if recoveredPath {
				sub += "_recovered"
			}
			t.Run(sub, func(t *testing.T) {
				pod, _ := makeAgentGCDeferPodAndSM(true, true)
				pod.Annotations[gang.AnnGangGen] = "3"
				sm := &unstructured.Unstructured{Object: map[string]any{
					"apiVersion": "hibernaut.gke.io/v1alpha1",
					"kind":       "Hibernaut",
					"metadata":   map[string]any{"name": "sts-run-0", "namespace": "default"},
					"status":     tc.status,
				}}
				dyn := dynamicfake.NewSimpleDynamicClientWithCustomListKinds(runtime.NewScheme(), listKinds, sm.DeepCopy())
				if tc.failUpdate {
					dyn.PrependReactor("update", "hibernauts", func(k8stesting.Action) (bool, runtime.Object, error) {
						return true, nil, apierrors.NewServiceUnavailable("apiserver busy")
					})
				}
				_, cli := newAgentDeleteFakeGCS(t, "bkt-a", map[string][]byte{
					"hibernaut/ns/default/snap-rec/trainer/gcs-index.json": idxBytes,
				}, 0)
				a := &HibernautAgent{
					cfg:       &types.AgentConfig{NodeName: "node-0", Storage: types.StorageSpec{BasePath: t.TempDir()}},
					nodeName:  "node-0",
					clientset: k8sfake.NewSimpleClientset(pod),
					dynClient: dyn,
					gcsClient: cli,
					log:       logr.Discard(),
				}
				ident, _ := parsePodGangIdentity(pod)
				st, err := newGangPodState(pod, ident)
				if err != nil {
					t.Fatal(err)
				}
				var mu sync.Mutex
				var states []gang.MemberState
				mgr := &gangManager{
					agent:      a,
					podsRootFD: -1,
					pods:       map[string]*gangPodState{string(pod.UID): st},
					reportFn: func(_ context.Context, req gang.ReportRequest) (gang.RPCResponse, int, error) {
						mu.Lock()
						states = append(states, req.State)
						mu.Unlock()
						return gang.RPCResponse{OK: true}, http.StatusOK, nil
					},
				}
				a.gangMgr = mgr
				cut := &gangCutSession{mgr: mgr, st: st, pod: pod, cutGen: 3}
				var earlyPersisted atomic.Bool
				earlyPersisted.Store(true)
				earlyDone := make(chan struct{})
				close(earlyDone)
				intent := captureIntent{shouldCapture: true, disownPod: false, postPhase: "Migrating", reasonLabel: "SimulatedPreemption"}

				if recoveredPath {
					ok := a.handleFailedCheckpointOrUploadWithGang(
						context.Background(), pod, "snap-rec", "bkt-a", "", "", "", "", "", "trainer", "",
						nil, true, time.Now().Add(-time.Second), intent, errors.New("late rpc error"),
						&earlyPersisted, earlyDone, cut,
					)
					if !ok {
						t.Fatal("expected recovered=true")
					}
				} else {
					skipped, outcome := a.promoteCommittedCaptureDetailed(
						context.Background(), pod, "snap-rec", "bkt-a", "", "", "", "", "trainer",
						time.Now().Add(-time.Second), 100*time.Millisecond, 256, 1.0, "",
						intent, &earlyPersisted, earlyDone, gangBeforeDeleteHook(cut, "snap-rec"), nil,
					)
					if outcome != tc.wantOutcome {
						t.Fatalf("outcome = %v, want %v", outcome, tc.wantOutcome)
					}
					_, _, _ = a.finishGangAfterPromotion(context.Background(), pod, cut, "snap-rec", skipped, outcome)
				}
				mu.Lock()
				defer mu.Unlock()
				if !slices.Equal(states, tc.wantStates) {
					t.Fatalf("reported states = %v, want %v", states, tc.wantStates)
				}
			})
		}
	}
}

func TestGangRestoreGenGuardsOwnVIPOpenDispositionAndSilentGPUGating(t *testing.T) {
	t.Run("stale_gen_resuming_ignored_in_after_restore", func(t *testing.T) {
		for _, gateMode := range []string{gang.GateHold, gang.GateOpen} {
			mgr, st, sess := newTestGangRestoreSession(t, "stale-"+gateMode, 3)
			mgr.restoreBarrierTimeout = 40 * time.Millisecond
			st.directive = &gang.Directive{V: 1, Gang: "g1", Gen: 2, Rev: 9, Phase: gang.PhaseResuming, Gate: gateMode}
			var applied atomic.Int32
			mgr.applyRulesetFn = func(*dataplane.NetNS, *dataplane.RulesetPlan) (bool, error) {
				applied.Add(1)
				return false, nil
			}
			var mu sync.Mutex
			var states []gang.MemberState
			mgr.reportFn = func(_ context.Context, req gang.ReportRequest) (gang.RPCResponse, int, error) {
				mu.Lock()
				states = append(states, req.State)
				mu.Unlock()
				return gang.RPCResponse{OK: true}, http.StatusOK, nil
			}
			err := sess.AfterRestore(context.Background(), 0)
			if !errors.Is(err, errGangRestoreWaitTimeout) {
				t.Fatalf("gate=%s: expected timeout ignoring stale gen 2, got %v", gateMode, err)
			}
			if applied.Load() != 0 {
				t.Fatalf("gate=%s: expected 0 nft applies for stale gen 2, got %d", gateMode, applied.Load())
			}
			mu.Lock()
			hasBad := slices.Contains(states, gang.MemberMapped) || slices.Contains(states, gang.MemberOpen)
			mu.Unlock()
			if hasBad {
				t.Fatalf("gate=%s: stale gen 2 triggered mapped/open: %v", gateMode, states)
			}
		}
	})

	t.Run("validate_manifest_own_vip", func(t *testing.T) {
		for _, tc := range []struct {
			own     string
			want    string
			wantErr bool
		}{
			{own: "", want: "198.18.0.1", wantErr: false},
			{own: "198.18.0.1", want: "198.18.0.1", wantErr: false},
			{own: "::ffff:198.18.0.1", want: "198.18.0.1", wantErr: false},
			{own: "198.18.0.2", want: "198.18.0.1", wantErr: true},
			{own: "fd00::1", want: "198.18.0.1", wantErr: true},
			{own: "not-an-ip", want: "198.18.0.1", wantErr: true},
		} {
			err := validateGangManifestForRestore(
				&types.GangManifest{ID: "g1", Gen: 1, VIPCIDR: gang.DefaultVIPCIDR, OwnVIP: tc.own},
				"", "g1", 1, gang.DefaultVIPCIDR, tc.want, false, false, "",
			)
			if (err != nil) != tc.wantErr {
				t.Fatalf("own=%q want=%q: err=%v wantErr=%v", tc.own, tc.want, err, tc.wantErr)
			}
		}
	})

	t.Run("report_member_open_unified_cached_and_409", func(t *testing.T) {
		openDir := &gang.Directive{V: 1, Gang: "g1", Gen: 2, Rev: 4, Phase: gang.PhaseResuming, Gate: gang.GateOpen}
		for _, tc := range []struct {
			name    string
			cur     *gang.Directive
			wantErr bool
		}{
			{name: "same_gen_running", cur: &gang.Directive{V: 1, Gang: "g1", Gen: 2, Rev: 5, Phase: gang.PhaseRunning}, wantErr: false},
			{name: "same_gen_aborting", cur: &gang.Directive{V: 1, Gang: "g1", Gen: 2, Rev: 5, Phase: gang.PhaseAborting}, wantErr: true},
			{name: "next_gen_quiescing", cur: &gang.Directive{V: 1, Gang: "g1", Gen: 3, Rev: 1, Phase: gang.PhaseQuiescing}, wantErr: false},
			{name: "next_gen_cutting", cur: &gang.Directive{V: 1, Gang: "g1", Gen: 3, Rev: 2, Phase: gang.PhaseCutting}, wantErr: false},
			{name: "next_gen_forming", cur: &gang.Directive{V: 1, Gang: "g1", Gen: 3, Rev: 1, Phase: gang.PhaseForming}, wantErr: true},
			{name: "next_gen_aborting", cur: &gang.Directive{V: 1, Gang: "g1", Gen: 3, Rev: 1, Phase: gang.PhaseAborting}, wantErr: true},
		} {
			// Cached directive path.
			mgr, st, sess := newTestGangRestoreSession(t, "open-cache-"+tc.name, 2)
			st.directive = tc.cur
			mgr.reportFn = func(context.Context, gang.ReportRequest) (gang.RPCResponse, int, error) {
				t.Fatalf("cached %s should not call reportFn", tc.name)
				return gang.RPCResponse{}, 0, nil
			}
			if err := sess.reportMemberOpenWithRetry(context.Background(), st.ident, openDir); (err != nil) != tc.wantErr {
				t.Fatalf("cached %s: err=%v wantErr=%v", tc.name, err, tc.wantErr)
			}

			// 409 conflict response path.
			mgr2, st2, sess2 := newTestGangRestoreSession(t, "open-409-"+tc.name, 2)
			st2.directive = openDir
			mgr2.reportFn = func(context.Context, gang.ReportRequest) (gang.RPCResponse, int, error) {
				return gang.RPCResponse{Directive: tc.cur, Error: "conflict"}, http.StatusConflict, errors.New("conflict")
			}
			if err := sess2.reportMemberOpenWithRetry(context.Background(), st2.ident, openDir); (err != nil) != tc.wantErr {
				t.Fatalf("409 %s: err=%v wantErr=%v", tc.name, err, tc.wantErr)
			}
		}
	})

	t.Run("gang_before_restore_invalid_identity_and_silent_gpu_ray_gate", func(t *testing.T) {
		origSHA := localGateLibrarySHA256Fn
		localGateLibrarySHA256Fn = func() string { return "node-sha" }
		t.Cleanup(func() { localGateLibrarySHA256Fn = origSHA })

		gpuPod := makeAgentTestGangPod("train-silent-0")
		gpuPod.UID = k8stypes.UID("u-silent-0")
		gpuPod.Status.PodIP = "10.1.0.9"
		gpuPod.Status.PodIPs = []corev1.PodIP{{IP: "10.1.0.9"}}
		gpuPod.Spec.Containers[0].Resources.Limits = corev1.ResourceList{"nvidia.com/gpu": resource.MustParse("1")}

		base := t.TempDir()
		emptySHAGang := &types.GangManifest{ID: "g1", Gen: 1, VIPCIDR: gang.DefaultVIPCIDR, OwnVIP: "198.18.0.1", SilentGPU: true}
		writeTestGangArtifact(t, base, "snap-silent-empty", "trainer", gpuPod, emptySHAGang)
		artDir, err := nsmount.ResolveArtifactPath(base, "snap-silent-empty", "trainer")
		if err != nil {
			t.Fatal(err)
		}
		rawManifest, err := os.ReadFile(filepath.Join(artDir, "manifest.yaml"))
		if err != nil {
			t.Fatal(err)
		}
		withSHAGang := &types.GangManifest{ID: "g1", Gen: 1, VIPCIDR: gang.DefaultVIPCIDR, OwnVIP: "198.18.0.1", SilentGPU: true, GateSHA256: "node-sha"}
		writeTestGangArtifact(t, base, "snap-silent-sha", "trainer", gpuPod, withSHAGang)

		_, cli := newAgentDeleteFakeGCS(t, "bkt-a", map[string][]byte{
			"hibernaut/ns/default/snap-silent-empty/trainer/files/manifest.yaml": rawManifest,
		}, 0)
		a := &HibernautAgent{
			cfg:       &types.AgentConfig{NodeName: "node-0", Storage: types.StorageSpec{BasePath: base}, Restore: types.RestoreSpec{SkipCompatCheck: true}},
			gcsClient: cli,
			log:       logr.Discard(),
		}
		mgr := &gangManager{
			agent:      a,
			rayEnabled: false,
			podsRootFD: -1,
			pods:       make(map[string]*gangPodState),
			ensureDataplaneFn: func(_ context.Context, st *gangPodState, _ *corev1.Pod, _ bool) error {
				st.mu.Lock()
				st.netns = openTestDummyNetNS(t)
				st.cmdPage = openTestCmdPage(t)
				st.podIP = netip.MustParseAddr("10.1.0.9")
				st.uplink = dataplane.UplinkInfo{Name: "eth0", MTU: 1460}
				st.mu.Unlock()
				return nil
			},
		}
		a.gangMgr = mgr

		// Invalid gang identity (missing index) produces a clean error without %!w(<nil>).
		badPod := gpuPod.DeepCopy()
		delete(badPod.Annotations, gang.AnnGangIndex)
		_, badErr := a.gangBeforeRestore(context.Background(), badPod, "snap-silent-sha", "trainer")
		if badErr == nil || strings.Contains(badErr.Error(), "%!w(") || !strings.Contains(badErr.Error(), "gang identity") {
			t.Fatalf("expected clean invalid gang identity error, got %v", badErr)
		}

		m := &types.CheckpointManifest{
			Artifact:            types.ArtifactManifest{ContentUID: "snap-silent-empty", ContainerName: "trainer"},
			SecurityFingerprint: workload.ComputePodSecurityFingerprint(&gpuPod.Spec),
			Gang:                emptySHAGang,
		}
		if err := a.verifyManifestCompatibilityWithSM(context.Background(), gpuPod, m, true, nil); !isNCCLGateIncompatibleError(err) {
			t.Fatalf("verifyManifestCompatibilityWithSM (Ray off): expected gate incompat, got %v", err)
		}
		if err := a.preflightRemoteManifestCompatibilityForPodWithSM(context.Background(), gpuPod, nil, a.clientForPodAndBucket(gpuPod, "bkt-a"), "snap-silent-empty", "trainer"); !isNCCLGateIncompatibleError(err) {
			t.Fatalf("preflightRemoteManifestCompatibilityForPodWithSM (Ray off): expected gate incompat, got %v", err)
		}
		if _, err := a.gangBeforeRestore(context.Background(), gpuPod, "snap-silent-empty", "trainer"); !isNCCLGateIncompatibleError(err) {
			t.Fatalf("gangBeforeRestore (Ray off): expected gate incompat, got %v", err)
		}

		// Even with a matching GateSHA256, sess.silentGPU stays false when Ray is disabled.
		sess, err := a.gangBeforeRestore(context.Background(), gpuPod, "snap-silent-sha", "trainer")
		if err != nil {
			t.Fatalf("gangBeforeRestore with matching SHA: %v", err)
		}
		if sess.silentGPU {
			sess.Close()
			t.Fatal("expected sess.silentGPU=false when Ray is disabled")
		}
		sess.Close()

		// Enabling Ray permits empty GateSHA256 and sets sess.silentGPU=true.
		mgr.rayEnabled = true
		if err := a.verifyManifestCompatibilityWithSM(context.Background(), gpuPod, m, true, nil); err != nil {
			t.Fatalf("verifyManifestCompatibilityWithSM (Ray on): %v", err)
		}
		if err := a.preflightRemoteManifestCompatibilityForPodWithSM(context.Background(), gpuPod, nil, a.clientForPodAndBucket(gpuPod, "bkt-a"), "snap-silent-empty", "trainer"); err != nil {
			t.Fatalf("preflightRemoteManifestCompatibilityForPodWithSM (Ray on): %v", err)
		}
		sessRay, err := a.gangBeforeRestore(context.Background(), gpuPod, "snap-silent-empty", "trainer")
		if err != nil {
			t.Fatalf("gangBeforeRestore (Ray on): %v", err)
		}
		defer sessRay.Close()
		if !sessRay.silentGPU {
			t.Fatal("expected sessRay.silentGPU=true when Ray is enabled")
		}
	})
}
