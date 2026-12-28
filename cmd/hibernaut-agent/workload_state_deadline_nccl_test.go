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
	"errors"
	"fmt"
	"net/http"
	"net/netip"
	"os"
	"path/filepath"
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
	dynamicfake "k8s.io/client-go/dynamic/fake"
	k8sfake "k8s.io/client-go/kubernetes/fake"
	k8stesting "k8s.io/client-go/testing"
	"k8s.io/utils/ptr"

	"github.com/ai-dynamo/snapshot/agent/pkg/executor"
	snapshotruntime "github.com/ai-dynamo/snapshot/agent/pkg/runtime"
	"github.com/ai-dynamo/snapshot/agent/pkg/types"
	"github.com/ai-dynamo/snapshot/api/compat"
	"github.com/gke-labs/hibernaut/pkg/gang"
	"github.com/gke-labs/hibernaut/pkg/gang/dataplane"
	"github.com/gke-labs/hibernaut/pkg/gang/gate"
	"github.com/gke-labs/hibernaut/pkg/gcsstore"
	"github.com/gke-labs/hibernaut/pkg/workload"
)

func TestAgentWorkloadStateV2FailedPrevResetAndFallbackGuards(t *testing.T) {
	ctx := context.Background()
	origSleep := restoreBackoffSleepFn
	restoreBackoffSleepFn = func(context.Context, time.Duration) error { return nil }
	t.Cleanup(func() { restoreBackoffSleepFn = origSleep })

	snapP := workload.FormatShardedSnapshotID("ag-job-0", time.Unix(1797002000, 0))
	snapN := workload.FormatShardedSnapshotID("ag-job-0", time.Unix(1797002100, 0))

	t.Run("failed_prev_retains_restore_target_and_pending_short_circuits", func(t *testing.T) {
		for _, tc := range []struct {
			name      string
			attempted string
			failErr   error
			policy    string
			wantRT    string
			addNode   bool
		}{
			{
				name:      "attempts_prev_fail",
				attempted: snapP,
				failErr:   errors.New("restore boom"),
				policy:    workload.FallbackFail,
				wantRT:    snapP,
			},
			{
				name:      "secfp_prev_fail",
				attempted: snapP,
				failErr:   &securityFingerprintMismatchError{snapshotID: snapP, sourceFP: "a", targetFP: "b"},
				policy:    workload.FallbackFail,
				wantRT:    snapP,
			},
			{
				name:      "abi_skew_prev_fail",
				attempted: snapP,
				failErr: compat.NewIncompatibleError(compat.GatePreflight, []compat.Mismatch{{
					Check: compat.CheckKernelVersion, Source: "6.6.1", Target: "6.12.1",
				}}),
				policy:  workload.FallbackFail,
				wantRT:  snapP,
				addNode: true,
			},
			{
				name:      "attempts_n_fail",
				attempted: snapN,
				failErr:   errors.New("restore boom"),
				policy:    workload.FallbackFail,
				wantRT:    "",
			},
			{
				name:      "attempts_prev_cold_restart",
				attempted: snapP,
				failErr:   errors.New("restore boom"),
				policy:    workload.FallbackColdRestart,
				wantRT:    "",
			},
		} {
			t.Run(tc.name, func(t *testing.T) {
				agent, _, pod, target := newAgentWorkloadStateV2Fixture(t, "fp-"+strings.ReplaceAll(tc.name, "_", "-"), snapN, 5, nil)
				pod.Annotations[annRestoreFrom] = tc.attempted
				pod.Annotations[workload.AnnotationFallbackPolicy] = tc.policy
				if tc.addNode {
					_, _ = agent.clientset.CoreV1().Nodes().Create(ctx, &corev1.Node{
						ObjectMeta: metav1.ObjectMeta{Name: "node-1"},
						Status: corev1.NodeStatus{
							Conditions: []corev1.NodeCondition{{Type: corev1.NodeReady, Status: corev1.ConditionTrue}},
							NodeInfo:   corev1.NodeSystemInfo{KernelVersion: "6.12.1"},
						},
					}, metav1.CreateOptions{})
				}
				sm, _ := agent.dynClient.Resource(hibernautGVR).Namespace("default").Get(ctx, target.HibernautName, metav1.GetOptions{})
				_ = unstructured.SetNestedField(sm.Object, snapP, "status", "previousSnapshotID")
				_ = unstructured.SetNestedField(sm.Object, "mk-bkt", "status", "previousSnapshotBucket")
				if tc.attempted == snapP {
					_ = unstructured.SetNestedField(sm.Object, snapP, "status", "restoreTargetSnapshotID")
				}
				_, _ = agent.dynClient.Resource(hibernautGVR).Namespace("default").UpdateStatus(ctx, sm, metav1.UpdateOptions{})

				agent.handleRestoreAttemptFailure(ctx, pod.DeepCopy(), "", tc.attempted, "trainer", "10ms", tc.failErr, false, false, true)
				got, _ := agent.dynClient.Resource(hibernautGVR).Namespace("default").Get(ctx, target.HibernautName, metav1.GetOptions{})
				rt, _, _ := unstructured.NestedString(got.Object, "status", "restoreTargetSnapshotID")
				exh, _, _ := unstructured.NestedString(got.Object, "status", "exhaustedSnapshotID")
				if rt != tc.wantRT || exh != snapN {
					t.Fatalf("got restoreTarget=%q exhausted=%q, want restoreTarget=%q exhausted=%q", rt, exh, tc.wantRT, snapN)
				}
				if tc.policy == workload.FallbackFail && tc.wantRT == snapP {
					resolved, _, _, _, ready, shouldCold := agent.resolvePendingRestoreInfo(ctx, pod, pendingRestorePrefix+snapN)
					if resolved != "" || !ready || !shouldCold {
						t.Fatalf("expected Failed CR to short-circuit pending resolution, got resolved=%q ready=%v shouldCold=%v",
							resolved, ready, shouldCold)
					}
				}
			})
		}
	})

	t.Run("put_only_outage_on_sixth_charge_stamps_active_fallback_exhausted_n", func(t *testing.T) {
		agent, _, pod, target := newAgentWorkloadStateV2Fixture(t, "outage-n6", snapN, 5, map[string]string{
			workload.AnnotationHydratedRestoreSnapshot: snapN,
			workload.AnnotationHydratedRestoreAttempts: "5",
		})
		gcsCli, fakeGCS := newFakeAgentGCS(t, "mk-bkt", "hibernaut")
		gcsCli.NamespaceIsolation = true
		gcsCli.RetryMaxAttempts = 1
		gcsCli.SetManifestHMACKey([]byte("agent-v2-hmac-key-01234567890123"), true)
		agent.gcsClient = gcsCli
		seedAgentCommittedSnapshot(t, gcsCli, "default", snapP, "trainer", 128)
		if _, err := gcsCli.SaveWorkloadStateWithOptions(ctx, gcsstore.WorkloadState{
			LogicalKey: target.LogicalKey, Namespace: "default", WorkloadKind: workload.KindJob, WorkloadName: "outage-n6",
			ContainerName: "trainer", LastSnapshotID: snapN, SnapshotBucket: "mk-bkt",
			PreviousSnapshotID: snapP, PreviousSnapshotBucket: "mk-bkt",
			Phase: "Migrating", UpdatedAt: time.Now().UTC(),
			Ext: &gcsstore.WorkloadStateExt{
				V: 2, ResetEpoch: 1,
				Slots: []gcsstore.WorkloadStateSlot{{SnapshotID: snapN, Bucket: "mk-bkt", Attempts: 5}},
			},
		}, gcsstore.WorkloadStateSaveOptions{}); err != nil {
			t.Fatal(err)
		}
		sm, _ := agent.dynClient.Resource(hibernautGVR).Namespace("default").Get(ctx, target.HibernautName, metav1.GetOptions{})
		_ = unstructured.SetNestedField(sm.Object, snapP, "status", "previousSnapshotID")
		_ = unstructured.SetNestedField(sm.Object, "mk-bkt", "status", "previousSnapshotBucket")
		_, _ = agent.dynClient.Resource(hibernautGVR).Namespace("default").UpdateStatus(ctx, sm, metav1.UpdateOptions{})

		fakeGCS.mu.Lock()
		fakeGCS.uploadFault = func(_, name string) int {
			if strings.HasSuffix(name, "state.json") {
				return http.StatusServiceUnavailable
			}
			return 0
		}
		fakeGCS.mu.Unlock()

		agent.handleRestoreAttemptFailure(ctx, pod.DeepCopy(), "", snapN, "trainer", "10ms", errors.New("6th fail"), false, false, true)
		got, _ := agent.dynClient.Resource(hibernautGVR).Namespace("default").Get(ctx, target.HibernautName, metav1.GetOptions{})
		ph, _, _ := unstructured.NestedString(got.Object, "status", "phase")
		rt, _, _ := unstructured.NestedString(got.Object, "status", "restoreTargetSnapshotID")
		exh, _, _ := unstructured.NestedString(got.Object, "status", "exhaustedSnapshotID")
		att, _, _ := unstructured.NestedInt64(got.Object, "status", "restoreAttempts")
		if ph != "Migrating" || rt != snapP || exh != snapN || att != 0 {
			t.Fatalf("expected active fallback CR (Migrating, target=P, exhausted=N, att=0), got ph=%q rt=%q exh=%q att=%d", ph, rt, exh, att)
		}
	})

	t.Run("healthy_reset_skips_epoch_bump_when_cr_status_update_fails", func(t *testing.T) {
		agent, gcsCli, pod, target := newAgentWorkloadStateV2Fixture(t, "reset-err", snapN, 2, nil)
		sm, _ := agent.dynClient.Resource(hibernautGVR).Namespace("default").Get(ctx, target.HibernautName, metav1.GetOptions{})
		_ = unstructured.SetNestedField(sm.Object, "Resumed", "status", "phase")
		_ = unstructured.SetNestedField(sm.Object, int64(1), "status", "restoreInterruptions")
		_ = unstructured.SetNestedField(sm.Object, int64(1), "status", "postRestoreCrashCount")
		_, _ = agent.dynClient.Resource(hibernautGVR).Namespace("default").UpdateStatus(ctx, sm, metav1.UpdateOptions{})
		if _, err := gcsCli.SaveWorkloadStateWithOptions(ctx, gcsstore.WorkloadState{
			LogicalKey: target.LogicalKey, Namespace: "default", WorkloadKind: workload.KindJob, WorkloadName: "reset-err",
			ContainerName: "trainer", LastSnapshotID: snapN, SnapshotBucket: "mk-bkt", Phase: "Resumed",
			UpdatedAt: time.Now().UTC(),
			Ext: &gcsstore.WorkloadStateExt{
				V: 2, ResetEpoch: 3,
				Slots: []gcsstore.WorkloadStateSlot{{SnapshotID: snapN, Bucket: "mk-bkt", Attempts: 2}},
			},
		}, gcsstore.WorkloadStateSaveOptions{}); err != nil {
			t.Fatal(err)
		}
		var failUpdate atomic.Bool
		failUpdate.Store(true)
		agent.dynClient.(*dynamicfake.FakeDynamicClient).PrependReactor("update", "hibernauts", func(k8stesting.Action) (bool, runtime.Object, error) {
			if failUpdate.Load() {
				return true, nil, apierrors.NewServiceUnavailable("status write failed")
			}
			return false, nil, nil
		})
		pod.Annotations[annRestoreDone] = "true"
		pod.Annotations[workload.AnnotationRestoredAt] = time.Now().UTC().Add(-75 * time.Second).Format(time.RFC3339Nano)

		agent.ensureRunningStatus(ctx, pod)
		agent.waitHealthyResets()
		wsFail, err := gcsCli.LoadWorkloadState(ctx, target.LogicalKey)
		if err != nil || wsFail == nil || wsFail.Ext == nil || wsFail.Ext.ResetEpoch != 3 {
			t.Fatalf("expected ResetEpoch to stay 3 when CR reset fails, got ws=%+v err=%v", wsFail, err)
		}
		if agent.healthyResetPersisted[string(pod.UID)] != "" {
			t.Fatal("expected healthyResetPersisted not latched on failed CR reset")
		}

		failUpdate.Store(false)
		agent.ensureRunningStatus(ctx, pod)
		agent.waitHealthyResets()
		wsOK, err := gcsCli.LoadWorkloadState(ctx, target.LogicalKey)
		if err != nil || wsOK == nil || wsOK.Ext == nil || wsOK.Ext.ResetEpoch != 4 {
			t.Fatalf("expected ResetEpoch bumped to 4 after CR reset succeeds, got ws=%+v err=%v", wsOK, err)
		}
		if agent.healthyResetPersisted[string(pod.UID)] != snapN {
			t.Fatalf("expected healthyResetPersisted latched to %s, got %+v", snapN, agent.healthyResetPersisted)
		}
	})

	t.Run("cold_restart_persists_state_before_zeroing_cr", func(t *testing.T) {
		agent, _, pod, target := newAgentWorkloadStateV2Fixture(t, "cold-order", snapN, 5, nil)
		gcsCli, fakeGCS := newFakeAgentGCS(t, "mk-bkt", "hibernaut")
		gcsCli.NamespaceIsolation = true
		gcsCli.RetryMaxAttempts = 1
		gcsCli.SetManifestHMACKey([]byte("agent-v2-hmac-key-01234567890123"), true)
		agent.gcsClient = gcsCli
		pod.Annotations[workload.AnnotationFallbackPolicy] = workload.FallbackColdRestart

		var (
			mu    sync.Mutex
			order []string
		)
		fakeGCS.mu.Lock()
		fakeGCS.onUpload = func(_, name string, _ []byte) {
			if strings.HasSuffix(name, "state.json") {
				mu.Lock()
				order = append(order, "gcs")
				mu.Unlock()
			}
		}
		fakeGCS.mu.Unlock()
		agent.dynClient.(*dynamicfake.FakeDynamicClient).PrependReactor("update", "hibernauts", func(a k8stesting.Action) (bool, runtime.Object, error) {
			if a.GetSubresource() == "status" {
				mu.Lock()
				order = append(order, "cr")
				mu.Unlock()
			}
			return false, nil, nil
		})
		agent.handleRestoreAttemptFailure(ctx, pod.DeepCopy(), "", snapN, "trainer", "10ms", errors.New("boom"), false, false, true)
		if got := strings.Join(order, ","); got != "gcs,cr" {
			t.Fatalf("expected state persisted before CR status zeroing, got %q", got)
		}
		ws, err := gcsCli.LoadWorkloadState(ctx, target.LogicalKey)
		if err != nil || ws == nil || ws.ColdRestartCount != 1 {
			t.Fatalf("expected ColdRestartCount=1 persisted, got ws=%+v err=%v", ws, err)
		}
		gotSM, _ := agent.dynClient.Resource(hibernautGVR).Namespace("default").Get(ctx, target.HibernautName, metav1.GetOptions{})
		if att, _, _ := unstructured.NestedInt64(gotSM.Object, "status", "restoreAttempts"); att != 0 {
			t.Fatalf("expected CR restoreAttempts zeroed on ColdRestart, got %d", att)
		}
	})

	t.Run("interruption_cap_and_slot_bucket_and_tamper_guards", func(t *testing.T) {
		agent, _, pod, target := newAgentWorkloadStateV2Fixture(t, "intr-cap", snapN, 1, nil)
		sm, _ := agent.dynClient.Resource(hibernautGVR).Namespace("default").Get(ctx, target.HibernautName, metav1.GetOptions{})
		_ = unstructured.SetNestedField(sm.Object, int64(5), "status", "restoreInterruptions")
		_, _ = agent.dynClient.Resource(hibernautGVR).Namespace("default").UpdateStatus(ctx, sm, metav1.UpdateOptions{})
		if agent.isGangRestoreAttemptTerminal(ctx, pod, true) {
			t.Fatal("expected 6th interruption (prev=5) not terminal")
		}
		_ = unstructured.SetNestedField(sm.Object, int64(6), "status", "restoreInterruptions")
		_, _ = agent.dynClient.Resource(hibernautGVR).Namespace("default").UpdateStatus(ctx, sm, metav1.UpdateOptions{})
		if !agent.isGangRestoreAttemptTerminal(ctx, pod, true) {
			t.Fatal("expected 7th interruption (prev=6, attempts=1) terminal")
		}

		ext := &gcsstore.WorkloadStateExt{
			V:     2,
			Slots: []gcsstore.WorkloadStateSlot{{SnapshotID: snapN, Bucket: "peer-bkt", Attempts: 4}},
		}
		if slot, ok := findAgentWorkloadStateSlot(ext, snapN, "", "", "peer-bkt"); !ok || slot.Attempts != 4 {
			t.Fatalf("expected fallback to wsRecordedBucket when matchedBucket is empty, got ok=%v slot=%+v", ok, slot)
		}

		// Tampered state.json must reject fallback when HMAC key is configured even with RequireSignedManifests=false.
		gcsCli, fakeGCS := newFakeAgentGCS(t, "mk-bkt", "hibernaut")
		gcsCli.NamespaceIsolation = true
		gcsCli.RetryMaxAttempts = 1
		gcsCli.SetManifestHMACKey([]byte("agent-v2-hmac-key-01234567890123"), false)
		agent.gcsClient = gcsCli
		seedAgentCommittedSnapshot(t, gcsCli, "default", snapP, "trainer", 128)
		if _, err := gcsCli.SaveWorkloadStateWithOptions(ctx, gcsstore.WorkloadState{
			LogicalKey: target.LogicalKey, Namespace: "default", WorkloadKind: workload.KindJob, WorkloadName: "intr-cap",
			LastSnapshotID: snapN, SnapshotBucket: "mk-bkt", PreviousSnapshotID: snapP, PreviousSnapshotBucket: "mk-bkt",
			Phase: "Migrating", UpdatedAt: time.Now().UTC(),
			Ext: &gcsstore.WorkloadStateExt{V: 2, ResetEpoch: 1},
		}, gcsstore.WorkloadStateSaveOptions{}); err != nil {
			t.Fatal(err)
		}
		fakeGCS.mu.Lock()
		for k, obj := range fakeGCS.buckets["mk-bkt"] {
			if strings.HasSuffix(k, "state.json") {
				obj.data = []byte(strings.Replace(string(obj.data), `"Migrating"`, `"Resumed"`, 1))
				obj.crc32c = ""
				fakeGCS.buckets["mk-bkt"][k] = obj
			}
		}
		fakeGCS.mu.Unlock()
		if _, lErr := gcsCli.LoadWorkloadState(ctx, target.LogicalKey); !gcsstore.IsWorkloadStateIntegrityError(lErr) {
			t.Fatalf("expected integrity error on tampered WorkloadState, got %v", lErr)
		}
		if _, ok, _, _, _ := agent.evaluatePreviousSnapshotForFallback(ctx, pod, snapP, "mk-bkt", "trainer"); ok {
			t.Fatal("expected tampered WorkloadState to reject N-1 fallback when HMAC key is configured")
		}
	})
}

func TestCaptureShortenedDeadlineBeforeExecutorDoesNotForceKill(t *testing.T) {
	for _, tc := range []struct {
		name           string
		suspended      bool
		fallbackPolicy string
		reason         string
		priorSnapID    string
	}{
		{
			name:           "suspended_prestop_fail",
			suspended:      true,
			fallbackPolicy: workload.FallbackFail,
			reason:         "prestop",
		},
		{
			name:           "simulated_preemption_cold_restart_no_prior",
			suspended:      false,
			fallbackPolicy: workload.FallbackColdRestart,
			reason:         "SimulatedPreemption",
		},
		{
			name:           "simulated_preemption_cold_restart_with_prior",
			suspended:      false,
			fallbackPolicy: workload.FallbackColdRestart,
			reason:         "SimulatedPreemption",
			priorSnapID:    "snap-prior-1",
		},
		{
			name:           "planned_handoff_clears_dedup",
			suspended:      false,
			fallbackPolicy: workload.FallbackColdRestart,
			reason:         reasonFlexStartPlannedHandoff,
			priorSnapID:    "snap-prior-1",
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			runCaptureShortenedDeadlineBeforeExecutorTest(t, tc.suspended, tc.fallbackPolicy, tc.reason, tc.priorSnapID)
		})
	}
}

func runCaptureShortenedDeadlineBeforeExecutorTest(t *testing.T, suspended bool, fallbackPolicy, reason, priorSnapID string) {
	t.Helper()
	ctx := context.Background()
	const giB = int64(1024 * 1024 * 1024)

	origMeminfo := hostProcMeminfoPath
	origStatfs := statfsAvailBytesFn
	origCgroupRoot := hostCgroupRootPath
	origResolveCG := resolveCgroupRootFromHostPIDFn
	origWriteMem := writeCgroupMemoryMaxFn
	origSigkill := sigkillHostPIDFn
	origExec := checkpointExecutorFn
	origRayProc := rayProcRootFn
	origScanRDMA := scanProcessTreeRDMAFDsFn
	t.Cleanup(func() {
		hostProcMeminfoPath = origMeminfo
		statfsAvailBytesFn = origStatfs
		hostCgroupRootPath = origCgroupRoot
		resolveCgroupRootFromHostPIDFn = origResolveCG
		writeCgroupMemoryMaxFn = origWriteMem
		sigkillHostPIDFn = origSigkill
		checkpointExecutorFn = origExec
		rayProcRootFn = origRayProc
		scanProcessTreeRDMAFDsFn = origScanRDMA
	})

	memFile := filepath.Join(t.TempDir(), "meminfo")
	if err := os.WriteFile(memFile, []byte(fmt.Sprintf("MemTotal: %d kB\nMemAvailable: %d kB\n", 128*1024*1024, 56*1024*1024)), 0o644); err != nil {
		t.Fatal(err)
	}
	hostProcMeminfoPath = memFile
	statfsAvailBytesFn = func(string) (int64, bool) { return 64 * giB, true }
	scanProcessTreeRDMAFDsFn = func(int) (bool, int, string, string) { return false, 0, "", "" }
	procRoot := t.TempDir()
	rayProcRootFn = func() string { return procRoot }

	cgBase := t.TempDir()
	hostCgroupRootPath = cgBase
	podRel := "kubepods.slice/kubepods-poddl.slice"
	ctrRel := podRel + "/cri-containerd-trainer.scope"
	podDir := filepath.Join(cgBase, podRel)
	ctrDir := filepath.Join(cgBase, ctrRel)
	if err := os.MkdirAll(ctrDir, 0o755); err != nil {
		t.Fatal(err)
	}
	origLim := strconv.FormatInt(64*giB, 10)
	curUsage := strconv.FormatInt(50*giB, 10)
	_ = os.WriteFile(filepath.Join(podDir, "memory.max"), []byte(origLim+"\n"), 0o644)
	_ = os.WriteFile(filepath.Join(podDir, "memory.current"), []byte(curUsage+"\n"), 0o644)
	_ = os.WriteFile(filepath.Join(ctrDir, "memory.max"), []byte(origLim+"\n"), 0o644)
	_ = os.WriteFile(filepath.Join(ctrDir, "memory.current"), []byte(curUsage+"\n"), 0o644)
	_ = os.WriteFile(filepath.Join(ctrDir, "cgroup.freeze"), []byte("0\n"), 0o644)
	resolveCgroupRootFromHostPIDFn = func(int) (string, error) { return ctrRel, nil }

	job := &batchv1.Job{
		ObjectMeta: metav1.ObjectMeta{Name: "dl-job", Namespace: "default", UID: "uid-dl-job", Labels: map[string]string{workload.LabelEnabled: "true"}},
		Spec:       batchv1.JobSpec{Suspend: ptr.To(suspended)},
	}
	pod := &corev1.Pod{
		ObjectMeta: metav1.ObjectMeta{
			Name: "dl-job-0", Namespace: "default", UID: "uid-dl-pod",
			Labels: map[string]string{
				workload.LabelEnabled:          "true",
				"batch.kubernetes.io/job-name": "dl-job",
			},
			Annotations: map[string]string{
				annMigrationName:                  "dl-job",
				workload.AnnotationFallbackPolicy: fallbackPolicy,
				gang.AnnGangID:                    "uid-dl-job",
				gang.AnnGangIndex:                 "0",
				gang.AnnGangSize:                  "2",
				gang.AnnGangGen:                   "2",
				gang.AnnGangVIP:                   "100.64.0.1",
			},
			OwnerReferences: []metav1.OwnerReference{{
				APIVersion: "batch/v1", Kind: "Job", Name: "dl-job", UID: "uid-dl-job",
				Controller: ptr.To(true), BlockOwnerDeletion: ptr.To(true),
			}},
		},
		Spec: corev1.PodSpec{
			NodeName: "node-1",
			Containers: []corev1.Container{{
				Name: "trainer", Image: "img:v1",
				Resources: corev1.ResourceRequirements{Limits: corev1.ResourceList{"nvidia.com/gpu": resource.MustParse("1")}},
			}},
		},
		Status: corev1.PodStatus{
			PodIP:             "10.0.0.1",
			ContainerStatuses: []corev1.ContainerStatus{{Name: "trainer", ContainerID: "containerd://ctr-dl-1"}},
		},
	}
	smStatus := map[string]any{"phase": "Running", "lastSnapshotDuration": "60s"}
	if priorSnapID != "" {
		smStatus["lastSnapshotID"] = priorSnapID
		smStatus["snapshotBucket"] = "bkt-prior"
	}
	sm := &unstructured.Unstructured{Object: map[string]any{
		"apiVersion": "hibernaut.gke.io/v1alpha1",
		"kind":       "Hibernaut",
		"metadata":   map[string]any{"name": "dl-job", "namespace": "default", "uid": "sm-dl"},
		"status":     smStatus,
	}}
	dyn := dynamicfake.NewSimpleDynamicClientWithCustomListKinds(runtime.NewScheme(), map[schema.GroupVersionResource]string{
		hibernautGVR: "HibernautList",
	}, sm)
	var sawSnapshotting atomic.Bool
	var smUpdates atomic.Int32
	dyn.PrependReactor("update", "hibernauts", func(a k8stesting.Action) (bool, runtime.Object, error) {
		smUpdates.Add(1)
		if u, ok := a.(k8stesting.UpdateAction).GetObject().(*unstructured.Unstructured); ok {
			if ph, _, _ := unstructured.NestedString(u.Object, "status", "phase"); ph == "Snapshotting" {
				sawSnapshotting.Store(true)
			}
		}
		return false, nil, nil
	})

	ident, ok := parsePodGangIdentity(pod)
	if !ok {
		t.Fatal("failed to parse gang identity")
	}
	st, err := newGangPodState(pod, ident)
	if err != nil {
		t.Fatal(err)
	}
	st.netns = &dataplane.NetNS{}
	st.uplink = dataplane.UplinkInfo{Name: "eth0"}
	st.podIP = netip.MustParseAddr("10.0.0.1")
	dirPhase := gang.PhaseCutting
	if reason == reasonFlexStartPlannedHandoff {
		dirPhase = gang.PhaseEscalating
	}
	st.directive = &gang.Directive{
		Gang: "uid-dl-job", Gen: 2, Phase: dirPhase, Capture: true,
		AllowSilentGPU: true, DeadlineUnix: time.Now().Add(120 * time.Second).Unix(),
	}
	st.lastAlignGen = 2
	st.lastAlignSilentVerified = true

	var (
		mu          sync.Mutex
		seq         []string
		execCalls   atomic.Int32
		termCalls   atomic.Int32
		killCalls   atomic.Int32
		failedMsg   string
		failedCalls atomic.Int32
		shortened   atomic.Bool
	)
	writeCgroupMemoryMaxFn = func(path string, content []byte) error {
		val := strings.TrimSpace(string(content))
		role := "ctr"
		if filepath.Clean(filepath.Dir(path)) == filepath.Clean(podDir) {
			role = "pod"
		}
		mu.Lock()
		seq = append(seq, fmt.Sprintf("memcg:%s=%s", role, val))
		mu.Unlock()
		if err := os.WriteFile(path, content, 0o644); err != nil {
			return err
		}
		// Shorten the cut deadline right after elevating the container memcg so
		// elevatedMemcg is non-empty when the final pre-executor fit check runs.
		if role == "ctr" && val != origLim && shortened.CompareAndSwap(false, true) {
			st.mu.Lock()
			cp := *st.directive
			cp.DeadlineUnix = time.Now().Add(2 * time.Second).Unix()
			st.directive = &cp
			st.mu.Unlock()
		}
		return nil
	}
	sigkillHostPIDFn = func(int) error {
		killCalls.Add(1)
		return nil
	}
	checkpointExecutorFn = func(context.Context, snapshotruntime.Runtime, logr.Logger, executor.CheckpointRequest, *types.AgentConfig) error {
		execCalls.Add(1)
		return nil
	}

	kube := k8sfake.NewSimpleClientset(job, pod)
	rt := &fakeTestRuntime{
		pid: 9901,
		onTerminate: func(string) error {
			termCalls.Add(1)
			return nil
		},
	}
	agent := &HibernautAgent{
		cfg:                    &types.AgentConfig{NodeName: "node-1", Storage: types.StorageSpec{BasePath: t.TempDir()}},
		rt:                     rt,
		clientset:              kube,
		dynClient:              dyn,
		log:                    logr.Discard(),
		activeCaptures:         make(map[string]chan struct{}),
		activeCaptureSnapshots: make(map[string]int),
		capturedPods:           make(map[string]bool),
		loggedTightHeadroom:    make(map[string]bool),
		plannedTermTriggered:   map[string]string{"default/dl-job": "term-1"},
	}
	agent.gangMgr = &gangManager{
		agent:             agent,
		podsRootFD:        -1,
		rayEnabled:        true,
		statusReader:      gate.NewStatusReaderForTest(procRoot, ""),
		pods:              map[string]*gangPodState{string(pod.UID): st},
		ensureDataplaneFn: func(context.Context, *gangPodState, *corev1.Pod, bool) error { return nil },
		readCountersFn:    func(*dataplane.NetNS) (dataplane.CounterSnapshot, error) { return dataplane.CounterSnapshot{}, nil },
		applyRulesetFn:    func(*dataplane.NetNS, *dataplane.RulesetPlan) (bool, error) { return false, nil },
		listDirectIPv6Fn:  func(*dataplane.NetNS, map[netip.Addr]struct{}) ([]dataplane.TCPSocket, error) { return nil, nil },
		listVIPSocketsFn: func(*dataplane.NetNS, netip.Addr, map[netip.Addr]struct{}) ([]dataplane.TCPSocket, error) {
			return nil, nil
		},
		containerHostPIDsFn: func(context.Context, *corev1.Pod) []int { return []int{9901} },
		filterCUDAPIDs:      func(context.Context, []int) ([]int, error) { return []int{}, nil },
		reportFn: func(_ context.Context, req gang.ReportRequest) (gang.RPCResponse, int, error) {
			if req.State == gang.MemberFailed {
				failedCalls.Add(1)
				mu.Lock()
				failedMsg = req.Detail
				mu.Unlock()
			}
			return gang.RPCResponse{OK: true}, http.StatusOK, nil
		},
	}

	agent.capturePodOnce(ctx, pod, reason)

	if !shortened.Load() {
		t.Fatalf("expected memcg elevation to trigger deadline shortening, seq=%v", seq)
	}
	if execCalls.Load() != 0 || termCalls.Load() != 0 || killCalls.Load() != 0 {
		t.Fatalf("expected 0 executor/terminate/sigkill calls, got exec=%d term=%d kill=%d",
			execCalls.Load(), termCalls.Load(), killCalls.Load())
	}
	if sawSnapshotting.Load() || smUpdates.Load() != 0 {
		t.Fatalf("expected no Hibernaut status or rollback writes, got snapshotting=%v updates=%d",
			sawSnapshotting.Load(), smUpdates.Load())
	}
	for _, act := range kube.Actions() {
		if act.GetVerb() == "delete" && act.GetResource().Resource == "pods" {
			t.Fatal("expected source pod not deleted when executor never started")
		}
	}
	gotPod, err := kube.CoreV1().Pods("default").Get(ctx, pod.Name, metav1.GetOptions{})
	if err != nil || len(gotPod.OwnerReferences) != 1 {
		t.Fatalf("expected source pod not disowned, got pod=%+v err=%v", gotPod, err)
	}
	agent.mu.Lock()
	wasCaptured := agent.capturedPods[string(pod.UID)]
	_, plannedStillSet := agent.plannedTermTriggered["default/dl-job"]
	agent.mu.Unlock()
	if wasCaptured {
		t.Fatal("expected captured=false after pre-executor deadline-fit abort")
	}
	if reason == reasonFlexStartPlannedHandoff && plannedStillSet {
		t.Fatal("expected plannedTermTriggered cleared on planned handoff deadline-fit abort")
	}
	if failedCalls.Load() != 1 || !strings.Contains(failedMsg, "cannot fit observed save estimate") {
		t.Fatalf("expected single MemberFailed with deadline-fit detail, got calls=%d msg=%q", failedCalls.Load(), failedMsg)
	}
	wantElev := strconv.FormatInt(90*giB, 10)
	wantSeq := strings.Join([]string{
		"memcg:pod=" + wantElev,
		"memcg:ctr=" + wantElev,
		"memcg:ctr=" + origLim,
		"memcg:pod=" + origLim,
	}, ",")
	if gotSeq := strings.Join(seq, ","); gotSeq != wantSeq {
		t.Fatalf("unexpected memcg sequence:\n got: %s\nwant: %s", gotSeq, wantSeq)
	}
}

func TestRaySilentGPURecoversPersistedUnprotectedAndBoundsVerify(t *testing.T) {
	ctx := context.Background()
	t0 := time.Date(2026, 12, 24, 15, 40, 0, 0, time.UTC)

	procRoot := t.TempDir()
	origProcRoot := rayProcRootFn
	rayProcRootFn = func() string { return procRoot }
	t.Cleanup(func() { rayProcRootFn = origProcRoot })
	pidDir := filepath.Join(procRoot, "200")
	if err := os.MkdirAll(pidDir, 0o755); err != nil {
		t.Fatal(err)
	}
	_ = os.WriteFile(filepath.Join(pidDir, "environ"), []byte("LD_PRELOAD="+gang.GateLibPath+"\x00"), 0o644)
	_ = os.WriteFile(filepath.Join(pidDir, "cmdline"), []byte("python\x00ray_actor.py\x00"), 0o644)
	_ = os.WriteFile(filepath.Join(pidDir, "maps"), []byte("7f0000000000-7f0000100000 r-xp 00000000 08:01 1 /usr/lib/libnccl.so.2\n"), 0o644)

	pod := &corev1.Pod{
		ObjectMeta: metav1.ObjectMeta{Name: "rc-w-0", Namespace: "default", UID: "u-w0"},
		Spec: corev1.PodSpec{Containers: []corev1.Container{{
			Name:      "trainer",
			Resources: corev1.ResourceRequirements{Limits: corev1.ResourceList{"nvidia.com/gpu": resource.MustParse("1")}},
		}}},
	}
	newUnprotectedRec := func() *gang.Record {
		return &gang.Record{
			SchemaVersion: 1, ID: "rid", RootUID: "rid", Namespace: "default",
			RootKind: workload.KindRayCluster, RootName: "rc", Size: 2,
			Mode: gang.ModeFullGang, VIPCIDR: gang.DefaultVIPCIDR,
			Gen: 1, Rev: 1, Phase: gang.PhaseRunning, AllowSilentGPU: true, NCCLUnprotected: true,
			Members: map[int]*gang.MemberRecord{
				0: {Index: 0, PodName: "rc-head", PodUID: "u-h", PodIP: "10.0.0.1", State: gang.MemberReady, HasGPU: false},
				1: {Index: 1, PodName: "rc-w-0", PodUID: "u-w0", PodIP: "10.0.0.2", State: gang.MemberReady, HasGPU: true, NCCLUnprotected: true},
			},
		}
	}

	var (
		mu          sync.Mutex
		busy        bool
		probeOK     = true
		ackOK       = true
		order       []string
		verifyCalls int
		maxRem      time.Duration
		hadDeadline bool
		reports     []bool
		rec         = newUnprotectedRec()
	)
	mgr := &gangManager{
		agent:               &HibernautAgent{clientset: k8sfake.NewSimpleClientset(), nodeName: "n1", log: logr.Discard()},
		rayEnabled:          true,
		containerHostPIDsFn: func(context.Context, *corev1.Pod) []int { return []int{200} },
		readGateStatusFn:    func(int) (gate.Status, bool, error) { return gate.Status{}, true, nil },
		probePodGPUBusyFn: func(context.Context, *corev1.Pod, []int) (bool, bool) {
			mu.Lock()
			defer mu.Unlock()
			order = append(order, "probe")
			return busy, probeOK
		},
		filterCUDAPIDs: func(c context.Context, _ []int) ([]int, error) {
			dl, ok := c.Deadline()
			mu.Lock()
			order = append(order, "verify")
			verifyCalls++
			hadDeadline = ok
			if ok {
				maxRem = time.Until(dl)
			}
			mu.Unlock()
			return []int{200}, nil
		},
		reportFn: func(_ context.Context, req gang.ReportRequest) (gang.RPCResponse, int, error) {
			mu.Lock()
			defer mu.Unlock()
			if req.NCCLUnprotected != nil {
				v := *req.NCCLUnprotected
				reports = append(reports, v)
				if ackOK {
					_, _ = gang.Advance(rec, gang.Event{
						Kind: gang.EventReport, Index: req.Gang.Index, Gen: req.Gang.Gen,
						PodName: "rc-w-0", PodUID: "u-w0", PodIP: "10.0.0.2", HasGPU: true,
						State: gang.MemberReady, NCCLUnprotected: &v,
					}, t0)
				}
			}
			return gang.RPCResponse{OK: ackOK}, http.StatusOK, nil
		},
	}

	// 1. Without agent restart: preexisting local+persisted NCCLUnprotected=true
	// recovers to false on verifySilentGPUPod, probe runs first, deadline <= 3s,
	// and ncclIntercepted is NOT latched.
	busy = true
	st := &gangPodState{
		pod:                     pod,
		ident:                   gangPodIdentity{id: "rid", index: 1, size: 2, gen: 1},
		hasGPU:                  true,
		readyReported:           true,
		ncclUnprotected:         true,
		ncclUnprotectedReported: true,
		ncclReportedGen:         1,
		ncclBusySince:           t0.Add(-5 * time.Minute),
		directive:               &gang.Directive{Gang: "rid", Gen: 1, Phase: gang.PhaseRunning, AllowSilentGPU: true},
		notifyCh:                make(chan struct{}),
	}
	mgr.checkPodNCCLInterception(ctx, st, t0)
	if st.ncclUnprotected || !st.ncclUnprotectedReported || st.ncclIntercepted || !st.ncclBusySince.IsZero() || rec.IsNCCLUnprotected() {
		t.Fatalf("expected recovery without latching ncclIntercepted, got unprot=%v reported=%v intercepted=%v busySince=%v rec=%v",
			st.ncclUnprotected, st.ncclUnprotectedReported, st.ncclIntercepted, st.ncclBusySince, rec.IsNCCLUnprotected())
	}
	if strings.Join(order, ",") != "probe,verify" || !hadDeadline || maxRem > ncclSilentGPUVerifyTimeout {
		t.Fatalf("expected probe before bounded 3s verify, got order=%v hadDeadline=%v rem=%s", order, hadDeadline, maxRem)
	}
	if len(reports) != 1 || reports[0] {
		t.Fatalf("expected single false report, got %v", reports)
	}

	// Steady-state idle tick once acked performs 0 verify calls.
	busy = false
	before := verifyCalls
	mgr.checkPodNCCLInterception(ctx, st, t0.Add(10*time.Second))
	if verifyCalls != before {
		t.Fatalf("expected 0 steady-state idle verify calls, got %d -> %d", before, verifyCalls)
	}

	// 2. With agent restart (local state fresh, Record still NCCLUnprotected=true, idle):
	// NVML pause skips verify; unacked false stays unreported; refreshNCCLProtectionBeforeCut
	// clears persisted true without latching ncclIntercepted.
	rec = newUnprotectedRec()
	reports = nil
	restarted := &gangPodState{
		pod:           pod,
		ident:         gangPodIdentity{id: "rid", index: 1, size: 2, gen: 1},
		hasGPU:        true,
		readyReported: true,
		directive:     &gang.Directive{Gang: "rid", Gen: 1, Phase: gang.PhaseRunning, AllowSilentGPU: true},
		notifyCh:      make(chan struct{}),
	}
	globalNVMLPauseActiveCount.Add(1)
	mgr.checkPodNCCLInterception(ctx, restarted, t0.Add(20*time.Second))
	globalNVMLPauseActiveCount.Add(-1)
	if verifyCalls != before || len(reports) != 0 {
		t.Fatalf("expected verify skipped while NVML pause active, got calls=%d reports=%v", verifyCalls-before, reports)
	}

	ackOK = false
	mgr.checkPodNCCLInterception(ctx, restarted, t0.Add(30*time.Second))
	if len(reports) != 1 || reports[0] || restarted.ncclUnprotectedReported || !rec.IsNCCLUnprotected() {
		t.Fatalf("expected unacked false report after restart, got reports=%v reported=%v rec=%v",
			reports, restarted.ncclUnprotectedReported, rec.IsNCCLUnprotected())
	}

	ackOK = true
	if mgr.refreshNCCLProtectionBeforeCut(ctx, restarted, pod) {
		t.Fatal("expected refreshNCCLProtectionBeforeCut=false for verified silent-GPU Ray pod")
	}
	if len(reports) != 2 || reports[1] || !restarted.ncclUnprotectedReported || restarted.ncclIntercepted || rec.IsNCCLUnprotected() {
		t.Fatalf("expected pre-cut refresh to clear persisted true without latching intercepted, got reports=%v reported=%v intercepted=%v rec=%v",
			reports, restarted.ncclUnprotectedReported, restarted.ncclIntercepted, rec.IsNCCLUnprotected())
	}

	// 3. Canceled/timed-out filterCUDAPIDs never yields verified=true, even if it returns (nil, nil).
	cCtx, cancel := context.WithCancel(ctx)
	mgr.filterCUDAPIDs = func(context.Context, []int) ([]int, error) {
		cancel()
		return nil, nil
	}
	if verified, det, _, reason := mgr.verifySilentGPUPod(cCtx, pod, nil); verified || det {
		t.Fatalf("expected canceled verifySilentGPUPod=(false,false), got verified=%v det=%v reason=%q", verified, det, reason)
	}
	tCtx, tCancel := context.WithDeadline(ctx, time.Now().Add(-time.Second))
	defer tCancel()
	mgr.filterCUDAPIDs = func(context.Context, []int) ([]int, error) {
		return nil, context.DeadlineExceeded
	}
	if verified, det, _, reason := mgr.verifySilentGPUPod(tCtx, pod, nil); verified || det {
		t.Fatalf("expected expired verifySilentGPUPod=(false,false), got verified=%v det=%v reason=%q", verified, det, reason)
	}
}
