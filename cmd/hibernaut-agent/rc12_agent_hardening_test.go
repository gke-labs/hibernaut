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
	"encoding/json"
	"errors"
	"math"
	"net/http"
	"net/url"
	"os"
	"strings"
	"testing"
	"time"

	"github.com/go-logr/logr"
	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/api/resource"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	k8sfake "k8s.io/client-go/kubernetes/fake"

	"github.com/GoogleCloudPlatform/gke-hibernaut/pkg/gcsstore"
	"github.com/GoogleCloudPlatform/gke-hibernaut/pkg/workload"
	"github.com/ai-dynamo/snapshot/agent/pkg/nsmount"
	"github.com/ai-dynamo/snapshot/agent/pkg/types"
)

const rc12GiB = int64(1024 * 1024 * 1024)

// legacyRAMOnlyRestoreBudget is the rc.11 size floor min(1800 s, 90 s + TotalGiB / 3.5).
func legacyRAMOnlyRestoreBudget(totalBytes int64) time.Duration {
	totalGiB := float64(totalBytes) / (1024.0 * 1024.0 * 1024.0)
	return min(1800*time.Second, time.Duration((90.0+totalGiB/3.5)*float64(time.Second)))
}

func secondsDuration(secs float64) time.Duration {
	return time.Duration(secs * float64(time.Second))
}

func assertDurationNear(t *testing.T, name string, got, want time.Duration) {
	t.Helper()
	if diff := got - want; diff < -10*time.Millisecond || diff > 10*time.Millisecond {
		t.Fatalf("%s = %s, want %s", name, got, want)
	}
}

func TestRC12SizeScaledRestoreBudgetSpilloverTerm(t *testing.T) {
	live := 332 * rc12GiB / 10 // 33.2 GiB logical live g2-standard-8 snapshot

	t.Run("RAM-only budget is unchanged from the rc.11 size floor", func(t *testing.T) {
		for _, total := range []int64{rc12GiB, live, 97 * rc12GiB, 3083 * rc12GiB, 10000 * rc12GiB} {
			if got, want := sizeScaledRestoreBudget(total, 0, defaultSpilloverRestoreMinMBps), legacyRAMOnlyRestoreBudget(total); got != want {
				t.Fatalf("sizeScaledRestoreBudget(%d, 0) = %s, want rc.11 floor %s", total, got, want)
			}
		}
	})

	t.Run("fully spilled live 33.2 GiB snapshot is budgeted at disk speed", func(t *testing.T) {
		got := sizeScaledRestoreBudget(live, live, defaultSpilloverRestoreMinMBps)
		// 90 s + 33.2 GiB / 100 MiB/s = 90 s + 339.97 s.
		assertDurationNear(t, "spilled 33.2 GiB budget", got, secondsDuration(90+33.2*1024/100))
		// Live restores took 226 s and 296.4 s against the old 300 s budget (3.6 s margin).
		if got < 6*time.Minute || got > 7*time.Minute+15*time.Second {
			t.Fatalf("spilled 33.2 GiB budget = %s, want about 6 to 7 minutes", got)
		}
		if ram := sizeScaledRestoreBudget(live, 0, defaultSpilloverRestoreMinMBps); ram > 300*time.Second {
			t.Fatalf("RAM-only 33.2 GiB budget = %s; the live failure mode requires it to stay below the 300 s base", ram)
		}
	})

	t.Run("partial spill splits the tmpfs and disk terms", func(t *testing.T) {
		got := sizeScaledRestoreBudget(40*rc12GiB, 10*rc12GiB, 100)
		assertDurationNear(t, "40 GiB with 10 GiB spilled", got, secondsDuration(90+30.0/3.5+10*1024.0/100))
	})

	t.Run("spill throughput override and invalid values", func(t *testing.T) {
		assertDurationNear(t, "400 MiB/s override", sizeScaledRestoreBudget(live, live, 400), secondsDuration(90+33.2*1024/400))
		want := sizeScaledRestoreBudget(live, live, defaultSpilloverRestoreMinMBps)
		for _, bad := range []float64{0, -5, math.NaN()} {
			if got := sizeScaledRestoreBudget(live, live, bad); got != want {
				t.Fatalf("spillMBps=%v budget = %s, want default-rate %s", bad, got, want)
			}
		}
		if got := sizeScaledRestoreBudget(live, 2*live, 100); got != want {
			t.Fatalf("spilledBytes > totalBytes budget = %s, want clamped %s", got, want)
		}
		if got := sizeScaledRestoreBudget(0, 0, 100); got != 0 {
			t.Fatalf("zero-byte snapshot budget = %s, want 0", got)
		}
	})

	t.Run("1800 s cap holds for slow disks and huge spills", func(t *testing.T) {
		for _, tc := range []struct {
			total, spilled int64
			mbps           float64
		}{
			{200 * rc12GiB, 200 * rc12GiB, 100},
			{live, live, 10},
			{live, live, 1e-300},
			{math.MaxInt64, math.MaxInt64, 100},
		} {
			if got := sizeScaledRestoreBudget(tc.total, tc.spilled, tc.mbps); got != maxAutoScaledRestoreBudget {
				t.Fatalf("sizeScaledRestoreBudget(%d, %d, %v) = %s, want %s cap", tc.total, tc.spilled, tc.mbps, got, maxAutoScaledRestoreBudget)
			}
		}
	})
}

// rewriteAgentSnapshotIndexTotalBytes rewrites the committed gcs-index.json TotalBytes in the
// fake bucket without allocating the logical snapshot size.
func rewriteAgentSnapshotIndexTotalBytes(t *testing.T, gcsClient *gcsstore.Client, st *fakeAgentGCSServer, bucket, ns, snapID, containerName string, totalBytes int64) {
	t.Helper()
	idx, err := gcsClient.WithNamespace(ns).VerifySnapshotCommitted(context.Background(), snapID, containerName)
	if err != nil {
		t.Fatalf("VerifySnapshotCommitted: %v", err)
	}
	idx.TotalBytes = totalBytes
	rawIdx, err := json.Marshal(idx)
	if err != nil {
		t.Fatal(err)
	}
	var idxObjName string
	st.mu.RLock()
	for k := range st.buckets[bucket] {
		if strings.Contains(k, snapID) && strings.HasSuffix(k, "/gcs-index.json") {
			idxObjName = k
			break
		}
	}
	st.mu.RUnlock()
	if idxObjName == "" {
		t.Fatal("failed to locate gcs-index.json in fake GCS bucket")
	}
	resp, err := http.Post(gcsClient.BaseURL+"/upload/storage/v1/b/"+bucket+"/o?uploadType=media&name="+url.QueryEscape(idxObjName), "application/json", bytes.NewReader(rawIdx))
	if err != nil {
		t.Fatal(err)
	}
	_ = resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("unexpected upload status %d", resp.StatusCode)
	}
}

func TestRC12ComputeRestoreDownloadTimeoutSpilloverAware(t *testing.T) {
	ctx := context.Background()
	gcsClient, st := newFakeAgentGCS(t, "test-bkt", "hibernaut")
	snapID := workload.FormatShardedSnapshotID("g2-spill-pod", time.Unix(1790400000, 0))
	seedAgentCommittedSnapshot(t, gcsClient, "default", snapID, "trainer", 1024)
	live := 332 * rc12GiB / 10
	rewriteAgentSnapshotIndexTotalBytes(t, gcsClient, st, "test-bkt", "default", snapID, "trainer", live)

	basePath := t.TempDir()
	ephDir := t.TempDir()
	gcsClient.EphemeralStagingBasePath = ephDir
	gcsClient.ProcMeminfoPath = ""

	type headroomCall struct {
		basePath, meminfo string
		required          int64
		background        bool
	}
	var calls []headroomCall
	headroomFits := true
	origCheck := checkRestoreStagingHeadroomFn
	t.Cleanup(func() { checkRestoreStagingHeadroomFn = origCheck })
	checkRestoreStagingHeadroomFn = func(base, meminfo string, required int64, background bool) error {
		calls = append(calls, headroomCall{basePath: base, meminfo: meminfo, required: required, background: background})
		if headroomFits {
			return nil
		}
		return errors.New("insufficient host MemAvailable for tmpfs staging")
	}

	agent := &HibernautAgent{
		cfg: &types.AgentConfig{
			Restore: types.RestoreSpec{RestoreTimeoutSeconds: 300},
			Storage: types.StorageSpec{BasePath: basePath},
		},
		gcsClient:   gcsClient,
		localBucket: "test-bkt",
		log:         logr.Discard(),
	}
	pod := &corev1.Pod{ObjectMeta: metav1.ObjectMeta{Name: "g2-spill-pod", Namespace: "default"}}
	compute := func() time.Duration {
		return agent.computeRestoreDownloadTimeout(ctx, pod, "test-bkt", snapID, "trainer")
	}

	t.Setenv("HIBERNAUT_RESTORE_TIMEOUT_SECONDS", "300")
	t.Setenv("HIBERNAUT_RESTORE_TIMEOUT_STRICT", "")
	t.Setenv("HIBERNAUT_DOWNLOAD_MIN_MBPS", "")
	t.Setenv("HIBERNAUT_SPILLOVER_RESTORE_MIN_MBPS", "")

	t.Run("RAM-only restore keeps the 300 s base", func(t *testing.T) {
		calls, headroomFits = nil, true
		if got := compute(); got != 300*time.Second {
			t.Fatalf("RAM-only 33.2 GiB restore budget = %s, want 300s", got)
		}
		if len(calls) != 1 || calls[0] != (headroomCall{basePath: basePath, required: live}) {
			t.Fatalf("headroom gate calls = %+v, want one non-background check of %d bytes on %s", calls, live, basePath)
		}
	})

	t.Run("expected spillover scales the live 33.2 GiB budget to about 7 minutes", func(t *testing.T) {
		calls, headroomFits = nil, false
		got := compute()
		assertDurationNear(t, "spilled restore budget", got, sizeScaledRestoreBudget(live, live, defaultSpilloverRestoreMinMBps))
		if got < 6*time.Minute || got > 7*time.Minute+15*time.Second {
			t.Fatalf("spilled 33.2 GiB restore budget = %s, want about 6 to 7 minutes (old budget 300s vs 296.4s observed)", got)
		}
	})

	t.Run("HIBERNAUT_SPILLOVER_RESTORE_MIN_MBPS overrides the disk rate", func(t *testing.T) {
		calls, headroomFits = nil, false
		t.Setenv("HIBERNAUT_SPILLOVER_RESTORE_MIN_MBPS", "50")
		assertDurationNear(t, "50 MiB/s spilled budget", compute(), secondsDuration(90+33.2*1024/50))
	})

	t.Run("1800 s cap still applies to the spillover budget", func(t *testing.T) {
		calls, headroomFits = nil, false
		t.Setenv("HIBERNAUT_SPILLOVER_RESTORE_MIN_MBPS", "10")
		if got := compute(); got != 1800*time.Second {
			t.Fatalf("10 MiB/s spilled budget = %s, want 1800s cap", got)
		}
	})

	t.Run("HIBERNAUT_DOWNLOAD_MIN_MBPS floor still applies on top", func(t *testing.T) {
		calls, headroomFits = nil, false
		t.Setenv("HIBERNAUT_DOWNLOAD_MIN_MBPS", "20")
		assertDurationNear(t, "download-min floor", compute(), secondsDuration(float64(live)/(20*1024*1024)+15))
	})

	t.Run("strict mode ignores spillover", func(t *testing.T) {
		calls, headroomFits = nil, false
		t.Setenv("HIBERNAUT_RESTORE_TIMEOUT_STRICT", "true")
		if got := compute(); got != 300*time.Second {
			t.Fatalf("strict restore budget = %s, want 300s", got)
		}
		if len(calls) != 0 {
			t.Fatalf("strict mode must not evaluate staging headroom, got %+v", calls)
		}
	})

	t.Run("no distinct ephemeral staging directory means no spillover", func(t *testing.T) {
		headroomFits = false
		for _, eph := range []string{"", basePath, basePath + "/"} {
			calls = nil
			gcsClient.EphemeralStagingBasePath = eph
			if got := compute(); got != 300*time.Second {
				t.Fatalf("EphemeralStagingBasePath=%q restore budget = %s, want 300s", eph, got)
			}
			if len(calls) != 0 {
				t.Fatalf("EphemeralStagingBasePath=%q must not evaluate staging headroom, got %+v", eph, calls)
			}
		}
		gcsClient.EphemeralStagingBasePath = ephDir
	})

	key := downloadKey(snapID, "trainer")
	spilledBudget := sizeScaledRestoreBudget(live, live, defaultSpilloverRestoreMinMBps)

	t.Run("completed pre-stage reports where the snapshot was staged", func(t *testing.T) {
		t.Cleanup(func() { agent.prestagedStats = nil })
		headroomFits = false // the pre-staged copy itself consumes the tmpfs headroom
		for _, tc := range []struct {
			spilled bool
			want    time.Duration
		}{
			{spilled: false, want: 300 * time.Second},
			{spilled: true, want: spilledBudget},
		} {
			calls = nil
			agent.prestagedStats = map[string]prestagedDownloadInfo{
				key: {stats: gcsstore.TransferStats{TotalBytes: live, SpilloverUsed: tc.spilled}},
			}
			assertDurationNear(t, "pre-staged restore budget", compute(), tc.want)
			if len(calls) != 0 {
				t.Fatalf("pre-staged snapshot (SpilloverUsed=%t) must not re-evaluate staging headroom, got %+v", tc.spilled, calls)
			}
		}
	})

	t.Run("in-flight download reports where it is staging", func(t *testing.T) {
		t.Cleanup(func() { agent.inflightDownloads = nil })
		agent.inflightDownloads = map[string]*sharedDownload{key: {done: make(chan struct{})}}
		localDir, err := nsmount.ResolveArtifactPath(basePath, snapID, "trainer")
		if err != nil {
			t.Fatal(err)
		}
		ephArtifactDir, err := nsmount.ResolveArtifactPath(ephDir, snapID, "trainer")
		if err != nil {
			t.Fatal(err)
		}

		// Staging decision not made yet: fall back to the headroom gate.
		calls, headroomFits = nil, true
		if got := compute(); got != 300*time.Second || len(calls) != 1 {
			t.Fatalf("in-flight download before staging: budget = %s, headroom calls = %d, want 300s and 1", got, len(calls))
		}

		// Staging in tmpfs: its own reservation must not be double counted as spillover.
		if err := os.MkdirAll(localDir, 0o755); err != nil {
			t.Fatal(err)
		}
		calls, headroomFits = nil, false
		if got := compute(); got != 300*time.Second || len(calls) != 0 {
			t.Fatalf("in-flight tmpfs staging: budget = %s, headroom calls = %d, want 300s and 0", got, len(calls))
		}

		// Spilled onto node ephemeral disk.
		if err := os.MkdirAll(ephArtifactDir, 0o755); err != nil {
			t.Fatal(err)
		}
		calls, headroomFits = nil, true
		assertDurationNear(t, "in-flight spilled restore budget", compute(), spilledBudget)
		if len(calls) != 0 {
			t.Fatalf("in-flight spilled staging must not re-evaluate staging headroom, got %+v", calls)
		}
	})
}

func TestRC12TeslaT4AcceleratorMappingBothDirections(t *testing.T) {
	forward := []struct{ accel, product string }{
		{"nvidia-a100-80gb", "NVIDIA A100-SXM4-80GB"},
		{"nvidia-tesla-a100", "NVIDIA A100-PCIE-40GB"},
		{"nvidia-l4", "NVIDIA L4"},
		{"nvidia-h100-80gb", "NVIDIA H100 80GB HBM3"},
		{"nvidia-h100-mega-80gb", "NVIDIA H100 80GB HBM3"},
		{"nvidia-h200-141gb", "NVIDIA H200"},
		{"nvidia-b200", "NVIDIA B200"},
		{"nvidia-rtx-pro-6000", "NVIDIA RTX PRO 6000"},
		{"nvidia-tesla-t4", "Tesla T4"},
		{"  NVIDIA-TESLA-T4  ", "Tesla T4"},
		{"nvidia-tesla-p4", ""},
		{"nvidia-tesla-v100", ""},
		{"nvidia-rubin-ultra-999gb", ""},
		{"", ""},
	}
	for _, tc := range forward {
		if got := mapGKEAcceleratorToProductName(tc.accel); got != tc.product {
			t.Errorf("mapGKEAcceleratorToProductName(%q) = %q, want %q", tc.accel, got, tc.product)
		}
	}

	reverse := []struct{ product, accel string }{
		{"NVIDIA A100-SXM4-80GB", "nvidia-a100-80gb"},
		{"NVIDIA A100-SXM4-40GB", "nvidia-tesla-a100"},
		{"NVIDIA A100-PCIE-40GB", "nvidia-tesla-a100"},
		{"NVIDIA L4", "nvidia-l4"},
		{"NVIDIA L4 x2", "nvidia-l4"},
		{"NVIDIA H100 80GB HBM3", "nvidia-h100-80gb"},
		{"NVIDIA H200", "nvidia-h200-141gb"},
		{"NVIDIA B200", "nvidia-b200"},
		{"NVIDIA RTX PRO 6000", "nvidia-rtx-pro-6000"},
		{"NVIDIA RTX PRO 6000 Blackwell Server Edition", "nvidia-rtx-pro-6000"},
		{"Tesla T4", "nvidia-tesla-t4"},
		{"tesla t4", "nvidia-tesla-t4"},
		{"NVIDIA T4", "nvidia-tesla-t4"},
		{"NVIDIA Tesla T4", "nvidia-tesla-t4"},
		{"Tesla T4 x4", "nvidia-tesla-t4"},
		// No false T4 or L4 substring matches.
		{"Tesla P4", ""},
		{"NVIDIA T400", ""},
		{"NVIDIA T4G", ""},
		{"NVIDIA L40S", ""},
		{"NVIDIA A10G", ""},
		{"NVIDIA GB200", ""},
		{"Tesla V100-SXM2-16GB", ""},
		{"", ""},
	}
	for _, tc := range reverse {
		if got := mapProductNameToGKEAccelerator(tc.product); got != tc.accel {
			t.Errorf("mapProductNameToGKEAccelerator(%q) = %q, want %q", tc.product, got, tc.accel)
		}
	}

	// Every forward mapping round-trips; nvidia-h100-mega-80gb shares the H100 product name.
	for _, tc := range forward {
		if tc.product == "" || strings.TrimSpace(tc.accel) != tc.accel {
			continue
		}
		want := tc.accel
		if want == "nvidia-h100-mega-80gb" {
			want = "nvidia-h100-80gb"
		}
		if got := mapProductNameToGKEAccelerator(tc.product); got != want {
			t.Errorf("round trip %q -> %q -> %q, want %q", tc.accel, tc.product, got, want)
		}
	}
}

func TestRC12TeslaT4NodeLabelDoesNotEmitUnrecognizedAccelerator(t *testing.T) {
	origProcRoot := agentProcRootPath
	t.Cleanup(func() { agentProcRootPath = origProcRoot })
	agentProcRootPath = t.TempDir() // no /driver/nvidia so node labels are inspected

	node := &corev1.Node{
		ObjectMeta: metav1.ObjectMeta{
			Name:   "node-t4",
			Labels: map[string]string{"cloud.google.com/gke-accelerator": "nvidia-tesla-t4"},
		},
		Status: corev1.NodeStatus{
			Allocatable: corev1.ResourceList{"nvidia.com/gpu": resource.MustParse("1")},
		},
	}
	k8sClient := k8sfake.NewSimpleClientset(node)
	agent := &HibernautAgent{
		cfg:       &types.AgentConfig{NodeName: "node-t4"},
		nodeName:  "node-t4",
		clientset: k8sClient,
		log:       logr.Discard(),
	}

	inv := agent.probeHostNVIDIAInventory(context.Background())
	if !inv.hasGPUInventory || len(inv.devices) != 1 || inv.devices[0].ProductName != "Tesla T4" {
		t.Fatalf("T4 node inventory = %+v, want one Tesla T4 device", inv)
	}
	evList, err := k8sClient.CoreV1().Events("").List(context.Background(), metav1.ListOptions{})
	if err != nil {
		t.Fatal(err)
	}
	for _, ev := range evList.Items {
		if ev.Reason == reasonUnrecognizedAccelerator {
			t.Fatalf("unexpected %s Warning Event for nvidia-tesla-t4: %s", reasonUnrecognizedAccelerator, ev.Message)
		}
	}
}

// parsePositiveFloatEnv must reject Inf and NaN: an "Inf" HIBERNAUT_SPILLOVER_RESTORE_MIN_MBPS
// would otherwise silently zero the spilled-bytes term of the restore budget.
func TestRC12ParsePositiveFloatEnvRejectsNonFinite(t *testing.T) {
	const key = "HIBERNAUT_TEST_AGENT_TEST_FLOAT"
	for raw, want := range map[string]float64{
		"":      7,
		"250":   250,
		"0.5":   0.5,
		"0":     7,
		"-3":    7,
		"Inf":   7,
		"+Inf":  7,
		"-Inf":  7,
		"inf":   7,
		"NaN":   7,
		"nan":   7,
		"1e400": 7,
		"abc":   7,
	} {
		t.Setenv(key, raw)
		if got := parsePositiveFloatEnv(key, 7); got != want || math.IsInf(got, 0) || math.IsNaN(got) {
			t.Fatalf("parsePositiveFloatEnv(%q) = %v, want %v", raw, got, want)
		}
	}
	t.Setenv("HIBERNAUT_SPILLOVER_RESTORE_MIN_MBPS", "Inf")
	spillMBps := parsePositiveFloatEnv("HIBERNAUT_SPILLOVER_RESTORE_MIN_MBPS", defaultSpilloverRestoreMinMBps)
	if got, floor := sizeScaledRestoreBudget(33*rc12GiB, 33*rc12GiB, spillMBps), sizeScaledRestoreBudget(33*rc12GiB, 0, spillMBps); got <= floor {
		t.Fatalf("expected an Inf override to fall back to the default spill rate (%v > %v)", got, floor)
	}
}
