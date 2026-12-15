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

package metrics

import (
	"context"
	"net/http"
	"net/http/httptest"
	"testing"

	"github.com/stretchr/testify/require"
)

func TestRegistryRenderAndHandler(t *testing.T) {
	reg := NewRegistry(true)
	reg.RecordPreemption("GCESpotPreemption")
	reg.RecordPreemption("GCESpotPreemption")
	reg.RecordPreemption("KueuePreemption")
	reg.ObserveCheckpoint(12.42, 13760000000, 1064.3)
	reg.ObserveRestore(13.76)
	reg.ObserveRestoreTransfer(13760000000, 2150.5)
	reg.ObservePhaseDuration("checkpoint", "cuda_checkpoint", 4.2)
	reg.ObservePhaseDuration("restore", "gcs_download", 6.1)
	reg.ObservePhaseDuration("restore", "livetail_promote_wait", 0.30)
	reg.RecordGCSRequest("prewarm", StatusClassFromHTTP(http.StatusOK, nil))
	reg.RecordGCSRequest("prewarm", StatusClassFromHTTP(http.StatusForbidden, nil))
	reg.RecordGCSRequest("upload", StatusClassFromHTTP(http.StatusOK, nil))
	reg.RecordGCSRequest("upload", StatusClassFromHTTP(http.StatusTooManyRequests, nil))
	reg.RecordGCSRequest("download", StatusClassFromHTTP(0, context.DeadlineExceeded))
	reg.RecordGCSRetry("upload", "http_429")
	reg.RecordColdRestart("restore")
	reg.RecordTokenRefreshFailure("agent")
	reg.RecordCarrierRawFallback(3)
	reg.RecordPrestopLiveGetFailure()
	reg.ObserveNVMLCollectorPause("checkpoint", 38.4)
	reg.RecordOrphanSweepError()
	reg.RecordWorkloadStateSyncFailure("controller")
	reg.IncWorkloadStateSyncFailure("hydrate")
	reg.IncK8sClientRequest("controller", "2xx")
	reg.IncK8sClientRequest("webhook", "429")
	reg.RecordAgentActionForbidden("disown-pod", "node_scope")
	reg.RecordAgentActionForbidden("disown-pod", "node_scope")
	reg.RecordAgentActionForbidden("unknown", "auth_failed")
	reg.IncEventsDropped()
	reg.IncCapacityAdvisorError()
	reg.SetActiveMigrationsByPhase(map[string]int64{
		"Running":   2,
		"Suspended": 1,
	})
	reg.ObserveOrphanSweepDuration("ref_scan", "bkt-a", 0.35)
	reg.RecordOrphanSweepCandidate("bkt-a", "enqueued")
	reg.RecordOrphanSweepCandidate("bkt-a", "live_referenced")
	reg.RecordOrphanSweepFullPass("bkt-a")
	reg.RecordOrphanSweepSkipped("stale_ref_snapshot")
	reg.SetOwnedBucketSnapshots("bkt-a", 42)
	reg.RecordCPUStartupTaintRemoval()

	rr := httptest.NewRecorder()
	req := httptest.NewRequest(http.MethodGet, "/metrics", nil)
	reg.Handler().ServeHTTP(rr, req)

	require.Equal(t, http.StatusOK, rr.Code)
	require.Contains(t, rr.Header().Get("Content-Type"), "text/plain; version=0.0.4")

	body := rr.Body.String()
	require.Contains(t, body, `hibernaut_build_info{version="`)
	require.Contains(t, body, `hibernaut_preemptions_total{reason="GCESpotPreemption"} 2`)
	require.Contains(t, body, `hibernaut_preemptions_total{reason="KueuePreemption"} 1`)
	require.Contains(t, body, `hibernaut_checkpoint_duration_seconds_bucket{le="20"} 1`)
	require.Contains(t, body, `hibernaut_checkpoint_duration_seconds_bucket{le="600"} 1`)
	require.Contains(t, body, `hibernaut_checkpoint_duration_seconds_count 1`)
	require.Contains(t, body, `hibernaut_checkpoint_bytes_total 13760000000`)
	require.Contains(t, body, `hibernaut_checkpoint_bytes 13760000000`)
	require.Contains(t, body, `hibernaut_restore_duration_seconds_bucket{le="20"} 1`)
	require.Contains(t, body, `hibernaut_restore_duration_seconds_bucket{le="600"} 1`)
	require.Contains(t, body, `hibernaut_restore_bytes_bucket{le="17179869184"} 1`)
	require.Contains(t, body, `hibernaut_restore_bytes_count 1`)
	require.Contains(t, body, `hibernaut_restore_throughput_mbps_bucket{le="4000"} 1`)
	require.Contains(t, body, `hibernaut_restore_throughput_mbps_count 1`)
	require.Contains(t, body, `hibernaut_phase_duration_seconds_bucket{operation="checkpoint",phase="cuda_checkpoint",le="5"} 1`)
	require.Contains(t, body, `hibernaut_phase_duration_seconds_count{operation="checkpoint",phase="cuda_checkpoint"} 1`)
	require.Contains(t, body, `hibernaut_phase_duration_seconds_bucket{operation="restore",phase="gcs_download",le="10"} 1`)
	require.Contains(t, body, `hibernaut_phase_duration_seconds_bucket{operation="restore",phase="livetail_promote_wait",le="0.5"} 1`)
	require.Contains(t, body, `hibernaut_gcs_requests_total{op="prewarm",status_class="2xx"} 1`)
	require.Contains(t, body, `hibernaut_gcs_requests_total{op="prewarm",status_class="4xx_auth"} 1`)
	require.Contains(t, body, `hibernaut_gcs_requests_total{op="upload",status_class="2xx"} 1`)
	require.Contains(t, body, `hibernaut_gcs_requests_total{op="upload",status_class="429"} 1`)
	require.Contains(t, body, `hibernaut_gcs_requests_total{op="download",status_class="timeout"} 1`)
	require.Contains(t, body, `hibernaut_gcs_retries_total{op="upload",reason="http_429"} 1`)
	require.Contains(t, body, `hibernaut_fallback_cold_restarts_total{stage="restore"} 1`)
	require.Contains(t, body, `hibernaut_token_refresh_failures_total{component="agent"} 1`)
	require.Contains(t, body, `hibernaut_gcs_carrier_raw_fallback_chunks_total 3`)
	require.Contains(t, body, `hibernaut_prestop_live_get_failures_total 1`)
	require.Contains(t, body, `hibernaut_nvml_collector_pauses_total{phase="checkpoint"} 1`)
	require.Contains(t, body, `hibernaut_nvml_collector_pause_duration_seconds_bucket{le="45"} 1`)
	require.Contains(t, body, `hibernaut_nvml_collector_pause_duration_seconds_count 1`)
	require.Contains(t, body, `hibernaut_orphan_sweep_errors_total 1`)
	require.Contains(t, body, `hibernaut_events_dropped_total 1`)
	require.Contains(t, body, `hibernaut_capacity_advisor_errors_total 1`)
	require.Contains(t, body, `hibernaut_k8s_client_requests_total{component="controller",status_class="2xx"} 1`)
	require.Contains(t, body, `hibernaut_k8s_client_requests_total{component="webhook",status_class="429"} 1`)
	require.Contains(t, body, `hibernaut_agent_action_forbidden_total{action="disown-pod",reason="node_scope"} 2`)
	require.Contains(t, body, `hibernaut_agent_action_forbidden_total{action="unknown",reason="auth_failed"} 1`)
	require.Contains(t, body, `hibernaut_workload_state_sync_failures_total{component="controller"} 1`)
	require.Contains(t, body, `hibernaut_workload_state_sync_failures_total{component="hydrate"} 1`)
	require.Contains(t, body, `hibernaut_active_workloads{phase="Running"} 2`)
	require.Contains(t, body, `hibernaut_active_workloads{phase="Suspended"} 1`)
	require.Contains(t, body, `hibernaut_orphan_sweep_duration_seconds_bucket{phase="ref_scan",bucket="bkt-a",le="0.5"} 1`)
	require.Contains(t, body, `hibernaut_orphan_sweep_duration_seconds_count{phase="ref_scan",bucket="bkt-a"} 1`)
	require.Contains(t, body, `hibernaut_orphan_sweep_candidates_total{bucket="bkt-a",result="enqueued"} 1`)
	require.Contains(t, body, `hibernaut_orphan_sweep_candidates_total{bucket="bkt-a",result="live_referenced"} 1`)
	require.Contains(t, body, `hibernaut_orphan_sweep_full_passes_total{bucket="bkt-a"} 1`)
	require.Contains(t, body, `hibernaut_orphan_sweep_skipped_total{reason="stale_ref_snapshot"} 1`)
	require.Contains(t, body, `hibernaut_owned_bucket_snapshots{bucket="bkt-a"} 42`)
	require.Contains(t, body, `hibernaut_cpu_startup_taint_removals_total 1`)
	require.Contains(t, body, `# TYPE hibernaut_go_heap_live_bytes gauge`)
	require.Contains(t, body, `hibernaut_go_heap_live_bytes `)
	require.Contains(t, body, `# TYPE hibernaut_go_heap_goal_bytes gauge`)
	require.Contains(t, body, `hibernaut_go_heap_goal_bytes `)
	require.Contains(t, body, `# TYPE hibernaut_go_heap_released_bytes gauge`)
	require.Contains(t, body, `hibernaut_go_heap_released_bytes `)
	require.Contains(t, body, `# TYPE hibernaut_go_heap_unused_bytes gauge`)
	require.Contains(t, body, `hibernaut_go_heap_unused_bytes `)
	require.Contains(t, body, `# TYPE hibernaut_go_heap_stacks_bytes gauge`)
	require.Contains(t, body, `hibernaut_go_heap_stacks_bytes `)
	require.Contains(t, body, `# TYPE hibernaut_go_gc_cycles_total counter`)
	require.Contains(t, body, `hibernaut_go_gc_cycles_total `)

	// Verify bounded cardinality: no pod, node, or snapshot_id label keys exist anywhere.
	require.NotContains(t, body, "snapshot_id=")
	require.NotContains(t, body, "pod=")
	require.NotContains(t, body, "node=")

	require.Equal(t, "408", StatusClassFromHTTP(http.StatusRequestTimeout, nil))
	require.Equal(t, "412", StatusClassFromHTTP(http.StatusPreconditionFailed, nil))
	require.Equal(t, "4xx_auth", StatusClassFromHTTP(http.StatusUnauthorized, nil))
	RecordGCSRequest("metadata", "2xx")
	RecordGCSRetry("upload", "stall_timeout")
	defaultBody := Default().RenderText()
	require.Contains(t, defaultBody, `hibernaut_gcs_requests_total{op="metadata",status_class="2xx"}`)
	require.Contains(t, defaultBody, `hibernaut_gcs_retries_total{op="upload",reason="stall_timeout"}`)

	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case "/ok":
			w.WriteHeader(http.StatusOK)
		case "/notfound":
			w.WriteHeader(http.StatusNotFound)
		default:
			w.WriteHeader(http.StatusServiceUnavailable)
		}
	}))
	defer srv.Close()

	rtReg := NewRegistry(false)
	cli := &http.Client{Transport: rtReg.WrapK8sClientTransport("controller", http.DefaultTransport)}
	for _, p := range []string{"/ok", "/notfound", "/err"} {
		resp, err := cli.Get(srv.URL + p)
		require.NoError(t, err)
		_ = resp.Body.Close()
	}
	rtBody := rtReg.RenderText()
	require.Contains(t, rtBody, `hibernaut_k8s_client_requests_total{component="controller",status_class="2xx"} 1`)
	require.Contains(t, rtBody, `hibernaut_k8s_client_requests_total{component="controller",status_class="404"} 1`)
	require.Contains(t, rtBody, `hibernaut_k8s_client_requests_total{component="controller",status_class="5xx"} 1`)
}
