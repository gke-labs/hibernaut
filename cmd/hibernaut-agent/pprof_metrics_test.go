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
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/go-logr/logr"
)

func TestAgentLoopbackPprofOptInAndMetricsMuxIsolation(t *testing.T) {
	agent := &HibernautAgent{log: logr.Discard()}

	// Default OFF: /debug/pprof/ must return 404 on both loopback and metrics muxes.
	t.Setenv("HIBERNAUT_AGENT_PPROF", "")
	loopOff := buildAgentLoopbackMux(agent)
	metricsOff := buildAgentMetricsMux()
	for _, path := range []string{"/debug/pprof/", "/debug/pprof/heap", "/debug/pprof/cmdline"} {
		recLoop := httptest.NewRecorder()
		loopOff.ServeHTTP(recLoop, httptest.NewRequest(http.MethodGet, path, nil))
		if recLoop.Code != http.StatusNotFound {
			t.Fatalf("default-off loopback %s: got %d, want 404", path, recLoop.Code)
		}
		recMet := httptest.NewRecorder()
		metricsOff.ServeHTTP(recMet, httptest.NewRequest(http.MethodGet, path, nil))
		if recMet.Code != http.StatusNotFound {
			t.Fatalf("default-off metrics mux %s: got %d, want 404", path, recMet.Code)
		}
	}

	// Enabled (HIBERNAUT_AGENT_PPROF=1): loopback serves pprof, :2113 metrics mux MUST still return 404.
	t.Setenv("HIBERNAUT_AGENT_PPROF", "1")
	loopOn := buildAgentLoopbackMux(agent)
	metricsOn := buildAgentMetricsMux()

	for _, path := range []string{"/debug/pprof/", "/debug/pprof/cmdline", "/debug/pprof/goroutine?debug=1", "/debug/pprof/heap?gc=1"} {
		recLoop := httptest.NewRecorder()
		loopOn.ServeHTTP(recLoop, httptest.NewRequest(http.MethodGet, path, nil))
		if recLoop.Code != http.StatusOK {
			t.Fatalf("enabled loopback %s: got %d, want 200", path, recLoop.Code)
		}
		recMet := httptest.NewRecorder()
		metricsOn.ServeHTTP(recMet, httptest.NewRequest(http.MethodGet, path, nil))
		if recMet.Code != http.StatusNotFound {
			t.Fatalf("enabled metrics mux MUST never expose pprof %s: got %d, want 404", path, recMet.Code)
		}
	}

	// Verify /metrics on metrics mux exposes Go runtime/metrics gauges.
	recMetrics := httptest.NewRecorder()
	metricsOn.ServeHTTP(recMetrics, httptest.NewRequest(http.MethodGet, "/metrics", nil))
	if recMetrics.Code != http.StatusOK {
		t.Fatalf("/metrics returned %d, want 200", recMetrics.Code)
	}
	body := recMetrics.Body.String()
	for _, metricName := range []string{
		"hibernaut_go_heap_live_bytes",
		"hibernaut_go_heap_goal_bytes",
		"hibernaut_go_heap_released_bytes",
		"hibernaut_go_heap_unused_bytes",
		"hibernaut_go_heap_stacks_bytes",
		"hibernaut_go_gc_cycles_total",
	} {
		if !strings.Contains(body, metricName) {
			t.Fatalf("/metrics output missing %s", metricName)
		}
	}
}
