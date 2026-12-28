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
	"bytes"
	"context"
	"errors"
	"fmt"
	"math"
	"net"
	"net/http"
	runtimemetrics "runtime/metrics"
	"sort"
	"strconv"
	"strings"
	"sync"

	"github.com/gke-labs/hibernaut/pkg/buildinfo"
)

var (
	defaultDurationBuckets = []float64{1, 2.5, 5, 10, 20, 30, 45, 60, 75, 90, 120, 150, 180, 240, 300, 420, 600}
	phaseDurationBuckets   = []float64{0.05, 0.1, 0.25, 0.5, 1, 2.5, 5, 10, 20, 30, 45, 60, 75, 90, 120, 150, 180, 240, 300, 420, 600}
	defaultBytesBuckets    = []float64{
		64 * 1024 * 1024,
		256 * 1024 * 1024,
		1 * 1024 * 1024 * 1024,
		4 * 1024 * 1024 * 1024,
		16 * 1024 * 1024 * 1024,
		64 * 1024 * 1024 * 1024,
		128 * 1024 * 1024 * 1024,
		256 * 1024 * 1024 * 1024,
		512 * 1024 * 1024 * 1024,
		1024 * 1024 * 1024 * 1024,
		2048 * 1024 * 1024 * 1024,
	}
	defaultThroughputMBpsBuckets = []float64{50, 100, 250, 500, 1000, 2000, 4000, 8000, 12000, 16000, 25000}
	orphanSweepDurationBuckets   = []float64{0.01, 0.05, 0.1, 0.25, 0.5, 1, 2.5, 5, 10, 25, 60}
)

type histogramState struct {
	buckets []float64
	counts  []uint64
	sum     float64
	count   uint64
}

func newHistogramState(buckets []float64) *histogramState {
	b := append([]float64(nil), buckets...)
	sort.Float64s(b)
	return &histogramState{
		buckets: b,
		counts:  make([]uint64, len(b)),
	}
}

func (h *histogramState) observe(v float64) {
	if math.IsNaN(v) || v < 0 {
		v = 0
	}
	for i, bound := range h.buckets {
		if v <= bound {
			h.counts[i]++
		}
	}
	h.sum += v
	h.count++
}

type labelPair struct {
	first  string
	second string
}

// HibernautKey identifies an active Hibernaut resource for per-resource gauges
// whose cardinality is strictly bounded to currently active non-terminal CRs.
type HibernautKey struct {
	Namespace string
	Name      string
}

// Registry provides concurrency-safe Prometheus metrics in text exposition format 0.0.4
// without introducing extra external module dependencies. All label sets are strictly bounded
// (no pod, node, or snapshot_id labels).
type Registry struct {
	mu                               sync.RWMutex
	checkpointDuration               *histogramState
	restoreDuration                  *histogramState
	restoreBytes                     *histogramState
	restoreThroughputMBps            *histogramState
	nvmlCollectorPauseDuration       *histogramState
	phaseDurations                   map[labelPair]*histogramState
	gcsRequestsTotal                 map[labelPair]uint64
	gcsRetriesTotal                  map[labelPair]uint64
	k8sClientRequestsTotal           map[labelPair]uint64
	agentActionForbiddenTotal        map[labelPair]uint64
	checkpointBytesTotal             uint64
	lastCheckpointBytes              uint64
	lastCheckpointMBps               float64
	carrierRawFallbacksTotal         uint64
	prestopLiveGetFailures           uint64
	orphanSweepErrorsTotal           uint64
	eventsDroppedTotal               uint64
	capacityAdvisorErrorsTotal       uint64
	preemptionsByReason              map[string]uint64
	coldRestartsByStage              map[string]uint64
	tokenRefreshFailures             map[string]uint64
	nvmlCollectorPausesByPhase       map[string]uint64
	workloadStateSyncFailures        map[string]uint64
	activeMigrationsByPhase          map[string]int64
	lastSnapshotAgeSeconds           map[labelPair]float64
	orphanSweepDurations             map[labelPair]*histogramState
	orphanSweepCandidatesTotal       map[labelPair]uint64
	orphanSweepFullPassesTotal       map[string]uint64
	orphanSweepSkippedTotal          map[string]uint64
	ownedBucketSnapshots             map[string]int64
	cpuStartupTaintRemovals          uint64
	gceLiveMigrationIgnoredTotal     map[string]uint64
	runtimeInfoErrorsTotal           map[string]uint64
	runtimeNameRefusedTotal          map[string]uint64
	workloadStateMalformedPriorTotal map[string]uint64
	gangCutsTotal                    map[labelPair]uint64
	includeControllerGauges          bool
	hasKubeletGraceGauge             bool
	kubeletNonCritGraceSeconds       float64
	kubeletGraceInsufficient         bool
}

var defaultRegistry = NewRegistry(false)

func Default() *Registry {
	return defaultRegistry
}

func NewRegistry(includeControllerGauges bool) *Registry {
	return &Registry{
		checkpointDuration:               newHistogramState(defaultDurationBuckets),
		restoreDuration:                  newHistogramState(defaultDurationBuckets),
		restoreBytes:                     newHistogramState(defaultBytesBuckets),
		restoreThroughputMBps:            newHistogramState(defaultThroughputMBpsBuckets),
		nvmlCollectorPauseDuration:       newHistogramState(phaseDurationBuckets),
		phaseDurations:                   make(map[labelPair]*histogramState),
		gcsRequestsTotal:                 make(map[labelPair]uint64),
		gcsRetriesTotal:                  make(map[labelPair]uint64),
		k8sClientRequestsTotal:           make(map[labelPair]uint64),
		agentActionForbiddenTotal:        make(map[labelPair]uint64),
		preemptionsByReason:              make(map[string]uint64),
		coldRestartsByStage:              make(map[string]uint64),
		tokenRefreshFailures:             make(map[string]uint64),
		nvmlCollectorPausesByPhase:       make(map[string]uint64),
		workloadStateSyncFailures:        make(map[string]uint64),
		activeMigrationsByPhase:          make(map[string]int64),
		lastSnapshotAgeSeconds:           make(map[labelPair]float64),
		orphanSweepDurations:             make(map[labelPair]*histogramState),
		orphanSweepCandidatesTotal:       make(map[labelPair]uint64),
		orphanSweepFullPassesTotal:       make(map[string]uint64),
		orphanSweepSkippedTotal:          make(map[string]uint64),
		ownedBucketSnapshots:             make(map[string]int64),
		gceLiveMigrationIgnoredTotal:     make(map[string]uint64),
		runtimeInfoErrorsTotal:           make(map[string]uint64),
		runtimeNameRefusedTotal:          make(map[string]uint64),
		workloadStateMalformedPriorTotal: make(map[string]uint64),
		gangCutsTotal:                    make(map[labelPair]uint64),
		includeControllerGauges:          includeControllerGauges,
	}
}

func sanitizeLabelValue(v string) string {
	v = strings.TrimSpace(v)
	if v == "" {
		return "unknown"
	}
	replacer := strings.NewReplacer(`\`, `\\`, `"`, `\"`, "\n", `\n`)
	return replacer.Replace(v)
}

// StatusClassFromHTTP maps an HTTP status code or transport error into a bounded
// low-cardinality status_class label value for hibernaut_gcs_requests_total.
func StatusClassFromHTTP(statusCode int, err error) string {
	if err != nil {
		if errors.Is(err, context.Canceled) {
			return "canceled"
		}
		if errors.Is(err, context.DeadlineExceeded) {
			return "timeout"
		}
		var netErr net.Error
		if errors.As(err, &netErr) && netErr.Timeout() {
			return "timeout"
		}
		return "transport_error"
	}
	switch {
	case statusCode >= 200 && statusCode < 300:
		return "2xx"
	case statusCode >= 300 && statusCode < 400:
		return "3xx"
	case statusCode == http.StatusUnauthorized || statusCode == http.StatusForbidden:
		return "4xx_auth"
	case statusCode == http.StatusNotFound:
		return "404"
	case statusCode == http.StatusRequestTimeout:
		return "408"
	case statusCode == http.StatusPreconditionFailed:
		return "412"
	case statusCode == http.StatusTooManyRequests:
		return "429"
	case statusCode >= 400 && statusCode < 500:
		return "4xx"
	case statusCode >= 500 && statusCode < 600:
		return "5xx"
	default:
		return "unknown"
	}
}

func (r *Registry) EnableControllerMetrics() {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.includeControllerGauges = true
}

func (r *Registry) RecordPreemption(reason string) {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.preemptionsByReason[sanitizeLabelValue(reason)]++
}

func (r *Registry) ObserveCheckpoint(durationSeconds float64, totalBytes int64, throughputMBps float64) {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.checkpointDuration.observe(durationSeconds)
	if totalBytes > 0 {
		r.checkpointBytesTotal += uint64(totalBytes)
		r.lastCheckpointBytes = uint64(totalBytes)
	}
	if throughputMBps >= 0 {
		r.lastCheckpointMBps = throughputMBps
	}
}

func (r *Registry) ObserveRestore(durationSeconds float64) {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.restoreDuration.observe(durationSeconds)
}

func (r *Registry) ObserveRestoreTransfer(totalBytes int64, throughputMBps float64) {
	r.mu.Lock()
	defer r.mu.Unlock()
	if totalBytes >= 0 {
		r.restoreBytes.observe(float64(totalBytes))
	}
	if throughputMBps >= 0 {
		r.restoreThroughputMBps.observe(throughputMBps)
	}
}

func (r *Registry) ObservePhaseDuration(operation, phase string, durationSeconds float64) {
	key := labelPair{
		first:  sanitizeLabelValue(operation),
		second: sanitizeLabelValue(phase),
	}
	r.mu.Lock()
	defer r.mu.Unlock()
	h, ok := r.phaseDurations[key]
	if !ok {
		h = newHistogramState(phaseDurationBuckets)
		r.phaseDurations[key] = h
	}
	h.observe(durationSeconds)
}

func (r *Registry) RecordGCSRequest(op, statusClass string) {
	key := labelPair{
		first:  sanitizeLabelValue(op),
		second: sanitizeLabelValue(statusClass),
	}
	r.mu.Lock()
	defer r.mu.Unlock()
	r.gcsRequestsTotal[key]++
}

func (r *Registry) RecordGCSRetry(op, reason string) {
	key := labelPair{
		first:  sanitizeLabelValue(op),
		second: sanitizeLabelValue(reason),
	}
	r.mu.Lock()
	defer r.mu.Unlock()
	r.gcsRetriesTotal[key]++
}

// RecordGCSRequest records a GCS HTTP request on the default Prometheus registry.
func RecordGCSRequest(op, statusClass string) {
	Default().RecordGCSRequest(op, statusClass)
}

// RecordGCSRetry records a GCS retry attempt on the default Prometheus registry.
func RecordGCSRetry(op, reason string) {
	Default().RecordGCSRetry(op, reason)
}

func (r *Registry) RecordColdRestart(stage string) {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.coldRestartsByStage[sanitizeLabelValue(stage)]++
}

func (r *Registry) RecordTokenRefreshFailure(component string) {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.tokenRefreshFailures[sanitizeLabelValue(component)]++
}

// RecordTokenRefreshFailure records an OAuth2 / Workload Identity token refresh failure on the default registry.
func RecordTokenRefreshFailure(component string) {
	Default().RecordTokenRefreshFailure(component)
}

func (r *Registry) RecordCarrierRawFallback(n uint64) {
	if n == 0 {
		return
	}
	r.mu.Lock()
	defer r.mu.Unlock()
	r.carrierRawFallbacksTotal += n
}

// RecordCarrierRawFallback records file-backed chunks that fell back to zero-RAM raw upload on the default registry.
func RecordCarrierRawFallback(n uint64) {
	Default().RecordCarrierRawFallback(n)
}

func (r *Registry) RecordPrestopLiveGetFailure() {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.prestopLiveGetFailures++
}

// RecordPrestopLiveGetFailure records a preStop live Pod GET failure after bounded retries on the default registry.
func RecordPrestopLiveGetFailure() {
	Default().RecordPrestopLiveGetFailure()
}

func (r *Registry) ObserveNVMLCollectorPause(phase string, durationSeconds float64) {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.nvmlCollectorPausesByPhase[sanitizeLabelValue(phase)]++
	r.nvmlCollectorPauseDuration.observe(durationSeconds)
}

// ObserveNVMLCollectorPause records an NVML collector pause window and its duration on the default registry.
func ObserveNVMLCollectorPause(phase string, durationSeconds float64) {
	Default().ObserveNVMLCollectorPause(phase, durationSeconds)
}

func (r *Registry) RecordOrphanSweepError() {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.orphanSweepErrorsTotal++
}

// RecordOrphanSweepError records an orphan snapshot sweep error on the default registry.
func RecordOrphanSweepError() {
	Default().RecordOrphanSweepError()
}

func (r *Registry) ObserveOrphanSweepDuration(phase, bucket string, durationSeconds float64) {
	key := labelPair{
		first:  sanitizeLabelValue(phase),
		second: sanitizeLabelValue(bucket),
	}
	r.mu.Lock()
	defer r.mu.Unlock()
	h, ok := r.orphanSweepDurations[key]
	if !ok {
		h = newHistogramState(orphanSweepDurationBuckets)
		r.orphanSweepDurations[key] = h
	}
	h.observe(durationSeconds)
}

func (r *Registry) RecordOrphanSweepCandidate(bucket, result string) {
	key := labelPair{
		first:  sanitizeLabelValue(bucket),
		second: sanitizeLabelValue(result),
	}
	r.mu.Lock()
	defer r.mu.Unlock()
	r.orphanSweepCandidatesTotal[key]++
}

func (r *Registry) RecordOrphanSweepFullPass(bucket string) {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.orphanSweepFullPassesTotal[sanitizeLabelValue(bucket)]++
}

func (r *Registry) RecordOrphanSweepSkipped(reason string) {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.orphanSweepSkippedTotal[sanitizeLabelValue(reason)]++
}

func (r *Registry) SetOwnedBucketSnapshots(bucket string, count int64) {
	if count < 0 {
		count = 0
	}
	r.mu.Lock()
	defer r.mu.Unlock()
	r.ownedBucketSnapshots[sanitizeLabelValue(bucket)] = count
}

func (r *Registry) RecordCPUStartupTaintRemoval() {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.cpuStartupTaintRemovals++
}

func (r *Registry) RecordGCELiveMigrationIgnored(endpoint string) {
	ep := sanitizeLabelValue(endpoint)
	r.mu.Lock()
	defer r.mu.Unlock()
	r.gceLiveMigrationIgnoredTotal[ep]++
}

func (r *Registry) RecordRuntimeInfoError(outcome string) {
	out := sanitizeLabelValue(outcome)
	r.mu.Lock()
	defer r.mu.Unlock()
	r.runtimeInfoErrorsTotal[out]++
}

func (r *Registry) RecordRuntimeNameRefused(runtimeCategory string) {
	cat := sanitizeLabelValue(runtimeCategory)
	r.mu.Lock()
	defer r.mu.Unlock()
	r.runtimeNameRefusedTotal[cat]++
}

func (r *Registry) RecordGangCut(reason, mode string) {
	key := labelPair{
		first:  sanitizeLabelValue(reason),
		second: sanitizeLabelValue(mode),
	}
	r.mu.Lock()
	defer r.mu.Unlock()
	r.gangCutsTotal[key]++
}

func (r *Registry) RecordWorkloadStateSyncFailure(component string) {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.workloadStateSyncFailures[sanitizeLabelValue(component)]++
}

func (r *Registry) RecordWorkloadStateMalformedPrior(reason string) {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.workloadStateMalformedPriorTotal[sanitizeLabelValue(reason)]++
}

// RecordWorkloadStateSyncFailure records a GCS WorkloadState persistence or hydration failure on the default registry.
func RecordWorkloadStateSyncFailure(component string) {
	Default().RecordWorkloadStateSyncFailure(component)
}

func (r *Registry) IncWorkloadStateSyncFailure(component string) {
	r.RecordWorkloadStateSyncFailure(component)
}

// IncWorkloadStateSyncFailure increments hibernaut_workload_state_sync_failures_total for component on the default registry.
func IncWorkloadStateSyncFailure(component string) {
	Default().RecordWorkloadStateSyncFailure(component)
}

func (r *Registry) IncK8sClientRequest(component, statusClass string) {
	key := labelPair{
		first:  sanitizeLabelValue(component),
		second: sanitizeLabelValue(statusClass),
	}
	r.mu.Lock()
	defer r.mu.Unlock()
	r.k8sClientRequestsTotal[key]++
}

// IncK8sClientRequest increments hibernaut_k8s_client_requests_total on the default registry.
func IncK8sClientRequest(component, statusClass string) {
	Default().IncK8sClientRequest(component, statusClass)
}

func (r *Registry) RecordAgentActionForbidden(action, reason string) {
	key := labelPair{
		first:  sanitizeLabelValue(action),
		second: sanitizeLabelValue(reason),
	}
	r.mu.Lock()
	defer r.mu.Unlock()
	r.agentActionForbiddenTotal[key]++
}

// RecordAgentActionForbidden increments hibernaut_agent_action_forbidden_total on the default registry.
func RecordAgentActionForbidden(action, reason string) {
	Default().RecordAgentActionForbidden(action, reason)
}

type k8sMetricsRoundTripper struct {
	reg       *Registry
	component string
	rt        http.RoundTripper
}

func (w *k8sMetricsRoundTripper) RoundTrip(req *http.Request) (*http.Response, error) {
	resp, err := w.rt.RoundTrip(req)
	code := 0
	if resp != nil {
		code = resp.StatusCode
	}
	w.reg.IncK8sClientRequest(w.component, StatusClassFromHTTP(code, err))
	return resp, err
}

func (w *k8sMetricsRoundTripper) WrappedRoundTripper() http.RoundTripper {
	return w.rt
}

// WrapK8sClientTransport wraps an http.RoundTripper to record bounded status_class counters
// on r for every Kubernetes API server request issued by component.
func (r *Registry) WrapK8sClientTransport(component string, rt http.RoundTripper) http.RoundTripper {
	if rt == nil {
		rt = http.DefaultTransport
	}
	if r == nil {
		r = Default()
	}
	return &k8sMetricsRoundTripper{
		reg:       r,
		component: sanitizeLabelValue(component),
		rt:        rt,
	}
}

// WrapK8sClientTransport wraps an http.RoundTripper to record hibernaut_k8s_client_requests_total
// on the default registry for every Kubernetes API server request issued by component.
func WrapK8sClientTransport(component string, rt http.RoundTripper) http.RoundTripper {
	return Default().WrapK8sClientTransport(component, rt)
}

func (r *Registry) IncEventsDropped() {
	r.AddEventsDropped(1)
}

func (r *Registry) AddEventsDropped(n uint64) {
	if n == 0 {
		return
	}
	r.mu.Lock()
	defer r.mu.Unlock()
	r.eventsDroppedTotal += n
}

// IncEventsDropped increments hibernaut_events_dropped_total by 1 on the default registry.
func IncEventsDropped() {
	Default().AddEventsDropped(1)
}

// AddEventsDropped increments hibernaut_events_dropped_total by n on the default registry.
func AddEventsDropped(n uint64) {
	Default().AddEventsDropped(n)
}

func (r *Registry) IncCapacityAdvisorError() {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.capacityAdvisorErrorsTotal++
}

// IncCapacityAdvisorError increments hibernaut_capacity_advisor_errors_total on the default registry.
func IncCapacityAdvisorError() {
	Default().IncCapacityAdvisorError()
}

func (r *Registry) SetKubeletNonCriticalGrace(seconds float64, insufficient bool) {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.hasKubeletGraceGauge = true
	if math.IsNaN(seconds) || seconds < 0 {
		seconds = 0
	}
	r.kubeletNonCritGraceSeconds = seconds
	r.kubeletGraceInsufficient = insufficient
}

// SetKubeletNonCriticalGrace records the node's effective non-critical kubelet shutdown grace budget
// and whether it falls below Hibernaut's 100s Spot checkpoint safety threshold on the default registry.
func SetKubeletNonCriticalGrace(seconds float64, insufficient bool) {
	Default().SetKubeletNonCriticalGrace(seconds, insufficient)
}

func (r *Registry) SetActiveMigrationsByPhase(counts map[string]int64) {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.includeControllerGauges = true
	next := make(map[string]int64, len(counts))
	for k, v := range counts {
		next[sanitizeLabelValue(k)] = v
	}
	r.activeMigrationsByPhase = next
}

// ReplaceLastSnapshotAges atomically replaces the hibernaut_last_snapshot_age_seconds
// gauge map with the ages of active non-terminal Hibernaut resources that currently hold
// a committed snapshot. Omitted resources (deleted, terminal, or without a snapshot) are
// dropped immediately so stale label series never leak.
func (r *Registry) ReplaceLastSnapshotAges(ages map[HibernautKey]float64) {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.includeControllerGauges = true
	next := make(map[labelPair]float64, len(ages))
	for k, v := range ages {
		ns := strings.TrimSpace(k.Namespace)
		name := strings.TrimSpace(k.Name)
		if ns == "" || name == "" {
			continue
		}
		if math.IsNaN(v) || math.IsInf(v, 0) || v < 0 {
			v = 0
		}
		next[labelPair{
			first:  sanitizeLabelValue(ns),
			second: sanitizeLabelValue(name),
		}] = v
	}
	r.lastSnapshotAgeSeconds = next
}

// ClearLastSnapshotAges removes all hibernaut_last_snapshot_age_seconds series
// (for example when a controller replica steps down from leadership).
func (r *Registry) ClearLastSnapshotAges() {
	r.mu.Lock()
	defer r.mu.Unlock()
	clear(r.lastSnapshotAgeSeconds)
}

func writeHistogram(buf *bytes.Buffer, name, help string, h *histogramState) {
	fmt.Fprintf(buf, "# HELP %s %s\n", name, help)
	fmt.Fprintf(buf, "# TYPE %s histogram\n", name)
	for i, bound := range h.buckets {
		fmt.Fprintf(buf, "%s_bucket{le=\"%s\"} %d\n", name, strconv.FormatFloat(bound, 'f', -1, 64), h.counts[i])
	}
	fmt.Fprintf(buf, "%s_bucket{le=\"+Inf\"} %d\n", name, h.count)
	fmt.Fprintf(buf, "%s_sum %s\n", name, strconv.FormatFloat(h.sum, 'f', 6, 64))
	fmt.Fprintf(buf, "%s_count %d\n", name, h.count)
}

func sortedLabelPairs[V any](m map[labelPair]V) []labelPair {
	keys := make([]labelPair, 0, len(m))
	for k := range m {
		keys = append(keys, k)
	}
	sort.Slice(keys, func(i, j int) bool {
		if keys[i].first != keys[j].first {
			return keys[i].first < keys[j].first
		}
		return keys[i].second < keys[j].second
	})
	return keys
}

func writeLabeledHistograms(buf *bytes.Buffer, name, help, label1, label2 string, series map[labelPair]*histogramState) {
	fmt.Fprintf(buf, "# HELP %s %s\n", name, help)
	fmt.Fprintf(buf, "# TYPE %s histogram\n", name)
	for _, k := range sortedLabelPairs(series) {
		h := series[k]
		prefix := fmt.Sprintf(`%s="%s",%s="%s"`, label1, k.first, label2, k.second)
		for i, bound := range h.buckets {
			fmt.Fprintf(buf, "%s_bucket{%s,le=\"%s\"} %d\n", name, prefix, strconv.FormatFloat(bound, 'f', -1, 64), h.counts[i])
		}
		fmt.Fprintf(buf, "%s_bucket{%s,le=\"+Inf\"} %d\n", name, prefix, h.count)
		fmt.Fprintf(buf, "%s_sum{%s} %s\n", name, prefix, strconv.FormatFloat(h.sum, 'f', 6, 64))
		fmt.Fprintf(buf, "%s_count{%s} %d\n", name, prefix, h.count)
	}
}

func writeLabeledCounterPairs(buf *bytes.Buffer, name, help, label1, label2 string, counts map[labelPair]uint64) {
	fmt.Fprintf(buf, "# HELP %s %s\n", name, help)
	fmt.Fprintf(buf, "# TYPE %s counter\n", name)
	if len(counts) == 0 {
		fmt.Fprintf(buf, "%s{%s=\"none\",%s=\"none\"} 0\n", name, label1, label2)
		return
	}
	for _, k := range sortedLabelPairs(counts) {
		fmt.Fprintf(buf, "%s{%s=\"%s\",%s=\"%s\"} %d\n", name, label1, k.first, label2, k.second, counts[k])
	}
}

func (r *Registry) RenderText() string {
	r.mu.RLock()
	defer r.mu.RUnlock()

	var buf bytes.Buffer

	fmt.Fprintln(&buf, "# HELP hibernaut_build_info Build version and git commit metadata for GKE Hibernaut.")
	fmt.Fprintln(&buf, "# TYPE hibernaut_build_info gauge")
	fmt.Fprintf(&buf, "hibernaut_build_info{version=\"%s\",git_commit=\"%s\"} 1\n",
		sanitizeLabelValue(buildinfo.EffectiveVersion()),
		sanitizeLabelValue(buildinfo.EffectiveGitCommit()),
	)

	writeHistogram(&buf,
		"hibernaut_checkpoint_duration_seconds",
		"End-to-end duration in seconds of GPU and CPU checkpoint capture and GCS commit.",
		r.checkpointDuration,
	)

	fmt.Fprintln(&buf, "# HELP hibernaut_checkpoint_bytes_total Cumulative checkpoint bytes streamed to GCS.")
	fmt.Fprintln(&buf, "# TYPE hibernaut_checkpoint_bytes_total counter")
	fmt.Fprintf(&buf, "hibernaut_checkpoint_bytes_total %d\n", r.checkpointBytesTotal)

	fmt.Fprintln(&buf, "# HELP hibernaut_checkpoint_bytes Size in bytes of the most recent committed checkpoint.")
	fmt.Fprintln(&buf, "# TYPE hibernaut_checkpoint_bytes gauge")
	fmt.Fprintf(&buf, "hibernaut_checkpoint_bytes %d\n", r.lastCheckpointBytes)

	fmt.Fprintln(&buf, "# HELP hibernaut_checkpoint_throughput_mbps Effective streaming throughput in MiB/s of the most recent checkpoint.")
	fmt.Fprintln(&buf, "# TYPE hibernaut_checkpoint_throughput_mbps gauge")
	fmt.Fprintf(&buf, "hibernaut_checkpoint_throughput_mbps %s\n", strconv.FormatFloat(r.lastCheckpointMBps, 'f', 2, 64))

	writeHistogram(&buf,
		"hibernaut_restore_duration_seconds",
		"End-to-end duration in seconds of parallel GCS download and CRIU plus CUDA warm restore.",
		r.restoreDuration,
	)

	writeHistogram(&buf,
		"hibernaut_restore_bytes",
		"Distribution of snapshot bytes staged for warm restore.",
		r.restoreBytes,
	)

	writeHistogram(&buf,
		"hibernaut_restore_throughput_mbps",
		"Distribution of effective GCS snapshot download throughput in MiB/s during warm restore.",
		r.restoreThroughputMBps,
	)

	writeLabeledHistograms(&buf,
		"hibernaut_phase_duration_seconds",
		"Duration in seconds of bounded checkpoint and restore sub-phases.",
		"operation",
		"phase",
		r.phaseDurations,
	)

	writeLabeledCounterPairs(&buf,
		"hibernaut_gcs_requests_total",
		"Total GCS HTTP requests issued by operation and bounded status class.",
		"op",
		"status_class",
		r.gcsRequestsTotal,
	)

	writeLabeledCounterPairs(&buf,
		"hibernaut_gcs_retries_total",
		"Total GCS retry attempts by operation and bounded retry reason.",
		"op",
		"reason",
		r.gcsRetriesTotal,
	)

	writeLabeledCounterPairs(&buf,
		"hibernaut_k8s_client_requests_total",
		"Total Kubernetes API server HTTP requests issued by component and bounded status class.",
		"component",
		"status_class",
		r.k8sClientRequestsTotal,
	)

	writeLabeledCounterPairs(&buf,
		"hibernaut_agent_action_forbidden_total",
		"Total HTTP 403 Forbidden responses returned by /internal/agent-action by action and bounded reason.",
		"action",
		"reason",
		r.agentActionForbiddenTotal,
	)

	fmt.Fprintln(&buf, "# HELP hibernaut_preemptions_total Total Spot VM and Kueue preemption or eviction events handled.")
	fmt.Fprintln(&buf, "# TYPE hibernaut_preemptions_total counter")
	if len(r.preemptionsByReason) == 0 {
		fmt.Fprintln(&buf, `hibernaut_preemptions_total{reason="none"} 0`)
	} else {
		reasons := make([]string, 0, len(r.preemptionsByReason))
		for k := range r.preemptionsByReason {
			reasons = append(reasons, k)
		}
		sort.Strings(reasons)
		for _, k := range reasons {
			fmt.Fprintf(&buf, "hibernaut_preemptions_total{reason=\"%s\"} %d\n", k, r.preemptionsByReason[k])
		}
	}

	fmt.Fprintln(&buf, "# HELP hibernaut_fallback_cold_restarts_total Total ColdRestart fallbacks triggered when warm checkpoint or restore cannot complete.")
	fmt.Fprintln(&buf, "# TYPE hibernaut_fallback_cold_restarts_total counter")
	if len(r.coldRestartsByStage) == 0 {
		fmt.Fprintln(&buf, `hibernaut_fallback_cold_restarts_total{stage="none"} 0`)
	} else {
		stages := make([]string, 0, len(r.coldRestartsByStage))
		for k := range r.coldRestartsByStage {
			stages = append(stages, k)
		}
		sort.Strings(stages)
		for _, k := range stages {
			fmt.Fprintf(&buf, "hibernaut_fallback_cold_restarts_total{stage=\"%s\"} %d\n", k, r.coldRestartsByStage[k])
		}
	}

	fmt.Fprintln(&buf, "# HELP hibernaut_token_refresh_failures_total Total OAuth2 and Workload Identity token refresh failures by component.")
	fmt.Fprintln(&buf, "# TYPE hibernaut_token_refresh_failures_total counter")
	if len(r.tokenRefreshFailures) == 0 {
		fmt.Fprintln(&buf, `hibernaut_token_refresh_failures_total{component="none"} 0`)
	} else {
		comps := make([]string, 0, len(r.tokenRefreshFailures))
		for k := range r.tokenRefreshFailures {
			comps = append(comps, k)
		}
		sort.Strings(comps)
		for _, k := range comps {
			fmt.Fprintf(&buf, "hibernaut_token_refresh_failures_total{component=\"%s\"} %d\n", k, r.tokenRefreshFailures[k])
		}
	}

	fmt.Fprintln(&buf, "# HELP hibernaut_gcs_carrier_raw_fallback_chunks_total Total file-backed chunks that fell back to zero-RAM raw upload when the node raw memory pool was full.")
	fmt.Fprintln(&buf, "# TYPE hibernaut_gcs_carrier_raw_fallback_chunks_total counter")
	fmt.Fprintf(&buf, "hibernaut_gcs_carrier_raw_fallback_chunks_total %d\n", r.carrierRawFallbacksTotal)

	fmt.Fprintln(&buf, "# HELP hibernaut_prestop_live_get_failures_total Total preStop live Pod API GET refresh failures after bounded retries where capture was safely skipped.")
	fmt.Fprintln(&buf, "# TYPE hibernaut_prestop_live_get_failures_total counter")
	fmt.Fprintf(&buf, "hibernaut_prestop_live_get_failures_total %d\n", r.prestopLiveGetFailures)

	fmt.Fprintln(&buf, "# HELP hibernaut_nvml_collector_pauses_total Total host NVML telemetry collector pause windows by phase.")
	fmt.Fprintln(&buf, "# TYPE hibernaut_nvml_collector_pauses_total counter")
	if len(r.nvmlCollectorPausesByPhase) == 0 {
		fmt.Fprintln(&buf, `hibernaut_nvml_collector_pauses_total{phase="none"} 0`)
	} else {
		phases := make([]string, 0, len(r.nvmlCollectorPausesByPhase))
		for k := range r.nvmlCollectorPausesByPhase {
			phases = append(phases, k)
		}
		sort.Strings(phases)
		for _, k := range phases {
			fmt.Fprintf(&buf, "hibernaut_nvml_collector_pauses_total{phase=\"%s\"} %d\n", k, r.nvmlCollectorPausesByPhase[k])
		}
	}

	writeHistogram(&buf,
		"hibernaut_nvml_collector_pause_duration_seconds",
		"Duration in seconds of host NVML telemetry collector pause windows.",
		r.nvmlCollectorPauseDuration,
	)

	fmt.Fprintln(&buf, "# HELP hibernaut_orphan_sweep_errors_total Total orphan snapshot garbage-collection sweeps skipped or partially skipped due to GCS errors.")
	fmt.Fprintln(&buf, "# TYPE hibernaut_orphan_sweep_errors_total counter")
	fmt.Fprintf(&buf, "hibernaut_orphan_sweep_errors_total %d\n", r.orphanSweepErrorsTotal)

	fmt.Fprintln(&buf, "# HELP hibernaut_events_dropped_total Total Kubernetes Events dropped due to async queue saturation, dispatcher closure, or API server errors.")
	fmt.Fprintln(&buf, "# TYPE hibernaut_events_dropped_total counter")
	fmt.Fprintf(&buf, "hibernaut_events_dropped_total %d\n", r.eventsDroppedTotal)

	fmt.Fprintln(&buf, "# HELP hibernaut_capacity_advisor_errors_total Total cold-cache GCE Capacity Advisor lookup failures.")
	fmt.Fprintln(&buf, "# TYPE hibernaut_capacity_advisor_errors_total counter")
	fmt.Fprintf(&buf, "hibernaut_capacity_advisor_errors_total %d\n", r.capacityAdvisorErrorsTotal)

	fmt.Fprintln(&buf, "# HELP hibernaut_workload_state_sync_failures_total Total GCS WorkloadState persistence failures by component.")
	fmt.Fprintln(&buf, "# TYPE hibernaut_workload_state_sync_failures_total counter")
	if len(r.workloadStateSyncFailures) == 0 {
		fmt.Fprintln(&buf, `hibernaut_workload_state_sync_failures_total{component="none"} 0`)
	} else {
		comps := make([]string, 0, len(r.workloadStateSyncFailures))
		for k := range r.workloadStateSyncFailures {
			comps = append(comps, k)
		}
		sort.Strings(comps)
		for _, k := range comps {
			fmt.Fprintf(&buf, "hibernaut_workload_state_sync_failures_total{component=\"%s\"} %d\n", k, r.workloadStateSyncFailures[k])
		}
	}

	if r.hasKubeletGraceGauge {
		fmt.Fprintln(&buf, "# HELP hibernaut_kubelet_noncritical_grace_seconds Effective non-critical kubelet graceful node shutdown window in seconds observed on this node.")
		fmt.Fprintln(&buf, "# TYPE hibernaut_kubelet_noncritical_grace_seconds gauge")
		fmt.Fprintf(&buf, "hibernaut_kubelet_noncritical_grace_seconds %s\n", strconv.FormatFloat(r.kubeletNonCritGraceSeconds, 'f', 2, 64))

		insuffVal := 0
		if r.kubeletGraceInsufficient {
			insuffVal = 1
		}
		fmt.Fprintln(&buf, "# HELP hibernaut_kubelet_grace_insufficient Set to 1 when the node kubelet non-critical shutdown grace window is shorter than 100 seconds.")
		fmt.Fprintln(&buf, "# TYPE hibernaut_kubelet_grace_insufficient gauge")
		fmt.Fprintf(&buf, "hibernaut_kubelet_grace_insufficient %d\n", insuffVal)
	}

	fmt.Fprintln(&buf, "# HELP hibernaut_gce_live_migration_events_ignored_total Total GCE MIGRATE_ON_HOST_MAINTENANCE signals ignored without cordoning or capturing.")
	fmt.Fprintln(&buf, "# TYPE hibernaut_gce_live_migration_events_ignored_total counter")
	if len(r.gceLiveMigrationIgnoredTotal) == 0 {
		fmt.Fprintln(&buf, `hibernaut_gce_live_migration_events_ignored_total{endpoint="none"} 0`)
	} else {
		eps := make([]string, 0, len(r.gceLiveMigrationIgnoredTotal))
		for k := range r.gceLiveMigrationIgnoredTotal {
			eps = append(eps, k)
		}
		sort.Strings(eps)
		for _, k := range eps {
			fmt.Fprintf(&buf, "hibernaut_gce_live_migration_events_ignored_total{endpoint=\"%s\"} %d\n", k, r.gceLiveMigrationIgnoredTotal[k])
		}
	}

	fmt.Fprintln(&buf, "# HELP hibernaut_runtime_info_errors_total Total containerd runtime inspection errors by bounded outcome.")
	fmt.Fprintln(&buf, "# TYPE hibernaut_runtime_info_errors_total counter")
	if len(r.runtimeInfoErrorsTotal) == 0 {
		fmt.Fprintln(&buf, `hibernaut_runtime_info_errors_total{outcome="none"} 0`)
	} else {
		outs := make([]string, 0, len(r.runtimeInfoErrorsTotal))
		for k := range r.runtimeInfoErrorsTotal {
			outs = append(outs, k)
		}
		sort.Strings(outs)
		for _, k := range outs {
			fmt.Fprintf(&buf, "hibernaut_runtime_info_errors_total{outcome=\"%s\"} %d\n", k, r.runtimeInfoErrorsTotal[k])
		}
	}

	fmt.Fprintln(&buf, "# HELP hibernaut_runtime_name_refused_total Total capture or restore operations refused because containerd Runtime.Name was not io.containerd.runc.v2.")
	fmt.Fprintln(&buf, "# TYPE hibernaut_runtime_name_refused_total counter")
	if len(r.runtimeNameRefusedTotal) == 0 {
		fmt.Fprintln(&buf, `hibernaut_runtime_name_refused_total{runtime="none"} 0`)
	} else {
		cats := make([]string, 0, len(r.runtimeNameRefusedTotal))
		for k := range r.runtimeNameRefusedTotal {
			cats = append(cats, k)
		}
		sort.Strings(cats)
		for _, k := range cats {
			fmt.Fprintf(&buf, "hibernaut_runtime_name_refused_total{runtime=\"%s\"} %d\n", k, r.runtimeNameRefusedTotal[k])
		}
	}

	fmt.Fprintln(&buf, "# HELP hibernaut_workload_state_malformed_prior_total Total malformed, empty, or signature-invalid prior WorkloadState objects encountered during SaveWorkloadState.")
	fmt.Fprintln(&buf, "# TYPE hibernaut_workload_state_malformed_prior_total counter")
	if len(r.workloadStateMalformedPriorTotal) == 0 {
		fmt.Fprintln(&buf, `hibernaut_workload_state_malformed_prior_total{reason="none"} 0`)
	} else {
		reasons := make([]string, 0, len(r.workloadStateMalformedPriorTotal))
		for k := range r.workloadStateMalformedPriorTotal {
			reasons = append(reasons, k)
		}
		sort.Strings(reasons)
		for _, k := range reasons {
			fmt.Fprintf(&buf, "hibernaut_workload_state_malformed_prior_total{reason=\"%s\"} %d\n", k, r.workloadStateMalformedPriorTotal[k])
		}
	}

	if r.includeControllerGauges {
		fmt.Fprintln(&buf, "# HELP hibernaut_active_workloads Current count of Hibernaut resources by phase.")
		fmt.Fprintln(&buf, "# TYPE hibernaut_active_workloads gauge")
		phases := []string{"Pending", "Running", "Snapshotting", "Migrating", "Suspended", "Restoring", "Resumed", "Completed", "Failed"}
		seen := make(map[string]bool, len(phases))
		for _, p := range phases {
			seen[p] = true
			fmt.Fprintf(&buf, "hibernaut_active_workloads{phase=\"%s\"} %d\n", p, r.activeMigrationsByPhase[p])
		}
		extra := make([]string, 0)
		for p := range r.activeMigrationsByPhase {
			if !seen[p] {
				extra = append(extra, p)
			}
		}
		sort.Strings(extra)
		for _, p := range extra {
			fmt.Fprintf(&buf, "hibernaut_active_workloads{phase=\"%s\"} %d\n", p, r.activeMigrationsByPhase[p])
		}

		writeLabeledHistograms(&buf,
			"hibernaut_orphan_sweep_duration_seconds",
			"Duration in seconds of orphan snapshot sweep phases per bucket.",
			"phase",
			"bucket",
			r.orphanSweepDurations,
		)

		writeLabeledCounterPairs(&buf,
			"hibernaut_orphan_sweep_candidates_total",
			"Total orphan snapshot sweep candidates evaluated by bucket and bounded outcome.",
			"bucket",
			"result",
			r.orphanSweepCandidatesTotal,
		)

		writeLabeledCounterPairs(&buf,
			"hibernaut_gang_cuts_total",
			"Total multi-node gang cuts initiated or upgraded to full-gang by verified reason and cut mode.",
			"reason",
			"mode",
			r.gangCutsTotal,
		)

		fmt.Fprintln(&buf, "# HELP hibernaut_orphan_sweep_full_passes_total Total completed full orphan sweep listing passes per owned bucket.")
		fmt.Fprintln(&buf, "# TYPE hibernaut_orphan_sweep_full_passes_total counter")
		if len(r.orphanSweepFullPassesTotal) == 0 {
			fmt.Fprintln(&buf, `hibernaut_orphan_sweep_full_passes_total{bucket="none"} 0`)
		} else {
			buckets := make([]string, 0, len(r.orphanSweepFullPassesTotal))
			for b := range r.orphanSweepFullPassesTotal {
				buckets = append(buckets, b)
			}
			sort.Strings(buckets)
			for _, b := range buckets {
				fmt.Fprintf(&buf, "hibernaut_orphan_sweep_full_passes_total{bucket=\"%s\"} %d\n", b, r.orphanSweepFullPassesTotal[b])
			}
		}

		fmt.Fprintln(&buf, "# HELP hibernaut_orphan_sweep_skipped_total Total orphan sweep ticks skipped before deletion by bounded reason.")
		fmt.Fprintln(&buf, "# TYPE hibernaut_orphan_sweep_skipped_total counter")
		if len(r.orphanSweepSkippedTotal) == 0 {
			fmt.Fprintln(&buf, `hibernaut_orphan_sweep_skipped_total{reason="none"} 0`)
		} else {
			reasons := make([]string, 0, len(r.orphanSweepSkippedTotal))
			for reason := range r.orphanSweepSkippedTotal {
				reasons = append(reasons, reason)
			}
			sort.Strings(reasons)
			for _, reason := range reasons {
				fmt.Fprintf(&buf, "hibernaut_orphan_sweep_skipped_total{reason=\"%s\"} %d\n", reason, r.orphanSweepSkippedTotal[reason])
			}
		}

		fmt.Fprintln(&buf, "# HELP hibernaut_owned_bucket_snapshots Snapshot directory count observed on the latest completed full sweep pass per owned bucket.")
		fmt.Fprintln(&buf, "# TYPE hibernaut_owned_bucket_snapshots gauge")
		if len(r.ownedBucketSnapshots) == 0 {
			fmt.Fprintln(&buf, `hibernaut_owned_bucket_snapshots{bucket="none"} 0`)
		} else {
			buckets := make([]string, 0, len(r.ownedBucketSnapshots))
			for b := range r.ownedBucketSnapshots {
				buckets = append(buckets, b)
			}
			sort.Strings(buckets)
			for _, b := range buckets {
				fmt.Fprintf(&buf, "hibernaut_owned_bucket_snapshots{bucket=\"%s\"} %d\n", b, r.ownedBucketSnapshots[b])
			}
		}

		fmt.Fprintln(&buf, "# HELP hibernaut_cpu_startup_taint_removals_total Total opt-in hibernaut-agent-cpu node startup taints removed once the CPU agent Pod became Ready.")
		fmt.Fprintln(&buf, "# TYPE hibernaut_cpu_startup_taint_removals_total counter")
		fmt.Fprintf(&buf, "hibernaut_cpu_startup_taint_removals_total %d\n", r.cpuStartupTaintRemovals)

		fmt.Fprintln(&buf, "# HELP hibernaut_last_snapshot_age_seconds Age in seconds since the latest committed snapshot for each active non-terminal Hibernaut resource.")
		fmt.Fprintln(&buf, "# TYPE hibernaut_last_snapshot_age_seconds gauge")
		for _, k := range sortedLabelPairs(r.lastSnapshotAgeSeconds) {
			fmt.Fprintf(&buf, "hibernaut_last_snapshot_age_seconds{namespace=\"%s\",name=\"%s\"} %s\n",
				k.first, k.second, strconv.FormatFloat(r.lastSnapshotAgeSeconds[k], 'f', 2, 64))
		}
	}

	writeGoRuntimeMetrics(&buf)

	return buf.String()
}

type goRuntimeMetricSpec struct {
	runtimeName string
	promName    string
	promType    string
	help        string
}

var goRuntimeMetricSpecs = []goRuntimeMetricSpec{
	{
		runtimeName: "/gc/heap/live:bytes",
		promName:    "hibernaut_go_heap_live_bytes",
		promType:    "gauge",
		help:        "Live heap memory marked by the most recent Go GC cycle in bytes.",
	},
	{
		runtimeName: "/gc/heap/goal:bytes",
		promName:    "hibernaut_go_heap_goal_bytes",
		promType:    "gauge",
		help:        "Go GC target heap size in bytes.",
	},
	{
		runtimeName: "/memory/classes/heap/released:bytes",
		promName:    "hibernaut_go_heap_released_bytes",
		promType:    "gauge",
		help:        "Go heap memory returned to the OS by the scavenger in bytes.",
	},
	{
		runtimeName: "/memory/classes/heap/unused:bytes",
		promName:    "hibernaut_go_heap_unused_bytes",
		promType:    "gauge",
		help:        "Reserved but unused Go heap span memory in bytes.",
	},
	{
		runtimeName: "/memory/classes/heap/stacks:bytes",
		promName:    "hibernaut_go_heap_stacks_bytes",
		promType:    "gauge",
		help:        "Go goroutine stack memory allocated from heap in bytes.",
	},
	{
		runtimeName: "/gc/cycles/total:gc-cycles",
		promName:    "hibernaut_go_gc_cycles_total",
		promType:    "counter",
		help:        "Total completed Go garbage collection cycles.",
	},
}

func writeGoRuntimeMetrics(buf *bytes.Buffer) {
	samples := make([]runtimemetrics.Sample, len(goRuntimeMetricSpecs))
	for i, spec := range goRuntimeMetricSpecs {
		samples[i].Name = spec.runtimeName
	}
	runtimemetrics.Read(samples)
	for i, spec := range goRuntimeMetricSpecs {
		val := samples[i].Value
		switch val.Kind() {
		case runtimemetrics.KindUint64:
			fmt.Fprintf(buf, "# HELP %s %s\n", spec.promName, spec.help)
			fmt.Fprintf(buf, "# TYPE %s %s\n", spec.promName, spec.promType)
			fmt.Fprintf(buf, "%s %d\n", spec.promName, val.Uint64())
		case runtimemetrics.KindFloat64:
			fmt.Fprintf(buf, "# HELP %s %s\n", spec.promName, spec.help)
			fmt.Fprintf(buf, "# TYPE %s %s\n", spec.promName, spec.promType)
			fmt.Fprintf(buf, "%s %s\n", spec.promName, strconv.FormatFloat(val.Float64(), 'f', -1, 64))
		}
	}
}

func (r *Registry) Handler() http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.Header().Set("Content-Type", "text/plain; version=0.0.4; charset=utf-8")
		w.WriteHeader(http.StatusOK)
		_, _ = w.Write([]byte(r.RenderText()))
	})
}
