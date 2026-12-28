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
	"cmp"
	"context"
	"errors"
	"fmt"
	"io"
	"net/http"
	"os"
	"path/filepath"
	"slices"
	"strconv"
	"strings"
	"time"

	batchv1 "k8s.io/api/batch/v1"
	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	apimeta "k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	k8stypes "k8s.io/apimachinery/pkg/types"

	"github.com/ai-dynamo/snapshot/agent/pkg/nsmount"
	"github.com/gke-labs/hibernaut/pkg/events"
	"github.com/gke-labs/hibernaut/pkg/gcsstore"
	"github.com/gke-labs/hibernaut/pkg/workload"
)

func (a *HibernautAgent) resolveFlexACPICaptureTimeout() time.Duration {
	const envKey = "HIBERNAUT_FLEX_ACPI_CAPTURE_TIMEOUT_SECONDS"
	raw := strings.TrimSpace(os.Getenv(envKey))
	if raw == "" {
		return defaultFlexACPICaptureTimeoutSeconds * time.Second
	}
	warnOnce := func(msg string, clamped int) {
		if a == nil {
			return
		}
		a.flexACPIWarnMu.Lock()
		shouldWarn := a.flexACPIWarnedRaw != raw
		if shouldWarn {
			a.flexACPIWarnedRaw = raw
		}
		a.flexACPIWarnMu.Unlock()
		if shouldWarn {
			a.log.Info("WARNING: "+msg, "env", envKey, "value", raw, "effectiveSeconds", clamped)
		}
	}
	parsed, err := strconv.Atoi(raw)
	if err != nil || parsed <= 0 {
		warnOnce("Malformed or non-positive Flex-Start ACPI capture timeout; using default", defaultFlexACPICaptureTimeoutSeconds)
		return defaultFlexACPICaptureTimeoutSeconds * time.Second
	}
	if parsed < minFlexACPICaptureTimeoutSeconds {
		warnOnce("Flex-Start ACPI capture timeout below minimum; clamping", minFlexACPICaptureTimeoutSeconds)
		return minFlexACPICaptureTimeoutSeconds * time.Second
	}
	if parsed > maxFlexACPICaptureTimeoutSeconds {
		warnOnce("Flex-Start ACPI capture timeout above safe ACPI window; clamping", maxFlexACPICaptureTimeoutSeconds)
		return maxFlexACPICaptureTimeoutSeconds * time.Second
	}
	return time.Duration(parsed) * time.Second
}

func (a *HibernautAgent) computeCaptureTimeout(pod *corev1.Pod, intent captureIntent, reason string) time.Duration {
	if reason != reasonFlexStartPlannedHandoff && (strings.TrimSpace(intent.preemptedNode) != "" || reason == "GCESpotPreemption") {
		if pendingBudget, ok := a.activePendingStopCaptureBudget(); ok && reason != "GracefulNodeShutdown" {
			return pendingBudget
		}
		sec := parsePositiveIntEnv("HIBERNAUT_SPOT_CAPTURE_TIMEOUT_SECONDS", 110)
		budget := time.Duration(sec) * time.Second
		minFloor := 15 * time.Second
		isFlexACPI := false
		if nonCrit, ok := readHostKubeletNonCriticalGrace(); ok && nonCrit > 0 {
			if a.recordKubeletGraceGauge(nonCrit) && a != nil && pod != nil {
				lookupCtx, cancelLookup := a.nodeLookupContext(context.Background())
				isFlex := a.isFlexStartHost(lookupCtx)
				cancelLookup()
				if !isFlex {
					if a.isCPUNodeClass() {
						if nodeRef := events.RefFromNode(a.effectiveNodeName()); nodeRef.Name != "" {
							evCtx, cancelEv := context.WithTimeout(context.Background(), time.Second)
							a.emitCPUKubeletGraceWarningOnce(evCtx, nonCrit, nodeRef)
							cancelEv()
						}
					} else {
						evKey := fmt.Sprintf("pod/%s/%s", pod.Namespace, pod.Name)
						if a.canEmitKubeletGraceWarning(evKey) {
							evCtx, cancelEv := context.WithTimeout(context.Background(), time.Second)
							refs := a.eventRefsForPod(evCtx, pod, nil)
							if nodeRef := events.RefFromNode(a.effectiveNodeName()); nodeRef.Name != "" {
								refs = append(refs, nodeRef)
							}
							a.emitKubeletGraceWarning(evCtx, evKey, nonCrit, refs...)
							cancelEv()
						}
					}
				}
			}
			safetyMargin := 8 * time.Second
			if nonCrit <= 30*time.Second {
				safetyMargin = 2 * time.Second
			}
			kubeletBudget := max(2*time.Second, nonCrit-safetyMargin)
			if kubeletBudget < budget {
				budget = kubeletBudget
			}
			if kubeletBudget < minFloor {
				minFloor = kubeletBudget
			}
		} else if func() bool {
			lookupCtx, cancel := a.nodeLookupContext(context.Background())
			defer cancel()
			return a.isFlexStartHost(lookupCtx)
		}() {
			flexCap := a.resolveFlexACPICaptureTimeout()
			isFlexACPI = true
			if flexCap < budget {
				budget = flexCap
			}
			if flexCap < minFloor {
				minFloor = flexCap
			}
		}
		grace := budget
		if a != nil {
			a.mu.Lock()
			detectedAt := a.preemptionDetectedAt
			a.mu.Unlock()
			if !detectedAt.IsZero() {
				if elapsed := time.Since(detectedAt); elapsed > 0 {
					if elapsed >= 90*time.Second || (isFlexACPI && elapsed >= grace-minFloor) {
						return max(5*time.Second, grace-elapsed)
					}
					budget = grace - elapsed
				}
			}
		}
		if budget < minFloor {
			budget = minFloor
		}
		return budget
	}
	cfgTimeout := 300 * time.Second
	if a != nil && a.cfg != nil && a.cfg.Checkpoint.CheckpointTimeoutSeconds != nil && *a.cfg.Checkpoint.CheckpointTimeoutSeconds > 0 {
		cfgTimeout = time.Duration(*a.cfg.Checkpoint.CheckpointTimeoutSeconds) * time.Second
	}
	limit := cfgTimeout
	if pod != nil && pod.Spec.TerminationGracePeriodSeconds != nil && *pod.Spec.TerminationGracePeriodSeconds > 0 {
		grace := time.Duration(*pod.Spec.TerminationGracePeriodSeconds)*time.Second - 10*time.Second
		if grace < 5*time.Second {
			grace = 5 * time.Second
		}
		if grace < limit {
			limit = grace
		}
	}
	if reason == reasonFlexStartPlannedHandoff {
		if termTime, ok := a.nodeMachineTerminationTime(context.Background()); ok {
			untilCap := max(5*time.Second, termTime.Sub(a.flexNow())-10*time.Second)
			if untilCap < limit {
				limit = untilCap
			}
		}
	}
	return limit
}

func (a *HibernautAgent) resolveRestoreTimeout() time.Duration {
	defaultSec := 300
	if a != nil && a.cfg != nil && a.cfg.Restore.RestoreTimeoutSeconds > 0 {
		defaultSec = a.cfg.Restore.RestoreTimeoutSeconds
	}
	sec := parsePositiveIntEnv("HIBERNAUT_RESTORE_TIMEOUT_SECONDS", defaultSec)
	return time.Duration(sec) * time.Second
}

const (
	// restoreBudgetFixedOverheadSeconds covers the size-independent part of a warm restore
	// (index fetch, compatibility preflight, CRIU process-tree setup, CUDA unlock).
	restoreBudgetFixedOverheadSeconds = 90.0
	// restoreBudgetTmpfsGiBPerSecond is the aggregate rate (parallel GCS download + CRIU RSS
	// restore + CUDA carrier HtoD) assumed for bytes staged in /checkpoints tmpfs.
	restoreBudgetTmpfsGiBPerSecond = 3.5
	// defaultSpilloverRestoreMinMBps is the conservative node ephemeral-disk throughput
	// (MiB/s) assumed for restore bytes that spill out of /checkpoints tmpfs onto
	// HIBERNAUT_EPHEMERAL_STAGING_DIR (boot persistent disk class), overridable via
	// HIBERNAUT_SPILLOVER_RESTORE_MIN_MBPS.
	defaultSpilloverRestoreMinMBps = 100.0
	// maxAutoScaledRestoreBudget caps the size-scaled restore budget floor.
	maxAutoScaledRestoreBudget = 1800 * time.Second
)

// checkRestoreStagingHeadroomFn is the non-reserving twin of the ReserveStagingBytes gate
// that DownloadSnapshot evaluates before spilling restore staging out of tmpfs.
var checkRestoreStagingHeadroomFn = gcsstore.CheckStagingHeadroom

// sizeScaledRestoreBudget returns the auto-scaled end-to-end restore budget floor for a
// snapshot of totalBytes logical bytes of which spilledBytes are expected to be staged on
// node ephemeral disk instead of /checkpoints tmpfs:
//
//	min(1800 s, 90 s + tmpfsGiB / 3.5 + spilledMiB / spillMBps)
//
// With spilledBytes == 0 this is exactly the RAM-speed min(1800 s, 90 s + TotalGiB / 3.5)
// floor. A non-positive spillMBps falls back to defaultSpilloverRestoreMinMBps.
func sizeScaledRestoreBudget(totalBytes, spilledBytes int64, spillMBps float64) time.Duration {
	const (
		gib = 1024.0 * 1024.0 * 1024.0
		mib = 1024.0 * 1024.0
	)
	if totalBytes <= 0 {
		return 0
	}
	spilledBytes = min(max(spilledBytes, 0), totalBytes)
	secs := restoreBudgetFixedOverheadSeconds + float64(totalBytes-spilledBytes)/gib/restoreBudgetTmpfsGiBPerSecond
	if spilledBytes > 0 {
		if !(spillMBps > 0) {
			spillMBps = defaultSpilloverRestoreMinMBps
		}
		secs += float64(spilledBytes) / mib / spillMBps
	}
	// Compare in float seconds before converting so huge or +Inf terms cannot overflow.
	if !(secs < maxAutoScaledRestoreBudget.Seconds()) {
		return maxAutoScaledRestoreBudget
	}
	return time.Duration(secs * float64(time.Second))
}

// expectedRestoreSpilloverBytes predicts how many of totalBytes the restore of (contentUID,
// containerName) stages on node ephemeral disk instead of /checkpoints tmpfs, returning a
// non-nil reason whenever the result is positive. DownloadSnapshot spills the whole snapshot
// (all or nothing) onto a distinct HIBERNAUT_EPHEMERAL_STAGING_DIR when its tmpfs staging
// reservation fails. The split is known when a pre-stage already completed
// (TransferStats.SpilloverUsed) or a download of this snapshot is in flight (its ephemeral
// staging directory exists only when it spilled). Otherwise this evaluates the same headroom
// gate, without reserving, for the full logical TotalBytes. That is conservative: zero-chunk
// elision and live-tail promotion only shrink the bytes DownloadSnapshot reserves, while
// concurrent restores may consume tmpfs headroom after this check.
func (a *HibernautAgent) expectedRestoreSpilloverBytes(contentUID, containerName string, totalBytes int64) (int64, error) {
	if a == nil || a.cfg == nil || a.gcsClient == nil || totalBytes <= 0 || checkRestoreStagingHeadroomFn == nil {
		return 0, nil
	}
	basePath := strings.TrimSpace(a.cfg.Storage.BasePath)
	ephBase := strings.TrimSpace(a.gcsClient.EphemeralStagingBasePath)
	if basePath == "" || ephBase == "" || filepath.Clean(ephBase) == filepath.Clean(basePath) {
		// Without a distinct ephemeral staging directory DownloadSnapshot never spills: it
		// stages in tmpfs or fails fast with the headroom error.
		return 0, nil
	}
	key := downloadKey(contentUID, containerName)
	a.dlMu.Lock()
	prestaged, hasPrestaged := a.prestagedStats[key]
	_, inflight := a.inflightDownloads[key]
	a.dlMu.Unlock()
	if hasPrestaged {
		if prestaged.stats.SpilloverUsed {
			return totalBytes, errors.New("snapshot was pre-staged on node ephemeral disk")
		}
		return 0, nil
	}
	if inflight {
		// The in-flight download's own reservation already consumes the headroom this
		// snapshot needs, so observe where it is staging instead of re-evaluating the gate.
		if ephDir, err := nsmount.ResolveArtifactPath(ephBase, contentUID, containerName); err == nil {
			if st, statErr := os.Stat(ephDir); statErr == nil && st.IsDir() {
				return totalBytes, errors.New("in-flight snapshot download is staging on node ephemeral disk")
			}
		}
		if localDir, err := nsmount.ResolveArtifactPath(basePath, contentUID, containerName); err == nil {
			if st, statErr := os.Stat(localDir); statErr == nil && st.IsDir() {
				return 0, nil
			}
		}
	}
	headroomErr := checkRestoreStagingHeadroomFn(basePath, a.gcsClient.ProcMeminfoPath, totalBytes, false)
	if headroomErr == nil {
		return 0, nil
	}
	return totalBytes, headroomErr
}

func (a *HibernautAgent) computeRestoreDownloadTimeout(ctx context.Context, pod *corev1.Pod, preferredBucket, contentUID, containerName string) time.Duration {
	timeout := a.resolveRestoreTimeout()
	if parseBoolOption(nil, "", "HIBERNAUT_RESTORE_TIMEOUT_STRICT", false) {
		return timeout
	}
	if a == nil || a.gcsClient == nil || strings.TrimSpace(contentUID) == "" {
		return timeout
	}
	minMBps := parsePositiveFloatEnv("HIBERNAUT_DOWNLOAD_MIN_MBPS", 0)
	probeCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), 5*time.Second)
	defer cancel()
	client := a.clientForPodAndBucket(pod, preferredBucket)
	idx, err := client.VerifySnapshotCommitted(probeCtx, contentUID, containerName)
	if err != nil && client.Bucket != a.gcsClient.Bucket {
		idx, err = a.clientForPodAndBucket(pod, a.gcsClient.Bucket).VerifySnapshotCommitted(probeCtx, contentUID, containerName)
	}
	if err == nil && idx != nil && idx.TotalBytes > 0 {
		totalGiB := float64(idx.TotalBytes) / (1024.0 * 1024.0 * 1024.0)
		if totalGiB >= 1.0 {
			// Auto-scale end-to-end restore budget (parallel GCS download + CRIU RSS restore + CUDA carrier HtoD)
			// for multi-hundred-GiB and multi-TiB snapshots (for example 3.01 TiB on a4-highgpu-8g -> ~971s).
			// When restore staging is expected to spill out of tmpfs onto node ephemeral disk, the spilled
			// bytes are budgeted at disk speed instead (for example 33.2 GiB on g2-standard-8 -> ~430s, not 300s).
			spilledBytes, spillReason := a.expectedRestoreSpilloverBytes(contentUID, containerName, idx.TotalBytes)
			spillMBps := parsePositiveFloatEnv("HIBERNAUT_SPILLOVER_RESTORE_MIN_MBPS", defaultSpilloverRestoreMinMBps)
			sizeFloor := sizeScaledRestoreBudget(idx.TotalBytes, spilledBytes, spillMBps)
			if sizeFloor > timeout {
				timeout = sizeFloor
			}
			if spilledBytes > 0 {
				a.log.Info("Scaling restore budget for expected tmpfs-to-ephemeral-disk staging spillover",
					"contentUID", contentUID,
					"totalGiB", fmt.Sprintf("%.1f", totalGiB),
					"spilledGiB", fmt.Sprintf("%.1f", float64(spilledBytes)/(1024.0*1024.0*1024.0)),
					"spillMBps", spillMBps,
					"sizeFloor", sizeFloor.String(),
					"reason", fmt.Sprint(spillReason),
				)
			}
		}
		if minMBps > 0 {
			minSec := float64(idx.TotalBytes)/(minMBps*1024.0*1024.0) + 15.0
			floorDur := time.Duration(minSec * float64(time.Second))
			if floorDur > timeout {
				timeout = floorDur
			}
		}
	}
	return timeout
}

func (a *HibernautAgent) effectiveBucketsByZone() map[string]string {
	if a != nil && len(a.bucketsByZone) > 0 {
		return a.bucketsByZone
	}
	raw := strings.TrimSpace(os.Getenv("GCS_BUCKETS_BY_ZONE"))
	if raw == "" {
		return nil
	}
	parsed, err := gcsstore.ParseBucketsByZone(raw)
	if err != nil {
		return nil
	}
	return parsed
}

func (a *HibernautAgent) effectiveBucketsByQueue() map[string]string {
	if a != nil && a.gcsClient != nil && a.gcsClient.IsS3() {
		return nil
	}
	if a != nil && len(a.bucketsByQueue) > 0 {
		return a.bucketsByQueue
	}
	raw := strings.TrimSpace(os.Getenv("GCS_BUCKETS_BY_QUEUE"))
	if raw == "" {
		return nil
	}
	parsed, err := gcsstore.ParseBucketsByQueue(raw)
	if err != nil {
		return nil
	}
	return parsed
}

func (a *HibernautAgent) effectiveRetiredBuckets() []string {
	if a != nil && len(a.retiredBuckets) > 0 {
		return a.retiredBuckets
	}
	raw := strings.TrimSpace(os.Getenv("GCS_RETIRED_BUCKETS"))
	if raw == "" {
		return nil
	}
	parsed, err := gcsstore.ParseBucketList(raw)
	if err != nil {
		return nil
	}
	return parsed
}

// writableBuckets returns the strict writable upload bucket set W:
// {primary bucket, localBucket} U values(gcs.bucketsByZone) U values(gcs.bucketsByQueue).
// Retired buckets and peer allowedBuckets are never writable upload targets.
func (a *HibernautAgent) writableBuckets() map[string]bool {
	out := make(map[string]bool, 4)
	add := func(b string) {
		if b = strings.TrimSpace(b); b != "" {
			out[b] = true
		}
	}
	if a != nil {
		if a.gcsClient != nil {
			add(a.gcsClient.Bucket)
		}
		add(a.localBucket)
	}
	add(os.Getenv("GCS_BUCKET"))
	add(os.Getenv("S3_BUCKET"))
	add(os.Getenv("GCS_LOCAL_BUCKET"))
	for _, b := range gcsstore.SortedBucketsByZoneValues(a.effectiveBucketsByZone()) {
		add(b)
	}
	for _, b := range gcsstore.SortedBucketMapValues(a.effectiveBucketsByQueue()) {
		add(b)
	}
	return out
}

func (a *HibernautAgent) isWritableBucket(bucket string) bool {
	b := strings.TrimSpace(bucket)
	if b == "" {
		return false
	}
	writable := a.writableBuckets()
	if len(writable) == 0 {
		return false
	}
	return writable[b]
}

// sanitizeWritableBucket confines upload/write bucket selection strictly to W.
// Any peer restore bucket (A \ O), retired draining bucket (O \ W), or unknown bucket
// is rejected and falls back to the agent's primary writable bucket.
func (a *HibernautAgent) sanitizeWritableBucket(bucket string) string {
	b := strings.TrimSpace(bucket)
	if b == "" {
		return ""
	}
	if a.isWritableBucket(b) {
		return b
	}
	fallback := ""
	if a != nil && a.gcsClient != nil {
		fallback = strings.TrimSpace(a.gcsClient.Bucket)
	}
	if fallback == "" && a != nil {
		fallback = strings.TrimSpace(a.localBucket)
	}
	if a != nil {
		a.log.Info("WARNING: Rejecting non-writable snapshot upload bucket; falling back to default writable bucket",
			"requestedBucket", b,
			"fallbackBucket", fallback,
		)
	}
	return fallback
}

// ownedBuckets returns O = W U gcs.retiredBuckets (the strict deletion/GC target set).
func (a *HibernautAgent) ownedBuckets() map[string]bool {
	out := a.writableBuckets()
	for _, raw := range a.effectiveRetiredBuckets() {
		if b := strings.TrimSpace(raw); b != "" {
			out[b] = true
		}
	}
	return out
}

func (a *HibernautAgent) isOwnedBucket(bucket string) bool {
	b := strings.TrimSpace(bucket)
	if b == "" {
		return false
	}
	owned := a.ownedBuckets()
	if len(owned) == 0 {
		return false
	}
	return owned[b]
}

// allowedBuckets returns A = O U (GCS_ALLOWED_BUCKETS U S3_ALLOWED_BUCKETS), used
// strictly for read/restore operations.
func (a *HibernautAgent) allowedBuckets() map[string]bool {
	out := a.ownedBuckets()
	add := func(raw string) {
		for _, part := range strings.Split(raw, ",") {
			if b := strings.TrimSpace(part); b != "" {
				out[b] = true
			}
		}
	}
	add(os.Getenv("GCS_ALLOWED_BUCKETS"))
	add(os.Getenv("S3_ALLOWED_BUCKETS"))
	return out
}

const (
	defaultZoneResolveRetryCooldown = 30 * time.Second
	zoneUnresolvedWarnInterval      = 5 * time.Minute
)

func (a *HibernautAgent) zoneNow() time.Time {
	if a != nil && a.zoneNowFn != nil {
		return a.zoneNowFn()
	}
	return time.Now()
}

func (a *HibernautAgent) effectiveZoneRetryCooldown() time.Duration {
	if a != nil && a.zoneRetryCooldown > 0 {
		return a.zoneRetryCooldown
	}
	return defaultZoneResolveRetryCooldown
}

// cachedNodeZone returns the cached GCE zone without issuing synchronous Node API or
// metadata requests so capture-path upload bucket selection never blocks on network IO.
func (a *HibernautAgent) cachedNodeZone() string {
	if a == nil {
		return ""
	}
	a.zoneMu.Lock()
	z := strings.TrimSpace(a.cachedZone)
	a.zoneMu.Unlock()
	return z
}

// resolveNodeZone returns the GCE zone of this agent's node, latching permanently once a
// valid zone is resolved. Failed/empty lookups are only cached for a bounded retry cooldown
// (30s default) so transient boot-time API or metadata errors recover automatically.
// It prefers the Kubernetes Node topology.kubernetes.io/zone label (read-only nodes:get RBAC)
// and falls back to the GCE metadata server instance/zone endpoint in GCS mode.
func (a *HibernautAgent) resolveNodeZone(ctx context.Context) string {
	if a == nil {
		return ""
	}
	now := a.zoneNow()
	a.zoneMu.Lock()
	if a.zoneResolved && a.cachedZone != "" {
		z := a.cachedZone
		a.zoneMu.Unlock()
		return z
	}
	if a.cachedZone != "" {
		a.zoneResolved = true
		z := a.cachedZone
		a.zoneMu.Unlock()
		return z
	}
	if !a.zoneNextRetryAt.IsZero() && now.Before(a.zoneNextRetryAt) {
		a.zoneMu.Unlock()
		return ""
	}
	a.zoneMu.Unlock()

	var resolved string
	if a.clientset != nil && a.effectiveNodeName() != "" {
		lookupCtx := ctx
		if lookupCtx == nil {
			lookupCtx = context.Background()
		}
		getCtx, cancel := context.WithTimeout(lookupCtx, 2*time.Second)
		node, err := a.clientset.CoreV1().Nodes().Get(getCtx, a.effectiveNodeName(), metav1.GetOptions{})
		cancel()
		if err == nil && node != nil && node.Labels != nil {
			a.observeNodeFlexStart(node)
			cand := cmp.Or(
				strings.TrimSpace(node.Labels["topology.kubernetes.io/zone"]),
				strings.TrimSpace(node.Labels["failure-domain.beta.kubernetes.io/zone"]),
			)
			if gcsstore.ValidateGCEZone(cand) == nil {
				resolved = cand
			}
		}
	}
	if resolved == "" && (a.gcsClient == nil || !a.gcsClient.IsS3()) {
		resolved = queryGCEMetadataZone(ctx)
	}

	shouldWarn := false
	cooldown := a.effectiveZoneRetryCooldown()
	a.zoneMu.Lock()
	if resolved != "" {
		a.cachedZone = resolved
		a.zoneResolved = true
		a.zoneNextRetryAt = time.Time{}
	} else {
		a.zoneNextRetryAt = a.zoneNow().Add(cooldown)
		if len(a.effectiveBucketsByZone()) > 0 && (a.zoneLastWarnAt.IsZero() || a.zoneNow().Sub(a.zoneLastWarnAt) >= zoneUnresolvedWarnInterval) {
			a.zoneLastWarnAt = a.zoneNow()
			shouldWarn = true
		}
	}
	out := a.cachedZone
	a.zoneMu.Unlock()
	if shouldWarn {
		a.log.Info("WARNING: Unable to resolve GCE node zone for gcs.bucketsByZone routing; falling back to localBucket/primary bucket until next retry",
			"node", a.effectiveNodeName(),
			"retryAfter", cooldown.String(),
		)
	}
	return out
}

func queryGCEMetadataZone(ctx context.Context) string {
	base := strings.TrimRight(strings.TrimSpace(gceMetadataBaseURL), "/")
	if base == "" {
		return ""
	}
	if ctx == nil {
		ctx = context.Background()
	}
	reqCtx, cancel := context.WithTimeout(ctx, 2*time.Second)
	defer cancel()
	req, err := http.NewRequestWithContext(reqCtx, http.MethodGet, base+"/computeMetadata/v1/instance/zone", nil)
	if err != nil {
		return ""
	}
	req.Header.Set("Metadata-Flavor", "Google")
	hc := &http.Client{Timeout: 2 * time.Second}
	resp, err := hc.Do(req)
	if err != nil {
		return ""
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		return ""
	}
	raw, err := io.ReadAll(io.LimitReader(resp.Body, 512))
	if err != nil {
		return ""
	}
	trimmed := strings.TrimSpace(string(raw))
	if idx := strings.LastIndexByte(trimmed, '/'); idx >= 0 {
		trimmed = strings.TrimSpace(trimmed[idx+1:])
	}
	if gcsstore.ValidateGCEZone(trimmed) != nil {
		return ""
	}
	return trimmed
}

func (a *HibernautAgent) isAllowedBucket(bucket string) bool {
	b := strings.TrimSpace(bucket)
	if b == "" {
		return false
	}
	allowed := a.allowedBuckets()
	if len(allowed) == 0 {
		return false
	}
	return allowed[b]
}

func (a *HibernautAgent) sanitizeAllowedBucket(bucket string) string {
	b := strings.TrimSpace(bucket)
	if b == "" {
		return ""
	}
	if a.isAllowedBucket(b) {
		return b
	}
	fallback := ""
	if a != nil && a.gcsClient != nil {
		fallback = strings.TrimSpace(a.gcsClient.Bucket)
	}
	if a != nil {
		a.log.Info("WARNING: Rejecting unallowlisted GCS snapshot bucket; falling back to default bucket",
			"requestedBucket", b,
			"fallbackBucket", fallback,
		)
	}
	return fallback
}

type unauthorizedRestoreSnapshotError struct {
	err error
}

func (e *unauthorizedRestoreSnapshotError) Error() string {
	if e == nil || e.err == nil {
		return ""
	}
	return e.err.Error()
}

func (e *unauthorizedRestoreSnapshotError) Unwrap() error {
	if e == nil {
		return nil
	}
	return e.err
}

func isUnauthorizedRestoreSnapshotError(err error) bool {
	var target *unauthorizedRestoreSnapshotError
	return errors.As(err, &target)
}

const (
	annExpiredSnapshotID   = "hibernaut.gke.io/expired-snapshot-id"
	annOwnerUID            = "hibernaut.gke.io/owner-uid"
	minAgentMaxSnapshotAge = time.Minute
)

type expiredRestoreSnapshotError struct {
	err           error
	agentDetected bool
	expiredSnapID string
}

func (e *expiredRestoreSnapshotError) Error() string {
	if e == nil || e.err == nil {
		return ""
	}
	return e.err.Error()
}

func (e *expiredRestoreSnapshotError) Unwrap() error {
	if e == nil {
		return nil
	}
	return e.err
}

func isExpiredRestoreSnapshotError(err error) bool {
	var target *expiredRestoreSnapshotError
	return errors.As(err, &target)
}

func parseAgentMaxSnapshotAgeValue(raw string) (time.Duration, bool) {
	raw = strings.TrimSpace(raw)
	if raw == "" {
		return 0, false
	}
	if strings.EqualFold(raw, "off") || strings.EqualFold(raw, "disabled") || strings.EqualFold(raw, "none") {
		return 0, true
	}
	d, err := time.ParseDuration(raw)
	if err != nil || d < 0 {
		return 0, false
	}
	if d == 0 {
		return 0, true
	}
	if d < minAgentMaxSnapshotAge {
		return 0, false
	}
	return d, true
}

func (a *HibernautAgent) effectiveAgentMaxSnapshotAge(pod *corev1.Pod, sm *unstructured.Unstructured) time.Duration {
	if pod != nil && pod.Annotations != nil {
		if d, ok := parseAgentMaxSnapshotAgeValue(pod.Annotations[workload.AnnotationMaxSnapshotAge]); ok {
			return d
		}
	}
	if sm != nil && sm.GetAnnotations() != nil {
		if d, ok := parseAgentMaxSnapshotAgeValue(sm.GetAnnotations()[workload.AnnotationMaxSnapshotAge]); ok {
			return d
		}
	}
	if d, ok := parseAgentMaxSnapshotAgeValue(os.Getenv("HIBERNAUT_DEFAULT_MAX_SNAPSHOT_AGE")); ok {
		return d
	}
	return 0
}

func isAgentSnapshotExpiredByAge(createdAt time.Time, maxAge time.Duration, now time.Time) bool {
	if maxAge <= 0 || createdAt.IsZero() {
		return false
	}
	return now.Sub(createdAt) > maxAge
}

func expiredAnnotationMatchesSnapshot(annVal, snap string) bool {
	snap = strings.TrimSpace(snap)
	if snap == "" || strings.TrimSpace(annVal) == "" {
		return false
	}
	for _, part := range strings.Split(annVal, ",") {
		if strings.TrimSpace(part) == snap {
			return true
		}
	}
	return false
}

func parseAgentSnapshotTimestamp(raw string) time.Time {
	raw = strings.TrimSpace(raw)
	if raw == "" {
		return time.Time{}
	}
	if t, err := time.Parse(time.RFC3339Nano, raw); err == nil {
		return t
	}
	if t, err := time.Parse(time.RFC3339, raw); err == nil {
		return t
	}
	return time.Time{}
}

func snapshotCreatedAtFromSM(sm *unstructured.Unstructured, snapID string) time.Time {
	snapID = strings.TrimSpace(snapID)
	if snapID == "" || sm == nil || sm.Object == nil {
		return time.Time{}
	}
	if lastID, _, _ := unstructured.NestedString(sm.Object, "status", "lastSnapshotID"); strings.TrimSpace(lastID) == snapID {
		if raw, _, _ := unstructured.NestedString(sm.Object, "status", "lastSnapshotCreatedAt"); raw != "" {
			if ts := parseAgentSnapshotTimestamp(raw); !ts.IsZero() {
				return ts
			}
		}
	}
	if prevID, _, _ := unstructured.NestedString(sm.Object, "status", "previousSnapshotID"); strings.TrimSpace(prevID) == snapID {
		if raw, _, _ := unstructured.NestedString(sm.Object, "status", "previousSnapshotCreatedAt"); raw != "" {
			if ts := parseAgentSnapshotTimestamp(raw); !ts.IsZero() {
				return ts
			}
		}
	}
	return time.Time{}
}

func (a *HibernautAgent) resolveAgentSnapshotCreatedAt(ctx context.Context, pod *corev1.Pod, sm *unstructured.Unstructured, snapID, snapBucket, containerName string) time.Time {
	snapID = strings.TrimSpace(snapID)
	if snapID == "" {
		return time.Time{}
	}
	if ts := snapshotCreatedAtFromSM(sm, snapID); !ts.IsZero() {
		return ts
	}
	if a == nil || a.gcsClient == nil {
		return time.Time{}
	}
	if containerName == "" {
		containerName = "trainer"
		if pod != nil && len(pod.Spec.Containers) > 0 && pod.Spec.Containers[0].Name != "" {
			containerName = pod.Spec.Containers[0].Name
		}
	}
	if ctx == nil {
		ctx = context.Background()
	}
	lookupCtx, cancel := context.WithTimeout(ctx, 2*time.Second)
	defer cancel()
	c := a.clientForPodAndBucket(pod, snapBucket)
	if idx, err := c.VerifySnapshotCommitted(lookupCtx, snapID, containerName); err == nil && idx != nil && !idx.CreatedAt.IsZero() {
		return idx.CreatedAt
	}
	if meta, err := c.GetObjectMetadata(lookupCtx, c.SnapshotIndexObjectName(snapID, containerName)); err == nil && meta != nil && !meta.TimeCreated.IsZero() {
		return meta.TimeCreated
	}
	if strings.TrimSpace(snapBucket) == "" {
		checkedBkt := strings.TrimSpace(c.Bucket)
		allowedMap := a.allowedBuckets()
		extraBkts := make([]string, 0, len(allowedMap))
		for bkt := range allowedMap {
			if bkt != "" && bkt != checkedBkt {
				extraBkts = append(extraBkts, bkt)
			}
		}
		slices.Sort(extraBkts)
		for _, bkt := range extraBkts {
			lc := a.clientForPodAndBucket(pod, bkt)
			if idx, err := lc.VerifySnapshotCommitted(lookupCtx, snapID, containerName); err == nil && idx != nil && !idx.CreatedAt.IsZero() {
				return idx.CreatedAt
			}
			if meta, err := lc.GetObjectMetadata(lookupCtx, lc.SnapshotIndexObjectName(snapID, containerName)); err == nil && meta != nil && !meta.TimeCreated.IsZero() {
				return meta.TimeCreated
			}
		}
	}
	return time.Time{}
}

func findControllerOwnerRefInList(refs []metav1.OwnerReference, kind string) (metav1.OwnerReference, bool) {
	for _, ref := range refs {
		if ref.Controller == nil || !*ref.Controller {
			continue
		}
		if strings.TrimSpace(ref.Kind) == kind && strings.TrimSpace(ref.Name) != "" && strings.TrimSpace(string(ref.UID)) != "" {
			return ref, true
		}
	}
	return metav1.OwnerReference{}, false
}

func (a *HibernautAgent) lookupLiveDirectRestoreOwner(ctx context.Context, target workload.Target, ownerRef metav1.OwnerReference) (k8stypes.UID, bool, bool, string, error) {
	switch target.WorkloadKind {
	case workload.KindPyTorchJob:
		if a.dynClient == nil {
			return "", false, false, "", nil
		}
		ptj, err := a.dynClient.Resource(pyTorchJobGVR).Namespace(target.Namespace).Get(ctx, target.WorkloadName, metav1.GetOptions{})
		if err != nil {
			if apierrors.IsNotFound(err) || apimeta.IsNoMatchError(err) {
				return "", false, true, "", nil
			}
			return "", false, true, "", err
		}
		return ptj.GetUID(), true, true, "", nil
	case workload.KindJob:
		if a.clientset == nil {
			return "", false, false, "", nil
		}
		job, err := a.clientset.BatchV1().Jobs(target.Namespace).Get(ctx, target.WorkloadName, metav1.GetOptions{})
		if err != nil {
			if apierrors.IsNotFound(err) {
				return "", false, true, "", nil
			}
			return "", false, true, "", err
		}
		jobSetOwner := ""
		if jsRef, ok := findControllerOwnerRefInList(job.OwnerReferences, workload.KindJobSet); ok {
			jobSetOwner = jsRef.Name
		}
		return job.UID, true, true, jobSetOwner, nil
	case workload.KindStatefulSet:
		if a.clientset == nil {
			return "", false, false, "", nil
		}
		sts, err := a.clientset.AppsV1().StatefulSets(target.Namespace).Get(ctx, target.WorkloadName, metav1.GetOptions{})
		if err != nil {
			if apierrors.IsNotFound(err) {
				return "", false, true, "", nil
			}
			return "", false, true, "", err
		}
		return sts.UID, true, true, "", nil
	case workload.KindDeployment:
		if a.clientset == nil {
			return "", false, false, "", nil
		}
		dep, err := a.clientset.AppsV1().Deployments(target.Namespace).Get(ctx, target.WorkloadName, metav1.GetOptions{})
		if err != nil {
			if apierrors.IsNotFound(err) {
				return "", false, true, "", nil
			}
			return "", false, true, "", err
		}
		return dep.UID, true, true, "", nil
	}
	return "", false, false, "", nil
}

func (a *HibernautAgent) verifyRestoreLWSOwnerChain(ctx context.Context, pod *corev1.Pod, target workload.Target, smOwnerRefs []metav1.OwnerReference, snap string) error {
	if a.clientset == nil {
		return &unauthorizedRestoreSnapshotError{
			err: fmt.Errorf("unauthorized restore-from snapshot %q: kubernetes client unavailable for LeaderWorkerSet Pod %s/%s", snap, pod.Namespace, pod.Name),
		}
	}
	lwsName := strings.TrimSpace(pod.Labels[workload.LabelLWSName])
	groupRaw := strings.TrimSpace(pod.Labels[workload.LabelLWSGroupIndex])
	groupIdx, gErr := strconv.Atoi(groupRaw)
	if lwsName == "" || gErr != nil || groupIdx < 0 {
		return &unauthorizedRestoreSnapshotError{
			err: fmt.Errorf("unauthorized restore-from snapshot %q: LeaderWorkerSet Pod %s/%s lacks valid name/group labels", snap, pod.Namespace, pod.Name),
		}
	}
	podRef, ok := workload.FindControllerOwnerRef(pod, workload.KindStatefulSet)
	if !ok || strings.TrimSpace(podRef.Name) != target.WorkloadName {
		return &unauthorizedRestoreSnapshotError{
			err: fmt.Errorf("unauthorized restore-from snapshot %q: Pod %s/%s lacks matching controller OwnerReference to StatefulSet %q",
				snap, pod.Namespace, pod.Name, target.WorkloadName),
		}
	}
	sts, err := a.clientset.AppsV1().StatefulSets(target.Namespace).Get(ctx, target.WorkloadName, metav1.GetOptions{})
	if err != nil {
		if apierrors.IsNotFound(err) {
			return &unauthorizedRestoreSnapshotError{
				err: fmt.Errorf("unauthorized restore-from snapshot %q: StatefulSet %s/%s not found for LeaderWorkerSet Pod %s/%s",
					snap, target.Namespace, target.WorkloadName, pod.Namespace, pod.Name),
			}
		}
		return fmt.Errorf("lookup StatefulSet %s/%s for LWS restore authorization: %w", target.Namespace, target.WorkloadName, err)
	}
	if sts.UID == "" || sts.UID != podRef.UID {
		return &unauthorizedRestoreSnapshotError{
			err: fmt.Errorf("unauthorized restore-from snapshot %q: Pod %s/%s controller StatefulSet %s UID %q does not match live UID %q",
				snap, pod.Namespace, pod.Name, target.WorkloadName, podRef.UID, sts.UID),
		}
	}
	var lwsRef metav1.OwnerReference
	workerSTSName := fmt.Sprintf("%s-%d", lwsName, groupIdx)
	switch sts.Name {
	case lwsName:
		ref, hasLWS := findControllerOwnerRefInList(sts.OwnerReferences, workload.KindLWS)
		if !hasLWS || !strings.HasPrefix(ref.APIVersion, "leaderworkerset.x-k8s.io/") || strings.TrimSpace(ref.Name) != lwsName {
			return &unauthorizedRestoreSnapshotError{
				err: fmt.Errorf("unauthorized restore-from snapshot %q: leader StatefulSet %s/%s lacks controller OwnerReference to LeaderWorkerSet %q",
					snap, target.Namespace, sts.Name, lwsName),
			}
		}
		lwsRef = ref
	case workerSTSName:
		leaderPodRef, hasPod := findControllerOwnerRefInList(sts.OwnerReferences, workload.KindPod)
		if !hasPod || (leaderPodRef.APIVersion != "" && leaderPodRef.APIVersion != "v1") || strings.TrimSpace(leaderPodRef.Name) != sts.Name {
			return &unauthorizedRestoreSnapshotError{
				err: fmt.Errorf("unauthorized restore-from snapshot %q: worker StatefulSet %s/%s lacks controller OwnerReference to leader Pod %q",
					snap, target.Namespace, sts.Name, sts.Name),
			}
		}
		leaderPod, pErr := a.clientset.CoreV1().Pods(target.Namespace).Get(ctx, leaderPodRef.Name, metav1.GetOptions{})
		if pErr != nil {
			if apierrors.IsNotFound(pErr) {
				return &unauthorizedRestoreSnapshotError{
					err: fmt.Errorf("unauthorized restore-from snapshot %q: LWS leader Pod %s/%s not found for worker StatefulSet %q",
						snap, target.Namespace, leaderPodRef.Name, sts.Name),
				}
			}
			return fmt.Errorf("lookup LWS leader Pod %s/%s for restore authorization: %w", target.Namespace, leaderPodRef.Name, pErr)
		}
		if leaderPod.UID == "" || leaderPod.UID != leaderPodRef.UID {
			return &unauthorizedRestoreSnapshotError{
				err: fmt.Errorf("unauthorized restore-from snapshot %q: worker StatefulSet %s/%s leader Pod UID %q does not match live UID %q",
					snap, target.Namespace, sts.Name, leaderPodRef.UID, leaderPod.UID),
			}
		}
		if strings.TrimSpace(leaderPod.Labels[workload.LabelLWSName]) != lwsName || strings.TrimSpace(leaderPod.Labels[workload.LabelLWSGroupIndex]) != groupRaw {
			return &unauthorizedRestoreSnapshotError{
				err: fmt.Errorf("unauthorized restore-from snapshot %q: LWS leader Pod %s/%s labels do not match %s group %s",
					snap, target.Namespace, leaderPod.Name, lwsName, groupRaw),
			}
		}
		leaderSTSRef, hasLeaderSTS := findControllerOwnerRefInList(leaderPod.OwnerReferences, workload.KindStatefulSet)
		if !hasLeaderSTS || !strings.HasPrefix(leaderSTSRef.APIVersion, "apps/") || strings.TrimSpace(leaderSTSRef.Name) != lwsName {
			return &unauthorizedRestoreSnapshotError{
				err: fmt.Errorf("unauthorized restore-from snapshot %q: LWS leader Pod %s/%s lacks controller OwnerReference to leader StatefulSet %q",
					snap, target.Namespace, leaderPod.Name, lwsName),
			}
		}
		leaderSTS, lsErr := a.clientset.AppsV1().StatefulSets(target.Namespace).Get(ctx, leaderSTSRef.Name, metav1.GetOptions{})
		if lsErr != nil {
			if apierrors.IsNotFound(lsErr) {
				return &unauthorizedRestoreSnapshotError{
					err: fmt.Errorf("unauthorized restore-from snapshot %q: LWS leader StatefulSet %s/%s not found",
						snap, target.Namespace, leaderSTSRef.Name),
				}
			}
			return fmt.Errorf("lookup LWS leader StatefulSet %s/%s for restore authorization: %w", target.Namespace, leaderSTSRef.Name, lsErr)
		}
		if leaderSTS.UID == "" || leaderSTS.UID != leaderSTSRef.UID {
			return &unauthorizedRestoreSnapshotError{
				err: fmt.Errorf("unauthorized restore-from snapshot %q: LWS leader Pod %s/%s leader StatefulSet UID %q does not match live UID %q",
					snap, target.Namespace, leaderPod.Name, leaderSTSRef.UID, leaderSTS.UID),
			}
		}
		ref, hasLWS := findControllerOwnerRefInList(leaderSTS.OwnerReferences, workload.KindLWS)
		if !hasLWS || !strings.HasPrefix(ref.APIVersion, "leaderworkerset.x-k8s.io/") || strings.TrimSpace(ref.Name) != lwsName {
			return &unauthorizedRestoreSnapshotError{
				err: fmt.Errorf("unauthorized restore-from snapshot %q: LWS leader StatefulSet %s/%s lacks controller OwnerReference to LeaderWorkerSet %q",
					snap, target.Namespace, leaderSTS.Name, lwsName),
			}
		}
		lwsRef = ref
	default:
		return &unauthorizedRestoreSnapshotError{
			err: fmt.Errorf("unauthorized restore-from snapshot %q: StatefulSet %s/%s does not match LeaderWorkerSet %q group %d",
				snap, target.Namespace, sts.Name, lwsName, groupIdx),
		}
	}
	for _, ref := range smOwnerRefs {
		if ref.UID == "" {
			continue
		}
		if ref.Kind == workload.KindLWS && ref.Name == lwsName && ref.UID == lwsRef.UID {
			continue
		}
		if ref.Kind == workload.KindStatefulSet && ref.Name == sts.Name && ref.UID == sts.UID {
			continue
		}
		return &unauthorizedRestoreSnapshotError{
			err: fmt.Errorf("unauthorized restore-from snapshot %q: LeaderWorkerSet Pod %s/%s owner does not match Hibernaut owner %s/%s (%s)",
				snap, pod.Namespace, pod.Name, ref.Kind, ref.Name, ref.UID),
		}
	}
	return nil
}

func (a *HibernautAgent) verifyRestorePodOwnerChain(ctx context.Context, pod *corev1.Pod, target workload.Target, sm *unstructured.Unstructured, snap string) error {
	var specKind, specName string
	var smOwnerRefs []metav1.OwnerReference
	if sm != nil && sm.Object != nil {
		specKind, _, _ = unstructured.NestedString(sm.Object, "spec", "workloadKind")
		specName, _, _ = unstructured.NestedString(sm.Object, "spec", "workloadName")
		smOwnerRefs = sm.GetOwnerReferences()
	}
	specKind = strings.TrimSpace(specKind)
	specName = strings.TrimSpace(specName)
	if specKind != "" && specKind != target.WorkloadKind {
		return &unauthorizedRestoreSnapshotError{
			err: fmt.Errorf("unauthorized restore-from snapshot %q: Pod %s/%s workloadKind %q does not match Hibernaut %s spec.workloadKind %q",
				snap, pod.Namespace, pod.Name, target.WorkloadKind, target.HibernautName, specKind),
		}
	}
	if target.WorkloadKind != workload.KindPod && specName != "" && specName != target.WorkloadName {
		return &unauthorizedRestoreSnapshotError{
			err: fmt.Errorf("unauthorized restore-from snapshot %q: Pod %s/%s workloadName %q does not match Hibernaut %s spec.workloadName %q",
				snap, pod.Namespace, pod.Name, target.WorkloadName, target.HibernautName, specName),
		}
	}

	switch target.WorkloadKind {
	case workload.KindJobSet:
		podJobRef, hasJobOwner := workload.FindControllerOwnerRef(pod, workload.KindJob)
		if !hasJobOwner {
			podJSRef, hasJSOwner := workload.FindControllerOwnerRef(pod, workload.KindJobSet)
			if !hasJSOwner || strings.TrimSpace(podJSRef.Name) != target.WorkloadName {
				return &unauthorizedRestoreSnapshotError{
					err: fmt.Errorf("unauthorized restore-from snapshot %q: JobSet Pod %s/%s lacks controller OwnerReference", snap, pod.Namespace, pod.Name),
				}
			}
			if a.dynClient != nil {
				js, jsErr := a.dynClient.Resource(jobSetGVR).Namespace(target.Namespace).Get(ctx, target.WorkloadName, metav1.GetOptions{})
				if jsErr != nil {
					if apierrors.IsNotFound(jsErr) || apimeta.IsNoMatchError(jsErr) {
						return &unauthorizedRestoreSnapshotError{
							err: fmt.Errorf("unauthorized restore-from snapshot %q: JobSet %s/%s not found for Pod %s/%s",
								snap, target.Namespace, target.WorkloadName, pod.Namespace, pod.Name),
						}
					}
					return fmt.Errorf("lookup JobSet %s/%s for restore authorization: %w", target.Namespace, target.WorkloadName, jsErr)
				}
				if js.GetUID() != "" && js.GetUID() != podJSRef.UID {
					return &unauthorizedRestoreSnapshotError{
						err: fmt.Errorf("unauthorized restore-from snapshot %q: Pod %s/%s JobSet UID %q does not match live JobSet UID %q",
							snap, pod.Namespace, pod.Name, podJSRef.UID, js.GetUID()),
					}
				}
			}
			for _, ref := range smOwnerRefs {
				if ref.UID != "" && ref.UID != podJSRef.UID {
					return &unauthorizedRestoreSnapshotError{
						err: fmt.Errorf("unauthorized restore-from snapshot %q: Pod %s/%s JobSet UID %q does not match Hibernaut owner UID %q",
							snap, pod.Namespace, pod.Name, podJSRef.UID, ref.UID),
					}
				}
			}
			return nil
		}
		var liveJob *batchv1.Job
		if a.clientset != nil {
			if j, jErr := a.clientset.BatchV1().Jobs(target.Namespace).Get(ctx, podJobRef.Name, metav1.GetOptions{}); jErr == nil {
				liveJob = j
			} else if !apierrors.IsNotFound(jErr) {
				return fmt.Errorf("lookup child Job %s/%s for restore authorization: %w", target.Namespace, podJobRef.Name, jErr)
			}
		}
		var liveJS *unstructured.Unstructured
		if a.dynClient != nil {
			if js, jsErr := a.dynClient.Resource(jobSetGVR).Namespace(target.Namespace).Get(ctx, target.WorkloadName, metav1.GetOptions{}); jsErr == nil {
				liveJS = js
			} else if !apierrors.IsNotFound(jsErr) && !apimeta.IsNoMatchError(jsErr) {
				return fmt.Errorf("lookup JobSet %s/%s for restore authorization: %w", target.Namespace, target.WorkloadName, jsErr)
			}
		}
		if liveJob != nil {
			if liveJob.UID != "" && liveJob.UID != podJobRef.UID {
				return &unauthorizedRestoreSnapshotError{
					err: fmt.Errorf("unauthorized restore-from snapshot %q: Pod %s/%s controller Job %s UID %q does not match live Job UID %q",
						snap, pod.Namespace, pod.Name, podJobRef.Name, podJobRef.UID, liveJob.UID),
				}
			}
			jsRef, hasJS := findControllerOwnerRefInList(liveJob.OwnerReferences, workload.KindJobSet)
			if !hasJS || strings.TrimSpace(jsRef.Name) != target.WorkloadName {
				return &unauthorizedRestoreSnapshotError{
					err: fmt.Errorf("unauthorized restore-from snapshot %q: child Job %s/%s lacks controller OwnerReference to JobSet %q",
						snap, target.Namespace, podJobRef.Name, target.WorkloadName),
				}
			}
			if a.dynClient != nil && liveJS == nil {
				return &unauthorizedRestoreSnapshotError{
					err: fmt.Errorf("unauthorized restore-from snapshot %q: JobSet %s/%s not found for child Job %q",
						snap, target.Namespace, target.WorkloadName, podJobRef.Name),
				}
			}
			if liveJS != nil && liveJS.GetUID() != "" && liveJS.GetUID() != jsRef.UID {
				return &unauthorizedRestoreSnapshotError{
					err: fmt.Errorf("unauthorized restore-from snapshot %q: child Job %s/%s JobSet UID %q does not match live JobSet UID %q",
						snap, target.Namespace, podJobRef.Name, jsRef.UID, liveJS.GetUID()),
				}
			}
			effectiveJSUID := jsRef.UID
			if liveJS != nil {
				effectiveJSUID = cmp.Or(liveJS.GetUID(), jsRef.UID)
			}
			for _, ref := range smOwnerRefs {
				if ref.UID != "" && effectiveJSUID != "" && ref.UID != effectiveJSUID {
					return &unauthorizedRestoreSnapshotError{
						err: fmt.Errorf("unauthorized restore-from snapshot %q: JobSet %s/%s UID %q does not match Hibernaut owner UID %q",
							snap, target.Namespace, target.WorkloadName, effectiveJSUID, ref.UID),
					}
				}
			}
			return nil
		}
		if a.clientset != nil || liveJS != nil || len(smOwnerRefs) > 0 {
			return &unauthorizedRestoreSnapshotError{
				err: fmt.Errorf("unauthorized restore-from snapshot %q: JobSet child Job %s/%s not found for Hibernaut %s/%s",
					snap, target.Namespace, podJobRef.Name, target.Namespace, target.HibernautName),
			}
		}
		return nil

	case workload.KindDeployment:
		podRSRef, ok := workload.FindControllerOwnerRef(pod, workload.KindReplicaSet)
		if !ok {
			return &unauthorizedRestoreSnapshotError{
				err: fmt.Errorf("unauthorized restore-from snapshot %q: Pod %s/%s lacks controller OwnerReference to ReplicaSet for Deployment %q",
					snap, pod.Namespace, pod.Name, target.WorkloadName),
			}
		}
		if a.clientset == nil {
			return &unauthorizedRestoreSnapshotError{
				err: fmt.Errorf("unauthorized restore-from snapshot %q: clientset unavailable to verify Deployment %s/%s",
					snap, target.Namespace, target.WorkloadName),
			}
		}
		liveRS, rsErr := a.clientset.AppsV1().ReplicaSets(target.Namespace).Get(ctx, podRSRef.Name, metav1.GetOptions{})
		if rsErr != nil {
			if apierrors.IsNotFound(rsErr) {
				return &unauthorizedRestoreSnapshotError{
					err: fmt.Errorf("unauthorized restore-from snapshot %q: ReplicaSet %s/%s not found for Deployment %q",
						snap, target.Namespace, podRSRef.Name, target.WorkloadName),
				}
			}
			return fmt.Errorf("lookup ReplicaSet %s/%s for restore authorization: %w", target.Namespace, podRSRef.Name, rsErr)
		}
		if liveRS.UID != "" && podRSRef.UID != "" && liveRS.UID != podRSRef.UID {
			return &unauthorizedRestoreSnapshotError{
				err: fmt.Errorf("unauthorized restore-from snapshot %q: Pod %s/%s controller ReplicaSet %s UID %q does not match live UID %q",
					snap, pod.Namespace, pod.Name, podRSRef.Name, podRSRef.UID, liveRS.UID),
			}
		}
		depRef, hasDep := findControllerOwnerRefInList(liveRS.OwnerReferences, workload.KindDeployment)
		if !hasDep || depRef.Name != target.WorkloadName {
			return &unauthorizedRestoreSnapshotError{
				err: fmt.Errorf("unauthorized restore-from snapshot %q: ReplicaSet %s/%s lacks controller OwnerReference to Deployment %q",
					snap, target.Namespace, podRSRef.Name, target.WorkloadName),
			}
		}
		liveDep, depErr := a.clientset.AppsV1().Deployments(target.Namespace).Get(ctx, target.WorkloadName, metav1.GetOptions{})
		if depErr != nil {
			if apierrors.IsNotFound(depErr) {
				return &unauthorizedRestoreSnapshotError{
					err: fmt.Errorf("unauthorized restore-from snapshot %q: Deployment %s/%s not found for ReplicaSet %q",
						snap, target.Namespace, target.WorkloadName, podRSRef.Name),
				}
			}
			return fmt.Errorf("lookup Deployment %s/%s for restore authorization: %w", target.Namespace, target.WorkloadName, depErr)
		}
		if liveDep.UID != "" && depRef.UID != "" && liveDep.UID != depRef.UID {
			return &unauthorizedRestoreSnapshotError{
				err: fmt.Errorf("unauthorized restore-from snapshot %q: ReplicaSet %s/%s controller Deployment %s UID %q does not match live UID %q",
					snap, target.Namespace, podRSRef.Name, target.WorkloadName, depRef.UID, liveDep.UID),
			}
		}
		if eligible, reason := workload.IsEligibleHibernateDeployment(liveDep); !eligible {
			return &unauthorizedRestoreSnapshotError{
				err: fmt.Errorf("unauthorized restore-from snapshot %q: %s", snap, reason),
			}
		}
		effectiveDepUID := cmp.Or(liveDep.UID, depRef.UID)
		for _, ref := range smOwnerRefs {
			if ref.UID != "" && effectiveDepUID != "" && ref.UID != effectiveDepUID {
				return &unauthorizedRestoreSnapshotError{
					err: fmt.Errorf("unauthorized restore-from snapshot %q: Deployment %s/%s UID %q does not match Hibernaut owner UID %q",
						snap, target.Namespace, target.WorkloadName, effectiveDepUID, ref.UID),
				}
			}
		}
		storedHash := ""
		if sm != nil && sm.Object != nil {
			storedHash, _, _ = unstructured.NestedString(sm.Object, "status", "templateHash")
			storedHash = strings.TrimSpace(storedHash)
		}
		podHash := strings.TrimSpace(pod.Labels[workload.LabelPodTemplateHash])
		if storedHash == "" || podHash == "" || storedHash != podHash {
			return &unauthorizedRestoreSnapshotError{
				err: fmt.Errorf("unauthorized restore-from snapshot %q: Pod %s/%s pod-template-hash %q does not match Hibernaut status.templateHash %q",
					snap, pod.Namespace, pod.Name, podHash, storedHash),
			}
		}
		if sm != nil {
			if storedTH2 := strings.TrimSpace(sm.GetAnnotations()[workload.AnnotationTemplateHashV2]); storedTH2 != "" {
				liveTH2, thErr := workload.ComputeTemplateHashV2(&liveRS.Spec.Template)
				if thErr != nil {
					return fmt.Errorf("compute ReplicaSet %s/%s template hash v2 for restore authorization: %w", target.Namespace, liveRS.Name, thErr)
				}
				if !workload.IsValidTemplateHashV2(storedTH2) || liveTH2 != storedTH2 {
					return &unauthorizedRestoreSnapshotError{
						err: fmt.Errorf("unauthorized restore-from snapshot %q: ReplicaSet %s/%s template-hash-v2 %q does not match Hibernaut %s %q",
							snap, target.Namespace, liveRS.Name, liveTH2, workload.AnnotationTemplateHashV2, storedTH2),
					}
				}
			}
		}
		return nil

	case workload.KindPyTorchJob, workload.KindJob, workload.KindStatefulSet:
		if target.WorkloadKind == workload.KindStatefulSet && isGangPod(pod) && pod.Labels != nil && strings.TrimSpace(pod.Labels[workload.LabelLWSName]) != "" {
			return a.verifyRestoreLWSOwnerChain(ctx, pod, target, smOwnerRefs, snap)
		}
		podRef, ok := workload.FindControllerOwnerRef(pod, target.WorkloadKind)
		if !ok || strings.TrimSpace(podRef.Name) != target.WorkloadName {
			return &unauthorizedRestoreSnapshotError{
				err: fmt.Errorf("unauthorized restore-from snapshot %q: Pod %s/%s lacks matching controller OwnerReference to %s %q",
					snap, pod.Namespace, pod.Name, target.WorkloadKind, target.WorkloadName),
			}
		}
		liveUID, foundLive, checkedLive, jsOwner, lErr := a.lookupLiveDirectRestoreOwner(ctx, target, podRef)
		if lErr != nil {
			return fmt.Errorf("lookup %s %s/%s for restore authorization: %w", target.WorkloadKind, target.Namespace, target.WorkloadName, lErr)
		}
		if foundLive {
			if liveUID != "" && liveUID != podRef.UID {
				return &unauthorizedRestoreSnapshotError{
					err: fmt.Errorf("unauthorized restore-from snapshot %q: Pod %s/%s controller %s %s UID %q does not match live UID %q",
						snap, pod.Namespace, pod.Name, target.WorkloadKind, target.WorkloadName, podRef.UID, liveUID),
				}
			}
			if target.WorkloadKind == workload.KindJob && jsOwner != "" {
				return &unauthorizedRestoreSnapshotError{
					err: fmt.Errorf("unauthorized restore-from snapshot %q: Job %s/%s belongs to JobSet %q rather than standalone Job",
						snap, target.Namespace, target.WorkloadName, jsOwner),
				}
			}
			effectiveUID := cmp.Or(liveUID, podRef.UID)
			for _, ref := range smOwnerRefs {
				if ref.UID != "" && effectiveUID != "" && ref.UID != effectiveUID {
					return &unauthorizedRestoreSnapshotError{
						err: fmt.Errorf("unauthorized restore-from snapshot %q: %s %s/%s UID %q does not match Hibernaut owner UID %q",
							snap, target.WorkloadKind, target.Namespace, target.WorkloadName, effectiveUID, ref.UID),
					}
				}
			}
			return nil
		}
		if checkedLive {
			return &unauthorizedRestoreSnapshotError{
				err: fmt.Errorf("unauthorized restore-from snapshot %q: %s %s/%s not found for Pod %s/%s controller OwnerReference %q",
					snap, target.WorkloadKind, target.Namespace, target.WorkloadName, pod.Namespace, pod.Name, podRef.UID),
			}
		}
		for _, ref := range smOwnerRefs {
			if ref.UID != "" && ref.UID != podRef.UID {
				return &unauthorizedRestoreSnapshotError{
					err: fmt.Errorf("unauthorized restore-from snapshot %q: %s %s/%s not found while Hibernaut %q is bound to owner UID %q (pod has %q)",
						snap, target.WorkloadKind, target.Namespace, target.WorkloadName, target.HibernautName, ref.UID, podRef.UID),
				}
			}
		}
		return nil

	case workload.KindPod:
		if len(pod.OwnerReferences) > 0 {
			if unsup, _, _, unsupReason := workload.DetectUnsupportedPodOwner(pod); unsup {
				return &unauthorizedRestoreSnapshotError{
					err: fmt.Errorf("unauthorized restore-from snapshot %q: %s", snap, unsupReason),
				}
			}
			for _, ref := range pod.OwnerReferences {
				switch ref.Kind {
				case workload.KindJob, workload.KindJobSet, workload.KindPyTorchJob, workload.KindStatefulSet,
					"ReplicaSet", "Deployment", "DaemonSet", "ReplicationController":
					if ref.Controller != nil && *ref.Controller {
						return &unauthorizedRestoreSnapshotError{
							err: fmt.Errorf("unauthorized restore-from snapshot %q: controller-owned Pod %s/%s (%s/%s) cannot restore as standalone workload-key Pod",
								snap, pod.Namespace, pod.Name, ref.Kind, ref.Name),
						}
					}
				}
			}
		}
		var smKey string
		if sm != nil && sm.Object != nil {
			smKey, _, _ = unstructured.NestedString(sm.Object, "spec", "logicalKey")
		}
		if strings.TrimSpace(smKey) != "" && strings.TrimSpace(smKey) != target.LogicalKey {
			return &unauthorizedRestoreSnapshotError{
				err: fmt.Errorf("unauthorized restore-from snapshot %q: Pod %s/%s logicalKey %q does not match Hibernaut %s spec.logicalKey %q",
					snap, pod.Namespace, pod.Name, target.LogicalKey, target.HibernautName, smKey),
			}
		}
		return nil

	case workload.KindRayCluster, workload.KindRayJob:
		return a.verifyRayRestorePodOwnerChain(ctx, pod, target, smOwnerRefs, snap)

	default:
		return &unauthorizedRestoreSnapshotError{
			err: fmt.Errorf("unauthorized restore-from snapshot %q: unsupported workloadKind %q for Pod %s/%s",
				snap, target.WorkloadKind, pod.Namespace, pod.Name),
		}
	}
}

func (a *HibernautAgent) verifyAuthorizedRestoreSnapshot(ctx context.Context, pod *corev1.Pod, snapshotID string) error {
	snap := strings.TrimSpace(strings.TrimPrefix(strings.TrimSpace(snapshotID), pendingRestorePrefix))
	if snap == "" || pod == nil || a == nil || (a.dynClient == nil && a.clientset == nil) {
		return nil
	}
	if a.dynClient == nil {
		return &unauthorizedRestoreSnapshotError{
			err: fmt.Errorf("unauthorized restore-from snapshot %q on pod %s/%s: dynamic client unavailable", snap, pod.Namespace, pod.Name),
		}
	}
	if pod.Annotations != nil && pod.Annotations[workload.AnnotationDisownedOnPreemption] == "true" {
		return &unauthorizedRestoreSnapshotError{
			err: fmt.Errorf("unauthorized restore-from snapshot %q on disowned pod %s/%s", snap, pod.Namespace, pod.Name),
		}
	}
	// Require controller OwnerReference-backed workload resolution (never fall back to
	// untrusted hibernaut.gke.io/migration-name annotations on bare pods).
	target, ok, _, _, resolveErr := a.resolvePodTargetWithDeployment(ctx, pod)
	if resolveErr != nil {
		return fmt.Errorf("resolve workload owner for restore authorization on pod %s/%s: %w", pod.Namespace, pod.Name, resolveErr)
	}
	if !ok || target.HibernautName == "" {
		return &unauthorizedRestoreSnapshotError{
			err: fmt.Errorf("unauthorized restore-from snapshot %q on pod %s/%s without verified workload owner", snap, pod.Namespace, pod.Name),
		}
	}
	sm, err := a.dynClient.Resource(hibernautGVR).Namespace(pod.Namespace).Get(ctx, target.HibernautName, metav1.GetOptions{})
	if apierrors.IsNotFound(err) {
		_ = sleepAgentWithContext(ctx, 150*time.Millisecond)
		sm, err = a.dynClient.Resource(hibernautGVR).Namespace(pod.Namespace).Get(ctx, target.HibernautName, metav1.GetOptions{})
	}
	if err != nil {
		if apierrors.IsNotFound(err) {
			return &unauthorizedRestoreSnapshotError{
				err: fmt.Errorf("unauthorized restore-from snapshot %q: Hibernaut %s/%s does not exist", snap, pod.Namespace, target.HibernautName),
			}
		}
		return fmt.Errorf("lookup Hibernaut %s/%s for restore authorization: %w", pod.Namespace, target.HibernautName, err)
	}
	if ownerErr := a.verifyRestorePodOwnerChain(ctx, pod, target, sm, snap); ownerErr != nil {
		return ownerErr
	}
	smPhasePre, _, _ := unstructured.NestedString(sm.Object, "status", "phase")
	smActivePodPre, _, _ := unstructured.NestedString(sm.Object, "status", "activePod")
	smActivePodUIDPre, _, _ := unstructured.NestedString(sm.Object, "status", "activePodUID")
	smMsgPre, _, _ := unstructured.NestedString(sm.Object, "status", "message")
	smColdReasonPre, _, _ := unstructured.NestedString(sm.Object, "status", "lastColdRestartReason")
	smExhaustedPre, _, _ := unstructured.NestedString(sm.Object, "status", "exhaustedSnapshotID")
	smRestoreTargetPre, _, _ := unstructured.NestedString(sm.Object, "status", "restoreTargetSnapshotID")
	smLastSnapPre, _, _ := unstructured.NestedString(sm.Object, "status", "lastSnapshotID")
	smPrevSnapPre, _, _ := unstructured.NestedString(sm.Object, "status", "previousSnapshotID")
	smPhasePre = strings.TrimSpace(smPhasePre)
	smActivePodPre = strings.TrimSpace(smActivePodPre)
	smActivePodUIDPre = strings.TrimSpace(smActivePodUIDPre)
	smExhaustedPre = strings.TrimSpace(smExhaustedPre)
	smRestoreTargetPre = strings.TrimSpace(smRestoreTargetPre)
	smLastSnapPre = strings.TrimSpace(smLastSnapPre)
	smPrevSnapPre = strings.TrimSpace(smPrevSnapPre)
	snapExhausted := smExhaustedPre != "" &&
		(smExhaustedPre == snap ||
			(smRestoreTargetPre == "" && smPrevSnapPre != "" && snap == smPrevSnapPre && (smLastSnapPre == "" || smExhaustedPre == smLastSnapPre)))
	if smPhasePre == "Failed" || smPhasePre == "Completed" {
		return &unauthorizedRestoreSnapshotError{
			err: fmt.Errorf("Hibernaut %s/%s is already in terminal phase %s (%s)",
				pod.Namespace, target.HibernautName, smPhasePre, cmp.Or(strings.TrimSpace(smMsgPre), "terminal state")),
		}
	}
	if (smPhasePre == "Running (ColdRestart)" || smPhasePre == "Running" || smPhasePre == "Resumed") &&
		((smActivePodUIDPre != "" && smActivePodUIDPre != string(pod.UID)) ||
			(smActivePodPre != "" && smActivePodPre != pod.Name)) {
		return &unauthorizedRestoreSnapshotError{
			err: fmt.Errorf("Hibernaut %s/%s is already %s on activePod %s (uid=%s); refusing restore on superseded pod %s",
				pod.Namespace, target.HibernautName, smPhasePre, smActivePodPre, smActivePodUIDPre, pod.Name),
		}
	}
	if smPhasePre == "Migrating (ColdRestart)" || smPhasePre == "Running (ColdRestart)" || snapExhausted {
		if getFallbackPolicy(pod) == workload.FallbackFail {
			return &unauthorizedRestoreSnapshotError{
				err: fmt.Errorf("snapshot %q exhausted for Hibernaut %s/%s under fallbackPolicy=Fail", snap, pod.Namespace, target.HibernautName),
			}
		}
		return &expiredRestoreSnapshotError{
			err: errors.New(cmp.Or(
				strings.TrimSpace(smColdReasonPre),
				fmt.Sprintf("Hibernaut %s/%s is in %s; starting pod from step 0", pod.Namespace, target.HibernautName, cmp.Or(smPhasePre, "ColdRestart")),
			)),
			agentDetected: false,
		}
	}
	var allowedIDs []string
	matchedSnap := false
	for _, field := range []string{
		"lastSnapshotID",
		"previousSnapshotID",
		"restoreTargetSnapshotID",
		"inProgressSnapshotID",
		"activeRestoreSnapshotID",
	} {
		v, _, _ := unstructured.NestedString(sm.Object, "status", field)
		if trimmed := strings.TrimSpace(v); trimmed != "" {
			if trimmed == snap {
				matchedSnap = true
				break
			}
			allowedIDs = append(allowedIDs, trimmed)
		}
	}
	if matchedSnap {
		// Defense-in-depth: enforce maxSnapshotAge directly on the destination agent so a
		// snapshot that crossed maxSnapshotAge while the Pod was Pending or before the
		// controller's periodic expiry pass cleared Hibernaut.status is never restored.
		if maxAge := a.effectiveAgentMaxSnapshotAge(pod, sm); maxAge > 0 {
			snapBucket := ""
			if lastID, _, _ := unstructured.NestedString(sm.Object, "status", "lastSnapshotID"); strings.TrimSpace(lastID) == snap {
				snapBucket, _, _ = unstructured.NestedString(sm.Object, "status", "snapshotBucket")
			} else if prevID, _, _ := unstructured.NestedString(sm.Object, "status", "previousSnapshotID"); strings.TrimSpace(prevID) == snap {
				snapBucket, _, _ = unstructured.NestedString(sm.Object, "status", "previousSnapshotBucket")
			}
			containerName := "trainer"
			if len(pod.Spec.Containers) > 0 && pod.Spec.Containers[0].Name != "" {
				containerName = pod.Spec.Containers[0].Name
			}
			createdAt := a.resolveAgentSnapshotCreatedAt(ctx, pod, sm, snap, snapBucket, containerName)
			now := time.Now().UTC()
			if isAgentSnapshotExpiredByAge(createdAt, maxAge, now) {
				age := now.Sub(createdAt).Truncate(time.Second)
				reason := fmt.Sprintf("Snapshot %s expired (age %s exceeds maxSnapshotAge %s)", snap, age, maxAge)
				if getFallbackPolicy(pod) == workload.FallbackFail {
					failMsg := fmt.Sprintf("%s; fallbackPolicy=Fail preventing restore from step 0", reason)
					remainLast, _, _ := unstructured.NestedString(sm.Object, "status", "lastSnapshotID")
					remainLastBkt, _, _ := unstructured.NestedString(sm.Object, "status", "snapshotBucket")
					remainPrev, _, _ := unstructured.NestedString(sm.Object, "status", "previousSnapshotID")
					remainPrevBkt, _, _ := unstructured.NestedString(sm.Object, "status", "previousSnapshotBucket")
					remainLast = strings.TrimSpace(remainLast)
					remainLastBkt = strings.TrimSpace(remainLastBkt)
					remainPrev = strings.TrimSpace(remainPrev)
					remainPrevBkt = strings.TrimSpace(remainPrevBkt)
					updFields := map[string]interface{}{
						"phase":                   "Failed",
						"restoreTargetSnapshotID": "",
						"activeRestoreSnapshotID": "",
						"activeRestoreStartedAt":  "",
						"message":                 failMsg,
					}
					excluded := []string{snap}
					expiredRefs := []agentExpiredSnapshotRef{{id: snap, bucket: snapBucket}}
					if remainLast == snap {
						remainLast = ""
						remainLastBkt = ""
						updFields["lastSnapshotID"] = ""
						updFields["snapshotBucket"] = ""
						updFields["lastSnapshotCreatedAt"] = ""
					}
					if remainPrev == snap {
						remainPrev = ""
						remainPrevBkt = ""
						updFields["previousSnapshotID"] = ""
						updFields["previousSnapshotBucket"] = ""
						updFields["previousSnapshotCreatedAt"] = ""
					}
					if remainLast == "" && remainPrev != "" {
						prevCreated := a.resolveAgentSnapshotCreatedAt(ctx, pod, sm, remainPrev, remainPrevBkt, containerName)
						if isAgentSnapshotExpiredByAge(prevCreated, maxAge, now) {
							excluded = append(excluded, remainPrev)
							expiredRefs = append(expiredRefs, agentExpiredSnapshotRef{id: remainPrev, bucket: remainPrevBkt})
							remainPrev = ""
							remainPrevBkt = ""
							updFields["previousSnapshotID"] = ""
							updFields["previousSnapshotBucket"] = ""
							updFields["previousSnapshotCreatedAt"] = ""
						}
					}
					updatedSM := a.updateHibernaut(ctx, pod, updFields, false)
					events.Emit(ctx, a.clientset, "hibernaut-agent", a.effectiveNodeName(), corev1.EventTypeWarning, events.ReasonSnapshotExpired, failMsg,
						a.eventRefsForPod(ctx, pod, updatedSM)...)
					a.persistWorkloadStateExcludingSnapshots(ctx, pod, updatedSM, containerName, remainLast, remainLastBkt, remainPrev, remainPrevBkt, "Failed", excluded...)
					a.enqueueExpiredSnapshotsDeleteAsync(pod, expiredRefs)
					return &unauthorizedRestoreSnapshotError{
						err: errors.New(failMsg),
					}
				}
				return &expiredRestoreSnapshotError{
					err:           fmt.Errorf("%s; fallbackPolicy=ColdRestart triggering restart from step 0", reason),
					agentDetected: true,
					expiredSnapID: snap,
				}
			}
		}
		return nil
	}
	phase, _, _ := unstructured.NestedString(sm.Object, "status", "phase")
	statusMsg, _, _ := unstructured.NestedString(sm.Object, "status", "message")
	lastColdReason, _, _ := unstructured.NestedString(sm.Object, "status", "lastColdRestartReason")
	expiredSnap := ""
	if smAnns := sm.GetAnnotations(); smAnns != nil {
		expiredSnap = strings.TrimSpace(smAnns[annExpiredSnapshotID])
	}
	if expiredAnnotationMatchesSnapshot(expiredSnap, snap) {
		if strings.TrimSpace(phase) != "Failed" && getFallbackPolicy(pod) != workload.FallbackFail {
			reason := cmp.Or(
				strings.TrimSpace(lastColdReason),
				fmt.Sprintf("snapshot %q expired before restore (maxSnapshotAge) for Hibernaut %s/%s; triggering ColdRestart from step 0",
					snap, pod.Namespace, target.HibernautName),
			)
			return &expiredRestoreSnapshotError{
				err: errors.New(reason),
			}
		}
		if strings.TrimSpace(phase) == "Failed" && strings.Contains(statusMsg, "exceeds maxSnapshotAge") {
			return &unauthorizedRestoreSnapshotError{
				err: errors.New(strings.TrimSpace(statusMsg)),
			}
		}
	}
	if len(allowedIDs) > 0 {
		return &unauthorizedRestoreSnapshotError{
			err: fmt.Errorf("unauthorized restore-from snapshot %q for Hibernaut %s/%s (expected one of %v)",
				snap, pod.Namespace, target.HibernautName, allowedIDs),
		}
	}
	if strings.TrimSpace(phase) == "Failed" && strings.Contains(statusMsg, snap) && strings.Contains(statusMsg, "exceeds maxSnapshotAge") {
		return &unauthorizedRestoreSnapshotError{
			err: errors.New(strings.TrimSpace(statusMsg)),
		}
	}
	return &unauthorizedRestoreSnapshotError{
		err: fmt.Errorf("unauthorized restore-from snapshot %q for Hibernaut %s/%s with no recorded checkpoints",
			snap, pod.Namespace, target.HibernautName),
	}
}
