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
	"fmt"
	"math"
	"os"
	"slices"
	"strconv"
	"strings"
	"time"

	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/labels"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"k8s.io/apimachinery/pkg/types"

	"github.com/gke-labs/hibernaut/pkg/events"
	"github.com/gke-labs/hibernaut/pkg/workload"
)

func (c *Controller) listKueueWorkloadsReadOnly(ctx context.Context, ns string) []*unstructured.Unstructured {
	if c == nil {
		return nil
	}
	if c.listersReady() {
		c.informersMu.RLock()
		lister := c.kueueWorkloadLister
		synced := c.kueueWorkloadInformerSynced
		pendingBoth := slices.Contains(c.pendingOptionalGVRs, kueueWorkloadV1Beta2GVR) && slices.Contains(c.pendingOptionalGVRs, kueueWorkloadV1Beta1GVR)
		c.informersMu.RUnlock()
		if lister != nil && synced != nil && synced() {
			var objs []interface{}
			if ns != "" {
				raw, err := lister.ByNamespace(ns).List(labels.Everything())
				if err == nil {
					for _, o := range raw {
						objs = append(objs, o)
					}
				}
			} else {
				raw, err := lister.List(labels.Everything())
				if err == nil {
					for _, o := range raw {
						objs = append(objs, o)
					}
				}
			}
			out := make([]*unstructured.Unstructured, 0, len(objs))
			for _, o := range objs {
				if u, ok := o.(*unstructured.Unstructured); ok && u != nil {
					out = append(out, u)
				}
			}
			return out
		}
		if lister == nil && pendingBoth {
			return nil
		}
	}
	dynClient := c.dynClient
	if dynClient == nil {
		dynClient = c.webhookDynamicClient()
	}
	if dynClient == nil {
		return nil
	}
	for _, gvr := range []schema.GroupVersionResource{kueueWorkloadV1Beta2GVR, kueueWorkloadV1Beta1GVR} {
		list, err := listOptionalDynamicResource(ctx, dynClient, gvr)
		if err != nil || list == nil {
			continue
		}
		var out []*unstructured.Unstructured
		for i := range list.Items {
			if ns == "" || list.Items[i].GetNamespace() == ns {
				out = append(out, &list.Items[i])
			}
		}
		if len(list.Items) > 0 || gvr == kueueWorkloadV1Beta2GVR {
			if len(out) > 0 {
				return out
			}
		}
	}
	return nil
}

func (c *Controller) listKueueEvictions(ctx context.Context) map[string]kueueEvictionInfo {
	res := make(map[string]kueueEvictionInfo)
	items := c.listKueueWorkloadsReadOnly(ctx, "")
	for _, wl := range items {
		ns := wl.GetNamespace()
		evicted := false
		reason := ""
		conds, _, _ := unstructured.NestedSlice(wl.Object, "status", "conditions")
		for _, raw := range conds {
			cm, ok := raw.(map[string]interface{})
			if !ok {
				continue
			}
			cType, _ := cm["type"].(string)
			cStatus, _ := cm["status"].(string)
			if cType == "Evicted" && cStatus == "True" {
				evicted = true
				reason, _ = cm["reason"].(string)
				break
			}
		}
		if !evicted {
			continue
		}
		info := kueueEvictionInfo{evicted: true, reason: reason}
		wlName := wl.GetName()
		res[ns+"/workload/"+wlName] = info
		wlJobUID := ""
		if wlLabels := wl.GetLabels(); wlLabels != nil {
			if jobUID := strings.TrimSpace(wlLabels["kueue.x-k8s.io/job-uid"]); jobUID != "" {
				wlJobUID = jobUID
				if jobUID != "unknown" {
					res[ns+"/uid/"+jobUID] = info
				}
			}
		}
		hasPodOwnerRef := false
		hasForeignNonPodOwner := false
		for _, ref := range wl.GetOwnerReferences() {
			if ref.Kind == workload.KindPod {
				hasPodOwnerRef = true
			} else {
				hasForeignNonPodOwner = true
			}
			res[fmt.Sprintf("%s/%s/%s", ns, ref.Kind, ref.Name)] = info
			if ref.UID != "" {
				res[fmt.Sprintf("%s/uid/%s", ns, string(ref.UID))] = info
			}
		}
		if !hasForeignNonPodOwner {
			if wlLabels := wl.GetLabels(); wlLabels != nil {
				if pgName := strings.TrimSpace(wlLabels[workload.LabelKueuePodGroupName]); pgName != "" {
					res[ns+"/pod-group/"+pgName] = info
				}
			}
			if wlAnns := wl.GetAnnotations(); wlAnns != nil {
				if pgName := strings.TrimSpace(wlAnns[workload.LabelKueuePodGroupName]); pgName != "" {
					res[ns+"/pod-group/"+pgName] = info
				}
			}
		}
		// Upstream Kueue PodGroup Workloads carry job-uid="unknown" (or omit job-uid when
		// unowned) and are named "pod-<podGroupName>-<5hex>" (or "<podGroupName>") without a
		// foreign controller owner. Single-Pod Workloads (bound to a real Pod UID or owned by
		// a Pod without job-uid="unknown") and non-Pod Workloads are never indexed as PodGroups.
		isPodGroupWorkload := !hasForeignNonPodOwner && (wlJobUID == "unknown" || (wlJobUID == "" && !hasPodOwnerRef))
		if isPodGroupWorkload {
			res[ns+"/pod-group/"+wlName] = info
			if pgName, ok := podGroupNameFromKueueWorkloadName(wlName); ok {
				res[ns+"/pod-group/"+pgName] = info
			}
		}
	}
	return res
}

func mergeStringMaps(maps ...map[string]string) map[string]string {
	out := make(map[string]string)
	for _, m := range maps {
		for k, v := range m {
			if _, exists := out[k]; !exists && v != "" {
				out[k] = v
			}
		}
	}
	return out
}

func parseControllerBool(raw string, def bool) bool {
	switch strings.ToLower(strings.TrimSpace(raw)) {
	case "1", "true", "yes", "on", "enabled":
		return true
	case "0", "false", "no", "off", "disabled":
		return false
	default:
		return def
	}
}

func parseControllerBoolEnv(key string, def bool) bool {
	return parseControllerBool(os.Getenv(key), def)
}

func parsePositiveFloatEnv(key string, def float64) float64 {
	raw := strings.TrimSpace(os.Getenv(key))
	if raw == "" {
		return def
	}
	if v, err := strconv.ParseFloat(raw, 64); err == nil && v > 0 {
		return v
	}
	return def
}

func parseFailedSnapshotTTLEnv() time.Duration {
	raw := strings.TrimSpace(os.Getenv("HIBERNAUT_FAILED_SNAPSHOT_TTL_HOURS"))
	if raw == "" {
		return defaultFailedSnapshotTTL
	}
	if d, err := time.ParseDuration(raw); err == nil && d >= 0 {
		return d
	}
	const maxTTLHours = float64(math.MaxInt64) / float64(time.Hour)
	if h, err := strconv.ParseFloat(raw, 64); err == nil && !math.IsNaN(h) && !math.IsInf(h, 0) && h >= 0 && h <= maxTTLHours {
		if ns := h * float64(time.Hour); ns >= 0 && ns < float64(math.MaxInt64) {
			return time.Duration(ns)
		}
	}
	return defaultFailedSnapshotTTL
}

func (c *Controller) now() time.Time {
	if c != nil && c.nowFn != nil {
		return c.nowFn()
	}
	return time.Now()
}

func (c *Controller) effectiveFailedSnapshotTTL() time.Duration {
	if c != nil && c.failedSnapshotTTL > 0 {
		return c.failedSnapshotTTL
	}
	return parseFailedSnapshotTTLEnv()
}

func (c *Controller) effectiveRegionalBudgetGbps() float64 {
	if c != nil && c.regionalEgressBudgetGbps > 0 {
		return c.regionalEgressBudgetGbps
	}
	return parsePositiveFloatEnv("HIBERNAUT_REGIONAL_EGRESS_BUDGET_GBPS", defaultRegionalBudgetGbps)
}

func (c *Controller) effectiveEstimatedNodeRestoreGbps() float64 {
	if c != nil && c.estimatedNodeRestoreGbps > 0 {
		return c.estimatedNodeRestoreGbps
	}
	return parsePositiveFloatEnv("HIBERNAUT_ESTIMATED_NODE_RESTORE_GBPS", defaultNodeRestoreGbps)
}

func (c *Controller) effectiveRestoreSlotLeaseTTL() time.Duration {
	if c != nil && c.restoreSlotLeaseTTL > 0 {
		return c.restoreSlotLeaseTTL
	}
	return defaultRestoreSlotLeaseTTL
}

func (c *Controller) effectiveAntiAffinityRelaxAfter() time.Duration {
	if c != nil && c.antiAffinityRelaxAfter > 0 {
		return c.antiAffinityRelaxAfter
	}
	if raw := strings.TrimSpace(os.Getenv("HIBERNAUT_ANTIAFFINITY_RELAX_AFTER")); raw != "" {
		if d, err := time.ParseDuration(raw); err == nil && d > 0 {
			return d
		}
	}
	return defaultAntiAffinityRelaxAfter
}

func (c *Controller) effectiveIncompatibleAccelPendingTimeout() time.Duration {
	if c != nil && c.incompatibleAccelPendingTimeout > 0 {
		return c.incompatibleAccelPendingTimeout
	}
	if raw := strings.TrimSpace(os.Getenv("HIBERNAUT_INCOMPATIBLE_ACCEL_PENDING_TIMEOUT")); raw != "" {
		if d, err := time.ParseDuration(raw); err == nil && d > 0 {
			return d
		}
	}
	return defaultIncompatibleAccelPendingTimeout
}

func (c *Controller) effectiveOrphanSweepTimeout() time.Duration {
	if c != nil && c.orphanSweepTimeout > 0 {
		return c.orphanSweepTimeout
	}
	if raw := strings.TrimSpace(os.Getenv("HIBERNAUT_ORPHAN_SWEEP_TIMEOUT")); raw != "" {
		if d, err := time.ParseDuration(raw); err == nil && d > 0 {
			return d
		}
	}
	return defaultOrphanSweepTimeout
}

func (c *Controller) shouldBackoffReconcileHydration(migKey string, ownerUID types.UID, now time.Time) (bool, time.Duration) {
	if c == nil || migKey == "" {
		return false, 0
	}
	c.hydrationBackoffMu.Lock()
	defer c.hydrationBackoffMu.Unlock()
	entry, ok := c.hydrationBackoff[migKey]
	if !ok {
		return false, 0
	}
	if ownerUID != "" && entry.ownerUID != "" && entry.ownerUID != ownerUID {
		delete(c.hydrationBackoff, migKey)
		return false, 0
	}
	if now.Before(entry.nextRetry) {
		return true, entry.nextRetry.Sub(now)
	}
	return false, 0
}

func (c *Controller) recordReconcileHydrationBackoff(migKey string, ownerUID types.UID, now time.Time) time.Duration {
	if c == nil || migKey == "" {
		return 0
	}
	c.hydrationBackoffMu.Lock()
	defer c.hydrationBackoffMu.Unlock()
	if c.hydrationBackoff == nil {
		c.hydrationBackoff = make(map[string]hydrationBackoffEntry)
	}
	failures := c.hydrationBackoff[migKey].failures + 1
	delay := defaultHydrationInitialBackoff
	for step := 1; step < failures && delay < defaultHydrationMaxBackoff; step++ {
		delay *= 2
		if delay > defaultHydrationMaxBackoff {
			delay = defaultHydrationMaxBackoff
		}
	}
	c.hydrationBackoff[migKey] = hydrationBackoffEntry{
		failures:  failures,
		nextRetry: now.Add(delay),
		ownerUID:  ownerUID,
	}
	return delay
}

func (c *Controller) clearHydrationBackoff(migKey string) {
	if c == nil || migKey == "" {
		return
	}
	c.hydrationBackoffMu.Lock()
	delete(c.hydrationBackoff, migKey)
	c.hydrationBackoffMu.Unlock()
}

func (c *Controller) pruneHydrationBackoff(active map[string]bool) {
	if c == nil {
		return
	}
	c.hydrationBackoffMu.Lock()
	for k := range c.hydrationBackoff {
		if !active[k] {
			delete(c.hydrationBackoff, k)
		}
	}
	c.hydrationBackoffMu.Unlock()
}

func (c *Controller) effectiveGCMaxRetryAge() time.Duration {
	if c != nil && c.gcMaxRetryAge > 0 {
		return c.gcMaxRetryAge
	}
	if raw := strings.TrimSpace(os.Getenv("HIBERNAUT_GC_MAX_RETRY_AGE")); raw != "" {
		if d, err := time.ParseDuration(raw); err == nil && d > 0 {
			return d
		}
	}
	return defaultGCMaxRetryAge
}

func (c *Controller) effectiveIncompatibleAccelRetryMaxRunningAge() time.Duration {
	if c != nil && c.incompatibleAccelRetryMaxRunningAge > 0 {
		return c.incompatibleAccelRetryMaxRunningAge
	}
	if raw := strings.TrimSpace(os.Getenv("HIBERNAUT_INCOMPATIBLE_ACCEL_RETRY_MAX_RUNNING_AGE")); raw != "" {
		if d, err := time.ParseDuration(raw); err == nil && d > 0 {
			return d
		}
	}
	return defaultIncompatibleAccelRetryMaxRunningAge
}

func gcRetryKey(sm *unstructured.Unstructured) string {
	if sm == nil {
		return ""
	}
	if uid := strings.TrimSpace(string(sm.GetUID())); uid != "" {
		return uid
	}
	ns, name := strings.TrimSpace(sm.GetNamespace()), strings.TrimSpace(sm.GetName())
	if ns == "" || name == "" {
		return ""
	}
	return ns + "/" + name
}

func (c *Controller) shouldBackoffGCRetry(uidKey string, now time.Time) bool {
	if c == nil || uidKey == "" {
		return false
	}
	c.gcRetryMu.Lock()
	defer c.gcRetryMu.Unlock()
	entry, ok := c.gcRetryBackoff[uidKey]
	return ok && now.Before(entry.nextRetry)
}

// recordGCFailureAndCheckExpired updates the per-UID exponential backoff (2s initial up to
// 5m cap) for Hibernaut uidKey after a failed owned-bucket GC attempt and reports whether
// the failure has persisted at or past effectiveGCMaxRetryAge() (measured strictly from
// firstFailedAt observed by the controller, never releasing on the first failure when
// deletionTimestamp was already old). When allowExpire is true and a retry deadline is
// approaching, nextRetry is clamped to that deadline so the final attempt runs promptly.
func (c *Controller) recordGCFailure(uidKey string, now time.Time, allowExpire bool) (expired bool, retryAge time.Duration, delay time.Duration) {
	return c.recordGCFailureWithSeed(uidKey, now, allowExpire, time.Time{})
}

func (c *Controller) recordGCFailureWithSeed(uidKey string, now time.Time, allowExpire bool, persistedFirstAt time.Time) (expired bool, retryAge time.Duration, delay time.Duration) {
	if c == nil || uidKey == "" {
		return false, 0, 0
	}
	maxAge := c.effectiveGCMaxRetryAge()
	c.gcRetryMu.Lock()
	defer c.gcRetryMu.Unlock()
	if c.gcRetryBackoff == nil {
		c.gcRetryBackoff = make(map[string]gcRetryEntry)
	}
	prev := c.gcRetryBackoff[uidKey]
	firstAt := prev.firstFailedAt
	prevFailures := prev.failures
	if firstAt.IsZero() && !persistedFirstAt.IsZero() {
		firstAt = persistedFirstAt
		if prevFailures == 0 && persistedFirstAt.Before(now) {
			prevFailures = 1
		}
	}
	if firstAt.IsZero() {
		firstAt = now
	}
	retryAge = max(time.Duration(0), now.Sub(firstAt))
	if allowExpire && prevFailures >= 1 && maxAge > 0 && retryAge >= maxAge {
		delete(c.gcRetryBackoff, uidKey)
		return true, retryAge, 0
	}
	failures := prevFailures + 1
	delay = defaultGCInitialBackoff
	for step := 1; step < failures && delay < defaultGCMaxBackoff; step++ {
		delay *= 2
		if delay > defaultGCMaxBackoff {
			delay = defaultGCMaxBackoff
		}
	}
	nextRetry := now.Add(delay)
	if allowExpire && maxAge > 0 {
		if deadline := firstAt.Add(maxAge); nextRetry.After(deadline) && now.Before(deadline) {
			nextRetry = deadline
			delay = deadline.Sub(now)
		}
	}
	c.gcRetryBackoff[uidKey] = gcRetryEntry{
		failures:      failures,
		firstFailedAt: firstAt,
		nextRetry:     nextRetry,
	}
	return false, retryAge, delay
}

func parsePersistedGCFirstFailedAt(sm *unstructured.Unstructured) time.Time {
	if sm == nil {
		return time.Time{}
	}
	raw, _, _ := unstructured.NestedString(sm.Object, "status", "gcFirstFailedAt")
	raw = strings.TrimSpace(raw)
	if raw == "" {
		return time.Time{}
	}
	ts, err := time.Parse(time.RFC3339, raw)
	if err != nil {
		return time.Time{}
	}
	return ts
}

func (c *Controller) persistGCFirstFailedAtStatus(ctx context.Context, sm *unstructured.Unstructured, firstAt time.Time) *unstructured.Unstructured {
	if c == nil || c.dynClient == nil || sm == nil || firstAt.IsZero() {
		return sm
	}
	if cur, _, _ := unstructured.NestedString(sm.Object, "status", "gcFirstFailedAt"); strings.TrimSpace(cur) != "" {
		return sm
	}
	updated, err := c.updateCompletedHibernautStatus(ctx, sm, map[string]interface{}{
		"gcFirstFailedAt": firstAt.UTC().Format(time.RFC3339),
	})
	if err == nil && updated != nil {
		return updated
	}
	return sm
}

func (c *Controller) clearGCFirstFailedAtStatus(ctx context.Context, sm *unstructured.Unstructured) *unstructured.Unstructured {
	if c == nil || c.dynClient == nil || sm == nil {
		return sm
	}
	cur, _, _ := unstructured.NestedString(sm.Object, "status", "gcFirstFailedAt")
	if strings.TrimSpace(cur) == "" {
		return sm
	}
	updated, err := c.updateCompletedHibernautStatus(ctx, sm, map[string]interface{}{
		"gcFirstFailedAt": "",
	})
	if err == nil && updated != nil {
		return updated
	}
	return sm
}

func (c *Controller) recordGCFailureAndCheckExpired(uidKey string, now time.Time) (expired bool, retryAge time.Duration, delay time.Duration) {
	return c.recordGCFailure(uidKey, now, true)
}

func (c *Controller) clearGCRetryBackoff(uidKey string) {
	if c == nil || uidKey == "" {
		return
	}
	c.gcRetryMu.Lock()
	delete(c.gcRetryBackoff, uidKey)
	c.gcRetryMu.Unlock()
}

func (c *Controller) pruneGCRetryBackoff(liveUIDs map[string]bool) {
	if c == nil {
		return
	}
	c.gcRetryMu.Lock()
	for k := range c.gcRetryBackoff {
		if !liveUIDs[k] {
			delete(c.gcRetryBackoff, k)
		}
	}
	c.gcRetryMu.Unlock()
}

func (c *Controller) shouldBackoffPendingRecreate(migKey string, smUID, podUID types.UID, now time.Time) (bool, time.Duration) {
	if c == nil || migKey == "" {
		return false, 0
	}
	c.pendingRecreateBackoffMu.Lock()
	defer c.pendingRecreateBackoffMu.Unlock()
	entry, ok := c.pendingRecreateBackoff[migKey]
	if !ok {
		return false, 0
	}
	if (smUID != "" && entry.smUID != "" && entry.smUID != smUID) || (podUID != "" && entry.podUID != "" && entry.podUID != podUID) {
		delete(c.pendingRecreateBackoff, migKey)
		return false, 0
	}
	if now.Before(entry.nextRetry) {
		return true, entry.nextRetry.Sub(now)
	}
	return false, 0
}

func (c *Controller) recordPendingRecreateBackoff(migKey string, smUID, podUID types.UID, now time.Time) (failures int, delay time.Duration) {
	if c == nil || migKey == "" {
		return 0, 0
	}
	c.pendingRecreateBackoffMu.Lock()
	defer c.pendingRecreateBackoffMu.Unlock()
	if c.pendingRecreateBackoff == nil {
		c.pendingRecreateBackoff = make(map[string]pendingRecreateBackoffEntry)
	}
	prev := c.pendingRecreateBackoff[migKey]
	if (smUID != "" && prev.smUID != "" && prev.smUID != smUID) || (podUID != "" && prev.podUID != "" && prev.podUID != podUID) {
		prev = pendingRecreateBackoffEntry{}
	}
	failures = prev.failures + 1
	delay = defaultPendingRecreateInitialBackoff
	for step := 1; step < failures && delay < defaultPendingRecreateMaxBackoff; step++ {
		delay *= 2
		if delay > defaultPendingRecreateMaxBackoff {
			delay = defaultPendingRecreateMaxBackoff
		}
	}
	c.pendingRecreateBackoff[migKey] = pendingRecreateBackoffEntry{
		failures:  failures,
		nextRetry: now.Add(delay),
		smUID:     smUID,
		podUID:    podUID,
	}
	return failures, delay
}

func (c *Controller) clearPendingRecreateBackoff(migKey string) {
	if c == nil || migKey == "" {
		return
	}
	c.pendingRecreateBackoffMu.Lock()
	delete(c.pendingRecreateBackoff, migKey)
	c.pendingRecreateBackoffMu.Unlock()
}

func (c *Controller) prunePendingRecreateBackoff(active map[string]bool) {
	if c == nil {
		return
	}
	c.pendingRecreateBackoffMu.Lock()
	for k := range c.pendingRecreateBackoff {
		if !active[k] {
			delete(c.pendingRecreateBackoff, k)
		}
	}
	c.pendingRecreateBackoffMu.Unlock()
}

func parseBucketFromStorageURI(uri string) string {
	uri = strings.TrimSpace(uri)
	var rest string
	switch {
	case strings.HasPrefix(uri, "gs://"):
		rest = strings.TrimPrefix(uri, "gs://")
	case strings.HasPrefix(uri, "s3://"):
		rest = strings.TrimPrefix(uri, "s3://")
	default:
		return ""
	}
	if idx := strings.IndexByte(rest, '/'); idx >= 0 {
		return strings.TrimSpace(rest[:idx])
	}
	return strings.TrimSpace(rest)
}

// ownedBucketList returns the deduplicated storage buckets owned by this cluster ({effective
// state bucket, regional localBucket}). Peer buckets listed only in GCS_ALLOWED_BUCKETS or on
// hydrated status fields are read-only MultiKueue reference sources and are never included.
func (c *Controller) ownedBucketList() []string {
	var out []string
	seen := make(map[string]bool)
	add := func(b string) {
		b = strings.TrimSpace(b)
		if b != "" && !seen[b] {
			seen[b] = true
			out = append(out, b)
		}
	}
	if c != nil {
		if gcs := c.currentGCSClient(); gcs != nil {
			add(gcs.Bucket)
		}
		add(parseBucketFromStorageURI(c.storageURI))
		add(c.localBucket)
	}
	add(os.Getenv("GCS_BUCKET"))
	add(os.Getenv("GCS_LOCAL_BUCKET"))
	add(os.Getenv("S3_BUCKET"))
	return out
}

func (c *Controller) ownedBuckets() map[string]bool {
	out := make(map[string]bool)
	for _, b := range c.ownedBucketList() {
		out[b] = true
	}
	return out
}

func (c *Controller) allowedBuckets() map[string]bool {
	out := make(map[string]bool)
	add := func(b string) {
		b = strings.TrimSpace(b)
		if b != "" {
			out[b] = true
		}
	}
	if c != nil {
		if gcs := c.currentGCSClient(); gcs != nil {
			add(gcs.Bucket)
		}
		add(parseBucketFromStorageURI(c.storageURI))
		add(c.localBucket)
	}
	add(os.Getenv("GCS_BUCKET"))
	add(os.Getenv("GCS_LOCAL_BUCKET"))
	add(os.Getenv("S3_BUCKET"))
	for _, item := range strings.Split(os.Getenv("GCS_ALLOWED_BUCKETS"), ",") {
		add(item)
	}
	for _, item := range strings.Split(os.Getenv("S3_ALLOWED_BUCKETS"), ",") {
		add(item)
	}
	return out
}

func (c *Controller) isAllowedBucket(bucket string) bool {
	bucket = strings.TrimSpace(bucket)
	if bucket == "" {
		return false
	}
	return c.allowedBuckets()[bucket]
}

func (c *Controller) sanitizeTrackingAnnotations(anns map[string]string) map[string]string {
	if len(anns) == 0 {
		return anns
	}
	delete(anns, annAuthorizedGC)
	delete(anns, annRecordedGCSnapshots)
	delete(anns, annOwnerUID)
	delete(anns, annExpiredSnapshotID)
	if bkt, exists := anns[annSnapshotBucket]; exists && !c.isAllowedBucket(bkt) {
		c.log.Info("Stripping unallowlisted hibernaut.gke.io/snapshot-bucket from workload tracking metadata", "bucket", bkt)
		delete(anns, annSnapshotBucket)
	}
	return anns
}

// sanitizeIncomingPodAnnotationsOnCreate strips all hibernaut.gke.io/* and privileged
// nvidia.com/snapshot-* / nvidia.com/restore-* annotations on Pod CREATE except the
// explicit allowlist of safe user-configurable policy knobs and allowlisted buckets.
func (c *Controller) sanitizeIncomingPodAnnotationsOnCreate(in map[string]string) map[string]string {
	if len(in) == 0 {
		return nil
	}
	out := make(map[string]string, len(in))
	for k, v := range in {
		if strings.HasPrefix(k, "nvidia.com/snapshot-") || strings.HasPrefix(k, "nvidia.com/restore-") || k == "nvidia.com/enable-cuinterpose" {
			c.log.Info("Stripping privileged nvidia.com snapshot annotation on Pod CREATE", "annotation", k)
			continue
		}
		if !strings.HasPrefix(k, "hibernaut.gke.io/") {
			out[k] = v
			continue
		}
		switch k {
		case workload.AnnotationFallbackPolicy,
			workload.AnnotationWorkloadKey,
			workload.AnnotationCrossCluster,
			workload.AnnotationPurgeOnDelete,
			workload.AnnotationStockoutEvict,
			workload.AnnotationRelaxMemcgOnEvacuate,
			workload.AnnotationAllowStatefulSet,
			workload.AnnotationMaxFallbackSnapshots,
			workload.AnnotationMaxSnapshotAge,
			workload.AnnotationReplicaIndex,
			workload.AnnotationOrphanGracePeriod,
			annIndependentTasks,
			annUseLocalBucket,
			annPrestageOnSchedule,
			annLiveChunkTailing,
			annCriuAutoDedup,
			annCuInterposeCarriersForAll:
			out[k] = v
		case annSnapshotBucket:
			if c.isAllowedBucket(v) {
				out[k] = strings.TrimSpace(v)
			} else {
				c.log.Info("Stripping unallowlisted hibernaut.gke.io/snapshot-bucket on Pod CREATE", "bucket", v)
			}
		default:
			c.log.Info("Stripping privileged or internal hibernaut.gke.io annotation on Pod CREATE", "annotation", k)
		}
	}
	if len(out) == 0 {
		return nil
	}
	return out
}

func (c *Controller) startAsyncDeleteWorkers(ctx context.Context, workers int) {
	if c == nil || workers <= 0 {
		return
	}
	c.asyncDeleteMu.Lock()
	if c.asyncDeleteCh != nil {
		c.asyncDeleteMu.Unlock()
		return
	}
	ch := make(chan asyncDeleteTask, 256)
	c.asyncDeleteCh = ch
	if c.asyncDeletePending == nil {
		c.asyncDeletePending = make(map[string]bool)
	}
	c.asyncDeleteMu.Unlock()

	for i := 0; i < workers; i++ {
		go func() {
			for {
				select {
				case <-ctx.Done():
					return
				case task, ok := <-ch:
					if !ok {
						return
					}
					delCtx, cancel := context.WithTimeout(context.Background(), 2*time.Minute)
					_, _ = c.deleteSnapshotAcrossBucketsWithNS(delCtx, task.ns, task.snapID, task.extraBuckets...)
					cancel()
					c.asyncDeleteMu.Lock()
					delete(c.asyncDeletePending, task.ns+"/"+task.snapID)
					c.asyncDeleteMu.Unlock()
					c.asyncDeleteWG.Done()
				}
			}
		}()
	}
}

func (c *Controller) enqueueAsyncSnapshotDelete(ctx context.Context, ns, snapID string, extraBuckets ...string) {
	snapID = strings.TrimSpace(snapID)
	if c == nil || snapID == "" {
		return
	}
	c.invalidateCommittedSnapshotCache(snapID)
	if c.currentGCSClient() == nil {
		return
	}
	c.asyncDeleteMu.Lock()
	ch := c.asyncDeleteCh
	if ch == nil {
		c.asyncDeleteMu.Unlock()
		_, _ = c.deleteSnapshotAcrossBucketsWithNS(ctx, ns, snapID, extraBuckets...)
		return
	}
	dedupKey := ns + "/" + snapID
	if c.asyncDeletePending[dedupKey] {
		c.asyncDeleteMu.Unlock()
		return
	}
	c.asyncDeletePending[dedupKey] = true
	c.asyncDeleteWG.Add(1)
	c.asyncDeleteMu.Unlock()

	task := asyncDeleteTask{
		ns:           ns,
		snapID:       snapID,
		extraBuckets: slices.Clone(extraBuckets),
	}
	select {
	case ch <- task:
	default:
		// Queue full: execute synchronously in caller to maintain bounded memory without dropping GC work.
		_, _ = c.deleteSnapshotAcrossBucketsWithNS(ctx, ns, snapID, extraBuckets...)
		c.asyncDeleteMu.Lock()
		delete(c.asyncDeletePending, dedupKey)
		c.asyncDeleteMu.Unlock()
		c.asyncDeleteWG.Done()
	}
}

// WaitAsyncDeletes blocks until all currently queued background snapshot deletions complete.
func (c *Controller) WaitAsyncDeletes() {
	if c == nil {
		return
	}
	c.asyncDeleteWG.Wait()
}

func isSnapshotActivelyRestoring(sm *unstructured.Unstructured, snapID string, now time.Time) bool {
	if sm == nil || strings.TrimSpace(snapID) == "" {
		return false
	}
	activeID, _, _ := unstructured.NestedString(sm.Object, "status", "activeRestoreSnapshotID")
	if strings.TrimSpace(activeID) == "" || strings.TrimSpace(activeID) != strings.TrimSpace(snapID) {
		return false
	}
	startedRaw, _, _ := unstructured.NestedString(sm.Object, "status", "activeRestoreStartedAt")
	startedRaw = strings.TrimSpace(startedRaw)
	if startedRaw == "" {
		return true
	}
	startedAt, err := time.Parse(time.RFC3339, startedRaw)
	if err != nil {
		return false
	}
	return now.Sub(startedAt) < defaultActiveRestoreLeaseTTL
}

func failedSnapshotExpiryFromHibernaut(sm *unstructured.Unstructured, ttl time.Duration) (time.Time, bool) {
	if sm == nil || ttl <= 0 {
		return time.Time{}, false
	}
	phase, _, _ := unstructured.NestedString(sm.Object, "status", "phase")
	if phase == "Completed" {
		return time.Time{}, false
	}
	if cleaned, _, _ := unstructured.NestedBool(sm.Object, "status", "gcCleanedUp"); cleaned {
		return time.Time{}, false
	}
	failRaw, _, _ := unstructured.NestedString(sm.Object, "status", "lastRestoreFailureTime")
	failRaw = strings.TrimSpace(failRaw)
	if failRaw != "" {
		if ts, err := time.Parse(time.RFC3339, failRaw); err == nil {
			return ts.Add(ttl), true
		}
	}
	if phase == "Failed" {
		if ltt, _, _ := unstructured.NestedString(sm.Object, "status", "lastTransitionTime"); strings.TrimSpace(ltt) != "" {
			if ts, err := time.Parse(time.RFC3339, strings.TrimSpace(ltt)); err == nil {
				return ts.Add(ttl), true
			}
		}
	}
	return time.Time{}, false
}

type abandonedSnapshotRecord struct {
	snapID string
	bucket string
	expiry time.Time
}

func parseAbandonedSnapshotsAnnotation(raw string) []abandonedSnapshotRecord {
	raw = strings.TrimSpace(raw)
	if raw == "" {
		return nil
	}
	var out []abandonedSnapshotRecord
	for _, entry := range strings.Split(raw, ",") {
		entry = strings.TrimSpace(entry)
		if entry == "" {
			continue
		}
		lhs, rhs, ok := strings.Cut(entry, "=")
		if !ok {
			continue
		}
		exp, err := time.Parse(time.RFC3339, strings.TrimSpace(rhs))
		if err != nil {
			continue
		}
		snapPart := strings.TrimSpace(lhs)
		bucket := ""
		if at := strings.IndexByte(snapPart, '@'); at >= 0 {
			bucket = strings.TrimSpace(snapPart[at+1:])
			snapPart = strings.TrimSpace(snapPart[:at])
		}
		if snapPart == "" {
			continue
		}
		out = append(out, abandonedSnapshotRecord{
			snapID: snapPart,
			bucket: bucket,
			expiry: exp.UTC(),
		})
	}
	return out
}

func parseAbandonedSnapshotsFromSM(sm *unstructured.Unstructured) []abandonedSnapshotRecord {
	if sm == nil {
		return nil
	}
	statusRaw, _, _ := unstructured.NestedString(sm.Object, "status", "abandonedSnapshots")
	records := parseAbandonedSnapshotsAnnotation(strings.TrimSpace(statusRaw))
	if len(records) <= 1 {
		return records
	}
	bySnap := make(map[string]abandonedSnapshotRecord, len(records))
	var order []string
	for _, r := range records {
		prev, seen := bySnap[r.snapID]
		if !seen {
			order = append(order, r.snapID)
			bySnap[r.snapID] = r
			continue
		}
		if r.bucket != "" && prev.bucket == "" {
			prev.bucket = r.bucket
		}
		if r.expiry.After(prev.expiry) {
			prev.expiry = r.expiry
		}
		bySnap[r.snapID] = prev
	}
	out := make([]abandonedSnapshotRecord, 0, len(order))
	for _, id := range order {
		out = append(out, bySnap[id])
	}
	return out
}

func buildAbandonedSnapshotsAnnotationForSM(sm *unstructured.Unstructured, exp time.Time, now time.Time) string {
	if sm == nil || exp.IsZero() {
		return ""
	}
	existing := parseAbandonedSnapshotsFromSM(sm)
	bySnap := make(map[string]abandonedSnapshotRecord, len(existing)+4)
	var order []string
	for _, rec := range existing {
		if !now.Before(rec.expiry) {
			continue
		}
		if _, seen := bySnap[rec.snapID]; !seen {
			order = append(order, rec.snapID)
		}
		bySnap[rec.snapID] = rec
	}
	addField := func(idField, bktField string) {
		id, _, _ := unstructured.NestedString(sm.Object, "status", idField)
		id = strings.TrimSpace(id)
		if id == "" {
			return
		}
		bkt := ""
		if bktField != "" {
			bkt, _, _ = unstructured.NestedString(sm.Object, "status", bktField)
			bkt = strings.TrimSpace(bkt)
		}
		prev, seen := bySnap[id]
		if !seen {
			order = append(order, id)
			bySnap[id] = abandonedSnapshotRecord{snapID: id, bucket: bkt, expiry: exp.UTC()}
			return
		}
		if bkt != "" && prev.bucket == "" {
			prev.bucket = bkt
		}
		if exp.After(prev.expiry) {
			prev.expiry = exp.UTC()
		}
		bySnap[id] = prev
	}
	addField("lastSnapshotID", "snapshotBucket")
	addField("previousSnapshotID", "previousSnapshotBucket")
	addField("restoreTargetSnapshotID", "snapshotBucket")
	addField("exhaustedSnapshotID", "snapshotBucket")

	var parts []string
	for _, id := range order {
		rec := bySnap[id]
		lhs := rec.snapID
		if rec.bucket != "" {
			lhs = lhs + "@" + rec.bucket
		}
		parts = append(parts, lhs+"="+rec.expiry.UTC().Format(time.RFC3339))
	}
	return strings.Join(parts, ",")
}

func isWithinFailedSnapshotTTL(sm *unstructured.Unstructured, ttl time.Duration, now time.Time) bool {
	if exp, ok := failedSnapshotExpiryFromHibernaut(sm, ttl); ok && now.Before(exp) {
		return true
	}
	if sm != nil {
		for _, rec := range parseAbandonedSnapshotsFromSM(sm) {
			if now.Before(rec.expiry) {
				return true
			}
		}
	}
	return false
}

func (c *Controller) clearFailedSnapshotProtectionForHibernaut(sm *unstructured.Unstructured) {
	if c == nil || sm == nil {
		return
	}
	c.failedSnapshotProtectedMu.Lock()
	defer c.failedSnapshotProtectedMu.Unlock()
	if len(c.failedSnapshotProtectedTill) == 0 {
		return
	}
	for _, field := range []string{"lastSnapshotID", "previousSnapshotID", "restoreTargetSnapshotID", "exhaustedSnapshotID"} {
		if id, _, _ := unstructured.NestedString(sm.Object, "status", field); strings.TrimSpace(id) != "" {
			delete(c.failedSnapshotProtectedTill, strings.TrimSpace(id))
		}
	}
	for _, rec := range parseAbandonedSnapshotsFromSM(sm) {
		delete(c.failedSnapshotProtectedTill, rec.snapID)
	}
}

func (c *Controller) recordFailedSnapshotProtection(sm *unstructured.Unstructured, now time.Time) {
	if c == nil || sm == nil {
		return
	}
	exp, hasStatusExp := failedSnapshotExpiryFromHibernaut(sm, c.effectiveFailedSnapshotTTL())
	abandoned := parseAbandonedSnapshotsFromSM(sm)
	if (!hasStatusExp || !now.Before(exp)) && len(abandoned) == 0 {
		return
	}
	c.failedSnapshotProtectedMu.Lock()
	defer c.failedSnapshotProtectedMu.Unlock()
	if c.failedSnapshotProtectedTill == nil {
		c.failedSnapshotProtectedTill = make(map[string]time.Time)
	}
	if hasStatusExp && now.Before(exp) {
		for _, field := range []string{"lastSnapshotID", "previousSnapshotID", "restoreTargetSnapshotID", "exhaustedSnapshotID"} {
			id, _, _ := unstructured.NestedString(sm.Object, "status", field)
			id = strings.TrimSpace(id)
			if id == "" {
				continue
			}
			if prevExp, exists := c.failedSnapshotProtectedTill[id]; !exists || exp.After(prevExp) {
				c.failedSnapshotProtectedTill[id] = exp
			}
		}
	}
	for _, rec := range abandoned {
		if !now.Before(rec.expiry) {
			continue
		}
		if prevExp, exists := c.failedSnapshotProtectedTill[rec.snapID]; !exists || rec.expiry.After(prevExp) {
			c.failedSnapshotProtectedTill[rec.snapID] = rec.expiry
		}
	}
}

func (c *Controller) isProtectedFailedSnapshot(snapID string, now time.Time) bool {
	if c == nil || strings.TrimSpace(snapID) == "" {
		return false
	}
	c.failedSnapshotProtectedMu.Lock()
	defer c.failedSnapshotProtectedMu.Unlock()
	if len(c.failedSnapshotProtectedTill) == 0 {
		return false
	}
	for k, exp := range c.failedSnapshotProtectedTill {
		if !now.Before(exp) {
			delete(c.failedSnapshotProtectedTill, k)
		}
	}
	exp, ok := c.failedSnapshotProtectedTill[strings.TrimSpace(snapID)]
	return ok && now.Before(exp)
}

func (c *Controller) emitMemoryLimitAdvisoryOnce(ctx context.Context, key, msg string, refs ...events.ObjectRef) {
	if !c.canEmitEvents() {
		return
	}
	now := c.now()
	c.warnMu.Lock()
	if c.memoryLimitWarned == nil {
		c.memoryLimitWarned = make(map[string]time.Time)
	}
	last, seen := c.memoryLimitWarned[key]
	if seen && now.Sub(last) < 10*time.Minute {
		c.warnMu.Unlock()
		return
	}
	c.memoryLimitWarned[key] = now
	c.warnMu.Unlock()

	c.emitEvent(ctx, corev1.EventTypeWarning, reasonTightMemoryLimitAdvisory, msg, refs...)
}

func inspectTightMemoryLimitAdvisory(pod *corev1.Pod) (bool, string) {
	if pod == nil {
		return false, ""
	}
	const (
		giB            = int64(1024 * 1024 * 1024)
		minReqHeadroom = 16 * giB
		perGPUHeadroom = 24 * giB
		gpuResource    = corev1.ResourceName("nvidia.com/gpu")
	)
	for i := range pod.Spec.Containers {
		ctr := &pod.Spec.Containers[i]
		var gpuCount int64
		if q, ok := ctr.Resources.Limits[gpuResource]; ok && q.Value() > 0 {
			gpuCount = q.Value()
		} else if q, ok := ctr.Resources.Requests[gpuResource]; ok && q.Value() > 0 {
			gpuCount = q.Value()
		}
		if gpuCount <= 0 {
			continue
		}
		limMem, hasLim := ctr.Resources.Limits[corev1.ResourceMemory]
		if !hasLim || limMem.IsZero() || limMem.Value() <= 0 {
			continue
		}
		limBytes := limMem.Value()
		reqMem, hasReq := ctr.Resources.Requests[corev1.ResourceMemory]
		reqBytes := int64(0)
		if hasReq && !reqMem.IsZero() && reqMem.Value() > 0 {
			reqBytes = reqMem.Value()
		}
		neededHeadroom := max(minReqHeadroom, gpuCount*perGPUHeadroom)
		tight := false
		var detail string
		if reqBytes > 0 {
			headroom := limBytes - reqBytes
			if headroom < neededHeadroom {
				tight = true
				detail = fmt.Sprintf("container %q sets tight resources.limits.memory=%s with requests.memory=%s (%.1f GiB headroom < %.1f GiB recommended for %d GPU(s))",
					ctr.Name, limMem.String(), reqMem.String(), float64(headroom)/float64(giB), float64(neededHeadroom)/float64(giB), gpuCount)
			}
		} else if limBytes < neededHeadroom {
			tight = true
			detail = fmt.Sprintf("container %q sets tight resources.limits.memory=%s (< %.1f GiB recommended for %d GPU(s))",
				ctr.Name, limMem.String(), float64(neededHeadroom)/float64(giB), gpuCount)
		}
		if tight {
			msg := detail + "; Hibernaut dynamically relaxes cgroup v2 memory.max during terminal GPU evacuation when HIBERNAUT_RELAX_MEMCG_ON_EVACUATE=true without modifying Pod QoS"
			return true, msg
		}
	}
	return false, ""
}

func perfFeatureAnnotationKeys() []string {
	return []string{
		annSnapshotBucket,
		annUseLocalBucket,
		annPrestageOnSchedule,
		annLiveChunkTailing,
		annCriuAutoDedup,
		annCuInterposeCarriersForAll,
		workload.AnnotationRelaxMemcgOnEvacuate,
	}
}

func extractTrackingMetadata(labels, annotations map[string]string) (map[string]string, map[string]string) {
	keptLabels := make(map[string]string)
	for _, k := range []string{
		workload.LabelKueueQueueName,
		workload.LabelKueuePrebuiltWorkload,
		workload.LabelKueueMultiKueueOrigin,
		workload.LabelKueuePodGroupName,
		workload.LabelKueuePodGroupTotalCount,
		workload.LabelKueuePodGroupPodIndex,
		workload.LabelReplicaIndex,
		workload.LabelCrossCluster,
	} {
		if v := strings.TrimSpace(labels[k]); v != "" {
			keptLabels[k] = v
		}
	}
	keptAnns := make(map[string]string)
	annKeys := append([]string{
		workload.AnnotationCrossCluster,
		workload.AnnotationWorkloadKey,
		workload.AnnotationPurgeOnDelete,
		workload.AnnotationStockoutEvict,
		workload.AnnotationAllowStatefulSet,
		workload.AnnotationMaxFallbackSnapshots,
		workload.AnnotationMaxSnapshotAge,
		workload.AnnotationReplicaIndex,
		workload.AnnotationOrphanGracePeriod,
		annIndependentTasks,
		workload.LabelKueueQueueName,
		workload.LabelKueuePrebuiltWorkload,
		workload.LabelKueueMultiKueueOrigin,
		workload.LabelKueuePodGroupName,
		workload.LabelKueuePodGroupTotalCount,
		workload.LabelKueuePodGroupPodIndex,
	}, perfFeatureAnnotationKeys()...)
	for _, k := range annKeys {
		if v := strings.TrimSpace(annotations[k]); v != "" {
			keptAnns[k] = v
		}
	}
	return keptLabels, keptAnns
}

func isUnstructuredConditionTrue(obj *unstructured.Unstructured, condType string) bool {
	conds, _, _ := unstructured.NestedSlice(obj.Object, "status", "conditions")
	for _, raw := range conds {
		cm, ok := raw.(map[string]interface{})
		if !ok {
			continue
		}
		t, _ := cm["type"].(string)
		s, _ := cm["status"].(string)
		if t == condType && s == "True" {
			return true
		}
	}
	return false
}
