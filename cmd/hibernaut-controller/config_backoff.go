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
	"math"
	"os"
	"slices"
	"strconv"
	"strings"
	"time"

	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/labels"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"k8s.io/apimachinery/pkg/types"

	"github.com/gke-labs/hibernaut/pkg/events"
	"github.com/gke-labs/hibernaut/pkg/gang"
	"github.com/gke-labs/hibernaut/pkg/gcsstore"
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
		if kwSt := c.kueueWorkloadCRDState(); kwSt == optionalCRDStateUnsynced || kwSt == optionalCRDStateForbidden {
			return nil
		}
	}
	// Never fall back to a live Kueue Workload LIST on standby replicas or once
	// controller informers are active; bare unit tests without informers retain the fallback.
	if c.isStandby() || c.informerGen.Load() > 0 || c.listersReady() {
		return nil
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

func (c *Controller) readyKueueEvictionIndex() *kueueEvictionIndex {
	if c == nil || !c.listersReady() || !c.kueueEvictionIdxReady.Load() {
		return nil
	}
	c.informersMu.RLock()
	synced := c.kueueWorkloadInformerSynced
	evIdx := c.kueueEvictionIdx
	c.informersMu.RUnlock()
	if evIdx != nil && synced != nil && synced() {
		return evIdx
	}
	return nil
}

// kueueWorkloadMatcherForPass returns the synced incremental Kueue index when
// ready, or builds a single per-pass index from listKueueWorkloadsReadOnly so
// collectDesiredMigrations never repeats namespace scans or live LISTs.
func (c *Controller) kueueWorkloadMatcherForPass(ctx context.Context) (*kueueEvictionIndex, bool) {
	if evIdx := c.readyKueueEvictionIndex(); evIdx != nil {
		return evIdx, evIdx.EvictedWorkloadCount() > 0
	}
	items := c.listKueueWorkloadsReadOnly(ctx, "")
	if len(items) == 0 {
		return nil, false
	}
	hasEvicted := false
	for _, wl := range items {
		if ev, _ := extractKueueWorkloadEvictionInfo(wl); ev {
			hasEvicted = true
			break
		}
	}
	if !hasEvicted {
		return nil, false
	}
	tmp := &kueueEvictionIndex{}
	for _, wl := range items {
		tmp.Upsert(wl)
	}
	return tmp, tmp.EvictedWorkloadCount() > 0
}

// matchKueueWorkloads is the unified indexed tri-state Kueue Workload selector
// used across desired migrations, root eviction, escalation, stockout,
// deactivation, and snapshot retention.
func (c *Controller) matchKueueWorkloads(ctx context.Context, dm desiredMigration) kueueMatchResult {
	if c == nil {
		return kueueMatchResult{state: kueueMatchStateNone}
	}
	if evIdx := c.readyKueueEvictionIndex(); evIdx != nil {
		child := evIdx.Match(dm)
		if parentDM, ok := kueueParentMatchView(dm); ok {
			return combineKueueMatchResults(child, evIdx.Match(parentDM))
		}
		return child
	}
	if c.listersReady() {
		c.informersMu.RLock()
		lister := c.kueueWorkloadLister
		synced := c.kueueWorkloadInformerSynced
		c.informersMu.RUnlock()
		if lister != nil && synced != nil && synced() {
			raw, err := lister.ByNamespace(dm.Namespace).List(labels.Everything())
			if err != nil {
				return kueueMatchResult{state: kueueMatchStateUnavailable}
			}
			items := make([]*unstructured.Unstructured, 0, len(raw))
			for _, o := range raw {
				if u, ok := o.(*unstructured.Unstructured); ok && u != nil {
					items = append(items, u)
				}
			}
			return selectMatchingKueueWorkloadsWithParent(items, dm)
		}
		if kwSt := c.kueueWorkloadCRDState(); kwSt == optionalCRDStateUnsynced || kwSt == optionalCRDStateForbidden {
			return kueueMatchResult{state: kueueMatchStateUnavailable}
		}
		return kueueMatchResult{state: kueueMatchStateNone}
	}
	if c.isStandby() || c.informerGen.Load() > 0 {
		return kueueMatchResult{state: kueueMatchStateUnavailable}
	}
	if c.dynClient == nil && c.webhookDynamicClient() == nil {
		return kueueMatchResult{state: kueueMatchStateNone}
	}
	return selectMatchingKueueWorkloadsWithParent(c.listKueueWorkloadsReadOnly(ctx, dm.Namespace), dm)
}

func (c *Controller) listKueueEvictions(ctx context.Context) map[string]kueueEvictionInfo {
	if evIdx := c.readyKueueEvictionIndex(); evIdx != nil {
		return evIdx.Snapshot()
	}
	res := make(map[string]kueueEvictionInfo)
	items := c.listKueueWorkloadsReadOnly(ctx, "")
	for _, wl := range items {
		evicted, info, keys := extractKueueWorkloadEviction(wl)
		if !evicted {
			continue
		}
		for _, k := range keys {
			res[k] = info
		}
	}
	return res
}

func (c *Controller) listKueueWorkloadOwnerUIDCounts(ctx context.Context) map[string]int {
	if c != nil && c.listersReady() && c.kueueEvictionIdxReady.Load() {
		c.informersMu.RLock()
		synced := c.kueueWorkloadInformerSynced
		evIdx := c.kueueEvictionIdx
		c.informersMu.RUnlock()
		if evIdx != nil && synced != nil && synced() {
			return evIdx.OwnerUIDCountsSnapshot()
		}
	}
	items := c.listKueueWorkloadsReadOnly(ctx, "")
	if len(items) == 0 {
		return nil
	}
	counts := make(map[string]int, len(items))
	for _, wl := range items {
		for _, uk := range extractKueueWorkloadOwnerUIDKeys(wl) {
			counts[uk]++
		}
	}
	return counts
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
	d, _ := c.effectiveOrphanSweepTimeoutWithExplicit()
	return d
}

func (c *Controller) effectiveOrphanSweepTimeoutWithExplicit() (time.Duration, bool) {
	if c != nil && c.orphanSweepTimeout > 0 {
		return c.orphanSweepTimeout, true
	}
	if raw := strings.TrimSpace(os.Getenv("HIBERNAUT_ORPHAN_SWEEP_TIMEOUT")); raw != "" {
		if d, err := time.ParseDuration(raw); err == nil && d > 0 {
			return d, true
		}
	}
	return defaultOrphanSweepTimeout, false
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

const workloadStateSyncRetryDelay = 5 * time.Second

func (c *Controller) withinDeploymentRSWaitWindow(migKey string, ownerUID types.UID, now time.Time) bool {
	if c == nil || migKey == "" {
		return false
	}
	c.hydrationBackoffMu.Lock()
	defer c.hydrationBackoffMu.Unlock()
	if c.deployRSWaitSince == nil {
		c.deployRSWaitSince = make(map[string]deployRSWaitEntry)
	}
	entry, ok := c.deployRSWaitSince[migKey]
	if !ok || (ownerUID != "" && entry.ownerUID != "" && entry.ownerUID != ownerUID) {
		c.deployRSWaitSince[migKey] = deployRSWaitEntry{
			firstSeen: now,
			ownerUID:  ownerUID,
		}
		return true
	}
	return now.Sub(entry.firstSeen) < deploymentHydrationRSWaitWindow
}

func (c *Controller) clearDeployRSWait(migKey string) {
	if c == nil || migKey == "" {
		return
	}
	c.hydrationBackoffMu.Lock()
	delete(c.deployRSWaitSince, migKey)
	c.hydrationBackoffMu.Unlock()
}

type pendingSnapshotCommit struct {
	uid        types.UID
	snapshotID string
}

type suppressedStateSlotEntry struct {
	uid           types.UID
	hydratedEpoch uint64
	slotSig       string
	chargeSig     string
	minEpoch      uint64
}

func (c *Controller) recordSuppressedStateSlot(migKey string, uid types.UID, hydratedEpoch uint64, slotSig string, minEpoch uint64) {
	c.recordSuppressedStateSlotWithCharge(migKey, uid, hydratedEpoch, slotSig, "", minEpoch)
}

func (c *Controller) recordSuppressedStateSlotWithCharge(migKey string, uid types.UID, hydratedEpoch uint64, slotSig, chargeSig string, minEpoch uint64) {
	if c == nil || migKey == "" || slotSig == "" {
		return
	}
	c.hydrationBackoffMu.Lock()
	if c.suppressedStateSlot == nil {
		c.suppressedStateSlot = make(map[string]suppressedStateSlotEntry)
	}
	c.suppressedStateSlot[migKey] = suppressedStateSlotEntry{
		uid:           uid,
		hydratedEpoch: hydratedEpoch,
		slotSig:       slotSig,
		chargeSig:     chargeSig,
		minEpoch:      minEpoch,
	}
	c.hydrationBackoffMu.Unlock()
}

func (c *Controller) matchSuppressedStateSlot(migKey string, uid types.UID, hydratedEpoch uint64, slotSig string, curEpoch uint64) bool {
	return c.matchSuppressedStateSlotWithCharge(migKey, uid, hydratedEpoch, slotSig, "", false, curEpoch)
}

func (c *Controller) matchSuppressedStateSlotWithCharge(migKey string, uid types.UID, hydratedEpoch uint64, slotSig, chargeSig string, phaseGated bool, curEpoch uint64) bool {
	if c == nil || migKey == "" || (slotSig == "" && (!phaseGated || chargeSig == "")) {
		return false
	}
	c.hydrationBackoffMu.Lock()
	defer c.hydrationBackoffMu.Unlock()
	entry, ok := c.suppressedStateSlot[migKey]
	if !ok {
		return false
	}
	sigMatch := (slotSig != "" && entry.slotSig == slotSig) ||
		(phaseGated && entry.chargeSig != "" && entry.chargeSig == chargeSig)
	if entry.uid == uid && entry.hydratedEpoch == hydratedEpoch && sigMatch && curEpoch >= entry.minEpoch {
		return true
	}
	delete(c.suppressedStateSlot, migKey)
	return false
}

func (c *Controller) clearSuppressedStateSlot(migKey string) {
	if c == nil || migKey == "" {
		return
	}
	c.hydrationBackoffMu.Lock()
	delete(c.suppressedStateSlot, migKey)
	c.hydrationBackoffMu.Unlock()
}

type pendingPreTransitionEntry struct {
	uid           types.UID
	hydratedEpoch uint64
	chargeSig     string
	ts            time.Time
}

func (e pendingPreTransitionEntry) equal(other pendingPreTransitionEntry) bool {
	return e.uid == other.uid &&
		e.hydratedEpoch == other.hydratedEpoch &&
		e.chargeSig == other.chargeSig &&
		e.ts.Equal(other.ts)
}

func (c *Controller) recordPendingPreTransition(migKey string, uid types.UID, hydratedEpoch uint64, chargeSig string, ts time.Time) time.Time {
	if c == nil || migKey == "" || chargeSig == "" || ts.IsZero() {
		return ts
	}
	ts = ts.UTC()
	c.hydrationBackoffMu.Lock()
	defer c.hydrationBackoffMu.Unlock()
	if c.pendingPreTransition == nil {
		c.pendingPreTransition = make(map[string]pendingPreTransitionEntry)
	}
	if prev, ok := c.pendingPreTransition[migKey]; ok &&
		prev.uid == uid && prev.hydratedEpoch == hydratedEpoch && prev.chargeSig == chargeSig &&
		!prev.ts.IsZero() && prev.ts.Before(ts) {
		return prev.ts
	}
	c.pendingPreTransition[migKey] = pendingPreTransitionEntry{
		uid:           uid,
		hydratedEpoch: hydratedEpoch,
		chargeSig:     chargeSig,
		ts:            ts,
	}
	return ts
}

func (c *Controller) matchPendingPreTransition(migKey string, uid types.UID, hydratedEpoch uint64, chargeSig string) (time.Time, bool) {
	if c == nil || migKey == "" || chargeSig == "" {
		return time.Time{}, false
	}
	c.hydrationBackoffMu.Lock()
	defer c.hydrationBackoffMu.Unlock()
	entry, ok := c.pendingPreTransition[migKey]
	if !ok {
		return time.Time{}, false
	}
	if entry.uid == uid && entry.hydratedEpoch == hydratedEpoch && entry.chargeSig == chargeSig {
		return entry.ts, true
	}
	delete(c.pendingPreTransition, migKey)
	return time.Time{}, false
}

func (c *Controller) clearPendingPreTransition(migKey string) {
	if c == nil || migKey == "" {
		return
	}
	c.hydrationBackoffMu.Lock()
	delete(c.pendingPreTransition, migKey)
	c.hydrationBackoffMu.Unlock()
}

func (c *Controller) clearPendingPreTransitionForUID(migKey string, uid types.UID) {
	if c == nil || migKey == "" {
		return
	}
	c.hydrationBackoffMu.Lock()
	if entry, ok := c.pendingPreTransition[migKey]; ok && entry.uid == uid {
		delete(c.pendingPreTransition, migKey)
	}
	c.hydrationBackoffMu.Unlock()
}

func (c *Controller) clearPendingPreTransitionIfMatch(migKey string, uid types.UID, hydratedEpoch uint64, chargeSig string) {
	if c == nil || migKey == "" {
		return
	}
	c.hydrationBackoffMu.Lock()
	if entry, ok := c.pendingPreTransition[migKey]; ok &&
		entry.uid == uid && entry.hydratedEpoch == hydratedEpoch && entry.chargeSig == chargeSig {
		delete(c.pendingPreTransition, migKey)
	}
	c.hydrationBackoffMu.Unlock()
}

func (c *Controller) snapshotSuppressionEntries(migKey string) (suppressedStateSlotEntry, bool, pendingPreTransitionEntry, bool) {
	if c == nil || migKey == "" {
		return suppressedStateSlotEntry{}, false, pendingPreTransitionEntry{}, false
	}
	c.hydrationBackoffMu.Lock()
	supp, hasSupp := c.suppressedStateSlot[migKey]
	pre, hasPre := c.pendingPreTransition[migKey]
	c.hydrationBackoffMu.Unlock()
	return supp, hasSupp, pre, hasPre
}

func (c *Controller) clearSuppressionEntriesIfUnchanged(
	migKey string,
	supp suppressedStateSlotEntry, hasSupp bool,
	pre pendingPreTransitionEntry, hasPre bool,
) {
	if c == nil || migKey == "" || (!hasSupp && !hasPre) {
		return
	}
	c.hydrationBackoffMu.Lock()
	if hasSupp {
		if cur, ok := c.suppressedStateSlot[migKey]; ok && cur == supp {
			delete(c.suppressedStateSlot, migKey)
		}
	}
	if hasPre {
		if cur, ok := c.pendingPreTransition[migKey]; ok && cur.equal(pre) {
			delete(c.pendingPreTransition, migKey)
		}
	}
	c.hydrationBackoffMu.Unlock()
}

func (c *Controller) markWorkloadStateNewSnapshotCommit(migKey string, uid types.UID, snapID string) {
	snapID = strings.TrimSpace(snapID)
	if c == nil || migKey == "" || snapID == "" {
		return
	}
	c.hydrationBackoffMu.Lock()
	if c.pendingNewSnapshotCommit == nil {
		c.pendingNewSnapshotCommit = make(map[string]pendingSnapshotCommit)
	}
	c.pendingNewSnapshotCommit[migKey] = pendingSnapshotCommit{uid: uid, snapshotID: snapID}
	delete(c.suppressedStateSlot, migKey)
	delete(c.pendingPreTransition, migKey)
	c.hydrationBackoffMu.Unlock()
}

func (c *Controller) getPendingNewSnapshotCommit(migKey string) (pendingSnapshotCommit, bool) {
	if c == nil || migKey == "" {
		return pendingSnapshotCommit{}, false
	}
	c.hydrationBackoffMu.Lock()
	entry, ok := c.pendingNewSnapshotCommit[migKey]
	c.hydrationBackoffMu.Unlock()
	return entry, ok
}

func (c *Controller) clearPendingNewSnapshotCommit(migKey string, uid types.UID, snapID string) {
	if c == nil || migKey == "" {
		return
	}
	snapID = strings.TrimSpace(snapID)
	c.hydrationBackoffMu.Lock()
	if entry, ok := c.pendingNewSnapshotCommit[migKey]; ok && entry.uid == uid && entry.snapshotID == snapID {
		delete(c.pendingNewSnapshotCommit, migKey)
	}
	c.hydrationBackoffMu.Unlock()
}

// clearContradictedPendingNewSnapshotCommit compare-deletes the exact pre-GET
// pending commit for uid unless it still matches liveInProg.
func (c *Controller) clearContradictedPendingNewSnapshotCommit(migKey string, uid types.UID, preEntry pendingSnapshotCommit, hadPreEntry bool, liveInProg string) {
	if !hadPreEntry || preEntry.uid != uid {
		return
	}
	if inProg := strings.TrimSpace(liveInProg); inProg != "" && preEntry.snapshotID == inProg {
		return
	}
	c.clearPendingNewSnapshotCommit(migKey, preEntry.uid, preEntry.snapshotID)
}

func (c *Controller) markWorkloadStateSyncRetry(migKey string, now time.Time) {
	if c == nil || migKey == "" {
		return
	}
	c.hydrationBackoffMu.Lock()
	if c.stateSyncRetryAt == nil {
		c.stateSyncRetryAt = make(map[string]time.Time)
	}
	c.stateSyncRetryAt[migKey] = now.Add(workloadStateSyncRetryDelay)
	c.hydrationBackoffMu.Unlock()
}

func (c *Controller) clearWorkloadStateSyncRetry(migKey string) {
	if c == nil || migKey == "" {
		return
	}
	c.hydrationBackoffMu.Lock()
	delete(c.stateSyncRetryAt, migKey)
	c.hydrationBackoffMu.Unlock()
}

func (c *Controller) clearWorkloadStateSyncRetryIfNoPendingCommit(migKey string, uid types.UID) {
	c.settleWorkloadStateSyncRetryOnSkip(migKey, uid, "", time.Time{})
}

func (c *Controller) settleWorkloadStateSyncRetryOnSkip(migKey string, uid types.UID, liveInProg string, now time.Time) {
	if c == nil || migKey == "" {
		return
	}
	liveInProg = strings.TrimSpace(liveInProg)
	c.hydrationBackoffMu.Lock()
	if entry, ok := c.pendingNewSnapshotCommit[migKey]; !ok || (uid != "" && entry.uid != uid) {
		delete(c.stateSyncRetryAt, migKey)
	} else if liveInProg != "" && entry.uid == uid && entry.snapshotID == liveInProg {
		if retryAt, hasRetry := c.stateSyncRetryAt[migKey]; hasRetry && !now.Before(retryAt) {
			c.stateSyncRetryAt[migKey] = now.Add(workloadStateSyncRetryDelay)
		}
	}
	c.hydrationBackoffMu.Unlock()
}

func (c *Controller) workloadStateSyncRetryState(migKey string, now time.Time) (pending bool, due bool) {
	if c == nil || migKey == "" {
		return false, false
	}
	c.hydrationBackoffMu.Lock()
	retryAt, ok := c.stateSyncRetryAt[migKey]
	c.hydrationBackoffMu.Unlock()
	if !ok {
		return false, false
	}
	return true, !now.Before(retryAt)
}

const (
	maxPruneHydrationLiveGets   = 32
	pruneHydrationLiveGetBudget = 3 * time.Second
)

func (c *Controller) pruneHydrationBackoff(active map[string]bool) {
	c.pruneHydrationBackoffWithContext(context.Background(), active)
}

func (c *Controller) pruneHydrationBackoffWithContext(ctx context.Context, active map[string]bool) {
	if c == nil {
		return
	}
	if ctx == nil {
		ctx = context.Background()
	}
	var (
		retryCands    map[string]time.Time
		commitCands   map[string]pendingSnapshotCommit
		suppCands     map[string]suppressedStateSlotEntry
		preTransCands map[string]pendingPreTransitionEntry
		keySet        map[string]struct{}
	)
	addKey := func(k string) {
		if keySet == nil {
			keySet = make(map[string]struct{})
		}
		keySet[k] = struct{}{}
	}
	// Keep hydrationBackoffMu as a leaf lock: snapshot inactive state-sync
	// entries here, inspect cache/API unlocked, then relock and delete only
	// entries that have not changed.
	c.hydrationBackoffMu.Lock()
	for k := range c.hydrationBackoff {
		if !active[k] {
			delete(c.hydrationBackoff, k)
		}
	}
	for k := range c.deployRSWaitSince {
		if !active[k] {
			delete(c.deployRSWaitSince, k)
		}
	}
	for k, v := range c.stateSyncRetryAt {
		if !active[k] {
			if retryCands == nil {
				retryCands = make(map[string]time.Time)
			}
			retryCands[k] = v
			addKey(k)
		}
	}
	for k, v := range c.pendingNewSnapshotCommit {
		if !active[k] {
			if commitCands == nil {
				commitCands = make(map[string]pendingSnapshotCommit)
			}
			commitCands[k] = v
			addKey(k)
		}
	}
	for k, v := range c.suppressedStateSlot {
		if !active[k] {
			if suppCands == nil {
				suppCands = make(map[string]suppressedStateSlotEntry)
			}
			suppCands[k] = v
			addKey(k)
		}
	}
	for k, v := range c.pendingPreTransition {
		if !active[k] {
			if preTransCands == nil {
				preTransCands = make(map[string]pendingPreTransitionEntry)
			}
			preTransCands[k] = v
			addKey(k)
		}
	}
	c.hydrationBackoffMu.Unlock()
	if len(keySet) == 0 {
		return
	}

	keys := make([]string, 0, len(keySet))
	for k := range keySet {
		keys = append(keys, k)
	}
	slices.Sort(keys)

	type crPresence struct {
		known  bool
		exists bool
		uid    types.UID
	}
	states := make(map[string]crPresence, len(keys))
	hasDyn := !isNilDynamicClient(c.dynClient)
	liveGets := 0
	for _, k := range keys {
		ns, name, ok := strings.Cut(k, "/")
		if !ok || ns == "" || name == "" {
			states[k] = crPresence{known: true}
			continue
		}
		if cached, cachedOK := c.getCachedHibernautReadOnly(ns, name); cachedOK {
			if cached == nil {
				states[k] = crPresence{known: true}
			} else {
				states[k] = crPresence{known: true, exists: true, uid: cached.GetUID()}
			}
			continue
		}
		if c.informerGen.Load() > 0 {
			continue
		}
		if !hasDyn {
			states[k] = crPresence{known: true}
			continue
		}
		if ctx.Err() != nil || liveGets >= maxPruneHydrationLiveGets {
			continue
		}
		liveGets++
		getCtx, cancel := context.WithTimeout(ctx, pruneHydrationLiveGetBudget)
		fetched, gErr := c.dynClient.Resource(hibernautGVR).Namespace(ns).Get(getCtx, name, metav1.GetOptions{})
		cancel()
		if apierrors.IsNotFound(gErr) {
			states[k] = crPresence{known: true}
		} else if gErr == nil && fetched != nil {
			states[k] = crPresence{known: true, exists: true, uid: fetched.GetUID()}
		}
	}

	c.hydrationBackoffMu.Lock()
	for k, snap := range retryCands {
		if st := states[k]; st.known && !st.exists {
			if cur, ok := c.stateSyncRetryAt[k]; ok && cur.Equal(snap) {
				delete(c.stateSyncRetryAt, k)
			}
		}
	}
	for k, snap := range commitCands {
		if st := states[k]; st.known && (!st.exists || st.uid != snap.uid) {
			if cur, ok := c.pendingNewSnapshotCommit[k]; ok && cur == snap {
				delete(c.pendingNewSnapshotCommit, k)
			}
		}
	}
	for k, snap := range suppCands {
		if st := states[k]; st.known && (!st.exists || st.uid != snap.uid) {
			if cur, ok := c.suppressedStateSlot[k]; ok && cur == snap {
				delete(c.suppressedStateSlot, k)
			}
		}
	}
	for k, snap := range preTransCands {
		if st := states[k]; st.known && (!st.exists || st.uid != snap.uid) {
			if cur, ok := c.pendingPreTransition[k]; ok && cur.equal(snap) {
				delete(c.pendingPreTransition, k)
			}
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

const (
	gcPinDeferFastRetries    = 3
	gcPinDeferInitialBackoff = 2 * time.Second
	gcPinDeferMaxBackoff     = 30 * time.Second
)

type gcPinDeferEntry struct {
	deferrals int
	nextRetry time.Time
}

func (c *Controller) shouldBackoffGCPinDefer(uidKey string, now time.Time) bool {
	if c == nil || uidKey == "" {
		return false
	}
	c.gcRetryMu.Lock()
	defer c.gcRetryMu.Unlock()
	entry, ok := c.gcPinDeferBackoff[uidKey]
	return ok && !entry.nextRetry.IsZero() && now.Before(entry.nextRetry)
}

// recordGCPinDefer tracks consecutive active gang-pin deferrals for a completed Hibernaut CR
// separately from gcRetryBackoff (never advancing gcFirstFailedAt). The first 3 deferrals
// retry immediately on the next reconcile pass; subsequent deferrals back off from 2s to 30s.
func (c *Controller) recordGCPinDefer(uidKey string, now time.Time) time.Duration {
	if c == nil || uidKey == "" {
		return 0
	}
	c.gcRetryMu.Lock()
	defer c.gcRetryMu.Unlock()
	if c.gcPinDeferBackoff == nil {
		c.gcPinDeferBackoff = make(map[string]gcPinDeferEntry)
	}
	count := c.gcPinDeferBackoff[uidKey].deferrals + 1
	var delay time.Duration
	var nextRetry time.Time
	if count > gcPinDeferFastRetries {
		delay = gcPinDeferInitialBackoff
		for step := gcPinDeferFastRetries + 1; step < count && delay < gcPinDeferMaxBackoff; step++ {
			delay = min(delay*2, gcPinDeferMaxBackoff)
		}
		nextRetry = now.Add(delay)
	}
	c.gcPinDeferBackoff[uidKey] = gcPinDeferEntry{
		deferrals: count,
		nextRetry: nextRetry,
	}
	return delay
}

func (c *Controller) clearAllGCPinDeferBackoff() {
	if c == nil {
		return
	}
	c.gcRetryMu.Lock()
	clear(c.gcPinDeferBackoff)
	c.gcRetryMu.Unlock()
}

func (c *Controller) clearGCRetryBackoff(uidKey string) {
	if c == nil || uidKey == "" {
		return
	}
	c.gcRetryMu.Lock()
	delete(c.gcRetryBackoff, uidKey)
	delete(c.gcPinDeferBackoff, uidKey)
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
	for k := range c.gcPinDeferBackoff {
		if !liveUIDs[k] {
			delete(c.gcPinDeferBackoff, k)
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

func (c *Controller) effectiveBucketsByZone() map[string]string {
	if c != nil && len(c.bucketsByZone) > 0 {
		return c.bucketsByZone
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

func (c *Controller) effectiveBucketsByQueue() map[string]string {
	if c != nil {
		if gcs := c.currentGCSClient(); gcs != nil && gcs.IsS3() {
			return nil
		}
		if len(c.bucketsByQueue) > 0 {
			return c.bucketsByQueue
		}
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

func (c *Controller) effectiveRetiredBuckets() []string {
	if c != nil && len(c.retiredBuckets) > 0 {
		return c.retiredBuckets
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

// primaryAndLocalBucketList returns the effective state bucket and regional localBucket
// owned by this cluster (excluding bucketsByZone and retiredBuckets). Used as the legacy
// fallback when a CR record lacks a recorded snapshot bucket field.
func (c *Controller) primaryAndLocalBucketList() []string {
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

// workloadStateOwnedBucketList returns the owned buckets that may hold WorkloadState
// (state.json) files: {primary, local} U retiredBuckets. Zonal buckets in bucketsByZone
// hold snapshot chunks only (SaveWorkloadState writes to primary), avoiding synchronous
// completion-GC fan-out across all zonal buckets.
func (c *Controller) workloadStateOwnedBucketList() []string {
	out := c.primaryAndLocalBucketList()
	seen := make(map[string]bool, len(out))
	for _, b := range out {
		seen[b] = true
	}
	for _, b := range c.retiredBucketList() {
		if !seen[b] {
			seen[b] = true
			out = append(out, b)
		}
	}
	return out
}

// writableBucketList returns the deduplicated writable upload bucket set W:
// {effective state bucket, regional localBucket} U values(gcs.bucketsByZone) U values(gcs.bucketsByQueue).
// Retired buckets and peer allowedBuckets are never writable upload targets.
func (c *Controller) writableBucketList() []string {
	out := c.primaryAndLocalBucketList()
	seen := make(map[string]bool, len(out))
	for _, b := range out {
		seen[b] = true
	}
	for _, b := range gcsstore.SortedBucketsByZoneValues(c.effectiveBucketsByZone()) {
		if b != "" && !seen[b] {
			seen[b] = true
			out = append(out, b)
		}
	}
	for _, b := range gcsstore.SortedBucketMapValues(c.effectiveBucketsByQueue()) {
		if b != "" && !seen[b] {
			seen[b] = true
			out = append(out, b)
		}
	}
	return out
}

func (c *Controller) writableBuckets() map[string]bool {
	list := c.writableBucketList()
	out := make(map[string]bool, len(list))
	for _, b := range list {
		out[b] = true
	}
	return out
}

func (c *Controller) isWritableBucket(bucket string) bool {
	bucket = strings.TrimSpace(bucket)
	if bucket == "" {
		return false
	}
	return c.writableBuckets()[bucket]
}

// retiredBucketList returns deduplicated draining buckets in O \ W configured via
// gcs.retiredBuckets (GCS_RETIRED_BUCKETS).
func (c *Controller) retiredBucketList() []string {
	writable := c.writableBuckets()
	var out []string
	seen := make(map[string]bool)
	for _, raw := range c.effectiveRetiredBuckets() {
		b := strings.TrimSpace(raw)
		if b != "" && !writable[b] && !seen[b] {
			seen[b] = true
			out = append(out, b)
		}
	}
	return out
}

func (c *Controller) isRetiredBucket(bucket string) bool {
	bucket = strings.TrimSpace(bucket)
	if bucket == "" {
		return false
	}
	return slices.Contains(c.retiredBucketList(), bucket)
}

// ownedBucketList returns the deduplicated storage buckets owned by this cluster
// (O = W U gcs.retiredBuckets). Peer buckets listed only in GCS_ALLOWED_BUCKETS /
// S3_ALLOWED_BUCKETS are read-only MultiKueue restore sources and are never included.
func (c *Controller) ownedBucketList() []string {
	out := c.writableBucketList()
	seen := make(map[string]bool, len(out))
	for _, b := range out {
		seen[b] = true
	}
	for _, b := range c.retiredBucketList() {
		if !seen[b] {
			seen[b] = true
			out = append(out, b)
		}
	}
	return out
}

func (c *Controller) ownedBuckets() map[string]bool {
	list := c.ownedBucketList()
	out := make(map[string]bool, len(list))
	for _, b := range list {
		out[b] = true
	}
	return out
}

func (c *Controller) isOwnedBucket(bucket string) bool {
	bucket = strings.TrimSpace(bucket)
	if bucket == "" {
		return false
	}
	return c.ownedBuckets()[bucket]
}

// peerAllowedBucketList returns deduplicated read-only peer restore buckets configured via
// GCS_ALLOWED_BUCKETS / S3_ALLOWED_BUCKETS excluding buckets already owned by this cluster.
func (c *Controller) peerAllowedBucketList() []string {
	owned := c.ownedBuckets()
	var out []string
	seen := make(map[string]bool)
	addPeer := func(raw string) {
		for _, item := range strings.Split(raw, ",") {
			b := strings.TrimSpace(item)
			if b != "" && !owned[b] && !seen[b] {
				seen[b] = true
				out = append(out, b)
			}
		}
	}
	addPeer(os.Getenv("GCS_ALLOWED_BUCKETS"))
	addPeer(os.Getenv("S3_ALLOWED_BUCKETS"))
	return out
}

// allowedBuckets returns the full read-allowed restore bucket set (owned buckets union
// read-only peer buckets from GCS_ALLOWED_BUCKETS / S3_ALLOWED_BUCKETS), preserving the
// owned <= allowed subset invariant by construction.
func (c *Controller) allowedBuckets() map[string]bool {
	out := c.ownedBuckets()
	for _, peer := range c.peerAllowedBucketList() {
		out[peer] = true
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

func (c *Controller) effectiveHostFaultNodeAvoidTTL() time.Duration {
	if c != nil && c.hostFaultNodeAvoidTTL > 0 {
		return workload.ClampHostFaultNodeAvoidTTL(c.hostFaultNodeAvoidTTL)
	}
	return workload.DefaultHostFaultNodeAvoidTTL
}

func (c *Controller) sanitizeTrackingAnnotations(anns map[string]string) map[string]string {
	if len(anns) == 0 {
		return anns
	}
	delete(anns, annAuthorizedGC)
	delete(anns, annRecordedGCSnapshots)
	delete(anns, annOwnerUID)
	delete(anns, annExpiredSnapshotID)
	delete(anns, workload.AnnotationSourceMachineFamily)
	if bkt, exists := anns[annSnapshotBucket]; exists {
		c.log.Info("Stripping user-supplied hibernaut.gke.io/snapshot-bucket from workload tracking metadata", "bucket", bkt)
		delete(anns, annSnapshotBucket)
	}
	if bkt, exists := anns[workload.AnnotationUploadBucket]; exists {
		c.log.Info("Stripping hibernaut.gke.io/upload-bucket from workload tracking metadata", "bucket", bkt)
		delete(anns, workload.AnnotationUploadBucket)
	}
	if c != nil && !c.multiNodeConfigured() {
		delete(anns, gang.AnnMultiNode)
	}
	return anns
}

// sanitizeIncomingPodAnnotationsOnCreate strips all hibernaut.gke.io/* and privileged
// nvidia.com/snapshot-* / nvidia.com/restore-* annotations on Pod CREATE except the
// explicit allowlist of safe user-configurable policy knobs. User-supplied
// hibernaut.gke.io/snapshot-bucket is always stripped on Pod CREATE so unowned third-bucket
// writes cannot bypass orphan garbage collection; replacement Pods receive controller-stamped
// restore bucket routing directly from verified Hibernaut status.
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
			workload.AnnotationHibernateOnScaleZero,
			annIndependentTasks,
			annUseLocalBucket,
			annPrestageOnSchedule,
			annLiveChunkTailing,
			annCriuAutoDedup,
			annCuInterposeCarriersForAll:
			out[k] = v
		case annSnapshotBucket:
			c.log.Info("Stripping user-supplied hibernaut.gke.io/snapshot-bucket on Pod CREATE", "bucket", strings.TrimSpace(v))
		default:
			if c.multiNodeConfigured() && gang.IsUserGangAnnotation(k) {
				out[k] = v
				continue
			}
			c.log.Info("Stripping privileged or internal hibernaut.gke.io annotation on Pod CREATE", "annotation", k)
		}
	}
	if len(out) == 0 {
		return nil
	}
	return out
}

func (c *Controller) startAsyncDeleteWorkers(ctx context.Context, workers int) {
	c.startAsyncDeleteWorkersWithQueue(ctx, workers, defaultAsyncDeleteQueueSize)
}

func (c *Controller) startAsyncDeleteWorkersWithQueue(ctx context.Context, workers, queueSize int) {
	if c == nil || workers <= 0 {
		return
	}
	if queueSize <= 0 {
		queueSize = defaultAsyncDeleteQueueSize
	}
	if ctx == nil {
		ctx = context.Background()
	}
	c.asyncDeleteMu.Lock()
	if c.asyncDeleteCh != nil {
		c.asyncDeleteMu.Unlock()
		return
	}
	ch := make(chan asyncDeleteTask, queueSize)
	c.asyncDeleteCh = ch
	c.asyncDeleteCtx = ctx
	c.asyncDeleteClosed = false
	if c.asyncDeletePending == nil {
		c.asyncDeletePending = make(map[string]bool)
	}
	c.asyncDeleteWorkerWG.Add(workers)
	c.asyncDeleteMu.Unlock()

	go func() {
		<-ctx.Done()
		c.asyncDeleteMu.Lock()
		if !c.asyncDeleteClosed {
			c.asyncDeleteClosed = true
			close(ch)
		}
		c.stopAsyncDeleteRetryTimersLocked()
		c.asyncDeleteMu.Unlock()
	}()

	for i := 0; i < workers; i++ {
		go func() {
			defer c.asyncDeleteWorkerWG.Done()
			for task := range ch {
				if ctx.Err() != nil {
					c.finishAsyncDeleteTask(task.dedupKey)
					continue
				}
				c.runAsyncDeleteTask(ctx, task)
			}
		}()
	}
}

func (c *Controller) finishAsyncDeleteTask(dedupKey string) {
	c.asyncDeleteMu.Lock()
	delete(c.asyncDeletePending, dedupKey)
	c.asyncDeleteMu.Unlock()
	c.asyncDeleteWG.Done()
}

const asyncDeleteExplicitWaitBudget = 150 * time.Millisecond

func (c *Controller) asyncDeleteQueueCap() int {
	if c == nil {
		return 0
	}
	c.asyncDeleteMu.Lock()
	defer c.asyncDeleteMu.Unlock()
	if c.asyncDeleteCh == nil {
		return 0
	}
	return cap(c.asyncDeleteCh)
}

var asyncDeleteExplicitRetryBackoffs = []time.Duration{
	250 * time.Millisecond,
	1 * time.Second,
	3 * time.Second,
}

type informerRestoreCheckResult uint8

const (
	informerRestoreNotActive informerRestoreCheckResult = iota
	informerRestoreActive
	informerRestoreUnavailable
)

func (c *Controller) isSnapshotActivelyRestoringInInformers(ns, snapID string, now time.Time) (informerRestoreCheckResult, string) {
	if c == nil || snapID == "" {
		return informerRestoreNotActive, ""
	}
	ref, podSynced := c.hasInformerPodRestoringFrom(ns, snapID)
	if ref {
		return informerRestoreActive, "pod-informer"
	}
	if !podSynced {
		return informerRestoreUnavailable, "pod-informer-unsynced"
	}
	c.informersMu.RLock()
	hibLister := c.hibernautLister
	hibSynced := c.hibernautInformerSynced
	c.informersMu.RUnlock()
	if hibLister == nil || hibSynced == nil || !hibSynced() {
		return informerRestoreUnavailable, "hibernaut-informer-unsynced"
	}
	var (
		list []runtime.Object
		err  error
	)
	if ns != "" {
		list, err = hibLister.ByNamespace(ns).List(labels.Everything())
	} else {
		list, err = hibLister.List(labels.Everything())
	}
	if err != nil {
		return informerRestoreUnavailable, fmt.Sprintf("hibernaut-lister-error: %v", err)
	}
	for _, o := range list {
		if u, ok := o.(*unstructured.Unstructured); ok && u != nil && isSnapshotActivelyRestoring(u, snapID, now) {
			return informerRestoreActive, "hibernaut-informer"
		}
	}
	return informerRestoreNotActive, ""
}

func (c *Controller) executeExplicitStatusFirstBucketDelete(ctx context.Context, gcs *gcsstore.Client, bucket, ns, snapID string, expectedLeaderTerm uint64, enforceLeaderTerm bool) {
	if c == nil || gcs == nil || bucket == "" || snapID == "" {
		return
	}
	if !c.isOwnedBucket(bucket) {
		c.log.V(1).Info("Refusing explicit status-first snapshot deletion against non-owned peer bucket",
			"bucket", bucket,
			"namespace", ns,
			"snapshotID", snapID,
		)
		return
	}
	var lastErr error
	for attempt := 0; attempt <= len(asyncDeleteExplicitRetryBackoffs); attempt++ {
		if ctx.Err() != nil || !c.isOwnedBucket(bucket) {
			return
		}
		if enforceLeaderTerm && c.leaderTerm.Load() != expectedLeaderTerm {
			c.log.Info("Aborted explicit status-first snapshot deletion after leadership term changed; leaving tombstone for orphan sweep",
				"bucket", bucket,
				"namespace", ns,
				"snapshotID", snapID,
				"attempt", attempt+1,
				"expectedLeaderTerm", expectedLeaderTerm,
				"currentLeaderTerm", c.leaderTerm.Load(),
			)
			return
		}
		switch restoreState, detail := c.isSnapshotActivelyRestoringInInformers(ns, snapID, c.now()); restoreState {
		case informerRestoreActive:
			c.log.Info("Aborted explicit status-first snapshot deletion because snapshot is actively restoring; leaving tombstone for orphan sweep",
				"bucket", bucket,
				"namespace", ns,
				"snapshotID", snapID,
				"attempt", attempt+1,
				"source", detail,
			)
			return
		case informerRestoreUnavailable:
			c.log.Info("Aborted explicit status-first snapshot deletion: informers unavailable/unsynced; tombstone left",
				"bucket", bucket,
				"namespace", ns,
				"snapshotID", snapID,
				"attempt", attempt+1,
				"reason", detail,
			)
			return
		}
		_, pinned, err := c.deleteSnapshotInNamespaceGuarded(ctx, gcs, bucket, ns, snapID)
		if pinned {
			c.log.Info("Aborted explicit status-first snapshot deletion because snapshot is pinned by active gang state; leaving tombstone for orphan sweep",
				"bucket", bucket,
				"namespace", ns,
				"snapshotID", snapID,
				"attempt", attempt+1,
				"error", err,
			)
			return
		}
		if err == nil {
			return
		}
		lastErr = err
		if ctx.Err() != nil || errors.Is(err, context.Canceled) || errors.Is(err, context.DeadlineExceeded) {
			return
		}
		if attempt == len(asyncDeleteExplicitRetryBackoffs) {
			break
		}
		delay := asyncDeleteExplicitRetryBackoffs[attempt]
		c.log.Info("Transient error during explicit status-first snapshot deletion; retrying",
			"bucket", bucket,
			"namespace", ns,
			"snapshotID", snapID,
			"attempt", attempt+1,
			"maxAttempts", len(asyncDeleteExplicitRetryBackoffs)+1,
			"delay", delay.String(),
			"error", err.Error(),
		)
		timer := time.NewTimer(delay)
		select {
		case <-ctx.Done():
			timer.Stop()
			return
		case <-timer.C:
		}
	}
	c.log.Error(lastErr, "Explicit status-first snapshot deletion exhausted retries; leaving abandonedSnapshots tombstone for orphan sweep",
		"bucket", bucket,
		"namespace", ns,
		"snapshotID", snapID,
		"attempts", len(asyncDeleteExplicitRetryBackoffs)+1,
	)
}

var (
	gangPinDeleteBaseDelay = 30 * time.Second
	gangPinDeleteMaxDelay  = 10 * time.Minute
)

const gangPinDeleteMaxRetries = 48

func (c *Controller) stopAsyncDeleteRetryTimersLocked() {
	for timer, stopCtx := range c.asyncDeleteRetryTimers {
		timer.Stop()
		if stopCtx != nil {
			stopCtx()
		}
	}
	clear(c.asyncDeleteRetryTimers)
}

func (c *Controller) schedulePinnedAsyncDeleteRetry(task asyncDeleteTask) {
	if c == nil || task.orphanSweep {
		return
	}
	if task.pinRetryCount > gangPinDeleteMaxRetries {
		c.log.Info("Dropping pinned snapshot delete retry after max attempts; orphan sweep will revisit",
			"bucket", task.bucket, "namespace", task.ns, "snapshotID", task.snapID)
		return
	}
	task.liveConfirm = nil
	shift := max(0, min(task.pinRetryCount-1, 5))
	delay := gangPinDeleteBaseDelay << shift
	if delay > gangPinDeleteMaxDelay {
		delay = gangPinDeleteMaxDelay
	}
	c.asyncDeleteMu.Lock()
	defer c.asyncDeleteMu.Unlock()
	workerCtx := c.asyncDeleteCtx
	if c.asyncDeleteClosed || c.asyncDeleteCh == nil || (workerCtx != nil && workerCtx.Err() != nil) {
		return
	}
	if c.asyncDeleteRetryTimers == nil {
		c.asyncDeleteRetryTimers = make(map[*time.Timer]func() bool)
	}
	var timer *time.Timer
	timer = time.AfterFunc(delay, func() {
		c.asyncDeleteMu.Lock()
		defer c.asyncDeleteMu.Unlock()
		if stopCtx, ok := c.asyncDeleteRetryTimers[timer]; ok {
			delete(c.asyncDeleteRetryTimers, timer)
			if stopCtx != nil {
				stopCtx()
			}
		}
		if c.asyncDeleteClosed || c.asyncDeleteCh == nil || (c.asyncDeleteCtx != nil && c.asyncDeleteCtx.Err() != nil) {
			return
		}
		if c.asyncDeletePending[task.dedupKey] {
			return
		}
		select {
		case c.asyncDeleteCh <- task:
			c.asyncDeletePending[task.dedupKey] = true
			c.asyncDeleteWG.Add(1)
		default:
			c.log.Info("Async delete queue full while re-queueing pinned snapshot; orphan sweep will revisit",
				"bucket", task.bucket, "namespace", task.ns, "snapshotID", task.snapID)
		}
	})
	var stopCtx func() bool
	if workerCtx != nil {
		stopCtx = context.AfterFunc(workerCtx, func() {
			c.asyncDeleteMu.Lock()
			timer.Stop()
			delete(c.asyncDeleteRetryTimers, timer)
			c.asyncDeleteMu.Unlock()
		})
	}
	c.asyncDeleteRetryTimers[timer] = stopCtx
}

func (c *Controller) runAsyncDeleteTask(parentCtx context.Context, task asyncDeleteTask) {
	var requeueTask *asyncDeleteTask
	defer func() {
		if requeueTask != nil {
			c.schedulePinnedAsyncDeleteRetry(*requeueTask)
		}
	}()
	defer c.finishAsyncDeleteTask(task.dedupKey)
	delCtx, cancel := context.WithTimeout(parentCtx, 2*time.Minute)
	defer cancel()
	if task.orphanSweep {
		if task.enforceLeaderTerm && c.leaderTerm.Load() != task.expectedLeaderTerm {
			c.log.Info("Aborted queued orphan snapshot deletion after leadership term changed",
				"bucket", task.bucket,
				"namespace", task.ns,
				"snapshotID", task.snapID,
			)
			return
		}
		if c.isProtectedFailedSnapshot(task.snapID, c.now()) {
			c.log.Info("Aborted queued orphan snapshot deletion after failed-snapshot protection check",
				"bucket", task.bucket,
				"namespace", task.ns,
				"snapshotID", task.snapID,
			)
			return
		}
		if task.liveConfirm != nil {
			// O(1) informer re-check at dequeue time + cycle-memoized O(namespaces) live confirmation.
			if c.isSnapshotReferencedInInformers(task.ns, task.snapID, c.now()) {
				c.log.Info("Aborted queued orphan snapshot deletion after informer re-check found active reference",
					"bucket", task.bucket,
					"namespace", task.ns,
					"snapshotID", task.snapID,
				)
				return
			}
			if isRef, _ := task.liveConfirm.isReferenced(delCtx, task.ns, task.snapID); isRef {
				c.log.Info("Aborted queued orphan snapshot deletion after batched live confirmation found active reference",
					"bucket", task.bucket,
					"namespace", task.ns,
					"snapshotID", task.snapID,
				)
				return
			}
		} else if c.isSnapshotReferencedLiveInAPIServer(delCtx, task.ns, task.snapID) {
			c.log.Info("Aborted queued orphan snapshot deletion after live re-verification found active reference",
				"bucket", task.bucket,
				"namespace", task.ns,
				"snapshotID", task.snapID,
			)
			return
		}
	}
	if pinned, pinErr := c.isSnapshotPinnedByGang(delCtx, task.bucket, task.ns, task.snapID); pinned || pinErr != nil {
		if task.orphanSweep {
			c.log.Info("Dropping queued orphan-sweep snapshot deletion pinned by active gang state; next sweep will re-evaluate",
				"bucket", task.bucket, "namespace", task.ns, "snapshotID", task.snapID, "error", pinErr)
			return
		}
		c.log.Info("Re-queueing queued snapshot deletion pinned by active gang manifest",
			"bucket", task.bucket, "namespace", task.ns, "snapshotID", task.snapID, "retry", task.pinRetryCount+1, "error", pinErr)
		next := task
		next.liveConfirm = nil
		next.pinRetryCount++
		requeueTask = &next
		return
	}
	if task.bucket != "" {
		if task.explicitStatusFirst {
			c.executeExplicitStatusFirstBucketDelete(delCtx, c.currentGCSClient(), task.bucket, task.ns, task.snapID, task.expectedLeaderTerm, task.enforceLeaderTerm)
			return
		}
		if !c.isOwnedBucket(task.bucket) {
			c.log.V(1).Info("Refusing async snapshot deletion against non-owned peer bucket",
				"bucket", task.bucket,
				"namespace", task.ns,
				"snapshotID", task.snapID,
			)
			return
		}
		if gcs := c.currentGCSClient(); gcs != nil {
			_, _, _ = c.deleteSnapshotInNamespaceGuarded(delCtx, gcs, task.bucket, task.ns, task.snapID)
		}
		return
	}
	_, _ = c.deleteSnapshotAcrossBucketsWithNS(delCtx, task.ns, task.snapID, task.extraBuckets...)
}

func (c *Controller) asyncDeleteDedupKey(bucket, ns, snapID string) string {
	prefix := ""
	if gcs := c.currentGCSClient(); gcs != nil {
		prefix = strings.TrimSpace(gcs.Prefix)
	}
	bucket = strings.TrimSpace(bucket)
	ns = strings.TrimSpace(ns)
	snapID = strings.TrimSpace(snapID)
	if bucket != "" {
		return "bkt|" + bucket + "|" + prefix + "|" + ns + "|" + snapID
	}
	return "all|" + prefix + "|" + ns + "|" + snapID
}

func (c *Controller) enqueueAsyncDeleteTaskWithStatus(ctx context.Context, bucket, ns, snapID string, orphanSweep bool, extraBuckets ...string) (enqueued bool, queueFull bool) {
	return c.enqueueAsyncDeleteTaskInternal(ctx, bucket, ns, snapID, orphanSweep, false, false, nil, 0, false, extraBuckets...)
}

func (c *Controller) enqueueAsyncOrphanSweepDeleteWithStatus(
	ctx context.Context,
	bucket, ns, snapID string,
	liveConfirm *sweepLiveConfirmCache,
	expectedLeaderTerm uint64,
	enforceLeaderTerm bool,
) (enqueued bool, queueFull bool) {
	return c.enqueueAsyncDeleteTaskInternal(ctx, bucket, ns, snapID, true, false, false, liveConfirm, expectedLeaderTerm, enforceLeaderTerm)
}

func (c *Controller) enqueueAsyncDeleteTaskInternal(
	ctx context.Context,
	bucket, ns, snapID string,
	orphanSweep bool,
	explicitStatusFirst bool,
	dropOnFull bool,
	liveConfirm *sweepLiveConfirmCache,
	expectedLeaderTerm uint64,
	enforceLeaderTerm bool,
	extraBuckets ...string,
) (enqueued bool, queueFull bool) {
	snapID = strings.TrimSpace(snapID)
	bucket = strings.TrimSpace(bucket)
	if c == nil || snapID == "" {
		return false, false
	}
	if bucket != "" && !c.isOwnedBucket(bucket) {
		c.log.V(1).Info("Skipping snapshot deletion enqueue for non-owned peer bucket",
			"bucket", bucket,
			"namespace", ns,
			"snapshotID", snapID,
		)
		return false, false
	}
	c.invalidateCommittedSnapshotCache(snapID)
	gcs := c.currentGCSClient()
	if gcs == nil {
		return false, false
	}
	dedupKey := c.asyncDeleteDedupKey(bucket, ns, snapID)
	if explicitStatusFirst {
		dedupKey = "exp|" + dedupKey
	}
	task := asyncDeleteTask{
		dedupKey:            dedupKey,
		bucket:              bucket,
		ns:                  ns,
		snapID:              snapID,
		extraBuckets:        slices.Clone(extraBuckets),
		orphanSweep:         orphanSweep,
		explicitStatusFirst: explicitStatusFirst,
		liveConfirm:         liveConfirm,
		expectedLeaderTerm:  expectedLeaderTerm,
		enforceLeaderTerm:   enforceLeaderTerm,
	}

	tryEnqueue := func() (sent bool, stop bool, qCap int) {
		c.asyncDeleteMu.Lock()
		ch := c.asyncDeleteCh
		if ch == nil {
			c.asyncDeleteMu.Unlock()
			if bucket != "" {
				if explicitStatusFirst {
					c.executeExplicitStatusFirstBucketDelete(ctx, gcs, bucket, ns, snapID, expectedLeaderTerm, enforceLeaderTerm)
				} else {
					_, _, _ = c.deleteSnapshotInNamespaceGuarded(ctx, gcs, bucket, ns, snapID)
				}
			} else {
				_, _ = c.deleteSnapshotAcrossBucketsWithNS(ctx, ns, snapID, extraBuckets...)
			}
			return true, true, 0
		}
		if c.asyncDeleteClosed || (c.asyncDeleteCtx != nil && c.asyncDeleteCtx.Err() != nil) {
			c.asyncDeleteMu.Unlock()
			return false, true, cap(ch)
		}
		if c.asyncDeletePending[dedupKey] {
			c.asyncDeleteMu.Unlock()
			return false, true, cap(ch)
		}
		select {
		case ch <- task:
			c.asyncDeletePending[dedupKey] = true
			c.asyncDeleteWG.Add(1)
			c.asyncDeleteMu.Unlock()
			return true, true, cap(ch)
		default:
			qCap = cap(ch)
			c.asyncDeleteMu.Unlock()
			return false, false, qCap
		}
	}

	sent, stop, qCap := tryEnqueue()
	if stop {
		return sent, false
	}

	// Orphan-sweep ("bkt|") and explicitly drop-on-full tasks (for example leader-term-fenced
	// ABI-skew explicit deletes that already recorded a tombstone) apply non-blocking
	// backpressure without falling back to inline synchronous deletion.
	// Other explicit retention/expiry deletes perform a brief bounded wait and then fall
	// back synchronously so caller-cleared references are never silently leaked.
	if orphanSweep || dropOnFull {
		if c.allowRateLimitedWarning("async-delete-queue-full", time.Minute) {
			msg := "Async GCS snapshot delete queue full; deferring orphan deletion to next sweep"
			if explicitStatusFirst {
				msg = "Async GCS snapshot delete queue full; deferring explicit status-first deletion to orphan sweep (tombstone left)"
			}
			c.log.Info(msg,
				"bucket", bucket,
				"namespace", ns,
				"snapshotID", snapID,
				"queueCapacity", qCap,
			)
		}
		return false, true
	}

	deadline := time.NewTimer(asyncDeleteExplicitWaitBudget)
	defer deadline.Stop()
	ticker := time.NewTicker(10 * time.Millisecond)
	defer ticker.Stop()
	for {
		select {
		case <-ctx.Done():
			return false, true
		case <-deadline.C:
			// Queue stayed full past the bounded wait: claim dedupKey and execute synchronously
			// outside asyncDeleteMu so explicit retention/expiry deletes are never dropped.
			c.asyncDeleteMu.Lock()
			if c.asyncDeleteClosed || (c.asyncDeleteCtx != nil && c.asyncDeleteCtx.Err() != nil) || c.asyncDeletePending[dedupKey] {
				c.asyncDeleteMu.Unlock()
				return false, false
			}
			c.asyncDeletePending[dedupKey] = true
			c.asyncDeleteMu.Unlock()
			defer func() {
				c.asyncDeleteMu.Lock()
				delete(c.asyncDeletePending, dedupKey)
				c.asyncDeleteMu.Unlock()
			}()
			if c.allowRateLimitedWarning("async-delete-explicit-sync-fallback", time.Minute) {
				c.log.Info("Async GCS snapshot delete queue full; executing explicit snapshot deletion synchronously",
					"bucket", bucket,
					"namespace", ns,
					"snapshotID", snapID,
					"queueCapacity", qCap,
				)
			}
			syncCtx, cancel := context.WithTimeout(ctx, 30*time.Second)
			defer cancel()
			if bucket != "" {
				if explicitStatusFirst {
					c.executeExplicitStatusFirstBucketDelete(syncCtx, gcs, bucket, ns, snapID, expectedLeaderTerm, enforceLeaderTerm)
				} else {
					_, _, _ = c.deleteSnapshotInNamespaceGuarded(syncCtx, gcs, bucket, ns, snapID)
				}
			} else {
				_, _ = c.deleteSnapshotAcrossBucketsWithNS(syncCtx, ns, snapID, extraBuckets...)
			}
			return true, false
		case <-ticker.C:
			if sent, stop, _ := tryEnqueue(); stop {
				return sent, false
			}
		}
	}
}

func (c *Controller) enqueueAsyncSnapshotDelete(ctx context.Context, ns, snapID string, extraBuckets ...string) {
	_, _ = c.enqueueAsyncDeleteTaskWithStatus(ctx, "", ns, snapID, false, extraBuckets...)
}

func (c *Controller) enqueueAsyncExplicitBucketSnapshotDelete(ctx context.Context, bucket, ns, snapID string) bool {
	enqueued, _ := c.enqueueAsyncDeleteTaskInternal(ctx, bucket, ns, snapID, false, true, false, nil, 0, false)
	return enqueued
}

func (c *Controller) enqueueAsyncExplicitBucketSnapshotDeleteFenced(ctx context.Context, bucket, ns, snapID string, expectedLeaderTerm uint64, enforceLeaderTerm bool) (enqueued bool, queueFull bool) {
	return c.enqueueAsyncDeleteTaskInternal(ctx, bucket, ns, snapID, false, true, true, nil, expectedLeaderTerm, enforceLeaderTerm)
}

func (c *Controller) enqueueAsyncBucketSnapshotDelete(ctx context.Context, bucket, ns, snapID string) bool {
	enqueued, _ := c.enqueueAsyncDeleteTaskWithStatus(ctx, bucket, ns, snapID, true)
	return enqueued
}

func (c *Controller) enqueueAsyncBucketSnapshotDeleteWithStatus(ctx context.Context, bucket, ns, snapID string) (bool, bool) {
	return c.enqueueAsyncDeleteTaskWithStatus(ctx, bucket, ns, snapID, true)
}

// enqueueDeferredPinnedSnapshotDelete submits a snapshot whose synchronous GC
// deletion was deferred by an active gang pin or gang pin-check error to
// asyncDeleteCh without blocking or ever falling back to synchronous deletion
// (orphan sweep is the backstop when asyncDeleteCh is nil, closed, or full).
func (c *Controller) enqueueDeferredPinnedSnapshotDelete(ns, snapID string, targetBuckets []string) bool {
	if c == nil {
		return false
	}
	snapID = strings.TrimSpace(snapID)
	if snapID == "" || len(targetBuckets) == 0 {
		return false
	}
	owned := c.ownedBuckets()
	type pendingItem struct {
		bucket   string
		dedupKey string
	}
	items := make([]pendingItem, 0, len(targetBuckets))
	seen := make(map[string]bool, len(targetBuckets))
	for _, raw := range targetBuckets {
		b := strings.TrimSpace(raw)
		if b == "" || !owned[b] || seen[b] {
			continue
		}
		seen[b] = true
		items = append(items, pendingItem{bucket: b, dedupKey: c.asyncDeleteDedupKey(b, ns, snapID)})
	}
	if len(items) == 0 {
		return false
	}
	c.asyncDeleteMu.Lock()
	defer c.asyncDeleteMu.Unlock()
	if c.asyncDeleteCh == nil || c.asyncDeleteClosed || (c.asyncDeleteCtx != nil && c.asyncDeleteCtx.Err() != nil) {
		return false
	}
	if c.asyncDeletePending == nil {
		c.asyncDeletePending = make(map[string]bool)
	}
	allQueued := true
	for _, it := range items {
		if c.asyncDeletePending[it.dedupKey] {
			continue
		}
		task := asyncDeleteTask{
			dedupKey: it.dedupKey,
			bucket:   it.bucket,
			ns:       ns,
			snapID:   snapID,
		}
		select {
		case c.asyncDeleteCh <- task:
			c.asyncDeletePending[it.dedupKey] = true
			c.asyncDeleteWG.Add(1)
		default:
			allQueued = false
		}
	}
	return allQueued
}

// WaitAsyncDeletes blocks until all currently queued background snapshot deletions complete
// (and, after shutdown context cancellation, until all async delete workers have exited).
func (c *Controller) WaitAsyncDeletes() {
	if c == nil {
		return
	}
	c.asyncDeleteMu.Lock()
	workerCtx := c.asyncDeleteCtx
	if workerCtx != nil && workerCtx.Err() != nil {
		c.stopAsyncDeleteRetryTimersLocked()
	}
	c.asyncDeleteMu.Unlock()
	c.asyncDeleteWG.Wait()
	c.asyncDeleteMu.Lock()
	workerCtx = c.asyncDeleteCtx
	c.asyncDeleteMu.Unlock()
	if workerCtx != nil && workerCtx.Err() != nil {
		c.asyncDeleteWorkerWG.Wait()
	}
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
	for k, tExp := range c.failedSnapshotClearedTill {
		if !now.Before(tExp) {
			delete(c.failedSnapshotClearedTill, k)
		}
	}
	isCleared := func(id string) bool {
		tExp, ok := c.failedSnapshotClearedTill[id]
		return ok && now.Before(tExp)
	}
	if c.failedSnapshotProtectedTill == nil {
		c.failedSnapshotProtectedTill = make(map[string]time.Time)
	}
	if hasStatusExp && now.Before(exp) {
		for _, field := range []string{"lastSnapshotID", "previousSnapshotID", "restoreTargetSnapshotID", "exhaustedSnapshotID"} {
			id, _, _ := unstructured.NestedString(sm.Object, "status", field)
			id = strings.TrimSpace(id)
			if id == "" || isCleared(id) {
				continue
			}
			if prevExp, exists := c.failedSnapshotProtectedTill[id]; !exists || exp.After(prevExp) {
				c.failedSnapshotProtectedTill[id] = exp
			}
		}
	}
	for _, rec := range abandoned {
		if !now.Before(rec.expiry) || isCleared(rec.snapID) {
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
		workload.AnnotationHibernateOnScaleZero,
		annIndependentTasks,
		gang.AnnMultiNode,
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
