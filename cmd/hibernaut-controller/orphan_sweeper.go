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
	"strconv"
	"strings"
	"sync"
	"time"

	"golang.org/x/sync/errgroup"
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/labels"

	"github.com/gke-labs/hibernaut/pkg/events"
	"github.com/gke-labs/hibernaut/pkg/gcsstore"
	"github.com/gke-labs/hibernaut/pkg/metrics"
)

const (
	defaultOrphanSweepInterval         = 60 * time.Second
	defaultOrphanSweepReconcilePeriod  = 5 * time.Second
	defaultOrphanRefScanBucketTimeout  = 20 * time.Second
	defaultOrphanListBucketTimeout     = 25 * time.Second
	defaultOrphanLiveConfirmTimeout    = 15 * time.Second
	defaultOrphanSweepPageSize         = 1000
	defaultOrphanRefScanConcurrency    = 8
	defaultOrphanListSweepConcurrency  = 4
	retiredBucketDrainedRequiredPasses = 2
	maxConsecutivePageTokenErrors      = 3
	maxAdaptiveOrphanRefMaxAge         = 5 * time.Minute
	orphanSweepStaleWarnThreshold      = 5
)

type orphanRefSnapshot struct {
	refs         map[string]bool
	refBuckets   map[string]bool
	leaderTerm   uint64
	takenAt      time.Time
	passDuration time.Duration
}

type orphanBucketCursor struct {
	pageToken              string
	pending                []gcsstore.SnapshotRef
	passStartedAt          time.Time
	passTotalObjects       int64
	passHadError           bool
	inPass                 bool
	consecutiveTokenErrors int
}

func (c *Controller) effectiveOrphanSweepInterval() time.Duration {
	if c != nil && c.orphanSweepInterval > 0 {
		return c.orphanSweepInterval
	}
	return defaultOrphanSweepInterval
}

func (c *Controller) effectiveOrphanSweepReconcilePeriod() time.Duration {
	if c != nil && c.orphanSweepReconcilePeriod > 0 {
		return c.orphanSweepReconcilePeriod
	}
	return defaultOrphanSweepReconcilePeriod
}

func (c *Controller) effectiveOrphanRefScanBucketTimeout() time.Duration {
	if c != nil && c.orphanRefScanBucketTimeout > 0 {
		return c.orphanRefScanBucketTimeout
	}
	return defaultOrphanRefScanBucketTimeout
}

func (c *Controller) effectiveOrphanListBucketTimeout() time.Duration {
	if c != nil && c.orphanListBucketTimeout > 0 {
		return c.orphanListBucketTimeout
	}
	return defaultOrphanListBucketTimeout
}

func (c *Controller) effectiveOrphanSweepPageSize() int {
	if c != nil && c.orphanSweepPageSize > 0 {
		return c.orphanSweepPageSize
	}
	return defaultOrphanSweepPageSize
}

func (c *Controller) publishOrphanRefSnapshot(refs, refBuckets map[string]bool, takenAt time.Time) {
	c.publishOrphanRefSnapshotWithDuration(refs, refBuckets, takenAt, 0)
}

func (c *Controller) publishOrphanRefSnapshotWithDuration(refs, refBuckets map[string]bool, takenAt time.Time, passDuration time.Duration) {
	if c == nil {
		return
	}
	if passDuration < 0 {
		passDuration = 0
	}
	refsCopy := make(map[string]bool, len(refs))
	for k, v := range refs {
		if v && strings.TrimSpace(k) != "" {
			refsCopy[strings.TrimSpace(k)] = true
		}
	}
	bucketsCopy := make(map[string]bool, len(refBuckets))
	for k, v := range refBuckets {
		if v && strings.TrimSpace(k) != "" {
			bucketsCopy[strings.TrimSpace(k)] = true
		}
	}
	c.orphanRefSnap.Store(&orphanRefSnapshot{
		refs:         refsCopy,
		refBuckets:   bucketsCopy,
		leaderTerm:   c.leaderTerm.Load(),
		takenAt:      takenAt,
		passDuration: passDuration,
	})
}

func (c *Controller) resetOrphanSweeperState() {
	if c == nil {
		return
	}
	c.orphanSweepMu.Lock()
	c.orphanCursors = make(map[string]*orphanBucketCursor)
	c.orphanBucketRotateIdx = 0
	c.orphanSweepConsecutiveStale = 0
	c.retiredCleanPasses = make(map[string]int)
	c.retiredDrainedEmitted = make(map[string]bool)
	c.orphanSweepMu.Unlock()
}

func (c *Controller) rotateOwnedBucketList(owned []string) []string {
	n := len(owned)
	if n <= 1 {
		return owned
	}
	c.orphanSweepMu.Lock()
	start := c.orphanBucketRotateIdx % n
	c.orphanBucketRotateIdx = (start + 1) % n
	c.orphanSweepMu.Unlock()
	if start == 0 {
		return owned
	}
	rotated := make([]string, 0, n)
	rotated = append(rotated, owned[start:]...)
	rotated = append(rotated, owned[:start]...)
	return rotated
}

// runOrphanSweeper runs as a dedicated leader-only goroutine started on leadership acquisition
// and cancelled immediately on leadership loss.
func (c *Controller) runOrphanSweeper(ctx context.Context, term uint64) {
	if c == nil {
		return
	}
	interval := c.effectiveOrphanSweepInterval()
	ticker := time.NewTicker(interval)
	defer ticker.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
			c.runOrphanSweeperOnce(ctx, term)
		}
	}
}

// runOrphanSweeperOnce executes a single leader-term-fenced, single-flight orphan sweep cycle
// against the immutable reference snapshot published by the reconcile loop.
func (c *Controller) runOrphanSweeperOnce(ctx context.Context, term uint64) bool {
	if c == nil || ctx.Err() != nil {
		return false
	}
	if !c.orphanSweepRunning.CompareAndSwap(false, true) {
		metrics.Default().RecordOrphanSweepSkipped("single_flight")
		return false
	}
	defer c.orphanSweepRunning.Store(false)

	if c.currentGCSClient() == nil {
		metrics.Default().RecordOrphanSweepSkipped("no_gcs_client")
		return false
	}
	snap := c.orphanRefSnap.Load()
	if snap == nil {
		metrics.Default().RecordOrphanSweepSkipped("no_ref_snapshot")
		c.log.V(1).Info("Skipping orphan sweep cycle: reconcile loop has not published a reference snapshot yet")
		return false
	}
	if snap.leaderTerm != term || c.leaderTerm.Load() != term {
		metrics.Default().RecordOrphanSweepSkipped("leader_term_mismatch")
		c.log.Info("Skipping orphan sweep deletions due to leader term mismatch",
			"snapshotTerm", snap.leaderTerm,
			"sweeperTerm", term,
			"currentTerm", c.leaderTerm.Load(),
		)
		return false
	}
	now := c.now()
	maxAge := 2 * c.effectiveOrphanSweepReconcilePeriod()
	if snap.passDuration > 0 {
		adaptive := min(2*snap.passDuration+2*time.Second, maxAdaptiveOrphanRefMaxAge)
		if adaptive > maxAge {
			maxAge = adaptive
		}
	}
	if snap.takenAt.IsZero() || now.Sub(snap.takenAt) > maxAge {
		c.orphanSweepMu.Lock()
		c.orphanSweepConsecutiveStale++
		staleCount := c.orphanSweepConsecutiveStale
		c.orphanSweepMu.Unlock()
		age := now.Sub(snap.takenAt).Round(time.Millisecond)
		metrics.Default().RecordOrphanSweepSkipped("stale_ref_snapshot")
		c.log.Info("Skipping orphan sweep deletions because reconcile reference snapshot is stale",
			"age", age.String(),
			"maxAge", maxAge.String(),
			"lastPassDuration", snap.passDuration.Round(time.Millisecond).String(),
			"consecutiveStaleSkips", staleCount,
		)
		if staleCount >= orphanSweepStaleWarnThreshold {
			msg := fmt.Sprintf("Orphan snapshot sweep skipped %d consecutive cycles because reconcile reference snapshot is stale (age=%s, maxAge=%s, lastPass=%s)",
				staleCount, age, maxAge, snap.passDuration.Round(time.Millisecond))
			c.emitOrphanSweepFailedOnce(ctx, "stale-ref-snapshot", msg, fmt.Errorf("stale reconcile reference snapshot: age %s exceeds maxAge %s", age, maxAge))
		}
		return false
	}
	c.orphanSweepMu.Lock()
	c.orphanSweepConsecutiveStale = 0
	c.orphanSweepMu.Unlock()
	c.sweepOrphanSnapshotsWithState(ctx, snap.refs, snap.refBuckets, term, true)
	return true
}

type nsLiveConfirmEntry struct {
	once         sync.Once
	failedClosed bool
	refs         map[string]bool
}

// sweepLiveConfirmCache batches live apiserver confirmation for orphan sweep candidates
// so each candidate namespace triggers at most ONE live Hibernaut List and ONE live
// label-selected Pod List per sweep cycle across all concurrent bucket workers.
// Live API calls derive their bounded context from cycle-level baseCtx (never a single
// bucket worker's bktCtx) so one bucket's per-bucket deadline cannot poison another bucket's
// namespace confirmation.
type sweepLiveConfirmCache struct {
	ctrl    *Controller
	baseCtx context.Context
	now     time.Time
	mu      sync.Mutex
	entries map[string]*nsLiveConfirmEntry
}

func newSweepLiveConfirmCache(c *Controller, baseCtx context.Context, now time.Time) *sweepLiveConfirmCache {
	if baseCtx == nil {
		baseCtx = context.Background()
	}
	return &sweepLiveConfirmCache{
		ctrl:    c,
		baseCtx: baseCtx,
		now:     now,
		entries: make(map[string]*nsLiveConfirmEntry),
	}
}

func (lc *sweepLiveConfirmCache) isReferenced(ctx context.Context, ns, snapID string) (referenced bool, confirmErr bool) {
	snapID = strings.TrimSpace(snapID)
	if lc == nil || lc.ctrl == nil || snapID == "" {
		return false, false
	}
	ns = strings.TrimSpace(ns)

	// Step (a): fast informer-backed Hibernaut status fields + Pod byRestoreFrom index
	// (disowned Pods are excluded from pinning orphan refs, matching v0.2.0 parity).
	if lc.ctrl.isSnapshotReferencedInInformers(ns, snapID, lc.now) {
		return true, false
	}

	// Step (b): at most ONE memoized live Hibernaut List + ONE live Pod List
	// (LabelSelector: hibernaut.gke.io/enabled=true) per candidate namespace per cycle.
	lc.mu.Lock()
	ent, ok := lc.entries[ns]
	if !ok {
		ent = &nsLiveConfirmEntry{}
		lc.entries[ns] = ent
	}
	lc.mu.Unlock()

	ent.once.Do(func() {
		parent := lc.baseCtx
		if parent == nil {
			parent = ctx
		}
		if parent == nil {
			parent = context.Background()
		}
		confirmCtx, cancel := context.WithTimeout(parent, defaultOrphanLiveConfirmTimeout)
		defer cancel()

		refs := make(map[string]bool)
		if lc.ctrl.dynClient != nil {
			smList, err := lc.ctrl.dynClient.Resource(hibernautGVR).Namespace(ns).List(confirmCtx, metav1.ListOptions{})
			if err != nil {
				ent.failedClosed = true
				return
			}
			for i := range smList.Items {
				collectHibernautActiveSnapshotRefs(&smList.Items[i], lc.now, refs)
			}
		}
		if lc.ctrl.clientset != nil {
			podList, err := lc.ctrl.clientset.CoreV1().Pods(ns).List(confirmCtx, metav1.ListOptions{
				LabelSelector: labelEnabled + "=true",
			})
			if err != nil {
				ent.failedClosed = true
				return
			}
			for i := range podList.Items {
				p := &podList.Items[i]
				if p.Status.Phase == corev1.PodSucceeded || p.Status.Phase == corev1.PodFailed || isPodDisowned(p) {
					continue
				}
				if rf := normalizeRestoreFromSnapshotID(p.Annotations[annRestoreFrom]); rf != "" {
					refs[rf] = true
				}
			}
		}
		ent.refs = refs
	})

	if ent.failedClosed {
		return true, true
	}
	return ent.refs[snapID], false
}

func collectHibernautActiveSnapshotRefs(sm *unstructured.Unstructured, now time.Time, into map[string]bool) {
	if sm == nil || into == nil {
		return
	}
	for _, field := range []string{
		"lastSnapshotID",
		"previousSnapshotID",
		"inProgressSnapshotID",
		"restoreTargetSnapshotID",
		"exhaustedSnapshotID",
		"activeRestoreSnapshotID",
	} {
		if id, _, _ := unstructured.NestedString(sm.Object, "status", field); strings.TrimSpace(id) != "" {
			into[strings.TrimSpace(id)] = true
		}
	}
	for _, rec := range parseAbandonedSnapshotsFromSM(sm) {
		if now.Before(rec.expiry) && rec.snapID != "" {
			into[rec.snapID] = true
		}
	}
}

func collectHibernautReferencedBuckets(sm *unstructured.Unstructured, now time.Time, into map[string]bool) {
	if sm == nil || into == nil {
		return
	}
	lastID, _, _ := unstructured.NestedString(sm.Object, "status", "lastSnapshotID")
	activeRestoreID, _, _ := unstructured.NestedString(sm.Object, "status", "activeRestoreSnapshotID")
	if strings.TrimSpace(lastID) != "" || strings.TrimSpace(activeRestoreID) != "" {
		if b, _, _ := unstructured.NestedString(sm.Object, "status", "snapshotBucket"); strings.TrimSpace(b) != "" {
			into[strings.TrimSpace(b)] = true
		}
	}
	prevID, _, _ := unstructured.NestedString(sm.Object, "status", "previousSnapshotID")
	if strings.TrimSpace(prevID) != "" {
		if b, _, _ := unstructured.NestedString(sm.Object, "status", "previousSnapshotBucket"); strings.TrimSpace(b) != "" {
			into[strings.TrimSpace(b)] = true
		}
	}
	inProgID, _, _ := unstructured.NestedString(sm.Object, "status", "inProgressSnapshotID")
	if strings.TrimSpace(inProgID) != "" {
		if b, _, _ := unstructured.NestedString(sm.Object, "status", "inProgressSnapshotBucket"); strings.TrimSpace(b) != "" {
			into[strings.TrimSpace(b)] = true
		}
	}
	for _, rec := range parseAbandonedSnapshotsFromSM(sm) {
		if now.Before(rec.expiry) && rec.bucket != "" {
			into[rec.bucket] = true
		}
	}
}

func (c *Controller) isSnapshotReferencedInInformers(ns, snapID string, now time.Time) bool {
	if c == nil || snapID == "" || !c.listersReady() {
		return false
	}
	if referenced, _ := c.hasInformerPodRestoringFrom(ns, snapID); referenced {
		return true
	}
	c.informersMu.RLock()
	hibLister := c.hibernautLister
	hibSynced := c.hibernautInformerSynced
	c.informersMu.RUnlock()
	if hibLister != nil && hibSynced != nil && hibSynced() {
		var objs []interface{}
		var err error
		if ns != "" {
			raw, lErr := hibLister.ByNamespace(ns).List(labels.Everything())
			err = lErr
			for _, o := range raw {
				objs = append(objs, o)
			}
		} else {
			raw, lErr := hibLister.List(labels.Everything())
			err = lErr
			for _, o := range raw {
				objs = append(objs, o)
			}
		}
		if err == nil {
			for _, obj := range objs {
				u, ok := obj.(*unstructured.Unstructured)
				if !ok || u == nil {
					continue
				}
				if hibernautObjectReferencesSnapshot(u, snapID, now) {
					return true
				}
			}
		}
	}
	return false
}

func hibernautObjectReferencesSnapshot(sm *unstructured.Unstructured, snapID string, now time.Time) bool {
	if sm == nil || snapID == "" {
		return false
	}
	for _, field := range []string{
		"lastSnapshotID",
		"previousSnapshotID",
		"inProgressSnapshotID",
		"restoreTargetSnapshotID",
		"exhaustedSnapshotID",
		"activeRestoreSnapshotID",
	} {
		if id, _, _ := unstructured.NestedString(sm.Object, "status", field); strings.TrimSpace(id) == snapID {
			return true
		}
	}
	for _, rec := range parseAbandonedSnapshotsFromSM(sm) {
		if now.Before(rec.expiry) && rec.snapID == snapID {
			return true
		}
	}
	return false
}

func (c *Controller) sweepOrphanSnapshots(ctx context.Context, baseReferenced map[string]bool) {
	c.sweepOrphanSnapshotsWithState(ctx, baseReferenced, nil, 0, false)
}

func (c *Controller) sweepOrphanSnapshotsWithState(
	ctx context.Context,
	baseReferenced map[string]bool,
	baseRefBuckets map[string]bool,
	expectedTerm uint64,
	enforceLeaderTerm bool,
) {
	if !c.informersReadyForGC() {
		metrics.Default().RecordOrphanSweepSkipped("informers_not_synced")
		c.log.Info("Skipping GCS orphan snapshot sweep until informer caches are synced")
		return
	}
	if skipReason := c.unsyncedOrForbiddenOptionalWorkloadCRD(); skipReason != "" {
		metrics.Default().RecordOrphanSweepSkipped(skipReason)
		if c.allowRateLimitedWarning("orphan-sweep:"+skipReason, time.Minute) {
			c.log.Info("Skipping GCS orphan snapshot sweep because an optional workload CRD is unsynced or forbidden", "reason", skipReason)
		}
		return
	}
	gcs := c.currentGCSClient()
	if gcs == nil {
		metrics.Default().RecordOrphanSweepSkipped("no_gcs_client")
		return
	}
	if enforceLeaderTerm && c.leaderTerm.Load() != expectedTerm {
		metrics.Default().RecordOrphanSweepSkipped("leader_term_mismatch")
		return
	}

	ownedList := c.ownedBucketList()
	peerList := c.peerAllowedBucketList()
	allScanBuckets := make([]string, 0, len(ownedList)+len(peerList))
	allScanBuckets = append(allScanBuckets, ownedList...)
	allScanBuckets = append(allScanBuckets, peerList...)
	ownedSet := c.ownedBuckets()
	scheme := storageSchemeForClient(gcs)

	refBucketTimeout := c.effectiveOrphanRefScanBucketTimeout()
	listBucketTimeout := c.effectiveOrphanListBucketTimeout()

	// Decouple Phase 1 and Phase 2 sweep budgets: when HIBERNAUT_ORPHAN_SWEEP_TIMEOUT is unset,
	// size the outer cycle deadline from Phase 1 + Phase 2 wave counts so every owned bucket
	// receives its full per-bucket time slice even across 13+ buckets.
	outerTimeout, explicitTimeout := c.effectiveOrphanSweepTimeoutWithExplicit()
	var explicitOverride time.Duration
	if explicitTimeout {
		explicitOverride = outerTimeout
	}
	computedTimeout := orphanSweepCycleBudgetWithTimeouts(len(allScanBuckets), len(ownedList), explicitOverride, outerTimeout, refBucketTimeout, listBucketTimeout)
	if !explicitTimeout && c.multiNodeConfigured() {
		gangWaves := max(1, (len(allScanBuckets)+gangPinScanConcurrency-1)/gangPinScanConcurrency)
		computedTimeout += time.Duration(gangWaves) * refBucketTimeout
	}
	if computedTimeout > outerTimeout || explicitTimeout {
		outerTimeout = computedTimeout
	}

	sweepCtx, cancel := context.WithTimeout(ctx, outerTimeout)
	defer cancel()

	referenced := make(map[string]bool, len(baseReferenced))
	for k, v := range baseReferenced {
		if v && strings.TrimSpace(k) != "" {
			referenced[strings.TrimSpace(k)] = true
		}
	}
	referencedBuckets := make(map[string]bool, len(baseRefBuckets))
	for k, v := range baseRefBuckets {
		if v && strings.TrimSpace(k) != "" {
			referencedBuckets[strings.TrimSpace(k)] = true
		}
	}

	// Phase 1: Bounded-parallel fail-closed WorkloadState reference scan over ALL buckets in A.
	stateTTL := max(24*time.Hour, c.effectiveFailedSnapshotTTL())
	refNow := c.now()

	var refMu sync.Mutex
	var firstFailBucket string
	var firstFailErr error
	egRef, egRefCtx := errgroup.WithContext(sweepCtx)
	egRef.SetLimit(defaultOrphanRefScanConcurrency)
	for _, bkt := range allScanBuckets {
		bkt := bkt
		egRef.Go(func() error {
			t0 := time.Now()
			bktCtx, bktCancel := context.WithTimeout(egRefCtx, refBucketTimeout)
			stateRefs, stateBuckets, rErr := gcs.WithBucket(bkt).ReferencedWorkloadSnapshotsWithBucketsAt(bktCtx, refNow, stateTTL)
			bktCancel()
			metrics.Default().ObserveOrphanSweepDuration("ref_scan", bkt, time.Since(t0).Seconds())
			if rErr != nil {
				refMu.Lock()
				if firstFailErr == nil {
					firstFailBucket = bkt
					firstFailErr = rErr
				}
				refMu.Unlock()
				return rErr
			}
			refMu.Lock()
			for snapID := range stateRefs {
				referenced[snapID] = true
			}
			for rb := range stateBuckets {
				referencedBuckets[rb] = true
			}
			refMu.Unlock()
			return nil
		})
	}
	if err := egRef.Wait(); err != nil {
		failBkt := firstFailBucket
		failErr := firstFailErr
		if failErr == nil {
			failErr = err
		}
		role := "peer allowed bucket"
		warnKey := "peer-bucket:" + failBkt
		if ownedSet[failBkt] {
			role = "owned bucket"
			warnKey = "owned-bucket:" + failBkt
		}
		metrics.RecordOrphanSweepError()
		c.emitOrphanSweepFailedOnce(ctx, warnKey,
			fmt.Sprintf("Skipping orphan snapshot sweep across all buckets: ReferencedWorkloadSnapshots failed on %s %s://%s: %v", role, scheme, failBkt, failErr),
			failErr,
		)
		return
	}

	// Phase 1b: When multi-node coordination is enabled, fold active local gang
	// records and strictly read-only gang manifest references across all buckets in A
	// into referenced and referencedBuckets (preventing premature RetiredBucketDrained).
	if c.multiNodeConfigured() {
		localGangRefs, lErr := c.collectLocalGangSnapshotRefs(sweepCtx)
		if lErr != nil {
			metrics.RecordOrphanSweepError()
			c.emitOrphanSweepFailedOnce(ctx, "gang-local-records",
				fmt.Sprintf("Skipping orphan snapshot sweep across all buckets: reading local gang records failed: %v", lErr),
				lErr,
			)
			return
		}
		gangCacheKey := c.gangPinCacheKey(gcs, allScanBuckets)
		gangRefs, gErr := c.scanGangManifestRefs(sweepCtx, gcs, allScanBuckets, gangCacheKey)
		if gErr != nil {
			role := "bucket"
			warnKey := "gang-manifests"
			var bktErr *gangPinBucketScanError
			if errors.As(gErr, &bktErr) && bktErr.bucket != "" {
				if ownedSet[bktErr.bucket] {
					role = "owned bucket"
					warnKey = "gang-owned-bucket:" + bktErr.bucket
				} else {
					role = "peer allowed bucket"
					warnKey = "gang-peer-bucket:" + bktErr.bucket
				}
			}
			metrics.RecordOrphanSweepError()
			c.emitOrphanSweepFailedOnce(ctx, warnKey,
				fmt.Sprintf("Skipping orphan snapshot sweep across all buckets: gang manifest scan failed on %s: %v", role, gErr),
				gErr,
			)
			return
		}
		for snapID := range localGangRefs.ids {
			referenced[snapID] = true
		}
		for rb := range localGangRefs.buckets {
			referencedBuckets[rb] = true
		}
		for snapID := range gangRefs.ids {
			referenced[snapID] = true
		}
		for rb := range gangRefs.buckets {
			referencedBuckets[rb] = true
		}
		if localGangRefs.unbucketed || gangRefs.unbucketed {
			for _, bkt := range ownedList {
				referencedBuckets[bkt] = true
			}
		}
	}

	if len(ownedList) == 0 || sweepCtx.Err() != nil {
		return
	}
	if enforceLeaderTerm && c.leaderTerm.Load() != expectedTerm {
		return
	}

	// Phase 2: Resumable parallel sweep over owned buckets O ONLY (peer buckets in A \ O are strictly read-only).
	nowTime := c.now()
	nowUnix := nowTime.Unix()
	graceSec := c.orphanSweepGraceSec
	if graceSec <= 0 {
		graceSec = int64(defaultOrphanSweepGrace.Seconds())
	}
	if graceSec < minOrphanSweepGraceSec {
		graceSec = minOrphanSweepGraceSec
	}

	maxSweepEnqueues := 0
	perBucketCap := 0
	if qCap := c.asyncDeleteQueueCap(); qCap > 0 {
		maxSweepEnqueues = max(1, qCap/2)
		perBucketCap = max(1, maxSweepEnqueues/len(ownedList))
	}
	pageSize := c.effectiveOrphanSweepPageSize()
	liveConfirm := newSweepLiveConfirmCache(c, ctx, nowTime)
	sweepOrder := c.rotateOwnedBucketList(ownedList)

	var egSweep errgroup.Group
	egSweep.SetLimit(defaultOrphanListSweepConcurrency)
	for _, bkt := range sweepOrder {
		bkt := bkt
		egSweep.Go(func() error {
			c.sweepOwnedBucketResumable(
				ctx,
				sweepCtx,
				gcs,
				bkt,
				scheme,
				referenced,
				referencedBuckets,
				liveConfirm,
				nowTime,
				nowUnix,
				graceSec,
				perBucketCap,
				pageSize,
				listBucketTimeout,
				expectedTerm,
				enforceLeaderTerm,
			)
			return nil
		})
	}
	_ = egSweep.Wait()

	if c.multiNodeActive() && sweepCtx.Err() == nil {
		c.pruneExpiredGangTombstones(sweepCtx, gcs, ownedList, nowTime, expectedTerm, enforceLeaderTerm)
	}
}

func (c *Controller) getOrInitOrphanCursor(bucket string, now time.Time) orphanBucketCursor {
	c.orphanSweepMu.Lock()
	defer c.orphanSweepMu.Unlock()
	if c.orphanCursors == nil {
		c.orphanCursors = make(map[string]*orphanBucketCursor)
	}
	cur, ok := c.orphanCursors[bucket]
	if !ok || cur == nil || !cur.inPass {
		return orphanBucketCursor{
			passStartedAt: now,
			inPass:        true,
		}
	}
	cp := *cur
	cp.pending = append([]gcsstore.SnapshotRef(nil), cur.pending...)
	return cp
}

func (c *Controller) saveOrphanCursor(bucket string, cur orphanBucketCursor, passFinished, completedCleanly bool, referencedBuckets map[string]bool, expectedTerm uint64, enforceLeaderTerm bool) (emitRetiredDrained bool) {
	c.orphanSweepMu.Lock()
	defer c.orphanSweepMu.Unlock()
	// Leader-term fence under orphanSweepMu so a deposed leader racing with
	// resetOrphanSweeperState() on a newly elected leader can never store stale cursors.
	if enforceLeaderTerm && c.leaderTerm.Load() != expectedTerm {
		return false
	}
	if c.orphanCursors == nil {
		c.orphanCursors = make(map[string]*orphanBucketCursor)
	}
	if c.retiredCleanPasses == nil {
		c.retiredCleanPasses = make(map[string]int)
	}
	if c.retiredDrainedEmitted == nil {
		c.retiredDrainedEmitted = make(map[string]bool)
	}
	if passFinished {
		delete(c.orphanCursors, bucket)
		if c.isRetiredBucket(bucket) {
			if completedCleanly && cur.passTotalObjects == 0 && !referencedBuckets[bucket] {
				c.retiredCleanPasses[bucket]++
				if c.retiredCleanPasses[bucket] >= retiredBucketDrainedRequiredPasses && !c.retiredDrainedEmitted[bucket] {
					c.retiredDrainedEmitted[bucket] = true
					emitRetiredDrained = true
				}
			} else {
				c.retiredCleanPasses[bucket] = 0
			}
		}
		return emitRetiredDrained
	}
	cp := cur
	cp.pending = append([]gcsstore.SnapshotRef(nil), cur.pending...)
	c.orphanCursors[bucket] = &cp
	return false
}

func (c *Controller) sweepOwnedBucketResumable(
	parentCtx context.Context,
	sweepCtx context.Context,
	gcs *gcsstore.Client,
	bkt string,
	scheme string,
	referenced map[string]bool,
	referencedBuckets map[string]bool,
	liveConfirm *sweepLiveConfirmCache,
	nowTime time.Time,
	nowUnix int64,
	graceSec int64,
	perBucketCap int,
	pageSize int,
	listBucketTimeout time.Duration,
	expectedTerm uint64,
	enforceLeaderTerm bool,
) {
	if sweepCtx.Err() != nil {
		return
	}
	if enforceLeaderTerm && c.leaderTerm.Load() != expectedTerm {
		return
	}

	bktCtx, bktCancel := context.WithTimeout(sweepCtx, listBucketTimeout)
	defer bktCancel()

	listStart := time.Now()
	cur := c.getOrInitOrphanCursor(bkt, nowTime)
	client := gcs.WithBucket(bkt)
	enqueuedBucket := 0
	pagesFetchedThisCycle := 0
	stoppedEarly := false
	hasAsyncQueue := c.asyncDeleteQueueCap() > 0

	for {
		if bktCtx.Err() != nil {
			stoppedEarly = true
			break
		}
		if enforceLeaderTerm && c.leaderTerm.Load() != expectedTerm {
			stoppedEarly = true
			break
		}
		if len(cur.pending) == 0 {
			refs, nextTok, err := client.ListSnapshotRefsPage(bktCtx, cur.pageToken, pageSize)
			if err != nil {
				// Clean time-slice pause when:
				// (a) outer sweepCtx deadline expired while parent/leadership ctx is alive, OR
				// (b) this bucket's own per-bucket slice expired after making forward progress.
				// A bucket that exhausts its own full 25s slice with 0 pages returned (while
				// sweepCtx is still alive) is still reported as a timeout error.
				if parentCtx.Err() == nil && (sweepCtx.Err() != nil || (bktCtx.Err() != nil && pagesFetchedThisCycle > 0)) {
					stoppedEarly = true
					break
				}
				cur.passHadError = true
				stoppedEarly = true
				metrics.RecordOrphanSweepError()
				c.emitOrphanSweepFailedOnce(parentCtx, "list-snapshots:"+bkt,
					fmt.Sprintf("Skipping remaining orphan snapshot sweep on bucket %s://%s: ListSnapshotRefsPage failed: %v", scheme, bkt, err),
					err,
				)
				// Reset a permanently rejected or repeatedly failing non-empty pageToken so
				// an expired/corrupt continuation token cannot wedge this bucket indefinitely.
				if cur.pageToken != "" && bktCtx.Err() == nil && sweepCtx.Err() == nil && parentCtx.Err() == nil {
					cur.consecutiveTokenErrors++
					if gcsstore.IsHTTPStatusCode(err, http.StatusBadRequest) || cur.consecutiveTokenErrors >= maxConsecutivePageTokenErrors {
						c.log.Info("Resetting orphan sweep pagination cursor after invalid or repeatedly failing pageToken",
							"bucket", bkt,
							"consecutiveErrors", cur.consecutiveTokenErrors,
							"err", err.Error(),
						)
						cur.pageToken = ""
						cur.pending = nil
						cur.passTotalObjects = 0
						cur.consecutiveTokenErrors = 0
						cur.inPass = false
					}
				}
				break
			}
			cur.consecutiveTokenErrors = 0
			pagesFetchedThisCycle++
			cur.passTotalObjects += int64(len(refs))
			cur.pending = refs
			cur.pageToken = nextTok
			if len(cur.pending) == 0 {
				if cur.pageToken == "" {
					break
				}
				continue
			}
		}

		for idx := 0; idx < len(cur.pending); idx++ {
			if bktCtx.Err() != nil || (enforceLeaderTerm && c.leaderTerm.Load() != expectedTerm) {
				cur.pending = cur.pending[idx:]
				stoppedEarly = true
				break
			}
			if perBucketCap > 0 && enqueuedBucket >= perBucketCap {
				c.log.Info("Reached per-bucket orphan sweep async delete quota; deferring remaining snapshots to next cycle",
					"enqueued", enqueuedBucket,
					"cap", perBucketCap,
					"bucket", bkt,
				)
				cur.pending = cur.pending[idx:]
				stoppedEarly = true
				break
			}

			ref := cur.pending[idx]
			snapID := ref.SnapshotID
			if referenced[snapID] {
				metrics.Default().RecordOrphanSweepCandidate(bkt, "live_referenced")
				continue
			}
			if c.isProtectedFailedSnapshot(snapID, nowTime) {
				metrics.Default().RecordOrphanSweepCandidate(bkt, "protected_failed")
				continue
			}
			// Fail closed on snapshot IDs without a valid trailing Unix-seconds timestamp.
			parts := strings.Split(snapID, "-")
			if len(parts) < 2 {
				c.log.V(1).Info("Skipping orphan sweep for snapshot ID without timestamp suffix", "snapshotID", snapID, "bucket", bkt)
				metrics.Default().RecordOrphanSweepCandidate(bkt, "invalid_id")
				continue
			}
			ts, pErr := strconv.ParseInt(parts[len(parts)-1], 10, 64)
			if pErr != nil || ts <= 0 {
				c.log.V(1).Info("Skipping orphan sweep for snapshot ID with unparsable timestamp suffix", "snapshotID", snapID, "bucket", bkt)
				metrics.Default().RecordOrphanSweepCandidate(bkt, "invalid_id")
				continue
			}
			if nowUnix-ts < graceSec {
				metrics.Default().RecordOrphanSweepCandidate(bkt, "within_grace")
				continue
			}
			if isRef, confirmErr := liveConfirm.isReferenced(bktCtx, ref.Namespace, snapID); isRef {
				if confirmErr {
					metrics.Default().RecordOrphanSweepCandidate(bkt, "confirm_error")
				} else {
					metrics.Default().RecordOrphanSweepCandidate(bkt, "live_referenced")
				}
				continue
			}
			if enforceLeaderTerm && c.leaderTerm.Load() != expectedTerm {
				cur.pending = cur.pending[idx:]
				stoppedEarly = true
				break
			}
			c.invalidateCommittedSnapshotCache(snapID)
			c.log.Info("Garbage-collecting unreferenced orphan snapshot from GCS",
				"snapshotID", snapID,
				"namespace", ref.Namespace,
				"bucket", bkt,
				"graceSec", graceSec,
			)
			enqueued, queueFull := c.enqueueAsyncOrphanSweepDeleteWithStatus(bktCtx, bkt, ref.Namespace, snapID, liveConfirm, expectedTerm, enforceLeaderTerm)
			if queueFull {
				metrics.Default().RecordOrphanSweepCandidate(bkt, "queue_full")
				cur.pending = cur.pending[idx:]
				stoppedEarly = true
				break
			}
			if enqueued {
				enqueuedBucket++
				if hasAsyncQueue {
					metrics.Default().RecordOrphanSweepCandidate(bkt, "enqueued")
				} else {
					metrics.Default().RecordOrphanSweepCandidate(bkt, "deleted_sync")
				}
			} else {
				metrics.Default().RecordOrphanSweepCandidate(bkt, "dedup_pending")
			}
		}
		if stoppedEarly {
			break
		}
		cur.pending = nil
		if cur.pageToken == "" {
			break
		}
	}

	metrics.Default().ObserveOrphanSweepDuration("list_sweep", bkt, time.Since(listStart).Seconds())

	passFinished := !stoppedEarly && cur.pageToken == "" && len(cur.pending) == 0 && bktCtx.Err() == nil && (!enforceLeaderTerm || c.leaderTerm.Load() == expectedTerm)
	completedCleanly := passFinished && !cur.passHadError
	if completedCleanly {
		metrics.Default().RecordOrphanSweepFullPass(bkt)
		metrics.Default().SetOwnedBucketSnapshots(bkt, cur.passTotalObjects)
	}
	emitDrained := c.saveOrphanCursor(bkt, cur, passFinished, completedCleanly, referencedBuckets, expectedTerm, enforceLeaderTerm)
	if emitDrained {
		msg := fmt.Sprintf("Retired bucket %s://%s observed 0 active references and 0 snapshot objects across %d consecutive full orphan sweep passes and is safe to remove from gcs.retiredBuckets",
			scheme, bkt, retiredBucketDrainedRequiredPasses)
		c.log.Info(msg, "bucket", bkt)
		if c.canEmitEvents() {
			c.emitEvent(parentCtx, corev1.EventTypeNormal, events.ReasonRetiredBucketDrained, msg, c.controllerEventObjectRef())
		}
	}
}

func orphanSweepCycleBudget(nA, nO int, explicit time.Duration) time.Duration {
	return orphanSweepCycleBudgetWithTimeouts(nA, nO, explicit, 0, defaultOrphanRefScanBucketTimeout, defaultOrphanListBucketTimeout)
}

func orphanSweepCycleBudgetWithTimeouts(nA, nO int, explicit, floor, refBucketTimeout, listBucketTimeout time.Duration) time.Duration {
	if explicit > 0 {
		return explicit
	}
	p1Waves := max(1, (nA+defaultOrphanRefScanConcurrency-1)/defaultOrphanRefScanConcurrency)
	p2Waves := max(1, (nO+defaultOrphanListSweepConcurrency-1)/defaultOrphanListSweepConcurrency)
	waveBudget := time.Duration(p1Waves)*refBucketTimeout + time.Duration(p2Waves)*listBucketTimeout + 10*time.Second
	if floor > waveBudget {
		return floor
	}
	return waveBudget
}
