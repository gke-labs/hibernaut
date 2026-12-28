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
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"fmt"
	"os"
	"slices"
	"strconv"
	"strings"
	"sync"
	"time"

	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/client-go/dynamic"

	"github.com/gke-labs/hibernaut/pkg/events"
	"github.com/gke-labs/hibernaut/pkg/gcsstore"
	"github.com/gke-labs/hibernaut/pkg/metrics"
	"github.com/gke-labs/hibernaut/pkg/workload"
)

const maxSnapshotVerifyBucketConcurrency = 12

func (c *Controller) splitCandidateBuckets(extra ...string) ([]string, []string) {
	var priority []string
	var peers []string
	seen := make(map[string]bool)
	allowed := c.allowedBuckets()
	add := func(dst *[]string, b string, checkAllowlist bool) {
		b = strings.TrimSpace(b)
		if b == "" || seen[b] {
			return
		}
		if checkAllowlist && len(allowed) > 0 && !allowed[b] {
			return
		}
		seen[b] = true
		*dst = append(*dst, b)
	}
	for _, b := range extra {
		add(&priority, b, true)
	}
	if c != nil {
		add(&priority, c.localBucket, false)
		if gcs := c.currentGCSClient(); gcs != nil {
			add(&priority, gcs.Bucket, false)
		}
		add(&priority, parseBucketFromStorageURI(c.storageURI), false)
		for _, b := range c.ownedBucketList() {
			add(&priority, b, false)
		}
	}
	add(&priority, os.Getenv("GCS_LOCAL_BUCKET"), false)
	add(&priority, os.Getenv("GCS_BUCKET"), false)
	add(&priority, os.Getenv("S3_BUCKET"), false)
	for _, item := range strings.Split(os.Getenv("GCS_ALLOWED_BUCKETS"), ",") {
		add(&peers, item, false)
	}
	for _, item := range strings.Split(os.Getenv("S3_ALLOWED_BUCKETS"), ",") {
		add(&peers, item, false)
	}
	return priority, peers
}

func (c *Controller) candidateBuckets(extra ...string) []string {
	priority, peers := c.splitCandidateBuckets(extra...)
	return append(priority, peers...)
}

func (c *Controller) deleteSnapshotAcrossBucketsWithNS(ctx context.Context, ns, snapID string, extraBuckets ...string) (gcsstore.DeleteStats, error) {
	return c.deleteSnapshotAcrossBucketsForMigration(ctx, ns, snapID, nil, extraBuckets...)
}

// deleteSnapshotAcrossBucketsForMigration deletes snapID strictly across this cluster's
// owned buckets O (W U gcs.retiredBuckets). Peer restore buckets in A \ O (GCS_ALLOWED_BUCKETS /
// S3_ALLOWED_BUCKETS) are strictly read-only MultiKueue reference sources and never receive
// list or delete requests from this cluster.
func (c *Controller) deleteSnapshotAcrossBucketsForMigration(ctx context.Context, ns, snapID string, _ *unstructured.Unstructured, extraBuckets ...string) (gcsstore.DeleteStats, error) {
	targets := make([]string, 0, len(extraBuckets)+len(c.ownedBucketList()))
	targets = append(targets, extraBuckets...)
	targets = append(targets, c.ownedBucketList()...)
	return c.deleteSnapshotInOwnedBuckets(ctx, ns, snapID, targets)
}

// gangPinDeferredDeleteError reports that a snapshot deletion stayed fail-closed
// because gang pin verification returned an error (and no owned-bucket delete
// itself failed). Callers on the CR lifecycle path defer deletion asynchronously
// instead of blocking finalizers or Completed KindPod resets.
type gangPinDeferredDeleteError struct {
	err error
}

func (e *gangPinDeferredDeleteError) Error() string {
	return fmt.Sprintf("snapshot deletion deferred pending gang pin check: %v", e.err)
}

func (e *gangPinDeferredDeleteError) Unwrap() error {
	return e.err
}

// gangPinActiveDeleteError reports that completed-workload storage GC deferred
// because at least one recorded snapshot is actively pinned by gang state in an
// owned bucket (pinned && err == nil).
type gangPinActiveDeleteError struct {
	snapshotID string
}

func (e *gangPinActiveDeleteError) Error() string {
	return fmt.Sprintf("snapshot %s deletion deferred while pinned by active gang state", e.snapshotID)
}

// deleteSnapshotInNamespaceGuarded is the single controller choke point for
// deleting a snapshot from an owned bucket. It refuses non-owned peer buckets
// and fails closed whenever active gang state pins the snapshot or the pin
// check returns an error. When multi-node coordination is disabled, the gang
// pin check is a zero-overhead no-op.
func (c *Controller) deleteSnapshotInNamespaceGuarded(
	ctx context.Context,
	gcs *gcsstore.Client,
	bucket, ns, snapID string,
) (gcsstore.DeleteStats, bool, error) {
	var zero gcsstore.DeleteStats
	if c == nil || gcs == nil {
		return zero, false, nil
	}
	bucket = strings.TrimSpace(bucket)
	snapID = strings.TrimSpace(snapID)
	if bucket == "" || snapID == "" {
		return zero, false, nil
	}
	if !c.isOwnedBucket(bucket) {
		c.log.V(1).Info("Refusing snapshot deletion against non-owned peer bucket",
			"bucket", bucket,
			"namespace", ns,
			"snapshotID", snapID,
		)
		return zero, false, nil
	}
	if pinned, pinErr := c.isSnapshotPinnedByGangWithClient(ctx, gcs, bucket, ns, snapID); pinned || pinErr != nil {
		c.log.Info("Skipping snapshot deletion because snapshot is pinned by active gang state",
			"bucket", bucket,
			"namespace", ns,
			"snapshotID", snapID,
			"error", pinErr,
		)
		return zero, true, pinErr
	}
	st, err := gcs.WithBucket(bucket).DeleteSnapshotInNamespace(ctx, ns, snapID, c.log)
	return st, false, err
}

// deleteSnapshotInOwnedBuckets deletes snapID strictly in the subset of candidateBuckets
// that belong to this cluster's owned bucket set O. Peer buckets in A \ O are skipped.
func (c *Controller) deleteSnapshotInOwnedBuckets(ctx context.Context, ns, snapID string, candidateBuckets []string) (gcsstore.DeleteStats, error) {
	stats, _, err := c.deleteSnapshotInOwnedBucketsWithPinStatus(ctx, ns, snapID, candidateBuckets)
	return stats, err
}

// deleteSnapshotInOwnedBucketsWithPinStatus behaves like deleteSnapshotInOwnedBuckets
// and additionally returns pinnedSkipped=true whenever any owned bucket was skipped
// because of an active positive gang pin (pinned && err == nil).
func (c *Controller) deleteSnapshotInOwnedBucketsWithPinStatus(ctx context.Context, ns, snapID string, candidateBuckets []string) (gcsstore.DeleteStats, bool, error) {
	var total gcsstore.DeleteStats
	snapID = strings.TrimSpace(snapID)
	if snapID != "" {
		c.invalidateCommittedSnapshotCache(snapID)
	}
	gcs := c.currentGCSClient()
	if gcs == nil || snapID == "" {
		return total, false, nil
	}
	owned := c.ownedBuckets()
	var targets []string
	seen := make(map[string]bool, len(candidateBuckets))
	for _, raw := range candidateBuckets {
		b := strings.TrimSpace(raw)
		if b == "" || !owned[b] || seen[b] {
			continue
		}
		seen[b] = true
		targets = append(targets, b)
	}
	var firstOwnedErr error
	var firstPinErr error
	pinnedSkipped := false
	for _, bkt := range targets {
		st, pinned, err := c.deleteSnapshotInNamespaceGuarded(ctx, gcs, bkt, ns, snapID)
		if pinned || err != nil {
			if err != nil {
				if pinned {
					if firstPinErr == nil {
						firstPinErr = err
					}
				} else if firstOwnedErr == nil {
					firstOwnedErr = err
				}
			} else {
				pinnedSkipped = true
			}
			continue
		}
		total.DeletedObjects += st.DeletedObjects
		total.ReclaimedBytes += st.ReclaimedBytes
	}
	if firstOwnedErr != nil {
		return total, pinnedSkipped, firstOwnedErr
	}
	if firstPinErr != nil {
		return total, pinnedSkipped, &gangPinDeferredDeleteError{err: firstPinErr}
	}
	return total, pinnedSkipped, nil
}

func (c *Controller) inspectSnapshotProgressAcrossBuckets(ctx context.Context, ns, snapID, preferredContainer string, extraBuckets ...string) *gcsstore.SnapshotProgress {
	gcs := c.currentGCSClient()
	if gcs == nil || strings.TrimSpace(snapID) == "" {
		return nil
	}
	cont := cmp.Or(strings.TrimSpace(preferredContainer), "trainer")
	var best *gcsstore.SnapshotProgress
	for _, bkt := range c.candidateBuckets(extraBuckets...) {
		prog, err := gcs.WithBucket(bkt).WithNamespace(ns).InspectSnapshotProgress(ctx, snapID, cont)
		if err == nil && prog != nil && prog.UploadedObjects > 0 {
			if best == nil || prog.UploadedBytes >= best.UploadedBytes {
				best = prog
			}
		}
	}
	return best
}

func isValidNamespaceLogicalKey(ns, logicalKey string) bool {
	ns = strings.TrimSpace(ns)
	logicalKey = strings.TrimSpace(logicalKey)
	if ns == "" || strings.Contains(ns, "/") || !strings.HasPrefix(logicalKey, ns+"/") {
		return false
	}
	if len(strings.TrimSpace(logicalKey[len(ns)+1:])) == 0 {
		return false
	}
	if strings.Contains(logicalKey, "..") {
		return false
	}
	return true
}

func validatedCRLogicalKey(sm *unstructured.Unstructured, fallbackKey string) (string, bool) {
	if sm == nil {
		return "", false
	}
	rawKey, _, _ := unstructured.NestedString(sm.Object, "spec", "logicalKey")
	rawKey = strings.TrimSpace(rawKey)
	ns := strings.TrimSpace(sm.GetNamespace())
	if rawKey == "" {
		candidate := strings.TrimSpace(fallbackKey)
		if candidate == "" && ns != "" && strings.TrimSpace(sm.GetName()) != "" {
			candidate = ns + "/" + strings.TrimSpace(sm.GetName())
		}
		if !isValidNamespaceLogicalKey(ns, candidate) {
			return "", false
		}
		return candidate, true
	}
	if !isValidNamespaceLogicalKey(ns, rawKey) {
		return "", false
	}
	return rawKey, true
}

// reconstructWorkloadStateSlotFromStatus rebuilds the active WorkloadStateSlot
// from Hibernaut status so controller syncs preserve retry charges even if an
// earlier agent write failed. Exhausted is set strictly on the global attempt cap
// or SecurityFingerprintMismatch, never on cluster-local skew or interruptions.
func reconstructWorkloadStateSlotFromStatus(
	sm *unstructured.Unstructured,
	lastSnap, snapBucket, prevSnap, prevSnapBucket string,
	now time.Time,
	excludedSnapshotIDs ...string,
) *gcsstore.WorkloadStateSlot {
	if sm == nil || sm.Object == nil {
		return nil
	}
	last := strings.TrimSpace(lastSnap)
	prev := strings.TrimSpace(prevSnap)
	restoreTarget, _, _ := unstructured.NestedString(sm.Object, "status", "restoreTargetSnapshotID")
	activeRestore, _, _ := unstructured.NestedString(sm.Object, "status", "activeRestoreSnapshotID")
	restoreTarget = strings.TrimSpace(restoreTarget)
	activeRestore = strings.TrimSpace(activeRestore)
	if restoreTarget != "" && restoreTarget != last && restoreTarget != prev {
		return nil
	}
	slotSnap := last
	slotBkt := strings.TrimSpace(snapBucket)
	if prev != "" && prev != last && (restoreTarget == prev || (restoreTarget == "" && activeRestore == prev)) {
		slotSnap = prev
		slotBkt = strings.TrimSpace(prevSnapBucket)
	}
	if slotSnap == "" {
		return nil
	}
	for _, ex := range excludedSnapshotIDs {
		if strings.TrimSpace(ex) == slotSnap {
			return nil
		}
	}
	phase, _, _ := unstructured.NestedString(sm.Object, "status", "phase")
	origPhase := strings.TrimSpace(phase)
	if origPhase == "Resumed" && !now.IsZero() {
		if rawLTT, _, _ := unstructured.NestedString(sm.Object, "status", "lastTransitionTime"); strings.TrimSpace(rawLTT) != "" {
			if ltt, err := time.Parse(time.RFC3339Nano, strings.TrimSpace(rawLTT)); err == nil && now.Sub(ltt) >= 45*time.Second {
				// Avoid re-injecting stale cached counters near or after the agent's 60s healthy reset.
				return nil
			}
		}
	}
	attempts, _, _ := unstructured.NestedInt64(sm.Object, "status", "restoreAttempts")
	interruptions, _, _ := unstructured.NestedInt64(sm.Object, "status", "restoreInterruptions")
	crashes, _, _ := unstructured.NestedInt64(sm.Object, "status", "postRestoreCrashCount")
	attempts = max(0, attempts)
	interruptions = max(0, interruptions)
	crashes = max(0, crashes)
	failureReason, _, _ := unstructured.NestedString(sm.Object, "status", "failureReason")
	failureReason = strings.TrimSpace(failureReason)
	exhaustedSnap, _, _ := unstructured.NestedString(sm.Object, "status", "exhaustedSnapshotID")
	exhaustedSnap = strings.TrimSpace(exhaustedSnap)

	exhausted := false
	reason := ""
	if failureReason == workload.EventReasonSecurityFingerprintMismatch &&
		(exhaustedSnap == "" || exhaustedSnap == slotSnap || (slotSnap == prev && origPhase == "Failed" && exhaustedSnap == last)) {
		exhausted = true
		reason = workload.EventReasonSecurityFingerprintMismatch
	} else if attempts >= gcsstore.MaxGlobalRestoreAttemptsPerSnapshot {
		exhausted = true
		reason = cmp.Or(failureReason, "global-attempts-exhausted")
	} else if failureReason != "" {
		reason = failureReason
	}
	if attempts == 0 && interruptions == 0 && crashes == 0 && !exhausted {
		return nil
	}
	return &gcsstore.WorkloadStateSlot{
		SnapshotID:            slotSnap,
		Bucket:                slotBkt,
		Attempts:              attempts,
		Interruptions:         interruptions,
		PostRestoreCrashCount: crashes,
		Exhausted:             exhausted,
		Reason:                reason,
	}
}

func isSnapshotIDExcluded(id string, excludedSnapshotIDs []string) bool {
	for _, ex := range excludedSnapshotIDs {
		if strings.TrimSpace(ex) == id {
			return true
		}
	}
	return false
}

// reconstructWorkloadStateSlotsFromStatus rebuilds the active slot from sm's
// original status.phase and, when sm is in an active N-1 fallback
// (Migrating/Suspended/Restoring) with exhaustedSnapshotID == lastSnapshotID,
// also emits a globally exhausted slot for lastSnapshotID floored to the global
// attempt cap (even when the N-1 counters are still zero). Terminal Failed and
// ColdRestart phases never synthesize that second slot because their
// exhaustedSnapshotID can reflect a cluster-local halt.
func reconstructWorkloadStateSlotsFromStatus(
	sm *unstructured.Unstructured,
	lastSnap, snapBucket, prevSnap, prevSnapBucket string,
	now time.Time,
	excludedSnapshotIDs ...string,
) []gcsstore.WorkloadStateSlot {
	if sm == nil || sm.Object == nil {
		return nil
	}
	last := strings.TrimSpace(lastSnap)
	prev := strings.TrimSpace(prevSnap)
	restoreTarget, _, _ := unstructured.NestedString(sm.Object, "status", "restoreTargetSnapshotID")
	restoreTarget = strings.TrimSpace(restoreTarget)
	exhaustedSnap, _, _ := unstructured.NestedString(sm.Object, "status", "exhaustedSnapshotID")
	exhaustedSnap = strings.TrimSpace(exhaustedSnap)
	phase, _, _ := unstructured.NestedString(sm.Object, "status", "phase")
	origPhase := strings.TrimSpace(phase)

	var slots []gcsstore.WorkloadStateSlot
	isActiveFallbackPhase := origPhase == "Migrating" || origPhase == "Suspended" || origPhase == "Restoring"
	if isActiveFallbackPhase && last != "" && prev != "" && prev != last &&
		restoreTarget == prev && exhaustedSnap == last &&
		!isSnapshotIDExcluded(last, excludedSnapshotIDs) {
		slots = append(slots, gcsstore.WorkloadStateSlot{
			SnapshotID: last,
			Bucket:     strings.TrimSpace(snapBucket),
			Attempts:   gcsstore.MaxGlobalRestoreAttemptsPerSnapshot,
			Exhausted:  true,
			Reason:     "global-attempts-exhausted",
		})
	}
	if active := reconstructWorkloadStateSlotFromStatus(sm, lastSnap, snapBucket, prevSnap, prevSnapBucket, now, excludedSnapshotIDs...); active != nil {
		slots = append(slots, *active)
	}
	return slots
}

func formatWorkloadStateSlotSignature(slots []gcsstore.WorkloadStateSlot) string {
	if len(slots) == 0 {
		return ""
	}
	parts := make([]string, len(slots))
	for i, slot := range slots {
		parts[i] = fmt.Sprintf("%s|%s|%d|%d|%d|%t|%s",
			slot.SnapshotID, slot.Bucket, slot.Attempts, slot.Interruptions, slot.PostRestoreCrashCount, slot.Exhausted, slot.Reason)
	}
	return strings.Join(parts, ";")
}

func workloadStateSlotSignature(sm *unstructured.Unstructured, now time.Time) string {
	if sm == nil || sm.Object == nil {
		return ""
	}
	lastSnap, _, _ := unstructured.NestedString(sm.Object, "status", "lastSnapshotID")
	snapBucket, _, _ := unstructured.NestedString(sm.Object, "status", "snapshotBucket")
	prevSnap, _, _ := unstructured.NestedString(sm.Object, "status", "previousSnapshotID")
	prevSnapBucket, _, _ := unstructured.NestedString(sm.Object, "status", "previousSnapshotBucket")
	return formatWorkloadStateSlotSignature(reconstructWorkloadStateSlotsFromStatus(sm, lastSnap, snapBucket, prevSnap, prevSnapBucket, now))
}

func parseHibernautStatusTime(sm *unstructured.Unstructured, field string) time.Time {
	if sm == nil || sm.Object == nil {
		return time.Time{}
	}
	raw, _, _ := unstructured.NestedString(sm.Object, "status", field)
	if raw = strings.TrimSpace(raw); raw == "" {
		return time.Time{}
	}
	ts, err := time.Parse(time.RFC3339Nano, raw)
	if err != nil {
		return time.Time{}
	}
	return ts
}

func hasOnlyInheritedRestoreAttempts(sm *unstructured.Unstructured) bool {
	if sm == nil || sm.Object == nil {
		return false
	}
	anns := sm.GetAnnotations()
	baseSnap := strings.TrimSpace(anns[workload.AnnotationHydratedRestoreSnapshot])
	baseAttRaw := strings.TrimSpace(anns[workload.AnnotationHydratedRestoreAttempts])
	if baseSnap == "" || baseAttRaw == "" {
		return false
	}
	baseAtt, err := strconv.ParseInt(baseAttRaw, 10, 64)
	if err != nil || baseAtt < 0 {
		return false
	}
	lastSnap, _, _ := unstructured.NestedString(sm.Object, "status", "lastSnapshotID")
	prevSnap, _, _ := unstructured.NestedString(sm.Object, "status", "previousSnapshotID")
	restoreTarget, _, _ := unstructured.NestedString(sm.Object, "status", "restoreTargetSnapshotID")
	activeRestore, _, _ := unstructured.NestedString(sm.Object, "status", "activeRestoreSnapshotID")
	lastSnap = strings.TrimSpace(lastSnap)
	prevSnap = strings.TrimSpace(prevSnap)
	restoreTarget = strings.TrimSpace(restoreTarget)
	activeRestore = strings.TrimSpace(activeRestore)
	activeSnap := cmp.Or(restoreTarget, lastSnap)
	if restoreTarget == "" && prevSnap != "" && prevSnap != lastSnap && activeRestore == prevSnap {
		activeSnap = prevSnap
	}
	if activeSnap == "" || baseSnap != activeSnap {
		return false
	}
	attempts, _, _ := unstructured.NestedInt64(sm.Object, "status", "restoreAttempts")
	return max(0, attempts) == baseAtt
}

type workloadStateSyncOptions struct {
	allowEmptySnapshot         bool
	pendingPrevSlotOnly        bool
	verifyLiveSelection        bool
	phaseOverride              string
	newSnapshotCommit          bool
	excludedSnapshotIDs        []string
	preTransitionTime          time.Time
	preTransitionUID           types.UID
	preTransitionHydratedEpoch uint64
	preTransitionChargeSig     string
}

func hibernautMigKey(sm *unstructured.Unstructured) string {
	if sm == nil {
		return ""
	}
	ns, name := strings.TrimSpace(sm.GetNamespace()), strings.TrimSpace(sm.GetName())
	if ns == "" || name == "" {
		return ""
	}
	return ns + "/" + name
}

func parseHydratedResetEpoch(sm *unstructured.Unstructured) uint64 {
	if sm == nil {
		return 0
	}
	raw := strings.TrimSpace(sm.GetAnnotations()[workload.AnnotationHydratedResetEpoch])
	if raw == "" {
		return 0
	}
	parsed, err := strconv.ParseUint(raw, 10, 64)
	if err != nil {
		return 0
	}
	return parsed
}

// workloadStateRawChargeSignature returns a phase-independent fingerprint of
// the CR's raw snapshot selection and restore charge fields so pre-transition
// timestamp carry survives the 45s Resumed filter and active-fallback phase
// transitions while expiring on any charge, selection, or new restore change.
func workloadStateRawChargeSignature(sm *unstructured.Unstructured) string {
	if sm == nil || sm.Object == nil {
		return ""
	}
	getStr := func(field string) string {
		v, _, _ := unstructured.NestedString(sm.Object, "status", field)
		return strings.TrimSpace(v)
	}
	attempts, _, _ := unstructured.NestedInt64(sm.Object, "status", "restoreAttempts")
	interruptions, _, _ := unstructured.NestedInt64(sm.Object, "status", "restoreInterruptions")
	crashes, _, _ := unstructured.NestedInt64(sm.Object, "status", "postRestoreCrashCount")
	return strings.Join([]string{
		getStr("lastSnapshotID"),
		getStr("snapshotBucket"),
		getStr("previousSnapshotID"),
		getStr("previousSnapshotBucket"),
		getStr("restoreTargetSnapshotID"),
		getStr("activeRestoreSnapshotID"),
		getStr("activeRestoreStartedAt"),
		getStr("exhaustedSnapshotID"),
		strconv.FormatInt(max(0, attempts), 10),
		strconv.FormatInt(max(0, interruptions), 10),
		strconv.FormatInt(max(0, crashes), 10),
		getStr("failureReason"),
		getStr("lastRestoreFailureTime"),
	}, "\x00")
}

func hasPhaseGatedWorkloadStateCharge(sm *unstructured.Unstructured) bool {
	if sm == nil || sm.Object == nil {
		return false
	}
	last, _, _ := unstructured.NestedString(sm.Object, "status", "lastSnapshotID")
	prev, _, _ := unstructured.NestedString(sm.Object, "status", "previousSnapshotID")
	restoreTarget, _, _ := unstructured.NestedString(sm.Object, "status", "restoreTargetSnapshotID")
	activeRestore, _, _ := unstructured.NestedString(sm.Object, "status", "activeRestoreSnapshotID")
	exhaustedSnap, _, _ := unstructured.NestedString(sm.Object, "status", "exhaustedSnapshotID")
	failureReason, _, _ := unstructured.NestedString(sm.Object, "status", "failureReason")
	last = strings.TrimSpace(last)
	prev = strings.TrimSpace(prev)
	restoreTarget = strings.TrimSpace(restoreTarget)
	activeRestore = strings.TrimSpace(activeRestore)
	exhaustedSnap = strings.TrimSpace(exhaustedSnap)
	failureReason = strings.TrimSpace(failureReason)
	if last != "" && prev != "" && prev != last && exhaustedSnap == last {
		if restoreTarget == prev {
			return true
		}
		if failureReason == workload.EventReasonSecurityFingerprintMismatch && restoreTarget == "" && activeRestore == prev {
			return true
		}
	}
	return false
}

func isRawZeroWorkloadState(sm *unstructured.Unstructured) bool {
	if sm == nil || sm.Object == nil {
		return false
	}
	return workloadStateSlotSignature(sm, time.Time{}) == "" && !hasPhaseGatedWorkloadStateCharge(sm)
}

func (c *Controller) clearSuppressionOnZeroReset(ctx context.Context, dyn dynamic.Interface, migKey string, sm *unstructured.Unstructured, alreadyLive, boundGet bool) (*unstructured.Unstructured, bool, bool) {
	if c == nil || migKey == "" || sm == nil || sm.Object == nil {
		return nil, false, false
	}
	supp, hasSupp, pre, hasPre := c.snapshotSuppressionEntries(migKey)
	if !hasSupp && !hasPre {
		return nil, false, false
	}
	if !isRawZeroWorkloadState(sm) {
		return nil, false, false
	}
	var live *unstructured.Unstructured
	if !alreadyLive && !isNilDynamicClient(dyn) {
		ns, name := strings.TrimSpace(sm.GetNamespace()), strings.TrimSpace(sm.GetName())
		if ns == "" || name == "" {
			return nil, false, false
		}
		baseCtx := ctx
		if baseCtx == nil {
			baseCtx = context.Background()
		}
		getCtx := baseCtx
		if boundGet {
			var cancel context.CancelFunc
			getCtx, cancel = context.WithTimeout(baseCtx, pruneHydrationLiveGetBudget)
			defer cancel()
		}
		var gErr error
		live, gErr = dyn.Resource(hibernautGVR).Namespace(ns).Get(getCtx, name, metav1.GetOptions{})
		if gErr != nil || live == nil {
			return nil, false, apierrors.IsNotFound(gErr)
		}
		if hibernautUIDChanged(sm.GetUID(), live.GetUID()) {
			return live, true, false
		}
		if !isRawZeroWorkloadState(live) {
			return live, false, false
		}
	}
	c.clearSuppressionEntriesIfUnchanged(migKey, supp, hasSupp, pre, hasPre)
	return live, false, false
}

// recordPhaseOnlyTransition records the pre-update lastTransitionTime against
// the resourceVersion-checked post-update CR before any object-storage I/O,
// preserving the earliest timestamp across consecutive phase-only updates.
func (c *Controller) recordPhaseOnlyTransition(preUID types.UID, preTS time.Time, updated *unstructured.Unstructured) workloadStateSyncOptions {
	if c == nil || updated == nil || updated.Object == nil {
		return workloadStateSyncOptions{}
	}
	updUID := updated.GetUID()
	if (preUID != "" || updUID != "") && updUID != preUID {
		return workloadStateSyncOptions{}
	}
	migKey := hibernautMigKey(updated)
	if isRawZeroWorkloadState(updated) {
		c.clearPendingPreTransition(migKey)
		return workloadStateSyncOptions{}
	}
	hydratedEpoch := parseHydratedResetEpoch(updated)
	chargeSig := workloadStateRawChargeSignature(updated)
	effTS := preTS
	if !preTS.IsZero() {
		effTS = c.recordPendingPreTransition(migKey, updUID, hydratedEpoch, chargeSig, preTS)
	} else if carried, ok := c.matchPendingPreTransition(migKey, updUID, hydratedEpoch, chargeSig); ok {
		effTS = carried
	}
	if effTS.IsZero() {
		return workloadStateSyncOptions{}
	}
	return workloadStateSyncOptions{
		preTransitionTime:          effTS,
		preTransitionUID:           updUID,
		preTransitionHydratedEpoch: hydratedEpoch,
		preTransitionChargeSig:     chargeSig,
	}
}

type workloadStateSyncResult struct {
	epochSuperseded    bool
	syncedSlotSig      string
	skipped            bool
	notFound           bool
	logicalKeyMismatch bool
	signed             bool
	liveSM             *unstructured.Unstructured
}

func (c *Controller) syncWorkloadStateToGCS(ctx context.Context, sm *unstructured.Unstructured, logicalKey string) error {
	return c.syncWorkloadStateToGCSAllowEmpty(ctx, sm, logicalKey, false)
}

func (c *Controller) syncWorkloadStateToGCSAllowEmpty(ctx context.Context, sm *unstructured.Unstructured, logicalKey string, allowEmptySnapshot bool, excludedSnapshotIDs ...string) error {
	_, err := c.syncWorkloadStateToGCSWithOptions(ctx, sm, logicalKey, workloadStateSyncOptions{
		allowEmptySnapshot:  allowEmptySnapshot,
		excludedSnapshotIDs: excludedSnapshotIDs,
	})
	return err
}

func (c *Controller) syncWorkloadStateToGCSChecked(ctx context.Context, sm *unstructured.Unstructured, origUID types.UID, logicalKey string) (*unstructured.Unstructured, bool) {
	return c.syncWorkloadStateToGCSAllowEmptyChecked(ctx, sm, origUID, logicalKey, false)
}

func (c *Controller) syncWorkloadStateToGCSAllowEmptyChecked(ctx context.Context, sm *unstructured.Unstructured, origUID types.UID, logicalKey string, allowEmptySnapshot bool, excludedSnapshotIDs ...string) (*unstructured.Unstructured, bool) {
	res, _ := c.syncWorkloadStateToGCSWithOptions(ctx, sm, logicalKey, workloadStateSyncOptions{
		allowEmptySnapshot:  allowEmptySnapshot,
		excludedSnapshotIDs: excludedSnapshotIDs,
	})
	if res.notFound {
		return nil, true
	}
	if res.liveSM != nil && hibernautUIDChanged(origUID, res.liveSM.GetUID()) {
		return res.liveSM, true
	}
	if res.logicalKeyMismatch {
		return cmp.Or(res.liveSM, sm), true
	}
	return nil, false
}

func (c *Controller) syncWorkloadStateToGCSWithOptions(ctx context.Context, sm *unstructured.Unstructured, logicalKey string, opts workloadStateSyncOptions) (workloadStateSyncResult, error) {
	gcs := c.currentGCSClient()
	if gcs == nil || sm == nil {
		return workloadStateSyncResult{skipped: true}, nil
	}
	explicitArgKey := strings.TrimSpace(logicalKey)
	var ok bool
	if explicitArgKey != "" {
		logicalKey, ok = explicitArgKey, isValidNamespaceLogicalKey(sm.GetNamespace(), explicitArgKey)
	} else {
		logicalKey, ok = validatedCRLogicalKey(sm, "")
	}
	if !ok {
		c.log.Info("Refusing to sync WorkloadState for cross-namespace or invalid logicalKey",
			"hibernaut", sm.GetName(),
			"namespace", sm.GetNamespace(),
			"logicalKey", logicalKey,
		)
		return workloadStateSyncResult{skipped: true, logicalKeyMismatch: true}, nil
	}
	migKey := hibernautMigKey(sm)
	logKeyMismatch := func(cur *unstructured.Unstructured, crKey string) {
		if migKey != "" && !c.allowRateLimitedWarning("workload-state-sync:"+migKey+"/key-mismatch", 10*time.Minute) {
			return
		}
		if crKey == "" {
			raw, _, _ := unstructured.NestedString(cur.Object, "spec", "logicalKey")
			crKey = strings.TrimSpace(raw)
		}
		c.log.Info("Skipping WorkloadState sync because logicalKey does not match valid CR logicalKey",
			"hibernaut", cur.GetName(),
			"namespace", cur.GetNamespace(),
			"logicalKey", logicalKey,
			"crLogicalKey", crKey,
		)
	}
	if explicitArgKey != "" && !opts.verifyLiveSelection {
		if crKey, crOK := validatedCRLogicalKey(sm, explicitArgKey); !crOK || crKey != explicitArgKey {
			logKeyMismatch(sm, crKey)
			return workloadStateSyncResult{skipped: true, logicalKeyMismatch: true}, nil
		}
	}

	recordSyncErr := func(cur *unstructured.Unstructured, err error) error {
		metrics.RecordWorkloadStateSyncFailure("controller")
		c.log.Error(err, "Failed to persist WorkloadState to object storage",
			"provider", storageLabelForClient(gcs),
			"hibernaut", cur.GetName(),
			"namespace", cur.GetNamespace(),
			"logicalKey", logicalKey,
			"bucket", gcs.Bucket,
		)
		if c.canEmitEvents() && c.allowRateLimitedWarning("workload-state-sync:"+cur.GetNamespace()+"/"+cur.GetName(), 10*time.Minute) {
			baseCtx := ctx
			if baseCtx == nil {
				baseCtx = context.Background()
			}
			evCtx, cancelEv := context.WithTimeout(context.WithoutCancel(baseCtx), 5*time.Second)
			msg := fmt.Sprintf("Failed to sync WorkloadState (%s) to %s://%s: %v", logicalKey, storageSchemeForClient(gcs), gcs.Bucket, err)
			c.emitEvent(evCtx, corev1.EventTypeWarning, events.ReasonWorkloadStateSyncFailed, msg, events.RefFromUnstructured(cur, "hibernaut.gke.io/v1alpha1", "Hibernaut"))
			cancelEv()
		}
		return err
	}

	signed := len(gcs.ManifestHMACKey) > 0
	type preparedState struct {
		ws           gcsstore.WorkloadState
		slots        []gcsstore.WorkloadStateSlot
		slotSig      string
		empty        bool
		prevSlotOnly bool
	}
	prepare := func(cur *unstructured.Unstructured, nowUTC time.Time) preparedState {
		lastSnap, _, _ := unstructured.NestedString(cur.Object, "status", "lastSnapshotID")
		prevSnap, _, _ := unstructured.NestedString(cur.Object, "status", "previousSnapshotID")
		prevSlotOnly := false
		if strings.TrimSpace(lastSnap) == "" {
			if opts.pendingPrevSlotOnly && !opts.allowEmptySnapshot {
				if !signed || strings.TrimSpace(prevSnap) == "" {
					return preparedState{empty: true}
				}
				prevSlotOnly = true
			} else if !opts.allowEmptySnapshot {
				return preparedState{empty: true}
			}
		}
		rawSnapBucket, _, _ := unstructured.NestedString(cur.Object, "status", "snapshotBucket")
		snapBucket := rawSnapBucket
		lastSnapCreatedAt, _, _ := unstructured.NestedString(cur.Object, "status", "lastSnapshotCreatedAt")
		prevSnapBucket, _, _ := unstructured.NestedString(cur.Object, "status", "previousSnapshotBucket")
		prevSnapCreatedAt, _, _ := unstructured.NestedString(cur.Object, "status", "previousSnapshotCreatedAt")
		containerName, _, _ := unstructured.NestedString(cur.Object, "status", "containerName")
		if strings.TrimSpace(lastSnap) != "" && (strings.TrimSpace(containerName) == "" || strings.TrimSpace(snapBucket) == "") {
			if resolvedCont, resolvedBkt, resolved := c.resolveCommittedSnapshotContainerAndBucket(ctx, cur, lastSnap, containerName, snapBucket); resolved {
				if strings.TrimSpace(containerName) == "" {
					containerName = resolvedCont
				}
				if strings.TrimSpace(snapBucket) == "" {
					snapBucket = resolvedBkt
				}
			}
		}
		phase, _, _ := unstructured.NestedString(cur.Object, "status", "phase")
		outPhase := cmp.Or(strings.TrimSpace(opts.phaseOverride), phase)
		activeRestoreSnap, _, _ := unstructured.NestedString(cur.Object, "status", "activeRestoreSnapshotID")
		preempts, _, _ := unstructured.NestedInt64(cur.Object, "status", "preemptionCount")
		coldRestarts, _, _ := unstructured.NestedInt64(cur.Object, "status", "coldRestartCount")
		wlKind, _, _ := unstructured.NestedString(cur.Object, "spec", "workloadKind")
		wlName, _, _ := unstructured.NestedString(cur.Object, "spec", "workloadName")
		fb, _, _ := unstructured.NestedString(cur.Object, "spec", "fallbackPolicy")
		prebuiltWL, _, _ := unstructured.NestedString(cur.Object, "spec", "prebuiltWorkloadName")
		if strings.TrimSpace(prebuiltWL) == "" {
			prebuiltWL = extractPrebuiltWorkloadName(cur.GetLabels(), cur.GetAnnotations())
		}
		explicitKeyFlag, hasExplicitFlag, _ := unstructured.NestedBool(cur.Object, "spec", "explicitWorkloadKey")
		if !hasExplicitFlag {
			explicitKeyFlag = workload.HasExplicitWorkloadKey(cur)
		}
		specFP, _, _ := unstructured.NestedString(cur.Object, "spec", "specFingerprint")
		_, _, smOwnerUID := hibernautParentWorkload(cur)
		var ext *gcsstore.WorkloadStateExt
		if wlKind == workload.KindDeployment && (strings.TrimSpace(lastSnap) != "" || prevSlotOnly || strings.EqualFold(strings.TrimSpace(outPhase), "Failed")) {
			if th2 := strings.TrimSpace(cur.GetAnnotations()[workload.AnnotationTemplateHashV2]); workload.IsValidTemplateHashV2(th2) {
				ext = &gcsstore.WorkloadStateExt{
					V:              gcsstore.WorkloadStateExtVersion,
					TemplateHashV2: th2,
				}
			}
		}
		// Always reconstruct slots against cur's original status.phase (never phaseOverride).
		slots := reconstructWorkloadStateSlotsFromStatus(cur, lastSnap, snapBucket, prevSnap, prevSnapBucket, nowUTC, opts.excludedSnapshotIDs...)
		if prevSlotOnly && len(slots) == 0 {
			return preparedState{empty: true}
		}
		rawSig := formatWorkloadStateSlotSignature(reconstructWorkloadStateSlotsFromStatus(cur, lastSnap, rawSnapBucket, prevSnap, prevSnapBucket, nowUTC))
		return preparedState{
			ws: gcsstore.WorkloadState{
				LogicalKey:                logicalKey,
				Namespace:                 cur.GetNamespace(),
				WorkloadKind:              wlKind,
				WorkloadName:              wlName,
				HibernautUID:              strings.TrimSpace(string(cur.GetUID())),
				OwnerUID:                  strings.TrimSpace(string(smOwnerUID)),
				PrebuiltWorkloadName:      strings.TrimSpace(prebuiltWL),
				ExplicitWorkloadKey:       explicitKeyFlag,
				SpecFingerprint:           strings.TrimSpace(specFP),
				ContainerName:             containerName,
				LastSnapshotID:            lastSnap,
				SnapshotBucket:            snapBucket,
				LastSnapshotCreatedAt:     strings.TrimSpace(lastSnapCreatedAt),
				PreviousSnapshotID:        prevSnap,
				PreviousSnapshotBucket:    prevSnapBucket,
				PreviousSnapshotCreatedAt: strings.TrimSpace(prevSnapCreatedAt),
				ActiveRestoreSnapshotID:   strings.TrimSpace(activeRestoreSnap),
				Phase:                     outPhase,
				PreemptionCount:           preempts,
				ColdRestartCount:          coldRestarts,
				FallbackPolicy:            fb,
				UpdatedAt:                 nowUTC,
				Ext:                       ext,
			},
			slots:        slots,
			slotSig:      rawSig,
			prevSlotOnly: prevSlotOnly,
		}
	}

	syncDyn := c.dynClient
	if isNilDynamicClient(syncDyn) {
		syncDyn = c.webhookDynamicClient()
	}
	if isNilDynamicClient(syncDyn) {
		syncDyn = nil
	}

	prep := prepare(sm, c.now().UTC())
	if prep.empty {
		if live, replaced, notFound := c.clearSuppressionOnZeroReset(ctx, syncDyn, migKey, sm, false, opts.verifyLiveSelection); replaced || notFound {
			return workloadStateSyncResult{skipped: true, notFound: notFound, liveSM: live}, nil
		}
		return workloadStateSyncResult{skipped: true}, nil
	}
	if opts.verifyLiveSelection && (syncDyn == nil || migKey == "") {
		reason := "dynamic client unavailable"
		if syncDyn != nil {
			reason = "missing namespace or name"
		}
		return workloadStateSyncResult{}, recordSyncErr(sm, fmt.Errorf("re-read Hibernaut %s/%s for live selection verification: %s", sm.GetNamespace(), sm.GetName(), reason))
	}
	getLive := func() (*unstructured.Unstructured, error) {
		baseCtx := ctx
		if baseCtx == nil {
			baseCtx = context.Background()
		}
		if !opts.verifyLiveSelection {
			return syncDyn.Resource(hibernautGVR).Namespace(sm.GetNamespace()).Get(baseCtx, sm.GetName(), metav1.GetOptions{})
		}
		getCtx, cancel := context.WithTimeout(baseCtx, pruneHydrationLiveGetBudget)
		defer cancel()
		return syncDyn.Resource(hibernautGVR).Namespace(sm.GetNamespace()).Get(getCtx, sm.GetName(), metav1.GetOptions{})
	}

	origLastSnap := strings.TrimSpace(prep.ws.LastSnapshotID)
	origPrevSlotOnly := prep.prevSlotOnly
	origPrevSnap := strings.TrimSpace(prep.ws.PreviousSnapshotID)
	origPrevBucket := strings.TrimSpace(prep.ws.PreviousSnapshotBucket)
	var observedLiveSM *unstructured.Unstructured
	hasExcluded := false
	for _, ex := range opts.excludedSnapshotIDs {
		if strings.TrimSpace(ex) != "" {
			hasExcluded = true
			break
		}
	}
	deliberateClear := opts.allowEmptySnapshot || hasExcluded
	// resolveObservedPendingCommit compares and deletes only the exact pending
	// commit entry observed before reading cur so a concurrently recorded newer
	// intent is never deleted or acknowledged. Another UID's entry is deleted
	// only when cur was confirmed live from the API server.
	resolveObservedPendingCommit := func(cur *unstructured.Unstructured, curLastSnap string, entry pendingSnapshotCommit, hadEntry, allowOtherUIDDelete bool) (commit bool, deferSkip bool) {
		curLast := strings.TrimSpace(curLastSnap)
		commit = opts.newSnapshotCommit && curLast == origLastSnap
		if migKey == "" {
			return commit, false
		}
		curInProg, _, _ := unstructured.NestedString(cur.Object, "status", "inProgressSnapshotID")
		curInProg = strings.TrimSpace(curInProg)
		if hadEntry {
			if entry.uid == cur.GetUID() && entry.snapshotID == curLast {
				commit = true
			} else if entry.uid == cur.GetUID() && curInProg != "" && entry.snapshotID == curInProg {
				return commit, !deliberateClear
			} else if entry.uid == cur.GetUID() || allowOtherUIDDelete {
				c.clearPendingNewSnapshotCommit(migKey, entry.uid, entry.snapshotID)
			}
		}
		if latest, hasLatest := c.getPendingNewSnapshotCommit(migKey); hasLatest {
			if latest.uid == cur.GetUID() && latest.snapshotID == curLast {
				commit = true
			} else if (!hadEntry || latest != entry) && (latest.uid != cur.GetUID() || latest.snapshotID != curLast) {
				return commit, !deliberateClear
			}
		}
		return commit, false
	}
	fixedEpoch := false
	existingHasExt := false
	onlyIfExists := false
	securitySlotOnly := false
	newCommitResolved := false
	resolvedNewCommit := false
	evaluatedSlots := false
	var observedEpoch uint64

	// Hoist suppression presence and re-OR it below so skipping the zero-slot
	// pre-GET cannot race with a concurrent clear into a 0-GET save.
	_, initHasSupp, _, initHasPre := c.snapshotSuppressionEntries(migKey)
	if (len(prep.slots) == 0 || !signed) && !prep.prevSlotOnly && migKey != "" {
		curLast := strings.TrimSpace(prep.ws.LastSnapshotID)
		entry, hasPending := c.getPendingNewSnapshotCommit(migKey)
		needPendingConfirm := hasPending && (entry.uid != sm.GetUID() || entry.snapshotID != curLast)
		isExplicitCommit := opts.newSnapshotCommit && curLast == origLastSnap
		slotBlockWillFetchLive := signed && !deliberateClear && !hasPending && !isExplicitCommit &&
			(!isRawZeroWorkloadState(sm) || initHasSupp || initHasPre)
		needLiveVerify := opts.verifyLiveSelection && !slotBlockWillFetchLive
		if needPendingConfirm || needLiveVerify {
			readReason := fmt.Sprintf("live selection %s", curLast)
			if needPendingConfirm {
				readReason = fmt.Sprintf("pending snapshot commit %s", entry.snapshotID)
			}
			if syncDyn == nil {
				commit, deferSkip := resolveObservedPendingCommit(sm, curLast, entry, true, false)
				if deferSkip {
					return workloadStateSyncResult{skipped: true}, nil
				}
				resolvedNewCommit = commit
				newCommitResolved = true
			} else {
				live, gErr := getLive()
				if gErr != nil {
					if apierrors.IsNotFound(gErr) {
						if hasPending {
							c.clearPendingNewSnapshotCommit(migKey, entry.uid, entry.snapshotID)
						}
						return workloadStateSyncResult{skipped: true, notFound: true}, nil
					}
					if !deliberateClear || opts.verifyLiveSelection {
						return workloadStateSyncResult{}, recordSyncErr(sm, fmt.Errorf("re-read Hibernaut %s/%s for %s: %w", sm.GetNamespace(), sm.GetName(), readReason, gErr))
					}
					resolvedNewCommit = isExplicitCommit
					newCommitResolved = true
				} else if live == nil {
					if !deliberateClear || opts.verifyLiveSelection {
						return workloadStateSyncResult{}, recordSyncErr(sm, fmt.Errorf("re-read Hibernaut %s/%s for %s returned nil", sm.GetNamespace(), sm.GetName(), readReason))
					}
					resolvedNewCommit = isExplicitCommit
					newCommitResolved = true
				} else if hibernautUIDChanged(sm.GetUID(), live.GetUID()) {
					if hasPending && entry.uid != live.GetUID() {
						c.clearPendingNewSnapshotCommit(migKey, entry.uid, entry.snapshotID)
					}
					return workloadStateSyncResult{skipped: true, liveSM: live}, nil
				} else {
					liveLast, _, _ := unstructured.NestedString(live.Object, "status", "lastSnapshotID")
					liveLast = strings.TrimSpace(liveLast)
					if nextKey, keyOK := validatedCRLogicalKey(live, explicitArgKey); !keyOK || nextKey != logicalKey {
						if hasPending && entry.uid != live.GetUID() {
							c.clearPendingNewSnapshotCommit(migKey, entry.uid, entry.snapshotID)
						}
						logKeyMismatch(live, nextKey)
						return workloadStateSyncResult{skipped: true, logicalKeyMismatch: true, liveSM: live}, nil
					}
					commit, deferSkip := resolveObservedPendingCommit(live, liveLast, entry, hasPending, true)
					if deferSkip {
						return workloadStateSyncResult{skipped: true, liveSM: live}, nil
					}
					sm = live
					observedLiveSM = live
					prep = prepare(sm, c.now().UTC())
					if prep.empty {
						c.clearSuppressionOnZeroReset(ctx, syncDyn, migKey, live, true, opts.verifyLiveSelection)
						return workloadStateSyncResult{skipped: true, liveSM: observedLiveSM}, nil
					}
					if len(prep.slots) == 0 || !signed {
						resolvedNewCommit = commit
						newCommitResolved = true
					}
				}
			}
		} else if hasPending {
			commit, deferSkip := resolveObservedPendingCommit(sm, curLast, entry, true, false)
			if deferSkip {
				return workloadStateSyncResult{skipped: true}, nil
			}
			resolvedNewCommit = commit
			newCommitResolved = true
		}
	}
	knownNewCommit := (newCommitResolved && resolvedNewCommit) ||
		(!newCommitResolved && opts.newSnapshotCommit && strings.TrimSpace(prep.ws.LastSnapshotID) == origLastSnap)
	_, hasSupp, _, hasPre := c.snapshotSuppressionEntries(migKey)
	hasSupp = hasSupp || initHasSupp
	hasPre = hasPre || initHasPre
	enterEpochCheck := signed && (len(prep.slots) > 0 ||
		(!deliberateClear && !knownNewCommit && (!isRawZeroWorkloadState(sm) || hasSupp || hasPre)))
	if !enterEpochCheck && (len(prep.slots) == 0 || !signed) && migKey != "" && prep.slotSig == "" {
		zrPreEntry, hadZRPreEntry := c.getPendingNewSnapshotCommit(migKey)
		live, replaced, notFound := c.clearSuppressionOnZeroReset(ctx, syncDyn, migKey, sm, observedLiveSM != nil, opts.verifyLiveSelection)
		if replaced || notFound {
			c.clearContradictedPendingNewSnapshotCommit(migKey, sm.GetUID(), zrPreEntry, hadZRPreEntry, "")
			return workloadStateSyncResult{skipped: true, notFound: notFound, liveSM: live}, nil
		}
		if live != nil && !deliberateClear && origLastSnap != "" {
			liveLast, _, _ := unstructured.NestedString(live.Object, "status", "lastSnapshotID")
			if strings.TrimSpace(liveLast) == "" {
				liveInProg, _, _ := unstructured.NestedString(live.Object, "status", "inProgressSnapshotID")
				c.clearContradictedPendingNewSnapshotCommit(migKey, sm.GetUID(), zrPreEntry, hadZRPreEntry, liveInProg)
				return workloadStateSyncResult{skipped: true, liveSM: live}, nil
			}
		}
		if live != nil && !isRawZeroWorkloadState(live) && !deliberateClear && signed {
			observedLiveSM = live
			enterEpochCheck = true
		}
	}
	if enterEpochCheck {
		// Read the stored ResetEpoch BEFORE re-reading the live CR. Because the agent
		// zeroes CR counters before bumping ResetEpoch E -> E+1, observing E+1 here
		// guarantees the live CR read sees zeroed counters, while observing E pins
		// InheritResetEpoch=false so a concurrent bump to E+1 drops stale charges.
		existing, loadErr := gcs.LoadWorkloadState(ctx, logicalKey)
		if loadErr != nil {
			if gcs.RequireSignedManifests || !gcsstore.IsWorkloadStateIntegrityError(loadErr) {
				return workloadStateSyncResult{liveSM: observedLiveSM}, recordSyncErr(sm, loadErr)
			}
			existing = nil
		}
		if existing != nil && existing.Ext != nil {
			existingHasExt = true
			observedEpoch = existing.Ext.ResetEpoch
		}
		fixedEpoch = true

		var (
			slotPreEntry    pendingSnapshotCommit
			hadSlotPreEntry bool
		)
		if syncDyn != nil && migKey != "" {
			slotPreEntry, hadSlotPreEntry = c.getPendingNewSnapshotCommit(migKey)
			liveSM, gErr := getLive()
			if gErr != nil {
				if apierrors.IsNotFound(gErr) {
					c.clearContradictedPendingNewSnapshotCommit(migKey, sm.GetUID(), slotPreEntry, hadSlotPreEntry, "")
					c.clearPendingPreTransitionForUID(migKey, sm.GetUID())
					return workloadStateSyncResult{skipped: true, notFound: true}, nil
				}
				return workloadStateSyncResult{liveSM: observedLiveSM}, recordSyncErr(sm, fmt.Errorf("re-read Hibernaut %s/%s before WorkloadState slot sync: %w", sm.GetNamespace(), sm.GetName(), gErr))
			}
			if liveSM == nil {
				return workloadStateSyncResult{liveSM: observedLiveSM}, recordSyncErr(sm, fmt.Errorf("re-read Hibernaut %s/%s before WorkloadState slot sync returned nil", sm.GetNamespace(), sm.GetName()))
			}
			if hibernautUIDChanged(sm.GetUID(), liveSM.GetUID()) {
				if hadSlotPreEntry && slotPreEntry.uid != liveSM.GetUID() {
					c.clearPendingNewSnapshotCommit(migKey, slotPreEntry.uid, slotPreEntry.snapshotID)
				}
				c.clearPendingPreTransitionForUID(migKey, sm.GetUID())
				return workloadStateSyncResult{skipped: true, liveSM: liveSM}, nil
			}
			liveLast, _, _ := unstructured.NestedString(liveSM.Object, "status", "lastSnapshotID")
			liveLast = strings.TrimSpace(liveLast)
			if nextKey, keyOK := validatedCRLogicalKey(liveSM, explicitArgKey); !keyOK || nextKey != logicalKey {
				if hadSlotPreEntry && slotPreEntry.uid != liveSM.GetUID() {
					c.clearPendingNewSnapshotCommit(migKey, slotPreEntry.uid, slotPreEntry.snapshotID)
				}
				logKeyMismatch(liveSM, nextKey)
				return workloadStateSyncResult{skipped: true, logicalKeyMismatch: true, liveSM: liveSM}, nil
			}
			sm = liveSM
			observedLiveSM = liveSM
			prep = prepare(sm, c.now().UTC())
			if prep.empty {
				if !origPrevSlotOnly {
					_, _ = resolveObservedPendingCommit(liveSM, liveLast, slotPreEntry, hadSlotPreEntry, true)
				}
				c.clearSuppressionOnZeroReset(ctx, syncDyn, migKey, liveSM, true, opts.verifyLiveSelection)
				return workloadStateSyncResult{skipped: true, liveSM: observedLiveSM}, nil
			}
			if prep.prevSlotOnly {
				livePhase, _, _ := unstructured.NestedString(liveSM.Object, "status", "phase")
				liveInProg, _, _ := unstructured.NestedString(liveSM.Object, "status", "inProgressSnapshotID")
				if !origPrevSlotOnly ||
					strings.TrimSpace(prep.ws.PreviousSnapshotID) != origPrevSnap ||
					strings.TrimSpace(prep.ws.PreviousSnapshotBucket) != origPrevBucket ||
					strings.TrimSpace(livePhase) == "Snapshotting" ||
					strings.TrimSpace(liveInProg) != "" {
					return workloadStateSyncResult{skipped: true, liveSM: observedLiveSM}, nil
				}
			}
		}

		if migKey != "" && prep.slotSig == "" {
			c.clearSuppressionOnZeroReset(ctx, syncDyn, migKey, sm, observedLiveSM != nil, opts.verifyLiveSelection)
		}
		if !prep.prevSlotOnly {
			slotLiveConfirmed := syncDyn != nil && migKey != ""
			if !slotLiveConfirmed {
				slotPreEntry, hadSlotPreEntry = c.getPendingNewSnapshotCommit(migKey)
			}
			var deferSkip bool
			resolvedNewCommit, deferSkip = resolveObservedPendingCommit(sm, prep.ws.LastSnapshotID, slotPreEntry, hadSlotPreEntry, slotLiveConfirmed)
			if deferSkip {
				return workloadStateSyncResult{skipped: true, liveSM: observedLiveSM}, nil
			}
		} else {
			resolvedNewCommit = false
		}
		newCommitResolved = true
		if resolvedNewCommit {
			c.clearSuppressedStateSlot(migKey)
			c.clearPendingPreTransition(migKey)
		} else if len(prep.slots) > 0 || !isRawZeroWorkloadState(sm) {
			evaluatedSlots = len(prep.slots) > 0
			// Suppress stale non-SecurityFingerprintMismatch charges on delayed
			// cross-cluster sync/GC after a different Hibernaut CR already advanced
			// ResetEpoch past this CR's hydrated epoch. Prefer lastRestoreFailureTime
			// over lastTransitionTime so phase-only updates (stockout/suspension) do
			// not revive stale charges; fall back to matching hydrated baseline,
			// tracked suppression for the same slot signature, or transition time
			// (carrying the earliest pre-transition timestamp across retries).
			suppressed := false
			hydratedEpoch := parseHydratedResetEpoch(sm)
			liveChargeSig := workloadStateRawChargeSignature(sm)
			phaseGated := hasPhaseGatedWorkloadStateCharge(sm)
			suppSig := prep.slotSig
			if suppSig == "" {
				suppSig = workloadStateSlotSignature(sm, time.Time{})
			}
			var effectivePreTS time.Time
			if !opts.preTransitionTime.IsZero() &&
				opts.preTransitionUID == sm.GetUID() &&
				opts.preTransitionHydratedEpoch == hydratedEpoch &&
				opts.preTransitionChargeSig == liveChargeSig {
				effectivePreTS = opts.preTransitionTime
			}
			if migKey != "" {
				if carried, ok := c.matchPendingPreTransition(migKey, sm.GetUID(), hydratedEpoch, liveChargeSig); ok {
					if effectivePreTS.IsZero() || carried.Before(effectivePreTS) {
						effectivePreTS = carried
					}
				}
			}
			if existing != nil && existing.Ext != nil {
				exUID := strings.TrimSpace(existing.HibernautUID)
				smUID := strings.TrimSpace(string(sm.GetUID()))
				if exUID != "" && exUID != smUID {
					if existing.Ext.ResetEpoch > hydratedEpoch {
						if failureTS := parseHibernautStatusTime(sm, "lastRestoreFailureTime"); !failureTS.IsZero() {
							suppressed = !existing.UpdatedAt.IsZero() && existing.UpdatedAt.After(failureTS)
						} else if hasOnlyInheritedRestoreAttempts(sm) {
							suppressed = true
						} else if migKey != "" && c.matchSuppressedStateSlotWithCharge(migKey, sm.GetUID(), hydratedEpoch, suppSig, liveChargeSig, phaseGated, existing.Ext.ResetEpoch) {
							suppressed = true
						} else if !existing.UpdatedAt.IsZero() {
							ltt := parseHibernautStatusTime(sm, "lastTransitionTime")
							if !effectivePreTS.IsZero() {
								ltt = effectivePreTS
							}
							suppressed = !ltt.IsZero() && existing.UpdatedAt.After(ltt)
						}
					}
				}
			}
			if suppressed {
				if len(prep.slots) > 0 {
					c.recordSuppressedStateSlotWithCharge(migKey, sm.GetUID(), hydratedEpoch, prep.slotSig, liveChargeSig, existing.Ext.ResetEpoch)
					c.clearPendingPreTransitionIfMatch(migKey, sm.GetUID(), hydratedEpoch, liveChargeSig)
				}
				var kept []gcsstore.WorkloadStateSlot
				for _, s := range prep.slots {
					if s.Exhausted && s.Reason == gcsstore.WorkloadStateReasonSecurityFingerprintMismatch {
						kept = append(kept, s)
					}
				}
				if len(kept) == 0 && !hasExcluded {
					syncedSig := ""
					if len(prep.slots) > 0 {
						syncedSig = prep.slotSig
					}
					// Skip the write so the newer writer's identity, phase, and
					// UpdatedAt stay intact; record prep.slotSig as synced (empty
					// when phase-filtered) to avoid a reconcile hot-loop or
					// stockout sibling wedge.
					return workloadStateSyncResult{
						syncedSlotSig: syncedSig,
						signed:        true,
						liveSM:        observedLiveSM,
					}, nil
				}
				prep.slots = kept
				if prep.ws.Ext == nil {
					prep.ws.Ext = &gcsstore.WorkloadStateExt{V: gcsstore.WorkloadStateExtVersion}
				}
				prep.ws.HibernautUID = strings.TrimSpace(existing.HibernautUID)
				prep.ws.OwnerUID = existing.OwnerUID
				prep.ws.Phase = existing.Phase
				if !existing.UpdatedAt.IsZero() {
					prep.ws.UpdatedAt = existing.UpdatedAt.UTC()
				}
				onlyIfExists = true
				securitySlotOnly = true
			} else {
				c.clearSuppressedStateSlot(migKey)
			}
		}
	}

	newSnapCommit := false
	if !onlyIfExists && !securitySlotOnly && !prep.prevSlotOnly {
		if newCommitResolved {
			newSnapCommit = resolvedNewCommit
		} else {
			var deferSkip bool
			newSnapCommit, deferSkip = resolveObservedPendingCommit(sm, prep.ws.LastSnapshotID, pendingSnapshotCommit{}, false, false)
			if deferSkip {
				return workloadStateSyncResult{skipped: true, liveSM: observedLiveSM}, nil
			}
		}
	}
	if newSnapCommit && migKey != "" {
		c.clearSuppressedStateSlot(migKey)
		c.clearPendingPreTransition(migKey)
	}
	rawNonZero := !isRawZeroWorkloadState(sm)
	if len(prep.slots) > 0 {
		if prep.ws.Ext == nil {
			prep.ws.Ext = &gcsstore.WorkloadStateExt{V: gcsstore.WorkloadStateExtVersion}
		}
		prep.ws.Ext.Slots = prep.slots
	} else if fixedEpoch && !newSnapCommit && rawNonZero &&
		(existingHasExt || !strings.EqualFold(strings.TrimSpace(prep.ws.Phase), "Failed")) {
		if prep.ws.Ext == nil {
			prep.ws.Ext = &gcsstore.WorkloadStateExt{V: gcsstore.WorkloadStateExtVersion}
		}
	}
	if fixedEpoch && prep.ws.Ext != nil {
		prep.ws.Ext.ResetEpoch = observedEpoch
	}

	saveOpts := gcsstore.WorkloadStateSaveOptions{
		ExcludedSnapshotIDs:       opts.excludedSnapshotIDs,
		NewSnapshotCommit:         newSnapCommit,
		InheritResetEpoch:         !fixedEpoch,
		OnlyIfExists:              onlyIfExists,
		SecuritySlotOnly:          securitySlotOnly,
		PreserveExistingSelection: prep.prevSlotOnly,
	}
	if prep.prevSlotOnly {
		verifySM := sm
		saveOpts.VerifyPreviousSnapshotCommitted = func(vCtx context.Context, snapID, bucket, container string) (string, string, bool, error) {
			bkt := strings.TrimSpace(bucket)
			cont := strings.TrimSpace(container)
			ns := strings.TrimSpace(verifySM.GetNamespace())
			verifyDirect := func(targetBkt, targetCont string) (bool, error) {
				if targetBkt == "" || targetCont == "" {
					return false, nil
				}
				if len(c.allowedBuckets()) > 0 && !c.isAllowedBucket(targetBkt) {
					return false, nil
				}
				idx, vErr := gcs.WithBucket(targetBkt).WithNamespace(ns).VerifySnapshotCommitted(vCtx, snapID, targetCont)
				if vErr == nil {
					if ns != "" && idx != nil {
						if idxNS := strings.TrimSpace(idx.Namespace); idxNS != "" && idxNS != ns {
							return false, nil
						}
					}
					return true, nil
				}
				if gcsstore.IsTransientVerificationError(vErr) || errors.Is(vErr, context.DeadlineExceeded) || errors.Is(vErr, context.Canceled) {
					return false, vErr
				}
				return false, nil
			}
			if bkt != "" {
				if len(c.allowedBuckets()) > 0 && !c.isAllowedBucket(bkt) {
					return "", "", false, nil
				}
				if cont != "" {
					ok, vErr := verifyDirect(bkt, cont)
					if vErr != nil || !ok {
						return "", "", false, vErr
					}
					return cont, bkt, true, nil
				}
				// Probe only bkt directly without snapshotIndexCache or
				// cross-bucket fan-out so stale cache entries and peer races
				// cannot mask a missing or deleted snapshot in bkt.
				lookup, hasLookup := c.prepareSnapshotVerifyLookup(ns, verifySM, snapID, "", bkt)
				if !hasLookup {
					return "", "", false, nil
				}
				var firstTransient error
				for _, cand := range lookup.candidates {
					if err := vCtx.Err(); err != nil {
						if firstTransient == nil {
							firstTransient = err
						}
						break
					}
					ok, vErr := verifyDirect(bkt, cand)
					if ok {
						return cand, bkt, true, nil
					}
					if vErr != nil && firstTransient == nil {
						firstTransient = vErr
					}
				}
				return "", "", false, firstTransient
			}
			resCont, resBkt, ok, tErr := c.resolveCommittedSnapshotContainerAndBucketChecked(vCtx, verifySM, snapID, cont, "")
			if tErr != nil || !ok {
				return "", "", false, tErr
			}
			resCont = strings.TrimSpace(resCont)
			resBkt = strings.TrimSpace(resBkt)
			confirmed, cErr := verifyDirect(resBkt, resCont)
			if cErr != nil || !confirmed {
				return "", "", false, cErr
			}
			return resCont, resBkt, true, nil
		}
	}
	saved, err := gcs.SaveWorkloadStateWithOptions(ctx, prep.ws, saveOpts)
	if err != nil {
		return workloadStateSyncResult{liveSM: observedLiveSM}, recordSyncErr(sm, err)
	}
	if newSnapCommit && migKey != "" && saved != nil &&
		strings.TrimSpace(saved.LastSnapshotID) == strings.TrimSpace(prep.ws.LastSnapshotID) {
		c.clearPendingNewSnapshotCommit(migKey, sm.GetUID(), prep.ws.LastSnapshotID)
	}
	syncedSig := prep.slotSig
	if len(prep.slots) == 0 && !evaluatedSlots {
		syncedSig = ""
	}
	res := workloadStateSyncResult{
		syncedSlotSig: syncedSig,
		signed:        signed,
		liveSM:        observedLiveSM,
	}
	if fixedEpoch && (len(prep.slots) > 0 || rawNonZero) && !newSnapCommit && saved != nil && saved.Ext != nil && saved.Ext.ResetEpoch > observedEpoch {
		res.epochSuperseded = true
	}
	if migKey != "" && !res.skipped && !res.epochSuperseded && (evaluatedSlots || !signed || isRawZeroWorkloadState(sm)) {
		c.clearPendingPreTransitionIfMatch(migKey, sm.GetUID(), parseHydratedResetEpoch(sm), workloadStateRawChargeSignature(sm))
	}
	return res, nil
}

func snapshotManifestHMACKeyID(gcs *gcsstore.Client) string {
	if gcs == nil {
		return "nil"
	}
	h := sha256.New()
	if gcs.RequireSignedManifests {
		_, _ = h.Write([]byte("req=1;"))
	} else {
		_, _ = h.Write([]byte("req=0;"))
	}
	_, _ = h.Write([]byte("cur="))
	_, _ = h.Write(gcs.ManifestHMACKey)
	_, _ = h.Write([]byte(";prev="))
	_, _ = h.Write(gcs.PreviousManifestHMACKey)
	_, _ = h.Write([]byte(";pfx=" + strings.TrimSpace(gcs.Prefix) + ";url=" + strings.TrimSpace(gcs.BaseURL)))
	return hex.EncodeToString(h.Sum(nil))
}

type verifiedSnapshotResult struct {
	container    string
	bucket       string
	ok           bool
	transientErr error
}

func (c *Controller) resolveCommittedSnapshotContainerAndBucket(ctx context.Context, sm *unstructured.Unstructured, contentUID, preferredContainer string, extraBuckets ...string) (string, string, bool) {
	cand, bkt, ok, _ := c.resolveCommittedSnapshotContainerAndBucketChecked(ctx, sm, contentUID, preferredContainer, extraBuckets...)
	return cand, bkt, ok
}

func (c *Controller) resolveCommittedSnapshotContainerAndBucketWithNS(ctx context.Context, ns string, sm *unstructured.Unstructured, contentUID, preferredContainer string, extraBuckets ...string) (string, string, bool) {
	cand, bkt, ok, _ := c.resolveCommittedSnapshotContainerAndBucketWithNSChecked(ctx, ns, sm, contentUID, preferredContainer, extraBuckets...)
	return cand, bkt, ok
}

func (c *Controller) resolveCommittedSnapshotContainerAndBucketChecked(ctx context.Context, sm *unstructured.Unstructured, contentUID, preferredContainer string, extraBuckets ...string) (string, string, bool, error) {
	ns := ""
	if sm != nil {
		ns = sm.GetNamespace()
	}
	return c.resolveCommittedSnapshotContainerAndBucketWithNSChecked(ctx, ns, sm, contentUID, preferredContainer, extraBuckets...)
}

type preparedSnapshotVerifyLookup struct {
	gcs             *gcsstore.Client
	ns              string
	contentUID      string
	candidates      []string
	prefKey         string
	hmacKeyID       string
	priorityBuckets []string
	peerBuckets     []string
}

func (c *Controller) prepareSnapshotVerifyLookup(ns string, sm *unstructured.Unstructured, contentUID, preferredContainer string, extraBuckets ...string) (preparedSnapshotVerifyLookup, bool) {
	gcs := c.currentGCSClient()
	contentUID = strings.TrimSpace(contentUID)
	if gcs == nil || contentUID == "" {
		return preparedSnapshotVerifyLookup{}, false
	}
	ns = strings.TrimSpace(ns)
	preferred := strings.TrimSpace(preferredContainer)
	candidates := make([]string, 0, 6)
	if preferred != "" {
		candidates = append(candidates, preferred)
	}
	var smBuckets []string
	var statusContainer string
	if sm != nil {
		if ns == "" {
			ns = strings.TrimSpace(sm.GetNamespace())
		}
		if cn, _, _ := unstructured.NestedString(sm.Object, "status", "containerName"); strings.TrimSpace(cn) != "" {
			statusContainer = strings.TrimSpace(cn)
			if !slices.Contains(candidates, statusContainer) {
				candidates = append(candidates, statusContainer)
			}
		}
		for _, bf := range []string{"snapshotBucket", "inProgressSnapshotBucket", "previousSnapshotBucket"} {
			if bv, _, _ := unstructured.NestedString(sm.Object, "status", bf); strings.TrimSpace(bv) != "" {
				smBuckets = append(smBuckets, strings.TrimSpace(bv))
			}
		}
		if anns := sm.GetAnnotations(); anns != nil && strings.TrimSpace(anns[annSnapshotBucket]) != "" {
			smBuckets = append(smBuckets, strings.TrimSpace(anns[annSnapshotBucket]))
		}
	}
	for _, cand := range []string{"trainer", "pytorch", "worker", "main"} {
		if !slices.Contains(candidates, cand) {
			candidates = append(candidates, cand)
		}
	}

	prefKey := preferred
	if statusContainer != "" && statusContainer != preferred {
		if prefKey == "" {
			prefKey = statusContainer
		} else {
			prefKey = preferred + "\x00" + statusContainer
		}
	}
	hmacKeyID := snapshotManifestHMACKeyID(gcs)
	allExtra := append(append([]string{}, extraBuckets...), smBuckets...)
	priorityBuckets, peerBuckets := c.splitCandidateBuckets(allExtra...)
	return preparedSnapshotVerifyLookup{
		gcs:             gcs,
		ns:              ns,
		contentUID:      contentUID,
		candidates:      candidates,
		prefKey:         prefKey,
		hmacKeyID:       hmacKeyID,
		priorityBuckets: priorityBuckets,
		peerBuckets:     peerBuckets,
	}, true
}

func (c *Controller) checkPreparedSnapshotCache(p preparedSnapshotVerifyLookup, now time.Time) (string, string, bool) {
	checkBuckets := func(buckets []string) (string, string, bool) {
		for _, bkt := range buckets {
			key := snapshotIndexCacheKey{
				bucket:             bkt,
				namespace:          p.ns,
				contentUID:         p.contentUID,
				preferredContainer: p.prefKey,
				hmacKeyID:          p.hmacKeyID,
			}
			if cand, cachedBkt, hit := c.snapshotIndexCache.Get(key, now); hit {
				return cand, cachedBkt, true
			}
		}
		return "", "", false
	}
	if cand, cachedBkt, hit := checkBuckets(p.priorityBuckets); hit {
		return cand, cachedBkt, true
	}
	return checkBuckets(p.peerBuckets)
}

func (c *Controller) lookupCommittedSnapshotCache(ns string, sm *unstructured.Unstructured, contentUID, preferredContainer string, extraBuckets ...string) (string, string, bool) {
	p, ok := c.prepareSnapshotVerifyLookup(ns, sm, contentUID, preferredContainer, extraBuckets...)
	if !ok {
		return "", "", false
	}
	return c.checkPreparedSnapshotCache(p, c.now())
}

func (c *Controller) resolveCommittedSnapshotContainerAndBucketWithNSChecked(ctx context.Context, ns string, sm *unstructured.Unstructured, contentUID, preferredContainer string, extraBuckets ...string) (string, string, bool, error) {
	p, ok := c.prepareSnapshotVerifyLookup(ns, sm, contentUID, preferredContainer, extraBuckets...)
	if !ok {
		return "", "", false, nil
	}
	gcs := p.gcs
	ns = p.ns
	contentUID = p.contentUID
	candidates := p.candidates
	prefKey := p.prefKey
	hmacKeyID := p.hmacKeyID
	priorityBuckets := p.priorityBuckets
	peerBuckets := p.peerBuckets

	if cand, cachedBkt, hit := c.checkPreparedSnapshotCache(p, c.now()); hit {
		return cand, cachedBkt, true, nil
	}

	probeBucket := func(probeCtx context.Context, bkt string) (verifiedSnapshotResult, error) {
		if err := probeCtx.Err(); err != nil {
			return verifiedSnapshotResult{}, err
		}
		key := snapshotIndexCacheKey{
			bucket:             bkt,
			namespace:          ns,
			contentUID:         contentUID,
			preferredContainer: prefKey,
			hmacKeyID:          hmacKeyID,
		}
		sfKey := fmt.Sprintf("%s\x00%s\x00%s\x00%s\x00%s", bkt, ns, contentUID, prefKey, hmacKeyID)
		val, sfErr := c.snapshotVerifySF.Do(probeCtx, sfKey, func(sfCtx context.Context) (interface{}, error) {
			if cand, cachedBkt, hit := c.snapshotIndexCache.Get(key, c.now()); hit {
				return verifiedSnapshotResult{container: cand, bucket: cachedBkt, ok: true}, nil
			}
			client := gcs.WithBucket(bkt).WithNamespace(ns)
			checkCandidate := func(cCtx context.Context, cand string) (int64, bool, error) {
				idx, err := client.VerifySnapshotCommitted(cCtx, contentUID, cand)
				if err == nil {
					if ns != "" && idx != nil {
						if idxNS := strings.TrimSpace(idx.Namespace); idxNS != "" && idxNS != ns {
							c.log.Info("Rejecting cross-namespace committed snapshot index",
								"expectedNamespace", ns,
								"snapshotNamespace", idxNS,
								"snapshotID", contentUID,
								"container", cand,
								"bucket", bkt,
							)
							return 0, false, nil
						}
					}
					var totalBytes int64
					if idx != nil {
						totalBytes = idx.TotalBytes
					}
					return totalBytes, true, nil
				}
				if gcsstore.IsTransientVerificationError(err) || errors.Is(err, context.DeadlineExceeded) || errors.Is(err, context.Canceled) {
					return 0, false, err
				}
				return 0, false, nil
			}

			// Probe highest-priority container candidate first so the common case
			// (preferredContainer or status.containerName) succeeds in 1 GET.
			if len(candidates) == 0 {
				return verifiedSnapshotResult{}, nil
			}
			if totalBytes, ok, tErr := checkCandidate(sfCtx, candidates[0]); ok {
				c.snapshotIndexCache.PutWithBytes(key, candidates[0], bkt, totalBytes, c.now())
				return verifiedSnapshotResult{container: candidates[0], bucket: bkt, ok: true}, nil
			} else if tErr != nil {
				return verifiedSnapshotResult{transientErr: tErr}, nil
			}

			rest := candidates[1:]
			if len(rest) == 0 {
				return verifiedSnapshotResult{}, nil
			}

			// Fan out remaining fallback container candidates in parallel and cancel
			// sibling probes on first verified match so missing snapshots do not
			// multiply RTT linearly across candidate names.
			type candOutcome struct {
				cand         string
				totalBytes   int64
				ok           bool
				transientErr error
			}
			outcomes := make([]candOutcome, len(rest))
			candCtx, cancelCand := context.WithCancel(sfCtx)
			var wg sync.WaitGroup
			for i, cand := range rest {
				wg.Add(1)
				go func(idx int, candName string) {
					defer wg.Done()
					tb, ok, tErr := checkCandidate(candCtx, candName)
					outcomes[idx] = candOutcome{
						cand:         candName,
						totalBytes:   tb,
						ok:           ok,
						transientErr: tErr,
					}
					if ok {
						cancelCand()
					}
				}(i, cand)
			}
			wg.Wait()
			cancelCand()

			var localTransient error
			for _, o := range outcomes {
				if o.ok {
					c.snapshotIndexCache.PutWithBytes(key, o.cand, bkt, o.totalBytes, c.now())
					return verifiedSnapshotResult{container: o.cand, bucket: bkt, ok: true}, nil
				}
				if localTransient == nil && o.transientErr != nil {
					localTransient = o.transientErr
				}
			}
			return verifiedSnapshotResult{transientErr: localTransient}, nil
		})
		if sfErr != nil {
			return verifiedSnapshotResult{}, sfErr
		}
		res, _ := val.(verifiedSnapshotResult)
		return res, nil
	}

	probeBatch := func(batch []string) (string, string, bool, error) {
		if len(batch) == 0 {
			return "", "", false, nil
		}
		if len(batch) == 1 {
			res, sfErr := probeBucket(ctx, batch[0])
			if sfErr != nil {
				return "", "", false, sfErr
			}
			if res.ok {
				return res.container, res.bucket, true, nil
			}
			return "", "", false, res.transientErr
		}
		type bucketOutcome struct {
			res   verifiedSnapshotResult
			sfErr error
		}
		outcomes := make([]bucketOutcome, len(batch))
		fanoutCtx, cancelFanout := context.WithCancel(ctx)
		defer cancelFanout()
		sem := make(chan struct{}, min(len(batch), maxSnapshotVerifyBucketConcurrency))
		var wg sync.WaitGroup
	launchLoop:
		for i, bkt := range batch {
			select {
			case sem <- struct{}{}:
			case <-fanoutCtx.Done():
				break launchLoop
			}
			if fanoutCtx.Err() != nil {
				<-sem
				break launchLoop
			}
			wg.Add(1)
			go func(idx int, bucketName string) {
				defer func() {
					<-sem
					wg.Done()
				}()
				res, sfErr := probeBucket(fanoutCtx, bucketName)
				outcomes[idx] = bucketOutcome{res: res, sfErr: sfErr}
				if sfErr == nil && res.ok {
					cancelFanout()
				}
			}(i, bkt)
		}
		wg.Wait()

		var batchTransient error
		for _, o := range outcomes {
			if o.sfErr == nil && o.res.ok {
				return o.res.container, o.res.bucket, true, nil
			}
			if batchTransient == nil {
				if o.sfErr != nil {
					batchTransient = o.sfErr
				} else if o.res.transientErr != nil {
					batchTransient = o.res.transientErr
				}
			}
		}
		return "", "", false, batchTransient
	}

	var firstTransientErr error
	// Phase 1: Probe priority (recorded/primary) buckets sequentially in exact priority
	// order so a higher-priority bucket always wins over lower-priority buckets and
	// normal single-bucket hits never fan out to peers.
	for _, bkt := range priorityBuckets {
		if ctx.Err() != nil {
			break
		}
		res, sfErr := probeBucket(ctx, bkt)
		if sfErr == nil && res.ok {
			return res.container, res.bucket, true, nil
		}
		if firstTransientErr == nil {
			if sfErr != nil {
				firstTransientErr = sfErr
			} else if res.transientErr != nil {
				firstTransientErr = res.transientErr
			}
		}
	}

	// Phase 2: Bounded-parallel fan-out across remaining allowed peer buckets with
	// immediate cancellation on first verified hit.
	if len(peerBuckets) > 0 && ctx.Err() == nil {
		if cand, bkt, ok, tErr := probeBatch(peerBuckets); ok {
			return cand, bkt, true, nil
		} else if firstTransientErr == nil && tErr != nil {
			firstTransientErr = tErr
		}
	}

	if firstTransientErr == nil && ctx.Err() != nil {
		firstTransientErr = ctx.Err()
	}
	return "", "", false, firstTransientErr
}

// effectiveCaptureWatchdogDeadline returns the time until which an in-progress Snapshotting CR
// must be protected from premature watchdog rollback and destructive GC. When status.captureDeadline
// is stamped by hibernaut-agent, a 30s post-deadline buffer is added; otherwise fallbackWindow
// (155s for watchdog, 185s for GC) from lastTransitionTime or creationTimestamp is used.
func effectiveCaptureWatchdogDeadline(sm *unstructured.Unstructured, fallbackWindow time.Duration) (time.Time, bool) {
	if sm == nil {
		return time.Time{}, false
	}
	if dlRaw, _, _ := unstructured.NestedString(sm.Object, "status", "captureDeadline"); strings.TrimSpace(dlRaw) != "" {
		if dl, err := time.Parse(time.RFC3339, strings.TrimSpace(dlRaw)); err == nil {
			return dl.Add(30 * time.Second), true
		}
	}
	if lttRaw, _, _ := unstructured.NestedString(sm.Object, "status", "lastTransitionTime"); strings.TrimSpace(lttRaw) != "" {
		if ltt, err := time.Parse(time.RFC3339, strings.TrimSpace(lttRaw)); err == nil {
			return ltt.Add(fallbackWindow), true
		}
	}
	if ct := sm.GetCreationTimestamp(); !ct.IsZero() {
		return ct.Time.Add(fallbackWindow), true
	}
	return time.Time{}, false
}

func (c *Controller) reconcileInterruptedOrSupersededSnapshots(ctx context.Context, sm *unstructured.Unstructured, dm desiredMigration) *unstructured.Unstructured {
	out, _ := c.reconcileInterruptedOrSupersededSnapshotsChecked(ctx, sm, dm)
	return out
}

func (c *Controller) reconcileInterruptedOrSupersededSnapshotsChecked(ctx context.Context, sm *unstructured.Unstructured, dm desiredMigration) (*unstructured.Unstructured, bool) {
	if c.currentGCSClient() == nil || sm == nil {
		return sm, false
	}
	ns := sm.GetNamespace()
	name := sm.GetName()
	origUID := sm.GetUID()
	phase, _, _ := unstructured.NestedString(sm.Object, "status", "phase")
	lastSnapshotID, _, _ := unstructured.NestedString(sm.Object, "status", "lastSnapshotID")
	snapshotBucket, _, _ := unstructured.NestedString(sm.Object, "status", "snapshotBucket")
	previousSnapshotID, _, _ := unstructured.NestedString(sm.Object, "status", "previousSnapshotID")
	previousSnapshotBucket, _, _ := unstructured.NestedString(sm.Object, "status", "previousSnapshotBucket")
	inProgressSnapshotID, _, _ := unstructured.NestedString(sm.Object, "status", "inProgressSnapshotID")
	inProgressSnapshotBucket, _, _ := unstructured.NestedString(sm.Object, "status", "inProgressSnapshotBucket")
	containerName, _, _ := unstructured.NestedString(sm.Object, "status", "containerName")
	activePod, _, _ := unstructured.NestedString(sm.Object, "status", "activePod")
	restoreTargetSnapshotID, _, _ := unstructured.NestedString(sm.Object, "status", "restoreTargetSnapshotID")
	now := c.now()
	c.recordFailedSnapshotProtection(sm, now)

	// 1. Commit-Gated N-1 Deletion: retain previousSnapshotID (N-1) while N is still
	// migrating/restoring so can fall back to N-1 on restore failure, and skip
	// deletion whenever an active restore lease or 24h failed-snapshot TTL applies.
	if previousSnapshotID != "" &&
		lastSnapshotID != "" &&
		previousSnapshotID != lastSnapshotID &&
		phase == "Resumed" &&
		strings.TrimSpace(restoreTargetSnapshotID) != previousSnapshotID &&
		!isSnapshotActivelyRestoring(sm, previousSnapshotID, now) &&
		!isWithinFailedSnapshotTTL(sm, c.effectiveFailedSnapshotTTL(), now) {
		if _, verifiedBkt, ok := c.resolveCommittedSnapshotContainerAndBucket(ctx, sm, lastSnapshotID, containerName, snapshotBucket); ok {
			migKey := hibernautMigKey(sm)
			preEntry, hadPreEntry := c.getPendingNewSnapshotCommit(migKey)
			liveSM, lErr := c.dynClient.Resource(hibernautGVR).Namespace(ns).Get(ctx, name, metav1.GetOptions{})
			if apierrors.IsNotFound(lErr) {
				c.clearContradictedPendingNewSnapshotCommit(migKey, origUID, preEntry, hadPreEntry, "")
			} else if lErr == nil && liveSM != nil {
				if hibernautUIDChanged(origUID, liveSM.GetUID()) {
					c.clearContradictedPendingNewSnapshotCommit(migKey, origUID, preEntry, hadPreEntry, "")
					return liveSM, true
				}
				livePhase, _, _ := unstructured.NestedString(liveSM.Object, "status", "phase")
				liveLast, _, _ := unstructured.NestedString(liveSM.Object, "status", "lastSnapshotID")
				if strings.TrimSpace(liveLast) == "" {
					liveInProg, _, _ := unstructured.NestedString(liveSM.Object, "status", "inProgressSnapshotID")
					c.clearContradictedPendingNewSnapshotCommit(migKey, origUID, preEntry, hadPreEntry, liveInProg)
				}
				livePrev, _, _ := unstructured.NestedString(liveSM.Object, "status", "previousSnapshotID")
				livePrevBkt, _, _ := unstructured.NestedString(liveSM.Object, "status", "previousSnapshotBucket")
				liveSnapBkt, _, _ := unstructured.NestedString(liveSM.Object, "status", "snapshotBucket")
				liveRT, _, _ := unstructured.NestedString(liveSM.Object, "status", "restoreTargetSnapshotID")
				if livePhase == "Resumed" &&
					liveLast == lastSnapshotID &&
					livePrev == previousSnapshotID &&
					strings.TrimSpace(liveRT) != previousSnapshotID &&
					!isSnapshotActivelyRestoring(liveSM, previousSnapshotID, now) &&
					!isWithinFailedSnapshotTTL(liveSM, c.effectiveFailedSnapshotTTL(), now) {
					livePrevBktEff := cmp.Or(strings.TrimSpace(livePrevBkt), strings.TrimSpace(previousSnapshotBucket))
					if pinned, pinErr := c.isSnapshotPinnedByGang(ctx, livePrevBktEff, ns, livePrev); pinned || pinErr != nil {
						c.logGangPinPruneDeferred(ns, name, livePrev, livePrevBktEff, "superseded previousSnapshotID", pinErr)
					} else {
						smCopy := liveSM.DeepCopy()
						status, _, _ := unstructured.NestedMap(smCopy.Object, "status")
						if status == nil {
							status = map[string]interface{}{}
						}
						prevDeleted, _, _ := unstructured.NestedInt64(smCopy.Object, "status", "gcDeletedSnapshots")
						curMsg, _, _ := unstructured.NestedString(smCopy.Object, "status", "message")
						if !strings.Contains(curMsg, previousSnapshotID) {
							curMsg += fmt.Sprintf(" [GC: scheduled deletion of superseded snapshot %s]", previousSnapshotID)
						}
						if liveSnapBkt == "" && verifiedBkt != "" {
							status["snapshotBucket"] = verifiedBkt
						}
						status["previousSnapshotID"] = ""
						status["previousSnapshotBucket"] = ""
						status["previousSnapshotCreatedAt"] = ""
						status["gcDeletedSnapshots"] = prevDeleted + 1
						status["message"] = curMsg
						_ = unstructured.SetNestedMap(smCopy.Object, status, "status")
						if updated, uErr := c.dynClient.Resource(hibernautGVR).Namespace(ns).UpdateStatus(ctx, smCopy, metav1.UpdateOptions{}); uErr == nil && updated != nil {
							sm = updated
							refreshed, replaced, _ := c.persistAuthorizedGCOnHibernautForUIDWithClient(ctx, c.dynClient, ns, name, origUID, "", previousSnapshotID)
							if replaced {
								return cmp.Or(refreshed, sm), true
							}
							if refreshed != nil {
								sm = refreshed
							}
							if live, stop := c.syncWorkloadStateToGCSChecked(ctx, sm, origUID, dm.LogicalKey); stop {
								return cmp.Or(live, sm), live == nil || hibernautUIDChanged(origUID, live.GetUID())
							}
							c.enqueueAsyncSnapshotDelete(ctx, ns, previousSnapshotID, livePrevBktEff)
						}
					}
				}
			}
		}
	}

	// 1b. Post-Resume Fallback Pruning when maxFallbackSnapshots == 0.
	var replaced bool
	sm, replaced = c.pruneFallbackSnapshotIfZeroOnResumeChecked(ctx, sm, dm)
	if replaced || (sm != nil && hibernautUIDChanged(origUID, sm.GetUID())) {
		return sm, true
	}

	// 1b2. Prompt async GC for snapshots confirmed incompatible on ClusterWideABISkew ColdRestart
	// once >= 15m have elapsed and zero matching Ready nodes satisfy the snapshot ABI.
	sm, replaced = c.reconcileClusterWideABISkewGCChecked(ctx, sm, &dm)
	if replaced || (sm != nil && hibernautUIDChanged(origUID, sm.GetUID())) {
		return sm, true
	}

	// 1c. Proactive Snapshot Age Expiry while Migrating/Pending/Suspended waiting for
	// GPU capacity or Kueue re-admission, so stale snapshots are pruned promptly and
	// annExpiredSnapshotID is stamped before any Pending Pod schedules onto a GPU node.
	if phase == "Migrating" || phase == "Pending" || phase == "Suspended" {
		hasRunningPod := false
		if pods, pErr := c.listPodsForMigrationReadOnly(ctx, ns, name); pErr == nil {
			for _, p := range pods {
				if p != nil && p.DeletionTimestamp == nil &&
					p.Annotations[workload.AnnotationDisownedOnPreemption] != "true" &&
					p.Status.Phase == corev1.PodRunning &&
					strings.TrimSpace(p.Annotations[annRestoreFrom]) == "" &&
					podMatchesMigration(p, name) {
					hasRunningPod = true
					break
				}
			}
		}
		if !hasRunningPod {
			updatedSM, _, _, _, expErr := c.expireStaleSnapshotsIfNeededChecked(ctx, sm, ns, nil, &dm, false)
			if errors.Is(expErr, errHibernautUIDReplaced) || apierrors.IsNotFound(expErr) || (updatedSM != nil && hibernautUIDChanged(origUID, updatedSM.GetUID())) {
				return observedReplacementOr(expErr, updatedSM, sm), true
			}
			if updatedSM != nil {
				sm = updatedSM
				phase, _, _ = unstructured.NestedString(sm.Object, "status", "phase")
				lastSnapshotID, _, _ = unstructured.NestedString(sm.Object, "status", "lastSnapshotID")
				previousSnapshotID, _, _ = unstructured.NestedString(sm.Object, "status", "previousSnapshotID")
			}
		}
	}

	// 2. Interrupted Snapshot Recovery.
	if phase == "Snapshotting" && inProgressSnapshotID != "" {
		podStillSnapshotting := false
		snapElapsed := time.Duration(0)
		if ltt, _, _ := unstructured.NestedString(sm.Object, "status", "lastTransitionTime"); ltt != "" {
			if parsed, pErr := time.Parse(time.RFC3339, ltt); pErr == nil && now.After(parsed) {
				snapElapsed = now.Sub(parsed)
			}
		} else if ct := sm.GetCreationTimestamp(); !ct.IsZero() && now.After(ct.Time) {
			snapElapsed = now.Sub(ct.Time)
		}
		currentNode, _, _ := unstructured.NestedString(sm.Object, "status", "currentNode")
		preemptedNode, _, _ := unstructured.NestedString(sm.Object, "status", "preemptedNode")
		captureDeadlineRaw, _, _ := unstructured.NestedString(sm.Object, "status", "captureDeadline")
		if strings.TrimSpace(preemptedNode) != "" &&
			strings.TrimSpace(currentNode) != "" &&
			strings.TrimSpace(currentNode) == strings.TrimSpace(preemptedNode) &&
			c.clientset != nil {
			// Declarative fallback: cordon nodes where preemptedNode matches currentNode
			// (never healthy nodes during Kueue/API evictions where preemptedNode is empty).
			// Keep FlexStartPlannedHandoff cordons non-preempting so co-packed sibling Pods
			// stay on their own lead-time window instead of tripping the 13s
			// GracefulNodeShutdown path; real preemptions still stamp reboot-recovery metadata.
			preempting := !isPlannedFlexStartHandoffSnapshotting(sm)
			_ = c.cordonNodeScoped(ctx, strings.TrimSpace(currentNode), preempting)
		}
		withinCaptureWindow := true
		if dl, hasDL := effectiveCaptureWatchdogDeadline(sm, 155*time.Second); hasDL {
			withinCaptureWindow = now.Before(dl)
		}
		if withinCaptureWindow {
			nodeName := strings.TrimSpace(currentNode)
			podExists := false
			if activePod != "" && c.clientset != nil {
				if cachedPod := c.getCachedPodReadOnly(ns, activePod); cachedPod != nil {
					podExists = true
					if nodeName == "" {
						nodeName = strings.TrimSpace(cachedPod.Spec.NodeName)
					}
				} else if p, pErr := c.clientset.CoreV1().Pods(ns).Get(ctx, activePod, metav1.GetOptions{}); pErr == nil {
					podExists = true
					if nodeName == "" {
						nodeName = strings.TrimSpace(p.Spec.NodeName)
					}
				} else if !apierrors.IsNotFound(pErr) {
					podExists = true
				}
			}
			// Do not require p.Status.Phase == PodRunning or activePod existence when captureDeadline
			// or currentNode is tracked: during post-dump GCS tail upload (pipeSession.Finish) on
			// evicted/disowned pods, container PID 1 has exited and the pod may already be deleted
			// while hibernaut-agent on nodeName is still uploading tail chunks within captureDeadline.
			if (podExists || nodeName != "" || strings.TrimSpace(captureDeadlineRaw) != "" || snapElapsed < 15*time.Second) &&
				c.isPodNodeAlive(ctx, nodeName, snapElapsed) {
				podStillSnapshotting = true
			}
		}
		if !podStillSnapshotting {
			liveSM, lErr := c.dynClient.Resource(hibernautGVR).Namespace(ns).Get(ctx, name, metav1.GetOptions{})
			if lErr != nil || liveSM == nil {
				return sm, false
			}
			if hibernautUIDChanged(origUID, liveSM.GetUID()) {
				return liveSM, true
			}
			livePhase, _, _ := unstructured.NestedString(liveSM.Object, "status", "phase")
			liveInProg, _, _ := unstructured.NestedString(liveSM.Object, "status", "inProgressSnapshotID")
			if livePhase != "Snapshotting" || liveInProg != inProgressSnapshotID {
				return liveSM, false
			}
			if dl, hasDL := effectiveCaptureWatchdogDeadline(liveSM, 155*time.Second); !hasDL || now.Before(dl) {
				liveCurrentNode, _, _ := unstructured.NestedString(liveSM.Object, "status", "currentNode")
				liveActivePod, _, _ := unstructured.NestedString(liveSM.Object, "status", "activePod")
				liveDL, _, _ := unstructured.NestedString(liveSM.Object, "status", "captureDeadline")
				liveNodeName := strings.TrimSpace(liveCurrentNode)
				livePodExists := false
				if liveActivePod != "" && c.clientset != nil {
					if p, pErr := c.clientset.CoreV1().Pods(ns).Get(ctx, liveActivePod, metav1.GetOptions{}); pErr == nil {
						livePodExists = true
						if liveNodeName == "" {
							liveNodeName = strings.TrimSpace(p.Spec.NodeName)
						}
					} else if !apierrors.IsNotFound(pErr) {
						livePodExists = true
					}
				}
				if (livePodExists || liveNodeName != "" || strings.TrimSpace(liveDL) != "" || snapElapsed < 15*time.Second) &&
					c.isPodNodeAliveLive(ctx, liveNodeName, snapElapsed) {
					return liveSM, false
				}
			}

			smCopy := liveSM.DeepCopy()
			lastSnapshotID, _, _ = unstructured.NestedString(smCopy.Object, "status", "lastSnapshotID")
			snapshotBucket, _, _ = unstructured.NestedString(smCopy.Object, "status", "snapshotBucket")
			previousSnapshotID, _, _ = unstructured.NestedString(smCopy.Object, "status", "previousSnapshotID")
			lastSnapshotID, previousSnapshotID, inProgressSnapshotID = strings.TrimSpace(lastSnapshotID), strings.TrimSpace(previousSnapshotID), strings.TrimSpace(inProgressSnapshotID)
			previousSnapshotBucket, _, _ = unstructured.NestedString(smCopy.Object, "status", "previousSnapshotBucket")
			inProgressSnapshotBucket, _, _ = unstructured.NestedString(smCopy.Object, "status", "inProgressSnapshotBucket")
			containerName, _, _ = unstructured.NestedString(smCopy.Object, "status", "containerName")
			activePod, _, _ = unstructured.NestedString(smCopy.Object, "status", "activePod")
			currentNode, _, _ = unstructured.NestedString(smCopy.Object, "status", "currentNode")

			status, _, _ := unstructured.NestedMap(smCopy.Object, "status")
			if status == nil {
				status = map[string]interface{}{}
			}
			nextPhase := "Migrating"
			if dm.Suspended || dm.KueueEvicted {
				nextPhase = "Suspended"
			}
			nextTargetNode := ""
			if nextPhase == "Migrating" {
				nextTargetNode = c.activeScheduledReplacementNode(ctx, ns, name, currentNode)
			}
			matchedCont, verifiedBkt, ok, transientErr := c.resolveCommittedSnapshotContainerAndBucketChecked(ctx, smCopy, inProgressSnapshotID, containerName, inProgressSnapshotBucket)
			if transientErr != nil {
				c.log.Info("Skipping interrupted snapshot watchdog tick after transient GCS verification error",
					"migration", name, "snapshotID", inProgressSnapshotID, "error", transientErr.Error())
				return smCopy, false
			}
			if ok {
				c.log.Info("Promoting completed in-progress snapshot after source pod exit",
					"migration", name, "snapshotID", inProgressSnapshotID, "bucket", verifiedBkt)
				priorLastCreatedAt, _, _ := unstructured.NestedString(smCopy.Object, "status", "lastSnapshotCreatedAt")
				rotatedPrev := lastSnapshotID != "" && lastSnapshotID != inProgressSnapshotID
				if rotatedPrev {
					status["previousSnapshotID"] = lastSnapshotID
					status["previousSnapshotBucket"] = snapshotBucket
					status["previousSnapshotCreatedAt"] = strings.TrimSpace(priorLastCreatedAt)
				}
				promotedCreatedAt := c.resolveSnapshotCreatedAt(ctx, ns, nil, inProgressSnapshotID, verifiedBkt, cmp.Or(matchedCont, containerName), false)
				if promotedCreatedAt.IsZero() {
					promotedCreatedAt = now.UTC()
				}
				status["lastSnapshotID"] = inProgressSnapshotID
				status["snapshotBucket"] = verifiedBkt
				status["lastSnapshotCreatedAt"] = promotedCreatedAt.UTC().Format(time.RFC3339)
				status["inProgressSnapshotID"] = ""
				status["inProgressSnapshotBucket"] = ""
				status["captureDeadline"] = ""
				status["activePod"] = ""
				status["activePodUID"] = ""
				status["currentNode"] = ""
				status["targetNode"] = nextTargetNode
				status["restoreAttempts"] = int64(0)
				status["restoreInterruptions"] = int64(0)
				status["postRestoreCrashCount"] = int64(0)
				status["failureReason"] = ""
				status["restoreTargetSnapshotID"] = ""
				status["exhaustedSnapshotID"] = ""
				status["antiAffinityRelaxed"] = false
				status["failedRestoreNodes"] = []interface{}{}
				status["incompatibleRestoreNodes"] = []interface{}{}
				status["incompatibleAccelerators"] = []interface{}{}
				delete(status, "targetAccelerator")
				if matchedCont != "" {
					status["containerName"] = matchedCont
				}
				status["phase"] = nextPhase
				storageScheme := "gs"
				if curGCS := c.currentGCSClient(); curGCS != nil && curGCS.IsS3() {
					storageScheme = "s3"
				}
				status["message"] = fmt.Sprintf("Snapshot %s verified committed in %s://%s after pod termination; state=%s", inProgressSnapshotID, storageScheme, verifiedBkt, nextPhase)
				status["lastTransitionTime"] = now.UTC().Format(time.RFC3339)
				_ = unstructured.SetNestedMap(smCopy.Object, status, "status")
				updated, uErr := c.dynClient.Resource(hibernautGVR).Namespace(ns).UpdateStatus(ctx, smCopy, metav1.UpdateOptions{})
				if uErr != nil || updated == nil {
					errMsg := "nil response"
					if uErr != nil {
						errMsg = uErr.Error()
					}
					c.log.Info("Skipping post-promotion cleanup after UpdateStatus conflict or error",
						"migration", name, "snapshotID", inProgressSnapshotID, "error", errMsg)
					return liveSM, false
				}
				c.detectAndWarnStaleCRDSchema(ctx, ns, name, status, updated)
				sm = updated
				migKey := ns + "/" + name
				promotedUID := updated.GetUID()
				c.markWorkloadStateNewSnapshotCommit(migKey, promotedUID, inProgressSnapshotID)
				if nextTargetNode != "" {
					refreshed, refReplaced, _ := c.persistAuthorizedGCOnHibernautForUIDWithClient(ctx, c.dynClient, ns, name, promotedUID, nextTargetNode)
					if refReplaced {
						kvs := []any{"migration", name, "namespace", ns, "snapshotID", inProgressSnapshotID, "expectedUID", string(promotedUID)}
						if refreshed != nil {
							kvs = append(kvs, "liveUID", string(refreshed.GetUID()))
						}
						c.log.Info("Skipping post-promotion sync and cleanup after Hibernaut UID changed or was deleted", kvs...)
						c.clearPendingNewSnapshotCommit(migKey, promotedUID, inProgressSnapshotID)
						return cmp.Or(refreshed, sm), true
					}
					if refreshed != nil {
						sm = refreshed
					}
				}
				curLastAfterRefresh, _, _ := unstructured.NestedString(sm.Object, "status", "lastSnapshotID")
				syncRes, syncErr := c.syncWorkloadStateToGCSWithOptions(ctx, sm, dm.LogicalKey, workloadStateSyncOptions{
					newSnapshotCommit: strings.TrimSpace(curLastAfterRefresh) == strings.TrimSpace(inProgressSnapshotID),
				})
				if syncRes.notFound || (syncRes.liveSM != nil && hibernautUIDChanged(promotedUID, syncRes.liveSM.GetUID())) {
					c.clearPendingNewSnapshotCommit(migKey, promotedUID, inProgressSnapshotID)
					return cmp.Or(syncRes.liveSM, sm), true
				}
				if syncErr != nil {
					c.markWorkloadStateSyncRetry(migKey, c.now())
				}
				if !syncRes.logicalKeyMismatch && rotatedPrev && previousSnapshotID != "" && previousSnapshotID != lastSnapshotID && previousSnapshotID != inProgressSnapshotID {
					if !isSnapshotActivelyRestoring(sm, previousSnapshotID, now) && !isWithinFailedSnapshotTTL(sm, c.effectiveFailedSnapshotTTL(), now) {
						refreshed, refReplaced, _ := c.persistAuthorizedGCOnHibernautForUIDWithClient(ctx, c.dynClient, ns, name, promotedUID, "", previousSnapshotID)
						if refReplaced {
							c.clearPendingNewSnapshotCommit(migKey, promotedUID, inProgressSnapshotID)
							return cmp.Or(refreshed, sm), true
						}
						if refreshed != nil {
							sm = refreshed
						}
						c.enqueueAsyncSnapshotDelete(ctx, ns, previousSnapshotID, previousSnapshotBucket)
					}
				}
			} else {
				prog := c.inspectSnapshotProgressAcrossBuckets(ctx, ns, inProgressSnapshotID, containerName, inProgressSnapshotBucket)
				partialNote := ""
				if prog != nil && prog.UploadedBytes > 0 {
					gib := float64(prog.UploadedBytes) / (1024 * 1024 * 1024)
					elapsedSec := 0.0
					if !prog.StartedAt.IsZero() && !prog.LastObjectAt.IsZero() && prog.LastObjectAt.After(prog.StartedAt) {
						elapsedSec = prog.LastObjectAt.Sub(prog.StartedAt).Seconds()
					}
					if prog.AvgThroughputMBps > 0 {
						partialNote = fmt.Sprintf(" (partial capture before preemption: %.2f GiB across %d chunks/%d objects in %.1fs at %.1f MiB/s)",
							gib, prog.UploadedChunks, prog.UploadedObjects, elapsedSec, prog.AvgThroughputMBps)
					} else {
						partialNote = fmt.Sprintf(" (partial capture before preemption: %.2f GiB across %d chunks/%d objects)",
							gib, prog.UploadedChunks, prog.UploadedObjects)
					}
					c.log.Info("Interrupted preemption snapshot partial progress telemetry",
						"migration", name,
						"interruptedSnapshotID", inProgressSnapshotID,
						"bucket", prog.Bucket,
						"partialBytes", prog.UploadedBytes,
						"partialGiB", fmt.Sprintf("%.2f", gib),
						"completedChunks", prog.UploadedChunks,
						"partialObjects", prog.UploadedObjects,
						"elapsedSec", fmt.Sprintf("%.1f", elapsedSec),
						"throughputMiBps", fmt.Sprintf("%.1f", prog.AvgThroughputMBps),
					)
				}
				status["inProgressSnapshotID"] = ""
				status["inProgressSnapshotBucket"] = ""
				status["captureDeadline"] = ""
				status["activePod"] = ""
				status["activePodUID"] = ""
				status["currentNode"] = ""
				status["targetNode"] = nextTargetNode
				var emitColdRestart bool
				var coldMsg string
				var expiredEventMsg string
				var expiredSnapRefs []snapshotRef
				var excludedStateIDs []string
				var expiredAnnVal string
				allowEmptyStateSync := false
				var promotedPrevID, promotedPrevBucket string
				var promotedPrevAttempts int64
				promotedPrevSeedBaseline := false
				promotedPrevClearRT := false

				rollbackLastID := lastSnapshotID
				rollbackLastBkt := snapshotBucket
				if rollbackLastID != "" {
					if maxAge := c.effectiveMaxSnapshotAge(liveSM, nil, dm.Annotations); maxAge > 0 {
						lastCreatedAt := c.resolveSnapshotCreatedAt(ctx, ns, liveSM, rollbackLastID, rollbackLastBkt, containerName, false)
						if isSnapshotExpiredByAge(lastCreatedAt, maxAge, now) {
							expiredAge := now.Sub(lastCreatedAt).Round(time.Second)
							expiredEventMsg = fmt.Sprintf("Snapshot %s expired (age %s exceeds maxSnapshotAge %s)", rollbackLastID, expiredAge, maxAge)
							expiredSnapRefs = append(expiredSnapRefs, snapshotRef{id: rollbackLastID, bucket: rollbackLastBkt})
							excludedStateIDs = append(excludedStateIDs, rollbackLastID)

							prevStillFresh := false
							var prevCreatedAt time.Time
							var prevSlot gcsstore.WorkloadStateSlot
							expiredPrevForAnn := ""
							if previousSnapshotID != "" && previousSnapshotID != rollbackLastID {
								prevCreatedAt = c.resolveSnapshotCreatedAt(ctx, ns, liveSM, previousSnapshotID, previousSnapshotBucket, containerName, true)
								if !isSnapshotExpiredByAge(prevCreatedAt, maxAge, now) {
									switchFB := strings.TrimSpace(dm.FallbackPolicy)
									if switchFB == "" {
										switchFB, _, _ = unstructured.NestedString(liveSM.Object, "spec", "fallbackPolicy")
									}
									var slotExh bool
									var slotReason string
									var slotErr error
									prevSlot, slotExh, slotReason, slotErr = c.evaluatePreviousSnapshotSlotForSwitch(
										ctx, liveSM, &dm, dm.LogicalKey, switchFB, previousSnapshotID, previousSnapshotBucket, previousSnapshotBucket,
									)
									if slotErr != nil {
										c.log.Info("Deferring watchdog rollback promotion of previousSnapshotID after WorkloadState read error",
											"migration", name, "namespace", ns, "previousSnapshotID", previousSnapshotID, "error", slotErr.Error())
										return liveSM, false
									}
									if slotExh {
										c.log.Info("Rejecting watchdog rollback promotion of globally exhausted previousSnapshotID",
											"migration", name, "namespace", ns, "previousSnapshotID", previousSnapshotID,
											"attempts", prevSlot.Attempts, "reason", slotReason)
										expiredEventMsg = fmt.Sprintf("%s and previous snapshot %s is globally exhausted (%s)",
											expiredEventMsg, previousSnapshotID, cmp.Or(slotReason, "exhausted"))
										excludedStateIDs = append(excludedStateIDs, previousSnapshotID)
									} else {
										prevStillFresh = true
									}
								} else {
									expiredPrevForAnn = previousSnapshotID
									expiredSnapRefs = append(expiredSnapRefs, snapshotRef{id: previousSnapshotID, bucket: previousSnapshotBucket})
									excludedStateIDs = append(excludedStateIDs, previousSnapshotID)
								}
							}
							prevDeleted, _, _ := unstructured.NestedInt64(smCopy.Object, "status", "gcDeletedSnapshots")
							status["gcDeletedSnapshots"] = prevDeleted + int64(len(expiredSnapRefs))
							if prevStillFresh {
								restoreTargetSnap, _, _ := unstructured.NestedString(smCopy.Object, "status", "restoreTargetSnapshotID")
								restoreTargetSnap = strings.TrimSpace(restoreTargetSnap)
								alreadyTargeted := restoreTargetSnap == previousSnapshotID
								seededAttempts := max(0, prevSlot.Attempts)
								seededInterruptions := max(0, prevSlot.Interruptions)
								seededCrashes := max(0, prevSlot.PostRestoreCrashCount)
								if alreadyTargeted {
									crAtt, _, _ := unstructured.NestedInt64(smCopy.Object, "status", "restoreAttempts")
									crIntr, _, _ := unstructured.NestedInt64(smCopy.Object, "status", "restoreInterruptions")
									crCrash, _, _ := unstructured.NestedInt64(smCopy.Object, "status", "postRestoreCrashCount")
									seededAttempts = max(seededAttempts, crAtt)
									seededInterruptions = max(seededInterruptions, crIntr)
									seededCrashes = max(seededCrashes, crCrash)
								} else {
									status["failureReason"] = ""
								}
								status["lastSnapshotID"] = previousSnapshotID
								status["snapshotBucket"] = previousSnapshotBucket
								if !prevCreatedAt.IsZero() {
									status["lastSnapshotCreatedAt"] = prevCreatedAt.UTC().Format(time.RFC3339)
								} else {
									status["lastSnapshotCreatedAt"] = ""
								}
								status["previousSnapshotID"] = ""
								status["previousSnapshotBucket"] = ""
								status["previousSnapshotCreatedAt"] = ""
								if restoreTargetSnap != "" {
									status["restoreTargetSnapshotID"] = ""
									promotedPrevClearRT = true
								}
								status["restoreAttempts"] = seededAttempts
								status["restoreInterruptions"] = seededInterruptions
								status["postRestoreCrashCount"] = seededCrashes
								promotedPrevID = previousSnapshotID
								promotedPrevBucket = previousSnapshotBucket
								promotedPrevAttempts = seededAttempts
								promotedPrevSeedBaseline = !alreadyTargeted
								rollbackLastID = previousSnapshotID
								rollbackLastBkt = previousSnapshotBucket
							} else {
								status["lastSnapshotID"] = ""
								status["snapshotBucket"] = ""
								status["lastSnapshotCreatedAt"] = ""
								status["previousSnapshotID"] = ""
								status["previousSnapshotBucket"] = ""
								status["previousSnapshotCreatedAt"] = ""
								status["restoreTargetSnapshotID"] = ""
								allowEmptyStateSync = true
								expiredAnnVal = formatExpiredSnapshotAnnotation(inProgressSnapshotID, lastSnapshotID, expiredPrevForAnn)
								rollbackLastID = ""
								rollbackLastBkt = ""
							}
						}
					}
				}

				if rollbackLastID != "" {
					c.log.Info("Rolling back to previous committed snapshot after interrupted preemption snapshot",
						"migration", name,
						"interruptedSnapshotID", inProgressSnapshotID,
						"rollbackSnapshotID", rollbackLastID,
					)
					status["phase"] = nextPhase
					status["message"] = fmt.Sprintf("Snapshot %s interrupted before deadline%s; cleaning up partial objects and rolling back to previous committed snapshot %s", inProgressSnapshotID, partialNote, rollbackLastID)
				} else if workload.NormalizeFallbackPolicy(dm.FallbackPolicy) == workload.FallbackColdRestart {
					coldCount, _, _ := unstructured.NestedInt64(smCopy.Object, "status", "coldRestartCount")
					if expiredEventMsg != "" {
						coldMsg = fmt.Sprintf("Snapshot %s interrupted before deadline%s and %s; fallbackPolicy=ColdRestart restarting from step 0", inProgressSnapshotID, partialNote, expiredEventMsg)
						status["lastColdRestartReason"] = expiredEventMsg
					} else {
						coldMsg = fmt.Sprintf("Snapshot %s interrupted with no prior snapshot%s; fallbackPolicy=ColdRestart restarting from step 0", inProgressSnapshotID, partialNote)
					}
					status["phase"] = "Migrating (ColdRestart)"
					status["activePod"] = ""
					status["activePodUID"] = ""
					status["coldRestartCount"] = coldCount + 1
					status["message"] = coldMsg
					emitColdRestart = true
				} else {
					status["phase"] = "Failed"
					if expiredEventMsg != "" {
						status["message"] = fmt.Sprintf("hibernaut %s/%s: Snapshot %s interrupted before deadline%s and %s under fallback-policy=Fail; refusing step-0 cold restart",
							ns, name, inProgressSnapshotID, partialNote, expiredEventMsg)
					} else {
						status["message"] = fmt.Sprintf("Snapshot %s interrupted before deadline%s and no previous snapshot exists", inProgressSnapshotID, partialNote)
					}
				}
				status["lastTransitionTime"] = now.UTC().Format(time.RFC3339)
				_ = unstructured.SetNestedMap(smCopy.Object, status, "status")
				// Perform resourceVersion-checked UpdateStatus rollback before any GCS
				// deletion (writing P's baseline first when seeding a newly promoted
				// previous snapshot so P is never exposed without its baseline).
				// If baseline or UpdateStatus fails (e.g. 409 Conflict because
				// hibernaut-agent concurrently promoted the snapshot), skip GCS
				// sync and deletion completely on this tick.
				if promotedPrevSeedBaseline && promotedPrevID != "" && promotedPrevAttempts > 0 {
					decision := captureRollbackDecisionState(liveSM)
					origDL, _, _ := unstructured.NestedString(liveSM.Object, "status", "captureDeadline")
					origDL = strings.TrimSpace(origDL)
					baseValidate := validatePrePromotionSnapshot(ns, name, lastSnapshotID, snapshotBucket, promotedPrevID, promotedPrevBucket, decision, true)
					validatePre := func(cand *unstructured.Unstructured) error {
						if vErr := baseValidate(cand); vErr != nil {
							return vErr
						}
						curDL, _, _ := unstructured.NestedString(cand.Object, "status", "captureDeadline")
						if strings.TrimSpace(curDL) != origDL {
							return fmt.Errorf("Hibernaut %s/%s captureDeadline changed while promoting %s", ns, name, promotedPrevID)
						}
						return nil
					}
					updated, uErr := c.updateStatusWithBaselineFirst(
						ctx, c.dynClient, ns, liveSM, promotedPrevID, promotedPrevAttempts, "watchdog rollback promotion",
						validatePre,
						func(base *unstructured.Unstructured) *unstructured.Unstructured {
							cp := base.DeepCopy()
							st, _, _ := unstructured.NestedMap(cp.Object, "status")
							if st == nil {
								st = map[string]interface{}{}
							}
							for _, k := range []string{
								"inProgressSnapshotID", "inProgressSnapshotBucket", "captureDeadline",
								"activePod", "activePodUID", "currentNode", "targetNode",
								"failureReason", "lastSnapshotID", "snapshotBucket", "lastSnapshotCreatedAt",
								"previousSnapshotID", "previousSnapshotBucket", "previousSnapshotCreatedAt",
								"restoreAttempts", "restoreInterruptions", "postRestoreCrashCount",
								"phase", "message", "lastTransitionTime",
							} {
								st[k] = status[k]
							}
							if promotedPrevClearRT {
								st["restoreTargetSnapshotID"] = ""
							}
							prevDeleted, _, _ := unstructured.NestedInt64(cp.Object, "status", "gcDeletedSnapshots")
							st["gcDeletedSnapshots"] = prevDeleted + int64(len(expiredSnapRefs))
							_ = unstructured.SetNestedMap(cp.Object, st, "status")
							return cp
						},
					)
					if uErr != nil {
						c.log.Info("Skipping interrupted snapshot GCS deletion after watchdog rollback baseline or UpdateStatus error",
							"migration", name, "snapshotID", inProgressSnapshotID, "error", uErr.Error())
						if errors.Is(uErr, errHibernautUIDReplaced) {
							return observedReplacementOr(uErr, updated, liveSM), true
						}
						if updated != nil {
							return updated, false
						}
						return liveSM, false
					}
					sm = updated
				} else {
					preTS := parseHibernautStatusTime(liveSM, "lastTransitionTime")
					preChargeSig := workloadStateRawChargeSignature(liveSM)
					updated, uErr := c.dynClient.Resource(hibernautGVR).Namespace(ns).UpdateStatus(ctx, smCopy, metav1.UpdateOptions{})
					if uErr != nil || updated == nil {
						errMsg := "nil response"
						if uErr != nil {
							errMsg = uErr.Error()
						}
						c.log.Info("Skipping interrupted snapshot GCS deletion after UpdateStatus conflict or error",
							"migration", name, "snapshotID", inProgressSnapshotID, "error", errMsg)
						return liveSM, false
					}
					if preChargeSig != "" && workloadStateRawChargeSignature(updated) == preChargeSig {
						c.recordPhaseOnlyTransition(liveSM.GetUID(), preTS, updated)
					}
					sm = updated
					if promotedPrevSeedBaseline && promotedPrevID != "" {
						refreshed, bErr := c.persistHydratedRestoreAttemptBaseline(
							ctx, c.dynClient, ns, sm, promotedPrevID, promotedPrevAttempts, false, false,
							validatePromotedSnapshotForBaseline(ns, name, promotedPrevID, promotedPrevBucket, captureRollbackDecisionState(sm)),
						)
						if errors.Is(bErr, errHibernautUIDReplaced) || apierrors.IsNotFound(bErr) {
							c.log.Info("Skipping watchdog rollback sync and deletion after Hibernaut UID changed or was deleted during baseline update",
								"migration", name, "namespace", ns, "snapshotID", promotedPrevID, "error", bErr.Error())
							return observedReplacementOr(bErr, refreshed, sm), true
						}
						if refreshed != nil {
							sm = refreshed
						}
						if bErr != nil {
							c.log.Info("Failed to persist hydrated restore-attempt baseline after watchdog rollback promotion",
								"migration", name, "namespace", ns, "snapshotID", promotedPrevID, "error", bErr.Error())
						}
					}
				}
				if expiredAnnVal != "" && status["phase"] != "Failed" {
					annCopy := sm.DeepCopy()
					anns := annCopy.GetAnnotations()
					if anns == nil {
						anns = make(map[string]string, 1)
					}
					if anns[annExpiredSnapshotID] != expiredAnnVal {
						anns[annExpiredSnapshotID] = expiredAnnVal
						annCopy.SetAnnotations(anns)
						if annUpdated, aErr := c.dynClient.Resource(hibernautGVR).Namespace(ns).Update(ctx, annCopy, metav1.UpdateOptions{}); aErr == nil && annUpdated != nil {
							sm = annUpdated
						}
					}
				}
				if expiredEventMsg != "" && c.canEmitEvents() {
					c.emitEvent(ctx, corev1.EventTypeWarning, events.ReasonSnapshotExpired, expiredEventMsg,
						events.RefFromUnstructured(sm, "hibernaut.gke.io/v1alpha1", "Hibernaut"),
						events.ObjectRef{APIVersion: dm.OwnerAPIVer, Kind: dm.WorkloadKind, Namespace: dm.Namespace, Name: dm.WorkloadName, UID: dm.OwnerUID},
					)
				}
				if emitColdRestart {
					metrics.Default().RecordColdRestart("checkpoint")
					c.emitEvent(ctx, corev1.EventTypeWarning, events.ReasonColdRestartFallback, coldMsg,
						events.RefFromUnstructured(sm, "hibernaut.gke.io/v1alpha1", "Hibernaut"),
						events.ObjectRef{APIVersion: dm.OwnerAPIVer, Kind: dm.WorkloadKind, Namespace: dm.Namespace, Name: dm.WorkloadName, UID: dm.OwnerUID},
					)
				}
				syncSM := sm
				expIDs := make([]string, 0, len(expiredSnapRefs)+1)
				expIDs = append(expIDs, inProgressSnapshotID)
				for _, expRef := range expiredSnapRefs {
					expIDs = append(expIDs, expRef.id)
				}
				if refreshed, refReplaced, _ := c.persistAuthorizedGCOnHibernautForUIDWithClient(ctx, c.dynClient, ns, name, origUID, strings.TrimSpace(currentNode), expIDs...); refReplaced {
					return cmp.Or(refreshed, sm), true
				} else if refreshed != nil {
					sm = refreshed
				}
				if nextTargetNode != "" && nextTargetNode != strings.TrimSpace(currentNode) {
					if refreshed, refReplaced, _ := c.persistAuthorizedGCOnHibernautForUIDWithClient(ctx, c.dynClient, ns, name, origUID, nextTargetNode); refReplaced {
						return cmp.Or(refreshed, sm), true
					} else if refreshed != nil {
						sm = refreshed
					}
				}
				syncRes, _ := c.syncWorkloadStateToGCSWithOptions(ctx, syncSM, dm.LogicalKey, workloadStateSyncOptions{
					allowEmptySnapshot:  allowEmptyStateSync,
					excludedSnapshotIDs: excludedStateIDs,
				})
				if syncRes.notFound || (syncRes.liveSM != nil && hibernautUIDChanged(origUID, syncRes.liveSM.GetUID())) {
					return cmp.Or(syncRes.liveSM, sm), true
				}
				if !syncRes.logicalKeyMismatch {
					c.enqueueAsyncSnapshotDelete(ctx, ns, inProgressSnapshotID, inProgressSnapshotBucket)
					for _, expRef := range expiredSnapRefs {
						c.enqueueAsyncSnapshotDelete(ctx, ns, expRef.id, expRef.bucket)
					}
				}
			}
			if activePod != "" && !dm.Suspended && status["phase"] != "Failed" {
				p := c.getCachedPodReadOnly(ns, activePod)
				if p == nil && c.clientset != nil {
					if fetched, pErr := c.clientset.CoreV1().Pods(ns).Get(ctx, activePod, metav1.GetOptions{}); pErr == nil {
						p = fetched
					}
				}
				if p != nil && podRecreatableByController(p) {
					c.disownAndDeletePod(ctx, ns, activePod)
				}
			}
		}
	}

	// 3. Ensure any lingering source Pod in Migrating phase (when not suspended) is disowned.
	if phase == "Migrating" && !dm.Suspended && activePod != "" && lastSnapshotID != "" {
		p := c.getCachedPodReadOnly(ns, activePod)
		if p == nil && c.clientset != nil {
			if fetched, pErr := c.clientset.CoreV1().Pods(ns).Get(ctx, activePod, metav1.GetOptions{}); pErr == nil {
				p = fetched
			}
		}
		if p != nil &&
			!(p.Status.Phase == corev1.PodPending && strings.TrimSpace(p.Spec.NodeName) == "") &&
			!isPodCreatedAfterMigratingSnapshot(p, sm, lastSnapshotID) {
			rf := strings.TrimSpace(p.Annotations[annRestoreFrom])
			exhaustedID, _, _ := unstructured.NestedString(sm.Object, "status", "exhaustedSnapshotID")
			exhaustedID = strings.TrimSpace(exhaustedID)
			trimmedLast := strings.TrimSpace(lastSnapshotID)
			trimmedPrev := strings.TrimSpace(previousSnapshotID)
			trimmedRT := strings.TrimSpace(restoreTargetSnapshotID)
			matchesExpectedRestore := rf == trimmedLast ||
				(trimmedPrev != "" && rf == trimmedPrev) ||
				(trimmedRT != "" && rf == trimmedRT) ||
				strings.HasPrefix(rf, pendingRestorePrefix)
			targetingLiveNMinus1 := trimmedRT != "" && trimmedPrev != "" && trimmedRT == trimmedPrev && trimmedRT != exhaustedID
			exhaustedColdRestart := !targetingLiveNMinus1 && exhaustedID != "" &&
				(exhaustedID == trimmedLast || (trimmedRT != "" && exhaustedID == trimmedRT))
			if podRecreatableByController(p) && !matchesExpectedRestore && !exhaustedColdRestart {
				// Re-verify live Hibernaut status before disowning so a concurrent ColdRestart
				// admission transition (clearing lastSnapshotID or leaving Migrating) cannot race
				// with a stale cached CR and disown the newly admitted replacement Pod.
				canDisown := true
				if c.dynClient != nil {
					liveSM, lErr := c.dynClient.Resource(hibernautGVR).Namespace(ns).Get(ctx, name, metav1.GetOptions{})
					if lErr != nil || liveSM == nil {
						canDisown = false
					} else if hibernautUIDChanged(origUID, liveSM.GetUID()) {
						return liveSM, true
					} else {
						sm = liveSM
						livePhase, _, _ := unstructured.NestedString(liveSM.Object, "status", "phase")
						liveActivePod, _, _ := unstructured.NestedString(liveSM.Object, "status", "activePod")
						liveLast, _, _ := unstructured.NestedString(liveSM.Object, "status", "lastSnapshotID")
						livePrev, _, _ := unstructured.NestedString(liveSM.Object, "status", "previousSnapshotID")
						liveRT, _, _ := unstructured.NestedString(liveSM.Object, "status", "restoreTargetSnapshotID")
						liveExh, _, _ := unstructured.NestedString(liveSM.Object, "status", "exhaustedSnapshotID")
						liveLast = strings.TrimSpace(liveLast)
						livePrev = strings.TrimSpace(livePrev)
						liveRT = strings.TrimSpace(liveRT)
						liveExh = strings.TrimSpace(liveExh)
						liveTargetingNMinus1 := liveRT != "" && livePrev != "" && liveRT == livePrev && liveRT != liveExh
						liveExhaustedColdRestart := !liveTargetingNMinus1 && liveExh != "" &&
							(liveExh == liveLast || (liveRT != "" && liveExh == liveRT))
						if livePhase != "Migrating" ||
							strings.TrimSpace(liveActivePod) != activePod ||
							liveLast == "" ||
							rf == liveLast ||
							(livePrev != "" && rf == livePrev) ||
							(liveRT != "" && rf == liveRT) ||
							liveExhaustedColdRestart ||
							isPodCreatedAfterMigratingSnapshot(p, liveSM, liveLast) {
							canDisown = false
						}
					}
				}
				if canDisown {
					c.disownAndDeletePod(ctx, ns, activePod)
				}
			}
		}
	}
	return sm, false
}

func isPodCreatedAfterMigratingSnapshot(p *corev1.Pod, sm *unstructured.Unstructured, lastSnapshotID string) bool {
	if p == nil || p.CreationTimestamp.IsZero() {
		return false
	}
	podCreated := p.CreationTimestamp.Time.UTC()
	if sm != nil {
		if raw, _, _ := unstructured.NestedString(sm.Object, "status", "lastSnapshotCreatedAt"); raw != "" {
			if ts, ok := parseRFC3339StatusTime(raw); ok && podCreated.After(ts) {
				return true
			}
		}
		if raw, _, _ := unstructured.NestedString(sm.Object, "status", "lastTransitionTime"); raw != "" {
			if ts, ok := parseRFC3339StatusTime(raw); ok && podCreated.After(ts) {
				return true
			}
		}
	}
	if snapID := strings.TrimSpace(lastSnapshotID); snapID != "" {
		if idx := strings.LastIndex(snapID, "-"); idx >= 0 && idx+1 < len(snapID) {
			if epochSec, err := strconv.ParseInt(snapID[idx+1:], 10, 64); err == nil && epochSec >= 1700000000 && epochSec <= 4102444800 {
				if podCreated.After(time.Unix(epochSec, 0).UTC()) {
					return true
				}
			}
		}
	}
	return false
}
