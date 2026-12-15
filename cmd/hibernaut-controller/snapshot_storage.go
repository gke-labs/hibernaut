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

// deleteSnapshotInOwnedBuckets deletes snapID strictly in the subset of candidateBuckets
// that belong to this cluster's owned bucket set O. Peer buckets in A \ O are skipped.
func (c *Controller) deleteSnapshotInOwnedBuckets(ctx context.Context, ns, snapID string, candidateBuckets []string) (gcsstore.DeleteStats, error) {
	var total gcsstore.DeleteStats
	snapID = strings.TrimSpace(snapID)
	if snapID != "" {
		c.invalidateCommittedSnapshotCache(snapID)
	}
	gcs := c.currentGCSClient()
	if gcs == nil || snapID == "" {
		return total, nil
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
	for _, bkt := range targets {
		st, err := gcs.WithBucket(bkt).DeleteSnapshotInNamespace(ctx, ns, snapID, c.log)
		if err != nil {
			if firstOwnedErr == nil {
				firstOwnedErr = err
			}
			continue
		}
		total.DeletedObjects += st.DeletedObjects
		total.ReclaimedBytes += st.ReclaimedBytes
	}
	return total, firstOwnedErr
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

func (c *Controller) syncWorkloadStateToGCS(ctx context.Context, sm *unstructured.Unstructured, logicalKey string) {
	c.syncWorkloadStateToGCSAllowEmpty(ctx, sm, logicalKey, false)
}

func (c *Controller) syncWorkloadStateToGCSAllowEmpty(ctx context.Context, sm *unstructured.Unstructured, logicalKey string, allowEmptySnapshot bool, excludedSnapshotIDs ...string) {
	gcs := c.currentGCSClient()
	if gcs == nil || sm == nil {
		return
	}
	logicalKey = strings.TrimSpace(logicalKey)
	var ok bool
	if logicalKey != "" {
		ok = isValidNamespaceLogicalKey(sm.GetNamespace(), logicalKey)
	} else {
		logicalKey, ok = validatedCRLogicalKey(sm, "")
	}
	if !ok {
		c.log.Info("Refusing to sync WorkloadState for cross-namespace or invalid logicalKey",
			"hibernaut", sm.GetName(),
			"namespace", sm.GetNamespace(),
			"logicalKey", logicalKey,
		)
		return
	}
	lastSnap, _, _ := unstructured.NestedString(sm.Object, "status", "lastSnapshotID")
	if !allowEmptySnapshot && strings.TrimSpace(lastSnap) == "" {
		return
	}
	snapBucket, _, _ := unstructured.NestedString(sm.Object, "status", "snapshotBucket")
	lastSnapCreatedAt, _, _ := unstructured.NestedString(sm.Object, "status", "lastSnapshotCreatedAt")
	prevSnap, _, _ := unstructured.NestedString(sm.Object, "status", "previousSnapshotID")
	prevSnapBucket, _, _ := unstructured.NestedString(sm.Object, "status", "previousSnapshotBucket")
	prevSnapCreatedAt, _, _ := unstructured.NestedString(sm.Object, "status", "previousSnapshotCreatedAt")
	containerName, _, _ := unstructured.NestedString(sm.Object, "status", "containerName")
	if strings.TrimSpace(lastSnap) != "" && (strings.TrimSpace(containerName) == "" || strings.TrimSpace(snapBucket) == "") {
		if resolvedCont, resolvedBkt, ok := c.resolveCommittedSnapshotContainerAndBucket(ctx, sm, lastSnap, containerName, snapBucket); ok {
			if strings.TrimSpace(containerName) == "" {
				containerName = resolvedCont
			}
			if strings.TrimSpace(snapBucket) == "" {
				snapBucket = resolvedBkt
			}
		}
	}
	phase, _, _ := unstructured.NestedString(sm.Object, "status", "phase")
	activeRestoreSnap, _, _ := unstructured.NestedString(sm.Object, "status", "activeRestoreSnapshotID")
	preempts, _, _ := unstructured.NestedInt64(sm.Object, "status", "preemptionCount")
	coldRestarts, _, _ := unstructured.NestedInt64(sm.Object, "status", "coldRestartCount")
	wlKind, _, _ := unstructured.NestedString(sm.Object, "spec", "workloadKind")
	wlName, _, _ := unstructured.NestedString(sm.Object, "spec", "workloadName")
	fb, _, _ := unstructured.NestedString(sm.Object, "spec", "fallbackPolicy")
	prebuiltWL, _, _ := unstructured.NestedString(sm.Object, "spec", "prebuiltWorkloadName")
	if strings.TrimSpace(prebuiltWL) == "" {
		prebuiltWL = extractPrebuiltWorkloadName(sm.GetLabels(), sm.GetAnnotations())
	}
	explicitKeyFlag, hasExplicitFlag, _ := unstructured.NestedBool(sm.Object, "spec", "explicitWorkloadKey")
	if !hasExplicitFlag {
		explicitKeyFlag = workload.HasExplicitWorkloadKey(sm)
	}
	specFP, _, _ := unstructured.NestedString(sm.Object, "spec", "specFingerprint")
	_, _, smOwnerUID := hibernautParentWorkload(sm)
	if err := gcs.SaveWorkloadStateExcludingSnapshots(ctx, gcsstore.WorkloadState{
		LogicalKey:                logicalKey,
		Namespace:                 sm.GetNamespace(),
		WorkloadKind:              wlKind,
		WorkloadName:              wlName,
		HibernautUID:              strings.TrimSpace(string(sm.GetUID())),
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
		Phase:                     phase,
		PreemptionCount:           preempts,
		ColdRestartCount:          coldRestarts,
		FallbackPolicy:            fb,
		UpdatedAt:                 c.now().UTC(),
	}, excludedSnapshotIDs...); err != nil {
		metrics.RecordWorkloadStateSyncFailure("controller")
		c.log.Error(err, "Failed to persist WorkloadState to object storage",
			"provider", storageLabelForClient(gcs),
			"hibernaut", sm.GetName(),
			"namespace", sm.GetNamespace(),
			"logicalKey", logicalKey,
			"bucket", gcs.Bucket,
		)
		if c.canEmitEvents() && c.allowRateLimitedWarning("workload-state-sync:"+sm.GetNamespace()+"/"+sm.GetName(), 10*time.Minute) {
			baseCtx := ctx
			if baseCtx == nil {
				baseCtx = context.Background()
			}
			evCtx, cancelEv := context.WithTimeout(context.WithoutCancel(baseCtx), 5*time.Second)
			msg := fmt.Sprintf("Failed to sync WorkloadState (%s) to %s://%s: %v", logicalKey, storageSchemeForClient(gcs), gcs.Bucket, err)
			c.emitEvent(evCtx, corev1.EventTypeWarning, events.ReasonWorkloadStateSyncFailed, msg, events.RefFromUnstructured(sm, "hibernaut.gke.io/v1alpha1", "Hibernaut"))
			cancelEv()
		}
	}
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
	if c.currentGCSClient() == nil || sm == nil {
		return sm
	}
	ns := sm.GetNamespace()
	name := sm.GetName()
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
			liveSM, lErr := c.dynClient.Resource(hibernautGVR).Namespace(ns).Get(ctx, name, metav1.GetOptions{})
			if lErr == nil && liveSM != nil {
				livePhase, _, _ := unstructured.NestedString(liveSM.Object, "status", "phase")
				liveLast, _, _ := unstructured.NestedString(liveSM.Object, "status", "lastSnapshotID")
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
					if updated, uErr := c.dynClient.Resource(hibernautGVR).Namespace(ns).UpdateStatus(ctx, smCopy, metav1.UpdateOptions{}); uErr == nil {
						sm = updated
						if refreshed := c.persistAuthorizedGCOnHibernautWithClient(ctx, c.dynClient, ns, name, "", previousSnapshotID); refreshed != nil {
							sm = refreshed
						}
						c.syncWorkloadStateToGCS(ctx, sm, dm.LogicalKey)
						c.enqueueAsyncSnapshotDelete(ctx, ns, previousSnapshotID, cmp.Or(livePrevBkt, previousSnapshotBucket))
					}
				}
			}
		}
	}

	// 1b. Post-Resume Fallback Pruning when maxFallbackSnapshots == 0.
	sm = c.pruneFallbackSnapshotIfZeroOnResume(ctx, sm, dm)

	// 1b2. Prompt async GC for snapshots confirmed incompatible on ClusterWideABISkew ColdRestart
	// once >= 15m have elapsed and zero matching Ready nodes satisfy the snapshot ABI.
	sm = c.reconcileClusterWideABISkewGC(ctx, sm, &dm)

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
			if updatedSM, _, _, _ := c.expireStaleSnapshotsIfNeeded(ctx, sm, ns, nil, &dm, false); updatedSM != nil {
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
				return sm
			}
			livePhase, _, _ := unstructured.NestedString(liveSM.Object, "status", "phase")
			liveInProg, _, _ := unstructured.NestedString(liveSM.Object, "status", "inProgressSnapshotID")
			if livePhase != "Snapshotting" || liveInProg != inProgressSnapshotID {
				return liveSM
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
					return liveSM
				}
			}

			smCopy := liveSM.DeepCopy()
			lastSnapshotID, _, _ = unstructured.NestedString(smCopy.Object, "status", "lastSnapshotID")
			snapshotBucket, _, _ = unstructured.NestedString(smCopy.Object, "status", "snapshotBucket")
			previousSnapshotID, _, _ = unstructured.NestedString(smCopy.Object, "status", "previousSnapshotID")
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
				return smCopy
			}
			if ok {
				c.log.Info("Promoting completed in-progress snapshot after source pod exit",
					"migration", name, "snapshotID", inProgressSnapshotID, "bucket", verifiedBkt)
				priorLastCreatedAt, _, _ := unstructured.NestedString(smCopy.Object, "status", "lastSnapshotCreatedAt")
				if lastSnapshotID != "" && lastSnapshotID != inProgressSnapshotID {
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
				if uErr != nil {
					c.log.Info("Skipping post-promotion cleanup after UpdateStatus conflict or error",
						"migration", name, "snapshotID", inProgressSnapshotID, "error", uErr.Error())
					return liveSM
				}
				c.detectAndWarnStaleCRDSchema(ctx, ns, name, status, updated)
				sm = updated
				if nextTargetNode != "" {
					if refreshed := c.persistAuthorizedGCOnHibernautWithClient(ctx, c.dynClient, ns, name, nextTargetNode); refreshed != nil {
						sm = refreshed
					}
				}
				c.syncWorkloadStateToGCS(ctx, sm, dm.LogicalKey)
				if previousSnapshotID != "" && previousSnapshotID != lastSnapshotID && previousSnapshotID != inProgressSnapshotID {
					if !isSnapshotActivelyRestoring(sm, previousSnapshotID, now) && !isWithinFailedSnapshotTTL(sm, c.effectiveFailedSnapshotTTL(), now) {
						if refreshed := c.persistAuthorizedGCOnHibernautWithClient(ctx, c.dynClient, ns, name, "", previousSnapshotID); refreshed != nil {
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
							if previousSnapshotID != "" && previousSnapshotID != rollbackLastID {
								prevCreatedAt = c.resolveSnapshotCreatedAt(ctx, ns, liveSM, previousSnapshotID, previousSnapshotBucket, containerName, true)
								if !isSnapshotExpiredByAge(prevCreatedAt, maxAge, now) {
									prevStillFresh = true
								} else {
									expiredSnapRefs = append(expiredSnapRefs, snapshotRef{id: previousSnapshotID, bucket: previousSnapshotBucket})
									excludedStateIDs = append(excludedStateIDs, previousSnapshotID)
								}
							}
							prevDeleted, _, _ := unstructured.NestedInt64(smCopy.Object, "status", "gcDeletedSnapshots")
							status["gcDeletedSnapshots"] = prevDeleted + int64(len(expiredSnapRefs))
							if prevStillFresh {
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
								expiredAnnVal = formatExpiredSnapshotAnnotation(inProgressSnapshotID, lastSnapshotID, previousSnapshotID)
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
				// Perform resourceVersion-checked UpdateStatus rollback FIRST.
				// If UpdateStatus fails (e.g. 409 Conflict because hibernaut-agent concurrently
				// promoted the snapshot), skip GCS deletion completely on this tick.
				updated, uErr := c.dynClient.Resource(hibernautGVR).Namespace(ns).UpdateStatus(ctx, smCopy, metav1.UpdateOptions{})
				if uErr != nil {
					c.log.Info("Skipping interrupted snapshot GCS deletion after UpdateStatus conflict or error",
						"migration", name, "snapshotID", inProgressSnapshotID, "error", uErr.Error())
					return liveSM
				}
				sm = updated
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
				if allowEmptyStateSync || len(excludedStateIDs) > 0 {
					c.syncWorkloadStateToGCSAllowEmpty(ctx, sm, dm.LogicalKey, allowEmptyStateSync, excludedStateIDs...)
				} else {
					c.syncWorkloadStateToGCS(ctx, sm, dm.LogicalKey)
				}
				c.enqueueAsyncSnapshotDelete(ctx, ns, inProgressSnapshotID, inProgressSnapshotBucket)
				for _, expRef := range expiredSnapRefs {
					c.enqueueAsyncSnapshotDelete(ctx, ns, expRef.id, expRef.bucket)
				}
				expIDs := make([]string, 0, len(expiredSnapRefs)+1)
				expIDs = append(expIDs, inProgressSnapshotID)
				for _, expRef := range expiredSnapRefs {
					expIDs = append(expIDs, expRef.id)
				}
				if refreshed := c.persistAuthorizedGCOnHibernautWithClient(ctx, c.dynClient, ns, name, strings.TrimSpace(currentNode), expIDs...); refreshed != nil {
					sm = refreshed
				}
				if nextTargetNode != "" && nextTargetNode != strings.TrimSpace(currentNode) {
					if refreshed := c.persistAuthorizedGCOnHibernautWithClient(ctx, c.dynClient, ns, name, nextTargetNode); refreshed != nil {
						sm = refreshed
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
	return sm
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
