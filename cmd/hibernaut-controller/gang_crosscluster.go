// Copyright 2026 Google LLC
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//     http://www.apache.org/licenses/LICENSE-2.0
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
	"slices"
	"strconv"
	"strings"
	"sync"
	"time"

	"golang.org/x/sync/errgroup"
	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/types"

	"github.com/gke-labs/hibernaut/pkg/events"
	"github.com/gke-labs/hibernaut/pkg/gang"
	"github.com/gke-labs/hibernaut/pkg/gcsstore"
	"github.com/gke-labs/hibernaut/pkg/workload"
)

// effectiveGangClusterID returns the stable cluster-local UID of the hibernaut-gang-state-0
// ConfigMap, creating it if absent. It fails closed on any API error or empty UID and never
// falls back to CLUSTER_NAME, Secrets, or Pod names.
func (c *Controller) effectiveGangClusterID(ctx context.Context) (string, error) {
	return c.effectiveGangClusterIDWithCreate(ctx, true)
}

func (c *Controller) effectiveGangClusterIDWithCreate(ctx context.Context, allowCreate bool) (string, error) {
	g := c.currentGang()
	if g == nil {
		return "", fmt.Errorf("gang cluster ID unavailable: multi-node coordination is disabled")
	}
	g.clusterIDMu.Lock()
	defer g.clusterIDMu.Unlock()
	if g.clusterID != "" {
		return g.clusterID, nil
	}
	kubeClient := c.gangKubeClient()
	if kubeClient == nil {
		return "", fmt.Errorf("gang cluster ID unavailable: kubernetes client unavailable")
	}
	ns := c.gangNamespace()
	shard0 := gang.StateShardPrefix + "0"
	cm, err := kubeClient.CoreV1().ConfigMaps(ns).Get(ctx, shard0, metav1.GetOptions{})
	if apierrors.IsNotFound(err) {
		if !allowCreate {
			return "", nil
		}
		created, cErr := kubeClient.CoreV1().ConfigMaps(ns).Create(ctx, &corev1.ConfigMap{
			ObjectMeta: metav1.ObjectMeta{
				Name:      shard0,
				Namespace: ns,
				Labels:    gangStateShardLabels(),
			},
		}, metav1.CreateOptions{})
		if apierrors.IsAlreadyExists(cErr) {
			cm, err = kubeClient.CoreV1().ConfigMaps(ns).Get(ctx, shard0, metav1.GetOptions{})
			if err != nil {
				return "", fmt.Errorf("get %s/%s for gang cluster ID after create conflict: %w", ns, shard0, err)
			}
		} else if cErr != nil {
			return "", fmt.Errorf("create %s/%s for gang cluster ID: %w", ns, shard0, cErr)
		} else {
			cm = created
		}
	} else if err != nil {
		return "", fmt.Errorf("get %s/%s for gang cluster ID: %w", ns, shard0, err)
	}
	uid := ""
	if cm != nil {
		uid = strings.TrimSpace(string(cm.UID))
	}
	if uid == "" {
		return "", fmt.Errorf("gang cluster ID unavailable: ConfigMap %s/%s has empty UID", ns, shard0)
	}
	g.clusterID = uid
	return g.clusterID, nil
}

func (c *Controller) invalidateGangPinCache() {
	c.clearAllGCPinDeferBackoff()
	g := c.currentGang()
	if g == nil {
		return
	}
	g.pinCacheMu.Lock()
	g.pinCacheGen++
	g.pinCacheKey = ""
	g.pinCacheAt = time.Time{}
	g.pinCacheIDs = nil
	g.pinCacheBuckets = nil
	g.pinCacheUnbucketed = false
	g.pinCacheErr = nil
	g.pinCacheErrKey = ""
	g.pinCacheErrGen = 0
	g.pinCacheErrAt = time.Time{}
	g.pinCacheMu.Unlock()
}

func gangMemberIdentity(spec *gang.Spec, index int) (string, string) {
	if spec != nil && spec.MemberIdentity != nil {
		if smName, repKey := spec.MemberIdentity(index); smName != "" {
			return smName, repKey
		}
	}
	smName := workload.ReplicaMigrationName(spec.RootKind, spec.RootName, "", 0, index)
	repKey := ""
	if index > 0 {
		repKey = strconv.Itoa(index)
	}
	return smName, repKey
}

func gangMemberExplicitWorkloadKey(spec *gang.Spec, index int) string {
	if spec == nil {
		return ""
	}
	tplLabels, tplAnns := spec.TemplateLabels, spec.TemplateAnnotations
	if spec.MemberTemplateMetadata != nil && index >= 0 && index < spec.Size {
		tplLabels, tplAnns = spec.MemberTemplateMetadata(index)
	} else if len(spec.RayGroups) > 0 {
		for i := range spec.RayGroups {
			g := &spec.RayGroups[i]
			if index >= g.Offset && index-g.Offset < g.Replicas {
				if index != spec.Index || len(g.TemplateLabels) > 0 || len(g.TemplateAnns) > 0 {
					tplLabels, tplAnns = g.TemplateLabels, g.TemplateAnns
				}
				break
			}
		}
	}
	return workload.ExplicitWorkloadKey(
		mergeStringMaps(spec.RootLabels, tplLabels),
		mergeStringMaps(spec.RootAnnotations, tplAnns),
	)
}

func (c *Controller) gangMemberLogicalKey(spec *gang.Spec, index int) string {
	smName, repKey := gangMemberIdentity(spec, index)
	explicitKey := gangMemberExplicitWorkloadKey(spec, index)
	return workload.BuildLogicalKey(spec.Namespace, smName, repKey, explicitKey)
}

func (c *Controller) effectiveGangUnclaimedTTL() time.Duration {
	ttl := gang.UnclaimedManifestTTL
	if c != nil && c.defaultMaxSnapshotAge > ttl {
		ttl = c.defaultMaxSnapshotAge
	}
	return ttl
}

func hasExplicitGangWKey(_ *corev1.Pod, spec *gang.Spec) bool {
	return spec != nil && spec.HasExplicitWKey()
}

func gangFallbackPolicy(pod *corev1.Pod, spec *gang.Spec) string {
	var podAnns, tmplAnns, rootAnns map[string]string
	if pod != nil {
		podAnns = pod.Annotations
	}
	if spec != nil {
		tmplAnns = spec.TemplateAnnotations
		rootAnns = spec.RootAnnotations
	}
	// Resolve the strictest policy across the incoming Pod, root, and all member
	// templates so a ColdRestart member never weakens a Fail-protected gang.
	isFail := func(anns map[string]string) bool {
		return anns != nil && workload.NormalizeFallbackPolicy(anns[workload.AnnotationFallbackPolicy]) == workload.FallbackFail
	}
	if isFail(podAnns) || isFail(tmplAnns) || isFail(rootAnns) {
		return workload.FallbackFail
	}
	if spec != nil {
		if spec.HeadTemplatePod != nil && isFail(spec.HeadTemplatePod.Annotations) {
			return workload.FallbackFail
		}
		for _, mt := range spec.MemberTemplates {
			if mt != nil && isFail(mt.Annotations) {
				return workload.FallbackFail
			}
		}
		for _, grp := range spec.RayGroups {
			if isFail(grp.TemplateAnns) {
				return workload.FallbackFail
			}
		}
	}
	raw := firstNonEmpty(
		podAnns[workload.AnnotationFallbackPolicy],
		tmplAnns[workload.AnnotationFallbackPolicy],
		rootAnns[workload.AnnotationFallbackPolicy],
	)
	return workload.NormalizeFallbackPolicy(raw)
}

func isGangFallbackPolicyFail(pod *corev1.Pod, spec *gang.Spec) bool {
	return gangFallbackPolicy(pod, spec) == workload.FallbackFail
}

func (c *Controller) isGangRecordFallbackPolicyFail(ctx context.Context, rec *gang.Record) bool {
	if rec == nil {
		return false
	}
	if workload.NormalizeFallbackPolicy(rec.FallbackPolicy) == workload.FallbackFail {
		return true
	}
	if c == nil {
		return false
	}
	dynClient := c.gangDynamicClient()
	if dynClient == nil {
		return false
	}
	for _, m := range rec.Members {
		if m == nil || strings.TrimSpace(m.HibernautName) == "" {
			continue
		}
		ns := cmp.Or(strings.TrimSpace(m.Namespace), strings.TrimSpace(rec.Namespace))
		if ns == "" {
			continue
		}
		sm, err := dynClient.Resource(hibernautGVR).Namespace(ns).Get(ctx, m.HibernautName, metav1.GetOptions{})
		if err != nil {
			if apierrors.IsNotFound(err) {
				continue
			}
			// Fail closed on lookup errors before overwriting an unverifiable manifest.
			return true
		}
		if sm == nil {
			continue
		}
		fb, _, _ := unstructured.NestedString(sm.Object, "spec", "fallbackPolicy")
		if strings.TrimSpace(fb) == "" {
			fb = sm.GetAnnotations()[workload.AnnotationFallbackPolicy]
		}
		if workload.NormalizeFallbackPolicy(fb) == workload.FallbackFail {
			return true
		}
	}
	return false
}

func (c *Controller) mutateGangManifestAllowingExpiredUnverifiable(
	ctx context.Context,
	gcs *gcsstore.Client,
	rec *gang.Record,
	now time.Time,
	fn func(cur *gcsstore.GangState) (*gcsstore.GangState, bool, error),
) (bool, error) {
	_, wrote, err := gcs.MutateGangStateCAS(ctx, rec.WKey, fn)
	var unverErr *gcsstore.GangManifestUnverifiableError
	if !errors.As(err, &unverErr) {
		return wrote, err
	}
	unclaimedTTL := c.effectiveGangUnclaimedTTL()
	if !unverErr.IsExpired(now, unclaimedTTL) || strings.TrimSpace(unverErr.Generation) == "" || c.isGangRecordFallbackPolicyFail(ctx, rec) {
		return false, err
	}
	_, wrote, err = gcs.MutateGangStateCASWithOptions(ctx, rec.WKey, gcsstore.GangStateCASOptions{
		OverwriteExpiredUnverifiable: true,
		Now:                          now,
		MaxUnclaimedAge:              unclaimedTTL,
	}, fn)
	return wrote, err
}

func gangRecordRootUID(rec *gang.Record) string {
	if rec == nil {
		return ""
	}
	return cmp.Or(strings.TrimSpace(rec.RootUID), strings.TrimSpace(rec.ID))
}

func gangRecordClaimRootUID(rec *gang.Record) string {
	if rec == nil {
		return ""
	}
	return cmp.Or(strings.TrimSpace(rec.ClaimRootUID), gangRecordRootUID(rec))
}

func hasCurrentGenGangClaim(rec *gang.Record) bool {
	return rec != nil && rec.ClaimClusterID != "" && (rec.ClaimGen == 0 || rec.ClaimGen == rec.Gen)
}

func isSameGangClaimOwner(claim *gcsstore.GangStateClaim, myCluster, myRootUID string, gen uint64) bool {
	return claim != nil &&
		myCluster != "" &&
		claim.ClusterID == myCluster &&
		(claim.RootUID == "" || claim.RootUID == myRootUID) &&
		(claim.Gen == 0 || claim.Gen == gen) &&
		claim.State != gcsstore.GangClaimStateOpening
}

func gangManifestCreatorMatches(cur *gcsstore.GangState, myCluster, myRootUID string) bool {
	if cur == nil {
		return false
	}
	if cur.CreatorRootUID != "" && (myRootUID == "" || cur.CreatorRootUID != myRootUID) {
		return false
	}
	if cur.CreatorClusterID != "" && (myCluster == "" || cur.CreatorClusterID != myCluster) {
		return false
	}
	return true
}

func computeRecordSelectionDigest(rec *gang.Record, targetGen uint64, defaultBucket string) (string, bool) {
	if rec == nil || rec.Size <= 0 || rec.Gen != targetGen {
		return "", false
	}
	members, allHaveSnap := buildGangStateMembers(rec, defaultBucket)
	if !allHaveSnap || len(members) != rec.Size {
		return "", false
	}
	return gcsstore.ComputeGangStateSelectionDigest(gcsstore.GangState{
		Gen:             targetGen,
		Size:            rec.Size,
		SpecFingerprint: rec.SpecFingerprint,
		VIPCIDR:         rec.VIPCIDR,
		Target:          rec.Target,
		Members:         members,
	}), true
}

// populateManifestSelectionDigest captures the complete immutable selection digest on rec
// before a reset or cut transition clears per-member snapshot fields.
func populateManifestSelectionDigest(rec *gang.Record, defaultBucket string) {
	if rec == nil || !rec.CrossCluster || !rec.ManifestWritten || rec.ManifestSelectionDigest != "" {
		return
	}
	targetGen := rec.ManifestGen
	if targetGen == 0 {
		targetGen = rec.Gen
	}
	if rec.ClaimSelectionDigest != "" && (rec.ClaimGen == 0 || rec.ClaimGen == targetGen) {
		rec.ManifestSelectionDigest = rec.ClaimSelectionDigest
		return
	}
	if digest, ok := computeRecordSelectionDigest(rec, targetGen, defaultBucket); ok {
		rec.ManifestSelectionDigest = digest
	}
}

func expectedTombstoneSelectionDigest(rec *gang.Record, targetGen uint64, defaultBucket string) string {
	if rec == nil {
		return ""
	}
	if rec.ClaimSelectionDigest != "" && (rec.ClaimGen == 0 || rec.ClaimGen == targetGen) {
		return rec.ClaimSelectionDigest
	}
	if rec.ManifestSelectionDigest != "" && (rec.ManifestGen == 0 || rec.ManifestGen == targetGen) {
		return rec.ManifestSelectionDigest
	}
	if digest, ok := computeRecordSelectionDigest(rec, targetGen, defaultBucket); ok {
		return digest
	}
	return ""
}

func hasNonEmptyCompleteGangMembers(st *gcsstore.GangState) bool {
	if st == nil || !st.Complete || len(st.Members) == 0 {
		return false
	}
	for _, m := range st.Members {
		if strings.TrimSpace(m.SnapshotID) == "" {
			return false
		}
	}
	return true
}

func (c *Controller) checkSupersedeOlderGangManifest(
	ctx context.Context,
	cur *gcsstore.GangState,
	rec *gang.Record,
	myCluster, myRootUID string,
	now time.Time,
	failPolicyKnown *bool,
	failPolicyVal *bool,
) error {
	sameRoot := cur.RootKind == rec.RootKind && cur.RootName == rec.RootName
	if !sameRoot && !rec.ExplicitWKey && !cur.Tombstone {
		return fmt.Errorf("refusing to overwrite gang manifest %s owned by %s/%s/%s with %s/%s/%s",
			rec.WKey, cur.Namespace, cur.RootKind, cur.RootName, rec.Namespace, rec.RootKind, rec.RootName)
	}
	if cur.Tombstone || cur.Claim == nil || cur.Claim.ClusterID == "" {
		return nil
	}
	wantClaimRootUID := gangRecordClaimRootUID(rec)
	if cur.Claim.State == gcsstore.GangClaimStateOpening {
		ownPriorOpened := myCluster != "" &&
			cur.Claim.ClusterID == myCluster &&
			(cur.Claim.RootUID == "" || cur.Claim.RootUID == myRootUID) &&
			(rec.ClaimOpenedGen == cur.Gen || (rec.ClaimGen == cur.Gen && gangClaimMatchesExact(cur.Claim, myCluster, wantClaimRootUID, rec.ClaimEpoch, cur.Gen)))
		ownUnackedOpening := !ownPriorOpened &&
			!tracksGangClaimForGen(rec, cur.Gen) &&
			isOwnUnackedSourceOpening(cur, cur.Claim, myCluster, myRootUID, cur.Gen, gcsstore.ComputeGangStateSelectionDigest(*cur))
		if ownPriorOpened || ownUnackedOpening {
			return nil
		}
		if cur.Claim.ClaimExpiresUnix > now.Unix() {
			return fmt.Errorf("refusing to supersede gang manifest %s gen %d while opening fence is active (owner %s until %d)",
				rec.WKey, cur.Gen, cur.Claim.ClusterID, cur.Claim.ClaimExpiresUnix)
		}
		if !*failPolicyKnown {
			*failPolicyVal = c.isGangRecordFallbackPolicyFail(ctx, rec)
			*failPolicyKnown = true
		}
		if *failPolicyVal {
			return fmt.Errorf("refusing to supersede gang manifest %s gen %d with expired opening fence under fallback-policy=Fail (owner %s)",
				rec.WKey, cur.Gen, cur.Claim.ClusterID)
		}
		return nil
	}
	if cur.Claim.ClaimExpiresUnix > now.Unix() && !isSameGangClaimOwner(cur.Claim, myCluster, myRootUID, cur.Gen) {
		return fmt.Errorf("refusing to supersede gang manifest %s gen %d held by live foreign claim %s (root %s) until %d",
			rec.WKey, cur.Gen, cur.Claim.ClusterID, cur.Claim.RootUID, cur.Claim.ClaimExpiresUnix)
	}
	return nil
}

func (c *Controller) syncGangManifest(ctx context.Context, rec *gang.Record) error {
	if !c.multiNodeActive() || rec == nil || !rec.CrossCluster || strings.TrimSpace(rec.WKey) == "" {
		return nil
	}
	if !rec.ManifestDirty && !rec.ManifestTombstone {
		return nil
	}
	gcs := c.currentGCSClient()
	if gcs == nil {
		return nil
	}
	now := c.now()
	if rec.ManifestTombstone {
		targetGen := rec.ManifestGen
		if targetGen == 0 {
			targetGen = rec.Gen
		}
		tombRes, err := c.tombstoneGangManifestDetailed(ctx, gcs, rec, now)
		if err != nil {
			return err
		}
		c.invalidateGangPinCache()
		_, _, err = c.mutateGangRecord(ctx, types.UID(rec.ID), func(cur *gang.Record) (*gang.Record, bool, error) {
			if cur == nil || !cur.ManifestTombstone || (cur.ManifestGen != 0 && cur.ManifestGen != targetGen) {
				return cur, false, nil
			}
			if tombRes.skippedClaimMismatch &&
				(cur.ClaimClusterID != rec.ClaimClusterID ||
					cur.ClaimEpoch != rec.ClaimEpoch ||
					cur.ClaimGen != rec.ClaimGen ||
					cur.ClaimOpening != rec.ClaimOpening) {
				return cur, false, nil
			}
			cur.ManifestTombstone = false
			cur.ManifestWritten = false
			cur.ManifestDirty = false
			cur.ManifestSelectionDigest = ""
			if cur.ClaimGen == 0 || cur.ClaimGen == targetGen || (tombRes.tombstonedGen > 0 && cur.ClaimGen == tombRes.tombstonedGen) {
				cur.ClearClaim()
			}
			return cur, true, nil
		})
		return err
	}
	if rec.ClaimFenced || rec.ClaimReleasePending {
		return nil
	}
	if cached := c.getCachedGangRecord(types.UID(rec.ID)); cached != nil && cached.Gen == rec.Gen && (cached.ClaimFenced || cached.ClaimReleasePending) {
		return nil
	}

	myCluster, cidErr := c.effectiveGangClusterID(ctx)
	if cidErr != nil {
		return cidErr
	}
	myRootUID := gangRecordRootUID(rec)
	wantClaimRootUID := gangRecordClaimRootUID(rec)

	complete := rec.Phase == gang.PhaseSuspended || (rec.Phase == gang.PhaseResuming && rec.CutMode == gang.ModeFullGang)
	members, allHaveSnap := buildGangStateMembers(rec, gcs.Bucket)
	if !allHaveSnap {
		complete = false
	}
	targetGen := rec.Gen
	if rec.ManifestGen > 0 {
		targetGen = rec.ManifestGen
	}
	wantDigest := gcsstore.ComputeGangStateSelectionDigest(gcsstore.GangState{
		Gen:             targetGen,
		Size:            rec.Size,
		SpecFingerprint: rec.SpecFingerprint,
		VIPCIDR:         rec.VIPCIDR,
		Target:          rec.Target,
		Members:         members,
	})
	var (
		conflictErr     error
		idempotent      bool
		durableDigest   string
		failPolicyKnown bool
		failPolicyVal   bool
	)
	wrote, err := c.mutateGangManifestAllowingExpiredUnverifiable(ctx, gcs, rec, now, func(cur *gcsstore.GangState) (*gcsstore.GangState, bool, error) {
		conflictErr = nil
		idempotent = false
		durableDigest = ""
		casNow := c.now()
		var prevHeadSvcs []string
		if len(rec.PreviousHeadServiceNames) > 0 {
			prevHeadSvcs = append([]string(nil), rec.PreviousHeadServiceNames...)
		}
		var (
			claim            *gcsstore.GangStateClaim
			lastEpoch        uint64
			creatorClusterID = myCluster
			creatorRootUID   = myRootUID
		)
		if cur != nil {
			if cur.Namespace != rec.Namespace {
				conflictErr = fmt.Errorf("refusing to overwrite gang manifest %s owned by %s/%s/%s with %s/%s/%s",
					rec.WKey, cur.Namespace, cur.RootKind, cur.RootName, rec.Namespace, rec.RootKind, rec.RootName)
				return cur, false, conflictErr
			}
			if cur.Gen > targetGen {
				conflictErr = fmt.Errorf("gang manifest %s already holds newer gen %d (tombstone=%v); refusing to write gen %d",
					rec.WKey, cur.Gen, cur.Tombstone, targetGen)
				return cur, false, conflictErr
			}
			if cur.Gen == targetGen && cur.Tombstone {
				conflictErr = fmt.Errorf("gang manifest %s gen %d is already tombstoned; refusing to overwrite",
					rec.WKey, targetGen)
				return cur, false, conflictErr
			}
			lastEpoch = cur.LastClaimEpoch
			if cur.Claim != nil && cur.Claim.Epoch > lastEpoch {
				lastEpoch = cur.Claim.Epoch
			}
			if cur.Gen < targetGen {
				if sErr := c.checkSupersedeOlderGangManifest(ctx, cur, rec, myCluster, myRootUID, casNow, &failPolicyKnown, &failPolicyVal); sErr != nil {
					conflictErr = sErr
					return cur, false, conflictErr
				}
			} else {
				// cur.Gen == targetGen && !cur.Tombstone
				if cur.RootKind != rec.RootKind || cur.RootName != rec.RootName {
					conflictErr = fmt.Errorf("refusing to overwrite gang manifest %s owned by %s/%s/%s with %s/%s/%s",
						rec.WKey, cur.Namespace, cur.RootKind, cur.RootName, rec.Namespace, rec.RootKind, rec.RootName)
					return cur, false, conflictErr
				}
				curDigest := gcsstore.ComputeGangStateSelectionDigest(*cur)
				hasCurClaim := cur.Claim != nil && cur.Claim.ClusterID != ""
				ownClaim := false
				if hasCurClaim {
					recOwns := rec.ClaimClusterID != "" && (rec.ClaimGen == 0 || rec.ClaimGen == targetGen)
					ownClaim = recOwns && gangClaimMatchesExact(cur.Claim, myCluster, wantClaimRootUID, rec.ClaimEpoch, targetGen)
					if !ownClaim {
						conflictErr = fmt.Errorf("gang manifest %s gen %d holds claim by (%s, %s, epoch %d, state=%s); refusing to overwrite",
							rec.WKey, targetGen, cur.Claim.ClusterID, cur.Claim.RootUID, cur.Claim.Epoch, cur.Claim.State)
						return cur, false, conflictErr
					}
				}
				if cur.Complete && cur.Claim != nil {
					if !complete {
						conflictErr = fmt.Errorf("gang manifest %s gen %d is already complete and claimed; refusing incomplete overwrite",
							rec.WKey, targetGen)
						return cur, false, conflictErr
					}
					if cur.Claim.SelectionDigest != "" && cur.Claim.SelectionDigest != curDigest {
						conflictErr = fmt.Errorf("gang manifest %s gen %d claim selection digest does not match stored members",
							rec.WKey, targetGen)
						return cur, false, conflictErr
					}
					matchesSelection := (rec.ClaimSelectionDigest != "" && rec.ClaimSelectionDigest == curDigest) ||
						(rec.ClaimSelectionDigest == "" && wantDigest == curDigest)
					if !matchesSelection {
						conflictErr = fmt.Errorf("gang manifest %s gen %d claimed selection digest diverges from local record",
							rec.WKey, targetGen)
						return cur, false, conflictErr
					}
					durableDigest = curDigest
					if cur.HeadServiceName == rec.HeadServiceName && slices.Equal(cur.PreviousHeadServiceNames, rec.PreviousHeadServiceNames) {
						idempotent = true
						return cur, false, nil
					}
					// Never rewrite cur.Members or immutable selection fields on a complete claimed manifest.
					next := *cur
					next.SchemaVersion = gcsstore.GangStateSchemaVersion
					next.Members = append([]gcsstore.GangStateMember(nil), cur.Members...)
					cc := *cur.Claim
					next.Claim = &cc
					next.LastClaimEpoch = lastEpoch
					next.HeadServiceName = rec.HeadServiceName
					next.PreviousHeadServiceNames = prevHeadSvcs
					next.UpdatedAtUnix = casNow.Unix()
					return &next, true, nil
				}
				if cur.Complete {
					if !complete {
						conflictErr = fmt.Errorf("gang manifest %s gen %d is already complete; refusing incomplete overwrite",
							rec.WKey, targetGen)
						return cur, false, conflictErr
					}
					if !gangManifestCreatorMatches(cur, myCluster, myRootUID) {
						conflictErr = fmt.Errorf("gang manifest %s gen %d was created by (%s, %s), not (%s, %s)",
							rec.WKey, targetGen, cur.CreatorClusterID, cur.CreatorRootUID, myCluster, myRootUID)
						return cur, false, conflictErr
					}
					if curDigest != wantDigest {
						conflictErr = fmt.Errorf("gang manifest %s gen %d is already complete with a divergent selection",
							rec.WKey, targetGen)
						return cur, false, conflictErr
					}
					durableDigest = curDigest
					if cur.HeadServiceName == rec.HeadServiceName && slices.Equal(cur.PreviousHeadServiceNames, rec.PreviousHeadServiceNames) {
						idempotent = true
						return cur, false, nil
					}
				} else {
					if !ownClaim && !gangManifestCreatorMatches(cur, myCluster, myRootUID) {
						conflictErr = fmt.Errorf("gang manifest %s gen %d incomplete manifest was created by (%s, %s), not (%s, %s)",
							rec.WKey, targetGen, cur.CreatorClusterID, cur.CreatorRootUID, myCluster, myRootUID)
						return cur, false, conflictErr
					}
					if ownClaim {
						if cur.Claim.SelectionDigest != "" && cur.Claim.SelectionDigest != wantDigest {
							conflictErr = fmt.Errorf("gang manifest %s gen %d claim selection digest does not match updated members",
								rec.WKey, targetGen)
							return cur, false, conflictErr
						}
						cc := *cur.Claim
						claim = &cc
					}
					if !complete && curDigest == wantDigest &&
						cur.HeadServiceName == rec.HeadServiceName &&
						slices.Equal(cur.PreviousHeadServiceNames, rec.PreviousHeadServiceNames) &&
						cur.CreatorRootUID != "" {
						idempotent = true
						return cur, false, nil
					}
				}
				creatorClusterID = cmp.Or(cur.CreatorClusterID, myCluster)
				creatorRootUID = cmp.Or(cur.CreatorRootUID, myRootUID)
			}
		}
		if complete {
			durableDigest = wantDigest
		}
		return &gcsstore.GangState{
			SchemaVersion:            gcsstore.GangStateSchemaVersion,
			WKey:                     rec.WKey,
			Namespace:                rec.Namespace,
			RootKind:                 rec.RootKind,
			RootName:                 rec.RootName,
			CreatorClusterID:         creatorClusterID,
			CreatorRootUID:           creatorRootUID,
			Gen:                      targetGen,
			Target:                   rec.Target,
			Size:                     rec.Size,
			VIPCIDR:                  rec.VIPCIDR,
			SpecFingerprint:          rec.SpecFingerprint,
			HeadServiceName:          rec.HeadServiceName,
			PreviousHeadServiceNames: prevHeadSvcs,
			Members:                  members,
			Complete:                 complete,
			Claim:                    claim,
			LastClaimEpoch:           lastEpoch,
			Tombstone:                false,
			UpdatedAtUnix:            casNow.Unix(),
		}, true, nil
	})
	if err != nil {
		if conflictErr != nil {
			c.emitGangEventRateLimited(ctx, fmt.Sprintf("manifest-conflict:%s:%d", rec.ID, targetGen),
				gangWarningRateLimit, specFromRecord(rec), gang.ReasonDegraded, conflictErr.Error())
			if g := c.currentGang(); g != nil {
				g.setGangManifestBackoff(gangManifestBackoffKey(rec), c.now(), gangManifestConflictBackoff)
			}
		}
		return err
	}
	if !wrote && !idempotent {
		return fmt.Errorf("gang manifest %s gen %d sync was skipped without durable match", rec.WKey, targetGen)
	}
	if wrote {
		c.invalidateGangPinCache()
	}
	_, _, err = c.mutateGangRecord(ctx, types.UID(rec.ID), func(cur *gang.Record) (*gang.Record, bool, error) {
		if cur == nil {
			return cur, false, nil
		}
		changed := false
		if complete && durableDigest != "" && cur.ManifestWritten && (cur.ManifestGen == 0 || cur.ManifestGen == targetGen) && cur.ManifestSelectionDigest != durableDigest {
			cur.ManifestSelectionDigest = durableDigest
			changed = true
		}
		if cur.ClaimGen > 0 && cur.ClaimGen < targetGen && !cur.ClaimReleasePending {
			// Retire only the superseded claim tuple; keep ClaimFenced,
			// OpenFencePending, and ClaimOpenedGen intact (unlike ClearClaim).
			cur.ClaimClusterID = ""
			cur.ClaimRootUID = ""
			cur.ClaimEpoch = 0
			cur.ClaimGen = 0
			cur.ClaimExpiresUnix = 0
			cur.ClaimSelectionDigest = ""
			cur.ClaimOpening = false
			changed = true
		}
		if cur.ManifestDirty && cur.Gen == rec.Gen && cur.Rev == rec.Rev {
			cur.ManifestDirty = false
			changed = true
		}
		return cur, changed, nil
	})
	return err
}

func buildGangStateMembers(rec *gang.Record, defaultBucket string) ([]gcsstore.GangStateMember, bool) {
	allHaveSnap := true
	members := make([]gcsstore.GangStateMember, 0, rec.Size)
	for i := 0; i < rec.Size; i++ {
		m := rec.Members[i]
		if m == nil {
			allHaveSnap = false
			continue
		}
		if m.SnapshotID == "" || m.SnapshotGen != rec.Gen {
			allHaveSnap = false
		}
		members = append(members, gcsstore.GangStateMember{
			Index:      i,
			LogicalKey: m.LogicalKey,
			SnapshotID: m.SnapshotID,
			Bucket:     cmp.Or(m.SnapshotBucket, defaultBucket),
		})
	}
	return members, allHaveSnap
}

func gangClaimMatchesExact(claim *gcsstore.GangStateClaim, clusterID, rootUID string, epoch, gen uint64) bool {
	if claim == nil || clusterID == "" || claim.ClusterID != clusterID {
		return false
	}
	if claim.RootUID != "" && claim.RootUID != rootUID {
		return false
	}
	if (claim.Epoch > 0 || epoch > 0) && claim.Epoch != epoch {
		return false
	}
	if claim.Gen > 0 && gen > 0 && claim.Gen != gen {
		return false
	}
	return true
}

func isOwnUnackedSourceOpening(cur *gcsstore.GangState, claim *gcsstore.GangStateClaim, myCluster, myRootUID string, manifestGen uint64, curDigest string) bool {
	if cur == nil || claim == nil || myCluster == "" || myRootUID == "" || manifestGen == 0 || curDigest == "" {
		return false
	}
	if claim.State != gcsstore.GangClaimStateOpening {
		return false
	}
	if claim.ClusterID != myCluster || claim.RootUID != myRootUID || claim.Epoch == 0 || claim.Gen != manifestGen {
		return false
	}
	if claim.SelectionDigest != curDigest {
		return false
	}
	return gangManifestCreatorMatches(cur, myCluster, myRootUID)
}

// tracksGangClaimForGen reports whether rec holds a claim tuple that could
// describe manifestGen. A strictly older generation's tuple is treated as
// unrecorded for own-source unacknowledged opening checks, while partial
// (ClaimGen == 0) and current or newer generation tuples stay strictly matched.
func tracksGangClaimForGen(rec *gang.Record, manifestGen uint64) bool {
	if rec == nil {
		return false
	}
	if rec.ClaimGen > 0 && rec.ClaimGen < manifestGen {
		return false
	}
	return rec.ClaimClusterID != "" || rec.ClaimEpoch > 0 || rec.ClaimGen > 0
}

func gangClaimOwnedForTombstone(cur *gcsstore.GangState, claim *gcsstore.GangStateClaim, myCluster string, rec *gang.Record, manifestGen uint64, curDigest, expectedDigest string) bool {
	if cur == nil || claim == nil || rec == nil || myCluster == "" || manifestGen == 0 {
		return false
	}
	if claim.ClusterID != myCluster || claim.RootUID == "" || claim.Epoch == 0 || claim.Gen != manifestGen {
		return false
	}
	if expectedDigest == "" || expectedDigest != curDigest {
		return false
	}
	if claim.SelectionDigest != "" && claim.SelectionDigest != curDigest {
		return false
	}
	if tracksGangClaimForGen(rec, manifestGen) {
		return rec.ClaimClusterID == myCluster &&
			rec.ClaimGen == manifestGen &&
			rec.ClaimEpoch > 0 &&
			rec.ClaimEpoch == claim.Epoch &&
			rec.ClaimRootUID != "" &&
			rec.ClaimRootUID == claim.RootUID
	}
	return isOwnUnackedSourceOpening(cur, claim, myCluster, gangRecordRootUID(rec), manifestGen, curDigest)
}

type gangTombstoneResult struct {
	tombstonedGen        uint64
	skippedClaimMismatch bool
}

func (c *Controller) tombstoneGangManifest(ctx context.Context, gcs *gcsstore.Client, rec *gang.Record, now time.Time) error {
	_, err := c.tombstoneGangManifestDetailed(ctx, gcs, rec, now)
	return err
}

func (c *Controller) tombstoneGangManifestDetailed(ctx context.Context, gcs *gcsstore.Client, rec *gang.Record, now time.Time) (gangTombstoneResult, error) {
	myCluster, cidErr := c.effectiveGangClusterID(ctx)
	if cidErr != nil {
		return gangTombstoneResult{}, cidErr
	}
	targetGen := rec.ManifestGen
	if targetGen == 0 {
		targetGen = rec.Gen
	}
	myRootUID := gangRecordRootUID(rec)
	expectedDigest := expectedTombstoneSelectionDigest(rec, targetGen, gcs.Bucket)
	postOpen := rec.ClaimOpenedGen == targetGen || rec.Phase == gang.PhaseRunning
	var res gangTombstoneResult
	wrote, err := c.mutateGangManifestAllowingExpiredUnverifiable(ctx, gcs, rec, now, func(cur *gcsstore.GangState) (*gcsstore.GangState, bool, error) {
		res = gangTombstoneResult{}
		if cur == nil {
			return cur, false, nil
		}
		if cur.Namespace != rec.Namespace {
			return cur, false, fmt.Errorf("refusing to tombstone gang manifest %s owned by %s/%s/%s as %s/%s/%s",
				rec.WKey, cur.Namespace, cur.RootKind, cur.RootName, rec.Namespace, rec.RootKind, rec.RootName)
		}
		if cur.RootKind != rec.RootKind || cur.RootName != rec.RootName {
			if rec.ExplicitWKey {
				c.log.Info("Skipping gang manifest tombstone because explicit workload key is held by another root",
					"wkey", rec.WKey, "gen", cur.Gen, "targetGen", targetGen, "ownerKind", cur.RootKind, "ownerName", cur.RootName)
				return cur, false, nil
			}
			return cur, false, fmt.Errorf("refusing to tombstone gang manifest %s owned by %s/%s/%s as %s/%s/%s",
				rec.WKey, cur.Namespace, cur.RootKind, cur.RootName, rec.Namespace, rec.RootKind, rec.RootName)
		}
		if cur.Tombstone || cur.Gen > targetGen {
			return cur, false, nil
		}
		curExpectedDigest := expectedDigest
		if cur.Gen < targetGen {
			if cur.Claim == nil || rec.ClaimGen == 0 || rec.ClaimGen != cur.Gen {
				return cur, false, nil
			}
			curExpectedDigest = expectedTombstoneSelectionDigest(rec, cur.Gen, gcs.Bucket)
		}
		curDigest := gcsstore.ComputeGangStateSelectionDigest(*cur)
		if cur.Claim != nil {
			if !gangClaimOwnedForTombstone(cur, cur.Claim, myCluster, rec, cur.Gen, curDigest, curExpectedDigest) {
				res.skippedClaimMismatch = true
				c.log.Info("Skipping gang manifest tombstone because claim owner or selection does not match",
					"wkey", rec.WKey, "gen", cur.Gen, "targetGen", targetGen, "postOpen", postOpen,
					"claimCluster", cur.Claim.ClusterID, "claimRootUID", cur.Claim.RootUID,
					"claimEpoch", cur.Claim.Epoch, "claimState", cur.Claim.State)
				return cur, false, nil
			}
		} else if cur.CreatorRootUID != "" {
			if !gangManifestCreatorMatches(cur, myCluster, myRootUID) || (cur.Complete && (curExpectedDigest == "" || curExpectedDigest != curDigest)) {
				c.log.Info("Skipping gang manifest tombstone because unclaimed manifest creator or selection does not match",
					"wkey", rec.WKey, "gen", cur.Gen, "targetGen", targetGen,
					"creatorCluster", cur.CreatorClusterID, "creatorRootUID", cur.CreatorRootUID, "complete", cur.Complete)
				return cur, false, nil
			}
		} else if !hasNonEmptyCompleteGangMembers(cur) || curExpectedDigest == "" || curExpectedDigest != curDigest {
			c.log.Info("Skipping legacy unclaimed gang manifest tombstone without matching complete selection; deferring to retention",
				"wkey", rec.WKey, "gen", cur.Gen, "targetGen", targetGen, "complete", cur.Complete)
			return cur, false, nil
		}
		next := *cur
		next.SchemaVersion = gcsstore.GangStateSchemaVersion
		if next.Claim != nil && next.Claim.Epoch > next.LastClaimEpoch {
			next.LastClaimEpoch = next.Claim.Epoch
		}
		next.Tombstone = true
		next.UpdatedAtUnix = now.Unix()
		res.tombstonedGen = cur.Gen
		return &next, true, nil
	})
	if err != nil {
		return gangTombstoneResult{}, err
	}
	if !wrote {
		res.tombstonedGen = 0
	}
	c.invalidateGangPinCache()
	return res, nil
}

type gangHydrationResult struct {
	rec           *gang.Record
	pendingSnapID string
	pendingBucket string
	warn          string
	genFloor      uint64
	claimedFresh  bool
}

func (c *Controller) gangHydrationSingleflightKey(pod *corev1.Pod, spec *gang.Spec, vipCIDR, specFP string) string {
	rootUID := string(cmp.Or(spec.EffectiveRootUID(), spec.ID))
	fbPolicy := gangFallbackPolicy(pod, spec)
	explicitWKey := hasExplicitGangWKey(pod, spec)
	h := sha256.New()
	writeField := func(s string) {
		_, _ = h.Write([]byte(s))
		_, _ = h.Write([]byte{0})
	}
	writeField(spec.RootKind)
	writeField(spec.RootName)
	writeField(strconv.Itoa(spec.Size))
	writeField(vipCIDR)
	writeField(specFP)
	writeField(fbPolicy)
	writeField(strconv.FormatBool(explicitWKey))
	writeField(strings.TrimSpace(spec.HeadServiceName))
	for i := 0; i < spec.Size; i++ {
		writeField(c.gangMemberLogicalKey(spec, i))
	}
	return spec.WKey + "\x00" + spec.Namespace + "\x00" + rootUID + "\x00" + fbPolicy + "\x00" + hex.EncodeToString(h.Sum(nil))
}

func rayHydrationLateAnnotations(spec *gang.Spec, members []gcsstore.GangStateMember, extraAnns ...map[string]string) map[string]string {
	out := make(map[string]string, 4)
	for _, extra := range extraAnns {
		for k, v := range extra {
			if v != "" && len(v) >= len(out[k]) {
				out[k] = v
			}
		}
	}
	var snapID, snapBucket string
	if spec != nil {
		for _, m := range members {
			if spec.Index >= 0 && m.Index != spec.Index {
				continue
			}
			if sid := strings.TrimSpace(m.SnapshotID); sid != "" {
				if len(sid) > len(snapID) {
					snapID = sid
				}
				if sbkt := strings.TrimSpace(m.Bucket); len(sbkt) > len(snapBucket) {
					snapBucket = sbkt
				}
			}
			if len(m.LogicalKey) > len(out[workload.AnnotationWorkloadKey]) {
				out[workload.AnnotationWorkloadKey] = m.LogicalKey
			}
			if m.Index >= 0 {
				if hibName, _ := gangMemberIdentity(spec, m.Index); len(hibName) > len(out["hibernaut.gke.io/migration-name"]) {
					out["hibernaut.gke.io/migration-name"] = hibName
				}
			}
		}
	}
	if snapID != "" && len(snapID) > len(out[annRestoreFrom]) {
		out[annRestoreFrom] = snapID
	}
	if (out[annRestoreFrom] != "" || snapID != "") && snapBucket != "" && len(snapBucket) > len(out[annSnapshotBucket]) {
		out[annSnapshotBucket] = snapBucket
	}
	return out
}

func rayHydrationRecordLateAnnotations(spec *gang.Spec, rec *gang.Record, extraAnns ...map[string]string) map[string]string {
	if rec == nil {
		return rayHydrationLateAnnotations(spec, nil, extraAnns...)
	}
	members := make([]gcsstore.GangStateMember, 0, len(rec.Members))
	for _, m := range rec.Members {
		if m == nil {
			continue
		}
		members = append(members, gcsstore.GangStateMember{
			Index:      m.Index,
			LogicalKey: m.LogicalKey,
			SnapshotID: m.SnapshotID,
			Bucket:     m.SnapshotBucket,
		})
	}
	return rayHydrationLateAnnotations(spec, members, extraAnns...)
}

func (c *Controller) validateRayHydrationPodMetadata(
	ctx context.Context,
	pod *corev1.Pod,
	spec *gang.Spec,
	g *gangController,
	prevHeadSvcs []string,
	headSvc string,
	gen uint64,
	isDryRun bool,
	extraAnns ...map[string]string,
) error {
	if pod == nil || spec == nil || g == nil || !spec.IsRay() {
		return nil
	}
	hasExtra := false
	for _, extra := range extraAnns {
		if len(extra) > 0 {
			hasExtra = true
			break
		}
	}
	if len(prevHeadSvcs) == 0 && strings.TrimSpace(headSvc) == "" && !hasExtra {
		return nil
	}
	checkSpec := spec
	if spec.Index < 0 && spec.Size > 0 {
		cp := *spec
		cp.Index = spec.Size - 1
		checkSpec = &cp
	}
	scratch := &gang.Record{HeadServiceName: strings.TrimSpace(spec.HeadServiceName)}
	gang.SeedRayPreviousHeadServiceNames(scratch, prevHeadSvcs, headSvc)
	if metaErr := validateProjectedGangPodMetadata(pod, checkSpec, g.vipCIDR, "", scratch.PreviousHeadServiceNames, gen, 0, extraAnns...); metaErr != nil {
		c.emitGangEvent(ctx, pod, spec, gang.ReasonOptInDeclined, metaErr.Error(), isDryRun)
		return &raySlotDeclineError{reason: gang.ReasonOptInDeclined, message: metaErr.Error()}
	}
	return nil
}

func (c *Controller) rayManifestEligibleForPreClaimMetaCheck(
	st *gcsstore.GangState,
	pod *corev1.Pod,
	spec *gang.Spec,
	g *gangController,
	specFP string,
	now time.Time,
) bool {
	if st == nil || st.Tombstone || !st.Complete || st.Namespace != spec.Namespace {
		return false
	}
	if st.Claim != nil {
		if st.Claim.State == gcsstore.GangClaimStateOpening {
			return false
		}
		if st.Claim.ClusterID != "" && st.Claim.ClaimExpiresUnix > now.Unix() {
			return false
		}
	}
	sameRoot := st.RootKind == spec.RootKind && st.RootName == spec.RootName
	if !sameRoot && !hasExplicitGangWKey(pod, spec) {
		return false
	}
	if st.VIPCIDR != g.vipCIDR.String() || st.Size != spec.Size || st.Size > gang.MaxMembersForCIDR(g.vipCIDR) {
		return false
	}
	if specFP != "" && st.SpecFingerprint != "" && st.SpecFingerprint != specFP {
		return false
	}
	if isUnclaimedGangManifestExpired(st, now, c.effectiveGangUnclaimedTTL()) {
		return false
	}
	if len(st.Members) != spec.Size {
		return false
	}
	byIndex := make(map[int]gcsstore.GangStateMember, len(st.Members))
	for _, m := range st.Members {
		byIndex[m.Index] = m
	}
	allowed := c.allowedBuckets()
	for i := 0; i < spec.Size; i++ {
		m, ok := byIndex[i]
		if !ok || strings.TrimSpace(m.SnapshotID) == "" || m.LogicalKey != c.gangMemberLogicalKey(spec, i) {
			return false
		}
		if bkt := strings.TrimSpace(m.Bucket); bkt != "" && len(allowed) > 0 && !c.isAllowedBucket(bkt) {
			return false
		}
	}
	return true
}

func (c *Controller) handleGangManifestLoadError(
	ctx context.Context,
	pod *corev1.Pod,
	spec *gang.Spec,
	gcs *gcsstore.Client,
	loadErr error,
	failPolicy bool,
	isDryRun bool,
) (string, error) {
	var idErr *gcsstore.GangManifestIdentityMismatchError
	if errors.As(loadErr, &idErr) {
		objDesc := cmp.Or(idErr.ObjectName, gcs.GangStateObjectName(spec.WKey))
		if bkt := cmp.Or(idErr.Bucket, gcs.Bucket); bkt != "" {
			objDesc = bkt + "/" + objDesc
		}
		warnMsg := fmt.Sprintf("Cross-cluster gang manifest %s (object %s) identity mismatch (%v); refusing adoption or overwrite",
			spec.WKey, objDesc, idErr)
		c.emitGangEvent(ctx, pod, spec, gang.ReasonConfigConflict, warnMsg, isDryRun)
		return "", newGangRetryableError("read cross-cluster gang manifest %s (object %s): %w", spec.WKey, objDesc, loadErr)
	}
	var unverErr *gcsstore.GangManifestUnverifiableError
	if errors.As(loadErr, &unverErr) {
		now := c.now()
		unclaimedTTL := c.effectiveGangUnclaimedTTL()
		grace := gcsstore.GangManifestUnverifiableGrace(unclaimedTTL)
		objDesc := cmp.Or(unverErr.ObjectName, gcs.GangStateObjectName(spec.WKey))
		if bkt := cmp.Or(unverErr.Bucket, gcs.Bucket); bkt != "" {
			objDesc = bkt + "/" + objDesc
		}
		if unverErr.IsExpired(now, unclaimedTTL) && !failPolicy {
			msg := fmt.Sprintf("Cross-cluster gang manifest %s (object %s, updated %s) is unverifiable and older than %s (%v); starting cold",
				spec.WKey, objDesc, unverErr.UpdatedAt.UTC().Format(time.RFC3339), grace, unverErr.Err)
			c.emitGangEvent(ctx, pod, spec, gang.ReasonHydrationSkipped, msg, isDryRun)
			return msg, nil
		}
		warnMsg := fmt.Sprintf("Cross-cluster gang manifest %s (object %s) is unverifiable (%v); rejecting admission retryably",
			spec.WKey, objDesc, unverErr.Err)
		c.emitGangEvent(ctx, pod, spec, gang.ReasonDegraded, warnMsg, isDryRun)
		return "", newGangRetryableError("read cross-cluster gang manifest %s (object %s): %w", spec.WKey, objDesc, loadErr)
	}
	return "", newGangRetryableError("read cross-cluster gang manifest %s: %w", spec.WKey, loadErr)
}

const maxRayPreflightAttempts = 3

type rayPreflightObservation struct {
	validated       bool
	present         bool
	gen             uint64
	selectionDigest string
	headSvc         string
	prevHeadSvcs    []string
}

func newRayPreflightObservation(st *gcsstore.GangState, validated bool) *rayPreflightObservation {
	if st == nil {
		return &rayPreflightObservation{}
	}
	return &rayPreflightObservation{
		validated:       validated,
		present:         true,
		gen:             st.Gen,
		selectionDigest: gcsstore.ComputeGangStateSelectionDigest(*st),
		headSvc:         strings.TrimSpace(st.HeadServiceName),
		prevHeadSvcs:    slices.Clone(st.PreviousHeadServiceNames),
	}
}

func (o *rayPreflightObservation) allowsClaim(st *gcsstore.GangState, digest string, liveSameOwner bool) bool {
	if o == nil || liveSameOwner {
		return true
	}
	if !o.validated || !o.present || st == nil {
		return false
	}
	return o.gen == st.Gen &&
		o.selectionDigest == digest &&
		o.headSvc == strings.TrimSpace(st.HeadServiceName) &&
		slices.Equal(o.prevHeadSvcs, st.PreviousHeadServiceNames)
}

func (o *rayPreflightObservation) keyToken() string {
	h := sha256.New()
	writeField := func(s string) {
		_, _ = h.Write([]byte(strconv.Itoa(len(s))))
		_, _ = h.Write([]byte{':'})
		_, _ = h.Write([]byte(s))
		_, _ = h.Write([]byte{0})
	}
	writeField(strconv.FormatBool(o.validated))
	writeField(strconv.FormatBool(o.present))
	writeField(strconv.FormatUint(o.gen, 10))
	writeField(o.selectionDigest)
	writeField(o.headSvc)
	writeField(strconv.Itoa(len(o.prevHeadSvcs)))
	for _, svc := range o.prevHeadSvcs {
		writeField(svc)
	}
	return hex.EncodeToString(h.Sum(nil))
}

type rayPreflightDriftError struct {
	err error
}

func newRayPreflightDriftError(format string, args ...any) error {
	return &rayPreflightDriftError{err: newGangRetryableError(format, args...)}
}

func (e *rayPreflightDriftError) Error() string { return e.err.Error() }
func (e *rayPreflightDriftError) Unwrap() error { return e.err }

// hydrateGangFromBucketSingleflight runs hydrateGangFromBucket outside any shard lock,
// deduplicating concurrent non-dry-run hydration and claim CAS calls per WKey/root/policy/spec.
// Per-Pod Ray metadata validation runs outside the shared singleflight both before claiming
// (via a shared manifest read) and on the returned seed so one Pod's annotations never affect peers.
func (c *Controller) hydrateGangFromBucketSingleflight(
	ctx context.Context,
	pod *corev1.Pod,
	spec *gang.Spec,
	mode string,
	holdTimeout time.Duration,
	specFP string,
	isDryRun bool,
	extraAnns ...map[string]string,
) (*gang.Record, string, string, string, uint64, error) {
	res, err := c.hydrateGangFromBucketSingleflightResult(ctx, pod, spec, mode, holdTimeout, specFP, isDryRun, extraAnns...)
	return res.rec, res.pendingSnapID, res.pendingBucket, res.warn, res.genFloor, err
}

func (c *Controller) hydrateGangFromBucketSingleflightResult(
	ctx context.Context,
	pod *corev1.Pod,
	spec *gang.Spec,
	mode string,
	holdTimeout time.Duration,
	specFP string,
	isDryRun bool,
	extraAnns ...map[string]string,
) (gangHydrationResult, error) {
	if isDryRun || spec == nil || spec.WKey == "" {
		rec, pSnap, pBkt, warn, genFloor, err := c.hydrateGangFromBucket(ctx, pod, spec, mode, holdTimeout, specFP, isDryRun, extraAnns...)
		return gangHydrationResult{rec: rec, pendingSnapID: pSnap, pendingBucket: pBkt, warn: warn, genFloor: genFloor}, err
	}
	g := c.currentGang()
	if g == nil {
		return gangHydrationResult{}, newGangRetryableError("multi-node coordination is unavailable")
	}
	isRayPod := pod != nil && spec.IsRay()
	attempts := 1
	if isRayPod {
		attempts = maxRayPreflightAttempts
	}
	for attempt := 0; attempt < attempts; attempt++ {
		var rayObs *rayPreflightObservation
		if isRayPod {
			rayObs = &rayPreflightObservation{}
			if gcs := c.currentGCSClient(); gcs != nil {
				peekVal, peekErr := g.hydrateSF.DoWithTimeout(ctx, "ray-peek\x00"+spec.WKey, gangManifestFlushTimeout, func(sfCtx context.Context) (interface{}, error) {
					st, _, found, lErr := gcs.LoadGangState(sfCtx, spec.WKey)
					if lErr != nil || !found {
						return (*gcsstore.GangState)(nil), lErr
					}
					return st, nil
				})
				if peekErr != nil {
					failPolicy := gangFallbackPolicy(pod, spec) == workload.FallbackFail
					warn, hErr := c.handleGangManifestLoadError(ctx, pod, spec, gcs, peekErr, failPolicy, false)
					return gangHydrationResult{warn: warn}, hErr
				}
				st, _ := peekVal.(*gcsstore.GangState)
				validated := false
				if c.rayManifestEligibleForPreClaimMetaCheck(st, pod, spec, g, specFP, c.now()) {
					late := rayHydrationLateAnnotations(spec, st.Members, extraAnns...)
					if metaErr := c.validateRayHydrationPodMetadata(ctx, pod, spec, g, st.PreviousHeadServiceNames, st.HeadServiceName, st.Gen, false, late); metaErr != nil {
						return gangHydrationResult{genFloor: st.Gen}, metaErr
					}
					validated = true
				}
				rayObs = newRayPreflightObservation(st, validated)
			}
		}
		sfKey := c.gangHydrationSingleflightKey(pod, spec, g.vipCIDR.String(), specFP)
		if rayObs != nil {
			sfKey += "\x00ray-obs\x00" + rayObs.keyToken()
		}
		val, err := g.hydrateSF.DoWithTimeout(ctx, sfKey, gangManifestFlushTimeout, func(sfCtx context.Context) (interface{}, error) {
			var claimedFresh bool
			rec, pSnap, pBkt, warn, genFloor, hErr := c.hydrateGangFromBucketWithOptions(sfCtx, pod, spec, mode, holdTimeout, specFP, false, false, rayObs, &claimedFresh)
			if hErr != nil {
				return nil, hErr
			}
			return gangHydrationResult{
				rec:           rec,
				pendingSnapID: pSnap,
				pendingBucket: pBkt,
				warn:          warn,
				genFloor:      genFloor,
				claimedFresh:  claimedFresh,
			}, nil
		})
		if err != nil {
			var driftErr *rayPreflightDriftError
			if errors.As(err, &driftErr) && attempt+1 < attempts && ctx.Err() == nil {
				continue
			}
			var decErr *raySlotDeclineError
			if errors.As(err, &decErr) {
				return gangHydrationResult{}, err
			}
			var conflictErr *gangConflictAdmissionError
			if errors.As(err, &conflictErr) {
				return gangHydrationResult{}, conflictErr
			}
			var retryErr *gangRetryableAdmissionError
			if errors.As(err, &retryErr) {
				return gangHydrationResult{}, retryErr
			}
			return gangHydrationResult{}, newGangRetryableError("hydrate cross-cluster gang manifest %s: %w", spec.WKey, err)
		}
		res, _ := val.(gangHydrationResult)
		res.rec = res.rec.Clone()
		if res.rec != nil && isRayPod {
			late := rayHydrationRecordLateAnnotations(spec, res.rec, extraAnns...)
			if metaErr := c.validateRayHydrationPodMetadata(ctx, pod, spec, g, res.rec.PreviousHeadServiceNames, res.rec.HeadServiceName, res.rec.Gen, false, late); metaErr != nil {
				return gangHydrationResult{genFloor: res.genFloor}, metaErr
			}
		}
		return res, nil
	}
	return gangHydrationResult{}, newGangRetryableError("cross-cluster gang manifest %s changed after Ray preflight; retry admission", spec.WKey)
}

func checkGangOpeningFence(cand *gcsstore.GangState, wkey string, failPolicy bool, now time.Time) (coldMsg string, retryErr error) {
	if cand == nil || cand.Claim == nil || cand.Claim.State != gcsstore.GangClaimStateOpening {
		return "", nil
	}
	if cand.Claim.ClaimExpiresUnix > now.Unix() {
		return "", newGangRetryableError("cross-cluster gang manifest %s gen %d is in opening state (claimed by %s until %d); retry admission",
			wkey, cand.Gen, cand.Claim.ClusterID, cand.Claim.ClaimExpiresUnix)
	}
	if failPolicy {
		return "", newGangRetryableError("cross-cluster gang manifest %s gen %d opening fence expired (prior owner %s); fallback-policy=Fail keeps fence until tombstoned or reset",
			wkey, cand.Gen, cand.Claim.ClusterID)
	}
	return fmt.Sprintf("Cross-cluster gang manifest %s gen %d opening fence expired after lease (prior owner %s, expired %d); starting cold under fallback-policy=ColdRestart (use fallback-policy=Fail for strict mutual exclusion across partitioned clusters)",
		wkey, cand.Gen, cand.Claim.ClusterID, cand.Claim.ClaimExpiresUnix), nil
}

// hydrateGangFromBucket attempts to seed a local Suspended gang record from the shared bucket
// manifest when a MultiKueue workload arrives on a destination cluster with no local state.
// Every permitted cold path that observes a manifest returns genFloor = st.Gen so subsequent
// cuts advance strictly past the stored generation. It returns a retryable
// *gangRetryableAdmissionError (HTTP 503) for transient GCS failures, foreign live claims,
// stale reads, cluster-ID errors, active/Fail opening fences, or fresh incomplete manifests
// so admission never starts cold on contention.
func (c *Controller) hydrateGangFromBucket(
	ctx context.Context,
	pod *corev1.Pod,
	spec *gang.Spec,
	mode string,
	holdTimeout time.Duration,
	specFP string,
	isDryRun bool,
	extraAnns ...map[string]string,
) (hydrated *gang.Record, pendingSnapID string, pendingBucket string, warn string, genFloor uint64, err error) {
	return c.hydrateGangFromBucketWithOptions(ctx, pod, spec, mode, holdTimeout, specFP, isDryRun, true, nil, nil, extraAnns...)
}

func (c *Controller) hydrateGangFromBucketWithOptions(
	ctx context.Context,
	pod *corev1.Pod,
	spec *gang.Spec,
	mode string,
	holdTimeout time.Duration,
	specFP string,
	isDryRun bool,
	checkRayPodMeta bool,
	rayObs *rayPreflightObservation,
	claimedFreshOut *bool,
	extraAnns ...map[string]string,
) (hydrated *gang.Record, pendingSnapID string, pendingBucket string, warn string, genFloor uint64, err error) {
	if claimedFreshOut != nil {
		*claimedFreshOut = false
	}
	gcs := c.currentGCSClient()
	if gcs == nil || spec == nil || spec.WKey == "" {
		return nil, "", "", "", 0, nil
	}
	fbPolicy := gangFallbackPolicy(pod, spec)
	failPolicy := fbPolicy == workload.FallbackFail
	st, _, found, loadErr := gcs.LoadGangState(ctx, spec.WKey)
	if loadErr != nil {
		msg, hErr := c.handleGangManifestLoadError(ctx, pod, spec, gcs, loadErr, failPolicy, isDryRun)
		return nil, "", "", msg, 0, hErr
	}
	if !found || st == nil {
		return nil, "", "", "", 0, nil
	}
	if st.Namespace != spec.Namespace {
		msg := fmt.Sprintf("Cross-cluster gang manifest %s namespace %q differs from workload namespace %q; starting cold", spec.WKey, st.Namespace, spec.Namespace)
		c.emitGangEvent(ctx, pod, spec, gang.ReasonHydrationSkipped, msg, isDryRun)
		return nil, "", "", msg, 0, nil
	}
	genFloor = st.Gen
	if st.Tombstone {
		return nil, "", "", "", genFloor, nil
	}
	g := c.currentGang()
	if g == nil {
		return nil, "", "", "", genFloor, newGangRetryableError("multi-node coordination is unavailable")
	}

	now := c.now()
	explicitWKey := hasExplicitGangWKey(pod, spec)
	sameRoot := st.RootKind == spec.RootKind && st.RootName == spec.RootName
	myRootUID := string(cmp.Or(spec.EffectiveRootUID(), spec.ID))

	// Check the opening fence and live foreign claim before any root-name or compatibility
	// fallback so mismatches or renamed roots never bypass an active fence or live owner.
	if coldMsg, retryErr := checkGangOpeningFence(st, spec.WKey, failPolicy, now); retryErr != nil {
		return nil, "", "", "", genFloor, retryErr
	} else if coldMsg != "" {
		if !sameRoot && !explicitWKey {
			msg := fmt.Sprintf("cross-cluster gang manifest %s belongs to %s/%s/%s, not %s/%s/%s (set %s to adopt across root names)",
				spec.WKey, st.Namespace, st.RootKind, st.RootName, spec.Namespace, spec.RootKind, spec.RootName, workload.AnnotationWorkloadKey)
			c.emitGangEvent(ctx, pod, spec, gang.ReasonConfigConflict, msg, isDryRun)
			return nil, "", "", "", genFloor, newGangRetryableError("%s", msg)
		}
		c.emitGangEvent(ctx, pod, spec, gang.ReasonOpeningFenceExpired, coldMsg, isDryRun)
		return nil, "", "", coldMsg, genFloor, nil
	}
	var myCluster string
	loadLiveSameOwner := false
	if st.Claim != nil && st.Claim.ClusterID != "" && st.Claim.ClaimExpiresUnix > now.Unix() {
		var cidErr error
		myCluster, cidErr = c.effectiveGangClusterIDWithCreate(ctx, !isDryRun)
		if cidErr != nil {
			return nil, "", "", "", genFloor, newGangRetryableError("resolve gang cluster ID for %s: %w", spec.WKey, cidErr)
		}
		if !isSameGangClaimOwner(st.Claim, myCluster, myRootUID, st.Gen) {
			return nil, "", "", "", genFloor, newGangRetryableError("cross-cluster gang manifest %s gen %d holds an active claim by %s (root %s) until %d; retry admission",
				spec.WKey, st.Gen, st.Claim.ClusterID, st.Claim.RootUID, st.Claim.ClaimExpiresUnix)
		}
		loadLiveSameOwner = true
	}
	if !sameRoot && !explicitWKey {
		msg := fmt.Sprintf("cross-cluster gang manifest %s belongs to %s/%s/%s, not %s/%s/%s (set %s to adopt across root names)",
			spec.WKey, st.Namespace, st.RootKind, st.RootName, spec.Namespace, spec.RootKind, spec.RootName, workload.AnnotationWorkloadKey)
		c.emitGangEvent(ctx, pod, spec, gang.ReasonConfigConflict, msg, isDryRun)
		return nil, "", "", "", genFloor, newGangRetryableError("%s", msg)
	}

	wantCIDR := g.vipCIDR.String()
	if st.VIPCIDR != wantCIDR {
		msg := fmt.Sprintf("Cross-cluster gang manifest %s vipCIDR %q differs from cluster %q; starting cold", spec.WKey, st.VIPCIDR, wantCIDR)
		c.emitGangEvent(ctx, pod, spec, gang.ReasonHydrationSkipped, msg, isDryRun)
		return nil, "", "", msg, genFloor, nil
	}
	maxSize := gang.MaxMembersForCIDR(g.vipCIDR)
	if st.Size > maxSize {
		msg := fmt.Sprintf("Cross-cluster gang manifest %s size %d exceeds maximum supported capacity %d; starting cold", spec.WKey, st.Size, maxSize)
		c.emitGangEvent(ctx, pod, spec, gang.ReasonHydrationSkipped, msg, isDryRun)
		return nil, "", "", msg, genFloor, nil
	}
	if st.Size != spec.Size {
		msg := fmt.Sprintf("Cross-cluster gang manifest %s size %d differs from workload size %d; starting cold", spec.WKey, st.Size, spec.Size)
		c.emitGangEvent(ctx, pod, spec, gang.ReasonHydrationSkipped, msg, isDryRun)
		return nil, "", "", msg, genFloor, nil
	}
	if specFP != "" && st.SpecFingerprint != "" && st.SpecFingerprint != specFP {
		msg := fmt.Sprintf("Cross-cluster gang manifest %s spec fingerprint mismatch; starting cold", spec.WKey)
		c.emitGangEvent(ctx, pod, spec, gang.ReasonHydrationSkipped, msg, isDryRun)
		return nil, "", "", msg, genFloor, nil
	}
	if !st.Complete {
		age := now.Unix() - st.UpdatedAtUnix
		if st.UpdatedAtUnix > 0 && age <= int64(gang.PendingManifestTTL/time.Second) {
			return nil, "", "", "", genFloor, newGangRetryableError("cross-cluster gang manifest %s gen %d is incomplete and still uploading; retry admission", spec.WKey, st.Gen)
		}
		msg := fmt.Sprintf("Cross-cluster gang manifest %s is incomplete and stale; starting cold", spec.WKey)
		c.emitGangEvent(ctx, pod, spec, gang.ReasonHydrationSkipped, msg, isDryRun)
		return nil, "", "", msg, genFloor, nil
	}
	unclaimedTTL := c.effectiveGangUnclaimedTTL()
	if isUnclaimedGangManifestExpired(st, now, unclaimedTTL) {
		msg := fmt.Sprintf("Cross-cluster gang manifest %s is unclaimed and older than %s; starting cold", spec.WKey, unclaimedTTL)
		c.emitGangEvent(ctx, pod, spec, gang.ReasonHydrationSkipped, msg, isDryRun)
		return nil, "", "", msg, genFloor, nil
	}

	if len(st.Members) != spec.Size {
		msg := fmt.Sprintf("Cross-cluster gang manifest %s has %d member entries (expected %d); starting cold", spec.WKey, len(st.Members), spec.Size)
		c.emitGangEvent(ctx, pod, spec, gang.ReasonHydrationSkipped, msg, isDryRun)
		return nil, "", "", msg, genFloor, nil
	}
	byIndex := make(map[int]gcsstore.GangStateMember, len(st.Members))
	for _, m := range st.Members {
		byIndex[m.Index] = m
	}
	allowed := c.allowedBuckets()
	for i := 0; i < spec.Size; i++ {
		m, ok := byIndex[i]
		if !ok || strings.TrimSpace(m.SnapshotID) == "" {
			msg := fmt.Sprintf("Cross-cluster gang manifest %s missing snapshot for member %d; starting cold", spec.WKey, i)
			c.emitGangEvent(ctx, pod, spec, gang.ReasonHydrationSkipped, msg, isDryRun)
			return nil, "", "", msg, genFloor, nil
		}
		wantKey := c.gangMemberLogicalKey(spec, i)
		if m.LogicalKey != wantKey {
			msg := fmt.Sprintf("Cross-cluster gang manifest %s member %d logicalKey %q != %q; starting cold", spec.WKey, i, m.LogicalKey, wantKey)
			c.emitGangEvent(ctx, pod, spec, gang.ReasonHydrationSkipped, msg, isDryRun)
			return nil, "", "", msg, genFloor, nil
		}
		if bkt := strings.TrimSpace(m.Bucket); bkt != "" && len(allowed) > 0 && !c.isAllowedBucket(bkt) {
			msg := fmt.Sprintf("Cross-cluster gang manifest %s member %d bucket %q is not in allowedBuckets; starting cold", spec.WKey, i, bkt)
			c.emitGangEvent(ctx, pod, spec, gang.ReasonHydrationSkipped, msg, isDryRun)
			return nil, "", "", msg, genFloor, nil
		}
	}

	if checkRayPodMeta {
		late := rayHydrationLateAnnotations(spec, st.Members, extraAnns...)
		if metaErr := c.validateRayHydrationPodMetadata(ctx, pod, spec, g, st.PreviousHeadServiceNames, st.HeadServiceName, st.Gen, isDryRun, late); metaErr != nil {
			return nil, "", "", "", genFloor, metaErr
		}
	}

	wantDigest := gcsstore.ComputeGangStateSelectionDigest(*st)
	if !isDryRun && !rayObs.allowsClaim(st, wantDigest, loadLiveSameOwner) {
		return nil, "", "", "", genFloor, newRayPreflightDriftError("cross-cluster gang manifest %s changed after Ray preflight; retry admission", spec.WKey)
	}
	won := st
	if !isDryRun {
		// Recheck the live local record before claiming so a conflicting size
		// written during the remote manifest read never acquires a remote lease.
		curLocal, lErr := c.getGangRecord(ctx, spec.ID)
		if lErr != nil {
			return nil, "", "", "", genFloor, newGangRetryableError("recheck local gang record before claim: %w", lErr)
		}
		if curLocal != nil {
			var sizeErr *gangConflictAdmissionError
			if spec.IsRay() {
				sizeErr = validateRayGangAdmitSize(curLocal, spec)
			} else {
				sizeErr = validateGangAdmitSize(curLocal, spec)
			}
			if sizeErr != nil {
				return nil, "", "", "", genFloor, sizeErr
			}
		}
		if myCluster == "" {
			var cidErr error
			myCluster, cidErr = c.effectiveGangClusterID(ctx)
			if cidErr != nil {
				return nil, "", "", "", genFloor, newGangRetryableError("resolve gang cluster ID for %s: %w", spec.WKey, cidErr)
			}
		}
		var (
			claimed        bool
			claimedFresh   bool
			openingColdMsg string
			openingColdGen uint64
			casRetryErr    error
		)
		casOut, _, claimErr := gcs.MutateGangStateCAS(ctx, spec.WKey, func(cur *gcsstore.GangState) (*gcsstore.GangState, bool, error) {
			claimed = false
			claimedFresh = false
			openingColdMsg = ""
			openingColdGen = 0
			casRetryErr = nil
			casNow := c.now()
			if cur == nil || cur.Tombstone || !cur.Complete {
				casRetryErr = newGangRetryableError("cross-cluster gang manifest %s changed during claim (stale read); retry admission", spec.WKey)
				return cur, false, nil
			}
			curDigest := gcsstore.ComputeGangStateSelectionDigest(*cur)
			if cur.Namespace != spec.Namespace ||
				cur.Gen != st.Gen ||
				curDigest != wantDigest ||
				(!explicitWKey && (cur.RootKind != spec.RootKind || cur.RootName != spec.RootName)) {
				casRetryErr = newGangRetryableError("cross-cluster gang manifest %s selection changed during claim (stale read); retry admission", spec.WKey)
				return cur, false, nil
			}
			if coldMsg, retryErr := checkGangOpeningFence(cur, spec.WKey, failPolicy, casNow); retryErr != nil {
				casRetryErr = retryErr
				return cur, false, nil
			} else if coldMsg != "" {
				openingColdMsg = coldMsg
				openingColdGen = cur.Gen
				return cur, false, nil
			}
			sameOwner := isSameGangClaimOwner(cur.Claim, myCluster, myRootUID, cur.Gen)
			if cur.Claim != nil && cur.Claim.ClusterID != "" && !sameOwner && cur.Claim.ClaimExpiresUnix > casNow.Unix() {
				casRetryErr = newGangRetryableError("cross-cluster gang manifest %s gen %d holds an active claim by %s (root %s) until %d; retry admission",
					spec.WKey, cur.Gen, cur.Claim.ClusterID, cur.Claim.RootUID, cur.Claim.ClaimExpiresUnix)
				return cur, false, nil
			}
			if cur.Size != st.Size ||
				cur.Size != spec.Size ||
				cur.Size > maxSize ||
				cur.SpecFingerprint != st.SpecFingerprint ||
				(specFP != "" && cur.SpecFingerprint != "" && cur.SpecFingerprint != specFP) ||
				cur.VIPCIDR != st.VIPCIDR ||
				cur.VIPCIDR != wantCIDR ||
				cur.Target != st.Target ||
				curDigest != wantDigest {
				casRetryErr = newGangRetryableError("cross-cluster gang manifest %s selection changed during claim (stale read); retry admission", spec.WKey)
				return cur, false, nil
			}
			if isUnclaimedGangManifestExpired(cur, casNow, unclaimedTTL) {
				casRetryErr = newGangRetryableError("cross-cluster gang manifest %s expired during claim (stale read); retry admission", spec.WKey)
				return cur, false, nil
			}
			liveSameOwner := sameOwner && cur.Claim != nil && cur.Claim.ClaimExpiresUnix > casNow.Unix()
			if !rayObs.allowsClaim(cur, curDigest, liveSameOwner) {
				casRetryErr = newRayPreflightDriftError("cross-cluster gang manifest %s changed after Ray preflight; retry admission", spec.WKey)
				return cur, false, nil
			}
			if checkRayPodMeta && pod != nil && spec.IsRay() &&
				(strings.TrimSpace(cur.HeadServiceName) != strings.TrimSpace(st.HeadServiceName) ||
					!slices.Equal(cur.PreviousHeadServiceNames, st.PreviousHeadServiceNames)) {
				casRetryErr = newGangRetryableError("cross-cluster gang manifest %s Ray head service aliases changed during claim (stale read); retry admission", spec.WKey)
				return cur, false, nil
			}
			baseEpoch := cur.LastClaimEpoch
			if cur.Claim != nil && cur.Claim.Epoch > baseEpoch {
				baseEpoch = cur.Claim.Epoch
			}
			epoch := baseEpoch + 1
			reusedLiveSameOwner := sameOwner && cur.Claim != nil && cur.Claim.Epoch > 0 && cur.Claim.ClaimExpiresUnix > casNow.Unix()
			if reusedLiveSameOwner {
				epoch = cur.Claim.Epoch
			}
			next := *cur
			if explicitWKey && (next.RootKind != spec.RootKind || next.RootName != spec.RootName) {
				next.RootKind = spec.RootKind
				next.RootName = spec.RootName
			}
			next.Members = append([]gcsstore.GangStateMember(nil), cur.Members...)
			if len(cur.PreviousHeadServiceNames) > 0 {
				next.PreviousHeadServiceNames = append([]string(nil), cur.PreviousHeadServiceNames...)
			}
			next.LastClaimEpoch = max(baseEpoch, epoch)
			next.Claim = &gcsstore.GangStateClaim{
				ClusterID:        myCluster,
				RootUID:          myRootUID,
				Epoch:            epoch,
				Gen:              cur.Gen,
				State:            gcsstore.GangClaimStateClaimed,
				SelectionDigest:  wantDigest,
				ClaimExpiresUnix: casNow.Add(gang.ClaimLeaseTTL).Unix(),
			}
			next.UpdatedAtUnix = casNow.Unix()
			claimed = true
			claimedFresh = !reusedLiveSameOwner
			return &next, true, nil
		})
		if claimErr != nil {
			return nil, "", "", "", genFloor, newGangRetryableError("claim cross-cluster gang manifest %s: %w", spec.WKey, claimErr)
		}
		if casRetryErr != nil {
			return nil, "", "", "", genFloor, casRetryErr
		}
		if openingColdMsg != "" {
			c.emitGangEvent(ctx, pod, spec, gang.ReasonOpeningFenceExpired, openingColdMsg, isDryRun)
			return nil, "", "", openingColdMsg, max(genFloor, openingColdGen), nil
		}
		if !claimed || casOut == nil {
			return nil, "", "", "", genFloor, newGangRetryableError("cross-cluster gang manifest %s claim did not succeed; retry admission", spec.WKey)
		}
		if claimedFreshOut != nil {
			*claimedFreshOut = claimedFresh
		}
		won = casOut
		c.invalidateGangPinCache()
	}

	// Seed the local gang record strictly from the CAS-winning manifest.
	wonByIndex := make(map[int]gcsstore.GangStateMember, len(won.Members))
	for _, m := range won.Members {
		wonByIndex[m.Index] = m
	}
	rec := gang.NewRecord(spec, won.VIPCIDR, mode, holdTimeout, cmp.Or(won.SpecFingerprint, specFP), true, now)
	rec.ExplicitWKey = explicitWKey
	rec.Gen = won.Gen
	rec.Target = won.Target
	rec.Phase = gang.PhaseSuspended
	rec.FallbackPolicy = fbPolicy
	rec.AssemblyStartedAtUnix = now.Unix()
	rec.AssemblyDeadlineUnix = now.Add(gang.DefaultAssemblyTimeout).Unix()
	rec.SuspendedDeadlineUnix = now.Add(unclaimedTTL).Unix()
	rec.FormingDeadlineUnix = 0
	rec.CutMode = gang.ModeFullGang
	rec.ManifestWritten = true
	rec.ManifestGen = won.Gen
	rec.ManifestSelectionDigest = wantDigest
	if !isDryRun && won.Claim != nil {
		rec.ClaimClusterID = won.Claim.ClusterID
		rec.ClaimRootUID = won.Claim.RootUID
		rec.ClaimEpoch = won.Claim.Epoch
		rec.ClaimGen = won.Claim.Gen
		rec.ClaimExpiresUnix = won.Claim.ClaimExpiresUnix
		rec.ClaimSelectionDigest = won.Claim.SelectionDigest
	}
	rec.HeadServiceName = strings.TrimSpace(spec.HeadServiceName)
	gang.SeedRayPreviousHeadServiceNames(rec, won.PreviousHeadServiceNames, won.HeadServiceName)
	for i := 0; i < won.Size; i++ {
		gm := wonByIndex[i]
		mr := rec.Members[i]
		mr.Victim = true
		mr.State = gang.MemberCommitted
		if smName, _ := gangMemberIdentity(spec, i); smName != "" {
			mr.HibernautName = smName
		}
		mr.LogicalKey = gm.LogicalKey
		mr.SnapshotID = strings.TrimSpace(gm.SnapshotID)
		mr.SnapshotBucket = strings.TrimSpace(gm.Bucket)
		mr.SnapshotGen = won.Gen
	}
	gang.SyncDirectiveRevs(rec)
	return rec, "", "", "", won.Gen, nil
}

func isGangClaimRenewalDue(rec *gang.Record, now time.Time) bool {
	if rec == nil || !rec.CrossCluster || strings.TrimSpace(rec.WKey) == "" ||
		!rec.HasActiveClaim() || rec.ClaimFenced || rec.ClaimReleasePending || rec.ManifestTombstone {
		return false
	}
	if rec.Phase != gang.PhaseSuspended && rec.Phase != gang.PhaseResuming {
		return false
	}
	renewThreshold := int64((gang.ClaimLeaseTTL - gang.ClaimRenewInterval) / time.Second)
	return rec.ClaimExpiresUnix <= 0 || rec.ClaimExpiresUnix-now.Unix() <= renewThreshold
}

// renewGangClaimIfDue renews an active 30m cross-cluster claim lease every 10m while restoring.
func (c *Controller) renewGangClaimIfDue(ctx context.Context, rec *gang.Record) error {
	if !c.multiNodeActive() || rec == nil {
		return nil
	}
	now := c.now()
	if !isGangClaimRenewalDue(rec, now) {
		return nil
	}
	gcs := c.currentGCSClient()
	if gcs == nil {
		return nil
	}
	myCluster, err := c.effectiveGangClusterID(ctx)
	if err != nil {
		return err
	}
	newExpiry := now.Add(gang.ClaimLeaseTTL).Unix()
	won, wrote, err := gcs.MutateGangStateCAS(ctx, rec.WKey, func(cur *gcsstore.GangState) (*gcsstore.GangState, bool, error) {
		if cur == nil || cur.Tombstone || cur.Gen != rec.Gen {
			return cur, false, nil
		}
		if !gangClaimMatchesExact(cur.Claim, myCluster, rec.ClaimRootUID, rec.ClaimEpoch, rec.Gen) {
			return cur, false, fmt.Errorf("gang manifest %s claim no longer owned by (%s, %s, epoch %d)", rec.WKey, myCluster, rec.ClaimRootUID, rec.ClaimEpoch)
		}
		next := *cur
		cc := *cur.Claim
		cc.ClaimExpiresUnix = newExpiry
		next.Claim = &cc
		next.LastClaimEpoch = max(next.LastClaimEpoch, cc.Epoch)
		next.UpdatedAtUnix = now.Unix()
		return &next, true, nil
	})
	if err != nil || !wrote || won == nil || won.Claim == nil {
		return err
	}
	_, _, err = c.mutateGangRecord(ctx, types.UID(rec.ID), func(cur *gang.Record) (*gang.Record, bool, error) {
		if cur == nil || cur.Gen != rec.Gen || cur.ClaimEpoch != rec.ClaimEpoch || cur.ClaimClusterID != myCluster || cur.ClaimFenced {
			return cur, false, nil
		}
		if cur.ClaimExpiresUnix >= won.Claim.ClaimExpiresUnix {
			return cur, false, nil
		}
		cur.ClaimExpiresUnix = won.Claim.ClaimExpiresUnix
		return cur, true, nil
	})
	return err
}

// releaseGangClaimCAS removes this owner's pre-Open claim from GCS via CAS while preserving
// LastClaimEpoch. It never clears a claim whose state is "opening".
func (c *Controller) releaseGangClaimCAS(ctx context.Context, rec *gang.Record) (sawOpening bool, err error) {
	if c == nil || rec == nil || !rec.CrossCluster || strings.TrimSpace(rec.WKey) == "" || rec.ClaimClusterID == "" {
		return false, nil
	}
	if rec.ClaimOpening || rec.ResumeOpenRev > 0 {
		return true, nil
	}
	gcs := c.currentGCSClient()
	if gcs == nil {
		return false, fmt.Errorf("storage client unavailable to release gang claim %s", rec.WKey)
	}
	myCluster, err := c.effectiveGangClusterID(ctx)
	if err != nil {
		return false, err
	}
	claimGen := rec.ClaimGen
	if claimGen == 0 {
		claimGen = rec.Gen
	}
	now := c.now()
	_, wrote, err := gcs.MutateGangStateCAS(ctx, rec.WKey, func(cur *gcsstore.GangState) (*gcsstore.GangState, bool, error) {
		sawOpening = false
		if cur == nil || cur.Tombstone || cur.Gen != claimGen || cur.Claim == nil {
			return cur, false, nil
		}
		if !gangClaimMatchesExact(cur.Claim, myCluster, rec.ClaimRootUID, rec.ClaimEpoch, claimGen) {
			return cur, false, nil
		}
		if cur.Claim.State == gcsstore.GangClaimStateOpening {
			sawOpening = true
			return cur, false, nil
		}
		next := *cur
		next.LastClaimEpoch = max(cur.LastClaimEpoch, cur.Claim.Epoch)
		next.Claim = nil
		next.UpdatedAtUnix = now.Unix()
		return &next, true, nil
	})
	if err != nil {
		return false, err
	}
	if wrote {
		c.invalidateGangPinCache()
	}
	return sawOpening, nil
}

type gangClaimRef struct {
	gen     uint64
	epoch   uint64
	rootUID string
}

func gangClaimRefFromRecord(rec *gang.Record) gangClaimRef {
	if rec == nil {
		return gangClaimRef{}
	}
	return gangClaimRef{
		gen:     rec.ClaimGen,
		epoch:   rec.ClaimEpoch,
		rootUID: rec.ClaimRootUID,
	}
}

func (r gangClaimRef) matches(rec *gang.Record) bool {
	return rec != nil && rec.ClaimGen == r.gen && rec.ClaimEpoch == r.epoch && rec.ClaimRootUID == r.rootUID
}

// releaseGangClaimPreOpen fences the local gang record first and then releases its cross-cluster
// claim via CAS strictly before Open (never once ClaimOpening or ResumeOpenRev > 0).
func (c *Controller) releaseGangClaimPreOpen(ctx context.Context, id types.UID, reason string) error {
	return c.releaseGangClaimPreOpenFor(ctx, id, nil, reason)
}

// releaseGangClaimPreOpenFor behaves like releaseGangClaimPreOpen, and when expected is non-nil
// it no-ops unless the local record still holds the exact observed (ClaimGen, ClaimEpoch, ClaimRootUID).
func (c *Controller) releaseGangClaimPreOpenFor(ctx context.Context, id types.UID, expected *gangClaimRef, reason string) error {
	if !c.multiNodeActive() || id == "" {
		return nil
	}
	now := c.now()
	var (
		shouldRelease bool
		fanOut        bool
	)
	fenced, didMutate, err := c.mutateGangRecord(ctx, id, func(cur *gang.Record) (*gang.Record, bool, error) {
		shouldRelease = false
		fanOut = false
		if cur == nil || !cur.CrossCluster || strings.TrimSpace(cur.WKey) == "" || cur.ClaimClusterID == "" {
			return cur, false, nil
		}
		if expected != nil && !expected.matches(cur) {
			return cur, false, nil
		}
		if cur.ClaimOpening || cur.ResumeOpenRev > 0 || cur.ManifestTombstone ||
			(cur.Phase == gang.PhaseRunning && !cur.ClaimReleasePending) ||
			(cur.ClaimGen != 0 && cur.ClaimGen != cur.Gen && !cur.ClaimReleasePending) {
			return cur, false, nil
		}
		shouldRelease = true
		if cur.ClaimFenced && cur.ClaimReleasePending && !cur.ManifestDirty {
			return cur, false, nil
		}
		if cur.ClaimGen == 0 || cur.ClaimGen == cur.Gen {
			if !cur.ClaimFenced || cur.RestoreGo {
				fanOut = true
			}
			cur.ClaimFenced = true
			cur.OpenFencePending = false
			cur.RestoreGo = false
			cur.ManifestDirty = false
		}
		cur.ClaimReleasePending = true
		cur.LastReason = gang.TruncateText("claim released pre-open: "+reason, gang.MaxDetailBytes)
		cur.UpdatedAtUnix = now.Unix()
		cur.Rev++
		return cur, true, nil
	})
	if err != nil || !shouldRelease || fenced == nil {
		return err
	}
	if didMutate && fanOut {
		c.enqueueGangFanOut(fenced)
	}
	sawOpening, rErr := c.releaseGangClaimCAS(ctx, fenced)
	if rErr != nil {
		return rErr
	}
	fencedRef := gangClaimRefFromRecord(fenced)
	_, _, err = c.mutateGangRecord(ctx, id, func(cur *gang.Record) (*gang.Record, bool, error) {
		if cur == nil || !cur.ClaimReleasePending || !fencedRef.matches(cur) {
			return cur, false, nil
		}
		if sawOpening {
			if cur.ClaimGen == 0 || cur.ClaimGen == cur.Gen {
				cur.ClaimOpening = true
			}
			cur.ClaimReleasePending = false
			return cur, true, nil
		}
		keepFenced := cur.ClaimFenced && (fencedRef.gen == 0 || cur.Gen == fencedRef.gen)
		if cur.ManifestGen == 0 || fencedRef.gen == 0 || cur.ManifestGen == fencedRef.gen {
			cur.ManifestWritten = false
			cur.ManifestDirty = false
			cur.ManifestTombstone = false
			cur.ManifestSelectionDigest = ""
		}
		cur.ClearClaim()
		cur.ClaimFenced = keepFenced
		return cur, true, nil
	})
	return err
}

// reconcileDeletedSourceOpenFence handles a deleted cross-cluster source gang whose
// OpenFencePending was set without a current-generation claim (for example after a crash
// or in-flight persistOpeningFenceAndAdvance). It fences locally first, then runs a GCS
// CAS that either adopts an owned opening claim (for tombstoning after member Pods exit)
// or advances the object generation while keeping the unclaimed manifest resumable so any
// in-flight source-open write fails with precondition mismatch and observes the fence.
func (c *Controller) reconcileDeletedSourceOpenFence(ctx context.Context, rec *gang.Record) error {
	if !c.multiNodeActive() || rec == nil || !rec.CrossCluster || strings.TrimSpace(rec.WKey) == "" {
		return nil
	}
	id := types.UID(rec.ID)
	now := c.now()
	var shouldCheck bool
	fenced, didFence, err := c.mutateGangRecord(ctx, id, func(cur *gang.Record) (*gang.Record, bool, error) {
		shouldCheck = false
		if cur == nil || cur.Gen != rec.Gen || cur.ClaimOpening || cur.ResumeOpenRev > 0 ||
			hasCurrentGenGangClaim(cur) || !cur.OpenFencePending || cur.ManifestTombstone {
			return cur, false, nil
		}
		shouldCheck = true
		if cur.ClaimFenced && !cur.RestoreGo && !cur.ManifestDirty {
			return cur, false, nil
		}
		cur.ClaimFenced = true
		cur.RestoreGo = false
		cur.ManifestDirty = false
		cur.UpdatedAtUnix = now.Unix()
		cur.Rev++
		return cur, true, nil
	})
	if err != nil || !shouldCheck || fenced == nil {
		return err
	}
	if didFence {
		c.enqueueGangFanOut(fenced)
	}
	gcs := c.currentGCSClient()
	if gcs == nil {
		return fmt.Errorf("storage client unavailable to inspect pending opening fence for gang %s", rec.ID)
	}
	myCluster, err := c.effectiveGangClusterID(ctx)
	if err != nil {
		return err
	}
	myRootUID := gangRecordRootUID(fenced)
	localMembers, allHaveSnap := buildGangStateMembers(fenced, gcs.Bucket)
	localDigest := gcsstore.ComputeGangStateSelectionDigest(gcsstore.GangState{
		Gen:             fenced.Gen,
		Size:            fenced.Size,
		SpecFingerprint: fenced.SpecFingerprint,
		VIPCIDR:         fenced.VIPCIDR,
		Target:          fenced.Target,
		Members:         localMembers,
	})
	buildUnclaimedSourceManifest := func(lastEpoch uint64, casNow time.Time) *gcsstore.GangState {
		var prevHeadSvcs []string
		if len(fenced.PreviousHeadServiceNames) > 0 {
			prevHeadSvcs = append([]string(nil), fenced.PreviousHeadServiceNames...)
		}
		return &gcsstore.GangState{
			SchemaVersion:            gcsstore.GangStateSchemaVersion,
			WKey:                     fenced.WKey,
			Namespace:                fenced.Namespace,
			RootKind:                 fenced.RootKind,
			RootName:                 fenced.RootName,
			CreatorClusterID:         myCluster,
			CreatorRootUID:           myRootUID,
			Gen:                      fenced.Gen,
			Target:                   fenced.Target,
			Size:                     fenced.Size,
			VIPCIDR:                  fenced.VIPCIDR,
			SpecFingerprint:          fenced.SpecFingerprint,
			HeadServiceName:          fenced.HeadServiceName,
			PreviousHeadServiceNames: prevHeadSvcs,
			Members:                  append([]gcsstore.GangStateMember(nil), localMembers...),
			Complete:                 allHaveSnap,
			LastClaimEpoch:           lastEpoch,
			Tombstone:                false,
			UpdatedAtUnix:            casNow.Unix(),
		}
	}
	var (
		ownedOpening    *gcsstore.GangStateClaim
		ownedDigest     string
		failPolicyKnown bool
		failPolicyVal   bool
	)
	_, wrote, err := gcs.MutateGangStateCAS(ctx, fenced.WKey, func(cur *gcsstore.GangState) (*gcsstore.GangState, bool, error) {
		ownedOpening = nil
		ownedDigest = ""
		casNow := c.now()
		if cur == nil {
			return buildUnclaimedSourceManifest(0, casNow), true, nil
		}
		if cur.Namespace != fenced.Namespace {
			return cur, false, nil
		}
		if cur.Gen < fenced.Gen {
			if !allHaveSnap {
				return cur, false, nil
			}
			if sErr := c.checkSupersedeOlderGangManifest(ctx, cur, fenced, myCluster, myRootUID, casNow, &failPolicyKnown, &failPolicyVal); sErr != nil {
				return cur, false, nil
			}
			baseEpoch := cur.LastClaimEpoch
			if cur.Claim != nil && cur.Claim.Epoch > baseEpoch {
				baseEpoch = cur.Claim.Epoch
			}
			return buildUnclaimedSourceManifest(baseEpoch, casNow), true, nil
		}
		if cur.Tombstone || cur.Gen != fenced.Gen {
			return cur, false, nil
		}
		if cur.RootKind != fenced.RootKind || cur.RootName != fenced.RootName {
			return cur, false, nil
		}
		if !gangManifestCreatorMatches(cur, myCluster, myRootUID) {
			return cur, false, nil
		}
		if cur.Claim != nil && cur.Claim.State == gcsstore.GangClaimStateOpening {
			curDigest := gcsstore.ComputeGangStateSelectionDigest(*cur)
			if isOwnUnackedSourceOpening(cur, cur.Claim, myCluster, myRootUID, fenced.Gen, curDigest) &&
				(curDigest == localDigest || (fenced.ManifestSelectionDigest != "" && curDigest == fenced.ManifestSelectionDigest)) {
				cc := *cur.Claim
				ownedOpening = &cc
				ownedDigest = cc.SelectionDigest
			}
			return cur, false, nil
		}
		if cur.Claim != nil && cur.Claim.ClusterID != "" {
			sameOwner := cur.Claim.ClusterID == myCluster &&
				(cur.Claim.RootUID == "" || cur.Claim.RootUID == myRootUID) &&
				(cur.Claim.Gen == 0 || cur.Claim.Gen == cur.Gen)
			if !sameOwner && cur.Claim.ClaimExpiresUnix > casNow.Unix() {
				return cur, false, nil
			}
		}
		if !cur.Complete && allHaveSnap {
			// Fencing cleared ManifestDirty above, so publish the complete local
			// selection now to keep the same-generation manifest warm-restorable.
			baseEpoch := cur.LastClaimEpoch
			if cur.Claim != nil && cur.Claim.Epoch > baseEpoch {
				baseEpoch = cur.Claim.Epoch
			}
			next := buildUnclaimedSourceManifest(baseEpoch+1, casNow)
			next.CreatorClusterID = cmp.Or(cur.CreatorClusterID, myCluster)
			next.CreatorRootUID = cmp.Or(cur.CreatorRootUID, myRootUID)
			return next, true, nil
		}
		next := *cur
		if len(cur.Members) > 0 {
			next.Members = append([]gcsstore.GangStateMember(nil), cur.Members...)
		}
		if len(cur.PreviousHeadServiceNames) > 0 {
			next.PreviousHeadServiceNames = append([]string(nil), cur.PreviousHeadServiceNames...)
		}
		if cur.Claim != nil {
			cc := *cur.Claim
			next.Claim = &cc
			next.LastClaimEpoch = max(next.LastClaimEpoch, cc.Epoch)
		}
		next.LastClaimEpoch++
		next.UpdatedAtUnix = casNow.Unix()
		return &next, true, nil
	})
	if err != nil {
		return err
	}
	if wrote {
		c.invalidateGangPinCache()
	}
	_, _, err = c.mutateGangRecord(ctx, id, func(cur *gang.Record) (*gang.Record, bool, error) {
		if cur == nil || cur.Gen != fenced.Gen || cur.ClaimOpening || cur.ResumeOpenRev > 0 ||
			hasCurrentGenGangClaim(cur) || !cur.OpenFencePending {
			return cur, false, nil
		}
		cur.OpenFencePending = false
		cur.ClaimFenced = true
		if ownedOpening != nil {
			cur.ClaimOpening = true
			cur.ClaimClusterID = ownedOpening.ClusterID
			cur.ClaimRootUID = ownedOpening.RootUID
			cur.ClaimEpoch = ownedOpening.Epoch
			cur.ClaimGen = cmp.Or(ownedOpening.Gen, fenced.Gen)
			cur.ClaimExpiresUnix = ownedOpening.ClaimExpiresUnix
			cur.ClaimSelectionDigest = ownedDigest
			cur.ManifestSelectionDigest = ownedDigest
			cur.ManifestWritten = true
			cur.ManifestGen = fenced.Gen
		}
		cur.UpdatedAtUnix = c.now().Unix()
		cur.Rev++
		return cur, true, nil
	})
	return err
}

var errGangOpenFenceSuperseded = errors.New("no longer awaiting an unfenced opening fence")

func isReadyForOpeningFence(r *gang.Record) bool {
	return r != nil &&
		r.Phase == gang.PhaseResuming &&
		r.ResumeOpenRev == 0 &&
		r.OpenFencePending &&
		!r.ClaimFenced &&
		!r.ClaimReleasePending &&
		gang.AllMembersMapped(r)
}

func computeGangRecordSelectionDigest(rec *gang.Record, defaultBucket string) ([]gcsstore.GangStateMember, bool, string) {
	members, allHaveSnap := buildGangStateMembers(rec, defaultBucket)
	digest := gcsstore.ComputeGangStateSelectionDigest(gcsstore.GangState{
		Gen:             rec.Gen,
		Size:            rec.Size,
		SpecFingerprint: rec.SpecFingerprint,
		VIPCIDR:         rec.VIPCIDR,
		Target:          rec.Target,
		Members:         members,
	})
	return members, allHaveSnap, digest
}

// persistOpeningFenceAndAdvance persists claim.State="opening" via GCS CAS before advancing
// a mapped gang to ResumeOpenRev. On any error, Open is halted and ResumeOpenRev stays 0.
func (c *Controller) persistOpeningFenceAndAdvance(ctx context.Context, rec *gang.Record) (outRec *gang.Record, outFanOut bool, outErr error) {
	if !c.multiNodeActive() || !isReadyForOpeningFence(rec) || !rec.RequiresOpeningFence() {
		return rec, false, nil
	}
	defer func() {
		if g := c.currentGang(); g != nil {
			if errors.Is(outErr, errGangOpenFenceSuperseded) {
				g.setGangOpenFenceError(rec.ID, rec.Gen, nil)
			} else {
				g.setGangOpenFenceError(rec.ID, rec.Gen, outErr)
			}
		}
	}()
	gcs := c.currentGCSClient()
	if gcs == nil {
		return rec, false, fmt.Errorf("storage client unavailable to persist opening fence for gang %s", rec.ID)
	}
	myCluster, err := c.effectiveGangClusterID(ctx)
	if err != nil {
		return rec, false, fmt.Errorf("resolve cluster ID for opening fence: %w", err)
	}
	myRootUID := gangRecordClaimRootUID(rec)
	hasClaim := rec.HasActiveClaim()
	localMembers, allHaveSnap, localDigest := computeGangRecordSelectionDigest(rec, gcs.Bucket)
	buildNewOpeningManifest := func(epoch uint64, casNow time.Time) *gcsstore.GangState {
		var prevHeadSvcs []string
		if len(rec.PreviousHeadServiceNames) > 0 {
			prevHeadSvcs = append([]string(nil), rec.PreviousHeadServiceNames...)
		}
		next := &gcsstore.GangState{
			SchemaVersion:            gcsstore.GangStateSchemaVersion,
			WKey:                     rec.WKey,
			Namespace:                rec.Namespace,
			RootKind:                 rec.RootKind,
			RootName:                 rec.RootName,
			CreatorClusterID:         myCluster,
			CreatorRootUID:           gangRecordRootUID(rec),
			Gen:                      rec.Gen,
			Target:                   rec.Target,
			Size:                     rec.Size,
			VIPCIDR:                  rec.VIPCIDR,
			SpecFingerprint:          rec.SpecFingerprint,
			HeadServiceName:          rec.HeadServiceName,
			PreviousHeadServiceNames: prevHeadSvcs,
			Members:                  append([]gcsstore.GangStateMember(nil), localMembers...),
			Complete:                 allHaveSnap,
			LastClaimEpoch:           epoch,
			UpdatedAtUnix:            casNow.Unix(),
		}
		next.Claim = &gcsstore.GangStateClaim{
			ClusterID:        myCluster,
			RootUID:          myRootUID,
			Epoch:            epoch,
			Gen:              rec.Gen,
			State:            gcsstore.GangClaimStateOpening,
			SelectionDigest:  localDigest,
			ClaimExpiresUnix: casNow.Add(gang.ClaimLeaseTTL).Unix(),
		}
		return next
	}
	var (
		alreadyOpening   bool
		callbackRejected bool
		foreignOwned     bool
		attemptedWrite   bool
		attemptedEpoch   uint64
		attemptedDigest  string
		failPolicyKnown  bool
		failPolicyVal    bool
		supersededLive   *gang.Record
	)
	won, wrote, err := gcs.MutateGangStateCAS(ctx, rec.WKey, func(cur *gcsstore.GangState) (*gcsstore.GangState, bool, error) {
		alreadyOpening = false
		callbackRejected = false
		foreignOwned = false
		attemptedWrite = false
		attemptedEpoch = 0
		attemptedDigest = ""
		supersededLive = nil
		casNow := c.now()
		reject := func(foreign bool, format string, args ...any) (*gcsstore.GangState, bool, error) {
			callbackRejected = true
			foreignOwned = foreign
			return cur, false, fmt.Errorf(format, args...)
		}
		// Re-verify the live gang record before every fresh non-opening -> opening
		// write on both claimed and unclaimed paths (including CAS retries), while
		// leaving exact alreadyOpening reconciliation untouched.
		verifyLiveReady := func() error {
			live, lErr := c.getGangRecord(ctx, types.UID(rec.ID))
			if lErr != nil {
				_, _, rErr := reject(false, "verify live gang record %s before opening fence: %w", rec.ID, lErr)
				return rErr
			}
			if !isReadyForOpeningFence(live) || !live.RequiresOpeningFence() ||
				live.ID != rec.ID || live.Namespace != rec.Namespace ||
				live.RootKind != rec.RootKind || live.RootName != rec.RootName ||
				gangRecordRootUID(live) != gangRecordRootUID(rec) ||
				live.WKey != rec.WKey || live.Size != rec.Size || live.Gen != rec.Gen ||
				live.ResumeMapRev == 0 || live.ResumeMapRev != rec.ResumeMapRev ||
				live.ClaimClusterID != rec.ClaimClusterID ||
				live.ClaimRootUID != rec.ClaimRootUID ||
				live.ClaimEpoch != rec.ClaimEpoch ||
				live.ClaimGen != rec.ClaimGen ||
				live.ClaimSelectionDigest != rec.ClaimSelectionDigest ||
				live.ManifestSelectionDigest != rec.ManifestSelectionDigest {
				supersededLive = live
				_, _, rErr := reject(false, "gang %s gen %d is %w", rec.ID, rec.Gen, errGangOpenFenceSuperseded)
				return rErr
			}
			_, _, liveDigest := computeGangRecordSelectionDigest(live, gcs.Bucket)
			if liveDigest != localDigest {
				supersededLive = live
				_, _, rErr := reject(false, "gang %s gen %d is %w (selection digest changed)", rec.ID, rec.Gen, errGangOpenFenceSuperseded)
				return rErr
			}
			return nil
		}
		if cur == nil {
			if hasClaim {
				return reject(true, "gang manifest %s missing while persisting opening fence", rec.WKey)
			}
			if vErr := verifyLiveReady(); vErr != nil {
				return cur, false, vErr
			}
			next := buildNewOpeningManifest(1, casNow)
			attemptedWrite = true
			attemptedEpoch = 1
			attemptedDigest = next.Claim.SelectionDigest
			return next, true, nil
		}
		if cur.Namespace != rec.Namespace {
			return reject(false, "gang manifest %s owned by %s/%s/%s, not %s/%s/%s",
				rec.WKey, cur.Namespace, cur.RootKind, cur.RootName, rec.Namespace, rec.RootKind, rec.RootName)
		}
		if !hasClaim && cur.Gen < rec.Gen {
			if sErr := c.checkSupersedeOlderGangManifest(ctx, cur, rec, myCluster, gangRecordRootUID(rec), casNow, &failPolicyKnown, &failPolicyVal); sErr != nil {
				return reject(false, "%v", sErr)
			}
			if !allHaveSnap {
				return reject(false, "gang manifest %s gen %d cannot supersede gen %d with incomplete local snapshots", rec.WKey, rec.Gen, cur.Gen)
			}
			if vErr := verifyLiveReady(); vErr != nil {
				return cur, false, vErr
			}
			baseEpoch := cur.LastClaimEpoch
			if cur.Claim != nil && cur.Claim.Epoch > baseEpoch {
				baseEpoch = cur.Claim.Epoch
			}
			next := buildNewOpeningManifest(baseEpoch+1, casNow)
			attemptedWrite = true
			attemptedEpoch = next.Claim.Epoch
			attemptedDigest = next.Claim.SelectionDigest
			return next, true, nil
		}
		if cur.RootKind != rec.RootKind || cur.RootName != rec.RootName {
			isForeign := cur.Gen > rec.Gen || (rec.ExplicitWKey && cur.Gen == rec.Gen &&
				(cur.Tombstone || cur.Claim == nil || cur.Claim.ClusterID == "" ||
					!gangClaimMatchesExact(cur.Claim, myCluster, myRootUID, rec.ClaimEpoch, rec.Gen)))
			return reject(isForeign, "gang manifest %s owned by %s/%s/%s, not %s/%s/%s",
				rec.WKey, cur.Namespace, cur.RootKind, cur.RootName, rec.Namespace, rec.RootKind, rec.RootName)
		}
		if cur.Tombstone || cur.Gen != rec.Gen {
			return reject(cur.Gen > rec.Gen || (cur.Gen == rec.Gen && cur.Tombstone),
				"gang manifest %s gen %d (tombstone=%v) does not match gang gen %d",
				rec.WKey, cur.Gen, cur.Tombstone, rec.Gen)
		}
		curDigest := gcsstore.ComputeGangStateSelectionDigest(*cur)
		if hasClaim {
			if !gangClaimMatchesExact(cur.Claim, myCluster, rec.ClaimRootUID, rec.ClaimEpoch, rec.Gen) {
				return reject(true, "gang manifest %s claim does not match owner (%s, %s, epoch %d, gen %d)",
					rec.WKey, myCluster, rec.ClaimRootUID, rec.ClaimEpoch, rec.Gen)
			}
			if rec.ClaimSelectionDigest != "" && curDigest != rec.ClaimSelectionDigest {
				return reject(false, "gang manifest %s selection digest changed before opening", rec.WKey)
			}
			if cur.Claim.State == gcsstore.GangClaimStateOpening {
				alreadyOpening = true
				return cur, false, nil
			}
			if vErr := verifyLiveReady(); vErr != nil {
				return cur, false, vErr
			}
			next := *cur
			cc := *cur.Claim
			cc.State = gcsstore.GangClaimStateOpening
			if cc.SelectionDigest == "" {
				cc.SelectionDigest = curDigest
			}
			cc.ClaimExpiresUnix = casNow.Add(gang.ClaimLeaseTTL).Unix()
			next.Claim = &cc
			next.LastClaimEpoch = max(next.LastClaimEpoch, cc.Epoch)
			next.UpdatedAtUnix = casNow.Unix()
			attemptedWrite = true
			attemptedEpoch = cc.Epoch
			attemptedDigest = cc.SelectionDigest
			return &next, true, nil
		}
		sameOwner := false
		if cur.Claim != nil && cur.Claim.ClusterID != "" {
			sameOwner = cur.Claim.ClusterID == myCluster &&
				(cur.Claim.RootUID == "" || cur.Claim.RootUID == myRootUID) &&
				(cur.Claim.Gen == 0 || cur.Claim.Gen == cur.Gen)
			if !sameOwner && (cur.Claim.State == gcsstore.GangClaimStateOpening || cur.Claim.ClaimExpiresUnix > casNow.Unix()) {
				return reject(true, "gang manifest %s gen %d held by foreign claim %s (state=%s)",
					rec.WKey, cur.Gen, cur.Claim.ClusterID, cur.Claim.State)
			}
			if sameOwner && cur.Claim.State == gcsstore.GangClaimStateOpening {
				sourceRootUID := gangRecordRootUID(rec)
				if !gangManifestCreatorMatches(cur, myCluster, sourceRootUID) {
					return reject(true, "gang manifest %s gen %d was created by (%s, %s), not (%s, %s)",
						rec.WKey, cur.Gen, cur.CreatorClusterID, cur.CreatorRootUID, myCluster, sourceRootUID)
				}
				if !isOwnUnackedSourceOpening(cur, cur.Claim, myCluster, sourceRootUID, rec.Gen, curDigest) {
					return reject(false, "gang manifest %s gen %d opening claim is not a verified own unacknowledged source opening", rec.WKey, cur.Gen)
				}
				if curDigest != localDigest && (rec.ManifestSelectionDigest == "" || curDigest != rec.ManifestSelectionDigest) {
					return reject(false, "gang manifest %s gen %d opening selection digest does not match local selection", rec.WKey, cur.Gen)
				}
				alreadyOpening = true
				return cur, false, nil
			}
		}
		if !gangManifestCreatorMatches(cur, myCluster, gangRecordRootUID(rec)) {
			return reject(true, "gang manifest %s gen %d was created by (%s, %s), not (%s, %s)",
				rec.WKey, cur.Gen, cur.CreatorClusterID, cur.CreatorRootUID, myCluster, gangRecordRootUID(rec))
		}
		if vErr := verifyLiveReady(); vErr != nil {
			return cur, false, vErr
		}
		baseEpoch := cur.LastClaimEpoch
		if cur.Claim != nil && cur.Claim.Epoch > baseEpoch {
			baseEpoch = cur.Claim.Epoch
		}
		epoch := baseEpoch + 1
		if sameOwner && cur.Claim.Epoch > 0 {
			epoch = cur.Claim.Epoch
		}
		next := *cur
		selDigest := curDigest
		if !cur.Complete {
			// Finish a stale incomplete source manifest with the full local selection
			// instead of fencing the incomplete member list.
			if !allHaveSnap {
				return reject(false, "gang manifest %s gen %d is incomplete and local snapshots are not all committed", rec.WKey, cur.Gen)
			}
			next.Target = rec.Target
			next.Size = rec.Size
			next.VIPCIDR = rec.VIPCIDR
			next.SpecFingerprint = rec.SpecFingerprint
			next.HeadServiceName = rec.HeadServiceName
			if len(rec.PreviousHeadServiceNames) > 0 {
				next.PreviousHeadServiceNames = append([]string(nil), rec.PreviousHeadServiceNames...)
			} else {
				next.PreviousHeadServiceNames = nil
			}
			next.Members = append([]gcsstore.GangStateMember(nil), localMembers...)
			next.Complete = true
			next.CreatorClusterID = cmp.Or(cur.CreatorClusterID, myCluster)
			next.CreatorRootUID = cmp.Or(cur.CreatorRootUID, gangRecordRootUID(rec))
			selDigest = localDigest
		} else if curDigest != localDigest && (rec.ManifestSelectionDigest == "" || curDigest != rec.ManifestSelectionDigest) {
			return reject(false, "gang manifest %s gen %d selection digest does not match local selection before opening", rec.WKey, cur.Gen)
		}
		next.LastClaimEpoch = max(baseEpoch, epoch)
		next.Claim = &gcsstore.GangStateClaim{
			ClusterID:        myCluster,
			RootUID:          myRootUID,
			Epoch:            epoch,
			Gen:              cur.Gen,
			State:            gcsstore.GangClaimStateOpening,
			SelectionDigest:  selDigest,
			ClaimExpiresUnix: casNow.Add(gang.ClaimLeaseTTL).Unix(),
		}
		next.UpdatedAtUnix = casNow.Unix()
		attemptedWrite = true
		attemptedEpoch = epoch
		attemptedDigest = selDigest
		return &next, true, nil
	})
	if err != nil && !callbackRejected && attemptedWrite && ctx.Err() == nil {
		// Resolve an ambiguous storage write failure by checking whether our exact
		// opening tuple actually landed before treating the attempt as failed.
		if loaded, _, found, lErr := gcs.LoadGangState(ctx, rec.WKey); lErr == nil && found && loaded != nil &&
			!loaded.Tombstone && loaded.Namespace == rec.Namespace && loaded.Gen == rec.Gen {
			wantRootUID := myRootUID
			if hasClaim {
				wantRootUID = rec.ClaimRootUID
			}
			sourceRootUID := gangRecordRootUID(rec)
			loadedDigest := gcsstore.ComputeGangStateSelectionDigest(*loaded)
			sameRoot := loaded.RootKind == rec.RootKind && loaded.RootName == rec.RootName
			exactClaim := loaded.Claim != nil && gangClaimMatchesExact(loaded.Claim, myCluster, wantRootUID, attemptedEpoch, rec.Gen)
			if sameRoot && loaded.Claim != nil && loaded.Claim.State == gcsstore.GangClaimStateOpening &&
				exactClaim && attemptedDigest != "" &&
				loadedDigest == attemptedDigest && loaded.Claim.SelectionDigest == attemptedDigest &&
				(hasClaim || isOwnUnackedSourceOpening(loaded, loaded.Claim, myCluster, sourceRootUID, rec.Gen, attemptedDigest)) {
				won = loaded
				alreadyOpening = true
				err = nil
			} else if sameRoot && !hasClaim && !gangManifestCreatorMatches(loaded, myCluster, sourceRootUID) {
				foreignOwned = true
			} else if loaded.Claim != nil && loaded.Claim.ClusterID != "" &&
				!exactClaim &&
				(loaded.Claim.State == gcsstore.GangClaimStateOpening || loaded.Claim.ClaimExpiresUnix > c.now().Unix()) {
				foreignOwned = true
			}
		}
	}
	if err != nil {
		if foreignOwned {
			var alreadyFencedSameClaim bool
			fencedRec, didFence, fErr := c.mutateGangRecord(ctx, types.UID(rec.ID), func(cur *gang.Record) (*gang.Record, bool, error) {
				alreadyFencedSameClaim = false
				if cur == nil || cur.ID != rec.ID ||
					gangRecordRootUID(cur) != gangRecordRootUID(rec) ||
					cur.WKey != rec.WKey || cur.Gen != rec.Gen ||
					(cur.Phase != gang.PhaseResuming && cur.Phase != gang.PhaseSuspended) ||
					(cur.ClaimOpening && (cur.ClaimGen == 0 || cur.ClaimGen == cur.Gen)) ||
					(cur.ClaimOpenedGen != 0 && cur.ClaimOpenedGen == rec.Gen) ||
					cur.ResumeOpenRev > 0 || cur.ClaimReleasePending || cur.ManifestTombstone ||
					cur.ClaimClusterID != rec.ClaimClusterID || cur.ClaimRootUID != rec.ClaimRootUID ||
					cur.ClaimEpoch != rec.ClaimEpoch || cur.ClaimGen != rec.ClaimGen {
					return cur, false, nil
				}
				if cur.ClaimFenced {
					alreadyFencedSameClaim = true
					return cur, false, nil
				}
				if cur.ManifestGen == 0 || cur.ManifestGen == rec.Gen {
					cur.ManifestWritten = false
					cur.ManifestDirty = false
					cur.ManifestTombstone = false
					cur.ManifestSelectionDigest = ""
				}
				cur.ClearClaim()
				cur.ClaimFenced = true
				cur.OpenFencePending = false
				cur.RestoreGo = false
				cur.LastReason = gang.TruncateText("opening fence lost to foreign owner: "+err.Error(), gang.MaxDetailBytes)
				cur.UpdatedAtUnix = c.now().Unix()
				cur.Rev++
				return cur, true, nil
			})
			if fErr == nil && didFence && fencedRec != nil {
				c.enqueueGangFanOut(fencedRec)
				return fencedRec, false, err
			}
			if fErr == nil && !didFence {
				if alreadyFencedSameClaim {
					return fencedRec, false, err
				}
				return fencedRec, false, fmt.Errorf("gang %s gen %d is %w", rec.ID, rec.Gen, errGangOpenFenceSuperseded)
			}
		}
		if errors.Is(err, errGangOpenFenceSuperseded) {
			return supersededLive, false, err
		}
		return rec, false, err
	}
	if !wrote && !alreadyOpening {
		return rec, false, fmt.Errorf("gang manifest %s opening fence was not persisted", rec.WKey)
	}
	if wrote || alreadyOpening {
		c.invalidateGangPinCache()
	}
	var fanOut bool
	updated, didMutate, mErr := c.mutateGangRecord(ctx, types.UID(rec.ID), func(cur *gang.Record) (*gang.Record, bool, error) {
		fanOut = false
		if cur == nil {
			if !wrote && !alreadyOpening {
				return nil, false, nil
			}
			cleanup := rec.Clone()
			cleanup.ClaimFenced = true
			cleanup.ClaimOpening = true
			cleanup.ClaimOpenedGen = rec.Gen
			cleanup.ClaimReleasePending = false
			cleanup.OpenFencePending = false
			cleanup.RestoreGo = false
			cleanup.ManifestWritten = true
			cleanup.ManifestGen = rec.Gen
			cleanup.ManifestDirty = false
			if won != nil && won.Claim != nil {
				cleanup.ClaimClusterID = won.Claim.ClusterID
				cleanup.ClaimRootUID = won.Claim.RootUID
				cleanup.ClaimEpoch = won.Claim.Epoch
				cleanup.ClaimGen = cmp.Or(won.Claim.Gen, rec.Gen)
				cleanup.ClaimExpiresUnix = won.Claim.ClaimExpiresUnix
				cleanup.ClaimSelectionDigest = won.Claim.SelectionDigest
				if won.Claim.SelectionDigest != "" {
					cleanup.ManifestSelectionDigest = won.Claim.SelectionDigest
				}
			}
			if cleanup.ManifestSelectionDigest == "" && won != nil {
				cleanup.ManifestSelectionDigest = gcsstore.ComputeGangStateSelectionDigest(*won)
			}
			cleanup.UpdatedAtUnix = c.now().Unix()
			cleanup.Rev++
			return cleanup, true, nil
		}
		if cur.Gen != rec.Gen || cur.Phase == gang.PhaseRunning {
			return cur, false, nil
		}
		changed := !cur.ClaimOpening || cur.ClaimReleasePending || cur.ClaimGen != rec.Gen
		cur.ClaimOpening = true
		cur.ClaimOpenedGen = rec.Gen
		cur.ClaimReleasePending = false
		claimTupleChanged := false
		if won != nil && won.Claim != nil {
			if cur.ClaimClusterID != won.Claim.ClusterID || cur.ClaimEpoch != won.Claim.Epoch || cur.ClaimRootUID != won.Claim.RootUID || cur.ClaimGen != won.Claim.Gen {
				changed = true
				claimTupleChanged = true
			}
			cur.ClaimClusterID = won.Claim.ClusterID
			cur.ClaimRootUID = won.Claim.RootUID
			cur.ClaimEpoch = won.Claim.Epoch
			cur.ClaimGen = won.Claim.Gen
			cur.ClaimExpiresUnix = won.Claim.ClaimExpiresUnix
			cur.ClaimSelectionDigest = won.Claim.SelectionDigest
			if won.Claim.SelectionDigest != "" {
				cur.ManifestSelectionDigest = won.Claim.SelectionDigest
			}
		}
		if !cur.ManifestWritten || cur.ManifestGen == 0 {
			cur.ManifestWritten = true
			cur.ManifestGen = rec.Gen
			changed = true
		}
		if cur.Phase == gang.PhaseAborting && !cur.ManifestTombstone {
			cur.ManifestTombstone = true
			cur.ManifestDirty = false
			cur.OpenFencePending = false
			changed = true
		} else if cur.ClaimFenced && cur.OpenFencePending {
			cur.OpenFencePending = false
			changed = true
		}
		if wrote && won != nil && won.Complete && cur.ManifestDirty && (cur.ManifestGen == 0 || cur.ManifestGen == rec.Gen) {
			cur.ManifestDirty = false
			changed = true
		}
		if cur.Phase == gang.PhaseResuming && !cur.ClaimFenced && cur.ResumeOpenRev == 0 {
			if didAdv, res := gang.Advance(cur, gang.Event{
				Kind:          gang.EventConfirmOpenFence,
				Gen:           rec.Gen,
				ResumeTimeout: gang.ResumeTimeoutForSize(cur.Size),
			}, c.now()); didAdv {
				changed = true
				fanOut = res.NeedsFanOut
			}
		}
		if claimTupleChanged {
			fanOut = true
		}
		return cur, changed, nil
	})
	if mErr != nil {
		return rec, false, mErr
	}
	if updated == nil {
		return rec, false, nil
	}
	if didMutate && fanOut {
		c.enqueueGangFanOut(updated)
	}
	return updated, didMutate && fanOut, nil
}

// syncGangHydratedHibernautStatus checks the companion Hibernaut CR for a snapshot selected from
// a Suspended gang record. When hydrateStatus is true (an HMAC-verified CrossCluster gang manifest),
// it populates status.lastSnapshotID and status.snapshotBucket with conflict retry so the agent's
// fail-closed verifyAuthorizedRestoreSnapshot accepts the restore-from annotation. Returns (false, nil)
// when the CR is terminal, owned by another active pod, or already exhausted for snapID.
func (c *Controller) syncGangHydratedHibernautStatus(
	ctx context.Context,
	ns, hibernautName, snapID, snapBucket string,
	hydrateStatus, isDryRun bool,
) (bool, error) {
	ok, _, _, err := c.syncGangHydratedHibernautStatusDetailed(ctx, ns, hibernautName, snapID, snapBucket, hydrateStatus, isDryRun)
	return ok, err
}

func (c *Controller) syncGangHydratedHibernautStatusDetailed(
	ctx context.Context,
	ns, hibernautName, snapID, snapBucket string,
	hydrateStatus, isDryRun bool,
) (ok bool, snapExhausted bool, latestSM *unstructured.Unstructured, err error) {
	snapID = strings.TrimSpace(snapID)
	snapBucket = strings.TrimSpace(snapBucket)
	if snapID == "" {
		return false, false, nil, nil
	}
	dynClient := c.webhookDynamicClient()
	if dynClient == nil || strings.TrimSpace(hibernautName) == "" {
		if hydrateStatus {
			return false, false, nil, fmt.Errorf("cannot hydrate companion Hibernaut status for snapshot %s: missing dynamic client or name", snapID)
		}
		return true, false, nil, nil
	}
	syncCtx, cancel := context.WithTimeout(ctx, 4*time.Second)
	defer cancel()
	var lastErr error
	backoff := 20 * time.Millisecond
	for attempt := 0; attempt < 5; attempt++ {
		if attempt > 0 {
			timer := time.NewTimer(backoff)
			select {
			case <-syncCtx.Done():
				timer.Stop()
				return false, false, nil, fmt.Errorf("sync hydrated Hibernaut %s/%s status: %w", ns, hibernautName, cmp.Or(lastErr, syncCtx.Err()))
			case <-timer.C:
			}
			backoff = min(backoff*2, 160*time.Millisecond)
		}
		latest, err := dynClient.Resource(hibernautGVR).Namespace(ns).Get(syncCtx, hibernautName, metav1.GetOptions{})
		if err != nil {
			if apierrors.IsNotFound(err) && !hydrateStatus {
				return true, false, nil, nil
			}
			lastErr = err
			if apierrors.IsConflict(err) || apierrors.IsServerTimeout(err) || apierrors.IsTooManyRequests(err) {
				continue
			}
			return false, false, nil, fmt.Errorf("get Hibernaut %s/%s for gang restore sync: %w", ns, hibernautName, err)
		}
		phase, _, _ := unstructured.NestedString(latest.Object, "status", "phase")
		phase = strings.TrimSpace(phase)
		exhausted, _, _ := unstructured.NestedString(latest.Object, "status", "exhaustedSnapshotID")
		exhausted = strings.TrimSpace(exhausted)
		lastSnap, _, _ := unstructured.NestedString(latest.Object, "status", "lastSnapshotID")
		lastSnap = strings.TrimSpace(lastSnap)
		lastBkt, _, _ := unstructured.NestedString(latest.Object, "status", "snapshotBucket")
		lastBkt = strings.TrimSpace(lastBkt)
		restoreTargetSnap, _, _ := unstructured.NestedString(latest.Object, "status", "restoreTargetSnapshotID")
		restoreTargetSnap = strings.TrimSpace(restoreTargetSnap)
		activePod, _, _ := unstructured.NestedString(latest.Object, "status", "activePod")
		activePodUID, _, _ := unstructured.NestedString(latest.Object, "status", "activePodUID")

		if exhausted != "" && exhausted == snapID {
			return false, true, latest, nil
		}
		if incompat, _, _ := unstructured.NestedStringSlice(latest.Object, "status", "incompatibleSnapshotIDs"); slices.Contains(incompat, snapID) {
			return false, false, latest, nil
		}
		if phase == "Failed" || phase == "Completed" || phase == "Migrating (ColdRestart)" || phase == "Running (ColdRestart)" {
			return false, false, latest, nil
		}
		if (phase == "Running" || phase == "Resumed") && (strings.TrimSpace(activePod) != "" || strings.TrimSpace(activePodUID) != "") {
			return false, false, latest, nil
		}
		if !hydrateStatus {
			return true, false, latest, nil
		}
		if lastSnap == snapID && (snapBucket == "" || lastBkt == snapBucket) && (restoreTargetSnap == "" || restoreTargetSnap == snapID) {
			return true, false, latest, nil
		}
		if isDryRun {
			return true, false, latest, nil
		}
		updated := latest.DeepCopy()
		status, _, _ := unstructured.NestedMap(updated.Object, "status")
		if status == nil {
			status = make(map[string]interface{}, 5)
		}
		if lastSnap != snapID {
			delete(status, "lastSnapshotCreatedAt")
			if snapBucket == "" {
				delete(status, "snapshotBucket")
			}
		}
		status["lastSnapshotID"] = snapID
		if snapBucket != "" {
			status["snapshotBucket"] = snapBucket
		}
		if restoreTargetSnap != "" && restoreTargetSnap != snapID {
			status["restoreTargetSnapshotID"] = ""
		}
		status["crossCluster"] = true
		if phase == "" || phase == "Pending" {
			status["phase"] = "Migrating"
			status["lastTransitionTime"] = c.now().UTC().Format(time.RFC3339)
		}
		if err := unstructured.SetNestedMap(updated.Object, status, "status"); err != nil {
			return false, false, nil, fmt.Errorf("encode hydrated Hibernaut %s/%s status: %w", ns, hibernautName, err)
		}
		res, err := dynClient.Resource(hibernautGVR).Namespace(ns).UpdateStatus(syncCtx, updated, metav1.UpdateOptions{})
		if err != nil {
			lastErr = err
			if apierrors.IsConflict(err) {
				backoff = 10 * time.Millisecond
				continue
			}
			return false, false, nil, fmt.Errorf("update hydrated Hibernaut %s/%s status: %w", ns, hibernautName, err)
		}
		return true, false, res, nil
	}
	return false, false, nil, fmt.Errorf("update hydrated Hibernaut %s/%s status after retries: %w", ns, hibernautName, lastErr)
}

type gangPinScanResult struct {
	ids        map[string]bool
	buckets    map[string]bool
	unbucketed bool
	takenAt    time.Time
	cacheGen   uint64
}

type gangPinBucketScanError struct {
	bucket string
	err    error
}

func (e *gangPinBucketScanError) Error() string {
	return fmt.Sprintf("scan gang manifests in bucket %q: %v", e.bucket, e.err)
}

func (e *gangPinBucketScanError) Unwrap() error {
	return e.err
}

// localGangPhasePinsSnapshots reports whether a local gang record currently
// pins member snapshots against GC. Records with a pending cross-cluster
// manifest write or tombstone stay pinned until that update flushes to storage;
// otherwise only known non-restorable phases return false so empty or
// unrecognized phases fail closed.
func localGangPhasePinsSnapshots(rec *gang.Record) bool {
	if rec == nil {
		return false
	}
	if rec.ManifestDirty || rec.ManifestTombstone {
		return true
	}
	switch rec.Phase {
	case gang.PhaseForming, gang.PhaseRunning, gang.PhaseQuiescing, gang.PhaseAborting:
		return false
	default:
		return true
	}
}

// collectLocalGangSnapshotRefs gathers current-generation SnapshotID,
// PriorSnapshotID, and member bucket references from local gang records in
// active pinning phases (or with a pending manifest write/tombstone). Fails
// closed on any list, decode, schema, or context error.
func (c *Controller) collectLocalGangSnapshotRefs(ctx context.Context) (gangPinScanResult, error) {
	out := gangPinScanResult{
		ids:     make(map[string]bool),
		buckets: make(map[string]bool),
	}
	if !c.multiNodeConfigured() {
		return out, nil
	}
	records, err := c.listAllGangRecordsStrict(ctx)
	if err != nil {
		return gangPinScanResult{}, err
	}
	for _, rec := range records {
		if !localGangPhasePinsSnapshots(rec) {
			continue
		}
		for _, m := range rec.Members {
			if m == nil {
				continue
			}
			snapID := strings.TrimSpace(m.SnapshotID)
			priorID := strings.TrimSpace(m.PriorSnapshotID)
			snapBkt := strings.TrimSpace(m.SnapshotBucket)
			if snapID != "" && (m.SnapshotGen == 0 || m.SnapshotGen == rec.Gen || (rec.ManifestTombstone && rec.ManifestGen > 0 && m.SnapshotGen == rec.ManifestGen)) {
				out.ids[snapID] = true
				if snapBkt != "" {
					out.buckets[snapBkt] = true
				} else {
					out.unbucketed = true
				}
			}
			if priorID != "" {
				out.ids[priorID] = true
				// MemberRecord does not store a separate bucket for PriorSnapshotID;
				// conservatively protect all owned buckets while a prior snapshot is pinned.
				out.unbucketed = true
			}
		}
	}
	return out, nil
}

func (c *Controller) gangPinScanBuckets(gcs *gcsstore.Client) []string {
	owned := c.ownedBucketList()
	peers := c.peerAllowedBucketList()
	out := make([]string, 0, len(owned)+len(peers)+1)
	seen := make(map[string]bool, len(owned)+len(peers)+1)
	add := func(b string) {
		b = strings.TrimSpace(b)
		if b != "" && !seen[b] {
			seen[b] = true
			out = append(out, b)
		}
	}
	for _, b := range owned {
		add(b)
	}
	for _, b := range peers {
		add(b)
	}
	if gcs != nil {
		add(gcs.Bucket)
	}
	return out
}

func (c *Controller) gangPinCacheKey(gcs *gcsstore.Client, buckets []string) string {
	return snapshotManifestHMACKeyID(gcs) + "\x00" + strings.Join(buckets, ",")
}

// scanGangManifestRefs executes a singleflight, 4x bounded-concurrency, strictly read-only
// scan of gang manifests across all buckets in scanBuckets (A = O U peerAllowedBuckets).
// It fails closed on any list, read, decode, schema, signature, or context error.
func (c *Controller) scanGangManifestRefs(ctx context.Context, gcs *gcsstore.Client, scanBuckets []string, cacheKey string) (gangPinScanResult, error) {
	if ctx == nil {
		ctx = context.Background()
	}
	if err := ctx.Err(); err != nil {
		return gangPinScanResult{}, err
	}
	if len(scanBuckets) == 0 {
		return gangPinScanResult{
			ids:     make(map[string]bool),
			buckets: make(map[string]bool),
			takenAt: c.now(),
		}, nil
	}
	g := c.currentGang()
	if g == nil {
		return gangPinScanResult{}, fmt.Errorf("gang manifest pin check unavailable: gang controller is nil")
	}
	if gcs == nil {
		return gangPinScanResult{}, fmt.Errorf("gang manifest pin check unavailable: storage client is nil")
	}
	checkNow := c.now()
	g.pinCacheMu.Lock()
	startGen := g.pinCacheGen
	if g.pinCacheErr != nil && g.pinCacheErrTTL > 0 &&
		g.pinCacheErrKey == cacheKey && g.pinCacheErrGen == startGen && !g.pinCacheErrAt.IsZero() {
		if age := checkNow.Sub(g.pinCacheErrAt); age >= 0 && age < g.pinCacheErrTTL {
			cachedErr := g.pinCacheErr
			g.pinCacheMu.Unlock()
			return gangPinScanResult{}, cachedErr
		}
	}
	g.pinCacheMu.Unlock()

	refBucketTimeout := c.effectiveOrphanRefScanBucketTimeout()
	waves := max(1, (len(scanBuckets)+gangPinScanConcurrency-1)/gangPinScanConcurrency)
	sfTimeout := time.Duration(waves)*refBucketTimeout + 5*time.Second
	sfKey := cacheKey + "\x00" + strconv.FormatUint(startGen, 10)

	val, err := g.pinScanSF.DoWithTimeout(ctx, sfKey, sfTimeout, func(sfCtx context.Context) (interface{}, error) {
		scanNow := c.now()
		maxAge := c.effectiveGangUnclaimedTTL()
		mergedIDs := make(map[string]bool)
		mergedBuckets := make(map[string]bool)
		unbucketed := false
		var (
			mu           sync.Mutex
			firstFailBkt string
			firstFailErr error
		)
		eg, egCtx := errgroup.WithContext(sfCtx)
		eg.SetLimit(gangPinScanConcurrency)
		for _, bkt := range scanBuckets {
			bkt := bkt
			eg.Go(func() error {
				bktCtx, bktCancel := context.WithTimeout(egCtx, refBucketTimeout)
				refs, rErr := gcs.WithBucket(bkt).ReferencedGangSnapshotRefs(bktCtx, scanNow, maxAge)
				bktCancel()
				if rErr != nil {
					mu.Lock()
					if firstFailErr == nil {
						firstFailBkt = bkt
						firstFailErr = rErr
					}
					mu.Unlock()
					return rErr
				}
				for _, sk := range refs.Skips {
					total := g.skippedManifestsTotal.Add(1)
					c.log.Info("Warning: skipped expired unverifiable gang manifest during snapshot GC pinning",
						"bucket", bkt, "object", sk.ObjectName, "updatedAt", sk.UpdatedAt.Format(time.RFC3339), "error", sk.Err.Error(), "skippedTotal", total)
				}
				mu.Lock()
				for id := range refs.SnapshotIDs {
					mergedIDs[id] = true
				}
				for rb := range refs.ReferencedBuckets {
					mergedBuckets[rb] = true
				}
				if refs.HasUnbucketedRef {
					unbucketed = true
				}
				mu.Unlock()
				return nil
			})
		}
		if wErr := eg.Wait(); wErr != nil {
			scanErr := wErr
			if firstFailErr != nil {
				scanErr = &gangPinBucketScanError{bucket: firstFailBkt, err: firstFailErr}
			}
			// Cache real scan failures (including bucket/scan timeouts) so a single
			// unhealthy peer bucket does not trigger repeated serial scans in one pass.
			// Never cache caller-only cancellation (when all waiters cancel, sfCtx is Canceled).
			if !errors.Is(sfCtx.Err(), context.Canceled) && !errors.Is(scanErr, context.Canceled) {
				errNow := c.now()
				g.pinCacheMu.Lock()
				if g.pinCacheGen == startGen && g.pinCacheErrTTL > 0 {
					g.pinCacheErr = scanErr
					g.pinCacheErrKey = cacheKey
					g.pinCacheErrGen = startGen
					g.pinCacheErrAt = errNow
				}
				g.pinCacheMu.Unlock()
			}
			return nil, scanErr
		}
		if cErr := sfCtx.Err(); cErr != nil {
			return nil, cErr
		}
		res := gangPinScanResult{
			ids:        mergedIDs,
			buckets:    mergedBuckets,
			unbucketed: unbucketed,
			takenAt:    scanNow,
			cacheGen:   startGen,
		}
		g.pinCacheMu.Lock()
		if g.pinCacheGen == startGen {
			g.pinCacheKey = cacheKey
			g.pinCacheAt = scanNow
			g.pinCacheIDs = mergedIDs
			g.pinCacheBuckets = mergedBuckets
			g.pinCacheUnbucketed = unbucketed
			g.pinCacheErr = nil
			g.pinCacheErrKey = ""
			g.pinCacheErrGen = 0
			g.pinCacheErrAt = time.Time{}
		}
		g.pinCacheMu.Unlock()
		return res, nil
	})
	if err != nil {
		return gangPinScanResult{}, err
	}
	if cErr := ctx.Err(); cErr != nil {
		return gangPinScanResult{}, cErr
	}
	res, _ := val.(gangPinScanResult)
	return res, nil
}

// isSnapshotPinnedByGangManifest reports whether snapID is referenced by any active, non-tombstoned
// cross-cluster gang manifest across all configured buckets A = ownedBucketList() U peerAllowedBucketList().
// Positive pins are cached up to pinCachePosTTL (30s default, invalidated on tombstone); negative
// pins are cached for at most 2s and never authorize deletion when stale or after an error.
// Fails closed (returns true, err) on any storage, decode, signature, or context error.
func (c *Controller) isSnapshotPinnedByGangManifest(ctx context.Context, snapID string) (bool, error) {
	return c.isSnapshotPinnedByGangManifestWithClient(ctx, nil, snapID)
}

func (c *Controller) isSnapshotPinnedByGangManifestWithClient(ctx context.Context, gcs *gcsstore.Client, snapID string) (bool, error) {
	if !c.multiNodeConfigured() {
		return false, nil
	}
	snapID = strings.TrimSpace(snapID)
	if snapID == "" {
		return false, nil
	}
	if ctx != nil {
		if err := ctx.Err(); err != nil {
			return true, err
		}
	}
	g := c.currentGang()
	if g == nil {
		return true, fmt.Errorf("gang manifest pin check unavailable: gang controller is nil")
	}
	if gcs == nil {
		gcs = c.currentGCSClient()
	}
	if gcs == nil {
		return true, fmt.Errorf("gang manifest pin check unavailable: storage client is nil")
	}
	scanBuckets := c.gangPinScanBuckets(gcs)
	if len(scanBuckets) == 0 {
		return false, nil
	}
	cacheKey := c.gangPinCacheKey(gcs, scanBuckets)
	callerStart := c.now()
	g.pinCacheMu.Lock()
	if g.pinCacheIDs != nil && !g.pinCacheAt.IsZero() && g.pinCacheKey == cacheKey {
		age := callerStart.Sub(g.pinCacheAt)
		if age >= 0 {
			if g.pinCacheIDs[snapID] {
				if g.pinCachePosTTL > 0 && age < g.pinCachePosTTL {
					g.pinCacheMu.Unlock()
					return true, nil
				}
			} else {
				negTTL := min(g.pinCacheTTL, gangPinCacheNegativeDefaultTTL)
				if negTTL > 0 && age < negTTL {
					g.pinCacheMu.Unlock()
					return false, nil
				}
			}
		}
	}
	g.pinCacheMu.Unlock()

	for attempt := 0; attempt < 2; attempt++ {
		scanG := c.currentGang()
		res, err := c.scanGangManifestRefs(ctx, gcs, scanBuckets, cacheKey)
		if err != nil {
			return true, err
		}
		if res.ids[snapID] {
			return true, nil
		}
		curG := c.currentGang()
		if curG == nil {
			return true, fmt.Errorf("gang manifest pin check unavailable: gang controller is nil")
		}
		curG.pinCacheMu.Lock()
		curGen := curG.pinCacheGen
		negTTL := max(time.Duration(0), min(curG.pinCacheTTL, gangPinCacheNegativeDefaultTTL))
		curG.pinCacheMu.Unlock()
		if curG == scanG && res.cacheGen == curGen && !res.takenAt.Before(callerStart.Add(-negTTL)) {
			return false, nil
		}
	}
	return true, fmt.Errorf("gang pin cache invalidated or stale while verifying snapshot %q", snapID)
}

// pruneExpiredGangTombstones runs a leader-only pass deleting expired, verified gang manifest
// tombstones strictly across owned buckets O. Peer buckets in A \ O are never touched.
func (c *Controller) pruneExpiredGangTombstones(
	ctx context.Context,
	gcs *gcsstore.Client,
	ownedList []string,
	now time.Time,
	expectedTerm uint64,
	enforceLeaderTerm bool,
) {
	if !c.multiNodeActive() || gcs == nil || len(ownedList) == 0 || ctx.Err() != nil {
		return
	}
	if c.leaderElectionEnabled.Load() && !c.isLeader.Load() {
		return
	}
	if enforceLeaderTerm && c.leaderTerm.Load() != expectedTerm {
		return
	}
	ownedSet := c.ownedBuckets()
	bktTimeout := c.effectiveOrphanRefScanBucketTimeout()
	var eg errgroup.Group
	eg.SetLimit(gangPinScanConcurrency)
	for _, rawBkt := range ownedList {
		bkt := strings.TrimSpace(rawBkt)
		if bkt == "" || !ownedSet[bkt] {
			continue
		}
		eg.Go(func() error {
			if ctx.Err() != nil {
				return nil
			}
			if c.leaderElectionEnabled.Load() && !c.isLeader.Load() {
				return nil
			}
			if enforceLeaderTerm && c.leaderTerm.Load() != expectedTerm {
				return nil
			}
			bktCtx, cancel := context.WithTimeout(ctx, bktTimeout)
			pruned, err := gcs.WithBucket(bkt).PruneExpiredGangTombstones(bktCtx, now)
			cancel()
			if err != nil {
				c.log.Info("Failed to prune expired gang manifest tombstones in owned bucket",
					"bucket", bkt, "pruned", pruned, "error", err.Error())
			} else if pruned > 0 {
				c.log.Info("Pruned expired gang manifest tombstones in owned bucket",
					"bucket", bkt, "pruned", pruned)
			}
			return nil
		})
	}
	_ = eg.Wait()
}

func isUnclaimedGangManifestExpired(st *gcsstore.GangState, now time.Time, ttl time.Duration) bool {
	if st == nil || st.UpdatedAtUnix <= 0 {
		return false
	}
	if st.Claim != nil && st.Claim.ClaimExpiresUnix > now.Unix() {
		return false
	}
	if ttl <= 0 {
		ttl = gang.UnclaimedManifestTTL
	}
	return now.Unix()-st.UpdatedAtUnix > int64(ttl/time.Second)
}

func (c *Controller) emitGangEventRateLimited(ctx context.Context, key string, interval time.Duration, spec *gang.Spec, reason, msg string) bool {
	if c == nil {
		return false
	}
	if g := c.currentGang(); g != nil && !g.shouldEmitGangWarning(key, c.now(), interval) {
		return false
	}
	return c.emitGangEvent(ctx, nil, spec, reason, msg, false)
}

func (c *Controller) emitGangEvent(ctx context.Context, pod *corev1.Pod, spec *gang.Spec, reason, msg string, isDryRun bool) bool {
	if c == nil || isDryRun || !c.canEmitEvents() {
		return false
	}
	var refs []events.ObjectRef
	if spec != nil && spec.RootName != "" {
		refs = append(refs, events.ObjectRef{
			APIVersion: gang.RootAPIVersion(spec.RootKind),
			Kind:       spec.RootKind,
			Namespace:  spec.Namespace,
			Name:       spec.RootName,
			UID:        spec.EffectiveRootUID(),
		})
	} else if pod != nil && pod.Name == "" {
		if ownerRef := resolvePodPrimaryOwnerObjectRef(pod, pod.Namespace); ownerRef.Name != "" {
			refs = append(refs, ownerRef)
		}
	}
	if pod != nil && pod.Name != "" {
		refs = append(refs, events.RefFromPod(pod))
	}
	if len(refs) == 0 {
		return false
	}
	c.emitEvent(ctx, corev1.EventTypeWarning, reason, msg, refs...)
	return true
}
