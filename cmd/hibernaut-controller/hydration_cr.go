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
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"strconv"
	"strings"
	"time"

	appsv1 "k8s.io/api/apps/v1"
	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/labels"
	"k8s.io/client-go/dynamic"

	"github.com/gke-labs/hibernaut/pkg/events"
	"github.com/gke-labs/hibernaut/pkg/gcsstore"
	"github.com/gke-labs/hibernaut/pkg/metrics"
	"github.com/gke-labs/hibernaut/pkg/workload"
)

func (c *Controller) recordHydrationFailure(ctx context.Context, dm desiredMigration, pod *corev1.Pod, isDryRun bool, err error) {
	if c == nil || err == nil || isDryRun {
		return
	}
	metrics.IncWorkloadStateSyncFailure("hydrate")
	c.log.Error(err, "Failed to hydrate GCS WorkloadState; failing closed without creating unhydrated Hibernaut CR",
		"hibernaut", dm.Name,
		"namespace", dm.Namespace,
		"logicalKey", dm.LogicalKey,
	)
	if !c.canEmitEvents() || !c.allowRateLimitedWarning("workload-state-hydrate:"+dm.Namespace+"/"+dm.Name, 10*time.Minute) {
		return
	}
	var refs []events.ObjectRef
	if dm.WorkloadName != "" && dm.WorkloadKind != "" && dm.WorkloadKind != workload.KindPod {
		ownerKind := cmp.Or(dm.OwnerKind, dm.WorkloadKind)
		ownerName := cmp.Or(dm.OwnerName, dm.WorkloadName)
		refs = append(refs, events.ObjectRef{
			APIVersion: cmp.Or(dm.OwnerAPIVer, defaultOwnerAPIVersionForKind(ownerKind)),
			Kind:       ownerKind,
			Namespace:  dm.Namespace,
			Name:       ownerName,
			UID:        dm.OwnerUID,
		})
	}
	if pod != nil {
		if pod.Name != "" {
			refs = append(refs, events.RefFromPod(pod))
		} else if ownerRef := resolvePodPrimaryOwnerObjectRef(pod, dm.Namespace); ownerRef.Name != "" {
			refs = append(refs, ownerRef)
		}
	}
	if len(refs) == 0 && dm.Name != "" {
		refs = append(refs, events.ObjectRef{
			APIVersion: "v1",
			Kind:       "Pod",
			Namespace:  dm.Namespace,
			Name:       cmp.Or(dm.WorkloadName, dm.Name),
		})
	}
	evCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), 3*time.Second)
	defer cancel()
	msg := fmt.Sprintf("Failed to hydrate %s WorkloadState (%s) before creating Hibernaut %s/%s: %v", storageLabelForClient(c.currentGCSClient()), dm.LogicalKey, dm.Namespace, dm.Name, err)
	c.emitEvent(evCtx, corev1.EventTypeWarning, events.ReasonWorkloadStateHydrationFailed, msg, refs...)
}

func (c *Controller) recordAdmissionSnapshotVerifyFailure(
	ctx context.Context,
	sm *unstructured.Unstructured,
	target workload.Target,
	pod *corev1.Pod,
	isDryRun bool,
	snapID string,
	err error,
) {
	if c == nil || err == nil || isDryRun {
		return
	}
	isBudgetExhausted := errors.Is(err, errAdmissionVerifyBudgetExhausted)
	if isBudgetExhausted {
		metrics.Default().IncWorkloadStateSyncFailure("admission_budget")
		c.log.Error(err, "Admission webhook deadline budget exhausted before verifying committed snapshot; failing closed for retry",
			"hibernaut", target.HibernautName,
			"namespace", target.Namespace,
			"snapshotID", snapID,
		)
	} else {
		metrics.Default().IncWorkloadStateSyncFailure("hydrate")
		c.log.Error(err, "Transient GCS error verifying committed snapshot during Pod admission; failing closed for retry",
			"hibernaut", target.HibernautName,
			"namespace", target.Namespace,
			"snapshotID", snapID,
		)
	}
	if !c.canEmitEvents() || !c.allowRateLimitedWarning("workload-state-hydrate:"+target.Namespace+"/"+target.HibernautName, 10*time.Minute) {
		return
	}
	var refs []events.ObjectRef
	if sm != nil {
		refs = append(refs, events.RefFromUnstructured(sm, "hibernaut.gke.io/v1alpha1", "Hibernaut"))
	}
	if pod != nil {
		if ownerRef := resolvePodPrimaryOwnerObjectRef(pod, target.Namespace); ownerRef.Name != "" {
			refs = append(refs, ownerRef)
		}
		if pod.Name != "" {
			refs = append(refs, events.RefFromPod(pod))
		}
	}
	if len(refs) == 0 && target.WorkloadName != "" && target.WorkloadKind != "" && target.WorkloadKind != workload.KindPod {
		refs = append(refs, events.ObjectRef{
			APIVersion: defaultOwnerAPIVersionForKind(target.WorkloadKind),
			Kind:       target.WorkloadKind,
			Namespace:  target.Namespace,
			Name:       target.WorkloadName,
		})
	}
	evCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), 3*time.Second)
	defer cancel()
	var msg string
	if isBudgetExhausted {
		msg = fmt.Sprintf("Admission webhook deadline budget exhausted before verifying committed snapshot %s for Hibernaut %s/%s during Pod admission: %v", snapID, target.Namespace, target.HibernautName, err)
	} else {
		msg = fmt.Sprintf("Transient %s error verifying committed snapshot %s for Hibernaut %s/%s during Pod admission: %v", storageLabelForClient(c.currentGCSClient()), snapID, target.Namespace, target.HibernautName, err)
	}
	c.emitEvent(evCtx, corev1.EventTypeWarning, events.ReasonWorkloadStateHydrationFailed, msg, refs...)
}

func (c *Controller) buildHydratedHibernautInMemory(ctx context.Context, dm desiredMigration, skipStateHydration bool) (*unstructured.Unstructured, map[string]interface{}, string, error) {
	return c.buildHydratedHibernaut(ctx, dm, skipStateHydration, false)
}

// hydrationCleanup applies the storage and event side effects of a maxSnapshotAge expiry
// found during hydration. cr and pod, either of which may be nil, are the SnapshotExpired
// event references; a non-nil pod also marks the webhook Pod admission path.
type hydrationCleanup func(ctx context.Context, cr *unstructured.Unstructured, pod *corev1.Pod)

// buildHydratedHibernaut is buildHydratedHibernautDeferringCleanup for callers without a
// separate CR creation step: expiry cleanup runs immediately when clearDangling is set and
// never on the side-effect-free in-memory (dry-run) path.
func (c *Controller) buildHydratedHibernaut(ctx context.Context, dm desiredMigration, skipStateHydration, clearDangling bool) (*unstructured.Unstructured, map[string]interface{}, string, error) {
	newSM, status, hydratedSnap, cleanup, err := c.buildHydratedHibernautDeferringCleanup(ctx, dm, skipStateHydration, clearDangling)
	if err == nil && clearDangling && cleanup != nil {
		cleanup(ctx, newSM, nil)
	}
	return newSM, status, hydratedSnap, err
}

// buildHydratedHibernautDeferringCleanup builds the in-memory Hibernaut for dm, hydrating its
// status from the GCS WorkloadState. clearDangling is set only on the real (non-dry-run)
// creation path: it lets hydration clear a WorkloadState whose referenced snapshots are
// verified not committed. maxSnapshotAge expiry side effects (WorkloadState write-back, async
// snapshot deletion, and the SnapshotExpired event) are not applied here; they are returned
// as a hydrationCleanup (nil when nothing expired) for the caller to run once the Hibernaut
// CR exists, so a failed or lost Create never deletes snapshots or rewrites state.json.
func (c *Controller) buildHydratedHibernautDeferringCleanup(ctx context.Context, dm desiredMigration, skipStateHydration, clearDangling bool) (*unstructured.Unstructured, map[string]interface{}, string, hydrationCleanup, error) {
	metaMap := map[string]interface{}{
		"name":       dm.Name,
		"namespace":  dm.Namespace,
		"finalizers": []interface{}{gcFinalizer},
	}
	if len(dm.Labels) > 0 {
		lbls := make(map[string]interface{}, len(dm.Labels))
		for k, v := range dm.Labels {
			lbls[k] = v
		}
		metaMap["labels"] = lbls
	}
	anns := make(map[string]interface{}, len(dm.Annotations)+1)
	for k, v := range dm.Annotations {
		anns[k] = v
	}
	if dm.WorkloadKind == workload.KindPod && dm.OwnerUID != "" && dm.OwnerUID != dm.ActivePodUID {
		anns[annOwnerUID] = string(dm.OwnerUID)
	}
	if len(anns) > 0 {
		metaMap["annotations"] = anns
	}
	ownerKind := cmp.Or(dm.OwnerKind, dm.WorkloadKind)
	ownerName := cmp.Or(dm.OwnerName, dm.WorkloadName)
	if dm.OwnerUID != "" && ownerKind != "" && ownerName != "" && dm.OwnerAPIVer != "" && dm.WorkloadKind != workload.KindPod {
		metaMap["ownerReferences"] = []interface{}{
			map[string]interface{}{
				"apiVersion": dm.OwnerAPIVer,
				"kind":       ownerKind,
				"name":       ownerName,
				"uid":        string(dm.OwnerUID),
				"controller": true,
			},
		}
	}

	specMap := map[string]interface{}{
		"jobName":             dm.WorkloadName,
		"workloadKind":        dm.WorkloadKind,
		"workloadName":        dm.WorkloadName,
		"logicalKey":          dm.LogicalKey,
		"storagePVC":          c.storageURI,
		"fallbackPolicy":      dm.FallbackPolicy,
		"explicitWorkloadKey": dm.ExplicitWorkloadKey,
	}
	if dm.PrebuiltWorkloadName != "" {
		specMap["prebuiltWorkloadName"] = dm.PrebuiltWorkloadName
	}
	if dm.SpecFingerprint != "" {
		specMap["specFingerprint"] = dm.SpecFingerprint
	}
	newSM := &unstructured.Unstructured{
		Object: map[string]interface{}{
			"apiVersion": "hibernaut.gke.io/v1alpha1",
			"kind":       "Hibernaut",
			"metadata":   metaMap,
			"spec":       specMap,
		},
	}

	phase := "Pending"
	msg := fmt.Sprintf("Hibernaut created for %s %s", dm.WorkloadKind, dm.WorkloadName)
	var hydratedSnap, hydratedSnapBucket, hydratedSnapCreatedAt, hydratedPrevSnap, hydratedPrevSnapBucket, hydratedPrevSnapCreatedAt, hydratedContainer, hydratedStateUID, hydratedColdRestartReason string
	var hydratedExhaustedSnap, hydratedRestoreTarget, hydratedAttemptSnap, hydratedTemplateHashV2 string
	var hydratedKnownSnapIDs []string
	var preemptCount, coldCount int64
	var hydratedAttempts, hydratedInterruptions, hydratedCrashCount int64
	var hydratedResetEpoch uint64
	var hasHydratedSlot bool
	var cleanup hydrationCleanup
	hydrateMaxAge := c.effectiveMaxSnapshotAge(nil, nil, dm.Annotations)
	isCrossCluster := dm.CrossCluster || hasCrossClusterMetadata(dm.Labels, dm.Annotations)
	isDeployment := dm.WorkloadKind == workload.KindDeployment
	allowDeploymentHydrate := false
	var deployRSErr error
	if isDeployment && isCrossCluster {
		if dm.DeploymentReplicas != nil && *dm.DeploymentReplicas == 1 {
			allowDeploymentHydrate = true
			if strings.TrimSpace(dm.TemplateHash) == "" || strings.TrimSpace(dm.TemplateHashV2) == "" {
				rsHash, rsTH2, rsErr := c.resolveLiveDeploymentReplicaSetTemplateHash(ctx, dm)
				if rsErr != nil {
					deployRSErr = rsErr
				} else if rsHash != "" && rsTH2 != "" {
					dm.TemplateHash = rsHash
					dm.TemplateHashV2 = rsTH2
				}
			}
		} else if dm.DeploymentReplicas != nil {
			warnMsg := fmt.Sprintf("Skipping cross-cluster Deployment WorkloadState hydration for %s/%s: spec.replicas=%d (requires replicas=1); starting cold",
				dm.Namespace, dm.WorkloadName, *dm.DeploymentReplicas)
			c.log.Info(warnMsg, "hibernaut", dm.Name, "namespace", dm.Namespace)
			cleanup = chainHydrationCleanup(cleanup, c.hydrationWarningCleanup(dm, events.ReasonWorkloadStateHydrationSkipped, warnMsg))
		}
	}
	if isDeployment && workload.IsValidTemplateHashV2(strings.TrimSpace(dm.TemplateHashV2)) {
		hydratedTemplateHashV2 = strings.TrimSpace(dm.TemplateHashV2)
	}

	// Section 4.2 + Hydrate GCS WorkloadState BEFORE creating the CR in apiserver
	// and fail closed on any GCS/network/permission/timeout/verification error so transient
	// GCS outages never create a blank Pending CR that wipes MultiKueue progress to step 0.
	// Deployments hydrate strictly when cross-cluster with replicas=1, a verified hmacV2,
	// source phase in {Suspended, Migrating}, and a matching portable TemplateHashV2.
	if gcs := c.currentGCSClient(); gcs != nil && !skipStateHydration && dm.LogicalKey != "" && !dm.Completed && (!isDeployment || allowDeploymentHydrate) {
		candidateKeys := []string{dm.LogicalKey}
		if dm.WorkloadKind == workload.KindJobSet {
			suffix := strings.TrimPrefix(dm.Name, workload.SanitizeDNSName(dm.WorkloadName)+"-")
			if suffix != "" && suffix != dm.Name {
				candidateKeys = append(candidateKeys, dm.LogicalKey+"/"+suffix)
			}
		}
		type danglingCandidate struct {
			key     string
			ws      *gcsstore.WorkloadState
			snapBkt string
			prevBkt string
		}
		var danglingCandidates []danglingCandidate
		for _, key := range candidateKeys {
			if err := ctx.Err(); err != nil {
				return nil, nil, "", nil, fmt.Errorf("hydrate WorkloadState (%s): %w", key, err)
			}
			if !isValidNamespaceLogicalKey(dm.Namespace, key) {
				c.log.Info("Ignoring invalid or cross-namespace candidate logicalKey during hydration",
					"hibernaut", dm.Name,
					"namespace", dm.Namespace,
					"logicalKey", key,
				)
				continue
			}
			ws, loadErr := gcs.LoadWorkloadState(ctx, key)
			if loadErr != nil {
				return nil, nil, "", nil, fmt.Errorf("hydrate WorkloadState (%s): %w", key, loadErr)
			}
			if dm.Namespace != "" && dm.Name != "" {
				c.clearHydrationBackoff(dm.Namespace + "/" + dm.Name)
			}
			if ws == nil {
				continue
			}
			if wsNS := strings.TrimSpace(ws.Namespace); wsNS != "" && wsNS != dm.Namespace {
				c.log.Info("Ignoring cross-namespace GCS WorkloadState during hydration",
					"hibernaut", dm.Name,
					"namespace", dm.Namespace,
					"stateNamespace", wsNS,
					"logicalKey", key,
				)
				continue
			}
			wsFP := strings.TrimSpace(ws.SpecFingerprint)
			dmFP := strings.TrimSpace(dm.SpecFingerprint)
			if wsFP != "" && dmFP != "" && wsFP != dmFP {
				c.log.Info("Skipping GCS WorkloadState hydration: PodSpec fingerprint changed; starting cleanly from step 0",
					"hibernaut", dm.Name,
					"namespace", dm.Namespace,
					"logicalKey", key,
					"explicitWorkloadKey", dm.ExplicitWorkloadKey || ws.ExplicitWorkloadKey,
				)
				continue
			}
			if !ws.ExplicitWorkloadKey && !dm.ExplicitWorkloadKey {
				wsPrebuilt := strings.TrimSpace(ws.PrebuiltWorkloadName)
				dmPrebuilt := strings.TrimSpace(dm.PrebuiltWorkloadName)
				if wsPrebuilt != "" && dmPrebuilt != "" && wsPrebuilt != dmPrebuilt {
					c.log.Info("Skipping GCS WorkloadState hydration: MultiKueue prebuilt-workload-name changed (deleted and recreated workload); starting cleanly from step 0",
						"hibernaut", dm.Name,
						"namespace", dm.Namespace,
						"logicalKey", key,
						"statePrebuiltWorkloadName", wsPrebuilt,
						"incomingPrebuiltWorkloadName", dmPrebuilt,
					)
					continue
				}
				wsKind := strings.TrimSpace(ws.WorkloadKind)
				if wsKind != "" && wsKind != dm.WorkloadKind {
					c.log.Info("Skipping GCS WorkloadState hydration: workloadKind changed without explicit workload-key; starting cleanly from step 0",
						"hibernaut", dm.Name,
						"namespace", dm.Namespace,
						"logicalKey", key,
						"stateWorkloadKind", wsKind,
						"incomingWorkloadKind", dm.WorkloadKind,
					)
					continue
				}
			}
			if strings.TrimSpace(ws.LastSnapshotID) == "" {
				if ws.PreemptionCount > preemptCount {
					preemptCount = ws.PreemptionCount
				}
				if ws.ColdRestartCount > coldCount {
					coldCount = ws.ColdRestartCount
				}
				if isSignedEmptySnapshotFailedHalt(ws, dm) {
					allowHalt := !isDeployment
					if isDeployment &&
						ws.Ext != nil && ws.V2Verified && ws.Ext.V == gcsstore.WorkloadStateExtVersion &&
						strings.TrimSpace(ws.HMACV2) != "" {
						wsTH2 := strings.TrimSpace(ws.Ext.TemplateHashV2)
						if workload.IsValidTemplateHashV2(wsTH2) {
							dstTH2 := strings.TrimSpace(dm.TemplateHashV2)
							if deployRSErr != nil && dstTH2 == "" {
								return nil, nil, "", nil, fmt.Errorf("resolve destination Deployment ReplicaSet for WorkloadState (%s): %w", key, deployRSErr)
							}
							if workload.IsValidTemplateHashV2(dstTH2) && wsTH2 == dstTH2 {
								allowHalt = true
							}
						}
					}
					if allowHalt {
						phase = "Failed"
						label := "signed legacy WorkloadState"
						if ws.Ext != nil {
							label = "signed WorkloadState v2"
						}
						msg = fmt.Sprintf("hibernaut %s/%s: %s (%s) is in terminal Failed phase under fallback-policy=Fail; halting workload",
							dm.Namespace, dm.Name, label, key)
						cleanup = chainHydrationCleanup(cleanup, c.exhaustedFailHaltCleanup(dm, msg))
						break
					}
				}
				continue
			}
			if isDeployment {
				if deployRSErr != nil && (strings.TrimSpace(dm.TemplateHash) == "" || strings.TrimSpace(dm.TemplateHashV2) == "") {
					return nil, nil, "", nil, fmt.Errorf("resolve destination Deployment ReplicaSet for WorkloadState (%s): %w", key, deployRSErr)
				}
				if strings.EqualFold(strings.TrimSpace(ws.Phase), "Failed") &&
					dm.DeploymentReplicas != nil && *dm.DeploymentReplicas == 1 &&
					ws.V2Verified && ws.Ext != nil && ws.Ext.V == gcsstore.WorkloadStateExtVersion &&
					strings.TrimSpace(ws.HMACV2) != "" &&
					workload.NormalizeFallbackPolicy(dm.FallbackPolicy) == workload.FallbackFail {
					wsTH2 := strings.TrimSpace(ws.Ext.TemplateHashV2)
					dstTH2 := strings.TrimSpace(dm.TemplateHashV2)
					if deployRSErr != nil && dstTH2 == "" {
						return nil, nil, "", nil, fmt.Errorf("resolve destination Deployment ReplicaSet for WorkloadState (%s): %w", key, deployRSErr)
					}
					if workload.IsValidTemplateHashV2(wsTH2) && workload.IsValidTemplateHashV2(dstTH2) && wsTH2 == dstTH2 {
						lastID := strings.TrimSpace(ws.LastSnapshotID)
						wsSnapBkt := strings.TrimSpace(ws.SnapshotBucket)
						if wsSnapBkt != "" && !c.isAllowedBucket(wsSnapBkt) {
							c.log.Info("Ignoring unallowlisted snapshotBucket from GCS WorkloadState", "logicalKey", key, "bucket", wsSnapBkt)
							wsSnapBkt = ""
						}
						wsPrevBkt := strings.TrimSpace(ws.PreviousSnapshotBucket)
						if wsPrevBkt != "" && !c.isAllowedBucket(wsPrevBkt) {
							c.log.Info("Ignoring unallowlisted previousSnapshotBucket from GCS WorkloadState", "logicalKey", key, "bucket", wsPrevBkt)
							wsPrevBkt = ""
						}
						lastSlot, lastExhausted, lastExhaustReason := evaluateHydratedSnapshotSlot(ws, dm, lastID, cmp.Or(wsSnapBkt, gcs.Bucket), ws.SnapshotBucket)
						if lastExhausted {
							hydratedSnap = lastID
							hydratedSnapBucket = wsSnapBkt
							hydratedSnapCreatedAt = strings.TrimSpace(ws.LastSnapshotCreatedAt)
							hydratedPrevSnap = strings.TrimSpace(ws.PreviousSnapshotID)
							if hydratedPrevSnap != "" {
								hydratedPrevSnapBucket = wsPrevBkt
								hydratedPrevSnapCreatedAt = strings.TrimSpace(ws.PreviousSnapshotCreatedAt)
							}
							hydratedKnownSnapIDs = append(hydratedKnownSnapIDs, hydratedSnap, hydratedPrevSnap)
							hydratedContainer = strings.TrimSpace(ws.ContainerName)
							preemptCount = ws.PreemptionCount
							coldCount = ws.ColdRestartCount
							if !dm.ExplicitWorkloadKey && !ws.ExplicitWorkloadKey && strings.TrimSpace(ws.HibernautUID) != "" {
								hydratedStateUID = strings.TrimSpace(ws.HibernautUID)
							}
							hydratedResetEpoch = ws.Ext.ResetEpoch
							hydratedAttempts = lastSlot.Attempts
							hydratedInterruptions = lastSlot.Interruptions
							hydratedCrashCount = lastSlot.PostRestoreCrashCount
							hydratedAttemptSnap = hydratedSnap
							hasHydratedSlot = true
							hydratedExhaustedSnap = hydratedSnap
							exhaustMsg := fmt.Sprintf("snapshot %s exhausted in WorkloadState (%s: %s; attempts=%d, interruptions=%d)",
								hydratedSnap, key, lastExhaustReason, lastSlot.Attempts, lastSlot.Interruptions)
							phase = "Failed"
							msg = fmt.Sprintf("hibernaut %s/%s: %s under fallback-policy=Fail; refusing step-0 cold restart and halting workload",
								dm.Namespace, dm.Name, exhaustMsg)
							cleanup = chainHydrationCleanup(cleanup, c.exhaustedFailHaltCleanup(dm, msg))
							break
						}
					}
				}
				if skipReason := validateDeploymentHydrationState(ws, dm); skipReason != "" {
					warnMsg := fmt.Sprintf("Skipping cross-cluster Deployment WorkloadState hydration for %s/%s (%s): %s; starting cold",
						dm.Namespace, dm.WorkloadName, key, skipReason)
					c.log.Info(warnMsg, "hibernaut", dm.Name, "namespace", dm.Namespace, "logicalKey", key)
					cleanup = chainHydrationCleanup(cleanup, c.hydrationWarningCleanup(dm, events.ReasonWorkloadStateHydrationSkipped, warnMsg))
					continue
				}
			}
			wsSnapBkt := strings.TrimSpace(ws.SnapshotBucket)
			if wsSnapBkt != "" && !c.isAllowedBucket(wsSnapBkt) {
				c.log.Info("Ignoring unallowlisted snapshotBucket from GCS WorkloadState", "logicalKey", key, "bucket", wsSnapBkt)
				wsSnapBkt = ""
			}
			wsPrevBkt := strings.TrimSpace(ws.PreviousSnapshotBucket)
			if wsPrevBkt != "" && !c.isAllowedBucket(wsPrevBkt) {
				c.log.Info("Ignoring unallowlisted previousSnapshotBucket from GCS WorkloadState", "logicalKey", key, "bucket", wsPrevBkt)
				wsPrevBkt = ""
			}
			matchedContainer, matchedBucket, ok, verifyErr := c.resolveCommittedSnapshotContainerAndBucketWithNSChecked(ctx, dm.Namespace, nil, ws.LastSnapshotID, ws.ContainerName, wsSnapBkt, wsPrevBkt)
			if verifyErr != nil {
				return nil, nil, "", nil, fmt.Errorf("verify hydrated snapshot %s from WorkloadState (%s): %w", ws.LastSnapshotID, key, verifyErr)
			}
			lastHydrateExpired := false
			var lastHydrateCreatedAt time.Time
			if ok && hydrateMaxAge > 0 {
				if raw := strings.TrimSpace(ws.LastSnapshotCreatedAt); raw != "" {
					if ts, tErr := time.Parse(time.RFC3339Nano, raw); tErr == nil {
						lastHydrateCreatedAt = ts.UTC()
					}
				}
				if lastHydrateCreatedAt.IsZero() {
					lastHydrateCreatedAt = c.resolveSnapshotCreatedAt(ctx, dm.Namespace, nil, ws.LastSnapshotID, matchedBucket, matchedContainer, false)
				}
				if isSnapshotExpiredByAge(lastHydrateCreatedAt, hydrateMaxAge, c.now()) {
					lastHydrateExpired = true
					ok = false
				}
			}
			if ok {
				hydratedSnap = ws.LastSnapshotID
				hydratedSnapBucket = matchedBucket
				hydratedSnapCreatedAt = strings.TrimSpace(ws.LastSnapshotCreatedAt)
				if hydratedSnapCreatedAt == "" && !lastHydrateCreatedAt.IsZero() {
					hydratedSnapCreatedAt = lastHydrateCreatedAt.UTC().Format(time.RFC3339)
				}
				hydratedPrevSnap = ws.PreviousSnapshotID
				hydratedPrevSnapBucket = wsPrevBkt
				hydratedPrevSnapCreatedAt = strings.TrimSpace(ws.PreviousSnapshotCreatedAt)
				hydratedKnownSnapIDs = append(hydratedKnownSnapIDs, hydratedSnap, hydratedPrevSnap)
				hydratedContainer = matchedContainer
				preemptCount = ws.PreemptionCount
				coldCount = ws.ColdRestartCount
				if !dm.ExplicitWorkloadKey && !ws.ExplicitWorkloadKey && strings.TrimSpace(ws.HibernautUID) != "" {
					hydratedStateUID = strings.TrimSpace(ws.HibernautUID)
				}
				phase = "Migrating"
				if prevID := strings.TrimSpace(hydratedPrevSnap); hydrateMaxAge > 0 && prevID != "" && prevID != strings.TrimSpace(hydratedSnap) {
					var prevCreatedAt time.Time
					if hydratedPrevSnapCreatedAt != "" {
						if ts, tErr := time.Parse(time.RFC3339Nano, hydratedPrevSnapCreatedAt); tErr == nil {
							prevCreatedAt = ts.UTC()
						}
					}
					if prevCreatedAt.IsZero() {
						prevCreatedAt = c.resolveSnapshotCreatedAt(ctx, dm.Namespace, nil, prevID, cmp.Or(wsPrevBkt, matchedBucket), matchedContainer, true)
					}
					if isSnapshotExpiredByAge(prevCreatedAt, hydrateMaxAge, c.now()) {
						expiredPrevBkt := cmp.Or(wsPrevBkt, matchedBucket)
						expiredAge := c.now().Sub(prevCreatedAt).Round(time.Second)
						expMsg := fmt.Sprintf("Previous snapshot %s expired (age %s exceeds maxSnapshotAge %s); pruning stale fallback while keeping %s",
							prevID, expiredAge, hydrateMaxAge, hydratedSnap)
						hydratedPrevSnap = ""
						hydratedPrevSnapBucket = ""
						hydratedPrevSnapCreatedAt = ""
						prunedWS := *ws
						prunedWS.Ext = ws.Ext.Clone()
						prunedWS.LogicalKey = key
						prunedWS.LastSnapshotID = hydratedSnap
						prunedWS.SnapshotBucket = hydratedSnapBucket
						prunedWS.LastSnapshotCreatedAt = hydratedSnapCreatedAt
						prunedWS.PreviousSnapshotID = ""
						prunedWS.PreviousSnapshotBucket = ""
						prunedWS.PreviousSnapshotCreatedAt = ""
						prunedWS.ContainerName = hydratedContainer
						prunedWS.Phase = cmp.Or(strings.TrimSpace(ws.Phase), phase)
						prunedWS.PreemptionCount = preemptCount
						prunedWS.ColdRestartCount = coldCount
						prunedWS.UpdatedAt = c.now().UTC()
						cleanup = chainHydrationCleanup(cleanup, c.expiredSnapshotCleanup(gcs, dm.Namespace, prunedWS, expMsg, []string{prevID},
							[]snapshotRef{{id: prevID, bucket: expiredPrevBkt}}))
					}
				}
				scheme := "gs"
				if gcs.IsS3() {
					scheme = "s3"
				}
				msg = fmt.Sprintf("Hydrated committed checkpoint %s from WorkloadState (%s) in %s://%s for cross-cluster restoration", hydratedSnap, key, scheme, matchedBucket)
				if ws.Ext != nil && ws.V2Verified {
					hydratedResetEpoch = ws.Ext.ResetEpoch
				}
				lastSlot, lastExhausted, lastExhaustReason := evaluateHydratedSnapshotSlot(ws, dm, hydratedSnap, matchedBucket, wsSnapBkt)
				hydratedAttempts = lastSlot.Attempts
				hydratedInterruptions = lastSlot.Interruptions
				hydratedCrashCount = lastSlot.PostRestoreCrashCount
				hydratedAttemptSnap = hydratedSnap
				hasHydratedSlot = ws.Ext != nil && ws.V2Verified
				if lastExhausted {
					hydratedExhaustedSnap = hydratedSnap
					usedPrevFallback := false
					if prevID := strings.TrimSpace(hydratedPrevSnap); ws.Ext != nil && ws.V2Verified &&
						lastExhaustReason != workload.EventReasonSecurityFingerprintMismatch &&
						prevID != "" && prevID != strings.TrimSpace(hydratedSnap) {
						prevContainer, prevBucket, prevOK, prevVerifyErr := c.resolveCommittedSnapshotContainerAndBucketWithNSChecked(ctx, dm.Namespace, nil, prevID, ws.ContainerName, wsPrevBkt, matchedBucket)
						if prevVerifyErr != nil {
							return nil, nil, "", nil, fmt.Errorf("verify fallback snapshot %s from WorkloadState (%s): %w", prevID, key, prevVerifyErr)
						}
						if prevOK {
							prevSlot, prevExhausted, _ := evaluateHydratedSnapshotSlot(ws, dm, prevID, prevBucket, wsPrevBkt)
							if !prevExhausted {
								hydratedRestoreTarget = prevID
								hydratedPrevSnapBucket = prevBucket
								hydratedContainer = prevContainer
								hydratedAttempts = prevSlot.Attempts
								hydratedInterruptions = prevSlot.Interruptions
								hydratedCrashCount = prevSlot.PostRestoreCrashCount
								hydratedAttemptSnap = prevID
								phase = "Migrating"
								msg = fmt.Sprintf("Hydrated snapshot %s is exhausted (%s); targeting unexhausted fallback snapshot %s from WorkloadState (%s)",
									hydratedSnap, lastExhaustReason, prevID, key)
								usedPrevFallback = true
							}
						}
					}
					if !usedPrevFallback {
						exhaustMsg := fmt.Sprintf("snapshot %s exhausted in WorkloadState (%s: %s; attempts=%d, interruptions=%d)",
							hydratedSnap, key, lastExhaustReason, lastSlot.Attempts, lastSlot.Interruptions)
						if workload.NormalizeFallbackPolicy(dm.FallbackPolicy) == workload.FallbackFail {
							phase = "Failed"
							msg = fmt.Sprintf("hibernaut %s/%s: %s under fallback-policy=Fail; refusing step-0 cold restart and halting workload",
								dm.Namespace, dm.Name, exhaustMsg)
							cleanup = chainHydrationCleanup(cleanup, c.exhaustedFailHaltCleanup(dm, msg))
						} else {
							phase = "Migrating (ColdRestart)"
							coldCount++
							hydratedColdRestartReason = exhaustMsg
							msg = exhaustMsg + "; falling back to ColdRestart from step 0"
						}
					}
				}
				c.log.Info("Hydrated Hibernaut from WorkloadState for cross-cluster continuation",
					"hibernaut", dm.Name,
					"namespace", dm.Namespace,
					"logicalKey", key,
					"snapshotID", hydratedSnap,
					"snapshotBucket", hydratedSnapBucket,
					"containerName", hydratedContainer,
					"phase", phase,
					"restoreAttempts", hydratedAttempts,
					"restoreInterruptions", hydratedInterruptions,
				)
				break
			}
			prevHydrateExpired := false
			var prevHydrateCreatedAt time.Time
			prevExpiredBucket := ""
			if prevID := strings.TrimSpace(ws.PreviousSnapshotID); prevID != "" && prevID != ws.LastSnapshotID {
				prevContainer, prevBucket, prevOK, prevVerifyErr := c.resolveCommittedSnapshotContainerAndBucketWithNSChecked(ctx, dm.Namespace, nil, prevID, ws.ContainerName, wsPrevBkt, wsSnapBkt)
				if prevVerifyErr != nil {
					return nil, nil, "", nil, fmt.Errorf("verify fallback snapshot %s from WorkloadState (%s): %w", prevID, key, prevVerifyErr)
				}
				if prevOK && hydrateMaxAge > 0 {
					if raw := strings.TrimSpace(ws.PreviousSnapshotCreatedAt); raw != "" {
						if ts, tErr := time.Parse(time.RFC3339Nano, raw); tErr == nil {
							prevHydrateCreatedAt = ts.UTC()
						}
					}
					if prevHydrateCreatedAt.IsZero() {
						prevHydrateCreatedAt = c.resolveSnapshotCreatedAt(ctx, dm.Namespace, nil, prevID, prevBucket, prevContainer, true)
					}
					if isSnapshotExpiredByAge(prevHydrateCreatedAt, hydrateMaxAge, c.now()) {
						prevHydrateExpired = true
						prevExpiredBucket = prevBucket
						prevOK = false
					}
				}
				if prevOK {
					hydratedSnap = prevID
					hydratedSnapBucket = prevBucket
					hydratedSnapCreatedAt = strings.TrimSpace(ws.PreviousSnapshotCreatedAt)
					if hydratedSnapCreatedAt == "" && !prevHydrateCreatedAt.IsZero() {
						hydratedSnapCreatedAt = prevHydrateCreatedAt.UTC().Format(time.RFC3339)
					}
					hydratedKnownSnapIDs = append(hydratedKnownSnapIDs, hydratedSnap)
					if lastHydrateExpired {
						hydratedKnownSnapIDs = append(hydratedKnownSnapIDs, strings.TrimSpace(ws.LastSnapshotID))
					}
					hydratedContainer = prevContainer
					preemptCount = ws.PreemptionCount
					coldCount = ws.ColdRestartCount
					if !dm.ExplicitWorkloadKey && !ws.ExplicitWorkloadKey && strings.TrimSpace(ws.HibernautUID) != "" {
						hydratedStateUID = strings.TrimSpace(ws.HibernautUID)
					}
					phase = "Migrating"
					scheme := "gs"
					if gcs.IsS3() {
						scheme = "s3"
					}
					msg = fmt.Sprintf("Hydrated fallback committed checkpoint %s from WorkloadState (%s) in %s://%s for cross-cluster restoration", hydratedSnap, key, scheme, prevBucket)
					if ws.Ext != nil && ws.V2Verified {
						hydratedResetEpoch = ws.Ext.ResetEpoch
					}
					prevSlot, prevExhausted, prevExhaustReason := evaluateHydratedSnapshotSlot(ws, dm, prevID, prevBucket, wsPrevBkt)
					hydratedAttempts = prevSlot.Attempts
					hydratedInterruptions = prevSlot.Interruptions
					hydratedCrashCount = prevSlot.PostRestoreCrashCount
					hydratedAttemptSnap = prevID
					hasHydratedSlot = ws.Ext != nil && ws.V2Verified
					if prevExhausted {
						hydratedExhaustedSnap = prevID
						exhaustMsg := fmt.Sprintf("fallback snapshot %s exhausted in WorkloadState (%s: %s; attempts=%d, interruptions=%d)",
							prevID, key, prevExhaustReason, prevSlot.Attempts, prevSlot.Interruptions)
						if workload.NormalizeFallbackPolicy(dm.FallbackPolicy) == workload.FallbackFail {
							phase = "Failed"
							msg = fmt.Sprintf("hibernaut %s/%s: %s under fallback-policy=Fail; refusing step-0 cold restart and halting workload",
								dm.Namespace, dm.Name, exhaustMsg)
							cleanup = chainHydrationCleanup(cleanup, c.exhaustedFailHaltCleanup(dm, msg))
						} else {
							phase = "Migrating (ColdRestart)"
							coldCount++
							hydratedColdRestartReason = exhaustMsg
							msg = exhaustMsg + "; falling back to ColdRestart from step 0"
						}
					}
					if lastHydrateExpired {
						expiredLastID := strings.TrimSpace(ws.LastSnapshotID)
						expiredAge := c.now().Sub(lastHydrateCreatedAt).Round(time.Second)
						expMsg := fmt.Sprintf("Snapshot %s expired (age %s exceeds maxSnapshotAge %s); falling back to previous snapshot %s",
							expiredLastID, expiredAge, hydrateMaxAge, prevID)
						promotedWS := *ws
						promotedWS.Ext = ws.Ext.Clone()
						promotedWS.LogicalKey = key
						promotedWS.LastSnapshotID = prevID
						promotedWS.SnapshotBucket = prevBucket
						promotedWS.LastSnapshotCreatedAt = hydratedSnapCreatedAt
						promotedWS.PreviousSnapshotID = ""
						promotedWS.PreviousSnapshotBucket = ""
						promotedWS.PreviousSnapshotCreatedAt = ""
						promotedWS.ActiveRestoreSnapshotID = ""
						promotedWS.ContainerName = prevContainer
						promotedWS.Phase = phase
						promotedWS.PreemptionCount = preemptCount
						promotedWS.ColdRestartCount = coldCount
						promotedWS.UpdatedAt = c.now().UTC()
						cleanup = chainHydrationCleanup(cleanup, c.expiredSnapshotCleanup(gcs, dm.Namespace, promotedWS, expMsg, []string{expiredLastID},
							[]snapshotRef{{id: expiredLastID, bucket: cmp.Or(matchedBucket, wsSnapBkt)}}))
					}
					c.log.Info("Hydrated fallback N-1 Hibernaut snapshot from WorkloadState for cross-cluster continuation",
						"hibernaut", dm.Name,
						"namespace", dm.Namespace,
						"logicalKey", key,
						"snapshotID", hydratedSnap,
						"snapshotBucket", hydratedSnapBucket,
						"containerName", hydratedContainer,
					)
					break
				}
			}
			if lastHydrateExpired || prevHydrateExpired {
				preemptCount = max(preemptCount, ws.PreemptionCount)
				coldCount = max(coldCount, ws.ColdRestartCount)
				expiredID := strings.TrimSpace(ws.LastSnapshotID)
				expiredCreatedAt := lastHydrateCreatedAt
				if !lastHydrateExpired {
					expiredID = strings.TrimSpace(ws.PreviousSnapshotID)
					expiredCreatedAt = prevHydrateCreatedAt
				}
				expiredAge := c.now().Sub(expiredCreatedAt).Round(time.Second)
				expMsg := fmt.Sprintf("Snapshot %s expired (age %s exceeds maxSnapshotAge %s)", expiredID, expiredAge, hydrateMaxAge)
				expiredFailHalt := workload.NormalizeFallbackPolicy(dm.FallbackPolicy) == workload.FallbackFail
				if expiredFailHalt {
					phase = "Failed"
					msg = fmt.Sprintf("hibernaut %s/%s: %s under fallback-policy=Fail; refusing step-0 cold restart", dm.Namespace, dm.Name, expMsg)
					cleanup = chainHydrationCleanup(cleanup, c.exhaustedFailHaltCleanup(dm, msg))
				} else {
					coldCount++
					hydratedColdRestartReason = expMsg
					msg = expMsg + "; falling back to ColdRestart from step 0"
				}
				clearedWS := *ws
				clearedWS.Ext = ws.Ext.Clone()
				clearedWS.LogicalKey = key
				clearedWS.LastSnapshotID = ""
				clearedWS.SnapshotBucket = ""
				clearedWS.LastSnapshotCreatedAt = ""
				clearedWS.PreviousSnapshotID = ""
				clearedWS.PreviousSnapshotBucket = ""
				clearedWS.PreviousSnapshotCreatedAt = ""
				clearedWS.ActiveRestoreSnapshotID = ""
				clearedWS.Phase = phase
				if expiredFailHalt {
					clearedWS.FallbackPolicy = workload.FallbackFail
				}
				clearedWS.PreemptionCount = preemptCount
				clearedWS.ColdRestartCount = coldCount
				clearedWS.UpdatedAt = c.now().UTC()
				delLastID := strings.TrimSpace(ws.LastSnapshotID)
				delPrevID := strings.TrimSpace(ws.PreviousSnapshotID)
				hydratedKnownSnapIDs = append(hydratedKnownSnapIDs, delLastID, delPrevID)
				var expired []snapshotRef
				if lastHydrateExpired {
					expired = append(expired, snapshotRef{id: delLastID, bucket: cmp.Or(matchedBucket, wsSnapBkt)})
				}
				if delPrevID != "" && delPrevID != delLastID {
					expired = append(expired, snapshotRef{id: delPrevID, bucket: cmp.Or(prevExpiredBucket, wsPrevBkt)})
				}
				cleanup = chainHydrationCleanup(cleanup, c.expiredSnapshotCleanup(gcs, dm.Namespace, clearedWS, expMsg, []string{delLastID, delPrevID}, expired))
				break
			}
			// Neither referenced snapshot verified as committed, so this
			// WorkloadState is never a restore target here: the new run starts cleanly from step
			// 0 (in memory only). Collect dangling candidates and clear them only AFTER the
			// candidate-key loop on a separate bounded timeout so a dangling first JobSet key
			// never consumes the hydration budget of remaining candidate keys.
			if clearDangling {
				danglingCandidates = append(danglingCandidates, danglingCandidate{
					key:     key,
					ws:      ws,
					snapBkt: wsSnapBkt,
					prevBkt: wsPrevBkt,
				})
			}
		}
		if clearDangling && len(danglingCandidates) > 0 && ctx.Err() == nil {
			clearCtx, clearCancel := context.WithTimeout(context.WithoutCancel(ctx), danglingStateClearTimeout)
			for _, dc := range danglingCandidates {
				if clearCtx.Err() != nil {
					break
				}
				c.clearDanglingWorkloadState(clearCtx, gcs, dm, dc.key, dc.ws, dc.snapBkt, dc.prevBkt)
			}
			clearCancel()
		}
	}

	status := map[string]interface{}{
		"phase":              phase,
		"preemptionCount":    preemptCount,
		"coldRestartCount":   coldCount,
		"message":            msg,
		"lastTransitionTime": c.now().UTC().Format(time.RFC3339),
	}
	if hydratedColdRestartReason != "" {
		status["lastColdRestartReason"] = hydratedColdRestartReason
	}
	if strings.TrimSpace(dm.TemplateHash) != "" {
		status["templateHash"] = strings.TrimSpace(dm.TemplateHash)
	}
	if hydratedSnap != "" {
		status["lastSnapshotID"] = hydratedSnap
	}
	if hydratedSnapBucket != "" {
		status["snapshotBucket"] = hydratedSnapBucket
	}
	if hydratedSnapCreatedAt != "" {
		status["lastSnapshotCreatedAt"] = hydratedSnapCreatedAt
	}
	if hydratedPrevSnap != "" {
		status["previousSnapshotID"] = hydratedPrevSnap
	}
	if hydratedPrevSnapBucket != "" {
		status["previousSnapshotBucket"] = hydratedPrevSnapBucket
	}
	if hydratedPrevSnapCreatedAt != "" {
		status["previousSnapshotCreatedAt"] = hydratedPrevSnapCreatedAt
	}
	if hydratedContainer != "" {
		status["containerName"] = hydratedContainer
	}
	if hydratedStateUID != "" {
		status["hydratedStateUID"] = hydratedStateUID
	}
	if hydratedRestoreTarget != "" {
		status["restoreTargetSnapshotID"] = hydratedRestoreTarget
	}
	if hydratedExhaustedSnap != "" {
		status["exhaustedSnapshotID"] = hydratedExhaustedSnap
	}
	if hydratedAttempts > 0 {
		status["restoreAttempts"] = hydratedAttempts
	}
	if hydratedInterruptions > 0 {
		status["restoreInterruptions"] = hydratedInterruptions
	}
	if hydratedCrashCount > 0 {
		status["postRestoreCrashCount"] = hydratedCrashCount
	}
	if hydratedTemplateHashV2 != "" || (hasHydratedSlot && (hydratedAttempts > 0 || hydratedResetEpoch > 0)) {
		smAnns := newSM.GetAnnotations()
		if smAnns == nil {
			smAnns = make(map[string]string, 4)
		}
		if hydratedTemplateHashV2 != "" {
			smAnns[workload.AnnotationTemplateHashV2] = hydratedTemplateHashV2
		}
		if hasHydratedSlot && hydratedAttempts > 0 && hydratedAttemptSnap != "" {
			smAnns[workload.AnnotationHydratedRestoreSnapshot] = hydratedAttemptSnap
			smAnns[workload.AnnotationHydratedRestoreAttempts] = strconv.FormatInt(hydratedAttempts, 10)
		}
		if hasHydratedSlot && hydratedResetEpoch > 0 {
			smAnns[workload.AnnotationHydratedResetEpoch] = strconv.FormatUint(hydratedResetEpoch, 10)
		}
		newSM.SetAnnotations(smAnns)
	}
	if dm.WorkloadKind == workload.KindPod {
		if ap := strings.TrimSpace(dm.ActivePodName); ap != "" {
			status["activePod"] = ap
		}
		if apUID := strings.TrimSpace(string(dm.ActivePodUID)); apUID != "" {
			status["activePodUID"] = apUID
		}
	}
	if knownIDs := appendBoundedUniqueSnapshotIDs(nil, maxAuthorizedGCSnapshots, hydratedKnownSnapIDs...); len(knownIDs) > 0 {
		if encoded, mErr := json.Marshal(persistedGCAuthState{KnownIDs: knownIDs}); mErr == nil {
			smAnns := newSM.GetAnnotations()
			if smAnns == nil {
				smAnns = make(map[string]string, 1)
			}
			smAnns[annAuthorizedGC] = string(encoded)
			newSM.SetAnnotations(smAnns)
		}
	}
	status["crossCluster"] = dm.CrossCluster || hasCrossClusterMetadata(dm.Labels, dm.Annotations)
	return newSM, status, hydratedSnap, cleanup, nil
}

// snapshotRef identifies a snapshot and the bucket recorded for it.
type snapshotRef struct {
	id, bucket string
}

const deploymentHydrationRSWaitWindow = 30 * time.Second

func chainHydrationCleanup(a, b hydrationCleanup) hydrationCleanup {
	if a == nil {
		return b
	}
	if b == nil {
		return a
	}
	return func(ctx context.Context, cr *unstructured.Unstructured, pod *corev1.Pod) {
		a(ctx, cr, pod)
		b(ctx, cr, pod)
	}
}

func matchesLegacyFailedOwnerOrPrebuilt(ws *gcsstore.WorkloadState, dm desiredMigration) bool {
	if ws == nil {
		return false
	}
	if wsOwner := strings.TrimSpace(ws.OwnerUID); wsOwner != "" && dm.OwnerUID != "" && wsOwner == string(dm.OwnerUID) {
		return true
	}
	if wsPB := strings.TrimSpace(ws.PrebuiltWorkloadName); wsPB != "" && strings.TrimSpace(dm.PrebuiltWorkloadName) != "" && wsPB == strings.TrimSpace(dm.PrebuiltWorkloadName) {
		return true
	}
	return false
}

func isLegacySignedV1FailedHalt(ws *gcsstore.WorkloadState, dm desiredMigration) bool {
	if ws == nil || ws.Ext != nil || !ws.V1Verified {
		return false
	}
	if !strings.EqualFold(strings.TrimSpace(ws.Phase), "Failed") {
		return false
	}
	if workload.NormalizeFallbackPolicy(ws.FallbackPolicy) != workload.FallbackFail ||
		workload.NormalizeFallbackPolicy(dm.FallbackPolicy) != workload.FallbackFail {
		return false
	}
	return matchesLegacyFailedOwnerOrPrebuilt(ws, dm)
}

func isSignedEmptySnapshotFailedHalt(ws *gcsstore.WorkloadState, dm desiredMigration) bool {
	if ws == nil || strings.TrimSpace(ws.LastSnapshotID) != "" {
		return false
	}
	if ws.Ext == nil {
		return isLegacySignedV1FailedHalt(ws, dm)
	}
	if !ws.V2Verified {
		return false
	}
	if !strings.EqualFold(strings.TrimSpace(ws.Phase), "Failed") {
		return false
	}
	if workload.NormalizeFallbackPolicy(ws.FallbackPolicy) != workload.FallbackFail ||
		workload.NormalizeFallbackPolicy(dm.FallbackPolicy) != workload.FallbackFail {
		return false
	}
	return matchesLegacyFailedOwnerOrPrebuilt(ws, dm)
}

func evaluateHydratedSnapshotSlot(ws *gcsstore.WorkloadState, dm desiredMigration, snapID, matchedBucket, recordedBucket string) (gcsstore.WorkloadStateSlot, bool, string) {
	if ws == nil {
		return gcsstore.WorkloadStateSlot{}, false, ""
	}
	if ws.Ext == nil {
		if isLegacySignedV1FailedHalt(ws, dm) {
			return gcsstore.WorkloadStateSlot{SnapshotID: snapID, Bucket: matchedBucket, Exhausted: true, Reason: "legacy-v1-failed"}, true, "legacy-v1-failed"
		}
		return gcsstore.WorkloadStateSlot{}, false, ""
	}
	if !ws.V2Verified {
		return gcsstore.WorkloadStateSlot{}, false, ""
	}
	slot, found := ws.Ext.FindSlot(snapID, matchedBucket)
	if !found && strings.TrimSpace(recordedBucket) == "" && strings.TrimSpace(matchedBucket) != "" {
		slot, found = ws.Ext.FindSlot(snapID, "")
	}
	if !found {
		return gcsstore.WorkloadStateSlot{}, false, ""
	}
	if slot.Exhausted {
		return slot, true, cmp.Or(strings.TrimSpace(slot.Reason), "exhausted")
	}
	if slot.Attempts >= gcsstore.MaxGlobalRestoreAttemptsPerSnapshot {
		return slot, true, cmp.Or(strings.TrimSpace(slot.Reason), "global-attempts-exhausted")
	}
	return slot, false, ""
}

func validateDeploymentHydrationState(ws *gcsstore.WorkloadState, dm desiredMigration) string {
	if dm.DeploymentReplicas == nil || *dm.DeploymentReplicas != 1 {
		return "Deployment spec.replicas is not 1"
	}
	if ws == nil || !ws.V2Verified || ws.Ext == nil || ws.Ext.V != gcsstore.WorkloadStateExtVersion || strings.TrimSpace(ws.HMACV2) == "" {
		return "missing verified WorkloadState v2 hmacV2 signature"
	}
	wsPhase := strings.TrimSpace(ws.Phase)
	if wsPhase != "Suspended" && wsPhase != "Migrating" {
		return fmt.Sprintf("source phase %q is not Suspended or Migrating", wsPhase)
	}
	wsTH2 := strings.TrimSpace(ws.Ext.TemplateHashV2)
	if !workload.IsValidTemplateHashV2(wsTH2) {
		return "source WorkloadState lacks a valid templateHashV2"
	}
	dstHash := strings.TrimSpace(dm.TemplateHash)
	dstTH2 := strings.TrimSpace(dm.TemplateHashV2)
	if dstHash == "" || !workload.IsValidTemplateHashV2(dstTH2) {
		return "destination ReplicaSet pod-template-hash or templateHashV2 is unavailable"
	}
	if wsTH2 != dstTH2 {
		return fmt.Sprintf("templateHashV2 mismatch (source=%s destination=%s)", wsTH2, dstTH2)
	}
	return ""
}

func (c *Controller) resolveLiveDeploymentReplicaSetTemplateHash(ctx context.Context, dm desiredMigration) (string, string, error) {
	if c == nil || dm.Namespace == "" || dm.WorkloadName == "" {
		return "", "", nil
	}
	kubeClient := c.webhookKubeClient()
	if kubeClient == nil {
		kubeClient = c.clientset
	}
	if kubeClient == nil {
		return "", "", nil
	}
	c.informersMu.RLock()
	rsLister := c.rsLister
	c.informersMu.RUnlock()
	if rsLister == nil || !c.listersReady() {
		return "", "", nil
	}
	rsList, err := rsLister.ReplicaSets(dm.Namespace).List(labels.Everything())
	if err != nil {
		return "", "", err
	}
	var best *appsv1.ReplicaSet
	var bestRev int64 = -1
	for _, rs := range rsList {
		if rs == nil || rs.DeletionTimestamp != nil {
			continue
		}
		depRef, hasDep := findControllerOwnerRefInSlice(rs.OwnerReferences, workload.KindDeployment)
		if !hasDep || depRef.Name != dm.WorkloadName || (dm.OwnerUID != "" && depRef.UID != "" && depRef.UID != dm.OwnerUID) {
			continue
		}
		reps := int32(1)
		if rs.Spec.Replicas != nil {
			reps = *rs.Spec.Replicas
		}
		if reps != 1 {
			continue
		}
		rev, _ := strconv.ParseInt(strings.TrimSpace(rs.Annotations["deployment.kubernetes.io/revision"]), 10, 64)
		if best == nil || rev > bestRev {
			best = rs
			bestRev = rev
		}
	}
	if best == nil {
		return "", "", nil
	}
	// Always read the live unslimmed ReplicaSet because slimReplicaSetForCache strips PodSpec fields.
	liveRS, err := kubeClient.AppsV1().ReplicaSets(dm.Namespace).Get(ctx, best.Name, metav1.GetOptions{})
	if err != nil {
		if apierrors.IsNotFound(err) {
			return "", "", nil
		}
		return "", "", err
	}
	if liveRS == nil || liveRS.DeletionTimestamp != nil {
		return "", "", nil
	}
	if best.UID != "" && liveRS.UID != "" && liveRS.UID != best.UID {
		return "", "", nil
	}
	liveDepRef, hasLiveDep := findControllerOwnerRefInSlice(liveRS.OwnerReferences, workload.KindDeployment)
	if !hasLiveDep || liveDepRef.Name != dm.WorkloadName || (dm.OwnerUID != "" && liveDepRef.UID != "" && liveDepRef.UID != dm.OwnerUID) {
		return "", "", nil
	}
	liveReps := int32(1)
	if liveRS.Spec.Replicas != nil {
		liveReps = *liveRS.Spec.Replicas
	}
	if liveReps != 1 {
		return "", "", nil
	}
	rsHash := strings.TrimSpace(liveRS.Labels[workload.LabelPodTemplateHash])
	if rsHash == "" {
		return "", "", nil
	}
	th2, err := workload.ComputeTemplateHashV2(&liveRS.Spec.Template)
	if err != nil {
		return "", "", err
	}
	return rsHash, th2, nil
}

func (c *Controller) hydrationWarningCleanup(dm desiredMigration, reason, msg string) hydrationCleanup {
	return func(ctx context.Context, cr *unstructured.Unstructured, pod *corev1.Pod) {
		if !c.canEmitEvents() {
			return
		}
		var refs []events.ObjectRef
		if cr != nil {
			refs = append(refs, events.RefFromUnstructured(cr, "hibernaut.gke.io/v1alpha1", "Hibernaut"))
		}
		if dm.WorkloadName != "" && dm.WorkloadKind != "" && dm.WorkloadKind != workload.KindPod {
			ownerKind := cmp.Or(dm.OwnerKind, dm.WorkloadKind)
			ownerName := cmp.Or(dm.OwnerName, dm.WorkloadName)
			refs = append(refs, events.ObjectRef{
				APIVersion: cmp.Or(dm.OwnerAPIVer, defaultOwnerAPIVersionForKind(ownerKind)),
				Kind:       ownerKind,
				Namespace:  dm.Namespace,
				Name:       ownerName,
				UID:        dm.OwnerUID,
			})
		}
		if pod != nil && pod.Name != "" {
			refs = append(refs, events.RefFromPod(pod))
		}
		evCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), 3*time.Second)
		defer cancel()
		c.emitEvent(evCtx, corev1.EventTypeWarning, reason, msg, refs...)
	}
}

func (c *Controller) exhaustedFailHaltCleanup(dm desiredMigration, msg string) hydrationCleanup {
	return func(ctx context.Context, cr *unstructured.Unstructured, pod *corev1.Pod) {
		haltCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), 5*time.Second)
		defer cancel()
		_, _ = c.deactivateKueueWorkloadForMigration(haltCtx, dm)
		var refs []events.ObjectRef
		if cr != nil {
			refs = append(refs, events.RefFromUnstructured(cr, "hibernaut.gke.io/v1alpha1", "Hibernaut"))
		}
		if dm.WorkloadName != "" && dm.WorkloadKind != "" && dm.WorkloadKind != workload.KindPod {
			ownerKind := cmp.Or(dm.OwnerKind, dm.WorkloadKind)
			ownerName := cmp.Or(dm.OwnerName, dm.WorkloadName)
			refs = append(refs, events.ObjectRef{
				APIVersion: cmp.Or(dm.OwnerAPIVer, defaultOwnerAPIVersionForKind(ownerKind)),
				Kind:       ownerKind,
				Namespace:  dm.Namespace,
				Name:       ownerName,
				UID:        dm.OwnerUID,
			})
		}
		if pod != nil && pod.Name != "" {
			refs = append(refs, events.RefFromPod(pod))
		}
		c.emitFallbackFailHaltedOnce(haltCtx, dm.Namespace+"/"+dm.Name, msg, refs...)
	}
}

// expiredSnapshotCleanup returns the hydrationCleanup for a maxSnapshotAge expiry found
// during hydration: it persists ws without excludedIDs (so the expired snapshots are never
// written back), enqueues async deletion of the expired snapshots, and emits a Warning
// SnapshotExpired event with msg. The WorkloadState write is skipped when ctx is already
// done and is bounded by danglingStateClearTimeout, or webhookExpiryStateSaveTimeout on the
// webhook Pod admission path (pod != nil).
func (c *Controller) expiredSnapshotCleanup(gcs *gcsstore.Client, ns string, ws gcsstore.WorkloadState, msg string, excludedIDs []string, expired []snapshotRef) hydrationCleanup {
	return func(ctx context.Context, cr *unstructured.Unstructured, pod *corev1.Pod) {
		if ctx.Err() == nil {
			saveTimeout := danglingStateClearTimeout
			if pod != nil {
				saveTimeout = min(saveTimeout, webhookExpiryStateSaveTimeout)
			}
			saveCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), saveTimeout)
			_ = gcs.SaveWorkloadStateExcludingSnapshots(saveCtx, ws, excludedIDs...)
			cancel()
		}
		for _, snap := range expired {
			c.enqueueAsyncSnapshotDelete(ctx, ns, snap.id, snap.bucket)
		}
		if !c.canEmitEvents() {
			return
		}
		var refs []events.ObjectRef
		if cr != nil {
			refs = append(refs, events.RefFromUnstructured(cr, "hibernaut.gke.io/v1alpha1", "Hibernaut"))
		}
		if pod != nil && pod.Name != "" {
			refs = append(refs, events.RefFromPod(pod))
		}
		if len(refs) > 0 {
			c.emitEvent(ctx, corev1.EventTypeWarning, events.ReasonSnapshotExpired, msg, refs...)
		}
	}
}

// snapshotDefinitivelyMissing reports whether snapshot snapID definitively no longer exists:
// its gcs-index.json returned HTTP 404 in bucket (already allowlist-filtered; empty means
// unknown) for the recorded containerName in namespace ns. Any other outcome, including a
// present but unverifiable index, a transient or permission error, or an unrecorded bucket
// or container, is not definitive.
func (c *Controller) snapshotDefinitivelyMissing(ctx context.Context, gcs *gcsstore.Client, ns, bucket, snapID, containerName string) bool {
	bucket, snapID, containerName = strings.TrimSpace(bucket), strings.TrimSpace(snapID), strings.TrimSpace(containerName)
	if gcs == nil || bucket == "" || snapID == "" || containerName == "" {
		return false
	}
	missing, err := gcs.WithBucket(bucket).WithNamespace(ns).SnapshotCommitIndexMissing(ctx, snapID, containerName)
	return err == nil && missing
}

// sameWorkloadStateSnapshots reports whether a and b reference the same snapshots at the same
// recorded locations.
func sameWorkloadStateSnapshots(a, b *gcsstore.WorkloadState) bool {
	return a != nil && b != nil &&
		strings.TrimSpace(a.LastSnapshotID) == strings.TrimSpace(b.LastSnapshotID) &&
		strings.TrimSpace(a.SnapshotBucket) == strings.TrimSpace(b.SnapshotBucket) &&
		strings.TrimSpace(a.PreviousSnapshotID) == strings.TrimSpace(b.PreviousSnapshotID) &&
		strings.TrimSpace(a.PreviousSnapshotBucket) == strings.TrimSpace(b.PreviousSnapshotBucket) &&
		strings.TrimSpace(a.ContainerName) == strings.TrimSpace(b.ContainerName) &&
		strings.TrimSpace(a.Namespace) == strings.TrimSpace(b.Namespace)
}

// clearDanglingWorkloadState deletes the GCS WorkloadState stored under key only when every
// snapshot it references definitively no longer exists: the
// gcs-index.json of lastSnapshotID (and of previousSnapshotID, when set) returned HTTP 404 in
// its recorded, allowlisted bucket (snapBkt and prevBkt, empty when unrecorded or not
// allowlisted) for the recorded ws.ContainerName. HMAC keyId or signature mismatches,
// RequireSignedManifests mismatches, corrupt JSON, failed validation, cross-namespace
// indexes, missing manifest or pstree, transient errors, and an empty ws.ContainerName never
// clear anything; the caller then only skips the warm restore in memory. The delete is
// generation-matched: the state is re-read with its GCS generation, must still reference the
// same snapshots, and is deleted with ifGenerationMatch, so a concurrent rewrite (HTTP 412)
// is kept. If the delete is skipped, SaveWorkloadState never carries a definitively missing
// lastSnapshotID into a newer run's state either.
func (c *Controller) clearDanglingWorkloadState(ctx context.Context, gcs *gcsstore.Client, dm desiredMigration, key string, ws *gcsstore.WorkloadState, snapBkt, prevBkt string) {
	if c == nil || gcs == nil || ws == nil {
		return
	}
	container := strings.TrimSpace(ws.ContainerName)
	if container == "" {
		return
	}
	if !c.snapshotDefinitivelyMissing(ctx, gcs, dm.Namespace, snapBkt, ws.LastSnapshotID, container) {
		return
	}
	if prevID := strings.TrimSpace(ws.PreviousSnapshotID); prevID != "" && prevID != strings.TrimSpace(ws.LastSnapshotID) {
		if !c.snapshotDefinitivelyMissing(ctx, gcs, dm.Namespace, prevBkt, prevID, container) {
			return
		}
	}
	latest, generation, err := gcs.LoadWorkloadStateWithGeneration(ctx, key)
	if err != nil || latest == nil || generation == "" || !sameWorkloadStateSnapshots(latest, ws) {
		return
	}
	if dErr := gcs.DeleteWorkloadStateIfGenerationMatch(ctx, key, generation); dErr != nil {
		if errors.Is(dErr, gcsstore.ErrPreconditionFailed) {
			c.log.Info("Keeping GCS WorkloadState that was rewritten while hydration verified its snapshots are gone",
				"hibernaut", dm.Name, "namespace", dm.Namespace, "logicalKey", key, "snapshotID", ws.LastSnapshotID)
			return
		}
		c.log.Error(dErr, "Failed to clear dangling GCS WorkloadState",
			"hibernaut", dm.Name, "namespace", dm.Namespace, "logicalKey", key, "snapshotID", ws.LastSnapshotID)
		return
	}
	c.log.Info("Cleared dangling GCS WorkloadState whose snapshots definitively no longer exist (HTTP 404); starting cleanly from step 0",
		"hibernaut", dm.Name,
		"namespace", dm.Namespace,
		"logicalKey", key,
		"snapshotID", ws.LastSnapshotID,
		"previousSnapshotID", ws.PreviousSnapshotID,
		"generation", generation,
	)
}

func (c *Controller) effectiveReconcileHydrationPassBudget() time.Duration {
	if c != nil && c.reconcileHydrationPassBudget > 0 {
		return c.reconcileHydrationPassBudget
	}
	if c != nil && c.reconcileHydrationPassBudget < 0 {
		return 0
	}
	if raw := strings.TrimSpace(os.Getenv("HIBERNAUT_RECONCILE_HYDRATION_PASS_BUDGET")); raw != "" {
		if d, err := time.ParseDuration(raw); err == nil && d > 0 {
			return d
		}
	}
	return maxReconcileHydrationPassBudget
}

func (c *Controller) ensureOrCreateHibernaut(ctx context.Context, dm desiredMigration) (*unstructured.Unstructured, error) {
	return c.ensureOrCreateHibernautWithHydrationTimeout(ctx, dm, reconcileHydrationTimeout)
}

func (c *Controller) ensureOrCreateHibernautWithPassBudget(
	ctx context.Context,
	dm desiredMigration,
	passBudget time.Duration,
	passSpent *time.Duration,
) (*unstructured.Unstructured, error) {
	migKey := dm.Namespace + "/" + dm.Name
	if u, authoritative := c.getCachedHibernautReadOnly(dm.Namespace, dm.Name); authoritative && u != nil && u.GetDeletionTimestamp() == nil {
		c.clearHydrationBackoff(migKey)
		return u, nil
	}
	dynClient := c.dynClient
	if dynClient == nil {
		dynClient = c.webhookDynClient
	}
	if dynClient == nil {
		return nil, fmt.Errorf("missing dynamic client")
	}
	if sm, err := dynClient.Resource(hibernautGVR).Namespace(dm.Namespace).Get(ctx, dm.Name, metav1.GetOptions{}); err == nil {
		c.clearHydrationBackoff(migKey)
		return sm, nil
	} else if !apierrors.IsNotFound(err) {
		return nil, err
	}
	needsGCSHydration := c.currentGCSClient() != nil && dm.LogicalKey != "" && !dm.Completed
	if needsGCSHydration && passBudget > 0 && passSpent != nil && (passBudget-*passSpent) < minReconcileHydrationAttemptBudget {
		if c.allowRateLimitedWarning("hydration-pass-budget:"+migKey, 30*time.Second) {
			c.log.Info("Deferring CR-less workload GCS hydration to next reconcile pass after reaching per-pass hydration wall-clock budget",
				"hibernaut", dm.Name, "namespace", dm.Namespace, "spent", passSpent.Round(time.Millisecond).String(), "budget", passBudget.String())
		}
		c.triggerReconcile()
		return nil, nil
	}
	timeout := reconcileHydrationTimeout
	budgetClamped := false
	if needsGCSHydration && passBudget > 0 && passSpent != nil {
		rem := passBudget - *passSpent
		if rem > 0 && rem < timeout {
			timeout = rem
			budgetClamped = true
		}
	}
	wallStart := time.Now()
	clockStart := c.now()
	sm, err := c.ensureOrCreateHibernautWithClientAndTimeout(ctx, dynClient, dm, nil, timeout)
	if needsGCSHydration && passSpent != nil {
		elapsed := time.Since(wallStart)
		if clockDelta := c.now().Sub(clockStart); clockDelta > elapsed {
			elapsed = clockDelta
		}
		if elapsed > 0 {
			*passSpent += elapsed
		}
		if err != nil && budgetClamped && errors.Is(err, context.DeadlineExceeded) && *passSpent < passBudget {
			*passSpent = passBudget
		}
	}
	return sm, err
}

func (c *Controller) ensureOrCreateHibernautWithHydrationTimeout(ctx context.Context, dm desiredMigration, hydrationTimeout time.Duration) (*unstructured.Unstructured, error) {
	return c.ensureOrCreateHibernautWithClientAndTimeout(ctx, c.dynClient, dm, nil, hydrationTimeout)
}

func removeGCFinalizerOnly(finalizers []string) ([]string, bool) {
	if len(finalizers) == 0 {
		return nil, false
	}
	remaining := make([]string, 0, len(finalizers))
	hadGC := false
	for _, f := range finalizers {
		if f == gcFinalizer {
			hadGC = true
			continue
		}
		remaining = append(remaining, f)
	}
	return remaining, hadGC
}

func (c *Controller) ensureOrCreateHibernautWithClientAndTimeout(
	ctx context.Context,
	dynClient dynamic.Interface,
	dm desiredMigration,
	pod *corev1.Pod,
	hydrationTimeout time.Duration,
) (*unstructured.Unstructured, error) {
	return c.createHibernautWithClientAndTimeout(ctx, dynClient, dm, pod, hydrationTimeout, false, false)
}

type cpuOnlyAdmissionBypassError struct {
	reason string
}

func (e *cpuOnlyAdmissionBypassError) Error() string {
	return e.reason
}

// checkZeroGPUNewCRGate enforces the hydration-preserving creation gate for brand-new
// 0-GPU Hibernaut CRs (A2): static bypasses (including a fetched, non-nil ineligible
// ComputeClass) always return *cpuOnlyAdmissionBypassError; dynamic cache misses or
// transient nil ComputeClass lookups skip CR creation ONLY when the hydrated status
// carries no lastSnapshotID and no inProgressSnapshotID, preserving committed GCS
// checkpoints (for example MultiKueue continuations or CR-loss recovery during a
// scale-to-zero window).
func (c *Controller) checkZeroGPUNewCRGate(ctx context.Context, dm desiredMigration, pod *corev1.Pod, status map[string]interface{}) error {
	templatePod := pod
	if templatePod == nil {
		templatePod = dm.TemplatePod
	}
	if templatePod == nil || len(templatePod.Spec.Containers) == 0 || workload.PodRequestsGPUs(templatePod) {
		return nil
	}
	allowed, _, isStaticBypass, _, bypassReason := c.evaluateCPUOnlyPodAdmissionDetailed(ctx, templatePod)
	if allowed {
		return nil
	}
	if isStaticBypass {
		return &cpuOnlyAdmissionBypassError{reason: bypassReason}
	}
	if dm.SkipZeroGPUDynamicGate {
		return nil
	}
	lastSnap, _ := status["lastSnapshotID"].(string)
	inProgSnap, _ := status["inProgressSnapshotID"].(string)
	if strings.TrimSpace(lastSnap) != "" || strings.TrimSpace(inProgSnap) != "" {
		return nil
	}
	return &cpuOnlyAdmissionBypassError{reason: bypassReason}
}

func (c *Controller) createHibernautWithClientAndTimeout(
	ctx context.Context,
	dynClient dynamic.Interface,
	dm desiredMigration,
	pod *corev1.Pod,
	hydrationTimeout time.Duration,
	skipStateHydration bool,
	bypassCache bool,
) (*unstructured.Unstructured, error) {
	migKey := dm.Namespace + "/" + dm.Name
	if pod == nil && !bypassCache {
		if u, authoritative := c.getCachedHibernautReadOnly(dm.Namespace, dm.Name); authoritative && u != nil && u.GetDeletionTimestamp() == nil {
			c.clearHydrationBackoff(migKey)
			c.clearDeployRSWait(migKey)
			return u, nil
		}
	}
	if dynClient == nil {
		dynClient = c.dynClient
	}
	if dynClient == nil {
		dynClient = c.webhookDynClient
	}
	if dynClient == nil {
		return nil, fmt.Errorf("missing dynamic client")
	}
	sm, err := dynClient.Resource(hibernautGVR).Namespace(dm.Namespace).Get(ctx, dm.Name, metav1.GetOptions{})
	if err == nil {
		c.clearHydrationBackoff(migKey)
		c.clearDeployRSWait(migKey)
		return sm, nil
	}
	if !apierrors.IsNotFound(err) {
		return nil, err
	}

	if pod == nil && !skipStateHydration {
		if inBackoff, waitRem := c.shouldBackoffReconcileHydration(migKey, dm.OwnerUID, c.now()); inBackoff {
			return nil, fmt.Errorf("skipping WorkloadState hydration for %s during negative backoff (%s remaining)", migKey, waitRem.Round(time.Millisecond))
		}
		if dm.WorkloadKind == workload.KindDeployment && dm.DeploymentReplicas != nil && *dm.DeploymentReplicas != 1 {
			c.clearDeployRSWait(migKey)
		}
		if dm.WorkloadKind == workload.KindDeployment &&
			(dm.CrossCluster || hasCrossClusterMetadata(dm.Labels, dm.Annotations)) &&
			dm.DeploymentReplicas != nil && *dm.DeploymentReplicas == 1 &&
			c.currentGCSClient() != nil &&
			(strings.TrimSpace(dm.TemplateHash) == "" || strings.TrimSpace(dm.TemplateHashV2) == "") {
			rsHash, rsTH2, rsErr := c.resolveLiveDeploymentReplicaSetTemplateHash(ctx, dm)
			if rsErr == nil && rsHash != "" && rsTH2 != "" {
				dm.TemplateHash = rsHash
				dm.TemplateHashV2 = rsTH2
				c.clearDeployRSWait(migKey)
			} else if c.withinDeploymentRSWaitWindow(migKey, dm.OwnerUID, c.now()) {
				return nil, fmt.Errorf("deferring cross-cluster Deployment %s hydration until destination ReplicaSet is ready", migKey)
			}
		}
	}

	hydCtx := ctx
	var cancel context.CancelFunc
	if hydrationTimeout > 0 {
		hydCtx, cancel = context.WithTimeout(ctx, hydrationTimeout)
	}
	// Skip synchronous dangling-state write-backs on the tight 5s webhook Pod admission path
	// (pod != nil); reconcile and SaveWorkloadState's no-resurrection rule handle cleanup.
	// maxSnapshotAge expiry cleanup runs below, only after CR Create + UpdateStatus succeed.
	newSM, status, hydratedSnap, expiryCleanup, hydErr := c.buildHydratedHibernautDeferringCleanup(hydCtx, dm, skipStateHydration, pod == nil)
	if cancel != nil {
		cancel()
	}
	if hydErr != nil {
		if pod == nil {
			c.recordReconcileHydrationBackoff(migKey, dm.OwnerUID, c.now())
		}
		c.recordHydrationFailure(ctx, dm, pod, false, hydErr)
		return nil, hydErr
	}
	if bypassErr := c.checkZeroGPUNewCRGate(ctx, dm, pod, status); bypassErr != nil {
		if pod == nil {
			c.recordReconcileHydrationBackoff(migKey, dm.OwnerUID, c.now())
		}
		return nil, bypassErr
	}
	c.clearHydrationBackoff(migKey)
	c.clearDeployRSWait(migKey)

	created, createErr := dynClient.Resource(hibernautGVR).Namespace(dm.Namespace).Create(ctx, newSM, metav1.CreateOptions{})
	if createErr != nil {
		if apierrors.IsAlreadyExists(createErr) {
			return dynClient.Resource(hibernautGVR).Namespace(dm.Namespace).Get(ctx, dm.Name, metav1.GetOptions{})
		}
		return nil, createErr
	}
	if !dm.Completed && dm.WorkloadKind == workload.KindPod {
		ownerUID := dm.OwnerUID
		if ownerUID == dm.ActivePodUID {
			ownerUID = ""
		}
		c.forgetKindPodCompletion(dm.Namespace, dm.Name, ownerUID)
	}

	statusCtx, statusCancel := context.WithTimeout(context.WithoutCancel(ctx), 5*time.Second)
	defer statusCancel()

	candidate := created.DeepCopy()
	var uErr error
	statusPersisted := false
	backoff := 40 * time.Millisecond
	for attempt := 0; attempt < 6; attempt++ {
		if attempt > 0 {
			timer := time.NewTimer(backoff)
			select {
			case <-statusCtx.Done():
				timer.Stop()
			case <-timer.C:
			}
			if statusCtx.Err() != nil {
				break
			}
			if backoff < 320*time.Millisecond {
				backoff *= 2
			}
			latest, gErr := dynClient.Resource(hibernautGVR).Namespace(dm.Namespace).Get(statusCtx, dm.Name, metav1.GetOptions{})
			if gErr == nil && latest != nil {
				existingPhase, _, _ := unstructured.NestedString(latest.Object, "status", "phase")
				if strings.TrimSpace(existingPhase) != "" {
					created = latest
					statusPersisted = true
					uErr = nil
					break
				}
				candidate = latest.DeepCopy()
			} else if apierrors.IsNotFound(gErr) {
				uErr = gErr
				break
			}
		}
		statusCopy := make(map[string]interface{}, len(status))
		for k, v := range status {
			statusCopy[k] = v
		}
		_ = unstructured.SetNestedMap(candidate.Object, statusCopy, "status")
		updated, updErr := dynClient.Resource(hibernautGVR).Namespace(dm.Namespace).UpdateStatus(statusCtx, candidate, metav1.UpdateOptions{})
		if updErr == nil {
			c.detectAndWarnStaleCRDSchema(statusCtx, dm.Namespace, dm.Name, statusCopy, updated)
			created = updated
			statusPersisted = true
			uErr = nil
			break
		}
		uErr = updErr
		if apierrors.IsNotFound(updErr) {
			break
		}
		if apierrors.IsConflict(updErr) {
			backoff = 10 * time.Millisecond
		}
		if statusCtx.Err() != nil {
			break
		}
	}

	if !statusPersisted {
		cleanCtx, cleanCancel := context.WithTimeout(context.WithoutCancel(ctx), 5*time.Second)
		defer cleanCancel()
		if latest, gErr := dynClient.Resource(hibernautGVR).Namespace(dm.Namespace).Get(cleanCtx, dm.Name, metav1.GetOptions{}); gErr == nil && latest != nil {
			existingPhase, _, _ := unstructured.NestedString(latest.Object, "status", "phase")
			if strings.TrimSpace(existingPhase) != "" {
				created = latest
				statusPersisted = true
			} else {
				uid := latest.GetUID()
				if uid == "" {
					uid = created.GetUID()
				}
				if remaining, hadGC := removeGCFinalizerOnly(latest.GetFinalizers()); hadGC {
					cleanCopy := latest.DeepCopy()
					cleanCopy.SetFinalizers(remaining)
					_, _ = dynClient.Resource(hibernautGVR).Namespace(dm.Namespace).Update(cleanCtx, cleanCopy, metav1.UpdateOptions{})
				}
				delOpts := metav1.DeleteOptions{}
				if uid != "" {
					delOpts.Preconditions = &metav1.Preconditions{UID: &uid}
				}
				_ = dynClient.Resource(hibernautGVR).Namespace(dm.Namespace).Delete(cleanCtx, dm.Name, delOpts)
			}
		} else if gErr != nil && !apierrors.IsNotFound(gErr) {
			uid := created.GetUID()
			if remaining, hadGC := removeGCFinalizerOnly(created.GetFinalizers()); hadGC {
				cleanCopy := created.DeepCopy()
				cleanCopy.SetFinalizers(remaining)
				_, _ = dynClient.Resource(hibernautGVR).Namespace(dm.Namespace).Update(cleanCtx, cleanCopy, metav1.UpdateOptions{})
			}
			delOpts := metav1.DeleteOptions{}
			if uid != "" {
				delOpts.Preconditions = &metav1.Preconditions{UID: &uid}
			}
			_ = dynClient.Resource(hibernautGVR).Namespace(dm.Namespace).Delete(cleanCtx, dm.Name, delOpts)
		}
		if !statusPersisted {
			persistErr := fmt.Errorf("persist hydrated Hibernaut status for %s/%s: %w", dm.Namespace, dm.Name, uErr)
			c.recordHydrationFailure(ctx, dm, pod, false, persistErr)
			return nil, persistErr
		}
	}
	if expiryCleanup != nil {
		expiryCleanup(ctx, created, pod)
	}
	c.log.Info("Created companion Hibernaut CR",
		"name", dm.Name,
		"namespace", dm.Namespace,
		"workloadKind", dm.WorkloadKind,
		"workloadName", dm.WorkloadName,
		"hydratedSnapshotID", hydratedSnap,
	)
	return created, nil
}
