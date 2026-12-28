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
	"maps"
	"slices"
	"strings"
	"time"

	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/types"

	"github.com/gke-labs/hibernaut/pkg/events"
	"github.com/gke-labs/hibernaut/pkg/workload"
)

func (c *Controller) reconcileWorkloads(ctx context.Context) {
	defer func(start time.Time) {
		observeReconcilePassDuration(time.Since(start))
	}(time.Now())
	c.uncordonRecoveredNodes(ctx)
	c.reconcileCPUStartupTaints(ctx)
	desired, complete, err := c.collectDesiredMigrations(ctx)
	if err != nil || !complete {
		if err != nil {
			c.log.Error(err, "Skipping workload reconciliation and GC due to incomplete cluster resource listing")
		}
		c.releaseExpiredLocalQueueStockoutHolds(ctx)
		c.reconcileExpiredControllerRequeueAt(ctx)
		return
	}

	activeMigrations := make(map[string]bool, len(desired))
	nsMigrationPods := make(map[string][]*corev1.Pod)
	hydrationBudget := c.effectiveReconcileHydrationPassBudget()
	var passHydrationSpent time.Duration
	desiredKeys := make([]string, 0, len(desired))
	c.passDesiredKeys = make(map[string]bool, len(desired))
	for k := range desired {
		desiredKeys = append(desiredKeys, k)
		c.passDesiredKeys[k] = true
	}
	c.passGangStockoutChecks = make(map[string]string)
	c.passDrainedEmptySiblings = make(map[string]struct{})
	c.passGangStockoutInlineSyncs = 0
	defer func() {
		c.passDesiredKeys = nil
		c.passGangStockoutChecks = nil
		c.passDrainedEmptySiblings = nil
		c.passGangStockoutInlineSyncs = 0
	}()
	slices.Sort(desiredKeys)
	for _, key := range desiredKeys {
		dm := desired[key]
		if ctx.Err() != nil {
			return
		}
		activeMigrations[key] = true
		if dm.Completed {
			// Remember the observed completion before anything else so Hibernaut
			// GC never preserves this run for MultiKueue continuation once the parent is deleted.
			if dm.WorkloadKind == workload.KindPod {
				ownerUID := dm.OwnerUID
				if ownerUID == dm.ActivePodUID {
					ownerUID = ""
				}
				podTS := dm.PodCreatedAt
				if podTS.IsZero() {
					podTS = c.now()
				}
				if existingSM, gErr := c.getHibernautReadOnly(ctx, dm.Namespace, dm.Name); gErr == nil && existingSM != nil {
					if crCreated := existingSM.GetCreationTimestamp(); !crCreated.IsZero() {
						minTS := crCreated.Time.Truncate(time.Second)
						if podTS.Before(minTS) {
							podTS = minTS
						}
					}
				}
				c.rememberKindPodCompletion(dm.Namespace, dm.Name, ownerUID, podTS)
			} else {
				c.rememberCompletedWorkload(dm.WorkloadKind, dm.Namespace, dm.WorkloadName, dm.OwnerUID)
			}
		} else if dm.WorkloadKind == workload.KindPod {
			ownerUID := dm.OwnerUID
			if ownerUID == dm.ActivePodUID {
				ownerUID = ""
			}
			c.forgetKindPodCompletion(dm.Namespace, dm.Name, ownerUID)
		}
		sm, err := c.ensureOrCreateHibernautWithPassBudget(ctx, dm, hydrationBudget, &passHydrationSpent)
		if err != nil {
			var cpuBypassErr *cpuOnlyAdmissionBypassError
			if errors.As(err, &cpuBypassErr) {
				c.emitUnsupportedPodSpecWorkloadWarningOnce(ctx, workload.EventReasonCPUOnlyUnsupported,
					fmt.Sprintf("%s/%s/%s", dm.Namespace, dm.WorkloadKind, dm.WorkloadName),
					cpuBypassErr.reason,
					events.ObjectRef{
						APIVersion: dm.OwnerAPIVer,
						Kind:       dm.WorkloadKind,
						Namespace:  dm.Namespace,
						Name:       dm.WorkloadName,
						UID:        dm.OwnerUID,
					})
			}
			continue
		}
		if sm == nil {
			continue
		}
		if sm.GetDeletionTimestamp() != nil {
			continue
		}
		passUID := sm.GetUID()
		if !dm.Completed && dm.WorkloadKind == workload.KindPod {
			smPhaseNow, _, _ := unstructured.NestedString(sm.Object, "status", "phase")
			smCleanedNow, _, _ := unstructured.NestedBool(sm.Object, "status", "gcCleanedUp")
			if smPhaseNow == "Completed" || smCleanedNow {
				// Step 1: If Run 1 storage/WorkloadState GC has not completed yet, execute it FIRST
				// and fail closed (do not reset out of Completed) if GC fails.
				if !smCleanedNow {
					if gcs := c.currentGCSClient(); gcs != nil {
						gcLogicalKey, validKey := validatedCRLogicalKey(sm, dm.LogicalKey)
						if _, _, gcErr := c.garbageCollectHibernautStorage(ctx, gcs, sm.DeepCopy(), gcLogicalKey, validKey); gcErr != nil {
							if c.allowRateLimitedWarning("completed-reset-gc:"+dm.Namespace+"/"+dm.Name, time.Minute) {
								c.log.Error(gcErr, "Refusing to reset Completed KindPod Hibernaut for new run until prior storage/WorkloadState GC succeeds",
									"hibernaut", dm.Name, "namespace", dm.Namespace, "logicalKey", gcLogicalKey)
							}
							continue
						}
						c.clearFailedSnapshotProtectionForHibernaut(sm)
						c.clearGCRetryBackoff(gcRetryKey(sm))
					}
				}

				// Step 2: Clear Run 1 completion tombstones for BOTH old and new owner UIDs.
				if existingOwnerAnn := strings.TrimSpace(sm.GetAnnotations()[annOwnerUID]); existingOwnerAnn != "" {
					c.forgetKindPodCompletion(dm.Namespace, dm.Name, types.UID(existingOwnerAnn))
				}
				if _, _, prevOwnerUID := hibernautParentWorkload(sm); prevOwnerUID != "" {
					c.forgetKindPodCompletion(dm.Namespace, dm.Name, prevOwnerUID)
				}
				c.forgetKindPodCompletion(dm.Namespace, dm.Name, "")
				if dm.OwnerUID != "" && dm.OwnerUID != dm.ActivePodUID {
					c.forgetKindPodCompletion(dm.Namespace, dm.Name, dm.OwnerUID)
				}

				// Step 3: Check whether CRD-immutable spec fields or ownership changed for Run 2.
				// Because deploy/charts/gke-hibernaut/crds/hibernauts.yaml enforces CEL immutability
				// on spec.workloadKind, spec.workloadName, spec.jobName, spec.logicalKey, spec.storagePVC,
				// spec.specFingerprint (once set), spec.prebuiltWorkloadName (once set), and
				// spec.explicitWorkloadKey (once set), delete (preserving any external finalizers)
				// and recreate the CR cleanly when immutable fields or ownerReferences differ;
				// otherwise clean Run 1 metadata atomically BEFORE resetting status in place.
				curWLKind, _, _ := unstructured.NestedString(sm.Object, "spec", "workloadKind")
				curWLName, _, _ := unstructured.NestedString(sm.Object, "spec", "workloadName")
				curJobName, _, _ := unstructured.NestedString(sm.Object, "spec", "jobName")
				curFP, _, _ := unstructured.NestedString(sm.Object, "spec", "specFingerprint")
				curPrebuilt, _, _ := unstructured.NestedString(sm.Object, "spec", "prebuiltWorkloadName")
				curLogicalKey, _, _ := unstructured.NestedString(sm.Object, "spec", "logicalKey")
				curStoragePVC, _, _ := unstructured.NestedString(sm.Object, "spec", "storagePVC")
				curExplicit, hasCurExplicit, _ := unstructured.NestedBool(sm.Object, "spec", "explicitWorkloadKey")
				immutableSpecChanged := (curWLKind != "" && curWLKind != dm.WorkloadKind) ||
					len(sm.GetOwnerReferences()) > 0 ||
					(dm.WorkloadName != "" && curWLName != dm.WorkloadName) ||
					(dm.WorkloadName != "" && curJobName != dm.WorkloadName) ||
					(curFP != "" && curFP != dm.SpecFingerprint) ||
					(curPrebuilt != "" && curPrebuilt != dm.PrebuiltWorkloadName) ||
					(hasCurExplicit && curExplicit != dm.ExplicitWorkloadKey) ||
					(curLogicalKey != "" && dm.LogicalKey != "" && curLogicalKey != dm.LogicalKey) ||
					(curStoragePVC != "" && c.storageURI != "" && curStoragePVC != c.storageURI)
				if immutableSpecChanged {
					curSM := sm
					var finErr error
					var remainingFinals []string
					for fAttempt := 0; fAttempt < 3; fAttempt++ {
						remaining, hadGC := removeGCFinalizerOnly(curSM.GetFinalizers())
						remainingFinals = remaining
						if !hadGC {
							finErr = nil
							break
						}
						cleanCopy := curSM.DeepCopy()
						cleanCopy.SetFinalizers(remaining)
						updatedFin, uErr := c.dynClient.Resource(hibernautGVR).Namespace(dm.Namespace).Update(ctx, cleanCopy, metav1.UpdateOptions{})
						if uErr == nil {
							curSM = updatedFin
							finErr = nil
							break
						}
						if apierrors.IsNotFound(uErr) {
							curSM = nil
							remainingFinals = nil
							finErr = nil
							break
						}
						if apierrors.IsConflict(uErr) {
							latest, gErr := c.dynClient.Resource(hibernautGVR).Namespace(dm.Namespace).Get(ctx, dm.Name, metav1.GetOptions{})
							if gErr == nil && latest != nil && (sm.GetUID() == "" || latest.GetUID() == sm.GetUID()) {
								curSM = latest
								finErr = uErr
								continue
							}
						}
						finErr = uErr
						break
					}
					if finErr != nil {
						continue
					}
					// Request Delete even when external finalizers remain so real kube-apiserver
					// sets metadata.deletionTimestamp and wakes external finalizer controllers
					// instead of deadlocking forever; defer CR recreation until they finish.
					if curSM != nil && curSM.GetDeletionTimestamp() == nil {
						delOpts := metav1.DeleteOptions{}
						if smUID := curSM.GetUID(); smUID != "" {
							delOpts.Preconditions = &metav1.Preconditions{UID: &smUID}
						}
						if dErr := c.dynClient.Resource(hibernautGVR).Namespace(dm.Namespace).Delete(ctx, dm.Name, delOpts); dErr != nil && !apierrors.IsNotFound(dErr) {
							continue
						}
					}
					if len(remainingFinals) > 0 {
						if c.allowRateLimitedWarning("completed-reset-ext-fin:"+dm.Namespace+"/"+dm.Name, time.Minute) {
							c.log.Info("Requested deletion of Completed KindPod CR and deferring recreation until external finalizers complete",
								"hibernaut", dm.Name, "namespace", dm.Namespace, "finalizers", remainingFinals)
						}
						continue
					}
					c.pruneRateLimitedWarningsForHibernaut(dm.Namespace, dm.Name)
					recreatedSM, rErr := c.createHibernautWithClientAndTimeout(ctx, c.dynClient, dm, nil, 0, true, true)
					if rErr != nil || recreatedSM == nil {
						continue
					}
					sm = recreatedSM
					passUID = sm.GetUID()
				} else {
					// Clean Run 1 metadata/labels/annotations/spec via conflict-retried Update
					// BEFORE transitioning status out of Completed, failing closed if metadata
					// cleanup fails so Run 2 never runs with stale Run 1 GC/Kueue/owner state.
					wantOwnerUIDAnn := ""
					if dm.OwnerUID != "" && dm.OwnerUID != dm.ActivePodUID {
						wantOwnerUIDAnn = string(dm.OwnerUID)
					}
					curSM := sm
					var metaCleanErr error
					for mAttempt := 0; mAttempt < 3; mAttempt++ {
						if curSM == nil || curSM.GetDeletionTimestamp() != nil {
							metaCleanErr = fmt.Errorf("completed KindPod CR %s/%s is missing or deleting during metadata reset", dm.Namespace, dm.Name)
							break
						}
						smCopy := curSM.DeepCopy()
						changed := false
						if !slices.Contains(smCopy.GetFinalizers(), gcFinalizer) {
							smCopy.SetFinalizers(append(smCopy.GetFinalizers(), gcFinalizer))
							changed = true
						}
						normFB := workload.NormalizeFallbackPolicy(dm.FallbackPolicy)
						if dm.FallbackPolicy != "" {
							curFB, _, _ := unstructured.NestedString(smCopy.Object, "spec", "fallbackPolicy")
							if workload.NormalizeFallbackPolicy(curFB) != normFB {
								_ = unstructured.SetNestedField(smCopy.Object, normFB, "spec", "fallbackPolicy")
								changed = true
							}
						}
						if dm.PrebuiltWorkloadName != "" {
							curPB, _, _ := unstructured.NestedString(smCopy.Object, "spec", "prebuiltWorkloadName")
							if strings.TrimSpace(curPB) == "" {
								_ = unstructured.SetNestedField(smCopy.Object, dm.PrebuiltWorkloadName, "spec", "prebuiltWorkloadName")
								changed = true
							}
						}
						if _, hasExp, _ := unstructured.NestedBool(smCopy.Object, "spec", "explicitWorkloadKey"); !hasExp {
							_ = unstructured.SetNestedField(smCopy.Object, dm.ExplicitWorkloadKey, "spec", "explicitWorkloadKey")
							changed = true
						}
						if dm.SpecFingerprint != "" {
							curSpecFP, _, _ := unstructured.NestedString(smCopy.Object, "spec", "specFingerprint")
							if strings.TrimSpace(curSpecFP) == "" {
								_ = unstructured.SetNestedField(smCopy.Object, dm.SpecFingerprint, "spec", "specFingerprint")
								changed = true
							}
						}

						curLbls := smCopy.GetLabels()
						newLbls := make(map[string]string, len(curLbls)+len(dm.Labels))
						for k, v := range curLbls {
							if strings.HasPrefix(k, "hibernaut.gke.io/") || strings.HasPrefix(k, "kueue.x-k8s.io/") {
								if _, keep := dm.Labels[k]; !keep {
									continue
								}
							}
							newLbls[k] = v
						}
						for k, v := range dm.Labels {
							newLbls[k] = v
						}
						if !maps.Equal(curLbls, newLbls) {
							if len(newLbls) == 0 {
								smCopy.SetLabels(nil)
							} else {
								smCopy.SetLabels(newLbls)
							}
							changed = true
						}

						curAnns := smCopy.GetAnnotations()
						newAnns := make(map[string]string, len(curAnns)+len(dm.Annotations)+2)
						for k, v := range curAnns {
							if strings.HasPrefix(k, "hibernaut.gke.io/") || strings.HasPrefix(k, "kueue.x-k8s.io/") {
								if _, keep := dm.Annotations[k]; !keep {
									continue
								}
							}
							newAnns[k] = v
						}
						for k, v := range dm.Annotations {
							newAnns[k] = v
						}
						delete(newAnns, annAuthorizedGC)
						delete(newAnns, annRecordedGCSnapshots)
						delete(newAnns, annExpiredSnapshotID)
						if wantOwnerUIDAnn != "" {
							newAnns[annOwnerUID] = wantOwnerUIDAnn
						} else {
							delete(newAnns, annOwnerUID)
						}
						if dm.KueueEvicted {
							newAnns[workload.AnnotationKueuePreempted] = "true"
						} else if !dm.Suspended {
							delete(newAnns, workload.AnnotationKueuePreempted)
						}
						if !maps.Equal(curAnns, newAnns) {
							if len(newAnns) == 0 {
								smCopy.SetAnnotations(nil)
							} else {
								smCopy.SetAnnotations(newAnns)
							}
							changed = true
						}

						if !changed {
							metaCleanErr = nil
							break
						}
						updatedMeta, uErr := c.dynClient.Resource(hibernautGVR).Namespace(dm.Namespace).Update(ctx, smCopy, metav1.UpdateOptions{})
						if uErr == nil {
							curSM = updatedMeta
							metaCleanErr = nil
							break
						}
						if apierrors.IsConflict(uErr) {
							latest, gErr := c.dynClient.Resource(hibernautGVR).Namespace(dm.Namespace).Get(ctx, dm.Name, metav1.GetOptions{})
							if gErr == nil && latest != nil && (sm.GetUID() == "" || latest.GetUID() == sm.GetUID()) && latest.GetDeletionTimestamp() == nil {
								latestPhase, _, _ := unstructured.NestedString(latest.Object, "status", "phase")
								latestCleaned, _, _ := unstructured.NestedBool(latest.Object, "status", "gcCleanedUp")
								if (latestPhase == "Completed" || latestCleaned) && len(latest.GetOwnerReferences()) == 0 {
									curSM = latest
									metaCleanErr = uErr
									continue
								}
							}
						}
						metaCleanErr = uErr
						break
					}
					if metaCleanErr != nil || curSM == nil {
						if c.allowRateLimitedWarning("completed-reset-meta:"+dm.Namespace+"/"+dm.Name, time.Minute) {
							c.log.Error(metaCleanErr, "Refusing to reset Completed KindPod Hibernaut status until Run 1 metadata cleanup succeeds",
								"hibernaut", dm.Name, "namespace", dm.Namespace)
						}
						continue
					}
					sm = curSM

					resetUpdates := map[string]interface{}{
						"phase":                     "Pending",
						"gcCleanedUp":               false,
						"kueueEvicted":              dm.KueueEvicted,
						"activePod":                 dm.ActivePodName,
						"activePodUID":              string(dm.ActivePodUID),
						"currentNode":               "",
						"targetNode":                "",
						"preemptedNode":             "",
						"failureReason":             "",
						"lastSnapshotID":            "",
						"snapshotBucket":            "",
						"uploadBucketOverride":      "",
						"lastSnapshotCreatedAt":     "",
						"previousSnapshotID":        "",
						"previousSnapshotBucket":    "",
						"previousSnapshotCreatedAt": "",
						"inProgressSnapshotID":      "",
						"inProgressSnapshotBucket":  "",
						"captureDeadline":           "",
						"restoreTargetSnapshotID":   "",
						"exhaustedSnapshotID":       "",
						"activeRestoreSnapshotID":   "",
						"activeRestoreStartedAt":    "",
						"lastRestoreFailureTime":    "",
						"lastColdRestartReason":     "",
						"coldRestartCause":          "",
						"incompatibleSnapshotIDs":   []interface{}{},
						"lastSnapshotDuration":      "",
						"lastRestoreDuration":       "",
						"containerName":             "",
						"hydratedStateUID":          "",
						"gcFirstFailedAt":           "",
						"abandonedSnapshots":        "",
						"templateHash":              "",
						"pendingRecreatePodUID":     "",
						"pendingRecreateReason":     "",
						"antiAffinityRelaxed":       false,
						"preemptionCount":           int64(0),
						"coldRestartCount":          int64(0),
						"postRestoreCrashCount":     int64(0),
						"restoreAttempts":           int64(0),
						"restoreInterruptions":      int64(0),
						"gcDeletedSnapshots":        int64(0),
						"gcReclaimedBytes":          int64(0),
						"failedRestoreNodes":        []interface{}{},
						"incompatibleRestoreNodes":  []interface{}{},
						"hostFaultRestoreNodes":     []interface{}{},
						"collision":                 false,
						"collisionPods":             []interface{}{},
						"incompatibleAccelerators":  []interface{}{},
						"targetAccelerator":         nil,
						"message":                   fmt.Sprintf("Hibernaut reset for new Pod %s after prior completion", dm.WorkloadName),
						"lastTransitionTime":        c.now().UTC().Format(time.RFC3339),
					}
					if dm.KueueEvicted {
						resetUpdates["phase"] = "Suspended"
					}
					c.clearRecentAuthorizedNodesForHibernaut(dm.Namespace, dm.Name)
					updated, uErr := c.updateCompletedHibernautStatus(ctx, sm, resetUpdates)
					if uErr != nil || updated == nil {
						continue
					}
					c.clearRecentAuthorizedNodesForHibernaut(dm.Namespace, dm.Name)
					sm = updated
				}
			}
		}

		// Sync tracking labels/annotations, spec.fallbackPolicy, and finalizer onto existing Hibernaut CRs.
		// Never mutate cached objects in place: inspect read-only first and DeepCopy only when metaChanged.
		if sm.GetDeletionTimestamp() == nil {
			curInitPhase, _, _ := unstructured.NestedString(sm.Object, "status", "phase")
			needFinalizer := !slices.Contains(sm.GetFinalizers(), gcFinalizer)
			normFB := workload.NormalizeFallbackPolicy(dm.FallbackPolicy)
			needFB := false
			if dm.FallbackPolicy != "" {
				curFB, _, _ := unstructured.NestedString(sm.Object, "spec", "fallbackPolicy")
				needFB = workload.NormalizeFallbackPolicy(curFB) != normFB
			}
			needPrebuilt := false
			if dm.PrebuiltWorkloadName != "" {
				curPrebuilt, _, _ := unstructured.NestedString(sm.Object, "spec", "prebuiltWorkloadName")
				needPrebuilt = strings.TrimSpace(curPrebuilt) == ""
			}
			_, hasExplicit, _ := unstructured.NestedBool(sm.Object, "spec", "explicitWorkloadKey")
			needExplicit := !hasExplicit
			needFP := false
			if dm.SpecFingerprint != "" {
				curFP, _, _ := unstructured.NestedString(sm.Object, "spec", "specFingerprint")
				needFP = strings.TrimSpace(curFP) == ""
			}
			curLbls := sm.GetLabels()
			needLabels := false
			for k, v := range dm.Labels {
				if curLbls[k] != v {
					needLabels = true
					break
				}
			}
			curAnns := sm.GetAnnotations()
			needAnns := false
			for k, v := range dm.Annotations {
				if curAnns[k] != v {
					needAnns = true
					break
				}
			}
			wantOwnerUIDAnn := ""
			if dm.WorkloadKind == workload.KindPod && dm.OwnerUID != "" && dm.OwnerUID != dm.ActivePodUID {
				wantOwnerUIDAnn = string(dm.OwnerUID)
			}
			if dm.WorkloadKind == workload.KindPod {
				if wantOwnerUIDAnn != "" && curAnns[annOwnerUID] != wantOwnerUIDAnn {
					needAnns = true
				} else if wantOwnerUIDAnn == "" && curAnns[annOwnerUID] != "" {
					needAnns = true
				}
			}
			if dm.KueueEvicted && curInitPhase != "Failed" {
				if curAnns[workload.AnnotationKueuePreempted] != "true" {
					needAnns = true
				}
			} else if curAnns != nil && curAnns[workload.AnnotationKueuePreempted] != "" && !dm.Suspended {
				needAnns = true
			}
			clearHydratedBase, seedHydratedSnap, seedHydratedAttempts := desiredHydratedRestoreBaselineChange(sm, dm.CrossCluster || hasCrossClusterMetadata(dm.Labels, dm.Annotations))
			if clearHydratedBase || seedHydratedSnap != "" {
				needAnns = true
			}
			wantDeployTH2 := ""
			if dm.WorkloadKind == workload.KindDeployment && !hibernautHasLiveSnapshot(sm) {
				storedTH2 := strings.TrimSpace(curAnns[workload.AnnotationTemplateHashV2])
				storedHash, _, _ := unstructured.NestedString(sm.Object, "status", "templateHash")
				if storedTH2 != "" && strings.TrimSpace(storedHash) != "" &&
					strings.TrimSpace(dm.TemplateHash) == strings.TrimSpace(storedHash) &&
					workload.IsValidTemplateHashV2(strings.TrimSpace(dm.TemplateHashV2)) &&
					storedTH2 != strings.TrimSpace(dm.TemplateHashV2) {
					wantDeployTH2 = strings.TrimSpace(dm.TemplateHashV2)
					needAnns = true
				}
			}
			metaChanged := needFinalizer || needFB || needPrebuilt || needExplicit || needFP || needLabels || needAnns
			if metaChanged {
				smCopy := sm.DeepCopy()
				if needFinalizer {
					smCopy.SetFinalizers(append(smCopy.GetFinalizers(), gcFinalizer))
				}
				if needFB {
					_ = unstructured.SetNestedField(smCopy.Object, normFB, "spec", "fallbackPolicy")
				}
				if needPrebuilt {
					_ = unstructured.SetNestedField(smCopy.Object, dm.PrebuiltWorkloadName, "spec", "prebuiltWorkloadName")
				}
				if needExplicit {
					_ = unstructured.SetNestedField(smCopy.Object, dm.ExplicitWorkloadKey, "spec", "explicitWorkloadKey")
				}
				if needFP {
					_ = unstructured.SetNestedField(smCopy.Object, dm.SpecFingerprint, "spec", "specFingerprint")
				}
				if needLabels {
					lbls := smCopy.GetLabels()
					if lbls == nil {
						lbls = make(map[string]string, len(dm.Labels))
					}
					for k, v := range dm.Labels {
						lbls[k] = v
					}
					smCopy.SetLabels(lbls)
				}
				if needAnns {
					anns := smCopy.GetAnnotations()
					if anns == nil {
						anns = make(map[string]string, len(dm.Annotations)+1)
					}
					for k, v := range dm.Annotations {
						anns[k] = v
					}
					if dm.WorkloadKind == workload.KindPod {
						if wantOwnerUIDAnn != "" {
							anns[annOwnerUID] = wantOwnerUIDAnn
						} else {
							delete(anns, annOwnerUID)
						}
					}
					if dm.KueueEvicted && curInitPhase != "Failed" {
						anns[workload.AnnotationKueuePreempted] = "true"
					} else if anns[workload.AnnotationKueuePreempted] != "" && !dm.Suspended {
						delete(anns, workload.AnnotationKueuePreempted)
					}
					if seedHydratedSnap != "" {
						anns[workload.AnnotationHydratedRestoreSnapshot] = seedHydratedSnap
						anns[workload.AnnotationHydratedRestoreAttempts] = seedHydratedAttempts
					} else if clearHydratedBase {
						delete(anns, workload.AnnotationHydratedRestoreSnapshot)
						delete(anns, workload.AnnotationHydratedRestoreAttempts)
					}
					if wantDeployTH2 != "" {
						anns[workload.AnnotationTemplateHashV2] = wantDeployTH2
					}
					if len(anns) == 0 {
						smCopy.SetAnnotations(nil)
					} else {
						smCopy.SetAnnotations(anns)
					}
				}
				if updated, uErr := c.dynClient.Resource(hibernautGVR).Namespace(dm.Namespace).Update(ctx, smCopy, metav1.UpdateOptions{}); uErr == nil {
					sm = updated
				}
			}
			curCrossCluster, _, _ := unstructured.NestedBool(sm.Object, "status", "crossCluster")
			wantCrossCluster := dm.CrossCluster || hasCrossClusterMetadata(dm.Labels, dm.Annotations)
			if curCrossCluster != wantCrossCluster {
				if updated, uErr := c.updateCompletedHibernautStatus(ctx, sm, map[string]interface{}{
					"crossCluster": wantCrossCluster,
				}); uErr == nil && updated != nil {
					sm = updated
				}
			}
		}

		if !c.stateBucketExplicit {
			if optedIn, trigger := hasCrossClusterOrStockoutOptIn(mergeStringMaps(sm.GetLabels(), dm.Labels), mergeStringMaps(sm.GetAnnotations(), dm.Annotations)); optedIn {
				c.emitCrossClusterBucketUnsetOnce(ctx, dm.Namespace+"/"+dm.Name, trigger, events.RefFromUnstructured(sm, "hibernaut.gke.io/v1alpha1", "Hibernaut"))
			}
		}

		// Section 4.3: Reflect Kueue Priority Preemption / Suspension state onto Hibernaut status.
		passReplaced := false
		stepPre, hadStepPre := c.getPendingNewSnapshotCommit(key)
		curKueueEvicted, _, _ := unstructured.NestedBool(sm.Object, "status", "kueueEvicted")
		curPhase, _, _ := unstructured.NestedString(sm.Object, "status", "phase")
		curInProg, _, _ := unstructured.NestedString(sm.Object, "status", "inProgressSnapshotID")
		if dm.KueueEvicted && !curKueueEvicted && curPhase != "Completed" && curPhase != "Failed" {
			smCopy := sm.DeepCopy()
			status, _, _ := unstructured.NestedMap(smCopy.Object, "status")
			if status == nil {
				status = map[string]interface{}{}
			}
			status["kueueEvicted"] = true
			if curPhase != "Snapshotting" && strings.TrimSpace(curInProg) == "" {
				status["phase"] = "Suspended"
				status["currentNode"] = ""
				status["targetNode"] = ""
			} else if strings.TrimSpace(curInProg) != "" {
				status["phase"] = "Snapshotting"
			}
			evReason := dm.EvictionReason
			if evReason == "" {
				evReason = "Suspended"
			}
			evMsg := fmt.Sprintf("Kueue preemption/suspension detected (%s); preserving GPU + CPU state for re-admission", evReason)
			if status["phase"] == "Snapshotting" {
				status["message"] = preservePlannedFlexStartHandoffPrefix(smCopy, evMsg)
			} else {
				status["message"] = evMsg
			}
			preTS := parseHibernautStatusTime(sm, "lastTransitionTime")
			status["lastTransitionTime"] = c.now().UTC().Format(time.RFC3339)
			_ = unstructured.SetNestedMap(smCopy.Object, status, "status")
			if updated, uErr := c.dynClient.Resource(hibernautGVR).Namespace(dm.Namespace).UpdateStatus(ctx, smCopy, metav1.UpdateOptions{}); uErr == nil && updated != nil {
				preSyncOpts := c.recordPhaseOnlyTransition(sm.GetUID(), preTS, updated)
				sm = updated
				if syncRes, syncErr := c.syncWorkloadStateToGCSWithOptions(ctx, sm, dm.LogicalKey, preSyncOpts); syncErr != nil {
					c.markWorkloadStateSyncRetry(key, c.now())
				} else if !syncRes.skipped {
					c.clearWorkloadStateSyncRetry(key)
				} else if !syncRes.notFound && (syncRes.liveSM == nil || syncRes.liveSM.GetUID() == sm.GetUID()) {
					c.clearWorkloadStateSyncRetryIfNoPendingCommit(key, sm.GetUID())
				} else {
					passReplaced = true
				}
			}
			c.emitEvent(ctx, corev1.EventTypeNormal, events.ReasonKueueSuspended, evMsg,
				events.RefFromUnstructured(sm, "hibernaut.gke.io/v1alpha1", "Hibernaut"),
				events.ObjectRef{APIVersion: dm.OwnerAPIVer, Kind: dm.WorkloadKind, Namespace: dm.Namespace, Name: dm.WorkloadName, UID: dm.OwnerUID},
			)
		} else if dm.KueueEvicted && curKueueEvicted && curPhase != "Suspended" && curPhase != "Completed" && curPhase != "Failed" && strings.TrimSpace(curInProg) == "" {
			smCopy := sm.DeepCopy()
			status, _, _ := unstructured.NestedMap(smCopy.Object, "status")
			if status == nil {
				status = map[string]interface{}{}
			}
			lastSnap, _, _ := unstructured.NestedString(smCopy.Object, "status", "lastSnapshotID")
			evReason := cmp.Or(dm.EvictionReason, "Suspended")
			evMsg := fmt.Sprintf("Kueue preemption/suspension capture settled (%s); workload suspended", evReason)
			if strings.TrimSpace(lastSnap) != "" {
				evMsg = fmt.Sprintf("Kueue preemption/suspension capture settled (%s); preserving checkpoint %s for re-admission", evReason, strings.TrimSpace(lastSnap))
			}
			status["phase"] = "Suspended"
			status["currentNode"] = ""
			status["targetNode"] = ""
			status["message"] = evMsg
			preTS := parseHibernautStatusTime(sm, "lastTransitionTime")
			status["lastTransitionTime"] = c.now().UTC().Format(time.RFC3339)
			_ = unstructured.SetNestedMap(smCopy.Object, status, "status")
			if updated, uErr := c.dynClient.Resource(hibernautGVR).Namespace(dm.Namespace).UpdateStatus(ctx, smCopy, metav1.UpdateOptions{}); uErr == nil && updated != nil {
				preSyncOpts := c.recordPhaseOnlyTransition(sm.GetUID(), preTS, updated)
				sm = updated
				if syncRes, syncErr := c.syncWorkloadStateToGCSWithOptions(ctx, sm, dm.LogicalKey, preSyncOpts); syncErr != nil {
					c.markWorkloadStateSyncRetry(key, c.now())
				} else if !syncRes.skipped {
					c.clearWorkloadStateSyncRetry(key)
				} else if !syncRes.notFound && (syncRes.liveSM == nil || syncRes.liveSM.GetUID() == sm.GetUID()) {
					c.clearWorkloadStateSyncRetryIfNoPendingCommit(key, sm.GetUID())
				} else {
					passReplaced = true
				}
			}
		} else if !dm.Suspended && !dm.KueueEvicted && curKueueEvicted {
			if _, hasStatus, _ := unstructured.NestedMap(sm.Object, "status"); hasStatus {
				smCopy := sm.DeepCopy()
				status, _, _ := unstructured.NestedMap(smCopy.Object, "status")
				if status != nil {
					status["kueueEvicted"] = false
					if strings.TrimSpace(curInProg) != "" {
						status["phase"] = "Snapshotting"
						readmitMsg := fmt.Sprintf("Workload re-admitted by Kueue while checkpoint %s is still capturing; streaming in parallel", strings.TrimSpace(curInProg))
						status["message"] = preservePlannedFlexStartHandoffPrefix(smCopy, readmitMsg)
					} else if curPhase == "Suspended" {
						lastSnap, _, _ := unstructured.NestedString(smCopy.Object, "status", "lastSnapshotID")
						if lastSnap != "" {
							status["phase"] = "Migrating"
							status["message"] = fmt.Sprintf("Workload re-admitted by Kueue; restoring from checkpoint %s", lastSnap)
						} else {
							status["phase"] = "Pending"
						}
					}
					preTS := parseHibernautStatusTime(sm, "lastTransitionTime")
					status["lastTransitionTime"] = c.now().UTC().Format(time.RFC3339)
					_ = unstructured.SetNestedMap(smCopy.Object, status, "status")
					if updated, uErr := c.dynClient.Resource(hibernautGVR).Namespace(dm.Namespace).UpdateStatus(ctx, smCopy, metav1.UpdateOptions{}); uErr == nil && updated != nil {
						c.recordPhaseOnlyTransition(sm.GetUID(), preTS, updated)
						sm = updated
					}
				}
			}
		}

		if passReplaced {
			c.clearContradictedPendingNewSnapshotCommit(key, passUID, stepPre, hadStepPre, "")
			continue
		}

		// If Kueue re-admitted the workload (!dm.Suspended && !dm.KueueEvicted)
		// while a preemption capture is still uploading (inProgressSnapshotID != ""), disown the
		// terminating source Pod's metadata (without force-deleting it) so job-controller/jobset/
		// pytorchjob immediately creates the replacement Pod (restore-from=pending:<snapID>) for LiveTail.
		if !dm.Suspended && !dm.KueueEvicted {
			latestInProg, _, _ := unstructured.NestedString(sm.Object, "status", "inProgressSnapshotID")
			if strings.TrimSpace(latestInProg) != "" {
				c.disownActiveCapturePodOnReadmission(ctx, sm, dm, strings.TrimSpace(latestInProg))
			}
		}

		// Stamp status.targetNode when an active or replacement Pod is scheduled onto a node
		// so node-scoped admission policies and agent actions authorize the destination node.
		stepPre, hadStepPre = c.getPendingNewSnapshotCommit(key)
		sm, passReplaced = c.syncScheduledTargetNodeChecked(ctx, sm, dm)
		if passReplaced || sm == nil || hibernautUIDChanged(passUID, sm.GetUID()) {
			if passReplaced || sm != nil {
				c.clearContradictedPendingNewSnapshotCommit(key, passUID, stepPre, hadStepPre, "")
			}
			continue
		}

		// Layer 2 WorkloadKeyCollision detection: surface multi-Pod collisions on status.collision
		// and emit a Warning Event when >1 active non-terminal Pods bind to the same migration
		// without distinct replica-index discriminators.
		stepPre, hadStepPre = c.getPendingNewSnapshotCommit(key)
		if !dm.Completed {
			sm = c.reconcileWorkloadKeyCollision(ctx, sm, dm)
		}

		// Delete orphaned stuck Pending replacement Pods that an earlier,
		// interrupted recovery disowned (defense in depth when status.pendingRecreatePodUID was
		// lost); their workload controllers already replaced them.
		c.sweepDisownedStuckPendingPodsInPass(ctx, dm.Namespace, dm.Name, sm, nsMigrationPods)

		// Relax hard incompatibleRestoreNodes anti-affinity on stuck Pending replacement pods
		// and recreate the unscheduled Pending pod so mutatePod injects preferred anti-affinity.
		// It also retries a recreation recorded in status.pendingRecreatePodUID.
		sm = c.checkPendingAntiAffinityRelaxation(ctx, sm, dm)

		// Break mixed-GPU nodeAffinity deadlocks when a warm-restore replacement Pod with
		// status.incompatibleAccelerators remains Unschedulable past incompatibleAccelPendingTimeout.
		// It also retries a recreation recorded in status.pendingRecreatePodUID.
		sm = c.checkPendingIncompatibleAcceleratorFallback(ctx, sm, dm)

		// Section 5.2 preview / Kueue stockout failover: if hibernaut.gke.io/stockout-evict-after
		// is configured and a replacement pod has been Unschedulable past the threshold, mark the
		// Kueue Workload for eviction / suspend so MultiKueue can fail over to another region.
		if sm == nil || hibernautUIDChanged(passUID, sm.GetUID()) {
			if sm != nil {
				c.clearContradictedPendingNewSnapshotCommit(key, passUID, stepPre, hadStepPre, "")
			}
			continue
		}
		stepPre, hadStepPre = c.getPendingNewSnapshotCommit(key)
		if c.checkStockoutFailoverChecked(ctx, sm, dm) {
			c.clearContradictedPendingNewSnapshotCommit(key, passUID, stepPre, hadStepPre, "")
			continue
		}

		if !dm.Completed {
			stepPre, hadStepPre = c.getPendingNewSnapshotCommit(key)
			sm, passReplaced = c.reconcileInterruptedOrSupersededSnapshotsChecked(ctx, sm, dm)
			if passReplaced || sm == nil || hibernautUIDChanged(passUID, sm.GetUID()) {
				if passReplaced || sm != nil {
					c.clearContradictedPendingNewSnapshotCommit(key, passUID, stepPre, hadStepPre, "")
				}
				continue
			}
		}

		// Enforce terminal halt on parent JobSet/PyTorchJob/Job when Hibernaut enters Failed
		// under fallback-policy=Fail so JobSet maxRestarts or Job backoffLimit never restarts from step 0.
		if sm != nil && !dm.Completed {
			if curPhaseNow, _, _ := unstructured.NestedString(sm.Object, "status", "phase"); curPhaseNow == "Failed" {
				effectiveFB := dm.FallbackPolicy
				if effectiveFB == "" {
					effectiveFB, _, _ = unstructured.NestedString(sm.Object, "spec", "fallbackPolicy")
				}
				if workload.NormalizeFallbackPolicy(effectiveFB) == workload.FallbackFail {
					c.haltParentWorkloadOnTerminalFailure(ctx, sm, dm, desired)
				}
			}
		}

		// Periodically refresh WorkloadState.UpdatedAt in GCS while a workload holds a
		// committed checkpoint (for example while Suspended >24h awaiting MultiKueue quota)
		// so ReferencedWorkloadSnapshots never treats active suspended checkpoints as stale.
		if gcs := c.currentGCSClient(); !dm.Completed && gcs != nil {
			lastSnap, _, _ := unstructured.NestedString(sm.Object, "status", "lastSnapshotID")
			lastSnap = strings.TrimSpace(lastSnap)
			if lastSnap != "" {
				if c.lastStateHeartbeat == nil {
					c.lastStateHeartbeat = make(map[string]time.Time)
				}
				nowSync := c.now()
				retryPending, retryDue := c.workloadStateSyncRetryState(key, nowSync)
				heartbeatDue := time.Since(c.lastStateHeartbeat[key]) >= workloadStateHeartbeat
				syncAlreadyDue := retryDue || (!retryPending && heartbeatDue)
				slotSig := ""
				slotChanged := false
				hasSigningKey := len(gcs.ManifestHMACKey) > 0
				isCrossClusterSync := dm.CrossCluster || smIsCrossCluster(sm) || hasCrossClusterMetadata(dm.Labels, dm.Annotations) ||
					(hasKueueWorkloadMetadata(dm) && c.hasMultiKueueOriginWorkload(ctx, dm))
				if isCrossClusterSync && hasSigningKey {
					slotSig = workloadStateSlotSignature(sm, nowSync)
					if slotSig == "" {
						if !syncAlreadyDue {
							preEntry, hadPreEntry := c.getPendingNewSnapshotCommit(key)
							live, replaced, notFound := c.clearSuppressionOnZeroReset(ctx, c.dynClient, key, sm, false, true)
							if replaced || notFound {
								c.clearContradictedPendingNewSnapshotCommit(key, sm.GetUID(), preEntry, hadPreEntry, "")
								continue
							}
							if live != nil {
								liveLast, _, _ := unstructured.NestedString(live.Object, "status", "lastSnapshotID")
								if strings.TrimSpace(liveLast) == "" {
									liveInProg, _, _ := unstructured.NestedString(live.Object, "status", "inProgressSnapshotID")
									c.clearContradictedPendingNewSnapshotCommit(key, sm.GetUID(), preEntry, hadPreEntry, liveInProg)
								}
							}
							delete(c.lastStateSlotSig, key)
						}
					} else if c.lastStateSlotSig[key] != slotSig {
						slotChanged = true
					}
				} else if !hasSigningKey && !syncAlreadyDue {
					delete(c.lastStateSlotSig, key)
				}
				shouldSync := syncAlreadyDue || (!retryPending && slotChanged)
				if shouldSync {
					if syncRes, syncErr := c.syncWorkloadStateToGCSWithOptions(ctx, sm, dm.LogicalKey, workloadStateSyncOptions{
						verifyLiveSelection: true,
					}); syncErr != nil {
						c.markWorkloadStateSyncRetry(key, nowSync)
					} else {
						if syncRes.notFound || (syncRes.liveSM != nil && hibernautUIDChanged(passUID, syncRes.liveSM.GetUID())) {
							continue
						}
						if !syncRes.skipped {
							c.lastStateHeartbeat[key] = time.Now()
							c.clearWorkloadStateSyncRetry(key)
						} else if syncRes.liveSM == nil || syncRes.liveSM.GetUID() == sm.GetUID() {
							liveInProg := ""
							if syncRes.liveSM != nil {
								liveInProg, _, _ = unstructured.NestedString(syncRes.liveSM.Object, "status", "inProgressSnapshotID")
							}
							c.settleWorkloadStateSyncRetryOnSkip(key, sm.GetUID(), liveInProg, nowSync)
						}
						if syncRes.signed && !syncRes.epochSuperseded && !syncRes.skipped && syncRes.syncedSlotSig != "" {
							if c.lastStateSlotSig == nil {
								c.lastStateSlotSig = make(map[string]string)
							}
							c.lastStateSlotSig[key] = syncRes.syncedSlotSig
						} else {
							delete(c.lastStateSlotSig, key)
						}
					}
				}
			}
		}

		if dm.Completed {
			phase, _, _ := unstructured.NestedString(sm.Object, "status", "phase")
			gcCleanedUp, _, _ := unstructured.NestedBool(sm.Object, "status", "gcCleanedUp")
			now := c.now()
			if phase == "Completed" && !gcCleanedUp && (c.shouldBackoffGCRetry(gcRetryKey(sm), now) || c.shouldBackoffGCPinDefer(gcRetryKey(sm), now)) {
				// Respect per-UID GC backoff while a completed live workload awaits retry.
			} else if (phase != "Completed" || !gcCleanedUp) && c.confirmWorkloadLiveCompleted(ctx, dm) {
				liveSM, liveErr := c.dynClient.Resource(hibernautGVR).Namespace(dm.Namespace).Get(ctx, dm.Name, metav1.GetOptions{})
				if liveErr == nil && liveSM != nil && (sm.GetUID() == "" || liveSM.GetUID() == "" || liveSM.GetUID() == sm.GetUID()) {
					livePhase, _, _ := unstructured.NestedString(liveSM.Object, "status", "phase")
					liveCleanedUp, _, _ := unstructured.NestedBool(liveSM.Object, "status", "gcCleanedUp")
					liveUIDKey := gcRetryKey(liveSM)
					updates := map[string]interface{}{}
					gcSummary := ""
					shouldWriteStatus := livePhase != "Completed" || !liveCleanedUp
					if gcs := c.currentGCSClient(); gcs != nil && !liveCleanedUp {
						if c.shouldBackoffGCRetry(liveUIDKey, now) || c.shouldBackoffGCPinDefer(liveUIDKey, now) {
							updates["gcCleanedUp"] = false
							shouldWriteStatus = livePhase != "Completed"
						} else {
							// Share garbageCollectHibernautStorage's WorkloadState-first ordering so
							// completed-workload GC always deletes WorkloadState in owned bucket(s) FIRST
							// before deleting any snapshot, treats peer allowedBuckets as non-blocking,
							// defers without deleting WorkloadState or clearing status while a snapshot is
							// actively gang-pinned, and records gcCleanedUp (clearing snapshot IDs) only
							// once storage cleanup succeeds.
							validKey := isValidNamespaceLogicalKey(dm.Namespace, dm.LogicalKey)
							deletedCount, reclaimedBytes, gcErr := c.garbageCollectCompletedHibernautStorage(ctx, gcs, liveSM.DeepCopy(), dm.LogicalKey, validKey)
							stateCleared := gcErr == nil
							var pinActive *gangPinActiveDeleteError
							if errors.As(gcErr, &pinActive) {
								deferDelay := c.recordGCPinDefer(liveUIDKey, now)
								if deferDelay > 0 {
									if c.allowRateLimitedWarning("gang-pin-active-deferred:"+dm.Namespace+"/"+dm.Name, time.Minute) {
										c.log.Info("Deferring completed-workload GCS GC while snapshot remains pinned by active gang state; backing off",
											"hibernaut", dm.Name, "namespace", dm.Namespace, "logicalKey", dm.LogicalKey,
											"snapshotID", pinActive.snapshotID, "nextDelay", deferDelay.String())
									}
								} else {
									c.log.V(1).Info("Deferring completed-workload GCS GC while snapshot remains pinned by active gang state; retrying on next reconcile",
										"hibernaut", dm.Name, "namespace", dm.Namespace, "logicalKey", dm.LogicalKey, "snapshotID", pinActive.snapshotID)
								}
							} else if gcErr != nil {
								persistedFirst := parsePersistedGCFirstFailedAt(liveSM)
								_, retryAge, nextDelay := c.recordGCFailureWithSeed(liveUIDKey, now, false, persistedFirst)
								seedAt := persistedFirst
								if seedAt.IsZero() {
									seedAt = now
								}
								liveSM = c.persistGCFirstFailedAtStatus(ctx, liveSM, seedAt)
								updates["gcFirstFailedAt"] = seedAt.UTC().Format(time.RFC3339)
								if c.allowRateLimitedWarning("completed-gc-retry:"+dm.Namespace+"/"+dm.Name, time.Minute) {
									c.log.Error(gcErr, "Failed to garbage-collect GCS WorkloadState or owned snapshots of completed workload; retrying with exponential backoff",
										"hibernaut", dm.Name, "namespace", dm.Namespace, "logicalKey", dm.LogicalKey,
										"retryAge", retryAge.Round(time.Second).String(), "nextDelay", nextDelay.Round(time.Second).String())
								}
							} else {
								c.clearGCRetryBackoff(liveUIDKey)
								liveSM = c.clearGCFirstFailedAtStatus(ctx, liveSM)
								updates["gcFirstFailedAt"] = ""
							}
							prevDeleted, _, _ := unstructured.NestedInt64(liveSM.Object, "status", "gcDeletedSnapshots")
							prevReclaimed, _, _ := unstructured.NestedInt64(liveSM.Object, "status", "gcReclaimedBytes")
							updates["gcCleanedUp"] = stateCleared
							if stateCleared {
								c.clearFailedSnapshotProtectionForHibernaut(liveSM)
								updates["lastSnapshotID"] = ""
								updates["snapshotBucket"] = ""
								updates["lastSnapshotCreatedAt"] = ""
								updates["previousSnapshotID"] = ""
								updates["previousSnapshotBucket"] = ""
								updates["previousSnapshotCreatedAt"] = ""
								updates["inProgressSnapshotID"] = ""
								updates["inProgressSnapshotBucket"] = ""
							}
							updates["kueueEvicted"] = false
							updates["gcDeletedSnapshots"] = prevDeleted + int64(deletedCount)
							updates["gcReclaimedBytes"] = prevReclaimed + reclaimedBytes
							if deletedCount > 0 {
								backendName := "GCS"
								if curGCS := c.currentGCSClient(); curGCS != nil && curGCS.IsS3() {
									backendName = "S3"
								}
								gcSummary = fmt.Sprintf(" [GC: deleted %d snapshot(s), reclaimed %.1f MiB from %s]", deletedCount, float64(reclaimedBytes)/(1024*1024), backendName)
							}
							// Avoid self-waking Hibernaut/status updates on every failed retry when
							// Completed + gcCleanedUp=false is already persisted and no new snapshots were deleted.
							shouldWriteStatus = livePhase != "Completed" || stateCleared || deletedCount > 0
						}
					} else {
						c.clearGCRetryBackoff(liveUIDKey)
						updates["gcCleanedUp"] = true
					}
					if shouldWriteStatus {
						updates["phase"] = "Completed"
						updates["currentNode"] = ""
						updates["targetNode"] = ""
						updates["message"] = dm.CompletionMsg + gcSummary
						updates["lastTransitionTime"] = now.UTC().Format(time.RFC3339)
						if _, uErr := c.updateCompletedHibernautStatus(ctx, liveSM, updates); uErr != nil {
							c.log.Error(uErr, "Failed to persist Completed status after completed-workload GC",
								"hibernaut", dm.Name, "namespace", dm.Namespace)
						}
					}
				}
			}
		}
	}

	if ctx.Err() != nil {
		return
	}
	c.prunePendingRecreateBackoff(activeMigrations)
	for k := range c.lastStateSlotSig {
		if activeMigrations[k] {
			continue
		}
		if ns, name, ok := strings.Cut(k, "/"); ok {
			if cached, cachedOK := c.getCachedHibernautReadOnly(ns, name); cachedOK && cached != nil && cached.GetDeletionTimestamp() == nil {
				continue
			}
		}
		delete(c.lastStateSlotSig, k)
	}
	c.reconcileDeadNodePods(ctx, desired)
	c.reconcileRestoreSlots(ctx)
	c.releaseExpiredLocalQueueStockoutHolds(ctx)
	c.reconcileExpiredControllerRequeueAt(ctx)
	c.reconcileHibernautsAndGC(ctx, activeMigrations)
	c.pruneHydrationBackoffWithContext(ctx, activeMigrations)
}

func (c *Controller) reconcileWorkloadKeyCollision(ctx context.Context, sm *unstructured.Unstructured, dm desiredMigration) *unstructured.Unstructured {
	if c == nil || c.dynClient == nil || sm == nil || dm.Completed || ctx.Err() != nil {
		return sm
	}
	var pods []*corev1.Pod
	if c.listersReady() {
		listed, err := c.listPodsForMigrationReadOnly(ctx, dm.Namespace, dm.Name)
		if err != nil {
			return sm
		}
		pods = listed
	} else if len(c.lastManagedPods) > 0 {
		for i := range c.lastManagedPods {
			p := &c.lastManagedPods[i]
			if p.Namespace == dm.Namespace && podMatchesMigration(p, dm.Name) {
				pods = append(pods, p)
			}
		}
	} else if c.clientset != nil {
		listed, err := c.listPodsForMigrationReadOnly(ctx, dm.Namespace, dm.Name)
		if err != nil {
			return sm
		}
		pods = listed
	}

	var activePods []*corev1.Pod
	seenPods := make(map[string]bool)
	now := c.now()
	for _, p := range pods {
		if !isActiveNonTerminalBoundPodForCollision(p, dm.Name) {
			continue
		}
		if isDeferredKillCollisionExempt(p, sm, now) {
			continue
		}
		dedupKey := string(p.UID)
		if dedupKey == "" {
			dedupKey = p.Namespace + "/" + p.Name
		}
		if seenPods[dedupKey] {
			continue
		}
		seenPods[dedupKey] = true
		activePods = append(activePods, p)
	}

	collidingIdx := make(map[int]bool)
	for i := 0; i < len(activePods); i++ {
		repI := workload.ExtractReplicaIndex(activePods[i].Labels, activePods[i].Annotations)
		for j := i + 1; j < len(activePods); j++ {
			repJ := workload.ExtractReplicaIndex(activePods[j].Labels, activePods[j].Annotations)
			if repI != "" && repJ != "" && repI != repJ {
				continue
			}
			collidingIdx[i] = true
			collidingIdx[j] = true
		}
	}
	var collidingPods []*corev1.Pod
	var collidingNames []string
	for i, p := range activePods {
		if !collidingIdx[i] {
			continue
		}
		collidingPods = append(collidingPods, p)
		if p.Name != "" && !slices.Contains(collidingNames, p.Name) {
			collidingNames = append(collidingNames, p.Name)
		}
	}
	slices.Sort(collidingNames)

	curCollision, _, _ := unstructured.NestedBool(sm.Object, "status", "collision")
	curCollisionPods, _, _ := unstructured.NestedStringSlice(sm.Object, "status", "collisionPods")
	if len(collidingNames) > 1 {
		colMsg := fmt.Sprintf(
			"Multiple active non-terminal pods (%s) are bound to Hibernaut migration %s/%s without distinct replica-index; assign distinct %s or %s per Pod",
			strings.Join(collidingNames, ", "), dm.Namespace, dm.Name, workload.AnnotationWorkloadKey, workload.AnnotationReplicaIndex,
		)
		if !curCollision || !slices.Equal(curCollisionPods, collidingNames) {
			rawNames := make([]interface{}, len(collidingNames))
			for i, n := range collidingNames {
				rawNames[i] = n
			}
			smCopy := sm.DeepCopy()
			status, _, _ := unstructured.NestedMap(smCopy.Object, "status")
			if status == nil {
				status = map[string]interface{}{}
			}
			status["collision"] = true
			status["collisionPods"] = rawNames
			if colPhase, _, _ := unstructured.NestedString(smCopy.Object, "status", "phase"); colPhase == "Snapshotting" {
				status["message"] = preservePlannedFlexStartHandoffPrefix(smCopy, colMsg)
			} else {
				status["message"] = colMsg
			}
			preTS := parseHibernautStatusTime(sm, "lastTransitionTime")
			preChargeSig := workloadStateRawChargeSignature(sm)
			status["lastTransitionTime"] = c.now().UTC().Format(time.RFC3339)
			_ = unstructured.SetNestedMap(smCopy.Object, status, "status")
			if updated, uErr := c.dynClient.Resource(hibernautGVR).Namespace(dm.Namespace).UpdateStatus(ctx, smCopy, metav1.UpdateOptions{}); uErr == nil && updated != nil {
				c.detectAndWarnStaleCRDSchema(ctx, dm.Namespace, dm.Name, status, updated)
				if preChargeSig != "" && workloadStateRawChargeSignature(updated) == preChargeSig {
					c.recordPhaseOnlyTransition(sm.GetUID(), preTS, updated)
				}
				sm = updated
			}
		}
		if c.canEmitEvents() && c.allowRateLimitedWarning("workload-key-collision:"+dm.Namespace+"/"+dm.Name, 5*time.Minute) {
			refs := []events.ObjectRef{
				events.RefFromUnstructured(sm, "hibernaut.gke.io/v1alpha1", "Hibernaut"),
			}
			for _, p := range collidingPods {
				if p != nil && p.Name != "" {
					refs = append(refs, events.RefFromPod(p))
				}
			}
			c.emitEvent(ctx, corev1.EventTypeWarning, workload.EventReasonWorkloadKeyCollision, colMsg, refs...)
		}
		return sm
	}

	if curCollision || len(curCollisionPods) > 0 {
		smCopy := sm.DeepCopy()
		status, _, _ := unstructured.NestedMap(smCopy.Object, "status")
		if status == nil {
			status = map[string]interface{}{}
		}
		status["collision"] = false
		status["collisionPods"] = []interface{}{}
		_ = unstructured.SetNestedMap(smCopy.Object, status, "status")
		if updated, uErr := c.dynClient.Resource(hibernautGVR).Namespace(dm.Namespace).UpdateStatus(ctx, smCopy, metav1.UpdateOptions{}); uErr == nil && updated != nil {
			sm = updated
		}
	}
	return sm
}
