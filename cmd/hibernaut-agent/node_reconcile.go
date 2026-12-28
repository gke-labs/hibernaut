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
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"math"
	"net/http"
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
	"k8s.io/apimachinery/pkg/runtime/schema"
	k8stypes "k8s.io/apimachinery/pkg/types"
	"k8s.io/client-go/dynamic/dynamicinformer"
	"k8s.io/client-go/informers"
	"k8s.io/client-go/tools/cache"

	"github.com/gke-labs/hibernaut/pkg/events"
	"github.com/gke-labs/hibernaut/pkg/gang"
	"github.com/gke-labs/hibernaut/pkg/gcsstore"
	"github.com/gke-labs/hibernaut/pkg/internalauth"
	"github.com/gke-labs/hibernaut/pkg/metrics"
	"github.com/gke-labs/hibernaut/pkg/workload"
)

func (a *HibernautAgent) triggerReconcile() {
	if a == nil || a.reconcileWakeCh == nil {
		return
	}
	select {
	case a.reconcileWakeCh <- struct{}{}:
	default:
	}
}

func (a *HibernautAgent) startInformers(ctx context.Context) {
	if a == nil || a.clientset == nil || a.cfg == nil || strings.TrimSpace(a.cfg.NodeName) == "" {
		return
	}
	if a.reconcileWakeCh == nil {
		a.reconcileWakeCh = make(chan struct{}, 1)
	}
	nodeFieldSelector := "spec.nodeName=" + strings.TrimSpace(a.cfg.NodeName)
	kubeFactory := informers.NewSharedInformerFactoryWithOptions(
		a.clientset,
		2*time.Minute,
		informers.WithTweakListOptions(func(opts *metav1.ListOptions) {
			opts.FieldSelector = nodeFieldSelector
		}),
	)
	podInf := kubeFactory.Core().V1().Pods()
	a.podLister = podInf.Lister()
	a.podInformerSynced = podInf.Informer().HasSynced
	_, _ = podInf.Informer().AddEventHandler(cache.ResourceEventHandlerFuncs{
		AddFunc: func(obj interface{}) {
			a.gangMgr.onPodEvent(ctx, obj)
			a.triggerReconcile()
		},
		UpdateFunc: func(oldObj, newObj interface{}) {
			a.gangMgr.onPodEvent(ctx, newObj)
			if onlyGangDirectiveChanged(oldObj, newObj) {
				return
			}
			a.triggerReconcile()
		},
		DeleteFunc: func(obj interface{}) {
			a.evictPodRuntimeNameCache(obj)
			a.evictPodWorkloadStateMemo(obj)
			a.gangMgr.onPodDelete(obj)
			a.triggerReconcile()
		},
	})
	kubeFactory.Start(ctx.Done())

	if a.dynClient != nil {
		dynFactory := dynamicinformer.NewFilteredDynamicSharedInformerFactory(a.dynClient, 2*time.Minute, corev1.NamespaceAll, nil)
		smInf := dynFactory.ForResource(hibernautGVR)
		a.hibernautLister = smInf.Lister()
		a.hibernautInformerSynced = smInf.Informer().HasSynced
		_, _ = smInf.Informer().AddEventHandler(a.hibernautInformerEventHandler())
		dynFactory.Start(ctx.Done())
	}
}

type hibernautWakeFields struct {
	generation               int64
	deleting                 bool
	triggerPreemption        string
	purgeOnDelete            string
	maxSnapshotAge           string
	kueuePreempted           string
	phase                    string
	currentNode              string
	targetNode               string
	activePod                string
	activePodUID             string
	inProgressSnapshotID     string
	inProgressSnapshotBucket string
	captureDeadline          string
	lastSnapshotID           string
	snapshotBucket           string
	previousSnapshotID       string
	previousSnapshotBucket   string
	restoreTargetSnapshotID  string
	exhaustedSnapshotID      string
	kueueEvicted             bool
	collision                bool
}

func unwrapUnstructuredObj(obj interface{}) *unstructured.Unstructured {
	if obj == nil {
		return nil
	}
	if u, ok := obj.(*unstructured.Unstructured); ok {
		return u
	}
	if d, ok := obj.(cache.DeletedFinalStateUnknown); ok {
		if u, ok := d.Obj.(*unstructured.Unstructured); ok {
			return u
		}
	}
	return nil
}

func extractHibernautWakeFields(sm *unstructured.Unstructured) hibernautWakeFields {
	if sm == nil {
		return hibernautWakeFields{}
	}
	anns := sm.GetAnnotations()
	phase, _, _ := unstructured.NestedString(sm.Object, "status", "phase")
	curNode, _, _ := unstructured.NestedString(sm.Object, "status", "currentNode")
	targetNode, _, _ := unstructured.NestedString(sm.Object, "status", "targetNode")
	activePod, _, _ := unstructured.NestedString(sm.Object, "status", "activePod")
	activePodUID, _, _ := unstructured.NestedString(sm.Object, "status", "activePodUID")
	inProgID, _, _ := unstructured.NestedString(sm.Object, "status", "inProgressSnapshotID")
	inProgBkt, _, _ := unstructured.NestedString(sm.Object, "status", "inProgressSnapshotBucket")
	capDeadline, _, _ := unstructured.NestedString(sm.Object, "status", "captureDeadline")
	lastSnapID, _, _ := unstructured.NestedString(sm.Object, "status", "lastSnapshotID")
	snapBkt, _, _ := unstructured.NestedString(sm.Object, "status", "snapshotBucket")
	prevSnapID, _, _ := unstructured.NestedString(sm.Object, "status", "previousSnapshotID")
	prevSnapBkt, _, _ := unstructured.NestedString(sm.Object, "status", "previousSnapshotBucket")
	restoreTarget, _, _ := unstructured.NestedString(sm.Object, "status", "restoreTargetSnapshotID")
	exhaustedID, _, _ := unstructured.NestedString(sm.Object, "status", "exhaustedSnapshotID")
	kueueEvicted, _, _ := unstructured.NestedBool(sm.Object, "status", "kueueEvicted")
	collision, _, _ := unstructured.NestedBool(sm.Object, "status", "collision")
	return hibernautWakeFields{
		generation:               sm.GetGeneration(),
		deleting:                 sm.GetDeletionTimestamp() != nil,
		triggerPreemption:        strings.TrimSpace(anns[annTriggerPreemption]),
		purgeOnDelete:            strings.TrimSpace(anns[workload.AnnotationPurgeOnDelete]),
		maxSnapshotAge:           strings.TrimSpace(anns[workload.AnnotationMaxSnapshotAge]),
		kueuePreempted:           strings.TrimSpace(anns[workload.AnnotationKueuePreempted]),
		phase:                    strings.TrimSpace(phase),
		currentNode:              strings.TrimSpace(curNode),
		targetNode:               strings.TrimSpace(targetNode),
		activePod:                strings.TrimSpace(activePod),
		activePodUID:             strings.TrimSpace(activePodUID),
		inProgressSnapshotID:     strings.TrimSpace(inProgID),
		inProgressSnapshotBucket: strings.TrimSpace(inProgBkt),
		captureDeadline:          strings.TrimSpace(capDeadline),
		lastSnapshotID:           strings.TrimSpace(lastSnapID),
		snapshotBucket:           strings.TrimSpace(snapBkt),
		previousSnapshotID:       strings.TrimSpace(prevSnapID),
		previousSnapshotBucket:   strings.TrimSpace(prevSnapBkt),
		restoreTargetSnapshotID:  strings.TrimSpace(restoreTarget),
		exhaustedSnapshotID:      strings.TrimSpace(exhaustedID),
		kueueEvicted:             kueueEvicted,
		collision:                collision,
	}
}

func (a *HibernautAgent) hasLocalPodForHibernaut(ns, name string) bool {
	name = strings.TrimSpace(name)
	if a == nil || a.podLister == nil || name == "" {
		return false
	}
	if a.podInformerSynced != nil && !a.podInformerSynced() {
		return false
	}
	pods, err := a.podLister.Pods(ns).List(labels.SelectorFromSet(labels.Set{labelEnabled: "true"}))
	if err != nil {
		return false
	}
	nodeName := a.effectiveNodeName()
	for _, p := range pods {
		if p == nil {
			continue
		}
		if nodeName != "" && strings.TrimSpace(p.Spec.NodeName) != nodeName {
			continue
		}
		if !isHibernautManagedPod(p) {
			continue
		}
		if strings.TrimSpace(p.Annotations[annMigrationName]) == name {
			return true
		}
		if target, ok := resolvePodMigrationTarget(p); ok && target.HibernautName == name {
			return true
		}
	}
	return false
}

func (a *HibernautAgent) isHibernautRelevantToNode(sm *unstructured.Unstructured) bool {
	if a == nil || sm == nil {
		return false
	}
	nodeName := a.effectiveNodeName()
	if nodeName != "" {
		if curNode, _, _ := unstructured.NestedString(sm.Object, "status", "currentNode"); strings.TrimSpace(curNode) == nodeName {
			return true
		}
		if targetNode, _, _ := unstructured.NestedString(sm.Object, "status", "targetNode"); strings.TrimSpace(targetNode) == nodeName {
			return true
		}
	}
	return a.hasLocalPodForHibernaut(sm.GetNamespace(), sm.GetName())
}

func (a *HibernautAgent) shouldWakeOnHibernautAdd(obj interface{}) bool {
	sm := unwrapUnstructuredObj(obj)
	if sm == nil {
		return false
	}
	return a.isHibernautRelevantToNode(sm)
}

func (a *HibernautAgent) shouldWakeOnHibernautUpdate(oldObj, newObj interface{}) bool {
	oldSM := unwrapUnstructuredObj(oldObj)
	newSM := unwrapUnstructuredObj(newObj)
	if newSM == nil {
		return oldSM != nil && a.isHibernautRelevantToNode(oldSM)
	}
	relevant := a.isHibernautRelevantToNode(newSM) || (oldSM != nil && a.isHibernautRelevantToNode(oldSM))
	if !relevant {
		return false
	}
	if oldSM == nil {
		return true
	}
	return extractHibernautWakeFields(oldSM) != extractHibernautWakeFields(newSM)
}

func (a *HibernautAgent) shouldWakeOnHibernautDelete(obj interface{}) bool {
	sm := unwrapUnstructuredObj(obj)
	if sm == nil {
		return false
	}
	return a.isHibernautRelevantToNode(sm)
}

func (a *HibernautAgent) evictPodWorkloadStateMemo(obj interface{}) {
	if a == nil || obj == nil {
		return
	}
	pod, ok := obj.(*corev1.Pod)
	if !ok {
		tombstone, isTombstone := obj.(cache.DeletedFinalStateUnknown)
		if !isTombstone {
			return
		}
		pod, ok = tombstone.Obj.(*corev1.Pod)
		if !ok || pod == nil {
			return
		}
	}
	uid := strings.TrimSpace(string(pod.UID))
	if uid == "" {
		return
	}
	a.mu.Lock()
	delete(a.healthyResetPersisted, uid)
	delete(a.healthyResetBackoff, uid)
	delete(a.healthyResetBaseline, uid)
	resetJob := a.cancelHealthyResetLocked(uid)
	if !a.activeRestores[uid] {
		delete(a.restoreAttemptEpochs, uid)
	}
	a.mu.Unlock()
	a.finishCanceledHealthyReset(resetJob)
}

func (a *HibernautAgent) hibernautInformerEventHandler() cache.ResourceEventHandler {
	return cache.ResourceEventHandlerFuncs{
		AddFunc: func(obj interface{}) {
			if a.shouldWakeOnHibernautAdd(obj) {
				a.triggerReconcile()
			}
		},
		UpdateFunc: func(oldObj, newObj interface{}) {
			if a.shouldWakeOnHibernautUpdate(oldObj, newObj) {
				a.triggerReconcile()
			}
		},
		DeleteFunc: func(obj interface{}) {
			if a.shouldWakeOnHibernautDelete(obj) {
				a.triggerReconcile()
			}
		},
	}
}

func (a *HibernautAgent) getCachedHibernaut(ctx context.Context, ns, name string) (*unstructured.Unstructured, error) {
	if a != nil && a.hibernautLister != nil && a.hibernautInformerSynced != nil && a.hibernautInformerSynced() {
		obj, err := a.hibernautLister.ByNamespace(ns).Get(name)
		if err != nil {
			return nil, err
		}
		if sm, ok := obj.(*unstructured.Unstructured); ok && sm != nil {
			return sm.DeepCopy(), nil
		}
	}
	if a == nil || a.dynClient == nil {
		return nil, fmt.Errorf("dynamic client unavailable")
	}
	return a.dynClient.Resource(hibernautGVR).Namespace(ns).Get(ctx, name, metav1.GetOptions{})
}

func (a *HibernautAgent) pollLoop(ctx context.Context) {
	preemptTicker := time.NewTicker(500 * time.Millisecond)
	defer preemptTicker.Stop()
	reconcileTicker := time.NewTicker(2 * time.Second)
	defer reconcileTicker.Stop()
	gcTicker := time.NewTicker(30 * time.Second)
	defer gcTicker.Stop()
	kubeletTicker := time.NewTicker(5 * time.Minute)
	defer kubeletTicker.Stop()

	a.reconcileNode(ctx)
	for {
		select {
		case <-ctx.Done():
			return
		case <-a.reconcileWakeCh:
			a.reconcileNode(ctx)
		case <-reconcileTicker.C:
			a.reconcileNode(ctx)
		case <-preemptTicker.C:
			hasInformers := a.podInformerSynced != nil && a.podInformerSynced()
			gcePreempt := a.checkGCEPreemption(ctx)
			if gcePreempt {
				a.latchPreemptionDetectedAt()
				a.gangMgr.notifyPreemption(ctx, a.gcePreemptionGangCutReason())
			}
			if !hasInformers || gcePreempt {
				a.reconcileNode(ctx)
			}
		case <-gcTicker.C:
			a.gcOrphanLocalArtifacts(ctx, 60*time.Second)
		case <-kubeletTicker.C:
			// Periodically re-check GracefulNodeShutdown config so nodes that
			// skipped kubelet patching during cold scale-up are remediated once idle.
			a.ensureNodeKubeletGracefulShutdown(ctx)
		}
	}
}

func (a *HibernautAgent) cancelAllInflightDownloadsOnPreemption() {
	if a == nil {
		return
	}
	var cancels []context.CancelFunc
	a.dlMu.Lock()
	for _, entry := range a.inflightDownloads {
		if entry != nil && entry.cancel != nil {
			cancels = append(cancels, entry.cancel)
		}
	}
	a.dlMu.Unlock()
	for _, fn := range cancels {
		fn()
	}
	if a.gcsClient != nil && a.cfg != nil && strings.TrimSpace(a.cfg.Storage.BasePath) != "" {
		a.gcsClient.AbortOrphanLiveTails(a.cfg.Storage.BasePath, nil, 0, a.log)
		if strings.TrimSpace(a.localBucket) != "" && strings.TrimSpace(a.localBucket) != a.gcsClient.Bucket {
			a.clientForPodAndBucket(nil, a.localBucket).AbortOrphanLiveTails(a.cfg.Storage.BasePath, nil, 0, a.log)
		}
	}
}

func (a *HibernautAgent) getRestoredSnapshotID(uid string) string {
	if a == nil || uid == "" {
		return ""
	}
	a.mu.Lock()
	defer a.mu.Unlock()
	return strings.TrimSpace(a.restoredSnapshotID[uid])
}

// resolveRestoredSnapshotIDFromCR performs a side-effect-free read of the live Hibernaut CR
// to recover the restored snapshot ID without issuing GCS calls or mutating download/log state.
func (a *HibernautAgent) resolveRestoredSnapshotIDFromCR(ctx context.Context, pod *corev1.Pod) string {
	if a == nil || pod == nil {
		return ""
	}
	target, ok := resolvePodMigrationTarget(pod)
	if !ok || target.HibernautName == "" {
		return ""
	}
	sm, err := a.getCachedHibernaut(ctx, pod.Namespace, target.HibernautName)
	if err != nil || sm == nil {
		return ""
	}
	exhaustedSnap, _, _ := unstructured.NestedString(sm.Object, "status", "exhaustedSnapshotID")
	exhaustedSnap = strings.TrimSpace(exhaustedSnap)
	incompatSnapIDs, _, _ := unstructured.NestedStringSlice(sm.Object, "status", "incompatibleSnapshotIDs")
	isUsable := func(id string) bool {
		id = strings.TrimSpace(id)
		if id == "" || strings.HasPrefix(id, pendingRestorePrefix) || !gcsstore.IsValidSnapshotID(id) {
			return false
		}
		if exhaustedSnap != "" && id == exhaustedSnap {
			return false
		}
		if slices.Contains(incompatSnapIDs, id) {
			return false
		}
		return true
	}
	if activeSnap, _, _ := unstructured.NestedString(sm.Object, "status", "activeRestoreSnapshotID"); strings.TrimSpace(activeSnap) != "" {
		if isUsable(activeSnap) {
			return strings.TrimSpace(activeSnap)
		}
		return ""
	}
	if restoreTarget, _, _ := unstructured.NestedString(sm.Object, "status", "restoreTargetSnapshotID"); strings.TrimSpace(restoreTarget) != "" {
		if isUsable(restoreTarget) {
			return strings.TrimSpace(restoreTarget)
		}
		return ""
	}
	if lastSnap, _, _ := unstructured.NestedString(sm.Object, "status", "lastSnapshotID"); isUsable(lastSnap) {
		return strings.TrimSpace(lastSnap)
	}
	return ""
}

func (a *HibernautAgent) resolveRetryRestoreDoneSnapshotID(ctx context.Context, pod *corev1.Pod, restoreID, cachedSnap string) string {
	if id := strings.TrimSpace(cachedSnap); id != "" && !strings.HasPrefix(id, pendingRestorePrefix) {
		return id
	}
	trimmed := strings.TrimSpace(restoreID)
	isPending := strings.HasPrefix(trimmed, pendingRestorePrefix)
	podInfoID := a.readRestoredSnapshotIDFromPodInfo(ctx, pod)
	if podInfoID != "" || isPending {
		crSnap := a.resolveRestoredSnapshotIDFromCR(ctx, pod)
		if podInfoID != "" {
			if crSnap != "" && podInfoID == crSnap {
				return podInfoID
			}
			a.log.Info("Ignoring pod-info.json restored_from because it does not match Hibernaut CR status",
				"pod", pod.Name, "namespace", pod.Namespace, "podInfoSnapshotID", podInfoID, "crSnapshotID", crSnap)
		}
		if isPending {
			// Never derive retry snapshot IDs by stripping the pending: prefix, because an N-1
			// rollback or pending capture abandonment means the pending: annotation holds the
			// abandoned snapshot ID rather than the snapshot actually restored.
			return crSnap
		}
	}
	return trimmed
}

func (a *HibernautAgent) maybeRetryMarkPodRestoreDone(ctx context.Context, pod *corev1.Pod, restoreID string) {
	if a == nil || pod == nil || pod.Annotations[annRestoreDone] == "true" {
		return
	}
	uid := string(pod.UID)
	now := time.Now()
	a.mu.Lock()
	if a.activeRestores[uid] || a.restoreDoneInFlight[uid] {
		a.mu.Unlock()
		return
	}
	if a.lastRestoreDoneRetry == nil {
		a.lastRestoreDoneRetry = make(map[string]time.Time)
	}
	if last := a.lastRestoreDoneRetry[uid]; !last.IsZero() && now.Sub(last) < 10*time.Second {
		a.mu.Unlock()
		return
	}
	if a.restoreDoneInFlight == nil {
		a.restoreDoneInFlight = make(map[string]bool)
	}
	cachedSnap := strings.TrimSpace(a.restoredSnapshotID[uid])
	a.lastRestoreDoneRetry[uid] = now
	a.restoreDoneInFlight[uid] = true
	a.mu.Unlock()
	go func(p *corev1.Pod, rawRestoreID, knownSnap string) {
		defer func() {
			a.mu.Lock()
			delete(a.restoreDoneInFlight, uid)
			a.mu.Unlock()
		}()
		rCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), 5*time.Second)
		defer cancel()
		snapID := a.resolveRetryRestoreDoneSnapshotID(rCtx, p, rawRestoreID, knownSnap)
		if strings.HasPrefix(strings.TrimSpace(rawRestoreID), pendingRestorePrefix) && snapID == "" {
			a.log.V(1).Info("Skipping markPodRestoreDone retry because pending restore snapshot ID is not yet resolved",
				"pod", p.Name, "namespace", p.Namespace)
			return
		}
		if a.markPodRestoreDone(rCtx, p, snapID) && snapID != "" && uid != "" {
			a.mu.Lock()
			if a.restoredSnapshotID == nil {
				a.restoredSnapshotID = make(map[string]string)
			}
			a.restoredSnapshotID[uid] = snapID
			a.mu.Unlock()
		}
	}(pod.DeepCopy(), restoreID, cachedSnap)
}

// maybeKeepGCSConnectionsWarm refreshes the WIF token cache and keeps HTTP/1.1 TLS
// keep-alive connections warm across all sharded GCS transports every 45s (within the
// 90s IdleConnTimeout) while at least one non-terminal Hibernaut-managed Pod is on this node.
func (a *HibernautAgent) maybeKeepGCSConnectionsWarm(ctx context.Context, pods []corev1.Pod) {
	if a == nil || a.gcsClient == nil || ctx.Err() != nil || a.hasAnyActiveCapture() {
		return
	}
	var targetPod *corev1.Pod
	for i := range pods {
		if pods[i].Status.Phase == corev1.PodRunning && isHibernautManagedPod(&pods[i]) && !a.isUnsupportedPod(&pods[i]) {
			targetPod = &pods[i]
			break
		}
	}
	if targetPod == nil {
		for i := range pods {
			if isPodNonTerminal(&pods[i]) && isHibernautManagedPod(&pods[i]) && !a.isUnsupportedPod(&pods[i]) {
				targetPod = &pods[i]
				break
			}
		}
	}
	if targetPod == nil {
		return
	}
	refreshZone := len(a.effectiveBucketsByZone()) > 0
	if a.gcsClient == nil && !refreshZone {
		return
	}
	now := time.Now()
	a.mu.Lock()
	if a.gcsPrewarmInFlight || (!a.lastGCSPoolPrewarmAt.IsZero() && now.Sub(a.lastGCSPoolPrewarmAt) < 45*time.Second) {
		a.mu.Unlock()
		return
	}
	a.gcsPrewarmInFlight = true
	a.lastGCSPoolPrewarmAt = now
	a.mu.Unlock()

	var warmSM *unstructured.Unstructured
	if len(a.effectiveBucketsByQueue()) > 0 {
		if target, ok := resolvePodMigrationTarget(targetPod); ok && target.HibernautName != "" {
			warmLookupCtx, cancelWarmLookup := context.WithTimeout(ctx, 2*time.Second)
			if sm, err := a.getCachedHibernaut(warmLookupCtx, targetPod.Namespace, target.HibernautName); err == nil {
				warmSM = sm
			}
			cancelWarmLookup()
		}
	}
	warmClient := a.uploadClientForPodAndBucket(targetPod, a.selectUploadBucketForHibernaut(targetPod, warmSM))
	if warmClient == nil && !refreshZone {
		a.mu.Lock()
		a.gcsPrewarmInFlight = false
		a.mu.Unlock()
		return
	}

	go func() {
		defer func() {
			a.mu.Lock()
			a.gcsPrewarmInFlight = false
			a.mu.Unlock()
		}()
		warmCtx, cancel := context.WithTimeout(ctx, 6*time.Second)
		defer cancel()
		if refreshZone {
			// Refresh cached node zone off the preemption capture path on cooldown expiry.
			_ = a.resolveNodeZone(warmCtx)
		}
		if warmClient == nil {
			return
		}
		warmConns := max(128, min(384, warmClient.Concurrency))
		if err := warmClient.PrewarmConnections(warmCtx, warmConns); err != nil && warmCtx.Err() == nil {
			a.log.V(1).Info("Periodic GCS connection pool keep-warm skipped", "bucket", warmClient.Bucket, "error", err)
		}
	}()
}

func (a *HibernautAgent) latchPreemptionDetectedAt() {
	if a == nil {
		return
	}
	a.mu.Lock()
	if a.preemptionDetectedAt.IsZero() {
		a.preemptionDetectedAt = time.Now()
	}
	a.mu.Unlock()
}

func (a *HibernautAgent) reconcileNode(ctx context.Context) {
	gcePreempted := a.checkGCEPreemption(ctx)
	hostShuttingDown := !gcePreempted && a.isHostShuttingDown(ctx)
	preempted := gcePreempted || hostShuttingDown
	if preempted {
		a.latchPreemptionDetectedAt()
		a.cordonNodeOnPreemption(ctx, true)
		a.cancelAllInflightDownloadsOnPreemption()
	} else {
		a.mu.Lock()
		a.preemptionDetectedAt = time.Time{}
		a.spotPreempted = false
		a.gcePreemptedTrue = false
		a.gceHostMaintenance = false
		a.shutdownDetailsPending = false
		a.shutdownMaxDuration = 0
		a.shutdownRequestTime = time.Time{}
		a.shutdownDetectedAt = time.Time{}
		a.mu.Unlock()
		a.uncordonNodeIfRebootedAfterPreemption(ctx)
		a.maybeScheduleNodeGPUDriverReport(ctx)
	}
	pods, err := a.listLocalSpotPods(ctx)
	if err != nil {
		return
	}
	nonTerminalCount := 0
	for i := range pods {
		if isPodNonTerminal(&pods[i]) && isHibernautManagedPod(&pods[i]) && !a.isUnsupportedPod(&pods[i]) {
			nonTerminalCount++
		}
	}
	a.syncShutdownInhibitor(nonTerminalCount > 0 || a.hasAnyActiveCapture())
	if !preempted && nonTerminalCount > 0 {
		a.maybeKeepGCSConnectionsWarm(ctx, pods)
	}

	for i := range pods {
		pod := &pods[i]
		if a.refuseUnsupportedAgentPod(pod, "reconcile") {
			continue
		}
		containerName := "trainer"
		if len(pod.Spec.Containers) > 0 && pod.Spec.Containers[0].Name != "" {
			containerName = pod.Spec.Containers[0].Name
		}

		// Step 2d & Step 5: While replacement pod is scheduled onto this node in PodPending
		// (pulling image or running hibernaut-restore-init), pre-stage committed chunks or
		// live-tail newly uploaded chunks from GCS in parallel with container startup.
		if pod.Status.Phase == corev1.PodPending {
			if preempted {
				continue
			}
			restoreID := strings.TrimSpace(pod.Annotations[annRestoreFrom])
			if restoreID != "" && pod.Annotations[annRestoreDone] != "true" && pod.Annotations["hibernaut.gke.io/cold-restarted"] != "true" {
				if strings.HasPrefix(restoreID, pendingRestorePrefix) {
					resolvedID, resolvedBucket, inProgID, inProgBucket, ready, shouldColdFallback := a.resolvePendingRestoreInfo(ctx, pod, restoreID)
					if !ready {
						if inProgID != "" && a.gcsClient != nil && a.isLiveTailEnabled(pod) && a.hasBackgroundStagingHeadroom(pod, inProgID) {
							if authErr := a.verifyAuthorizedRestoreSnapshot(ctx, pod, inProgID); authErr == nil {
								tailClient := a.clientForPodAndBucket(pod, inProgBucket)
								if a.checkPendingRemotePreflight(ctx, pod, tailClient, inProgID, containerName, "livetail") {
									tailClient.EnsureLiveTail(ctx, a.cfg.Storage.BasePath, inProgID, containerName, a.log)
								}
							}
						}
						continue
					}
					if shouldColdFallback {
						if expectedSnap := strings.TrimSpace(strings.TrimPrefix(restoreID, pendingRestorePrefix)); expectedSnap != "" && a.gcsClient != nil {
							a.gcsClient.AbortLiveTail(a.cfg.Storage.BasePath, expectedSnap, containerName, a.log)
						}
						continue
					}
					if resolvedID != "" && a.isPrestageEnabled(pod) && a.hasBackgroundStagingHeadroom(pod, resolvedID) {
						if authErr := a.verifyAuthorizedRestoreSnapshot(ctx, pod, resolvedID); authErr == nil {
							go a.prestageSnapshotAsync(pod.DeepCopy(), resolvedID, resolvedBucket, containerName)
						}
					}
				} else if a.isPrestageEnabled(pod) && a.hasBackgroundStagingHeadroom(pod, restoreID) {
					if authErr := a.verifyAuthorizedRestoreSnapshot(ctx, pod, restoreID); authErr == nil {
						snapBucket := a.resolveCommittedSnapshotBucket(ctx, pod, restoreID)
						go a.prestageSnapshotAsync(pod.DeepCopy(), restoreID, snapBucket, containerName)
					} else {
						a.log.Error(authErr, "Rejected unauthorized prestage snapshot on Pending pod", "pod", pod.Name, "restoreFrom", restoreID)
					}
				}
			}
			continue
		}

		if pod.Status.Phase != corev1.PodRunning {
			if pod.Status.Phase == corev1.PodFailed {
				restoreID := strings.TrimSpace(pod.Annotations[annRestoreFrom])
				if restoreID != "" && pod.Annotations[annRestoreDone] != "true" && pod.Annotations["hibernaut.gke.io/cold-restarted"] != "true" {
					a.maybeHandleFailedShutdownHandoffPod(ctx, pod, containerName, restoreID)
				}
			}
			continue
		}

		if !preempted && pod.DeletionTimestamp == nil && isHibernautManagedPod(pod) {
			a.warmPodRuntimeNameCacheAsync(ctx, pod, containerName)
		}

		restoreID := strings.TrimSpace(pod.Annotations[annRestoreFrom])
		podRestored := pod.Annotations[annRestoreDone] == "true"
		deferExitCheck := false
		if restoreID != "" && !podRestored && pod.Annotations["hibernaut.gke.io/cold-restarted"] != "true" {
			// If the pod already restored (for example after an agent restart or
			// transient markPodRestoreDone error), record live container identity before
			// retrying annRestoreDone and defer exit evaluation on that tick so a healthy
			// RestartCount > 0 pod cannot trigger the legacy unannotated fallback.
			if a.hasInMemoryCompletedRestore(string(pod.UID)) || a.isPodAlreadyRestored(ctx, pod) {
				uid := string(pod.UID)
				a.mu.Lock()
				if a.restoredPods == nil {
					a.restoredPods = make(map[string]bool)
				}
				if a.resumedAt == nil {
					a.resumedAt = make(map[string]time.Time)
				}
				a.restoredPods[uid] = true
				needRestoredAt := a.resumedAt[uid].IsZero()
				a.mu.Unlock()
				if needRestoredAt {
					resolvedTS := a.resolvePodRestoredAt(ctx, pod, nil)
					if resolvedTS.IsZero() {
						resolvedTS = time.Now()
					}
					a.mu.Lock()
					if a.resumedAt[uid].IsZero() {
						a.resumedAt[uid] = resolvedTS
					}
					a.mu.Unlock()
				}
				a.gangMgr.markPodRestoreCompleted(ctx, pod)
				needContainerIdentity := strings.TrimSpace(pod.Annotations[workload.AnnotationRestoredContainer]) == "" &&
					a.getRestoredContainerIdentity(uid) == nil
				if needContainerIdentity {
					if a.ensureRestoredContainerIdentityFromLivePod(ctx, pod, containerName) {
						deferExitCheck = true
					}
				}
				podRestored = true
				a.maybeRetryMarkPodRestoreDone(ctx, pod, restoreID)
			} else {
				if strings.HasPrefix(restoreID, pendingRestorePrefix) {
					resolvedID, _, inProgID, inProgBucket, ready, shouldColdFallback := a.resolvePendingRestoreInfo(ctx, pod, restoreID)
					if !ready {
						a.writePodRestoreHeartbeat(ctx, pod, containerName, "pending_snapshot_commit")
						if !preempted && inProgID != "" && a.gcsClient != nil && a.isLiveTailEnabled(pod) {
							tailClient := a.clientForPodAndBucket(pod, inProgBucket)
							if a.checkPendingRemotePreflight(ctx, pod, tailClient, inProgID, containerName, "livetail") {
								tailClient.EnsureLiveTail(ctx, a.cfg.Storage.BasePath, inProgID, containerName, a.log)
							}
						}
						continue
					}
					if shouldColdFallback {
						expectedSnap := strings.TrimSpace(strings.TrimPrefix(restoreID, pendingRestorePrefix))
						if expectedSnap != "" && a.gcsClient != nil {
							a.gcsClient.AbortLiveTail(a.cfg.Storage.BasePath, expectedSnap, containerName, a.log)
						}
						go a.handlePendingCheckpointFailedFallback(context.Background(), pod.DeepCopy(), expectedSnap)
						continue
					}
					restoreID = resolvedID
				}
				go a.restorePodOnce(ctx, pod.DeepCopy(), restoreID)
				continue
			}
		}
		if restoreID != "" && podRestored && !deferExitCheck {
			if exited, exitCode, exitReason := a.hasRestoredContainerExited(pod, podRestored); exited {
				uid := string(pod.UID)
				cleanRestoreID := a.getRestoredSnapshotID(uid)
				if cleanRestoreID == "" {
					rCtx, cancel := context.WithTimeout(ctx, 3*time.Second)
					cleanRestoreID = a.resolveRetryRestoreDoneSnapshotID(rCtx, pod, restoreID, "")
					cancel()
					if cleanRestoreID != "" && uid != "" {
						a.mu.Lock()
						if a.restoredSnapshotID == nil {
							a.restoredSnapshotID = make(map[string]string)
						}
						a.restoredSnapshotID[uid] = cleanRestoreID
						a.mu.Unlock()
					}
				}
				go a.handleRestoredPodContainerExit(context.Background(), pod.DeepCopy(), cleanRestoreID, exitCode, exitReason, preempted)
				continue
			}
		}

		trigger := preempted
		reason := "GCESpotPreemption"
		if hostShuttingDown && !gcePreempted {
			reason = "GracefulNodeShutdown"
		}
		if !trigger && pod.Annotations[annTriggerPreemption] == "true" {
			trigger = true
			reason = "SimulatedPreemption"
		}
		if !trigger {
			var cachedSM *unstructured.Unstructured
			if target, ok := resolvePodMigrationTarget(pod); ok {
				if sm, err := a.getCachedHibernaut(ctx, pod.Namespace, target.HibernautName); err == nil {
					cachedSM = sm
					if sm.GetAnnotations()[annTriggerPreemption] == "true" {
						trigger = true
						reason = "SimulatedPreemption"
					}
				}
			}
			if !trigger && a.maybeTriggerPlannedFlexStartCapture(ctx, pod, cachedSM) {
				trigger = true
				reason = reasonFlexStartPlannedHandoff
			}
		}

		if trigger {
			go a.capturePodOnce(context.Background(), pod, reason)
		} else {
			a.inspectRunningPodCuInterposeVersionSkew(ctx, pod, containerName)
			a.ensureRunningStatus(ctx, pod)
		}
	}
	var sweptResetCancels []context.CancelFunc
	var seenUIDs map[string]struct{}
	buildSeenUIDs := func() map[string]struct{} {
		if seenUIDs == nil {
			seenUIDs = make(map[string]struct{}, len(pods))
			for i := range pods {
				if uid := string(pods[i].UID); uid != "" {
					seenUIDs[uid] = struct{}{}
				}
			}
		}
		return seenUIDs
	}
	a.mu.Lock()
	if len(a.restoredSnapshotID) > 0 || len(a.plannedTermTriggered) > 0 || len(a.healthyResetPersisted) > 0 || len(a.healthyResetBackoff) > 0 || len(a.healthyResetBaseline) > 0 || len(a.healthyResetInFlight) > 0 || len(a.restoreAttemptEpochs) > 0 {
		seenUIDs = buildSeenUIDs()
		for uid := range a.restoredSnapshotID {
			if _, ok := seenUIDs[uid]; !ok && !a.activeRestores[uid] && !a.restoreDoneInFlight[uid] {
				delete(a.restoredSnapshotID, uid)
			}
		}
		for uid := range a.healthyResetPersisted {
			if _, ok := seenUIDs[uid]; !ok {
				delete(a.healthyResetPersisted, uid)
			}
		}
		for uid := range a.healthyResetBackoff {
			if _, ok := seenUIDs[uid]; !ok {
				delete(a.healthyResetBackoff, uid)
			}
		}
		for uid := range a.healthyResetBaseline {
			if _, ok := seenUIDs[uid]; !ok {
				delete(a.healthyResetBaseline, uid)
			}
		}
		for uid := range a.healthyResetInFlight {
			if _, ok := seenUIDs[uid]; !ok {
				if job := a.cancelHealthyResetLocked(uid); job != nil && job.cancel != nil {
					sweptResetCancels = append(sweptResetCancels, job.cancel)
				}
			}
		}
		for uid := range a.restoreAttemptEpochs {
			if _, ok := seenUIDs[uid]; !ok && !a.activeRestores[uid] {
				delete(a.restoreAttemptEpochs, uid)
			}
		}
		seenKeys := make(map[string]struct{}, len(pods)*2)
		for i := range pods {
			if uid := string(pods[i].UID); uid != "" {
				seenKeys[uid] = struct{}{}
			}
			if target, ok := resolvePodMigrationTarget(&pods[i]); ok && target.HibernautName != "" {
				seenKeys[pods[i].Namespace+"/"+target.HibernautName] = struct{}{}
			}
		}
		nowPrune := a.flexNow()
		for k, termKey := range a.plannedTermTriggered {
			if _, ok := seenKeys[k]; ok || a.activeCaptures[k] != nil {
				continue
			}
			if strings.Contains(k, "/") {
				if parsedTerm, err := time.Parse(time.RFC3339Nano, termKey); err == nil && !nowPrune.After(parsedTerm.Add(5*time.Minute)) {
					continue
				}
			}
			delete(a.plannedTermTriggered, k)
		}
	}
	a.mu.Unlock()
	for _, fn := range sweptResetCancels {
		fn()
	}
	if a.gangMgr != nil {
		a.gangMgr.sweepMissingPods(buildSeenUIDs())
	}
	a.recoverStrandedNVMLCollectorsIfIdle(ctx)
}

const (
	gceShutdownDetailsEndpoint           = "/computeMetadata/v1/instance/shutdown-details/?recursive=true"
	reasonFlexStartPlannedHandoff        = workload.FlexStartPlannedHandoffReason
	flexNodeLookupTimeout                = 500 * time.Millisecond
	labelGKEFlexStart                    = "cloud.google.com/gke-flex-start"
	labelGKEProvisioning                 = "cloud.google.com/gke-provisioning"
	annGKEMachineTerminationDatetime     = "node.gke.io/machine-termination-datetime"
	defaultFlexACPICaptureTimeoutSeconds = 78
	minFlexACPICaptureTimeoutSeconds     = 10
	maxFlexACPICaptureTimeoutSeconds     = 88
	maxPendingStopCaptureBudget          = 300 * time.Second
	pendingStopSafetyMargin              = 10 * time.Second
	minPendingStopCaptureBudget          = 5 * time.Second
	plannedFlexCaptureMargin             = 60 * time.Second
	defaultPlannedGPUCaptureEstimate     = 120 * time.Second
	defaultPlannedCPUCaptureEstimate     = 60 * time.Second
	minPlannedCaptureEstimate            = 15 * time.Second
	maxPlannedCaptureEstimate            = 300 * time.Second
)

type gceShutdownDetails struct {
	stopState        string
	maxDuration      time.Duration
	requestTimestamp time.Time
}

func (a *HibernautAgent) flexNow() time.Time {
	if a != nil && a.flexNowFn != nil {
		return a.flexNowFn()
	}
	return time.Now()
}

func nodeIsFlexStart(node *corev1.Node) bool {
	if node == nil || node.Labels == nil {
		return false
	}
	return strings.TrimSpace(node.Labels[labelGKEFlexStart]) == "true" ||
		strings.TrimSpace(node.Labels[labelGKEProvisioning]) == "flex-start"
}

func (a *HibernautAgent) observeNodeFlexStart(node *corev1.Node) {
	if a == nil || node == nil {
		return
	}
	isFlex := nodeIsFlexStart(node)
	a.flexStartMu.Lock()
	a.isFlexStartNode = isFlex
	a.flexStartResolved = true
	a.flexStartMu.Unlock()
}

func (a *HibernautAgent) nodeLookupContext(ctx context.Context) (context.Context, context.CancelFunc) {
	if ctx == nil {
		return context.WithTimeout(context.Background(), flexNodeLookupTimeout)
	}
	if _, hasDeadline := ctx.Deadline(); !hasDeadline {
		return context.WithTimeout(ctx, flexNodeLookupTimeout)
	}
	return ctx, func() {}
}

func (a *HibernautAgent) nodeMachineTerminationTime(ctx context.Context) (time.Time, bool) {
	if a == nil {
		return time.Time{}, false
	}
	lookupCtx, cancel := a.nodeLookupContext(ctx)
	defer cancel()
	node, err := a.getNode(lookupCtx)
	if err != nil || node == nil || node.Annotations == nil {
		return time.Time{}, false
	}
	raw := strings.TrimSpace(node.Annotations[annGKEMachineTerminationDatetime])
	if raw == "" {
		return time.Time{}, false
	}
	termTime, err := time.Parse(time.RFC3339Nano, raw)
	if err != nil {
		return time.Time{}, false
	}
	return termTime, true
}

func (a *HibernautAgent) isFlexStartHost(ctx context.Context) bool {
	if a == nil {
		return false
	}
	a.flexStartMu.Lock()
	if a.flexStartResolved {
		v := a.isFlexStartNode
		a.flexStartMu.Unlock()
		return v
	}
	a.flexStartMu.Unlock()
	if a.clientset == nil || a.effectiveNodeName() == "" {
		return false
	}
	lookupCtx, cancel := a.nodeLookupContext(ctx)
	defer cancel()
	node, err := a.getNode(lookupCtx)
	if err != nil || node == nil {
		return false
	}
	a.observeNodeFlexStart(node)
	return nodeIsFlexStart(node)
}

func parseShutdownDetailsDuration(raw json.RawMessage) time.Duration {
	trimmed := strings.TrimSpace(string(raw))
	if trimmed == "" || trimmed == "null" {
		return 0
	}
	const maxSeconds = float64(math.MaxInt64) / float64(time.Second)
	var num float64
	if err := json.Unmarshal(raw, &num); err == nil {
		if math.IsNaN(num) || math.IsInf(num, 0) || num <= 0 {
			return 0
		}
		if num >= maxSeconds {
			return time.Duration(math.MaxInt64)
		}
		return time.Duration(num * float64(time.Second))
	}
	var str string
	if err := json.Unmarshal(raw, &str); err != nil {
		return 0
	}
	str = strings.TrimSpace(str)
	if str == "" {
		return 0
	}
	if secs, err := strconv.ParseFloat(str, 64); err == nil {
		if math.IsNaN(secs) || math.IsInf(secs, 0) || secs <= 0 {
			return 0
		}
		if secs >= maxSeconds {
			return time.Duration(math.MaxInt64)
		}
		return time.Duration(secs * float64(time.Second))
	}
	if d, err := time.ParseDuration(str); err == nil && d > 0 {
		return d
	}
	return 0
}

func parseShutdownDetailsTimestamp(raw json.RawMessage) time.Time {
	trimmed := strings.TrimSpace(string(raw))
	if trimmed == "" || trimmed == "null" {
		return time.Time{}
	}
	var epoch int64
	if err := json.Unmarshal(raw, &epoch); err == nil && epoch > 0 {
		return time.Unix(epoch, 0).UTC()
	}
	var str string
	if err := json.Unmarshal(raw, &str); err != nil {
		return time.Time{}
	}
	str = strings.TrimSpace(str)
	if str == "" {
		return time.Time{}
	}
	if ts, err := time.Parse(time.RFC3339Nano, str); err == nil {
		return ts.UTC()
	}
	if epoch, err := strconv.ParseInt(str, 10, 64); err == nil && epoch > 0 {
		return time.Unix(epoch, 0).UTC()
	}
	return time.Time{}
}

func parseGCEShutdownDetails(rawBody string) (gceShutdownDetails, bool) {
	trimmed := strings.TrimSpace(rawBody)
	if trimmed == "" || !strings.HasPrefix(trimmed, "{") {
		return gceShutdownDetails{}, false
	}
	var payload struct {
		StopState        string          `json:"stopState"`
		MaxDuration      json.RawMessage `json:"maxDuration"`
		RequestTimestamp json.RawMessage `json:"requestTimestamp"`
	}
	if err := json.Unmarshal([]byte(trimmed), &payload); err != nil {
		return gceShutdownDetails{}, false
	}
	state := strings.TrimSpace(payload.StopState)
	if state != "PENDING_STOP" {
		return gceShutdownDetails{}, false
	}
	return gceShutdownDetails{
		stopState:        state,
		maxDuration:      parseShutdownDetailsDuration(payload.MaxDuration),
		requestTimestamp: parseShutdownDetailsTimestamp(payload.RequestTimestamp),
	}, true
}

func pendingStopCaptureBudget(maxDuration time.Duration, requestTime, detectedAt, now time.Time) (time.Duration, bool) {
	if maxDuration <= 0 {
		return 0, false
	}
	elapsed := pendingStopElapsed(requestTime, detectedAt, now)
	if elapsed >= maxDuration {
		return minPendingStopCaptureBudget, true
	}
	rem := maxDuration - elapsed - pendingStopSafetyMargin
	return min(max(minPendingStopCaptureBudget, rem), maxPendingStopCaptureBudget), true
}

func pendingStopElapsed(requestTime, detectedAt, now time.Time) time.Duration {
	var elapsed time.Duration
	if !requestTime.IsZero() {
		elapsed = now.Sub(requestTime)
		if elapsed < 0 {
			if !detectedAt.IsZero() && now.After(detectedAt) {
				elapsed = now.Sub(detectedAt)
			} else {
				elapsed = 0
			}
		}
	} else if !detectedAt.IsZero() && now.After(detectedAt) {
		elapsed = now.Sub(detectedAt)
	}
	return elapsed
}

// activePendingStopDeadline returns when a PENDING_STOP VM actually stops, with
// no capture floor or safety margin.
func (a *HibernautAgent) activePendingStopDeadline(now time.Time) (time.Time, bool) {
	if a == nil {
		return time.Time{}, false
	}
	a.mu.Lock()
	pending := a.shutdownDetailsPending && !a.spotPreempted
	maxDur := a.shutdownMaxDuration
	reqTime := a.shutdownRequestTime
	detAt := a.shutdownDetectedAt
	a.mu.Unlock()
	if !pending || maxDur <= 0 {
		return time.Time{}, false
	}
	return now.Add(maxDur - pendingStopElapsed(reqTime, detAt, a.flexNow())), true
}

func (a *HibernautAgent) activePendingStopCaptureBudget() (time.Duration, bool) {
	if a == nil {
		return 0, false
	}
	a.mu.Lock()
	pending := a.shutdownDetailsPending && !a.spotPreempted
	maxDur := a.shutdownMaxDuration
	reqTime := a.shutdownRequestTime
	detAt := a.shutdownDetectedAt
	a.mu.Unlock()
	if !pending || maxDur <= 0 {
		return 0, false
	}
	return pendingStopCaptureBudget(maxDur, reqTime, detAt, a.flexNow())
}

func estimatePodCaptureDuration(pod *corev1.Pod, sm *unstructured.Unstructured) time.Duration {
	if sm != nil && sm.Object != nil {
		if raw, _, _ := unstructured.NestedString(sm.Object, "status", "lastSnapshotDuration"); strings.TrimSpace(raw) != "" {
			if d, err := time.ParseDuration(strings.TrimSpace(raw)); err == nil && d > 0 {
				return min(max(d, minPlannedCaptureEstimate), maxPlannedCaptureEstimate)
			}
		}
	}
	if workload.PodRequestsGPUs(pod) {
		return defaultPlannedGPUCaptureEstimate
	}
	return defaultPlannedCPUCaptureEstimate
}

// maybeTriggerPlannedFlexStartCapture checks node.gke.io/machine-termination-datetime on
// Flex-Start nodes and fires a one-shot planned handoff at T_term - (estimatedCapture + 60s)
// per (pod UID, deadline) via the existing simulated-preemption path.
func (a *HibernautAgent) maybeTriggerPlannedFlexStartCapture(ctx context.Context, pod *corev1.Pod, sm *unstructured.Unstructured) bool {
	if a == nil || pod == nil || pod.UID == "" || !a.isFlexStartHost(ctx) {
		return false
	}
	lookupCtx, cancel := a.nodeLookupContext(ctx)
	defer cancel()
	node, err := a.getNode(lookupCtx)
	if err != nil || node == nil || node.Annotations == nil {
		return false
	}
	raw := strings.TrimSpace(node.Annotations[annGKEMachineTerminationDatetime])
	if raw == "" {
		return false
	}
	termTime, err := time.Parse(time.RFC3339Nano, raw)
	if err != nil {
		a.flexTermWarnMu.Lock()
		shouldLog := a.flexTermWarnedRaw != raw
		if shouldLog {
			a.flexTermWarnedRaw = raw
		}
		a.flexTermWarnMu.Unlock()
		if shouldLog {
			a.log.Info("Ignoring malformed Flex-Start node machine-termination-datetime annotation",
				"node", node.Name, "annotation", annGKEMachineTerminationDatetime, "value", raw, "error", err)
		}
		return false
	}
	est := estimatePodCaptureDuration(pod, sm)
	lead := est + plannedFlexCaptureMargin
	windowStart := termTime.Add(-lead)
	now := a.flexNow()
	if now.Before(windowStart) {
		return false
	}
	// Skip Pods started or restored after the planned handoff window opened so replacements
	// cannot thrash in a capture loop near node termination.
	if pod.Annotations != nil {
		if rawRestored := strings.TrimSpace(pod.Annotations[workload.AnnotationRestoredAt]); rawRestored != "" {
			if restoredAt, pErr := time.Parse(time.RFC3339Nano, rawRestored); pErr == nil && restoredAt.After(windowStart) {
				return false
			}
		}
	}
	if pod.Status.StartTime != nil && !pod.Status.StartTime.IsZero() && pod.Status.StartTime.Time.After(windowStart) {
		return false
	}
	if pod.Status.StartTime == nil && !pod.CreationTimestamp.IsZero() && pod.CreationTimestamp.Time.After(windowStart) {
		return false
	}
	dedupKey := string(pod.UID)
	if target, ok := resolvePodMigrationTarget(pod); ok && target.HibernautName != "" {
		dedupKey = pod.Namespace + "/" + target.HibernautName
	}
	termKey := termTime.UTC().Format(time.RFC3339Nano)
	a.mu.Lock()
	alreadyTriggered := a.plannedTermTriggered[dedupKey] == termKey
	a.mu.Unlock()
	if alreadyTriggered {
		return false
	}
	if a.gangMgr != nil {
		if rem, _ := a.gangMgr.rollbackCooldownRemaining(string(pod.UID)); rem > 0 {
			return false
		}
	}
	if _, hasRS := workload.FindControllerOwnerRef(pod, workload.KindReplicaSet); hasRS {
		rs, dep, dErr := a.resolveDeploymentForPod(lookupCtx, pod)
		if dErr != nil || dep == nil {
			return false
		}
		if rs != nil && rs.Spec.Replicas != nil && *rs.Spec.Replicas > 1 {
			return false
		}
		if eligible, _ := workload.IsEligibleHibernateDeployment(dep); !eligible {
			return false
		}
	}
	a.mu.Lock()
	if a.plannedTermTriggered == nil {
		a.plannedTermTriggered = make(map[string]string)
	}
	if a.plannedTermTriggered[dedupKey] == termKey {
		a.mu.Unlock()
		return false
	}
	a.plannedTermTriggered[dedupKey] = termKey
	a.mu.Unlock()
	a.log.Info("Triggering planned Flex-Start capture ahead of node machine termination deadline",
		"pod", pod.Name,
		"namespace", pod.Namespace,
		"node", node.Name,
		"terminationTime", termKey,
		"estimatedCapture", est.String(),
		"leadTime", lead.String(),
	)
	return true
}

func isActiveGCEMaintenanceSignal(endpoint, rawBody string) bool {
	val := strings.ToUpper(strings.TrimSpace(rawBody))
	if val == "" || val == "NONE" || val == "FALSE" {
		return false
	}
	switch endpoint {
	case "/computeMetadata/v1/instance/preempted":
		return val == "TRUE"
	case "/computeMetadata/v1/instance/maintenance-event":
		return val == "TERMINATE_ON_HOST_MAINTENANCE"
	case "/computeMetadata/v1/instance/upcoming-maintenance":
		return strings.Contains(val, "TERMINATE_ON_HOST_MAINTENANCE")
	case gceShutdownDetailsEndpoint:
		_, active := parseGCEShutdownDetails(rawBody)
		return active
	default:
		return false
	}
}

func isGCELiveMigrationSignal(endpoint, rawBody string) bool {
	val := strings.ToUpper(strings.TrimSpace(rawBody))
	if val == "" || val == "NONE" || val == "FALSE" {
		return false
	}
	switch endpoint {
	case "/computeMetadata/v1/instance/maintenance-event":
		return val == "MIGRATE_ON_HOST_MAINTENANCE"
	case "/computeMetadata/v1/instance/upcoming-maintenance":
		return !strings.Contains(val, "TERMINATE_ON_HOST_MAINTENANCE") &&
			strings.Contains(val, "MIGRATE_ON_HOST_MAINTENANCE")
	default:
		return false
	}
}

func gceMaintenanceEndpointMetricLabel(endpoint string) string {
	switch endpoint {
	case "/computeMetadata/v1/instance/maintenance-event":
		return "maintenance_event"
	case "/computeMetadata/v1/instance/upcoming-maintenance":
		return "upcoming_maintenance"
	default:
		return "other"
	}
}

func (a *HibernautAgent) recordGCELiveMigrationIgnored(ctx context.Context, endpoint string) {
	if a == nil {
		return
	}
	const fallbackRateLimit = time.Hour
	bootID := a.readCachedHostBootID()
	now := a.flexNow()
	metricLabel := gceMaintenanceEndpointMetricLabel(endpoint)

	a.mu.Lock()
	if a.liveMigrateActive == nil {
		a.liveMigrateActive = make(map[string]bool)
	}
	newlyActive := !a.liveMigrateActive[endpoint]
	a.liveMigrateActive[endpoint] = true

	shouldLog := false
	if a.liveMigrateLoggedBoot == nil {
		a.liveMigrateLoggedBoot = make(map[string]string)
	}
	if a.liveMigrateLoggedAt == nil {
		a.liveMigrateLoggedAt = make(map[string]time.Time)
	}
	lastAt := a.liveMigrateLoggedAt[endpoint]
	if bootID != "" {
		if a.liveMigrateLoggedBoot[endpoint] != bootID || lastAt.IsZero() {
			shouldLog = true
			a.liveMigrateLoggedBoot[endpoint] = bootID
			a.liveMigrateLoggedAt[endpoint] = now
		}
	} else if lastAt.IsZero() || now.Sub(lastAt) >= fallbackRateLimit {
		shouldLog = true
		a.liveMigrateLoggedAt[endpoint] = now
	}
	a.mu.Unlock()

	if newlyActive {
		metrics.Default().RecordGCELiveMigrationIgnored(metricLabel)
		if a.metrics != nil && a.metrics != metrics.Default() {
			a.metrics.RecordGCELiveMigrationIgnored(metricLabel)
		}
	}
	if !shouldLog {
		return
	}
	nodeName := a.effectiveNodeName()
	msg := fmt.Sprintf("Ignoring GCE MIGRATE_ON_HOST_MAINTENANCE signal from %s on node %s (transparent VM live migration does not require cordoning or checkpointing)", endpoint, nodeName)
	a.log.Info(msg, "endpoint", endpoint, "node", nodeName, "bootID", bootID)
	if a.clientset != nil && nodeName != "" {
		cs := a.clientset
		go func() {
			evCtx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
			defer cancel()
			events.Emit(evCtx, cs, "hibernaut-agent", nodeName, corev1.EventTypeNormal, events.ReasonLiveMigrationIgnored, msg, events.RefFromNode(nodeName))
		}()
	}
}

func (a *HibernautAgent) clearGCELiveMigrationActive(endpoint string) {
	if a == nil {
		return
	}
	a.mu.Lock()
	if a.liveMigrateActive != nil {
		delete(a.liveMigrateActive, endpoint)
	}
	a.mu.Unlock()
}

func (a *HibernautAgent) isGCEHostMaintenanceOnly() bool {
	if a == nil {
		return false
	}
	a.mu.Lock()
	defer a.mu.Unlock()
	return a.gceHostMaintenance && !a.gcePreemptedTrue
}

func (a *HibernautAgent) isGCEPendingStopOnly() bool {
	if a == nil {
		return false
	}
	a.mu.Lock()
	defer a.mu.Unlock()
	return a.shutdownDetailsPending && !a.spotPreempted
}

func (a *HibernautAgent) gcePreemptionGangCutReason() string {
	if a.isGCEHostMaintenanceOnly() {
		return gang.CutReasonHostMaintenance
	}
	if a.isGCEPendingStopOnly() {
		return gang.CutReasonNodeShutdown
	}
	return gang.CutReasonSpot
}

func (a *HibernautAgent) checkGCEPreemption(ctx context.Context) bool {
	if a != nil && a.gcsClient != nil && a.gcsClient.IsS3() && gceMetadataBaseURL == "http://169.254.169.254" {
		return false
	}
	base := strings.TrimRight(strings.TrimSpace(gceMetadataBaseURL), "/")
	if base == "" {
		return false
	}
	if ctx == nil {
		ctx = context.Background()
	}
	probeCtx, cancel := context.WithTimeout(ctx, 250*time.Millisecond)
	defer cancel()

	endpoints := []string{
		"/computeMetadata/v1/instance/preempted",
		"/computeMetadata/v1/instance/maintenance-event",
		"/computeMetadata/v1/instance/upcoming-maintenance",
		gceShutdownDetailsEndpoint,
	}
	type probeResult struct {
		endpoint    string
		ok          bool
		active      bool
		liveMigrate bool
		details     gceShutdownDetails
	}
	client := &http.Client{Timeout: 250 * time.Millisecond}
	resCh := make(chan probeResult, len(endpoints))
	for _, ep := range endpoints {
		go func(endpoint string) {
			req, err := http.NewRequestWithContext(probeCtx, http.MethodGet, base+endpoint, nil)
			if err != nil {
				resCh <- probeResult{endpoint: endpoint}
				return
			}
			req.Header.Set("Metadata-Flavor", "Google")
			resp, err := client.Do(req)
			if err != nil {
				resCh <- probeResult{endpoint: endpoint}
				return
			}
			body, _ := io.ReadAll(io.LimitReader(resp.Body, 4096))
			_ = resp.Body.Close()
			if resp.StatusCode != http.StatusOK {
				resCh <- probeResult{endpoint: endpoint}
				return
			}
			raw := string(body)
			if endpoint == gceShutdownDetailsEndpoint {
				details, active := parseGCEShutdownDetails(raw)
				resCh <- probeResult{endpoint: endpoint, ok: true, active: active, details: details}
				return
			}
			active := isActiveGCEMaintenanceSignal(endpoint, raw)
			resCh <- probeResult{
				endpoint:    endpoint,
				ok:          true,
				active:      active,
				liveMigrate: !active && isGCELiveMigrationSignal(endpoint, raw),
			}
		}(ep)
	}

	var sawPendingStop bool
	var pendingDetails gceShutdownDetails
	var liveMigrateEndpoints []string
	var clearMigrateEndpoints []string
	for range endpoints {
		res := <-resCh
		if !res.active {
			if res.ok && (res.endpoint == "/computeMetadata/v1/instance/maintenance-event" || res.endpoint == "/computeMetadata/v1/instance/upcoming-maintenance") {
				if res.liveMigrate {
					liveMigrateEndpoints = append(liveMigrateEndpoints, res.endpoint)
				} else {
					clearMigrateEndpoints = append(clearMigrateEndpoints, res.endpoint)
				}
			}
			continue
		}
		if res.endpoint == gceShutdownDetailsEndpoint {
			sawPendingStop = true
			pendingDetails = res.details
			continue
		}
		cancel()
		if a != nil {
			a.mu.Lock()
			a.spotPreempted = true
			if res.endpoint == "/computeMetadata/v1/instance/preempted" {
				a.gcePreemptedTrue = true
				a.gceHostMaintenance = false
			} else if !a.gcePreemptedTrue && (res.endpoint == "/computeMetadata/v1/instance/maintenance-event" || res.endpoint == "/computeMetadata/v1/instance/upcoming-maintenance") {
				a.gceHostMaintenance = true
			}
			a.mu.Unlock()
		}
		a.latchPreemptionDetectedAt()
		return true
	}
	for _, ep := range clearMigrateEndpoints {
		a.clearGCELiveMigrationActive(ep)
	}
	if sawPendingStop {
		if a != nil {
			now := a.flexNow()
			a.mu.Lock()
			a.shutdownDetailsPending = true
			a.shutdownMaxDuration = pendingDetails.maxDuration
			a.shutdownRequestTime = pendingDetails.requestTimestamp
			if a.shutdownDetectedAt.IsZero() {
				a.shutdownDetectedAt = now
			}
			a.mu.Unlock()
		}
		a.latchPreemptionDetectedAt()
		return true
	}
	for _, ep := range liveMigrateEndpoints {
		a.recordGCELiveMigrationIgnored(ctx, ep)
	}
	return false
}

func (a *HibernautAgent) readCachedHostBootID() string {
	if a == nil {
		return ""
	}
	a.bootIDOnce.Do(func() {
		if raw, err := os.ReadFile(hostBootIDPath); err == nil {
			a.cachedHostBootID = strings.TrimSpace(string(raw))
		}
	})
	return a.cachedHostBootID
}

func (a *HibernautAgent) effectiveBootID(node *corev1.Node) string {
	if cached := a.readCachedHostBootID(); cached != "" {
		return cached
	}
	if node != nil {
		return strings.TrimSpace(node.Status.NodeInfo.BootID)
	}
	return ""
}

func (a *HibernautAgent) cordonNodeOnPreemption(ctx context.Context, preempting bool) {
	nodeName := a.effectiveNodeName()
	if nodeName == "" {
		return
	}
	if cachedBoot := a.readCachedHostBootID(); cachedBoot != "" {
		a.mu.Lock()
		alreadyCordoned := a.cordonedBootID == cachedBoot
		if !preempting {
			alreadyCordoned = alreadyCordoned || a.plannedCordonedBootID == cachedBoot
		}
		a.mu.Unlock()
		if alreadyCordoned {
			return
		}
	}
	node, err := a.clientset.CoreV1().Nodes().Get(ctx, nodeName, metav1.GetOptions{})
	if err != nil {
		return
	}
	bootID := a.effectiveBootID(node)
	recordCordoned := func() {
		a.mu.Lock()
		if preempting {
			if bootID != "" {
				a.cordonedBootID = bootID
			}
			a.uncordonCheckedBoot = false
		} else if bootID != "" {
			a.plannedCordonedBootID = bootID
		}
		a.mu.Unlock()
	}
	if preempting {
		if node.Spec.Unschedulable && node.Annotations["hibernaut.gke.io/preempted-boot-id"] == bootID {
			a.mu.Lock()
			a.cordonedBootID = bootID
			a.uncordonCheckedBoot = false
			a.mu.Unlock()
			return
		}
	} else if node.Spec.Unschedulable {
		recordCordoned()
		return
	}
	if a.useControllerProxy() {
		if _, pErr := a.callControllerAgentAction(ctx, internalauth.AgentActionRequest{
			Action:     internalauth.ActionCordonNode,
			Preempting: preempting,
		}); pErr == nil {
			recordCordoned()
			if preempting {
				a.log.Info("Cordoned preempting Spot node via controller proxy", "node", nodeName, "bootID", bootID)
			} else {
				a.log.Info("Cordoned Flex-Start node for planned handoff via controller proxy", "node", nodeName, "bootID", bootID)
			}
		} else {
			a.log.Error(pErr, "Controller proxy cordonNodeOnPreemption failed", "node", nodeName, "preempting", preempting)
		}
		return
	}
	nodeCopy := node.DeepCopy()
	nodeCopy.Spec.Unschedulable = true
	if preempting {
		if nodeCopy.Annotations == nil {
			nodeCopy.Annotations = map[string]string{}
		}
		nodeCopy.Annotations["hibernaut.gke.io/preempted-at"] = time.Now().UTC().Format(time.RFC3339)
		nodeCopy.Annotations["hibernaut.gke.io/preempted-boot-id"] = bootID
	}
	if _, uErr := a.clientset.CoreV1().Nodes().Update(ctx, nodeCopy, metav1.UpdateOptions{}); uErr == nil {
		recordCordoned()
		if preempting {
			a.log.Info("Cordoned preempting Spot node so replacement pods schedule onto healthy nodes", "node", nodeName, "bootID", bootID)
		} else {
			a.log.Info("Cordoned Flex-Start node for planned handoff so replacement pods schedule onto healthy nodes", "node", nodeName, "bootID", bootID)
		}
	}
}

func isNodeReadyForUncordon(node *corev1.Node) bool {
	if node == nil {
		return false
	}
	if len(node.Status.Conditions) == 0 {
		return true
	}
	for _, cond := range node.Status.Conditions {
		if cond.Type == corev1.NodeReady {
			return cond.Status == corev1.ConditionTrue
		}
	}
	return false
}

func (a *HibernautAgent) uncordonNodeIfRebootedAfterPreemption(ctx context.Context) {
	a.mu.Lock()
	alreadyChecked := a.uncordonCheckedBoot
	a.mu.Unlock()
	if alreadyChecked {
		return
	}
	node, err := a.clientset.CoreV1().Nodes().Get(ctx, a.cfg.NodeName, metav1.GetOptions{})
	if err != nil {
		return
	}
	if !node.Spec.Unschedulable {
		a.mu.Lock()
		a.uncordonCheckedBoot = true
		a.mu.Unlock()
		return
	}
	preemptedAt := strings.TrimSpace(node.Annotations["hibernaut.gke.io/preempted-at"])
	hasPreemptLabel := node.Labels != nil && node.Labels["hibernaut.gke.io/preempting"] == "true"
	if preemptedAt == "" && !hasPreemptLabel {
		a.mu.Lock()
		a.uncordonCheckedBoot = true
		a.mu.Unlock()
		return
	}
	bootID := a.effectiveBootID(node)
	preemptedBootID := strings.TrimSpace(node.Annotations["hibernaut.gke.io/preempted-boot-id"])
	if preemptedBootID != "" && preemptedBootID == bootID {
		return
	}
	if preemptedBootID == "" && preemptedAt != "" {
		if ts, pErr := time.Parse(time.RFC3339, preemptedAt); pErr == nil && time.Since(ts) < 3*time.Minute {
			return
		}
	}
	if !isNodeReadyForUncordon(node) {
		return
	}
	if a.useControllerProxy() {
		if _, pErr := a.callControllerAgentAction(ctx, internalauth.AgentActionRequest{
			Action: internalauth.ActionUncordonNode,
		}); pErr == nil {
			a.mu.Lock()
			a.uncordonCheckedBoot = true
			a.cordonedBootID = ""
			a.plannedCordonedBootID = ""
			a.mu.Unlock()
			a.log.Info("Uncordoned Spot node after post-preemption reboot via controller proxy", "node", a.cfg.NodeName, "newBootID", bootID, "oldBootID", preemptedBootID)
		} else {
			a.log.Error(pErr, "Controller proxy uncordonNodeIfRebootedAfterPreemption failed", "node", a.cfg.NodeName)
		}
		return
	}
	node.Spec.Unschedulable = false
	if node.Labels != nil {
		delete(node.Labels, "hibernaut.gke.io/preempting")
	}
	delete(node.Annotations, "hibernaut.gke.io/preempted-at")
	delete(node.Annotations, "hibernaut.gke.io/preempted-boot-id")
	if _, uErr := a.clientset.CoreV1().Nodes().Update(ctx, node, metav1.UpdateOptions{}); uErr == nil {
		a.mu.Lock()
		a.uncordonCheckedBoot = true
		a.cordonedBootID = ""
		a.plannedCordonedBootID = ""
		a.mu.Unlock()
		a.log.Info("Uncordoned Spot node after post-preemption reboot into healthy instance", "node", a.cfg.NodeName, "newBootID", bootID, "oldBootID", preemptedBootID)
	}
}

func (a *HibernautAgent) listLocalSpotPods(ctx context.Context) ([]corev1.Pod, error) {
	if a != nil && a.podLister != nil && a.podInformerSynced != nil && a.podInformerSynced() {
		cached, err := a.podLister.List(labels.SelectorFromSet(labels.Set{labelEnabled: "true"}))
		if err == nil {
			out := make([]corev1.Pod, 0, len(cached))
			for _, p := range cached {
				if p == nil || p.Spec.NodeName != a.cfg.NodeName {
					continue
				}
				if isHibernautManagedPod(p) {
					out = append(out, *p.DeepCopy())
				}
			}
			return out, nil
		}
	}
	list, err := a.clientset.CoreV1().Pods("").List(ctx, metav1.ListOptions{
		FieldSelector: "spec.nodeName=" + a.cfg.NodeName,
		LabelSelector: labelEnabled + "=true",
	})
	if err != nil {
		return nil, err
	}
	out := make([]corev1.Pod, 0, len(list.Items))
	for i := range list.Items {
		if isHibernautManagedPod(&list.Items[i]) {
			out = append(out, list.Items[i])
		}
	}
	return out, nil
}

func (a *HibernautAgent) isHostShuttingDown(ctx context.Context) bool {
	if schedPath := strings.TrimSpace(hostSystemdShutdownScheduledPath); schedPath != "" {
		if _, err := os.Stat(schedPath); err == nil {
			return true
		}
	}
	baseCtx := ctx
	if baseCtx == nil {
		baseCtx = context.Background()
	}
	probeBase := context.WithoutCancel(baseCtx)
	if a != nil && a.clientset != nil && a.effectiveNodeName() != "" {
		nodeCtx, cancel := context.WithTimeout(probeBase, 1*time.Second)
		node, err := a.clientset.CoreV1().Nodes().Get(nodeCtx, a.effectiveNodeName(), metav1.GetOptions{})
		cancel()
		if err == nil && node != nil {
			if node.DeletionTimestamp != nil {
				return true
			}
			if node.Labels != nil && node.Labels["hibernaut.gke.io/preempting"] == "true" {
				return true
			}
			bootID := a.effectiveBootID(node)
			if bootID != "" && strings.TrimSpace(node.Annotations["hibernaut.gke.io/preempted-boot-id"]) == bootID {
				return true
			}
			for _, taint := range node.Spec.Taints {
				switch strings.TrimSpace(taint.Key) {
				case "karpenter.sh/disrupted",
					"node.kubernetes.io/out-of-service",
					"cloud.google.com/impending-node-termination",
					"cloud.google.com/gke-spot-termination",
					"cloud.google.com/gke-preempted":
					return true
				}
			}
			for _, cond := range node.Status.Conditions {
				if (strings.Contains(strings.ToLower(string(cond.Type)), "preempt") ||
					strings.Contains(strings.ToLower(cond.Reason), "shutdown") ||
					strings.Contains(strings.ToLower(cond.Reason), "preempt")) &&
					cond.Status == corev1.ConditionTrue {
					return true
				}
			}
		}
	}
	if hostSystemStateStoppingFn != nil {
		sysCtx, cancel := context.WithTimeout(probeBase, 2*time.Second)
		stopping := hostSystemStateStoppingFn(sysCtx)
		cancel()
		if stopping {
			return true
		}
	}
	return false
}

const (
	maxFailedHandoffNegCacheEntries = 512
	failedHandoffNegNotFound        = "<notfound>"
	failedHandoffNegUnsynced        = "<unsynced>"
)

func (a *HibernautAgent) getFailedHandoffNegative(uid string) (string, bool) {
	a.mu.Lock()
	defer a.mu.Unlock()
	if a.failedHandoffNegCache == nil {
		return "", false
	}
	val, ok := a.failedHandoffNegCache[uid]
	return val, ok
}

func (a *HibernautAgent) recordFailedHandoffNegative(uid, val string) {
	a.mu.Lock()
	defer a.mu.Unlock()
	if a.failedHandoffNegCache == nil {
		a.failedHandoffNegCache = make(map[string]string)
	}
	if _, exists := a.failedHandoffNegCache[uid]; !exists && len(a.failedHandoffNegCache) >= maxFailedHandoffNegCacheEntries {
		clear(a.failedHandoffNegCache)
	}
	a.failedHandoffNegCache[uid] = val
}

func (a *HibernautAgent) maybeHandleFailedShutdownHandoffPod(ctx context.Context, pod *corev1.Pod, containerName, restoreID string) {
	if a == nil || pod == nil || a.dynClient == nil || pod.UID == "" {
		return
	}
	uid := string(pod.UID)
	a.mu.Lock()
	alreadyHandled := (a.restoredPods != nil && a.restoredPods[uid]) || (a.activeRestores != nil && a.activeRestores[uid])
	a.mu.Unlock()
	if alreadyHandled || a.hasInMemoryCompletedRestore(uid) {
		return
	}
	target, ok := resolvePodMigrationTarget(pod)
	if !ok || target.HibernautName == "" {
		return
	}
	var (
		sm  *unstructured.Unstructured
		err error
	)
	cacheSynced := a.hibernautLister != nil && a.hibernautInformerSynced != nil && a.hibernautInformerSynced()
	if cacheSynced {
		cachedSM, cErr := a.getCachedHibernaut(ctx, pod.Namespace, target.HibernautName)
		if cErr != nil {
			if apierrors.IsNotFound(cErr) {
				a.recordFailedHandoffNegative(uid, failedHandoffNegNotFound)
			}
			return
		}
		rv := strings.TrimSpace(cachedSM.GetResourceVersion())
		if !isAgentShutdownHandoffForPod(cachedSM, pod) {
			if rv != "" {
				a.recordFailedHandoffNegative(uid, "rv:"+rv)
			}
			return
		}
		if neg, hit := a.getFailedHandoffNegative(uid); hit && ((rv != "" && neg == "rv:"+rv) || (rv == "" && neg == failedHandoffNegNotFound)) {
			return
		}
		getCtx, cancel := context.WithTimeout(ctx, 3*time.Second)
		sm, err = a.dynClient.Resource(hibernautGVR).Namespace(pod.Namespace).Get(getCtx, target.HibernautName, metav1.GetOptions{})
		cancel()
		if err != nil {
			if apierrors.IsNotFound(err) {
				negVal := failedHandoffNegNotFound
				if rv != "" {
					negVal = "rv:" + rv
				}
				a.recordFailedHandoffNegative(uid, negVal)
			}
			return
		}
		if !isAgentShutdownHandoffForPod(sm, pod) {
			if rv != "" {
				a.recordFailedHandoffNegative(uid, "rv:"+rv)
			}
			return
		}
	} else {
		if neg, hit := a.getFailedHandoffNegative(uid); hit && (neg == failedHandoffNegNotFound || neg == failedHandoffNegUnsynced) {
			return
		}
		getCtx, cancel := context.WithTimeout(ctx, 3*time.Second)
		sm, err = a.getCachedHibernaut(getCtx, pod.Namespace, target.HibernautName)
		cancel()
		if err != nil {
			if apierrors.IsNotFound(err) {
				a.recordFailedHandoffNegative(uid, failedHandoffNegNotFound)
			}
			return
		}
		if !isAgentShutdownHandoffForPod(sm, pod) {
			a.recordFailedHandoffNegative(uid, failedHandoffNegUnsynced)
			return
		}
	}
	contentUID := strings.TrimSpace(restoreID)
	if strings.HasPrefix(contentUID, pendingRestorePrefix) {
		if targetSnap, _, _ := unstructured.NestedString(sm.Object, "status", "restoreTargetSnapshotID"); strings.TrimSpace(targetSnap) != "" {
			contentUID = strings.TrimSpace(targetSnap)
		} else if lastSnap, _, _ := unstructured.NestedString(sm.Object, "status", "lastSnapshotID"); strings.TrimSpace(lastSnap) != "" {
			contentUID = strings.TrimSpace(lastSnap)
		}
	}
	a.mu.Lock()
	if a.restoredPods == nil {
		a.restoredPods = make(map[string]bool)
	}
	if a.activeRestores == nil {
		a.activeRestores = make(map[string]bool)
	}
	if a.restoredPods[uid] || a.activeRestores[uid] {
		a.mu.Unlock()
		return
	}
	a.activeRestores[uid] = true
	a.restoreWG.Add(1)
	a.mu.Unlock()
	podCopy := pod.DeepCopy()
	_, reason := hasHandoffPodOutlivedStartupWindow(podCopy, containerName, time.Now())
	if reason == "" {
		reason = fmt.Sprintf("kept restore pod %s failed during agent rollout", podCopy.Name)
	}
	go func() {
		defer func() {
			a.mu.Lock()
			delete(a.activeRestores, uid)
			a.restoredPods[uid] = true
			a.mu.Unlock()
			a.restoreWG.Done()
		}()
		a.log.Info("Kept restore handoff pod failed during agent rollout; classifying as interruption",
			"pod", podCopy.Name, "contentUID", contentUID, "reason", reason)
		preemptActive := a.isPreemptionOrShutdownActive(ctx)
		a.handleRestoreAttemptFailureWithShutdown(ctx, podCopy, "", contentUID, containerName, "0s", errors.New(reason), false, preemptActive, false, !preemptActive, false)
	}()
}

func (a *HibernautAgent) hasDetectedPreemption() bool {
	if a == nil {
		return false
	}
	a.mu.Lock()
	defer a.mu.Unlock()
	return !a.preemptionDetectedAt.IsZero()
}

func (a *HibernautAgent) isPreemptionOrShutdownActive(ctx context.Context) bool {
	if a == nil {
		return false
	}
	if a.hasDetectedPreemption() {
		return true
	}
	return a.isHostShuttingDown(ctx)
}

func hasKubeletShutdownDisruption(pod *corev1.Pod) bool {
	if pod == nil {
		return false
	}
	podReason := strings.TrimSpace(pod.Status.Reason)
	if strings.EqualFold(podReason, "Evicted") {
		return false
	}
	if strings.EqualFold(podReason, "TerminationByKubelet") || strings.EqualFold(podReason, "Shutdown") {
		return true
	}
	for _, cond := range pod.Status.Conditions {
		if cond.Status != corev1.ConditionTrue {
			continue
		}
		if strings.EqualFold(strings.TrimSpace(cond.Reason), "TerminationByKubelet") {
			return true
		}
	}
	return false
}

func hasNonShutdownDisruptionCondition(pod *corev1.Pod) bool {
	if pod == nil || hasKubeletShutdownDisruption(pod) {
		return false
	}
	for _, cond := range pod.Status.Conditions {
		if cond.Status != corev1.ConditionTrue {
			continue
		}
		if strings.EqualFold(strings.TrimSpace(cond.Reason), "TerminationByKubelet") {
			continue
		}
		if cond.Type == corev1.DisruptionTarget || cond.Type == corev1.PodConditionType("TerminationTarget") {
			return true
		}
	}
	return false
}

func hasPodTerminationTargetCondition(pod *corev1.Pod) bool {
	if pod == nil || hasKubeletShutdownDisruption(pod) {
		return false
	}
	for _, cond := range pod.Status.Conditions {
		if cond.Status != corev1.ConditionTrue {
			continue
		}
		if cond.Type == corev1.PodConditionType("TerminationTarget") {
			return true
		}
	}
	return false
}

func isAgentKueueShortHexHash(s string) bool {
	if len(s) != 5 {
		return false
	}
	for i := 0; i < len(s); i++ {
		ch := s[i]
		if !((ch >= '0' && ch <= '9') || (ch >= 'a' && ch <= 'f')) {
			return false
		}
	}
	return true
}

func isAgentNonControllerKueueWorkloadOwnerRef(ref metav1.OwnerReference) bool {
	if ref.Controller != nil && *ref.Controller {
		return false
	}
	apiVer := strings.TrimSpace(ref.APIVersion)
	return ref.Kind == "Workload" && (apiVer == "kueue.x-k8s.io" || strings.HasPrefix(apiVer, "kueue.x-k8s.io/"))
}

func agentPodEffectiveOwnerRef(pod *corev1.Pod) *metav1.OwnerReference {
	if pod == nil {
		return nil
	}
	if ctrlRef := metav1.GetControllerOfNoCopy(pod); ctrlRef != nil {
		if ctrlRef.UID != "" && ctrlRef.UID != pod.UID {
			return ctrlRef
		}
		return nil
	}
	for i := range pod.OwnerReferences {
		ref := &pod.OwnerReferences[i]
		if isAgentNonControllerKueueWorkloadOwnerRef(*ref) {
			continue
		}
		if ref.UID != "" && ref.UID != pod.UID {
			return ref
		}
	}
	return nil
}

func matchesAgentPodKueueWorkload(wl *unstructured.Unstructured, pod *corev1.Pod) bool {
	if wl == nil || pod == nil {
		return false
	}
	target, _ := resolvePodMigrationTarget(pod)
	wlLabels := wl.GetLabels()
	wlAnns := wl.GetAnnotations()
	wlJobUID := strings.TrimSpace(wlLabels["kueue.x-k8s.io/job-uid"])
	prebuilt := strings.TrimSpace(pod.Labels[workload.LabelKueuePrebuiltWorkload])
	effRef := agentPodEffectiveOwnerRef(pod)
	var ownerUID k8stypes.UID
	var ownerKind, ownerName string
	if effRef != nil {
		ownerUID = effRef.UID
		ownerKind = effRef.Kind
		ownerName = effRef.Name
	}

	if target.WorkloadKind == "" || target.WorkloadKind == workload.KindPod {
		hasVerifiedOwnerMatch := false
		hasForeignNonPodOwner := false
		hasPodOwnerRef := false
		for _, ref := range wl.GetOwnerReferences() {
			if ref.Kind == workload.KindPod {
				hasPodOwnerRef = true
				if pod.UID != "" && ref.UID != "" {
					if ref.UID == pod.UID || (ownerUID != "" && ref.UID == ownerUID) {
						hasVerifiedOwnerMatch = true
						break
					}
					continue
				}
				if (pod.UID != "" && ref.UID == pod.UID) ||
					(ownerUID != "" && ref.UID == ownerUID) ||
					(pod.Name != "" && ref.Name == pod.Name) {
					hasVerifiedOwnerMatch = true
					break
				}
			} else if ownerUID != "" && ref.UID == ownerUID {
				hasVerifiedOwnerMatch = true
				break
			} else {
				hasForeignNonPodOwner = true
			}
		}
		if hasVerifiedOwnerMatch {
			return true
		}
		pgName := strings.TrimSpace(pod.Labels[workload.LabelKueuePodGroupName])
		if pgName != "" && !hasForeignNonPodOwner {
			foreignJobUID := wlJobUID != "" &&
				wlJobUID != "unknown" &&
				(pod.UID == "" || wlJobUID != string(pod.UID)) &&
				(ownerUID == "" || wlJobUID != string(ownerUID))
			if !foreignJobUID {
				wlName := wl.GetName()
				hasPGMetadata := strings.TrimSpace(wlLabels[workload.LabelKueuePodGroupName]) == pgName ||
					strings.TrimSpace(wlAnns[workload.LabelKueuePodGroupName]) == pgName
				if hasPGMetadata {
					return true
				}
				foreignSinglePodOwner := hasPodOwnerRef && wlJobUID != "unknown"
				if !foreignSinglePodOwner {
					if wlName == pgName {
						return true
					}
					if suffix, ok := strings.CutPrefix(wlName, "pod-"+pgName+"-"); ok && isAgentKueueShortHexHash(suffix) {
						return true
					}
				}
			}
		}
		if prebuilt != "" && wl.GetName() == prebuilt {
			return false
		}
		if wlJobUID != "" {
			if (pod.UID != "" && wlJobUID == string(pod.UID)) ||
				(ownerUID != "" && wlJobUID == string(ownerUID)) {
				return true
			}
		}
		return false
	}

	if prebuilt != "" && wl.GetName() == prebuilt {
		if wlJobUID != "" && (ownerUID == "" || wlJobUID != string(ownerUID)) {
			return false
		}
		for _, ref := range wl.GetOwnerReferences() {
			if ref.UID != "" && ownerUID != "" && ref.UID != ownerUID {
				return false
			}
			if (ref.Kind != "" && ownerKind != "" && ref.Kind != ownerKind) ||
				(ref.Name != "" && ownerName != "" && ref.Name != ownerName) {
				return false
			}
		}
		return true
	}
	if ownerUID != "" && wlJobUID == string(ownerUID) {
		return true
	}
	for _, ref := range wl.GetOwnerReferences() {
		if ownerUID != "" && ref.UID != "" && ref.UID == ownerUID {
			return true
		}
	}
	return false
}

func (a *HibernautAgent) hasLiveKueueWorkloadEvictedForPod(ctx context.Context, pod *corev1.Pod) bool {
	if a == nil || a.dynClient == nil || pod == nil {
		return false
	}
	var items []unstructured.Unstructured
	func() {
		defer func() {
			_ = recover()
		}()
		qCtx, cancel := context.WithTimeout(ctx, time.Second)
		defer cancel()
		for _, gvr := range []schema.GroupVersionResource{kueueWorkloadV1Beta2GVR, kueueWorkloadGVR} {
			if wlList, err := a.dynClient.Resource(gvr).Namespace(pod.Namespace).List(qCtx, metav1.ListOptions{}); err == nil && wlList != nil {
				items = append(items, wlList.Items...)
				break
			}
		}
	}()
	if len(items) == 0 {
		return false
	}
	for i := range items {
		wl := &items[i]
		if wl.GetDeletionTimestamp() != nil || !isUnstructuredConditionTrue(wl, "Evicted") {
			continue
		}
		if matchesAgentPodKueueWorkload(wl, pod) {
			return true
		}
	}
	return false
}

func hasPodDisruptionTargetCondition(pod *corev1.Pod) bool {
	if pod == nil {
		return false
	}
	if hasKubeletShutdownDisruption(pod) {
		return true
	}
	for _, cond := range pod.Status.Conditions {
		if cond.Status != corev1.ConditionTrue {
			continue
		}
		// Standard Kubernetes eviction/preemption stamps DisruptionTarget; upstream Kueue's
		// Pod/PodGroup integration stamps TerminationTarget (for example WorkloadEvictedDueToPreempted).
		if cond.Type == corev1.DisruptionTarget || cond.Type == corev1.PodConditionType("TerminationTarget") {
			return true
		}
	}
	return false
}

func parseAgentPodOrdinal(name string) (int, bool) {
	idx := strings.LastIndexByte(strings.TrimSpace(name), '-')
	if idx <= 0 || idx >= len(name)-1 {
		return 0, false
	}
	ord, err := strconv.Atoi(name[idx+1:])
	if err != nil || ord < 0 {
		return 0, false
	}
	return ord, true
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

func (a *HibernautAgent) hasInMemoryCompletedRestore(podUID string) bool {
	if a == nil || podUID == "" {
		return false
	}
	a.mu.Lock()
	defer a.mu.Unlock()
	return !a.resumedAt[podUID].IsZero()
}

func isUnrestoredPlaceholderPod(pod *corev1.Pod, hasInMemoryRestore bool) bool {
	if pod == nil || hasInMemoryRestore {
		return false
	}
	if strings.TrimSpace(pod.Annotations[annRestoreDone]) != "" {
		return false
	}
	if strings.TrimSpace(pod.Annotations[annRestoreFrom]) != "" {
		return true
	}
	for i := range pod.Spec.Containers {
		for _, arg := range pod.Spec.Containers[i].Command {
			if strings.Contains(arg, "snapshot-restore-proxy") {
				return true
			}
		}
	}
	return false
}
