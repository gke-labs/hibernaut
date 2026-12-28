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
	"fmt"
	"maps"
	"math"
	"reflect"
	"slices"
	"strconv"
	"strings"
	"sync"
	"time"

	appsv1 "k8s.io/api/apps/v1"
	batchv1 "k8s.io/api/batch/v1"
	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/client-go/tools/cache"

	"github.com/gke-labs/hibernaut/pkg/workload"
)

const (
	defaultAsyncDeleteWorkers   = 16
	defaultAsyncDeleteQueueSize = 1024
)

// extractKueueWorkloadEviction inspects a Kueue Workload and returns whether it is
// currently Evicted=True, its eviction reason, and all lookup keys used by
// collectDesiredMigrations / lookupKindPodKueueEviction.
func extractKueueWorkloadEvictionInfo(wl *unstructured.Unstructured) (bool, kueueEvictionInfo) {
	if wl == nil {
		return false, kueueEvictionInfo{}
	}
	conds, _, _ := unstructured.NestedSlice(wl.Object, "status", "conditions")
	for _, raw := range conds {
		cm, ok := raw.(map[string]interface{})
		if !ok {
			continue
		}
		cType, _ := cm["type"].(string)
		cStatus, _ := cm["status"].(string)
		if cType == "Evicted" && cStatus == "True" {
			reason, _ := cm["reason"].(string)
			return true, kueueEvictionInfo{evicted: true, reason: reason}
		}
	}
	return false, kueueEvictionInfo{}
}

func extractKueueWorkloadLookupKeys(wl *unstructured.Unstructured, includeAllPodGroups bool) []string {
	if wl == nil {
		return nil
	}
	ns := wl.GetNamespace()
	wlName := wl.GetName()
	keys := make([]string, 0, 6)
	addKey := func(k string) {
		if k != "" && !slices.Contains(keys, k) {
			keys = append(keys, k)
		}
	}
	addKey(ns + "/workload/" + wlName)

	wlJobUID := ""
	if wlLabels := wl.GetLabels(); wlLabels != nil {
		if jobUID := strings.TrimSpace(wlLabels["kueue.x-k8s.io/job-uid"]); jobUID != "" {
			wlJobUID = jobUID
			if jobUID != "unknown" {
				addKey(ns + "/uid/" + jobUID)
			}
		}
	}
	hasPodOwnerRef := false
	hasForeignNonPodOwner := false
	hasNonPodNonLWSOwner := false
	for _, ref := range wl.GetOwnerReferences() {
		if ref.Kind == workload.KindPod {
			hasPodOwnerRef = true
		} else {
			hasForeignNonPodOwner = true
			if ref.Kind != workload.KindLWS && ref.Kind != workload.KindLeaderWorkerSet {
				hasNonPodNonLWSOwner = true
			}
		}
		addKey(fmt.Sprintf("%s/%s/%s", ns, ref.Kind, ref.Name))
		if ref.UID != "" {
			addKey(fmt.Sprintf("%s/uid/%s", ns, string(ref.UID)))
		}
	}
	if includeAllPodGroups || !hasNonPodNonLWSOwner {
		if wlLabels := wl.GetLabels(); wlLabels != nil {
			if pgName := strings.TrimSpace(wlLabels[workload.LabelKueuePodGroupName]); pgName != "" {
				addKey(ns + "/pod-group/" + pgName)
			}
		}
		if wlAnns := wl.GetAnnotations(); wlAnns != nil {
			if pgName := strings.TrimSpace(wlAnns[workload.LabelKueuePodGroupName]); pgName != "" {
				addKey(ns + "/pod-group/" + pgName)
			}
		}
	}
	allowNameAsPodGroup := !hasForeignNonPodOwner
	if includeAllPodGroups {
		allowNameAsPodGroup = !hasNonPodNonLWSOwner
	}
	isPodGroupWorkload := allowNameAsPodGroup && (wlJobUID == "unknown" || (wlJobUID == "" && !hasPodOwnerRef))
	if isPodGroupWorkload {
		addKey(ns + "/pod-group/" + wlName)
		if pgName, ok := podGroupNameFromKueueWorkloadName(wlName); ok {
			addKey(ns + "/pod-group/" + pgName)
		}
	}
	return keys
}

func extractKueueWorkloadEviction(wl *unstructured.Unstructured) (bool, kueueEvictionInfo, []string) {
	evicted, info := extractKueueWorkloadEvictionInfo(wl)
	if !evicted {
		return false, kueueEvictionInfo{}, nil
	}
	return true, info, extractKueueWorkloadLookupKeys(wl, false)
}

func extractKueueWorkloadOwnerUIDKeys(wl *unstructured.Unstructured) []string {
	if wl == nil {
		return nil
	}
	ns := strings.TrimSpace(wl.GetNamespace())
	var keys []string
	add := func(uid string) {
		uid = strings.TrimSpace(uid)
		if uid == "" || uid == "unknown" {
			return
		}
		k := ns + "/uid/" + uid
		if !slices.Contains(keys, k) {
			keys = append(keys, k)
		}
	}
	if lbls := wl.GetLabels(); lbls != nil {
		add(lbls["kueue.x-k8s.io/job-uid"])
	}
	for _, ref := range wl.GetOwnerReferences() {
		add(string(ref.UID))
	}
	return keys
}

// kueueEvictionIndex incrementally tracks Evicted=True Kueue Workloads and total
// (evicted plus non-evicted) per-owner-UID Workload counts from informer
// Add/Update/Delete callbacks so reconcile passes read evictions and owner-UID
// uniqueness in O(1) without scanning tens of thousands of Workloads per pass.
type kueueEvictionIndex struct {
	mu                  sync.RWMutex
	byWorkload          map[string][]string
	byLookupKey         map[string]map[string]kueueEvictionInfo
	cachedFlat          map[string]kueueEvictionInfo
	snapshotDirty       bool
	ownerUIDsByWorkload map[string][]string
	workloadsByOwnerUID map[string]map[string]struct{}
	cachedOwnerCounts   map[string]int
	ownerCountsDirty    bool
	allKeysByWorkload   map[string][]string
	allByLookupKey      map[string][]*unstructured.Unstructured
}

func kueueWorkloadObjKey(wl *unstructured.Unstructured) string {
	if wl == nil {
		return ""
	}
	return wl.GetNamespace() + "/" + wl.GetName()
}

func (idx *kueueEvictionIndex) Reset() {
	if idx == nil {
		return
	}
	idx.mu.Lock()
	idx.byWorkload = nil
	idx.byLookupKey = nil
	idx.cachedFlat = nil
	idx.snapshotDirty = false
	idx.ownerUIDsByWorkload = nil
	idx.workloadsByOwnerUID = nil
	idx.cachedOwnerCounts = nil
	idx.ownerCountsDirty = false
	idx.allKeysByWorkload = nil
	idx.allByLookupKey = nil
	idx.mu.Unlock()
}

func (idx *kueueEvictionIndex) removeAllLocked(wlKey string) {
	oldKeys, existed := idx.allKeysByWorkload[wlKey]
	if !existed {
		return
	}
	delete(idx.allKeysByWorkload, wlKey)
	for _, lk := range oldKeys {
		list := idx.allByLookupKey[lk]
		for i, cur := range list {
			if kueueWorkloadObjKey(cur) == wlKey {
				list = append(list[:i], list[i+1:]...)
				break
			}
		}
		if len(list) == 0 {
			delete(idx.allByLookupKey, lk)
		} else {
			idx.allByLookupKey[lk] = list
		}
	}
}

func (idx *kueueEvictionIndex) upsertAllLocked(wlKey string, wl *unstructured.Unstructured, keys []string) {
	if slices.Equal(idx.allKeysByWorkload[wlKey], keys) {
		for _, lk := range keys {
			list := idx.allByLookupKey[lk]
			replaced := false
			for i, cur := range list {
				if kueueWorkloadObjKey(cur) == wlKey {
					list[i] = wl
					replaced = true
					break
				}
			}
			if !replaced {
				idx.allByLookupKey[lk] = append(list, wl)
			}
		}
		return
	}
	idx.removeAllLocked(wlKey)
	if len(keys) == 0 {
		return
	}
	if idx.allKeysByWorkload == nil {
		idx.allKeysByWorkload = make(map[string][]string)
	}
	if idx.allByLookupKey == nil {
		idx.allByLookupKey = make(map[string][]*unstructured.Unstructured)
	}
	idx.allKeysByWorkload[wlKey] = keys
	for _, lk := range keys {
		idx.allByLookupKey[lk] = append(idx.allByLookupKey[lk], wl)
	}
}

func (idx *kueueEvictionIndex) removeOwnerUIDsLocked(wlKey string) {
	oldKeys, existed := idx.ownerUIDsByWorkload[wlKey]
	if !existed {
		return
	}
	delete(idx.ownerUIDsByWorkload, wlKey)
	for _, uk := range oldKeys {
		holders := idx.workloadsByOwnerUID[uk]
		if holders == nil {
			continue
		}
		delete(holders, wlKey)
		if len(holders) == 0 {
			delete(idx.workloadsByOwnerUID, uk)
		}
	}
	idx.ownerCountsDirty = true
}

func (idx *kueueEvictionIndex) upsertOwnerUIDsLocked(wlKey string, keys []string) {
	if slices.Equal(idx.ownerUIDsByWorkload[wlKey], keys) {
		return
	}
	idx.removeOwnerUIDsLocked(wlKey)
	if len(keys) == 0 {
		return
	}
	if idx.ownerUIDsByWorkload == nil {
		idx.ownerUIDsByWorkload = make(map[string][]string)
	}
	if idx.workloadsByOwnerUID == nil {
		idx.workloadsByOwnerUID = make(map[string]map[string]struct{})
	}
	idx.ownerUIDsByWorkload[wlKey] = keys
	for _, uk := range keys {
		holders := idx.workloadsByOwnerUID[uk]
		if holders == nil {
			holders = make(map[string]struct{}, 1)
			idx.workloadsByOwnerUID[uk] = holders
		}
		holders[wlKey] = struct{}{}
	}
	idx.ownerCountsDirty = true
}

func (idx *kueueEvictionIndex) removeLocked(wlKey string) {
	oldKeys, existed := idx.byWorkload[wlKey]
	if !existed {
		return
	}
	delete(idx.byWorkload, wlKey)
	for _, lk := range oldKeys {
		holders := idx.byLookupKey[lk]
		if holders == nil {
			continue
		}
		delete(holders, wlKey)
		if len(holders) == 0 {
			delete(idx.byLookupKey, lk)
		}
	}
	idx.snapshotDirty = true
}

func (idx *kueueEvictionIndex) Upsert(obj interface{}) {
	if idx == nil {
		return
	}
	if d, ok := obj.(cache.DeletedFinalStateUnknown); ok {
		obj = d.Obj
	}
	wl, ok := obj.(*unstructured.Unstructured)
	if !ok || wl == nil {
		return
	}
	wlKey := kueueWorkloadObjKey(wl)
	if wlKey == "" || wlKey == "/" {
		return
	}
	evicted, info, keys := extractKueueWorkloadEviction(wl)
	allKeys := extractKueueWorkloadLookupKeys(wl, true)
	ownerKeys := extractKueueWorkloadOwnerUIDKeys(wl)

	idx.mu.Lock()
	defer idx.mu.Unlock()
	idx.upsertOwnerUIDsLocked(wlKey, ownerKeys)
	idx.upsertAllLocked(wlKey, wl, allKeys)
	if !evicted {
		if _, had := idx.byWorkload[wlKey]; had {
			idx.removeLocked(wlKey)
		}
		return
	}
	if idx.byWorkload == nil {
		idx.byWorkload = make(map[string][]string)
	}
	if idx.byLookupKey == nil {
		idx.byLookupKey = make(map[string]map[string]kueueEvictionInfo)
	}
	idx.removeLocked(wlKey)
	idx.byWorkload[wlKey] = keys
	for _, lk := range keys {
		holders := idx.byLookupKey[lk]
		if holders == nil {
			holders = make(map[string]kueueEvictionInfo, 1)
			idx.byLookupKey[lk] = holders
		}
		holders[wlKey] = info
	}
	idx.snapshotDirty = true
}

func (idx *kueueEvictionIndex) Delete(obj interface{}) {
	if idx == nil {
		return
	}
	if d, ok := obj.(cache.DeletedFinalStateUnknown); ok {
		obj = d.Obj
	}
	wl, ok := obj.(*unstructured.Unstructured)
	if !ok || wl == nil {
		return
	}
	wlKey := kueueWorkloadObjKey(wl)
	if wlKey == "" || wlKey == "/" {
		return
	}
	idx.mu.Lock()
	idx.removeLocked(wlKey)
	idx.removeOwnerUIDsLocked(wlKey)
	idx.removeAllLocked(wlKey)
	idx.mu.Unlock()
}

func appendKueueCandidateKeys(dst []string, dm desiredMigration) []string {
	dm = kueueMatchView(dm)
	ns := dm.Namespace
	add := func(k string) {
		if k != "" && !slices.Contains(dst, k) {
			dst = append(dst, k)
		}
	}
	if prebuilt := strings.TrimSpace(dm.Labels[workload.LabelKueuePrebuiltWorkload]); prebuilt != "" {
		add(ns + "/workload/" + prebuilt)
	}
	if pg := strings.TrimSpace(dm.Labels[workload.LabelKueuePodGroupName]); pg != "" {
		add(ns + "/pod-group/" + pg)
	}
	if dm.OwnerUID != "" {
		add(ns + "/uid/" + string(dm.OwnerUID))
	}
	if dm.ActivePodUID != "" {
		add(ns + "/uid/" + string(dm.ActivePodUID))
	}
	if dm.WorkloadKind != "" && dm.WorkloadName != "" {
		add(ns + "/" + dm.WorkloadKind + "/" + dm.WorkloadName)
	}
	if dm.OwnerKind != "" && dm.OwnerName != "" {
		add(ns + "/" + dm.OwnerKind + "/" + dm.OwnerName)
	}
	if dm.WorkloadKind == workload.KindPod && dm.ActivePodName != "" {
		add(ns + "/Pod/" + dm.ActivePodName)
	}
	return dst
}

// hasAnyEvictedCandidate reports whether any lookup key for dm is currently
// referenced by an Evicted=True Workload, avoiding candidate-slice allocations
// on the common non-evicted path.
func (idx *kueueEvictionIndex) hasAnyEvictedCandidate(dm desiredMigration) bool {
	if idx == nil {
		return false
	}
	var buf [14]string
	keys := appendKueueCandidateKeys(buf[:0], dm)
	if parentDM, ok := kueueParentMatchView(dm); ok {
		keys = appendKueueCandidateKeys(keys, parentDM)
	}
	idx.mu.RLock()
	defer idx.mu.RUnlock()
	if len(idx.byLookupKey) == 0 {
		return false
	}
	for _, k := range keys {
		if len(idx.byLookupKey[k]) > 0 {
			return true
		}
	}
	return false
}

// Match resolves dm against all (evicted and non-evicted) indexed Kueue
// Workloads in O(candidates) without scanning the namespace or issuing live LISTs.
func (idx *kueueEvictionIndex) Match(dm desiredMigration) kueueMatchResult {
	if idx == nil {
		return kueueMatchResult{state: kueueMatchStateNone}
	}
	var buf [7]string
	keys := appendKueueCandidateKeys(buf[:0], dm)
	var candidates []*unstructured.Unstructured
	idx.mu.RLock()
	for _, k := range keys {
		for _, wl := range idx.allByLookupKey[k] {
			if wl == nil {
				continue
			}
			dup := false
			wlKey := kueueWorkloadObjKey(wl)
			for _, existing := range candidates {
				if existing == wl || kueueWorkloadObjKey(existing) == wlKey {
					dup = true
					break
				}
			}
			if !dup {
				candidates = append(candidates, wl)
			}
		}
	}
	idx.mu.RUnlock()
	if len(candidates) == 0 {
		return kueueMatchResult{state: kueueMatchStateNone}
	}
	return selectMatchingKueueWorkloadsTriState(candidates, dm)
}

// OwnerUIDCountsSnapshot returns a read-only immutable map of "ns/uid/<uid>" to
// total matching Kueue Workloads (both evicted and non-evicted). Callers MUST NOT
// mutate the returned map.
func (idx *kueueEvictionIndex) OwnerUIDCountsSnapshot() map[string]int {
	if idx == nil {
		return nil
	}
	idx.mu.RLock()
	if !idx.ownerCountsDirty {
		snap := idx.cachedOwnerCounts
		idx.mu.RUnlock()
		return snap
	}
	idx.mu.RUnlock()

	idx.mu.Lock()
	defer idx.mu.Unlock()
	if !idx.ownerCountsDirty {
		return idx.cachedOwnerCounts
	}
	if len(idx.workloadsByOwnerUID) == 0 {
		idx.cachedOwnerCounts = nil
		idx.ownerCountsDirty = false
		return nil
	}
	counts := make(map[string]int, len(idx.workloadsByOwnerUID))
	for uk, holders := range idx.workloadsByOwnerUID {
		counts[uk] = len(holders)
	}
	idx.cachedOwnerCounts = counts
	idx.ownerCountsDirty = false
	return counts
}

// Snapshot returns a read-only immutable map of current Kueue eviction lookup keys.
// Callers MUST NOT mutate the returned map.
func (idx *kueueEvictionIndex) Snapshot() map[string]kueueEvictionInfo {
	if idx == nil {
		return nil
	}
	idx.mu.RLock()
	if !idx.snapshotDirty {
		snap := idx.cachedFlat
		idx.mu.RUnlock()
		return snap
	}
	idx.mu.RUnlock()

	idx.mu.Lock()
	defer idx.mu.Unlock()
	if !idx.snapshotDirty {
		return idx.cachedFlat
	}
	if len(idx.byLookupKey) == 0 {
		idx.cachedFlat = nil
		idx.snapshotDirty = false
		return nil
	}
	flat := make(map[string]kueueEvictionInfo, len(idx.byLookupKey))
	for lk, holders := range idx.byLookupKey {
		for _, info := range holders {
			flat[lk] = info
			break
		}
	}
	idx.cachedFlat = flat
	idx.snapshotDirty = false
	return flat
}

func (idx *kueueEvictionIndex) EvictedWorkloadCount() int {
	if idx == nil {
		return 0
	}
	idx.mu.RLock()
	n := len(idx.byWorkload)
	idx.mu.RUnlock()
	return n
}

func (idx *kueueEvictionIndex) EvictedWorkloadKeys() []string {
	if idx == nil {
		return nil
	}
	idx.mu.RLock()
	defer idx.mu.RUnlock()
	if len(idx.byWorkload) == 0 {
		return nil
	}
	keys := make([]string, 0, len(idx.byWorkload))
	for k := range idx.byWorkload {
		keys = append(keys, k)
	}
	return keys
}

func informerAndHandlerSynced(inf cache.SharedInformer, reg cache.ResourceEventHandlerRegistration) cache.InformerSynced {
	if inf == nil {
		return func() bool { return false }
	}
	if reg == nil {
		return inf.HasSynced
	}
	return func() bool {
		return inf.HasSynced() && reg.HasSynced()
	}
}

func (c *Controller) kueueWorkloadEventHandler(idx *kueueEvictionIndex) cache.ResourceEventHandlerFuncs {
	return cache.ResourceEventHandlerFuncs{
		AddFunc: func(obj interface{}) {
			idx.Upsert(obj)
			if wl, ok := obj.(*unstructured.Unstructured); ok {
				if ev, _, _ := extractKueueWorkloadEviction(wl); ev {
					c.triggerReconcile()
				}
			}
		},
		UpdateFunc: func(oldObj, newObj interface{}) {
			idx.Upsert(newObj)
			if shouldWakeOnKueueWorkloadUpdate(oldObj, newObj) {
				c.triggerReconcile()
			}
		},
		DeleteFunc: func(obj interface{}) {
			idx.Delete(obj)
			c.triggerReconcile()
		},
	}
}

// shouldWakeOnHibernautUpdate filters Hibernaut CR informer Update events so periodic
// informer resyncs and informational status-only updates (such as message, heartbeat
// timestamps, durations, or GC byte counters) do not spam full reconcile passes, while
// waking immediately on every spec, metadata, deletion, phase, or actionable status transition.
func shouldWakeOnHibernautUpdate(oldObj, newObj interface{}) bool {
	oldU, okOld := oldObj.(*unstructured.Unstructured)
	newU, okNew := newObj.(*unstructured.Unstructured)
	if !okOld || !okNew || oldU == nil || newU == nil {
		return true
	}
	if oldRV, newRV := oldU.GetResourceVersion(), newU.GetResourceVersion(); oldRV != "" && oldRV == newRV {
		return false
	}
	if oldU.GetGeneration() != newU.GetGeneration() {
		return true
	}
	if (oldU.GetDeletionTimestamp() == nil) != (newU.GetDeletionTimestamp() == nil) {
		return true
	}
	if !slices.Equal(oldU.GetFinalizers(), newU.GetFinalizers()) {
		return true
	}
	if !maps.Equal(oldU.GetLabels(), newU.GetLabels()) {
		return true
	}
	if !maps.Equal(oldU.GetAnnotations(), newU.GetAnnotations()) {
		return true
	}
	oldStatus, _, _ := unstructured.NestedMap(oldU.Object, "status")
	newStatus, _, _ := unstructured.NestedMap(newU.Object, "status")
	if len(oldStatus) == 0 && len(newStatus) == 0 {
		return false
	}
	for _, field := range []string{
		"phase",
		"failureReason",
		"containerName",
		"kueueEvicted",
		"crossCluster",
		"abandonedSnapshots",
		"templateHash",
		"activePod",
		"activePodUID",
		"currentNode",
		"targetNode",
		"preemptedNode",
		"lastSnapshotID",
		"snapshotBucket",
		"lastSnapshotCreatedAt",
		"previousSnapshotID",
		"previousSnapshotBucket",
		"previousSnapshotCreatedAt",
		"inProgressSnapshotID",
		"inProgressSnapshotBucket",
		"captureDeadline",
		"restoreAttempts",
		"restoreInterruptions",
		"restoreTargetSnapshotID",
		"exhaustedSnapshotID",
		"activeRestoreSnapshotID",
		"activeRestoreStartedAt",
		"failedRestoreNodes",
		"incompatibleRestoreNodes",
		"hostFaultRestoreNodes",
		"incompatibleAccelerators",
		"targetAccelerator",
		"collision",
		"collisionPods",
		"gcCleanedUp",
		"antiAffinityRelaxed",
		"pendingRecreatePodUID",
		"pendingRecreateReason",
		"lastRestoreFailureTime",
		"postRestoreCrashCount",
		"coldRestartCount",
		"coldRestartCause",
		"incompatibleSnapshotIDs",
		"preemptionCount",
	} {
		if !reflect.DeepEqual(oldStatus[field], newStatus[field]) {
			return true
		}
	}
	return false
}

// shouldWakeOnNodeUpdate suppresses high-frequency kubelet Node heartbeat updates
// (LastHeartbeatTime-only updates every 10s per node) while waking immediately on
// Ready status changes, cordon/uncordon, label/taint changes, or node reboot/kernel skew.
func shouldWakeOnNodeUpdate(oldObj, newObj interface{}) bool {
	oldN, okOld := oldObj.(*corev1.Node)
	newN, okNew := newObj.(*corev1.Node)
	if !okOld || !okNew || oldN == nil || newN == nil {
		return true
	}
	if oldN.ResourceVersion != "" && oldN.ResourceVersion == newN.ResourceVersion {
		return false
	}
	if oldN.Spec.Unschedulable != newN.Spec.Unschedulable {
		return true
	}
	if (oldN.DeletionTimestamp == nil) != (newN.DeletionTimestamp == nil) {
		return true
	}
	if !maps.Equal(oldN.Labels, newN.Labels) {
		return true
	}
	if oldN.Status.NodeInfo.BootID != newN.Status.NodeInfo.BootID ||
		oldN.Status.NodeInfo.KernelVersion != newN.Status.NodeInfo.KernelVersion {
		return true
	}
	if !reflect.DeepEqual(oldN.Spec.Taints, newN.Spec.Taints) {
		return true
	}
	nodeReadyStatus := func(n *corev1.Node) corev1.ConditionStatus {
		for _, cond := range n.Status.Conditions {
			if cond.Type == corev1.NodeReady {
				return cond.Status
			}
		}
		return ""
	}
	if nodeReadyStatus(oldN) != nodeReadyStatus(newN) {
		return true
	}
	if oldN.Annotations["hibernaut.gke.io/preempted-at"] != newN.Annotations["hibernaut.gke.io/preempted-at"] ||
		oldN.Annotations["hibernaut.gke.io/preempted-boot-id"] != newN.Annotations["hibernaut.gke.io/preempted-boot-id"] {
		return true
	}
	return false
}

// shouldWakeOnKueueWorkloadUpdate wakes reconcile only when Evicted or Finished
// condition transitions, deletion state changes, or owner/label identity changes.
func shouldWakeOnKueueWorkloadUpdate(oldObj, newObj interface{}) bool {
	oldU, okOld := oldObj.(*unstructured.Unstructured)
	newU, okNew := newObj.(*unstructured.Unstructured)
	if !okOld || !okNew || oldU == nil || newU == nil {
		return true
	}
	if oldRV, newRV := oldU.GetResourceVersion(), newU.GetResourceVersion(); oldRV != "" && oldRV == newRV {
		return false
	}
	if (oldU.GetDeletionTimestamp() == nil) != (newU.GetDeletionTimestamp() == nil) {
		return true
	}
	oldEv, oldInfo, _ := extractKueueWorkloadEviction(oldU)
	newEv, newInfo, _ := extractKueueWorkloadEviction(newU)
	if oldEv != newEv || oldInfo.reason != newInfo.reason {
		return true
	}
	if isUnstructuredConditionTrue(oldU, "Finished") != isUnstructuredConditionTrue(newU, "Finished") {
		return true
	}
	if !maps.Equal(oldU.GetLabels(), newU.GetLabels()) {
		return true
	}
	if !reflect.DeepEqual(oldU.GetOwnerReferences(), newU.GetOwnerReferences()) {
		return true
	}
	return false
}

// slimContainersForCache strips provably unused container fields (probes, EnvFrom,
// Lifecycle, ResizePolicy) while preserving Name, Image, Command, Args, Env, Resources,
// SecurityContext, VolumeMounts, Ports, and other fields required by fingerprinting and
// safety/bypass checks.
func slimContainersForCache(in []corev1.Container) []corev1.Container {
	if len(in) == 0 {
		return in
	}
	out := make([]corev1.Container, len(in))
	for i := range in {
		c := in[i]
		c.LivenessProbe = nil
		c.ReadinessProbe = nil
		c.StartupProbe = nil
		c.EnvFrom = nil
		c.Lifecycle = nil
		c.ResizePolicy = nil
		out[i] = c
	}
	return out
}

func slimContainerStatusesForCache(in []corev1.ContainerStatus) []corev1.ContainerStatus {
	if len(in) == 0 {
		return in
	}
	out := make([]corev1.ContainerStatus, len(in))
	for i := range in {
		cs := in[i]
		cs.ImageID = ""
		cs.AllocatedResources = nil
		cs.Resources = nil
		cs.VolumeMounts = nil
		out[i] = cs
	}
	return out
}

func slimPodSpecForCache(spec corev1.PodSpec) corev1.PodSpec {
	spec.Containers = slimContainersForCache(spec.Containers)
	spec.InitContainers = slimContainersForCache(spec.InitContainers)
	spec.ImagePullSecrets = nil
	spec.DNSConfig = nil
	spec.HostAliases = nil
	spec.TopologySpreadConstraints = nil
	spec.ReadinessGates = nil
	spec.Overhead = nil
	// Keep SchedulingGates so podLister retains scheduling gates on cached Pods, and keep
	// ResourceClaims so desired_migrations retains DRA claim and template names for RDMA checks.
	return spec
}

func (c *Controller) slimPodForCache(v *corev1.Pod) *corev1.Pod {
	if v == nil {
		return nil
	}
	cp := *v
	cp.ManagedFields = nil
	if cleaned, changed := stripLastAppliedAnnotationMap(cp.Annotations); changed {
		cp.Annotations = cleaned
	}
	cp.Status.PodIPs = nil
	cp.Status.HostIPs = nil
	cp.Status.QOSClass = ""
	cp.Status.EphemeralContainerStatuses = nil
	cp.Status.ResourceClaimStatuses = nil
	cp.Status.Resize = ""
	cp.Status.NominatedNodeName = ""

	ctrlNS := "hibernaut-system"
	if c != nil && strings.TrimSpace(c.podNamespace) != "" {
		ctrlNS = strings.TrimSpace(c.podNamespace)
	}
	if !isHibernautManagedPod(&cp) && cp.Namespace != ctrlNS && cp.Namespace != "hibernaut-system" {
		cp.Spec.Volumes = nil
		cp.Spec.InitContainers = nil
		cp.Spec.Tolerations = nil
		cp.Status.ContainerStatuses = nil
		cp.Status.InitContainerStatuses = nil
		cp.Spec = slimPodSpecForCache(cp.Spec)
		return &cp
	}
	cp.Spec = slimPodSpecForCache(cp.Spec)
	cp.Status.ContainerStatuses = slimContainerStatusesForCache(cp.Status.ContainerStatuses)
	cp.Status.InitContainerStatuses = slimContainerStatusesForCache(cp.Status.InitContainerStatuses)
	return &cp
}

func slimNodeForCache(v *corev1.Node) *corev1.Node {
	if v == nil {
		return nil
	}
	cp := *v
	cp.ManagedFields = nil
	if cleaned, changed := stripLastAppliedAnnotationMap(cp.Annotations); changed {
		cp.Annotations = cleaned
	}
	cp.Status.Images = nil
	cp.Status.VolumesInUse = nil
	cp.Status.VolumesAttached = nil
	cp.Status.DaemonEndpoints = corev1.NodeDaemonEndpoints{}
	cp.Status.Config = nil
	cp.Status.RuntimeHandlers = nil
	cp.Status.Features = nil
	return &cp
}

func slimJobForCache(v *batchv1.Job) *batchv1.Job {
	if v == nil {
		return nil
	}
	cp := *v
	cp.ManagedFields = nil
	if cleaned, changed := stripLastAppliedAnnotationMap(cp.Annotations); changed {
		cp.Annotations = cleaned
	}
	optedIn := cp.Labels[labelEnabled] == "true" || cp.Spec.Template.Labels[labelEnabled] == "true"
	if !optedIn {
		cp.Spec.Template.Spec = corev1.PodSpec{}
		return &cp
	}
	cp.Spec.Template.Spec = slimPodSpecForCache(cp.Spec.Template.Spec)
	return &cp
}

func slimStatefulSetForCache(v *appsv1.StatefulSet) *appsv1.StatefulSet {
	if v == nil {
		return nil
	}
	cp := *v
	cp.ManagedFields = nil
	if cleaned, changed := stripLastAppliedAnnotationMap(cp.Annotations); changed {
		cp.Annotations = cleaned
	}
	optedIn := cp.Labels[labelEnabled] == "true" || cp.Spec.Template.Labels[labelEnabled] == "true"
	if !optedIn {
		cp.Spec.Template.Spec = corev1.PodSpec{}
		return &cp
	}
	cp.Spec.Template.Spec = slimPodSpecForCache(cp.Spec.Template.Spec)
	return &cp
}

func slimDeploymentForCache(v *appsv1.Deployment) *appsv1.Deployment {
	if v == nil {
		return nil
	}
	cp := *v
	cp.ManagedFields = nil
	if cleaned, changed := stripLastAppliedAnnotationMap(cp.Annotations); changed {
		cp.Annotations = cleaned
	}
	optedIn := cp.Labels[labelEnabled] == "true" || cp.Spec.Template.Labels[labelEnabled] == "true"
	if !optedIn {
		cp.Spec.Template.Spec = corev1.PodSpec{}
		return &cp
	}
	cp.Spec.Template.Spec = slimPodSpecForCache(cp.Spec.Template.Spec)
	return &cp
}

func slimReplicaSetForCache(v *appsv1.ReplicaSet) *appsv1.ReplicaSet {
	if v == nil {
		return nil
	}
	cp := *v
	cp.ManagedFields = nil
	if cleaned, changed := stripLastAppliedAnnotationMap(cp.Annotations); changed {
		cp.Annotations = cleaned
	}
	optedIn := cp.Labels[labelEnabled] == "true" || cp.Spec.Template.Labels[labelEnabled] == "true"
	if !optedIn {
		cp.Spec.Template.Spec = corev1.PodSpec{}
		return &cp
	}
	cp.Spec.Template.Spec = slimPodSpecForCache(cp.Spec.Template.Spec)
	return &cp
}

// slimKueueWorkloadForCache retains only the fields read by Hibernaut from cached Kueue
// Workloads (metadata without managedFields/last-applied, spec.queueName, status.conditions,
// and status.requeueState), stripping heavy spec.podSets and status.admission payloads that
// dominate memory at 50k+ Workloads.
func slimKueueWorkloadForCache(wl *unstructured.Unstructured) *unstructured.Unstructured {
	rawMeta, _ := wl.Object["metadata"].(map[string]interface{})
	metaCopy := make(map[string]interface{}, len(rawMeta))
	for k, val := range rawMeta {
		if k != "managedFields" {
			metaCopy[k] = val
		}
	}
	out := make(map[string]interface{}, 5)
	if av, ok := wl.Object["apiVersion"]; ok {
		out["apiVersion"] = av
	}
	if kd, ok := wl.Object["kind"]; ok {
		out["kind"] = kd
	}
	out["metadata"] = metaCopy
	if qName, found, _ := unstructured.NestedString(wl.Object, "spec", "queueName"); found && qName != "" {
		out["spec"] = map[string]interface{}{"queueName": qName}
	}
	var statusMap map[string]interface{}
	if conds, found, _ := unstructured.NestedSlice(wl.Object, "status", "conditions"); found && len(conds) > 0 {
		statusMap = map[string]interface{}{"conditions": conds}
	}
	if rq, found, _ := unstructured.NestedMap(wl.Object, "status", "requeueState"); found && len(rq) > 0 {
		rqCopy := make(map[string]interface{}, len(rq))
		for k, val := range rq {
			rqCopy[k] = val
		}
		if statusMap == nil {
			statusMap = make(map[string]interface{}, 1)
		}
		statusMap["requeueState"] = rqCopy
	}
	if len(statusMap) > 0 {
		out["status"] = statusMap
	}
	cp := &unstructured.Unstructured{Object: out}
	if cleaned, changed := stripLastAppliedAnnotationMap(cp.GetAnnotations()); changed {
		cp.SetAnnotations(cleaned)
	}
	return cp
}

func slimUnstructuredForCache(v *unstructured.Unstructured) *unstructured.Unstructured {
	if v == nil || v.Object == nil {
		return v
	}
	if strings.HasPrefix(v.GetAPIVersion(), "kueue.x-k8s.io/") && v.GetKind() == "Workload" {
		return slimKueueWorkloadForCache(v)
	}
	rawMeta, ok := v.Object["metadata"].(map[string]interface{})
	if !ok {
		return v
	}
	_, hasMF := rawMeta["managedFields"]
	anns := v.GetAnnotations()
	_, hasLA := anns[lastAppliedConfigAnnotation]
	if !hasMF && !hasLA {
		return v
	}
	objCopy := make(map[string]interface{}, len(v.Object))
	for k, val := range v.Object {
		objCopy[k] = val
	}
	metaCopy := make(map[string]interface{}, len(rawMeta))
	for k, val := range rawMeta {
		if k != "managedFields" {
			metaCopy[k] = val
		}
	}
	objCopy["metadata"] = metaCopy
	cp := &unstructured.Unstructured{Object: objCopy}
	if cleaned, changed := stripLastAppliedAnnotationMap(anns); changed {
		cp.SetAnnotations(cleaned)
	}
	return cp
}

// controllerLatencyHistogram implements a concurrency-safe Prometheus histogram in text
// exposition format 0.0.4 for controller reconcile passes and mutating webhook requests.
type controllerLatencyHistogram struct {
	mu      sync.RWMutex
	buckets []float64
	counts  []uint64
	sum     float64
	count   uint64
}

func newControllerLatencyHistogram(buckets []float64) *controllerLatencyHistogram {
	b := slices.Clone(buckets)
	slices.Sort(b)
	return &controllerLatencyHistogram{
		buckets: b,
		counts:  make([]uint64, len(b)),
	}
}

func (h *controllerLatencyHistogram) observe(seconds float64) {
	if h == nil {
		return
	}
	if math.IsNaN(seconds) || math.IsInf(seconds, 0) || seconds < 0 {
		seconds = 0
	}
	h.mu.Lock()
	for i, bound := range h.buckets {
		if seconds <= bound {
			h.counts[i]++
		}
	}
	h.sum += seconds
	h.count++
	h.mu.Unlock()
}

func (h *controllerLatencyHistogram) reset() {
	if h == nil {
		return
	}
	h.mu.Lock()
	clear(h.counts)
	h.sum = 0
	h.count = 0
	h.mu.Unlock()
}

func (h *controllerLatencyHistogram) writePrometheus(sb *strings.Builder, name, help string) {
	if h == nil || sb == nil {
		return
	}
	h.mu.RLock()
	counts := slices.Clone(h.counts)
	sum := h.sum
	count := h.count
	buckets := h.buckets
	h.mu.RUnlock()

	fmt.Fprintf(sb, "# HELP %s %s\n", name, help)
	fmt.Fprintf(sb, "# TYPE %s histogram\n", name)
	for i, bound := range buckets {
		fmt.Fprintf(sb, "%s_bucket{le=\"%s\"} %d\n", name, strconv.FormatFloat(bound, 'f', -1, 64), counts[i])
	}
	fmt.Fprintf(sb, "%s_bucket{le=\"+Inf\"} %d\n", name, count)
	fmt.Fprintf(sb, "%s_sum %s\n", name, strconv.FormatFloat(sum, 'f', 6, 64))
	fmt.Fprintf(sb, "%s_count %d\n", name, count)
}

var (
	reconcilePassDurationHist = newControllerLatencyHistogram([]float64{
		0.005, 0.01, 0.025, 0.05, 0.1, 0.25, 0.5, 1, 2.5, 5, 10, 30,
	})
	webhookMutateDurationHist = newControllerLatencyHistogram([]float64{
		0.001, 0.005, 0.01, 0.025, 0.05, 0.1, 0.15, 0.25, 0.5, 1, 2.5, 5,
	})
)

func observeReconcilePassDuration(d time.Duration) {
	reconcilePassDurationHist.observe(d.Seconds())
}

func observeWebhookMutateDuration(d time.Duration) {
	webhookMutateDurationHist.observe(d.Seconds())
}

func renderControllerLatencyHistograms(sb *strings.Builder) {
	reconcilePassDurationHist.writePrometheus(
		sb,
		"hibernaut_controller_reconcile_pass_duration_seconds",
		"Duration of Hibernaut controller workload reconcile passes in seconds.",
	)
	webhookMutateDurationHist.writePrometheus(
		sb,
		"hibernaut_controller_webhook_mutate_duration_seconds",
		"Duration of Hibernaut mutating admission webhook Pod requests in seconds.",
	)
}

func resetControllerLatencyHistogramsForTest() {
	reconcilePassDurationHist.reset()
	webhookMutateDurationHist.reset()
}
