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
	"fmt"
	"hash/maphash"
	"slices"
	"strings"
	"time"

	batchv1 "k8s.io/api/batch/v1"
	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/labels"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/client-go/tools/cache"
	"k8s.io/utils/ptr"

	"github.com/gke-labs/hibernaut/pkg/gang"
	"github.com/gke-labs/hibernaut/pkg/workload"
)

func (c *Controller) confirmWorkloadLiveCompleted(ctx context.Context, dm desiredMigration) bool {
	if c == nil {
		return false
	}
	switch dm.WorkloadKind {
	case workload.KindJob:
		if c.clientset == nil {
			return true
		}
		job, err := c.clientset.BatchV1().Jobs(dm.Namespace).Get(ctx, dm.WorkloadName, metav1.GetOptions{})
		if err != nil || job == nil {
			return false
		}
		completions := int(ptr.Deref(job.Spec.Completions, 1))
		if completions <= 0 {
			completions = 1
		}
		return job.Status.Succeeded >= int32(completions)
	case workload.KindJobSet:
		if c.dynClient == nil {
			return true
		}
		js, err := c.dynClient.Resource(jobSetGVR).Namespace(dm.Namespace).Get(ctx, dm.WorkloadName, metav1.GetOptions{})
		if err != nil || js == nil {
			return false
		}
		termState, _, _ := unstructured.NestedString(js.Object, "status", "terminalState")
		return termState == "Completed" || isUnstructuredConditionTrue(js, "Completed")
	case workload.KindPyTorchJob:
		if c.dynClient == nil {
			return true
		}
		ptj, err := c.dynClient.Resource(pyTorchJobGVR).Namespace(dm.Namespace).Get(ctx, dm.WorkloadName, metav1.GetOptions{})
		if err != nil || ptj == nil {
			return false
		}
		return isUnstructuredConditionTrue(ptj, "Succeeded")
	case workload.KindRayJob:
		if !c.multiNodeRayConfigured() {
			return false
		}
		if c.dynClient == nil {
			return true
		}
		rj, err := c.dynClient.Resource(rayJobGVR).Namespace(dm.Namespace).Get(ctx, dm.WorkloadName, metav1.GetOptions{})
		if err != nil || rj == nil {
			return false
		}
		return gang.IsRayJobSucceeded(rj)
	case workload.KindPod:
		if c.clientset == nil {
			return true
		}
		podName := cmp.Or(strings.TrimSpace(dm.ActivePodName), strings.TrimSpace(dm.WorkloadName))
		if podName == "" {
			return false
		}
		pod, err := c.clientset.CoreV1().Pods(dm.Namespace).Get(ctx, podName, metav1.GetOptions{})
		if err != nil || pod == nil {
			return false
		}
		if dm.ActivePodUID != "" && pod.UID != "" && pod.UID != dm.ActivePodUID {
			return false
		}
		return isInjectedHibernautPod(pod) && kindPodSucceededCleanly(pod)
	default:
		return true
	}
}

// completedWorkloadMemoTTL bounds how long the controller remembers a parent workload
// observation (its completion, or the shape of a deleted Job) after it last observed it.
const completedWorkloadMemoTTL = 6 * time.Hour

// completedWorkloadEntry is what the controller remembers about one parent workload
// incarnation (UID). Kept pointer-free (noscan) so bounded map operations incur zero GC
// write-barrier or pointer-scanning overhead in high-churn clusters.
type completedWorkloadEntry struct {
	sig                uint64
	atUnixNano         int64
	podCreatedUnixNano int64
	seq                uint64
	// completed reports that the parent finished successfully.
	completed bool
	// shapeKnown reports that singleCompletion was read from the parent's spec (a batch/v1
	// Job delete tombstone carries spec.completions even when its status is stale).
	shapeKnown       bool
	singleCompletion bool
}

var (
	cwSeedKind = maphash.MakeSeed()
	cwSeedNS   = maphash.MakeSeed()
	cwSeedName = maphash.MakeSeed()
	cwSeedUID  = maphash.MakeSeed()
)

func completedWorkloadHash(kind, ns, name string, uid types.UID) (uint64, uint64, bool) {
	if kind != "" && (kind[0] <= ' ' || kind[0] >= 0x80 || kind[len(kind)-1] <= ' ' || kind[len(kind)-1] >= 0x80) {
		kind = strings.TrimSpace(kind)
	}
	if ns != "" && (ns[0] <= ' ' || ns[0] >= 0x80 || ns[len(ns)-1] <= ' ' || ns[len(ns)-1] >= 0x80) {
		ns = strings.TrimSpace(ns)
	}
	if name != "" && (name[0] <= ' ' || name[0] >= 0x80 || name[len(name)-1] <= ' ' || name[len(name)-1] >= 0x80) {
		name = strings.TrimSpace(name)
	}
	u := string(uid)
	if u != "" && (u[0] <= ' ' || u[0] >= 0x80 || u[len(u)-1] <= ' ' || u[len(u)-1] >= 0x80) {
		u = strings.TrimSpace(u)
	}
	if u == "" || kind == "" || ns == "" || name == "" {
		return 0, 0, false
	}
	hk := maphash.String(cwSeedKind, kind)
	hn := maphash.String(cwSeedNS, ns)
	hm := maphash.String(cwSeedName, name)
	hu := maphash.String(cwSeedUID, u)
	h1 := hk ^ hn ^ hm ^ hu
	h2 := (hk * 0x9e3779b97f4a7c15) ^ (hn * 0xbf58476d1ce4e5b9) ^ (hm * 0x94d049bb133111eb) ^ hu
	return h1, h2, true
}

// rememberParentObservation merges an observation of parent workload kind ns/name (UID uid)
// into the controller's UID-keyed memory: completion is sticky per incarnation and a known
// Job shape is kept, while recreating a workload under the same kind/ns/name with a new UID
// never overwrites an older incarnation's completed entry before TTL expiry.
func (c *Controller) rememberParentObservation(kind, ns, name string, uid types.UID, completed, shapeKnown, singleCompletion bool) {
	if c == nil || uid == "" {
		return
	}
	key, sig, ok := completedWorkloadHash(kind, ns, name, uid)
	if !ok {
		return
	}
	nowNano := c.now().UnixNano()
	const ttlNano = int64(completedWorkloadMemoTTL)
	const pruneIntervalNano = int64(10 * time.Minute)
	c.completedWorkloadsMu.Lock()
	if c.completedWorkloads == nil {
		c.completedWorkloads = make(map[uint64]completedWorkloadEntry, 16384)
	}
	if c.completedWorkloadsPrunedAtNano == 0 || nowNano-c.completedWorkloadsPrunedAtNano >= pruneIntervalNano {
		for k, e := range c.completedWorkloads {
			if nowNano-e.atUnixNano > ttlNano {
				delete(c.completedWorkloads, k)
			}
		}
		c.completedWorkloadsPrunedAtNano = nowNano
	}
	if len(c.completedWorkloads) >= 16384 {
		// Single-pass zero-allocation eviction down to 12,288 (4,096-entry hysteresis)
		// by monotonic insertion sequence + TTL so high-churn clusters remain strictly bounded
		// <= 16,384 in O(1) amortized time without O(N) rescans or O(N log N) sorting.
		const targetAfterEviction = 12288
		var cutoffSeq uint64
		if c.completedWorkloadsSeq > targetAfterEviction-1 {
			cutoffSeq = c.completedWorkloadsSeq - (targetAfterEviction - 1)
		}
		for k, e := range c.completedWorkloads {
			if nowNano-e.atUnixNano > ttlNano || (cutoffSeq > 0 && e.seq <= cutoffSeq) {
				delete(c.completedWorkloads, k)
			}
		}
		c.completedWorkloadsPrunedAtNano = nowNano
	}
	c.completedWorkloadsSeq++
	entry := completedWorkloadEntry{
		sig:              sig,
		atUnixNano:       nowNano,
		seq:              c.completedWorkloadsSeq,
		completed:        completed,
		shapeKnown:       shapeKnown,
		singleCompletion: singleCompletion,
	}
	if prev, exists := c.completedWorkloads[key]; exists && prev.sig == sig && nowNano-prev.atUnixNano <= ttlNano {
		entry.completed = entry.completed || prev.completed
		if prev.podCreatedUnixNano > entry.podCreatedUnixNano {
			entry.podCreatedUnixNano = prev.podCreatedUnixNano
		}
		if !entry.shapeKnown && prev.shapeKnown {
			entry.shapeKnown, entry.singleCompletion = true, prev.singleCompletion
		}
	}
	c.completedWorkloads[key] = entry
	c.completedWorkloadsMu.Unlock()
}

// rememberCompletedWorkload records that parent workload kind ns/name (UID uid) completed
// successfully. Hibernaut GC consults the record so it never preserves a completed run's
// snapshot and WorkloadState for MultiKueue continuation after the parent object and its
// Hibernaut are deleted, even when the completion status update was lost.
func (c *Controller) rememberCompletedWorkload(kind, ns, name string, uid types.UID) {
	c.rememberParentObservation(kind, ns, name, uid, true, false, false)
}

// rememberedParentObservation returns the unexpired memory entry for the exact incarnation
// uid of parent workload kind ns/name. An empty uid never matches any incarnation.
func (c *Controller) rememberedParentObservation(kind, ns, name string, uid types.UID) (completedWorkloadEntry, bool) {
	if c == nil || uid == "" {
		return completedWorkloadEntry{}, false
	}
	key, sig, ok := completedWorkloadHash(kind, ns, name, uid)
	if !ok {
		return completedWorkloadEntry{}, false
	}
	nowNano := c.now().UnixNano()
	c.completedWorkloadsMu.Lock()
	e, exists := c.completedWorkloads[key]
	c.completedWorkloadsMu.Unlock()
	if !exists || e.sig != sig || nowNano-e.atUnixNano > int64(completedWorkloadMemoTTL) {
		return completedWorkloadEntry{}, false
	}
	return e, true
}

// completedWorkloadRemembered reports whether the completion of the exact incarnation uid of
// parent workload kind ns/name was recorded within completedWorkloadMemoTTL. An empty uid
// (for example, a Hibernaut created without an owner reference) never matches.
func (c *Controller) completedWorkloadRemembered(kind, ns, name string, uid types.UID) bool {
	e, ok := c.rememberedParentObservation(kind, ns, name, uid)
	return ok && e.completed
}

const completedKindPodBucket = "HibernautPod"

func kindPodTombstoneUID(ownerUID types.UID, smName string) types.UID {
	if trimmed := strings.TrimSpace(string(ownerUID)); trimmed != "" {
		return types.UID(trimmed)
	}
	smName = strings.TrimSpace(smName)
	if smName == "" {
		return ""
	}
	return types.UID("standalone:" + smName)
}

func (c *Controller) rememberKindPodCompletion(ns, smName string, ownerUID types.UID, podCreated time.Time) {
	if c == nil || strings.TrimSpace(ns) == "" || strings.TrimSpace(smName) == "" {
		return
	}
	uid := kindPodTombstoneUID(ownerUID, smName)
	if uid == "" {
		return
	}
	c.rememberParentObservation(completedKindPodBucket, ns, smName, uid, true, false, false)
	if podCreated.IsZero() {
		return
	}
	key, sig, ok := completedWorkloadHash(completedKindPodBucket, ns, smName, uid)
	if !ok {
		return
	}
	// Truncate to RFC3339 whole-second granularity matching kube-apiserver metav1.Time
	// so sub-second c.now() timestamps never out-rank a newly created Hibernaut CR in the same second.
	createdNano := podCreated.Truncate(time.Second).UnixNano()
	c.completedWorkloadsMu.Lock()
	if e, exists := c.completedWorkloads[key]; exists && e.sig == sig && createdNano > e.podCreatedUnixNano {
		e.podCreatedUnixNano = createdNano
		c.completedWorkloads[key] = e
	}
	c.completedWorkloadsMu.Unlock()
}

func (c *Controller) forgetKindPodCompletion(ns, smName string, ownerUID types.UID) {
	if c == nil || strings.TrimSpace(ns) == "" || strings.TrimSpace(smName) == "" {
		return
	}
	for _, candUID := range []types.UID{kindPodTombstoneUID(ownerUID, smName), kindPodTombstoneUID("", smName)} {
		if candUID == "" {
			continue
		}
		key, sig, ok := completedWorkloadHash(completedKindPodBucket, ns, smName, candUID)
		if !ok {
			continue
		}
		c.completedWorkloadsMu.Lock()
		if e, exists := c.completedWorkloads[key]; exists && e.sig == sig {
			delete(c.completedWorkloads, key)
		}
		c.completedWorkloadsMu.Unlock()
	}
}

func (c *Controller) completedKindPodRemembered(ns, smName string, ownerUID types.UID, crCreated time.Time) bool {
	uid := kindPodTombstoneUID(ownerUID, smName)
	e, ok := c.rememberedParentObservation(completedKindPodBucket, ns, smName, uid)
	if !ok || !e.completed {
		return false
	}
	if !crCreated.IsZero() && e.podCreatedUnixNano > 0 && e.podCreatedUnixNano < crCreated.Truncate(time.Second).UnixNano() {
		return false
	}
	return true
}

func (c *Controller) completedKindPodRememberedForSM(ctx context.Context, sm *unstructured.Unstructured, ownerUID types.UID) bool {
	if c == nil || sm == nil {
		return false
	}
	ns := sm.GetNamespace()
	smName := sm.GetName()
	crCreated := sm.GetCreationTimestamp().Time
	uid := kindPodTombstoneUID(ownerUID, smName)
	e, ok := c.rememberedParentObservation(completedKindPodBucket, ns, smName, uid)
	if !ok || !e.completed {
		return false
	}
	if !crCreated.IsZero() && e.podCreatedUnixNano > 0 && e.podCreatedUnixNano < crCreated.Truncate(time.Second).UnixNano() {
		return false
	}
	if smActiveStateNewerThan(sm, time.Unix(0, e.atUnixNano), false) {
		return false
	}
	if c.hasUnfinishedKueueWorkloadForHibernaut(ctx, sm) {
		return false
	}
	return true
}

func (c *Controller) hibernautRecordsKindPod(ns, smName string) bool {
	if c == nil || strings.TrimSpace(ns) == "" || strings.TrimSpace(smName) == "" {
		return false
	}
	c.informersMu.RLock()
	var lister cache.GenericLister
	var synced cache.InformerSynced
	if c.listersReady() && c.hibernautLister != nil && c.hibernautInformerSynced != nil {
		lister = c.hibernautLister
		synced = c.hibernautInformerSynced
	} else {
		lister = c.standbyHibernautLister
		synced = c.standbyHibernautInformerSynced
	}
	c.informersMu.RUnlock()
	if lister != nil && synced != nil && synced() {
		obj, err := lister.ByNamespace(ns).Get(smName)
		if err != nil || obj == nil {
			return false
		}
		sm, ok := obj.(*unstructured.Unstructured)
		if !ok || sm == nil {
			return false
		}
		specKind, _, _ := unstructured.NestedString(sm.Object, "spec", "workloadKind")
		return strings.TrimSpace(specKind) == workload.KindPod
	}
	if !isNilDynamicClient(c.dynClient) {
		getCtx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
		defer cancel()
		if sm, err := c.dynClient.Resource(hibernautGVR).Namespace(ns).Get(getCtx, smName, metav1.GetOptions{}); err == nil && sm != nil {
			specKind, _, _ := unstructured.NestedString(sm.Object, "spec", "workloadKind")
			return strings.TrimSpace(specKind) == workload.KindPod
		}
	}
	return false
}

// batchJobSucceeded reports whether a batch/v1 Job finished successfully: a Complete or
// SuccessCriteriaMet condition, or status.succeeded >= spec.completions.
func batchJobSucceeded(job *batchv1.Job) bool {
	if job == nil {
		return false
	}
	for _, cond := range job.Status.Conditions {
		if (cond.Type == batchv1.JobComplete || cond.Type == batchv1.JobSuccessCriteriaMet) && cond.Status == corev1.ConditionTrue {
			return true
		}
	}
	completions := max(1, int(ptr.Deref(job.Spec.Completions, 1)))
	return job.Status.Succeeded >= int32(completions)
}

// unstructuredParentSucceeded applies the completion rules of the given parent kind to a
// JobSet (status.terminalState Completed or a Completed condition) or a Kubeflow PyTorchJob
// (a Succeeded condition), the same rules confirmWorkloadLiveCompleted uses. Job-only
// criteria such as status.succeeded never apply to these kinds.
func unstructuredParentSucceeded(kind string, u *unstructured.Unstructured) bool {
	if u == nil {
		return false
	}
	switch kind {
	case workload.KindJobSet:
		termState, _, _ := unstructured.NestedString(u.Object, "status", "terminalState")
		return termState == "Completed" || isUnstructuredConditionTrue(u, "Completed")
	case workload.KindPyTorchJob:
		return isUnstructuredConditionTrue(u, "Succeeded")
	case workload.KindTrainJob:
		return isUnstructuredConditionTrue(u, "Complete") || isUnstructuredConditionTrue(u, "Completed")
	case workload.KindRayJob:
		return gang.IsRayJobSucceeded(u)
	}
	return false
}

// unstructuredParentTemplateEnabled reports whether any Pod template of a JobSet or
// PyTorchJob carries hibernaut.gke.io/enabled: "true".
func unstructuredParentTemplateEnabled(kind string, u *unstructured.Unstructured) bool {
	if u == nil {
		return false
	}
	switch kind {
	case workload.KindJobSet:
		repJobs, _, _ := unstructured.NestedSlice(u.Object, "spec", "replicatedJobs")
		for _, raw := range repJobs {
			if rj, ok := raw.(map[string]interface{}); ok {
				if lbls, _, _ := unstructured.NestedStringMap(rj, "template", "spec", "template", "metadata", "labels"); lbls[labelEnabled] == "true" {
					return true
				}
			}
		}
	case workload.KindPyTorchJob:
		specs, _, _ := unstructured.NestedMap(u.Object, "spec", "pytorchReplicaSpecs")
		for _, raw := range specs {
			if spec, ok := raw.(map[string]interface{}); ok {
				if lbls, _, _ := unstructured.NestedStringMap(spec, "template", "metadata", "labels"); lbls[labelEnabled] == "true" {
					return true
				}
			}
		}
	case workload.KindTrainJob:
		return gang.TrainJobTemplateEnabled(u, labelEnabled)
	case workload.KindRayCluster:
		return gang.RayClusterTemplateEnabled(u, labelEnabled)
	case workload.KindRayJob:
		return gang.RayJobTemplateEnabled(u, labelEnabled)
	}
	return false
}

// hibernautRecordsParent reports whether a cached Hibernaut in namespace ns names parent
// workload kind/name (UID uid) as its controller owner or its spec workload.
func (c *Controller) hibernautRecordsParent(kind, ns, name string, uid types.UID) bool {
	if c == nil || ns == "" {
		return false
	}
	c.informersMu.RLock()
	var lister cache.GenericLister
	var synced cache.InformerSynced
	if c.listersReady() && c.hibernautLister != nil && c.hibernautInformerSynced != nil {
		lister = c.hibernautLister
		synced = c.hibernautInformerSynced
	} else {
		lister = c.standbyHibernautLister
		synced = c.standbyHibernautInformerSynced
	}
	c.informersMu.RUnlock()
	if lister == nil || synced == nil || !synced() {
		return false
	}
	objs, err := lister.ByNamespace(ns).List(labels.Everything())
	if err != nil {
		return false
	}
	for _, obj := range objs {
		sm, ok := obj.(*unstructured.Unstructured)
		if !ok || sm == nil {
			continue
		}
		specKind, specName, ownerUID := hibernautParentWorkload(sm)
		if (uid != "" && ownerUID == uid) || (specKind == kind && specName == name) {
			return true
		}
	}
	return false
}

// parentWorkloadManagedByHibernaut reports whether a parent Job, JobSet, or PyTorchJob opted
// into Hibernaut (hibernaut.gke.io/enabled on the object or in a Pod template) or an existing
// Hibernaut records it as its parent workload.
func (c *Controller) parentWorkloadManagedByHibernaut(kind string, obj metav1.Object, templateEnabled bool) bool {
	if obj == nil {
		return false
	}
	if obj.GetLabels()[labelEnabled] == "true" || templateEnabled {
		return true
	}
	return c.hibernautRecordsParent(kind, obj.GetNamespace(), obj.GetName(), obj.GetUID())
}

// recordParentTombstone handles the delete event (or its DeletedFinalStateUnknown tombstone)
// of a parent workload of the given kind. The event carries the parent's last observed
// spec and status, which is often the only evidence of completion when the MultiKueue
// manager deletes the worker-cluster copy right after it finishes, before any reconcile
// observed the completion. Only workloads that Hibernaut manages are recorded. For a
// batch/v1 Job the spec.completions shape is remembered even without completion, so the
// Succeeded-Pod signal can tell single-completion Jobs apart.
func (c *Controller) recordParentTombstone(kind string, obj interface{}) {
	if c == nil {
		return
	}
	if d, ok := obj.(cache.DeletedFinalStateUnknown); ok {
		obj = d.Obj
	}
	switch v := obj.(type) {
	case *batchv1.Job:
		if v == nil || !c.parentWorkloadManagedByHibernaut(workload.KindJob, v, v.Spec.Template.Labels[labelEnabled] == "true") {
			return
		}
		c.rememberParentObservation(workload.KindJob, v.Namespace, v.Name, v.UID, batchJobSucceeded(v), true, ptr.Deref(v.Spec.Completions, 1) <= 1)
	case *unstructured.Unstructured:
		if v == nil {
			return
		}
		k := cmp.Or(strings.TrimSpace(kind), v.GetKind())
		if k != workload.KindJobSet && k != workload.KindPyTorchJob && k != workload.KindTrainJob && k != workload.KindRayJob {
			return
		}
		if !c.parentWorkloadManagedByHibernaut(k, v, unstructuredParentTemplateEnabled(k, v)) {
			return
		}
		if unstructuredParentSucceeded(k, v) {
			c.rememberCompletedWorkload(k, v.GetNamespace(), v.GetName(), v.GetUID())
		}
	case *corev1.Pod:
		if v == nil || !isInjectedHibernautPod(v) || !kindPodSucceededCleanly(v) {
			return
		}
		target, ok := workload.ResolvePodTarget(v)
		if !ok || target.WorkloadKind != workload.KindPod || strings.TrimSpace(target.HibernautName) == "" {
			return
		}
		if v.Labels[labelEnabled] != "true" && !c.hibernautRecordsKindPod(v.Namespace, target.HibernautName) {
			return
		}
		ownerUID := kindPodEffectiveOwnerUID(v)
		createdAt := v.CreationTimestamp.Time
		if createdAt.IsZero() {
			createdAt = c.now()
		}
		getCtx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
		existingSM, err := c.getHibernautReadOnly(getCtx, v.Namespace, target.HibernautName)
		cancel()
		if err == nil && existingSM != nil {
			crCreated := existingSM.GetCreationTimestamp()
			if !crCreated.IsZero() && !v.CreationTimestamp.IsZero() && v.CreationTimestamp.Before(&crCreated) &&
				!kindPodMatchesActiveSMBinding(v, existingSM) {
				return
			}
			if existingOwnerUID := strings.TrimSpace(existingSM.GetAnnotations()[annOwnerUID]); existingOwnerUID != "" {
				if string(ownerUID) != existingOwnerUID {
					return
				}
			}
			if !c.kindPodSucceededCompletesExistingSM(context.Background(), v, existingSM, false) {
				return
			}
			if !crCreated.IsZero() {
				minTS := crCreated.Time.Truncate(time.Second)
				if createdAt.Before(minTS) {
					createdAt = minTS
				}
			}
		}
		c.rememberKindPodCompletion(v.Namespace, target.HibernautName, ownerUID, createdAt)
	}
}

// recordCompletedParentTombstone is recordParentTombstone with the parent kind taken from
// the object (batch/v1 Job, or the Kind of a JobSet or PyTorchJob object).
func (c *Controller) recordCompletedParentTombstone(obj interface{}) {
	c.recordParentTombstone("", obj)
}

// parentTombstoneHandler registers recordParentTombstone for parent workload kind on its
// informer.
func (c *Controller) parentTombstoneHandler(kind string) cache.ResourceEventHandlerFuncs {
	return cache.ResourceEventHandlerFuncs{DeleteFunc: func(obj interface{}) { c.recordParentTombstone(kind, obj) }}
}

// hibernautParentWorkload returns the parent workload kind, name, and controller owner UID
// recorded on Hibernaut sm.
func hibernautParentWorkload(sm *unstructured.Unstructured) (kind, name string, uid types.UID) {
	if sm == nil {
		return "", "", ""
	}
	kind, _, _ = unstructured.NestedString(sm.Object, "spec", "workloadKind")
	name, _, _ = unstructured.NestedString(sm.Object, "spec", "workloadName")
	kind, name = strings.TrimSpace(kind), strings.TrimSpace(name)
	for _, ref := range sm.GetOwnerReferences() {
		if ref.Controller == nil || !*ref.Controller {
			continue
		}
		if kind == "" {
			kind = ref.Kind
		}
		if name == "" {
			name = ref.Name
		}
		if (ref.Kind == kind && ref.Name == name) || (kind == workload.KindStatefulSet && ref.Kind == workload.KindLWS) {
			uid = ref.UID
		}
		break
	}
	if uid == "" && kind == workload.KindPod && sm.GetAnnotations() != nil {
		if rawUID := strings.TrimSpace(sm.GetAnnotations()[annOwnerUID]); rawUID != "" {
			uid = types.UID(rawUID)
		}
	}
	return kind, name, uid
}

// cachedParentWorkloadCompleted reports whether the exact incarnation uid of the parent
// workload is still present in the informer cache (for example, before its delete event was
// processed) and finished successfully under the completion rules of its own kind. An empty
// uid never matches.
func (c *Controller) cachedParentWorkloadCompleted(kind, ns, name string, uid types.UID) bool {
	if uid == "" {
		return false
	}
	switch kind {
	case workload.KindJob:
		if job := c.getCachedJobReadOnly(ns, name); job != nil && job.UID == uid {
			return batchJobSucceeded(job)
		}
	case workload.KindJobSet:
		if js := c.getCachedJobSetReadOnly(ns, name); js != nil && js.GetUID() == uid {
			return unstructuredParentSucceeded(kind, js)
		}
	case workload.KindPyTorchJob:
		if ptj := c.getCachedPyTorchJobReadOnly(ns, name); ptj != nil && ptj.GetUID() == uid {
			return unstructuredParentSucceeded(kind, ptj)
		}
	case workload.KindRayJob:
		if rj := c.getCachedRayJobReadOnly(ns, name); rj != nil && rj.GetUID() == uid {
			return unstructuredParentSucceeded(kind, rj)
		}
	}
	return false
}

// parentJobSingleCompletion reports whether batch/v1 Job ns/name with UID uid runs a single
// completion (spec.completions unset or 1), read from the cached Job or the remembered
// delete tombstone of that exact incarnation. known is false when neither is available.
func (c *Controller) parentJobSingleCompletion(ns, name string, uid types.UID) (single, known bool) {
	if c == nil || uid == "" {
		return false, false
	}
	if job := c.getCachedJobReadOnly(ns, name); job != nil && job.UID == uid {
		return ptr.Deref(job.Spec.Completions, 1) <= 1, true
	}
	if e, ok := c.rememberedParentObservation(workload.KindJob, ns, name, uid); ok && e.shapeKnown {
		return e.singleCompletion, true
	}
	return false, false
}

// podExitedZeroBeforeDeletion reports whether Succeeded Pod p's container containerName
// terminated with exit code 0 strictly before anyone requested the Pod's deletion
// (deletionTimestamp minus deletionGracePeriodSeconds). A container that exited 0 only after
// the deletion request (for example, on SIGTERM during a Kueue or MultiKueue eviction) is
// not evidence that the workload completed. metav1.Time has one-second granularity, so an
// exit in the same second as the request does not count either.
func podExitedZeroBeforeDeletion(p *corev1.Pod, containerName string) bool {
	if p == nil || p.Status.Phase != corev1.PodSucceeded || strings.TrimSpace(containerName) == "" {
		return false
	}
	var term *corev1.ContainerStateTerminated
	for i := range p.Status.ContainerStatuses {
		if p.Status.ContainerStatuses[i].Name == containerName {
			term = p.Status.ContainerStatuses[i].State.Terminated
			break
		}
	}
	if term == nil || term.ExitCode != 0 {
		return false
	}
	if p.DeletionTimestamp == nil {
		return true
	}
	if term.FinishedAt.IsZero() {
		return false
	}
	requested := p.DeletionTimestamp.Time
	if p.DeletionGracePeriodSeconds != nil {
		requested = requested.Add(-time.Duration(*p.DeletionGracePeriodSeconds) * time.Second)
	}
	return term.FinishedAt.Time.Before(requested)
}

func kindPodSucceededCleanly(p *corev1.Pod) bool {
	if p == nil || p.Status.Phase != corev1.PodSucceeded {
		return false
	}
	if p.Annotations[workload.AnnotationBypassed] == "true" ||
		p.Annotations[workload.AnnotationDisownedOnPreemption] == "true" ||
		p.Annotations[workload.AnnotationDisownedReason] != "" {
		return false
	}
	container := ""
	if len(p.Spec.Containers) > 0 {
		container = p.Spec.Containers[0].Name
	} else if len(p.Status.ContainerStatuses) > 0 {
		container = p.Status.ContainerStatuses[0].Name
	}
	if p.DeletionTimestamp != nil || len(p.Status.ContainerStatuses) > 0 {
		return podExitedZeroBeforeDeletion(p, container)
	}
	return true
}

func isInjectedHibernautPod(p *corev1.Pod) bool {
	return p != nil && p.Annotations != nil && p.Annotations["hibernaut.gke.io/injected"] == "true"
}

func isNonControllerKueueWorkloadOwnerRef(ref metav1.OwnerReference) bool {
	if ref.Controller != nil && *ref.Controller {
		return false
	}
	apiVer := strings.TrimSpace(ref.APIVersion)
	return ref.Kind == "Workload" && (apiVer == "kueue.x-k8s.io" || strings.HasPrefix(apiVer, "kueue.x-k8s.io/"))
}

func kindPodEffectiveOwnerRef(p *corev1.Pod) *metav1.OwnerReference {
	if p == nil {
		return nil
	}
	if ctrlRef := metav1.GetControllerOfNoCopy(p); ctrlRef != nil {
		if ctrlRef.UID != "" && ctrlRef.UID != p.UID {
			return ctrlRef
		}
		return nil
	}
	for i := range p.OwnerReferences {
		ref := &p.OwnerReferences[i]
		if isNonControllerKueueWorkloadOwnerRef(*ref) {
			continue
		}
		if ref.UID != "" && ref.UID != p.UID {
			return ref
		}
	}
	return nil
}

func kindPodEffectiveOwnerUID(p *corev1.Pod) types.UID {
	if ref := kindPodEffectiveOwnerRef(p); ref != nil {
		return ref.UID
	}
	return ""
}

func kindPodMatchesActiveSMBinding(p *corev1.Pod, sm *unstructured.Unstructured) bool {
	if p == nil || sm == nil {
		return false
	}
	activePodUID, _, _ := unstructured.NestedString(sm.Object, "status", "activePodUID")
	activePodUID = strings.TrimSpace(activePodUID)
	if activePodUID != "" && p.UID != "" {
		return string(p.UID) == activePodUID
	}
	activePod, _, _ := unstructured.NestedString(sm.Object, "status", "activePod")
	activePod = strings.TrimSpace(activePod)
	if activePod != "" {
		return p.Name != "" && p.Name == activePod
	}
	// When both status.activePod and status.activePodUID are unset (for example a fast-exiting
	// KindPod created across a second boundary before status was stamped), allow matching
	// spec.workloadName with matching ownerUID within a tight second-boundary skew window.
	specName, _, _ := unstructured.NestedString(sm.Object, "spec", "workloadName")
	specName = strings.TrimSpace(specName)
	if specName == "" || p.Name == "" || p.Name != specName {
		return false
	}
	if existingOwnerUID := strings.TrimSpace(sm.GetAnnotations()[annOwnerUID]); existingOwnerUID != "" {
		if string(kindPodEffectiveOwnerUID(p)) != existingOwnerUID {
			return false
		}
	}
	crCreated := sm.GetCreationTimestamp()
	if !crCreated.IsZero() && !p.CreationTimestamp.IsZero() && p.CreationTimestamp.Before(&crCreated) {
		if crCreated.Time.Sub(p.CreationTimestamp.Time) > 10*time.Second {
			return false
		}
	}
	return true
}

func kindPodFinishedOrCreatedTime(p *corev1.Pod, preferredContainer string) time.Time {
	if p == nil {
		return time.Time{}
	}
	container := strings.TrimSpace(preferredContainer)
	if container == "" && len(p.Spec.Containers) > 0 {
		container = strings.TrimSpace(p.Spec.Containers[0].Name)
	}
	for i := range p.Status.ContainerStatuses {
		cs := &p.Status.ContainerStatuses[i]
		if container == "" || cs.Name == container {
			if cs.State.Terminated != nil && !cs.State.Terminated.FinishedAt.IsZero() {
				return cs.State.Terminated.FinishedAt.Time
			}
			break
		}
	}
	return p.CreationTimestamp.Time
}

func parseRFC3339StatusTime(raw string) (time.Time, bool) {
	raw = strings.TrimSpace(raw)
	if raw == "" {
		return time.Time{}, false
	}
	if ts, err := time.Parse(time.RFC3339Nano, raw); err == nil {
		return ts, true
	}
	if ts, err := time.Parse(time.RFC3339, raw); err == nil {
		return ts, true
	}
	return time.Time{}, false
}

func smActiveStateNewerThan(sm *unstructured.Unstructured, refTime time.Time, samePodUIDRunningOrResumed bool) bool {
	if sm == nil || refTime.IsZero() {
		return false
	}
	lastSnap, _, _ := unstructured.NestedString(sm.Object, "status", "lastSnapshotID")
	inProgSnap, _, _ := unstructured.NestedString(sm.Object, "status", "inProgressSnapshotID")
	kueueEvicted, _, _ := unstructured.NestedBool(sm.Object, "status", "kueueEvicted")
	phase, _, _ := unstructured.NestedString(sm.Object, "status", "phase")
	phase = strings.TrimSpace(phase)
	holdsActiveState := strings.TrimSpace(lastSnap) != "" ||
		strings.TrimSpace(inProgSnap) != "" ||
		kueueEvicted ||
		phase == "Suspended" ||
		phase == "Migrating"
	if !holdsActiveState {
		return false
	}
	refSec := refTime.Truncate(time.Second)
	if raw, _, _ := unstructured.NestedString(sm.Object, "status", "lastSnapshotCreatedAt"); raw != "" {
		if ts, ok := parseRFC3339StatusTime(raw); ok && ts.Truncate(time.Second).After(refSec) {
			return true
		}
	}
	skipTransitionSkew := samePodUIDRunningOrResumed &&
		strings.TrimSpace(inProgSnap) == "" &&
		!kueueEvicted &&
		phase != "Suspended" &&
		phase != "Migrating"
	if !skipTransitionSkew {
		if raw, _, _ := unstructured.NestedString(sm.Object, "status", "lastTransitionTime"); raw != "" {
			if ts, ok := parseRFC3339StatusTime(raw); ok && ts.Truncate(time.Second).After(refSec) {
				return true
			}
		}
	}
	return false
}

func (c *Controller) kindPodSucceededCompletesExistingSM(ctx context.Context, p *corev1.Pod, existingSM *unstructured.Unstructured, checkKueueWorkload bool) bool {
	if p == nil {
		return false
	}
	if existingSM == nil {
		return true
	}
	activePod, _, _ := unstructured.NestedString(existingSM.Object, "status", "activePod")
	activePod = strings.TrimSpace(activePod)
	if activePod != "" && activePod != p.Name {
		return false
	}
	activePodUID, _, _ := unstructured.NestedString(existingSM.Object, "status", "activePodUID")
	activePodUID = strings.TrimSpace(activePodUID)
	if activePodUID != "" && p.UID != "" && string(p.UID) != activePodUID {
		return false
	}
	sameUID := activePodUID != "" && p.UID != "" && string(p.UID) == activePodUID
	statusContainer, _, _ := unstructured.NestedString(existingSM.Object, "status", "containerName")
	podRefTime := kindPodFinishedOrCreatedTime(p, statusContainer)
	if smActiveStateNewerThan(existingSM, podRefTime, sameUID) {
		return false
	}
	if checkKueueWorkload && c.hasUnfinishedKueueWorkloadForHibernaut(ctx, existingSM) {
		return false
	}
	return true
}

// succeededPodForMigration returns the name of a Pod of Hibernaut sm whose success proves
// that its workload (parent kind and name, controller owner UID ownerUID) completed, or "".
// A Succeeded Pod is completion evidence only when all of these
// hold, so a genuine eviction is never turned into a completion:
//   - The workload is single-completion: a standalone workload-key Pod (KindPod), or a
//     batch/v1 Job whose spec.completions is unset or 1, read from the cached Job or its
//     remembered delete tombstone. JobSet, PyTorchJob, Jobs with completions > 1, and Jobs
//     of unknown shape rely on the UID-scoped parent signals only.
//   - The Pod belongs to the current incarnation: it was created no earlier than the
//     Hibernaut, it is controlled by the Job with UID ownerUID (KindJob) or by no controller
//     (KindPod), and it matches status.activePod when recorded.
//   - The Pod was never disowned.
//   - Its main container (status.containerName, else the first container) terminated with
//     exit code 0 strictly before the Pod's deletion was requested.
func (c *Controller) succeededPodForMigration(ctx context.Context, sm *unstructured.Unstructured, kind, name string, ownerUID types.UID) string {
	if c == nil || sm == nil {
		return ""
	}
	ns := sm.GetNamespace()
	switch kind {
	case workload.KindPod:
	case workload.KindJob:
		if single, known := c.parentJobSingleCompletion(ns, name, ownerUID); !known || !single {
			return ""
		}
	default:
		return ""
	}
	crCreated := sm.GetCreationTimestamp()
	if crCreated.IsZero() {
		return ""
	}
	activePod, _, _ := unstructured.NestedString(sm.Object, "status", "activePod")
	statusContainer, _, _ := unstructured.NestedString(sm.Object, "status", "containerName")
	activePod, statusContainer = strings.TrimSpace(activePod), strings.TrimSpace(statusContainer)
	pods, err := c.listPodsForMigrationReadOnly(ctx, ns, sm.GetName())
	if err != nil {
		return ""
	}
	for _, p := range pods {
		if p == nil || p.CreationTimestamp.IsZero() {
			continue
		}
		if p.CreationTimestamp.Before(&crCreated) && !(kind == workload.KindPod && kindPodMatchesActiveSMBinding(p, sm)) {
			continue
		}
		if p.Annotations[workload.AnnotationDisownedOnPreemption] == "true" || p.Annotations[workload.AnnotationDisownedReason] != "" {
			continue
		}
		if activePod != "" && p.Name != activePod {
			continue
		}
		if kind == workload.KindPod {
			if !isInjectedHibernautPod(p) {
				continue
			}
			if t, ok := workload.ResolvePodTarget(p); ok {
				if t.WorkloadKind != workload.KindPod || t.HibernautName != sm.GetName() {
					continue
				}
			} else if !podMatchesMigration(p, sm.GetName()) {
				continue
			}
		}
		ref := metav1.GetControllerOfNoCopy(p)
		if kind == workload.KindJob && (ref == nil || ref.Kind != workload.KindJob || ref.UID != ownerUID) {
			continue
		}
		if kind == workload.KindPod {
			if ref != nil {
				switch ref.Kind {
				case workload.KindJob, workload.KindJobSet, workload.KindPyTorchJob, workload.KindStatefulSet,
					"ReplicaSet", "Deployment", "DaemonSet", "ReplicationController":
					continue
				}
			}
			effOwnerUID := kindPodEffectiveOwnerUID(p)
			if ownerUID != "" && effOwnerUID != ownerUID {
				continue
			}
			if !c.kindPodSucceededCompletesExistingSM(ctx, p, sm, true) {
				continue
			}
		}
		container := statusContainer
		if container == "" && len(p.Spec.Containers) > 0 {
			container = p.Spec.Containers[0].Name
		}
		if !podExitedZeroBeforeDeletion(p, container) {
			continue
		}
		return p.Name
	}
	return ""
}

// hibernautWorkloadCompleted reports whether the workload behind Hibernaut sm completed
// successfully, and why, using every signal that survives the parent workload's deletion:
// Hibernaut status (phase Completed or gcCleanedUp), completions of the same parent UID
// remembered from reconcile observations and parent informer delete tombstones, the same
// parent UID still cached in the informer, and the restricted Succeeded-Pod signal of
// succeededPodForMigration.
func (c *Controller) hibernautWorkloadCompleted(ctx context.Context, sm *unstructured.Unstructured) (bool, string) {
	if c == nil || sm == nil {
		return false, ""
	}
	if phase, _, _ := unstructured.NestedString(sm.Object, "status", "phase"); phase == "Completed" {
		return true, "status.phase=Completed"
	}
	if cleaned, _, _ := unstructured.NestedBool(sm.Object, "status", "gcCleanedUp"); cleaned {
		return true, "status.gcCleanedUp=true"
	}
	ns := sm.GetNamespace()
	kind, name, ownerUID := hibernautParentWorkload(sm)
	if kind == workload.KindPod && c.completedKindPodRememberedForSM(ctx, sm, ownerUID) {
		return true, fmt.Sprintf("completion of Pod migration %s/%s was observed before its deletion", ns, sm.GetName())
	}
	if kind != "" && name != "" {
		if c.completedWorkloadRemembered(kind, ns, name, ownerUID) {
			return true, fmt.Sprintf("completion of %s %s/%s was observed before its deletion", kind, ns, name)
		}
		if c.cachedParentWorkloadCompleted(kind, ns, name, ownerUID) {
			return true, fmt.Sprintf("cached %s %s/%s finished successfully", kind, ns, name)
		}
	}
	if podName := c.succeededPodForMigration(ctx, sm, kind, name, ownerUID); podName != "" {
		return true, fmt.Sprintf("Pod %s/%s of the single-completion workload exited 0 before its deletion was requested", ns, podName)
	}
	return false, ""
}

func (c *Controller) parentWorkloadMetadataForHibernaut(ctx context.Context, sm *unstructured.Unstructured) (map[string]string, map[string]string, bool) {
	if c == nil || sm == nil {
		return nil, nil, false
	}
	ns := strings.TrimSpace(sm.GetNamespace())
	kind, name, ownerUID := hibernautParentWorkload(sm)
	if ns == "" || kind == "" || name == "" {
		return nil, nil, false
	}
	switch kind {
	case workload.KindJob:
		job := c.getCachedJobReadOnly(ns, name)
		if job != nil && ownerUID != "" && job.UID != ownerUID {
			job = nil
		}
		if job == nil && c.clientset != nil {
			if fetched, err := c.clientset.BatchV1().Jobs(ns).Get(ctx, name, metav1.GetOptions{}); err == nil && fetched != nil && (ownerUID == "" || fetched.UID == ownerUID) {
				job = fetched
			}
		}
		if job != nil {
			return mergeStringMaps(job.Labels, job.Spec.Template.Labels), mergeStringMaps(job.Annotations, job.Spec.Template.Annotations), true
		}
	case workload.KindJobSet:
		js := c.getCachedJobSetReadOnly(ns, name)
		if js != nil && ownerUID != "" && js.GetUID() != ownerUID {
			js = nil
		}
		if js == nil && c.dynClient != nil {
			if fetched, err := c.dynClient.Resource(jobSetGVR).Namespace(ns).Get(ctx, name, metav1.GetOptions{}); err == nil && fetched != nil && (ownerUID == "" || fetched.GetUID() == ownerUID) {
				js = fetched
			}
		}
		if js != nil {
			return js.GetLabels(), js.GetAnnotations(), true
		}
	case workload.KindPyTorchJob:
		ptj := c.getCachedPyTorchJobReadOnly(ns, name)
		if ptj != nil && ownerUID != "" && ptj.GetUID() != ownerUID {
			ptj = nil
		}
		if ptj == nil && c.dynClient != nil {
			if fetched, err := c.dynClient.Resource(pyTorchJobGVR).Namespace(ns).Get(ctx, name, metav1.GetOptions{}); err == nil && fetched != nil && (ownerUID == "" || fetched.GetUID() == ownerUID) {
				ptj = fetched
			}
		}
		if ptj != nil {
			return ptj.GetLabels(), ptj.GetAnnotations(), true
		}
	case workload.KindStatefulSet:
		sts := c.getCachedStatefulSetReadOnly(ns, name)
		if sts != nil && ownerUID != "" && sts.UID != ownerUID {
			sts = nil
		}
		if sts == nil && c.clientset != nil {
			if fetched, err := c.clientset.AppsV1().StatefulSets(ns).Get(ctx, name, metav1.GetOptions{}); err == nil && fetched != nil && (ownerUID == "" || fetched.UID == ownerUID) {
				sts = fetched
			}
		}
		if sts != nil {
			return mergeStringMaps(sts.Labels, sts.Spec.Template.Labels), mergeStringMaps(sts.Annotations, sts.Spec.Template.Annotations), true
		}
	case workload.KindDeployment:
		dep := c.getCachedDeploymentReadOnly(ns, name)
		if dep != nil && ownerUID != "" && dep.UID != ownerUID {
			dep = nil
		}
		if dep == nil && c.clientset != nil {
			if fetched, err := c.clientset.AppsV1().Deployments(ns).Get(ctx, name, metav1.GetOptions{}); err == nil && fetched != nil && (ownerUID == "" || fetched.UID == ownerUID) {
				dep = fetched
			}
		}
		if dep != nil {
			return mergeStringMaps(dep.Labels, dep.Spec.Template.Labels), mergeStringMaps(dep.Annotations, dep.Spec.Template.Annotations), true
		}
	}
	return nil, nil, false
}

// shouldPreserveSnapshotsOnDelete evaluates hibernautWorkloadCompleted BEFORE
// workload.ShouldPreserveSnapshotOnDelete: a completed run is never preserved for MultiKueue
// continuation and never retained under failed-snapshot post-mortem TTL, even on a retried GC
// pass after status.phase=Completed was persisted. completedReason is
// non-empty whenever the workload completed. Delete-time retention trusts only controller-owned
// spec/status fields and live verified parent workload metadata, never user-writable Hibernaut
// CR annotations or labels.
func (c *Controller) shouldPreserveSnapshotsOnDelete(ctx context.Context, sm *unstructured.Unstructured) (preserve bool, completedReason string) {
	if done, why := c.hibernautWorkloadCompleted(ctx, sm); done {
		return false, why
	}
	if sm == nil {
		return false, ""
	}
	if sm.GetAnnotations()[workload.AnnotationPurgeOnDelete] == "true" || sm.GetLabels()[workload.AnnotationPurgeOnDelete] == "true" {
		return false, ""
	}
	lastSnap, _, _ := unstructured.NestedString(sm.Object, "status", "lastSnapshotID")
	if strings.TrimSpace(lastSnap) == "" {
		return false, ""
	}
	wlKind, _, _ := unstructured.NestedString(sm.Object, "spec", "workloadKind")
	hasExternalFinalizersOnly := len(sm.GetFinalizers()) > 0 && !slices.Contains(sm.GetFinalizers(), gcFinalizer)
	if (strings.TrimSpace(wlKind) == workload.KindPod || (strings.TrimSpace(wlKind) == "" && len(sm.GetOwnerReferences()) == 0)) &&
		len(sm.GetOwnerReferences()) == 0 && sm.GetDeletionTimestamp() != nil && !hasExternalFinalizersOnly {
		return false, ""
	}
	if workload.ShouldPreserveSnapshotOnDelete(sm) {
		return true, ""
	}
	if parentLabels, parentAnns, ok := c.parentWorkloadMetadataForHibernaut(ctx, sm); ok {
		if parentAnns[workload.AnnotationPurgeOnDelete] == "true" || parentLabels[workload.AnnotationPurgeOnDelete] == "true" {
			return false, ""
		}
		if hasCrossClusterMetadata(parentLabels, parentAnns) {
			return true, ""
		}
		phase, _, _ := unstructured.NestedString(sm.Object, "status", "phase")
		kueueEvicted, _, _ := unstructured.NestedBool(sm.Object, "status", "kueueEvicted")
		if strings.TrimSpace(parentLabels[workload.LabelKueuePrebuiltWorkload]) != "" {
			if kueueEvicted || phase == "Suspended" || phase == "Migrating" || phase == "Snapshotting" || phase == "Resumed" {
				return true, ""
			}
		}
	}
	return false, ""
}

// updateCompletedHibernautStatus merges updates into the status of Hibernaut live and persists
// them, re-reading the live object on conflicts (for example, when the garbage collector marks
// the Hibernaut for deletion right after its parent completed and was deleted) so the
// completed-workload GC markers are not silently lost. It returns the
// persisted Hibernaut, or nil without an error when the Hibernaut is gone or was replaced by
// another incarnation.
func (c *Controller) updateCompletedHibernautStatus(ctx context.Context, live *unstructured.Unstructured, updates map[string]interface{}) (*unstructured.Unstructured, error) {
	if c == nil || c.dynClient == nil || live == nil {
		return nil, nil
	}
	ns, name, uid := live.GetNamespace(), live.GetName(), live.GetUID()
	cur := live
	var lastErr error
	for attempt := 0; attempt < 3; attempt++ {
		if attempt > 0 {
			latest, err := c.dynClient.Resource(hibernautGVR).Namespace(ns).Get(ctx, name, metav1.GetOptions{})
			if err != nil {
				if apierrors.IsNotFound(err) {
					return nil, nil
				}
				return nil, err
			}
			if uid != "" && latest.GetUID() != "" && latest.GetUID() != uid {
				return nil, nil
			}
			cur = latest
		}
		obj := cur.DeepCopy()
		status, _, _ := unstructured.NestedMap(obj.Object, "status")
		if status == nil {
			status = map[string]interface{}{}
		}
		for k, v := range updates {
			if v == nil {
				delete(status, k)
			} else {
				status[k] = v
			}
		}
		_ = unstructured.SetNestedMap(obj.Object, status, "status")
		updated, err := c.dynClient.Resource(hibernautGVR).Namespace(ns).UpdateStatus(ctx, obj, metav1.UpdateOptions{})
		if err == nil {
			c.detectAndWarnStaleCRDSchema(ctx, ns, name, status, updated)
			return updated, nil
		}
		if apierrors.IsNotFound(err) {
			return nil, nil
		}
		if !apierrors.IsConflict(err) {
			return nil, err
		}
		lastErr = err
	}
	return nil, lastErr
}
