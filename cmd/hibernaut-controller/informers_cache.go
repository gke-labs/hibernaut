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
	"net/http"
	"os"
	"reflect"
	"slices"
	"strconv"
	"strings"
	"time"

	appsv1 "k8s.io/api/apps/v1"
	batchv1 "k8s.io/api/batch/v1"
	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/labels"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"k8s.io/client-go/dynamic"
	"k8s.io/client-go/kubernetes"
	corelisters "k8s.io/client-go/listers/core/v1"
	"k8s.io/client-go/rest"
	"k8s.io/client-go/tools/cache"

	"github.com/gke-labs/hibernaut/pkg/events"
	"github.com/gke-labs/hibernaut/pkg/metrics"
	"github.com/gke-labs/hibernaut/pkg/workload"
)

func wrapRestConfigTransport(restCfg *rest.Config, component string) {
	if restCfg == nil {
		return
	}
	prev := restCfg.WrapTransport
	restCfg.WrapTransport = func(rt http.RoundTripper) http.RoundTripper {
		if prev != nil {
			rt = prev(rt)
		}
		return metrics.WrapK8sClientTransport(component, rt)
	}
}

func configureControllerRestConfig(restCfg *rest.Config) {
	if restCfg == nil {
		return
	}
	restCfg.QPS = float32(parsePositiveFloatEnv("HIBERNAUT_KUBE_QPS", float64(defaultControllerKubeQPS)))
	burst := defaultControllerKubeBurst
	if raw := strings.TrimSpace(os.Getenv("HIBERNAUT_KUBE_BURST")); raw != "" {
		if n, err := strconv.Atoi(raw); err == nil && n > 0 {
			burst = n
		}
	}
	restCfg.Burst = burst
	wrapRestConfigTransport(restCfg, "controller")
}

func configureWebhookRestConfig(restCfg *rest.Config) {
	if restCfg == nil {
		return
	}
	restCfg.QPS = float32(parsePositiveFloatEnv("HIBERNAUT_WEBHOOK_KUBE_QPS", float64(defaultWebhookKubeQPS)))
	burst := defaultWebhookKubeBurst
	if raw := strings.TrimSpace(os.Getenv("HIBERNAUT_WEBHOOK_KUBE_BURST")); raw != "" {
		if n, err := strconv.Atoi(raw); err == nil && n > 0 {
			burst = n
		}
	}
	restCfg.Burst = burst
	wrapRestConfigTransport(restCfg, "webhook")
}

func configureGangRestConfig(restCfg *rest.Config) {
	if restCfg == nil {
		return
	}
	restCfg.QPS = float32(parsePositiveFloatEnv("HIBERNAUT_GANG_KUBE_QPS", float64(defaultGangKubeQPS)))
	burst := defaultGangKubeBurst
	if raw := strings.TrimSpace(os.Getenv("HIBERNAUT_GANG_KUBE_BURST")); raw != "" {
		if n, err := strconv.Atoi(raw); err == nil && n > 0 {
			burst = n
		}
	}
	restCfg.Burst = burst
	wrapRestConfigTransport(restCfg, "gang")
}

func (c *Controller) webhookKubeClient() kubernetes.Interface {
	if c == nil {
		return nil
	}
	if c.webhookClientset != nil {
		return c.webhookClientset
	}
	return c.clientset
}

func (c *Controller) webhookDynamicClient() dynamic.Interface {
	if c == nil {
		return nil
	}
	if c.webhookDynClient != nil {
		return c.webhookDynClient
	}
	return c.dynClient
}

func (c *Controller) gangKubeClient() kubernetes.Interface {
	if c == nil {
		return nil
	}
	if c.gangClientset != nil {
		return c.gangClientset
	}
	return c.webhookKubeClient()
}

func (c *Controller) gangDynamicClient() dynamic.Interface {
	if c == nil {
		return nil
	}
	if c.gangDynClient != nil {
		return c.gangDynClient
	}
	return c.webhookDynamicClient()
}

func (c *Controller) isStandby() bool {
	return c != nil && c.leaderElectionEnabled.Load() && !c.isLeader.Load()
}

func (c *Controller) listersReady() bool {
	return c != nil && c.informersSynced.Load()
}

func (c *Controller) informersReadyForGC() bool {
	if c == nil {
		return true
	}
	c.informersMu.RLock()
	gen := c.informerGen.Load()
	var syncFuncs []cache.InformerSynced
	for _, fn := range []cache.InformerSynced{
		c.podInformerSynced,
		c.disownedPodInformerSynced,
		c.nodeInformerSynced,
		c.jobInformerSynced,
		c.stsInformerSynced,
		c.deployInformerSynced,
		c.rsInformerSynced,
		c.hibernautInformerSynced,
	} {
		if fn != nil {
			syncFuncs = append(syncFuncs, fn)
		}
	}
	c.informersMu.RUnlock()
	if gen == 0 && len(syncFuncs) == 0 {
		return true
	}
	if !c.informersSynced.Load() {
		return false
	}
	for _, fn := range syncFuncs {
		if !fn() {
			return false
		}
	}
	return true
}

func (c *Controller) emitEvent(ctx context.Context, eventType, reason, message string, refs ...events.ObjectRef) {
	if c == nil || strings.TrimSpace(reason) == "" {
		return
	}
	if c.asyncEvents != nil {
		c.asyncEvents.Emit("hibernaut-controller", "", eventType, reason, message, refs...)
		return
	}
	if c.clientset == nil {
		return
	}
	events.Emit(ctx, c.clientset, "hibernaut-controller", "", eventType, reason, message, refs...)
}

func (c *Controller) canEmitEvents() bool {
	return c != nil && (c.asyncEvents != nil || c.clientset != nil)
}

func (c *Controller) invalidateCommittedSnapshotCache(snapID string) {
	if c == nil {
		return
	}
	c.snapshotIndexCache.InvalidateSnapshot(snapID)
	c.zeroGPUSnapBytesCache.InvalidateSnapshot(snapID)
}

func stripLastAppliedAnnotationMap(anns map[string]string) (map[string]string, bool) {
	if len(anns) == 0 {
		return anns, false
	}
	if _, has := anns[lastAppliedConfigAnnotation]; !has {
		return anns, false
	}
	cleaned := make(map[string]string, len(anns)-1)
	for k, v := range anns {
		if k != lastAppliedConfigAnnotation {
			cleaned[k] = v
		}
	}
	if len(cleaned) == 0 {
		return nil, true
	}
	return cleaned, true
}

func podMigrationIndexFunc(obj interface{}) ([]string, error) {
	if d, ok := obj.(cache.DeletedFinalStateUnknown); ok {
		obj = d.Obj
	}
	p, ok := obj.(*corev1.Pod)
	if !ok || p == nil {
		return nil, nil
	}
	if p.Annotations != nil && p.Annotations[workload.AnnotationBypassed] == "true" {
		return nil, nil
	}
	ns := strings.TrimSpace(p.Namespace)
	if ns == "" {
		ns = "default"
	}
	var keys []string
	addKey := func(mig string) {
		mig = strings.TrimSpace(mig)
		if mig == "" {
			return
		}
		k := ns + "/" + mig
		if !slices.Contains(keys, k) {
			keys = append(keys, k)
		}
	}
	if p.Labels != nil {
		addKey(p.Labels[workload.LabelMigration])
	}
	if p.Annotations != nil {
		addKey(p.Annotations[workload.LabelMigration])
		addKey(p.Annotations["hibernaut.gke.io/migration-name"])
		addKey(p.Annotations["hibernaut.gke.io/original-migration"])
	}
	if isHibernautManagedPod(p) {
		if t, ok := workload.ResolvePodTarget(p); ok {
			addKey(t.HibernautName)
		}
	}
	return keys, nil
}

func normalizeRestoreFromSnapshotID(raw string) string {
	return strings.TrimSpace(strings.TrimPrefix(strings.TrimSpace(raw), pendingRestorePrefix))
}

func podRestoreFromIndexFunc(obj interface{}) ([]string, error) {
	if d, ok := obj.(cache.DeletedFinalStateUnknown); ok {
		obj = d.Obj
	}
	p, ok := obj.(*corev1.Pod)
	if !ok || p == nil || p.Annotations == nil {
		return nil, nil
	}
	if p.Status.Phase == corev1.PodSucceeded || p.Status.Phase == corev1.PodFailed {
		return nil, nil
	}
	snapID := normalizeRestoreFromSnapshotID(p.Annotations[annRestoreFrom])
	if snapID == "" {
		return nil, nil
	}
	ns := strings.TrimSpace(p.Namespace)
	if ns == "" {
		return []string{snapID}, nil
	}
	return []string{ns + "/" + snapID, snapID}, nil
}

// hasInformerPodRestoringFrom checks the synced Pod byRestoreFrom indexers in O(1)
// for any non-terminal, non-disowned Pod referencing snapID. Disowned Pods are
// intentionally excluded from orphan reference protection so stuck terminating
// disowned Pods cannot pin snapshots indefinitely.
func (c *Controller) hasInformerPodRestoringFrom(ns, snapID string) (referenced bool, synced bool) {
	snapID = strings.TrimSpace(snapID)
	ns = strings.TrimSpace(ns)
	if c == nil || snapID == "" || !c.listersReady() {
		return false, false
	}
	c.informersMu.RLock()
	podIdx := c.podIndexer
	podSynced := c.podInformerSynced
	disIdx := c.disownedPodIndexer
	disSynced := c.disownedPodInformerSynced
	c.informersMu.RUnlock()
	if podIdx == nil || podSynced == nil || !podSynced() {
		return false, false
	}
	if disIdx != nil && (disSynced == nil || !disSynced()) {
		return false, false
	}
	indexKey := snapID
	if ns != "" {
		indexKey = ns + "/" + snapID
	}
	checkIndexer := func(idx cache.Indexer) (bool, bool) {
		if idx == nil {
			return false, true
		}
		objs, err := idx.ByIndex(podByRestoreFromIndex, indexKey)
		if err != nil {
			return false, false
		}
		for _, obj := range objs {
			p, ok := obj.(*corev1.Pod)
			if !ok || p == nil {
				continue
			}
			if ns != "" && p.Namespace != ns {
				continue
			}
			if p.Status.Phase == corev1.PodSucceeded || p.Status.Phase == corev1.PodFailed || isPodDisowned(p) {
				continue
			}
			if p.DeletionTimestamp != nil && isPodRestoreProvenFinished(p) {
				continue
			}
			if normalizeRestoreFromSnapshotID(p.Annotations[annRestoreFrom]) == snapID {
				return true, true
			}
		}
		return false, true
	}
	podRef, podOK := checkIndexer(podIdx)
	if !podOK {
		return false, false
	}
	if podRef {
		return true, true
	}
	disRef, disOK := checkIndexer(disIdx)
	if !disOK {
		return false, false
	}
	return disRef, true
}

func isPodRestoreProvenFinished(p *corev1.Pod) bool {
	if p == nil || p.Annotations == nil {
		return false
	}
	return strings.TrimSpace(p.Annotations["hibernaut.gke.io/restored"]) == "true" ||
		strings.TrimSpace(p.Annotations["hibernaut.gke.io/cold-restarted"]) == "true"
}

func (c *Controller) informerTransformFunc() cache.TransformFunc {
	return func(obj interface{}) (interface{}, error) {
		switch v := obj.(type) {
		case *corev1.Pod:
			if v == nil {
				return obj, nil
			}
			return c.slimPodForCache(v), nil
		case *corev1.Node:
			if v == nil {
				return obj, nil
			}
			return slimNodeForCache(v), nil
		case *batchv1.Job:
			if v == nil {
				return obj, nil
			}
			return slimJobForCache(v), nil
		case *appsv1.StatefulSet:
			if v == nil {
				return obj, nil
			}
			return slimStatefulSetForCache(v), nil
		case *appsv1.Deployment:
			if v == nil {
				return obj, nil
			}
			return slimDeploymentForCache(v), nil
		case *appsv1.ReplicaSet:
			if v == nil {
				return obj, nil
			}
			return slimReplicaSetForCache(v), nil
		case *unstructured.Unstructured:
			if v == nil || v.Object == nil {
				return obj, nil
			}
			return slimUnstructuredForCache(v), nil
		default:
			if acc, err := meta.Accessor(obj); err == nil && acc != nil {
				if len(acc.GetManagedFields()) > 0 {
					acc.SetManagedFields(nil)
				}
				if cleaned, changed := stripLastAppliedAnnotationMap(acc.GetAnnotations()); changed {
					acc.SetAnnotations(cleaned)
				}
			}
			return obj, nil
		}
	}
}

func (c *Controller) getCachedPodReadOnly(ns, name string) *corev1.Pod {
	if !c.listersReady() || ns == "" || name == "" {
		return nil
	}
	c.informersMu.RLock()
	lister := c.podLister
	synced := c.podInformerSynced
	disownedLister := c.disownedPodLister
	disownedSynced := c.disownedPodInformerSynced
	c.informersMu.RUnlock()
	if lister != nil && synced != nil && synced() {
		if p, err := lister.Pods(ns).Get(name); err == nil && p != nil {
			return p
		}
	}
	if disownedLister != nil && disownedSynced != nil && disownedSynced() {
		if p, err := disownedLister.Pods(ns).Get(name); err == nil && p != nil {
			return p
		}
	}
	return nil
}

func (c *Controller) getCachedPod(ns, name string) *corev1.Pod {
	p := c.getCachedPodReadOnly(ns, name)
	if p == nil {
		return nil
	}
	return p.DeepCopy()
}

// getCachedGangPodReadOnly reads a Pod from the synced leader Pod lister or, on a standby
// replica, the synced standby Pod indexer. The second return value reports whether a synced
// Pod cache was available.
func (c *Controller) getCachedGangPodReadOnly(ns, name string) (*corev1.Pod, bool) {
	if c == nil || ns == "" || name == "" {
		return nil, false
	}
	c.informersMu.RLock()
	leaderReady := c.listersReady()
	lister := c.podLister
	synced := c.podInformerSynced
	disownedLister := c.disownedPodLister
	disownedSynced := c.disownedPodInformerSynced
	standbyIndexer := c.standbyPodIndexer
	standbySynced := c.standbyPodInformerSynced
	standbyDisownedIndexer := c.standbyDisownedPodIndexer
	standbyDisownedSynced := c.standbyDisownedPodInformerSynced
	c.informersMu.RUnlock()
	if leaderReady && lister != nil && synced != nil && synced() {
		if p, err := lister.Pods(ns).Get(name); err == nil && p != nil {
			return p, true
		}
		if disownedLister != nil && disownedSynced != nil && disownedSynced() {
			if p, err := disownedLister.Pods(ns).Get(name); err == nil && p != nil {
				return p, true
			}
		}
		return nil, true
	}
	if standbyIndexer != nil && standbySynced != nil && standbySynced() {
		key := ns + "/" + name
		if obj, exists, err := standbyIndexer.GetByKey(key); err == nil && exists {
			if p, ok := obj.(*corev1.Pod); ok && p != nil {
				return p, true
			}
		}
		if standbyDisownedIndexer != nil && standbyDisownedSynced != nil && standbyDisownedSynced() {
			if obj, exists, err := standbyDisownedIndexer.GetByKey(key); err == nil && exists {
				if p, ok := obj.(*corev1.Pod); ok && p != nil {
					return p, true
				}
			}
		}
		return nil, true
	}
	return nil, false
}

func (c *Controller) getCachedNodeReadOnly(name string) *corev1.Node {
	if c == nil || name == "" {
		return nil
	}
	c.informersMu.RLock()
	leaderReady := c.listersReady()
	lister := c.nodeLister
	synced := c.nodeInformerSynced
	standbyLister := c.standbyNodeLister
	standbySynced := c.standbyNodeInformerSynced
	c.informersMu.RUnlock()
	if leaderReady && lister != nil && synced != nil && synced() {
		if n, err := lister.Get(name); err == nil && n != nil {
			return n
		}
		return nil
	}
	if standbyLister != nil && standbySynced != nil && standbySynced() {
		if n, err := standbyLister.Get(name); err == nil && n != nil {
			return n
		}
	}
	return nil
}

func (c *Controller) getCachedNode(name string) *corev1.Node {
	n := c.getCachedNodeReadOnly(name)
	if n == nil {
		return nil
	}
	return n.DeepCopy()
}

const maxCachedMachineFamilyEntries = 16384

func (c *Controller) recordNodeMachineFamily(node *corev1.Node) {
	if c == nil || node == nil {
		return
	}
	name := strings.TrimSpace(node.Name)
	fam := workload.ExtractNodeMachineFamily(node)
	if name == "" || fam == "" {
		return
	}
	c.sourceMachineFamilyMu.Lock()
	defer c.sourceMachineFamilyMu.Unlock()
	if c.nodeMachineFamilies == nil {
		c.nodeMachineFamilies = make(map[string]string)
	}
	if len(c.nodeMachineFamilies) >= maxCachedMachineFamilyEntries {
		if _, exists := c.nodeMachineFamilies[name]; !exists {
			// Drop one arbitrary entry to keep the map strictly bounded.
			for k := range c.nodeMachineFamilies {
				delete(c.nodeMachineFamilies, k)
				break
			}
		}
	}
	c.nodeMachineFamilies[name] = fam
}

func (c *Controller) recordNodeMachineFamilyFromObj(obj interface{}) {
	if d, ok := obj.(cache.DeletedFinalStateUnknown); ok {
		obj = d.Obj
	}
	if n, ok := obj.(*corev1.Node); ok && n != nil {
		c.recordNodeMachineFamily(n)
	}
}

func (c *Controller) lookupNodeMachineFamily(ctx context.Context, nodeName string) string {
	nodeName = strings.TrimSpace(nodeName)
	if c == nil || nodeName == "" {
		return ""
	}
	if cached := c.getCachedNodeReadOnly(nodeName); cached != nil {
		if fam := workload.ExtractNodeMachineFamily(cached); fam != "" {
			c.recordNodeMachineFamily(cached)
			return fam
		}
	}
	c.sourceMachineFamilyMu.RLock()
	if c.nodeMachineFamilies != nil {
		if fam := c.nodeMachineFamilies[nodeName]; fam != "" {
			c.sourceMachineFamilyMu.RUnlock()
			return fam
		}
	}
	c.sourceMachineFamilyMu.RUnlock()

	// Never issue a live apiserver Node GET on the production webhook hot path once
	// leader or standby node informers are synced. Fall back only when informers are
	// not configured (such as unit tests or pre-sync startup).
	c.informersMu.RLock()
	hasSyncedNodeInformer := (c.listersReady() && c.nodeLister != nil && c.nodeInformerSynced != nil && c.nodeInformerSynced()) ||
		(c.standbyNodeLister != nil && c.standbyNodeInformerSynced != nil && c.standbyNodeInformerSynced())
	c.informersMu.RUnlock()
	if hasSyncedNodeInformer {
		return ""
	}
	if kubeClient := c.webhookKubeClient(); kubeClient != nil {
		if n, err := kubeClient.CoreV1().Nodes().Get(ctx, nodeName, metav1.GetOptions{}); err == nil && n != nil {
			if fam := workload.ExtractNodeMachineFamily(n); fam != "" {
				c.recordNodeMachineFamily(n)
				return fam
			}
		}
	}
	return ""
}

func (c *Controller) recordMigrationSourceMachineFamily(ns, smName, family string) {
	if c == nil {
		return
	}
	ns = strings.TrimSpace(ns)
	smName = strings.TrimSpace(smName)
	fam := strings.ToLower(strings.TrimSpace(family))
	if ns == "" || smName == "" || fam == "" || workload.IsAcceleratorMachineFamilyOrType(fam, "") {
		return
	}
	key := ns + "/" + smName
	c.sourceMachineFamilyMu.Lock()
	defer c.sourceMachineFamilyMu.Unlock()
	if c.migrationSourceFamily == nil {
		c.migrationSourceFamily = make(map[string]string)
	}
	if len(c.migrationSourceFamily) >= maxCachedMachineFamilyEntries {
		if _, exists := c.migrationSourceFamily[key]; !exists {
			for k := range c.migrationSourceFamily {
				delete(c.migrationSourceFamily, k)
				break
			}
		}
	}
	c.migrationSourceFamily[key] = fam
}

func (c *Controller) clearMigrationSourceMachineFamily(ns, smName string) {
	if c == nil {
		return
	}
	key := strings.TrimSpace(ns) + "/" + strings.TrimSpace(smName)
	c.sourceMachineFamilyMu.Lock()
	if c.migrationSourceFamily != nil {
		delete(c.migrationSourceFamily, key)
	}
	c.sourceMachineFamilyMu.Unlock()
}

// persistSourceMachineFamilyOnHibernautWithClient persists or clears
// hibernaut.gke.io/source-machine-family on the Hibernaut CR using RBAC-allowed Update
// (never Patch), issuing a write ONLY when the annotation value actually changes.
func (c *Controller) persistSourceMachineFamilyOnHibernautWithClient(
	ctx context.Context,
	dynClient dynamic.Interface,
	ns, smName, family string,
) *unstructured.Unstructured {
	ns = strings.TrimSpace(ns)
	smName = strings.TrimSpace(smName)
	fam := strings.ToLower(strings.TrimSpace(family))
	if fam != "" && (workload.IsAcceleratorMachineFamilyOrType(fam, "") || workload.IsARM64MachineFamilyOrType(fam, "")) {
		fam = ""
	}
	if c == nil || isNilDynamicClient(dynClient) || ns == "" || smName == "" {
		return nil
	}
	for attempt := 0; attempt < 3; attempt++ {
		sm, err := dynClient.Resource(hibernautGVR).Namespace(ns).Get(ctx, smName, metav1.GetOptions{})
		if err != nil || sm == nil {
			return nil
		}
		curAnns := sm.GetAnnotations()
		curVal := ""
		if curAnns != nil {
			curVal = strings.TrimSpace(curAnns[workload.AnnotationSourceMachineFamily])
		}
		if curVal == fam {
			return sm
		}
		smCopy := sm.DeepCopy()
		anns := smCopy.GetAnnotations()
		if fam == "" {
			if anns == nil {
				return sm
			}
			delete(anns, workload.AnnotationSourceMachineFamily)
		} else {
			if anns == nil {
				anns = make(map[string]string, 1)
			}
			anns[workload.AnnotationSourceMachineFamily] = fam
		}
		smCopy.SetAnnotations(anns)
		updated, uErr := dynClient.Resource(hibernautGVR).Namespace(ns).Update(ctx, smCopy, metav1.UpdateOptions{})
		if uErr == nil {
			return updated
		}
		if !apierrors.IsConflict(uErr) {
			return nil
		}
	}
	return nil
}

// resolveCPURestoreSourceMachineFamily returns the source GCE machine family for a 0-GPU
// restore Pod in strict resolver order:
// (1) Hibernaut CR annotation hibernaut.gke.io/source-machine-family (HA-safe),
// (2) controller in-memory migrationSourceFamily cache,
// (3) candidateNodes lookup (guarded against overwriting in-memory state when
// restoreInterruptions > 0).
func (c *Controller) resolveCPURestoreSourceMachineFamily(
	ctx context.Context,
	ns, smName string,
	smObj *unstructured.Unstructured,
	restoreInterruptions int64,
	candidateNodes ...string,
) string {
	if c == nil {
		return ""
	}
	validCPUFamily := func(raw string) string {
		fam := strings.ToLower(strings.TrimSpace(raw))
		if fam == "" || workload.IsAcceleratorMachineFamilyOrType(fam, "") || workload.IsARM64MachineFamilyOrType(fam, "") {
			return ""
		}
		return fam
	}
	if smObj != nil {
		if anns := smObj.GetAnnotations(); anns != nil {
			if fam := validCPUFamily(anns[workload.AnnotationSourceMachineFamily]); fam != "" {
				c.recordMigrationSourceMachineFamily(ns, smName, fam)
				return fam
			}
		}
	}
	key := strings.TrimSpace(ns) + "/" + strings.TrimSpace(smName)
	c.sourceMachineFamilyMu.RLock()
	cachedFam := ""
	if c.migrationSourceFamily != nil {
		cachedFam = validCPUFamily(c.migrationSourceFamily[key])
	}
	c.sourceMachineFamilyMu.RUnlock()
	if cachedFam != "" {
		return cachedFam
	}
	for _, nodeName := range candidateNodes {
		if fam := validCPUFamily(c.lookupNodeMachineFamily(ctx, nodeName)); fam != "" {
			if restoreInterruptions <= 0 {
				c.recordMigrationSourceMachineFamily(ns, smName, fam)
			}
			return fam
		}
	}
	return ""
}

// hasMatchingReadyCPUAgentNodeInCache checks the local node informer cache (leader or standby,
// NEVER issuing a live apiserver List) for at least one Ready, schedulable amd64/linux
// non-GPU/non-TPU node matching BOTH effectiveCPUSelector AND pod's own scheduling constraints.
func (c *Controller) hasMatchingReadyCPUAgentNodeInCache(effectiveCPUSelector map[string]string, pod *corev1.Pod) bool {
	if c == nil || len(effectiveCPUSelector) == 0 {
		return false
	}
	c.informersMu.RLock()
	leaderReady := c.listersReady()
	lister := c.nodeLister
	synced := c.nodeInformerSynced
	standbyLister := c.standbyNodeLister
	standbySynced := c.standbyNodeInformerSynced
	c.informersMu.RUnlock()
	var activeLister corelisters.NodeLister
	if leaderReady && lister != nil && synced != nil && synced() {
		activeLister = lister
	} else if standbyLister != nil && standbySynced != nil && standbySynced() {
		activeLister = standbyLister
	}
	if activeLister == nil {
		return false
	}
	sel := labels.SelectorFromSet(labels.Set(effectiveCPUSelector))
	nodes, err := activeLister.List(sel)
	if err != nil {
		return false
	}
	for _, n := range nodes {
		if workload.IsNodeReadySchedulableNonAcceleratorNode(n) && workload.NodeMatchesPodAndComputeClass(n, pod, nil) {
			return true
		}
	}
	return false
}

func (c *Controller) getCachedJobReadOnly(ns, name string) *batchv1.Job {
	if c == nil || ns == "" || name == "" {
		return nil
	}
	c.informersMu.RLock()
	leaderReady := c.listersReady()
	lister := c.jobLister
	synced := c.jobInformerSynced
	standbyLister := c.standbyJobLister
	standbySynced := c.standbyJobInformerSynced
	c.informersMu.RUnlock()
	if leaderReady && lister != nil && synced != nil && synced() {
		j, err := lister.Jobs(ns).Get(name)
		if err != nil || j == nil {
			return nil
		}
		return j
	}
	if standbyLister != nil && standbySynced != nil && standbySynced() {
		j, err := standbyLister.Jobs(ns).Get(name)
		if err != nil || j == nil {
			return nil
		}
		return j
	}
	return nil
}

func (c *Controller) getCachedStatefulSetReadOnly(ns, name string) *appsv1.StatefulSet {
	if !c.listersReady() || ns == "" || name == "" {
		return nil
	}
	c.informersMu.RLock()
	lister := c.stsLister
	synced := c.stsInformerSynced
	c.informersMu.RUnlock()
	if lister == nil || synced == nil || !synced() {
		return nil
	}
	sts, err := lister.StatefulSets(ns).Get(name)
	if err != nil || sts == nil {
		return nil
	}
	return sts
}

func (c *Controller) getCachedDeploymentReadOnly(ns, name string) *appsv1.Deployment {
	if c == nil || ns == "" || name == "" {
		return nil
	}
	c.informersMu.RLock()
	lister := c.deployLister
	synced := c.deployInformerSynced
	standbyLister := c.standbyDeployLister
	standbySynced := c.standbyDeployInformerSynced
	c.informersMu.RUnlock()
	if c.listersReady() && lister != nil && synced != nil && synced() {
		if d, err := lister.Deployments(ns).Get(name); err == nil && d != nil {
			return d
		}
		return nil
	}
	if standbyLister != nil && standbySynced != nil && standbySynced() {
		if d, err := standbyLister.Deployments(ns).Get(name); err == nil && d != nil {
			return d
		}
	}
	return nil
}

func (c *Controller) getCachedReplicaSetReadOnly(ns, name string) *appsv1.ReplicaSet {
	if c == nil || ns == "" || name == "" {
		return nil
	}
	c.informersMu.RLock()
	lister := c.rsLister
	synced := c.rsInformerSynced
	standbyLister := c.standbyRSLister
	standbySynced := c.standbyRSInformerSynced
	c.informersMu.RUnlock()
	if c.listersReady() && lister != nil && synced != nil && synced() {
		if rs, err := lister.ReplicaSets(ns).Get(name); err == nil && rs != nil {
			return rs
		}
		return nil
	}
	if standbyLister != nil && standbySynced != nil && standbySynced() {
		if rs, err := standbyLister.ReplicaSets(ns).Get(name); err == nil && rs != nil {
			return rs
		}
	}
	return nil
}

func (c *Controller) getDeploymentReadOnly(ctx context.Context, kubeClient kubernetes.Interface, ns, name string, wantUID metav1.Object) (*appsv1.Deployment, error) {
	var uid string
	if wantUID != nil {
		uid = string(wantUID.GetUID())
	}
	if cached := c.getCachedDeploymentReadOnly(ns, name); cached != nil && (uid == "" || string(cached.UID) == uid) {
		return cached, nil
	}
	if kubeClient == nil {
		return nil, nil
	}
	d, err := kubeClient.AppsV1().Deployments(ns).Get(ctx, name, metav1.GetOptions{})
	if err != nil {
		if apierrors.IsNotFound(err) {
			return nil, nil
		}
		return nil, err
	}
	return d, nil
}

func (c *Controller) getReplicaSetReadOnly(ctx context.Context, kubeClient kubernetes.Interface, ns, name string, wantUID string) (*appsv1.ReplicaSet, error) {
	if cached := c.getCachedReplicaSetReadOnly(ns, name); cached != nil && (wantUID == "" || string(cached.UID) == wantUID) {
		return cached, nil
	}
	if kubeClient == nil {
		return nil, nil
	}
	rs, err := kubeClient.AppsV1().ReplicaSets(ns).Get(ctx, name, metav1.GetOptions{})
	if err != nil {
		if apierrors.IsNotFound(err) {
			return nil, nil
		}
		return nil, err
	}
	return rs, nil
}

func (c *Controller) resolveDeploymentForPod(ctx context.Context, pod *corev1.Pod, live bool) (deploy *appsv1.Deployment, deployName, rejectReason string, err error) {
	if c == nil || pod == nil {
		return nil, "", "", nil
	}
	rsRef, hasRS := workload.FindControllerOwnerRef(pod, workload.KindReplicaSet)
	if !hasRS {
		return nil, "", "", nil
	}
	ns := pod.Namespace
	if ns == "" {
		ns = "default"
	}
	kubeClient := c.clientset
	if live {
		kubeClient = c.webhookKubeClient()
	}
	rs, rsErr := c.getReplicaSetReadOnly(ctx, kubeClient, ns, rsRef.Name, string(rsRef.UID))
	if rsErr != nil {
		return nil, "", "", fmt.Errorf("get ReplicaSet %s/%s: %w", ns, rsRef.Name, rsErr)
	}
	if rs == nil {
		return nil, "", "", nil
	}
	if rsRef.UID != "" && rs.UID != "" && rs.UID != rsRef.UID {
		return nil, "", fmt.Sprintf("Pod controller ReplicaSet %s/%s UID %q does not match live ReplicaSet UID %q", ns, rsRef.Name, rsRef.UID, rs.UID), nil
	}
	depRef, hasDep := findControllerOwnerRefInSlice(rs.OwnerReferences, workload.KindDeployment)
	if !hasDep {
		return nil, "", "", nil
	}
	var dep *appsv1.Deployment
	if live {
		if kubeClient != nil {
			fetched, depErr := kubeClient.AppsV1().Deployments(ns).Get(ctx, depRef.Name, metav1.GetOptions{})
			if depErr != nil {
				if apierrors.IsNotFound(depErr) {
					return nil, "", "", nil
				}
				return nil, depRef.Name, "", fmt.Errorf("get Deployment %s/%s: %w", ns, depRef.Name, depErr)
			}
			dep = fetched
		} else {
			dep = c.getCachedDeploymentReadOnly(ns, depRef.Name)
		}
	} else {
		fetched, depErr := c.getDeploymentReadOnly(ctx, kubeClient, ns, depRef.Name, &metav1.ObjectMeta{UID: depRef.UID})
		if depErr != nil {
			return nil, depRef.Name, "", fmt.Errorf("get Deployment %s/%s: %w", ns, depRef.Name, depErr)
		}
		dep = fetched
	}
	if dep == nil {
		return nil, "", "", nil
	}
	if depRef.UID != "" && dep.UID != "" && dep.UID != depRef.UID {
		return nil, depRef.Name, fmt.Sprintf("ReplicaSet %s/%s controller Deployment UID %q does not match live Deployment UID %q", ns, rs.Name, depRef.UID, dep.UID), nil
	}
	if rs.Spec.Replicas != nil && *rs.Spec.Replicas > 1 {
		return dep, dep.Name, fmt.Sprintf("ReplicaSet %s/%s has spec.replicas=%d (>1); Hibernaut Deployment hibernate only supports replicas <= 1", ns, rs.Name, *rs.Spec.Replicas), nil
	}
	if eligible, reason := workload.IsEligibleHibernateDeployment(dep); !eligible {
		return dep, dep.Name, reason, nil
	}
	return dep, dep.Name, "", nil
}

func (c *Controller) resolvePodTargetDetailed(ctx context.Context, pod *corev1.Pod) (target workload.Target, ok bool, deploy *appsv1.Deployment, rejectName, rejectReason string) {
	return c.resolvePodTargetWithMode(ctx, pod, false)
}

func (c *Controller) resolvePodTargetForAdmission(ctx context.Context, pod *corev1.Pod) (target workload.Target, ok bool, deploy *appsv1.Deployment, rejectName, rejectReason string) {
	return c.resolvePodTargetWithMode(ctx, pod, true)
}

func (c *Controller) resolvePodTargetWithMode(ctx context.Context, pod *corev1.Pod, liveDeploy bool) (target workload.Target, ok bool, deploy *appsv1.Deployment, rejectName, rejectReason string) {
	if t, matched := workload.ResolvePodTarget(pod); matched {
		return t, true, nil, "", ""
	}
	if t, matched := c.resolveGangStampedPodTarget(pod); matched {
		return t, true, nil, "", ""
	}
	dep, depName, reason, err := c.resolveDeploymentForPod(ctx, pod, liveDeploy)
	if err != nil {
		return workload.Target{}, false, nil, depName, fmt.Sprintf("failed to inspect owning Deployment for Pod %s/%s (%v); failing open without Hibernaut mutation", pod.Namespace, cmp.Or(pod.Name, pod.GenerateName), err)
	}
	if reason != "" {
		return workload.Target{}, false, dep, depName, reason
	}
	if dep != nil {
		if t, matched := workload.ResolveDeploymentPodTarget(pod, dep.Name); matched {
			return t, true, dep, dep.Name, ""
		}
	}
	return workload.Target{}, false, nil, "", ""
}

func (c *Controller) getCachedHibernautReadOnly(ns, name string) (*unstructured.Unstructured, bool) {
	if !c.listersReady() || ns == "" || name == "" {
		return nil, false
	}
	c.informersMu.RLock()
	lister := c.hibernautLister
	synced := c.hibernautInformerSynced
	c.informersMu.RUnlock()
	if lister == nil || synced == nil || !synced() {
		return nil, false
	}
	obj, err := lister.ByNamespace(ns).Get(name)
	if err != nil {
		if apierrors.IsNotFound(err) {
			return nil, true
		}
		return nil, false
	}
	u, ok := obj.(*unstructured.Unstructured)
	if !ok || u == nil {
		return nil, false
	}
	return u, true
}

func isNilDynamicClient(d dynamic.Interface) bool {
	if d == nil {
		return true
	}
	v := reflect.ValueOf(d)
	return v.Kind() == reflect.Ptr && v.IsNil()
}

func (c *Controller) getHibernautReadOnly(ctx context.Context, ns, name string) (*unstructured.Unstructured, error) {
	if u, authoritative := c.getCachedHibernautReadOnly(ns, name); authoritative {
		if u == nil {
			return nil, apierrors.NewNotFound(hibernautGVR.GroupResource(), name)
		}
		return u, nil
	}
	if c == nil || isNilDynamicClient(c.dynClient) {
		return nil, fmt.Errorf("missing dynamic client")
	}
	return c.dynClient.Resource(hibernautGVR).Namespace(ns).Get(ctx, name, metav1.GetOptions{})
}

func (c *Controller) getCachedJobSetReadOnly(ns, name string) *unstructured.Unstructured {
	if !c.listersReady() || ns == "" || name == "" {
		return nil
	}
	c.informersMu.RLock()
	lister := c.jobSetLister
	synced := c.jobSetInformerSynced
	c.informersMu.RUnlock()
	if lister == nil || synced == nil || !synced() {
		return nil
	}
	obj, err := lister.ByNamespace(ns).Get(name)
	if err != nil || obj == nil {
		return nil
	}
	u, ok := obj.(*unstructured.Unstructured)
	if !ok {
		return nil
	}
	return u
}

func (c *Controller) getCachedPyTorchJobReadOnly(ns, name string) *unstructured.Unstructured {
	if !c.listersReady() || ns == "" || name == "" {
		return nil
	}
	c.informersMu.RLock()
	lister := c.pyTorchJobLister
	synced := c.pyTorchJobInformerSynced
	c.informersMu.RUnlock()
	if lister == nil || synced == nil || !synced() {
		return nil
	}
	obj, err := lister.ByNamespace(ns).Get(name)
	if err != nil || obj == nil {
		return nil
	}
	u, ok := obj.(*unstructured.Unstructured)
	if !ok {
		return nil
	}
	return u
}

func (c *Controller) getCachedTrainJobReadOnly(ns, name string) *unstructured.Unstructured {
	if ns == "" || name == "" {
		return nil
	}
	u, _ := c.getCachedOptionalGVRWithState(trainJobGVR, ns, name)
	return u
}

func (c *Controller) getCachedLWSReadOnly(ns, name string) *unstructured.Unstructured {
	if ns == "" || name == "" {
		return nil
	}
	u, _ := c.getCachedOptionalGVRWithState(lwsGVR, ns, name)
	return u
}

func (c *Controller) getCachedRayClusterReadOnly(ns, name string) *unstructured.Unstructured {
	if ns == "" || name == "" {
		return nil
	}
	u, _ := c.getCachedOptionalGVRWithState(rayClusterGVR, ns, name)
	return u
}

func (c *Controller) getCachedRayJobReadOnly(ns, name string) *unstructured.Unstructured {
	if ns == "" || name == "" {
		return nil
	}
	u, _ := c.getCachedOptionalGVRWithState(rayJobGVR, ns, name)
	return u
}

func (c *Controller) getCachedComputeClass(name string) *unstructured.Unstructured {
	if !c.listersReady() || name == "" {
		return nil
	}
	c.informersMu.RLock()
	lister := c.computeClassLister
	synced := c.computeClassInformerSynced
	c.informersMu.RUnlock()
	if lister == nil || synced == nil || !synced() {
		return nil
	}
	obj, err := lister.Get(name)
	if err != nil || obj == nil {
		return nil
	}
	u, ok := obj.(*unstructured.Unstructured)
	if !ok || u == nil {
		return nil
	}
	return u.DeepCopy()
}

// listPodsForMigrationFromCacheOnlyWithErr queries the synced leader or standby
// podByMigrationIndex without ever issuing a live apiserver List. It returns:
//   - (pods, true, nil) when a synced cache index was consulted successfully,
//   - (nil, true, err) when a synced cache index returned an index lookup error,
//   - (nil, false, nil) when neither leader nor standby pod index is synced yet.
func (c *Controller) listPodsForMigrationFromCacheOnlyWithErr(ns, smName string) ([]*corev1.Pod, bool, error) {
	ns = strings.TrimSpace(ns)
	smName = strings.TrimSpace(smName)
	if c == nil || ns == "" || smName == "" {
		return nil, false, nil
	}
	c.informersMu.RLock()
	leaderReady := c.listersReady()
	indexer := c.podIndexer
	synced := c.podInformerSynced
	disownedIndexer := c.disownedPodIndexer
	disownedSynced := c.disownedPodInformerSynced
	standbyIndexer := c.standbyPodIndexer
	standbySynced := c.standbyPodInformerSynced
	standbyDisownedIndexer := c.standbyDisownedPodIndexer
	standbyDisownedSynced := c.standbyDisownedPodInformerSynced
	c.informersMu.RUnlock()
	var activeIndexer cache.Indexer
	var extraIndexer cache.Indexer
	if leaderReady && indexer != nil && synced != nil && synced() {
		if disownedIndexer != nil && (disownedSynced == nil || !disownedSynced()) {
			return nil, false, nil
		}
		activeIndexer = indexer
		extraIndexer = disownedIndexer
	} else if standbyIndexer != nil && standbySynced != nil && standbySynced() {
		if standbyDisownedIndexer != nil && (standbyDisownedSynced == nil || !standbyDisownedSynced()) {
			return nil, false, nil
		}
		activeIndexer = standbyIndexer
		extraIndexer = standbyDisownedIndexer
	}
	if activeIndexer == nil {
		return nil, false, nil
	}
	indexKey := ns + "/" + smName
	objs, err := activeIndexer.ByIndex(podByMigrationIndex, indexKey)
	if err != nil {
		return nil, true, err
	}
	var extraObjs []interface{}
	if extraIndexer != nil {
		eo, eErr := extraIndexer.ByIndex(podByMigrationIndex, indexKey)
		if eErr != nil {
			return nil, true, eErr
		}
		extraObjs = eo
	}
	out := make([]*corev1.Pod, 0, len(objs)+len(extraObjs))
	var seen map[string]bool
	if len(extraObjs) > 0 {
		seen = make(map[string]bool, len(objs)+len(extraObjs))
	}
	appendPod := func(obj interface{}) {
		p, ok := obj.(*corev1.Pod)
		if !ok || p == nil || p.Namespace != ns || !podMatchesMigration(p, smName) {
			return
		}
		if seen != nil {
			dk := string(p.UID)
			if dk == "" {
				dk = p.Namespace + "/" + p.Name
			}
			if seen[dk] {
				return
			}
			seen[dk] = true
		}
		out = append(out, p)
	}
	for _, obj := range objs {
		appendPod(obj)
	}
	for _, obj := range extraObjs {
		appendPod(obj)
	}
	return out, true, nil
}

// listPodsForMigrationFromCacheOnly queries the synced leader or standby podByMigrationIndex
// without ever issuing a live apiserver List. Returns (pods, true) when an index was consulted
// without error, or (nil, false) when neither leader nor standby pod index is synced or when
// an index error occurs.
func (c *Controller) listPodsForMigrationFromCacheOnly(ns, smName string) ([]*corev1.Pod, bool) {
	pods, synced, err := c.listPodsForMigrationFromCacheOnlyWithErr(ns, smName)
	if !synced || err != nil {
		return nil, false
	}
	return pods, true
}

func (c *Controller) listPodsForMigrationReadOnly(ctx context.Context, ns, smName string) ([]*corev1.Pod, error) {
	ns = strings.TrimSpace(ns)
	smName = strings.TrimSpace(smName)
	if c == nil || ns == "" || smName == "" {
		return nil, nil
	}
	if pods, ok := c.listPodsForMigrationFromCacheOnly(ns, smName); ok {
		return pods, nil
	}
	kubeClient := c.clientset
	if kubeClient == nil {
		kubeClient = c.webhookKubeClient()
	}
	if kubeClient == nil {
		return nil, nil
	}
	list, err := kubeClient.CoreV1().Pods(ns).List(ctx, metav1.ListOptions{
		LabelSelector: labelEnabled + "=true",
	})
	if err != nil {
		return nil, err
	}
	out := make([]*corev1.Pod, 0, len(list.Items))
	for i := range list.Items {
		p := &list.Items[i]
		if podMatchesMigration(p, smName) {
			out = append(out, p)
		}
	}
	return out, nil
}

func (c *Controller) optionalCRDStateForGVRLocked(gvr schema.GroupVersionResource) (cache.GenericLister, optionalCRDState) {
	var lister cache.GenericLister
	var synced cache.InformerSynced
	switch gvr {
	case jobSetGVR:
		lister = c.jobSetLister
		synced = c.jobSetInformerSynced
	case pyTorchJobGVR:
		lister = c.pyTorchJobLister
		synced = c.pyTorchJobInformerSynced
	case trainJobGVR:
		lister = c.trainJobLister
		synced = c.trainJobInformerSynced
	case lwsGVR:
		lister = c.lwsLister
		synced = c.lwsInformerSynced
	case rayClusterGVR:
		lister = c.rayClusterLister
		synced = c.rayClusterInformerSynced
	case rayJobGVR:
		lister = c.rayJobLister
		synced = c.rayJobInformerSynced
	case computeClassGVR:
		lister = c.computeClassLister
		synced = c.computeClassInformerSynced
	case kueueWorkloadV1Beta2GVR, kueueWorkloadV1Beta1GVR:
		lister = c.kueueWorkloadLister
		synced = c.kueueWorkloadInformerSynced
	}
	if lister != nil || synced != nil {
		if lister != nil && synced != nil && synced() {
			return lister, optionalCRDStateSynced
		}
		return lister, optionalCRDStateUnsynced
	}
	if st, ok := c.optionalCRDStates[gvr]; ok {
		return nil, st
	}
	return nil, optionalCRDStateAbsent
}

func (c *Controller) optionalCRDStateForGVR(gvr schema.GroupVersionResource) optionalCRDState {
	if c == nil {
		return optionalCRDStateAbsent
	}
	c.informersMu.RLock()
	_, st := c.optionalCRDStateForGVRLocked(gvr)
	c.informersMu.RUnlock()
	return st
}

func (c *Controller) kueueWorkloadCRDState() optionalCRDState {
	if c == nil {
		return optionalCRDStateAbsent
	}
	c.informersMu.RLock()
	defer c.informersMu.RUnlock()
	if c.kueueWorkloadLister != nil || c.kueueWorkloadInformerSynced != nil {
		if c.kueueWorkloadLister != nil && c.kueueWorkloadInformerSynced != nil && c.kueueWorkloadInformerSynced() {
			return optionalCRDStateSynced
		}
		return optionalCRDStateUnsynced
	}
	st2 := c.optionalCRDStates[kueueWorkloadV1Beta2GVR]
	st1 := c.optionalCRDStates[kueueWorkloadV1Beta1GVR]
	if st2 == optionalCRDStateUnsynced || st1 == optionalCRDStateUnsynced {
		return optionalCRDStateUnsynced
	}
	if st2 == optionalCRDStateForbidden || st1 == optionalCRDStateForbidden {
		return optionalCRDStateForbidden
	}
	return optionalCRDStateAbsent
}

func (c *Controller) optionalCRDStateForWorkloadKind(kind string) optionalCRDState {
	switch strings.TrimSpace(kind) {
	case workload.KindJobSet:
		return c.optionalCRDStateForGVR(jobSetGVR)
	case workload.KindPyTorchJob:
		return c.optionalCRDStateForGVR(pyTorchJobGVR)
	case workload.KindTrainJob:
		return c.optionalCRDStateForGVR(trainJobGVR)
	case workload.KindLeaderWorkerSet:
		return c.optionalCRDStateForGVR(lwsGVR)
	case workload.KindRayCluster:
		return c.optionalCRDStateForGVR(rayClusterGVR)
	case workload.KindRayJob:
		return c.optionalCRDStateForGVR(rayJobGVR)
	default:
		return optionalCRDStateSynced
	}
}

func (c *Controller) unsyncedOrForbiddenOptionalWorkloadCRD() string {
	if c == nil || !c.listersReady() {
		return ""
	}
	for _, entry := range []struct {
		gvr  schema.GroupVersionResource
		name string
	}{
		{jobSetGVR, "jobset"},
		{pyTorchJobGVR, "pytorchjob"},
		{trainJobGVR, "trainjob"},
		{lwsGVR, "leaderworkerset"},
		{rayClusterGVR, "raycluster"},
		{rayJobGVR, "rayjob"},
	} {
		st := c.optionalCRDStateForGVR(entry.gvr)
		if st == optionalCRDStateUnsynced || st == optionalCRDStateForbidden {
			return "optional_crd_" + entry.name + "_" + st.String()
		}
	}
	if kwSt := c.kueueWorkloadCRDState(); kwSt == optionalCRDStateUnsynced || kwSt == optionalCRDStateForbidden {
		return "optional_crd_kueue_" + kwSt.String()
	}
	return ""
}

func (c *Controller) getCachedOptionalGVRWithState(gvr schema.GroupVersionResource, ns, name string) (*unstructured.Unstructured, optionalCRDState) {
	if c == nil || !c.listersReady() {
		return nil, optionalCRDStateUnsynced
	}
	c.informersMu.RLock()
	lister, st := c.optionalCRDStateForGVRLocked(gvr)
	c.informersMu.RUnlock()
	if st != optionalCRDStateSynced || lister == nil || name == "" {
		return nil, st
	}
	var obj interface{}
	var err error
	if ns != "" {
		obj, err = lister.ByNamespace(ns).Get(name)
	} else {
		obj, err = lister.Get(name)
	}
	if err != nil || obj == nil {
		return nil, optionalCRDStateSynced
	}
	u, ok := obj.(*unstructured.Unstructured)
	if !ok {
		return nil, optionalCRDStateSynced
	}
	return u, optionalCRDStateSynced
}

func (c *Controller) listOptionalGVRReadOnly(ctx context.Context, gvr schema.GroupVersionResource) ([]*unstructured.Unstructured, error) {
	if c == nil {
		return nil, nil
	}
	if c.listersReady() {
		c.informersMu.RLock()
		lister, st := c.optionalCRDStateForGVRLocked(gvr)
		_, hasExplicitState := c.optionalCRDStates[gvr]
		isPending := slices.Contains(c.pendingOptionalGVRs, gvr)
		c.informersMu.RUnlock()
		switch st {
		case optionalCRDStateSynced:
			if lister != nil {
				objs, err := lister.List(labels.Everything())
				if err == nil {
					out := make([]*unstructured.Unstructured, 0, len(objs))
					for _, obj := range objs {
						if u, ok := obj.(*unstructured.Unstructured); ok && u != nil {
							out = append(out, u)
						}
					}
					return out, nil
				}
			}
		case optionalCRDStateUnsynced, optionalCRDStateForbidden:
			return nil, nil
		case optionalCRDStateAbsent:
			if hasExplicitState || isPending {
				return nil, nil
			}
		}
	}
	if c.dynClient == nil {
		return nil, nil
	}
	list, err := c.dynClient.Resource(gvr).Namespace("").List(ctx, metav1.ListOptions{ResourceVersion: "0"})
	if err != nil {
		if apierrors.IsNotFound(err) || meta.IsNoMatchError(err) {
			return nil, nil
		}
		return nil, err
	}
	out := make([]*unstructured.Unstructured, 0, len(list.Items))
	for i := range list.Items {
		out = append(out, &list.Items[i])
	}
	return out, nil
}

func (c *Controller) listJobsReadOnly(ctx context.Context) ([]*batchv1.Job, error) {
	if c == nil {
		return nil, nil
	}
	if c.listersReady() {
		c.informersMu.RLock()
		lister := c.jobLister
		synced := c.jobInformerSynced
		c.informersMu.RUnlock()
		if lister != nil && synced != nil && synced() {
			jobs, err := lister.List(labels.Everything())
			if err == nil {
				return jobs, nil
			}
		}
	}
	if c.clientset == nil {
		return nil, fmt.Errorf("missing kubernetes client")
	}
	list, err := c.clientset.BatchV1().Jobs("").List(ctx, metav1.ListOptions{ResourceVersion: "0"})
	if err != nil {
		return nil, err
	}
	out := make([]*batchv1.Job, 0, len(list.Items))
	for i := range list.Items {
		out = append(out, &list.Items[i])
	}
	return out, nil
}

func (c *Controller) listEnabledPodsClusterWideReadOnly(ctx context.Context) ([]*corev1.Pod, error) {
	if c == nil {
		return nil, nil
	}
	if c.listersReady() {
		c.informersMu.RLock()
		lister := c.podLister
		synced := c.podInformerSynced
		c.informersMu.RUnlock()
		if lister != nil && synced != nil && synced() {
			sel := labels.SelectorFromSet(labels.Set{labelEnabled: "true"})
			pods, err := lister.List(sel)
			if err == nil {
				return pods, nil
			}
		}
	}
	if c.clientset == nil {
		return nil, fmt.Errorf("missing kubernetes client")
	}
	list, err := c.clientset.CoreV1().Pods("").List(ctx, metav1.ListOptions{
		LabelSelector: labelEnabled + "=true",
	})
	if err != nil {
		return nil, err
	}
	out := make([]*corev1.Pod, 0, len(list.Items))
	for i := range list.Items {
		out = append(out, &list.Items[i])
	}
	return out, nil
}

func (c *Controller) listStatefulSetsReadOnly(ctx context.Context) ([]*appsv1.StatefulSet, error) {
	if c == nil {
		return nil, nil
	}
	if c.listersReady() {
		c.informersMu.RLock()
		lister := c.stsLister
		synced := c.stsInformerSynced
		c.informersMu.RUnlock()
		if lister != nil && synced != nil && synced() {
			stss, err := lister.List(labels.Everything())
			if err == nil {
				return stss, nil
			}
		}
	}
	if c.clientset == nil {
		return nil, nil
	}
	list, err := c.clientset.AppsV1().StatefulSets("").List(ctx, metav1.ListOptions{ResourceVersion: "0"})
	if err != nil {
		if apierrors.IsNotFound(err) || meta.IsNoMatchError(err) {
			return nil, nil
		}
		return nil, err
	}
	out := make([]*appsv1.StatefulSet, 0, len(list.Items))
	for i := range list.Items {
		out = append(out, &list.Items[i])
	}
	return out, nil
}

func (c *Controller) listDeploymentsReadOnly(ctx context.Context) ([]*appsv1.Deployment, error) {
	if c == nil {
		return nil, nil
	}
	if c.listersReady() {
		c.informersMu.RLock()
		lister := c.deployLister
		synced := c.deployInformerSynced
		c.informersMu.RUnlock()
		if lister != nil && synced != nil && synced() {
			deps, err := lister.List(labels.Everything())
			if err == nil {
				return deps, nil
			}
		}
	}
	if c.clientset == nil {
		return nil, nil
	}
	list, err := c.clientset.AppsV1().Deployments("").List(ctx, metav1.ListOptions{ResourceVersion: "0"})
	if err != nil {
		if apierrors.IsNotFound(err) || meta.IsNoMatchError(err) {
			return nil, nil
		}
		return nil, err
	}
	out := make([]*appsv1.Deployment, 0, len(list.Items))
	for i := range list.Items {
		out = append(out, &list.Items[i])
	}
	return out, nil
}

func (c *Controller) listHibernautsReadOnly(ctx context.Context) ([]*unstructured.Unstructured, error) {
	if c == nil {
		return nil, nil
	}
	if c.listersReady() {
		c.informersMu.RLock()
		lister := c.hibernautLister
		synced := c.hibernautInformerSynced
		c.informersMu.RUnlock()
		if lister != nil && synced != nil && synced() {
			objs, err := lister.List(labels.Everything())
			if err == nil {
				out := make([]*unstructured.Unstructured, 0, len(objs))
				for _, obj := range objs {
					if u, ok := obj.(*unstructured.Unstructured); ok && u != nil {
						out = append(out, u)
					}
				}
				return out, nil
			}
		}
	}
	if c.dynClient == nil {
		return nil, fmt.Errorf("missing dynamic client")
	}
	list, err := c.dynClient.Resource(hibernautGVR).Namespace("").List(ctx, metav1.ListOptions{})
	if err != nil {
		return nil, err
	}
	out := make([]*unstructured.Unstructured, 0, len(list.Items))
	for i := range list.Items {
		out = append(out, &list.Items[i])
	}
	return out, nil
}

func parseDefaultCrossClusterStockoutEnv() (time.Duration, bool) {
	raw := strings.TrimSpace(os.Getenv("HIBERNAUT_DEFAULT_CROSS_CLUSTER_STOCKOUT_EVICT_AFTER"))
	if raw == "" {
		return defaultCrossClusterStockoutEvictAfter, false
	}
	if raw == "0" || strings.EqualFold(raw, "0s") || strings.EqualFold(raw, "false") || strings.EqualFold(raw, "off") || strings.EqualFold(raw, "disabled") || strings.EqualFold(raw, "none") {
		return 0, true
	}
	if d, err := time.ParseDuration(raw); err == nil {
		if d == 0 {
			return 0, true
		}
		if d > 0 {
			return d, false
		}
	}
	return defaultCrossClusterStockoutEvictAfter, false
}

const minOrphanSweepGraceSec int64 = 300

func parseOrphanSweepGraceSec(raw string) int64 {
	graceSec := int64(defaultOrphanSweepGrace.Seconds())
	if trimmed := strings.TrimSpace(raw); trimmed != "" {
		if d, dErr := time.ParseDuration(trimmed); dErr == nil && d > 0 {
			graceSec = int64(d.Seconds())
		} else if n, nErr := strconv.ParseInt(trimmed, 10, 64); nErr == nil && n > 0 {
			graceSec = n
		}
	}
	if graceSec < minOrphanSweepGraceSec {
		graceSec = minOrphanSweepGraceSec
	}
	return graceSec
}

func parsePositiveDurationEnv(key string, fallback time.Duration) time.Duration {
	raw := strings.TrimSpace(os.Getenv(key))
	if raw == "" {
		return fallback
	}
	if d, err := time.ParseDuration(raw); err == nil && d > 0 {
		return d
	}
	return fallback
}

func clampMultiKueueStockoutHoldDuration(dur time.Duration) (time.Duration, bool) {
	if dur <= 0 {
		return defaultMultiKueueStockoutHoldDuration, false
	}
	if dur < minMultiKueueStockoutHoldDuration {
		return minMultiKueueStockoutHoldDuration, true
	}
	if dur > maxMultiKueueStockoutHoldDuration {
		return maxMultiKueueStockoutHoldDuration, true
	}
	return dur, false
}
