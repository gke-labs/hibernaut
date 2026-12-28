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
	"slices"
	"strings"
	"time"

	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/labels"

	"github.com/ai-dynamo/snapshot/agent/pkg/types"
	"github.com/ai-dynamo/snapshot/api/compat"
	"github.com/gke-labs/hibernaut/pkg/gcsstore"
	"github.com/gke-labs/hibernaut/pkg/workload"
)

const (
	defaultClusterWideABISkewGCDelay   = 15 * time.Minute
	defaultClusterWideABISkewGCBackoff = 5 * time.Minute
	maxABISkewIncompatibleSnapshotIDs  = 16
)

func (c *Controller) effectiveABISkewGCDelay() time.Duration {
	if c != nil && c.abiSkewGCDelay > 0 {
		return c.abiSkewGCDelay
	}
	return defaultClusterWideABISkewGCDelay
}

func (c *Controller) effectiveABISkewGCBackoff() time.Duration {
	if c != nil && c.abiSkewGCBackoffInterval > 0 {
		return c.abiSkewGCBackoffInterval
	}
	return defaultClusterWideABISkewGCBackoff
}

func (c *Controller) shouldBackoffABISkewGC(key, rv string, now time.Time) bool {
	if c == nil || key == "" {
		return false
	}
	c.abiSkewGCBackoffMu.Lock()
	defer c.abiSkewGCBackoffMu.Unlock()
	ent, ok := c.abiSkewGCBackoff[key]
	if !ok {
		return false
	}
	if rv != "" && ent.resourceVersion != "" && ent.resourceVersion != rv {
		return false
	}
	return now.Sub(ent.lastEval) < c.effectiveABISkewGCBackoff()
}

func (c *Controller) recordABISkewGCEval(key, rv string, now time.Time) {
	if c == nil || key == "" {
		return
	}
	c.abiSkewGCBackoffMu.Lock()
	defer c.abiSkewGCBackoffMu.Unlock()
	if c.abiSkewGCBackoff == nil {
		c.abiSkewGCBackoff = make(map[string]abiSkewGCBackoffEntry)
	}
	if len(c.abiSkewGCBackoff) >= 4096 {
		clear(c.abiSkewGCBackoff)
	}
	c.abiSkewGCBackoff[key] = abiSkewGCBackoffEntry{
		lastEval:        now,
		resourceVersion: rv,
	}
}

func (c *Controller) clearABISkewGCBackoff(key string) {
	if c == nil || key == "" {
		return
	}
	c.abiSkewGCBackoffMu.Lock()
	defer c.abiSkewGCBackoffMu.Unlock()
	delete(c.abiSkewGCBackoff, key)
}

func clusterWideABISkewCauseTimestamp(sm *unstructured.Unstructured) (time.Time, bool) {
	if sm == nil {
		return time.Time{}, false
	}
	for _, field := range []string{"lastRestoreFailureTime", "lastTransitionTime"} {
		if raw, _, _ := unstructured.NestedString(sm.Object, "status", field); strings.TrimSpace(raw) != "" {
			if ts, err := time.Parse(time.RFC3339, strings.TrimSpace(raw)); err == nil {
				return ts, true
			}
		}
	}
	return time.Time{}, false
}

func (c *Controller) listAllNodesForABISkewGC(ctx context.Context) ([]*corev1.Node, error) {
	if c == nil {
		return nil, nil
	}
	if c.listersReady() {
		c.informersMu.RLock()
		nl := c.nodeLister
		nsync := c.nodeInformerSynced
		c.informersMu.RUnlock()
		if nl != nil && nsync != nil && nsync() {
			if nodes, err := nl.List(labels.Everything()); err == nil {
				return nodes, nil
			}
		}
	}
	if c.clientset == nil {
		return nil, nil
	}
	list, err := c.clientset.CoreV1().Nodes().List(ctx, metav1.ListOptions{})
	if err != nil {
		return nil, err
	}
	out := make([]*corev1.Node, 0, len(list.Items))
	for i := range list.Items {
		out = append(out, &list.Items[i])
	}
	return out, nil
}

func (c *Controller) resolveRepresentativePodForABISkewGC(ctx context.Context, sm *unstructured.Unstructured, dm *desiredMigration) *corev1.Pod {
	if dm != nil && dm.TemplatePod != nil {
		return dm.TemplatePod
	}
	if c == nil || sm == nil {
		return nil
	}
	ns := sm.GetNamespace()
	name := sm.GetName()
	activePodName, _, _ := unstructured.NestedString(sm.Object, "status", "activePod")
	activePodName = strings.TrimSpace(activePodName)
	if pods, err := c.listPodsForMigrationReadOnly(ctx, ns, name); err == nil && len(pods) > 0 {
		var fallback *corev1.Pod
		for _, p := range pods {
			if p == nil || (p.Annotations != nil && p.Annotations[workload.AnnotationBypassed] == "true") {
				continue
			}
			if activePodName != "" && p.Name == activePodName {
				return p
			}
			if fallback == nil {
				fallback = p
			}
		}
		if fallback != nil {
			return fallback
		}
	}
	wKind, _, _ := unstructured.NestedString(sm.Object, "spec", "workloadKind")
	wName, _, _ := unstructured.NestedString(sm.Object, "spec", "workloadName")
	wKind = strings.TrimSpace(wKind)
	wName = strings.TrimSpace(wName)
	switch wKind {
	case workload.KindJob:
		if j := c.getCachedJobReadOnly(ns, wName); j != nil {
			return &corev1.Pod{
				ObjectMeta: metav1.ObjectMeta{
					Namespace:   ns,
					Labels:      j.Spec.Template.Labels,
					Annotations: j.Spec.Template.Annotations,
				},
				Spec: j.Spec.Template.Spec,
			}
		}
	case workload.KindStatefulSet:
		c.informersMu.RLock()
		stsLister := c.stsLister
		stsSynced := c.stsInformerSynced
		c.informersMu.RUnlock()
		if stsLister != nil && stsSynced != nil && stsSynced() {
			if sts, err := stsLister.StatefulSets(ns).Get(wName); err == nil && sts != nil {
				return &corev1.Pod{
					ObjectMeta: metav1.ObjectMeta{
						Namespace:   ns,
						Labels:      sts.Spec.Template.Labels,
						Annotations: sts.Spec.Template.Annotations,
					},
					Spec: sts.Spec.Template.Spec,
				}
			}
		}
	case workload.KindDeployment:
		if dep := c.getCachedDeploymentReadOnly(ns, wName); dep != nil {
			return &corev1.Pod{
				ObjectMeta: metav1.ObjectMeta{
					Namespace:   ns,
					Labels:      dep.Spec.Template.Labels,
					Annotations: dep.Spec.Template.Annotations,
				},
				Spec: dep.Spec.Template.Spec,
			}
		}
	}
	return nil
}

func (c *Controller) loadManifestForABISkewGC(
	ctx context.Context,
	ns string,
	sm *unstructured.Unstructured,
	snapID, snapBucket, containerName string,
) (*types.CheckpointManifest, string, bool, error) {
	gcs := c.currentGCSClient()
	if gcs == nil {
		return nil, "", false, nil
	}
	p, ok := c.prepareSnapshotVerifyLookup(ns, sm, snapID, containerName, snapBucket)
	if !ok {
		return nil, "", true, nil
	}
	const abiSkewManifestLookupTimeout = 10 * time.Second
	lookupCtx, cancelLookup := context.WithTimeout(ctx, abiSkewManifestLookupTimeout)
	defer cancelLookup()
	buckets := append(append([]string{}, p.priorityBuckets...), p.peerBuckets...)
	sawNotFound := false
	for _, bkt := range buckets {
		client := gcs.WithBucket(bkt).WithNamespace(p.ns)
		for _, cand := range p.candidates {
			if err := lookupCtx.Err(); err != nil {
				return nil, "", false, err
			}
			mCtx, cancel := context.WithTimeout(lookupCtx, 5*time.Second)
			raw, err := client.DownloadManifestBytes(mCtx, snapID, cand)
			cancel()
			if err == nil {
				if len(raw) == 0 {
					return nil, "", false, fmt.Errorf("empty manifest bytes for snapshot %s in bucket %s", snapID, bkt)
				}
				m, pErr := types.ParseManifest(raw)
				if pErr != nil {
					return nil, "", false, pErr
				}
				return m, bkt, false, nil
			}
			if errors.Is(err, gcsstore.ErrManifestNotFound) {
				sawNotFound = true
				continue
			}
			return nil, "", false, err
		}
	}
	return nil, "", sawNotFound, nil
}

func nodePotentiallySatisfiesManifestABI(
	node *corev1.Node,
	isGPU bool,
	env compat.Environment,
	observedDrivers map[string]string,
) bool {
	if node == nil {
		return false
	}
	wantArch := strings.TrimSpace(env.CPUArch)
	if wantArch != "" {
		nodeArch := strings.TrimSpace(node.Status.NodeInfo.Architecture)
		if nodeArch == "" && node.Labels != nil {
			nodeArch = strings.TrimSpace(node.Labels["kubernetes.io/arch"])
		}
		if nodeArch != "" && !strings.EqualFold(nodeArch, wantArch) {
			return false
		}
	}
	wantKernel := strings.TrimSpace(env.KernelVersion)
	if !isGPU {
		if wantKernel == "" {
			return true
		}
		nKernel, _ := workload.ExtractNodeKernelAndDriverVersion(node, "", "", "")
		return nKernel == "" || nKernel == wantKernel
	}
	wantDriver := strings.TrimSpace(env.DriverVersion)
	if wantDriver != "" && !workload.IsNumericDriverVersion(wantDriver) {
		wantDriver = ""
	}
	if wantKernel == "" && wantDriver == "" {
		return true
	}
	nKernel, nDriver := workload.ExtractNodeKernelAndDriverVersion(node, "", "", "")
	if nDriver == "" && len(observedDrivers) > 0 {
		if obs := strings.TrimSpace(observedDrivers[node.Name]); workload.IsNumericDriverVersion(obs) {
			nDriver = obs
		}
	}
	kernelMismatch := wantKernel != "" && nKernel != "" && nKernel != wantKernel
	driverMismatch := wantDriver != "" && nDriver != "" && nDriver != wantDriver
	return !kernelMismatch && !driverMismatch
}

func formatAbandonedSnapshotsWithAdditions(existingRaw string, additions []abandonedSnapshotRecord) string {
	existing := parseAbandonedSnapshotsAnnotation(existingRaw)
	bySnap := make(map[string]abandonedSnapshotRecord, len(existing)+len(additions))
	var order []string
	upsert := func(rec abandonedSnapshotRecord) {
		if rec.snapID == "" {
			return
		}
		if prev, seen := bySnap[rec.snapID]; seen {
			if rec.bucket != "" {
				prev.bucket = rec.bucket
			}
			prev.expiry = rec.expiry.UTC()
			bySnap[rec.snapID] = prev
			return
		}
		order = append(order, rec.snapID)
		bySnap[rec.snapID] = abandonedSnapshotRecord{
			snapID: rec.snapID,
			bucket: rec.bucket,
			expiry: rec.expiry.UTC(),
		}
	}
	for _, r := range existing {
		upsert(r)
	}
	for _, r := range additions {
		upsert(r)
	}
	parts := make([]string, 0, len(order))
	for _, id := range order {
		rec := bySnap[id]
		lhs := rec.snapID
		if rec.bucket != "" {
			lhs = lhs + "@" + rec.bucket
		}
		parts = append(parts, lhs+"="+rec.expiry.UTC().Format(time.RFC3339))
	}
	return strings.Join(parts, ",")
}

const (
	failedSnapshotClearedTombstoneTTL = 10 * time.Minute
	maxFailedSnapshotClearedEntries   = 4096
)

func (c *Controller) clearFailedSnapshotProtectionByIDs(ids ...string) {
	if c == nil || len(ids) == 0 {
		return
	}
	now := c.now()
	tombExp := now.Add(failedSnapshotClearedTombstoneTTL)
	c.failedSnapshotProtectedMu.Lock()
	defer c.failedSnapshotProtectedMu.Unlock()
	if c.failedSnapshotClearedTill == nil {
		c.failedSnapshotClearedTill = make(map[string]time.Time, len(ids))
	} else {
		for k, exp := range c.failedSnapshotClearedTill {
			if !now.Before(exp) {
				delete(c.failedSnapshotClearedTill, k)
			}
		}
	}
	for _, id := range ids {
		id = strings.TrimSpace(id)
		if id == "" {
			continue
		}
		delete(c.failedSnapshotProtectedTill, id)
		if _, exists := c.failedSnapshotClearedTill[id]; !exists && len(c.failedSnapshotClearedTill) >= maxFailedSnapshotClearedEntries {
			var oldestKey string
			var oldestExp time.Time
			for k, exp := range c.failedSnapshotClearedTill {
				if oldestKey == "" || exp.Before(oldestExp) {
					oldestKey = k
					oldestExp = exp
				}
			}
			if oldestKey != "" {
				delete(c.failedSnapshotClearedTill, oldestKey)
			}
		}
		c.failedSnapshotClearedTill[id] = tombExp
	}
}

// reconcileClusterWideABISkewGC performs controller-driven prompt async GC of snapshots
// marked incompatible during a ClusterWideABISkew ColdRestart once the cause is >= 15m old,
// fallbackPolicy != Fail, and zero Ready nodes matching the workload's accelerator/arch class
// satisfy the snapshot ABI (or zero matching Ready nodes exist because the pool scaled to 0).
// It performs a resourceVersion-checked UpdateStatus clearing references and recording
// abandonedSnapshots FIRST, and enqueues async snapshot deletion ONLY after UpdateStatus succeeds.
func (c *Controller) reconcileClusterWideABISkewGC(ctx context.Context, sm *unstructured.Unstructured, dm *desiredMigration) *unstructured.Unstructured {
	out, _ := c.reconcileClusterWideABISkewGCChecked(ctx, sm, dm)
	return out
}

func (c *Controller) reconcileClusterWideABISkewGCChecked(ctx context.Context, sm *unstructured.Unstructured, dm *desiredMigration) (*unstructured.Unstructured, bool) {
	if c == nil || sm == nil || c.currentGCSClient() == nil || c.dynClient == nil || sm.GetDeletionTimestamp() != nil {
		return sm, false
	}
	coldCause, _, _ := unstructured.NestedString(sm.Object, "status", "coldRestartCause")
	if strings.TrimSpace(coldCause) != workload.ColdRestartCauseClusterWideABISkew {
		return sm, false
	}
	fb := ""
	if dm != nil {
		fb = strings.TrimSpace(dm.FallbackPolicy)
	}
	if fb == "" {
		fb, _, _ = unstructured.NestedString(sm.Object, "spec", "fallbackPolicy")
	}
	if workload.NormalizeFallbackPolicy(fb) == workload.FallbackFail {
		return sm, false
	}
	rawIncompat, _, _ := unstructured.NestedStringSlice(sm.Object, "status", "incompatibleSnapshotIDs")
	if len(rawIncompat) == 0 {
		return sm, false
	}

	now := c.now()
	causeTS, hasCauseTS := clusterWideABISkewCauseTimestamp(sm)
	if !hasCauseTS || now.Sub(causeTS) < c.effectiveABISkewGCDelay() {
		return sm, false
	}

	ns := sm.GetNamespace()
	name := sm.GetName()
	origUID := sm.GetUID()
	crKey := ns + "/" + name
	if c.shouldBackoffABISkewGC(crKey, sm.GetResourceVersion(), now) {
		return sm, false
	}

	inProgressID, _, _ := unstructured.NestedString(sm.Object, "status", "inProgressSnapshotID")
	inProgressID = strings.TrimSpace(inProgressID)
	lastSnapID, _, _ := unstructured.NestedString(sm.Object, "status", "lastSnapshotID")
	lastSnapBucket, _, _ := unstructured.NestedString(sm.Object, "status", "snapshotBucket")
	prevSnapID, _, _ := unstructured.NestedString(sm.Object, "status", "previousSnapshotID")
	prevSnapBucket, _, _ := unstructured.NestedString(sm.Object, "status", "previousSnapshotBucket")
	restoreTargetID, _, _ := unstructured.NestedString(sm.Object, "status", "restoreTargetSnapshotID")
	exhaustedID, _, _ := unstructured.NestedString(sm.Object, "status", "exhaustedSnapshotID")
	containerName, _, _ := unstructured.NestedString(sm.Object, "status", "containerName")
	lastSnapID = strings.TrimSpace(lastSnapID)
	lastSnapBucket = strings.TrimSpace(lastSnapBucket)
	prevSnapID = strings.TrimSpace(prevSnapID)
	prevSnapBucket = strings.TrimSpace(prevSnapBucket)
	restoreTargetID = strings.TrimSpace(restoreTargetID)
	exhaustedID = strings.TrimSpace(exhaustedID)
	containerName = strings.TrimSpace(containerName)

	liveRefSet := map[string]bool{}
	for _, ref := range []string{lastSnapID, prevSnapID, restoreTargetID, exhaustedID} {
		if ref != "" {
			liveRefSet[ref] = true
		}
	}

	var referencedIncompat []string
	hasUnreferencedIncompat := false
	for _, rawID := range rawIncompat {
		id := strings.TrimSpace(rawID)
		if id == "" || !gcsstore.IsValidSnapshotID(id) || !liveRefSet[id] {
			hasUnreferencedIncompat = true
			continue
		}
		if slices.Contains(referencedIncompat, id) {
			hasUnreferencedIncompat = true
			continue
		}
		if len(referencedIncompat) >= maxABISkewIncompatibleSnapshotIDs {
			hasUnreferencedIncompat = true
			continue
		}
		referencedIncompat = append(referencedIncompat, id)
	}

	type abiDeleteCandidate struct {
		id             string
		bucket         string
		resolvedBucket string
	}
	var candidates []abiDeleteCandidate

	if len(referencedIncompat) > 0 {
		c.recordABISkewGCEval(crKey, sm.GetResourceVersion(), now)
		nodes, nErr := c.listAllNodesForABISkewGC(ctx)
		if nErr != nil {
			c.log.V(1).Info("Skipping ClusterWideABISkew prompt GC due to node list error",
				"namespace", ns, "hibernaut", name, "error", nErr.Error())
			return sm, false
		}
		workloadPod := c.resolveRepresentativePodForABISkewGC(ctx, sm, dm)
		ccName := ""
		var ccObj *unstructured.Unstructured
		var ccErr error
		if workloadPod != nil && workloadPod.Spec.NodeSelector != nil {
			if ccName = strings.TrimSpace(workloadPod.Spec.NodeSelector["cloud.google.com/compute-class"]); ccName != "" {
				ccObj, ccErr = c.lookupComputeClassObjectWithErr(ctx, ccName)
			}
		}
		ccLookupFailed := ccName != "" && (ccErr != nil || ccObj == nil)
		observedDrivers := c.snapshotObservedDrivers()
		cpuSelector := c.effectiveCPUAgentNodeSelector()

		matchingReadyNodesForClass := func(isGPU bool) ([]*corev1.Node, bool) {
			if !isGPU && len(cpuSelector) == 0 {
				c.log.V(1).Info("Failing closed on ClusterWideABISkew GC for CPU workload with empty CPU agent node selector",
					"namespace", ns, "hibernaut", name)
				return nil, true
			}
			var matched []*corev1.Node
			for _, n := range nodes {
				if isGPU {
					if workload.IsNodeReadySchedulableGPUNode(n) && workload.NodeMatchesPodAndComputeClass(n, workloadPod, ccObj) {
						matched = append(matched, n)
					}
				} else {
					if workload.IsNodeReadySchedulableNonAcceleratorNode(n) &&
						workload.NodeMatchesLabels(n, cpuSelector) &&
						workload.NodeMatchesPodAndComputeClass(n, workloadPod, ccObj) {
						matched = append(matched, n)
					}
				}
			}
			if ccLookupFailed && len(matched) == 0 {
				c.log.V(1).Info("Failing closed on ClusterWideABISkew GC because ComputeClass lookup failed with zero matched nodes",
					"namespace", ns, "hibernaut", name, "computeClass", ccName)
				return nil, true
			}
			return matched, false
		}

		bucketForSnap := func(id string) string {
			switch id {
			case lastSnapID:
				return lastSnapBucket
			case prevSnapID:
				return prevSnapBucket
			default:
				return cmp.Or(lastSnapBucket, prevSnapBucket)
			}
		}

		for _, snapID := range referencedIncompat {
			if snapID == inProgressID || c.isOwnedSnapshotActivelyRestoring(sm, ns, snapID, now) {
				continue
			}
			snapBkt := bucketForSnap(snapID)

			// Determine workload accelerator class: prefer resolved Pod spec, else infer from manifest.
			if workloadPod != nil {
				isGPU := workload.PodRequestsGPUs(workloadPod)
				matchedNodes, failClosed := matchingReadyNodesForClass(isGPU)
				if failClosed {
					continue
				}
				if len(matchedNodes) == 0 {
					// Pool scaled to 0 matching Ready nodes: rely on agent-confirmed ClusterWideABISkew + >=15m age.
					candidates = append(candidates, abiDeleteCandidate{id: snapID, bucket: snapBkt})
					continue
				}
				manifest, resolvedBkt, notFound, mErr := c.loadManifestForABISkewGC(ctx, ns, sm, snapID, snapBkt, containerName)
				if mErr != nil {
					c.log.V(1).Info("Skipping ClusterWideABISkew GC for snapshot on transient manifest fetch error",
						"namespace", ns, "hibernaut", name, "snapshotID", snapID, "error", mErr.Error())
					continue
				}
				if notFound || manifest == nil {
					candidates = append(candidates, abiDeleteCandidate{id: snapID, bucket: snapBkt, resolvedBucket: resolvedBkt})
					continue
				}
				env := manifest.CompatEnvironment()
				anyCompatible := false
				for _, n := range matchedNodes {
					if nodePotentiallySatisfiesManifestABI(n, isGPU, env, observedDrivers) {
						anyCompatible = true
						break
					}
				}
				if !anyCompatible {
					candidates = append(candidates, abiDeleteCandidate{id: snapID, bucket: snapBkt, resolvedBucket: resolvedBkt})
				}
				continue
			}

			// No live Pod or cached parent workload template available: inspect manifest to infer
			// GPU vs CPU class and verify matching Ready nodes (or 0 matching Ready nodes).
			manifest, resolvedBkt, notFound, mErr := c.loadManifestForABISkewGC(ctx, ns, sm, snapID, snapBkt, containerName)
			if mErr != nil {
				c.log.V(1).Info("Skipping ClusterWideABISkew GC for snapshot on transient manifest fetch error",
					"namespace", ns, "hibernaut", name, "snapshotID", snapID, "error", mErr.Error())
				continue
			}
			if notFound || manifest == nil {
				candidates = append(candidates, abiDeleteCandidate{id: snapID, bucket: snapBkt, resolvedBucket: resolvedBkt})
				continue
			}
			env := manifest.CompatEnvironment()
			isGPU := len(env.GPUDevices) > 0 || workload.IsNumericDriverVersion(env.DriverVersion)
			matchedNodes, failClosed := matchingReadyNodesForClass(isGPU)
			if failClosed {
				continue
			}
			if len(matchedNodes) == 0 {
				candidates = append(candidates, abiDeleteCandidate{id: snapID, bucket: snapBkt, resolvedBucket: resolvedBkt})
				continue
			}
			anyCompatible := false
			for _, n := range matchedNodes {
				if nodePotentiallySatisfiesManifestABI(n, isGPU, env, observedDrivers) {
					anyCompatible = true
					break
				}
			}
			if !anyCompatible {
				candidates = append(candidates, abiDeleteCandidate{id: snapID, bucket: snapBkt, resolvedBucket: resolvedBkt})
			}
		}
	}
	if len(candidates) == 0 && !hasUnreferencedIncompat {
		return sm, false
	}

	// Re-fetch live CR to guarantee resourceVersion-checked UpdateStatus before any GCS deletion.
	liveSM, gErr := c.dynClient.Resource(hibernautGVR).Namespace(ns).Get(ctx, name, metav1.GetOptions{})
	if gErr != nil || liveSM == nil {
		return sm, false
	}
	if hibernautUIDChanged(origUID, liveSM.GetUID()) {
		return liveSM, true
	}
	if liveSM.GetDeletionTimestamp() != nil {
		return sm, false
	}
	liveCause, _, _ := unstructured.NestedString(liveSM.Object, "status", "coldRestartCause")
	if strings.TrimSpace(liveCause) != workload.ColdRestartCauseClusterWideABISkew {
		return liveSM, false
	}
	liveFB, _, _ := unstructured.NestedString(liveSM.Object, "spec", "fallbackPolicy")
	if workload.NormalizeFallbackPolicy(cmp.Or(liveFB, fb)) == workload.FallbackFail {
		return liveSM, false
	}
	liveIncompat, _, _ := unstructured.NestedStringSlice(liveSM.Object, "status", "incompatibleSnapshotIDs")
	liveInProg, _, _ := unstructured.NestedString(liveSM.Object, "status", "inProgressSnapshotID")
	liveInProg = strings.TrimSpace(liveInProg)
	liveLast, _, _ := unstructured.NestedString(liveSM.Object, "status", "lastSnapshotID")
	liveLastBkt, _, _ := unstructured.NestedString(liveSM.Object, "status", "snapshotBucket")
	livePrev, _, _ := unstructured.NestedString(liveSM.Object, "status", "previousSnapshotID")
	livePrevBkt, _, _ := unstructured.NestedString(liveSM.Object, "status", "previousSnapshotBucket")
	liveRT, _, _ := unstructured.NestedString(liveSM.Object, "status", "restoreTargetSnapshotID")
	liveExh, _, _ := unstructured.NestedString(liveSM.Object, "status", "exhaustedSnapshotID")
	liveActRest, _, _ := unstructured.NestedString(liveSM.Object, "status", "activeRestoreSnapshotID")
	liveIsCrossCluster, _, _ := unstructured.NestedBool(liveSM.Object, "status", "crossCluster")
	liveLast = strings.TrimSpace(liveLast)
	liveLastBkt = strings.TrimSpace(liveLastBkt)
	livePrev = strings.TrimSpace(livePrev)
	livePrevBkt = strings.TrimSpace(livePrevBkt)
	liveRT = strings.TrimSpace(liveRT)
	liveExh = strings.TrimSpace(liveExh)
	liveActRest = strings.TrimSpace(liveActRest)

	liveCurrentRefs := map[string]bool{}
	for _, ref := range []string{liveLast, livePrev, liveRT, liveExh} {
		if ref != "" {
			liveCurrentRefs[ref] = true
		}
	}

	owned := c.ownedBuckets()
	var ownedDeletes []abiDeleteCandidate
	var localClearOnly []abiDeleteCandidate
	deleteSet := make(map[string]bool, len(candidates))
	for _, cand := range candidates {
		if !gcsstore.IsValidSnapshotID(cand.id) || !slices.Contains(liveIncompat, cand.id) || !liveCurrentRefs[cand.id] {
			continue
		}
		if cand.id == liveInProg || c.isOwnedSnapshotActivelyRestoring(liveSM, ns, cand.id, now) {
			continue
		}
		bkt := strings.TrimSpace(cand.resolvedBucket)
		if bkt == "" {
			if cand.id == liveLast && liveLastBkt != "" {
				bkt = liveLastBkt
			} else if cand.id == livePrev && livePrevBkt != "" {
				bkt = livePrevBkt
			} else {
				bkt = strings.TrimSpace(cand.bucket)
			}
		}
		rec := abiDeleteCandidate{id: cand.id, bucket: bkt, resolvedBucket: bkt}
		deleteSet[cand.id] = true
		if liveIsCrossCluster || (bkt != "" && !owned[bkt]) {
			localClearOnly = append(localClearOnly, rec)
		} else {
			ownedDeletes = append(ownedDeletes, rec)
		}
	}

	remainingIncompat := make([]interface{}, 0, len(liveIncompat))
	seenRemaining := make(map[string]bool, len(liveIncompat))
	prunedCount := 0
	for _, rawID := range liveIncompat {
		id := strings.TrimSpace(rawID)
		if id == "" || deleteSet[id] || !gcsstore.IsValidSnapshotID(id) || !liveCurrentRefs[id] || seenRemaining[id] || len(remainingIncompat) >= maxABISkewIncompatibleSnapshotIDs {
			prunedCount++
			continue
		}
		seenRemaining[id] = true
		remainingIncompat = append(remainingIncompat, id)
	}
	if len(deleteSet) == 0 && prunedCount == 0 {
		return liveSM, false
	}

	smCopy := liveSM.DeepCopy()
	status, _, _ := unstructured.NestedMap(smCopy.Object, "status")
	if status == nil {
		status = map[string]interface{}{}
	}
	if deleteSet[liveLast] {
		status["lastSnapshotID"] = ""
		status["snapshotBucket"] = ""
		status["lastSnapshotCreatedAt"] = ""
	}
	if deleteSet[livePrev] {
		status["previousSnapshotID"] = ""
		status["previousSnapshotBucket"] = ""
		status["previousSnapshotCreatedAt"] = ""
	}
	if deleteSet[liveRT] {
		status["restoreTargetSnapshotID"] = ""
	}
	if deleteSet[liveExh] {
		status["exhaustedSnapshotID"] = ""
	}
	if deleteSet[liveActRest] {
		status["activeRestoreSnapshotID"] = ""
		status["activeRestoreStartedAt"] = ""
	}

	status["incompatibleSnapshotIDs"] = remainingIncompat
	if len(remainingIncompat) == 0 {
		status["coldRestartCause"] = ""
	}

	ownedDeletedIDs := make([]string, 0, len(ownedDeletes))
	if len(ownedDeletes) > 0 {
		abandonedAdditions := make([]abandonedSnapshotRecord, 0, len(ownedDeletes))
		for _, d := range ownedDeletes {
			abandonedAdditions = append(abandonedAdditions, abandonedSnapshotRecord{
				snapID: d.id,
				bucket: cmp.Or(d.bucket, c.localBucket),
				expiry: now.UTC(),
			})
			ownedDeletedIDs = append(ownedDeletedIDs, d.id)
		}
		curAbandoned, _, _ := unstructured.NestedString(smCopy.Object, "status", "abandonedSnapshots")
		status["abandonedSnapshots"] = formatAbandonedSnapshotsWithAdditions(curAbandoned, abandonedAdditions)

		prevDeleted, _, _ := unstructured.NestedInt64(smCopy.Object, "status", "gcDeletedSnapshots")
		status["gcDeletedSnapshots"] = prevDeleted + int64(len(ownedDeletes))
		curMsg, _, _ := unstructured.NestedString(smCopy.Object, "status", "message")
		gcNote := fmt.Sprintf(" [GC: scheduled deletion of ABI-incompatible snapshots %s]", strings.Join(ownedDeletedIDs, ","))
		if !strings.Contains(curMsg, gcNote) {
			status["message"] = curMsg + gcNote
		}
	}
	_ = unstructured.SetNestedMap(smCopy.Object, status, "status")

	// Status-first barrier: UpdateStatus MUST succeed before enqueuing any GCS delete.
	updated, uErr := c.dynClient.Resource(hibernautGVR).Namespace(ns).UpdateStatus(ctx, smCopy, metav1.UpdateOptions{})
	if uErr != nil || updated == nil {
		errMsg := "nil response"
		if uErr != nil {
			errMsg = uErr.Error()
		}
		c.log.Info("Skipping ClusterWideABISkew async snapshot deletion after UpdateStatus conflict or error",
			"namespace", ns, "hibernaut", name, "snapshots", ownedDeletedIDs, "error", errMsg)
		return liveSM, false
	}
	if len(remainingIncompat) == 0 {
		c.clearABISkewGCBackoff(crKey)
	}
	sm = updated

	for _, d := range localClearOnly {
		c.invalidateCommittedSnapshotCache(d.id)
	}
	if len(ownedDeletes) == 0 {
		if len(localClearOnly) > 0 {
			c.log.Info("Cleared local references for peer or cross-cluster ClusterWideABISkew snapshots without GCS delete or shared WorkloadState rewrite",
				"namespace", ns, "hibernaut", name, "crossCluster", liveIsCrossCluster, "clearedCount", len(localClearOnly))
		}
		return sm, false
	}

	if refreshed, replaced, _ := c.persistAuthorizedGCOnHibernautForUIDWithClient(ctx, c.dynClient, ns, name, origUID, "", ownedDeletedIDs...); replaced {
		c.log.Info("Skipping ClusterWideABISkew post-refresh sync and deletion after Hibernaut UID changed or was deleted",
			"namespace", ns, "hibernaut", name, "snapshots", ownedDeletedIDs)
		return cmp.Or(refreshed, sm), true
	} else if refreshed != nil {
		sm = refreshed
	}
	for _, id := range ownedDeletedIDs {
		c.invalidateCommittedSnapshotCache(id)
	}
	logicalKey := ""
	if dm != nil {
		logicalKey = strings.TrimSpace(dm.LogicalKey)
	}
	if logicalKey == "" {
		logicalKey, _, _ = unstructured.NestedString(sm.Object, "spec", "logicalKey")
	}
	if live, stop := c.syncWorkloadStateToGCSAllowEmptyChecked(ctx, sm, origUID, logicalKey, true, ownedDeletedIDs...); stop {
		replaced := live == nil || hibernautUIDChanged(origUID, live.GetUID())
		msg := "Skipping ClusterWideABISkew post-sync deletion after Hibernaut logicalKey mismatch"
		if replaced {
			msg = "Skipping ClusterWideABISkew post-sync deletion after Hibernaut UID changed or was deleted"
		}
		c.log.Info(msg, "namespace", ns, "hibernaut", name, "snapshots", ownedDeletedIDs)
		return cmp.Or(live, sm), replaced
	}
	c.clearFailedSnapshotProtectionByIDs(ownedDeletedIDs...)
	ownedBucketList := c.ownedBucketList()
	expectedLeaderTerm := c.leaderTerm.Load()
	for _, d := range ownedDeletes {
		if d.bucket != "" && owned[d.bucket] {
			_, _ = c.enqueueAsyncExplicitBucketSnapshotDeleteFenced(ctx, d.bucket, ns, d.id, expectedLeaderTerm, true)
			continue
		}
		for _, ob := range ownedBucketList {
			_, _ = c.enqueueAsyncExplicitBucketSnapshotDeleteFenced(ctx, ob, ns, d.id, expectedLeaderTerm, true)
		}
	}
	c.log.Info("Scheduled prompt async GC for ClusterWideABISkew incompatible snapshots",
		"namespace", ns, "hibernaut", name, "snapshots", ownedDeletedIDs)
	return sm, false
}
