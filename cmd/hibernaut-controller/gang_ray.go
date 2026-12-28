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
	"encoding/json"
	"errors"
	"fmt"
	"math"
	"net"
	"strconv"
	"strings"
	"time"

	batchv1 "k8s.io/api/batch/v1"
	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/labels"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/client-go/tools/cache"
	"k8s.io/utils/ptr"

	"github.com/gke-labs/hibernaut/pkg/events"
	"github.com/gke-labs/hibernaut/pkg/gang"
	"github.com/gke-labs/hibernaut/pkg/workload"
)

const maxRaySlotNameResolveAttempts = 4

type raySlotDeclineError struct {
	reason  string
	message string
}

func (e *raySlotDeclineError) Error() string { return e.message }

type rayAddressRewriteSnapshot struct {
	// Index is the 0-based occurrence index among RAY_ADDRESS entries in containers[0].env.
	Index     int    `json:"index,omitempty"`
	Orig      string `json:"orig,omitempty"`
	Rewritten string `json:"rewritten,omitempty"`
}

type rayOrigCommandSnapshot struct {
	Command            []string                    `json:"command,omitempty"`
	Args               []string                    `json:"args,omitempty"`
	GenEnv             string                      `json:"genEnv,omitempty"`
	HadGenEnv          bool                        `json:"hadGenEnv,omitempty"`
	RayAddressEnv      string                      `json:"rayAddressEnv,omitempty"`
	HadRayAddressEnv   bool                        `json:"hadRayAddressEnv,omitempty"`
	RayAddressRewrites []rayAddressRewriteSnapshot `json:"rayAddressRewrites,omitempty"`
}

type rayPass1State struct {
	slot       int
	assignedAs string
	vip        string
	origCmd    *rayOrigCommandSnapshot
}

func (r controllerGangReader) GetRayCluster(ctx context.Context, namespace, name string, wantUID types.UID) (*unstructured.Unstructured, error) {
	var cached *unstructured.Unstructured
	if r.c != nil {
		if !r.c.multiNodeRayConfigured() {
			return nil, apierrors.NewNotFound(rayClusterGVR.GroupResource(), name)
		}
		cached = r.c.getCachedRayClusterReadOnly(namespace, name)
	}
	return r.getDynamic(ctx, rayClusterGVR, cached, namespace, name, wantUID)
}

func (r controllerGangReader) GetRayJob(ctx context.Context, namespace, name string, wantUID types.UID) (*unstructured.Unstructured, error) {
	var cached *unstructured.Unstructured
	if r.c != nil {
		if !r.c.multiNodeRayConfigured() {
			return nil, apierrors.NewNotFound(rayJobGVR.GroupResource(), name)
		}
		cached = r.c.getCachedRayJobReadOnly(namespace, name)
	}
	return r.getDynamic(ctx, rayJobGVR, cached, namespace, name, wantUID)
}

func captureRayPass1State(pod *corev1.Pod) rayPass1State {
	st := rayPass1State{slot: -1}
	if pod == nil || pod.Annotations == nil {
		return st
	}
	if _, _, _, slot, ok := workload.ParseRayGangSlotAnnotation(pod.Annotations[gang.AnnGangSlot]); ok {
		st.slot = slot
		st.assignedAs = strings.TrimSpace(pod.Name)
	}
	st.vip = strings.TrimSpace(pod.Annotations[gang.AnnGangVIP])
	if raw := strings.TrimSpace(pod.Annotations[gang.AnnGangRayOrig]); raw != "" {
		var snap rayOrigCommandSnapshot
		if err := json.Unmarshal([]byte(raw), &snap); err == nil {
			st.origCmd = &snap
		}
	}
	return st
}

func restoreRayPass1Command(pod *corev1.Pod, st rayPass1State) {
	if pod == nil || st.origCmd == nil || len(pod.Spec.Containers) == 0 {
		return
	}
	c0 := &pod.Spec.Containers[0]
	c0.Command = append([]string(nil), st.origCmd.Command...)
	c0.Args = append([]string(nil), st.origCmd.Args...)
	if st.origCmd.HadGenEnv {
		restoreRayEnvVar(c0, gang.RayGenStartCmdEnvName, st.origCmd.GenEnv)
	}
	restoreRayAddressEnv(c0, st.origCmd, cmp.Or(st.vip, strings.TrimSpace(pod.Annotations[gang.AnnGangVIP]), gang.RayZeroWorkerLoopbackIP))
}

func restoreRayAddressEnv(ctr *corev1.Container, snap *rayOrigCommandSnapshot, legacyTarget string) {
	rewrites := snap.RayAddressRewrites
	if len(rewrites) == 0 && snap.HadRayAddressEnv {
		if rw, ok := rewriteRayAddressEnv(snap.RayAddressEnv, legacyTarget); ok && rw != snap.RayAddressEnv {
			rewrites = []rayAddressRewriteSnapshot{{Orig: snap.RayAddressEnv, Rewritten: rw}}
		}
	}
	if len(rewrites) == 0 {
		return
	}
	var envIdxs []int
	for i := range ctr.Env {
		if ctr.Env[i].Name == gang.RayAddressEnvName {
			envIdxs = append(envIdxs, i)
		}
	}
	if len(envIdxs) == 0 {
		for _, rw := range rewrites {
			if rw.Rewritten != "" {
				ctr.Env = append(ctr.Env, corev1.EnvVar{Name: gang.RayAddressEnvName, Value: rw.Orig})
			}
		}
		return
	}
	for _, rw := range rewrites {
		if rw.Rewritten == "" || rw.Index < 0 || rw.Index >= len(envIdxs) {
			continue
		}
		ev := &ctr.Env[envIdxs[rw.Index]]
		if ev.ValueFrom == nil && ev.Value == rw.Rewritten {
			ev.Value = rw.Orig
		}
	}
}

func restoreRayEnvVar(ctr *corev1.Container, name, value string) {
	for i := range ctr.Env {
		if ctr.Env[i].Name == name {
			ctr.Env[i].Value = value
			ctr.Env[i].ValueFrom = nil
			return
		}
	}
	ctr.Env = append(ctr.Env, corev1.EnvVar{Name: name, Value: value})
}

func (c *Controller) isOptedInMultiNodeRayPodCandidate(ctx context.Context, pod *corev1.Pod) (bool, error) {
	if !c.multiNodeRayConfigured() || !workload.IsRayClusterMemberPod(pod) {
		return false, nil
	}
	if isStampedGangPod(pod) || gang.IsMultiNodeOptedIn(pod.Annotations) {
		return true, nil
	}
	rcRef, ok := workload.FindControllerOwnerRef(pod, workload.KindRayCluster)
	if !ok {
		return false, nil
	}
	reader := controllerGangReader{c: c}
	rc, err := reader.GetRayCluster(ctx, pod.Namespace, rcRef.Name, rcRef.UID)
	if err != nil {
		if apierrors.IsNotFound(err) || meta.IsNoMatchError(err) {
			return false, nil
		}
		return false, fmt.Errorf("get owning RayCluster %s/%s: %w", pod.Namespace, rcRef.Name, err)
	}
	if rc == nil {
		return false, nil
	}
	var rj *unstructured.Unstructured
	if rjRef, hasRJ := gang.RayClusterOwningRayJobRef(rc); hasRJ {
		fetched, rjErr := reader.GetRayJob(ctx, pod.Namespace, rjRef.Name, rjRef.UID)
		if rjErr != nil {
			if !apierrors.IsNotFound(rjErr) && !meta.IsNoMatchError(rjErr) {
				return false, fmt.Errorf("get owning RayJob %s/%s: %w", pod.Namespace, rjRef.Name, rjErr)
			}
		} else {
			rj = fetched
		}
	}
	if strings.TrimSpace(pod.Labels[workload.LabelRayNodeType]) == "head" && gang.RayClusterHasZeroWorkers(rc) {
		return true, nil
	}
	return gang.IsRayObjectOptedIn(pod.Annotations, rc, rj), nil
}

func (c *Controller) isOptedInKueueRayJobSubmitter(ctx context.Context, job *batchv1.Job) bool {
	if !c.multiNodeRayConfigured() || job == nil {
		return false
	}
	rjRef, hasRJ := findControllerOwnerRefInSlice(job.OwnerReferences, workload.KindRayJob)
	if !hasRJ || !strings.HasPrefix(rjRef.APIVersion, "ray.io/") || strings.TrimSpace(rjRef.Name) == "" {
		return false
	}
	rj, err := (controllerGangReader{c: c}).GetRayJob(ctx, job.Namespace, rjRef.Name, rjRef.UID)
	if err != nil || rj == nil || (rjRef.UID != "" && rj.GetUID() != rjRef.UID) {
		return false
	}
	if !gang.IsRayJobKueueManaged(rj) || gang.RayJobEffectiveSubmissionMode(rj) != "K8sJobMode" {
		return false
	}
	if gang.IsRayObjectOptedIn(nil, nil, rj) {
		return true
	}
	layout, _ := gang.InspectZeroWorkerRayJob(rj, labelEnabled)
	return layout != nil
}

func (c *Controller) isOptedInKueueRayJobSubmitterPod(ctx context.Context, pod *corev1.Pod, ns string) bool {
	if !c.multiNodeRayConfigured() || pod == nil {
		return false
	}
	jobName := workload.ParentBatchJobName(pod)
	if jobName == "" {
		return false
	}
	var wantUID types.UID
	if ref, ok := workload.FindControllerOwnerRef(pod, workload.KindJob); ok && ref.Name == jobName {
		wantUID = ref.UID
	}
	job, err := (controllerGangReader{c: c}).GetJob(ctx, cmp.Or(ns, pod.Namespace), jobName, wantUID)
	if err != nil || job == nil {
		return false
	}
	return c.isOptedInKueueRayJobSubmitter(ctx, job)
}

func rayGroupOwnerRef(spec *gang.Spec) metav1.OwnerReference {
	return metav1.OwnerReference{
		APIVersion:         "ray.io/v1",
		Kind:               workload.KindRayCluster,
		Name:               cmp.Or(spec.ChildRootName, spec.RootName),
		UID:                cmp.Or(spec.ChildRootUID, spec.RootUID),
		Controller:         ptr.To(true),
		BlockOwnerDeletion: ptr.To(true),
	}
}

func buildRayGroupSyntheticPod(spec *gang.Spec, g *gang.RayGroupSlot, ownerRef metav1.OwnerReference) corev1.Pod {
	nt := "worker"
	if g.IsHead {
		nt = "head"
	}
	mergedLabels := mergeStringMaps(spec.RootLabels, g.TemplateLabels)
	mergedAnns := mergeStringMaps(spec.RootAnnotations, g.TemplateAnns)
	return corev1.Pod{
		ObjectMeta: metav1.ObjectMeta{
			Namespace:       spec.Namespace,
			Labels:          mergeStringMaps(mergedLabels, map[string]string{workload.LabelRayNodeType: nt, workload.LabelRayGroup: g.Name}),
			Annotations:     mergedAnns,
			OwnerReferences: []metav1.OwnerReference{ownerRef},
		},
		Spec: g.TemplatePodSpec,
	}
}

func (c *Controller) gangValidateRayWholeGangCPUHead(ctx context.Context, gctx *gangAdmissionContext) (bool, string, error) {
	if gctx == nil || gctx.spec == nil || !gctx.spec.IsRay() {
		return false, "", nil
	}
	spec := gctx.spec
	type candidate struct {
		groupName string
		pod       *corev1.Pod
	}
	var candidates []candidate
	if len(spec.RayGroups) > 0 {
		ownerRef := rayGroupOwnerRef(spec)
		for i := range spec.RayGroups {
			g := &spec.RayGroups[i]
			synth := buildRayGroupSyntheticPod(spec, g, ownerRef)
			candidates = append(candidates, candidate{groupName: g.Name, pod: &synth})
		}
	} else if spec.HeadTemplatePod != nil {
		candidates = append(candidates, candidate{groupName: workload.RayHeadGroupName, pod: spec.HeadTemplatePod})
	}
	var dynamicMsg string
	for _, cand := range candidates {
		if workload.PodRequestsGPUs(cand.pod) {
			continue
		}
		allowed, _, isStatic, _, reason := c.evaluateCPUOnlyPodAdmissionDetailed(ctx, cand.pod)
		if allowed {
			continue
		}
		msg := fmt.Sprintf("Ray %s %s/%s group %q requests 0 nvidia.com/gpu and CPU-only checkpointing is unavailable; declining entire Ray gang (%s)",
			spec.RootKind, spec.Namespace, spec.RootName, cand.groupName, reason)
		if isStatic {
			return true, msg, nil
		}
		dynamicMsg = cmp.Or(dynamicMsg, msg)
	}
	if dynamicMsg == "" {
		return false, "", nil
	}
	existing, err := c.getGangRecord(ctx, spec.ID)
	if err != nil {
		return false, "", fmt.Errorf("gang state store unavailable during Ray CPU-head check: %w", err)
	}
	if existing != nil {
		if isActiveGangCutPhase(existing.Phase) {
			return false, "", nil
		}
		hasLive, lErr := c.gangHasBoundLiveMember(ctx, existing)
		if lErr != nil {
			return false, "", fmt.Errorf("check live gang members during Ray CPU check: %w", lErr)
		}
		if hasLive {
			return false, "", nil
		}
	}
	return true, dynamicMsg, nil
}

func isLiveNonTerminalPod(p *corev1.Pod) bool {
	return p != nil && p.DeletionTimestamp == nil && p.Status.Phase != corev1.PodFailed && p.Status.Phase != corev1.PodSucceeded
}

func (c *Controller) gangHasBoundLiveMember(ctx context.Context, rec *gang.Record) (bool, error) {
	if c == nil || rec == nil {
		return false, nil
	}
	for i := 0; i < rec.Size; i++ {
		m := rec.Members[i]
		if m == nil || m.PodUID == "" || m.PodName == "" {
			continue
		}
		ns := cmp.Or(m.Namespace, rec.Namespace)
		if p, synced := c.getCachedGangPodReadOnly(ns, m.PodName); synced {
			if isLiveNonTerminalPod(p) && string(p.UID) == m.PodUID {
				return true, nil
			}
			continue
		}
		kubeClient := c.gangKubeClient()
		if kubeClient == nil {
			return false, fmt.Errorf("kubernetes client unavailable")
		}
		p, err := kubeClient.CoreV1().Pods(ns).Get(ctx, m.PodName, metav1.GetOptions{})
		if err != nil {
			if apierrors.IsNotFound(err) {
				continue
			}
			return false, err
		}
		if isLiveNonTerminalPod(p) && string(p.UID) == m.PodUID {
			return true, nil
		}
	}
	return false, nil
}

func (c *Controller) rayClusterHasBypassedLivePod(ctx context.Context, spec *gang.Spec, self *corev1.Pod) (string, error) {
	if c == nil || spec == nil {
		return "", nil
	}
	clusterName := strings.TrimSpace(cmp.Or(spec.ChildRootName, spec.RootName))
	childUID := cmp.Or(spec.ChildRootUID, spec.RootUID)
	if clusterName == "" || childUID == "" {
		return "", nil
	}
	sel := labels.SelectorFromSet(labels.Set{workload.LabelRayCluster: clusterName})
	var podPtrs []*corev1.Pod
	usedLister := false
	if c.listersReady() {
		c.informersMu.RLock()
		lister := c.podLister
		synced := c.podInformerSynced
		c.informersMu.RUnlock()
		if lister != nil && synced != nil && synced() {
			listed, err := lister.Pods(spec.Namespace).List(sel)
			if err != nil {
				return "", err
			}
			podPtrs = listed
			usedLister = true
		}
	}
	if !usedLister {
		c.informersMu.RLock()
		standbyIdx := c.standbyPodIndexer
		standbySynced := c.standbyPodInformerSynced
		c.informersMu.RUnlock()
		if standbyIdx != nil && standbySynced != nil && standbySynced() {
			objs, err := standbyIdx.ByIndex(cache.NamespaceIndex, spec.Namespace)
			if err != nil {
				objs = standbyIdx.List()
			}
			for _, obj := range objs {
				p, ok := obj.(*corev1.Pod)
				if ok && p != nil && p.Namespace == spec.Namespace && sel.Matches(labels.Set(p.Labels)) {
					podPtrs = append(podPtrs, p)
				}
			}
			usedLister = true
		}
	}
	if !usedLister {
		if c.isStandby() || c.informerGen.Load() > 0 || c.listersReady() {
			return "", newGangRetryableError("pod informer cache not yet synced to check bypassed RayCluster pods; retry admission")
		}
		kubeClient := c.gangKubeClient()
		if kubeClient == nil {
			return "", fmt.Errorf("kubernetes client unavailable")
		}
		pods, err := kubeClient.CoreV1().Pods(spec.Namespace).List(ctx, metav1.ListOptions{LabelSelector: sel.String()})
		if err != nil {
			return "", err
		}
		podPtrs = make([]*corev1.Pod, 0, len(pods.Items))
		for i := range pods.Items {
			podPtrs = append(podPtrs, &pods.Items[i])
		}
	}
	for _, p := range podPtrs {
		if !isLiveNonTerminalPod(p) {
			continue
		}
		if self != nil && ((self.UID != "" && p.UID == self.UID) || (self.Name != "" && p.Name == self.Name)) {
			continue
		}
		nt := strings.TrimSpace(p.Labels[workload.LabelRayNodeType])
		if nt != "head" && nt != "worker" {
			continue
		}
		rcRef, ok := workload.FindControllerOwnerRef(p, workload.KindRayCluster)
		if !ok || rcRef.UID != childUID {
			continue
		}
		if p.Annotations != nil && p.Annotations[workload.AnnotationBypassed] == "true" {
			return p.Name, nil
		}
	}
	return "", nil
}

func toGangSlotOccupancy(st gangSlotStatus) gang.SlotOccupancy {
	switch st {
	case gangSlotAlive:
		return gang.SlotAlive
	case gangSlotDead:
		return gang.SlotDead
	case gangSlotTerminatingActive:
		return gang.SlotTerminatingActive
	default:
		return gang.SlotUnknown
	}
}

func (c *Controller) gangValidateRayWholeGangTemplates(spec *gang.Spec) (string, string) {
	if spec == nil || !spec.IsRay() || len(spec.RayGroups) == 0 {
		return "", ""
	}
	ownerRef := rayGroupOwnerRef(spec)
	for i := range spec.RayGroups {
		g := &spec.RayGroups[i]
		synth := buildRayGroupSyntheticPod(spec, g, ownerRef)
		if podSpecUsesHostNamespaces(&synth.Spec) {
			return events.ReasonHostNamespaceUnsupported, fmt.Sprintf("Ray %s %s/%s group %q uses host namespaces (hostNetwork, hostPID, or hostIPC); declining entire Ray gang", spec.RootKind, spec.Namespace, spec.RootName, g.Name)
		}
		if evReason, detail := c.detectRayTemplateSecurityBypass(&synth); evReason != "" {
			return evReason, fmt.Sprintf("Ray %s %s/%s group %q declined (%s); declining entire Ray gang", spec.RootKind, spec.Namespace, spec.RootName, g.Name, detail)
		}
		if trReason, trMsg := checkGangTransportAndVolumeGuards(&synth); trReason != "" {
			return trReason, fmt.Sprintf("Ray %s %s/%s group %q declined (%s); declining entire Ray gang", spec.RootKind, spec.Namespace, spec.RootName, g.Name, trMsg)
		}
	}
	return "", ""
}

func hasAvailableCommittedRaySlot(rec *gang.Record, spec *gang.Spec, reservedStatus map[int]gang.SlotOccupancy, now time.Time) bool {
	if rec == nil || spec == nil {
		return false
	}
	end := min(spec.SlotOffset+spec.SlotCount, rec.Size)
	for i := spec.SlotOffset; i < end; i++ {
		m := rec.Members[i]
		if m == nil || !m.Victim || m.State != gang.MemberCommitted || m.SnapshotGen != rec.Gen || strings.TrimSpace(m.SnapshotID) == "" {
			continue
		}
		if gang.IsRaySlotReservationActive(rec, m, reservedStatus[i], now, gang.RaySlotReservationTTL) {
			continue
		}
		return true
	}
	return false
}

func matchesRayRecordChildCluster(rec *gang.Record, podCluster string, rcUID types.UID) bool {
	if rec == nil || rcUID == "" {
		return false
	}
	uidStr := string(rcUID)
	if rec.ChildRootUID != "" && uidStr == rec.ChildRootUID {
		return rec.ChildRootName == "" || podCluster == rec.ChildRootName
	}
	if rec.PreviousChildRootUID != "" && uidStr == rec.PreviousChildRootUID {
		return rec.PreviousChildRootName == "" || podCluster == rec.PreviousChildRootName
	}
	return false
}

func (c *Controller) probeRayGroupSlotOccupancy(ctx context.Context, rec *gang.Record, spec *gang.Spec) (map[int]gang.SlotProbe, map[int]gang.SlotOccupancy, error) {
	liveStatus := make(map[int]gang.SlotProbe)
	reservedStatus := make(map[int]gang.SlotOccupancy)
	if rec == nil || spec == nil {
		return liveStatus, reservedStatus, nil
	}
	end := min(spec.SlotOffset+spec.SlotCount, rec.Size)
	for i := spec.SlotOffset; i < end; i++ {
		m := rec.Members[i]
		if m == nil {
			continue
		}
		ns := cmp.Or(m.Namespace, spec.Namespace)
		if m.PodUID != "" && m.PodName != "" {
			st, _, err := c.isRecordedGangMemberDeadCacheFirst(ctx, ns, m.PodName, m.PodUID)
			if err != nil {
				return nil, nil, err
			}
			liveStatus[i] = gang.SlotProbe{Occupancy: toGangSlotOccupancy(st), PodUID: m.PodUID}
		}
		if m.ReservedPodName != "" {
			st, _, err := c.isRecordedGangMemberDeadCacheFirst(ctx, ns, m.ReservedPodName, "")
			if err != nil {
				return nil, nil, err
			}
			reservedStatus[i] = toGangSlotOccupancy(st)
		}
	}
	return liveStatus, reservedStatus, nil
}

// resolveRayCanonicalPodName checks whether canonical already exists in the API server.
// If squatted by a foreign (non-owner-verified) Pod, returns a short deterministic suffix and a
// warning message. If occupied by a same-owner Pod (for example a terminating same-gen Pod),
// returns a short retry suffix silently.
func (c *Controller) resolveRayCanonicalPodName(ctx context.Context, ns, canonical string, rcUID types.UID, isDryRun bool) (string, string, error) {
	kubeClient := c.gangKubeClient()
	if kubeClient == nil || isDryRun {
		return canonical, "", nil
	}
	cand := canonical
	var squatWarn string
	for attempt := 0; attempt < maxRaySlotNameResolveAttempts; attempt++ {
		existing, err := kubeClient.CoreV1().Pods(ns).Get(ctx, cand, metav1.GetOptions{})
		if err != nil {
			if apierrors.IsNotFound(err) {
				return cand, squatWarn, nil
			}
			return "", "", fmt.Errorf("check Ray slot pod name %s/%s: %w", ns, cand, err)
		}
		rcRef, hasRC := workload.FindControllerOwnerRef(existing, workload.KindRayCluster)
		isOwned := hasRC && rcUID != "" && rcRef.UID == rcUID
		seed := string(rcUID) + "-" + canonical
		if !isOwned {
			next := gang.FormatRaySlotPodNameWithSuffix(canonical, "s", seed, attempt)
			if squatWarn == "" {
				squatWarn = fmt.Sprintf("Foreign Pod %s/%s occupied canonical Ray slot name %q; assigning suffixed name", ns, cand, canonical)
			}
			cand = next
			continue
		}
		cand = gang.FormatRaySlotPodNameWithSuffix(canonical, "r", seed, attempt)
	}
	return "", "", fmt.Errorf("unable to pick collision-free Ray slot pod name for %s/%s after %d attempts", ns, canonical, maxRaySlotNameResolveAttempts)
}

func validateRayGangAdmitSize(rec *gang.Record, spec *gang.Spec) *gangConflictAdmissionError {
	if rec == nil || spec == nil || rec.Size == spec.Size {
		return nil
	}
	return &gangConflictAdmissionError{
		msg: fmt.Sprintf("Ray %s %s/%s resized from %d to %d members; resizing is unsupported in multi-node gang mode",
			spec.RootKind, spec.Namespace, spec.RootName, rec.Size, spec.Size),
	}
}

func (c *Controller) gangAllocateRaySlot(
	ctx context.Context,
	gctx *gangAdmissionContext,
	pod *corev1.Pod,
	pass1 rayPass1State,
	wasInjectedPass1 bool,
	isDryRun bool,
) (workload.Target, error) {
	spec := gctx.spec
	now := c.now()
	genName := cmp.Or(strings.TrimSpace(pod.GenerateName), strings.TrimSpace(pod.Name), spec.ChildRootName+"-"+spec.SlotGroup+"-")

	existing, err := c.getGangRecord(ctx, spec.ID)
	if err != nil {
		return workload.Target{}, fmt.Errorf("gang state store unavailable during Ray slot allocation: %w", err)
	}
	liveStatus, reservedStatus, err := c.probeRayGroupSlotOccupancy(ctx, existing, spec)
	if err != nil {
		return workload.Target{}, fmt.Errorf("probe Ray group %q slot occupancy: %w", spec.SlotGroup, err)
	}

	req := gang.RaySlotRequest{
		Group:          spec.SlotGroup,
		Offset:         spec.SlotOffset,
		Count:          spec.SlotCount,
		Hint:           spec.SlotHint,
		Pass1Slot:      -1,
		GenerateName:   genName,
		LiveStatus:     liveStatus,
		ReservedStatus: reservedStatus,
		TTL:            gang.RaySlotReservationTTL,
	}
	if wasInjectedPass1 && pass1.slot >= 0 {
		req.Pass1Slot = pass1.slot
		req.Pass1Name = pass1.assignedAs
	}

	var probedCommits []discoveredGangCommit
	if !isDryRun && !(wasInjectedPass1 && pass1.slot >= 0) && existing != nil &&
		(existing.Phase == gang.PhaseCutting || existing.Phase == gang.PhaseEscalating) &&
		!hasAvailableCommittedRaySlot(existing, spec, reservedStatus, now) {
		end := min(spec.SlotOffset+spec.SlotCount, existing.Size)
		for i := spec.SlotOffset; i < end; i++ {
			if !isMemberEligibleForCommitAdoption(existing.Members[i]) {
				continue
			}
			cm, ok, rErr := c.reconcileCommittedSnapshotForMember(ctx, existing, i, "admission")
			if rErr != nil {
				return workload.Target{}, fmt.Errorf("probe Ray gang member %d committed snapshot during admission: %w", i, rErr)
			}
			if ok {
				probedCommits = append(probedCommits, cm)
				break
			}
		}
	}
	gangCtrl := c.currentGang()
	if gangCtrl == nil || !gangCtrl.enabled {
		return workload.Target{}, fmt.Errorf("multi-node coordination is disabled")
	}
	suspendedRetention := c.effectiveGangUnclaimedTTL()
	if !gctx.explicitWKey && hasExplicitGangWKey(pod, spec) {
		gctx.explicitWKey = true
	}
	var existingGen uint64
	if existing != nil {
		existingGen = existing.Gen
	}
	validateAllocatedSlot := func(cur *gang.Record, slot int) error {
		slotSpec := *spec
		slotSpec.Index = slot
		slotVIP := ""
		if vipAddr, vErr := gang.MemberVIP(gangCtrl.vipCIDR, slot); vErr == nil {
			slotVIP = vipAddr.String()
		}
		slotLate := gctx.lateMetadataAnnotations(cur, slot)
		if slotLate == nil {
			slotLate = make(map[string]string, 2)
		}
		if slotHib, _ := gangMemberIdentity(&slotSpec, slot); len(slotHib) > len(slotLate["hibernaut.gke.io/migration-name"]) {
			slotLate["hibernaut.gke.io/migration-name"] = slotHib
		}
		if slotKey := c.gangMemberLogicalKey(&slotSpec, slot); len(slotKey) > len(slotLate[workload.AnnotationWorkloadKey]) {
			slotLate[workload.AnnotationWorkloadKey] = slotKey
		}
		if metaErr := validateProjectedGangPodMetadata(pod, &slotSpec, gangCtrl.vipCIDR, slotVIP, cur.PreviousHeadServiceNames, cur.Gen, 0, slotLate); metaErr != nil {
			return &raySlotDeclineError{reason: gang.ReasonOptInDeclined, message: metaErr.Error()}
		}
		return nil
	}
	if metaErr := validateProjectedGangPodMetadata(pod, spec, gangCtrl.vipCIDR, gctx.vip, projectedRayPrevHeadServices(existing, spec), existingGen, 0, gctx.lateMetadataAnnotations(existing, spec.Index)); metaErr != nil {
		return workload.Target{}, &raySlotDeclineError{reason: gang.ReasonOptInDeclined, message: metaErr.Error()}
	}

	checkedBypassed := false
	needBypassCheck := existing == nil
	if existing != nil && !isActiveGangCutPhase(existing.Phase) {
		hasLive, lErr := c.gangHasBoundLiveMember(ctx, existing)
		if lErr != nil {
			return workload.Target{}, fmt.Errorf("check live bound Ray gang members before allocating slot: %w", lErr)
		}
		needBypassCheck = !hasLive
	}
	if needBypassCheck {
		bypassedName, bErr := c.rayClusterHasBypassedLivePod(ctx, spec, pod)
		if bErr != nil {
			return workload.Target{}, fmt.Errorf("check bypassed RayCluster pods before starting gang: %w", bErr)
		}
		if bypassedName != "" {
			clusterName := cmp.Or(spec.ChildRootName, spec.RootName)
			return workload.Target{}, &raySlotDeclineError{
				reason:  gang.ReasonOptInDeclined,
				message: fmt.Sprintf("RayCluster %s/%s already has live bypassed Pod %q; recreate the RayCluster to enable Hibernaut protection", spec.Namespace, clusterName, bypassedName),
			}
		}
		checkedBypassed = true
	}

	var (
		alloc       gang.RaySlotAllocation
		rec         *gang.Record
		pendingSnap string
		pendingBkt  string
		hWarn       string
	)
	failPolicy := workload.NormalizeFallbackPolicy(gctx.fallbackPolicy) == workload.FallbackFail || isGangFallbackPolicyFail(pod, spec)
	if isDryRun {
		needSeed, fenceErr := needsGangSeedOrRehydrate(existing, failPolicy, now)
		if fenceErr != nil {
			return workload.Target{}, fenceErr
		}
		if sizeErr := validateRayGangAdmitSize(existing, spec); sizeErr != nil {
			c.emitGangEvent(ctx, pod, spec, gang.ReasonConfigConflict, sizeErr.Error(), true)
			return workload.Target{}, sizeErr
		}
		if !needSeed {
			rec = existing.Clone()
		} else {
			if existing == nil {
				if dupErr := c.checkDuplicateLiveGangWKey(ctx, pod, gctx, true); dupErr != nil {
					return workload.Target{}, dupErr
				}
			}
			var (
				seeded   *gang.Record
				genFloor uint64
			)
			if gctx.crossCluster {
				var pSnap, pBkt, hw string
				var hErr error
				seeded, pSnap, pBkt, hw, genFloor, hErr = c.hydrateGangFromBucket(ctx, pod, spec, gctx.mode, gctx.holdTimeout, gctx.specFP, true, gctx.lateMetadataAnnotations(nil, spec.Index))
				if hErr != nil {
					return workload.Target{}, hErr
				}
				pendingSnap, pendingBkt, hWarn = pSnap, pBkt, hw
			}
			var bErr error
			rec, bErr = buildSeededGangRecord(existing, seeded, genFloor, spec, gangCtrl.vipCIDR.String(), gctx, now)
			if bErr != nil {
				return workload.Target{}, bErr
			}
		}
		if sizeErr := validateRayGangAdmitSize(rec, spec); sizeErr != nil {
			c.emitGangEvent(ctx, pod, spec, gang.ReasonConfigConflict, sizeErr.Error(), true)
			return workload.Target{}, sizeErr
		}
		applyGangAdmissionRecordConfig(rec, gctx)
		gang.RecordRayHeadService(rec, spec.ChildRootName, spec.ChildRootUID, spec.HeadServiceName)
		alloc, err = gang.AllocateRaySlot(rec, req, now)
		if err != nil {
			return workload.Target{}, err
		}
		if metaErr := validateAllocatedSlot(rec, alloc.Slot); metaErr != nil {
			return workload.Target{}, metaErr
		}
		if !alloc.ReusedPass1 {
			gang.ReserveRaySlot(rec, alloc.Slot, spec.SlotGroup, alloc.CanonicalName, alloc.TargetGen, now)
		}
	} else {
		var (
			havePrepared       bool
			preparedForNew     bool
			preparedSeed       *gang.Record
			preparedSnap       string
			preparedBkt        string
			preparedWarn       string
			preparedGenFloor   uint64
			preparedClaimFresh bool
			seedLeaseKey       string
			attemptedNewInsert bool
			replacedFenced     *gang.Record
			mErr               error
			didMutate          bool
			adoptedCommits     []discoveredGangCommit
			adoptFanOut        bool
			reclaimed          []deadSuspendedMember
		)
		defer func() {
			if seedLeaseKey != "" {
				gangCtrl.releaseGangSeedLease(seedLeaseKey)
			}
		}()
		needSeed, fenceErr := needsGangSeedOrRehydrate(existing, failPolicy, now)
		if fenceErr != nil {
			return workload.Target{}, fenceErr
		}
		if sizeErr := validateRayGangAdmitSize(existing, spec); sizeErr != nil {
			c.emitGangEvent(ctx, pod, spec, gang.ReasonConfigConflict, sizeErr.Error(), false)
			return workload.Target{}, sizeErr
		}
		if needSeed {
			seedLeaseKey, mErr = gangCtrl.acquireGangSeedLease(ctx, spec.ID)
			if mErr != nil {
				return workload.Target{}, fmt.Errorf("allocate Ray gang slot: %w", mErr)
			}
			var prep gangHydrationResult
			prep, mErr = c.prepareGangSeedOutsideLockResult(ctx, gctx, pod, existing == nil)
			if mErr != nil {
				var decErr *raySlotDeclineError
				if errors.As(mErr, &decErr) {
					return workload.Target{}, decErr
				}
				var conflictErr *gangConflictAdmissionError
				if errors.As(mErr, &conflictErr) {
					return workload.Target{}, conflictErr
				}
				return workload.Target{}, fmt.Errorf("allocate Ray gang slot: %w", mErr)
			}
			preparedSeed, preparedSnap, preparedBkt, preparedWarn, preparedGenFloor, preparedClaimFresh = prep.rec, prep.pendingSnapID, prep.pendingBucket, prep.warn, prep.genFloor, prep.claimedFresh
			havePrepared = true
			preparedForNew = existing == nil
		}
		for attempt := 0; attempt < 2; attempt++ {
			rec, didMutate, mErr = c.mutateGangRecord(ctx, spec.ID, func(cur *gang.Record) (*gang.Record, bool, error) {
				pendingSnap, pendingBkt, hWarn = "", "", ""
				adoptedCommits = adoptedCommits[:0]
				adoptFanOut = false
				reclaimed = reclaimed[:0]
				attemptedNewInsert = false
				replacedFenced = nil
				created := false
				curNeedSeed, curFenceErr := needsGangSeedOrRehydrate(cur, failPolicy, now)
				if curFenceErr != nil {
					return nil, false, curFenceErr
				}
				if sizeErr := validateRayGangAdmitSize(cur, spec); sizeErr != nil {
					return nil, false, sizeErr
				}
				if curNeedSeed {
					if cur == nil && !checkedBypassed {
						return nil, false, fmt.Errorf("gang record removed concurrently; retry Ray slot allocation")
					}
					if (gctx.crossCluster && !havePrepared) || (cur == nil && gctx.explicitWKey && !preparedForNew) {
						return nil, false, errGangNeedsHydration
					}
					if cur == nil {
						attemptedNewInsert = true
					} else if cur.ClaimFenced {
						replacedFenced = cur.Clone()
					}
					next, bErr := buildSeededGangRecord(cur, preparedSeed, preparedGenFloor, spec, gangCtrl.vipCIDR.String(), gctx, now)
					if bErr != nil {
						return nil, false, bErr
					}
					cur = next
					if preparedSeed != nil {
						pendingSnap, pendingBkt = preparedSnap, preparedBkt
					}
					hWarn = preparedWarn
					created = true
				}
				if sizeErr := validateRayGangAdmitSize(cur, spec); sizeErr != nil {
					return nil, false, sizeErr
				}
				changed := applyGangAdmissionRecordConfig(cur, gctx)
				if gang.RecordRayHeadService(cur, spec.ChildRootName, spec.ChildRootUID, spec.HeadServiceName) {
					changed = true
				}
				if len(probedCommits) > 0 {
					prevPhase, prevRev := cur.Phase, cur.Rev
					for _, cm := range probedCommits {
						if cc, cRes := applyDiscoveredGangCommit(cur, cm, suspendedRetention, now); cc {
							adoptedCommits = append(adoptedCommits, cm)
							changed = true
							if cRes.NeedsFanOut {
								adoptFanOut = true
							}
						}
					}
					if len(adoptedCommits) > 0 && (cur.Phase != prevPhase || cur.Rev != prevRev) {
						adoptFanOut = true
					}
				}
				if existing != nil && cur.Phase == gang.PhaseSuspended && cur.Gen == existing.Gen {
					end := min(spec.SlotOffset+spec.SlotCount, cur.Size)
					for i := spec.SlotOffset; i < end; i++ {
						if p, ok := liveStatus[i]; ok && p.Occupancy == gang.SlotDead &&
							gang.ReclaimDeadSuspendedRestored(cur, i, p.PodUID, "reclaimed dead restored Ray member at admission") {
							reclaimed = append(reclaimed, deadSuspendedMember{index: i, podUID: p.PodUID})
							changed = true
						}
					}
				}
				a, aErr := gang.AllocateRaySlot(cur, req, now)
				if aErr != nil {
					return nil, false, aErr
				}
				if metaErr := validateAllocatedSlot(cur, a.Slot); metaErr != nil {
					return nil, false, metaErr
				}
				alloc = a
				if !alloc.ReusedPass1 {
					gang.ReserveRaySlot(cur, alloc.Slot, spec.SlotGroup, alloc.CanonicalName, alloc.TargetGen, now)
					changed = true
				}
				if changed && !created {
					cur.Rev++
				}
				return cur, created || changed, nil
			})
			if errors.Is(mErr, errGangNeedsHydration) && attempt == 0 {
				if seedLeaseKey == "" {
					seedLeaseKey, mErr = gangCtrl.acquireGangSeedLease(ctx, spec.ID)
					if mErr != nil {
						return workload.Target{}, fmt.Errorf("allocate Ray gang slot: %w", mErr)
					}
				}
				var prep gangHydrationResult
				prep, mErr = c.prepareGangSeedOutsideLockResult(ctx, gctx, pod, true)
				if mErr != nil {
					var decErr *raySlotDeclineError
					if errors.As(mErr, &decErr) {
						return workload.Target{}, decErr
					}
					var conflictErr *gangConflictAdmissionError
					if errors.As(mErr, &conflictErr) {
						c.rollbackUnadoptedGangClaimOnConflict(ctx, spec, preparedSeed, preparedClaimFresh, seedLeaseKey)
						return workload.Target{}, conflictErr
					}
					return workload.Target{}, fmt.Errorf("allocate Ray gang slot: %w", mErr)
				}
				preparedSeed, preparedSnap, preparedBkt, preparedWarn, preparedGenFloor, preparedClaimFresh = prep.rec, prep.pendingSnapID, prep.pendingBucket, prep.warn, prep.genFloor, prep.claimedFresh
				havePrepared = true
				preparedForNew = true
				continue
			}
			break
		}
		if mErr != nil || rec == nil {
			var decErr *raySlotDeclineError
			if errors.As(mErr, &decErr) {
				return workload.Target{}, decErr
			}
			var conflictErr *gangConflictAdmissionError
			if errors.As(mErr, &conflictErr) {
				c.emitGangEvent(ctx, pod, spec, gang.ReasonConfigConflict, conflictErr.Error(), false)
				c.rollbackUnadoptedGangClaimOnConflict(ctx, spec, preparedSeed, preparedClaimFresh, seedLeaseKey)
				return workload.Target{}, conflictErr
			}
			c.handleGangAdmitCapacityError(ctx, pod, spec, preparedSeed, attemptedNewInsert, seedLeaseKey, mErr)
			return workload.Target{}, fmt.Errorf("allocate Ray gang slot: %w", mErr)
		}
		if didMutate && len(adoptedCommits) > 0 {
			for _, cm := range adoptedCommits {
				c.logGangCommitAdopted("admission", rec.ID, cm.index, cm.gen, cm.snapID)
			}
		}
		if didMutate {
			for _, dm := range reclaimed {
				c.logGangSuspendedRestoredReclaimed("admission", rec.ID, dm.index, existing.Gen, dm.podUID)
			}
		}
		if didMutate && replacedFenced != nil {
			c.enqueueGangFanOut(replacedFenced)
		}
		if didMutate && adoptFanOut {
			c.enqueueGangFanOut(rec)
		}
	}

	finalName := alloc.CanonicalName
	if !alloc.ReusedPass1 && !isDryRun {
		resolved, squatWarn, rErr := c.resolveRayCanonicalPodName(ctx, spec.Namespace, alloc.CanonicalName, spec.ChildRootUID, false)
		if rErr != nil {
			return workload.Target{}, rErr
		}
		if resolved != alloc.CanonicalName {
			finalName = resolved
			updated, _, uErr := c.mutateGangRecord(ctx, spec.ID, func(cur *gang.Record) (*gang.Record, bool, error) {
				if cur == nil || alloc.Slot < 0 || alloc.Slot >= cur.Size {
					return cur, false, nil
				}
				if cm := cur.Members[alloc.Slot]; cm != nil && cm.ReservedPodName != "" && cm.ReservedPodName != alloc.CanonicalName {
					return nil, false, fmt.Errorf("Ray slot %d reservation changed concurrently; retry admission", alloc.Slot)
				}
				gang.ReserveRaySlot(cur, alloc.Slot, spec.SlotGroup, finalName, alloc.TargetGen, now)
				cur.Rev++
				return cur, true, nil
			})
			if uErr != nil {
				return workload.Target{}, fmt.Errorf("update Ray slot %d reservation name: %w", alloc.Slot, uErr)
			}
			if updated != nil {
				rec = updated
			}
		}
		if squatWarn != "" {
			gctx.warnings = append(gctx.warnings, squatWarn)
			c.emitGangEvent(ctx, pod, spec, gang.ReasonRaySlotNameSquatted, squatWarn, false)
		}
	}

	vipAddr, vErr := gang.MemberVIP(gangCtrl.vipCIDR, alloc.Slot)
	if vErr != nil {
		return workload.Target{}, fmt.Errorf("compute Ray slot %d VIP: %w", alloc.Slot, vErr)
	}
	spec.Index = alloc.Slot
	gctx.vip = vipAddr.String()
	gctx.hibernautName, _ = gangMemberIdentity(spec, alloc.Slot)
	gctx.logicalKey = c.gangMemberLogicalKey(spec, alloc.Slot)
	gctx.raySlotAllocated = true
	gctx.rayAssignedName = finalName
	gctx.checkedDeadUID = alloc.CheckedDeadUID
	gctx.rec = rec
	if pendingSnap != "" {
		gctx.pendingSnapID = pendingSnap
		gctx.pendingBucket = pendingBkt
	}
	if hWarn != "" {
		gctx.warnings = append(gctx.warnings, hWarn)
	}

	pod.Name = finalName
	if pod.Annotations == nil {
		pod.Annotations = make(map[string]string, 2)
	}
	pod.Annotations[gang.AnnGangSlot] = workload.FormatRayGangSlotAnnotation(spec.RootKind, spec.RootName, spec.SlotGroup, alloc.Slot)
	explicitKey := gangMemberExplicitWorkloadKey(spec, alloc.Slot)
	return workload.BuildMultiNodeRayPodTarget(spec.Namespace, spec.RootKind, spec.RootName, spec.SlotGroup, alloc.Slot, explicitKey), nil
}

func (c *Controller) validateZeroWorkerRayHeadAdmission(ctx context.Context, pod *corev1.Pod, _ bool) (*gang.Spec, *gang.Decline, error) {
	if !c.multiNodeRayActive() || pod == nil || !workload.IsRayClusterMemberPod(pod) {
		return nil, nil, nil
	}
	if strings.TrimSpace(pod.Labels[workload.LabelRayNodeType]) != "head" {
		return nil, nil, nil
	}
	spec, dec, err := gang.ResolveZeroWorkerRayHead(ctx, controllerGangReader{c: c}, pod)
	if err != nil {
		if meta.IsNoMatchError(err) {
			return nil, nil, nil
		}
		return nil, nil, fmt.Errorf("failed to resolve 0-worker Ray head workload: %w", err)
	}
	if dec != nil || spec == nil {
		return nil, dec, nil
	}
	if startErr := gang.ValidateRayZeroWorkerHeadStartArgs(&pod.Spec.Containers[0]); startErr != nil {
		return nil, &gang.Decline{Reason: gang.ReasonConfigConflict, Message: startErr.Error()}, nil
	}
	return spec, nil, nil
}

func applyRayStartVIPRewrite(ctr *corev1.Container, anns map[string]string, vip string, isHead bool) error {
	if ctr == nil || strings.TrimSpace(vip) == "" {
		return nil
	}
	rayAddrTarget := ""
	if isHead {
		rayAddrTarget = vip
	}
	return applyRayStartRewrite(ctr, anns, rayAddrTarget, gang.FindRayStartArgIndex, func(cmd string) (string, error) {
		return gang.RewriteRayStartNodeIP(cmd, vip)
	})
}

func applyRayStartLoopbackHeadRewrite(ctr *corev1.Container, anns map[string]string) error {
	if ctr == nil {
		return nil
	}
	return applyRayStartRewrite(ctr, anns, gang.RayZeroWorkerLoopbackIP, gang.FindRayZeroWorkerHeadStartArgIndex, gang.RewriteRayStartLoopbackHead)
}

func isRewritableRayAddressHost(host, targetIP string) bool {
	switch host {
	case "127.0.0.1", "::1", "$MY_POD_IP", "$(MY_POD_IP)", "${MY_POD_IP}":
		return true
	default:
		return (targetIP != "" && host == targetIP) || strings.EqualFold(host, "localhost")
	}
}

// rewriteRayAddressEnv rewrites a literal RAY_ADDRESS whose host (from
// net.SplitHostPort or as a bare host) is 127.0.0.1, ::1 (or bare [::1]),
// localhost, a MY_POD_IP placeholder, or targetIP to targetIP while preserving
// any non-empty, slash-free port.
func rewriteRayAddressEnv(raw, targetIP string) (string, bool) {
	target := strings.TrimSpace(targetIP)
	trimmed := strings.TrimSpace(raw)
	if target == "" || trimmed == "" {
		return "", false
	}
	if host, port, err := net.SplitHostPort(trimmed); err == nil {
		if port == "" || strings.Contains(port, "/") || !isRewritableRayAddressHost(host, target) {
			return "", false
		}
		return net.JoinHostPort(target, port), true
	}
	if trimmed == "[::1]" || isRewritableRayAddressHost(trimmed, target) {
		return target, true
	}
	return "", false
}

func snapshotRayOrigCommand(ctr *corev1.Container, rayAddrTarget string) (orig rayOrigCommandSnapshot, genEnvIdx int, rayAddrIdxs []int, rewrittenRayAddrs []string) {
	orig = rayOrigCommandSnapshot{
		Command: append([]string(nil), ctr.Command...),
		Args:    append([]string(nil), ctr.Args...),
	}
	genEnvIdx = -1
	rayAddrOcc := 0
	for i := range ctr.Env {
		switch ctr.Env[i].Name {
		case gang.RayGenStartCmdEnvName:
			if genEnvIdx < 0 {
				orig.HadGenEnv = true
				orig.GenEnv = ctr.Env[i].Value
				genEnvIdx = i
			}
		case gang.RayAddressEnvName:
			if ctr.Env[i].ValueFrom == nil {
				curVal := ctr.Env[i].Value
				if rw, ok := rewriteRayAddressEnv(curVal, rayAddrTarget); ok && rw != curVal {
					orig.RayAddressRewrites = append(orig.RayAddressRewrites, rayAddressRewriteSnapshot{
						Index:     rayAddrOcc,
						Orig:      curVal,
						Rewritten: rw,
					})
					rayAddrIdxs = append(rayAddrIdxs, i)
					rewrittenRayAddrs = append(rewrittenRayAddrs, rw)
				}
			}
			rayAddrOcc++
		}
	}
	return orig, genEnvIdx, rayAddrIdxs, rewrittenRayAddrs
}

func applyRayStartRewrite(
	ctr *corev1.Container,
	anns map[string]string,
	rayAddrTarget string,
	findArg func(*corev1.Container) (int, error),
	rewrite func(string) (string, error),
) error {
	argIdx, err := findArg(ctr)
	if err != nil {
		return err
	}
	orig, genEnvIdx, rayAddrIdxs, rewrittenRayAddrs := snapshotRayOrigCommand(ctr, rayAddrTarget)
	if genEnvIdx >= 0 && ctr.Env[genEnvIdx].ValueFrom != nil {
		return fmt.Errorf("%s uses valueFrom", gang.RayGenStartCmdEnvName)
	}
	rewrittenArg, err := rewrite(ctr.Args[argIdx])
	if err != nil {
		return err
	}
	var rewrittenEnv string
	if genEnvIdx >= 0 && strings.TrimSpace(ctr.Env[genEnvIdx].Value) != "" {
		rewrittenEnv, err = rewrite(ctr.Env[genEnvIdx].Value)
		if err != nil {
			return fmt.Errorf("%s: %w", gang.RayGenStartCmdEnvName, err)
		}
	}
	argsCopy := append([]string(nil), ctr.Args...)
	argsCopy[argIdx] = rewrittenArg
	ctr.Args = argsCopy
	if genEnvIdx >= 0 && rewrittenEnv != "" {
		ctr.Env[genEnvIdx].Value = rewrittenEnv
	}
	for i, envIdx := range rayAddrIdxs {
		ctr.Env[envIdx].Value = rewrittenRayAddrs[i]
	}
	if anns != nil {
		if raw, mErr := json.Marshal(orig); mErr == nil {
			anns[gang.AnnGangRayOrig] = string(raw)
		}
	}
	return nil
}

func applyRayGhostLimitAnnotation(anns map[string]string, ghostLimitBytes int64) string {
	if anns == nil {
		return ""
	}
	var derived uint64
	if ghostLimitBytes > 0 {
		derived = uint64(ghostLimitBytes)
	}
	limit, clamped := gang.ClampRayGhostLimitBytes(derived)
	var warn string
	if clamped {
		warn = fmt.Sprintf("Ray derived CRIU ghost limit %d bytes exceeds uint32 cap (%d bytes); clamping to %d bytes", ghostLimitBytes, uint64(math.MaxUint32), uint64(math.MaxUint32))
	}
	anns[gang.AnnGangGhostLimit] = strconv.FormatUint(uint64(limit), 10)
	return warn
}

func durationCeilSecondsSaturating(d time.Duration) int64 {
	if d <= 0 {
		return 0
	}
	sec := int64(d / time.Second)
	if d%time.Second != 0 && sec < math.MaxInt32 {
		sec++
	}
	if sec > math.MaxInt32 {
		return math.MaxInt32
	}
	return sec
}

func rayWarmRestoreProbeWindowSec(gctx *gangAdmissionContext) int32 {
	if gctx == nil || gctx.spec == nil {
		return minRestoreStartupWindowSec
	}
	barrier := gctx.restoreBarrierTimeout
	if barrier <= 0 {
		barrier = gang.DefaultRestoreBarrierTimeout
	}
	const marginSec int64 = 60
	barrierSec := durationCeilSecondsSaturating(barrier)
	resumeSec := durationCeilSecondsSaturating(gang.ResumeTimeoutForSize(gctx.spec.Size))
	// Each term is bounded to math.MaxInt32, so int64 summation cannot overflow.
	need := 2*barrierSec + resumeSec + marginSec
	floor := max(int64(900), int64(minRestoreStartupWindowSec))
	if need < floor {
		need = floor
	}
	if need > math.MaxInt32 {
		return math.MaxInt32
	}
	return int32(need)
}

func (c *Controller) amendRayPatch(gctx *gangAdmissionContext, pod *corev1.Pod, restoreTarget string, ops []patchOp) []patchOp {
	if gctx == nil || gctx.spec == nil || !gctx.spec.IsRay() {
		return ops
	}
	if gctx.rayAssignedName != "" {
		nameOp := "replace"
		if !gctx.origHadName {
			nameOp = "add"
		}
		ops = append(ops, patchOp{Op: nameOp, Path: "/metadata/name", Value: gctx.rayAssignedName})
	}
	slotVal := strconv.Itoa(gctx.spec.Index)
	updatedLabels := false
	for i := range ops {
		if ops[i].Path == "/metadata/labels" {
			if lbls, ok := ops[i].Value.(map[string]string); ok {
				lbls[gang.LabelGangSlot] = slotVal
				updatedLabels = true
			}
			break
		}
	}
	if !updatedLabels {
		lbls := make(map[string]string, len(pod.Labels)+1)
		for k, v := range pod.Labels {
			lbls[k] = v
		}
		lbls[gang.LabelGangSlot] = slotVal
		lblOp := "replace"
		if pod.Labels == nil {
			lblOp = "add"
		}
		ops = append(ops, patchOp{Op: lblOp, Path: "/metadata/labels", Value: lbls})
	}
	if restoreTarget != "" {
		for i := range ops {
			if ops[i].Path == "/spec/initContainers" {
				if inits, ok := ops[i].Value.([]corev1.Container); ok {
					kept := make([]corev1.Container, 0, len(inits))
					for _, ic := range inits {
						if ic.Name == gang.RayWaitGCSInitContainerName {
							continue
						}
						kept = append(kept, ic)
					}
					ops[i].Value = kept
				}
				break
			}
		}
	}
	if g := c.currentGang(); gctx.rec != nil && len(gctx.rec.PreviousHeadServiceNames) > 0 && g != nil && g.vipCIDR.IsValid() {
		if headVIP, err := gang.MemberVIP(g.vipCIDR, 0); err == nil {
			headVIPStr := headVIP.String()
			var extraNames []string
			for _, prevSvc := range gctx.rec.PreviousHeadServiceNames {
				extraNames = append(extraNames, gang.PodServiceHostnames(prevSvc, gctx.spec.Namespace, gang.DefaultClusterDomain)...)
			}
			for i := range ops {
				if ops[i].Path == "/spec/hostAliases" {
					if aliases, ok := ops[i].Value.([]corev1.HostAlias); ok {
						for j := range aliases {
							if aliases[j].IP == headVIPStr {
								aliases[j].Hostnames = dedupTrimmedStrings(append(aliases[j].Hostnames, extraNames...)...)
								break
							}
						}
						ops[i].Value = aliases
					}
					break
				}
			}
		}
	}
	return ops
}

func (c *Controller) verifyIncomingRayPodOwnerChain(
	ctx context.Context,
	target workload.Target,
	pod *corev1.Pod,
	existingSM *unstructured.Unstructured,
) (types.UID, string, bool, error) {
	if !c.multiNodeRayConfigured() {
		return "", "Ray multi-node support is disabled", false, nil
	}
	rcRef, hasRC := workload.FindControllerOwnerRef(pod, workload.KindRayCluster)
	if !hasRC || !strings.HasPrefix(rcRef.APIVersion, "ray.io/") || strings.TrimSpace(rcRef.Name) == "" {
		return "", "Ray Pod is missing RayCluster controller OwnerReference", false, nil
	}
	reader := controllerGangReader{c: c}
	rc, err := reader.GetRayCluster(ctx, target.Namespace, rcRef.Name, rcRef.UID)
	if err != nil {
		if apierrors.IsNotFound(err) || meta.IsNoMatchError(err) {
			return "", fmt.Sprintf("RayCluster %s/%s not found for Pod controller OwnerReference %q", target.Namespace, rcRef.Name, rcRef.UID), true, nil
		}
		return "", "", false, err
	}
	if rc == nil || (rcRef.UID != "" && rc.GetUID() != "" && rc.GetUID() != rcRef.UID) {
		return "", fmt.Sprintf("Pod controller RayCluster %s/%s UID mismatch", target.Namespace, rcRef.Name), false, nil
	}
	var rootUID types.UID
	var layout *gang.RayClusterLayout
	if target.WorkloadKind == workload.KindRayJob {
		rjRef, hasRJ := gang.RayClusterOwningRayJobRef(rc)
		if !hasRJ || rjRef.Name != target.WorkloadName {
			return "", fmt.Sprintf("RayCluster %s/%s does not have controller OwnerReference to RayJob %q", target.Namespace, rc.GetName(), target.WorkloadName), false, nil
		}
		rj, rjErr := reader.GetRayJob(ctx, target.Namespace, rjRef.Name, rjRef.UID)
		if rjErr != nil {
			if apierrors.IsNotFound(rjErr) || meta.IsNoMatchError(rjErr) {
				return "", fmt.Sprintf("RayJob %s/%s not found for RayCluster %q", target.Namespace, rjRef.Name, rc.GetName()), true, nil
			}
			return "", "", false, rjErr
		}
		if rj == nil || (rjRef.UID != "" && rj.GetUID() != "" && rj.GetUID() != rjRef.UID) {
			return "", fmt.Sprintf("RayCluster %s/%s controller RayJob %q UID mismatch", target.Namespace, rc.GetName(), rjRef.Name), false, nil
		}
		rootUID = cmp.Or(rj.GetUID(), rjRef.UID)
		layout, _ = gang.InspectRayJob(rj, labelEnabled)
		if layout == nil {
			layout, _ = gang.InspectZeroWorkerRayJob(rj, labelEnabled)
		}
	} else {
		if rc.GetName() != target.WorkloadName {
			return "", fmt.Sprintf("Pod controller RayCluster %q does not match target %q", rc.GetName(), target.WorkloadName), false, nil
		}
		rootUID = cmp.Or(rc.GetUID(), rcRef.UID)
		layout, _ = gang.InspectRayCluster(rc, labelEnabled)
		if layout == nil {
			layout, _ = gang.InspectZeroWorkerRayCluster(rc, labelEnabled)
		}
	}
	var ownerSpec *corev1.PodSpec
	if layout != nil {
		podGroup := strings.TrimSpace(pod.Labels[workload.LabelRayGroup])
		for i := range layout.Groups {
			if layout.Groups[i].Name == podGroup {
				s := layout.Groups[i].TemplatePodSpec
				ownerSpec = &s
				break
			}
		}
	}
	sameExisting := existingSMBelongsToLiveOwner(existingSM, target.WorkloadKind, target.WorkloadName, rootUID)
	if mismatch := verifyPodMatchesTemplateAndCR(target, pod, ownerSpec, existingSM, sameExisting); mismatch != "" {
		return "", mismatch, false, nil
	}
	return rootUID, "", false, nil
}

func (c *Controller) resolveLiveRayWorkloadOwnerUID(ctx context.Context, target workload.Target) (types.UID, error) {
	if !c.multiNodeRayConfigured() {
		return "", nil
	}
	reader := controllerGangReader{c: c}
	var (
		obj *unstructured.Unstructured
		err error
	)
	if target.WorkloadKind == workload.KindRayJob {
		obj, err = reader.GetRayJob(ctx, target.Namespace, target.WorkloadName, "")
	} else {
		obj, err = reader.GetRayCluster(ctx, target.Namespace, target.WorkloadName, "")
	}
	if err != nil {
		if apierrors.IsNotFound(err) || meta.IsNoMatchError(err) {
			return "", nil
		}
		return "", err
	}
	if obj != nil && obj.GetDeletionTimestamp() == nil {
		return obj.GetUID(), nil
	}
	return "", nil
}

func (c *Controller) populateRayDesiredMigrationOwner(ctx context.Context, target workload.Target, pod *corev1.Pod) (string, types.UID, map[string]string, map[string]string, error) {
	if !c.multiNodeRayConfigured() {
		return "ray.io/v1", "", nil, nil, nil
	}
	reader := controllerGangReader{c: c}
	var wantRCUID types.UID
	var rcName string
	if pod != nil {
		if ref, ok := workload.FindControllerOwnerRef(pod, workload.KindRayCluster); ok {
			rcName = ref.Name
			wantRCUID = ref.UID
		}
	}
	if target.WorkloadKind == workload.KindRayJob {
		var wantRJUID types.UID
		if rcName != "" {
			if rc, rcErr := reader.GetRayCluster(ctx, target.Namespace, rcName, wantRCUID); rcErr == nil && rc != nil {
				if rjRef, ok := gang.RayClusterOwningRayJobRef(rc); ok && rjRef.Name == target.WorkloadName {
					wantRJUID = rjRef.UID
				}
			}
		}
		rj, err := reader.GetRayJob(ctx, target.Namespace, target.WorkloadName, wantRJUID)
		if err != nil {
			if apierrors.IsNotFound(err) || meta.IsNoMatchError(err) {
				return "ray.io/v1", "", nil, nil, nil
			}
			return "", "", nil, nil, fmt.Errorf("get parent RayJob %s/%s: %w", target.Namespace, target.WorkloadName, err)
		}
		if rj != nil {
			return cmp.Or(strings.TrimSpace(rj.GetAPIVersion()), "ray.io/v1"), rj.GetUID(), rj.GetLabels(), rj.GetAnnotations(), nil
		}
		return "ray.io/v1", "", nil, nil, nil
	}
	rc, err := reader.GetRayCluster(ctx, target.Namespace, target.WorkloadName, wantRCUID)
	if err != nil {
		if apierrors.IsNotFound(err) || meta.IsNoMatchError(err) {
			return "ray.io/v1", "", nil, nil, nil
		}
		return "", "", nil, nil, fmt.Errorf("get parent RayCluster %s/%s: %w", target.Namespace, target.WorkloadName, err)
	}
	if rc != nil {
		return cmp.Or(strings.TrimSpace(rc.GetAPIVersion()), "ray.io/v1"), rc.GetUID(), rc.GetLabels(), rc.GetAnnotations(), nil
	}
	return "ray.io/v1", "", nil, nil, nil
}

func (c *Controller) collectRayDesiredMigrations(
	ctx context.Context,
	desired map[string]desiredMigration,
	lookupEviction func(ns, kind, name string, uid types.UID, ownerRefs []metav1.OwnerReference, labels, anns map[string]string) kueueEvictionInfo,
) error {
	if !c.multiNodeRayConfigured() {
		return nil
	}
	addLayout := func(root *unstructured.Unstructured, rootKind string, layout *gang.RayClusterLayout, completed bool) {
		ns := root.GetNamespace()
		rootName := root.GetName()
		rootLabels := root.GetLabels()
		rootAnns := root.GetAnnotations()
		suspended := gang.IsRayRootSuspended(root)
		ownerRef := metav1.OwnerReference{
			APIVersion: "ray.io/v1",
			Kind:       workload.KindRayCluster,
			Name:       rootName,
			UID:        root.GetUID(),
			Controller: ptr.To(true),
		}
		headGrp := layout.Groups[0]
		headSynth := corev1.Pod{
			ObjectMeta: metav1.ObjectMeta{
				Namespace:       ns,
				Labels:          mergeStringMaps(mergeStringMaps(rootLabels, headGrp.TemplateLabels), map[string]string{workload.LabelRayNodeType: "head", workload.LabelRayGroup: workload.RayHeadGroupName}),
				Annotations:     mergeStringMaps(rootAnns, headGrp.TemplateAnns),
				OwnerReferences: []metav1.OwnerReference{ownerRef},
			},
			Spec: headGrp.TemplatePodSpec,
		}
		if !workload.PodRequestsGPUs(&headSynth) {
			if staticBypass, _ := workload.EvaluateZeroGPUStaticBypass(&headSynth, c.effectiveCPUAgentNodeSelector()); staticBypass {
				return
			}
		}
		for i := range layout.Groups {
			g := &layout.Groups[i]
			nt := "worker"
			if g.IsHead {
				nt = "head"
			}
			mergedLabels := mergeStringMaps(rootLabels, g.TemplateLabels)
			mergedAnns := mergeStringMaps(rootAnns, g.TemplateAnns)
			synth := corev1.Pod{
				ObjectMeta: metav1.ObjectMeta{
					Namespace:       ns,
					Labels:          mergeStringMaps(mergedLabels, map[string]string{workload.LabelRayNodeType: nt, workload.LabelRayGroup: g.Name}),
					Annotations:     mergedAnns,
					OwnerReferences: []metav1.OwnerReference{ownerRef},
				},
				Spec: g.TemplatePodSpec,
			}
			if podSpecUsesHostNamespaces(&synth.Spec) {
				return
			}
			if evReason, _ := c.detectRayTemplateSecurityBypass(&synth); evReason != "" {
				return
			}
			if layout.Size >= 2 {
				if trReason, _ := checkGangTransportAndVolumeGuards(&synth); trReason != "" {
					return
				}
			}
		}
		for i := range layout.Groups {
			g := &layout.Groups[i]
			mergedLabels := mergeStringMaps(rootLabels, g.TemplateLabels)
			mergedAnns := mergeStringMaps(rootAnns, g.TemplateAnns)
			if layout.Size >= 2 && !gang.IsMultiNodeOptedIn(mergedAnns) {
				mergedAnns = mergeStringMaps(mergedAnns, map[string]string{gang.AnnMultiNode: "true"})
			}
			fb := workload.NormalizeFallbackPolicy(mergedAnns[workload.AnnotationFallbackPolicy])
			explicitKey := workload.ExplicitWorkloadKey(mergedLabels, mergedAnns)
			prebuiltWL := extractPrebuiltWorkloadName(mergedLabels, mergedAnns)
			specFP := workload.ComputePodSpecFingerprint(rootKind, &g.TemplatePodSpec)
			evInfo := lookupEviction(ns, rootKind, rootName, root.GetUID(), root.GetOwnerReferences(), mergedLabels, mergedAnns)
			tLabels, tAnns := extractTrackingMetadata(mergedLabels, mergedAnns)
			tAnns = c.sanitizeTrackingAnnotations(tAnns)
			if g.Offset < 0 || g.Offset >= gang.MaxGangSize || g.Replicas <= 0 {
				continue
			}
			endSlot := g.Offset + min(g.Replicas, gang.MaxGangSize-g.Offset)
			for slot := g.Offset; slot < endSlot; slot++ {
				t := workload.BuildMultiNodeRayPodTarget(ns, rootKind, rootName, g.Name, slot, explicitKey)
				desired[ns+"/"+t.HibernautName] = desiredMigration{
					Namespace:            ns,
					Name:                 t.HibernautName,
					LogicalKey:           t.LogicalKey,
					WorkloadKind:         rootKind,
					WorkloadName:         rootName,
					OwnerAPIVer:          cmp.Or(strings.TrimSpace(root.GetAPIVersion()), "ray.io/v1"),
					OwnerKind:            rootKind,
					OwnerName:            rootName,
					OwnerUID:             root.GetUID(),
					FallbackPolicy:       fb,
					PrebuiltWorkloadName: prebuiltWL,
					ExplicitWorkloadKey:  explicitKey != "",
					SpecFingerprint:      specFP,
					CrossCluster:         hasCrossClusterMetadata(tLabels, tAnns),
					Labels:               tLabels,
					Annotations:          tAnns,
					Completed:            completed,
					CompletionMsg:        fmt.Sprintf("%s %s (%s/%d) completed successfully", rootKind, rootName, g.Name, slot),
					Suspended:            suspended || evInfo.evicted,
					KueueEvicted:         evInfo.evicted || (suspended && (tLabels[workload.LabelKueueQueueName] != "" || tLabels[workload.LabelKueuePrebuiltWorkload] != "")),
					EvictionReason:       evInfo.reason,
				}
			}
		}
	}

	if rcItems, err := c.listOptionalGVRReadOnly(ctx, rayClusterGVR); err != nil {
		return fmt.Errorf("list RayClusters: %w", err)
	} else {
		for _, rc := range rcItems {
			if rc == nil || rc.GetDeletionTimestamp() != nil {
				continue
			}
			layout, _ := gang.InspectRayCluster(rc, labelEnabled)
			if layout == nil {
				layout, _ = gang.InspectZeroWorkerRayCluster(rc, labelEnabled)
			}
			if layout != nil {
				addLayout(rc, workload.KindRayCluster, layout, false)
			}
		}
	}
	if rjItems, err := c.listOptionalGVRReadOnly(ctx, rayJobGVR); err != nil {
		return fmt.Errorf("list RayJobs: %w", err)
	} else {
		for _, rj := range rjItems {
			if rj == nil || rj.GetDeletionTimestamp() != nil {
				continue
			}
			layout, _ := gang.InspectRayJob(rj, labelEnabled)
			if layout == nil {
				layout, _ = gang.InspectZeroWorkerRayJob(rj, labelEnabled)
			}
			if layout != nil {
				addLayout(rj, workload.KindRayJob, layout, gang.IsRayJobSucceeded(rj))
			}
		}
	}
	return nil
}

func (c *Controller) detectRayTemplateSecurityBypass(pod *corev1.Pod) (string, string) {
	if isSlurm, detail := workload.IsSlurmPod(pod); isSlurm {
		return events.ReasonSlurmUnsupported, detail
	}
	if isBypass, reason := workload.PodRequiresSecurityBypassAllowingRayTmp(pod); isBypass {
		return events.ReasonPrivilegedUnsupported, reason
	}
	if isReserved, reason := workload.PodHasReservedHibernautMountOrVolumeAllowingRayTmp(pod); isReserved {
		return events.ReasonPrivilegedUnsupported, reason
	}
	if workload.PodRequestsTPUs(pod) {
		return workload.EventReasonTPUUnsupported, "TPU unsupported"
	}
	if usesRDMA, detail := workload.PodUsesRDMA(pod); usesRDMA {
		return workload.EventReasonRDMAUnsupported, detail
	}
	if unsup, reason := workload.PodHasUnsupportedRuntimeClass(pod, c.allowedRuntimeClasses); unsup {
		return workload.EventReasonRuntimeClassUnsupported, reason
	}
	return "", ""
}

func (c *Controller) isRayMigrationOwnerAlive(ctx context.Context, kind, ns, wlName, smName string, sm *unstructured.Unstructured) (bool, error) {
	if !c.multiNodeRayConfigured() || c.dynClient == nil || wlName == "" {
		return false, nil
	}
	gvr := rayClusterGVR
	if kind == workload.KindRayJob {
		gvr = rayJobGVR
	}
	obj, err := c.dynClient.Resource(gvr).Namespace(ns).Get(ctx, wlName, metav1.GetOptions{})
	if err != nil {
		if apierrors.IsNotFound(err) || meta.IsNoMatchError(err) {
			return false, nil
		}
		return true, err
	}
	if obj == nil || obj.GetDeletionTimestamp() != nil {
		return false, nil
	}
	for _, ref := range sm.GetOwnerReferences() {
		if ref.Kind == kind && ref.Name == wlName && ref.UID != "" && ref.UID != obj.GetUID() {
			return false, nil
		}
	}
	var layout *gang.RayClusterLayout
	if kind == workload.KindRayJob {
		if gang.IsRayJobSucceeded(obj) {
			return false, nil
		}
		layout, _ = gang.InspectRayJob(obj, labelEnabled)
		if layout == nil {
			layout, _ = gang.InspectZeroWorkerRayJob(obj, labelEnabled)
		}
	} else {
		layout, _ = gang.InspectRayCluster(obj, labelEnabled)
		if layout == nil {
			layout, _ = gang.InspectZeroWorkerRayCluster(obj, labelEnabled)
		}
	}
	if layout == nil {
		return false, nil
	}
	idFn := gang.RayMemberIdentityFunc(kind, wlName, layout.Groups)
	limit := min(layout.Size, gang.MaxGangSize)
	for i := 0; i < limit; i++ {
		if name, _ := idFn(i); name == smName {
			return true, nil
		}
	}
	return false, nil
}

// resolveDetachedRayPodSpec recovers a terminating RayJob Pod's gang.Spec after KubeRay deletes
// the ephemeral child RayCluster (for example during RayJob.spec.suspend=true) while the owning
// RayJob itself remains live and UID-matched.
func (c *Controller) resolveDetachedRayPodSpec(
	ctx context.Context,
	livePod *corev1.Pod,
	verifiedNode, expectedPodUID string,
	ref gang.ActionRef,
) (*gang.Spec, bool, error) {
	if !c.multiNodeRayActive() || !workload.IsRayClusterMemberPod(livePod) {
		return nil, false, nil
	}
	rec, err := c.getGangRecord(ctx, types.UID(ref.ID))
	if err != nil {
		return nil, false, err
	}
	if rec == nil || (rec.RootKind != workload.KindRayJob && rec.RootKind != workload.KindRayCluster) || rec.Namespace != livePod.Namespace || rec.RootUID == "" {
		return nil, false, nil
	}
	if livePod.DeletionTimestamp == nil {
		switch rec.Phase {
		case gang.PhaseQuiescing, gang.PhaseCutting, gang.PhaseEscalating, gang.PhaseHoldM1:
		default:
			return nil, false, nil
		}
	}
	if ref.Index < 0 || ref.Index >= rec.Size {
		return nil, false, nil
	}
	m := rec.Members[ref.Index]
	if m == nil || m.PodUID != expectedPodUID || m.PodName != livePod.Name || (m.NodeName != "" && m.NodeName != verifiedNode) {
		return nil, false, nil
	}
	rcRef, ok := workload.FindControllerOwnerRef(livePod, workload.KindRayCluster)
	if !ok || rcRef.UID == "" || !matchesRayRecordChildCluster(rec, strings.TrimSpace(livePod.Labels[workload.LabelRayCluster]), rcRef.UID) {
		return nil, false, nil
	}
	reader := controllerGangReader{c: c}
	if rec.RootKind == workload.KindRayCluster {
		rcName := cmp.Or(rec.ChildRootName, rec.RootName)
		wantUID := types.UID(cmp.Or(rec.ChildRootUID, rec.RootUID))
		rc, rcErr := reader.GetRayCluster(ctx, livePod.Namespace, rcName, wantUID)
		if rcErr != nil {
			if apierrors.IsNotFound(rcErr) || meta.IsNoMatchError(rcErr) {
				return nil, true, nil
			}
			return nil, false, rcErr
		}
		if rc == nil || rc.GetDeletionTimestamp() != nil || (wantUID != "" && rc.GetUID() != wantUID) {
			return nil, true, nil
		}
		return nil, false, nil
	}
	rj, rjErr := reader.GetRayJob(ctx, livePod.Namespace, rec.RootName, types.UID(rec.RootUID))
	if rjErr != nil {
		if apierrors.IsNotFound(rjErr) || meta.IsNoMatchError(rjErr) {
			return nil, true, nil
		}
		return nil, false, rjErr
	}
	if rj == nil || rj.GetDeletionTimestamp() != nil || string(rj.GetUID()) != rec.RootUID {
		return nil, true, nil
	}
	spec := specFromRecord(rec)
	spec.Index = ref.Index
	spec.RootAnnotations = rj.GetAnnotations()
	spec.RootLabels = rj.GetLabels()
	if layout, _ := gang.InspectRayJob(rj, labelEnabled); layout != nil {
		spec.MemberIdentity = gang.RayMemberIdentityFunc(rec.RootKind, rec.RootName, layout.Groups)
	}
	return spec, false, nil
}
