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

package gang

import (
	"cmp"
	"context"
	"fmt"
	"math"
	"slices"
	"strconv"
	"strings"

	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/runtime"

	"github.com/gke-labs/hibernaut/pkg/workload"
)

const (
	rayAPIGroupPrefix          = "ray.io/"
	rayAnnFTEnabled            = "ray.io/ft-enabled"
	rayAnnOverwriteCmd         = "ray.io/overwrite-container-cmd"
	rayHeadContainerName       = "ray-head"
	rayWorkerContainerName     = "ray-worker"
	rayGenStartCmdEnv          = "KUBERAY_GEN_RAY_START_CMD"
	rayAddressEnv              = "RAY_ADDRESS"
	rayRedisAddressEnv         = "RAY_REDIS_ADDRESS"
	rayWaitGCSInitName         = "wait-gcs-ready"
	rayDefaultDashboardHost    = "0.0.0.0"
	raySubmissionHTTPMode      = "HTTPMode"
	raySubmissionK8sJobMode    = "K8sJobMode"
	rayDefaultEnabledLabel     = "hibernaut.gke.io/enabled"
	rayKueueManagedByPrefix    = "kueue.x-k8s.io/"
	rayNodeIPFlagName          = "--node-ip-address"
	rayNodeIPFlagPrefix        = "--node-ip-address="
	rayDashboardHostFlagName   = "--dashboard-host"
	rayDashboardHostFlagPrefix = "--dashboard-host="
	rayObjectStoreMemParam     = "object-store-memory"
	rayDashboardHostParam      = "dashboard-host"
	rayNodeIPParam             = "node-ip-address"
	rayDefaultHeadSvcSuffix    = "-head-svc"
	rayDefaultContainerIndex   = 0
)

// RayWaitGCSInitContainerName is the KubeRay-injected worker init container stripped on restore.
const RayWaitGCSInitContainerName = rayWaitGCSInitName

// RayGenStartCmdEnvName is KubeRay's generated ray start command env var.
const RayGenStartCmdEnvName = rayGenStartCmdEnv

// RayAddressEnvName is the Ray cluster address env var injected by KubeRay on Ray Pods.
const RayAddressEnvName = rayAddressEnv

const (
	// RayZeroWorkerLoopbackIP is the loopback address bound on non-gang 0-worker KubeRay heads.
	// Ray's resolve_ip_for_localhost replaces 127.0.0.1, ::1, and localhost with the
	// ephemeral Pod IP, so 127.0.0.2 keeps Ray sockets on loopback across restore.
	RayZeroWorkerLoopbackIP = "127.0.0.2"
	// RayDefaultDashboardHost is the dashboard bind address required for KubeRay head probes and API access.
	RayDefaultDashboardHost = rayDefaultDashboardHost
	// MinRayGhostLimitBytes is the 512 MiB floor for Ray CRIU ghost-file limits.
	MinRayGhostLimitBytes uint64 = 512 << 20
	// RayGhostLimitHeadroomBytes is the 64 MiB headroom added to
	// rayStartParams["object-store-memory"] to cover Ray Plasma's unlinked
	// /dev/shm store file metadata and alignment overhead (at least 8 bytes).
	RayGhostLimitHeadroomBytes uint64 = 64 << 20
	// MaxRayGhostLimitBytes is the uint32 ceiling accepted by CRIU's ghost_limit RPC field.
	MaxRayGhostLimitBytes uint64 = math.MaxUint32
)

// RayClusterHasZeroWorkers reports whether rc declares no worker replicas across
// all spec.workerGroupSpecs entries (empty list, or every entry explicitly sets
// replicas == 0 with no positive minReplicas or maxReplicas).
func RayClusterHasZeroWorkers(rc *unstructured.Unstructured) bool {
	if rc == nil {
		return false
	}
	rcSpec, found, err := unstructured.NestedMap(rc.Object, "spec")
	if err != nil {
		return false
	}
	if !found {
		return true
	}
	return RayClusterSpecHasZeroWorkers(rcSpec)
}

// RayClusterSpecHasZeroWorkers reports whether rcSpec declares no worker replicas
// across all workerGroupSpecs entries (empty list, or every entry explicitly sets
// replicas == 0 with no positive minReplicas or maxReplicas).
func RayClusterSpecHasZeroWorkers(rcSpec map[string]interface{}) bool {
	rawWorkers, found, err := unstructured.NestedSlice(rcSpec, "workerGroupSpecs")
	if err != nil {
		return false
	}
	if !found || len(rawWorkers) == 0 {
		return true
	}
	for _, item := range rawWorkers {
		wg, ok := item.(map[string]interface{})
		if !ok {
			return false
		}
		reps, hasReps, rErr := unstructured.NestedInt64(wg, "replicas")
		if rErr != nil || !hasReps || reps != 0 {
			return false
		}
		if minReps, hasMin, mErr := unstructured.NestedInt64(wg, "minReplicas"); mErr != nil || (hasMin && minReps > 0) {
			return false
		}
		if maxReps, hasMax, mErr := unstructured.NestedInt64(wg, "maxReplicas"); mErr != nil || (hasMax && maxReps > 0) {
			return false
		}
	}
	return true
}

// RayClusterLayout captures the parsed, validated topology of a RayCluster spec.
type RayClusterLayout struct {
	Groups          []RayGroupSlot
	Size            int
	HeadServiceName string
	SpecFingerprint string
	Warnings        []string
	OptedIn         bool
	AllEnabled      bool
}

// RayClusterResolver resolves KubeRay RayCluster and RayJob head/worker Pods into a single
// whole-cluster M2 full-gang Spec. Registered strictly when multiNode.ray.enabled is true.
type RayClusterResolver struct{}

// RayJobResolver exposes KindRayJob lookup via Registry.ByKind while delegating Pod matching
// to RayClusterResolver (all Ray workload Pods carry ray.io/node-type and a RayCluster owner).
type RayJobResolver struct{}

// Kind returns KindRayCluster.
func (RayClusterResolver) Kind() string { return workload.KindRayCluster }

// Kind returns KindRayJob.
func (RayJobResolver) Kind() string { return workload.KindRayJob }

// Match reports whether pod is a KubeRay head or worker Pod owned by a RayCluster.
func (RayClusterResolver) Match(pod *corev1.Pod) bool {
	return workload.IsRayClusterMemberPod(pod)
}

// Match always returns false because RayClusterResolver matches and promotes RayJob-owned Pods.
func (RayJobResolver) Match(*corev1.Pod) bool { return false }

// Resolve is unused on RayJobResolver; RayClusterResolver resolves both roots.
func (RayJobResolver) Resolve(context.Context, Reader, *corev1.Pod) (*Spec, *Decline, error) {
	return nil, nil, nil
}

// Resolve verifies the UID-checked chain Pod -> RayCluster -> optional RayJob (ignoring
// ray.io/originated-from-*), validates opt-in and multi-node gang constraints, and produces a Spec.
// For worker Pods on CREATE without a stamped slot, Spec.Index is -1 and the caller allocates
// the concrete slot via AllocateRaySlot inside mutateGangRecord CAS.
func (RayClusterResolver) Resolve(ctx context.Context, r Reader, pod *corev1.Pod) (*Spec, *Decline, error) {
	if r == nil || !workload.IsRayClusterMemberPod(pod) {
		return nil, nil, nil
	}
	ns := strings.TrimSpace(pod.Namespace)
	nodeType := strings.TrimSpace(pod.Labels[workload.LabelRayNodeType])
	podCluster := strings.TrimSpace(pod.Labels[workload.LabelRayCluster])
	podGroup := strings.TrimSpace(pod.Labels[workload.LabelRayGroup])

	rcRef, hasRC := workload.FindControllerOwnerRef(pod, workload.KindRayCluster)
	if !hasRC || !strings.HasPrefix(rcRef.APIVersion, rayAPIGroupPrefix) || strings.TrimSpace(rcRef.Name) == "" {
		return nil, nil, nil
	}
	rc, err := r.GetRayCluster(ctx, ns, rcRef.Name, rcRef.UID)
	if err != nil {
		return nil, nil, err
	}
	if rc == nil || (rcRef.UID != "" && rc.GetUID() != "" && rc.GetUID() != rcRef.UID) {
		return nil, &Decline{Reason: ReasonConfigConflict, Message: fmt.Sprintf("Pod controller RayCluster %s/%s UID does not match live RayCluster", ns, rcRef.Name)}, nil
	}

	var rj *unstructured.Unstructured
	if hasRayServiceOwner(rc) {
		opted := isRayObjectOptedIn(pod.Annotations, rc, nil)
		if opted {
			return nil, &Decline{Reason: ReasonConfigConflict, Message: fmt.Sprintf("RayCluster %s/%s is owned by a RayService, which is unsupported in multi-node gang mode", ns, rc.GetName())}, nil
		}
		return nil, nil, nil
	}
	if rjRef, hasRJ := findControllerOwnerRef(rc, workload.KindRayJob, rayAPIGroupPrefix); hasRJ {
		if strings.TrimSpace(rjRef.Name) == "" || rjRef.UID == "" {
			return nil, &Decline{Reason: ReasonConfigConflict, Message: fmt.Sprintf("RayCluster %s/%s has incomplete RayJob controller OwnerReference", ns, rc.GetName())}, nil
		}
		fetchedRJ, rjErr := r.GetRayJob(ctx, ns, rjRef.Name, rjRef.UID)
		if rjErr != nil {
			return nil, nil, rjErr
		}
		if fetchedRJ == nil || (fetchedRJ.GetUID() != "" && fetchedRJ.GetUID() != rjRef.UID) {
			return nil, &Decline{Reason: ReasonConfigConflict, Message: fmt.Sprintf("RayCluster %s/%s controller RayJob %q UID does not match live RayJob", ns, rc.GetName(), rjRef.Name)}, nil
		}
		rj = fetchedRJ
	}

	var rjAnns, rjLabels map[string]string
	rootKind := workload.KindRayCluster
	rootName := rc.GetName()
	rootUID := rc.GetUID()
	if rj != nil {
		rootKind = workload.KindRayJob
		rootName = rj.GetName()
		rootUID = rj.GetUID()
		rjAnns = rj.GetAnnotations()
		rjLabels = rj.GetLabels()
	}

	explicitOptIn := isRayObjectOptedIn(pod.Annotations, rc, rj)
	if !explicitOptIn {
		return nil, nil, nil
	}
	if isMultiNodeExplicitlyDisabled(pod.Annotations, rc.GetAnnotations(), rjAnns) {
		return nil, nil, nil
	}
	if podCluster == "" || podCluster != rc.GetName() {
		return nil, &Decline{Reason: ReasonConfigConflict, Message: fmt.Sprintf("Pod label %s=%q does not match verified owner RayCluster %q", workload.LabelRayCluster, podCluster, rc.GetName())}, nil
	}
	if rj != nil {
		if dec := validateRayJobSpec(rj); dec != nil {
			return nil, dec, nil
		}
	}

	rcSpec, _, _ := unstructured.NestedMap(rc.Object, "spec")
	if rj != nil {
		if rjRCSpec, found, _ := unstructured.NestedMap(rj.Object, "spec", "rayClusterSpec"); found && len(rjRCSpec) > 0 && len(rcSpec) == 0 {
			rcSpec = rjRCSpec
		}
	}
	if nodeType == "head" && RayClusterSpecHasZeroWorkers(rcSpec) {
		// 0-worker KubeRay heads are handled as non-gang size=1 workloads via
		// ResolveZeroWorkerRayHead rather than singleton gangs.
		return nil, nil, nil
	}
	layout, dec := InspectRayClusterSpec(rcSpec, rc.GetName(), rc.GetAnnotations(), rjAnns, rayDefaultEnabledLabel, true)
	if dec != nil {
		return nil, dec, nil
	}
	if layout == nil {
		return nil, &Decline{
			Reason:  ReasonConfigConflict,
			Message: fmt.Sprintf("RayCluster %q headGroupSpec template sets %s=false while multi-node gang mode is requested", rc.GetName(), AnnMultiNode),
		}, nil
	}
	if strings.EqualFold(strings.TrimSpace(pod.Annotations[rayAnnFTEnabled]), "true") {
		return nil, &Decline{Reason: ReasonConfigConflict, Message: fmt.Sprintf("Pod sets %s=true; Ray GCS fault tolerance is unsupported in multi-node gang mode", rayAnnFTEnabled)}, nil
	}
	if strings.EqualFold(strings.TrimSpace(pod.Annotations[rayAnnOverwriteCmd]), "true") {
		return nil, &Decline{Reason: ReasonConfigConflict, Message: fmt.Sprintf("Pod sets %s=true, which is unsupported in multi-node gang mode", rayAnnOverwriteCmd)}, nil
	}
	if podSpecHasRayRedisAddress(&pod.Spec) {
		return nil, &Decline{Reason: ReasonConfigConflict, Message: fmt.Sprintf("Pod sets %s; external Redis is unsupported in multi-node gang mode", rayRedisAddressEnv)}, nil
	}

	var matchedGroup *RayGroupSlot
	if nodeType == "head" {
		if podGroup != workload.RayHeadGroupName {
			return nil, &Decline{Reason: ReasonConfigConflict, Message: fmt.Sprintf("Ray head Pod label %s=%q must be %q", workload.LabelRayGroup, podGroup, workload.RayHeadGroupName)}, nil
		}
		matchedGroup = &layout.Groups[0]
		if len(pod.Spec.Containers) == 0 || strings.TrimSpace(pod.Spec.Containers[0].Name) != rayHeadContainerName {
			return nil, &Decline{Reason: ReasonConfigConflict, Message: fmt.Sprintf("Ray head Pod containers[0] must be named %q", rayHeadContainerName)}, nil
		}
	} else {
		if podGroup == "" || podGroup == workload.RayHeadGroupName {
			return nil, &Decline{Reason: ReasonConfigConflict, Message: fmt.Sprintf("Ray worker Pod label %s=%q does not name a valid worker group", workload.LabelRayGroup, podGroup)}, nil
		}
		for i := 1; i < len(layout.Groups); i++ {
			if layout.Groups[i].Name == podGroup {
				matchedGroup = &layout.Groups[i]
				break
			}
		}
		if matchedGroup == nil {
			return nil, &Decline{Reason: ReasonConfigConflict, Message: fmt.Sprintf("Ray worker Pod label %s=%q does not match any workerGroupSpec on RayCluster %q", workload.LabelRayGroup, podGroup, rc.GetName())}, nil
		}
		if len(pod.Spec.Containers) == 0 || strings.TrimSpace(pod.Spec.Containers[0].Name) != rayWorkerContainerName {
			return nil, &Decline{Reason: ReasonConfigConflict, Message: fmt.Sprintf("Ray worker Pod containers[0] must be named %q", rayWorkerContainerName)}, nil
		}
	}

	if rj != nil {
		// Use RayJob's stable rayClusterSpec fingerprint when available so recreated child
		// RayClusters with different names hash identically across suspend/resume.
		if rjRCSpec, found, _ := unstructured.NestedMap(rj.Object, "spec", "rayClusterSpec"); found && len(rjRCSpec) > 0 {
			if rjLayout, rjDec := InspectRayClusterSpec(rjRCSpec, rc.GetName(), rc.GetAnnotations(), rjAnns, rayDefaultEnabledLabel, true); rjDec == nil && rjLayout != nil && rjLayout.SpecFingerprint != "" {
				layout.SpecFingerprint = rjLayout.SpecFingerprint
			}
		}
	}

	rootAnns := mergeAnnotations(rc.GetAnnotations(), rjAnns)
	rootLabels := mergeStringMapsRay(rc.GetLabels(), rjLabels)
	defaultWKey := fmt.Sprintf("%s/%s/%s", ns, strings.ToLower(rootKind), rootName)
	wkey, wkErr := resolveGangWKey(ns, defaultWKey, matchedGroup.TemplateAnns, rootAnns)
	if wkErr != nil {
		return nil, &Decline{Reason: ReasonConfigConflict, Message: wkErr.Error()}, nil
	}

	slotIdx := -1
	if nodeType == "head" {
		slotIdx = 0
	} else if pod.Annotations != nil && (pod.UID != "" || pod.Annotations["hibernaut.gke.io/injected"] == "true") {
		if sk, sn, sg, si, ok := workload.ParseRayGangSlotAnnotation(pod.Annotations[AnnGangSlot]); ok &&
			sk == rootKind && sn == rootName && sg == matchedGroup.Name &&
			si >= matchedGroup.Offset && si-matchedGroup.Offset < matchedGroup.Replicas {
			lblRaw := strings.TrimSpace(pod.Labels[LabelGangSlot])
			if lblRaw == "" || lblRaw == strconv.Itoa(si) {
				slotIdx = si
			}
		}
	}

	slotHint := -1
	if nodeType == "worker" {
		if rawHint := strings.TrimSpace(pod.Labels[workload.LabelRayWorkerReplicaIndex]); rawHint != "" {
			if h, hErr := strconv.Atoi(rawHint); hErr == nil && h >= 0 && h < matchedGroup.Replicas {
				slotHint = matchedGroup.Offset + h
			}
		}
	}

	headGrp := layout.Groups[0]
	headPod := &corev1.Pod{}
	headPod.Namespace = ns
	headPod.Labels = mergeStringMapsRay(rootLabels, headGrp.TemplateLabels)
	headPod.Annotations = mergeAnnotations(rootAnns, headGrp.TemplateAnns)
	headPod.Spec = *headGrp.TemplatePodSpec.DeepCopy()

	headSvc := layout.HeadServiceName
	groupsCopy := slices.Clone(layout.Groups)
	spec := &Spec{
		ID:                  rootUID,
		RootUID:             rootUID,
		ChildRootName:       rc.GetName(),
		ChildRootUID:        rc.GetUID(),
		WKey:                wkey,
		Namespace:           ns,
		RootKind:            rootKind,
		RootName:            rootName,
		RootAnnotations:     rootAnns,
		TemplateAnnotations: mergeAnnotations(nil, matchedGroup.TemplateAnns),
		RootLabels:          rootLabels,
		TemplateLabels:      mergeStringMapsRay(nil, matchedGroup.TemplateLabels),
		Size:                layout.Size,
		Index:               slotIdx,
		SpecFingerprint:     layout.SpecFingerprint,
		SurvivorHold:        false,
		AllowSilentGPU:      true,
		DeferredResume:      true,
		HeadServiceName:     headSvc,
		HeadTemplatePod:     headPod,
		RayGroups:           groupsCopy,
		SlotGroup:           matchedGroup.Name,
		SlotOffset:          matchedGroup.Offset,
		SlotCount:           matchedGroup.Replicas,
		SlotHint:            slotHint,
		GhostLimitBytes:     DeriveRayGhostLimitBytes(pod, &matchedGroup.TemplatePodSpec, matchedGroup.RayStartParams),
		Warnings:            append([]string(nil), layout.Warnings...),
		Hostnames: func(i int) []string {
			if i != 0 {
				return nil
			}
			return PodServiceHostnames(headSvc, ns, DefaultClusterDomain)
		},
		MemberIdentity:         RayMemberIdentityFunc(rootKind, rootName, groupsCopy),
		MemberTemplateMetadata: rayMemberTemplateMetadataFunc(groupsCopy),
	}
	return spec, nil, nil
}

// RootState inspects the live RayCluster root.
func (RayClusterResolver) RootState(ctx context.Context, r Reader, s *Spec) (RootState, error) {
	if r == nil || s == nil {
		return RootState{}, nil
	}
	rc, err := r.GetRayCluster(ctx, s.Namespace, s.RootName, s.EffectiveRootUID())
	if err != nil {
		if apierrors.IsNotFound(err) || meta.IsNoMatchError(err) {
			return RootState{Exists: false, Deleted: true}, nil
		}
		return RootState{}, err
	}
	if rc == nil || (s.EffectiveRootUID() != "" && rc.GetUID() != "" && rc.GetUID() != s.EffectiveRootUID()) {
		return RootState{Exists: false, Deleted: true}, nil
	}
	susp, _, _ := unstructured.NestedBool(rc.Object, "spec", "suspend")
	return RootState{
		Exists:    true,
		Suspended: susp,
		Deleted:   rc.GetDeletionTimestamp() != nil,
		Completed: false,
		Failed:    false,
	}, nil
}

// RootState inspects the live RayJob root.
func (RayJobResolver) RootState(ctx context.Context, r Reader, s *Spec) (RootState, error) {
	if r == nil || s == nil {
		return RootState{}, nil
	}
	rj, err := r.GetRayJob(ctx, s.Namespace, s.RootName, s.EffectiveRootUID())
	if err != nil {
		if apierrors.IsNotFound(err) || meta.IsNoMatchError(err) {
			return RootState{Exists: false, Deleted: true}, nil
		}
		return RootState{}, err
	}
	if rj == nil || (s.EffectiveRootUID() != "" && rj.GetUID() != "" && rj.GetUID() != s.EffectiveRootUID()) {
		return RootState{Exists: false, Deleted: true}, nil
	}
	susp, _, _ := unstructured.NestedBool(rj.Object, "spec", "suspend")
	return RootState{
		Exists:    true,
		Suspended: susp,
		Deleted:   rj.GetDeletionTimestamp() != nil,
		Completed: IsRayJobSucceeded(rj),
		Failed:    IsRayJobFailed(rj),
	}, nil
}

// RayMemberIdentityFunc returns the deterministic MemberIdentity callback for a Ray layout.
func RayMemberIdentityFunc(rootKind, rootName string, groups []RayGroupSlot) func(int) (string, string) {
	return func(i int) (string, string) {
		for _, g := range groups {
			if i >= g.Offset && i-g.Offset < g.Replicas {
				grp := strings.ToLower(strings.TrimSpace(g.Name))
				if grp == "" {
					grp = workload.RayHeadGroupName
				}
				return workload.ReplicaMigrationName(rootKind, rootName, grp, i, 0), fmt.Sprintf("%s-%d", grp, i)
			}
		}
		return "", ""
	}
}

func rayMemberTemplateMetadataFunc(groups []RayGroupSlot) func(int) (map[string]string, map[string]string) {
	return func(i int) (map[string]string, map[string]string) {
		for idx := range groups {
			g := &groups[idx]
			if i >= g.Offset && i-g.Offset < g.Replicas {
				return g.TemplateLabels, g.TemplateAnns
			}
		}
		return nil, nil
	}
}

// InspectRayCluster validates a RayCluster object (ignoring RayCluster objects owned by a RayJob).
func InspectRayCluster(rc *unstructured.Unstructured, enabledLabel string) (*RayClusterLayout, *Decline) {
	if rc == nil || hasRayServiceOwner(rc) {
		return nil, nil
	}
	if _, hasRJ := findControllerOwnerRef(rc, workload.KindRayJob, rayAPIGroupPrefix); hasRJ {
		return nil, nil
	}
	opted := isRayObjectOptedIn(nil, rc, nil)
	if !opted || isMultiNodeExplicitlyDisabled(rc.GetAnnotations()) {
		return nil, nil
	}
	rcSpec, _, _ := unstructured.NestedMap(rc.Object, "spec")
	return InspectRayClusterSpec(rcSpec, rc.GetName(), rc.GetAnnotations(), nil, enabledLabel, true)
}

// InspectRayJob validates a RayJob object and its embedded spec.rayClusterSpec.
func InspectRayJob(rj *unstructured.Unstructured, enabledLabel string) (*RayClusterLayout, *Decline) {
	if rj == nil {
		return nil, nil
	}
	opted := isRayObjectOptedIn(nil, nil, rj)
	if !opted || isMultiNodeExplicitlyDisabled(rj.GetAnnotations()) {
		return nil, nil
	}
	if dec := validateRayJobSpec(rj); dec != nil {
		return nil, dec
	}
	rcSpec, found, _ := unstructured.NestedMap(rj.Object, "spec", "rayClusterSpec")
	if !found || len(rcSpec) == 0 {
		return nil, &Decline{Reason: ReasonConfigConflict, Message: fmt.Sprintf("RayJob %s/%s is missing spec.rayClusterSpec", rj.GetNamespace(), rj.GetName())}
	}
	return InspectRayClusterSpec(rcSpec, rj.GetName(), nil, rj.GetAnnotations(), enabledLabel, true)
}

// InspectZeroWorkerRayCluster validates a standalone 0-worker RayCluster as a
// non-gang size=1 head workload (ignoring RayClusters owned by RayJob or RayService).
func InspectZeroWorkerRayCluster(rc *unstructured.Unstructured, enabledLabel string) (*RayClusterLayout, *Decline) {
	if rc == nil || hasRayServiceOwner(rc) {
		return nil, nil
	}
	if _, hasRJ := findControllerOwnerRef(rc, workload.KindRayJob, rayAPIGroupPrefix); hasRJ {
		return nil, nil
	}
	if enabledLabel == "" {
		enabledLabel = rayDefaultEnabledLabel
	}
	rcSpec, _, _ := unstructured.NestedMap(rc.Object, "spec")
	if !RayClusterSpecHasZeroWorkers(rcSpec) {
		return nil, nil
	}
	if hLbls, _, _ := unstructured.NestedStringMap(rcSpec, "headGroupSpec", "template", "metadata", "labels"); hLbls[enabledLabel] != "true" {
		return nil, nil
	}
	return InspectZeroWorkerRayClusterSpec(rcSpec, rc.GetName(), rc.GetAnnotations(), nil, enabledLabel)
}

// InspectZeroWorkerRayJob validates a 0-worker RayJob and its embedded
// spec.rayClusterSpec as a non-gang size=1 head workload.
func InspectZeroWorkerRayJob(rj *unstructured.Unstructured, enabledLabel string) (*RayClusterLayout, *Decline) {
	if rj == nil {
		return nil, nil
	}
	if enabledLabel == "" {
		enabledLabel = rayDefaultEnabledLabel
	}
	rcSpec, found, _ := unstructured.NestedMap(rj.Object, "spec", "rayClusterSpec")
	if !found || len(rcSpec) == 0 || !RayClusterSpecHasZeroWorkers(rcSpec) {
		return nil, nil
	}
	if hLbls, _, _ := unstructured.NestedStringMap(rcSpec, "headGroupSpec", "template", "metadata", "labels"); hLbls[enabledLabel] != "true" {
		return nil, nil
	}
	if dec := validateRayJobSpec(rj); dec != nil {
		return nil, dec
	}
	return InspectZeroWorkerRayClusterSpec(rcSpec, rj.GetName(), nil, rj.GetAnnotations(), enabledLabel)
}

// InspectZeroWorkerRayClusterSpec parses and validates a 0-worker RayClusterSpec
// for non-gang size=1 loopback head checkpointing.
func InspectZeroWorkerRayClusterSpec(rcSpec map[string]interface{}, clusterName string, rcAnns, rjAnns map[string]string, enabledLabel string) (*RayClusterLayout, *Decline) {
	if enabledLabel == "" {
		enabledLabel = rayDefaultEnabledLabel
	}
	if len(rcSpec) == 0 {
		return nil, &Decline{Reason: ReasonConfigConflict, Message: fmt.Sprintf("RayCluster %q has empty spec", clusterName)}
	}
	if !RayClusterSpecHasZeroWorkers(rcSpec) {
		return nil, nil
	}
	if autoScale, found, _ := unstructured.NestedBool(rcSpec, "enableInTreeAutoscaling"); found && autoScale {
		return nil, &Decline{Reason: ReasonConfigConflict, Message: fmt.Sprintf("RayCluster %q enables enableInTreeAutoscaling, which is unsupported for 0-worker Ray head checkpointing", clusterName)}
	}
	if rawFT, found, _ := unstructured.NestedFieldNoCopy(rcSpec, "gcsFaultToleranceOptions"); found && rawFT != nil {
		return nil, &Decline{Reason: ReasonConfigConflict, Message: fmt.Sprintf("RayCluster %q configures gcsFaultToleranceOptions; Ray GCS fault tolerance is unsupported", clusterName)}
	}
	for _, m := range []map[string]string{rcAnns, rjAnns} {
		if strings.EqualFold(strings.TrimSpace(m[rayAnnFTEnabled]), "true") {
			return nil, &Decline{Reason: ReasonConfigConflict, Message: fmt.Sprintf("Ray workload %q sets %s=true; Ray GCS fault tolerance is unsupported", clusterName, rayAnnFTEnabled)}
		}
		if strings.EqualFold(strings.TrimSpace(m[rayAnnOverwriteCmd]), "true") {
			return nil, &Decline{Reason: ReasonConfigConflict, Message: fmt.Sprintf("Ray workload %q sets %s=true, which is unsupported", clusterName, rayAnnOverwriteCmd)}
		}
	}
	headSpec, foundHead, _ := unstructured.NestedMap(rcSpec, "headGroupSpec")
	if !foundHead || len(headSpec) == 0 {
		return nil, &Decline{Reason: ReasonConfigConflict, Message: fmt.Sprintf("RayCluster %q is missing spec.headGroupSpec", clusterName)}
	}
	headLabels, _, _ := unstructured.NestedStringMap(headSpec, "template", "metadata", "labels")
	headAnns, _, _ := unstructured.NestedStringMap(headSpec, "template", "metadata", "annotations")
	if strings.EqualFold(strings.TrimSpace(headAnns[rayAnnFTEnabled]), "true") {
		return nil, &Decline{Reason: ReasonConfigConflict, Message: fmt.Sprintf("RayCluster %q headGroupSpec sets %s=true; Ray GCS fault tolerance is unsupported", clusterName, rayAnnFTEnabled)}
	}
	if strings.EqualFold(strings.TrimSpace(headAnns[rayAnnOverwriteCmd]), "true") {
		return nil, &Decline{Reason: ReasonConfigConflict, Message: fmt.Sprintf("RayCluster %q headGroupSpec sets %s=true, which is unsupported", clusterName, rayAnnOverwriteCmd)}
	}
	if IsMultiNodeOptedIn(rcAnns, rjAnns, headAnns) && HasIndependentTasks(rcAnns, rjAnns, headAnns) {
		return nil, &Decline{Reason: ReasonConfigConflict, Message: fmt.Sprintf("%s and %s cannot both be set to true", AnnMultiNode, AnnIndependentTasks)}
	}
	if headLabels[enabledLabel] != "true" {
		return nil, &Decline{Reason: ReasonConfigConflict, Message: fmt.Sprintf("RayCluster %q headGroupSpec template is missing label %s=true", clusterName, enabledLabel)}
	}
	headParams, _, _ := unstructured.NestedStringMap(headSpec, "rayStartParams")
	if dec := validateRayStartParamsForNodeIP(workload.RayHeadGroupName, headParams, isAllowedRayZeroWorkerNodeIP); dec != nil {
		return nil, dec
	}
	headRawPodSpec, _, _ := unstructured.NestedMap(headSpec, "template", "spec")
	var headPodSpec corev1.PodSpec
	if len(headRawPodSpec) > 0 {
		_ = runtime.DefaultUnstructuredConverter.FromUnstructured(headRawPodSpec, &headPodSpec)
	}
	if len(headPodSpec.Containers) == 0 || strings.TrimSpace(headPodSpec.Containers[0].Name) != rayHeadContainerName {
		return nil, &Decline{Reason: ReasonConfigConflict, Message: fmt.Sprintf("RayCluster %q headGroupSpec containers[0] must be named %q", clusterName, rayHeadContainerName)}
	}
	if podSpecHasRayRedisAddress(&headPodSpec) {
		return nil, &Decline{Reason: ReasonConfigConflict, Message: fmt.Sprintf("RayCluster %q headGroupSpec sets %s; external Redis is unsupported", clusterName, rayRedisAddressEnv)}
	}
	headSvcName, _, _ := unstructured.NestedString(headSpec, "headService", "metadata", "name")
	headSvcName = strings.TrimSpace(headSvcName)
	if headSvcName == "" {
		headSvcName = clusterName + rayDefaultHeadSvcSuffix
	}
	groups := []RayGroupSlot{{
		Name:            workload.RayHeadGroupName,
		Offset:          0,
		Replicas:        1,
		IsHead:          true,
		TemplateLabels:  headLabels,
		TemplateAnns:    headAnns,
		TemplatePodSpec: headPodSpec,
		RayStartParams:  headParams,
	}}
	fpEntries := []templateFingerprintEntry{{
		label:   "head|" + canonicalRayStartParams(headParams),
		rawSpec: headRawPodSpec,
	}}
	return &RayClusterLayout{
		Groups:          groups,
		Size:            1,
		HeadServiceName: headSvcName,
		SpecFingerprint: computeUnstructuredTemplatesFingerprint(workload.KindRayCluster, workload.KindRayCluster, fpEntries),
		OptedIn:         true,
		AllEnabled:      true,
	}, nil
}

// ResolveZeroWorkerRayHead verifies a 0-worker KubeRay head Pod (Pod -> RayCluster
// -> optional RayJob) for non-gang size=1 loopback checkpointing. Callers must
// gate on both multiNode.enabled and multiNode.ray.enabled.
func ResolveZeroWorkerRayHead(ctx context.Context, r Reader, pod *corev1.Pod) (*Spec, *Decline, error) {
	if r == nil || !workload.IsRayClusterMemberPod(pod) {
		return nil, nil, nil
	}
	if strings.TrimSpace(pod.Labels[workload.LabelRayNodeType]) != "head" {
		return nil, nil, nil
	}
	ns := strings.TrimSpace(pod.Namespace)
	rcRef, hasRC := workload.FindControllerOwnerRef(pod, workload.KindRayCluster)
	if !hasRC || !strings.HasPrefix(rcRef.APIVersion, rayAPIGroupPrefix) || strings.TrimSpace(rcRef.Name) == "" {
		return nil, nil, nil
	}
	rc, err := r.GetRayCluster(ctx, ns, rcRef.Name, rcRef.UID)
	if err != nil {
		return nil, nil, err
	}
	if rc == nil || (rcRef.UID != "" && rc.GetUID() != "" && rc.GetUID() != rcRef.UID) {
		return nil, &Decline{Reason: ReasonConfigConflict, Message: fmt.Sprintf("Pod controller RayCluster %s/%s UID does not match live RayCluster", ns, rcRef.Name)}, nil
	}
	var rj *unstructured.Unstructured
	if rjRef, hasRJ := findControllerOwnerRef(rc, workload.KindRayJob, rayAPIGroupPrefix); hasRJ {
		if strings.TrimSpace(rjRef.Name) == "" || rjRef.UID == "" {
			return nil, &Decline{Reason: ReasonConfigConflict, Message: fmt.Sprintf("RayCluster %s/%s has incomplete RayJob controller OwnerReference", ns, rc.GetName())}, nil
		}
		fetchedRJ, rjErr := r.GetRayJob(ctx, ns, rjRef.Name, rjRef.UID)
		if rjErr != nil {
			return nil, nil, rjErr
		}
		if fetchedRJ == nil || (fetchedRJ.GetUID() != "" && fetchedRJ.GetUID() != rjRef.UID) {
			return nil, &Decline{Reason: ReasonConfigConflict, Message: fmt.Sprintf("RayCluster %s/%s controller RayJob %q UID does not match live RayJob", ns, rc.GetName(), rjRef.Name)}, nil
		}
		rj = fetchedRJ
	}
	rcSpec, _, _ := unstructured.NestedMap(rc.Object, "spec")
	if rj != nil {
		if rjRCSpec, found, _ := unstructured.NestedMap(rj.Object, "spec", "rayClusterSpec"); found && len(rjRCSpec) > 0 && len(rcSpec) == 0 {
			rcSpec = rjRCSpec
		}
	}
	if !RayClusterSpecHasZeroWorkers(rcSpec) {
		return nil, nil, nil
	}
	if hasRayServiceOwner(rc) {
		return nil, &Decline{Reason: ReasonConfigConflict, Message: fmt.Sprintf("RayCluster %s/%s is owned by a RayService, which is unsupported", ns, rc.GetName())}, nil
	}
	var rjAnns, rjLabels map[string]string
	rootKind := workload.KindRayCluster
	rootName := rc.GetName()
	rootUID := rc.GetUID()
	if rj != nil {
		rootKind = workload.KindRayJob
		rootName = rj.GetName()
		rootUID = rj.GetUID()
		rjAnns = rj.GetAnnotations()
		rjLabels = rj.GetLabels()
		if dec := validateRayJobSpec(rj); dec != nil {
			return nil, dec, nil
		}
	}
	podCluster := strings.TrimSpace(pod.Labels[workload.LabelRayCluster])
	if podCluster == "" || podCluster != rc.GetName() {
		return nil, &Decline{Reason: ReasonConfigConflict, Message: fmt.Sprintf("Pod label %s=%q does not match verified owner RayCluster %q", workload.LabelRayCluster, podCluster, rc.GetName())}, nil
	}
	if podGroup := strings.TrimSpace(pod.Labels[workload.LabelRayGroup]); podGroup != workload.RayHeadGroupName {
		return nil, &Decline{Reason: ReasonConfigConflict, Message: fmt.Sprintf("Ray head Pod label %s=%q must be %q", workload.LabelRayGroup, podGroup, workload.RayHeadGroupName)}, nil
	}
	layout, dec := InspectZeroWorkerRayClusterSpec(rcSpec, rc.GetName(), rc.GetAnnotations(), rjAnns, rayDefaultEnabledLabel)
	if dec != nil || layout == nil {
		return nil, dec, nil
	}
	if IsMultiNodeOptedIn(pod.Annotations, rc.GetAnnotations(), rjAnns, layout.Groups[0].TemplateAnns) &&
		HasIndependentTasks(pod.Annotations, rc.GetAnnotations(), rjAnns, layout.Groups[0].TemplateAnns) {
		return nil, &Decline{Reason: ReasonConfigConflict, Message: fmt.Sprintf("%s and %s cannot both be set to true", AnnMultiNode, AnnIndependentTasks)}, nil
	}
	if strings.EqualFold(strings.TrimSpace(pod.Annotations[rayAnnFTEnabled]), "true") {
		return nil, &Decline{Reason: ReasonConfigConflict, Message: fmt.Sprintf("Pod sets %s=true; Ray GCS fault tolerance is unsupported", rayAnnFTEnabled)}, nil
	}
	if strings.EqualFold(strings.TrimSpace(pod.Annotations[rayAnnOverwriteCmd]), "true") {
		return nil, &Decline{Reason: ReasonConfigConflict, Message: fmt.Sprintf("Pod sets %s=true, which is unsupported", rayAnnOverwriteCmd)}, nil
	}
	if len(pod.Spec.Containers) == 0 || strings.TrimSpace(pod.Spec.Containers[0].Name) != rayHeadContainerName {
		return nil, &Decline{Reason: ReasonConfigConflict, Message: fmt.Sprintf("Ray head Pod containers[0] must be named %q", rayHeadContainerName)}, nil
	}
	if podSpecHasRayRedisAddress(&pod.Spec) {
		return nil, &Decline{Reason: ReasonConfigConflict, Message: fmt.Sprintf("Pod sets %s; external Redis is unsupported", rayRedisAddressEnv)}, nil
	}
	headGrp := layout.Groups[0]
	groupsCopy := slices.Clone(layout.Groups)
	return &Spec{
		ID:                  rootUID,
		RootUID:             rootUID,
		ChildRootName:       rc.GetName(),
		ChildRootUID:        rc.GetUID(),
		Namespace:           ns,
		RootKind:            rootKind,
		RootName:            rootName,
		RootAnnotations:     mergeAnnotations(rc.GetAnnotations(), rjAnns),
		TemplateAnnotations: mergeAnnotations(nil, headGrp.TemplateAnns),
		RootLabels:          mergeStringMapsRay(rc.GetLabels(), rjLabels),
		TemplateLabels:      mergeStringMapsRay(nil, headGrp.TemplateLabels),
		Size:                1,
		Index:               0,
		SpecFingerprint:     layout.SpecFingerprint,
		HeadServiceName:     layout.HeadServiceName,
		RayGroups:           groupsCopy,
		SlotGroup:           workload.RayHeadGroupName,
		SlotOffset:          0,
		SlotCount:           1,
		GhostLimitBytes:     DeriveRayGhostLimitBytes(pod, &headGrp.TemplatePodSpec, headGrp.RayStartParams),
		MemberIdentity:      RayMemberIdentityFunc(rootKind, rootName, groupsCopy),
	}, nil, nil
}

// InspectRayClusterSpec parses and validates a RayClusterSpec map (shared by RayCluster and RayJob).
func InspectRayClusterSpec(rcSpec map[string]interface{}, clusterName string, rcAnns, rjAnns map[string]string, enabledLabel string, requireAllEnabled bool) (*RayClusterLayout, *Decline) {
	if enabledLabel == "" {
		enabledLabel = rayDefaultEnabledLabel
	}
	if len(rcSpec) == 0 {
		return nil, &Decline{Reason: ReasonConfigConflict, Message: fmt.Sprintf("RayCluster %q has empty spec", clusterName)}
	}
	if autoScale, found, _ := unstructured.NestedBool(rcSpec, "enableInTreeAutoscaling"); found && autoScale {
		return nil, &Decline{Reason: ReasonConfigConflict, Message: fmt.Sprintf("RayCluster %q enables enableInTreeAutoscaling, which is unsupported in multi-node gang mode", clusterName)}
	}
	if rawFT, found, _ := unstructured.NestedFieldNoCopy(rcSpec, "gcsFaultToleranceOptions"); found && rawFT != nil {
		return nil, &Decline{Reason: ReasonConfigConflict, Message: fmt.Sprintf("RayCluster %q configures gcsFaultToleranceOptions; Ray GCS fault tolerance is unsupported in multi-node gang mode", clusterName)}
	}
	for _, m := range []map[string]string{rcAnns, rjAnns} {
		if strings.EqualFold(strings.TrimSpace(m[rayAnnFTEnabled]), "true") {
			return nil, &Decline{Reason: ReasonConfigConflict, Message: fmt.Sprintf("Ray workload %q sets %s=true; Ray GCS fault tolerance is unsupported in multi-node gang mode", clusterName, rayAnnFTEnabled)}
		}
		if strings.EqualFold(strings.TrimSpace(m[rayAnnOverwriteCmd]), "true") {
			return nil, &Decline{Reason: ReasonConfigConflict, Message: fmt.Sprintf("Ray workload %q sets %s=true, which is unsupported in multi-node gang mode", clusterName, rayAnnOverwriteCmd)}
		}
	}
	if HasIndependentTasks(rcAnns, rjAnns) {
		return nil, &Decline{Reason: ReasonConfigConflict, Message: fmt.Sprintf("%s and %s cannot both be set to true", AnnMultiNode, AnnIndependentTasks)}
	}
	rootOptIn := IsMultiNodeOptedIn(rcAnns, rjAnns)

	headSpec, foundHead, _ := unstructured.NestedMap(rcSpec, "headGroupSpec")
	if !foundHead || len(headSpec) == 0 {
		return nil, &Decline{Reason: ReasonConfigConflict, Message: fmt.Sprintf("RayCluster %q is missing spec.headGroupSpec", clusterName)}
	}
	headLabels, _, _ := unstructured.NestedStringMap(headSpec, "template", "metadata", "labels")
	headAnns, _, _ := unstructured.NestedStringMap(headSpec, "template", "metadata", "annotations")
	if strings.EqualFold(strings.TrimSpace(headAnns[rayAnnFTEnabled]), "true") {
		return nil, &Decline{Reason: ReasonConfigConflict, Message: fmt.Sprintf("RayCluster %q headGroupSpec sets %s=true; unsupported in multi-node gang mode", clusterName, rayAnnFTEnabled)}
	}
	if strings.EqualFold(strings.TrimSpace(headAnns[rayAnnOverwriteCmd]), "true") {
		return nil, &Decline{Reason: ReasonConfigConflict, Message: fmt.Sprintf("RayCluster %q headGroupSpec sets %s=true; unsupported in multi-node gang mode", clusterName, rayAnnOverwriteCmd)}
	}
	if HasIndependentTasks(headAnns) {
		return nil, &Decline{Reason: ReasonConfigConflict, Message: fmt.Sprintf("%s and %s cannot both be set to true", AnnMultiNode, AnnIndependentTasks)}
	}
	if isMultiNodeExplicitlyDisabled(headAnns) {
		return nil, nil
	}
	if !rootOptIn && !IsMultiNodeOptedIn(headAnns) {
		return nil, &Decline{Reason: ReasonConfigConflict, Message: fmt.Sprintf("RayCluster %q headGroupSpec template must set %s=true when root does not opt in", clusterName, AnnMultiNode)}
	}
	if requireAllEnabled && headLabels[enabledLabel] != "true" {
		return nil, &Decline{Reason: ReasonConfigConflict, Message: fmt.Sprintf("RayCluster %q headGroupSpec template is missing label %s=true", clusterName, enabledLabel)}
	}
	headParams, _, _ := unstructured.NestedStringMap(headSpec, "rayStartParams")
	if dec := validateRayStartParams(workload.RayHeadGroupName, headParams); dec != nil {
		return nil, dec
	}
	headRawPodSpec, _, _ := unstructured.NestedMap(headSpec, "template", "spec")
	var headPodSpec corev1.PodSpec
	if len(headRawPodSpec) > 0 {
		_ = runtime.DefaultUnstructuredConverter.FromUnstructured(headRawPodSpec, &headPodSpec)
	}
	if len(headPodSpec.Containers) == 0 || strings.TrimSpace(headPodSpec.Containers[0].Name) != rayHeadContainerName {
		return nil, &Decline{Reason: ReasonConfigConflict, Message: fmt.Sprintf("RayCluster %q headGroupSpec containers[0] must be named %q", clusterName, rayHeadContainerName)}
	}
	if podSpecHasRayRedisAddress(&headPodSpec) {
		return nil, &Decline{Reason: ReasonConfigConflict, Message: fmt.Sprintf("RayCluster %q headGroupSpec sets %s; external Redis is unsupported in multi-node gang mode", clusterName, rayRedisAddressEnv)}
	}
	headSvcName, _, _ := unstructured.NestedString(headSpec, "headService", "metadata", "name")
	headSvcName = strings.TrimSpace(headSvcName)
	if headSvcName == "" {
		headSvcName = clusterName + rayDefaultHeadSvcSuffix
	}

	rawWorkers, _, _ := unstructured.NestedSlice(rcSpec, "workerGroupSpecs")
	type parsedWorker struct {
		name       string
		replicas   int
		labels     map[string]string
		anns       map[string]string
		podSpec    corev1.PodSpec
		rawPodSpec map[string]interface{}
		params     map[string]string
		warning    string
	}
	seenNames := make(map[string]bool, len(rawWorkers))
	workers := make([]parsedWorker, 0, len(rawWorkers))
	for i, item := range rawWorkers {
		wg, ok := item.(map[string]interface{})
		if !ok {
			return nil, &Decline{Reason: ReasonConfigConflict, Message: fmt.Sprintf("RayCluster %q workerGroupSpecs[%d] is malformed", clusterName, i)}
		}
		gName, _, _ := unstructured.NestedString(wg, "groupName")
		gName = strings.TrimSpace(gName)
		if gName == "" {
			return nil, &Decline{Reason: ReasonConfigConflict, Message: fmt.Sprintf("RayCluster %q workerGroupSpecs[%d] has empty groupName", clusterName, i)}
		}
		if gName == workload.RayHeadGroupName {
			return nil, &Decline{Reason: ReasonConfigConflict, Message: fmt.Sprintf("RayCluster %q worker groupName %q collides with head group", clusterName, gName)}
		}
		if seenNames[gName] {
			return nil, &Decline{Reason: ReasonConfigConflict, Message: fmt.Sprintf("RayCluster %q has duplicate worker groupName %q", clusterName, gName)}
		}
		seenNames[gName] = true
		if susp, hasSusp, _ := unstructured.NestedBool(wg, "suspend"); hasSusp && susp {
			return nil, &Decline{Reason: ReasonConfigConflict, Message: fmt.Sprintf("RayCluster %q worker group %q has suspend=true, which is unsupported in multi-node gang mode", clusterName, gName)}
		}
		if wtd, hasWTD, _ := unstructured.NestedStringSlice(wg, "scaleStrategy", "workersToDelete"); hasWTD && len(wtd) > 0 {
			return nil, &Decline{Reason: ReasonConfigConflict, Message: fmt.Sprintf("RayCluster %q worker group %q has non-empty scaleStrategy.workersToDelete", clusterName, gName)}
		}
		if noh, hasNOH, _ := unstructured.NestedInt64(wg, "numOfHosts"); hasNOH && noh > 1 {
			return nil, &Decline{Reason: ReasonConfigConflict, Message: fmt.Sprintf("RayCluster %q worker group %q sets numOfHosts=%d (> 1), which is unsupported in multi-node gang mode", clusterName, gName, noh)}
		}
		reps, hasReps, _ := unstructured.NestedInt64(wg, "replicas")
		if !hasReps || reps <= 0 {
			return nil, &Decline{Reason: ReasonConfigConflict, Message: fmt.Sprintf("RayCluster %q worker group %q has replicas=%d (must be > 0)", clusterName, gName, reps)}
		}
		if reps > math.MaxInt {
			reps = math.MaxInt
		}
		var warn string
		minRep, hasMin, _ := unstructured.NestedInt64(wg, "minReplicas")
		maxRep, hasMax, _ := unstructured.NestedInt64(wg, "maxReplicas")
		if hasMin && hasMax && minRep != maxRep {
			warn = fmt.Sprintf("RayCluster %q worker group %q sets minReplicas=%d != maxReplicas=%d with autoscaling disabled; using fixed replicas=%d (later replicas edits will be declined)", clusterName, gName, minRep, maxRep, reps)
		}
		wLabels, _, _ := unstructured.NestedStringMap(wg, "template", "metadata", "labels")
		wAnns, _, _ := unstructured.NestedStringMap(wg, "template", "metadata", "annotations")
		if isMultiNodeExplicitlyDisabled(wAnns) {
			return nil, &Decline{Reason: ReasonConfigConflict, Message: fmt.Sprintf("RayCluster %q worker group %q sets %s=false while cluster opted in", clusterName, gName, AnnMultiNode)}
		}
		if !rootOptIn && !IsMultiNodeOptedIn(wAnns) {
			return nil, &Decline{Reason: ReasonConfigConflict, Message: fmt.Sprintf("RayCluster %q worker group %q template must set %s=true when root does not opt in", clusterName, gName, AnnMultiNode)}
		}
		if HasIndependentTasks(wAnns) {
			return nil, &Decline{Reason: ReasonConfigConflict, Message: fmt.Sprintf("%s and %s cannot both be set to true", AnnMultiNode, AnnIndependentTasks)}
		}
		if strings.EqualFold(strings.TrimSpace(wAnns[rayAnnOverwriteCmd]), "true") {
			return nil, &Decline{Reason: ReasonConfigConflict, Message: fmt.Sprintf("RayCluster %q worker group %q sets %s=true; unsupported in multi-node gang mode", clusterName, gName, rayAnnOverwriteCmd)}
		}
		if requireAllEnabled && wLabels[enabledLabel] != "true" {
			return nil, &Decline{Reason: ReasonConfigConflict, Message: fmt.Sprintf("RayCluster %q worker group %q template is missing label %s=true", clusterName, gName, enabledLabel)}
		}
		wParams, _, _ := unstructured.NestedStringMap(wg, "rayStartParams")
		if dec := validateRayStartParams(gName, wParams); dec != nil {
			return nil, dec
		}
		wRawPodSpec, _, _ := unstructured.NestedMap(wg, "template", "spec")
		var wPodSpec corev1.PodSpec
		if len(wRawPodSpec) > 0 {
			_ = runtime.DefaultUnstructuredConverter.FromUnstructured(wRawPodSpec, &wPodSpec)
		}
		if len(wPodSpec.Containers) == 0 || strings.TrimSpace(wPodSpec.Containers[0].Name) != rayWorkerContainerName {
			return nil, &Decline{Reason: ReasonConfigConflict, Message: fmt.Sprintf("RayCluster %q worker group %q containers[0] must be named %q", clusterName, gName, rayWorkerContainerName)}
		}
		if podSpecHasRayRedisAddress(&wPodSpec) {
			return nil, &Decline{Reason: ReasonConfigConflict, Message: fmt.Sprintf("RayCluster %q worker group %q sets %s; external Redis is unsupported in multi-node gang mode", clusterName, gName, rayRedisAddressEnv)}
		}
		workers = append(workers, parsedWorker{
			name:       gName,
			replicas:   int(reps),
			labels:     wLabels,
			anns:       wAnns,
			podSpec:    wPodSpec,
			rawPodSpec: wRawPodSpec,
			params:     wParams,
			warning:    warn,
		})
	}

	slices.SortFunc(workers, func(a, b parsedWorker) int {
		return strings.Compare(a.name, b.name)
	})

	groups := make([]RayGroupSlot, 0, 1+len(workers))
	groups = append(groups, RayGroupSlot{
		Name:            workload.RayHeadGroupName,
		Offset:          0,
		Replicas:        1,
		IsHead:          true,
		TemplateLabels:  headLabels,
		TemplateAnns:    headAnns,
		TemplatePodSpec: headPodSpec,
		RayStartParams:  headParams,
	})
	offset := 1
	var warnings []string
	fpEntries := make([]templateFingerprintEntry, 0, 1+len(workers))
	fpEntries = append(fpEntries, templateFingerprintEntry{
		label:   "head|" + canonicalRayStartParams(headParams),
		rawSpec: headRawPodSpec,
	})
	for _, w := range workers {
		groups = append(groups, RayGroupSlot{
			Name:            w.name,
			Offset:          offset,
			Replicas:        w.replicas,
			TemplateLabels:  w.labels,
			TemplateAnns:    w.anns,
			TemplatePodSpec: w.podSpec,
			RayStartParams:  w.params,
		})
		if w.replicas > math.MaxInt-offset {
			offset = math.MaxInt
		} else {
			offset += w.replicas
		}
		if w.warning != "" {
			warnings = append(warnings, w.warning)
		}
		fpEntries = append(fpEntries, templateFingerprintEntry{
			label:   fmt.Sprintf("worker:%s:%d|%s", w.name, w.replicas, canonicalRayStartParams(w.params)),
			rawSpec: w.rawPodSpec,
		})
	}
	if offset < 2 {
		return nil, &Decline{Reason: ReasonConfigConflict, Message: fmt.Sprintf("RayCluster %q gang size %d is less than 2", clusterName, offset)}
	}
	return &RayClusterLayout{
		Groups:          groups,
		Size:            offset,
		HeadServiceName: headSvcName,
		SpecFingerprint: computeUnstructuredTemplatesFingerprint(workload.KindRayCluster, workload.KindRayCluster, fpEntries),
		Warnings:        warnings,
		OptedIn:         true,
		AllEnabled:      requireAllEnabled,
	}, nil
}

// IsRayJobKueueManaged reports whether a RayJob carries Kueue queue, prebuilt workload,
// MultiKueue origin, or managedBy metadata.
func IsRayJobKueueManaged(rj *unstructured.Unstructured) bool {
	if rj == nil {
		return false
	}
	lbls := rj.GetLabels()
	if strings.TrimSpace(lbls[workload.LabelKueueQueueName]) != "" ||
		strings.TrimSpace(lbls[workload.LabelKueuePrebuiltWorkload]) != "" ||
		strings.TrimSpace(lbls[workload.LabelKueueMultiKueueOrigin]) != "" {
		return true
	}
	managedBy, _, _ := unstructured.NestedString(rj.Object, "spec", "managedBy")
	return strings.HasPrefix(strings.TrimSpace(managedBy), rayKueueManagedByPrefix)
}

// IsRayJobSucceeded reports whether a RayJob reached Complete + SUCCEEDED.
func IsRayJobSucceeded(rj *unstructured.Unstructured) bool {
	if rj == nil {
		return false
	}
	deployStatus, _, _ := unstructured.NestedString(rj.Object, "status", "jobDeploymentStatus")
	jobStatus, _, _ := unstructured.NestedString(rj.Object, "status", "jobStatus")
	return strings.EqualFold(strings.TrimSpace(deployStatus), "Complete") &&
		strings.EqualFold(strings.TrimSpace(jobStatus), "SUCCEEDED")
}

// IsRayJobFailed reports whether a RayJob reached a terminal failure state
// (jobDeploymentStatus Failed, or Complete with jobStatus FAILED or STOPPED).
func IsRayJobFailed(rj *unstructured.Unstructured) bool {
	if rj == nil {
		return false
	}
	deployStatus, _, _ := unstructured.NestedString(rj.Object, "status", "jobDeploymentStatus")
	jobStatus, _, _ := unstructured.NestedString(rj.Object, "status", "jobStatus")
	deployStatus = strings.TrimSpace(deployStatus)
	jobStatus = strings.TrimSpace(jobStatus)
	if strings.EqualFold(deployStatus, "Failed") {
		return true
	}
	return strings.EqualFold(deployStatus, "Complete") &&
		(strings.EqualFold(jobStatus, "FAILED") || strings.EqualFold(jobStatus, "STOPPED"))
}

// IsRayRootSuspended reports whether a RayCluster or RayJob sets spec.suspend=true.
func IsRayRootSuspended(u *unstructured.Unstructured) bool {
	if u == nil {
		return false
	}
	susp, _, _ := unstructured.NestedBool(u.Object, "spec", "suspend")
	return susp
}

// RayClusterOwningRayJobRef returns the controller RayJob OwnerReference of a RayCluster, if any.
func RayClusterOwningRayJobRef(rc *unstructured.Unstructured) (metav1.OwnerReference, bool) {
	return findControllerOwnerRef(rc, workload.KindRayJob, rayAPIGroupPrefix)
}

// RayJobEffectiveSubmissionMode returns the normalized RayJob submissionMode (empty defaults to K8sJobMode).
func RayJobEffectiveSubmissionMode(rj *unstructured.Unstructured) string {
	if rj == nil {
		return ""
	}
	raw, _, _ := unstructured.NestedString(rj.Object, "spec", "submissionMode")
	raw = strings.TrimSpace(raw)
	if raw == "" {
		return raySubmissionK8sJobMode
	}
	return raw
}

// RayClusterTemplateEnabled reports whether a RayCluster's head or any worker group template
// sets enabledLabel="true".
func RayClusterTemplateEnabled(rc *unstructured.Unstructured, enabledLabel string) bool {
	if rc == nil {
		return false
	}
	rcSpec, _, _ := unstructured.NestedMap(rc.Object, "spec")
	return rayClusterSpecTemplateEnabled(rcSpec, enabledLabel)
}

// RayJobTemplateEnabled reports whether a RayJob's embedded rayClusterSpec enables enabledLabel.
func RayJobTemplateEnabled(rj *unstructured.Unstructured, enabledLabel string) bool {
	if rj == nil {
		return false
	}
	rcSpec, _, _ := unstructured.NestedMap(rj.Object, "spec", "rayClusterSpec")
	return rayClusterSpecTemplateEnabled(rcSpec, enabledLabel)
}

func rayClusterSpecTemplateEnabled(rcSpec map[string]interface{}, enabledLabel string) bool {
	if len(rcSpec) == 0 {
		return false
	}
	if enabledLabel == "" {
		enabledLabel = rayDefaultEnabledLabel
	}
	if hLbls, _, _ := unstructured.NestedStringMap(rcSpec, "headGroupSpec", "template", "metadata", "labels"); hLbls[enabledLabel] == "true" {
		return true
	}
	rawWorkers, _, _ := unstructured.NestedSlice(rcSpec, "workerGroupSpecs")
	for _, item := range rawWorkers {
		wg, ok := item.(map[string]interface{})
		if !ok {
			continue
		}
		if wLbls, _, _ := unstructured.NestedStringMap(wg, "template", "metadata", "labels"); wLbls[enabledLabel] == "true" {
			return true
		}
	}
	return false
}

// IsRayObjectOptedIn reports whether pod, rc, or rj carries hibernaut.gke.io/multi-node=true
// on top-level or embedded group template annotations.
func IsRayObjectOptedIn(podAnns map[string]string, rc, rj *unstructured.Unstructured) bool {
	return isRayObjectOptedIn(podAnns, rc, rj)
}

func isRayObjectOptedIn(podAnns map[string]string, rc, rj *unstructured.Unstructured) bool {
	if IsMultiNodeOptedIn(podAnns) {
		return true
	}
	if rj != nil {
		if IsMultiNodeOptedIn(rj.GetAnnotations()) {
			return true
		}
		if rjSpec, _, _ := unstructured.NestedMap(rj.Object, "spec", "rayClusterSpec"); rayClusterSpecOptedIn(rjSpec) {
			return true
		}
	}
	if rc != nil {
		if IsMultiNodeOptedIn(rc.GetAnnotations()) {
			return true
		}
		if rcSpec, _, _ := unstructured.NestedMap(rc.Object, "spec"); rayClusterSpecOptedIn(rcSpec) {
			return true
		}
	}
	return false
}

func rayClusterSpecOptedIn(rcSpec map[string]interface{}) bool {
	if len(rcSpec) == 0 {
		return false
	}
	if hAnns, _, _ := unstructured.NestedStringMap(rcSpec, "headGroupSpec", "template", "metadata", "annotations"); IsMultiNodeOptedIn(hAnns) {
		return true
	}
	rawWorkers, _, _ := unstructured.NestedSlice(rcSpec, "workerGroupSpecs")
	for _, item := range rawWorkers {
		wg, ok := item.(map[string]interface{})
		if !ok {
			continue
		}
		if wAnns, _, _ := unstructured.NestedStringMap(wg, "template", "metadata", "annotations"); IsMultiNodeOptedIn(wAnns) {
			return true
		}
	}
	return false
}

func hasRayServiceOwner(rc *unstructured.Unstructured) bool {
	if rc == nil {
		return false
	}
	for _, ref := range rc.GetOwnerReferences() {
		if ref.Kind == workload.KindRayService {
			return true
		}
	}
	return false
}

func validateRayJobSpec(rj *unstructured.Unstructured) *Decline {
	if cs, found, _ := unstructured.NestedStringMap(rj.Object, "spec", "clusterSelector"); found && len(cs) > 0 {
		return &Decline{Reason: ReasonConfigConflict, Message: fmt.Sprintf("RayJob %s/%s sets spec.clusterSelector, which is unsupported in multi-node gang mode", rj.GetNamespace(), rj.GetName())}
	}
	rawMode, _, _ := unstructured.NestedString(rj.Object, "spec", "submissionMode")
	rawMode = strings.TrimSpace(rawMode)
	effectiveMode := rawMode
	if effectiveMode == "" {
		effectiveMode = raySubmissionK8sJobMode
	}
	if IsRayJobKueueManaged(rj) {
		if effectiveMode != raySubmissionHTTPMode && effectiveMode != raySubmissionK8sJobMode {
			return &Decline{Reason: ReasonConfigConflict, Message: fmt.Sprintf("Kueue-managed RayJob %s/%s submissionMode %q is unsupported (want %s or %s)", rj.GetNamespace(), rj.GetName(), effectiveMode, raySubmissionHTTPMode, raySubmissionK8sJobMode)}
		}
		return nil
	}
	if rawMode != raySubmissionHTTPMode {
		return &Decline{Reason: ReasonConfigConflict, Message: fmt.Sprintf("standalone RayJob %s/%s requires submissionMode=%s (got %q)", rj.GetNamespace(), rj.GetName(), raySubmissionHTTPMode, cmp.Or(rawMode, "<default K8sJobMode>"))}
	}
	return nil
}

func validateRayStartParams(group string, params map[string]string) *Decline {
	return validateRayStartParamsForNodeIP(group, params, func(val string) bool {
		return isAllowedRayNodeIPPlaceholder(val, "")
	})
}

func validateRayStartParamsForNodeIP(group string, params map[string]string, allowNodeIP func(string) bool) *Decline {
	if len(params) == 0 {
		return nil
	}
	if rawIP, ok := params[rayNodeIPParam]; ok {
		val := strings.TrimSpace(stripOuterQuotes(strings.TrimSpace(rawIP)))
		if !allowNodeIP(val) {
			return &Decline{Reason: ReasonConfigConflict, Message: fmt.Sprintf("Ray group %q rayStartParams.%s=%q conflicts with managed Ray node IP binding", group, rayNodeIPParam, rawIP)}
		}
	}
	if rawDash, ok := params[rayDashboardHostParam]; ok {
		val := strings.TrimSpace(stripOuterQuotes(strings.TrimSpace(rawDash)))
		if val != "" && val != rayDefaultDashboardHost {
			return &Decline{Reason: ReasonConfigConflict, Message: fmt.Sprintf("Ray group %q rayStartParams.%s=%q must be %q (or omitted) in multi-node gang mode", group, rayDashboardHostParam, rawDash, rayDefaultDashboardHost)}
		}
	}
	if rawObj, ok := params[rayObjectStoreMemParam]; ok {
		val := strings.TrimSpace(stripOuterQuotes(strings.TrimSpace(rawObj)))
		if val != "" {
			if _, err := ParseRayObjectStoreMemory(rawObj); err != nil {
				return &Decline{Reason: ReasonConfigConflict, Message: fmt.Sprintf("Ray group %q rayStartParams.%s=%q is invalid: %v", group, rayObjectStoreMemParam, rawObj, err)}
			}
		}
	}
	return nil
}

// ParseRayObjectStoreMemory parses a Ray object-store-memory or ghost-limit byte
// string as a strictly positive unsigned base-10 integer without silent overflow.
func ParseRayObjectStoreMemory(raw string) (uint64, error) {
	val := strings.TrimSpace(stripOuterQuotes(strings.TrimSpace(raw)))
	if val == "" {
		return 0, fmt.Errorf("must be a positive integer byte count")
	}
	n, err := strconv.ParseUint(val, 10, 64)
	if err != nil || n == 0 {
		return 0, fmt.Errorf("must be a positive unsigned 64-bit integer byte count")
	}
	return n, nil
}

// ClampRayGhostLimitBytes returns max(512 MiB, min(derived, 4294967295)) and
// reports whether derived exceeded the uint32 ceiling.
func ClampRayGhostLimitBytes(derived uint64) (uint32, bool) {
	if derived > MaxRayGhostLimitBytes {
		return math.MaxUint32, true
	}
	if derived < MinRayGhostLimitBytes {
		return uint32(MinRayGhostLimitBytes), false
	}
	return uint32(derived), false
}

func canonicalRayStartParams(params map[string]string) string {
	if len(params) == 0 {
		return ""
	}
	keys := make([]string, 0, len(params))
	for k := range params {
		keys = append(keys, k)
	}
	slices.Sort(keys)
	var b strings.Builder
	for i, k := range keys {
		if i > 0 {
			b.WriteByte(',')
		}
		b.WriteString(k)
		b.WriteByte('=')
		b.WriteString(params[k])
	}
	return b.String()
}

func podSpecHasRayRedisAddress(spec *corev1.PodSpec) bool {
	if spec == nil {
		return false
	}
	check := func(envs []corev1.EnvVar) bool {
		for _, e := range envs {
			if strings.TrimSpace(e.Name) == rayRedisAddressEnv && (strings.TrimSpace(e.Value) != "" || e.ValueFrom != nil) {
				return true
			}
		}
		return false
	}
	for i := range spec.Containers {
		if check(spec.Containers[i].Env) {
			return true
		}
	}
	for i := range spec.InitContainers {
		if check(spec.InitContainers[i].Env) {
			return true
		}
	}
	return false
}

// DeriveRayGhostLimitBytes computes the Ray-only per-gang CRIU ghost limit in bytes:
// rayStartParams["object-store-memory"] plus RayGhostLimitHeadroomBytes (clamped to
// math.MaxInt64), else /dev/shm emptyDir sizeLimit, else containers[0] memory limit.
func DeriveRayGhostLimitBytes(pod *corev1.Pod, tplSpec *corev1.PodSpec, rayStartParams map[string]string) int64 {
	if raw := strings.TrimSpace(stripOuterQuotes(strings.TrimSpace(rayStartParams[rayObjectStoreMemParam]))); raw != "" {
		if n, err := ParseRayObjectStoreMemory(raw); err == nil && n > 0 {
			if n > uint64(math.MaxInt64)-RayGhostLimitHeadroomBytes {
				return math.MaxInt64
			}
			return int64(n + RayGhostLimitHeadroomBytes)
		}
	}
	specs := make([]*corev1.PodSpec, 0, 2)
	if pod != nil {
		specs = append(specs, &pod.Spec)
	}
	if tplSpec != nil {
		specs = append(specs, tplSpec)
	}
	for _, sp := range specs {
		if len(sp.Containers) == 0 {
			continue
		}
		for _, vm := range sp.Containers[0].VolumeMounts {
			if strings.TrimRight(strings.TrimSpace(vm.MountPath), "/") != "/dev/shm" {
				continue
			}
			for i := range sp.Volumes {
				if sp.Volumes[i].Name == vm.Name && sp.Volumes[i].EmptyDir != nil && sp.Volumes[i].EmptyDir.SizeLimit != nil {
					if v := sp.Volumes[i].EmptyDir.SizeLimit.Value(); v > 0 {
						return v
					}
				}
			}
		}
	}
	for _, sp := range specs {
		if len(sp.Containers) == 0 {
			continue
		}
		if q, ok := sp.Containers[0].Resources.Limits[corev1.ResourceMemory]; ok && !q.IsZero() && q.Value() > 0 {
			return q.Value()
		}
	}
	return 0
}

// ValidateRayPodStartArgs validates that containers[0].args (and KUBERAY_GEN_RAY_START_CMD when
// present) each contain exactly one "ray start" invocation without conflicting --node-ip-address.
func ValidateRayPodStartArgs(ctr *corev1.Container) error {
	_, _, err := findRayStartArgIndex(ctr)
	if err != nil {
		return err
	}
	for _, e := range ctr.Env {
		if e.Name != rayGenStartCmdEnv {
			continue
		}
		if e.ValueFrom != nil {
			return fmt.Errorf("%s uses valueFrom, which cannot be rewritten for gang VIP binding", rayGenStartCmdEnv)
		}
		if strings.TrimSpace(e.Value) != "" {
			if _, err := RewriteRayStartNodeIP(e.Value, ""); err != nil {
				return fmt.Errorf("%s: %w", rayGenStartCmdEnv, err)
			}
		}
	}
	return nil
}

// ValidateRayZeroWorkerHeadStartArgs validates that containers[0].args (and
// KUBERAY_GEN_RAY_START_CMD when present) can be rewritten cleanly to bind
// --node-ip-address=127.0.0.2 and --dashboard-host=0.0.0.0.
func ValidateRayZeroWorkerHeadStartArgs(ctr *corev1.Container) error {
	_, _, err := findRayStartArgIndexWithValidator(ctr, RewriteRayStartLoopbackHead)
	if err != nil {
		return err
	}
	for _, e := range ctr.Env {
		if e.Name != rayGenStartCmdEnv {
			continue
		}
		if e.ValueFrom != nil {
			return fmt.Errorf("%s uses valueFrom, which cannot be rewritten for loopback head binding", rayGenStartCmdEnv)
		}
		if strings.TrimSpace(e.Value) != "" {
			if _, err := RewriteRayStartLoopbackHead(e.Value); err != nil {
				return fmt.Errorf("%s: %w", rayGenStartCmdEnv, err)
			}
		}
	}
	return nil
}

// FindRayStartArgIndex returns the index of the single containers[0].Args entry holding "ray start".
func FindRayStartArgIndex(ctr *corev1.Container) (int, error) {
	idx, _, err := findRayStartArgIndex(ctr)
	return idx, err
}

// FindRayZeroWorkerHeadStartArgIndex returns the index of the single containers[0].Args
// entry holding "ray start" validated for loopback 0-worker head rewriting.
func FindRayZeroWorkerHeadStartArgIndex(ctr *corev1.Container) (int, error) {
	idx, _, err := findRayStartArgIndexWithValidator(ctr, RewriteRayStartLoopbackHead)
	return idx, err
}

func findRayStartArgIndex(ctr *corev1.Container) (int, string, error) {
	return findRayStartArgIndexWithValidator(ctr, func(arg string) (string, error) {
		return RewriteRayStartNodeIP(arg, "")
	})
}

func findRayStartArgIndexWithValidator(ctr *corev1.Container, validate func(string) (string, error)) (int, string, error) {
	if ctr == nil || len(ctr.Args) == 0 {
		return -1, "", fmt.Errorf("Ray container has no args containing 'ray start'")
	}
	foundIdx := -1
	for i, arg := range ctr.Args {
		n, err := countRayStartInvocations(arg)
		if err != nil {
			return -1, "", fmt.Errorf("Ray container args[%d]: %w", i, err)
		}
		if n == 0 {
			continue
		}
		if n > 1 || foundIdx >= 0 {
			return -1, "", fmt.Errorf("Ray container args must contain exactly one 'ray start' invocation")
		}
		if _, err := validate(arg); err != nil {
			return -1, "", fmt.Errorf("Ray container args[%d]: %w", i, err)
		}
		foundIdx = i
	}
	if foundIdx < 0 {
		return -1, "", fmt.Errorf("Ray container args must contain exactly one 'ray start' invocation (found 0)")
	}
	return foundIdx, ctr.Args[foundIdx], nil
}

type shellToken struct {
	start    int
	end      int
	unquoted string
	isSep    bool
}

func tokenizeShellCommand(s string) ([]shellToken, error) {
	var tokens []shellToken
	n := len(s)
	i := 0
	for i < n {
		for i < n && (s[i] == ' ' || s[i] == '\t' || s[i] == '\r') {
			i++
		}
		if i >= n {
			break
		}
		c := s[i]
		if c == ';' || c == '\n' || c == '(' || c == ')' {
			tokens = append(tokens, shellToken{start: i, end: i + 1, unquoted: s[i : i+1], isSep: true})
			i++
			continue
		}
		if c == '&' || c == '|' {
			end := i + 1
			if end < n && s[end] == c {
				end++
			}
			tokens = append(tokens, shellToken{start: i, end: end, unquoted: s[i:end], isSep: true})
			i = end
			continue
		}
		start := i
		var b strings.Builder
		for i < n {
			ch := s[i]
			if ch == ' ' || ch == '\t' || ch == '\r' || ch == '\n' || ch == ';' || ch == '&' || ch == '|' || ch == '(' || ch == ')' {
				break
			}
			switch ch {
			case '$':
				if i+1 < n && s[i+1] == '(' {
					depth := 1
					b.WriteString("$(")
					i += 2
					for i < n && depth > 0 {
						sc := s[i]
						if sc == '\\' && i+1 < n {
							b.WriteByte(sc)
							b.WriteByte(s[i+1])
							i += 2
							continue
						}
						if sc == '(' {
							depth++
						} else if sc == ')' {
							depth--
						}
						b.WriteByte(sc)
						i++
					}
					if depth != 0 {
						return nil, fmt.Errorf("unterminated $(...) substitution in shell command")
					}
					continue
				}
				b.WriteByte(ch)
				i++
			case '\'':
				i++
				for i < n && s[i] != '\'' {
					b.WriteByte(s[i])
					i++
				}
				if i >= n {
					return nil, fmt.Errorf("unterminated single quote in shell command")
				}
				i++
			case '"':
				i++
				for i < n && s[i] != '"' {
					if s[i] == '\\' && i+1 < n {
						next := s[i+1]
						if next == '"' || next == '\\' || next == '$' || next == '`' || next == '\n' {
							b.WriteByte(next)
							i += 2
							continue
						}
					}
					b.WriteByte(s[i])
					i++
				}
				if i >= n {
					return nil, fmt.Errorf("unterminated double quote in shell command")
				}
				i++
			case '\\':
				if i+1 < n {
					b.WriteByte(s[i+1])
					i += 2
				} else {
					b.WriteByte(ch)
					i++
				}
			default:
				b.WriteByte(ch)
				i++
			}
		}
		tokens = append(tokens, shellToken{start: start, end: i, unquoted: b.String()})
	}
	return tokens, nil
}

func isShellEnvAssignment(word string) bool {
	eq := strings.IndexByte(word, '=')
	if eq <= 0 {
		return false
	}
	for i := 0; i < eq; i++ {
		c := word[i]
		if i == 0 && !(c == '_' || (c >= 'a' && c <= 'z') || (c >= 'A' && c <= 'Z')) {
			return false
		}
		if !(c == '_' || (c >= 'a' && c <= 'z') || (c >= 'A' && c <= 'Z') || (c >= '0' && c <= '9')) {
			return false
		}
	}
	return true
}

func findRayStartTokenIndices(tokens []shellToken) []int {
	var hits []int
	atCmdStart := true
	for i := 0; i < len(tokens); i++ {
		t := tokens[i]
		if t.isSep {
			atCmdStart = true
			continue
		}
		if !atCmdStart {
			continue
		}
		if isShellEnvAssignment(t.unquoted) || t.unquoted == "exec" {
			continue
		}
		atCmdStart = false
		if t.unquoted == "ray" && i+1 < len(tokens) && !tokens[i+1].isSep && tokens[i+1].unquoted == "start" {
			hits = append(hits, i)
		}
	}
	return hits
}

func countRayStartInvocations(cmd string) (int, error) {
	tokens, err := tokenizeShellCommand(cmd)
	if err != nil {
		return 0, err
	}
	return len(findRayStartTokenIndices(tokens)), nil
}

// RewriteRayStartNodeIP rewrites an existing --node-ip-address flag (either =val or space-separated,
// accepting empty, $MY_POD_IP, $(MY_POD_IP), ${MY_POD_IP}, or an exact vip match) to
// --node-ip-address=<vip>, or inserts it immediately after the single shell-word "ray start" token.
// Surrounding spacing and flags are preserved verbatim. Returns an error on != 1 "ray start",
// duplicate/malformed --node-ip-address, or a conflicting literal address.
func RewriteRayStartNodeIP(cmd, vip string) (string, error) {
	return rewriteRayStartFlag(cmd, rayNodeIPFlagName, rayNodeIPFlagPrefix, vip, func(val string) bool {
		return isAllowedRayNodeIPPlaceholder(val, vip)
	})
}

// RewriteRayStartLoopbackHead rewrites a single "ray start" invocation so a
// non-gang 0-worker KubeRay head binds --node-ip-address=127.0.0.2 and
// --dashboard-host=0.0.0.0, accepting empty, $MY_POD_IP placeholders,
// 127.0.0.1, 127.0.0.2, or localhost for --node-ip-address and rejecting
// conflicting literal values or duplicates.
func RewriteRayStartLoopbackHead(cmd string) (string, error) {
	withDash, err := rewriteRayStartFlag(cmd, rayDashboardHostFlagName, rayDashboardHostFlagPrefix, RayDefaultDashboardHost, func(val string) bool {
		return val == "" || val == RayDefaultDashboardHost
	})
	if err != nil {
		return "", err
	}
	return rewriteRayStartFlag(withDash, rayNodeIPFlagName, rayNodeIPFlagPrefix, RayZeroWorkerLoopbackIP, isAllowedRayZeroWorkerNodeIP)
}

func rewriteRayStartFlag(cmd, flagName, flagPrefix, targetVal string, allowed func(string) bool) (string, error) {
	tokens, err := tokenizeShellCommand(cmd)
	if err != nil {
		return "", err
	}
	hits := findRayStartTokenIndices(tokens)
	if len(hits) != 1 {
		return "", fmt.Errorf("expected exactly 1 'ray start' invocation, found %d", len(hits))
	}
	rayIdx := hits[0]
	startTok := tokens[rayIdx+1]
	flagSpanStart := -1
	flagSpanEnd := -1
	flagVal := ""
	for i := rayIdx + 2; i < len(tokens); i++ {
		t := tokens[i]
		if t.isSep {
			break
		}
		if strings.HasPrefix(t.unquoted, flagPrefix) {
			if flagSpanStart >= 0 {
				return "", fmt.Errorf("duplicate %s flag in 'ray start' command", flagName)
			}
			flagSpanStart = t.start
			flagSpanEnd = t.end
			flagVal = strings.TrimPrefix(t.unquoted, flagPrefix)
			continue
		}
		if t.unquoted == flagName {
			if flagSpanStart >= 0 {
				return "", fmt.Errorf("duplicate %s flag in 'ray start' command", flagName)
			}
			if i+1 >= len(tokens) || tokens[i+1].isSep {
				return "", fmt.Errorf("%s flag is missing its value", flagName)
			}
			flagSpanStart = t.start
			flagSpanEnd = tokens[i+1].end
			flagVal = tokens[i+1].unquoted
			i++
		}
	}
	replacement := flagPrefix + targetVal
	if flagSpanStart >= 0 {
		val := strings.TrimSpace(flagVal)
		if !allowed(val) {
			return "", fmt.Errorf("conflicting literal %s=%q in 'ray start' command", flagName, flagVal)
		}
		return cmd[:flagSpanStart] + replacement + cmd[flagSpanEnd:], nil
	}
	return cmd[:startTok.end] + " " + replacement + cmd[startTok.end:], nil
}

func isAllowedRayNodeIPPlaceholder(val, vip string) bool {
	switch val {
	case "", "$MY_POD_IP", "$(MY_POD_IP)", "${MY_POD_IP}":
		return true
	default:
		return vip != "" && val == vip
	}
}

func isAllowedRayZeroWorkerNodeIP(val string) bool {
	if isAllowedRayNodeIPPlaceholder(val, RayZeroWorkerLoopbackIP) {
		return true
	}
	return val == "127.0.0.1" || strings.EqualFold(val, "localhost")
}

func stripOuterQuotes(s string) string {
	if len(s) >= 2 && ((s[0] == '"' && s[len(s)-1] == '"') || (s[0] == '\'' && s[len(s)-1] == '\'')) {
		return s[1 : len(s)-1]
	}
	return s
}

func mergeStringMapsRay(base, override map[string]string) map[string]string {
	if len(base) == 0 && len(override) == 0 {
		return nil
	}
	out := make(map[string]string, len(base)+len(override))
	for k, v := range base {
		out[k] = v
	}
	for k, v := range override {
		out[k] = v
	}
	return out
}
