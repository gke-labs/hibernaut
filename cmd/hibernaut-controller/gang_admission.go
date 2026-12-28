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
	"maps"
	"net/netip"
	"path/filepath"
	"slices"
	"strconv"
	"strings"
	"time"

	appsv1 "k8s.io/api/apps/v1"
	batchv1 "k8s.io/api/batch/v1"
	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/api/meta"
	"k8s.io/apimachinery/pkg/api/resource"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/client-go/dynamic"
	"k8s.io/client-go/kubernetes"

	"github.com/ai-dynamo/snapshot/api/podcontract"
	"github.com/gke-labs/hibernaut/pkg/events"
	"github.com/gke-labs/hibernaut/pkg/gang"
	"github.com/gke-labs/hibernaut/pkg/gcsstore"
	"github.com/gke-labs/hibernaut/pkg/internalauth"
	"github.com/gke-labs/hibernaut/pkg/workload"
)

type gangRawPodShape struct {
	hadName      bool
	hadVolumes   bool
	hadInits     bool
	hadGrace     bool
	hadAliases   bool
	hadGates     bool
	hadGangStamp bool
}

func captureGangRawPodShape(pod *corev1.Pod) gangRawPodShape {
	if pod == nil {
		return gangRawPodShape{}
	}
	return gangRawPodShape{
		hadName:      strings.TrimSpace(pod.Name) != "",
		hadVolumes:   len(pod.Spec.Volumes) > 0,
		hadInits:     len(pod.Spec.InitContainers) > 0,
		hadGrace:     pod.Spec.TerminationGracePeriodSeconds != nil,
		hadAliases:   len(pod.Spec.HostAliases) > 0,
		hadGates:     len(pod.Spec.SchedulingGates) > 0,
		hadGangStamp: pod.Annotations != nil && strings.TrimSpace(pod.Annotations[gang.AnnGangID]) != "",
	}
}

const (
	annGangOrigEnv           = "hibernaut.gke.io/gang-orig-env"
	gangTerminatingGraceWait = 45 * time.Second
)

type gangSlotStatus int

const (
	gangSlotAlive gangSlotStatus = iota
	gangSlotDead
	gangSlotTerminatingActive
)

var gangTransportEnvDefaults = []struct {
	name         string
	value        string
	warnOverride bool
}{
	{name: "NCCL_SOCKET_IFNAME", value: "=hvn0", warnOverride: true},
	{name: "NCCL_SOCKET_FAMILY", value: "AF_INET", warnOverride: true},
	{name: "GLOO_SOCKET_IFNAME", value: "hvn0", warnOverride: true},
	{name: "OMPI_MCA_btl_tcp_if_include", value: "hvn0"},
	{name: "OMPI_MCA_oob_tcp_if_include", value: "hvn0"},
	{name: "PRTE_MCA_oob_tcp_if_include", value: "hvn0"},
}

var gangGPUTransportEnvDefaults = []struct {
	name         string
	value        string
	warnOverride bool
}{
	{name: "NCCL_NET", value: "Socket"},
	{name: "NCCL_NET_PLUGIN", value: "none"},
	{name: "NCCL_IB_DISABLE", value: "1", warnOverride: true},
	{name: "NCCL_NVLS_ENABLE", value: "0", warnOverride: true},
	{name: "NCCL_RAS_ENABLE", value: "0", warnOverride: true},
}

func gangTransportDefaultValue(name string) (string, bool) {
	for _, d := range gangTransportEnvDefaults {
		if d.name == name {
			return d.value, true
		}
	}
	for _, d := range gangGPUTransportEnvDefaults {
		if d.name == name {
			return d.value, true
		}
	}
	return "", false
}

type gangOrigSnapshot struct {
	Env         []corev1.EnvVar    `json:"env,omitempty"`
	HostAliases []corev1.HostAlias `json:"hostAliases,omitempty"`
}

func decodeGangOrigSnapshot(raw string) ([]corev1.EnvVar, []corev1.HostAlias) {
	raw = strings.TrimSpace(raw)
	if raw == "" {
		return nil, nil
	}
	if strings.HasPrefix(raw, "{") {
		var snap gangOrigSnapshot
		if err := json.Unmarshal([]byte(raw), &snap); err == nil {
			return snap.Env, snap.HostAliases
		}
		return nil, nil
	}
	var envs []corev1.EnvVar
	if err := json.Unmarshal([]byte(raw), &envs); err == nil {
		return envs, nil
	}
	return nil, nil
}

func encodeGangOrigSnapshot(envs []corev1.EnvVar, aliases []corev1.HostAlias) (string, bool) {
	if len(envs) == 0 && len(aliases) == 0 {
		return "", false
	}
	if len(aliases) == 0 {
		raw, err := json.Marshal(envs)
		if err != nil {
			return "", false
		}
		return string(raw), true
	}
	raw, err := json.Marshal(gangOrigSnapshot{Env: envs, HostAliases: aliases})
	if err != nil {
		return "", false
	}
	return string(raw), true
}

func collectDisplacedUserHostAliases(existing []corev1.HostAlias, vipCIDR netip.Prefix, spec *gang.Spec) []corev1.HostAlias {
	if len(existing) == 0 || !vipCIDR.IsValid() || spec == nil {
		return nil
	}
	added, err := gang.BuildHostAliases(spec.Size, vipCIDR, spec.Hostnames)
	if err != nil {
		return nil
	}
	addedNames := make(map[string]bool, len(added)*4)
	for _, a := range added {
		for _, h := range a.Hostnames {
			addedNames[strings.ToLower(strings.TrimSpace(h))] = true
		}
	}
	var displaced []corev1.HostAlias
	for _, ha := range existing {
		addr, pErr := netip.ParseAddr(strings.TrimSpace(ha.IP))
		inVIP := pErr == nil && addr.Unmap().Is4() && vipCIDR.Contains(addr.Unmap())
		nameOverlap := false
		if !inVIP {
			for _, h := range ha.Hostnames {
				if addedNames[strings.ToLower(strings.TrimSpace(h))] {
					nameOverlap = true
					break
				}
			}
		}
		if inVIP || nameOverlap {
			displaced = append(displaced, *ha.DeepCopy())
		}
	}
	return displaced
}

func restoreDisplacedUserHostAliases(kept, orig []corev1.HostAlias) []corev1.HostAlias {
	if len(orig) == 0 {
		return kept
	}
	origNamesByIP := make(map[string]map[string]bool, len(orig))
	for _, ha := range orig {
		ip := strings.TrimSpace(ha.IP)
		names := origNamesByIP[ip]
		if names == nil {
			names = make(map[string]bool, len(ha.Hostnames))
			origNamesByIP[ip] = names
		}
		for _, h := range ha.Hostnames {
			names[strings.ToLower(strings.TrimSpace(h))] = true
		}
	}
	out := make([]corev1.HostAlias, 0, len(orig)+len(kept))
	for _, ha := range orig {
		out = append(out, *ha.DeepCopy())
	}
	for _, ha := range kept {
		names, exists := origNamesByIP[strings.TrimSpace(ha.IP)]
		if !exists {
			out = append(out, ha)
			continue
		}
		var remaining []string
		for _, h := range ha.Hostnames {
			if !names[strings.ToLower(strings.TrimSpace(h))] {
				remaining = append(remaining, h)
			}
		}
		if len(remaining) > 0 {
			out = append(out, corev1.HostAlias{IP: ha.IP, Hostnames: remaining})
		}
	}
	return out
}

func (c *Controller) stripPass1GangSpecMutations(pod *corev1.Pod) {
	if pod == nil {
		return
	}
	hadPass1GangStamp := pod.Annotations != nil && strings.TrimSpace(pod.Annotations[gang.AnnGangID]) != ""
	if hadPass1GangStamp && len(pod.Spec.InitContainers) > 0 {
		kept := make([]corev1.Container, 0, len(pod.Spec.InitContainers))
		for i := range pod.Spec.InitContainers {
			if pod.Spec.InitContainers[i].Name == gang.InitContainerName {
				continue
			}
			kept = append(kept, pod.Spec.InitContainers[i])
		}
		pod.Spec.InitContainers = kept
	}
	origEnvs, origAliases := decodeGangOrigSnapshot(pod.Annotations[annGangOrigEnv])
	wasGangPass1 := hadPass1GangStamp || pod.Annotations[annGangOrigEnv] != ""
	if !wasGangPass1 && len(pod.Spec.Containers) > 0 {
		for _, e := range pod.Spec.Containers[0].Env {
			if e.Name == "HIBERNAUT_GANG_VIP" {
				wasGangPass1 = true
				break
			}
		}
	}
	if wasGangPass1 && len(pod.Spec.Containers) > 0 {
		var origByName map[string][]corev1.EnvVar
		if len(origEnvs) > 0 {
			origByName = make(map[string][]corev1.EnvVar, len(origEnvs))
			for _, oe := range origEnvs {
				origByName[oe.Name] = append(origByName[oe.Name], oe)
			}
		}
		c0 := &pod.Spec.Containers[0]
		var kept []corev1.EnvVar
		for _, e := range c0.Env {
			if defVal, isTransport := gangTransportDefaultValue(e.Name); isTransport {
				if origs := origByName[e.Name]; len(origs) > 0 {
					kept = append(kept, origs[0])
					origByName[e.Name] = origs[1:]
					continue
				}
				if e.ValueFrom == nil && e.Value == defVal {
					continue
				}
			}
			kept = append(kept, e)
		}
		c0.Env = kept
	}
	if pod.Annotations != nil {
		delete(pod.Annotations, annGangOrigEnv)
	}
	if len(pod.Spec.SchedulingGates) > 0 {
		var kept []corev1.PodSchedulingGate
		for _, g := range pod.Spec.SchedulingGates {
			if g.Name == gang.SchedulingGateRestore {
				continue
			}
			kept = append(kept, g)
		}
		pod.Spec.SchedulingGates = kept
	}
	// Strip VIP-CIDR hostAliases strictly when pass 1 stamped a gang (never for non-gang Pods
	// that carry user-defined hostAliases inside the VIP CIDR), and restore any displaced user aliases.
	if g := c.currentGang(); hadPass1GangStamp && g != nil && g.vipCIDR.IsValid() && (len(pod.Spec.HostAliases) > 0 || len(origAliases) > 0) {
		var kept []corev1.HostAlias
		for _, ha := range pod.Spec.HostAliases {
			addr, err := netip.ParseAddr(strings.TrimSpace(ha.IP))
			if err == nil && addr.Unmap().Is4() && g.vipCIDR.Contains(addr.Unmap()) {
				continue
			}
			kept = append(kept, ha)
		}
		pod.Spec.HostAliases = restoreDisplacedUserHostAliases(kept, origAliases)
	}
}

type gangAdmissionContext struct {
	spec                  *gang.Spec
	rec                   *gang.Record
	vip                   string
	mode                  string
	modeExplicit          bool
	holdTimeout           time.Duration
	holdTimeoutExplicit   bool
	restoreBarrierTimeout time.Duration
	fallbackPolicy        string
	specFP                string
	hibernautName         string
	logicalKey            string
	crossCluster          bool
	explicitWKey          bool
	hasGPU                bool
	gpuCount              int64
	addRestoreGate        bool
	slotTakeover          bool
	checkedDeadUID        string
	pendingSnapID         string
	pendingBucket         string
	warnings              []string
	origHadName           bool
	origHadVolumes        bool
	origHadInits          bool
	origHadGrace          bool
	origHadAliases        bool
	origHadGates          bool
	raySlotAllocated      bool
	rayAssignedName       string
	projectedLateAnns     map[string]string
}

func (gctx *gangAdmissionContext) lateMetadataAnnotations(rec *gang.Record, idx int) map[string]string {
	if gctx == nil {
		return nil
	}
	out := make(map[string]string, len(gctx.projectedLateAnns)+5)
	maps.Copy(out, gctx.projectedLateAnns)
	if gctx.fallbackPolicy != "" && out[workload.AnnotationFallbackPolicy] == "" {
		out[workload.AnnotationFallbackPolicy] = gctx.fallbackPolicy
	}
	if gctx.hibernautName != "" && out["hibernaut.gke.io/migration-name"] == "" {
		out["hibernaut.gke.io/migration-name"] = gctx.hibernautName
	}
	if gctx.logicalKey != "" && out[workload.AnnotationWorkloadKey] == "" {
		out[workload.AnnotationWorkloadKey] = gctx.logicalKey
	}
	snapID := gctx.pendingSnapID
	snapBucket := gctx.pendingBucket
	if rec != nil {
		if idx >= 0 && idx < rec.Size {
			if m := rec.Members[idx]; m != nil && m.SnapshotID != "" {
				if len(m.SnapshotID) > len(snapID) {
					snapID = m.SnapshotID
				}
				if len(m.SnapshotBucket) > len(snapBucket) {
					snapBucket = m.SnapshotBucket
				}
			}
		} else if idx < 0 {
			for _, m := range rec.Members {
				if m == nil {
					continue
				}
				if m.SnapshotID != "" {
					if len(m.SnapshotID) > len(snapID) {
						snapID = m.SnapshotID
					}
					if len(m.SnapshotBucket) > len(snapBucket) {
						snapBucket = m.SnapshotBucket
					}
				}
				if len(m.HibernautName) > len(out["hibernaut.gke.io/migration-name"]) {
					out["hibernaut.gke.io/migration-name"] = m.HibernautName
				}
				if len(m.LogicalKey) > len(out[workload.AnnotationWorkloadKey]) {
					out[workload.AnnotationWorkloadKey] = m.LogicalKey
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

type controllerGangReader struct {
	c             *Controller
	useGangClient bool
}

func (r controllerGangReader) kubeClient() kubernetes.Interface {
	if r.useGangClient {
		return r.c.gangKubeClient()
	}
	return r.c.webhookKubeClient()
}

func (r controllerGangReader) dynClient() dynamic.Interface {
	if r.useGangClient {
		return r.c.gangDynamicClient()
	}
	return r.c.webhookDynamicClient()
}

func (r controllerGangReader) GetPod(ctx context.Context, namespace, name string, wantUID types.UID) (*corev1.Pod, error) {
	if r.c == nil {
		return nil, fmt.Errorf("controller unavailable")
	}
	if cached := r.c.getCachedPodReadOnly(namespace, name); cached != nil && (wantUID == "" || cached.UID == wantUID) {
		return cached, nil
	}
	if kubeClient := r.kubeClient(); kubeClient != nil {
		return kubeClient.CoreV1().Pods(namespace).Get(ctx, name, metav1.GetOptions{})
	}
	return nil, fmt.Errorf("kubernetes client unavailable")
}

func (r controllerGangReader) GetJob(ctx context.Context, namespace, name string, wantUID types.UID) (*batchv1.Job, error) {
	if r.c == nil {
		return nil, fmt.Errorf("controller unavailable")
	}
	if cached := r.c.getCachedJobReadOnly(namespace, name); cached != nil && (wantUID == "" || cached.UID == wantUID) {
		return cached, nil
	}
	if kubeClient := r.kubeClient(); kubeClient != nil {
		return kubeClient.BatchV1().Jobs(namespace).Get(ctx, name, metav1.GetOptions{})
	}
	return nil, fmt.Errorf("kubernetes client unavailable")
}

func (r controllerGangReader) GetStatefulSet(ctx context.Context, namespace, name string, wantUID types.UID) (*appsv1.StatefulSet, error) {
	if r.c == nil {
		return nil, fmt.Errorf("controller unavailable")
	}
	if cached := r.c.getCachedStatefulSetReadOnly(namespace, name); cached != nil && (wantUID == "" || cached.UID == wantUID) {
		return cached, nil
	}
	if kubeClient := r.kubeClient(); kubeClient != nil {
		return kubeClient.AppsV1().StatefulSets(namespace).Get(ctx, name, metav1.GetOptions{})
	}
	return nil, fmt.Errorf("kubernetes client unavailable")
}

func (r controllerGangReader) getDynamic(ctx context.Context, gvr schema.GroupVersionResource, cached *unstructured.Unstructured, namespace, name string, wantUID types.UID) (*unstructured.Unstructured, error) {
	if r.c == nil {
		return nil, fmt.Errorf("controller unavailable")
	}
	if cached != nil && (wantUID == "" || cached.GetUID() == wantUID) {
		return cached, nil
	}
	if dynClient := r.dynClient(); dynClient != nil {
		return dynClient.Resource(gvr).Namespace(namespace).Get(ctx, name, metav1.GetOptions{})
	}
	return nil, fmt.Errorf("dynamic client unavailable")
}

func (r controllerGangReader) GetJobSet(ctx context.Context, namespace, name string, wantUID types.UID) (*unstructured.Unstructured, error) {
	var cached *unstructured.Unstructured
	if r.c != nil {
		cached = r.c.getCachedJobSetReadOnly(namespace, name)
	}
	return r.getDynamic(ctx, jobSetGVR, cached, namespace, name, wantUID)
}

func (r controllerGangReader) GetPyTorchJob(ctx context.Context, namespace, name string, wantUID types.UID) (*unstructured.Unstructured, error) {
	var cached *unstructured.Unstructured
	if r.c != nil {
		cached = r.c.getCachedPyTorchJobReadOnly(namespace, name)
	}
	return r.getDynamic(ctx, pyTorchJobGVR, cached, namespace, name, wantUID)
}

func (r controllerGangReader) GetTrainJob(ctx context.Context, namespace, name string, wantUID types.UID) (*unstructured.Unstructured, error) {
	var cached *unstructured.Unstructured
	if r.c != nil {
		cached = r.c.getCachedTrainJobReadOnly(namespace, name)
	}
	return r.getDynamic(ctx, trainJobGVR, cached, namespace, name, wantUID)
}

func (r controllerGangReader) GetLWS(ctx context.Context, namespace, name string, wantUID types.UID) (*unstructured.Unstructured, error) {
	var cached *unstructured.Unstructured
	if r.c != nil {
		cached = r.c.getCachedLWSReadOnly(namespace, name)
	}
	return r.getDynamic(ctx, lwsGVR, cached, namespace, name, wantUID)
}

func (c *Controller) isMultiPodGangCandidatePod(pod *corev1.Pod) bool {
	if pod == nil {
		return false
	}
	if strings.EqualFold(strings.TrimSpace(pod.Annotations[gang.AnnMultiNode]), "false") ||
		gang.HasIndependentTasks(pod.Annotations) {
		return false
	}
	if strings.TrimSpace(pod.Annotations["batch.kubernetes.io/job-completion-index"]) != "" ||
		strings.TrimSpace(pod.Labels["batch.kubernetes.io/job-completion-index"]) != "" ||
		strings.TrimSpace(pod.Labels[workload.LabelJobSetName]) != "" ||
		strings.TrimSpace(pod.Labels["trainer.kubeflow.org/trainjob-name"]) != "" ||
		strings.TrimSpace(pod.Labels[workload.LabelLWSName]) != "" {
		return true
	}
	owner := metav1.GetControllerOfNoCopy(pod)
	if owner == nil {
		return false
	}
	switch owner.Kind {
	case workload.KindJobSet, workload.KindTrainJob, workload.KindPyTorchJob, workload.KindLeaderWorkerSet:
		return true
	case workload.KindRayCluster, workload.KindRayJob:
		return c.multiNodeRayConfigured()
	default:
		return false
	}
}

func (c *Controller) validateGangMemberRuntimeClasses(pod *corev1.Pod, spec *gang.Spec) (string, string) {
	if unsup, reason := workload.PodHasUnsupportedRuntimeClass(pod, c.allowedRuntimeClasses); unsup {
		return workload.EventReasonRuntimeClassUnsupported, reason
	}
	if spec == nil {
		return "", ""
	}
	for i, tpl := range spec.MemberTemplates {
		if tpl == nil {
			continue
		}
		if unsup, reason := workload.PodHasUnsupportedRuntimeClass(tpl, c.allowedRuntimeClasses); unsup {
			label := cmp.Or(strings.TrimSpace(tpl.Name), fmt.Sprintf("member[%d]", i))
			return workload.EventReasonRuntimeClassUnsupported, fmt.Sprintf("Gang %s %s/%s member template %q refused: %s", spec.RootKind, spec.Namespace, spec.RootName, label, reason)
		}
	}
	if spec.HeadTemplatePod != nil {
		if unsup, reason := workload.PodHasUnsupportedRuntimeClass(spec.HeadTemplatePod, c.allowedRuntimeClasses); unsup {
			return workload.EventReasonRuntimeClassUnsupported, fmt.Sprintf("Gang %s %s/%s head template refused: %s", spec.RootKind, spec.Namespace, spec.RootName, reason)
		}
	}
	for i := range spec.RayGroups {
		g := &spec.RayGroups[i]
		synth := corev1.Pod{
			ObjectMeta: metav1.ObjectMeta{Namespace: spec.Namespace, Name: g.Name, Labels: g.TemplateLabels, Annotations: g.TemplateAnns},
			Spec:       g.TemplatePodSpec,
		}
		if unsup, reason := workload.PodHasUnsupportedRuntimeClass(&synth, c.allowedRuntimeClasses); unsup {
			return workload.EventReasonRuntimeClassUnsupported, fmt.Sprintf("Gang %s %s/%s group %q template refused: %s", spec.RootKind, spec.Namespace, spec.RootName, g.Name, reason)
		}
	}
	return "", ""
}

// validateNonRayGangMemberTemplates evaluates deterministic static bypass checks
// across all active member templates of an opted-in non-Ray gang so a single
// ineligible role cannot split cold-launch VIP rendezvous. It intentionally skips
// dynamic node-readiness probes and checks zero-GPU static eligibility only when
// the gang mixes GPU and 0-GPU roles.
func (c *Controller) validateNonRayGangMemberTemplates(
	rootKind, ns, rootName string,
	rootLabels, rootAnns map[string]string,
	templates []*corev1.Pod,
) (string, string) {
	if len(templates) == 0 {
		return "", ""
	}
	anyGPU := false
	anyZeroGPU := false
	for _, tpl := range templates {
		if tpl == nil {
			continue
		}
		if workload.PodRequestsGPUs(tpl) {
			anyGPU = true
		} else if len(tpl.Spec.Containers) > 0 {
			anyZeroGPU = true
		}
	}
	mixedGPUCPU := anyGPU && anyZeroGPU
	var cpuSel map[string]string
	if mixedGPUCPU {
		cpuSel = c.effectiveCPUAgentNodeSelector()
	}
	for i, tpl := range templates {
		if tpl == nil {
			continue
		}
		label := cmp.Or(strings.TrimSpace(tpl.Name), fmt.Sprintf("member[%d]", i))
		synth := *tpl
		synth.Namespace = cmp.Or(tpl.Namespace, ns)
		synth.Labels = mergeStringMaps(rootLabels, tpl.Labels)
		synth.Annotations = mergeStringMaps(rootAnns, tpl.Annotations, map[string]string{gang.AnnMultiNode: "true"})
		if podSpecUsesHostNamespaces(&synth.Spec) {
			return events.ReasonHostNamespaceUnsupported, fmt.Sprintf("Gang %s %s/%s member template %q uses host namespaces (hostNetwork, hostPID, or hostIPC); declining entire gang", rootKind, ns, rootName, label)
		}
		if isSlurm, detail := workload.IsSlurmPod(&synth); isSlurm {
			return events.ReasonSlurmUnsupported, fmt.Sprintf("Gang %s %s/%s member template %q declined (Slurm: %s); declining entire gang", rootKind, ns, rootName, label, detail)
		}
		if isBypass, reason := workload.PodRequiresSecurityBypass(&synth); isBypass {
			return events.ReasonPrivilegedUnsupported, fmt.Sprintf("Gang %s %s/%s member template %q declined (%s); declining entire gang", rootKind, ns, rootName, label, reason)
		}
		if isReserved, reason := workload.PodHasReservedHibernautMountOrVolume(&synth); isReserved {
			return events.ReasonPrivilegedUnsupported, fmt.Sprintf("Gang %s %s/%s member template %q declined (%s); declining entire gang", rootKind, ns, rootName, label, reason)
		}
		if unsup, reason := workload.PodHasUnsupportedRuntimeClass(&synth, c.allowedRuntimeClasses); unsup {
			return workload.EventReasonRuntimeClassUnsupported, fmt.Sprintf("Gang %s %s/%s member template %q refused: %s", rootKind, ns, rootName, label, reason)
		}
		if workload.PodRequestsTPUs(&synth) {
			return workload.EventReasonTPUUnsupported, fmt.Sprintf("Gang %s %s/%s member template %q requests google.com/tpu; declining entire gang", rootKind, ns, rootName, label)
		}
		if usesRDMA, detail := workload.PodUsesRDMA(&synth); usesRDMA {
			return workload.EventReasonRDMAUnsupported, fmt.Sprintf("Gang %s %s/%s member template %q uses RDMA (%s); declining entire gang", rootKind, ns, rootName, label, detail)
		}
		if trReason, trMsg := checkGangTransportAndVolumeGuards(&synth); trReason != "" {
			return trReason, fmt.Sprintf("Gang %s %s/%s member template %q declined (%s); declining entire gang", rootKind, ns, rootName, label, trMsg)
		}
		if mixedGPUCPU && !workload.PodRequestsGPUs(&synth) {
			if cpuBypass, cpuReason := workload.EvaluateZeroGPUStaticBypass(&synth, cpuSel); cpuBypass {
				return workload.EventReasonCPUOnlyUnsupported, fmt.Sprintf("Gang %s %s/%s member template %q declined (%s); declining entire gang", rootKind, ns, rootName, label, cpuReason)
			}
		}
	}
	return "", ""
}

// gangValidateOptIn performs read-only multi-node opt-in and safety validation before
// detectMultiPodDistributedWorkload without mutating pod, ConfigMap state, or GCS.
// It returns a non-nil error on transient resolver failures so admission rejects retryably
// rather than admitting a mixed gang.
func (c *Controller) gangValidateOptIn(ctx context.Context, pod *corev1.Pod, rawShape gangRawPodShape, isDryRun bool) (*gangAdmissionContext, error) {
	gctx, _, _, err := c.gangValidateOptInDetailed(ctx, pod, rawShape, isDryRun)
	return gctx, err
}

func (c *Controller) gangValidateOptInDetailed(ctx context.Context, pod *corev1.Pod, rawShape gangRawPodShape, isDryRun bool) (*gangAdmissionContext, *gang.Decline, bool, error) {
	if pod == nil || pod.Spec.HostNetwork || len(pod.Spec.Containers) == 0 {
		return nil, nil, false, nil
	}
	g, reason, permanent := c.currentGangState()
	if g == nil || !g.enabled {
		if reason != "" {
			optedIn := gang.IsMultiNodeOptedIn(pod.Annotations) && !gang.HasIndependentTasks(pod.Annotations)
			if !optedIn && !permanent && g != nil && g.registry != nil && c.isMultiPodGangCandidatePod(pod) {
				if rSpec, _, rErr := g.registry.Resolve(ctx, controllerGangReader{c: c}, pod); rErr != nil {
					if !apierrors.IsNotFound(rErr) && !meta.IsNoMatchError(rErr) {
						return nil, nil, false, fmt.Errorf("multi-node gang coordination is temporarily degraded (%s) and failed to resolve gang root workload: %w", reason, rErr)
					}
				} else if rSpec != nil && gang.IsMultiNodeOptedIn(pod.Annotations, rSpec.TemplateAnnotations, rSpec.RootAnnotations) &&
					!gang.HasIndependentTasks(pod.Annotations, rSpec.TemplateAnnotations, rSpec.RootAnnotations) {
					optedIn = true
				}
			}
			if optedIn {
				if !permanent {
					msg := fmt.Sprintf("Multi-node gang coordination is temporarily degraded pending startup preflight retry (%s); retry admission", reason)
					c.emitGangEvent(ctx, pod, nil, gang.ReasonDegraded, msg, isDryRun)
					return nil, nil, false, errors.New(msg)
				}
				msg := fmt.Sprintf("Multi-node gang coordination is disabled after startup preflight failure (%s); admitting pod unmutated", reason)
				c.emitGangEvent(ctx, pod, nil, gang.ReasonDegraded, msg, isDryRun)
				return nil, &gang.Decline{Reason: gang.ReasonDegraded, Message: msg}, true, nil
			}
		}
		return nil, nil, false, nil
	}
	spec, decline, err := g.registry.Resolve(ctx, controllerGangReader{c: c}, pod)
	if err != nil {
		isRayCandidate := c.multiNodeRayActive() && workload.IsRayClusterMemberPod(pod)
		retryableMultiPod := !meta.IsNoMatchError(err) && !apierrors.IsNotFound(err) && c.isMultiPodGangCandidatePod(pod)
		if gang.IsMultiNodeOptedIn(pod.Annotations) || (isRayCandidate && !meta.IsNoMatchError(err)) || retryableMultiPod {
			c.emitGangEvent(ctx, pod, nil, gang.ReasonOptInDeclined, fmt.Sprintf("Failed to resolve gang root workload: %v", err), isDryRun)
			return nil, nil, false, fmt.Errorf("failed to resolve gang root workload: %w", err)
		}
		return nil, nil, false, nil
	}
	if decline != nil {
		emitted := false
		rootOptedIn := spec != nil && gang.IsMultiNodeOptedIn(spec.TemplateAnnotations, spec.RootAnnotations)
		if !decline.NonMember && (gang.IsMultiNodeOptedIn(pod.Annotations) || rootOptedIn || decline.Reason == gang.ReasonConfigConflict || (spec != nil && spec.Elastic)) {
			emitted = c.emitGangEvent(ctx, pod, spec, decline.Reason, decline.Message, isDryRun)
		}
		return nil, decline, emitted, nil
	}
	if spec == nil {
		return nil, nil, false, nil
	}
	if spec.Elastic {
		msg := fmt.Sprintf("%s %s/%s enables elastic training, which is unsupported in multi-node gang mode", spec.RootKind, spec.Namespace, spec.RootName)
		c.emitGangEvent(ctx, pod, spec, gang.ReasonOptInDeclined, msg, isDryRun)
		return nil, &gang.Decline{Reason: gang.ReasonOptInDeclined, Message: msg}, true, nil
	}
	if !gang.IsMultiNodeOptedIn(pod.Annotations, spec.TemplateAnnotations, spec.RootAnnotations) {
		return nil, nil, false, nil
	}
	if gang.HasIndependentTasks(pod.Annotations, spec.TemplateAnnotations, spec.RootAnnotations) {
		msg := fmt.Sprintf("%s and %s cannot both be set to true", gang.AnnMultiNode, gang.AnnIndependentTasks)
		c.emitGangEvent(ctx, pod, spec, gang.ReasonConfigConflict, msg, isDryRun)
		return nil, &gang.Decline{Reason: gang.ReasonConfigConflict, Message: msg}, true, nil
	}

	rawMode := firstNonEmpty(pod.Annotations[gang.AnnGangMode], spec.TemplateAnnotations[gang.AnnGangMode], spec.RootAnnotations[gang.AnnGangMode])
	modeExplicit := strings.TrimSpace(rawMode) != ""
	mode, err := gang.ParseMode(rawMode)
	if err != nil {
		c.emitGangEvent(ctx, pod, spec, gang.ReasonConfigConflict, err.Error(), isDryRun)
		return nil, &gang.Decline{Reason: gang.ReasonConfigConflict, Message: err.Error()}, true, nil
	}
	var extraWarnings []string
	if !spec.SurvivorHold && mode == gang.ModeSurvivorHold {
		mode = gang.ModeFullGang
		extraWarnings = append(extraWarnings, fmt.Sprintf("%s does not support gang-mode=survivor-hold; overriding to full-gang", spec.RootKind))
	}
	rawTimeout := firstNonEmpty(pod.Annotations[gang.AnnGangHoldTimeout], spec.TemplateAnnotations[gang.AnnGangHoldTimeout], spec.RootAnnotations[gang.AnnGangHoldTimeout])
	holdTimeoutExplicit := strings.TrimSpace(rawTimeout) != ""
	holdTimeout, err := gang.ParseHoldTimeout(rawTimeout)
	if err != nil {
		c.emitGangEvent(ctx, pod, spec, gang.ReasonConfigConflict, err.Error(), isDryRun)
		return nil, &gang.Decline{Reason: gang.ReasonConfigConflict, Message: err.Error()}, true, nil
	}
	hasGPU := workload.PodRequestsGPUs(pod)
	gpuCount := workload.PodGPUCount(pod)
	if !holdTimeoutExplicit {
		_, cls := g.holdPolicy.ClassFor(true, hasGPU)
		holdTimeout = cls.HoldTimeout
	}
	rawBarrier := firstNonEmpty(pod.Annotations[gang.AnnGangRestoreBarrierTimeout], spec.TemplateAnnotations[gang.AnnGangRestoreBarrierTimeout], spec.RootAnnotations[gang.AnnGangRestoreBarrierTimeout])
	restoreBarrierTimeout, err := gang.ParseRestoreBarrierTimeoutWithDefault(rawBarrier, g.restoreBarrierTimeout)
	if err != nil {
		c.emitGangEvent(ctx, pod, spec, gang.ReasonConfigConflict, err.Error(), isDryRun)
		return nil, &gang.Decline{Reason: gang.ReasonConfigConflict, Message: err.Error()}, true, nil
	}

	if reason, msg := c.validateGangMemberRuntimeClasses(pod, spec); reason != "" {
		c.emitGangEvent(ctx, pod, spec, reason, msg, isDryRun)
		return nil, &gang.Decline{Reason: reason, Message: msg}, true, nil
	}
	if reason, msg := checkGangTransportAndVolumeGuards(pod); reason != "" {
		c.emitGangEvent(ctx, pod, spec, reason, msg, isDryRun)
		return nil, &gang.Decline{Reason: reason, Message: msg}, true, nil
	}
	if spec.IsRay() {
		if reason, msg := c.gangValidateRayWholeGangTemplates(spec); reason != "" {
			c.emitGangEvent(ctx, pod, spec, reason, msg, isDryRun)
			return nil, &gang.Decline{Reason: reason, Message: msg}, true, nil
		}
	} else if reason, msg := c.validateNonRayGangMemberTemplates(spec.RootKind, spec.Namespace, spec.RootName, spec.RootLabels, spec.RootAnnotations, spec.MemberTemplates); reason != "" {
		c.emitGangEvent(ctx, pod, spec, reason, msg, isDryRun)
		return nil, &gang.Decline{Reason: reason, Message: msg}, true, nil
	}
	if spec.IsRay() && pod.UID == "" {
		if startErr := gang.ValidateRayPodStartArgs(&pod.Spec.Containers[0]); startErr != nil {
			c.emitGangEvent(ctx, pod, spec, gang.ReasonConfigConflict, startErr.Error(), isDryRun)
			return nil, &gang.Decline{Reason: gang.ReasonConfigConflict, Message: startErr.Error()}, true, nil
		}
	}

	if spec.Size > gang.MaxMembersForCIDR(g.vipCIDR) {
		msg := fmt.Sprintf("Gang size %d exceeds VIP CIDR %s capacity (%d)", spec.Size, g.vipCIDR, gang.MaxMembersForCIDR(g.vipCIDR))
		c.emitGangEvent(ctx, pod, spec, gang.ReasonOptInDeclined, msg, isDryRun)
		return nil, &gang.Decline{Reason: gang.ReasonOptInDeclined, Message: msg}, true, nil
	}
	var vipStr string
	var hibName, logicalKey string
	if spec.Index >= 0 {
		vipAddr, vErr := gang.MemberVIP(g.vipCIDR, spec.Index)
		if vErr != nil {
			msg := fmt.Sprintf("Gang size %d exceeds VIP CIDR %s capacity", spec.Size, g.vipCIDR)
			c.emitGangEvent(ctx, pod, spec, gang.ReasonOptInDeclined, msg, isDryRun)
			return nil, &gang.Decline{Reason: gang.ReasonOptInDeclined, Message: msg}, true, nil
		}
		vipStr = vipAddr.String()
		hibName, _ = gangMemberIdentity(spec, spec.Index)
		logicalKey = c.gangMemberLogicalKey(spec, spec.Index)
	}
	cachedRec := c.getCachedGangRecord(spec.ID)
	var cachedGen uint64
	if cachedRec != nil {
		cachedGen = cachedRec.Gen
	}
	preflightLateAnns := map[string]string{
		"hibernaut.gke.io/migration-name": hibName,
		workload.AnnotationWorkloadKey:    logicalKey,
	}
	if metaErr := validateProjectedGangPodMetadata(pod, spec, g.vipCIDR, vipStr, projectedRayPrevHeadServices(cachedRec, spec), cachedGen, 0, preflightLateAnns); metaErr != nil {
		c.emitGangEvent(ctx, pod, spec, gang.ReasonOptInDeclined, metaErr.Error(), isDryRun)
		return nil, &gang.Decline{Reason: gang.ReasonOptInDeclined, Message: metaErr.Error()}, true, nil
	}

	mergedLabels := mergeStringMaps(mergeStringMaps(spec.RootLabels, spec.TemplateLabels), pod.Labels)
	mergedAnns := mergeStringMaps(mergeStringMaps(spec.RootAnnotations, spec.TemplateAnnotations), pod.Annotations)
	specFP := cmp.Or(strings.TrimSpace(spec.SpecFingerprint), workload.ComputePodSpecFingerprint(spec.RootKind, &pod.Spec))
	allWarnings := append(append([]string(nil), spec.Warnings...), extraWarnings...)
	return &gangAdmissionContext{
		spec:                  spec,
		vip:                   vipStr,
		mode:                  mode,
		modeExplicit:          modeExplicit,
		holdTimeout:           holdTimeout,
		holdTimeoutExplicit:   holdTimeoutExplicit,
		restoreBarrierTimeout: restoreBarrierTimeout,
		fallbackPolicy:        gangFallbackPolicy(pod, spec),
		specFP:                specFP,
		hibernautName:         hibName,
		logicalKey:            logicalKey,
		crossCluster:          hasCrossClusterMetadata(mergedLabels, mergedAnns),
		explicitWKey:          hasExplicitGangWKey(pod, spec),
		hasGPU:                hasGPU,
		gpuCount:              gpuCount,
		warnings:              allWarnings,
		origHadName:           rawShape.hadName,
		origHadVolumes:        rawShape.hadVolumes,
		origHadInits:          rawShape.hadInits,
		origHadGrace:          rawShape.hadGrace,
		origHadAliases:        rawShape.hadAliases,
		origHadGates:          rawShape.hadGates,
	}, nil, false, nil
}

func projectedRayPrevHeadServices(rec *gang.Record, spec *gang.Spec) []string {
	if rec == nil || spec == nil || !spec.IsRay() {
		return nil
	}
	if len(rec.PreviousHeadServiceNames) == 0 && strings.TrimSpace(rec.HeadServiceName) == strings.TrimSpace(spec.HeadServiceName) {
		return nil
	}
	scratch := &gang.Record{
		HeadServiceName:          rec.HeadServiceName,
		PreviousHeadServiceNames: append([]string(nil), rec.PreviousHeadServiceNames...),
		ChildRootName:            rec.ChildRootName,
		ChildRootUID:             rec.ChildRootUID,
	}
	gang.RecordRayHeadService(scratch, spec.ChildRootName, spec.ChildRootUID, spec.HeadServiceName)
	return scratch.PreviousHeadServiceNames
}

// projectedPrestopNonceLen covers "v1.<20-digit unixSec>.<32-hex rand>.<64-hex mac>".
const projectedPrestopNonceLen = 3 + 20 + 1 + 32 + 1 + 64

func jsonStringPayloadLen(s string) int {
	if s == "" {
		return 0
	}
	raw, err := json.Marshal(s)
	if err != nil || len(raw) < 2 {
		return len(s)
	}
	return len(raw) - 2
}

func validateProjectedGangPodMetadata(
	pod *corev1.Pod,
	spec *gang.Spec,
	vipCIDR netip.Prefix,
	vipStr string,
	prevHeadSvcs []string,
	gen uint64,
	actualDirBytes int,
	extraAnns ...map[string]string,
) error {
	if pod == nil || spec == nil {
		return nil
	}
	projectedAliases, aliasErr := gang.BuildHostAliases(spec.Size, vipCIDR, spec.Hostnames)
	if aliasErr != nil {
		return aliasErr
	}
	mergedAliases := gang.MergeHostAliases(pod.Spec.HostAliases, projectedAliases)
	if spec.IsRay() && len(prevHeadSvcs) > 0 && vipCIDR.IsValid() {
		if headVIP, err := gang.MemberVIP(vipCIDR, 0); err == nil {
			headVIPStr := headVIP.String()
			var extraNames []string
			for _, prevSvc := range prevHeadSvcs {
				extraNames = append(extraNames, gang.PodServiceHostnames(prevSvc, spec.Namespace, gang.DefaultClusterDomain)...)
			}
			if len(extraNames) > 0 {
				attached := false
				for i := range mergedAliases {
					if mergedAliases[i].IP == headVIPStr {
						mergedAliases[i].Hostnames = dedupTrimmedStrings(append(append([]string(nil), mergedAliases[i].Hostnames...), extraNames...)...)
						attached = true
						break
					}
				}
				if !attached {
					mergedAliases = append(mergedAliases, corev1.HostAlias{
						IP:        headVIPStr,
						Hostnames: dedupTrimmedStrings(extraNames...),
					})
				}
			}
		}
	}

	idx := max(0, spec.Index)
	if vipStr == "" && vipCIDR.IsValid() && spec.Size > 0 {
		if addr, err := gang.MemberVIP(vipCIDR, idx); err == nil {
			vipStr = addr.String()
		}
	}
	projAnns := make(map[string]string, len(pod.Annotations)+10)
	maps.Copy(projAnns, pod.Annotations)
	projAnns[gang.AnnGangID] = string(spec.ID)
	projAnns[gang.AnnGangIndex] = strconv.Itoa(idx)
	projAnns[gang.AnnGangSize] = strconv.Itoa(spec.Size)
	projAnns[gang.AnnGangVIP] = vipStr
	projAnns[gang.AnnGangGen] = strconv.FormatUint(max(uint64(1), gen), 10)
	if len(pod.Spec.Containers) > 0 {
		ctr := &pod.Spec.Containers[0]
		displacedAliases := collectDisplacedUserHostAliases(pod.Spec.HostAliases, vipCIDR, spec)
		var origEnvs []corev1.EnvVar
		for _, e := range ctr.Env {
			if _, isTransport := gangTransportDefaultValue(e.Name); isTransport {
				origEnvs = append(origEnvs, *e.DeepCopy())
			}
		}
		if encoded, ok := encodeGangOrigSnapshot(origEnvs, displacedAliases); ok {
			projAnns[annGangOrigEnv] = encoded
		} else {
			delete(projAnns, annGangOrigEnv)
		}
		if spec.IsRay() {
			projAnns[gang.AnnGangSlot] = workload.FormatRayGangSlotAnnotation(spec.RootKind, spec.RootName, spec.SlotGroup, idx)
			rayAddrTarget := ""
			if spec.Index == 0 {
				rayAddrTarget = vipStr
			}
			orig, _, _, _ := snapshotRayOrigCommand(ctr, rayAddrTarget)
			if raw, mErr := json.Marshal(orig); mErr == nil {
				projAnns[gang.AnnGangRayOrig] = string(raw)
			}
			_ = applyRayGhostLimitAnnotation(projAnns, spec.GhostLimitBytes)
		}
	}
	for _, extra := range extraAnns {
		for k, v := range extra {
			if v != "" && len(v) >= len(projAnns[k]) {
				projAnns[k] = v
			}
		}
	}
	if projAnns[workload.AnnotationFallbackPolicy] == "" {
		projAnns[workload.AnnotationFallbackPolicy] = workload.FallbackColdRestart
	}
	if projAnns["hibernaut.gke.io/migration-name"] == "" {
		if hibName, _ := gangMemberIdentity(spec, idx); hibName != "" {
			projAnns["hibernaut.gke.io/migration-name"] = hibName
		}
	}
	if projAnns[workload.AnnotationWorkloadKey] == "" && spec.WKey != "" {
		projAnns[workload.AnnotationWorkloadKey] = spec.WKey
	}
	if workload.PodRequestsGPUs(pod) {
		projAnns[podcontract.CuInterposeAnnotation] = "enabled"
		if tight, msg := inspectTightMemoryLimitAdvisory(pod); tight && len(msg) > len(projAnns[annMemoryLimitAdvisory]) {
			projAnns[annMemoryLimitAdvisory] = msg
		}
	}
	if len(pod.Spec.Containers) > 0 && len(pod.Spec.Containers[0].Command) == 0 {
		projAnns["hibernaut.gke.io/entrypoint-container"] = "true"
	}
	if len(projAnns[internalauth.AnnPrestopNonce]) < projectedPrestopNonceLen {
		projAnns[internalauth.AnnPrestopNonce] = strings.Repeat("0", projectedPrestopNonceLen)
	}
	if len(projAnns[internalauth.AnnPrestopAuth]) < len(internalauth.PrestopAuthHMACV1) {
		projAnns[internalauth.AnnPrestopAuth] = internalauth.PrestopAuthHMACV1
	}
	projAnns["hibernaut.gke.io/injected"] = "true"

	estDirBytes := gang.EstimateDirectiveBytes(spec.Size) +
		jsonStringPayloadLen(spec.WKey) +
		jsonStringPayloadLen(string(spec.ID)) +
		len(spec.HeadServiceName)
	for _, prevSvc := range prevHeadSvcs {
		estDirBytes += len(prevSvc)
	}
	dirBytes := max(estDirBytes, actualDirBytes)
	return gang.ValidatePodMetadataBudget(projAnns, mergedAliases, dirBytes)
}

func (c *Controller) classifyRecordedGangMemberPod(pod *corev1.Pod, podUID string) (gangSlotStatus, time.Duration) {
	if pod == nil {
		return gangSlotDead, 0
	}
	if podUID != "" && string(pod.UID) != podUID {
		return gangSlotDead, 0
	}
	if pod.Status.Phase == corev1.PodFailed || pod.Status.Phase == corev1.PodSucceeded {
		return gangSlotDead, 0
	}
	if isPodDisowned(pod) || strings.EqualFold(strings.TrimSpace(pod.Annotations[workload.AnnotationDisownedOnPreemption]), "true") {
		return gangSlotDead, 0
	}
	if pod.DeletionTimestamp != nil {
		deletedAt := pod.DeletionTimestamp.Time
		if pod.DeletionGracePeriodSeconds != nil && *pod.DeletionGracePeriodSeconds > 0 {
			deletedAt = deletedAt.Add(-time.Duration(*pod.DeletionGracePeriodSeconds) * time.Second)
		}
		elapsed := max(0, c.now().Sub(deletedAt))
		if pod.Status.Phase == corev1.PodRunning && elapsed < gangTerminatingGraceWait {
			return gangSlotTerminatingActive, elapsed
		}
		return gangSlotDead, elapsed
	}
	return gangSlotAlive, 0
}

// isRecordedGangMemberDeadCacheFirst trusts a synced Pod cache when the recorded Pod is
// still alive and UID-matched, and confirms any missing, replaced, terminating, or terminal
// verdict with a live GET on the gang client.
func (c *Controller) isRecordedGangMemberDeadCacheFirst(ctx context.Context, ns, podName, podUID string) (gangSlotStatus, time.Duration, error) {
	if strings.TrimSpace(podName) == "" {
		return gangSlotDead, 0, nil
	}
	if cached, synced := c.getCachedGangPodReadOnly(ns, podName); synced && cached != nil {
		if st, elapsed := c.classifyRecordedGangMemberPod(cached, podUID); st == gangSlotAlive {
			return st, elapsed, nil
		}
	}
	return c.isRecordedGangMemberDead(ctx, ns, podName, podUID)
}

// isRecordedGangMemberDead inspects the live API server Pod recorded for a gang slot.
// A non-disowned Running Pod terminating for less than gangTerminatingGraceWait returns
// gangSlotTerminatingActive so admission fails closed and retries instead of resetting the gang.
func (c *Controller) isRecordedGangMemberDead(ctx context.Context, ns, podName, podUID string) (gangSlotStatus, time.Duration, error) {
	if strings.TrimSpace(podName) == "" {
		return gangSlotDead, 0, nil
	}
	kubeClient := c.gangKubeClient()
	if kubeClient == nil {
		return gangSlotAlive, 0, fmt.Errorf("kubernetes client unavailable")
	}
	live, err := kubeClient.CoreV1().Pods(ns).Get(ctx, podName, metav1.GetOptions{})
	if err != nil {
		if apierrors.IsNotFound(err) {
			return gangSlotDead, 0, nil
		}
		return gangSlotAlive, 0, err
	}
	st, elapsed := c.classifyRecordedGangMemberPod(live, podUID)
	return st, elapsed, nil
}

func needsGangSeedOrRehydrate(rec *gang.Record, failPolicy bool, now time.Time) (bool, error) {
	if rec == nil {
		return true, nil
	}
	if rec.ClaimReleasePending {
		return false, newGangRetryableError("gang %s claim release is still pending; retry admission", rec.ID)
	}
	if rec.ClaimFenced {
		if rec.ClaimOpening {
			if failPolicy || workload.NormalizeFallbackPolicy(rec.FallbackPolicy) == workload.FallbackFail || !rec.CrossCluster {
				return false, newGangRetryableError("gang %s claim is fenced in opening state; retry admission", rec.ID)
			}
			if rec.ClaimExpiresUnix > 0 && rec.ClaimExpiresUnix > now.Unix() {
				return false, newGangRetryableError("gang %s claim is fenced in opening state until %d; retry admission", rec.ID, rec.ClaimExpiresUnix)
			}
			return true, nil
		}
		return true, nil
	}
	return false, nil
}

func applyGangAdmissionRecordConfig(rec *gang.Record, gctx *gangAdmissionContext) bool {
	if rec == nil || gctx == nil {
		return false
	}
	changed := false
	if gctx.modeExplicit && !rec.ModeExplicit {
		rec.ModeExplicit = true
		if gctx.mode != "" {
			rec.Mode = gctx.mode
		}
		changed = true
	}
	if gctx.holdTimeoutExplicit && !rec.HoldTimeoutExplicit {
		rec.HoldTimeoutExplicit = true
		if sec := int64(gctx.holdTimeout / time.Second); sec > 0 {
			rec.HoldTimeoutSec = sec
		}
		changed = true
	}
	if gctx.restoreBarrierTimeout > 0 {
		sec := int64(gctx.restoreBarrierTimeout / time.Second)
		if sec > 0 && rec.RestoreBarrierTimeoutSec == 0 {
			rec.RestoreBarrierTimeoutSec = sec
			changed = true
		}
	}
	if gctx.explicitWKey && !rec.ExplicitWKey {
		rec.ExplicitWKey = true
		changed = true
	}
	if gctx.fallbackPolicy != "" {
		if rec.FallbackPolicy == "" || (gctx.fallbackPolicy == workload.FallbackFail && rec.FallbackPolicy != workload.FallbackFail) {
			rec.FallbackPolicy = gctx.fallbackPolicy
			changed = true
		}
	}
	return changed
}

func resetAndSyncDirectiveRevs(rec *gang.Record) {
	if rec == nil {
		return
	}
	for _, m := range rec.Members {
		if m != nil {
			m.DirectiveRev = 0
			m.DirectiveHash = ""
		}
	}
	gang.SyncDirectiveRevs(rec)
}

func buildSeededGangRecord(
	prev, preparedSeed *gang.Record,
	genFloor uint64,
	spec *gang.Spec,
	vipCIDR string,
	gctx *gangAdmissionContext,
	now time.Time,
) (*gang.Record, error) {
	if preparedSeed != nil {
		if prev != nil && preparedSeed.Gen < prev.Gen {
			return nil, newGangRetryableError("gang %s hydrated gen %d is older than local gen %d; retry admission", spec.ID, preparedSeed.Gen, prev.Gen)
		}
		if prev != nil && prev.ClaimOpening && preparedSeed.Gen <= prev.Gen {
			return nil, newGangRetryableError("gang %s cannot warm-reseed opening gen %d; retry admission", spec.ID, preparedSeed.Gen)
		}
		next := preparedSeed.Clone()
		if gctx.explicitWKey {
			next.ExplicitWKey = true
		}
		if prev != nil && next.Gen == prev.Gen {
			maxPrevRev := prev.Rev
			for _, m := range prev.Members {
				if m != nil && m.DirectiveRev > maxPrevRev {
					maxPrevRev = m.DirectiveRev
				}
			}
			next.Rev = max(next.Rev, maxPrevRev+1)
			resetAndSyncDirectiveRevs(next)
		}
		return next, nil
	}
	next := gang.NewRecord(spec, vipCIDR, gctx.mode, gctx.holdTimeout, gctx.specFP, gctx.crossCluster, now)
	if gctx.explicitWKey {
		next.ExplicitWKey = true
	}
	if prev != nil {
		next.Gen = max(prev.Gen+1, genFloor)
	} else {
		next.Gen = max(uint64(1), genFloor)
	}
	resetAndSyncDirectiveRevs(next)
	return next, nil
}

func (c *Controller) checkDuplicateLiveGangWKey(ctx context.Context, pod *corev1.Pod, gctx *gangAdmissionContext, isDryRun bool) error {
	if c == nil || gctx == nil || gctx.spec == nil {
		return nil
	}
	spec := gctx.spec
	if strings.TrimSpace(spec.WKey) == "" || (!gctx.explicitWKey && !gctx.crossCluster) {
		return nil
	}
	records, err := c.listAllGangRecords(ctx)
	if err != nil {
		return newGangRetryableError("check duplicate gang workload key %s: %w", spec.WKey, err)
	}
	wantNormWKey := gcsstore.SanitizeLogicalKey(spec.WKey)
	if wantNormWKey == "" {
		return nil
	}
	for _, other := range records {
		if other == nil || other.ID == string(spec.ID) || other.Namespace != spec.Namespace || gcsstore.SanitizeLogicalKey(other.WKey) != wantNormWKey {
			continue
		}
		rs, rsErr := c.resolveGangRootStateForRecord(ctx, specFromRecord(other), other)
		if rsErr != nil {
			return newGangRetryableError("check live owner of gang workload key %s (%s/%s): %w", spec.WKey, other.RootKind, other.RootName, rsErr)
		}
		if rs.Exists && !rs.Deleted && !rs.Completed && !rs.Failed {
			msg := fmt.Sprintf("Gang workload key %q is already in use by live %s %s/%s (gang %s); two simultaneously live roots cannot share one workload key",
				spec.WKey, other.RootKind, other.Namespace, other.RootName, other.ID)
			c.emitGangEvent(ctx, pod, spec, gang.ReasonConfigConflict, msg, isDryRun)
			return &gangConflictAdmissionError{msg: msg}
		}
	}
	return nil
}

func (c *Controller) prepareGangSeedOutsideLock(ctx context.Context, gctx *gangAdmissionContext, pod *corev1.Pod, isNew bool) (*gang.Record, string, string, string, uint64, error) {
	res, err := c.prepareGangSeedOutsideLockResult(ctx, gctx, pod, isNew)
	return res.rec, res.pendingSnapID, res.pendingBucket, res.warn, res.genFloor, err
}

func (c *Controller) prepareGangSeedOutsideLockResult(ctx context.Context, gctx *gangAdmissionContext, pod *corev1.Pod, isNew bool) (gangHydrationResult, error) {
	if isNew {
		if dupErr := c.checkDuplicateLiveGangWKey(ctx, pod, gctx, false); dupErr != nil {
			return gangHydrationResult{}, dupErr
		}
		if capErr := c.checkGangShardAdmitCapacity(ctx, gctx.spec.ID, gctx.spec.Size); capErr != nil {
			var scErr *gangStateCapacityError
			if errors.As(capErr, &scErr) {
				c.emitGangEvent(ctx, pod, gctx.spec, gang.ReasonStateCapacityExceeded, scErr.Error(), false)
			}
			return gangHydrationResult{}, capErr
		}
		if gctx.explicitWKey {
			if resErr := c.reserveExplicitGangWKey(ctx, pod, gctx.spec); resErr != nil {
				return gangHydrationResult{}, resErr
			}
		}
	}
	if !gctx.crossCluster {
		return gangHydrationResult{}, nil
	}
	res, err := c.hydrateGangFromBucketSingleflightResult(ctx, pod, gctx.spec, gctx.mode, gctx.holdTimeout, gctx.specFP, false, gctx.lateMetadataAnnotations(nil, gctx.spec.Index))
	if err != nil {
		var conflictErr *gangConflictAdmissionError
		if errors.As(err, &conflictErr) {
			// Emit once here (outside CAS and singleflight) so duplicate-key,
			// reservation, and metadata-decline conflicts are never double-emitted.
			c.emitGangEvent(ctx, pod, gctx.spec, gang.ReasonConfigConflict, conflictErr.Error(), false)
			return gangHydrationResult{}, conflictErr
		}
		return gangHydrationResult{}, err
	}
	if res.rec != nil && pod != nil {
		if g := c.currentGang(); g != nil {
			if metaErr := validateProjectedGangPodMetadata(
				pod, gctx.spec, g.vipCIDR, gctx.vip,
				projectedRayPrevHeadServices(res.rec, gctx.spec), res.rec.Gen, 0,
				gctx.lateMetadataAnnotations(res.rec, gctx.spec.Index),
			); metaErr != nil {
				c.emitGangEvent(ctx, pod, gctx.spec, gang.ReasonOptInDeclined, metaErr.Error(), false)
				if gctx.spec.IsRay() {
					return gangHydrationResult{genFloor: res.genFloor}, &raySlotDeclineError{reason: gang.ReasonOptInDeclined, message: metaErr.Error()}
				}
				return gangHydrationResult{genFloor: res.genFloor}, &gangConflictAdmissionError{msg: metaErr.Error()}
			}
		}
	}
	return res, nil
}

func (c *Controller) handleGangAdmitCapacityError(
	ctx context.Context,
	pod *corev1.Pod,
	spec *gang.Spec,
	preparedSeed *gang.Record,
	attemptedNewInsert bool,
	seedLeaseKey string,
	err error,
) {
	var scErr *gangStateCapacityError
	if !errors.As(err, &scErr) {
		return
	}
	c.emitGangEvent(ctx, pod, spec, gang.ReasonStateCapacityExceeded, scErr.Error(), false)
	if !attemptedNewInsert || preparedSeed == nil || !preparedSeed.HasActiveClaim() {
		return
	}
	if c.leaderElectionEnabled.Load() {
		c.log.Info("Leaving gang claim to expire after shard capacity rejection; exclusive absence cannot be guaranteed across replicas",
			"gang", spec.ID, "wkey", spec.WKey, "claimGen", preparedSeed.ClaimGen, "claimEpoch", preparedSeed.ClaimEpoch)
		return
	}
	g := c.currentGang()
	finishRollback, exclusive := g.beginExclusiveGangSeedRollback(seedLeaseKey)
	if !exclusive {
		c.log.Info("Leaving gang claim intact after shard capacity rejection; concurrent local seeder active",
			"gang", spec.ID, "wkey", spec.WKey, "claimGen", preparedSeed.ClaimGen, "claimEpoch", preparedSeed.ClaimEpoch)
		return
	}
	defer finishRollback()
	rCtx, rCancel := context.WithTimeout(context.WithoutCancel(ctx), 5*time.Second)
	defer rCancel()
	live, gErr := c.getGangRecord(rCtx, spec.ID)
	if gErr != nil || live != nil {
		c.log.Info("Leaving gang claim intact after shard capacity rejection; record absence not confirmed",
			"gang", spec.ID, "wkey", spec.WKey, "present", live != nil, "error", gErr)
		return
	}
	if _, rErr := c.releaseGangClaimCAS(rCtx, preparedSeed); rErr != nil {
		c.log.Info("Failed to release gang claim after shard capacity rejection", "gang", spec.ID, "wkey", spec.WKey, "error", rErr.Error())
	}
}

func (c *Controller) rollbackUnadoptedGangClaimOnConflict(
	ctx context.Context,
	spec *gang.Spec,
	preparedSeed *gang.Record,
	preparedClaimedFresh bool,
	seedLeaseKey string,
) {
	if !preparedClaimedFresh || spec == nil || preparedSeed == nil || !preparedSeed.HasActiveClaim() {
		return
	}
	if c.leaderElectionEnabled.Load() {
		c.log.Info("Leaving gang claim to expire after admission conflict; exclusive absence cannot be guaranteed across replicas",
			"gang", spec.ID, "wkey", spec.WKey, "claimGen", preparedSeed.ClaimGen, "claimEpoch", preparedSeed.ClaimEpoch)
		return
	}
	g := c.currentGang()
	finishRollback, exclusive := g.beginExclusiveGangSeedRollback(seedLeaseKey)
	if !exclusive {
		c.log.Info("Leaving gang claim intact after admission conflict; concurrent local seeder active",
			"gang", spec.ID, "wkey", spec.WKey, "claimGen", preparedSeed.ClaimGen, "claimEpoch", preparedSeed.ClaimEpoch)
		return
	}
	defer finishRollback()
	rCtx, rCancel := context.WithTimeout(context.WithoutCancel(ctx), 5*time.Second)
	defer rCancel()
	live, gErr := c.getGangRecord(rCtx, spec.ID)
	if gErr != nil {
		c.log.Info("Leaving gang claim intact after admission conflict; local record recheck failed",
			"gang", spec.ID, "wkey", spec.WKey, "error", gErr)
		return
	}
	if live != nil {
		sameClaim := live.ClaimGen == preparedSeed.ClaimGen &&
			live.ClaimEpoch == preparedSeed.ClaimEpoch &&
			strings.TrimSpace(live.ClaimClusterID) == strings.TrimSpace(preparedSeed.ClaimClusterID)
		if live.Size == spec.Size || sameClaim {
			c.log.Info("Leaving gang claim intact after admission conflict; local record may own or adopt claim",
				"gang", spec.ID, "wkey", spec.WKey, "liveSize", live.Size, "specSize", spec.Size, "sameClaim", sameClaim)
			return
		}
	}
	if _, rErr := c.releaseGangClaimCAS(rCtx, preparedSeed); rErr != nil {
		c.log.Info("Failed to release gang claim after admission conflict", "gang", spec.ID, "wkey", spec.WKey, "error", rErr.Error())
	}
}

func validateGangAdmitSize(rec *gang.Record, spec *gang.Spec) *gangConflictAdmissionError {
	if rec == nil || spec == nil {
		return nil
	}
	if rec.Size != spec.Size || spec.Index < 0 || spec.Index >= rec.Size {
		return &gangConflictAdmissionError{
			msg: fmt.Sprintf("gang %s (%s %s/%s) size or index mismatch (recorded size=%d, requested size=%d, index=%d); in-place resizing is unsupported, recreate the workload",
				rec.ID, spec.RootKind, spec.Namespace, spec.RootName, rec.Size, spec.Size, spec.Index),
		}
	}
	return nil
}

// gangCommitAdmit persists gang admission state (performing cross-cluster hydration and claim
// outside mutateGangRecord via per-WKey singleflight when a seed or rehydration is needed) and
// stamps controller-owned annotations and env vars on pod. Call strictly after all downstream
// admission bypass guards succeed.
// Returns a non-nil error on transient store/GCS/API errors so admission fails closed and retries.
func (c *Controller) gangCommitAdmit(ctx context.Context, gctx *gangAdmissionContext, pod *corev1.Pod, wasInjectedPass1, isDryRun bool) error {
	if gctx == nil || pod == nil {
		return nil
	}
	spec := gctx.spec
	if !gctx.explicitWKey && hasExplicitGangWKey(pod, spec) {
		gctx.explicitWKey = true
	}
	now := c.now()

	existing, err := c.getGangRecord(ctx, spec.ID)
	if err != nil {
		return fmt.Errorf("gang state store unavailable during admission: %w", err)
	}
	checkedDeadUID := gctx.checkedDeadUID
	if !gctx.raySlotAllocated && !wasInjectedPass1 && existing != nil {
		if m := existing.Members[spec.Index]; m != nil && m.PodUID != "" && string(pod.UID) == "" {
			slotStatus, termElapsed, dErr := c.isRecordedGangMemberDead(ctx, cmp.Or(m.Namespace, spec.Namespace), m.PodName, m.PodUID)
			if dErr != nil {
				return fmt.Errorf("failed to inspect existing gang member pod %s: %w", m.PodName, dErr)
			}
			if slotStatus == gangSlotTerminatingActive {
				return fmt.Errorf("gang member %d pod %s is still terminating (%s elapsed); retry admission once cut enters Cutting or pod exits", spec.Index, m.PodName, termElapsed.Round(time.Second))
			}
			if slotStatus == gangSlotDead {
				checkedDeadUID = m.PodUID
			}
		}
	}

	admitCommit, hasAdmitCommit, commitProbeErr := c.reconcileCommittedSnapshotForMember(ctx, existing, spec.Index, "admission")
	if commitProbeErr != nil {
		return fmt.Errorf("failed to inspect gang member %d committed snapshot during admission: %w", spec.Index, commitProbeErr)
	}
	gangCtrl := c.currentGang()
	if gangCtrl == nil || !gangCtrl.enabled {
		return fmt.Errorf("multi-node coordination is disabled")
	}
	var existingGen uint64
	if existing != nil {
		existingGen = existing.Gen
	}
	if metaErr := validateProjectedGangPodMetadata(pod, spec, gangCtrl.vipCIDR, gctx.vip, projectedRayPrevHeadServices(existing, spec), existingGen, 0, gctx.lateMetadataAnnotations(existing, spec.Index)); metaErr != nil {
		c.emitGangEvent(ctx, pod, spec, gang.ReasonOptInDeclined, metaErr.Error(), isDryRun)
		return &gangConflictAdmissionError{msg: metaErr.Error()}
	}
	suspendedRetention := c.effectiveGangUnclaimedTTL()

	admitEv := gang.Event{
		Kind:          gang.EventAdmit,
		Index:         spec.Index,
		PodUID:        string(pod.UID),
		PodName:       pod.Name,
		Namespace:     pod.Namespace,
		HibernautName: gctx.hibernautName,
		LogicalKey:    gctx.logicalKey,
		HasGPU:        gctx.hasGPU,
		GPUCount:      gctx.gpuCount,
	}
	failPolicy := workload.NormalizeFallbackPolicy(gctx.fallbackPolicy) == workload.FallbackFail || isGangFallbackPolicyFail(pod, spec)
	var rec *gang.Record
	if isDryRun {
		needSeed, fenceErr := needsGangSeedOrRehydrate(existing, failPolicy, now)
		if fenceErr != nil {
			return fenceErr
		}
		if sizeErr := validateGangAdmitSize(existing, spec); sizeErr != nil {
			c.emitGangEvent(ctx, pod, spec, gang.ReasonConfigConflict, sizeErr.Error(), true)
			return sizeErr
		}
		if !needSeed {
			rec = existing.Clone()
		} else {
			if existing == nil {
				if dupErr := c.checkDuplicateLiveGangWKey(ctx, pod, gctx, true); dupErr != nil {
					return dupErr
				}
			}
			var (
				seeded   *gang.Record
				genFloor uint64
			)
			if gctx.crossCluster {
				var pSnap, pBkt, hWarn string
				var hErr error
				seeded, pSnap, pBkt, hWarn, genFloor, hErr = c.hydrateGangFromBucket(ctx, pod, spec, gctx.mode, gctx.holdTimeout, gctx.specFP, true, gctx.lateMetadataAnnotations(nil, spec.Index))
				if hErr != nil {
					return hErr
				}
				gctx.pendingSnapID = pSnap
				gctx.pendingBucket = pBkt
				if hWarn != "" {
					gctx.warnings = append(gctx.warnings, hWarn)
				}
			}
			var bErr error
			rec, bErr = buildSeededGangRecord(existing, seeded, genFloor, spec, gangCtrl.vipCIDR.String(), gctx, now)
			if bErr != nil {
				return bErr
			}
		}
		if sizeErr := validateGangAdmitSize(rec, spec); sizeErr != nil {
			c.emitGangEvent(ctx, pod, spec, gang.ReasonConfigConflict, sizeErr.Error(), true)
			return sizeErr
		}
		applyGangAdmissionRecordConfig(rec, gctx)
		if hasAdmitCommit {
			_, _ = applyDiscoveredGangCommit(rec, admitCommit, suspendedRetention, now)
		}
		if !wasInjectedPass1 || needSeed {
			prev := rec.Members[spec.Index]
			gctx.slotTakeover = prev == nil || prev.PodUID == "" || (string(pod.UID) != "" && prev.PodUID == string(pod.UID)) || (checkedDeadUID != "" && prev.PodUID == checkedDeadUID)
			ev := admitEv
			if checkedDeadUID != "" && prev != nil && prev.PodUID == checkedDeadUID {
				ev.ReplaceDeadSlot = true
			}
			_, res := gang.Advance(rec, ev, now)
			if !res.Accepted {
				msg := fmt.Sprintf("gang %s (%s %s/%s) rejected admission of member %d in phase %s: %s",
					rec.ID, spec.RootKind, spec.Namespace, spec.RootName, spec.Index, rec.Phase, cmp.Or(res.Reason, "not accepted"))
				c.emitGangEvent(ctx, pod, spec, gang.ReasonConfigConflict, msg, true)
				return &gangConflictAdmissionError{msg: msg}
			}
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
			fanOut             bool
			adoptedCommit      bool
			slotTakeover       bool
			pendingSnap        string
			pendingBkt         string
			hWarn              string
			admitConflictMsg   string
			didMutate          bool
			mErr               error
		)
		defer func() {
			if seedLeaseKey != "" {
				gangCtrl.releaseGangSeedLease(seedLeaseKey)
			}
		}()
		needSeed, fenceErr := needsGangSeedOrRehydrate(existing, failPolicy, now)
		if fenceErr != nil {
			return fenceErr
		}
		if sizeErr := validateGangAdmitSize(existing, spec); sizeErr != nil {
			c.emitGangEvent(ctx, pod, spec, gang.ReasonConfigConflict, sizeErr.Error(), false)
			return sizeErr
		}
		if needSeed {
			seedLeaseKey, mErr = gangCtrl.acquireGangSeedLease(ctx, spec.ID)
			if mErr != nil {
				return fmt.Errorf("failed to persist gang admission state: %w", mErr)
			}
			var prep gangHydrationResult
			prep, mErr = c.prepareGangSeedOutsideLockResult(ctx, gctx, pod, existing == nil)
			if mErr != nil {
				var conflictErr *gangConflictAdmissionError
				if errors.As(mErr, &conflictErr) {
					return conflictErr
				}
				return fmt.Errorf("failed to persist gang admission state: %w", mErr)
			}
			preparedSeed, preparedSnap, preparedBkt, preparedWarn, preparedGenFloor, preparedClaimFresh = prep.rec, prep.pendingSnapID, prep.pendingBucket, prep.warn, prep.genFloor, prep.claimedFresh
			havePrepared = true
			preparedForNew = existing == nil
		}
		for attempt := 0; attempt < 2; attempt++ {
			rec, didMutate, mErr = c.mutateGangRecord(ctx, spec.ID, func(cur *gang.Record) (*gang.Record, bool, error) {
				fanOut = false
				adoptedCommit = false
				slotTakeover = false
				pendingSnap = ""
				pendingBkt = ""
				hWarn = ""
				admitConflictMsg = ""
				attemptedNewInsert = false
				replacedFenced = nil
				created := false
				curNeedSeed, curFenceErr := needsGangSeedOrRehydrate(cur, failPolicy, now)
				if curFenceErr != nil {
					return nil, false, curFenceErr
				}
				if sizeErr := validateGangAdmitSize(cur, spec); sizeErr != nil {
					admitConflictMsg = sizeErr.Error()
					return nil, false, sizeErr
				}
				if curNeedSeed {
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
						pendingSnap = preparedSnap
						pendingBkt = preparedBkt
					}
					hWarn = preparedWarn
					created = true
				}
				if sizeErr := validateGangAdmitSize(cur, spec); sizeErr != nil {
					admitConflictMsg = sizeErr.Error()
					return nil, false, sizeErr
				}
				cfgChanged := applyGangAdmissionRecordConfig(cur, gctx)
				if hasAdmitCommit {
					if cc, _ := applyDiscoveredGangCommit(cur, admitCommit, suspendedRetention, now); cc {
						adoptedCommit = true
						fanOut = true
					}
				}
				if wasInjectedPass1 && !created {
					return cur, adoptedCommit || cfgChanged, nil
				}
				prev := cur.Members[spec.Index]
				slotTakeover = prev == nil || prev.PodUID == "" || (string(pod.UID) != "" && prev.PodUID == string(pod.UID)) || (checkedDeadUID != "" && prev.PodUID == checkedDeadUID)
				ev := admitEv
				if checkedDeadUID != "" && prev != nil && prev.PodUID == checkedDeadUID {
					ev.ReplaceDeadSlot = true
				}
				changed, res := gang.Advance(cur, ev, now)
				if !res.Accepted {
					msg := fmt.Sprintf("gang %s (%s %s/%s) rejected admission of member %d in phase %s: %s",
						cur.ID, spec.RootKind, spec.Namespace, spec.RootName, spec.Index, cur.Phase, cmp.Or(res.Reason, "not accepted"))
					admitConflictMsg = msg
					return nil, false, &gangConflictAdmissionError{msg: msg}
				}
				fanOut = fanOut || res.NeedsFanOut
				return cur, created || cfgChanged || adoptedCommit || changed, nil
			})
			if errors.Is(mErr, errGangNeedsHydration) && attempt == 0 {
				if seedLeaseKey == "" {
					seedLeaseKey, mErr = gangCtrl.acquireGangSeedLease(ctx, spec.ID)
					if mErr != nil {
						return fmt.Errorf("failed to persist gang admission state: %w", mErr)
					}
				}
				var prep gangHydrationResult
				prep, mErr = c.prepareGangSeedOutsideLockResult(ctx, gctx, pod, true)
				if mErr != nil {
					var conflictErr *gangConflictAdmissionError
					if errors.As(mErr, &conflictErr) {
						c.rollbackUnadoptedGangClaimOnConflict(ctx, spec, preparedSeed, preparedClaimFresh, seedLeaseKey)
						return conflictErr
					}
					return fmt.Errorf("failed to persist gang admission state: %w", mErr)
				}
				preparedSeed, preparedSnap, preparedBkt, preparedWarn, preparedGenFloor, preparedClaimFresh = prep.rec, prep.pendingSnapID, prep.pendingBucket, prep.warn, prep.genFloor, prep.claimedFresh
				havePrepared = true
				preparedForNew = true
				continue
			}
			break
		}
		if mErr != nil || rec == nil {
			if admitConflictMsg != "" {
				c.emitGangEvent(ctx, pod, spec, gang.ReasonConfigConflict, admitConflictMsg, false)
			}
			var conflictErr *gangConflictAdmissionError
			if errors.As(mErr, &conflictErr) {
				c.rollbackUnadoptedGangClaimOnConflict(ctx, spec, preparedSeed, preparedClaimFresh, seedLeaseKey)
				return conflictErr
			}
			c.handleGangAdmitCapacityError(ctx, pod, spec, preparedSeed, attemptedNewInsert, seedLeaseKey, mErr)
			return fmt.Errorf("failed to persist gang admission state: %w", mErr)
		}
		gctx.slotTakeover = slotTakeover
		if pendingSnap != "" {
			gctx.pendingSnapID = pendingSnap
			gctx.pendingBucket = pendingBkt
		}
		if hWarn != "" {
			gctx.warnings = append(gctx.warnings, hWarn)
		}
		if didMutate && adoptedCommit {
			c.logGangCommitAdopted("admission", rec.ID, admitCommit.index, admitCommit.gen, admitCommit.snapID)
		}
		if didMutate && replacedFenced != nil {
			c.enqueueGangFanOut(replacedFenced)
		}
		if didMutate && fanOut {
			c.enqueueGangFanOut(rec)
		}
	}
	gctx.checkedDeadUID = checkedDeadUID
	gctx.rec = rec

	if pod.Annotations == nil {
		pod.Annotations = make(map[string]string, 6)
	}
	pod.Annotations[gang.AnnGangID] = string(spec.ID)
	pod.Annotations[gang.AnnGangIndex] = strconv.Itoa(spec.Index)
	pod.Annotations[gang.AnnGangSize] = strconv.Itoa(spec.Size)
	pod.Annotations[gang.AnnGangVIP] = gctx.vip
	stampGangDirectiveAnnotation(pod, rec, spec.Index)

	displacedAliases := collectDisplacedUserHostAliases(pod.Spec.HostAliases, gangCtrl.vipCIDR, spec)
	envWarnings := applyGangEnvVarsWithAliases(&pod.Spec.Containers[0], pod.Annotations, gctx, displacedAliases)
	gctx.warnings = append(gctx.warnings, envWarnings...)
	if spec.IsRay() {
		if rwErr := applyRayStartVIPRewrite(&pod.Spec.Containers[0], pod.Annotations, gctx.vip, spec.Index == 0); rwErr != nil {
			return fmt.Errorf("rewrite Ray start --node-ip-address: %w", rwErr)
		}
		if ghostWarn := applyRayGhostLimitAnnotation(pod.Annotations, spec.GhostLimitBytes); ghostWarn != "" {
			gctx.warnings = append(gctx.warnings, ghostWarn)
			c.emitGangEvent(ctx, pod, spec, gang.ReasonRayGhostLimitCapped, ghostWarn, isDryRun)
		}
	}
	return nil
}

func isActiveGangCutPhase(phase gang.Phase) bool {
	switch phase {
	case gang.PhaseCutting, gang.PhaseHoldM1, gang.PhaseEscalating, gang.PhaseSuspended, gang.PhaseResuming:
		return true
	default:
		return false
	}
}

func stampGangDirectiveAnnotation(pod *corev1.Pod, rec *gang.Record, index int) {
	if pod == nil || rec == nil {
		return
	}
	if pod.Annotations == nil {
		pod.Annotations = make(map[string]string, 2)
	}
	pod.Annotations[gang.AnnGangGen] = strconv.FormatUint(rec.Gen, 10)
	if dir, err := gang.DirectiveFor(rec, index); err == nil {
		if rawDir, jErr := json.Marshal(dir); jErr == nil {
			pod.Annotations[gang.AnnGangDirective] = string(rawDir)
		}
	}
}

// gangConstrainRestoreTarget enforces the single-generation invariant after stock restore-target selection,
// synchronizes companion Hibernaut status when restoring from a hydrated cross-cluster gang manifest,
// and aborts an active cut if a replacement Pod is admitted cold without a restore target.
func (c *Controller) gangConstrainRestoreTarget(
	ctx context.Context,
	gctx *gangAdmissionContext,
	pod *corev1.Pod,
	smObj *unstructured.Unstructured,
	target workload.Target,
	hibernautName string,
	isDryRun bool,
	restoreTarget *string,
	restoreBucket *string,
	admissionWarnings *[]string,
) (*unstructured.Unstructured, error) {
	if gctx == nil || gctx.rec == nil || restoreTarget == nil || restoreBucket == nil {
		return smObj, nil
	}
	if len(gctx.warnings) > 0 && admissionWarnings != nil {
		*admissionWarnings = append(*admissionWarnings, gctx.warnings...)
		gctx.warnings = nil
	}
	rec := gctx.rec
	idx := gctx.spec.Index
	if *restoreTarget == "" && gctx.pendingSnapID != "" {
		*restoreTarget = pendingRestorePrefix + gctx.pendingSnapID
		*restoreBucket = gctx.pendingBucket
	}
	var (
		clearedByGang        bool
		clearedSnap          string
		abortedByGang        bool
		gangSnapExhausted    bool
		gangSnapIncompatible bool
		gangExhaustedSnap    string
		gangLatestSM         *unstructured.Unstructured
	)
	if *restoreTarget != "" {
		raw := strings.TrimSpace(*restoreTarget)
		isPending := strings.HasPrefix(raw, pendingRestorePrefix)
		cleanID := strings.TrimSpace(strings.TrimPrefix(raw, pendingRestorePrefix))
		if !gang.AllowsRestoreOf(rec, idx, cleanID, isPending) && gctx.pendingSnapID == "" {
			*restoreTarget = ""
			*restoreBucket = ""
			clearedByGang = true
			clearedSnap = cleanID
		}
	}
	if *restoreTarget == "" && rec.Phase == gang.PhaseSuspended {
		if m := rec.Members[idx]; m != nil && m.SnapshotGen == rec.Gen && m.SnapshotID != "" {
			hydrateStatus := rec.CrossCluster && rec.ManifestWritten
			ok, snapExhausted, latestSM, err := c.syncGangHydratedHibernautStatusDetailed(ctx, gctx.spec.Namespace, hibernautName, m.SnapshotID, m.SnapshotBucket, hydrateStatus, isDryRun)
			if err != nil {
				return smObj, err
			}
			if latestSM != nil {
				gangLatestSM = latestSM
			}
			if ok {
				*restoreTarget = m.SnapshotID
				*restoreBucket = m.SnapshotBucket
			} else if snapExhausted {
				gangSnapExhausted = true
				gangExhaustedSnap = m.SnapshotID
			} else if latestSM != nil {
				if incompat, _, _ := unstructured.NestedStringSlice(latestSM.Object, "status", "incompatibleSnapshotIDs"); slices.Contains(incompat, m.SnapshotID) {
					gangSnapIncompatible = true
					gangExhaustedSnap = m.SnapshotID
				}
			}
		}
	}
	if strings.TrimSpace(*restoreTarget) == "" && isActiveGangCutPhase(rec.Phase) && gctx.slotTakeover {
		targetGen := rec.Gen
		abortDetail := "replacement pod admitted cold without restore snapshot"
		if gangSnapExhausted {
			abortDetail = fmt.Sprintf("required gang snapshot %s is exhausted", gangExhaustedSnap)
		} else if gangSnapIncompatible {
			abortDetail = fmt.Sprintf("required gang snapshot %s is locally incompatible", gangExhaustedSnap)
		}
		abortEv := gang.Event{
			Kind:               gang.EventReport,
			Index:              idx,
			Gen:                targetGen,
			State:              gang.MemberFailed,
			Detail:             abortDetail,
			SnapshotStillValid: false,
		}
		// Bind the abort to the claim observed before mutation so a concurrent
		// same-generation rehydration or claim release retries admission instead
		// of aborting a newer claim epoch or admitting cold into a fenced gang.
		obsHasClaim := rec.HasActiveClaim()
		obsClaim := gangClaimRefFromRecord(rec)
		obsClaimClusterID := rec.ClaimClusterID
		if obsHasClaim {
			abortEv.ClaimEpoch = rec.ClaimEpoch
		}
		if isDryRun {
			cloned := rec.Clone()
			if changed, _ := gang.Advance(cloned, abortEv, c.now()); changed {
				gctx.rec = cloned
				rec = cloned
				if updatedPhase := cloned.Phase; updatedPhase == gang.PhaseAborting {
					abortedByGang = true
				}
				stampGangDirectiveAnnotation(pod, rec, idx)
			}
		} else {
			var fanOut, needsTomb bool
			updated, didMutate, mErr := c.mutateGangRecord(ctx, gctx.spec.ID, func(cur *gang.Record) (*gang.Record, bool, error) {
				fanOut = false
				needsTomb = false
				if obsHasClaim != cur.HasActiveClaim() || (obsHasClaim && (!obsClaim.matches(cur) || cur.ClaimClusterID != obsClaimClusterID)) {
					return cur, false, newGangRetryableError("gang %s claim identity changed during cold replacement admission; retry admission", rec.ID)
				}
				if cur == nil || cur.Gen != targetGen || !isActiveGangCutPhase(cur.Phase) {
					return cur, false, nil
				}
				if curM := cur.Members[idx]; curM != nil && curM.PodUID != "" && curM.PodUID != string(pod.UID) && curM.PodUID != gctx.checkedDeadUID {
					if obsHasClaim || cur.ClaimFenced || cur.ClaimReleasePending {
						return cur, false, newGangRetryableError("gang %s member %d slot rebound during cold replacement admission; retry admission", rec.ID, idx)
					}
					return cur, false, nil
				}
				changed, res := gang.Advance(cur, abortEv, c.now())
				if !changed && res.Reason == gang.ErrMsgClaimFenced {
					return cur, false, newGangRetryableError("gang %s claim is fenced or changed during cold replacement admission; retry admission", cur.ID)
				}
				fanOut = res.NeedsFanOut
				needsTomb = res.NeedsTomb
				return cur, changed, nil
			})
			if mErr != nil {
				return smObj, fmt.Errorf("abort gang %s on cold replacement admission: %w", rec.ID, mErr)
			}
			if updated != nil {
				gctx.rec = updated
				rec = updated
				stampGangDirectiveAnnotation(pod, rec, idx)
			}
			if didMutate && updated != nil {
				if updated.Phase == gang.PhaseAborting {
					abortedByGang = true
				}
				if fanOut {
					c.enqueueGangFanOut(updated)
				}
				if needsTomb && updated.CrossCluster {
					c.dispatchGangManifestSync(updated)
				}
			}
		}
	}
	if strings.TrimSpace(*restoreTarget) == "" && (gangSnapExhausted || gangSnapIncompatible || clearedByGang || abortedByGang) {
		smForFail := smObj
		if smForFail == nil {
			smForFail = gangLatestSM
		}
		smFB := ""
		if smForFail != nil {
			smFB, _, _ = unstructured.NestedString(smForFail.Object, "spec", "fallbackPolicy")
		}
		isFail := workload.NormalizeFallbackPolicy(smFB) == workload.FallbackFail ||
			workload.NormalizeFallbackPolicy(gctx.fallbackPolicy) == workload.FallbackFail ||
			workload.NormalizeFallbackPolicy(rec.FallbackPolicy) == workload.FallbackFail ||
			isGangFallbackPolicyFail(pod, gctx.spec)
		if isFail {
			var denyMsg string
			switch {
			case gangSnapExhausted:
				denyMsg = fmt.Sprintf("gang %s member %d required snapshot %s (gen %d) is exhausted under fallback-policy=Fail; refusing N-1 mix or step-0 cold restart",
					rec.ID, idx, gangExhaustedSnap, rec.Gen)
			case gangSnapIncompatible:
				denyMsg = fmt.Sprintf("gang %s member %d required snapshot %s (gen %d) is locally incompatible under fallback-policy=Fail; preserving snapshots and refusing N-1 mix or step-0 cold restart",
					rec.ID, idx, gangExhaustedSnap, rec.Gen)
			default:
				denyMsg = fmt.Sprintf("gang %s member %d cannot warm-restore (snapshot %q, phase %s, gen %d: %s) under fallback-policy=Fail; preserving snapshots and refusing step-0 cold restart",
					rec.ID, idx, clearedSnap, rec.Phase, rec.Gen, rec.LastReason)
			}
			if target.Namespace == "" {
				target.Namespace = gctx.spec.Namespace
			}
			if target.HibernautName == "" {
				target.HibernautName = hibernautName
			}
			if smForFail != nil {
				c.markHibernautFailedFromAdmission(ctx, smForFail, target, denyMsg, isDryRun)
			}
			if !isDryRun {
				c.emitGangEvent(ctx, pod, gctx.spec, events.ReasonFallbackFailHalted, denyMsg, false)
			}
			return smObj, &gangForbiddenAdmissionError{msg: denyMsg}
		}
	}
	if strings.TrimSpace(*restoreTarget) == "" && (clearedByGang || abortedByGang) {
		var coldMsg string
		var excludedIDs []string
		if abortedByGang && clearedSnap != "" {
			coldMsg = fmt.Sprintf("Gang %s cleared snapshot %s and aborted cut gen %d; starting cold from step 0", rec.ID, clearedSnap, rec.Gen)
			excludedIDs = []string{clearedSnap}
		} else if abortedByGang {
			coldMsg = fmt.Sprintf("Gang %s aborted active cut gen %d on cold replacement admission (member %d); starting cold from step 0", rec.ID, rec.Gen, idx)
		} else {
			coldMsg = fmt.Sprintf("Gang %s disallowed restore snapshot %s in phase %s (gen %d); starting cold from step 0", rec.ID, clearedSnap, rec.Phase, rec.Gen)
			if clearedSnap != "" {
				excludedIDs = []string{clearedSnap}
			}
		}
		if admissionWarnings != nil {
			*admissionWarnings = append(*admissionWarnings, coldMsg)
		}
		if !isDryRun {
			prevSM := smObj
			if smObj != nil {
				if target.Namespace == "" {
					target.Namespace = gctx.spec.Namespace
				}
				if target.HibernautName == "" {
					target.HibernautName = hibernautName
				}
				smObj = c.markHibernautColdRestartFromAdmissionWithDelete(ctx, smObj, target, pod, coldMsg, excludedIDs, false, true)
			}
			if prevSM == nil || smObj == prevSM {
				c.emitGangEvent(ctx, pod, gctx.spec, events.ReasonColdRestartFallback, coldMsg, false)
			}
		}
	}
	needsRestoreGate := (rec.Phase == gang.PhaseSuspended && rec.EscalationSuspended) ||
		(strings.TrimSpace(*restoreTarget) != "" && (rec.Phase == gang.PhaseEscalating || (rec.Phase == gang.PhaseCutting && rec.CutMode == gang.ModeFullGang)))
	if needsRestoreGate && !c.isKueueManagedRoot(ctx, gctx.spec, gctx.rec) {
		gctx.addRestoreGate = true
	}
	return smObj, nil
}

// gangAmendPatch injects gang volumes, volume mount, hibernaut-gang-init, terminationGracePeriodSeconds,
// merged hostAliases, and optional escalation scheduling gate right before marshaling JSON patch ops.
func (c *Controller) gangAmendPatch(
	gctx *gangAdmissionContext,
	pod *corev1.Pod,
	restoreTarget string,
	cuInterpose bool,
	initImg string,
	initSecCtx *corev1.SecurityContext,
	ops []patchOp,
) []patchOp {
	if gctx == nil || pod == nil {
		return ops
	}
	// Ensure terminationGracePeriodSeconds >= 300s.
	updatedGrace := false
	for i := range ops {
		if ops[i].Path == "/spec/terminationGracePeriodSeconds" {
			if cur, ok := ops[i].Value.(int64); ok && cur < gang.MinGracePeriodSec {
				ops[i].Value = gang.MinGracePeriodSec
			}
			updatedGrace = true
			break
		}
	}
	if !updatedGrace {
		grace := gang.MinGracePeriodSec
		if pod.Spec.TerminationGracePeriodSeconds != nil && *pod.Spec.TerminationGracePeriodSeconds > grace {
			grace = *pod.Spec.TerminationGracePeriodSeconds
		}
		op := "replace"
		if !gctx.origHadGrace {
			op = "add"
		}
		ops = append(ops, patchOp{Op: op, Path: "/spec/terminationGracePeriodSeconds", Value: grace})
	}

	// Ensure hibernaut-gang 4Mi memory emptyDir volume.
	gangVol := corev1.Volume{
		Name: gang.VolumeName,
		VolumeSource: corev1.VolumeSource{
			EmptyDir: &corev1.EmptyDirVolumeSource{
				Medium:    corev1.StorageMediumMemory,
				SizeLimit: resource.NewQuantity(4<<20, resource.BinarySI),
			},
		},
	}
	for i := range ops {
		if ops[i].Path == "/spec/volumes" {
			if vols, ok := ops[i].Value.([]corev1.Volume); ok {
				hasVol := false
				for _, v := range vols {
					if v.Name == gang.VolumeName {
						hasVol = true
						break
					}
				}
				if !hasVol {
					ops[i].Value = append(append([]corev1.Volume(nil), vols...), gangVol)
				}
			}
			break
		}
	}

	// Mount hibernaut-gang read-only at /hibernaut-gang on container 0.
	for i := range ops {
		if ops[i].Path == "/spec/containers" {
			if ctrs, ok := ops[i].Value.([]corev1.Container); ok && len(ctrs) > 0 {
				ctrsCopy := append([]corev1.Container(nil), ctrs...)
				hasMount := false
				for _, vm := range ctrsCopy[0].VolumeMounts {
					if vm.Name == gang.VolumeName {
						hasMount = true
						break
					}
				}
				if !hasMount {
					ctrsCopy[0].VolumeMounts = append(append([]corev1.VolumeMount(nil), ctrsCopy[0].VolumeMounts...), corev1.VolumeMount{
						Name:      gang.VolumeName,
						MountPath: gang.MountPath,
						ReadOnly:  true,
					})
				}
				ops[i].Value = ctrsCopy
			}
			break
		}
	}

	// Insert hibernaut-gang-init right after stock's prepended Hibernaut init container and before user init containers.
	gangInit := buildGangInitContainer(initImg, initSecCtx, cuInterpose && restoreTarget == "")
	for i := range ops {
		if ops[i].Path == "/spec/initContainers" {
			if inits, ok := ops[i].Value.([]corev1.Container); ok {
				filtered := make([]corev1.Container, 0, len(inits)+1)
				inserted := false
				for idx, ic := range inits {
					if ic.Name == gang.InitContainerName {
						continue
					}
					filtered = append(filtered, ic)
					if idx == 0 && (ic.Name == "hibernaut-cuinterpose-init" || ic.Name == "hibernaut-control-init" || ic.Name == "hibernaut-restore-init") {
						filtered = append(filtered, gangInit)
						inserted = true
					}
				}
				if !inserted {
					filtered = append([]corev1.Container{gangInit}, filtered...)
				}
				ops[i].Value = filtered
			}
			break
		}
	}

	// Merge hostAliases (including self-alias for rendezvous host election).
	var vipCIDR netip.Prefix
	if g := c.currentGang(); g != nil {
		vipCIDR = g.vipCIDR
	}
	addedAliases, err := gang.BuildHostAliases(gctx.spec.Size, vipCIDR, gctx.spec.Hostnames)
	if err == nil && len(addedAliases) > 0 {
		merged := gang.MergeHostAliases(pod.Spec.HostAliases, addedAliases)
		aliasOp := "replace"
		if !gctx.origHadAliases {
			aliasOp = "add"
		}
		ops = append(ops, patchOp{Op: aliasOp, Path: "/spec/hostAliases", Value: merged})
	}

	// Attach scheduling gate on escalated Suspended standalone gang replacements.
	if gctx.addRestoreGate {
		gates := append([]corev1.PodSchedulingGate(nil), pod.Spec.SchedulingGates...)
		hasGate := false
		for _, g := range gates {
			if g.Name == gang.SchedulingGateRestore {
				hasGate = true
				break
			}
		}
		if !hasGate {
			gates = append(gates, corev1.PodSchedulingGate{Name: gang.SchedulingGateRestore})
		}
		gateOp := "replace"
		if !gctx.origHadGates {
			gateOp = "add"
		}
		ops = append(ops, patchOp{Op: gateOp, Path: "/spec/schedulingGates", Value: gates})
	} else if gctx.origHadGates {
		gates := pod.Spec.SchedulingGates
		if gates == nil {
			gates = []corev1.PodSchedulingGate{}
		}
		ops = append(ops, patchOp{Op: "replace", Path: "/spec/schedulingGates", Value: gates})
	}
	if gctx.spec != nil && gctx.spec.IsRay() {
		ops = c.amendRayPatch(gctx, pod, restoreTarget, ops)
	}
	return ops
}

func buildGangInitContainer(initImg string, initSecCtx *corev1.SecurityContext, copyGateLib bool) corev1.Container {
	waitCmd := `i=0; while ! grep -q '^[[:space:]]*hvnrdy:' /proc/net/dev; do if [ "$i" -ge 6000 ]; then echo "hibernaut-gang-init: timed out after 300s waiting for hvnrdy interface from hibernaut-agent" >&2; exit 1; fi; if sleep 0.05 2>/dev/null; then i=$((i+1)); else sleep 1; i=$((i+20)); fi; done`
	var mounts []corev1.VolumeMount
	cmd := waitCmd
	if copyGateLib {
		copyCmd := fmt.Sprintf(
			`rm -f "%s.tmp" && cp -f "/snapshot-binaries/snapshot-cuda/%s" "%s.tmp" && chmod 0644 "%s.tmp" && mv -f "%s.tmp" "%s" || exit 1; `,
			gang.GateLibPath, gang.GateLibName, gang.GateLibPath, gang.GateLibPath, gang.GateLibPath, gang.GateLibPath,
		)
		cmd = copyCmd + waitCmd
		mounts = []corev1.VolumeMount{
			{Name: "snapshot-cuda", MountPath: podcontract.CuInterposeMountPath},
		}
	}
	return corev1.Container{
		Name:            gang.InitContainerName,
		Image:           initImg,
		ImagePullPolicy: corev1.PullIfNotPresent,
		SecurityContext: initSecCtx,
		Command:         []string{"/bin/sh", "-c", cmd},
		VolumeMounts:    mounts,
	}
}

func checkGangTransportAndVolumeGuards(pod *corev1.Pod) (string, string) {
	if reason, msg := checkGangMultiNetworkAnnotations(pod.Annotations); reason != "" {
		return reason, msg
	}
	if len(pod.Spec.ResourceClaims) > 0 {
		return workload.EventReasonRDMAUnsupported, fmt.Sprintf("Pod declares spec.resourceClaims (%q); DRA resource claims are not supported for multi-node checkpoints", pod.Spec.ResourceClaims[0].Name)
	}
	for _, v := range pod.Spec.Volumes {
		if strings.TrimSpace(v.Name) == gang.VolumeName {
			return gang.ReasonOptInDeclined, fmt.Sprintf("Pod declares reserved volume %q", gang.VolumeName)
		}
		if v.HostPath != nil && isGangUnsupportedTransportPath(v.HostPath.Path) {
			return workload.EventReasonRDMAUnsupported, fmt.Sprintf("Pod mounts unsupported RDMA or GPUDirect hostPath %q for multi-node checkpoints", v.HostPath.Path)
		}
	}
	checkResources := func(ctrName string, rl corev1.ResourceList) (string, string) {
		for resName, qty := range rl {
			if qty.IsZero() || qty.Value() <= 0 {
				continue
			}
			lower := strings.ToLower(strings.TrimSpace(string(resName)))
			if strings.HasPrefix(lower, "nvidia.com/rdma") ||
				strings.HasPrefix(lower, "mellanox.com/") ||
				(strings.HasPrefix(lower, "devices.gke.io/") && strings.Contains(strings.TrimPrefix(lower, "devices.gke.io/"), "rdma")) {
				return workload.EventReasonRDMAUnsupported, fmt.Sprintf("Container %q requests RDMA resource %s=%s, which is not supported for multi-node checkpoints", ctrName, resName, qty.String())
			}
		}
		return "", ""
	}
	checkContainer := func(ctrName string, res corev1.ResourceRequirements, envs []corev1.EnvVar, mounts []corev1.VolumeMount) (string, string) {
		lowName := strings.ToLower(strings.TrimSpace(ctrName))
		if lowName == "tcpxo-daemon" || lowName == "rxdm" {
			return workload.EventReasonRDMAUnsupported, fmt.Sprintf("Container %q is a GPUDirect transport sidecar, which is not supported for multi-node checkpoints", ctrName)
		}
		if len(res.Claims) > 0 {
			return workload.EventReasonRDMAUnsupported, fmt.Sprintf("Container %q declares resources.claims (%q); DRA resource claims are not supported for multi-node checkpoints", ctrName, res.Claims[0].Name)
		}
		if r, m := checkResources(ctrName, res.Limits); r != "" {
			return r, m
		}
		if r, m := checkResources(ctrName, res.Requests); r != "" {
			return r, m
		}
		for _, e := range envs {
			name := strings.TrimSpace(e.Name)
			val := strings.TrimSpace(e.Value)
			hasVal := val != "" || e.ValueFrom != nil
			if hasVal && (strings.HasPrefix(name, "NCCL_FASTRAK_") || strings.HasPrefix(name, "NCCL_GPUDIRECTTCPX")) {
				return workload.EventReasonRDMAUnsupported, fmt.Sprintf("Container %q sets %s, which is not supported for multi-node checkpoints", ctrName, name)
			}
			if name == "NCCL_NET" && (e.ValueFrom != nil || (val != "" && !strings.EqualFold(val, "Socket"))) {
				return workload.EventReasonRDMAUnsupported, fmt.Sprintf("Container %q sets NCCL_NET to a non-Socket transport, which is not supported for multi-node checkpoints", ctrName)
			}
			if name == "NCCL_NET_PLUGIN" && (e.ValueFrom != nil || (val != "" && !strings.EqualFold(val, "none"))) {
				return workload.EventReasonRDMAUnsupported, fmt.Sprintf("Container %q sets NCCL_NET_PLUGIN to a value other than none, which is not supported for multi-node checkpoints", ctrName)
			}
			if name == "NCCL_IB_DISABLE" && e.ValueFrom == nil && val == "0" {
				return workload.EventReasonRDMAUnsupported, fmt.Sprintf("Container %q sets NCCL_IB_DISABLE=0, which is not supported for multi-node checkpoints", ctrName)
			}
		}
		for _, vm := range mounts {
			clean := filepath.Clean("/" + strings.TrimSpace(vm.MountPath))
			if strings.TrimSpace(vm.Name) == gang.VolumeName || clean == gang.MountPath || strings.HasPrefix(clean, gang.MountPath+"/") {
				return gang.ReasonOptInDeclined, fmt.Sprintf("Container %q uses reserved gang mount %q", ctrName, vm.MountPath)
			}
			if isGangUnsupportedTransportPath(vm.MountPath) {
				return workload.EventReasonRDMAUnsupported, fmt.Sprintf("Container %q mounts unsupported RDMA or GPUDirect path %q for multi-node checkpoints", ctrName, vm.MountPath)
			}
		}
		return "", ""
	}
	for _, ctr := range pod.Spec.Containers {
		if r, m := checkContainer(ctr.Name, ctr.Resources, ctr.Env, ctr.VolumeMounts); r != "" {
			return r, m
		}
	}
	for _, ctr := range pod.Spec.InitContainers {
		if strings.TrimSpace(ctr.Name) == gang.InitContainerName {
			return gang.ReasonOptInDeclined, fmt.Sprintf("Pod declares reserved initContainer %q", gang.InitContainerName)
		}
		if r, m := checkContainer(ctr.Name, ctr.Resources, ctr.Env, ctr.VolumeMounts); r != "" {
			return r, m
		}
	}
	for _, ctr := range pod.Spec.EphemeralContainers {
		if r, m := checkContainer(ctr.Name, ctr.Resources, ctr.Env, ctr.VolumeMounts); r != "" {
			return r, m
		}
	}
	return "", ""
}

func checkGangMultiNetworkAnnotations(anns map[string]string) (string, string) {
	if len(anns) == 0 {
		return "", ""
	}
	keys := []string{
		"networking.gke.io/interfaces",
		"networking.gke.io/networks",
		"k8s.v1.cni.cncf.io/networks",
	}
	distinct := make(map[string]struct{})
	anonIdx := 0
	for _, key := range keys {
		raw := strings.TrimSpace(anns[key])
		if raw == "" {
			continue
		}
		count, refs := parseNetworkAnnotationRefs(raw)
		if count > 1 {
			return workload.EventReasonRDMAUnsupported, fmt.Sprintf("Pod declares multiple interfaces in %s; multi-network gang transport is not supported", key)
		}
		for _, ref := range refs {
			if ref == "" {
				ref = fmt.Sprintf("anon#%d", anonIdx)
				anonIdx++
			}
			distinct[ref] = struct{}{}
		}
	}
	if len(distinct) > 1 {
		return workload.EventReasonRDMAUnsupported, "Pod declares multiple network interfaces across network annotations; multi-network gang transport is not supported"
	}
	return "", ""
}

func parseNetworkAnnotationRefs(raw string) (int, []string) {
	extractObj := func(data []byte) (string, bool) {
		var obj struct {
			Network       string `json:"network"`
			Name          string `json:"name"`
			InterfaceName string `json:"interfaceName"`
			Interface     string `json:"interface"`
		}
		if err := json.Unmarshal(data, &obj); err != nil {
			return "", false
		}
		return strings.ToLower(strings.TrimSpace(cmp.Or(obj.Network, obj.Name, obj.InterfaceName, obj.Interface))), true
	}
	if strings.HasPrefix(raw, "[") {
		var items []json.RawMessage
		if err := json.Unmarshal([]byte(raw), &items); err != nil {
			// Treat unparseable JSON array conservatively as unsupported multi-interface config.
			return 2, nil
		}
		refs := make([]string, 0, len(items))
		for _, item := range items {
			ref, _ := extractObj(item)
			refs = append(refs, ref)
		}
		return len(items), refs
	}
	if strings.HasPrefix(raw, "{") {
		ref, ok := extractObj([]byte(raw))
		if !ok {
			return 2, nil
		}
		return 1, []string{ref}
	}
	var refs []string
	for _, part := range strings.Split(raw, ",") {
		if trimmed := strings.TrimSpace(part); trimmed != "" {
			refs = append(refs, strings.ToLower(trimmed))
		}
	}
	return len(refs), refs
}

func isGangUnsupportedTransportPath(p string) bool {
	trimmed := strings.TrimSpace(p)
	if trimmed == "" {
		return false
	}
	clean := filepath.Clean("/" + trimmed)
	if clean == "/usr/local/gib" || strings.HasPrefix(clean, "/usr/local/gib/") {
		return true
	}
	low := strings.ToLower(clean)
	for _, needle := range []string{"tcpx", "fastrak", "rxdm", "aperture", "dmabuf_import_helper", "nccl-gib"} {
		if strings.Contains(low, needle) {
			return true
		}
	}
	return false
}

func applyGangEnvVars(ctr *corev1.Container, anns map[string]string, gctx *gangAdmissionContext) []string {
	return applyGangEnvVarsWithAliases(ctr, anns, gctx, nil)
}

func applyGangEnvVarsWithAliases(ctr *corev1.Container, anns map[string]string, gctx *gangAdmissionContext, displacedAliases []corev1.HostAlias) []string {
	type desiredEnv struct {
		name         string
		value        string
		warnOverride bool
	}
	if anns != nil {
		var origEnvs []corev1.EnvVar
		for _, e := range ctr.Env {
			if _, isTransport := gangTransportDefaultValue(e.Name); isTransport {
				origEnvs = append(origEnvs, *e.DeepCopy())
			}
		}
		if encoded, ok := encodeGangOrigSnapshot(origEnvs, displacedAliases); ok {
			anns[annGangOrigEnv] = encoded
		} else {
			delete(anns, annGangOrigEnv)
		}
	}
	desired := make([]desiredEnv, 0, len(gangTransportEnvDefaults)+len(gangGPUTransportEnvDefaults)+3+len(gctx.spec.Env))
	for _, d := range gangTransportEnvDefaults {
		desired = append(desired, desiredEnv{name: d.name, value: d.value, warnOverride: d.warnOverride})
	}
	if gctx.hasGPU {
		for _, d := range gangGPUTransportEnvDefaults {
			desired = append(desired, desiredEnv{name: d.name, value: d.value, warnOverride: d.warnOverride})
		}
	}
	desired = append(desired,
		desiredEnv{name: "HIBERNAUT_GANG_VIP", value: gctx.vip},
		desiredEnv{name: "HIBERNAUT_GANG_INDEX", value: strconv.Itoa(gctx.spec.Index)},
		desiredEnv{name: "HIBERNAUT_GANG_SIZE", value: strconv.Itoa(gctx.spec.Size)},
	)
	for _, extra := range gctx.spec.Env {
		desired = append(desired, desiredEnv{name: extra.Name, value: extra.Value})
	}
	var warnings []string
	for _, d := range desired {
		found := false
		warned := false
		for i := range ctr.Env {
			if ctr.Env[i].Name != d.name {
				continue
			}
			found = true
			if ctr.Env[i].Value != d.value || ctr.Env[i].ValueFrom != nil {
				if d.warnOverride && !warned {
					warnings = append(warnings, fmt.Sprintf("Overriding %s to %q for Hibernaut multi-node VIP networking", d.name, d.value))
					warned = true
				}
				ctr.Env[i].Value = d.value
				ctr.Env[i].ValueFrom = nil
			}
		}
		if !found {
			ctr.Env = append(ctr.Env, corev1.EnvVar{Name: d.name, Value: d.value})
		}
	}
	if gctx.hasGPU {
		ctr.Env = appendLDPreload(ctr.Env, gang.GateLibPath)
	}
	return warnings
}

func appendLDPreload(envs []corev1.EnvVar, libPath string) []corev1.EnvVar {
	found := false
	for i := range envs {
		if envs[i].Name != "LD_PRELOAD" {
			continue
		}
		found = true
		parts := strings.Split(envs[i].Value, ":")
		var kept []string
		hasLib := false
		for _, p := range parts {
			pt := strings.TrimSpace(p)
			if pt == "" {
				continue
			}
			if pt == libPath {
				hasLib = true
				break
			}
			kept = append(kept, pt)
		}
		if !hasLib {
			kept = append(kept, libPath)
			envs[i].Value = strings.Join(kept, ":")
		}
		envs[i].ValueFrom = nil
	}
	if found {
		return envs
	}
	return append(envs, corev1.EnvVar{Name: "LD_PRELOAD", Value: libPath})
}

func isStampedGangPod(pod *corev1.Pod) bool {
	return pod != nil && pod.Annotations != nil && strings.TrimSpace(pod.Annotations[gang.AnnGangID]) != ""
}

func (c *Controller) isMultiNodeOptedInJob(job *batchv1.Job) bool {
	if !c.multiNodeConfigured() || job == nil {
		return false
	}
	if !gang.IsMultiNodeOptedIn(job.Annotations, job.Spec.Template.Annotations) {
		return false
	}
	if gang.HasIndependentTasks(job.Annotations, job.Spec.Template.Annotations) {
		return false
	}
	if job.Spec.CompletionMode == nil || *job.Spec.CompletionMode != batchv1.IndexedCompletion {
		return false
	}
	if job.Spec.Completions == nil || job.Spec.Parallelism == nil {
		return false
	}
	return *job.Spec.Completions > 1 && *job.Spec.Completions <= gang.MaxGangSize && *job.Spec.Completions == *job.Spec.Parallelism
}

func hasJobMultiNodeIndependentTasksConflict(job *batchv1.Job) bool {
	return job != nil &&
		gang.IsMultiNodeOptedIn(job.Annotations, job.Spec.Template.Annotations) &&
		gang.HasIndependentTasks(job.Annotations, job.Spec.Template.Annotations)
}

func (c *Controller) owningTrainJobForJobSet(ctx context.Context, js *unstructured.Unstructured) (*unstructured.Unstructured, error) {
	if !c.multiNodeConfigured() || js == nil {
		return nil, nil
	}
	var (
		tjRef metav1.OwnerReference
		ok    bool
	)
	for _, ref := range js.GetOwnerReferences() {
		if ref.Kind == workload.KindTrainJob &&
			ref.Controller != nil && *ref.Controller &&
			strings.HasPrefix(ref.APIVersion, "trainer.kubeflow.org/") &&
			strings.TrimSpace(ref.Name) != "" && ref.UID != "" {
			tjRef = ref
			ok = true
			break
		}
	}
	if !ok {
		return nil, nil
	}
	tj, err := (controllerGangReader{c: c}).GetTrainJob(ctx, js.GetNamespace(), tjRef.Name, tjRef.UID)
	if err != nil {
		if apierrors.IsNotFound(err) || meta.IsNoMatchError(err) {
			return nil, nil
		}
		return nil, err
	}
	if tj == nil || (tjRef.UID != "" && tj.GetUID() != "" && tj.GetUID() != tjRef.UID) {
		return nil, nil
	}
	return tj, nil
}

func (c *Controller) isMultiNodeOptedInJobSet(ctx context.Context, js *unstructured.Unstructured) map[string]bool {
	if !c.multiNodeConfigured() || js == nil {
		return nil
	}
	var rootAnns map[string]string
	if tj, err := c.owningTrainJobForJobSet(ctx, js); err == nil && tj != nil {
		rootAnns = tj.GetAnnotations()
	}
	return gang.JobSetOptedInReplicatedJobs(js, rootAnns)
}

func (c *Controller) isMultiNodeOptedInPyTorchJob(ptj *unstructured.Unstructured) bool {
	return c.multiNodeConfigured() && gang.IsMultiNodeOptedInPyTorchJob(ptj)
}

func (c *Controller) resolveMultiNodeOptedInLWSStatefulSet(ctx context.Context, sts *appsv1.StatefulSet) (*unstructured.Unstructured, bool, error) {
	if !c.multiNodeConfigured() || sts == nil {
		return nil, false, nil
	}
	lws, isWorker, _, err := gang.ResolveLWSForStatefulSet(ctx, controllerGangReader{c: c}, sts, "")
	if err != nil {
		if apierrors.IsNotFound(err) || meta.IsNoMatchError(err) {
			return nil, false, nil
		}
		return nil, false, err
	}
	if lws == nil {
		return nil, false, nil
	}
	if !gang.IsMultiNodeOptedInLWS(lws, sts.Annotations, sts.Spec.Template.Annotations) {
		return nil, false, nil
	}
	return lws, isWorker, nil
}

func (c *Controller) isMultiNodeOptedInLWSStatefulSet(ctx context.Context, sts *appsv1.StatefulSet) bool {
	lws, _, err := c.resolveMultiNodeOptedInLWSStatefulSet(ctx, sts)
	return err == nil && lws != nil
}

func firstNonEmpty(vals ...string) string {
	for _, v := range vals {
		if trimmed := strings.TrimSpace(v); trimmed != "" {
			return trimmed
		}
	}
	return ""
}
