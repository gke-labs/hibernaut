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

package workload

import (
	"crypto/rand"
	"crypto/sha1"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"path/filepath"
	"reflect"
	"slices"
	"strconv"
	"strings"
	"time"

	appsv1 "k8s.io/api/apps/v1"
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/util/intstr"

	"github.com/gke-labs/hibernaut/pkg/internalauth"
)

const (
	LabelEnabled                      = "hibernaut.gke.io/enabled"
	LabelMigration                    = "hibernaut.gke.io/migration"
	AnnotationFallbackPolicy          = "hibernaut.gke.io/fallback-policy"
	AnnotationWorkloadKey             = "hibernaut.gke.io/workload-key"
	LabelWorkloadKey                  = "hibernaut.gke.io/workload-key"
	AnnotationCrossCluster            = "hibernaut.gke.io/cross-cluster"
	LabelCrossCluster                 = "hibernaut.gke.io/cross-cluster"
	AnnotationPurgeOnDelete           = "hibernaut.gke.io/purge-on-delete"
	AnnotationKueuePreempted          = "hibernaut.gke.io/kueue-preempted"
	AnnotationStockoutEvict           = "hibernaut.gke.io/stockout-evict-after"
	AnnotationMemoryLimitAdvisory     = "hibernaut.gke.io/memory-limit-advisory"
	AnnotationRelaxMemcgOnEvacuate    = "hibernaut.gke.io/relax-memcg-on-evacuate"
	AnnotationAllowStatefulSet        = "hibernaut.gke.io/allow-statefulset"
	LabelAllowStatefulSet             = "hibernaut.gke.io/allow-statefulset"
	AnnotationBypassed                = "hibernaut.gke.io/bypassed"
	AnnotationDisownedOnPreemption    = "hibernaut.gke.io/disowned-on-preemption"
	AnnotationMigrationName           = "hibernaut.gke.io/migration-name"
	AnnotationOriginalMigration       = "hibernaut.gke.io/original-migration"
	AnnotationRestoredAt              = "hibernaut.gke.io/restored-at"
	AnnotationRestoredContainer       = "hibernaut.gke.io/restored-container"
	AnnotationIndependentTasks        = "hibernaut.gke.io/independent-tasks"
	AnnotationLastDisownedPod         = "hibernaut.gke.io/last-disowned-pod"
	AnnotationMaxFallbackSnapshots    = "hibernaut.gke.io/max-fallback-snapshots"
	AnnotationMaxSnapshotAge          = "hibernaut.gke.io/max-snapshot-age"
	AnnotationReplicaIndex            = "hibernaut.gke.io/replica-index"
	LabelReplicaIndex                 = "hibernaut.gke.io/replica-index"
	AnnotationOrphanGracePeriod       = "hibernaut.gke.io/orphan-grace-period"
	AnnotationUploadBucket            = "hibernaut.gke.io/upload-bucket"
	AnnotationHibernateOnScaleZero    = "hibernaut.gke.io/hibernate-on-scale-zero"
	AnnotationTemplateHashV2          = "hibernaut.gke.io/template-hash-v2"
	AnnotationHydratedRestoreAttempts = "hibernaut.gke.io/hydrated-restore-attempts"
	AnnotationHydratedRestoreSnapshot = "hibernaut.gke.io/hydrated-restore-snapshot"
	AnnotationHydratedResetEpoch      = "hibernaut.gke.io/hydrated-reset-epoch"

	// CPUStartupTaintKey is the opt-in startup taint placed on NAP-provisioned CPU
	// ComputeClass nodes until the hibernaut-agent-cpu Pod on that node is Ready
	// (confirming host seccomp profile installation).
	CPUStartupTaintKey    = "startup-taint.cluster-autoscaler.kubernetes.io/hibernaut-agent-cpu"
	CPUStartupTaintValue  = "pending"
	CPUStartupTaintEffect = corev1.TaintEffectNoSchedule

	// AnnotationDisownedReason records why hibernaut-controller disowned a Pod from its
	// workload controller. Only DisownedReasonStuckPendingRecreate Pods are ever swept
	// (deleted) by the controller; Pods disowned for other reasons (for example, a running
	// Pod that the agent disowns mid-capture on preemption) are never swept.
	AnnotationDisownedReason = "hibernaut.gke.io/disowned-reason"
	// DisownedReasonStuckPendingRecreate marks a stuck unscheduled Pending replacement Pod
	// that hibernaut-controller disowned (two-phase, keyed on the job-tracking finalizer) so
	// it can delete it and have the workload controller recreate it with relaxed or fallback
	// scheduling state.
	DisownedReasonStuckPendingRecreate = "stuck-pending-recreate"

	JobTrackingFinalizer = "batch.kubernetes.io/job-tracking"

	ActionAcquireRestoreSlot = "acquire-restore-slot"
	ActionReleaseRestoreSlot = "release-restore-slot"

	LabelJobSetName        = "jobset.sigs.k8s.io/jobset-name"
	LabelReplicatedJobName = "jobset.sigs.k8s.io/replicatedjob-name"
	LabelJobIndex          = "jobset.sigs.k8s.io/job-index"

	LabelBatchJobName    = "batch.kubernetes.io/job-name"
	LabelLegacyJobName   = "job-name"
	LabelCompletionIndex = "batch.kubernetes.io/job-completion-index"

	LabelPyTorchJobName      = "training.kubeflow.org/job-name"
	LabelLegacyKubeflowJob   = "kubeflow.org/job-name"
	LabelPyTorchReplicaType  = "training.kubeflow.org/replica-type"
	LabelPyTorchReplicaIndex = "training.kubeflow.org/replica-index"

	LabelStatefulSetPodName = "statefulset.kubernetes.io/pod-name"
	LabelAppsPodIndex       = "apps.kubernetes.io/pod-index"
	LabelPodTemplateHash    = "pod-template-hash"

	LabelLWSSize               = "leaderworkerset.sigs.k8s.io/size"
	LabelLWSName               = "leaderworkerset.sigs.k8s.io/name"
	LabelLWSGroupIndex         = "leaderworkerset.sigs.k8s.io/group-index"
	LabelLWSWorkerIndex        = "leaderworkerset.sigs.k8s.io/worker-index"
	LabelRayNodeType           = "ray.io/node-type"
	LabelRayCluster            = "ray.io/cluster"
	LabelRayGroup              = "ray.io/group"
	LabelRayWorkerReplicaIndex = "ray.io/worker-group-replica-index"
	AnnotationGangSlot         = "hibernaut.gke.io/gang-slot"
	LabelGangSlot              = "hibernaut.gke.io/gang-slot"
	RayHeadGroupName           = "headgroup"

	LabelKueueQueueName          = "kueue.x-k8s.io/queue-name"
	LabelKueuePrebuiltWorkload   = "kueue.x-k8s.io/prebuilt-workload-name"
	LabelKueueMultiKueueOrigin   = "kueue.x-k8s.io/multikueue-origin"
	LabelKueuePodGroupName       = "kueue.x-k8s.io/pod-group-name"
	LabelKueuePodGroupTotalCount = "kueue.x-k8s.io/pod-group-total-count"
	LabelKueuePodGroupPodIndex   = "kueue.x-k8s.io/pod-group-pod-index"

	KindJob             = "Job"
	KindJobSet          = "JobSet"
	KindTrainJob        = "TrainJob"
	KindPyTorchJob      = "PyTorchJob"
	KindStatefulSet     = "StatefulSet"
	KindDeployment      = "Deployment"
	KindReplicaSet      = "ReplicaSet"
	KindLeaderWorkerSet = "LeaderWorkerSet"
	KindLWS             = KindLeaderWorkerSet
	KindPod             = "Pod"
	KindRayCluster      = "RayCluster"
	KindRayJob          = "RayJob"
	KindRayService      = "RayService"

	FallbackColdRestart = "ColdRestart"
	FallbackFail        = "Fail"
)

// Target identifies the Hibernaut CR, root workload owner, child Job (if any),
// and cross-cluster logical GCS state key for a training Pod.
type Target struct {
	Namespace        string
	HibernautName    string
	LogicalKey       string
	WorkloadKind     string
	WorkloadName     string
	JobName          string
	ReplicaKey       string
	FixedPodIdentity bool
}

// PodRequestsGPUs reports whether any container in pod requests >= 1 nvidia.com/gpu.
// CuInterpose is automatically enabled for all GPU pods and disabled for CPU-only pods.
func PodRequestsGPUs(pod *corev1.Pod) bool {
	if pod == nil {
		return false
	}
	const gpuResource = corev1.ResourceName("nvidia.com/gpu")
	for i := range pod.Spec.Containers {
		c := &pod.Spec.Containers[i]
		if q, ok := c.Resources.Limits[gpuResource]; ok && !q.IsZero() && q.Value() > 0 {
			return true
		}
		if q, ok := c.Resources.Requests[gpuResource]; ok && !q.IsZero() && q.Value() > 0 {
			return true
		}
	}
	return false
}

// PodRequestsTPUs reports whether any container in pod requests google.com/tpu or pins
// a GKE TPU accelerator via nodeSelector.
func PodRequestsTPUs(pod *corev1.Pod) bool {
	if pod == nil {
		return false
	}
	const tpuResource = corev1.ResourceName("google.com/tpu")
	checkContainer := func(res corev1.ResourceRequirements) bool {
		if q, ok := res.Limits[tpuResource]; ok && !q.IsZero() && q.Value() > 0 {
			return true
		}
		if q, ok := res.Requests[tpuResource]; ok && !q.IsZero() && q.Value() > 0 {
			return true
		}
		return false
	}
	for i := range pod.Spec.Containers {
		if checkContainer(pod.Spec.Containers[i].Resources) {
			return true
		}
	}
	for i := range pod.Spec.InitContainers {
		if checkContainer(pod.Spec.InitContainers[i].Resources) {
			return true
		}
	}
	for i := range pod.Spec.EphemeralContainers {
		if checkContainer(pod.Spec.EphemeralContainers[i].Resources) {
			return true
		}
	}
	if pod.Spec.NodeSelector != nil && strings.TrimSpace(pod.Spec.NodeSelector["cloud.google.com/gke-tpu-accelerator"]) != "" {
		return true
	}
	return false
}

// IsMultiWorkerLWSPod reports whether pod belongs to a multi-worker LeaderWorkerSet gang
// (leaderworkerset.sigs.k8s.io/size > 1 annotation or label, or LWS_GROUP_SIZE > 1 env var).
func IsMultiWorkerLWSPod(pod *corev1.Pod) (bool, string) {
	if pod == nil {
		return false, ""
	}
	for _, metaMap := range []map[string]string{pod.Annotations, pod.Labels} {
		if metaMap == nil {
			continue
		}
		if raw := strings.TrimSpace(metaMap[LabelLWSSize]); raw != "" {
			if n, err := strconv.Atoi(raw); err == nil && n > 1 {
				return true, fmt.Sprintf("LeaderWorkerSet pod has %s=%d (>1 worker per group); multi-worker LWS gangs are unsupported", LabelLWSSize, n)
			}
		}
	}
	checkContainer := func(c corev1.Container) (bool, string) {
		for _, e := range c.Env {
			if e.Name == "LWS_GROUP_SIZE" {
				if n, err := strconv.Atoi(strings.TrimSpace(e.Value)); err == nil && n > 1 {
					return true, fmt.Sprintf("container %s specifies multi-worker LWS_GROUP_SIZE=%d (>1 worker per group); multi-worker LWS gangs are unsupported", c.Name, n)
				}
			}
		}
		return false, ""
	}
	for _, c := range pod.Spec.Containers {
		if ok, reason := checkContainer(c); ok {
			return true, reason
		}
	}
	for _, ic := range pod.Spec.InitContainers {
		if ic.RestartPolicy != nil && *ic.RestartPolicy == corev1.ContainerRestartPolicyAlways {
			if ok, reason := checkContainer(ic); ok {
				return true, reason
			}
		}
	}
	return false, ""
}

func lwsPodGroupSizeIsOne(labels, annotations map[string]string, containers, initContainers []corev1.Container) bool {
	sawOne := false
	for _, metaMap := range []map[string]string{annotations, labels} {
		if metaMap == nil {
			continue
		}
		if raw, exists := metaMap[LabelLWSSize]; exists && strings.TrimSpace(raw) != "" {
			n, err := strconv.Atoi(strings.TrimSpace(raw))
			if err != nil || n != 1 {
				return false
			}
			sawOne = true
		}
	}
	checkContainer := func(c corev1.Container) bool {
		for _, e := range c.Env {
			if e.Name != "LWS_GROUP_SIZE" {
				continue
			}
			if e.ValueFrom != nil {
				return false
			}
			n, err := strconv.Atoi(strings.TrimSpace(e.Value))
			if err != nil || n != 1 {
				return false
			}
			sawOne = true
		}
		return true
	}
	for _, c := range containers {
		if !checkContainer(c) {
			return false
		}
	}
	for _, ic := range initContainers {
		if ic.RestartPolicy != nil && *ic.RestartPolicy == corev1.ContainerRestartPolicyAlways {
			if !checkContainer(ic) {
				return false
			}
		}
	}
	return sawOne
}

// LWSMigrationName computes the deterministic Hibernaut CR name for a native
// single-worker LeaderWorkerSet replica ("lws-<name>-<groupIndex>").
func LWSMigrationName(lwsName, groupIdx string) string {
	cleanName := strings.TrimSpace(lwsName)
	cleanIdx := strings.TrimSpace(groupIdx)
	if cleanName == "" || !IsValidReplicaIndex(cleanIdx) {
		return ""
	}
	return sanitizeDNSNameWithReplicaSuffix("lws-"+cleanName, cleanIdx)
}

func lwsGroupIndexForStatefulSet(stsName, lwsName, podName string, podLabels map[string]string) string {
	if podLabels != nil {
		if idx := strings.TrimSpace(podLabels[LabelLWSGroupIndex]); IsValidReplicaIndex(idx) {
			return idx
		}
	}
	ord := ""
	if podLabels != nil {
		if idx := strings.TrimSpace(podLabels[LabelAppsPodIndex]); IsValidReplicaIndex(idx) {
			ord = idx
		}
	}
	if ord == "" && stsName != "" && strings.HasPrefix(podName, stsName+"-") {
		suffix := strings.TrimPrefix(podName, stsName+"-")
		if IsValidReplicaIndex(suffix) {
			ord = suffix
		}
	}
	if stsName == lwsName {
		return ord
	}
	if strings.HasPrefix(stsName, lwsName+"-") {
		stsSuffix := strings.TrimPrefix(stsName, lwsName+"-")
		if !IsValidReplicaIndex(stsSuffix) {
			return ""
		}
		if ord == "" || ord == "0" {
			return stsSuffix
		}
		return stsSuffix + "-" + ord
	}
	return ""
}

// IsSingleWorkerLWSPod reports whether pod belongs to a native single-worker
// LeaderWorkerSet group (leaderworkerset.sigs.k8s.io/name set and every declared
// group size equal to 1).
func IsSingleWorkerLWSPod(pod *corev1.Pod) (lwsName, groupIdx string, ok bool) {
	if pod == nil || pod.Labels == nil {
		return "", "", false
	}
	lwsName = strings.TrimSpace(pod.Labels[LabelLWSName])
	if lwsName == "" {
		return "", "", false
	}
	if isMulti, _ := IsMultiWorkerLWSPod(pod); isMulti {
		return "", "", false
	}
	if !lwsPodGroupSizeIsOne(pod.Labels, pod.Annotations, pod.Spec.Containers, pod.Spec.InitContainers) {
		return "", "", false
	}
	if stsOwner, hasSTS := findControllerOwnerRef(pod, KindStatefulSet); hasSTS {
		stsName := strings.TrimSpace(stsOwner.Name)
		if stsName != lwsName && !strings.HasPrefix(stsName, lwsName+"-") {
			return "", "", false
		}
		podName := resolveFixedIdentityPodName(pod, stsName)
		groupIdx = lwsGroupIndexForStatefulSet(stsName, lwsName, podName, pod.Labels)
	} else if idx := strings.TrimSpace(pod.Labels[LabelLWSGroupIndex]); IsValidReplicaIndex(idx) {
		groupIdx = idx
	} else if idx := ExplicitReplicaIndex(pod.Labels, pod.Annotations); IsValidReplicaIndex(idx) {
		groupIdx = idx
	}
	if !IsValidReplicaIndex(groupIdx) {
		return "", "", false
	}
	return lwsName, groupIdx, true
}

// StatefulSetStartOrdinal returns the configured starting ordinal for sts
// (spec.ordinals.start), defaulting to 0 when unset or negative.
func StatefulSetStartOrdinal(sts *appsv1.StatefulSet) int {
	if sts == nil || sts.Spec.Ordinals == nil || sts.Spec.Ordinals.Start <= 0 {
		return 0
	}
	return int(sts.Spec.Ordinals.Start)
}

// StatefulSetOrdinalInRange reports whether absolute Pod ordinal ord falls
// within sts's active replica range [start, start+replicas).
func StatefulSetOrdinalInRange(sts *appsv1.StatefulSet, ord int) bool {
	if sts == nil || ord < 0 {
		return false
	}
	reps := int64(1)
	if sts.Spec.Replicas != nil {
		reps = int64(*sts.Spec.Replicas)
	}
	if reps <= 0 {
		return false
	}
	start := int64(StatefulSetStartOrdinal(sts))
	return int64(ord) >= start && int64(ord) < start+reps
}

// LWSMigrationNameForStatefulSetOrdinal returns the native Hibernaut CR name for
// ordinal ord of a single-worker LeaderWorkerSet StatefulSet.
func LWSMigrationNameForStatefulSetOrdinal(sts *appsv1.StatefulSet, ord int) (string, bool) {
	if sts == nil || ord < 0 {
		return "", false
	}
	mergedLabels := make(map[string]string, len(sts.Labels)+len(sts.Spec.Template.Labels))
	for k, v := range sts.Labels {
		mergedLabels[k] = v
	}
	for k, v := range sts.Spec.Template.Labels {
		mergedLabels[k] = v
	}
	mergedAnns := make(map[string]string, len(sts.Annotations)+len(sts.Spec.Template.Annotations))
	for k, v := range sts.Annotations {
		mergedAnns[k] = v
	}
	for k, v := range sts.Spec.Template.Annotations {
		mergedAnns[k] = v
	}
	if IsStatefulSetAllowed(mergedLabels, mergedAnns) {
		return "", false
	}
	lwsName := strings.TrimSpace(mergedLabels[LabelLWSName])
	if lwsName == "" {
		return "", false
	}
	if sts.Name != lwsName && !strings.HasPrefix(sts.Name, lwsName+"-") {
		return "", false
	}
	if !lwsPodGroupSizeIsOne(mergedLabels, mergedAnns, sts.Spec.Template.Spec.Containers, sts.Spec.Template.Spec.InitContainers) {
		return "", false
	}
	ordStr := strconv.Itoa(ord)
	var groupIdx string
	if sts.Name == lwsName {
		groupIdx = ordStr
	} else {
		stsSuffix := strings.TrimPrefix(sts.Name, lwsName+"-")
		if !IsValidReplicaIndex(stsSuffix) {
			return "", false
		}
		if ord == 0 {
			groupIdx = stsSuffix
		} else {
			groupIdx = stsSuffix + "-" + ordStr
		}
	}
	smName := LWSMigrationName(lwsName, groupIdx)
	return smName, smName != ""
}

// DeploymentMigrationName computes the deterministic Hibernaut CR name for an
// eligible single-replica Deployment ("deploy-<name>").
func DeploymentMigrationName(deployName string) string {
	clean := strings.TrimSpace(deployName)
	if clean == "" {
		return ""
	}
	return SanitizeDNSName("deploy-" + clean)
}

// IsDeploymentHibernateOptedOut reports whether annotations disable scale-to-zero
// hibernation capture via hibernaut.gke.io/hibernate-on-scale-zero: "false".
func IsDeploymentHibernateOptedOut(annotations map[string]string) bool {
	return annotations != nil && strings.EqualFold(strings.TrimSpace(annotations[AnnotationHibernateOnScaleZero]), "false")
}

func isZeroIntOrString(v *intstr.IntOrString) bool {
	if v == nil {
		return false
	}
	if v.Type == intstr.Int {
		return v.IntVal == 0
	}
	s := strings.TrimSpace(v.StrVal)
	if strings.HasSuffix(s, "%") {
		numStr := strings.TrimSpace(strings.TrimSuffix(s, "%"))
		if numStr == "" {
			return false
		}
		n, err := strconv.Atoi(numStr)
		return err == nil && n == 0
	}
	n, err := strconv.Atoi(s)
	return err == nil && n == 0
}

// IsEligibleHibernateDeployment reports whether deploy qualifies for single-replica
// Deployment hibernation: spec.replicas <= 1 (nil defaults to 1 in Kubernetes) and
// strategy.type == Recreate or RollingUpdate (or omitted default) with maxSurge == 0
// (integer 0 or percentage "0%").
func IsEligibleHibernateDeployment(deploy *appsv1.Deployment) (bool, string) {
	if deploy == nil {
		return false, "Deployment is nil"
	}
	ns := deploy.Namespace
	if ns == "" {
		ns = "default"
	}
	replicas := int32(1)
	if deploy.Spec.Replicas != nil {
		replicas = *deploy.Spec.Replicas
	}
	if replicas < 0 {
		return false, fmt.Sprintf("Deployment %s/%s has invalid negative spec.replicas=%d", ns, deploy.Name, replicas)
	}
	if replicas > 1 {
		return false, fmt.Sprintf("Deployment %s/%s has spec.replicas=%d (>1); Hibernaut Deployment hibernate only supports replicas <= 1", ns, deploy.Name, replicas)
	}
	switch deploy.Spec.Strategy.Type {
	case appsv1.RecreateDeploymentStrategyType:
		return true, ""
	case "", appsv1.RollingUpdateDeploymentStrategyType:
		if deploy.Spec.Strategy.RollingUpdate != nil && isZeroIntOrString(deploy.Spec.Strategy.RollingUpdate.MaxSurge) {
			return true, ""
		}
		return false, fmt.Sprintf("Deployment %s/%s requires strategy.type=Recreate or RollingUpdate with maxSurge=0 (or \"0%%\") for Hibernaut hibernate", ns, deploy.Name)
	default:
		return false, fmt.Sprintf("Deployment %s/%s has unsupported strategy.type=%q for Hibernaut hibernate", ns, deploy.Name, deploy.Spec.Strategy.Type)
	}
}

// ResolveDeploymentPodTarget builds a Hibernaut Target for a ReplicaSet-owned Pod
// whose owning Deployment has already been verified eligible via IsEligibleHibernateDeployment.
func ResolveDeploymentPodTarget(pod *corev1.Pod, deployName string) (Target, bool) {
	if pod == nil {
		return Target{}, false
	}
	cleanDeploy := strings.TrimSpace(deployName)
	if cleanDeploy == "" {
		return Target{}, false
	}
	if isRay, _ := IsRayPod(pod); isRay {
		return Target{}, false
	}
	if isMultiLWS, _ := IsMultiWorkerLWSPod(pod); isMultiLWS {
		return Target{}, false
	}
	if _, hasRS := findControllerOwnerRef(pod, KindReplicaSet); !hasRS {
		return Target{}, false
	}
	ns := pod.Namespace
	if ns == "" {
		ns = "default"
	}
	smName := DeploymentMigrationName(cleanDeploy)
	if smName == "" {
		return Target{}, false
	}
	explicitKey := ExplicitWorkloadKey(pod.Labels, pod.Annotations)
	return Target{
		Namespace:     ns,
		HibernautName: smName,
		LogicalKey:    BuildLogicalKey(ns, smName, "", explicitKey),
		WorkloadKind:  KindDeployment,
		WorkloadName:  cleanDeploy,
	}, true
}

func parseNNodesArgValue(raw string) (int, bool) {
	s := strings.TrimSpace(raw)
	s = strings.Trim(s, `"'`)
	s = strings.TrimRight(s, ";,&|)")
	s = strings.Trim(s, `"'`)
	if s == "" {
		return 0, false
	}
	// Handle torchrun elastic syntax min:max (for example "1:4" or "2:4").
	if loStr, hiStr, hasRange := strings.Cut(s, ":"); hasRange {
		lo, err1 := strconv.Atoi(strings.TrimSpace(loStr))
		hi, err2 := strconv.Atoi(strings.TrimSpace(hiStr))
		if err1 == nil && err2 == nil && lo >= 0 && hi >= 0 {
			if hi > lo {
				return hi, true
			}
			return lo, true
		}
		return 0, false
	}
	n, err := strconv.Atoi(s)
	if err != nil || n < 0 {
		return 0, false
	}
	return n, true
}

func literalContainerEnvMap(envs []corev1.EnvVar) map[string]string {
	if len(envs) == 0 {
		return nil
	}
	var out map[string]string
	for _, e := range envs {
		if e.ValueFrom != nil {
			continue
		}
		name := strings.TrimSpace(e.Name)
		if name == "" {
			continue
		}
		if out == nil {
			out = make(map[string]string, len(envs))
		}
		out[name] = e.Value
	}
	return out
}

func isEnvIdentStart(ch byte) bool {
	return (ch >= 'a' && ch <= 'z') || (ch >= 'A' && ch <= 'Z') || ch == '_'
}

func isEnvIdentChar(ch byte) bool {
	return isEnvIdentStart(ch) || (ch >= '0' && ch <= '9')
}

// expandLiteralContainerEnv substitutes Kubernetes $(VAR) and shell ${VAR} / $VAR references
// when VAR is defined as a literal string in envMap, leaving unresolved references untouched.
func expandLiteralContainerEnv(raw string, envMap map[string]string) string {
	if len(envMap) == 0 || !strings.ContainsRune(raw, '$') {
		return raw
	}
	var b strings.Builder
	b.Grow(len(raw))
	for i := 0; i < len(raw); {
		if raw[i] != '$' || i+1 >= len(raw) {
			b.WriteByte(raw[i])
			i++
			continue
		}
		next := raw[i+1]
		if next == '(' || next == '{' {
			closeCh := byte(')')
			if next == '{' {
				closeCh = '}'
			}
			end := strings.IndexByte(raw[i+2:], closeCh)
			if end > 0 {
				varName := raw[i+2 : i+2+end]
				if val, ok := envMap[varName]; ok {
					b.WriteString(val)
					i += 2 + end + 1
					continue
				}
			}
			b.WriteByte(raw[i])
			i++
			continue
		}
		if isEnvIdentStart(next) {
			j := i + 2
			for j < len(raw) && isEnvIdentChar(raw[j]) {
				j++
			}
			varName := raw[i+1 : j]
			if val, ok := envMap[varName]; ok {
				b.WriteString(val)
				i = j
				continue
			}
			b.WriteString(raw[i:j])
			i = j
			continue
		}
		b.WriteByte(raw[i])
		i++
	}
	return b.String()
}

func scanTokensForMultiNNodes(tokens []string, envMap map[string]string) (int, string, bool) {
	for i := 0; i < len(tokens); i++ {
		tok := strings.TrimSpace(tokens[i])
		if tok == "" {
			continue
		}
		if tok == "--nnodes" && i+1 < len(tokens) {
			val := expandLiteralContainerEnv(tokens[i+1], envMap)
			if n, ok := parseNNodesArgValue(val); ok && n > 1 {
				return n, strings.TrimSpace(val), true
			}
			continue
		}
		if strings.HasPrefix(tok, "--nnodes=") {
			val := expandLiteralContainerEnv(strings.TrimPrefix(tok, "--nnodes="), envMap)
			if n, ok := parseNNodesArgValue(val); ok && n > 1 {
				return n, val, true
			}
			continue
		}
		// Scan inline shell command strings (for example sh -c "torchrun --nnodes=2 ...").
		if strings.Contains(tok, "--nnodes") && strings.ContainsAny(tok, " \t\r\n") {
			for _, line := range strings.Split(tok, "\n") {
				trimmedLine := strings.TrimSpace(line)
				if trimmedLine == "" || strings.HasPrefix(trimmedLine, "#") {
					continue
				}
				fields := strings.Fields(trimmedLine)
				for j := 0; j < len(fields); j++ {
					f := strings.Trim(fields[j], `"'`)
					if f == "--nnodes" && j+1 < len(fields) {
						val := expandLiteralContainerEnv(fields[j+1], envMap)
						if n, ok := parseNNodesArgValue(val); ok && n > 1 {
							return n, strings.Trim(val, `"'`), true
						}
					} else if strings.HasPrefix(f, "--nnodes=") {
						val := expandLiteralContainerEnv(strings.TrimPrefix(f, "--nnodes="), envMap)
						if n, ok := parseNNodesArgValue(val); ok && n > 1 {
							return n, val, true
						}
					}
				}
			}
		}
	}
	return 0, "", false
}

// PodHasMultiNodeArgs inspects container command and args across workload containers and
// native sidecars for --nnodes > 1 (including --nnodes=2, --nnodes 2, elastic min:max ranges,
// literal $(VAR)/${VAR}/$VAR env references, and inline shell strings).
func PodHasMultiNodeArgs(pod *corev1.Pod) (bool, string) {
	if pod == nil {
		return false, ""
	}
	checkContainer := func(c corev1.Container) (bool, string) {
		argv := make([]string, 0, len(c.Command)+len(c.Args))
		argv = append(argv, c.Command...)
		argv = append(argv, c.Args...)
		envMap := literalContainerEnvMap(c.Env)
		if n, raw, ok := scanTokensForMultiNNodes(argv, envMap); ok {
			return true, fmt.Sprintf("container %s specifies multi-node --nnodes=%s (parsed=%d > 1)", c.Name, raw, n)
		}
		return false, ""
	}
	for _, c := range pod.Spec.Containers {
		if ok, reason := checkContainer(c); ok {
			return true, reason
		}
	}
	for _, ic := range pod.Spec.InitContainers {
		if ic.RestartPolicy != nil && *ic.RestartPolicy == corev1.ContainerRestartPolicyAlways {
			if ok, reason := checkContainer(ic); ok {
				return true, reason
			}
		}
	}
	return false, ""
}

func isInfinibandPath(raw string) bool {
	trimmed := strings.TrimSpace(raw)
	if trimmed == "" {
		return false
	}
	clean := filepath.Clean("/" + trimmed)
	return clean == "/dev/infiniband" || strings.HasPrefix(clean, "/dev/infiniband/")
}

func containsRDMAToken(raw string) bool {
	lower := strings.ToLower(strings.TrimSpace(raw))
	if lower == "" {
		return false
	}
	for _, needle := range []string{"rdma", "roce", "infiniband"} {
		if strings.Contains(lower, needle) {
			return true
		}
	}
	// Match InfiniBand interface/network tokens such as "ib0", "ib-0", "ib_0", or "gke-ib-1"
	// without false-matching unrelated substrings like "lib" or "public".
	parts := strings.FieldsFunc(lower, func(r rune) bool {
		return !(r >= 'a' && r <= 'z') && !(r >= '0' && r <= '9')
	})
	for _, part := range parts {
		if isInfiniBandToken(part) {
			return true
		}
	}
	return false
}

func isInfiniBandToken(part string) bool {
	if part == "ib" {
		return true
	}
	if strings.HasPrefix(part, "ib") && len(part) > 2 {
		for i := 2; i < len(part); i++ {
			if part[i] < '0' || part[i] > '9' {
				return false
			}
		}
		return true
	}
	return false
}

func isRoCEToken(part string) bool {
	if part == "roce" {
		return true
	}
	rest, ok := strings.CutPrefix(part, "roce")
	if !ok || rest == "" {
		return false
	}
	rest = strings.TrimPrefix(rest, "v")
	if rest == "" {
		return false
	}
	for i := 0; i < len(rest); i++ {
		if rest[i] < '0' || rest[i] > '9' {
			return false
		}
	}
	return true
}

func containsRDMAClaimToken(raw string) bool {
	lower := strings.ToLower(strings.TrimSpace(raw))
	if lower == "" {
		return false
	}
	if strings.Contains(lower, "rdma") || strings.Contains(lower, "infiniband") {
		return true
	}
	// Match RoCE ("roce", "roce0", "rocev1", "rocev2") and InfiniBand ("ib", "ib0") only as whole
	// alphanumeric tokens so DRA names like "data-processing" or "preprocessor" do not match.
	parts := strings.FieldsFunc(lower, func(r rune) bool {
		return !(r >= 'a' && r <= 'z') && !(r >= '0' && r <= '9')
	})
	for _, part := range parts {
		if isRoCEToken(part) || isInfiniBandToken(part) {
			return true
		}
	}
	return false
}

func isSingleNodeRDMAPath(raw string) bool {
	if isInfinibandPath(raw) {
		return true
	}
	trimmed := strings.TrimSpace(raw)
	if trimmed == "" {
		return false
	}
	clean := filepath.Clean("/" + trimmed)
	if strings.HasPrefix(clean, "/dev/aperture_devices") ||
		clean == "/dev/dmabuf_import_helper" || strings.HasPrefix(clean, "/dev/dmabuf_import_helper/") ||
		clean == "/usr/local/gib" || strings.HasPrefix(clean, "/usr/local/gib/") {
		return true
	}
	return strings.Contains(strings.ToLower(clean), "nccl-gib")
}

func isSingleNodeRDMATransportNCCLNet(raw string) bool {
	tokens := strings.FieldsFunc(raw, func(r rune) bool {
		return r == ',' || r == ' ' || r == '\t' || r == '\n' || r == '\r'
	})
	for _, tok := range tokens {
		low := strings.ToLower(tok)
		if low == "" || low == "socket" || strings.HasPrefix(low, "^") {
			continue
		}
		if containsRDMAToken(low) || strings.Contains(low, "tcpx") || strings.Contains(low, "fastrak") || low == "gib" {
			return true
		}
	}
	return false
}

func isRDMATransportSidecarName(name string) bool {
	low := strings.ToLower(strings.TrimSpace(name))
	return low == "tcpxo-daemon" || low == "rxdm"
}

// PodUsesRDMA reports whether pod explicitly requests RDMA / InfiniBand devices or GKE RDMA
// networks (per-Pod check only; non-RDMA Pods scheduled onto RDMA-capable nodes return false).
func PodUsesRDMA(pod *corev1.Pod) (bool, string) {
	if pod == nil {
		return false, ""
	}
	checkResourceList := func(ctrName string, rl corev1.ResourceList) (bool, string) {
		for resName, qty := range rl {
			if qty.IsZero() || qty.Value() <= 0 {
				continue
			}
			lower := strings.ToLower(strings.TrimSpace(string(resName)))
			if strings.HasPrefix(lower, "rdma/") ||
				strings.HasPrefix(lower, "nvidia.com/rdma") ||
				strings.HasPrefix(lower, "mellanox.com/") {
				return true, fmt.Sprintf("container %s requests RDMA resource %s=%s", ctrName, resName, qty.String())
			}
			if suffix, ok := strings.CutPrefix(lower, "networking.gke.io.networks/"); ok && containsRDMAToken(suffix) {
				return true, fmt.Sprintf("container %s requests GKE RDMA network resource %s=%s", ctrName, resName, qty.String())
			}
		}
		return false, ""
	}
	checkEnv := func(ctrName string, envs []corev1.EnvVar) (bool, string) {
		for _, e := range envs {
			name := strings.TrimSpace(e.Name)
			val := strings.TrimSpace(e.Value)
			hasVal := val != "" || e.ValueFrom != nil
			if hasVal && (strings.HasPrefix(name, "NCCL_FASTRAK_") || strings.HasPrefix(name, "NCCL_GPUDIRECTTCPX")) {
				return true, fmt.Sprintf("container %s sets %s", ctrName, name)
			}
			if name == "NCCL_NET" && e.ValueFrom == nil && isSingleNodeRDMATransportNCCLNet(val) {
				return true, fmt.Sprintf("container %s sets NCCL_NET=%q", ctrName, val)
			}
		}
		return false, ""
	}
	checkMounts := func(ctrName string, mounts []corev1.VolumeMount) (bool, string) {
		for _, m := range mounts {
			if isSingleNodeRDMAPath(m.MountPath) {
				return true, fmt.Sprintf("container %s mounts RDMA or GPUDirect path %q", ctrName, m.MountPath)
			}
		}
		return false, ""
	}
	checkContainer := func(name string, res corev1.ResourceRequirements, envs []corev1.EnvVar, mounts []corev1.VolumeMount) (bool, string) {
		if isRDMATransportSidecarName(name) {
			return true, fmt.Sprintf("pod defines GPUDirect transport sidecar container %q", name)
		}
		if ok, reason := checkResourceList(name, res.Limits); ok {
			return true, reason
		}
		if ok, reason := checkResourceList(name, res.Requests); ok {
			return true, reason
		}
		for _, cl := range res.Claims {
			if containsRDMAClaimToken(cl.Name) || containsRDMAClaimToken(cl.Request) {
				return true, fmt.Sprintf("container %s references RDMA resource claim %q", name, cl.Name)
			}
		}
		if ok, reason := checkEnv(name, envs); ok {
			return true, reason
		}
		return checkMounts(name, mounts)
	}
	for i := range pod.Spec.Containers {
		c := &pod.Spec.Containers[i]
		if ok, reason := checkContainer(c.Name, c.Resources, c.Env, c.VolumeMounts); ok {
			return true, reason
		}
	}
	for i := range pod.Spec.InitContainers {
		c := &pod.Spec.InitContainers[i]
		if ok, reason := checkContainer(c.Name, c.Resources, c.Env, c.VolumeMounts); ok {
			return true, reason
		}
	}
	for i := range pod.Spec.EphemeralContainers {
		c := &pod.Spec.EphemeralContainers[i]
		if ok, reason := checkContainer(c.Name, c.Resources, c.Env, c.VolumeMounts); ok {
			return true, reason
		}
	}
	for _, rc := range pod.Spec.ResourceClaims {
		if containsRDMAClaimToken(rc.Name) {
			return true, fmt.Sprintf("pod declares RDMA resource claim %q", rc.Name)
		}
		if rc.ResourceClaimName != nil && containsRDMAClaimToken(*rc.ResourceClaimName) {
			return true, fmt.Sprintf("pod resource claim %q references RDMA claim %q", rc.Name, *rc.ResourceClaimName)
		}
		if rc.ResourceClaimTemplateName != nil && containsRDMAClaimToken(*rc.ResourceClaimTemplateName) {
			return true, fmt.Sprintf("pod resource claim %q references RDMA template %q", rc.Name, *rc.ResourceClaimTemplateName)
		}
	}
	for _, v := range pod.Spec.Volumes {
		if v.HostPath != nil && isSingleNodeRDMAPath(v.HostPath.Path) {
			return true, fmt.Sprintf("volume %q mounts RDMA or GPUDirect hostPath %q", v.Name, v.HostPath.Path)
		}
	}
	for k, v := range pod.Annotations {
		kl := strings.ToLower(strings.TrimSpace(k))
		vl := strings.TrimSpace(v)
		if vl == "" {
			continue
		}
		if strings.Contains(kl, "rdma") &&
			(strings.HasPrefix(kl, "networking.gke.io/") || strings.HasPrefix(kl, "cloud.google.com/") || strings.HasPrefix(kl, "gke.io/")) {
			if !strings.EqualFold(vl, "false") && vl != "0" && !strings.EqualFold(vl, "none") {
				return true, fmt.Sprintf("pod carries GKE RDMA annotation %s=%q", k, vl)
			}
		}
		if kl == "networking.gke.io/interfaces" {
			var ifaces []map[string]interface{}
			if err := json.Unmarshal([]byte(vl), &ifaces); err == nil {
				for _, iface := range ifaces {
					netName, _ := iface["network"].(string)
					ifName, _ := iface["interfaceName"].(string)
					ifType, _ := iface["type"].(string)
					if containsRDMAToken(netName) || containsRDMAToken(ifName) || containsRDMAToken(ifType) {
						return true, fmt.Sprintf("pod annotation %s attaches RDMA network interface (network=%q interfaceName=%q)", k, netName, ifName)
					}
				}
			} else if containsRDMAToken(vl) {
				return true, fmt.Sprintf("pod annotation %s references an RDMA network", k)
			}
		}
		if kl == "networking.gke.io/default-interface" && containsRDMAToken(vl) {
			return true, fmt.Sprintf("pod annotation %s=%q selects an RDMA interface", k, vl)
		}
		if kl == "k8s.v1.cni.cncf.io/networks" && containsRDMAToken(vl) {
			return true, fmt.Sprintf("pod annotation %s references an RDMA network", k)
		}
	}
	return false, ""
}

func isRayAPIGroup(apiVersion string) bool {
	group, _, hasSlash := strings.Cut(strings.ToLower(strings.TrimSpace(apiVersion)), "/")
	if !hasSlash || group == "" {
		return false
	}
	return group == "ray.io" || strings.HasSuffix(group, ".ray.io")
}

// HasRayOwnerOrLabel reports whether an object's labels or ownerReferences indicate KubeRay
// ownership (ray.io/node-type label or RayCluster / RayJob / RayService / ray.io/* owner).
func HasRayOwnerOrLabel(ownerRefs []metav1.OwnerReference, labels map[string]string) (bool, string) {
	if labels != nil {
		if nodeType := strings.TrimSpace(labels[LabelRayNodeType]); nodeType != "" {
			return true, fmt.Sprintf("label %s=%q", LabelRayNodeType, nodeType)
		}
	}
	for _, ref := range ownerRefs {
		kind := strings.TrimSpace(ref.Kind)
		apiVer := strings.TrimSpace(ref.APIVersion)
		if kind == KindRayCluster || kind == KindRayJob || kind == KindRayService || isRayAPIGroup(apiVer) {
			return true, fmt.Sprintf("owner %s %q (%s)", kind, strings.TrimSpace(ref.Name), apiVer)
		}
	}
	return false, ""
}

// IsRayPod reports whether pod is directly labeled or owned by KubeRay (RayCluster / RayJob).
func IsRayPod(pod *corev1.Pod) (bool, string) {
	if pod == nil {
		return false, ""
	}
	return HasRayOwnerOrLabel(pod.OwnerReferences, pod.Labels)
}

// IsRayClusterMemberPod reports whether pod is a KubeRay head or worker Pod directly
// owned by a ray.io RayCluster controller OwnerReference.
func IsRayClusterMemberPod(pod *corev1.Pod) bool {
	if pod == nil || pod.Labels == nil {
		return false
	}
	nt := strings.TrimSpace(pod.Labels[LabelRayNodeType])
	if nt != "head" && nt != "worker" {
		return false
	}
	ref, ok := findControllerOwnerRef(pod, KindRayCluster)
	return ok && isRayAPIGroup(ref.APIVersion) && strings.TrimSpace(ref.Name) != ""
}

// ContainerGPUCount returns the number of nvidia.com/gpu devices requested by c.
func ContainerGPUCount(c *corev1.Container) int64 {
	if c == nil {
		return 0
	}
	const gpuResource = corev1.ResourceName("nvidia.com/gpu")
	if q, ok := c.Resources.Limits[gpuResource]; ok && !q.IsZero() && q.Value() > 0 {
		return q.Value()
	}
	if q, ok := c.Resources.Requests[gpuResource]; ok && !q.IsZero() && q.Value() > 0 {
		return q.Value()
	}
	return 0
}

// HasPrivilegedContainer reports whether any container or initContainer in pod
// runs with securityContext.privileged=true, returning (true, containerName).
func HasPrivilegedContainer(pod *corev1.Pod) (bool, string) {
	if pod == nil {
		return false, ""
	}
	for i := range pod.Spec.Containers {
		c := &pod.Spec.Containers[i]
		if c.SecurityContext != nil && c.SecurityContext.Privileged != nil && *c.SecurityContext.Privileged {
			return true, c.Name
		}
	}
	for i := range pod.Spec.InitContainers {
		c := &pod.Spec.InitContainers[i]
		if c.SecurityContext != nil && c.SecurityContext.Privileged != nil && *c.SecurityContext.Privileged {
			return true, c.Name
		}
	}
	for i := range pod.Spec.EphemeralContainers {
		c := &pod.Spec.EphemeralContainers[i]
		if c.SecurityContext != nil && c.SecurityContext.Privileged != nil && *c.SecurityContext.Privileged {
			return true, c.Name
		}
	}
	return false, ""
}

func isBypassedLinuxCapability(raw corev1.Capability) bool {
	trimmed := strings.TrimPrefix(strings.ToUpper(strings.TrimSpace(string(raw))), "CAP_")
	switch trimmed {
	case "SYS_ADMIN", "SYS_PTRACE", "SYS_RAWIO", "DAC_READ_SEARCH", "ALL":
		return true
	default:
		return false
	}
}

// IsHibernautLocalhostSeccompProfile reports whether localhostProfile names one of
// Hibernaut's own hardened node seccomp profiles rather than a custom tenant profile.
func IsHibernautLocalhostSeccompProfile(localhostProfile string) bool {
	switch strings.TrimSpace(localhostProfile) {
	case internalauth.SeccompProfileRelPath,
		internalauth.LegacySeccompRelPath,
		internalauth.CompatCRIUSeccompRelPath,
		internalauth.CRIUSeccompProfileRelPath:
		return true
	default:
		return false
	}
}

// IsUnsafeLoaderConfigMountPath reports whether a container VolumeMount path
// covers "/" or "/etc" itself or any dynamic-linker preload/cache/config path
// (/etc/ld.so.*) where a shared or user-supplied volume could tamper with ld.so
// preload or library search state across containers.
// Harmless sibling mounts such as /etc/localtime, /etc/ssl/certs, /etc/pki,
// /etc/hosts, or /etc/resolv.conf return false.
func IsUnsafeLoaderConfigMountPath(mountPath string) bool {
	trimmed := strings.TrimSpace(mountPath)
	if trimmed == "" {
		return false
	}
	clean := filepath.Clean("/" + trimmed)
	return clean == "/" || clean == "/etc" || strings.HasPrefix(clean, "/etc/ld.so.")
}

// HibernautTmpVolumeName returns the isolated per-container emptyDir volume name
// injected at /tmp for a readOnlyRootFilesystem=true container at index containerIdx.
// Container index 0 uses "hibernaut-tmp" for backward compatibility; additional
// containers use "hibernaut-tmp-<idx>" so /tmp is never shared across containers.
func HibernautTmpVolumeName(containerIdx int) string {
	if containerIdx <= 0 {
		return "hibernaut-tmp"
	}
	return fmt.Sprintf("hibernaut-tmp-%d", containerIdx)
}

// IsHibernautTmpVolumeName reports whether name matches Hibernaut's internal
// per-container /tmp emptyDir naming convention ("hibernaut-tmp" or "hibernaut-tmp-<idx>").
func IsHibernautTmpVolumeName(name string) bool {
	trimmed := strings.TrimSpace(name)
	if trimmed == "hibernaut-tmp" {
		return true
	}
	if !strings.HasPrefix(trimmed, "hibernaut-tmp-") {
		return false
	}
	rest := strings.TrimPrefix(trimmed, "hibernaut-tmp-")
	idx, err := strconv.Atoi(rest)
	return err == nil && idx >= 0 && strconv.Itoa(idx) == rest
}

// HibernautCriuWorkVolumeName returns the isolated per-container emptyDir volume
// name injected at /var/criu-work for a readOnlyRootFilesystem=true container.
func HibernautCriuWorkVolumeName(containerIdx int) string {
	if containerIdx <= 0 {
		return "hibernaut-criu-work"
	}
	return fmt.Sprintf("hibernaut-criu-work-%d", containerIdx)
}

// IsHibernautCriuWorkVolumeName reports whether name matches Hibernaut's internal
// per-container /var/criu-work emptyDir naming convention.
func IsHibernautCriuWorkVolumeName(name string) bool {
	trimmed := strings.TrimSpace(name)
	if trimmed == "hibernaut-criu-work" {
		return true
	}
	if !strings.HasPrefix(trimmed, "hibernaut-criu-work-") {
		return false
	}
	rest := strings.TrimPrefix(trimmed, "hibernaut-criu-work-")
	idx, err := strconv.Atoi(rest)
	return err == nil && idx >= 0 && strconv.Itoa(idx) == rest
}

func cleanContainerMountPath(mountPath string) (string, bool) {
	trimmed := strings.TrimSpace(mountPath)
	if trimmed == "" {
		return "", false
	}
	return filepath.Clean("/" + trimmed), true
}

func isTmpOrBeneathTmpMountPath(mountPath string) (string, bool) {
	clean, ok := cleanContainerMountPath(mountPath)
	if !ok {
		return "", false
	}
	if clean == "/tmp" || strings.HasPrefix(clean, "/tmp/") {
		return clean, true
	}
	return clean, false
}

// IsReservedHibernautVolumeName reports whether name collides with any reserved
// Hibernaut internal volume name ("hibernaut-tmp", "hibernaut-tmp-*",
// "hibernaut-criu-work", "hibernaut-criu-work-*", "snapshot-control",
// "snapshot-cuda", "hibernaut-cuinterpose", or "spot-bin").
func IsReservedHibernautVolumeName(name string) bool {
	trimmed := strings.TrimSpace(name)
	if trimmed == "" {
		return false
	}
	switch trimmed {
	case "hibernaut-tmp",
		"hibernaut-criu-work",
		"hibernaut-gang",
		"snapshot-control",
		"snapshot-cuda",
		"hibernaut-cuinterpose",
		"spot-bin":
		return true
	}
	return strings.HasPrefix(trimmed, "hibernaut-tmp-") || strings.HasPrefix(trimmed, "hibernaut-criu-work-")
}

func isHibernautInternalControlInitName(name string) bool {
	switch strings.TrimSpace(name) {
	case "hibernaut-cuinterpose-init", "hibernaut-control-init", "hibernaut-restore-init":
		return true
	default:
		return false
	}
}

// PodHasAnyTmpVolumeMount reports whether any container, initContainer, or
// ephemeralContainer in pod mounts a volume at /tmp or beneath /tmp/.
// On an unmutated incoming Pod (before webhook Pass-1 injection), any /tmp or
// /tmp/* mount is user-defined and must bypass Hibernaut mutation.
func PodHasAnyTmpVolumeMount(pod *corev1.Pod) (bool, string) {
	if pod == nil {
		return false, ""
	}
	check := func(role, cname string, mounts []corev1.VolumeMount) (bool, string) {
		for _, vm := range mounts {
			if _, isTmp := isTmpOrBeneathTmpMountPath(vm.MountPath); isTmp {
				return true, fmt.Sprintf("%s %q mounts user-defined volume %q at %q (/tmp or beneath /tmp/), which is not supported in GKE Hibernaut; pod admitted unmutated", role, cname, vm.Name, vm.MountPath)
			}
		}
		return false, ""
	}
	for i := range pod.Spec.Containers {
		if ok, reason := check("Container", pod.Spec.Containers[i].Name, pod.Spec.Containers[i].VolumeMounts); ok {
			return true, reason
		}
	}
	for i := range pod.Spec.InitContainers {
		if ok, reason := check("InitContainer", pod.Spec.InitContainers[i].Name, pod.Spec.InitContainers[i].VolumeMounts); ok {
			return true, reason
		}
	}
	for i := range pod.Spec.EphemeralContainers {
		if ok, reason := check("EphemeralContainer", pod.Spec.EphemeralContainers[i].Name, pod.Spec.EphemeralContainers[i].VolumeMounts); ok {
			return true, reason
		}
	}
	return false, ""
}

// PodHasReservedHibernautMountOrVolume inspects an unmutated Pod or PodTemplateSpec
// and reports whether it declares any reserved Hibernaut internal volume name or
// mounts any volume at /tmp, /tmp/*, /var, /var/criu-work, /var/criu-work/*,
// /snapshot-control, /snapshot-control/*, /spot-bin, or /spot-bin/*.
func PodHasReservedHibernautMountOrVolume(pod *corev1.Pod) (bool, string) {
	return podHasReservedHibernautMountOrVolume(pod, false)
}

const rayWaitGCSInitContainerName = "wait-gcs-ready"

type rayTmpMountCounts struct {
	primary map[string]int
	waitGCS map[string]int
}

func isRayWorkerPod(pod *corev1.Pod) bool {
	return IsRayClusterMemberPod(pod) && strings.TrimSpace(pod.Labels[LabelRayNodeType]) == "worker"
}

func isCleanRayTmpVolumeMount(vm corev1.VolumeMount, cleanPath string) (string, bool) {
	vName := strings.TrimSpace(vm.Name)
	if vName == "" || cleanPath != "/tmp/ray" || vm.ReadOnly || vm.SubPath != "" || vm.SubPathExpr != "" {
		return "", false
	}
	return vName, true
}

func collectRayTmpMountCounts(pod *corev1.Pod) rayTmpMountCounts {
	counts := rayTmpMountCounts{
		primary: make(map[string]int),
		waitGCS: make(map[string]int),
	}
	if pod == nil || !IsRayClusterMemberPod(pod) {
		return counts
	}
	if len(pod.Spec.Containers) > 0 {
		for _, vm := range pod.Spec.Containers[0].VolumeMounts {
			clean, ok := cleanContainerMountPath(vm.MountPath)
			if !ok {
				continue
			}
			if vName, valid := isCleanRayTmpVolumeMount(vm, clean); valid {
				counts.primary[vName]++
			}
		}
	}
	if isRayWorkerPod(pod) {
		for i := range pod.Spec.InitContainers {
			ic := &pod.Spec.InitContainers[i]
			if ic.Name != rayWaitGCSInitContainerName || ic.RestartPolicy != nil {
				continue
			}
			for _, vm := range ic.VolumeMounts {
				clean, ok := cleanContainerMountPath(vm.MountPath)
				if !ok {
					continue
				}
				if vName, valid := isCleanRayTmpVolumeMount(vm, clean); valid {
					counts.waitGCS[vName]++
				}
			}
		}
	}
	return counts
}

// PodHasReservedHibernautMountOrVolumeAllowingRayTmp matches PodHasReservedHibernautMountOrVolume
// while permitting a single Pod-local writable emptyDir mounted at exact path /tmp/ray
// on containers[0] of a RayCluster head or worker Pod (plus, on worker Pods, the same
// emptyDir mounted at /tmp/ray by KubeRay's non-sidecar wait-gcs-ready init container).
// Callers must gate this strictly to opted-in multi-node Ray Pods when multiNode.ray.enabled is true.
func PodHasReservedHibernautMountOrVolumeAllowingRayTmp(pod *corev1.Pod) (bool, string) {
	return podHasReservedHibernautMountOrVolume(pod, true)
}

func isAllowedRayTmpMount(
	pod *corev1.Pod,
	allowRayTmp bool,
	role string,
	cname string,
	containerIdx int,
	isSidecarInit bool,
	vm corev1.VolumeMount,
	cleanPath string,
	volumesByName map[string]*corev1.Volume,
	duplicateVolName map[string]bool,
	volMountCount map[string]int,
	rayTmpCounts rayTmpMountCounts,
) bool {
	if !allowRayTmp || isSidecarInit || !IsRayClusterMemberPod(pod) {
		return false
	}
	allowedContainer := (role == "Container" && containerIdx == 0) ||
		(role == "InitContainer" && cname == rayWaitGCSInitContainerName && isRayWorkerPod(pod))
	if !allowedContainer {
		return false
	}
	vName, valid := isCleanRayTmpVolumeMount(vm, cleanPath)
	if !valid || IsReservedHibernautVolumeName(vName) || duplicateVolName[vName] {
		return false
	}
	waitCount := rayTmpCounts.waitGCS[vName]
	if rayTmpCounts.primary[vName] != 1 || waitCount > 1 || volMountCount[vName] != 1+waitCount {
		return false
	}
	return isPureEmptyDirVolumeWithMediums(volumesByName[vName], corev1.StorageMediumDefault, corev1.StorageMediumMemory)
}

func podHasReservedHibernautMountOrVolume(pod *corev1.Pod, allowRayTmp bool) (bool, string) {
	if pod == nil {
		return false, ""
	}
	var (
		volumesByName    map[string]*corev1.Volume
		duplicateVolName map[string]bool
		volMountCount    map[string]int
		rayTmpCounts     rayTmpMountCounts
	)
	if allowRayTmp {
		volumesByName = make(map[string]*corev1.Volume, len(pod.Spec.Volumes))
		duplicateVolName = make(map[string]bool)
		volMountCount = make(map[string]int)
		rayTmpCounts = collectRayTmpMountCounts(pod)
	}
	for i := range pod.Spec.Volumes {
		vName := strings.TrimSpace(pod.Spec.Volumes[i].Name)
		if IsReservedHibernautVolumeName(vName) {
			return true, fmt.Sprintf("Pod declares reserved Hibernaut volume name %q, which is not supported in GKE Hibernaut; pod admitted unmutated", vName)
		}
		if allowRayTmp && vName != "" {
			if _, exists := volumesByName[vName]; exists {
				duplicateVolName[vName] = true
			} else {
				volumesByName[vName] = &pod.Spec.Volumes[i]
			}
		}
	}
	if allowRayTmp {
		countMounts := func(mounts []corev1.VolumeMount) {
			for _, vm := range mounts {
				if vName := strings.TrimSpace(vm.Name); vName != "" {
					volMountCount[vName]++
				}
			}
		}
		for i := range pod.Spec.Containers {
			countMounts(pod.Spec.Containers[i].VolumeMounts)
		}
		for i := range pod.Spec.InitContainers {
			countMounts(pod.Spec.InitContainers[i].VolumeMounts)
		}
		for i := range pod.Spec.EphemeralContainers {
			countMounts(pod.Spec.EphemeralContainers[i].VolumeMounts)
		}
	}
	check := func(role, cname string, containerIdx int, isSidecarInit bool, mounts []corev1.VolumeMount) (bool, string) {
		for _, vm := range mounts {
			vName := strings.TrimSpace(vm.Name)
			if IsReservedHibernautVolumeName(vName) {
				return true, fmt.Sprintf("%s %q references reserved Hibernaut volume name %q at %q, which is not supported in GKE Hibernaut; pod admitted unmutated", role, cname, vName, vm.MountPath)
			}
			clean, ok := cleanContainerMountPath(vm.MountPath)
			if !ok {
				continue
			}
			switch {
			case clean == "/tmp" || strings.HasPrefix(clean, "/tmp/"):
				if isAllowedRayTmpMount(pod, allowRayTmp, role, cname, containerIdx, isSidecarInit, vm, clean, volumesByName, duplicateVolName, volMountCount, rayTmpCounts) {
					continue
				}
				return true, fmt.Sprintf("%s %q mounts user-defined volume %q at %q (/tmp or beneath /tmp/), which is not supported in GKE Hibernaut; pod admitted unmutated", role, cname, vm.Name, vm.MountPath)
			case clean == "/var":
				return true, fmt.Sprintf("%s %q mounts user-defined volume %q at %q covering /var/criu-work, which is not supported in GKE Hibernaut; pod admitted unmutated", role, cname, vm.Name, vm.MountPath)
			case clean == "/var/criu-work" || strings.HasPrefix(clean, "/var/criu-work/"):
				return true, fmt.Sprintf("%s %q mounts user-defined volume %q at %q (/var/criu-work or beneath /var/criu-work/), which is not supported in GKE Hibernaut; pod admitted unmutated", role, cname, vm.Name, vm.MountPath)
			case clean == "/snapshot-control" || strings.HasPrefix(clean, "/snapshot-control/"):
				return true, fmt.Sprintf("%s %q mounts user-defined volume %q at %q (/snapshot-control or beneath /snapshot-control/), which is not supported in GKE Hibernaut; pod admitted unmutated", role, cname, vm.Name, vm.MountPath)
			case clean == "/spot-bin" || strings.HasPrefix(clean, "/spot-bin/"):
				return true, fmt.Sprintf("%s %q mounts user-defined volume %q at %q (/spot-bin or beneath /spot-bin/), which is not supported in GKE Hibernaut; pod admitted unmutated", role, cname, vm.Name, vm.MountPath)
			}
		}
		return false, ""
	}
	for i := range pod.Spec.Containers {
		if ok, reason := check("Container", pod.Spec.Containers[i].Name, i, false, pod.Spec.Containers[i].VolumeMounts); ok {
			return true, reason
		}
	}
	for i := range pod.Spec.InitContainers {
		isSidecar := pod.Spec.InitContainers[i].RestartPolicy != nil
		if ok, reason := check("InitContainer", pod.Spec.InitContainers[i].Name, i, isSidecar, pod.Spec.InitContainers[i].VolumeMounts); ok {
			return true, reason
		}
	}
	for i := range pod.Spec.EphemeralContainers {
		if ok, reason := check("EphemeralContainer", pod.Spec.EphemeralContainers[i].Name, i, false, pod.Spec.EphemeralContainers[i].VolumeMounts); ok {
			return true, reason
		}
	}
	return false, ""
}

func isPureEmptyDirVolumeWithMediums(v *corev1.Volume, allowed ...corev1.StorageMedium) bool {
	if v == nil || v.EmptyDir == nil {
		return false
	}
	rest := v.VolumeSource
	rest.EmptyDir = nil
	if !reflect.ValueOf(rest).IsZero() {
		return false
	}
	if len(allowed) == 0 {
		return true
	}
	return slices.Contains(allowed, v.EmptyDir.Medium)
}

// ParseAllowedRuntimeClasses parses a comma- or whitespace-separated list of
// opt-in spec.runtimeClassName values (in addition to unset and "runc"). It
// returns the deduplicated allowlist entries and any entries matching known
// sandbox/microVM runtime names (gvisor, runsc, kata, firecracker) so callers
// can emit a startup warning.
func ParseAllowedRuntimeClasses(raw string) (allowed []string, suspicious []string) {
	tokens := strings.FieldsFunc(raw, func(r rune) bool {
		return r == ',' || r == ' ' || r == '\t' || r == '\n' || r == '\r'
	})
	if len(tokens) == 0 {
		return nil, nil
	}
	seen := make(map[string]struct{}, len(tokens))
	for _, tok := range tokens {
		name := strings.TrimSpace(tok)
		if name == "" {
			continue
		}
		if _, dup := seen[name]; dup {
			continue
		}
		seen[name] = struct{}{}
		allowed = append(allowed, name)
		low := strings.ToLower(name)
		if strings.Contains(low, "gvisor") ||
			strings.Contains(low, "runsc") ||
			strings.Contains(low, "kata") ||
			strings.Contains(low, "firecracker") {
			suspicious = append(suspicious, name)
		}
	}
	return allowed, suspicious
}

// IsRuntimeClassAllowed reports whether runtimeClassName is permitted for
// Hibernaut checkpoint/restore. By default only nil, "", and exact "runc" are
// allowed ("nvidia" is intentionally excluded unless opted in via extraAllowed).
func IsRuntimeClassAllowed(runtimeClassName *string, extraAllowed []string) bool {
	if runtimeClassName == nil {
		return true
	}
	rc := strings.TrimSpace(*runtimeClassName)
	if rc == "" || rc == "runc" {
		return true
	}
	for _, entry := range extraAllowed {
		if strings.TrimSpace(entry) == rc {
			return true
		}
	}
	return false
}

// IsCustomAllowedRuntimeClass reports whether runtimeClassName is a non-empty
// entry outside the default allowlist ("runc") that was explicitly permitted by
// extraAllowed.
func IsCustomAllowedRuntimeClass(runtimeClassName *string, extraAllowed []string) bool {
	if runtimeClassName == nil {
		return false
	}
	rc := strings.TrimSpace(*runtimeClassName)
	if rc == "" || rc == "runc" {
		return false
	}
	for _, entry := range extraAllowed {
		if strings.TrimSpace(entry) == rc {
			return true
		}
	}
	return false
}

// PodHasUnsupportedRuntimeClass reports whether pod sets spec.runtimeClassName
// to a value outside the default allowlist (unset, "", or "runc") and extraAllowed.
func PodHasUnsupportedRuntimeClass(pod *corev1.Pod, extraAllowed []string) (bool, string) {
	if pod == nil || IsRuntimeClassAllowed(pod.Spec.RuntimeClassName, extraAllowed) {
		return false, ""
	}
	rc := strings.TrimSpace(*pod.Spec.RuntimeClassName)
	return true, fmt.Sprintf("Pod specifies spec.runtimeClassName=%q, which is outside the allowed runtimeClassName list (default: unset or \"runc\"); bypassing Hibernaut mutation", rc)
}

// PodRequiresSecurityBypass reports whether pod requests elevated host access,
// hostPath mounts, shareProcessNamespace=true, volumeMounts covering /etc,
// /etc/ld.so.*, or /var, user-defined or improperly shared volumeMounts at /tmp,
// /var/criu-work, /snapshot-control, or /spot-bin, reserved Hibernaut volume
// names mounted on unauthorized containers or paths, dangerous Linux capabilities,
// unmasked /proc, unconfined seccomp, ephemeralContainers, or reserved Hibernaut
// agent hostPorts (18443/2113) that must bypass Hibernaut checkpoint/restore
// mutation.
func PodRequiresSecurityBypass(pod *corev1.Pod) (bool, string) {
	return podRequiresSecurityBypass(pod, false)
}

// PodRequiresSecurityBypassAllowingRayTmp matches PodRequiresSecurityBypass while permitting
// a single Pod-local writable emptyDir mounted at exact path /tmp/ray on containers[0] of a
// RayCluster head or worker Pod (plus, on worker Pods, the same emptyDir mounted at /tmp/ray
// by KubeRay's non-sidecar wait-gcs-ready init container). Callers must gate this strictly to
// opted-in multi-node Ray Pods when multiNode.ray.enabled is true.
func PodRequiresSecurityBypassAllowingRayTmp(pod *corev1.Pod) (bool, string) {
	return podRequiresSecurityBypass(pod, true)
}

func podRequiresSecurityBypass(pod *corev1.Pod, allowRayTmp bool) (bool, string) {
	if pod == nil {
		return false, ""
	}
	if isPriv, cname := HasPrivilegedContainer(pod); isPriv {
		return true, fmt.Sprintf("Privileged container %q (securityContext.privileged=true) is not supported in GKE Hibernaut; pod admitted unmutated", cname)
	}
	if pod.Spec.ShareProcessNamespace != nil && *pod.Spec.ShareProcessNamespace {
		return true, "Pod sets spec.shareProcessNamespace=true, which shares PID/procfs/preload state across containers and is not supported in GKE Hibernaut; pod admitted unmutated"
	}
	volumesByName := make(map[string]*corev1.Volume, len(pod.Spec.Volumes))
	duplicateVolName := make(map[string]bool)
	for i := range pod.Spec.Volumes {
		v := &pod.Spec.Volumes[i]
		if v.HostPath != nil {
			return true, fmt.Sprintf("Volume %q uses hostPath (%q), which is not supported in GKE Hibernaut; pod admitted unmutated", v.Name, v.HostPath.Path)
		}
		vName := strings.TrimSpace(v.Name)
		if _, exists := volumesByName[vName]; exists {
			duplicateVolName[vName] = true
		} else {
			volumesByName[vName] = v
		}
	}
	for i := range pod.Spec.Volumes {
		v := &pod.Spec.Volumes[i]
		vName := strings.TrimSpace(v.Name)
		if !IsReservedHibernautVolumeName(vName) {
			continue
		}
		if duplicateVolName[vName] {
			return true, fmt.Sprintf("Pod declares duplicate reserved Hibernaut volume name %q; pod admitted unmutated", vName)
		}
		switch {
		case vName == "hibernaut-cuinterpose" || vName == "spot-bin":
			return true, fmt.Sprintf("Pod declares reserved Hibernaut volume name %q, which is not supported in GKE Hibernaut; pod admitted unmutated", vName)
		case vName == "snapshot-cuda":
			if !isPureEmptyDirVolumeWithMediums(v, corev1.StorageMediumMemory) {
				return true, fmt.Sprintf("Reserved volume %q must be a memory-backed emptyDir (medium=Memory); pod admitted unmutated", vName)
			}
		case vName == "snapshot-control":
			if !isPureEmptyDirVolumeWithMediums(v, corev1.StorageMediumDefault, corev1.StorageMediumMemory) {
				return true, fmt.Sprintf("Reserved volume %q must be an isolated emptyDir; pod admitted unmutated", vName)
			}
		case vName == "hibernaut-tmp" || strings.HasPrefix(vName, "hibernaut-tmp-"):
			if !IsHibernautTmpVolumeName(vName) || !isPureEmptyDirVolumeWithMediums(v, corev1.StorageMediumDefault) {
				return true, fmt.Sprintf("Reserved volume %q must be an isolated default-medium emptyDir; pod admitted unmutated", vName)
			}
		case vName == "hibernaut-criu-work" || strings.HasPrefix(vName, "hibernaut-criu-work-"):
			if !IsHibernautCriuWorkVolumeName(vName) || !isPureEmptyDirVolumeWithMediums(v, corev1.StorageMediumDefault) {
				return true, fmt.Sprintf("Reserved volume %q must be an isolated default-medium emptyDir; pod admitted unmutated", vName)
			}
		}
	}
	if pod.Spec.SecurityContext != nil && pod.Spec.SecurityContext.SeccompProfile != nil {
		sp := pod.Spec.SecurityContext.SeccompProfile
		if sp.Type == corev1.SeccompProfileTypeUnconfined {
			return true, "Pod securityContext.seccompProfile.type=Unconfined is not supported in GKE Hibernaut; pod admitted unmutated"
		}
		if sp.Type == corev1.SeccompProfileTypeLocalhost {
			lp := ""
			if sp.LocalhostProfile != nil {
				lp = strings.TrimSpace(*sp.LocalhostProfile)
			}
			if !IsHibernautLocalhostSeccompProfile(lp) {
				return true, fmt.Sprintf("Pod securityContext.seccompProfile.localhostProfile=%q is a custom Localhost seccomp profile not managed by Hibernaut; pod admitted unmutated", lp)
			}
		}
	}

	volMountCount := make(map[string]int)
	var rayTmpCounts rayTmpMountCounts
	if allowRayTmp {
		rayTmpCounts = collectRayTmpMountCounts(pod)
	}
	cudaVolTainted := false
	controlVolTainted := false
	gangVolTainted := false
	podHasGangID := pod.Annotations != nil && strings.TrimSpace(pod.Annotations["hibernaut.gke.io/gang-id"]) != ""
	recordMounts := func(role, cname string, containerIdx int, isSidecarInit bool, mounts []corev1.VolumeMount) {
		for _, vm := range mounts {
			vName := strings.TrimSpace(vm.Name)
			volMountCount[vName]++
			clean, _ := cleanContainerMountPath(vm.MountPath)
			if vName == "snapshot-cuda" {
				authorizedInit := role == "InitContainer" && !isSidecarInit && (cname == "hibernaut-cuinterpose-init" || (cname == "hibernaut-gang-init" && podHasGangID))
				authorizedMain := role == "Container" && containerIdx == 0 && vm.ReadOnly
				if clean != "/tmp/snapshot-cuda" || vm.SubPath != "" || vm.SubPathExpr != "" || (!authorizedInit && !authorizedMain) {
					cudaVolTainted = true
				}
			}
			if vName == "hibernaut-gang" {
				authorizedMain := role == "Container" && containerIdx == 0 && vm.ReadOnly && podHasGangID
				if clean != "/hibernaut-gang" || vm.SubPath != "" || vm.SubPathExpr != "" || !authorizedMain {
					gangVolTainted = true
				}
			}
			if vName == "snapshot-control" {
				authorizedInit := role == "InitContainer" && !isSidecarInit && isHibernautInternalControlInitName(cname)
				authorizedMain := role == "Container" && containerIdx == 0
				if clean != "/snapshot-control" || vm.ReadOnly || vm.SubPath != "" || vm.SubPathExpr != "" || (!authorizedInit && !authorizedMain) {
					controlVolTainted = true
				}
			}
		}
	}
	for i := range pod.Spec.Containers {
		recordMounts("Container", pod.Spec.Containers[i].Name, i, false, pod.Spec.Containers[i].VolumeMounts)
	}
	for i := range pod.Spec.InitContainers {
		isSidecar := pod.Spec.InitContainers[i].RestartPolicy != nil
		recordMounts("InitContainer", pod.Spec.InitContainers[i].Name, i, isSidecar, pod.Spec.InitContainers[i].VolumeMounts)
	}
	for i := range pod.Spec.EphemeralContainers {
		recordMounts("EphemeralContainer", pod.Spec.EphemeralContainers[i].Name, i, false, pod.Spec.EphemeralContainers[i].VolumeMounts)
	}

	hasExplicitVolumes := len(pod.Spec.Volumes) > 0

	isAllowedInternalTmpMount := func(role, cname string, containerIdx int, isSidecarInit, roRoot bool, vm corev1.VolumeMount, cleanPath string) bool {
		vName := strings.TrimSpace(vm.Name)
		if duplicateVolName[vName] || vm.SubPath != "" || vm.SubPathExpr != "" {
			return false
		}
		if cleanPath == "/tmp/snapshot-cuda" && vName == "snapshot-cuda" && !cudaVolTainted {
			authorizedInit := role == "InitContainer" && !isSidecarInit && (cname == "hibernaut-cuinterpose-init" || (cname == "hibernaut-gang-init" && podHasGangID))
			authorizedMain := role == "Container" && containerIdx == 0 && vm.ReadOnly
			if !authorizedInit && !authorizedMain {
				return false
			}
			if hasExplicitVolumes && !isPureEmptyDirVolumeWithMediums(volumesByName[vName], corev1.StorageMediumMemory) {
				return false
			}
			return true
		}
		if cleanPath == "/tmp" && role == "Container" && roRoot && !vm.ReadOnly {
			expectedNameMatch := false
			if containerIdx == 0 {
				expectedNameMatch = vName == "hibernaut-tmp" || vName == "hibernaut-tmp-0"
			} else {
				expectedNameMatch = vName == HibernautTmpVolumeName(containerIdx)
			}
			if !expectedNameMatch || volMountCount[vName] != 1 {
				return false
			}
			if hasExplicitVolumes && !isPureEmptyDirVolumeWithMediums(volumesByName[vName], corev1.StorageMediumDefault) {
				return false
			}
			return true
		}
		return false
	}

	isAllowedInternalCriuWorkMount := func(role string, containerIdx int, roRoot bool, vm corev1.VolumeMount, cleanPath string) bool {
		vName := strings.TrimSpace(vm.Name)
		if cleanPath != "/var/criu-work" || role != "Container" || !roRoot || vm.ReadOnly {
			return false
		}
		if duplicateVolName[vName] || vm.SubPath != "" || vm.SubPathExpr != "" {
			return false
		}
		if vName != HibernautCriuWorkVolumeName(containerIdx) || volMountCount[vName] != 1 {
			return false
		}
		if hasExplicitVolumes && !isPureEmptyDirVolumeWithMediums(volumesByName[vName], corev1.StorageMediumDefault) {
			return false
		}
		return true
	}

	isAllowedInternalGangMount := func(role string, containerIdx int, vm corev1.VolumeMount, cleanPath string) bool {
		vName := strings.TrimSpace(vm.Name)
		if !podHasGangID || cleanPath != "/hibernaut-gang" || vName != "hibernaut-gang" || !vm.ReadOnly || gangVolTainted {
			return false
		}
		if duplicateVolName[vName] || vm.SubPath != "" || vm.SubPathExpr != "" || volMountCount[vName] != 1 {
			return false
		}
		if hasExplicitVolumes && !isPureEmptyDirVolumeWithMediums(volumesByName[vName], corev1.StorageMediumMemory) {
			return false
		}
		return role == "Container" && containerIdx == 0
	}

	isAllowedInternalControlMount := func(role, cname string, containerIdx int, isSidecarInit bool, vm corev1.VolumeMount, cleanPath string) bool {
		vName := strings.TrimSpace(vm.Name)
		if cleanPath != "/snapshot-control" || vName != "snapshot-control" || vm.ReadOnly || controlVolTainted {
			return false
		}
		if duplicateVolName[vName] || vm.SubPath != "" || vm.SubPathExpr != "" {
			return false
		}
		authorizedInit := role == "InitContainer" && !isSidecarInit && isHibernautInternalControlInitName(cname)
		authorizedMain := role == "Container" && containerIdx == 0
		if !authorizedInit && !authorizedMain {
			return false
		}
		if hasExplicitVolumes && !isPureEmptyDirVolumeWithMediums(volumesByName[vName], corev1.StorageMediumDefault, corev1.StorageMediumMemory) {
			return false
		}
		return true
	}

	checkSecCtx := func(role, cname string, sc *corev1.SecurityContext) (bool, string) {
		if sc == nil {
			return false, ""
		}
		if sc.Capabilities != nil {
			for _, capVal := range sc.Capabilities.Add {
				if isBypassedLinuxCapability(capVal) {
					return true, fmt.Sprintf("%s %q adds elevated Linux capability %q, which is not supported in GKE Hibernaut; pod admitted unmutated", role, cname, string(capVal))
				}
			}
		}
		if sc.ProcMount != nil && *sc.ProcMount == corev1.UnmaskedProcMount {
			return true, fmt.Sprintf("%s %q sets securityContext.procMount=Unmasked, which is not supported in GKE Hibernaut; pod admitted unmutated", role, cname)
		}
		if sc.SeccompProfile != nil {
			if sc.SeccompProfile.Type == corev1.SeccompProfileTypeUnconfined {
				return true, fmt.Sprintf("%s %q sets securityContext.seccompProfile.type=Unconfined, which is not supported in GKE Hibernaut; pod admitted unmutated", role, cname)
			}
			if sc.SeccompProfile.Type == corev1.SeccompProfileTypeLocalhost {
				lp := ""
				if sc.SeccompProfile.LocalhostProfile != nil {
					lp = strings.TrimSpace(*sc.SeccompProfile.LocalhostProfile)
				}
				if !IsHibernautLocalhostSeccompProfile(lp) {
					return true, fmt.Sprintf("%s %q sets custom securityContext.seccompProfile.localhostProfile=%q, which is not supported in GKE Hibernaut; pod admitted unmutated", role, cname, lp)
				}
			}
		}
		return false, ""
	}
	checkPorts := func(role, cname string, ports []corev1.ContainerPort) (bool, string) {
		for _, p := range ports {
			if p.HostPort == 18443 || p.HostPort == 2113 {
				return true, fmt.Sprintf("%s %q binds reserved Hibernaut agent hostPort %d; pod admitted unmutated", role, cname, p.HostPort)
			}
		}
		return false, ""
	}
	checkMounts := func(role, cname string, containerIdx int, isSidecarInit, roRoot bool, mounts []corev1.VolumeMount) (bool, string) {
		for _, vm := range mounts {
			vName := strings.TrimSpace(vm.Name)
			if IsUnsafeLoaderConfigMountPath(vm.MountPath) {
				return true, fmt.Sprintf("%s %q mounts volume %q at %q covering /etc or /etc/ld.so.*, which is not supported in GKE Hibernaut; pod admitted unmutated", role, cname, vm.Name, vm.MountPath)
			}
			cleanPath, hasPath := cleanContainerMountPath(vm.MountPath)
			if hasPath {
				switch {
				case cleanPath == "/var":
					return true, fmt.Sprintf("%s %q mounts volume %q at %q covering /var/criu-work, which is not supported in GKE Hibernaut; pod admitted unmutated", role, cname, vm.Name, vm.MountPath)
				case cleanPath == "/spot-bin" || strings.HasPrefix(cleanPath, "/spot-bin/"):
					return true, fmt.Sprintf("%s %q mounts volume %q at %q (/spot-bin or beneath /spot-bin/), which is not supported in GKE Hibernaut; pod admitted unmutated", role, cname, vm.Name, vm.MountPath)
				case cleanPath == "/tmp" || strings.HasPrefix(cleanPath, "/tmp/"):
					if !isAllowedInternalTmpMount(role, cname, containerIdx, isSidecarInit, roRoot, vm, cleanPath) &&
						!isAllowedRayTmpMount(pod, allowRayTmp, role, cname, containerIdx, isSidecarInit, vm, cleanPath, volumesByName, duplicateVolName, volMountCount, rayTmpCounts) {
						return true, fmt.Sprintf("%s %q mounts user-defined volume %q at %q (/tmp or beneath /tmp/), which is not supported in GKE Hibernaut; pod admitted unmutated", role, cname, vm.Name, vm.MountPath)
					}
				case cleanPath == "/var/criu-work" || strings.HasPrefix(cleanPath, "/var/criu-work/"):
					if !isAllowedInternalCriuWorkMount(role, containerIdx, roRoot, vm, cleanPath) {
						return true, fmt.Sprintf("%s %q mounts user-defined or shared volume %q at %q (/var/criu-work or beneath /var/criu-work/), which is not supported in GKE Hibernaut; pod admitted unmutated", role, cname, vm.Name, vm.MountPath)
					}
				case cleanPath == "/snapshot-control" || strings.HasPrefix(cleanPath, "/snapshot-control/"):
					if !isAllowedInternalControlMount(role, cname, containerIdx, isSidecarInit, vm, cleanPath) {
						return true, fmt.Sprintf("%s %q mounts unauthorized volume %q at %q (/snapshot-control or beneath /snapshot-control/), which is not supported in GKE Hibernaut; pod admitted unmutated", role, cname, vm.Name, vm.MountPath)
					}
				case cleanPath == "/hibernaut-gang" || strings.HasPrefix(cleanPath, "/hibernaut-gang/"):
					if !isAllowedInternalGangMount(role, containerIdx, vm, cleanPath) {
						return true, fmt.Sprintf("%s %q mounts unauthorized volume %q at %q (/hibernaut-gang or beneath /hibernaut-gang/), which is reserved for Hibernaut multi-node coordination; pod admitted unmutated", role, cname, vm.Name, vm.MountPath)
					}
				}
			}
			if IsReservedHibernautVolumeName(vName) {
				allowedReserved := false
				switch {
				case vName == "hibernaut-gang":
					allowedReserved = hasPath && cleanPath == "/hibernaut-gang" &&
						isAllowedInternalGangMount(role, containerIdx, vm, cleanPath)
				case vName == "snapshot-cuda":
					allowedReserved = hasPath && cleanPath == "/tmp/snapshot-cuda" &&
						isAllowedInternalTmpMount(role, cname, containerIdx, isSidecarInit, roRoot, vm, cleanPath)
				case vName == "snapshot-control":
					allowedReserved = hasPath && cleanPath == "/snapshot-control" &&
						isAllowedInternalControlMount(role, cname, containerIdx, isSidecarInit, vm, cleanPath)
				case vName == "hibernaut-tmp" || strings.HasPrefix(vName, "hibernaut-tmp-"):
					allowedReserved = hasPath && cleanPath == "/tmp" &&
						isAllowedInternalTmpMount(role, cname, containerIdx, isSidecarInit, roRoot, vm, cleanPath)
				case vName == "hibernaut-criu-work" || strings.HasPrefix(vName, "hibernaut-criu-work-"):
					allowedReserved = hasPath && cleanPath == "/var/criu-work" &&
						isAllowedInternalCriuWorkMount(role, containerIdx, roRoot, vm, cleanPath)
				}
				if !allowedReserved {
					return true, fmt.Sprintf("%s %q mounts reserved Hibernaut volume %q at %q, which is not supported in GKE Hibernaut; pod admitted unmutated", role, cname, vm.Name, vm.MountPath)
				}
			}
		}
		return false, ""
	}
	for i := range pod.Spec.Containers {
		c := &pod.Spec.Containers[i]
		if ok, reason := checkSecCtx("Container", c.Name, c.SecurityContext); ok {
			return true, reason
		}
		if ok, reason := checkPorts("Container", c.Name, c.Ports); ok {
			return true, reason
		}
		roRoot := c.SecurityContext != nil && c.SecurityContext.ReadOnlyRootFilesystem != nil && *c.SecurityContext.ReadOnlyRootFilesystem
		if ok, reason := checkMounts("Container", c.Name, i, false, roRoot, c.VolumeMounts); ok {
			return true, reason
		}
	}
	for i := range pod.Spec.InitContainers {
		c := &pod.Spec.InitContainers[i]
		if ok, reason := checkSecCtx("InitContainer", c.Name, c.SecurityContext); ok {
			return true, reason
		}
		if ok, reason := checkPorts("InitContainer", c.Name, c.Ports); ok {
			return true, reason
		}
		isSidecar := c.RestartPolicy != nil
		if ok, reason := checkMounts("InitContainer", c.Name, i, isSidecar, false, c.VolumeMounts); ok {
			return true, reason
		}
	}
	for i := range pod.Spec.EphemeralContainers {
		ec := &pod.Spec.EphemeralContainers[i]
		if ok, reason := checkSecCtx("EphemeralContainer", ec.Name, ec.SecurityContext); ok {
			return true, reason
		}
		if ok, reason := checkPorts("EphemeralContainer", ec.Name, ec.Ports); ok {
			return true, reason
		}
		if ok, reason := checkMounts("EphemeralContainer", ec.Name, i, false, false, ec.VolumeMounts); ok {
			return true, reason
		}
	}
	if len(pod.Spec.EphemeralContainers) > 0 {
		return true, fmt.Sprintf("Pod has %d active ephemeralContainer(s), which CRIU cannot checkpoint or restore safely; pod admitted unmutated", len(pod.Spec.EphemeralContainers))
	}
	return false, ""
}

// PodGPUCount returns the total number of nvidia.com/gpu devices requested across
// all containers in pod.
func PodGPUCount(pod *corev1.Pod) int64 {
	if pod == nil {
		return 0
	}
	var total int64
	for i := range pod.Spec.Containers {
		total += ContainerGPUCount(&pod.Spec.Containers[i])
	}
	return total
}

// IsSlurmPod reports whether pod is a Slurm, Slinky, or K8s Bridge pod, returning
// (true, detail) with a concise diagnostic description of the matched marker.
func IsSlurmPod(pod *corev1.Pod) (bool, string) {
	if pod == nil {
		return false, ""
	}
	for i := range pod.OwnerReferences {
		ref := &pod.OwnerReferences[i]
		kind := strings.TrimSpace(ref.Kind)
		apiVer := strings.TrimSpace(ref.APIVersion)
		if kind == "NodeSet" {
			return true, fmt.Sprintf("ownerReference Kind=NodeSet (%s)", ref.Name)
		}
		if strings.Contains(apiVer, "slinky.slurm.net") {
			return true, fmt.Sprintf("ownerReference apiVersion=%s (%s/%s)", apiVer, kind, ref.Name)
		}
	}
	if len(pod.Labels) > 0 {
		if strings.TrimSpace(pod.Labels["app.kubernetes.io/name"]) == "slurmd" {
			return true, `label app.kubernetes.io/name="slurmd"`
		}
		if strings.TrimSpace(pod.Labels[LabelReplicatedJobName]) == "slurmd" {
			return true, fmt.Sprintf("label %s=%q", LabelReplicatedJobName, "slurmd")
		}
		labelKeys := make([]string, 0, len(pod.Labels))
		for k := range pod.Labels {
			labelKeys = append(labelKeys, k)
		}
		slices.Sort(labelKeys)
		for _, k := range labelKeys {
			if strings.HasPrefix(k, "nodeset.slinky.slurm.net/") ||
				strings.HasPrefix(k, "slinky.slurm.net/") ||
				strings.HasPrefix(k, "slurm.gke.io/") ||
				strings.HasPrefix(k, "k8s-bridge.x-k8s.io/") {
				return true, fmt.Sprintf("label %s=%q", k, pod.Labels[k])
			}
		}
	}
	checkContainer := func(role string, c *corev1.Container) (bool, string) {
		cname := strings.TrimSpace(c.Name)
		if cname == "slurmd" || cname == "slurmstepd" {
			return true, fmt.Sprintf("%s name=%q", role, cname)
		}
		if len(c.Command) > 0 {
			cmd0 := strings.TrimSpace(c.Command[0])
			if cmd0 != "" && filepath.Base(cmd0) == "slurmd" {
				return true, fmt.Sprintf("%s %q command[0]=%q", role, cname, cmd0)
			}
		}
		if len(c.Args) > 0 {
			arg0 := strings.TrimSpace(c.Args[0])
			if arg0 != "" && filepath.Base(arg0) == "slurmd" {
				return true, fmt.Sprintf("%s %q args[0]=%q", role, cname, arg0)
			}
		}
		return false, ""
	}
	for i := range pod.Spec.Containers {
		if ok, detail := checkContainer("container", &pod.Spec.Containers[i]); ok {
			return true, detail
		}
	}
	for i := range pod.Spec.InitContainers {
		if ok, detail := checkContainer("initContainer", &pod.Spec.InitContainers[i]); ok {
			return true, detail
		}
	}
	return false, ""
}

// NormalizeFallbackPolicy returns FallbackFail only when explicitly set to "Fail"
// (case-insensitive), defaulting to FallbackColdRestart in all other cases.
func NormalizeFallbackPolicy(raw string) string {
	if strings.EqualFold(strings.TrimSpace(raw), FallbackFail) {
		return FallbackFail
	}
	return FallbackColdRestart
}

func sanitizeDNSRaw(s string) string {
	s = strings.ToLower(strings.TrimSpace(s))
	if s == "" {
		return ""
	}
	var b strings.Builder
	b.Grow(len(s))
	lastDash := false
	for i := 0; i < len(s); i++ {
		ch := s[i]
		if (ch >= 'a' && ch <= 'z') || (ch >= '0' && ch <= '9') {
			b.WriteByte(ch)
			lastDash = false
		} else if !lastDash && b.Len() > 0 {
			b.WriteByte('-')
			lastDash = true
		}
	}
	return strings.Trim(b.String(), "-")
}

// SanitizeDNSName normalizes s into a valid RFC 1123 Kubernetes resource name (<= 63 chars).
func SanitizeDNSName(s string) string {
	res := sanitizeDNSRaw(s)
	if len(res) <= 63 {
		return res
	}
	sum := sha1.Sum([]byte(res))
	suffix := hex.EncodeToString(sum[:4])
	prefix := strings.TrimRight(res[:63-1-len(suffix)], "-")
	return prefix + "-" + suffix
}

// sanitizeDNSNameWithReplicaSuffix normalizes "<base>-<replicaIdx>" into a valid
// RFC 1123 name (<= 63 chars) while preserving the trailing "-<replica>" suffix
// even when truncation and hashing occur. Preserving the suffix guarantees Pass-1
// and Pass-2 webhook reinvocation remain idempotent after the webhook stamps
// hibernaut.gke.io/workload-key="<ns>/<hibernautName>" onto the Pod.
func sanitizeDNSNameWithReplicaSuffix(base, replicaIdx string) string {
	cleanReplica := sanitizeDNSRaw(replicaIdx)
	if cleanReplica == "" {
		return SanitizeDNSName(base)
	}
	res := sanitizeDNSRaw(base + "-" + cleanReplica)
	if len(res) <= 63 {
		return res
	}
	sum := sha1.Sum([]byte(res))
	hash8 := hex.EncodeToString(sum[:4])
	tail := "-" + hash8 + "-" + cleanReplica
	if len(tail) >= 62 {
		return SanitizeDNSName(res)
	}
	prefix := strings.TrimRight(res[:63-len(tail)], "-")
	if prefix == "" {
		return SanitizeDNSName(res)
	}
	return prefix + tail
}

func podGroupDefaultHibernautName(pgName, replicaIdx string) string {
	return sanitizeDNSNameWithReplicaSuffix("podgroup-"+strings.TrimSpace(pgName), replicaIdx)
}

// FixedPodMigrationName computes the deterministic Hibernaut CR name for a
// fixed-identity pod managed by an explicitly opted-in StatefulSet ("sts-<podName>").
func FixedPodMigrationName(workloadKind, podName string) string {
	cleanPod := strings.TrimSpace(podName)
	if cleanPod == "" {
		return ""
	}
	switch workloadKind {
	case KindStatefulSet:
		return SanitizeDNSName("sts-" + cleanPod)
	default:
		return SanitizeDNSName(cleanPod)
	}
}

// IsStatefulSetAllowed reports whether a StatefulSet or its Pod explicitly opts
// into Hibernaut checkpoint/restore via hibernaut.gke.io/allow-statefulset: "true".
func IsStatefulSetAllowed(labels, annotations map[string]string) bool {
	if annotations != nil && strings.EqualFold(strings.TrimSpace(annotations[AnnotationAllowStatefulSet]), "true") {
		return true
	}
	if labels != nil && strings.EqualFold(strings.TrimSpace(labels[LabelAllowStatefulSet]), "true") {
		return true
	}
	return false
}

// ReplicaMigrationName computes the deterministic Hibernaut CR name for a
// JobSet replicatedJob replica/completion, PyTorchJob replica, StatefulSet
// ordinal pod, or Job completion.
func ReplicaMigrationName(workloadKind, workloadName, replicaType string, jobIdx, completionIdx int) string {
	switch workloadKind {
	case KindJobSet, KindTrainJob:
		base := fmt.Sprintf("%s-%s-%d", workloadName, replicaType, jobIdx)
		if completionIdx > 0 {
			base = fmt.Sprintf("%s-%d", base, completionIdx)
		}
		return SanitizeDNSName(base)
	case KindPyTorchJob:
		rt := strings.ToLower(strings.TrimSpace(replicaType))
		if rt == "" {
			rt = "master"
		}
		return SanitizeDNSName(fmt.Sprintf("%s-%s-%d", workloadName, rt, jobIdx))
	case KindStatefulSet, KindLWS:
		if strings.TrimSpace(replicaType) != "" {
			return FixedPodMigrationName(KindStatefulSet, replicaType)
		}
		return FixedPodMigrationName(KindStatefulSet, fmt.Sprintf("%s-%d", workloadName, jobIdx))
	case KindRayCluster, KindRayJob:
		rt := strings.ToLower(strings.TrimSpace(replicaType))
		if rt == "" {
			rt = RayHeadGroupName
		}
		return sanitizeDNSNameWithReplicaSuffix(fmt.Sprintf("%s-%s", workloadName, rt), strconv.Itoa(jobIdx))
	case KindDeployment:
		return DeploymentMigrationName(workloadName)
	default:
		if completionIdx > 0 {
			return SanitizeDNSName(fmt.Sprintf("%s-%d", workloadName, completionIdx))
		}
		return SanitizeDNSName(workloadName)
	}
}

// BuildLogicalKey derives the cross-cluster GCS WorkloadState key.
// By default it is "<namespace>/<hibernautName>", which matches identically across
// MultiKueue worker clusters because MultiKueue mirrors workloads with the same
// namespace and name. An explicit hibernaut.gke.io/workload-key overrides the base
// within the workload's own namespace; cross-namespace or path-traversal overrides
// are rejected and fall back to defaultKey.
func BuildLogicalKey(namespace, hibernautName, replicaKey, explicitKey string) string {
	ns := strings.TrimSpace(namespace)
	if ns == "" {
		ns = "default"
	}
	defaultKey := ns + "/" + hibernautName
	override := strings.TrimSpace(explicitKey)
	if override != "" {
		if strings.Contains(override, "..") || strings.Contains(override, "\\") {
			return defaultKey
		}
		base := override
		if strings.Contains(override, "/") {
			nsPrefix, rest, _ := strings.Cut(override, "/")
			rest = strings.TrimSpace(rest)
			if nsPrefix != ns || rest == "" || strings.HasPrefix(rest, "/") || strings.HasSuffix(rest, "/") || strings.Contains(rest, "//") {
				return defaultKey
			}
			base = ns + "/" + rest
		} else {
			base = ns + "/" + base
		}
		if base == defaultKey {
			return defaultKey
		}
		if replicaKey != "" && !strings.HasSuffix(base, "/"+replicaKey) {
			return base + "/" + replicaKey
		}
		return base
	}
	return defaultKey
}

// ExplicitWorkloadKey extracts an optional user-specified logical workload key from
// labels or annotations.
func ExplicitWorkloadKey(labels, annotations map[string]string) string {
	if annotations != nil {
		if v := strings.TrimSpace(annotations[AnnotationWorkloadKey]); v != "" {
			return v
		}
	}
	if labels != nil {
		if v := strings.TrimSpace(labels[LabelWorkloadKey]); v != "" {
			return v
		}
	}
	return ""
}

func findControllerOwnerRef(pod *corev1.Pod, kind string) (metav1.OwnerReference, bool) {
	if pod == nil {
		return metav1.OwnerReference{}, false
	}
	for _, ref := range pod.OwnerReferences {
		if ref.Controller == nil || !*ref.Controller {
			continue
		}
		if ref.BlockOwnerDeletion == nil || !*ref.BlockOwnerDeletion {
			continue
		}
		if strings.TrimSpace(ref.Kind) == kind && strings.TrimSpace(ref.Name) != "" && strings.TrimSpace(string(ref.UID)) != "" {
			return ref, true
		}
	}
	return metav1.OwnerReference{}, false
}

// FindControllerOwnerRef returns the Pod's controller OwnerReference matching kind, if any.
func FindControllerOwnerRef(pod *corev1.Pod, kind string) (metav1.OwnerReference, bool) {
	return findControllerOwnerRef(pod, kind)
}

// FormatRayGangSlotAnnotation encodes a verified Ray gang slot identity into AnnotationGangSlot.
func FormatRayGangSlotAnnotation(rootKind, rootName, group string, slot int) string {
	return fmt.Sprintf("%s|%s|%s|%d", strings.TrimSpace(rootKind), strings.TrimSpace(rootName), strings.TrimSpace(group), slot)
}

// ParseRayGangSlotAnnotation parses AnnotationGangSlot written by the mutating webhook.
func ParseRayGangSlotAnnotation(raw string) (rootKind, rootName, group string, slot int, ok bool) {
	parts := strings.Split(strings.TrimSpace(raw), "|")
	if len(parts) != 4 {
		return "", "", "", -1, false
	}
	rootKind = strings.TrimSpace(parts[0])
	rootName = strings.TrimSpace(parts[1])
	group = strings.TrimSpace(parts[2])
	if (rootKind != KindRayCluster && rootKind != KindRayJob) || rootName == "" || group == "" {
		return "", "", "", -1, false
	}
	n, err := strconv.Atoi(strings.TrimSpace(parts[3]))
	if err != nil || n < 0 {
		return "", "", "", -1, false
	}
	return rootKind, rootName, group, n, true
}

// BuildMultiNodeRayPodTarget constructs the deterministic Hibernaut Target for a resolved Ray slot.
func BuildMultiNodeRayPodTarget(namespace, rootKind, rootName, group string, slot int, explicitKey string) Target {
	ns := strings.TrimSpace(namespace)
	if ns == "" {
		ns = "default"
	}
	grp := strings.ToLower(strings.TrimSpace(group))
	if grp == "" {
		grp = RayHeadGroupName
	}
	smName := ReplicaMigrationName(rootKind, rootName, grp, slot, 0)
	repKey := fmt.Sprintf("%s-%d", grp, slot)
	return Target{
		Namespace:        ns,
		HibernautName:    smName,
		LogicalKey:       BuildLogicalKey(ns, smName, repKey, explicitKey),
		WorkloadKind:     rootKind,
		WorkloadName:     strings.TrimSpace(rootName),
		ReplicaKey:       repKey,
		FixedPodIdentity: true,
	}
}

// IsStampedRayHeadSlotPod reports whether pod is an admission-injected KubeRay
// head Pod stamped with slot 0 of the head group (including non-gang 0-worker
// KubeRay heads when Ray support is enabled). Callers must still gate on Ray
// support and re-verify the live owner chain for authorization.
func IsStampedRayHeadSlotPod(pod *corev1.Pod) bool {
	if !IsRayClusterMemberPod(pod) || pod.Annotations == nil {
		return false
	}
	if strings.TrimSpace(pod.Labels[LabelRayNodeType]) != "head" {
		return false
	}
	if strings.TrimSpace(pod.Annotations["hibernaut.gke.io/injected"]) != "true" {
		return false
	}
	_, _, group, slot, ok := ParseRayGangSlotAnnotation(pod.Annotations[AnnotationGangSlot])
	if !ok || group != RayHeadGroupName || slot != 0 {
		return false
	}
	if podGroup := strings.TrimSpace(pod.Labels[LabelRayGroup]); podGroup != "" && podGroup != RayHeadGroupName {
		return false
	}
	return true
}

// ResolveMultiNodeRayPodTarget maps a stamped multi-node KubeRay Pod onto its root-anchored
// companion Hibernaut target. Callers must gate this strictly to gang-stamped Ray Pods and
// re-verify the live Pod -> RayCluster -> optional RayJob owner chain for authorization.
func ResolveMultiNodeRayPodTarget(pod *corev1.Pod) (Target, bool) {
	if !IsRayClusterMemberPod(pod) || pod.Annotations == nil {
		return Target{}, false
	}
	rootKind, rootName, group, slot, ok := ParseRayGangSlotAnnotation(pod.Annotations[AnnotationGangSlot])
	if !ok {
		return Target{}, false
	}
	if podGroup := strings.TrimSpace(pod.Labels[LabelRayGroup]); podGroup != "" && podGroup != group {
		return Target{}, false
	}
	explicitKey := ExplicitWorkloadKey(pod.Labels, pod.Annotations)
	return BuildMultiNodeRayPodTarget(pod.Namespace, rootKind, rootName, group, slot, explicitKey), true
}

// ResolveMultiNodeLWSPodTarget maps a multi-worker LeaderWorkerSet Pod onto its fixed-identity
// StatefulSet companion Hibernaut target. Callers must gate this strictly to multi-node gang Pods
// validated by LWSResolver or already stamped with a gang ID by admission.
func ResolveMultiNodeLWSPodTarget(pod *corev1.Pod) (Target, bool) {
	if pod == nil || pod.Labels == nil || strings.TrimSpace(pod.Labels[LabelLWSName]) == "" {
		return Target{}, false
	}
	stsOwner, hasSTSOwner := findControllerOwnerRef(pod, KindStatefulSet)
	if !hasSTSOwner {
		return Target{}, false
	}
	stsName := strings.TrimSpace(stsOwner.Name)
	podName := resolveFixedIdentityPodName(pod, stsName)
	if podName == "" {
		return Target{}, false
	}
	ns := strings.TrimSpace(pod.Namespace)
	if ns == "" {
		ns = "default"
	}
	explicitKey := ExplicitWorkloadKey(pod.Labels, pod.Annotations)
	smName := FixedPodMigrationName(KindStatefulSet, podName)
	return Target{
		Namespace:        ns,
		HibernautName:    smName,
		LogicalKey:       BuildLogicalKey(ns, smName, podName, explicitKey),
		WorkloadKind:     KindStatefulSet,
		WorkloadName:     stsName,
		ReplicaKey:       podName,
		FixedPodIdentity: true,
	}, true
}

// ResolvePodTarget resolves the workload owner and deterministic Hibernaut CR name
// for a Pod belonging to a JobSet, PyTorchJob, standalone Job, opt-in StatefulSet,
// or standalone workload-key Pod.
// Controller-backed workloads require a matching controller OwnerReference.
func ResolvePodTarget(pod *corev1.Pod) (Target, bool) {
	if pod == nil {
		return Target{}, false
	}
	if pod.Annotations != nil && pod.Annotations[AnnotationDisownedOnPreemption] == "true" && len(pod.OwnerReferences) == 0 {
		return Target{}, false
	}
	ns := pod.Namespace
	if ns == "" {
		ns = "default"
	}
	labels := pod.Labels
	explicitKey := ExplicitWorkloadKey(pod.Labels, pod.Annotations)

	// 1. JobSet Pod.
	if jsName := strings.TrimSpace(labels[LabelJobSetName]); jsName != "" {
		repName := strings.TrimSpace(labels[LabelReplicatedJobName])
		jobIdx := strings.TrimSpace(labels[LabelJobIndex])
		if jobIdx == "" {
			jobIdx = "0"
		}
		childJob := strings.TrimSpace(labels[LabelBatchJobName])
		if childJob == "" {
			childJob = strings.TrimSpace(labels[LabelLegacyJobName])
		}
		if jobOwner, hasJobOwner := findControllerOwnerRef(pod, KindJob); hasJobOwner {
			ownerJobName := strings.TrimSpace(jobOwner.Name)
			if childJob != "" && childJob != ownerJobName {
				return Target{}, false
			}
			if ownerJobName != jsName && !strings.HasPrefix(ownerJobName, jsName+"-") {
				return Target{}, false
			}
			childJob = ownerJobName
		} else if jsOwner, hasJSOwner := findControllerOwnerRef(pod, KindJobSet); !hasJSOwner || strings.TrimSpace(jsOwner.Name) != jsName {
			return Target{}, false
		}
		base := childJob
		if base == "" {
			if repName != "" {
				base = fmt.Sprintf("%s-%s-%s", jsName, repName, jobIdx)
			} else {
				base = jsName
			}
		}
		compIdx := strings.TrimSpace(labels[LabelCompletionIndex])
		replicaKey := fmt.Sprintf("%s-%s", repName, jobIdx)
		if compIdx != "" && compIdx != "0" {
			base = fmt.Sprintf("%s-%s", base, compIdx)
			replicaKey = fmt.Sprintf("%s-%s", replicaKey, compIdx)
		}
		smName := SanitizeDNSName(base)
		return Target{
			Namespace:     ns,
			HibernautName: smName,
			LogicalKey:    BuildLogicalKey(ns, smName, replicaKey, explicitKey),
			WorkloadKind:  KindJobSet,
			WorkloadName:  jsName,
			JobName:       childJob,
			ReplicaKey:    replicaKey,
		}, true
	}

	// 2. Kubeflow PyTorchJob Pod.
	ptjName := strings.TrimSpace(labels[LabelPyTorchJobName])
	if ptjName == "" {
		ptjName = strings.TrimSpace(labels[LabelLegacyKubeflowJob])
	}
	ptjOwner, hasPTJOwner := findControllerOwnerRef(pod, KindPyTorchJob)
	if ptjName != "" || hasPTJOwner {
		if !hasPTJOwner {
			return Target{}, false
		}
		ownerPTJName := strings.TrimSpace(ptjOwner.Name)
		if ptjName != "" && ptjName != ownerPTJName {
			return Target{}, false
		}
		ptjName = ownerPTJName
		rType := strings.ToLower(strings.TrimSpace(labels[LabelPyTorchReplicaType]))
		if rType == "" {
			rType = "master"
		}
		rIdx := strings.TrimSpace(labels[LabelPyTorchReplicaIndex])
		if rIdx == "" {
			rIdx = "0"
		}
		replicaKey := fmt.Sprintf("%s-%s", rType, rIdx)
		smName := SanitizeDNSName(fmt.Sprintf("%s-%s-%s", ptjName, rType, rIdx))
		return Target{
			Namespace:     ns,
			HibernautName: smName,
			LogicalKey:    BuildLogicalKey(ns, smName, replicaKey, explicitKey),
			WorkloadKind:  KindPyTorchJob,
			WorkloadName:  ptjName,
			ReplicaKey:    replicaKey,
		}, true
	}

	// 3. Standalone batch/v1 Job Pod.
	labelJobName := strings.TrimSpace(labels[LabelBatchJobName])
	if labelJobName == "" {
		labelJobName = strings.TrimSpace(labels[LabelLegacyJobName])
	}
	jobOwner, hasJobOwner := findControllerOwnerRef(pod, KindJob)
	if labelJobName != "" || hasJobOwner {
		if !hasJobOwner {
			return Target{}, false
		}
		jobName := strings.TrimSpace(jobOwner.Name)
		if labelJobName != "" && labelJobName != jobName {
			return Target{}, false
		}
		compIdx := strings.TrimSpace(labels[LabelCompletionIndex])
		base := jobName
		replicaKey := ""
		if compIdx != "" && compIdx != "0" {
			base = fmt.Sprintf("%s-%s", jobName, compIdx)
			replicaKey = compIdx
		}
		smName := SanitizeDNSName(base)
		return Target{
			Namespace:     ns,
			HibernautName: smName,
			LogicalKey:    BuildLogicalKey(ns, smName, replicaKey, explicitKey),
			WorkloadKind:  KindJob,
			WorkloadName:  jobName,
			JobName:       jobName,
			ReplicaKey:    replicaKey,
		}, true
	}

	// 3b. Multi-worker LeaderWorkerSet gangs (LWS Pods are owned by StatefulSet, so evaluate
	// LWS_GROUP_SIZE > 1 and leaderworkerset.sigs.k8s.io/size > 1 BEFORE the StatefulSet branch).
	if isMultiLWS, _ := IsMultiWorkerLWSPod(pod); isMultiLWS {
		return Target{}, false
	}

	// 3c. Native single-worker LeaderWorkerSet Pod (size == 1) without allow-statefulset.
	// When hibernaut.gke.io/allow-statefulset: "true" is set explicitly, fall through to step 4
	// to preserve legacy sts-<pod> naming across upgrades.
	if stsOwner, hasSTSOwner := findControllerOwnerRef(pod, KindStatefulSet); hasSTSOwner && !IsStatefulSetAllowed(pod.Labels, pod.Annotations) {
		stsName := strings.TrimSpace(stsOwner.Name)
		if lwsName, groupIdx, isSingleLWS := IsSingleWorkerLWSPod(pod); isSingleLWS && (stsName == lwsName || strings.HasPrefix(stsName, lwsName+"-")) {
			if smName := LWSMigrationName(lwsName, groupIdx); smName != "" {
				return Target{
					Namespace:        ns,
					HibernautName:    smName,
					LogicalKey:       BuildLogicalKey(ns, smName, groupIdx, explicitKey),
					WorkloadKind:     KindStatefulSet,
					WorkloadName:     stsName,
					ReplicaKey:       groupIdx,
					FixedPodIdentity: true,
				}, true
			}
			return Target{}, false
		}
	}

	// 4. Explicit opt-in apps/v1 StatefulSet Pod (requires hibernaut.gke.io/allow-statefulset: "true").
	if stsOwner, hasSTSOwner := findControllerOwnerRef(pod, KindStatefulSet); hasSTSOwner {
		stsName := strings.TrimSpace(stsOwner.Name)
		if !IsStatefulSetAllowed(pod.Labels, pod.Annotations) {
			return Target{}, false
		}
		if podName := resolveFixedIdentityPodName(pod, stsName); podName != "" {
			smName := FixedPodMigrationName(KindStatefulSet, podName)
			return Target{
				Namespace:        ns,
				HibernautName:    smName,
				LogicalKey:       BuildLogicalKey(ns, smName, podName, explicitKey),
				WorkloadKind:     KindStatefulSet,
				WorkloadName:     stsName,
				ReplicaKey:       podName,
				FixedPodIdentity: true,
			}, true
		}
		return Target{}, false
	}

	// 4b. Upstream Kueue PodGroup Pod (kueue.x-k8s.io/pod-group-name label).
	// Built-in unsupported controllers (Deployment/ReplicaSet, DaemonSet, un-opted-in StatefulSet,
	// Slurm NodeSet, or LeaderWorkerSet without explicit replica-index + workload-key) remain blocked.
	if pgName := strings.TrimSpace(labels[LabelKueuePodGroupName]); pgName != "" {
		if hasBlockedOwnerForCustomPod(pod, explicitKey) {
			return Target{}, false
		}
		replicaIdx := ExtractReplicaIndex(pod.Labels, pod.Annotations)
		totalCount, hasTotalCount := podGroupTotalCount(pod.Labels, pod.Annotations)
		if hasTotalCount && totalCount > 1 && replicaIdx == "" {
			// Fail closed so multi-pod PodGroup replicas never collide on a single Hibernaut CR.
			return Target{}, false
		}
		if replicaIdx == "" {
			if totalCount == 1 || explicitKey != "" {
				replicaIdx = "0"
			} else {
				return Target{}, false
			}
		}
		var smName string
		var logicalKey string
		cleanReplica := sanitizeDNSRaw(replicaIdx)
		if explicitKey != "" {
			baseKey, ok := standaloneKeyForNamespace(ns, explicitKey)
			if !ok {
				return Target{}, false
			}
			if cleanReplica != "" && !strings.HasSuffix(baseKey, "-"+cleanReplica) {
				smName = sanitizeDNSNameWithReplicaSuffix(baseKey, cleanReplica)
			} else {
				smName = baseKey
			}
			logicalKey = BuildLogicalKey(ns, smName, "", ns+"/"+smName)
		} else {
			smName = podGroupDefaultHibernautName(pgName, replicaIdx)
			logicalKey = BuildLogicalKey(ns, smName, "", "")
		}
		if smName == "" {
			return Target{}, false
		}
		return Target{
			Namespace:     ns,
			HibernautName: smName,
			LogicalKey:    logicalKey,
			WorkloadKind:  KindPod,
			WorkloadName:  pod.Name,
			ReplicaKey:    replicaIdx,
		}, true
	}

	// 5. Explicit same-namespace workload-key Pod (standalone OR custom/external CRD OwnerReferences).
	// Built-in unsupported controllers (Deployment/ReplicaSet, DaemonSet, un-opted-in StatefulSet,
	// Slurm NodeSet, or LeaderWorkerSet without explicit replica-index + workload-key) remain blocked.
	if explicitKey != "" {
		if hasBlockedOwnerForCustomPod(pod, explicitKey) {
			return Target{}, false
		}
		if baseKey, ok := standaloneKeyForNamespace(ns, explicitKey); ok {
			replicaIdx := ExtractReplicaIndex(pod.Labels, pod.Annotations)
			cleanReplica := sanitizeDNSRaw(replicaIdx)
			smName := baseKey
			effectiveLogicalOverride := explicitKey
			if cleanReplica != "" && !strings.HasSuffix(baseKey, "-"+cleanReplica) {
				smName = sanitizeDNSNameWithReplicaSuffix(baseKey, cleanReplica)
				effectiveLogicalOverride = ns + "/" + smName
			}
			return Target{
				Namespace:     ns,
				HibernautName: smName,
				LogicalKey:    BuildLogicalKey(ns, smName, "", effectiveLogicalOverride),
				WorkloadKind:  KindPod,
				WorkloadName:  pod.Name,
				ReplicaKey:    replicaIdx,
			}, true
		}
	}

	return Target{}, false
}

// IsValidReplicaIndex reports whether raw is a non-empty DNS-safe replica discriminator token.
func IsValidReplicaIndex(raw string) bool {
	s := strings.TrimSpace(raw)
	if s == "" || len(s) > 32 {
		return false
	}
	if strings.Contains(s, "/") || strings.Contains(s, "\\") || strings.Contains(s, "..") {
		return false
	}
	for i := 0; i < len(s); i++ {
		ch := s[i]
		isValid := (ch >= 'a' && ch <= 'z') || (ch >= 'A' && ch <= 'Z') || (ch >= '0' && ch <= '9') || ch == '-'
		if !isValid {
			return false
		}
	}
	return s[0] != '-' && s[len(s)-1] != '-'
}

// ExplicitReplicaIndex extracts an explicit hibernaut.gke.io/replica-index from annotations or labels.
func ExplicitReplicaIndex(labels, annotations map[string]string) string {
	if annotations != nil {
		if v := strings.TrimSpace(annotations[AnnotationReplicaIndex]); IsValidReplicaIndex(v) {
			return strings.ToLower(v)
		}
	}
	if labels != nil {
		if v := strings.TrimSpace(labels[LabelReplicaIndex]); IsValidReplicaIndex(v) {
			return strings.ToLower(v)
		}
	}
	return ""
}

// ExtractReplicaIndex resolves a deterministic replica discriminator in precedence order:
// hibernaut.gke.io/replica-index (annotation then label), kueue.x-k8s.io/pod-group-pod-index,
// and batch.kubernetes.io/job-completion-index.
func ExtractReplicaIndex(labels, annotations map[string]string) string {
	if v := ExplicitReplicaIndex(labels, annotations); v != "" {
		return v
	}
	if labels != nil {
		if v := strings.TrimSpace(labels[LabelKueuePodGroupPodIndex]); IsValidReplicaIndex(v) {
			return strings.ToLower(v)
		}
	}
	if annotations != nil {
		if v := strings.TrimSpace(annotations[LabelKueuePodGroupPodIndex]); IsValidReplicaIndex(v) {
			return strings.ToLower(v)
		}
	}
	if labels != nil {
		if v := strings.TrimSpace(labels[LabelCompletionIndex]); IsValidReplicaIndex(v) {
			return strings.ToLower(v)
		}
	}
	if annotations != nil {
		if v := strings.TrimSpace(annotations[LabelCompletionIndex]); IsValidReplicaIndex(v) {
			return strings.ToLower(v)
		}
	}
	return ""
}

func podGroupTotalCount(labels, annotations map[string]string) (int, bool) {
	if annotations != nil {
		if n, ok := parsePodGroupTotalCount(annotations[LabelKueuePodGroupTotalCount]); ok {
			return n, true
		}
	}
	if labels != nil {
		if n, ok := parsePodGroupTotalCount(labels[LabelKueuePodGroupTotalCount]); ok {
			return n, true
		}
	}
	return 0, false
}

func parsePodGroupTotalCount(raw string) (int, bool) {
	s := strings.TrimSpace(raw)
	if s == "" {
		return 0, false
	}
	n, err := strconv.Atoi(s)
	if err != nil || n <= 0 {
		return 0, false
	}
	return n, true
}

func hasTotalCountOneOrExplicitKey(labels, annotations map[string]string) bool {
	if totalCount, ok := podGroupTotalCount(labels, annotations); ok && totalCount == 1 {
		return true
	}
	return ExplicitWorkloadKey(labels, annotations) != ""
}

func hasBlockedOwnerForCustomPod(pod *corev1.Pod, explicitKey string) bool {
	if pod == nil {
		return false
	}
	for _, ref := range pod.OwnerReferences {
		kind := strings.TrimSpace(ref.Kind)
		apiVer := strings.TrimSpace(ref.APIVersion)
		switch kind {
		case "ReplicaSet", "Deployment", "DaemonSet", "ReplicationController", KindStatefulSet, KindJob, KindJobSet, KindPyTorchJob, "NodeSet", KindRayCluster, KindRayJob, KindRayService:
			return true
		case KindLeaderWorkerSet:
			if isMulti, _ := IsMultiWorkerLWSPod(pod); isMulti {
				return true
			}
			_, _, isSingle := IsSingleWorkerLWSPod(pod)
			if !isSingle && (explicitKey == "" || ExplicitReplicaIndex(pod.Labels, pod.Annotations) == "") {
				return true
			}
		}
		if strings.Contains(apiVer, "slinky.slurm.net") || isRayAPIGroup(apiVer) {
			return true
		}
		if strings.Contains(apiVer, "leaderworkerset.x-k8s.io") {
			if isMulti, _ := IsMultiWorkerLWSPod(pod); isMulti {
				return true
			}
			_, _, isSingle := IsSingleWorkerLWSPod(pod)
			if !isSingle && (explicitKey == "" || ExplicitReplicaIndex(pod.Labels, pod.Annotations) == "") {
				return true
			}
		}
	}
	return false
}

func resolveFixedIdentityPodName(pod *corev1.Pod, ownerName string) string {
	if pod == nil {
		return ""
	}
	if n := strings.TrimSpace(pod.Name); n != "" {
		return n
	}
	if pod.Labels != nil {
		if n := strings.TrimSpace(pod.Labels[LabelStatefulSetPodName]); n != "" {
			return n
		}
		if idx := strings.TrimSpace(pod.Labels[LabelAppsPodIndex]); idx != "" && ownerName != "" {
			return ownerName + "-" + idx
		}
	}
	return ""
}

func standaloneKeyForNamespace(ns, explicitKey string) (string, bool) {
	clean := strings.TrimSpace(explicitKey)
	if clean == "" || strings.Contains(clean, "..") || strings.Contains(clean, "\\") {
		return "", false
	}
	if strings.Contains(clean, "/") {
		nsPrefix, rest, _ := strings.Cut(clean, "/")
		rest = strings.TrimSpace(rest)
		if nsPrefix != ns || rest == "" || strings.Contains(rest, "/") {
			return "", false
		}
		clean = rest
	}
	smName := SanitizeDNSName(clean)
	return smName, smName != ""
}

// DetectUnsupportedPodOwner inspects a Pod rejected by ResolvePodTarget and returns a
// human-readable explanation for Kubernetes admission warnings and ReasonUnsupportedWorkload
// events.
func DetectUnsupportedPodOwner(pod *corev1.Pod) (unsupported bool, ownerKind, ownerName, reason string) {
	if pod == nil {
		return false, "", "", ""
	}
	if _, ok := ResolvePodTarget(pod); ok {
		return false, "", "", ""
	}
	if isMultiLWS, lwsReason := IsMultiWorkerLWSPod(pod); isMultiLWS {
		lwsName := strings.TrimSpace(pod.Labels[LabelLWSName])
		if lwsName == "" {
			lwsName = strings.TrimSpace(pod.Name)
		}
		return true, "LeaderWorkerSet", lwsName, lwsReason
	}
	ns := pod.Namespace
	if ns == "" {
		ns = "default"
	}
	for _, ref := range pod.OwnerReferences {
		kind := strings.TrimSpace(ref.Kind)
		name := strings.TrimSpace(ref.Name)
		if kind == "" {
			continue
		}
		switch kind {
		case KindReplicaSet, KindDeployment, "ReplicationController":
			return true, kind, name, fmt.Sprintf(
				"Pod is owned by %s/%s (%s), which uses fungible stateless replicas without deterministic per-replica identity; use batch/v1 Job, JobSet, PyTorchJob, opt-in StatefulSet, or a Deployment with replicas <= 1 and strategy Recreate or maxSurge 0 instead",
				ns, name, kind,
			)
		case "DaemonSet":
			return true, kind, name, fmt.Sprintf(
				"Pod is owned by node-pinned DaemonSet %s/%s, which cannot migrate across nodes",
				ns, name,
			)
		case KindStatefulSet:
			if !IsStatefulSetAllowed(pod.Labels, pod.Annotations) {
				return true, kind, name, fmt.Sprintf(
					"Pod is owned by StatefulSet %s/%s without %s: \"true\"; opt in explicitly and avoid ReadWriteOnce PVCs on Spot nodes",
					ns, name, AnnotationAllowStatefulSet,
				)
			}
			if ref.Controller == nil || !*ref.Controller || ref.BlockOwnerDeletion == nil || !*ref.BlockOwnerDeletion || strings.TrimSpace(string(ref.UID)) == "" {
				return true, kind, name, fmt.Sprintf(
					"Pod carries incomplete or forged OwnerReference to %s %s/%s (requires controller=true, blockOwnerDeletion=true, and non-empty uid)",
					kind, ns, name,
				)
			}
			return true, kind, name, fmt.Sprintf(
				"StatefulSet %s/%s Pod is missing a deterministic pod name at admission",
				ns, name,
			)
		case KindJob, KindJobSet, KindPyTorchJob:
			if ref.Controller == nil || !*ref.Controller || ref.BlockOwnerDeletion == nil || !*ref.BlockOwnerDeletion || strings.TrimSpace(string(ref.UID)) == "" {
				return true, kind, name, fmt.Sprintf(
					"Pod carries incomplete or forged OwnerReference to %s %s/%s (requires controller=true, blockOwnerDeletion=true, and non-empty uid)",
					kind, ns, name,
				)
			}
			return true, kind, name, fmt.Sprintf(
				"Pod OwnerReference %s %s/%s does not match workload labels on Pod",
				kind, ns, name,
			)
		case "LeaderWorkerSet":
			return true, kind, name, fmt.Sprintf(
				"Pod is owned by LeaderWorkerSet %s/%s without both %s and %s; provide an explicit workload-key and replica-index per Pod to avoid replica collisions",
				ns, name, AnnotationWorkloadKey, AnnotationReplicaIndex,
			)
		case "NodeSet":
			return true, kind, name, fmt.Sprintf(
				"Pod is owned by Slinky Slurm %s %s/%s, which is unsupported",
				kind, ns, name,
			)
		default:
			if strings.Contains(strings.TrimSpace(ref.APIVersion), "slinky.slurm.net") {
				return true, kind, name, fmt.Sprintf(
					"Pod is owned by Slinky Slurm %s %s/%s (%s), which is unsupported",
					kind, ns, name, ref.APIVersion,
				)
			}
			if pgName := strings.TrimSpace(pod.Labels[LabelKueuePodGroupName]); pgName != "" && ExtractReplicaIndex(pod.Labels, pod.Annotations) == "" {
				if totalCount, ok := podGroupTotalCount(pod.Labels, pod.Annotations); ok && totalCount > 1 {
					return true, kind, name, fmt.Sprintf(
						"Multi-pod Kueue PodGroup %s/%s (total-count=%d) is missing a deterministic replica discriminator (%s, %s, or %s)",
						ns, pgName, totalCount, AnnotationReplicaIndex, LabelKueuePodGroupPodIndex, LabelCompletionIndex,
					)
				}
				if !hasTotalCountOneOrExplicitKey(pod.Labels, pod.Annotations) {
					return true, kind, name, fmt.Sprintf(
						"Kueue PodGroup %s/%s is missing both %s=\"1\" and a deterministic replica discriminator (%s, %s, or %s)",
						ns, pgName, LabelKueuePodGroupTotalCount, AnnotationReplicaIndex, LabelKueuePodGroupPodIndex, LabelCompletionIndex,
					)
				}
			}
			return true, kind, name, fmt.Sprintf(
				"Pod is owned by custom controller %s %s/%s without %s; set %s (and %s for multi-worker groups) or use Job, JobSet, PyTorchJob, or opt-in StatefulSet",
				kind, ns, name, AnnotationWorkloadKey, AnnotationWorkloadKey, AnnotationReplicaIndex,
			)
		}
	}
	podLabel := strings.TrimSpace(pod.Name)
	if podLabel == "" {
		podLabel = strings.TrimSpace(pod.GenerateName)
	}
	if podLabel == "" {
		podLabel = "<unnamed>"
	}
	if pod.Labels != nil {
		if pgName := strings.TrimSpace(pod.Labels[LabelKueuePodGroupName]); pgName != "" && ExtractReplicaIndex(pod.Labels, pod.Annotations) == "" {
			if totalCount, ok := podGroupTotalCount(pod.Labels, pod.Annotations); ok && totalCount > 1 {
				return true, KindPod, podLabel, fmt.Sprintf(
					"Multi-pod Kueue PodGroup %s/%s (total-count=%d) Pod %s is missing a deterministic replica discriminator (%s, %s, or %s)",
					ns, pgName, totalCount, podLabel, AnnotationReplicaIndex, LabelKueuePodGroupPodIndex, LabelCompletionIndex,
				)
			}
			if !hasTotalCountOneOrExplicitKey(pod.Labels, pod.Annotations) {
				return true, KindPod, podLabel, fmt.Sprintf(
					"Kueue PodGroup %s/%s Pod %s is missing both %s=\"1\" and a deterministic replica discriminator (%s, %s, or %s)",
					ns, pgName, podLabel, LabelKueuePodGroupTotalCount, AnnotationReplicaIndex, LabelKueuePodGroupPodIndex, LabelCompletionIndex,
				)
			}
		}
		for _, k := range []string{
			LabelJobSetName,
			LabelPyTorchJobName,
			LabelLegacyKubeflowJob,
			LabelBatchJobName,
			LabelLegacyJobName,
		} {
			if v := strings.TrimSpace(pod.Labels[k]); v != "" {
				return true, KindPod, podLabel, fmt.Sprintf(
					"Pod %s/%s carries controller label %s=%q without a matching controller OwnerReference",
					ns, podLabel, k, v,
				)
			}
		}
	}
	if ExplicitWorkloadKey(pod.Labels, pod.Annotations) != "" {
		return true, KindPod, podLabel, fmt.Sprintf(
			"Standalone Pod %s/%s specifies an invalid or cross-namespace %s value",
			ns, podLabel, AnnotationWorkloadKey,
		)
	}
	return true, KindPod, podLabel, fmt.Sprintf(
		"Standalone Pod %s/%s has no controller owner and no %s annotation/label to anchor checkpoint identity across replacement Pods",
		ns, podLabel, AnnotationWorkloadKey,
	)
}

// ParentBatchJobName returns the owning batch/v1 Job name for pod before controller
// tracking metadata is stripped, checking OwnerReferences first and falling back to
// batch.kubernetes.io/job-name or legacy job-name labels.
func ParentBatchJobName(pod *corev1.Pod) string {
	if pod == nil {
		return ""
	}
	if ref, ok := findControllerOwnerRef(pod, KindJob); ok {
		return strings.TrimSpace(ref.Name)
	}
	for _, ref := range pod.OwnerReferences {
		if strings.TrimSpace(ref.Kind) == KindJob && strings.TrimSpace(ref.Name) != "" {
			return strings.TrimSpace(ref.Name)
		}
	}
	if pod.Labels != nil {
		if n := strings.TrimSpace(pod.Labels[LabelBatchJobName]); n != "" {
			return n
		}
		if n := strings.TrimSpace(pod.Labels[LabelLegacyJobName]); n != "" {
			return n
		}
	}
	return ""
}

// StripControllerOwnershipKeepFinalizers detaches pod from Job, JobSet, and PyTorchJob
// OwnerReferences and controller-tracking labels while preserving all pod.Finalizers
// (including "batch.kubernetes.io/job-tracking"). Preserving "batch.kubernetes.io/job-tracking"
// during Phase 1 of Pod disownment guarantees kube-apiserver's store.go shouldDeleteDuringUpdate
// stays false even when DeletionTimestamp != nil and DeletionGracePeriodSeconds == 0, forcing
// kube-apiserver to persist the orphaned Pod and emit a MODIFIED watch event to job-controller
// before Phase 2 removes the finalizer.
func StripControllerOwnershipKeepFinalizers(pod *corev1.Pod) (changed bool, hadJobTrackingFinalizer bool) {
	if pod == nil {
		return false, false
	}
	var migName string
	if t, ok := ResolvePodTarget(pod); ok {
		if t.FixedPodIdentity {
			return false, false
		}
		migName = t.HibernautName
	}
	if migName == "" && pod.Annotations != nil {
		migName = strings.TrimSpace(pod.Annotations[AnnotationMigrationName])
		if migName == "" {
			migName = strings.TrimSpace(pod.Annotations[AnnotationOriginalMigration])
		}
	}
	hadJobTrackingFinalizer = slices.Contains(pod.Finalizers, JobTrackingFinalizer)
	if len(pod.OwnerReferences) > 0 {
		pod.OwnerReferences = nil
		changed = true
	}
	if migName != "" && pod.Labels == nil {
		pod.Labels = make(map[string]string)
	}
	if pod.Labels != nil {
		if migName != "" && strings.TrimSpace(pod.Labels[LabelMigration]) == "" {
			pod.Labels[LabelMigration] = migName
			changed = true
		}
		for _, key := range []string{
			LabelLegacyJobName,
			LabelBatchJobName,
			"controller-uid",
			"batch.kubernetes.io/controller-uid",
			LabelJobSetName,
			LabelReplicatedJobName,
			LabelJobIndex,
			LabelPyTorchJobName,
			LabelLegacyKubeflowJob,
			LabelPyTorchReplicaType,
			LabelPyTorchReplicaIndex,
			"training.kubeflow.org/operator-name",
			LabelPodTemplateHash,
			LabelEnabled,
		} {
			if _, exists := pod.Labels[key]; exists {
				delete(pod.Labels, key)
				changed = true
			}
		}
		for k := range pod.Labels {
			if strings.HasPrefix(k, "jobset.sigs.k8s.io/") || strings.HasPrefix(k, "training.kubeflow.org/") {
				delete(pod.Labels, k)
				changed = true
			}
		}
	}
	return changed, hadJobTrackingFinalizer
}

// StripJobTrackingFinalizer removes "batch.kubernetes.io/job-tracking" from pod.Finalizers
// during Phase 2 of Pod disownment after Phase 1 has persisted the orphaned Pod metadata.
func StripJobTrackingFinalizer(pod *corev1.Pod) bool {
	if pod == nil || len(pod.Finalizers) == 0 {
		return false
	}
	if t, ok := ResolvePodTarget(pod); ok && t.FixedPodIdentity {
		return false
	}
	removed := false
	kept := make([]string, 0, len(pod.Finalizers))
	for _, f := range pod.Finalizers {
		if f == JobTrackingFinalizer {
			removed = true
			continue
		}
		kept = append(kept, f)
	}
	if !removed {
		return false
	}
	if len(kept) == 0 {
		pod.Finalizers = nil
	} else {
		pod.Finalizers = kept
	}
	return true
}

// StripControllerTracking detaches pod from Job, JobSet, and PyTorchJob controller
// selectors and finalizers in memory. Kubernetes API callers MUST use the two-phase
// StripControllerOwnershipKeepFinalizers + StripJobTrackingFinalizer sequence so
// terminating Pods with DeletionGracePeriodSeconds == 0 never skip MODIFIED watch events.
// FixedPodIdentity workloads (opt-in StatefulSet) are never disowned because their
// controllers recreate the exact ordinal Pod name only after the terminating Pod is deleted.
// LabelMigration ("hibernaut.gke.io/migration") is preserved (and backfilled if absent)
// so admission-time hasTerminatingPodForMigration checks can query a single exact label
// selector without unfiltered namespace Pod LISTs (17.6).
func StripControllerTracking(pod *corev1.Pod) {
	if pod == nil {
		return
	}
	if t, ok := ResolvePodTarget(pod); ok && t.FixedPodIdentity {
		return
	}
	_, _ = StripControllerOwnershipKeepFinalizers(pod)
	_ = StripJobTrackingFinalizer(pod)
}

// ShouldPreserveSnapshotOnDelete determines whether a Hibernaut CR's GCS snapshot
// and WorkloadState should be preserved when the Hibernaut CR is deleted.
//
// Snapshots are preserved ONLY when a valid committed snapshot exists, the workload has
// NOT completed, purge-on-delete is not requested, and one of the following controller-owned
// spec/status signals holds:
//  1. Controller-verified cross-cluster continuation is enabled (status.crossCluster == true), OR
//  2. The workload is a MultiKueue worker-cluster mirror (spec.prebuiltWorkloadName != "")
//     being evicted/deleted while Suspended, Migrating, Snapshotting, Resumed, or kueueEvicted, OR
//  3. Controller-verified Kueue eviction/suspension is active (status.kueueEvicted == true or
//     status.phase == "Suspended").
//
// User-writable Hibernaut CR labels/annotations (such as hibernaut.gke.io/cross-cluster or
// hibernaut.gke.io/kueue-preempted) are never trusted here; hibernaut-controller additionally
// consults live verified parent workload metadata before deletion.
func ShouldPreserveSnapshotOnDelete(sm *unstructured.Unstructured) bool {
	if sm == nil {
		return false
	}
	annotations := sm.GetAnnotations()
	labels := sm.GetLabels()
	if annotations[AnnotationPurgeOnDelete] == "true" || labels[AnnotationPurgeOnDelete] == "true" {
		return false
	}
	lastSnap, _, _ := unstructured.NestedString(sm.Object, "status", "lastSnapshotID")
	if strings.TrimSpace(lastSnap) == "" {
		return false
	}
	phase, _, _ := unstructured.NestedString(sm.Object, "status", "phase")
	if phase == "Completed" {
		return false
	}
	wlKind, _, _ := unstructured.NestedString(sm.Object, "spec", "workloadKind")
	isOwnerlessKindPod := strings.TrimSpace(wlKind) == KindPod || (strings.TrimSpace(wlKind) == "" && len(sm.GetOwnerReferences()) == 0)
	hasExternalFinalizersOnly := len(sm.GetFinalizers()) > 0 && !slices.Contains(sm.GetFinalizers(), "hibernaut.gke.io/gcs-cleanup")
	if isOwnerlessKindPod && len(sm.GetOwnerReferences()) == 0 && sm.GetDeletionTimestamp() != nil && !hasExternalFinalizersOnly {
		return false
	}
	if crossCluster, _, _ := unstructured.NestedBool(sm.Object, "status", "crossCluster"); crossCluster {
		return true
	}
	if strings.TrimSpace(wlKind) == KindDeployment {
		return false
	}
	kueueEvicted, _, _ := unstructured.NestedBool(sm.Object, "status", "kueueEvicted")
	prebuiltWL, _, _ := unstructured.NestedString(sm.Object, "spec", "prebuiltWorkloadName")
	if strings.TrimSpace(prebuiltWL) != "" {
		if kueueEvicted || phase == "Suspended" || phase == "Migrating" || phase == "Snapshotting" || phase == "Resumed" {
			return true
		}
	}
	if !isOwnerlessKindPod && (kueueEvicted || phase == "Suspended") {
		return true
	}
	return false
}

// FormatShardedSnapshotID mints a GCS-partition-sharded snapshot ID of the form
// "<4hex>-snap-<baseName>-<unixTimestamp>", spreading concurrent checkpoint writes
// across 65,536 prefixes to prevent GCS partition hot-spotting (HTTP 429).
func FormatShardedSnapshotID(baseName string, now time.Time) string {
	return formatShardedSnapshotID(baseName, now)
}

func formatShardedSnapshotID(baseName string, now time.Time) string {
	var raw [2]byte
	if _, err := rand.Read(raw[:]); err != nil {
		sum := sha256.Sum256([]byte(baseName + ":" + strconv.FormatInt(now.UnixNano(), 10)))
		raw[0] = sum[0]
		raw[1] = sum[1]
	}
	shardHex := hex.EncodeToString(raw[:])

	cleanBase := strings.TrimSpace(baseName)
	cleanBase = strings.NewReplacer("/", "-", "\\", "-", " ", "-", ":", "-").Replace(cleanBase)
	cleanBase = strings.Trim(cleanBase, "-")
	if cleanBase == "" {
		cleanBase = "pod"
	}
	return fmt.Sprintf("%s-snap-%s-%d", shardHex, cleanBase, now.Unix())
}

// IsSnapshotIDPrefix reports whether snapID matches either legacy "snap-*" or
// sharded "<4hex>-snap-*" snapshot identifiers.
func IsSnapshotIDPrefix(snapID string) bool {
	if strings.HasPrefix(snapID, "snap-") && len(snapID) > len("snap-") {
		return true
	}
	if len(snapID) <= 10 || snapID[4:10] != "-snap-" {
		return false
	}
	for i := 0; i < 4; i++ {
		ch := snapID[i]
		isHex := (ch >= '0' && ch <= '9') || (ch >= 'a' && ch <= 'f') || (ch >= 'A' && ch <= 'F')
		if !isHex {
			return false
		}
	}
	return true
}

// RestoreSlotRequest extends internalauth.AgentActionRequest with regional restore
// bandwidth admission fields for /internal/agent-action.
type RestoreSlotRequest struct {
	internalauth.AgentActionRequest
	PodUID        string  `json:"podUid,omitempty"`
	EstimatedGbps float64 `json:"estimatedGbps,omitempty"`
	GPUCount      int64   `json:"gpuCount,omitempty"`
}

// RestoreSlotResponse extends internalauth.AgentActionResponse with regional restore
// slot grant/backpressure fields for /internal/agent-action.
type RestoreSlotResponse struct {
	internalauth.AgentActionResponse
	Granted      bool    `json:"granted"`
	RetryAfterMs int64   `json:"retryAfterMs,omitempty"`
	WaveActive   bool    `json:"waveActive"`
	UsedGbps     float64 `json:"usedGbps,omitempty"`
	BudgetGbps   float64 `json:"budgetGbps,omitempty"`
}

// HasExplicitWorkloadKey reports whether obj explicitly opted into cross-run
// continuation via the hibernaut.gke.io/workload-key annotation or label
// (ignoring the default "<namespace>/<migration-name>" logical key stamped by
// hibernaut-webhook onto injected Pods).
func HasExplicitWorkloadKey(obj metav1.Object) bool {
	if obj == nil {
		return false
	}
	if lbls := obj.GetLabels(); len(lbls) > 0 && strings.TrimSpace(lbls[LabelWorkloadKey]) != "" {
		return true
	}
	if anns := obj.GetAnnotations(); len(anns) > 0 {
		val := strings.TrimSpace(anns[AnnotationWorkloadKey])
		if val == "" {
			return false
		}
		if anns["hibernaut.gke.io/injected"] == "true" {
			mig := strings.TrimSpace(anns[AnnotationMigrationName])
			if mig != "" && val == strings.TrimSpace(obj.GetNamespace())+"/"+mig {
				return false
			}
		}
		return true
	}
	return false
}

// PodHasExplicitWorkloadKey reports whether pod explicitly opted into cross-run
// continuation via hibernaut.gke.io/workload-key, accounting for webhook-injected
// KindPod workloads where the webhook stamps hibernaut.gke.io/workload-key equal
// to "<namespace>/<migration-name>" onto the Pod.
func PodHasExplicitWorkloadKey(pod *corev1.Pod, target Target) bool {
	if pod == nil {
		return false
	}
	if HasExplicitWorkloadKey(pod) {
		return true
	}
	if target.WorkloadKind != KindPod {
		return false
	}
	if pod.Annotations != nil && pod.Annotations[AnnotationDisownedOnPreemption] == "true" {
		return false
	}
	if pgName := strings.TrimSpace(pod.Labels[LabelKueuePodGroupName]); pgName != "" {
		return target.HibernautName != "" && target.HibernautName != podGroupDefaultHibernautName(pgName, target.ReplicaKey)
	}
	// Non-PodGroup KindPod targets (standalone Pods and custom/external CRD Pods)
	// can only resolve via Rule 5 when an explicit workload-key was provided.
	return target.HibernautName != ""
}

// OriginalArgsEnv preserves an ENTRYPOINT-only container's original Args across
// warm-restore proxy command substitution so Pass-2 webhook reinvocation and
// ComputePodSpecFingerprint stay invariant.
const OriginalArgsEnv = "HIBERNAUT_ORIGINAL_ARGS_JSON"

func canonicalContainerArgv(idx int, c *corev1.Container) (bool, []string) {
	if c == nil {
		return false, nil
	}
	cuPrefix := []string{"/tmp/snapshot-cuda/cuinterpose-launch", "--library", "/tmp/snapshot-cuda/libcuinterpose.so", "--"}
	if idx == 0 {
		if len(c.Command) == 1 && c.Command[0] == "/snapshot-control/snapshot-restore-proxy" {
			for _, e := range c.Env {
				if e.Name == "HIBERNAUT_COLD_RESTART_CMD_JSON" && strings.TrimSpace(e.Value) != "" {
					var argv []string
					if err := json.Unmarshal([]byte(e.Value), &argv); err == nil {
						if len(argv) >= len(cuPrefix) && slices.Equal(argv[:len(cuPrefix)], cuPrefix) {
							argv = argv[len(cuPrefix):]
						}
						return true, argv
					}
				}
			}
			for _, e := range c.Env {
				if e.Name == OriginalArgsEnv && strings.TrimSpace(e.Value) != "" {
					var args []string
					if err := json.Unmarshal([]byte(e.Value), &args); err == nil {
						return false, args
					}
				}
			}
			return false, nil
		}
		if len(c.Command) > 0 {
			cmd := c.Command
			if len(cmd) >= len(cuPrefix) && slices.Equal(cmd[:len(cuPrefix)], cuPrefix) {
				cmd = cmd[len(cuPrefix):]
			}
			argv := make([]string, 0, len(cmd)+len(c.Args))
			argv = append(argv, cmd...)
			argv = append(argv, c.Args...)
			return true, argv
		}
		return false, c.Args
	}
	if len(c.Command) > 0 {
		argv := make([]string, 0, len(c.Command)+len(c.Args))
		argv = append(argv, c.Command...)
		argv = append(argv, c.Args...)
		return true, argv
	}
	return false, c.Args
}

// ComputePodSpecFingerprint returns a deterministic SHA-256 hex digest over
// workload kind, ServiceAccountName, and user container names, images, commands,
// args, and nvidia.com/gpu requests/limits (ignoring webhook-injected init
// containers, env vars, cuinterpose launcher prefix, restore proxy wrapper, and
// volume mounts so pre- and post-mutation PodSpecs hash identically).
func ComputePodSpecFingerprint(kind string, spec *corev1.PodSpec) string {
	if spec == nil || len(spec.Containers) == 0 {
		return ""
	}
	const gpuResource = corev1.ResourceName("nvidia.com/gpu")
	sa := strings.TrimSpace(spec.ServiceAccountName)
	if sa == "" {
		sa = "default"
	}
	h := sha256.New()
	_, _ = fmt.Fprintf(h, "v1|kind=%s|sa=%s|n=%d\n", strings.TrimSpace(kind), sa, len(spec.Containers))
	for i := range spec.Containers {
		c := &spec.Containers[i]
		var gpuVal int64
		if q, ok := c.Resources.Limits[gpuResource]; ok && !q.IsZero() {
			gpuVal = q.Value()
		} else if q, ok := c.Resources.Requests[gpuResource]; ok && !q.IsZero() {
			gpuVal = q.Value()
		}
		trimmedKind := strings.TrimSpace(kind)
		if trimmedKind == KindRayCluster || trimmedKind == KindRayJob {
			// KubeRay renders command/args from rayStartParams and embeds the ephemeral child
			// RayCluster head-service name in worker --address flags, while admission rewrites
			// --node-ip-address; bind the companion CR fingerprint to container identity, image,
			// and GPU count so raw templates and RayJob recreates remain stable.
			_, _ = fmt.Fprintf(h, "c[%d]=%s|img=%s|gpu=%d\n",
				i, strings.TrimSpace(c.Name), strings.TrimSpace(c.Image), gpuVal)
			continue
		}
		hasCmd, argv := canonicalContainerArgv(i, c)
		_, _ = fmt.Fprintf(h, "c[%d]=%s|img=%s|gpu=%d|hasCmd=%t|argv=%q\n",
			i, strings.TrimSpace(c.Name), strings.TrimSpace(c.Image), gpuVal, hasCmd, argv)
	}
	return hex.EncodeToString(h.Sum(nil))
}

// StripContainerIDScheme strips any CRI scheme prefix (for example "containerd://")
// from a Kubernetes containerID string.
func StripContainerIDScheme(cid string) string {
	cid = strings.TrimSpace(cid)
	if idx := strings.Index(cid, "://"); idx >= 0 {
		cid = cid[idx+3:]
	}
	return strings.TrimSpace(cid)
}

// IsValidRestoredContainerID reports whether raw (after stripping any CRI scheme prefix)
// is a syntactically safe container ID token suitable for AnnotationRestoredContainer.
func IsValidRestoredContainerID(raw string) bool {
	clean := StripContainerIDScheme(raw)
	if clean == "" || len(clean) > 128 {
		return false
	}
	for i := 0; i < len(clean); i++ {
		c := clean[i]
		if !((c >= '0' && c <= '9') || (c >= 'a' && c <= 'z') || (c >= 'A' && c <= 'Z') || c == '-' || c == '_' || c == '.') {
			return false
		}
	}
	return true
}

// RestoredTargetContainerName returns the checkpointed target container name for pod
// (pod.Spec.Containers[0].Name when present, falling back to Status.ContainerStatuses[0].Name
// only when Spec.Containers is empty).
func RestoredTargetContainerName(pod *corev1.Pod) string {
	if pod == nil {
		return ""
	}
	if len(pod.Spec.Containers) > 0 && strings.TrimSpace(pod.Spec.Containers[0].Name) != "" {
		return strings.TrimSpace(pod.Spec.Containers[0].Name)
	}
	if len(pod.Status.ContainerStatuses) > 0 {
		return strings.TrimSpace(pod.Status.ContainerStatuses[0].Name)
	}
	return ""
}

// FormatRestoredContainerIdentity encodes the target container's restart count, container ID,
// and prior terminated container ID at restore completion into a compact deterministic string
// stored in AnnotationRestoredContainer so post-restore exit detection relies on container
// identity and restart counts rather than cross-node wall-clock comparisons.
// When explicitCID is provided and differs from the Pod status's current ContainerID (for
// example when kubelet has not yet published container #2's Running status after a crash),
// the stale ContainerStatus RestartCount is intentionally omitted and the prior container ID
// is recorded as lastTermCID so the healthy restarted container is never misclassified.
func FormatRestoredContainerIdentity(pod *corev1.Pod, explicitCID string) string {
	if pod == nil {
		return ""
	}
	targetName := RestoredTargetContainerName(pod)
	cid := StripContainerIDScheme(explicitCID)
	var restartCount int32 = -1
	var lastTermCID string
	for i := range pod.Status.ContainerStatuses {
		cs := &pod.Status.ContainerStatuses[i]
		if targetName != "" && cs.Name != targetName {
			continue
		}
		statusCID := StripContainerIDScheme(cs.ContainerID)
		var stateTermCID, lastStateTermCID string
		if cs.State.Terminated != nil {
			stateTermCID = StripContainerIDScheme(cs.State.Terminated.ContainerID)
		}
		if cs.LastTerminationState.Terminated != nil {
			lastStateTermCID = StripContainerIDScheme(cs.LastTerminationState.Terminated.ContainerID)
		}
		if cid == "" {
			restartCount = cs.RestartCount
			cid = statusCID
			if lastStateTermCID != "" && lastStateTermCID != cid {
				lastTermCID = lastStateTermCID
			}
		} else if statusCID == cid && (stateTermCID == "" || stateTermCID == cid) {
			restartCount = cs.RestartCount
			if lastStateTermCID != "" && lastStateTermCID != cid {
				lastTermCID = lastStateTermCID
			}
		} else {
			// Pod status lags behind CRI container creation: omit the stale RestartCount
			// and capture the prior container ID as lastTermCID.
			for _, candidate := range []string{stateTermCID, statusCID, lastStateTermCID} {
				if candidate != "" && candidate != cid {
					lastTermCID = candidate
					break
				}
			}
		}
		break
	}
	if restartCount < 0 && cid == "" && lastTermCID == "" {
		return ""
	}
	var parts []string
	if restartCount >= 0 {
		parts = append(parts, fmt.Sprintf("rc=%d", restartCount))
	}
	if cid != "" {
		parts = append(parts, "cid="+cid)
	}
	if lastTermCID != "" {
		parts = append(parts, "last="+lastTermCID)
	}
	return strings.Join(parts, ";")
}

// ParseRestoredContainerIdentity parses AnnotationRestoredContainer produced by
// FormatRestoredContainerIdentity. restartCount is -1 when omitted.
func ParseRestoredContainerIdentity(raw string) (restartCount int32, containerID string, lastTermCID string, ok bool) {
	restartCount = -1
	raw = strings.TrimSpace(raw)
	if raw == "" {
		return -1, "", "", false
	}
	for _, part := range strings.Split(raw, ";") {
		part = strings.TrimSpace(part)
		if part == "" {
			continue
		}
		k, v, found := strings.Cut(part, "=")
		if !found {
			continue
		}
		v = strings.TrimSpace(v)
		switch strings.TrimSpace(k) {
		case "rc":
			if n, err := strconv.ParseInt(v, 10, 32); err == nil && n >= 0 {
				restartCount = int32(n)
				ok = true
			}
		case "cid":
			if clean := StripContainerIDScheme(v); clean != "" {
				containerID = clean
				ok = true
			}
		case "last":
			if clean := StripContainerIDScheme(v); clean != "" {
				lastTermCID = clean
				ok = true
			}
		}
	}
	return restartCount, containerID, lastTermCID, ok
}
