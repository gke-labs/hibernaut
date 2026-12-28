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
	"context"
	"crypto/sha1"
	"fmt"
	"strconv"
	"strings"

	appsv1 "k8s.io/api/apps/v1"
	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/types"

	"github.com/gke-labs/hibernaut/pkg/workload"
)

const lwsAPIGroupPrefix = "leaderworkerset.x-k8s.io/"

// Fixed RFC 4122 namespace UUID used to derive deterministic per-group gang IDs for LeaderWorkerSet.
var lwsGangUUIDNamespace = [16]byte{
	0x6b, 0xa7, 0xb8, 0x10, 0x9d, 0xad, 0x11, 0xd1,
	0x80, 0xb4, 0x00, 0xc0, 0x4f, 0xd4, 0x30, 0xc8,
}

// LWSGroupGangID returns the deterministic UUIDv5 gang identifier for one LeaderWorkerSet replica group.
func LWSGroupGangID(lwsUID types.UID, groupIndex int) types.UID {
	h := sha1.New()
	_, _ = h.Write(lwsGangUUIDNamespace[:])
	_, _ = fmt.Fprintf(h, "hibernaut-lws:%s/group/%d", lwsUID, groupIndex)
	sum := h.Sum(nil)
	sum[6] = (sum[6] & 0x0f) | 0x50 // version 5
	sum[8] = (sum[8] & 0x3f) | 0x80 // RFC 4122 variant
	return types.UID(fmt.Sprintf("%08x-%04x-%04x-%04x-%012x",
		sum[0:4], sum[4:6], sum[6:8], sum[8:10], sum[10:16]))
}

// IsMultiNodeOptedInLWS reports whether lws configures size >= 2 with multi-node opt-in and
// without independent-tasks conflict.
func IsMultiNodeOptedInLWS(lws *unstructured.Unstructured, extraAnns ...map[string]string) bool {
	if lws == nil {
		return false
	}
	size64, hasSize, _ := unstructured.NestedInt64(lws.Object, "spec", "leaderWorkerTemplate", "size")
	if !hasSize || size64 < 2 || size64 > MaxGangSize {
		return false
	}
	leaderAnns, _, _ := unstructured.NestedStringMap(lws.Object, "spec", "leaderWorkerTemplate", "leaderTemplate", "metadata", "annotations")
	workerAnns, _, _ := unstructured.NestedStringMap(lws.Object, "spec", "leaderWorkerTemplate", "workerTemplate", "metadata", "annotations")
	allAnns := make([]map[string]string, 0, 3+len(extraAnns))
	allAnns = append(allAnns, lws.GetAnnotations(), leaderAnns, workerAnns)
	allAnns = append(allAnns, extraAnns...)
	if HasIndependentTasks(allAnns...) {
		return false
	}
	return IsMultiNodeOptedIn(allAnns...)
}

// IsLWSSuspended reports whether lws signals suspension via spec.suspend or a Suspended condition.
func IsLWSSuspended(lws *unstructured.Unstructured) bool {
	if lws == nil {
		return false
	}
	if suspended, _, _ := unstructured.NestedBool(lws.Object, "spec", "suspend"); suspended {
		return true
	}
	return hasUnstructuredConditionTrue(lws, "Suspended")
}

// LWSReplicas returns spec.replicas for lws, defaulting to 1 when omitted.
func LWSReplicas(lws *unstructured.Unstructured) int {
	if lws == nil {
		return 0
	}
	replicas64, hasRep, _ := unstructured.NestedInt64(lws.Object, "spec", "replicas")
	if !hasRep {
		return 1
	}
	return int(replicas64)
}

// LWSWorkerMigrationGroup checks whether smName (with spec.workloadName wlName) is a valid
// companion Hibernaut CR for a worker Pod of multi-node opted-in LeaderWorkerSet lws.
// It returns the parsed group index, whether that group is currently within spec.replicas,
// and whether lws validly covers the worker CR.
func LWSWorkerMigrationGroup(lws *unstructured.Unstructured, wlName, smName, enabledLabelKey string) (int, bool, bool) {
	if lws == nil || !IsMultiNodeOptedInLWS(lws) {
		return 0, false, false
	}
	workerLabels, _, _ := unstructured.NestedStringMap(lws.Object, "spec", "leaderWorkerTemplate", "workerTemplate", "metadata", "labels")
	if lws.GetLabels()[enabledLabelKey] != "true" && workerLabels[enabledLabelKey] != "true" {
		return 0, false, false
	}
	for _, field := range []string{"hostNetwork", "hostPID", "hostIPC"} {
		if v, _, _ := unstructured.NestedBool(lws.Object, "spec", "leaderWorkerTemplate", "workerTemplate", "spec", field); v {
			return 0, false, false
		}
	}
	rawGroup, ok := strings.CutPrefix(wlName, lws.GetName()+"-")
	if !ok {
		return 0, false, false
	}
	groupIdx, err := strconv.Atoi(rawGroup)
	if err != nil || groupIdx < 0 || wlName != fmt.Sprintf("%s-%d", lws.GetName(), groupIdx) {
		return 0, false, false
	}
	size64, hasSize, _ := unstructured.NestedInt64(lws.Object, "spec", "leaderWorkerTemplate", "size")
	if !hasSize || size64 < 2 || size64 > MaxGangSize {
		return 0, false, false
	}
	matched := false
	for ord := 1; ord < int(size64); ord++ {
		if workload.FixedPodMigrationName(workload.KindStatefulSet, fmt.Sprintf("%s-%d", wlName, ord)) == smName {
			matched = true
			break
		}
	}
	if !matched {
		return 0, false, false
	}
	replicas := LWSReplicas(lws)
	return groupIdx, replicas > 0 && groupIdx < replicas, true
}

// ResolveLWSForStatefulSet resolves sts to its owning LeaderWorkerSet using either:
// (a) a direct LeaderWorkerSet controller OwnerReference on the leader StatefulSet (<lws>), or
// (b) the UID-matched upstream LWS worker chain: workerSTS (<lws>-<g>) -> leaderPod (<lws>-<g>)
// -> leaderSTS (<lws>) -> LeaderWorkerSet (<lws>).
// It returns (lws, isWorkerSTS, declineReason, err).
func ResolveLWSForStatefulSet(ctx context.Context, r Reader, sts *appsv1.StatefulSet, wantLWSName string) (*unstructured.Unstructured, bool, string, error) {
	if sts == nil || r == nil {
		return nil, false, "missing StatefulSet or reader", nil
	}
	ns := strings.TrimSpace(sts.Namespace)
	wantLWSName = strings.TrimSpace(wantLWSName)
	if lwsRef, hasLWS := findControllerOwnerRefFromMeta(sts.OwnerReferences, workload.KindLWS, lwsAPIGroupPrefix); hasLWS {
		if wantLWSName != "" && lwsRef.Name != wantLWSName {
			return nil, false, fmt.Sprintf("StatefulSet %s/%s is not controlled by LeaderWorkerSet %q", ns, sts.Name, wantLWSName), nil
		}
		if sts.Name != lwsRef.Name {
			return nil, false, fmt.Sprintf("leader StatefulSet %s/%s does not match LeaderWorkerSet %q", ns, sts.Name, lwsRef.Name), nil
		}
		lws, err := r.GetLWS(ctx, ns, lwsRef.Name, lwsRef.UID)
		if err != nil {
			return nil, false, "", fmt.Errorf("get owning LeaderWorkerSet %s/%s: %w", ns, lwsRef.Name, err)
		}
		if lws == nil || (lwsRef.UID != "" && lws.GetUID() != "" && lws.GetUID() != lwsRef.UID) {
			return nil, false, "owning LeaderWorkerSet UID mismatch", nil
		}
		return lws, false, "", nil
	}

	leaderPodRef, hasPod := findControllerOwnerRefFromMeta(sts.OwnerReferences, workload.KindPod, "")
	if !hasPod || (leaderPodRef.APIVersion != "" && leaderPodRef.APIVersion != "v1") || leaderPodRef.Name != sts.Name {
		return nil, false, fmt.Sprintf("StatefulSet %s/%s is not controlled by a LeaderWorkerSet or matching leader Pod", ns, sts.Name), nil
	}
	leaderPod, err := r.GetPod(ctx, ns, leaderPodRef.Name, leaderPodRef.UID)
	if err != nil {
		return nil, false, "", fmt.Errorf("get LWS leader Pod %s/%s: %w", ns, leaderPodRef.Name, err)
	}
	if leaderPod == nil || (leaderPodRef.UID != "" && leaderPod.UID != "" && leaderPod.UID != leaderPodRef.UID) {
		return nil, false, "owning leader Pod UID mismatch", nil
	}
	podLWSName := strings.TrimSpace(leaderPod.Labels[workload.LabelLWSName])
	podGroupRaw := strings.TrimSpace(leaderPod.Labels[workload.LabelLWSGroupIndex])
	groupIdx, gErr := strconv.Atoi(podGroupRaw)
	if podLWSName == "" || (wantLWSName != "" && podLWSName != wantLWSName) || gErr != nil || groupIdx < 0 {
		return nil, false, fmt.Sprintf("leader Pod %s/%s lacks matching LeaderWorkerSet labels", ns, leaderPod.Name), nil
	}
	if leaderPod.Name != fmt.Sprintf("%s-%d", podLWSName, groupIdx) {
		return nil, false, fmt.Sprintf("leader Pod %s/%s does not match group %d of LeaderWorkerSet %q", ns, leaderPod.Name, groupIdx, podLWSName), nil
	}
	if stsLWS := strings.TrimSpace(sts.Labels[workload.LabelLWSName]); stsLWS != "" && stsLWS != podLWSName {
		return nil, false, fmt.Sprintf("worker StatefulSet %s/%s LeaderWorkerSet label %q disagrees with leader Pod %q", ns, sts.Name, stsLWS, podLWSName), nil
	}
	if stsGrp := strings.TrimSpace(sts.Labels[workload.LabelLWSGroupIndex]); stsGrp != "" && stsGrp != podGroupRaw {
		return nil, false, fmt.Sprintf("worker StatefulSet %s/%s group label %q disagrees with leader Pod %q", ns, sts.Name, stsGrp, podGroupRaw), nil
	}
	leaderSTSRef, hasLeaderSTS := findControllerOwnerRefFromMeta(leaderPod.OwnerReferences, workload.KindStatefulSet, "apps/")
	if !hasLeaderSTS || leaderSTSRef.Name != podLWSName {
		return nil, false, fmt.Sprintf("leader Pod %s/%s is not controlled by leader StatefulSet %q", ns, leaderPod.Name, podLWSName), nil
	}
	leaderSTS, err := r.GetStatefulSet(ctx, ns, leaderSTSRef.Name, leaderSTSRef.UID)
	if err != nil {
		return nil, false, "", fmt.Errorf("get LWS leader StatefulSet %s/%s: %w", ns, leaderSTSRef.Name, err)
	}
	if leaderSTS == nil || (leaderSTSRef.UID != "" && leaderSTS.UID != "" && leaderSTS.UID != leaderSTSRef.UID) {
		return nil, false, "owning leader StatefulSet UID mismatch", nil
	}
	lwsRef, hasLWS := findControllerOwnerRefFromMeta(leaderSTS.OwnerReferences, workload.KindLWS, lwsAPIGroupPrefix)
	if !hasLWS || lwsRef.Name != podLWSName {
		return nil, false, fmt.Sprintf("leader StatefulSet %s/%s is not controlled by LeaderWorkerSet %q", ns, leaderSTS.Name, podLWSName), nil
	}
	lws, err := r.GetLWS(ctx, ns, lwsRef.Name, lwsRef.UID)
	if err != nil {
		return nil, false, "", fmt.Errorf("get owning LeaderWorkerSet %s/%s: %w", ns, lwsRef.Name, err)
	}
	if lws == nil || (lwsRef.UID != "" && lws.GetUID() != "" && lws.GetUID() != lwsRef.UID) {
		return nil, false, "owning LeaderWorkerSet UID mismatch", nil
	}
	return lws, true, "", nil
}

// LWSResolver enrolls multi-worker LeaderWorkerSet (leaderworkerset.x-k8s.io/v1) replica groups,
// modeling each (lws.UID, groupIndex) as an independent gang of size spec.leaderWorkerTemplate.size.
type LWSResolver struct{}

// Kind returns the workload kind handled by LWSResolver.
func (LWSResolver) Kind() string { return workload.KindLWS }

// Match reports whether pod carries the LeaderWorkerSet name label and a StatefulSet controller owner.
func (LWSResolver) Match(pod *corev1.Pod) bool {
	if pod == nil || pod.Labels == nil {
		return false
	}
	if strings.TrimSpace(pod.Labels[workload.LabelLWSName]) == "" {
		return false
	}
	owner := metav1.GetControllerOfNoCopy(pod)
	return owner != nil && owner.Kind == workload.KindStatefulSet && strings.HasPrefix(owner.APIVersion, "apps/")
}

// Resolve walks pod -> StatefulSet -> LeaderWorkerSet and emits a per-group gang Spec or a Decline.
// Single-worker and non-opted-in LeaderWorkerSet Pods return Decline{NonMember: true} untouched.
func (LWSResolver) Resolve(ctx context.Context, r Reader, pod *corev1.Pod) (*Spec, *Decline, error) {
	if pod == nil || r == nil {
		return nil, &Decline{Reason: ReasonOptInDeclined, Message: "missing pod or reader", NonMember: true}, nil
	}
	ns := strings.TrimSpace(pod.Namespace)
	lwsName := strings.TrimSpace(pod.Labels[workload.LabelLWSName])
	if lwsName == "" {
		return nil, &Decline{Reason: ReasonOptInDeclined, Message: "pod is missing LeaderWorkerSet label", NonMember: true}, nil
	}
	stsOwner := metav1.GetControllerOfNoCopy(pod)
	if stsOwner == nil || stsOwner.Kind != workload.KindStatefulSet || !strings.HasPrefix(stsOwner.APIVersion, "apps/") {
		return nil, &Decline{Reason: ReasonOptInDeclined, Message: "pod is not owned by a StatefulSet", NonMember: true}, nil
	}
	sts, err := r.GetStatefulSet(ctx, ns, stsOwner.Name, stsOwner.UID)
	if err != nil {
		return nil, nil, fmt.Errorf("get LWS StatefulSet %s/%s: %w", ns, stsOwner.Name, err)
	}
	if sts == nil || (stsOwner.UID != "" && sts.UID != "" && sts.UID != stsOwner.UID) {
		return nil, &Decline{Reason: ReasonOptInDeclined, Message: "owning StatefulSet UID mismatch", NonMember: true}, nil
	}
	lws, _, declineMsg, err := ResolveLWSForStatefulSet(ctx, r, sts, lwsName)
	if err != nil {
		return nil, nil, err
	}
	if lws == nil {
		return nil, &Decline{Reason: ReasonOptInDeclined, Message: declineMsg, NonMember: true}, nil
	}

	rootAnns := lws.GetAnnotations()
	leaderMap, hasLeaderTpl, _ := unstructured.NestedMap(lws.Object, "spec", "leaderWorkerTemplate", "leaderTemplate")
	hasLeaderTpl = hasLeaderTpl && len(leaderMap) > 0
	var leaderAnns, leaderLabels map[string]string
	var leaderSpecRaw map[string]interface{}
	if hasLeaderTpl {
		leaderAnns, _, _ = unstructured.NestedStringMap(leaderMap, "metadata", "annotations")
		leaderLabels, _, _ = unstructured.NestedStringMap(leaderMap, "metadata", "labels")
		leaderSpecRaw, _, _ = unstructured.NestedMap(leaderMap, "spec")
	}
	workerAnns, _, _ := unstructured.NestedStringMap(lws.Object, "spec", "leaderWorkerTemplate", "workerTemplate", "metadata", "annotations")
	workerLabels, _, _ := unstructured.NestedStringMap(lws.Object, "spec", "leaderWorkerTemplate", "workerTemplate", "metadata", "labels")
	workerSpecRaw, _, _ := unstructured.NestedMap(lws.Object, "spec", "leaderWorkerTemplate", "workerTemplate", "spec")

	rootOptIn := IsMultiNodeOptedIn(rootAnns)
	workerOptIn := !isMultiNodeExplicitlyDisabled(workerAnns) && (rootOptIn || IsMultiNodeOptedIn(workerAnns))
	leaderOptIn := workerOptIn
	if hasLeaderTpl {
		leaderOptIn = !isMultiNodeExplicitlyDisabled(leaderAnns) && (rootOptIn || IsMultiNodeOptedIn(leaderAnns))
	}
	if !leaderOptIn && !workerOptIn {
		if IsMultiNodeOptedIn(pod.Annotations) {
			return nil, &Decline{
				Reason:  ReasonOptInDeclined,
				Message: fmt.Sprintf("LeaderWorkerSet %s/%s requires %s=true on the workload or leader/worker templates", ns, lwsName, AnnMultiNode),
			}, nil
		}
		return nil, &Decline{Reason: ReasonOptInDeclined, Message: "multi-node opt-in not set", NonMember: true}, nil
	}
	if HasIndependentTasks(pod.Annotations, rootAnns, sts.Annotations, leaderAnns, workerAnns) {
		return nil, &Decline{
			Reason:  ReasonConfigConflict,
			Message: fmt.Sprintf("LeaderWorkerSet %s/%s sets both %s=true and %s=true; refusing multi-node enrollment", ns, lwsName, AnnMultiNode, AnnIndependentTasks),
		}, nil
	}
	if hasLeaderTpl && leaderOptIn != workerOptIn {
		return nil, &Decline{
			Reason:  ReasonOptInDeclined,
			Message: fmt.Sprintf("LeaderWorkerSet %s/%s must set %s consistently on both leaderTemplate and workerTemplate", ns, lwsName, AnnMultiNode),
		}, nil
	}

	size64, hasSize, _ := unstructured.NestedInt64(lws.Object, "spec", "leaderWorkerTemplate", "size")
	size := int(size64)
	if !hasSize {
		size = 1
	}
	if size < 2 {
		return nil, &Decline{
			Reason:  ReasonOptInDeclined,
			Message: fmt.Sprintf("LeaderWorkerSet %s/%s requires spec.leaderWorkerTemplate.size >= 2 for multi-node (got %d)", ns, lwsName, size),
		}, nil
	}

	groupRaw := strings.TrimSpace(pod.Labels[workload.LabelLWSGroupIndex])
	groupIdx, gErr := strconv.Atoi(groupRaw)
	if gErr != nil || groupIdx < 0 {
		return nil, &Decline{
			Reason:  ReasonOptInDeclined,
			Message: fmt.Sprintf("LeaderWorkerSet %s/%s Pod has invalid %s=%q", ns, lwsName, workload.LabelLWSGroupIndex, groupRaw),
		}, nil
	}

	replicas64, hasRep, _ := unstructured.NestedInt64(lws.Object, "spec", "replicas")
	replicas := int(replicas64)
	if !hasRep {
		replicas = 1
	}
	if replicas < 0 || (pod.DeletionTimestamp == nil && groupIdx >= replicas) {
		return nil, &Decline{
			Reason:  ReasonOptInDeclined,
			Message: fmt.Sprintf("LeaderWorkerSet %s/%s Pod group-index %d out of range (replicas=%d)", ns, lwsName, groupIdx, replicas),
		}, nil
	}

	leaderPodName := fmt.Sprintf("%s-%d", lwsName, groupIdx)
	workerSTSName := leaderPodName
	podName := strings.TrimSpace(pod.Name)
	if podName == "" {
		podName = strings.TrimSpace(pod.Labels[workload.LabelStatefulSetPodName])
	}
	if podName == "" {
		if pIdx := strings.TrimSpace(pod.Labels[workload.LabelAppsPodIndex]); pIdx != "" {
			podName = sts.Name + "-" + pIdx
		}
	}

	var (
		memberIdx int
		tplAnns   map[string]string
		tplLabels map[string]string
	)
	switch sts.Name {
	case lwsName:
		if podName != leaderPodName {
			return nil, &Decline{
				Reason:  ReasonOptInDeclined,
				Message: fmt.Sprintf("LeaderWorkerSet %s/%s leader Pod %q does not match expected %q", ns, lwsName, podName, leaderPodName),
			}, nil
		}
		if wRaw := strings.TrimSpace(pod.Labels[workload.LabelLWSWorkerIndex]); wRaw != "" && wRaw != "0" {
			return nil, &Decline{
				Reason:  ReasonOptInDeclined,
				Message: fmt.Sprintf("LeaderWorkerSet %s/%s leader Pod has unexpected %s=%q", ns, lwsName, workload.LabelLWSWorkerIndex, wRaw),
			}, nil
		}
		memberIdx = 0
		if hasLeaderTpl {
			tplAnns = leaderAnns
			tplLabels = leaderLabels
		} else {
			tplAnns = workerAnns
			tplLabels = workerLabels
		}
	case workerSTSName:
		workerRaw := strings.TrimSpace(pod.Labels[workload.LabelLWSWorkerIndex])
		if workerRaw == "" {
			workerRaw = strings.TrimSpace(pod.Labels[workload.LabelAppsPodIndex])
		}
		if workerRaw == "" {
			if suffix, ok := strings.CutPrefix(podName, workerSTSName+"-"); ok {
				workerRaw = suffix
			}
		}
		workerIdx, wErr := strconv.Atoi(workerRaw)
		if wErr != nil || workerIdx < 1 || workerIdx >= size {
			return nil, &Decline{
				Reason:  ReasonOptInDeclined,
				Message: fmt.Sprintf("LeaderWorkerSet %s/%s worker Pod has invalid worker index %q (size=%d)", ns, lwsName, workerRaw, size),
			}, nil
		}
		expectedWorkerPod := fmt.Sprintf("%s-%d-%d", lwsName, groupIdx, workerIdx)
		if podName != expectedWorkerPod {
			return nil, &Decline{
				Reason:  ReasonOptInDeclined,
				Message: fmt.Sprintf("LeaderWorkerSet %s/%s worker Pod %q does not match expected %q", ns, lwsName, podName, expectedWorkerPod),
			}, nil
		}
		memberIdx = workerIdx
		tplAnns = workerAnns
		tplLabels = workerLabels
	default:
		return nil, &Decline{
			Reason:  ReasonOptInDeclined,
			Message: fmt.Sprintf("LeaderWorkerSet %s/%s Pod StatefulSet %q does not match group %d", ns, lwsName, sts.Name, groupIdx),
		}, nil
	}

	restartPolicy, _, _ := unstructured.NestedString(lws.Object, "spec", "leaderWorkerTemplate", "restartPolicy")
	// Upstream LeaderWorkerSet v1 defaults restartPolicy to RecreateGroupOnPodRestart;
	// only explicit None preserves surviving workers across a worker pod restart.
	survivorHold := strings.TrimSpace(restartPolicy) == "None"

	subdomain := lwsName
	subdomainPolicy, _, _ := unstructured.NestedString(lws.Object, "spec", "networkConfig", "subdomainPolicy")
	if strings.EqualFold(strings.TrimSpace(subdomainPolicy), "UniquePerReplica") {
		subdomain = fmt.Sprintf("%s-%d", lwsName, groupIdx)
	}

	groupSuffix := fmt.Sprintf("/group-%d", groupIdx)
	defaultWKey := fmt.Sprintf("%s/lws/%s%s", ns, lwsName, groupSuffix)
	wkey, wErr := resolveGangWKey(ns, defaultWKey, tplAnns, rootAnns)
	if wErr != nil {
		return nil, &Decline{Reason: ReasonConfigConflict, Message: wErr.Error()}, nil
	}
	if !strings.HasSuffix(wkey, groupSuffix) {
		wkey += groupSuffix
	}
	hasExplicitWKey := strings.TrimSpace(tplAnns[workload.AnnotationWorkloadKey]) != "" ||
		strings.TrimSpace(rootAnns[workload.AnnotationWorkloadKey]) != ""
	if hasExplicitWKey && len(wkey) > MaxExplicitWKeyBytes {
		return nil, &Decline{
			Reason: ReasonConfigConflict,
			Message: fmt.Sprintf("invalid %s: resolved length %d with %q exceeds %d-byte limit",
				workload.AnnotationWorkloadKey, len(wkey), groupSuffix, MaxExplicitWKeyBytes),
		}, nil
	}

	effLeaderSpec := workerSpecRaw
	effLeaderLabels := workerLabels
	effLeaderAnns := workerAnns
	if hasLeaderTpl {
		effLeaderSpec = leaderSpecRaw
		effLeaderLabels = leaderLabels
		effLeaderAnns = leaderAnns
	}
	fpEntries := []templateFingerprintEntry{
		{label: "leader:1", rawSpec: effLeaderSpec},
		{label: fmt.Sprintf("worker:%d", size-1), rawSpec: workerSpecRaw},
	}
	memberTemplates := []*corev1.Pod{
		memberTemplatePodFromUnstructured(ns, "leader", effLeaderLabels, effLeaderAnns, effLeaderSpec),
		memberTemplatePodFromUnstructured(ns, "worker", workerLabels, workerAnns, workerSpecRaw),
	}

	gCopy := groupIdx
	groupPodName := func(i int) string {
		if i == 0 {
			return fmt.Sprintf("%s-%d", lwsName, gCopy)
		}
		return fmt.Sprintf("%s-%d-%d", lwsName, gCopy, i)
	}
	return &Spec{
		ID:                  LWSGroupGangID(lws.GetUID(), gCopy),
		RootUID:             lws.GetUID(),
		GroupIndex:          &gCopy,
		WKey:                wkey,
		Namespace:           ns,
		RootKind:            workload.KindLWS,
		RootName:            lwsName,
		RootAnnotations:     rootAnns,
		TemplateAnnotations: tplAnns,
		RootLabels:          lws.GetLabels(),
		TemplateLabels:      tplLabels,
		Size:                size,
		Index:               memberIdx,
		SpecFingerprint:     computeUnstructuredTemplatesFingerprint(workload.KindLWS, workload.KindStatefulSet, fpEntries),
		Hostnames: func(i int) []string {
			if i < 0 || i >= size {
				return nil
			}
			return PodSubdomainHostnames(groupPodName(i), subdomain, ns, DefaultClusterDomain)
		},
		MemberIdentity: func(i int) (string, string) {
			if i < 0 || i >= size {
				return "", ""
			}
			pn := groupPodName(i)
			return workload.FixedPodMigrationName(workload.KindStatefulSet, pn), pn
		},
		MemberTemplateMetadata: func(i int) (map[string]string, map[string]string) {
			if i < 0 || i >= size {
				return nil, nil
			}
			if i == 0 {
				return effLeaderLabels, effLeaderAnns
			}
			return workerLabels, workerAnns
		},
		Stage:           func(int) int { return 0 },
		SurvivorHold:    survivorHold,
		Elastic:         false,
		MemberTemplates: memberTemplates,
	}, nil, nil
}

// RootState reads suspension and deletion state for one LeaderWorkerSet replica group.
// Scaling replicas to 0 (or below the group index) reports Suspended rather than Deleted so
// Kueue scale-to-0 suspend and preemption escalate cleanly instead of dropping the gang record.
func (LWSResolver) RootState(ctx context.Context, r Reader, s *Spec) (RootState, error) {
	if r == nil || s == nil {
		return RootState{}, nil
	}
	lws, err := r.GetLWS(ctx, s.Namespace, s.RootName, s.RootUID)
	if err != nil {
		if apierrors.IsNotFound(err) {
			return RootState{Exists: false, Deleted: true}, nil
		}
		return RootState{}, err
	}
	if lws == nil {
		return RootState{Exists: false, Deleted: true}, nil
	}
	if s.RootUID != "" && lws.GetUID() != "" && lws.GetUID() != s.RootUID {
		return RootState{Exists: false, Deleted: true}, nil
	}
	if s.GroupIndex != nil && s.ID != "" && lws.GetUID() != "" && LWSGroupGangID(lws.GetUID(), *s.GroupIndex) != s.ID {
		return RootState{Exists: false, Deleted: true}, nil
	}
	suspended, _, _ := unstructured.NestedBool(lws.Object, "spec", "suspend")
	if hasUnstructuredConditionTrue(lws, "Suspended") {
		suspended = true
	}
	replicas, hasRep, _ := unstructured.NestedInt64(lws.Object, "spec", "replicas")
	if !hasRep {
		replicas = 1
	}
	if replicas <= 0 || (s.GroupIndex != nil && int64(*s.GroupIndex) >= replicas) {
		suspended = true
	}
	return RootState{
		Exists:    true,
		Suspended: suspended,
		Deleted:   lws.GetDeletionTimestamp() != nil,
		Completed: false,
		Failed:    false,
	}, nil
}
