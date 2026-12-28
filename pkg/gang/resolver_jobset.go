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
	"strconv"
	"strings"

	batchv1 "k8s.io/api/batch/v1"
	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/types"

	"github.com/gke-labs/hibernaut/pkg/workload"
)

const (
	jobSetAPIGroupPrefix   = "jobset.x-k8s.io/"
	trainJobAPIGroupPrefix = "trainer.kubeflow.org/"
)

// JobSetResolver enrolls jobset.x-k8s.io/v1alpha2 JobSets not owned by a TrainJob.
type JobSetResolver struct{}

// Kind returns the workload kind handled by JobSetResolver.
func (JobSetResolver) Kind() string { return workload.KindJobSet }

// Match reports whether pod carries the JobSet name label and a matching controller owner.
func (JobSetResolver) Match(pod *corev1.Pod) bool {
	return isJobSetLabeledPod(pod)
}

func isJobSetLabeledPod(pod *corev1.Pod) bool {
	if pod == nil || pod.Labels == nil {
		return false
	}
	if strings.TrimSpace(pod.Labels[workload.LabelJobSetName]) == "" {
		return false
	}
	owner := metav1.GetControllerOfNoCopy(pod)
	if owner == nil {
		return false
	}
	if owner.Kind == workload.KindJob && strings.HasPrefix(owner.APIVersion, "batch/") {
		return true
	}
	return owner.Kind == workload.KindJobSet && strings.HasPrefix(owner.APIVersion, jobSetAPIGroupPrefix)
}

// Resolve inspects pod's owning Job -> JobSet chain and returns its gang Spec or a Decline.
func (JobSetResolver) Resolve(ctx context.Context, r Reader, pod *corev1.Pod) (*Spec, *Decline, error) {
	if pod == nil || r == nil {
		return nil, &Decline{Reason: ReasonOptInDeclined, Message: "missing pod or reader", NonMember: true}, nil
	}
	js, childJobName, decline, err := loadOwningJobSet(ctx, r, pod)
	if err != nil || decline != nil {
		return nil, decline, err
	}
	if _, ownedByTrainJob := findControllerOwnerRef(js, workload.KindTrainJob, trainJobAPIGroupPrefix); ownedByTrainJob {
		return nil, &Decline{Reason: ReasonOptInDeclined, Message: "JobSet is controlled by a TrainJob", NonMember: true}, nil
	}
	ns := strings.TrimSpace(pod.Namespace)
	defaultWKey := ns + "/jobset/" + js.GetName()
	return resolveJobSetGraph(js, childJobName, workload.KindJobSet, js.GetName(), js.GetUID(), js.GetLabels(), js.GetAnnotations(), defaultWKey, pod)
}

// RootState reads suspension, deletion, and completion state for the JobSet.
func (JobSetResolver) RootState(ctx context.Context, r Reader, s *Spec) (RootState, error) {
	if r == nil || s == nil {
		return RootState{}, nil
	}
	wantUID := s.EffectiveRootUID()
	js, err := r.GetJobSet(ctx, s.Namespace, s.RootName, wantUID)
	if err != nil {
		if apierrors.IsNotFound(err) {
			return RootState{Exists: false, Deleted: true}, nil
		}
		return RootState{}, err
	}
	if js == nil || (wantUID != "" && js.GetUID() != "" && js.GetUID() != wantUID) {
		return RootState{Exists: false, Deleted: true}, nil
	}
	suspended, _, _ := unstructured.NestedBool(js.Object, "spec", "suspend")
	if hasUnstructuredConditionTrue(js, "Suspended") {
		suspended = true
	}
	termState, _, _ := unstructured.NestedString(js.Object, "status", "terminalState")
	completed := termState == "Completed" || hasUnstructuredConditionTrue(js, "Completed")
	failed := termState == "Failed" || hasUnstructuredConditionTrue(js, "Failed")
	return RootState{
		Exists:    true,
		Suspended: suspended,
		Deleted:   js.GetDeletionTimestamp() != nil,
		Completed: completed,
		Failed:    failed,
	}, nil
}

func loadOwningJobSet(ctx context.Context, r Reader, pod *corev1.Pod) (*unstructured.Unstructured, string, *Decline, error) {
	ns := strings.TrimSpace(pod.Namespace)
	jsName := strings.TrimSpace(pod.Labels[workload.LabelJobSetName])
	if jsName == "" {
		return nil, "", &Decline{Reason: ReasonOptInDeclined, Message: "pod is missing JobSet label", NonMember: true}, nil
	}
	owner := metav1.GetControllerOfNoCopy(pod)
	if owner == nil {
		return nil, "", &Decline{Reason: ReasonOptInDeclined, Message: "pod has no controller owner", NonMember: true}, nil
	}
	var (
		childJobName string
		wantJSUID    types.UID
	)
	switch owner.Kind {
	case workload.KindJob:
		if !strings.HasPrefix(owner.APIVersion, "batch/") {
			return nil, "", &Decline{Reason: ReasonOptInDeclined, Message: "pod controller Job has unexpected apiVersion", NonMember: true}, nil
		}
		job, err := r.GetJob(ctx, ns, owner.Name, owner.UID)
		if err != nil {
			return nil, "", nil, fmt.Errorf("get JobSet child Job %s/%s: %w", ns, owner.Name, err)
		}
		if job == nil || (owner.UID != "" && job.UID != "" && job.UID != owner.UID) {
			return nil, "", &Decline{Reason: ReasonOptInDeclined, Message: "owning child Job UID mismatch", NonMember: true}, nil
		}
		jsRef, hasJS := findControllerOwnerRefFromMeta(job.OwnerReferences, workload.KindJobSet, jobSetAPIGroupPrefix)
		if !hasJS || jsRef.Name != jsName {
			return nil, "", &Decline{Reason: ReasonOptInDeclined, Message: fmt.Sprintf("child Job %s/%s is not controlled by JobSet %q", ns, job.Name, jsName), NonMember: true}, nil
		}
		childJobName = job.Name
		wantJSUID = jsRef.UID
	case workload.KindJobSet:
		if !strings.HasPrefix(owner.APIVersion, jobSetAPIGroupPrefix) || owner.Name != jsName {
			return nil, "", &Decline{Reason: ReasonOptInDeclined, Message: "pod controller JobSet mismatch", NonMember: true}, nil
		}
		wantJSUID = owner.UID
	default:
		return nil, "", &Decline{Reason: ReasonOptInDeclined, Message: "pod is not owned by a JobSet", NonMember: true}, nil
	}

	js, err := r.GetJobSet(ctx, ns, jsName, wantJSUID)
	if err != nil {
		return nil, "", nil, fmt.Errorf("get owning JobSet %s/%s: %w", ns, jsName, err)
	}
	if js == nil || (wantJSUID != "" && js.GetUID() != "" && js.GetUID() != wantJSUID) {
		return nil, "", &Decline{Reason: ReasonOptInDeclined, Message: "owning JobSet UID mismatch", NonMember: true}, nil
	}
	return js, childJobName, nil, nil
}

type jobSetMemberSlot struct {
	repName string
	jobIdx  int
	compIdx int
}

type parsedReplicatedJob struct {
	name          string
	replicas      int
	hasRep        bool
	parallelism   int
	completions   int
	hasComp       bool
	compMode      string
	rjAnns        map[string]string
	podLabels     map[string]string
	podAnns       map[string]string
	podSpecRaw    map[string]interface{}
	explicitOptIn bool
	explicitOff   bool
	optedIn       bool
	indep         bool
	completeDep   []string
}

func parseJobSetReplicatedJobs(js *unstructured.Unstructured, rootAnns map[string]string) ([]parsedReplicatedJob, map[string]int, map[string]bool, error) {
	repJobs, _, _ := unstructured.NestedSlice(js.Object, "spec", "replicatedJobs")
	jsAnns := js.GetAnnotations()
	rootOptIn := IsMultiNodeOptedIn(rootAnns, jsAnns)
	rootIndep := HasIndependentTasks(rootAnns, jsAnns)
	parsed := make([]parsedReplicatedJob, 0, len(repJobs))
	byName := make(map[string]int, len(repJobs))
	for _, rawRJ := range repJobs {
		rj, ok := rawRJ.(map[string]interface{})
		if !ok {
			return nil, nil, nil, fmt.Errorf("invalid replicatedJob entry in JobSet %s", js.GetName())
		}
		name, _ := rj["name"].(string)
		name = strings.TrimSpace(name)
		if name == "" {
			return nil, nil, nil, fmt.Errorf("JobSet %s has a replicatedJob with empty name", js.GetName())
		}
		if _, dup := byName[name]; dup {
			return nil, nil, nil, fmt.Errorf("JobSet %s has duplicate replicatedJob %q", js.GetName(), name)
		}
		rep64, hasRep, _ := unstructured.NestedInt64(rj, "replicas")
		replicas := int(rep64)
		if !hasRep {
			replicas = 1
		}
		par64, hasPar, _ := unstructured.NestedInt64(rj, "template", "spec", "parallelism")
		parallelism := int(par64)
		if !hasPar {
			parallelism = 1
		}
		comp64, hasComp, _ := unstructured.NestedInt64(rj, "template", "spec", "completions")
		completions := int(comp64)
		if !hasComp {
			completions = 1
		}
		compMode, _, _ := unstructured.NestedString(rj, "template", "spec", "completionMode")
		rjAnns, _, _ := unstructured.NestedStringMap(rj, "template", "metadata", "annotations")
		podLabels, _, _ := unstructured.NestedStringMap(rj, "template", "spec", "template", "metadata", "labels")
		podAnns, _, _ := unstructured.NestedStringMap(rj, "template", "spec", "template", "metadata", "annotations")
		podSpecRaw, _, _ := unstructured.NestedMap(rj, "template", "spec", "template", "spec")

		explicitOff := isMultiNodeExplicitlyDisabled(podAnns, rjAnns)
		explicitOptIn := !explicitOff && IsMultiNodeOptedIn(rjAnns, podAnns)
		indep := rootIndep || HasIndependentTasks(rjAnns, podAnns)

		var completeDeps []string
		var nonCompleteDeps map[string]bool
		rawDeps, _, _ := unstructured.NestedSlice(rj, "dependsOn")
		for _, rawDep := range rawDeps {
			dep, ok := rawDep.(map[string]interface{})
			if !ok {
				continue
			}
			depName := strings.TrimSpace(stringField(dep, "name"))
			depStatus := strings.TrimSpace(stringField(dep, "status"))
			if depName == "" {
				continue
			}
			if strings.EqualFold(depStatus, "Complete") {
				completeDeps = append(completeDeps, depName)
			} else {
				if nonCompleteDeps == nil {
					nonCompleteDeps = make(map[string]bool)
				}
				nonCompleteDeps[depName] = true
			}
		}
		if len(nonCompleteDeps) > 0 && len(completeDeps) > 0 {
			filtered := completeDeps[:0]
			for _, depName := range completeDeps {
				if !nonCompleteDeps[depName] {
					filtered = append(filtered, depName)
				}
			}
			completeDeps = filtered
		}

		byName[name] = len(parsed)
		parsed = append(parsed, parsedReplicatedJob{
			name:          name,
			replicas:      replicas,
			hasRep:        hasRep,
			parallelism:   parallelism,
			completions:   completions,
			hasComp:       hasComp,
			compMode:      strings.TrimSpace(compMode),
			rjAnns:        rjAnns,
			podLabels:     podLabels,
			podAnns:       podAnns,
			podSpecRaw:    podSpecRaw,
			explicitOptIn: explicitOptIn,
			explicitOff:   explicitOff,
			indep:         indep,
			completeDep:   completeDeps,
		})
	}
	prereqs := completePrereqNames(parsed, byName, rootOptIn)
	for i := range parsed {
		if parsed[i].explicitOff {
			continue
		}
		if parsed[i].explicitOptIn || (rootOptIn && !prereqs[parsed[i].name]) {
			parsed[i].optedIn = true
		}
	}
	return parsed, byName, prereqs, nil
}

// completePrereqNames returns replicatedJob names reachable strictly through one or more
// dependsOn(status: Complete) edges starting from candidate opted-in replicatedJobs, computed
// before root-level multi-node inheritance so initializer stages are never auto-enrolled.
func completePrereqNames(rjs []parsedReplicatedJob, byName map[string]int, rootOptIn bool) map[string]bool {
	prereqs := make(map[string]bool)
	queue := make([]string, 0, len(rjs))
	for _, rj := range rjs {
		if rj.explicitOptIn || (rootOptIn && !rj.explicitOff) {
			queue = append(queue, rj.completeDep...)
		}
	}
	for len(queue) > 0 {
		cur := queue[0]
		queue = queue[1:]
		if prereqs[cur] {
			continue
		}
		idx, ok := byName[cur]
		if !ok {
			continue
		}
		prereqs[cur] = true
		queue = append(queue, rjs[idx].completeDep...)
	}
	return prereqs
}

// JobSetOptedInReplicatedJobs returns the set of opted-in replicatedJob names for a multi-node
// JobSet (or nil when the JobSet does not enroll any replicatedJob in multi-node mode).
func JobSetOptedInReplicatedJobs(js *unstructured.Unstructured, rootAnns map[string]string) map[string]bool {
	if js == nil {
		return nil
	}
	rjs, _, prereqs, err := parseJobSetReplicatedJobs(js, rootAnns)
	if err != nil {
		return nil
	}
	opted := make(map[string]bool)
	for _, rj := range rjs {
		if prereqs[rj.name] && rj.explicitOptIn {
			return nil
		}
		if rj.optedIn && !rj.indep {
			opted[rj.name] = true
		}
	}
	if len(opted) == 0 {
		return nil
	}
	totalSlots := 0
	for _, rj := range rjs {
		if rj.optedIn {
			if rj.indep || rj.replicas <= 0 || rj.parallelism <= 0 || rj.completions != rj.parallelism {
				return nil
			}
			if rj.completions > 1 && !strings.EqualFold(rj.compMode, string(batchv1.IndexedCompletion)) {
				return nil
			}
			rem := MaxGangSize - totalSlots
			if rj.replicas > rem || rj.completions > rem/rj.replicas {
				return nil
			}
			totalSlots += rj.replicas * rj.completions
		} else if !prereqs[rj.name] {
			return nil
		}
	}
	if totalSlots < 2 || totalSlots > MaxGangSize {
		return nil
	}
	return opted
}

// JobSetHasIndependentTasksConflict reports whether any multi-node opted-in
// replicatedJob in js (including rootAnns from an owning TrainJob) also sets
// independent-tasks=true, returning the first conflicting replicatedJob name.
func JobSetHasIndependentTasksConflict(js *unstructured.Unstructured, rootAnns map[string]string) (bool, string) {
	if js == nil {
		return false, ""
	}
	rjs, _, prereqs, err := parseJobSetReplicatedJobs(js, rootAnns)
	if err != nil {
		return false, ""
	}
	for _, rj := range rjs {
		if prereqs[rj.name] {
			continue
		}
		if rj.optedIn && rj.indep {
			return true, rj.name
		}
	}
	return false, ""
}

func resolveJobSetGraph(
	js *unstructured.Unstructured,
	childJobName string,
	rootKind, rootName string,
	rootUID types.UID,
	rootLabels, rootAnns map[string]string,
	defaultWKey string,
	pod *corev1.Pod,
) (*Spec, *Decline, error) {
	ns := strings.TrimSpace(pod.Namespace)
	rjs, byName, prereqs, parseErr := parseJobSetReplicatedJobs(js, rootAnns)
	if parseErr != nil {
		return nil, &Decline{Reason: ReasonOptInDeclined, Message: parseErr.Error()}, nil
	}
	anyOptIn := false
	for _, rj := range rjs {
		if rj.optedIn {
			anyOptIn = true
			break
		}
	}
	if !anyOptIn {
		if IsMultiNodeOptedIn(pod.Annotations) {
			return nil, &Decline{
				Reason:  ReasonOptInDeclined,
				Message: fmt.Sprintf("%s %s/%s requires %s=true on the workload or replicatedJob template", rootKind, ns, rootName, AnnMultiNode),
			}, nil
		}
		return nil, &Decline{Reason: ReasonOptInDeclined, Message: "multi-node opt-in not set", NonMember: true}, nil
	}

	var (
		slots           []jobSetMemberSlot
		fpEntries       []templateFingerprintEntry
		memberTemplates []*corev1.Pod
	)
	for _, rj := range rjs {
		if prereqs[rj.name] {
			if rj.explicitOptIn {
				return nil, &Decline{
					Reason:  ReasonConfigConflict,
					Message: fmt.Sprintf("%s %s/%s replicatedJob %q is a dependsOn(Complete) prerequisite and cannot explicitly set %s=true", rootKind, ns, rootName, rj.name, AnnMultiNode),
				}, nil
			}
			continue
		}
		if !rj.optedIn {
			return nil, &Decline{
				Reason:  ReasonOptInDeclined,
				Message: fmt.Sprintf("%s %s/%s has non-opted-in replicatedJob %q that is not a dependsOn(Complete) prerequisite of an opted-in replicatedJob", rootKind, ns, rootName, rj.name),
			}, nil
		}
		if rj.indep {
			return nil, &Decline{
				Reason:  ReasonConfigConflict,
				Message: fmt.Sprintf("%s %s/%s replicatedJob %q sets both %s=true and %s=true; refusing multi-node enrollment", rootKind, ns, rootName, rj.name, AnnMultiNode, AnnIndependentTasks),
			}, nil
		}
		if rj.replicas <= 0 {
			return nil, &Decline{
				Reason:  ReasonOptInDeclined,
				Message: fmt.Sprintf("%s %s/%s replicatedJob %q requires replicas > 0 for multi-node (got %d)", rootKind, ns, rootName, rj.name, rj.replicas),
			}, nil
		}
		if rj.parallelism <= 0 || rj.completions != rj.parallelism {
			return nil, &Decline{
				Reason:  ReasonOptInDeclined,
				Message: fmt.Sprintf("%s %s/%s replicatedJob %q requires completions == parallelism > 0 (got completions=%d, parallelism=%d)", rootKind, ns, rootName, rj.name, rj.completions, rj.parallelism),
			}, nil
		}
		if rj.completions > 1 && !strings.EqualFold(rj.compMode, string(batchv1.IndexedCompletion)) {
			return nil, &Decline{
				Reason:  ReasonOptInDeclined,
				Message: fmt.Sprintf("%s %s/%s replicatedJob %q with completions=%d requires completionMode=Indexed", rootKind, ns, rootName, rj.name, rj.completions),
			}, nil
		}
		rem := MaxGangSize - len(slots)
		if rj.replicas > rem || rj.completions > rem/rj.replicas {
			return nil, &Decline{
				Reason:  ReasonOptInDeclined,
				Message: fmt.Sprintf("%s %s/%s exceeds maximum supported gang size %d", rootKind, ns, rootName, MaxGangSize),
			}, nil
		}
		for j := 0; j < rj.replicas; j++ {
			for c := 0; c < rj.completions; c++ {
				slots = append(slots, jobSetMemberSlot{repName: rj.name, jobIdx: j, compIdx: c})
			}
		}
		fpEntries = append(fpEntries, templateFingerprintEntry{
			label:   fmt.Sprintf("%s:%d:%d", rj.name, rj.replicas, rj.completions),
			rawSpec: rj.podSpecRaw,
		})
		memberTemplates = append(memberTemplates, memberTemplatePodFromUnstructured(ns, rj.name, rj.podLabels, rj.podAnns, rj.podSpecRaw))
	}

	repName := strings.TrimSpace(pod.Labels[workload.LabelReplicatedJobName])
	rjIdx, ok := byName[repName]
	if !ok {
		return nil, &Decline{
			Reason:  ReasonOptInDeclined,
			Message: fmt.Sprintf("%s %s/%s Pod has unknown replicatedJob %q", rootKind, ns, rootName, repName),
		}, nil
	}
	podRJ := rjs[rjIdx]
	if !podRJ.optedIn && prereqs[podRJ.name] {
		return nil, &Decline{
			Reason:    ReasonOptInDeclined,
			Message:   fmt.Sprintf("%s %s/%s replicatedJob %q is a non-opted-in Complete prerequisite", rootKind, ns, rootName, podRJ.name),
			NonMember: true,
		}, nil
	}
	if HasIndependentTasks(pod.Annotations) {
		return nil, &Decline{
			Reason:  ReasonConfigConflict,
			Message: fmt.Sprintf("%s %s/%s Pod sets both %s=true and %s=true; refusing multi-node enrollment", rootKind, ns, rootName, AnnMultiNode, AnnIndependentTasks),
		}, nil
	}
	if len(slots) < 2 {
		return nil, &Decline{
			Reason:  ReasonOptInDeclined,
			Message: fmt.Sprintf("%s %s/%s requires at least 2 gang Pods across opted-in replicatedJobs (got %d)", rootKind, ns, rootName, len(slots)),
		}, nil
	}

	jobIdxRaw := strings.TrimSpace(pod.Labels[workload.LabelJobIndex])
	jobIdx, err := strconv.Atoi(jobIdxRaw)
	if err != nil || jobIdx < 0 || jobIdx >= podRJ.replicas {
		return nil, &Decline{
			Reason:  ReasonOptInDeclined,
			Message: fmt.Sprintf("%s %s/%s Pod has invalid %s=%q for replicatedJob %q (replicas=%d)", rootKind, ns, rootName, workload.LabelJobIndex, jobIdxRaw, podRJ.name, podRJ.replicas),
		}, nil
	}
	jsName := js.GetName()
	expectedJobName := fmt.Sprintf("%s-%s-%d", jsName, podRJ.name, jobIdx)
	if childJobName != "" && childJobName != expectedJobName {
		return nil, &Decline{
			Reason:  ReasonOptInDeclined,
			Message: fmt.Sprintf("%s %s/%s Pod child Job %q does not match expected %q", rootKind, ns, rootName, childJobName, expectedJobName),
		}, nil
	}

	compIdx := 0
	compIdxRaw := strings.TrimSpace(pod.Annotations[jobCompletionIndexAnn])
	if compIdxRaw == "" {
		compIdxRaw = strings.TrimSpace(pod.Labels[jobCompletionIndexAnn])
	}
	if compIdxRaw != "" || podRJ.completions > 1 {
		parsedComp, cErr := strconv.Atoi(compIdxRaw)
		if cErr != nil || parsedComp < 0 || parsedComp >= podRJ.completions {
			return nil, &Decline{
				Reason:  ReasonOptInDeclined,
				Message: fmt.Sprintf("%s %s/%s Pod has invalid %s=%q (completions=%d)", rootKind, ns, rootName, jobCompletionIndexAnn, compIdxRaw, podRJ.completions),
			}, nil
		}
		compIdx = parsedComp
	}

	memberIdx := -1
	for i, sl := range slots {
		if sl.repName == podRJ.name && sl.jobIdx == jobIdx && sl.compIdx == compIdx {
			memberIdx = i
			break
		}
	}
	if memberIdx < 0 {
		return nil, &Decline{
			Reason:  ReasonOptInDeclined,
			Message: fmt.Sprintf("%s %s/%s Pod (%s/%d/%d) not mapped to a gang slot", rootKind, ns, rootName, podRJ.name, jobIdx, compIdx),
		}, nil
	}

	mergedRootAnns := mergeAnnotations(js.GetAnnotations(), rootAnns)
	mergedRootLabels := mergeAnnotations(js.GetLabels(), rootLabels)
	mergedTplAnns := mergeAnnotations(podRJ.rjAnns, podRJ.podAnns)
	wkey, wErr := resolveGangWKey(ns, defaultWKey, mergedTplAnns, mergedRootAnns)
	if wErr != nil {
		return nil, &Decline{Reason: ReasonConfigConflict, Message: wErr.Error()}, nil
	}

	subdomain, _, _ := unstructured.NestedString(js.Object, "spec", "network", "subdomain")
	subdomain = cmp.Or(strings.TrimSpace(subdomain), jsName)
	var warnings []string
	if enableDNS, hasEnableDNS, _ := unstructured.NestedBool(js.Object, "spec", "network", "enableDNSHostnames"); hasEnableDNS && !enableDNS {
		subdomain = ""
		warnings = append(warnings, fmt.Sprintf("%s %s/%s sets spec.network.enableDNSHostnames=false; hostAliases emit short names only", rootKind, ns, rootName))
	}

	spec := &Spec{
		ID:                  rootUID,
		RootUID:             rootUID,
		WKey:                wkey,
		Namespace:           ns,
		RootKind:            rootKind,
		RootName:            rootName,
		RootAnnotations:     mergedRootAnns,
		TemplateAnnotations: mergedTplAnns,
		RootLabels:          mergedRootLabels,
		TemplateLabels:      podRJ.podLabels,
		Size:                len(slots),
		Index:               memberIdx,
		SpecFingerprint:     computeUnstructuredTemplatesFingerprint(rootKind, workload.KindJobSet, fpEntries),
		Hostnames: func(i int) []string {
			if i < 0 || i >= len(slots) {
				return nil
			}
			sl := slots[i]
			short := fmt.Sprintf("%s-%s-%d-%d", jsName, sl.repName, sl.jobIdx, sl.compIdx)
			return PodSubdomainHostnames(short, subdomain, ns, DefaultClusterDomain)
		},
		MemberIdentity: func(i int) (string, string) {
			if i < 0 || i >= len(slots) {
				return "", ""
			}
			sl := slots[i]
			smName := workload.ReplicaMigrationName(workload.KindJobSet, jsName, sl.repName, sl.jobIdx, sl.compIdx)
			repKey := fmt.Sprintf("%s-%d", sl.repName, sl.jobIdx)
			if sl.compIdx > 0 {
				repKey = fmt.Sprintf("%s-%d", repKey, sl.compIdx)
			}
			return smName, repKey
		},
		MemberTemplateMetadata: func(i int) (map[string]string, map[string]string) {
			if i < 0 || i >= len(slots) {
				return nil, nil
			}
			idx, exists := byName[slots[i].repName]
			if !exists {
				return nil, nil
			}
			rj := rjs[idx]
			return rj.podLabels, mergeAnnotations(rj.rjAnns, rj.podAnns)
		},
		Stage:           func(int) int { return 0 },
		SurvivorHold:    true,
		Elastic:         false,
		MemberTemplates: memberTemplates,
		Warnings:        warnings,
	}
	if rootKind == workload.KindTrainJob {
		spec.ChildRootName = jsName
		spec.ChildRootUID = js.GetUID()
	}
	return spec, nil, nil
}
