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

package gang

import (
	"context"
	"fmt"
	"strconv"
	"strings"

	batchv1 "k8s.io/api/batch/v1"
	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/utils/ptr"

	"github.com/gke-labs/hibernaut/pkg/workload"
)

const jobCompletionIndexAnn = "batch.kubernetes.io/job-completion-index"

// IndexedJobResolver enrolls batch/v1 Indexed Jobs with completions == parallelism >= 2.
type IndexedJobResolver struct{}

// Kind returns the workload kind handled by IndexedJobResolver.
func (IndexedJobResolver) Kind() string { return workload.KindJob }

// Match reports whether pod is directly controlled by a batch/v1 Job.
func (IndexedJobResolver) Match(pod *corev1.Pod) bool {
	if pod == nil {
		return false
	}
	owner := metav1.GetControllerOfNoCopy(pod)
	return owner != nil && owner.Kind == workload.KindJob && strings.HasPrefix(owner.APIVersion, "batch/")
}

// Resolve inspects pod's owning batch/v1 Indexed Job and returns its gang Spec or a Decline.
func (IndexedJobResolver) Resolve(ctx context.Context, r Reader, pod *corev1.Pod) (*Spec, *Decline, error) {
	if pod == nil || r == nil {
		return nil, &Decline{Reason: ReasonOptInDeclined, Message: "missing pod or reader", NonMember: true}, nil
	}
	owner := metav1.GetControllerOfNoCopy(pod)
	if owner == nil || owner.Kind != workload.KindJob {
		return nil, &Decline{Reason: ReasonOptInDeclined, Message: "pod is not owned by a Job", NonMember: true}, nil
	}
	ns := strings.TrimSpace(pod.Namespace)
	job, err := r.GetJob(ctx, ns, owner.Name, owner.UID)
	if err != nil {
		return nil, nil, fmt.Errorf("get owning Job %s/%s: %w", ns, owner.Name, err)
	}
	if job == nil || (owner.UID != "" && job.UID != "" && job.UID != owner.UID) {
		return nil, &Decline{Reason: ReasonOptInDeclined, Message: "owning Job UID mismatch", NonMember: true}, nil
	}
	if !IsMultiNodeOptedIn(pod.Annotations, job.Spec.Template.Annotations, job.Annotations) {
		return nil, &Decline{Reason: ReasonOptInDeclined, Message: "multi-node opt-in not set", NonMember: true}, nil
	}
	if HasIndependentTasks(pod.Annotations, job.Spec.Template.Annotations, job.Annotations) {
		return nil, &Decline{
			Reason:  ReasonConfigConflict,
			Message: fmt.Sprintf("Job %s/%s sets both %s=true and %s=true; refusing multi-node enrollment", ns, job.Name, AnnMultiNode, AnnIndependentTasks),
		}, nil
	}
	isIndexed := job.Spec.CompletionMode != nil && *job.Spec.CompletionMode == batchv1.IndexedCompletion
	if !isIndexed {
		return nil, &Decline{
			Reason:  ReasonOptInDeclined,
			Message: fmt.Sprintf("Job %s/%s sets %s=true but spec.completionMode is not Indexed", ns, job.Name, AnnMultiNode),
		}, nil
	}
	parallelism := int(ptr.Deref(job.Spec.Parallelism, 1))
	completions := int(ptr.Deref(job.Spec.Completions, 1))
	if parallelism < 2 || completions != parallelism {
		return nil, &Decline{
			Reason:  ReasonOptInDeclined,
			Message: fmt.Sprintf("Job %s/%s requires completions == parallelism >= 2 for multi-node (got completions=%d, parallelism=%d)", ns, job.Name, completions, parallelism),
		}, nil
	}
	idxRaw := strings.TrimSpace(pod.Annotations[jobCompletionIndexAnn])
	if idxRaw == "" && pod.Labels != nil {
		idxRaw = strings.TrimSpace(pod.Labels[jobCompletionIndexAnn])
	}
	idx, convErr := strconv.Atoi(idxRaw)
	if convErr != nil || idx < 0 || idx >= completions {
		return nil, &Decline{
			Reason:  ReasonOptInDeclined,
			Message: fmt.Sprintf("Job %s/%s Pod has invalid %s=%q (size=%d)", ns, job.Name, jobCompletionIndexAnn, idxRaw, completions),
		}, nil
	}

	wkey, wErr := resolveGangWKey(ns, ns+"/"+job.Name, job.Spec.Template.Annotations, job.Annotations)
	if wErr != nil {
		return nil, &Decline{Reason: ReasonConfigConflict, Message: wErr.Error()}, nil
	}

	subdomain := strings.TrimSpace(job.Spec.Template.Spec.Subdomain)
	var warnings []string
	if subdomain == "" {
		warnings = append(warnings, fmt.Sprintf("Indexed Job %s/%s omits spec.template.spec.subdomain; hostAliases emit short names (%s-<i>) only, so set a headless Service subdomain for FQDN rendezvous", ns, job.Name, job.Name))
	}
	jobName := job.Name
	return &Spec{
		ID:                  job.UID,
		WKey:                wkey,
		Namespace:           ns,
		RootKind:            workload.KindJob,
		RootName:            jobName,
		RootAnnotations:     job.Annotations,
		TemplateAnnotations: job.Spec.Template.Annotations,
		RootLabels:          job.Labels,
		TemplateLabels:      job.Spec.Template.Labels,
		Size:                completions,
		Index:               idx,
		Hostnames: func(i int) []string {
			return IndexedJobHostnames(jobName, subdomain, ns, DefaultClusterDomain, i)
		},
		Stage:        func(int) int { return 0 },
		SurvivorHold: true,
		Elastic:      false,
		MemberTemplates: []*corev1.Pod{{
			ObjectMeta: metav1.ObjectMeta{
				Namespace:   ns,
				Name:        jobName,
				Labels:      job.Spec.Template.Labels,
				Annotations: job.Spec.Template.Annotations,
			},
			Spec: job.Spec.Template.Spec,
		}},
		Warnings: warnings,
	}, nil, nil
}

// RootState reads suspension, deletion, and completion state for the Indexed Job.
func (IndexedJobResolver) RootState(ctx context.Context, r Reader, s *Spec) (RootState, error) {
	if r == nil || s == nil {
		return RootState{}, nil
	}
	job, err := r.GetJob(ctx, s.Namespace, s.RootName, s.ID)
	if err != nil {
		if apierrors.IsNotFound(err) {
			return RootState{Exists: false, Deleted: true}, nil
		}
		return RootState{}, err
	}
	if job == nil || (s.ID != "" && job.UID != "" && job.UID != s.ID) {
		return RootState{Exists: false, Deleted: true}, nil
	}
	completions := ptr.Deref(job.Spec.Completions, 1)
	completed := completions > 0 && job.Status.Succeeded >= completions
	failed := false
	for _, cond := range job.Status.Conditions {
		if cond.Type == batchv1.JobComplete && cond.Status == corev1.ConditionTrue {
			completed = true
		}
		if cond.Type == batchv1.JobFailed && cond.Status == corev1.ConditionTrue {
			failed = true
		}
	}
	return RootState{
		Exists:    true,
		Suspended: ptr.Deref(job.Spec.Suspend, false),
		Deleted:   job.DeletionTimestamp != nil,
		Completed: completed,
		Failed:    failed,
	}, nil
}
