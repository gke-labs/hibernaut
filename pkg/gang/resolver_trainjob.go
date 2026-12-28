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
	"fmt"
	"strings"

	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"

	"github.com/gke-labs/hibernaut/pkg/workload"
)

// TrainJobResolver enrolls Kubeflow Trainer v2 (trainer.kubeflow.org/v1alpha1) TrainJobs.
// It must be registered before JobSetResolver because each TrainJob creates a child JobSet.
type TrainJobResolver struct{}

// Kind returns the workload kind handled by TrainJobResolver.
func (TrainJobResolver) Kind() string { return workload.KindTrainJob }

// Match reports whether pod carries JobSet labels with a matching controller owner.
// Standalone JobSets not controlled by a TrainJob fall through in Resolve via (nil, nil, nil).
func (TrainJobResolver) Match(pod *corev1.Pod) bool {
	return isJobSetLabeledPod(pod)
}

// IsTrainJobSuspended reports whether tj signals suspension via spec.suspend or a Suspended condition.
func IsTrainJobSuspended(tj *unstructured.Unstructured) bool {
	if tj == nil {
		return false
	}
	if suspended, _, _ := unstructured.NestedBool(tj.Object, "spec", "suspend"); suspended {
		return true
	}
	return hasUnstructuredConditionTrue(tj, "Suspended")
}

// TrainJobTemplateEnabled reports whether a Kubeflow Trainer v2 TrainJob carries labelKey="true"
// on spec.labels, any spec.podTemplateOverrides entry, or any spec.runtimePatches Pod template.
func TrainJobTemplateEnabled(u *unstructured.Unstructured, labelKey string) bool {
	if u == nil || labelKey == "" {
		return false
	}
	if lbls, _, _ := unstructured.NestedStringMap(u.Object, "spec", "labels"); lbls[labelKey] == "true" {
		return true
	}
	if overrides, _, _ := unstructured.NestedSlice(u.Object, "spec", "podTemplateOverrides"); len(overrides) > 0 {
		for _, raw := range overrides {
			m, ok := raw.(map[string]interface{})
			if !ok {
				continue
			}
			if lbls, _, _ := unstructured.NestedStringMap(m, "metadata", "labels"); lbls[labelKey] == "true" {
				return true
			}
		}
	}
	if patches, _, _ := unstructured.NestedSlice(u.Object, "spec", "runtimePatches"); len(patches) > 0 {
		for _, raw := range patches {
			m, ok := raw.(map[string]interface{})
			if !ok {
				continue
			}
			if lbls, _, _ := unstructured.NestedStringMap(m, "trainingRuntimeSpec", "template", "metadata", "labels"); lbls[labelKey] == "true" {
				return true
			}
			rjs, _, _ := unstructured.NestedSlice(m, "trainingRuntimeSpec", "template", "spec", "replicatedJobs")
			for _, rawRJ := range rjs {
				rj, ok := rawRJ.(map[string]interface{})
				if !ok {
					continue
				}
				if lbls, _, _ := unstructured.NestedStringMap(rj, "template", "spec", "template", "metadata", "labels"); lbls[labelKey] == "true" {
					return true
				}
			}
		}
	}
	return false
}

// Resolve walks pod -> child Job -> child JobSet -> TrainJob. When the JobSet has no controller
// OwnerReference to a TrainJob, it returns (nil, nil, nil) so Registry.Resolve falls through to JobSetResolver.
func (TrainJobResolver) Resolve(ctx context.Context, r Reader, pod *corev1.Pod) (*Spec, *Decline, error) {
	if pod == nil || r == nil {
		return nil, &Decline{Reason: ReasonOptInDeclined, Message: "missing pod or reader", NonMember: true}, nil
	}
	js, childJobName, decline, err := loadOwningJobSet(ctx, r, pod)
	if err != nil || decline != nil {
		return nil, decline, err
	}
	tjRef, ownedByTrainJob := findControllerOwnerRef(js, workload.KindTrainJob, trainJobAPIGroupPrefix)
	if !ownedByTrainJob {
		return nil, nil, nil
	}
	ns := strings.TrimSpace(pod.Namespace)
	tj, err := r.GetTrainJob(ctx, ns, tjRef.Name, tjRef.UID)
	if err != nil {
		return nil, nil, fmt.Errorf("get owning TrainJob %s/%s: %w", ns, tjRef.Name, err)
	}
	if tj == nil || (tjRef.UID != "" && tj.GetUID() != "" && tj.GetUID() != tjRef.UID) {
		return nil, &Decline{Reason: ReasonOptInDeclined, Message: "owning TrainJob UID mismatch", NonMember: true}, nil
	}
	defaultWKey := ns + "/trainjob/" + tj.GetName()
	return resolveJobSetGraph(js, childJobName, workload.KindTrainJob, tj.GetName(), tj.GetUID(), tj.GetLabels(), tj.GetAnnotations(), defaultWKey, pod)
}

// RootState reads suspension, eviction, deletion, and completion state for the TrainJob.
func (TrainJobResolver) RootState(ctx context.Context, r Reader, s *Spec) (RootState, error) {
	if r == nil || s == nil {
		return RootState{}, nil
	}
	wantUID := s.EffectiveRootUID()
	tj, err := r.GetTrainJob(ctx, s.Namespace, s.RootName, wantUID)
	if err != nil {
		if apierrors.IsNotFound(err) {
			return RootState{Exists: false, Deleted: true}, nil
		}
		return RootState{}, err
	}
	if tj == nil || (wantUID != "" && tj.GetUID() != "" && tj.GetUID() != wantUID) {
		return RootState{Exists: false, Deleted: true}, nil
	}
	suspended, _, _ := unstructured.NestedBool(tj.Object, "spec", "suspend")
	if hasUnstructuredConditionTrue(tj, "Suspended") {
		suspended = true
	}
	completed := hasUnstructuredConditionTrue(tj, "Complete") ||
		hasUnstructuredConditionTrue(tj, "Completed")
	failed := hasUnstructuredConditionTrue(tj, "Failed")
	evicted := hasUnstructuredConditionTrue(tj, "Evicted")
	return RootState{
		Exists:    true,
		Suspended: suspended,
		Evicted:   evicted,
		Deleted:   tj.GetDeletionTimestamp() != nil,
		Completed: completed,
		Failed:    failed,
	}, nil
}
