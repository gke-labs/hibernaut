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
	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"

	"github.com/gke-labs/hibernaut/pkg/gang"
	"github.com/gke-labs/hibernaut/pkg/workload"
)

func (a *HibernautAgent) resolveGangStampedPodTarget(pod *corev1.Pod) (workload.Target, bool) {
	if isGangPod(pod) {
		if t, ok := workload.ResolveMultiNodeLWSPodTarget(pod); ok {
			return t, true
		}
		if a.multiNodeRayActive() {
			return workload.ResolveMultiNodeRayPodTarget(pod)
		}
	}
	if a.multiNodeRayActive() && workload.IsStampedRayHeadSlotPod(pod) {
		return workload.ResolveMultiNodeRayPodTarget(pod)
	}
	return workload.Target{}, false
}

// shouldDeferCommittedGangSnapshotDelete reports whether deletion of a committed
// snapshot must be delegated to the controller so multi-bucket gang GC pinning
// is enforced. Unpublished scratch uploads remain eligible for immediate cleanup.
func shouldDeferCommittedGangSnapshotDelete(pod *corev1.Pod, sm *unstructured.Unstructured) bool {
	if isGangPod(pod) {
		return true
	}
	if sm != nil {
		anns := sm.GetAnnotations()
		if gang.IsMultiNodeOptedIn(anns) && !gang.HasIndependentTasks(anns) {
			return true
		}
	}
	return false
}
