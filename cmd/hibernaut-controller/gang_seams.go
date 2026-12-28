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
	"context"
	"strings"

	corev1 "k8s.io/api/core/v1"

	"github.com/gke-labs/hibernaut/pkg/gcsstore"
	"github.com/gke-labs/hibernaut/pkg/workload"
)

// resolveGangStampedPodTarget is the dispatch seam inside resolvePodTargetWithMode
// for verified gang-stamped multi-node Pods (such as LeaderWorkerSet and KubeRay)
// that fall outside standard single-node workload.ResolvePodTarget.
func (c *Controller) resolveGangStampedPodTarget(pod *corev1.Pod) (workload.Target, bool) {
	if c != nil && c.multiNodeConfigured() && isStampedGangPod(pod) {
		if t, ok := workload.ResolveMultiNodeLWSPodTarget(pod); ok {
			return t, true
		}
		if c.multiNodeRayConfigured() {
			return workload.ResolveMultiNodeRayPodTarget(pod)
		}
	}
	if c != nil && c.multiNodeRayConfigured() && workload.IsStampedRayHeadSlotPod(pod) {
		return workload.ResolveMultiNodeRayPodTarget(pod)
	}
	return workload.Target{}, false
}

// isSnapshotPinnedByGang reports whether snapID in (bucket, ns) is retained by
// active multi-node gang state. It is a zero-overhead no-op when multi-node
// coordination is disabled unless a test overrides gangPinCheckFn. When enabled,
// it checks (1) local gang records in active pinning phases (current-gen SnapshotID and PriorSnapshotID)
// and (2) gang manifests across all configured buckets A = O U peerAllowedBuckets,
// failing closed on any list, decode, schema, signature, or context error.
func (c *Controller) isSnapshotPinnedByGang(ctx context.Context, bucket, ns, snapID string) (bool, error) {
	return c.isSnapshotPinnedByGangWithClient(ctx, nil, bucket, ns, snapID)
}

func (c *Controller) isSnapshotPinnedByGangWithClient(ctx context.Context, gcs *gcsstore.Client, bucket, ns, snapID string) (bool, error) {
	if c == nil {
		return false, nil
	}
	if c.gangPinCheckFn != nil {
		return c.gangPinCheckFn(ctx, bucket, ns, snapID)
	}
	if !c.multiNodeConfigured() {
		return false, nil
	}
	snapID = strings.TrimSpace(snapID)
	if snapID == "" {
		return false, nil
	}
	if ctx != nil {
		if err := ctx.Err(); err != nil {
			return true, err
		}
	}
	localRefs, err := c.collectLocalGangSnapshotRefs(ctx)
	if err != nil {
		return true, err
	}
	if localRefs.ids[snapID] {
		return true, nil
	}
	return c.isSnapshotPinnedByGangManifestWithClient(ctx, gcs, snapID)
}
