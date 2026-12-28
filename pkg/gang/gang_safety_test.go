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
	"strings"
	"testing"
	"time"

	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/utils/ptr"

	"github.com/gke-labs/hibernaut/pkg/workload"
)

func TestRayResolverHeadTemplateOptOutDeclinesWithoutPanic(t *testing.T) {
	ctx := context.Background()
	rcSpec := makeValidRayClusterSpec()
	if err := unstructured.SetNestedField(rcSpec, "false", "headGroupSpec", "template", "metadata", "annotations", AnnMultiNode); err != nil {
		t.Fatalf("set head template annotation: %v", err)
	}
	rc := &unstructured.Unstructured{Object: map[string]interface{}{
		"apiVersion": "ray.io/v1",
		"kind":       workload.KindRayCluster,
		"metadata": map[string]interface{}{
			"name":        "rc-optout",
			"namespace":   "ml",
			"uid":         "uid-rc",
			"annotations": map[string]interface{}{AnnMultiNode: "true"},
		},
		"spec": rcSpec,
	}}
	reader := rayTestReader{rcs: map[string]*unstructured.Unstructured{"ml/rc-optout": rc}}

	cases := []struct {
		name      string
		nodeType  string
		group     string
		container string
	}{
		{name: "worker_pod", nodeType: "worker", group: "alpha", container: "ray-worker"},
		{name: "head_pod_without_pod_optout", nodeType: "head", group: workload.RayHeadGroupName, container: "ray-head"},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			pod := &corev1.Pod{
				ObjectMeta: metav1.ObjectMeta{
					Name:      "rc-optout-" + tc.nodeType,
					Namespace: "ml",
					Labels: map[string]string{
						workload.LabelRayCluster:  "rc-optout",
						workload.LabelRayNodeType: tc.nodeType,
						workload.LabelRayGroup:    tc.group,
					},
					OwnerReferences: []metav1.OwnerReference{{
						APIVersion:         "ray.io/v1",
						Kind:               workload.KindRayCluster,
						Name:               "rc-optout",
						UID:                "uid-rc",
						Controller:         ptr.To(true),
						BlockOwnerDeletion: ptr.To(true),
					}},
				},
				Spec: corev1.PodSpec{
					Containers: []corev1.Container{{Name: tc.container, Image: "example.invalid/ray:1"}},
				},
			}
			spec, dec, err := (RayClusterResolver{}).Resolve(ctx, reader, pod)
			if err != nil {
				t.Fatalf("unexpected error: %v", err)
			}
			if spec != nil || dec == nil || dec.Reason != ReasonConfigConflict {
				t.Fatalf("expected %s decline, got spec=%+v dec=%+v", ReasonConfigConflict, spec, dec)
			}
			if !strings.Contains(dec.Message, AnnMultiNode) {
				t.Fatalf("expected decline message to mention %s, got %q", AnnMultiNode, dec.Message)
			}
		})
	}
}

func TestMachineResumingToRunningClearsPriorSnapshotID(t *testing.T) {
	now := time.Unix(1700000000, 0)
	spec := &Spec{
		ID:           "g-prior",
		Namespace:    "default",
		RootKind:     "Job",
		RootName:     "train",
		Size:         2,
		SurvivorHold: true,
	}
	rec := NewRecord(spec, DefaultVIPCIDR, ModeAuto, DefaultHoldTimeout, "", false, now)
	rec.Phase = PhaseResuming
	rec.Gen = 2
	rec.Rev = 10
	rec.ResumeMapRev = 9
	rec.ResumeOpenRev = 10
	rec.Members[0].PodUID = "u0"
	rec.Members[0].PodName = "train-0"
	rec.Members[0].NodeName = "n0"
	rec.Members[0].PodIP = "10.0.0.1"
	rec.Members[0].State = MemberMapped
	rec.Members[0].MappedRev = 9
	rec.Members[0].SnapshotID = "s2-0"
	rec.Members[0].SnapshotBucket = "bkt-new"
	rec.Members[0].SnapshotGen = 2
	rec.Members[0].PriorSnapshotID = "s1-0"
	rec.Members[1].PodUID = "u1"
	rec.Members[1].PodName = "train-1"
	rec.Members[1].NodeName = "n1"
	rec.Members[1].PodIP = "10.0.0.2"
	rec.Members[1].State = MemberMapped
	rec.Members[1].MappedRev = 9
	rec.Members[1].SnapshotID = "s2-1"
	rec.Members[1].SnapshotBucket = "bkt-new"
	rec.Members[1].SnapshotGen = 2
	rec.Members[1].PriorSnapshotID = "s1-1"

	changed, res := Advance(rec, Event{Kind: EventReport, Index: 0, PodUID: "u0", Gen: 2, Rev: 10, State: MemberOpen}, now)
	if !changed || !res.Accepted || rec.Phase != PhaseResuming {
		t.Fatalf("first open: changed=%v res=%+v phase=%s", changed, res, rec.Phase)
	}
	if rec.Members[0].PriorSnapshotID != "s1-0" {
		t.Fatalf("expected PriorSnapshotID retained until all members open, got %q", rec.Members[0].PriorSnapshotID)
	}

	changed, res = Advance(rec, Event{Kind: EventReport, Index: 1, PodUID: "u1", Gen: 2, Rev: 10, State: MemberOpen}, now)
	if !changed || !res.Accepted || rec.Phase != PhaseRunning {
		t.Fatalf("second open: changed=%v res=%+v phase=%s", changed, res, rec.Phase)
	}
	for i, wantSnap := range []string{"s2-0", "s2-1"} {
		if rec.Members[i].PriorSnapshotID != "" {
			t.Fatalf("member %d PriorSnapshotID = %q, want empty after Resuming -> Running", i, rec.Members[i].PriorSnapshotID)
		}
		if rec.Members[i].SnapshotID != wantSnap {
			t.Fatalf("member %d SnapshotID = %q, want %q preserved", i, rec.Members[i].SnapshotID, wantSnap)
		}
	}

	// Next cut must still seed PriorSnapshotID from the preserved SnapshotID.
	changed, res = Advance(rec, Event{Kind: EventCutRequest, Index: 0, PodUID: "u0", Gen: 2, Reason: "preempt"}, now.Add(time.Second))
	if !changed || !res.Accepted {
		t.Fatalf("next cut: changed=%v res=%+v", changed, res)
	}
	if rec.Members[0].PriorSnapshotID != "s2-0" || rec.Members[1].PriorSnapshotID != "s2-1" {
		t.Fatalf("expected next cut to copy SnapshotID into PriorSnapshotID, got %q and %q",
			rec.Members[0].PriorSnapshotID, rec.Members[1].PriorSnapshotID)
	}
}
