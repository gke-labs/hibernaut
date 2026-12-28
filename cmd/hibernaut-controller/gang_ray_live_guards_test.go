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
	"context"
	"encoding/base64"
	"encoding/binary"
	"encoding/json"
	"errors"
	"hash/crc32"
	"io"
	"net/http"
	"net/http/httptest"
	"slices"
	"strconv"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	admissionv1 "k8s.io/api/admission/v1"
	appsv1 "k8s.io/api/apps/v1"
	batchv1 "k8s.io/api/batch/v1"
	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/api/resource"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/client-go/dynamic/fake"
	k8sfake "k8s.io/client-go/kubernetes/fake"
	k8stesting "k8s.io/client-go/testing"
	"k8s.io/utils/ptr"

	"github.com/gke-labs/hibernaut/pkg/gang"
	"github.com/gke-labs/hibernaut/pkg/workload"
)

func newTestAllMultiNodeListKinds() map[schema.GroupVersionResource]string {
	m := newTestRayListKinds()
	m[jobSetGVR] = "JobSetList"
	m[pyTorchJobGVR] = "PyTorchJobList"
	m[trainJobGVR] = "TrainJobList"
	m[lwsGVR] = "LeaderWorkerSetList"
	return m
}

func newTestGCSStateWriteServer(t *testing.T, onPost func(name string)) *httptest.Server {
	t.Helper()
	var gen atomic.Int64
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Method == http.MethodPost {
			name := r.URL.Query().Get("name")
			b, _ := io.ReadAll(r.Body)
			if onPost != nil {
				onPost(name)
			}
			g := gen.Add(1)
			sum := crc32.Checksum(b, crc32.MakeTable(crc32.Castagnoli))
			var sumBuf [4]byte
			binary.BigEndian.PutUint32(sumBuf[:], sum)
			_ = json.NewEncoder(w).Encode(map[string]any{
				"name":       name,
				"generation": strconv.FormatInt(g, 10),
				"size":       strconv.Itoa(len(b)),
				"crc32c":     base64.StdEncoding.EncodeToString(sumBuf[:]),
			})
			return
		}
		http.NotFound(w, r)
	}))
	t.Cleanup(srv.Close)
	return srv
}

func drainAsyncDeleteTasks(c *Controller) []asyncDeleteTask {
	var out []asyncDeleteTask
	for {
		select {
		case task := <-c.asyncDeleteCh:
			out = append(out, task)
		default:
			return out
		}
	}
}

func makeColdRestartTestSM(ns, name string, status map[string]any) *unstructured.Unstructured {
	return &unstructured.Unstructured{Object: map[string]any{
		"apiVersion": "hibernaut.gke.io/v1alpha1",
		"kind":       "Hibernaut",
		"metadata": map[string]any{
			"name":      name,
			"namespace": ns,
			"uid":       "sm-uid-1",
		},
		"spec": map[string]any{
			"workloadKind": workload.KindRayJob,
			"workloadName": "demo-rj",
			"logicalKey":   ns + "/" + name,
		},
		"status": status,
	}}
}

func TestMarkHibernautColdRestartAsyncSnapshotDelete(t *testing.T) {
	ctx := context.Background()
	target := workload.Target{
		Namespace:     "ml",
		HibernautName: "mig-w1",
		LogicalKey:    "ml/mig-w1",
		WorkloadKind:  workload.KindRayJob,
		WorkloadName:  "demo-rj",
	}

	t.Run("gang_enqueues_distinct_snapshots_after_update_and_state_sync", func(t *testing.T) {
		sm := makeColdRestartTestSM("ml", "mig-w1", map[string]any{
			"phase":                   "Suspended",
			"lastSnapshotID":          "snap-last",
			"snapshotBucket":          "bkt-last",
			"previousSnapshotID":      "snap-prev",
			"previousSnapshotBucket":  "bkt-prev",
			"restoreTargetSnapshotID": "snap-rt",
			"inProgressSnapshotID":    "snap-inprog",
		})
		dyn := fake.NewSimpleDynamicClientWithCustomListKinds(runtime.NewScheme(), newTestRayListKinds(), sm)
		var c *Controller
		var order []string
		srv := newTestGCSStateWriteServer(t, func(name string) {
			if strings.Contains(name, "state.json") {
				if len(c.asyncDeleteCh) != 0 {
					t.Errorf("expected 0 async deletes before state.json sync, got %d", len(c.asyncDeleteCh))
				}
				order = append(order, "gcs-sync")
			}
		})
		gcs := newTestGCSClientForController(t, srv.URL, "bkt-primary")
		c = newTestGangController(t, k8sfake.NewSimpleClientset(), dyn, gcs, true)
		c.asyncDeleteCh = make(chan asyncDeleteTask, 16)
		c.asyncDeletePending = make(map[string]bool)

		dyn.PrependReactor("update", "hibernauts", func(a k8stesting.Action) (bool, runtime.Object, error) {
			if a.GetSubresource() == "status" {
				if len(c.asyncDeleteCh) != 0 {
					t.Errorf("expected 0 async deletes during UpdateStatus, got %d", len(c.asyncDeleteCh))
				}
				order = append(order, "update-status")
			}
			return false, nil, nil
		})

		updated := c.markHibernautColdRestartFromAdmissionWithDelete(ctx, sm, target, nil, "aborted cut", []string{"snap-last"}, false, true)
		if updated == nil || updated == sm {
			t.Fatalf("expected updated CR returned")
		}
		if len(order) < 2 || order[0] != "update-status" || order[1] != "gcs-sync" {
			t.Fatalf("expected update-status then gcs-sync before enqueue, got order=%v", order)
		}
		tasks := drainAsyncDeleteTasks(c)
		if len(tasks) != 3 {
			t.Fatalf("expected 3 async delete tasks, got %+v", tasks)
		}
		want := []struct {
			id      string
			buckets []string
		}{
			{"snap-last", []string{"bkt-last"}},
			{"snap-prev", []string{"bkt-prev"}},
			{"snap-rt", []string{"bkt-last", "bkt-prev"}},
		}
		for i, w := range want {
			if tasks[i].ns != "ml" || tasks[i].snapID != w.id || !slices.Equal(tasks[i].extraBuckets, w.buckets) {
				t.Fatalf("task[%d] = %+v, want ns=ml snapID=%s extraBuckets=%v", i, tasks[i], w.id, w.buckets)
			}
		}
	})

	t.Run("deduplicates_merges_buckets_skips_inprogress_and_empty_buckets", func(t *testing.T) {
		sm := makeColdRestartTestSM("ml", "mig-w1", map[string]any{
			"phase":                   "Suspended",
			"lastSnapshotID":          "snap-dup",
			"snapshotBucket":          "bkt-a",
			"previousSnapshotID":      "snap-inprog",
			"previousSnapshotBucket":  "bkt-b",
			"restoreTargetSnapshotID": "snap-dup",
			"inProgressSnapshotID":    "snap-inprog",
		})
		dyn := fake.NewSimpleDynamicClientWithCustomListKinds(runtime.NewScheme(), newTestRayListKinds(), sm)
		srv := newTestGCSStateWriteServer(t, nil)
		c := newTestGangController(t, k8sfake.NewSimpleClientset(), dyn, newTestGCSClientForController(t, srv.URL, "bkt-primary"), true)
		c.asyncDeleteCh = make(chan asyncDeleteTask, 16)
		c.asyncDeletePending = make(map[string]bool)

		c.markHibernautColdRestartFromAdmissionWithDelete(ctx, sm, target, nil, "aborted", nil, false, true)
		tasks := drainAsyncDeleteTasks(c)
		if len(tasks) != 1 || tasks[0].snapID != "snap-dup" || !slices.Equal(tasks[0].extraBuckets, []string{"bkt-a", "bkt-b"}) {
			t.Fatalf("unexpected deduped tasks: %+v", tasks)
		}

		smEmptyBkt := makeColdRestartTestSM("ml", "mig-w2", map[string]any{
			"phase":          "Suspended",
			"lastSnapshotID": "snap-nobkt",
		})
		dyn2 := fake.NewSimpleDynamicClientWithCustomListKinds(runtime.NewScheme(), newTestRayListKinds(), smEmptyBkt)
		c2 := newTestGangController(t, k8sfake.NewSimpleClientset(), dyn2, newTestGCSClientForController(t, srv.URL, "bkt-primary"), true)
		c2.asyncDeleteCh = make(chan asyncDeleteTask, 16)
		c2.asyncDeletePending = make(map[string]bool)
		t2 := target
		t2.HibernautName = "mig-w2"
		c2.markHibernautColdRestartFromAdmissionWithDelete(ctx, smEmptyBkt, t2, nil, "aborted", nil, false, true)
		tasks2 := drainAsyncDeleteTasks(c2)
		if len(tasks2) != 1 || tasks2[0].snapID != "snap-nobkt" || len(tasks2[0].extraBuckets) != 0 {
			t.Fatalf("unexpected empty-bucket tasks: %+v", tasks2)
		}
	})

	t.Run("gang_constrain_restore_target_enqueues_on_cleared_snapshot", func(t *testing.T) {
		sm := makeColdRestartTestSM("ml", "mig-w1", map[string]any{
			"phase":          "Suspended",
			"lastSnapshotID": "snap-orphan",
			"snapshotBucket": "bkt-a",
		})
		dyn := fake.NewSimpleDynamicClientWithCustomListKinds(runtime.NewScheme(), newTestRayListKinds(), sm)
		srv := newTestGCSStateWriteServer(t, nil)
		c := newTestGangController(t, k8sfake.NewSimpleClientset(), dyn, newTestGCSClientForController(t, srv.URL, "bkt-a"), true)
		c.gang.rayEnabled = true
		c.gang.registry = gang.NewDefaultRegistryWithRay()
		c.asyncDeleteCh = make(chan asyncDeleteTask, 16)
		c.asyncDeletePending = make(map[string]bool)
		gctx := &gangAdmissionContext{
			spec: &gang.Spec{ID: "rj-1", Namespace: "ml", RootKind: workload.KindRayJob, RootName: "demo-rj", Size: 2, Index: 1},
			rec: &gang.Record{
				ID: "rj-1", Namespace: "ml", RootKind: workload.KindRayJob, RootName: "demo-rj",
				Phase: gang.PhaseAborting, Gen: 1, Size: 2,
				Members: map[int]*gang.MemberRecord{1: {Index: 1, State: gang.MemberCommitted, SnapshotGen: 1, SnapshotID: "snap-orphan"}},
			},
		}
		rt := "snap-orphan"
		rb := "bkt-a"
		pod := makeCtrlRayPod("ml", "demo-rj-c1", "rc-1", "worker", "workers", true, true)
		if _, err := c.gangConstrainRestoreTarget(ctx, gctx, pod, sm, target, "mig-w1", false, &rt, &rb, nil); err != nil {
			t.Fatalf("gangConstrainRestoreTarget: %v", err)
		}
		if rt != "" {
			t.Fatalf("expected restoreTarget cleared, got %q", rt)
		}
		tasks := drainAsyncDeleteTasks(c)
		if len(tasks) != 1 || tasks[0].snapID != "snap-orphan" || !slices.Equal(tasks[0].extraBuckets, []string{"bkt-a"}) {
			t.Fatalf("expected orphan delete queued via gangConstrainRestoreTarget, got %+v", tasks)
		}
	})

	t.Run("no_delete_on_dryrun_error_conflict_abort_or_single_node_and_nil_gcs_safe", func(t *testing.T) {
		nowStr := time.Now().UTC().Format(time.RFC3339)
		baseStatus := func() map[string]any {
			return map[string]any{
				"phase":              "Failed",
				"lastTransitionTime": nowStr,
				"lastSnapshotID":     "snap-keep",
				"snapshotBucket":     "bkt-keep",
			}
		}
		srv := newTestGCSStateWriteServer(t, nil)

		// dryRun
		smDry := makeColdRestartTestSM("ml", "mig-w1", baseStatus())
		cDry := newTestGangController(t, k8sfake.NewSimpleClientset(), fake.NewSimpleDynamicClientWithCustomListKinds(runtime.NewScheme(), newTestRayListKinds(), smDry), newTestGCSClientForController(t, srv.URL, "bkt-keep"), true)
		cDry.asyncDeleteCh = make(chan asyncDeleteTask, 8)
		cDry.asyncDeletePending = make(map[string]bool)
		cDry.markHibernautColdRestartFromAdmissionWithDelete(ctx, smDry, target, nil, "dry", []string{"snap-keep"}, true, true)
		if got := drainAsyncDeleteTasks(cDry); len(got) != 0 {
			t.Fatalf("dryRun must not enqueue deletes, got %+v", got)
		}

		// UpdateStatus error
		smErr := makeColdRestartTestSM("ml", "mig-w1", baseStatus())
		dynErr := fake.NewSimpleDynamicClientWithCustomListKinds(runtime.NewScheme(), newTestRayListKinds(), smErr)
		dynErr.PrependReactor("update", "hibernauts", func(k8stesting.Action) (bool, runtime.Object, error) {
			return true, nil, errors.New("boom")
		})
		cErr := newTestGangController(t, k8sfake.NewSimpleClientset(), dynErr, newTestGCSClientForController(t, srv.URL, "bkt-keep"), true)
		cErr.asyncDeleteCh = make(chan asyncDeleteTask, 8)
		cErr.asyncDeletePending = make(map[string]bool)
		cErr.markHibernautColdRestartFromAdmissionWithDelete(ctx, smErr, target, nil, "err", []string{"snap-keep"}, false, true)
		if got := drainAsyncDeleteTasks(cErr); len(got) != 0 {
			t.Fatalf("failed UpdateStatus must not enqueue deletes, got %+v", got)
		}

		// Conflict abort (re-fetched CR has a newer non-excluded snapshot)
		smConf := makeColdRestartTestSM("ml", "mig-w1", map[string]any{
			"phase":          "Suspended",
			"lastSnapshotID": "snap-old",
			"snapshotBucket": "bkt-keep",
		})
		smNewer := makeColdRestartTestSM("ml", "mig-w1", map[string]any{
			"phase":          "Suspended",
			"lastSnapshotID": "snap-new",
			"snapshotBucket": "bkt-keep",
		})
		dynConf := fake.NewSimpleDynamicClientWithCustomListKinds(runtime.NewScheme(), newTestRayListKinds(), smNewer)
		dynConf.PrependReactor("update", "hibernauts", func(k8stesting.Action) (bool, runtime.Object, error) {
			return true, nil, apierrors.NewConflict(schema.GroupResource{Group: "hibernaut.gke.io", Resource: "hibernauts"}, "mig-w1", errors.New("conflict"))
		})
		cConf := newTestGangController(t, k8sfake.NewSimpleClientset(), dynConf, newTestGCSClientForController(t, srv.URL, "bkt-keep"), true)
		cConf.asyncDeleteCh = make(chan asyncDeleteTask, 8)
		cConf.asyncDeletePending = make(map[string]bool)
		cConf.markHibernautColdRestartFromAdmissionWithDelete(ctx, smConf, target, nil, "conf", []string{"snap-old"}, false, true)
		if got := drainAsyncDeleteTasks(cConf); len(got) != 0 {
			t.Fatalf("conflict abort must not enqueue deletes, got %+v", got)
		}

		// Single-node wrapper preserves protectFailed post-mortem TTL (0 deletes)
		smSN := makeColdRestartTestSM("ml", "mig-w1", baseStatus())
		cSN := newTestGangController(t, k8sfake.NewSimpleClientset(), fake.NewSimpleDynamicClientWithCustomListKinds(runtime.NewScheme(), newTestRayListKinds(), smSN), newTestGCSClientForController(t, srv.URL, "bkt-keep"), true)
		cSN.asyncDeleteCh = make(chan asyncDeleteTask, 8)
		cSN.asyncDeletePending = make(map[string]bool)
		updSN := cSN.markHibernautColdRestartFromAdmission(ctx, smSN, target, nil, "sn", []string{"snap-keep"}, false)
		if phase, _, _ := unstructured.NestedString(updSN.Object, "status", "phase"); phase != "Migrating (ColdRestart)" {
			t.Fatalf("expected single-node ColdRestart phase, got %q", phase)
		}
		if got := drainAsyncDeleteTasks(cSN); len(got) != 0 {
			t.Fatalf("single-node cold restart must not enqueue deletes, got %+v", got)
		}

		// nil GCS client is safe
		smNil := makeColdRestartTestSM("ml", "mig-w1", baseStatus())
		cNil := newTestRayGangController(t, k8sfake.NewSimpleClientset(), fake.NewSimpleDynamicClientWithCustomListKinds(runtime.NewScheme(), newTestRayListKinds(), smNil), true, true)
		updNil := cNil.markHibernautColdRestartFromAdmissionWithDelete(ctx, smNil, target, nil, "nilgcs", []string{"snap-keep"}, false, true)
		if phase, _, _ := unstructured.NestedString(updNil.Object, "status", "phase"); phase != "Migrating (ColdRestart)" {
			t.Fatalf("expected ColdRestart phase with nil GCS, got %q", phase)
		}
	})
}

func TestDesiredMigrationsMultiNodeTransportGuards(t *testing.T) {
	ctx := context.Background()
	gpuRes := corev1.ResourceRequirements{
		Requests: corev1.ResourceList{"nvidia.com/gpu": resource.MustParse("1")},
		Limits:   corev1.ResourceList{"nvidia.com/gpu": resource.MustParse("1")},
	}
	indexed := batchv1.IndexedCompletion
	makeJob := func(name string, size int32, anns map[string]string, env []corev1.EnvVar, claims []corev1.PodResourceClaim) *batchv1.Job {
		return &batchv1.Job{
			ObjectMeta: metav1.ObjectMeta{
				Name: name, Namespace: "ml", UID: types.UID("uid-" + name),
				Labels:      map[string]string{labelEnabled: "true"},
				Annotations: anns,
			},
			Spec: batchv1.JobSpec{
				Completions:    ptr.To(size),
				Parallelism:    ptr.To(size),
				CompletionMode: &indexed,
				Template: corev1.PodTemplateSpec{
					ObjectMeta: metav1.ObjectMeta{Labels: map[string]string{labelEnabled: "true"}},
					Spec: corev1.PodSpec{
						ResourceClaims: claims,
						Containers:     []corev1.Container{{Name: "train", Image: "img", Resources: gpuRes, Env: env}},
					},
				},
			},
		}
	}

	ibEnv := []corev1.EnvVar{{Name: "NCCL_IB_DISABLE", Value: "0"}}
	draClaims := []corev1.PodResourceClaim{{Name: "gpu-claim", ResourceClaimName: ptr.To("rc-1")}}
	mnAnns := map[string]string{gang.AnnMultiNode: "true"}
	mnTwoNIC := map[string]string{gang.AnnMultiNode: "true", "k8s.v1.cni.cncf.io/networks": "net1,net2"}

	jobMNIB := makeJob("mn-ib", 2, mnAnns, ibEnv, nil)
	jobMNDRA := makeJob("mn-dra", 2, mnAnns, nil, draClaims)
	jobMNNIC := makeJob("mn-nic", 2, mnTwoNIC, nil, nil)
	jobMNClean := makeJob("mn-clean", 2, mnAnns, nil, nil)
	jobSNIB := makeJob("sn-ib", 1, mnAnns, ibEnv, nil)
	jobSNNIC := makeJob("sn-nic", 1, mnTwoNIC, nil, nil)

	gpuResMap := map[string]any{
		"requests": map[string]any{"nvidia.com/gpu": "1"},
		"limits":   map[string]any{"nvidia.com/gpu": "1"},
	}
	jsIB := &unstructured.Unstructured{Object: map[string]any{
		"apiVersion": "jobset.x-k8s.io/v1alpha2",
		"kind":       workload.KindJobSet,
		"metadata": map[string]any{
			"name": "js-ib", "namespace": "ml", "uid": "js-ib-1",
			"labels":      map[string]any{labelEnabled: "true"},
			"annotations": map[string]any{gang.AnnMultiNode: "true"},
		},
		"spec": map[string]any{
			"replicatedJobs": []any{map[string]any{
				"name":     "workers",
				"replicas": int64(2),
				"template": map[string]any{
					"spec": map[string]any{
						"completions": int64(1),
						"parallelism": int64(1),
						"template": map[string]any{
							"metadata": map[string]any{"labels": map[string]any{labelEnabled: "true"}},
							"spec": map[string]any{
								"containers": []any{map[string]any{
									"name": "c", "image": "img", "resources": gpuResMap,
									"env": []any{map[string]any{"name": "NCCL_IB_DISABLE", "value": "0"}},
								}},
							},
						},
					},
				},
			}},
		},
	}}
	jsDRA := jsIB.DeepCopy()
	jsDRA.SetName("js-dra")
	jsDRA.SetUID("js-dra-1")
	jsDRARJs, _, _ := unstructured.NestedSlice(jsIB.Object, "spec", "replicatedJobs")
	jsDRAPodSpec := jsDRARJs[0].(map[string]any)["template"].(map[string]any)["spec"].(map[string]any)["template"].(map[string]any)["spec"].(map[string]any)
	jsDRAPodSpecCopy := runtime.DeepCopyJSON(jsDRAPodSpec)
	jsDRAPodSpecCopy["containers"] = []any{map[string]any{"name": "c", "image": "img", "resources": gpuResMap}}
	jsDRAPodSpecCopy["resourceClaims"] = []any{map[string]any{"name": "gpu-claim", "resourceClaimName": "rc-1"}}
	jsDRARJCopy := runtime.DeepCopyJSON(jsDRARJs[0].(map[string]any))
	jsDRARJCopy["template"].(map[string]any)["spec"].(map[string]any)["template"].(map[string]any)["spec"] = jsDRAPodSpecCopy
	_ = unstructured.SetNestedSlice(jsDRA.Object, []any{jsDRARJCopy}, "spec", "replicatedJobs")

	ptjIB := &unstructured.Unstructured{Object: map[string]any{
		"apiVersion": "kubeflow.org/v1",
		"kind":       workload.KindPyTorchJob,
		"metadata": map[string]any{
			"name": "ptj-ib", "namespace": "ml", "uid": "ptj-ib-1",
			"labels":      map[string]any{labelEnabled: "true"},
			"annotations": map[string]any{gang.AnnMultiNode: "true"},
		},
		"spec": map[string]any{
			"pytorchReplicaSpecs": map[string]any{
				"Master": map[string]any{
					"replicas": int64(1),
					"template": map[string]any{
						"metadata": map[string]any{"labels": map[string]any{labelEnabled: "true"}},
						"spec": map[string]any{
							"containers": []any{map[string]any{
								"name": "pytorch", "image": "img", "resources": gpuResMap,
								"env": []any{map[string]any{"name": "NCCL_IB_DISABLE", "value": "0"}},
							}},
						},
					},
				},
				"Worker": map[string]any{
					"replicas": int64(1),
					"template": map[string]any{
						"metadata": map[string]any{"labels": map[string]any{labelEnabled: "true"}},
						"spec": map[string]any{
							"containers": []any{map[string]any{
								"name": "pytorch", "image": "img", "resources": gpuResMap,
								"env": []any{map[string]any{"name": "NCCL_IB_DISABLE", "value": "0"}},
							}},
						},
					},
				},
			},
		},
	}}

	lwsIB := &unstructured.Unstructured{Object: map[string]any{
		"apiVersion": "leaderworkerset.x-k8s.io/v1",
		"kind":       workload.KindLWS,
		"metadata": map[string]any{
			"name": "lws-ib", "namespace": "ml", "uid": "lws-ib-1",
			"annotations": map[string]any{gang.AnnMultiNode: "true"},
		},
		"spec": map[string]any{
			"replicas": int64(1),
			"leaderWorkerTemplate": map[string]any{
				"size": int64(2),
				"workerTemplate": map[string]any{
					"metadata": map[string]any{"labels": map[string]any{labelEnabled: "true"}},
					"spec":     map[string]any{"containers": []any{map[string]any{"name": "c", "image": "img"}}},
				},
			},
		},
	}}
	leaderSTS := &appsv1.StatefulSet{
		ObjectMeta: metav1.ObjectMeta{
			Name: "lws-ib", Namespace: "ml", UID: "lws-ib-lsts",
			OwnerReferences: []metav1.OwnerReference{{
				APIVersion: "leaderworkerset.x-k8s.io/v1", Kind: workload.KindLWS, Name: "lws-ib", UID: "lws-ib-1", Controller: ptr.To(true),
			}},
		},
		Spec: appsv1.StatefulSetSpec{
			Replicas: ptr.To[int32](1),
			Template: corev1.PodTemplateSpec{
				ObjectMeta: metav1.ObjectMeta{Labels: map[string]string{labelEnabled: "true"}},
				Spec:       corev1.PodSpec{Containers: []corev1.Container{{Name: "c", Image: "img", Resources: gpuRes, Env: ibEnv}}},
			},
		},
	}

	kube := k8sfake.NewSimpleClientset(jobMNIB, jobMNDRA, jobMNNIC, jobMNClean, jobSNIB, jobSNNIC, leaderSTS)
	dyn := fake.NewSimpleDynamicClientWithCustomListKinds(runtime.NewScheme(), newTestAllMultiNodeListKinds(), jsIB, jsDRA, ptjIB, lwsIB)
	c := newTestGangController(t, kube, dyn, nil, true)

	desired, _, err := c.collectDesiredMigrations(ctx)
	if err != nil {
		t.Fatalf("collectDesiredMigrations: %v", err)
	}
	wantPresent := []string{
		"ml/" + workload.ReplicaMigrationName(workload.KindJob, "mn-clean", "", 0, 0),
		"ml/" + workload.ReplicaMigrationName(workload.KindJob, "mn-clean", "", 0, 1),
		"ml/" + workload.ReplicaMigrationName(workload.KindJob, "sn-ib", "", 0, 0),
		"ml/" + workload.ReplicaMigrationName(workload.KindJob, "sn-nic", "", 0, 0),
	}
	for _, k := range wantPresent {
		if _, ok := desired[k]; !ok {
			t.Fatalf("expected desired migration %s present; got %d entries", k, len(desired))
		}
	}
	if len(desired) != len(wantPresent) {
		var keys []string
		for k := range desired {
			keys = append(keys, k)
		}
		t.Fatalf("expected only %v in desired, got %v", wantPresent, keys)
	}

	// independent-tasks bypasses gang transport guards even when multi-node=true and isMultiNodeGang=true.
	indPod := &corev1.Pod{
		ObjectMeta: metav1.ObjectMeta{
			Annotations: map[string]string{gang.AnnMultiNode: "true", gang.AnnIndependentTasks: "true"},
		},
		Spec: corev1.PodSpec{Containers: []corev1.Container{{Name: "c", Image: "img", Resources: gpuRes, Env: ibEnv}}},
	}
	if r, msg := c.detectSlurmOrPrivilegedBypassWithGang(indPod, true); r != "" {
		t.Fatalf("expected independent-tasks pod untouched, got reason=%q msg=%q", r, msg)
	}
}

func TestRayCPUHeadDynamicRefusalAdmittedWhenGangAlive(t *testing.T) {
	ctx := context.Background()
	setup := func(withCPUSelector bool, withExistingCR bool) (*Controller, *corev1.Pod) {
		rc := makeCtrlRayCluster("ml", "demo-med1", "rc-med1", 1, false, true)
		headSpec, _, _ := unstructured.NestedMap(rc.Object, "spec", "headGroupSpec", "template", "spec")
		headSpec["nodeSelector"] = map[string]any{"hibernaut-enabled": "true"}
		_ = unstructured.SetNestedMap(rc.Object, headSpec, "spec", "headGroupSpec", "template", "spec")

		liveWorker := makeCtrlRayPod("ml", "demo-med1", "rc-med1", "worker", "workers", true, true)
		liveWorker.Name = "demo-med1-workers-worker-h1g1"
		liveWorker.UID = "w-live-1"
		liveWorker.Status.Phase = corev1.PodRunning

		gpuNode := makeTestNode("gpu-1", "10.116.0.0/24")
		gpuNode.Status.Allocatable = corev1.ResourceList{"nvidia.com/gpu": resource.MustParse("1")}
		kube := k8sfake.NewSimpleClientset(gpuNode, liveWorker)

		var dynObjs []runtime.Object
		dynObjs = append(dynObjs, rc)
		if withExistingCR {
			headTarget := workload.BuildMultiNodeRayPodTarget("ml", workload.KindRayCluster, "demo-med1", workload.RayHeadGroupName, 0, "")
			sm := &unstructured.Unstructured{Object: map[string]any{
				"apiVersion": "hibernaut.gke.io/v1alpha1",
				"kind":       "Hibernaut",
				"metadata": map[string]any{
					"name": headTarget.HibernautName, "namespace": "ml", "uid": "sm-h0",
					"ownerReferences": []any{map[string]any{
						"apiVersion": "ray.io/v1", "kind": workload.KindRayCluster, "name": "demo-med1", "uid": "rc-med1",
					}},
				},
				"spec":   map[string]any{"workloadKind": workload.KindRayCluster, "workloadName": "demo-med1"},
				"status": map[string]any{"phase": "Pending"},
			}}
			dynObjs = append(dynObjs, sm)
		}
		dyn := fake.NewSimpleDynamicClientWithCustomListKinds(runtime.NewScheme(), newTestRayListKinds(), dynObjs...)
		c := newTestRayGangController(t, kube, dyn, true, true)
		if withCPUSelector {
			c.cpuAgentNodeSelector = map[string]string{"hibernaut-enabled": "true"}
		}
		seed := &gang.Record{
			ID: "rc-med1", WKey: "ml/raycluster/demo-med1", Namespace: "ml",
			RootKind: workload.KindRayCluster, RootName: "demo-med1", RootUID: "rc-med1",
			ChildRootName: "demo-med1", ChildRootUID: "rc-med1", HeadServiceName: "demo-med1-head-svc",
			Phase: gang.PhaseRunning, Gen: 1, Size: 2, VIPCIDR: gang.DefaultVIPCIDR,
			Members: map[int]*gang.MemberRecord{
				0: {Index: 0, Namespace: "ml", PodUID: "head-dead-0", PodName: "demo-med1-head-h0g1", State: gang.MemberReady},
				1: {Index: 1, Namespace: "ml", PodUID: "w-live-1", PodName: "demo-med1-workers-worker-h1g1", State: gang.MemberReady},
			},
		}
		if _, _, err := c.mutateGangRecord(ctx, "rc-med1", func(*gang.Record) (*gang.Record, bool, error) { return seed, true, nil }); err != nil {
			t.Fatal(err)
		}
		head := makeCtrlRayPod("ml", "demo-med1", "rc-med1", "head", workload.RayHeadGroupName, false, true)
		head.Spec.NodeSelector = map[string]string{"hibernaut-enabled": "true"}
		return c, head
	}

	for _, tc := range []struct {
		name            string
		withCPUSelector bool
		withExistingCR  bool
		dryRun          bool
		wantGang        bool
	}{
		{"dynamic_existing_cr_no_snap", true, true, false, true},
		{"dynamic_missing_cr_live", true, false, false, true},
		{"dynamic_missing_cr_dryrun", true, false, true, true},
		{"static_refusal_still_bypasses", false, false, false, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			c, head := setup(tc.withCPUSelector, tc.withExistingCR)
			raw, _ := json.Marshal(head)
			req := &admissionv1.AdmissionRequest{Operation: admissionv1.Create, Namespace: "ml", Object: runtime.RawExtension{Raw: raw}}
			if tc.dryRun {
				req.DryRun = ptr.To(true)
			}
			resp := c.mutatePod(ctx, req)
			if !resp.Allowed {
				t.Fatalf("expected allowed response, got %+v", resp)
			}
			if tc.wantGang {
				mut := applyGangTestJSONPatch(t, head, resp.Patch)
				if mut.Annotations[gang.AnnGangID] != "rc-med1" || mut.Annotations[workload.AnnotationBypassed] == "true" {
					t.Fatalf("expected gang admission without bypass, anns=%v", mut.Annotations)
				}
			} else {
				mut := applyGangTestJSONPatch(t, head, resp.Patch)
				if mut.Annotations[workload.AnnotationBypassed] != "true" || mut.Annotations[gang.AnnGangID] != "" {
					t.Fatalf("expected static CPU bypass without gang-id, anns=%v", mut.Annotations)
				}
			}
		})
	}

	// Direct checkZeroGPUNewCRGate guard verification.
	cDyn, head := setup(true, false)
	if err := cDyn.checkZeroGPUNewCRGate(ctx, desiredMigration{SkipZeroGPUDynamicGate: true}, head, map[string]any{}); err != nil {
		t.Fatalf("expected SkipZeroGPUDynamicGate=true to pass dynamic refusal, got %v", err)
	}
	var bypassErr *cpuOnlyAdmissionBypassError
	if err := cDyn.checkZeroGPUNewCRGate(ctx, desiredMigration{SkipZeroGPUDynamicGate: false}, head, map[string]any{}); !errors.As(err, &bypassErr) {
		t.Fatalf("expected SkipZeroGPUDynamicGate=false to fail dynamic refusal, got %v", err)
	}
	cStatic, headStatic := setup(false, false)
	if err := cStatic.checkZeroGPUNewCRGate(ctx, desiredMigration{SkipZeroGPUDynamicGate: true}, headStatic, map[string]any{}); !errors.As(err, &bypassErr) {
		t.Fatalf("expected static refusal to bypass even with SkipZeroGPUDynamicGate=true, got %v", err)
	}
}

func TestRayAllocateSlotChecksBypassedWhenExistingHasNoLiveMembers(t *testing.T) {
	ctx := context.Background()
	makeSpec := func() *gang.Spec {
		return &gang.Spec{
			ID: "rc-low1", WKey: "ml/raycluster/demo-low1", Namespace: "ml",
			RootKind: workload.KindRayCluster, RootName: "demo-low1", RootUID: "rc-low1",
			ChildRootName: "demo-low1", ChildRootUID: "rc-low1", HeadServiceName: "demo-low1-head-svc",
			Size: 2, Index: -1, SlotGroup: "workers", SlotOffset: 1, SlotCount: 1, SlotHint: -1,
			MemberIdentity: func(i int) (string, string) {
				if i == 0 {
					return "m-0", "headgroup-0"
				}
				return "m-1", "workers-1"
			},
		}
	}
	makeBypassed := func() *corev1.Pod {
		bp := makeCtrlRayPod("ml", "demo-low1", "rc-low1", "head", workload.RayHeadGroupName, true, false)
		bp.Name = "demo-low1-head-byp"
		bp.UID = "bp-1"
		bp.Annotations[workload.AnnotationBypassed] = "true"
		bp.Status.Phase = corev1.PodRunning
		return bp
	}

	for _, tc := range []struct {
		name        string
		phase       gang.Phase
		addLiveHead bool
		addBypassed bool
		failGet     bool
		failList    bool
		wantDecline bool
		wantErr     bool
	}{
		{"running_no_live_with_bypassed_declines", gang.PhaseRunning, false, true, false, false, true, false},
		{"running_live_check_get_err_retries", gang.PhaseRunning, false, true, true, false, false, true},
		{"running_no_live_list_err_retries", gang.PhaseRunning, false, true, false, true, false, true},
		{"cutting_phase_allows", gang.PhaseCutting, false, true, false, false, false, false},
		{"running_with_live_member_allows", gang.PhaseRunning, true, true, false, false, false, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			var kObjs []runtime.Object
			if tc.addLiveHead {
				lh := makeCtrlRayPod("ml", "demo-low1", "rc-low1", "head", workload.RayHeadGroupName, true, true)
				lh.Name = "demo-low1-head-h0g1"
				lh.UID = "head-live"
				lh.Status.Phase = corev1.PodRunning
				kObjs = append(kObjs, lh)
			}
			if tc.addBypassed {
				kObjs = append(kObjs, makeBypassed())
			}
			kube := k8sfake.NewSimpleClientset(kObjs...)
			if tc.failGet {
				kube.PrependReactor("get", "pods", func(a k8stesting.Action) (bool, runtime.Object, error) {
					if ga, ok := a.(k8stesting.GetAction); ok && ga.GetName() == "demo-low1-head-h0g1" {
						return true, nil, errors.New("apiserver get transient")
					}
					return false, nil, nil
				})
			}
			if tc.failList {
				kube.PrependReactor("list", "pods", func(k8stesting.Action) (bool, runtime.Object, error) {
					return true, nil, errors.New("apiserver transient")
				})
			}
			rc := makeCtrlRayCluster("ml", "demo-low1", "rc-low1", 1, true, true)
			dyn := fake.NewSimpleDynamicClientWithCustomListKinds(runtime.NewScheme(), newTestRayListKinds(), rc)
			c := newTestRayGangController(t, kube, dyn, true, true)
			workerMember := &gang.MemberRecord{Index: 1, Namespace: "ml", PodUID: "worker-dead-1", PodName: "demo-low1-workers-worker-h1g1", State: gang.MemberReady}
			if tc.phase == gang.PhaseCutting {
				workerMember.Victim = true
				workerMember.State = gang.MemberCommitted
				workerMember.SnapshotGen = 1
				workerMember.SnapshotID = "snap-w1"
			}
			seed := &gang.Record{
				ID: "rc-low1", WKey: "ml/raycluster/demo-low1", Namespace: "ml",
				RootKind: workload.KindRayCluster, RootName: "demo-low1", RootUID: "rc-low1",
				ChildRootName: "demo-low1", ChildRootUID: "rc-low1", HeadServiceName: "demo-low1-head-svc",
				Phase: tc.phase, Gen: 1, Size: 2, VIPCIDR: gang.DefaultVIPCIDR,
				Members: map[int]*gang.MemberRecord{
					0: {Index: 0, Namespace: "ml", PodUID: "head-live", PodName: "demo-low1-head-h0g1", State: gang.MemberReady},
					1: workerMember,
				},
			}
			if _, _, err := c.mutateGangRecord(ctx, "rc-low1", func(*gang.Record) (*gang.Record, bool, error) { return seed, true, nil }); err != nil {
				t.Fatal(err)
			}
			worker := makeCtrlRayPod("ml", "demo-low1", "rc-low1", "worker", "workers", true, true)
			_, err := c.gangAllocateRaySlot(ctx, &gangAdmissionContext{spec: makeSpec()}, worker, rayPass1State{slot: -1}, false, false)
			var decErr *raySlotDeclineError
			switch {
			case tc.wantDecline:
				if !errors.As(err, &decErr) || decErr.reason != gang.ReasonOptInDeclined {
					t.Fatalf("expected raySlotDeclineError(%s), got %v", gang.ReasonOptInDeclined, err)
				}
			case tc.wantErr:
				if err == nil || errors.As(err, &decErr) {
					t.Fatalf("expected transient retryable error, got %v", err)
				}
			default:
				if err != nil {
					t.Fatalf("expected slot allocation to succeed, got %v", err)
				}
			}
		})
	}
}

type stubRayDeclineResolver struct {
	decline *gang.Decline
}

func (s stubRayDeclineResolver) Kind() string { return workload.KindRayCluster }
func (s stubRayDeclineResolver) Match(pod *corev1.Pod) bool {
	return workload.IsRayClusterMemberPod(pod)
}
func (s stubRayDeclineResolver) Resolve(context.Context, gang.Reader, *corev1.Pod) (*gang.Spec, *gang.Decline, error) {
	return nil, s.decline, nil
}
func (s stubRayDeclineResolver) RootState(context.Context, gang.Reader, *gang.Spec) (gang.RootState, error) {
	return gang.RootState{}, nil
}

func TestRayRootOptedInDeclineMetricsAndEvents(t *testing.T) {
	ctx := context.Background()

	t.Run("emits_once_when_not_already_emitted_and_skips_dryrun", func(t *testing.T) {
		rc := makeCtrlRayCluster("ml", "ray-dec-1", "rc-d1", 1, true, true)
		kube := k8sfake.NewSimpleClientset(makeTestNode("n1", "10.116.0.0/24"))
		dyn := fake.NewSimpleDynamicClientWithCustomListKinds(runtime.NewScheme(), newTestRayListKinds(), rc)
		c := newTestRayGangController(t, kube, dyn, true, true)
		c.gang.registry = gang.NewRegistry(stubRayDeclineResolver{
			decline: &gang.Decline{Reason: gang.ReasonOptInDeclined, Message: "root-level ray decline"},
		})
		pod := makeCtrlRayPod("ml", "ray-dec-1", "rc-d1", "head", workload.RayHeadGroupName, true, false)
		pod.Name = "ray-dec-1-head-0"
		raw, _ := json.Marshal(pod)

		before := webhookBypassedCount(gang.ReasonOptInDeclined)
		respDry := c.mutatePod(ctx, &admissionv1.AdmissionRequest{Operation: admissionv1.Create, Namespace: "ml", DryRun: ptr.To(true), Object: runtime.RawExtension{Raw: raw}})
		if !respDry.Allowed {
			t.Fatalf("dryRun failed: %+v", respDry)
		}
		if got := webhookBypassedCount(gang.ReasonOptInDeclined); got != before {
			t.Fatalf("dryRun incremented bypass counter: %d -> %d", before, got)
		}
		evsDry, _ := kube.CoreV1().Events("ml").List(ctx, metav1.ListOptions{})
		if len(evsDry.Items) != 0 {
			t.Fatalf("dryRun emitted events: %+v", evsDry.Items)
		}

		resp := c.mutatePod(ctx, &admissionv1.AdmissionRequest{Operation: admissionv1.Create, Namespace: "ml", Object: runtime.RawExtension{Raw: raw}})
		if !resp.Allowed {
			t.Fatalf("live decline failed: %+v", resp)
		}
		if got := webhookBypassedCount(gang.ReasonOptInDeclined); got != before+1 {
			t.Fatalf("counter %s=%d, want %d", gang.ReasonOptInDeclined, got, before+1)
		}
		evs, _ := kube.CoreV1().Events("ml").List(ctx, metav1.ListOptions{})
		kinds := map[string]int{}
		for _, e := range evs.Items {
			if e.Reason == gang.ReasonOptInDeclined && e.Type == corev1.EventTypeWarning {
				kinds[e.InvolvedObject.Kind]++
			}
		}
		if kinds["RayCluster"] != 1 || kinds["Pod"] != 1 || len(kinds) != 2 {
			t.Fatalf("expected 1 RayCluster + 1 Pod Warning, got %v", kinds)
		}
	})

	t.Run("already_emitted_config_conflict_records_counter_without_duplicate_event", func(t *testing.T) {
		rc := makeCtrlRayCluster("ml", "ray-dec-2", "rc-d2", 1, true, true)
		_ = unstructured.SetNestedMap(rc.Object, map[string]any{"redisAddress": "10.0.0.9:6379"}, "spec", "gcsFaultToleranceOptions")
		kube := k8sfake.NewSimpleClientset(makeTestNode("n1", "10.116.0.0/24"))
		dyn := fake.NewSimpleDynamicClientWithCustomListKinds(runtime.NewScheme(), newTestRayListKinds(), rc)
		c := newTestRayGangController(t, kube, dyn, true, true)
		pod := makeCtrlRayPod("ml", "ray-dec-2", "rc-d2", "head", workload.RayHeadGroupName, true, false)
		pod.Name = "ray-dec-2-head-0"
		raw, _ := json.Marshal(pod)

		before := webhookBypassedCount(gang.ReasonConfigConflict)
		resp := c.mutatePod(ctx, &admissionv1.AdmissionRequest{Operation: admissionv1.Create, Namespace: "ml", Object: runtime.RawExtension{Raw: raw}})
		if !resp.Allowed {
			t.Fatalf("expected allowed bypass, got %+v", resp)
		}
		if got := webhookBypassedCount(gang.ReasonConfigConflict); got != before+1 {
			t.Fatalf("counter %s=%d, want %d", gang.ReasonConfigConflict, got, before+1)
		}
		evs, _ := kube.CoreV1().Events("ml").List(ctx, metav1.ListOptions{})
		podCnt := 0
		for _, e := range evs.Items {
			if e.Reason == gang.ReasonConfigConflict {
				podCnt++
			}
		}
		if podCnt != 1 {
			t.Fatalf("expected exactly 1 ReasonConfigConflict event (no duplicate), got %d (%+v)", podCnt, evs.Items)
		}
	})

	t.Run("non_member_skips_counter_and_event", func(t *testing.T) {
		rc := makeCtrlRayCluster("ml", "ray-dec-3", "rc-d3", 1, true, true)
		kube := k8sfake.NewSimpleClientset(makeTestNode("n1", "10.116.0.0/24"))
		dyn := fake.NewSimpleDynamicClientWithCustomListKinds(runtime.NewScheme(), newTestRayListKinds(), rc)
		c := newTestRayGangController(t, kube, dyn, true, true)
		c.gang.registry = gang.NewRegistry(stubRayDeclineResolver{
			decline: &gang.Decline{Reason: gang.ReasonOptInDeclined, Message: "non-member", NonMember: true},
		})
		pod := makeCtrlRayPod("ml", "ray-dec-3", "rc-d3", "head", workload.RayHeadGroupName, true, false)
		pod.Name = "ray-dec-3-head-0"
		raw, _ := json.Marshal(pod)
		before := webhookBypassedCount(gang.ReasonOptInDeclined)
		resp := c.mutatePod(ctx, &admissionv1.AdmissionRequest{Operation: admissionv1.Create, Namespace: "ml", Object: runtime.RawExtension{Raw: raw}})
		if !resp.Allowed {
			t.Fatalf("expected allowed bypass, got %+v", resp)
		}
		if got := webhookBypassedCount(gang.ReasonOptInDeclined); got != before {
			t.Fatalf("NonMember decline should not increment counter: %d -> %d", before, got)
		}
		evs, _ := kube.CoreV1().Events("ml").List(ctx, metav1.ListOptions{})
		if len(evs.Items) != 0 {
			t.Fatalf("NonMember decline should not emit events, got %+v", evs.Items)
		}
	})
}
