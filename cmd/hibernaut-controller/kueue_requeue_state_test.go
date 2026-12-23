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
	"errors"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/go-logr/logr"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/client-go/dynamic"
	dynamicfake "k8s.io/client-go/dynamic/fake"
	k8sfake "k8s.io/client-go/kubernetes/fake"
	k8stesting "k8s.io/client-go/testing"
	"k8s.io/client-go/tools/cache"

	"github.com/gke-labs/hibernaut/pkg/workload"
)

func TestStockoutEvictionRequeueBackoffGating(t *testing.T) {
	ctx := context.Background()
	now := time.Date(2026, 12, 15, 16, 0, 0, 0, time.UTC)
	listKinds := map[schema.GroupVersionResource]string{
		hibernautGVR:              "HibernautList",
		kueueWorkloadV1Beta2GVR:   "WorkloadList",
		kueueWorkloadV1Beta1GVR:   "WorkloadList",
		kueueLocalQueueV1Beta2GVR: "LocalQueueList",
		kueueLocalQueueV1Beta1GVR: "LocalQueueList",
	}

	for _, tc := range []struct {
		name          string
		crossCluster  bool
		holdEnabled   bool
		mkOriginLabel string
		wantRequeueAt bool
	}{
		{name: "single_cluster_omits_requeueAt", crossCluster: false, holdEnabled: false, wantRequeueAt: false},
		{name: "held_multikueue_omits_requeueAt", crossCluster: true, holdEnabled: true, wantRequeueAt: false},
		{name: "unheld_multikueue_sets_requeueAt", crossCluster: true, holdEnabled: false, wantRequeueAt: true},
		{name: "unheld_multikueue_origin_label_sets_requeueAt", crossCluster: false, holdEnabled: false, mkOriginLabel: "manager-a", wantRequeueAt: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			wlLabels := map[string]interface{}{}
			if tc.mkOriginLabel != "" {
				wlLabels[workload.LabelKueueMultiKueueOrigin] = tc.mkOriginLabel
			}
			wl := &unstructured.Unstructured{
				Object: map[string]interface{}{
					"apiVersion": "kueue.x-k8s.io/v1beta2",
					"kind":       "Workload",
					"metadata": map[string]interface{}{
						"name":      "job-train-abcde",
						"namespace": "default",
						"labels":    wlLabels,
						"ownerReferences": []interface{}{
							map[string]interface{}{
								"apiVersion": "batch/v1",
								"kind":       workload.KindJob,
								"name":       "train",
								"uid":        "uid-job-1",
							},
						},
					},
					"status": map[string]interface{}{},
				},
			}
			sm := &unstructured.Unstructured{
				Object: map[string]interface{}{
					"apiVersion": "hibernaut.gke.io/v1alpha1",
					"kind":       "Hibernaut",
					"metadata":   map[string]interface{}{"name": "job-train", "namespace": "default"},
					"status":     map[string]interface{}{"phase": "Migrating"},
				},
			}
			dc := dynamicfake.NewSimpleDynamicClientWithCustomListKinds(runtime.NewScheme(), listKinds, wl, sm)
			ctrl := &Controller{
				clientset:                     k8sfake.NewSimpleClientset(),
				dynClient:                     dc,
				log:                           logr.Discard(),
				nowFn:                         func() time.Time { return now },
				multiKueueStockoutHoldEnabled: tc.holdEnabled,
			}
			dm := desiredMigration{
				Namespace:    "default",
				Name:         "job-train",
				WorkloadKind: workload.KindJob,
				WorkloadName: "train",
				OwnerUID:     types.UID("uid-job-1"),
				CrossCluster: tc.crossCluster,
			}
			ctrl.evictWorkloadOnStockout(ctx, sm, dm, nil, 5*time.Minute)

			got, err := dc.Resource(kueueWorkloadV1Beta2GVR).Namespace("default").Get(ctx, "job-train-abcde", metav1.GetOptions{})
			if err != nil {
				t.Fatalf("get workload: %v", err)
			}
			if !isUnstructuredConditionTrue(got, "Evicted") {
				t.Fatalf("expected Evicted=True, got status=%#v", got.Object["status"])
			}
			rqAt, found, _ := unstructured.NestedString(got.Object, "status", "requeueState", "requeueAt")
			if tc.wantRequeueAt && (!found || rqAt == "") {
				t.Fatalf("expected requeueAt to be set, got found=%v val=%q", found, rqAt)
			}
			if !tc.wantRequeueAt && found && rqAt != "" {
				t.Fatalf("expected requeueAt omitted, got %q", rqAt)
			}
		})
	}
}

func TestReconcileExpiredControllerRequeueAt(t *testing.T) {
	ctx := context.Background()
	now := time.Date(2026, 12, 15, 16, 10, 0, 0, time.UTC)
	expired := now.Add(-1 * time.Minute).Format(time.RFC3339)
	future := now.Add(5 * time.Minute).Format(time.RFC3339)
	listKinds := map[schema.GroupVersionResource]string{
		kueueWorkloadV1Beta2GVR: "WorkloadList",
		kueueWorkloadV1Beta1GVR: "WorkloadList",
	}

	makeWL := func(name, rqAt string, evicted bool, manager, fieldsJSON string) *unstructured.Unstructured {
		condStatus := "False"
		if evicted {
			condStatus = "True"
		}
		wl := &unstructured.Unstructured{
			Object: map[string]interface{}{
				"apiVersion": "kueue.x-k8s.io/v1beta2",
				"kind":       "Workload",
				"metadata": map[string]interface{}{
					"name":            name,
					"namespace":       "default",
					"resourceVersion": "42",
				},
				"status": map[string]interface{}{
					"conditions": []interface{}{
						map[string]interface{}{"type": "Evicted", "status": condStatus},
					},
					"requeueState": map[string]interface{}{
						"count":     int64(2),
						"requeueAt": rqAt,
					},
				},
			},
		}
		if manager != "" && fieldsJSON != "" {
			wl.SetManagedFields([]metav1.ManagedFieldsEntry{{
				Manager:     manager,
				Subresource: "status",
				FieldsType:  "FieldsV1",
				FieldsV1:    &metav1.FieldsV1{Raw: []byte(fieldsJSON)},
			}})
		}
		return wl
	}

	const ownsRequeueAt = `{"f:status":{"f:requeueState":{"f:requeueAt":{}}}}`
	const ownsCountOnly = `{"f:status":{"f:requeueState":{"f:count":{}}}}`

	wlCtrlOwned := makeWL("wl-ctrl-owned", expired, true, hibernautControllerFieldManager, ownsRequeueAt)
	wlKueueOwned := makeWL("wl-kueue-owned", expired, true, "kueue-admission", ownsRequeueAt)
	wlCountOnly := makeWL("wl-count-only", expired, true, hibernautControllerFieldManager, ownsCountOnly)
	wlNoManaged := makeWL("wl-no-managed", expired, true, "", "")
	wlFuture := makeWL("wl-future", future, true, hibernautControllerFieldManager, ownsRequeueAt)
	wlNotEvicted := makeWL("wl-not-evicted", expired, false, hibernautControllerFieldManager, ownsRequeueAt)

	dc := dynamicfake.NewSimpleDynamicClientWithCustomListKinds(
		runtime.NewScheme(), listKinds,
		wlCtrlOwned, wlKueueOwned, wlCountOnly, wlNoManaged, wlFuture, wlNotEvicted,
	)

	// Simulate a single optimistic-concurrency conflict on wl-ctrl-owned and verify retry succeeds.
	var conflictsInjected atomic.Int32
	dc.PrependReactor("update", "workloads", func(action k8stesting.Action) (bool, runtime.Object, error) {
		ua, ok := action.(k8stesting.UpdateAction)
		if !ok || ua.GetSubresource() != "status" {
			return false, nil, nil
		}
		obj, _ := ua.GetObject().(*unstructured.Unstructured)
		if obj != nil && obj.GetName() == "wl-ctrl-owned" && conflictsInjected.Add(1) == 1 {
			return true, nil, apierrors.NewConflict(kueueWorkloadV1Beta2GVR.GroupResource(), "wl-ctrl-owned", errors.New("conflict"))
		}
		return false, nil, nil
	})

	ctrl := &Controller{
		dynClient: dc,
		log:       logr.Discard(),
		nowFn:     func() time.Time { return now },
	}
	ctrl.reconcileExpiredControllerRequeueAt(ctx)

	if conflictsInjected.Load() != 2 {
		t.Fatalf("expected 2 UpdateStatus attempts (1 conflict + 1 retry) for wl-ctrl-owned, got %d", conflictsInjected.Load())
	}

	checkRQ := func(name string, wantPresent bool) {
		t.Helper()
		got, err := dc.Resource(kueueWorkloadV1Beta2GVR).Namespace("default").Get(ctx, name, metav1.GetOptions{})
		if err != nil {
			t.Fatalf("get %s: %v", name, err)
		}
		_, found, _ := unstructured.NestedString(got.Object, "status", "requeueState", "requeueAt")
		if found != wantPresent {
			t.Fatalf("%s: requeueAt found=%v, want %v", name, found, wantPresent)
		}
		cnt, _, _ := unstructured.NestedInt64(got.Object, "status", "requeueState", "count")
		if cnt != 2 {
			t.Fatalf("%s: expected requeueState.count preserved at 2, got %d", name, cnt)
		}
	}
	checkRQ("wl-ctrl-owned", false)
	checkRQ("wl-kueue-owned", true)
	checkRQ("wl-count-only", true)
	checkRQ("wl-no-managed", true)
	checkRQ("wl-future", true)
	checkRQ("wl-not-evicted", true)
}

type deadlineCheckingDynamicClient struct {
	dynamic.Interface
	getHasDeadline    *atomic.Bool
	updateHasDeadline *atomic.Bool
}

func (d *deadlineCheckingDynamicClient) Resource(resource schema.GroupVersionResource) dynamic.NamespaceableResourceInterface {
	return &deadlineCheckingNSResource{
		NamespaceableResourceInterface: d.Interface.Resource(resource),
		getHasDeadline:                 d.getHasDeadline,
		updateHasDeadline:              d.updateHasDeadline,
	}
}

type deadlineCheckingNSResource struct {
	dynamic.NamespaceableResourceInterface
	getHasDeadline    *atomic.Bool
	updateHasDeadline *atomic.Bool
}

func (d *deadlineCheckingNSResource) Namespace(ns string) dynamic.ResourceInterface {
	return &deadlineCheckingResource{
		ResourceInterface: d.NamespaceableResourceInterface.Namespace(ns),
		getHasDeadline:    d.getHasDeadline,
		updateHasDeadline: d.updateHasDeadline,
	}
}

type deadlineCheckingResource struct {
	dynamic.ResourceInterface
	getHasDeadline    *atomic.Bool
	updateHasDeadline *atomic.Bool
}

func (d *deadlineCheckingResource) Get(ctx context.Context, name string, opts metav1.GetOptions, subresources ...string) (*unstructured.Unstructured, error) {
	if _, ok := ctx.Deadline(); ok {
		d.getHasDeadline.Store(true)
	}
	return d.ResourceInterface.Get(ctx, name, opts, subresources...)
}

func (d *deadlineCheckingResource) UpdateStatus(ctx context.Context, obj *unstructured.Unstructured, opts metav1.UpdateOptions) (*unstructured.Unstructured, error) {
	if _, ok := ctx.Deadline(); ok {
		d.updateHasDeadline.Store(true)
	}
	return d.ResourceInterface.UpdateStatus(ctx, obj, opts)
}

func TestReconcileExpiredControllerRequeueAtCacheIndexMemoAndBackoff(t *testing.T) {
	ctx := context.Background()
	var nowMu sync.Mutex
	now := time.Date(2026, 12, 15, 16, 10, 0, 0, time.UTC)
	getNow := func() time.Time {
		nowMu.Lock()
		defer nowMu.Unlock()
		return now
	}
	advance := func(d time.Duration) {
		nowMu.Lock()
		now = now.Add(d)
		nowMu.Unlock()
	}
	expired := now.Add(-1 * time.Minute).Format(time.RFC3339)
	listKinds := map[schema.GroupVersionResource]string{
		kueueWorkloadV1Beta2GVR: "WorkloadList",
		kueueWorkloadV1Beta1GVR: "WorkloadList",
	}
	const ownsRequeueAt = `{"f:status":{"f:requeueState":{"f:requeueAt":{}}}}`

	makeWL := func(apiVersion, name, uid, rv, manager, subresource string, evicted bool) *unstructured.Unstructured {
		condStatus := "False"
		if evicted {
			condStatus = "True"
		}
		wl := &unstructured.Unstructured{
			Object: map[string]interface{}{
				"apiVersion": apiVersion,
				"kind":       "Workload",
				"metadata": map[string]interface{}{
					"name":            name,
					"namespace":       "default",
					"uid":             uid,
					"resourceVersion": rv,
				},
				"status": map[string]interface{}{
					"conditions": []interface{}{
						map[string]interface{}{"type": "Evicted", "status": condStatus},
					},
					"requeueState": map[string]interface{}{
						"count":     int64(1),
						"requeueAt": expired,
					},
				},
			},
		}
		if manager != "" {
			wl.SetManagedFields([]metav1.ManagedFieldsEntry{{
				Manager:     manager,
				Subresource: subresource,
				FieldsType:  "FieldsV1",
				FieldsV1:    &metav1.FieldsV1{Raw: []byte(ownsRequeueAt)},
			}})
		}
		return wl
	}

	// 1. Transform preserves status.requeueState while stripping managedFields,
	// indexed lister skips LIST and non-evicted Workloads, and calls receive deadlines.
	t.Run("transform_and_eviction_index_and_deadlines", func(t *testing.T) {
		wlLive := makeWL("kueue.x-k8s.io/v1beta2", "wl-cached", "uid-cached", "10", hibernautControllerFieldManager, "status", true)
		wlMainSub := makeWL("kueue.x-k8s.io/v1beta2", "wl-empty-subresource", "uid-empty-sub", "11", hibernautControllerFieldManager, "", true)
		wlIdle := makeWL("kueue.x-k8s.io/v1beta2", "wl-idle", "uid-idle", "12", hibernautControllerFieldManager, "status", false)
		dc := dynamicfake.NewSimpleDynamicClientWithCustomListKinds(runtime.NewScheme(), listKinds, wlLive, wlMainSub, wlIdle)
		var listCalls atomic.Int32
		dc.PrependReactor("list", "workloads", func(action k8stesting.Action) (bool, runtime.Object, error) {
			listCalls.Add(1)
			return false, nil, nil
		})
		var getDL, updDL atomic.Bool
		wrappedDC := &deadlineCheckingDynamicClient{
			Interface:         dc,
			getHasDeadline:    &getDL,
			updateHasDeadline: &updDL,
		}
		ctrl := &Controller{
			dynClient: wrappedDC,
			log:       logr.Discard(),
			nowFn:     getNow,
		}
		tf := ctrl.informerTransformFunc()
		indexer := cache.NewIndexer(cache.MetaNamespaceKeyFunc, cache.Indexers{cache.NamespaceIndex: cache.MetaNamespaceIndexFunc})
		evIdx := &kueueEvictionIndex{}
		for _, src := range []*unstructured.Unstructured{wlLive, wlMainSub, wlIdle} {
			out, err := tf(src.DeepCopy())
			if err != nil {
				t.Fatalf("transform %s: %v", src.GetName(), err)
			}
			slim := out.(*unstructured.Unstructured)
			if len(slim.GetManagedFields()) != 0 {
				t.Fatalf("expected managedFields stripped for %s", src.GetName())
			}
			gotRQ, found, _ := unstructured.NestedString(slim.Object, "status", "requeueState", "requeueAt")
			if !found || gotRQ != expired {
				t.Fatalf("expected status.requeueState.requeueAt preserved for %s, got found=%v val=%q", src.GetName(), found, gotRQ)
			}
			if err := indexer.Add(slim); err != nil {
				t.Fatalf("indexer.Add: %v", err)
			}
			evIdx.Upsert(slim)
		}
		ctrl.kueueWorkloadLister = cache.NewGenericLister(indexer, kueueWorkloadV1Beta2GVR.GroupResource())
		ctrl.kueueWorkloadInformerSynced = func() bool { return true }
		ctrl.kueueEvictionIdx = evIdx
		ctrl.kueueEvictionIdxReady.Store(true)
		ctrl.informerGen.Store(1)
		// When informerGen > 0 and listersReady() is false, return early with 0 API calls.
		ctrl.informersSynced.Store(false)
		ctrl.reconcileExpiredControllerRequeueAt(ctx)
		if len(dc.Actions()) != 0 {
			t.Fatalf("expected 0 API calls while listers not ready, got %d", len(dc.Actions()))
		}

		ctrl.informersSynced.Store(true)
		ctrl.reconcileExpiredControllerRequeueAt(ctx)
		if listCalls.Load() != 0 {
			t.Fatalf("expected 0 LIST calls when eviction index is ready, got %d", listCalls.Load())
		}
		if !getDL.Load() || !updDL.Load() {
			t.Fatalf("expected bounded deadlines on Get (%v) and UpdateStatus (%v)", getDL.Load(), updDL.Load())
		}
		gotCleared, err := dc.Resource(kueueWorkloadV1Beta2GVR).Namespace("default").Get(ctx, "wl-cached", metav1.GetOptions{})
		if err != nil {
			t.Fatalf("get wl-cached: %v", err)
		}
		if _, found, _ := unstructured.NestedString(gotCleared.Object, "status", "requeueState", "requeueAt"); found {
			t.Fatal("expected wl-cached requeueAt cleared")
		}
		gotEmptySub, err := dc.Resource(kueueWorkloadV1Beta2GVR).Namespace("default").Get(ctx, "wl-empty-subresource", metav1.GetOptions{})
		if err != nil {
			t.Fatalf("get wl-empty-subresource: %v", err)
		}
		if _, found, _ := unstructured.NestedString(gotEmptySub.Object, "status", "requeueState", "requeueAt"); !found {
			t.Fatal("expected managedFields entry with empty subresource NOT to be cleared")
		}
	})

	// 2. v1beta1 Workload clearing succeeds using v1beta1 GVR.
	t.Run("v1beta1_workload_cleared", func(t *testing.T) {
		wlV1B1 := makeWL("kueue.x-k8s.io/v1beta1", "wl-v1b1", "uid-v1b1", "7", hibernautControllerFieldManager, "status", true)
		dc := dynamicfake.NewSimpleDynamicClientWithCustomListKinds(runtime.NewScheme(), listKinds, wlV1B1)
		ctrl := &Controller{dynClient: dc, log: logr.Discard(), nowFn: getNow}
		ctrl.reconcileExpiredControllerRequeueAt(ctx)
		got, err := dc.Resource(kueueWorkloadV1Beta1GVR).Namespace("default").Get(ctx, "wl-v1b1", metav1.GetOptions{})
		if err != nil {
			t.Fatalf("get wl-v1b1: %v", err)
		}
		if _, found, _ := unstructured.NestedString(got.Object, "status", "requeueState", "requeueAt"); found {
			t.Fatal("expected v1beta1 Workload requeueAt cleared")
		}
	})

	// 3. Multi-pass UID->RV negative memoization for foreign-owned Workloads.
	t.Run("foreign_owned_uid_rv_memoization", func(t *testing.T) {
		wlForeign := makeWL("kueue.x-k8s.io/v1beta2", "wl-foreign", "uid-foreign", "10", "kueue-admission", "status", true)
		dc := dynamicfake.NewSimpleDynamicClientWithCustomListKinds(runtime.NewScheme(), listKinds, wlForeign)
		var getCalls atomic.Int32
		dc.PrependReactor("get", "workloads", func(action k8stesting.Action) (bool, runtime.Object, error) {
			getCalls.Add(1)
			return false, nil, nil
		})
		ctrl := &Controller{dynClient: dc, log: logr.Discard(), nowFn: getNow}
		ctrl.reconcileExpiredControllerRequeueAt(ctx)
		if getCalls.Load() != 1 {
			t.Fatalf("pass 1: expected 1 Get, got %d", getCalls.Load())
		}
		ctrl.reconcileExpiredControllerRequeueAt(ctx)
		if getCalls.Load() != 1 {
			t.Fatalf("pass 2 (same RV): expected memoized skip (1 Get total), got %d", getCalls.Load())
		}
		updated := wlForeign.DeepCopy()
		updated.SetResourceVersion("11")
		if _, err := dc.Resource(kueueWorkloadV1Beta2GVR).Namespace("default").Update(ctx, updated, metav1.UpdateOptions{}); err != nil {
			t.Fatalf("update RV: %v", err)
		}
		ctrl.reconcileExpiredControllerRequeueAt(ctx)
		if getCalls.Load() != 2 {
			t.Fatalf("pass 3 (bumped RV): expected 2 Gets total, got %d", getCalls.Load())
		}
		ctrl.resetRequeueAtMemo()
		ctrl.reconcileExpiredControllerRequeueAt(ctx)
		if getCalls.Load() != 3 {
			t.Fatalf("pass 4 (after leader reset): expected 3 Gets total, got %d", getCalls.Load())
		}
	})

	// 4. Persistent non-conflict UpdateStatus error triggers backoff (5s initial).
	t.Run("persistent_update_status_error_backoff", func(t *testing.T) {
		wlErr := makeWL("kueue.x-k8s.io/v1beta2", "wl-err", "uid-err", "20", hibernautControllerFieldManager, "status", true)
		dc := dynamicfake.NewSimpleDynamicClientWithCustomListKinds(runtime.NewScheme(), listKinds, wlErr)
		var updCalls atomic.Int32
		dc.PrependReactor("update", "workloads", func(action k8stesting.Action) (bool, runtime.Object, error) {
			updCalls.Add(1)
			return true, nil, apierrors.NewInternalError(errors.New("apiserver error"))
		})
		ctrl := &Controller{dynClient: dc, log: logr.Discard(), nowFn: getNow}
		ctrl.reconcileExpiredControllerRequeueAt(ctx)
		if updCalls.Load() != 1 {
			t.Fatalf("expected 1 initial UpdateStatus call, got %d", updCalls.Load())
		}
		advance(4 * time.Second)
		ctrl.reconcileExpiredControllerRequeueAt(ctx)
		if updCalls.Load() != 1 {
			t.Fatalf("expected UpdateStatus skipped during 5s backoff, got %d", updCalls.Load())
		}
		advance(2 * time.Second)
		ctrl.reconcileExpiredControllerRequeueAt(ctx)
		if updCalls.Load() != 2 {
			t.Fatalf("expected UpdateStatus retried after 5s backoff, got %d", updCalls.Load())
		}
	})
}
