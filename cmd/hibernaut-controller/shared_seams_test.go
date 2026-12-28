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
	"fmt"
	"go/ast"
	"go/parser"
	"go/token"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/go-logr/logr"
	appsv1 "k8s.io/api/apps/v1"
	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/api/resource"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"k8s.io/apimachinery/pkg/types"
	dynamicfake "k8s.io/client-go/dynamic/fake"
	k8sfake "k8s.io/client-go/kubernetes/fake"
	"k8s.io/client-go/tools/cache"
	"k8s.io/utils/ptr"

	"github.com/gke-labs/hibernaut/pkg/gcsstore"
	"github.com/gke-labs/hibernaut/pkg/workload"
)

func TestASTControllerSnapshotDeletesUseGuardedChoke(t *testing.T) {
	fset := token.NewFileSet()
	entries, err := os.ReadDir(".")
	if err != nil {
		t.Fatalf("ReadDir: %v", err)
	}
	allowedDirect := 0
	allowedTombstonePrune := 0
	guardedCalls := 0
	var violations []string

	for _, entry := range entries {
		name := entry.Name()
		if entry.IsDir() || !strings.HasSuffix(name, ".go") || strings.HasSuffix(name, "_test.go") {
			continue
		}
		file, parseErr := parser.ParseFile(fset, filepath.Join(".", name), nil, 0)
		if parseErr != nil {
			t.Fatalf("ParseFile(%s): %v", name, parseErr)
		}
		for _, decl := range file.Decls {
			fnName := ""
			if fd, ok := decl.(*ast.FuncDecl); ok {
				fnName = fd.Name.Name
			}
			ast.Inspect(decl, func(n ast.Node) bool {
				sel, ok := n.(*ast.SelectorExpr)
				if !ok {
					return true
				}
				switch sel.Sel.Name {
				case "DeleteSnapshotInNamespace", "DeleteSnapshot":
					if name == "snapshot_storage.go" && fnName == "deleteSnapshotInNamespaceGuarded" && sel.Sel.Name == "DeleteSnapshotInNamespace" {
						allowedDirect++
					} else {
						pos := fset.Position(sel.Pos())
						violations = append(violations, fmt.Sprintf("%s:%d (in %s): unguarded .%s", name, pos.Line, fnName, sel.Sel.Name))
					}
				case "deleteSnapshotInNamespaceGuarded":
					guardedCalls++
				case "PruneExpiredGangTombstones":
					if name == "gang_crosscluster.go" && fnName == "pruneExpiredGangTombstones" {
						allowedTombstonePrune++
					} else {
						pos := fset.Position(sel.Pos())
						violations = append(violations, fmt.Sprintf("%s:%d (in %s): unguarded .%s", name, pos.Line, fnName, sel.Sel.Name))
					}
				}
				return true
			})
		}
	}

	if len(violations) > 0 {
		t.Fatalf("found unguarded controller snapshot delete references:\n%s", strings.Join(violations, "\n"))
	}
	if allowedDirect != 1 {
		t.Fatalf("expected exactly 1 DeleteSnapshotInNamespace call inside deleteSnapshotInNamespaceGuarded, got %d", allowedDirect)
	}
	if guardedCalls != 5 {
		t.Fatalf("expected exactly 5 callers of deleteSnapshotInNamespaceGuarded, got %d", guardedCalls)
	}
	if allowedTombstonePrune != 1 {
		t.Fatalf("expected exactly 1 PruneExpiredGangTombstones call inside pruneExpiredGangTombstones, got %d", allowedTombstonePrune)
	}
}

func TestDeleteSnapshotInNamespaceGuardedPinAndNoOp(t *testing.T) {
	t.Setenv("GCE_ACCESS_TOKEN", "fake-unit-test-token")
	t.Setenv("GCS_ALLOWED_BUCKETS", "peer-bkt")
	origBackoffs := asyncDeleteExplicitRetryBackoffs
	t.Cleanup(func() {
		asyncDeleteExplicitRetryBackoffs = origBackoffs
	})
	asyncDeleteExplicitRetryBackoffs = []time.Duration{time.Millisecond, time.Millisecond}

	now := time.Date(2026, 12, 23, 12, 0, 0, 0, time.UTC)
	var httpCalls atomic.Int32
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		httpCalls.Add(1)
		w.Header().Set("Content-Type", "application/json")
		_, _ = w.Write([]byte(`{"items":[]}`))
	}))
	defer srv.Close()

	newCtrl := func() *Controller {
		gcsCli := gcsstore.NewClient("owned-bkt", "hibernaut")
		gcsCli.BaseURL = srv.URL
		c := &Controller{
			gcsClient:          gcsCli,
			localBucket:        "owned-bkt",
			nowFn:              func() time.Time { return now },
			log:                logr.Discard(),
			asyncDeletePending: make(map[string]bool),
		}
		wireSyncedTestInformersForExplicitDelete(t, c)
		return c
	}

	ctx := context.Background()

	// Default (multi-node disabled, no override): no-op pin check allows owned delete, refuses peer bucket.
	ctrl := newCtrl()
	if _, pinned, err := ctrl.deleteSnapshotInNamespaceGuarded(ctx, ctrl.gcsClient, "peer-bkt", "ml", "snap-peer"); pinned || err != nil {
		t.Fatalf("peer bucket delete = (pinned=%v, err=%v), want (false, nil)", pinned, err)
	}
	if httpCalls.Load() != 0 {
		t.Fatalf("expected 0 HTTP calls for non-owned peer bucket, got %d", httpCalls.Load())
	}
	if _, pinned, err := ctrl.deleteSnapshotInNamespaceGuarded(ctx, ctrl.gcsClient, "owned-bkt", "ml", "snap-ok"); pinned || err != nil {
		t.Fatalf("default owned delete = (pinned=%v, err=%v), want (false, nil)", pinned, err)
	}
	if httpCalls.Load() == 0 {
		t.Fatal("expected owned delete to reach GCS when multi-node is disabled")
	}

	// Both explicit pin and pin-check error fail closed across all 5 controller delete paths.
	sentinelErr := errors.New("gang pin lookup failed")
	for _, tc := range []struct {
		name    string
		pinned  bool
		pinErr  error
		wantErr error
	}{
		{name: "pinned", pinned: true, pinErr: nil, wantErr: nil},
		{name: "pin_error_fail_closed", pinned: false, pinErr: sentinelErr, wantErr: sentinelErr},
	} {
		t.Run(tc.name, func(t *testing.T) {
			httpCalls.Store(0)
			var pinCalls atomic.Int32
			c := newCtrl()
			c.gangPinCheckFn = func(_ context.Context, bucket, ns, snapID string) (bool, error) {
				pinCalls.Add(1)
				return tc.pinned, tc.pinErr
			}

			// 1. deleteSnapshotInOwnedBuckets
			if _, err := c.deleteSnapshotInOwnedBuckets(ctx, "ml", "snap-1", []string{"owned-bkt"}); !errors.Is(err, tc.wantErr) {
				t.Fatalf("deleteSnapshotInOwnedBuckets err = %v, want %v", err, tc.wantErr)
			}

			// 2. executeExplicitStatusFirstBucketDelete (must stop on first attempt, no retry loop)
			before := pinCalls.Load()
			c.executeExplicitStatusFirstBucketDelete(ctx, c.gcsClient, "owned-bkt", "ml", "snap-2", 0, false)
			if got := pinCalls.Load() - before; got != 1 {
				t.Fatalf("executeExplicitStatusFirstBucketDelete invoked pin check %d times, want 1", got)
			}

			// 3. runAsyncDeleteTask (bucket-scoped)
			c.asyncDeleteWG.Add(1)
			c.asyncDeletePending["k3"] = true
			c.runAsyncDeleteTask(ctx, asyncDeleteTask{
				dedupKey: "k3",
				bucket:   "owned-bkt",
				ns:       "ml",
				snapID:   "snap-3",
			})

			// 4. enqueueAsyncDeleteTaskWithStatus (nil channel inline sync path)
			c.enqueueAsyncDeleteTaskWithStatus(ctx, "owned-bkt", "ml", "snap-4", false)

			// 5. enqueueAsyncDeleteTaskWithStatus (full queue sync fallback path)
			c.asyncDeleteCh = make(chan asyncDeleteTask, 1)
			c.asyncDeleteCh <- asyncDeleteTask{dedupKey: "blocker"}
			c.enqueueAsyncDeleteTaskWithStatus(ctx, "owned-bkt", "ml", "snap-5", false)

			if got := httpCalls.Load(); got != 0 {
				t.Fatalf("expected 0 GCS HTTP calls while pinned/erroring, got %d", got)
			}
		})
	}
}

func TestStatefulSetOrdinalsStartDesiredAndGC(t *testing.T) {
	ctx := context.Background()
	gpuPodSpec := corev1.PodSpec{
		Containers: []corev1.Container{{
			Name:  "trainer",
			Image: "example.com/trainer:v1",
			Resources: corev1.ResourceRequirements{
				Limits: corev1.ResourceList{"nvidia.com/gpu": resource.MustParse("1")},
			},
		}},
	}
	sts := &appsv1.StatefulSet{
		ObjectMeta: metav1.ObjectMeta{
			Namespace:   "ml",
			Name:        "web",
			UID:         "uid-web",
			Labels:      map[string]string{labelEnabled: "true"},
			Annotations: map[string]string{workload.AnnotationAllowStatefulSet: "true"},
		},
		Spec: appsv1.StatefulSetSpec{
			Replicas: ptr.To[int32](2),
			Ordinals: &appsv1.StatefulSetOrdinals{Start: 3},
			Template: corev1.PodTemplateSpec{Spec: gpuPodSpec},
		},
	}
	hostNetSpec := *gpuPodSpec.DeepCopy()
	hostNetSpec.HostNetwork = true
	hostSTS := &appsv1.StatefulSet{
		ObjectMeta: metav1.ObjectMeta{
			Namespace:   "ml",
			Name:        "hnet",
			UID:         "uid-hnet",
			Labels:      map[string]string{labelEnabled: "true"},
			Annotations: map[string]string{workload.AnnotationAllowStatefulSet: "true"},
		},
		Spec: appsv1.StatefulSetSpec{
			Replicas: ptr.To[int32](2),
			Ordinals: &appsv1.StatefulSetOrdinals{Start: 5},
			Template: corev1.PodTemplateSpec{Spec: hostNetSpec},
		},
	}
	lwsSTS := &appsv1.StatefulSet{
		ObjectMeta: metav1.ObjectMeta{
			Namespace: "ml",
			Name:      "svc",
			UID:       "uid-svc",
			Labels: map[string]string{
				labelEnabled:          "true",
				workload.LabelLWSName: "svc",
				workload.LabelLWSSize: "1",
			},
		},
		Spec: appsv1.StatefulSetSpec{
			Replicas: ptr.To[int32](2),
			Ordinals: &appsv1.StatefulSetOrdinals{Start: 2},
			Template: corev1.PodTemplateSpec{Spec: gpuPodSpec},
		},
	}

	preExistingCR := func(name, wlName string) *unstructured.Unstructured {
		return &unstructured.Unstructured{
			Object: map[string]interface{}{
				"apiVersion": "hibernaut.gke.io/v1alpha1",
				"kind":       "Hibernaut",
				"metadata":   map[string]interface{}{"name": name, "namespace": "ml"},
				"spec":       map[string]interface{}{"workloadKind": workload.KindStatefulSet, "workloadName": wlName},
				"status":     map[string]interface{}{"phase": "Pending"},
			},
		}
	}

	k8sClient := k8sfake.NewSimpleClientset(sts, hostSTS, lwsSTS)
	dynClient := dynamicfake.NewSimpleDynamicClientWithCustomListKinds(
		runtime.NewScheme(),
		map[schema.GroupVersionResource]string{
			hibernautGVR:  "HibernautList",
			jobSetGVR:     "JobSetList",
			pyTorchJobGVR: "PyTorchJobList",
		},
		preExistingCR("sts-hnet-0", "hnet"),
		preExistingCR("sts-hnet-5", "hnet"),
		preExistingCR("sts-hnet-6", "hnet"),
	)
	ctrl := &Controller{
		clientset: k8sClient,
		dynClient: dynClient,
		log:       logr.Discard(),
	}

	desired, _, err := ctrl.collectDesiredMigrations(ctx)
	if err != nil {
		t.Fatalf("collectDesiredMigrations: %v", err)
	}
	for _, wantKey := range []string{"ml/sts-web-3", "ml/sts-web-4", "ml/lws-svc-2", "ml/lws-svc-3"} {
		if _, ok := desired[wantKey]; !ok {
			t.Errorf("missing desired migration %q; got keys=%v", wantKey, desired)
		}
	}
	for _, badKey := range []string{"ml/sts-web-0", "ml/sts-web-1", "ml/sts-web-2", "ml/sts-web-5", "ml/lws-svc-0", "ml/lws-svc-1"} {
		if _, ok := desired[badKey]; ok {
			t.Errorf("unexpected desired migration %q for non-zero ordinals.start", badKey)
		}
	}

	// Host-namespace bypass marks ordinals [5, 7), not ordinal 0.
	for _, tc := range []struct {
		name         string
		wantBypassed bool
	}{
		{"sts-hnet-0", false},
		{"sts-hnet-5", true},
		{"sts-hnet-6", true},
	} {
		got, gErr := dynClient.Resource(hibernautGVR).Namespace("ml").Get(ctx, tc.name, metav1.GetOptions{})
		if gErr != nil {
			t.Fatalf("get %s: %v", tc.name, gErr)
		}
		phase, _, _ := unstructured.NestedString(got.Object, "status", "phase")
		if (phase == "Bypassed") != tc.wantBypassed {
			t.Errorf("%s phase = %q, wantBypassed=%v", tc.name, phase, tc.wantBypassed)
		}
	}

	// GC live-desired check honors [start, start+replicas).
	for _, tc := range []struct {
		name   string
		wlName string
		want   bool
	}{
		{"sts-web-0", "web", false},
		{"sts-web-2", "web", false},
		{"sts-web-3", "web", true},
		{"sts-web-4", "web", true},
		{"sts-web-5", "web", false},
		{"lws-svc-0", "svc", false},
		{"lws-svc-2", "svc", true},
		{"lws-svc-3", "svc", true},
		{"lws-svc-4", "svc", false},
	} {
		ok, dErr := ctrl.isMigrationDesiredLiveInAPIServer(ctx, preExistingCR(tc.name, tc.wlName))
		if dErr != nil || ok != tc.want {
			t.Errorf("isMigrationDesiredLiveInAPIServer(%s) = (%v, %v), want (%v, nil)", tc.name, ok, dErr, tc.want)
		}
	}
}

func TestOptionalCRDStateTableGangKinds(t *testing.T) {
	ctx := context.Background()
	cases := []struct {
		kind       string
		gvr        schema.GroupVersionResource
		slug       string
		apiVersion string
	}{
		{workload.KindJobSet, jobSetGVR, "jobset", "jobset.x-k8s.io/v1alpha2"},
		{workload.KindPyTorchJob, pyTorchJobGVR, "pytorchjob", "kubeflow.org/v1"},
		{workload.KindTrainJob, trainJobGVR, "trainjob", "trainer.kubeflow.org/v1alpha1"},
		{workload.KindLeaderWorkerSet, lwsGVR, "leaderworkerset", "leaderworkerset.x-k8s.io/v1"},
		{workload.KindLWS, lwsGVR, "leaderworkerset", "leaderworkerset.x-k8s.io/v1"},
		{workload.KindRayCluster, rayClusterGVR, "raycluster", "ray.io/v1"},
		{workload.KindRayJob, rayJobGVR, "rayjob", "ray.io/v1"},
	}

	for _, tc := range cases {
		if got := defaultOwnerAPIVersionForKind(tc.kind); got != tc.apiVersion {
			t.Errorf("defaultOwnerAPIVersionForKind(%q) = %q, want %q", tc.kind, got, tc.apiVersion)
		}
		ctrl := &Controller{
			log:               logr.Discard(),
			optionalCRDStates: map[schema.GroupVersionResource]optionalCRDState{tc.gvr: optionalCRDStateAbsent},
		}
		ctrl.informerGen.Store(1)
		ctrl.informersSynced.Store(true)
		if got := ctrl.optionalCRDStateForWorkloadKind(tc.kind); got != optionalCRDStateAbsent {
			t.Errorf("%s absent state = %v", tc.kind, got)
		}
		if got := ctrl.unsyncedOrForbiddenOptionalWorkloadCRD(); got != "" {
			t.Errorf("%s absent skip reason = %q, want empty", tc.kind, got)
		}
		sm := &unstructured.Unstructured{
			Object: map[string]interface{}{
				"apiVersion": "hibernaut.gke.io/v1alpha1",
				"kind":       "Hibernaut",
				"metadata":   map[string]interface{}{"name": "m-1", "namespace": "ml"},
				"spec":       map[string]interface{}{"workloadKind": tc.kind, "workloadName": "w-1"},
			},
		}
		for _, st := range []optionalCRDState{optionalCRDStateUnsynced, optionalCRDStateForbidden} {
			ctrl.optionalCRDStates[tc.gvr] = st
			if got := ctrl.optionalCRDStateForWorkloadKind(tc.kind); got != st {
				t.Errorf("%s state = %v, want %v", tc.kind, got, st)
			}
			wantReason := "optional_crd_" + tc.slug + "_" + st.String()
			if got := ctrl.unsyncedOrForbiddenOptionalWorkloadCRD(); got != wantReason {
				t.Errorf("%s skip reason = %q, want %q", tc.kind, got, wantReason)
			}
			if desired, err := ctrl.isMigrationDesiredLiveInAPIServer(ctx, sm); err != nil || !desired {
				t.Errorf("%s (%s) isMigrationDesiredLiveInAPIServer = (%v, %v), want (true, nil)", tc.kind, st, desired, err)
			}
		}
	}

	// Verify synced cached getters for the four gang CRDs.
	mkLister := func(gvr schema.GroupVersionResource, kind, name string) cache.GenericLister {
		idx := cache.NewIndexer(cache.MetaNamespaceKeyFunc, cache.Indexers{cache.NamespaceIndex: cache.MetaNamespaceIndexFunc})
		_ = idx.Add(&unstructured.Unstructured{
			Object: map[string]interface{}{
				"apiVersion": gvr.GroupVersion().String(),
				"kind":       kind,
				"metadata":   map[string]interface{}{"name": name, "namespace": "ml"},
			},
		})
		return cache.NewGenericLister(idx, gvr.GroupResource())
	}
	yes := func() bool { return true }
	ctrl := &Controller{
		trainJobLister:           mkLister(trainJobGVR, workload.KindTrainJob, "tj1"),
		trainJobInformerSynced:   yes,
		lwsLister:                mkLister(lwsGVR, workload.KindLeaderWorkerSet, "lws1"),
		lwsInformerSynced:        yes,
		rayClusterLister:         mkLister(rayClusterGVR, workload.KindRayCluster, "rc1"),
		rayClusterInformerSynced: yes,
		rayJobLister:             mkLister(rayJobGVR, workload.KindRayJob, "rj1"),
		rayJobInformerSynced:     yes,
	}
	ctrl.informersSynced.Store(true)
	if ctrl.getCachedTrainJobReadOnly("ml", "tj1") == nil ||
		ctrl.getCachedLWSReadOnly("ml", "lws1") == nil ||
		ctrl.getCachedRayClusterReadOnly("ml", "rc1") == nil ||
		ctrl.getCachedRayJobReadOnly("ml", "rj1") == nil {
		t.Fatal("expected all four synced gang CRD cached getters to return objects")
	}
	if ctrl.getCachedTrainJobReadOnly("", "tj1") != nil {
		t.Fatal("expected empty namespace lookup to return nil")
	}
}

func TestHydrationOwnerKindAndNameOverride(t *testing.T) {
	ctrl := &Controller{log: logr.Discard()}
	obj, _, _, _, err := ctrl.buildHydratedHibernautDeferringCleanup(context.Background(), desiredMigration{
		Namespace:    "ml",
		Name:         "sts-lws-0-1",
		LogicalKey:   "ml/sts-lws-0-1",
		WorkloadKind: workload.KindStatefulSet,
		WorkloadName: "lws-0",
		OwnerAPIVer:  "leaderworkerset.x-k8s.io/v1",
		OwnerKind:    workload.KindLeaderWorkerSet,
		OwnerName:    "lws",
		OwnerUID:     types.UID("uid-lws"),
	}, true, false)
	if err != nil {
		t.Fatalf("buildHydratedHibernautDeferringCleanup: %v", err)
	}
	refs := obj.GetOwnerReferences()
	if len(refs) != 1 || refs[0].Kind != workload.KindLeaderWorkerSet || refs[0].Name != "lws" || refs[0].UID != "uid-lws" {
		t.Fatalf("unexpected ownerReferences: %+v", refs)
	}
}
