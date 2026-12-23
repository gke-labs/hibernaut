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
	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"k8s.io/client-go/discovery"
	fakediscovery "k8s.io/client-go/discovery/fake"
	"k8s.io/client-go/dynamic"
	"k8s.io/client-go/dynamic/dynamicinformer"
	dynamicfake "k8s.io/client-go/dynamic/fake"
	k8sfake "k8s.io/client-go/kubernetes/fake"
	k8stesting "k8s.io/client-go/testing"

	"github.com/gke-labs/hibernaut/pkg/workload"
)

type recordingListDynamicClient struct {
	dynamic.Interface
	onList func(gvr schema.GroupVersionResource, opts metav1.ListOptions)
}

func (r *recordingListDynamicClient) Resource(resource schema.GroupVersionResource) dynamic.NamespaceableResourceInterface {
	return &recordingListResource{
		NamespaceableResourceInterface: r.Interface.Resource(resource),
		gvr:                            resource,
		onList:                         r.onList,
	}
}

type recordingListResource struct {
	dynamic.NamespaceableResourceInterface
	gvr    schema.GroupVersionResource
	onList func(gvr schema.GroupVersionResource, opts metav1.ListOptions)
}

func (r *recordingListResource) Namespace(ns string) dynamic.ResourceInterface {
	return &recordingNamespacedListResource{
		ResourceInterface: r.NamespaceableResourceInterface.Namespace(ns),
		gvr:               r.gvr,
		onList:            r.onList,
	}
}

func (r *recordingListResource) List(ctx context.Context, opts metav1.ListOptions) (*unstructured.UnstructuredList, error) {
	if r.onList != nil {
		r.onList(r.gvr, opts)
	}
	return r.NamespaceableResourceInterface.List(ctx, opts)
}

type recordingNamespacedListResource struct {
	dynamic.ResourceInterface
	gvr    schema.GroupVersionResource
	onList func(gvr schema.GroupVersionResource, opts metav1.ListOptions)
}

func (r *recordingNamespacedListResource) List(ctx context.Context, opts metav1.ListOptions) (*unstructured.UnstructuredList, error) {
	if r.onList != nil {
		r.onList(r.gvr, opts)
	}
	return r.ResourceInterface.List(ctx, opts)
}

func TestOptionalCRDProbeStatesAndPagination(t *testing.T) {
	ctx := context.Background()
	listKinds := map[schema.GroupVersionResource]string{
		jobSetGVR: "JobSetList",
	}

	// 1. Absent in discovery -> absent, zero dynamic LIST calls.
	t.Run("absent_skips_list", func(t *testing.T) {
		kc := k8sfake.NewSimpleClientset()
		dc := dynamicfake.NewSimpleDynamicClientWithCustomListKinds(runtime.NewScheme(), listKinds)
		var listCalls atomic.Int32
		dc.PrependReactor("list", "jobsets", func(action k8stesting.Action) (bool, runtime.Object, error) {
			listCalls.Add(1)
			return false, nil, nil
		})
		ctrl := &Controller{clientset: kc, dynClient: dc, log: logr.Discard()}
		if st := ctrl.probeOptionalCRDState(ctx, jobSetGVR, false); st != optionalCRDStateAbsent {
			t.Fatalf("expected absent, got %s", st)
		}
		if listCalls.Load() != 0 {
			t.Fatalf("expected 0 dynamic LIST calls when absent in discovery, got %d", listCalls.Load())
		}
	})

	// Helper to register jobsetGVR in FakeDiscovery.
	registerJobSet := func(kc *k8sfake.Clientset) {
		kc.Discovery().(*fakediscovery.FakeDiscovery).Resources = []*metav1.APIResourceList{{
			GroupVersion: jobSetGVR.GroupVersion().String(),
			APIResources: []metav1.APIResource{{
				Name:       jobSetGVR.Resource,
				Namespaced: true,
				Kind:       "JobSet",
				Verbs:      metav1.Verbs{"get", "list", "watch"},
			}},
		}}
	}

	// 2. Present in discovery, 200 LIST -> synced, using Limit=1 and ResourceVersion unset ("").
	t.Run("synced_uses_limit_1_and_unset_rv", func(t *testing.T) {
		kc := k8sfake.NewSimpleClientset()
		registerJobSet(kc)
		dc := dynamicfake.NewSimpleDynamicClientWithCustomListKinds(runtime.NewScheme(), listKinds)
		var sawOpts metav1.ListOptions
		var sawList bool
		rec := &recordingListDynamicClient{
			Interface: dc,
			onList: func(gvr schema.GroupVersionResource, opts metav1.ListOptions) {
				if gvr == jobSetGVR {
					sawList = true
					sawOpts = opts
				}
			},
		}
		ctrl := &Controller{clientset: kc, dynClient: rec, log: logr.Discard()}
		if st := ctrl.probeOptionalCRDState(ctx, jobSetGVR, false); st != optionalCRDStateSynced {
			t.Fatalf("expected synced, got %s", st)
		}
		if !sawList {
			t.Fatal("expected a dynamic LIST action for jobsets")
		}
		if sawOpts.Limit != 1 {
			t.Fatalf("expected Limit=1 on probe LIST, got %d", sawOpts.Limit)
		}
		if sawOpts.ResourceVersion != "" {
			t.Fatalf("expected ResourceVersion unset on probe LIST, got %q", sawOpts.ResourceVersion)
		}
	})

	// 3. Present in discovery, 403 Forbidden -> forbidden.
	t.Run("forbidden_detected", func(t *testing.T) {
		kc := k8sfake.NewSimpleClientset()
		registerJobSet(kc)
		dc := dynamicfake.NewSimpleDynamicClientWithCustomListKinds(runtime.NewScheme(), listKinds)
		dc.PrependReactor("list", "jobsets", func(action k8stesting.Action) (bool, runtime.Object, error) {
			return true, nil, apierrors.NewForbidden(jobSetGVR.GroupResource(), "", errors.New("denied"))
		})
		ctrl := &Controller{clientset: kc, dynClient: dc, log: logr.Discard()}
		if st := ctrl.probeOptionalCRDState(ctx, jobSetGVR, false); st != optionalCRDStateForbidden {
			t.Fatalf("expected forbidden, got %s", st)
		}
	})

	// 4. Present in discovery, transient 500 -> unsynced.
	t.Run("transient_error_is_unsynced", func(t *testing.T) {
		kc := k8sfake.NewSimpleClientset()
		registerJobSet(kc)
		dc := dynamicfake.NewSimpleDynamicClientWithCustomListKinds(runtime.NewScheme(), listKinds)
		dc.PrependReactor("list", "jobsets", func(action k8stesting.Action) (bool, runtime.Object, error) {
			return true, nil, apierrors.NewInternalError(errors.New("apiserver busy"))
		})
		ctrl := &Controller{clientset: kc, dynClient: dc, log: logr.Discard()}
		if st := ctrl.probeOptionalCRDState(ctx, jobSetGVR, false); st != optionalCRDStateUnsynced {
			t.Fatalf("expected unsynced, got %s", st)
		}
	})
}

func TestOptionalCRDUnsyncedBackoffSchedule(t *testing.T) {
	want := []time.Duration{5 * time.Second, 15 * time.Second, 60 * time.Second, 60 * time.Second}
	for i, w := range want {
		if got := optionalCRDUnsyncedBackoff(i); got != w {
			t.Fatalf("step %d: got %s, want %s", i, got, w)
		}
	}

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	now := time.Date(2026, 12, 15, 16, 0, 0, 0, time.UTC)
	kc := k8sfake.NewSimpleClientset()
	kc.Discovery().(*fakediscovery.FakeDiscovery).Resources = []*metav1.APIResourceList{{
		GroupVersion: jobSetGVR.GroupVersion().String(),
		APIResources: []metav1.APIResource{{Name: "jobsets", Namespaced: true, Kind: "JobSet"}},
	}}
	dc := dynamicfake.NewSimpleDynamicClientWithCustomListKinds(runtime.NewScheme(), map[schema.GroupVersionResource]string{
		jobSetGVR: "JobSetList",
	})
	var calls atomic.Int32
	dc.PrependReactor("list", "jobsets", func(action k8stesting.Action) (bool, runtime.Object, error) {
		calls.Add(1)
		return true, nil, apierrors.NewInternalError(errors.New("transient"))
	})
	ctrl := &Controller{
		clientset:           kc,
		dynClient:           dc,
		dynFactory:          dynamicinformer.NewDynamicSharedInformerFactory(dc, 0),
		log:                 logr.Discard(),
		nowFn:               func() time.Time { return now },
		pendingOptionalGVRs: []schema.GroupVersionResource{jobSetGVR},
		optionalCRDStates:   map[schema.GroupVersionResource]optionalCRDState{jobSetGVR: optionalCRDStateUnsynced},
	}
	ctrl.informerGen.Store(1)
	ctrl.probePendingOptionalCRDs(ctx)
	if calls.Load() != 1 {
		t.Fatalf("expected 1st probe call, got %d", calls.Load())
	}
	// Before 5s backoff expires, probe must NOT run again.
	now = now.Add(4 * time.Second)
	ctrl.probePendingOptionalCRDs(ctx)
	if calls.Load() != 1 {
		t.Fatalf("expected probe throttled during 5s backoff, got %d calls", calls.Load())
	}
	// At 5s, 2nd probe runs and schedules 15s backoff.
	now = now.Add(2 * time.Second)
	ctrl.probePendingOptionalCRDs(ctx)
	if calls.Load() != 2 {
		t.Fatalf("expected 2nd probe after 5s, got %d", calls.Load())
	}
	now = now.Add(10 * time.Second)
	ctrl.probePendingOptionalCRDs(ctx)
	if calls.Load() != 2 {
		t.Fatalf("expected probe throttled during 15s backoff, got %d", calls.Load())
	}
	now = now.Add(6 * time.Second)
	ctrl.probePendingOptionalCRDs(ctx)
	if calls.Load() != 3 {
		t.Fatalf("expected 3rd probe after 15s, got %d", calls.Load())
	}
}

func TestOptionalCRDGCRetentionAndInformersReady(t *testing.T) {
	ctx := context.Background()
	ctrl := &Controller{
		log:                      logr.Discard(),
		podInformerSynced:        func() bool { return true },
		hibernautInformerSynced:  func() bool { return true },
		jobSetInformerSynced:     func() bool { return false },
		pyTorchJobInformerSynced: func() bool { return false },
		optionalCRDStates: map[schema.GroupVersionResource]optionalCRDState{
			jobSetGVR:               optionalCRDStateAbsent,
			pyTorchJobGVR:           optionalCRDStateAbsent,
			kueueWorkloadV1Beta2GVR: optionalCRDStateAbsent,
			kueueWorkloadV1Beta1GVR: optionalCRDStateAbsent,
		},
	}
	ctrl.informerGen.Store(1)
	ctrl.informersSynced.Store(true)

	// Optional informers dropped from informersReadyForGC(), yet an unsynced running optional informer
	// still causes orphan sweep to skip and retain snapshots.
	if !ctrl.informersReadyForGC() {
		t.Fatal("expected informersReadyForGC()=true even when optional JobSet/PyTorchJob informers are unsynced")
	}
	if reason := ctrl.unsyncedOrForbiddenOptionalWorkloadCRD(); reason != "optional_crd_jobset_unsynced" {
		t.Fatalf("expected optional_crd_jobset_unsynced while JobSet informer is unsynced, got %q", reason)
	}

	// Clear started informer hooks to exercise absent/unsynced/forbidden probe states directly.
	ctrl.informersMu.Lock()
	ctrl.jobSetInformerSynced = nil
	ctrl.pyTorchJobInformerSynced = nil
	ctrl.informersMu.Unlock()

	// Absent is safe for GC & orphan sweep.
	if reason := ctrl.unsyncedOrForbiddenOptionalWorkloadCRD(); reason != "" {
		t.Fatalf("expected empty skip reason when all optional CRDs absent, got %q", reason)
	}
	jsSM := &unstructured.Unstructured{
		Object: map[string]interface{}{
			"apiVersion": "hibernaut.gke.io/v1alpha1",
			"kind":       "Hibernaut",
			"metadata":   map[string]interface{}{"name": "js-1", "namespace": "default"},
			"spec":       map[string]interface{}{"workloadKind": workload.KindJobSet, "workloadName": "js-1"},
		},
	}
	if desired, err := ctrl.isMigrationDesiredLiveInAPIServer(ctx, jsSM); err != nil || desired {
		t.Fatalf("expected absent JobSet desired=false err=nil, got desired=%v err=%v", desired, err)
	}

	// Unsynced and forbidden retain snapshots and skip orphan sweep.
	for _, st := range []optionalCRDState{optionalCRDStateUnsynced, optionalCRDStateForbidden} {
		t.Run("jobset_"+st.String(), func(t *testing.T) {
			ctrl.informersMu.Lock()
			ctrl.optionalCRDStates[jobSetGVR] = st
			ctrl.informersMu.Unlock()
			if reason := ctrl.unsyncedOrForbiddenOptionalWorkloadCRD(); reason == "" {
				t.Fatalf("expected non-empty orphan sweep skip reason for JobSet %s", st)
			}
			if desired, err := ctrl.isMigrationDesiredLiveInAPIServer(ctx, jsSM); err != nil || !desired {
				t.Fatalf("expected JobSet %s retained (desired=true), got desired=%v err=%v", st, desired, err)
			}
		})
	}
	ctrl.informersMu.Lock()
	ctrl.optionalCRDStates[jobSetGVR] = optionalCRDStateAbsent
	ctrl.optionalCRDStates[kueueWorkloadV1Beta2GVR] = optionalCRDStateForbidden
	ctrl.informersMu.Unlock()
	if reason := ctrl.unsyncedOrForbiddenOptionalWorkloadCRD(); reason == "" {
		t.Fatal("expected non-empty orphan sweep skip reason when Kueue Workload CRD is forbidden")
	}
}

func TestOptionalCRDPostProbeTimestampsAndUnsyncedStartup(t *testing.T) {
	listKinds := map[schema.GroupVersionResource]string{
		hibernautGVR:            "HibernautList",
		jobSetGVR:               "JobSetList",
		pyTorchJobGVR:           "PyTorchJobList",
		computeClassGVR:         "ComputeClassList",
		kueueWorkloadV1Beta2GVR: "WorkloadList",
		kueueWorkloadV1Beta1GVR: "WorkloadList",
	}

	// 1. Both startLeaderInformers and probePendingOptionalCRDs measure nextProbe from post-probe c.now().
	t.Run("next_probe_measured_after_probe_completion", func(t *testing.T) {
		ctx, cancel := context.WithCancel(context.Background())
		defer cancel()
		var clockMu sync.Mutex
		start := time.Date(2026, 12, 15, 16, 0, 0, 0, time.UTC)
		now := start
		getNow := func() time.Time {
			clockMu.Lock()
			defer clockMu.Unlock()
			return now
		}
		advance := func(d time.Duration) {
			clockMu.Lock()
			now = now.Add(d)
			clockMu.Unlock()
		}
		kc := k8sfake.NewSimpleClientset()
		kc.Discovery().(*fakediscovery.FakeDiscovery).Resources = []*metav1.APIResourceList{{
			GroupVersion: jobSetGVR.GroupVersion().String(),
			APIResources: []metav1.APIResource{{Name: "jobsets", Namespaced: true, Kind: "JobSet"}},
		}}
		dc := dynamicfake.NewSimpleDynamicClientWithCustomListKinds(runtime.NewScheme(), listKinds)
		dc.PrependReactor("list", "jobsets", func(action k8stesting.Action) (bool, runtime.Object, error) {
			advance(3 * time.Second)
			return true, nil, apierrors.NewInternalError(errors.New("slow probe"))
		})
		ctrl := &Controller{
			clientset:    kc,
			dynClient:    dc,
			podNamespace: "hibernaut-system",
			log:          logr.Discard(),
			nowFn:        getNow,
		}
		ctrl.startLeaderInformers(ctx)
		waitForInformersReadyForTest(t, ctrl)
		ctrl.informersMu.RLock()
		initNext := ctrl.optionalCRDNextProbe[jobSetGVR]
		ctrl.informersMu.RUnlock()
		wantInitNext := start.Add(3 * time.Second).Add(5 * time.Second)
		if !initNext.Equal(wantInitNext) {
			t.Fatalf("startLeaderInformers nextProbe=%s, want %s (post-probe)", initNext, wantInitNext)
		}

		// Advance clock to initNext and run probePendingOptionalCRDs; probe advances another 3s -> +15s backoff.
		clockMu.Lock()
		now = initNext
		clockMu.Unlock()
		ctrl.probePendingOptionalCRDs(ctx)
		ctrl.informersMu.RLock()
		reprobeNext := ctrl.optionalCRDNextProbe[jobSetGVR]
		ctrl.informersMu.RUnlock()
		wantReprobeNext := initNext.Add(3 * time.Second).Add(15 * time.Second)
		if !reprobeNext.Equal(wantReprobeNext) {
			t.Fatalf("probePendingOptionalCRDs nextProbe=%s, want %s (post-probe)", reprobeNext, wantReprobeNext)
		}
	})

	// 2. startLeaderInformers reaches ready and informersReadyForGC()==true even when a started
	// optional informer remains unsynced, while orphan sweep reports it unsynced.
	t.Run("startup_succeeds_with_unsynced_optional_informer", func(t *testing.T) {
		ctx, cancel := context.WithCancel(context.Background())
		defer cancel()
		kc := k8sfake.NewSimpleClientset()
		kc.Discovery().(*fakediscovery.FakeDiscovery).Resources = []*metav1.APIResourceList{{
			GroupVersion: jobSetGVR.GroupVersion().String(),
			APIResources: []metav1.APIResource{{Name: "jobsets", Namespaced: true, Kind: "JobSet"}},
		}}
		dc := dynamicfake.NewSimpleDynamicClientWithCustomListKinds(runtime.NewScheme(), listKinds)
		var probeSeen atomic.Int32
		// Allow the initial Limit=1 probe LIST to succeed, then return an immediate error
		// (without blocking inside dynamicfake's reactor lock) so the started JobSet informer
		// stays unsynced while the required Hibernaut informer continues syncing.
		dc.PrependReactor("list", "jobsets", func(action k8stesting.Action) (bool, runtime.Object, error) {
			if probeSeen.Add(1) == 1 {
				return false, nil, nil
			}
			return true, nil, apierrors.NewInternalError(errors.New("jobset list unavailable"))
		})
		ctrl := &Controller{
			clientset:    kc,
			dynClient:    dc,
			podNamespace: "hibernaut-system",
			log:          logr.Discard(),
		}
		ctrl.startLeaderInformers(ctx)
		waitForInformersReadyForTest(t, ctrl)
		if !ctrl.informersReadyForGC() {
			t.Fatal("expected informersReadyForGC()=true while optional JobSet informer is unsynced")
		}
		if reason := ctrl.unsyncedOrForbiddenOptionalWorkloadCRD(); reason != "optional_crd_jobset_unsynced" {
			t.Fatalf("expected optional_crd_jobset_unsynced, got %q", reason)
		}
	})
}

type legacyBlockingDiscovery struct {
	discovery.DiscoveryInterface
	startedOnce sync.Once
	started     chan struct{}
	release     chan struct{}
	calls       atomic.Int32
	res         *metav1.APIResourceList
	err         error
}

func (d *legacyBlockingDiscovery) ServerResourcesForGroupVersion(string) (*metav1.APIResourceList, error) {
	d.calls.Add(1)
	d.startedOnce.Do(func() { close(d.started) })
	<-d.release
	return d.res, d.err
}

func TestLegacyDiscoveryCallBroadcastsToConcurrentCallers(t *testing.T) {
	wantRes := &metav1.APIResourceList{GroupVersion: jobSetGVR.GroupVersion().String()}
	disc := &legacyBlockingDiscovery{
		DiscoveryInterface: k8sfake.NewSimpleClientset().Discovery(),
		started:            make(chan struct{}),
		release:            make(chan struct{}),
		res:                wantRes,
	}
	ctrl := &Controller{
		log: logr.Discard(),
	}
	ctx := context.Background()
	type out struct {
		res *metav1.APIResourceList
		err error
	}
	ch1 := make(chan out, 1)
	ch2 := make(chan out, 1)
	go func() {
		r, e := ctrl.discoverGroupVersionResourcesLegacy(ctx, disc, wantRes.GroupVersion)
		ch1 <- out{r, e}
	}()
	<-disc.started
	go func() {
		r, e := ctrl.discoverGroupVersionResourcesLegacy(ctx, disc, wantRes.GroupVersion)
		ch2 <- out{r, e}
	}()
	// Wait deterministically until both callers have joined the shared in-flight discovery call.
	deadline := time.Now().Add(time.Second)
	for time.Now().Before(deadline) {
		ctrl.optionalDiscoveryMu.Lock()
		call := ctrl.optionalDiscoveryInFlight[wantRes.GroupVersion]
		waiters := 0
		if call != nil {
			waiters = call.waiters
		}
		ctrl.optionalDiscoveryMu.Unlock()
		if waiters >= 2 {
			break
		}
		time.Sleep(time.Millisecond)
	}
	close(disc.release)
	o1, o2 := <-ch1, <-ch2
	if o1.err != nil || o1.res != wantRes || o2.err != nil || o2.res != wantRes {
		t.Fatalf("expected both callers to receive shared result, got o1=%+v o2=%+v", o1, o2)
	}
	if disc.calls.Load() != 1 {
		t.Fatalf("expected 1 deduplicated legacy discovery call, got %d", disc.calls.Load())
	}
}

func TestOptionalCRDForbiddenShortCircuitLeavesAbsentUnchanged(t *testing.T) {
	ctx := context.Background()
	listKinds := map[schema.GroupVersionResource]string{
		computeClassGVR: "ComputeClassList",
		jobSetGVR:       "JobSetList",
		pyTorchJobGVR:   "PyTorchJobList",
	}
	runWithState := func(st optionalCRDState) (ccGets, jsGets, ptjGets int32, ccErr, jsErr, ptjErr error) {
		dc := dynamicfake.NewSimpleDynamicClientWithCustomListKinds(runtime.NewScheme(), listKinds)
		var ccCnt, jsCnt, ptjCnt atomic.Int32
		dc.PrependReactor("get", "*", func(action k8stesting.Action) (bool, runtime.Object, error) {
			switch action.GetResource().Resource {
			case "computeclasses":
				ccCnt.Add(1)
			case "jobsets":
				jsCnt.Add(1)
			case "pytorchjobs":
				ptjCnt.Add(1)
			}
			return false, nil, nil
		})
		ctrl := &Controller{
			clientset: k8sfake.NewSimpleClientset(),
			dynClient: dc,
			log:       logr.Discard(),
			optionalCRDStates: map[schema.GroupVersionResource]optionalCRDState{
				computeClassGVR: st,
				jobSetGVR:       st,
				pyTorchJobGVR:   st,
			},
		}
		ctrl.informersSynced.Store(true)

		_, ccErr = ctrl.lookupComputeClassObjectWithErr(ctx, "cc-1")
		jsTarget := workload.Target{Namespace: "default", WorkloadKind: workload.KindJobSet, WorkloadName: "js-1", HibernautName: "js-1"}
		ptjTarget := workload.Target{Namespace: "default", WorkloadKind: workload.KindPyTorchJob, WorkloadName: "ptj-1", HibernautName: "ptj-1"}
		pod := &corev1.Pod{ObjectMeta: metav1.ObjectMeta{Name: "p-0", Namespace: "default"}}
		_, jsErr = ctrl.buildDesiredMigrationFromPodWithDeploy(ctx, jsTarget, pod, nil)
		_, ptjErr = ctrl.buildDesiredMigrationFromPodWithDeploy(ctx, ptjTarget, pod, nil)
		_, _, _ = ctrl.detectMultiPodDistributedWorkload(ctx, pod, jsTarget, true)
		_, _, _ = ctrl.detectMultiPodDistributedWorkload(ctx, pod, ptjTarget, true)
		return ccCnt.Load(), jsCnt.Load(), ptjCnt.Load(), ccErr, jsErr, ptjErr
	}

	ccG, jsG, ptjG, ccErr, jsErr, ptjErr := runWithState(optionalCRDStateForbidden)
	if ccG != 0 || jsG != 0 || ptjG != 0 {
		t.Fatalf("expected 0 live GETs when forbidden, got cc=%d js=%d ptj=%d", ccG, jsG, ptjG)
	}
	if !apierrors.IsForbidden(ccErr) || !apierrors.IsForbidden(jsErr) || !apierrors.IsForbidden(ptjErr) {
		t.Fatalf("expected Forbidden errors, got cc=%v js=%v ptj=%v", ccErr, jsErr, ptjErr)
	}

	ccG, jsG, ptjG, _, _, _ = runWithState(optionalCRDStateAbsent)
	if ccG == 0 || jsG < 2 || ptjG < 2 {
		t.Fatalf("expected absent state NOT to short-circuit live GETs, got cc=%d js=%d ptj=%d", ccG, jsG, ptjG)
	}
}
