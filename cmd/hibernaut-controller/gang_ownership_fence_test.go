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
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"net/netip"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/client-go/dynamic/fake"
	k8sfake "k8s.io/client-go/kubernetes/fake"
	corelisters "k8s.io/client-go/listers/core/v1"
	k8stesting "k8s.io/client-go/testing"
	"k8s.io/client-go/tools/cache"
	"k8s.io/utils/ptr"

	"github.com/gke-labs/hibernaut/pkg/gang"
	"github.com/gke-labs/hibernaut/pkg/gcsstore"
	"github.com/gke-labs/hibernaut/pkg/internalauth"
	"github.com/gke-labs/hibernaut/pkg/workload"
)

func makeMappedSourceOpenPendingRecord(c *Controller, spec *gang.Spec, gen uint64, now time.Time) *gang.Record {
	rec := gang.NewRecord(spec, gang.DefaultVIPCIDR, gang.ModeFullGang, gang.DefaultHoldTimeout, "fp-1", true, now)
	rec.Gen = gen
	rec.Rev = 10
	rec.Target = 42
	rec.TargetSet = true
	rec.Phase = gang.PhaseResuming
	rec.CutMode = gang.ModeFullGang
	rec.ResumeMapRev = 10
	rec.ResumeDeadlineUnix = now.Add(gang.ResumeTimeoutForSize(spec.Size)).Unix()
	rec.SuspendedDeadlineUnix = now.Add(gang.DefaultSuspendedRetention).Unix()
	rec.ManifestWritten = true
	rec.ManifestGen = gen
	rec.OpenFencePending = true
	for i := 0; i < spec.Size; i++ {
		smName, _ := gangMemberIdentity(spec, i)
		rec.Members[i].HibernautName = smName
		rec.Members[i].LogicalKey = c.gangMemberLogicalKey(spec, i)
		rec.Members[i].Victim = true
		rec.Members[i].SnapshotID = fmt.Sprintf("snap-%d", i)
		rec.Members[i].SnapshotGen = gen
		rec.Members[i].SnapshotBucket = "bkt"
		rec.Members[i].State = gang.MemberMapped
		rec.Members[i].MappedRev = 10
		rec.Members[i].PodName = fmt.Sprintf("%s-%d", spec.RootName, i)
		rec.Members[i].PodUID = fmt.Sprintf("u-%d", i)
		rec.Members[i].NodeName = fmt.Sprintf("n%d", i)
		rec.Members[i].PodIP = fmt.Sprintf("10.10.1.%d", i+1)
	}
	if d, ok := computeRecordSelectionDigest(rec, gen, "bkt"); ok {
		rec.ManifestSelectionDigest = d
	}
	gang.SyncDirectiveRevs(rec)
	return rec
}

func stepTestGangRecord(t *testing.T, c *Controller, id types.UID, ev gang.Event, now time.Time) (*gang.Record, gang.TransitionResult) {
	t.Helper()
	var res gang.TransitionResult
	rec, _, err := c.mutateGangRecord(context.Background(), id, func(cur *gang.Record) (*gang.Record, bool, error) {
		if cur == nil {
			return nil, false, fmt.Errorf("missing gang record %s", id)
		}
		populateManifestSelectionDigest(cur, "bkt")
		ok, r := gang.Advance(cur, ev, now)
		res = r
		return cur, ok, nil
	})
	if err != nil {
		t.Fatalf("step %s/%s: %v", ev.Kind, ev.State, err)
	}
	return rec, res
}

func installConfigMapRVReactor(kube *k8sfake.Clientset) {
	gvr := corev1.SchemeGroupVersion.WithResource("configmaps")
	var (
		mu     sync.Mutex
		nextRV int64 = 100
	)
	kube.PrependReactor("create", "configmaps", func(action k8stesting.Action) (bool, runtime.Object, error) {
		ca := action.(k8stesting.CreateAction)
		cm := ca.GetObject().(*corev1.ConfigMap).DeepCopy()
		mu.Lock()
		defer mu.Unlock()
		if _, err := kube.Tracker().Get(gvr, ca.GetNamespace(), cm.Name); err == nil {
			return true, nil, apierrors.NewAlreadyExists(corev1.Resource("configmaps"), cm.Name)
		}
		nextRV++
		cm.ResourceVersion = strconv.FormatInt(nextRV, 10)
		if cm.UID == "" {
			cm.UID = types.UID(fmt.Sprintf("cm-uid-%s-%d", cm.Name, nextRV))
		}
		if err := kube.Tracker().Create(gvr, cm, ca.GetNamespace()); err != nil {
			return true, nil, err
		}
		return true, cm.DeepCopy(), nil
	})
	kube.PrependReactor("update", "configmaps", func(action k8stesting.Action) (bool, runtime.Object, error) {
		ua := action.(k8stesting.UpdateAction)
		cm := ua.GetObject().(*corev1.ConfigMap).DeepCopy()
		mu.Lock()
		defer mu.Unlock()
		obj, err := kube.Tracker().Get(gvr, ua.GetNamespace(), cm.Name)
		if err != nil {
			return true, nil, err
		}
		cur := obj.(*corev1.ConfigMap)
		if cur.ResourceVersion != cm.ResourceVersion {
			return true, nil, apierrors.NewConflict(corev1.Resource("configmaps"), cm.Name,
				fmt.Errorf("resourceVersion mismatch: got %q want %q", cm.ResourceVersion, cur.ResourceVersion))
		}
		nextRV++
		cm.ResourceVersion = strconv.FormatInt(nextRV, 10)
		if err := kube.Tracker().Update(gvr, cm, ua.GetNamespace()); err != nil {
			return true, nil, err
		}
		return true, cm.DeepCopy(), nil
	})
}

func TestGangRelabelWhileSuspendedCompletesWarmRestoreAndTombstone(t *testing.T) {
	ctx := context.Background()
	now := time.Unix(1700000000, 0)
	gcs, srv := newCASGangGCS(t, "bkt")
	id := types.UID("job-relabel-susp")
	job, _ := makeIndexedGangJobAndPod("default", "rl", id, 2, 0, "", "", "", "", false)
	kube := k8sfake.NewSimpleClientset(job)
	seedShard0WithUID(t, kube, "cluster-a")
	c := newTestGangController(t, kube, fake.NewSimpleDynamicClient(runtime.NewScheme()), gcs, true)
	c.nowFn = func() time.Time { return now }

	spec := &gang.Spec{
		ID: id, RootUID: id, WKey: "default/rl", Namespace: "default",
		RootKind: workload.KindJob, RootName: "rl", Size: 2, SurvivorHold: true,
	}
	initRec := gang.NewRecord(spec, gang.DefaultVIPCIDR, gang.ModeFullGang, gang.DefaultHoldTimeout, "fp-1", true, now)
	if _, _, err := c.mutateGangRecord(ctx, id, func(_ *gang.Record) (*gang.Record, bool, error) {
		return initRec, true, nil
	}); err != nil {
		t.Fatal(err)
	}
	for i := 0; i < 2; i++ {
		smName, _ := gangMemberIdentity(spec, i)
		stepTestGangRecord(t, c, id, gang.Event{
			Kind: gang.EventReport, Index: i, Gen: 1, State: gang.MemberReady,
			PodUID: fmt.Sprintf("u-%d", i), PodName: fmt.Sprintf("rl-%d", i),
			Namespace: "default", NodeName: fmt.Sprintf("n%d", i), PodIP: fmt.Sprintf("10.10.0.%d", i+1),
			HibernautName: smName, LogicalKey: c.gangMemberLogicalKey(spec, i),
		}, now)
	}
	stepTestGangRecord(t, c, id, gang.Event{Kind: gang.EventCutRequest, Index: 0, Gen: 1, ForceFullGang: true, Reason: "spot"}, now)
	for i := 0; i < 2; i++ {
		stepTestGangRecord(t, c, id, gang.Event{Kind: gang.EventReport, Index: i, Gen: 2, State: gang.MemberHeld}, now)
	}
	for i := 0; i < 2; i++ {
		stepTestGangRecord(t, c, id, gang.Event{Kind: gang.EventReport, Index: i, Gen: 2, State: gang.MemberAligned}, now)
	}
	var susp *gang.Record
	for i := 0; i < 2; i++ {
		susp, _ = stepTestGangRecord(t, c, id, gang.Event{
			Kind: gang.EventReport, Index: i, Gen: 2, State: gang.MemberCommitted,
			SnapshotID: fmt.Sprintf("snap-%d", i), SnapshotBucket: "bkt",
		}, now)
	}
	if susp.Phase != gang.PhaseSuspended || !susp.ManifestDirty {
		t.Fatalf("expected Suspended+ManifestDirty, got phase=%s dirty=%v", susp.Phase, susp.ManifestDirty)
	}
	if err := c.syncGangManifest(ctx, susp); err != nil {
		t.Fatalf("syncGangManifest: %v", err)
	}
	flushed, _ := c.getGangRecord(ctx, id)
	origDigest := flushed.ManifestSelectionDigest
	if origDigest == "" {
		t.Fatal("expected ManifestSelectionDigest recorded after complete flush")
	}

	// Relabel member 1 while Suspended so its local LogicalKey diverges from the immutable manifest.
	relabeled, res := stepTestGangRecord(t, c, id, gang.Event{
		Kind: gang.EventAdmit, Index: 1, PodName: "rl-1-new", Namespace: "default",
		LogicalKey: "default/rl-relabeled-1", ReplaceDeadSlot: true,
	}, now.Add(time.Minute))
	if !res.Accepted || relabeled.Members[1].LogicalKey != "default/rl-relabeled-1" {
		t.Fatalf("expected relabeled logical key recorded, res=%+v key=%q", res, relabeled.Members[1].LogicalKey)
	}
	newLocalDigest, ok := computeRecordSelectionDigest(relabeled, 2, "bkt")
	if !ok || newLocalDigest == origDigest {
		t.Fatalf("expected local digest to diverge from stored digest %q, got %q ok=%v", origDigest, newLocalDigest, ok)
	}

	// Complete warm restore -> Resuming -> Open (first attempt) -> Running -> tombstone.
	var cur *gang.Record
	for i := 0; i < 2; i++ {
		cur, res = stepTestGangRecord(t, c, id, gang.Event{
			Kind: gang.EventReport, Index: i, Gen: 2, State: gang.MemberRestored,
			PodUID: fmt.Sprintf("r-%d", i), PodName: fmt.Sprintf("rl-r-%d", i),
			Namespace: "default", NodeName: fmt.Sprintf("n%d", i), PodIP: fmt.Sprintf("10.10.1.%d", i+1),
		}, now.Add(2*time.Minute))
		if !res.Accepted {
			t.Fatalf("restore %d rejected: %s", i, res.Reason)
		}
	}
	mapRev := cur.ResumeMapRev
	for i := 0; i < 2; i++ {
		cur, res = stepTestGangRecord(t, c, id, gang.Event{
			Kind: gang.EventReport, Index: i, Gen: 2, Rev: mapRev,
			State: gang.MemberMapped, RequireOpeningFence: true,
		}, now.Add(2*time.Minute))
		if !res.Accepted {
			t.Fatalf("map %d rejected: %s", i, res.Reason)
		}
	}
	adv, fanOut, err := c.persistOpeningFenceAndAdvance(ctx, cur)
	if err != nil || !fanOut || !adv.ClaimOpening || adv.ResumeOpenRev == 0 {
		t.Fatalf("expected first-attempt warm Open with ManifestSelectionDigest, fanOut=%v err=%v rec=%+v", fanOut, err, adv)
	}
	c.waitGangFanOut(ctx)
	openRev := adv.ResumeOpenRev
	for i := 0; i < 2; i++ {
		cur, res = stepTestGangRecord(t, c, id, gang.Event{
			Kind: gang.EventReport, Index: i, Gen: 2, Rev: openRev, State: gang.MemberOpen,
		}, now.Add(2*time.Minute))
		if !res.Accepted {
			t.Fatalf("open %d rejected: %s", i, res.Reason)
		}
	}
	if cur.Phase != gang.PhaseRunning || !cur.ManifestTombstone {
		t.Fatalf("expected Running+ManifestTombstone, got phase=%s tomb=%v", cur.Phase, cur.ManifestTombstone)
	}
	if err := c.syncGangManifest(ctx, cur); err != nil {
		t.Fatalf("syncGangManifest tombstone: %v", err)
	}
	if st := srv.getState(t, gcs, spec.WKey); st == nil || !st.Tombstone {
		t.Fatalf("expected GCS manifest tombstoned, got %+v", st)
	}
	final, _ := c.getGangRecord(ctx, id)
	if final.ManifestTombstone || final.ManifestWritten || final.ClaimClusterID != "" || final.ClaimOpening {
		t.Fatalf("expected manifest/claim cleared after tombstone, got %+v", final)
	}
}

func TestGangDeletedSourceOpenFenceRacesAndUnackedOpening(t *testing.T) {
	ctx := context.Background()
	now := time.Unix(1700000000, 0)

	for _, initMode := range []string{"existing", "absent", "older", "incomplete"} {
		t.Run("paused_source_open_during_root_deletion_"+initMode, func(t *testing.T) {
			gcs, srv := newCASGangGCS(t, "bkt")
			id := types.UID("job-del-open-" + initMode)
			job, _ := makeIndexedGangJobAndPod("default", "do-"+initMode, id, 2, 0, "", "", "", "", false)
			kube := k8sfake.NewSimpleClientset(job)
			installConfigMapRVReactor(kube)
			seedShard0WithUID(t, kube, "cluster-a")
			c1 := newTestGangController(t, kube, fake.NewSimpleDynamicClient(runtime.NewScheme()), gcs, true)
			c2 := newTestGangController(t, kube, fake.NewSimpleDynamicClient(runtime.NewScheme()), gcs, true)
			c1.nowFn = func() time.Time { return now }
			c2.nowFn = func() time.Time { return now }

			spec := &gang.Spec{
				ID: id, RootUID: id, WKey: "default/do-" + initMode, Namespace: "default",
				RootKind: workload.KindJob, RootName: "do-" + initMode, Size: 2, SurvivorHold: true,
			}
			switch initMode {
			case "existing":
				st := makeCompleteTestGangState(c1, spec, 2, now)
				st.CreatorClusterID = "cluster-a"
				st.CreatorRootUID = string(id)
				st.LastClaimEpoch = 3
				srv.setState(t, gcs, st)
			case "older":
				st := makeCompleteTestGangState(c1, spec, 1, now)
				st.CreatorClusterID = "cluster-a"
				st.CreatorRootUID = string(id)
				st.LastClaimEpoch = 2
				srv.setState(t, gcs, st)
			case "incomplete":
				st := makeCompleteTestGangState(c1, spec, 2, now)
				st.CreatorClusterID = "cluster-a"
				st.CreatorRootUID = string(id)
				st.LastClaimEpoch = 3
				st.Complete = false
				st.Members[1].SnapshotID = ""
				srv.setState(t, gcs, st)
			}
			rec := makeMappedSourceOpenPendingRecord(c1, spec, 2, now)
			if initMode == "incomplete" {
				rec.ManifestDirty = true
				rec.ManifestSelectionDigest = ""
			}
			if _, _, err := c1.mutateGangRecord(ctx, id, func(_ *gang.Record) (*gang.Record, bool, error) {
				return rec.Clone(), true, nil
			}); err != nil {
				t.Fatal(err)
			}

			paused := make(chan struct{})
			release := make(chan struct{})
			var pauseOnce sync.Once
			srv.setHooks(nil, func(_ *http.Request, _ string, body []byte) int {
				if bytes.Contains(body, []byte(`"opening"`)) {
					pauseOnce.Do(func() {
						close(paused)
						<-release
					})
				}
				return 0
			})

			errCh := make(chan error, 1)
			go func() {
				_, _, err := c1.persistOpeningFenceAndAdvance(ctx, rec)
				errCh <- err
			}()
			select {
			case <-paused:
			case <-time.After(5 * time.Second):
				t.Fatal("timed out waiting for source-open POST")
			}

			// Delete the root Job; replica c2 fences, invalidates GCS generation, and deletes the record.
			if err := kube.BatchV1().Jobs("default").Delete(ctx, job.Name, metav1.DeleteOptions{}); err != nil {
				t.Fatal(err)
			}
			c2.runGangTickOnce(ctx)
			c2.runGangTickOnce(ctx)
			if local, _ := c2.getGangRecord(ctx, id); local != nil {
				t.Fatalf("expected deleted local record after reconcile ticks, got %+v", local)
			}

			// Release the in-flight source-open POST: it must get 412, re-read the live shard, and abort.
			close(release)
			if openErr := <-errCh; openErr == nil {
				t.Fatal("expected paused source-open to fail after root deletion CAS")
			}
			if local, _ := c1.getGangRecord(ctx, id); local != nil {
				t.Fatalf("expected local record to stay absent, got %+v", local)
			}
			got := srv.getState(t, gcs, spec.WKey)
			if got == nil || got.Gen != 2 || !got.Complete || got.Tombstone || got.Claim != nil {
				t.Fatalf("expected complete unclaimed gen-2 manifest preserved for warm failover, got %+v", got)
			}
			if (initMode == "existing" || initMode == "incomplete") && got.LastClaimEpoch != 4 {
				t.Fatalf("expected LastClaimEpoch bumped from 3 to 4, got %d", got.LastClaimEpoch)
			}
			if initMode == "older" && got.LastClaimEpoch != 2 {
				t.Fatalf("expected LastClaimEpoch preserved at 2, got %d", got.LastClaimEpoch)
			}
			if initMode == "incomplete" {
				if got.CreatorClusterID != "cluster-a" || got.CreatorRootUID != string(id) {
					t.Fatalf("expected creator preserved as (cluster-a, %s), got (%q, %q)", id, got.CreatorClusterID, got.CreatorRootUID)
				}
				kubeB := k8sfake.NewSimpleClientset()
				seedShard0WithUID(t, kubeB, "cluster-b")
				cB := newTestGangController(t, kubeB, fake.NewSimpleDynamicClient(runtime.NewScheme()), gcs, true)
				cB.nowFn = func() time.Time { return now.Add(time.Second) }
				specB := *spec
				specB.ID = "job-del-open-remote"
				specB.RootUID = "job-del-open-remote"
				hyd, _, _, warn, _, hErr := cB.hydrateGangFromBucket(ctx, nil, &specB, gang.ModeFullGang, gang.DefaultHoldTimeout, "fp-1", false)
				if hErr != nil || hyd == nil || hyd.Phase != gang.PhaseSuspended || hyd.Gen != 2 || hyd.ClaimEpoch != 5 {
					t.Fatalf("expected remote warm hydration of completed gen-2 manifest, got hyd=%+v warn=%q err=%v", hyd, warn, hErr)
				}
			}
		})
	}

	t.Run("reinsert_fenced_cleanup_clone_if_record_vanished_after_open_landed", func(t *testing.T) {
		gcs, srv := newCASGangGCS(t, "bkt")
		id := types.UID("job-reinsert-open")
		kube := k8sfake.NewSimpleClientset() // root already missing, no member Pods
		seedShard0WithUID(t, kube, "cluster-a")
		c := newTestGangController(t, kube, fake.NewSimpleDynamicClient(runtime.NewScheme()), gcs, true)
		c.nowFn = func() time.Time { return now }
		spec := &gang.Spec{
			ID: id, RootUID: id, WKey: "default/ri", Namespace: "default",
			RootKind: workload.KindJob, RootName: "ri", Size: 2,
		}
		st := makeCompleteTestGangState(c, spec, 2, now)
		st.CreatorClusterID = "cluster-a"
		st.CreatorRootUID = string(id)
		srv.setState(t, gcs, st)
		rec := makeMappedSourceOpenPendingRecord(c, spec, 2, now)
		if _, _, err := c.mutateGangRecord(ctx, id, func(_ *gang.Record) (*gang.Record, bool, error) {
			return rec.Clone(), true, nil
		}); err != nil {
			t.Fatal(err)
		}
		var delOnce sync.Once
		srv.setHooks(nil, func(_ *http.Request, _ string, body []byte) int {
			if bytes.Contains(body, []byte(`"opening"`)) {
				delOnce.Do(func() {
					_, _, _ = c.mutateGangRecord(ctx, id, func(_ *gang.Record) (*gang.Record, bool, error) {
						return nil, true, nil
					})
				})
			}
			return 0
		})
		upd, fanOut, err := c.persistOpeningFenceAndAdvance(ctx, rec)
		if err != nil || fanOut || upd == nil {
			t.Fatalf("expected fenced cleanup re-insert without fanOut, upd=%+v fanOut=%v err=%v", upd, fanOut, err)
		}
		if !upd.ClaimFenced || !upd.ClaimOpening || !upd.ManifestWritten || upd.OpenFencePending || upd.ClaimEpoch == 0 || upd.ResumeOpenRev != 0 {
			t.Fatalf("unexpected cleanup clone fields: %+v", upd)
		}
		// Root-missing ticks tombstone the opening manifest once Pods are confirmed absent, then delete the record.
		srv.setHooks(nil, nil)
		c.runGangTickOnce(ctx)
		c.runGangTickOnce(ctx)
		if got := srv.getState(t, gcs, spec.WKey); got == nil || !got.Tombstone {
			t.Fatalf("expected opening manifest tombstoned by root-missing cleanup, got %+v", got)
		}
		if local, _ := c.getGangRecord(ctx, id); local != nil {
			t.Fatalf("expected cleanup clone deleted after tombstone, got %+v", local)
		}
	})

	t.Run("local_openfence_sync_serializes_with_dispatched_op", func(t *testing.T) {
		c := newTestGangController(t, k8sfake.NewSimpleClientset(), fake.NewSimpleDynamicClient(runtime.NewScheme()), nil, true)
		entered := make(chan struct{})
		release := make(chan struct{})
		var (
			inSync   atomic.Bool
			overlap  atomic.Bool
			asyncRan atomic.Bool
		)
		done := make(chan error, 1)
		go func() {
			done <- c.runGangStorageOpSync(ctx, "openfence:g-1", func(context.Context) {
				inSync.Store(true)
				close(entered)
				<-release
				inSync.Store(false)
			})
		}()
		<-entered
		c.dispatchGangStorageOp("openfence:g-1", func(context.Context) {
			if inSync.Load() {
				overlap.Store(true)
			}
			asyncRan.Store(true)
		})
		time.Sleep(20 * time.Millisecond)
		if asyncRan.Load() {
			t.Fatal("expected dispatched openfence op to wait for active sync op")
		}
		close(release)
		if err := <-done; err != nil {
			t.Fatalf("runGangStorageOpSync: %v", err)
		}
		c.waitGangManifestFlushes(ctx)
		if !asyncRan.Load() || overlap.Load() {
			t.Fatalf("expected queued op drained without overlap, ran=%v overlap=%v", asyncRan.Load(), overlap.Load())
		}
	})

	t.Run("abort_during_source_open_cas_and_ambiguous_503", func(t *testing.T) {
		// Case 1: abort + tombstone runs while source-open POST is paused on the wire.
		gcs, srv := newCASGangGCS(t, "bkt")
		id := types.UID("job-abort-open")
		kube := k8sfake.NewSimpleClientset()
		seedShard0WithUID(t, kube, "cluster-a")
		c := newTestGangController(t, kube, fake.NewSimpleDynamicClient(runtime.NewScheme()), gcs, true)
		c.nowFn = func() time.Time { return now }
		spec := &gang.Spec{
			ID: id, RootUID: id, WKey: "default/ao", Namespace: "default",
			RootKind: workload.KindJob, RootName: "ao", Size: 2,
		}
		st := makeCompleteTestGangState(c, spec, 2, now)
		st.CreatorClusterID = "cluster-a"
		st.CreatorRootUID = string(id)
		srv.setState(t, gcs, st)
		rec := makeMappedSourceOpenPendingRecord(c, spec, 2, now)
		if _, _, err := c.mutateGangRecord(ctx, id, func(_ *gang.Record) (*gang.Record, bool, error) {
			return rec.Clone(), true, nil
		}); err != nil {
			t.Fatal(err)
		}
		paused := make(chan struct{})
		release := make(chan struct{})
		var once sync.Once
		srv.setHooks(nil, func(_ *http.Request, _ string, body []byte) int {
			if bytes.Contains(body, []byte(`"opening"`)) {
				once.Do(func() {
					close(paused)
					<-release
				})
			}
			return 0
		})
		errCh := make(chan error, 1)
		go func() {
			_, _, err := c.persistOpeningFenceAndAdvance(ctx, rec)
			errCh <- err
		}()
		select {
		case <-paused:
		case err := <-errCh:
			t.Fatalf("source-open returned before POST: %v", err)
		case <-time.After(5 * time.Second):
			t.Fatal("timed out waiting for source-open POST")
		}
		aborted, _ := stepTestGangRecord(t, c, id, gang.Event{
			Kind: gang.EventReport, Index: 0, Gen: 2, State: gang.MemberFailed,
			SnapshotStillValid: false, Detail: "fatal",
		}, now)
		if aborted.Phase != gang.PhaseAborting || !aborted.ManifestTombstone {
			t.Fatalf("expected Aborting+ManifestTombstone, got %+v", aborted)
		}
		if err := c.syncGangManifest(ctx, aborted); err != nil {
			t.Fatalf("syncGangManifest tombstone: %v", err)
		}
		close(release)
		if err := <-errCh; err == nil {
			t.Fatal("expected paused source-open to fail after abort tombstone")
		}
		if got := srv.getState(t, gcs, spec.WKey); got == nil || !got.Tombstone || got.Claim != nil {
			t.Fatalf("expected tombstoned unclaimed manifest, got %+v", got)
		}

		// Case 2: ambiguous 503 where opening lands, reread also returns 503, then abort tombstones it.
		id2 := types.UID("job-abort-503")
		spec2 := &gang.Spec{
			ID: id2, RootUID: id2, WKey: "default/ao503", Namespace: "default",
			RootKind: workload.KindJob, RootName: "ao503", Size: 2,
		}
		st2 := makeCompleteTestGangState(c, spec2, 2, now)
		st2.CreatorClusterID = "cluster-a"
		st2.CreatorRootUID = string(id2)
		srv.setState(t, gcs, st2)
		rec2 := makeMappedSourceOpenPendingRecord(c, spec2, 2, now)
		if _, _, err := c.mutateGangRecord(ctx, id2, func(_ *gang.Record) (*gang.Record, bool, error) {
			return rec2.Clone(), true, nil
		}); err != nil {
			t.Fatal(err)
		}
		var failReads atomic.Bool
		var landed atomic.Bool
		srv.setHooks(
			func(*http.Request, string) int {
				if failReads.Load() {
					return http.StatusServiceUnavailable
				}
				return 0
			},
			func(_ *http.Request, name string, body []byte) int {
				if landed.CompareAndSwap(false, true) {
					srv.mu.Lock()
					srv.nextGen++
					srv.objects[name] = casGangGCSObj{data: append([]byte(nil), body...), gen: srv.nextGen}
					srv.mu.Unlock()
					failReads.Store(true)
				}
				return http.StatusServiceUnavailable
			},
		)
		if _, _, err := c.persistOpeningFenceAndAdvance(ctx, rec2); err == nil {
			t.Fatal("expected ambiguous 503 with failed reread to return error")
		}
		local2, _ := c.getGangRecord(ctx, id2)
		if local2.ClaimClusterID != "" || local2.ClaimEpoch != 0 || local2.ClaimGen != 0 || local2.ClaimOpening {
			t.Fatalf("expected unrecorded local claim after ambiguous 503, got %+v", local2)
		}
		if got := srv.getState(t, gcs, spec2.WKey); got == nil || got.Claim == nil || got.Claim.State != gcsstore.GangClaimStateOpening {
			t.Fatalf("expected opening claim landed in GCS, got %+v", got)
		}
		aborted2, _ := stepTestGangRecord(t, c, id2, gang.Event{
			Kind: gang.EventReport, Index: 0, Gen: 2, State: gang.MemberFailed,
			SnapshotStillValid: false, Detail: "fatal during outage",
		}, now)
		srv.setHooks(nil, nil)
		if err := c.syncGangManifest(ctx, aborted2); err != nil {
			t.Fatalf("syncGangManifest unacked opening tombstone: %v", err)
		}
		if got := srv.getState(t, gcs, spec2.WKey); got == nil || !got.Tombstone {
			t.Fatalf("expected unacknowledged own source opening tombstoned, got %+v", got)
		}
		after2, _ := c.getGangRecord(ctx, id2)
		if after2.ManifestTombstone || after2.ManifestWritten {
			t.Fatalf("expected ManifestTombstone cleared, got %+v", after2)
		}

		// Case 3: stale-clone guard preserves ManifestTombstone when local claim changed mid-tombstone.
		id3 := types.UID("job-stale-clone")
		spec3 := &gang.Spec{
			ID: id3, RootUID: id3, WKey: "default/sc", Namespace: "default",
			RootKind: workload.KindJob, RootName: "sc", Size: 2,
		}
		st3 := makeCompleteTestGangState(c, spec3, 2, now)
		d3 := gcsstore.ComputeGangStateSelectionDigest(st3)
		st3.Claim = &gcsstore.GangStateClaim{
			ClusterID: "cluster-a", RootUID: string(id3), Epoch: 2, Gen: 2,
			State: gcsstore.GangClaimStateOpening, SelectionDigest: d3,
			ClaimExpiresUnix: now.Add(time.Hour).Unix(),
		}
		srv.setState(t, gcs, st3)
		live3 := makeMappedSourceOpenPendingRecord(c, spec3, 2, now)
		live3.Phase = gang.PhaseAborting
		live3.ManifestTombstone = true
		live3.ClaimClusterID = "cluster-a"
		live3.ClaimRootUID = string(id3)
		live3.ClaimEpoch = 2
		live3.ClaimGen = 2
		live3.ClaimOpening = true
		live3.ClaimSelectionDigest = d3
		if _, _, err := c.mutateGangRecord(ctx, id3, func(_ *gang.Record) (*gang.Record, bool, error) {
			return live3.Clone(), true, nil
		}); err != nil {
			t.Fatal(err)
		}
		staleClone := live3.Clone()
		staleClone.ClaimEpoch = 1
		staleClone.ClaimOpening = false
		if err := c.syncGangManifest(ctx, staleClone); err != nil {
			t.Fatalf("syncGangManifest stale clone: %v", err)
		}
		if srv.getState(t, gcs, spec3.WKey).Tombstone {
			t.Fatal("expected stale epoch-1 clone not to tombstone epoch-2 claim")
		}
		kept3, _ := c.getGangRecord(ctx, id3)
		if !kept3.ManifestTombstone || kept3.ClaimEpoch != 2 || !kept3.ClaimOpening {
			t.Fatalf("expected stale-clone guard to keep ManifestTombstone and claim, got %+v", kept3)
		}
	})

	t.Run("next_cut_supersedes_own_unacked_opening_under_both_policies", func(t *testing.T) {
		for _, tc := range []struct {
			name   string
			policy string
			age    time.Duration
		}{
			{"cold_restart_active", workload.FallbackColdRestart, 0},
			{"fail_active", workload.FallbackFail, 0},
			{"fail_expired_23h", workload.FallbackFail, 23 * time.Hour},
		} {
			t.Run(tc.name, func(t *testing.T) {
				gcs, srv := newCASGangGCS(t, "bkt")
				id := types.UID("job-sup-" + tc.name)
				kube := k8sfake.NewSimpleClientset()
				seedShard0WithUID(t, kube, "cluster-a")
				c := newTestGangController(t, kube, fake.NewSimpleDynamicClient(runtime.NewScheme()), gcs, true)
				curNow := now.Add(tc.age)
				c.nowFn = func() time.Time { return curNow }
				spec := &gang.Spec{
					ID: id, RootUID: id, WKey: "default/sup-" + tc.name, Namespace: "default",
					RootKind: workload.KindJob, RootName: "sup-" + tc.name, Size: 2,
				}
				old := makeCompleteTestGangState(c, spec, 2, now)
				old.CreatorClusterID = "cluster-a"
				old.CreatorRootUID = string(id)
				oldDigest := gcsstore.ComputeGangStateSelectionDigest(old)
				old.Claim = &gcsstore.GangStateClaim{
					ClusterID: "cluster-a", RootUID: string(id), Epoch: 1, Gen: 2,
					State: gcsstore.GangClaimStateOpening, SelectionDigest: oldDigest,
					ClaimExpiresUnix: now.Add(gang.ClaimLeaseTTL).Unix(),
				}
				old.LastClaimEpoch = 1
				srv.setState(t, gcs, old)

				// Start from aborted gen 2 with unrecorded claim, reset to gen 3, cut to gen 4 (drops pending tombstone).
				rec := makeMappedSourceOpenPendingRecord(c, spec, 2, now)
				rec.FallbackPolicy = tc.policy
				if _, _, err := c.mutateGangRecord(ctx, id, func(_ *gang.Record) (*gang.Record, bool, error) {
					return rec.Clone(), true, nil
				}); err != nil {
					t.Fatal(err)
				}
				aborted, _ := stepTestGangRecord(t, c, id, gang.Event{
					Kind: gang.EventReport, Index: 0, Gen: 2, State: gang.MemberFailed, Detail: "abort",
				}, now)
				stepTestGangRecord(t, c, id, gang.Event{Kind: gang.EventTick}, time.Unix(aborted.AbortDeadlineUnix+1, 0))
				for i := 0; i < 2; i++ {
					stepTestGangRecord(t, c, id, gang.Event{
						Kind: gang.EventReport, Index: i, Gen: 3, State: gang.MemberReady,
						PodUID: fmt.Sprintf("u3-%d", i), PodName: fmt.Sprintf("p-%d", i),
						Namespace: "default", NodeName: fmt.Sprintf("n%d", i), PodIP: fmt.Sprintf("10.10.3.%d", i+1),
						LogicalKey: c.gangMemberLogicalKey(spec, i),
					}, curNow)
				}
				stepTestGangRecord(t, c, id, gang.Event{Kind: gang.EventCutRequest, Index: 0, Gen: 3, ForceFullGang: true, Reason: "spot"}, curNow)
				for i := 0; i < 2; i++ {
					stepTestGangRecord(t, c, id, gang.Event{Kind: gang.EventReport, Index: i, Gen: 4, State: gang.MemberHeld}, curNow)
				}
				for i := 0; i < 2; i++ {
					stepTestGangRecord(t, c, id, gang.Event{Kind: gang.EventReport, Index: i, Gen: 4, State: gang.MemberAligned}, curNow)
				}
				var gen4 *gang.Record
				for i := 0; i < 2; i++ {
					gen4, _ = stepTestGangRecord(t, c, id, gang.Event{
						Kind: gang.EventReport, Index: i, Gen: 4, State: gang.MemberCommitted,
						SnapshotID: fmt.Sprintf("s4-%d", i), SnapshotBucket: "bkt",
					}, curNow)
				}
				if gen4.ManifestTombstone || !gen4.ManifestDirty || gen4.ClaimClusterID != "" {
					t.Fatalf("expected gen 4 dirty with dropped tombstone and empty claim, got %+v", gen4)
				}

				// Negative check: partial tuple (missing SelectionDigest) and foreign root UID remain blocked.
				bad := old
				badClaim := *old.Claim
				badClaim.SelectionDigest = ""
				bad.Claim = &badClaim
				srv.setState(t, gcs, bad)
				if err := c.syncGangManifest(ctx, gen4); err == nil {
					t.Fatal("expected partial unacked opening (empty SelectionDigest) to block supersede")
				}
				badClaim.SelectionDigest = oldDigest
				badClaim.RootUID = "other-root"
				srv.setState(t, gcs, bad)
				if err := c.syncGangManifest(ctx, gen4); err == nil {
					t.Fatal("expected foreign-root opening to block supersede")
				}

				// Exact own unacknowledged source opening is superseded immediately.
				srv.setState(t, gcs, old)
				if err := c.syncGangManifest(ctx, gen4); err != nil {
					t.Fatalf("expected own unacked opening superseded under %s, got %v", tc.policy, err)
				}
				got := srv.getState(t, gcs, spec.WKey)
				if got == nil || got.Gen != 4 || !got.Complete || got.Claim != nil || got.Tombstone {
					t.Fatalf("expected complete unclaimed gen 4 manifest, got %+v", got)
				}
			})
		}
	})

	t.Run("partial_and_wildcard_claimed_tombstone_rejected", func(t *testing.T) {
		gcs, srv := newCASGangGCS(t, "bkt")
		c := newTestGangController(t, k8sfake.NewSimpleClientset(), fake.NewSimpleDynamicClient(runtime.NewScheme()), gcs, true)
		spec := &gang.Spec{
			ID: "root-a", RootUID: "root-a", WKey: "default/partial", Namespace: "default",
			RootKind: workload.KindJob, RootName: "partial", Size: 2,
		}
		base := makeCompleteTestGangState(c, spec, 3, now)
		base.CreatorClusterID = "cluster-a"
		base.CreatorRootUID = "root-a"
		digest := gcsstore.ComputeGangStateSelectionDigest(base)
		tracked := &gang.Record{
			ID: "root-a", RootUID: "root-a", WKey: spec.WKey, Namespace: "default",
			RootKind: workload.KindJob, RootName: "partial", Gen: 3, ManifestGen: 3,
			Phase: gang.PhaseAborting, CrossCluster: true,
			ClaimClusterID: "cluster-a", ClaimRootUID: "root-a", ClaimEpoch: 2, ClaimGen: 3,
			ClaimSelectionDigest: digest,
		}
		untracked := &gang.Record{
			ID: "root-a", RootUID: "root-a", WKey: spec.WKey, Namespace: "default",
			RootKind: workload.KindJob, RootName: "partial", Gen: 3, ManifestGen: 3,
			Phase: gang.PhaseAborting, CrossCluster: true,
			ManifestSelectionDigest: digest,
		}
		trackedNoRoot := tracked.Clone()
		trackedNoRoot.ClaimRootUID = ""
		trackedNoGen := tracked.Clone()
		trackedNoGen.ClaimGen = 0
		trackedNoEpoch := tracked.Clone()
		trackedNoEpoch.ClaimEpoch = 0
		trackedNoDigest := tracked.Clone()
		trackedNoDigest.ClaimSelectionDigest = ""

		cases := []struct {
			name        string
			rec         *gang.Record
			creatorRoot string
			claim       *gcsstore.GangStateClaim
		}{
			{"empty_cluster", tracked, "root-a", &gcsstore.GangStateClaim{RootUID: "root-a", Epoch: 2, Gen: 3, SelectionDigest: digest}},
			{"empty_root", tracked, "root-a", &gcsstore.GangStateClaim{ClusterID: "cluster-a", Epoch: 2, Gen: 3, SelectionDigest: digest}},
			{"zero_epoch", tracked, "root-a", &gcsstore.GangStateClaim{ClusterID: "cluster-a", RootUID: "root-a", Gen: 3, SelectionDigest: digest}},
			{"zero_gen", tracked, "root-a", &gcsstore.GangStateClaim{ClusterID: "cluster-a", RootUID: "root-a", Epoch: 2, SelectionDigest: digest}},
			{"wrong_gen", tracked, "root-a", &gcsstore.GangStateClaim{ClusterID: "cluster-a", RootUID: "root-a", Epoch: 2, Gen: 2, SelectionDigest: digest}},
			{"tracked_empty_local_root", trackedNoRoot, "root-a", &gcsstore.GangStateClaim{ClusterID: "cluster-a", RootUID: "root-a", Epoch: 2, Gen: 3, SelectionDigest: digest}},
			{"tracked_zero_local_gen", trackedNoGen, "root-a", &gcsstore.GangStateClaim{ClusterID: "cluster-a", RootUID: "root-a", Epoch: 2, Gen: 3, SelectionDigest: digest}},
			{"tracked_zero_local_epoch", trackedNoEpoch, "root-a", &gcsstore.GangStateClaim{ClusterID: "cluster-a", RootUID: "root-a", Epoch: 2, Gen: 3, SelectionDigest: digest}},
			{"tracked_empty_expected_digest", trackedNoDigest, "root-a", &gcsstore.GangStateClaim{ClusterID: "cluster-a", RootUID: "root-a", Epoch: 2, Gen: 3, SelectionDigest: digest}},
			{"untracked_claimed_state", untracked, "root-a", &gcsstore.GangStateClaim{ClusterID: "cluster-a", RootUID: "root-a", Epoch: 2, Gen: 3, State: gcsstore.GangClaimStateClaimed, SelectionDigest: digest}},
			{"untracked_opening_empty_digest", untracked, "root-a", &gcsstore.GangStateClaim{ClusterID: "cluster-a", RootUID: "root-a", Epoch: 2, Gen: 3, State: gcsstore.GangClaimStateOpening}},
			{"untracked_opening_foreign_creator", untracked, "other-root", &gcsstore.GangStateClaim{ClusterID: "cluster-a", RootUID: "root-a", Epoch: 2, Gen: 3, State: gcsstore.GangClaimStateOpening, SelectionDigest: digest}},
		}
		for _, tc := range cases {
			t.Run(tc.name, func(t *testing.T) {
				st := base
				st.CreatorRootUID = tc.creatorRoot
				st.Claim = tc.claim
				srv.setState(t, gcs, st)
				if err := c.tombstoneGangManifest(ctx, gcs, tc.rec, now); err != nil {
					t.Fatalf("tombstoneGangManifest: %v", err)
				}
				if srv.getState(t, gcs, spec.WKey).Tombstone {
					t.Fatalf("expected partial/unowned claim %s rejected from tombstone", tc.name)
				}
			})
		}
	})
}

func TestGangStaleGenClaimOpeningAndHistoricalTombstone(t *testing.T) {
	ctx := context.Background()
	now := time.Unix(1700000000, 0)

	setupOutageThroughNextCut := func(t *testing.T, suffix string) (*Controller, *k8sfake.Clientset, *gcsstore.Client, *casGangGCSServer, *gang.Spec, *gang.Record) {
		t.Helper()
		gcs, srv := newCASGangGCS(t, "bkt")
		id := types.UID("job-stale-gen-" + suffix)
		job, _ := makeIndexedGangJobAndPod("default", "sg-"+suffix, id, 2, 0, "", "", "", "", false)
		kube := k8sfake.NewSimpleClientset(job)
		seedShard0WithUID(t, kube, "cluster-a")
		c := newTestGangController(t, kube, fake.NewSimpleDynamicClient(runtime.NewScheme()), gcs, true)
		c.nowFn = func() time.Time { return now }
		spec := &gang.Spec{
			ID: id, RootUID: id, WKey: "default/sg-" + suffix, Namespace: "default",
			RootKind: workload.KindJob, RootName: "sg-" + suffix, Size: 2, SurvivorHold: true,
		}
		st := makeCompleteTestGangState(c, spec, 2, now)
		st.CreatorClusterID = "cluster-a"
		st.CreatorRootUID = string(id)
		srv.setState(t, gcs, st)
		rec := makeMappedSourceOpenPendingRecord(c, spec, 2, now)
		if _, _, err := c.mutateGangRecord(ctx, id, func(_ *gang.Record) (*gang.Record, bool, error) {
			return rec.Clone(), true, nil
		}); err != nil {
			t.Fatal(err)
		}
		adv, _, err := c.persistOpeningFenceAndAdvance(ctx, rec)
		if err != nil || !adv.ClaimOpening || adv.ResumeOpenRev == 0 {
			t.Fatalf("open gen 2: err=%v rec=%+v", err, adv)
		}
		c.waitGangFanOut(ctx)
		var running *gang.Record
		for i := 0; i < 2; i++ {
			running, _ = stepTestGangRecord(t, c, id, gang.Event{
				Kind: gang.EventReport, Index: i, Gen: 2, Rev: adv.ResumeOpenRev, State: gang.MemberOpen,
			}, now)
		}
		if running.Phase != gang.PhaseRunning || !running.ManifestTombstone {
			t.Fatalf("expected Running+ManifestTombstone at gen 2, got %+v", running)
		}
		// Storage outage blocks gen-2 tombstone through the next cut to gen 3.
		srv.setHooks(nil, func(*http.Request, string, []byte) int { return http.StatusServiceUnavailable })
		if err := c.syncGangManifest(ctx, running); err == nil {
			t.Fatal("expected gen-2 tombstone blocked during outage")
		}
		stepTestGangRecord(t, c, id, gang.Event{Kind: gang.EventCutRequest, Index: 0, Gen: 2, ForceFullGang: true, Reason: "spot"}, now)
		for i := 0; i < 2; i++ {
			stepTestGangRecord(t, c, id, gang.Event{Kind: gang.EventReport, Index: i, Gen: 3, State: gang.MemberHeld}, now)
		}
		for i := 0; i < 2; i++ {
			stepTestGangRecord(t, c, id, gang.Event{Kind: gang.EventReport, Index: i, Gen: 3, State: gang.MemberAligned}, now)
		}
		var gen3 *gang.Record
		for i := 0; i < 2; i++ {
			gen3, _ = stepTestGangRecord(t, c, id, gang.Event{
				Kind: gang.EventReport, Index: i, Gen: 3, State: gang.MemberCommitted,
				SnapshotID: fmt.Sprintf("s3-%d", i), SnapshotBucket: "bkt",
			}, now)
		}
		if gen3.Phase != gang.PhaseSuspended || gen3.Gen != 3 || gen3.ClaimGen != 2 || gen3.ManifestGen != 3 || !gen3.ManifestDirty || gen3.ClaimOpening {
			t.Fatalf("unexpected gen 3 state: %+v", gen3)
		}
		return c, kube, gcs, srv, spec, gen3
	}

	t.Run("root_deleted_writes_next_gen_and_deletes_record", func(t *testing.T) {
		c, kube, gcs, srv, spec, _ := setupOutageThroughNextCut(t, "del")
		if err := kube.BatchV1().Jobs("default").Delete(ctx, spec.RootName, metav1.DeleteOptions{}); err != nil {
			t.Fatal(err)
		}
		srv.setHooks(nil, nil)
		c.runGangTickOnce(ctx)
		c.runGangTickOnce(ctx)
		got := srv.getState(t, gcs, spec.WKey)
		if got == nil || got.Gen != 3 || !got.Complete || got.Tombstone || got.Claim != nil {
			t.Fatalf("expected gen 3 complete unclaimed manifest written, got %+v", got)
		}
		if local, _ := c.getGangRecord(ctx, spec.ID); local != nil {
			t.Fatalf("expected local record deleted after gen 3 flush, got %+v", local)
		}
	})

	t.Run("suspended_and_readmitted_opens_with_next_gen_fence", func(t *testing.T) {
		c, kube, gcs, srv, spec, gen3 := setupOutageThroughNextCut(t, "susp")
		// Even a stale-gen ClaimOpening=true must never bypass gen 3's opening fence.
		staleCheck := gen3.Clone()
		staleCheck.ClaimOpening = true
		if !staleCheck.RequiresOpeningFence() {
			t.Fatal("expected RequiresOpeningFence=true when ClaimOpening belongs to stale ClaimGen=2")
		}

		// Suspend root and restore storage; also invoke direct stockout release path.
		job, err := kube.BatchV1().Jobs("default").Get(ctx, spec.RootName, metav1.GetOptions{})
		if err != nil {
			t.Fatal(err)
		}
		job.Spec.Suspend = ptr.To(true)
		if _, err := kube.BatchV1().Jobs("default").Update(ctx, job, metav1.UpdateOptions{}); err != nil {
			t.Fatal(err)
		}
		srv.setHooks(nil, nil)
		if err := c.releaseGangClaimPreOpen(ctx, spec.ID, "stockout"); err != nil {
			t.Fatalf("releaseGangClaimPreOpen: %v", err)
		}
		c.runGangTickOnce(ctx)
		local, _ := c.getGangRecord(ctx, spec.ID)
		if local.ClaimOpening || local.ClaimFenced || local.ClaimReleasePending || !local.RequiresOpeningFence() {
			t.Fatalf("expected stale gen-2 claim not promoted or fenced, got %+v", local)
		}

		// Unsuspend, restore, and map gen 3: Open must wait for and persist a gen-3 opening fence.
		job.Spec.Suspend = ptr.To(false)
		if _, err := kube.BatchV1().Jobs("default").Update(ctx, job, metav1.UpdateOptions{}); err != nil {
			t.Fatal(err)
		}
		var cur *gang.Record
		for i := 0; i < 2; i++ {
			cur, _ = stepTestGangRecord(t, c, spec.ID, gang.Event{
				Kind: gang.EventReport, Index: i, Gen: 3, State: gang.MemberRestored,
				PodUID: fmt.Sprintf("r3-%d", i), PodName: fmt.Sprintf("p3-%d", i),
				Namespace: "default", NodeName: fmt.Sprintf("n%d", i), PodIP: fmt.Sprintf("10.10.2.%d", i+1),
			}, now)
		}
		mapRev := cur.ResumeMapRev
		for i := 0; i < 2; i++ {
			cur, _ = stepTestGangRecord(t, c, spec.ID, gang.Event{
				Kind: gang.EventReport, Index: i, Gen: 3, Rev: mapRev,
				State: gang.MemberMapped, RequireOpeningFence: cur.RequiresOpeningFence(),
			}, now)
		}
		if !cur.OpenFencePending || cur.ResumeOpenRev != 0 {
			t.Fatalf("expected gen 3 gated on OpenFencePending, got pending=%v openRev=%d", cur.OpenFencePending, cur.ResumeOpenRev)
		}
		adv, fanOut, err := c.persistOpeningFenceAndAdvance(ctx, cur)
		if err != nil || !fanOut || !adv.ClaimOpening || adv.ClaimGen != 3 || adv.ResumeOpenRev == 0 {
			t.Fatalf("expected gen 3 opening fence persisted, fanOut=%v err=%v rec=%+v", fanOut, err, adv)
		}
		c.waitGangFanOut(ctx)
		got := srv.getState(t, gcs, spec.WKey)
		if got == nil || got.Gen != 3 || got.Claim == nil || got.Claim.Gen != 3 || got.Claim.State != gcsstore.GangClaimStateOpening {
			t.Fatalf("expected GCS gen 3 opening fence, got %+v", got)
		}
	})

	t.Run("next_cut_aborts_tombstones_historical_gen_and_clears_claim", func(t *testing.T) {
		c, _, gcs, srv, spec, _ := setupOutageThroughNextCut(t, "abort")
		// Also verify an already-pending release on stale ClaimGen=2 clears ClaimReleasePending without setting ClaimOpening.
		if _, _, err := c.mutateGangRecord(ctx, spec.ID, func(cur *gang.Record) (*gang.Record, bool, error) {
			cur.ClaimReleasePending = true
			return cur, true, nil
		}); err != nil {
			t.Fatal(err)
		}
		if err := c.releaseGangClaimPreOpen(ctx, spec.ID, "pending-old"); err != nil {
			t.Fatalf("releaseGangClaimPreOpen pending-old: %v", err)
		}
		afterRel, _ := c.getGangRecord(ctx, spec.ID)
		if afterRel.ClaimReleasePending || afterRel.ClaimOpening {
			t.Fatalf("expected ClaimReleasePending cleared and ClaimOpening=false, got pending=%v opening=%v",
				afterRel.ClaimReleasePending, afterRel.ClaimOpening)
		}

		// Abort gen 3 before gen 3 is published; storage still holds owned gen 2 opening.
		aborted, res := stepTestGangRecord(t, c, spec.ID, gang.Event{
			Kind: gang.EventReport, Index: 0, Gen: 3, State: gang.MemberFailed,
			SnapshotStillValid: false, Detail: "gen 3 abort",
		}, now)
		if !res.Accepted || aborted.Phase != gang.PhaseAborting || !aborted.ManifestTombstone || aborted.ManifestGen != 3 {
			t.Fatalf("expected gen 3 Aborting+ManifestTombstone, res=%+v rec=%+v", res, aborted)
		}
		srv.setHooks(nil, nil)
		if err := c.syncGangManifest(ctx, aborted); err != nil {
			t.Fatalf("syncGangManifest historical tombstone: %v", err)
		}
		got := srv.getState(t, gcs, spec.WKey)
		if got == nil || got.Gen != 2 || !got.Tombstone {
			t.Fatalf("expected historical gen 2 manifest tombstoned, got %+v", got)
		}
		final, _ := c.getGangRecord(ctx, spec.ID)
		if final.ManifestTombstone || final.ClaimClusterID != "" || final.ClaimGen != 0 || final.ClaimEpoch != 0 {
			t.Fatalf("expected historical claim cleared after tombstoning gen 2, got %+v", final)
		}
	})
}

func TestGangSuspendedFenceBudgetPostConfirmDeadlineAndLostOwnership(t *testing.T) {
	ctx := context.Background()
	baseNow := time.Unix(1700000000, 0)

	t.Run("suspended_over_24h_with_60s_outage_opens_warm", func(t *testing.T) {
		gcs, srv := newCASGangGCS(t, "bkt")
		id := types.UID("job-25h-susp")
		job, _ := makeIndexedGangJobAndPod("default", "s25", id, 2, 0, "", "", "", "", false)
		kube := k8sfake.NewSimpleClientset(job)
		seedShard0WithUID(t, kube, "cluster-a")
		c := newTestGangController(t, kube, fake.NewSimpleDynamicClient(runtime.NewScheme()), gcs, true)
		var clock atomic.Int64
		clock.Store(baseNow.Add(25 * time.Hour).Unix())
		c.nowFn = func() time.Time { return time.Unix(clock.Load(), 0) }

		spec := &gang.Spec{
			ID: id, RootUID: id, WKey: "default/s25", Namespace: "default",
			RootKind: workload.KindJob, RootName: "s25", Size: 2, SurvivorHold: true,
		}
		st := makeCompleteTestGangState(c, spec, 2, baseNow)
		st.CreatorClusterID = "cluster-a"
		st.CreatorRootUID = string(id)
		srv.setState(t, gcs, st)

		rec := makeMappedSourceOpenPendingRecord(c, spec, 2, baseNow)
		rec.Phase = gang.PhaseSuspended
		rec.OpenFencePending = false
		rec.ResumeMapRev = 0
		rec.ResumeDeadlineUnix = 0
		rec.SuspendedDeadlineUnix = baseNow.Add(24 * time.Hour).Unix()
		for i := 0; i < 2; i++ {
			rec.Members[i].State = gang.MemberCommitted
			rec.Members[i].MappedRev = 0
		}
		if _, _, err := c.mutateGangRecord(ctx, id, func(_ *gang.Record) (*gang.Record, bool, error) {
			return rec.Clone(), true, nil
		}); err != nil {
			t.Fatal(err)
		}

		resumeAt := c.now()
		var cur *gang.Record
		for i := 0; i < 2; i++ {
			cur, _ = stepTestGangRecord(t, c, id, gang.Event{
				Kind: gang.EventReport, Index: i, Gen: 2, State: gang.MemberRestored,
				PodUID: fmt.Sprintf("r-%d", i), PodName: fmt.Sprintf("s25-%d", i),
				Namespace: "default", NodeName: fmt.Sprintf("n%d", i), PodIP: fmt.Sprintf("10.10.1.%d", i+1),
			}, resumeAt)
		}
		wantFloor := resumeAt.Add(cur.EffectiveRestoreBarrierTimeout()).Unix()
		if cur.Phase != gang.PhaseResuming || cur.SuspendedDeadlineUnix < wantFloor {
			t.Fatalf("expected SuspendedDeadlineUnix raised to >= %d, got phase=%s dl=%d",
				wantFloor, cur.Phase, cur.SuspendedDeadlineUnix)
		}
		for i := 0; i < 2; i++ {
			cur, _ = stepTestGangRecord(t, c, id, gang.Event{
				Kind: gang.EventReport, Index: i, Gen: 2, Rev: cur.ResumeMapRev,
				State: gang.MemberMapped, RequireOpeningFence: true,
			}, resumeAt)
		}

		// 60s storage outage across two resume windows.
		srv.setHooks(nil, func(*http.Request, string, []byte) int { return http.StatusServiceUnavailable })
		c.runGangTickOnce(ctx) // records initial 503 fence error
		clock.Store(resumeAt.Add(35 * time.Second).Unix())
		c.runGangTickOnce(ctx)
		clock.Store(resumeAt.Add(60 * time.Second).Unix())
		c.runGangTickOnce(ctx)
		mid, _ := c.getGangRecord(ctx, id)
		if mid.Phase != gang.PhaseResuming || !mid.OpenFencePending || mid.ResumeOpenRev != 0 {
			t.Fatalf("expected Resuming+OpenFencePending through 60s outage, got %+v", mid)
		}
		evs, _ := kube.CoreV1().Events("default").List(ctx, metav1.ListOptions{})
		sawLastErr := false
		for _, ev := range evs.Items {
			if ev.Reason == gang.ReasonDegraded && strings.Contains(ev.Message, "last error:") && strings.Contains(ev.Message, "503") {
				sawLastErr = true
			}
		}
		if !sawLastErr {
			t.Fatalf("expected OpenFenceDelayed event to include last fence error, got %+v", evs.Items)
		}

		// Storage recovers after 60s -> opens warm.
		srv.setHooks(nil, nil)
		clock.Store(resumeAt.Add(65 * time.Second).Unix())
		c.runGangTickOnce(ctx)
		opened, _ := c.getGangRecord(ctx, id)
		if opened.Phase != gang.PhaseResuming || !opened.ClaimOpening || opened.ResumeOpenRev == 0 {
			t.Fatalf("expected warm Open after 60s outage, got %+v", opened)
		}

		// HoldM1: HoldDeadlineUnix is never extended, and expired OpenFencePending falls back to HoldM1 then Escalating.
		holdRec := gang.NewRecord(spec, gang.DefaultVIPCIDR, gang.ModeSurvivorHold, gang.DefaultHoldTimeout, "fp-1", true, baseNow)
		holdRec.Gen = 2
		holdRec.Phase = gang.PhaseHoldM1
		holdRec.CutMode = gang.ModeSurvivorHold
		holdRec.HoldDeadlineUnix = baseNow.Add(10 * time.Second).Unix()
		holdRec.Members[0].Victim = true
		holdRec.Members[0].State = gang.MemberCommitted
		holdRec.Members[0].SnapshotID = "s0"
		holdRec.Members[0].SnapshotGen = 2
		holdRec.Members[1].State = gang.MemberPlugged
		holdRec.Members[1].PodUID = "surv-1"
		holdRec.Members[1].PodIP = "10.10.0.2"
		late := baseNow.Add(20 * time.Second)
		_, _ = gang.Advance(holdRec, gang.Event{
			Kind: gang.EventReport, Index: 0, Gen: 2, State: gang.MemberRestored,
			PodUID: "vic-0", PodIP: "10.10.0.1",
		}, late)
		if holdRec.Phase != gang.PhaseResuming || holdRec.HoldDeadlineUnix != baseNow.Add(10*time.Second).Unix() {
			t.Fatalf("expected HoldDeadlineUnix untouched on enterResuming, got phase=%s holdDL=%d", holdRec.Phase, holdRec.HoldDeadlineUnix)
		}
		holdRec.OpenFencePending = true
		holdRec.ResumeDeadlineUnix = late.Add(30 * time.Second).Unix()
		_, tRes := gang.Advance(holdRec, gang.Event{Kind: gang.EventTick}, late.Add(30*time.Second))
		if !tRes.ResumeRecovered || holdRec.Phase != gang.PhaseHoldM1 {
			t.Fatalf("expected OpenFencePending expiry to recover Hold gang to HoldM1, res=%+v phase=%s", tRes, holdRec.Phase)
		}
		_, _ = gang.Advance(holdRec, gang.Event{Kind: gang.EventTick}, late.Add(31*time.Second))
		if holdRec.Phase != gang.PhaseEscalating {
			t.Fatalf("expected recovered HoldM1 gang to escalate on next tick, got %s", holdRec.Phase)
		}
	})

	t.Run("fence_confirm_near_and_past_deadline_survives_next_tick", func(t *testing.T) {
		for _, tc := range []struct {
			name   string
			offset time.Duration
		}{
			{"one_second_before", -time.Second},
			{"one_second_after", time.Second},
		} {
			t.Run(tc.name, func(t *testing.T) {
				gcs, srv := newCASGangGCS(t, "bkt")
				id := types.UID("job-dl-" + tc.name)
				job, _ := makeIndexedGangJobAndPod("default", "dl-"+tc.name, id, 2, 0, "", "", "", "", false)
				kube := k8sfake.NewSimpleClientset(job)
				seedShard0WithUID(t, kube, "cluster-a")
				c := newTestGangController(t, kube, fake.NewSimpleDynamicClient(runtime.NewScheme()), gcs, true)
				deadline := baseNow.Add(gang.DefaultResumeTimeout)
				confirmAt := deadline.Add(tc.offset)
				var clock atomic.Int64
				clock.Store(confirmAt.Unix())
				c.nowFn = func() time.Time { return time.Unix(clock.Load(), 0) }

				spec := &gang.Spec{
					ID: id, RootUID: id, WKey: "default/dl-" + tc.name, Namespace: "default",
					RootKind: workload.KindJob, RootName: "dl-" + tc.name, Size: 2,
				}
				st := makeCompleteTestGangState(c, spec, 2, baseNow)
				st.CreatorClusterID = "cluster-a"
				st.CreatorRootUID = string(id)
				srv.setState(t, gcs, st)
				rec := makeMappedSourceOpenPendingRecord(c, spec, 2, baseNow)
				rec.ResumeDeadlineUnix = deadline.Unix()
				if _, _, err := c.mutateGangRecord(ctx, id, func(_ *gang.Record) (*gang.Record, bool, error) {
					return rec.Clone(), true, nil
				}); err != nil {
					t.Fatal(err)
				}

				adv, fanOut, err := c.persistOpeningFenceAndAdvance(ctx, rec)
				if err != nil || !fanOut || adv.ResumeOpenRev == 0 {
					t.Fatalf("persistOpeningFenceAndAdvance: fanOut=%v err=%v rec=%+v", fanOut, err, adv)
				}
				c.waitGangFanOut(ctx)
				wantDL := confirmAt.Add(gang.ResumeTimeoutForSize(2)).Unix()
				if adv.ResumeDeadlineUnix < wantDL {
					t.Fatalf("expected ResumeDeadlineUnix >= %d, got %d", wantDL, adv.ResumeDeadlineUnix)
				}
				clock.Store(confirmAt.Add(2 * time.Second).Unix())
				c.runGangTickOnce(ctx)
				afterTick, _ := c.getGangRecord(ctx, id)
				if afterTick.Phase != gang.PhaseResuming || afterTick.ResumeOpenRev == 0 {
					t.Fatalf("expected Resuming to survive tick 2s after Open, got phase=%s", afterTick.Phase)
				}
				var cur *gang.Record
				for i := 0; i < 2; i++ {
					cur, _ = stepTestGangRecord(t, c, id, gang.Event{
						Kind: gang.EventReport, Index: i, Gen: 2, Rev: adv.ResumeOpenRev, State: gang.MemberOpen,
					}, c.now())
				}
				if cur.Phase != gang.PhaseRunning {
					t.Fatalf("expected Running after MemberOpen, got %s", cur.Phase)
				}
			})
		}
	})

	t.Run("definitive_lost_ownership_fences_on_first_tick", func(t *testing.T) {
		cases := []struct {
			name         string
			explicitWKey bool
			mutate       func(st *gcsstore.GangState) *gcsstore.GangState
		}{
			{"claimed_missing", false, func(*gcsstore.GangState) *gcsstore.GangState { return nil }},
			{"peer_tombstoned", false, func(st *gcsstore.GangState) *gcsstore.GangState { st.Tombstone = true; return st }},
			{"peer_released", false, func(st *gcsstore.GangState) *gcsstore.GangState { st.Claim = nil; return st }},
			{"superseded_same_root", false, func(st *gcsstore.GangState) *gcsstore.GangState { st.Gen = 3; return st }},
			{"superseded_other_root", false, func(st *gcsstore.GangState) *gcsstore.GangState { st.Gen = 3; st.RootName = "other"; return st }},
			{"explicit_other_root_unclaimed", true, func(st *gcsstore.GangState) *gcsstore.GangState { st.RootName = "other"; st.Claim = nil; return st }},
			{"explicit_other_root_tombstoned", true, func(st *gcsstore.GangState) *gcsstore.GangState {
				st.RootName = "other"
				st.Tombstone = true
				return st
			}},
		}
		for _, tc := range cases {
			t.Run(tc.name, func(t *testing.T) {
				gcs, srv := newCASGangGCS(t, "bkt")
				id := types.UID("job-lost-" + tc.name)
				job, _ := makeIndexedGangJobAndPod("default", "lo", id, 2, 0, "", "", "", "", false)
				kube := k8sfake.NewSimpleClientset(job)
				seedShard0WithUID(t, kube, "cluster-a")
				c := newTestGangController(t, kube, fake.NewSimpleDynamicClient(runtime.NewScheme()), gcs, true)
				c.nowFn = func() time.Time { return baseNow }
				spec := &gang.Spec{
					ID: id, RootUID: id, WKey: "default/lo-" + tc.name, Namespace: "default",
					RootKind: workload.KindJob, RootName: "lo", Size: 2, ExplicitWKey: tc.explicitWKey,
				}
				st := makeCompleteTestGangState(c, spec, 2, baseNow)
				digest := gcsstore.ComputeGangStateSelectionDigest(st)
				st.Claim = &gcsstore.GangStateClaim{
					ClusterID: "cluster-a", RootUID: string(id), Epoch: 1, Gen: 2,
					State: gcsstore.GangClaimStateClaimed, SelectionDigest: digest,
					ClaimExpiresUnix: baseNow.Add(10 * time.Minute).Unix(),
				}
				if out := tc.mutate(&st); out != nil {
					srv.setState(t, gcs, *out)
				}
				rec := makeMappedSourceOpenPendingRecord(c, spec, 2, baseNow)
				rec.ExplicitWKey = tc.explicitWKey
				rec.ClaimClusterID = "cluster-a"
				rec.ClaimRootUID = string(id)
				rec.ClaimEpoch = 1
				rec.ClaimGen = 2
				rec.ClaimSelectionDigest = digest
				if _, _, err := c.mutateGangRecord(ctx, id, func(_ *gang.Record) (*gang.Record, bool, error) {
					return rec.Clone(), true, nil
				}); err != nil {
					t.Fatal(err)
				}
				c.runGangTickOnce(ctx)
				local, _ := c.getGangRecord(ctx, id)
				if !local.ClaimFenced || local.OpenFencePending || local.ManifestWritten || local.ManifestTombstone || local.ResumeOpenRev != 0 {
					t.Fatalf("expected fenced on first tick without tombstone, got %+v", local)
				}
			})
		}

		// Ambiguous-503 reread ignores mismatched namespace; alreadyOpening invalidates pin cache.
		gcs, srv := newCASGangGCS(t, "bkt")
		id := types.UID("job-ambig-ns")
		kube := k8sfake.NewSimpleClientset()
		seedShard0WithUID(t, kube, "cluster-a")
		c := newTestGangController(t, kube, fake.NewSimpleDynamicClient(runtime.NewScheme()), gcs, true)
		c.nowFn = func() time.Time { return baseNow }
		spec := &gang.Spec{
			ID: id, RootUID: id, WKey: "default/ambig-ns", Namespace: "default",
			RootKind: workload.KindJob, RootName: "ambig-ns", Size: 2,
		}
		st := makeCompleteTestGangState(c, spec, 2, baseNow)
		st.CreatorClusterID = "cluster-a"
		st.CreatorRootUID = string(id)
		digest := gcsstore.ComputeGangStateSelectionDigest(st)
		srv.setState(t, gcs, st)
		rec := makeMappedSourceOpenPendingRecord(c, spec, 2, baseNow)
		if _, _, err := c.mutateGangRecord(ctx, id, func(_ *gang.Record) (*gang.Record, bool, error) {
			return rec.Clone(), true, nil
		}); err != nil {
			t.Fatal(err)
		}
		srv.setHooks(nil, func(*http.Request, string, []byte) int {
			wrongNS := st
			wrongNS.Namespace = "other-ns"
			wrongNS.Claim = &gcsstore.GangStateClaim{
				ClusterID: "cluster-a", RootUID: string(id), Epoch: 1, Gen: 2,
				State: gcsstore.GangClaimStateOpening, SelectionDigest: digest,
				ClaimExpiresUnix: baseNow.Add(10 * time.Minute).Unix(),
			}
			srv.setState(t, gcs, wrongNS)
			return http.StatusServiceUnavailable
		})
		if _, _, err := c.persistOpeningFenceAndAdvance(ctx, rec); err == nil {
			t.Fatal("expected ambiguous reread to reject mismatched namespace")
		}
		srv.setHooks(nil, nil)
		st.Claim = &gcsstore.GangStateClaim{
			ClusterID: "cluster-a", RootUID: string(id), Epoch: 1, Gen: 2,
			State: gcsstore.GangClaimStateOpening, SelectionDigest: digest,
			ClaimExpiresUnix: baseNow.Add(10 * time.Minute).Unix(),
		}
		srv.setState(t, gcs, st)
		c.gang.pinCacheMu.Lock()
		beforePinGen := c.gang.pinCacheGen
		c.gang.pinCacheMu.Unlock()
		if _, _, err := c.persistOpeningFenceAndAdvance(ctx, rec); err != nil {
			t.Fatalf("alreadyOpening persistOpeningFenceAndAdvance: %v", err)
		}
		c.waitGangFanOut(ctx)
		c.gang.pinCacheMu.Lock()
		afterPinGen := c.gang.pinCacheGen
		c.gang.pinCacheMu.Unlock()
		if afterPinGen <= beforePinGen {
			t.Fatalf("expected pin cache invalidated on alreadyOpening: before=%d after=%d", beforePinGen, afterPinGen)
		}
	})

	t.Run("resuming_cut_request_fenced_guard_and_preserves_suspended_deadline", func(t *testing.T) {
		c := newTestGangController(t, k8sfake.NewSimpleClientset(), fake.NewSimpleDynamicClient(runtime.NewScheme()), nil, true)
		spec := &gang.Spec{
			ID: "job-rcut", RootUID: "job-rcut", WKey: "default/rcut", Namespace: "default",
			RootKind: workload.KindJob, RootName: "rcut", Size: 2,
		}
		for _, mode := range []string{"fenced", "release_pending"} {
			r := makeMappedSourceOpenPendingRecord(c, spec, 2, baseNow)
			r.ClaimFenced = mode == "fenced"
			r.ClaimReleasePending = mode == "release_pending"
			changed, res := gang.Advance(r, gang.Event{Kind: gang.EventCutRequest, Index: 0, Gen: 2, Reason: "spot"}, baseNow)
			if changed || res.Accepted || res.Reason != gang.ErrMsgClaimFenced || r.RestoreGo || r.ManifestDirty {
				t.Fatalf("%s: expected cut request rejected as fenced, changed=%v res=%+v", mode, changed, res)
			}
		}
		r := makeMappedSourceOpenPendingRecord(c, spec, 2, baseNow)
		wantDL := baseNow.Add(15 * time.Minute).Unix()
		r.SuspendedDeadlineUnix = wantDL
		changed, res := gang.Advance(r, gang.Event{Kind: gang.EventCutRequest, Index: 0, Gen: 2, Reason: "spot"}, baseNow.Add(time.Minute))
		if !changed || !res.Accepted || r.Phase != gang.PhaseSuspended || r.SuspendedDeadlineUnix != wantDL {
			t.Fatalf("expected Suspended preserving SuspendedDeadlineUnix=%d, got phase=%s dl=%d res=%+v",
				wantDL, r.Phase, r.SuspendedDeadlineUnix, res)
		}
	})
}

func TestGangExplicitWKeyReservationEpochWatermarkMetadataAndRepair(t *testing.T) {
	ctx := context.Background()
	now := time.Unix(1700000000, 0)

	t.Run("concurrent_cold_explicit_wkey_admissions_one_winner_one_409", func(t *testing.T) {
		const sharedWKey = "default/shared-explicit-key"
		idA, idB := types.UID("job-wk-a"), types.UID("job-wk-b")
		jobA, podA := makeIndexedGangJobAndPod("default", "wk-a", idA, 2, 0, "", "wk-a-0", "", "", false)
		jobB, podB := makeIndexedGangJobAndPod("default", "wk-b", idB, 2, 0, "", "wk-b-0", "", "", false)
		jobA.Annotations[workload.AnnotationWorkloadKey] = sharedWKey
		jobB.Annotations[workload.AnnotationWorkloadKey] = sharedWKey
		kube := k8sfake.NewSimpleClientset(jobA, jobB)
		installConfigMapRVReactor(kube)
		seedShard0WithUID(t, kube, "cluster-a")

		cA := newTestGangController(t, kube, fake.NewSimpleDynamicClient(runtime.NewScheme()), nil, true)
		cB := newTestGangController(t, kube, fake.NewSimpleDynamicClient(runtime.NewScheme()), nil, true)
		cA.nowFn = func() time.Time { return now }
		cB.nowFn = func() time.Time { return now }

		specA := &gang.Spec{
			ID: idA, RootUID: idA, WKey: sharedWKey, ExplicitWKey: true,
			Namespace: "default", RootKind: workload.KindJob, RootName: "wk-a", Size: 2,
		}
		specB := &gang.Spec{
			ID: idB, RootUID: idB, WKey: sharedWKey, ExplicitWKey: true,
			Namespace: "default", RootKind: workload.KindJob, RootName: "wk-b", Size: 2,
		}

		// Dry-run explicit admission and non-explicit admission write zero BinaryData entries.
		dryCtx := &gangAdmissionContext{spec: specA, mode: gang.ModeFullGang, holdTimeout: gang.DefaultHoldTimeout, specFP: "fp", explicitWKey: true}
		if err := cA.gangCommitAdmit(ctx, dryCtx, podA.DeepCopy(), false, true); err != nil {
			t.Fatalf("dry-run admit: %v", err)
		}
		idPlain := types.UID("job-plain")
		jobP, podP := makeIndexedGangJobAndPod("default", "plain", idPlain, 2, 0, "", "plain-0", "", "", false)
		_, _ = kube.BatchV1().Jobs("default").Create(ctx, jobP, metav1.CreateOptions{})
		plainSpec := &gang.Spec{ID: idPlain, RootUID: idPlain, WKey: "default/plain", Namespace: "default", RootKind: workload.KindJob, RootName: "plain", Size: 2}
		plainCtx := &gangAdmissionContext{spec: plainSpec, mode: gang.ModeFullGang, holdTimeout: gang.DefaultHoldTimeout, specFP: "fp"}
		if err := cA.gangCommitAdmit(ctx, plainCtx, podP.DeepCopy(), false, false); err != nil {
			t.Fatalf("plain admit: %v", err)
		}
		cms, _ := kube.CoreV1().ConfigMaps("hibernaut-system").List(ctx, metav1.ListOptions{})
		for _, cm := range cms.Items {
			if len(cm.BinaryData) != 0 {
				t.Fatalf("expected 0 BinaryData entries for dry-run and non-explicit gangs, got %s: %v", cm.Name, cm.BinaryData)
			}
		}

		// Pre-create reservation shard (if absent) so both replicas contend on Update CAS.
		resShardName := gang.ShardName(gangWKeyReservationShardID("default", sharedWKey))
		if _, err := kube.CoreV1().ConfigMaps("hibernaut-system").Get(ctx, resShardName, metav1.GetOptions{}); apierrors.IsNotFound(err) {
			if _, cErr := kube.CoreV1().ConfigMaps("hibernaut-system").Create(ctx, &corev1.ConfigMap{
				ObjectMeta: metav1.ObjectMeta{Name: resShardName, Namespace: "hibernaut-system", Labels: gangStateShardLabels()},
			}, metav1.CreateOptions{}); cErr != nil {
				t.Fatal(cErr)
			}
		}

		start := make(chan struct{})
		var (
			wg         sync.WaitGroup
			errA, errB error
		)
		wg.Add(2)
		go func() {
			defer wg.Done()
			<-start
			gctx := &gangAdmissionContext{spec: specA, mode: gang.ModeFullGang, holdTimeout: gang.DefaultHoldTimeout, specFP: "fp", explicitWKey: true}
			errA = cA.gangCommitAdmit(ctx, gctx, podA.DeepCopy(), false, false)
		}()
		go func() {
			defer wg.Done()
			<-start
			gctx := &gangAdmissionContext{spec: specB, mode: gang.ModeFullGang, holdTimeout: gang.DefaultHoldTimeout, specFP: "fp", explicitWKey: true}
			errB = cB.gangCommitAdmit(ctx, gctx, podB.DeepCopy(), false, false)
		}()
		close(start)
		wg.Wait()

		if (errA == nil) == (errB == nil) {
			t.Fatalf("expected exactly 1 winner and 1 loser, got errA=%v errB=%v", errA, errB)
		}
		winner, loser, loserPod, loseErr := specA, specB, podB, errB
		if errB == nil {
			winner, loser, loserPod, loseErr = specB, specA, podA, errA
		}
		reason, code := gangAdmissionErrorStatus(loseErr)
		if reason != metav1.StatusReasonConflict || code != http.StatusConflict {
			t.Fatalf("expected 409 Conflict for loser, got %s/%d err=%v", reason, code, loseErr)
		}
		if !hasWarningEvent(t, kube, "default", gang.ReasonConfigConflict) {
			t.Fatalf("expected Warning %s event for loser", gang.ReasonConfigConflict)
		}

		binKey := gangWKeyReservationKey("default", sharedWKey)
		resCM, err := kube.CoreV1().ConfigMaps("hibernaut-system").Get(ctx, resShardName, metav1.GetOptions{})
		if err != nil {
			t.Fatal(err)
		}
		if len(resCM.Annotations) != 0 {
			t.Fatalf("expected reservation in BinaryData, not Annotations: %v", resCM.Annotations)
		}
		var stored gangWKeyReservation
		if err := json.Unmarshal(resCM.BinaryData[binKey], &stored); err != nil || stored.ID != string(winner.ID) || stored.RootUID != string(winner.RootUID) {
			t.Fatalf("unexpected BinaryData reservation: err=%v stored=%+v want=%s", err, stored, winner.ID)
		}

		// Same-owner reserve is a no-write; wrong-owner delete is a no-op.
		rvBefore := resCM.ResourceVersion
		if err := cA.reserveExplicitGangWKey(ctx, podA, winner); err != nil {
			t.Fatalf("same-owner reserve: %v", err)
		}
		if err := cA.deleteExplicitGangWKeyReservation(ctx, "default", sharedWKey, string(loser.ID), string(loser.RootUID)); err != nil {
			t.Fatalf("wrong-owner delete: %v", err)
		}
		resCM, _ = kube.CoreV1().ConfigMaps("hibernaut-system").Get(ctx, resShardName, metav1.GetOptions{})
		if resCM.ResourceVersion != rvBefore || len(resCM.BinaryData[binKey]) == 0 {
			t.Fatalf("expected no write on same-owner reserve and wrong-owner delete, rv %s -> %s", rvBefore, resCM.ResourceVersion)
		}

		// Deleting winner Job lets loser CAS-replace the dead reservation; deleting loser + tick deletes it.
		if err := kube.BatchV1().Jobs("default").Delete(ctx, winner.RootName, metav1.DeleteOptions{}); err != nil {
			t.Fatal(err)
		}
		loserCtx := &gangAdmissionContext{spec: loser, mode: gang.ModeFullGang, holdTimeout: gang.DefaultHoldTimeout, specFP: "fp", explicitWKey: true}
		if err := cB.gangCommitAdmit(ctx, loserCtx, loserPod.DeepCopy(), false, false); err != nil {
			t.Fatalf("expected dead-owner reservation replaced, got %v", err)
		}
		// Tick deletes winner's stale record without deleting loser's new reservation (owner-checked).
		cA.runGangTickOnce(ctx)
		resCM, _ = kube.CoreV1().ConfigMaps("hibernaut-system").Get(ctx, resShardName, metav1.GetOptions{})
		if err := json.Unmarshal(resCM.BinaryData[binKey], &stored); err != nil || stored.ID != string(loser.ID) {
			t.Fatalf("expected loser reservation preserved when winner record deleted, got %+v err=%v", stored, err)
		}
		if err := kube.BatchV1().Jobs("default").Delete(ctx, loser.RootName, metav1.DeleteOptions{}); err != nil {
			t.Fatal(err)
		}
		cA.runGangTickOnce(ctx)
		resCM, _ = kube.CoreV1().ConfigMaps("hibernaut-system").Get(ctx, resShardName, metav1.GetOptions{})
		if len(resCM.BinaryData[binKey]) != 0 {
			t.Fatalf("expected reservation deleted when owning gang record deleted, got %q", resCM.BinaryData[binKey])
		}
	})

	t.Run("late_member_failed_stale_epoch_rejected_after_rehydration", func(t *testing.T) {
		gcs, srv := newCASGangGCS(t, "bkt")
		id := types.UID("job-epoch-fail")
		job, pod := makeIndexedGangJobAndPod("default", "ef", id, 2, 0, "u-old-0", "ef-0", "n0", "10.116.0.10", false)
		pod.Annotations["hibernaut.gke.io/injected"] = "true"
		pod.Annotations[gang.AnnGangID] = string(id)
		pod.Annotations[gang.AnnGangIndex] = "0"
		pod.Annotations[gang.AnnGangSize] = "2"
		pod.Annotations[gang.AnnGangGen] = "2"
		pod.Annotations[annRestoreFrom] = "snap-0"
		kube := k8sfake.NewSimpleClientset(makeTestNode("n0", "10.116.0.0/24"), job, pod)
		seedShard0WithUID(t, kube, "cluster-a")
		dyn := fake.NewSimpleDynamicClientWithCustomListKinds(runtime.NewScheme(), newGangSafetyListKinds())
		c := newTestGangController(t, kube, dyn, gcs, true)
		c.nowFn = func() time.Time { return now }

		spec := &gang.Spec{
			ID: id, RootUID: id, WKey: "default/ef", Namespace: "default",
			RootKind: workload.KindJob, RootName: "ef", Size: 2, SurvivorHold: true,
		}
		srv.setState(t, gcs, makeCompleteTestGangState(c, spec, 2, now))
		smName, _ := gangMemberIdentity(spec, 0)
		admitPod := pod.DeepCopy()
		admitPod.UID = ""
		// Epoch 1 -> release -> Epoch 2 rehydration.
		gctx1 := &gangAdmissionContext{spec: spec, mode: gang.ModeFullGang, holdTimeout: gang.DefaultHoldTimeout, specFP: "fp-1", crossCluster: true, hibernautName: smName, logicalKey: c.gangMemberLogicalKey(spec, 0)}
		if err := c.gangCommitAdmit(ctx, gctx1, admitPod.DeepCopy(), false, false); err != nil {
			t.Fatal(err)
		}
		if err := c.releaseGangClaimPreOpen(ctx, id, "stockout"); err != nil {
			t.Fatal(err)
		}
		gctx2 := &gangAdmissionContext{spec: spec, mode: gang.ModeFullGang, holdTimeout: gang.DefaultHoldTimeout, specFP: "fp-1", crossCluster: true, hibernautName: smName, logicalKey: c.gangMemberLogicalKey(spec, 0)}
		if err := c.gangCommitAdmit(ctx, gctx2, admitPod.DeepCopy(), false, false); err != nil {
			t.Fatal(err)
		}
		if gctx2.rec.ClaimEpoch != 2 {
			t.Fatalf("expected ClaimEpoch=2, got %d", gctx2.rec.ClaimEpoch)
		}

		sendReport := func(state gang.MemberState, epoch uint64, stillValid bool) (int, gang.RPCResponse) {
			t.Helper()
			raw, _ := json.Marshal(gang.ReportRequest{
				Action: internalauth.ActionGangReport, NodeName: "n0",
				PodNamespace: "default", PodName: "ef-0", ExpectedPodUID: "u-old-0",
				Gang:               gang.ActionRef{ID: string(id), Index: 0, Gen: 2},
				ClaimEpoch:         epoch,
				State:              state,
				SnapshotStillValid: stillValid,
				Detail:             "boom",
			})
			var (
				code int
				resp gang.RPCResponse
			)
			c.handleGangAgentAction(ctx, internalauth.ActionGangReport, "n0", raw, func(sc int, r any, _ string, _ bool) {
				code = sc
				if rr, ok := r.(gang.RPCResponse); ok {
					resp = rr
				}
			})
			return code, resp
		}

		for _, tc := range []struct {
			epoch      uint64
			stillValid bool
		}{
			{1, false},
			{1, true},
			{0, false},
		} {
			code, resp := sendReport(gang.MemberFailed, tc.epoch, tc.stillValid)
			if code != http.StatusConflict || resp.Error != gang.ErrMsgClaimFenced {
				t.Fatalf("epoch=%d stillValid=%v: expected 409 %q, got %d %+v", tc.epoch, tc.stillValid, gang.ErrMsgClaimFenced, code, resp)
			}
		}
		local, _ := c.getGangRecord(ctx, id)
		if local.Phase != gang.PhaseSuspended || local.ManifestTombstone {
			t.Fatalf("expected epoch-2 gang intact, got phase=%s tomb=%v", local.Phase, local.ManifestTombstone)
		}

		// Re-staging on epoch 2 remains allowed; matching epoch-2 MemberFailed is accepted.
		if code, resp := sendReport(gang.MemberStaged, 0, false); code != http.StatusOK || !resp.OK {
			t.Fatalf("expected MemberStaged allowed on epoch 2, got %d %+v", code, resp)
		}
		if code, resp := sendReport(gang.MemberFailed, 2, false); code != http.StatusOK || !resp.OK {
			t.Fatalf("expected epoch-2 MemberFailed accepted, got %d %+v", code, resp)
		}
		c.waitGangManifestFlushes(ctx)
		c.waitGangFanOut(ctx)
		local, _ = c.getGangRecord(ctx, id)
		if local.Phase != gang.PhaseAborting {
			t.Fatalf("expected Aborting after epoch-2 MemberFailed, got %s", local.Phase)
		}
	})

	t.Run("delayed_update_after_shard_delete_does_not_resurrect_overlay", func(t *testing.T) {
		var id types.UID
		for i := 0; i < 1000; i++ {
			cand := types.UID(fmt.Sprintf("shard0-wm-%d", i))
			if gang.ShardIndex(cand) == 0 {
				id = cand
				break
			}
		}
		if id == "" {
			t.Fatal("failed to find gang ID on shard 0")
		}
		shard0Name := gang.StateShardPrefix + "0"
		spec := &gang.Spec{ID: id, RootUID: id, Namespace: "default", RootKind: workload.KindJob, RootName: "wm", Size: 2}
		rec := gang.NewRecord(spec, gang.DefaultVIPCIDR, gang.ModeAuto, gang.DefaultHoldTimeout, "fp", false, now)
		raw, _ := marshalGangRecord(rec, string(id))
		cmOld := &corev1.ConfigMap{
			ObjectMeta: metav1.ObjectMeta{
				Name: shard0Name, Namespace: "hibernaut-system",
				UID: "uid-old", ResourceVersion: "10", Labels: gangStateShardLabels(),
			},
			Data: map[string]string{string(id): string(raw)},
		}
		kube := k8sfake.NewSimpleClientset(cmOld)
		inUpdate := make(chan struct{})
		releaseUpdate := make(chan struct{})
		var pauseOnce sync.Once
		kube.PrependReactor("update", "configmaps", func(action k8stesting.Action) (bool, runtime.Object, error) {
			ua := action.(k8stesting.UpdateAction)
			cm := ua.GetObject().(*corev1.ConfigMap).DeepCopy()
			if cm.Name == shard0Name && cm.UID == "uid-old" {
				pauseOnce.Do(func() {
					close(inUpdate)
					<-releaseUpdate
				})
				cm.ResourceVersion = "11"
				return true, cm, nil
			}
			return false, nil, nil
		})
		c := newTestGangController(t, kube, fake.NewSimpleDynamicClient(runtime.NewScheme()), nil, true)
		c.gang.clusterID = "uid-old"
		c.gang.recordLastShardCM(0, cmOld)

		done := make(chan error, 1)
		go func() {
			_, _, err := c.mutateGangRecord(ctx, id, func(cur *gang.Record) (*gang.Record, bool, error) {
				cur.Rev++
				return cur, true, nil
			})
			done <- err
		}()
		select {
		case <-inUpdate:
		case err := <-done:
			t.Fatalf("mutateGangRecord returned before Update: %v", err)
		case <-time.After(5 * time.Second):
			t.Fatal("timed out waiting for shard-0 Update")
		}
		// Delete uid-old and set refreshed clusterID uid-new while the old Update response is delayed.
		c.gang.handleShardInformerDelete(cmOld)
		c.gang.clusterIDMu.Lock()
		c.gang.clusterID = "uid-new"
		c.gang.clusterIDMu.Unlock()
		close(releaseUpdate)
		if err := <-done; err != nil {
			t.Fatalf("mutateGangRecord: %v", err)
		}
		c.gang.shardInfMu.RLock()
		gotLast := c.gang.lastShardCM[0]
		c.gang.shardInfMu.RUnlock()
		c.gang.clusterIDMu.Lock()
		gotCID := c.gang.clusterID
		c.gang.clusterIDMu.Unlock()
		if gotLast != nil || gotCID != "uid-new" {
			t.Fatalf("delayed Update resurrected overlay or clobbered clusterID: last=%v cid=%q", gotLast, gotCID)
		}

		// UID-less delete drops a late response captured before the delete.
		tok := c.gang.captureShardDeleteToken(0)
		c.gang.handleShardInformerDelete(cache.DeletedFinalStateUnknown{Key: "hibernaut-system/" + shard0Name})
		c.gang.clusterIDMu.Lock()
		c.gang.clusterID = "uid-new-2"
		c.gang.clusterIDMu.Unlock()
		c.gang.recordLastShardCMWithToken(0, &corev1.ConfigMap{
			ObjectMeta: metav1.ObjectMeta{Name: shard0Name, Namespace: "hibernaut-system", UID: "uid-mid", ResourceVersion: "15"},
		}, tok)
		if c.gang.lastShardCM[0] != nil || c.gang.clusterID != "uid-new-2" {
			t.Fatalf("UID-less delete failed to drop late response: last=%v cid=%q", c.gang.lastShardCM[0], c.gang.clusterID)
		}

		// Older-RV different UID (not in deleted-UID ring) cannot overwrite newer recreated UID.
		cmNew := &corev1.ConfigMap{
			ObjectMeta: metav1.ObjectMeta{Name: shard0Name, Namespace: "hibernaut-system", UID: "uid-new-2", ResourceVersion: "30"},
		}
		c.gang.recordLastShardCM(0, cmNew)
		c.gang.recordLastShardCM(0, &corev1.ConfigMap{
			ObjectMeta: metav1.ObjectMeta{Name: shard0Name, Namespace: "hibernaut-system", UID: "uid-unseen-old", ResourceVersion: "25"},
		})
		if c.gang.lastShardCM[0] == nil || c.gang.lastShardCM[0].UID != "uid-new-2" || c.gang.clusterID != "uid-new-2" {
			t.Fatalf("older-RV different UID clobbered overlay/clusterID: last=%v cid=%q", c.gang.lastShardCM[0], c.gang.clusterID)
		}
	})

	t.Run("metadata_projection_and_ray_per_pod_outside_singleflight", func(t *testing.T) {
		cidr := netip.MustParsePrefix(gang.DefaultVIPCIDR)
		gcs, srv := newCASGangGCS(t, "bkt")
		kube := k8sfake.NewSimpleClientset()
		seedShard0WithUID(t, kube, "cluster-a")
		c := newTestGangController(t, kube, fake.NewSimpleDynamicClient(runtime.NewScheme()), gcs, true)
		c.nowFn = func() time.Time { return now }

		// Variable-length WKey and late annotations are counted in projection.
		shortSpec := &gang.Spec{ID: "j1", Namespace: "ml", RootKind: workload.KindJob, RootName: "j", WKey: "ml/j", Size: 2}
		longSpec := &gang.Spec{ID: "j1", Namespace: "ml", RootKind: workload.KindJob, RootName: "j", WKey: "ml/" + strings.Repeat("w", 500), Size: 2}
		basePod := &corev1.Pod{
			ObjectMeta: metav1.ObjectMeta{
				Name: "j-0", Namespace: "ml",
				Annotations: map[string]string{"user/pad": strings.Repeat("a", gang.MaxPodMetadataBytes-gang.EstimateDirectiveBytes(2)-900)},
			},
			Spec: corev1.PodSpec{Containers: []corev1.Container{{Name: "c", Command: []string{"/bin/sh"}}}},
		}
		if err := validateProjectedGangPodMetadata(basePod, shortSpec, cidr, "", nil, 1, 0); err != nil {
			t.Fatalf("expected short WKey to fit, got %v", err)
		}
		if err := validateProjectedGangPodMetadata(basePod, longSpec, cidr, "", nil, 1, 0); err == nil {
			t.Fatal("expected 503-byte WKey to push projection over budget")
		}
		if err := validateProjectedGangPodMetadata(basePod, shortSpec, cidr, "", nil, 1, 0, map[string]string{
			annRestoreFrom: strings.Repeat("s", 600),
		}); err == nil {
			t.Fatal("expected late restore-from annotation to push projection over budget")
		}

		// Ray per-Pod check runs outside singleflight: oversized Pod alone does not claim,
		// and concurrent oversized + normal Pods do not poison each other.
		raySpec := &gang.Spec{
			ID: "ray-sf", RootUID: "ray-sf", Namespace: "ml", RootKind: workload.KindRayJob, RootName: "rj",
			WKey: "ml/rayjob/rj", Size: 2, Index: 0, SlotGroup: "head", HeadServiceName: "rj-head-new",
			Hostnames: func(i int) []string { return []string{fmt.Sprintf("rj-pod-%d", i)} },
		}
		st := makeCompleteTestGangState(c, raySpec, 2, now)
		st.PreviousHeadServiceNames = []string{strings.Repeat("old-head-a-", 10), strings.Repeat("old-head-b-", 10)}
		srv.setState(t, gcs, st)

		bigPod := &corev1.Pod{
			ObjectMeta: metav1.ObjectMeta{
				Name: "rj-big", Namespace: "ml",
				Annotations: map[string]string{"user/pad": strings.Repeat("a", gang.MaxPodMetadataBytes-gang.EstimateDirectiveBytes(2)-950)},
			},
			Spec: corev1.PodSpec{Containers: []corev1.Container{{Name: "ray", Command: []string{"/bin/bash", "-lc"}, Args: []string{"ray start --head"}}}},
		}
		smallPod := &corev1.Pod{
			ObjectMeta: metav1.ObjectMeta{Name: "rj-small", Namespace: "ml"},
			Spec:       corev1.PodSpec{Containers: []corev1.Container{{Name: "ray", Command: []string{"/bin/bash", "-lc"}, Args: []string{"ray start"}}}},
		}
		if _, _, _, _, _, err := c.hydrateGangFromBucketSingleflight(ctx, bigPod, raySpec, gang.ModeFullGang, gang.DefaultHoldTimeout, "fp-1", false); err == nil {
			t.Fatal("expected oversized Ray Pod declined before claim")
		} else {
			var dec *raySlotDeclineError
			if !errors.As(err, &dec) {
				t.Fatalf("expected *raySlotDeclineError, got %v", err)
			}
		}
		if got := srv.getState(t, gcs, raySpec.WKey); got.Claim != nil {
			t.Fatalf("expected oversized Ray Pod not to claim manifest, got %+v", got.Claim)
		}

		var (
			wg               sync.WaitGroup
			bigErr, smallErr error
			smallRec         *gang.Record
		)
		wg.Add(2)
		go func() {
			defer wg.Done()
			_, _, _, _, _, bigErr = c.hydrateGangFromBucketSingleflight(ctx, bigPod, raySpec, gang.ModeFullGang, gang.DefaultHoldTimeout, "fp-1", false)
		}()
		go func() {
			defer wg.Done()
			smallRec, _, _, _, _, smallErr = c.hydrateGangFromBucketSingleflight(ctx, smallPod, raySpec, gang.ModeFullGang, gang.DefaultHoldTimeout, "fp-1", false)
		}()
		wg.Wait()
		var dec *raySlotDeclineError
		if !errors.As(bigErr, &dec) {
			t.Fatalf("expected oversized Ray Pod declined, got %v", bigErr)
		}
		if smallErr != nil || smallRec == nil {
			t.Fatalf("expected normal Ray Pod hydrated without singleflight poisoning, rec=%v err=%v", smallRec, smallErr)
		}
	})

	t.Run("fenced_resuming_uses_cache_only_directive_repair", func(t *testing.T) {
		id := types.UID("job-fenced-res")
		job, _ := makeIndexedGangJobAndPod("default", "fr", id, 2, 0, "", "", "", "", false)
		kube := k8sfake.NewSimpleClientset(job)
		c := newTestGangController(t, kube, fake.NewSimpleDynamicClient(runtime.NewScheme()), nil, true)
		c.nowFn = func() time.Time { return now }
		spec := &gang.Spec{ID: id, RootUID: id, Namespace: "default", RootKind: workload.KindJob, RootName: "fr", Size: 2}
		rec := makeMappedSourceOpenPendingRecord(c, spec, 2, now)
		rec.CrossCluster = false
		rec.OpenFencePending = false
		if !needsDirectiveRepair(rec) {
			t.Fatal("expected unfenced PhaseResuming to need directive repair")
		}
		rec.ClaimFenced = true
		rec.Rev++
		gang.SyncDirectiveRevs(rec)
		if needsDirectiveRepair(rec) {
			t.Fatal("expected fenced PhaseResuming to skip live-GET directive repair")
		}
		podIdx := cache.NewIndexer(cache.MetaNamespaceKeyFunc, cache.Indexers{cache.NamespaceIndex: cache.MetaNamespaceIndexFunc})
		c.podLister = corelisters.NewPodLister(podIdx)
		c.podInformerSynced = func() bool { return true }
		c.informersSynced.Store(true)
		if _, _, err := c.mutateGangRecord(ctx, id, func(_ *gang.Record) (*gang.Record, bool, error) {
			return rec.Clone(), true, nil
		}); err != nil {
			t.Fatal(err)
		}
		// Absent from cache -> 0 live Pod GETs on tick.
		kube.ClearActions()
		c.runGangTickOnce(ctx)
		for _, act := range kube.Actions() {
			if act.GetResource().Resource == "pods" && act.GetVerb() == "get" {
				t.Fatalf("expected 0 live Pod GETs on fenced Resuming with empty cache, got %+v", act)
			}
		}
		// Stale cached live Pod triggers cache-only repair for both ClaimFenced and ClaimReleasePending.
		staleDir, _ := json.Marshal(gang.Directive{Gen: 2, Rev: 1, Phase: gang.PhaseResuming, Gate: gang.GateHold})
		_ = podIdx.Add(&corev1.Pod{
			ObjectMeta: metav1.ObjectMeta{
				Name: "fr-0", Namespace: "default", UID: "u-0",
				Annotations: map[string]string{gang.AnnGangDirective: string(staleDir)},
			},
			Status: corev1.PodStatus{Phase: corev1.PodRunning},
		})
		if !c.hasStaleCachedRunningDirective(rec) {
			t.Fatal("expected hasStaleCachedRunningDirective=true for fenced Resuming with stale cached Pod")
		}
		relRec := rec.Clone()
		relRec.ClaimFenced = false
		relRec.ClaimReleasePending = true
		if needsDirectiveRepair(relRec) {
			t.Fatal("expected release-pending PhaseResuming to skip live-GET directive repair")
		}
		if !c.hasStaleCachedRunningDirective(relRec) {
			t.Fatal("expected hasStaleCachedRunningDirective=true for release-pending Resuming with stale cached Pod")
		}
	})
}
