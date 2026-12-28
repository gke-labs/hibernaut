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
	"encoding/base64"
	"encoding/binary"
	"encoding/json"
	"errors"
	"fmt"
	"hash/crc32"
	"io"
	"net/http"
	"net/http/httptest"
	"net/url"
	"slices"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/go-logr/logr/funcr"
	batchv1 "k8s.io/api/batch/v1"
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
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
	"github.com/gke-labs/hibernaut/pkg/workload"
)

type casGangGCSObj struct {
	data []byte
	gen  int64
}

type casGangGCSServer struct {
	mu        sync.Mutex
	nextGen   int64
	objects   map[string]casGangGCSObj
	onGet     func(r *http.Request, name string) int
	onPost    func(r *http.Request, name string, body []byte) int
	getCount  atomic.Int32
	postCount atomic.Int32
}

func newCASGangGCS(t *testing.T, bucket string) (*gcsstore.Client, *casGangGCSServer) {
	t.Helper()
	s := &casGangGCSServer{objects: make(map[string]casGangGCSObj)}
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		path := r.URL.EscapedPath()
		if path == "" {
			path = r.URL.Path
		}
		if r.Method == http.MethodPost && strings.HasPrefix(path, "/upload/storage/v1/b/") {
			name := r.URL.Query().Get("name")
			body, err := io.ReadAll(r.Body)
			if err != nil {
				http.Error(w, err.Error(), http.StatusInternalServerError)
				return
			}
			s.postCount.Add(1)
			s.mu.Lock()
			hook := s.onPost
			s.mu.Unlock()
			if hook != nil {
				if code := hook(r, name, body); code != 0 {
					http.Error(w, "injected post fault", code)
					return
				}
			}
			s.mu.Lock()
			cur, exists := s.objects[name]
			if rawMatch := r.URL.Query().Get("ifGenerationMatch"); rawMatch != "" {
				want, pErr := strconv.ParseInt(rawMatch, 10, 64)
				var curGen int64
				if exists {
					curGen = cur.gen
				}
				if pErr != nil || want != curGen {
					s.mu.Unlock()
					http.Error(w, "precondition failed", http.StatusPreconditionFailed)
					return
				}
			}
			s.nextGen++
			gen := s.nextGen
			s.objects[name] = casGangGCSObj{data: append([]byte(nil), body...), gen: gen}
			s.mu.Unlock()
			var crcBuf [4]byte
			binary.BigEndian.PutUint32(crcBuf[:], crc32.Checksum(body, crc32.MakeTable(crc32.Castagnoli)))
			crcB64 := base64.StdEncoding.EncodeToString(crcBuf[:])
			w.Header().Set("Content-Type", "application/json")
			w.Header().Set("X-Goog-Generation", strconv.FormatInt(gen, 10))
			w.Header().Set("X-Goog-Hash", "crc32c="+crcB64)
			_ = json.NewEncoder(w).Encode(map[string]any{
				"name":       name,
				"bucket":     bucket,
				"generation": strconv.FormatInt(gen, 10),
				"size":       strconv.Itoa(len(body)),
				"crc32c":     crcB64,
			})
			return
		}
		if r.Method == http.MethodGet && strings.Contains(path, "/o/") {
			idx := strings.Index(path, "/o/")
			name, _ := url.PathUnescape(path[idx+3:])
			s.getCount.Add(1)
			s.mu.Lock()
			hook := s.onGet
			s.mu.Unlock()
			if hook != nil {
				if code := hook(r, name); code != 0 {
					http.Error(w, "injected get fault", code)
					return
				}
			}
			s.mu.Lock()
			obj, ok := s.objects[name]
			s.mu.Unlock()
			if !ok {
				http.NotFound(w, r)
				return
			}
			w.Header().Set("X-Goog-Generation", strconv.FormatInt(obj.gen, 10))
			if r.URL.Query().Get("alt") == "media" {
				w.Header().Set("Content-Type", "application/json")
				_, _ = w.Write(obj.data)
				return
			}
			w.Header().Set("Content-Type", "application/json")
			_ = json.NewEncoder(w).Encode(map[string]any{
				"name":       name,
				"bucket":     bucket,
				"generation": strconv.FormatInt(obj.gen, 10),
				"size":       strconv.Itoa(len(obj.data)),
				"updated":    time.Now().UTC().Format(time.RFC3339),
			})
			return
		}
		if r.Method == http.MethodGet && strings.HasSuffix(path, "/o") {
			w.Header().Set("Content-Type", "application/json")
			_ = json.NewEncoder(w).Encode(map[string]any{"items": []any{}})
			return
		}
		if r.Method == http.MethodDelete {
			w.WriteHeader(http.StatusNotFound)
			return
		}
		http.NotFound(w, r)
	}))
	t.Cleanup(func() {
		srv.CloseClientConnections()
		srv.Close()
	})
	return newTestGCSClientForController(t, srv.URL, bucket), s
}

func (s *casGangGCSServer) setHooks(onGet func(*http.Request, string) int, onPost func(*http.Request, string, []byte) int) {
	s.mu.Lock()
	s.onGet = onGet
	s.onPost = onPost
	s.mu.Unlock()
}

func (s *casGangGCSServer) setState(t *testing.T, gcs *gcsstore.Client, st gcsstore.GangState) {
	t.Helper()
	raw, err := json.Marshal(st)
	if err != nil {
		t.Fatalf("marshal gang state: %v", err)
	}
	name := gcs.GangStateObjectName(st.WKey)
	s.mu.Lock()
	s.nextGen++
	s.objects[name] = casGangGCSObj{data: raw, gen: s.nextGen}
	s.mu.Unlock()
}

func (s *casGangGCSServer) getState(t *testing.T, gcs *gcsstore.Client, wkey string) *gcsstore.GangState {
	t.Helper()
	name := gcs.GangStateObjectName(wkey)
	s.mu.Lock()
	obj, ok := s.objects[name]
	s.mu.Unlock()
	if !ok {
		return nil
	}
	var st gcsstore.GangState
	if err := json.Unmarshal(obj.data, &st); err != nil {
		t.Fatalf("unmarshal gang state: %v", err)
	}
	return &st
}

func makeCompleteTestGangState(c *Controller, spec *gang.Spec, gen uint64, now time.Time) gcsstore.GangState {
	members := make([]gcsstore.GangStateMember, spec.Size)
	for i := 0; i < spec.Size; i++ {
		members[i] = gcsstore.GangStateMember{
			Index:      i,
			LogicalKey: c.gangMemberLogicalKey(spec, i),
			SnapshotID: fmt.Sprintf("snap-%d", i),
			Bucket:     "bkt",
		}
	}
	return gcsstore.GangState{
		SchemaVersion:   gcsstore.GangStateSchemaVersion,
		WKey:            spec.WKey,
		Namespace:       spec.Namespace,
		RootKind:        spec.RootKind,
		RootName:        spec.RootName,
		Gen:             gen,
		Target:          42,
		Size:            spec.Size,
		VIPCIDR:         gang.DefaultVIPCIDR,
		SpecFingerprint: "fp-1",
		Members:         members,
		Complete:        true,
		UpdatedAtUnix:   now.Unix(),
	}
}

func hasWarningEvent(t *testing.T, kube *k8sfake.Clientset, ns, reason string) bool {
	t.Helper()
	evs, err := kube.CoreV1().Events(ns).List(context.Background(), metav1.ListOptions{})
	if err != nil {
		t.Fatalf("list events: %v", err)
	}
	for _, ev := range evs.Items {
		if ev.Type == corev1.EventTypeWarning && ev.Reason == reason {
			return true
		}
	}
	return false
}

func seedShardCM(t *testing.T, kube *k8sfake.Clientset, id types.UID, data map[string]string) {
	t.Helper()
	cm := &corev1.ConfigMap{
		ObjectMeta: metav1.ObjectMeta{
			Name:      gang.ShardName(id),
			Namespace: "hibernaut-system",
			Labels:    gangStateShardLabels(),
		},
		Data: data,
	}
	if _, err := kube.CoreV1().ConfigMaps("hibernaut-system").Create(context.Background(), cm, metav1.CreateOptions{}); err != nil {
		if _, uErr := kube.CoreV1().ConfigMaps("hibernaut-system").Update(context.Background(), cm, metav1.UpdateOptions{}); uErr != nil {
			t.Fatalf("seed shard %s: create=%v update=%v", cm.Name, err, uErr)
		}
	}
}

func TestGangShardCapacityGuardsAndPodMetadataBudget(t *testing.T) {
	ctx := context.Background()
	now := time.Unix(1700000000, 0)

	t.Run("admit_over_700kib_rejects_503_emits_event_and_releases_claim", func(t *testing.T) {
		gcs, srv := newCASGangGCS(t, "bkt")
		id := types.UID("cap-job-1")
		job, pod := makeIndexedGangJobAndPod("default", "cap-job", id, 2, 0, "", "cap-job-0", "", "", false)
		kube := k8sfake.NewSimpleClientset(job)
		c := newTestGangController(t, kube, fake.NewSimpleDynamicClient(runtime.NewScheme()), gcs, true)
		spec := &gang.Spec{ID: id, RootUID: id, WKey: "default/cap-job", Namespace: "default", RootKind: workload.KindJob, RootName: "cap-job", Size: 2, SurvivorHold: true}
		srv.setState(t, gcs, makeCompleteTestGangState(c, spec, 3, now))

		// Fill the shard above 700 KiB right as the claim CAS lands so mutateGangRecord rejects
		// the newly claimed seed and handleGangAdmitCapacityError releases the claim.
		var filled atomic.Bool
		srv.setHooks(nil, func(_ *http.Request, _ string, _ []byte) int {
			if filled.CompareAndSwap(false, true) {
				seedShardCM(t, kube, id, map[string]string{
					"pad": strings.Repeat("x", gang.ShardAdmitSoftLimitBytes-100),
				})
			}
			return 0
		})
		smName, _ := gangMemberIdentity(spec, 0)
		gctx := &gangAdmissionContext{
			spec:          spec,
			mode:          gang.ModeFullGang,
			holdTimeout:   gang.DefaultHoldTimeout,
			specFP:        "fp-1",
			crossCluster:  true,
			hibernautName: smName,
			logicalKey:    c.gangMemberLogicalKey(spec, 0),
		}
		err := c.gangCommitAdmit(ctx, gctx, pod, false, false)
		var capErr *gangStateCapacityError
		if !errors.As(err, &capErr) {
			t.Fatalf("expected gangStateCapacityError, got %v", err)
		}
		if reason, code := gangAdmissionErrorStatus(err); code != http.StatusServiceUnavailable || reason != metav1.StatusReasonServiceUnavailable {
			t.Fatalf("expected 503 ServiceUnavailable, got %d %s", code, reason)
		}
		if !hasWarningEvent(t, kube, "default", gang.ReasonStateCapacityExceeded) {
			t.Fatalf("expected Warning %s event", gang.ReasonStateCapacityExceeded)
		}
		got := srv.getState(t, gcs, spec.WKey)
		if got == nil || got.Claim != nil || got.LastClaimEpoch != 1 {
			t.Fatalf("expected claim released with LastClaimEpoch=1, got %+v", got)
		}
	})

	t.Run("strip_healthy_detail_at_896kib_keeps_failed", func(t *testing.T) {
		uids := findSameShardGangUIDs(2, 2, "strip")
		kube := k8sfake.NewSimpleClientset()
		c := newTestGangController(t, kube, fake.NewSimpleDynamicClient(runtime.NewScheme()), nil, true)
		specA := &gang.Spec{ID: uids[0], RootUID: uids[0], Namespace: "default", RootKind: workload.KindJob, RootName: "a", Size: 2}
		specB := &gang.Spec{ID: uids[1], RootUID: uids[1], Namespace: "default", RootKind: workload.KindJob, RootName: "b", Size: 2}
		recA := gang.NewRecord(specA, gang.DefaultVIPCIDR, gang.ModeAuto, gang.DefaultHoldTimeout, "fp", false, now)
		recA.Phase = gang.PhaseRunning
		recA.Members[0].State = gang.MemberReady
		recA.Members[0].Detail = strings.Repeat("h", 300)
		recA.Members[1].State = gang.MemberFailed
		recA.Members[1].Detail = "fatal-dump-err"
		recB := gang.NewRecord(specB, gang.DefaultVIPCIDR, gang.ModeAuto, gang.DefaultHoldTimeout, "fp", false, now)
		recB.Phase = gang.PhaseRunning
		recB.Members[0].State = gang.MemberReady
		recB.Members[0].Detail = strings.Repeat("s", 300)
		rawA, _ := marshalGangRecord(recA, string(uids[0]))
		rawB, _ := marshalGangRecord(recB, string(uids[1]))
		used := len(uids[0]) + len(rawA) + len(uids[1]) + len(rawB) + len("pad")
		padLen := gang.ShardStripDetailLimitBytes + 400 - used
		seedShardCM(t, kube, uids[0], map[string]string{
			string(uids[0]): string(rawA),
			string(uids[1]): string(rawB),
			"pad":           strings.Repeat("x", padLen),
		})

		updated, changed, err := c.mutateGangRecord(ctx, uids[0], func(cur *gang.Record) (*gang.Record, bool, error) {
			cur.LastReason = "tick"
			return cur, true, nil
		})
		if err != nil || !changed {
			t.Fatalf("mutateGangRecord: changed=%v err=%v", changed, err)
		}
		if updated.Members[0].Detail != "" {
			t.Fatalf("expected healthy member detail stripped, got len=%d", len(updated.Members[0].Detail))
		}
		if updated.Members[1].Detail != "fatal-dump-err" {
			t.Fatalf("expected failed member detail preserved, got %q", updated.Members[1].Detail)
		}
		gotB, err := c.getGangRecord(ctx, uids[1])
		if err != nil || gotB == nil || gotB.Members[0].Detail != "" {
			t.Fatalf("expected sibling healthy detail stripped, got %+v err=%v", gotB, err)
		}
	})

	t.Run("hard_980kib_growth_guard_allows_abort_delete_and_1mib_strip", func(t *testing.T) {
		id := types.UID("hard-guard-1")
		kube := k8sfake.NewSimpleClientset()
		c := newTestGangController(t, kube, fake.NewSimpleDynamicClient(runtime.NewScheme()), nil, true)
		spec := &gang.Spec{ID: id, RootUID: id, Namespace: "default", RootKind: workload.KindJob, RootName: "hg", Size: 2}
		rec := gang.NewRecord(spec, gang.DefaultVIPCIDR, gang.ModeAuto, gang.DefaultHoldTimeout, "fp", false, now)
		rec.Phase = gang.PhaseRunning
		rec.Members[0].State = gang.MemberFailed
		rec.Members[0].Detail = strings.Repeat("f", 400)
		rec.StaleIPs = []string{"10.0.0.1", "10.0.0.2", "10.0.0.3"}
		raw, _ := marshalGangRecord(rec, string(id))
		used := len(id) + len(raw) + len("pad")
		seedShardCM(t, kube, id, map[string]string{
			string(id): string(raw),
			"pad":      strings.Repeat("x", gang.ShardHardGrowthLimitBytes+100-used),
		})

		_, _, err := c.mutateGangRecord(ctx, id, func(cur *gang.Record) (*gang.Record, bool, error) {
			cur.LastReason = strings.Repeat("g", 200)
			return cur, true, nil
		})
		var capErr *gangStateCapacityError
		if !errors.As(err, &capErr) {
			t.Fatalf("expected non-abort growth > 980 KiB rejected, got %v", err)
		}

		aborted, changed, err := c.mutateGangRecord(ctx, id, func(cur *gang.Record) (*gang.Record, bool, error) {
			cur.Phase = gang.PhaseAborting
			cur.LastReason = strings.Repeat("a", 200)
			return cur, true, nil
		})
		if err != nil || !changed || aborted.Phase != gang.PhaseAborting {
			t.Fatalf("expected abort > 980 KiB allowed, got changed=%v err=%v", changed, err)
		}
		if aborted.Members[0].Detail == "" {
			t.Fatal("expected failed detail kept below 1 MiB")
		}

		// Push above 1 MiB to verify last-resort abort stripping of failed details and StaleIPs.
		raw2, _ := marshalGangRecord(aborted, string(id))
		used2 := len(id) + len(raw2) + len("pad")
		seedShardCM(t, kube, id, map[string]string{
			string(id): string(raw2),
			"pad":      strings.Repeat("x", gangShardMaxConfigMapBytes+50-used2),
		})
		stripped, changed, err := c.mutateGangRecord(ctx, id, func(cur *gang.Record) (*gang.Record, bool, error) {
			cur.Phase = gang.PhaseAborting
			cur.Rev++
			return cur, true, nil
		})
		if err != nil || !changed {
			t.Fatalf("expected abort > 1 MiB to succeed, got changed=%v err=%v", changed, err)
		}
		if stripped.Members[0].Detail != "" || len(stripped.StaleIPs) != 0 {
			t.Fatalf("expected last-resort strip of failed detail and StaleIPs, got detail=%d stale=%v", len(stripped.Members[0].Detail), stripped.StaleIPs)
		}

		_, deleted, err := c.mutateGangRecord(ctx, id, func(*gang.Record) (*gang.Record, bool, error) {
			return nil, true, nil
		})
		if err != nil || !deleted {
			t.Fatalf("expected delete > 980 KiB allowed, got deleted=%v err=%v", deleted, err)
		}
	})

	t.Run("pod_metadata_over_240kib_declined", func(t *testing.T) {
		id := types.UID("meta-big")
		job, pod := makeIndexedGangJobAndPod("default", "meta-job", id, 2, 0, "", "meta-job-0", "", "", false)
		pod.Annotations["example.com/huge"] = strings.Repeat("z", gang.MaxPodMetadataBytes)
		kube := k8sfake.NewSimpleClientset(job)
		c := newTestGangController(t, kube, fake.NewSimpleDynamicClient(runtime.NewScheme()), nil, true)
		gctx, decline, _, err := c.gangValidateOptInDetailed(ctx, pod, captureGangRawPodShape(pod), true)
		if err != nil {
			t.Fatalf("unexpected error: %v", err)
		}
		if gctx != nil || decline == nil {
			t.Fatalf("expected decline for > 240 KiB metadata, got gctx=%v decline=%v", gctx != nil, decline)
		}
	})
}

func TestGangGroupCommitAndHydrationOutsideShardLock(t *testing.T) {
	ctx := context.Background()
	now := time.Unix(1700000000, 0)

	t.Run("group_commit_batches_concurrent_mutations", func(t *testing.T) {
		const size = 32
		id := types.UID("batch-gang")
		kube := k8sfake.NewSimpleClientset()
		c := newTestGangController(t, kube, fake.NewSimpleDynamicClient(runtime.NewScheme()), nil, true)
		spec := &gang.Spec{ID: id, RootUID: id, Namespace: "default", RootKind: workload.KindJob, RootName: "bg", Size: size}
		rec := gang.NewRecord(spec, gang.DefaultVIPCIDR, gang.ModeAuto, gang.DefaultHoldTimeout, "fp", false, now)
		raw, _ := marshalGangRecord(rec, string(id))
		seedShardCM(t, kube, id, map[string]string{string(id): string(raw)})

		var updates atomic.Int32
		kube.PrependReactor("update", "configmaps", func(k8stesting.Action) (bool, runtime.Object, error) {
			updates.Add(1)
			return false, nil, nil
		})

		start := make(chan struct{})
		var wg sync.WaitGroup
		for i := 0; i < size; i++ {
			wg.Add(1)
			go func(idx int) {
				defer wg.Done()
				<-start
				_, changed, err := c.mutateGangRecord(ctx, id, func(cur *gang.Record) (*gang.Record, bool, error) {
					cur.Members[idx].PodUID = fmt.Sprintf("u-%d", idx)
					cur.Rev++
					return cur, true, nil
				})
				if err != nil || !changed {
					t.Errorf("member %d mutate: changed=%v err=%v", idx, changed, err)
				}
			}(i)
		}
		close(start)
		wg.Wait()

		if got := updates.Load(); got == 0 || got > 4 {
			t.Fatalf("expected 32 mutations batched into 1..4 shard updates, got %d", got)
		}
		final, err := c.getGangRecord(ctx, id)
		if err != nil || final == nil {
			t.Fatalf("getGangRecord: %v", err)
		}
		for i := 0; i < size; i++ {
			if final.Members[i].PodUID != fmt.Sprintf("u-%d", i) {
				t.Fatalf("member %d missing update: %q", i, final.Members[i].PodUID)
			}
		}
	})

	t.Run("stalled_hydration_deduped_and_does_not_block_sibling_in_same_shard", func(t *testing.T) {
		uids := findSameShardGangUIDs(4, 2, "hyd")
		gcs, srv := newCASGangGCS(t, "bkt")
		jobA, podA0 := makeIndexedGangJobAndPod("default", "ja", uids[0], 2, 0, "", "ja-0", "", "", false)
		_, podA1 := makeIndexedGangJobAndPod("default", "ja", uids[0], 2, 1, "", "ja-1", "", "", false)
		kube := k8sfake.NewSimpleClientset(jobA)
		c := newTestGangController(t, kube, fake.NewSimpleDynamicClient(runtime.NewScheme()), gcs, true)

		specA0 := &gang.Spec{ID: uids[0], RootUID: uids[0], WKey: "default/ja", Namespace: "default", RootKind: workload.KindJob, RootName: "ja", Size: 2, Index: 0, SurvivorHold: true}
		specA1 := *specA0
		specA1.Index = 1
		srv.setState(t, gcs, makeCompleteTestGangState(c, specA0, 2, now))

		entered := make(chan struct{})
		release := make(chan struct{})
		var enterOnce sync.Once
		srv.setHooks(func(*http.Request, string) int {
			enterOnce.Do(func() { close(entered) })
			<-release
			return 0
		}, nil)

		makeGCtx := func(sp *gang.Spec) *gangAdmissionContext {
			smName, _ := gangMemberIdentity(sp, sp.Index)
			return &gangAdmissionContext{
				spec:          sp,
				mode:          gang.ModeFullGang,
				holdTimeout:   gang.DefaultHoldTimeout,
				specFP:        "fp-1",
				crossCluster:  true,
				hibernautName: smName,
				logicalKey:    c.gangMemberLogicalKey(sp, sp.Index),
			}
		}

		errCh := make(chan error, 2)
		go func() { errCh <- c.gangCommitAdmit(ctx, makeGCtx(specA0), podA0, false, false) }()
		select {
		case <-entered:
		case <-time.After(2 * time.Second):
			t.Fatal("timed out waiting for hydration to enter GCS")
		}
		go func() { errCh <- c.gangCommitAdmit(ctx, makeGCtx(&specA1), podA1, false, false) }()
		time.Sleep(20 * time.Millisecond)

		// Sibling gang B on the exact same shard must commit while gang A hydration is stalled.
		sibCtx, sibCancel := context.WithTimeout(ctx, time.Second)
		defer sibCancel()
		specB := &gang.Spec{ID: uids[1], RootUID: uids[1], Namespace: "default", RootKind: workload.KindJob, RootName: "jb", Size: 2}
		if _, changed, err := c.mutateGangRecord(sibCtx, uids[1], func(*gang.Record) (*gang.Record, bool, error) {
			return gang.NewRecord(specB, gang.DefaultVIPCIDR, gang.ModeAuto, gang.DefaultHoldTimeout, "fp-b", false, now), true, nil
		}); err != nil || !changed {
			close(release)
			t.Fatalf("sibling mutation blocked or failed during stalled hydration: changed=%v err=%v", changed, err)
		}

		close(release)
		for i := 0; i < 2; i++ {
			select {
			case err := <-errCh:
				if err != nil {
					t.Fatalf("gangCommitAdmit failed: %v", err)
				}
			case <-time.After(3 * time.Second):
				t.Fatal("timed out waiting for gangCommitAdmit")
			}
		}
		if got := srv.postCount.Load(); got != 1 {
			t.Fatalf("expected singleflight to deduplicate claim CAS to 1 POST, got %d", got)
		}
	})
}

func TestGangFanOutPoolBoundsPriorityAndCoalescing(t *testing.T) {
	t.Run("bounds_64_global_and_32_per_gang", func(t *testing.T) {
		var (
			mu         sync.Mutex
			curGlobal  int
			maxGlobal  int
			curPerGang = make(map[string]int)
			maxPerGang = make(map[string]int)
		)
		pool := &gangFanOutPool{
			execFn: func(task *gangFanOutTask) {
				mu.Lock()
				curGlobal++
				maxGlobal = max(maxGlobal, curGlobal)
				curPerGang[task.gangID]++
				maxPerGang[task.gangID] = max(maxPerGang[task.gangID], curPerGang[task.gangID])
				mu.Unlock()
				time.Sleep(15 * time.Millisecond)
				mu.Lock()
				curGlobal--
				curPerGang[task.gangID]--
				mu.Unlock()
			},
		}
		var tasks []*gangFanOutTask
		for g := 0; g < 3; g++ {
			gid := fmt.Sprintf("g-%d", g)
			for i := 0; i < 40; i++ {
				pn := fmt.Sprintf("p-%d", i)
				tasks = append(tasks, &gangFanOutTask{
					key:    gangFanOutKey{gangID: gid, ns: "ml", podName: pn, podUID: gid + "-" + pn},
					gangID: gid, ns: "ml", podName: pn, podUID: gid + "-" + pn, gen: 1, rev: 1,
				})
			}
		}
		pool.enqueueBatch(nil, tasks)
		ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		pool.wait(ctx)
		if maxGlobal > gangFanOutGlobalWorkers || maxGlobal <= gangFanOutPerGangWorkers {
			t.Fatalf("maxGlobal = %d, want in (%d, %d]", maxGlobal, gangFanOutPerGangWorkers, gangFanOutGlobalWorkers)
		}
		for gid, m := range maxPerGang {
			if m > gangFanOutPerGangWorkers {
				t.Fatalf("gang %s maxPerGang = %d > %d", gid, m, gangFanOutPerGangWorkers)
			}
		}
	})

	t.Run("priority_and_coalescing_latest_version", func(t *testing.T) {
		started := make(chan struct{})
		release := make(chan struct{})
		var (
			mu    sync.Mutex
			order []string
		)
		pool := &gangFanOutPool{
			maxGlobal:  1,
			maxPerGang: 1,
			execFn: func(task *gangFanOutTask) {
				mu.Lock()
				order = append(order, fmt.Sprintf("%s@%d", task.podName, task.rev))
				mu.Unlock()
				if task.podName == "blocker" {
					close(started)
					<-release
				}
			},
		}
		mk := func(gid, pod string, rev uint64, prio bool) *gangFanOutTask {
			return &gangFanOutTask{
				key:    gangFanOutKey{gangID: gid, ns: "ml", podName: pod, podUID: "u-" + pod},
				gangID: gid, ns: "ml", podName: pod, podUID: "u-" + pod, gen: 2, rev: rev, priority: prio,
			}
		}
		pool.enqueueBatch(nil, []*gangFanOutTask{mk("g0", "blocker", 1, false)})
		<-started
		pool.enqueueBatch(nil, []*gangFanOutTask{
			mk("g1", "low", 1, false),
			mk("g1", "low", 5, false),
			mk("g1", "low", 3, false),
			mk("g2", "high", 2, true),
			mk("g2", "high", 4, true),
		})
		close(release)
		ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
		defer cancel()
		pool.wait(ctx)
		want := []string{"blocker@1", "high@4", "low@5"}
		if !slices.Equal(order, want) {
			t.Fatalf("execution order = %v, want %v", order, want)
		}
	})
}

func TestGangStandbyOverdueTickAndDetachedManifestFlush(t *testing.T) {
	ctx := context.Background()

	t.Run("standby_acts_only_at_3s_overdue_with_zero_lists", func(t *testing.T) {
		now := time.Unix(1700000100, 0)
		id := types.UID("sb-1")
		job, _ := makeIndexedGangJobAndPod("default", "sb", id, 2, 0, "", "", "", "", false)
		kube := k8sfake.NewSimpleClientset(job)
		dyn := fake.NewSimpleDynamicClient(runtime.NewScheme())
		c := newTestGangController(t, kube, dyn, nil, true)
		c.nowFn = func() time.Time { return now }
		c.leaderElectionEnabled.Store(true)
		c.isLeader.Store(false)

		spec := &gang.Spec{ID: id, RootUID: id, Namespace: "default", RootKind: workload.KindJob, RootName: "sb", Size: 2, SurvivorHold: true}
		rec := gang.NewRecord(spec, gang.DefaultVIPCIDR, gang.ModeAuto, gang.DefaultHoldTimeout, "fp", false, now.Add(-10*time.Second))
		rec.Gen = 2
		rec.Phase = gang.PhaseQuiescing
		rec.AlignDeadlineUnix = now.Unix() - 2
		raw, _ := marshalGangRecord(rec, string(id))
		seedShardCM(t, kube, id, map[string]string{string(id): string(raw)})

		var listCount atomic.Int32
		kube.PrependReactor("list", "*", func(k8stesting.Action) (bool, runtime.Object, error) {
			listCount.Add(1)
			return false, nil, nil
		})
		dyn.PrependReactor("list", "*", func(k8stesting.Action) (bool, runtime.Object, error) {
			listCount.Add(1)
			return false, nil, nil
		})

		c.runGangTickOnce(ctx)
		got, _ := c.getGangRecord(ctx, id)
		if got.Phase != gang.PhaseQuiescing {
			t.Fatalf("expected standby to ignore 2s overdue deadline, got phase %s", got.Phase)
		}

		now = now.Add(time.Second)
		c.runGangTickOnce(ctx)
		got, _ = c.getGangRecord(ctx, id)
		if got.Phase == gang.PhaseQuiescing {
			t.Fatalf("expected standby to act on 3s overdue deadline, still Quiescing")
		}
		if listCount.Load() != 0 {
			t.Fatalf("expected 0 live LISTs on standby tick, got %d", listCount.Load())
		}

		// HA directive repair grace avoids colliding with a peer's in-flight fan-out.
		fresh := &gang.Record{Phase: gang.PhaseResuming, UpdatedAtUnix: now.Unix() - 1}
		if c.isDirectiveRepairDue(fresh, now) {
			t.Fatal("expected HA directive repair deferred at 1s age")
		}
		fresh.UpdatedAtUnix = now.Unix() - 2
		if !c.isDirectiveRepairDue(fresh, now) {
			t.Fatal("expected HA directive repair due at 2s age")
		}
		c.leaderElectionEnabled.Store(false)
		fresh.UpdatedAtUnix = now.Unix()
		if !c.isDirectiveRepairDue(fresh, now) {
			t.Fatal("expected single-replica directive repair immediately due")
		}
	})

	t.Run("detached_manifest_flush_survives_tick_cancel", func(t *testing.T) {
		now := time.Unix(1700000200, 0)
		id := types.UID("flush-1")
		gcs, srv := newCASGangGCS(t, "bkt")
		job, _ := makeIndexedGangJobAndPod("default", "fl", id, 2, 0, "", "", "", "", false)
		kube := k8sfake.NewSimpleClientset(job)
		c := newTestGangController(t, kube, fake.NewSimpleDynamicClient(runtime.NewScheme()), gcs, true)
		c.nowFn = func() time.Time { return now }

		spec := &gang.Spec{ID: id, RootUID: id, WKey: "default/fl", Namespace: "default", RootKind: workload.KindJob, RootName: "fl", Size: 2}
		rec := gang.NewRecord(spec, gang.DefaultVIPCIDR, gang.ModeFullGang, gang.DefaultHoldTimeout, "fp", true, now)
		rec.Gen = 2
		rec.Phase = gang.PhaseSuspended
		rec.ManifestWritten = true
		rec.ManifestDirty = true
		rec.ManifestGen = 2
		for i := 0; i < 2; i++ {
			rec.Members[i].State = gang.MemberCommitted
			rec.Members[i].SnapshotID = fmt.Sprintf("s-%d", i)
			rec.Members[i].SnapshotGen = 2
			rec.Members[i].LogicalKey = c.gangMemberLogicalKey(spec, i)
		}
		raw, _ := marshalGangRecord(rec, string(id))
		seedShardCM(t, kube, id, map[string]string{string(id): string(raw)})

		entered := make(chan struct{})
		release := make(chan struct{})
		srv.setHooks(nil, func(*http.Request, string, []byte) int {
			close(entered)
			<-release
			return 0
		})

		tickCtx, cancelTick := context.WithTimeout(ctx, 2*time.Second)
		c.runGangTickSweep(tickCtx)
		select {
		case <-entered:
		case <-time.After(2 * time.Second):
			cancelTick()
			close(release)
			t.Fatal("timed out waiting for detached manifest flush to start")
		}
		cancelTick()
		time.Sleep(20 * time.Millisecond)
		close(release)

		waitCtx, cancelWait := context.WithTimeout(ctx, 3*time.Second)
		defer cancelWait()
		c.waitGangManifestFlushes(waitCtx)

		got, err := c.getGangRecord(ctx, id)
		if err != nil || got == nil || got.ManifestDirty {
			t.Fatalf("expected detached flush to clear ManifestDirty after tickCtx cancel, got %+v err=%v", got, err)
		}
		if st := srv.getState(t, gcs, spec.WKey); st == nil || !st.Complete {
			t.Fatalf("expected complete manifest written to GCS, got %+v", st)
		}
	})
}

func TestGangOrderedRestoreGoEscapeValve(t *testing.T) {
	ctx := context.Background()
	now := time.Unix(1700000500, 0)
	id := types.UID("ord-1")
	job, _ := makeIndexedGangJobAndPod("default", "ord", id, 3, 0, "", "", "", "", false)
	mkPod := func(idx int) *corev1.Pod {
		return &corev1.Pod{
			ObjectMeta: metav1.ObjectMeta{
				Name:      fmt.Sprintf("ord-%d", idx),
				Namespace: "default",
				UID:       types.UID(fmt.Sprintf("u-%d", idx)),
				Annotations: map[string]string{
					gang.AnnGangID:    string(id),
					gang.AnnGangIndex: strconv.Itoa(idx),
				},
			},
			Status: corev1.PodStatus{Phase: corev1.PodRunning},
		}
	}
	p0, p1, p2 := mkPod(0), mkPod(1), mkPod(2)
	kube := k8sfake.NewSimpleClientset(job, p0, p1)
	c := newTestGangController(t, kube, fake.NewSimpleDynamicClient(runtime.NewScheme()), nil, true)
	c.nowFn = func() time.Time { return now }
	podIdx := cache.NewIndexer(cache.MetaNamespaceKeyFunc, cache.Indexers{cache.NamespaceIndex: cache.MetaNamespaceIndexFunc})
	_ = podIdx.Add(p0)
	_ = podIdx.Add(p1)
	c.podLister = corelisters.NewPodLister(podIdx)
	c.podInformerSynced = func() bool { return true }
	c.informersSynced.Store(true)

	spec := &gang.Spec{ID: id, RootUID: id, Namespace: "default", RootKind: workload.KindJob, RootName: "ord", Size: 3}
	rec := gang.NewRecord(spec, gang.DefaultVIPCIDR, gang.ModeFullGang, gang.DefaultHoldTimeout, "fp", false, now.Add(-2*time.Minute))
	rec.Gen = 2
	rec.Phase = gang.PhaseSuspended
	for i := 0; i < 3; i++ {
		rec.Members[i].Victim = true
		rec.Members[i].State = gang.MemberCommitted
		rec.Members[i].SnapshotID = fmt.Sprintf("s-%d", i)
		rec.Members[i].SnapshotGen = 2
	}
	rec.Members[0].PodName, rec.Members[0].PodUID = "ord-0", "u-0"
	rec.Members[0].State = gang.MemberStaged
	rec.Members[0].StagedAtUnix = now.Unix() - 60
	rec.Members[1].PodName, rec.Members[1].PodUID = "ord-1", "u-1"

	// Original committed victim Pod (matching m.PodUID while still Committed) is ignored.
	if !c.shouldTriggerOrderedRestoreGo(rec, now) {
		t.Fatal("expected escape valve true when member 1 only has its original committed victim Pod")
	}
	// Existing unstaged replacement Pod (distinct UID from original victim) blocks escape.
	rec.Members[1].PodUID = "old-u-1"
	if c.shouldTriggerOrderedRestoreGo(rec, now) {
		t.Fatal("expected escape valve false while existing member 1 is unstaged")
	}
	// Member 1 staged for 59s.
	rec.Members[1].PodUID = "u-1"
	rec.Members[1].State = gang.MemberStaged
	rec.Members[1].StagedAtUnix = now.Unix() - 59
	if c.shouldTriggerOrderedRestoreGo(rec, now) {
		t.Fatal("expected escape valve false at 59s")
	}
	// Member 1 staged for 60s, member 2 has no Pod yet.
	rec.Members[1].StagedAtUnix = now.Unix() - 60
	if !c.shouldTriggerOrderedRestoreGo(rec, now) {
		t.Fatal("expected escape valve true at 60s with member 2 missing")
	}
	// When all 3 Pods exist, escape valve does not fire.
	_ = podIdx.Add(p2)
	rec.Members[2].PodName, rec.Members[2].PodUID = "ord-2", "u-2"
	rec.Members[2].State = gang.MemberStaged
	rec.Members[2].StagedAtUnix = now.Unix() - 60
	if c.shouldTriggerOrderedRestoreGo(rec, now) {
		t.Fatal("expected escape valve false when all member Pods exist")
	}
	_ = podIdx.Delete(p2)
	rec.Members[2].State = gang.MemberCommitted
	rec.Members[2].StagedAtUnix = 0

	raw, _ := marshalGangRecord(rec, string(id))
	seedShardCM(t, kube, id, map[string]string{string(id): string(raw)})
	c.runGangTickOnce(ctx)
	got, err := c.getGangRecord(ctx, id)
	if err != nil || got == nil || !got.RestoreGo {
		t.Fatalf("expected runGangTickOnce to set RestoreGo, got %+v err=%v", got, err)
	}
}

func TestGangValidateAndAdvanceSuspendedRoster(t *testing.T) {
	ctx := context.Background()
	now := time.Unix(1700000600, 0)
	id := types.UID("roster-1")
	p0 := &corev1.Pod{ObjectMeta: metav1.ObjectMeta{Name: "r-0", Namespace: "default", UID: "u-0"}, Status: corev1.PodStatus{Phase: corev1.PodRunning, PodIP: "10.0.0.1"}}
	p1 := &corev1.Pod{ObjectMeta: metav1.ObjectMeta{Name: "r-1", Namespace: "default", UID: "u-1"}, Status: corev1.PodStatus{Phase: corev1.PodRunning, PodIP: "10.0.0.2"}}
	kube := k8sfake.NewSimpleClientset(p0, p1)
	c := newTestGangController(t, kube, fake.NewSimpleDynamicClient(runtime.NewScheme()), nil, true)
	c.nowFn = func() time.Time { return now }

	spec := &gang.Spec{ID: id, RootUID: id, Namespace: "default", RootKind: workload.KindJob, RootName: "r", Size: 2}
	rec := gang.NewRecord(spec, gang.DefaultVIPCIDR, gang.ModeFullGang, gang.DefaultHoldTimeout, "fp", false, now)
	rec.Gen = 2
	rec.Rev = 10
	rec.Phase = gang.PhaseSuspended
	rec.CutMode = gang.ModeFullGang
	for i := 0; i < 2; i++ {
		rec.Members[i].Victim = true
		rec.Members[i].State = gang.MemberRestored
		rec.Members[i].PodName = fmt.Sprintf("r-%d", i)
		rec.Members[i].PodUID = fmt.Sprintf("u-%d", i)
		rec.Members[i].PodIP = fmt.Sprintf("10.0.0.%d", i+1)
		rec.Members[i].SnapshotID = fmt.Sprintf("s-%d", i)
		rec.Members[i].SnapshotGen = 2
	}
	raw, _ := marshalGangRecord(rec, string(id))
	seedShardCM(t, kube, id, map[string]string{string(id): string(raw)})

	// Stale revision must not advance.
	stale := rec.Clone()
	stale.Rev = 9
	got, fanOut, err := c.validateAndAdvanceSuspendedRoster(ctx, stale, "test")
	if err != nil || fanOut || got.Phase != gang.PhaseSuspended {
		t.Fatalf("expected stale rev fenced, got phase=%s fanOut=%v err=%v", got.Phase, fanOut, err)
	}

	// Dead member 1 is reclaimed instead of advancing.
	if err := kube.CoreV1().Pods("default").Delete(ctx, "r-1", metav1.DeleteOptions{}); err != nil {
		t.Fatal(err)
	}
	got, fanOut, err = c.validateAndAdvanceSuspendedRoster(ctx, rec, "test")
	if err != nil || fanOut || got.Phase != gang.PhaseSuspended || got.Members[1].State != gang.MemberCommitted {
		t.Fatalf("expected dead member 1 reclaimed, got phase=%s m1=%s fanOut=%v err=%v", got.Phase, got.Members[1].State, fanOut, err)
	}

	// Restore member 1 and verify matching (Gen, Rev) advances to Resuming (map).
	if _, err := kube.CoreV1().Pods("default").Create(ctx, p1, metav1.CreateOptions{}); err != nil {
		t.Fatal(err)
	}
	seedShardCM(t, kube, id, map[string]string{string(id): string(raw)})
	got, fanOut, err = c.validateAndAdvanceSuspendedRoster(ctx, rec, "test")
	if err != nil || !fanOut || got.Phase != gang.PhaseResuming || got.ResumeMapRev == 0 {
		t.Fatalf("expected advance to Resuming map, got phase=%s mapRev=%d fanOut=%v err=%v", got.Phase, got.ResumeMapRev, fanOut, err)
	}
}

func TestGangCrossClusterClaimCASAndManifestDirtyFence(t *testing.T) {
	ctx := context.Background()
	now := time.Unix(1700000000, 0)
	spec := &gang.Spec{
		ID: "job-cc", RootUID: "root-cc", WKey: "default/cc", Namespace: "default",
		RootKind: workload.KindJob, RootName: "cc", Size: 2, SurvivorHold: true,
		HeadServiceName: "head-dst",
	}
	assert503 := func(t *testing.T, rec *gang.Record, err error) {
		t.Helper()
		var retryErr *gangRetryableAdmissionError
		if rec != nil || !errors.As(err, &retryErr) {
			t.Fatalf("expected retryable 503 error and nil rec, got rec=%+v err=%v", rec, err)
		}
		if _, code := gangAdmissionErrorStatus(err); code != http.StatusServiceUnavailable {
			t.Fatalf("expected HTTP 503, got %d", code)
		}
	}

	t.Run("selection_digest_mismatch_returns_503", func(t *testing.T) {
		gcs, srv := newCASGangGCS(t, "bkt")
		c := newTestGangController(t, k8sfake.NewSimpleClientset(), fake.NewSimpleDynamicClient(runtime.NewScheme()), gcs, true)
		base := makeCompleteTestGangState(c, spec, 3, now)
		srv.setState(t, gcs, base)
		var once sync.Once
		srv.setHooks(nil, func(*http.Request, string, []byte) int {
			once.Do(func() {
				mut := base
				mut.Members = append([]gcsstore.GangStateMember(nil), base.Members...)
				mut.Members[1].SnapshotID = "snap-1-changed"
				srv.setState(t, gcs, mut)
			})
			return 0
		})
		rec, _, _, _, _, err := c.hydrateGangFromBucket(ctx, nil, spec, gang.ModeFullGang, gang.DefaultHoldTimeout, "fp-1", false)
		assert503(t, rec, err)
	})

	t.Run("stale_read_tombstoned_returns_503", func(t *testing.T) {
		gcs, srv := newCASGangGCS(t, "bkt")
		c := newTestGangController(t, k8sfake.NewSimpleClientset(), fake.NewSimpleDynamicClient(runtime.NewScheme()), gcs, true)
		base := makeCompleteTestGangState(c, spec, 3, now)
		srv.setState(t, gcs, base)
		var once sync.Once
		srv.setHooks(nil, func(*http.Request, string, []byte) int {
			once.Do(func() {
				mut := base
				mut.Tombstone = true
				srv.setState(t, gcs, mut)
			})
			return 0
		})
		rec, _, _, _, _, err := c.hydrateGangFromBucket(ctx, nil, spec, gang.ModeFullGang, gang.DefaultHoldTimeout, "fp-1", false)
		assert503(t, rec, err)
	})

	t.Run("foreign_live_claim_gcs_error_and_cluster_id_error_return_503", func(t *testing.T) {
		gcs, srv := newCASGangGCS(t, "bkt")
		kube := k8sfake.NewSimpleClientset()
		c := newTestGangController(t, kube, fake.NewSimpleDynamicClient(runtime.NewScheme()), gcs, true)
		base := makeCompleteTestGangState(c, spec, 3, now)
		base.Claim = &gcsstore.GangStateClaim{
			ClusterID: "cluster-b", RootUID: "root-b", Epoch: 1, Gen: 3,
			State: gcsstore.GangClaimStateClaimed, ClaimExpiresUnix: now.Add(10 * time.Minute).Unix(),
		}
		srv.setState(t, gcs, base)
		rec, _, _, _, _, err := c.hydrateGangFromBucket(ctx, nil, spec, gang.ModeFullGang, gang.DefaultHoldTimeout, "fp-1", false)
		assert503(t, rec, err)

		srv.setHooks(func(*http.Request, string) int { return http.StatusInternalServerError }, nil)
		rec, _, _, _, _, err = c.hydrateGangFromBucket(ctx, nil, spec, gang.ModeFullGang, gang.DefaultHoldTimeout, "fp-1", false)
		assert503(t, rec, err)

		srv.setHooks(nil, nil)
		base.Claim = nil
		srv.setState(t, gcs, base)
		c.gang.clusterID = ""
		kube.PrependReactor("get", "configmaps", func(k8stesting.Action) (bool, runtime.Object, error) {
			return true, nil, errors.New("shard-0 unavailable")
		})
		rec, _, _, _, _, err = c.hydrateGangFromBucket(ctx, nil, spec, gang.ModeFullGang, gang.DefaultHoldTimeout, "fp-1", false)
		assert503(t, rec, err)
	})

	t.Run("binds_claim_monotonic_epoch_and_seeds_from_cas_winner", func(t *testing.T) {
		gcs, srv := newCASGangGCS(t, "bkt")
		c := newTestGangController(t, k8sfake.NewSimpleClientset(), fake.NewSimpleDynamicClient(runtime.NewScheme()), gcs, true)
		base := makeCompleteTestGangState(c, spec, 3, now)
		base.LastClaimEpoch = 4
		base.HeadServiceName = "head-old"
		srv.setState(t, gcs, base)

		// Update non-selection metadata before the first CAS write so the retry wins on "head-won".
		var once sync.Once
		srv.setHooks(nil, func(*http.Request, string, []byte) int {
			once.Do(func() {
				mut := base
				mut.HeadServiceName = "head-won"
				mut.LastClaimEpoch = 6
				srv.setState(t, gcs, mut)
			})
			return 0
		})
		rec, _, _, _, _, err := c.hydrateGangFromBucket(ctx, nil, spec, gang.ModeFullGang, gang.DefaultHoldTimeout, "fp-1", false)
		if err != nil || rec == nil {
			t.Fatalf("hydrateGangFromBucket: rec=%v err=%v", rec, err)
		}
		if rec.ClaimClusterID != "cluster-a" || rec.ClaimRootUID != "root-cc" || rec.ClaimEpoch != 7 || rec.ClaimGen != 3 {
			t.Fatalf("unexpected claim binding: cluster=%s root=%s epoch=%d gen=%d", rec.ClaimClusterID, rec.ClaimRootUID, rec.ClaimEpoch, rec.ClaimGen)
		}
		if !slices.Contains(rec.PreviousHeadServiceNames, "head-won") || slices.Contains(rec.PreviousHeadServiceNames, "head-old") {
			t.Fatalf("expected record seeded from CAS winner head-won, got %v", rec.PreviousHeadServiceNames)
		}
		got := srv.getState(t, gcs, spec.WKey)
		if got.LastClaimEpoch != 7 || got.Claim == nil || got.Claim.State != gcsstore.GangClaimStateClaimed || got.Claim.SelectionDigest == "" {
			t.Fatalf("unexpected persisted claim: %+v", got)
		}
	})

	t.Run("manifest_dirty_cleared_only_when_rev_matches", func(t *testing.T) {
		gcs, srv := newCASGangGCS(t, "bkt")
		kube := k8sfake.NewSimpleClientset()
		c := newTestGangController(t, kube, fake.NewSimpleDynamicClient(runtime.NewScheme()), gcs, true)
		rec := gang.NewRecord(spec, gang.DefaultVIPCIDR, gang.ModeFullGang, gang.DefaultHoldTimeout, "fp-1", true, now)
		rec.Gen = 3
		rec.Rev = 5
		rec.Phase = gang.PhaseSuspended
		rec.ManifestWritten = true
		rec.ManifestDirty = true
		rec.ManifestGen = 3
		for i := 0; i < 2; i++ {
			rec.Members[i].State = gang.MemberCommitted
			rec.Members[i].SnapshotID = fmt.Sprintf("snap-%d", i)
			rec.Members[i].SnapshotGen = 3
			rec.Members[i].LogicalKey = c.gangMemberLogicalKey(spec, i)
		}
		raw, _ := marshalGangRecord(rec, string(spec.ID))
		seedShardCM(t, kube, spec.ID, map[string]string{string(spec.ID): string(raw)})

		srv.setHooks(nil, func(*http.Request, string, []byte) int {
			_, _, _ = c.mutateGangRecord(ctx, spec.ID, func(cur *gang.Record) (*gang.Record, bool, error) {
				cur.Rev++
				return cur, true, nil
			})
			return 0
		})
		if err := c.syncGangManifest(ctx, rec); err != nil {
			t.Fatalf("syncGangManifest: %v", err)
		}
		after, _ := c.getGangRecord(ctx, spec.ID)
		if !after.ManifestDirty || after.Rev != 6 {
			t.Fatalf("expected ManifestDirty retained after concurrent Rev bump, got dirty=%v rev=%d", after.ManifestDirty, after.Rev)
		}

		srv.setHooks(nil, nil)
		if err := c.syncGangManifest(ctx, after); err != nil {
			t.Fatalf("second syncGangManifest: %v", err)
		}
		cleared, _ := c.getGangRecord(ctx, spec.ID)
		if cleared.ManifestDirty {
			t.Fatal("expected ManifestDirty cleared when cur.Rev == rec.Rev")
		}
	})
}

func TestGangClaimRenewalPreOpenReleaseAndRehydrate(t *testing.T) {
	ctx := context.Background()
	now := time.Unix(1700000000, 0)
	id := types.UID("job-lease")
	job, pod0 := makeIndexedGangJobAndPod("default", "lease", id, 2, 0, "", "lease-0", "", "", false)
	gcs, srv := newCASGangGCS(t, "bkt")
	kube := k8sfake.NewSimpleClientset(job)
	c := newTestGangController(t, kube, fake.NewSimpleDynamicClient(runtime.NewScheme()), gcs, true)
	c.nowFn = func() time.Time { return now }
	spec := &gang.Spec{ID: id, RootUID: id, WKey: "default/lease", Namespace: "default", RootKind: workload.KindJob, RootName: "lease", Size: 2, Index: 0, SurvivorHold: true}
	srv.setState(t, gcs, makeCompleteTestGangState(c, spec, 2, now))

	rec, _, _, _, _, err := c.hydrateGangFromBucket(ctx, nil, spec, gang.ModeFullGang, gang.DefaultHoldTimeout, "fp-1", false)
	if err != nil || rec == nil {
		t.Fatalf("hydrate: %v", err)
	}
	raw, _ := marshalGangRecord(rec, string(id))
	seedShardCM(t, kube, id, map[string]string{string(id): string(raw)})

	// 9m elapsed: not due; 10m elapsed: renews 30m lease.
	postsBefore := srv.postCount.Load()
	now = now.Add(9 * time.Minute)
	if err := c.renewGangClaimIfDue(ctx, rec); err != nil {
		t.Fatalf("renew at 9m: %v", err)
	}
	if srv.postCount.Load() != postsBefore {
		t.Fatal("expected no renewal before 10m interval")
	}
	now = now.Add(time.Minute)
	if err := c.renewGangClaimIfDue(ctx, rec); err != nil {
		t.Fatalf("renew at 10m: %v", err)
	}
	wantExp := now.Add(gang.ClaimLeaseTTL).Unix()
	local, _ := c.getGangRecord(ctx, id)
	if local.ClaimExpiresUnix != wantExp || srv.getState(t, gcs, spec.WKey).Claim.ClaimExpiresUnix != wantExp {
		t.Fatalf("expected renewed expiry %d, got local=%d", wantExp, local.ClaimExpiresUnix)
	}

	// releaseGangClaimPreOpen fences locally BEFORE touching GCS, and keeps fence on GCS error.
	var sawFencedDuringPOST atomic.Bool
	srv.setHooks(nil, func(*http.Request, string, []byte) int {
		cur, _ := c.getGangRecord(ctx, id)
		if cur != nil && cur.ClaimFenced && cur.ClaimReleasePending {
			sawFencedDuringPOST.Store(true)
		}
		return http.StatusServiceUnavailable
	})
	if err := c.releaseGangClaimPreOpen(ctx, id, "stockout"); err == nil {
		t.Fatal("expected release error on GCS 503")
	}
	if !sawFencedDuringPOST.Load() {
		t.Fatal("expected local record fenced before GCS release CAS")
	}
	if srv.getState(t, gcs, spec.WKey).Claim == nil {
		t.Fatal("expected GCS claim intact after failed release")
	}

	// Suspend root and run tick: retries and completes pre-open release.
	srv.setHooks(nil, nil)
	job.Spec.Suspend = ptr.To(true)
	_, _ = kube.BatchV1().Jobs("default").Update(ctx, job, metav1.UpdateOptions{})
	c.runGangTickOnce(ctx)
	if st := srv.getState(t, gcs, spec.WKey); st.Claim != nil || st.LastClaimEpoch != 1 {
		t.Fatalf("expected claim released with LastClaimEpoch=1, got %+v", st)
	}
	local, _ = c.getGangRecord(ctx, id)
	if !local.ClaimFenced || local.ClaimReleasePending || local.ClaimClusterID != "" {
		t.Fatalf("expected local fenced and cleared after release, got %+v", local)
	}

	// Unsuspend and re-hydrate via gangCommitAdmit -> monotonic epoch 2.
	job.Spec.Suspend = ptr.To(false)
	_, _ = kube.BatchV1().Jobs("default").Update(ctx, job, metav1.UpdateOptions{})
	smName, _ := gangMemberIdentity(spec, 0)
	gctx := &gangAdmissionContext{
		spec: spec, mode: gang.ModeFullGang, holdTimeout: gang.DefaultHoldTimeout,
		specFP: "fp-1", crossCluster: true, hibernautName: smName, logicalKey: c.gangMemberLogicalKey(spec, 0),
	}
	if err := c.gangCommitAdmit(ctx, gctx, pod0, false, false); err != nil {
		t.Fatalf("re-hydrate gangCommitAdmit: %v", err)
	}
	local, _ = c.getGangRecord(ctx, id)
	if local.ClaimFenced || local.ClaimEpoch != 2 || local.Phase != gang.PhaseSuspended {
		t.Fatalf("expected re-hydrated epoch 2, got fenced=%v epoch=%d phase=%s", local.ClaimFenced, local.ClaimEpoch, local.Phase)
	}

	// Root deletion releases claim via tick.
	if err := kube.BatchV1().Jobs("default").Delete(ctx, job.Name, metav1.DeleteOptions{}); err != nil {
		t.Fatal(err)
	}
	c.runGangTickOnce(ctx)
	if st := srv.getState(t, gcs, spec.WKey); st.Claim != nil || st.LastClaimEpoch != 2 {
		t.Fatalf("expected claim released on root delete, got %+v", st)
	}

	// Never release once claim is opening (own or foreign).
	st := makeCompleteTestGangState(c, spec, 2, now)
	st.LastClaimEpoch = 3
	st.Claim = &gcsstore.GangStateClaim{
		ClusterID: "cluster-a", RootUID: string(id), Epoch: 3, Gen: 2,
		State: gcsstore.GangClaimStateOpening, ClaimExpiresUnix: now.Add(gang.ClaimLeaseTTL).Unix(),
	}
	srv.setState(t, gcs, st)
	recOpen := rec.Clone()
	recOpen.ClaimEpoch = 3
	rawOpen, _ := marshalGangRecord(recOpen, string(id))
	seedShardCM(t, kube, id, map[string]string{string(id): string(rawOpen)})
	if err := c.releaseGangClaimPreOpen(ctx, id, "stockout"); err != nil {
		t.Fatalf("releaseGangClaimPreOpen on own opening: %v", err)
	}
	if got := srv.getState(t, gcs, spec.WKey); got.Claim == nil || got.Claim.State != gcsstore.GangClaimStateOpening {
		t.Fatalf("expected own opening claim preserved, got %+v", got)
	}
	local, _ = c.getGangRecord(ctx, id)
	if !local.ClaimOpening || !local.ClaimFenced || local.ClaimReleasePending {
		t.Fatalf("expected local ClaimOpening+ClaimFenced, got opening=%v fenced=%v pending=%v", local.ClaimOpening, local.ClaimFenced, local.ClaimReleasePending)
	}

	// Foreign opening claim is preserved without setting local ClaimOpening.
	st.Claim.ClusterID = "cluster-b"
	st.Claim.RootUID = "root-b"
	st.Claim.Epoch = 4
	srv.setState(t, gcs, st)
	seedShardCM(t, kube, id, map[string]string{string(id): string(rawOpen)})
	if err := c.releaseGangClaimPreOpen(ctx, id, "stockout"); err != nil {
		t.Fatalf("releaseGangClaimPreOpen on foreign opening: %v", err)
	}
	if got := srv.getState(t, gcs, spec.WKey); got.Claim == nil || got.Claim.ClusterID != "cluster-b" || got.Claim.State != gcsstore.GangClaimStateOpening {
		t.Fatalf("expected foreign opening claim preserved, got %+v", got)
	}
	local, _ = c.getGangRecord(ctx, id)
	if local.ClaimOpening || !local.ClaimFenced || local.ClaimClusterID != "" {
		t.Fatalf("expected foreign opening not to mark local ClaimOpening, got opening=%v fenced=%v cluster=%q", local.ClaimOpening, local.ClaimFenced, local.ClaimClusterID)
	}
}

func TestGangOpeningFenceAndTombstoneOwnership(t *testing.T) {
	ctx := context.Background()
	now := time.Unix(1700000000, 0)
	id := types.UID("job-open")
	spec := &gang.Spec{ID: id, RootUID: id, WKey: "default/open", Namespace: "default", RootKind: workload.KindJob, RootName: "open", Size: 2, SurvivorHold: true}

	t.Run("opening_fence_halts_on_error_and_governs_second_cluster", func(t *testing.T) {
		gcs, srv := newCASGangGCS(t, "bkt")
		kubeA := k8sfake.NewSimpleClientset()
		cA := newTestGangController(t, kubeA, fake.NewSimpleDynamicClient(runtime.NewScheme()), gcs, true)
		cA.nowFn = func() time.Time { return now }
		srv.setState(t, gcs, makeCompleteTestGangState(cA, spec, 2, now))

		rec, _, _, _, _, err := cA.hydrateGangFromBucket(ctx, nil, spec, gang.ModeFullGang, gang.DefaultHoldTimeout, "fp-1", false)
		if err != nil {
			t.Fatalf("hydrate: %v", err)
		}
		rec.Phase = gang.PhaseResuming
		rec.Rev = 12
		rec.ResumeMapRev = 10
		rec.OpenFencePending = true
		for i := 0; i < 2; i++ {
			rec.Members[i].State = gang.MemberMapped
			rec.Members[i].MappedRev = 10
			rec.Members[i].PodName = fmt.Sprintf("open-%d", i)
			rec.Members[i].PodUID = fmt.Sprintf("u-%d", i)
			rec.Members[i].PodIP = fmt.Sprintf("10.0.0.%d", i+1)
		}
		raw, _ := marshalGangRecord(rec, string(id))
		seedShardCM(t, kubeA, id, map[string]string{string(id): string(raw)})

		srv.setHooks(nil, func(*http.Request, string, []byte) int { return http.StatusInternalServerError })
		if _, fanOut, oErr := cA.persistOpeningFenceAndAdvance(ctx, rec); oErr == nil || fanOut {
			t.Fatalf("expected Open halted on GCS error, got fanOut=%v err=%v", fanOut, oErr)
		}
		local, _ := cA.getGangRecord(ctx, id)
		if local.ResumeOpenRev != 0 || local.ClaimOpening {
			t.Fatalf("expected ResumeOpenRev=0 and ClaimOpening=false, got openRev=%d opening=%v", local.ResumeOpenRev, local.ClaimOpening)
		}

		srv.setHooks(nil, nil)
		adv, fanOut, oErr := cA.persistOpeningFenceAndAdvance(ctx, local)
		if oErr != nil || !fanOut || !adv.ClaimOpening || adv.ResumeOpenRev == 0 {
			t.Fatalf("expected Open after fence persisted, got openRev=%d opening=%v fanOut=%v err=%v", adv.ResumeOpenRev, adv.ClaimOpening, fanOut, oErr)
		}
		if st := srv.getState(t, gcs, spec.WKey); st.Claim == nil || st.Claim.State != gcsstore.GangClaimStateOpening {
			t.Fatalf("expected GCS claim.State=opening, got %+v", st)
		}
		cA.waitGangFanOut(ctx)

		// Second cluster sees opening fence.
		kubeB := k8sfake.NewSimpleClientset()
		nowB := now.Add(10 * time.Minute)
		cB := newTestGangController(t, kubeB, fake.NewSimpleDynamicClient(runtime.NewScheme()), gcs, true)
		cB.gang.clusterID = "cluster-b"
		cB.nowFn = func() time.Time { return nowB }
		specCold := *spec
		specCold.ID, specCold.RootUID = "job-open-b", "job-open-b"
		specFail := specCold
		specFail.RootAnnotations = map[string]string{workload.AnnotationFallbackPolicy: workload.FallbackFail}

		for _, sp := range []*gang.Spec{&specCold, &specFail} {
			r, _, _, _, _, hErr := cB.hydrateGangFromBucket(ctx, nil, sp, gang.ModeFullGang, gang.DefaultHoldTimeout, "fp-1", false)
			var retryErr *gangRetryableAdmissionError
			if r != nil || !errors.As(hErr, &retryErr) {
				t.Fatalf("expected 503 during live opening lease, got rec=%v err=%v", r, hErr)
			}
		}

		// Past 30m lease and past 24h unclaimed TTL: Fail keeps strict fence.
		nowB = now.Add(48 * time.Hour)
		r, _, _, _, _, hErr := cB.hydrateGangFromBucket(ctx, nil, &specFail, gang.ModeFullGang, gang.DefaultHoldTimeout, "fp-1", false)
		var retryErr *gangRetryableAdmissionError
		if r != nil || !errors.As(hErr, &retryErr) {
			t.Fatalf("expected Fail to keep opening fence past 24h, got rec=%v err=%v", r, hErr)
		}

		// Past 30m lease: ColdRestart starts cold and emits Warning GangOpeningFenceExpired.
		nowB = now.Add(31 * time.Minute)
		r, _, _, warn, _, hErr := cB.hydrateGangFromBucket(ctx, nil, &specCold, gang.ModeFullGang, gang.DefaultHoldTimeout, "fp-1", false)
		if hErr != nil || r != nil || warn == "" {
			t.Fatalf("expected cold start with warning, got rec=%v warn=%q err=%v", r, warn, hErr)
		}
		if !hasWarningEvent(t, kubeB, "default", gang.ReasonOpeningFenceExpired) {
			t.Fatalf("expected Warning %s event", gang.ReasonOpeningFenceExpired)
		}
	})

	t.Run("tombstone_gen_and_claim_ownership", func(t *testing.T) {
		gcs, srv := newCASGangGCS(t, "bkt")
		c := newTestGangController(t, k8sfake.NewSimpleClientset(), fake.NewSimpleDynamicClient(runtime.NewScheme()), gcs, true)
		gen3Digest := gcsstore.ComputeGangStateSelectionDigest(makeCompleteTestGangState(c, spec, 3, now))
		rec := &gang.Record{
			ID: string(id), RootUID: "root-a", WKey: spec.WKey, Namespace: "default",
			RootKind: workload.KindJob, RootName: "open", Gen: 3, ManifestGen: 3,
			Phase: gang.PhaseAborting, CrossCluster: true,
			ClaimClusterID: "cluster-a", ClaimRootUID: "root-a", ClaimEpoch: 2, ClaimGen: 3,
			ClaimSelectionDigest: gen3Digest,
		}
		cases := []struct {
			name     string
			curGen   uint64
			claim    *gcsstore.GangStateClaim
			wantTomb bool
		}{
			{"older_gen_unclaimed", 2, nil, false},
			{"newer_gen_untouched", 4, nil, false},
			{"foreign_active_claim", 3, &gcsstore.GangStateClaim{ClusterID: "cluster-b", RootUID: "root-b", Epoch: 1, ClaimExpiresUnix: now.Add(time.Minute).Unix()}, false},
			{"foreign_expired_claim", 3, &gcsstore.GangStateClaim{ClusterID: "cluster-b", RootUID: "root-b", Epoch: 1, ClaimExpiresUnix: now.Add(-time.Hour).Unix()}, false},
			{"foreign_expired_opening", 3, &gcsstore.GangStateClaim{ClusterID: "cluster-b", RootUID: "root-b", Epoch: 1, State: gcsstore.GangClaimStateOpening, ClaimExpiresUnix: now.Add(-time.Hour).Unix()}, false},
			{"same_cluster_diff_root", 3, &gcsstore.GangStateClaim{ClusterID: "cluster-a", RootUID: "root-other", Epoch: 2, ClaimExpiresUnix: now.Add(time.Minute).Unix()}, false},
			{"same_cluster_diff_epoch", 3, &gcsstore.GangStateClaim{ClusterID: "cluster-a", RootUID: "root-a", Epoch: 9, ClaimExpiresUnix: now.Add(time.Minute).Unix()}, false},
			{"owned_claim_wrong_digest", 3, &gcsstore.GangStateClaim{ClusterID: "cluster-a", RootUID: "root-a", Epoch: 2, SelectionDigest: "deadbeef", ClaimExpiresUnix: now.Add(time.Minute).Unix()}, false},
			{"owned_matching_claim", 3, &gcsstore.GangStateClaim{ClusterID: "cluster-a", RootUID: "root-a", Epoch: 2, Gen: 3, SelectionDigest: gen3Digest, State: gcsstore.GangClaimStateOpening, ClaimExpiresUnix: now.Add(time.Minute).Unix()}, true},
		}
		for _, tc := range cases {
			t.Run(tc.name, func(t *testing.T) {
				st := makeCompleteTestGangState(c, spec, tc.curGen, now)
				st.Claim = tc.claim
				srv.setState(t, gcs, st)
				if err := c.tombstoneGangManifest(ctx, gcs, rec, now); err != nil {
					t.Fatalf("tombstoneGangManifest: %v", err)
				}
				if got := srv.getState(t, gcs, spec.WKey).Tombstone; got != tc.wantTomb {
					t.Fatalf("Tombstone = %v, want %v", got, tc.wantTomb)
				}
			})
		}
	})
}

func TestGangFailedRecordDeletionBackoffFallbackAndOwnerClaims(t *testing.T) {
	ctx := context.Background()
	now := time.Unix(1700000000, 0)

	t.Run("failed_record_deletion_bounds_and_warning", func(t *testing.T) {
		if ok, _ := canDeleteFailedGangRecord(&gang.Record{Phase: gang.PhaseAborting}, now, 24*time.Hour); ok {
			t.Fatal("expected PhaseAborting never deleted before abort grace")
		}
		if ok, exp := canDeleteFailedGangRecord(&gang.Record{Phase: gang.PhaseForming, CrossCluster: true, ManifestTombstone: true, WKey: ""}, now, 24*time.Hour); !ok || exp {
			t.Fatalf("expected empty WKey escape, got ok=%v exp=%v", ok, exp)
		}

		curNow := now
		id := types.UID("fail-1")
		job, _ := makeIndexedGangJobAndPod("default", "fj", id, 2, 0, "", "", "", "", false)
		job.Status.Conditions = []batchv1.JobCondition{{Type: batchv1.JobFailed, Status: corev1.ConditionTrue}}
		kube := k8sfake.NewSimpleClientset(job)
		c := newTestGangController(t, kube, fake.NewSimpleDynamicClient(runtime.NewScheme()), nil, true)
		c.nowFn = func() time.Time { return curNow }
		var (
			logMu sync.Mutex
			logs  []string
		)
		c.log = funcr.New(func(p, a string) {
			logMu.Lock()
			logs = append(logs, p+" "+a)
			logMu.Unlock()
		}, funcr.Options{})

		spec := &gang.Spec{ID: id, RootUID: id, WKey: "default/fj", Namespace: "default", RootKind: workload.KindJob, RootName: "fj", Size: 2}
		rec := gang.NewRecord(spec, gang.DefaultVIPCIDR, gang.ModeFullGang, gang.DefaultHoldTimeout, "fp", true, curNow)
		rec.Phase = gang.PhaseForming
		rec.ManifestTombstone = true
		rec.UpdatedAtUnix = 0
		raw, _ := marshalGangRecord(rec, string(id))
		seedShardCM(t, kube, id, map[string]string{string(id): string(raw)})

		c.runGangTickOnce(ctx)
		stamped, _ := c.getGangRecord(ctx, id)
		if stamped == nil || stamped.UpdatedAtUnix != curNow.Unix() {
			t.Fatalf("expected UpdatedAtUnix stamped and record retained, got %+v", stamped)
		}

		curNow = curNow.Add(gang.UnclaimedManifestTTL)
		c.runGangTickOnce(ctx)
		if gone, _ := c.getGangRecord(ctx, id); gone != nil {
			t.Fatalf("expected failed record deleted after retention, got %+v", gone)
		}
		logMu.Lock()
		joined := strings.Join(logs, "\n")
		logMu.Unlock()
		if !strings.Contains(joined, "WARNING: Deleting failed gang record") {
			t.Fatalf("expected WARNING log on retention-expired deletion, got:\n%s", joined)
		}
	})

	t.Run("gc_pin_defer_backoff_and_gc_bucket_dedup", func(t *testing.T) {
		gcs, srv := newCASGangGCS(t, "bkt-a")
		kube := k8sfake.NewSimpleClientset()
		c := newTestGangController(t, kube, fake.NewSimpleDynamicClient(runtime.NewScheme()), gcs, true)
		c.localBucket = "bkt-b"

		want := []time.Duration{0, 0, 0, 2 * time.Second, 4 * time.Second, 8 * time.Second, 16 * time.Second, 30 * time.Second, 30 * time.Second}
		for i, w := range want {
			if got := c.recordGCPinDefer("uid-1", now); got != w {
				t.Fatalf("deferral %d delay = %v, want %v", i+1, got, w)
			}
			if i < 3 && c.shouldBackoffGCPinDefer("uid-1", now) {
				t.Fatalf("expected fast retry on deferral %d", i+1)
			}
			if i >= 3 && !c.shouldBackoffGCPinDefer("uid-1", now) {
				t.Fatalf("expected backoff on deferral %d", i+1)
			}
			if c.shouldBackoffGCRetry("uid-1", now) {
				t.Fatalf("gcPinDeferBackoff must not affect shouldBackoffGCRetry")
			}
		}
		c.invalidateGangPinCache()
		if c.shouldBackoffGCPinDefer("uid-1", now) {
			t.Fatal("expected invalidateGangPinCache to clear gcPinDeferBackoff")
		}

		// With 2 owned buckets and duplicate snapshot ID, default pin check runs only once (1 shard scan = 8 GETs).
		var shardGets atomic.Int32
		kube.PrependReactor("get", "configmaps", func(k8stesting.Action) (bool, runtime.Object, error) {
			shardGets.Add(1)
			return false, nil, nil
		})
		sm := &unstructured.Unstructured{Object: map[string]any{
			"apiVersion": "hibernaut.gke.io/v1alpha1",
			"kind":       "Hibernaut",
			"metadata":   map[string]any{"name": "sm-1", "namespace": "default"},
			"status": map[string]any{
				"lastSnapshotID":         "snap-dup",
				"snapshotBucket":         "bkt-a",
				"previousSnapshotID":     "snap-dup",
				"previousSnapshotBucket": "bkt-b",
			},
		}}
		// Stop right after the pre-check loop at WorkloadState lookup to isolate the pre-check scan count.
		srv.setHooks(func(*http.Request, string) int { return http.StatusInternalServerError }, nil)
		_, _, _ = c.garbageCollectCompletedHibernautStorage(ctx, gcs, sm, "default/sm-1", true)
		if got := shardGets.Load(); got != int32(gang.NumStateShards) {
			t.Fatalf("expected 1 pre-check shard scan (%d GETs) across 2 owned buckets, got %d", gang.NumStateShards, got)
		}
		// Verify exact single call per unique snapshot via gangPinCheckFn (and early return on active pin).
		var checked []string
		c.gangPinCheckFn = func(_ context.Context, bkt, _, snapID string) (bool, error) {
			checked = append(checked, bkt+":"+snapID)
			return false, nil
		}
		_, _, _ = c.garbageCollectCompletedHibernautStorage(ctx, gcs, sm, "default/sm-1", true)
		if len(checked) != 2 {
			t.Fatalf("expected 1 check per owned bucket for duplicate snapshot, got %v", checked)
		}
		checked = nil
		c.gangPinCheckFn = func(_ context.Context, bkt, _, snapID string) (bool, error) {
			checked = append(checked, bkt+":"+snapID)
			return true, nil
		}
		_, _, err := c.garbageCollectCompletedHibernautStorage(ctx, gcs, sm, "", false)
		var pinErr *gangPinActiveDeleteError
		if !errors.As(err, &pinErr) || len(checked) != 1 {
			t.Fatalf("expected active pin error after 1 check, got checked=%v err=%v", checked, err)
		}
	})

	t.Run("fallback_policy_fail_checks_record_and_all_members_via_webhook_client", func(t *testing.T) {
		sm0 := &unstructured.Unstructured{Object: map[string]any{
			"apiVersion": "hibernaut.gke.io/v1alpha1", "kind": "Hibernaut",
			"metadata": map[string]any{"name": "sm-0", "namespace": "ml"},
			"spec":     map[string]any{"fallbackPolicy": workload.FallbackColdRestart},
		}}
		sm1 := &unstructured.Unstructured{Object: map[string]any{
			"apiVersion": "hibernaut.gke.io/v1alpha1", "kind": "Hibernaut",
			"metadata": map[string]any{"name": "sm-1", "namespace": "ml"},
			"spec":     map[string]any{"fallbackPolicy": workload.FallbackFail},
		}}
		whDyn := fake.NewSimpleDynamicClient(runtime.NewScheme(), sm0, sm1)
		c := newTestGangController(t, k8sfake.NewSimpleClientset(), nil, nil, true)
		c.webhookDynClient = whDyn
		if !c.isGangRecordFallbackPolicyFail(ctx, &gang.Record{FallbackPolicy: workload.FallbackFail}) {
			t.Fatal("expected rec.FallbackPolicy=Fail to return true")
		}
		rec := &gang.Record{
			Namespace: "ml",
			Members: map[int]*gang.MemberRecord{
				0: {Index: 0, HibernautName: "sm-0"},
				1: {Index: 1, HibernautName: "sm-1"},
			},
		}
		if !c.isGangRecordFallbackPolicyFail(ctx, rec) {
			t.Fatal("expected member 1 Fail detected via webhookDynamicClient")
		}
	})

	t.Run("populate_ray_owner_and_terminating_missing_owner_claims", func(t *testing.T) {
		rc := makeCtrlRayCluster("ml", "demo-rc", "rc-uid-1", 1, true, true)
		rj := &unstructured.Unstructured{Object: map[string]any{
			"apiVersion": "ray.io/v1", "kind": workload.KindRayJob,
			"metadata": map[string]any{"name": "demo-rj", "namespace": "ml", "uid": "rj-1"},
		}}
		lws := &unstructured.Unstructured{Object: map[string]any{
			"apiVersion": "leaderworkerset.x-k8s.io/v1", "kind": workload.KindLWS,
			"metadata": map[string]any{"name": "demo-lws", "namespace": "ml", "uid": "lws-1"},
		}}
		dyn := fake.NewSimpleDynamicClient(runtime.NewScheme(), rc, rj, lws)
		kube := k8sfake.NewSimpleClientset()
		c := newTestGangController(t, kube, dyn, nil, false)

		rcTarget := workload.BuildMultiNodeRayPodTarget("ml", workload.KindRayCluster, "demo-rc", "workers", 1, "")
		if _, uid, _, _, err := c.populateRayDesiredMigrationOwner(ctx, rcTarget, nil); err != nil || uid != "" {
			t.Fatalf("expected disabled replica to return empty UID, got uid=%q err=%v", uid, err)
		}
		// Degraded replica with rayEnabled=true resolves owner UID.
		c.gang = &gangController{enabled: false, rayEnabled: true}
		if _, uid, _, _, err := c.populateRayDesiredMigrationOwner(ctx, rcTarget, nil); err != nil || uid != "rc-uid-1" {
			t.Fatalf("expected degraded Ray replica to resolve rc-uid-1, got uid=%q err=%v", uid, err)
		}

		delTS := metav1.NewTime(now)
		// RayJob disabled gate vs degraded bound replica.
		rjTarget := workload.BuildMultiNodeRayPodTarget("ml", workload.KindRayJob, "demo-rj", "workers", 1, "")
		rjPod := makeCtrlRayPod("ml", "demo-rc", "rc-uid-1", "worker", "workers", true, true)
		rjPod.Name, rjPod.UID, rjPod.Spec.NodeName = "demo-rc-w-1", "rj-pod-1", "n1"
		rjPod.DeletionTimestamp = &delTS
		rjPod.Annotations["hibernaut.gke.io/injected"] = "true"
		rjPod.Annotations[gang.AnnGangID] = "rj-1"
		rjPod.Annotations[gang.AnnGangIndex] = "1"
		rjPod.Annotations[gang.AnnGangGen] = "1"
		rjSM := &unstructured.Unstructured{Object: map[string]any{
			"apiVersion": "hibernaut.gke.io/v1alpha1", "kind": "Hibernaut",
			"metadata": map[string]any{
				"name": rjTarget.HibernautName, "namespace": "ml",
				"ownerReferences": []any{map[string]any{"apiVersion": "ray.io/v1", "kind": workload.KindRayJob, "name": "demo-rj", "uid": "rj-1", "controller": true}},
			},
			"spec": map[string]any{"workloadKind": workload.KindRayJob, "workloadName": "demo-rj"},
		}}
		rjRec := &gang.Record{
			ID: "rj-1", RootUID: "rj-1", Namespace: "ml", RootKind: workload.KindRayJob, RootName: "demo-rj",
			ChildRootName: "demo-rc", ChildRootUID: "rc-uid-1", Size: 2, Gen: 1, Phase: gang.PhaseCutting,
			VIPCIDR: gang.DefaultVIPCIDR,
			Members: map[int]*gang.MemberRecord{
				0: {Index: 0},
				1: {Index: 1, PodUID: "rj-pod-1", NodeName: "n1"},
			},
		}
		rawRJ, _ := marshalGangRecord(rjRec, "rj-1")
		seedShardCM(t, kube, "rj-1", map[string]string{"rj-1": string(rawRJ)})

		c.gang = nil
		if reason, err := c.verifyTerminatingMissingOwnerClaim(ctx, rjTarget, rjPod, rjSM, "n1", "rj-pod-1"); err != nil || !strings.Contains(reason, "inactive") {
			t.Fatalf("expected RayJob rejected when disabled, got reason=%q err=%v", reason, err)
		}
		c.gang = &gangController{enabled: false, rayEnabled: true}
		if reason, err := c.verifyTerminatingMissingOwnerClaim(ctx, rjTarget, rjPod, rjSM, "n1", "rj-pod-1"); err != nil || reason != "" {
			t.Fatalf("expected RayJob accepted on degraded bound replica, got reason=%q err=%v", reason, err)
		}

		// LWS disabled gate, live LWS binding when activePodUID is empty, and deleted LWS RootUID check.
		grp := 0
		lwsGangID := gang.LWSGroupGangID("lws-1", grp)
		lwsTarget := workload.Target{Namespace: "ml", WorkloadKind: workload.KindStatefulSet, WorkloadName: "demo-lws-0", HibernautName: "sm-lws-1", ReplicaKey: "1"}
		lwsPod := &corev1.Pod{
			ObjectMeta: metav1.ObjectMeta{
				Name: "demo-lws-0-1", Namespace: "ml", UID: "lws-pod-1", DeletionTimestamp: &delTS,
				Labels: map[string]string{workload.LabelLWSName: "demo-lws"},
				Annotations: map[string]string{
					"hibernaut.gke.io/injected": "true",
					gang.AnnGangID:              string(lwsGangID),
					gang.AnnGangIndex:           "1",
					gang.AnnGangGen:             "2",
				},
				OwnerReferences: []metav1.OwnerReference{{
					APIVersion: "apps/v1", Kind: workload.KindStatefulSet, Name: "demo-lws-0", UID: "sts-1",
					Controller: ptr.To(true), BlockOwnerDeletion: ptr.To(true),
				}},
			},
			Spec: corev1.PodSpec{NodeName: "n1"},
		}
		lwsSM := &unstructured.Unstructured{Object: map[string]any{
			"apiVersion": "hibernaut.gke.io/v1alpha1", "kind": "Hibernaut",
			"metadata": map[string]any{
				"name": "sm-lws-1", "namespace": "ml",
				"ownerReferences": []any{map[string]any{"apiVersion": "leaderworkerset.x-k8s.io/v1", "kind": workload.KindLWS, "name": "demo-lws", "uid": "lws-1", "controller": true}},
			},
			"spec": map[string]any{"workloadKind": workload.KindStatefulSet, "workloadName": "demo-lws-0"},
		}}
		c.gang = nil
		if reason, err := c.verifyTerminatingMissingOwnerClaim(ctx, lwsTarget, lwsPod, lwsSM, "n1", "lws-pod-1"); err != nil || !strings.Contains(reason, "inactive") {
			t.Fatalf("expected LWS rejected when disabled, got reason=%q err=%v", reason, err)
		}

		c.gang = &gangController{enabled: false}
		if reason, err := c.verifyTerminatingMissingOwnerClaim(ctx, lwsTarget, lwsPod, lwsSM, "n1", "lws-pod-1"); err != nil || reason == "" {
			t.Fatalf("expected live LWS with empty activePodUID rejected when unbound, got reason=%q err=%v", reason, err)
		}
		lwsRec := &gang.Record{
			ID: string(lwsGangID), RootUID: "lws-1", Namespace: "ml", RootKind: workload.KindLWS, RootName: "demo-lws",
			GroupIndex: &grp, Size: 2, Gen: 2, Phase: gang.PhaseCutting, CrossCluster: true, VIPCIDR: gang.DefaultVIPCIDR,
			Members: map[int]*gang.MemberRecord{
				0: {Index: 0},
				1: {Index: 1, PodUID: "lws-pod-1", NodeName: "n1"},
			},
		}
		rawLWS, _ := marshalGangRecord(lwsRec, string(lwsGangID))
		seedShardCM(t, kube, lwsGangID, map[string]string{string(lwsGangID): string(rawLWS)})
		if reason, err := c.verifyTerminatingMissingOwnerClaim(ctx, lwsTarget, lwsPod, lwsSM, "n1", "lws-pod-1"); err != nil || reason != "" {
			t.Fatalf("expected live LWS accepted on degraded bound replica, got reason=%q err=%v", reason, err)
		}

		// Delete LWS and test RootUID mismatch vs match.
		dynNoLWS := fake.NewSimpleDynamicClient(runtime.NewScheme())
		c.dynClient, c.webhookDynClient = dynNoLWS, dynNoLWS
		lwsRec.RootUID = "lws-other"
		rawLWS, _ = marshalGangRecord(lwsRec, string(lwsGangID))
		seedShardCM(t, kube, lwsGangID, map[string]string{string(lwsGangID): string(rawLWS)})
		if reason, err := c.verifyTerminatingMissingOwnerClaim(ctx, lwsTarget, lwsPod, lwsSM, "n1", "lws-pod-1"); err != nil || !strings.Contains(reason, "LeaderWorkerSet UID mismatch") {
			t.Fatalf("expected LWS UID mismatch rejection, got reason=%q err=%v", reason, err)
		}
		lwsRec.RootUID = "lws-1"
		rawLWS, _ = marshalGangRecord(lwsRec, string(lwsGangID))
		seedShardCM(t, kube, lwsGangID, map[string]string{string(lwsGangID): string(rawLWS)})
		if reason, err := c.verifyTerminatingMissingOwnerClaim(ctx, lwsTarget, lwsPod, lwsSM, "n1", "lws-pod-1"); err != nil || reason != "" {
			t.Fatalf("expected deleted LWS accepted with matching RootUID, got reason=%q err=%v", reason, err)
		}
	})
}
