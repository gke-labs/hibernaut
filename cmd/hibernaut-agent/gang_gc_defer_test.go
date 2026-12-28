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
	"encoding/json"
	"errors"
	"net/http"
	"net/http/httptest"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/go-logr/logr"
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/runtime/schema"
	dynamicfake "k8s.io/client-go/dynamic/fake"
	k8sfake "k8s.io/client-go/kubernetes/fake"
	"k8s.io/utils/ptr"

	"github.com/ai-dynamo/snapshot/agent/pkg/types"
	"github.com/gke-labs/hibernaut/pkg/gang"
	"github.com/gke-labs/hibernaut/pkg/gcsstore"
	"github.com/gke-labs/hibernaut/pkg/workload"
)

type agentDeleteFakeGCS struct {
	mu          sync.Mutex
	objects     map[string][]byte
	indexStatus int
	deletes     []string
}

func newAgentDeleteFakeGCS(t *testing.T, bucket string, initial map[string][]byte, indexStatus int) (*agentDeleteFakeGCS, *gcsstore.Client) {
	t.Helper()
	t.Setenv("GCE_ACCESS_TOKEN", "test-agent-token")
	t.Setenv("GCS_REQUIRE_SIGNED_MANIFESTS", "false")
	store := &agentDeleteFakeGCS{
		objects:     make(map[string][]byte, len(initial)),
		indexStatus: indexStatus,
	}
	for k, v := range initial {
		store.objects[k] = append([]byte(nil), v...)
	}
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		store.mu.Lock()
		defer store.mu.Unlock()
		if r.Method == http.MethodGet && strings.HasSuffix(r.URL.Path, "/o") {
			prefix := r.URL.Query().Get("prefix")
			var items []map[string]any
			for k, v := range store.objects {
				if strings.HasPrefix(k, prefix) {
					items = append(items, map[string]any{
						"name":       k,
						"generation": "1",
						"size":       strconv.Itoa(len(v)),
					})
				}
			}
			w.Header().Set("Content-Type", "application/json")
			_ = json.NewEncoder(w).Encode(map[string]any{"items": items})
			return
		}
		if r.Method == http.MethodGet && strings.Contains(r.URL.Path, "/o/") {
			name := r.URL.Path[strings.Index(r.URL.Path, "/o/")+3:]
			if strings.HasSuffix(name, "gcs-index.json") && store.indexStatus != 0 {
				http.Error(w, "index status", store.indexStatus)
				return
			}
			data, ok := store.objects[name]
			if !ok {
				http.NotFound(w, r)
				return
			}
			if r.URL.Query().Get("alt") == "media" {
				_, _ = w.Write(data)
				return
			}
			w.Header().Set("Content-Type", "application/json")
			_ = json.NewEncoder(w).Encode(map[string]any{"name": name, "generation": "1", "size": strconv.Itoa(len(data))})
			return
		}
		if r.Method == http.MethodDelete && strings.Contains(r.URL.Path, "/o/") {
			name := r.URL.Path[strings.Index(r.URL.Path, "/o/")+3:]
			delete(store.objects, name)
			store.deletes = append(store.deletes, name)
			w.WriteHeader(http.StatusNoContent)
			return
		}
		http.NotFound(w, r)
	}))
	t.Cleanup(srv.Close)
	cli := gcsstore.NewClient(bucket, "hibernaut")
	cli.BaseURL = srv.URL
	cli.Protocol = gcsstore.GCSProtocolJSON
	cli.AllowLoopbackEndpointForTest = true
	cli.RequireSignedManifests = false
	cli.RetryMaxAttempts = 1
	cli.RetryBaseDelay = time.Millisecond
	return store, cli
}

func (s *agentDeleteFakeGCS) deleteCount() int {
	s.mu.Lock()
	defer s.mu.Unlock()
	return len(s.deletes)
}

func makeAgentGCDeferPodAndSM(gangStamped, crMultiNode bool) (*corev1.Pod, *unstructured.Unstructured) {
	podAnns := map[string]string{"hibernaut.gke.io/injected": "true"}
	if gangStamped {
		podAnns[gang.AnnGangID] = "gang-1"
		podAnns[gang.AnnGangIndex] = "0"
		podAnns[gang.AnnGangSize] = "2"
		podAnns[gang.AnnGangVIP] = "198.18.0.1"
		podAnns[gang.AnnGangGen] = "1"
	}
	pod := &corev1.Pod{
		ObjectMeta: metav1.ObjectMeta{
			Name:        "run-0",
			Namespace:   "default",
			UID:         "uid-run-0",
			Labels:      map[string]string{labelEnabled: "true", workload.LabelAllowStatefulSet: "true"},
			Annotations: podAnns,
			OwnerReferences: []metav1.OwnerReference{{
				APIVersion:         "apps/v1",
				Kind:               workload.KindStatefulSet,
				Name:               "run",
				UID:                "sts-run",
				Controller:         ptr.To(true),
				BlockOwnerDeletion: ptr.To(true),
			}},
		},
		Spec: corev1.PodSpec{NodeName: "node-0"},
	}
	smMeta := map[string]any{"name": "sts-run-0", "namespace": "default"}
	if crMultiNode {
		smMeta["annotations"] = map[string]any{gang.AnnMultiNode: "true"}
	}
	sm := &unstructured.Unstructured{Object: map[string]any{
		"apiVersion": "hibernaut.gke.io/v1alpha1",
		"kind":       "Hibernaut",
		"metadata":   smMeta,
		"status": map[string]any{
			"phase":                "Snapshotting",
			"activePod":            "run-0",
			"activePodUID":         "uid-run-0",
			"currentNode":          "node-0",
			"inProgressSnapshotID": "snap-other",
			"lastSnapshotID":       "snap-newer",
			"previousSnapshotID":   "snap-prev",
		},
	}}
	return pod, sm
}

func TestAgentDefersCommittedGangSnapshotDeletes(t *testing.T) {
	ctx := context.Background()
	listKinds := map[schema.GroupVersionResource]string{hibernautGVR: "HibernautList"}

	for _, tc := range []struct {
		name        string
		gangStamped bool
		crMultiNode bool
		wantDeletes int
	}{
		{name: "gang_stamped_pod", gangStamped: true, crMultiNode: false, wantDeletes: 0},
		{name: "companion_cr_multi_node", gangStamped: false, crMultiNode: true, wantDeletes: 0},
		{name: "single_node_control", gangStamped: false, crMultiNode: false, wantDeletes: 1},
	} {
		t.Run(tc.name, func(t *testing.T) {
			newAgent := func(t *testing.T, snapID string) (*HibernautAgent, *corev1.Pod, *agentDeleteFakeGCS) {
				t.Helper()
				pod, sm := makeAgentGCDeferPodAndSM(tc.gangStamped, tc.crMultiNode)
				newerIdx, err := json.Marshal(gcsstore.SnapshotIndex{
					ContentUID:    "snap-newer",
					ContainerName: "trainer",
					Namespace:     "default",
					TotalBytes:    128,
					TotalChunks:   2,
					Files: []gcsstore.FileEntry{
						{RelPath: "manifest.yaml", Size: 64},
						{RelPath: "pstree.img", Size: 64},
					},
				})
				if err != nil {
					t.Fatal(err)
				}
				store, cli := newAgentDeleteFakeGCS(t, "bkt-a", map[string][]byte{
					"hibernaut/ns/default/" + snapID + "/chunk-0":            []byte("payload"),
					"hibernaut/ns/default/snap-newer/trainer/gcs-index.json": newerIdx,
				}, 0)
				dyn := dynamicfake.NewSimpleDynamicClientWithCustomListKinds(runtime.NewScheme(), listKinds, sm)
				a := &HibernautAgent{
					cfg:       &types.AgentConfig{NodeName: "node-0", Storage: types.StorageSpec{BasePath: t.TempDir()}},
					nodeName:  "node-0",
					clientset: k8sfake.NewSimpleClientset(pod),
					dynClient: dyn,
					gcsClient: cli,
					log:       logr.Discard(),
				}
				return a, pod, store
			}

			t.Run("evicted_after_commit", func(t *testing.T) {
				a, pod, store := newAgent(t, "snap-evicted")
				a.deleteEvictedSnapshotAfterCommit(pod, "snap-newer", "bkt-a", "snap-evicted", "bkt-a", "trainer")
				if got := store.deleteCount(); got != tc.wantDeletes {
					t.Fatalf("expected %d deletes, got %d", tc.wantDeletes, got)
				}
			})

			t.Run("expired_async", func(t *testing.T) {
				a, pod, store := newAgent(t, "snap-expired")
				a.enqueueExpiredSnapshotsDeleteAsync(pod, []agentExpiredSnapshotRef{{id: "snap-expired", bucket: "bkt-a"}})
				a.bgDeleteWG.Wait()
				if got := store.deleteCount(); got != tc.wantDeletes {
					t.Fatalf("expected %d deletes, got %d", tc.wantDeletes, got)
				}
			})

			t.Run("promote_aborted_by_watchdog_newer_replacement", func(t *testing.T) {
				a, pod, store := newAgent(t, "snap-aborted")
				var earlyPersisted atomic.Bool
				earlyPersisted.Store(true)
				earlyDone := make(chan struct{})
				close(earlyDone)
				_ = a.promoteCommittedCaptureWithBeforeDelete(
					ctx, pod, "snap-aborted", "bkt-a", "snap-old", "bkt-a", "", "", "trainer",
					time.Now().Add(-time.Second), 100*time.Millisecond, 1024, 10, "",
					captureIntent{shouldCapture: true, postPhase: "Migrating", reasonLabel: "SimulatedPreemption"},
					&earlyPersisted, earlyDone, nil,
				)
				if got := store.deleteCount(); got != tc.wantDeletes {
					t.Fatalf("expected %d deletes, got %d", tc.wantDeletes, got)
				}
			})
		})
	}
}

func TestAgentFailedGangCaptureScratchCleanup(t *testing.T) {
	ctx := context.Background()
	listKinds := map[schema.GroupVersionResource]string{hibernautGVR: "HibernautList"}

	for _, tc := range []struct {
		name        string
		indexStatus int
		wantDeletes int
	}{
		{name: "verified_uncommitted_404_deletes_scratch", indexStatus: http.StatusNotFound, wantDeletes: 1},
		{name: "transient_500_defers_cleanup", indexStatus: http.StatusInternalServerError, wantDeletes: 0},
	} {
		t.Run(tc.name, func(t *testing.T) {
			pod, sm := makeAgentGCDeferPodAndSM(true, true)
			store, cli := newAgentDeleteFakeGCS(t, "bkt-a", map[string][]byte{
				"hibernaut/ns/default/snap-scratch/chunk-0": []byte("partial"),
			}, tc.indexStatus)
			dyn := dynamicfake.NewSimpleDynamicClientWithCustomListKinds(runtime.NewScheme(), listKinds, sm)
			a := &HibernautAgent{
				cfg:       &types.AgentConfig{NodeName: "node-0", Storage: types.StorageSpec{BasePath: t.TempDir()}},
				nodeName:  "node-0",
				clientset: k8sfake.NewSimpleClientset(pod),
				dynClient: dyn,
				gcsClient: cli,
				log:       logr.Discard(),
			}
			var earlyPersisted atomic.Bool
			earlyPersisted.Store(true)
			earlyDone := make(chan struct{})
			close(earlyDone)
			a.handleFailedCheckpointOrUploadWithSourceState(
				ctx, pod, "snap-scratch", "bkt-a", "snap-newer", "bkt-a", "", "", "", "trainer", "",
				nil, false, time.Now().Add(-time.Second),
				captureIntent{shouldCapture: true, postPhase: "Migrating", reasonLabel: "SimulatedPreemption"},
				errors.New("upload chunk failed"),
				&earlyPersisted, earlyDone,
			)
			if got := store.deleteCount(); got != tc.wantDeletes {
				t.Fatalf("expected %d deletes, got %d", tc.wantDeletes, got)
			}
		})
	}
}

func TestMaybeTriggerPlannedFlexStartCaptureRespectsGangRollbackCooldown(t *testing.T) {
	ctx := context.Background()
	now := time.Now().UTC().Truncate(time.Second)
	node := &corev1.Node{
		ObjectMeta: metav1.ObjectMeta{
			Name:   "node-0",
			Labels: map[string]string{"cloud.google.com/gke-flex-start": "true"},
			Annotations: map[string]string{
				annGKEMachineTerminationDatetime: now.Add(30 * time.Second).Format(time.RFC3339),
			},
		},
	}
	pod, sm := makeAgentGCDeferPodAndSM(true, true)
	started := metav1.NewTime(now.Add(-2 * time.Hour))
	pod.Status.StartTime = &started

	mgr := &gangManager{
		podsRootFD:     -1,
		rollbackUntil:  map[string]time.Time{string(pod.UID): time.Now().Add(time.Minute)},
		rollbackReason: map[string]string{string(pod.UID): "align-timeout"},
	}
	a := &HibernautAgent{
		cfg:               &types.AgentConfig{NodeName: "node-0"},
		nodeName:          "node-0",
		clientset:         k8sfake.NewSimpleClientset(node, pod),
		flexStartResolved: true,
		isFlexStartNode:   true,
		flexNowFn:         func() time.Time { return now },
		gangMgr:           mgr,
		log:               logr.Discard(),
	}

	if a.maybeTriggerPlannedFlexStartCapture(ctx, pod, sm) {
		t.Fatal("expected planned Flex-Start capture skipped during gang rollback cooldown")
	}
	a.mu.Lock()
	latched := len(a.plannedTermTriggered)
	a.mu.Unlock()
	if latched != 0 {
		t.Fatalf("expected plannedTermTriggered empty during cooldown, got %d entries", latched)
	}

	mgr.mu.Lock()
	mgr.rollbackUntil[string(pod.UID)] = time.Now().Add(-time.Second)
	mgr.mu.Unlock()
	if !a.maybeTriggerPlannedFlexStartCapture(ctx, pod, sm) {
		t.Fatal("expected planned Flex-Start capture triggered after cooldown expired")
	}
	a.mu.Lock()
	latched = len(a.plannedTermTriggered)
	a.mu.Unlock()
	if latched != 1 {
		t.Fatalf("expected plannedTermTriggered latched once, got %d entries", latched)
	}
}
