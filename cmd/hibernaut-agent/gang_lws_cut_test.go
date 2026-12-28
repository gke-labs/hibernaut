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
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"net/netip"
	"os"
	"path/filepath"
	"reflect"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/go-logr/logr"
	appsv1 "k8s.io/api/apps/v1"
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/runtime/schema"
	dynamicfake "k8s.io/client-go/dynamic/fake"
	k8sfake "k8s.io/client-go/kubernetes/fake"
	k8stesting "k8s.io/client-go/testing"
	"k8s.io/utils/ptr"

	"github.com/ai-dynamo/snapshot/agent/pkg/types"
	"github.com/gke-labs/hibernaut/pkg/gang"
	"github.com/gke-labs/hibernaut/pkg/gang/dataplane"
	"github.com/gke-labs/hibernaut/pkg/internalauth"
	"github.com/gke-labs/hibernaut/pkg/workload"
)

type gangDeleteCtxRoundTripper struct {
	base http.RoundTripper
	onDo func(*http.Request)
}

func (rt gangDeleteCtxRoundTripper) RoundTrip(r *http.Request) (*http.Response, error) {
	if rt.onDo != nil {
		rt.onDo(r)
	}
	return rt.base.RoundTrip(r)
}

func TestPromoteCommittedCaptureGangCallsFinishCommittedBeforeDelete(t *testing.T) {
	ctx := context.Background()
	listKinds := map[schema.GroupVersionResource]string{
		hibernautGVR: "HibernautList",
	}
	type deleteCtxObservation struct {
		err         error
		hasDeadline bool
		remaining   time.Duration
	}
	newFixture := func(t *testing.T, gangPod bool, reportStatus *atomic.Int32) (*HibernautAgent, *corev1.Pod, *gangCutSession, func() []string, *atomic.Int32, func() []deleteCtxObservation) {
		t.Helper()
		var (
			mu          sync.Mutex
			events      []string
			delCtxObs   []deleteCtxObservation
			reportCalls atomic.Int32
		)
		record := func(ev string) {
			mu.Lock()
			events = append(events, ev)
			mu.Unlock()
		}
		srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			var envelope struct {
				Action string `json:"action"`
			}
			_ = json.NewDecoder(r.Body).Decode(&envelope)
			switch envelope.Action {
			case internalauth.ActionGangReport:
				reportCalls.Add(1)
				code := int(reportStatus.Load())
				if code == 0 {
					code = http.StatusOK
				}
				if code != http.StatusOK {
					record(fmt.Sprintf("gang-report:%d", code))
					w.WriteHeader(code)
					_ = json.NewEncoder(w).Encode(gang.RPCResponse{Error: http.StatusText(code)})
					return
				}
				record("gang-report:200")
				_ = json.NewEncoder(w).Encode(gang.RPCResponse{OK: true})
			case internalauth.ActionDeleteFixedIdentityPod:
				record("delete-fixed-identity-pod")
				_ = json.NewEncoder(w).Encode(internalauth.AgentActionResponse{OK: true})
			default:
				record("action:" + envelope.Action)
				_ = json.NewEncoder(w).Encode(internalauth.AgentActionResponse{OK: true})
			}
		}))
		t.Cleanup(srv.Close)
		httpClient := srv.Client()
		httpClient.Transport = gangDeleteCtxRoundTripper{
			base: httpClient.Transport,
			onDo: func(r *http.Request) {
				if r.GetBody == nil {
					return
				}
				rc, err := r.GetBody()
				if err != nil {
					return
				}
				defer rc.Close()
				body, _ := io.ReadAll(rc)
				if !strings.Contains(string(body), internalauth.ActionDeleteFixedIdentityPod) {
					return
				}
				dl, ok := r.Context().Deadline()
				var rem time.Duration
				if ok {
					rem = time.Until(dl)
				}
				mu.Lock()
				delCtxObs = append(delCtxObs, deleteCtxObservation{
					err:         r.Context().Err(),
					hasDeadline: ok,
					remaining:   rem,
				})
				mu.Unlock()
			},
		}

		anns := map[string]string{
			"hibernaut.gke.io/injected": "true",
		}
		if gangPod {
			anns[gang.AnnGangID] = "gang-lws-0"
			anns[gang.AnnGangIndex] = "0"
			anns[gang.AnnGangSize] = "2"
			anns[gang.AnnGangVIP] = "198.18.0.1"
			anns[gang.AnnGangGen] = "3"
		}
		pod := &corev1.Pod{
			ObjectMeta: metav1.ObjectMeta{
				Name:        "run-0",
				Namespace:   "default",
				UID:         "uid-run-0",
				Labels:      map[string]string{labelEnabled: "true", workload.LabelAllowStatefulSet: "true"},
				Annotations: anns,
				OwnerReferences: []metav1.OwnerReference{{
					APIVersion: "apps/v1", Kind: workload.KindStatefulSet, Name: "run", UID: "sts-run",
					Controller: ptr.To(true), BlockOwnerDeletion: ptr.To(true),
				}},
			},
		}
		sm := &unstructured.Unstructured{Object: map[string]any{
			"apiVersion": "hibernaut.gke.io/v1alpha1",
			"kind":       "Hibernaut",
			"metadata":   map[string]any{"name": "sts-run-0", "namespace": "default"},
			"status": map[string]any{
				"phase":                "Snapshotting",
				"activePod":            "run-0",
				"activePodUID":         "uid-run-0",
				"inProgressSnapshotID": "snap-g3",
				"currentNode":          "node-0",
			},
		}}
		dyn := dynamicfake.NewSimpleDynamicClientWithCustomListKinds(runtime.NewScheme(), listKinds, sm)
		dyn.PrependReactor("update", "hibernauts", func(action k8stesting.Action) (bool, runtime.Object, error) {
			upd, ok := action.(k8stesting.UpdateAction)
			if !ok {
				return false, nil, nil
			}
			uObj, ok := upd.GetObject().(*unstructured.Unstructured)
			if !ok {
				return false, nil, nil
			}
			lastID, _, _ := unstructured.NestedString(uObj.Object, "status", "lastSnapshotID")
			if lastID == "snap-g3" {
				record("status-promoted")
			}
			return false, nil, nil
		})
		tokFile := filepath.Join(t.TempDir(), "sa-token")
		if err := os.WriteFile(tokFile, []byte("fake-jwt"), 0o600); err != nil {
			t.Fatal(err)
		}
		agent := &HibernautAgent{
			cfg:                        &types.AgentConfig{NodeName: "node-0", Storage: types.StorageSpec{BasePath: t.TempDir()}},
			nodeName:                   "node-0",
			clientset:                  k8sfake.NewSimpleClientset(pod),
			dynClient:                  dyn,
			controllerServiceURL:       srv.URL,
			customControllerHTTPClient: httpClient,
			saTokenPath:                tokFile,
			log:                        logr.Discard(),
		}
		var sess *gangCutSession
		if gangPod {
			ident, ok := parsePodGangIdentity(pod)
			if !ok {
				t.Fatal("parsePodGangIdentity failed")
			}
			st, err := newGangPodState(pod, ident)
			if err != nil {
				t.Fatal(err)
			}
			mgr := &gangManager{agent: agent, podsRootFD: -1, pods: map[string]*gangPodState{string(pod.UID): st}}
			agent.gangMgr = mgr
			sess = &gangCutSession{mgr: mgr, st: st, pod: pod, cutGen: 3, done: make(chan struct{})}
		}
		snapshot := func() []string {
			mu.Lock()
			defer mu.Unlock()
			return append([]string(nil), events...)
		}
		deleteCtxs := func() []deleteCtxObservation {
			mu.Lock()
			defer mu.Unlock()
			return append([]deleteCtxObservation(nil), delCtxObs...)
		}
		return agent, pod, sess, snapshot, &reportCalls, deleteCtxs
	}

	if gangFinishCommittedBeforeDeleteTimeout != 10*time.Second {
		t.Fatalf("expected default pre-delete FinishCommitted timeout 10s, got %v", gangFinishCommittedBeforeDeleteTimeout)
	}
	var nilSess *gangCutSession
	if c, term := nilSess.FinishCommitted(ctx, "snap-g3"); !c || !term {
		t.Fatalf("expected nil session FinishCommitted=(true, true), got (%v, %v)", c, term)
	}
	if c, term := (&gangCutSession{}).FinishCommitted(ctx, "snap-g3"); !c || !term {
		t.Fatalf("expected cutGen=0 FinishCommitted=(true, true), got (%v, %v)", c, term)
	}

	t.Run("gang_fixed_identity_reports_committed_before_delete_without_duplicate", func(t *testing.T) {
		var status atomic.Int32
		status.Store(http.StatusOK)
		agent, pod, sess, snapshot, reportCalls, _ := newFixture(t, true, &status)
		var earlyPersisted atomic.Bool
		earlyPersisted.Store(true)
		earlyDone := make(chan struct{})
		close(earlyDone)

		deleteSkipped := agent.promoteCommittedCaptureWithBeforeDelete(ctx, pod, "snap-g3", "bkt-b", "", "", "", "", "trainer",
			time.Now().Add(-time.Second), 200*time.Millisecond, 1024, 10, "",
			captureIntent{shouldCapture: true, disownPod: true, postPhase: "Migrating", reasonLabel: "SimulatedPreemption"},
			&earlyPersisted, earlyDone, gangBeforeDeleteHook(sess, "snap-g3"))
		if deleteSkipped {
			t.Fatal("expected deleteSkipped=false when FinishCommitted succeeded before delete")
		}
		committed, terminal := agent.finishGangCommittedCapture(ctx, ctx, sess, pod, "snap-g3", deleteSkipped)
		if !committed || !terminal {
			t.Fatalf("expected cached trailing FinishCommitted=(true, true), got (%v, %v)", committed, terminal)
		}

		got := snapshot()
		want := []string{"status-promoted", "gang-report:200", "delete-fixed-identity-pod"}
		if !reflect.DeepEqual(got, want) {
			t.Fatalf("unexpected ordering: got %v, want %v", got, want)
		}
		if reportCalls.Load() != 1 {
			t.Fatalf("expected trailing FinishCommitted to be a no-op (1 call total), got %d", reportCalls.Load())
		}
	})

	t.Run("pre_delete_timeout_skips_delete_until_trailing_retry_succeeds", func(t *testing.T) {
		origTimeout := gangFinishCommittedBeforeDeleteTimeout
		origDelay := gangCommitRetryBaseDelay
		gangFinishCommittedBeforeDeleteTimeout = 45 * time.Millisecond
		gangCommitRetryBaseDelay = 10 * time.Millisecond
		t.Cleanup(func() {
			gangFinishCommittedBeforeDeleteTimeout = origTimeout
			gangCommitRetryBaseDelay = origDelay
		})

		var status atomic.Int32
		status.Store(http.StatusServiceUnavailable)
		agent, pod, sess, snapshot, _, _ := newFixture(t, true, &status)
		var earlyPersisted atomic.Bool
		earlyPersisted.Store(true)
		earlyDone := make(chan struct{})
		close(earlyDone)

		commitCtx, cancel := context.WithTimeout(ctx, 2*time.Second)
		defer cancel()
		deleteSkipped := agent.promoteCommittedCaptureWithBeforeDelete(commitCtx, pod, "snap-g3", "bkt-b", "", "", "", "", "trainer",
			time.Now().Add(-time.Second), 200*time.Millisecond, 1024, 10, "",
			captureIntent{shouldCapture: true, disownPod: true, postPhase: "Migrating", reasonLabel: "SimulatedPreemption"},
			&earlyPersisted, earlyDone, gangBeforeDeleteHook(sess, "snap-g3"))
		if !deleteSkipped {
			t.Fatal("expected deleteSkipped=true when pre-delete FinishCommitted timed out")
		}
		if sess.finished {
			t.Fatal("expected sess.finished=false after transient timeout")
		}
		for _, ev := range snapshot() {
			if ev == "delete-fixed-identity-pod" {
				t.Fatalf("expected pod delete skipped while commit unconfirmed, got %v", snapshot())
			}
		}

		status.Store(http.StatusOK)
		committed, terminal := agent.finishGangCommittedCapture(ctx, commitCtx, sess, pod, "snap-g3", deleteSkipped)
		if !committed || !terminal {
			t.Fatalf("expected trailing FinishCommitted retry=(true, true), got (%v, %v)", committed, terminal)
		}
		got := snapshot()
		okIdx := -1
		delCount := 0
		delIdx := -1
		for i, ev := range got {
			if ev == "gang-report:200" && okIdx == -1 {
				okIdx = i
			}
			if ev == "delete-fixed-identity-pod" {
				delCount++
				if delIdx == -1 {
					delIdx = i
				}
			}
		}
		if okIdx <= 0 || delIdx <= okIdx || delCount != 1 {
			t.Fatalf("expected 503 retries -> trailing 200 -> single delete, got %v", got)
		}
	})

	t.Run("terminal_403_and_409_return_false_terminal_and_delete_immediately", func(t *testing.T) {
		for _, code := range []int32{http.StatusForbidden, http.StatusConflict} {
			var status atomic.Int32
			status.Store(code)
			agent, pod, sess, snapshot, reportCalls, _ := newFixture(t, true, &status)
			var earlyPersisted atomic.Bool
			earlyPersisted.Store(true)
			earlyDone := make(chan struct{})
			close(earlyDone)

			commitCtx, cancel := context.WithTimeout(ctx, 2*time.Second)
			deleteSkipped := agent.promoteCommittedCaptureWithBeforeDelete(commitCtx, pod, "snap-g3", "bkt-b", "", "", "", "", "trainer",
				time.Now().Add(-time.Second), 200*time.Millisecond, 1024, 10, "",
				captureIntent{shouldCapture: true, disownPod: true, postPhase: "Migrating", reasonLabel: "SimulatedPreemption"},
				&earlyPersisted, earlyDone, gangBeforeDeleteHook(sess, "snap-g3"))
			committed, terminal := agent.finishGangCommittedCapture(ctx, commitCtx, sess, pod, "snap-g3", deleteSkipped)
			cancel()
			if deleteSkipped {
				t.Fatalf("code=%d: expected deleteSkipped=false on terminal rejection", code)
			}
			if committed || !terminal {
				t.Fatalf("code=%d: expected FinishCommitted=(false, true), got (%v, %v)", code, committed, terminal)
			}
			if reportCalls.Load() != 1 {
				t.Fatalf("code=%d: expected terminal status cached with 1 total RPC, got %d", code, reportCalls.Load())
			}
			want := []string{"status-promoted", fmt.Sprintf("gang-report:%d", code), "delete-fixed-identity-pod"}
			if got := snapshot(); !reflect.DeepEqual(got, want) {
				t.Fatalf("code=%d: unexpected ordering: got %v, want %v", code, got, want)
			}
		}
	})

	t.Run("sustained_transient_timeout_deletes_unconditionally_with_fresh_ctx", func(t *testing.T) {
		origTimeout := gangFinishCommittedBeforeDeleteTimeout
		origDelay := gangCommitRetryBaseDelay
		gangFinishCommittedBeforeDeleteTimeout = 40 * time.Millisecond
		gangCommitRetryBaseDelay = 10 * time.Millisecond
		t.Cleanup(func() {
			gangFinishCommittedBeforeDeleteTimeout = origTimeout
			gangCommitRetryBaseDelay = origDelay
		})

		var status atomic.Int32
		status.Store(http.StatusServiceUnavailable)
		agent, pod, sess, snapshot, _, deleteCtxs := newFixture(t, true, &status)
		var earlyPersisted atomic.Bool
		earlyPersisted.Store(true)
		earlyDone := make(chan struct{})
		close(earlyDone)

		parentCtx, cancelParent := context.WithCancel(ctx)
		cancelParent()
		commitCtx, cancelCommit := context.WithTimeout(ctx, 75*time.Millisecond)
		defer cancelCommit()
		deleteSkipped := agent.promoteCommittedCaptureWithBeforeDelete(commitCtx, pod, "snap-g3", "bkt-b", "", "", "", "", "trainer",
			time.Now().Add(-time.Second), 200*time.Millisecond, 1024, 10, "",
			captureIntent{shouldCapture: true, disownPod: true, postPhase: "Migrating", reasonLabel: "SimulatedPreemption"},
			&earlyPersisted, earlyDone, gangBeforeDeleteHook(sess, "snap-g3"))
		if !deleteSkipped {
			t.Fatal("expected deleteSkipped=true after transient pre-delete timeout")
		}
		if len(deleteCtxs()) != 0 {
			t.Fatalf("expected no delete before trailing FinishCommitted, got %v", snapshot())
		}

		committed, terminal := agent.finishGangCommittedCapture(parentCtx, commitCtx, sess, pod, "snap-g3", deleteSkipped)
		if committed || terminal {
			t.Fatalf("expected trailing FinishCommitted=(false, false) on sustained 503, got (%v, %v)", committed, terminal)
		}
		if sess.finished {
			t.Fatal("expected sess.finished=false after sustained transient timeout")
		}
		if commitCtx.Err() == nil {
			t.Fatal("expected commitCtx to be expired after trailing FinishCommitted")
		}
		obs := deleteCtxs()
		if len(obs) != 1 || obs[0].err != nil || !obs[0].hasDeadline || obs[0].remaining <= 5*time.Second {
			t.Fatalf("expected single delete with fresh non-expired context, got obs=%+v events=%v", obs, snapshot())
		}
	})

	t.Run("immediate_delete_uses_fresh_ctx_when_before_delete_exhausts_deadline", func(t *testing.T) {
		var status atomic.Int32
		agent, pod, _, snapshot, _, deleteCtxs := newFixture(t, true, &status)
		var earlyPersisted atomic.Bool
		earlyPersisted.Store(true)
		earlyDone := make(chan struct{})
		close(earlyDone)

		commitCtx, cancelCommit := context.WithTimeout(ctx, 25*time.Millisecond)
		defer cancelCommit()
		deleteSkipped := agent.promoteCommittedCaptureWithBeforeDelete(commitCtx, pod, "snap-g3", "bkt-b", "", "", "", "", "trainer",
			time.Now().Add(-time.Second), 200*time.Millisecond, 1024, 10, "",
			captureIntent{shouldCapture: true, disownPod: true, postPhase: "Migrating", reasonLabel: "SimulatedPreemption"},
			&earlyPersisted, earlyDone, func(hookCtx context.Context) bool {
				<-hookCtx.Done()
				return true
			})
		if deleteSkipped {
			t.Fatal("expected deleteSkipped=false when beforeDelete returned true")
		}
		obs := deleteCtxs()
		if len(obs) != 1 || obs[0].err != nil || !obs[0].hasDeadline || obs[0].remaining <= 5*time.Second {
			t.Fatalf("expected immediate delete with fresh non-expired context, got obs=%+v events=%v", obs, snapshot())
		}
	})

	t.Run("single_node_promote_unchanged_without_gang_report", func(t *testing.T) {
		var status atomic.Int32
		agent, pod, _, snapshot, reportCalls, _ := newFixture(t, false, &status)
		var earlyPersisted atomic.Bool
		earlyPersisted.Store(true)
		earlyDone := make(chan struct{})
		close(earlyDone)

		agent.promoteCommittedCaptureWithEarlyStatus(ctx, pod, "snap-g3", "bkt-b", "", "", "", "", "trainer",
			time.Now().Add(-time.Second), 200*time.Millisecond, 1024, 10, "",
			captureIntent{shouldCapture: true, disownPod: true, postPhase: "Migrating", reasonLabel: "SimulatedPreemption"},
			&earlyPersisted, earlyDone)

		got := snapshot()
		want := []string{"status-promoted", "delete-fixed-identity-pod"}
		if !reflect.DeepEqual(got, want) {
			t.Fatalf("unexpected single-node ordering: got %v, want %v", got, want)
		}
		if reportCalls.Load() != 0 {
			t.Fatalf("expected 0 gang-report calls for single-node pod, got %d", reportCalls.Load())
		}
	})
}

func TestCaptureLWSWorkerDeletingSTSDuringActiveGangCut(t *testing.T) {
	ctx := context.Background()
	now := metav1.Now()
	listKinds := map[schema.GroupVersionResource]string{
		hibernautGVR: "HibernautList",
	}
	mustMarshalDir := func(d gang.Directive) string {
		raw, err := json.Marshal(d)
		if err != nil {
			t.Fatal(err)
		}
		return string(raw)
	}
	makeEnv := func(workerSTS, leaderSTS *appsv1.StatefulSet, sm *unstructured.Unstructured, cachedDir, podDir *gang.Directive, gangPod bool, leaderPodMode bool) (*HibernautAgent, *corev1.Pod) {
		t.Helper()
		podName := "run-0-1"
		stsName := "run-0"
		smName := "sts-run-0-1"
		if leaderPodMode {
			podName = "run-0"
			stsName = "run"
			smName = "sts-run-0"
		}
		anns := map[string]string{
			"hibernaut.gke.io/injected":      "true",
			workload.AnnotationMigrationName: smName,
		}
		if gangPod {
			anns[gang.AnnGangID] = "gang-lws-0"
			anns[gang.AnnGangIndex] = "1"
			if leaderPodMode {
				anns[gang.AnnGangIndex] = "0"
			}
			anns[gang.AnnGangSize] = "2"
			anns[gang.AnnGangVIP] = "198.18.0.2"
			anns[gang.AnnGangGen] = "3"
		}
		if podDir != nil {
			anns[gang.AnnGangDirective] = mustMarshalDir(*podDir)
		}
		labels := map[string]string{
			labelEnabled:                   "true",
			workload.LabelAllowStatefulSet: "true",
		}
		if gangPod {
			labels[workload.LabelLWSName] = "run"
			labels[workload.LabelLWSGroupIndex] = "0"
		}
		pod := &corev1.Pod{
			ObjectMeta: metav1.ObjectMeta{
				Name:              podName,
				Namespace:         "ml",
				UID:               "uid-w1",
				DeletionTimestamp: &now,
				Labels:            labels,
				Annotations:       anns,
				OwnerReferences: []metav1.OwnerReference{{
					APIVersion: "apps/v1", Kind: workload.KindStatefulSet, Name: stsName, UID: "sts-uid",
					Controller: ptr.To(true), BlockOwnerDeletion: ptr.To(true),
				}},
			},
			Status: corev1.PodStatus{Phase: corev1.PodRunning},
		}
		objs := []runtime.Object{pod}
		if workerSTS != nil {
			objs = append(objs, workerSTS)
		}
		if leaderSTS != nil {
			objs = append(objs, leaderSTS)
		}
		var dynObjs []runtime.Object
		if sm != nil {
			dynObjs = append(dynObjs, sm)
		}
		agent := &HibernautAgent{
			cfg:       &types.AgentConfig{NodeName: "node-1"},
			nodeName:  "node-1",
			clientset: k8sfake.NewSimpleClientset(objs...),
			dynClient: dynamicfake.NewSimpleDynamicClientWithCustomListKinds(runtime.NewScheme(), listKinds, dynObjs...),
			log:       logr.Discard(),
		}
		if gangPod {
			ident, _ := parsePodGangIdentity(pod)
			st, err := newGangPodState(pod, ident)
			if err != nil {
				t.Fatal(err)
			}
			st.directive = cachedDir
			agent.gangMgr = &gangManager{agent: agent, podsRootFD: -1, pods: map[string]*gangPodState{string(pod.UID): st}}
		}
		return agent, pod
	}
	baseWorkerSTS := func() *appsv1.StatefulSet {
		return &appsv1.StatefulSet{
			ObjectMeta: metav1.ObjectMeta{Name: "run-0", Namespace: "ml", UID: "sts-uid", DeletionTimestamp: &now},
			Spec:       appsv1.StatefulSetSpec{Replicas: ptr.To(int32(1))},
		}
	}
	baseLeaderSTS := func(lwsUID string, deleting bool) *appsv1.StatefulSet {
		sts := &appsv1.StatefulSet{
			ObjectMeta: metav1.ObjectMeta{
				Name: "run", Namespace: "ml", UID: "lsts-uid",
				OwnerReferences: []metav1.OwnerReference{{
					APIVersion: "leaderworkerset.x-k8s.io/v1", Kind: workload.KindLWS, Name: "run",
					UID: k8stypesUID(lwsUID), Controller: ptr.To(true),
				}},
			},
			Spec: appsv1.StatefulSetSpec{Replicas: ptr.To(int32(1))},
		}
		if deleting {
			sts.DeletionTimestamp = &now
		}
		return sts
	}
	baseSM := func(deleting bool) *unstructured.Unstructured {
		metaObj := map[string]any{
			"name":      "sts-run-0-1",
			"namespace": "ml",
			"ownerReferences": []any{map[string]any{
				"apiVersion": "leaderworkerset.x-k8s.io/v1",
				"kind":       workload.KindLWS,
				"name":       "run",
				"uid":        "lws-1",
				"controller": true,
			}},
		}
		if deleting {
			metaObj["deletionTimestamp"] = now.UTC().Format(time.RFC3339)
		}
		return &unstructured.Unstructured{Object: map[string]any{
			"apiVersion": "hibernaut.gke.io/v1alpha1",
			"kind":       "Hibernaut",
			"metadata":   metaObj,
			"status":     map[string]any{"phase": "Running"},
		}}
	}
	quiescing := &gang.Directive{V: gang.DirectiveVersion, Gang: "gang-lws-0", Gen: 3, Rev: 2, Phase: gang.PhaseQuiescing}
	cuttingCap := &gang.Directive{V: gang.DirectiveVersion, Gang: "gang-lws-0", Gen: 3, Rev: 4, Phase: gang.PhaseCutting, Capture: true}
	running := &gang.Directive{V: gang.DirectiveVersion, Gang: "gang-lws-0", Gen: 3, Rev: 1, Phase: gang.PhaseRunning}

	// Deleting workerSTS during active cut captures into Suspended.
	a, p := makeEnv(baseWorkerSTS(), baseLeaderSTS("lws-1", false), baseSM(false), quiescing, nil, true, false)
	if got := a.classifyCaptureIntent(ctx, p, "KubeletPreStopHook"); !got.shouldCapture || got.postPhase != "Suspended" || !got.isKueueSuspend || got.disownPod {
		t.Fatalf("expected Suspended capture on deleting workerSTS during active cut, got %+v", got)
	}

	// Deleting workerSTS scaled to 0 during active cut still captures.
	zeroSTS := baseWorkerSTS()
	zeroSTS.Spec.Replicas = ptr.To(int32(0))
	a, p = makeEnv(zeroSTS, baseLeaderSTS("lws-1", false), baseSM(false), quiescing, nil, true, false)
	if got := a.classifyCaptureIntent(ctx, p, "KubeletPreStopHook"); !got.shouldCapture || got.postPhase != "Suspended" {
		t.Fatalf("expected capture on deleting replicas=0 workerSTS during active cut, got %+v", got)
	}

	// Already-GC'd workerSTS (NotFound) during active cut still captures.
	a, p = makeEnv(nil, baseLeaderSTS("lws-1", false), baseSM(false), quiescing, nil, true, false)
	if got := a.classifyCaptureIntent(ctx, p, "KubeletPreStopHook"); !got.shouldCapture || got.postPhase != "Suspended" {
		t.Fatalf("expected capture on NotFound workerSTS during active cut, got %+v", got)
	}

	// Fresher pod annotation overrides stale cached directive; older annotation does not.
	a, p = makeEnv(baseWorkerSTS(), baseLeaderSTS("lws-1", false), baseSM(false), quiescing, cuttingCap, true, false)
	if got := a.classifyCaptureIntent(ctx, p, "KubeletPreStopHook"); !got.shouldCapture || got.reasonLabel != "GangEscalation" {
		t.Fatalf("expected fresher pod directive to trigger GangEscalation, got %+v", got)
	}
	a, p = makeEnv(baseWorkerSTS(), baseLeaderSTS("lws-1", false), baseSM(false), quiescing, running, true, false)
	if d := a.gangMgr.directiveForPod(p); d == nil || d.Rev != 2 || d.Phase != gang.PhaseQuiescing {
		t.Fatalf("expected stale pod annotation ignored in favor of cached rev 2, got %+v", d)
	}

	// Leader STS scaled to 0 (suspend) still captures active group 0 worker.
	suspLeaderSTS := baseLeaderSTS("lws-1", false)
	suspLeaderSTS.Spec.Replicas = ptr.To(int32(0))
	a, p = makeEnv(baseWorkerSTS(), suspLeaderSTS, baseSM(false), quiescing, nil, true, false)
	if got := a.classifyCaptureIntent(ctx, p, "KubeletPreStopHook"); !got.shouldCapture || got.postPhase != "Suspended" {
		t.Fatalf("expected capture on leaderSTS replicas=0 suspend during active cut, got %+v", got)
	}

	// Negative cases: keep delete-skip intact.
	emptyUIDSM := baseSM(false)
	emptyUIDSM.Object["metadata"].(map[string]any)["ownerReferences"].([]any)[0].(map[string]any)["uid"] = ""
	purgeSTS := baseWorkerSTS()
	purgeSTS.Annotations = map[string]string{workload.AnnotationPurgeOnDelete: "true"}
	cases := []struct {
		name string
		w    *appsv1.StatefulSet
		l    *appsv1.StatefulSet
		sm   *unstructured.Unstructured
		dir  *gang.Directive
		gang bool
		ldr  bool
	}{
		{"leaderSTS_deleting", baseWorkerSTS(), baseLeaderSTS("lws-1", true), baseSM(false), quiescing, true, false},
		{"leaderSTS_missing", baseWorkerSTS(), nil, baseSM(false), quiescing, true, false},
		{"leaderSTS_uid_mismatch", baseWorkerSTS(), baseLeaderSTS("lws-other", false), baseSM(false), quiescing, true, false},
		{"sm_empty_lws_uid", baseWorkerSTS(), baseLeaderSTS("", false), emptyUIDSM, quiescing, true, false},
		{"sm_deleting", baseWorkerSTS(), baseLeaderSTS("lws-1", false), baseSM(true), quiescing, true, false},
		{"purge_on_delete", purgeSTS, baseLeaderSTS("lws-1", false), baseSM(false), quiescing, true, false},
		{"phase_running", baseWorkerSTS(), baseLeaderSTS("lws-1", false), baseSM(false), running, true, false},
		{"non_gang_sts", baseWorkerSTS(), nil, nil, nil, false, false},
		{"leader_pod_own_sts_deleting", nil, baseLeaderSTS("lws-1", true), baseSM(false), quiescing, true, true},
	}
	for _, tc := range cases {
		a, p = makeEnv(tc.w, tc.l, tc.sm, tc.dir, nil, tc.gang, tc.ldr)
		if got := a.classifyCaptureIntent(ctx, p, "KubeletPreStopHook"); got.shouldCapture {
			t.Fatalf("%s: expected shouldCapture=false, got %+v", tc.name, got)
		}
	}

	// Scaled-down multi-group worker (groupIdx=1 >= leaderSTS.replicas=1 with replicas > 0) skips capture.
	scaledWorkerSTS := baseWorkerSTS()
	scaledWorkerSTS.Name = "run-1"
	scaledSM := baseSM(false)
	scaledSM.SetName("sts-run-1-1")
	a, p = makeEnv(scaledWorkerSTS, baseLeaderSTS("lws-1", false), scaledSM, quiescing, nil, true, false)
	p.Name = "run-1-1"
	p.Labels[workload.LabelLWSGroupIndex] = "1"
	p.Annotations[workload.AnnotationMigrationName] = "sts-run-1-1"
	p.OwnerReferences[0].Name = "run-1"
	_, _ = a.clientset.CoreV1().Pods("ml").Create(ctx, p, metav1.CreateOptions{})
	if got := a.classifyCaptureIntent(ctx, p, "KubeletPreStopHook"); got.shouldCapture {
		t.Fatalf("scaled_down_group: expected shouldCapture=false, got %+v", got)
	}
}

func TestGangCutDefersNetNSCloseAndVerifyPluggedDiagnostics(t *testing.T) {
	pod := &corev1.Pod{
		ObjectMeta: metav1.ObjectMeta{
			Name: "run-0-3", Namespace: "ml", UID: "uid-w3",
			Annotations: map[string]string{
				gang.AnnGangID: "gang-lws-0", gang.AnnGangIndex: "3", gang.AnnGangSize: "4",
				gang.AnnGangVIP: "198.18.0.4", gang.AnnGangGen: "3",
			},
		},
	}
	ident, ok := parsePodGangIdentity(pod)
	if !ok {
		t.Fatal("parsePodGangIdentity failed")
	}
	st, err := newGangPodState(pod, ident)
	if err != nil {
		t.Fatal(err)
	}
	var cancelCalls atomic.Int32
	st.alignCancel = func() { cancelCalls.Add(1) }
	st.captureRefs = 2
	st.podIP = netip.MustParseAddr("10.0.0.4")
	st.plugged = true
	st.pluggedGen = 3
	st.directive = &gang.Directive{Gen: 3, Rev: 7, Phase: gang.PhaseCutting}

	tmpNS := filepath.Join(t.TempDir(), "fake-netns")
	if wErr := os.WriteFile(tmpNS, nil, 0o600); wErr != nil {
		t.Fatal(wErr)
	}
	openedNS, nsErr := dataplane.OpenPodNetNS(tmpNS, 0)
	if nsErr == nil {
		st.netns = openedNS
		t.Cleanup(func() { _ = openedNS.Close() })
	}

	mgr := &gangManager{podsRootFD: -1, pods: map[string]*gangPodState{string(pod.UID): st}}
	sess := &gangCutSession{mgr: mgr, st: st, pod: pod, cutGen: 3, done: make(chan struct{})}

	if err := sess.VerifyPlugged(context.Background()); nsErr == nil && err != nil {
		t.Fatalf("expected VerifyPlugged nil while plugged with netns open, got %v", err)
	} else if nsErr != nil {
		if err == nil || !strings.HasPrefix(err.Error(), "gang peers are not plugged for cut generation 3; refusing CRIU dump") ||
			!strings.Contains(err.Error(), "netnsNil=true plugged=true pluggedGen=3 deleted=false dirPhase=Cutting dirGen=3 dirRev=7") {
			t.Fatalf("unexpected VerifyPlugged diagnostic: %v", err)
		}
	}

	// onPodDelete during active capture detaches from mgr.pods but defers closeLocked until sess.Close.
	mgr.onPodDelete(pod)
	mgr.mu.Lock()
	_, stillIndexed := mgr.pods[string(pod.UID)]
	mgr.mu.Unlock()
	if stillIndexed {
		t.Fatal("expected onPodDelete to remove pod from mgr.pods")
	}
	if cancelCalls.Load() != 0 || !st.deleted || (nsErr == nil && st.netns == nil) {
		t.Fatalf("expected closeLocked deferred while captureRefs>0, cancelCalls=%d deleted=%v netnsNil=%v", cancelCalls.Load(), st.deleted, st.netns == nil)
	}
	if err := mgr.ensurePodDataplaneAndCmd(context.Background(), st, pod, false); err == nil || !strings.Contains(err.Error(), "state deleted") {
		t.Fatalf("expected ensurePodDataplaneAndCmd to reject deleted state, got %v", err)
	}
	if nsErr == nil {
		if err := sess.VerifyPlugged(context.Background()); err != nil {
			t.Fatalf("expected VerifyPlugged to keep succeeding before sess.Close, got %v", err)
		}
		st.plugged = false
		if err := sess.VerifyPlugged(context.Background()); err == nil || !strings.Contains(err.Error(), "netnsNil=false plugged=false pluggedGen=3 deleted=true dirPhase=Cutting dirGen=3 dirRev=7") {
			t.Fatalf("expected plugged=false diagnostic, got %v", err)
		}
		st.plugged = true
		st.pluggedGen = 2
		if err := sess.VerifyPlugged(context.Background()); err == nil || !strings.Contains(err.Error(), "netnsNil=false plugged=true pluggedGen=2 deleted=true") {
			t.Fatalf("expected pluggedGen mismatch diagnostic, got %v", err)
		}
	}

	// Double Close decrements captureRefs only once (no underflow); closeLocked waits for sess.run's ref.
	sess.Close()
	sess.Close()
	if cancelCalls.Load() != 0 || st.captureRefs != 1 || (nsErr == nil && st.netns == nil) {
		t.Fatalf("expected double Close to leave run ref=1 without closing, cancelCalls=%d refs=%d netnsNil=%v", cancelCalls.Load(), st.captureRefs, st.netns == nil)
	}
	st.releaseCaptureRef()
	if cancelCalls.Load() != 1 || st.captureRefs != 0 || st.netns != nil {
		t.Fatalf("expected closeLocked once final ref dropped, cancelCalls=%d refs=%d netnsNil=%v", cancelCalls.Load(), st.captureRefs, st.netns == nil)
	}
	if err := mgr.ensurePodDataplaneAndCmd(context.Background(), st, pod, false); err == nil || !strings.Contains(err.Error(), "state deleted") {
		t.Fatalf("expected ensurePodDataplaneAndCmd to stay closed after final release, got %v", err)
	}
	if err := sess.VerifyPlugged(context.Background()); err == nil || !strings.Contains(err.Error(), "netnsNil=true") || !strings.Contains(err.Error(), "deleted=true") {
		t.Fatalf("expected VerifyPlugged failure with netnsNil=true deleted=true after Close, got %v", err)
	}

	// Inactive pod closes immediately on onPodDelete.
	stIdle, _ := newGangPodState(pod, ident)
	var idleCanceled atomic.Int32
	stIdle.alignCancel = func() { idleCanceled.Add(1) }
	mgr.pods[string(pod.UID)] = stIdle
	mgr.onPodDelete(pod)
	if idleCanceled.Load() != 1 {
		t.Fatalf("expected immediate closeLocked when captureRefs=0, got %d", idleCanceled.Load())
	}

	// If onPodDelete fires before captureRefs is incremented, Close still runs closeLocked without leaking or underflowing.
	stRace, _ := newGangPodState(pod, ident)
	var raceCanceled atomic.Int32
	mgr.pods[string(pod.UID)] = stRace
	mgr.onPodDelete(pod)
	stRace.alignCancel = func() { raceCanceled.Add(1) }
	stRace.captureRefs = 1
	raceSess := &gangCutSession{mgr: mgr, st: stRace, pod: pod, cutGen: 3, done: make(chan struct{})}
	raceSess.Close()
	raceSess.Close()
	if raceCanceled.Load() != 1 || stRace.captureRefs != 0 {
		t.Fatalf("expected Close to clean up state deleted before ref acquire without underflow, calls=%d refs=%d", raceCanceled.Load(), stRace.captureRefs)
	}
}
