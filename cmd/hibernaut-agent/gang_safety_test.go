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
	"fmt"
	"go/ast"
	"go/parser"
	"go/token"
	"net/http"
	"net/http/httptest"
	"net/netip"
	"os"
	"path/filepath"
	"slices"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/go-logr/logr"
	specs "github.com/opencontainers/runtime-spec/specs-go"
	"golang.org/x/sys/unix"
	appsv1 "k8s.io/api/apps/v1"
	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/api/resource"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/runtime/schema"
	dynamicfake "k8s.io/client-go/dynamic/fake"
	k8sfake "k8s.io/client-go/kubernetes/fake"
	"k8s.io/utils/ptr"

	"github.com/ai-dynamo/snapshot/agent/pkg/nsmount"
	"github.com/ai-dynamo/snapshot/agent/pkg/types"
	"github.com/ai-dynamo/snapshot/api/compat"
	"github.com/gke-labs/hibernaut/pkg/gang"
	"github.com/gke-labs/hibernaut/pkg/gang/dataplane"
	"github.com/gke-labs/hibernaut/pkg/gang/gate"
	"github.com/gke-labs/hibernaut/pkg/gcsstore"
	"github.com/gke-labs/hibernaut/pkg/internalauth"
	"github.com/gke-labs/hibernaut/pkg/workload"
)

func openTestDummyNetNS(t *testing.T) *dataplane.NetNS {
	t.Helper()
	dir := t.TempDir()
	p := filepath.Join(dir, "dummy-netns")
	hostP := filepath.Join(dir, "dummy-host-netns")
	if err := os.WriteFile(p, []byte("ns"), 0o600); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(hostP, []byte("host"), 0o600); err != nil {
		t.Fatal(err)
	}
	ns, err := dataplane.OpenPodNetNSWithHost(p, 0, dir, hostP)
	if err != nil {
		t.Fatalf("OpenPodNetNSWithHost: %v", err)
	}
	t.Cleanup(func() { _ = ns.Close() })
	return ns
}

func openTestCmdPage(t *testing.T) *gate.CmdPage {
	t.Helper()
	dir := t.TempDir()
	fd, err := unix.Open(dir, unix.O_RDONLY|unix.O_DIRECTORY|unix.O_CLOEXEC, 0)
	if err != nil {
		t.Fatalf("open dir: %v", err)
	}
	defer func() { _ = unix.Close(fd) }()
	cp, err := gate.OpenCmdPageInDir(fd, uint32(os.Getuid()), &gate.Command{Mode: gate.ModeHold, Gen: 1})
	if err != nil {
		t.Fatalf("OpenCmdPageInDir: %v", err)
	}
	t.Cleanup(func() { _ = cp.Close() })
	return cp
}

type recordingLogSink struct {
	mu   sync.Mutex
	msgs []string
}

func (s *recordingLogSink) Init(logr.RuntimeInfo) {}
func (s *recordingLogSink) Enabled(int) bool      { return true }
func (s *recordingLogSink) Info(_ int, msg string, _ ...any) {
	s.mu.Lock()
	s.msgs = append(s.msgs, msg)
	s.mu.Unlock()
}
func (s *recordingLogSink) Error(_ error, msg string, _ ...any) {
	s.mu.Lock()
	s.msgs = append(s.msgs, msg)
	s.mu.Unlock()
}
func (s *recordingLogSink) WithValues(...any) logr.LogSink { return s }
func (s *recordingLogSink) WithName(string) logr.LogSink   { return s }
func (s *recordingLogSink) snapshot() []string {
	s.mu.Lock()
	defer s.mu.Unlock()
	return append([]string(nil), s.msgs...)
}

func writeTestGangArtifact(t *testing.T, base, snapID, ctr string, pod *corev1.Pod, gm *types.GangManifest) {
	t.Helper()
	artDir, err := nsmount.ResolveArtifactPath(base, snapID, ctr)
	if err != nil {
		t.Fatalf("ResolveArtifactPath: %v", err)
	}
	if err := os.MkdirAll(artDir, 0o755); err != nil {
		t.Fatal(err)
	}
	m := &types.CheckpointManifest{
		Artifact:            types.ArtifactManifest{ContentUID: snapID, ContainerName: ctr},
		SecurityFingerprint: workload.ComputePodSecurityFingerprint(&pod.Spec),
		Gang:                gm,
	}
	if err := types.WriteManifest(artDir, m); err != nil {
		t.Fatalf("WriteManifest: %v", err)
	}
}

func TestGangRestoreSessionHoldsCaptureRefAndGuardsNilCmdPage(t *testing.T) {
	ctx := context.Background()
	base := t.TempDir()
	pod := makeAgentTestGangPod("train-0")
	pod.UID = "u-restore-1"
	writeTestGangArtifact(t, base, "snap-r1", "trainer", pod, &types.GangManifest{
		ID: "g1", Gen: 1, VIPCIDR: gang.DefaultVIPCIDR, OwnVIP: "198.18.0.1",
	})

	newAgent := func() (*HibernautAgent, *gangManager) {
		a := &HibernautAgent{
			cfg:       &types.AgentConfig{Storage: types.StorageSpec{BasePath: base}, NodeName: "node-1"},
			clientset: k8sfake.NewSimpleClientset(),
			log:       logr.Discard(),
		}
		mgr := &gangManager{agent: a, podsRootFD: -1, pods: make(map[string]*gangPodState)}
		a.gangMgr = mgr
		return a, mgr
	}

	t.Run("holds_ref_across_delete_until_close", func(t *testing.T) {
		a, mgr := newAgent()
		ns := openTestDummyNetNS(t)
		cp := openTestCmdPage(t)
		mgr.ensureDataplaneFn = func(_ context.Context, st *gangPodState, _ *corev1.Pod, _ bool) error {
			st.mu.Lock()
			st.netns = ns
			st.cmdPage = cp
			st.uplink = dataplane.UplinkInfo{Name: "eth0", MTU: 1460}
			st.mu.Unlock()
			return nil
		}
		sess, err := a.gangBeforeRestore(ctx, pod, "snap-r1", "trainer")
		if err != nil || sess == nil {
			t.Fatalf("gangBeforeRestore: sess=%v err=%v", sess, err)
		}
		if sess.cmdIno == 0 {
			t.Fatal("expected non-zero cmdIno")
		}
		mgr.onPodDelete(pod)
		sess.st.mu.Lock()
		refs := sess.st.captureRefs
		stillHasNS := sess.st.netns != nil
		stillHasCmd := sess.st.cmdPage != nil
		sess.st.mu.Unlock()
		if refs != 1 || !stillHasNS || !stillHasCmd || ns.FD() < 0 {
			t.Fatalf("expected resources pinned during restore session: refs=%d ns=%v cmd=%v fd=%d", refs, stillHasNS, stillHasCmd, ns.FD())
		}
		sess.Close()
		sess.Close() // idempotent
		sess.st.mu.Lock()
		refs = sess.st.captureRefs
		stillHasNS = sess.st.netns != nil
		stillHasCmd = sess.st.cmdPage != nil
		active := sess.st.restoreActive
		sess.st.mu.Unlock()
		if refs != 0 || stillHasNS || stillHasCmd || active || ns.FD() != -1 {
			t.Fatalf("expected resources closed after Close(): refs=%d ns=%v cmd=%v active=%v fd=%d", refs, stillHasNS, stillHasCmd, active, ns.FD())
		}
	})

	t.Run("nil_cmdpage_or_delete_during_ensure_no_panic", func(t *testing.T) {
		a, mgr := newAgent()
		var seen *gangPodState
		mgr.ensureDataplaneFn = func(_ context.Context, st *gangPodState, p *corev1.Pod, _ bool) error {
			seen = st
			mgr.onPodDelete(p)
			return nil
		}
		sess, err := a.gangBeforeRestore(ctx, pod, "snap-r1", "trainer")
		if err == nil || sess != nil {
			t.Fatalf("expected error on deleted/nil cmdPage, got sess=%v err=%v", sess, err)
		}
		seen.mu.Lock()
		refs, active := seen.captureRefs, seen.restoreActive
		seen.mu.Unlock()
		if refs != 0 || active {
			t.Fatalf("expected ref released on error, got refs=%d active=%v", refs, active)
		}

		// Also verify nil cmdPage without deletion returns error cleanly.
		a2, mgr2 := newAgent()
		mgr2.ensureDataplaneFn = func(_ context.Context, st *gangPodState, _ *corev1.Pod, _ bool) error {
			seen = st
			return nil
		}
		if sess, err := a2.gangBeforeRestore(ctx, pod, "snap-r1", "trainer"); err == nil || sess != nil {
			t.Fatalf("expected error on nil cmdPage, got sess=%v err=%v", sess, err)
		}
		seen.mu.Lock()
		refs, active = seen.captureRefs, seen.restoreActive
		seen.mu.Unlock()
		if refs != 0 || active {
			t.Fatalf("expected ref released on nil cmdPage, got refs=%d active=%v", refs, active)
		}
	})
}

func TestMaybeStartPrimerHoldsCaptureRefAndCancelsOnDelete(t *testing.T) {
	pod := makeAgentTestGangPod("train-0")
	pod.UID = "u-primer"
	pod.Status.PodIP = "10.116.0.10"
	ident, ok := parsePodGangIdentity(pod)
	if !ok {
		t.Fatal("parsePodGangIdentity failed")
	}
	st, err := newGangPodState(pod, ident)
	if err != nil {
		t.Fatal(err)
	}
	ns := openTestDummyNetNS(t)
	st.netns = ns

	entered := make(chan struct{})
	canceled := make(chan struct{})
	release := make(chan struct{})
	a := &HibernautAgent{log: logr.Discard()}
	mgr := &gangManager{
		agent:      a,
		podsRootFD: -1,
		primerMode: gang.PrimerAuto,
		pods:       map[string]*gangPodState{string(pod.UID): st},
		monitorAndPrimeFn: func(pCtx context.Context, _ *dataplane.NetNS, _, _ netip.Addr, _ map[netip.Addr]netip.Addr, _ func() bool, _ func(netip.Addr, uint16, uint16)) error {
			close(entered)
			<-pCtx.Done()
			close(canceled)
			<-release
			return pCtx.Err()
		},
	}
	mgr.ciliumDetected.Store(true)
	dir := &gang.Directive{Gen: 2, Phase: gang.PhaseRunning, Peers: map[string]gang.PeerEntry{"1": {IP: "10.116.0.11"}}}

	mgr.maybeStartPrimer(context.Background(), st, dir)
	select {
	case <-entered:
	case <-time.After(2 * time.Second):
		t.Fatal("primer did not start")
	}

	mgr.onPodDelete(pod)
	select {
	case <-canceled:
	case <-time.After(2 * time.Second):
		t.Fatal("onPodDelete did not cancel running primer")
	}
	if ns.FD() < 0 {
		t.Fatal("expected NetNS to remain open while primer holds captureRef")
	}
	close(release)

	deadline := time.Now().Add(2 * time.Second)
	for time.Now().Before(deadline) {
		if ns.FD() == -1 {
			break
		}
		time.Sleep(5 * time.Millisecond)
	}
	if ns.FD() != -1 {
		t.Fatalf("expected NetNS closed after primer exited, fd=%d", ns.FD())
	}

	// Deleted state must not start a new primer.
	var called atomic.Bool
	mgr.monitorAndPrimeFn = func(context.Context, *dataplane.NetNS, netip.Addr, netip.Addr, map[netip.Addr]netip.Addr, func() bool, func(netip.Addr, uint16, uint16)) error {
		called.Store(true)
		return nil
	}
	mgr.maybeStartPrimer(context.Background(), st, dir)
	time.Sleep(20 * time.Millisecond)
	if called.Load() {
		t.Fatal("expected deleted state to skip starting primer")
	}
}

func TestAgentFailedGangCaptureRecoveredCommitAndNon404Defer(t *testing.T) {
	ctx := context.Background()
	listKinds := map[schema.GroupVersionResource]string{hibernautGVR: "HibernautList"}

	t.Run("recovered_commit_reports_committed_before_delete", func(t *testing.T) {
		var (
			mu    sync.Mutex
			order []string
		)
		record := func(ev string) {
			mu.Lock()
			order = append(order, ev)
			mu.Unlock()
		}
		ctrlSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			var env struct {
				Action string `json:"action"`
			}
			_ = json.NewDecoder(r.Body).Decode(&env)
			switch env.Action {
			case internalauth.ActionGangReport:
				record("gang-report")
				_ = json.NewEncoder(w).Encode(gang.RPCResponse{OK: true})
			case internalauth.ActionDeleteFixedIdentityPod:
				record("delete-pod")
				_ = json.NewEncoder(w).Encode(internalauth.AgentActionResponse{OK: true})
			default:
				_ = json.NewEncoder(w).Encode(internalauth.AgentActionResponse{OK: true})
			}
		}))
		defer ctrlSrv.Close()

		pod, _ := makeAgentGCDeferPodAndSM(true, true)
		pod.Annotations[gang.AnnGangGen] = "3"
		sm := &unstructured.Unstructured{Object: map[string]any{
			"apiVersion": "hibernaut.gke.io/v1alpha1",
			"kind":       "Hibernaut",
			"metadata":   map[string]any{"name": "sts-run-0", "namespace": "default"},
			"status": map[string]any{
				"phase":                "Snapshotting",
				"activePod":            "run-0",
				"activePodUID":         "uid-run-0",
				"inProgressSnapshotID": "snap-rec",
				"currentNode":          "node-0",
			},
		}}
		idxBytes, err := json.Marshal(gcsstore.SnapshotIndex{
			ContentUID:    "snap-rec",
			ContainerName: "trainer",
			Namespace:     "default",
			TotalBytes:    256,
			TotalChunks:   2,
			Files: []gcsstore.FileEntry{
				{RelPath: "manifest.yaml", Size: 128},
				{RelPath: "pstree.img", Size: 128},
			},
		})
		if err != nil {
			t.Fatal(err)
		}
		store, cli := newAgentDeleteFakeGCS(t, "bkt-a", map[string][]byte{
			"hibernaut/ns/default/snap-rec/trainer/gcs-index.json": idxBytes,
			"hibernaut/ns/default/snap-rec/chunk-0":                []byte("data"),
		}, 0)
		tokFile := filepath.Join(t.TempDir(), "sa-token")
		if err := os.WriteFile(tokFile, []byte("fake-jwt"), 0o600); err != nil {
			t.Fatal(err)
		}
		a := &HibernautAgent{
			cfg:                        &types.AgentConfig{NodeName: "node-0", Storage: types.StorageSpec{BasePath: t.TempDir()}},
			nodeName:                   "node-0",
			clientset:                  k8sfake.NewSimpleClientset(pod),
			dynClient:                  dynamicfake.NewSimpleDynamicClientWithCustomListKinds(runtime.NewScheme(), listKinds, sm),
			gcsClient:                  cli,
			controllerServiceURL:       ctrlSrv.URL,
			customControllerHTTPClient: ctrlSrv.Client(),
			saTokenPath:                tokFile,
			log:                        logr.Discard(),
		}
		ident, _ := parsePodGangIdentity(pod)
		st, err := newGangPodState(pod, ident)
		if err != nil {
			t.Fatal(err)
		}
		mgr := &gangManager{agent: a, podsRootFD: -1, pods: map[string]*gangPodState{string(pod.UID): st}}
		a.gangMgr = mgr
		cut := &gangCutSession{mgr: mgr, st: st, pod: pod, cutGen: 3}

		var earlyPersisted atomic.Bool
		earlyPersisted.Store(true)
		earlyDone := make(chan struct{})
		close(earlyDone)
		recovered := a.handleFailedCheckpointOrUploadWithGang(
			ctx, pod, "snap-rec", "bkt-a", "", "", "", "", "", "trainer", "",
			nil, true, time.Now().Add(-time.Second),
			captureIntent{shouldCapture: true, disownPod: true, postPhase: "Migrating", reasonLabel: "SimulatedPreemption"},
			errors.New("late finish rpc error"),
			&earlyPersisted, earlyDone, cut,
		)
		if !recovered {
			t.Fatal("expected recovered=true when gcs-index.json is committed")
		}
		if store.deleteCount() != 0 {
			t.Fatalf("expected 0 deletes on recovered commit, got %d", store.deleteCount())
		}
		mu.Lock()
		gotOrder := append([]string(nil), order...)
		mu.Unlock()
		repIdx := slices.Index(gotOrder, "gang-report")
		delIdx := slices.Index(gotOrder, "delete-pod")
		if repIdx < 0 || delIdx < 0 || repIdx > delIdx {
			t.Fatalf("expected gang-report before delete-pod, got %v", gotOrder)
		}
		if !cut.committed {
			t.Fatal("expected gangCut marked committed")
		}
	})

	t.Run("non_404_verify_errors_defer_gang_scratch_delete", func(t *testing.T) {
		badSigIdx, _ := json.Marshal(gcsstore.SnapshotIndex{
			ContentUID:    "snap-bad",
			ContainerName: "trainer",
			Namespace:     "default",
			TotalBytes:    128,
			TotalChunks:   2,
			HMACSHA256:    "deadbeef",
			Files: []gcsstore.FileEntry{
				{RelPath: "manifest.yaml", Size: 64},
				{RelPath: "pstree.img", Size: 64},
			},
		})
		for _, tc := range []struct {
			name        string
			status      int
			indexBody   []byte
			wantDeletes int
		}{
			{name: "http_403_defers", status: http.StatusForbidden, wantDeletes: 0},
			{name: "corrupt_index_defers", status: 0, indexBody: []byte("{bad"), wantDeletes: 0},
			{name: "bad_hmac_defers", status: 0, indexBody: badSigIdx, wantDeletes: 0},
			{name: "confirmed_404_deletes", status: http.StatusNotFound, wantDeletes: 1},
		} {
			t.Run(tc.name, func(t *testing.T) {
				pod, sm := makeAgentGCDeferPodAndSM(true, true)
				objs := map[string][]byte{"hibernaut/ns/default/snap-bad/chunk-0": []byte("partial")}
				if tc.indexBody != nil {
					objs["hibernaut/ns/default/snap-bad/trainer/gcs-index.json"] = tc.indexBody
				}
				store, cli := newAgentDeleteFakeGCS(t, "bkt-a", objs, tc.status)
				cli.ManifestHMACKey = []byte("0123456789abcdef0123456789abcdef")
				a := &HibernautAgent{
					cfg:       &types.AgentConfig{NodeName: "node-0", Storage: types.StorageSpec{BasePath: t.TempDir()}},
					nodeName:  "node-0",
					clientset: k8sfake.NewSimpleClientset(pod),
					dynClient: dynamicfake.NewSimpleDynamicClientWithCustomListKinds(runtime.NewScheme(), listKinds, sm),
					gcsClient: cli,
					log:       logr.Discard(),
				}
				var earlyPersisted atomic.Bool
				earlyPersisted.Store(true)
				earlyDone := make(chan struct{})
				close(earlyDone)
				recovered := a.handleFailedCheckpointOrUploadWithGang(
					ctx, pod, "snap-bad", "bkt-a", "snap-newer", "bkt-a", "", "", "", "trainer", "",
					nil, true, time.Now().Add(-time.Second),
					captureIntent{shouldCapture: true, postPhase: "Migrating", reasonLabel: "SimulatedPreemption"},
					errors.New("upload failed"),
					&earlyPersisted, earlyDone, nil,
				)
				if recovered {
					t.Fatal("expected recovered=false")
				}
				if got := store.deleteCount(); got != tc.wantDeletes {
					t.Fatalf("deletes = %d, want %d", got, tc.wantDeletes)
				}
			})
		}
	})

	t.Run("capture_sets_captureCommitted_on_both_recovered_sites", func(t *testing.T) {
		src, err := os.ReadFile("capture.go")
		if err != nil {
			t.Fatal(err)
		}
		text := string(src)
		if got := strings.Count(text, "if a.handleFailedCheckpointOrUploadWithGang("); got != 2 {
			t.Fatalf("expected 2 guarded handleFailedCheckpointOrUploadWithGang calls in capture.go, got %d", got)
		}
		if got := strings.Count(text, "captureCommitted = true"); got < 3 {
			t.Fatalf("expected captureCommitted = true at both recovery sites plus main commit, got %d", got)
		}
		if got := strings.Count(text, "withPostPersistOuterContext(failStatusCtx, ctx)"); got != 2 {
			t.Fatalf("expected 2 withPostPersistOuterContext(failStatusCtx, ctx) calls in capture.go, got %d", got)
		}
		if got := strings.Count(text, "gangCut.withDeadlineContext("); got != 2 {
			t.Fatalf("expected 2 gangCut.withDeadlineContext( calls in capture.go, got %d", got)
		}
		if got := strings.Count(text, "a.finishGangPostPersistCommit("); got != 1 {
			t.Fatalf("expected 1 a.finishGangPostPersistCommit( call in capture.go, got %d", got)
		}
	})
}

func TestGangRestoreAbortDetachesContextAndFailureOrdering(t *testing.T) {
	pod := makeAgentTestGangPod("train-0")
	pod.UID = "u-abort"
	ident, _ := parsePodGangIdentity(pod)
	st, err := newGangPodState(pod, ident)
	if err != nil {
		t.Fatal(err)
	}
	var (
		gotCtxErr   error
		gotHasDL    bool
		gotRem      time.Duration
		gotReq      gang.ReportRequest
		reportCount atomic.Int32
	)
	a := &HibernautAgent{log: logr.Discard()}
	mgr := &gangManager{
		agent:      a,
		podsRootFD: -1,
		pods:       map[string]*gangPodState{string(pod.UID): st},
		reportFn: func(rCtx context.Context, req gang.ReportRequest) (gang.RPCResponse, int, error) {
			reportCount.Add(1)
			gotCtxErr = rCtx.Err()
			dl, ok := rCtx.Deadline()
			gotHasDL = ok
			if ok {
				gotRem = time.Until(dl)
			}
			gotReq = req
			return gang.RPCResponse{OK: true}, http.StatusOK, nil
		},
	}
	a.gangMgr = mgr
	sess := &gangRestoreSession{
		mgr:      mgr,
		st:       st,
		pod:      pod,
		manifest: &types.GangManifest{ID: "g1", Gen: 4},
	}
	canceledCtx, cancel := context.WithCancel(context.Background())
	cancel()
	sess.AbortBeforeRestore(canceledCtx, "boom", false)
	if reportCount.Load() != 1 || gotCtxErr != nil || !gotHasDL || gotRem <= 0 || gotRem > 5*time.Second {
		t.Fatalf("expected detached ctx with <=5s deadline: count=%d err=%v hasDL=%v rem=%s", reportCount.Load(), gotCtxErr, gotHasDL, gotRem)
	}
	if gotReq.State != gang.MemberFailed || gotReq.SnapshotStillValid || gotReq.Gang.Gen != 4 {
		t.Fatalf("unexpected report request: %+v", gotReq)
	}

	// Verify terminal vs non-terminal attempt reporting through handlePreRestoreFailureWithGang.
	t.Setenv("HIBERNAUT_MAX_RESTORE_ATTEMPTS_PER_SNAPSHOT", "2")
	target, ok := resolvePodMigrationTarget(pod)
	if !ok {
		t.Fatal("resolvePodMigrationTarget failed")
	}
	listKinds := map[schema.GroupVersionResource]string{hibernautGVR: "HibernautList"}
	for _, tc := range []struct {
		prevAttempts int64
		wantValid    bool
	}{
		{prevAttempts: 0, wantValid: true},
		{prevAttempts: 1, wantValid: false},
	} {
		sm := &unstructured.Unstructured{Object: map[string]any{
			"apiVersion": "hibernaut.gke.io/v1alpha1",
			"kind":       "Hibernaut",
			"metadata":   map[string]any{"name": target.HibernautName, "namespace": "default"},
			"status":     map[string]any{"restoreAttempts": tc.prevAttempts, "lastSnapshotID": "snap-1"},
		}}
		a.cfg = &types.AgentConfig{NodeName: "node-0", Storage: types.StorageSpec{BasePath: t.TempDir()}}
		a.clientset = k8sfake.NewSimpleClientset(pod)
		a.dynClient = dynamicfake.NewSimpleDynamicClientWithCustomListKinds(runtime.NewScheme(), listKinds, sm)
		reportCount.Store(0)
		dlErr := errors.New("download interrupted")
		a.handlePreRestoreFailureWithGang(context.Background(), pod, "cid-1", "snap-1", "trainer", "1s", dlErr, fmt.Errorf("GCS download failed: %w", dlErr), false, true, false, false)
		if reportCount.Load() != 1 || gotReq.SnapshotStillValid != tc.wantValid {
			t.Fatalf("prevAttempts=%d: count=%d valid=%v want=%v", tc.prevAttempts, reportCount.Load(), gotReq.SnapshotStillValid, tc.wantValid)
		}
	}

	// Verify restore.go ordering: download failure uses handlePreRestoreFailureWithGang,
	// defer gangRestore.Close() is present, and kill + classify precede AbortBeforeRestore.
	raw, err := os.ReadFile("restore.go")
	if err != nil {
		t.Fatal(err)
	}
	src := string(raw)
	dlIdx := strings.Index(src, "if dlRes.err != nil {")
	if dlIdx < 0 {
		t.Fatal("missing dlRes.err block in restore.go")
	}
	dlBlock := src[dlIdx : dlIdx+600]
	if !strings.Contains(dlBlock, "a.handlePreRestoreFailureWithGang(") {
		t.Fatalf("expected dlRes.err block to call handlePreRestoreFailureWithGang, got:\n%s", dlBlock)
	}
	execIdx := strings.Index(src, "defer gangRestore.Close()")
	if execIdx < 0 {
		t.Fatal("missing defer gangRestore.Close() in restore.go")
	}
	post := src[execIdx:]
	kill1 := strings.Index(post, "enforcePostCRIUCgroupKillBackstop")
	kill2 := strings.Index(post, "killDeferredStoppedContainer")
	classify := strings.Index(post, "classifyRestoreFailure")
	term := strings.Index(post, "isGangRestoreAttemptTerminal")
	abort := strings.Index(post, "gangRestore.AbortBeforeRestore")
	if !(0 < kill1 && kill1 < kill2 && kill2 < classify && classify < term && term < abort) {
		t.Fatalf("unexpected restore.go failure ordering: kill1=%d kill2=%d classify=%d term=%d abort=%d",
			kill1, kill2, classify, term, abort)
	}
}

func TestApplyDirectiveErrorsDeferAckAndRetryWithBackoff(t *testing.T) {
	ctx := context.Background()
	pod := makeAgentTestGangPod("train-0")
	pod.UID = "u-dir"
	pod.Status.PodIP = "10.116.0.10"
	ident, _ := parsePodGangIdentity(pod)
	st, err := newGangPodState(pod, ident)
	if err != nil {
		t.Fatal(err)
	}
	ns := openTestDummyNetNS(t)
	cp := openTestCmdPage(t)
	st.netns = ns
	st.cmdPage = cp
	st.uplink = dataplane.UplinkInfo{Name: "eth0", MTU: 1460}

	var (
		failNFT       atomic.Bool
		failCmd       atomic.Bool
		openCmdWrites atomic.Int32
		mu            sync.Mutex
		reported      []gang.MemberState
	)
	sink := &recordingLogSink{}
	cs := k8sfake.NewSimpleClientset(pod)
	a := &HibernautAgent{nodeName: "node-0", clientset: cs, log: logr.New(sink)}
	mgr := &gangManager{
		agent:              a,
		podsRootFD:         -1,
		pods:               map[string]*gangPodState{string(pod.UID): st},
		directiveRetryBase: 10 * time.Millisecond,
		directiveRetryMax:  25 * time.Millisecond,
		readCountersFn: func(*dataplane.NetNS) (dataplane.CounterSnapshot, error) {
			return dataplane.CounterSnapshot{}, nil
		},
		applyRulesetFn: func(*dataplane.NetNS, *dataplane.RulesetPlan) (bool, error) {
			if failNFT.Load() {
				return false, errors.New("nft flush failed")
			}
			return false, nil
		},
		writeCmdPageFn: func(p *gate.CmdPage, mode uint32, gen, target, flags uint64) error {
			if failCmd.Load() {
				return errors.New("cmd write failed")
			}
			if mode == gate.ModeOpen {
				openCmdWrites.Add(1)
			}
			return p.Write(mode, gen, target, flags)
		},
		reportFn: func(_ context.Context, req gang.ReportRequest) (gang.RPCResponse, int, error) {
			mu.Lock()
			reported = append(reported, req.State)
			mu.Unlock()
			return gang.RPCResponse{OK: true}, http.StatusOK, nil
		},
	}
	t.Cleanup(func() { mgr.onPodDelete(pod) })

	waitReported := func(want gang.MemberState) {
		t.Helper()
		deadline := time.Now().Add(2 * time.Second)
		for time.Now().Before(deadline) {
			mu.Lock()
			has := slices.Contains(reported, want)
			mu.Unlock()
			if has {
				return
			}
			time.Sleep(5 * time.Millisecond)
		}
		t.Fatalf("timed out waiting for report %s", want)
	}

	// 1. New directive resets directiveApplied=false before early return on restoreActive.
	st.mu.Lock()
	st.directive = &gang.Directive{Gen: 1, Rev: 1, Phase: gang.PhaseRunning, Gate: gang.GateOpen}
	st.directiveApplied = true
	st.restoreActive = true
	st.mu.Unlock()
	mgr.applyDirective(ctx, st, &gang.Directive{Gen: 2, Rev: 1, Phase: gang.PhaseCutting, Gate: gang.GateHold})
	st.mu.Lock()
	applied := st.directiveApplied
	st.restoreActive = false
	st.mu.Unlock()
	if applied {
		t.Fatal("expected directiveApplied reset to false on early return while restoreActive")
	}

	// 2. cmdPage.Write error on Cutting schedules retry; once applied, peers are plugged
	// locally without sending a separate MemberPlugged RPC (folded into MemberCommitted).
	failCmd.Store(true)
	cutDir := &gang.Directive{
		Gen: 2, Rev: 2, Phase: gang.PhaseCutting, Gate: gang.GateHold,
		Peers: map[string]gang.PeerEntry{"1": {IP: "10.116.0.11", Plug: true}},
	}
	mgr.applyDirective(ctx, st, cutDir)
	st.mu.Lock()
	applied = st.directiveApplied
	hasTimer := st.directiveRetryTimer != nil
	st.mu.Unlock()
	if applied || !hasTimer {
		t.Fatalf("expected directiveApplied=false and retry scheduled, got applied=%v timer=%v", applied, hasTimer)
	}
	mu.Lock()
	if len(reported) != 0 {
		t.Fatalf("expected no MemberPlugged ack on cmdPage error, got %v", reported)
	}
	mu.Unlock()
	failCmd.Store(false)
	deadline := time.Now().Add(2 * time.Second)
	for {
		st.mu.Lock()
		ok := st.directiveApplied && st.plugged
		st.mu.Unlock()
		if ok {
			break
		}
		if time.Now().After(deadline) {
			t.Fatal("timed out waiting for Cutting directive retry to apply and plug peers")
		}
		time.Sleep(5 * time.Millisecond)
	}
	mu.Lock()
	if slices.Contains(reported, gang.MemberPlugged) {
		t.Fatalf("expected MemberPlugged RPC to be folded into MemberCommitted, got %v", reported)
	}
	mu.Unlock()

	// 3. nft error on Resuming/Hold does not advance mappedRev or ack MemberMapped; retry succeeds.
	failNFT.Store(true)
	mapDir := &gang.Directive{
		Gen: 2, Rev: 3, Phase: gang.PhaseResuming, Gate: gang.GateHold,
		Peers: map[string]gang.PeerEntry{"1": {IP: "10.116.0.12", Plug: true}},
	}
	mgr.applyDirective(ctx, st, mapDir)
	st.mu.Lock()
	mappedRev := st.mappedRev
	applied = st.directiveApplied
	st.mu.Unlock()
	if applied || mappedRev != 0 {
		t.Fatalf("expected applied=false mappedRev=0 on nft error, got applied=%v mappedRev=%d", applied, mappedRev)
	}
	mu.Lock()
	if slices.Contains(reported, gang.MemberMapped) {
		t.Fatalf("unexpected MemberMapped ack on nft error: %v", reported)
	}
	mu.Unlock()
	failNFT.Store(false)
	waitReported(gang.MemberMapped)
	deadline = time.Now().Add(2 * time.Second)
	for {
		st.mu.Lock()
		mappedRev = st.mappedRev
		st.mu.Unlock()
		if mappedRev == 3 || time.Now().After(deadline) {
			break
		}
		time.Sleep(5 * time.Millisecond)
	}
	if mappedRev != 3 {
		t.Fatalf("expected mappedRev=3 after retry, got %d", mappedRev)
	}

	// 4. nft error on Resuming/Open does not write GateOpen, advance openRev, or ack MemberOpen; retry succeeds.
	failNFT.Store(true)
	openDir := &gang.Directive{
		Gen: 2, Rev: 4, Phase: gang.PhaseResuming, Gate: gang.GateOpen,
		Peers: map[string]gang.PeerEntry{"1": {IP: "10.116.0.12", Plug: false}},
	}
	mgr.applyDirective(ctx, st, openDir)
	st.mu.Lock()
	openRev := st.openRev
	applied = st.directiveApplied
	st.mu.Unlock()
	if applied || openRev != 0 || openCmdWrites.Load() != 0 {
		t.Fatalf("expected applied=false openRev=0 openCmdWrites=0 on nft error, got %v %d %d", applied, openRev, openCmdWrites.Load())
	}
	failNFT.Store(false)
	waitReported(gang.MemberOpen)
	if openCmdWrites.Load() != 1 {
		t.Fatalf("expected GateOpen written once after nft succeeded, got %d", openCmdWrites.Load())
	}

	// 5. Reaching directiveRetryMaxAttempts stops scheduling, logs an explicit warning
	// (not "scheduling retry"), and emits one Warning event for the exhausted directive.
	failNFT.Store(true)
	exhaustDir := &gang.Directive{Gen: 2, Rev: 5, Phase: gang.PhaseRunning, Gate: gang.GateOpen}
	mgr.applyDirective(ctx, st, exhaustDir)
	st.mu.Lock()
	st.stopDirectiveRetryLocked()
	st.directiveRetryAttempts = directiveRetryMaxAttempts
	st.mu.Unlock()
	beforeLogs := len(sink.snapshot())
	mgr.applyDirective(ctx, st, exhaustDir)
	mgr.applyDirective(ctx, st, exhaustDir)
	st.mu.Lock()
	hasTimer = st.directiveRetryTimer != nil
	st.mu.Unlock()
	if hasTimer {
		t.Fatal("expected no retry timer scheduled once directiveRetryMaxAttempts is reached")
	}
	newLogs := sink.snapshot()[beforeLogs:]
	if len(newLogs) != 2 {
		t.Fatalf("expected 2 exhaustion log entries, got %v", newLogs)
	}
	for _, msg := range newLogs {
		if !strings.Contains(msg, "retry limit reached") || strings.Contains(msg, "scheduling retry") {
			t.Fatalf("unexpected exhaustion log message: %q", msg)
		}
	}
	evList, err := cs.CoreV1().Events(pod.Namespace).List(ctx, metav1.ListOptions{})
	if err != nil {
		t.Fatalf("list events: %v", err)
	}
	var warnCount int
	for _, ev := range evList.Items {
		if ev.Type == corev1.EventTypeWarning && ev.Reason == gang.ReasonDegraded && ev.InvolvedObject.Kind == "Pod" {
			warnCount++
		}
	}
	if warnCount != 1 {
		t.Fatalf("expected exactly 1 Pod Warning event on retry exhaustion, got %d (%+v)", warnCount, evList.Items)
	}

	// 6. A new directive resets retry state and onPodDelete stops pending retry timer.
	mgr.applyDirective(ctx, st, &gang.Directive{Gen: 2, Rev: 6, Phase: gang.PhaseRunning, Gate: gang.GateOpen})
	st.mu.Lock()
	hasTimer = st.directiveRetryTimer != nil
	st.mu.Unlock()
	if !hasTimer {
		t.Fatal("expected new directive rev to reset retry counter and schedule retry")
	}
	mgr.onPodDelete(pod)
	st.mu.Lock()
	hasTimer = st.directiveRetryTimer != nil
	st.mu.Unlock()
	if hasTimer {
		t.Fatal("expected onPodDelete to stop and clear directiveRetryTimer")
	}
	if len(sink.snapshot()) == 0 {
		t.Fatal("expected applyDirective failures to be logged")
	}
}

func TestGangGateSHA256CompatAndEarlyManifestGate(t *testing.T) {
	ctx := context.Background()
	assertGateIncompat := func(t *testing.T, err error) {
		t.Helper()
		var incompat *compat.IncompatibleError
		if !errors.As(err, &incompat) || len(incompat.Mismatches) == 0 || incompat.Mismatches[0].Check != checkNCCLGateSHA256 {
			t.Fatalf("expected *compat.IncompatibleError (%s), got %T: %v", checkNCCLGateSHA256, err, err)
		}
		if !isGangNonRetryableRestoreError(err) || !isIncompatibleOrStuckRestoreError(err) {
			t.Fatalf("expected gate SHA mismatch to be non-retryable: %v", err)
		}
	}

	assertGateIncompat(t, validateGangManifestForRestore(
		&types.GangManifest{ID: "g1", Gen: 1, VIPCIDR: gang.DefaultVIPCIDR, GateSHA256: "aaa"},
		"", "g1", 1, gang.DefaultVIPCIDR, "", true, false, "bbb",
	))
	assertGateIncompat(t, validateGangManifestForRestore(
		&types.GangManifest{ID: "g1", Gen: 1, VIPCIDR: gang.DefaultVIPCIDR, GateSHA256: "", SilentGPU: false},
		"", "g1", 1, gang.DefaultVIPCIDR, "", true, true, "bbb",
	))
	assertGateIncompat(t, validateGangManifestForRestore(
		&types.GangManifest{ID: "g1", Gen: 1, VIPCIDR: gang.DefaultVIPCIDR, GateSHA256: "", SilentGPU: true},
		"", "g1", 1, gang.DefaultVIPCIDR, "", true, false, "bbb",
	))
	if err := validateGangManifestForRestore(
		&types.GangManifest{ID: "g1", Gen: 1, VIPCIDR: gang.DefaultVIPCIDR, GateSHA256: "", SilentGPU: true},
		"", "g1", 1, gang.DefaultVIPCIDR, "", true, true, "bbb",
	); err != nil {
		t.Fatalf("expected empty GateSHA256 allowed for SilentGPU when Ray is active, got %v", err)
	}

	// Early manifest gate (both verifyManifestCompatibilityWithSM and preflightRemoteManifestCompatibilityForPodWithSM).
	gpuPod := makeAgentTestGangPod("train-gpu-0")
	gpuPod.Spec.Containers[0].Resources.Limits = corev1.ResourceList{"nvidia.com/gpu": resource.MustParse("1")}
	origFn := localGateLibrarySHA256Fn
	localGateLibrarySHA256Fn = func() string { return "node-sha" }
	t.Cleanup(func() { localGateLibrarySHA256Fn = origFn })

	m := &types.CheckpointManifest{
		Artifact:            types.ArtifactManifest{ContentUID: "snap-g", ContainerName: "trainer"},
		SecurityFingerprint: workload.ComputePodSecurityFingerprint(&gpuPod.Spec),
		Gang:                &types.GangManifest{ID: "g1", Gen: 1, VIPCIDR: gang.DefaultVIPCIDR, GateSHA256: "old-sha"},
	}
	base := t.TempDir()
	writeTestGangArtifact(t, base, "snap-g", "trainer", gpuPod, m.Gang)
	artDir, _ := nsmount.ResolveArtifactPath(base, "snap-g", "trainer")
	rawManifest, err := os.ReadFile(filepath.Join(artDir, "manifest.yaml"))
	if err != nil {
		t.Fatalf("read manifest.yaml: %v", err)
	}
	_, cli := newAgentDeleteFakeGCS(t, "bkt-a", map[string][]byte{
		"hibernaut/ns/default/snap-g/trainer/files/manifest.yaml": rawManifest,
	}, 0)
	a := &HibernautAgent{
		cfg:       &types.AgentConfig{NodeName: "node-0", Storage: types.StorageSpec{BasePath: base}, Restore: types.RestoreSpec{SkipCompatCheck: true}},
		gcsClient: cli,
		log:       logr.Discard(),
	}
	assertGateIncompat(t, a.verifyManifestCompatibilityWithSM(ctx, gpuPod, m, true, nil))
	assertGateIncompat(t, a.preflightRemoteManifestCompatibilityForPodWithSM(ctx, gpuPod, nil, a.clientForPodAndBucket(gpuPod, "bkt-a"), "snap-g", "trainer"))

	// localGateLibrarySHA256 prefers bundledGateLibPath over hostSnapshotCudaDir.
	tmpDir := t.TempDir()
	hostDir := filepath.Join(tmpDir, "host")
	if err := os.MkdirAll(hostDir, 0o755); err != nil {
		t.Fatal(err)
	}
	bundledFile := filepath.Join(tmpDir, "bundled.so")
	hostFile := filepath.Join(hostDir, gang.GateLibName)
	if err := os.WriteFile(bundledFile, []byte("bundled-gate-bytes"), 0o644); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(hostFile, []byte("stale-host-gate-bytes"), 0o644); err != nil {
		t.Fatal(err)
	}
	wantBundled, err := gate.HashBoundedGateFile(bundledFile)
	if err != nil {
		t.Fatal(err)
	}
	if got := localGateLibrarySHA256From(bundledFile, hostDir); got != wantBundled {
		t.Fatalf("localGateLibrarySHA256From() = %q, want bundled %q", got, wantBundled)
	}
}

func TestAgentMainInitializesGangManagerBeforeServingPrestop(t *testing.T) {
	fset := token.NewFileSet()
	file, err := parser.ParseFile(fset, "main.go", nil, 0)
	if err != nil {
		t.Fatalf("parse main.go: %v", err)
	}
	var listenLine, initLine, degradeLine, serveLine int
	for _, decl := range file.Decls {
		fd, ok := decl.(*ast.FuncDecl)
		if !ok || fd.Name.Name != "main" {
			continue
		}
		ast.Inspect(fd.Body, func(n ast.Node) bool {
			call, ok := n.(*ast.CallExpr)
			if !ok {
				return true
			}
			line := fset.Position(call.Pos()).Line
			switch fn := call.Fun.(type) {
			case *ast.Ident:
				if fn.Name == "listenPrestopLoopback" && listenLine == 0 {
					listenLine = line
				}
			case *ast.SelectorExpr:
				switch fn.Sel.Name {
				case "initGangManagerWithRetry":
					initLine = line
				case "recordGangManagerInitDegraded":
					degradeLine = line
				case "Serve":
					if id, ok := fn.X.(*ast.Ident); ok && id.Name == "srv" && serveLine == 0 {
						serveLine = line
					}
				}
			}
			return true
		})
	}
	if !(0 < listenLine && listenLine < initLine && initLine < degradeLine && degradeLine < serveLine) {
		t.Fatalf("expected listenPrestopLoopback < initGangManagerWithRetry < recordGangManagerInitDegraded < srv.Serve, got %d %d %d %d",
			listenLine, initLine, degradeLine, serveLine)
	}
}

func TestScanRuntimeRDMAChecksNetdevsBeforeFDsAndLogsTimeout(t *testing.T) {
	procRoot := t.TempDir()
	pid := 4242
	pidDir := filepath.Join(procRoot, strconv.Itoa(pid))
	if err := os.MkdirAll(filepath.Join(pidDir, "net"), 0o755); err != nil {
		t.Fatal(err)
	}
	if err := os.MkdirAll(filepath.Join(pidDir, "fd"), 0o755); err != nil {
		t.Fatal(err)
	}
	netDev := "Inter-|   Receive\n face |bytes\n    lo: 0\n  eth0: 0\n  eth1: 0\n"
	if err := os.WriteFile(filepath.Join(pidDir, "net", "dev"), []byte(netDev), 0o644); err != nil {
		t.Fatal(err)
	}
	if err := os.Symlink("/dev/infiniband/uverbs0", filepath.Join(pidDir, "fd", "3")); err != nil {
		t.Fatal(err)
	}

	hit, gotPID, src, target, timedOut := scanProcessTreeRuntimeRDMAAtWithDeadlineStatus(procRoot, pid, true, nil, time.Now().Add(time.Second))
	if !hit || timedOut || gotPID != pid || src != "netdev" || target != "eth1" {
		t.Fatalf("expected netdev eth1 detected before FD walk, got hit=%v pid=%d src=%q target=%q timedOut=%v",
			hit, gotPID, src, target, timedOut)
	}

	// Already-expired deadline reports timedOut=true.
	hit, _, _, _, timedOut = scanProcessTreeRuntimeRDMAAtWithDeadlineStatus(procRoot, pid, true, nil, time.Now().Add(-time.Millisecond))
	if hit || !timedOut {
		t.Fatalf("expected expired deadline to return timedOut=true, got hit=%v timedOut=%v", hit, timedOut)
	}

	// scanRuntimeRDMA logs a warning when the scan deadline expires.
	origTimeout := rdmaFDScanTimeout
	origProc := agentProcRootPath
	t.Cleanup(func() {
		rdmaFDScanTimeout = origTimeout
		agentProcRootPath = origProc
	})
	rdmaFDScanTimeout = time.Nanosecond
	agentProcRootPath = procRoot
	sink := &recordingLogSink{}
	a := &HibernautAgent{log: logr.New(sink)}
	_, _, _, _ = a.scanRuntimeRDMA(pid, true, nil)
	foundWarn := false
	for _, msg := range sink.snapshot() {
		if strings.Contains(msg, "runtime RDMA scan reached deadline") {
			foundWarn = true
		}
	}
	if !foundWarn {
		t.Fatalf("expected RDMA scan timeout warning log, got %v", sink.snapshot())
	}
}

func TestIsLiveLWSWorkerGangCutUsesStatefulSetOrdinalInRange(t *testing.T) {
	ctx := context.Background()
	cases := []struct {
		name     string
		groupRaw string
		replicas *int32
		start    *int32
		want     bool
	}{
		{name: "start2_rep2_idx1_out", groupRaw: "1", replicas: ptr.To[int32](2), start: ptr.To[int32](2), want: false},
		{name: "start2_rep2_idx2_in", groupRaw: "2", replicas: ptr.To[int32](2), start: ptr.To[int32](2), want: true},
		{name: "start2_rep2_idx3_in", groupRaw: "3", replicas: ptr.To[int32](2), start: ptr.To[int32](2), want: true},
		{name: "start2_rep2_idx4_out", groupRaw: "4", replicas: ptr.To[int32](2), start: ptr.To[int32](2), want: false},
		{name: "nil_replicas_defaults_1_idx0_in", groupRaw: "0", replicas: nil, want: true},
		{name: "nil_replicas_defaults_1_idx1_out", groupRaw: "1", replicas: nil, want: false},
		{name: "zero_replicas_suspended_allowed", groupRaw: "0", replicas: ptr.To[int32](0), want: true},
		{name: "int32_overflow_rejected", groupRaw: "2147483648", replicas: ptr.To[int32](2), want: false},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			leaderSTS := &appsv1.StatefulSet{
				ObjectMeta: metav1.ObjectMeta{
					Name:      "svc",
					Namespace: "ml",
					UID:       "uid-leader-sts",
					OwnerReferences: []metav1.OwnerReference{{
						APIVersion: "leaderworkerset.x-k8s.io/v1",
						Kind:       workload.KindLWS,
						Name:       "svc",
						UID:        "uid-lws",
						Controller: ptr.To(true),
					}},
				},
				Spec: appsv1.StatefulSetSpec{Replicas: tc.replicas},
			}
			if tc.start != nil {
				leaderSTS.Spec.Ordinals = &appsv1.StatefulSetOrdinals{Start: *tc.start}
			}
			stsName := "svc-" + tc.groupRaw
			dirRaw, _ := json.Marshal(gang.Directive{V: gang.DirectiveVersion, Gang: "g-lws", Gen: 2, Rev: 1, Phase: gang.PhaseCutting})
			pod := &corev1.Pod{
				ObjectMeta: metav1.ObjectMeta{
					Name:      stsName + "-1",
					Namespace: "ml",
					UID:       "uid-w",
					Labels: map[string]string{
						workload.LabelLWSName:       "svc",
						workload.LabelLWSGroupIndex: tc.groupRaw,
					},
					Annotations: map[string]string{
						gang.AnnGangID:        "g-lws",
						gang.AnnGangIndex:     "1",
						gang.AnnGangSize:      "2",
						gang.AnnGangVIP:       "198.18.0.2",
						gang.AnnGangGen:       "2",
						gang.AnnGangDirective: string(dirRaw),
					},
				},
			}
			sm := &unstructured.Unstructured{Object: map[string]any{
				"apiVersion": "hibernaut.gke.io/v1alpha1",
				"kind":       "Hibernaut",
				"metadata":   map[string]any{"name": "sts-" + stsName + "-1", "namespace": "ml"},
			}}
			sm.SetOwnerReferences([]metav1.OwnerReference{{
				APIVersion: "leaderworkerset.x-k8s.io/v1",
				Kind:       workload.KindLWS,
				Name:       "svc",
				UID:        "uid-lws",
				Controller: ptr.To(true),
			}})
			a := &HibernautAgent{
				clientset: k8sfake.NewSimpleClientset(leaderSTS),
				log:       logr.Discard(),
			}
			a.gangMgr = &gangManager{agent: a, podsRootFD: -1, pods: make(map[string]*gangPodState)}
			if got := a.isLiveLWSWorkerGangCut(ctx, pod, sm, stsName); got != tc.want {
				t.Fatalf("isLiveLWSWorkerGangCut(%s) = %v, want %v", tc.groupRaw, got, tc.want)
			}
		})
	}
}

type countingResolveRuntime struct {
	*fakeTestRuntime
	resolveCalls atomic.Int32
}

func (r *countingResolveRuntime) ResolveContainer(ctx context.Context, cid string) (int, *specs.Spec, error) {
	r.resolveCalls.Add(1)
	return r.fakeTestRuntime.ResolveContainer(ctx, cid)
}

func TestHandlePreRestoreFailureWithGangNCCLGateSHA256(t *testing.T) {
	ctx := context.Background()
	listKinds := map[schema.GroupVersionResource]string{hibernautGVR: "HibernautList"}

	origSleep := restoreBackoffSleepFn
	var sleepCalls atomic.Int32
	restoreBackoffSleepFn = func(context.Context, time.Duration) error {
		sleepCalls.Add(1)
		return nil
	}
	t.Cleanup(func() { restoreBackoffSleepFn = origSleep })

	rawErr := validateGangGateSHA256(
		&types.GangManifest{ID: "g1", Gen: 1, VIPCIDR: gang.DefaultVIPCIDR, GateSHA256: "old-sha"},
		true, false, "new-sha",
	)
	if !isNCCLGateIncompatibleError(rawErr) {
		t.Fatalf("expected isNCCLGateIncompatibleError(rawErr)=true, got %v", rawErr)
	}
	if isNCCLGateIncompatibleError(&compat.IncompatibleError{Mismatches: []compat.Mismatch{{Check: "kernel-version"}}}) {
		t.Fatal("expected isNCCLGateIncompatibleError=false for non-gate mismatch")
	}
	failErr := fmt.Errorf("gang pre-restore failed: %w", rawErr)

	for _, policy := range []string{workload.FallbackFail, workload.FallbackColdRestart} {
		t.Run(policy, func(t *testing.T) {
			sleepCalls.Store(0)
			var (
				mu           sync.Mutex
				disownCalls  int
				prevSnapHits atomic.Int32
				reports      []gang.ReportRequest
			)
			ctrlSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				var env struct {
					Action string `json:"action"`
				}
				_ = json.NewDecoder(r.Body).Decode(&env)
				if env.Action == internalauth.ActionDisownAndDeletePod || env.Action == internalauth.ActionDeleteFixedIdentityPod {
					mu.Lock()
					disownCalls++
					mu.Unlock()
				}
				_ = json.NewEncoder(w).Encode(internalauth.AgentActionResponse{OK: true})
			}))
			defer ctrlSrv.Close()

			// Track any attempt to evaluate previousSnapshotID (N-1 fallback must be skipped).
			gcsSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				if strings.Contains(r.URL.Path, "snap-prev") || strings.Contains(r.URL.RawQuery, "snap-prev") {
					prevSnapHits.Add(1)
				}
				http.NotFound(w, r)
			}))
			defer gcsSrv.Close()
			t.Setenv("GCE_ACCESS_TOKEN", "test-token")
			cli := gcsstore.NewClient("bkt-a", "hibernaut")
			cli.BaseURL = gcsSrv.URL

			pod := makeAgentTestGangPod("train-0-abc")
			pod.UID = "uid-gate-0"
			pod.Spec.NodeName = "node-0"
			pod.Annotations["hibernaut.gke.io/injected"] = "true"
			pod.Annotations[workload.AnnotationFallbackPolicy] = policy
			pod.Spec.Containers[0].Resources.Limits = corev1.ResourceList{"nvidia.com/gpu": resource.MustParse("1")}
			target, ok := workload.ResolvePodTarget(pod)
			if !ok {
				t.Fatal("failed to resolve pod target")
			}
			pod.Annotations[workload.AnnotationMigrationName] = target.HibernautName

			sm := &unstructured.Unstructured{Object: map[string]any{
				"apiVersion": hibernautGVR.Group + "/" + hibernautGVR.Version,
				"kind":       "Hibernaut",
				"metadata":   map[string]any{"name": target.HibernautName, "namespace": "default"},
				"spec": map[string]any{
					"workloadKind": target.WorkloadKind,
					"workloadName": target.WorkloadName,
				},
				"status": map[string]any{
					"phase":                    "Migrating",
					"currentNode":              "node-0",
					"lastSnapshotID":           "snap-cur",
					"snapshotBucket":           "bkt-a",
					"previousSnapshotID":       "snap-prev",
					"previousSnapshotBucket":   "bkt-a",
					"restoreAttempts":          int64(0),
					"incompatibleRestoreNodes": []any{"stale-node"},
				},
			}}
			tokFile := filepath.Join(t.TempDir(), "sa-token")
			if err := os.WriteFile(tokFile, []byte("fake-jwt"), 0o600); err != nil {
				t.Fatal(err)
			}
			rt := &countingResolveRuntime{fakeTestRuntime: &fakeTestRuntime{pid: 1234}}
			dyn := dynamicfake.NewSimpleDynamicClientWithCustomListKinds(runtime.NewScheme(), listKinds, sm)
			a := &HibernautAgent{
				cfg:                        &types.AgentConfig{NodeName: "node-0", Storage: types.StorageSpec{BasePath: t.TempDir()}},
				nodeName:                   "node-0",
				clientset:                  k8sfake.NewSimpleClientset(pod),
				dynClient:                  dyn,
				gcsClient:                  cli,
				rt:                         rt,
				controllerServiceURL:       ctrlSrv.URL,
				customControllerHTTPClient: ctrlSrv.Client(),
				saTokenPath:                tokFile,
				log:                        logr.Discard(),
			}
			ident, _ := parsePodGangIdentity(pod)
			st, err := newGangPodState(pod, ident)
			if err != nil {
				t.Fatal(err)
			}
			a.gangMgr = &gangManager{
				agent:      a,
				podsRootFD: -1,
				pods:       map[string]*gangPodState{string(pod.UID): st},
				reportFn: func(_ context.Context, req gang.ReportRequest) (gang.RPCResponse, int, error) {
					mu.Lock()
					reports = append(reports, req)
					mu.Unlock()
					return gang.RPCResponse{OK: true}, http.StatusOK, nil
				},
			}

			kept := a.handlePreRestoreFailureWithGang(
				ctx, pod, "containerd://ctr-1", "snap-cur", "trainer", "10ms",
				rawErr, failErr, false, true, false, false,
			)
			if kept {
				t.Fatal("expected kept=false")
			}
			if sleepCalls.Load() != 0 {
				t.Fatalf("expected 0 retry backoff sleeps, got %d", sleepCalls.Load())
			}
			if prevSnapHits.Load() != 0 {
				t.Fatalf("expected N-1 previousSnapshotID fallback skipped, got %d GCS hits", prevSnapHits.Load())
			}

			mu.Lock()
			gotDisowns := disownCalls
			gotReports := slices.Clone(reports)
			mu.Unlock()
			if len(gotReports) != 1 || gotReports[0].State != gang.MemberFailed || gotReports[0].SnapshotStillValid {
				t.Fatalf("expected 1 MemberFailed report with SnapshotStillValid=false, got %+v", gotReports)
			}

			gotSM, err := dyn.Resource(hibernautGVR).Namespace("default").Get(ctx, target.HibernautName, metav1.GetOptions{})
			if err != nil {
				t.Fatalf("get Hibernaut: %v", err)
			}
			phase, _, _ := unstructured.NestedString(gotSM.Object, "status", "phase")
			reason, _, _ := unstructured.NestedString(gotSM.Object, "status", "failureReason")
			exhausted, _, _ := unstructured.NestedString(gotSM.Object, "status", "exhaustedSnapshotID")
			restoreTarget, _, _ := unstructured.NestedString(gotSM.Object, "status", "restoreTargetSnapshotID")
			lastSnap, _, _ := unstructured.NestedString(gotSM.Object, "status", "lastSnapshotID")
			prevSnap, _, _ := unstructured.NestedString(gotSM.Object, "status", "previousSnapshotID")
			msg, _, _ := unstructured.NestedString(gotSM.Object, "status", "message")
			attempts, _, _ := unstructured.NestedInt64(gotSM.Object, "status", "restoreAttempts")
			incompatNodes, hasIncompat, _ := unstructured.NestedSlice(gotSM.Object, "status", "incompatibleRestoreNodes")

			if reason != "" {
				t.Fatalf("expected empty failureReason, got %q", reason)
			}
			if exhausted != "snap-cur" || restoreTarget != "" || lastSnap != "snap-cur" || prevSnap != "snap-prev" {
				t.Fatalf("unexpected snapshot fields: exhausted=%q target=%q last=%q prev=%q", exhausted, restoreTarget, lastSnap, prevSnap)
			}
			if !strings.Contains(msg, "NCCL gate SHA-256") {
				t.Fatalf("expected NCCL gate SHA-256 in status.message, got %q", msg)
			}

			if policy == workload.FallbackFail {
				if phase != "Failed" || attempts != 1 {
					t.Fatalf("Fail: got phase=%q attempts=%d, want Failed/1", phase, attempts)
				}
				if gotDisowns != 0 {
					t.Fatalf("Fail: expected 0 disown/delete calls, got %d", gotDisowns)
				}
				for _, n := range incompatNodes {
					if n == "node-0" {
						t.Fatalf("Fail: node-0 must not be added to incompatibleRestoreNodes: %v", incompatNodes)
					}
				}
			} else {
				if phase != "Migrating (ColdRestart)" || attempts != 0 {
					t.Fatalf("ColdRestart: got phase=%q attempts=%d, want Migrating (ColdRestart)/0", phase, attempts)
				}
				if !hasIncompat || len(incompatNodes) != 0 {
					t.Fatalf("ColdRestart: expected incompatibleRestoreNodes=[], got has=%v val=%v", hasIncompat, incompatNodes)
				}
				if rt.resolveCalls.Load() != 0 {
					t.Fatalf("ColdRestart: expected in-place cold restart skipped (0 ResolveContainer calls), got %d", rt.resolveCalls.Load())
				}
				if gotDisowns != 1 {
					t.Fatalf("ColdRestart: expected 1 disown/delete call, got %d", gotDisowns)
				}
			}
		})
	}
}
