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
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/go-logr/logr"
	"github.com/go-logr/logr/funcr"
	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/api/resource"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/runtime/schema"
	k8stypes "k8s.io/apimachinery/pkg/types"
	dynamicfake "k8s.io/client-go/dynamic/fake"
	k8sfake "k8s.io/client-go/kubernetes/fake"
	k8stesting "k8s.io/client-go/testing"
	"k8s.io/utils/ptr"

	"github.com/ai-dynamo/snapshot/agent/pkg/types"
	"github.com/gke-labs/hibernaut/pkg/internalauth"
	"github.com/gke-labs/hibernaut/pkg/metrics"
	"github.com/gke-labs/hibernaut/pkg/workload"
)

func TestFlexStartDualLabelDetection(t *testing.T) {
	cases := []struct {
		name   string
		labels map[string]string
		want   bool
	}{
		{"gke_flex_start_true", map[string]string{"cloud.google.com/gke-flex-start": "true"}, true},
		{"gke_provisioning_flex_start", map[string]string{"cloud.google.com/gke-provisioning": "flex-start"}, true},
		{"gke_provisioning_spot", map[string]string{"cloud.google.com/gke-provisioning": "spot"}, false},
		{"empty_labels", nil, false},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			k8sClient := k8sfake.NewSimpleClientset(&corev1.Node{
				ObjectMeta: metav1.ObjectMeta{Name: "n1", Labels: tc.labels},
			})
			a := &HibernautAgent{nodeName: "n1", clientset: k8sClient, log: logr.Discard()}
			if got := a.isFlexStartHost(context.Background()); got != tc.want {
				t.Fatalf("isFlexStartHost = %v, want %v", got, tc.want)
			}
			// Cached on second read (no extra API call).
			before := len(k8sClient.Actions())
			if got := a.isFlexStartHost(context.Background()); got != tc.want {
				t.Fatalf("cached isFlexStartHost = %v, want %v", got, tc.want)
			}
			if len(k8sClient.Actions()) != before {
				t.Fatalf("expected cached Flex-Start flag without extra Node GET")
			}
		})
	}
}

func TestGCEShutdownDetailsMatchingAndCheckPreemption(t *testing.T) {
	now := time.Date(2026, 12, 12, 10, 0, 30, 0, time.UTC)

	const wantShutdownURI = "/computeMetadata/v1/instance/shutdown-details/?recursive=true"
	if gceShutdownDetailsEndpoint != wantShutdownURI {
		t.Fatalf("gceShutdownDetailsEndpoint = %q, want %q", gceShutdownDetailsEndpoint, wantShutdownURI)
	}
	const liveUnspecified = `{"maxDuration":"","requestTimestamp":"","stopState":"UNSPECIFIED","targetState":"UNSPECIFIED"}`
	if _, ok := parseGCEShutdownDetails(liveUnspecified); ok {
		t.Fatal("expected live UNSPECIFIED shutdown-details payload inactive")
	}
	if isActiveGCEMaintenanceSignal(gceShutdownDetailsEndpoint, liveUnspecified) {
		t.Fatal("expected live UNSPECIFIED signal inactive")
	}
	if !isActiveGCEMaintenanceSignal(gceShutdownDetailsEndpoint, `{"stopState":"PENDING_STOP","maxDuration":"300"}`) {
		t.Fatal("expected PENDING_STOP active")
	}
	if isActiveGCEMaintenanceSignal(gceShutdownDetailsEndpoint, `{"stopState":"RUNNING","maxDuration":"300"}`) {
		t.Fatal("expected RUNNING inactive")
	}
	if isActiveGCEMaintenanceSignal(gceShutdownDetailsEndpoint, `{not-json`) {
		t.Fatal("expected malformed JSON inactive")
	}
	if isActiveGCEMaintenanceSignal(gceShutdownDetailsEndpoint, "") {
		t.Fatal("expected empty body inactive")
	}

	// String seconds, numeric seconds, and Go/protobuf duration string.
	for _, body := range []string{
		`{"stopState":"PENDING_STOP","maxDuration":"300","requestTimestamp":"2026-12-12T10:00:00Z"}`,
		`{"stopState":"PENDING_STOP","maxDuration":300,"requestTimestamp":1797069600}`,
		`{"stopState":"PENDING_STOP","maxDuration":"300s","requestTimestamp":"2026-12-12T10:00:00Z"}`,
	} {
		det, ok := parseGCEShutdownDetails(body)
		if !ok || det.maxDuration != 300*time.Second {
			t.Fatalf("parseGCEShutdownDetails(%s) = (%+v, %v)", body, det, ok)
		}
		budget, bok := pendingStopCaptureBudget(det.maxDuration, det.requestTimestamp, now, now)
		if !bok || budget != 260*time.Second {
			t.Fatalf("pendingStopCaptureBudget(%s) = (%v, %v), want 260s", body, budget, bok)
		}
	}

	// Capped at 300s when maxDuration is large.
	if budget, ok := pendingStopCaptureBudget(900*time.Second, now, now, now); !ok || budget != 300*time.Second {
		t.Fatalf("large maxDuration budget = (%v, %v), want 300s", budget, ok)
	}
	// Future requestTimestamp skew clamps elapsed to 0 instead of inflating duration.
	if budget, ok := pendingStopCaptureBudget(120*time.Second, now.Add(60*time.Second), now, now); !ok || budget != 110*time.Second {
		t.Fatalf("future skew budget = (%v, %v), want 110s", budget, ok)
	}
	// Missing or negative maxDuration returns false cleanly.
	if _, ok := pendingStopCaptureBudget(0, now, now, now); ok {
		t.Fatal("expected zero maxDuration rejected")
	}
	if _, ok := pendingStopCaptureBudget(-10*time.Second, now, now, now); ok {
		t.Fatal("expected negative maxDuration rejected")
	}

	// End-to-end checkGCEPreemption: exact RequestURI with ?recursive=true and Metadata-Flavor header;
	// 404 and live UNSPECIFIED JSON return false cleanly; PENDING_STOP populates budget;
	// /preempted=TRUE takes precedence over PENDING_STOP.
	var mode atomic.Int32
	var sawShutdownURI atomic.Bool
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Header.Get("Metadata-Flavor") != "Google" {
			w.WriteHeader(http.StatusForbidden)
			return
		}
		switch r.URL.RequestURI() {
		case "/computeMetadata/v1/instance/shutdown-details":
			http.Redirect(w, r, "/computeMetadata/v1/instance/shutdown-details/", http.StatusMovedPermanently)
		case wantShutdownURI:
			sawShutdownURI.Store(true)
			switch mode.Load() {
			case 0:
				w.WriteHeader(http.StatusNotFound)
			case 3:
				w.WriteHeader(http.StatusOK)
				_, _ = w.Write([]byte(liveUnspecified))
			default:
				w.WriteHeader(http.StatusOK)
				_, _ = w.Write([]byte(`{"stopState":"PENDING_STOP","maxDuration":"200","requestTimestamp":"2026-12-12T10:00:10Z"}`))
			}
		case "/computeMetadata/v1/instance/preempted":
			if mode.Load() == 2 {
				_, _ = w.Write([]byte("TRUE"))
				return
			}
			_, _ = w.Write([]byte("FALSE"))
		default:
			_, _ = w.Write([]byte("NONE"))
		}
	}))
	defer srv.Close()
	origMeta := gceMetadataBaseURL
	gceMetadataBaseURL = srv.URL
	defer func() { gceMetadataBaseURL = origMeta }()

	a := &HibernautAgent{log: logr.Discard(), flexNowFn: func() time.Time { return now }}
	mode.Store(0)
	if a.checkGCEPreemption(context.Background()) {
		t.Fatal("expected false on 404 shutdown-details and FALSE preempted")
	}
	if !sawShutdownURI.Load() {
		t.Fatalf("expected request to %q", wantShutdownURI)
	}

	mode.Store(3)
	if a.checkGCEPreemption(context.Background()) {
		t.Fatal("expected false on live UNSPECIFIED shutdown-details JSON")
	}
	if _, ok := a.activePendingStopCaptureBudget(); ok {
		t.Fatal("expected no pending-stop budget on UNSPECIFIED shutdown-details JSON")
	}

	mode.Store(1)
	if !a.checkGCEPreemption(context.Background()) {
		t.Fatal("expected true on PENDING_STOP")
	}
	if b, ok := a.activePendingStopCaptureBudget(); !ok || b != 170*time.Second {
		t.Fatalf("activePendingStopCaptureBudget = (%v, %v), want 170s", b, ok)
	}

	mode.Store(2)
	if !a.checkGCEPreemption(context.Background()) {
		t.Fatal("expected true when /preempted=TRUE")
	}
	if _, ok := a.activePendingStopCaptureBudget(); ok {
		t.Fatal("expected /preempted=TRUE to clear pending-stop budget precedence")
	}
}

func TestFlexStartAuditHostKubeletGracefulShutdown(t *testing.T) {
	cfgPath := filepath.Join(t.TempDir(), "kubelet-config.yaml")
	if err := os.WriteFile(cfgPath, []byte("shutdownGracePeriod: 30s\nshutdownGracePeriodCriticalPods: 15s\n"), 0o644); err != nil {
		t.Fatal(err)
	}
	origKubelet := hostKubeletConfigPath
	hostKubeletConfigPath = cfgPath
	defer func() { hostKubeletConfigPath = origKubelet }()
	t.Setenv("HIBERNAUT_KUBELET_CONFIG_PATH", cfgPath)

	var logMu sync.Mutex
	var logBuf strings.Builder
	logger := funcr.New(func(prefix, args string) {
		logMu.Lock()
		defer logMu.Unlock()
		logBuf.WriteString(prefix)
		logBuf.WriteString(" ")
		logBuf.WriteString(args)
		logBuf.WriteString("\n")
	}, funcr.Options{})

	flexNode := &corev1.Node{
		ObjectMeta: metav1.ObjectMeta{
			Name:   "flex-grace-1",
			Labels: map[string]string{labelGKEFlexStart: "true"},
		},
	}
	k8sClient := k8sfake.NewSimpleClientset(flexNode)
	reg := metrics.NewRegistry(false)
	a := &HibernautAgent{
		nodeName:  "flex-grace-1",
		clientset: k8sClient,
		metrics:   reg,
		log:       logger,
	}

	a.auditHostKubeletGracefulShutdown(context.Background())

	rendered := reg.RenderText()
	if !strings.Contains(rendered, "hibernaut_kubelet_noncritical_grace_seconds 15.00") ||
		!strings.Contains(rendered, "hibernaut_kubelet_grace_insufficient 1") {
		t.Fatalf("expected kubelet grace gauges (15.00, insufficient=1), got:\n%s", rendered)
	}
	evList, err := k8sClient.CoreV1().Events("").List(context.Background(), metav1.ListOptions{})
	if err != nil {
		t.Fatal(err)
	}
	if len(evList.Items) != 0 {
		t.Fatalf("expected zero Spot remediation Events on Flex-Start node, got %d: %+v", len(evList.Items), evList.Items)
	}
	logMu.Lock()
	logged := logBuf.String()
	logMu.Unlock()
	if strings.Contains(logged, "WARNING:") || strings.Contains(logged, "deploy/cluster/system-config.yaml") {
		t.Fatalf("unexpected Spot warning/remediation in Flex-Start log: %s", logged)
	}
	if !strings.Contains(logged, "flexStart.nodeRecycling.leadTimeSeconds") || !strings.Contains(logged, "PENDING_STOP") {
		t.Fatalf("expected Flex-Start guidance in log, got: %s", logged)
	}
}

func TestFlexStartPlannedHandoffNonPreemptingCordon(t *testing.T) {
	ctx := context.Background()
	tmpDir := t.TempDir()
	bootFile := filepath.Join(tmpDir, "boot_id")
	if err := os.WriteFile(bootFile, []byte("boot-flex-1\n"), 0o644); err != nil {
		t.Fatal(err)
	}
	origBoot := hostBootIDPath
	hostBootIDPath = bootFile
	defer func() { hostBootIDPath = origBoot }()

	cfgPath := filepath.Join(tmpDir, "kubelet-config.yaml")
	if err := os.WriteFile(cfgPath, []byte("shutdownGracePeriod: 30s\nshutdownGracePeriodCriticalPods: 15s\n"), 0o644); err != nil {
		t.Fatal(err)
	}
	origKubelet := hostKubeletConfigPath
	hostKubeletConfigPath = cfgPath
	defer func() { hostKubeletConfigPath = origKubelet }()
	t.Setenv("HIBERNAUT_KUBELET_CONFIG_PATH", cfgPath)

	origMeta := gceMetadataBaseURL
	gceMetadataBaseURL = ""
	defer func() { gceMetadataBaseURL = origMeta }()

	now := time.Date(2026, 12, 12, 12, 0, 0, 0, time.UTC)
	node := &corev1.Node{
		ObjectMeta: metav1.ObjectMeta{
			Name:   "flex-2pod",
			Labels: map[string]string{labelGKEFlexStart: "true"},
			Annotations: map[string]string{
				annGKEMachineTerminationDatetime: now.Add(180 * time.Second).Format(time.RFC3339),
			},
		},
		Status: corev1.NodeStatus{NodeInfo: corev1.NodeSystemInfo{BootID: "boot-flex-1"}},
	}
	makePod := func(name string, uid string) *corev1.Pod {
		return &corev1.Pod{
			ObjectMeta: metav1.ObjectMeta{
				Name:        name,
				Namespace:   "default",
				UID:         k8stypes.UID(uid),
				Labels:      map[string]string{labelEnabled: "true"},
				Annotations: map[string]string{annMigrationName: "mig-" + name},
			},
			Spec:   corev1.PodSpec{NodeName: "flex-2pod", Containers: []corev1.Container{{Name: "trainer"}}},
			Status: corev1.PodStatus{Phase: corev1.PodRunning},
		}
	}
	podA := makePod("pod-a", "uid-a")
	podB := makePod("pod-b", "uid-b")
	k8sClient := k8sfake.NewSimpleClientset(node, podA, podB)
	dynClient := dynamicfake.NewSimpleDynamicClientWithCustomListKinds(
		runtime.NewScheme(),
		map[schema.GroupVersionResource]string{hibernautGVR: "HibernautList"},
	)
	a := &HibernautAgent{
		cfg:                  &types.AgentConfig{NodeName: "flex-2pod"},
		nodeName:             "flex-2pod",
		clientset:            k8sClient,
		dynClient:            dynClient,
		activeCaptures:       make(map[string]chan struct{}),
		plannedTermTriggered: make(map[string]string),
		log:                  logr.Discard(),
		flexNowFn:            func() time.Time { return now },
	}

	// Planned handoff performs a plain cordon without preempting markers and memoizes plannedCordonedBootID only.
	a.cordonNodeOnPreemption(ctx, false)
	gotNode, err := k8sClient.CoreV1().Nodes().Get(ctx, "flex-2pod", metav1.GetOptions{})
	if err != nil {
		t.Fatal(err)
	}
	if !gotNode.Spec.Unschedulable {
		t.Fatal("expected node cordoned unschedulable on planned handoff")
	}
	if gotNode.Labels["hibernaut.gke.io/preempting"] != "" ||
		gotNode.Annotations["hibernaut.gke.io/preempted-at"] != "" ||
		gotNode.Annotations["hibernaut.gke.io/preempted-boot-id"] != "" {
		t.Fatalf("unexpected preempting markers on planned handoff cordon: labels=%v anns=%v", gotNode.Labels, gotNode.Annotations)
	}
	if a.plannedCordonedBootID != "boot-flex-1" || a.cordonedBootID != "" {
		t.Fatalf("plannedCordonedBootID=%q cordonedBootID=%q, want boot-flex-1 / empty", a.plannedCordonedBootID, a.cordonedBootID)
	}

	// Repeat planned handoff cordon is memoized (no extra Node GET).
	actionsBefore := len(k8sClient.Actions())
	a.cordonNodeOnPreemption(ctx, false)
	if len(k8sClient.Actions()) != actionsBefore {
		t.Fatalf("expected planned handoff cordon memoized without extra API calls, added %d", len(k8sClient.Actions())-actionsBefore)
	}

	// Next reconcileNode tick must NOT treat the planned cordon as host shutdown or clamp Pod A/B budgets.
	a.reconcileNode(ctx)
	if a.isHostShuttingDown(ctx) {
		t.Fatal("expected isHostShuttingDown == false after planned handoff cordon")
	}
	a.mu.Lock()
	detAt := a.preemptionDetectedAt
	a.mu.Unlock()
	if !detAt.IsZero() {
		t.Fatalf("expected preemptionDetectedAt unset after planned handoff cordon, got %v", detAt)
	}
	if persistTO := a.persistWorkloadStateTimeout(podA); persistTO <= 2*time.Second {
		t.Fatalf("expected Pod A persistWorkloadStateTimeout not clamped to 2s, got %v", persistTO)
	}
	plannedIntentB := captureIntent{shouldCapture: true, preemptedNode: "flex-2pod", reasonLabel: reasonFlexStartPlannedHandoff}
	if budgetB := a.computeCaptureTimeout(podB, plannedIntentB, reasonFlexStartPlannedHandoff); budgetB != 170*time.Second {
		t.Fatalf("expected Pod B planned handoff budget 170s, got %v", budgetB)
	}

	// A subsequent real preemption on the same boot still stamps preempted-boot-id and cordonedBootID.
	a.cordonNodeOnPreemption(ctx, true)
	gotNode, err = k8sClient.CoreV1().Nodes().Get(ctx, "flex-2pod", metav1.GetOptions{})
	if err != nil {
		t.Fatal(err)
	}
	if gotNode.Annotations["hibernaut.gke.io/preempted-boot-id"] != "boot-flex-1" || gotNode.Annotations["hibernaut.gke.io/preempted-at"] == "" {
		t.Fatalf("expected real preemption markers stamped after planned cordon, got anns=%v", gotNode.Annotations)
	}
	if a.cordonedBootID != "boot-flex-1" {
		t.Fatalf("cordonedBootID = %q, want boot-flex-1", a.cordonedBootID)
	}

	// Proxy path sends Preempting=false for planned handoff, then Preempting=true on real preemption.
	srv, _, reqCh := startCaptureAgentActionServer(t)
	tokPath := filepath.Join(tmpDir, "sa-token")
	if err := os.WriteFile(tokPath, []byte("tok"), 0o600); err != nil {
		t.Fatal(err)
	}
	proxyNode := node.DeepCopy()
	proxyClient := k8sfake.NewSimpleClientset(proxyNode)
	pa := &HibernautAgent{
		cfg:                        &types.AgentConfig{NodeName: "flex-2pod"},
		nodeName:                   "flex-2pod",
		clientset:                  proxyClient,
		controllerServiceURL:       srv.URL,
		customControllerHTTPClient: srv.Client(),
		saTokenPath:                tokPath,
		log:                        logr.Discard(),
	}
	pa.cordonNodeOnPreemption(ctx, false)
	req1 := <-reqCh
	if req1.Action != internalauth.ActionCordonNode || req1.Preempting {
		t.Fatalf("planned proxy cordon = %+v, want ActionCordonNode with Preempting=false", req1)
	}
	pa.cordonNodeOnPreemption(ctx, true)
	req2 := <-reqCh
	if req2.Action != internalauth.ActionCordonNode || !req2.Preempting {
		t.Fatalf("real preemption proxy cordon = %+v, want ActionCordonNode with Preempting=true", req2)
	}
}

func TestComputeCaptureTimeoutFlexStartSkipsEventAndBoundsSpotCalls(t *testing.T) {
	cfgPath := filepath.Join(t.TempDir(), "kubelet-config.yaml")
	if err := os.WriteFile(cfgPath, []byte("shutdownGracePeriod: 30s\nshutdownGracePeriodCriticalPods: 15s\n"), 0o644); err != nil {
		t.Fatal(err)
	}
	origKubelet := hostKubeletConfigPath
	hostKubeletConfigPath = cfgPath
	defer func() { hostKubeletConfigPath = origKubelet }()
	t.Setenv("HIBERNAUT_KUBELET_CONFIG_PATH", cfgPath)

	pod := &corev1.Pod{
		ObjectMeta: metav1.ObjectMeta{
			Name:        "p-grace",
			Namespace:   "default",
			Annotations: map[string]string{annMigrationName: "mig-p-grace"},
		},
	}
	intent := captureIntent{shouldCapture: true, preemptedNode: "n1"}

	// Both GPU and CPU Flex-Start nodes skip warning Events while preserving gauge and 13s clamp.
	for _, nodeClass := range []string{"gpu", "cpu"} {
		t.Run("flex_"+nodeClass, func(t *testing.T) {
			k8sClient := k8sfake.NewSimpleClientset(&corev1.Node{
				ObjectMeta: metav1.ObjectMeta{Name: "n1", Labels: map[string]string{labelGKEFlexStart: "true"}},
			})
			reg := metrics.NewRegistry(false)
			a := &HibernautAgent{
				nodeName:  "n1",
				nodeClass: nodeClass,
				clientset: k8sClient,
				metrics:   reg,
				log:       logr.Discard(),
			}
			if got := a.computeCaptureTimeout(pod, intent, "GCESpotPreemption"); got != 13*time.Second {
				t.Fatalf("got %v, want 13s", got)
			}
			rendered := reg.RenderText()
			if !strings.Contains(rendered, "hibernaut_kubelet_noncritical_grace_seconds 15.00") ||
				!strings.Contains(rendered, "hibernaut_kubelet_grace_insufficient 1") {
				t.Fatalf("missing kubelet grace gauge: %s", rendered)
			}
			evs, _ := k8sClient.CoreV1().Events("").List(context.Background(), metav1.ListOptions{})
			if len(evs.Items) != 0 {
				t.Fatalf("expected 0 Events on Flex-Start %s node, got %d", nodeClass, len(evs.Items))
			}
		})
	}

	// Non-Flex-Start GPU bounds eventRefsForPod context to <= 1s and skips it when rate-limited.
	t.Run("spot_gpu_bounded_and_rate_limited", func(t *testing.T) {
		k8sClient := k8sfake.NewSimpleClientset(&corev1.Node{
			ObjectMeta: metav1.ObjectMeta{Name: "n1"},
		})
		dyn := dynamicfake.NewSimpleDynamicClientWithCustomListKinds(
			runtime.NewScheme(),
			map[schema.GroupVersionResource]string{hibernautGVR: "HibernautList"},
		)
		var dynGets atomic.Int32
		dyn.PrependReactor("get", "hibernauts", func(act k8stesting.Action) (bool, runtime.Object, error) {
			dynGets.Add(1)
			return false, nil, nil
		})
		var evDeadlineOK atomic.Bool
		k8sClient.PrependReactor("create", "events", func(act k8stesting.Action) (bool, runtime.Object, error) {
			if ca, ok := act.(interface{ GetContext() context.Context }); ok {
				if dl, has := ca.GetContext().Deadline(); has && time.Until(dl) <= 1100*time.Millisecond {
					evDeadlineOK.Store(true)
				}
			}
			return false, nil, nil
		})
		a := &HibernautAgent{
			nodeName:  "n1",
			clientset: k8sClient,
			dynClient: dyn,
			log:       logr.Discard(),
		}
		a.computeCaptureTimeout(pod, intent, "GCESpotPreemption")
		if dynGets.Load() != 1 {
			t.Fatalf("first call dynGets = %d, want 1", dynGets.Load())
		}
		a.computeCaptureTimeout(pod, intent, "GCESpotPreemption")
		if dynGets.Load() != 1 {
			t.Fatalf("rate-limited second call should skip eventRefsForPod, got dynGets = %d", dynGets.Load())
		}
	})
}

func TestFlexStartCaptureTimeoutAndACPICap(t *testing.T) {
	now := time.Date(2026, 12, 12, 10, 0, 0, 0, time.UTC)
	pod := &corev1.Pod{ObjectMeta: metav1.ObjectMeta{Name: "p1", Namespace: "default"}}
	intent := captureIntent{shouldCapture: true}

	// Point host kubelet config override to a missing file (GNS off/unreadable).
	tmpDir := t.TempDir()
	origKubelet := hostKubeletConfigPath
	hostKubeletConfigPath = filepath.Join(tmpDir, "missing-kubelet-config")
	defer func() { hostKubeletConfigPath = origKubelet }()
	t.Setenv("HIBERNAUT_KUBELET_CONFIG_PATH", hostKubeletConfigPath)
	t.Setenv("HIBERNAUT_SPOT_CAPTURE_TIMEOUT_SECONDS", "110")

	flexAgent := &HibernautAgent{
		log:               logr.Discard(),
		flexStartResolved: true,
		isFlexStartNode:   true,
		flexNowFn:         func() time.Time { return now },
	}
	// Default ACPI cap is 78s on Flex-Start when host kubelet config is missing (deterministic path override).
	if got := flexAgent.computeCaptureTimeout(pod, intent, "GCESpotPreemption"); got != 78*time.Second {
		t.Fatalf("default Flex ACPI timeout = %v, want 78s", got)
	}
	t.Setenv("HIBERNAUT_FLEX_ACPI_CAPTURE_TIMEOUT_SECONDS", "65")
	if got := flexAgent.computeCaptureTimeout(pod, intent, "GCESpotPreemption"); got != 65*time.Second {
		t.Fatalf("custom Flex ACPI timeout = %v, want 65s", got)
	}
	t.Setenv("HIBERNAUT_FLEX_ACPI_CAPTURE_TIMEOUT_SECONDS", "not-a-number")
	if got := flexAgent.computeCaptureTimeout(pod, intent, "GCESpotPreemption"); got != 78*time.Second {
		t.Fatalf("malformed Flex ACPI timeout = %v, want 78s fallback", got)
	}
	t.Setenv("HIBERNAUT_FLEX_ACPI_CAPTURE_TIMEOUT_SECONDS", "3")
	if got := flexAgent.computeCaptureTimeout(pod, intent, "GCESpotPreemption"); got != 10*time.Second {
		t.Fatalf("low clamped Flex ACPI timeout = %v, want 10s", got)
	}
	t.Setenv("HIBERNAUT_FLEX_ACPI_CAPTURE_TIMEOUT_SECONDS", "500")
	if got := flexAgent.computeCaptureTimeout(pod, intent, "GCESpotPreemption"); got != 88*time.Second {
		t.Fatalf("high clamped Flex ACPI timeout = %v, want 88s", got)
	}
	nonFlex := &HibernautAgent{log: logr.Discard(), flexStartResolved: true, isFlexStartNode: false}
	if got := nonFlex.computeCaptureTimeout(pod, intent, "GCESpotPreemption"); got != 110*time.Second {
		t.Fatalf("non-Flex timeout = %v, want 110s", got)
	}

	// persistWorkloadStateTimeout also applies Flex ACPI cap when GNS is unreadable.
	t.Setenv("HIBERNAUT_FLEX_ACPI_CAPTURE_TIMEOUT_SECONDS", "40")
	flexAgent.preemptionDetectedAt = time.Now().Add(-30 * time.Second)
	nonFlex.preemptionDetectedAt = flexAgent.preemptionDetectedAt
	flexPersist := flexAgent.persistWorkloadStateTimeout(pod)
	nonFlexPersist := nonFlex.persistWorkloadStateTimeout(pod)
	if flexPersist >= nonFlexPersist || flexPersist > 10*time.Second {
		t.Fatalf("expected Flex ACPI persist timeout capped below non-Flex (flex=%v nonFlex=%v)", flexPersist, nonFlexPersist)
	}
	flexAgent.preemptionDetectedAt = time.Time{}

	// PENDING_STOP budget overrides capture timeout when active (non-GNS reason).
	flexAgent.shutdownDetailsPending = true
	flexAgent.shutdownMaxDuration = 250 * time.Second
	flexAgent.shutdownRequestTime = now
	flexAgent.shutdownDetectedAt = now
	if got := flexAgent.computeCaptureTimeout(pod, intent, "GCESpotPreemption"); got != 240*time.Second {
		t.Fatalf("PENDING_STOP capture timeout = %v, want 240s", got)
	}

	// Readable kubelet config with default GKE 30s/15s GNS preserves 13s non-critical budget on Flex-Start.
	cfgPath := filepath.Join(tmpDir, "kubelet-config.yaml")
	if err := os.WriteFile(cfgPath, []byte("shutdownGracePeriod: 30s\nshutdownGracePeriodCriticalPods: 15s\n"), 0o644); err != nil {
		t.Fatal(err)
	}
	hostKubeletConfigPath = cfgPath
	flexAgent.shutdownDetailsPending = false
	if got := flexAgent.computeCaptureTimeout(pod, intent, "GCESpotPreemption"); got != 13*time.Second {
		t.Fatalf("Flex-Start 30s/15s GNS capture timeout = %v, want 13s", got)
	}

	// FlexStartPlannedHandoff bypasses the 13s Spot/GNS clamp even when preemptedNode is set,
	// capping at max(5s, until(T_term)-10s) bounded by TGPS-10s and cfgTimeout.
	plannedNode := &corev1.Node{
		ObjectMeta: metav1.ObjectMeta{
			Name:   "flex-planned",
			Labels: map[string]string{"cloud.google.com/gke-flex-start": "true"},
			Annotations: map[string]string{
				annGKEMachineTerminationDatetime: now.Add(160 * time.Second).Format(time.RFC3339),
			},
		},
	}
	flexAgent.nodeName = "flex-planned"
	flexAgent.clientset = k8sfake.NewSimpleClientset(plannedNode)
	plannedIntent := captureIntent{shouldCapture: true, preemptedNode: "flex-planned", reasonLabel: reasonFlexStartPlannedHandoff}
	if got := flexAgent.computeCaptureTimeout(pod, plannedIntent, reasonFlexStartPlannedHandoff); got != 150*time.Second {
		t.Fatalf("FlexStartPlannedHandoff timeout = %v, want 150s (until T_term - 10s)", got)
	}
	podShortTGPS := pod.DeepCopy()
	podShortTGPS.Spec.TerminationGracePeriodSeconds = ptr.To[int64](100)
	if got := flexAgent.computeCaptureTimeout(podShortTGPS, plannedIntent, reasonFlexStartPlannedHandoff); got != 90*time.Second {
		t.Fatalf("FlexStartPlannedHandoff short TGPS timeout = %v, want 90s", got)
	}
	// Very close deadline floors at 5s.
	flexAgent.flexNowFn = func() time.Time { return now.Add(158 * time.Second) }
	if got := flexAgent.computeCaptureTimeout(pod, plannedIntent, reasonFlexStartPlannedHandoff); got != 5*time.Second {
		t.Fatalf("FlexStartPlannedHandoff floor timeout = %v, want 5s", got)
	}
}

func TestMaybeTriggerPlannedFlexStartCapture(t *testing.T) {
	base := time.Date(2026, 12, 12, 12, 0, 0, 0, time.UTC)
	curNow := base
	node := &corev1.Node{
		ObjectMeta: metav1.ObjectMeta{
			Name:   "flex-1",
			Labels: map[string]string{"cloud.google.com/gke-flex-start": "true"},
			Annotations: map[string]string{
				annGKEMachineTerminationDatetime: base.Add(10 * time.Minute).Format(time.RFC3339),
			},
		},
	}
	k8sClient := k8sfake.NewSimpleClientset(node)
	a := &HibernautAgent{
		nodeName:  "flex-1",
		clientset: k8sClient,
		log:       logr.Discard(),
		flexNowFn: func() time.Time { return curNow },
	}
	gpuPod := &corev1.Pod{
		ObjectMeta: metav1.ObjectMeta{
			Name:        "train-0",
			Namespace:   "default",
			UID:         "pod-uid-1",
			Annotations: map[string]string{annMigrationName: "train-mig"},
		},
		Spec: corev1.PodSpec{
			Containers: []corev1.Container{{
				Name:      "trainer",
				Resources: corev1.ResourceRequirements{Limits: corev1.ResourceList{"nvidia.com/gpu": resource.MustParse("1")}},
			}},
		},
	}
	sm := &unstructured.Unstructured{
		Object: map[string]interface{}{
			"status": map[string]interface{}{"lastSnapshotDuration": "45s"},
		},
	}
	// Lead = 45s + 60s = 105s; at T-10m should not trigger.
	if a.maybeTriggerPlannedFlexStartCapture(context.Background(), gpuPod, sm) {
		t.Fatal("triggered planned capture too early")
	}
	// At T-100s (inside 105s window) should trigger once.
	curNow = base.Add(10*time.Minute - 100*time.Second)
	if !a.maybeTriggerPlannedFlexStartCapture(context.Background(), gpuPod, sm) {
		t.Fatal("expected planned capture inside lead window")
	}
	// Same UID + same deadline is deduplicated.
	if a.maybeTriggerPlannedFlexStartCapture(context.Background(), gpuPod, sm) {
		t.Fatal("expected duplicate planned capture suppressed for same deadline")
	}
	// Second Pod UID for the same Hibernaut CR + same deadline is also deduplicated (no thrash),
	// and exits before querying ReplicaSet/Deployment for RS-owned Pods.
	gpuPodReplacement := gpuPod.DeepCopy()
	gpuPodReplacement.UID = "pod-uid-2"
	isCtrl := true
	gpuPodReplacement.OwnerReferences = []metav1.OwnerReference{{Kind: workload.KindReplicaSet, Name: "demo-rs", UID: "rs-uid", Controller: &isCtrl}}
	actionsBefore := len(k8sClient.Actions())
	if a.maybeTriggerPlannedFlexStartCapture(context.Background(), gpuPodReplacement, sm) {
		t.Fatal("expected second UID for same Hibernaut and deadline suppressed")
	}
	for _, act := range k8sClient.Actions()[actionsBefore:] {
		if act.GetResource().Resource == "replicasets" || act.GetResource().Resource == "deployments" {
			t.Fatalf("expected dedup short-circuit before RS/Deployment lookup, got %+v", act)
		}
	}
	// Pod started or restored after windowStart (T_term - lead) is skipped even on a fresh migration name.
	lateStart := metav1.NewTime(curNow.Add(-1 * time.Second))
	latePod := gpuPod.DeepCopy()
	latePod.UID = "pod-uid-late"
	latePod.Annotations = map[string]string{annMigrationName: "other-mig"}
	latePod.Status.StartTime = &lateStart
	if a.maybeTriggerPlannedFlexStartCapture(context.Background(), latePod, sm) {
		t.Fatal("expected Pod started after planned window opened to be skipped")
	}
	lateRestored := gpuPod.DeepCopy()
	lateRestored.UID = "pod-uid-restored"
	lateRestored.Annotations = map[string]string{
		annMigrationName:              "other-mig-2",
		workload.AnnotationRestoredAt: curNow.Add(-1 * time.Second).Format(time.RFC3339),
	}
	if a.maybeTriggerPlannedFlexStartCapture(context.Background(), lateRestored, sm) {
		t.Fatal("expected Pod restored after planned window opened to be skipped")
	}
	// classifyCaptureIntent with FlexStartPlannedHandoff sets preemptedNode to cordon expiring node.
	t.Setenv("STORAGE_PROVIDER", "s3")
	intent := a.classifyCaptureIntent(context.Background(), gpuPod, reasonFlexStartPlannedHandoff)
	if !intent.shouldCapture || intent.preemptedNode != "flex-1" || intent.reasonLabel != reasonFlexStartPlannedHandoff {
		t.Fatalf("FlexStartPlannedHandoff intent = %+v, want preemptedNode=flex-1", intent)
	}
	// Updated deadline re-arms cleanly (clear cached node expiry by updating fake node + resetting timestamp).
	nodeUpdated := node.DeepCopy()
	nodeUpdated.Annotations[annGKEMachineTerminationDatetime] = curNow.Add(30 * time.Second).Format(time.RFC3339)
	if _, err := k8sClient.CoreV1().Nodes().Update(context.Background(), nodeUpdated, metav1.UpdateOptions{}); err != nil {
		t.Fatal(err)
	}
	a.nodeCacheMu.Lock()
	a.cachedNodeAt = time.Time{}
	a.nodeCacheMu.Unlock()
	if !a.maybeTriggerPlannedFlexStartCapture(context.Background(), gpuPod, sm) {
		t.Fatal("expected planned capture to trigger again on new termination deadline")
	}
	// Malformed timestamp ignored safely.
	nodeBad := nodeUpdated.DeepCopy()
	nodeBad.Annotations[annGKEMachineTerminationDatetime] = "not-rfc3339"
	_, _ = k8sClient.CoreV1().Nodes().Update(context.Background(), nodeBad, metav1.UpdateOptions{})
	a.nodeCacheMu.Lock()
	a.cachedNodeAt = time.Time{}
	a.nodeCacheMu.Unlock()
	if a.maybeTriggerPlannedFlexStartCapture(context.Background(), gpuPod, sm) {
		t.Fatal("expected malformed termination timestamp ignored")
	}
	// Non-Flex node never triggers.
	nonFlex := &HibernautAgent{
		nodeName:          "spot-1",
		clientset:         k8sClient,
		flexStartResolved: true,
		isFlexStartNode:   false,
		log:               logr.Discard(),
		flexNowFn:         func() time.Time { return curNow },
	}
	if nonFlex.maybeTriggerPlannedFlexStartCapture(context.Background(), gpuPod, sm) {
		t.Fatal("expected non-Flex node to skip planned capture")
	}
}
