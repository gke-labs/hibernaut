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
	"bytes"
	"context"
	"crypto/tls"
	"encoding/json"
	"errors"
	"fmt"
	"go/ast"
	"go/parser"
	"go/token"
	"net"
	"net/http"
	"net/http/httptest"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/go-logr/logr"
	authenticationv1 "k8s.io/api/authentication/v1"
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/runtime"
	dynamicfake "k8s.io/client-go/dynamic/fake"
	k8sfake "k8s.io/client-go/kubernetes/fake"
	k8stesting "k8s.io/client-go/testing"
	"k8s.io/utils/ptr"

	"github.com/gke-labs/hibernaut/pkg/internalauth"
	"github.com/gke-labs/hibernaut/pkg/metrics"
	"github.com/gke-labs/hibernaut/pkg/workload"
)

func TestClassifyAgentActionForbiddenReason_TypedDenialsAndNoBareNodeSubstring(t *testing.T) {
	cases := []struct {
		name            string
		isAuthErr       bool
		err             error
		forwardedReason string
		want            string
	}{
		{
			name:      "auth_error",
			isAuthErr: true,
			err:       errors.New("unauthenticated token on node x"),
			want:      agentActionDenyAuthFailed,
		},
		{
			name: "fenced_denial_with_node_text_not_mislabeled",
			err:  newAgentActionDenial(agentActionDenyFenced, "forbidden: Hibernaut ml/m1 is actively held (currentNode=\"n1\" targetNode=\"n2\")"),
			want: agentActionDenyFenced,
		},
		{
			name: "wrapped_fenced_denial_classified_via_errors_as",
			err:  fmt.Errorf("outer wrap: %w", newAgentActionDenial(agentActionDenyFenced, "forbidden: fenced caller node")),
			want: agentActionDenyFenced,
		},
		{
			name: "node_scope_denial",
			err:  newAgentActionDenial(agentActionDenyNodeScope, "forbidden: pod ml/p1 is scheduled on \"n1\", not caller node \"n2\""),
			want: agentActionDenyNodeScope,
		},
		{
			name: "snapshot_scope_with_node_text_not_mislabeled",
			err:  newAgentActionDenial(agentActionDenySnapshotScope, "forbidden: snapshotID \"s1\" is not authorized for pod ml/p1 on node \"n1\""),
			want: agentActionDenySnapshotScope,
		},
		{
			name: "invalid_request_with_node_text_not_mislabeled",
			err:  newAgentActionDenial(agentActionDenyInvalidReq, "forbidden: invalid Workload Identity audience \"bad\" from node \"n1\""),
			want: agentActionDenyInvalidReq,
		},
		{
			name: "policy_with_node_text_not_mislabeled",
			err:  newAgentActionDenial(agentActionDenyPolicy, "forbidden: pod ml/p1 on node n1 is already restored"),
			want: agentActionDenyPolicy,
		},
		{
			name:            "forwarded_header_propagates_real_reason",
			forwardedReason: agentActionDenySnapshotScope,
			want:            agentActionDenySnapshotScope,
		},
		{
			name:            "unrecognized_forwarded_header_clamps_to_policy",
			forwardedReason: "attacker-high-cardinality-reason",
			want:            agentActionDenyPolicy,
		},
		{
			name: "untyped_error_falls_back_to_policy_even_with_node_text",
			err:  errors.New("forbidden: something mentioning node and currentNode=n1"),
			want: agentActionDenyPolicy,
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			got := classifyAgentActionForbiddenReason(tc.isAuthErr, tc.err, tc.forwardedReason)
			if got != tc.want {
				t.Fatalf("classifyAgentActionForbiddenReason = %q, want %q", got, tc.want)
			}
		})
	}
}

// TestSecurityHA_AllForbiddenSitesUseTypedAgentActionDenial parses security_ha.go to guarantee
// every single "forbidden:" / "forbidden ..." denial site returns a typed newAgentActionDenial
// with one of the bounded reason constants (zero untyped fmt.Errorf/errors.New forbidden sites).
func TestSecurityHA_AllForbiddenSitesUseTypedAgentActionDenial(t *testing.T) {
	fset := token.NewFileSet()
	fileAST, err := parser.ParseFile(fset, "security_ha.go", nil, 0)
	if err != nil {
		t.Fatalf("ParseFile(security_ha.go): %v", err)
	}

	validReasonIdents := map[string]bool{
		"agentActionDenyAuthFailed":    true,
		"agentActionDenyFenced":        true,
		"agentActionDenyNodeScope":     true,
		"agentActionDenySnapshotScope": true,
		"agentActionDenyInvalidReq":    true,
		"agentActionDenyPolicy":        true,
	}

	var untypedForbidden []string
	var invalidTypedReasons []string
	typedCount := 0

	ast.Inspect(fileAST, func(n ast.Node) bool {
		call, ok := n.(*ast.CallExpr)
		if !ok {
			return true
		}
		switch fn := call.Fun.(type) {
		case *ast.SelectorExpr:
			pkgIdent, ok := fn.X.(*ast.Ident)
			if !ok {
				return true
			}
			if (pkgIdent.Name == "fmt" && fn.Sel.Name == "Errorf") || (pkgIdent.Name == "errors" && fn.Sel.Name == "New") {
				if len(call.Args) > 0 {
					if lit, ok := call.Args[0].(*ast.BasicLit); ok && lit.Kind == token.STRING {
						if unq, uErr := strconv.Unquote(lit.Value); uErr == nil {
							if strings.Contains(strings.ToLower(unq), "forbidden") {
								pos := fset.Position(call.Pos())
								untypedForbidden = append(untypedForbidden, fmt.Sprintf("%s:%d: %q", pos.Filename, pos.Line, unq))
							}
						}
					}
				}
			}
		case *ast.Ident:
			if fn.Name == "newAgentActionDenial" {
				typedCount++
				if len(call.Args) < 2 {
					pos := fset.Position(call.Pos())
					invalidTypedReasons = append(invalidTypedReasons, fmt.Sprintf("%s:%d: too few args", pos.Filename, pos.Line))
					return true
				}
				reasonIdent, ok := call.Args[0].(*ast.Ident)
				if !ok || !validReasonIdents[reasonIdent.Name] {
					pos := fset.Position(call.Pos())
					invalidTypedReasons = append(invalidTypedReasons, fmt.Sprintf("%s:%d: non-bounded reason arg %T", pos.Filename, pos.Line, call.Args[0]))
				}
			}
		}
		return true
	})

	if len(untypedForbidden) > 0 {
		t.Fatalf("found untyped forbidden error sites in security_ha.go (must use newAgentActionDenial):\n%s", strings.Join(untypedForbidden, "\n"))
	}
	if len(invalidTypedReasons) > 0 {
		t.Fatalf("found invalid newAgentActionDenial calls:\n%s", strings.Join(invalidTypedReasons, "\n"))
	}
	if typedCount < 60 {
		t.Fatalf("expected >= 60 typed newAgentActionDenial sites in security_ha.go, got %d", typedCount)
	}
}

func TestMarkPodRestoreDone_PendingAnnotationRequiresCRMatch(t *testing.T) {
	ctx := context.Background()
	snapAbandoned := workload.FormatShardedSnapshotID("abandoned-p", time.Unix(1796005100, 0))
	snapActual := workload.FormatShardedSnapshotID("actual-p", time.Unix(1796005000, 0))
	snapOtherPrev := workload.FormatShardedSnapshotID("other-prev", time.Unix(1796004900, 0))
	snapExhausted := workload.FormatShardedSnapshotID("exh-snap", time.Unix(1796004800, 0))
	snapIncompat := workload.FormatShardedSnapshotID("incompat-s", time.Unix(1796004700, 0))

	pendingPod := &corev1.Pod{
		ObjectMeta: metav1.ObjectMeta{
			Name:      "pend-pod-0",
			Namespace: "ml",
			UID:       "uid-pend-0",
			Labels: map[string]string{
				labelEnabled:            "true",
				workload.LabelMigration: "job-pend",
				"job-name":              "job-pend",
			},
			Annotations: map[string]string{
				workload.AnnotationMigrationName: "job-pend",
				annRestoreFrom:                   pendingRestorePrefix + snapAbandoned,
			},
			OwnerReferences: []metav1.OwnerReference{{
				APIVersion:         "batch/v1",
				Kind:               "Job",
				Name:               "job-pend",
				UID:                "uid-job-pend",
				Controller:         ptr.To(true),
				BlockOwnerDeletion: ptr.To(true),
			}},
		},
		Spec: corev1.PodSpec{
			NodeName:   "node-a",
			Containers: []corev1.Container{{Name: "trainer"}},
		},
		Status: corev1.PodStatus{Phase: corev1.PodRunning},
	}

	directPod := pendingPod.DeepCopy()
	directPod.Name = "direct-pod-0"
	directPod.UID = "uid-direct-0"
	directPod.Annotations[annRestoreFrom] = snapActual

	sm := &unstructured.Unstructured{
		Object: map[string]interface{}{
			"apiVersion": "hibernaut.gke.io/v1alpha1",
			"kind":       "Hibernaut",
			"metadata":   map[string]interface{}{"name": "job-pend", "namespace": "ml"},
			"spec":       map[string]interface{}{"workloadKind": "Job", "workloadName": "job-pend"},
			"status": map[string]interface{}{
				"phase":                   "Restoring",
				"activePod":               "pend-pod-0",
				"activePodUID":            "uid-pend-0",
				"currentNode":             "node-a",
				"activeRestoreSnapshotID": snapActual,
				"inProgressSnapshotID":    snapAbandoned,
				"previousSnapshotID":      snapOtherPrev,
				"exhaustedSnapshotID":     snapExhausted,
				"incompatibleSnapshotIDs": []interface{}{snapIncompat},
				"lastSnapshotID":          snapActual,
			},
		},
	}

	k8sClient := k8sfake.NewSimpleClientset(pendingPod, directPod)
	k8sClient.PrependReactor("create", "tokenreviews", func(action k8stesting.Action) (bool, runtime.Object, error) {
		tr := action.(k8stesting.CreateAction).GetObject().(*authenticationv1.TokenReview)
		tr.Status = authenticationv1.TokenReviewStatus{
			Authenticated: true,
			User: authenticationv1.UserInfo{
				Username: "system:serviceaccount:hibernaut-system:hibernaut-agent-sa",
				Extra:    map[string]authenticationv1.ExtraValue{"authentication.kubernetes.io/node-name": {"node-a"}},
			},
		}
		return true, tr, nil
	})
	scheme, listKinds := newAdmissionFencingDynamicScheme(t)
	dynClient := dynamicfake.NewSimpleDynamicClientWithCustomListKinds(scheme, listKinds, sm)
	ctrl := &Controller{
		clientset:           k8sClient,
		webhookClientset:    k8sClient,
		dynClient:           dynClient,
		webhookDynClient:    dynClient,
		podNamespace:        "hibernaut-system",
		agentServiceAccount: "hibernaut-agent-sa",
		log:                 logr.Discard(),
	}

	post := func(reqPayload internalauth.AgentActionRequest) *httptest.ResponseRecorder {
		raw, _ := json.Marshal(reqPayload)
		req := httptest.NewRequest(http.MethodPost, internalauth.AgentActionPath, bytes.NewReader(raw))
		req.Header.Set("Authorization", "Bearer valid-tok")
		rec := httptest.NewRecorder()
		ctrl.handleAgentAction(rec, req)
		return rec
	}

	// 1. Stale retry sending empty ID, abandoned inProgressSnapshotID, previousSnapshotID, exhausted, or incompatible ID
	// on a pending: pod MUST all be rejected with 403 snapshot_scope.
	for _, tc := range []struct {
		name   string
		snapID string
	}{
		{"empty_snapshot_id_on_pending", ""},
		{"abandoned_in_progress_id", snapAbandoned},
		{"non_active_previous_id", snapOtherPrev},
		{"exhausted_id", snapExhausted},
		{"incompatible_id", snapIncompat},
	} {
		recDeny := post(internalauth.AgentActionRequest{
			Action:         internalauth.ActionMarkPodRestoreDone,
			NodeName:       "node-a",
			PodNamespace:   "ml",
			PodName:        "pend-pod-0",
			ExpectedPodUID: "uid-pend-0",
			SnapshotID:     tc.snapID,
		})
		if recDeny.Code != http.StatusForbidden {
			t.Fatalf("%s: expected 403 when pending: pod sends %q, got %d: %s", tc.name, tc.snapID, recDeny.Code, recDeny.Body.String())
		}
		if gotHdr := recDeny.Header().Get(agentActionDenyHeader); gotHdr != agentActionDenySnapshotScope {
			t.Fatalf("%s: expected %s=%q, got %q", tc.name, agentActionDenyHeader, agentActionDenySnapshotScope, gotHdr)
		}
	}

	// 2. Retry sending actual CR-authorized snapshot ID succeeds and updates pod restore-from.
	recActual := post(internalauth.AgentActionRequest{
		Action:         internalauth.ActionMarkPodRestoreDone,
		NodeName:       "node-a",
		PodNamespace:   "ml",
		PodName:        "pend-pod-0",
		ExpectedPodUID: "uid-pend-0",
		SnapshotID:     snapActual,
	})
	if recActual.Code != http.StatusOK {
		t.Fatalf("expected 200 for CR-authorized snapshot %s, got %d: %s", snapActual, recActual.Code, recActual.Body.String())
	}
	updatedPod, err := k8sClient.CoreV1().Pods("ml").Get(ctx, "pend-pod-0", metav1.GetOptions{})
	if err != nil {
		t.Fatal(err)
	}
	if updatedPod.Annotations[annRestoreFrom] != snapActual || updatedPod.Annotations["hibernaut.gke.io/restored"] != "true" {
		t.Fatalf("expected pod annotations updated to restored=true restore-from=%s, got %v", snapActual, updatedPod.Annotations)
	}

	// 3. Direct non-pending pod matching its own annotation still works even when CR activePod points elsewhere.
	_ = unstructured.SetNestedField(sm.Object, "direct-pod-0", "status", "activePod")
	_ = unstructured.SetNestedField(sm.Object, "uid-direct-0", "status", "activePodUID")
	_ = unstructured.SetNestedField(sm.Object, "", "status", "lastSnapshotID")
	_, _ = dynClient.Resource(hibernautGVR).Namespace("ml").UpdateStatus(ctx, sm, metav1.UpdateOptions{})
	recDirect := post(internalauth.AgentActionRequest{
		Action:         internalauth.ActionMarkPodRestoreDone,
		NodeName:       "node-a",
		PodNamespace:   "ml",
		PodName:        "direct-pod-0",
		ExpectedPodUID: "uid-direct-0",
		SnapshotID:     snapActual,
	})
	if recDirect.Code != http.StatusOK {
		t.Fatalf("expected 200 for non-pending pod matching livePod annotation, got %d: %s", recDirect.Code, recDirect.Body.String())
	}
}

func TestHandleAgentAction_Typed403ReasonsAndLeaderForwardingNoDoubleCount(t *testing.T) {
	now := time.Now().UTC()
	snapKnown := workload.FormatShardedSnapshotID("known-s", time.Unix(1796006000, 0))
	snapUnknown := workload.FormatShardedSnapshotID("unknown-s", time.Unix(1796006100, 0))

	podOnNodeA := &corev1.Pod{
		ObjectMeta: metav1.ObjectMeta{
			Name:      "pod-a",
			Namespace: "ml",
			UID:       "uid-pod-a",
			Labels: map[string]string{
				labelEnabled:            "true",
				workload.LabelMigration: "job-403",
				"job-name":              "job-403",
			},
			Annotations: map[string]string{
				workload.AnnotationMigrationName: "job-403",
				annRestoreFrom:                   snapKnown,
			},
			OwnerReferences: []metav1.OwnerReference{{
				APIVersion:         "batch/v1",
				Kind:               "Job",
				Name:               "job-403",
				UID:                "uid-job-403",
				Controller:         ptr.To(true),
				BlockOwnerDeletion: ptr.To(true),
			}},
		},
		Spec: corev1.PodSpec{
			NodeName:   "node-a",
			Containers: []corev1.Container{{Name: "trainer"}},
		},
		Status: corev1.PodStatus{Phase: corev1.PodRunning},
	}

	smHeldByB := &unstructured.Unstructured{
		Object: map[string]interface{}{
			"apiVersion": "hibernaut.gke.io/v1alpha1",
			"kind":       "Hibernaut",
			"metadata":   map[string]interface{}{"name": "job-403", "namespace": "ml"},
			"spec":       map[string]interface{}{"workloadKind": "Job", "workloadName": "job-403"},
			"status": map[string]interface{}{
				"phase":          "Running",
				"activePod":      "pod-other",
				"activePodUID":   "uid-pod-other",
				"currentNode":    "node-b",
				"lastSnapshotID": snapKnown,
			},
		},
	}

	k8sClient := k8sfake.NewSimpleClientset(podOnNodeA)
	k8sClient.PrependReactor("create", "tokenreviews", func(action k8stesting.Action) (bool, runtime.Object, error) {
		tr := action.(k8stesting.CreateAction).GetObject().(*authenticationv1.TokenReview)
		switch tr.Spec.Token {
		case "tok-node-a":
			tr.Status = authenticationv1.TokenReviewStatus{
				Authenticated: true,
				User: authenticationv1.UserInfo{
					Username: "system:serviceaccount:hibernaut-system:hibernaut-agent-sa",
					Extra:    map[string]authenticationv1.ExtraValue{"authentication.kubernetes.io/node-name": {"node-a"}},
				},
			}
		case "tok-node-b":
			tr.Status = authenticationv1.TokenReviewStatus{
				Authenticated: true,
				User: authenticationv1.UserInfo{
					Username: "system:serviceaccount:hibernaut-system:hibernaut-agent-sa",
					Extra:    map[string]authenticationv1.ExtraValue{"authentication.kubernetes.io/node-name": {"node-b"}},
				},
			}
		default:
			tr.Status = authenticationv1.TokenReviewStatus{Authenticated: false}
		}
		return true, tr, nil
	})
	scheme, listKinds := newAdmissionFencingDynamicScheme(t)
	dynClient := dynamicfake.NewSimpleDynamicClientWithCustomListKinds(scheme, listKinds, smHeldByB)

	ctrl := &Controller{
		clientset:           k8sClient,
		webhookClientset:    k8sClient,
		dynClient:           dynClient,
		webhookDynClient:    dynClient,
		podNamespace:        "hibernaut-system",
		agentServiceAccount: "hibernaut-agent-sa",
		log:                 logr.Discard(),
	}

	post := func(tok string, body any) *httptest.ResponseRecorder {
		raw, _ := json.Marshal(body)
		req := httptest.NewRequest(http.MethodPost, internalauth.AgentActionPath, bytes.NewReader(raw))
		req.Header.Set("Authorization", "Bearer "+tok)
		rec := httptest.NewRecorder()
		ctrl.handleAgentAction(rec, req)
		return rec
	}

	table := []struct {
		name       string
		tok        string
		req        any
		wantReason string
	}{
		{
			name: "auth_failed",
			tok:  "bad-token",
			req: internalauth.AgentActionRequest{
				Action:   internalauth.ActionDisownPod,
				NodeName: "node-a",
			},
			wantReason: agentActionDenyAuthFailed,
		},
		{
			name: "fenced",
			tok:  "tok-node-a",
			req: internalauth.AgentActionRequest{
				Action:         internalauth.ActionMarkPodRestoreDone,
				NodeName:       "node-a",
				PodNamespace:   "ml",
				PodName:        "pod-a",
				ExpectedPodUID: "uid-pod-a",
			},
			wantReason: agentActionDenyFenced,
		},
		{
			name: "node_scope",
			tok:  "tok-node-b",
			req: internalauth.AgentActionRequest{
				Action:         internalauth.ActionDisownPod,
				NodeName:       "node-b",
				PodNamespace:   "ml",
				PodName:        "pod-a",
				ExpectedPodUID: "uid-pod-a",
			},
			wantReason: agentActionDenyNodeScope,
		},
		{
			name: "snapshot_scope",
			tok:  "tok-node-b",
			req: internalauth.AgentActionRequest{
				Action:        internalauth.ActionRecordSnapshotGC,
				NodeName:      "node-b",
				PodNamespace:  "ml",
				HibernautName: "job-403",
				SnapshotID:    snapUnknown,
			},
			wantReason: agentActionDenySnapshotScope,
		},
		{
			name: "invalid_request",
			tok:  "tok-node-a",
			req: internalauth.AgentActionRequest{
				Action:   internalauth.ActionMintWIToken,
				NodeName: "node-a",
				Audience: "https://evil.example.com",
			},
			wantReason: agentActionDenyInvalidReq,
		},
		{
			name: "policy",
			tok:  "tok-node-a",
			req: internalauth.AgentActionRequest{
				Action:         internalauth.ActionDisownPod,
				NodeName:       "node-a",
				PodNamespace:   "kube-system",
				PodName:        "pod-a",
				ExpectedPodUID: "uid-pod-a",
			},
			wantReason: agentActionDenyPolicy,
		},
	}

	for _, tc := range table {
		t.Run(tc.name, func(t *testing.T) {
			rec := post(tc.tok, tc.req)
			if rec.Code != http.StatusForbidden {
				t.Fatalf("expected 403, got %d body=%s", rec.Code, rec.Body.String())
			}
			if got := rec.Header().Get(agentActionDenyHeader); got != tc.wantReason {
				t.Fatalf("expected %s=%q, got %q (body=%s)", agentActionDenyHeader, tc.wantReason, got, rec.Body.String())
			}
		})
	}

	// Leader -> Standby forwarding test: verify X-Hibernaut-Deny-Reason propagates real typed reason
	// from leader to standby WITHOUT double-counting in Prometheus on standby.
	t.Run("leader_to_standby_propagates_header_without_double_count", func(t *testing.T) {
		certPEM, keyPEM, err := generateWebhookTLSPEMAt("hibernaut-controller", "hibernaut-system", now)
		if err != nil {
			t.Fatal(err)
		}
		tlsCert, err := tls.X509KeyPair(certPEM, keyPEM)
		if err != nil {
			t.Fatal(err)
		}
		// Start leader HTTPS server on 127.0.0.1:ephemeral, intercepting DialContext to point :8443 -> listener.
		leaderSrv := httptest.NewUnstartedServer(http.HandlerFunc(ctrl.handleAgentAction))
		leaderSrv.TLS = &tls.Config{
			MinVersion:   tls.VersionTLS12,
			Certificates: []tls.Certificate{tlsCert},
		}
		leaderSrv.StartTLS()
		defer leaderSrv.Close()
		leaderAddr := leaderSrv.Listener.Addr().String()

		standby := &Controller{
			clientset:           k8sClient,
			webhookClientset:    k8sClient,
			dynClient:           dynClient,
			webhookDynClient:    dynClient,
			podNamespace:        "hibernaut-system",
			webhookSvcName:      "hibernaut-controller",
			agentServiceAccount: "hibernaut-agent-sa",
			log:                 logr.Discard(),
		}
		standby.leaderElectionEnabled.Store(true)
		standby.isLeader.Store(false)
		leaderName := "leader-pod-0"
		standby.currentLeaderID.Store(&leaderName)
		standby.setTLSCertificate(tlsCert, certPEM)
		standby.leaderFwdPodIP = "127.0.0.1"
		standby.leaderFwdLeaderID = leaderName
		standby.leaderFwdExpiresAt = time.Now().Add(time.Minute)
		tr := standby.sharedLeaderForwardTransport(certPEM, "hibernaut-controller.hibernaut-system.svc")
		tr.DialContext = func(ctx context.Context, network, _ string) (net.Conn, error) {
			var d net.Dialer
			return d.DialContext(ctx, network, leaderAddr)
		}

		beforeCount := parsePrometheusMetricValue(
			metrics.Default().RenderText(),
			fmt.Sprintf(`hibernaut_agent_action_forbidden_total{action=%q,reason=%q}`, workload.ActionAcquireRestoreSlot, agentActionDenyNodeScope),
		)

		slotPayload := workload.RestoreSlotRequest{
			AgentActionRequest: internalauth.AgentActionRequest{
				Action:         workload.ActionAcquireRestoreSlot,
				NodeName:       "node-b",
				PodNamespace:   "ml",
				PodName:        "pod-a",
				ExpectedPodUID: "uid-pod-a",
				SnapshotID:     snapKnown,
			},
			PodUID: "uid-pod-a",
		}
		raw, _ := json.Marshal(slotPayload)
		req := httptest.NewRequest(http.MethodPost, internalauth.AgentActionPath, bytes.NewReader(raw))
		req.Header.Set("Authorization", "Bearer tok-node-b")
		rec := httptest.NewRecorder()
		standby.handleAgentAction(rec, req)

		if rec.Code != http.StatusForbidden {
			t.Fatalf("expected forwarded 403 from leader, got %d body=%s", rec.Code, rec.Body.String())
		}
		if gotHdr := rec.Header().Get(agentActionDenyHeader); gotHdr != agentActionDenyNodeScope {
			t.Fatalf("expected standby to propagate leader %s=%q, got %q", agentActionDenyHeader, agentActionDenyNodeScope, gotHdr)
		}
		afterCount := parsePrometheusMetricValue(
			metrics.Default().RenderText(),
			fmt.Sprintf(`hibernaut_agent_action_forbidden_total{action=%q,reason=%q}`, workload.ActionAcquireRestoreSlot, agentActionDenyNodeScope),
		)
		// Leader incremented by 1; standby MUST NOT increment a second time (total delta == 1).
		if afterCount-beforeCount != 1 {
			t.Fatalf("expected exactly +1 Prometheus count (leader only, no standby double-count), got delta=%d (%d -> %d)", afterCount-beforeCount, beforeCount, afterCount)
		}
	})

	// Mixed-version upgrade safety: legacy leader returns HTTP 403 without X-Hibernaut-Deny-Reason header.
	// Standby must clamp cleanly to policy and NOT double-count standby Prometheus counter.
	t.Run("legacy_leader_missing_deny_header_clamps_to_policy_no_double_count", func(t *testing.T) {
		certPEM, keyPEM, err := generateWebhookTLSPEMAt("hibernaut-controller", "hibernaut-system", now)
		if err != nil {
			t.Fatal(err)
		}
		tlsCert, err := tls.X509KeyPair(certPEM, keyPEM)
		if err != nil {
			t.Fatal(err)
		}
		legacyLeaderSrv := httptest.NewUnstartedServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			// Legacy leader emits 403 JSON without X-Hibernaut-Deny-Reason header.
			writeAgentActionJSON(w, http.StatusForbidden, workload.RestoreSlotResponse{
				AgentActionResponse: internalauth.AgentActionResponse{Error: "forbidden: legacy node denial"},
			})
		}))
		legacyLeaderSrv.TLS = &tls.Config{
			MinVersion:   tls.VersionTLS12,
			Certificates: []tls.Certificate{tlsCert},
		}
		legacyLeaderSrv.StartTLS()
		defer legacyLeaderSrv.Close()
		legacyAddr := legacyLeaderSrv.Listener.Addr().String()

		standby := &Controller{
			clientset:           k8sClient,
			webhookClientset:    k8sClient,
			dynClient:           dynClient,
			webhookDynClient:    dynClient,
			podNamespace:        "hibernaut-system",
			webhookSvcName:      "hibernaut-controller",
			agentServiceAccount: "hibernaut-agent-sa",
			log:                 logr.Discard(),
		}
		standby.leaderElectionEnabled.Store(true)
		standby.isLeader.Store(false)
		leaderName := "legacy-leader-0"
		standby.currentLeaderID.Store(&leaderName)
		standby.setTLSCertificate(tlsCert, certPEM)
		standby.leaderFwdPodIP = "127.0.0.1"
		standby.leaderFwdLeaderID = leaderName
		standby.leaderFwdExpiresAt = time.Now().Add(time.Minute)
		tr := standby.sharedLeaderForwardTransport(certPEM, "hibernaut-controller.hibernaut-system.svc")
		tr.DialContext = func(ctx context.Context, network, _ string) (net.Conn, error) {
			var d net.Dialer
			return d.DialContext(ctx, network, legacyAddr)
		}

		policyBefore := parsePrometheusMetricValue(
			metrics.Default().RenderText(),
			fmt.Sprintf(`hibernaut_agent_action_forbidden_total{action=%q,reason=%q}`, workload.ActionAcquireRestoreSlot, agentActionDenyPolicy),
		)

		slotPayload := workload.RestoreSlotRequest{
			AgentActionRequest: internalauth.AgentActionRequest{
				Action:         workload.ActionAcquireRestoreSlot,
				NodeName:       "node-b",
				PodNamespace:   "ml",
				PodName:        "pod-a",
				ExpectedPodUID: "uid-pod-a",
				SnapshotID:     snapKnown,
			},
			PodUID: "uid-pod-a",
		}
		raw, _ := json.Marshal(slotPayload)
		req := httptest.NewRequest(http.MethodPost, internalauth.AgentActionPath, bytes.NewReader(raw))
		req.Header.Set("Authorization", "Bearer tok-node-b")
		rec := httptest.NewRecorder()
		standby.handleAgentAction(rec, req)

		if rec.Code != http.StatusForbidden {
			t.Fatalf("expected forwarded 403 from legacy leader, got %d body=%s", rec.Code, rec.Body.String())
		}
		if gotHdr := rec.Header().Get(agentActionDenyHeader); gotHdr != agentActionDenyPolicy {
			t.Fatalf("expected standby to clamp missing leader header to %q, got %q", agentActionDenyPolicy, gotHdr)
		}
		policyAfter := parsePrometheusMetricValue(
			metrics.Default().RenderText(),
			fmt.Sprintf(`hibernaut_agent_action_forbidden_total{action=%q,reason=%q}`, workload.ActionAcquireRestoreSlot, agentActionDenyPolicy),
		)
		if policyAfter != policyBefore {
			t.Fatalf("expected standby NOT to double-count legacy forwarded 403, got %d -> %d", policyBefore, policyAfter)
		}
	})

	// Untyped upstream apiserver errors mentioning "forbidden" or "invalid" MUST return HTTP 500, not 403.
	t.Run("untyped_upstream_error_with_forbidden_or_invalid_returns_500", func(t *testing.T) {
		if isAgentActionForbiddenError(errors.New("upstream apiserver forbidden")) {
			t.Fatal("expected untyped error containing 'forbidden' NOT to match isAgentActionForbiddenError")
		}
		errK8s := k8sfake.NewSimpleClientset(podOnNodeA.DeepCopy())
		errK8s.PrependReactor("create", "tokenreviews", func(action k8stesting.Action) (bool, runtime.Object, error) {
			tr := action.(k8stesting.CreateAction).GetObject().(*authenticationv1.TokenReview)
			tr.Status = authenticationv1.TokenReviewStatus{
				Authenticated: true,
				User: authenticationv1.UserInfo{
					Username: "system:serviceaccount:hibernaut-system:hibernaut-agent-sa",
					Extra:    map[string]authenticationv1.ExtraValue{"authentication.kubernetes.io/node-name": {"node-a"}},
				},
			}
			return true, tr, nil
		})
		errK8s.PrependReactor("create", "serviceaccounts", func(k8stesting.Action) (bool, runtime.Object, error) {
			return true, nil, errors.New("apiserver backend returned invalid upstream response")
		})
		errCtrl := &Controller{
			clientset:           errK8s,
			webhookClientset:    errK8s,
			dynClient:           dynClient,
			webhookDynClient:    dynClient,
			podNamespace:        "hibernaut-system",
			agentServiceAccount: "hibernaut-agent-sa",
			log:                 logr.Discard(),
		}
		raw, _ := json.Marshal(internalauth.AgentActionRequest{
			Action:   internalauth.ActionMintWIToken,
			NodeName: "node-a",
			Audience: "https://iam.googleapis.com/projects/123/locations/global/workloadIdentityPools/p.svc.id.goog/providers/k8s",
		})
		req := httptest.NewRequest(http.MethodPost, internalauth.AgentActionPath, bytes.NewReader(raw))
		req.Header.Set("Authorization", "Bearer tok-node-a")
		rec := httptest.NewRecorder()
		errCtrl.handleAgentAction(rec, req)
		if rec.Code != http.StatusInternalServerError {
			t.Fatalf("expected HTTP 500 for upstream apiserver error containing 'invalid', got %d body=%s", rec.Code, rec.Body.String())
		}
	})
}
