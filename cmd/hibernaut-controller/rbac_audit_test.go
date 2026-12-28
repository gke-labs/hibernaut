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
	"bufio"
	"context"
	"errors"
	"fmt"
	"go/ast"
	"go/parser"
	"go/token"
	"io"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/go-logr/logr"
	batchv1 "k8s.io/api/batch/v1"
	corev1 "k8s.io/api/core/v1"
	rbacv1 "k8s.io/api/rbac/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/types"
	k8syaml "k8s.io/apimachinery/pkg/util/yaml"
	dynamicfake "k8s.io/client-go/dynamic/fake"
	k8sfake "k8s.io/client-go/kubernetes/fake"
	k8stesting "k8s.io/client-go/testing"
	"k8s.io/utils/ptr"

	"github.com/gke-labs/hibernaut/pkg/workload"
)

type renderedRBACSet struct {
	controllerClusterRole *rbacv1.ClusterRole
	controllerNSRole      *rbacv1.Role
	agentClusterRole      *rbacv1.ClusterRole
	agentNSRole           *rbacv1.Role
}

func renderChartRBAC(t *testing.T, extraArgs ...string) renderedRBACSet {
	t.Helper()
	helmBin := resolveHelmBinaryForAgentMountsTest(t)
	chartDir := filepath.Join("..", "..", "deploy", "charts", "gke-hibernaut")
	dig := "sha256:0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef"
	args := append([]string{"--set", "image.digest=" + dig}, extraArgs...)
	rawYAML, _, _ := renderHelmChartForAgentMountsTest(t, helmBin, chartDir, args...)

	var out renderedRBACSet
	reader := k8syaml.NewYAMLReader(bufio.NewReader(strings.NewReader(rawYAML)))
	for {
		docBytes, err := reader.Read()
		if errors.Is(err, io.EOF) {
			break
		}
		if err != nil {
			t.Fatalf("read rendered YAML: %v", err)
		}
		var obj unstructured.Unstructured
		if err := k8syaml.Unmarshal(docBytes, &obj.Object); err != nil {
			continue
		}
		if len(obj.Object) == 0 {
			continue
		}
		switch obj.GetKind() {
		case "ClusterRole":
			var cr rbacv1.ClusterRole
			if err := runtime.DefaultUnstructuredConverter.FromUnstructured(obj.Object, &cr); err != nil {
				t.Fatalf("convert ClusterRole %s: %v", obj.GetName(), err)
			}
			switch cr.Name {
			case "hibernaut-controller-role":
				out.controllerClusterRole = &cr
			case "hibernaut-agent-role":
				out.agentClusterRole = &cr
			}
		case "Role":
			var r rbacv1.Role
			if err := runtime.DefaultUnstructuredConverter.FromUnstructured(obj.Object, &r); err != nil {
				t.Fatalf("convert Role %s: %v", obj.GetName(), err)
			}
			switch r.Name {
			case "hibernaut-controller-ns-role":
				out.controllerNSRole = &r
			case "hibernaut-agent-ns-role":
				out.agentNSRole = &r
			}
		}
	}
	if out.controllerClusterRole == nil || out.controllerNSRole == nil || out.agentClusterRole == nil || out.agentNSRole == nil {
		t.Fatalf("missing rendered RBAC objects: ctrlCR=%v ctrlRole=%v agentCR=%v agentRole=%v",
			out.controllerClusterRole != nil, out.controllerNSRole != nil, out.agentClusterRole != nil, out.agentNSRole != nil)
	}
	return out
}

func rbacRulesAllow(rules []rbacv1.PolicyRule, apiGroup, resource, subresource, verb, resourceName string) bool {
	targetRes := resource
	if subresource != "" {
		targetRes = resource + "/" + subresource
	}
	for _, rule := range rules {
		if !slices.Contains(rule.APIGroups, apiGroup) && !slices.Contains(rule.APIGroups, "*") {
			continue
		}
		if !slices.Contains(rule.Resources, targetRes) && !slices.Contains(rule.Resources, "*") {
			continue
		}
		if !slices.Contains(rule.Verbs, verb) && !slices.Contains(rule.Verbs, "*") {
			continue
		}
		if len(rule.ResourceNames) > 0 {
			if resourceName == "" {
				// Wildcard / unnamed check (for static AST checks without literal resource name):
				// resourceNames-scoped rules still cover the resource/verb pair.
				return true
			}
			if !slices.Contains(rule.ResourceNames, resourceName) {
				continue
			}
		}
		return true
	}
	return false
}

func (s renderedRBACSet) controllerAllows(namespace, apiGroup, resource, subresource, verb, resourceName string) bool {
	if rbacRulesAllow(s.controllerClusterRole.Rules, apiGroup, resource, subresource, verb, resourceName) {
		return true
	}
	if namespace == "" || namespace == s.controllerNSRole.Namespace {
		return rbacRulesAllow(s.controllerNSRole.Rules, apiGroup, resource, subresource, verb, resourceName)
	}
	return false
}

func (s renderedRBACSet) agentAllows(namespace, apiGroup, resource, subresource, verb, resourceName string) bool {
	if rbacRulesAllow(s.agentClusterRole.Rules, apiGroup, resource, subresource, verb, resourceName) {
		return true
	}
	if namespace == "" || namespace == s.agentNSRole.Namespace {
		return rbacRulesAllow(s.agentNSRole.Rules, apiGroup, resource, subresource, verb, resourceName)
	}
	return false
}

func actionResourceName(act k8stesting.Action) string {
	switch a := act.(type) {
	case k8stesting.GetAction:
		return a.GetName()
	case k8stesting.DeleteAction:
		return a.GetName()
	case k8stesting.PatchAction:
		return a.GetName()
	case k8stesting.CreateAction:
		if obj := a.GetObject(); obj != nil {
			if m, ok := obj.(metav1.Object); ok {
				return m.GetName()
			}
		}
	case k8stesting.UpdateAction:
		if obj := a.GetObject(); obj != nil {
			if m, ok := obj.(metav1.Object); ok {
				return m.GetName()
			}
		}
	}
	return ""
}

func assertFakeActionsCoveredByRBAC(t *testing.T, label string, rbac renderedRBACSet, actions []k8stesting.Action) {
	t.Helper()
	if len(actions) == 0 {
		t.Fatalf("%s: expected at least one fake-clientset action, got 0", label)
	}
	for _, act := range actions {
		gvr := act.GetResource()
		verb := act.GetVerb()
		sub := act.GetSubresource()
		ns := act.GetNamespace()
		name := actionResourceName(act)
		// Create never matches resourceNames in Kubernetes RBAC.
		checkName := name
		if verb == "create" {
			checkName = ""
		}
		if !rbac.controllerAllows(ns, gvr.Group, gvr.Resource, sub, verb, checkName) {
			t.Errorf("%s: controller action NOT permitted by rendered RBAC: ns=%q group=%q resource=%q subresource=%q verb=%q name=%q",
				label, ns, gvr.Group, gvr.Resource, sub, verb, name)
		}
	}
}

func TestRenderedRBACLeastPrivilegeAndAbsence(t *testing.T) {
	holdOff := renderChartRBAC(t, "--set", "controller.multiKueueStockoutHold.enabled=false")
	holdOn := renderChartRBAC(t, "--set", "controller.multiKueueStockoutHold.enabled=true")

	type perm struct {
		group, resource, sub, verb, name string
	}

	// Permissions that MUST be absent from hibernaut-controller-role regardless of stockout-hold toggle.
	ctrlForbidden := []perm{
		{"events.k8s.io", "events", "", "get", ""},
		{"events.k8s.io", "events", "", "list", ""},
		{"events.k8s.io", "events", "", "watch", ""},
		{"events.k8s.io", "events", "", "create", ""},
		{"events.k8s.io", "events", "", "update", ""},
		{"events.k8s.io", "events", "", "patch", ""},
		{"", "namespaces", "", "get", ""},
		{"", "namespaces", "", "list", ""},
		{"", "namespaces", "", "watch", ""},
		{"", "events", "", "get", ""},
		{"", "events", "", "list", ""},
		{"", "events", "", "watch", ""},
		{"", "events", "", "update", ""},
		{"", "events", "", "patch", ""},
		{"", "persistentvolumeclaims", "", "list", ""},
		{"", "persistentvolumeclaims", "", "watch", ""},
		{"", "persistentvolumeclaims", "", "update", ""},
		{"", "persistentvolumeclaims", "", "patch", ""},
		{"apps", "statefulsets", "status", "get", ""},
		{"apps", "statefulsets", "status", "update", ""},
		{"apps", "statefulsets", "status", "patch", ""},
		{"batch", "jobs", "status", "get", ""},
		{"batch", "jobs", "status", "update", ""},
		{"batch", "jobs", "status", "patch", ""},
		{"jobset.x-k8s.io", "jobsets", "status", "get", ""},
		{"jobset.x-k8s.io", "jobsets", "status", "update", ""},
		{"jobset.x-k8s.io", "jobsets", "status", "patch", ""},
		{"kubeflow.org", "pytorchjobs", "status", "get", ""},
		{"kubeflow.org", "pytorchjobs", "status", "update", ""},
		{"kubeflow.org", "pytorchjobs", "status", "patch", ""},
		{"", "pods", "", "patch", ""},
		{"jobset.x-k8s.io", "jobsets", "", "patch", ""},
		{"kubeflow.org", "pytorchjobs", "", "patch", ""},
		{"kueue.x-k8s.io", "workloads", "", "patch", ""},
		{"kueue.x-k8s.io", "workloads", "status", "patch", ""},
		{"kueue.x-k8s.io", "localqueues", "", "patch", ""},
		{"hibernaut.gke.io", "hibernauts", "", "patch", ""},
		{"hibernaut.gke.io", "hibernauts", "status", "patch", ""},
		{"admissionregistration.k8s.io", "mutatingwebhookconfigurations", "", "patch", "z-hibernaut-webhook"},
	}

	// Permissions that MUST remain present on hibernaut-controller-role even with multiKueueStockoutHold.enabled=false.
	ctrlRequiredUngated := []perm{
		{"", "nodes", "", "get", ""},
		{"", "nodes", "", "list", ""},
		{"", "nodes", "", "watch", ""},
		{"", "nodes", "", "update", ""},
		{"", "nodes", "", "patch", ""},
		{"batch", "jobs", "", "get", ""},
		{"batch", "jobs", "", "list", ""},
		{"batch", "jobs", "", "watch", ""},
		{"batch", "jobs", "", "update", ""},
		{"batch", "jobs", "", "patch", ""},
		{"", "events", "", "create", ""},
		{"", "persistentvolumeclaims", "", "get", ""},
		{"jobset.x-k8s.io", "jobsets", "", "update", ""},
		{"kubeflow.org", "pytorchjobs", "", "update", ""},
		{"kueue.x-k8s.io", "workloads", "", "update", ""},
		{"kueue.x-k8s.io", "workloads", "status", "update", ""},
		{"kueue.x-k8s.io", "localqueues", "", "get", ""},
		{"kueue.x-k8s.io", "localqueues", "", "list", ""},
		{"kueue.x-k8s.io", "localqueues", "", "watch", ""},
		{"admissionregistration.k8s.io", "mutatingwebhookconfigurations", "", "get", "z-hibernaut-webhook"},
		{"admissionregistration.k8s.io", "mutatingwebhookconfigurations", "", "update", "z-hibernaut-webhook"},
	}

	for _, tc := range []struct {
		name string
		rbac renderedRBACSet
	}{
		{"stockoutHold=false", holdOff},
		{"stockoutHold=true", holdOn},
	} {
		for _, p := range ctrlForbidden {
			if rbacRulesAllow(tc.rbac.controllerClusterRole.Rules, p.group, p.resource, p.sub, p.verb, p.name) {
				t.Errorf("[%s] hibernaut-controller-role must NOT grant (%q, %q, %q, %q)", tc.name, p.group, p.resource, p.sub, p.verb)
			}
		}
		for _, p := range ctrlRequiredUngated {
			if !rbacRulesAllow(tc.rbac.controllerClusterRole.Rules, p.group, p.resource, p.sub, p.verb, p.name) {
				t.Errorf("[%s] hibernaut-controller-role MUST grant (%q, %q, %q, %q)", tc.name, p.group, p.resource, p.sub, p.verb)
			}
		}

		// Controller namespace-scoped Role checks.
		for _, p := range []perm{
			{"", "secrets", "", "patch", "hibernaut-webhook-tls"},
			{"", "secrets", "", "patch", "hibernaut-internal-auth"},
			{"coordination.k8s.io", "leases", "", "patch", "hibernaut-controller-leader"},
			{"", "configmaps", "", "patch", "hibernaut-restore-slots"},
		} {
			if rbacRulesAllow(tc.rbac.controllerNSRole.Rules, p.group, p.resource, p.sub, p.verb, p.name) {
				t.Errorf("[%s] hibernaut-controller-ns-role must NOT grant patch on %s/%s", tc.name, p.resource, p.name)
			}
		}
		for _, sa := range []string{"hibernaut-controller-sa", "hibernaut-agent-sa"} {
			if !rbacRulesAllow(tc.rbac.controllerNSRole.Rules, "", "serviceaccounts", "token", "create", sa) {
				t.Errorf("[%s] hibernaut-controller-ns-role MUST grant serviceaccounts/token:create for %s", tc.name, sa)
			}
		}

		// Agent ClusterRole checks.
		for _, p := range []perm{
			{"events.k8s.io", "events", "", "create", ""},
			{"events.k8s.io", "events", "", "patch", ""},
			{"events.k8s.io", "events", "", "update", ""},
			{"", "events", "", "patch", ""},
			{"", "events", "", "update", ""},
			{"", "events", "", "get", ""},
			{"hibernaut.gke.io", "hibernauts", "status", "patch", ""},
			{"", "pods", "", "update", ""},
			{"", "pods", "", "patch", ""},
			{"", "pods", "", "delete", ""},
			{"", "nodes", "", "update", ""},
			{"", "nodes", "", "patch", ""},
		} {
			if rbacRulesAllow(tc.rbac.agentClusterRole.Rules, p.group, p.resource, p.sub, p.verb, p.name) {
				t.Errorf("[%s] hibernaut-agent-role must NOT grant (%q, %q, %q, %q)", tc.name, p.group, p.resource, p.sub, p.verb)
			}
		}
		for _, p := range []perm{
			{"", "events", "", "create", ""},
			{"hibernaut.gke.io", "hibernauts", "status", "get", ""},
			{"hibernaut.gke.io", "hibernauts", "status", "update", ""},
		} {
			if !rbacRulesAllow(tc.rbac.agentClusterRole.Rules, p.group, p.resource, p.sub, p.verb, p.name) {
				t.Errorf("[%s] hibernaut-agent-role MUST grant (%q, %q, %q, %q)", tc.name, p.group, p.resource, p.sub, p.verb)
			}
		}
	}

	// Gate ONLY localqueues:update behind multiKueueStockoutHold.enabled.
	if rbacRulesAllow(holdOff.controllerClusterRole.Rules, "kueue.x-k8s.io", "localqueues", "", "update", "") {
		t.Error("hibernaut-controller-role must NOT grant localqueues:update when multiKueueStockoutHold.enabled=false")
	}
	if !rbacRulesAllow(holdOn.controllerClusterRole.Rules, "kueue.x-k8s.io", "localqueues", "", "update", "") {
		t.Error("hibernaut-controller-role MUST grant localqueues:update when multiKueueStockoutHold.enabled=true")
	}

	multiOn := renderChartRBAC(t, "--set", "multiNode.enabled=true")
	for _, gvr := range []struct{ group, resource string }{
		{"trainer.kubeflow.org", "trainjobs"},
		{"leaderworkerset.x-k8s.io", "leaderworkersets"},
	} {
		for _, verb := range []string{"get", "list", "watch"} {
			if rbacRulesAllow(holdOff.controllerClusterRole.Rules, gvr.group, gvr.resource, "", verb, "") {
				t.Errorf("hibernaut-controller-role must NOT grant (%s, %s, %s) when multiNode.enabled=false", gvr.group, gvr.resource, verb)
			}
			if !rbacRulesAllow(multiOn.controllerClusterRole.Rules, gvr.group, gvr.resource, "", verb, "") {
				t.Errorf("hibernaut-controller-role MUST grant (%s, %s, %s) when multiNode.enabled=true", gvr.group, gvr.resource, verb)
			}
		}
		for _, verb := range []string{"create", "update", "patch", "delete"} {
			if rbacRulesAllow(multiOn.controllerClusterRole.Rules, gvr.group, gvr.resource, "", verb, "") {
				t.Errorf("hibernaut-controller-role must NOT grant (%s, %s, %s) when multiNode.enabled=true", gvr.group, gvr.resource, verb)
			}
		}
	}
	rayOnly := renderChartRBAC(t, "--set", "multiNode.enabled=false", "--set", "multiNode.ray.enabled=true")
	rayOn := renderChartRBAC(t, "--set", "multiNode.enabled=true", "--set", "multiNode.ray.enabled=true")
	for _, res := range []string{"rayclusters", "rayjobs"} {
		for _, tc := range []struct {
			name string
			rbac renderedRBACSet
		}{
			{"default", holdOff},
			{"multiNodeOnly", multiOn},
			{"rayWithoutMultiNode", rayOnly},
		} {
			for _, verb := range []string{"get", "list", "watch", "create", "update", "patch", "delete"} {
				if rbacRulesAllow(tc.rbac.controllerClusterRole.Rules, "ray.io", res, "", verb, "") {
					t.Errorf("[%s] hibernaut-controller-role must NOT grant (ray.io, %s, %s)", tc.name, res, verb)
				}
				if rbacRulesAllow(tc.rbac.agentClusterRole.Rules, "ray.io", res, "", verb, "") {
					t.Errorf("[%s] hibernaut-agent-role must NOT grant (ray.io, %s, %s)", tc.name, res, verb)
				}
			}
		}
		for _, verb := range []string{"get", "list", "watch"} {
			if !rbacRulesAllow(rayOn.controllerClusterRole.Rules, "ray.io", res, "", verb, "") {
				t.Errorf("[rayOn] hibernaut-controller-role MUST grant (ray.io, %s, %s)", res, verb)
			}
		}
		for _, verb := range []string{"create", "update", "patch", "delete"} {
			if rbacRulesAllow(rayOn.controllerClusterRole.Rules, "ray.io", res, "", verb, "") {
				t.Errorf("[rayOn] hibernaut-controller-role must NOT grant (ray.io, %s, %s)", res, verb)
			}
		}
		if !rbacRulesAllow(rayOn.agentClusterRole.Rules, "ray.io", res, "", "get", "") {
			t.Errorf("[rayOn] hibernaut-agent-role MUST grant (ray.io, %s, get)", res)
		}
		for _, verb := range []string{"list", "watch", "create", "update", "patch", "delete"} {
			if rbacRulesAllow(rayOn.agentClusterRole.Rules, "ray.io", res, "", verb, "") {
				t.Errorf("[rayOn] hibernaut-agent-role must NOT grant (ray.io, %s, %s)", res, verb)
			}
		}
	}
}

func TestControllerActionsCoveredByRenderedRBAC(t *testing.T) {
	ctx := context.Background()
	holdOff := renderChartRBAC(t, "--set", "controller.multiKueueStockoutHold.enabled=false")
	holdOn := renderChartRBAC(t, "--set", "controller.multiKueueStockoutHold.enabled=true")

	newKueueWL := func(ns, name, ownerUID, queueName string, multiKueue bool) *unstructured.Unstructured {
		labels := map[string]interface{}{
			"kueue.x-k8s.io/job-uid": ownerUID,
		}
		if multiKueue {
			labels[workload.LabelKueueMultiKueueOrigin] = "mgr-cluster"
		}
		return &unstructured.Unstructured{
			Object: map[string]interface{}{
				"apiVersion": "kueue.x-k8s.io/v1beta2",
				"kind":       "Workload",
				"metadata": map[string]interface{}{
					"name":       name,
					"namespace":  ns,
					"generation": int64(1),
					"labels":     labels,
				},
				"spec": map[string]interface{}{
					"active":    true,
					"queueName": queueName,
				},
				"status": map[string]interface{}{
					"conditions": []interface{}{},
				},
			},
		}
	}

	newFailedSM := func(ns, name string) *unstructured.Unstructured {
		return &unstructured.Unstructured{
			Object: map[string]interface{}{
				"apiVersion": "hibernaut.gke.io/v1alpha1",
				"kind":       "Hibernaut",
				"metadata": map[string]interface{}{
					"name":      name,
					"namespace": ns,
					"uid":       "sm-uid-" + name,
				},
				"status": map[string]interface{}{
					"phase":   "Failed",
					"message": "capture failed under fallback-policy=Fail",
				},
			},
		}
	}

	// 1. fallback-policy: Fail halting across Job, JobSet, and PyTorchJob with multiKueueStockoutHold.enabled=false.
	t.Run("FallbackFailHaltingWithHoldDisabled", func(t *testing.T) {
		scheme, listKinds := newAdmissionFencingDynamicScheme(t)
		ns := "ml-work"

		jobObj := &batchv1.Job{
			ObjectMeta: metav1.ObjectMeta{Name: "train-job", Namespace: ns, UID: types.UID("job-uid-1")},
			Spec:       batchv1.JobSpec{Suspend: ptr.To(false)},
		}
		jsObj := &unstructured.Unstructured{
			Object: map[string]interface{}{
				"apiVersion": "jobset.x-k8s.io/v1alpha2",
				"kind":       "JobSet",
				"metadata":   map[string]interface{}{"name": "train-js", "namespace": ns, "uid": "js-uid-1"},
				"spec":       map[string]interface{}{"suspend": false},
			},
		}
		ptjObj := &unstructured.Unstructured{
			Object: map[string]interface{}{
				"apiVersion": "kubeflow.org/v1",
				"kind":       "PyTorchJob",
				"metadata":   map[string]interface{}{"name": "train-ptj", "namespace": ns, "uid": "ptj-uid-1"},
				"spec":       map[string]interface{}{"runPolicy": map[string]interface{}{"suspend": false}},
			},
		}
		wlJob := newKueueWL(ns, "wl-job", "job-uid-1", "lq-main", false)
		wlJS := newKueueWL(ns, "wl-js", "js-uid-1", "lq-main", false)
		wlPTJ := newKueueWL(ns, "wl-ptj", "ptj-uid-1", "lq-main", false)

		k8sClient := k8sfake.NewSimpleClientset(jobObj)
		dynClient := dynamicfake.NewSimpleDynamicClientWithCustomListKinds(scheme, listKinds, jsObj, ptjObj, wlJob, wlJS, wlPTJ)

		ctrl := &Controller{
			clientset:                     k8sClient,
			dynClient:                     dynClient,
			multiKueueStockoutHoldEnabled: false,
			nowFn:                         func() time.Time { return time.Unix(1795000000, 0).UTC() },
			log:                           logr.Discard(),
		}

		for _, tc := range []struct {
			kind, name, apiVer, uid string
		}{
			{workload.KindJob, "train-job", "batch/v1", "job-uid-1"},
			{workload.KindJobSet, "train-js", "jobset.x-k8s.io/v1alpha2", "js-uid-1"},
			{workload.KindPyTorchJob, "train-ptj", "kubeflow.org/v1", "ptj-uid-1"},
		} {
			dm := desiredMigration{
				Namespace:    ns,
				Name:         tc.name,
				WorkloadKind: tc.kind,
				WorkloadName: tc.name,
				OwnerAPIVer:  tc.apiVer,
				OwnerUID:     types.UID(tc.uid),
			}
			ctrl.haltParentWorkloadOnTerminalFailure(ctx, newFailedSM(ns, tc.name), dm, map[string]desiredMigration{ns + "/" + tc.name: dm})
		}

		// Also exercise wakeParentBatchJobAfterDisown (requires batch/jobs:patch).
		wakeParentBatchJobAfterDisown(ctx, logr.Discard(), k8sClient, ns, "train-job", "train-job-abc")

		allActions := append(append([]k8stesting.Action{}, k8sClient.Actions()...), dynClient.Actions()...)
		assertFakeActionsCoveredByRBAC(t, "FallbackFailHalting(hold=false)", holdOff, allActions)

		// Verify job, jobset, pytorchjob, and workloads were actually updated.
		gotJob, err := k8sClient.BatchV1().Jobs(ns).Get(ctx, "train-job", metav1.GetOptions{})
		if err != nil || gotJob.Spec.Suspend == nil || !*gotJob.Spec.Suspend {
			t.Fatalf("expected train-job to be suspended, got job=%+v err=%v", gotJob, err)
		}
		gotJS, err := dynClient.Resource(jobSetGVR).Namespace(ns).Get(ctx, "train-js", metav1.GetOptions{})
		if susp, _, _ := unstructured.NestedBool(gotJS.Object, "spec", "suspend"); err != nil || !susp {
			t.Fatalf("expected train-js spec.suspend=true, got %v err=%v", susp, err)
		}
		gotPTJ, err := dynClient.Resource(pyTorchJobGVR).Namespace(ns).Get(ctx, "train-ptj", metav1.GetOptions{})
		if susp, _, _ := unstructured.NestedBool(gotPTJ.Object, "spec", "runPolicy", "suspend"); err != nil || !susp {
			t.Fatalf("expected train-ptj spec.runPolicy.suspend=true, got %v err=%v", susp, err)
		}
	})

	// 2. Single-cluster stockout eviction with multiKueueStockoutHold.enabled=false (updates workloads/status, zero localqueues updates).
	t.Run("SingleClusterStockoutEvictionWithHoldDisabled", func(t *testing.T) {
		scheme, listKinds := newAdmissionFencingDynamicScheme(t)
		ns := "ml-work"
		wl := newKueueWL(ns, "wl-single", "job-uid-single", "lq-single", false)
		k8sClient := k8sfake.NewSimpleClientset()
		dynClient := dynamicfake.NewSimpleDynamicClientWithCustomListKinds(scheme, listKinds, wl)

		ctrl := &Controller{
			clientset:                     k8sClient,
			dynClient:                     dynClient,
			multiKueueStockoutHoldEnabled: false,
			nowFn:                         func() time.Time { return time.Unix(1795000000, 0).UTC() },
			log:                           logr.Discard(),
		}
		dm := desiredMigration{
			Namespace:    ns,
			Name:         "single-job",
			WorkloadKind: workload.KindJob,
			WorkloadName: "single-job",
			OwnerUID:     types.UID("job-uid-single"),
		}
		if !ctrl.evictKueueWorkloadForMigration(ctx, dm, "stockout eviction test") {
			t.Fatal("expected evictKueueWorkloadForMigration to succeed")
		}
		assertFakeActionsCoveredByRBAC(t, "SingleClusterStockoutEviction(hold=false)", holdOff, dynClient.Actions())
	})

	// 3. MultiKueue LocalQueue stockout hold with multiKueueStockoutHold.enabled=true.
	t.Run("MultiKueueLocalQueueHoldWithHoldEnabled", func(t *testing.T) {
		scheme, listKinds := newAdmissionFencingDynamicScheme(t)
		ns := "ml-work"
		wl := newKueueWL(ns, "wl-mk", "job-uid-mk", "lq-mk", true)
		lq := &unstructured.Unstructured{
			Object: map[string]interface{}{
				"apiVersion": "kueue.x-k8s.io/v1beta2",
				"kind":       "LocalQueue",
				"metadata":   map[string]interface{}{"name": "lq-mk", "namespace": ns},
				"spec":       map[string]interface{}{"clusterQueue": "cq-mk"},
			},
		}
		k8sClient := k8sfake.NewSimpleClientset()
		dynClient := dynamicfake.NewSimpleDynamicClientWithCustomListKinds(scheme, listKinds, wl, lq)

		ctrl := &Controller{
			clientset:                         k8sClient,
			dynClient:                         dynClient,
			multiKueueStockoutHoldEnabled:     true,
			multiKueueStockoutHoldDuration:    45 * time.Second,
			multiKueueStockoutMaxHoldDuration: 15 * time.Minute,
			multiKueueStockoutBackoffFactor:   2.0,
			nowFn:                             func() time.Time { return time.Unix(1795000000, 0).UTC() },
			log:                               logr.Discard(),
		}
		dm := desiredMigration{
			Namespace:    ns,
			Name:         "mk-job",
			WorkloadKind: workload.KindJob,
			WorkloadName: "mk-job",
			OwnerUID:     types.UID("job-uid-mk"),
			Labels: map[string]string{
				workload.LabelKueueQueueName: "lq-mk",
			},
		}
		if !ctrl.evictKueueWorkloadForMigration(ctx, dm, "multikueue stockout eviction test") {
			t.Fatal("expected MultiKueue evictKueueWorkloadForMigration to succeed")
		}
		assertFakeActionsCoveredByRBAC(t, "MultiKueueLocalQueueHold(hold=true)", holdOn, dynClient.Actions())
	})

	// 4. PVC Get, Node Patch, Pod Update/Delete, ConfigMap/Secret in controller namespace.
	t.Run("CoreControllerResourceActions", func(t *testing.T) {
		ns := "ml-work"
		ctrlNS := "hibernaut-system"
		pvc := &corev1.PersistentVolumeClaim{ObjectMeta: metav1.ObjectMeta{Name: "data-pvc", Namespace: ns}}
		node := &corev1.Node{ObjectMeta: metav1.ObjectMeta{Name: "gpu-node-1"}}
		pod := &corev1.Pod{ObjectMeta: metav1.ObjectMeta{Name: "train-pod-1", Namespace: ns}}
		cm := &corev1.ConfigMap{ObjectMeta: metav1.ObjectMeta{Name: "hibernaut-restore-slots", Namespace: ctrlNS}}
		sec := &corev1.Secret{ObjectMeta: metav1.ObjectMeta{Name: "hibernaut-internal-auth", Namespace: ctrlNS}}
		k8sClient := k8sfake.NewSimpleClientset(pvc, node, pod, cm, sec)

		if _, err := k8sClient.CoreV1().PersistentVolumeClaims(ns).Get(ctx, "data-pvc", metav1.GetOptions{}); err != nil {
			t.Fatal(err)
		}
		if _, err := k8sClient.CoreV1().Nodes().Patch(ctx, "gpu-node-1", types.MergePatchType, []byte(`{"spec":{"unschedulable":true}}`), metav1.PatchOptions{}); err != nil {
			t.Fatal(err)
		}
		if _, err := k8sClient.CoreV1().Pods(ns).Update(ctx, pod, metav1.UpdateOptions{}); err != nil {
			t.Fatal(err)
		}
		if err := k8sClient.CoreV1().Pods(ns).Delete(ctx, "train-pod-1", metav1.DeleteOptions{}); err != nil {
			t.Fatal(err)
		}
		if _, err := k8sClient.CoreV1().ConfigMaps(ctrlNS).Update(ctx, cm, metav1.UpdateOptions{}); err != nil {
			t.Fatal(err)
		}
		if _, err := k8sClient.CoreV1().Secrets(ctrlNS).Update(ctx, sec, metav1.UpdateOptions{}); err != nil {
			t.Fatal(err)
		}
		assertFakeActionsCoveredByRBAC(t, "CoreControllerResourceActions(hold=false)", holdOff, k8sClient.Actions())
	})
}

type astRBACCall struct {
	file        string
	line        int
	apiGroup    string
	resource    string
	subresource string
	verb        string
}

var typedClientGroupMap = map[string]string{
	"CoreV1":                  "",
	"AppsV1":                  "apps",
	"BatchV1":                 "batch",
	"AuthenticationV1":        "authentication.k8s.io",
	"AuthorizationV1":         "authorization.k8s.io",
	"CoordinationV1":          "coordination.k8s.io",
	"AdmissionregistrationV1": "admissionregistration.k8s.io",
	"EventsV1":                "events.k8s.io",
	"ResourceV1":              "resource.k8s.io",
	"ResourceV1Beta1":         "resource.k8s.io",
	"ResourceV1Alpha3":        "resource.k8s.io",
	"RbacV1":                  "rbac.authorization.k8s.io",
}

var typedResourceMap = map[string]string{
	"Pods":                          "pods",
	"Nodes":                         "nodes",
	"Namespaces":                    "namespaces",
	"PersistentVolumeClaims":        "persistentvolumeclaims",
	"Events":                        "events",
	"Secrets":                       "secrets",
	"ConfigMaps":                    "configmaps",
	"ServiceAccounts":               "serviceaccounts",
	"StatefulSets":                  "statefulsets",
	"Deployments":                   "deployments",
	"DaemonSets":                    "daemonsets",
	"ReplicaSets":                   "replicasets",
	"Jobs":                          "jobs",
	"TokenReviews":                  "tokenreviews",
	"Leases":                        "leases",
	"MutatingWebhookConfigurations": "mutatingwebhookconfigurations",
	"ResourceClaims":                "resourceclaims",
	"ResourceSlices":                "resourceslices",
}

var clientVerbMap = map[string][2]string{
	"Get":          {"get", ""},
	"List":         {"list", ""},
	"Watch":        {"watch", ""},
	"Create":       {"create", ""},
	"Update":       {"update", ""},
	"UpdateStatus": {"update", "status"},
	"Patch":        {"patch", ""},
	"Delete":       {"delete", ""},
	"CreateToken":  {"create", "token"},
}

var dynamicGVRIdentMap = map[string][2]string{
	"hibernautGVR":              {"hibernaut.gke.io", "hibernauts"},
	"jobSetGVR":                 {"jobset.x-k8s.io", "jobsets"},
	"pyTorchJobGVR":             {"kubeflow.org", "pytorchjobs"},
	"trainJobGVR":               {"trainer.kubeflow.org", "trainjobs"},
	"lwsGVR":                    {"leaderworkerset.x-k8s.io", "leaderworkersets"},
	"rayClusterGVR":             {"ray.io", "rayclusters"},
	"rayJobGVR":                 {"ray.io", "rayjobs"},
	"computeClassGVR":           {"cloud.google.com", "computeclasses"},
	"ccGVR":                     {"cloud.google.com", "computeclasses"},
	"kueueWorkloadV1Beta2GVR":   {"kueue.x-k8s.io", "workloads"},
	"kueueWorkloadV1Beta1GVR":   {"kueue.x-k8s.io", "workloads"},
	"kueueLocalQueueV1Beta2GVR": {"kueue.x-k8s.io", "localqueues"},
	"kueueLocalQueueV1Beta1GVR": {"kueue.x-k8s.io", "localqueues"},
}

func scanDirForK8sAPICalls(t *testing.T, dir string) []astRBACCall {
	t.Helper()
	var calls []astRBACCall
	fset := token.NewFileSet()
	err := filepath.WalkDir(dir, func(path string, d os.DirEntry, walkErr error) error {
		if walkErr != nil {
			return walkErr
		}
		if d.IsDir() || !strings.HasSuffix(d.Name(), ".go") || strings.HasSuffix(d.Name(), "_test.go") {
			return nil
		}
		file, err := parser.ParseFile(fset, path, nil, 0)
		if err != nil {
			return fmt.Errorf("parse %s: %w", path, err)
		}
		relPath, _ := filepath.Rel(filepath.Join("..", ".."), path)

		// Track local GVR loop bindings (e.g., for _, gvr := range []schema.GroupVersionResource{...}).
		var gvrStack []map[string][][2]string
		lookupGVRVar := func(name string) [][2]string {
			for i := len(gvrStack) - 1; i >= 0; i-- {
				if v, ok := gvrStack[i][name]; ok {
					return v
				}
			}
			if fixed, ok := dynamicGVRIdentMap[name]; ok {
				return [][2]string{fixed}
			}
			return nil
		}

		extractGVRsFromExpr := func(expr ast.Expr) [][2]string {
			var res [][2]string
			ast.Inspect(expr, func(n ast.Node) bool {
				if id, ok := n.(*ast.Ident); ok {
					if fixed, ok := dynamicGVRIdentMap[id.Name]; ok {
						res = append(res, fixed)
					}
				}
				return true
			})
			return res
		}

		var walk func(n ast.Node)
		walk = func(n ast.Node) {
			if n == nil {
				return
			}
			switch node := n.(type) {
			case *ast.RangeStmt:
				scope := map[string][][2]string{}
				if valID, ok := node.Value.(*ast.Ident); ok && valID.Name != "_" {
					if gvrs := extractGVRsFromExpr(node.X); len(gvrs) > 0 {
						scope[valID.Name] = gvrs
					}
				}
				gvrStack = append(gvrStack, scope)
				ast.Inspect(node.Body, func(inner ast.Node) bool {
					if inner == node.Body {
						return true
					}
					if _, isRange := inner.(*ast.RangeStmt); isRange {
						walk(inner)
						return false
					}
					if ce, ok := inner.(*ast.CallExpr); ok {
						if extracted := extractCall(fset, relPath, ce, lookupGVRVar); len(extracted) > 0 {
							calls = append(calls, extracted...)
						}
					}
					return true
				})
				gvrStack = gvrStack[:len(gvrStack)-1]
				return
			case *ast.AssignStmt:
				if len(node.Lhs) == 1 && len(node.Rhs) == 1 {
					if id, ok := node.Lhs[0].(*ast.Ident); ok {
						if rhsID, ok := node.Rhs[0].(*ast.Ident); ok {
							if gvrs := lookupGVRVar(rhsID.Name); len(gvrs) > 0 && len(gvrStack) > 0 {
								gvrStack[len(gvrStack)-1][id.Name] = gvrs
							}
						}
					}
				}
			case *ast.CallExpr:
				if extracted := extractCall(fset, relPath, node, lookupGVRVar); len(extracted) > 0 {
					calls = append(calls, extracted...)
				}
			}
			ast.Inspect(n, func(child ast.Node) bool {
				if child == n {
					return true
				}
				if _, isRange := child.(*ast.RangeStmt); isRange {
					walk(child)
					return false
				}
				if ce, ok := child.(*ast.CallExpr); ok {
					if extracted := extractCall(fset, relPath, ce, lookupGVRVar); len(extracted) > 0 {
						calls = append(calls, extracted...)
					}
				}
				return true
			})
		}

		for _, decl := range file.Decls {
			if fn, ok := decl.(*ast.FuncDecl); ok && fn.Body != nil {
				scope := map[string][][2]string{}
				// Inspect function parameter names for known GVR conventions.
				gvrStack = []map[string][][2]string{scope}
				// Pre-bind simple assignments like capturedGVR := gvr inside function body by walking statements.
				ast.Inspect(fn.Body, func(n ast.Node) bool {
					if rs, ok := n.(*ast.RangeStmt); ok {
						walk(rs)
						return false
					}
					if ce, ok := n.(*ast.CallExpr); ok {
						if extracted := extractCall(fset, relPath, ce, lookupGVRVar); len(extracted) > 0 {
							calls = append(calls, extracted...)
						}
					}
					return true
				})
				gvrStack = nil
			}
		}
		return nil
	})
	if err != nil {
		t.Fatalf("walk %s: %v", dir, err)
	}
	return calls
}

func extractCall(fset *token.FileSet, relPath string, ce *ast.CallExpr, lookupGVR func(string) [][2]string) []astRBACCall {
	sel, ok := ce.Fun.(*ast.SelectorExpr)
	if !ok {
		return nil
	}
	verbInfo, ok := clientVerbMap[sel.Sel.Name]
	if !ok {
		return nil
	}
	verb, sub := verbInfo[0], verbInfo[1]
	pos := fset.Position(ce.Pos())

	// Case 1: Typed client chain: <x>.<GroupAccessor>().<ResourceAccessor>(...).<Verb>(...)
	if resCall, ok := sel.X.(*ast.CallExpr); ok {
		if resSel, ok := resCall.Fun.(*ast.SelectorExpr); ok {
			if grpCall, ok := resSel.X.(*ast.CallExpr); ok {
				if grpSel, ok := grpCall.Fun.(*ast.SelectorExpr); ok {
					if apiGroup, ok := typedClientGroupMap[grpSel.Sel.Name]; ok {
						resName, known := typedResourceMap[resSel.Sel.Name]
						if !known {
							resName = strings.ToLower(resSel.Sel.Name)
						}
						return []astRBACCall{{
							file:        relPath,
							line:        pos.Line,
							apiGroup:    apiGroup,
							resource:    resName,
							subresource: sub,
							verb:        verb,
						}}
					}
				}
			}
		}
	}

	// Case 2: Dynamic client chain: <x>.Resource(<gvr>)[.Namespace(...)].<Verb>(...)
	var resCall *ast.CallExpr
	if inner, ok := sel.X.(*ast.CallExpr); ok {
		if innerSel, ok := inner.Fun.(*ast.SelectorExpr); ok {
			switch innerSel.Sel.Name {
			case "Resource":
				resCall = inner
			case "Namespace":
				if parentCall, ok := innerSel.X.(*ast.CallExpr); ok {
					if parentSel, ok := parentCall.Fun.(*ast.SelectorExpr); ok && parentSel.Sel.Name == "Resource" {
						resCall = parentCall
					}
				}
			}
		}
	}
	if resCall == nil || len(resCall.Args) != 1 {
		return nil
	}

	var gvrs [][2]string
	switch arg := resCall.Args[0].(type) {
	case *ast.Ident:
		gvrs = lookupGVR(arg.Name)
		if len(gvrs) == 0 {
			// Handle capturedGVR / parentGVR / parameter gvr explicitly so unknown identifiers fail closed unless mapped.
			switch arg.Name {
			case "capturedGVR":
				gvrs = [][2]string{{"kueue.x-k8s.io", "localqueues"}}
			case "parentGVR":
				gvrs = [][2]string{{"<custom-parent>", "<custom-parent>"}}
			case "gvr":
				// Function parameter gvr (e.g. listDynamicWithFallback / informer helpers); skip generic helper
				// because concrete GVR callers are checked at call sites.
				return nil
			default:
				gvrs = [][2]string{{"<unknown-gvr:" + arg.Name + ">", "<unknown-gvr:" + arg.Name + ">"}}
			}
		}
	default:
		return nil
	}

	out := make([]astRBACCall, 0, len(gvrs))
	for _, gvr := range gvrs {
		out = append(out, astRBACCall{
			file:        relPath,
			line:        pos.Line,
			apiGroup:    gvr[0],
			resource:    gvr[1],
			subresource: sub,
			verb:        verb,
		})
	}
	return out
}

func TestStaticASTClientCallsMatchRenderedRBAC(t *testing.T) {
	holdOff := renderChartRBAC(t, "--set", "controller.multiKueueStockoutHold.enabled=false")
	holdOn := renderChartRBAC(t, "--set", "controller.multiKueueStockoutHold.enabled=true")
	multiNodeOn := renderChartRBAC(t, "--set", "multiNode.enabled=true")
	rayOn := renderChartRBAC(t, "--set", "multiNode.enabled=true", "--set", "multiNode.ray.enabled=true")

	// 1. Controller + pkg calls: EVERY call must be covered by rendered controller RBAC.
	// Only kueue.x-k8s.io/localqueues:update may require multiKueueStockoutHold.enabled=true.
	ctrlCalls := append(
		scanDirForK8sAPICalls(t, filepath.Join("..", "..", "cmd", "hibernaut-controller")),
		scanDirForK8sAPICalls(t, filepath.Join("..", "..", "pkg"))...,
	)
	if len(ctrlCalls) == 0 {
		t.Fatal("AST scan found 0 controller/pkg Kubernetes client calls; parser regression")
	}
	for _, c := range ctrlCalls {
		targetRBAC := holdOff
		if c.apiGroup == "kueue.x-k8s.io" && c.resource == "localqueues" && c.verb == "update" {
			targetRBAC = holdOn
		} else if (c.apiGroup == "" && c.resource == "configmaps" && (c.verb == "list" || c.verb == "watch")) ||
			((c.apiGroup == "trainer.kubeflow.org" || c.apiGroup == "leaderworkerset.x-k8s.io") && (c.verb == "get" || c.verb == "list" || c.verb == "watch")) {
			targetRBAC = multiNodeOn
		} else if c.apiGroup == "ray.io" && (c.verb == "get" || c.verb == "list" || c.verb == "watch") {
			targetRBAC = rayOn
		}
		if !targetRBAC.controllerAllows("", c.apiGroup, c.resource, c.subresource, c.verb, "") {
			t.Errorf("controller AST call at %s:%d (%q, %q, sub=%q, verb=%q) is NOT covered by rendered RBAC",
				c.file, c.line, c.apiGroup, c.resource, c.subresource, c.verb)
		}
	}

	// 2. Agent calls: every active call must be covered by rendered agent RBAC, except explicitly
	// tracked legacy proxy-absent fallback / best-effort probe paths slated for cleanup.
	type agentLegacyKey struct {
		group, resource, sub, verb string
	}
	agentLegacyFallbackAllowlist := map[agentLegacyKey]string{
		{"", "nodes", "", "list"}:                         "best-effort node list probe in restore_compat_failure.go",
		{"", "nodes", "", "update"}:                       "legacy direct fallback when controller proxy unavailable",
		{"", "pods", "", "update"}:                        "legacy direct fallback when controller proxy unavailable",
		{"", "pods", "", "patch"}:                         "legacy direct fallback when controller proxy unavailable",
		{"", "pods", "", "delete"}:                        "legacy direct fallback when controller proxy unavailable",
		{"hibernaut.gke.io", "hibernauts", "", "update"}:  "legacy direct fallback in agent security.go",
		{"cloud.google.com", "computeclasses", "", "get"}: "best-effort ComputeClass lookup tolerating 403",
		{"<custom-parent>", "<custom-parent>", "", "get"}: "best-effort custom CRD parent probe tolerating 403",
	}

	agentCalls := scanDirForK8sAPICalls(t, filepath.Join("..", "..", "cmd", "hibernaut-agent"))
	if len(agentCalls) == 0 {
		t.Fatal("AST scan found 0 agent Kubernetes client calls; parser regression")
	}
	for _, c := range agentCalls {
		if holdOff.agentAllows("", c.apiGroup, c.resource, c.subresource, c.verb, "") {
			continue
		}
		if c.apiGroup == "ray.io" && c.verb == "get" && rayOn.agentAllows("", c.apiGroup, c.resource, c.subresource, c.verb, "") {
			continue
		}
		if _, ok := agentLegacyFallbackAllowlist[agentLegacyKey{c.apiGroup, c.resource, c.subresource, c.verb}]; ok {
			continue
		}
		t.Errorf("agent AST call at %s:%d (%q, %q, sub=%q, verb=%q) is NOT covered by hibernaut-agent-role or legacy allowlist",
			c.file, c.line, c.apiGroup, c.resource, c.subresource, c.verb)
	}
}

func TestRBACDeploymentsReplicaSetsReadOnlyAndNoExtraCRDs(t *testing.T) {
	rbac := renderChartRBAC(t)
	for _, res := range []string{"deployments", "replicasets"} {
		for _, verb := range []string{"get", "list", "watch"} {
			if !rbac.controllerAllows("", "apps", res, "", verb, "") {
				t.Errorf("controller missing apps/%s %s", res, verb)
			}
			if !rbac.agentAllows("", "apps", res, "", verb, "") {
				t.Errorf("agent missing apps/%s %s", res, verb)
			}
		}
		for _, verb := range []string{"create", "update", "patch", "delete"} {
			if rbac.controllerAllows("", "apps", res, "", verb, "") {
				t.Errorf("controller unexpectedly granted apps/%s %s", res, verb)
			}
			if rbac.agentAllows("", "apps", res, "", verb, "") {
				t.Errorf("agent unexpectedly granted apps/%s %s", res, verb)
			}
		}
	}
	for _, denied := range []struct {
		group string
		res   string
	}{
		{"autoscaling", "horizontalpodautoscalers"},
		{"leaderworkerset.x-k8s.io", "leaderworkersets"},
		{"trainer.kubeflow.org", "trainjobs"},
		{"ray.io", "rayclusters"},
		{"ray.io", "rayjobs"},
	} {
		for _, verb := range []string{"get", "list", "watch", "create", "update", "patch", "delete"} {
			if rbac.controllerAllows("", denied.group, denied.res, "", verb, "") {
				t.Errorf("controller unexpectedly granted %s/%s %s", denied.group, denied.res, verb)
			}
			if rbac.agentAllows("", denied.group, denied.res, "", verb, "") {
				t.Errorf("agent unexpectedly granted %s/%s %s", denied.group, denied.res, verb)
			}
		}
	}
}
