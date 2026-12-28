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
	"encoding/json"
	"errors"
	"fmt"
	"go/ast"
	"go/parser"
	"go/token"
	"net/http"
	"net/http/httptest"
	"os"
	"os/exec"
	"path/filepath"
	"slices"
	"strconv"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/go-logr/logr"
	appsv1 "k8s.io/api/apps/v1"
	authenticationv1 "k8s.io/api/authentication/v1"
	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/api/resource"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/runtime"
	k8syaml "k8s.io/apimachinery/pkg/util/yaml"
	dynamicfake "k8s.io/client-go/dynamic/fake"
	k8sfake "k8s.io/client-go/kubernetes/fake"
	k8stesting "k8s.io/client-go/testing"

	"github.com/gke-labs/hibernaut/pkg/events"
	"github.com/gke-labs/hibernaut/pkg/gcsstore"
	"github.com/gke-labs/hibernaut/pkg/internalauth"
	"github.com/gke-labs/hibernaut/pkg/workload"
)

func loadHibernautCRDOpenAPISchema(t *testing.T) map[string]interface{} {
	t.Helper()
	crdPath := filepath.Join("..", "..", "deploy", "charts", "gke-hibernaut", "crds", "hibernauts.yaml")
	raw, err := os.ReadFile(crdPath)
	if err != nil {
		t.Fatalf("ReadFile(%s): %v", crdPath, err)
	}
	var crd map[string]interface{}
	if err := k8syaml.Unmarshal(raw, &crd); err != nil {
		t.Fatalf("Unmarshal CRD YAML: %v", err)
	}
	versions, found, err := unstructured.NestedSlice(crd, "spec", "versions")
	if err != nil || !found || len(versions) == 0 {
		t.Fatalf("CRD spec.versions missing: found=%t err=%v", found, err)
	}
	ver0, ok := versions[0].(map[string]interface{})
	if !ok {
		t.Fatalf("CRD version[0] is %T, want map[string]interface{}", versions[0])
	}
	schema, found, err := unstructured.NestedMap(ver0, "schema", "openAPIV3Schema")
	if err != nil || !found || schema == nil {
		t.Fatalf("CRD openAPIV3Schema missing: found=%t err=%v", found, err)
	}
	return schema
}

// pruneAgainstOpenAPIV3Schema simulates Kubernetes API server structural OpenAPI v3 pruning:
// at root, apiVersion/kind/metadata are implicit Kubernetes ObjectMeta fields; everywhere else,
// unknown object keys not declared in schema.properties are deleted unless
// x-kubernetes-preserve-unknown-fields is true.
func pruneAgainstOpenAPIV3Schema(val interface{}, schema map[string]interface{}, isRoot bool) interface{} {
	if val == nil || schema == nil {
		return val
	}
	if preserve, _, _ := unstructured.NestedBool(schema, "x-kubernetes-preserve-unknown-fields"); preserve {
		return val
	}
	schemaType, _, _ := unstructured.NestedString(schema, "type")
	switch typed := val.(type) {
	case map[string]interface{}:
		if schemaType != "" && schemaType != "object" {
			return val
		}
		props, _, _ := unstructured.NestedMap(schema, "properties")
		out := make(map[string]interface{}, len(typed))
		for k, v := range typed {
			if isRoot && (k == "apiVersion" || k == "kind" || k == "metadata") {
				out[k] = v
				continue
			}
			propRaw, ok := props[k]
			if !ok {
				// Structural pruning drops unknown fields!
				continue
			}
			propSchema, _ := propRaw.(map[string]interface{})
			out[k] = pruneAgainstOpenAPIV3Schema(v, propSchema, false)
		}
		return out
	case []interface{}:
		itemsSchema, _, _ := unstructured.NestedMap(schema, "items")
		out := make([]interface{}, len(typed))
		for i, elem := range typed {
			out[i] = pruneAgainstOpenAPIV3Schema(elem, itemsSchema, false)
		}
		return out
	default:
		return val
	}
}

func sampleValueForOpenAPISchema(schema map[string]interface{}) interface{} {
	t, _, _ := unstructured.NestedString(schema, "type")
	switch t {
	case "string":
		return "sample-string"
	case "boolean":
		return true
	case "integer":
		return int64(42)
	case "number":
		return float64(3.5)
	case "array":
		items, _, _ := unstructured.NestedMap(schema, "items")
		return []interface{}{sampleValueForOpenAPISchema(items)}
	case "object":
		props, _, _ := unstructured.NestedMap(schema, "properties")
		m := make(map[string]interface{}, len(props))
		for k, raw := range props {
			ps, _ := raw.(map[string]interface{})
			m[k] = sampleValueForOpenAPISchema(ps)
		}
		return m
	default:
		return "sample"
	}
}

// TestCRDStructuralPruningAndWriteOnceCEL verifies
//  1. Structural OpenAPI v3 pruning against hibernauts.yaml retains status.abandonedSnapshots,
//     status.gcFirstFailedAt, status.hydratedStateUID, status.crossCluster, and every other
//     documented spec.* and status.* property while pruning unregistered bogus fields.
//  2. Write-once CEL immutability rules lock spec.specFingerprint, spec.prebuiltWorkloadName,
//     and spec.explicitWorkloadKey once set, and buildHydratedHibernaut always sets
//     spec.explicitWorkloadKey explicitly.
func TestCRDStructuralPruningAndWriteOnceCEL(t *testing.T) {
	openAPISchema := loadHibernautCRDOpenAPISchema(t)
	specProps, _, _ := unstructured.NestedMap(openAPISchema, "properties", "spec", "properties")
	statusProps, _, _ := unstructured.NestedMap(openAPISchema, "properties", "status", "properties")
	if len(specProps) == 0 || len(statusProps) == 0 {
		t.Fatalf("expected non-empty spec and status properties in hibernauts.yaml")
	}

	for _, mustStatus := range []string{"abandonedSnapshots", "gcFirstFailedAt", "hydratedStateUID", "crossCluster", "coldRestartCause", "incompatibleSnapshotIDs", "uploadBucketOverride", "templateHash"} {
		if _, ok := statusProps[mustStatus]; !ok {
			t.Fatalf("status.%s missing from hibernauts.yaml openAPIV3Schema", mustStatus)
		}
	}
	if maxLen, found, err := unstructured.NestedInt64(statusProps, "uploadBucketOverride", "maxLength"); err != nil || !found || maxLen != 222 {
		t.Fatalf("status.uploadBucketOverride.maxLength = %d (found=%t err=%v), want 222", maxLen, found, err)
	}
	if maxLen, found, err := unstructured.NestedInt64(statusProps, "templateHash", "maxLength"); err != nil || !found || maxLen != 63 {
		t.Fatalf("status.templateHash.maxLength = %d (found=%t err=%v), want 63", maxLen, found, err)
	}

	specObj := make(map[string]interface{}, len(specProps)+1)
	for k, raw := range specProps {
		ps, _ := raw.(map[string]interface{})
		specObj[k] = sampleValueForOpenAPISchema(ps)
	}
	specObj["bogusUnregisteredSpecField"] = "must-be-pruned"

	statusObj := make(map[string]interface{}, len(statusProps)+1)
	for k, raw := range statusProps {
		ps, _ := raw.(map[string]interface{})
		statusObj[k] = sampleValueForOpenAPISchema(ps)
	}
	statusObj["bogusUnregisteredField"] = "must-be-pruned"

	cr := map[string]interface{}{
		"apiVersion": "hibernaut.gke.io/v1alpha1",
		"kind":       "Hibernaut",
		"metadata": map[string]interface{}{
			"name":      "prune-check",
			"namespace": "default",
		},
		"spec":            specObj,
		"status":          statusObj,
		"bogusRootObject": "must-be-pruned",
	}

	pruned, ok := pruneAgainstOpenAPIV3Schema(cr, openAPISchema, true).(map[string]interface{})
	if !ok {
		t.Fatalf("pruned root is %T, want map[string]interface{}", pruned)
	}
	if _, exists := pruned["bogusRootObject"]; exists {
		t.Fatal("expected bogusRootObject to be pruned at root")
	}
	prunedSpec, _, _ := unstructured.NestedMap(pruned, "spec")
	prunedStatus, _, _ := unstructured.NestedMap(pruned, "status")
	if _, exists := prunedSpec["bogusUnregisteredSpecField"]; exists {
		t.Fatal("expected spec.bogusUnregisteredSpecField to be pruned")
	}
	if _, exists := prunedStatus["bogusUnregisteredField"]; exists {
		t.Fatal("expected status.bogusUnregisteredField to be pruned")
	}
	for k := range specProps {
		if _, exists := prunedSpec[k]; !exists {
			t.Fatalf("documented spec.%s was unexpectedly pruned", k)
		}
	}
	for k := range statusProps {
		if _, exists := prunedStatus[k]; !exists {
			t.Fatalf("documented status.%s was unexpectedly pruned", k)
		}
	}

	// Verify root required: ["spec"] prevents remove-and-re-add spec bypass.
	rootReq, hasReq, reqErr := unstructured.NestedStringSlice(openAPISchema, "required")
	if reqErr != nil || !hasReq || !slices.Contains(rootReq, "spec") {
		t.Fatalf("expected root openAPIV3Schema required to include \"spec\", got %v (has=%t err=%v)", rootReq, hasReq, reqErr)
	}

	// Verify and behaviorally evaluate all CEL rules in spec.x-kubernetes-validations.
	validations, found, err := unstructured.NestedSlice(openAPISchema, "properties", "spec", "x-kubernetes-validations")
	if err != nil || !found {
		t.Fatalf("spec.x-kubernetes-validations missing: found=%t err=%v", found, err)
	}
	rulesByMsg := make(map[string]string, len(validations))
	for _, item := range validations {
		m, ok := item.(map[string]interface{})
		if !ok {
			continue
		}
		msg, _ := m["message"].(string)
		rule, _ := m["rule"].(string)
		rulesByMsg[msg] = rule
	}
	for _, mustMsg := range []string{
		"spec.logicalKey is immutable",
		"spec.workloadKind is immutable",
		"spec.workloadName is immutable",
		"spec.jobName is immutable",
		"spec.storagePVC is immutable",
		"spec.specFingerprint is immutable once set",
		"spec.prebuiltWorkloadName is immutable once set",
		"spec.explicitWorkloadKey is immutable once set",
	} {
		if strings.TrimSpace(rulesByMsg[mustMsg]) == "" {
			t.Fatalf("missing CRD CEL validation rule for %q", mustMsg)
		}
	}
	verifyHibernautCRDSpecCELTransitions(t, validations)

	// Verify buildHydratedHibernaut ALWAYS sets spec.explicitWorkloadKey explicitly (both false and true)
	// so has(oldSelf.explicitWorkloadKey) is immediately true on CR creation.
	ctrl := &Controller{storageURI: "gs://bkt/hibernaut", log: logr.Discard()}
	for _, explicit := range []bool{false, true} {
		sm, _, _, bErr := ctrl.buildHydratedHibernaut(context.Background(), desiredMigration{
			Namespace:           "default",
			Name:                "cel-check",
			LogicalKey:          "default/cel-check",
			WorkloadKind:        workload.KindJob,
			WorkloadName:        "cel-check",
			FallbackPolicy:      workload.FallbackColdRestart,
			ExplicitWorkloadKey: explicit,
		}, true, false)
		if bErr != nil {
			t.Fatal(bErr)
		}
		gotVal, hasField, _ := unstructured.NestedBool(sm.Object, "spec", "explicitWorkloadKey")
		if !hasField || gotVal != explicit {
			t.Fatalf("buildHydratedHibernaut explicit=%t: hasField=%t gotVal=%t", explicit, hasField, gotVal)
		}
	}
}

// TestASTScanControllerAndAgentHibernautFieldsExistInCRD parses Go AST across all non-test
// .go files in cmd/hibernaut-controller/ and cmd/hibernaut-agent/ (read-only) to verify every
// Hibernaut CR spec.* and status.* key accessed via unstructured.* or written into Hibernaut
// spec/status maps is declared in deploy/charts/gke-hibernaut/crds/hibernauts.yaml.
func TestASTScanControllerAndAgentHibernautFieldsExistInCRD(t *testing.T) {
	openAPISchema := loadHibernautCRDOpenAPISchema(t)
	specProps, _, _ := unstructured.NestedMap(openAPISchema, "properties", "spec", "properties")
	statusProps, _, _ := unstructured.NestedMap(openAPISchema, "properties", "status", "properties")

	dirs := []string{
		".",
		filepath.Join("..", "hibernaut-agent"),
	}

	// Non-Hibernaut unstructured object variable names (JobSet, PyTorchJob, ComputeClass, Kueue Workload/LocalQueue).
	nonHibernautVars := map[string]bool{
		"js":      true,
		"jsCopy":  true,
		"liveJS":  true,
		"lws":     true,
		"rj":      true,
		"ptj":     true,
		"ptjCopy": true,
		"livePTJ": true,
		"ccObj":   true,
		"wl":      true,
		"lq":      true,
		"curLQ":   true,
		"lqCopy":  true,
		"revert":  true,
		"specObj": true,
		"cm":      true,
	}
	nonHibernautFuncs := map[string]bool{
		"isUnstructuredConditionTrue":                 true,
		"computeClassIsPureFlexStart":                 true,
		"extractMachineTypesFromComputeClassForModel": true,
		"computeClassHasAgentNodeSelector":            true,
		"isMultiPodJobSetWithPodOptIn":                true,
		"isMultiPodPyTorchJobWithPodOptIn":            true,
		"unstructuredParentTemplateEnabled":           true,
		"unstructuredParentSucceeded":                 true,
	}

	stringLitVal := func(expr ast.Expr) (string, bool) {
		bl, ok := expr.(*ast.BasicLit)
		if !ok || bl.Kind != token.STRING {
			return "", false
		}
		v, err := strconv.Unquote(bl.Value)
		if err != nil {
			return "", false
		}
		return v, true
	}

	var rootIdentName func(ast.Expr) string
	rootIdentName = func(expr ast.Expr) string {
		switch e := expr.(type) {
		case *ast.Ident:
			return e.Name
		case *ast.SelectorExpr:
			return rootIdentName(e.X)
		default:
			return ""
		}
	}

	extractStringSliceElems := func(expr ast.Expr) []string {
		cl, ok := expr.(*ast.CompositeLit)
		if !ok {
			return nil
		}
		var out []string
		for _, el := range cl.Elts {
			if s, ok := stringLitVal(el); ok {
				out = append(out, s)
			}
		}
		return out
	}

	var missing []string
	checkKey := func(fset *token.FileSet, pos token.Pos, section, key string) {
		if key == "" {
			return
		}
		var allowed map[string]interface{}
		switch section {
		case "spec":
			allowed = specProps
		case "status":
			allowed = statusProps
		default:
			return
		}
		if _, ok := allowed[key]; !ok {
			loc := fset.Position(pos)
			missing = append(missing, fmt.Sprintf("%s:%d: Hibernaut %s.%s missing from hibernauts.yaml", filepath.ToSlash(loc.Filename), loc.Line, section, key))
		}
	}

	fset := token.NewFileSet()
	scannedFiles := 0
	for _, dir := range dirs {
		entries, err := os.ReadDir(dir)
		if err != nil {
			t.Fatalf("ReadDir(%s): %v", dir, err)
		}
		for _, ent := range entries {
			if ent.IsDir() || !strings.HasSuffix(ent.Name(), ".go") || strings.HasSuffix(ent.Name(), "_test.go") {
				continue
			}
			path := filepath.Join(dir, ent.Name())
			fileAST, err := parser.ParseFile(fset, path, nil, 0)
			if err != nil {
				t.Fatalf("ParseFile(%s): %v", path, err)
			}
			scannedFiles++

			for _, decl := range fileAST.Decls {
				fn, ok := decl.(*ast.FuncDecl)
				if !ok || fn.Body == nil {
					continue
				}
				if nonHibernautFuncs[fn.Name.Name] {
					continue
				}

				// Collect local []string variable literals and range loop variables over []string literals
				// (for example: for _, field := range []string{"lastSnapshotID", ...}).
				sliceVars := make(map[string][]string)
				rangeVars := make(map[string][]string)
				// Track map variables known to hold Hibernaut status or spec maps, including any
				// map passed to unstructured.SetNestedMap(..., "status"|"spec") or to
				// updateHibernaut* / patchHibernautStatus* / updateCompletedHibernautStatus regardless
				// of local variable name.
				hibMapVars := map[string]string{
					"status":  "status",
					"updates": "status",
				}
				switch fn.Name.Name {
				case "updateHibernaut", "updateHibernautWithStatus":
					hibMapVars["fields"] = "status"
				case "updateCompletedHibernautStatus":
					hibMapVars["updates"] = "status"
				}
				checkMapCompositeLit := func(section string, expr ast.Expr) {
					cl, ok := expr.(*ast.CompositeLit)
					if !ok {
						return
					}
					for _, elt := range cl.Elts {
						if kv, ok := elt.(*ast.KeyValueExpr); ok {
							if key, ok := stringLitVal(kv.Key); ok {
								checkKey(fset, kv.Key.Pos(), section, key)
							}
						}
					}
				}

				ast.Inspect(fn.Body, func(n ast.Node) bool {
					switch st := n.(type) {
					case *ast.AssignStmt:
						for idx, lhs := range st.Lhs {
							id, ok := lhs.(*ast.Ident)
							if !ok || idx >= len(st.Rhs) {
								continue
							}
							if elems := extractStringSliceElems(st.Rhs[idx]); len(elems) > 0 {
								sliceVars[id.Name] = elems
							}
							if id.Name == "specMap" && fn.Name.Name == "buildHydratedHibernaut" {
								hibMapVars[id.Name] = "spec"
							}
						}
					case *ast.CallExpr:
						if sel, ok := st.Fun.(*ast.SelectorExpr); ok {
							mName := sel.Sel.Name
							if pkgIdent, ok := sel.X.(*ast.Ident); ok && pkgIdent.Name == "unstructured" && mName == "SetNestedMap" && len(st.Args) >= 3 {
								recv := rootIdentName(st.Args[0])
								if !nonHibernautVars[recv] {
									if sec, sOK := stringLitVal(st.Args[2]); sOK && (sec == "status" || sec == "spec") {
										if mapId, idOK := st.Args[1].(*ast.Ident); idOK {
											hibMapVars[mapId.Name] = sec
										}
										checkMapCompositeLit(sec, st.Args[1])
									}
								}
							} else if (strings.HasPrefix(mName, "updateHibernaut") || strings.HasPrefix(mName, "patchHibernautStatus") || mName == "updateCompletedHibernautStatus") && len(st.Args) >= 3 {
								if mapId, idOK := st.Args[2].(*ast.Ident); idOK {
									hibMapVars[mapId.Name] = "status"
								}
								checkMapCompositeLit("status", st.Args[2])
							}
						}
					case *ast.RangeStmt:
						if valIdent, ok := st.Value.(*ast.Ident); ok {
							if elems := extractStringSliceElems(st.X); len(elems) > 0 {
								rangeVars[valIdent.Name] = elems
							} else if srcIdent, ok := st.X.(*ast.Ident); ok {
								if elems := sliceVars[srcIdent.Name]; len(elems) > 0 {
									rangeVars[valIdent.Name] = elems
								}
							}
						}
					}
					return true
				})

				ast.Inspect(fn.Body, func(n ast.Node) bool {
					switch node := n.(type) {
					case *ast.CallExpr:
						sel, ok := node.Fun.(*ast.SelectorExpr)
						if !ok {
							return true
						}
						pkgIdent, ok := sel.X.(*ast.Ident)
						if !ok || pkgIdent.Name != "unstructured" {
							return true
						}
						method := sel.Sel.Name
						var objArg ast.Expr
						var pathArgs []ast.Expr
						switch {
						case strings.HasPrefix(method, "Nested") && len(node.Args) >= 3:
							objArg = node.Args[0]
							pathArgs = node.Args[1:]
						case strings.HasPrefix(method, "SetNested") && len(node.Args) >= 4:
							objArg = node.Args[0]
							pathArgs = node.Args[2:]
						case method == "RemoveNestedField" && len(node.Args) >= 3:
							objArg = node.Args[0]
							pathArgs = node.Args[1:]
						default:
							return true
						}
						recv := rootIdentName(objArg)
						if nonHibernautVars[recv] || (recv == "v" && fn.Name.Name == "recordParentTombstone") {
							return true
						}
						section, ok := stringLitVal(pathArgs[0])
						if !ok || (section != "spec" && section != "status") {
							return true
						}
						if key, ok := stringLitVal(pathArgs[1]); ok {
							checkKey(fset, pathArgs[1].Pos(), section, key)
						} else if keyIdent, ok := pathArgs[1].(*ast.Ident); ok {
							for _, expanded := range rangeVars[keyIdent.Name] {
								checkKey(fset, pathArgs[1].Pos(), section, expanded)
							}
						}

					case *ast.AssignStmt:
						for idx, lhs := range node.Lhs {
							// Check status["field"] = val / updates["field"] = val / specMap["field"] = val.
							if idxExpr, ok := lhs.(*ast.IndexExpr); ok {
								if mapIdent, ok := idxExpr.X.(*ast.Ident); ok {
									if section := hibMapVars[mapIdent.Name]; section != "" {
										if key, ok := stringLitVal(idxExpr.Index); ok {
											checkKey(fset, idxExpr.Index.Pos(), section, key)
										}
									}
								}
							}
							// Check status := map[string]interface{}{"field": val, ...}.
							if id, ok := lhs.(*ast.Ident); ok && idx < len(node.Rhs) {
								if section := hibMapVars[id.Name]; section != "" {
									if cl, ok := node.Rhs[idx].(*ast.CompositeLit); ok {
										for _, elt := range cl.Elts {
											if kv, ok := elt.(*ast.KeyValueExpr); ok {
												if key, ok := stringLitVal(kv.Key); ok {
													checkKey(fset, kv.Key.Pos(), section, key)
												}
											}
										}
									}
								}
							}
						}
					}
					return true
				})
			}
		}
	}
	if scannedFiles < 4 {
		t.Fatalf("expected to scan >= 4 non-test Go files across controller and agent, scanned %d", scannedFiles)
	}
	if len(missing) > 0 {
		slices.Sort(missing)
		missing = slices.Compact(missing)
		t.Fatalf("Hibernaut spec/status fields accessed in Go AST but missing from hibernauts.yaml:\n  %s", strings.Join(missing, "\n  "))
	}
}

// TestActionReportNodeGPUDriverAndGKEChannelSkew verifies
//  1. ActionReportNodeGPUDriver rejects non-numeric strings ("default", "latest"), binds strictly
//     to verifiedNode, patches hibernaut.gke.io/observed-gpu-driver-version on first report, and
//     performs 0 Node Patch writes on steady-state heartbeats when unchanged.
//  2. checkPoolKernelDriverCompatScoped ignores GKE channel labels ("default") and uses peer
//     nodes' observed NVML driver annotations so compatible peers prevent false ColdRestarts while
//     cluster-wide driver skew returns AllNodesMismatch=true.
func TestActionReportNodeGPUDriverAndGKEChannelSkew(t *testing.T) {
	ctx := context.Background()
	scheme, listKinds := newAdmissionFencingDynamicScheme(t)

	nodeA := &corev1.Node{
		ObjectMeta: metav1.ObjectMeta{
			Name: "node-a",
			Labels: map[string]string{
				"cloud.google.com/gke-accelerator":        "nvidia-l4",
				"cloud.google.com/gke-gpu-driver-version": "default",
			},
		},
		Status: corev1.NodeStatus{
			NodeInfo:    corev1.NodeSystemInfo{KernelVersion: "6.8.0-1021-gke"},
			Conditions:  []corev1.NodeCondition{{Type: corev1.NodeReady, Status: corev1.ConditionTrue}},
			Allocatable: corev1.ResourceList{"nvidia.com/gpu": resource.MustParse("1")},
		},
	}
	nodeB := &corev1.Node{
		ObjectMeta: metav1.ObjectMeta{
			Name: "node-b",
			Labels: map[string]string{
				"cloud.google.com/gke-accelerator":        "nvidia-l4",
				"cloud.google.com/gke-gpu-driver-version": "default",
			},
		},
		Status: corev1.NodeStatus{
			NodeInfo:    corev1.NodeSystemInfo{KernelVersion: "6.8.0-1021-gke"},
			Conditions:  []corev1.NodeCondition{{Type: corev1.NodeReady, Status: corev1.ConditionTrue}},
			Allocatable: corev1.ResourceList{"nvidia.com/gpu": resource.MustParse("1")},
		},
	}
	podOnA := &corev1.Pod{
		ObjectMeta: metav1.ObjectMeta{
			Name:      "train-pod-0",
			Namespace: "default",
			UID:       "uid-train-pod-0",
		},
		Spec: corev1.PodSpec{
			NodeName:     "node-a",
			NodeSelector: map[string]string{"cloud.google.com/gke-accelerator": "nvidia-l4"},
			Containers: []corev1.Container{{
				Name:  "trainer",
				Image: "pytorch:2.5",
				Resources: corev1.ResourceRequirements{
					Limits: corev1.ResourceList{"nvidia.com/gpu": resource.MustParse("1")},
				},
			}},
		},
	}

	k8sClient := k8sfake.NewSimpleClientset(nodeA, nodeB, podOnA)
	var nodePatchCount atomic.Int32
	k8sClient.PrependReactor("patch", "nodes", func(_ k8stesting.Action) (bool, runtime.Object, error) {
		nodePatchCount.Add(1)
		return false, nil, nil
	})
	k8sClient.PrependReactor("create", "tokenreviews", func(action k8stesting.Action) (bool, runtime.Object, error) {
		tr := action.(k8stesting.CreateAction).GetObject().(*authenticationv1.TokenReview)
		nodeForTok := "node-a"
		if tr.Spec.Token == "tok-node-b" {
			nodeForTok = "node-b"
		}
		tr.Status = authenticationv1.TokenReviewStatus{
			Authenticated: true,
			User: authenticationv1.UserInfo{
				Username: "system:serviceaccount:hibernaut-system:hibernaut-agent-sa",
				Extra:    map[string]authenticationv1.ExtraValue{"authentication.kubernetes.io/node-name": {nodeForTok}},
			},
		}
		return true, tr, nil
	})
	dynClient := dynamicfake.NewSimpleDynamicClientWithCustomListKinds(scheme, listKinds)
	ctrl := &Controller{
		clientset:           k8sClient,
		webhookClientset:    k8sClient,
		dynClient:           dynClient,
		webhookDynClient:    dynClient,
		podNamespace:        "hibernaut-system",
		agentServiceAccount: "hibernaut-agent-sa",
		log:                 logr.Discard(),
	}

	postAs := func(tok string, reqPayload internalauth.AgentActionRequest) *httptest.ResponseRecorder {
		b, _ := json.Marshal(reqPayload)
		req := httptest.NewRequest(http.MethodPost, internalauth.AgentActionPath, bytes.NewReader(b))
		req.Header.Set("Authorization", "Bearer "+tok)
		rec := httptest.NewRecorder()
		ctrl.handleAgentAction(rec, req)
		return rec
	}

	// 1. Non-numeric channel names rejected with 400 Bad Request; cross-node spoofing rejected with 403 Forbidden.
	for _, bad := range []string{"default", "latest", "disabled", ""} {
		rec := postAs("tok-node-a", internalauth.AgentActionRequest{
			Action:           internalauth.ActionReportNodeGPUDriver,
			NodeName:         "node-a",
			CallerNodeDriver: bad,
		})
		if rec.Code != http.StatusBadRequest {
			t.Fatalf("expected 400 Bad Request for CallerNodeDriver=%q, got %d: %s", bad, rec.Code, rec.Body.String())
		}
	}
	spoofRec := postAs("tok-node-a", internalauth.AgentActionRequest{
		Action:           internalauth.ActionReportNodeGPUDriver,
		NodeName:         "node-b",
		CallerNodeDriver: "580.82.07",
	})
	if spoofRec.Code != http.StatusForbidden {
		t.Fatalf("expected 403 Forbidden for cross-node driver report, got %d", spoofRec.Code)
	}

	// 2. Valid numeric report on node-b patches annotation once, and steady-state repeat performs 0 patches!
	rec1 := postAs("tok-node-b", internalauth.AgentActionRequest{
		Action:           internalauth.ActionReportNodeGPUDriver,
		NodeName:         "node-b",
		CallerNodeDriver: "570.124.06",
	})
	if rec1.Code != http.StatusOK || nodePatchCount.Load() != 1 {
		t.Fatalf("expected first driver report 200 OK with 1 patch, got code=%d patches=%d body=%s", rec1.Code, nodePatchCount.Load(), rec1.Body.String())
	}
	liveNodeB, err := k8sClient.CoreV1().Nodes().Get(ctx, "node-b", metav1.GetOptions{})
	if err != nil || liveNodeB.Annotations[workload.AnnotationObservedGPUDriverVersion] != "570.124.06" {
		t.Fatalf("expected node-b annotation=570.124.06, got anns=%v err=%v", liveNodeB.Annotations, err)
	}
	rec2 := postAs("tok-node-b", internalauth.AgentActionRequest{
		Action:           internalauth.ActionReportNodeGPUDriver,
		NodeName:         "node-b",
		CallerNodeDriver: "570.124.06",
	})
	if rec2.Code != http.StatusOK || nodePatchCount.Load() != 1 {
		t.Fatalf("expected steady-state driver heartbeat to perform 0 extra patches, got code=%d patches=%d", rec2.Code, nodePatchCount.Load())
	}

	// 3. node-a upgraded to 580.82.07 while peer node-b still has 570.124.06 -> AllNodesMismatch must be FALSE!
	compatRec := postAs("tok-node-a", internalauth.AgentActionRequest{
		Action:           internalauth.ActionCheckPoolKernelDriverCompat,
		NodeName:         "node-a",
		PodNamespace:     "default",
		PodName:          "train-pod-0",
		ExpectedPodUID:   "uid-train-pod-0",
		WantKernel:       "6.8.0-1021-gke",
		WantDriver:       "570.124.06",
		CallerNodeKernel: "6.8.0-1021-gke",
		CallerNodeDriver: "580.82.07",
	})
	var compatResp internalauth.AgentActionResponse
	_ = json.Unmarshal(compatRec.Body.Bytes(), &compatResp)
	if compatRec.Code != http.StatusOK || !compatResp.OK || compatResp.AllNodesMismatch {
		t.Fatalf("expected AllNodesMismatch=false when peer node-b reports matching 570.124.06, got %+v", compatResp)
	}

	// 4. Once node-b also upgrades and reports 580.82.07, fresh HA replica (using only Node annotations!) returns AllNodesMismatch=true!
	if r := postAs("tok-node-b", internalauth.AgentActionRequest{
		Action:           internalauth.ActionReportNodeGPUDriver,
		NodeName:         "node-b",
		CallerNodeDriver: "580.82.07",
	}); r.Code != http.StatusOK {
		t.Fatalf("node-b upgrade report failed: %s", r.Body.String())
	}
	replica2 := &Controller{
		clientset:           k8sClient,
		webhookClientset:    k8sClient,
		dynClient:           dynClient,
		webhookDynClient:    dynClient,
		podNamespace:        "hibernaut-system",
		agentServiceAccount: "hibernaut-agent-sa",
		log:                 logr.Discard(),
	}
	allSkewed, skewErr := replica2.checkPoolKernelDriverCompatScoped(ctx, "node-a", internalauth.AgentActionRequest{
		Action:           internalauth.ActionCheckPoolKernelDriverCompat,
		NodeName:         "node-a",
		PodNamespace:     "default",
		PodName:          "train-pod-0",
		ExpectedPodUID:   "uid-train-pod-0",
		WantKernel:       "6.8.0-1021-gke",
		WantDriver:       "570.124.06",
		CallerNodeKernel: "6.8.0-1021-gke",
		CallerNodeDriver: "580.82.07",
	})
	if skewErr != nil || !allSkewed {
		t.Fatalf("expected replica2 to observe node-b annotation and return AllNodesMismatch=true, got allSkewed=%t err=%v", allSkewed, skewErr)
	}
}

// TestGCMetadataHardeningIgnoresPoisonedAnnotationsAndCrossNamespaceDelete verifies
//  1. Poisoned Hibernaut CR annotations (abandoned-snapshots, gc-first-failed-at,
//     hydrated-state-uid, cross-cluster, kueue-preempted, prebuilt-workload-name) are completely
//     ignored by GC and delete-time retention.
//  2. Even with NamespaceIsolation=false, controller GC refuses cross-namespace snapshot deletion.
func TestGCMetadataHardeningIgnoresPoisonedAnnotationsAndCrossNamespaceDelete(t *testing.T) {
	ctx := context.Background()
	curNow := time.Date(2026, 11, 15, 4, 0, 0, 0, time.UTC)
	scheme, listKinds := newAdmissionFencingDynamicScheme(t)

	gcsCli, _ := newFakeControllerGCS(t, "sec-gc-bkt", "hibernaut")
	gcsCli.NamespaceIsolation = false

	victimSnap := workload.FormatShardedSnapshotID("victim", curNow)
	ownSnap := workload.FormatShardedSnapshotID("own", curNow)
	foreignStateSnap := workload.FormatShardedSnapshotID("foreign", curNow)

	// Seed victimSnap in namespace "team-victim" (shared bucket, NamespaceIsolation=false)
	// and ownSnap + foreignStateSnap in namespace "team-attacker".
	seedCommittedSnapshotFlatWithIndexNamespace(t, gcsCli, "team-victim", victimSnap, "trainer")
	seedCommittedSnapshotFlatWithIndexNamespace(t, gcsCli, "team-attacker", ownSnap, "trainer")
	seedCommittedSnapshotFlatWithIndexNamespace(t, gcsCli, "team-attacker", foreignStateSnap, "trainer")

	// Save a WorkloadState owned by a DIFFERENT Hibernaut UID ("uid-real-owner") in team-attacker.
	if err := gcsCli.SaveWorkloadState(ctx, gcsstore.WorkloadState{
		LogicalKey:     "team-attacker/attacker-job",
		Namespace:      "team-attacker",
		WorkloadKind:   workload.KindJob,
		WorkloadName:   "attacker-job",
		HibernautUID:   "uid-real-owner",
		OwnerUID:       "uid-job-real-owner",
		ContainerName:  "trainer",
		LastSnapshotID: foreignStateSnap,
		SnapshotBucket: "sec-gc-bkt",
		Phase:          "Migrating",
		UpdatedAt:      curNow,
	}); err != nil {
		t.Fatal(err)
	}

	delTime := metav1.NewTime(curNow)
	poisonedSM := &unstructured.Unstructured{
		Object: map[string]interface{}{
			"apiVersion": "hibernaut.gke.io/v1alpha1",
			"kind":       "Hibernaut",
			"metadata": map[string]interface{}{
				"name":              "attacker-job",
				"namespace":         "team-attacker",
				"uid":               "uid-attacker-sm",
				"deletionTimestamp": delTime.Format(time.RFC3339),
				"finalizers":        []interface{}{gcFinalizer},
				// Attacker poisons EVERY formerly trusted CR annotation/label:
				// - abandoned-snapshots pointing to victimSnap
				// - hydrated-state-uid spoofing uid-real-owner
				// - gc-first-failed-at backdated 2h ago
				// - cross-cluster / kueue-preempted / prebuilt-workload-name to force preservation
				"annotations": map[string]interface{}{
					"hibernaut.gke.io/abandoned-snapshots": victimSnap + "@sec-gc-bkt=" + curNow.Add(time.Hour).Format(time.RFC3339),
					"hibernaut.gke.io/hydrated-state-uid":  "uid-real-owner",
					"hibernaut.gke.io/gc-first-failed-at":  curNow.Add(-2 * time.Hour).Format(time.RFC3339),
					workload.AnnotationCrossCluster:        "true",
					workload.AnnotationKueuePreempted:      "true",
					workload.LabelKueuePrebuiltWorkload:    "spoofed-prebuilt",
				},
				"labels": map[string]interface{}{
					workload.LabelCrossCluster:          "true",
					workload.LabelKueuePrebuiltWorkload: "spoofed-prebuilt",
				},
			},
			"spec": map[string]interface{}{
				"workloadKind": workload.KindJob,
				"workloadName": "attacker-job",
				"logicalKey":   "team-attacker/attacker-job",
			},
			"status": map[string]interface{}{
				"phase":          "Running",
				"lastSnapshotID": ownSnap,
				"snapshotBucket": "sec-gc-bkt",
			},
		},
	}

	k8sClient := k8sfake.NewSimpleClientset()
	dynClient := dynamicfake.NewSimpleDynamicClientWithCustomListKinds(scheme, listKinds, poisonedSM)
	ctrl := &Controller{
		clientset:   k8sClient,
		dynClient:   dynClient,
		gcsClient:   gcsCli,
		localBucket: "sec-gc-bkt",
		storageURI:  "gs://sec-gc-bkt/hibernaut",
		nowFn:       func() time.Time { return curNow },
		log:         logr.Discard(),
	}
	ctrl.informersSynced.Store(true)

	// 1. Poisoned cross-cluster/kueue-preempted/prebuilt annotations MUST NOT trigger snapshot preservation!
	if preserve, _ := ctrl.shouldPreserveSnapshotsOnDelete(ctx, poisonedSM); preserve {
		t.Fatal("poisoned Hibernaut CR annotations triggered shouldPreserveSnapshotsOnDelete=true")
	}

	// 2. Run GC:
	//    - Poisoned hydrated-state-uid MUST NOT delete uid-real-owner's state.json!
	//    - Poisoned abandoned-snapshots MUST NOT delete victimSnap!
	//    - Attacker's ownSnap IS deleted cleanly!
	ctrl.reconcileHibernautsAndGC(ctx, map[string]bool{})

	if ws, err := gcsCli.LoadWorkloadState(ctx, "team-attacker/attacker-job"); err != nil || ws == nil || ws.HibernautUID != "uid-real-owner" {
		t.Fatalf("spoofed hydrated-state-uid annotation deleted uid-real-owner WorkloadState: ws=%+v err=%v", ws, err)
	}
	if _, vErr := gcsCli.VerifySnapshotCommitted(ctx, victimSnap, "trainer"); vErr != nil {
		t.Fatalf("victimSnap was deleted via poisoned abandoned-snapshots annotation: %v", vErr)
	}
	if _, vErr := gcsCli.VerifySnapshotCommitted(ctx, ownSnap, "trainer"); vErr == nil {
		t.Fatal("expected attacker's ownSnap to be garbage-collected on delete")
	}

	// 3. Even if status.lastSnapshotID itself was somehow pointed at victimSnap with NamespaceIsolation=false,
	//    deleteSnapshotsForMigrationCheckedExcept passes cr.Namespace ("team-attacker") and refuses cross-namespace delete!
	crossNSAttemptSM := &unstructured.Unstructured{
		Object: map[string]interface{}{
			"apiVersion": "hibernaut.gke.io/v1alpha1",
			"kind":       "Hibernaut",
			"metadata": map[string]interface{}{
				"name":      "cross-ns-sm",
				"namespace": "team-attacker",
				"uid":       "uid-cross-ns-sm",
			},
			"status": map[string]interface{}{
				"lastSnapshotID": victimSnap,
				"snapshotBucket": "sec-gc-bkt",
			},
		},
	}
	_, _, crossErr := ctrl.deleteSnapshotsForMigrationCheckedExcept(ctx, crossNSAttemptSM, nil)
	if !errors.Is(crossErr, gcsstore.ErrCrossNamespaceSnapshotDelete) {
		t.Fatalf("expected ErrCrossNamespaceSnapshotDelete from controller GC, got %v", crossErr)
	}
	if _, vErr := gcsCli.VerifySnapshotCommitted(ctx, victimSnap, "trainer"); vErr != nil {
		t.Fatalf("victimSnap was deleted despite cross-namespace check: %v", vErr)
	}
}

// TestMatchesKueueWorkloadIgnoresSpoofedAnnotationAndConflictingOwner verifies expected behavior.
func TestMatchesKueueWorkloadIgnoresSpoofedAnnotationAndConflictingOwner(t *testing.T) {
	victimWL := &unstructured.Unstructured{
		Object: map[string]interface{}{
			"apiVersion": "kueue.x-k8s.io/v1beta2",
			"kind":       "Workload",
			"metadata": map[string]interface{}{
				"name":      "job-victim-train-12345",
				"namespace": "shared-ns",
				"labels": map[string]interface{}{
					"kueue.x-k8s.io/job-uid": "uid-victim-job",
				},
				"ownerReferences": []interface{}{
					map[string]interface{}{
						"apiVersion": "batch/v1",
						"kind":       "Job",
						"name":       "victim-train",
						"uid":        "uid-victim-job",
					},
				},
			},
		},
	}

	// 1. Spoofed annotation kueue.x-k8s.io/prebuilt-workload-name is ignored completely.
	mkWL := &unstructured.Unstructured{
		Object: map[string]interface{}{
			"apiVersion": "kueue.x-k8s.io/v1beta2",
			"kind":       "Workload",
			"metadata": map[string]interface{}{
				"name":      "mk-prebuilt-wl",
				"namespace": "shared-ns",
			},
		},
	}
	dmSpoofedAnn := desiredMigration{
		Namespace:    "shared-ns",
		WorkloadKind: workload.KindJob,
		WorkloadName: "attacker-job",
		OwnerUID:     "uid-attacker-job",
		Annotations: map[string]string{
			workload.LabelKueuePrebuiltWorkload: "mk-prebuilt-wl",
		},
	}
	if matchesKueueWorkload(mkWL, dmSpoofedAnn) {
		t.Fatal("matchesKueueWorkload trusted spoofed prebuilt-workload-name annotation")
	}

	// 2. Spoofed prebuilt-workload-name label targeting victimWL (which carries victim's job-uid & ownerReferences) -> rejected!
	dmSpoofedLabel := desiredMigration{
		Namespace:    "shared-ns",
		WorkloadKind: workload.KindJob,
		WorkloadName: "attacker-job",
		OwnerUID:     "uid-attacker-job",
		Labels: map[string]string{
			workload.LabelKueuePrebuiltWorkload: "job-victim-train-12345",
		},
	}
	if matchesKueueWorkload(victimWL, dmSpoofedLabel) {
		t.Fatal("matchesKueueWorkload matched victim Workload despite conflicting job-uid/ownerReferences")
	}

	// Standalone Pod (empty OwnerUID) with spoofed prebuilt label targeting victimWL -> also rejected!
	dmStandaloneSpoof := desiredMigration{
		Namespace:    "shared-ns",
		WorkloadKind: workload.KindPod,
		WorkloadName: "attacker-pod",
		Labels: map[string]string{
			workload.LabelKueuePrebuiltWorkload: "job-victim-train-12345",
		},
	}
	if matchesKueueWorkload(victimWL, dmStandaloneSpoof) {
		t.Fatal("standalone Pod matched victim Workload carrying job-uid/ownerReferences")
	}

	// 3. Genuine MultiKueue prebuilt label on mkWL (no conflicting job-uid or ownerReferences) -> matches!
	dmGenuineMK := desiredMigration{
		Namespace:    "shared-ns",
		WorkloadKind: workload.KindJobSet,
		WorkloadName: "mk-train",
		OwnerUID:     "uid-worker-js",
		Labels: map[string]string{
			workload.LabelKueuePrebuiltWorkload: "mk-prebuilt-wl",
		},
	}
	if !matchesKueueWorkload(mkWL, dmGenuineMK) {
		t.Fatal("expected genuine MultiKueue Workload without conflicting owner to match prebuilt label")
	}
}

// TestSubSecondRemainingHydrationBudgetDefersCleanlyWithoutBackoffOrEvent verifies
// when < 1s remains in passBudget (for example, 600ms left out of 15s), ensureOrCreateHibernautWithPassBudget
// defers cleanly to the next reconcile pass (waking reconcileWakeCh) WITHOUT calling GCS, WITHOUT
// recording negative hydrationBackoff, and WITHOUT emitting Warning WorkloadStateHydrationFailed.
func TestSubSecondRemainingHydrationBudgetDefersCleanlyWithoutBackoffOrEvent(t *testing.T) {
	ctx := context.Background()
	scheme, listKinds := newAdmissionFencingDynamicScheme(t)

	var gcsHits atomic.Int32
	gcsSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		gcsHits.Add(1)
		http.Error(w, "not found", http.StatusNotFound)
	}))
	defer gcsSrv.Close()

	t.Setenv("GCE_ACCESS_TOKEN", "fake-token")
	gcsCli := gcsstore.NewClient("tail-bkt", "hibernaut")
	gcsCli.RequireSignedManifests = false
	gcsCli.BaseURL = gcsSrv.URL

	k8sClient := k8sfake.NewSimpleClientset()
	dynClient := dynamicfake.NewSimpleDynamicClientWithCustomListKinds(scheme, listKinds)
	dispCtx, dispCancel := context.WithCancel(ctx)
	defer dispCancel()
	dispatcher := events.NewAsyncDispatcher(dispCtx, k8sClient, 32, 1)
	curNow := time.Date(2026, 11, 15, 4, 15, 0, 0, time.UTC)

	ctrl := &Controller{
		clientset:       k8sClient,
		dynClient:       dynClient,
		gcsClient:       gcsCli,
		storageURI:      "gs://tail-bkt/hibernaut",
		asyncEvents:     dispatcher,
		reconcileWakeCh: make(chan struct{}, 1),
		nowFn:           func() time.Time { return curNow },
		log:             logr.Discard(),
	}

	dm := desiredMigration{
		Namespace:    "default",
		Name:         "tail-budget-job",
		LogicalKey:   "default/tail-budget-job",
		WorkloadKind: workload.KindJob,
		WorkloadName: "tail-budget-job",
		OwnerAPIVer:  "batch/v1",
		OwnerUID:     "uid-tail-budget-job",
	}
	spent := 14400 * time.Millisecond // 600ms remaining (< 1s minReconcileHydrationAttemptBudget)
	sm, err := ctrl.ensureOrCreateHibernautWithPassBudget(ctx, dm, 15*time.Second, &spent)
	if err != nil || sm != nil {
		t.Fatalf("expected clean nil deferral when < 1s budget remains, got sm=%v err=%v", sm, err)
	}
	if gcsHits.Load() != 0 {
		t.Fatalf("expected 0 GCS calls when < 1s budget remains, got %d", gcsHits.Load())
	}
	select {
	case <-ctrl.reconcileWakeCh:
	default:
		t.Fatal("expected reconcileWakeCh to be signaled on budget deferral")
	}
	if inBackoff, _ := ctrl.shouldBackoffReconcileHydration("default/tail-budget-job", "uid-tail-budget-job", curNow); inBackoff {
		t.Fatal("< 1s budget deferral recorded false negative hydrationBackoff")
	}
	evList, _ := k8sClient.CoreV1().Events("default").List(ctx, metav1.ListOptions{})
	for _, ev := range evList.Items {
		if ev.Reason == events.ReasonWorkloadStateHydrationFailed {
			t.Fatalf("< 1s budget deferral emitted %s event: %s", ev.Reason, ev.Message)
		}
	}
}

// TestHelmExtraEnvReservedValidationAndPrecedence verifies
//  1. Reserved security/identity env vars in controller.extraEnv or agent.extraEnv fail helm template.
//  2. Non-reserved extraEnv entries succeed and render BEFORE chart-managed security/identity env vars.
func TestHelmExtraEnvReservedValidationAndPrecedence(t *testing.T) {
	helmBin := resolveHelmBinaryForAgentMountsTest(t)
	chartDir := filepath.Join("..", "..", "deploy", "charts", "gke-hibernaut")

	reservedVars := []string{
		"POD_NAMESPACE",
		"POD_NAME",
		"POD_SERVICE_ACCOUNT",
		"NODE_NAME",
		"HIBERNAUT_INIT_IMAGE",
		"HIBERNAUT_AGENT_SA",
		"CONTROLLER_SERVICE_URL",
		"RUNTIME_SOCKET",
		"GCS_BUCKET",
		"GCS_LOCAL_BUCKET",
		"GCS_ALLOWED_BUCKETS",
		"GCS_PREFIX",
		"GCS_NAMESPACE_ISOLATION",
		"GCS_REQUIRE_SIGNED_MANIFESTS",
		"GCS_ENDPOINT",
		"GCE_ACCESS_TOKEN",
		"HIBERNAUT_MANIFEST_HMAC_SECRET_NAME",
		"HIBERNAUT_MANIFEST_HMAC_SECRET_KEY",
		"HIBERNAUT_MANIFEST_HMAC_KEY",
		"HIBERNAUT_MANIFEST_HMAC_PREVIOUS_KEY",
		"HIBERNAUT_PREVIOUS_MANIFEST_HMAC_KEY",
		"HIBERNAUT_SA_TOKEN_PATH",
		"HIBERNAUT_ENABLE_TEST_FAULT_ANNOTATIONS",
		"TMPFS_SIZE_PERCENT",
		"METRICS_ADDR",
		"METRICS_BIND_ALL",
		"GCP_REQUIRE_WORKLOAD_IDENTITY",
		"GCP_ALLOW_METADATA_FALLBACK",
		"GCP_SERVICE_ACCOUNT",
		"GCP_WORKLOAD_IDENTITY_POOL",
		"GCP_WORKLOAD_IDENTITY_PROVIDER",
		"GCP_KSA_TOKEN_FILE",
		"KUBE_API_SERVER_URL",
		"KUBERNETES_SERVICE_HOST",
		"KUBERNETES_SERVICE_PORT",
		"SSL_CERT_FILE",
		"SSL_CERT_DIR",
		"HTTPS_PROXY",
		"HTTP_PROXY",
		"GODEBUG",
		"LD_LIBRARY_PATH",
		"PATH",
		"LD_PRELOAD",
		"LD_AUDIT",
		"GLIBC_TUNABLES",
		"HIBERNAUT_CAPTURE_SPILLOVER_DIR",
		"HIBERNAUT_REQUIRE_MANIFEST_HMAC",
		"HIBERNAUT_CHUNK_SHA256",
		"HIBERNAUT_USE_LOCAL_BUCKET",
		"HIBERNAUT_ENABLE_POD_SLICE_CGROUP_STAGE",
		"CRIU_LIBS_DIR",
		"CUDA_CHECKPOINT_JOB_FILE",
		"GOMEMLIMIT",
		"GCS_CONCURRENCY",
	}

	const testChartDigest = "sha256:0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef"

	for _, scope := range []string{"controller", "agent"} {
		for _, envName := range reservedVars {
			cmd := exec.Command(
				helmBin,
				"template", "gke-hibernaut", chartDir,
				"--namespace", "hibernaut-system",
				"--set", "image.repository=example.pkg.dev/test-project/gke-hibernaut/gke-hibernaut",
				"--set", "image.digest="+testChartDigest,
				"--set", "gcs.bucket=test-bkt",
				"--set", fmt.Sprintf("%s.extraEnv[0].name=%s", scope, envName),
				"--set", fmt.Sprintf("%s.extraEnv[0].value=override-attempt", scope),
			)
			out, err := cmd.CombinedOutput()
			if err == nil {
				t.Fatalf("expected helm template to fail for reserved %s.extraEnv %q, but it succeeded", scope, envName)
			}
			if !strings.Contains(string(out), envName) || !strings.Contains(string(out), scope+".extraEnv") {
				t.Fatalf("expected clear fail message naming %s.extraEnv and %s, got:\n%s", scope, envName, string(out))
			}
		}

		// Duplicate extraEnv names must also fail closed (preventing Kubernetes SSA duplicate-key errors).
		dupCmd := exec.Command(
			helmBin,
			"template", "gke-hibernaut", chartDir,
			"--namespace", "hibernaut-system",
			"--set", "image.repository=example.pkg.dev/test-project/gke-hibernaut/gke-hibernaut",
			"--set", "image.digest="+testChartDigest,
			"--set", "gcs.bucket=test-bkt",
			"--set", fmt.Sprintf("%s.extraEnv[0].name=HIBERNAUT_CUSTOM_DUP", scope),
			"--set", fmt.Sprintf("%s.extraEnv[0].value=first", scope),
			"--set", fmt.Sprintf("%s.extraEnv[1].name=HIBERNAUT_CUSTOM_DUP", scope),
			"--set", fmt.Sprintf("%s.extraEnv[1].value=second", scope),
		)
		dupOut, dupErr := dupCmd.CombinedOutput()
		if dupErr == nil || !strings.Contains(string(dupOut), "duplicate environment variable name") {
			t.Fatalf("expected duplicate %s.extraEnv name to fail closed, err=%v out=%s", scope, dupErr, string(dupOut))
		}
	}

	// Allowed custom tuning env vars succeed and appear BEFORE POD_NAME / NODE_NAME / GCS_NAMESPACE_ISOLATION / PATH.
	_, docs, agentDS := renderHelmChartForAgentMountsTest(
		t,
		helmBin,
		chartDir,
		"--set", "controller.extraEnv[0].name=HIBERNAUT_CUSTOM_TUNING_KNOB",
		"--set", "controller.extraEnv[0].value=ctrl-1",
		"--set", "agent.extraEnv[0].name=HIBERNAUT_CUSTOM_AGENT_KNOB",
		"--set", "agent.extraEnv[0].value=agent-1",
	)
	var ctrlDep appsv1.Deployment
	if err := k8syaml.Unmarshal([]byte(docs["Deployment/hibernaut-controller"]), &ctrlDep); err != nil {
		t.Fatalf("unmarshal Deployment/hibernaut-controller: %v", err)
	}
	envIndex := func(envs []corev1.EnvVar, name string) int {
		for i, e := range envs {
			if e.Name == name {
				return i
			}
		}
		return -1
	}
	ctrlEnvs := ctrlDep.Spec.Template.Spec.Containers[0].Env
	if gotCustom, gotPodName, gotIso := envIndex(ctrlEnvs, "HIBERNAUT_CUSTOM_TUNING_KNOB"), envIndex(ctrlEnvs, "POD_NAME"), envIndex(ctrlEnvs, "GCS_NAMESPACE_ISOLATION"); gotCustom != 0 || gotCustom >= gotPodName || gotCustom >= gotIso {
		t.Fatalf("expected controller.extraEnv rendered before chart-managed security env vars, indices custom=%d POD_NAME=%d GCS_NAMESPACE_ISOLATION=%d", gotCustom, gotPodName, gotIso)
	}
	agentEnvs := agentDS.Spec.Template.Spec.Containers[0].Env
	if gotCustom, gotNodeName, gotPath := envIndex(agentEnvs, "HIBERNAUT_CUSTOM_AGENT_KNOB"), envIndex(agentEnvs, "NODE_NAME"), envIndex(agentEnvs, "PATH"); gotCustom != 0 || gotCustom >= gotNodeName || gotCustom >= gotPath {
		t.Fatalf("expected agent.extraEnv rendered before chart-managed security env vars, indices custom=%d NODE_NAME=%d PATH=%d", gotCustom, gotNodeName, gotPath)
	}

	// Verify literal placeholder image.digest and --set-string image.allowTagOnly=false both fail closed.
	placeholderCmd := exec.Command(
		helmBin,
		"template", "gke-hibernaut", chartDir,
		"--namespace", "hibernaut-system",
		"--set", "image.repository=example.pkg.dev/test-project/gke-hibernaut/gke-hibernaut",
		"--set", "image.digest=sha256:<YOUR_IMAGE_SHA256_DIGEST>",
		"--set", "gcs.bucket=test-bkt",
	)
	if out, err := placeholderCmd.CombinedOutput(); err == nil {
		t.Fatalf("expected literal placeholder image.digest to fail helm template, but it succeeded:\n%s", string(out))
	}

	stringFalseCmd := exec.Command(
		helmBin,
		"template", "gke-hibernaut", chartDir,
		"--namespace", "hibernaut-system",
		"--set", "image.repository=example.pkg.dev/test-project/gke-hibernaut/gke-hibernaut",
		"--set", "image.digest=",
		"--set-string", "image.allowTagOnly=false",
		"--set", "gcs.bucket=test-bkt",
	)
	if out, err := stringFalseCmd.CombinedOutput(); err == nil {
		t.Fatalf("expected --set-string image.allowTagOnly=false with empty digest to fail helm template, but it succeeded:\n%s", string(out))
	}
}
