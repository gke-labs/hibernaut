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
	"fmt"
	"maps"
	"reflect"
	"strconv"
	"strings"
	"testing"
	"unicode"

	"github.com/go-logr/logr"
	batchv1 "k8s.io/api/batch/v1"
	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/api/resource"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/runtime/schema"
	k8stypes "k8s.io/apimachinery/pkg/types"
	k8syaml "k8s.io/apimachinery/pkg/util/yaml"
	dynamicfake "k8s.io/client-go/dynamic/fake"
	k8sfake "k8s.io/client-go/kubernetes/fake"
	k8stesting "k8s.io/client-go/testing"
	"k8s.io/utils/ptr"

	"github.com/gke-labs/hibernaut/pkg/events"
	"github.com/gke-labs/hibernaut/pkg/workload"
)

// Lightweight custom subset CEL interpreter used for offline unit tests (covering
// the exact subset of CEL constructs used across deploy/charts/gke-hibernaut/crds/hibernauts.yaml
// and deploy/charts/gke-hibernaut/templates/validatingadmissionpolicy.yaml:
//   ||, &&, !, ==, !=, in, has(a.b.c), x.startsWith(p), m.all(k, e), m.exists(k, e),
//   field selection (a.b), indexing (a[k]), list literals ([...]), strings, bools, null).

type celTokKind int

const (
	celTokEOF celTokKind = iota
	celTokIdent
	celTokString
	celTokLParen
	celTokRParen
	celTokLBrack
	celTokRBrack
	celTokDot
	celTokComma
	celTokOr
	celTokAnd
	celTokEq
	celTokNeq
	celTokBang
)

type celToken struct {
	kind celTokKind
	val  string
	pos  int
}

func tokenizeK8sCEL(src string) ([]celToken, error) {
	var out []celToken
	i := 0
	for i < len(src) {
		ch := src[i]
		if unicode.IsSpace(rune(ch)) {
			i++
			continue
		}
		switch {
		case strings.HasPrefix(src[i:], "||"):
			out = append(out, celToken{kind: celTokOr, val: "||", pos: i})
			i += 2
		case strings.HasPrefix(src[i:], "&&"):
			out = append(out, celToken{kind: celTokAnd, val: "&&", pos: i})
			i += 2
		case strings.HasPrefix(src[i:], "=="):
			out = append(out, celToken{kind: celTokEq, val: "==", pos: i})
			i += 2
		case strings.HasPrefix(src[i:], "!="):
			out = append(out, celToken{kind: celTokNeq, val: "!=", pos: i})
			i += 2
		case ch == '!':
			out = append(out, celToken{kind: celTokBang, val: "!", pos: i})
			i++
		case ch == '(':
			out = append(out, celToken{kind: celTokLParen, val: "(", pos: i})
			i++
		case ch == ')':
			out = append(out, celToken{kind: celTokRParen, val: ")", pos: i})
			i++
		case ch == '[':
			out = append(out, celToken{kind: celTokLBrack, val: "[", pos: i})
			i++
		case ch == ']':
			out = append(out, celToken{kind: celTokRBrack, val: "]", pos: i})
			i++
		case ch == '.':
			out = append(out, celToken{kind: celTokDot, val: ".", pos: i})
			i++
		case ch == ',':
			out = append(out, celToken{kind: celTokComma, val: ",", pos: i})
			i++
		case ch == '"' || ch == '\'':
			quote := ch
			start := i
			i++
			var sb strings.Builder
			closed := false
			for i < len(src) {
				if src[i] == '\\' && i+1 < len(src) {
					i++
					sb.WriteByte(src[i])
					i++
					continue
				}
				if src[i] == quote {
					i++
					closed = true
					break
				}
				sb.WriteByte(src[i])
				i++
			}
			if !closed {
				return nil, fmt.Errorf("unterminated CEL string at %d", start)
			}
			out = append(out, celToken{kind: celTokString, val: sb.String(), pos: start})
		case unicode.IsLetter(rune(ch)) || ch == '_':
			start := i
			for i < len(src) && (unicode.IsLetter(rune(src[i])) || unicode.IsDigit(rune(src[i])) || src[i] == '_') {
				i++
			}
			out = append(out, celToken{kind: celTokIdent, val: src[start:i], pos: start})
		default:
			return nil, fmt.Errorf("unexpected character %q at %d in CEL %q", ch, i, src)
		}
	}
	out = append(out, celToken{kind: celTokEOF, pos: len(src)})
	return out, nil
}

type celNode interface{}

type (
	celLitNode   struct{ val interface{} }
	celIdentNode struct{ name string }
	celListNode  struct{ elems []celNode }
	celUnaryNode struct {
		op string
		x  celNode
	}
	celBinaryNode struct {
		op  string
		lhs celNode
		rhs celNode
	}
	celSelectNode struct {
		target celNode
		field  string
	}
	celIndexNode struct {
		target celNode
		index  celNode
	}
	celHasNode struct {
		selectChain celNode
	}
	celMethodNode struct {
		recv celNode
		name string
		args []celNode
	}
)

type celParser struct {
	toks []celToken
	idx  int
}

func (p *celParser) peek() celToken { return p.toks[p.idx] }
func (p *celParser) next() celToken {
	t := p.toks[p.idx]
	if p.idx+1 < len(p.toks) {
		p.idx++
	}
	return t
}

func (p *celParser) expect(k celTokKind) (celToken, error) {
	t := p.peek()
	if t.kind != k {
		return t, fmt.Errorf("expected token %v at pos %d, got %v (%q)", k, t.pos, t.kind, t.val)
	}
	return p.next(), nil
}

func parseK8sCELExpr(src string) (celNode, error) {
	toks, err := tokenizeK8sCEL(src)
	if err != nil {
		return nil, err
	}
	p := &celParser{toks: toks}
	node, err := p.parseOr()
	if err != nil {
		return nil, err
	}
	if p.peek().kind != celTokEOF {
		return nil, fmt.Errorf("unexpected trailing token %q at pos %d", p.peek().val, p.peek().pos)
	}
	return node, nil
}

func (p *celParser) parseOr() (celNode, error) {
	left, err := p.parseAnd()
	if err != nil {
		return nil, err
	}
	for p.peek().kind == celTokOr {
		p.next()
		right, err := p.parseAnd()
		if err != nil {
			return nil, err
		}
		left = celBinaryNode{op: "||", lhs: left, rhs: right}
	}
	return left, nil
}

func (p *celParser) parseAnd() (celNode, error) {
	left, err := p.parseRel()
	if err != nil {
		return nil, err
	}
	for p.peek().kind == celTokAnd {
		p.next()
		right, err := p.parseRel()
		if err != nil {
			return nil, err
		}
		left = celBinaryNode{op: "&&", lhs: left, rhs: right}
	}
	return left, nil
}

func (p *celParser) parseRel() (celNode, error) {
	left, err := p.parseUnary()
	if err != nil {
		return nil, err
	}
	switch {
	case p.peek().kind == celTokEq:
		p.next()
		right, err := p.parseUnary()
		if err != nil {
			return nil, err
		}
		return celBinaryNode{op: "==", lhs: left, rhs: right}, nil
	case p.peek().kind == celTokNeq:
		p.next()
		right, err := p.parseUnary()
		if err != nil {
			return nil, err
		}
		return celBinaryNode{op: "!=", lhs: left, rhs: right}, nil
	case p.peek().kind == celTokIdent && p.peek().val == "in":
		p.next()
		right, err := p.parseUnary()
		if err != nil {
			return nil, err
		}
		return celBinaryNode{op: "in", lhs: left, rhs: right}, nil
	}
	return left, nil
}

func (p *celParser) parseUnary() (celNode, error) {
	if p.peek().kind == celTokBang {
		p.next()
		sub, err := p.parseUnary()
		if err != nil {
			return nil, err
		}
		return celUnaryNode{op: "!", x: sub}, nil
	}
	return p.parsePrimary()
}

func (p *celParser) parsePrimary() (celNode, error) {
	var base celNode
	tok := p.peek()
	switch tok.kind {
	case celTokLParen:
		p.next()
		inner, err := p.parseOr()
		if err != nil {
			return nil, err
		}
		if _, err := p.expect(celTokRParen); err != nil {
			return nil, err
		}
		base = inner
	case celTokLBrack:
		p.next()
		var elems []celNode
		if p.peek().kind != celTokRBrack {
			for {
				el, err := p.parseOr()
				if err != nil {
					return nil, err
				}
				elems = append(elems, el)
				if p.peek().kind != celTokComma {
					break
				}
				p.next()
			}
		}
		if _, err := p.expect(celTokRBrack); err != nil {
			return nil, err
		}
		base = celListNode{elems: elems}
	case celTokString:
		p.next()
		base = celLitNode{val: tok.val}
	case celTokIdent:
		p.next()
		switch tok.val {
		case "true":
			base = celLitNode{val: true}
		case "false":
			base = celLitNode{val: false}
		case "null":
			base = celLitNode{val: nil}
		case "has":
			if _, err := p.expect(celTokLParen); err != nil {
				return nil, err
			}
			arg, err := p.parseOr()
			if err != nil {
				return nil, err
			}
			if _, err := p.expect(celTokRParen); err != nil {
				return nil, err
			}
			base = celHasNode{selectChain: arg}
		default:
			base = celIdentNode{name: tok.val}
		}
	default:
		return nil, fmt.Errorf("unexpected token %v (%q) at pos %d", tok.kind, tok.val, tok.pos)
	}

	for {
		switch p.peek().kind {
		case celTokDot:
			p.next()
			idTok, err := p.expect(celTokIdent)
			if err != nil {
				return nil, err
			}
			if p.peek().kind == celTokLParen {
				p.next()
				var args []celNode
				if p.peek().kind != celTokRParen {
					for {
						a, err := p.parseOr()
						if err != nil {
							return nil, err
						}
						args = append(args, a)
						if p.peek().kind != celTokComma {
							break
						}
						p.next()
					}
				}
				if _, err := p.expect(celTokRParen); err != nil {
					return nil, err
				}
				base = celMethodNode{recv: base, name: idTok.val, args: args}
			} else {
				base = celSelectNode{target: base, field: idTok.val}
			}
		case celTokLBrack:
			p.next()
			idxExpr, err := p.parseOr()
			if err != nil {
				return nil, err
			}
			if _, err := p.expect(celTokRBrack); err != nil {
				return nil, err
			}
			base = celIndexNode{target: base, index: idxExpr}
		default:
			return base, nil
		}
	}
}

func evalCELNode(node celNode, env map[string]interface{}) (interface{}, error) {
	switch n := node.(type) {
	case celLitNode:
		return n.val, nil
	case celIdentNode:
		v, ok := env[n.name]
		if !ok {
			return nil, fmt.Errorf("undeclared identifier %q", n.name)
		}
		return v, nil
	case celListNode:
		out := make([]interface{}, len(n.elems))
		for i, el := range n.elems {
			v, err := evalCELNode(el, env)
			if err != nil {
				return nil, err
			}
			out[i] = v
		}
		return out, nil
	case celUnaryNode:
		v, err := evalCELNode(n.x, env)
		if err != nil {
			return nil, err
		}
		b, ok := v.(bool)
		if !ok {
			return nil, fmt.Errorf("! requires bool, got %T", v)
		}
		return !b, nil
	case celHasNode:
		sel, ok := n.selectChain.(celSelectNode)
		if !ok {
			return nil, fmt.Errorf("has() requires field selection, got %T", n.selectChain)
		}
		parent, err := evalCELNode(sel.target, env)
		if err != nil {
			return false, nil
		}
		m, ok := toStringMap(parent)
		if !ok || m == nil {
			return false, nil
		}
		_, exists := m[sel.field]
		return exists, nil
	case celSelectNode:
		parent, err := evalCELNode(n.target, env)
		if err != nil {
			return nil, err
		}
		m, ok := toStringMap(parent)
		if !ok || m == nil {
			return nil, fmt.Errorf("cannot select field %q on %T", n.field, parent)
		}
		val, exists := m[n.field]
		if !exists {
			return nil, fmt.Errorf("no such key: %s", n.field)
		}
		return val, nil
	case celIndexNode:
		target, err := evalCELNode(n.target, env)
		if err != nil {
			return nil, err
		}
		keyVal, err := evalCELNode(n.index, env)
		if err != nil {
			return nil, err
		}
		keyStr, ok := keyVal.(string)
		if !ok {
			return nil, fmt.Errorf("map index must be string, got %T", keyVal)
		}
		m, ok := toStringMap(target)
		if !ok || m == nil {
			return nil, fmt.Errorf("cannot index %T", target)
		}
		val, exists := m[keyStr]
		if !exists {
			return nil, fmt.Errorf("no such key: %s", keyStr)
		}
		return val, nil
	case celMethodNode:
		recv, err := evalCELNode(n.recv, env)
		if err != nil {
			return nil, err
		}
		switch n.name {
		case "startsWith":
			if len(n.args) != 1 {
				return nil, fmt.Errorf("startsWith expects 1 arg")
			}
			s, ok1 := recv.(string)
			argVal, err := evalCELNode(n.args[0], env)
			if err != nil {
				return nil, err
			}
			pfx, ok2 := argVal.(string)
			if !ok1 || !ok2 {
				return nil, fmt.Errorf("startsWith expects strings")
			}
			return strings.HasPrefix(s, pfx), nil
		case "all", "exists":
			if len(n.args) != 2 {
				return nil, fmt.Errorf("%s expects 2 args", n.name)
			}
			iterIdent, ok := n.args[0].(celIdentNode)
			if !ok {
				return nil, fmt.Errorf("%s first arg must be identifier", n.name)
			}
			keys, err := extractIterKeys(recv)
			if err != nil {
				return nil, err
			}
			for _, k := range keys {
				subEnv := maps.Clone(env)
				subEnv[iterIdent.name] = k
				res, err := evalCELNode(n.args[1], subEnv)
				if err != nil {
					return nil, err
				}
				b, ok := res.(bool)
				if !ok {
					return nil, fmt.Errorf("%s predicate returned %T", n.name, res)
				}
				if n.name == "all" && !b {
					return false, nil
				}
				if n.name == "exists" && b {
					return true, nil
				}
			}
			return n.name == "all", nil
		default:
			return nil, fmt.Errorf("unsupported CEL method %q", n.name)
		}
	case celBinaryNode:
		switch n.op {
		case "||":
			lv, lErr := evalCELNode(n.lhs, env)
			if lErr == nil {
				if lb, ok := lv.(bool); ok && lb {
					return true, nil
				}
			}
			rv, rErr := evalCELNode(n.rhs, env)
			if rErr != nil {
				return nil, rErr
			}
			if rb, ok := rv.(bool); ok && rb {
				return true, nil
			}
			if lErr != nil {
				return nil, lErr
			}
			return false, nil
		case "&&":
			lv, lErr := evalCELNode(n.lhs, env)
			if lErr == nil {
				if lb, ok := lv.(bool); ok && !lb {
					return false, nil
				}
			}
			rv, rErr := evalCELNode(n.rhs, env)
			if rErr == nil {
				if rb, ok := rv.(bool); ok && !rb {
					return false, nil
				}
			}
			if lErr != nil {
				return nil, lErr
			}
			if rErr != nil {
				return nil, rErr
			}
			return true, nil
		case "==", "!=":
			lv, err := evalCELNode(n.lhs, env)
			if err != nil {
				return nil, err
			}
			rv, err := evalCELNode(n.rhs, env)
			if err != nil {
				return nil, err
			}
			eq := reflect.DeepEqual(lv, rv)
			if n.op == "==" {
				return eq, nil
			}
			return !eq, nil
		case "in":
			lv, err := evalCELNode(n.lhs, env)
			if err != nil {
				return nil, err
			}
			rv, err := evalCELNode(n.rhs, env)
			if err != nil {
				return nil, err
			}
			if m, ok := toStringMap(rv); ok {
				ks, sOK := lv.(string)
				if !sOK {
					return false, nil
				}
				_, exists := m[ks]
				return exists, nil
			}
			switch sl := rv.(type) {
			case []interface{}:
				for _, item := range sl {
					if reflect.DeepEqual(lv, item) {
						return true, nil
					}
				}
				return false, nil
			case []string:
				for _, item := range sl {
					if reflect.DeepEqual(lv, item) {
						return true, nil
					}
				}
				return false, nil
			default:
				return nil, fmt.Errorf("unsupported right-hand side %T for 'in'", rv)
			}
		}
	}
	return nil, fmt.Errorf("unsupported CEL node %T", node)
}

func toStringMap(v interface{}) (map[string]interface{}, bool) {
	switch m := v.(type) {
	case map[string]interface{}:
		return m, true
	case map[string]string:
		out := make(map[string]interface{}, len(m))
		for k, val := range m {
			out[k] = val
		}
		return out, true
	default:
		return nil, false
	}
}

func extractIterKeys(v interface{}) ([]interface{}, error) {
	if m, ok := toStringMap(v); ok {
		out := make([]interface{}, 0, len(m))
		for k := range m {
			out = append(out, k)
		}
		return out, nil
	}
	switch sl := v.(type) {
	case []interface{}:
		return sl, nil
	case []string:
		out := make([]interface{}, len(sl))
		for i, s := range sl {
			out[i] = s
		}
		return out, nil
	default:
		return nil, fmt.Errorf("cannot iterate %T", v)
	}
}

func evalK8sCELExpr(expr string, vars map[string]interface{}) (bool, error) {
	astNode, err := parseK8sCELExpr(expr)
	if err != nil {
		return false, err
	}
	res, err := evalCELNode(astNode, vars)
	if err != nil {
		return false, err
	}
	b, ok := res.(bool)
	if !ok {
		return false, fmt.Errorf("CEL expression evaluated to %T, want bool", res)
	}
	return b, nil
}

func evalAllCRDSpecValidations(t *testing.T, validations []interface{}, oldSpec, newSpec map[string]interface{}) bool {
	t.Helper()
	for _, raw := range validations {
		m, ok := raw.(map[string]interface{})
		if !ok {
			continue
		}
		rule, _ := m["rule"].(string)
		okRule, err := evalK8sCELExpr(rule, map[string]interface{}{
			"oldSelf": oldSpec,
			"self":    newSpec,
		})
		if err != nil {
			t.Fatalf("CEL rule %q evaluation error: %v", rule, err)
		}
		if !okRule {
			return false
		}
	}
	return true
}

func verifyHibernautCRDSpecCELTransitions(t *testing.T, validations []interface{}) {
	t.Helper()
	baseSpec := func() map[string]interface{} {
		return map[string]interface{}{
			"logicalKey":     "default/job-a",
			"workloadKind":   "Job",
			"workloadName":   "job-a",
			"jobName":        "job-a",
			"storagePVC":     "",
			"fallbackPolicy": "ColdRestart",
		}
	}

	// 1. Identical update and write-once initial population of specFingerprint, prebuiltWorkloadName, explicitWorkloadKey -> ALLOWED.
	old1 := baseSpec()
	new1 := baseSpec()
	new1["specFingerprint"] = "sha256-fp-1"
	new1["prebuiltWorkloadName"] = "mk-wl-1"
	new1["explicitWorkloadKey"] = false
	if !evalAllCRDSpecValidations(t, validations, old1, new1) {
		t.Fatal("expected initial write-once population of specFingerprint/prebuiltWorkloadName/explicitWorkloadKey to be allowed")
	}

	// 2. Mutating or deleting any write-once field once set -> DENIED!
	for _, tc := range []struct {
		name   string
		mutate func(map[string]interface{})
	}{
		{"mutate_specFingerprint", func(s map[string]interface{}) { s["specFingerprint"] = "sha256-forged" }},
		{"delete_specFingerprint", func(s map[string]interface{}) { delete(s, "specFingerprint") }},
		{"mutate_prebuiltWorkloadName", func(s map[string]interface{}) { s["prebuiltWorkloadName"] = "evil-wl" }},
		{"delete_prebuiltWorkloadName", func(s map[string]interface{}) { delete(s, "prebuiltWorkloadName") }},
		{"flip_explicitWorkloadKey_false_to_true", func(s map[string]interface{}) { s["explicitWorkloadKey"] = true }},
		{"delete_explicitWorkloadKey", func(s map[string]interface{}) { delete(s, "explicitWorkloadKey") }},
		{"mutate_logicalKey", func(s map[string]interface{}) { s["logicalKey"] = "default/other" }},
		{"delete_logicalKey", func(s map[string]interface{}) { delete(s, "logicalKey") }},
		{"mutate_workloadKind", func(s map[string]interface{}) { s["workloadKind"] = "JobSet" }},
		{"mutate_workloadName", func(s map[string]interface{}) { s["workloadName"] = "other" }},
		{"mutate_jobName", func(s map[string]interface{}) { s["jobName"] = "other" }},
		{"mutate_storagePVC", func(s map[string]interface{}) { s["storagePVC"] = "other-pvc" }},
	} {
		cand := maps.Clone(new1)
		tc.mutate(cand)
		if evalAllCRDSpecValidations(t, validations, new1, cand) {
			t.Fatalf("expected CRD CEL validation to DENY %s, but it allowed %v -> %v", tc.name, new1, cand)
		}
	}
}

func TestStaleHibernautCRDSchemaDetectionAndThrottledWarningEvent(t *testing.T) {
	ctx := context.Background()
	scheme, listKinds := newStockoutRemediationDynamicScheme(t)

	job := &batchv1.Job{
		ObjectMeta: metav1.ObjectMeta{
			Name:      "stale-crd-job",
			Namespace: "default",
			UID:       k8stypes.UID("uid-stale-crd-job"),
			Labels:    map[string]string{workload.LabelEnabled: "true"},
		},
		Spec: batchv1.JobSpec{
			Template: corev1.PodTemplateSpec{
				ObjectMeta: metav1.ObjectMeta{Labels: map[string]string{workload.LabelEnabled: "true"}},
				Spec: corev1.PodSpec{Containers: []corev1.Container{{
					Name:      "trainer",
					Image:     "pytorch:2.5",
					Resources: corev1.ResourceRequirements{Limits: corev1.ResourceList{corev1.ResourceName("nvidia.com/gpu"): resource.MustParse("1")}},
				}}},
			},
		},
	}

	k8sClient := k8sfake.NewSimpleClientset(job)
	dynClient := dynamicfake.NewSimpleDynamicClientWithCustomListKinds(scheme, listKinds)

	// Simulate stale rc.14 CRD schema on API server UpdateStatus by pruning rc.15+ status fields!
	fullSchema := loadHibernautCRDOpenAPISchema(t)
	rc14Schema := runtime.DeepCopyJSON(fullSchema)
	rc14StatusProps, _, _ := unstructured.NestedMap(rc14Schema, "properties", "status", "properties")
	for _, k := range []string{"crossCluster", "abandonedSnapshots", "gcFirstFailedAt", "hydratedStateUID", "activePodUID"} {
		delete(rc14StatusProps, k)
	}
	_ = unstructured.SetNestedMap(rc14Schema, rc14StatusProps, "properties", "status", "properties")

	staleCRDActive := true
	dynClient.PrependReactor("update", "hibernauts", func(action k8stesting.Action) (bool, runtime.Object, error) {
		updAct, ok := action.(k8stesting.UpdateAction)
		if !ok || updAct.GetSubresource() != "status" {
			return false, nil, nil
		}
		u, ok := updAct.GetObject().(*unstructured.Unstructured)
		if !ok {
			return false, nil, nil
		}
		activeSchema := fullSchema
		if staleCRDActive {
			activeSchema = rc14Schema
		}
		prunedMap, _ := pruneAgainstOpenAPIV3Schema(runtime.DeepCopyJSON(u.Object), activeSchema, true).(map[string]interface{})
		prunedObj := &unstructured.Unstructured{Object: prunedMap}
		return true, prunedObj, nil
	})

	ctrl := &Controller{
		clientset:  k8sClient,
		dynClient:  dynClient,
		storageURI: "gs://test-bkt/hibernaut",
		log:        logr.Discard(),
	}

	dm := desiredMigration{
		Namespace:    "default",
		Name:         "stale-crd-job",
		LogicalKey:   "default/stale-crd-job",
		WorkloadKind: workload.KindJob,
		WorkloadName: "stale-crd-job",
		OwnerAPIVer:  "batch/v1",
		OwnerUID:     job.UID,
	}

	if _, err := ctrl.ensureOrCreateHibernautWithHydrationTimeout(ctx, dm, 0); err != nil {
		t.Fatalf("ensureOrCreateHibernautWithHydrationTimeout failed: %v", err)
	}

	evList, err := k8sClient.CoreV1().Events("default").List(ctx, metav1.ListOptions{})
	if err != nil {
		t.Fatal(err)
	}
	staleWarnings := 0
	for _, ev := range evList.Items {
		if ev.Reason == events.ReasonStaleHibernautCRDSchema {
			staleWarnings++
			if !strings.Contains(ev.Message, "kubectl apply -f deploy/charts/gke-hibernaut/crds/hibernauts.yaml") {
				t.Fatalf("StaleHibernautCRDSchema message missing remediation command: %s", ev.Message)
			}
		}
	}
	if staleWarnings != 1 {
		t.Fatalf("expected 1 StaleHibernautCRDSchema Warning Event under stale rc.14 CRD, got %d", staleWarnings)
	}

	// Immediate second status update must be throttled (still 1 Warning Event).
	sm, _ := dynClient.Resource(hibernautGVR).Namespace("default").Get(ctx, "stale-crd-job", metav1.GetOptions{})
	_, _ = ctrl.updateCompletedHibernautStatus(ctx, sm, map[string]interface{}{"crossCluster": false, "gcFirstFailedAt": "2026-11-15T00:00:00Z"})
	evList2, _ := k8sClient.CoreV1().Events("default").List(ctx, metav1.ListOptions{})
	countAfterThrottle := 0
	for _, ev := range evList2.Items {
		if ev.Reason == events.ReasonStaleHibernautCRDSchema {
			countAfterThrottle++
		}
	}
	if countAfterThrottle != 1 {
		t.Fatalf("expected StaleHibernautCRDSchema warning to be throttled within 10m window, got %d", countAfterThrottle)
	}

	// Once rc.16 CRD is applied (staleCRDActive = false), zero StaleHibernautCRDSchema warnings fire for new CRs!
	staleCRDActive = false
	dmClean := dm
	dmClean.Name = "clean-crd-job"
	dmClean.WorkloadName = "clean-crd-job"
	dmClean.LogicalKey = "default/clean-crd-job"
	if _, err := ctrl.ensureOrCreateHibernautWithHydrationTimeout(ctx, dmClean, 0); err != nil {
		t.Fatalf("ensureOrCreateHibernautWithHydrationTimeout (clean CRD): %v", err)
	}
	evList3, _ := k8sClient.CoreV1().Events("default").List(ctx, metav1.ListOptions{})
	for _, ev := range evList3.Items {
		if ev.Reason == events.ReasonStaleHibernautCRDSchema && ev.InvolvedObject.Name == "clean-crd-job" {
			t.Fatalf("unexpected StaleHibernautCRDSchema event when rc.16 CRD is installed: %s", ev.Message)
		}
	}
}

func TestHibernautSpecGuardVAPAndAnnotationFallbackRemoval(t *testing.T) {
	helmBin := resolveHelmBinaryForAgentMountsTest(t)
	chartDir := "../../deploy/charts/gke-hibernaut"
	_, docs, _ := renderHelmChartForAgentMountsTest(t, helmBin, chartDir)

	vapYAML := docs["ValidatingAdmissionPolicy/hibernaut-spec-guard"]
	bindingYAML := docs["ValidatingAdmissionPolicyBinding/hibernaut-spec-guard-binding"]
	if vapYAML == "" || bindingYAML == "" {
		t.Fatalf("expected hibernaut-spec-guard ValidatingAdmissionPolicy + Binding in default Helm render (got vap=%t binding=%t)", vapYAML != "", bindingYAML != "")
	}

	var vapObj map[string]interface{}
	if err := k8syaml.Unmarshal([]byte(vapYAML), &vapObj); err != nil {
		t.Fatalf("unmarshal hibernaut-spec-guard: %v", err)
	}
	vals, found, err := unstructured.NestedSlice(vapObj, "spec", "validations")
	if err != nil || !found || len(vals) == 0 {
		t.Fatalf("hibernaut-spec-guard validations missing: %v", err)
	}
	expr, _ := vals[0].(map[string]interface{})["expression"].(string)
	if strings.TrimSpace(expr) == "" {
		t.Fatal("hibernaut-spec-guard CEL expression is empty")
	}

	ctrlSA := "system:serviceaccount:hibernaut-system:hibernaut-controller-sa"
	testerUser := "alice@example.com"
	makeCR := func(spec map[string]interface{}, anns map[string]interface{}) map[string]interface{} {
		obj := map[string]interface{}{
			"metadata": map[string]interface{}{
				"name":        "train-job",
				"namespace":   "tester-alice",
				"annotations": anns,
			},
		}
		if spec != nil {
			obj["spec"] = spec
		}
		return obj
	}
	origSpec := map[string]interface{}{
		"workloadKind":   "Job",
		"workloadName":   "train-job",
		"logicalKey":     "tester-alice/train-job",
		"fallbackPolicy": "ColdRestart",
	}

	for _, tc := range []struct {
		name      string
		op        string
		user      string
		oldObj    interface{}
		newObj    map[string]interface{}
		wantAllow bool
	}{
		{
			name:      "controller_sa_CREATE_allowed",
			op:        "CREATE",
			user:      ctrlSA,
			oldObj:    nil,
			newObj:    makeCR(maps.Clone(origSpec), nil),
			wantAllow: true,
		},
		{
			name:      "controller_sa_spec_backfill_UPDATE_allowed",
			op:        "UPDATE",
			user:      ctrlSA,
			oldObj:    makeCR(maps.Clone(origSpec), nil),
			newObj:    makeCR(map[string]interface{}{"workloadKind": "Job", "workloadName": "train-job", "logicalKey": "tester-alice/train-job", "prebuiltWorkloadName": "wl-1"}, nil),
			wantAllow: true,
		},
		{
			name:      "tester_CREATE_spoofed_CR_denied",
			op:        "CREATE",
			user:      testerUser,
			oldObj:    nil,
			newObj:    makeCR(maps.Clone(origSpec), nil),
			wantAllow: false,
		},
		{
			name:      "tester_UPDATE_spoof_manifestHmacSecretRef_denied",
			op:        "UPDATE",
			user:      testerUser,
			oldObj:    makeCR(maps.Clone(origSpec), nil),
			newObj:    makeCR(map[string]interface{}{"workloadKind": "Job", "workloadName": "train-job", "logicalKey": "tester-alice/train-job", "fallbackPolicy": "ColdRestart", "manifestHmacSecretRef": map[string]interface{}{"name": "evil"}}, nil),
			wantAllow: false,
		},
		{
			name:      "tester_UPDATE_mutate_fallbackPolicy_denied",
			op:        "UPDATE",
			user:      testerUser,
			oldObj:    makeCR(maps.Clone(origSpec), nil),
			newObj:    makeCR(map[string]interface{}{"workloadKind": "Job", "workloadName": "train-job", "logicalKey": "tester-alice/train-job", "fallbackPolicy": "Fail"}, nil),
			wantAllow: false,
		},
		{
			name:      "tester_UPDATE_remove_spec_denied",
			op:        "UPDATE",
			user:      testerUser,
			oldObj:    makeCR(maps.Clone(origSpec), nil),
			newObj:    makeCR(nil, nil),
			wantAllow: false,
		},
		{
			name:      "tester_UPDATE_trigger_preemption_annotation_allowed",
			op:        "UPDATE",
			user:      testerUser,
			oldObj:    makeCR(maps.Clone(origSpec), nil),
			newObj:    makeCR(maps.Clone(origSpec), map[string]interface{}{"hibernaut.gke.io/trigger-preemption": "true"}),
			wantAllow: true,
		},
	} {
		got, err := evalK8sCELExpr(expr, map[string]interface{}{
			"request": map[string]interface{}{
				"operation": tc.op,
				"namespace": "tester-alice",
				"userInfo": map[string]interface{}{
					"username": tc.user,
				},
			},
			"oldObject": tc.oldObj,
			"object":    tc.newObj,
		})
		if err != nil {
			t.Fatalf("%s: CEL eval failed: %v", tc.name, err)
		}
		if got != tc.wantAllow {
			t.Fatalf("%s: hibernaut-spec-guard allowed=%t, want %t", tc.name, got, tc.wantAllow)
		}
	}

	// Verify extractPrebuiltWorkloadName and collectDesiredMigrations (lookupEviction) ignore annotations[workload.LabelKueuePrebuiltWorkload].
	if got := extractPrebuiltWorkloadName(
		map[string]string{"app": "demo"},
		map[string]string{workload.LabelKueuePrebuiltWorkload: "spoofed-from-annotation"},
	); got != "" {
		t.Fatalf("extractPrebuiltWorkloadName returned %q from annotation fallback, want empty string", got)
	}
	if got := extractPrebuiltWorkloadName(
		map[string]string{workload.LabelKueuePrebuiltWorkload: "legit-label-wl"},
		map[string]string{workload.LabelKueuePrebuiltWorkload: "ignored-ann"},
	); got != "legit-label-wl" {
		t.Fatalf("extractPrebuiltWorkloadName = %q, want legit-label-wl", got)
	}

	scheme := runtime.NewScheme()
	listKinds := map[schema.GroupVersionResource]string{
		hibernautGVR:  "HibernautList",
		jobSetGVR:     "JobSetList",
		pyTorchJobGVR: "PyTorchJobList",
		{Group: "kueue.x-k8s.io", Version: "v1beta2", Resource: "workloads"}:   "WorkloadList",
		{Group: "kueue.x-k8s.io", Version: "v1beta1", Resource: "workloads"}:   "WorkloadList",
		{Group: "kueue.x-k8s.io", Version: "v1beta2", Resource: "localqueues"}: "LocalQueueList",
	}
	evictedPrebuiltWL := &unstructured.Unstructured{
		Object: map[string]interface{}{
			"apiVersion": "kueue.x-k8s.io/v1beta2",
			"kind":       "Workload",
			"metadata": map[string]interface{}{
				"name":      "shared-prebuilt-wl",
				"namespace": "tester-alice",
			},
			"status": map[string]interface{}{
				"conditions": []interface{}{
					map[string]interface{}{
						"type":    "Evicted",
						"status":  "True",
						"reason":  "Preempted",
						"message": "higher priority job",
					},
				},
			},
		},
	}
	spoofJob := &batchv1.Job{
		ObjectMeta: metav1.ObjectMeta{
			Name:        "spoof-ann-job",
			Namespace:   "tester-alice",
			UID:         k8stypes.UID("uid-spoof-ann"),
			Labels:      map[string]string{workload.LabelEnabled: "true"},
			Annotations: map[string]string{workload.LabelKueuePrebuiltWorkload: "shared-prebuilt-wl"},
		},
		Spec: batchv1.JobSpec{
			Template: corev1.PodTemplateSpec{
				ObjectMeta: metav1.ObjectMeta{Labels: map[string]string{workload.LabelEnabled: "true"}},
				Spec: corev1.PodSpec{Containers: []corev1.Container{{
					Name:      "trainer",
					Image:     "pytorch:2.5",
					Resources: corev1.ResourceRequirements{Limits: corev1.ResourceList{corev1.ResourceName("nvidia.com/gpu"): resource.MustParse("1")}},
				}}},
			},
		},
	}
	legitJob := &batchv1.Job{
		ObjectMeta: metav1.ObjectMeta{
			Name:      "legit-lbl-job",
			Namespace: "tester-alice",
			UID:       k8stypes.UID("uid-legit-lbl"),
			Labels: map[string]string{
				workload.LabelEnabled:               "true",
				workload.LabelKueuePrebuiltWorkload: "shared-prebuilt-wl",
			},
		},
		Spec: batchv1.JobSpec{
			Template: corev1.PodTemplateSpec{
				ObjectMeta: metav1.ObjectMeta{Labels: map[string]string{workload.LabelEnabled: "true"}},
				Spec: corev1.PodSpec{Containers: []corev1.Container{{
					Name:      "trainer",
					Image:     "pytorch:2.5",
					Resources: corev1.ResourceRequirements{Limits: corev1.ResourceList{corev1.ResourceName("nvidia.com/gpu"): resource.MustParse("1")}},
				}}},
			},
		},
	}
	ctrl := &Controller{
		clientset:  k8sfake.NewSimpleClientset(spoofJob, legitJob),
		dynClient:  dynamicfake.NewSimpleDynamicClientWithCustomListKinds(scheme, listKinds, evictedPrebuiltWL),
		storageURI: "gs://test-bkt/hibernaut",
		log:        logr.Discard(),
	}
	desiredMap, _, cErr := ctrl.collectDesiredMigrations(context.Background())
	if cErr != nil {
		t.Fatalf("collectDesiredMigrations: %v", cErr)
	}
	if desiredMap["tester-alice/spoof-ann-job"].KueueEvicted {
		t.Fatal("lookupEviction honored spoofed annotations[kueue.x-k8s.io/prebuilt-workload-name]; expected false")
	}
	if !desiredMap["tester-alice/legit-lbl-job"].KueueEvicted {
		t.Fatal("lookupEviction did not match legitimate labels[kueue.x-k8s.io/prebuilt-workload-name]; expected true")
	}
}

func TestMatchesKueueWorkloadKindPodPrebuiltGuard(t *testing.T) {
	// 1. Standalone Pod (KindPod) must NEVER match a prebuilt Kueue Workload even when ownerReferences is empty and job-uid matches or is empty!
	wlJobUIDMatchNoOwner := &unstructured.Unstructured{
		Object: map[string]interface{}{
			"apiVersion": "kueue.x-k8s.io/v1beta2",
			"kind":       "Workload",
			"metadata": map[string]interface{}{
				"name":      "prebuilt-wl",
				"namespace": "default",
				"labels": map[string]interface{}{
					"kueue.x-k8s.io/job-uid": "uid-pod-1",
				},
			},
		},
	}
	dmPod := desiredMigration{
		WorkloadKind: workload.KindPod,
		WorkloadName: "standalone-pod",
		OwnerUID:     "uid-pod-1",
		Labels: map[string]string{
			workload.LabelKueuePrebuiltWorkload: "prebuilt-wl",
		},
	}
	if matchesKueueWorkload(wlJobUIDMatchNoOwner, dmPod) {
		t.Fatal("expected matchesKueueWorkload to return false for KindPod even when ownerReferences is empty")
	}

	// 2. MultiKueue mirrored worker Kueue Workload (empty ownerReferences and empty job-uid) matches a Job carrying prebuilt-workload-name label, while KindPod still returns false.
	wlMirroredMultiKueue := &unstructured.Unstructured{
		Object: map[string]interface{}{
			"apiVersion": "kueue.x-k8s.io/v1beta2",
			"kind":       "Workload",
			"metadata": map[string]interface{}{
				"name":      "prebuilt-wl",
				"namespace": "default",
			},
		},
	}
	if matchesKueueWorkload(wlMirroredMultiKueue, dmPod) {
		t.Fatal("expected matchesKueueWorkload to return false for KindPod on ownerless prebuilt Workload")
	}
	dmJob := desiredMigration{
		WorkloadKind: workload.KindJob,
		WorkloadName: "batch-job",
		OwnerUID:     "uid-batch-job",
		Labels: map[string]string{
			workload.LabelKueuePrebuiltWorkload: "prebuilt-wl",
		},
	}
	if !matchesKueueWorkload(wlMirroredMultiKueue, dmJob) {
		t.Fatal("expected matchesKueueWorkload to accept MultiKueue worker prebuilt Workload for KindJob")
	}

	// 3. Conflicting OwnerReference on prebuilt Kueue Workload is still rejected.
	wlConflictingOwner := wlMirroredMultiKueue.DeepCopy()
	wlConflictingOwner.SetOwnerReferences([]metav1.OwnerReference{{
		APIVersion: "batch/v1", Kind: "Job", Name: "other-job", UID: "uid-other-job", Controller: ptr.To(true),
	}})
	if matchesKueueWorkload(wlConflictingOwner, dmJob) {
		t.Fatal("expected matchesKueueWorkload to reject prebuilt Workload owned by another Job")
	}
}

var _ = strconv.Itoa
