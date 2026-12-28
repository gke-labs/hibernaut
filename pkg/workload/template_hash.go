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

package workload

import (
	"bytes"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"strings"

	corev1 "k8s.io/api/core/v1"
)

const (
	// TemplateHashV2Domain is the domain-separation prefix for portable Deployment template hashes.
	TemplateHashV2Domain = "hibernaut/template-hash/v2\n"
	// TemplateHashV2Prefix prefixes every portable Deployment template hash.
	TemplateHashV2Prefix = "th2-"
	templateHashV2HexLen = 40
)

// ComputeTemplateHashV2 returns the portable Deployment template digest
// "th2-" + sha256("hibernaut/template-hash/v2\n" + canonicalJSON(tpl minus pod-template-hash))[:40].
// Callers must pass an unslimmed ReplicaSet spec.template so hashes match across clusters
// and Kubernetes minor versions regardless of native pod-template-hash drift.
func ComputeTemplateHashV2(tpl *corev1.PodTemplateSpec) (string, error) {
	if tpl == nil {
		return "", fmt.Errorf("nil PodTemplateSpec")
	}
	cp := tpl.DeepCopy()
	if cp.Labels != nil {
		delete(cp.Labels, LabelPodTemplateHash)
		if len(cp.Labels) == 0 {
			cp.Labels = nil
		}
	}
	raw, err := json.Marshal(cp)
	if err != nil {
		return "", fmt.Errorf("marshal PodTemplateSpec: %w", err)
	}
	dec := json.NewDecoder(bytes.NewReader(raw))
	dec.UseNumber()
	var generic any
	if err := dec.Decode(&generic); err != nil {
		return "", fmt.Errorf("decode PodTemplateSpec for canonical JSON: %w", err)
	}
	var buf bytes.Buffer
	enc := json.NewEncoder(&buf)
	enc.SetEscapeHTML(false)
	if err := enc.Encode(generic); err != nil {
		return "", fmt.Errorf("encode canonical PodTemplateSpec JSON: %w", err)
	}
	canon := bytes.TrimSuffix(buf.Bytes(), []byte("\n"))
	h := sha256.New()
	_, _ = h.Write([]byte(TemplateHashV2Domain))
	_, _ = h.Write(canon)
	return TemplateHashV2Prefix + hex.EncodeToString(h.Sum(nil))[:templateHashV2HexLen], nil
}

// IsValidTemplateHashV2 reports whether s is a well-formed "th2-" + 40 lowercase hex digest.
func IsValidTemplateHashV2(s string) bool {
	if len(s) != len(TemplateHashV2Prefix)+templateHashV2HexLen || !strings.HasPrefix(s, TemplateHashV2Prefix) {
		return false
	}
	for i := len(TemplateHashV2Prefix); i < len(s); i++ {
		ch := s[i]
		if !((ch >= '0' && ch <= '9') || (ch >= 'a' && ch <= 'f')) {
			return false
		}
	}
	return true
}
