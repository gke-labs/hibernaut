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

package gang

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"maps"
	"strings"

	appsv1 "k8s.io/api/apps/v1"
	batchv1 "k8s.io/api/batch/v1"
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/types"

	"github.com/gke-labs/hibernaut/pkg/workload"
)

// RayGroupSlot describes one RayCluster head or worker group's contiguous slot range and template.
type RayGroupSlot struct {
	Name            string
	Offset          int
	Replicas        int
	IsHead          bool
	TemplateLabels  map[string]string
	TemplateAnns    map[string]string
	TemplatePodSpec corev1.PodSpec
	RayStartParams  map[string]string
}

// Spec describes the resolved gang membership of a single Pod.
type Spec struct {
	ID                     types.UID
	RootUID                types.UID
	ChildRootName          string
	ChildRootUID           types.UID
	GroupIndex             *int
	WKey                   string
	ExplicitWKey           bool
	Namespace              string
	RootKind               string
	RootName               string
	RootAnnotations        map[string]string
	TemplateAnnotations    map[string]string
	RootLabels             map[string]string
	TemplateLabels         map[string]string
	Size                   int
	Index                  int
	SpecFingerprint        string
	Hostnames              func(i int) []string
	MemberIdentity         func(i int) (hibernautName, replicaKey string)
	MemberTemplateMetadata func(i int) (labels, annotations map[string]string)
	Stage                  func(i int) int
	SurvivorHold           bool
	// AllowSilentGPU lets GPU members pass hold alignment with zero intercepted NCCL calls once
	// the agent verifies every CUDA process maps the trusted gate library with GateFlagCmdUnmapped == 0
	// and no runtime_env LD_PRELOAD override. At most one NCCL collective group is supported per gang.
	AllowSilentGPU  bool
	DeferredResume  bool
	Elastic         bool
	HeadServiceName string
	HeadTemplatePod *corev1.Pod
	// MemberTemplates lists representative Pod templates for every member role in the gang
	// so admission validates gang-wide invariants (such as runtimeClassName) across all members.
	MemberTemplates []*corev1.Pod
	RayGroups       []RayGroupSlot
	SlotGroup       string
	SlotOffset      int
	SlotCount       int
	SlotHint        int
	GhostLimitBytes int64
	Env             []corev1.EnvVar
	Warnings        []string
}

// IsRay reports whether s describes a KubeRay RayCluster or RayJob gang.
func (s *Spec) IsRay() bool {
	return s != nil && (s.RootKind == workload.KindRayCluster || s.RootKind == workload.KindRayJob)
}

// HasExplicitWKey reports whether s uses an explicit user-supplied workload-key
// rather than the resolver's default root-derived WKey.
func (s *Spec) HasExplicitWKey() bool {
	if s == nil {
		return false
	}
	if s.ExplicitWKey {
		return true
	}
	if strings.TrimSpace(s.TemplateAnnotations[workload.AnnotationWorkloadKey]) != "" ||
		strings.TrimSpace(s.RootAnnotations[workload.AnnotationWorkloadKey]) != "" {
		return true
	}
	for _, grp := range s.RayGroups {
		if strings.TrimSpace(grp.TemplateAnns[workload.AnnotationWorkloadKey]) != "" {
			return true
		}
	}
	return false
}

// EffectiveRootUID returns the underlying Kubernetes root workload UID, defaulting to ID.
func (s *Spec) EffectiveRootUID() types.UID {
	if s == nil {
		return ""
	}
	if s.RootUID != "" {
		return s.RootUID
	}
	return s.ID
}

// RootAPIVersion returns the Kubernetes apiVersion for a supported gang RootKind.
func RootAPIVersion(kind string) string {
	switch kind {
	case workload.KindJobSet:
		return "jobset.x-k8s.io/v1alpha2"
	case workload.KindTrainJob:
		return "trainer.kubeflow.org/v1alpha1"
	case workload.KindPyTorchJob:
		return "kubeflow.org/v1"
	case workload.KindLWS:
		return "leaderworkerset.x-k8s.io/v1"
	case workload.KindRayCluster, workload.KindRayJob:
		return "ray.io/v1"
	default:
		return "batch/v1"
	}
}

// Decline explains why a Resolver did not enroll a matched Pod as a gang member.
type Decline struct {
	Reason    string
	Message   string
	NonMember bool
}

// RootState captures the lifecycle status of a gang's root workload object.
// Completed reports terminal success only; Failed reports terminal failure.
type RootState struct {
	Exists    bool
	Suspended bool
	Evicted   bool
	Deleted   bool
	Completed bool
	Failed    bool
}

// Reader supplies read-only access to root workload objects for Resolvers.
// When wantUID is non-empty and a cached entry holds a different UID, implementations
// backed by an informer cache perform one live GET before returning so same-name
// recreates under cache lag are not misclassified as owner mismatches.
type Reader interface {
	GetPod(ctx context.Context, namespace, name string, wantUID types.UID) (*corev1.Pod, error)
	GetJob(ctx context.Context, namespace, name string, wantUID types.UID) (*batchv1.Job, error)
	GetStatefulSet(ctx context.Context, namespace, name string, wantUID types.UID) (*appsv1.StatefulSet, error)
	GetJobSet(ctx context.Context, namespace, name string, wantUID types.UID) (*unstructured.Unstructured, error)
	GetPyTorchJob(ctx context.Context, namespace, name string, wantUID types.UID) (*unstructured.Unstructured, error)
	GetTrainJob(ctx context.Context, namespace, name string, wantUID types.UID) (*unstructured.Unstructured, error)
	GetLWS(ctx context.Context, namespace, name string, wantUID types.UID) (*unstructured.Unstructured, error)
	GetRayCluster(ctx context.Context, namespace, name string, wantUID types.UID) (*unstructured.Unstructured, error)
	GetRayJob(ctx context.Context, namespace, name string, wantUID types.UID) (*unstructured.Unstructured, error)
}

// Resolver maps Pods of one Kubernetes workload kind onto gang membership metadata.
// Returning (nil, nil, nil) from Resolve signals Registry.Resolve to fall through to the
// next matching Resolver (for example a standalone JobSet inspected by TrainJobResolver).
type Resolver interface {
	Kind() string
	Match(pod *corev1.Pod) bool
	Resolve(ctx context.Context, r Reader, pod *corev1.Pod) (*Spec, *Decline, error)
	RootState(ctx context.Context, r Reader, s *Spec) (RootState, error)
}

// Registry dispatches Pod resolution across registered workload resolvers in order.
type Registry struct {
	resolvers []Resolver
}

// NewDefaultRegistry returns a Registry containing the resolvers enabled in this release,
// ordered specific-before-generic so TrainJob precedes JobSet and JobSet precedes IndexedJob.
func NewDefaultRegistry() *Registry {
	return &Registry{
		resolvers: []Resolver{
			TrainJobResolver{},
			JobSetResolver{},
			PyTorchJobResolver{},
			LWSResolver{},
			IndexedJobResolver{},
		},
	}
}

// NewDefaultRegistryWithRay returns NewDefaultRegistry with KubeRay RayCluster and RayJob
// resolvers prepended for double opt-in multiNode.ray.enabled clusters.
func NewDefaultRegistryWithRay() *Registry {
	reg := NewDefaultRegistry()
	reg.resolvers = append([]Resolver{RayClusterResolver{}, RayJobResolver{}}, reg.resolvers...)
	return reg
}

// NewRegistry returns a Registry with the supplied resolvers.
func NewRegistry(resolvers ...Resolver) *Registry {
	return &Registry{resolvers: append([]Resolver(nil), resolvers...)}
}

// Match returns the first Resolver matching pod, or nil.
func (reg *Registry) Match(pod *corev1.Pod) Resolver {
	if reg == nil || pod == nil {
		return nil
	}
	for _, r := range reg.resolvers {
		if r.Match(pod) {
			return r
		}
	}
	return nil
}

// Resolve runs matching Resolvers in registration order, advancing past any Resolver that
// returns (nil, nil, nil) to indicate the live owner chain belongs to a different kind.
func (reg *Registry) Resolve(ctx context.Context, r Reader, pod *corev1.Pod) (*Spec, *Decline, error) {
	if reg == nil || pod == nil {
		return nil, nil, nil
	}
	for _, res := range reg.resolvers {
		if !res.Match(pod) {
			continue
		}
		spec, decline, err := res.Resolve(ctx, r, pod)
		if spec != nil || decline != nil || err != nil {
			return spec, decline, err
		}
	}
	return nil, nil, nil
}

// ByKind looks up a registered Resolver by RootKind.
func (reg *Registry) ByKind(kind string) Resolver {
	if reg == nil {
		return nil
	}
	for _, r := range reg.resolvers {
		if r.Kind() == kind {
			return r
		}
	}
	return nil
}

// MaxExplicitWKeyBytes bounds the resolved length of an explicit gang workload key
// so it cannot blow past Pod annotation metadata budgets or shard reservation entries.
const MaxExplicitWKeyBytes = 512

func resolveGangWKey(ns, defaultWKey string, annMaps ...map[string]string) (string, error) {
	ns = strings.TrimSpace(ns)
	for _, m := range annMaps {
		explicit := strings.TrimSpace(m[workload.AnnotationWorkloadKey])
		if explicit == "" {
			continue
		}
		if len(explicit) > MaxExplicitWKeyBytes {
			return "", fmt.Errorf("invalid %s: length %d exceeds %d-byte limit", workload.AnnotationWorkloadKey, len(explicit), MaxExplicitWKeyBytes)
		}
		if ns == "" {
			return "", fmt.Errorf("invalid %s %q: workload namespace is empty", workload.AnnotationWorkloadKey, explicit)
		}
		if strings.Contains(explicit, "..") || strings.Contains(explicit, "\\") {
			return "", fmt.Errorf("invalid %s %q: must not contain '..' or '\\'", workload.AnnotationWorkloadKey, explicit)
		}
		var resolved string
		if strings.Contains(explicit, "/") {
			nsPrefix, rest, _ := strings.Cut(explicit, "/")
			rest = strings.TrimSpace(rest)
			if nsPrefix != ns || rest == "" || strings.HasPrefix(rest, "/") || strings.HasSuffix(rest, "/") || strings.Contains(rest, "//") {
				return "", fmt.Errorf("invalid %s %q: must stay within namespace %q with non-empty segments", workload.AnnotationWorkloadKey, explicit, ns)
			}
			for _, seg := range strings.Split(rest, "/") {
				if strings.TrimSpace(seg) == "" {
					return "", fmt.Errorf("invalid %s %q: must not contain empty path segments", workload.AnnotationWorkloadKey, explicit)
				}
			}
			resolved = ns + "/" + rest
		} else {
			resolved = ns + "/" + explicit
		}
		if len(resolved) > MaxExplicitWKeyBytes {
			return "", fmt.Errorf("invalid %s: resolved length %d exceeds %d-byte limit", workload.AnnotationWorkloadKey, len(resolved), MaxExplicitWKeyBytes)
		}
		return resolved, nil
	}
	return defaultWKey, nil
}

func isMultiNodeExplicitlyDisabled(annMaps ...map[string]string) bool {
	for _, m := range annMaps {
		if m != nil && strings.EqualFold(strings.TrimSpace(m[AnnMultiNode]), "false") {
			return true
		}
	}
	return false
}

func findControllerOwnerRef(u *unstructured.Unstructured, kind, apiGroupPrefix string) (metav1.OwnerReference, bool) {
	if u == nil {
		return metav1.OwnerReference{}, false
	}
	return findControllerOwnerRefFromMeta(u.GetOwnerReferences(), kind, apiGroupPrefix)
}

func findControllerOwnerRefFromMeta(refs []metav1.OwnerReference, kind, apiGroupPrefix string) (metav1.OwnerReference, bool) {
	for _, ref := range refs {
		if ref.Controller != nil && *ref.Controller && ref.Kind == kind {
			if apiGroupPrefix == "" || strings.HasPrefix(ref.APIVersion, apiGroupPrefix) {
				return ref, true
			}
		}
	}
	return metav1.OwnerReference{}, false
}

func hasUnstructuredConditionTrue(u *unstructured.Unstructured, condType string) bool {
	if u == nil {
		return false
	}
	conds, _, _ := unstructured.NestedSlice(u.Object, "status", "conditions")
	for _, raw := range conds {
		cm, ok := raw.(map[string]interface{})
		if !ok {
			continue
		}
		if strings.EqualFold(strings.TrimSpace(stringField(cm, "type")), condType) &&
			strings.EqualFold(strings.TrimSpace(stringField(cm, "status")), "True") {
			return true
		}
	}
	return false
}

func stringField(m map[string]interface{}, key string) string {
	v, _ := m[key].(string)
	return v
}

func mergeAnnotations(base, override map[string]string) map[string]string {
	if len(base) == 0 && len(override) == 0 {
		return nil
	}
	out := make(map[string]string, len(base)+len(override))
	maps.Copy(out, base)
	maps.Copy(out, override)
	return out
}

type templateFingerprintEntry struct {
	label   string
	rawSpec map[string]interface{}
}

func memberTemplatePodFromUnstructured(ns, name string, labels, anns map[string]string, rawSpec map[string]interface{}) *corev1.Pod {
	var ps corev1.PodSpec
	if len(rawSpec) > 0 {
		if err := runtime.DefaultUnstructuredConverter.FromUnstructured(rawSpec, &ps); err != nil {
			if raw, jErr := json.Marshal(rawSpec); jErr == nil {
				_ = json.Unmarshal(raw, &ps)
			}
			if ps.RuntimeClassName == nil {
				if rc, ok := rawSpec["runtimeClassName"].(string); ok {
					ps.RuntimeClassName = &rc
				}
			}
		}
	}
	return &corev1.Pod{
		ObjectMeta: metav1.ObjectMeta{
			Namespace:   ns,
			Name:        name,
			Labels:      labels,
			Annotations: anns,
		},
		Spec: ps,
	}
}

func computeUnstructuredTemplatesFingerprint(rootKind, podSpecKind string, entries []templateFingerprintEntry) string {
	h := sha256.New()
	_, _ = fmt.Fprintf(h, "kind=%s\n", rootKind)
	for _, e := range entries {
		var fp string
		if len(e.rawSpec) > 0 {
			var ps corev1.PodSpec
			if err := runtime.DefaultUnstructuredConverter.FromUnstructured(e.rawSpec, &ps); err == nil {
				fp = workload.ComputePodSpecFingerprint(podSpecKind, &ps)
			} else if raw, jErr := json.Marshal(e.rawSpec); jErr == nil {
				sum := sha256.Sum256(raw)
				fp = hex.EncodeToString(sum[:])
			}
		}
		_, _ = fmt.Fprintf(h, "%s=%s\n", e.label, fp)
	}
	return hex.EncodeToString(h.Sum(nil))
}
