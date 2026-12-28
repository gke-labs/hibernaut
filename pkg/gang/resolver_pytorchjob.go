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

package gang

import (
	"context"
	"fmt"
	"slices"
	"strconv"
	"strings"

	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"

	"github.com/gke-labs/hibernaut/pkg/workload"
)

const pyTorchAPIGroupPrefix = "kubeflow.org/"

// PyTorchJobResolver enrolls Kubeflow Training Operator v1 (kubeflow.org/v1) PyTorchJobs.
type PyTorchJobResolver struct{}

// Kind returns the workload kind handled by PyTorchJobResolver.
func (PyTorchJobResolver) Kind() string { return workload.KindPyTorchJob }

// Match reports whether pod carries PyTorchJob labels or a controller OwnerReference to a PyTorchJob.
func (PyTorchJobResolver) Match(pod *corev1.Pod) bool {
	if pod == nil {
		return false
	}
	if pod.Labels != nil {
		if strings.TrimSpace(pod.Labels[workload.LabelPyTorchJobName]) != "" ||
			strings.TrimSpace(pod.Labels[workload.LabelLegacyKubeflowJob]) != "" {
			return true
		}
	}
	owner := metav1.GetControllerOfNoCopy(pod)
	return owner != nil && owner.Kind == workload.KindPyTorchJob && strings.HasPrefix(owner.APIVersion, pyTorchAPIGroupPrefix)
}

type parsedPTJReplica struct {
	replicas   int
	podLabels  map[string]string
	podAnns    map[string]string
	podSpecRaw map[string]interface{}
	optedIn    bool
	indep      bool
	present    bool
}

func parsePyTorchReplicaSpec(raw map[string]interface{}, rootOptIn, rootIndep bool) parsedPTJReplica {
	rep64, hasRep, _ := unstructured.NestedInt64(raw, "replicas")
	replicas := int(rep64)
	if !hasRep {
		replicas = 1
	}
	podLabels, _, _ := unstructured.NestedStringMap(raw, "template", "metadata", "labels")
	podAnns, _, _ := unstructured.NestedStringMap(raw, "template", "metadata", "annotations")
	podSpecRaw, _, _ := unstructured.NestedMap(raw, "template", "spec")
	explicitOff := isMultiNodeExplicitlyDisabled(podAnns)
	return parsedPTJReplica{
		replicas:   replicas,
		podLabels:  podLabels,
		podAnns:    podAnns,
		podSpecRaw: podSpecRaw,
		optedIn:    !explicitOff && (rootOptIn || IsMultiNodeOptedIn(podAnns)),
		indep:      rootIndep || HasIndependentTasks(podAnns),
		present:    true,
	}
}

// IsMultiNodeOptedInPyTorchJob reports whether ptj validly requests multi-node gang enrollment.
func IsMultiNodeOptedInPyTorchJob(ptj *unstructured.Unstructured) bool {
	if ptj == nil {
		return false
	}
	if rawEP, found, _ := unstructured.NestedFieldNoCopy(ptj.Object, "spec", "elasticPolicy"); found && rawEP != nil {
		return false
	}
	repSpecs, _, _ := unstructured.NestedMap(ptj.Object, "spec", "pytorchReplicaSpecs")
	rootOptIn := IsMultiNodeOptedIn(ptj.GetAnnotations())
	rootIndep := HasIndependentTasks(ptj.GetAnnotations())
	var master, worker parsedPTJReplica
	for rType, raw := range repSpecs {
		specMap, ok := raw.(map[string]interface{})
		if !ok {
			return false
		}
		p := parsePyTorchReplicaSpec(specMap, rootOptIn, rootIndep)
		switch strings.ToLower(strings.TrimSpace(rType)) {
		case "master":
			master = p
		case "worker":
			worker = p
		default:
			if p.replicas > 0 {
				return false
			}
		}
	}
	if master.replicas < 0 || master.replicas > 1 || worker.replicas < 0 {
		return false
	}
	activeMaster := master.present && master.replicas > 0
	activeWorker := worker.present && worker.replicas > 0
	if (!activeMaster || !master.optedIn) && (!activeWorker || !worker.optedIn) {
		return false
	}
	if (activeMaster && (!master.optedIn || master.indep)) || (activeWorker && (!worker.optedIn || worker.indep)) {
		return false
	}
	if worker.replicas > MaxGangSize-master.replicas {
		return false
	}
	return master.replicas+worker.replicas >= 2
}

// Resolve inspects pod's owning PyTorchJob and returns its gang Spec or a Decline.
func (PyTorchJobResolver) Resolve(ctx context.Context, r Reader, pod *corev1.Pod) (*Spec, *Decline, error) {
	if pod == nil || r == nil {
		return nil, &Decline{Reason: ReasonOptInDeclined, Message: "missing pod or reader", NonMember: true}, nil
	}
	owner := metav1.GetControllerOfNoCopy(pod)
	if owner == nil || owner.Kind != workload.KindPyTorchJob || !strings.HasPrefix(owner.APIVersion, pyTorchAPIGroupPrefix) {
		return nil, &Decline{Reason: ReasonOptInDeclined, Message: "pod is not owned by a PyTorchJob", NonMember: true}, nil
	}
	if pod.Labels != nil {
		labelName := strings.TrimSpace(pod.Labels[workload.LabelPyTorchJobName])
		if labelName == "" {
			labelName = strings.TrimSpace(pod.Labels[workload.LabelLegacyKubeflowJob])
		}
		if labelName != "" && labelName != owner.Name {
			return nil, &Decline{Reason: ReasonOptInDeclined, Message: "pod PyTorchJob label disagrees with controller owner", NonMember: true}, nil
		}
	}
	ns := strings.TrimSpace(pod.Namespace)
	ptj, err := r.GetPyTorchJob(ctx, ns, owner.Name, owner.UID)
	if err != nil {
		return nil, nil, fmt.Errorf("get owning PyTorchJob %s/%s: %w", ns, owner.Name, err)
	}
	if ptj == nil || (owner.UID != "" && ptj.GetUID() != "" && ptj.GetUID() != owner.UID) {
		return nil, &Decline{Reason: ReasonOptInDeclined, Message: "owning PyTorchJob UID mismatch", NonMember: true}, nil
	}

	repSpecs, _, _ := unstructured.NestedMap(ptj.Object, "spec", "pytorchReplicaSpecs")
	rTypes := make([]string, 0, len(repSpecs))
	for rt := range repSpecs {
		rTypes = append(rTypes, rt)
	}
	slices.Sort(rTypes)

	rootOptIn := IsMultiNodeOptedIn(ptj.GetAnnotations())
	rootIndep := HasIndependentTasks(ptj.GetAnnotations())
	var (
		master, worker parsedPTJReplica
		extraActive    []string
	)
	for _, rt := range rTypes {
		specMap, ok := repSpecs[rt].(map[string]interface{})
		if !ok {
			return nil, &Decline{Reason: ReasonOptInDeclined, Message: fmt.Sprintf("PyTorchJob %s/%s has invalid replicaSpec %q", ns, ptj.GetName(), rt)}, nil
		}
		p := parsePyTorchReplicaSpec(specMap, rootOptIn, rootIndep)
		switch strings.ToLower(strings.TrimSpace(rt)) {
		case "master":
			if master.present {
				return nil, &Decline{Reason: ReasonOptInDeclined, Message: fmt.Sprintf("PyTorchJob %s/%s has duplicate Master replicaSpec", ns, ptj.GetName())}, nil
			}
			master = p
		case "worker":
			if worker.present {
				return nil, &Decline{Reason: ReasonOptInDeclined, Message: fmt.Sprintf("PyTorchJob %s/%s has duplicate Worker replicaSpec", ns, ptj.GetName())}, nil
			}
			worker = p
		default:
			if p.replicas > 0 {
				extraActive = append(extraActive, rt)
			}
		}
	}

	activeMaster := master.present && master.replicas > 0
	activeWorker := worker.present && worker.replicas > 0
	anyOptIn := rootOptIn || (activeMaster && master.optedIn) || (activeWorker && worker.optedIn)
	if !anyOptIn {
		if IsMultiNodeOptedIn(pod.Annotations) {
			return nil, &Decline{
				Reason:  ReasonOptInDeclined,
				Message: fmt.Sprintf("PyTorchJob %s/%s requires %s=true on the workload or replica templates", ns, ptj.GetName(), AnnMultiNode),
			}, nil
		}
		return nil, &Decline{Reason: ReasonOptInDeclined, Message: "multi-node opt-in not set", NonMember: true}, nil
	}
	if rootIndep || (activeMaster && master.indep) || (activeWorker && worker.indep) || HasIndependentTasks(pod.Annotations) {
		return nil, &Decline{
			Reason:  ReasonConfigConflict,
			Message: fmt.Sprintf("PyTorchJob %s/%s sets both %s=true and %s=true; refusing multi-node enrollment", ns, ptj.GetName(), AnnMultiNode, AnnIndependentTasks),
		}, nil
	}

	ptjName := ptj.GetName()
	defaultWKey := ns + "/pytorchjob/" + ptjName
	if rawEP, found, _ := unstructured.NestedFieldNoCopy(ptj.Object, "spec", "elasticPolicy"); found && rawEP != nil {
		return &Spec{
			ID:        ptj.GetUID(),
			RootUID:   ptj.GetUID(),
			WKey:      defaultWKey,
			Namespace: ns,
			RootKind:  workload.KindPyTorchJob,
			RootName:  ptjName,
			Elastic:   true,
		}, &Decline{
			Reason:  ReasonOptInDeclined,
			Message: fmt.Sprintf("PyTorchJob %s/%s configures spec.elasticPolicy; elastic training is not supported for multi-node gang checkpointing", ns, ptjName),
		}, nil
	}
	if len(extraActive) > 0 {
		return nil, &Decline{
			Reason:  ReasonOptInDeclined,
			Message: fmt.Sprintf("PyTorchJob %s/%s defines unsupported active replicaSpecs %v for multi-node gang mode", ns, ptjName, extraActive),
		}, nil
	}
	if (activeMaster && !master.optedIn) || (activeWorker && !worker.optedIn) {
		return nil, &Decline{
			Reason:  ReasonOptInDeclined,
			Message: fmt.Sprintf("PyTorchJob %s/%s mixes opted-in and non-opted-in Master/Worker replicaSpecs", ns, ptjName),
		}, nil
	}
	if master.replicas < 0 || master.replicas > 1 {
		return nil, &Decline{
			Reason:  ReasonOptInDeclined,
			Message: fmt.Sprintf("PyTorchJob %s/%s requires 0 or 1 Master replica (got %d)", ns, ptjName, master.replicas),
		}, nil
	}
	if worker.replicas < 0 {
		return nil, &Decline{
			Reason:  ReasonOptInDeclined,
			Message: fmt.Sprintf("PyTorchJob %s/%s requires non-negative Worker replicas (got %d)", ns, ptjName, worker.replicas),
		}, nil
	}
	masterCount := 0
	if activeMaster {
		masterCount = master.replicas
	}
	workerCount := 0
	if activeWorker {
		workerCount = worker.replicas
	}
	size := masterCount + workerCount
	if size < 2 {
		return nil, &Decline{
			Reason:  ReasonOptInDeclined,
			Message: fmt.Sprintf("PyTorchJob %s/%s requires at least 2 total replicas for multi-node (got master=%d, worker=%d)", ns, ptjName, masterCount, workerCount),
		}, nil
	}

	rType := strings.ToLower(strings.TrimSpace(pod.Labels[workload.LabelPyTorchReplicaType]))
	if rType == "" {
		return nil, &Decline{Reason: ReasonOptInDeclined, Message: fmt.Sprintf("PyTorchJob %s/%s Pod is missing %s label", ns, ptjName, workload.LabelPyTorchReplicaType)}, nil
	}
	rIdxRaw := strings.TrimSpace(pod.Labels[workload.LabelPyTorchReplicaIndex])
	rIdx := 0
	if rIdxRaw != "" {
		parsedIdx, cErr := strconv.Atoi(rIdxRaw)
		if cErr != nil {
			return nil, &Decline{Reason: ReasonOptInDeclined, Message: fmt.Sprintf("PyTorchJob %s/%s Pod has invalid %s=%q", ns, ptjName, workload.LabelPyTorchReplicaIndex, rIdxRaw)}, nil
		}
		rIdx = parsedIdx
	}

	var (
		memberIdx int
		tplAnns   map[string]string
		tplLabels map[string]string
	)
	switch rType {
	case "master":
		if masterCount == 0 || rIdx != 0 {
			return nil, &Decline{Reason: ReasonOptInDeclined, Message: fmt.Sprintf("PyTorchJob %s/%s Pod master index %d out of range (master=%d)", ns, ptjName, rIdx, masterCount)}, nil
		}
		memberIdx = 0
		tplAnns = master.podAnns
		tplLabels = master.podLabels
	case "worker":
		if rIdx < 0 || rIdx >= workerCount {
			return nil, &Decline{Reason: ReasonOptInDeclined, Message: fmt.Sprintf("PyTorchJob %s/%s Pod worker index %d out of range (worker=%d)", ns, ptjName, rIdx, workerCount)}, nil
		}
		memberIdx = masterCount + rIdx
		tplAnns = worker.podAnns
		tplLabels = worker.podLabels
	default:
		return nil, &Decline{Reason: ReasonOptInDeclined, Message: fmt.Sprintf("PyTorchJob %s/%s Pod has unsupported replicaType %q", ns, ptjName, rType)}, nil
	}

	var (
		fpEntries       []templateFingerprintEntry
		memberTemplates []*corev1.Pod
	)
	if masterCount > 0 {
		fpEntries = append(fpEntries, templateFingerprintEntry{
			label:   fmt.Sprintf("master:%d", masterCount),
			rawSpec: master.podSpecRaw,
		})
		memberTemplates = append(memberTemplates, memberTemplatePodFromUnstructured(ns, "master", master.podLabels, master.podAnns, master.podSpecRaw))
	}
	if workerCount > 0 {
		fpEntries = append(fpEntries, templateFingerprintEntry{
			label:   fmt.Sprintf("worker:%d", workerCount),
			rawSpec: worker.podSpecRaw,
		})
		memberTemplates = append(memberTemplates, memberTemplatePodFromUnstructured(ns, "worker", worker.podLabels, worker.podAnns, worker.podSpecRaw))
	}

	slotReplica := func(i int) (string, int) {
		if masterCount > 0 && i == 0 {
			return "master", 0
		}
		return "worker", i - masterCount
	}
	wkey, wErr := resolveGangWKey(ns, defaultWKey, tplAnns, ptj.GetAnnotations())
	if wErr != nil {
		return nil, &Decline{Reason: ReasonConfigConflict, Message: wErr.Error()}, nil
	}
	return &Spec{
		ID:                  ptj.GetUID(),
		RootUID:             ptj.GetUID(),
		WKey:                wkey,
		Namespace:           ns,
		RootKind:            workload.KindPyTorchJob,
		RootName:            ptjName,
		RootAnnotations:     ptj.GetAnnotations(),
		TemplateAnnotations: tplAnns,
		RootLabels:          ptj.GetLabels(),
		TemplateLabels:      tplLabels,
		Size:                size,
		Index:               memberIdx,
		SpecFingerprint:     computeUnstructuredTemplatesFingerprint(workload.KindPyTorchJob, workload.KindPyTorchJob, fpEntries),
		Hostnames: func(i int) []string {
			if i < 0 || i >= size {
				return nil
			}
			rt, idx := slotReplica(i)
			short := fmt.Sprintf("%s-%s-%d", ptjName, rt, idx)
			return PodServiceHostnames(short, ns, DefaultClusterDomain)
		},
		MemberIdentity: func(i int) (string, string) {
			if i < 0 || i >= size {
				return "", ""
			}
			rt, idx := slotReplica(i)
			smName := workload.ReplicaMigrationName(workload.KindPyTorchJob, ptjName, rt, idx, 0)
			return smName, fmt.Sprintf("%s-%d", rt, idx)
		},
		MemberTemplateMetadata: func(i int) (map[string]string, map[string]string) {
			if i < 0 || i >= size {
				return nil, nil
			}
			rt, _ := slotReplica(i)
			if rt == "master" {
				return master.podLabels, master.podAnns
			}
			return worker.podLabels, worker.podAnns
		},
		Stage:           func(int) int { return 0 },
		SurvivorHold:    true,
		Elastic:         false,
		MemberTemplates: memberTemplates,
	}, nil, nil
}

// RootState reads suspension, deletion, and completion state for the PyTorchJob.
func (PyTorchJobResolver) RootState(ctx context.Context, r Reader, s *Spec) (RootState, error) {
	if r == nil || s == nil {
		return RootState{}, nil
	}
	wantUID := s.EffectiveRootUID()
	ptj, err := r.GetPyTorchJob(ctx, s.Namespace, s.RootName, wantUID)
	if err != nil {
		if apierrors.IsNotFound(err) {
			return RootState{Exists: false, Deleted: true}, nil
		}
		return RootState{}, err
	}
	if ptj == nil || (wantUID != "" && ptj.GetUID() != "" && ptj.GetUID() != wantUID) {
		return RootState{Exists: false, Deleted: true}, nil
	}
	suspended, _, _ := unstructured.NestedBool(ptj.Object, "spec", "runPolicy", "suspend")
	if hasUnstructuredConditionTrue(ptj, "Suspended") {
		suspended = true
	}
	completed := hasUnstructuredConditionTrue(ptj, "Succeeded")
	failed := hasUnstructuredConditionTrue(ptj, "Failed")
	return RootState{
		Exists:    true,
		Suspended: suspended,
		Deleted:   ptj.GetDeletionTimestamp() != nil,
		Completed: completed,
		Failed:    failed,
	}, nil
}
