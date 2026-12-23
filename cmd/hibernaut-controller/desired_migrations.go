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
	"cmp"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"slices"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/go-logr/logr"
	appsv1 "k8s.io/api/apps/v1"
	batchv1 "k8s.io/api/batch/v1"
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/client-go/dynamic"
	"k8s.io/utils/ptr"

	"github.com/gke-labs/hibernaut/pkg/events"
	"github.com/gke-labs/hibernaut/pkg/metrics"
	"github.com/gke-labs/hibernaut/pkg/workload"
)

func (c *Controller) collectDesiredMigrations(ctx context.Context) (map[string]desiredMigration, bool, error) {
	desired := make(map[string]desiredMigration)
	kueueEvictions := c.listKueueEvictions(ctx)
	managedJobSetNames := make(map[string]bool)

	type cachedOwnerEntry struct {
		uid  types.UID
		refs []metav1.OwnerReference
	}
	parentRefsByKey := make(map[string]cachedOwnerEntry)
	recordParentRefs := func(ns, kind, name string, uid types.UID, refs []metav1.OwnerReference) {
		if ns == "" || kind == "" || name == "" || len(refs) == 0 {
			return
		}
		parentRefsByKey[fmt.Sprintf("%s/%s/%s", ns, kind, name)] = cachedOwnerEntry{uid: uid, refs: refs}
	}
	resolveParentRefs := func(ns, kind, name string, wantUID types.UID) []metav1.OwnerReference {
		if entry, ok := parentRefsByKey[fmt.Sprintf("%s/%s/%s", ns, kind, name)]; ok && (wantUID == "" || entry.uid == wantUID) {
			return entry.refs
		}
		return c.ownerRefsForCachedParent(ns, kind, name, wantUID)
	}

	lookupEviction := func(ns, kind, name string, uid types.UID, ownerRefs []metav1.OwnerReference, labels, _ map[string]string) kueueEvictionInfo {
		if info, ok := kueueEvictions[fmt.Sprintf("%s/%s/%s", ns, kind, name)]; ok {
			return info
		}
		if uid != "" {
			if info, ok := kueueEvictions[fmt.Sprintf("%s/uid/%s", ns, string(uid))]; ok {
				return info
			}
		}
		prebuilt := strings.TrimSpace(labels[workload.LabelKueuePrebuiltWorkload])
		if prebuilt != "" {
			if info, ok := kueueEvictions[ns+"/workload/"+prebuilt]; ok {
				return info
			}
		}
		return lookupOwnerRefsKueueEviction(kueueEvictions, ns, ownerRefs, resolveParentRefs)
	}

	// 1. Reconcile JobSets (jobset.x-k8s.io/v1alpha2).
	if jsItems, err := c.listOptionalGVRReadOnly(ctx, jobSetGVR); err != nil {
		return nil, false, fmt.Errorf("list JobSets: %w", err)
	} else {
		for _, js := range jsItems {
			if js == nil || js.GetDeletionTimestamp() != nil {
				continue
			}
			ns := js.GetNamespace()
			jsName := js.GetName()
			recordParentRefs(ns, workload.KindJobSet, jsName, js.GetUID(), js.GetOwnerReferences())
			if multi, msg := isMultiPodJobSet(js); multi {
				c.emitMultiNodeWarningOnce(ctx, ns+"/JobSet/"+jsName, msg, events.RefFromUnstructured(js, "jobset.x-k8s.io/v1alpha2", workload.KindJobSet))
				managedJobSetNames[ns+"/"+jsName] = true
				continue
			}
			topEnabled := js.GetLabels()[labelEnabled] == "true"
			suspended, _, _ := unstructured.NestedBool(js.Object, "spec", "suspend")
			termState, _, _ := unstructured.NestedString(js.Object, "status", "terminalState")
			completed := termState == "Completed" || isUnstructuredConditionTrue(js, "Completed")

			repJobs, _, _ := unstructured.NestedSlice(js.Object, "spec", "replicatedJobs")
			matchedAny := false
			for _, rawRJ := range repJobs {
				rj, ok := rawRJ.(map[string]interface{})
				if !ok {
					continue
				}
				repName, _ := rj["name"].(string)
				replicas64, hasRep, _ := unstructured.NestedInt64(rj, "replicas")
				if !hasRep || replicas64 <= 0 {
					replicas64 = 1
				}
				podLabels, _, _ := unstructured.NestedStringMap(rj, "template", "spec", "template", "metadata", "labels")
				podAnns, _, _ := unstructured.NestedStringMap(rj, "template", "spec", "template", "metadata", "annotations")
				if !topEnabled && podLabels[labelEnabled] != "true" {
					continue
				}
				matchedAny = true
				completions64, hasComp, _ := unstructured.NestedInt64(rj, "template", "spec", "completions")
				if !hasComp || completions64 <= 0 {
					completions64 = 1
				}
				if unstructuredPodSpecUsesHostNamespaces(rj, "template", "spec", "template", "spec") {
					hostMsg := fmt.Sprintf("JobSet %s/%s replicatedJob %q uses host namespaces (hostNetwork, hostPID, or hostIPC), which CRIU cannot checkpoint or restore safely; skipping Hibernaut CR creation", ns, jsName, repName)
					c.emitHostNamespaceWorkloadWarningOnce(ctx, ns+"/JobSet/"+jsName+"/"+repName, hostMsg, events.RefFromUnstructured(js, "jobset.x-k8s.io/v1alpha2", workload.KindJobSet))
					for r := 0; r < int(replicas64); r++ {
						for comp := 0; comp < int(completions64); comp++ {
							c.markPreExistingHostNsHibernautBypassed(ctx, ns, workload.ReplicaMigrationName(workload.KindJobSet, jsName, repName, r, comp), hostMsg)
						}
					}
					continue
				}
				mergedLabels := mergeStringMaps(js.GetLabels(), podLabels)
				mergedAnns := mergeStringMaps(js.GetAnnotations(), podAnns)
				jsPodSynth := syntheticPodFromUnstructuredSpec(mergedLabels, map[string]string{
					workload.LabelJobSetName:        jsName,
					workload.LabelReplicatedJobName: repName,
				}, rj, "template", "spec", "template", "spec")
				jsPodSynth.Annotations = mergedAnns
				jsPodSynth.OwnerReferences = js.GetOwnerReferences()
				if evReason, warnMsg := c.detectSlurmOrPrivilegedBypass(&jsPodSynth); evReason != "" {
					c.emitUnsupportedPodSpecWorkloadWarningOnce(ctx, evReason, ns+"/JobSet/"+jsName+"/"+repName, warnMsg, events.RefFromUnstructured(js, "jobset.x-k8s.io/v1alpha2", workload.KindJobSet))
					for r := 0; r < int(replicas64); r++ {
						for comp := 0; comp < int(completions64); comp++ {
							c.markPreExistingHostNsHibernautBypassed(ctx, ns, workload.ReplicaMigrationName(workload.KindJobSet, jsName, repName, r, comp), warnMsg)
						}
					}
					continue
				}
				if rwoWarn := c.detectPodSpecRWOPVCWarning(ctx, workload.KindJobSet, ns, jsName, &jsPodSynth.Spec); rwoWarn != "" {
					c.emitRWOPVCAttachDelayWarningOnce(ctx, ns+"/JobSet/"+jsName+"/"+repName, rwoWarn, events.RefFromUnstructured(js, "jobset.x-k8s.io/v1alpha2", workload.KindJobSet))
				}
				fb := workload.NormalizeFallbackPolicy(mergedAnns[workload.AnnotationFallbackPolicy])
				explicitKey := workload.ExplicitWorkloadKey(mergedLabels, mergedAnns)
				hasExplicitKey := explicitKey != ""
				prebuiltWL := extractPrebuiltWorkloadName(mergedLabels, mergedAnns)
				specFP := workload.ComputePodSpecFingerprint(workload.KindJobSet, &jsPodSynth.Spec)
				evInfo := lookupEviction(ns, workload.KindJobSet, jsName, js.GetUID(), js.GetOwnerReferences(), mergedLabels, mergedAnns)
				tLabels, tAnns := extractTrackingMetadata(mergedLabels, mergedAnns)
				tAnns = c.sanitizeTrackingAnnotations(tAnns)
				var jsTemplatePod *corev1.Pod
				if !workload.PodRequestsGPUs(&jsPodSynth) {
					jsTemplatePod = &jsPodSynth
				}

				for r := 0; r < int(replicas64); r++ {
					for comp := 0; comp < int(completions64); comp++ {
						smName := workload.ReplicaMigrationName(workload.KindJobSet, jsName, repName, r, comp)
						repKey := fmt.Sprintf("%s-%d", repName, r)
						if comp > 0 {
							repKey = fmt.Sprintf("%s-%d", repKey, comp)
						}
						desired[ns+"/"+smName] = desiredMigration{
							Namespace:            ns,
							Name:                 smName,
							LogicalKey:           workload.BuildLogicalKey(ns, smName, repKey, explicitKey),
							WorkloadKind:         workload.KindJobSet,
							WorkloadName:         jsName,
							OwnerAPIVer:          "jobset.x-k8s.io/v1alpha2",
							OwnerUID:             js.GetUID(),
							FallbackPolicy:       fb,
							PrebuiltWorkloadName: prebuiltWL,
							ExplicitWorkloadKey:  hasExplicitKey,
							SpecFingerprint:      specFP,
							CrossCluster:         hasCrossClusterMetadata(tLabels, tAnns),
							Labels:               tLabels,
							Annotations:          tAnns,
							Completed:            completed,
							CompletionMsg:        fmt.Sprintf("JobSet %s (%s/%d) completed successfully", jsName, repName, r),
							Suspended:            suspended,
							KueueEvicted:         evInfo.evicted || (suspended && (tLabels[workload.LabelKueueQueueName] != "" || tLabels[workload.LabelKueuePrebuiltWorkload] != "")),
							EvictionReason:       evInfo.reason,
							TemplatePod:          jsTemplatePod,
						}
					}
				}
			}
			if matchedAny {
				managedJobSetNames[ns+"/"+jsName] = true
			}
		}
	}

	// 2. Reconcile Kubeflow PyTorchJobs (kubeflow.org/v1).
	if ptjItems, err := c.listOptionalGVRReadOnly(ctx, pyTorchJobGVR); err != nil {
		return nil, false, fmt.Errorf("list PyTorchJobs: %w", err)
	} else {
		for _, ptj := range ptjItems {
			if ptj == nil || ptj.GetDeletionTimestamp() != nil {
				continue
			}
			ns := ptj.GetNamespace()
			ptjName := ptj.GetName()
			if multi, msg := isMultiPodPyTorchJob(ptj); multi {
				c.emitMultiNodeWarningOnce(ctx, ns+"/PyTorchJob/"+ptjName, msg, events.RefFromUnstructured(ptj, "kubeflow.org/v1", workload.KindPyTorchJob))
				continue
			}
			topEnabled := ptj.GetLabels()[labelEnabled] == "true"
			suspended, _, _ := unstructured.NestedBool(ptj.Object, "spec", "runPolicy", "suspend")
			completed := isUnstructuredConditionTrue(ptj, "Succeeded")

			repSpecs, _, _ := unstructured.NestedMap(ptj.Object, "spec", "pytorchReplicaSpecs")
			for rType, rawSpec := range repSpecs {
				specMap, ok := rawSpec.(map[string]interface{})
				if !ok {
					continue
				}
				replicas64, hasRep, _ := unstructured.NestedInt64(specMap, "replicas")
				if !hasRep || replicas64 <= 0 {
					replicas64 = 1
				}
				podLabels, _, _ := unstructured.NestedStringMap(specMap, "template", "metadata", "labels")
				podAnns, _, _ := unstructured.NestedStringMap(specMap, "template", "metadata", "annotations")
				if !topEnabled && podLabels[labelEnabled] != "true" {
					continue
				}
				rtLower := strings.ToLower(rType)
				if unstructuredPodSpecUsesHostNamespaces(specMap, "template", "spec") {
					hostMsg := fmt.Sprintf("PyTorchJob %s/%s replica %q uses host namespaces (hostNetwork, hostPID, or hostIPC), which CRIU cannot checkpoint or restore safely; skipping Hibernaut CR creation", ns, ptjName, rType)
					c.emitHostNamespaceWorkloadWarningOnce(ctx, ns+"/PyTorchJob/"+ptjName+"/"+rtLower, hostMsg, events.RefFromUnstructured(ptj, "kubeflow.org/v1", workload.KindPyTorchJob))
					for r := 0; r < int(replicas64); r++ {
						c.markPreExistingHostNsHibernautBypassed(ctx, ns, workload.ReplicaMigrationName(workload.KindPyTorchJob, ptjName, rtLower, r, 0), hostMsg)
					}
					continue
				}
				mergedLabels := mergeStringMaps(ptj.GetLabels(), podLabels)
				mergedAnns := mergeStringMaps(ptj.GetAnnotations(), podAnns)
				ptjPodSynth := syntheticPodFromUnstructuredSpec(mergedLabels, nil, specMap, "template", "spec")
				ptjPodSynth.Annotations = mergedAnns
				ptjPodSynth.OwnerReferences = ptj.GetOwnerReferences()
				if evReason, warnMsg := c.detectSlurmOrPrivilegedBypass(&ptjPodSynth); evReason != "" {
					c.emitUnsupportedPodSpecWorkloadWarningOnce(ctx, evReason, ns+"/PyTorchJob/"+ptjName+"/"+rtLower, warnMsg, events.RefFromUnstructured(ptj, "kubeflow.org/v1", workload.KindPyTorchJob))
					for r := 0; r < int(replicas64); r++ {
						c.markPreExistingHostNsHibernautBypassed(ctx, ns, workload.ReplicaMigrationName(workload.KindPyTorchJob, ptjName, rtLower, r, 0), warnMsg)
					}
					continue
				}
				if rwoWarn := c.detectPodSpecRWOPVCWarning(ctx, workload.KindPyTorchJob, ns, ptjName, &ptjPodSynth.Spec); rwoWarn != "" {
					c.emitRWOPVCAttachDelayWarningOnce(ctx, ns+"/PyTorchJob/"+ptjName+"/"+rtLower, rwoWarn, events.RefFromUnstructured(ptj, "kubeflow.org/v1", workload.KindPyTorchJob))
				}
				fb := workload.NormalizeFallbackPolicy(mergedAnns[workload.AnnotationFallbackPolicy])
				explicitKey := workload.ExplicitWorkloadKey(mergedLabels, mergedAnns)
				hasExplicitKey := explicitKey != ""
				prebuiltWL := extractPrebuiltWorkloadName(mergedLabels, mergedAnns)
				specFP := workload.ComputePodSpecFingerprint(workload.KindPyTorchJob, &ptjPodSynth.Spec)
				evInfo := lookupEviction(ns, workload.KindPyTorchJob, ptjName, ptj.GetUID(), ptj.GetOwnerReferences(), mergedLabels, mergedAnns)
				tLabels, tAnns := extractTrackingMetadata(mergedLabels, mergedAnns)
				tAnns = c.sanitizeTrackingAnnotations(tAnns)
				var ptjTemplatePod *corev1.Pod
				if !workload.PodRequestsGPUs(&ptjPodSynth) {
					ptjTemplatePod = &ptjPodSynth
				}

				for r := 0; r < int(replicas64); r++ {
					smName := workload.ReplicaMigrationName(workload.KindPyTorchJob, ptjName, rtLower, r, 0)
					repKey := fmt.Sprintf("%s-%d", rtLower, r)
					desired[ns+"/"+smName] = desiredMigration{
						Namespace:            ns,
						Name:                 smName,
						LogicalKey:           workload.BuildLogicalKey(ns, smName, repKey, explicitKey),
						WorkloadKind:         workload.KindPyTorchJob,
						WorkloadName:         ptjName,
						OwnerAPIVer:          "kubeflow.org/v1",
						OwnerUID:             ptj.GetUID(),
						FallbackPolicy:       fb,
						PrebuiltWorkloadName: prebuiltWL,
						ExplicitWorkloadKey:  hasExplicitKey,
						SpecFingerprint:      specFP,
						CrossCluster:         hasCrossClusterMetadata(tLabels, tAnns),
						Labels:               tLabels,
						Annotations:          tAnns,
						Completed:            completed,
						CompletionMsg:        fmt.Sprintf("PyTorchJob %s (%s/%d) completed successfully", ptjName, rtLower, r),
						Suspended:            suspended,
						KueueEvicted:         evInfo.evicted || (suspended && (tLabels[workload.LabelKueueQueueName] != "" || tLabels[workload.LabelKueuePrebuiltWorkload] != "")),
						EvictionReason:       evInfo.reason,
						TemplatePod:          ptjTemplatePod,
					}
				}
			}
		}
	}

	// 3. Reconcile standalone batch/v1 Jobs (supporting both top-level and pod-template labels).
	jobItems, err := c.listJobsReadOnly(ctx)
	if err != nil {
		return nil, false, fmt.Errorf("list Jobs: %w", err)
	}
	for _, job := range jobItems {
		if job == nil || job.DeletionTimestamp != nil {
			continue
		}
		ns := job.Namespace
		if jsName := strings.TrimSpace(job.Labels[workload.LabelJobSetName]); jsName != "" && managedJobSetNames[ns+"/"+jsName] {
			continue
		}
		if job.Labels[labelEnabled] != "true" && job.Spec.Template.Labels[labelEnabled] != "true" {
			continue
		}
		if isRayJob, rayDetail := workload.HasRayOwnerOrLabel(job.OwnerReferences, job.Labels); isRayJob {
			rayMsg := fmt.Sprintf("batch/v1 Job %s/%s is a KubeRay submitter (%s); KubeRay RayCluster/RayJob workloads are not supported (run single-node Ray inside a standalone batch/v1 Job instead)", ns, job.Name, rayDetail)
			c.emitUnsupportedPodSpecWorkloadWarningOnce(ctx, workload.EventReasonRayUnsupported, ns+"/Job/"+job.Name, rayMsg, events.ObjectRef{
				APIVersion: "batch/v1",
				Kind:       workload.KindJob,
				Namespace:  job.Namespace,
				Name:       job.Name,
				UID:        job.UID,
			})
			continue
		}
		if multi, msg := isMultiPodJob(job); multi {
			c.emitMultiNodeWarningOnce(ctx, ns+"/Job/"+job.Name, msg, events.ObjectRef{
				APIVersion: "batch/v1",
				Kind:       workload.KindJob,
				Namespace:  job.Namespace,
				Name:       job.Name,
				UID:        job.UID,
			})
			c.markPreExistingHostNsHibernautBypassed(ctx, ns, workload.ReplicaMigrationName(workload.KindJob, job.Name, "", 0, 0), msg)
			continue
		}
		if podSpecUsesHostNamespaces(&job.Spec.Template.Spec) {
			hostMsg := fmt.Sprintf("Job %s/%s Pod template uses host namespaces (hostNetwork, hostPID, or hostIPC), which CRIU cannot checkpoint or restore safely; skipping Hibernaut CR creation", ns, job.Name)
			c.emitHostNamespaceWorkloadWarningOnce(ctx, ns+"/Job/"+job.Name, hostMsg, events.ObjectRef{
				APIVersion: "batch/v1",
				Kind:       workload.KindJob,
				Namespace:  job.Namespace,
				Name:       job.Name,
				UID:        job.UID,
			})
			completions := max(1, int(ptr.Deref(job.Spec.Completions, 1)))
			isIndexed := job.Spec.CompletionMode != nil && *job.Spec.CompletionMode == batchv1.IndexedCompletion
			count := 1
			if isIndexed && completions > 1 {
				count = completions
			}
			for comp := 0; comp < count; comp++ {
				c.markPreExistingHostNsHibernautBypassed(ctx, ns, workload.ReplicaMigrationName(workload.KindJob, job.Name, "", 0, comp), hostMsg)
			}
			continue
		}
		mergedLabels := mergeStringMaps(job.Labels, job.Spec.Template.Labels)
		mergedAnns := mergeStringMaps(job.Annotations, job.Spec.Template.Annotations)
		jobPodSynth := corev1.Pod{
			ObjectMeta: metav1.ObjectMeta{Labels: mergedLabels, Annotations: mergedAnns, OwnerReferences: job.OwnerReferences},
			Spec:       job.Spec.Template.Spec,
		}
		if evReason, warnMsg := c.detectSlurmOrPrivilegedBypass(&jobPodSynth); evReason != "" {
			c.emitUnsupportedPodSpecWorkloadWarningOnce(ctx, evReason, ns+"/Job/"+job.Name, warnMsg, events.ObjectRef{
				APIVersion: "batch/v1",
				Kind:       workload.KindJob,
				Namespace:  job.Namespace,
				Name:       job.Name,
				UID:        job.UID,
			})
			completions := max(1, int(ptr.Deref(job.Spec.Completions, 1)))
			isIndexed := job.Spec.CompletionMode != nil && *job.Spec.CompletionMode == batchv1.IndexedCompletion
			count := 1
			if isIndexed && completions > 1 {
				count = completions
			}
			for comp := 0; comp < count; comp++ {
				c.markPreExistingHostNsHibernautBypassed(ctx, ns, workload.ReplicaMigrationName(workload.KindJob, job.Name, "", 0, comp), warnMsg)
			}
			continue
		}
		if rwoWarn := c.detectPodSpecRWOPVCWarning(ctx, workload.KindJob, ns, job.Name, &job.Spec.Template.Spec); rwoWarn != "" {
			c.emitRWOPVCAttachDelayWarningOnce(ctx, ns+"/Job/"+job.Name, rwoWarn, events.ObjectRef{
				APIVersion: "batch/v1",
				Kind:       workload.KindJob,
				Namespace:  job.Namespace,
				Name:       job.Name,
				UID:        job.UID,
			})
		}
		fb := workload.NormalizeFallbackPolicy(mergedAnns[workload.AnnotationFallbackPolicy])
		explicitKey := workload.ExplicitWorkloadKey(mergedLabels, mergedAnns)
		hasExplicitKey := explicitKey != ""
		prebuiltWL := extractPrebuiltWorkloadName(mergedLabels, mergedAnns)
		specFP := workload.ComputePodSpecFingerprint(workload.KindJob, &job.Spec.Template.Spec)
		recordParentRefs(ns, workload.KindJob, job.Name, job.UID, job.OwnerReferences)
		evInfo := lookupEviction(ns, workload.KindJob, job.Name, job.UID, job.OwnerReferences, mergedLabels, mergedAnns)
		tLabels, tAnns := extractTrackingMetadata(mergedLabels, mergedAnns)
		tAnns = c.sanitizeTrackingAnnotations(tAnns)

		completions := int(ptr.Deref(job.Spec.Completions, 1))
		if completions <= 0 {
			completions = 1
		}
		isIndexed := job.Spec.CompletionMode != nil && *job.Spec.CompletionMode == batchv1.IndexedCompletion
		count := 1
		if isIndexed && completions > 1 {
			count = completions
		}
		suspended := ptr.Deref(job.Spec.Suspend, false)
		completed := job.Status.Succeeded >= int32(completions)
		var jobTemplatePod *corev1.Pod
		if !workload.PodRequestsGPUs(&jobPodSynth) {
			jobTemplatePod = &jobPodSynth
		}

		for comp := 0; comp < count; comp++ {
			smName := workload.ReplicaMigrationName(workload.KindJob, job.Name, "", 0, comp)
			repKey := ""
			if comp > 0 {
				repKey = strconv.Itoa(comp)
			}
			desired[ns+"/"+smName] = desiredMigration{
				Namespace:            ns,
				Name:                 smName,
				LogicalKey:           workload.BuildLogicalKey(ns, smName, repKey, explicitKey),
				WorkloadKind:         workload.KindJob,
				WorkloadName:         job.Name,
				OwnerAPIVer:          "batch/v1",
				OwnerUID:             job.UID,
				FallbackPolicy:       fb,
				PrebuiltWorkloadName: prebuiltWL,
				ExplicitWorkloadKey:  hasExplicitKey,
				SpecFingerprint:      specFP,
				CrossCluster:         hasCrossClusterMetadata(tLabels, tAnns),
				Labels:               tLabels,
				Annotations:          tAnns,
				Completed:            completed,
				CompletionMsg:        fmt.Sprintf("Job %s completed successfully (%d/%d succeeded)", job.Name, job.Status.Succeeded, completions),
				Suspended:            suspended,
				KueueEvicted:         evInfo.evicted || (suspended && (tLabels[workload.LabelKueueQueueName] != "" || tLabels[workload.LabelKueuePrebuiltWorkload] != "")),
				EvictionReason:       evInfo.reason,
				TemplatePod:          jobTemplatePod,
			}
		}
	}

	// 4. Fail-closed Pod listing check: ensure transient apiserver/RBAC/timeout errors on
	// Pods never allow incomplete cluster state to drive destructive Hibernaut GC.
	podItems, err := c.listEnabledPodsClusterWideReadOnly(ctx)
	if err != nil {
		return nil, false, fmt.Errorf("list Pods: %w", err)
	}
	managedPods := make([]corev1.Pod, 0, len(podItems))
	for _, p := range podItems {
		if p != nil {
			managedPods = append(managedPods, *p)
		}
	}
	c.lastManagedPods = managedPods

	// 5. Reconcile explicitly opted-in apps/v1 StatefulSets.
	if stsItems, stsErr := c.listStatefulSetsReadOnly(ctx); stsErr != nil {
		return nil, false, fmt.Errorf("list StatefulSets: %w", stsErr)
	} else {
		var managedPodByKey map[string]*corev1.Pod
		for _, sts := range stsItems {
			if sts == nil || sts.DeletionTimestamp != nil {
				continue
			}
			ns := sts.Namespace
			replicas := int(ptr.Deref(sts.Spec.Replicas, 1))
			isMultiGroupLWS := replicas > 1 && hasOwnerRefKind(sts.OwnerReferences, workload.KindLeaderWorkerSet)
			stsOwnerRefsForEviction := sts.OwnerReferences
			if isMultiGroupLWS {
				stsOwnerRefsForEviction = filterOutOwnerRefKind(sts.OwnerReferences, workload.KindLeaderWorkerSet)
			}
			recordParentRefs(ns, workload.KindStatefulSet, sts.Name, sts.UID, stsOwnerRefsForEviction)
			if sts.Labels[labelEnabled] != "true" && sts.Spec.Template.Labels[labelEnabled] != "true" {
				continue
			}
			mergedLabels := mergeStringMaps(sts.Labels, sts.Spec.Template.Labels)
			mergedAnns := mergeStringMaps(sts.Annotations, sts.Spec.Template.Annotations)
			stsRef := events.ObjectRef{
				APIVersion: "apps/v1",
				Kind:       workload.KindStatefulSet,
				Namespace:  ns,
				Name:       sts.Name,
				UID:        sts.UID,
			}
			if replicas <= 0 {
				continue
			}
			_, isNativeSingleLWS := workload.LWSMigrationNameForStatefulSetOrdinal(sts, 0)
			stsOrdMigName := func(ord int) string {
				if isNativeSingleLWS {
					if lwsMig, ok := workload.LWSMigrationNameForStatefulSetOrdinal(sts, ord); ok {
						return lwsMig
					}
				}
				return workload.FixedPodMigrationName(workload.KindStatefulSet, fmt.Sprintf("%s-%d", sts.Name, ord))
			}
			stsPodSynth := corev1.Pod{
				ObjectMeta: metav1.ObjectMeta{Labels: mergedLabels, Annotations: mergedAnns, OwnerReferences: sts.OwnerReferences},
				Spec:       sts.Spec.Template.Spec,
			}
			if evReason, warnMsg := c.detectSlurmOrPrivilegedBypass(&stsPodSynth); evReason != "" {
				c.emitUnsupportedPodSpecWorkloadWarningOnce(ctx, evReason, ns+"/StatefulSet/"+sts.Name, warnMsg, stsRef)
				for ord := 0; ord < replicas; ord++ {
					c.markPreExistingHostNsHibernautBypassed(ctx, ns, stsOrdMigName(ord), warnMsg)
				}
				continue
			}
			if !isNativeSingleLWS && !workload.IsStatefulSetAllowed(mergedLabels, mergedAnns) {
				msg := fmt.Sprintf("StatefulSet %s/%s sets %s=true without %s=\"true\"; bypassing Hibernaut until explicitly opted in",
					ns, sts.Name, labelEnabled, workload.AnnotationAllowStatefulSet)
				c.emitUnsupportedWorkloadWarningOnce(ctx, ns+"/StatefulSet/"+sts.Name, msg, stsRef)
				continue
			}
			if rwoWarn := c.detectStatefulSetRWOPVCWarning(ctx, sts); rwoWarn != "" {
				c.emitStatefulSetPVCWarningOnce(ctx, ns+"/StatefulSet/"+sts.Name, rwoWarn, stsRef)
			}
			if podSpecUsesHostNamespaces(&sts.Spec.Template.Spec) {
				hostMsg := fmt.Sprintf("StatefulSet %s/%s Pod template uses host namespaces (hostNetwork, hostPID, or hostIPC), which CRIU cannot checkpoint or restore safely; skipping Hibernaut CR creation", ns, sts.Name)
				c.emitHostNamespaceWorkloadWarningOnce(ctx, ns+"/StatefulSet/"+sts.Name, hostMsg, stsRef)
				for ord := 0; ord < replicas; ord++ {
					c.markPreExistingHostNsHibernautBypassed(ctx, ns, stsOrdMigName(ord), hostMsg)
				}
				continue
			}
			fb := workload.NormalizeFallbackPolicy(mergedAnns[workload.AnnotationFallbackPolicy])
			explicitKey := workload.ExplicitWorkloadKey(mergedLabels, mergedAnns)
			hasExplicitKey := explicitKey != ""
			prebuiltWL := extractPrebuiltWorkloadName(mergedLabels, mergedAnns)
			specFP := workload.ComputePodSpecFingerprint(workload.KindStatefulSet, &sts.Spec.Template.Spec)
			evInfo := lookupEviction(ns, workload.KindStatefulSet, sts.Name, sts.UID, stsOwnerRefsForEviction, mergedLabels, mergedAnns)
			tLabels, tAnns := extractTrackingMetadata(mergedLabels, mergedAnns)
			tAnns = c.sanitizeTrackingAnnotations(tAnns)
			var stsTemplatePod *corev1.Pod
			if !workload.PodRequestsGPUs(&stsPodSynth) {
				stsTemplatePod = &stsPodSynth
			}

			lwsName := strings.TrimSpace(mergedLabels[workload.LabelLWSName])
			for ord := 0; ord < replicas; ord++ {
				podName := fmt.Sprintf("%s-%d", sts.Name, ord)
				ordEvInfo := evInfo
				if isMultiGroupLWS && !ordEvInfo.evicted && len(kueueEvictions) > 0 {
					if managedPodByKey == nil {
						managedPodByKey = make(map[string]*corev1.Pod, len(managedPods))
						for i := range managedPods {
							mp := &managedPods[i]
							managedPodByKey[mp.Namespace+"/"+mp.Name] = mp
						}
					}
					ordPod := managedPodByKey[ns+"/"+podName]
					if ordPod == nil {
						ordPod = c.getCachedPodReadOnly(ns, podName)
					}
					ordEvInfo = lookupMultiGroupLWSOrdinalEviction(kueueEvictions, ns, podName, ordPod)
				}
				smName := stsOrdMigName(ord)
				replicaKey := podName
				if isNativeSingleLWS && lwsName != "" {
					if sts.Name == lwsName {
						replicaKey = strconv.Itoa(ord)
					} else if stsSuffix := strings.TrimPrefix(sts.Name, lwsName+"-"); ord == 0 {
						replicaKey = stsSuffix
					} else {
						replicaKey = stsSuffix + "-" + strconv.Itoa(ord)
					}
				}
				desired[ns+"/"+smName] = desiredMigration{
					Namespace:            ns,
					Name:                 smName,
					LogicalKey:           workload.BuildLogicalKey(ns, smName, replicaKey, explicitKey),
					WorkloadKind:         workload.KindStatefulSet,
					WorkloadName:         sts.Name,
					OwnerAPIVer:          "apps/v1",
					OwnerUID:             sts.UID,
					FallbackPolicy:       fb,
					PrebuiltWorkloadName: prebuiltWL,
					ExplicitWorkloadKey:  hasExplicitKey,
					SpecFingerprint:      specFP,
					CrossCluster:         hasCrossClusterMetadata(tLabels, tAnns),
					Labels:               tLabels,
					Annotations:          tAnns,
					KueueEvicted:         ordEvInfo.evicted,
					EvictionReason:       ordEvInfo.reason,
					TemplatePod:          stsTemplatePod,
				}
			}
		}
	}

	// 5b. Reconcile eligible single-replica apps/v1 Deployments (replicas == 1;
	// replicas == 0 is retained via shouldRetainHibernatedDeployment during GC).
	if deployItems, depErr := c.listDeploymentsReadOnly(ctx); depErr != nil {
		return nil, false, fmt.Errorf("list Deployments: %w", depErr)
	} else {
		for _, dep := range deployItems {
			if dep == nil || dep.DeletionTimestamp != nil {
				continue
			}
			ns := dep.Namespace
			recordParentRefs(ns, workload.KindDeployment, dep.Name, dep.UID, dep.OwnerReferences)
			if dep.Labels[labelEnabled] != "true" && dep.Spec.Template.Labels[labelEnabled] != "true" {
				continue
			}
			replicas := int(ptr.Deref(dep.Spec.Replicas, 1))
			if replicas == 0 {
				continue
			}
			depRef := events.ObjectRef{
				APIVersion: "apps/v1",
				Kind:       workload.KindDeployment,
				Namespace:  ns,
				Name:       dep.Name,
				UID:        dep.UID,
			}
			if eligible, reason := workload.IsEligibleHibernateDeployment(dep); !eligible {
				c.emitUnsupportedWorkloadWarningOnce(ctx, ns+"/Deployment/"+dep.Name, reason, depRef)
				continue
			}
			smName := workload.DeploymentMigrationName(dep.Name)
			if smName == "" {
				continue
			}
			mergedLabels := mergeStringMaps(dep.Labels, dep.Spec.Template.Labels)
			mergedAnns := mergeStringMaps(dep.Annotations, dep.Spec.Template.Annotations)
			depPodSynth := corev1.Pod{
				ObjectMeta: metav1.ObjectMeta{Labels: mergedLabels, Annotations: mergedAnns, OwnerReferences: dep.OwnerReferences},
				Spec:       dep.Spec.Template.Spec,
			}
			if evReason, warnMsg := c.detectSlurmOrPrivilegedBypass(&depPodSynth); evReason != "" {
				c.emitUnsupportedPodSpecWorkloadWarningOnce(ctx, evReason, ns+"/Deployment/"+dep.Name, warnMsg, depRef)
				c.markPreExistingHostNsHibernautBypassed(ctx, ns, smName, warnMsg)
				continue
			}
			if rwoWarn := c.detectPodSpecRWOPVCWarning(ctx, workload.KindDeployment, ns, dep.Name, &dep.Spec.Template.Spec); rwoWarn != "" {
				c.emitRWOPVCAttachDelayWarningOnce(ctx, ns+"/Deployment/"+dep.Name, rwoWarn, depRef)
			}
			if podSpecUsesHostNamespaces(&dep.Spec.Template.Spec) {
				hostMsg := fmt.Sprintf("Deployment %s/%s Pod template uses host namespaces (hostNetwork, hostPID, or hostIPC), which CRIU cannot checkpoint or restore safely; skipping Hibernaut CR creation", ns, dep.Name)
				c.emitHostNamespaceWorkloadWarningOnce(ctx, ns+"/Deployment/"+dep.Name, hostMsg, depRef)
				c.markPreExistingHostNsHibernautBypassed(ctx, ns, smName, hostMsg)
				continue
			}
			fb := workload.NormalizeFallbackPolicy(mergedAnns[workload.AnnotationFallbackPolicy])
			explicitKey := workload.ExplicitWorkloadKey(mergedLabels, mergedAnns)
			hasExplicitKey := explicitKey != ""
			prebuiltWL := extractPrebuiltWorkloadName(mergedLabels, mergedAnns)
			specFP := workload.ComputePodSpecFingerprint(workload.KindDeployment, &dep.Spec.Template.Spec)
			evInfo := lookupEviction(ns, workload.KindDeployment, dep.Name, dep.UID, dep.OwnerReferences, mergedLabels, mergedAnns)
			tLabels, tAnns := extractTrackingMetadata(mergedLabels, mergedAnns)
			tAnns = c.sanitizeTrackingAnnotations(tAnns)
			var depTemplatePod *corev1.Pod
			if !workload.PodRequestsGPUs(&depPodSynth) {
				depTemplatePod = &depPodSynth
			}
			desired[ns+"/"+smName] = desiredMigration{
				Namespace:            ns,
				Name:                 smName,
				LogicalKey:           workload.BuildLogicalKey(ns, smName, "", explicitKey),
				WorkloadKind:         workload.KindDeployment,
				WorkloadName:         dep.Name,
				OwnerAPIVer:          "apps/v1",
				OwnerUID:             dep.UID,
				FallbackPolicy:       fb,
				PrebuiltWorkloadName: prebuiltWL,
				ExplicitWorkloadKey:  hasExplicitKey,
				SpecFingerprint:      specFP,
				CrossCluster:         hasCrossClusterMetadata(tLabels, tAnns),
				Labels:               tLabels,
				Annotations:          tAnns,
				KueueEvicted:         evInfo.evicted,
				EvictionReason:       evInfo.reason,
				TemplatePod:          depTemplatePod,
			}
		}
	}

	// 6. Preserve desired entries for live standalone / PodGroup / custom-CRD KindPod Pods,
	// and emit Completed: true desired entries for cleanly Succeeded KindPod Pods so snapshots
	// and WorkloadState are garbage-collected immediately without waiting 60s.
	for i := range managedPods {
		p := &managedPods[i]
		if p.DeletionTimestamp != nil ||
			p.Annotations[workload.AnnotationBypassed] == "true" ||
			p.Status.Phase == corev1.PodSucceeded ||
			p.Status.Phase == corev1.PodFailed {
			continue
		}
		target, ok := workload.ResolvePodTarget(p)
		if !ok || target.WorkloadKind != workload.KindPod {
			continue
		}
		if evReason, warnMsg := c.detectSlurmOrPrivilegedBypass(p); evReason != "" {
			c.emitUnsupportedPodSpecWorkloadWarningOnce(ctx, evReason, p.Namespace+"/Pod/"+p.Name, warnMsg, events.RefFromPod(p))
			c.markPreExistingHostNsHibernautBypassed(ctx, target.Namespace, target.HibernautName, warnMsg)
			continue
		}
		if podSpecUsesHostNamespaces(&p.Spec) {
			hostMsg := fmt.Sprintf("Pod %s/%s uses host namespaces (hostNetwork, hostPID, or hostIPC), which CRIU cannot checkpoint or restore safely; skipping Hibernaut CR creation", p.Namespace, p.Name)
			c.markPreExistingHostNsHibernautBypassed(ctx, target.Namespace, target.HibernautName, hostMsg)
			continue
		}
		key := target.Namespace + "/" + target.HibernautName
		if _, exists := desired[key]; exists {
			continue
		}
		tLabels, tAnns := extractTrackingMetadata(p.Labels, p.Annotations)
		tAnns = c.sanitizeTrackingAnnotations(tAnns)
		ownerAPIVer := "v1"
		ownerUID := p.UID
		if effRef := kindPodEffectiveOwnerRef(p); effRef != nil {
			ownerAPIVer = cmp.Or(strings.TrimSpace(effRef.APIVersion), "v1")
			ownerUID = effRef.UID
		}
		evInfo := lookupKindPodKueueEvictionWithResolver(kueueEvictions, p, ownerUID, resolveParentRefs)
		var podTemplate *corev1.Pod
		if !workload.PodRequestsGPUs(p) {
			podTemplate = p
		}
		desired[key] = desiredMigration{
			Namespace:            target.Namespace,
			Name:                 target.HibernautName,
			LogicalKey:           target.LogicalKey,
			WorkloadKind:         workload.KindPod,
			WorkloadName:         p.Name,
			OwnerAPIVer:          ownerAPIVer,
			OwnerUID:             ownerUID,
			ActivePodName:        p.Name,
			ActivePodUID:         p.UID,
			FallbackPolicy:       workload.NormalizeFallbackPolicy(p.Annotations[workload.AnnotationFallbackPolicy]),
			PrebuiltWorkloadName: extractPrebuiltWorkloadName(p.Labels, p.Annotations),
			ExplicitWorkloadKey:  workload.PodHasExplicitWorkloadKey(p, target),
			SpecFingerprint:      workload.ComputePodSpecFingerprint(workload.KindPod, &p.Spec),
			CrossCluster:         hasCrossClusterMetadata(tLabels, tAnns),
			Labels:               tLabels,
			Annotations:          tAnns,
			Suspended:            evInfo.evicted,
			KueueEvicted:         evInfo.evicted,
			EvictionReason:       evInfo.reason,
			TemplatePod:          podTemplate,
		}
	}
	for i := range managedPods {
		p := &managedPods[i]
		if p.DeletionTimestamp != nil || !isInjectedHibernautPod(p) || !kindPodSucceededCleanly(p) {
			continue
		}
		target, ok := workload.ResolvePodTarget(p)
		if !ok || target.WorkloadKind != workload.KindPod {
			continue
		}
		if reason, _ := c.detectSlurmOrPrivilegedBypass(p); reason != "" || podSpecUsesHostNamespaces(&p.Spec) {
			continue
		}
		key := target.Namespace + "/" + target.HibernautName
		if _, exists := desired[key]; exists {
			continue
		}
		effRef := kindPodEffectiveOwnerRef(p)
		effOwnerUID := kindPodEffectiveOwnerUID(p)
		podCreatedAt := p.CreationTimestamp.Time
		if existingSM, err := c.getHibernautReadOnly(ctx, target.Namespace, target.HibernautName); err == nil && existingSM != nil {
			crCreated := existingSM.GetCreationTimestamp()
			if !crCreated.IsZero() && !p.CreationTimestamp.IsZero() && p.CreationTimestamp.Before(&crCreated) &&
				!kindPodMatchesActiveSMBinding(p, existingSM) {
				continue
			}
			if existingOwnerUID := strings.TrimSpace(existingSM.GetAnnotations()[annOwnerUID]); existingOwnerUID != "" {
				if string(effOwnerUID) != existingOwnerUID {
					continue
				}
			}
			if !c.kindPodSucceededCompletesExistingSM(ctx, p, existingSM, true) {
				continue
			}
			if !crCreated.IsZero() {
				minTS := crCreated.Time.Truncate(time.Second)
				if podCreatedAt.IsZero() || podCreatedAt.Before(minTS) {
					podCreatedAt = minTS
				}
			}
		}
		tLabels, tAnns := extractTrackingMetadata(p.Labels, p.Annotations)
		tAnns = c.sanitizeTrackingAnnotations(tAnns)
		ownerAPIVer := "v1"
		ownerUID := p.UID
		if effRef != nil {
			ownerAPIVer = cmp.Or(strings.TrimSpace(effRef.APIVersion), "v1")
			ownerUID = effRef.UID
		}
		var completedPodTemplate *corev1.Pod
		if !workload.PodRequestsGPUs(p) {
			completedPodTemplate = p
		}
		desired[key] = desiredMigration{
			Namespace:            target.Namespace,
			Name:                 target.HibernautName,
			LogicalKey:           target.LogicalKey,
			WorkloadKind:         workload.KindPod,
			WorkloadName:         p.Name,
			OwnerAPIVer:          ownerAPIVer,
			OwnerUID:             ownerUID,
			ActivePodName:        p.Name,
			ActivePodUID:         p.UID,
			FallbackPolicy:       workload.NormalizeFallbackPolicy(p.Annotations[workload.AnnotationFallbackPolicy]),
			PrebuiltWorkloadName: extractPrebuiltWorkloadName(p.Labels, p.Annotations),
			ExplicitWorkloadKey:  workload.PodHasExplicitWorkloadKey(p, target),
			SpecFingerprint:      workload.ComputePodSpecFingerprint(workload.KindPod, &p.Spec),
			CrossCluster:         hasCrossClusterMetadata(tLabels, tAnns),
			Labels:               tLabels,
			Annotations:          tAnns,
			PodCreatedAt:         podCreatedAt,
			Completed:            true,
			CompletionMsg:        fmt.Sprintf("Pod %s completed successfully", p.Name),
			TemplatePod:          completedPodTemplate,
		}
	}

	return desired, true, nil
}

func warnIfUnpinnedInitImage(log logr.Logger, initImage string) bool {
	if strings.Contains(strings.TrimSpace(initImage), "@sha256:") {
		return false
	}
	log.Info("WARNING: HIBERNAUT_INIT_IMAGE is not pinned to an immutable @sha256: digest; set image.digest in Helm values for production deployments",
		"initImage", initImage,
	)
	return true
}

func extractUnstructuredContainers(specObj map[string]interface{}, specPath ...string) []corev1.Container {
	rawSlice, found, _ := unstructured.NestedSlice(specObj, specPath...)
	if !found || len(rawSlice) == 0 {
		return nil
	}
	out := make([]corev1.Container, 0, len(rawSlice))
	for _, item := range rawSlice {
		cm, ok := item.(map[string]interface{})
		if !ok {
			continue
		}
		name, _ := cm["name"].(string)
		cmd, _, _ := unstructured.NestedStringSlice(cm, "command")
		args, _, _ := unstructured.NestedStringSlice(cm, "args")
		priv, hasPriv, _ := unstructured.NestedBool(cm, "securityContext", "privileged")
		c := corev1.Container{
			Name:    name,
			Command: cmd,
			Args:    args,
		}
		if hasPriv {
			c.SecurityContext = &corev1.SecurityContext{Privileged: ptr.To(priv)}
		}
		out = append(out, c)
	}
	return out
}

func extractPrebuiltWorkloadName(labels, _ map[string]string) string {
	if labels != nil {
		if v := strings.TrimSpace(labels[workload.LabelKueuePrebuiltWorkload]); v != "" {
			return v
		}
	}
	return ""
}

func podSpecFromUnstructured(obj map[string]interface{}, specPath ...string) (corev1.PodSpec, bool) {
	if obj == nil {
		return corev1.PodSpec{}, false
	}
	rawSpec, found, _ := unstructured.NestedMap(obj, specPath...)
	if !found || len(rawSpec) == 0 {
		return corev1.PodSpec{}, false
	}
	b, err := json.Marshal(rawSpec)
	if err != nil {
		return corev1.PodSpec{}, false
	}
	var spec corev1.PodSpec
	if err := json.Unmarshal(b, &spec); err != nil {
		return corev1.PodSpec{}, false
	}
	return spec, true
}

func syntheticPodFromUnstructuredSpec(labels, extraLabels map[string]string, obj map[string]interface{}, specPath ...string) corev1.Pod {
	merged := mergeStringMaps(labels, extraLabels)
	if spec, ok := podSpecFromUnstructured(obj, specPath...); ok {
		return corev1.Pod{
			ObjectMeta: metav1.ObjectMeta{Labels: merged},
			Spec:       spec,
		}
	}
	ctrsPath := append(append([]string(nil), specPath...), "containers")
	initPath := append(append([]string(nil), specPath...), "initContainers")
	return corev1.Pod{
		ObjectMeta: metav1.ObjectMeta{Labels: merged},
		Spec: corev1.PodSpec{
			Containers:     extractUnstructuredContainers(obj, ctrsPath...),
			InitContainers: extractUnstructuredContainers(obj, initPath...),
		},
	}
}

func (c *Controller) detectSlurmOrPrivilegedBypass(pod *corev1.Pod) (string, string) {
	if isSlurm, detail := workload.IsSlurmPod(pod); isSlurm {
		return events.ReasonSlurmUnsupported, fmt.Sprintf("Slurm / Slinky / K8s Bridge pods (%s) are not supported in GKE Hibernaut; pod admitted unmutated", detail)
	}
	if isBypass, reason := workload.PodRequiresSecurityBypass(pod); isBypass {
		return events.ReasonPrivilegedUnsupported, reason
	}
	if !c.hasVerifiedPass1Injection(pod) {
		if isReserved, reason := workload.PodHasReservedHibernautMountOrVolume(pod); isReserved {
			return events.ReasonPrivilegedUnsupported, reason
		}
	}
	if unsupRC, reason := workload.PodHasUnsupportedRuntimeClass(pod, c.allowedRuntimeClasses); unsupRC {
		return workload.EventReasonRuntimeClassUnsupported, reason
	}
	if workload.PodRequestsTPUs(pod) {
		return workload.EventReasonTPUUnsupported, "Pod requests google.com/tpu accelerator resources, which are not supported by Hibernaut; pod admitted unmutated"
	}
	if usesRDMA, detail := workload.PodUsesRDMA(pod); usesRDMA {
		return workload.EventReasonRDMAUnsupported, fmt.Sprintf("Pod uses RDMA / InfiniBand resources or network configuration (%s), which CRIU cannot checkpoint safely; pod admitted unmutated", detail)
	}
	if isRay, detail := workload.IsRayPod(pod); isRay {
		return workload.EventReasonRayUnsupported, fmt.Sprintf("Pod belongs to KubeRay (%s); KubeRay RayCluster/RayJob workloads are not supported (run single-node Ray inside a standalone batch/v1 Job instead)", detail)
	}
	if isMultiLWS, reason := workload.IsMultiWorkerLWSPod(pod); isMultiLWS {
		return events.ReasonMultiNodeUnsupported, reason
	}
	if isMultiArgs, reason := workload.PodHasMultiNodeArgs(pod); isMultiArgs {
		return events.ReasonMultiNodeUnsupported, reason
	}
	if !workload.PodRequestsGPUs(pod) {
		if cpuBypass, cpuReason := workload.EvaluateZeroGPUStaticBypass(pod, c.effectiveCPUAgentNodeSelector()); cpuBypass {
			return workload.EventReasonCPUOnlyUnsupported, cpuReason
		}
	}
	return "", ""
}

func (c *Controller) emitUnsupportedPodSpecWorkloadWarningOnce(ctx context.Context, reason, key, msg string, refs ...events.ObjectRef) {
	if !c.canEmitEvents() {
		return
	}
	if !c.allowRateLimitedWarning("unsupported-podspec:"+reason+":"+key, 10*time.Minute) {
		return
	}
	c.log.Info("Skipping Hibernaut CR creation for unsupported pod specification", "workload", key, "reasonCode", reason, "reason", msg)
	c.emitEvent(ctx, corev1.EventTypeWarning, reason, msg, refs...)
}

func (c *Controller) emitUnsupportedWorkloadWarningOnce(ctx context.Context, key, msg string, refs ...events.ObjectRef) {
	if !c.canEmitEvents() {
		return
	}
	now := c.now()
	c.warnMu.Lock()
	if c.unsupportedWarned == nil {
		c.unsupportedWarned = make(map[string]time.Time)
	}
	if last, seen := c.unsupportedWarned[key]; seen && now.Sub(last) < 10*time.Minute {
		c.warnMu.Unlock()
		return
	}
	c.unsupportedWarned[key] = now
	c.warnMu.Unlock()

	c.log.Info("Bypassing unsupported Hibernaut workload owner", "workload", key, "reason", msg)
	c.emitEvent(ctx, corev1.EventTypeWarning, events.ReasonUnsupportedWorkload, msg, refs...)
}

var (
	webhookBypassedMu     sync.RWMutex
	webhookBypassedTotals = make(map[string]uint64)
)

func recordWebhookBypassed(reason string) {
	reason = strings.TrimSpace(reason)
	if reason == "" {
		reason = "Unknown"
	}
	webhookBypassedMu.Lock()
	webhookBypassedTotals[reason]++
	webhookBypassedMu.Unlock()
}

func webhookBypassedCount(reason string) uint64 {
	webhookBypassedMu.RLock()
	defer webhookBypassedMu.RUnlock()
	return webhookBypassedTotals[strings.TrimSpace(reason)]
}

func resetWebhookBypassedMetricsForTest() {
	webhookBypassedMu.Lock()
	clear(webhookBypassedTotals)
	webhookBypassedMu.Unlock()
}

func controllerMetricsHandler() http.Handler {
	base := metrics.Default().Handler()
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		base.ServeHTTP(w, r)
		webhookBypassedMu.RLock()
		reasons := make([]string, 0, len(webhookBypassedTotals))
		snapshot := make(map[string]uint64, len(webhookBypassedTotals))
		for k, v := range webhookBypassedTotals {
			reasons = append(reasons, k)
			snapshot[k] = v
		}
		webhookBypassedMu.RUnlock()
		slices.Sort(reasons)

		var extra strings.Builder
		extra.WriteString("# HELP hibernaut_webhook_bypassed_total Total Pods bypassed by the Hibernaut mutating admission webhook by reason.\n")
		extra.WriteString("# TYPE hibernaut_webhook_bypassed_total counter\n")
		for _, reason := range reasons {
			escaped := strings.NewReplacer(`\`, `\\`, "\n", `\n`, `"`, `\"`).Replace(reason)
			fmt.Fprintf(&extra, "hibernaut_webhook_bypassed_total{reason=%q} %d\n", escaped, snapshot[reason])
		}
		renderControllerLatencyHistograms(&extra)
		_, _ = io.WriteString(w, extra.String())
	})
}

func podSpecUsesHostNamespaces(spec *corev1.PodSpec) bool {
	if spec == nil {
		return false
	}
	return spec.HostNetwork || spec.HostPID || spec.HostIPC
}

func unstructuredPodSpecUsesHostNamespaces(obj map[string]interface{}, specPath ...string) bool {
	if obj == nil {
		return false
	}
	for _, field := range []string{"hostNetwork", "hostPID", "hostIPC"} {
		path := append(append([]string(nil), specPath...), field)
		if enabled, found, _ := unstructured.NestedBool(obj, path...); found && enabled {
			return true
		}
	}
	return false
}

func resolvePodPrimaryOwnerObjectRef(pod *corev1.Pod, fallbackNS string) events.ObjectRef {
	if pod == nil || len(pod.OwnerReferences) == 0 {
		return events.ObjectRef{}
	}
	ns := cmp.Or(strings.TrimSpace(pod.Namespace), strings.TrimSpace(fallbackNS))
	chosen := pod.OwnerReferences[0]
	for _, ref := range pod.OwnerReferences {
		if ref.Controller != nil && *ref.Controller && strings.TrimSpace(ref.Name) != "" {
			chosen = ref
			break
		}
	}
	if strings.TrimSpace(chosen.Name) == "" {
		return events.ObjectRef{}
	}
	return events.ObjectRef{
		APIVersion: chosen.APIVersion,
		Kind:       chosen.Kind,
		Namespace:  ns,
		Name:       chosen.Name,
		UID:        chosen.UID,
	}
}

func (c *Controller) emitHostNamespaceWorkloadWarningOnce(ctx context.Context, key, msg string, refs ...events.ObjectRef) {
	if !c.canEmitEvents() {
		return
	}
	if !c.allowRateLimitedWarning("host-ns-workload:"+key, 10*time.Minute) {
		return
	}
	c.log.Info("Skipping Hibernaut CR creation for workload using host namespaces", "workload", key, "reason", msg)
	c.emitEvent(ctx, corev1.EventTypeWarning, events.ReasonHostNamespaceUnsupported, msg, refs...)
}

func (c *Controller) markPreExistingHostNsHibernautBypassed(ctx context.Context, ns, smName, msg string) {
	if c == nil || c.dynClient == nil || strings.TrimSpace(ns) == "" || strings.TrimSpace(smName) == "" {
		return
	}
	sm, err := c.getHibernautReadOnly(ctx, ns, smName)
	if err != nil || sm == nil {
		return
	}
	curPhase, _, _ := unstructured.NestedString(sm.Object, "status", "phase")
	lastSnap, _, _ := unstructured.NestedString(sm.Object, "status", "lastSnapshotID")
	inProgSnap, _, _ := unstructured.NestedString(sm.Object, "status", "inProgressSnapshotID")
	if curPhase == "Bypassed" || strings.TrimSpace(lastSnap) != "" || strings.TrimSpace(inProgSnap) != "" {
		return
	}
	if curPhase != "" && curPhase != "Pending" {
		return
	}
	smCopy := sm.DeepCopy()
	status, _, _ := unstructured.NestedMap(smCopy.Object, "status")
	if status == nil {
		status = map[string]interface{}{}
	}
	status["phase"] = "Bypassed"
	status["message"] = msg
	status["lastTransitionTime"] = c.now().UTC().Format(time.RFC3339)
	_ = unstructured.SetNestedMap(smCopy.Object, status, "status")
	_, _ = c.dynClient.Resource(hibernautGVR).Namespace(ns).UpdateStatus(ctx, smCopy, metav1.UpdateOptions{})
}

func (c *Controller) emitStatefulSetPVCWarningOnce(ctx context.Context, key, msg string, refs ...events.ObjectRef) {
	if !c.canEmitEvents() {
		return
	}
	now := c.now()
	c.warnMu.Lock()
	if c.statefulSetPVCWarned == nil {
		c.statefulSetPVCWarned = make(map[string]time.Time)
	}
	if last, seen := c.statefulSetPVCWarned[key]; seen && now.Sub(last) < 10*time.Minute {
		c.warnMu.Unlock()
		return
	}
	c.statefulSetPVCWarned[key] = now
	c.warnMu.Unlock()

	c.log.Info("StatefulSet uses ReadWriteOnce PVC on Spot/preemptible nodes", "statefulSet", key, "warning", msg)
	c.emitEvent(ctx, corev1.EventTypeWarning, events.ReasonStatefulSetPVCWarning, msg, refs...)
}

func hasSingleWriterAccessMode(modes []corev1.PersistentVolumeAccessMode) bool {
	if len(modes) == 0 {
		return true
	}
	for _, m := range modes {
		if m == corev1.ReadWriteOnce || m == corev1.ReadWriteOncePod {
			return true
		}
	}
	return false
}

func (c *Controller) detectStatefulSetRWOPVCWarning(ctx context.Context, sts *appsv1.StatefulSet) string {
	if sts == nil {
		return ""
	}
	for i := range sts.Spec.VolumeClaimTemplates {
		vct := &sts.Spec.VolumeClaimTemplates[i]
		if hasSingleWriterAccessMode(vct.Spec.AccessModes) {
			return fmt.Sprintf(
				"StatefulSet %s/%s volumeClaimTemplate %q uses ReadWriteOnce/ReadWriteOncePod storage; GCE VolumeAttachment detach from a dead Spot VM can stall replacement Pod startup for up to 6 minutes",
				sts.Namespace, sts.Name, vct.Name,
			)
		}
	}
	if c != nil && c.clientset != nil {
		for i := range sts.Spec.Template.Spec.Volumes {
			v := &sts.Spec.Template.Spec.Volumes[i]
			if v.PersistentVolumeClaim == nil || strings.TrimSpace(v.PersistentVolumeClaim.ClaimName) == "" {
				continue
			}
			pvc, err := c.clientset.CoreV1().PersistentVolumeClaims(sts.Namespace).Get(ctx, strings.TrimSpace(v.PersistentVolumeClaim.ClaimName), metav1.GetOptions{})
			if err == nil && pvc != nil && hasSingleWriterAccessMode(pvc.Spec.AccessModes) {
				return fmt.Sprintf(
					"StatefulSet %s/%s PVC %q uses ReadWriteOnce/ReadWriteOncePod storage; GCE VolumeAttachment detach from a dead Spot VM can stall replacement Pod startup for up to 6 minutes",
					sts.Namespace, sts.Name, pvc.Name,
				)
			}
		}
	}
	return ""
}

func (c *Controller) detectPodSpecRWOPVCWarning(ctx context.Context, workloadKind, ns, workloadName string, podSpec *corev1.PodSpec) string {
	if c == nil || c.clientset == nil || podSpec == nil || ns == "" {
		return ""
	}
	for i := range podSpec.Volumes {
		v := &podSpec.Volumes[i]
		if v.PersistentVolumeClaim == nil || strings.TrimSpace(v.PersistentVolumeClaim.ClaimName) == "" {
			continue
		}
		claimName := strings.TrimSpace(v.PersistentVolumeClaim.ClaimName)
		pvc, err := c.clientset.CoreV1().PersistentVolumeClaims(ns).Get(ctx, claimName, metav1.GetOptions{})
		if err == nil && pvc != nil && hasSingleWriterAccessMode(pvc.Spec.AccessModes) {
			return fmt.Sprintf(
				"%s %s/%s mounts PVC %q with ReadWriteOnce/ReadWriteOncePod accessMode; GCE VolumeAttachment detach from a preempted Spot VM can delay replacement Pod attach by up to 6 minutes (prefer ReadWriteMany Filestore/GCS Fuse for cross-node warm restore)",
				workloadKind, ns, workloadName, pvc.Name,
			)
		}
	}
	return ""
}

func (c *Controller) emitRWOPVCAttachDelayWarningOnce(ctx context.Context, key, msg string, refs ...events.ObjectRef) {
	if !c.canEmitEvents() {
		return
	}
	now := c.now()
	c.warnMu.Lock()
	if c.rwoPVCWarned == nil {
		c.rwoPVCWarned = make(map[string]time.Time)
	}
	if last, seen := c.rwoPVCWarned[key]; seen && now.Sub(last) < 10*time.Minute {
		c.warnMu.Unlock()
		return
	}
	c.rwoPVCWarned[key] = now
	c.warnMu.Unlock()

	c.log.Info("Opted-in workload mounts ReadWriteOnce PVC on Spot/preemptible nodes", "workload", key, "warning", msg)
	c.emitEvent(ctx, corev1.EventTypeWarning, events.ReasonRWOPVCAttachDelayWarning, msg, refs...)
}

func listOptionalDynamicResource(ctx context.Context, dynClient dynamic.Interface, gvr schema.GroupVersionResource) (*unstructured.UnstructuredList, error) {
	return listOptionalDynamicResourceWithOptions(ctx, dynClient, gvr, metav1.ListOptions{ResourceVersion: "0"})
}

func listOptionalDynamicResourceWithOptions(ctx context.Context, dynClient dynamic.Interface, gvr schema.GroupVersionResource, opts metav1.ListOptions) (list *unstructured.UnstructuredList, err error) {
	if dynClient == nil {
		return nil, nil
	}
	defer func() {
		if r := recover(); r != nil {
			msg := fmt.Sprint(r)
			if strings.Contains(msg, "not registered") || strings.Contains(msg, "ListKind") || strings.Contains(msg, "register resource to list kind") {
				list = nil
				err = nil
				return
			}
			panic(r)
		}
	}()
	return dynClient.Resource(gvr).Namespace("").List(ctx, opts)
}

func defaultOwnerAPIVersionForKind(kind string) string {
	switch kind {
	case workload.KindJob:
		return "batch/v1"
	case workload.KindJobSet:
		return "jobset.x-k8s.io/v1alpha2"
	case workload.KindPyTorchJob:
		return "kubeflow.org/v1"
	case workload.KindStatefulSet, workload.KindDeployment:
		return "apps/v1"
	case workload.KindPod:
		return "v1"
	default:
		return ""
	}
}
