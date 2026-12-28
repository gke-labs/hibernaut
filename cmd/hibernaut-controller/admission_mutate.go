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
	"errors"
	"fmt"
	"maps"
	"net/http"
	"net/url"
	"os"
	"slices"
	"strconv"
	"strings"
	"time"

	"golang.org/x/sync/errgroup"
	admissionv1 "k8s.io/api/admission/v1"
	appsv1 "k8s.io/api/apps/v1"
	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/apimachinery/pkg/util/intstr"
	"k8s.io/client-go/dynamic"
	"k8s.io/utils/ptr"

	"github.com/ai-dynamo/snapshot/api/podcontract"
	"github.com/gke-labs/hibernaut/pkg/events"
	"github.com/gke-labs/hibernaut/pkg/gang"
	"github.com/gke-labs/hibernaut/pkg/gcsstore"
	"github.com/gke-labs/hibernaut/pkg/internalauth"
	"github.com/gke-labs/hibernaut/pkg/metrics"
	"github.com/gke-labs/hibernaut/pkg/workload"
)

func (c *Controller) mutatePod(ctx context.Context, req *admissionv1.AdmissionRequest) *admissionv1.AdmissionResponse {
	admissionDeadline := c.now().Add(c.effectiveAdmissionDeadlineBudget())
	var pod corev1.Pod
	if err := json.Unmarshal(req.Object.Raw, &pod); err != nil {
		return &admissionv1.AdmissionResponse{Allowed: true}
	}
	if pod.Labels[labelEnabled] != "true" {
		return &admissionv1.AdmissionResponse{Allowed: true}
	}
	isDryRun := req.DryRun != nil && *req.DryRun

	ns := req.Namespace
	if ns == "" {
		ns = pod.Namespace
	}
	if ns == "" {
		ns = "default"
	}
	pod.Namespace = ns

	if rejected, reason := rejectCustomerHibernautHostPath(&pod); rejected {
		c.log.Info("Rejected workload pod mounting prohibited Hibernaut hostPath", "namespace", ns, "pod", cmp.Or(pod.Name, pod.GenerateName), "reason", reason)
		return &admissionv1.AdmissionResponse{
			Allowed: false,
			Result: &metav1.Status{
				Status:  metav1.StatusFailure,
				Message: reason,
				Reason:  metav1.StatusReasonForbidden,
				Code:    http.StatusForbidden,
			},
		}
	}

	hadIncomingAnnotations := pod.Annotations != nil
	isCreateOp := req.Operation == "" || req.Operation == admissionv1.Create
	var wasInjectedPass1, wasEntrypointOnlyPass1 bool
	if isCreateOp {
		wasInjectedPass1, wasEntrypointOnlyPass1 = c.verifyPass1ReinvocationOnCreate(ctx, &pod, ns)
	} else {
		wasInjectedPass1 = pod.Annotations != nil && pod.Annotations["hibernaut.gke.io/injected"] == "true"
		wasEntrypointOnlyPass1 = pod.Annotations != nil && pod.Annotations["hibernaut.gke.io/entrypoint-container"] == "true"
	}
	rawGangShape := captureGangRawPodShape(&pod)
	rayPass1 := rayPass1State{slot: -1}
	if wasInjectedPass1 {
		if c.multiNodeRayConfigured() {
			rayPass1 = captureRayPass1State(&pod)
		}
		c.stripPass1GangSpecMutations(&pod)
		stripPass1HibernautSpecMutations(&pod, wasEntrypointOnlyPass1)
		restoreRayPass1Command(&pod, rayPass1)
	}
	var userSuppliedSnapshotBucket string
	var pass1UploadBucket string
	if isCreateOp {
		if !wasInjectedPass1 && pod.Annotations != nil {
			userSuppliedSnapshotBucket = strings.TrimSpace(pod.Annotations[annSnapshotBucket])
		} else if wasInjectedPass1 && pod.Annotations != nil {
			pass1UploadBucket = strings.TrimSpace(pod.Annotations[workload.AnnotationUploadBucket])
		}
		pod.Annotations = c.sanitizeIncomingPodAnnotationsOnCreate(pod.Annotations)
	}

	if pod.Spec.HostNetwork || pod.Spec.HostPID || pod.Spec.HostIPC {
		hostNsReason := "Pod uses host namespaces (hostNetwork, hostPID, or hostIPC), which CRIU cannot checkpoint or restore safely; bypassing Hibernaut mutation"
		if !isDryRun {
			recordWebhookBypassed(events.ReasonHostNamespaceUnsupported)
			if c.canEmitEvents() {
				ownerRef := resolvePodPrimaryOwnerObjectRef(&pod, ns)
				warnKey := fmt.Sprintf("host-ns:%s/%s/%s", ns, cmp.Or(ownerRef.Kind, "Pod"), cmp.Or(ownerRef.Name, pod.GenerateName, pod.Name, "pod"))
				if c.allowRateLimitedWarning(warnKey, 10*time.Minute) {
					var refs []events.ObjectRef
					if pod.Name != "" {
						refs = append(refs, events.RefFromPod(&pod))
					} else if ownerRef.Name != "" {
						refs = append(refs, ownerRef)
					}
					c.emitEvent(ctx, corev1.EventTypeWarning, events.ReasonHostNamespaceUnsupported, hostNsReason, refs...)
				}
			}
		}
		return c.buildSanitizedBypassAdmissionResponseWithGang(&pod, hadIncomingAnnotations, wasInjectedPass1, rawGangShape.hadAliases && rawGangShape.hadGangStamp, rawGangShape.hadGates && rawGangShape.hadGangStamp, hostNsReason)
	}

	if isSlurm, detail := workload.IsSlurmPod(&pod); isSlurm {
		slurmWarn := fmt.Sprintf("Slurm / Slinky / K8s Bridge pods (%s) are not supported in GKE Hibernaut; pod admitted unmutated", detail)
		if !isDryRun {
			recordWebhookBypassed("slurm_unsupported")
			if c.canEmitEvents() {
				ownerRef := resolvePodPrimaryOwnerObjectRef(&pod, ns)
				warnKey := fmt.Sprintf("slurm-unsup:%s/%s/%s", ns, cmp.Or(ownerRef.Kind, "Pod"), cmp.Or(ownerRef.Name, pod.Name, pod.GenerateName, "pod"))
				if c.allowRateLimitedWarning(warnKey, 10*time.Minute) {
					var refs []events.ObjectRef
					if pod.Name != "" {
						refs = append(refs, events.RefFromPod(&pod))
					}
					if ownerRef.Name != "" {
						refs = append(refs, ownerRef)
					}
					c.emitEvent(ctx, corev1.EventTypeWarning, events.ReasonSlurmUnsupported, slurmWarn, refs...)
				}
			}
		}
		if isDryRun && !wasInjectedPass1 {
			return &admissionv1.AdmissionResponse{Allowed: true, Warnings: []string{slurmWarn}}
		}
		return c.buildSanitizedBypassAdmissionResponseWithGang(&pod, hadIncomingAnnotations, wasInjectedPass1, rawGangShape.hadAliases && rawGangShape.hadGangStamp, rawGangShape.hadGates && rawGangShape.hadGangStamp, slurmWarn)
	}

	allowRayTmp, rayTmpErr := c.isOptedInMultiNodeRayPodCandidate(ctx, &pod)
	var isSecBypass bool
	var secWarn string
	if allowRayTmp {
		isSecBypass, secWarn = workload.PodRequiresSecurityBypassAllowingRayTmp(&pod)
		if !isSecBypass && !wasInjectedPass1 {
			isSecBypass, secWarn = workload.PodHasReservedHibernautMountOrVolumeAllowingRayTmp(&pod)
		}
	} else {
		isSecBypass, secWarn = workload.PodRequiresSecurityBypass(&pod)
		if !isSecBypass && !wasInjectedPass1 {
			isSecBypass, secWarn = workload.PodHasReservedHibernautMountOrVolume(&pod)
		}
	}
	if isSecBypass {
		if !allowRayTmp && rayTmpErr != nil && !apierrors.IsNotFound(rayTmpErr) && !meta.IsNoMatchError(rayTmpErr) {
			stillBypass, _ := workload.PodRequiresSecurityBypassAllowingRayTmp(&pod)
			if !stillBypass && !wasInjectedPass1 {
				stillBypass, _ = workload.PodHasReservedHibernautMountOrVolumeAllowingRayTmp(&pod)
			}
			if !stillBypass {
				return &admissionv1.AdmissionResponse{
					Allowed: false,
					Result: &metav1.Status{
						Status:  metav1.StatusFailure,
						Message: fmt.Sprintf("failed to resolve Ray gang opt-in before evaluating /tmp/ray mount: %v", rayTmpErr),
						Reason:  metav1.StatusReasonInternalError,
						Code:    http.StatusInternalServerError,
					},
				}
			}
		}
		if !isDryRun {
			recordWebhookBypassed("privileged_unsupported")
			if c.canEmitEvents() {
				ownerRef := resolvePodPrimaryOwnerObjectRef(&pod, ns)
				warnKey := fmt.Sprintf("priv-unsup:%s/%s/%s", ns, cmp.Or(ownerRef.Kind, "Pod"), cmp.Or(ownerRef.Name, pod.Name, pod.GenerateName, "pod"))
				if c.allowRateLimitedWarning(warnKey, 10*time.Minute) {
					var refs []events.ObjectRef
					if pod.Name != "" {
						refs = append(refs, events.RefFromPod(&pod))
					}
					if ownerRef.Name != "" {
						refs = append(refs, ownerRef)
					}
					c.emitEvent(ctx, corev1.EventTypeWarning, events.ReasonPrivilegedUnsupported, secWarn, refs...)
				}
			}
		}
		if isDryRun && !wasInjectedPass1 {
			return &admissionv1.AdmissionResponse{Allowed: true, Warnings: []string{secWarn}}
		}
		return c.buildSanitizedBypassAdmissionResponseWithGang(&pod, hadIncomingAnnotations, wasInjectedPass1, rawGangShape.hadAliases && rawGangShape.hadGangStamp, rawGangShape.hadGates && rawGangShape.hadGangStamp, secWarn)
	}

	if unsupRC, rcWarn := workload.PodHasUnsupportedRuntimeClass(&pod, c.allowedRuntimeClasses); unsupRC {
		if !isDryRun {
			recordWebhookBypassed(workload.EventReasonRuntimeClassUnsupported)
			if c.canEmitEvents() {
				ownerRef := resolvePodPrimaryOwnerObjectRef(&pod, ns)
				warnKey := fmt.Sprintf("rc-unsup:%s/%s/%s", ns, cmp.Or(ownerRef.Kind, "Pod"), cmp.Or(ownerRef.Name, pod.Name, pod.GenerateName, "pod"))
				if c.allowRateLimitedWarning(warnKey, 10*time.Minute) {
					var refs []events.ObjectRef
					if pod.Name != "" {
						refs = append(refs, events.RefFromPod(&pod))
					}
					if ownerRef.Name != "" {
						refs = append(refs, ownerRef)
					}
					c.emitEvent(ctx, corev1.EventTypeWarning, workload.EventReasonRuntimeClassUnsupported, rcWarn, refs...)
				}
			}
		}
		if isDryRun && !wasInjectedPass1 {
			return &admissionv1.AdmissionResponse{Allowed: true, Warnings: []string{rcWarn}}
		}
		return c.buildSanitizedBypassAdmissionResponseWithGang(&pod, hadIncomingAnnotations, wasInjectedPass1, rawGangShape.hadAliases && rawGangShape.hadGangStamp, rawGangShape.hadGates && rawGangShape.hadGangStamp, rcWarn)
	}

	if workload.PodRequestsTPUs(&pod) {
		tpuWarn := "Pod requests google.com/tpu accelerator resources, which are not supported by Hibernaut; bypassing Hibernaut mutation"
		if !isDryRun {
			recordWebhookBypassed(workload.EventReasonTPUUnsupported)
			if c.canEmitEvents() {
				ownerRef := resolvePodPrimaryOwnerObjectRef(&pod, ns)
				warnKey := fmt.Sprintf("tpu-unsup:%s/%s/%s", ns, cmp.Or(ownerRef.Kind, "Pod"), cmp.Or(ownerRef.Name, pod.Name, pod.GenerateName, "pod"))
				if c.allowRateLimitedWarning(warnKey, 10*time.Minute) {
					var refs []events.ObjectRef
					if pod.Name != "" {
						refs = append(refs, events.RefFromPod(&pod))
					}
					if ownerRef.Name != "" {
						refs = append(refs, ownerRef)
					}
					c.emitEvent(ctx, corev1.EventTypeWarning, workload.EventReasonTPUUnsupported, tpuWarn, refs...)
				}
			}
		}
		if isDryRun && !wasInjectedPass1 {
			return &admissionv1.AdmissionResponse{Allowed: true, Warnings: []string{tpuWarn}}
		}
		return c.buildSanitizedBypassAdmissionResponseWithGang(&pod, hadIncomingAnnotations, wasInjectedPass1, rawGangShape.hadAliases && rawGangShape.hadGangStamp, rawGangShape.hadGates && rawGangShape.hadGangStamp, tpuWarn)
	}

	if usesRDMA, rdmaDetail := workload.PodUsesRDMA(&pod); usesRDMA {
		rdmaWarn := fmt.Sprintf("Pod uses RDMA / InfiniBand devices or GKE RDMA network configuration (%s), which CRIU cannot checkpoint or restore safely; bypassing Hibernaut mutation", rdmaDetail)
		if !isDryRun {
			recordWebhookBypassed(workload.EventReasonRDMAUnsupported)
			if c.canEmitEvents() {
				ownerRef := resolvePodPrimaryOwnerObjectRef(&pod, ns)
				warnKey := fmt.Sprintf("rdma-unsup:%s/%s/%s", ns, cmp.Or(ownerRef.Kind, "Pod"), cmp.Or(ownerRef.Name, pod.Name, pod.GenerateName, "pod"))
				if c.allowRateLimitedWarning(warnKey, 10*time.Minute) {
					var refs []events.ObjectRef
					if pod.Name != "" {
						refs = append(refs, events.RefFromPod(&pod))
					}
					if ownerRef.Name != "" {
						refs = append(refs, ownerRef)
					}
					c.emitEvent(ctx, corev1.EventTypeWarning, workload.EventReasonRDMAUnsupported, rdmaWarn, refs...)
				}
			}
		}
		if isDryRun && !wasInjectedPass1 {
			return &admissionv1.AdmissionResponse{Allowed: true, Warnings: []string{rdmaWarn}}
		}
		return c.buildSanitizedBypassAdmissionResponseWithGang(&pod, hadIncomingAnnotations, wasInjectedPass1, rawGangShape.hadAliases && rawGangShape.hadGangStamp, rawGangShape.hadGates && rawGangShape.hadGangStamp, rdmaWarn)
	}

	isRayMemberCandidate := c.multiNodeRayConfigured() && workload.IsRayClusterMemberPod(&pod)
	if !isRayMemberCandidate {
		if isRay, rayWarn, rayOwnerRef := c.detectRayPod(ctx, &pod, ns); isRay {
			if c.isOptedInKueueRayJobSubmitterPod(ctx, &pod, ns) {
				if isDryRun && !wasInjectedPass1 {
					return &admissionv1.AdmissionResponse{Allowed: true}
				}
				return c.buildSanitizedBypassAdmissionResponseWithGang(&pod, hadIncomingAnnotations, wasInjectedPass1, rawGangShape.hadAliases && rawGangShape.hadGangStamp, rawGangShape.hadGates && rawGangShape.hadGangStamp, "")
			}
			if !isDryRun {
				recordWebhookBypassed(workload.EventReasonRayUnsupported)
				if c.canEmitEvents() {
					warnKey := fmt.Sprintf("ray-unsup:%s/%s/%s", ns, cmp.Or(rayOwnerRef.Kind, "Pod"), cmp.Or(rayOwnerRef.Name, pod.Name, pod.GenerateName, "pod"))
					if c.allowRateLimitedWarning(warnKey, 10*time.Minute) {
						var refs []events.ObjectRef
						if pod.Name != "" {
							refs = append(refs, events.RefFromPod(&pod))
						}
						if rayOwnerRef.Name != "" {
							refs = append(refs, rayOwnerRef)
						}
						c.emitEvent(ctx, corev1.EventTypeWarning, workload.EventReasonRayUnsupported, rayWarn, refs...)
					}
				}
			}
			if isDryRun && !wasInjectedPass1 {
				return &admissionv1.AdmissionResponse{Allowed: true, Warnings: []string{rayWarn}}
			}
			return c.buildSanitizedBypassAdmissionResponseWithGang(&pod, hadIncomingAnnotations, wasInjectedPass1, rawGangShape.hadAliases && rawGangShape.hadGangStamp, rawGangShape.hadGates && rawGangShape.hadGangStamp, rayWarn)
		}
	}

	target, hasTarget, deployObj, deployRejectName, deployRejectReason := c.resolvePodTargetForAdmission(ctx, &pod)
	if isRayMemberCandidate {
		target, hasTarget = workload.Target{}, false
	}
	var gangCtx *gangAdmissionContext
	var zeroRaySpec *gang.Spec
	var gangDecline *gang.Decline
	var gangDeclineEmitted bool
	if hasTarget || (c.multiNodeConfigured() && strings.TrimSpace(pod.Labels[workload.LabelLWSName]) != "") || isRayMemberCandidate {
		var gangErr error
		gangCtx, gangDecline, gangDeclineEmitted, gangErr = c.gangValidateOptInDetailed(ctx, &pod, rawGangShape, isDryRun)
		if gangErr != nil {
			return &admissionv1.AdmissionResponse{
				Allowed: false,
				Result: &metav1.Status{
					Status:  metav1.StatusFailure,
					Message: gangErr.Error(),
					Reason:  metav1.StatusReasonInternalError,
					Code:    http.StatusInternalServerError,
				},
			}
		}
		if !hasTarget && gangCtx != nil && gangCtx.spec != nil && gangCtx.spec.RootKind == workload.KindLWS {
			target, hasTarget = workload.ResolveMultiNodeLWSPodTarget(&pod)
		}
		if isRayMemberCandidate && gangCtx == nil {
			if gangDecline == nil {
				var zeroRayErr error
				zeroRaySpec, gangDecline, zeroRayErr = c.validateZeroWorkerRayHeadAdmission(ctx, &pod, isDryRun)
				if zeroRayErr != nil {
					return &admissionv1.AdmissionResponse{
						Allowed: false,
						Result: &metav1.Status{
							Status:  metav1.StatusFailure,
							Message: zeroRayErr.Error(),
							Reason:  metav1.StatusReasonInternalError,
							Code:    http.StatusInternalServerError,
						},
					}
				}
				if zeroRaySpec != nil {
					if pod.Annotations == nil {
						pod.Annotations = make(map[string]string, 2)
					}
					pod.Annotations[gang.AnnGangSlot] = workload.FormatRayGangSlotAnnotation(zeroRaySpec.RootKind, zeroRaySpec.RootName, workload.RayHeadGroupName, 0)
					explicitKey := workload.ExplicitWorkloadKey(
						mergeStringMaps(zeroRaySpec.RootLabels, mergeStringMaps(zeroRaySpec.TemplateLabels, pod.Labels)),
						mergeStringMaps(zeroRaySpec.RootAnnotations, mergeStringMaps(zeroRaySpec.TemplateAnnotations, pod.Annotations)),
					)
					target = workload.BuildMultiNodeRayPodTarget(zeroRaySpec.Namespace, zeroRaySpec.RootKind, zeroRaySpec.RootName, workload.RayHeadGroupName, 0, explicitKey)
					hasTarget = true
				}
			}
			if zeroRaySpec == nil && gangDecline != nil {
				if !isDryRun && !gangDecline.NonMember {
					evReason := cmp.Or(gangDecline.Reason, workload.EventReasonRayUnsupported)
					recordWebhookBypassed(evReason)
					if !gangDeclineEmitted && c.canEmitEvents() {
						var refs []events.ObjectRef
						if ownerRef := resolvePodPrimaryOwnerObjectRef(&pod, ns); ownerRef.Name != "" {
							refs = append(refs, ownerRef)
						}
						if pod.Name != "" {
							refs = append(refs, events.RefFromPod(&pod))
						}
						c.emitEvent(ctx, corev1.EventTypeWarning, evReason, gangDecline.Message, refs...)
					}
				}
				if isDryRun && !wasInjectedPass1 {
					return &admissionv1.AdmissionResponse{Allowed: true, Warnings: []string{gangDecline.Message}}
				}
				return c.buildSanitizedBypassAdmissionResponseWithGang(&pod, hadIncomingAnnotations, wasInjectedPass1, rawGangShape.hadAliases && rawGangShape.hadGangStamp, rawGangShape.hadGates && rawGangShape.hadGangStamp, gangDecline.Message)
			}
			if zeroRaySpec == nil {
				if _, rayWarn, rayOwnerRef := c.detectRayPod(ctx, &pod, ns); rayWarn != "" {
					if !isDryRun {
						recordWebhookBypassed(workload.EventReasonRayUnsupported)
						if c.canEmitEvents() {
							warnKey := fmt.Sprintf("ray-unsup:%s/%s/%s", ns, cmp.Or(rayOwnerRef.Kind, "Pod"), cmp.Or(rayOwnerRef.Name, pod.Name, pod.GenerateName, "pod"))
							if c.allowRateLimitedWarning(warnKey, 10*time.Minute) {
								var refs []events.ObjectRef
								if pod.Name != "" {
									refs = append(refs, events.RefFromPod(&pod))
								}
								if rayOwnerRef.Name != "" {
									refs = append(refs, rayOwnerRef)
								}
								c.emitEvent(ctx, corev1.EventTypeWarning, workload.EventReasonRayUnsupported, rayWarn, refs...)
							}
						}
					}
					if isDryRun && !wasInjectedPass1 {
						return &admissionv1.AdmissionResponse{Allowed: true, Warnings: []string{rayWarn}}
					}
					return c.buildSanitizedBypassAdmissionResponseWithGang(&pod, hadIncomingAnnotations, wasInjectedPass1, rawGangShape.hadAliases && rawGangShape.hadGangStamp, rawGangShape.hadGates && rawGangShape.hadGangStamp, rayWarn)
				}
			}
		}
	}
	if gangCtx == nil {
		if isMulti, reason, ownerRef := c.detectMultiPodDistributedWorkload(ctx, &pod, target, hasTarget); isMulti {
			if gangDecline != nil && !gangDecline.NonMember {
				if !isDryRun {
					evReason := cmp.Or(gangDecline.Reason, events.ReasonMultiNodeUnsupported)
					recordWebhookBypassed(evReason)
					if !gangDeclineEmitted && c.canEmitEvents() {
						var refs []events.ObjectRef
						if ownerRef.Name != "" {
							refs = append(refs, ownerRef)
						} else if pRef := resolvePodPrimaryOwnerObjectRef(&pod, ns); pRef.Name != "" {
							refs = append(refs, pRef)
						}
						if pod.Name != "" {
							refs = append(refs, events.RefFromPod(&pod))
						}
						c.emitEvent(ctx, corev1.EventTypeWarning, evReason, gangDecline.Message, refs...)
					}
				}
				if isDryRun && !wasInjectedPass1 {
					return &admissionv1.AdmissionResponse{Allowed: true, Warnings: []string{gangDecline.Message}}
				}
				return c.buildSanitizedBypassAdmissionResponseWithGang(&pod, hadIncomingAnnotations, wasInjectedPass1, rawGangShape.hadAliases && rawGangShape.hadGangStamp, rawGangShape.hadGates && rawGangShape.hadGangStamp, gangDecline.Message)
			}
			if !isDryRun {
				recordWebhookBypassed(events.ReasonMultiNodeUnsupported)
				warnKey := fmt.Sprintf("%s/%s/%s", ns, cmp.Or(target.WorkloadKind, "Pod"), cmp.Or(target.WorkloadName, pod.GenerateName, pod.Name))
				var refs []events.ObjectRef
				if ownerRef.Name != "" {
					refs = append(refs, ownerRef)
				} else if pRef := resolvePodPrimaryOwnerObjectRef(&pod, ns); pRef.Name != "" {
					refs = append(refs, pRef)
				}
				if pod.Name != "" {
					refs = append(refs, events.RefFromPod(&pod))
				}
				c.emitMultiNodeWarningOnce(ctx, warnKey, reason, refs...)
			}
			return c.buildSanitizedBypassAdmissionResponseWithGang(&pod, hadIncomingAnnotations, wasInjectedPass1, rawGangShape.hadAliases && rawGangShape.hadGangStamp, rawGangShape.hadGates && rawGangShape.hadGangStamp, reason)
		}
		if c.multiNodeConfigured() && gangDecline != nil && !gangDecline.NonMember && gangDecline.Reason == gang.ReasonConfigConflict {
			if !isDryRun {
				recordWebhookBypassed(gang.ReasonConfigConflict)
				if !gangDeclineEmitted && c.canEmitEvents() {
					var refs []events.ObjectRef
					if pRef := resolvePodPrimaryOwnerObjectRef(&pod, ns); pRef.Name != "" {
						refs = append(refs, pRef)
					}
					if pod.Name != "" {
						refs = append(refs, events.RefFromPod(&pod))
					}
					c.emitEvent(ctx, corev1.EventTypeWarning, gang.ReasonConfigConflict, gangDecline.Message, refs...)
				}
			}
			if isDryRun && !wasInjectedPass1 {
				return &admissionv1.AdmissionResponse{Allowed: true, Warnings: []string{gangDecline.Message}}
			}
			return c.buildSanitizedBypassAdmissionResponseWithGang(&pod, hadIncomingAnnotations, wasInjectedPass1, rawGangShape.hadAliases && rawGangShape.hadGangStamp, rawGangShape.hadGates && rawGangShape.hadGangStamp, gangDecline.Message)
		}
	}
	if !hasTarget && !(gangCtx != nil && gangCtx.spec != nil && gangCtx.spec.IsRay()) {
		// Unsupported owners (Deployment/ReplicaSet, DaemonSet,
		// un-opted-in StatefulSet, bare Pod without workload-key) are admitted cleanly with
		// hibernaut.gke.io/bypassed="true" and stripped restore annotations so multiple replicas
		// never collide on a single Hibernaut CR and hibernaut-agent never touches them.
		_, ownerKind, ownerName, reason := workload.DetectUnsupportedPodOwner(&pod)
		if deployRejectReason != "" {
			ownerKind = workload.KindDeployment
			ownerName = cmp.Or(deployRejectName, ownerName)
			reason = deployRejectReason
		}
		if reason == "" {
			reason = "Pod owner is not supported by Hibernaut; bypassing Hibernaut mutation"
		}
		if !isDryRun {
			recordWebhookBypassed(events.ReasonUnsupportedWorkload)
			warnKey := fmt.Sprintf("%s/%s/%s", ns, cmp.Or(ownerKind, "Pod"), cmp.Or(ownerName, pod.GenerateName, pod.Name))
			var refs []events.ObjectRef
			if deployObj != nil {
				refs = append(refs, events.ObjectRef{
					APIVersion: "apps/v1",
					Kind:       workload.KindDeployment,
					Namespace:  ns,
					Name:       deployObj.Name,
					UID:        deployObj.UID,
				})
			}
			if pod.Name != "" {
				refs = append(refs, events.RefFromPod(&pod))
			}
			if deployObj != nil && deployRejectReason != "" {
				c.invalidateDeploymentSnapshotsOnIneligibleBypass(ctx, ns, deployObj, deployRejectReason)
			}
			c.emitUnsupportedWorkloadWarningOnce(ctx, warnKey, reason, refs...)
		}
		return c.buildSanitizedBypassAdmissionResponseWithGang(&pod, hadIncomingAnnotations, wasInjectedPass1, rawGangShape.hadAliases && rawGangShape.hadGangStamp, rawGangShape.hadGates && rawGangShape.hadGangStamp, reason)
	}
	containerName := ""
	if len(pod.Spec.Containers) > 0 && strings.TrimSpace(pod.Spec.Containers[0].Name) != "" {
		containerName = strings.TrimSpace(pod.Spec.Containers[0].Name)
	}

	// CuInterpose is enabled whenever nvidia.com/gpu >= 1; 0-GPU/0-TPU Pods require an active
	// CPU agent selector plus either a Ready non-GPU/non-TPU node in the informer cache or a
	// verified strictly CPU-only ComputeClass with nodePoolAutoCreation.enabled=true.
	cuInterpose := workload.PodRequestsGPUs(&pod)
	var verifiedCPUCC bool
	var effectiveCPUSelector map[string]string
	var cpuNeedsContinuationCheck bool
	var cpuBypassReason string
	isRayGang := gangCtx != nil && gangCtx.spec != nil && gangCtx.spec.IsRay()
	if isRayGang {
		if cpuBypass, cpuReason, cpuErr := c.gangValidateRayWholeGangCPUHead(ctx, gangCtx); cpuErr != nil {
			return &admissionv1.AdmissionResponse{
				Allowed: false,
				Result: &metav1.Status{
					Status:  metav1.StatusFailure,
					Message: cpuErr.Error(),
					Reason:  metav1.StatusReasonInternalError,
					Code:    http.StatusInternalServerError,
				},
			}
		} else if cpuBypass {
			return c.respondCPUOnlyAdmissionBypass(ctx, &pod, ns, target, hadIncomingAnnotations, wasInjectedPass1, rawGangShape, isDryRun, cpuReason)
		}
	}
	if !cuInterpose {
		var cpuAllowed bool
		var cpuStaticBypass bool
		cpuAllowed, verifiedCPUCC, cpuStaticBypass, effectiveCPUSelector, cpuBypassReason = c.evaluateCPUOnlyPodAdmissionDetailed(ctx, &pod)
		if !cpuAllowed && cpuStaticBypass {
			return c.respondCPUOnlyAdmissionBypass(ctx, &pod, ns, target, hadIncomingAnnotations, wasInjectedPass1, rawGangShape, isDryRun, cpuBypassReason)
		}
		if !cpuAllowed && !isRayGang {
			cpuNeedsContinuationCheck = true
		}
	}
	checkAgentNodeSelectorConflict := func() *admissionv1.AdmissionResponse {
		if !cuInterpose || len(c.agentNodeSelector) == 0 || pod.Spec.NodeSelector == nil {
			return nil
		}
		for k, reqVal := range c.agentNodeSelector {
			if existingVal, exists := pod.Spec.NodeSelector[k]; exists && existingVal != reqVal {
				msg := fmt.Sprintf("Pod nodeSelector %s=%q conflicts with Hibernaut agent.nodeSelector %s=%q", k, existingVal, k, reqVal)
				return &admissionv1.AdmissionResponse{
					Allowed: false,
					Result: &metav1.Status{
						Status:  metav1.StatusFailure,
						Message: msg,
						Reason:  metav1.StatusReasonForbidden,
						Code:    http.StatusForbidden,
					},
				}
			}
		}
		return nil
	}
	// For gang Pods, reject conflicting agent.nodeSelector before allocating Ray slots
	// or committing gang admission so a denied Pod never leaves reserved gang state
	// behind. Non-gang Pods keep the check below so earlier bypasses stay unchanged.
	if gangCtx != nil {
		if resp := checkAgentNodeSelectorConflict(); resp != nil {
			return resp
		}
	}
	if isRayGang {
		rayTarget, slotErr := c.gangAllocateRaySlot(ctx, gangCtx, &pod, rayPass1, wasInjectedPass1, isDryRun)
		if slotErr != nil {
			var decErr *raySlotDeclineError
			if errors.As(slotErr, &decErr) {
				c.emitGangEvent(ctx, &pod, gangCtx.spec, decErr.reason, decErr.message, isDryRun)
				if isDryRun && !wasInjectedPass1 {
					return &admissionv1.AdmissionResponse{Allowed: true, Warnings: []string{decErr.message}}
				}
				return c.buildSanitizedBypassAdmissionResponseWithGang(&pod, hadIncomingAnnotations, wasInjectedPass1, rawGangShape.hadAliases && rawGangShape.hadGangStamp, rawGangShape.hadGates && rawGangShape.hadGangStamp, decErr.message)
			}
			reason, code := gangAdmissionErrorStatus(slotErr)
			var errWarnings []string
			var conflictErr *gangConflictAdmissionError
			if errors.As(slotErr, &conflictErr) {
				errWarnings = []string{conflictErr.Error()}
			}
			return &admissionv1.AdmissionResponse{
				Allowed:  false,
				Warnings: errWarnings,
				Result: &metav1.Status{
					Status:  metav1.StatusFailure,
					Message: slotErr.Error(),
					Reason:  reason,
					Code:    code,
				},
			}
		}
		target = rayTarget
		hasTarget = true
	}

	whDyn := c.webhookDynamicClient()
	var preExistingSM *unstructured.Unstructured
	if whDyn != nil {
		existing, gErr := whDyn.Resource(hibernautGVR).Namespace(ns).Get(ctx, target.HibernautName, metav1.GetOptions{})
		if gErr != nil && !apierrors.IsNotFound(gErr) {
			return &admissionv1.AdmissionResponse{
				Allowed: false,
				Result: &metav1.Status{
					Status:  metav1.StatusFailure,
					Message: fmt.Sprintf("failed to inspect companion Hibernaut %s/%s: %v", ns, target.HibernautName, gErr),
					Reason:  metav1.StatusReasonInternalError,
					Code:    http.StatusInternalServerError,
				},
			}
		}
		if gErr == nil {
			preExistingSM = existing
		}
	}

	respondCollision := func(p *corev1.Pod, collidingPodName, colReason string) *admissionv1.AdmissionResponse {
		if target.WorkloadKind == workload.KindDeployment && deployObj != nil && deployObj.UID != "" {
			if incomingHash := strings.TrimSpace(p.Labels[workload.LabelPodTemplateHash]); incomingHash != "" {
				var cp *corev1.Pod
				if collidingPodName != "" {
					cp = c.getCachedOrLivePodForCollision(ctx, ns, collidingPodName)
				}
				if c.podOwnedByDeploymentUID(ctx, ns, cp, deployObj.UID) {
					storedHash := ""
					if preExistingSM != nil && preExistingSM.Object != nil {
						storedHash, _, _ = unstructured.NestedString(preExistingSM.Object, "status", "templateHash")
						storedHash = strings.TrimSpace(storedHash)
					}
					collidingHash := ""
					if cp.Labels != nil {
						collidingHash = strings.TrimSpace(cp.Labels[workload.LabelPodTemplateHash])
					}
					if (storedHash != "" && storedHash != incomingHash) || (collidingHash != "" && collidingHash != incomingHash) {
						return &admissionv1.AdmissionResponse{
							Allowed: false,
							Result: &metav1.Status{
								Status:  metav1.StatusFailure,
								Message: fmt.Sprintf("Deployment rollout Pod %s/%s (templateHash=%s) is waiting for prior revision Pod %s/%s to terminate; retry admission", ns, cmp.Or(p.Name, p.GenerateName), incomingHash, ns, collidingPodName),
								Reason:  metav1.StatusReasonInternalError,
								Code:    http.StatusInternalServerError,
							},
						}
					}
				}
			}
		}
		if !isDryRun {
			recordWebhookBypassed(workload.EventReasonWorkloadKeyCollision)
			if c.canEmitEvents() {
				warnKey := fmt.Sprintf("key-collision:%s/%s/%s", ns, target.HibernautName, cmp.Or(p.Name, p.GenerateName, collidingPodName))
				if c.allowRateLimitedWarning(warnKey, 5*time.Minute) {
					refs := []events.ObjectRef{
						{APIVersion: "hibernaut.gke.io/v1alpha1", Kind: "Hibernaut", Namespace: ns, Name: target.HibernautName},
					}
					if p.Name != "" {
						refs = append(refs, events.RefFromPod(p))
					}
					if ownerRef := resolvePodPrimaryOwnerObjectRef(p, ns); ownerRef.Name != "" {
						refs = append(refs, ownerRef)
					}
					c.emitEvent(ctx, corev1.EventTypeWarning, workload.EventReasonWorkloadKeyCollision, colReason, refs...)
				}
			}
		}
		if isDryRun && !wasInjectedPass1 {
			return &admissionv1.AdmissionResponse{Allowed: true, Warnings: []string{colReason}}
		}
		return c.buildSanitizedBypassAdmissionResponseWithGang(p, hadIncomingAnnotations, wasInjectedPass1, rawGangShape.hadAliases && rawGangShape.hadGangStamp, rawGangShape.hadGates && rawGangShape.hadGangStamp, colReason)
	}

	// Layer 1 WorkloadKeyCollision guard: query podByMigrationIndex for any active non-terminal
	// Pod already bound to target.HibernautName without a distinct replica-index, exempting
	// only the source Pod of preExistingSM during a bounded deferred-kill handoff window.
	colliding, collidingPodName, colReason, exemptedCollisionPods := c.detectWorkloadKeyCollisionAtAdmissionDetailed(ctx, ns, target.HibernautName, &pod, preExistingSM)
	if colliding {
		return respondCollision(&pod, collidingPodName, colReason)
	}
	var bypassPod *corev1.Pod
	if len(exemptedCollisionPods) > 0 {
		bypassPod = pod.DeepCopy()
	}

	var restoreTarget, restoreBucket, uploadBucketOverride, preemptedNode, currentNode, fallbackPolicy string
	var pendingRollback *implicitRollbackSwitch
	var restoreInterruptions int64
	var failedRestoreNodes, incompatibleRestoreNodes, incompatibleAccelerators []string
	var rawHostFaultNodes []interface{}
	var antiAffinityRelaxed bool
	var smObj *unstructured.Unstructured
	var smAnns map[string]string
	if hasTarget {
		if !isDryRun {
			c.clearHydrationBackoff(ns + "/" + target.HibernautName)
		}
		var dryRunSM *unstructured.Unstructured
		if _, recreatedPre, spoofReason, oErr := c.evaluateHibernautWorkloadOwnerMatchWithDeploy(ctx, preExistingSM, target, &pod, deployObj); oErr != nil {
			return &admissionv1.AdmissionResponse{
				Allowed: false,
				Result: &metav1.Status{
					Status:  metav1.StatusFailure,
					Message: fmt.Sprintf("failed to verify workload owner chain: %v", oErr),
					Reason:  metav1.StatusReasonInternalError,
					Code:    http.StatusInternalServerError,
				},
			}
		} else if spoofReason != "" {
			if !isDryRun {
				warnKey := fmt.Sprintf("%s/%s/%s", ns, cmp.Or(target.WorkloadKind, "Pod"), cmp.Or(target.WorkloadName, pod.GenerateName, pod.Name))
				var refs []events.ObjectRef
				if pod.Name != "" {
					refs = append(refs, events.RefFromPod(&pod))
				}
				c.emitUnsupportedWorkloadWarningOnce(ctx, warnKey, spoofReason, refs...)
			}
			return c.buildSanitizedBypassAdmissionResponseWithGang(&pod, hadIncomingAnnotations, wasInjectedPass1, rawGangShape.hadAliases && rawGangShape.hadGangStamp, rawGangShape.hadGates && rawGangShape.hadGangStamp, spoofReason)
		} else if preExistingSM != nil && !recreatedPre && preExistingSM.GetDeletionTimestamp() == nil {
			if cpuNeedsContinuationCheck && !hibernautHasActiveSnapshotOrRestore(preExistingSM) {
				return c.respondCPUOnlyAdmissionBypass(ctx, &pod, ns, target, hadIncomingAnnotations, wasInjectedPass1, rawGangShape, isDryRun, cpuBypassReason)
			}
		} else if preExistingSM == nil && !recreatedPre && (whDyn != nil || isDryRun) {
			createdSM, ensureErr := c.ensureHibernautFromPodWithOptions(ctx, target, &pod, isDryRun, false, deployObj, isRayGang)
			if ensureErr != nil {
				var cpuBypassErr *cpuOnlyAdmissionBypassError
				if errors.As(ensureErr, &cpuBypassErr) {
					return c.respondCPUOnlyAdmissionBypass(ctx, &pod, ns, target, hadIncomingAnnotations, wasInjectedPass1, rawGangShape, isDryRun, cpuBypassErr.reason)
				}
				return &admissionv1.AdmissionResponse{
					Allowed: false,
					Result: &metav1.Status{
						Status:  metav1.StatusFailure,
						Message: fmt.Sprintf("failed to hydrate or ensure companion Hibernaut %s/%s: %v", ns, target.HibernautName, ensureErr),
						Reason:  metav1.StatusReasonInternalError,
						Code:    http.StatusInternalServerError,
					},
				}
			}
			if isDryRun {
				dryRunSM = createdSM
			}
		} else if cpuNeedsContinuationCheck && preExistingSM == nil {
			return c.respondCPUOnlyAdmissionBypass(ctx, &pod, ns, target, hadIncomingAnnotations, wasInjectedPass1, rawGangShape, isDryRun, cpuBypassReason)
		}
		getRetries := 0
		phaseInitRetries := 0
		termWaitIters := 0
		var terminatingWaitDeadline time.Time
		for {
			var sm *unstructured.Unstructured
			var err error
			if isDryRun && dryRunSM != nil {
				sm = dryRunSM
			} else if whDyn != nil {
				sm, err = whDyn.Resource(hibernautGVR).Namespace(ns).Get(ctx, target.HibernautName, metav1.GetOptions{})
			} else {
				break
			}
			if err != nil {
				if !apierrors.IsNotFound(err) {
					if getRetries < 2 && ctx.Err() == nil {
						getRetries++
						if sleepWithContext(ctx, 25*time.Millisecond) {
							continue
						}
					}
					return &admissionv1.AdmissionResponse{
						Allowed: false,
						Result: &metav1.Status{
							Status:  metav1.StatusFailure,
							Message: fmt.Sprintf("failed to re-fetch companion Hibernaut %s/%s during admission: %v", ns, target.HibernautName, err),
							Reason:  metav1.StatusReasonInternalError,
							Code:    http.StatusInternalServerError,
						},
					}
				}
				break
			}
			if sm == nil {
				break
			}
			matchesOwner, recreatedOwner, spoofReason, oErr := c.evaluateHibernautWorkloadOwnerMatchWithDeploy(ctx, sm, target, &pod, deployObj)
			if oErr != nil {
				return &admissionv1.AdmissionResponse{
					Allowed: false,
					Result: &metav1.Status{
						Status:  metav1.StatusFailure,
						Message: fmt.Sprintf("failed to verify workload owner chain: %v", oErr),
						Reason:  metav1.StatusReasonInternalError,
						Code:    http.StatusInternalServerError,
					},
				}
			}
			if spoofReason != "" {
				if !isDryRun {
					warnKey := fmt.Sprintf("%s/%s/%s", ns, cmp.Or(target.WorkloadKind, "Pod"), cmp.Or(target.WorkloadName, pod.GenerateName, pod.Name))
					var refs []events.ObjectRef
					if pod.Name != "" {
						refs = append(refs, events.RefFromPod(&pod))
					}
					c.emitUnsupportedWorkloadWarningOnce(ctx, warnKey, spoofReason, refs...)
				}
				return c.buildSanitizedBypassAdmissionResponseWithGang(&pod, hadIncomingAnnotations, wasInjectedPass1, rawGangShape.hadAliases && rawGangShape.hadGangStamp, rawGangShape.hadGates && rawGangShape.hadGangStamp, spoofReason)
			}
			if sm.GetDeletionTimestamp() != nil || (!matchesOwner && recreatedOwner) {
				refreshed, rErr := c.resetStaleHibernautForRecreatedWorkloadWithOptions(ctx, sm, target, &pod, isDryRun, deployObj, isRayGang)
				if rErr != nil {
					var cpuBypassErr *cpuOnlyAdmissionBypassError
					if errors.As(rErr, &cpuBypassErr) {
						return c.respondCPUOnlyAdmissionBypass(ctx, &pod, ns, target, hadIncomingAnnotations, wasInjectedPass1, rawGangShape, isDryRun, cpuBypassErr.reason)
					}
					return &admissionv1.AdmissionResponse{
						Allowed: false,
						Result: &metav1.Status{
							Status:  metav1.StatusFailure,
							Message: fmt.Sprintf("failed to refresh companion Hibernaut %s/%s: %v", ns, target.HibernautName, rErr),
							Reason:  metav1.StatusReasonInternalError,
							Code:    http.StatusInternalServerError,
						},
					}
				}
				if refreshed == nil {
					return &admissionv1.AdmissionResponse{
						Allowed: false,
						Result: &metav1.Status{
							Status:  metav1.StatusFailure,
							Message: fmt.Sprintf("companion Hibernaut %s/%s unavailable after stale CR reset; retry Pod admission", ns, target.HibernautName),
							Reason:  metav1.StatusReasonInternalError,
							Code:    http.StatusInternalServerError,
						},
					}
				}
				matchesRefreshed, recreatedRefreshed, spoofRefreshed, roErr := c.evaluateHibernautWorkloadOwnerMatchWithDeploy(ctx, refreshed, target, &pod, deployObj)
				if roErr != nil {
					return &admissionv1.AdmissionResponse{
						Allowed: false,
						Result: &metav1.Status{
							Status:  metav1.StatusFailure,
							Message: fmt.Sprintf("failed to verify refreshed companion Hibernaut %s/%s owner chain: %v", ns, target.HibernautName, roErr),
							Reason:  metav1.StatusReasonInternalError,
							Code:    http.StatusInternalServerError,
						},
					}
				}
				if spoofRefreshed != "" {
					if !isDryRun {
						warnKey := fmt.Sprintf("%s/%s/%s", ns, cmp.Or(target.WorkloadKind, "Pod"), cmp.Or(target.WorkloadName, pod.GenerateName, pod.Name))
						var refs []events.ObjectRef
						if pod.Name != "" {
							refs = append(refs, events.RefFromPod(&pod))
						}
						c.emitUnsupportedWorkloadWarningOnce(ctx, warnKey, spoofRefreshed, refs...)
					}
					return c.buildSanitizedBypassAdmissionResponseWithGang(&pod, hadIncomingAnnotations, wasInjectedPass1, rawGangShape.hadAliases && rawGangShape.hadGangStamp, rawGangShape.hadGates && rawGangShape.hadGangStamp, spoofRefreshed)
				}
				if refreshed.GetDeletionTimestamp() != nil || !matchesRefreshed || recreatedRefreshed {
					return &admissionv1.AdmissionResponse{
						Allowed: false,
						Result: &metav1.Status{
							Status:  metav1.StatusFailure,
							Message: fmt.Sprintf("companion Hibernaut %s/%s still terminating or bound to stale owner UID after reset; retry Pod admission", ns, target.HibernautName),
							Reason:  metav1.StatusReasonInternalError,
							Code:    http.StatusInternalServerError,
						},
					}
				}
				sm = refreshed
				if isDryRun {
					dryRunSM = refreshed
				}
			}
			smObj = sm
			smAnns = c.sanitizeTrackingAnnotations(mergeStringMaps(nil, sm.GetAnnotations()))
			phase, _, _ := unstructured.NestedString(sm.Object, "status", "phase")
			inProgressID, _, _ := unstructured.NestedString(sm.Object, "status", "inProgressSnapshotID")
			inProgressBucket, _, _ := unstructured.NestedString(sm.Object, "status", "inProgressSnapshotBucket")
			lastSnapshotID, _, _ := unstructured.NestedString(sm.Object, "status", "lastSnapshotID")
			snapshotBucket, _, _ := unstructured.NestedString(sm.Object, "status", "snapshotBucket")
			previousSnapshotID, _, _ := unstructured.NestedString(sm.Object, "status", "previousSnapshotID")
			previousSnapshotBucket, _, _ := unstructured.NestedString(sm.Object, "status", "previousSnapshotBucket")
			uploadBucketOverride, _, _ = unstructured.NestedString(sm.Object, "status", "uploadBucketOverride")
			uploadBucketOverride = strings.TrimSpace(uploadBucketOverride)
			restoreTargetSnapshotID, _, _ := unstructured.NestedString(sm.Object, "status", "restoreTargetSnapshotID")
			exhaustedSnapshotID, _, _ := unstructured.NestedString(sm.Object, "status", "exhaustedSnapshotID")
			incompatibleSnapshotIDs, _, _ := unstructured.NestedStringSlice(sm.Object, "status", "incompatibleSnapshotIDs")
			antiAffinityRelaxed, _, _ = unstructured.NestedBool(sm.Object, "status", "antiAffinityRelaxed")
			failedRestoreNodes, _, _ = unstructured.NestedStringSlice(sm.Object, "status", "failedRestoreNodes")
			incompatibleRestoreNodes, _, _ = unstructured.NestedStringSlice(sm.Object, "status", "incompatibleRestoreNodes")
			rawHostFaultNodes, _, _ = unstructured.NestedSlice(sm.Object, "status", "hostFaultRestoreNodes")
			incompatibleAccelerators, _, _ = unstructured.NestedStringSlice(sm.Object, "status", "incompatibleAccelerators")
			preemptedNode, _, _ = unstructured.NestedString(sm.Object, "status", "preemptedNode")
			currentNode, _, _ = unstructured.NestedString(sm.Object, "status", "currentNode")
			restoreInterruptions, _, _ = unstructured.NestedInt64(sm.Object, "status", "restoreInterruptions")
			fallbackPolicy, _, _ = unstructured.NestedString(sm.Object, "spec", "fallbackPolicy")
			inProgressID = strings.TrimSpace(inProgressID)
			inProgressBucket = strings.TrimSpace(inProgressBucket)
			lastSnapshotID = strings.TrimSpace(lastSnapshotID)
			snapshotBucket = strings.TrimSpace(snapshotBucket)
			previousSnapshotID = strings.TrimSpace(previousSnapshotID)
			previousSnapshotBucket = strings.TrimSpace(previousSnapshotBucket)
			restoreTargetSnapshotID = strings.TrimSpace(restoreTargetSnapshotID)
			exhaustedSnapshotID = strings.TrimSpace(exhaustedSnapshotID)

			effectiveFB := fallbackPolicy
			if pod.Annotations != nil && strings.TrimSpace(pod.Annotations[workload.AnnotationFallbackPolicy]) != "" {
				effectiveFB = strings.TrimSpace(pod.Annotations[workload.AnnotationFallbackPolicy])
			}
			isFailClosed := workload.NormalizeFallbackPolicy(effectiveFB) == workload.FallbackFail

			if phase == "" && !isDryRun {
				if phaseInitRetries < 6 && c.now().Before(admissionDeadline.Add(-c.effectiveAdmissionVerifyDeadlineSlack())) {
					phaseInitRetries++
					if sleepWithContext(ctx, 100*time.Millisecond) {
						continue
					}
				}
				return &admissionv1.AdmissionResponse{
					Allowed: false,
					Result: &metav1.Status{
						Status:  metav1.StatusFailure,
						Message: fmt.Sprintf("Hibernaut CR %s/%s status initialization still in progress; retry Pod admission", ns, target.HibernautName),
						Reason:  metav1.StatusReasonInternalError,
						Code:    http.StatusInternalServerError,
					},
				}
			}
			if target.WorkloadKind == workload.KindDeployment {
				storedHash, _, _ := unstructured.NestedString(sm.Object, "status", "templateHash")
				storedHash = strings.TrimSpace(storedHash)
				incomingHash := strings.TrimSpace(pod.Labels[workload.LabelPodTemplateHash])
				if storedHash != "" && incomingHash != "" && storedHash != incomingHash {
					if activeSnap, inFlight := isDeploymentCaptureInFlight(sm, c.now()); inFlight {
						return &admissionv1.AdmissionResponse{
							Allowed: false,
							Result: &metav1.Status{
								Status:  metav1.StatusFailure,
								Message: fmt.Sprintf("Deployment Hibernaut %s/%s has in-flight snapshot %s within captureDeadline grace; retry rollout Pod admission once capture completes", ns, target.HibernautName, activeSnap),
								Reason:  metav1.StatusReasonInternalError,
								Code:    http.StatusInternalServerError,
							},
						}
					}
					if len(exemptedCollisionPods) > 0 {
						return respondCollision(bypassPod, exemptedCollisionPods[0].name, formatWorkloadKeyCollisionMessage(ns, bypassPod, exemptedCollisionPods[0].name, target.HibernautName))
					}
					if !isDryRun {
						updatedSM, abandonErr := c.abandonDeploymentSnapshotsOnRollout(ctx, ns, sm, storedHash, incomingHash)
						if abandonErr != nil {
							return &admissionv1.AdmissionResponse{
								Allowed: false,
								Result: &metav1.Status{
									Status:  metav1.StatusFailure,
									Message: fmt.Sprintf("failed to abandon prior Deployment snapshots on template rollout for Hibernaut %s/%s: %v", ns, target.HibernautName, abandonErr),
									Reason:  metav1.StatusReasonInternalError,
									Code:    http.StatusInternalServerError,
								},
							}
						}
						sm = updatedSM
						smObj = updatedSM
					}
					restoreTarget = ""
					restoreBucket = ""
					break
				}
				if storedHash == "" {
					if incomingHash != "" && !isDryRun {
						updatedSM, stampErr := c.persistTemplateHashOnHibernaut(ctx, ns, sm, incomingHash)
						if stampErr != nil {
							return &admissionv1.AdmissionResponse{
								Allowed: false,
								Result: &metav1.Status{
									Status:  metav1.StatusFailure,
									Message: fmt.Sprintf("failed to stamp Deployment templateHash on Hibernaut %s/%s: %v", ns, target.HibernautName, stampErr),
									Reason:  metav1.StatusReasonInternalError,
									Code:    http.StatusInternalServerError,
								},
							}
						}
						afterHash, _, _ := unstructured.NestedString(updatedSM.Object, "status", "templateHash")
						if strings.TrimSpace(afterHash) != "" && strings.TrimSpace(afterHash) != incomingHash {
							continue
						}
						sm = updatedSM
						smObj = updatedSM
					}
					restoreTarget = ""
					restoreBucket = ""
					break
				}
				if incomingHash == "" {
					restoreTarget = ""
					restoreBucket = ""
					break
				}
				if !isDryRun && strings.TrimSpace(sm.GetAnnotations()[workload.AnnotationTemplateHashV2]) != "" && !hibernautHasLiveSnapshot(sm) {
					if updatedSM, recErr := c.reconcileStaleDeploymentTemplateHashV2(ctx, ns, sm, &pod, incomingHash); recErr != nil {
						return &admissionv1.AdmissionResponse{
							Allowed: false,
							Result: &metav1.Status{
								Status:  metav1.StatusFailure,
								Message: fmt.Sprintf("failed to reconcile Deployment template-hash-v2 annotation for Hibernaut %s/%s: %v", ns, target.HibernautName, recErr),
								Reason:  metav1.StatusReasonInternalError,
								Code:    http.StatusInternalServerError,
							},
						}
					} else if updatedSM != nil {
						sm = updatedSM
						smObj = updatedSM
					}
				}
			}
			if phase == "Failed" {
				if isFailClosed {
					failMsg, _, _ := unstructured.NestedString(sm.Object, "status", "message")
					denyMsg := fmt.Sprintf("hibernaut %s/%s is in terminal Failed phase under fallback-policy=Fail; refusing replacement pod creation (%s)",
						ns, target.HibernautName, cmp.Or(strings.TrimSpace(failMsg), "checkpoint or restore failed"))
					c.log.Info("Denied replacement pod admission for terminal Failed Hibernaut with fallback-policy=Fail",
						"namespace", ns, "hibernaut", target.HibernautName, "pod", cmp.Or(pod.Name, pod.GenerateName), "reason", failMsg)
					return &admissionv1.AdmissionResponse{
						Allowed: false,
						Result: &metav1.Status{
							Status:  metav1.StatusFailure,
							Message: denyMsg,
							Reason:  metav1.StatusReasonForbidden,
							Code:    http.StatusForbidden,
						},
					}
				}
				restoreTarget = ""
				restoreBucket = ""
				break
			}
			// Admit replacement Pod immediately in pending-restore mode while the in-progress
			// preemption snapshot streams to GCS so new Spot VM provisioning and container
			// image pulls run 100% in parallel with large multi-GPU checkpoints (>27s)
			// instead of hitting the Kubernetes 30s admission webhook deadline.
			if phase == "Snapshotting" && inProgressID != "" {
				restoreTarget = pendingRestorePrefix + inProgressID
				restoreBucket = cmp.Or(inProgressBucket, c.localBucket, snapshotBucket)
				if preemptedNode == "" {
					preemptedNode = currentNode
				}
				c.log.Info("Admitting replacement Pod in pending-restore mode while snapshot streams in parallel",
					"hibernaut", target.HibernautName, "inProgressSnapshotID", inProgressID, "bucket", restoreBucket, "preemptedNode", preemptedNode)
				break
			}
			if !isDryRun && phase != "Migrating" && phase != "Migrating (ColdRestart)" && c.hasTerminatingPodForMigration(ctx, ns, target.HibernautName) {
				if terminatingWaitDeadline.IsZero() {
					terminatingWaitDeadline = c.now().Add(c.effectiveTerminatingPodWaitBudget())
					maxTermDeadline := admissionDeadline.Add(-c.effectiveAdmissionVerifyDeadlineSlack())
					if maxTermDeadline.Before(terminatingWaitDeadline) {
						terminatingWaitDeadline = maxTermDeadline
					}
				}
				rem := terminatingWaitDeadline.Sub(c.now())
				if rem > 0 && termWaitIters < 20 {
					termWaitIters++
					if sleepWithContext(ctx, min(200*time.Millisecond, rem)) {
						continue
					}
				}
			}
			if lastSnapshotID != "" || previousSnapshotID != "" {
				updatedSM, expired, failClosed, denyMsg, expireErr := c.expireStaleSnapshotsIfNeededChecked(ctx, sm, ns, &pod, nil, isDryRun)
				if expireErr != nil {
					c.recordAdmissionSnapshotVerifyFailure(ctx, sm, target, &pod, isDryRun, cmp.Or(previousSnapshotID, lastSnapshotID), expireErr)
					msg := fmt.Sprintf("error verifying WorkloadState while expiring snapshot for %s/%s: %v",
						ns, target.HibernautName, expireErr)
					return &admissionv1.AdmissionResponse{
						Allowed: false,
						Result: &metav1.Status{
							Status:  metav1.StatusFailure,
							Message: msg,
							Reason:  metav1.StatusReasonInternalError,
							Code:    http.StatusInternalServerError,
						},
					}
				}
				if updatedSM != nil {
					sm = updatedSM
					smObj = sm
					lastSnapshotID, _, _ = unstructured.NestedString(sm.Object, "status", "lastSnapshotID")
					snapshotBucket, _, _ = unstructured.NestedString(sm.Object, "status", "snapshotBucket")
					previousSnapshotID, _, _ = unstructured.NestedString(sm.Object, "status", "previousSnapshotID")
					previousSnapshotBucket, _, _ = unstructured.NestedString(sm.Object, "status", "previousSnapshotBucket")
					restoreTargetSnapshotID, _, _ = unstructured.NestedString(sm.Object, "status", "restoreTargetSnapshotID")
					restoreInterruptions, _, _ = unstructured.NestedInt64(sm.Object, "status", "restoreInterruptions")
					lastSnapshotID = strings.TrimSpace(lastSnapshotID)
					snapshotBucket = strings.TrimSpace(snapshotBucket)
					previousSnapshotID = strings.TrimSpace(previousSnapshotID)
					previousSnapshotBucket = strings.TrimSpace(previousSnapshotBucket)
					restoreTargetSnapshotID = strings.TrimSpace(restoreTargetSnapshotID)
				}
				if expired {
					if failClosed {
						return &admissionv1.AdmissionResponse{
							Allowed: false,
							Result: &metav1.Status{
								Status:  metav1.StatusFailure,
								Message: denyMsg,
								Reason:  metav1.StatusReasonForbidden,
								Code:    http.StatusForbidden,
							},
						}
					}
					restoreTarget = ""
					restoreBucket = ""
					break
				}
			}
			if restoreTargetSnapshotID != "" && restoreTargetSnapshotID == previousSnapshotID && previousSnapshotID != "" && restoreTargetSnapshotID != exhaustedSnapshotID && !slices.Contains(incompatibleSnapshotIDs, previousSnapshotID) {
				if c.currentGCSClient() != nil {
					if _, cachedPrevBkt, hit := c.lookupCommittedSnapshotCache(ns, sm, previousSnapshotID, containerName, previousSnapshotBucket); hit {
						restoreTarget = previousSnapshotID
						restoreBucket = cachedPrevBkt
						c.log.Info("Admitting replacement Pod targeting cached N-1 fallback snapshot",
							"hibernaut", target.HibernautName, "previousSnapshotID", previousSnapshotID, "bucket", cachedPrevBkt)
					} else if verifyCtx, cancelVerify, budgetErr := c.admissionVerifyContext(ctx, admissionDeadline); budgetErr != nil {
						c.recordAdmissionSnapshotVerifyFailure(ctx, sm, target, &pod, isDryRun, previousSnapshotID, budgetErr)
						msg := fmt.Sprintf("admission webhook deadline budget exhausted verifying N-1 snapshot %s for %s/%s: %v",
							previousSnapshotID, ns, target.HibernautName, budgetErr)
						return &admissionv1.AdmissionResponse{
							Allowed: false,
							Result: &metav1.Status{
								Status:  metav1.StatusFailure,
								Message: msg,
								Reason:  metav1.StatusReasonInternalError,
								Code:    http.StatusInternalServerError,
							},
						}
					} else {
						_, prevBkt, prevOK, prevTransientErr := c.resolveCommittedSnapshotContainerAndBucketWithNSChecked(verifyCtx, ns, sm, previousSnapshotID, containerName, previousSnapshotBucket)
						cancelVerify()
						if prevOK {
							restoreTarget = previousSnapshotID
							restoreBucket = prevBkt
							c.log.Info("Admitting replacement Pod targeting N-1 fallback snapshot",
								"hibernaut", target.HibernautName, "previousSnapshotID", previousSnapshotID, "bucket", prevBkt)
						} else if prevTransientErr != nil {
							c.recordAdmissionSnapshotVerifyFailure(ctx, sm, target, &pod, isDryRun, previousSnapshotID, prevTransientErr)
							msg := fmt.Sprintf("transient %s error verifying N-1 snapshot %s for %s/%s: %v",
								storageLabelForClient(c.currentGCSClient()), previousSnapshotID, ns, target.HibernautName, prevTransientErr)
							return &admissionv1.AdmissionResponse{
								Allowed: false,
								Result: &metav1.Status{
									Status:  metav1.StatusFailure,
									Message: msg,
									Reason:  metav1.StatusReasonInternalError,
									Code:    http.StatusInternalServerError,
								},
							}
						} else if isFailClosed {
							denyMsg := fmt.Sprintf("requested N-1 snapshot %s for %s/%s is uncommitted or corrupted in %s under fallback-policy=Fail; refusing step-0 cold restart",
								previousSnapshotID, ns, target.HibernautName, storageLabelForClient(c.currentGCSClient()))
							c.markHibernautFailedFromAdmission(ctx, sm, target, denyMsg, isDryRun)
							return &admissionv1.AdmissionResponse{
								Allowed: false,
								Result: &metav1.Status{
									Status:  metav1.StatusFailure,
									Message: denyMsg,
									Reason:  metav1.StatusReasonForbidden,
									Code:    http.StatusForbidden,
								},
							}
						} else {
							coldMsg := fmt.Sprintf("Requested N-1 snapshot %s for %s/%s is missing, uncommitted, or corrupted in %s; fallbackPolicy=ColdRestart restarting from step 0",
								previousSnapshotID, ns, target.HibernautName, storageLabelForClient(c.currentGCSClient()))
							c.log.Info("Requested N-1 restoreTargetSnapshotID is not committed in GCS; transitioning Hibernaut to ColdRestart and omitting restore-from",
								"hibernaut", target.HibernautName, "previousSnapshotID", previousSnapshotID)
							excludedIDs := []string{previousSnapshotID}
							if lastSnapshotID != "" && lastSnapshotID != previousSnapshotID {
								excludedIDs = append(excludedIDs, lastSnapshotID)
							}
							sm = c.markHibernautColdRestartFromAdmission(ctx, sm, target, &pod, coldMsg, excludedIDs, isDryRun)
							smObj = sm
						}
					}
				} else {
					restoreTarget = previousSnapshotID
					restoreBucket = previousSnapshotBucket
				}
				if restoreTarget == previousSnapshotID && !isDryRun {
					isCC := smIsCrossCluster(sm) || hasCrossClusterMetadata(pod.Labels, pod.Annotations)
					updatedSM, baseErr := c.ensureFallbackRestoreAttemptBaseline(ctx, ns, sm, previousSnapshotID, isCC)
					if baseErr != nil {
						return implicitRollbackErrorResponse(baseErr)
					}
					if updatedSM != nil {
						sm = updatedSM
						smObj = updatedSM
					}
				}
				break
			}
			exhaustedBlocked := exhaustedSnapshotID != "" && (exhaustedSnapshotID == lastSnapshotID || (restoreTargetSnapshotID != "" && exhaustedSnapshotID == restoreTargetSnapshotID))
			incompatBlocked := lastSnapshotID != "" && slices.Contains(incompatibleSnapshotIDs, lastSnapshotID) && (previousSnapshotID == "" || previousSnapshotID == lastSnapshotID || slices.Contains(incompatibleSnapshotIDs, previousSnapshotID))
			if exhaustedBlocked || incompatBlocked {
				if isFailClosed {
					var denyMsg string
					if incompatBlocked && !exhaustedBlocked {
						denyMsg = fmt.Sprintf("hibernaut %s/%s marked snapshot %s ABI-incompatible with no compatible fallback under fallback-policy=Fail; refusing step-0 cold restart",
							ns, target.HibernautName, cmp.Or(lastSnapshotID, exhaustedSnapshotID))
					} else {
						denyMsg = fmt.Sprintf("hibernaut %s/%s exhausted restore retries for snapshot %s under fallback-policy=Fail; refusing step-0 cold restart",
							ns, target.HibernautName, cmp.Or(exhaustedSnapshotID, lastSnapshotID))
					}
					c.markHibernautFailedFromAdmission(ctx, sm, target, denyMsg, isDryRun)
					return &admissionv1.AdmissionResponse{
						Allowed: false,
						Result: &metav1.Status{
							Status:  metav1.StatusFailure,
							Message: denyMsg,
							Reason:  metav1.StatusReasonForbidden,
							Code:    http.StatusForbidden,
						},
					}
				}
				c.log.Info("Admitting replacement Pod in ColdRestart step-0 mode after snapshot retries exhausted or ABI-incompatible while retaining snapshots in GCS",
					"hibernaut", target.HibernautName, "exhaustedSnapshotID", exhaustedSnapshotID, "lastSnapshotID", lastSnapshotID)
				restoreTarget = ""
				restoreBucket = ""
				break
			}
			if lastSnapshotID != "" {
				lastIsIncompatible := slices.Contains(incompatibleSnapshotIDs, lastSnapshotID)
				if c.currentGCSClient() != nil {
					if !lastIsIncompatible {
						if _, cachedBkt, hit := c.lookupCommittedSnapshotCache(ns, sm, lastSnapshotID, containerName, snapshotBucket); hit {
							restoreBucket = cachedBkt
							restoreTarget = lastSnapshotID
							break
						}
					}
					if verifyCtx, cancelVerify, budgetErr := c.admissionVerifyContext(ctx, admissionDeadline); budgetErr != nil {
						c.recordAdmissionSnapshotVerifyFailure(ctx, sm, target, &pod, isDryRun, lastSnapshotID, budgetErr)
						msg := fmt.Sprintf("admission webhook deadline budget exhausted verifying snapshot %s for %s/%s: %v",
							lastSnapshotID, ns, target.HibernautName, budgetErr)
						return &admissionv1.AdmissionResponse{
							Allowed: false,
							Result: &metav1.Status{
								Status:  metav1.StatusFailure,
								Message: msg,
								Reason:  metav1.StatusReasonInternalError,
								Code:    http.StatusInternalServerError,
							},
						}
					} else {
						var verifiedBkt string
						var ok bool
						var lastTransientErr error
						var prevBkt string
						var prevOK bool
						var prevTransientErr error

						canCheckPrev := previousSnapshotID != "" && previousSnapshotID != lastSnapshotID && !slices.Contains(incompatibleSnapshotIDs, previousSnapshotID)
						if lastIsIncompatible {
							if canCheckPrev {
								_, prevBkt, prevOK, prevTransientErr = c.resolveCommittedSnapshotContainerAndBucketWithNSChecked(
									verifyCtx, ns, sm, previousSnapshotID, containerName, previousSnapshotBucket,
								)
							}
						} else if canCheckPrev {
							prevCtx, cancelPrev := context.WithCancel(verifyCtx)
							var eg errgroup.Group
							eg.Go(func() error {
								_, verifiedBkt, ok, lastTransientErr = c.resolveCommittedSnapshotContainerAndBucketWithNSChecked(
									verifyCtx, ns, sm, lastSnapshotID, containerName, snapshotBucket,
								)
								if ok || lastTransientErr != nil {
									cancelPrev()
								}
								return nil
							})
							eg.Go(func() error {
								_, prevBkt, prevOK, prevTransientErr = c.resolveCommittedSnapshotContainerAndBucketWithNSChecked(
									prevCtx, ns, sm, previousSnapshotID, containerName, previousSnapshotBucket,
								)
								return nil
							})
							_ = eg.Wait()
							cancelPrev()
						} else {
							_, verifiedBkt, ok, lastTransientErr = c.resolveCommittedSnapshotContainerAndBucketWithNSChecked(
								verifyCtx, ns, sm, lastSnapshotID, containerName, snapshotBucket,
							)
						}
						cancelVerify()

						if ok {
							restoreBucket = verifiedBkt
						} else if lastTransientErr != nil {
							c.recordAdmissionSnapshotVerifyFailure(ctx, sm, target, &pod, isDryRun, lastSnapshotID, lastTransientErr)
							msg := fmt.Sprintf("transient %s error verifying snapshot %s for %s/%s: %v",
								storageLabelForClient(c.currentGCSClient()), lastSnapshotID, ns, target.HibernautName, lastTransientErr)
							return &admissionv1.AdmissionResponse{
								Allowed: false,
								Result: &metav1.Status{
									Status:  metav1.StatusFailure,
									Message: msg,
									Reason:  metav1.StatusReasonInternalError,
									Code:    http.StatusInternalServerError,
								},
							}
						} else {
							origLastSnapshotID := lastSnapshotID
							prevSlotExhausted := false
							prevSlotExhReason := ""
							c.log.Info("Webhook detected uncommitted or corrupt lastSnapshotID; checking previousSnapshotID for rollback",
								"hibernaut", target.HibernautName, "uncommittedSnapshot", origLastSnapshotID, "previousSnapshot", previousSnapshotID)
							if canCheckPrev {
								if prevTransientErr != nil {
									c.recordAdmissionSnapshotVerifyFailure(ctx, sm, target, &pod, isDryRun, previousSnapshotID, prevTransientErr)
									msg := fmt.Sprintf("transient %s error verifying N-1 fallback snapshot %s for %s/%s: %v",
										storageLabelForClient(c.currentGCSClient()), previousSnapshotID, ns, target.HibernautName, prevTransientErr)
									return &admissionv1.AdmissionResponse{
										Allowed: false,
										Result: &metav1.Status{
											Status:  metav1.StatusFailure,
											Message: msg,
											Reason:  metav1.StatusReasonInternalError,
											Code:    http.StatusInternalServerError,
										},
									}
								}
								if prevOK {
									var prevSlot gcsstore.WorkloadStateSlot
									if c.shouldCheckWorkloadStateSlotOnSwitch() {
										slotCtx, cancelSlot, slotBudgetErr := c.admissionVerifyContext(ctx, admissionDeadline)
										if slotBudgetErr != nil {
											c.recordAdmissionSnapshotVerifyFailure(ctx, sm, target, &pod, isDryRun, previousSnapshotID, slotBudgetErr)
											msg := fmt.Sprintf("admission webhook deadline budget exhausted verifying WorkloadState for N-1 snapshot %s of %s/%s: %v",
												previousSnapshotID, ns, target.HibernautName, slotBudgetErr)
											return &admissionv1.AdmissionResponse{
												Allowed: false,
												Result: &metav1.Status{
													Status:  metav1.StatusFailure,
													Message: msg,
													Reason:  metav1.StatusReasonInternalError,
													Code:    http.StatusInternalServerError,
												},
											}
										}
										effFB := workload.FallbackColdRestart
										if isFailClosed {
											effFB = workload.FallbackFail
										}
										var slotErr error
										prevSlot, prevSlotExhausted, prevSlotExhReason, slotErr = c.evaluatePreviousSnapshotSlotForSwitch(
											slotCtx, sm, nil, target.LogicalKey, effFB, previousSnapshotID, prevBkt, previousSnapshotBucket,
										)
										cancelSlot()
										if slotErr != nil {
											c.recordAdmissionSnapshotVerifyFailure(ctx, sm, target, &pod, isDryRun, previousSnapshotID, slotErr)
											msg := fmt.Sprintf("error verifying WorkloadState for N-1 fallback snapshot %s of %s/%s: %v",
												previousSnapshotID, ns, target.HibernautName, slotErr)
											return &admissionv1.AdmissionResponse{
												Allowed: false,
												Result: &metav1.Status{
													Status:  metav1.StatusFailure,
													Message: msg,
													Reason:  metav1.StatusReasonInternalError,
													Code:    http.StatusInternalServerError,
												},
											}
										}
									}
									if prevSlotExhausted {
										c.log.Info("Webhook rejecting implicit rollback to globally exhausted previousSnapshotID",
											"hibernaut", target.HibernautName, "previousSnapshot", previousSnapshotID,
											"bucket", prevBkt, "attempts", prevSlot.Attempts, "reason", prevSlotExhReason)
										lastSnapshotID = ""
									} else {
										c.log.Info("Webhook rolling back replacement Pod to verified previousSnapshotID",
											"hibernaut", target.HibernautName, "rollbackSnapshot", previousSnapshotID, "bucket", prevBkt)
										lastSnapshotID = previousSnapshotID
										restoreBucket = prevBkt
										if !isDryRun {
											rb := &implicitRollbackSwitch{
												origLastSnapID: origLastSnapshotID,
												origLastBucket: snapshotBucket,
												prevSnapID:     previousSnapshotID,
												origPrevBucket: previousSnapshotBucket,
												prevBucket:     prevBkt,
												slot:           prevSlot,
												crossCluster:   smIsCrossCluster(sm) || hasCrossClusterMetadata(pod.Labels, pod.Annotations),
												decision:       captureRollbackDecisionState(sm),
											}
											if gangCtx == nil {
												updatedSM, rbErr := c.persistImplicitRollbackSwitch(ctx, ns, sm, rb)
												if rbErr != nil {
													return implicitRollbackErrorResponse(rbErr)
												}
												if updatedSM != nil {
													sm = updatedSM
													smObj = updatedSM
													restoreInterruptions, _, _ = unstructured.NestedInt64(updatedSM.Object, "status", "restoreInterruptions")
												}
											} else {
												pendingRollback = rb
											}
										}
									}
								} else {
									lastSnapshotID = ""
								}
							} else {
								lastSnapshotID = ""
							}
							if lastSnapshotID == "" {
								if isFailClosed {
									denyMsg := fmt.Sprintf("snapshot for %s/%s is missing, uncommitted, or corrupted in %s under fallback-policy=Fail; refusing step-0 cold restart",
										ns, target.HibernautName, storageLabelForClient(c.currentGCSClient()))
									if prevSlotExhausted {
										denyMsg = fmt.Sprintf("snapshot %s for %s/%s is unavailable and N-1 fallback %s is globally exhausted (%s) under fallback-policy=Fail; refusing step-0 cold restart",
											origLastSnapshotID, ns, target.HibernautName, previousSnapshotID, cmp.Or(prevSlotExhReason, "exhausted"))
									}
									c.markHibernautFailedFromAdmission(ctx, sm, target, denyMsg, isDryRun)
									return &admissionv1.AdmissionResponse{
										Allowed: false,
										Result: &metav1.Status{
											Status:  metav1.StatusFailure,
											Message: denyMsg,
											Reason:  metav1.StatusReasonForbidden,
											Code:    http.StatusForbidden,
										},
									}
								}
								coldMsg := fmt.Sprintf("Snapshot %s for %s/%s is missing, uncommitted, or corrupted in %s; fallbackPolicy=ColdRestart restarting from step 0",
									origLastSnapshotID, ns, target.HibernautName, storageLabelForClient(c.currentGCSClient()))
								excludedIDs := []string{origLastSnapshotID}
								if previousSnapshotID != "" && previousSnapshotID != origLastSnapshotID {
									if prevSlotExhausted {
										coldMsg = fmt.Sprintf("Snapshot %s for %s/%s is unavailable and N-1 fallback %s is globally exhausted (%s); fallbackPolicy=ColdRestart restarting from step 0",
											origLastSnapshotID, ns, target.HibernautName, previousSnapshotID, cmp.Or(prevSlotExhReason, "exhausted"))
									} else {
										coldMsg = fmt.Sprintf("Snapshot %s and N-1 fallback %s for %s/%s are missing, uncommitted, or corrupted in %s; fallbackPolicy=ColdRestart restarting from step 0",
											origLastSnapshotID, previousSnapshotID, ns, target.HibernautName, storageLabelForClient(c.currentGCSClient()))
									}
									excludedIDs = append(excludedIDs, previousSnapshotID)
								}
								sm = c.markHibernautColdRestartFromAdmission(ctx, sm, target, &pod, coldMsg, excludedIDs, isDryRun)
								smObj = sm
							}
						}
					}
				} else {
					canUsePrev := previousSnapshotID != "" && previousSnapshotID != lastSnapshotID && !slices.Contains(incompatibleSnapshotIDs, previousSnapshotID)
					if lastIsIncompatible && canUsePrev {
						lastSnapshotID = previousSnapshotID
						restoreBucket = previousSnapshotBucket
					} else if lastIsIncompatible {
						lastSnapshotID = ""
						restoreBucket = ""
					} else {
						restoreBucket = snapshotBucket
					}
				}
				restoreTarget = lastSnapshotID
			}
			break
		}
	}

	if restoreBucket != "" && len(c.allowedBuckets()) > 0 && !c.isAllowedBucket(restoreBucket) {
		c.log.Info("Ignoring unallowlisted restoreBucket on Hibernaut status", "bucket", restoreBucket)
		restoreBucket = ""
	}

	if pod.Annotations != nil && strings.TrimSpace(pod.Annotations[workload.AnnotationFallbackPolicy]) != "" {
		fallbackPolicy = strings.TrimSpace(pod.Annotations[workload.AnnotationFallbackPolicy])
	}
	fallbackPolicy = workload.NormalizeFallbackPolicy(fallbackPolicy)

	entrypointOnly := len(pod.Spec.Containers) > 0 && len(pod.Spec.Containers[0].Command) == 0

	recheckCollision := func() *admissionv1.AdmissionResponse {
		if len(exemptedCollisionPods) == 0 {
			return nil
		}
		reColliding, rePodName, reReason, reErr := c.recheckDeferredKillCollisionExemptions(ctx, ns, target.HibernautName, bypassPod, exemptedCollisionPods)
		if reErr != nil {
			return &admissionv1.AdmissionResponse{
				Allowed: false,
				Result: &metav1.Status{
					Status:  metav1.StatusFailure,
					Message: fmt.Sprintf("failed to inspect companion Pod or Hibernaut %s/%s: %v", ns, target.HibernautName, reErr),
					Reason:  metav1.StatusReasonInternalError,
					Code:    http.StatusInternalServerError,
				},
			}
		}
		if reColliding {
			return respondCollision(bypassPod, rePodName, reReason)
		}
		return nil
	}

	if gangCtx != nil {
		// Re-check deferred-kill collision exemptions before committing gang admission
		// or constraining restore targets so a collision never mutates gang state.
		if resp := recheckCollision(); resp != nil {
			return resp
		}
		lateAnns := make(map[string]string, 8)
		for _, k := range perfFeatureAnnotationKeys() {
			if _, onPod := pod.Annotations[k]; onPod {
				continue
			}
			if v := strings.TrimSpace(smAnns[k]); v != "" {
				lateAnns[k] = v
			}
		}
		lateAnns[workload.AnnotationFallbackPolicy] = fallbackPolicy
		if hasTarget {
			lateAnns["hibernaut.gke.io/migration-name"] = target.HibernautName
			lateAnns[workload.AnnotationWorkloadKey] = target.LogicalKey
		}
		if restoreTarget != "" {
			lateAnns[annRestoreFrom] = restoreTarget
			if restoreBucket != "" {
				lateAnns[annSnapshotBucket] = restoreBucket
			}
		}
		var projUploadBucket string
		if uploadBucketOverride != "" && c.isWritableBucket(uploadBucketOverride) {
			projUploadBucket = uploadBucketOverride
		} else if wasInjectedPass1 && pass1UploadBucket != "" && c.isWritableBucket(pass1UploadBucket) {
			projUploadBucket = pass1UploadBucket
		}
		if userSuppliedSnapshotBucket != "" && restoreTarget == "" && c.isWritableBucket(userSuppliedSnapshotBucket) {
			projUploadBucket = userSuppliedSnapshotBucket
		}
		if projUploadBucket != "" {
			lateAnns[workload.AnnotationUploadBucket] = projUploadBucket
		}
		gangCtx.projectedLateAnns = lateAnns
		if commitErr := c.gangCommitAdmit(ctx, gangCtx, &pod, wasInjectedPass1, isDryRun); commitErr != nil {
			reason, code := gangAdmissionErrorStatus(commitErr)
			var errWarnings []string
			var conflictErr *gangConflictAdmissionError
			if errors.As(commitErr, &conflictErr) {
				errWarnings = []string{conflictErr.Error()}
			}
			return &admissionv1.AdmissionResponse{
				Allowed:  false,
				Warnings: errWarnings,
				Result: &metav1.Status{
					Status:  metav1.StatusFailure,
					Message: commitErr.Error(),
					Reason:  reason,
					Code:    code,
				},
			}
		}
	}
	var admissionWarnings []string
	if zeroRaySpec != nil {
		if pod.Annotations == nil {
			pod.Annotations = make(map[string]string, 4)
		}
		if rwErr := applyRayStartLoopbackHeadRewrite(&pod.Spec.Containers[0], pod.Annotations); rwErr != nil {
			return &admissionv1.AdmissionResponse{
				Allowed: false,
				Result: &metav1.Status{
					Status:  metav1.StatusFailure,
					Message: fmt.Sprintf("rewrite 0-worker Ray head start command: %v", rwErr),
					Reason:  metav1.StatusReasonInternalError,
					Code:    http.StatusInternalServerError,
				},
			}
		}
		if ghostWarn := applyRayGhostLimitAnnotation(pod.Annotations, zeroRaySpec.GhostLimitBytes); ghostWarn != "" {
			admissionWarnings = append(admissionWarnings, ghostWarn)
			c.emitGangEvent(ctx, &pod, zeroRaySpec, gang.ReasonRayGhostLimitCapped, ghostWarn, isDryRun)
		}
		admissionWarnings = append(admissionWarnings, zeroRaySpec.Warnings...)
	}
	if gangCtx == nil && gangDecline != nil && !gangDecline.NonMember && strings.TrimSpace(gangDecline.Message) != "" {
		admissionWarnings = append(admissionWarnings, gangDecline.Message)
	}
	var constrainErr error
	smObj, constrainErr = c.gangConstrainRestoreTarget(ctx, gangCtx, &pod, smObj, target, target.HibernautName, isDryRun, &restoreTarget, &restoreBucket, &admissionWarnings)
	if constrainErr != nil {
		reason, code := gangAdmissionErrorStatus(constrainErr)
		return &admissionv1.AdmissionResponse{
			Allowed: false,
			Result: &metav1.Status{
				Status:  metav1.StatusFailure,
				Message: constrainErr.Error(),
				Reason:  reason,
				Code:    code,
			},
		}
	}
	if !isDryRun && pendingRollback != nil && restoreTarget == pendingRollback.prevSnapID {
		updatedSM, rbErr := c.persistImplicitRollbackSwitch(ctx, ns, smObj, pendingRollback)
		if rbErr != nil {
			return implicitRollbackErrorResponse(rbErr)
		}
		if updatedSM != nil {
			smObj = updatedSM
			restoreInterruptions, _, _ = unstructured.NestedInt64(updatedSM.Object, "status", "restoreInterruptions")
		}
	}
	var effectiveUploadBucket string
	if uploadBucketOverride != "" && c.isWritableBucket(uploadBucketOverride) {
		effectiveUploadBucket = uploadBucketOverride
	} else if wasInjectedPass1 && pass1UploadBucket != "" && c.isWritableBucket(pass1UploadBucket) {
		effectiveUploadBucket = pass1UploadBucket
	}
	if userSuppliedSnapshotBucket != "" && restoreTarget == "" {
		if c.isWritableBucket(userSuppliedSnapshotBucket) {
			effectiveUploadBucket = userSuppliedSnapshotBucket
			if !isDryRun && smObj != nil && uploadBucketOverride != effectiveUploadBucket {
				if updatedSM := c.persistUploadBucketOverrideOnHibernaut(ctx, smObj, ns, effectiveUploadBucket); updatedSM != nil {
					smObj = updatedSM
				}
			}
		} else {
			bktMsg := fmt.Sprintf(
				"User-supplied annotation %s=%q is not in the controller's writable bucket set and was stripped on first-launch Pod admission; configure gcs.bucket, gcs.localBucket, gcs.bucketsByQueue, or gcs.bucketsByZone to allow uploads to this bucket",
				annSnapshotBucket, userSuppliedSnapshotBucket,
			)
			admissionWarnings = append(admissionWarnings, bktMsg)
			if !isDryRun && c.canEmitEvents() {
				warnKey := fmt.Sprintf("snapshot-bucket-not-writable:%s/%s", ns, cmp.Or(target.HibernautName, pod.GenerateName, pod.Name, "pod"))
				if c.allowRateLimitedWarning(warnKey, 10*time.Minute) {
					var refs []events.ObjectRef
					if smObj != nil {
						refs = append(refs, events.RefFromUnstructured(smObj, "hibernaut.gke.io/v1alpha1", "Hibernaut"))
					}
					if ownerRef := resolvePodPrimaryOwnerObjectRef(&pod, ns); ownerRef.Name != "" {
						refs = append(refs, ownerRef)
					}
					if pod.Name != "" {
						refs = append(refs, events.RefFromPod(&pod))
					}
					c.emitEvent(ctx, corev1.EventTypeWarning, workload.EventReasonSnapshotBucketNotWritable, bktMsg, refs...)
				}
			}
		}
	}
	var tightMemAdvisory string
	if cuInterpose {
		if len(pod.Spec.Containers) > 1 && workload.ContainerGPUCount(&pod.Spec.Containers[0]) == 0 {
			c0Msg := fmt.Sprintf("Pod defines %d containers and containers[0] (%q) requests 0 nvidia.com/gpu while secondary container(s) request GPUs; Hibernaut checkpoints containers[0], so place the GPU container first in spec.containers",
				len(pod.Spec.Containers), pod.Spec.Containers[0].Name)
			admissionWarnings = append(admissionWarnings, c0Msg)
			if !isDryRun && c.canEmitEvents() {
				warnKey := fmt.Sprintf("container-zero-nogpu:%s/%s", ns, cmp.Or(target.HibernautName, pod.GenerateName, pod.Name, "pod"))
				if c.allowRateLimitedWarning(warnKey, 10*time.Minute) {
					var refs []events.ObjectRef
					if smObj != nil {
						refs = append(refs, events.RefFromUnstructured(smObj, "hibernaut.gke.io/v1alpha1", "Hibernaut"))
					}
					if pod.Name != "" {
						refs = append(refs, events.RefFromPod(&pod))
					}
					c.emitEvent(ctx, corev1.EventTypeWarning, events.ReasonContainerZeroNoGPU, c0Msg, refs...)
				}
			}
		}
		if tight, msg := inspectTightMemoryLimitAdvisory(&pod); tight {
			tightMemAdvisory = msg
			admissionWarnings = append(admissionWarnings, msg)
			if !isDryRun {
				warnKey := fmt.Sprintf("%s/%s", ns, cmp.Or(target.HibernautName, pod.GenerateName, pod.Name, "pod"))
				var refs []events.ObjectRef
				if smObj != nil {
					refs = append(refs, events.RefFromUnstructured(smObj, "hibernaut.gke.io/v1alpha1", "Hibernaut"))
				}
				if pod.Name != "" {
					refs = append(refs, events.RefFromPod(&pod))
				}
				c.emitMemoryLimitAdvisoryOnce(ctx, warnKey, msg, refs...)
			}
		}
	}
	if !c.stateBucketExplicit {
		var smLabels map[string]string
		if smObj != nil {
			smLabels = smObj.GetLabels()
		}
		if optedIn, trigger := hasCrossClusterOrStockoutOptIn(mergeStringMaps(smLabels, pod.Labels), mergeStringMaps(smAnns, pod.Annotations)); optedIn {
			admissionWarnings = append(admissionWarnings, c.crossClusterBucketUnsetMessage(trigger))
			if !isDryRun {
				warnKey := fmt.Sprintf("%s/%s", ns, cmp.Or(target.HibernautName, pod.GenerateName, pod.Name, "pod"))
				var refs []events.ObjectRef
				if smObj != nil && smObj.GetUID() != "" {
					refs = append(refs, events.RefFromUnstructured(smObj, "hibernaut.gke.io/v1alpha1", "Hibernaut"))
				}
				if pod.Name != "" {
					refs = append(refs, events.RefFromPod(&pod))
				}
				if len(refs) == 0 && smObj != nil {
					refs = append(refs, events.RefFromUnstructured(smObj, "hibernaut.gke.io/v1alpha1", "Hibernaut"))
				}
				c.emitCrossClusterBucketUnsetOnce(ctx, warnKey, trigger, refs...)
			}
		}
	}

	if gangCtx == nil {
		if resp := checkAgentNodeSelectorConflict(); resp != nil {
			return resp
		}
	}

	var ops []patchOp

	stripSpoofedLabels := req.Operation == "" || req.Operation == admissionv1.Create
	lbls := make(map[string]string, len(pod.Labels)+1)
	labelsChanged := false
	for k, v := range pod.Labels {
		if stripSpoofedLabels && strings.HasPrefix(k, "hibernaut.gke.io/") && !isAllowedUserPodLabel(k) {
			labelsChanged = true
			continue
		}
		lbls[k] = v
	}
	if hasTarget && target.HibernautName != "" {
		if lbls[workload.LabelMigration] != target.HibernautName {
			labelsChanged = true
		}
		lbls[workload.LabelMigration] = target.HibernautName
	}
	if labelsChanged {
		lblOp := "replace"
		if pod.Labels == nil {
			lblOp = "add"
		}
		ops = append(ops, patchOp{Op: lblOp, Path: "/metadata/labels", Value: lbls})
	}

	anns := make(map[string]string, len(pod.Annotations)+8)
	for _, k := range perfFeatureAnnotationKeys() {
		if v := strings.TrimSpace(smAnns[k]); v != "" {
			anns[k] = v
		}
	}
	for k, v := range pod.Annotations {
		anns[k] = v
	}
	anns[workload.AnnotationFallbackPolicy] = fallbackPolicy
	if hasTarget {
		anns["hibernaut.gke.io/migration-name"] = target.HibernautName
		anns[workload.AnnotationWorkloadKey] = target.LogicalKey
	}
	if restoreTarget != "" {
		anns[annRestoreFrom] = restoreTarget
		if restoreBucket != "" {
			// Always enforce the verified checkpoint bucket on restore;
			// never let a user-supplied snapshot-bucket override restoreBucket.
			anns[annSnapshotBucket] = restoreBucket
		}
	}
	if effectiveUploadBucket != "" {
		anns[workload.AnnotationUploadBucket] = effectiveUploadBucket
	}
	if cuInterpose {
		anns[podcontract.CuInterposeAnnotation] = "enabled"
		if tightMemAdvisory != "" {
			anns[annMemoryLimitAdvisory] = tightMemAdvisory
		}
	}
	if entrypointOnly {
		anns["hibernaut.gke.io/entrypoint-container"] = "true"
	}
	smForToken := cmp.Or(target.HibernautName, pod.Name, pod.GenerateName, "standalone")
	randNonce, nErr := internalauth.GenerateRandomHex(16)
	if nErr != nil || randNonce == "" {
		randNonce = fmt.Sprintf("nonce-%d", time.Now().UnixNano())
	}
	prestopNonce := internalauth.SignPass1ReinvocationNonce(
		c.effectivePass1SigningKey(),
		c.now().Unix(),
		randNonce,
		ns,
		pod.Name,
		pod.GenerateName,
		entrypointOnly,
	)
	if prestopNonce == "" {
		prestopNonce = randNonce
	}
	anns[internalauth.AnnPrestopNonce] = prestopNonce
	var prestopToken string
	if prestopKey := c.currentPrestopHMACKey(); len(prestopKey) > 0 {
		prestopToken = internalauth.ComputePrestopToken(prestopKey, ns, smForToken, prestopNonce)
		if prestopToken != "" {
			anns[internalauth.AnnPrestopAuth] = internalauth.PrestopAuthHMACV1
		}
	}
	anns["hibernaut.gke.io/injected"] = "true"
	annOp := "replace"
	if !hadIncomingAnnotations {
		annOp = "add"
	}
	ops = append(ops, patchOp{Op: annOp, Path: "/metadata/annotations", Value: anns})

	// Ensure at least 180s terminationGracePeriodSeconds so Kueue priority preemption
	// (API-initiated pod deletion) gives preStop enough headroom for max-VRAM 8-GPU checkpoints.
	grace := int64(180)
	if pod.Spec.TerminationGracePeriodSeconds != nil && *pod.Spec.TerminationGracePeriodSeconds > grace {
		grace = *pod.Spec.TerminationGracePeriodSeconds
	}
	graceOp := "replace"
	if pod.Spec.TerminationGracePeriodSeconds == nil {
		graceOp = "add"
	}
	ops = append(ops, patchOp{Op: graceOp, Path: "/spec/terminationGracePeriodSeconds", Value: grace})

	secCtx := pod.Spec.SecurityContext
	if secCtx == nil {
		secCtx = &corev1.PodSecurityContext{}
	}
	hasCustomLocalhostSeccomp := secCtx.SeccompProfile != nil &&
		secCtx.SeccompProfile.Type == corev1.SeccompProfileTypeLocalhost &&
		secCtx.SeccompProfile.LocalhostProfile != nil &&
		strings.TrimSpace(*secCtx.SeccompProfile.LocalhostProfile) != ""
	if !hasCustomLocalhostSeccomp {
		secCtx.SeccompProfile = &corev1.SeccompProfile{
			Type:             corev1.SeccompProfileTypeLocalhost,
			LocalhostProfile: ptr.To(internalauth.SeccompProfileRelPath),
		}
	}
	secOp := "replace"
	if pod.Spec.SecurityContext == nil {
		secOp = "add"
	}
	ops = append(ops, patchOp{Op: secOp, Path: "/spec/securityContext", Value: secCtx})

	volumes := pod.Spec.Volumes
	hasControlVol := false
	hasDshmVol := false
	hasSnapshotCudaVol := false
	existingVolNames := make(map[string]bool, len(volumes)+4)
	for _, v := range volumes {
		existingVolNames[v.Name] = true
		switch v.Name {
		case "snapshot-control":
			hasControlVol = true
		case "dshm":
			hasDshmVol = true
		case "snapshot-cuda":
			hasSnapshotCudaVol = true
		}
	}
	if !hasControlVol {
		volumes = append(volumes, corev1.Volume{
			Name: "snapshot-control",
			VolumeSource: corev1.VolumeSource{
				EmptyDir: &corev1.EmptyDirVolumeSource{
					Medium: corev1.StorageMediumMemory,
				},
			},
		})
	}
	if !hasDshmVol {
		volumes = append(volumes, corev1.Volume{
			Name: "dshm",
			VolumeSource: corev1.VolumeSource{
				EmptyDir: &corev1.EmptyDirVolumeSource{
					Medium: corev1.StorageMediumMemory,
				},
			},
		})
	}
	if cuInterpose && restoreTarget == "" && !hasSnapshotCudaVol {
		volumes = append(volumes, corev1.Volume{
			Name: "snapshot-cuda",
			VolumeSource: corev1.VolumeSource{
				EmptyDir: &corev1.EmptyDirVolumeSource{
					Medium: corev1.StorageMediumMemory,
				},
			},
		})
	}
	for i := range pod.Spec.Containers {
		roRoot := false
		if pod.Spec.Containers[i].SecurityContext != nil && pod.Spec.Containers[i].SecurityContext.ReadOnlyRootFilesystem != nil {
			roRoot = *pod.Spec.Containers[i].SecurityContext.ReadOnlyRootFilesystem
		}
		if !roRoot {
			continue
		}
		hasTmp := false
		hasCriuWork := false
		for _, m := range pod.Spec.Containers[i].VolumeMounts {
			switch strings.TrimRight(strings.TrimSpace(m.MountPath), "/") {
			case "/tmp":
				hasTmp = true
			case "/var/criu-work":
				hasCriuWork = true
			}
		}
		tmpVolName := workload.HibernautTmpVolumeName(i)
		if !hasTmp && !existingVolNames[tmpVolName] {
			existingVolNames[tmpVolName] = true
			volumes = append(volumes, corev1.Volume{
				Name: tmpVolName,
				VolumeSource: corev1.VolumeSource{
					EmptyDir: &corev1.EmptyDirVolumeSource{},
				},
			})
		}
		criuWorkVolName := workload.HibernautCriuWorkVolumeName(i)
		if !hasCriuWork && !existingVolNames[criuWorkVolName] {
			existingVolNames[criuWorkVolName] = true
			volumes = append(volumes, corev1.Volume{
				Name: criuWorkVolName,
				VolumeSource: corev1.VolumeSource{
					EmptyDir: &corev1.EmptyDirVolumeSource{},
				},
			})
		}
	}
	volOp := "replace"
	if len(pod.Spec.Volumes) == 0 {
		volOp = "add"
	}
	ops = append(ops, patchOp{Op: volOp, Path: "/spec/volumes", Value: volumes})

	containers := pod.Spec.Containers
	if len(containers) > 0 {
		for i := range containers {
			// X-SECCOMP-1: Rewrite container-level RuntimeDefault seccomp to hibernaut-runtime-default.json
			// so container-level seccomp cannot override pod-level io_uring and AMX protections.
			if containers[i].SecurityContext != nil &&
				containers[i].SecurityContext.SeccompProfile != nil &&
				containers[i].SecurityContext.SeccompProfile.Type == corev1.SeccompProfileTypeRuntimeDefault {
				scCopy := containers[i].SecurityContext.DeepCopy()
				scCopy.SeccompProfile = &corev1.SeccompProfile{
					Type:             corev1.SeccompProfileTypeLocalhost,
					LocalhostProfile: ptr.To(internalauth.SeccompProfileRelPath),
				}
				containers[i].SecurityContext = scCopy
			}
			// (c) / Ensure isolated per-container writable /tmp and /var/criu-work
			// emptyDir mounts when readOnlyRootFilesystem is enabled (never shared across containers).
			roRoot := false
			if containers[i].SecurityContext != nil && containers[i].SecurityContext.ReadOnlyRootFilesystem != nil {
				roRoot = *containers[i].SecurityContext.ReadOnlyRootFilesystem
			}
			if roRoot {
				hasTmp := false
				hasCriuWork := false
				for _, m := range containers[i].VolumeMounts {
					switch strings.TrimRight(strings.TrimSpace(m.MountPath), "/") {
					case "/tmp":
						hasTmp = true
					case "/var/criu-work":
						hasCriuWork = true
					}
				}
				if !hasTmp {
					containers[i].VolumeMounts = append(containers[i].VolumeMounts, corev1.VolumeMount{
						Name:      workload.HibernautTmpVolumeName(i),
						MountPath: "/tmp",
					})
				}
				if !hasCriuWork {
					containers[i].VolumeMounts = append(containers[i].VolumeMounts, corev1.VolumeMount{
						Name:      workload.HibernautCriuWorkVolumeName(i),
						MountPath: "/var/criu-work",
					})
				}
			}
		}
		hasControlMount := false
		hasShmMount := false
		hasCudaMount := false
		for _, m := range containers[0].VolumeMounts {
			if m.MountPath == "/snapshot-control" {
				hasControlMount = true
			}
			if m.MountPath == "/dev/shm" {
				hasShmMount = true
			}
			if m.MountPath == podcontract.CuInterposeMountPath {
				hasCudaMount = true
			}
		}
		if !hasControlMount {
			containers[0].VolumeMounts = append(containers[0].VolumeMounts, corev1.VolumeMount{
				Name:      "snapshot-control",
				MountPath: "/snapshot-control",
			})
		}
		if !hasShmMount {
			containers[0].VolumeMounts = append(containers[0].VolumeMounts, corev1.VolumeMount{
				Name:      "dshm",
				MountPath: "/dev/shm",
			})
		}
		if cuInterpose && restoreTarget == "" && !hasCudaMount {
			containers[0].VolumeMounts = append(containers[0].VolumeMounts, corev1.VolumeMount{
				Name:      "snapshot-cuda",
				MountPath: podcontract.CuInterposeMountPath,
				ReadOnly:  true,
			})
		}

		defaultEnvs := []corev1.EnvVar{
			{Name: podcontract.SnapshotControlDirEnv, Value: podcontract.SnapshotControlMountPath},
			{Name: "HIBERNAUT_ABSORB_SIGTERM", Value: "1"},
		}
		if cuInterpose {
			cuEnvs := []corev1.EnvVar{
				{Name: "NCCL_NVLS_ENABLE", Value: "0"},
				{Name: "NCCL_SOCKET_IFNAME", Value: "lo"},
				{Name: "GLOO_SOCKET_IFNAME", Value: "lo"},
			}
			if parseControllerBool(anns[annCuInterposeCarriersForAll], c.cuInterposeCarriersForAll) {
				cuEnvs = append(cuEnvs, corev1.EnvVar{Name: "CUINTERPOSE_CARRIERS_FOR_ALL", Value: "1"})
			}
			for _, tuneKey := range []string{"CUINTERPOSE_SIDECAR_WINDOW_MIB", "CUINTERPOSE_DMA_STREAMS", "CUINTERPOSE_CARRIER_MIN_BYTES"} {
				if tv := strings.TrimSpace(os.Getenv(tuneKey)); tv != "" {
					cuEnvs = append(cuEnvs, corev1.EnvVar{Name: tuneKey, Value: tv})
				}
			}
			defaultEnvs = append(defaultEnvs, cuEnvs...)
		}

		if len(containers[0].Command) > 0 {
			coldStartCmd := append(append([]string(nil), containers[0].Command...), containers[0].Args...)
			if cuInterpose {
				prefix := podcontract.CuInterposeLauncherPrefix()
				if len(coldStartCmd) < len(prefix) || !slices.Equal(coldStartCmd[:len(prefix)], prefix) {
					coldStartCmd = append(prefix, coldStartCmd...)
				}
			}
			if coldCmdJSON, err := json.Marshal(coldStartCmd); err == nil {
				defaultEnvs = append(defaultEnvs, corev1.EnvVar{
					Name:  podcontract.ColdRestartCommandEnv,
					Value: string(coldCmdJSON),
				})
			}
		} else if len(containers[0].Args) > 0 {
			if origArgsJSON, err := json.Marshal(containers[0].Args); err == nil {
				defaultEnvs = append(defaultEnvs, corev1.EnvVar{
					Name:  workload.OriginalArgsEnv,
					Value: string(origArgsJSON),
				})
			}
		}

		for _, de := range defaultEnvs {
			found := false
			for _, existing := range containers[0].Env {
				if existing.Name == de.Name {
					found = true
					break
				}
			}
			if !found {
				containers[0].Env = append(containers[0].Env, de)
			}
		}

		q := url.Values{}
		q.Set("ns", ns)
		if hasTarget {
			q.Set("sm", target.HibernautName)
		} else {
			q.Set("sm", smForToken)
		}
		if pod.Name != "" {
			q.Set("pod", pod.Name)
		}
		var preservedPostStart *corev1.LifecycleHandler
		if restoreTarget == "" && containers[0].Lifecycle != nil && containers[0].Lifecycle.PostStart != nil {
			preservedPostStart = containers[0].Lifecycle.PostStart.DeepCopy()
		}
		hadUserPreStop := containers[0].Lifecycle != nil &&
			containers[0].Lifecycle.PreStop != nil &&
			!isHibernautPreStopHandler(containers[0].Lifecycle.PreStop)
		var prestopHeaders []corev1.HTTPHeader
		if prestopToken != "" {
			prestopHeaders = []corev1.HTTPHeader{
				{Name: internalauth.HeaderPrestopToken, Value: prestopToken},
			}
		}
		containers[0].Lifecycle = &corev1.Lifecycle{
			PostStart: preservedPostStart,
			PreStop: &corev1.LifecycleHandler{
				HTTPGet: &corev1.HTTPGetAction{
					Host:        "127.0.0.1",
					Port:        intstr.FromInt32(18443),
					Path:        "/prestop?" + q.Encode(),
					Scheme:      corev1.URISchemeHTTP,
					HTTPHeaders: prestopHeaders,
				},
			},
		}

		advisoryRefs := func() []events.ObjectRef {
			var refs []events.ObjectRef
			if smObj != nil {
				refs = append(refs, events.RefFromUnstructured(smObj, "hibernaut.gke.io/v1alpha1", "Hibernaut"))
			}
			if ownerRef := resolvePodPrimaryOwnerObjectRef(&pod, ns); ownerRef.Name != "" {
				refs = append(refs, ownerRef)
			}
			if pod.Name != "" {
				refs = append(refs, events.RefFromPod(&pod))
			}
			return refs
		}
		if hadUserPreStop {
			preStopMsg := fmt.Sprintf("Container %q previously defined a custom lifecycle.preStop hook, which Hibernaut replaced with its Spot preemption checkpoint trigger (/prestop on 127.0.0.1:18443)", containers[0].Name)
			admissionWarnings = append(admissionWarnings, preStopMsg)
			if !isDryRun && c.canEmitEvents() {
				warnKey := fmt.Sprintf("prestop-overwritten:%s/%s", ns, cmp.Or(target.HibernautName, pod.GenerateName, pod.Name, "pod"))
				if c.allowRateLimitedWarning(warnKey, 10*time.Minute) {
					c.emitEvent(ctx, corev1.EventTypeWarning, events.ReasonPreStopHookOverwritten, preStopMsg, advisoryRefs()...)
				}
			}
		}
		if execProbeContainer := findFirstExecProbeContainer(containers, pod.Spec.InitContainers); execProbeContainer != "" {
			probeMsg := fmt.Sprintf("Container %q defines an exec probe (livenessProbe, readinessProbe, or startupProbe); after CRIU warm restore, kubelet exec probes run in a fresh container child process outside the restored CUDA/LD_PRELOAD state (prefer HTTP/TCP probes where possible)", execProbeContainer)
			if !isDryRun && c.canEmitEvents() {
				warnKey := fmt.Sprintf("exec-probe-note:%s/%s", ns, cmp.Or(target.HibernautName, pod.GenerateName, pod.Name, "pod"))
				if c.allowRateLimitedWarning(warnKey, 10*time.Minute) {
					c.emitEvent(ctx, corev1.EventTypeWarning, events.ReasonExecProbeNamespaceNote, probeMsg, advisoryRefs()...)
				}
			}
		}

		if restoreTarget != "" {
			containers[0].Command = []string{"/snapshot-control/snapshot-restore-proxy"}
			containers[0].Args = nil
			if execProbeWarn := extendContainerProbesForWarmRestore(&containers[0], rayWarmRestoreProbeWindowSec(gangCtx)); execProbeWarn != "" {
				admissionWarnings = append(admissionWarnings, execProbeWarn)
				if !isDryRun && c.canEmitEvents() {
					warnKey := fmt.Sprintf("restore-exec-probe:%s/%s", ns, cmp.Or(target.HibernautName, pod.GenerateName, pod.Name, "pod"))
					if c.allowRateLimitedWarning(warnKey, 10*time.Minute) {
						var refs []events.ObjectRef
						if smObj != nil {
							refs = append(refs, events.RefFromUnstructured(smObj, "hibernaut.gke.io/v1alpha1", "Hibernaut"))
						}
						if pod.Name != "" {
							refs = append(refs, events.RefFromPod(&pod))
						}
						c.emitEvent(ctx, corev1.EventTypeWarning, events.ReasonRestoreExecProbeWarning, execProbeWarn, refs...)
					}
				}
			}
		} else if cuInterpose {
			if len(containers[0].Command) > 0 {
				prefix := podcontract.CuInterposeLauncherPrefix()
				if len(containers[0].Command) < len(prefix) || !slices.Equal(containers[0].Command[:len(prefix)], prefix) {
					containers[0].Command = append(prefix, containers[0].Command...)
				}
			} else {
				// ENTRYPOINT-only container (such as a PyTorch image without explicit command):
				// inject LD_PRELOAD directly while preserving the image's native ENTRYPOINT and Args.
				containers[0].Env = prependLDPreload(containers[0].Env, podcontract.CuInterposeLibraryPath)
			}
		}
		ops = append(ops, patchOp{Op: "replace", Path: "/spec/containers", Value: containers})
	}

	initImg := cmp.Or(strings.TrimSpace(c.initImage), defaultHibernautInitImage)
	initSecCtx := buildInjectedInitSecurityContext(pod.Spec.SecurityContext)
	baseInitContainers := filterOutHibernautInitContainers(pod.Spec.InitContainers)
	for i := range baseInitContainers {
		// Rewrite RuntimeDefault seccomp on native sidecar initContainers
		// (restartPolicy == Always) to hibernaut-runtime-default.json so sidecar
		// containers cannot bypass pod-level io_uring and AMX protections.
		if baseInitContainers[i].RestartPolicy != nil &&
			*baseInitContainers[i].RestartPolicy == corev1.ContainerRestartPolicyAlways &&
			baseInitContainers[i].SecurityContext != nil &&
			baseInitContainers[i].SecurityContext.SeccompProfile != nil &&
			baseInitContainers[i].SecurityContext.SeccompProfile.Type == corev1.SeccompProfileTypeRuntimeDefault {
			scCopy := baseInitContainers[i].SecurityContext.DeepCopy()
			scCopy.SeccompProfile = &corev1.SeccompProfile{
				Type:             corev1.SeccompProfileTypeLocalhost,
				LocalhostProfile: ptr.To(internalauth.SeccompProfileRelPath),
			}
			baseInitContainers[i].SecurityContext = scCopy
		}
	}
	if restoreTarget == "" {
		initContainers := baseInitContainers
		if cuInterpose {
			initContainers = append([]corev1.Container{
				{
					Name:            "hibernaut-cuinterpose-init",
					Image:           initImg,
					ImagePullPolicy: corev1.PullIfNotPresent,
					SecurityContext: initSecCtx,
					Command: []string{
						"/bin/sh",
						"-c",
						`chmod 0755 /snapshot-control 2>/dev/null || true; chmod 0755 /tmp/snapshot-cuda 2>/dev/null || true; for b in cuinterpose-launch libcuinterpose.so libcuinterpose_core.so; do rm -f "/tmp/snapshot-cuda/.$b.tmp" && cp -f "/snapshot-binaries/snapshot-cuda/$b" "/tmp/snapshot-cuda/.$b.tmp" && if [ "$b" = "cuinterpose-launch" ]; then chmod 0755 "/tmp/snapshot-cuda/.$b.tmp"; else chmod 0644 "/tmp/snapshot-cuda/.$b.tmp"; fi && mv -f "/tmp/snapshot-cuda/.$b.tmp" "/tmp/snapshot-cuda/$b" || exit 1; done && /tmp/snapshot-cuda/cuinterpose-launch --library /tmp/snapshot-cuda/libcuinterpose.so -- /bin/true && rm -f /snapshot-control/.restore-complete.tmp && printf 'pid=1\n' > /snapshot-control/.restore-complete.tmp && chmod 0644 /snapshot-control/.restore-complete.tmp && mv -f /snapshot-control/.restore-complete.tmp /snapshot-control/restore-complete`,
					},
					VolumeMounts: []corev1.VolumeMount{
						{Name: "snapshot-cuda", MountPath: podcontract.CuInterposeMountPath},
						{Name: "snapshot-control", MountPath: "/snapshot-control"},
					},
				},
			}, initContainers...)
		} else {
			initContainers = append([]corev1.Container{
				{
					Name:            "hibernaut-control-init",
					Image:           initImg,
					ImagePullPolicy: corev1.PullIfNotPresent,
					SecurityContext: initSecCtx,
					Command: []string{
						"/bin/sh",
						"-c",
						`chmod 0755 /snapshot-control 2>/dev/null || true; rm -f /snapshot-control/.restore-complete.tmp && printf 'pid=1\n' > /snapshot-control/.restore-complete.tmp && chmod 0644 /snapshot-control/.restore-complete.tmp && mv -f /snapshot-control/.restore-complete.tmp /snapshot-control/restore-complete`,
					},
					VolumeMounts: []corev1.VolumeMount{
						{Name: "snapshot-control", MountPath: "/snapshot-control"},
					},
				},
			}, initContainers...)
		}
		initOp := "replace"
		if len(pod.Spec.InitContainers) == 0 && !wasInjectedPass1 {
			initOp = "add"
		}
		ops = append(ops, patchOp{Op: initOp, Path: "/spec/initContainers", Value: initContainers})
	} else {
		initContainers := baseInitContainers
		initContainers = append([]corev1.Container{
			{
				Name:            "hibernaut-restore-init",
				Image:           initImg,
				ImagePullPolicy: corev1.PullIfNotPresent,
				SecurityContext: initSecCtx,
				Command: []string{
					"/bin/sh",
					"-c",
					`chmod 0755 /snapshot-control 2>/dev/null || true; rm -f /snapshot-control/.snapshot-restore-proxy.tmp && cp -f /snapshot-binaries/snapshot-restore-proxy /snapshot-control/.snapshot-restore-proxy.tmp && chmod 0755 /snapshot-control/.snapshot-restore-proxy.tmp && mv -f /snapshot-control/.snapshot-restore-proxy.tmp /snapshot-control/snapshot-restore-proxy && rm -f /snapshot-control/restore-complete /snapshot-control/restore-failed`,
				},
				VolumeMounts: []corev1.VolumeMount{
					{Name: "snapshot-control", MountPath: "/snapshot-control"},
				},
			},
		}, initContainers...)
		initOp := "replace"
		if len(pod.Spec.InitContainers) == 0 && !wasInjectedPass1 {
			initOp = "add"
		}
		ops = append(ops, patchOp{Op: initOp, Path: "/spec/initContainers", Value: initContainers})
	}

	var extraPreferredTerms []corev1.PreferredSchedulingTerm
	if cuInterpose && c.capacityAdvisor != nil {
		extraPreferredTerms = append(extraPreferredTerms, c.capacityAdvisor.PreferredZoneTermsForPodNonBlocking(&pod)...)
	}
	if !cuInterpose && restoreTarget != "" {
		sourceFamily := c.resolveCPURestoreSourceMachineFamily(ctx, ns, target.HibernautName, smObj, restoreInterruptions, preemptedNode, currentNode)
		if prefTerm, ok := workload.BuildCPURestoreMachineFamilyPreference(&pod, sourceFamily); ok {
			extraPreferredTerms = append(extraPreferredTerms, prefTerm)
		}
	} else if !cuInterpose && restoreTarget == "" && !isDryRun && target.HibernautName != "" {
		c.clearMigrationSourceMachineFamily(ns, target.HibernautName)
		if smObj != nil {
			if anns := smObj.GetAnnotations(); anns != nil && strings.TrimSpace(anns[workload.AnnotationSourceMachineFamily]) != "" {
				clearCtx, cancelClear := context.WithTimeout(ctx, 1500*time.Millisecond)
				c.persistSourceMachineFamilyOnHibernautWithClient(clearCtx, c.webhookDynamicClient(), ns, target.HibernautName, "")
				cancelClear()
			}
		}
	}
	var softAvoidCandidates []string
	if !antiAffinityRelaxed {
		softAvoidCandidates = append(softAvoidCandidates, preemptedNode)
		softAvoidCandidates = append(softAvoidCandidates, failedRestoreNodes...)
	}
	activeHostFaultNodes := c.resolveActiveHostFaultAvoidNodes(rawHostFaultNodes, c.now())
	var requiredAvoidNodes []string
	var requiredAvoidAccels []string
	if restoreTarget != "" {
		// Keep incompatibleRestoreNodes, active TTL-bounded hostFaultRestoreNodes, and
		// incompatibleAccelerators hard-avoided in RequiredDuringSchedulingIgnoredDuringExecution
		// even when antiAffinityRelaxed == true.
		requiredAvoidNodes = dedupTrimmedStrings(append(append([]string(nil), incompatibleRestoreNodes...), activeHostFaultNodes...)...)
		requiredAvoidAccels = dedupTrimmedStrings(incompatibleAccelerators...)
	} else if len(activeHostFaultNodes) > 0 {
		// Keep active TTL-bounded hostFaultRestoreNodes hard-avoided on ColdRestart replacement
		// Pods as well, so an uncordoned node with a dead GPU does not trap ColdRestart Pods in
		// a crash loop within the bounded avoidance TTL.
		requiredAvoidNodes = activeHostFaultNodes
	}
	preferredAvoidNodes := dedupTrimmedStrings(softAvoidCandidates...)
	if len(preferredAvoidNodes) > 0 {
		extraPreferredTerms = append(extraPreferredTerms, corev1.PreferredSchedulingTerm{
			Weight: 100,
			Preference: corev1.NodeSelectorTerm{
				MatchExpressions: []corev1.NodeSelectorRequirement{
					{
						Key:      "kubernetes.io/hostname",
						Operator: corev1.NodeSelectorOpNotIn,
						Values:   preferredAvoidNodes,
					},
				},
			},
		})
	}
	var requiredMatchExprs []corev1.NodeSelectorRequirement
	if cuInterpose {
		verifiedCC, ccWarnings := c.inspectPodComputeClass(ctx, &pod, smObj, isDryRun)
		if len(ccWarnings) > 0 {
			admissionWarnings = append(admissionWarnings, ccWarnings...)
		}
		if len(c.agentNodeSelector) > 0 && !verifiedCC {
			selKeys := make([]string, 0, len(c.agentNodeSelector))
			for k := range c.agentNodeSelector {
				selKeys = append(selKeys, k)
			}
			slices.Sort(selKeys)
			for _, k := range selKeys {
				requiredMatchExprs = append(requiredMatchExprs, corev1.NodeSelectorRequirement{
					Key:      k,
					Operator: corev1.NodeSelectorOpIn,
					Values:   []string{c.agentNodeSelector[k]},
				})
			}
		}
	} else if !verifiedCPUCC {
		// Non-ComputeClass CPU-only path: pin to effectiveCPUSelector and keep 0-GPU Pods off
		// GPU and TPU nodes (copied GPU templates often carry GPU tolerations). On verified
		// CPU-only ComputeClasses with nodePoolAutoCreation.enabled, omit extra nodeAffinity so
		// GKE NAP 0->1 scale-up works cleanly.
		selKeys := make([]string, 0, len(effectiveCPUSelector))
		for k := range effectiveCPUSelector {
			selKeys = append(selKeys, k)
		}
		slices.Sort(selKeys)
		for _, k := range selKeys {
			requiredMatchExprs = append(requiredMatchExprs, corev1.NodeSelectorRequirement{
				Key:      k,
				Operator: corev1.NodeSelectorOpIn,
				Values:   []string{effectiveCPUSelector[k]},
			})
		}
		requiredMatchExprs = append(requiredMatchExprs,
			corev1.NodeSelectorRequirement{
				Key:      "cloud.google.com/gke-accelerator",
				Operator: corev1.NodeSelectorOpDoesNotExist,
			},
			corev1.NodeSelectorRequirement{
				Key:      "nvidia.com/gpu.present",
				Operator: corev1.NodeSelectorOpNotIn,
				Values:   []string{"true"},
			},
			corev1.NodeSelectorRequirement{
				Key:      "cloud.google.com/gke-tpu-accelerator",
				Operator: corev1.NodeSelectorOpDoesNotExist,
			},
			corev1.NodeSelectorRequirement{
				Key:      "kubernetes.io/arch",
				Operator: corev1.NodeSelectorOpIn,
				Values:   []string{"amd64"},
			},
			corev1.NodeSelectorRequirement{
				Key:      "kubernetes.io/os",
				Operator: corev1.NodeSelectorOpIn,
				Values:   []string{"linux"},
			},
		)
	}
	if len(requiredAvoidNodes) > 0 {
		requiredMatchExprs = append(requiredMatchExprs, corev1.NodeSelectorRequirement{
			Key:      "kubernetes.io/hostname",
			Operator: corev1.NodeSelectorOpNotIn,
			Values:   requiredAvoidNodes,
		})
	}
	if len(requiredAvoidAccels) > 0 {
		requiredMatchExprs = append(requiredMatchExprs, corev1.NodeSelectorRequirement{
			Key:      "cloud.google.com/gke-accelerator",
			Operator: corev1.NodeSelectorOpNotIn,
			Values:   requiredAvoidAccels,
		})
	}
	if len(extraPreferredTerms) > 0 || len(requiredMatchExprs) > 0 {
		var affinity *corev1.Affinity
		if pod.Spec.Affinity != nil {
			affinity = pod.Spec.Affinity.DeepCopy()
		} else {
			affinity = &corev1.Affinity{}
		}
		if affinity.NodeAffinity == nil {
			affinity.NodeAffinity = &corev1.NodeAffinity{}
		}
		if len(extraPreferredTerms) > 0 {
			affinity.NodeAffinity.PreferredDuringSchedulingIgnoredDuringExecution = appendDedupPreferredTerms(
				affinity.NodeAffinity.PreferredDuringSchedulingIgnoredDuringExecution,
				extraPreferredTerms...,
			)
		}
		if len(requiredMatchExprs) > 0 {
			if affinity.NodeAffinity.RequiredDuringSchedulingIgnoredDuringExecution == nil {
				affinity.NodeAffinity.RequiredDuringSchedulingIgnoredDuringExecution = &corev1.NodeSelector{}
			}
			reqSel := affinity.NodeAffinity.RequiredDuringSchedulingIgnoredDuringExecution
			if len(reqSel.NodeSelectorTerms) == 0 {
				reqSel.NodeSelectorTerms = []corev1.NodeSelectorTerm{
					{MatchExpressions: append([]corev1.NodeSelectorRequirement(nil), requiredMatchExprs...)},
				}
			} else {
				for i := range reqSel.NodeSelectorTerms {
					reqSel.NodeSelectorTerms[i].MatchExpressions = appendDedupMatchExpressions(reqSel.NodeSelectorTerms[i].MatchExpressions, requiredMatchExprs...)
				}
			}
		}
		affOp := "replace"
		if pod.Spec.Affinity == nil && !wasInjectedPass1 {
			affOp = "add"
		}
		ops = append(ops, patchOp{Op: affOp, Path: "/spec/affinity", Value: affinity})
	}

	if gangCtx == nil {
		if resp := recheckCollision(); resp != nil {
			return resp
		}
		if wasInjectedPass1 && rawGangShape.hadGangStamp {
			if rawGangShape.hadAliases {
				aliases := pod.Spec.HostAliases
				if aliases == nil {
					aliases = []corev1.HostAlias{}
				}
				ops = append(ops, patchOp{Op: "replace", Path: "/spec/hostAliases", Value: aliases})
			}
			if rawGangShape.hadGates {
				gates := pod.Spec.SchedulingGates
				if gates == nil {
					gates = []corev1.PodSchedulingGate{}
				}
				ops = append(ops, patchOp{Op: "replace", Path: "/spec/schedulingGates", Value: gates})
			}
		}
	}

	ops = c.gangAmendPatch(gangCtx, &pod, restoreTarget, cuInterpose, initImg, initSecCtx, ops)
	patchBytes, err := json.Marshal(ops)
	if err != nil {
		c.log.Error(err, "Failed to marshal webhook patch")
		return &admissionv1.AdmissionResponse{
			Allowed: false,
			Result: &metav1.Status{
				Status:  metav1.StatusFailure,
				Message: fmt.Sprintf("failed to marshal webhook patch: %v", err),
				Reason:  metav1.StatusReasonInternalError,
				Code:    http.StatusInternalServerError,
			},
		}
	}

	c.log.Info("Mutated Spot training Pod",
		"hibernaut", target.HibernautName,
		"workloadKind", target.WorkloadKind,
		"cuInterpose", cuInterpose,
		"entrypointOnly", entrypointOnly,
		"restoreFrom", restoreTarget,
		"avoidNode", preemptedNode,
		"preferredAvoidNodes", preferredAvoidNodes,
		"requiredAvoidNodes", requiredAvoidNodes,
	)

	pt := admissionv1.PatchTypeJSONPatch
	return &admissionv1.AdmissionResponse{
		Allowed:   true,
		Patch:     patchBytes,
		PatchType: &pt,
		Warnings:  admissionWarnings,
	}
}

func (c *Controller) effectiveCPUAgentNodeSelector() map[string]string {
	if c == nil || len(c.cpuAgentNodeSelector) == 0 {
		return nil
	}
	return c.cpuAgentNodeSelector
}

func (c *Controller) respondCPUOnlyAdmissionBypass(
	ctx context.Context,
	pod *corev1.Pod,
	ns string,
	target workload.Target,
	hadIncomingAnnotations, wasInjectedPass1 bool,
	rawGangShape gangRawPodShape,
	isDryRun bool,
	cpuBypassReason string,
) *admissionv1.AdmissionResponse {
	if !isDryRun {
		recordWebhookBypassed(workload.EventReasonCPUOnlyUnsupported)
		if c.canEmitEvents() {
			ownerRef := resolvePodPrimaryOwnerObjectRef(pod, ns)
			warnKey := fmt.Sprintf("cpu-unsup:%s/%s/%s", ns, cmp.Or(target.WorkloadKind, ownerRef.Kind, "Pod"), cmp.Or(target.WorkloadName, ownerRef.Name, pod.Name, pod.GenerateName, "pod"))
			if c.allowRateLimitedWarning(warnKey, 10*time.Minute) {
				var refs []events.ObjectRef
				if pod.Name != "" {
					refs = append(refs, events.RefFromPod(pod))
				}
				if ownerRef.Name != "" {
					refs = append(refs, ownerRef)
				}
				c.emitEvent(ctx, corev1.EventTypeWarning, workload.EventReasonCPUOnlyUnsupported, cpuBypassReason, refs...)
			}
		}
	}
	if isDryRun && !wasInjectedPass1 {
		return &admissionv1.AdmissionResponse{Allowed: true, Warnings: []string{cpuBypassReason}}
	}
	return c.buildSanitizedBypassAdmissionResponseWithGang(pod, hadIncomingAnnotations, wasInjectedPass1, rawGangShape.hadAliases && rawGangShape.hadGangStamp, rawGangShape.hadGates && rawGangShape.hadGangStamp, cpuBypassReason)
}

func hibernautHasActiveSnapshotOrRestore(sm *unstructured.Unstructured) bool {
	if sm == nil {
		return false
	}
	phase, _, _ := unstructured.NestedString(sm.Object, "status", "phase")
	phase = strings.TrimSpace(phase)
	if phase == "Completed" || phase == "Failed" {
		return false
	}
	if lastSnap, _, _ := unstructured.NestedString(sm.Object, "status", "lastSnapshotID"); strings.TrimSpace(lastSnap) != "" {
		return true
	}
	if inProg, _, _ := unstructured.NestedString(sm.Object, "status", "inProgressSnapshotID"); strings.TrimSpace(inProg) != "" {
		return true
	}
	switch phase {
	case "Snapshotting", "Migrating", "Restoring", "Resumed", "Suspended":
		return true
	}
	return false
}

// evaluateCPUOnlyPodAdmissionDetailed implements the fail-open admission predicate for
// 0-GPU/0-TPU Pods, distinguishing static bypasses (isStaticBypass=true) from dynamic
// cache/ComputeClass checks (isStaticBypass=false) so active snapshot continuations can
// still be admitted during transient 0-Ready-node outages.
func (c *Controller) evaluateCPUOnlyPodAdmissionDetailed(ctx context.Context, pod *corev1.Pod) (allowed bool, verifiedCPUCC bool, isStaticBypass bool, effectiveCPUSelector map[string]string, bypassReason string) {
	effectiveCPUSelector = c.effectiveCPUAgentNodeSelector()
	if staticBypass, reason := workload.EvaluateZeroGPUStaticBypass(pod, effectiveCPUSelector); staticBypass {
		return false, false, true, effectiveCPUSelector, reason
	}
	if len(effectiveCPUSelector) == 0 {
		return false, false, true, nil, "Pod requests 0 nvidia.com/gpu and CPU-only checkpointing is not configured (HIBERNAUT_CPU_AGENT_NODE_SELECTOR unset); bypassing Hibernaut mutation"
	}
	ccName := ""
	if pod != nil && pod.Spec.NodeSelector != nil {
		ccName = strings.TrimSpace(pod.Spec.NodeSelector["cloud.google.com/compute-class"])
	}
	if ccName != "" {
		ccObj := c.lookupComputeClassObject(ctx, ccName)
		if ok, reason := workload.ValidateCPUOnlyComputeClass(ccObj, effectiveCPUSelector); !ok {
			// A fetched, non-nil ComputeClass that fails CPU-only validation (for example GPU,
			// TPU, ARM64, or missing nodePoolAutoCreation/nodeLabels) is statically ineligible.
			// When ccObj == nil (lookup failed/not found, e.g., transient standby GET timeout),
			// keep isStaticBypass=false so active continuation restores are not dropped.
			return false, false, ccObj != nil, effectiveCPUSelector, fmt.Sprintf("Pod requests 0 nvidia.com/gpu targeting ComputeClass %q which is not eligible for CPU-only checkpointing (%s); bypassing Hibernaut mutation", ccName, reason)
		}
		return true, true, false, effectiveCPUSelector, ""
	}
	if !c.hasMatchingReadyCPUAgentNodeInCache(effectiveCPUSelector, pod) {
		return false, false, false, effectiveCPUSelector, "Pod requests 0 nvidia.com/gpu and no Ready amd64/linux non-GPU/non-TPU node matching HIBERNAUT_CPU_AGENT_NODE_SELECTOR and Pod scheduling constraints exists in the informer cache; bypassing Hibernaut mutation"
	}
	return true, false, false, effectiveCPUSelector, ""
}

// evaluateCPUOnlyPodAdmission implements the fail-open admission predicate for 0-GPU/0-TPU Pods.
func (c *Controller) evaluateCPUOnlyPodAdmission(ctx context.Context, pod *corev1.Pod) (allowed bool, verifiedCPUCC bool, effectiveCPUSelector map[string]string, bypassReason string) {
	allowed, verifiedCPUCC, _, effectiveCPUSelector, bypassReason = c.evaluateCPUOnlyPodAdmissionDetailed(ctx, pod)
	return allowed, verifiedCPUCC, effectiveCPUSelector, bypassReason
}

func dedupTrimmedStrings(vals ...string) []string {
	var out []string
	seen := make(map[string]bool, len(vals))
	for _, raw := range vals {
		v := strings.TrimSpace(raw)
		if v == "" || seen[v] {
			continue
		}
		seen[v] = true
		out = append(out, v)
	}
	return out
}

func isAllowedUserPodLabel(key string) bool {
	switch key {
	case labelEnabled,
		workload.LabelAllowStatefulSet,
		workload.LabelWorkloadKey,
		workload.LabelCrossCluster,
		workload.LabelReplicaIndex:
		return true
	default:
		return false
	}
}

const (
	reasonMixedComputeClassGPUs                = "MixedComputeClassGPUs"
	reasonComputeClassMissingAgentNodeSelector = "ComputeClassMissingAgentNodeSelector"
)

func (c *Controller) lookupComputeClassObjectWithErr(ctx context.Context, ccName string) (*unstructured.Unstructured, error) {
	ccName = strings.TrimSpace(ccName)
	if c == nil || ccName == "" {
		return nil, nil
	}
	cached, st := c.getCachedOptionalGVRWithState(computeClassGVR, "", ccName)
	if cached != nil {
		return cached, nil
	}
	if st == optionalCRDStateForbidden {
		return nil, apierrors.NewForbidden(computeClassGVR.GroupResource(), ccName, errors.New("ComputeClass access forbidden by RBAC"))
	}
	whDyn := c.webhookDynamicClient()
	if whDyn == nil {
		return nil, fmt.Errorf("dynamic client unavailable for ComputeClass %q", ccName)
	}
	ccCtx, cancel := context.WithTimeout(ctx, 1500*time.Millisecond)
	defer cancel()
	obj, err := whDyn.Resource(computeClassGVR).Get(ccCtx, ccName, metav1.GetOptions{})
	if err != nil {
		return nil, err
	}
	if obj == nil {
		return nil, fmt.Errorf("ComputeClass %q returned nil object", ccName)
	}
	return obj, nil
}

func (c *Controller) lookupComputeClassObject(ctx context.Context, ccName string) *unstructured.Unstructured {
	obj, err := c.lookupComputeClassObjectWithErr(ctx, ccName)
	if err != nil {
		return nil
	}
	return obj
}

func computeClassHasAgentNodeSelector(ccObj *unstructured.Unstructured, agentSel map[string]string) (bool, []string) {
	if ccObj == nil {
		return false, nil
	}
	if len(agentSel) == 0 {
		return true, nil
	}
	nodeLabels, _, _ := unstructured.NestedStringMap(ccObj.Object, "spec", "nodePoolConfig", "nodeLabels")
	keys := make([]string, 0, len(agentSel))
	for k := range agentSel {
		keys = append(keys, k)
	}
	slices.Sort(keys)
	var missing []string
	for _, k := range keys {
		if k == "cloud.google.com/gke-spot" || k == "cloud.google.com/gke-provisioning" || k == "kubernetes.io/os" || k == "kubernetes.io/arch" {
			continue
		}
		wantVal := agentSel[k]
		if gotVal, ok := nodeLabels[k]; !ok || gotVal != wantVal {
			missing = append(missing, fmt.Sprintf("%s=%s", k, wantVal))
		}
	}
	return len(missing) == 0, missing
}

func (c *Controller) podTargetsVerifiedHibernautComputeClass(ctx context.Context, pod *corev1.Pod) bool {
	if c == nil || pod == nil || pod.Spec.NodeSelector == nil {
		return false
	}
	ccName := strings.TrimSpace(pod.Spec.NodeSelector["cloud.google.com/compute-class"])
	if ccName == "" {
		return false
	}
	ccObj := c.lookupComputeClassObject(ctx, ccName)
	if ccObj == nil {
		return false
	}
	ok, _ := computeClassHasAgentNodeSelector(ccObj, c.agentNodeSelector)
	return ok
}

func (c *Controller) inspectPodComputeClass(ctx context.Context, pod *corev1.Pod, smObj *unstructured.Unstructured, isDryRun bool) (bool, []string) {
	if c == nil || pod == nil || pod.Spec.NodeSelector == nil {
		return false, nil
	}
	ccName := strings.TrimSpace(pod.Spec.NodeSelector["cloud.google.com/compute-class"])
	if ccName == "" {
		return false, nil
	}
	ccObj := c.lookupComputeClassObject(ctx, ccName)
	if ccObj == nil {
		return false, nil
	}

	buildRefs := func() []events.ObjectRef {
		var refs []events.ObjectRef
		refs = append(refs, events.RefFromUnstructured(ccObj, "cloud.google.com/v1", "ComputeClass"))
		if smObj != nil && smObj.GetName() != "" {
			refs = append(refs, events.RefFromUnstructured(smObj, "hibernaut.gke.io/v1alpha1", "Hibernaut"))
		}
		if pod.Name != "" {
			refs = append(refs, events.RefFromPod(pod))
		} else if ownerRef := resolvePodPrimaryOwnerObjectRef(pod, pod.Namespace); ownerRef.Name != "" {
			refs = append(refs, ownerRef)
		}
		return refs
	}

	var warnings []string
	if gpuTypes := workload.ExtractComputeClassGPUTypes(ccObj); len(gpuTypes) >= 2 {
		mixedMsg := fmt.Sprintf(
			"ComputeClass %q mixes multiple GPU types (%s) in spec.priorities; cross-architecture GPU failover cannot warm-restore CUDA checkpoints and triggers ColdRestart from step 0",
			ccName, strings.Join(gpuTypes, ", "),
		)
		warnings = append(warnings, mixedMsg)
		if !isDryRun && c.canEmitEvents() && c.allowRateLimitedWarning("mixed-cc-gpus:"+ccName, 10*time.Minute) {
			c.emitEvent(ctx, corev1.EventTypeWarning, reasonMixedComputeClassGPUs, mixedMsg, buildRefs()...)
		}
	}

	verified, missing := computeClassHasAgentNodeSelector(ccObj, c.agentNodeSelector)
	if !verified && len(missing) > 0 {
		missMsg := fmt.Sprintf(
			"ComputeClass %q spec.nodePoolConfig.nodeLabels is missing agent.nodeSelector (%s); keeping Pod nodeAffinity requirement (add these labels to ComputeClass spec.nodePoolConfig.nodeLabels to avoid GKE 1.37 NAP 0->1 UNHELPABLE scale-up failures)",
			ccName, strings.Join(missing, ", "),
		)
		warnings = append(warnings, missMsg)
		if !isDryRun && c.canEmitEvents() && c.allowRateLimitedWarning("cc-missing-nodesel:"+ccName, 10*time.Minute) {
			c.emitEvent(ctx, corev1.EventTypeWarning, reasonComputeClassMissingAgentNodeSelector, missMsg, buildRefs()...)
		}
	}
	return verified, warnings
}

func filterOutHibernautInitContainers(in []corev1.Container) []corev1.Container {
	if len(in) == 0 {
		return nil
	}
	out := make([]corev1.Container, 0, len(in))
	for i := range in {
		switch in[i].Name {
		case "hibernaut-cuinterpose-init", "hibernaut-control-init", "hibernaut-restore-init":
			continue
		default:
			out = append(out, in[i])
		}
	}
	return out
}

func appendDedupMatchExpressions(existing []corev1.NodeSelectorRequirement, add ...corev1.NodeSelectorRequirement) []corev1.NodeSelectorRequirement {
	out := append([]corev1.NodeSelectorRequirement(nil), existing...)
	for _, item := range add {
		dup := false
		for i := range out {
			if out[i].Key == item.Key && out[i].Operator == item.Operator {
				if slices.Equal(out[i].Values, item.Values) {
					dup = true
				} else {
					out[i].Values = slices.Clone(item.Values)
					dup = true
				}
				break
			}
		}
		if !dup {
			out = append(out, item)
		}
	}
	return out
}

func appendDedupPreferredTerms(existing []corev1.PreferredSchedulingTerm, add ...corev1.PreferredSchedulingTerm) []corev1.PreferredSchedulingTerm {
	out := append([]corev1.PreferredSchedulingTerm(nil), existing...)
	for _, term := range add {
		dup := false
		for i := range out {
			if out[i].Weight == term.Weight &&
				len(out[i].Preference.MatchFields) == len(term.Preference.MatchFields) &&
				len(out[i].Preference.MatchExpressions) == len(term.Preference.MatchExpressions) {
				same := true
				for j := range term.Preference.MatchExpressions {
					a := out[i].Preference.MatchExpressions[j]
					b := term.Preference.MatchExpressions[j]
					if a.Key != b.Key || a.Operator != b.Operator || !slices.Equal(a.Values, b.Values) {
						same = false
						break
					}
				}
				if same {
					dup = true
					break
				}
			}
		}
		if !dup {
			out = append(out, term)
		}
	}
	return out
}

func stripPass1HibernautSpecMutations(pod *corev1.Pod, wasEntrypointOnly bool) {
	if pod == nil {
		return
	}
	pod.Spec.InitContainers = filterOutHibernautInitContainers(pod.Spec.InitContainers)

	if len(pod.Spec.Containers) > 0 {
		c0 := &pod.Spec.Containers[0]
		cuPrefix := podcontract.CuInterposeLauncherPrefix()
		if len(c0.Command) == 1 && c0.Command[0] == "/snapshot-control/snapshot-restore-proxy" {
			var recoveredCmd []string
			hasRecoveredCmd := false
			var recoveredArgs []string
			for _, e := range c0.Env {
				if e.Name == podcontract.ColdRestartCommandEnv && strings.TrimSpace(e.Value) != "" {
					if json.Unmarshal([]byte(e.Value), &recoveredCmd) == nil {
						if len(recoveredCmd) >= len(cuPrefix) && slices.Equal(recoveredCmd[:len(cuPrefix)], cuPrefix) {
							recoveredCmd = recoveredCmd[len(cuPrefix):]
						}
						hasRecoveredCmd = true
					}
				} else if e.Name == workload.OriginalArgsEnv && strings.TrimSpace(e.Value) != "" {
					_ = json.Unmarshal([]byte(e.Value), &recoveredArgs)
				}
			}
			if !wasEntrypointOnly && hasRecoveredCmd {
				c0.Command = recoveredCmd
				c0.Args = nil
			} else {
				c0.Command = nil
				c0.Args = recoveredArgs
			}
		} else if len(c0.Command) >= len(cuPrefix) && slices.Equal(c0.Command[:len(cuPrefix)], cuPrefix) {
			c0.Command = append([]string(nil), c0.Command[len(cuPrefix):]...)
		}

		var keptEnvs []corev1.EnvVar
		for _, e := range c0.Env {
			switch e.Name {
			case podcontract.SnapshotControlDirEnv,
				"HIBERNAUT_ABSORB_SIGTERM",
				podcontract.ColdRestartCommandEnv,
				workload.OriginalArgsEnv,
				"CUINTERPOSE_CARRIERS_FOR_ALL",
				"HIBERNAUT_GANG_VIP",
				"HIBERNAUT_GANG_INDEX",
				"HIBERNAUT_GANG_SIZE":
				continue
			case "LD_PRELOAD":
				parts := strings.Split(e.Value, ":")
				var rem []string
				for _, p := range parts {
					if pt := strings.TrimSpace(p); pt != "" && pt != podcontract.CuInterposeLibraryPath && pt != gang.GateLibPath {
						rem = append(rem, pt)
					}
				}
				if len(rem) > 0 {
					e.Value = strings.Join(rem, ":")
					keptEnvs = append(keptEnvs, e)
				}
			default:
				keptEnvs = append(keptEnvs, e)
			}
		}
		c0.Env = keptEnvs

		if c0.Lifecycle != nil && c0.Lifecycle.PreStop != nil && c0.Lifecycle.PreStop.HTTPGet != nil &&
			c0.Lifecycle.PreStop.HTTPGet.Port.IntVal == 18443 && strings.HasPrefix(c0.Lifecycle.PreStop.HTTPGet.Path, "/prestop") {
			c0.Lifecycle.PreStop = nil
			if c0.Lifecycle.PostStart == nil {
				c0.Lifecycle = nil
			}
		}
	}

	for i := range pod.Spec.Containers {
		var keptMounts []corev1.VolumeMount
		for _, m := range pod.Spec.Containers[i].VolumeMounts {
			if workload.IsReservedHibernautVolumeName(m.Name) {
				continue
			}
			keptMounts = append(keptMounts, m)
		}
		pod.Spec.Containers[i].VolumeMounts = keptMounts
	}

	var keptVols []corev1.Volume
	for _, v := range pod.Spec.Volumes {
		if workload.IsReservedHibernautVolumeName(v.Name) {
			continue
		}
		keptVols = append(keptVols, v)
	}
	pod.Spec.Volumes = keptVols

	if pod.Spec.SecurityContext != nil &&
		pod.Spec.SecurityContext.SeccompProfile != nil &&
		pod.Spec.SecurityContext.SeccompProfile.Type == corev1.SeccompProfileTypeLocalhost &&
		pod.Spec.SecurityContext.SeccompProfile.LocalhostProfile != nil &&
		*pod.Spec.SecurityContext.SeccompProfile.LocalhostProfile == internalauth.SeccompProfileRelPath {
		scCopy := pod.Spec.SecurityContext.DeepCopy()
		scCopy.SeccompProfile = &corev1.SeccompProfile{Type: corev1.SeccompProfileTypeRuntimeDefault}
		pod.Spec.SecurityContext = scCopy
	}
	restoreContainerSeccomp := func(cs []corev1.Container) {
		for i := range cs {
			if cs[i].SecurityContext != nil &&
				cs[i].SecurityContext.SeccompProfile != nil &&
				cs[i].SecurityContext.SeccompProfile.Type == corev1.SeccompProfileTypeLocalhost &&
				cs[i].SecurityContext.SeccompProfile.LocalhostProfile != nil &&
				*cs[i].SecurityContext.SeccompProfile.LocalhostProfile == internalauth.SeccompProfileRelPath {
				scCopy := cs[i].SecurityContext.DeepCopy()
				scCopy.SeccompProfile = &corev1.SeccompProfile{Type: corev1.SeccompProfileTypeRuntimeDefault}
				cs[i].SecurityContext = scCopy
			}
		}
	}
	restoreContainerSeccomp(pod.Spec.Containers)
	restoreContainerSeccomp(pod.Spec.InitContainers)
}

func (c *Controller) buildSanitizedBypassAdmissionResponse(pod *corev1.Pod, hadIncomingAnnotations bool, reason string) *admissionv1.AdmissionResponse {
	return c.buildSanitizedBypassAdmissionResponseWithReinvoke(pod, hadIncomingAnnotations, false, reason)
}

// buildSanitizedBypassAdmissionResponseWithReinvoke admits an unsupported or bypassed Pod while
// stripping privileged hibernaut.gke.io/* and nvidia.com/* runtime annotations (and neutralizing
// any Pass-1 Hibernaut spec mutations when reinvoked on Pass 2 after a late mutating webhook)
// and stamping hibernaut.gke.io/bypassed="true".
func (c *Controller) buildSanitizedBypassAdmissionResponseWithReinvoke(pod *corev1.Pod, hadIncomingAnnotations bool, unwindPass1Spec bool, reason string) *admissionv1.AdmissionResponse {
	return c.buildSanitizedBypassAdmissionResponseWithGang(pod, hadIncomingAnnotations, unwindPass1Spec, false, false, reason)
}

func (c *Controller) buildSanitizedBypassAdmissionResponseWithGang(pod *corev1.Pod, hadIncomingAnnotations, unwindPass1Spec, rawHadAliases, rawHadGates bool, reason string) *admissionv1.AdmissionResponse {
	var warnings []string
	if strings.TrimSpace(reason) != "" {
		warnings = []string{reason}
	}
	if pod == nil {
		return &admissionv1.AdmissionResponse{Allowed: true, Warnings: warnings}
	}

	anns := make(map[string]string, len(pod.Annotations)+1)
	for k, v := range pod.Annotations {
		anns[k] = v
	}
	delete(anns, labelEnabled)
	delete(anns, annRestoreFrom)
	delete(anns, "hibernaut.gke.io/restored")
	delete(anns, workload.AnnotationRestoredAt)
	delete(anns, workload.AnnotationRestoredContainer)
	delete(anns, "hibernaut.gke.io/injected")
	delete(anns, "hibernaut.gke.io/migration-name")
	delete(anns, "hibernaut.gke.io/entrypoint-container")
	delete(anns, annMemoryLimitAdvisory)
	delete(anns, podcontract.CuInterposeAnnotation)
	delete(anns, internalauth.AnnPrestopNonce)
	delete(anns, internalauth.AnnPrestopAuth)
	delete(anns, gang.AnnGangID)
	delete(anns, gang.AnnGangIndex)
	delete(anns, gang.AnnGangSize)
	delete(anns, gang.AnnGangVIP)
	delete(anns, gang.AnnGangGen)
	delete(anns, gang.AnnGangDirective)
	delete(anns, gang.AnnGangSlot)
	delete(anns, gang.AnnGangGhostLimit)
	delete(anns, gang.AnnGangRayOrig)
	delete(anns, annGangOrigEnv)
	anns[workload.AnnotationBypassed] = "true"

	annOp := "replace"
	if !hadIncomingAnnotations {
		annOp = "add"
	}
	ops := []patchOp{{Op: annOp, Path: "/metadata/annotations", Value: anns}}
	if pod.Labels != nil {
		lbls := make(map[string]string, len(pod.Labels))
		strippedLabel := false
		for k, v := range pod.Labels {
			if strings.HasPrefix(k, "hibernaut.gke.io/") && !isAllowedUserPodLabel(k) {
				strippedLabel = true
				continue
			}
			lbls[k] = v
		}
		if strippedLabel {
			ops = append(ops, patchOp{Op: "replace", Path: "/metadata/labels", Value: lbls})
		}
	}
	if unwindPass1Spec {
		ops = append(ops,
			patchOp{Op: "replace", Path: "/spec/initContainers", Value: pod.Spec.InitContainers},
			patchOp{Op: "replace", Path: "/spec/containers", Value: pod.Spec.Containers},
			patchOp{Op: "replace", Path: "/spec/volumes", Value: pod.Spec.Volumes},
		)
		if pod.Spec.SecurityContext != nil {
			ops = append(ops, patchOp{Op: "replace", Path: "/spec/securityContext", Value: pod.Spec.SecurityContext})
		}
		if rawHadAliases {
			aliases := pod.Spec.HostAliases
			if aliases == nil {
				aliases = []corev1.HostAlias{}
			}
			ops = append(ops, patchOp{Op: "replace", Path: "/spec/hostAliases", Value: aliases})
		}
		if rawHadGates {
			gates := pod.Spec.SchedulingGates
			if gates == nil {
				gates = []corev1.PodSchedulingGate{}
			}
			ops = append(ops, patchOp{Op: "replace", Path: "/spec/schedulingGates", Value: gates})
		}
	}

	patchBytes, err := json.Marshal(ops)
	if err != nil {
		return &admissionv1.AdmissionResponse{
			Allowed: false,
			Result: &metav1.Status{
				Status:  metav1.StatusFailure,
				Message: fmt.Sprintf("failed to marshal sanitized bypass patch: %v", err),
				Reason:  metav1.StatusReasonInternalError,
				Code:    http.StatusInternalServerError,
			},
		}
	}
	pt := admissionv1.PatchTypeJSONPatch
	return &admissionv1.AdmissionResponse{
		Allowed:   true,
		Patch:     patchBytes,
		PatchType: &pt,
		Warnings:  warnings,
	}
}

func (c *Controller) markHibernautFailedFromAdmission(ctx context.Context, sm *unstructured.Unstructured, target workload.Target, msg string, isDryRun bool) {
	if isDryRun || c == nil || c.dynClient == nil || sm == nil {
		return
	}
	copySM := sm.DeepCopy()
	status, _, _ := unstructured.NestedMap(copySM.Object, "status")
	if status == nil {
		status = map[string]interface{}{}
	}
	now := c.now().UTC().Format(time.RFC3339)
	status["phase"] = "Failed"
	status["message"] = msg
	status["lastTransitionTime"] = now
	status["lastRestoreFailureTime"] = now
	_ = unstructured.SetNestedMap(copySM.Object, status, "status")
	if updated, err := c.dynClient.Resource(hibernautGVR).Namespace(target.Namespace).UpdateStatus(ctx, copySM, metav1.UpdateOptions{}); err == nil {
		c.recordFailedSnapshotProtection(updated, c.now())
		syncKey, _ := validatedCRLogicalKey(updated, target.LogicalKey)
		c.syncWorkloadStateToGCS(ctx, updated, cmp.Or(syncKey, target.LogicalKey))
	}
}

func hibernautHasLiveSnapshot(sm *unstructured.Unstructured) bool {
	if sm == nil || sm.Object == nil {
		return false
	}
	for _, field := range []string{
		"lastSnapshotID",
		"previousSnapshotID",
		"inProgressSnapshotID",
		"restoreTargetSnapshotID",
		"activeRestoreSnapshotID",
	} {
		if v, _, _ := unstructured.NestedString(sm.Object, "status", field); strings.TrimSpace(v) != "" {
			return true
		}
	}
	return false
}

// desiredHydratedRestoreBaselineChange determines whether the controller should clear
// stale hydrated restore-attempt baseline annotations (after the active snapshot changes
// or the 60s healthy reset zeroes CR counters) or seed the baseline once when a
// cross-cluster CR switches to an N-1 fallback snapshot.
func desiredHydratedRestoreBaselineChange(sm *unstructured.Unstructured, isCrossCluster bool) (clear bool, seedSnap string, seedAttempts string) {
	if sm == nil || sm.Object == nil {
		return false, "", ""
	}
	anns := sm.GetAnnotations()
	baseSnap := strings.TrimSpace(anns[workload.AnnotationHydratedRestoreSnapshot])
	baseAtt := strings.TrimSpace(anns[workload.AnnotationHydratedRestoreAttempts])
	hasBase := baseSnap != "" || baseAtt != ""

	phase, _, _ := unstructured.NestedString(sm.Object, "status", "phase")
	phase = strings.TrimSpace(phase)
	lastSnap, _, _ := unstructured.NestedString(sm.Object, "status", "lastSnapshotID")
	lastSnap = strings.TrimSpace(lastSnap)
	prevSnap, _, _ := unstructured.NestedString(sm.Object, "status", "previousSnapshotID")
	prevSnap = strings.TrimSpace(prevSnap)
	restoreTarget, _, _ := unstructured.NestedString(sm.Object, "status", "restoreTargetSnapshotID")
	restoreTarget = strings.TrimSpace(restoreTarget)
	activeRestore, _, _ := unstructured.NestedString(sm.Object, "status", "activeRestoreSnapshotID")
	activeRestore = strings.TrimSpace(activeRestore)
	attempts, _, _ := unstructured.NestedInt64(sm.Object, "status", "restoreAttempts")
	interruptions, _, _ := unstructured.NestedInt64(sm.Object, "status", "restoreInterruptions")
	crashes, _, _ := unstructured.NestedInt64(sm.Object, "status", "postRestoreCrashCount")

	crossCluster := isCrossCluster || smIsCrossCluster(sm) || hasCrossClusterMetadata(sm.GetLabels(), anns)
	if crossCluster && phase == "Migrating" && activeRestore == "" &&
		restoreTarget != "" && restoreTarget == prevSnap && restoreTarget != lastSnap &&
		baseSnap != restoreTarget {
		return false, restoreTarget, strconv.FormatInt(max(0, attempts), 10)
	}
	if !hasBase {
		return false, "", ""
	}
	activeSnap := cmp.Or(restoreTarget, lastSnap)
	if baseSnap == "" || activeSnap == "" || baseSnap != activeSnap {
		return true, "", ""
	}
	if baseAtt == "" {
		return true, "", ""
	}
	if parsedBase, pErr := strconv.ParseInt(baseAtt, 10, 64); pErr != nil || parsedBase < 0 || (parsedBase > 0 && attempts < parsedBase) {
		return true, "", ""
	}
	if attempts == 0 && interruptions == 0 && crashes == 0 &&
		(phase == "Resumed" || phase == "Running" || phase == "Running (ColdRestart)" || phase == "Migrating (ColdRestart)" || phase == "Pending") {
		return true, "", ""
	}
	return false, "", ""
}

func isValidNonNegativeAttemptAnnotation(raw string) bool {
	raw = strings.TrimSpace(raw)
	if raw == "" {
		return false
	}
	parsed, err := strconv.ParseInt(raw, 10, 64)
	return err == nil && parsed >= 0
}

func hasValidHydratedRestoreBaseline(sm *unstructured.Unstructured, snapID string, clear bool) bool {
	if clear || sm == nil || snapID == "" {
		return false
	}
	anns := sm.GetAnnotations()
	baseSnap := strings.TrimSpace(anns[workload.AnnotationHydratedRestoreSnapshot])
	baseAtt := strings.TrimSpace(anns[workload.AnnotationHydratedRestoreAttempts])
	return baseSnap == snapID && isValidNonNegativeAttemptAnnotation(baseAtt)
}

func (c *Controller) ensureFallbackRestoreAttemptBaseline(ctx context.Context, ns string, sm *unstructured.Unstructured, prevSnapID string, isCrossCluster bool) (*unstructured.Unstructured, error) {
	prevSnapID = strings.TrimSpace(prevSnapID)
	if c == nil || sm == nil || prevSnapID == "" {
		return sm, nil
	}
	initClear, seedSnap, _ := desiredHydratedRestoreBaselineChange(sm, isCrossCluster)
	if seedSnap != prevSnapID {
		anns := sm.GetAnnotations()
		baseSnap := strings.TrimSpace(anns[workload.AnnotationHydratedRestoreSnapshot])
		baseAtt := strings.TrimSpace(anns[workload.AnnotationHydratedRestoreAttempts])
		partialOrInvalid := (baseSnap != "" && baseAtt == "") ||
			(baseSnap == "" && baseAtt != "") ||
			(baseAtt != "" && !isValidNonNegativeAttemptAnnotation(baseAtt))
		if partialOrInvalid || (baseSnap == prevSnapID && !hasValidHydratedRestoreBaseline(sm, prevSnapID, initClear)) {
			return sm, fmt.Errorf("Hibernaut %s/%s has incomplete or stale N-1 fallback baseline for %s", ns, sm.GetName(), prevSnapID)
		}
		return sm, nil
	}
	dyn := c.webhookDynamicClient()
	if isNilDynamicClient(dyn) {
		dyn = c.dynClient
	}
	if isNilDynamicClient(dyn) {
		return sm, nil
	}
	decision := captureRollbackDecisionState(sm)
	origLast, _, _ := unstructured.NestedString(sm.Object, "status", "lastSnapshotID")
	origLastBkt, _, _ := unstructured.NestedString(sm.Object, "status", "snapshotBucket")
	origPrev, _, _ := unstructured.NestedString(sm.Object, "status", "previousSnapshotID")
	origPrevBkt, _, _ := unstructured.NestedString(sm.Object, "status", "previousSnapshotBucket")
	origLast = strings.TrimSpace(origLast)
	origLastBkt = strings.TrimSpace(origLastBkt)
	origPrev = strings.TrimSpace(origPrev)
	origPrevBkt = strings.TrimSpace(origPrevBkt)
	origAttempts, _, _ := unstructured.NestedInt64(sm.Object, "status", "restoreAttempts")
	validateFallback := func(cand *unstructured.Unstructured) error {
		st := captureRollbackDecisionState(cand)
		if (decision.uid != "" || st.uid != "") && st.uid != decision.uid {
			return fmt.Errorf("Hibernaut %s/%s was replaced while seeding N-1 fallback baseline %s", ns, sm.GetName(), prevSnapID)
		}
		if st.phase == "Failed" || st.phase == "Completed" || st.phase == "Snapshotting" || st.phase == "Restoring" {
			return fmt.Errorf("Hibernaut %s/%s moved to phase %s while seeding N-1 fallback baseline %s", ns, sm.GetName(), st.phase, prevSnapID)
		}
		if st.phase != decision.phase ||
			st.restoreTargetSnapID != decision.restoreTargetSnapID ||
			st.restoreTargetSnapID != prevSnapID ||
			st.activeRestoreSnapID != decision.activeRestoreSnapID ||
			st.activeRestoreStartedAt != decision.activeRestoreStartedAt ||
			st.inProgressSnapID != decision.inProgressSnapID {
			return fmt.Errorf("Hibernaut %s/%s state drifted while seeding N-1 fallback baseline %s", ns, sm.GetName(), prevSnapID)
		}
		curLast, _, _ := unstructured.NestedString(cand.Object, "status", "lastSnapshotID")
		curLastBkt, _, _ := unstructured.NestedString(cand.Object, "status", "snapshotBucket")
		curPrev, _, _ := unstructured.NestedString(cand.Object, "status", "previousSnapshotID")
		curPrevBkt, _, _ := unstructured.NestedString(cand.Object, "status", "previousSnapshotBucket")
		if strings.TrimSpace(curLast) != origLast || strings.TrimSpace(curLastBkt) != origLastBkt ||
			strings.TrimSpace(curPrev) != origPrev || strings.TrimSpace(curPrevBkt) != origPrevBkt ||
			strings.TrimSpace(curPrev) != prevSnapID {
			return fmt.Errorf("Hibernaut %s/%s snapshot selection changed while seeding N-1 fallback baseline %s", ns, sm.GetName(), prevSnapID)
		}
		curExhausted, _, _ := unstructured.NestedString(cand.Object, "status", "exhaustedSnapshotID")
		if strings.TrimSpace(curExhausted) == prevSnapID {
			return fmt.Errorf("Hibernaut %s/%s marked N-1 fallback snapshot %s exhausted while seeding baseline", ns, sm.GetName(), prevSnapID)
		}
		curIncompat, _, _ := unstructured.NestedStringSlice(cand.Object, "status", "incompatibleSnapshotIDs")
		for _, id := range curIncompat {
			if strings.TrimSpace(id) == prevSnapID {
				return fmt.Errorf("Hibernaut %s/%s marked N-1 fallback snapshot %s incompatible while seeding baseline", ns, sm.GetName(), prevSnapID)
			}
		}
		return nil
	}
	cur := sm
	for attempt := 0; attempt < 3; attempt++ {
		if attempt > 0 {
			fetched, err := dyn.Resource(hibernautGVR).Namespace(ns).Get(ctx, sm.GetName(), metav1.GetOptions{})
			if err != nil {
				return cur, fmt.Errorf("re-read Hibernaut %s/%s for N-1 fallback baseline %s: %w", ns, sm.GetName(), prevSnapID, err)
			}
			if fetched == nil {
				return cur, fmt.Errorf("re-read Hibernaut %s/%s for N-1 fallback baseline %s returned nil", ns, sm.GetName(), prevSnapID)
			}
			if vErr := validateFallback(fetched); vErr != nil {
				return cur, vErr
			}
			cur = fetched
		} else if vErr := validateFallback(cur); vErr != nil {
			return cur, vErr
		}
		clear, wantSnap, wantAtt := desiredHydratedRestoreBaselineChange(cur, isCrossCluster)
		if wantSnap != prevSnapID {
			if hasValidHydratedRestoreBaseline(cur, prevSnapID, clear) {
				return cur, nil
			}
			return cur, fmt.Errorf("Hibernaut %s/%s state changed while seeding N-1 fallback baseline %s", ns, sm.GetName(), prevSnapID)
		}
		curAttempts, _, _ := unstructured.NestedInt64(cur.Object, "status", "restoreAttempts")
		if curAttempts != origAttempts {
			return cur, fmt.Errorf("Hibernaut %s/%s restoreAttempts changed while seeding N-1 fallback baseline %s", ns, sm.GetName(), prevSnapID)
		}
		cp := cur.DeepCopy()
		anns := cp.GetAnnotations()
		if anns == nil {
			anns = make(map[string]string, 2)
		}
		anns[workload.AnnotationHydratedRestoreSnapshot] = wantSnap
		anns[workload.AnnotationHydratedRestoreAttempts] = wantAtt
		cp.SetAnnotations(anns)
		res, err := dyn.Resource(hibernautGVR).Namespace(ns).Update(ctx, cp, metav1.UpdateOptions{})
		if err == nil {
			if res == nil {
				return cur, fmt.Errorf("seed N-1 fallback restore-attempt baseline %s on Hibernaut %s/%s returned nil", prevSnapID, ns, sm.GetName())
			}
			if vErr := validateFallback(res); vErr != nil {
				return cur, vErr
			}
			resAttempts, _, _ := unstructured.NestedInt64(res.Object, "status", "restoreAttempts")
			if resAttempts != origAttempts {
				return cur, fmt.Errorf("Hibernaut %s/%s restoreAttempts changed while seeding N-1 fallback baseline %s", ns, sm.GetName(), prevSnapID)
			}
			resAnns := res.GetAnnotations()
			if strings.TrimSpace(resAnns[workload.AnnotationHydratedRestoreSnapshot]) != wantSnap ||
				strings.TrimSpace(resAnns[workload.AnnotationHydratedRestoreAttempts]) != wantAtt {
				return cur, fmt.Errorf("Hibernaut %s/%s baseline update response did not persist expected N-1 fallback baseline %s=%s", ns, sm.GetName(), wantSnap, wantAtt)
			}
			return res, nil
		}
		if !apierrors.IsConflict(err) {
			c.log.Info("Failed to seed N-1 fallback restore-attempt baseline annotation",
				"namespace", ns, "hibernaut", sm.GetName(), "snapshotID", prevSnapID, "error", err.Error())
			return cur, fmt.Errorf("seed N-1 fallback restore-attempt baseline %s on Hibernaut %s/%s: %w", prevSnapID, ns, sm.GetName(), err)
		}
	}
	return cur, fmt.Errorf("seed N-1 fallback restore-attempt baseline %s on Hibernaut %s/%s: conflict retries exhausted", prevSnapID, ns, sm.GetName())
}

func implicitRollbackErrorResponse(err error) *admissionv1.AdmissionResponse {
	return &admissionv1.AdmissionResponse{
		Allowed: false,
		Result: &metav1.Status{
			Status:  metav1.StatusFailure,
			Message: err.Error(),
			Reason:  metav1.StatusReasonInternalError,
			Code:    http.StatusInternalServerError,
		},
	}
}

type rollbackDecisionState struct {
	uid                    types.UID
	phase                  string
	activeRestoreSnapID    string
	activeRestoreStartedAt string
	inProgressSnapID       string
	restoreTargetSnapID    string
}

func captureRollbackDecisionState(sm *unstructured.Unstructured) rollbackDecisionState {
	if sm == nil || sm.Object == nil {
		return rollbackDecisionState{}
	}
	phase, _, _ := unstructured.NestedString(sm.Object, "status", "phase")
	activeSnap, _, _ := unstructured.NestedString(sm.Object, "status", "activeRestoreSnapshotID")
	activeStart, _, _ := unstructured.NestedString(sm.Object, "status", "activeRestoreStartedAt")
	inProg, _, _ := unstructured.NestedString(sm.Object, "status", "inProgressSnapshotID")
	rt, _, _ := unstructured.NestedString(sm.Object, "status", "restoreTargetSnapshotID")
	return rollbackDecisionState{
		uid:                    sm.GetUID(),
		phase:                  strings.TrimSpace(phase),
		activeRestoreSnapID:    strings.TrimSpace(activeSnap),
		activeRestoreStartedAt: strings.TrimSpace(activeStart),
		inProgressSnapID:       strings.TrimSpace(inProg),
		restoreTargetSnapID:    strings.TrimSpace(rt),
	}
}

type implicitRollbackSwitch struct {
	origLastSnapID string
	origLastBucket string
	prevSnapID     string
	origPrevBucket string
	prevBucket     string
	slot           gcsstore.WorkloadStateSlot
	crossCluster   bool
	decision       rollbackDecisionState
}

func (c *Controller) shouldCheckWorkloadStateSlotOnSwitch() bool {
	if c == nil {
		return false
	}
	gcs := c.currentGCSClient()
	return gcs != nil && (gcs.RequireSignedManifests || len(gcs.ManifestHMACKey) > 0 || len(gcs.PreviousManifestHMACKey) > 0)
}

// evaluatePreviousSnapshotSlotForSwitch loads WorkloadState and checks prevSnapID
// via evaluateHydratedSnapshotSlot only when actually switching to N-1.
// Unsigned clients without HMAC verification keys skip the read because
// evaluateHydratedSnapshotSlot only trusts verified signatures.
func (c *Controller) evaluatePreviousSnapshotSlotForSwitch(
	ctx context.Context,
	sm *unstructured.Unstructured,
	dm *desiredMigration,
	fallbackLogicalKey string,
	effectiveFallbackPolicy string,
	prevSnapID, matchedBucket, recordedBucket string,
) (gcsstore.WorkloadStateSlot, bool, string, error) {
	prevSnapID = strings.TrimSpace(prevSnapID)
	if c == nil || sm == nil || prevSnapID == "" || !c.shouldCheckWorkloadStateSlotOnSwitch() {
		return gcsstore.WorkloadStateSlot{}, false, "", nil
	}
	gcs := c.currentGCSClient()
	if gcs == nil {
		return gcsstore.WorkloadStateSlot{}, false, "", nil
	}
	logicalKey := strings.TrimSpace(fallbackLogicalKey)
	if logicalKey == "" && dm != nil {
		logicalKey = strings.TrimSpace(dm.LogicalKey)
	}
	var keyOK bool
	if logicalKey != "" {
		keyOK = isValidNamespaceLogicalKey(sm.GetNamespace(), logicalKey)
	} else {
		logicalKey, keyOK = validatedCRLogicalKey(sm, "")
	}
	if !keyOK {
		if gcs.RequireSignedManifests {
			return gcsstore.WorkloadStateSlot{}, false, "", fmt.Errorf("invalid or cross-namespace logicalKey %q for %s/%s", logicalKey, sm.GetNamespace(), sm.GetName())
		}
		return gcsstore.WorkloadStateSlot{}, false, "", nil
	}
	ws, loadErr := gcs.LoadWorkloadState(ctx, logicalKey)
	if loadErr != nil {
		return gcsstore.WorkloadStateSlot{}, false, "", loadErr
	}
	if ws == nil {
		return gcsstore.WorkloadStateSlot{}, false, "", nil
	}
	if wsNS := strings.TrimSpace(ws.Namespace); wsNS != "" && wsNS != strings.TrimSpace(sm.GetNamespace()) {
		return gcsstore.WorkloadStateSlot{}, false, "", nil
	}
	var evalDM desiredMigration
	if dm != nil {
		evalDM = *dm
	} else {
		_, _, ownerUID := hibernautParentWorkload(sm)
		prebuilt, _, _ := unstructured.NestedString(sm.Object, "spec", "prebuiltWorkloadName")
		if strings.TrimSpace(prebuilt) == "" {
			prebuilt = extractPrebuiltWorkloadName(sm.GetLabels(), sm.GetAnnotations())
		}
		evalDM = desiredMigration{
			Namespace:            sm.GetNamespace(),
			Name:                 sm.GetName(),
			OwnerUID:             ownerUID,
			PrebuiltWorkloadName: strings.TrimSpace(prebuilt),
		}
	}
	if strings.TrimSpace(effectiveFallbackPolicy) != "" {
		evalDM.FallbackPolicy = effectiveFallbackPolicy
	} else if strings.TrimSpace(evalDM.FallbackPolicy) == "" {
		evalDM.FallbackPolicy, _, _ = unstructured.NestedString(sm.Object, "spec", "fallbackPolicy")
	}
	matchedBucket = strings.TrimSpace(matchedBucket)
	recordedBucket = strings.TrimSpace(recordedBucket)
	wsRecBkt := strings.TrimSpace(ws.PreviousSnapshotBucket)
	if strings.TrimSpace(ws.LastSnapshotID) == prevSnapID {
		wsRecBkt = strings.TrimSpace(ws.SnapshotBucket)
	}
	effMatched := cmp.Or(matchedBucket, recordedBucket, wsRecBkt)
	effRecorded := wsRecBkt
	if recordedBucket == "" || wsRecBkt == "" {
		effRecorded = ""
	}
	slot, exh, reason := evaluateHydratedSnapshotSlot(ws, evalDM, prevSnapID, effMatched, effRecorded)
	if slot.SnapshotID == "" && !exh && recordedBucket != "" && recordedBucket != effMatched {
		slot, exh, reason = evaluateHydratedSnapshotSlot(ws, evalDM, prevSnapID, recordedBucket, effRecorded)
	}
	return slot, exh, reason, nil
}

func validatePromotedSnapshotForBaseline(ns, name, snapID, snapBucket string, expected rollbackDecisionState) func(*unstructured.Unstructured) error {
	wantSnap := strings.TrimSpace(snapID)
	wantBucket := strings.TrimSpace(snapBucket)
	return func(cur *unstructured.Unstructured) error {
		st := captureRollbackDecisionState(cur)
		if hibernautUIDChanged(expected.uid, st.uid) {
			return newHibernautUIDReplacedError(cur, "Hibernaut %s/%s was replaced while updating baseline for %s", ns, name, wantSnap)
		}
		if st.phase == "Failed" || st.phase == "Completed" || st.phase == "Snapshotting" || st.phase == "Restoring" {
			return fmt.Errorf("Hibernaut %s/%s moved to phase %s while updating baseline for %s", ns, name, st.phase, wantSnap)
		}
		if st.inProgressSnapID != "" {
			return fmt.Errorf("Hibernaut %s/%s started snapshot %s while updating baseline for %s", ns, name, st.inProgressSnapID, wantSnap)
		}
		if st.phase != expected.phase ||
			st.activeRestoreSnapID != expected.activeRestoreSnapID ||
			st.activeRestoreStartedAt != expected.activeRestoreStartedAt ||
			st.inProgressSnapID != expected.inProgressSnapID ||
			st.restoreTargetSnapID != expected.restoreTargetSnapID {
			return fmt.Errorf("Hibernaut %s/%s state drifted while updating baseline for %s", ns, name, wantSnap)
		}
		curLast, _, _ := unstructured.NestedString(cur.Object, "status", "lastSnapshotID")
		curBkt, _, _ := unstructured.NestedString(cur.Object, "status", "snapshotBucket")
		if strings.TrimSpace(curLast) != wantSnap || strings.TrimSpace(curBkt) != wantBucket {
			return fmt.Errorf("Hibernaut %s/%s snapshot selection changed while updating baseline for %s", ns, name, wantSnap)
		}
		return nil
	}
}

func validatePrePromotionSnapshot(
	ns, name, origLastID, origLastBkt, prevID, prevBkt string,
	expected rollbackDecisionState,
	allowSnapshotting bool,
) func(*unstructured.Unstructured) error {
	wantLast := strings.TrimSpace(origLastID)
	wantLastBkt := strings.TrimSpace(origLastBkt)
	wantPrev := strings.TrimSpace(prevID)
	wantPrevBkt := strings.TrimSpace(prevBkt)
	return func(cur *unstructured.Unstructured) error {
		st := captureRollbackDecisionState(cur)
		if hibernautUIDChanged(expected.uid, st.uid) {
			return newHibernautUIDReplacedError(cur, "Hibernaut %s/%s was replaced while promoting %s", ns, name, wantPrev)
		}
		if st.phase == "Failed" || st.phase == "Completed" || st.phase == "Restoring" ||
			(!allowSnapshotting && st.phase == "Snapshotting") {
			return fmt.Errorf("Hibernaut %s/%s moved to phase %s while promoting %s", ns, name, st.phase, wantPrev)
		}
		if !allowSnapshotting && st.inProgressSnapID != "" {
			return fmt.Errorf("Hibernaut %s/%s started snapshot %s while promoting %s", ns, name, st.inProgressSnapID, wantPrev)
		}
		if st.phase != expected.phase ||
			st.activeRestoreSnapID != expected.activeRestoreSnapID ||
			st.activeRestoreStartedAt != expected.activeRestoreStartedAt ||
			st.inProgressSnapID != expected.inProgressSnapID ||
			st.restoreTargetSnapID != expected.restoreTargetSnapID {
			return fmt.Errorf("Hibernaut %s/%s state drifted while promoting %s", ns, name, wantPrev)
		}
		curLast, _, _ := unstructured.NestedString(cur.Object, "status", "lastSnapshotID")
		curLastBkt, _, _ := unstructured.NestedString(cur.Object, "status", "snapshotBucket")
		curPrev, _, _ := unstructured.NestedString(cur.Object, "status", "previousSnapshotID")
		curPrevBkt, _, _ := unstructured.NestedString(cur.Object, "status", "previousSnapshotBucket")
		if strings.TrimSpace(curLast) != wantLast || strings.TrimSpace(curLastBkt) != wantLastBkt ||
			strings.TrimSpace(curPrev) != wantPrev || strings.TrimSpace(curPrevBkt) != wantPrevBkt {
			return fmt.Errorf("Hibernaut %s/%s snapshot selection changed while promoting %s", ns, name, wantPrev)
		}
		return nil
	}
}

func (c *Controller) updateStatusWithBaselineFirst(
	ctx context.Context,
	dyn dynamic.Interface,
	ns string,
	sm *unstructured.Unstructured,
	snapID string,
	attempts int64,
	op string,
	validatePre func(*unstructured.Unstructured) error,
	buildStatus func(*unstructured.Unstructured) *unstructured.Unstructured,
) (*unstructured.Unstructured, error) {
	name := sm.GetName()
	cur := sm
	for attempt := 0; attempt < 3; attempt++ {
		if attempt > 0 {
			fetched, gErr := dyn.Resource(hibernautGVR).Namespace(ns).Get(ctx, name, metav1.GetOptions{})
			if gErr != nil {
				return cur, fmt.Errorf("re-read Hibernaut %s/%s for %s of %s: %w", ns, name, op, snapID, gErr)
			}
			if fetched == nil {
				return cur, fmt.Errorf("re-read Hibernaut %s/%s for %s of %s returned nil", ns, name, op, snapID)
			}
			if hibernautUIDChanged(sm.GetUID(), fetched.GetUID()) {
				return cur, newHibernautUIDReplacedError(fetched, "Hibernaut %s/%s was replaced during %s of %s", ns, name, op, snapID)
			}
			cur = fetched
		}
		if vErr := validatePre(cur); vErr != nil {
			return cur, vErr
		}
		seeded, bErr := c.persistHydratedRestoreAttemptBaseline(
			ctx, dyn, ns, cur, snapID, attempts, false, false, validatePre,
		)
		if bErr != nil {
			if seeded != nil {
				cur = seeded
			}
			return cur, bErr
		}
		if seeded == nil {
			return cur, fmt.Errorf("update hydrated restore-attempt baseline %s on Hibernaut %s/%s returned nil", snapID, ns, name)
		}
		if vErr := validatePre(seeded); vErr != nil {
			return cur, vErr
		}
		cur = seeded
		res, uErr := dyn.Resource(hibernautGVR).Namespace(ns).UpdateStatus(ctx, buildStatus(cur), metav1.UpdateOptions{})
		if uErr == nil {
			if res == nil {
				return cur, fmt.Errorf("persist %s of %s on Hibernaut %s/%s returned nil", op, snapID, ns, name)
			}
			if hibernautUIDChanged(sm.GetUID(), res.GetUID()) {
				return cur, newHibernautUIDReplacedError(res, "Hibernaut %s/%s was replaced during %s of %s", ns, name, op, snapID)
			}
			return res, nil
		}
		if !apierrors.IsConflict(uErr) {
			return cur, fmt.Errorf("persist %s of %s on Hibernaut %s/%s: %w", op, snapID, ns, name, uErr)
		}
	}
	return cur, fmt.Errorf("persist %s of %s on Hibernaut %s/%s: conflict retries exhausted", op, snapID, ns, name)
}

func (c *Controller) persistHydratedRestoreAttemptBaseline(
	ctx context.Context,
	dyn dynamic.Interface,
	ns string,
	sm *unstructured.Unstructured,
	snapID string,
	attempts int64,
	seedZero bool,
	preserveExistingSameSnap bool,
	validate func(*unstructured.Unstructured) error,
) (*unstructured.Unstructured, error) {
	snapID = strings.TrimSpace(snapID)
	if c == nil || dyn == nil || sm == nil || snapID == "" {
		return sm, nil
	}
	attempts = max(0, attempts)
	wantSeed := attempts > 0 || seedZero
	wantAtt := strconv.FormatInt(attempts, 10)
	cur := sm
	for attempt := 0; attempt < 3; attempt++ {
		if attempt > 0 {
			fetched, err := dyn.Resource(hibernautGVR).Namespace(ns).Get(ctx, sm.GetName(), metav1.GetOptions{})
			if err != nil {
				return cur, fmt.Errorf("re-read Hibernaut %s/%s for restore-attempt baseline %s: %w", ns, sm.GetName(), snapID, err)
			}
			if fetched == nil {
				return cur, fmt.Errorf("re-read Hibernaut %s/%s for restore-attempt baseline %s returned nil", ns, sm.GetName(), snapID)
			}
			if hibernautUIDChanged(sm.GetUID(), fetched.GetUID()) {
				return cur, newHibernautUIDReplacedError(fetched, "Hibernaut %s/%s was replaced while updating restore-attempt baseline %s", ns, sm.GetName(), snapID)
			}
			cur = fetched
		}
		if validate != nil {
			if vErr := validate(cur); vErr != nil {
				return cur, vErr
			}
		}
		anns := cur.GetAnnotations()
		curSnap := strings.TrimSpace(anns[workload.AnnotationHydratedRestoreSnapshot])
		curAtt := strings.TrimSpace(anns[workload.AnnotationHydratedRestoreAttempts])
		if preserveExistingSameSnap && curSnap == snapID && isValidNonNegativeAttemptAnnotation(curAtt) {
			return cur, nil
		}
		if wantSeed {
			if curSnap == snapID && curAtt == wantAtt {
				return cur, nil
			}
		} else if curSnap == "" && curAtt == "" {
			return cur, nil
		}
		cp := cur.DeepCopy()
		nextAnns := cp.GetAnnotations()
		if wantSeed {
			if nextAnns == nil {
				nextAnns = make(map[string]string, 2)
			}
			nextAnns[workload.AnnotationHydratedRestoreSnapshot] = snapID
			nextAnns[workload.AnnotationHydratedRestoreAttempts] = wantAtt
		} else {
			delete(nextAnns, workload.AnnotationHydratedRestoreSnapshot)
			delete(nextAnns, workload.AnnotationHydratedRestoreAttempts)
		}
		cp.SetAnnotations(nextAnns)
		res, err := dyn.Resource(hibernautGVR).Namespace(ns).Update(ctx, cp, metav1.UpdateOptions{})
		if err == nil {
			if res == nil {
				return cur, fmt.Errorf("update hydrated restore-attempt baseline %s on Hibernaut %s/%s returned nil", snapID, ns, sm.GetName())
			}
			if hibernautUIDChanged(sm.GetUID(), res.GetUID()) {
				return cur, newHibernautUIDReplacedError(res, "Hibernaut %s/%s was replaced while updating restore-attempt baseline %s", ns, sm.GetName(), snapID)
			}
			return res, nil
		}
		if !apierrors.IsConflict(err) {
			c.log.Info("Failed to update hydrated restore-attempt baseline annotation",
				"namespace", ns, "hibernaut", sm.GetName(), "snapshotID", snapID, "error", err.Error())
			return cur, fmt.Errorf("update hydrated restore-attempt baseline %s on Hibernaut %s/%s: %w", snapID, ns, sm.GetName(), err)
		}
	}
	return cur, fmt.Errorf("update hydrated restore-attempt baseline %s on Hibernaut %s/%s: conflict retries exhausted", snapID, ns, sm.GetName())
}

var errRollbackAlreadyTargeted = errors.New("rollback target already set concurrently")

func (c *Controller) persistImplicitRollbackSwitch(
	ctx context.Context,
	ns string,
	sm *unstructured.Unstructured,
	rb *implicitRollbackSwitch,
) (*unstructured.Unstructured, error) {
	if c == nil || sm == nil || rb == nil || strings.TrimSpace(rb.prevSnapID) == "" {
		return sm, nil
	}
	dyn := c.webhookDynamicClient()
	if dyn == nil {
		dyn = c.dynClient
	}
	if dyn == nil {
		return sm, nil
	}
	origLastBkt := strings.TrimSpace(rb.origLastBucket)
	origPrevBkt := strings.TrimSpace(rb.origPrevBucket)
	wantPrevBkt := strings.TrimSpace(rb.prevBucket)
	validateRollback := func(cand *unstructured.Unstructured, requireTarget bool) error {
		st := captureRollbackDecisionState(cand)
		if rb.decision.uid != "" && st.uid != rb.decision.uid {
			return fmt.Errorf("Hibernaut %s/%s was replaced during rollback to %s", ns, sm.GetName(), rb.prevSnapID)
		}
		if st.phase == "Failed" || st.phase == "Completed" || st.phase == "Snapshotting" {
			return fmt.Errorf("Hibernaut %s/%s moved to phase %s during rollback to %s", ns, sm.GetName(), st.phase, rb.prevSnapID)
		}
		if st.phase != rb.decision.phase ||
			st.activeRestoreSnapID != rb.decision.activeRestoreSnapID ||
			st.activeRestoreStartedAt != rb.decision.activeRestoreStartedAt ||
			st.inProgressSnapID != rb.decision.inProgressSnapID {
			return fmt.Errorf("Hibernaut %s/%s state drifted during rollback to %s", ns, sm.GetName(), rb.prevSnapID)
		}
		if st.restoreTargetSnapID != rb.decision.restoreTargetSnapID && st.restoreTargetSnapID != rb.prevSnapID {
			return fmt.Errorf("Hibernaut %s/%s restore target changed during rollback to %s", ns, sm.GetName(), rb.prevSnapID)
		}
		curLast, _, _ := unstructured.NestedString(cand.Object, "status", "lastSnapshotID")
		curPrev, _, _ := unstructured.NestedString(cand.Object, "status", "previousSnapshotID")
		if strings.TrimSpace(curLast) != rb.origLastSnapID || strings.TrimSpace(curPrev) != rb.prevSnapID {
			return fmt.Errorf("Hibernaut %s/%s snapshot selection changed during rollback to %s", ns, sm.GetName(), rb.prevSnapID)
		}
		curLastBkt, _, _ := unstructured.NestedString(cand.Object, "status", "snapshotBucket")
		curPrevBkt, _, _ := unstructured.NestedString(cand.Object, "status", "previousSnapshotBucket")
		curLastBkt = strings.TrimSpace(curLastBkt)
		curPrevBkt = strings.TrimSpace(curPrevBkt)
		if curLastBkt != origLastBkt || (curPrevBkt != origPrevBkt && (wantPrevBkt == "" || curPrevBkt != wantPrevBkt)) {
			return fmt.Errorf("Hibernaut %s/%s snapshot bucket changed during rollback to %s", ns, sm.GetName(), rb.prevSnapID)
		}
		if requireTarget && st.restoreTargetSnapID != rb.prevSnapID {
			return fmt.Errorf("Hibernaut %s/%s restore target changed during rollback to %s", ns, sm.GetName(), rb.prevSnapID)
		}
		return nil
	}
	cur := sm
	alreadyTargeted := false
	statusUpdated := false
	baselineDone := false
	seededAttempts := max(0, rb.slot.Attempts)
	for attempt := 0; attempt < 3; attempt++ {
		baselineDone = false
		if attempt > 0 {
			fetched, err := dyn.Resource(hibernautGVR).Namespace(ns).Get(ctx, sm.GetName(), metav1.GetOptions{})
			if err != nil {
				return cur, fmt.Errorf("re-read Hibernaut %s/%s for rollback to %s: %w", ns, sm.GetName(), rb.prevSnapID, err)
			}
			if fetched == nil {
				return cur, fmt.Errorf("re-read Hibernaut %s/%s for rollback to %s returned nil", ns, sm.GetName(), rb.prevSnapID)
			}
			if sm.GetUID() != "" && fetched.GetUID() != sm.GetUID() {
				return cur, fmt.Errorf("Hibernaut %s/%s was replaced during rollback to %s", ns, sm.GetName(), rb.prevSnapID)
			}
			cur = fetched
		}
		if vErr := validateRollback(cur, false); vErr != nil {
			return cur, vErr
		}
		curRT, _, _ := unstructured.NestedString(cur.Object, "status", "restoreTargetSnapshotID")
		if strings.TrimSpace(curRT) == rb.prevSnapID {
			alreadyTargeted = true
			statusUpdated = true
			break
		}
		crossCluster := rb.crossCluster || smIsCrossCluster(cur) || hasCrossClusterMetadata(cur.GetLabels(), cur.GetAnnotations())
		if seededAttempts > 0 || crossCluster {
			// Write P's baseline before switching status so P is never exposed
			// without its baseline; on status 409 the loop redoes both steps.
			seeded, bErr := c.persistHydratedRestoreAttemptBaseline(
				ctx, dyn, ns, cur, rb.prevSnapID, seededAttempts, crossCluster, false,
				func(cand *unstructured.Unstructured) error {
					if vErr := validateRollback(cand, false); vErr != nil {
						return vErr
					}
					candRT, _, _ := unstructured.NestedString(cand.Object, "status", "restoreTargetSnapshotID")
					if strings.TrimSpace(candRT) == rb.prevSnapID {
						return errRollbackAlreadyTargeted
					}
					return nil
				},
			)
			if bErr != nil {
				if errors.Is(bErr, errRollbackAlreadyTargeted) && seeded != nil {
					cur = seeded
					alreadyTargeted = true
					statusUpdated = true
					baselineDone = false
					break
				}
				if seeded != nil {
					cur = seeded
				}
				return cur, bErr
			}
			if seeded == nil {
				return cur, fmt.Errorf("update hydrated restore-attempt baseline %s on Hibernaut %s/%s returned nil", rb.prevSnapID, ns, sm.GetName())
			}
			if vErr := validateRollback(seeded, false); vErr != nil {
				return cur, vErr
			}
			cur = seeded
			baselineDone = true
			curRT, _, _ = unstructured.NestedString(cur.Object, "status", "restoreTargetSnapshotID")
			if strings.TrimSpace(curRT) == rb.prevSnapID {
				alreadyTargeted = true
				statusUpdated = true
				break
			}
		}
		cp := cur.DeepCopy()
		status, _, _ := unstructured.NestedMap(cp.Object, "status")
		if status == nil {
			status = map[string]interface{}{}
		}
		status["restoreTargetSnapshotID"] = rb.prevSnapID
		if wantPrevBkt != "" {
			status["previousSnapshotBucket"] = wantPrevBkt
		}
		status["restoreAttempts"] = seededAttempts
		status["restoreInterruptions"] = max(0, rb.slot.Interruptions)
		status["postRestoreCrashCount"] = max(0, rb.slot.PostRestoreCrashCount)
		status["failureReason"] = ""
		status["lastTransitionTime"] = c.now().UTC().Format(time.RFC3339)
		_ = unstructured.SetNestedMap(cp.Object, status, "status")
		res, err := dyn.Resource(hibernautGVR).Namespace(ns).UpdateStatus(ctx, cp, metav1.UpdateOptions{})
		if err == nil {
			if res == nil {
				return cur, fmt.Errorf("persist rollback target %s on Hibernaut %s/%s returned nil", rb.prevSnapID, ns, sm.GetName())
			}
			cur = res
			statusUpdated = true
			break
		}
		if !apierrors.IsConflict(err) {
			c.log.Info("Failed to persist implicit N-1 rollback target on Hibernaut status",
				"namespace", ns, "hibernaut", sm.GetName(), "previousSnapshotID", rb.prevSnapID, "error", err.Error())
			return cur, fmt.Errorf("persist rollback target %s on Hibernaut %s/%s: %w", rb.prevSnapID, ns, sm.GetName(), err)
		}
	}
	if !statusUpdated {
		return cur, fmt.Errorf("persist rollback target %s on Hibernaut %s/%s: conflict retries exhausted", rb.prevSnapID, ns, sm.GetName())
	}
	if baselineDone {
		return cur, nil
	}
	crossCluster := rb.crossCluster || smIsCrossCluster(cur) || hasCrossClusterMetadata(cur.GetLabels(), cur.GetAnnotations())
	return c.persistHydratedRestoreAttemptBaseline(ctx, dyn, ns, cur, rb.prevSnapID, seededAttempts, crossCluster, alreadyTargeted, func(cand *unstructured.Unstructured) error {
		return validateRollback(cand, true)
	})
}

func (c *Controller) reconcileStaleDeploymentTemplateHashV2(
	ctx context.Context,
	ns string,
	sm *unstructured.Unstructured,
	pod *corev1.Pod,
	incomingHash string,
) (*unstructured.Unstructured, error) {
	if c == nil || sm == nil || pod == nil || incomingHash == "" || hibernautHasLiveSnapshot(sm) {
		return sm, nil
	}
	storedTH2 := strings.TrimSpace(sm.GetAnnotations()[workload.AnnotationTemplateHashV2])
	if storedTH2 == "" {
		return sm, nil
	}
	rsRef, hasRS := workload.FindControllerOwnerRef(pod, workload.KindReplicaSet)
	if !hasRS || rsRef.Name == "" {
		return sm, nil
	}
	kubeClient := c.webhookKubeClient()
	if kubeClient == nil {
		kubeClient = c.clientset
	}
	if kubeClient == nil {
		return sm, nil
	}
	liveRS, err := kubeClient.AppsV1().ReplicaSets(ns).Get(ctx, rsRef.Name, metav1.GetOptions{})
	if err != nil {
		if apierrors.IsNotFound(err) {
			return sm, nil
		}
		return nil, err
	}
	if liveRS == nil || liveRS.DeletionTimestamp != nil || (rsRef.UID != "" && liveRS.UID != "" && liveRS.UID != rsRef.UID) {
		return sm, nil
	}
	if strings.TrimSpace(liveRS.Labels[workload.LabelPodTemplateHash]) != incomingHash {
		return sm, nil
	}
	liveTH2, err := workload.ComputeTemplateHashV2(&liveRS.Spec.Template)
	if err != nil || liveTH2 == storedTH2 {
		return sm, err
	}
	dyn := c.webhookDynamicClient()
	if dyn == nil {
		dyn = c.dynClient
	}
	if dyn == nil {
		return sm, nil
	}
	cur := sm
	var lastErr error
	for attempt := 0; attempt < 3; attempt++ {
		if attempt > 0 {
			fetched, gErr := dyn.Resource(hibernautGVR).Namespace(ns).Get(ctx, sm.GetName(), metav1.GetOptions{})
			if gErr != nil {
				return nil, gErr
			}
			cur = fetched
		}
		curHash, _, _ := unstructured.NestedString(cur.Object, "status", "templateHash")
		if strings.TrimSpace(curHash) != incomingHash || hibernautHasLiveSnapshot(cur) {
			return cur, nil
		}
		if strings.TrimSpace(cur.GetAnnotations()[workload.AnnotationTemplateHashV2]) == liveTH2 ||
			strings.TrimSpace(cur.GetAnnotations()[workload.AnnotationTemplateHashV2]) == "" {
			return cur, nil
		}
		cp := cur.DeepCopy()
		anns := cp.GetAnnotations()
		anns[workload.AnnotationTemplateHashV2] = liveTH2
		cp.SetAnnotations(anns)
		res, uErr := dyn.Resource(hibernautGVR).Namespace(ns).Update(ctx, cp, metav1.UpdateOptions{})
		if uErr == nil && res != nil {
			return res, nil
		}
		lastErr = uErr
		if !apierrors.IsConflict(uErr) {
			return nil, uErr
		}
	}
	return nil, cmp.Or(lastErr, fmt.Errorf("conflict reconciling template-hash-v2 for %s/%s", ns, sm.GetName()))
}

func (c *Controller) persistUploadBucketOverrideOnHibernaut(ctx context.Context, sm *unstructured.Unstructured, ns, bucket string) *unstructured.Unstructured {
	bucket = strings.TrimSpace(bucket)
	if c == nil || sm == nil || bucket == "" {
		return nil
	}
	dyn := c.webhookDynamicClient()
	if dyn == nil {
		return nil
	}
	smName := strings.TrimSpace(sm.GetName())
	if smName == "" {
		return nil
	}
	cur := sm
	for attempt := 0; attempt < 3; attempt++ {
		if attempt > 0 {
			fetched, err := dyn.Resource(hibernautGVR).Namespace(ns).Get(ctx, smName, metav1.GetOptions{})
			if err != nil || fetched == nil {
				return nil
			}
			cur = fetched
		}
		existing, _, _ := unstructured.NestedString(cur.Object, "status", "uploadBucketOverride")
		if strings.TrimSpace(existing) == bucket {
			return cur
		}
		copySM := cur.DeepCopy()
		status, _, _ := unstructured.NestedMap(copySM.Object, "status")
		if status == nil {
			status = map[string]interface{}{}
		}
		status["uploadBucketOverride"] = bucket
		_ = unstructured.SetNestedMap(copySM.Object, status, "status")
		updated, err := dyn.Resource(hibernautGVR).Namespace(ns).UpdateStatus(ctx, copySM, metav1.UpdateOptions{})
		if err == nil && updated != nil {
			c.detectAndWarnStaleCRDSchema(ctx, ns, smName, status, updated)
			return updated
		}
		if !apierrors.IsConflict(err) {
			return nil
		}
	}
	return nil
}

func (c *Controller) persistTemplateHashOnHibernaut(ctx context.Context, ns string, sm *unstructured.Unstructured, templateHash string) (*unstructured.Unstructured, error) {
	if c == nil || sm == nil {
		return sm, nil
	}
	dyn := c.webhookDynamicClient()
	if dyn == nil {
		return nil, fmt.Errorf("missing webhook dynamic client")
	}
	smName := strings.TrimSpace(sm.GetName())
	if smName == "" {
		return nil, fmt.Errorf("missing Hibernaut name")
	}
	cur := sm
	var lastErr error
	for attempt := 0; attempt < 3; attempt++ {
		if attempt > 0 {
			fetched, err := dyn.Resource(hibernautGVR).Namespace(ns).Get(ctx, smName, metav1.GetOptions{})
			if err != nil {
				return nil, err
			}
			cur = fetched
		}
		existing, _, _ := unstructured.NestedString(cur.Object, "status", "templateHash")
		if strings.TrimSpace(existing) != "" {
			return cur, nil
		}
		copySM := cur.DeepCopy()
		status, _, _ := unstructured.NestedMap(copySM.Object, "status")
		if status == nil {
			status = map[string]interface{}{}
		}
		status["templateHash"] = templateHash
		_ = unstructured.SetNestedMap(copySM.Object, status, "status")
		updated, err := dyn.Resource(hibernautGVR).Namespace(ns).UpdateStatus(ctx, copySM, metav1.UpdateOptions{})
		if err == nil && updated != nil {
			c.detectAndWarnStaleCRDSchema(ctx, ns, smName, status, updated)
			return updated, nil
		}
		lastErr = err
		if !apierrors.IsConflict(err) {
			return nil, err
		}
	}
	return nil, cmp.Or(lastErr, fmt.Errorf("conflict stamping templateHash on %s/%s", ns, smName))
}

const (
	admissionGCTailTimeout        = 5 * time.Second
	maxConcurrentAdmissionGCTails = 32
)

type deploymentSnapEntry struct {
	id     string
	bucket string
}

func (c *Controller) getAdmissionGCTailSem() chan struct{} {
	c.admissionGCTailSemOnce.Do(func() {
		c.admissionGCTailSem = make(chan struct{}, maxConcurrentAdmissionGCTails)
	})
	return c.admissionGCTailSem
}

func (c *Controller) waitForAdmissionGCTail() {
	if c != nil {
		c.admissionGCTailWG.Wait()
	}
}

func (c *Controller) isOwnedSnapshotActivelyRestoring(cur *unstructured.Unstructured, ns, id string, now time.Time) bool {
	if isSnapshotActivelyRestoring(cur, id, now) {
		return true
	}
	ref, synced := c.hasInformerPodRestoringFrom(ns, id)
	return ref || !synced
}

func (c *Controller) podOwnedByDeploymentUID(ctx context.Context, ns string, pod *corev1.Pod, depUID types.UID) bool {
	if c == nil || pod == nil || depUID == "" {
		return false
	}
	rsRef, hasRS := workload.FindControllerOwnerRef(pod, workload.KindReplicaSet)
	if !hasRS {
		return false
	}
	rs, err := c.getReplicaSetReadOnly(ctx, c.webhookKubeClient(), ns, rsRef.Name, string(rsRef.UID))
	if err != nil || rs == nil {
		return false
	}
	if rsRef.UID != "" && rs.UID != "" && rs.UID != rsRef.UID {
		return false
	}
	depRef, hasDep := findControllerOwnerRefInSlice(rs.OwnerReferences, workload.KindDeployment)
	return hasDep && depRef.UID != "" && depRef.UID == depUID
}

func (c *Controller) runDetachedDeploymentGCTail(
	ctx context.Context,
	dyn dynamic.Interface,
	ns, smName string,
	updated *unstructured.Unstructured,
	immediateDeletes []deploymentSnapEntry,
	immediateIDs []string,
	owned map[string]bool,
	ownedBucketList []string,
) {
	sem := c.getAdmissionGCTailSem()
	select {
	case sem <- struct{}{}:
	default:
		c.log.Info("Skipping detached Deployment GC tail at concurrency cap; orphan sweep will reclaim abandoned snapshots",
			"namespace", ns, "hibernaut", smName, "count", len(immediateDeletes))
		return
	}
	updatedCopy := updated.DeepCopy()
	idsCopy := slices.Clone(immediateIDs)
	deletesCopy := slices.Clone(immediateDeletes)
	ownedCopy := maps.Clone(owned)
	ownedListCopy := slices.Clone(ownedBucketList)
	c.admissionGCTailWG.Add(1)
	go func() {
		defer c.admissionGCTailWG.Done()
		defer func() { <-sem }()
		bgCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), admissionGCTailTimeout)
		defer cancel()
		curSM := updatedCopy
		origUID := curSM.GetUID()
		if len(idsCopy) > 0 {
			refreshed, replaced, _ := c.persistAuthorizedGCOnHibernautForUIDWithClient(bgCtx, dyn, ns, smName, origUID, "", idsCopy...)
			if replaced {
				c.log.Info("Skipping detached Deployment GC tail sync and deletion after Hibernaut UID changed or was deleted",
					"namespace", ns, "hibernaut", smName, "count", len(deletesCopy))
				return
			}
			if refreshed != nil {
				curSM = refreshed
			}
		}
		logicalKey, _, _ := unstructured.NestedString(curSM.Object, "spec", "logicalKey")
		if live, stop := c.syncWorkloadStateToGCSAllowEmptyChecked(bgCtx, curSM, origUID, strings.TrimSpace(logicalKey), true, idsCopy...); stop {
			msg := "Skipping detached Deployment GC tail deletion after Hibernaut logicalKey mismatch during sync"
			if live == nil || hibernautUIDChanged(origUID, live.GetUID()) {
				msg = "Skipping detached Deployment GC tail deletion after Hibernaut UID changed or was deleted during sync"
			}
			c.log.Info(msg, "namespace", ns, "hibernaut", smName, "count", len(deletesCopy))
			return
		}
		for _, d := range deletesCopy {
			if d.bucket != "" && ownedCopy[d.bucket] {
				c.enqueueAsyncExplicitBucketSnapshotDelete(bgCtx, d.bucket, ns, d.id)
				continue
			}
			for _, ob := range ownedListCopy {
				c.enqueueAsyncExplicitBucketSnapshotDelete(bgCtx, ob, ns, d.id)
			}
		}
	}()
}

func (c *Controller) abandonDeploymentSnapshotsOnRollout(ctx context.Context, ns string, sm *unstructured.Unstructured, prevHash, incomingHash string) (*unstructured.Unstructured, error) {
	if c == nil || sm == nil {
		return sm, nil
	}
	dyn := c.webhookDynamicClient()
	if dyn == nil {
		return nil, fmt.Errorf("missing webhook dynamic client")
	}
	smName := strings.TrimSpace(sm.GetName())
	if smName == "" {
		return nil, fmt.Errorf("missing Hibernaut name")
	}
	owned := c.ownedBuckets()
	ownedBucketList := c.ownedBucketList()
	cur := sm
	var lastErr error
	var ownedDeletes []deploymentSnapEntry
	var immediateDeletes []deploymentSnapEntry
	var localClearOnly []deploymentSnapEntry
	var updated *unstructured.Unstructured
	for attempt := 0; attempt < 3; attempt++ {
		if attempt > 0 {
			fetched, err := dyn.Resource(hibernautGVR).Namespace(ns).Get(ctx, smName, metav1.GetOptions{})
			if err != nil {
				return nil, err
			}
			cur = fetched
		}
		curHash, _, _ := unstructured.NestedString(cur.Object, "status", "templateHash")
		curHash = strings.TrimSpace(curHash)
		if curHash == incomingHash {
			return cur, nil
		}
		if activeSnap, inFlight := isDeploymentCaptureInFlight(cur, c.now()); inFlight {
			return nil, fmt.Errorf("in-flight snapshot %s still within captureDeadline grace", activeSnap)
		}
		// Clear the prior template-hash-v2 annotation before advancing status.templateHash
		// so a failed metadata update or crash never strands the old digest under the new hash.
		if strings.TrimSpace(cur.GetAnnotations()[workload.AnnotationTemplateHashV2]) != "" {
			metaCopy := cur.DeepCopy()
			copyAnns := metaCopy.GetAnnotations()
			delete(copyAnns, workload.AnnotationTemplateHashV2)
			if len(copyAnns) == 0 {
				metaCopy.SetAnnotations(nil)
			} else {
				metaCopy.SetAnnotations(copyAnns)
			}
			metaRes, mErr := dyn.Resource(hibernautGVR).Namespace(ns).Update(ctx, metaCopy, metav1.UpdateOptions{})
			if mErr != nil {
				lastErr = mErr
				if apierrors.IsConflict(mErr) {
					continue
				}
				return nil, mErr
			}
			if metaRes != nil {
				cur = metaRes
			}
		}
		liveLast, _, _ := unstructured.NestedString(cur.Object, "status", "lastSnapshotID")
		liveLastBkt, _, _ := unstructured.NestedString(cur.Object, "status", "snapshotBucket")
		livePrev, _, _ := unstructured.NestedString(cur.Object, "status", "previousSnapshotID")
		livePrevBkt, _, _ := unstructured.NestedString(cur.Object, "status", "previousSnapshotBucket")
		liveInProg, _, _ := unstructured.NestedString(cur.Object, "status", "inProgressSnapshotID")
		liveRT, _, _ := unstructured.NestedString(cur.Object, "status", "restoreTargetSnapshotID")
		liveExh, _, _ := unstructured.NestedString(cur.Object, "status", "exhaustedSnapshotID")
		liveActRest, _, _ := unstructured.NestedString(cur.Object, "status", "activeRestoreSnapshotID")

		bucketByID := map[string]string{}
		var order []string
		addCand := func(rawID, rawBkt string) {
			id := strings.TrimSpace(rawID)
			bkt := strings.TrimSpace(rawBkt)
			if !gcsstore.IsValidSnapshotID(id) {
				return
			}
			if existingBkt, seen := bucketByID[id]; seen {
				if existingBkt == "" && bkt != "" {
					bucketByID[id] = bkt
				}
				return
			}
			bucketByID[id] = bkt
			order = append(order, id)
		}
		trimmedInProg := strings.TrimSpace(liveInProg)
		addCand(liveLast, liveLastBkt)
		addCand(livePrev, livePrevBkt)
		// Never enqueue inProgressSnapshotID for deletion on rollout; clear it from status only
		// once captureDeadline grace has elapsed (orphan sweep reclaims any stranded object).
		if strings.TrimSpace(liveRT) != trimmedInProg {
			addCand(liveRT, "")
		}
		if strings.TrimSpace(liveExh) != trimmedInProg {
			addCand(liveExh, "")
		}
		if strings.TrimSpace(liveActRest) != trimmedInProg {
			addCand(liveActRest, "")
		}

		ownedDeletes = ownedDeletes[:0]
		immediateDeletes = immediateDeletes[:0]
		localClearOnly = localClearOnly[:0]
		now := c.now().UTC()
		for _, id := range order {
			bkt := bucketByID[id]
			if bkt != "" && !owned[bkt] {
				localClearOnly = append(localClearOnly, deploymentSnapEntry{id: id, bucket: bkt})
			} else if bkt != "" || len(ownedBucketList) > 0 {
				entry := deploymentSnapEntry{id: id, bucket: bkt}
				ownedDeletes = append(ownedDeletes, entry)
				if !c.isOwnedSnapshotActivelyRestoring(cur, ns, id, now) {
					immediateDeletes = append(immediateDeletes, entry)
				}
			} else {
				localClearOnly = append(localClearOnly, deploymentSnapEntry{id: id, bucket: bkt})
			}
		}

		copySM := cur.DeepCopy()
		status, _, _ := unstructured.NestedMap(copySM.Object, "status")
		if status == nil {
			status = map[string]interface{}{}
		}
		status["phase"] = "Pending"
		status["kueueEvicted"] = false
		status["templateHash"] = incomingHash
		status["activePod"] = ""
		status["activePodUID"] = ""
		status["currentNode"] = ""
		status["targetNode"] = ""
		status["preemptedNode"] = ""
		status["failureReason"] = ""
		status["lastSnapshotID"] = ""
		status["snapshotBucket"] = ""
		status["lastSnapshotCreatedAt"] = ""
		status["previousSnapshotID"] = ""
		status["previousSnapshotBucket"] = ""
		status["previousSnapshotCreatedAt"] = ""
		status["inProgressSnapshotID"] = ""
		status["inProgressSnapshotBucket"] = ""
		status["captureDeadline"] = ""
		status["restoreTargetSnapshotID"] = ""
		status["exhaustedSnapshotID"] = ""
		status["activeRestoreSnapshotID"] = ""
		status["activeRestoreStartedAt"] = ""
		status["lastRestoreFailureTime"] = ""
		status["restoreInterruptions"] = int64(0)
		status["incompatibleSnapshotIDs"] = []interface{}{}
		status["coldRestartCause"] = ""
		status["failedRestoreNodes"] = []interface{}{}
		status["incompatibleRestoreNodes"] = []interface{}{}
		status["hostFaultRestoreNodes"] = []interface{}{}
		status["incompatibleAccelerators"] = []interface{}{}
		status["antiAffinityRelaxed"] = false
		status["pendingRecreatePodUID"] = ""
		status["pendingRecreateReason"] = ""
		status["containerName"] = ""
		status["hydratedStateUID"] = ""
		status["lastTransitionTime"] = now.Format(time.RFC3339)
		status["message"] = fmt.Sprintf("Deployment pod-template-hash changed from %s to %s; abandoned prior snapshots and admitting clean ColdRestart", cmp.Or(curHash, prevHash), incomingHash)
		if len(ownedDeletes) > 0 {
			additions := make([]abandonedSnapshotRecord, 0, len(ownedDeletes))
			for _, d := range ownedDeletes {
				additions = append(additions, abandonedSnapshotRecord{
					snapID: d.id,
					bucket: cmp.Or(d.bucket, c.localBucket),
					expiry: now,
				})
			}
			curAbandoned, _, _ := unstructured.NestedString(copySM.Object, "status", "abandonedSnapshots")
			status["abandonedSnapshots"] = formatAbandonedSnapshotsWithAdditions(curAbandoned, additions)
		}
		_ = unstructured.SetNestedMap(copySM.Object, status, "status")

		// Status-first barrier: UpdateStatus must succeed before enqueuing any snapshot deletion.
		res, err := dyn.Resource(hibernautGVR).Namespace(ns).UpdateStatus(ctx, copySM, metav1.UpdateOptions{})
		if err == nil && res != nil {
			c.detectAndWarnStaleCRDSchema(ctx, ns, smName, status, res)
			updated = res
			lastErr = nil
			break
		}
		lastErr = err
		if !apierrors.IsConflict(err) {
			return nil, err
		}
	}
	if updated == nil {
		return nil, cmp.Or(lastErr, fmt.Errorf("conflict abandoning Deployment snapshots for %s/%s", ns, smName))
	}
	for _, d := range localClearOnly {
		c.invalidateCommittedSnapshotCache(d.id)
	}
	if len(ownedDeletes) > 0 {
		for _, d := range ownedDeletes {
			c.invalidateCommittedSnapshotCache(d.id)
		}
		immediateIDs := make([]string, 0, len(immediateDeletes))
		for _, d := range immediateDeletes {
			immediateIDs = append(immediateIDs, d.id)
		}
		if len(immediateIDs) > 0 {
			c.clearFailedSnapshotProtectionByIDs(immediateIDs...)
		}
		if deferred := len(ownedDeletes) - len(immediateDeletes); deferred > 0 {
			c.log.V(1).Info("Deferred immediate Deployment rollout snapshot delete for actively restoring snapshot(s) to orphan sweep",
				"namespace", ns, "hibernaut", smName, "deferred", deferred)
		}
		c.runDetachedDeploymentGCTail(ctx, dyn, ns, smName, updated, immediateDeletes, immediateIDs, owned, ownedBucketList)
	}
	c.log.Info("Abandoned prior Deployment snapshots on pod-template-hash rollout",
		"namespace", ns, "hibernaut", smName, "previousHash", prevHash, "templateHash", incomingHash,
		"ownedDeleted", len(immediateDeletes), "deferredRestoring", len(ownedDeletes)-len(immediateDeletes), "peerClearedOnly", len(localClearOnly))
	return updated, nil
}

func isDeploymentCaptureInFlight(sm *unstructured.Unstructured, now time.Time) (string, bool) {
	if sm == nil || sm.Object == nil {
		return "", false
	}
	phase, _, _ := unstructured.NestedString(sm.Object, "status", "phase")
	inProg, _, _ := unstructured.NestedString(sm.Object, "status", "inProgressSnapshotID")
	inProg = strings.TrimSpace(inProg)
	if strings.TrimSpace(phase) != "Snapshotting" || inProg == "" {
		return "", false
	}
	dlRaw, _, _ := unstructured.NestedString(sm.Object, "status", "captureDeadline")
	dlRaw = strings.TrimSpace(dlRaw)
	if dlRaw == "" {
		return "", false
	}
	dl, err := time.Parse(time.RFC3339Nano, dlRaw)
	if err != nil {
		return "", false
	}
	if !now.After(dl.Add(deferredKillSnapshottingGrace)) {
		return inProg, true
	}
	return "", false
}

func (c *Controller) getCachedOrLivePodForCollision(ctx context.Context, ns, name string) *corev1.Pod {
	if c == nil || ns == "" || name == "" {
		return nil
	}
	c.informersMu.RLock()
	podLister := c.podLister
	podSynced := c.podInformerSynced
	standbyIdx := c.standbyPodIndexer
	standbySynced := c.standbyPodInformerSynced
	c.informersMu.RUnlock()
	if c.listersReady() && podLister != nil && podSynced != nil && podSynced() {
		if p, err := podLister.Pods(ns).Get(name); err == nil && p != nil {
			return p
		}
	}
	if standbyIdx != nil && standbySynced != nil && standbySynced() {
		if obj, exists, err := standbyIdx.GetByKey(ns + "/" + name); err == nil && exists {
			if p, ok := obj.(*corev1.Pod); ok && p != nil {
				return p
			}
		}
	}
	if kubeClient := c.webhookKubeClient(); kubeClient != nil {
		if p, err := kubeClient.CoreV1().Pods(ns).Get(ctx, name, metav1.GetOptions{}); err == nil && p != nil {
			return p
		}
	}
	return nil
}

// invalidateDeploymentSnapshotsOnIneligibleBypass moves last/previous snapshot references
// on an existing deploy-<name> CR into status.abandonedSnapshots (status-first, owned buckets
// only) when a Deployment Pod is bypassed as ineligible (for example after scaling above 1 or
// raising maxSurge), skipping while Snapshotting and keeping templateHash, activePod, and phase.
func (c *Controller) invalidateDeploymentSnapshotsOnIneligibleBypass(ctx context.Context, ns string, dep *appsv1.Deployment, rejectReason string) {
	if c == nil || dep == nil || dep.DeletionTimestamp != nil {
		return
	}
	dyn := c.webhookDynamicClient()
	if dyn == nil {
		return
	}
	smName := workload.DeploymentMigrationName(dep.Name)
	if smName == "" {
		return
	}
	owned := c.ownedBuckets()
	ownedBucketList := c.ownedBucketList()
	var ownedDeletes []deploymentSnapEntry
	var immediateDeletes []deploymentSnapEntry
	var localClearOnly []deploymentSnapEntry
	var updated *unstructured.Unstructured
	for attempt := 0; attempt < 3; attempt++ {
		cur, err := dyn.Resource(hibernautGVR).Namespace(ns).Get(ctx, smName, metav1.GetOptions{})
		if err != nil || cur == nil || cur.GetDeletionTimestamp() != nil {
			return
		}
		specKind, _, _ := unstructured.NestedString(cur.Object, "spec", "workloadKind")
		specName, _, _ := unstructured.NestedString(cur.Object, "spec", "workloadName")
		if strings.TrimSpace(specKind) != workload.KindDeployment || strings.TrimSpace(specName) != dep.Name {
			return
		}
		if ownerRef := metav1.GetControllerOfNoCopy(cur); ownerRef != nil && ownerRef.UID != "" && dep.UID != "" && ownerRef.UID != dep.UID {
			return
		}
		phase, _, _ := unstructured.NestedString(cur.Object, "status", "phase")
		inProg, _, _ := unstructured.NestedString(cur.Object, "status", "inProgressSnapshotID")
		inProg = strings.TrimSpace(inProg)
		if strings.TrimSpace(phase) == "Snapshotting" && inProg != "" {
			return
		}
		liveLast, _, _ := unstructured.NestedString(cur.Object, "status", "lastSnapshotID")
		liveLastBkt, _, _ := unstructured.NestedString(cur.Object, "status", "snapshotBucket")
		livePrev, _, _ := unstructured.NestedString(cur.Object, "status", "previousSnapshotID")
		livePrevBkt, _, _ := unstructured.NestedString(cur.Object, "status", "previousSnapshotBucket")
		liveLast = strings.TrimSpace(liveLast)
		livePrev = strings.TrimSpace(livePrev)
		if liveLast == "" && livePrev == "" {
			return
		}
		now := c.now().UTC()
		ownedDeletes = ownedDeletes[:0]
		immediateDeletes = immediateDeletes[:0]
		localClearOnly = localClearOnly[:0]
		seen := map[string]bool{}
		addSnap := func(id, rawBkt string) {
			if !gcsstore.IsValidSnapshotID(id) || seen[id] {
				return
			}
			seen[id] = true
			bkt := strings.TrimSpace(rawBkt)
			if bkt != "" && !owned[bkt] {
				localClearOnly = append(localClearOnly, deploymentSnapEntry{id: id, bucket: bkt})
			} else if bkt != "" || len(ownedBucketList) > 0 {
				entry := deploymentSnapEntry{id: id, bucket: bkt}
				ownedDeletes = append(ownedDeletes, entry)
				if !c.isOwnedSnapshotActivelyRestoring(cur, ns, id, now) {
					immediateDeletes = append(immediateDeletes, entry)
				}
			} else {
				localClearOnly = append(localClearOnly, deploymentSnapEntry{id: id, bucket: bkt})
			}
		}
		addSnap(liveLast, liveLastBkt)
		addSnap(livePrev, livePrevBkt)

		copySM := cur.DeepCopy()
		status, _, _ := unstructured.NestedMap(copySM.Object, "status")
		if status == nil {
			status = map[string]interface{}{}
		}
		status["lastSnapshotID"] = ""
		status["snapshotBucket"] = ""
		status["lastSnapshotCreatedAt"] = ""
		status["previousSnapshotID"] = ""
		status["previousSnapshotBucket"] = ""
		status["previousSnapshotCreatedAt"] = ""
		if rt, _, _ := unstructured.NestedString(cur.Object, "status", "restoreTargetSnapshotID"); seen[strings.TrimSpace(rt)] {
			status["restoreTargetSnapshotID"] = ""
		}
		if exh, _, _ := unstructured.NestedString(cur.Object, "status", "exhaustedSnapshotID"); seen[strings.TrimSpace(exh)] {
			status["exhaustedSnapshotID"] = ""
		}
		status["lastTransitionTime"] = now.Format(time.RFC3339)
		status["message"] = fmt.Sprintf("Cleared stale Deployment snapshots after ineligible bypass (%s)", rejectReason)
		if len(ownedDeletes) > 0 {
			additions := make([]abandonedSnapshotRecord, 0, len(ownedDeletes))
			for _, d := range ownedDeletes {
				additions = append(additions, abandonedSnapshotRecord{
					snapID: d.id,
					bucket: cmp.Or(d.bucket, c.localBucket),
					expiry: now,
				})
			}
			curAbandoned, _, _ := unstructured.NestedString(copySM.Object, "status", "abandonedSnapshots")
			status["abandonedSnapshots"] = formatAbandonedSnapshotsWithAdditions(curAbandoned, additions)
		}
		_ = unstructured.SetNestedMap(copySM.Object, status, "status")
		res, uErr := dyn.Resource(hibernautGVR).Namespace(ns).UpdateStatus(ctx, copySM, metav1.UpdateOptions{})
		if uErr == nil && res != nil {
			c.detectAndWarnStaleCRDSchema(ctx, ns, smName, status, res)
			updated = res
			break
		}
		if !apierrors.IsConflict(uErr) {
			c.log.V(1).Info("Failed to invalidate Deployment snapshots on ineligible bypass",
				"namespace", ns, "hibernaut", smName, "error", uErr.Error())
			return
		}
	}
	if updated == nil {
		return
	}
	for _, d := range localClearOnly {
		c.invalidateCommittedSnapshotCache(d.id)
	}
	if len(ownedDeletes) > 0 {
		for _, d := range ownedDeletes {
			c.invalidateCommittedSnapshotCache(d.id)
		}
		immediateIDs := make([]string, 0, len(immediateDeletes))
		for _, d := range immediateDeletes {
			immediateIDs = append(immediateIDs, d.id)
		}
		if len(immediateIDs) > 0 {
			c.clearFailedSnapshotProtectionByIDs(immediateIDs...)
		}
		if deferred := len(ownedDeletes) - len(immediateDeletes); deferred > 0 {
			c.log.V(1).Info("Deferred immediate Deployment invalidation snapshot delete for actively restoring snapshot(s) to orphan sweep",
				"namespace", ns, "hibernaut", smName, "deferred", deferred)
		}
		c.runDetachedDeploymentGCTail(ctx, dyn, ns, smName, updated, immediateDeletes, immediateIDs, owned, ownedBucketList)
	}
}

func (c *Controller) markHibernautColdRestartFromAdmission(
	ctx context.Context,
	sm *unstructured.Unstructured,
	target workload.Target,
	pod *corev1.Pod,
	msg string,
	excludedSnapshotIDs []string,
	isDryRun bool,
) *unstructured.Unstructured {
	return c.markHibernautColdRestartFromAdmissionWithDelete(ctx, sm, target, pod, msg, excludedSnapshotIDs, isDryRun, false)
}

func (c *Controller) markHibernautColdRestartFromAdmissionWithDelete(
	ctx context.Context,
	sm *unstructured.Unstructured,
	target workload.Target,
	pod *corev1.Pod,
	msg string,
	excludedSnapshotIDs []string,
	isDryRun bool,
	deleteClearedSnapshots bool,
) *unstructured.Unstructured {
	if isDryRun || c == nil || sm == nil {
		return sm
	}
	dyn := c.webhookDynamicClient()
	if dyn == nil {
		return sm
	}
	origUID := sm.GetUID()
	curSM := sm
	for attempt := 0; attempt < 3; attempt++ {
		if attempt > 0 {
			liveSM, gErr := dyn.Resource(hibernautGVR).Namespace(target.Namespace).Get(ctx, target.HibernautName, metav1.GetOptions{})
			if gErr != nil || liveSM == nil || hibernautUIDChanged(origUID, liveSM.GetUID()) {
				return curSM
			}
			curSM = liveSM
		}
		curPhase, _, _ := unstructured.NestedString(curSM.Object, "status", "phase")
		curLast, _, _ := unstructured.NestedString(curSM.Object, "status", "lastSnapshotID")
		curSnapBkt, _, _ := unstructured.NestedString(curSM.Object, "status", "snapshotBucket")
		curPrev, _, _ := unstructured.NestedString(curSM.Object, "status", "previousSnapshotID")
		curPrevBkt, _, _ := unstructured.NestedString(curSM.Object, "status", "previousSnapshotBucket")
		curRT, _, _ := unstructured.NestedString(curSM.Object, "status", "restoreTargetSnapshotID")
		curInProg, _, _ := unstructured.NestedString(curSM.Object, "status", "inProgressSnapshotID")
		curLast = strings.TrimSpace(curLast)
		curSnapBkt = strings.TrimSpace(curSnapBkt)
		curPrev = strings.TrimSpace(curPrev)
		curPrevBkt = strings.TrimSpace(curPrevBkt)
		curRT = strings.TrimSpace(curRT)
		curInProg = strings.TrimSpace(curInProg)
		if attempt > 0 {
			switch curPhase {
			case "Completed", "Failed", "Snapshotting", "Restoring", "Resumed":
				return curSM
			}
			if curInProg != "" ||
				(curLast != "" && !slices.Contains(excludedSnapshotIDs, curLast)) ||
				(curPrev != "" && !slices.Contains(excludedSnapshotIDs, curPrev)) ||
				(curRT != "" && !slices.Contains(excludedSnapshotIDs, curRT)) {
				return curSM
			}
		}
		if curLast == "" &&
			curPrev == "" &&
			curRT == "" &&
			(curPhase == "Migrating (ColdRestart)" || curPhase == "Pending" || curPhase == "Running" || curPhase == "Running (ColdRestart)") {
			return curSM
		}
		copySM := curSM.DeepCopy()
		status, _, _ := unstructured.NestedMap(copySM.Object, "status")
		if status == nil {
			status = map[string]interface{}{}
		}
		coldCount, _, _ := unstructured.NestedInt64(copySM.Object, "status", "coldRestartCount")
		nowStr := c.now().UTC().Format(time.RFC3339)
		status["phase"] = "Migrating (ColdRestart)"
		status["coldRestartCount"] = coldCount + 1
		status["lastColdRestartReason"] = msg
		status["lastSnapshotID"] = ""
		status["snapshotBucket"] = ""
		status["lastSnapshotCreatedAt"] = ""
		status["previousSnapshotID"] = ""
		status["previousSnapshotBucket"] = ""
		status["previousSnapshotCreatedAt"] = ""
		status["restoreTargetSnapshotID"] = ""
		status["exhaustedSnapshotID"] = ""
		status["activeRestoreSnapshotID"] = ""
		status["activeRestoreStartedAt"] = ""
		status["activePod"] = ""
		status["activePodUID"] = ""
		status["currentNode"] = ""
		status["targetNode"] = ""
		status["kueueEvicted"] = false
		status["restoreAttempts"] = int64(0)
		status["antiAffinityRelaxed"] = false
		status["failedRestoreNodes"] = []interface{}{}
		status["incompatibleRestoreNodes"] = []interface{}{}
		status["incompatibleAccelerators"] = []interface{}{}
		delete(status, "targetAccelerator")
		status["message"] = msg
		status["lastTransitionTime"] = nowStr
		_ = unstructured.SetNestedMap(copySM.Object, status, "status")
		updated, uErr := dyn.Resource(hibernautGVR).Namespace(target.Namespace).UpdateStatus(ctx, copySM, metav1.UpdateOptions{})
		if uErr == nil && updated != nil {
			if hibernautUIDChanged(origUID, updated.GetUID()) {
				return curSM
			}
			metrics.Default().RecordColdRestart("restore")
			if c.canEmitEvents() {
				var refs []events.ObjectRef
				refs = append(refs, events.RefFromUnstructured(updated, "hibernaut.gke.io/v1alpha1", "Hibernaut"))
				if ownerRef := resolvePodPrimaryOwnerObjectRef(pod, target.Namespace); ownerRef.Name != "" {
					refs = append(refs, ownerRef)
				}
				if pod != nil && pod.Name != "" {
					refs = append(refs, events.RefFromPod(pod))
				}
				c.emitEvent(ctx, corev1.EventTypeWarning, events.ReasonColdRestartFallback, msg, refs...)
			}
			syncKey, _ := validatedCRLogicalKey(updated, target.LogicalKey)
			if live, stop := c.syncWorkloadStateToGCSAllowEmptyChecked(ctx, updated, origUID, cmp.Or(syncKey, target.LogicalKey), true, excludedSnapshotIDs...); stop {
				msg := "Skipping admission ColdRestart snapshot deletion after Hibernaut logicalKey mismatch during sync"
				if live == nil || hibernautUIDChanged(origUID, live.GetUID()) {
					msg = "Skipping admission ColdRestart snapshot deletion after Hibernaut UID changed or was deleted during sync"
				}
				c.log.Info(msg, "hibernaut", target.HibernautName, "namespace", target.Namespace)
				return updated
			}
			if deleteClearedSnapshots {
				delNS := cmp.Or(strings.TrimSpace(target.Namespace), strings.TrimSpace(updated.GetNamespace()))
				type clearedSnapEntry struct {
					id      string
					buckets []string
				}
				var toDelete []clearedSnapEntry
				addCleared := func(sid string, buckets ...string) {
					sid = strings.TrimSpace(sid)
					if sid == "" || sid == curInProg {
						return
					}
					idx := -1
					for i := range toDelete {
						if toDelete[i].id == sid {
							idx = i
							break
						}
					}
					if idx < 0 {
						idx = len(toDelete)
						toDelete = append(toDelete, clearedSnapEntry{id: sid})
					}
					for _, b := range buckets {
						b = strings.TrimSpace(b)
						if b != "" && !slices.Contains(toDelete[idx].buckets, b) {
							toDelete[idx].buckets = append(toDelete[idx].buckets, b)
						}
					}
				}
				addCleared(curLast, curSnapBkt)
				addCleared(curPrev, curPrevBkt)
				addCleared(curRT, curSnapBkt, curPrevBkt)
				for _, entry := range toDelete {
					c.enqueueAsyncSnapshotDelete(ctx, delNS, entry.id, entry.buckets...)
				}
			}
			return updated
		}
		if !apierrors.IsConflict(uErr) {
			if uErr != nil {
				c.log.Error(uErr, "Failed to update Hibernaut status for ColdRestart fallback during Pod admission",
					"hibernaut", target.HibernautName, "namespace", target.Namespace)
			}
			return curSM
		}
	}
	return curSM
}

func isHibernautPreStopHandler(h *corev1.LifecycleHandler) bool {
	if h == nil || h.HTTPGet == nil {
		return false
	}
	return h.HTTPGet.Host == "127.0.0.1" &&
		h.HTTPGet.Port.IntValue() == 18443 &&
		(h.HTTPGet.Path == "/prestop" || strings.HasPrefix(h.HTTPGet.Path, "/prestop?"))
}

func containerHasExecProbe(c corev1.Container) bool {
	return (c.LivenessProbe != nil && c.LivenessProbe.Exec != nil) ||
		(c.ReadinessProbe != nil && c.ReadinessProbe.Exec != nil) ||
		(c.StartupProbe != nil && c.StartupProbe.Exec != nil)
}

func findFirstExecProbeContainer(containers, initContainers []corev1.Container) string {
	for _, c := range containers {
		if containerHasExecProbe(c) {
			return c.Name
		}
	}
	for _, ic := range initContainers {
		if ic.RestartPolicy != nil && *ic.RestartPolicy == corev1.ContainerRestartPolicyAlways && containerHasExecProbe(ic) {
			return ic.Name
		}
	}
	return ""
}
