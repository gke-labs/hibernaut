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
	"strings"
	"time"

	admissionv1 "k8s.io/api/admission/v1"
	appsv1 "k8s.io/api/apps/v1"
	batchv1 "k8s.io/api/batch/v1"
	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/types"

	"github.com/gke-labs/hibernaut/pkg/events"
	"github.com/gke-labs/hibernaut/pkg/gang"
	"github.com/gke-labs/hibernaut/pkg/workload"
)

func (c *Controller) handleMutatePods(w http.ResponseWriter, r *http.Request) {
	defer func(start time.Time) {
		observeWebhookMutateDuration(time.Since(start))
	}(time.Now())
	r.Body = http.MaxBytesReader(w, r.Body, 4<<20)
	body, err := io.ReadAll(r.Body)
	if err != nil {
		http.Error(w, err.Error(), http.StatusBadRequest)
		return
	}
	var review admissionv1.AdmissionReview
	if err := json.Unmarshal(body, &review); err != nil || review.Request == nil {
		http.Error(w, "invalid admission review", http.StatusBadRequest)
		return
	}

	resp := c.mutatePod(r.Context(), review.Request)
	resp.UID = review.Request.UID
	outReview := admissionv1.AdmissionReview{
		TypeMeta: metav1.TypeMeta{
			APIVersion: "admission.k8s.io/v1",
			Kind:       "AdmissionReview",
		},
		Response: resp,
	}
	w.Header().Set("Content-Type", "application/json")
	_ = json.NewEncoder(w).Encode(outReview)
}

func containerStatusTerminated(cs corev1.ContainerStatus) bool {
	return cs.State.Terminated != nil && cs.State.Running == nil && cs.State.Waiting == nil
}

// podAllContainersTerminated reports whether every init and regular container on p has
// reached a clean Terminated state (or the Pod itself is in terminal Succeeded/Failed phase).
// Pods with empty ContainerStatuses (unstarted) or any Running/Waiting container return false.
func podAllContainersTerminated(p *corev1.Pod) bool {
	if p == nil {
		return false
	}
	if p.Status.Phase == corev1.PodSucceeded || p.Status.Phase == corev1.PodFailed {
		return true
	}
	if len(p.Status.ContainerStatuses) == 0 {
		return false
	}
	regTerminated := make(map[string]bool, len(p.Status.ContainerStatuses))
	for _, cs := range p.Status.ContainerStatuses {
		if !containerStatusTerminated(cs) {
			return false
		}
		regTerminated[cs.Name] = true
	}
	for _, specC := range p.Spec.Containers {
		if !regTerminated[specC.Name] {
			return false
		}
	}
	initTerminated := make(map[string]bool, len(p.Status.InitContainerStatuses))
	for _, cs := range p.Status.InitContainerStatuses {
		if !containerStatusTerminated(cs) {
			return false
		}
		initTerminated[cs.Name] = true
	}
	for _, specIC := range p.Spec.InitContainers {
		if !initTerminated[specIC.Name] {
			return false
		}
	}
	return true
}

func podIsTerminatingOrActiveForMigration(p *corev1.Pod, smName string) bool {
	if p == nil || !podMatchesMigration(p, smName) {
		return false
	}
	if p.DeletionTimestamp != nil {
		// Treat deleting Pods whose containers have all terminated (or whose phase is
		// already Succeeded/Failed) as non-blocking even while external finalizers such
		// as Kueue WaitingForReplacementPods remain attached.
		if p.Status.Phase == corev1.PodSucceeded || p.Status.Phase == corev1.PodFailed || podAllContainersTerminated(p) {
			return false
		}
		return true
	}
	if p.Status.Phase == corev1.PodRunning && p.Annotations[workload.AnnotationDisownedOnPreemption] != "true" {
		return true
	}
	return false
}

func isActiveNonTerminalBoundPodForCollision(p *corev1.Pod, smName string) bool {
	if p == nil || !podMatchesMigration(p, smName) {
		return false
	}
	if p.DeletionTimestamp != nil {
		return false
	}
	if p.Status.Phase == corev1.PodSucceeded || p.Status.Phase == corev1.PodFailed {
		return false
	}
	if p.Annotations != nil && p.Annotations[workload.AnnotationBypassed] == "true" {
		return false
	}
	if isPodDisowned(p) {
		return false
	}
	return true
}

const (
	deferredKillSnapshottingGrace = 30 * time.Second
	deferredKillMigratingWindow   = 60 * time.Second
)

// isDeferredKillCollisionExempt reports whether an active Running source Pod should be
// exempted from Layer 1 WorkloadKeyCollision bypass because the companion Hibernaut CR
// proves it is in a bounded deferred-kill handoff window (active Snapshotting within
// captureDeadline + 30s, or Migrating within 60s of both lastTransitionTime and
// lastSnapshotCreatedAt) for that exact Pod UID. Suspended, Migrating (ColdRestart),
// rollback-rearmed Migrating (stale lastSnapshotCreatedAt), and missing/unparseable
// timestamps are never exempted and fall back to safe bypass.
func isDeferredKillCollisionExempt(existing *corev1.Pod, sm *unstructured.Unstructured, now time.Time) bool {
	if existing == nil || sm == nil || sm.GetDeletionTimestamp() != nil {
		return false
	}
	existingUID := strings.TrimSpace(string(existing.UID))
	if existingUID == "" {
		return false
	}
	activePodUID, _, _ := unstructured.NestedString(sm.Object, "status", "activePodUID")
	if strings.TrimSpace(activePodUID) != existingUID {
		return false
	}
	phase, _, _ := unstructured.NestedString(sm.Object, "status", "phase")
	phase = strings.TrimSpace(phase)
	switch phase {
	case "Snapshotting":
		dlRaw, _, _ := unstructured.NestedString(sm.Object, "status", "captureDeadline")
		dl, err := time.Parse(time.RFC3339, strings.TrimSpace(dlRaw))
		if err != nil {
			return false
		}
		return !now.After(dl.Add(deferredKillSnapshottingGrace))
	case "Migrating":
		lttRaw, _, _ := unstructured.NestedString(sm.Object, "status", "lastTransitionTime")
		ltt, err := time.Parse(time.RFC3339, strings.TrimSpace(lttRaw))
		if err != nil {
			return false
		}
		createdRaw, _, _ := unstructured.NestedString(sm.Object, "status", "lastSnapshotCreatedAt")
		createdAt, err := time.Parse(time.RFC3339, strings.TrimSpace(createdRaw))
		if err != nil {
			return false
		}
		lttElapsed := now.Sub(ltt)
		createdElapsed := now.Sub(createdAt)
		return lttElapsed <= deferredKillMigratingWindow && ltt.Sub(now) <= 30*time.Second &&
			createdElapsed <= deferredKillMigratingWindow && createdAt.Sub(now) <= 30*time.Second
	default:
		return false
	}
}

// detectWorkloadKeyCollisionAtAdmission implements Layer 1 of WorkloadKeyCollision protection:
// it queries the synced leader or standby podByMigrationIndex (never issuing a live namespace-wide
// Pods.List from admission) for any active non-terminal Pod bound to the same migrationName
// without a distinct replica-index, and confirms any candidate with a single live Pods.Get to
// eliminate informer watch-lag false positives on legitimate replacement Pods.
func (c *Controller) detectWorkloadKeyCollisionAtAdmission(ctx context.Context, ns, smName string, incoming *corev1.Pod) (bool, string, string) {
	return c.detectWorkloadKeyCollisionAtAdmissionWithSM(ctx, ns, smName, incoming, nil)
}

type exemptedCollisionPod struct {
	name string
	uid  types.UID
}

func formatWorkloadKeyCollisionMessage(ns string, incoming *corev1.Pod, collidingPodName, smName string) string {
	return fmt.Sprintf(
		"Pod %s/%s collides with active non-terminal Pod %s/%s already bound to Hibernaut migration %s without a distinct replica-index; bypassing newcomer to prevent cross-Pod snapshot corruption (set distinct %s or %s per Pod)",
		ns, cmp.Or(incoming.Name, incoming.GenerateName, "<unnamed>"), ns, collidingPodName, smName, workload.AnnotationWorkloadKey, workload.AnnotationReplicaIndex,
	)
}

func (c *Controller) detectWorkloadKeyCollisionAtAdmissionWithSM(ctx context.Context, ns, smName string, incoming *corev1.Pod, preExistingSM *unstructured.Unstructured) (bool, string, string) {
	colliding, podName, reason, _ := c.detectWorkloadKeyCollisionAtAdmissionDetailed(ctx, ns, smName, incoming, preExistingSM)
	return colliding, podName, reason
}

func (c *Controller) detectWorkloadKeyCollisionAtAdmissionDetailed(ctx context.Context, ns, smName string, incoming *corev1.Pod, preExistingSM *unstructured.Unstructured) (bool, string, string, []exemptedCollisionPod) {
	smName = strings.TrimSpace(smName)
	if c == nil || incoming == nil || ns == "" || smName == "" {
		return false, "", "", nil
	}
	pods, synced := c.listPodsForMigrationFromCacheOnly(ns, smName)
	if !synced || len(pods) == 0 {
		return false, "", "", nil
	}
	incomingReplica := workload.ExtractReplicaIndex(incoming.Labels, incoming.Annotations)
	kubeClient := c.webhookKubeClient()
	var exempted []exemptedCollisionPod
	for _, existing := range pods {
		if existing == nil || existing.Namespace != ns {
			continue
		}
		if incoming.UID != "" && existing.UID == incoming.UID {
			continue
		}
		if incoming.Name != "" && existing.Name == incoming.Name && (incoming.UID == "" || existing.UID == "" || existing.UID == incoming.UID) {
			continue
		}
		if !isActiveNonTerminalBoundPodForCollision(existing, smName) {
			continue
		}
		existingReplica := workload.ExtractReplicaIndex(existing.Labels, existing.Annotations)
		if existingReplica != "" && incomingReplica != "" && existingReplica != incomingReplica {
			continue
		}
		confirmed := existing
		if kubeClient != nil && existing.Name != "" {
			livePod, gErr := kubeClient.CoreV1().Pods(ns).Get(ctx, existing.Name, metav1.GetOptions{})
			if gErr != nil {
				if apierrors.IsNotFound(gErr) {
					continue
				}
				c.log.V(1).Info("Skipping admission WorkloadKeyCollision live confirmation on transient Pod Get error",
					"namespace", ns, "hibernaut", smName, "candidatePod", existing.Name, "error", gErr.Error())
				continue
			}
			if livePod == nil {
				continue
			}
			if existing.UID != "" && livePod.UID != "" && livePod.UID != existing.UID {
				continue
			}
			if !isActiveNonTerminalBoundPodForCollision(livePod, smName) {
				continue
			}
			liveReplica := workload.ExtractReplicaIndex(livePod.Labels, livePod.Annotations)
			if liveReplica != "" && incomingReplica != "" && liveReplica != incomingReplica {
				continue
			}
			confirmed = livePod
		}
		if isDeferredKillCollisionExempt(confirmed, preExistingSM, c.now()) {
			exempted = append(exempted, exemptedCollisionPod{name: confirmed.Name, uid: confirmed.UID})
			continue
		}
		return true, confirmed.Name, formatWorkloadKeyCollisionMessage(ns, incoming, confirmed.Name, smName), nil
	}
	return false, "", "", exempted
}

// recheckDeferredKillCollisionExemptions re-validates every source Pod exempted at admission
// start against live Hibernaut and Pod state right before returning the mutation patch so a
// capture watchdog closing mid-admission fails closed unless the source Pod already exited.
// Transient non-NotFound lookup errors are returned so callers can respond with a retryable 500.
func (c *Controller) recheckDeferredKillCollisionExemptions(ctx context.Context, ns, smName string, incoming *corev1.Pod, exempted []exemptedCollisionPod) (bool, string, string, error) {
	if c == nil || incoming == nil || len(exempted) == 0 || ns == "" || smName == "" {
		return false, "", "", nil
	}
	whDyn := c.webhookDynamicClient()
	kubeClient := c.webhookKubeClient()
	var (
		liveSM *unstructured.Unstructured
		smErr  error
	)
	if whDyn != nil {
		liveSM, smErr = whDyn.Resource(hibernautGVR).Namespace(ns).Get(ctx, smName, metav1.GetOptions{})
	}
	incomingReplica := workload.ExtractReplicaIndex(incoming.Labels, incoming.Annotations)
	now := c.now()
	for _, ex := range exempted {
		if ex.name == "" {
			continue
		}
		var livePod *corev1.Pod
		if kubeClient != nil {
			p, pErr := kubeClient.CoreV1().Pods(ns).Get(ctx, ex.name, metav1.GetOptions{})
			if pErr != nil {
				if apierrors.IsNotFound(pErr) {
					continue
				}
				return false, "", "", pErr
			}
			if p == nil || (ex.uid != "" && p.UID != "" && p.UID != ex.uid) || !isActiveNonTerminalBoundPodForCollision(p, smName) {
				continue
			}
			liveReplica := workload.ExtractReplicaIndex(p.Labels, p.Annotations)
			if liveReplica != "" && incomingReplica != "" && liveReplica != incomingReplica {
				continue
			}
			livePod = p
		} else {
			livePod = &corev1.Pod{ObjectMeta: metav1.ObjectMeta{Name: ex.name, Namespace: ns, UID: ex.uid}}
		}
		if smErr != nil && !apierrors.IsNotFound(smErr) {
			return false, "", "", smErr
		}
		if smErr == nil && isDeferredKillCollisionExempt(livePod, liveSM, now) {
			continue
		}
		return true, ex.name, formatWorkloadKeyCollisionMessage(ns, incoming, ex.name, smName), nil
	}
	return false, "", "", nil
}

// detectRayPod detects KubeRay Pods directly (ray.io/node-type label or RayCluster/RayJob owner)
// as well as K8sJobMode submitter batch/v1 Jobs whose OwnerReference points to a RayJob.
func (c *Controller) detectRayPod(ctx context.Context, pod *corev1.Pod, ns string) (bool, string, events.ObjectRef) {
	if pod == nil {
		return false, "", events.ObjectRef{}
	}
	const rayGuidance = "KubeRay RayCluster/RayJob workloads are not supported; run single-node Ray inside a standalone batch/v1 Job instead (bypassing Hibernaut mutation)"
	if isRay, detail := workload.IsRayPod(pod); isRay {
		ownerRef := resolvePodPrimaryOwnerObjectRef(pod, ns)
		return true, fmt.Sprintf("Pod belongs to KubeRay (%s); %s", detail, rayGuidance), ownerRef
	}
	jobName := workload.ParentBatchJobName(pod)
	if jobName == "" || c == nil {
		return false, "", events.ObjectRef{}
	}
	var wantJobUID types.UID
	if ref, ok := workload.FindControllerOwnerRef(pod, workload.KindJob); ok && ref.Name == jobName {
		wantJobUID = ref.UID
	}
	var jobObj *batchv1.Job
	if cached := c.getCachedJobReadOnly(ns, jobName); cached != nil && (wantJobUID == "" || cached.UID == wantJobUID) {
		jobObj = cached
	}
	if jobObj == nil {
		if kubeClient := c.webhookKubeClient(); kubeClient != nil {
			if fetched, err := kubeClient.BatchV1().Jobs(ns).Get(ctx, jobName, metav1.GetOptions{}); err == nil && fetched != nil {
				if wantJobUID == "" || fetched.UID == wantJobUID {
					jobObj = fetched
				}
			}
		}
	}
	if jobObj == nil {
		return false, "", events.ObjectRef{}
	}
	if isRayJob, detail := workload.HasRayOwnerOrLabel(jobObj.OwnerReferences, jobObj.Labels); isRayJob {
		jobRef := events.ObjectRef{
			APIVersion: "batch/v1",
			Kind:       workload.KindJob,
			Namespace:  ns,
			Name:       jobObj.Name,
			UID:        jobObj.UID,
		}
		return true, fmt.Sprintf("batch/v1 Job %s/%s is a KubeRay submitter (%s); %s", ns, jobObj.Name, detail, rayGuidance), jobRef
	}
	return false, "", events.ObjectRef{}
}

// resolveActiveHostFaultAvoidNodes returns deduplicated node names from status.hostFaultRestoreNodes
// whose bounded TTL has not yet expired and must be hard-avoided in RequiredDuringSchedulingIgnoredDuringExecution.
func (c *Controller) resolveActiveHostFaultAvoidNodes(
	rawHostFaultNodes []interface{},
	now time.Time,
) []string {
	return dedupTrimmedStrings(workload.ActiveHostFaultRestoreNodeNames(rawHostFaultNodes, now)...)
}

func (c *Controller) hasTerminatingPodForMigration(ctx context.Context, ns, smName string) bool {
	smName = strings.TrimSpace(smName)
	if c == nil || smName == "" {
		return false
	}
	if pods, cacheSynced, err := c.listPodsForMigrationFromCacheOnlyWithErr(ns, smName); cacheSynced {
		if err != nil {
			c.log.Error(err, "Pod index lookup failed in hasTerminatingPodForMigration; failing closed", "namespace", ns, "hibernaut", smName)
			return true
		}
		for _, p := range pods {
			if podIsTerminatingOrActiveForMigration(p, smName) {
				return true
			}
		}
		return false
	}
	if c.clientset == nil {
		return false
	}
	return c.hasTerminatingPodForMigrationLive(ctx, ns, smName)
}

func (c *Controller) hasTerminatingPodForMigrationLive(ctx context.Context, ns, smName string) bool {
	smName = strings.TrimSpace(smName)
	if c == nil || c.clientset == nil || smName == "" {
		return false
	}
	// 17.6 / Filter with hibernaut.gke.io/migration=<smName> (stamped by mutatePod
	// and preserved by StripControllerTracking across disown) so shared namespaces do not issue
	// unfiltered whole-namespace Pod lists, while still failing closed on any Pod List error.
	list, err := c.clientset.CoreV1().Pods(ns).List(ctx, metav1.ListOptions{
		LabelSelector: workload.LabelMigration + "=" + smName,
	})
	if err != nil {
		c.log.Error(err, "Pod list failed in hasTerminatingPodForMigration; failing closed", "namespace", ns, "hibernaut", smName)
		return true
	}
	for i := range list.Items {
		if podIsTerminatingOrActiveForMigration(&list.Items[i], smName) {
			return true
		}
	}
	return false
}

func findControllerOwnerRefInSlice(refs []metav1.OwnerReference, kind string) (metav1.OwnerReference, bool) {
	for _, ref := range refs {
		if ref.Kind == kind &&
			ref.Controller != nil && *ref.Controller &&
			ref.BlockOwnerDeletion != nil && *ref.BlockOwnerDeletion &&
			strings.TrimSpace(ref.Name) != "" && ref.UID != "" {
			return ref, true
		}
	}
	return metav1.OwnerReference{}, false
}

func effectivePodServiceAccountName(sa string) string {
	sa = strings.TrimSpace(sa)
	if sa == "" {
		return "default"
	}
	return sa
}

func extractJobSetReplicaPodSpec(liveJS *unstructured.Unstructured, pod *corev1.Pod) (*corev1.PodSpec, bool) {
	if liveJS == nil {
		return nil, false
	}
	repJobs, found, _ := unstructured.NestedSlice(liveJS.Object, "spec", "replicatedJobs")
	if !found || len(repJobs) == 0 {
		return nil, false
	}
	wantRep := ""
	if pod != nil && pod.Labels != nil {
		wantRep = strings.TrimSpace(pod.Labels[workload.LabelReplicatedJobName])
	}
	for _, rawRJ := range repJobs {
		rj, ok := rawRJ.(map[string]interface{})
		if !ok {
			continue
		}
		rjName, _ := rj["name"].(string)
		if wantRep != "" && strings.TrimSpace(rjName) != wantRep {
			continue
		}
		if spec, ok := podSpecFromUnstructured(rj, "template", "spec", "template", "spec"); ok {
			return &spec, true
		}
	}
	return nil, false
}

func extractPyTorchJobReplicaPodSpec(livePTJ *unstructured.Unstructured, pod *corev1.Pod) (*corev1.PodSpec, bool) {
	if livePTJ == nil {
		return nil, false
	}
	repSpecs, found, _ := unstructured.NestedMap(livePTJ.Object, "spec", "pytorchReplicaSpecs")
	if !found || len(repSpecs) == 0 {
		return nil, false
	}
	wantType := "master"
	if pod != nil && pod.Labels != nil {
		if rt := strings.TrimSpace(pod.Labels[workload.LabelPyTorchReplicaType]); rt != "" {
			wantType = rt
		}
	}
	for rType, rawSpec := range repSpecs {
		if !strings.EqualFold(strings.TrimSpace(rType), wantType) {
			continue
		}
		specMap, ok := rawSpec.(map[string]interface{})
		if !ok {
			continue
		}
		if spec, ok := podSpecFromUnstructured(specMap, "template", "spec"); ok {
			return &spec, true
		}
	}
	return nil, false
}

func verifyPodMatchesTemplateAndCR(target workload.Target, pod *corev1.Pod, ownerSpec *corev1.PodSpec, existingSM *unstructured.Unstructured, checkExistingSMFP bool) string {
	if pod == nil {
		return ""
	}
	if ownerSpec != nil && (len(ownerSpec.Containers) > 0 || strings.TrimSpace(ownerSpec.ServiceAccountName) != "") {
		podSA := effectivePodServiceAccountName(pod.Spec.ServiceAccountName)
		ownerSA := effectivePodServiceAccountName(ownerSpec.ServiceAccountName)
		if podSA != ownerSA {
			return fmt.Sprintf("Pod serviceAccountName %q does not match %s %s/%s template serviceAccountName %q",
				podSA, target.WorkloadKind, target.Namespace, target.WorkloadName, ownerSA)
		}
		if len(ownerSpec.Containers) > 0 {
			podFP := workload.ComputePodSpecFingerprint(target.WorkloadKind, &pod.Spec)
			ownerFP := workload.ComputePodSpecFingerprint(target.WorkloadKind, ownerSpec)
			if podFP != ownerFP {
				return fmt.Sprintf("Pod container specification fingerprint does not match live %s %s/%s PodTemplateSpec",
					target.WorkloadKind, target.Namespace, target.WorkloadName)
			}
		}
	}
	if checkExistingSMFP && existingSM != nil && len(pod.Spec.Containers) > 0 {
		crFP, _, _ := unstructured.NestedString(existingSM.Object, "spec", "specFingerprint")
		crFP = strings.TrimSpace(crFP)
		if crFP != "" {
			podFP := workload.ComputePodSpecFingerprint(target.WorkloadKind, &pod.Spec)
			if podFP != crFP {
				return fmt.Sprintf("Pod specification fingerprint does not match existing Hibernaut %s/%s spec.specFingerprint",
					target.Namespace, existingSM.GetName())
			}
		}
	}
	return ""
}

func controllerLWSOwnerRef(sm *unstructured.Unstructured) (metav1.OwnerReference, bool) {
	if sm == nil {
		return metav1.OwnerReference{}, false
	}
	for _, ref := range sm.GetOwnerReferences() {
		if ref.Kind == workload.KindLWS &&
			ref.Controller != nil && *ref.Controller &&
			strings.HasPrefix(ref.APIVersion, "leaderworkerset.x-k8s.io/") &&
			strings.TrimSpace(ref.Name) != "" && ref.UID != "" {
			return ref, true
		}
	}
	return metav1.OwnerReference{}, false
}

func (c *Controller) resolveLiveLWSForStatefulSetName(ctx context.Context, ns, stsName string, wantSTSUID types.UID, wantLWSName string) (*unstructured.Unstructured, bool, error) {
	sts, err := (controllerGangReader{c: c}).GetStatefulSet(ctx, ns, stsName, wantSTSUID)
	if err != nil {
		if apierrors.IsNotFound(err) {
			return nil, false, nil
		}
		return nil, false, err
	}
	if sts == nil || (wantSTSUID != "" && sts.UID != "" && sts.UID != wantSTSUID) {
		return nil, false, nil
	}
	lws, isWorker, _, err := gang.ResolveLWSForStatefulSet(ctx, controllerGangReader{c: c}, sts, wantLWSName)
	if err != nil {
		if apierrors.IsNotFound(err) || meta.IsNoMatchError(err) {
			return nil, false, nil
		}
		return nil, false, err
	}
	return lws, isWorker, nil
}

func (c *Controller) evaluateLWSWorkerOwnerMatch(ctx context.Context, sm *unstructured.Unstructured, target workload.Target, liveUID types.UID, lwsRef metav1.OwnerReference) (bool, bool, string, error) {
	lws, isWorker, rErr := c.resolveLiveLWSForStatefulSetName(ctx, target.Namespace, target.WorkloadName, liveUID, lwsRef.Name)
	if rErr != nil {
		return false, false, "", rErr
	}
	if lws != nil && isWorker {
		if lwsRef.UID != "" && lws.GetUID() != "" && lws.GetUID() != lwsRef.UID {
			return false, true, "", nil
		}
		return true, false, "", nil
	}
	prevLWS, gErr := (controllerGangReader{c: c}).GetLWS(ctx, target.Namespace, lwsRef.Name, lwsRef.UID)
	if gErr != nil && !apierrors.IsNotFound(gErr) && !meta.IsNoMatchError(gErr) {
		return false, false, "", gErr
	}
	if prevLWS != nil && prevLWS.GetDeletionTimestamp() == nil && (lwsRef.UID == "" || prevLWS.GetUID() == lwsRef.UID) {
		return false, false, fmt.Sprintf("Hibernaut %s/%s is already bound to active %s %q", target.Namespace, sm.GetName(), workload.KindLWS, lwsRef.Name), nil
	}
	return false, true, "", nil
}

func existingSMBelongsToLiveOwner(existingSM *unstructured.Unstructured, kind, name string, liveUID types.UID) bool {
	if existingSM == nil {
		return false
	}
	specKind, _, _ := unstructured.NestedString(existingSM.Object, "spec", "workloadKind")
	if specKind != "" && specKind != kind {
		return false
	}
	for _, ref := range existingSM.GetOwnerReferences() {
		if ref.Kind == kind && ref.Name == name && ref.UID != "" {
			return liveUID == "" || ref.UID == liveUID
		}
	}
	return true
}

func (c *Controller) lookupLiveDirectOwnerWithSpec(ctx context.Context, target workload.Target, pod *corev1.Pod) (ownerUID types.UID, ownerSpec *corev1.PodSpec, found bool, checked bool, notFound bool, jobSetOwner string, err error) {
	kubeClient := c.webhookKubeClient()
	dynClient := c.webhookDynamicClient()
	var wantUID types.UID
	if pod != nil {
		if ref, ok := workload.FindControllerOwnerRef(pod, target.WorkloadKind); ok && ref.Name == target.WorkloadName {
			wantUID = ref.UID
		}
	}
	switch target.WorkloadKind {
	case workload.KindPyTorchJob:
		if pod != nil {
			if cachedPTJ := c.getCachedPyTorchJobReadOnly(target.Namespace, target.WorkloadName); cachedPTJ != nil && (wantUID == "" || cachedPTJ.GetUID() == wantUID) {
				spec, _ := extractPyTorchJobReplicaPodSpec(cachedPTJ, pod)
				if verifyPodMatchesTemplateAndCR(target, pod, spec, nil, false) == "" {
					return cachedPTJ.GetUID(), spec, true, true, false, "", nil
				}
			}
		}
		if dynClient == nil {
			return "", nil, false, false, false, "", nil
		}
		ptj, gErr := dynClient.Resource(pyTorchJobGVR).Namespace(target.Namespace).Get(ctx, target.WorkloadName, metav1.GetOptions{})
		if gErr != nil {
			if apierrors.IsNotFound(gErr) {
				return "", nil, false, true, true, "", nil
			}
			if meta.IsNoMatchError(gErr) {
				return "", nil, false, true, false, "", nil
			}
			return "", nil, false, true, false, "", gErr
		}
		spec, _ := extractPyTorchJobReplicaPodSpec(ptj, pod)
		return ptj.GetUID(), spec, true, true, false, "", nil
	case workload.KindJob:
		if pod != nil {
			if cachedJob := c.getCachedJobReadOnly(target.Namespace, target.WorkloadName); cachedJob != nil && (wantUID == "" || cachedJob.UID == wantUID) {
				var jsOwner string
				if jsRef, ok := findControllerOwnerRefInSlice(cachedJob.OwnerReferences, workload.KindJobSet); ok {
					jsOwner = jsRef.Name
				}
				spec := cachedJob.Spec.Template.Spec
				if jsOwner == "" && len(spec.Containers) > 0 && verifyPodMatchesTemplateAndCR(target, pod, &spec, nil, false) == "" {
					return cachedJob.UID, &spec, true, true, false, "", nil
				}
			}
		}
		if kubeClient == nil {
			return "", nil, false, false, false, "", nil
		}
		job, gErr := kubeClient.BatchV1().Jobs(target.Namespace).Get(ctx, target.WorkloadName, metav1.GetOptions{})
		if gErr != nil {
			if apierrors.IsNotFound(gErr) {
				return "", nil, false, true, true, "", nil
			}
			return "", nil, false, true, false, "", gErr
		}
		if jsRef, ok := findControllerOwnerRefInSlice(job.OwnerReferences, workload.KindJobSet); ok {
			jobSetOwner = jsRef.Name
		}
		spec := job.Spec.Template.Spec
		return job.UID, &spec, true, true, false, jobSetOwner, nil
	case workload.KindStatefulSet:
		if pod != nil {
			if cachedSTS := c.getCachedStatefulSetReadOnly(target.Namespace, target.WorkloadName); cachedSTS != nil && (wantUID == "" || cachedSTS.UID == wantUID) {
				spec := cachedSTS.Spec.Template.Spec
				if len(spec.Containers) > 0 && verifyPodMatchesTemplateAndCR(target, pod, &spec, nil, false) == "" {
					return cachedSTS.UID, &spec, true, true, false, "", nil
				}
			}
		}
		if kubeClient == nil {
			return "", nil, false, false, false, "", nil
		}
		sts, gErr := kubeClient.AppsV1().StatefulSets(target.Namespace).Get(ctx, target.WorkloadName, metav1.GetOptions{})
		if gErr != nil {
			if apierrors.IsNotFound(gErr) {
				return "", nil, false, true, true, "", nil
			}
			return "", nil, false, true, false, "", gErr
		}
		spec := sts.Spec.Template.Spec
		return sts.UID, &spec, true, true, false, "", nil
	case workload.KindDeployment:
		if cachedDep := c.getCachedDeploymentReadOnly(target.Namespace, target.WorkloadName); cachedDep != nil && (wantUID == "" || cachedDep.UID == wantUID) {
			spec := cachedDep.Spec.Template.Spec
			return cachedDep.UID, &spec, true, true, false, "", nil
		}
		if kubeClient == nil {
			return "", nil, false, false, false, "", nil
		}
		dep, gErr := kubeClient.AppsV1().Deployments(target.Namespace).Get(ctx, target.WorkloadName, metav1.GetOptions{})
		if gErr != nil {
			if apierrors.IsNotFound(gErr) {
				return "", nil, false, true, true, "", nil
			}
			return "", nil, false, true, false, "", gErr
		}
		spec := dep.Spec.Template.Spec
		return dep.UID, &spec, true, true, false, "", nil
	}
	return "", nil, false, false, false, "", nil
}

func (c *Controller) lookupLiveDirectOwner(ctx context.Context, target workload.Target, ownerAPIVersion string) (ownerUID types.UID, found bool, checked bool, jobSetOwner string, err error) {
	uid, _, f, ch, _, js, e := c.lookupLiveDirectOwnerWithSpec(ctx, target, nil)
	return uid, f, ch, js, e
}

func (c *Controller) verifyIncomingPodOwnerChain(ctx context.Context, target workload.Target, pod *corev1.Pod, existingSM *unstructured.Unstructured) (liveOwnerUID types.UID, spoofReason string, err error) {
	return c.verifyIncomingPodOwnerChainWithDeploy(ctx, target, pod, existingSM, nil)
}

func (c *Controller) verifyIncomingPodOwnerChainWithDeploy(ctx context.Context, target workload.Target, pod *corev1.Pod, existingSM *unstructured.Unstructured, preloadedDeploy *appsv1.Deployment) (liveOwnerUID types.UID, spoofReason string, err error) {
	uid, reason, _, vErr := c.verifyIncomingPodOwnerChainCore(ctx, target, pod, existingSM, preloadedDeploy)
	return uid, reason, vErr
}

func (c *Controller) verifyIncomingPodOwnerChainCore(ctx context.Context, target workload.Target, pod *corev1.Pod, existingSM *unstructured.Unstructured, preloadedDeploy *appsv1.Deployment) (liveOwnerUID types.UID, spoofReason string, ownerNotFound bool, err error) {
	if c == nil || pod == nil {
		return "", "", false, nil
	}
	kubeClient := c.webhookKubeClient()
	dynClient := c.webhookDynamicClient()

	switch target.WorkloadKind {
	case workload.KindJobSet:
		podJobRef, ok := workload.FindControllerOwnerRef(pod, workload.KindJob)
		if !ok {
			return "", fmt.Sprintf("JobSet Pod is missing controller OwnerReference to child Job %q", target.JobName), false, nil
		}
		var liveJob *batchv1.Job
		jobNotFound := false
		if cachedJob := c.getCachedJobReadOnly(target.Namespace, podJobRef.Name); cachedJob != nil && (podJobRef.UID == "" || cachedJob.UID == podJobRef.UID) {
			liveJob = cachedJob
		}
		if liveJob == nil && kubeClient != nil {
			if j, jErr := kubeClient.BatchV1().Jobs(target.Namespace).Get(ctx, podJobRef.Name, metav1.GetOptions{}); jErr == nil {
				liveJob = j
			} else if apierrors.IsNotFound(jErr) {
				jobNotFound = true
			} else {
				return "", "", false, jErr
			}
		}
		var liveJS *unstructured.Unstructured
		jsNotFound := false
		var wantJSUID types.UID
		if liveJob != nil {
			if jsRef, hasJS := findControllerOwnerRefInSlice(liveJob.OwnerReferences, workload.KindJobSet); hasJS && jsRef.Name == target.WorkloadName {
				wantJSUID = jsRef.UID
			}
		}
		if cachedJS := c.getCachedJobSetReadOnly(target.Namespace, target.WorkloadName); cachedJS != nil && (wantJSUID == "" || cachedJS.GetUID() == wantJSUID) {
			liveJS = cachedJS
		}
		if liveJS == nil && dynClient != nil {
			if js, jsErr := dynClient.Resource(jobSetGVR).Namespace(target.Namespace).Get(ctx, target.WorkloadName, metav1.GetOptions{}); jsErr == nil {
				liveJS = js
			} else if apierrors.IsNotFound(jsErr) {
				jsNotFound = true
			} else if !meta.IsNoMatchError(jsErr) {
				return "", "", false, jsErr
			}
		}
		if liveJob != nil {
			if liveJob.UID != "" && liveJob.UID != podJobRef.UID {
				return "", fmt.Sprintf("Pod controller Job %s/%s UID %q does not match live Job UID %q", target.Namespace, podJobRef.Name, podJobRef.UID, liveJob.UID), false, nil
			}
			jsRef, hasJS := findControllerOwnerRefInSlice(liveJob.OwnerReferences, workload.KindJobSet)
			if !hasJS || jsRef.Name != target.WorkloadName {
				return "", fmt.Sprintf("child Job %s/%s does not have controller OwnerReference to JobSet %q", target.Namespace, podJobRef.Name, target.WorkloadName), false, nil
			}
			if dynClient != nil && liveJS == nil {
				return "", fmt.Sprintf("JobSet %s/%s not found for child Job %q", target.Namespace, target.WorkloadName, podJobRef.Name), jsNotFound, nil
			}
			if liveJS != nil && liveJS.GetUID() != "" && liveJS.GetUID() != jsRef.UID {
				return "", fmt.Sprintf("child Job %s/%s OwnerReference UID %q does not match live JobSet %s UID %q", target.Namespace, podJobRef.Name, jsRef.UID, target.WorkloadName, liveJS.GetUID()), false, nil
			}
			resolvedUID := jsRef.UID
			if liveJS != nil {
				resolvedUID = cmp.Or(liveJS.GetUID(), jsRef.UID)
			}
			var ownerSpec *corev1.PodSpec
			if len(liveJob.Spec.Template.Spec.Containers) > 0 || strings.TrimSpace(liveJob.Spec.Template.Spec.ServiceAccountName) != "" {
				s := liveJob.Spec.Template.Spec
				ownerSpec = &s
			} else if jsSpec, ok := extractJobSetReplicaPodSpec(liveJS, pod); ok {
				ownerSpec = jsSpec
			} else {
				s := liveJob.Spec.Template.Spec
				ownerSpec = &s
			}
			sameExisting := existingSMBelongsToLiveOwner(existingSM, workload.KindJobSet, target.WorkloadName, resolvedUID)
			if mismatch := verifyPodMatchesTemplateAndCR(target, pod, ownerSpec, existingSM, sameExisting); mismatch != "" {
				return "", mismatch, false, nil
			}
			return resolvedUID, "", false, nil
		}
		if kubeClient != nil || liveJS != nil {
			return "", fmt.Sprintf("JobSet child Job %s/%s not found for JobSet %q", target.Namespace, podJobRef.Name, target.WorkloadName), jobNotFound && (dynClient == nil || jsNotFound), nil
		}
		if existingSM != nil {
			specKind, _, _ := unstructured.NestedString(existingSM.Object, "spec", "workloadKind")
			specName, _, _ := unstructured.NestedString(existingSM.Object, "spec", "workloadName")
			if (specKind != "" && specKind != workload.KindJobSet) || (specName != "" && specName != target.WorkloadName) {
				return "", fmt.Sprintf("Pod collides with existing %s Hibernaut %s/%s", cmp.Or(specKind, "controller"), target.Namespace, existingSM.GetName()), false, nil
			}
			if len(existingSM.GetOwnerReferences()) > 0 {
				return "", fmt.Sprintf("JobSet child Job %s/%s not found for owned Hibernaut %s/%s", target.Namespace, podJobRef.Name, target.Namespace, existingSM.GetName()), false, nil
			}
			if mismatch := verifyPodMatchesTemplateAndCR(target, pod, nil, existingSM, true); mismatch != "" {
				return "", mismatch, false, nil
			}
		}
		return "", "", false, nil

	case workload.KindPyTorchJob, workload.KindJob, workload.KindStatefulSet:
		podRef, ok := workload.FindControllerOwnerRef(pod, target.WorkloadKind)
		if !ok || podRef.Name != target.WorkloadName {
			return "", fmt.Sprintf("Pod is missing matching controller OwnerReference to %s %q", target.WorkloadKind, target.WorkloadName), false, nil
		}
		liveUID, ownerSpec, foundLive, checkedLive, directNotFound, jsOwner, lErr := c.lookupLiveDirectOwnerWithSpec(ctx, target, pod)
		if lErr != nil {
			return "", "", false, lErr
		}
		if foundLive {
			if liveUID != "" && liveUID != podRef.UID {
				// Allow terminating LWS worker claim fallback when leader replacement creates a new worker StatefulSet UID.
				lwsWorkerReplaced := false
				if pod.DeletionTimestamp != nil && target.WorkloadKind == workload.KindStatefulSet {
					if lwsRef, hasLWSRef := controllerLWSOwnerRef(existingSM); hasLWSRef &&
						lwsRef.Name != target.WorkloadName &&
						strings.TrimSpace(pod.Labels[workload.LabelLWSName]) == lwsRef.Name {
						lwsWorkerReplaced = true
					}
				}
				return "", fmt.Sprintf("Pod controller %s %s/%s UID %q does not match live %s UID %q", target.WorkloadKind, target.Namespace, target.WorkloadName, podRef.UID, target.WorkloadKind, liveUID), lwsWorkerReplaced, nil
			}
			if target.WorkloadKind == workload.KindJob && jsOwner != "" {
				return "", fmt.Sprintf("Job %s/%s belongs to JobSet %q rather than standalone Job", target.Namespace, target.WorkloadName, jsOwner), false, nil
			}
			resolvedUID := cmp.Or(liveUID, podRef.UID)
			sameExisting := existingSMBelongsToLiveOwner(existingSM, target.WorkloadKind, target.WorkloadName, resolvedUID)
			if target.WorkloadKind == workload.KindStatefulSet {
				if lwsRef, hasLWSRef := controllerLWSOwnerRef(existingSM); hasLWSRef {
					lws, isWorker, rErr := c.resolveLiveLWSForStatefulSetName(ctx, target.Namespace, target.WorkloadName, resolvedUID, lwsRef.Name)
					if rErr != nil {
						return "", "", false, rErr
					}
					sameExisting = lws != nil && isWorker && (lwsRef.UID == "" || lws.GetUID() == lwsRef.UID)
				}
			}
			if mismatch := verifyPodMatchesTemplateAndCR(target, pod, ownerSpec, existingSM, sameExisting); mismatch != "" {
				return "", mismatch, false, nil
			}
			return resolvedUID, "", false, nil
		}
		if checkedLive {
			return "", fmt.Sprintf("%s %s/%s not found for Pod controller OwnerReference %q", target.WorkloadKind, target.Namespace, target.WorkloadName, podRef.UID), directNotFound, nil
		}
		if existingSM != nil {
			specKind, _, _ := unstructured.NestedString(existingSM.Object, "spec", "workloadKind")
			specName, _, _ := unstructured.NestedString(existingSM.Object, "spec", "workloadName")
			if (specKind != "" && specKind != target.WorkloadKind) || (specName != "" && specName != target.WorkloadName) {
				return "", fmt.Sprintf("Pod collides with existing %s Hibernaut %s/%s", cmp.Or(specKind, "controller"), target.Namespace, existingSM.GetName()), false, nil
			}
			for _, ref := range existingSM.GetOwnerReferences() {
				if ref.UID != "" && ref.UID != podRef.UID {
					return "", fmt.Sprintf("%s %s/%s not found while Hibernaut %q is bound to owner UID %q", target.WorkloadKind, target.Namespace, target.WorkloadName, existingSM.GetName(), ref.UID), false, nil
				}
			}
			if mismatch := verifyPodMatchesTemplateAndCR(target, pod, nil, existingSM, true); mismatch != "" {
				return "", mismatch, false, nil
			}
		}
		return podRef.UID, "", false, nil

	case workload.KindDeployment:
		podRSRef, ok := workload.FindControllerOwnerRef(pod, workload.KindReplicaSet)
		if !ok {
			return "", fmt.Sprintf("Deployment Pod is missing controller OwnerReference to ReplicaSet for Deployment %q", target.WorkloadName), false, nil
		}
		liveRS, rsErr := c.getReplicaSetReadOnly(ctx, kubeClient, target.Namespace, podRSRef.Name, string(podRSRef.UID))
		if rsErr != nil {
			return "", "", false, rsErr
		}
		if liveRS != nil {
			if liveRS.UID != "" && liveRS.UID != podRSRef.UID {
				return "", fmt.Sprintf("Pod controller ReplicaSet %s/%s UID %q does not match live ReplicaSet UID %q", target.Namespace, podRSRef.Name, podRSRef.UID, liveRS.UID), false, nil
			}
			if liveRS.Spec.Replicas != nil && *liveRS.Spec.Replicas > 1 {
				return "", fmt.Sprintf("ReplicaSet %s/%s has spec.replicas=%d (>1); Hibernaut Deployment hibernate only supports replicas <= 1", target.Namespace, podRSRef.Name, *liveRS.Spec.Replicas), false, nil
			}
			depRef, hasDep := findControllerOwnerRefInSlice(liveRS.OwnerReferences, workload.KindDeployment)
			if !hasDep || depRef.Name != target.WorkloadName {
				return "", fmt.Sprintf("ReplicaSet %s/%s does not have controller OwnerReference to Deployment %q", target.Namespace, podRSRef.Name, target.WorkloadName), false, nil
			}
			var liveDeploy *appsv1.Deployment
			if preloadedDeploy != nil && preloadedDeploy.Namespace == target.Namespace && preloadedDeploy.Name == target.WorkloadName && (depRef.UID == "" || preloadedDeploy.UID == depRef.UID) {
				liveDeploy = preloadedDeploy
			} else if kubeClient != nil {
				fetched, depErr := kubeClient.AppsV1().Deployments(target.Namespace).Get(ctx, target.WorkloadName, metav1.GetOptions{})
				if depErr != nil {
					if !apierrors.IsNotFound(depErr) {
						return "", "", false, depErr
					}
					fetched = nil
				}
				liveDeploy = fetched
			} else {
				liveDeploy = c.getCachedDeploymentReadOnly(target.Namespace, target.WorkloadName)
			}
			if kubeClient != nil && liveDeploy == nil {
				return "", fmt.Sprintf("Deployment %s/%s not found for ReplicaSet %q", target.Namespace, target.WorkloadName, podRSRef.Name), false, nil
			}
			if liveDeploy != nil {
				if liveDeploy.UID != "" && liveDeploy.UID != depRef.UID {
					return "", fmt.Sprintf("ReplicaSet %s/%s OwnerReference UID %q does not match live Deployment %s UID %q", target.Namespace, podRSRef.Name, depRef.UID, target.WorkloadName, liveDeploy.UID), false, nil
				}
				if eligible, reason := workload.IsEligibleHibernateDeployment(liveDeploy); !eligible {
					return "", reason, false, nil
				}
			}
			if existingSM != nil {
				specKind, _, _ := unstructured.NestedString(existingSM.Object, "spec", "workloadKind")
				specName, _, _ := unstructured.NestedString(existingSM.Object, "spec", "workloadName")
				if (specKind != "" && specKind != workload.KindDeployment) || (specName != "" && specName != target.WorkloadName) {
					return "", fmt.Sprintf("Pod collides with existing %s Hibernaut %s/%s", cmp.Or(specKind, "controller"), target.Namespace, existingSM.GetName()), false, nil
				}
			}
			resolvedUID := depRef.UID
			if liveDeploy != nil {
				resolvedUID = cmp.Or(liveDeploy.UID, depRef.UID)
			}
			var ownerSpec *corev1.PodSpec
			if len(liveRS.Spec.Template.Spec.Containers) > 0 || strings.TrimSpace(liveRS.Spec.Template.Spec.ServiceAccountName) != "" {
				s := liveRS.Spec.Template.Spec
				ownerSpec = &s
			} else if liveDeploy != nil && (len(liveDeploy.Spec.Template.Spec.Containers) > 0 || strings.TrimSpace(liveDeploy.Spec.Template.Spec.ServiceAccountName) != "") {
				s := liveDeploy.Spec.Template.Spec
				ownerSpec = &s
			} else if kubeClient != nil {
				if fetchedRS, fErr := kubeClient.AppsV1().ReplicaSets(target.Namespace).Get(ctx, podRSRef.Name, metav1.GetOptions{}); fErr == nil && fetchedRS != nil && (fetchedRS.UID == "" || fetchedRS.UID == podRSRef.UID) {
					s := fetchedRS.Spec.Template.Spec
					ownerSpec = &s
				}
			}
			// Pass checkExistingSMFP=false because spec.specFingerprint is write-once immutable
			// while Deployment rollouts legitimately change container images and templates;
			// rollout safety is enforced via status.templateHash against pod-template-hash.
			if mismatch := verifyPodMatchesTemplateAndCR(target, pod, ownerSpec, existingSM, false); mismatch != "" {
				return "", mismatch, false, nil
			}
			return resolvedUID, "", false, nil
		}
		if kubeClient != nil {
			return "", fmt.Sprintf("ReplicaSet %s/%s not found for Deployment %q", target.Namespace, podRSRef.Name, target.WorkloadName), false, nil
		}
		if existingSM != nil {
			specKind, _, _ := unstructured.NestedString(existingSM.Object, "spec", "workloadKind")
			specName, _, _ := unstructured.NestedString(existingSM.Object, "spec", "workloadName")
			if (specKind != "" && specKind != workload.KindDeployment) || (specName != "" && specName != target.WorkloadName) {
				return "", fmt.Sprintf("Pod collides with existing %s Hibernaut %s/%s", cmp.Or(specKind, "controller"), target.Namespace, existingSM.GetName()), false, nil
			}
			if len(existingSM.GetOwnerReferences()) > 0 {
				return "", fmt.Sprintf("ReplicaSet %s/%s not found for owned Hibernaut %s/%s", target.Namespace, podRSRef.Name, target.Namespace, existingSM.GetName()), false, nil
			}
		}
		return "", "", false, nil

	case workload.KindRayCluster, workload.KindRayJob:
		return c.verifyIncomingRayPodOwnerChain(ctx, target, pod, existingSM)

	case workload.KindPod:
		if len(pod.OwnerReferences) > 0 {
			if unsup, _, _, unsupReason := workload.DetectUnsupportedPodOwner(pod); unsup {
				return "", unsupReason, false, nil
			}
			for _, ref := range pod.OwnerReferences {
				switch ref.Kind {
				case workload.KindJob, workload.KindJobSet, workload.KindPyTorchJob, workload.KindStatefulSet,
					"ReplicaSet", "Deployment", "DaemonSet", "ReplicationController":
					return "", fmt.Sprintf("workload-key Pod cannot bypass built-in controller owner %s/%s", ref.Kind, ref.Name), false, nil
				}
			}
			if _, ok := workload.ResolvePodTarget(pod); !ok {
				return "", "custom-owner Pod must set hibernaut.gke.io/workload-key or kueue.x-k8s.io/pod-group-name", false, nil
			}
		}
		if existingSM != nil {
			specKind, _, _ := unstructured.NestedString(existingSM.Object, "spec", "workloadKind")
			if (specKind != "" && specKind != workload.KindPod) || len(existingSM.GetOwnerReferences()) > 0 {
				return "", fmt.Sprintf("standalone workload-key Pod cannot attach to %s-backed Hibernaut %s/%s", cmp.Or(specKind, "controller"), target.Namespace, existingSM.GetName()), false, nil
			}
			existingPhase, _, _ := unstructured.NestedString(existingSM.Object, "status", "phase")
			existingCleaned, _, _ := unstructured.NestedBool(existingSM.Object, "status", "gcCleanedUp")
			existingCompleted := existingPhase == "Completed" || existingCleaned
			if !existingCompleted {
				existingCompleted, _ = c.hibernautWorkloadCompleted(ctx, existingSM)
			}
			if !existingCompleted {
				if mismatch := verifyPodMatchesTemplateAndCR(target, pod, nil, existingSM, true); mismatch != "" {
					return "", mismatch, false, nil
				}
			}
			activePod, _, _ := unstructured.NestedString(existingSM.Object, "status", "activePod")
			activePod = strings.TrimSpace(activePod)
			if kubeClient != nil && activePod != "" && activePod != strings.TrimSpace(pod.Name) {
				if otherPod, oErr := kubeClient.CoreV1().Pods(target.Namespace).Get(ctx, activePod, metav1.GetOptions{}); oErr == nil && otherPod != nil {
					if otherPod.DeletionTimestamp == nil &&
						otherPod.Status.Phase != corev1.PodSucceeded &&
						otherPod.Status.Phase != corev1.PodFailed &&
						otherPod.Annotations[workload.AnnotationDisownedOnPreemption] != "true" &&
						!isDeferredKillCollisionExempt(otherPod, existingSM, c.now()) &&
						c.isNodeReachableForRunningPod(ctx, otherPod.Spec.NodeName, 20*time.Second) {
						return "", fmt.Sprintf("standalone workload-key %q is already bound to active Pod %s/%s", target.LogicalKey, target.Namespace, activePod), false, nil
					}
				}
			}
		}
		return "", "", false, nil
	}
	return "", "", false, nil
}

func (c *Controller) resolveLiveWorkloadOwnerUID(ctx context.Context, target workload.Target, ownerAPIVersion string) (types.UID, error) {
	if c == nil || target.WorkloadName == "" {
		return "", nil
	}
	switch target.WorkloadKind {
	case workload.KindJobSet:
		if dynClient := c.webhookDynamicClient(); dynClient != nil {
			js, err := dynClient.Resource(jobSetGVR).Namespace(target.Namespace).Get(ctx, target.WorkloadName, metav1.GetOptions{})
			if err != nil {
				if apierrors.IsNotFound(err) || meta.IsNoMatchError(err) {
					return "", nil
				}
				return "", err
			}
			if js != nil && js.GetDeletionTimestamp() == nil {
				return js.GetUID(), nil
			}
		}
	case workload.KindRayCluster, workload.KindRayJob:
		return c.resolveLiveRayWorkloadOwnerUID(ctx, target)
	default:
		uid, found, _, _, err := c.lookupLiveDirectOwner(ctx, target, ownerAPIVersion)
		if err != nil {
			if apierrors.IsNotFound(err) || meta.IsNoMatchError(err) {
				return "", nil
			}
			return "", err
		}
		if found {
			return uid, nil
		}
	}
	return "", nil
}

func (c *Controller) evaluateHibernautWorkloadOwnerMatch(ctx context.Context, sm *unstructured.Unstructured, target workload.Target, pod *corev1.Pod) (matches bool, recreated bool, spoofReason string, err error) {
	return c.evaluateHibernautWorkloadOwnerMatchWithDeploy(ctx, sm, target, pod, nil)
}

func (c *Controller) evaluateHibernautWorkloadOwnerMatchWithDeploy(ctx context.Context, sm *unstructured.Unstructured, target workload.Target, pod *corev1.Pod, preloadedDeploy *appsv1.Deployment) (matches bool, recreated bool, spoofReason string, err error) {
	liveUID, reason, vErr := c.verifyIncomingPodOwnerChainWithDeploy(ctx, target, pod, sm, preloadedDeploy)
	if vErr != nil {
		return false, false, "", vErr
	}
	if reason != "" {
		return false, false, reason, nil
	}
	if sm == nil {
		return true, false, "", nil
	}
	specKind, _, _ := unstructured.NestedString(sm.Object, "spec", "workloadKind")
	specName, _, _ := unstructured.NestedString(sm.Object, "spec", "workloadName")
	if target.WorkloadKind == workload.KindPod {
		smPhase, _, _ := unstructured.NestedString(sm.Object, "status", "phase")
		smCleaned, _, _ := unstructured.NestedBool(sm.Object, "status", "gcCleanedUp")
		smCompleted := smPhase == "Completed" || smCleaned
		if !smCompleted {
			smCompleted, _ = c.hibernautWorkloadCompleted(ctx, sm)
		}
		if smCompleted &&
			pod != nil &&
			pod.DeletionTimestamp == nil &&
			pod.Status.Phase != corev1.PodSucceeded &&
			pod.Status.Phase != corev1.PodFailed {
			return false, true, "", nil
		}
		return true, false, "", nil
	}
	if target.WorkloadKind == workload.KindStatefulSet {
		if lwsRef, hasLWSRef := controllerLWSOwnerRef(sm); hasLWSRef {
			return c.evaluateLWSWorkerOwnerMatch(ctx, sm, target, liveUID, lwsRef)
		}
	}
	if specKind != "" && specKind != target.WorkloadKind {
		// Previous CR had a different kind; check if previous owner still exists before resetting.
		prevTarget := workload.Target{
			Namespace:    target.Namespace,
			WorkloadKind: specKind,
			WorkloadName: specName,
		}
		var prevOwnerAPIVer string
		for _, ref := range sm.GetOwnerReferences() {
			if ref.Kind == specKind {
				prevOwnerAPIVer = ref.APIVersion
				break
			}
		}
		if specKind == workload.KindPod {
			return false, false, fmt.Sprintf("Hibernaut %s/%s is already bound to active %s %q", target.Namespace, sm.GetName(), specKind, specName), nil
		}
		prevLiveUID, prevErr := c.resolveLiveWorkloadOwnerUID(ctx, prevTarget, prevOwnerAPIVer)
		if prevErr != nil {
			return false, false, "", prevErr
		}
		if prevLiveUID != "" {
			return false, false, fmt.Sprintf("Hibernaut %s/%s is already bound to active %s %q", target.Namespace, sm.GetName(), specKind, specName), nil
		}
		return false, true, "", nil
	}
	for _, ref := range sm.GetOwnerReferences() {
		if ref.Kind == target.WorkloadKind && ref.Name == target.WorkloadName && ref.UID != "" {
			if liveUID != "" && ref.UID != liveUID {
				return false, true, "", nil
			}
			return true, false, "", nil
		}
	}
	return true, false, "", nil
}

func (c *Controller) resetStaleHibernautForRecreatedWorkload(ctx context.Context, sm *unstructured.Unstructured, target workload.Target, pod *corev1.Pod, isDryRun bool) (*unstructured.Unstructured, error) {
	return c.resetStaleHibernautForRecreatedWorkloadWithDeploy(ctx, sm, target, pod, isDryRun, nil)
}

func (c *Controller) resetStaleHibernautForRecreatedWorkloadWithDeploy(ctx context.Context, sm *unstructured.Unstructured, target workload.Target, pod *corev1.Pod, isDryRun bool, preloadedDeploy *appsv1.Deployment) (*unstructured.Unstructured, error) {
	return c.resetStaleHibernautForRecreatedWorkloadWithOptions(ctx, sm, target, pod, isDryRun, preloadedDeploy, false)
}

func (c *Controller) resetStaleHibernautForRecreatedWorkloadWithOptions(ctx context.Context, sm *unstructured.Unstructured, target workload.Target, pod *corev1.Pod, isDryRun bool, preloadedDeploy *appsv1.Deployment, skipZeroGPUDynamicGate bool) (*unstructured.Unstructured, error) {
	dynClient := c.webhookDynamicClient()
	if c == nil || (dynClient == nil && !isDryRun) {
		return nil, fmt.Errorf("missing dynamic client")
	}
	if isDryRun {
		skipStateHydration := false
		if sm != nil {
			if preserve, _ := c.shouldPreserveSnapshotsOnDelete(ctx, sm); !preserve {
				skipStateHydration = true
			}
		}
		return c.synthesizeHibernautFromPodWithOptions(ctx, target, pod, skipStateHydration, preloadedDeploy, skipZeroGPUDynamicGate)
	}
	ns := strings.TrimSpace(target.Namespace)
	if ns == "" && sm != nil {
		ns = strings.TrimSpace(sm.GetNamespace())
	}
	skipStateHydration := false
	if sm != nil {
		now := c.now()
		failedTTL := c.effectiveFailedSnapshotTTL()
		forcePurge := sm.GetAnnotations()[workload.AnnotationPurgeOnDelete] == "true" || sm.GetLabels()[workload.AnnotationPurgeOnDelete] == "true"
		// Never carry a completed run's WorkloadState or failed-TTL
		// snapshot retention over to a recreated workload.
		preserve, completedReason := c.shouldPreserveSnapshotsOnDelete(ctx, sm)
		skipStateHydration = !preserve
		protectFailed := !forcePurge && completedReason == "" && isWithinFailedSnapshotTTL(sm, failedTTL, now)
		if protectFailed {
			c.recordFailedSnapshotProtection(sm, now)
		} else if completedReason != "" {
			c.clearFailedSnapshotProtectionForHibernaut(sm)
		}
		logicalKey, validKey := validatedCRLogicalKey(sm, ns+"/"+sm.GetName())
		if gcs := c.currentGCSClient(); gcs != nil && !preserve {
			// Delete the WorkloadState in owned bucket(s) before enqueuing any snapshot
			// deletion, and keep the finalizer (fail the admission so it is retried) when that
			// delete fails, so this path never leaves a state.json that references deleted snapshots.
			if dErr := c.deleteOwnedWorkloadState(ctx, gcs, sm, logicalKey, validKey); dErr != nil {
				c.log.Error(dErr, "Keeping stale Hibernaut and its finalizer because deleting its GCS WorkloadState failed; retrying",
					"hibernaut", sm.GetName(), "namespace", ns, "logicalKey", logicalKey)
				return nil, fmt.Errorf("delete WorkloadState %s of stale Hibernaut %s/%s: %w", logicalKey, ns, sm.GetName(), dErr)
			}
			if !protectFailed {
				var extraBuckets []string
				for _, bf := range []string{"snapshotBucket", "previousSnapshotBucket", "inProgressSnapshotBucket"} {
					if bv, _, _ := unstructured.NestedString(sm.Object, "status", bf); strings.TrimSpace(bv) != "" {
						extraBuckets = append(extraBuckets, strings.TrimSpace(bv))
					}
				}
				seen := make(map[string]bool)
				for _, sf := range []string{"lastSnapshotID", "previousSnapshotID", "inProgressSnapshotID"} {
					sid, _, _ := unstructured.NestedString(sm.Object, "status", sf)
					sid = strings.TrimSpace(sid)
					if sid != "" && !seen[sid] {
						seen[sid] = true
						c.enqueueAsyncSnapshotDelete(ctx, ns, sid, extraBuckets...)
					}
				}
			}
		}
		curSM := sm
		var remainingFinals []string
		for fAttempt := 0; fAttempt < 3; fAttempt++ {
			remaining, hadGC := removeGCFinalizerOnly(curSM.GetFinalizers())
			remainingFinals = remaining
			if !hadGC {
				break
			}
			clean := curSM.DeepCopy()
			clean.SetFinalizers(remaining)
			updated, uErr := dynClient.Resource(hibernautGVR).Namespace(ns).Update(ctx, clean, metav1.UpdateOptions{})
			if uErr == nil {
				if updated != nil {
					curSM = updated
					remainingFinals, _ = removeGCFinalizerOnly(updated.GetFinalizers())
				}
				break
			}
			if apierrors.IsNotFound(uErr) {
				curSM = nil
				remainingFinals = nil
				break
			}
			if apierrors.IsConflict(uErr) {
				latest, gErr := dynClient.Resource(hibernautGVR).Namespace(ns).Get(ctx, sm.GetName(), metav1.GetOptions{})
				if gErr == nil && latest != nil && latest.GetUID() == sm.GetUID() {
					curSM = latest
					if fAttempt < 2 {
						continue
					}
				}
			}
			return nil, fmt.Errorf("remove %s finalizer from stale Hibernaut %s/%s: %w", gcFinalizer, ns, sm.GetName(), uErr)
		}
		// Request Delete even when external finalizers remain so real kube-apiserver sets
		// metadata.deletionTimestamp and wakes external finalizer controllers rather than
		// deadlocking forever, then return a retryable error until those finalizers finish.
		if curSM != nil && curSM.GetDeletionTimestamp() == nil {
			smUID := curSM.GetUID()
			delOpts := metav1.DeleteOptions{}
			if smUID != "" {
				delOpts.Preconditions = &metav1.Preconditions{UID: &smUID}
			}
			if dErr := dynClient.Resource(hibernautGVR).Namespace(ns).Delete(ctx, sm.GetName(), delOpts); dErr != nil && !apierrors.IsNotFound(dErr) {
				return nil, fmt.Errorf("delete stale Hibernaut %s/%s: %w", ns, sm.GetName(), dErr)
			}
		}
		if len(remainingFinals) > 0 {
			return nil, fmt.Errorf("stale Hibernaut %s/%s retains external finalizers %v; deletion requested, retrying after external finalization", ns, sm.GetName(), remainingFinals)
		}
		if _, _, prevOwnerUID := hibernautParentWorkload(sm); prevOwnerUID != "" {
			c.forgetKindPodCompletion(ns, sm.GetName(), prevOwnerUID)
		}
		c.forgetKindPodCompletion(ns, sm.GetName(), "")
		c.forgetKindPodCompletion(ns, sm.GetName(), kindPodEffectiveOwnerUID(pod))
		c.pruneRateLimitedWarningsForHibernaut(ns, sm.GetName())
	}
	return c.ensureHibernautFromPodWithOptions(ctx, target, pod, false, skipStateHydration, preloadedDeploy, skipZeroGPUDynamicGate)
}

func (c *Controller) buildDesiredMigrationFromPod(ctx context.Context, target workload.Target, pod *corev1.Pod) (desiredMigration, error) {
	return c.buildDesiredMigrationFromPodWithDeploy(ctx, target, pod, nil)
}

func (c *Controller) buildDesiredMigrationFromPodWithDeploy(ctx context.Context, target workload.Target, pod *corev1.Pod, preloadedDeploy *appsv1.Deployment) (desiredMigration, error) {
	dynClient := c.webhookDynamicClient()
	kubeClient := c.webhookKubeClient()
	var ownerAPIVer string
	var ownerKind string
	var ownerName string
	var ownerUID types.UID
	var kueueOwnerKind, kueueOwnerName string
	var kueueOwnerUID types.UID
	var kueueParentOwnerKind, kueueParentOwnerName string
	var kueueParentOwnerUID types.UID
	var multiGroupLWS, multiNodeLWS bool
	parentLabels := map[string]string{}
	parentAnns := map[string]string{}

	var ownerTemplateLabels, ownerTemplateAnns map[string]string
	var deploymentReplicas *int32
	switch target.WorkloadKind {
	case workload.KindJobSet:
		var wantUID types.UID
		if pod != nil {
			if ref, ok := workload.FindControllerOwnerRef(pod, workload.KindJobSet); ok && ref.Name == target.WorkloadName {
				wantUID = ref.UID
			}
		}
		js, jsState := c.getCachedOptionalGVRWithState(jobSetGVR, target.Namespace, target.WorkloadName)
		if js != nil && wantUID != "" && js.GetUID() != wantUID {
			js = nil
		}
		if js == nil && jsState == optionalCRDStateForbidden {
			return desiredMigration{}, fmt.Errorf("get parent JobSet %s/%s: %w", target.Namespace, target.WorkloadName,
				apierrors.NewForbidden(jobSetGVR.GroupResource(), target.WorkloadName, fmt.Errorf("JobSet access forbidden by RBAC")))
		}
		if js == nil && dynClient != nil {
			fetched, gErr := dynClient.Resource(jobSetGVR).Namespace(target.Namespace).Get(ctx, target.WorkloadName, metav1.GetOptions{})
			if gErr != nil {
				if !apierrors.IsNotFound(gErr) && !meta.IsNoMatchError(gErr) {
					return desiredMigration{}, fmt.Errorf("get parent JobSet %s/%s: %w", target.Namespace, target.WorkloadName, gErr)
				}
			} else {
				js = fetched
			}
		}
		if js != nil {
			ownerAPIVer = cmp.Or(strings.TrimSpace(js.GetAPIVersion()), "jobset.x-k8s.io/v1alpha2")
			ownerUID = js.GetUID()
			parentLabels = js.GetLabels()
			parentAnns = js.GetAnnotations()
			ownerTJ, tjErr := c.owningTrainJobForJobSet(ctx, js)
			if tjErr != nil {
				return desiredMigration{}, fmt.Errorf("resolve owning TrainJob for JobSet %s/%s: %w", target.Namespace, target.WorkloadName, tjErr)
			}
			if ownerTJ != nil {
				parentLabels = mergeStringMaps(ownerTJ.GetLabels(), parentLabels)
				parentAnns = mergeStringMaps(ownerTJ.GetAnnotations(), parentAnns)
				kueueParentOwnerKind = workload.KindTrainJob
				kueueParentOwnerName = ownerTJ.GetName()
				kueueParentOwnerUID = ownerTJ.GetUID()
			}
		}
	case workload.KindPyTorchJob:
		var wantUID types.UID
		if pod != nil {
			if ref, ok := workload.FindControllerOwnerRef(pod, workload.KindPyTorchJob); ok && ref.Name == target.WorkloadName {
				wantUID = ref.UID
			}
		}
		ptj, ptjState := c.getCachedOptionalGVRWithState(pyTorchJobGVR, target.Namespace, target.WorkloadName)
		if ptj != nil && wantUID != "" && ptj.GetUID() != wantUID {
			ptj = nil
		}
		if ptj == nil && ptjState == optionalCRDStateForbidden {
			return desiredMigration{}, fmt.Errorf("get parent PyTorchJob %s/%s: %w", target.Namespace, target.WorkloadName,
				apierrors.NewForbidden(pyTorchJobGVR.GroupResource(), target.WorkloadName, fmt.Errorf("PyTorchJob access forbidden by RBAC")))
		}
		if ptj == nil && dynClient != nil {
			fetched, gErr := dynClient.Resource(pyTorchJobGVR).Namespace(target.Namespace).Get(ctx, target.WorkloadName, metav1.GetOptions{})
			if gErr != nil {
				if !apierrors.IsNotFound(gErr) && !meta.IsNoMatchError(gErr) {
					return desiredMigration{}, fmt.Errorf("get parent PyTorchJob %s/%s: %w", target.Namespace, target.WorkloadName, gErr)
				}
			} else {
				ptj = fetched
			}
		}
		if ptj != nil {
			ownerAPIVer = cmp.Or(strings.TrimSpace(ptj.GetAPIVersion()), "kubeflow.org/v1")
			ownerUID = ptj.GetUID()
			parentLabels = ptj.GetLabels()
			parentAnns = ptj.GetAnnotations()
		}
	case workload.KindJob:
		var wantUID types.UID
		if pod != nil {
			if ref, ok := workload.FindControllerOwnerRef(pod, workload.KindJob); ok && ref.Name == target.WorkloadName {
				wantUID = ref.UID
			}
		}
		job := c.getCachedJobReadOnly(target.Namespace, target.WorkloadName)
		if job != nil && wantUID != "" && job.UID != wantUID {
			job = nil
		}
		if job == nil && kubeClient != nil {
			fetched, gErr := kubeClient.BatchV1().Jobs(target.Namespace).Get(ctx, target.WorkloadName, metav1.GetOptions{})
			if gErr != nil {
				if !apierrors.IsNotFound(gErr) {
					return desiredMigration{}, fmt.Errorf("get parent Job %s/%s: %w", target.Namespace, target.WorkloadName, gErr)
				}
			} else {
				job = fetched
			}
		}
		if job != nil {
			ownerAPIVer = "batch/v1"
			ownerUID = job.UID
			parentLabels = job.Labels
			parentAnns = job.Annotations
			ownerTemplateLabels = job.Spec.Template.Labels
			ownerTemplateAnns = job.Spec.Template.Annotations
		}
	case workload.KindStatefulSet:
		var wantUID types.UID
		if pod != nil {
			if ref, ok := workload.FindControllerOwnerRef(pod, workload.KindStatefulSet); ok && ref.Name == target.WorkloadName {
				wantUID = ref.UID
			}
		}
		sts := c.getCachedStatefulSetReadOnly(target.Namespace, target.WorkloadName)
		if sts != nil && wantUID != "" && sts.UID != wantUID {
			sts = nil
		}
		if sts == nil && kubeClient != nil {
			fetched, gErr := kubeClient.AppsV1().StatefulSets(target.Namespace).Get(ctx, target.WorkloadName, metav1.GetOptions{})
			if gErr != nil {
				if !apierrors.IsNotFound(gErr) {
					return desiredMigration{}, fmt.Errorf("get parent StatefulSet %s/%s: %w", target.Namespace, target.WorkloadName, gErr)
				}
			} else {
				sts = fetched
			}
		}
		if sts != nil {
			ownerAPIVer = "apps/v1"
			ownerUID = sts.UID
			parentLabels = sts.Labels
			parentAnns = sts.Annotations
			ownerTemplateLabels = sts.Spec.Template.Labels
			ownerTemplateAnns = sts.Spec.Template.Annotations
			ownerLWS, isWorkerLWS, lwsErr := c.resolveMultiNodeOptedInLWSStatefulSet(ctx, sts)
			if lwsErr != nil {
				return desiredMigration{}, fmt.Errorf("resolve owning LeaderWorkerSet for StatefulSet %s/%s: %w", target.Namespace, target.WorkloadName, lwsErr)
			}
			if ownerLWS != nil {
				parentLabels = mergeStringMaps(ownerLWS.GetLabels(), parentLabels)
				parentAnns = mergeStringMaps(ownerLWS.GetAnnotations(), parentAnns)
				multiNodeLWS = true
				if isWorkerLWS {
					ownerAPIVer = cmp.Or(strings.TrimSpace(ownerLWS.GetAPIVersion()), "leaderworkerset.x-k8s.io/v1")
					ownerKind = workload.KindLWS
					ownerName = ownerLWS.GetName()
					ownerUID = ownerLWS.GetUID()
				}
				if gang.LWSReplicas(ownerLWS) != 1 || (!isWorkerLWS && sts.Spec.Replicas != nil && *sts.Spec.Replicas > 1) {
					multiGroupLWS = true
					kueueOwnerKind = workload.KindLWS
					kueueOwnerName = ownerLWS.GetName()
					kueueOwnerUID = ownerLWS.GetUID()
				} else if !isWorkerLWS && stsMatchesLWSOwnerUID(sts, ownerLWS) {
					kueueParentOwnerKind = workload.KindLWS
					kueueParentOwnerName = ownerLWS.GetName()
					kueueParentOwnerUID = ownerLWS.GetUID()
				}
			}
		}
	case workload.KindDeployment:
		var dep *appsv1.Deployment
		if preloadedDeploy != nil && preloadedDeploy.Namespace == target.Namespace && preloadedDeploy.Name == target.WorkloadName {
			dep = preloadedDeploy
		} else {
			resolved, _, _, depErr := c.resolveDeploymentForPod(ctx, pod, false)
			if depErr != nil {
				return desiredMigration{}, fmt.Errorf("get parent Deployment %s/%s: %w", target.Namespace, target.WorkloadName, depErr)
			}
			dep = resolved
			if dep == nil {
				fetched, gErr := c.getDeploymentReadOnly(ctx, kubeClient, target.Namespace, target.WorkloadName, nil)
				if gErr != nil {
					return desiredMigration{}, fmt.Errorf("get parent Deployment %s/%s: %w", target.Namespace, target.WorkloadName, gErr)
				}
				dep = fetched
			}
		}
		if dep != nil {
			ownerAPIVer = "apps/v1"
			ownerUID = dep.UID
			parentLabels = dep.Labels
			parentAnns = dep.Annotations
			ownerTemplateLabels = dep.Spec.Template.Labels
			ownerTemplateAnns = dep.Spec.Template.Annotations
			reps := int32(1)
			if dep.Spec.Replicas != nil {
				reps = *dep.Spec.Replicas
			}
			deploymentReplicas = &reps
		}
	case workload.KindRayCluster, workload.KindRayJob:
		var err error
		ownerAPIVer, ownerUID, parentLabels, parentAnns, err = c.populateRayDesiredMigrationOwner(ctx, target, pod)
		if err != nil {
			return desiredMigration{}, err
		}
	case workload.KindPod:
		ownerAPIVer = "v1"
		if pod != nil {
			ownerUID = pod.UID
			if effRef := kindPodEffectiveOwnerRef(pod); effRef != nil {
				ownerAPIVer = cmp.Or(strings.TrimSpace(effRef.APIVersion), "v1")
				ownerUID = effRef.UID
			}
		}
	}

	var podLabels, podAnns map[string]string
	podAlreadyInjected := false
	var specFP string
	if pod != nil {
		podLabels = pod.Labels
		podAnns = pod.Annotations
		podAlreadyInjected = pod.Annotations != nil && pod.Annotations["hibernaut.gke.io/injected"] == "true"
		specFP = workload.ComputePodSpecFingerprint(target.WorkloadKind, &pod.Spec)
	}
	mergedLabels := mergeStringMaps(parentLabels, podLabels)
	mergedAnns := mergeStringMaps(parentAnns, podAnns)
	tLabels, tAnns := extractTrackingMetadata(mergedLabels, mergedAnns)
	tAnns = c.sanitizeTrackingAnnotations(tAnns)
	explicitKey := workload.ExplicitWorkloadKey(mergedLabels, mergedAnns)
	hasExplicitKey := workload.PodHasExplicitWorkloadKey(pod, target) ||
		workload.ExplicitWorkloadKey(mergeStringMaps(parentLabels, ownerTemplateLabels), mergeStringMaps(parentAnns, ownerTemplateAnns)) != "" ||
		(!podAlreadyInjected && workload.ExplicitWorkloadKey(podLabels, podAnns) != "") ||
		(explicitKey != "" && explicitKey != target.Namespace+"/"+target.HibernautName)
	logicalKey := workload.BuildLogicalKey(target.Namespace, target.HibernautName, target.ReplicaKey, explicitKey)
	if target.WorkloadKind == workload.KindPod && strings.TrimSpace(target.LogicalKey) != "" {
		logicalKey = strings.TrimSpace(target.LogicalKey)
	}
	var activePodName string
	var activePodUID types.UID
	if pod != nil {
		activePodName = pod.Name
		activePodUID = pod.UID
	}
	fb := workload.NormalizeFallbackPolicy(mergedAnns[workload.AnnotationFallbackPolicy])

	crossCluster := hasCrossClusterMetadata(tLabels, tAnns)
	var templateHash, templateHashV2 string
	if target.WorkloadKind == workload.KindDeployment && pod != nil && pod.Labels != nil {
		templateHash = strings.TrimSpace(pod.Labels[workload.LabelPodTemplateHash])
	}
	if target.WorkloadKind == workload.KindDeployment && crossCluster && deploymentReplicas != nil && *deploymentReplicas == 1 && pod != nil && kubeClient != nil {
		if rsRef, hasRS := workload.FindControllerOwnerRef(pod, workload.KindReplicaSet); hasRS {
			// Always read the live unslimmed ReplicaSet because slimReplicaSetForCache strips PodSpec fields.
			liveRS, rsErr := kubeClient.AppsV1().ReplicaSets(target.Namespace).Get(ctx, rsRef.Name, metav1.GetOptions{})
			if rsErr != nil {
				if !apierrors.IsNotFound(rsErr) {
					return desiredMigration{}, fmt.Errorf("get live owning ReplicaSet %s/%s: %w", target.Namespace, rsRef.Name, rsErr)
				}
			} else if liveRS != nil && (rsRef.UID == "" || liveRS.UID == "" || liveRS.UID == rsRef.UID) {
				rsHash := strings.TrimSpace(liveRS.Labels[workload.LabelPodTemplateHash])
				if rsHash != "" && (templateHash == "" || templateHash == rsHash) {
					templateHash = rsHash
					if th2, thErr := workload.ComputeTemplateHashV2(&liveRS.Spec.Template); thErr == nil {
						templateHashV2 = th2
					}
				}
			}
		}
	}

	return desiredMigration{
		Namespace:            target.Namespace,
		Name:                 target.HibernautName,
		LogicalKey:           logicalKey,
		WorkloadKind:         target.WorkloadKind,
		WorkloadName:         target.WorkloadName,
		OwnerAPIVer:          ownerAPIVer,
		OwnerKind:            ownerKind,
		OwnerName:            ownerName,
		OwnerUID:             ownerUID,
		KueueOwnerKind:       kueueOwnerKind,
		KueueOwnerName:       kueueOwnerName,
		KueueOwnerUID:        kueueOwnerUID,
		KueueParentOwnerKind: kueueParentOwnerKind,
		KueueParentOwnerName: kueueParentOwnerName,
		KueueParentOwnerUID:  kueueParentOwnerUID,
		ActivePodName:        activePodName,
		ActivePodUID:         activePodUID,
		FallbackPolicy:       fb,
		PrebuiltWorkloadName: extractPrebuiltWorkloadName(mergedLabels, mergedAnns),
		ExplicitWorkloadKey:  hasExplicitKey,
		SpecFingerprint:      specFP,
		TemplateHash:         templateHash,
		TemplateHashV2:       templateHashV2,
		DeploymentReplicas:   deploymentReplicas,
		MultiGroupLWS:        multiGroupLWS,
		MultiNodeLWS:         multiNodeLWS,
		CrossCluster:         crossCluster,
		Labels:               tLabels,
		Annotations:          tAnns,
		TemplatePod:          pod,
	}, nil
}

func (c *Controller) synthesizeHibernautFromPod(ctx context.Context, target workload.Target, pod *corev1.Pod, skipStateHydration bool) (*unstructured.Unstructured, error) {
	return c.synthesizeHibernautFromPodWithDeploy(ctx, target, pod, skipStateHydration, nil)
}

func (c *Controller) synthesizeHibernautFromPodWithDeploy(ctx context.Context, target workload.Target, pod *corev1.Pod, skipStateHydration bool, preloadedDeploy *appsv1.Deployment) (*unstructured.Unstructured, error) {
	return c.synthesizeHibernautFromPodWithOptions(ctx, target, pod, skipStateHydration, preloadedDeploy, false)
}

func (c *Controller) synthesizeHibernautFromPodWithOptions(ctx context.Context, target workload.Target, pod *corev1.Pod, skipStateHydration bool, preloadedDeploy *appsv1.Deployment, skipZeroGPUDynamicGate bool) (*unstructured.Unstructured, error) {
	dm, dmErr := c.buildDesiredMigrationFromPodWithDeploy(ctx, target, pod, preloadedDeploy)
	if dmErr != nil {
		return nil, dmErr
	}
	dm.SkipZeroGPUDynamicGate = skipZeroGPUDynamicGate
	hydCtx, cancel := context.WithTimeout(ctx, webhookHydrationTimeout)
	defer cancel()
	newSM, status, _, err := c.buildHydratedHibernautInMemory(hydCtx, dm, skipStateHydration)
	if err != nil {
		return nil, err
	}
	if bypassErr := c.checkZeroGPUNewCRGate(ctx, dm, pod, status); bypassErr != nil {
		return nil, bypassErr
	}
	_ = unstructured.SetNestedMap(newSM.Object, status, "status")
	return newSM, nil
}

func (c *Controller) ensureHibernautFromPod(ctx context.Context, target workload.Target, pod *corev1.Pod, isDryRun bool) (*unstructured.Unstructured, error) {
	return c.ensureHibernautFromPodWithHydrationAndDeploy(ctx, target, pod, isDryRun, false, nil)
}

func (c *Controller) ensureHibernautFromPodWithDeploy(ctx context.Context, target workload.Target, pod *corev1.Pod, isDryRun bool, preloadedDeploy *appsv1.Deployment) (*unstructured.Unstructured, error) {
	return c.ensureHibernautFromPodWithHydrationAndDeploy(ctx, target, pod, isDryRun, false, preloadedDeploy)
}

func (c *Controller) ensureHibernautFromPodWithHydration(ctx context.Context, target workload.Target, pod *corev1.Pod, isDryRun, skipStateHydration bool) (*unstructured.Unstructured, error) {
	return c.ensureHibernautFromPodWithHydrationAndDeploy(ctx, target, pod, isDryRun, skipStateHydration, nil)
}

func (c *Controller) ensureHibernautFromPodWithHydrationAndDeploy(ctx context.Context, target workload.Target, pod *corev1.Pod, isDryRun, skipStateHydration bool, preloadedDeploy *appsv1.Deployment) (*unstructured.Unstructured, error) {
	return c.ensureHibernautFromPodWithOptions(ctx, target, pod, isDryRun, skipStateHydration, preloadedDeploy, false)
}

func (c *Controller) ensureHibernautFromPodWithOptions(ctx context.Context, target workload.Target, pod *corev1.Pod, isDryRun, skipStateHydration bool, preloadedDeploy *appsv1.Deployment, skipZeroGPUDynamicGate bool) (*unstructured.Unstructured, error) {
	if !isDryRun {
		c.clearHydrationBackoff(target.Namespace + "/" + target.HibernautName)
	}
	dynClient := c.webhookDynamicClient()
	if dynClient != nil {
		sm, err := dynClient.Resource(hibernautGVR).Namespace(target.Namespace).Get(ctx, target.HibernautName, metav1.GetOptions{})
		if err == nil {
			return sm, nil
		}
		if !apierrors.IsNotFound(err) {
			return nil, err
		}
	} else if !isDryRun {
		return nil, fmt.Errorf("missing webhook dynamic client")
	}
	if isDryRun {
		return c.synthesizeHibernautFromPodWithOptions(ctx, target, pod, skipStateHydration, preloadedDeploy, skipZeroGPUDynamicGate)
	}
	dm, dmErr := c.buildDesiredMigrationFromPodWithDeploy(ctx, target, pod, preloadedDeploy)
	if dmErr != nil {
		return nil, dmErr
	}
	dm.SkipZeroGPUDynamicGate = skipZeroGPUDynamicGate
	return c.createHibernautWithClientAndTimeout(ctx, dynClient, dm, pod, webhookHydrationTimeout, skipStateHydration, false)
}

func prependLDPreload(envs []corev1.EnvVar, libPath string) []corev1.EnvVar {
	for i := range envs {
		if envs[i].Name == "LD_PRELOAD" {
			cur := strings.TrimSpace(envs[i].Value)
			if strings.Contains(cur, libPath) {
				return envs
			}
			if cur == "" {
				envs[i].Value = libPath
			} else {
				envs[i].Value = libPath + ":" + cur
			}
			return envs
		}
	}
	return append(envs, corev1.EnvVar{
		Name:  "LD_PRELOAD",
		Value: libPath,
	})
}

func extendContainerProbesForWarmRestore(c *corev1.Container, minWindowSec int32) string {
	if c == nil || minWindowSec <= 0 {
		return ""
	}
	var execWarn string
	if c.StartupProbe != nil {
		sp := c.StartupProbe.DeepCopy()
		period := sp.PeriodSeconds
		if period <= 0 {
			period = 10
			sp.PeriodSeconds = period
		}
		initialDelay := max(int32(0), sp.InitialDelaySeconds)
		failThresh := max(int32(1), sp.FailureThreshold)
		if initialDelay+period*failThresh < minWindowSec {
			rem := minWindowSec - initialDelay
			needed := (rem + period - 1) / period
			if needed > sp.FailureThreshold {
				sp.FailureThreshold = needed
			}
		}
		c.StartupProbe = sp
		if sp.Exec != nil {
			execWarn = fmt.Sprintf("Container %q configures an exec startupProbe on a warm-restored Pod; prefer httpGet or tcpSocket probes so kubelet does not spawn extra processes during CRIU restore", c.Name)
		}
		return execWarn
	}
	if c.LivenessProbe != nil {
		if c.LivenessProbe.Exec != nil {
			lp := c.LivenessProbe.DeepCopy()
			if lp.InitialDelaySeconds < minWindowSec {
				lp.InitialDelaySeconds = minWindowSec
			}
			c.LivenessProbe = lp
			return fmt.Sprintf("Container %q configures an exec livenessProbe without a startupProbe on a warm-restored Pod; extended livenessProbe.initialDelaySeconds to %ds, and prefer httpGet or tcpSocket probes", c.Name, lp.InitialDelaySeconds)
		}
		sp := c.LivenessProbe.DeepCopy()
		if sp.InitialDelaySeconds < 0 {
			sp.InitialDelaySeconds = 0
		}
		period := sp.PeriodSeconds
		if period <= 0 {
			period = 10
			sp.PeriodSeconds = period
		}
		needed := (minWindowSec + period - 1) / period
		if needed > sp.FailureThreshold {
			sp.FailureThreshold = needed
		}
		c.StartupProbe = sp
	}
	return ""
}
