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
	"errors"
	"fmt"
	"math"
	"os"
	"path/filepath"
	"runtime"
	"slices"
	"strconv"
	"strings"
	"time"
	"unicode/utf8"

	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"

	"github.com/ai-dynamo/snapshot/agent/pkg/criu"
	"github.com/ai-dynamo/snapshot/agent/pkg/cuda"
	"github.com/ai-dynamo/snapshot/agent/pkg/executor"
	snapshotruntime "github.com/ai-dynamo/snapshot/agent/pkg/runtime"
	"github.com/ai-dynamo/snapshot/agent/pkg/types"
	"github.com/ai-dynamo/snapshot/api/compat"
	"github.com/gke-labs/hibernaut/pkg/events"
	"github.com/gke-labs/hibernaut/pkg/gcsstore"
	"github.com/gke-labs/hibernaut/pkg/workload"
)

func (a *HibernautAgent) selectUploadBucket(pod *corev1.Pod) string {
	return a.selectUploadBucketForHibernaut(pod, nil)
}

func resolvePodLocalQueueName(pod *corev1.Pod, sm *unstructured.Unstructured) string {
	candidates := make([]string, 0, 4)
	if pod != nil {
		if pod.Labels != nil {
			candidates = append(candidates, pod.Labels[workload.LabelKueueQueueName])
		}
		if pod.Annotations != nil {
			candidates = append(candidates, pod.Annotations[workload.LabelKueueQueueName])
		}
	}
	if sm != nil {
		if lbls := sm.GetLabels(); lbls != nil {
			candidates = append(candidates, lbls[workload.LabelKueueQueueName])
		}
		if anns := sm.GetAnnotations(); anns != nil {
			candidates = append(candidates, anns[workload.LabelKueueQueueName])
		}
	}
	for _, raw := range candidates {
		q := strings.TrimSpace(raw)
		if q != "" && !strings.Contains(q, "/") {
			return q
		}
	}
	return ""
}

func (a *HibernautAgent) selectUploadBucketForHibernaut(pod *corev1.Pod, sm *unstructured.Unstructured) string {
	if a == nil || a.gcsClient == nil {
		return ""
	}
	// Precedence 1: Controller-stamped hibernaut.gke.io/upload-bucket (if in writable set W).
	if pod != nil && pod.Annotations != nil {
		if override := strings.TrimSpace(pod.Annotations[workload.AnnotationUploadBucket]); override != "" {
			if a.isWritableBucket(override) {
				return override
			}
			a.log.Info("WARNING: Ignoring non-writable hibernaut.gke.io/upload-bucket annotation on Pod",
				"pod", pod.Name,
				"uploadBucket", override,
			)
		}
	}
	// Precedence 2: Queue bucket from gcs.bucketsByQueue (preferring exact ns/queue over bare queue).
	if byQueue := a.effectiveBucketsByQueue(); len(byQueue) > 0 {
		if queueName := resolvePodLocalQueueName(pod, sm); queueName != "" {
			ns := ""
			if pod != nil {
				ns = strings.TrimSpace(pod.Namespace)
			}
			if ns == "" && sm != nil {
				ns = strings.TrimSpace(sm.GetNamespace())
			}
			if ns != "" {
				if qBkt := strings.TrimSpace(byQueue[ns+"/"+queueName]); qBkt != "" && a.isWritableBucket(qBkt) {
					return qBkt
				}
			}
			if qBkt := strings.TrimSpace(byQueue[queueName]); qBkt != "" && a.isWritableBucket(qBkt) {
				return qBkt
			}
		}
	}
	useLocal := parseBoolOption(pod, annUseLocalBucket, "HIBERNAUT_USE_LOCAL_BUCKET", true)
	// Precedence 3: Zonal bucket from gcs.bucketsByZone[zone] (unless use-local-bucket=false).
	if useLocal {
		if byZone := a.effectiveBucketsByZone(); len(byZone) > 0 {
			if zone := a.cachedNodeZone(); zone != "" {
				if zonalBkt := strings.TrimSpace(byZone[zone]); zonalBkt != "" && a.isWritableBucket(zonalBkt) {
					return zonalBkt
				}
			}
		}
		// Precedence 4: Regional gcs.localBucket.
		if local := strings.TrimSpace(a.localBucket); local != "" {
			return local
		}
	}
	// Precedence 5: Primary gcs.bucket.
	return a.gcsClient.Bucket
}

// uploadClientForPodAndBucket builds a storage client confined strictly to writable buckets W.
func (a *HibernautAgent) uploadClientForPodAndBucket(pod *corev1.Pod, bucket string) *gcsstore.Client {
	if a == nil || a.gcsClient == nil {
		return nil
	}
	bucket = a.sanitizeWritableBucket(bucket)
	liveTail := a.gcsClient.LiveTailEnabled
	podNS := ""
	if pod != nil {
		podNS = pod.Namespace
		if pod.Annotations != nil {
			if v, ok := parseBoolString(pod.Annotations[annLiveChunkTailing]); ok {
				liveTail = v
			}
		}
	}
	c := a.gcsClient.WithOptions(bucket, liveTail).WithNamespace(podNS)
	if hmacKey, prevKey, reqSig := a.getManifestHMACKeysConfigForPod(context.Background(), pod); len(hmacKey) > 0 || len(prevKey) > 0 || reqSig {
		c.SetManifestHMACKeys(hmacKey, prevKey, reqSig)
	}
	return c
}

// storageLabelForClient names the snapshot object store ("S3" or "GCS") configured on gcs for
// Hibernaut status messages and Events.
func storageLabelForClient(gcs *gcsstore.Client) string {
	if gcs.IsS3() {
		return "S3"
	}
	return "GCS"
}

func (a *HibernautAgent) clientForPodAndBucket(pod *corev1.Pod, bucket string) *gcsstore.Client {
	if a.gcsClient == nil {
		return nil
	}
	bucket = a.sanitizeAllowedBucket(bucket)
	liveTail := a.gcsClient.LiveTailEnabled
	podNS := ""
	if pod != nil {
		podNS = pod.Namespace
		if pod.Annotations != nil {
			if v, ok := parseBoolString(pod.Annotations[annLiveChunkTailing]); ok {
				liveTail = v
			}
		}
	}
	c := a.gcsClient.WithOptions(bucket, liveTail).WithNamespace(podNS)
	if hmacKey, prevKey, reqSig := a.getManifestHMACKeysConfigForPod(context.Background(), pod); len(hmacKey) > 0 || len(prevKey) > 0 || reqSig {
		c.SetManifestHMACKeys(hmacKey, prevKey, reqSig)
	}
	return c
}

func downloadKey(contentUID, containerName string) string {
	if strings.TrimSpace(containerName) == "" {
		containerName = "trainer"
	}
	return strings.TrimSpace(contentUID) + "/" + strings.TrimSpace(containerName)
}

func (a *HibernautAgent) cancelSharedDownload(contentUID, containerName string) {
	key := downloadKey(contentUID, containerName)
	a.dlMu.Lock()
	entry := a.inflightDownloads[key]
	a.dlMu.Unlock()
	if entry != nil && entry.cancel != nil {
		entry.cancel()
	}
}

func (a *HibernautAgent) popPrestagedInfo(contentUID, containerName string) (prestagedDownloadInfo, bool) {
	key := downloadKey(contentUID, containerName)
	a.dlMu.Lock()
	defer a.dlMu.Unlock()
	if a.prestagedStats == nil {
		return prestagedDownloadInfo{}, false
	}
	info, ok := a.prestagedStats[key]
	delete(a.prestagedStats, key)
	return info, ok
}

func (a *HibernautAgent) downloadSnapshotShared(ctx context.Context, pod *corev1.Pod, preferredBucket, contentUID, containerName string) (gcsstore.TransferStats, string, bool, error) {
	if a.gcsClient == nil {
		return gcsstore.TransferStats{}, "", false, nil
	}
	dlTimeout := a.computeRestoreDownloadTimeout(ctx, pod, preferredBucket, contentUID, containerName)
	key := downloadKey(contentUID, containerName)
	a.dlMu.Lock()
	if a.inflightDownloads == nil {
		a.inflightDownloads = make(map[string]*sharedDownload)
	}
	if existing, ok := a.inflightDownloads[key]; ok && existing != nil {
		a.dlMu.Unlock()
		select {
		case <-existing.done:
			return existing.stats, existing.usedBucket, true, existing.err
		case <-ctx.Done():
			return gcsstore.TransferStats{}, "", true, ctx.Err()
		}
	}
	dlCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), dlTimeout)
	entry := &sharedDownload{
		done:   make(chan struct{}),
		cancel: cancel,
	}
	a.inflightDownloads[key] = entry
	a.dlMu.Unlock()

	stopParentWatch := context.AfterFunc(ctx, func() {
		cancel()
	})
	defer func() {
		stopParentWatch()
		cancel()
		a.dlMu.Lock()
		delete(a.inflightDownloads, key)
		close(entry.done)
		a.dlMu.Unlock()
	}()

	primaryClient := a.clientForPodAndBucket(pod, preferredBucket)
	stats, err := primaryClient.DownloadSnapshot(dlCtx, a.cfg.Storage.BasePath, contentUID, containerName, a.log)
	usedBucket := primaryClient.Bucket
	if err != nil && dlCtx.Err() == nil && primaryClient.Bucket != a.gcsClient.Bucket {
		fallbackClient := a.clientForPodAndBucket(pod, a.gcsClient.Bucket)
		if fbStats, fbErr := fallbackClient.DownloadSnapshot(dlCtx, a.cfg.Storage.BasePath, contentUID, containerName, a.log); fbErr == nil {
			stats = fbStats
			usedBucket = fallbackClient.Bucket
			err = nil
		}
	}
	entry.stats = stats
	entry.usedBucket = usedBucket
	entry.err = err
	return stats, usedBucket, false, err
}

func (a *HibernautAgent) trackActiveCaptureSnapshot(snapID string, delta int) {
	snapID = strings.TrimSpace(snapID)
	if snapID == "" {
		return
	}
	a.mu.Lock()
	defer a.mu.Unlock()
	if a.activeCaptureSnapshots == nil {
		a.activeCaptureSnapshots = make(map[string]int)
	}
	a.activeCaptureSnapshots[snapID] += delta
	if a.activeCaptureSnapshots[snapID] <= 0 {
		delete(a.activeCaptureSnapshots, snapID)
	}
}

func (a *HibernautAgent) trackActiveRestoreSnapshot(snapID string, delta int) {
	snapID = strings.TrimSpace(snapID)
	if snapID == "" {
		return
	}
	a.mu.Lock()
	defer a.mu.Unlock()
	if a.activeRestoreSnapshots == nil {
		a.activeRestoreSnapshots = make(map[string]int)
	}
	a.activeRestoreSnapshots[snapID] += delta
	if a.activeRestoreSnapshots[snapID] <= 0 {
		delete(a.activeRestoreSnapshots, snapID)
	}
}

func (a *HibernautAgent) hasBackgroundStagingHeadroom(pod *corev1.Pod, contentUID string) bool {
	if a == nil || a.gcsClient == nil || a.cfg == nil {
		return false
	}
	minBytes := max(a.gcsClient.ChunkSize, int64(gcsstore.DefaultChunkSize))
	err := gcsstore.CheckStagingHeadroom(a.cfg.Storage.BasePath, a.gcsClient.ProcMeminfoPath, minBytes, true)
	logKey := strings.TrimSpace(contentUID)
	if pod != nil && string(pod.UID) != "" {
		logKey = string(pod.UID) + "/" + logKey
	}
	if err == nil {
		a.mu.Lock()
		if a.loggedTightHeadroom != nil {
			delete(a.loggedTightHeadroom, logKey)
		}
		a.mu.Unlock()
		return true
	}
	a.mu.Lock()
	if a.loggedTightHeadroom == nil {
		a.loggedTightHeadroom = make(map[string]bool)
	}
	alreadyLogged := a.loggedTightHeadroom[logKey]
	if !alreadyLogged {
		a.loggedTightHeadroom[logKey] = true
	}
	a.mu.Unlock()
	if !alreadyLogged {
		podName := ""
		if pod != nil {
			podName = pod.Name
		}
		a.log.Info("Skipping background snapshot pre-staging due to tight tmpfs or host memory headroom; foreground restore will evaluate headroom directly",
			"pod", podName,
			"contentUID", contentUID,
			"reason", err.Error(),
		)
	}
	return false
}

type hostNVIDIAInventory struct {
	hasGPUInventory      bool
	hasNVSwitchInventory bool
	devices              []compat.GPUDevice
	driverVersion        string
	nvswitchCount        int
}

func mapGKEAcceleratorToProductName(accel string) string {
	switch strings.ToLower(strings.TrimSpace(accel)) {
	case "nvidia-a100-80gb":
		return "NVIDIA A100-SXM4-80GB"
	case "nvidia-tesla-a100":
		return "NVIDIA A100-PCIE-40GB"
	case "nvidia-l4":
		return "NVIDIA L4"
	case "nvidia-h100-80gb":
		return "NVIDIA H100 80GB HBM3"
	case "nvidia-h100-mega-80gb":
		return "NVIDIA H100 80GB HBM3"
	case "nvidia-h200-141gb":
		return "NVIDIA H200"
	case "nvidia-b200":
		return "NVIDIA B200"
	case "nvidia-rtx-pro-6000":
		return "NVIDIA RTX PRO 6000"
	case "nvidia-tesla-t4":
		// NVML reports the T4 product name without the "NVIDIA" prefix.
		return "Tesla T4"
	default:
		return ""
	}
}

func mapProductNameToGKEAccelerator(product string) string {
	upper := strings.ToUpper(strings.TrimSpace(product))
	if idx := strings.LastIndex(upper, " X"); idx > 0 {
		if _, err := strconv.Atoi(strings.TrimSpace(upper[idx+2:])); err == nil {
			upper = strings.TrimSpace(upper[:idx])
		}
	}
	switch {
	case strings.Contains(upper, "A100") && strings.Contains(upper, "80GB"):
		return "nvidia-a100-80gb"
	case strings.Contains(upper, "A100"):
		return "nvidia-tesla-a100"
	case upper == "NVIDIA L4" || strings.HasSuffix(upper, " L4"):
		return "nvidia-l4"
	case upper == "TESLA T4" || strings.HasSuffix(upper, " T4"):
		// Whole-token match only: "Tesla P4", "NVIDIA T400", and "A100-SXM4" must not map to T4.
		return "nvidia-tesla-t4"
	case strings.Contains(upper, "RTX PRO 6000"):
		return "nvidia-rtx-pro-6000"
	case strings.Contains(upper, "H100"):
		return "nvidia-h100-80gb"
	case strings.Contains(upper, "H200"):
		return "nvidia-h200-141gb"
	case strings.Contains(upper, "B200") && !strings.Contains(upper, "GB200"):
		return "nvidia-b200"
	default:
		return ""
	}
}

func inferTargetAcceleratorFromIncompatibleError(err error) string {
	if err == nil {
		return ""
	}
	var incompatErr *compat.IncompatibleError
	if errors.As(err, &incompatErr) {
		for _, m := range incompatErr.Mismatches {
			if m.Check != compat.CheckGPUModel {
				continue
			}
			firstModel, _, _ := strings.Cut(strings.TrimSpace(m.Source), ",")
			firstModel = strings.TrimSpace(firstModel)
			if mapped := mapProductNameToGKEAccelerator(firstModel); mapped != "" {
				return mapped
			}
			if idx := strings.LastIndex(strings.ToLower(firstModel), " x"); idx > 0 {
				if _, pErr := strconv.Atoi(strings.TrimSpace(firstModel[idx+2:])); pErr == nil {
					firstModel = strings.TrimSpace(firstModel[:idx])
				}
			}
			if firstModel != "" {
				return firstModel
			}
		}
	}
	return ""
}

func isKnownNVIDIAGPUProductName(model string) bool {
	m := strings.ToUpper(strings.TrimSpace(model))
	if m == "" {
		return false
	}
	for _, known := range []string{"A100", "L4", "H100", "H200", "B200", "GB200", "V100", "T4", "L40", "A10", "RTX PRO 6000", "RTX PRO"} {
		if strings.Contains(m, known) {
			return true
		}
	}
	return false
}

func (a *HibernautAgent) emitUnrecognizedAcceleratorWarningOnce(ctx context.Context, pod *corev1.Pod, sm *unstructured.Unstructured, dedupKey, message string) {
	if a == nil || a.clientset == nil || strings.TrimSpace(dedupKey) == "" || strings.TrimSpace(message) == "" {
		return
	}
	now := time.Now()
	a.mu.Lock()
	if a.loggedUnrecognizedAccels == nil {
		a.loggedUnrecognizedAccels = make(map[string]time.Time)
	}
	if len(a.loggedUnrecognizedAccels) > 256 {
		clear(a.loggedUnrecognizedAccels)
	}
	if last, seen := a.loggedUnrecognizedAccels[dedupKey]; seen && now.Sub(last) < time.Hour {
		a.mu.Unlock()
		return
	}
	a.loggedUnrecognizedAccels[dedupKey] = now
	a.mu.Unlock()

	baseCtx := ctx
	if baseCtx == nil {
		baseCtx = context.Background()
	}
	evCtx, cancel := context.WithTimeout(context.WithoutCancel(baseCtx), 3*time.Second)
	defer cancel()

	var refs []events.ObjectRef
	if pod != nil {
		refs = append(refs, a.eventRefsForPod(evCtx, pod, sm)...)
	}
	if nodeName := a.effectiveNodeName(); nodeName != "" {
		refs = append(refs, events.RefFromNode(nodeName))
	}
	if len(refs) == 0 {
		return
	}
	events.Emit(evCtx, a.clientset, "hibernaut-agent", a.effectiveNodeName(), corev1.EventTypeWarning, reasonUnrecognizedAccelerator, message, refs...)
}

func (a *HibernautAgent) getLocalCuInterposeHashes() (map[string]string, string, bool) {
	dir := strings.TrimSpace(agentCuInterposeBundleDir)
	if dir == "" {
		return nil, "", false
	}
	var statParts []string
	for _, libName := range types.CuInterposeLibraries {
		st, err := os.Stat(filepath.Join(dir, libName))
		if err != nil || !st.Mode().IsRegular() {
			return nil, "", false
		}
		statParts = append(statParts, fmt.Sprintf("%s:%d:%d", libName, st.Size(), st.ModTime().UnixNano()))
	}
	statSig := dir + "|" + strings.Join(statParts, "|")

	if a != nil {
		a.cuInterposeHashMu.Lock()
		if a.cachedCuInterposeSig == statSig && len(a.cachedCuInterposeHashes) == len(types.CuInterposeLibraries) {
			cp := make(map[string]string, len(a.cachedCuInterposeHashes))
			for k, v := range a.cachedCuInterposeHashes {
				cp[k] = v
			}
			a.cuInterposeHashMu.Unlock()
			fp := cp[types.CuInterposeFrontend] + ":" + cp[types.CuInterposeCore]
			return cp, fp, true
		}
		a.cuInterposeHashMu.Unlock()
	}

	hashes, ok, err := executor.HashCuInterposeBundleDir(dir)
	if err != nil || !ok || len(hashes) == 0 {
		return nil, "", false
	}
	fp := hashes[types.CuInterposeFrontend] + ":" + hashes[types.CuInterposeCore]
	if a != nil {
		a.cuInterposeHashMu.Lock()
		a.cachedCuInterposeDir = dir
		a.cachedCuInterposeSig = statSig
		a.cachedCuInterposeHashes = make(map[string]string, len(hashes))
		for k, v := range hashes {
			a.cachedCuInterposeHashes[k] = v
		}
		a.cuInterposeHashMu.Unlock()
	}
	return hashes, fp, true
}

func isCuInterposeIncompatibleError(err error) bool {
	if err == nil {
		return false
	}
	var incompatErr *compat.IncompatibleError
	if errors.As(err, &incompatErr) {
		for _, m := range incompatErr.Mismatches {
			if m.Check == executor.CheckCuInterposeSHA256 || strings.Contains(strings.ToLower(string(m.Check)), "cuinterpose") {
				return true
			}
		}
	}
	return strings.Contains(strings.ToLower(err.Error()), "cuinterpose-sha256")
}

func (a *HibernautAgent) inspectRunningPodCuInterposeVersionSkew(ctx context.Context, pod *corev1.Pod, containerName string) {
	if a == nil || pod == nil || a.clientset == nil || !isCuInterposeEnabled(pod) || !isHibernautManagedPod(pod) {
		return
	}
	localHashes, localFP, ok := a.getLocalCuInterposeHashes()
	if !ok || localFP == "" {
		return
	}
	podKey := cmp.Or(strings.TrimSpace(string(pod.UID)), pod.Namespace+"/"+pod.Name)
	a.mu.Lock()
	if a.warnedCuInterposeSkew == nil {
		a.warnedCuInterposeSkew = make(map[string]string)
	}
	if len(a.warnedCuInterposeSkew) > 512 {
		clear(a.warnedCuInterposeSkew)
	}
	prevState := a.warnedCuInterposeSkew[podKey]
	a.mu.Unlock()
	if strings.HasPrefix(prevState, "warned:") || prevState == "ok:"+localFP {
		return
	}

	var hostPID int
	if resolvePodHostPIDForSkewFn != nil {
		hostPID = resolvePodHostPIDForSkewFn(ctx, a, pod, containerName)
	} else if a.rt != nil {
		cid := ""
		for _, cs := range pod.Status.ContainerStatuses {
			if cs.Name == containerName {
				cid = snapshotruntime.StripCRIScheme(cs.ContainerID)
				break
			}
		}
		if cid == "" {
			cid, _ = resolvePodContainerID(ctx, a.rt, pod, containerName)
		}
		if cid != "" {
			hostPID, _, _ = a.rt.ResolveContainer(ctx, cid)
		}
	}
	if hostPID <= 0 {
		return
	}

	insp, err := cuda.InspectDeliveredCuInterposeBundle(agentProcRootPath, hostPID)
	if err != nil || insp == nil {
		return
	}
	podManifest := insp.Manifest(nil, nil)
	if podManifest == nil || len(podManifest.Libraries) == 0 {
		return
	}

	var skewed []string
	for _, libName := range types.CuInterposeLibraries {
		podSHA := strings.ToLower(strings.TrimSpace(podManifest.Libraries[libName].SHA256))
		localSHA := strings.ToLower(strings.TrimSpace(localHashes[libName]))
		if podSHA != "" && localSHA != "" && podSHA != localSHA {
			shortPod := podSHA
			if len(shortPod) > 12 {
				shortPod = shortPod[:12]
			}
			shortLocal := localSHA
			if len(shortLocal) > 12 {
				shortLocal = shortLocal[:12]
			}
			skewed = append(skewed, fmt.Sprintf("%s (running=%s vs agent=%s)", libName, shortPod, shortLocal))
		}
	}

	a.mu.Lock()
	if a.warnedCuInterposeSkew == nil {
		a.warnedCuInterposeSkew = make(map[string]string)
	}
	if len(skewed) == 0 {
		a.warnedCuInterposeSkew[podKey] = "ok:" + localFP
		a.mu.Unlock()
		return
	}
	if strings.HasPrefix(a.warnedCuInterposeSkew[podKey], "warned:") {
		a.mu.Unlock()
		return
	}
	a.warnedCuInterposeSkew[podKey] = "warned:" + localFP
	a.mu.Unlock()

	msg := fmt.Sprintf(
		"In-place hibernaut-agent upgrade changed CuInterpose libraries relative to running GPU pod %s/%s (%s); next preemption of this pod will recover via a one-time ColdRestartFallback",
		pod.Namespace, pod.Name, strings.Join(skewed, ", "),
	)
	a.log.Info("Detected CuInterpose version skew on running GPU pod after agent upgrade",
		"pod", pod.Name,
		"namespace", pod.Namespace,
		"skew", strings.Join(skewed, ", "),
	)
	evCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), 3*time.Second)
	defer cancel()
	events.Emit(evCtx, a.clientset, "hibernaut-agent", a.effectiveNodeName(), corev1.EventTypeWarning, reasonCuInterposeVersionSkew, msg,
		a.eventRefsForPod(evCtx, pod, nil)...)
}

func (a *HibernautAgent) getNode(ctx context.Context) (*corev1.Node, error) {
	if a == nil || a.clientset == nil {
		return nil, nil
	}
	nodeName := a.effectiveNodeName()
	if nodeName == "" {
		return nil, nil
	}
	a.nodeCacheMu.Lock()
	if a.cachedNode != nil && a.cachedNode.Name == nodeName && time.Since(a.cachedNodeAt) < 30*time.Second {
		cached := a.cachedNode.DeepCopy()
		a.nodeCacheMu.Unlock()
		return cached, nil
	}
	a.nodeCacheMu.Unlock()

	gCtx := ctx
	var cancel context.CancelFunc
	if gCtx == nil {
		gCtx, cancel = context.WithTimeout(context.Background(), 3*time.Second)
		defer cancel()
	}
	node, err := a.clientset.CoreV1().Nodes().Get(gCtx, nodeName, metav1.GetOptions{})
	if err != nil || node == nil {
		return nil, err
	}
	a.nodeCacheMu.Lock()
	a.cachedNode = node.DeepCopy()
	a.cachedNodeAt = time.Now()
	a.nodeCacheMu.Unlock()
	a.observeNodeFlexStart(node)
	return node, nil
}

func (a *HibernautAgent) currentNodeGKEAccelerator(ctx context.Context) string {
	if a.isCPUNodeClass() {
		return ""
	}
	node, err := a.getNode(ctx)
	if err != nil || node == nil || len(node.Labels) == 0 {
		return ""
	}
	return strings.TrimSpace(node.Labels["cloud.google.com/gke-accelerator"])
}

func (a *HibernautAgent) probeHostNVIDIAInventory(ctx context.Context) hostNVIDIAInventory {
	var inv hostNVIDIAInventory
	if a.isCPUNodeClass() {
		return inv
	}
	procRoot := strings.TrimSpace(agentProcRootPath)
	if procRoot != "" {
		nvidiaDir := filepath.Join(procRoot, "driver/nvidia")
		if st, err := os.Stat(nvidiaDir); err == nil && st.IsDir() {
			inv.hasGPUInventory = true
			inv.hasNVSwitchInventory = true
			if verBytes, vErr := os.ReadFile(filepath.Join(nvidiaDir, "version")); vErr == nil {
				if ver, _, ok := parseNVIDIADriverMajorVersion(string(verBytes)); ok {
					inv.driverVersion = ver
				}
			}
			if matches, gErr := filepath.Glob(filepath.Join(nvidiaDir, "gpus/*/information")); gErr == nil {
				slices.Sort(matches)
				for idx, infoPath := range matches {
					raw, rErr := os.ReadFile(infoPath)
					if rErr != nil {
						continue
					}
					var model, uuid string
					for _, line := range strings.Split(string(raw), "\n") {
						k, v, hasSep := strings.Cut(line, ":")
						if !hasSep {
							continue
						}
						switch strings.TrimSpace(k) {
						case "Model":
							model = strings.TrimSpace(v)
						case "GPU UUID":
							uuid = strings.TrimSpace(v)
						}
					}
					if uuid == "" {
						uuid = fmt.Sprintf("GPU-HOST-%d", idx)
					}
					inv.devices = append(inv.devices, compat.GPUDevice{
						UUID:        uuid,
						ProductName: model,
					})
				}
			}
			if swMatches, swErr := filepath.Glob(filepath.Join(procRoot, "driver/nvidia-nvswitch/devices/*")); swErr == nil && len(swMatches) > 0 {
				inv.nvswitchCount = len(swMatches)
			} else if devMatches, devErr := filepath.Glob(filepath.Join(procRoot, "1/root/dev/nvidia-nvswitch*")); devErr == nil && len(devMatches) > 0 {
				inv.nvswitchCount = len(devMatches)
			}
			return inv
		}
	}

	node, _ := a.getNode(ctx)
	if node != nil {
		const gpuRes = corev1.ResourceName("nvidia.com/gpu")
		var count int64
		if q, ok := node.Status.Allocatable[gpuRes]; ok && q.Value() > 0 {
			count = q.Value()
		} else if q, ok := node.Status.Capacity[gpuRes]; ok && q.Value() > 0 {
			count = q.Value()
		}
		rawAccel := strings.TrimSpace(node.Labels["cloud.google.com/gke-accelerator"])
		mappedProd := mapGKEAcceleratorToProductName(rawAccel)
		if rawAccel != "" && mappedProd == "" {
			a.emitUnrecognizedAcceleratorWarningOnce(ctx, nil, nil, "node-label|"+node.Name+"|"+rawAccel,
				fmt.Sprintf("Node %s carries unrecognized cloud.google.com/gke-accelerator label %q; GPU model preflight will rely on NVML/procfs or nvidia.com/gpu.product", node.Name, rawAccel))
		}
		prod := strings.TrimSpace(node.Labels["nvidia.com/gpu.product"])
		if prod == "" {
			prod = mappedProd
		}
		if count > 0 || prod != "" {
			inv.hasGPUInventory = true
			if count <= 0 && prod != "" {
				count = 1
			}
			for i := int64(0); i < count; i++ {
				inv.devices = append(inv.devices, compat.GPUDevice{
					UUID:        fmt.Sprintf("GPU-NODE-%d", i),
					ProductName: prod,
				})
			}
			machineType := strings.ToLower(strings.TrimSpace(cmp.Or(
				node.Labels["node.kubernetes.io/instance-type"],
				node.Labels["cloud.google.com/gke-Machine-Type"],
			)))
			if machineType != "" {
				inv.hasNVSwitchInventory = true
				if strings.HasPrefix(machineType, "a2-ultragpu-") ||
					strings.HasPrefix(machineType, "a3-highgpu-8g") ||
					strings.HasPrefix(machineType, "a3-megagpu-") ||
					strings.HasPrefix(machineType, "a3-ultragpu-") ||
					strings.HasPrefix(machineType, "a4-highgpu-") {
					inv.nvswitchCount = 6
				}
			}
		}
	}
	return inv
}

func manifestRequiresNVSwitch(manifest *types.CheckpointManifest) (int, string) {
	if manifest == nil {
		return 0, ""
	}
	seen := make(map[string]bool)
	recordIfNVSwitch := func(p string) {
		clean := strings.TrimSpace(p)
		if strings.Contains(strings.ToLower(clean), "nvidia-nvswitch") {
			seen[clean] = true
		}
	}
	for _, p := range manifest.Overlay.BindMountDests {
		recordIfNVSwitch(p)
	}
	for _, p := range manifest.Overlay.ExternalPaths {
		recordIfNVSwitch(p)
	}
	for _, p := range manifest.CRIUDump.External {
		recordIfNVSwitch(p)
	}
	for k, v := range manifest.CRIUDump.ExtMnt {
		recordIfNVSwitch(k)
		recordIfNVSwitch(v)
	}
	for _, p := range manifest.CUDA.DevicePaths {
		recordIfNVSwitch(p)
	}
	if len(seen) == 0 {
		return 0, ""
	}
	paths := make([]string, 0, len(seen))
	for p := range seen {
		paths = append(paths, p)
	}
	slices.Sort(paths)
	return len(paths), strings.Join(paths, ",")
}

func summarizeGPUModelsForCompat(devices []compat.GPUDevice) (string, map[string]int, bool) {
	if len(devices) == 0 {
		return "", nil, false
	}
	counts := make(map[string]int, len(devices))
	for _, d := range devices {
		name := strings.TrimSpace(d.ProductName)
		if name == "" {
			return "", nil, false
		}
		counts[name]++
	}
	names := make([]string, 0, len(counts))
	for name := range counts {
		names = append(names, name)
	}
	slices.Sort(names)
	parts := make([]string, len(names))
	for i, name := range names {
		parts[i] = fmt.Sprintf("%s x%d", name, counts[name])
	}
	return strings.Join(parts, ", "), counts, true
}

func isGPUModelOrNVSwitchIncompatibleError(err error) bool {
	if err == nil {
		return false
	}
	var incompatErr *compat.IncompatibleError
	if errors.As(err, &incompatErr) {
		for _, m := range incompatErr.Mismatches {
			chk := strings.ToLower(strings.TrimSpace(string(m.Check)))
			if m.Check == compat.CheckGPUModel || chk == "nvswitch" ||
				(m.Check == compat.CheckMount && strings.Contains(strings.ToLower(m.Source), "nvidia-nvswitch")) {
				return true
			}
		}
	}
	msg := strings.ToLower(err.Error())
	return strings.Contains(msg, "gpu-model") || strings.Contains(msg, "gpu model") || strings.Contains(msg, "nvswitch")
}

// preflightRemoteManifestCompatibility fetches and HMAC-verifies only the ~4 KiB
// manifest.yaml from GCS and validates host-level CPU arch/features, kernel, total RAM,
// GPU model/count, NVSwitch topology, and NVIDIA driver compatibility BEFORE any 64 MiB
// chunks are downloaded by Step 2d pre-staging, LiveTail, or restorePodOnce.
func (a *HibernautAgent) preflightRemoteManifestCompatibility(ctx context.Context, gcsClient *gcsstore.Client, snapshotID string) error {
	return a.preflightRemoteManifestCompatibilityForPod(ctx, nil, gcsClient, snapshotID, "trainer")
}

func (a *HibernautAgent) preflightRemoteManifestCompatibilityForPod(ctx context.Context, pod *corev1.Pod, gcsClient *gcsstore.Client, snapshotID, containerName string) error {
	return a.preflightRemoteManifestCompatibilityForPodWithSM(ctx, pod, nil, gcsClient, snapshotID, containerName)
}

func (a *HibernautAgent) preflightRemoteManifestCompatibilityForPodWithSM(ctx context.Context, pod *corev1.Pod, sm *unstructured.Unstructured, gcsClient *gcsstore.Client, snapshotID, containerName string) error {
	snapshotID = strings.TrimSpace(snapshotID)
	if gcsClient == nil || snapshotID == "" {
		return nil
	}
	skipCompat := a != nil && a.cfg != nil && a.cfg.Restore.SkipCompatCheck
	if skipCompat && pod == nil {
		return nil
	}
	if strings.TrimSpace(containerName) == "" {
		containerName = "trainer"
	}

	pCtx := ctx
	var cancel context.CancelFunc
	if pCtx == nil {
		pCtx, cancel = context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
	} else {
		pCtx, cancel = context.WithTimeout(pCtx, 5*time.Second)
		defer cancel()
	}

	manifestBytes, mErr := gcsClient.DownloadManifestBytes(pCtx, snapshotID, containerName)
	if mErr != nil && errors.Is(mErr, gcsstore.ErrManifestNotFound) && a != nil && a.gcsClient != nil && gcsClient.Bucket != a.gcsClient.Bucket {
		manifestBytes, mErr = a.clientForPodAndBucket(pod, a.gcsClient.Bucket).DownloadManifestBytes(pCtx, snapshotID, containerName)
	}
	if mErr != nil {
		return mErr
	}
	parsedManifest, pErr := types.ParseManifest(manifestBytes)
	if pErr != nil {
		return fmt.Errorf("parse remote checkpoint manifest %s: %w", snapshotID, pErr)
	}
	if pod != nil {
		if secErr := a.verifyManifestSecurityFingerprintWithSM(pod, parsedManifest, sm); secErr != nil {
			return secErr
		}
		if parsedManifest.Gang != nil && isGangPod(pod) {
			if gateErr := validateGangGateSHA256(parsedManifest.Gang, workload.PodRequestsGPUs(pod), a.multiNodeRayActive(), localGateLibrarySHA256Fn()); gateErr != nil {
				return gateErr
			}
		}
	}
	if skipCompat {
		return nil
	}

	sourceEnv := parsedManifest.CompatEnvironment()
	var hostKernel string
	if a != nil && a.cfg != nil {
		hostKernel = a.cfg.HostKernelVersion
	}
	var targetMemLimit string
	if hostMemTotal, ok := readHostMemTotalBytes(); ok && hostMemTotal > 0 {
		targetMemLimit = strconv.FormatInt(hostMemTotal, 10)
	}
	var hostCPUFeatures []string
	if readHostCPUFeaturesFn != nil {
		hostCPUFeatures = readHostCPUFeaturesFn()
	}
	hostArch := runtime.GOARCH
	if hostCPUArchFn != nil {
		if arch := strings.TrimSpace(hostCPUArchFn()); arch != "" {
			hostArch = arch
		}
	}

	preflightTarget := compat.Environment{
		CPUArch:       hostArch,
		CPUFeatures:   hostCPUFeatures,
		KernelVersion: hostKernel,
		MemoryLimit:   targetMemLimit,
	}
	mismatches := compat.Compare(compat.GatePreflight, sourceEnv, preflightTarget)

	if pod != nil {
		if ipErr := criu.CheckInetRemapCompatibility(compat.GatePreflight, parsedManifest, pod.Status.PodIP, podStatusIPs(pod)); ipErr != nil {
			var ipIncompat *compat.IncompatibleError
			if errors.As(ipErr, &ipIncompat) {
				mismatches = append(mismatches, ipIncompat.Mismatches...)
			} else {
				if a != nil {
					a.log.Error(ipErr, "Preflight IP remap compatibility check returned untyped error; recording pod-ip-stack mismatch",
						"pod", pod.Namespace+"/"+pod.Name, "snapshotID", snapshotID)
				}
				targetDesc := strings.Join(podStatusIPs(pod), ",")
				if targetDesc == "" {
					targetDesc = cmp.Or(strings.TrimSpace(pod.Status.PodIP), "unspecified")
				}
				mismatches = append(mismatches, compat.Mismatch{
					Check:  criu.CheckPodIPStack,
					Source: ipErr.Error(),
					Target: targetDesc,
				})
			}
		}
	}

	if parsedManifest.CuInterpose != nil {
		if localHashes, _, ok := a.getLocalCuInterposeHashes(); ok {
			mismatches = append(mismatches, executor.CompareCuInterposeManifestHashes(parsedManifest, localHashes)...)
		}
	}

	if !parsedManifest.CUDA.IsEmpty() || len(sourceEnv.GPUDevices) > 0 {
		srcCount := len(sourceEnv.GPUDevices)
		if srcCount == 0 {
			srcCount = len(parsedManifest.CUDA.SourceGPUUUIDs)
		}
		if a.isCPUNodeClass() {
			wantGPUs := srcCount
			if wantGPUs <= 0 {
				wantGPUs = 1
			}
			mismatches = append(mismatches, compat.Mismatch{
				Check:  compat.CheckGPUCount,
				Source: strconv.Itoa(wantGPUs),
				Target: "0",
			})
		} else {
			for _, srcDev := range sourceEnv.GPUDevices {
				if mName := strings.TrimSpace(srcDev.ProductName); mName != "" && !isKnownNVIDIAGPUProductName(mName) {
					podKey := ""
					if pod != nil {
						podKey = pod.Namespace + "/" + pod.Name
					}
					a.emitUnrecognizedAcceleratorWarningOnce(pCtx, pod, nil, "manifest-model|"+podKey+"|"+mName,
						fmt.Sprintf("Checkpoint manifest %s records unrecognized GPU model %q during preflight compatibility evaluation", snapshotID, mName))
				}
			}
			inv := a.probeHostNVIDIAInventory(pCtx)
			if pod != nil {
				if podGPUs := int(workload.PodGPUCount(pod)); podGPUs > 0 && srcCount > 0 && podGPUs != srcCount {
					mismatches = append(mismatches, compat.Mismatch{
						Check:  compat.CheckGPUCount,
						Source: strconv.Itoa(srcCount),
						Target: strconv.Itoa(podGPUs),
					})
				}
			}
			if inv.hasGPUInventory {
				if srcCount > 0 && len(inv.devices) < srcCount {
					mismatches = append(mismatches, compat.Mismatch{
						Check:  compat.CheckGPUCount,
						Source: strconv.Itoa(srcCount),
						Target: strconv.Itoa(len(inv.devices)),
					})
				}
				srcSummary, srcCounts, srcOK := summarizeGPUModelsForCompat(sourceEnv.GPUDevices)
				hostSummary, hostCounts, hostOK := summarizeGPUModelsForCompat(inv.devices)
				if srcOK && hostOK {
					modelCompat := true
					for model, need := range srcCounts {
						if hostCounts[model] < need {
							modelCompat = false
							break
						}
					}
					if !modelCompat {
						mismatches = append(mismatches, compat.Mismatch{
							Check:  compat.CheckGPUModel,
							Source: srcSummary,
							Target: hostSummary,
						})
					}
				}
			}
			if reqSw, swDesc := manifestRequiresNVSwitch(parsedManifest); reqSw > 0 && inv.hasNVSwitchInventory && inv.nvswitchCount < reqSw {
				mismatches = append(mismatches, compat.Mismatch{
					Check:  compat.Check("nvswitch"),
					Source: swDesc,
					Target: fmt.Sprintf("nvswitch x%d", inv.nvswitchCount),
				})
			}
			if inv.driverVersion != "" {
				if drvMinErr := compat.CheckMinimumDriverVersion(inv.driverVersion); drvMinErr != nil {
					var drvIncompat *compat.IncompatibleError
					if errors.As(drvMinErr, &drvIncompat) {
						mismatches = append(mismatches, drvIncompat.Mismatches...)
					}
				}
				if sourceEnv.DriverVersion != "" && sourceEnv.DriverVersion != inv.driverVersion {
					mismatches = append(mismatches, compat.Mismatch{
						Check:  compat.CheckDriverVersion,
						Source: sourceEnv.DriverVersion,
						Target: inv.driverVersion,
					})
				}
			}
		}
	}

	if len(mismatches) > 0 {
		return compat.NewIncompatibleError(compat.GatePreflight, mismatches)
	}
	if pod != nil {
		if err := a.verifyManifestCompatibilityWithSM(pCtx, pod, parsedManifest, false, sm); err != nil {
			return err
		}
	}
	return nil
}

func (a *HibernautAgent) checkPendingRemotePreflight(ctx context.Context, pod *corev1.Pod, gcsClient *gcsstore.Client, snapshotID, containerName, stage string) bool {
	if a == nil || gcsClient == nil || strings.TrimSpace(snapshotID) == "" {
		return true
	}
	podKey := ""
	if pod != nil {
		podKey = cmp.Or(strings.TrimSpace(string(pod.UID)), pod.Namespace+"/"+pod.Name)
	}
	cacheKey := podKey + "|" + strings.TrimSpace(snapshotID) + "|" + stage
	a.mu.Lock()
	if a.loggedPreflightRejects != nil {
		if rejectedAt, seen := a.loggedPreflightRejects[cacheKey]; seen && time.Since(rejectedAt) < 5*time.Minute {
			a.mu.Unlock()
			return false
		}
	}
	a.mu.Unlock()

	err := a.preflightRemoteManifestCompatibilityForPod(ctx, pod, gcsClient, snapshotID, containerName)
	if err == nil {
		return true
	}
	if errors.Is(err, gcsstore.ErrManifestNotFound) {
		a.log.V(1).Info("Deferring background chunk download until manifest.yaml is available in GCS",
			"stage", stage, "snapshotID", snapshotID)
		return false
	}
	if isIncompatibleOrStuckRestoreError(err) || strings.Contains(strings.ToLower(err.Error()), "hmac") {
		a.mu.Lock()
		if a.loggedPreflightRejects == nil {
			a.loggedPreflightRejects = make(map[string]time.Time)
		}
		if len(a.loggedPreflightRejects) > 256 {
			clear(a.loggedPreflightRejects)
		}
		a.loggedPreflightRejects[cacheKey] = time.Now()
		a.mu.Unlock()
	}
	podName := ""
	if pod != nil {
		podName = pod.Name
	}
	a.log.Info("Skipping chunk pre-staging / LiveTail: remote manifest preflight failed on this node",
		"stage", stage,
		"pod", podName,
		"snapshotID", snapshotID,
		"reason", err.Error(),
	)
	return false
}

func (a *HibernautAgent) prestageSnapshotAsync(pod *corev1.Pod, contentUID, bucket, containerName string) {
	if a.gcsClient == nil || pod == nil || strings.TrimSpace(contentUID) == "" {
		return
	}
	if !a.hasBackgroundStagingHeadroom(pod, contentUID) {
		return
	}
	key := downloadKey(contentUID, containerName)
	a.dlMu.Lock()
	if a.activePrestages == nil {
		a.activePrestages = make(map[string]bool)
	}
	if a.prestagedStats == nil {
		a.prestagedStats = make(map[string]prestagedDownloadInfo)
	}
	if a.activePrestages[key] {
		a.dlMu.Unlock()
		return
	}
	if _, already := a.prestagedStats[key]; already {
		a.dlMu.Unlock()
		return
	}
	a.activePrestages[key] = true
	a.dlMu.Unlock()

	defer func() {
		a.dlMu.Lock()
		delete(a.activePrestages, key)
		a.dlMu.Unlock()
	}()

	prestageTimeoutSec := parsePositiveIntEnv("HIBERNAUT_RESTORE_QUEUE_TIMEOUT_SECONDS", 1800)
	prestageCtx, cancelPrestage := context.WithTimeout(context.Background(), time.Duration(prestageTimeoutSec)*time.Second)
	defer cancelPrestage()

	// Run ~4 KiB remote manifest compatibility preflight BEFORE acquiring a restore
	// slot or downloading any 64 MiB chunks!
	if !a.checkPendingRemotePreflight(prestageCtx, pod, a.clientForPodAndBucket(pod, bucket), contentUID, containerName, "prestage") {
		return
	}

	a.log.Info("Pre-staging GCS snapshot on scheduled node while replacement pod is Pending (Step 2d)",
		"pod", pod.Name,
		"contentUID", contentUID,
		"bucket", cmp.Or(bucket, a.gcsClient.Bucket),
	)

	releaseSlot, slotErr := a.waitForRestoreSlot(prestageCtx, pod, contentUID)
	if slotErr != nil {
		a.log.V(1).Info("Background pre-stage slot wait aborted cleanly", "pod", pod.Name, "contentUID", contentUID, "error", slotErr)
		return
	}
	defer releaseSlot()

	stats, usedBucket, _, err := a.downloadSnapshotShared(prestageCtx, pod, bucket, contentUID, containerName)
	if err != nil {
		a.log.V(1).Info("Background pre-stage download did not complete; restorePodOnce will retry", "pod", pod.Name, "contentUID", contentUID, "error", err)
		return
	}
	if stats.TotalBytes > 0 {
		a.dlMu.Lock()
		a.prestagedStats[key] = prestagedDownloadInfo{
			stats:      stats,
			usedBucket: usedBucket,
		}
		a.dlMu.Unlock()
	}
}

func (a *HibernautAgent) deleteSnapshotFromBuckets(ctx context.Context, podNamespace, snapID string, buckets ...string) (gcsstore.DeleteStats, error) {
	var total gcsstore.DeleteStats
	if a == nil || a.gcsClient == nil || strings.TrimSpace(snapID) == "" {
		return total, nil
	}
	seen := make(map[string]bool)
	owned := a.ownedBuckets()
	ownedPrimary := strings.TrimSpace(a.gcsClient.Bucket)
	ownedLocal := strings.TrimSpace(a.localBucket)
	candidates := append([]string{}, buckets...)
	if ownedLocal != "" {
		candidates = append(candidates, ownedLocal)
	}
	if ownedPrimary != "" {
		candidates = append(candidates, ownedPrimary)
	}
	var firstErr error
	for _, b := range candidates {
		b = strings.TrimSpace(b)
		if b == "" || seen[b] {
			continue
		}
		seen[b] = true
		if !owned[b] {
			a.log.Info("Skipping snapshot deletion in non-owned or read-only peer bucket",
				"bucket", b,
				"snapshotID", snapID,
			)
			continue
		}
		st, err := a.gcsClient.WithBucket(b).WithNamespace(podNamespace).DeleteSnapshot(ctx, snapID, a.log)
		if err != nil {
			if firstErr == nil {
				firstErr = err
			}
			continue
		}
		total.DeletedObjects += st.DeletedObjects
		total.ReclaimedBytes += st.ReclaimedBytes
	}
	return total, firstErr
}

type agentExpiredSnapshotRef struct {
	id     string
	bucket string
}

func (a *HibernautAgent) enqueueExpiredSnapshotsDeleteAsync(pod *corev1.Pod, refs []agentExpiredSnapshotRef) {
	if a == nil || a.gcsClient == nil || len(refs) == 0 {
		return
	}
	if shouldDeferCommittedGangSnapshotDelete(pod, nil) {
		a.log.Info("Deferring expired committed gang snapshot deletion to controller GC",
			"pod", pod.Name, "count", len(refs))
		return
	}
	seen := make(map[string]bool, len(refs))
	deduped := make([]agentExpiredSnapshotRef, 0, len(refs))
	for _, r := range refs {
		id := strings.TrimSpace(r.id)
		if id == "" || seen[id] {
			continue
		}
		seen[id] = true
		deduped = append(deduped, agentExpiredSnapshotRef{
			id:     id,
			bucket: strings.TrimSpace(r.bucket),
		})
	}
	if len(deduped) == 0 {
		return
	}
	var podCopy *corev1.Pod
	if pod != nil {
		podCopy = pod.DeepCopy()
	}
	a.bgDeleteWG.Add(1)
	go func() {
		defer a.bgDeleteWG.Done()
		bgCtx, cancel := context.WithTimeout(context.Background(), 3*time.Minute)
		defer cancel()

		podNS := ""
		if podCopy != nil {
			podNS = podCopy.Namespace
		}
		target, hasTarget := resolvePodMigrationTarget(podCopy)

		var deletedCount int64
		var totalObjects int
		var totalBytes int64
		var deletedIDs []string
		for _, ref := range deduped {
			if hasTarget && target.HibernautName != "" && a.dynClient != nil {
				fetched, gErr := a.dynClient.Resource(hibernautGVR).Namespace(podNS).Get(bgCtx, target.HibernautName, metav1.GetOptions{})
				if gErr != nil && !apierrors.IsNotFound(gErr) {
					a.log.Error(gErr, "Skipping expired snapshot deletion because Hibernaut CR lookup failed (fail-closed)",
						"expiredSnapshotID", ref.id, "hibernaut", target.HibernautName)
					continue
				}
				if fetched != nil {
					if shouldDeferCommittedGangSnapshotDelete(podCopy, fetched) {
						a.log.Info("Deferring expired committed gang snapshot deletion to controller GC",
							"expiredSnapshotID", ref.id, "hibernaut", target.HibernautName)
						continue
					}
					now := time.Now()
					lastID, _, _ := unstructured.NestedString(fetched.Object, "status", "lastSnapshotID")
					prevID, _, _ := unstructured.NestedString(fetched.Object, "status", "previousSnapshotID")
					if strings.TrimSpace(lastID) == ref.id || strings.TrimSpace(prevID) == ref.id {
						continue
					}
					if isAgentSnapshotActivelyRestoring(fetched, ref.id, now) {
						a.log.Info("Skipping expired snapshot deletion because snapshot has an active restore lease",
							"expiredSnapshotID", ref.id, "hibernaut", target.HibernautName)
						continue
					}
				}
			}
			delStats, err := a.deleteSnapshotFromBuckets(bgCtx, podNS, ref.id, ref.bucket)
			if err != nil {
				a.log.Error(err, "Failed to delete maxSnapshotAge-expired snapshot from object storage (controller orphan GC will retry)",
					"expiredSnapshotID", ref.id)
				continue
			}
			deletedCount++
			totalObjects += delStats.DeletedObjects
			totalBytes += delStats.ReclaimedBytes
			deletedIDs = append(deletedIDs, ref.id)
		}

		if deletedCount == 0 || !hasTarget || target.HibernautName == "" || a.dynClient == nil {
			return
		}
		gcNote := fmt.Sprintf("[GC: deleted %d expired snapshot(s) %s (%d objects, %.1f MiB)]",
			deletedCount, strings.Join(deletedIDs, ","), totalObjects, float64(totalBytes)/(1024*1024))
		a.recordAgentSnapshotGCStats(bgCtx, podCopy, target.HibernautName, deletedIDs, totalObjects, totalBytes, gcNote)
	}()
}

// recordAgentSnapshotGCStats updates status.gcDeletedSnapshots, status.gcReclaimedBytes, and
// status.message after background snapshot deletion without calling ActionClaimRestoreTarget
// (which would fail 403 after disownAndDeletePod or re-claim status.targetNode onto a
// Failed / Suspended / Migrating (ColdRestart) CR) and without resetting lastTransitionTime.
func clampAgentAddInt64(a, b int64) int64 {
	if b <= 0 {
		return a
	}
	if a > math.MaxInt64-b {
		return math.MaxInt64
	}
	return a + b
}

func truncateAgentUTF8Bytes(s string, maxBytes int) string {
	if maxBytes <= 0 {
		return ""
	}
	if len(s) <= maxBytes {
		return s
	}
	s = s[:maxBytes]
	for len(s) > 0 && !utf8.ValidString(s) {
		s = s[:len(s)-1]
	}
	return s
}

func appendBoundedAgentStatusMessage(curMsg, note string, maxBytes int) string {
	note = strings.TrimSpace(note)
	if note == "" {
		return truncateAgentUTF8Bytes(curMsg, maxBytes)
	}
	if maxBytes <= 0 {
		maxBytes = 4096
	}
	note = truncateAgentUTF8Bytes(note, maxBytes)
	if curMsg == "" {
		return note
	}
	if len(curMsg)+1+len(note) <= maxBytes {
		return curMsg + " " + note
	}
	budget := maxBytes - 1 - len(note)
	if budget <= 0 {
		return note
	}
	prefix := strings.TrimRight(truncateAgentUTF8Bytes(curMsg, budget), " ")
	if prefix == "" {
		return note
	}
	return prefix + " " + note
}
