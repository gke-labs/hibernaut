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
	"errors"
	"fmt"
	"strings"
	"time"

	corev1 "k8s.io/api/core/v1"
	"k8s.io/client-go/tools/cache"

	snapshotruntime "github.com/ai-dynamo/snapshot/agent/pkg/runtime"
	"github.com/gke-labs/hibernaut/pkg/metrics"
	"github.com/gke-labs/hibernaut/pkg/workload"
)

const (
	runtimeInfoCheckTimeout       = 2 * time.Second
	runtimeInfoCaptureTotalBudget = 4 * time.Second
	runtimeInfoWarmTimeout        = 500 * time.Millisecond
	runtimeNameCacheMaxEntries    = 512
	runtimeWarmMaxConcurrency     = 4
)

var runtimeWarmRetryDelay = 10 * time.Second

var runtimeInfoRetryBackoffs = []time.Duration{
	250 * time.Millisecond,
	500 * time.Millisecond,
	1000 * time.Millisecond,
}

type unsupportedRuntimeError struct {
	reason string
}

func (e *unsupportedRuntimeError) Error() string {
	return e.reason
}

func isUnsupportedRuntimeError(err error) bool {
	var target *unsupportedRuntimeError
	return errors.As(err, &target)
}

type securityFingerprintMismatchError struct {
	snapshotID string
	sourceFP   string
	targetFP   string
}

func (e *securityFingerprintMismatchError) Error() string {
	srcShort := e.sourceFP
	if len(srcShort) > 12 {
		srcShort = srcShort[:12]
	}
	dstShort := e.targetFP
	if len(dstShort) > 12 {
		dstShort = dstShort[:12]
	}
	return fmt.Sprintf("refused warm restore of snapshot %s: Pod securityFingerprint mismatch (source=%s target=%s)", e.snapshotID, srcShort, dstShort)
}

func isSecurityFingerprintMismatchError(err error) bool {
	var target *securityFingerprintMismatchError
	return errors.As(err, &target)
}

func classifyRuntimeNameForMetric(rtName string) string {
	low := strings.ToLower(strings.TrimSpace(rtName))
	switch {
	case low == "":
		return "empty"
	case strings.Contains(low, "runsc") || strings.Contains(low, "gvisor"):
		return "runsc"
	case strings.Contains(low, "kata"):
		return "kata"
	case strings.Contains(low, "firecracker"):
		return "firecracker"
	case strings.Contains(low, "nvidia"):
		return "nvidia"
	default:
		return "other"
	}
}

func (a *HibernautAgent) recordRuntimeInfoError(outcome string) {
	metrics.Default().RecordRuntimeInfoError(outcome)
	if a != nil && a.metrics != nil && a.metrics != metrics.Default() {
		a.metrics.RecordRuntimeInfoError(outcome)
	}
}

func (a *HibernautAgent) recordRuntimeNameRefused(rtName string) {
	cat := classifyRuntimeNameForMetric(rtName)
	metrics.Default().RecordRuntimeNameRefused(cat)
	if a != nil && a.metrics != nil && a.metrics != metrics.Default() {
		a.metrics.RecordRuntimeNameRefused(cat)
	}
}

// verifyContainerRuntimeAllowed verifies both the Pod spec.runtimeClassName allowlist
// and (when the configured Runtime exposes container.Info via ContainerRuntimeNameRuntime)
// that containerd's Runtime.Name equals io.containerd.runc.v2.
//
// On transient runtime inspection errors:
//   - If spec.runtimeClassName is a non-empty custom entry from the opt-in allowlist,
//     fail closed (refuse capture/restore) because an aliased runtime shim cannot be
//     confirmed safe.
//   - Otherwise (unset, "", or "runc"), emit a warning metric and fall back to the
//     spec.runtimeClassName allowlist result.
func (a *HibernautAgent) verifyContainerRuntimeAllowed(ctx context.Context, pod *corev1.Pod, containerID, phase string) (bool, string) {
	if err := a.verifyContainerRuntimeAllowedWithErr(ctx, pod, containerID, phase); err != nil {
		return false, err.Error()
	}
	return true, ""
}

// verifyContainerRuntimeAllowedWithErr returns *unsupportedRuntimeError when the Pod's
// runtimeClassName is disallowed, the runtime backend cannot verify Runtime.Name for an
// opt-in custom runtimeClassName, or containerd reports a Runtime.Name other than
// io.containerd.runc.v2. On a transient container.Info() error or timeout for a custom
// runtimeClassName, it returns a regular (non-unsupportedRuntimeError) error so restore
// fails closed on this node while remaining eligible for retry/rescheduling.
func (a *HibernautAgent) verifyContainerRuntimeAllowedWithErr(ctx context.Context, pod *corev1.Pod, containerID, phase string) error {
	if pod == nil {
		return errors.New("pod is nil")
	}
	allowed := a.effectiveAllowedRuntimeClasses()
	if unsup, reason := workload.PodHasUnsupportedRuntimeClass(pod, allowed); unsup {
		a.emitUnsupportedPodWarningEventOnce(pod, workload.EventReasonRuntimeClassUnsupported, reason)
		return &unsupportedRuntimeError{reason: reason}
	}
	isCustom := workload.IsCustomAllowedRuntimeClass(pod.Spec.RuntimeClassName, allowed)
	if a == nil || a.rt == nil {
		if isCustom {
			a.recordRuntimeInfoError("custom_fail_closed")
			msg := fmt.Sprintf("Refused Hibernaut %s for pod %s/%s: container runtime handle unavailable to verify Runtime.Name for custom runtimeClassName %q", phase, pod.Namespace, pod.Name, strings.TrimSpace(*pod.Spec.RuntimeClassName))
			a.emitUnsupportedPodWarningEventOnce(pod, workload.EventReasonRuntimeClassUnsupported, msg)
			return &unsupportedRuntimeError{reason: msg}
		}
		return nil
	}
	infoRT, ok := a.rt.(snapshotruntime.ContainerRuntimeNameRuntime)
	if !ok {
		if isCustom {
			a.recordRuntimeInfoError("custom_fail_closed")
			msg := fmt.Sprintf("Refused Hibernaut %s for pod %s/%s: runtime backend does not expose container.Info() to verify Runtime.Name for custom runtimeClassName %q", phase, pod.Namespace, pod.Name, strings.TrimSpace(*pod.Spec.RuntimeClassName))
			a.log.Info(msg, "pod", pod.Name, "namespace", pod.Namespace, "phase", phase)
			a.emitUnsupportedPodWarningEventOnce(pod, workload.EventReasonRuntimeClassUnsupported, msg)
			return &unsupportedRuntimeError{reason: msg}
		}
		return nil
	}
	baseCtx := ctx
	if baseCtx == nil {
		baseCtx = context.Background()
	}
	if phase == "capture" {
		var cancelCapture context.CancelFunc
		baseCtx, cancelCapture = context.WithTimeout(baseCtx, runtimeInfoCaptureTotalBudget)
		defer cancelCapture()
	}
	rtName, err := a.resolveContainerRuntimeNameCached(baseCtx, infoRT, containerID)
	if err != nil {
		if isCustom {
			a.recordRuntimeInfoError("custom_fail_closed")
			msg := fmt.Sprintf("Refused Hibernaut %s for pod %s/%s: failed to inspect containerd Runtime.Name for custom runtimeClassName %q (%v)", phase, pod.Namespace, pod.Name, strings.TrimSpace(*pod.Spec.RuntimeClassName), err)
			a.log.Info(msg, "pod", pod.Name, "namespace", pod.Namespace, "phase", phase, "error", err)
			a.emitUnsupportedPodWarningEventOnce(pod, workload.EventReasonRuntimeClassUnsupported, msg)
			return fmt.Errorf("Refused Hibernaut %s for pod %s/%s: failed to inspect containerd Runtime.Name for custom runtimeClassName %q: %w", phase, pod.Namespace, pod.Name, strings.TrimSpace(*pod.Spec.RuntimeClassName), err)
		}
		a.recordRuntimeInfoError("fallback_allowlist")
		a.log.Info("WARNING: Failed to inspect containerd Runtime.Name; falling back to default runtimeClassName allowlist",
			"pod", pod.Name,
			"namespace", pod.Namespace,
			"phase", phase,
			"containerID", containerID,
			"error", err,
		)
		return nil
	}
	if strings.TrimSpace(rtName) != snapshotruntime.ExpectedContainerdRuntimeName {
		a.recordRuntimeNameRefused(rtName)
		msg := fmt.Sprintf("Refused Hibernaut %s for pod %s/%s: containerd Runtime.Name=%q is unsupported (only %q is supported)", phase, pod.Namespace, pod.Name, strings.TrimSpace(rtName), snapshotruntime.ExpectedContainerdRuntimeName)
		a.log.Info(msg, "pod", pod.Name, "namespace", pod.Namespace, "phase", phase, "runtimeName", strings.TrimSpace(rtName))
		a.emitUnsupportedPodWarningEventOnce(pod, workload.EventReasonRuntimeClassUnsupported, msg)
		return &unsupportedRuntimeError{reason: msg}
	}
	return nil
}

func (a *HibernautAgent) resolveContainerRuntimeNameCached(
	baseCtx context.Context,
	infoRT snapshotruntime.ContainerRuntimeNameRuntime,
	containerID string,
) (string, error) {
	key := snapshotruntime.StripCRIScheme(strings.TrimSpace(containerID))
	if a != nil && key != "" {
		a.runtimeNameCacheMu.Lock()
		cached, ok := a.runtimeNameCache[key]
		a.runtimeNameCacheMu.Unlock()
		if ok && cached != "" {
			return cached, nil
		}
	}
	var (
		rtName string
		err    error
	)
	for attempt := 0; attempt <= len(runtimeInfoRetryBackoffs); attempt++ {
		if attempt > 0 {
			if sleepErr := sleepAgentWithContext(baseCtx, runtimeInfoRetryBackoffs[attempt-1]); sleepErr != nil {
				if err != nil {
					return "", err
				}
				return "", sleepErr
			}
		}
		if baseCtx.Err() != nil {
			if err != nil {
				return "", err
			}
			return "", baseCtx.Err()
		}
		checkCtx, cancel := context.WithTimeout(baseCtx, runtimeInfoCheckTimeout)
		rtName, err = infoRT.ResolveContainerRuntimeName(checkCtx, containerID)
		cancel()
		if err == nil {
			trimmed := strings.TrimSpace(rtName)
			if a != nil && key != "" && trimmed != "" {
				a.runtimeNameCacheMu.Lock()
				if a.runtimeNameCache == nil {
					a.runtimeNameCache = make(map[string]string)
				} else if len(a.runtimeNameCache) >= runtimeNameCacheMaxEntries {
					clear(a.runtimeNameCache)
				}
				a.runtimeNameCache[key] = trimmed
				a.runtimeNameCacheMu.Unlock()
			}
			return rtName, nil
		}
	}
	return "", err
}

// warmPodRuntimeNameCache performs a single bounded, non-retrying container.Info lookup for
// an uncached running container so the capture hot path hits the in-memory runtimeNameCache.
func (a *HibernautAgent) warmPodRuntimeNameCache(ctx context.Context, pod *corev1.Pod, containerName string) {
	if a == nil || a.rt == nil || pod == nil || pod.DeletionTimestamp != nil || pod.Status.Phase != corev1.PodRunning {
		return
	}
	infoRT, ok := a.rt.(snapshotruntime.ContainerRuntimeNameRuntime)
	if !ok {
		return
	}
	containerID := ""
	for i := range pod.Status.ContainerStatuses {
		cs := &pod.Status.ContainerStatuses[i]
		if (containerName == "" || cs.Name == containerName) && cs.State.Running != nil && strings.TrimSpace(cs.ContainerID) != "" {
			containerID = strings.TrimSpace(cs.ContainerID)
			break
		}
	}
	key := snapshotruntime.StripCRIScheme(containerID)
	if key == "" {
		return
	}
	a.runtimeNameCacheMu.Lock()
	cached := a.runtimeNameCache[key]
	a.runtimeNameCacheMu.Unlock()
	if cached != "" {
		return
	}
	if ctx == nil {
		ctx = context.Background()
	}
	warmCtx, cancel := context.WithTimeout(ctx, runtimeInfoWarmTimeout)
	rtName, err := infoRT.ResolveContainerRuntimeName(warmCtx, containerID)
	cancel()
	if err != nil {
		return
	}
	trimmed := strings.TrimSpace(rtName)
	if trimmed == "" {
		return
	}
	a.runtimeNameCacheMu.Lock()
	if a.runtimeNameCache == nil {
		a.runtimeNameCache = make(map[string]string)
	} else if len(a.runtimeNameCache) >= runtimeNameCacheMaxEntries {
		clear(a.runtimeNameCache)
	}
	a.runtimeNameCache[key] = trimmed
	a.runtimeNameCacheMu.Unlock()
}

// warmPodRuntimeNameCacheAsync schedules a bounded, deduplicated, non-blocking
// container.Info lookup keyed by container ID so a slow or hung containerd call
// never stalls pollLoop. It never replaces the authoritative capture/restore check.
func (a *HibernautAgent) warmPodRuntimeNameCacheAsync(ctx context.Context, pod *corev1.Pod, containerName string) {
	if a == nil || a.rt == nil || pod == nil || pod.DeletionTimestamp != nil || pod.Status.Phase != corev1.PodRunning || a.agentShuttingDown.Load() {
		return
	}
	if ctx == nil {
		ctx = context.Background()
	}
	if ctx.Err() != nil {
		return
	}
	a.mu.Lock()
	preempting := !a.preemptionDetectedAt.IsZero()
	a.mu.Unlock()
	if preempting {
		return
	}
	infoRT, ok := a.rt.(snapshotruntime.ContainerRuntimeNameRuntime)
	if !ok {
		return
	}
	containerID := ""
	for i := range pod.Status.ContainerStatuses {
		cs := &pod.Status.ContainerStatuses[i]
		if (containerName == "" || cs.Name == containerName) && cs.State.Running != nil && strings.TrimSpace(cs.ContainerID) != "" {
			containerID = strings.TrimSpace(cs.ContainerID)
			break
		}
	}
	key := snapshotruntime.StripCRIScheme(containerID)
	if key == "" {
		return
	}
	uid := strings.TrimSpace(string(pod.UID))
	now := a.flexNow()
	var cancelPrev context.CancelFunc
	a.runtimeNameCacheMu.Lock()
	if uid != "" {
		if prevCID := a.runtimeWarmPodCID[uid]; prevCID != "" && prevCID != key {
			delete(a.runtimeNameCache, prevCID)
			delete(a.runtimeWarmRetryAfter, prevCID)
			cancelPrev = a.runtimeWarmInFlight[prevCID]
		}
		if a.runtimeWarmPodCID == nil {
			a.runtimeWarmPodCID = make(map[string]string)
		} else if len(a.runtimeWarmPodCID) >= runtimeNameCacheMaxEntries {
			clear(a.runtimeWarmPodCID)
		}
		a.runtimeWarmPodCID[uid] = key
	}
	if a.runtimeNameCache[key] != "" {
		a.runtimeNameCacheMu.Unlock()
		if cancelPrev != nil {
			cancelPrev()
		}
		return
	}
	if _, inFlight := a.runtimeWarmInFlight[key]; inFlight {
		a.runtimeNameCacheMu.Unlock()
		if cancelPrev != nil {
			cancelPrev()
		}
		return
	}
	if retryAt, ok := a.runtimeWarmRetryAfter[key]; ok && now.Before(retryAt) {
		a.runtimeNameCacheMu.Unlock()
		if cancelPrev != nil {
			cancelPrev()
		}
		return
	}
	if len(a.runtimeWarmInFlight) >= runtimeWarmMaxConcurrency {
		a.runtimeNameCacheMu.Unlock()
		if cancelPrev != nil {
			cancelPrev()
		}
		return
	}
	warmCtx, cancel := context.WithTimeout(ctx, runtimeInfoWarmTimeout)
	if a.runtimeWarmInFlight == nil {
		a.runtimeWarmInFlight = make(map[string]context.CancelFunc)
	}
	a.runtimeWarmInFlight[key] = cancel
	a.runtimeWarmWG.Add(1)
	a.runtimeNameCacheMu.Unlock()
	if cancelPrev != nil {
		cancelPrev()
	}

	go func() {
		defer a.runtimeWarmWG.Done()
		rtName, err := infoRT.ResolveContainerRuntimeName(warmCtx, containerID)
		canceled := errors.Is(warmCtx.Err(), context.Canceled)
		cancel()
		trimmed := strings.TrimSpace(rtName)
		doneNow := a.flexNow()
		a.runtimeNameCacheMu.Lock()
		delete(a.runtimeWarmInFlight, key)
		stillCurrent := uid == "" || a.runtimeWarmPodCID[uid] == key
		if stillCurrent && !canceled {
			if err == nil && trimmed != "" {
				if a.runtimeNameCache == nil {
					a.runtimeNameCache = make(map[string]string)
				} else if len(a.runtimeNameCache) >= runtimeNameCacheMaxEntries {
					clear(a.runtimeNameCache)
				}
				a.runtimeNameCache[key] = trimmed
				delete(a.runtimeWarmRetryAfter, key)
			} else if !a.agentShuttingDown.Load() {
				if a.runtimeWarmRetryAfter == nil {
					a.runtimeWarmRetryAfter = make(map[string]time.Time)
				} else if len(a.runtimeWarmRetryAfter) >= runtimeNameCacheMaxEntries {
					clear(a.runtimeWarmRetryAfter)
				}
				a.runtimeWarmRetryAfter[key] = doneNow.Add(runtimeWarmRetryDelay)
			}
		}
		a.runtimeNameCacheMu.Unlock()
	}()
}

func (a *HibernautAgent) cancelAllRuntimeWarms() {
	if a == nil {
		return
	}
	var cancels []context.CancelFunc
	a.runtimeNameCacheMu.Lock()
	for _, fn := range a.runtimeWarmInFlight {
		if fn != nil {
			cancels = append(cancels, fn)
		}
	}
	a.runtimeNameCacheMu.Unlock()
	for _, fn := range cancels {
		fn()
	}
}

func (a *HibernautAgent) evictPodRuntimeNameCache(obj interface{}) {
	if a == nil || obj == nil {
		return
	}
	pod, ok := obj.(*corev1.Pod)
	if !ok {
		tombstone, isTombstone := obj.(cache.DeletedFinalStateUnknown)
		if !isTombstone {
			return
		}
		pod, ok = tombstone.Obj.(*corev1.Pod)
		if !ok || pod == nil {
			return
		}
	}
	uid := strings.TrimSpace(string(pod.UID))
	var cancels []context.CancelFunc
	a.runtimeNameCacheMu.Lock()
	evictKey := func(key string) {
		if key == "" {
			return
		}
		delete(a.runtimeNameCache, key)
		delete(a.runtimeWarmRetryAfter, key)
		if fn := a.runtimeWarmInFlight[key]; fn != nil {
			cancels = append(cancels, fn)
		}
	}
	if uid != "" {
		if prevCID := a.runtimeWarmPodCID[uid]; prevCID != "" {
			evictKey(prevCID)
		}
		delete(a.runtimeWarmPodCID, uid)
	}
	evict := func(statuses []corev1.ContainerStatus) {
		for i := range statuses {
			evictKey(snapshotruntime.StripCRIScheme(strings.TrimSpace(statuses[i].ContainerID)))
			if term := statuses[i].LastTerminationState.Terminated; term != nil {
				evictKey(snapshotruntime.StripCRIScheme(strings.TrimSpace(term.ContainerID)))
			}
		}
	}
	evict(pod.Status.ContainerStatuses)
	evict(pod.Status.InitContainerStatuses)
	evict(pod.Status.EphemeralContainerStatuses)
	a.runtimeNameCacheMu.Unlock()
	for _, fn := range cancels {
		fn()
	}
}
