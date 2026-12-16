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

	snapshotruntime "github.com/ai-dynamo/snapshot/agent/pkg/runtime"
	"github.com/gke-labs/hibernaut/pkg/metrics"
	"github.com/gke-labs/hibernaut/pkg/workload"
)

const runtimeInfoCheckTimeout = 2 * time.Second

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
	checkCtx, cancel := context.WithTimeout(baseCtx, runtimeInfoCheckTimeout)
	defer cancel()
	rtName, err := infoRT.ResolveContainerRuntimeName(checkCtx, containerID)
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
