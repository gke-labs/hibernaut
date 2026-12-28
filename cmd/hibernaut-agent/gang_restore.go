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

package main

import (
	"cmp"
	"context"
	"errors"
	"fmt"
	"maps"
	"net/http"
	"net/netip"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"

	"github.com/ai-dynamo/snapshot/agent/pkg/nsmount"
	"github.com/ai-dynamo/snapshot/agent/pkg/restoreproxy"
	"github.com/ai-dynamo/snapshot/agent/pkg/types"
	"github.com/ai-dynamo/snapshot/api/compat"
	"github.com/gke-labs/hibernaut/pkg/gang"
	"github.com/gke-labs/hibernaut/pkg/gang/dataplane"
	"github.com/gke-labs/hibernaut/pkg/gang/gate"
	"github.com/gke-labs/hibernaut/pkg/gcsstore"
)

type netipAddr = netip.Addr

const (
	checkNCCLGateSHA256           compat.Check = "nccl-gate-sha256"
	gangRestoreProxyCeilingMargin              = 30 * time.Second
)

var (
	errGangRestoreWaitTimeout    = errors.New("timed out waiting for gang peers to restore")
	errGangRestorePodTerminating = errors.New("restoring gang pod is terminating before resume open")
	errGangClaimFenced           = errors.New("gang claim is fenced before resume open")
	errGangOpenWithdrawn         = errors.New("gang open directive withdrawn before resume open")
	gangOpenReportRetryBudget    = 15 * time.Second
	gangOpenReportBaseDelay      = 200 * time.Millisecond
	gangRestoreReportBaseDelay   = 200 * time.Millisecond
	verifyProcessCmdInodeFn      = gate.VerifyProcessCmdInode
	setGangRouteMTUFn            = dataplane.SetRouteMTU
)

type gangRestoreSession struct {
	mgr                  *gangManager
	st                   *gangPodState
	pod                  *corev1.Pod
	containerName        string
	isShutdownHandoff    bool
	placeholderHostPID   int
	placeholderStartTime uint64
	proxyWaitStartedAt   time.Time
	manifest             *types.GangManifest
	cmdDev               uint64
	cmdIno               uint64
	routeMTU             int
	deferredResume       bool
	silentGPU            bool
	resumed              bool
	ackedClaimEpoch      atomic.Uint64
	closeOnce            sync.Once
}

func (s *gangRestoreSession) bindPlaceholderHostPID(pid int) {
	if s == nil || pid <= 1 {
		return
	}
	s.placeholderHostPID = pid
	s.placeholderStartTime = 0
	if readHostPIDStartTimeFn != nil {
		if st, ok := readHostPIDStartTimeFn(pid); ok {
			s.placeholderStartTime = st
		}
	}
}

func (s *gangRestoreSession) Close() {
	if s == nil {
		return
	}
	s.closeOnce.Do(func() {
		if s.st == nil {
			return
		}
		s.st.mu.Lock()
		s.st.restoreActive = false
		s.st.releaseCaptureRefLocked()
		s.st.mu.Unlock()
	})
}

func (s *gangRestoreSession) DeferredResume() bool {
	return s != nil && s.deferredResume
}

func isGangRestoreWaitTimeout(err error) bool {
	return errors.Is(err, errGangRestoreWaitTimeout)
}

func isGangUnchargedBarrierError(err error) bool {
	return errors.Is(err, errGangRestoreWaitTimeout) ||
		errors.Is(err, errGangRestorePodTerminating) ||
		errors.Is(err, errGangClaimFenced)
}

func isGangClaimFencedResponse(code int, resp gang.RPCResponse, err error) bool {
	if code != http.StatusConflict {
		return false
	}
	if strings.TrimSpace(resp.Error) == gang.ErrMsgClaimFenced {
		return true
	}
	return strings.TrimSpace(resp.Error) == "" && err != nil && strings.Contains(err.Error(), gang.ErrMsgClaimFenced)
}

func isGangNonRetryableRestoreError(err error) bool {
	if err == nil {
		return false
	}
	return isIncompatibleOrStuckRestoreError(err) ||
		isCuInterposeIncompatibleError(err) ||
		isSecurityFingerprintMismatchError(err) ||
		isUnsupportedRuntimeError(err)
}

func (a *HibernautAgent) classifyGangPostRestoreFailure(
	ctx context.Context,
	pod *corev1.Pod,
	containerName string,
	isShutdownHandoff bool,
	err error,
) (preemptActive, agentShutdown, countAttempt, keepPod bool) {
	uncharged := isGangUnchargedBarrierError(err)
	preemptActive, agentShutdown, countAttempt, keepPod = a.classifyRestoreFailure(ctx, pod, containerName, isShutdownHandoff, err, false)
	if uncharged {
		countAttempt = false
	}
	return preemptActive, agentShutdown, countAttempt && !uncharged, keepPod
}

func (a *HibernautAgent) handlePreRestoreFailureWithGang(
	ctx context.Context,
	pod *corev1.Pod,
	containerID, contentUID, containerName, duration string,
	rawErr, failErr error,
	preemptActive, countAttempt, agentShutdown, keepPod bool,
) bool {
	isGang := isGangPod(pod)
	snapValid := false
	if isGang {
		unchargedBarrier := !countAttempt && !preemptActive && !agentShutdown && (isGangUnchargedBarrierError(rawErr) || isGangUnchargedBarrierError(failErr))
		cpuFeatRetryable := a.isRetryableZeroGPUCPUFeaturesGangMismatch(ctx, pod, rawErr)
		snapValid = cpuFeatRetryable || (!isGangNonRetryableRestoreError(rawErr) &&
			(unchargedBarrier || !a.isGangRestoreAttemptTerminal(ctx, pod, preemptActive || agentShutdown || !countAttempt)))
		if !keepPod {
			a.reportGangPreRestoreFailed(ctx, pod, rawErr.Error(), snapValid)
		}
	}
	kept := a.handleRestoreAttemptFailureWithShutdown(ctx, pod, containerID, contentUID, containerName, duration, failErr, false, preemptActive, countAttempt, agentShutdown, keepPod)
	if isGang && keepPod && !kept {
		a.reportGangPreRestoreFailed(ctx, pod, rawErr.Error(), snapValid)
	}
	return kept
}

func (a *HibernautAgent) handleGangStagedWaitFailure(
	ctx context.Context,
	pod *corev1.Pod,
	containerID, contentUID, containerName, duration string,
	isShutdownHandoff bool,
	waitErr error,
) bool {
	preemptActive, agentShutdown, countAttempt, keepPod := a.classifyRestoreFailure(ctx, pod, containerName, isShutdownHandoff, waitErr, true)
	failErr := fmt.Errorf("gang staged restore barrier failed after %s: %w", duration, waitErr)
	if isGangUnchargedBarrierError(waitErr) {
		return a.handleRestoreAttemptFailureWithShutdown(ctx, pod, containerID, contentUID, containerName, duration, failErr, false, preemptActive, false, agentShutdown, false)
	}
	return a.handlePreRestoreFailureWithGang(ctx, pod, containerID, contentUID, containerName, duration, waitErr, failErr, preemptActive, countAttempt, agentShutdown, keepPod)
}

// newBarrierContext returns a context bound to the agent lifecycle parent context and to
// the restoring Pod's deletion/termination state, independent of the download timeout.
func (s *gangRestoreSession) newBarrierContext(parent context.Context) (context.Context, context.CancelFunc) {
	if parent == nil {
		parent = context.Background()
	}
	bCtx, cancelCause := context.WithCancelCause(parent)
	cancel := func() { cancelCause(nil) }
	if s == nil || s.st == nil {
		return bCtx, cancel
	}
	s.st.mu.Lock()
	alreadyGone := s.st.deleted || s.st.terminating
	s.st.mu.Unlock()
	if alreadyGone {
		cancelCause(errGangRestorePodTerminating)
		return bCtx, cancel
	}
	go func() {
		for {
			s.st.mu.Lock()
			gone := s.st.deleted || s.st.terminating
			ch := s.st.waitChanLocked()
			s.st.mu.Unlock()
			if gone {
				cancelCause(errGangRestorePodTerminating)
				return
			}
			select {
			case <-bCtx.Done():
				return
			case <-ch:
			}
		}
	}()
	return bCtx, cancel
}

func resolveGangRestoreBarrierTimeout(dir *gang.Directive, pod *corev1.Pod, mgr *gangManager) time.Duration {
	if dir != nil && dir.RestoreBarrierTimeoutSec > 0 {
		return gang.ClampSecondsToDuration(dir.RestoreBarrierTimeoutSec)
	}
	if pod != nil && pod.Annotations != nil {
		if raw := strings.TrimSpace(pod.Annotations[gang.AnnGangRestoreBarrierTimeout]); raw != "" {
			if parsed, err := gang.ParseRestoreBarrierTimeout(raw); err == nil {
				return parsed
			}
		}
	}
	if mgr != nil && mgr.restoreBarrierTimeout > 0 {
		return mgr.restoreBarrierTimeout
	}
	return gang.DefaultRestoreBarrierTimeout
}

func (a *HibernautAgent) effectiveGangRestoreBarrierTimeout(pod *corev1.Pod) time.Duration {
	var mgr *gangManager
	if a != nil {
		mgr = a.gangMgr
	}
	var dir *gang.Directive
	if pod != nil {
		dir = mgr.directiveForPod(pod)
	}
	return resolveGangRestoreBarrierTimeout(dir, pod, mgr)
}

func podRestoreProxyStartedAt(pod *corev1.Pod, containerName string) time.Time {
	if pod == nil {
		return time.Time{}
	}
	if containerName == "" && len(pod.Spec.Containers) > 0 {
		containerName = pod.Spec.Containers[0].Name
	}
	for i := range pod.Status.ContainerStatuses {
		cs := &pod.Status.ContainerStatuses[i]
		if containerName != "" && cs.Name != containerName {
			continue
		}
		if cs.State.Running != nil && !cs.State.Running.StartedAt.IsZero() {
			return cs.State.Running.StartedAt.Time
		}
		break
	}
	return time.Time{}
}

// effectiveRestoreBarrierTimeout resolves the restore barrier timeout strictly from
// directive.RestoreBarrierTimeoutSec, the Pod's gang-restore-barrier-timeout annotation,
// the agent's configured multiNode.restoreBarrierTimeout, or DefaultRestoreBarrierTimeout (15m).
// It is intentionally decoupled from gang-hold-timeout (HoldTimeoutSec).
func (s *gangRestoreSession) effectiveRestoreBarrierTimeout() time.Duration {
	if s == nil {
		return gang.DefaultRestoreBarrierTimeout
	}
	var dir *gang.Directive
	if s.st != nil {
		s.st.mu.Lock()
		dir = s.st.directive
		s.st.mu.Unlock()
	}
	return resolveGangRestoreBarrierTimeout(dir, s.pod, s.mgr)
}

// barrierWaitTimeout returns this wait's independent barrier timeout clamped
// gangRestoreProxyCeilingMargin (30s) before the restore proxy's hard ceiling
// (at most 4h) so the agent exits with uncharged errGangRestoreWaitTimeout
// before the proxy terminates with a timeout error.
func (s *gangRestoreSession) barrierWaitTimeout(now time.Time) time.Duration {
	timeout := s.effectiveRestoreBarrierTimeout()
	maxWait := restoreproxy.MaxHardRestoreWaitCeiling - gangRestoreProxyCeilingMargin
	if timeout > maxWait {
		timeout = maxWait
	}
	if s == nil {
		return timeout
	}
	startedAt := s.proxyWaitStartedAt
	if startedAt.IsZero() {
		startedAt = podRestoreProxyStartedAt(s.pod, s.containerName)
	}
	if !startedAt.IsZero() {
		if startedAt.After(now) {
			startedAt = now
		}
		ceiling := restoreproxy.MaxHardRestoreWaitCeiling
		if s.mgr != nil && s.mgr.agent != nil && s.pod != nil {
			if sec := s.mgr.agent.computeRestoreHeartbeatCeilingSecondsForPod(s.pod); sec > 0 {
				ceiling = min(time.Duration(sec)*time.Second, restoreproxy.MaxHardRestoreWaitCeiling)
			}
		}
		rem := startedAt.Add(ceiling - gangRestoreProxyCeilingMargin).Sub(now)
		if rem < timeout {
			timeout = max(time.Duration(0), rem)
		}
	}
	return timeout
}

func (s *gangRestoreSession) reportUntilAcked(ctx context.Context, req gang.ReportRequest) (*gang.Directive, error) {
	delay := gangRestoreReportBaseDelay
	var lastErr error
	for {
		resp, code, err := s.mgr.reportAndApply(ctx, s.st, req)
		if err == nil && code == http.StatusOK && resp.OK {
			return resp.Directive, nil
		}
		if err != nil {
			lastErr = fmt.Errorf("gang-report %s failed (code=%d): %w", req.State, code, err)
		} else {
			lastErr = fmt.Errorf("gang-report %s not acknowledged (code=%d ok=%v)", req.State, code, resp.OK)
		}
		if resp.Directive != nil && (resp.Directive.Gen > s.manifest.Gen || resp.Directive.Phase == gang.PhaseAborting) {
			return nil, fmt.Errorf("gang generation %d aborted during %s report (current gen=%d phase=%s)",
				s.manifest.Gen, req.State, resp.Directive.Gen, resp.Directive.Phase)
		}
		if isGangClaimFencedResponse(code, resp, err) {
			return nil, fmt.Errorf("%w: %s", errGangClaimFenced, gang.ErrMsgClaimFenced)
		}
		if isTerminalGangRPCStatus(code) {
			return nil, lastErr
		}
		if ctx.Err() != nil {
			return nil, lastErr
		}
		sleepWithCtx(ctx, delay)
		delay = min(delay*2, gangCommitRetryMaxDelay)
	}
}

func (s *gangRestoreSession) isPreOpenSnapshotPreservable() bool {
	if s == nil || s.st == nil || s.manifest == nil {
		return false
	}
	s.st.mu.Lock()
	dir := s.st.directive
	s.st.mu.Unlock()
	if dir == nil || dir.Gen != s.manifest.Gen {
		return false
	}
	switch dir.Phase {
	case gang.PhaseCutting, gang.PhaseHoldM1, gang.PhaseEscalating, gang.PhaseSuspended:
		return true
	case gang.PhaseResuming:
		return dir.Gate == gang.GateHold
	default:
		return false
	}
}

func (s *gangRestoreSession) isGenerationSupersededOrAborting() bool {
	if s == nil || s.st == nil || s.manifest == nil {
		return false
	}
	s.st.mu.Lock()
	dir := s.st.directive
	s.st.mu.Unlock()
	return dir != nil && (dir.Gen > s.manifest.Gen || dir.Phase == gang.PhaseAborting)
}

func (s *gangRestoreSession) postRestoreSnapshotValid(ctx context.Context, err error) bool {
	if errors.Is(err, errUntrustedGateFile) {
		return false
	}
	if s == nil || s.mgr == nil || s.mgr.agent == nil {
		return !isGangNonRetryableRestoreError(err)
	}
	a := s.mgr.agent
	if a.isRetryableZeroGPUCPUFeaturesGangMismatch(ctx, s.pod, err) {
		return true
	}
	if isGangNonRetryableRestoreError(err) {
		return false
	}
	if a.dynClient == nil {
		return true
	}
	if ctx == nil {
		ctx = context.Background()
	}
	ctrName := s.containerName
	if ctrName == "" && s.pod != nil && len(s.pod.Spec.Containers) > 0 {
		ctrName = s.pod.Spec.Containers[0].Name
	}
	preemptActive, agentShutdown, countAttempt, _ := a.classifyGangPostRestoreFailure(ctx, s.pod, ctrName, s.isShutdownHandoff, err)
	unchargedBarrier := !countAttempt && !preemptActive && !agentShutdown && isGangUnchargedBarrierError(err)
	return unchargedBarrier || !a.isGangRestoreAttemptTerminal(ctx, s.pod, preemptActive || agentShutdown || !countAttempt)
}

func (s *gangRestoreSession) reportPreOpenBarrierFailure(ctx context.Context, ident gangPodIdentity, detail string, nonUnchargedErr error) {
	if s == nil || s.mgr == nil || s.pod == nil || s.manifest == nil {
		return
	}
	preserve := s.isPreOpenSnapshotPreservable()
	if preserve && nonUnchargedErr != nil {
		preserve = s.postRestoreSnapshotValid(ctx, nonUnchargedErr)
	}
	repCtx, repCancel := context.WithTimeout(context.Background(), 5*time.Second)
	s.mgr.reportAndApply(repCtx, s.st, gang.ReportRequest{
		PodNamespace:       s.pod.Namespace,
		PodName:            s.pod.Name,
		ExpectedPodUID:     string(s.pod.UID),
		Gang:               gang.ActionRef{ID: ident.id, Index: ident.index, Gen: s.manifest.Gen},
		ClaimEpoch:         s.failureClaimEpoch(),
		State:              gang.MemberFailed,
		Detail:             detail,
		SnapshotStillValid: preserve,
		WaitTimeout:        preserve,
	})
	repCancel()
}

func (s *gangRestoreSession) finishPreOpenBarrierError(parentCtx, waitCtx context.Context, ident gangPodIdentity, err error) error {
	normErr := s.normalizePreOpenBarrierError(parentCtx, waitCtx, ident, err)
	if !isGangUnchargedBarrierError(normErr) && !s.isGenerationSupersededOrAborting() {
		s.reportPreOpenBarrierFailure(parentCtx, ident, cmp.Or(fmt.Sprint(normErr), errGangRestoreWaitTimeout.Error()), normErr)
	}
	return normErr
}

// normalizePreOpenBarrierError maps pre-Open barrier deadline expiry, Pod termination,
// and fenced-claim 409 responses onto typed uncharged sentinels, emitting a bounded
// MemberFailed report except when the claim is fenced. It always returns a non-nil error.
func (s *gangRestoreSession) normalizePreOpenBarrierError(parentCtx, waitCtx context.Context, ident gangPodIdentity, err error) error {
	if errors.Is(err, errGangClaimFenced) {
		return errGangClaimFenced
	}
	if errors.Is(context.Cause(waitCtx), errGangRestorePodTerminating) ||
		errors.Is(context.Cause(parentCtx), errGangRestorePodTerminating) {
		s.reportPreOpenBarrierFailure(parentCtx, ident, errGangRestorePodTerminating.Error(), nil)
		return errGangRestorePodTerminating
	}
	parentErr := parentCtx.Err()
	waitErr := waitCtx.Err()
	if parentErr == nil && errors.Is(waitErr, context.DeadlineExceeded) {
		s.reportPreOpenBarrierFailure(parentCtx, ident, errGangRestoreWaitTimeout.Error(), nil)
		return errGangRestoreWaitTimeout
	}
	if err != nil {
		return err
	}
	if parentErr != nil {
		return parentErr
	}
	if waitErr != nil {
		return waitErr
	}
	return context.Canceled
}

func observedPodDirectiveClaimEpoch(st *gangPodState, pod *corev1.Pod, gen uint64) uint64 {
	if gen == 0 {
		return 0
	}
	var (
		podSnap    *corev1.Pod
		hasSameGen bool
		stRev      uint64
	)
	if st != nil {
		st.mu.Lock()
		if st.directive != nil && st.directive.Gen == gen {
			if st.directive.ClaimEpoch > 0 {
				ep := st.directive.ClaimEpoch
				st.mu.Unlock()
				return ep
			}
			hasSameGen = true
			stRev = st.directive.Rev
		}
		if pod == nil && st.pod != nil {
			podSnap = st.pod
		}
		st.mu.Unlock()
	}
	if pod == nil {
		pod = podSnap
	}
	if pod != nil {
		if dir, ok := parsePodDirective(pod); ok && dir.Gen == gen && (!hasSameGen || dir.Rev > stRev) {
			return dir.ClaimEpoch
		}
	}
	return 0
}

func (s *gangRestoreSession) failureClaimEpoch() uint64 {
	if s == nil || s.manifest == nil {
		return 0
	}
	if ep := s.ackedClaimEpoch.Load(); ep > 0 {
		return ep
	}
	return observedPodDirectiveClaimEpoch(s.st, s.pod, s.manifest.Gen)
}

func (s *gangRestoreSession) ackedDirectiveClaimEpoch(ackDir *gang.Directive) uint64 {
	if s == nil || s.manifest == nil {
		return 0
	}
	var ep uint64
	if ackDir != nil && ackDir.Gen == s.manifest.Gen {
		ep = ackDir.ClaimEpoch
	} else if s.st != nil {
		s.st.mu.Lock()
		if s.st.directive != nil && s.st.directive.Gen == s.manifest.Gen {
			ep = s.st.directive.ClaimEpoch
		}
		s.st.mu.Unlock()
	}
	if ep > 0 {
		s.ackedClaimEpoch.Store(ep)
	}
	return ep
}

// WaitForRestoreGo reports MemberStaged after snapshot download and restore-slot release,
// then waits for the controller's same-generation restoreGo signal (or HoldM1) before the
// agent elevates memcg and invokes nsrestore.
func (s *gangRestoreSession) WaitForRestoreGo(ctx context.Context) error {
	if s == nil {
		return nil
	}
	if ctx == nil {
		ctx = context.Background()
	}
	s.st.mu.Lock()
	ident := s.st.ident
	initDir := s.st.directive
	s.st.mu.Unlock()
	if initDir != nil && (initDir.Gen > s.manifest.Gen || initDir.Phase == gang.PhaseAborting) {
		return fmt.Errorf("gang generation %d aborted before staged restore (current gen=%d phase=%s)", s.manifest.Gen, initDir.Gen, initDir.Phase)
	}

	waitCtx, cancel := context.WithTimeout(ctx, s.barrierWaitTimeout(time.Now()))
	defer cancel()

	stagedReq := gang.ReportRequest{
		PodNamespace:   s.pod.Namespace,
		PodName:        s.pod.Name,
		ExpectedPodUID: string(s.pod.UID),
		Gang:           gang.ActionRef{ID: ident.id, Index: ident.index, Gen: s.manifest.Gen},
		State:          gang.MemberStaged,
	}
	ackDir, err := s.reportUntilAcked(waitCtx, stagedReq)
	if err != nil {
		return s.normalizePreOpenBarrierError(ctx, waitCtx, ident, err)
	}
	stagedEpoch := s.ackedDirectiveClaimEpoch(ackDir)

	for {
		s.st.mu.Lock()
		dir := s.st.directive
		ch := s.st.waitChanLocked()
		s.st.mu.Unlock()

		if dir != nil {
			if dir.Gen > s.manifest.Gen || dir.Phase == gang.PhaseAborting {
				return fmt.Errorf("gang generation %d aborted while awaiting restoreGo (current gen=%d phase=%s)", s.manifest.Gen, dir.Gen, dir.Phase)
			}
			if dir.Gen == s.manifest.Gen {
				if dir.ClaimFenced {
					return errGangClaimFenced
				}
				if (dir.Phase == gang.PhaseResuming && dir.Gate == gang.GateOpen) || dir.Phase == gang.PhaseRunning {
					return fmt.Errorf("gang generation %d already opened before staged restore (phase=%s gate=%s)", s.manifest.Gen, dir.Phase, dir.Gate)
				}
				if dir.ClaimEpoch > 0 && dir.ClaimEpoch != stagedEpoch {
					reAckDir, err := s.reportUntilAcked(waitCtx, stagedReq)
					if err != nil {
						return s.normalizePreOpenBarrierError(ctx, waitCtx, ident, err)
					}
					stagedEpoch = s.ackedDirectiveClaimEpoch(reAckDir)
					if stagedEpoch != dir.ClaimEpoch {
						sleepWithCtx(waitCtx, gangRestoreReportBaseDelay)
					}
					continue
				}
				if dir.RestoreGo || dir.Phase == gang.PhaseHoldM1 {
					return nil
				}
			}
		}

		select {
		case <-waitCtx.Done():
			return s.normalizePreOpenBarrierError(ctx, waitCtx, ident, waitCtx.Err())
		case <-ch:
		}
	}
}

func (a *HibernautAgent) gangBeforeRestore(ctx context.Context, pod *corev1.Pod, contentUID, containerName string) (*gangRestoreSession, error) {
	if a == nil || a.cfg == nil {
		return nil, nil
	}
	artifactDir, err := nsmount.ResolveArtifact(a.cfg.Storage.BasePath, contentUID, containerName)
	if err != nil {
		if isGangPod(pod) {
			return nil, fmt.Errorf("resolve gang snapshot artifact: %w", err)
		}
		return nil, nil
	}
	m, err := types.ReadManifest(artifactDir)
	if err != nil {
		if isGangPod(pod) {
			return nil, fmt.Errorf("read gang snapshot manifest: %w", err)
		}
		return nil, nil
	}
	podIsGang := isGangPod(pod)
	if !podIsGang && m.Gang == nil {
		return nil, nil
	}
	if podIsGang && m.Gang == nil {
		return nil, fmt.Errorf("gang pod %s/%s cannot restore snapshot %s without gang manifest block", pod.Namespace, pod.Name, contentUID)
	}
	if !podIsGang && m.Gang != nil {
		return nil, fmt.Errorf("non-gang pod %s/%s cannot restore gang snapshot %s", pod.Namespace, pod.Name, contentUID)
	}
	if a.gangMgr == nil {
		return nil, fmt.Errorf("multi-node gang manager is disabled on this node")
	}
	if secErr := a.verifyManifestSecurityFingerprint(pod, m); secErr != nil {
		return nil, secErr
	}
	if m.Gang.DeferredResume && !a.multiNodeRayActive() {
		return nil, fmt.Errorf("gang snapshot %s requires deferred resume (Ray multi-node support is disabled)", contentUID)
	}
	st, err := a.gangMgr.getOrCreateState(pod)
	if err != nil {
		return nil, fmt.Errorf("initialize gang restore state: %w", err)
	}
	if st == nil {
		return nil, fmt.Errorf("initialize gang restore state: missing or invalid gang identity on pod %s/%s", pod.Namespace, pod.Name)
	}

	st.mu.Lock()
	if st.deleted {
		st.mu.Unlock()
		return nil, fmt.Errorf("gang pod %s/%s state was deleted before restore", pod.Namespace, pod.Name)
	}
	ident := st.ident
	wantGen := ident.gen
	wantWKey := ""
	wantCIDR := st.cidr.String()
	wantVIP := st.vip.String()
	if st.directive != nil {
		wantGen = st.directive.Gen
		wantWKey = strings.TrimSpace(st.directive.WKey)
	}
	hasGPU := st.hasGPU
	st.isRestorePod = true
	st.restoreFailedGen = 0
	st.restoreActive = true
	st.captureRefs++
	st.mu.Unlock()

	releaseOnErr := func() {
		st.mu.Lock()
		st.restoreActive = false
		st.releaseCaptureRefLocked()
		st.mu.Unlock()
	}

	if err := validateGangManifestForRestore(m.Gang, wantWKey, ident.id, wantGen, wantCIDR, wantVIP, hasGPU, a.multiNodeRayActive(), localGateLibrarySHA256Fn()); err != nil {
		releaseOnErr()
		return nil, err
	}

	ensureFn := a.gangMgr.ensureDataplaneFn
	if ensureFn == nil {
		ensureFn = a.gangMgr.ensurePodDataplaneAndCmd
	}
	if err := ensureFn(ctx, st, pod, true); err != nil {
		releaseOnErr()
		return nil, fmt.Errorf("prepare closed gang dataplane and hold page before restore: %w", err)
	}

	st.mu.Lock()
	if st.deleted || st.cmdPage == nil {
		st.restoreActive = false
		st.releaseCaptureRefLocked()
		st.mu.Unlock()
		return nil, fmt.Errorf("gang pod %s/%s command page unavailable before restore", pod.Namespace, pod.Name)
	}
	cmdDev, cmdIno := st.cmdPage.Inode()
	routeMTU := st.uplink.MTU
	if st.routeMTUActive && routeMTU > routeMSSFallbackDelta {
		routeMTU -= routeMSSFallbackDelta
	}
	st.mu.Unlock()

	return &gangRestoreSession{
		mgr:                a.gangMgr,
		st:                 st,
		pod:                pod.DeepCopy(),
		containerName:      containerName,
		proxyWaitStartedAt: podRestoreProxyStartedAt(pod, containerName),
		manifest:           m.Gang,
		cmdDev:             cmdDev,
		cmdIno:             cmdIno,
		routeMTU:           routeMTU,
		deferredResume:     a.multiNodeRayActive() && m.Gang.DeferredResume,
		silentGPU:          a.multiNodeRayActive() && m.Gang.SilentGPU,
	}, nil
}

func validateGangManifestForRestore(gm *types.GangManifest, wantWKey, wantID string, wantGen uint64, wantCIDR, wantVIP string, hasGPU, allowSilentGPU bool, localGateSHA string) error {
	if gm == nil {
		return fmt.Errorf("missing gang manifest")
	}
	gmWKey := strings.TrimSpace(gm.WKey)
	wantWKey = strings.TrimSpace(wantWKey)
	if gmWKey != "" && wantWKey != "" {
		if gmWKey != wantWKey {
			return fmt.Errorf("gang manifest wkey %q != expected %q", gm.WKey, wantWKey)
		}
	} else if strings.TrimSpace(gm.ID) != wantID {
		return fmt.Errorf("gang manifest id %q != expected %q", gm.ID, wantID)
	}
	if gm.Gen != wantGen {
		return fmt.Errorf("gang manifest gen %d != expected %d", gm.Gen, wantGen)
	}
	if wantCIDR != "" && strings.TrimSpace(gm.VIPCIDR) != wantCIDR {
		return fmt.Errorf("gang manifest vipCIDR %q != expected %q", gm.VIPCIDR, wantCIDR)
	}
	if rawOwn := strings.TrimSpace(gm.OwnVIP); rawOwn != "" {
		ownIP, err := netip.ParseAddr(rawOwn)
		if err != nil || !ownIP.Unmap().Is4() {
			return fmt.Errorf("gang manifest ownVIP %q is not a valid IPv4 address", gm.OwnVIP)
		}
		if rawWant := strings.TrimSpace(wantVIP); rawWant != "" {
			wantIP, wErr := netip.ParseAddr(rawWant)
			if wErr != nil || !wantIP.Unmap().Is4() || ownIP.Unmap() != wantIP.Unmap() {
				return fmt.Errorf("gang manifest ownVIP %q != expected %q", gm.OwnVIP, wantVIP)
			}
		}
	}
	if err := validateGangGateSHA256(gm, hasGPU, allowSilentGPU, localGateSHA); err != nil {
		return err
	}
	return nil
}

func validateGangGateSHA256(gm *types.GangManifest, hasGPU, allowSilentGPU bool, localGateSHA string) error {
	if gm == nil || !hasGPU {
		return nil
	}
	snapSHA := strings.TrimSpace(gm.GateSHA256)
	nodeSHA := strings.TrimSpace(localGateSHA)
	if snapSHA == "" {
		if !(allowSilentGPU && gm.SilentGPU) {
			return compat.NewIncompatibleError(compat.GatePreflight, []compat.Mismatch{{
				Check:  checkNCCLGateSHA256,
				Source: "<missing>",
				Target: cmp.Or(nodeSHA, "<missing>"),
			}})
		}
		return nil
	}
	if snapSHA != nodeSHA {
		return compat.NewIncompatibleError(compat.GatePreflight, []compat.Mismatch{{
			Check:  checkNCCLGateSHA256,
			Source: snapSHA,
			Target: cmp.Or(nodeSHA, "<missing>"),
		}})
	}
	return nil
}

func (a *HibernautAgent) isGangRestoreAttemptTerminal(ctx context.Context, pod *corev1.Pod, preemptActive bool) bool {
	if a == nil || pod == nil || a.dynClient == nil {
		return false
	}
	target, ok := resolvePodMigrationTarget(pod)
	if !ok || target.HibernautName == "" {
		return false
	}
	if ctx == nil {
		ctx = context.Background()
	}
	lookupCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), 3*time.Second)
	defer cancel()
	sm, err := a.dynClient.Resource(hibernautGVR).Namespace(pod.Namespace).Get(lookupCtx, target.HibernautName, metav1.GetOptions{})
	if err != nil || sm == nil {
		return false
	}
	if preemptActive {
		prevInterruptions, _, _ := unstructured.NestedInt64(sm.Object, "status", "restoreInterruptions")
		if prevInterruptions < gcsstore.MaxGlobalRestoreInterruptionsPerSnapshot {
			return false
		}
	}
	prevAttempts, _, _ := unstructured.NestedInt64(sm.Object, "status", "restoreAttempts")
	prevCrashCount, _, _ := unstructured.NestedInt64(sm.Object, "status", "postRestoreCrashCount")
	attemptedSnapID := ""
	if pod.Annotations != nil {
		raw := strings.TrimSpace(pod.Annotations[annRestoreFrom])
		if raw != "" && !strings.HasPrefix(raw, pendingRestorePrefix) {
			attemptedSnapID = raw
		}
	}
	if attemptedSnapID == "" {
		rt, _, _ := unstructured.NestedString(sm.Object, "status", "restoreTargetSnapshotID")
		last, _, _ := unstructured.NestedString(sm.Object, "status", "lastSnapshotID")
		attemptedSnapID = cmp.Or(strings.TrimSpace(rt), strings.TrimSpace(last))
	}
	maxAttempts := int64(parsePositiveIntEnv("HIBERNAUT_MAX_RESTORE_ATTEMPTS_PER_SNAPSHOT", int(gcsstore.MaxLocalRestoreAttemptsPerSnapshot)))
	charge := computeRestoreAttemptCharge(sm, attemptedSnapID, prevAttempts, prevCrashCount, false, maxAttempts)
	return !charge.canRetry
}

func (a *HibernautAgent) reportGangPreRestoreFailed(ctx context.Context, pod *corev1.Pod, detail string, snapshotStillValid bool) {
	if a == nil || a.gangMgr == nil || !isGangPod(pod) {
		return
	}
	st, err := a.gangMgr.getOrCreateState(pod)
	if err != nil || st == nil {
		return
	}
	st.mu.Lock()
	ident := st.ident
	gen := ident.gen
	if st.directive != nil && st.directive.Gen > 0 {
		gen = st.directive.Gen
	}
	st.isRestorePod = true
	st.restoreFailedGen = max(gen, 1)
	st.mu.Unlock()
	defer func() {
		st.mu.Lock()
		st.restoreActive = false
		st.mu.Unlock()
	}()
	if ctx == nil {
		ctx = context.Background()
	}
	reportCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), 5*time.Second)
	defer cancel()
	a.gangMgr.reportAndApply(reportCtx, st, gang.ReportRequest{
		PodNamespace:       pod.Namespace,
		PodName:            pod.Name,
		ExpectedPodUID:     string(pod.UID),
		Gang:               gang.ActionRef{ID: ident.id, Index: ident.index, Gen: gen},
		ClaimEpoch:         observedPodDirectiveClaimEpoch(st, pod, gen),
		State:              gang.MemberFailed,
		Detail:             detail,
		SnapshotStillValid: snapshotStillValid,
	})
}

func (s *gangRestoreSession) AbortBeforeRestore(ctx context.Context, detail string, snapshotStillValid bool) {
	if s == nil {
		return
	}
	s.st.mu.Lock()
	s.st.isRestorePod = true
	s.st.restoreFailedGen = max(s.manifest.Gen, 1)
	ident := s.st.ident
	s.st.mu.Unlock()
	defer func() {
		s.st.mu.Lock()
		s.st.restoreActive = false
		s.st.mu.Unlock()
	}()
	if ctx == nil {
		ctx = context.Background()
	}
	reportCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), 5*time.Second)
	defer cancel()
	s.mgr.reportAndApply(reportCtx, s.st, gang.ReportRequest{
		PodNamespace:       s.pod.Namespace,
		PodName:            s.pod.Name,
		ExpectedPodUID:     string(s.pod.UID),
		Gang:               gang.ActionRef{ID: ident.id, Index: ident.index, Gen: s.manifest.Gen},
		ClaimEpoch:         s.failureClaimEpoch(),
		State:              gang.MemberFailed,
		Detail:             detail,
		SnapshotStillValid: snapshotStillValid,
	})
}

// AfterRestore runs synchronously after CRIU restore and before restore-complete / Resumed.
// It verifies preserved socket count, restored MSS, and mapped cmd-page inode, reports restored,
// applies the new peer map (plugged), waits for open, unplugs, wakes the gate, confirms waiting == 0,
// reports open, and launches the reactive conntrack primer when configured on Cilium.
// restoredHostPID is an optional host-namespace workload root PID (0 auto-selects from containerHostPIDs).
func (s *gangRestoreSession) AfterRestore(ctx context.Context, restoredHostPID int) (retErr error) {
	if s == nil {
		return nil
	}
	if ctx == nil {
		ctx = context.Background()
	}
	defer func() {
		var pending *gang.Directive
		s.st.mu.Lock()
		s.st.restoreActive = false
		if retErr == nil && !s.st.deleted && !s.st.isRestorePod && s.st.directive != nil && !s.st.directiveApplied {
			cp := *s.st.directive
			pending = &cp
		}
		s.st.mu.Unlock()
		if pending != nil && s.mgr != nil {
			s.mgr.applyDirective(context.WithoutCancel(ctx), s.st, pending)
		}
	}()

	s.st.mu.Lock()
	ns := s.st.netns
	selfVIP := s.st.vip
	hasGPU := s.st.hasGPU
	ident := s.st.ident
	cidr := s.st.cidr
	s.st.mu.Unlock()

	peerSet := make(map[netip.Addr]struct{}, len(s.manifest.PeerVIPs))
	for _, raw := range s.manifest.PeerVIPs {
		if ip, err := netip.ParseAddr(strings.TrimSpace(raw)); err == nil && ip.Unmap().Is4() {
			peerSet[ip.Unmap()] = struct{}{}
		}
	}
	listSocks := dataplane.ListVIPSockets
	if s.mgr != nil && s.mgr.listVIPSocketsFn != nil {
		listSocks = s.mgr.listVIPSocketsFn
	}
	socks, err := listSocks(ns, selfVIP, peerSet)
	if err != nil {
		s.AbortBeforeRestore(ctx, fmt.Sprintf("list restored VIP sockets: %v", err), false)
		return err
	}
	missingTuples, extraTuples := diffGangSocketTuples(s.manifest.SocketTuples, s.manifest.SocketTuplesTruncated, socks)
	if s.manifest.SocketCount > 0 && len(socks) == 0 {
		msg := fmt.Sprintf("restored VIP socket count 0 != manifest count %d", s.manifest.SocketCount)
		if len(missingTuples) > 0 {
			msg += fmt.Sprintf(" (missing=%d sample=%s)", len(missingTuples), strings.Join(sampleGangSocketTuples(missingTuples), ","))
		}
		sockErr := errors.New(msg)
		s.AbortBeforeRestore(ctx, msg, s.postRestoreSnapshotValid(ctx, sockErr))
		return sockErr
	}
	if len(socks) != s.manifest.SocketCount || len(missingTuples) > 0 || len(extraTuples) > 0 {
		missingSample := sampleGangSocketTuples(missingTuples)
		extraSample := sampleGangSocketTuples(extraTuples)
		msg := fmt.Sprintf("Restored VIP socket count %d differs from manifest count %d", len(socks), s.manifest.SocketCount)
		if len(missingTuples) > 0 || len(extraTuples) > 0 {
			msg += fmt.Sprintf(" (missing=%d [%s], extra=%d [%s])",
				len(missingTuples), strings.Join(missingSample, ","),
				len(extraTuples), strings.Join(extraSample, ","))
		}
		s.mgr.agent.log.Info("Warning: restored VIP sockets differ from manifest; continuing",
			"pod", s.pod.Name, "restored", len(socks), "expected", s.manifest.SocketCount,
			"missingCount", len(missingTuples), "missing", missingSample,
			"extraCount", len(extraTuples), "extra", extraSample,
			"manifestTruncated", s.manifest.SocketTuplesTruncated)
		s.mgr.emitGangWarning(s.pod, "GangSocketCountMismatch", msg)
	}
	if low, minExpected := dataplane.CheckMSS(socks, s.routeMTU, 0); low != nil {
		s.mgr.forceRouteMSS.Store(true)
		s.mgr.emitGangWarning(s.pod, gang.ReasonLowRestoredMSS,
			fmt.Sprintf("Restored VIP socket %s:%d -> %s:%d has snd_mss=%d below expected %d; enabling route MTU fallback for future restores",
				low.SrcIP, low.SrcPort, low.DstIP, low.DstPort, low.SndMSS, minExpected))
	}

	if hasGPU {
		s.st.mu.Lock()
		var dirTarget uint64
		if s.st.directive != nil {
			dirTarget = s.st.directive.Target
		}
		s.st.mu.Unlock()
		ncclActive := dirTarget > 0 && !s.silentGPU
		pids := s.mgr.containerHostPIDs(ctx, s.pod)
		seen := make(map[int]struct{}, len(pids))
		verifiedRanks := 0
		for _, pid := range pids {
			if _, dup := seen[pid]; dup || pid <= 1 {
				continue
			}
			seen[pid] = struct{}{}
			st, mapped, rErr := s.mgr.readGateStatus(pid)
			if mapped && rErr != nil {
				s.mgr.warnUntrustedGateOnce(s.pod, rErr)
				readErr := fmt.Errorf("read mapped gate library for pid %d: %w", pid, rErr)
				snapValid := !errors.Is(rErr, errUntrustedGateFile) && s.postRestoreSnapshotValid(ctx, readErr)
				s.AbortBeforeRestore(ctx, readErr.Error(), snapValid)
				return readErr
			}
			if rErr != nil || !mapped || !isActiveGateRank(st) {
				continue
			}
			ncclActive = true
			if iErr := verifyProcessCmdInodeFn(pid, s.cmdDev, s.cmdIno); iErr != nil {
				s.AbortBeforeRestore(ctx, iErr.Error(), s.postRestoreSnapshotValid(ctx, iErr))
				return iErr
			}
			verifiedRanks++
		}
		if ncclActive && verifiedRanks == 0 {
			msg := "no restored GPU process verified mapping the expected NCCL gate command page"
			noRankErr := errors.New(msg)
			s.AbortBeforeRestore(ctx, msg, s.postRestoreSnapshotValid(ctx, noRankErr))
			return noRankErr
		}
	}

	if len(s.manifest.ThreadAffinities) > 0 {
		if skip, dstCPUs, dstLayout := shouldSkipAffinityRestoreForTopology(s.manifest.CPUCount, s.manifest.NUMALayout, gangSysRoot()); skip {
			if s.mgr != nil && s.mgr.agent != nil {
				s.mgr.agent.log.Info("Skipping gang thread CPU affinity restore because host topology differs",
					"pod", s.pod.Name, "skipped", countSavedAffinityTIDs(s.manifest.ThreadAffinities),
					"srcCPUs", s.manifest.CPUCount, "dstCPUs", dstCPUs,
					"srcNUMA", s.manifest.NUMALayout, "dstNUMA", dstLayout)
			}
		} else {
			pids := s.mgr.containerHostPIDs(ctx, s.pod)
			restored, skipped, warnings, appliedRoot := restoreThreadAffinitiesAt(gangProcRoot(), restoredHostPID, pids, s.manifest.ThreadAffinities, sysGetAffinity, sysSetAffinity)
			if s.mgr != nil && s.mgr.agent != nil {
				s.mgr.agent.log.Info("Restored gang thread CPU affinities before gate open",
					"pod", s.pod.Name, "rootPID", appliedRoot, "hostPIDs", len(pids), "restored", restored, "skipped", skipped)
				for _, w := range warnings {
					s.mgr.agent.log.Info("Warning: gang thread CPU affinity restore issue",
						"pod", s.pod.Name, "detail", w)
				}
			}
		}
	}

	waitCtx, cancel := context.WithTimeout(ctx, s.barrierWaitTimeout(time.Now()))
	defer cancel()

	restoredReq := gang.ReportRequest{
		PodNamespace:   s.pod.Namespace,
		PodName:        s.pod.Name,
		ExpectedPodUID: string(s.pod.UID),
		Gang:           gang.ActionRef{ID: ident.id, Index: ident.index, Gen: s.manifest.Gen},
		State:          gang.MemberRestored,
	}
	ackDir, rErr := s.reportUntilAcked(waitCtx, restoredReq)
	if rErr != nil {
		return s.finishPreOpenBarrierError(ctx, waitCtx, ident, rErr)
	}
	restoredEpoch := s.ackedDirectiveClaimEpoch(ackDir)

	var appliedMapRev, mappedRev uint64
	mapRetryDelay := gangRestoreReportBaseDelay
	for {
		s.st.mu.Lock()
		dir := s.st.directive
		ch := s.st.waitChanLocked()
		s.st.mu.Unlock()

		if dir != nil {
			if dir.Gen > s.manifest.Gen || dir.Phase == gang.PhaseAborting {
				return fmt.Errorf("gang generation %d aborted while awaiting peer resume (current gen=%d phase=%s)", s.manifest.Gen, dir.Gen, dir.Phase)
			}
			if dir.Gen == s.manifest.Gen && dir.ClaimFenced && dir.Gate != gang.GateOpen {
				return errGangClaimFenced
			}
			if dir.Gen == s.manifest.Gen && dir.Gate != gang.GateOpen && dir.ClaimEpoch > 0 && dir.ClaimEpoch != restoredEpoch {
				reAckDir, rErr := s.reportUntilAcked(waitCtx, restoredReq)
				if rErr != nil {
					return s.finishPreOpenBarrierError(ctx, waitCtx, ident, rErr)
				}
				restoredEpoch = s.ackedDirectiveClaimEpoch(reAckDir)
				if restoredEpoch != dir.ClaimEpoch {
					sleepWithCtx(waitCtx, gangRestoreReportBaseDelay)
				}
				continue
			}
			if dir.Gen == s.manifest.Gen && dir.Phase == gang.PhaseResuming && dir.Gate == gang.GateHold && dir.Rev > mappedRev {
				if dir.Rev > appliedMapRev {
					s.st.mu.Lock()
					applyErr := s.mgr.applyNFTLocked(s.st, dir, false)
					s.st.mu.Unlock()
					if applyErr != nil {
						s.AbortBeforeRestore(waitCtx, fmt.Sprintf("apply peer map on restore: %v", applyErr), false)
						return applyErr
					}
					appliedMapRev = dir.Rev
				}
				mResp, mCode, mErr := s.mgr.reportAndApply(waitCtx, s.st, gang.ReportRequest{
					PodNamespace:   s.pod.Namespace,
					PodName:        s.pod.Name,
					ExpectedPodUID: string(s.pod.UID),
					Gang:           gang.ActionRef{ID: ident.id, Index: ident.index, Gen: dir.Gen, Rev: dir.Rev},
					State:          gang.MemberMapped,
				})
				if mErr == nil && mCode == http.StatusOK && mResp.OK {
					mappedRev = dir.Rev
					mapRetryDelay = gangRestoreReportBaseDelay
					continue
				}
				if isGangClaimFencedResponse(mCode, mResp, mErr) {
					return errGangClaimFenced
				}
				if isTerminalGangRPCStatus(mCode) {
					if mResp.Directive != nil && (mResp.Directive.Gen > dir.Gen || mResp.Directive.Rev > dir.Rev) {
						continue
					}
					return fmt.Errorf("gang-report mapped rejected (code=%d): %w", mCode, mErr)
				}
				if waitCtx.Err() == nil {
					timer := time.NewTimer(mapRetryDelay)
					select {
					case <-timer.C:
					case <-ch:
						timer.Stop()
					case <-waitCtx.Done():
						timer.Stop()
					}
					mapRetryDelay = min(mapRetryDelay*2, gangCommitRetryMaxDelay)
					if waitCtx.Err() == nil {
						continue
					}
				}
			}
			if dir.Gen == s.manifest.Gen && dir.Phase == gang.PhaseResuming && dir.Gate == gang.GateOpen {
				err := s.completeOpen(ctx, ns, cidr, selfVIP, ident, hasGPU, dir, true)
				if errors.Is(err, errGangOpenWithdrawn) {
					continue
				}
				return err
			}
			if dir.Phase == gang.PhaseRunning && dir.Gen == s.manifest.Gen && (dir.Gate == "" || dir.Gate == gang.GateOpen) {
				err := s.completeOpen(ctx, ns, cidr, selfVIP, ident, hasGPU, dir, false)
				if errors.Is(err, errGangOpenWithdrawn) {
					continue
				}
				return err
			}
		}

		select {
		case <-waitCtx.Done():
			return s.finishPreOpenBarrierError(ctx, waitCtx, ident, waitCtx.Err())
		case <-ch:
		}
	}
}

// validateOpenLocked verifies under s.st.mu that this restore session still owns a
// live, non-terminating Pod with the pinned netns and an authorized same-generation
// Open (or Running) directive. abortDetail is non-empty only when the caller should
// report MemberFailed via AbortBeforeRestore (netns loss, termination, or context
// cancellation while the live directive is still Resuming/Open).
func (s *gangRestoreSession) validateOpenLocked(openCtx context.Context, ns *dataplane.NetNS) (*gang.Directive, string, error) {
	cur := s.st.directive
	if cur != nil {
		if cur.Gen != s.manifest.Gen || cur.Phase == gang.PhaseAborting {
			return nil, "", fmt.Errorf("gang generation %d aborted while awaiting peer resume (current gen=%d phase=%s)",
				s.manifest.Gen, cur.Gen, cur.Phase)
		}
		if cur.ClaimFenced && cur.Gate != gang.GateOpen {
			return nil, "", errGangClaimFenced
		}
	}
	resumingOpen := cur != nil && cur.Phase == gang.PhaseResuming && cur.Gate == gang.GateOpen
	if s.st.deleted {
		return nil, "", fmt.Errorf("gang pod %s/%s state deleted before resume open", s.pod.Namespace, s.pod.Name)
	}
	if !s.st.restoreActive {
		return nil, "", fmt.Errorf("gang pod %s/%s restore session is no longer active before resume open", s.pod.Namespace, s.pod.Name)
	}
	if s.st.netns == nil || s.st.netns != ns {
		err := fmt.Errorf("gang pod %s/%s network namespace changed or closed before resume open", s.pod.Namespace, s.pod.Name)
		if resumingOpen {
			return nil, err.Error(), err
		}
		return nil, "", err
	}
	if s.st.terminating {
		if resumingOpen {
			return nil, errGangRestorePodTerminating.Error(), errGangRestorePodTerminating
		}
		return nil, "", errGangRestorePodTerminating
	}
	if ctxErr := openCtx.Err(); ctxErr != nil {
		if resumingOpen {
			return nil, fmt.Sprintf("restore open canceled before open: %v", ctxErr), ctxErr
		}
		return nil, "", ctxErr
	}
	if cur == nil {
		return nil, "", fmt.Errorf("gang generation %d has no live directive before resume open", s.manifest.Gen)
	}
	runningOpen := cur.Phase == gang.PhaseRunning && (cur.Gate == "" || cur.Gate == gang.GateOpen)
	if !resumingOpen && !runningOpen {
		return nil, "", errGangOpenWithdrawn
	}
	cp := *cur
	cp.Peers = maps.Clone(cur.Peers)
	cp.Stale = slices.Clone(cur.Stale)
	return &cp, "", nil
}

func (s *gangRestoreSession) completeOpen(
	openCtx context.Context,
	ns *dataplane.NetNS,
	cidr netip.Prefix,
	selfVIP netip.Addr,
	ident gangPodIdentity,
	hasGPU bool,
	dir *gang.Directive,
	reportOpen bool,
) error {
	if openCtx == nil {
		openCtx = context.Background()
	}
	if dir != nil && dir.ClaimEpoch > 0 {
		s.ackedClaimEpoch.Store(dir.ClaimEpoch)
	}
	var (
		resumeTargets deferredResumeTargets
		resolveErr    error
	)
	if s.deferredResume && !s.resumed {
		resumeTargets, resolveErr = s.mgr.resolveDeferredResumeTargets(openCtx, s.pod, s.placeholderHostPID, s.placeholderStartTime)
	}
	s.st.mu.Lock()
	liveDir, abortDetail, valErr := s.validateOpenLocked(openCtx, ns)
	if valErr != nil {
		s.st.mu.Unlock()
		if abortDetail != "" {
			s.AbortBeforeRestore(openCtx, abortDetail, false)
		}
		return valErr
	}
	dir = liveDir
	cidr = s.st.cidr
	if dir.ClaimEpoch > 0 {
		s.ackedClaimEpoch.Store(dir.ClaimEpoch)
	}
	if resolveErr != nil {
		s.st.mu.Unlock()
		s.AbortBeforeRestore(openCtx, fmt.Sprintf("resolve deferred container processes before open: %v", resolveErr), false)
		return resolveErr
	}
	reportOpen = dir.Phase == gang.PhaseResuming && dir.Gate == gang.GateOpen
	firstOpen := s.st.openAppliedRev < dir.Rev
	var applyErr, cmdErr error
	if firstOpen {
		if s.st.routeMTUActive {
			_ = setGangRouteMTUFn(ns, cidr, selfVIP, 0)
			s.st.routeMTUActive = false
		}
		applyErr = s.mgr.applyNFTLocked(s.st, dir, false)
		if applyErr == nil && s.st.cmdPage != nil {
			cmdErr = s.st.cmdPage.Write(gate.ModeOpen, dir.Gen, dir.Target, 0)
			if cmdErr == nil {
				cmdErr = s.st.cmdPage.Wake()
			}
		}
		if applyErr == nil && cmdErr == nil {
			s.st.openAppliedRev = dir.Rev
		}
	}
	s.st.mu.Unlock()
	if applyErr != nil {
		s.AbortBeforeRestore(openCtx, fmt.Sprintf("unplug peers on restore: %v", applyErr), false)
		return applyErr
	}
	if cmdErr != nil {
		s.AbortBeforeRestore(openCtx, fmt.Sprintf("open gate on restore: %v", cmdErr), false)
		return cmdErr
	}
	if s.deferredResume && !s.resumed {
		s.mgr.checkDeferredResumeSkew(s.pod, dir)
		s.st.mu.Lock()
		_, sigAbortDetail, sigErr := s.validateOpenLocked(openCtx, ns)
		if sigErr != nil {
			cur := s.st.directive
			if errors.Is(sigErr, errGangOpenWithdrawn) && cur != nil {
				sigErr = fmt.Errorf("gang generation %d open directive withdrawn before deferred resume (phase=%s gate=%s)",
					s.manifest.Gen, cur.Phase, cur.Gate)
			}
			isAbortOrFenced := errors.Is(sigErr, errGangClaimFenced) ||
				(cur != nil && (cur.Gen != s.manifest.Gen || cur.Phase == gang.PhaseAborting))
			if !isAbortOrFenced && !s.st.deleted && s.st.restoreActive && sigAbortDetail == "" {
				sigAbortDetail = sigErr.Error()
			}
			if s.st.restoreActive {
				if cur == nil || cur.Gen <= s.manifest.Gen {
					s.st.restoreFailedGen = max(s.manifest.Gen, 1)
				}
				s.st.isRestorePod = true
			}
		}
		s.st.mu.Unlock()
		if sigErr != nil {
			if sigAbortDetail != "" {
				s.AbortBeforeRestore(openCtx, sigAbortDetail, false)
			}
			return sigErr
		}
		if rErr := s.mgr.signalAndVerifyDeferredResumeTargets(openCtx, s.pod, resumeTargets); rErr != nil {
			s.AbortBeforeRestore(openCtx, fmt.Sprintf("resume deferred container processes: %v", rErr), false)
			return rErr
		}
		s.resumed = true
	}
	if firstOpen && hasGPU {
		if uErr := s.mgr.waitGateUnparked(openCtx, s.st, gateOpenConfirmTimeout, dir.Target > 0 && !s.silentGPU); uErr != nil {
			s.AbortBeforeRestore(openCtx, uErr.Error(), false)
			return uErr
		}
	}
	if reportOpen {
		if rErr := s.reportMemberOpenWithRetry(openCtx, ident, dir); rErr != nil {
			s.st.mu.Lock()
			if s.st.directive == nil || s.st.directive.Gen <= s.manifest.Gen {
				s.st.restoreFailedGen = max(s.manifest.Gen, 1)
			}
			s.st.isRestorePod = true
			s.st.mu.Unlock()
			return rErr
		}
	}
	s.st.mu.Lock()
	startPrimer := false
	if !s.st.deleted && (s.st.restoreFailedGen == 0 || s.st.restoreFailedGen != dir.Gen) {
		s.st.isRestorePod = false
		if s.st.directive != nil && s.st.directive.Gen == dir.Gen && s.st.directive.Rev == dir.Rev && s.st.netns == ns {
			s.st.directiveApplied = true
		}
		startPrimer = firstOpen
	}
	s.st.mu.Unlock()
	if startPrimer {
		s.mgr.maybeStartPrimer(context.Background(), s.st, dir)
	}
	return nil
}

type openDirectiveDisposition int

const (
	openDirectiveContinue openDirectiveDisposition = iota
	openDirectiveSettled
	openDirectiveRejected
)

func classifyOpenDirective(cur, openDir *gang.Directive) openDirectiveDisposition {
	if cur == nil || openDir == nil || cur.Gen < openDir.Gen {
		return openDirectiveContinue
	}
	if cur.Gen == openDir.Gen {
		if cur.Rev != 0 && cur.Rev < openDir.Rev {
			return openDirectiveContinue
		}
		switch cur.Phase {
		case gang.PhaseRunning:
			return openDirectiveSettled
		case gang.PhaseResuming:
			if cur.Gate == gang.GateOpen {
				return openDirectiveContinue
			}
			return openDirectiveRejected
		default:
			return openDirectiveRejected
		}
	}
	// A subsequent healthy cut started from Running must not kill an
	// already-opened container; Aborting or reset-to-Forming (or a later
	// Suspended/Resuming generation) is not a settled Open.
	switch cur.Phase {
	case gang.PhaseRunning, gang.PhaseQuiescing, gang.PhaseCutting, gang.PhaseHoldM1, gang.PhaseEscalating:
		return openDirectiveSettled
	default:
		return openDirectiveRejected
	}
}

func (s *gangRestoreSession) reportMemberOpenWithRetry(ctx context.Context, ident gangPodIdentity, dir *gang.Directive) error {
	if ctx == nil {
		ctx = context.Background()
	}
	budget := gangOpenReportRetryBudget
	if dir != nil && dir.DeadlineUnix > 0 {
		if rem := time.Until(time.Unix(dir.DeadlineUnix, 0)); rem > budget {
			budget = rem
		}
	}
	retryCtx, cancel := context.WithTimeout(ctx, budget)
	defer cancel()
	if s.st != nil {
		s.st.mu.Lock()
		if s.st.openCancel != nil {
			s.st.openCancel()
		}
		s.st.openCancel = cancel
		s.st.openPendingRev = dir.Rev
		s.st.mu.Unlock()
		defer func() {
			s.st.mu.Lock()
			if s.st.openPendingRev == dir.Rev {
				s.st.openPendingRev = 0
				s.st.openCancel = nil
			}
			s.st.mu.Unlock()
		}()
	}
	checkSuperseded := func() (bool, error) {
		if s.st == nil {
			return false, nil
		}
		s.st.mu.Lock()
		defer s.st.mu.Unlock()
		if s.st.deleted {
			return true, nil
		}
		cur := s.st.directive
		switch classifyOpenDirective(cur, dir) {
		case openDirectiveSettled:
			return true, nil
		case openDirectiveRejected:
			return true, fmt.Errorf("gang generation %d did not settle open (current gen=%d rev=%d phase=%s gate=%s)",
				dir.Gen, cur.Gen, cur.Rev, cur.Phase, cur.Gate)
		default:
			return false, nil
		}
	}
	if done, sErr := checkSuperseded(); done {
		return sErr
	}
	delay := gangOpenReportBaseDelay
	req := gang.ReportRequest{
		PodNamespace:   s.pod.Namespace,
		PodName:        s.pod.Name,
		ExpectedPodUID: string(s.pod.UID),
		Gang:           gang.ActionRef{ID: ident.id, Index: ident.index, Gen: dir.Gen, Rev: dir.Rev},
		State:          gang.MemberOpen,
	}
	for {
		oResp, code, oErr := s.mgr.reportAndApply(retryCtx, s.st, req)
		if oErr == nil && code == http.StatusOK && oResp.OK {
			if s.st != nil {
				s.st.mu.Lock()
				if s.st.openRev < dir.Rev {
					s.st.openRev = dir.Rev
				}
				s.st.broadcastLocked()
				s.st.mu.Unlock()
			}
			return nil
		}
		if code == http.StatusConflict {
			if classifyOpenDirective(oResp.Directive, dir) == openDirectiveSettled {
				return nil
			}
			return fmt.Errorf("gang-report open rejected with conflict: %w", oErr)
		}
		if isTerminalGangRPCStatus(code) {
			return fmt.Errorf("gang-report open rejected (code=%d): %w", code, oErr)
		}
		if done, sErr := checkSuperseded(); done {
			return sErr
		}
		if retryCtx.Err() != nil {
			// Gate is already open and workload is executing; warn rather than terminating it.
			if s.mgr != nil && s.mgr.agent != nil {
				s.mgr.agent.log.Info("Warning: gang-report open failed transiently after gate opened; leaving running container intact",
					"pod", s.pod.Name, "gen", dir.Gen, "code", code, "error", oErr)
			}
			return nil
		}
		sleepWithCtx(retryCtx, delay)
		if done, sErr := checkSuperseded(); done {
			return sErr
		}
		if retryCtx.Err() != nil {
			if s.mgr != nil && s.mgr.agent != nil {
				s.mgr.agent.log.Info("Warning: gang-report open failed transiently after gate opened; leaving running container intact",
					"pod", s.pod.Name, "gen", dir.Gen, "code", code, "error", oErr)
			}
			return nil
		}
		if delay < gangCommitRetryMaxDelay {
			delay = min(delay*2, gangCommitRetryMaxDelay)
		}
	}
}
