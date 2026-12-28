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
	"context"
	"errors"
	"fmt"
	"io/fs"
	"maps"
	"net/http"
	"net/netip"
	"os"
	"os/exec"
	"path/filepath"
	"slices"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"golang.org/x/sys/unix"
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	corelisters "k8s.io/client-go/listers/core/v1"
	"k8s.io/client-go/tools/cache"

	"github.com/ai-dynamo/snapshot/agent/pkg/cuda"
	snapshotruntime "github.com/ai-dynamo/snapshot/agent/pkg/runtime"
	"github.com/gke-labs/hibernaut/pkg/events"
	"github.com/gke-labs/hibernaut/pkg/gang"
	"github.com/gke-labs/hibernaut/pkg/gang/dataplane"
	"github.com/gke-labs/hibernaut/pkg/gang/gate"
	"github.com/gke-labs/hibernaut/pkg/workload"
)

const (
	gatePollInterval          = 10 * time.Millisecond
	gateHoldSampleTimeout     = 5 * time.Second
	gateWaiterlessHoldWait    = 2 * time.Second
	gateOpenConfirmTimeout    = 5 * time.Second
	primerWatchWindow         = 60 * time.Second
	routeMSSFallbackDelta     = 8
	gangMgrInitMaxAttempts    = 5
	gangMgrInitBaseRetryDelay = 500 * time.Millisecond
	directiveRetryBaseDelay   = 100 * time.Millisecond
	directiveRetryMaxDelay    = 5 * time.Second
	directiveRetryMaxAttempts = 30
	ncclWatchPollInterval     = 10 * time.Second
	ncclBusyGPUUtilMinPct     = 5
	detachedReconcileTimeout  = 45 * time.Second
)

var (
	errUntrustedGateFile        = errors.New("untrusted gate library")
	probeGangRejectSupportFn    = dataplane.ProbeRejectSupport
	bundledGateLibPath          = "/snapshot-binaries/snapshot-cuda/" + gang.GateLibName
	localGateLibrarySHA256Fn    = localGateLibrarySHA256
	gangPreemptNotifyRetryDelay = 2 * time.Second
)

type preemptNotifyKey struct {
	uid   string
	gen   uint64
	phase gang.Phase
}

type preemptNotifyState struct {
	inFlight   bool
	acked      bool
	retryAfter time.Time
}

type gangMgrInitPermanentError struct {
	err error
}

func (e gangMgrInitPermanentError) Error() string { return e.err.Error() }
func (e gangMgrInitPermanentError) Unwrap() error { return e.err }

type gangPodState struct {
	mu                         sync.Mutex
	pod                        *corev1.Pod
	ident                      gangPodIdentity
	vip                        netip.Addr
	cidr                       netip.Prefix
	podIP                      netip.Addr
	hasGPU                     bool
	isRestorePod               bool
	restoreActive              bool
	restoreFailedGen           uint64
	captureRefs                int
	deleted                    bool
	terminating                bool
	disowned                   bool
	routeMTUActive             bool
	untrustedGateWarned        bool
	netns                      *dataplane.NetNS
	netnsCID                   string
	netnsFailed                bool
	netnsFailedGen             uint64
	netnsFailedDetail          string
	retiredNetNS               []*dataplane.NetNS
	uplink                     dataplane.UplinkInfo
	cmdPage                    *gate.CmdPage
	rtoCapChecked              bool
	directive                  *gang.Directive
	directiveApplied           bool
	directiveRetryTimer        *time.Timer
	directiveRetryAttempts     int
	directiveRetryWarned       bool
	plugged                    bool
	pluggedGen                 uint64
	readyReported              bool
	rdmaFailed                 bool
	rdmaFailedGen              uint64
	mappedRev                  uint64
	mappedPendingRev           uint64
	mappedCancel               context.CancelFunc
	openRev                    uint64
	openAppliedRev             uint64
	openPendingRev             uint64
	openCancel                 context.CancelFunc
	totalCounters              dataplane.CounterSnapshot
	alignHoldGen               uint64
	alignTargetGen             uint64
	lastAlignRanks             int
	lastAlignGen               uint64
	lastAlignSilentVerified    bool
	alignCancel                context.CancelFunc
	primerCancel               context.CancelFunc
	lastRollbackGen            uint64
	lastRollbackReason         string
	ncclIntercepted            bool
	ncclBusySince              time.Time
	ncclUnprotected            bool
	ncclUnalignable            bool
	ncclUnprotectedReported    bool
	ncclReportedGen            uint64
	ncclUnprotectedWarned      bool
	ncclUnalignableWarnedFlags uint32
	ncclFatalPIDs              map[int]ncclFatalPIDEntry
	ncclClearPending           bool // the controller may still hold an unprotected flag
	ncclObsSeq                 uint64
	ncclReportInFlight         bool
	ncclReportDetail           string
	ncclReportGen              uint64
	ncclReportAttemptedSeq     uint64
	ncclReportAttemptedGen     uint64
	ncclReportHasAttempt       bool
	ncclReportDoneCh           chan struct{}
	ncclReportCancel           context.CancelFunc
	notifyCh                   chan struct{}
}

type ncclFatalPIDEntry struct {
	startTime uint64
	hasStart  bool
	flags     uint32
}

type podGateScan struct {
	seenPIDs         map[int]struct{} // every PID in the container's cgroup tree
	statuses         []gate.Status
	fatalByPID       map[int]uint32
	cleanPIDs        map[int]struct{}
	incomplete       bool
	lastErr          error
	deterministicErr error
}

type ncclReportMode int

const (
	ncclReportRunIfIdle ncclReportMode = iota
	ncclReportAsync
	ncclReportWaitSync
	ncclReportDefer
)

func newGangPodState(pod *corev1.Pod, ident gangPodIdentity) (*gangPodState, error) {
	vip, err := netip.ParseAddr(ident.vip)
	if err != nil || !vip.Unmap().Is4() {
		return nil, fmt.Errorf("invalid gang VIP %q", ident.vip)
	}
	cidr, err := gang.ParseVIPCIDR(gang.DefaultVIPCIDR)
	if err != nil {
		return nil, err
	}
	var initDir *gang.Directive
	if dir, ok := parsePodDirective(pod); ok {
		cp := *dir
		initDir = &cp
		if dir.CIDR != "" {
			if parsed, pErr := gang.ParseVIPCIDR(dir.CIDR); pErr == nil {
				cidr = parsed
			}
		}
	}
	st := &gangPodState{
		pod:    pod.DeepCopy(),
		ident:  ident,
		vip:    vip.Unmap(),
		cidr:   cidr,
		hasGPU: workload.PodRequestsGPUs(pod),
		isRestorePod: strings.TrimSpace(pod.Annotations[annRestoreFrom]) != "" &&
			strings.TrimSpace(pod.Annotations[annRestoreDone]) != "true" &&
			strings.TrimSpace(pod.Annotations["hibernaut.gke.io/cold-restarted"]) != "true",
		directive: initDir,
		notifyCh:  make(chan struct{}),
	}
	if ip, ok := gang.SelectPodIPv4(pod); ok {
		st.podIP = ip
	}
	return st, nil
}

func (s *gangPodState) waitChanLocked() <-chan struct{} {
	if s.notifyCh == nil {
		s.notifyCh = make(chan struct{})
	}
	return s.notifyCh
}

func (s *gangPodState) broadcastLocked() {
	if s.notifyCh != nil {
		close(s.notifyCh)
		s.notifyCh = make(chan struct{})
	}
}

func (s *gangPodState) stopDirectiveRetryLocked() {
	if s.directiveRetryTimer != nil {
		s.directiveRetryTimer.Stop()
		s.directiveRetryTimer = nil
	}
}

func (s *gangPodState) closeLocked() {
	s.stopDirectiveRetryLocked()
	if s.alignCancel != nil {
		s.alignCancel()
		s.alignCancel = nil
	}
	if s.mappedCancel != nil {
		s.mappedCancel()
		s.mappedCancel = nil
	}
	s.mappedPendingRev = 0
	if s.openCancel != nil {
		s.openCancel()
		s.openCancel = nil
	}
	s.openPendingRev = 0
	if s.primerCancel != nil {
		s.primerCancel()
		s.primerCancel = nil
	}
	if s.ncclReportCancel != nil {
		s.ncclReportCancel()
		s.ncclReportCancel = nil
	}
	if s.cmdPage != nil {
		_ = s.cmdPage.Close()
		s.cmdPage = nil
	}
	if s.netns != nil {
		_ = s.netns.Close()
		s.netns = nil
	}
	s.netnsCID = ""
	s.closeRetiredNetNSLocked()
	s.broadcastLocked()
}

func (s *gangPodState) closeRetiredNetNSLocked() {
	for _, ns := range s.retiredNetNS {
		if ns != nil {
			_ = ns.Close()
		}
	}
	s.retiredNetNS = nil
}

func (s *gangPodState) retireNetNSLocked() {
	if s.primerCancel != nil {
		s.primerCancel()
		s.primerCancel = nil
	}
	if s.mappedCancel != nil {
		s.mappedCancel()
		s.mappedCancel = nil
	}
	s.mappedPendingRev = 0
	if s.openCancel != nil {
		s.openCancel()
		s.openCancel = nil
	}
	s.openPendingRev = 0
	if s.netns != nil {
		if s.captureRefs > 0 {
			s.retiredNetNS = append(s.retiredNetNS, s.netns)
		} else {
			_ = s.netns.Close()
		}
		s.netns = nil
	}
	s.netnsCID = ""
	s.rtoCapChecked = false
	s.routeMTUActive = false
	s.uplink = dataplane.UplinkInfo{}
	s.directiveApplied = false
	s.readyReported = false
	s.mappedRev = 0
	s.openRev = 0
	s.openAppliedRev = 0
	s.plugged = false
	s.pluggedGen = 0
}

func (s *gangPodState) releaseCaptureRefLocked() {
	if s.captureRefs > 0 {
		s.captureRefs--
	}
	if s.captureRefs == 0 {
		if !s.restoreActive {
			s.netnsFailed = false
			s.netnsFailedGen = 0
			s.netnsFailedDetail = ""
		}
		s.closeRetiredNetNSLocked()
		if s.deleted {
			s.closeLocked()
		}
	}
}

func (s *gangPodState) releaseCaptureRef() {
	if s == nil {
		return
	}
	s.mu.Lock()
	s.releaseCaptureRefLocked()
	s.mu.Unlock()
}

func (s *gangPodState) cumulativeCounters() dataplane.CounterSnapshot {
	if s == nil {
		return dataplane.CounterSnapshot{}
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.totalCounters
}

type gangManager struct {
	agent                     *HibernautAgent
	podsRootMu                sync.RWMutex
	podsRootFD                int
	rayEnabled                bool
	primerMode                string
	mssFixMode                string
	restoreBarrierTimeout     time.Duration
	holdSampleTimeout         time.Duration
	forceRouteMSS             atomic.Bool
	ciliumDetected            atomic.Bool
	detectCiliumFn            func() bool
	filterCUDAPIDs            func(context.Context, []int) ([]int, error)
	readGateStatusFn          func(int) (gate.Status, bool, error)
	containerHostPIDsFn       func(context.Context, *corev1.Pod) []int
	containerHostPIDsStatusFn func(context.Context, *corev1.Pod) ([]int, bool)
	pidIdentityFn             func(int) (uint64, bool, error)
	pidZombieFn               func(int) bool
	readCountersFn            func(*dataplane.NetNS) (dataplane.CounterSnapshot, error)
	applyRulesetFn            func(*dataplane.NetNS, *dataplane.RulesetPlan) (bool, error)
	writeCmdPageFn            func(*gate.CmdPage, uint32, uint64, uint64, uint64) error
	ensureDataplaneFn         func(context.Context, *gangPodState, *corev1.Pod, bool) error
	openPodNetNSFn            func(string, int) (*dataplane.NetNS, error)
	statNetNSInodeFn          func(int) (uint64, uint64, error)
	applyTCPSysctlsFn         func(*dataplane.NetNS) (bool, error)
	disableTCPMTUProbingFn    func(*dataplane.NetNS) (bool, error)
	ensureVIPLinkAndRouteFn   func(*dataplane.NetNS, netip.Prefix, netip.Addr, int) (dataplane.UplinkInfo, error)
	ensureReadyMarkerFn       func(*dataplane.NetNS) error
	reportFn                  func(context.Context, gang.ReportRequest) (gang.RPCResponse, int, error)
	monitorAndPrimeFn         func(context.Context, *dataplane.NetNS, netip.Addr, netip.Addr, map[netip.Addr]netip.Addr, func() bool, func(netip.Addr, uint16, uint16)) error
	directiveRetryBase        time.Duration
	directiveRetryMax         time.Duration
	listDirectIPv6Fn          func(*dataplane.NetNS, map[netip.Addr]struct{}) ([]dataplane.TCPSocket, error)
	listVIPSocketsFn          func(*dataplane.NetNS, netip.Addr, map[netip.Addr]struct{}) ([]dataplane.TCPSocket, error)
	probePodGPUBusyFn         func(context.Context, *corev1.Pod, []int) (bool, bool)
	ncclBusyThreshold         time.Duration
	rejectSupported           atomic.Bool
	statusReader              *gate.StatusReader

	trustedMu         sync.Mutex
	trustedGateHashes map[string]struct{}

	mu              sync.Mutex
	closed          bool
	lifecycleCtx    context.Context
	lifecycleCancel context.CancelFunc
	ncclWatchCancel context.CancelFunc
	pods            map[string]*gangPodState
	activeCuts      map[string]bool
	rollbackUntil   map[string]time.Time
	rollbackReason  map[string]string
	preemptNotify   map[preemptNotifyKey]preemptNotifyState
}

func selectGangKubeletPodsDir() string {
	// Prefer the host root mount path because /var/lib/kubelet/pods is mounted read-only in the agent DaemonSet.
	if altHostKubeletPodsDir != "" {
		if _, err := os.Stat(altHostKubeletPodsDir); err == nil {
			return altHostKubeletPodsDir
		}
	}
	return hostKubeletPodsDir
}

func isIPv6OnlyNode(node *corev1.Node) bool {
	if node == nil {
		return false
	}
	hasIPv4 := false
	hasIPv6 := false
	inspect := func(raw string) {
		p, err := netip.ParsePrefix(strings.TrimSpace(raw))
		if err != nil {
			return
		}
		if p.Addr().Is4() {
			hasIPv4 = true
		} else if p.Addr().Is6() && !p.Addr().Is4In6() {
			hasIPv6 = true
		}
	}
	for _, raw := range node.Spec.PodCIDRs {
		inspect(raw)
	}
	inspect(node.Spec.PodCIDR)
	return hasIPv6 && !hasIPv4
}

func (a *HibernautAgent) recordGangManagerInitDegraded(ctx context.Context, err error) {
	if a == nil || err == nil {
		return
	}
	if a.gangMgr != nil {
		a.gangMgr.close()
		a.gangMgr = nil
	}
	a.gangDegradedReason = err.Error()
	msg := fmt.Sprintf("Multi-node gang mode disabled on this node after startup preflight failure; single-node protection remains active: %v", err)
	a.log.Error(err, "WARNING: "+msg)
	if a.clientset == nil {
		return
	}
	nodeName := a.effectiveNodeName()
	var ref events.ObjectRef
	if nodeName != "" {
		ref = events.ObjectRef{
			APIVersion: "v1",
			Kind:       "Node",
			Name:       nodeName,
		}
	} else {
		podName := strings.TrimSpace(os.Getenv("POD_NAME"))
		podNS := strings.TrimSpace(os.Getenv("POD_NAMESPACE"))
		if podName == "" || podNS == "" {
			return
		}
		ref = events.ObjectRef{
			APIVersion: "v1",
			Kind:       "Pod",
			Name:       podName,
			Namespace:  podNS,
		}
	}
	evCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), 5*time.Second)
	defer cancel()
	events.Emit(evCtx, a.clientset, "hibernaut-agent", nodeName, corev1.EventTypeWarning, gang.ReasonDegraded, msg, ref)
}

func (a *HibernautAgent) initGangManagerWithRetry(ctx context.Context) error {
	if !strings.EqualFold(strings.TrimSpace(os.Getenv(gang.EnvMultiNodeEnabled)), "true") {
		return nil
	}
	if a.clientset != nil {
		if nodeName := a.effectiveNodeName(); nodeName != "" {
			nodeCtx, cancel := context.WithTimeout(ctx, 5*time.Second)
			node, nErr := a.clientset.CoreV1().Nodes().Get(nodeCtx, nodeName, metav1.GetOptions{})
			cancel()
			if nErr == nil && isIPv6OnlyNode(node) {
				return gangMgrInitPermanentError{err: fmt.Errorf("node %s has only IPv6 PodCIDRs; multi-node gang mode requires IPv4 Pod networking", nodeName)}
			}
		}
	}
	var lastErr error
	delay := gangMgrInitBaseRetryDelay
	for attempt := 1; attempt <= gangMgrInitMaxAttempts; attempt++ {
		if err := a.initGangManager(); err == nil {
			return nil
		} else {
			lastErr = err
			var permErr gangMgrInitPermanentError
			if errors.As(err, &permErr) || attempt == gangMgrInitMaxAttempts {
				break
			}
			a.log.Info("Retrying agent multi-node gang manager initialization", "attempt", attempt, "delay", delay.String(), "error", err.Error())
			timer := time.NewTimer(delay)
			select {
			case <-ctx.Done():
				timer.Stop()
				return fmt.Errorf("agent multi-node init cancelled: %w (last error: %v)", ctx.Err(), lastErr)
			case <-timer.C:
			}
			delay *= 2
		}
	}
	return lastErr
}

func (a *HibernautAgent) initGangManager() error {
	if !strings.EqualFold(strings.TrimSpace(os.Getenv(gang.EnvMultiNodeEnabled)), "true") {
		return nil
	}
	primerMode, err := gang.ParseConntrackPrimer(os.Getenv(gang.EnvMultiNodeConntrackPrimer))
	if err != nil {
		return gangMgrInitPermanentError{err: err}
	}
	mssFixMode, err := gang.ParseRestoreMSSFix(os.Getenv(gang.EnvMultiNodeRestoreMSSFix))
	if err != nil {
		return gangMgrInitPermanentError{err: err}
	}
	restoreBarrierTimeout, err := gang.ParseRestoreBarrierTimeout(os.Getenv(gang.EnvMultiNodeRestoreBarrierTimeout))
	if err != nil {
		return gangMgrInitPermanentError{err: err}
	}
	podsDir := selectGangKubeletPodsDir()
	rootFD, err := unix.Open(podsDir, unix.O_RDONLY|unix.O_DIRECTORY|unix.O_CLOEXEC, 0)
	if err != nil {
		openErr := fmt.Errorf("open kubelet pods dir %s: %w", podsDir, err)
		if errors.Is(err, unix.ENOENT) || errors.Is(err, unix.ENOTDIR) || os.IsNotExist(err) {
			return gangMgrInitPermanentError{err: openErr}
		}
		return openErr
	}
	sr := gate.NewStatusReader()
	lifecycleCtx, lifecycleCancel := context.WithCancel(context.Background())
	mgr := &gangManager{
		agent:                 a,
		podsRootFD:            rootFD,
		rayEnabled:            strings.EqualFold(strings.TrimSpace(os.Getenv(gang.EnvMultiNodeRayEnabled)), "true"),
		primerMode:            primerMode,
		mssFixMode:            mssFixMode,
		restoreBarrierTimeout: restoreBarrierTimeout,
		detectCiliumFn:        dataplane.DetectCilium,
		filterCUDAPIDs: func(ctx context.Context, pids []int) ([]int, error) {
			return cuda.FilterProcessesChecked(ctx, pids, a.log)
		},
		statusReader:      sr,
		trustedGateHashes: make(map[string]struct{}),
		lifecycleCtx:      lifecycleCtx,
		lifecycleCancel:   lifecycleCancel,
		pods:              make(map[string]*gangPodState),
	}
	mgr.ciliumDetected.Store(mgr.detectCiliumFn())
	if probeGangRejectSupportFn != nil {
		mgr.rejectSupported.Store(probeGangRejectSupportFn())
	}
	mgr.refreshTrustedGateHashes()
	sr.SetTrustedFileChecker(mgr.verifyTrustedGateFile)
	a.gangMgr = mgr
	a.log.Info("Enabled agent multi-node gang manager",
		"podsDir", podsDir,
		"rayEnabled", a.gangMgr.rayEnabled,
		"conntrackPrimer", primerMode,
		"restoreMssFix", mssFixMode,
		"ciliumDetected", a.gangMgr.ciliumDetected.Load(),
		"rejectSupported", a.gangMgr.rejectSupported.Load())
	return nil
}

func (m *gangManager) recordTrustedGateHash(sum string) {
	if m == nil || sum == "" {
		return
	}
	m.trustedMu.Lock()
	if m.trustedGateHashes == nil {
		m.trustedGateHashes = make(map[string]struct{})
	}
	m.trustedGateHashes[sum] = struct{}{}
	m.trustedMu.Unlock()
}

func (m *gangManager) refreshTrustedGateHashes() {
	for _, p := range []string{filepath.Join(hostSnapshotCudaDir, gang.GateLibName), bundledGateLibPath} {
		if sum, err := gate.HashBoundedGateFile(p); err == nil && sum != "" {
			m.recordTrustedGateHash(sum)
		}
	}
}

func (m *gangManager) verifyTrustedGateFile(_, _ uint64, _, mode uint32, mapFilePath string) error {
	// hibernaut-gang-init runs non-root (65532 or pod.spec.securityContext.runAsUser) when copying
	// libhibernaut_nccl_gate.so into the read-only-for-app snapshot-cuda emptyDir, so pin trust by
	// rejecting group/other write bits and matching SHA-256 strictly against the node's installed copy.
	if mode&0o022 != 0 {
		return gate.MarkDeterministicError(fmt.Errorf("%w: mapped gate library %s has group/other write bits set (mode=%#o)", errUntrustedGateFile, mapFilePath, mode&0o7777))
	}
	sum, err := gate.HashBoundedGateFile(mapFilePath)
	if err != nil {
		return err
	}
	m.refreshTrustedGateHashes()
	m.trustedMu.Lock()
	_, ok := m.trustedGateHashes[sum]
	hasAny := len(m.trustedGateHashes) > 0
	m.trustedMu.Unlock()
	if !ok {
		if !hasAny {
			return fmt.Errorf("%w: no trusted gate library copy found on node to verify %s", errUntrustedGateFile, mapFilePath)
		}
		return gate.MarkDeterministicError(fmt.Errorf("%w: mapped gate library %s sha256 %s does not match trusted installed copy", errUntrustedGateFile, mapFilePath, sum))
	}
	return nil
}

func (m *gangManager) warnUntrustedGateOnce(pod *corev1.Pod, err error) {
	if m == nil || pod == nil || !errors.Is(err, errUntrustedGateFile) {
		return
	}
	m.mu.Lock()
	st := m.pods[string(pod.UID)]
	m.mu.Unlock()
	if st != nil {
		st.mu.Lock()
		if st.untrustedGateWarned {
			st.mu.Unlock()
			return
		}
		st.untrustedGateWarned = true
		st.mu.Unlock()
	}
	if m.agent != nil {
		m.agent.log.Info("Warning: rejected mapped NCCL gate library", "pod", pod.Name, "error", err.Error())
	}
	m.emitGangWarning(pod, "GangUntrustedGateLibrary", err.Error())
}

func (m *gangManager) shouldUseRouteMSSFix() bool {
	if m == nil {
		return false
	}
	return m.mssFixMode == gang.MSSFixRoute || m.mssFixMode == gang.MSSFixBoth || m.forceRouteMSS.Load()
}

func markGangPodStateDeletedLocked(st *gangPodState, cancelAlign bool) {
	st.deleted = true
	st.stopDirectiveRetryLocked()
	if cancelAlign && st.alignCancel != nil {
		st.alignCancel()
		st.alignCancel = nil
	}
	if st.mappedCancel != nil {
		st.mappedCancel()
		st.mappedCancel = nil
	}
	st.mappedPendingRev = 0
	if st.openCancel != nil {
		st.openCancel()
		st.openCancel = nil
	}
	st.openPendingRev = 0
	if st.primerCancel != nil {
		st.primerCancel()
		st.primerCancel = nil
	}
	if st.ncclReportCancel != nil {
		st.ncclReportCancel()
		st.ncclReportCancel = nil
	}
	if st.captureRefs == 0 {
		st.closeLocked()
	} else {
		st.broadcastLocked()
	}
}

func markGangPodStateDeleted(st *gangPodState, cancelAlign bool) {
	if st == nil {
		return
	}
	st.mu.Lock()
	markGangPodStateDeletedLocked(st, cancelAlign)
	st.mu.Unlock()
}

func (m *gangManager) close() {
	if m == nil {
		return
	}
	m.mu.Lock()
	m.closed = true
	// Cancel detached reconciles before locking each st.mu so blocked container
	// resolution releases st.mu instead of deadlocking shutdown.
	if m.lifecycleCancel != nil {
		m.lifecycleCancel()
		m.lifecycleCancel = nil
	}
	for uid, st := range m.pods {
		markGangPodStateDeleted(st, true)
		delete(m.pods, uid)
	}
	if m.ncclWatchCancel != nil {
		m.ncclWatchCancel()
		m.ncclWatchCancel = nil
	}
	clear(m.activeCuts)
	clear(m.rollbackUntil)
	clear(m.rollbackReason)
	clear(m.preemptNotify)
	m.mu.Unlock()
	m.podsRootMu.Lock()
	if m.podsRootFD >= 0 {
		_ = unix.Close(m.podsRootFD)
		m.podsRootFD = -1
	}
	m.podsRootMu.Unlock()
}

func (m *gangManager) getOrCreateState(pod *corev1.Pod) (*gangPodState, error) {
	if m == nil {
		return nil, fmt.Errorf("gang manager is unavailable")
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	return m.getOrCreateStateLocked(pod)
}

func (m *gangManager) getOrCreateStateLocked(pod *corev1.Pod) (*gangPodState, error) {
	if m.closed {
		return nil, fmt.Errorf("gang manager is closed")
	}
	ident, ok := parsePodGangIdentity(pod)
	if !ok {
		return nil, nil
	}
	uid := string(pod.UID)
	if st, exists := m.pods[uid]; exists {
		st.mu.Lock()
		st.pod = pod.DeepCopy()
		if ip, ok := gang.SelectPodIPv4(pod); ok {
			st.podIP = ip
		}
		if dir, hasDir := parsePodDirective(pod); hasDir && dir.CIDR != "" {
			if parsed, err := gang.ParseVIPCIDR(dir.CIDR); err == nil {
				st.cidr = parsed
			}
		}
		if st.isRestorePod && !st.restoreActive && st.restoreFailedGen == 0 &&
			(strings.TrimSpace(pod.Annotations[annRestoreDone]) == "true" ||
				strings.TrimSpace(pod.Annotations["hibernaut.gke.io/cold-restarted"]) == "true" ||
				(m.agent != nil && m.agent.hasInMemoryCompletedRestore(uid))) {
			st.isRestorePod = false
		}
		st.mu.Unlock()
		return st, nil
	}
	st, err := newGangPodState(pod, ident)
	if err != nil {
		return nil, err
	}
	if st.isRestorePod && ((m.agent != nil && m.agent.hasInMemoryCompletedRestore(uid)) || podHasLocalRestoreCompleteSentinel(pod)) {
		st.isRestorePod = false
	}
	if m.pods == nil {
		m.pods = make(map[string]*gangPodState)
	}
	m.pods[uid] = st
	return st, nil
}

// markPodRestoreCompleted releases the restore fence for an already-restored
// gang member (for example after an agent restart before restore-done is
// patched) and replays any unapplied directive. Callers must populate resumedAt
// first so a concurrent state creation observes hasInMemoryCompletedRestore.
// Active or failed restores are never released.
func (m *gangManager) markPodRestoreCompleted(ctx context.Context, pod *corev1.Pod) {
	if m == nil || pod == nil || !isGangPod(pod) {
		return
	}
	if ctx == nil {
		ctx = context.Background()
	}
	m.mu.Lock()
	if m.closed {
		m.mu.Unlock()
		return
	}
	st := m.pods[string(pod.UID)]
	if st != nil && m.lifecycleCtx == nil {
		m.lifecycleCtx, m.lifecycleCancel = context.WithCancel(context.Background())
	}
	mgrCtx := m.lifecycleCtx
	m.mu.Unlock()
	if st == nil {
		return
	}
	st.mu.Lock()
	if st.deleted || st.restoreActive || st.restoreFailedGen > 0 {
		st.mu.Unlock()
		return
	}
	st.isRestorePod = false
	needsReplay := false
	var pending *gang.Directive
	if !st.directiveApplied {
		if st.directive != nil {
			cp := *st.directive
			cp.Peers = maps.Clone(st.directive.Peers)
			cp.Stale = slices.Clone(st.directive.Stale)
			pending = &cp
			needsReplay = true
		} else if dir, ok := parsePodDirective(pod); ok {
			cp := *dir
			cp.Peers = maps.Clone(dir.Peers)
			cp.Stale = slices.Clone(dir.Stale)
			pending = &cp
			needsReplay = true
		}
	}
	hasDataplane := st.netns != nil && st.cmdPage != nil && st.uplink.Name != "" && st.podIP.IsValid()
	st.mu.Unlock()
	if needsReplay && pending != nil && hasDataplane {
		m.applyDirective(ctx, st, pending)
	} else if !hasDataplane {
		podCopy := pod.DeepCopy()
		go func() {
			rCtx, cancel := context.WithTimeout(mgrCtx, detachedReconcileTimeout)
			defer cancel()
			m.reconcilePod(rCtx, podCopy)
		}()
	}
}

func (m *gangManager) directiveForPod(pod *corev1.Pod) *gang.Directive {
	if pod == nil {
		return nil
	}
	var cached *gang.Directive
	if m != nil {
		m.mu.Lock()
		st := m.pods[string(pod.UID)]
		m.mu.Unlock()
		if st != nil {
			st.mu.Lock()
			if st.directive != nil {
				cp := *st.directive
				cached = &cp
			}
			st.mu.Unlock()
		}
	}
	if podDir, ok := parsePodDirective(pod); ok {
		if cached == nil || ((cached.Gang == "" || podDir.Gang == cached.Gang) &&
			(podDir.Gen > cached.Gen || (podDir.Gen == cached.Gen && podDir.Rev > cached.Rev))) {
			return podDir
		}
	}
	return cached
}

func (m *gangManager) onPodEvent(ctx context.Context, obj interface{}) {
	if m == nil {
		return
	}
	pod, ok := obj.(*corev1.Pod)
	if !ok || !isGangPod(pod) {
		return
	}
	if pod.Status.Phase == corev1.PodSucceeded || pod.Status.Phase == corev1.PodFailed {
		m.onPodDelete(pod)
		return
	}
	go m.reconcilePod(ctx, pod.DeepCopy())
}

func (m *gangManager) onPodDelete(obj interface{}) {
	if m == nil || obj == nil {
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
	uid := string(pod.UID)
	m.mu.Lock()
	st := m.pods[uid]
	delete(m.pods, uid)
	delete(m.rollbackUntil, uid)
	delete(m.rollbackReason, uid)
	m.deletePreemptNotifyForUIDLocked(uid)
	m.mu.Unlock()
	markGangPodStateDeleted(st, false)
}

func (m *gangManager) sweepMissingPods(seenUIDs map[string]struct{}) {
	if m == nil {
		return
	}
	var lister corelisters.PodLister
	if m.agent != nil && m.agent.podLister != nil && (m.agent.podInformerSynced == nil || m.agent.podInformerSynced()) {
		lister = m.agent.podLister
	}
	m.mu.Lock()
	var removed []*gangPodState
	for uid, st := range m.pods {
		if _, ok := seenUIDs[uid]; ok {
			continue
		}
		st.mu.Lock()
		hasRefs := st.captureRefs > 0
		var ns, name string
		if st.pod != nil {
			ns = st.pod.Namespace
			name = st.pod.Name
		}
		st.mu.Unlock()
		if hasRefs {
			continue
		}
		if lister != nil && ns != "" && name != "" {
			if cur, err := lister.Pods(ns).Get(name); err == nil && cur != nil && string(cur.UID) == uid &&
				cur.Status.Phase != corev1.PodSucceeded && cur.Status.Phase != corev1.PodFailed {
				continue
			}
		}
		delete(m.pods, uid)
		delete(m.rollbackUntil, uid)
		delete(m.rollbackReason, uid)
		m.deletePreemptNotifyForUIDLocked(uid)
		removed = append(removed, st)
	}
	m.mu.Unlock()
	for _, st := range removed {
		markGangPodStateDeleted(st, false)
	}
}

func (m *gangManager) reconcilePod(ctx context.Context, pod *corev1.Pod) {
	if m == nil || pod == nil {
		return
	}
	var (
		st  *gangPodState
		err error
	)
	if m.agent != nil && m.agent.podLister != nil {
		m.mu.Lock()
		if m.closed {
			m.mu.Unlock()
			return
		}
		cur, lErr := m.agent.podLister.Pods(pod.Namespace).Get(pod.Name)
		if lErr != nil || cur == nil || cur.UID != pod.UID ||
			cur.Status.Phase == corev1.PodSucceeded || cur.Status.Phase == corev1.PodFailed {
			m.mu.Unlock()
			return
		}
		pod = cur.DeepCopy()
		st, err = m.getOrCreateStateLocked(pod)
		m.mu.Unlock()
	} else {
		st, err = m.getOrCreateState(pod)
	}
	if err != nil || st == nil {
		return
	}
	if pod.DeletionTimestamp != nil {
		st.mu.Lock()
		if !st.terminating {
			st.terminating = true
			st.broadcastLocked()
		}
		st.mu.Unlock()
	}
	// While a retired netns is fenced during an active operation, or when a
	// newer-generation directive supersedes a failed restore latch, ingest the
	// Pod directive before ensure so recovery cannot deadlock or skip setup.
	st.mu.Lock()
	netnsFenced := st.netnsFailed && st.netns == nil
	failedGen := st.restoreFailedGen
	st.mu.Unlock()
	if netnsFenced || failedGen > 0 {
		if dir, ok := parsePodDirective(pod); ok && (netnsFenced || dir.Gen > failedGen) {
			m.applyDirective(ctx, st, dir)
		}
	}
	ensureFn := m.ensureDataplaneFn
	if ensureFn == nil {
		ensureFn = m.ensurePodDataplaneAndCmd
	}
	if err := ensureFn(ctx, st, pod, false); err != nil {
		return
	}
	if dir, ok := parsePodDirective(pod); ok {
		m.applyDirective(ctx, st, dir)
	}
	st.mu.Lock()
	needReady := !st.readyReported && !st.isRestorePod && st.podIP.IsValid() &&
		(st.directive == nil || st.directive.Phase == gang.PhaseForming || st.directive.Phase == gang.PhaseRunning)
	gen := st.ident.gen
	if st.directive != nil {
		gen = st.directive.Gen
	}
	podSnap := st.pod.DeepCopy()
	st.mu.Unlock()

	if needReady {
		m.reportMemberReadyIfClean(ctx, st, podSnap, gen, false)
	}
}

func (m *gangManager) openPodNetNS(netnsPath string, hostPID int) (*dataplane.NetNS, error) {
	if m.openPodNetNSFn != nil {
		return m.openPodNetNSFn(netnsPath, hostPID)
	}
	return dataplane.OpenPodNetNS(netnsPath, hostPID)
}

func (m *gangManager) statNetNSInode(hostPID int) (uint64, uint64, error) {
	if m.statNetNSInodeFn != nil {
		return m.statNetNSInodeFn(hostPID)
	}
	var st unix.Stat_t
	if err := unix.Stat(filepath.Join("/proc", strconv.Itoa(hostPID), "ns", "net"), &st); err != nil {
		return 0, 0, err
	}
	return st.Dev, st.Ino, nil
}

func (m *gangManager) ensurePodDataplaneAndCmd(ctx context.Context, st *gangPodState, pod *corev1.Pod, forceHold bool) error {
	st.mu.Lock()
	failReq, err := m.ensurePodDataplaneAndCmdLocked(ctx, st, pod, forceHold)
	st.mu.Unlock()
	if failReq != nil {
		baseCtx := ctx
		if baseCtx == nil {
			baseCtx = context.Background()
		}
		repCtx, cancel := context.WithTimeout(context.WithoutCancel(baseCtx), 5*time.Second)
		_, _, _ = m.reportAndApply(repCtx, st, *failReq)
		cancel()
	}
	return err
}

func isGangActiveNetNSPhase(dir *gang.Directive) bool {
	return dir != nil && (dir.Phase == gang.PhaseQuiescing ||
		dir.Phase == gang.PhaseCutting ||
		dir.Phase == gang.PhaseHoldM1 ||
		dir.Phase == gang.PhaseEscalating ||
		dir.Phase == gang.PhaseResuming)
}

func (m *gangManager) ensurePodDataplaneAndCmdLocked(ctx context.Context, st *gangPodState, pod *corev1.Pod, forceHold bool) (*gang.ReportRequest, error) {
	if st.deleted {
		return nil, fmt.Errorf("pod %s/%s state deleted", pod.Namespace, pod.Name)
	}
	if st.netns != nil {
		if cid := activePodContainerID(pod); cid != "" && cid != st.netnsCID && m.agent != nil && m.agent.rt != nil {
			hostPID, ociSpec, err := m.agent.rt.ResolveContainer(ctx, cid)
			if err != nil {
				return nil, fmt.Errorf("resolve container %s: %w", cid, err)
			}
			if hostPID <= 1 {
				return nil, fmt.Errorf("resolve container %s returned invalid host PID %d", cid, hostPID)
			}
			newDev, newIno, err := m.statNetNSInode(hostPID)
			if err != nil {
				return nil, fmt.Errorf("stat netns for container %s pid %d: %w", cid, hostPID, err)
			}
			oldDev, oldIno := st.netns.Inode()
			if newDev == oldDev && newIno == oldIno {
				st.netnsCID = cid
			} else {
				inActivePhase := isGangActiveNetNSPhase(st.directive)
				if st.restoreActive || (st.captureRefs > 0 && inActivePhase) {
					st.retireNetNSLocked()
					gen := st.ident.gen
					if st.directive != nil && st.directive.Gen > 0 {
						gen = st.directive.Gen
					}
					detail := fmt.Sprintf("pod %s/%s network namespace changed from %d:%d to %d:%d (container %s) during active gang operation",
						pod.Namespace, pod.Name, oldDev, oldIno, newDev, newIno, cid)
					st.netnsFailed = true
					st.netnsFailedGen = gen
					st.netnsFailedDetail = detail
					return &gang.ReportRequest{
						PodNamespace:   pod.Namespace,
						PodName:        pod.Name,
						ExpectedPodUID: string(pod.UID),
						Gang:           gang.ActionRef{ID: st.ident.id, Index: st.ident.index, Gen: gen},
						State:          gang.MemberFailed,
						Detail:         detail,
					}, errors.New(detail)
				}
				netnsPath := ""
				if ociSpec != nil && ociSpec.Linux != nil {
					for _, ns := range ociSpec.Linux.Namespaces {
						if ns.Type == "network" && strings.TrimSpace(ns.Path) != "" {
							netnsPath = strings.TrimSpace(ns.Path)
							break
						}
					}
				}
				newNS, err := m.openPodNetNS(netnsPath, hostPID)
				if err != nil {
					return nil, err
				}
				st.retireNetNSLocked()
				st.netns = newNS
				st.netnsCID = cid
			}
		}
	}
	if st.netns == nil && st.netnsFailed {
		inActivePhase := isGangActiveNetNSPhase(st.directive)
		curGen := st.ident.gen
		if st.directive != nil && st.directive.Gen > 0 {
			curGen = st.directive.Gen
		}
		if (st.restoreActive || (st.captureRefs > 0 && inActivePhase)) && curGen == st.netnsFailedGen {
			return &gang.ReportRequest{
				PodNamespace:   pod.Namespace,
				PodName:        pod.Name,
				ExpectedPodUID: string(pod.UID),
				Gang:           gang.ActionRef{ID: st.ident.id, Index: st.ident.index, Gen: curGen},
				State:          gang.MemberFailed,
				Detail:         st.netnsFailedDetail,
			}, errors.New(st.netnsFailedDetail)
		}
		st.netnsFailed = false
		st.netnsFailedGen = 0
		st.netnsFailedDetail = ""
	}
	if !forceHold && st.restoreActive {
		return nil, nil
	}
	if !forceHold && st.restoreFailedGen > 0 && (st.directive == nil || st.directive.Gen <= st.restoreFailedGen) {
		return nil, nil
	}
	if !st.podIP.IsValid() {
		if ip, ok := gang.SelectPodIPv4(pod); ok {
			st.podIP = ip
		} else if strings.TrimSpace(pod.Status.PodIP) != "" && len(pod.Status.PodIPs) == 0 &&
			m.agent != nil && m.agent.clientset != nil && pod.Name != "" {
			getCtx, cancel := context.WithTimeout(ctx, 3*time.Second)
			livePod, gErr := m.agent.clientset.CoreV1().Pods(pod.Namespace).Get(getCtx, pod.Name, metav1.GetOptions{})
			cancel()
			if gErr == nil && livePod != nil && (pod.UID == "" || livePod.UID == pod.UID) {
				if liveIP, liveOK := gang.SelectPodIPv4(livePod); liveOK {
					st.podIP = liveIP
					st.pod = livePod.DeepCopy()
				}
			}
		}
	}
	if !st.podIP.IsValid() {
		return nil, fmt.Errorf("pod %s/%s waiting for IPv4 PodIP", pod.Namespace, pod.Name)
	}
	if st.netns == nil {
		cid := activePodContainerID(pod)
		if cid == "" || m.agent == nil || m.agent.rt == nil {
			return nil, fmt.Errorf("pod %s/%s has no active container yet", pod.Namespace, pod.Name)
		}
		hostPID, ociSpec, err := m.agent.rt.ResolveContainer(ctx, cid)
		if err != nil {
			return nil, fmt.Errorf("resolve container %s: %w", cid, err)
		}
		if hostPID <= 1 {
			return nil, fmt.Errorf("resolve container %s returned invalid host PID %d", cid, hostPID)
		}
		netnsPath := ""
		if ociSpec != nil && ociSpec.Linux != nil {
			for _, ns := range ociSpec.Linux.Namespaces {
				if ns.Type == "network" && strings.TrimSpace(ns.Path) != "" {
					netnsPath = strings.TrimSpace(ns.Path)
					break
				}
			}
		}
		ns, err := m.openPodNetNS(netnsPath, hostPID)
		if err != nil {
			return nil, err
		}
		st.netns = ns
		st.netnsCID = cid
	}
	if !st.rtoCapChecked {
		applySysctls := m.applyTCPSysctlsFn
		if applySysctls == nil {
			applySysctls = dataplane.ApplyTCPSysctls
		}
		supported, err := applySysctls(st.netns)
		if err != nil {
			return nil, err
		}
		if !supported && m.agent != nil {
			m.agent.log.Info("Kernel lacks net.ipv4.tcp_rto_max_ms; keeping default TCP retry sysctls", "pod", pod.Name)
		}
		disableMTU := m.disableTCPMTUProbingFn
		if disableMTU == nil {
			disableMTU = dataplane.DisableTCPMTUProbing
		}
		mtuProbingSupported, err := disableMTU(st.netns)
		if err != nil {
			return nil, err
		}
		if !mtuProbingSupported && m.agent != nil {
			m.agent.log.Info("Kernel lacks net.ipv4.tcp_mtu_probing; keeping default TCP MTU probing sysctl", "pod", pod.Name)
		}
		st.rtoCapChecked = true
	}
	routeMTU := 0
	if forceHold && m.shouldUseRouteMSSFix() {
		if up, err := dataplane.DiscoverUplink(st.netns); err == nil && up.MTU > 600 {
			routeMTU = up.MTU - routeMSSFallbackDelta
			st.routeMTUActive = true
		}
	}
	ensureLink := m.ensureVIPLinkAndRouteFn
	if ensureLink == nil {
		ensureLink = dataplane.EnsureVIPLinkAndRoute
	}
	uplink, err := ensureLink(st.netns, st.cidr, st.vip, routeMTU)
	if err != nil {
		return nil, err
	}
	st.uplink = uplink

	initMode := gate.ModeOpen
	if forceHold || st.isRestorePod {
		initMode = gate.ModeHold
	}
	initGen := st.ident.gen
	initTarget := uint64(0)
	if st.directive != nil {
		initGen = st.directive.Gen
		initTarget = st.directive.Target
		if !forceHold && !st.isRestorePod {
			if gm, gmErr := gate.ModeFromString(st.directive.Gate); gmErr == nil {
				initMode = gm
			}
		}
	}
	if st.cmdPage == nil {
		var initialCmd *gate.Command
		if forceHold || st.isRestorePod || st.directive != nil {
			initialCmd = &gate.Command{
				Mode:   initMode,
				Gen:    initGen,
				Target: initTarget,
			}
		}
		m.podsRootMu.RLock()
		cp, err := gate.OpenCmdPage(m.podsRootFD, string(pod.UID), initialCmd)
		m.podsRootMu.RUnlock()
		if err != nil {
			return nil, err
		}
		st.cmdPage = cp
	} else if forceHold {
		if err := st.cmdPage.Write(gate.ModeHold, initGen, initTarget, 0); err != nil {
			return nil, err
		}
	}

	if err := m.applyNFTLocked(st, st.directive, forceHold || st.isRestorePod); err != nil {
		return nil, err
	}
	ensureReady := m.ensureReadyMarkerFn
	if ensureReady == nil {
		ensureReady = dataplane.EnsureReadyMarker
	}
	return nil, ensureReady(st.netns)
}

func (m *gangManager) readCounters(ns *dataplane.NetNS) (dataplane.CounterSnapshot, error) {
	if m.readCountersFn != nil {
		return m.readCountersFn(ns)
	}
	return dataplane.ReadCounters(ns)
}

func (m *gangManager) applyRuleset(ns *dataplane.NetNS, plan *dataplane.RulesetPlan) (bool, error) {
	if m.applyRulesetFn != nil {
		return m.applyRulesetFn(ns, plan)
	}
	return dataplane.ApplyRulesetWithFallback(ns, plan)
}

func (m *gangManager) listDirectIPv6PeerSockets(ns *dataplane.NetNS, peerIPv6s map[netip.Addr]struct{}) ([]dataplane.TCPSocket, error) {
	if m.listDirectIPv6Fn != nil {
		return m.listDirectIPv6Fn(ns, peerIPv6s)
	}
	return dataplane.ListDirectIPv6PeerSockets(ns, peerIPv6s)
}

func (m *gangManager) applyNFTLocked(st *gangPodState, dir *gang.Directive, forceClosed bool) error {
	if st.netns == nil || st.uplink.Name == "" || !st.podIP.IsValid() {
		return fmt.Errorf("pod dataplane not initialized")
	}
	cfg := dataplane.RulesetConfig{
		VIPCIDR:         st.cidr,
		SelfVIP:         st.vip,
		SelfPodIP:       st.podIP,
		Uplink:          st.uplink.Name,
		RejectSupported: m.rejectSupported.Load(),
	}
	allPlugged := true
	if dir != nil && !forceClosed {
		for idxStr, pe := range dir.Peers {
			idx, err := strconv.Atoi(idxStr)
			if err != nil {
				continue
			}
			peerVIP, err := gang.MemberVIP(st.cidr, idx)
			if err != nil {
				continue
			}
			peerIP, err := netip.ParseAddr(strings.TrimSpace(pe.IP))
			if err != nil || !peerIP.Unmap().Is4() {
				continue
			}
			cfg.Peers = append(cfg.Peers, dataplane.PeerMapping{
				VIP:   peerVIP,
				PodIP: peerIP.Unmap(),
				Plug:  pe.Plug,
			})
			if !pe.Plug {
				allPlugged = false
			}
		}
		for _, rawStale := range dir.Stale {
			if sip, err := netip.ParseAddr(strings.TrimSpace(rawStale)); err == nil && sip.Unmap().Is4() {
				cfg.StalePeerIPs = append(cfg.StalePeerIPs, sip.Unmap())
			}
		}
	}
	plan, err := dataplane.BuildRulesetPlan(cfg)
	if err != nil {
		return err
	}
	prev, prevErr := m.readCounters(st.netns)
	usedDropFallback, err := m.applyRuleset(st.netns, plan)
	if err != nil {
		return err
	}
	if prevErr == nil && !prev.IsZero() {
		st.totalCounters = st.totalCounters.Add(prev)
		if prev.DirectSYN > 0 {
			m.emitGangWarning(st.pod, gang.ReasonDirectPeerConnect,
				fmt.Sprintf("Blocked %d direct TCP SYN packet(s) to peer Pod IP(s); use per-Pod hostnames mapped to VIPs", prev.DirectSYN))
		}
		if (prev.VIPLeak > 0 || prev.NonTCP > 0 || prev.BadSrc > 0 || prev.Unmapped > 0) && m.agent != nil {
			podName := ""
			if st.pod != nil {
				podName = st.pod.Name
			}
			m.agent.log.Info("Observed non-zero gang nftables drop counters before ruleset replacement",
				"pod", podName,
				"deltaVIPLeak", prev.VIPLeak,
				"deltaNonTCP", prev.NonTCP,
				"deltaBadSrc", prev.BadSrc,
				"deltaUnmapped", prev.Unmapped,
				"totalVIPLeak", st.totalCounters.VIPLeak,
				"totalDirectSYN", st.totalCounters.DirectSYN,
				"totalNonTCP", st.totalCounters.NonTCP,
				"totalBadSrc", st.totalCounters.BadSrc,
				"totalUnmapped", st.totalCounters.Unmapped)
		}
	}
	if usedDropFallback {
		m.rejectSupported.Store(false)
		if m.agent != nil {
			podName := ""
			if st.pod != nil {
				podName = st.pod.Name
			}
			m.agent.log.Info("Kernel rejected nftables TCP reset expression; fell back atomically to scoped drop", "pod", podName)
		}
	}
	st.plugged = allPlugged
	if allPlugged && dir != nil {
		st.pluggedGen = dir.Gen
	}
	return nil
}

func (m *gangManager) scheduleDirectiveRetryLocked(ctx context.Context, st *gangPodState, dir gang.Directive) bool {
	if st.deleted || st.directiveRetryAttempts >= directiveRetryMaxAttempts {
		return false
	}
	base := m.directiveRetryBase
	if base <= 0 {
		base = directiveRetryBaseDelay
	}
	maxDelay := m.directiveRetryMax
	if maxDelay <= 0 {
		maxDelay = directiveRetryMaxDelay
	}
	shift := min(st.directiveRetryAttempts, 6)
	delay := min(base<<shift, maxDelay)
	st.directiveRetryAttempts++
	st.stopDirectiveRetryLocked()
	retryCtx := context.WithoutCancel(ctx)
	st.directiveRetryTimer = time.AfterFunc(delay, func() {
		d := dir
		m.applyDirective(retryCtx, st, &d)
	})
	return true
}

func (m *gangManager) applyDirective(ctx context.Context, st *gangPodState, dir *gang.Directive) {
	if m == nil || st == nil || dir == nil {
		return
	}
	if ctx == nil {
		ctx = context.Background()
	}
	st.mu.Lock()
	if st.deleted {
		st.mu.Unlock()
		return
	}
	prevGen := uint64(0)
	prevResumingOpen := false
	isNewDir := true
	if st.directive != nil {
		prevGen = st.directive.Gen
		prevResumingOpen = st.directive.Phase == gang.PhaseResuming && st.directive.Gate == gang.GateOpen
		if dir.Gen < st.directive.Gen || (dir.Gen == st.directive.Gen && (dir.Rev < st.directive.Rev || (dir.Rev == st.directive.Rev && st.directiveApplied))) {
			st.mu.Unlock()
			return
		}
		isNewDir = dir.Gen != st.directive.Gen || dir.Rev != st.directive.Rev
	}
	cp := *dir
	st.directive = &cp
	st.directiveApplied = false
	st.stopDirectiveRetryLocked()
	if isNewDir {
		st.directiveRetryAttempts = 0
		st.directiveRetryWarned = false
		if st.mappedCancel != nil {
			st.mappedCancel()
			st.mappedCancel = nil
		}
		st.mappedPendingRev = 0
		keepRestoreOpen := st.restoreActive && prevResumingOpen && dir.Gen == prevGen &&
			dir.Phase == gang.PhaseResuming && dir.Gate == gang.GateOpen
		if !keepRestoreOpen {
			if st.openCancel != nil {
				st.openCancel()
				st.openCancel = nil
			}
			st.openPendingRev = 0
		}
	}
	if st.restoreFailedGen > 0 && dir.Gen > st.restoreFailedGen {
		st.restoreFailedGen = 0
	}
	if dir.Phase == gang.PhaseForming {
		if prevGen > 0 && dir.Gen > prevGen {
			st.readyReported = false
		}
		if !st.restoreActive && (st.restoreFailedGen == 0 || dir.Gen > st.restoreFailedGen) {
			st.isRestorePod = false
		}
	}
	if dir.CIDR != "" {
		if parsed, err := gang.ParseVIPCIDR(dir.CIDR); err == nil {
			st.cidr = parsed
		}
	}
	st.broadcastLocked()

	if dir.Phase != gang.PhaseQuiescing && st.alignCancel != nil {
		st.alignCancel()
		st.alignCancel = nil
	}
	if dir.Phase != gang.PhaseRunning && dir.Phase != gang.PhaseResuming && st.primerCancel != nil {
		st.primerCancel()
		st.primerCancel = nil
	}

	if st.restoreActive || st.isRestorePod || (st.restoreFailedGen > 0 && dir.Gen <= st.restoreFailedGen) {
		// gangAfterRestore synchronously drives map, open, wake, and acks before Resumed;
		// unresolved or failed restore incarnations stay fenced from survivor apply/ack.
		st.mu.Unlock()
		return
	}
	if st.netns == nil || st.cmdPage == nil {
		st.mu.Unlock()
		return
	}

	writeCmd := func() error {
		gm, err := gate.ModeFromString(dir.Gate)
		if err != nil {
			return nil
		}
		if m.writeCmdPageFn != nil {
			return m.writeCmdPageFn(st.cmdPage, gm, dir.Gen, dir.Target, 0)
		}
		return st.cmdPage.Write(gm, dir.Gen, dir.Target, 0)
	}
	var applyErr error
	if dir.Gate == gang.GateOpen {
		// Install the updated nftables ruleset before opening the gate so traffic
		// never resumes against a stale or plugged peer map on nft failure.
		if err := m.applyNFTLocked(st, dir, dir.Phase == gang.PhaseSuspended); err != nil {
			applyErr = fmt.Errorf("apply nftables ruleset: %w", err)
		} else if err := writeCmd(); err != nil {
			applyErr = fmt.Errorf("write gang command page: %w", err)
		}
	} else {
		if err := writeCmd(); err != nil {
			applyErr = fmt.Errorf("write gang command page: %w", err)
		} else if err := m.applyNFTLocked(st, dir, dir.Phase == gang.PhaseSuspended); err != nil {
			applyErr = fmt.Errorf("apply nftables ruleset: %w", err)
		}
	}
	if applyErr != nil {
		podName := ""
		var podSnap *corev1.Pod
		if st.pod != nil {
			podName = st.pod.Name
		}
		attempt := st.directiveRetryAttempts + 1
		st.directiveApplied = false
		scheduled := m.scheduleDirectiveRetryLocked(ctx, st, cp)
		exhausted := !scheduled && !st.deleted
		emitWarn := false
		if exhausted && !st.directiveRetryWarned {
			st.directiveRetryWarned = true
			emitWarn = true
			if st.pod != nil {
				podSnap = st.pod.DeepCopy()
			}
		}
		if m.agent != nil {
			if scheduled {
				m.agent.log.Error(applyErr, "Failed to apply gang directive; deferring ack and scheduling retry",
					"pod", podName, "phase", string(dir.Phase), "gate", dir.Gate,
					"gen", dir.Gen, "rev", dir.Rev, "attempt", attempt)
			} else if exhausted {
				m.agent.log.Error(applyErr, "WARNING: Failed to apply gang directive; retry limit reached, stopping automatic retries until next Pod event or directive",
					"pod", podName, "phase", string(dir.Phase), "gate", dir.Gate,
					"gen", dir.Gen, "rev", dir.Rev, "attempt", attempt, "maxRetries", directiveRetryMaxAttempts)
			}
		}
		st.mu.Unlock()
		if emitWarn && m.agent != nil && m.agent.clientset != nil && podSnap != nil {
			warnMsg := fmt.Sprintf("Failed to apply gang directive (phase=%s gate=%s gen=%d rev=%d) after %d retries; automatic retries stopped until the next Pod event or directive: %v",
				dir.Phase, dir.Gate, dir.Gen, dir.Rev, directiveRetryMaxAttempts, applyErr)
			evCtx, cancelEv := context.WithTimeout(context.WithoutCancel(ctx), 5*time.Second)
			events.Emit(evCtx, m.agent.clientset, "hibernaut-agent", m.agent.effectiveNodeName(),
				corev1.EventTypeWarning, gang.ReasonDegraded, warnMsg,
				m.agent.eventRefsForPod(evCtx, podSnap, nil)...)
			cancelEv()
		}
		return
	}
	st.directiveApplied = true
	st.directiveRetryAttempts = 0
	st.directiveRetryWarned = false

	switch dir.Phase {
	case gang.PhaseForming:
		if !st.readyReported && !st.isRestorePod && st.podIP.IsValid() {
			podSnap := st.pod.DeepCopy()
			gen := dir.Gen
			go m.reportMemberReadyIfClean(context.WithoutCancel(ctx), st, podSnap, gen, true)
		}
	case gang.PhaseQuiescing:
		if dir.Gate == gang.GateHold && st.alignHoldGen != dir.Gen {
			if st.alignCancel != nil {
				st.alignCancel()
			}
			aCtx, cancel := context.WithCancel(context.WithoutCancel(ctx))
			st.alignCancel = cancel
			st.alignHoldGen = dir.Gen
			go m.runAlignHold(aCtx, st, dir.Gen)
		} else if dir.Gate == gang.GateTarget && st.alignTargetGen != dir.Gen {
			if st.alignCancel != nil {
				st.alignCancel()
			}
			aCtx, cancel := context.WithCancel(context.WithoutCancel(ctx))
			st.alignCancel = cancel
			st.alignTargetGen = dir.Gen
			go m.runAlignTarget(aCtx, st, dir.Gen, dir.Target)
		}
	case gang.PhaseCutting, gang.PhaseHoldM1, gang.PhaseEscalating:
		// Peer plugging is applied locally above; no separate MemberPlugged RPC is sent
		// (victims fold it into MemberCommitted and survivors remain live from MemberAligned).
	case gang.PhaseResuming:
		podSnap := st.pod.DeepCopy()
		ident := st.ident
		if dir.Gate == gang.GateHold && st.mappedRev < dir.Rev && st.mappedPendingRev != dir.Rev {
			if st.mappedCancel != nil {
				st.mappedCancel()
			}
			mCtx, cancel := context.WithCancel(context.WithoutCancel(ctx))
			st.mappedCancel = cancel
			st.mappedPendingRev = dir.Rev
			go m.reportMemberMappedWithRetry(mCtx, st, podSnap, ident, dir.Gen, dir.Rev)
		} else if dir.Gate == gang.GateOpen && st.openRev < dir.Rev && st.openPendingRev != dir.Rev {
			if st.openCancel != nil {
				st.openCancel()
			}
			firstOpen := st.openAppliedRev < dir.Rev
			if firstOpen {
				st.openAppliedRev = dir.Rev
				_ = st.cmdPage.Wake()
			}
			oCtx, cancel := context.WithCancel(context.WithoutCancel(ctx))
			st.openCancel = cancel
			st.openPendingRev = dir.Rev
			hasGPU := st.hasGPU
			dirCopy := cp
			go m.reportMemberOpenWithRetry(oCtx, st, podSnap, ident, dirCopy, hasGPU, firstOpen)
		}
	}
	st.mu.Unlock()
}

func (m *gangManager) reportMemberMappedWithRetry(ctx context.Context, st *gangPodState, podSnap *corev1.Pod, ident gangPodIdentity, gen, rev uint64) {
	req := gang.ReportRequest{
		PodNamespace:   podSnap.Namespace,
		PodName:        podSnap.Name,
		ExpectedPodUID: string(podSnap.UID),
		Gang:           gang.ActionRef{ID: ident.id, Index: ident.index, Gen: gen, Rev: rev},
		State:          gang.MemberMapped,
	}
	delay := gangRestoreReportBaseDelay
	if m.directiveRetryBase > 0 && m.directiveRetryBase < delay {
		delay = m.directiveRetryBase
	}
	for {
		if ctx.Err() != nil {
			return
		}
		resp, code, err := m.reportAndApply(ctx, st, req)
		if err == nil && code == http.StatusOK && resp.OK {
			st.mu.Lock()
			if st.mappedRev < rev {
				st.mappedRev = rev
			}
			if st.mappedPendingRev == rev {
				st.mappedPendingRev = 0
				st.mappedCancel = nil
			}
			st.broadcastLocked()
			st.mu.Unlock()
			return
		}
		if isTerminalGangRPCStatus(code) || ctx.Err() != nil {
			st.mu.Lock()
			if st.mappedPendingRev == rev {
				st.mappedPendingRev = 0
				st.mappedCancel = nil
			}
			st.mu.Unlock()
			return
		}
		st.mu.Lock()
		superseded := st.deleted || st.directive == nil || st.directive.Gen != gen ||
			st.directive.Rev != rev || st.directive.Phase != gang.PhaseResuming || st.directive.Gate != gang.GateHold
		st.mu.Unlock()
		if superseded {
			return
		}
		sleepWithCtx(ctx, delay)
		delay = min(delay*2, gangCommitRetryMaxDelay)
	}
}

func (m *gangManager) reportMemberOpenWithRetry(ctx context.Context, st *gangPodState, podSnap *corev1.Pod, ident gangPodIdentity, dir gang.Directive, hasGPU, firstOpen bool) {
	clearPending := func() {
		st.mu.Lock()
		if st.openPendingRev == dir.Rev {
			st.openPendingRev = 0
			st.openCancel = nil
		}
		st.mu.Unlock()
	}
	if firstOpen && hasGPU {
		if uErr := m.waitGateUnparked(ctx, st, gateOpenConfirmTimeout, dir.Target > 0 && !dir.AllowSilentGPU); uErr != nil {
			if ctx.Err() != nil {
				clearPending()
				return
			}
			if m.agent != nil {
				m.agent.log.Error(uErr, "Gang gate unpark confirmation failed on survivor after opening gate",
					"pod", podSnap.Name, "gen", dir.Gen, "rev", dir.Rev)
			}
			m.reportAndApply(ctx, st, gang.ReportRequest{
				PodNamespace:   podSnap.Namespace,
				PodName:        podSnap.Name,
				ExpectedPodUID: string(podSnap.UID),
				Gang:           gang.ActionRef{ID: ident.id, Index: ident.index, Gen: dir.Gen, Rev: dir.Rev},
				ClaimEpoch:     dir.ClaimEpoch,
				State:          gang.MemberFailed,
				Detail:         uErr.Error(),
			})
			clearPending()
			return
		}
	}
	if firstOpen && ctx.Err() == nil {
		m.maybeStartPrimer(context.WithoutCancel(ctx), st, &dir)
	}
	req := gang.ReportRequest{
		PodNamespace:   podSnap.Namespace,
		PodName:        podSnap.Name,
		ExpectedPodUID: string(podSnap.UID),
		Gang:           gang.ActionRef{ID: ident.id, Index: ident.index, Gen: dir.Gen, Rev: dir.Rev},
		State:          gang.MemberOpen,
	}
	delay := gangOpenReportBaseDelay
	if m.directiveRetryBase > 0 && m.directiveRetryBase < delay {
		delay = m.directiveRetryBase
	}
	for {
		if ctx.Err() != nil {
			clearPending()
			return
		}
		resp, code, err := m.reportAndApply(ctx, st, req)
		if err == nil && code == http.StatusOK && resp.OK {
			st.mu.Lock()
			if st.openRev < dir.Rev {
				st.openRev = dir.Rev
			}
			if st.openPendingRev == dir.Rev {
				st.openPendingRev = 0
				st.openCancel = nil
			}
			st.broadcastLocked()
			st.mu.Unlock()
			return
		}
		if isTerminalGangRPCStatus(code) || ctx.Err() != nil {
			clearPending()
			return
		}
		st.mu.Lock()
		superseded := st.deleted || st.directive == nil || st.directive.Gen != dir.Gen ||
			st.directive.Rev != dir.Rev || st.directive.Phase != gang.PhaseResuming || st.directive.Gate != gang.GateOpen
		st.mu.Unlock()
		if superseded {
			clearPending()
			return
		}
		sleepWithCtx(ctx, delay)
		delay = min(delay*2, gangCommitRetryMaxDelay)
	}
}

func (m *gangManager) acquirePodNetNSRef(uid string) (*dataplane.NetNS, func()) {
	if m == nil || uid == "" {
		return nil, nil
	}
	m.mu.Lock()
	st := m.pods[uid]
	m.mu.Unlock()
	if st == nil {
		return nil, nil
	}
	st.mu.Lock()
	if st.deleted || st.netns == nil {
		st.mu.Unlock()
		return nil, nil
	}
	st.captureRefs++
	ns := st.netns
	st.mu.Unlock()
	return ns, st.releaseCaptureRef
}

func (m *gangManager) reportMemberReadyIfClean(ctx context.Context, st *gangPodState, podSnap *corev1.Pod, gen uint64, requireMatchingGen bool) {
	if m == nil || m.agent == nil || st == nil || podSnap == nil {
		return
	}
	rootPID := 0
	if cid := activePodContainerID(podSnap); cid != "" && m.agent.rt != nil {
		if pid, _, err := m.agent.rt.ResolveContainer(ctx, cid); err == nil && pid > 1 {
			rootPID = pid
		}
	}
	var ns *dataplane.NetNS
	st.mu.Lock()
	ident := st.ident
	if !st.deleted && st.netns != nil {
		st.captureRefs++
		ns = st.netns
	}
	st.mu.Unlock()
	if ns != nil {
		defer st.releaseCaptureRef()
	}
	if hasRDMA, rdmaPID, rdmaSrc, rdmaTarget := m.agent.scanRuntimeRDMA(rootPID, true, ns); hasRDMA {
		st.mu.Lock()
		dup := st.rdmaFailed && st.rdmaFailedGen == gen
		st.rdmaFailed = true
		st.rdmaFailedGen = gen
		st.mu.Unlock()
		if !dup {
			rdmaMsg := formatRuntimeRDMAMessage(podSnap, rdmaPID, rdmaSrc, rdmaTarget)
			m.agent.log.Info("Detected unsupported runtime RDMA/GPUDirect transport at gang MemberReady; deferring enforcement to pre-capture",
				"pod", podSnap.Name, "namespace", podSnap.Namespace, "gen", gen, "pid", rdmaPID, "source", rdmaSrc, "target", rdmaTarget)
			if m.agent.clientset != nil {
				evCtx, cancelEv := context.WithTimeout(context.WithoutCancel(ctx), 5*time.Second)
				events.Emit(evCtx, m.agent.clientset, "hibernaut-agent", m.agent.effectiveNodeName(),
					corev1.EventTypeWarning, workload.EventReasonRDMAUnsupported, rdmaMsg,
					m.agent.eventRefsForPod(evCtx, podSnap, nil)...)
				cancelEv()
			}
		}
	}
	resp, code, rErr := m.agent.callGangReport(ctx, gang.ReportRequest{
		PodNamespace:   podSnap.Namespace,
		PodName:        podSnap.Name,
		ExpectedPodUID: string(podSnap.UID),
		Gang:           gang.ActionRef{ID: ident.id, Index: ident.index, Gen: gen},
		State:          gang.MemberReady,
	})
	if rErr == nil && code == http.StatusOK {
		st.mu.Lock()
		if !requireMatchingGen || (st.directive != nil && st.directive.Gen == gen) {
			st.readyReported = true
		}
		st.mu.Unlock()
	}
	if resp.Directive != nil {
		m.applyDirective(ctx, st, resp.Directive)
	}
}

func (a *HibernautAgent) reportGangRDMAFailed(ctx context.Context, pod *corev1.Pod, detail string) {
	if a == nil || a.gangMgr == nil || !isGangPod(pod) {
		return
	}
	st, err := a.gangMgr.getOrCreateState(pod)
	if err != nil || st == nil {
		return
	}
	a.gangMgr.reportRDMAFailedForState(ctx, st, pod, detail)
}

func (m *gangManager) reportRDMAFailedForState(ctx context.Context, st *gangPodState, pod *corev1.Pod, detail string) {
	if m == nil || m.agent == nil || st == nil || pod == nil {
		return
	}
	st.mu.Lock()
	ident := st.ident
	gen := ident.gen
	if st.directive != nil && st.directive.Gen > 0 {
		gen = st.directive.Gen
	}
	st.mu.Unlock()
	reportCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), 5*time.Second)
	defer cancel()
	req := gang.ReportRequest{
		PodNamespace:   pod.Namespace,
		PodName:        pod.Name,
		ExpectedPodUID: string(pod.UID),
		Gang:           gang.ActionRef{ID: ident.id, Index: ident.index, Gen: gen},
		State:          gang.MemberFailed,
		Detail:         detail,
	}
	resp, code, _ := m.reportAndApply(reportCtx, st, req)
	if code == http.StatusConflict && resp.Directive != nil && resp.Directive.Gen > gen {
		req.Gang.Gen = resp.Directive.Gen
		_, _, _ = m.reportAndApply(reportCtx, st, req)
	}
}

func (m *gangManager) reportAndApply(ctx context.Context, st *gangPodState, req gang.ReportRequest) (gang.RPCResponse, int, error) {
	if req.State == gang.MemberFailed && req.ClaimEpoch == 0 && st != nil {
		req.ClaimEpoch = observedPodDirectiveClaimEpoch(st, nil, req.Gang.Gen)
	}
	var (
		resp gang.RPCResponse
		code int
		err  error
	)
	if m.reportFn != nil {
		resp, code, err = m.reportFn(ctx, req)
	} else {
		resp, code, err = m.agent.callGangReport(ctx, req)
	}
	if resp.Error != "" {
		if m.agent != nil {
			m.agent.log.Info("Gang report returned error",
				"pod", req.PodName, "state", req.State, "gen", req.Gang.Gen, "code", code, "error", resp.Error)
		}
		if resp.Directive != nil && resp.Directive.Phase == gang.PhaseRunning {
			m.setLocalRollbackNote(st, req.Gang.Gen, resp.Error, true)
		}
	}
	if resp.Directive != nil {
		m.applyDirective(ctx, st, resp.Directive)
	}
	return resp, code, err
}

func (m *gangManager) setLocalRollbackNote(st *gangPodState, gen uint64, reason string, overwrite bool) {
	if st == nil || strings.TrimSpace(reason) == "" {
		return
	}
	st.mu.Lock()
	if overwrite || st.lastRollbackGen < gen || st.lastRollbackReason == "" {
		st.lastRollbackGen = gen
		st.lastRollbackReason = reason
	}
	st.mu.Unlock()
}

func isDeterministicRollback(reason string) bool {
	low := strings.ToLower(reason)
	return strings.Contains(low, "negative gate counters") ||
		strings.Contains(low, "concurrent") ||
		strings.Contains(low, "multiple nccl providers") ||
		strings.Contains(low, "command page") ||
		strings.Contains(low, "cmd unmapped") ||
		strings.Contains(low, "cmd_unmapped") ||
		strings.Contains(low, "no intercepted nccl") ||
		strings.Contains(low, "inverted counter bounds") ||
		strings.Contains(low, "local counter spread") ||
		strings.Contains(low, "could not resolve cuda stream sync symbols")
}

func abnormalGateReason(flags uint32, ranks int) string {
	switch {
	case flags&gang.GateFlagConcurrentLaunch != 0 && flags&gang.GateFlagMultiProvider != 0:
		return "detected concurrent NCCL launching threads and multiple NCCL providers"
	case flags&gang.GateFlagConcurrentLaunch != 0:
		return "detected concurrent NCCL launching threads"
	case flags&gang.GateFlagMultiProvider != 0:
		return "detected multiple NCCL providers"
	case flags&gang.GateFlagCmdUnmapped != 0:
		return "failed to map gate command page"
	case ranks == 0:
		return "GPU member reported no intercepted NCCL calls"
	case flags&gang.GateFlagSyncTimeout != 0:
		return "timed out draining CUDA streams at park"
	case flags&gang.GateFlagSyncUnavailable != 0:
		return "could not resolve CUDA stream sync symbols"
	default:
		return ""
	}
}

func formatGateStatuses(cur []gate.Status) string {
	const maxEntries = 16
	n := len(cur)
	if n > maxEntries {
		n = maxEntries
	}
	parts := make([]string, 0, n)
	for i := 0; i < n; i++ {
		s := cur[i]
		parts = append(parts, fmt.Sprintf("pid=%d entered=%d issued=%d waiting=%d flags=0x%x",
			s.PID, s.Entered, s.Issued, s.Waiting, s.Flags))
	}
	return strings.Join(parts, "; ")
}

func (m *gangManager) setCutActive(uid string, active bool) {
	if m == nil || uid == "" {
		return
	}
	m.mu.Lock()
	if active {
		if m.activeCuts == nil {
			m.activeCuts = make(map[string]bool)
		}
		m.activeCuts[uid] = true
	} else {
		delete(m.activeCuts, uid)
	}
	m.mu.Unlock()
}

func (m *gangManager) recordCutRollback(uid, reason string) bool {
	det := isDeterministicRollback(reason)
	if m == nil || uid == "" {
		return det
	}
	cd := gangTransientRollbackCooldown
	if det {
		cd = gangDeterministicRollbackCooldown
	}
	until := time.Now().Add(cd)
	m.mu.Lock()
	if m.rollbackUntil == nil {
		m.rollbackUntil = make(map[string]time.Time)
	}
	if m.rollbackReason == nil {
		m.rollbackReason = make(map[string]string)
	}
	if until.After(m.rollbackUntil[uid]) {
		m.rollbackUntil[uid] = until
		m.rollbackReason[uid] = reason
	}
	m.mu.Unlock()
	if m.agent != nil {
		m.agent.log.Info("Recorded gang cut rollback cooldown",
			"podUID", uid, "deterministic", det, "cooldown", cd.String(), "reason", reason)
	}
	return det
}

func (m *gangManager) rollbackCooldownRemaining(uid string) (time.Duration, string) {
	if m == nil || uid == "" {
		return 0, ""
	}
	m.mu.Lock()
	until := m.rollbackUntil[uid]
	reason := m.rollbackReason[uid]
	m.mu.Unlock()
	rem := time.Until(until)
	if rem <= 0 {
		return 0, ""
	}
	return rem, reason
}

func (m *gangManager) reportAlignWithRetry(ctx context.Context, st *gangPodState, req gang.ReportRequest, expectedGate string) {
	delay := gangRestoreReportBaseDelay
	if m.directiveRetryBase > 0 && m.directiveRetryBase < delay {
		delay = m.directiveRetryBase
	}
	isSuperseded := func() (bool, <-chan struct{}) {
		st.mu.Lock()
		defer st.mu.Unlock()
		superseded := st.deleted || st.directive == nil || st.directive.Gen != req.Gang.Gen ||
			st.directive.Phase != gang.PhaseQuiescing || st.directive.Gate != expectedGate
		return superseded, st.waitChanLocked()
	}
	for {
		if ctx.Err() != nil {
			return
		}
		resp, code, err := m.reportAndApply(ctx, st, req)
		if err == nil && code == http.StatusOK && resp.OK {
			return
		}
		if isTerminalGangRPCStatus(code) || ctx.Err() != nil {
			return
		}
		superseded, ch := isSuperseded()
		if superseded {
			return
		}
		timer := time.NewTimer(delay)
		select {
		case <-ctx.Done():
			timer.Stop()
			return
		case <-ch:
			timer.Stop()
		case <-timer.C:
		}
		if superseded, _ := isSuperseded(); superseded {
			return
		}
		delay = min(delay*2, gangCommitRetryMaxDelay)
	}
}

func (m *gangManager) runAlignHold(ctx context.Context, st *gangPodState, gen uint64) {
	st.mu.Lock()
	podSnap := st.pod.DeepCopy()
	ident := st.ident
	hasGPU := st.hasGPU
	allowSilentGPU := m.rayEnabled && st.directive != nil && st.directive.AllowSilentGPU
	st.mu.Unlock()

	var counters gang.Counters
	if hasGPU {
		holdTimeout := m.holdSampleTimeout
		if holdTimeout <= 0 {
			holdTimeout = gateHoldSampleTimeout
		}
		deadline := time.Now().Add(holdTimeout)
		var prev []gate.Status
		var silentCache map[int]gateCheckCacheEntry
		if allowSilentGPU {
			silentCache = make(map[int]gateCheckCacheEntry)
		}
		silentPolls := 0
		var silentSince time.Time
		silentFailed := false
		sawAbnormal := false
		lastIncomplete := false
		var lastScanErr error
		for time.Now().Before(deadline) {
			if ctx.Err() != nil {
				return
			}
			scan := m.scanPodGateStatuses(ctx, podSnap)
			cur := scan.statuses
			counters = aggregateGateStatuses(cur, 0)
			if counters.Flags&(gang.GateFlagsUnalignable|gang.GateFlagCmdUnmapped) != 0 {
				sawAbnormal = true
				if m.agent != nil {
					m.agent.log.Info("Gang align-hold detected abnormal gate flags",
						"pod", podSnap.Name, "gen", gen, "flags", fmt.Sprintf("0x%x", counters.Flags),
						"ranks", counters.Ranks, "statuses", formatGateStatuses(cur))
				}
				m.setLocalRollbackNote(st, gen, abnormalGateReason(counters.Flags, counters.Ranks), false)
				break
			}
			if scan.deterministicErr != nil {
				detail := fmt.Sprintf("gang gate status scan failed: %v", scan.deterministicErr)
				m.setLocalRollbackNote(st, gen, detail, true)
				m.reportAlignWithRetry(ctx, st, gang.ReportRequest{
					PodNamespace:   podSnap.Namespace,
					PodName:        podSnap.Name,
					ExpectedPodUID: string(podSnap.UID),
					Gang:           gang.ActionRef{ID: ident.id, Index: ident.index, Gen: gen},
					State:          gang.MemberFailed,
					Detail:         detail,
				}, gang.GateHold)
				return
			}
			if scan.incomplete {
				lastIncomplete = true
				lastScanErr = scan.lastErr
				prev = nil
				silentPolls = 0
				silentSince = time.Time{}
				sleepWithCtx(ctx, gatePollInterval)
				continue
			}
			lastIncomplete = false
			lastScanErr = nil
			if allRanksIdle(cur) && statusesEqualCounters(prev, cur) && len(cur) > 0 {
				break
			}
			if allowSilentGPU && counters.Ranks == 0 {
				if silentPolls == 0 {
					silentSince = time.Now()
				}
				silentPolls++
				if silentPolls >= 2 && time.Since(silentSince) >= silentGPUSettleDelay {
					ok, det, cmdUnmapped, reason := m.verifySilentGPUPod(ctx, podSnap, silentCache)
					if ok {
						counters.Flags |= gang.GateFlagSilentGPUVerified
						break
					}
					if cmdUnmapped {
						counters.Flags |= gang.GateFlagCmdUnmapped
					}
					if det {
						silentFailed = true
						m.setLocalRollbackNote(st, gen, reason, false)
						if m.agent != nil {
							m.agent.log.Info("Gang align-hold silent-GPU verification failed",
								"pod", podSnap.Name, "gen", gen, "reason", reason)
						}
						break
					}
				}
			} else {
				silentPolls = 0
				silentSince = time.Time{}
			}
			prev = cur
			sleepWithCtx(ctx, gatePollInterval)
		}
		if !sawAbnormal && lastIncomplete {
			if ctx.Err() != nil {
				return
			}
			detail := fmt.Sprintf("gang gate status scan remained incomplete after %s (observedRanks=%d)", holdTimeout, counters.Ranks)
			if lastScanErr != nil {
				detail = fmt.Sprintf("%s: %v", detail, lastScanErr)
			}
			m.setLocalRollbackNote(st, gen, detail, false)
			m.reportAlignWithRetry(ctx, st, gang.ReportRequest{
				PodNamespace:   podSnap.Namespace,
				PodName:        podSnap.Name,
				ExpectedPodUID: string(podSnap.UID),
				Gang:           gang.ActionRef{ID: ident.id, Index: ident.index, Gen: gen},
				State:          gang.MemberFailed,
				Detail:         detail,
			}, gang.GateHold)
			return
		}
		if allowSilentGPU && !silentFailed && counters.Flags&gang.GateFlagSilentGPUVerified == 0 &&
			counters.Flags&(gang.GateFlagsUnalignable|gang.GateFlagCmdUnmapped) == 0 && ctx.Err() == nil {
			for {
				if ctx.Err() != nil {
					return
				}
				vStart := time.Now()
				ok, det, cmdUnmapped, reason := m.verifySilentGPUPod(ctx, podSnap, silentCache)
				if ok {
					if m.agent != nil {
						m.agent.log.Info("Gang align-hold silent-GPU verification succeeded",
							"pod", podSnap.Name, "gen", gen, "ranks", counters.Ranks, "duration", time.Since(vStart).String())
					}
					if counters.Ranks == 0 {
						counters.Flags |= gang.GateFlagSilentGPUVerified
					}
					break
				}
				if !det && time.Now().Before(deadline) {
					sleepWithCtx(ctx, gatePollInterval)
					continue
				}
				silentFailed = true
				if cmdUnmapped {
					counters.Flags |= gang.GateFlagCmdUnmapped
				}
				m.setLocalRollbackNote(st, gen, reason, false)
				if m.agent != nil {
					m.agent.log.Info("Gang align-hold silent-GPU verification failed",
						"pod", podSnap.Name, "gen", gen, "reason", reason)
				}
				if counters.Ranks > 0 {
					st.mu.Lock()
					st.lastAlignRanks = counters.Ranks
					st.lastAlignGen = gen
					st.lastAlignSilentVerified = false
					st.mu.Unlock()
					m.reportAndApply(ctx, st, gang.ReportRequest{
						PodNamespace:   podSnap.Namespace,
						PodName:        podSnap.Name,
						ExpectedPodUID: string(podSnap.UID),
						Gang:           gang.ActionRef{ID: ident.id, Index: ident.index, Gen: gen},
						State:          gang.MemberFailed,
						Detail:         reason,
					})
					return
				}
				break
			}
		}
		if counters.Ranks == 0 && counters.Flags&gang.GateFlagSilentGPUVerified == 0 && !silentFailed && ctx.Err() == nil {
			if m.agent != nil {
				m.agent.log.Info("Gang align-hold finished with zero active gate ranks",
					"pod", podSnap.Name, "gen", gen)
			}
			m.setLocalRollbackNote(st, gen, abnormalGateReason(counters.Flags, 0), false)
		}
		st.mu.Lock()
		st.lastAlignRanks = counters.Ranks
		st.lastAlignGen = gen
		st.lastAlignSilentVerified = counters.Ranks == 0 && counters.Flags&gang.GateFlagSilentGPUVerified != 0
		st.mu.Unlock()
	}
	m.reportAlignWithRetry(ctx, st, gang.ReportRequest{
		PodNamespace:   podSnap.Namespace,
		PodName:        podSnap.Name,
		ExpectedPodUID: string(podSnap.UID),
		Gang:           gang.ActionRef{ID: ident.id, Index: ident.index, Gen: gen},
		State:          gang.MemberHeld,
		Counters:       counters,
	}, gang.GateHold)
}

func (m *gangManager) runAlignTarget(ctx context.Context, st *gangPodState, gen, target uint64) {
	st.mu.Lock()
	podSnap := st.pod.DeepCopy()
	ident := st.ident
	hasGPU := st.hasGPU
	ns := st.netns
	selfVIP := st.vip
	allowSilentGPU := m.rayEnabled && st.directive != nil && st.directive.AllowSilentGPU
	peerSet := peerVIPSetFromDirective(st.cidr, st.directive)
	expectedRanks := 0
	if st.lastAlignGen == gen && st.lastAlignRanks > 0 {
		expectedRanks = st.lastAlignRanks
	}
	st.mu.Unlock()

	var counters gang.Counters
	if hasGPU {
		noWaiterSince := make(map[int]time.Time)
		needSockDrain := false
		var silentCache map[int]gateCheckCacheEntry
		if allowSilentGPU {
			silentCache = make(map[int]gateCheckCacheEntry)
		}
		for {
			if ctx.Err() != nil {
				return
			}
			scan := m.scanPodGateStatuses(ctx, podSnap)
			cur := scan.statuses
			counters = aggregateAlignedGateStatuses(cur, target)
			if counters.Flags&(gang.GateFlagSyncTimeout|gang.GateFlagSyncUnavailable|gang.GateFlagsUnalignable|gang.GateFlagCmdUnmapped) != 0 {
				if m.agent != nil {
					m.agent.log.Info("Gang align-target detected abnormal gate flags",
						"pod", podSnap.Name, "gen", gen, "target", target,
						"flags", fmt.Sprintf("0x%x", counters.Flags), "ranks", counters.Ranks,
						"statuses", formatGateStatuses(cur))
				}
				m.setLocalRollbackNote(st, gen, abnormalGateReason(counters.Flags, counters.Ranks), false)
				break
			}
			if scan.deterministicErr != nil {
				detail := fmt.Sprintf("gang gate status scan failed: %v", scan.deterministicErr)
				m.setLocalRollbackNote(st, gen, detail, true)
				m.reportAlignWithRetry(ctx, st, gang.ReportRequest{
					PodNamespace:   podSnap.Namespace,
					PodName:        podSnap.Name,
					ExpectedPodUID: string(podSnap.UID),
					Gang:           gang.ActionRef{ID: ident.id, Index: ident.index, Gen: gen},
					State:          gang.MemberFailed,
					Detail:         detail,
				}, gang.GateTarget)
				return
			}
			if scan.incomplete {
				clear(noWaiterSince)
				sleepWithCtx(ctx, gatePollInterval)
				continue
			}
			if len(cur) > 0 && len(cur) >= expectedRanks {
				allReady := true
				now := time.Now()
				silent := 0
				for i, s := range cur {
					rankKey := int(s.PID)
					if rankKey <= 0 {
						rankKey = -1 - i
					}
					if s.Entered != target || s.Issued != target {
						allReady = false
						delete(noWaiterSince, rankKey)
						continue
					}
					if s.Waiting >= 1 && s.SyncedAt == target {
						delete(noWaiterSince, rankKey)
						continue
					}
					if s.Waiting == 0 {
						since, ok := noWaiterSince[rankKey]
						if !ok {
							noWaiterSince[rankKey] = now
							allReady = false
						} else if now.Sub(since) < gateWaiterlessHoldWait {
							allReady = false
						} else {
							silent++
						}
						continue
					}
					allReady = false
				}
				if allReady {
					if allowSilentGPU {
						vStart := time.Now()
						ok, det, _, reason := m.verifySilentGPUPod(ctx, podSnap, silentCache)
						if !ok {
							if det {
								m.setLocalRollbackNote(st, gen, reason, true)
								m.reportAndApply(ctx, st, gang.ReportRequest{
									PodNamespace:   podSnap.Namespace,
									PodName:        podSnap.Name,
									ExpectedPodUID: string(podSnap.UID),
									Gang:           gang.ActionRef{ID: ident.id, Index: ident.index, Gen: gen},
									State:          gang.MemberFailed,
									Detail:         reason,
								})
								return
							}
							sleepWithCtx(ctx, gatePollInterval)
							continue
						}
						if m.agent != nil {
							m.agent.log.Info("Gang align-target silent-GPU verification succeeded",
								"pod", podSnap.Name, "gen", gen, "ranks", counters.Ranks, "duration", time.Since(vStart).String())
						}
						if counters.Ranks == 0 {
							counters.Flags |= gang.GateFlagSilentGPUVerified
						}
					}
					counters.Silent = silent
					needSockDrain = silent > 0
					break
				}
			} else if len(cur) == 0 && expectedRanks == 0 && allowSilentGPU {
				ok, det, _, reason := m.verifySilentGPUPod(ctx, podSnap, silentCache)
				if ok {
					counters.Flags |= gang.GateFlagSilentGPUVerified
					break
				}
				if det {
					m.setLocalRollbackNote(st, gen, reason, true)
					m.reportAndApply(ctx, st, gang.ReportRequest{
						PodNamespace:   podSnap.Namespace,
						PodName:        podSnap.Name,
						ExpectedPodUID: string(podSnap.UID),
						Gang:           gang.ActionRef{ID: ident.id, Index: ident.index, Gen: gen},
						State:          gang.MemberFailed,
						Detail:         reason,
					})
					return
				}
			} else {
				clear(noWaiterSince)
			}
			sleepWithCtx(ctx, gatePollInterval)
		}
		st.mu.Lock()
		st.lastAlignRanks = counters.Ranks
		st.lastAlignGen = gen
		st.lastAlignSilentVerified = counters.Ranks == 0 && counters.Flags&gang.GateFlagSilentGPUVerified != 0
		st.mu.Unlock()
		if needSockDrain && ns != nil {
			if err := dataplane.WaitDrained(ctx, ns, selfVIP, peerSet, 500*time.Millisecond); err != nil {
				m.reportAndApply(ctx, st, gang.ReportRequest{
					PodNamespace:   podSnap.Namespace,
					PodName:        podSnap.Name,
					ExpectedPodUID: string(podSnap.UID),
					Gang:           gang.ActionRef{ID: ident.id, Index: ident.index, Gen: gen},
					State:          gang.MemberFailed,
					Detail:         fmt.Sprintf("waiter-less rank socket drain failed: %v", err),
				})
				return
			}
		}
	}
	m.reportAlignWithRetry(ctx, st, gang.ReportRequest{
		PodNamespace:   podSnap.Namespace,
		PodName:        podSnap.Name,
		ExpectedPodUID: string(podSnap.UID),
		Gang:           gang.ActionRef{ID: ident.id, Index: ident.index, Gen: gen},
		State:          gang.MemberAligned,
		Counters:       counters,
	}, gang.GateTarget)
}

func (m *gangManager) waitGateUnparked(ctx context.Context, st *gangPodState, timeout time.Duration, requireRanks bool) error {
	deadline := time.Now().Add(timeout)
	for time.Now().Before(deadline) {
		if err := ctx.Err(); err != nil {
			return err
		}
		st.mu.Lock()
		podSnap := st.pod.DeepCopy()
		cp := st.cmdPage
		st.mu.Unlock()
		scan := m.scanPodGateStatuses(ctx, podSnap)
		cur := scan.statuses
		anyWaiting := false
		for _, s := range cur {
			if s.Waiting > 0 {
				anyWaiting = true
				break
			}
		}
		if !scan.incomplete && !anyWaiting && (len(cur) > 0 || !requireRanks) {
			return nil
		}
		if cp != nil {
			_ = cp.Wake()
		}
		sleepWithCtx(ctx, 5*time.Millisecond)
	}
	return fmt.Errorf("timed out waiting for gang gate ranks to unpark")
}

func (m *gangManager) isCiliumDetected() bool {
	if m.ciliumDetected.Load() {
		return true
	}
	detect := m.detectCiliumFn
	if detect == nil {
		detect = dataplane.DetectCilium
	}
	if !detect() {
		return false
	}
	if m.ciliumDetected.CompareAndSwap(false, true) && m.agent != nil {
		m.agent.log.Info("Detected Cilium eBPF conntrack map on lazy re-check; enabling reactive conntrack primer")
	}
	return true
}

func (m *gangManager) maybeStartPrimer(ctx context.Context, st *gangPodState, dir *gang.Directive) {
	if m == nil || m.primerMode != gang.PrimerAuto || !m.isCiliumDetected() || st == nil || dir == nil {
		return
	}
	st.mu.Lock()
	if st.primerCancel != nil {
		st.primerCancel()
		st.primerCancel = nil
	}
	if st.deleted || st.netns == nil {
		st.mu.Unlock()
		return
	}
	st.captureRefs++
	ns := st.netns
	selfVIP := st.vip
	selfPodIP := st.podIP
	vipToPod := make(map[netip.Addr]netip.Addr, len(dir.Peers))
	for idxStr, pe := range dir.Peers {
		idx, err := strconv.Atoi(idxStr)
		if err != nil {
			continue
		}
		v, err := gang.MemberVIP(st.cidr, idx)
		if err != nil {
			continue
		}
		ip, err := netip.ParseAddr(strings.TrimSpace(pe.IP))
		if err != nil || !ip.Unmap().Is4() {
			continue
		}
		vipToPod[v] = ip.Unmap()
	}
	podSnap := st.pod.DeepCopy()
	ident := st.ident
	gen := dir.Gen
	pCtx, cancel := context.WithTimeout(ctx, primerWatchWindow)
	st.primerCancel = cancel
	st.mu.Unlock()

	monitorFn := m.monitorAndPrimeFn
	if monitorFn == nil {
		monitorFn = dataplane.MonitorAndPrime
	}
	go func() {
		defer st.releaseCaptureRef()
		defer cancel()
		isRunning := func() bool {
			st.mu.Lock()
			defer st.mu.Unlock()
			return !st.deleted && st.directive != nil && st.directive.Gen == gen && st.directive.Phase == gang.PhaseRunning
		}
		err := monitorFn(pCtx, ns, selfVIP, selfPodIP, vipToPod, isRunning, func(dstPod netip.Addr, sport, dport uint16) {
			m.agent.log.Info("Sent bare SYN conntrack primer for VIP socket",
				"pod", podSnap.Name, "dstPod", dstPod.String(), "srcPort", sport, "dstPort", dport)
		})
		if pCtx.Err() == nil && errors.Is(err, dataplane.ErrMidstreamBlocked) {
			m.emitGangWarning(podSnap, gang.ReasonMidstreamBlocked, err.Error())
			_, _, _ = m.reportAndApply(context.Background(), st, gang.ReportRequest{
				PodNamespace:     podSnap.Namespace,
				PodName:          podSnap.Name,
				ExpectedPodUID:   string(podSnap.UID),
				Gang:             gang.ActionRef{ID: ident.id, Index: ident.index, Gen: gen},
				State:            gang.MemberFailed,
				MidstreamBlocked: true,
				Detail:           err.Error(),
			})
		} else if err != nil && pCtx.Err() == nil {
			msg := fmt.Sprintf("Conntrack primer stopped early with error: %v", err)
			if m.agent != nil {
				m.agent.log.Info("Warning: "+msg, "pod", podSnap.Name, "gen", gen)
			}
			m.emitGangWarning(podSnap, gang.ReasonDegraded, msg)
		}
	}()
}

func (m *gangManager) deletePreemptNotifyForUIDLocked(uid string) {
	for k := range m.preemptNotify {
		if k.uid == uid {
			delete(m.preemptNotify, k)
		}
	}
}

func (m *gangManager) notifyPreemption(ctx context.Context, reason string) {
	if m == nil || m.agent == nil {
		return
	}
	now := time.Now()
	m.mu.Lock()
	if m.closed {
		m.mu.Unlock()
		return
	}
	states := make([]*gangPodState, 0, len(m.pods))
	for uid, st := range m.pods {
		if m.activeCuts[uid] || now.Before(m.rollbackUntil[uid]) {
			continue
		}
		states = append(states, st)
	}
	m.mu.Unlock()
	for _, st := range states {
		st.mu.Lock()
		if st.deleted {
			st.mu.Unlock()
			continue
		}
		if st.disowned || isPodDisowned(st.pod) {
			st.disowned = true
			st.mu.Unlock()
			continue
		}
		if st.ncclUnprotected || st.ncclUnalignable {
			st.mu.Unlock()
			continue
		}
		if st.directive != nil && st.directive.Capture {
			st.mu.Unlock()
			continue
		}
		podSnap := st.pod.DeepCopy()
		ident := st.ident
		gen := ident.gen
		phase := gang.PhaseForming
		if st.directive != nil {
			gen = st.directive.Gen
			phase = st.directive.Phase
		}
		st.mu.Unlock()
		if phase != gang.PhaseRunning && phase != gang.PhaseQuiescing && phase != gang.PhaseCutting && phase != gang.PhaseHoldM1 && phase != gang.PhaseResuming {
			continue
		}
		uid := string(podSnap.UID)
		if m.agent.hasActiveOrCompletedCapture(uid) {
			continue
		}
		key := preemptNotifyKey{uid: uid, gen: gen, phase: phase}
		m.mu.Lock()
		if m.closed || m.activeCuts[uid] || now.Before(m.rollbackUntil[uid]) {
			m.mu.Unlock()
			continue
		}
		for k := range m.preemptNotify {
			if k.uid == uid && k.gen < gen {
				delete(m.preemptNotify, k)
			}
		}
		prev := m.preemptNotify[key]
		if prev.inFlight || prev.acked || now.Before(prev.retryAfter) {
			m.mu.Unlock()
			continue
		}
		if m.preemptNotify == nil {
			m.preemptNotify = make(map[preemptNotifyKey]preemptNotifyState)
		}
		m.preemptNotify[key] = preemptNotifyState{inFlight: true}
		m.mu.Unlock()
		go func(s *gangPodState, p *corev1.Pod, id gangPodIdentity, g uint64, k preemptNotifyKey) {
			var cachedSM *unstructured.Unstructured
			if target, ok := resolvePodMigrationTarget(p); ok && target.HibernautName != "" {
				smCtx, smCancel := context.WithTimeout(ctx, time.Second)
				if sm, smErr := m.agent.getCachedHibernaut(smCtx, p.Namespace, target.HibernautName); smErr == nil {
					cachedSM = sm
				}
				smCancel()
			}
			saveEstSec := estimateGangSaveSeconds(p, cachedSM)
			resp, code, err := m.agent.callGangCutRequestWithEstimate(ctx, p, id.id, id.index, g, reason, 0, saveEstSec)
			m.mu.Lock()
			if _, exists := m.preemptNotify[k]; exists {
				if (err == nil && code == http.StatusOK && resp.OK) || isTerminalGangRPCStatus(code) {
					m.preemptNotify[k] = preemptNotifyState{acked: true}
				} else {
					m.preemptNotify[k] = preemptNotifyState{retryAfter: time.Now().Add(gangPreemptNotifyRetryDelay)}
				}
			}
			m.mu.Unlock()
			if isDisownedCutRefusal(code, resp.Error) {
				s.mu.Lock()
				first := !s.disowned
				s.disowned = true
				s.mu.Unlock()
				if first && m.agent != nil {
					m.agent.log.Info("Stopping gang-cut-request retries after disowned refusal",
						"pod", p.Name, "code", code, "error", resp.Error)
				}
				return
			}
			if resp.Directive != nil {
				m.applyDirective(ctx, s, resp.Directive)
			}
		}(st, podSnap, ident, gen, key)
	}
}

func isDisownedCutRefusal(code int, errMsg string) bool {
	return code == http.StatusForbidden && strings.Contains(strings.ToLower(errMsg), "disowned")
}

func isPodDisowned(pod *corev1.Pod) bool {
	return pod != nil && strings.EqualFold(strings.TrimSpace(pod.Annotations[workload.AnnotationDisownedOnPreemption]), "true")
}

func isActiveGateRank(st gate.Status) bool {
	return st.Flags&(gang.GateFlagNCCLSeen|gang.GateFlagCmdUnmapped|gang.GateFlagsUnalignable) != 0 || st.Waiting > 0 || st.Entered > 0
}

func (m *gangManager) scanPodGateStatuses(ctx context.Context, pod *corev1.Pod) podGateScan {
	pids, incomplete := m.containerHostPIDsWithStatus(ctx, pod)
	scan := podGateScan{incomplete: incomplete, seenPIDs: make(map[int]struct{}, len(pids))}
	for _, pid := range pids {
		scan.seenPIDs[pid] = struct{}{}
		st, mapped, err := m.readGateStatus(pid)
		if err != nil {
			scan.incomplete = true
			if scan.lastErr == nil {
				scan.lastErr = fmt.Errorf("pid %d: %w", pid, err)
			}
			if mapped {
				m.warnUntrustedGateOnce(pod, err)
				if scan.deterministicErr == nil && (errors.Is(err, errUntrustedGateFile) || gate.IsDeterministicError(err)) {
					scan.deterministicErr = fmt.Errorf("pid %d: %w", pid, err)
				}
			}
			continue
		}
		st.Flags &^= gang.GateFlagSilentGPUVerified
		if !mapped {
			continue
		}
		if fatal := st.Flags & gang.GateFlagsUnalignable; fatal != 0 {
			if scan.fatalByPID == nil {
				scan.fatalByPID = make(map[int]uint32)
			}
			scan.fatalByPID[pid] |= fatal
		} else {
			if scan.cleanPIDs == nil {
				scan.cleanPIDs = make(map[int]struct{})
			}
			scan.cleanPIDs[pid] = struct{}{}
		}
		if !isActiveGateRank(st) {
			continue
		}
		scan.statuses = append(scan.statuses, st)
	}
	return scan
}

func (m *gangManager) containerHostPIDs(ctx context.Context, pod *corev1.Pod) []int {
	pids, _ := m.containerHostPIDsWithStatus(ctx, pod)
	return pids
}

func (m *gangManager) containerHostPIDsWithStatus(ctx context.Context, pod *corev1.Pod) ([]int, bool) {
	if m != nil && m.containerHostPIDsStatusFn != nil {
		return m.containerHostPIDsStatusFn(ctx, pod)
	}
	if m != nil && m.containerHostPIDsFn != nil {
		return m.containerHostPIDsFn(ctx, pod), false
	}
	if m == nil || m.agent == nil || pod == nil || len(pod.Spec.Containers) == 0 || len(pod.Status.ContainerStatuses) == 0 {
		return nil, true
	}
	targetName := pod.Spec.Containers[0].Name
	cid := ""
	for _, cs := range pod.Status.ContainerStatuses {
		if cs.Name == targetName {
			cid = snapshotruntime.StripCRIScheme(cs.ContainerID)
			break
		}
	}
	if cid == "" {
		return nil, true
	}
	_, ctrDir := m.agent.resolveContainerMemcgDirs(ctx, cid)
	cgroupIncomplete := true
	if ctrDir != "" {
		pids, incomplete := readCgroupTreePIDs(ctrDir)
		cgroupIncomplete = incomplete
		if len(pids) > 0 {
			return pids, incomplete
		}
	}
	if m.agent.rt != nil {
		if pid, _, err := m.agent.rt.ResolveContainer(ctx, cid); err == nil && pid > 1 {
			// Root-PID fallback cannot enumerate sibling/child container processes.
			return []int{pid}, true
		}
	}
	return nil, cgroupIncomplete
}

func readCgroupTreePIDs(root string) ([]int, bool) {
	seen := make(map[int]struct{})
	var out []int
	incomplete := false
	sawProcs := false
	walkErr := filepath.WalkDir(root, func(path string, d fs.DirEntry, err error) error {
		if err != nil {
			incomplete = true
			return nil
		}
		if d.IsDir() || d.Name() != "cgroup.procs" {
			return nil
		}
		raw, rErr := os.ReadFile(path)
		if rErr != nil {
			incomplete = true
			return nil
		}
		sawProcs = true
		for _, line := range strings.Fields(string(raw)) {
			pid, pErr := strconv.Atoi(line)
			if pErr != nil {
				incomplete = true
				continue
			}
			if pid > 1 {
				if _, dup := seen[pid]; !dup {
					seen[pid] = struct{}{}
					out = append(out, pid)
				}
			}
		}
		return nil
	})
	if walkErr != nil || !sawProcs {
		incomplete = true
	}
	return out, incomplete
}

func parseProcStatInfo(raw string) (startTime uint64, state string, numThreads int64, err error) {
	lastParen := strings.LastIndexByte(raw, ')')
	if lastParen < 0 || lastParen+1 >= len(raw) {
		return 0, "", 0, errors.New("malformed proc stat: missing comm terminator")
	}
	// In /proc/<pid>/stat, field 3 (state) is fields[0] after ')',
	// field 20 (num_threads) is fields[17], and field 22 (starttime) is fields[19].
	fields := strings.Fields(raw[lastParen+1:])
	if len(fields) <= 19 {
		return 0, "", 0, errors.New("malformed proc stat: missing starttime field")
	}
	nt, err := strconv.ParseInt(fields[17], 10, 64)
	if err != nil {
		return 0, "", 0, fmt.Errorf("invalid proc stat num_threads %q", fields[17])
	}
	st, err := strconv.ParseUint(fields[19], 10, 64)
	if err != nil || st == 0 {
		return 0, "", 0, fmt.Errorf("invalid proc stat starttime %q", fields[19])
	}
	return st, fields[0], nt, nil
}

func parseProcStatStartTime(raw string) (uint64, error) {
	st, _, _, err := parseProcStatInfo(raw)
	return st, err
}

func hostProcRoots() []string {
	procRoot := strings.TrimSpace(agentProcRootPath)
	roots := make([]string, 0, 2)
	if procRoot != "" {
		roots = append(roots, procRoot)
	}
	if procRoot != "/proc" {
		roots = append(roots, "/proc")
	}
	return roots
}

func readHostPIDIdentityFromRoots(pid int, roots []string) (uint64, bool, error) {
	if pid <= 0 {
		return 0, false, nil
	}
	var lastErr error
	for _, root := range roots {
		statPath := filepath.Join(root, strconv.Itoa(pid), "stat")
		rawBytes, err := os.ReadFile(statPath)
		if err == nil {
			st, _, _, pErr := parseProcStatInfo(string(rawBytes))
			if pErr != nil {
				return 0, true, pErr
			}
			return st, true, nil
		}
		if errors.Is(err, os.ErrNotExist) || errors.Is(err, unix.ENOENT) || errors.Is(err, unix.ESRCH) {
			if _, rootErr := os.Stat(filepath.Join(root, "1")); rootErr == nil {
				return 0, false, nil
			} else {
				lastErr = rootErr
				continue
			}
		}
		return 0, true, err
	}
	if lastErr == nil {
		lastErr = errors.New("no accessible host proc root")
	}
	return 0, false, lastErr
}

// defaultReadHostPIDIdentity resolves a host PID's start ticks directly from
// /proc/<pid>/stat while distinguishing confirmed process exit (ENOENT/ESRCH in
// a mounted proc root containing PID 1) from transient errors or empty mounts.
func defaultReadHostPIDIdentity(pid int) (uint64, bool, error) {
	return readHostPIDIdentityFromRoots(pid, hostProcRoots())
}

func isZombiePIDInRoots(pid int, roots []string) bool {
	if pid <= 0 {
		return false
	}
	for _, root := range roots {
		raw, err := os.ReadFile(filepath.Join(root, strconv.Itoa(pid), "stat"))
		if err == nil {
			_, state, numThreads, pErr := parseProcStatInfo(string(raw))
			if pErr != nil {
				return false
			}
			return (state == "Z" || state == "X") && numThreads >= 0 && numThreads <= 1
		}
		if errors.Is(err, os.ErrNotExist) || errors.Is(err, unix.ENOENT) || errors.Is(err, unix.ESRCH) {
			if _, rootErr := os.Stat(filepath.Join(root, "1")); rootErr == nil {
				return false
			}
			continue
		}
		return false
	}
	return false
}

func (m *gangManager) isZombiePID(pid int) bool {
	if m != nil && m.pidZombieFn != nil {
		return m.pidZombieFn(pid)
	}
	if m != nil && m.pidIdentityFn != nil {
		return false // synthetic PIDs never read the host /proc
	}
	return isZombiePIDInRoots(pid, hostProcRoots())
}

func (m *gangManager) lookupPIDIdentity(pid int) (uint64, bool, error) {
	if m != nil && m.pidIdentityFn != nil {
		return m.pidIdentityFn(pid)
	}
	return defaultReadHostPIDIdentity(pid)
}

// aggregateAlignedGateStatuses aggregates gate counters while ignoring stale sync-failure
// flags from ranks that have not yet parked at target.
func aggregateAlignedGateStatuses(statuses []gate.Status, target uint64) gang.Counters {
	var c gang.Counters
	c.Ranks = len(statuses)
	for i, s := range statuses {
		flags := s.Flags
		if target > 0 && (s.Entered != target || s.Issued != target || s.Waiting < 1) {
			flags &^= gang.GateFlagSyncTimeout | gang.GateFlagSyncUnavailable
		}
		c.Flags |= flags
		if i == 0 || s.Entered < c.Min {
			c.Min = s.Entered
		}
		if i == 0 || s.Entered > c.Max {
			c.Max = s.Entered
		}
		if target > 0 && s.SyncedAt == target {
			c.Synced++
		}
	}
	return c
}

func aggregateGateStatuses(statuses []gate.Status, target uint64) gang.Counters {
	var c gang.Counters
	c.Ranks = len(statuses)
	for i, s := range statuses {
		c.Flags |= s.Flags
		if i == 0 || s.Entered < c.Min {
			c.Min = s.Entered
		}
		if i == 0 || s.Entered > c.Max {
			c.Max = s.Entered
		}
		if target > 0 && s.SyncedAt == target {
			c.Synced++
		}
	}
	return c
}

func allRanksIdle(statuses []gate.Status) bool {
	for _, s := range statuses {
		if s.Entered != s.Issued {
			return false
		}
	}
	return true
}

func statusesEqualCounters(a, b []gate.Status) bool {
	if len(a) != len(b) {
		return false
	}
	for i := range a {
		if a[i].PID != b[i].PID || a[i].Entered != b[i].Entered || a[i].Issued != b[i].Issued {
			return false
		}
	}
	return true
}

func peerVIPSetFromDirective(cidr netip.Prefix, dir *gang.Directive) map[netip.Addr]struct{} {
	out := make(map[netip.Addr]struct{})
	if dir == nil {
		return out
	}
	for idxStr := range dir.Peers {
		idx, err := strconv.Atoi(idxStr)
		if err != nil {
			continue
		}
		if vip, err := gang.MemberVIP(cidr, idx); err == nil {
			out[vip] = struct{}{}
		}
	}
	return out
}

func activePodContainerID(pod *corev1.Pod) string {
	if pod == nil {
		return ""
	}
	if len(pod.Spec.Containers) > 0 {
		primary := pod.Spec.Containers[0].Name
		for _, cs := range pod.Status.ContainerStatuses {
			if cs.Name == primary && cs.State.Running != nil {
				if cid := snapshotruntime.StripCRIScheme(cs.ContainerID); cid != "" {
					return cid
				}
			}
		}
	}
	for _, cs := range pod.Status.ContainerStatuses {
		if cs.State.Running != nil {
			if cid := snapshotruntime.StripCRIScheme(cs.ContainerID); cid != "" {
				return cid
			}
		}
	}
	for _, cs := range pod.Status.InitContainerStatuses {
		if cs.Name == gang.InitContainerName && cs.State.Running != nil {
			if cid := snapshotruntime.StripCRIScheme(cs.ContainerID); cid != "" {
				return cid
			}
		}
	}
	for _, cs := range pod.Status.InitContainerStatuses {
		if cs.State.Running != nil {
			if cid := snapshotruntime.StripCRIScheme(cs.ContainerID); cid != "" {
				return cid
			}
		}
	}
	return ""
}

func localGateLibrarySHA256() string {
	return localGateLibrarySHA256From(bundledGateLibPath, hostSnapshotCudaDir)
}

func localGateLibrarySHA256From(bundledPath, hostDir string) string {
	for _, p := range []string{bundledPath, filepath.Join(hostDir, gang.GateLibName)} {
		if sum, err := gate.HashBoundedGateFile(p); err == nil && sum != "" {
			return sum
		}
	}
	return ""
}

func (m *gangManager) startNCCLInterceptionWatch(ctx context.Context) {
	if m == nil {
		return
	}
	watchCtx, cancel := context.WithCancel(ctx)
	m.mu.Lock()
	if m.ncclWatchCancel != nil {
		m.ncclWatchCancel()
	}
	m.ncclWatchCancel = cancel
	m.mu.Unlock()
	go func() {
		ticker := time.NewTicker(ncclWatchPollInterval)
		defer ticker.Stop()
		for {
			select {
			case <-watchCtx.Done():
				return
			case now := <-ticker.C:
				m.checkNCCLInterceptionOnce(watchCtx, now)
			}
		}
	}()
}

func (m *gangManager) checkNCCLInterceptionOnce(ctx context.Context, now time.Time) {
	if m == nil {
		return
	}
	m.mu.Lock()
	states := make([]*gangPodState, 0, len(m.pods))
	for _, st := range m.pods {
		if st != nil {
			states = append(states, st)
		}
	}
	m.mu.Unlock()
	for _, st := range states {
		if ctx.Err() != nil {
			return
		}
		m.checkPodNCCLInterception(ctx, st, now)
	}
}

// unalignableNCCLFlags aggregates fatal gate flags across all observed ranks so
// a single unalignable process beats healthy ranks, NCCL_SEEN, and silent-GPU checks.
func unalignableNCCLFlags(statuses []gate.Status) uint32 {
	var fatal uint32
	for _, s := range statuses {
		fatal |= s.Flags & gang.GateFlagsUnalignable
	}
	return fatal
}

func hasInterceptedNCCLStatus(statuses []gate.Status) bool {
	if unalignableNCCLFlags(statuses) != 0 {
		return false
	}
	for _, s := range statuses {
		if s.Entered > 0 || s.Issued > 0 || s.Flags&gang.GateFlagNCCLSeen != 0 {
			return true
		}
	}
	return false
}

const (
	ncclAsyncReportTimeout = 35 * time.Second
	ncclClearConfirmBudget = 5 * time.Second
)

func isNCCLReportPhaseEligible(phase gang.Phase) bool {
	return phase == gang.PhaseForming || phase == gang.PhaseRunning
}

func formatUnalignableNCCLWarning(pod *corev1.Pod, fatalFlags uint32) string {
	if fatalFlags == 0 {
		return fmt.Sprintf("Gang pod %s/%s reported unalignable NCCL gate state; marking gang unprotected because gang cuts cannot align (use one launching thread and one NCCL provider per process)",
			pod.Namespace, pod.Name)
	}
	return fmt.Sprintf("Gang pod %s/%s %s; marking gang unprotected because gang cuts cannot align (use one launching thread and one NCCL provider per process)",
		pod.Namespace, pod.Name, abnormalGateReason(fatalFlags, 1))
}

func formatNCCLRecoveryMessage(pod *corev1.Pod, wasUnalignable bool) string {
	if wasUnalignable {
		return fmt.Sprintf("Clean NCCL call intercepted on gang pod %s/%s after unalignable process cleared; clearing unprotected state", pod.Namespace, pod.Name)
	}
	return fmt.Sprintf("First NCCL call intercepted on gang pod %s/%s; clearing unprotected state", pod.Namespace, pod.Name)
}

func (s *gangPodState) desiredNCCLReportGenLocked(fallback uint64) uint64 {
	if s.directive != nil && s.directive.Gen > 0 {
		return s.directive.Gen
	}
	if s.ncclReportGen > 0 {
		return s.ncclReportGen
	}
	return fallback
}

func (s *gangPodState) canClearNCCLUnalignableLocked(incomplete bool) bool {
	if len(s.ncclFatalPIDs) != 0 {
		return false
	}
	// A partial scan cannot rule out an unseen fatal process, including one a
	// prior agent reported before a restart.
	return !incomplete
}

// findRetiredFatalPIDs determines which previously tracked fatal host PIDs may be
// retired without holding st.mu. A fatal PID retires only on confirmed host exit
// (ENOENT/ESRCH), changed known start ticks (PID reuse), a clean mapped gate
// status read of that exact host PID (proving in-place execve), or an unreaped
// Z/X zombie (num_threads <= 1) omitted from a complete cgroup scan.
func (m *gangManager) findRetiredFatalPIDs(tracked map[int]ncclFatalPIDEntry, scan podGateScan) []int {
	if len(tracked) == 0 {
		return nil
	}
	var retired []int
	for pid, entry := range tracked {
		if _, stillFatal := scan.fatalByPID[pid]; stillFatal {
			continue
		}
		if _, clean := scan.cleanPIDs[pid]; clean {
			retired = append(retired, pid)
			continue
		}
		start, exists, err := m.lookupPIDIdentity(pid)
		if err != nil {
			continue
		}
		if !exists || (entry.hasStart && start > 0 && start != entry.startTime) {
			retired = append(retired, pid)
			continue
		}
		// An unreaped zombie keeps /proc/<pid> but leaves cgroup.procs. A main
		// thread can also show Z while other threads run, so require a complete
		// scan omitting the PID plus num_threads <= 1.
		if _, seen := scan.seenPIDs[pid]; !seen && !scan.incomplete && m.isZombiePID(pid) {
			retired = append(retired, pid)
		}
	}
	return retired
}

func (m *gangManager) recordUnalignableNCCL(
	ctx context.Context,
	st *gangPodState,
	pod *corev1.Pod,
	ident gangPodIdentity,
	gen uint64,
	startSeq uint64,
	fatalFlags uint32,
	fatalByPID map[int]uint32,
	retired []int,
	mode ncclReportMode,
) {
	observed := make(map[int]ncclFatalPIDEntry, len(fatalByPID))
	for pid, flags := range fatalByPID {
		if flags == 0 {
			continue
		}
		entry := ncclFatalPIDEntry{flags: flags}
		if start, exists, err := m.lookupPIDIdentity(pid); err == nil && exists && start > 0 {
			entry.startTime = start
			entry.hasStart = true
		}
		observed[pid] = entry
	}

	warnMsg := formatUnalignableNCCLWarning(pod, fatalFlags)
	st.mu.Lock()
	fresh := st.ncclObsSeq == startSeq
	if fresh && len(retired) > 0 && len(st.ncclFatalPIDs) > 0 {
		for _, pid := range retired {
			if _, stillFatal := observed[pid]; !stillFatal {
				delete(st.ncclFatalPIDs, pid)
			}
		}
	}
	if len(observed) > 0 {
		if st.ncclFatalPIDs == nil {
			st.ncclFatalPIDs = make(map[int]ncclFatalPIDEntry, len(observed))
		}
		for pid, entry := range observed {
			prev, ok := st.ncclFatalPIDs[pid]
			if !ok {
				st.ncclFatalPIDs[pid] = entry
				continue
			}
			if entry.hasStart && prev.hasStart && prev.startTime != entry.startTime {
				if fresh && entry.startTime > prev.startTime { // start ticks grow, so this is the newer process
					st.ncclFatalPIDs[pid] = entry
					continue
				}
				entry.hasStart = false
				entry.startTime = 0
			} else if entry.hasStart && !prev.hasStart && !fresh {
				// Do not let a stale scan overwrite a newer unknown-start observation.
				entry.hasStart = false
				entry.startTime = 0
			}
			entry.flags |= prev.flags
			st.ncclFatalPIDs[pid] = entry
		}
	}
	st.ncclIntercepted = false
	st.ncclBusySince = time.Time{}
	curGen := gen
	if st.directive != nil && st.directive.Gen > 0 {
		curGen = st.directive.Gen
	}
	needReport := !st.ncclUnprotected || !st.ncclUnalignable || !st.ncclUnprotectedReported || st.ncclReportedGen != curGen
	st.ncclUnprotected = true
	st.ncclUnalignable = true
	st.ncclClearPending = false
	st.ncclObsSeq++
	obsSeq := st.ncclObsSeq
	st.ncclReportDetail = warnMsg
	st.ncclReportGen = curGen
	if needReport {
		st.ncclUnprotectedReported = false
	}
	emitWarn := (fatalFlags &^ st.ncclUnalignableWarnedFlags) != 0
	st.ncclUnalignableWarnedFlags |= fatalFlags
	st.mu.Unlock()
	if emitWarn {
		if m.agent != nil {
			m.agent.log.Info("Warning: "+warnMsg, "pod", pod.Name, "gang", ident.id, "gen", curGen, "flags", fmt.Sprintf("0x%x", fatalFlags))
		}
		m.emitGangWarning(pod, gang.ReasonNCCLUnalignable, warnMsg)
	}
	if needReport {
		_ = m.reportNCCLUnprotectedState(ctx, st, pod, ident, curGen, true, true, obsSeq, warnMsg, mode)
	}
}

func (m *gangManager) reportNCCLUnprotectedState(
	ctx context.Context,
	st *gangPodState,
	pod *corev1.Pod,
	ident gangPodIdentity,
	gen uint64,
	unprotected bool,
	unalignable bool,
	wantSeq uint64,
	detail string,
	mode ncclReportMode,
) bool {
	if m == nil || st == nil || pod == nil {
		return false
	}
	waitedOnce := false
	for {
		st.mu.Lock()
		if st.ncclObsSeq == wantSeq && st.ncclUnprotected == unprotected && st.ncclUnalignable == unalignable {
			if detail != "" {
				st.ncclReportDetail = detail
			}
			if gen > 0 {
				st.ncclReportGen = gen
			}
		}
		curGen := st.desiredNCCLReportGenLocked(gen)
		if st.ncclReportInFlight {
			if mode != ncclReportWaitSync {
				st.mu.Unlock()
				return false
			}
			doneCh := st.ncclReportDoneCh
			if doneCh == nil {
				doneCh = make(chan struct{})
				st.ncclReportDoneCh = doneCh
			}
			st.mu.Unlock()
			select {
			case <-doneCh:
				waitedOnce = true
				continue
			case <-ctx.Done():
				return false
			}
		}
		if st.ncclUnprotectedReported && st.ncclReportedGen == curGen {
			ok := st.ncclUnprotected == unprotected && st.ncclUnalignable == unalignable
			st.mu.Unlock()
			return ok
		}
		if (unprotected && !st.ncclUnprotected) ||
			(waitedOnce && (st.ncclUnprotected != unprotected ||
				(st.ncclReportHasAttempt && st.ncclReportAttemptedSeq == st.ncclObsSeq && st.ncclReportAttemptedGen == curGen))) {
			st.mu.Unlock()
			return false
		}
		if st.deleted || ctx.Err() != nil {
			st.ncclUnprotectedReported = false
			st.mu.Unlock()
			return false
		}
		if st.directive != nil && !isNCCLReportPhaseEligible(st.directive.Phase) {
			st.ncclUnprotectedReported = false
			st.mu.Unlock()
			return false
		}
		st.ncclReportInFlight = true
		st.ncclReportDoneCh = make(chan struct{})
		if mode == ncclReportAsync {
			sendCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), ncclAsyncReportTimeout)
			st.ncclReportCancel = cancel
			podSnap := pod.DeepCopy()
			st.mu.Unlock()
			go func() {
				defer cancel()
				_ = m.runNCCLReportLoop(sendCtx, st, podSnap, ident, curGen)
			}()
			return false
		}
		st.mu.Unlock()
		return m.runNCCLReportLoop(ctx, st, pod, ident, curGen)
	}
}

func (m *gangManager) runNCCLReportLoop(ctx context.Context, st *gangPodState, pod *corev1.Pod, ident gangPodIdentity, fallbackGen uint64) bool {
	finishLocked := func() {
		st.ncclReportInFlight = false
		st.ncclReportCancel = nil
		if st.ncclReportDoneCh != nil {
			close(st.ncclReportDoneCh)
			st.ncclReportDoneCh = nil
		}
	}
	for {
		st.mu.Lock()
		sentGen := st.desiredNCCLReportGenLocked(fallbackGen)
		if st.ncclUnprotectedReported && st.ncclReportedGen == sentGen {
			finishLocked()
			st.mu.Unlock()
			return true
		}
		if st.deleted || ctx.Err() != nil || (st.directive != nil && !isNCCLReportPhaseEligible(st.directive.Phase)) {
			st.ncclUnprotectedReported = false
			finishLocked()
			st.mu.Unlock()
			return false
		}
		sentSeq := st.ncclObsSeq
		sentUnprot := st.ncclUnprotected
		sentUnalign := sentUnprot && st.ncclUnalignable
		sentDetail := st.ncclReportDetail
		st.mu.Unlock()

		val := sentUnprot
		resp, code, err := m.reportAndApply(ctx, st, gang.ReportRequest{
			PodNamespace:    pod.Namespace,
			PodName:         pod.Name,
			ExpectedPodUID:  string(pod.UID),
			Gang:            gang.ActionRef{ID: ident.id, Index: ident.index, Gen: sentGen},
			State:           gang.MemberReady,
			NCCLUnprotected: &val,
			NCCLUnalignable: sentUnalign,
			Detail:          sentDetail,
		})

		st.mu.Lock()
		st.ncclReportHasAttempt = ctx.Err() == nil
		if st.ncclReportHasAttempt {
			st.ncclReportAttemptedSeq = sentSeq
			st.ncclReportAttemptedGen = sentGen
		}
		curGen := st.desiredNCCLReportGenLocked(fallbackGen)
		curUnprot := st.ncclUnprotected
		curUnalign := curUnprot && st.ncclUnalignable
		respEligible := false
		if resp.Directive == nil {
			respEligible = st.directive == nil || isNCCLReportPhaseEligible(st.directive.Phase)
		} else {
			respEligible = isNCCLReportPhaseEligible(resp.Directive.Phase) && resp.Directive.Gen == sentGen
		}
		acked := err == nil && code == http.StatusOK && resp.OK && respEligible
		samePayload := curUnprot == sentUnprot && curUnalign == sentUnalign && curGen == sentGen && st.ncclReportDetail == sentDetail
		if acked && samePayload {
			// The single coalesced sender guarantees no intervening report was sent,
			// so skip resending solely for a bumped ncclObsSeq on an identical payload.
			st.ncclUnprotectedReported = true
			st.ncclReportedGen = sentGen
			st.ncclClearPending = false
			finishLocked()
			st.mu.Unlock()
			return true
		}
		stateChanged := st.ncclObsSeq != sentSeq || curUnprot != sentUnprot || curUnalign != sentUnalign || curGen != sentGen
		if stateChanged {
			st.ncclUnprotectedReported = false
			canLoop := !st.deleted && ctx.Err() == nil &&
				(st.ncclObsSeq != sentSeq || curUnprot != sentUnprot || curUnalign != sentUnalign || curGen > sentGen)
			if canLoop {
				st.mu.Unlock()
				continue
			}
			finishLocked()
			st.mu.Unlock()
			return false
		}
		if acked {
			st.ncclUnprotectedReported = true
			st.ncclReportedGen = sentGen
			st.ncclClearPending = false
			finishLocked()
			st.mu.Unlock()
			return true
		}
		st.ncclUnprotectedReported = false
		finishLocked()
		st.mu.Unlock()
		return false
	}
}

const ncclSilentGPUVerifyTimeout = 3 * time.Second

func (m *gangManager) verifySilentGPUPodBounded(ctx context.Context, pod *corev1.Pod) bool {
	if m == nil || pod == nil || IsAnyNVMLCollectorPauseActive() {
		return false
	}
	verifyCtx, cancel := context.WithTimeout(ctx, ncclSilentGPUVerifyTimeout)
	defer cancel()
	verified, _, _, _ := m.verifySilentGPUPod(verifyCtx, pod, nil)
	return verified && verifyCtx.Err() == nil
}

func (m *gangManager) recordVerifiedSilentGPU(
	ctx context.Context,
	st *gangPodState,
	pod *corev1.Pod,
	ident gangPodIdentity,
	gen uint64,
	startSeq uint64,
	incomplete bool,
	mode ncclReportMode,
) bool {
	st.mu.Lock()
	if st.ncclObsSeq != startSeq || !st.canClearNCCLUnalignableLocked(incomplete) {
		st.mu.Unlock()
		return false
	}
	st.ncclBusySince = time.Time{}
	recovered := st.ncclUnprotected
	needReport := recovered || !st.ncclUnprotectedReported || st.ncclReportedGen != gen
	msg := "Silent GPU workload verified under trusted NCCL gate; gang protection active"
	st.ncclClearPending = st.ncclClearPending || recovered || st.ncclReportedGen == 0
	if recovered {
		st.ncclUnprotected = false
		st.ncclUnalignable = false
		st.ncclUnalignableWarnedFlags = 0
		st.ncclUnprotectedReported = false
		st.ncclObsSeq++
		msg = fmt.Sprintf("Silent GPU workload verified on gang pod %s/%s; clearing unprotected state", pod.Namespace, pod.Name)
	}
	obsSeq := st.ncclObsSeq
	if needReport {
		st.ncclReportDetail = msg
		st.ncclReportGen = gen
	}
	st.mu.Unlock()
	if !needReport {
		return true
	}
	if recovered && m.agent != nil {
		m.agent.log.Info(msg, "pod", pod.Name, "gang", ident.id, "gen", gen)
	}
	if mode != ncclReportDefer {
		_ = m.reportNCCLUnprotectedState(ctx, st, pod, ident, gen, false, false, obsSeq, msg, mode)
	}
	return true
}

func (m *gangManager) applyRetiredFatalPIDs(st *gangPodState, startSeq uint64, retired []int, incomplete bool) (canClear bool, curUnprotected bool, stale bool) {
	st.mu.Lock()
	defer st.mu.Unlock()
	if st.ncclObsSeq != startSeq {
		return false, st.ncclUnprotected, true
	}
	for _, pid := range retired {
		delete(st.ncclFatalPIDs, pid)
	}
	return st.canClearNCCLUnalignableLocked(incomplete), st.ncclUnprotected, false
}

func (m *gangManager) currentNCCLUnprotected(st *gangPodState) bool {
	st.mu.Lock()
	defer st.mu.Unlock()
	return st.ncclUnprotected
}

func (m *gangManager) refreshNCCLProtectionBeforeCut(ctx context.Context, st *gangPodState, pod *corev1.Pod) bool {
	if m == nil || st == nil || pod == nil {
		return false
	}
	st.mu.Lock()
	startSeq := st.ncclObsSeq
	wasUnprotected := st.ncclUnprotected
	hasGPU := st.hasGPU
	intercepted := st.ncclIntercepted
	reported := st.ncclUnprotectedReported
	reportedGen := st.ncclReportedGen
	allowSilentGPU := m.rayEnabled && st.directive != nil && st.directive.AllowSilentGPU
	trackedFatal := maps.Clone(st.ncclFatalPIDs)
	ident := st.ident
	gen := ident.gen
	if st.directive != nil && st.directive.Gen > 0 {
		gen = st.directive.Gen
	}
	st.mu.Unlock()

	if !wasUnprotected && !hasGPU {
		return false
	}
	scan := m.scanPodGateStatuses(ctx, pod)
	retired := m.findRetiredFatalPIDs(trackedFatal, scan)
	if fatalFlags := unalignableNCCLFlags(scan.statuses); fatalFlags != 0 {
		m.recordUnalignableNCCL(ctx, st, pod, ident, gen, startSeq, fatalFlags, scan.fatalByPID, retired, ncclReportAsync)
		return true
	}
	canClear, curUnprot, stale := m.applyRetiredFatalPIDs(st, startSeq, retired, scan.incomplete)
	if stale {
		if !curUnprot {
			m.finishNCCLClear(ctx, st, pod, ident, gen, "", scan.incomplete)
			return m.currentNCCLUnprotected(st)
		}
		return true
	}

	if !wasUnprotected {
		if intercepted {
			m.finishNCCLClear(ctx, st, pod, ident, gen, "NCCL call intercepted; gang protection restored", scan.incomplete)
			return m.currentNCCLUnprotected(st)
		}
		if hasInterceptedNCCLStatus(scan.statuses) {
			st.mu.Lock()
			if st.ncclObsSeq != startSeq || !st.canClearNCCLUnalignableLocked(scan.incomplete) {
				if st.ncclObsSeq == startSeq && !st.ncclUnprotected {
					st.ncclBusySince = time.Time{}
				}
				seqChanged := st.ncclObsSeq != startSeq
				unprot := st.ncclUnprotected
				st.mu.Unlock()
				if !unprot && (seqChanged || scan.incomplete) {
					m.finishNCCLClear(ctx, st, pod, ident, gen, "", scan.incomplete)
					return m.currentNCCLUnprotected(st)
				}
				return unprot
			}
			st.ncclIntercepted = true
			st.ncclClearPending = st.ncclClearPending || st.ncclReportedGen == 0
			st.ncclUnprotected = false
			st.ncclUnalignable = false
			st.ncclUnalignableWarnedFlags = 0
			st.ncclUnprotectedReported = false
			st.ncclBusySince = time.Time{}
			st.ncclObsSeq++
			const msg = "NCCL call intercepted; gang protection active"
			st.ncclReportDetail = msg
			st.ncclReportGen = gen
			st.mu.Unlock()
			m.finishNCCLClear(ctx, st, pod, ident, gen, msg, false)
		} else if allowSilentGPU && canClear && (!reported || reportedGen != gen) && m.verifySilentGPUPodBounded(ctx, pod) {
			_ = m.recordVerifiedSilentGPU(ctx, st, pod, ident, gen, startSeq, scan.incomplete, ncclReportDefer)
			m.finishNCCLClear(ctx, st, pod, ident, gen, "", scan.incomplete)
		} else {
			// No new proof (e.g. partial scan or failed silent-GPU re-check):
			// join an already in-flight pending clear without originating a new false.
			m.finishNCCLClear(ctx, st, pod, ident, gen, "", true)
		}
		return m.currentNCCLUnprotected(st)
	}

	if !canClear {
		return true
	}

	if !hasInterceptedNCCLStatus(scan.statuses) {
		if allowSilentGPU && m.verifySilentGPUPodBounded(ctx, pod) {
			_ = m.recordVerifiedSilentGPU(ctx, st, pod, ident, gen, startSeq, scan.incomplete, ncclReportDefer)
			m.finishNCCLClear(ctx, st, pod, ident, gen, "", scan.incomplete)
			return m.currentNCCLUnprotected(st)
		}
		return true
	}
	st.mu.Lock()
	if st.ncclObsSeq != startSeq || !st.canClearNCCLUnalignableLocked(scan.incomplete) {
		st.mu.Unlock()
		m.finishNCCLClear(ctx, st, pod, ident, gen, "", scan.incomplete)
		return m.currentNCCLUnprotected(st)
	}
	wasUnalignable := st.ncclUnalignable
	st.ncclIntercepted = true
	st.ncclClearPending = true
	st.ncclUnprotected = false
	st.ncclUnalignable = false
	st.ncclUnalignableWarnedFlags = 0
	st.ncclUnprotectedReported = false
	st.ncclBusySince = time.Time{}
	st.ncclObsSeq++
	msg := formatNCCLRecoveryMessage(pod, wasUnalignable)
	st.ncclReportDetail = msg
	st.ncclReportGen = gen
	st.mu.Unlock()
	if m.agent != nil {
		m.agent.log.Info(msg, "pod", pod.Name, "gang", ident.id, "gen", gen)
	}
	m.emitGangEvent(pod, corev1.EventTypeNormal, gang.ReasonNCCLIntercepted, msg)
	m.finishNCCLClear(ctx, st, pod, ident, gen, msg, false)
	return m.currentNCCLUnprotected(st)
}

// finishNCCLClear reports a clean state before a cut within one
// ncclClearConfirmBudget. It retries only while the controller may still hold an
// unprotected flag, and after a partial scan it only joins a report already in
// flight. An unconfirmed clear is not a decline: the controller still judges the
// cut request by its own record.
func (m *gangManager) finishNCCLClear(ctx context.Context, st *gangPodState, pod *corev1.Pod, ident gangPodIdentity, gen uint64, detail string, incomplete bool) {
	cctx, cancel := context.WithTimeout(ctx, ncclClearConfirmBudget)
	defer cancel()
	for {
		st.mu.Lock()
		curGen := st.desiredNCCLReportGenLocked(gen)
		done := st.ncclUnprotected || len(st.ncclFatalPIDs) != 0 || st.deleted ||
			(st.ncclUnprotectedReported && st.ncclReportedGen == curGen) ||
			(st.directive != nil && !isNCCLReportPhaseEligible(st.directive.Phase))
		seq, pending, inFlight := st.ncclObsSeq, st.ncclClearPending, st.ncclReportInFlight
		var doneCh chan struct{}
		if !done && incomplete && pending && inFlight {
			doneCh = st.ncclReportDoneCh
			if doneCh == nil {
				doneCh = make(chan struct{})
				st.ncclReportDoneCh = doneCh
			}
		}
		st.mu.Unlock()
		if done || cctx.Err() != nil {
			return
		}
		if incomplete {
			// Wait only on an already in-flight clear; never originate a new
			// false report from a partial scan if that sender finishes or cancels.
			if doneCh == nil {
				return
			}
			select {
			case <-doneCh:
				continue
			case <-cctx.Done():
				return
			}
		}
		if m.reportNCCLUnprotectedState(cctx, st, pod, ident, curGen, false, false, seq, detail, ncclReportWaitSync) || !pending {
			return
		}
		sleepWithCtx(cctx, 250*time.Millisecond)
	}
}

func (m *gangManager) checkPodNCCLInterception(ctx context.Context, st *gangPodState, now time.Time) {
	if m == nil || st == nil {
		return
	}
	st.mu.Lock()
	if st.deleted || st.terminating || st.disowned || !st.hasGPU || st.restoreActive || !st.readyReported || st.pod == nil {
		st.mu.Unlock()
		return
	}
	if st.directive == nil || st.directive.Phase != gang.PhaseRunning {
		st.mu.Unlock()
		return
	}
	startSeq := st.ncclObsSeq
	settled := st.ncclIntercepted && !st.ncclUnprotected && st.ncclUnprotectedReported && st.ncclReportedGen == st.directive.Gen
	podSnap := st.pod.DeepCopy()
	ident := st.ident
	gen := st.directive.Gen
	allowSilentGPU := m.rayEnabled && st.directive.AllowSilentGPU
	alreadyIntercepted := st.ncclIntercepted
	wasUnprotected := st.ncclUnprotected
	wasUnalignable := st.ncclUnalignable
	wasUnalignableFlags := st.ncclUnalignableWarnedFlags
	wasReported := st.ncclUnprotectedReported
	reportedGen := st.ncclReportedGen
	trackedFatal := maps.Clone(st.ncclFatalPIDs)
	st.mu.Unlock()

	// Always scan gate statuses for fatal unalignable flags even after healthy
	// interception was latched; skip nvidia-smi pmon and RPCs when settled and clean.
	scan := m.scanPodGateStatuses(ctx, podSnap)
	retired := m.findRetiredFatalPIDs(trackedFatal, scan)
	if fatalFlags := unalignableNCCLFlags(scan.statuses); fatalFlags != 0 {
		m.recordUnalignableNCCL(ctx, st, podSnap, ident, gen, startSeq, fatalFlags, scan.fatalByPID, retired, ncclReportRunIfIdle)
		return
	}
	canClear, _, stale := m.applyRetiredFatalPIDs(st, startSeq, retired, scan.incomplete)
	if stale || settled {
		return
	}

	if alreadyIntercepted {
		if canClear && !wasUnprotected && (!wasReported || reportedGen != gen) {
			_ = m.reportNCCLUnprotectedState(ctx, st, podSnap, ident, gen, false, false, startSeq, "NCCL call intercepted; gang protection restored", ncclReportRunIfIdle)
		}
		return
	}

	if canClear && hasInterceptedNCCLStatus(scan.statuses) {
		st.mu.Lock()
		if st.ncclObsSeq != startSeq || !st.canClearNCCLUnalignableLocked(scan.incomplete) {
			st.mu.Unlock()
			return
		}
		st.ncclIntercepted = true
		st.ncclBusySince = time.Time{}
		recovered := st.ncclUnprotected
		recoveredUnalignable := st.ncclUnalignable
		st.ncclClearPending = st.ncclClearPending || recovered || st.ncclReportedGen == 0
		st.ncclUnprotected = false
		st.ncclUnalignable = false
		st.ncclUnalignableWarnedFlags = 0
		st.ncclUnprotectedReported = false
		st.ncclObsSeq++
		obsSeq := st.ncclObsSeq
		msg := "NCCL call intercepted; gang protection active"
		if recovered {
			msg = formatNCCLRecoveryMessage(podSnap, recoveredUnalignable)
		}
		st.ncclReportDetail = msg
		st.ncclReportGen = gen
		st.mu.Unlock()
		if recovered {
			if m.agent != nil {
				m.agent.log.Info(msg, "pod", podSnap.Name, "gang", ident.id, "gen", gen)
			}
			m.emitGangEvent(podSnap, corev1.EventTypeNormal, gang.ReasonNCCLIntercepted, msg)
		}
		// Report false once per agent process/Pod/gen so a prior agent's
		// unprotected flag is cleared after restart (zero-write no-op when false).
		_ = m.reportNCCLUnprotectedState(ctx, st, podSnap, ident, gen, false, false, obsSeq, msg, ncclReportRunIfIdle)
		return
	}

	if !canClear && !wasUnprotected && hasInterceptedNCCLStatus(scan.statuses) {
		st.mu.Lock()
		if st.ncclObsSeq == startSeq {
			st.ncclBusySince = time.Time{}
		}
		st.mu.Unlock()
		return
	}

	threshold := m.ncclBusyThreshold
	if threshold <= 0 {
		threshold = gang.DefaultNCCLUninterceptedBusyDuration
	}
	warnMsg := fmt.Sprintf("No NCCL calls intercepted on gang pod %s/%s after %s of busy GPU work; marking gang unprotected until the first intercepted NCCL call",
		podSnap.Namespace, podSnap.Name, threshold)
	if wasUnalignable {
		warnMsg = formatUnalignableNCCLWarning(podSnap, wasUnalignableFlags)
	}

	if wasUnprotected && (!allowSilentGPU || !canClear) {
		if !wasReported || reportedGen != gen {
			_ = m.reportNCCLUnprotectedState(ctx, st, podSnap, ident, gen, true, wasUnalignable, startSeq, warnMsg, ncclReportRunIfIdle)
		}
		return
	}

	pids := m.containerHostPIDs(ctx, podSnap)
	probeFn := m.probePodGPUBusyFn
	if probeFn == nil {
		probeFn = defaultProbePodGPUBusy
	}
	busy, ok := probeFn(ctx, podSnap, pids)

	if allowSilentGPU && canClear && ((ok && busy) || wasUnprotected || !wasReported || reportedGen != gen) {
		if m.verifySilentGPUPodBounded(ctx, podSnap) {
			if m.recordVerifiedSilentGPU(ctx, st, podSnap, ident, gen, startSeq, scan.incomplete, ncclReportRunIfIdle) {
				return
			}
		}
	}

	if wasUnprotected {
		if !wasReported || reportedGen != gen {
			_ = m.reportNCCLUnprotectedState(ctx, st, podSnap, ident, gen, true, wasUnalignable, startSeq, warnMsg, ncclReportRunIfIdle)
		}
		return
	}

	if !ok {
		st.mu.Lock()
		st.ncclBusySince = time.Time{}
		st.mu.Unlock()
		return
	}

	emitWarn := false
	st.mu.Lock()
	if st.ncclObsSeq != startSeq || st.ncclIntercepted || st.ncclUnprotected || st.ncclUnalignable || st.deleted || st.terminating || st.disowned {
		st.mu.Unlock()
		return
	}
	if !busy {
		st.ncclBusySince = time.Time{}
		st.mu.Unlock()
		return
	}
	if st.ncclBusySince.IsZero() {
		st.ncclBusySince = now
		st.mu.Unlock()
		return
	}
	if now.Sub(st.ncclBusySince) < threshold {
		st.mu.Unlock()
		return
	}
	st.ncclUnprotected = true
	st.ncclClearPending = false
	st.ncclUnprotectedReported = false
	st.ncclObsSeq++
	obsSeq := st.ncclObsSeq
	st.ncclReportDetail = warnMsg
	st.ncclReportGen = gen
	if !st.ncclUnprotectedWarned {
		st.ncclUnprotectedWarned = true
		emitWarn = true
	}
	st.mu.Unlock()

	if emitWarn {
		if m.agent != nil {
			m.agent.log.Info("Warning: "+warnMsg, "pod", podSnap.Name, "gang", ident.id, "gen", gen, "threshold", threshold.String())
		}
		m.emitGangWarning(podSnap, gang.ReasonNCCLNotIntercepted, warnMsg)
	}
	_ = m.reportNCCLUnprotectedState(ctx, st, podSnap, ident, gen, true, false, obsSeq, warnMsg, ncclReportRunIfIdle)
}

func parseNvidiaSMIPmonBusyPIDs(raw string, pidSet map[int]struct{}, minSMPct int) bool {
	if len(pidSet) == 0 {
		return false
	}
	for line := range strings.Lines(raw) {
		trimmed := strings.TrimSpace(line)
		if trimmed == "" || strings.HasPrefix(trimmed, "#") {
			continue
		}
		fields := strings.Fields(trimmed)
		if len(fields) < 4 {
			continue
		}
		pid, err := strconv.Atoi(fields[1])
		if err != nil {
			continue
		}
		if _, ok := pidSet[pid]; !ok {
			continue
		}
		sm, err := strconv.Atoi(fields[3])
		if err == nil && sm >= minSMPct {
			return true
		}
	}
	return false
}

func defaultProbePodGPUBusy(ctx context.Context, _ *corev1.Pod, pids []int) (bool, bool) {
	if len(pids) == 0 || isCPUNodeClassEnv() {
		return false, false
	}
	nvmlSamplerGateMu.RLock()
	defer nvmlSamplerGateMu.RUnlock()
	if IsAnyNVMLCollectorPauseActive() {
		return false, false
	}
	qCtx, cancel := context.WithTimeout(ctx, 2*time.Second)
	defer cancel()
	var cmd *exec.Cmd
	if _, err := os.Stat("/usr/local/nvidia/bin/nvidia-smi"); err == nil {
		cmd = exec.CommandContext(qCtx, "/usr/local/nvidia/bin/nvidia-smi", "pmon", "-c", "1", "-s", "u")
	} else if _, err := os.Stat("/host/proc/1/root/usr/local/nvidia/bin/nvidia-smi"); err == nil {
		cmd = exec.CommandContext(qCtx, "nsenter", "-t", "1", "-m", "-u", "-i", "-n", "-p", "--",
			"/usr/local/nvidia/bin/nvidia-smi", "pmon", "-c", "1", "-s", "u")
	} else {
		return false, false
	}
	cmd.Env = []string{
		"PATH=/usr/local/nvidia/bin:/usr/bin:/bin",
		"LD_LIBRARY_PATH=/usr/local/nvidia/lib64",
	}
	out, err := cmd.Output()
	if err != nil {
		return false, false
	}
	pidSet := make(map[int]struct{}, len(pids))
	for _, pid := range pids {
		if pid > 1 {
			pidSet[pid] = struct{}{}
		}
	}
	return parseNvidiaSMIPmonBusyPIDs(string(out), pidSet, ncclBusyGPUUtilMinPct), true
}

func (m *gangManager) emitGangWarning(pod *corev1.Pod, reason, message string) {
	m.emitGangEvent(pod, corev1.EventTypeWarning, reason, message)
}

func (m *gangManager) emitGangEvent(pod *corev1.Pod, eventType, reason, message string) {
	if m == nil || m.agent == nil || m.agent.clientset == nil || pod == nil {
		return
	}
	now := metav1.Now()
	ev := &corev1.Event{
		ObjectMeta: metav1.ObjectMeta{
			GenerateName: pod.Name + "-gang-",
			Namespace:    pod.Namespace,
		},
		InvolvedObject: corev1.ObjectReference{
			Kind:       "Pod",
			Namespace:  pod.Namespace,
			Name:       pod.Name,
			UID:        pod.UID,
			APIVersion: "v1",
		},
		Reason:         reason,
		Message:        message,
		Type:           eventType,
		FirstTimestamp: now,
		LastTimestamp:  now,
		Count:          1,
		Source: corev1.EventSource{
			Component: "hibernaut-agent",
			Host:      m.agent.effectiveNodeName(),
		},
	}
	go func() {
		evCtx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		_, _ = m.agent.clientset.CoreV1().Events(pod.Namespace).Create(evCtx, ev, metav1.CreateOptions{})
	}()
}

// onlyGangDirectiveChanged reports whether oldObj and newObj represent the same Pod differing solely
// in ResourceVersion and controller-written gang directive annotations (AnnGangDirective / AnnGangGen),
// letting the node-scoped Pod informer skip enqueuing unrelated single-node reconcile work.
func onlyGangDirectiveChanged(oldObj, newObj interface{}) bool {
	oldPod, ok1 := oldObj.(*corev1.Pod)
	newPod, ok2 := newObj.(*corev1.Pod)
	if !ok1 || !ok2 || oldPod == nil || newPod == nil || oldPod.UID != newPod.UID {
		return false
	}
	if oldPod.Generation != newPod.Generation ||
		!oldPod.DeletionTimestamp.Equal(newPod.DeletionTimestamp) ||
		oldPod.Status.Phase != newPod.Status.Phase ||
		oldPod.Status.PodIP != newPod.Status.PodIP ||
		!slices.Equal(oldPod.Status.PodIPs, newPod.Status.PodIPs) ||
		len(oldPod.Status.ContainerStatuses) != len(newPod.Status.ContainerStatuses) ||
		len(oldPod.Status.InitContainerStatuses) != len(newPod.Status.InitContainerStatuses) ||
		len(oldPod.Finalizers) != len(newPod.Finalizers) ||
		!maps.Equal(oldPod.Labels, newPod.Labels) {
		return false
	}
	oldDir := oldPod.Annotations[gang.AnnGangDirective]
	newDir := newPod.Annotations[gang.AnnGangDirective]
	if oldDir == newDir {
		return false
	}
	return annotationsEqualIgnoringGangDirective(oldPod.Annotations, newPod.Annotations)
}

func annotationsEqualIgnoringGangDirective(a, b map[string]string) bool {
	for k, v := range a {
		if k == gang.AnnGangDirective || k == gang.AnnGangGen {
			continue
		}
		if bv, ok := b[k]; !ok || bv != v {
			return false
		}
	}
	for k := range b {
		if k == gang.AnnGangDirective || k == gang.AnnGangGen {
			continue
		}
		if _, ok := a[k]; !ok {
			return false
		}
	}
	return true
}
