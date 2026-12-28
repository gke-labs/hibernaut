// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// Modifications Copyright 2026 Google LLC
// SPDX-License-Identifier: Apache-2.0

package cuda

import (
	"cmp"
	"context"
	"encoding/binary"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"math/rand/v2"
	"os"
	"os/exec"
	"path/filepath"
	"runtime"
	"slices"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/go-logr/logr"
	"golang.org/x/sync/errgroup"
	"golang.org/x/sys/unix"

	snapshotruntime "github.com/ai-dynamo/snapshot/agent/pkg/runtime"
)

const (
	CoordinatorBinaryName        = "cuinterpose-coordinator"
	DefaultCoordinatorBinaryPath = "/usr/local/bin/" + CoordinatorBinaryName

	// The core binds one endpoint per process in the workload's /tmp, named by
	// its namespace PID.
	cuInterposeSocketDir     = "/tmp"
	CuInterposeSocketPattern = cuInterposeSocketDir + "/cuinterpose-*.sock"

	carrierTimeoutSecondsEnv = "SNAPSHOT_CARRIER_TIMEOUT_SECONDS"
	coordinatorWaitDelay     = 10 * time.Second
)

// CuInterposeTarget selects the source container a coordinator command runs in.
type CuInterposeTarget struct {
	ProcRoot string
	// HostPID indexes ProcRoot and selects the namespaces the coordinator enters.
	HostPID int
	// NamespacePIDs are the participants' innermost namespace PIDs, which name their
	// coordinator endpoints.
	NamespacePIDs []int
	Binary        string
}

type cuInterposeOperation string

const (
	cuInterposeInspect     cuInterposeOperation = "inspect"
	cuInterposePrepare     cuInterposeOperation = "prepare"
	cuInterposeRestore     cuInterposeOperation = "restore"
	cuInterposePauseHooks  cuInterposeOperation = "pause-hooks"
	cuInterposeResumeHooks cuInterposeOperation = "resume-hooks"
)

// InspectCuInterpose only reads state and requires every participant to reply and pass
// topology validation before the caller enters the phase where failure requires source
// termination.
func InspectCuInterpose(ctx context.Context, target CuInterposeTarget) error {
	return runCuInterposeInContainer(ctx, cuInterposeInspect, target, "", false)
}

// PauseCuInterposeHooks closes the CuInterpose futex hook gate across every participant
// and waits for active CUDA shim hooks to drain before CUDA process lock and ptrace seize.
func PauseCuInterposeHooks(ctx context.Context, target CuInterposeTarget) error {
	_, _, err := pauseCuInterposeHooksWithWorkerTIDs(ctx, target)
	return err
}

func pauseCuInterposeHooksWithWorkerTIDs(ctx context.Context, target CuInterposeTarget) (map[int]map[int]bool, bool, error) {
	out, err := runCuInterposeInContainerOutput(ctx, cuInterposePauseHooks, target, "", false)
	if err != nil {
		return nil, false, err
	}
	tids, ok := parseCoordinatorWorkerTIDsOutput(out)
	return tids, ok, nil
}

// ResumeCuInterposeHooks reopens the CuInterpose futex hook gate across every participant
// when a quiesce or pre-prepare checkpoint attempt aborts with the process left running.
func ResumeCuInterposeHooks(ctx context.Context, target CuInterposeTarget) error {
	return runCuInterposeInContainer(ctx, cuInterposeResumeHooks, target, "", false)
}

// PrepareCuInterpose prepares CuInterpose allocations for checkpointing, streaming GPU
// carrier contents to external sidecar files via SCM_RIGHTS and removing shared mappings,
// so the caller must terminate the source on failure.
func PrepareCuInterpose(ctx context.Context, target CuInterposeTarget, checkpointDir string) error {
	return runCuInterposeInContainer(ctx, cuInterposePrepare, target, checkpointDir, false)
}

// RestoreCuInterposeInContainer remaps shared CuInterpose allocations inside the source
// container when rolling back a failed host-side CRIU dump after PrepareCuInterpose ran.
func RestoreCuInterposeInContainer(ctx context.Context, target CuInterposeTarget, checkpointDir string) error {
	return runCuInterposeInContainer(ctx, cuInterposeRestore, target, checkpointDir, true)
}

// RestoreCuInterposeInTarget enters target's namespaces from an agent-rooted
// mount namespace and runs static cuinterpose-coordinator restore (streaming
// carriers into GPU VRAM with hole-punching enabled, keepSidecar=false).
func RestoreCuInterposeInTarget(ctx context.Context, target CuInterposeTarget, checkpointDir string) error {
	return runCuInterposeInContainer(ctx, cuInterposeRestore, target, checkpointDir, false)
}

func runCuInterposeInContainer(
	ctx context.Context,
	operation cuInterposeOperation,
	target CuInterposeTarget,
	checkpointDir string,
	keepSidecar bool,
) error {
	_, err := runCuInterposeInContainerOutput(ctx, operation, target, checkpointDir, keepSidecar)
	return err
}

func runCuInterposeInContainerOutput(
	ctx context.Context,
	operation cuInterposeOperation,
	target CuInterposeTarget,
	checkpointDir string,
	keepSidecar bool,
) ([]byte, error) {
	processDir := filepath.Join(target.ProcRoot, strconv.Itoa(target.HostPID))
	mountNS, err := os.Open(filepath.Join(processDir, "ns/mnt"))
	if err != nil {
		return nil, fmt.Errorf("cuinterpose %s: open mount namespace for process %d: %w", operation, target.HostPID, err)
	}
	defer mountNS.Close()
	cmd, closeFiles, err := snapshotruntime.CommandConfinedInNamespacesWithGuardCap(ctx, target.ProcRoot, target.HostPID, mountNS, filepath.Join(processDir, "root"), target.Binary)
	if err != nil {
		return nil, fmt.Errorf("cuinterpose %s: prepare namespace command %s for process %d: %w", operation, target.Binary, target.HostPID, err)
	}
	defer closeFiles()
	if checkpointDir != "" {
		checkpoint, err := os.Open(checkpointDir)
		if err != nil {
			return nil, fmt.Errorf("cuinterpose %s: open checkpoint directory for process %d: %w", operation, target.HostPID, err)
		}
		defer checkpoint.Close()
		checkpointDir = snapshotruntime.InheritFile(cmd, checkpoint)
	}
	var uploaderReserveMiB uint64
	if operation == cuInterposePrepare {
		if mib, ok := UploaderReserveMiBFromContext(ctx); ok {
			uploaderReserveMiB = mib
		}
	}
	command := coordinatorCommand{
		operation:          operation,
		checkpointDir:      checkpointDir,
		namespacePIDs:      target.NamespacePIDs,
		keepSidecar:        keepSidecar,
		uploaderReserveMiB: uploaderReserveMiB,
	}
	cmd.Args = append(cmd.Args, command.args()...)
	configureCoordinatorCommand(ctx, cmd)
	return executeCoordinatorOutput(cmd)
}

// RestoreCuInterpose runs inside the restored namespaces through a binary descriptor
// opened before CRIU.
func RestoreCuInterpose(ctx context.Context, checkpointDir string, namespacePIDs []int, binary string) error {
	// Sharing nsrestore's process group lets cancellation by its host parent reach this
	// coordinator even if nsrestore has already been killed.
	command := coordinatorCommand{operation: cuInterposeRestore, checkpointDir: checkpointDir, namespacePIDs: namespacePIDs}
	cmd, closeCmd := CommandWithLoaderInhibitCache(ctx, binary, command.args()...)
	defer closeCmd()
	configureCoordinatorCommand(ctx, cmd)
	return executeCoordinator(cmd)
}

func configureCoordinatorCommand(ctx context.Context, cmd *exec.Cmd) {
	if cmd.WaitDelay == 0 {
		cmd.WaitDelay = coordinatorWaitDelay
	}
	env := scrubbedCoordinatorBaseEnv()
	if val, ok := os.LookupEnv(carrierTimeoutSecondsEnv); ok && val != "" {
		cmd.Env = append(env, carrierTimeoutSecondsEnv+"="+val)
		return
	}
	deadline, hasDeadline := ctx.Deadline()
	if !hasDeadline {
		cmd.Env = env
		return
	}
	secs := max(5, int(time.Until(deadline).Seconds()))
	cmd.Env = append(env, fmt.Sprintf("%s=%d", carrierTimeoutSecondsEnv, secs))
}

func executeCoordinator(cmd *exec.Cmd) error {
	_, err := executeCoordinatorOutput(cmd)
	return err
}

func executeCoordinatorOutput(cmd *exec.Cmd) ([]byte, error) {
	output, err := cmd.CombinedOutput()
	trimmed := strings.TrimSpace(string(output))
	if err != nil {
		return output, fmt.Errorf("cuinterpose coordinator: %w: %s", err, trimmed)
	}
	if trimmed != "" {
		_, _ = fmt.Fprintln(os.Stderr, trimmed)
	}
	return output, nil
}

// CuInterposeWorkerTIDsFilename stores the verified CuInterpose background
// worker innermost TIDs per participant inside the checkpoint directory.
const CuInterposeWorkerTIDsFilename = "cuinterpose-workers.json"

type coordinatorWorkerTIDsPayload struct {
	WorkerTIDs map[string][]int `json:"worker_tids"`
}

func parseCoordinatorWorkerTIDsOutput(raw []byte) (map[int]map[int]bool, bool) {
	for line := range strings.Lines(string(raw)) {
		trimmed := strings.TrimSpace(line)
		if !strings.HasPrefix(trimmed, "{") || !strings.Contains(trimmed, `"worker_tids"`) {
			continue
		}
		var payload coordinatorWorkerTIDsPayload
		if err := json.Unmarshal([]byte(trimmed), &payload); err != nil || payload.WorkerTIDs == nil {
			continue
		}
		out := make(map[int]map[int]bool, len(payload.WorkerTIDs))
		for rawPID, tids := range payload.WorkerTIDs {
			nsPID, err := strconv.Atoi(strings.TrimSpace(rawPID))
			if err != nil || nsPID <= 0 {
				continue
			}
			tidSet := make(map[int]bool, len(tids))
			for _, tid := range tids {
				if tid > 0 {
					tidSet[tid] = true
				}
			}
			out[nsPID] = tidSet
		}
		return out, true
	}
	return nil, false
}

// ReadCheckpointCuInterposeWorkerTIDs reads cuinterpose-workers.json from
// checkpointDir if present (returning (nil, false) for legacy checkpoints).
func ReadCheckpointCuInterposeWorkerTIDs(checkpointDir string) (map[int]map[int]bool, bool) {
	if strings.TrimSpace(checkpointDir) == "" {
		return nil, false
	}
	p := filepath.Join(checkpointDir, CuInterposeWorkerTIDsFilename)
	fd, err := unix.Open(p, unix.O_RDONLY|unix.O_NOFOLLOW|unix.O_CLOEXEC|unix.O_NONBLOCK, 0)
	if err != nil {
		return nil, false
	}
	f := os.NewFile(uintptr(fd), p)
	defer f.Close()
	info, err := f.Stat()
	if err != nil || !info.Mode().IsRegular() || info.Size() <= 0 || info.Size() > 64*1024 {
		return nil, false
	}
	raw, err := io.ReadAll(io.LimitReader(f, 64*1024))
	if err != nil {
		return nil, false
	}
	return parseCoordinatorWorkerTIDsOutput(raw)
}

type verifiedCuInterposeTIDsContextKey struct{}

type verifiedCuInterposeTIDsHolder struct {
	byNSPID map[int]map[int]bool
}

// WithVerifiedCuInterposeWorkerTIDs attaches coordinator-verified CuInterpose
// worker innermost TIDs (keyed by innermost namespace PID) to ctx so
// seizeProcessTreeThreads verifies "cuinterpose-*" comm threads against exact
// coordinator TIDs instead of trusting spoofable comm names alone.
func WithVerifiedCuInterposeWorkerTIDs(ctx context.Context, byNSPID map[int]map[int]bool) context.Context {
	return context.WithValue(ctx, verifiedCuInterposeTIDsContextKey{}, verifiedCuInterposeTIDsHolder{byNSPID: byNSPID})
}

func verifiedCuInterposeWorkerTIDsFromContext(ctx context.Context) (map[int]map[int]bool, bool) {
	if ctx == nil {
		return nil, false
	}
	h, ok := ctx.Value(verifiedCuInterposeTIDsContextKey{}).(verifiedCuInterposeTIDsHolder)
	if !ok {
		return nil, false
	}
	return h.byNSPID, true
}

type uploaderReserveMiBContextKey struct{}

// WithUploaderReserveMiB attaches the active GCS compressed uploader reserve (in MiB)
// to ctx so PrepareCuInterpose forwards --uploader-reserve-mib to cuinterpose-coordinator
// without changing intermediate executor function signatures.
func WithUploaderReserveMiB(ctx context.Context, reserveMiB uint64) context.Context {
	if ctx == nil {
		ctx = context.Background()
	}
	return context.WithValue(ctx, uploaderReserveMiBContextKey{}, reserveMiB)
}

// UploaderReserveMiBFromContext retrieves any non-zero dynamic uploader reserve (in MiB)
// attached via WithUploaderReserveMiB.
func UploaderReserveMiBFromContext(ctx context.Context) (uint64, bool) {
	if ctx == nil {
		return 0, false
	}
	mib, ok := ctx.Value(uploaderReserveMiBContextKey{}).(uint64)
	if !ok || mib == 0 {
		return 0, false
	}
	return mib, true
}

// coordinatorCommand describes one coordinator invocation.
type coordinatorCommand struct {
	operation          cuInterposeOperation
	checkpointDir      string
	namespacePIDs      []int
	keepSidecar        bool
	uploaderReserveMiB uint64
}

func (c coordinatorCommand) args() []string {
	args := []string{"--" + string(c.operation)}
	if c.checkpointDir != "" {
		args = append(args, "--checkpoint-dir", c.checkpointDir)
	}
	if c.operation == cuInterposePrepare && c.uploaderReserveMiB > 0 {
		args = append(args, "--uploader-reserve-mib", strconv.FormatUint(c.uploaderReserveMiB, 10))
	}
	if c.keepSidecar && c.operation == cuInterposeRestore {
		args = append(args, "--keep-sidecar")
	}
	args = append(args, "--socket-dir", cuInterposeSocketDir)
	for _, pid := range c.namespacePIDs {
		args = append(args, "--process", strconv.Itoa(pid))
	}
	return args
}

const (
	// QuiesceTimeoutEnv overrides the overall timeout budget (in milliseconds)
	// for QuiesceProcessTreeForCuInterpose and QuiesceRestoredProcessTreeForCuInterpose.
	QuiesceTimeoutEnv     = "HIBERNAUT_QUIESCE_TIMEOUT_MS"
	QuiesceCatchupR1Env   = "HIBERNAUT_QUIESCE_CATCHUP_R1_MS"
	QuiesceCatchupR2Env   = "HIBERNAUT_QUIESCE_CATCHUP_R2_MS"
	QuiesceCatchupR3Env   = "HIBERNAUT_QUIESCE_CATCHUP_R3_MS"
	QuiesceCatchupR4Env   = "HIBERNAUT_QUIESCE_CATCHUP_R4_MS"
	QuiesceCatchupR5Env   = "HIBERNAUT_QUIESCE_CATCHUP_R5_MS"
	QuiesceCatchupR6Env   = "HIBERNAUT_QUIESCE_CATCHUP_R6_MS"
	QuiesceRetryMinEnv    = "HIBERNAUT_QUIESCE_RETRY_MIN_MS"
	QuiesceRetryJitterEnv = "HIBERNAUT_QUIESCE_RETRY_JITTER_MS"

	defaultQuiesceTimeout                  = 10 * time.Second
	minBudgetScaledQuiesceTimeout          = 5 * time.Second
	maxBudgetScaledQuiesceTimeout          = 30 * time.Second
	quiesceCaptureBudgetDivisor            = 5
	quiesceDefaultAmbiguousStateProbeLimit = 500 * time.Millisecond
	quiesceUnlockMaxConcurrency            = 16
	quiesceFirstAttemptLockTimeoutMs       = 500
	quiesceSecondAttemptLockTimeoutMs      = 1500
	quiesceThirdAttemptLockTimeoutMs       = 3000
	defaultQuiesceAttemptLockTimeoutMs     = 4000
	splitCollectiveSubRoundLockCapMs       = 1000
	splitCollectiveInitialProbeTimeoutMs   = 100
	splitCollectiveProbeLockTimeoutMs      = 200
	quiesceDeadlineSafetyReserveMs         = 200
	taintedTracerDetachWaitTimeout         = 500 * time.Millisecond
	quiesceDefaultCatchupR1                = 60 * time.Millisecond
	quiesceDefaultCatchupR2                = 120 * time.Millisecond
	quiesceDefaultCatchupR3                = 180 * time.Millisecond
	quiesceDefaultCatchupR4                = 240 * time.Millisecond
	quiesceDefaultCatchupR5                = 300 * time.Millisecond
	quiesceDefaultCatchupR6                = 650 * time.Millisecond
	quiesceMaxScaledCatchup                = 800 * time.Millisecond
	quiesceRetryBackoffMin                 = 80 * time.Millisecond
	quiesceRetryBackoffJitterMax           = 120 * time.Millisecond
	maxQuiesceRescanPasses                 = 8
	maxCriticalDrainRounds                 = 20
	maxAdvisoryStackDrainRounds            = 4
	maxSplitCollectiveSubRounds            = 6
	criticalStackScanBytes                 = 8192
)

var (
	quiesceProcRoot                   = "/proc"
	quiesceStopWaitTimeout            = 2 * time.Second
	quiesceCleanupTimeout             = 5 * time.Second
	quiesceAmbiguousStateProbeTimeout = quiesceDefaultAmbiguousStateProbeLimit
	cuInterposeCoordinatorBinaryPath  = DefaultCoordinatorBinaryPath
	quiesceAfterScanPassHook          func(pass int)
	quiesceForceStopTimeoutHook       func(pid, tid int) bool
	quiesceForceDetachFailHook        func(pid, tid int) bool
)

type quiesceHookTargetContextKey struct{}
type quiesceGateHeldContextKey struct{}

const maxGateHeldQuiesceRetryBudget = 15 * time.Second

// GateHeldQuiesceOptions configures pre-destructive CUDA quiesce when all
// collective ranks are already held at an external barrier. When attached via
// WithGateHeldQuiesce, QuiesceProcessTreeForCuInterpose skips single-node
// split-collective lagging-rank reopening, keeps all seized threads stopped
// after unlocking, and retries the lock once within min(15s, 20% of remaining
// cut budget) if all ranks remain held.
type GateHeldQuiesceOptions struct {
	CutDeadline  time.Time
	AllRanksHeld func(context.Context) bool
}

// WithGateHeldQuiesce marks ctx as a pre-destructive quiesce whose collective
// ranks are externally gate-held.
func WithGateHeldQuiesce(ctx context.Context, opts GateHeldQuiesceOptions) context.Context {
	return context.WithValue(ctx, quiesceGateHeldContextKey{}, opts)
}

func gateHeldQuiesceFromContext(ctx context.Context) (GateHeldQuiesceOptions, bool) {
	if ctx == nil {
		return GateHeldQuiesceOptions{}, false
	}
	opts, ok := ctx.Value(quiesceGateHeldContextKey{}).(GateHeldQuiesceOptions)
	return opts, ok
}

func gateHeldQuiesceRetryBudget(now, cutDeadline time.Time, ctx context.Context) time.Duration {
	dl := cutDeadline
	if ctx != nil {
		if ctxDl, ok := ctx.Deadline(); ok && (dl.IsZero() || ctxDl.Before(dl)) {
			dl = ctxDl
		}
	}
	if dl.IsZero() {
		return maxGateHeldQuiesceRetryBudget
	}
	rem := dl.Sub(now)
	if rem <= 0 {
		return 0
	}
	return min(maxGateHeldQuiesceRetryBudget, rem/5)
}

// WithQuiesceCuInterposeTarget attaches an explicit CuInterposeTarget to ctx so
// QuiesceProcessTreeForCuInterpose pauses CuInterpose shim hooks prior to CUDA lock
// and resumes them automatically on any failed quiesce attempt.
func WithQuiesceCuInterposeTarget(ctx context.Context, target CuInterposeTarget) context.Context {
	return context.WithValue(ctx, quiesceHookTargetContextKey{}, target)
}

// ResolveQuiesceHookTarget resolves either the explicit CuInterposeTarget attached
// to ctx or discovers the active coordinator target from procRoot and pids.
func ResolveQuiesceHookTarget(ctx context.Context, procRoot string, pids []int) (CuInterposeTarget, bool) {
	if procRoot == "" {
		procRoot = quiesceProcRoot
	}
	return resolveQuiesceHookTarget(ctx, procRoot, pids)
}

func resolveQuiesceHookTarget(ctx context.Context, procRoot string, pids []int) (CuInterposeTarget, bool) {
	if target, ok := ctx.Value(quiesceHookTargetContextKey{}).(CuInterposeTarget); ok && target.HostPID > 0 && len(target.NamespacePIDs) > 0 {
		if target.ProcRoot == "" {
			target.ProcRoot = procRoot
		}
		if target.Binary == "" {
			target.Binary = cuInterposeCoordinatorBinaryPath
		}
		return target, true
	}
	return discoverQuiesceHookTarget(procRoot, pids)
}

func discoverQuiesceHookTarget(procRoot string, pids []int) (CuInterposeTarget, bool) {
	if len(pids) == 0 {
		return CuInterposeTarget{}, false
	}
	inspection, err := InspectCuInterposeLibraries(procRoot, pids, false)
	if err != nil || inspection == nil || len(inspection.coordinatorHostPIDs) == 0 {
		return CuInterposeTarget{}, false
	}
	nsPIDs := make([]int, 0, len(inspection.coordinatorHostPIDs))
	firstHostPID := 0
	for _, hostPID := range inspection.coordinatorHostPIDs {
		details, dErr := snapshotruntime.ReadProcessDetails(procRoot, hostPID)
		if dErr != nil || details.InnermostPID <= 0 {
			continue
		}
		sockPath := filepath.Join(procRoot, strconv.Itoa(hostPID), "root", cuInterposeSocketDir, fmt.Sprintf("cuinterpose-%d.sock", details.InnermostPID))
		if _, sErr := os.Stat(sockPath); sErr != nil {
			continue
		}
		if firstHostPID == 0 {
			firstHostPID = hostPID
		}
		nsPIDs = append(nsPIDs, details.InnermostPID)
	}
	if firstHostPID == 0 || len(nsPIDs) == 0 {
		return CuInterposeTarget{}, false
	}
	return CuInterposeTarget{
		ProcRoot:      procRoot,
		HostPID:       firstHostPID,
		NamespacePIDs: nsPIDs,
		Binary:        cuInterposeCoordinatorBinaryPath,
	}, true
}

// shouldExcludeQuiesceThread reports whether a task in /proc/<pid>/task/<tid>
// must remain running while application threads are PTRACE_INTERRUPT-stopped.
// CuInterpose control/worker threads (cuinterpose-*) and CUDA driver internal
// threads (cuda-* plus the driver restore thread returned by --get-restore-tid)
// must never be seized so cuda-checkpoint-helper --action unlock and
// cuinterpose-coordinator RPCs can execute without deadlocking.
func shouldExcludeQuiesceThread(comm string, tid int, restoreTIDs map[int]bool) bool {
	return shouldExcludeQuiesceThreadWithVerified(comm, tid, tid, restoreTIDs, nil, false)
}

func shouldExcludeQuiesceThreadWithVerified(
	comm string,
	tid int,
	innermostTID int,
	restoreTIDs map[int]bool,
	verifiedCuInterposeTIDs map[int]bool,
	hasVerifiedCuInterposeTIDs bool,
) bool {
	comm = strings.TrimSpace(comm)
	if comm == "cuinterpose-con" || strings.HasPrefix(comm, "cuinterpose-") {
		if hasVerifiedCuInterposeTIDs {
			return verifiedCuInterposeTIDs[innermostTID] || verifiedCuInterposeTIDs[tid]
		}
		return true
	}
	if comm == "cuda-EvtHandlr" {
		return true
	}
	if restoreTIDs[tid] {
		return true
	}
	return false
}

func parseSyscallSPAndPC(raw string) (sp uint64, pc uint64, ok bool) {
	fields := strings.Fields(strings.TrimSpace(raw))
	if len(fields) < 2 {
		return 0, 0, false
	}
	spRaw := strings.TrimPrefix(fields[len(fields)-2], "0x")
	pcRaw := strings.TrimPrefix(fields[len(fields)-1], "0x")
	spVal, err1 := strconv.ParseUint(spRaw, 16, 64)
	pcVal, err2 := strconv.ParseUint(pcRaw, 16, 64)
	if err1 != nil || err2 != nil {
		return 0, 0, false
	}
	return spVal, pcVal, true
}

// isVerifiedLibcudaEvtHandlerThread verifies that a task claiming
// comm == "cuda-EvtHandlr" belongs to a process that actually maps executable
// libcuda.so* AND that either the thread's current PC or a return address on
// [sp, sp+8192) lies within libcuda.so*'s executable VMA.
// Synthetic mock procRoot directories in unit tests (procRoot != "/proc" and
// procRoot != HostProcPath) that omit maps fall back cleanly.
func isVerifiedLibcudaEvtHandlerThread(procRoot string, pid, tid int) bool {
	if procRoot == "" {
		procRoot = quiesceProcRoot
	}
	cleanRoot := filepath.Clean(procRoot)
	isLiveProc := cleanRoot == "/proc" || cleanRoot == filepath.Clean(snapshotruntime.HostProcPath)

	mapsPath := filepath.Join(procRoot, strconv.Itoa(pid), "maps")
	rawMaps, err := os.ReadFile(mapsPath)
	if err != nil {
		return !isLiveProc && errors.Is(err, os.ErrNotExist)
	}

	var libcudaExec []addrRange
	var writable []addrRange
	for line := range strings.Lines(string(rawMaps)) {
		fields := strings.Fields(strings.TrimSpace(line))
		if len(fields) < 2 {
			continue
		}
		startHex, endHex, ok := strings.Cut(fields[0], "-")
		if !ok {
			continue
		}
		start, err1 := strconv.ParseUint(startHex, 16, 64)
		end, err2 := strconv.ParseUint(endHex, 16, 64)
		if err1 != nil || err2 != nil || end <= start {
			continue
		}
		perms := fields[1]
		if len(perms) >= 2 && perms[0] == 'r' && perms[1] == 'w' {
			writable = append(writable, addrRange{start: start, end: end})
		}
		if len(perms) >= 3 && perms[2] == 'x' && len(fields) >= 6 {
			pathname := strings.TrimSuffix(strings.Join(fields[5:], " "), " (deleted)")
			base := filepath.Base(pathname)
			if base == "libcuda.so" || strings.HasPrefix(base, "libcuda.so.") {
				libcudaExec = append(libcudaExec, addrRange{start: start, end: end})
			}
		}
	}
	if len(libcudaExec) == 0 {
		return false
	}
	libcudaExec = mergeAddrRanges(libcudaExec)
	writable = mergeAddrRanges(writable)

	syscallPath := filepath.Join(procRoot, strconv.Itoa(pid), "task", strconv.Itoa(tid), "syscall")
	rawSyscall, err := os.ReadFile(syscallPath)
	if err != nil {
		if !isLiveProc && errors.Is(err, os.ErrNotExist) {
			return true
		}
		return false
	}
	sp, pc, ok := parseSyscallSPAndPC(string(rawSyscall))
	if !ok {
		return false
	}
	if pc != 0 && containsAddr(libcudaExec, pc) {
		return true
	}
	if sp == 0 {
		return false
	}

	memPath := filepath.Join(procRoot, strconv.Itoa(pid), "mem")
	memFile, err := os.Open(memPath)
	if err != nil {
		if !isLiveProc && errors.Is(err, os.ErrNotExist) {
			return true
		}
		return false
	}
	defer memFile.Close()

	vma, ok := findContainingRange(writable, sp)
	if !ok || vma.end <= sp {
		return false
	}
	var scratch [criticalStackScanBytes]byte
	scanStart := sp & ^uint64(7)
	scanEnd := min(vma.end, scanStart+uint64(len(scratch)))
	if scanEnd <= scanStart+8 {
		return false
	}
	n, _ := memFile.ReadAt(scratch[:scanEnd-scanStart], int64(scanStart))
	for i := 0; i+8 <= n; i += 8 {
		word := binary.LittleEndian.Uint64(scratch[i : i+8])
		if containsAddr(libcudaExec, word) {
			return true
		}
	}
	return false
}

func readTaskInnermostTID(procRoot string, pid, tid int) int {
	statusPath := filepath.Join(procRoot, strconv.Itoa(pid), "task", strconv.Itoa(tid), "status")
	data, err := os.ReadFile(statusPath)
	if err != nil {
		return tid
	}
	for line := range strings.Lines(string(data)) {
		if !strings.HasPrefix(line, "NSpid:") {
			continue
		}
		fields := strings.Fields(strings.TrimPrefix(line, "NSpid:"))
		if len(fields) == 0 {
			return tid
		}
		if parsed, convErr := strconv.Atoi(fields[len(fields)-1]); convErr == nil && parsed > 0 {
			return parsed
		}
		return tid
	}
	return tid
}

func normalizeQuiescePIDs(pids []int) []int {
	seen := make(map[int]bool, len(pids))
	out := make([]int, 0, len(pids))
	for _, pid := range pids {
		if pid > 0 && !seen[pid] {
			seen[pid] = true
			out = append(out, pid)
		}
	}
	return out
}

func quiesceTimeout() time.Duration {
	return quiesceTimeoutForContext(nil)
}

func quiesceTimeoutForContext(ctx context.Context) time.Duration {
	if raw := strings.TrimSpace(os.Getenv(QuiesceTimeoutEnv)); raw != "" {
		if ms, err := strconv.Atoi(raw); err == nil && ms > 0 {
			return time.Duration(ms) * time.Millisecond
		}
	}
	if ctx != nil {
		if deadline, hasDeadline := ctx.Deadline(); hasDeadline {
			return scaleQuiesceTimeoutFromRemaining(time.Until(deadline))
		}
	}
	return defaultQuiesceTimeout
}

// scaleQuiesceTimeoutFromRemaining scales the quiesce timeout budget from the
// remaining capture or restore context deadline (20% of remaining budget,
// clamped to [5s, 30s] and never exceeding remaining). Fast captures still
// complete in <100ms on attempt 1 while contended multi-rank captures get room
// for multiple outer quiesce retries without starving downstream dump/upload.
func scaleQuiesceTimeoutFromRemaining(remaining time.Duration) time.Duration {
	if remaining <= 0 {
		return 0
	}
	scaled := remaining / quiesceCaptureBudgetDivisor
	if scaled < minBudgetScaledQuiesceTimeout {
		scaled = minBudgetScaledQuiesceTimeout
	}
	if scaled > maxBudgetScaledQuiesceTimeout {
		scaled = maxBudgetScaledQuiesceTimeout
	}
	if scaled > remaining {
		return remaining
	}
	return scaled
}

func collectRestoreTIDs(ctx context.Context, pids []int, jobFile, helperBinaryPath string) (map[int]bool, error) {
	restoreTIDs := make(map[int]bool, len(pids))
	if jobFile == "" && len(pids) > 1 {
		tids := make([]int, len(pids))
		errs := make([]error, len(pids))
		g, gctx := errgroup.WithContext(ctx)
		g.SetLimit(min(len(pids), 16))
		for i, pid := range pids {
			i, pid := i, pid
			g.Go(func() error {
				tid, err := getRestoreTID(gctx, pid, jobFile, helperBinaryPath)
				if err != nil {
					wrapped := fmt.Errorf("resolve CUDA restore thread for pid %d: %w", pid, err)
					errs[i] = wrapped
					return wrapped
				}
				tids[i] = tid
				return nil
			})
		}
		if err := g.Wait(); err != nil {
			for _, e := range errs {
				if e != nil {
					return nil, e
				}
			}
			return nil, err
		}
		for _, tid := range tids {
			restoreTIDs[tid] = true
		}
		return restoreTIDs, nil
	}
	for _, pid := range pids {
		tid, err := getRestoreTID(ctx, pid, jobFile, helperBinaryPath)
		if err != nil {
			return nil, fmt.Errorf("resolve CUDA restore thread for pid %d: %w", pid, err)
		}
		restoreTIDs[tid] = true
	}
	return restoreTIDs, nil
}

func procEntryExists(path string) bool {
	_, err := os.Stat(path)
	return err == nil
}

func listProcessTaskTIDs(procRoot string, pid int) ([]int, error) {
	entries, err := os.ReadDir(filepath.Join(procRoot, strconv.Itoa(pid), "task"))
	if err != nil {
		return nil, err
	}
	others := make([]int, 0, len(entries))
	hasMain := false
	for _, entry := range entries {
		tid, tErr := strconv.Atoi(entry.Name())
		if tErr != nil || tid <= 0 {
			continue
		}
		if tid == pid {
			hasMain = true
			continue
		}
		others = append(others, tid)
	}
	slices.SortFunc(others, cmp.Compare[int])
	if !hasMain {
		return others, nil
	}
	out := make([]int, 0, len(others)+1)
	out = append(out, pid)
	out = append(out, others...)
	return out, nil
}

func rawPtraceDetach(tid int, sig unix.Signal) error {
	if sig != 0 {
		_, _, errno := unix.Syscall6(unix.SYS_PTRACE, unix.PTRACE_DETACH, uintptr(tid), 0, uintptr(sig), 0, 0)
		if errno != 0 {
			return errno
		}
		return nil
	}
	return unix.PtraceDetach(tid)
}

func taskStillExists(procRoot string, pid, tid int) bool {
	if procRoot != "" && pid > 0 {
		return procEntryExists(filepath.Join(procRoot, strconv.Itoa(pid), "task", strconv.Itoa(tid)))
	}
	return procEntryExists(filepath.Join("/proc", strconv.Itoa(tid)))
}

// detachSeizedTID detaches a PTRACE_SEIZE'd thread on its owning OS thread and
// reports true once the kernel ptrace attachment is gone (either PTRACE_DETACH
// succeeded or the thread exited). If the thread is momentarily running, it
// re-interrupts and waits briefly before retrying PTRACE_DETACH.
func detachSeizedTID(procRoot string, pid, tid int, sig unix.Signal) bool {
	if quiesceForceDetachFailHook != nil && quiesceForceDetachFailHook(pid, tid) {
		return false
	}
	if err := rawPtraceDetach(tid, sig); err == nil {
		return true
	}
	if !taskStillExists(procRoot, pid, tid) {
		return true
	}
	for attempt := 0; attempt < 5; attempt++ {
		_ = unix.PtraceInterrupt(tid)
		deadline := time.Now().Add(20 * time.Millisecond)
		for time.Now().Before(deadline) {
			var ws unix.WaitStatus
			wpid, werr := unix.Wait4(tid, &ws, unix.WNOHANG|unix.WALL, nil)
			if werr != nil || wpid == tid {
				break
			}
			time.Sleep(500 * time.Microsecond)
		}
		if err := rawPtraceDetach(tid, sig); err == nil || !taskStillExists(procRoot, pid, tid) {
			return true
		}
	}
	return !taskStillExists(procRoot, pid, tid)
}

func readTaskTracerPID(procRoot string, pid, tid int) (int, bool) {
	if procRoot == "" {
		procRoot = "/proc"
	}
	var statusPath string
	if pid > 0 {
		statusPath = filepath.Join(procRoot, strconv.Itoa(pid), "task", strconv.Itoa(tid), "status")
	} else {
		statusPath = filepath.Join(procRoot, strconv.Itoa(tid), "status")
	}
	raw, err := os.ReadFile(statusPath)
	if err != nil {
		return 0, false
	}
	for _, line := range strings.Split(string(raw), "\n") {
		if rest, ok := strings.CutPrefix(line, "TracerPid:"); ok {
			tracerPID, pErr := strconv.Atoi(strings.TrimSpace(rest))
			if pErr != nil {
				return -1, true
			}
			return tracerPID, true
		}
	}
	return 0, true
}

func waitTracerDetached(_ context.Context, procRoot string, lingeringOwners map[int]int, maxWait time.Duration) {
	if len(lingeringOwners) == 0 || maxWait <= 0 {
		return
	}
	deadline := time.Now().Add(maxWait)
	for {
		allDetached := true
		for tid, ownerPID := range lingeringOwners {
			tracerPID, exists := readTaskTracerPID(procRoot, ownerPID, tid)
			if exists && tracerPID != 0 {
				allDetached = false
				break
			}
		}
		rem := time.Until(deadline)
		if allDetached || rem <= 0 {
			return
		}
		time.Sleep(min(5*time.Millisecond, rem))
	}
}

type ptraceStopOutcome int

const (
	ptraceStopped ptraceStopOutcome = iota
	ptraceThreadExited
)

type ptraceStopTimeoutError struct {
	PID       int
	TID       int
	TaskState string
	Wchan     string
}

func (e *ptraceStopTimeoutError) Error() string {
	return fmt.Sprintf("timed out waiting for pid %d tid %d to enter ptrace stop (state=%s, wchan=%s)", e.PID, e.TID, e.TaskState, e.Wchan)
}

func readTaskStopDiagnostics(procRoot string, pid, tid int) (state, wchan string) {
	state = "?"
	wchan = "?"
	taskDir := filepath.Join(procRoot, strconv.Itoa(pid), "task", strconv.Itoa(tid))
	if statRaw, err := os.ReadFile(filepath.Join(taskDir, "stat")); err == nil {
		raw := string(statRaw)
		if idx := strings.LastIndexByte(raw, ')'); idx > 0 {
			if rest := strings.TrimSpace(raw[idx+1:]); rest != "" {
				state = rest[:1]
			}
		}
	}
	if wchanRaw, err := os.ReadFile(filepath.Join(taskDir, "wchan")); err == nil {
		if trimmed := strings.TrimSpace(string(wchanRaw)); trimmed != "" {
			wchan = trimmed
		}
	}
	return state, wchan
}

func waitForPtraceStop(ctx context.Context, procRoot string, pid, tid int) (ptraceStopOutcome, unix.Signal, error) {
	pidDir := filepath.Join(procRoot, strconv.Itoa(pid))
	taskDir := filepath.Join(pidDir, "task", strconv.Itoa(tid))
	if quiesceForceStopTimeoutHook != nil && quiesceForceStopTimeoutHook(pid, tid) {
		taskState, wchan := readTaskStopDiagnostics(procRoot, pid, tid)
		return 0, 0, &ptraceStopTimeoutError{
			PID:       pid,
			TID:       tid,
			TaskState: taskState,
			Wchan:     wchan,
		}
	}
	deadline := time.Now().Add(quiesceStopWaitTimeout)
	for first := true; ; first = false {
		if !first {
			if err := ctx.Err(); err != nil {
				return 0, 0, err
			}
			if time.Now().After(deadline) {
				taskState, wchan := readTaskStopDiagnostics(procRoot, pid, tid)
				return 0, 0, &ptraceStopTimeoutError{
					PID:       pid,
					TID:       tid,
					TaskState: taskState,
					Wchan:     wchan,
				}
			}
			time.Sleep(500 * time.Microsecond)
		}
		var ws unix.WaitStatus
		wpid, werr := unix.Wait4(tid, &ws, unix.WNOHANG|unix.WALL, nil)
		if werr != nil {
			if errors.Is(werr, unix.ECHILD) || errors.Is(werr, unix.ESRCH) {
				if tid != pid && !procEntryExists(taskDir) && procEntryExists(pidDir) {
					return ptraceThreadExited, 0, nil
				}
			}
			return 0, 0, fmt.Errorf("wait4 pid %d tid %d: %w", pid, tid, werr)
		}
		if wpid != tid {
			continue
		}
		if ws.Exited() || ws.Signaled() {
			if tid != pid && procEntryExists(pidDir) {
				return ptraceThreadExited, 0, nil
			}
			return 0, 0, fmt.Errorf("process %d exited while quiescing", pid)
		}
		if ws.Stopped() {
			var pendingSig unix.Signal
			if (uint32(ws) >> 16) != unix.PTRACE_EVENT_STOP {
				if sig := ws.StopSignal(); sig != 0 && sig != unix.SIGTRAP {
					pendingSig = sig
				}
			}
			return ptraceStopped, pendingSig, nil
		}
	}
}

type addrRange struct {
	start uint64
	end   uint64
}

type processCriticalMaps struct {
	driverExec     []addrRange
	libcExec       []addrRange
	vdsoExec       []addrRange
	writableRanges []addrRange
}

func mergeAddrRanges(ranges []addrRange) []addrRange {
	if len(ranges) <= 1 {
		return ranges
	}
	slices.SortFunc(ranges, func(a, b addrRange) int {
		if c := cmp.Compare(a.start, b.start); c != 0 {
			return c
		}
		return cmp.Compare(a.end, b.end)
	})
	out := ranges[:1]
	for _, r := range ranges[1:] {
		last := &out[len(out)-1]
		if r.start <= last.end {
			if r.end > last.end {
				last.end = r.end
			}
			continue
		}
		out = append(out, r)
	}
	return out
}

func containsAddr(ranges []addrRange, addr uint64) bool {
	_, ok := findContainingRange(ranges, addr)
	return ok
}

func findContainingRange(ranges []addrRange, addr uint64) (addrRange, bool) {
	lo, hi := 0, len(ranges)
	for lo < hi {
		mid := int(uint(lo+hi) >> 1)
		r := ranges[mid]
		if addr < r.start {
			hi = mid
		} else if addr >= r.end {
			lo = mid + 1
		} else {
			return r, true
		}
	}
	return addrRange{}, false
}

func isDriverOrLoaderExecBase(base string) bool {
	if base == "libcuda.so" || strings.HasPrefix(base, "libcuda.so.") {
		return true
	}
	if strings.HasPrefix(base, "libnvidia-") {
		return true
	}
	if base == "libcudart.so" || strings.HasPrefix(base, "libcudart.so.") {
		return true
	}
	if base == "libcuinterpose.so" || strings.HasPrefix(base, "libcuinterpose") {
		return true
	}
	if strings.HasPrefix(base, "ld-linux") || strings.HasPrefix(base, "ld-musl") {
		return true
	}
	if strings.HasPrefix(base, "ld-") && strings.Contains(base, ".so") {
		return true
	}
	return false
}

func isLibcExecBase(base string) bool {
	if base == "libc.so" || strings.HasPrefix(base, "libc.so.") {
		return true
	}
	if strings.HasPrefix(base, "libc-") && strings.Contains(base, ".so") {
		return true
	}
	return false
}

func parseProcessCriticalMaps(procRoot string, pid int) processCriticalMaps {
	raw, err := os.ReadFile(filepath.Join(procRoot, strconv.Itoa(pid), "maps"))
	if err != nil {
		return processCriticalMaps{}
	}
	var maps processCriticalMaps
	for _, line := range strings.Split(string(raw), "\n") {
		line = strings.TrimSpace(line)
		if line == "" {
			continue
		}
		fields := strings.Fields(line)
		if len(fields) < 2 {
			continue
		}
		startHex, endHex, ok := strings.Cut(fields[0], "-")
		if !ok {
			continue
		}
		start, err1 := strconv.ParseUint(startHex, 16, 64)
		end, err2 := strconv.ParseUint(endHex, 16, 64)
		if err1 != nil || err2 != nil || end <= start {
			continue
		}
		perms := fields[1]
		if len(perms) >= 2 && perms[0] == 'r' && perms[1] == 'w' {
			maps.writableRanges = append(maps.writableRanges, addrRange{start: start, end: end})
		}
		if len(perms) < 3 || perms[2] != 'x' || len(fields) < 6 {
			continue
		}
		pathname := strings.Join(fields[5:], " ")
		pathname = strings.TrimSuffix(pathname, " (deleted)")
		if pathname == "[vdso]" {
			maps.vdsoExec = append(maps.vdsoExec, addrRange{start: start, end: end})
			continue
		}
		base := filepath.Base(pathname)
		if isDriverOrLoaderExecBase(base) {
			maps.driverExec = append(maps.driverExec, addrRange{start: start, end: end})
		} else if isLibcExecBase(base) {
			maps.libcExec = append(maps.libcExec, addrRange{start: start, end: end})
		}
	}
	maps.driverExec = mergeAddrRanges(maps.driverExec)
	maps.libcExec = mergeAddrRanges(maps.libcExec)
	maps.vdsoExec = mergeAddrRanges(maps.vdsoExec)
	maps.writableRanges = mergeAddrRanges(maps.writableRanges)
	return maps
}

// isActiveCriticalLibcSyscall reports whether /proc/<pid>/task/<tid>/syscall
// indicates a thread stopped inside libc/vdso is actively executing user-space
// instructions ("running", e.g. _int_malloc/_int_free) or inside a heap/driver/PI
// kernel call rather than parked in an idle blocking wait (pause, epoll_wait,
// poll, read, clock_nanosleep, or FUTEX_WAIT).
func isActiveCriticalLibcSyscall(syscallRaw string) bool {
	trimmed := strings.TrimSpace(syscallRaw)
	if trimmed == "" {
		return false
	}
	if trimmed == "running" {
		return true
	}
	fields := strings.Fields(trimmed)
	if len(fields) == 0 {
		return false
	}
	nr, err := strconv.ParseInt(fields[0], 10, 64)
	if err != nil {
		return false
	}
	if nr < 0 {
		return true
	}
	switch int(nr) {
	case unix.SYS_BRK,
		unix.SYS_MMAP,
		unix.SYS_MUNMAP,
		unix.SYS_MPROTECT,
		unix.SYS_MREMAP,
		unix.SYS_MADVISE,
		unix.SYS_SCHED_YIELD,
		unix.SYS_IOCTL:
		return true
	case unix.SYS_FUTEX:
		if len(fields) >= 3 {
			if op, opErr := strconv.ParseUint(fields[2], 0, 64); opErr == nil {
				cmd := op & 0x7f
				// FUTEX_WAIT (0), FUTEX_WAIT_BITSET (9), and FUTEX_WAIT_REQUEUE_PI (11)
				// are passive sleepers; non-wait ops (WAKE, LOCK_PI, UNLOCK_PI, REQUEUE)
				// complete immediately and may be mid-handoff.
				if cmd == 0 || cmd == 9 || cmd == 11 {
					return false
				}
				return true
			}
		}
		return false
	default:
		return false
	}
}

func hasDriverReturnAddrOnStack(memFile *os.File, sp uint64, maps processCriticalMaps, scratch []byte) bool {
	if memFile == nil || len(maps.driverExec) == 0 || sp == 0 {
		return false
	}
	vma, ok := findContainingRange(maps.writableRanges, sp)
	if !ok || vma.end <= sp {
		return false
	}
	scanStart := sp & ^uint64(7)
	scanEnd := min(vma.end, scanStart+uint64(len(scratch)))
	if scanEnd <= scanStart+8 {
		return false
	}
	n, _ := memFile.ReadAt(scratch[:scanEnd-scanStart], int64(scanStart))
	for i := 0; i+8 <= n; i += 8 {
		word := binary.LittleEndian.Uint64(scratch[i : i+8])
		if containsAddr(maps.driverExec, word) {
			return true
		}
	}
	return false
}

func criticalDrainPulseDuration(round int) time.Duration {
	switch {
	case round == 0:
		return 50 * time.Microsecond
	case round == 1:
		return 80 * time.Microsecond
	case round == 2:
		return 120 * time.Microsecond
	case round == 3:
		return 200 * time.Microsecond
	case round < 8:
		return 300 * time.Microsecond
	default:
		return 450 * time.Microsecond
	}
}

func removeTIDFromSlice(tids []int, target int) []int {
	return slices.DeleteFunc(tids, func(v int) bool { return v == target })
}

// drainPIDCriticalSections steps only those seized threads of pid whose instruction
// pointer (or active libc/vdso call frame) is inside CUDA driver/runtime/ld-linux
// code or an active glibc critical section while keeping all already-clean threads
// latched in TASK_TRACED.
func drainPIDCriticalSections(
	ctx context.Context,
	procRoot string,
	pid int,
	candidateTIDs []int,
	seizedOrder *[]int,
	seizedSet map[int]bool,
	pendingSignals map[int]unix.Signal,
) error {
	if len(candidateTIDs) == 0 {
		return nil
	}
	maps := parseProcessCriticalMaps(procRoot, pid)
	if len(maps.driverExec) == 0 && len(maps.libcExec) == 0 {
		return nil
	}

	pidDir := filepath.Join(procRoot, strconv.Itoa(pid))
	memFile, _ := os.Open(filepath.Join(pidDir, "mem"))
	if memFile != nil {
		defer memFile.Close()
	}

	var stackScratch [criticalStackScanBytes]byte
	toInspect := slices.Clone(candidateTIDs)

	for round := 0; round < maxCriticalDrainRounds && len(toInspect) > 0; round++ {
		if err := ctx.Err(); err != nil {
			return err
		}
		var flagged []int
		for _, tid := range toInspect {
			if !seizedSet[tid] {
				continue
			}
			pc, sp, regErr := readTraceePCAndSP(tid)
			if regErr != nil {
				continue
			}
			if containsAddr(maps.driverExec, pc) {
				flagged = append(flagged, tid)
				continue
			}
			inLibc := containsAddr(maps.libcExec, pc)
			inVdso := !inLibc && containsAddr(maps.vdsoExec, pc)
			if inLibc || inVdso {
				syscallPath := filepath.Join(pidDir, "task", strconv.Itoa(tid), "syscall")
				syscallBytes, _ := os.ReadFile(syscallPath)
				if isActiveCriticalLibcSyscall(string(syscallBytes)) {
					flagged = append(flagged, tid)
					continue
				}
				if round < maxAdvisoryStackDrainRounds && hasDriverReturnAddrOnStack(memFile, sp, maps, stackScratch[:]) {
					flagged = append(flagged, tid)
					continue
				}
			}
		}
		if len(flagged) == 0 {
			return nil
		}

		stepped := make([]int, 0, len(flagged))
		var stepErr error
		for _, tid := range flagged {
			taskDir := filepath.Join(pidDir, "task", strconv.Itoa(tid))
			if err := unix.PtraceCont(tid, 0); err != nil {
				if errors.Is(err, unix.ESRCH) && tid != pid && !procEntryExists(taskDir) && procEntryExists(pidDir) {
					delete(seizedSet, tid)
					delete(pendingSignals, tid)
					*seizedOrder = removeTIDFromSlice(*seizedOrder, tid)
					continue
				}
				stepErr = fmt.Errorf("ptrace cont pid %d tid %d during critical-section drain: %w", pid, tid, err)
				break
			}
			stepped = append(stepped, tid)
		}

		if len(stepped) > 0 && stepErr == nil {
			time.Sleep(criticalDrainPulseDuration(round))
		}

		stopCtx, cancelStop := context.WithTimeout(context.WithoutCancel(ctx), quiesceStopWaitTimeout)
		stillStepped := make([]int, 0, len(stepped))
		for _, tid := range stepped {
			taskDir := filepath.Join(pidDir, "task", strconv.Itoa(tid))
			if err := unix.PtraceInterrupt(tid); err != nil {
				if errors.Is(err, unix.ESRCH) && tid != pid && !procEntryExists(taskDir) && procEntryExists(pidDir) {
					delete(seizedSet, tid)
					delete(pendingSignals, tid)
					*seizedOrder = removeTIDFromSlice(*seizedOrder, tid)
					continue
				}
				if stepErr == nil {
					stepErr = fmt.Errorf("ptrace interrupt pid %d tid %d during critical-section drain: %w", pid, tid, err)
				}
				continue
			}
			stillStepped = append(stillStepped, tid)
		}

		nextInspect := make([]int, 0, len(stillStepped))
		for _, tid := range stillStepped {
			outcome, pendingSig, wErr := waitForPtraceStop(stopCtx, procRoot, pid, tid)
			if wErr != nil {
				if stepErr == nil {
					stepErr = wErr
				}
				continue
			}
			if outcome == ptraceThreadExited {
				delete(seizedSet, tid)
				delete(pendingSignals, tid)
				*seizedOrder = removeTIDFromSlice(*seizedOrder, tid)
				continue
			}
			if pendingSig != 0 {
				pendingSignals[tid] = pendingSig
			}
			nextInspect = append(nextInspect, tid)
		}
		cancelStop()

		if stepErr != nil {
			return stepErr
		}
		toInspect = nextInspect
	}
	return nil
}

// seizeProcessTreeThreads runs exclusively on ptraceWorker's OS-locked goroutine.
// It seizes and interrupts all non-excluded threads across pids, drains any
// threads caught inside CUDA driver/runtime/ld-linux/libcuinterpose or active
// glibc critical sections while keeping clean threads latched in TASK_TRACED, and
// re-scans /proc/<pid>/task/* to catch any newly cloned threads before returning.
func seizeProcessTreeThreads(
	ctx context.Context,
	procRoot string,
	pids []int,
	restoreTIDs map[int]bool,
	enableCriticalDrain bool,
) ([]int, map[int]int, map[int]unix.Signal, error) {
	seizedOrder := make([]int, 0, len(pids)*4)
	seizedSet := make(map[int]bool, len(pids)*4)
	tidOwnerPID := make(map[int]int, len(pids)*4)
	pendingSignals := make(map[int]unix.Signal)

	cleanup := func() ([]int, map[int]int, map[int]unix.Signal) {
		var lingeringOrder []int
		var lingeringOwners map[int]int
		var lingeringSigs map[int]unix.Signal
		for _, tid := range seizedOrder {
			ownerPID := tidOwnerPID[tid]
			sig := pendingSignals[tid]
			if !detachSeizedTID(procRoot, ownerPID, tid, sig) {
				if lingeringOwners == nil {
					lingeringOwners = make(map[int]int)
				}
				lingeringOrder = append(lingeringOrder, tid)
				lingeringOwners[tid] = ownerPID
				if sig != 0 {
					if lingeringSigs == nil {
						lingeringSigs = make(map[int]unix.Signal)
					}
					lingeringSigs[tid] = sig
				}
			}
		}
		return lingeringOrder, lingeringOwners, lingeringSigs
	}

	for pass := 0; pass < maxQuiesceRescanPasses; pass++ {
		if err := ctx.Err(); err != nil {
			lOrder, lOwners, lSigs := cleanup()
			return lOrder, lOwners, lSigs, err
		}
		newlySeized := 0
		verifiedByNSPID, hasVerifiedTIDs := verifiedCuInterposeWorkerTIDsFromContext(ctx)
		for _, pid := range pids {
			pidDir := filepath.Join(procRoot, strconv.Itoa(pid))
			var verifiedSet map[int]bool
			if hasVerifiedTIDs {
				pidInnermost := readTaskInnermostTID(procRoot, pid, pid)
				if s := verifiedByNSPID[pidInnermost]; len(s) > 0 {
					verifiedSet = s
				} else if s := verifiedByNSPID[pid]; len(s) > 0 {
					verifiedSet = s
				}
			}
			tids, err := listProcessTaskTIDs(procRoot, pid)
			if err != nil {
				lOrder, lOwners, lSigs := cleanup()
				return lOrder, lOwners, lSigs, fmt.Errorf("read tasks for pid %d: %w", pid, err)
			}
			var pidNewTIDs []int
			for _, tid := range tids {
				if seizedSet[tid] {
					continue
				}
				taskDir := filepath.Join(pidDir, "task", strconv.Itoa(tid))
				commBytes, err := os.ReadFile(filepath.Join(taskDir, "comm"))
				if err != nil {
					if errors.Is(err, os.ErrNotExist) && tid != pid && procEntryExists(pidDir) {
						continue
					}
					lOrder, lOwners, lSigs := cleanup()
					return lOrder, lOwners, lSigs, fmt.Errorf("read comm for pid %d tid %d: %w", pid, tid, err)
				}
				trimmedComm := strings.TrimSpace(string(commBytes))
				innermostTID := tid
				if hasVerifiedTIDs && (trimmedComm == "cuinterpose-con" || strings.HasPrefix(trimmedComm, "cuinterpose-")) {
					innermostTID = readTaskInnermostTID(procRoot, pid, tid)
				}
				if shouldExcludeQuiesceThreadWithVerified(string(commBytes), tid, innermostTID, restoreTIDs, verifiedSet, hasVerifiedTIDs) {
					if trimmedComm != "cuda-EvtHandlr" || restoreTIDs[tid] || isVerifiedLibcudaEvtHandlerThread(procRoot, pid, tid) {
						continue
					}
				}
				if err := unix.PtraceSeize(tid); err != nil {
					if errors.Is(err, unix.ESRCH) && tid != pid && !procEntryExists(taskDir) && procEntryExists(pidDir) {
						continue
					}
					lOrder, lOwners, lSigs := cleanup()
					return lOrder, lOwners, lSigs, fmt.Errorf("ptrace seize pid %d tid %d: %w", pid, tid, err)
				}
				seizedOrder = append(seizedOrder, tid)
				seizedSet[tid] = true
				tidOwnerPID[tid] = pid

				if err := unix.PtraceInterrupt(tid); err != nil {
					if errors.Is(err, unix.ESRCH) && tid != pid && !procEntryExists(taskDir) && procEntryExists(pidDir) {
						delete(seizedSet, tid)
						delete(tidOwnerPID, tid)
						seizedOrder = seizedOrder[:len(seizedOrder)-1]
						continue
					}
					lOrder, lOwners, lSigs := cleanup()
					return lOrder, lOwners, lSigs, fmt.Errorf("ptrace interrupt pid %d tid %d: %w", pid, tid, err)
				}

				outcome, pendingSig, err := waitForPtraceStop(ctx, procRoot, pid, tid)
				if err != nil {
					lOrder, lOwners, lSigs := cleanup()
					return lOrder, lOwners, lSigs, err
				}
				if outcome == ptraceThreadExited {
					delete(seizedSet, tid)
					delete(tidOwnerPID, tid)
					seizedOrder = seizedOrder[:len(seizedOrder)-1]
					continue
				}
				if pendingSig != 0 {
					pendingSignals[tid] = pendingSig
				}
				pidNewTIDs = append(pidNewTIDs, tid)
				newlySeized++
			}
			if enableCriticalDrain && len(pidNewTIDs) > 0 {
				if err := drainPIDCriticalSections(ctx, procRoot, pid, pidNewTIDs, &seizedOrder, seizedSet, pendingSignals); err != nil {
					lOrder, lOwners, lSigs := cleanup()
					return lOrder, lOwners, lSigs, err
				}
			}
		}
		if quiesceAfterScanPassHook != nil {
			quiesceAfterScanPassHook(pass)
		}
		if pass >= 1 && newlySeized == 0 {
			return seizedOrder, tidOwnerPID, pendingSignals, nil
		}
	}

	lOrder, lOwners, lSigs := cleanup()
	return lOrder, lOwners, lSigs, fmt.Errorf("process tree %v kept spawning new threads across %d quiesce passes", pids, maxQuiesceRescanPasses)
}

type ptraceSeizeRequest struct {
	ctx                 context.Context
	procRoot            string
	pids                []int
	restoreTIDs         map[int]bool
	enableCriticalDrain bool
	resp                chan error
}

type ptraceDetachSubsetRequest struct {
	tids map[int]bool
	resp chan []int
}

type ptraceWorker struct {
	seizeCh           chan ptraceSeizeRequest
	detachCh          chan chan struct{}
	detachSubsetCh    chan ptraceDetachSubsetRequest
	releaseCh         chan struct{}
	doneCh            chan struct{}
	releaseOnce       sync.Once
	mu                sync.RWMutex
	seizedTIDs        []int
	tainted           bool
	lingeringProcRoot string
	lingeringOwners   map[int]int
}

func newPtraceWorker() *ptraceWorker {
	w := &ptraceWorker{
		seizeCh:        make(chan ptraceSeizeRequest),
		detachCh:       make(chan chan struct{}),
		detachSubsetCh: make(chan ptraceDetachSubsetRequest),
		releaseCh:      make(chan struct{}),
		doneCh:         make(chan struct{}),
	}
	go w.loop()
	return w
}

func (w *ptraceWorker) setSeizedSnapshot(tids []int) {
	w.mu.Lock()
	w.seizedTIDs = slices.Clone(tids)
	w.mu.Unlock()
}

func (w *ptraceWorker) getSeizedSnapshot() []int {
	w.mu.RLock()
	defer w.mu.RUnlock()
	return slices.Clone(w.seizedTIDs)
}

func (w *ptraceWorker) recordLingering(procRoot string, owners map[int]int) {
	if len(owners) == 0 {
		return
	}
	w.mu.Lock()
	w.tainted = true
	if procRoot != "" {
		w.lingeringProcRoot = procRoot
	}
	if w.lingeringOwners == nil {
		w.lingeringOwners = make(map[int]int, len(owners))
	}
	for tid, pid := range owners {
		if _, exists := w.lingeringOwners[tid]; !exists || pid > 0 {
			w.lingeringOwners[tid] = pid
		}
	}
	w.mu.Unlock()
}

func (w *ptraceWorker) clearDetachedLingering(tid int) {
	w.mu.Lock()
	if w.lingeringOwners != nil {
		delete(w.lingeringOwners, tid)
	}
	w.mu.Unlock()
}

func (w *ptraceWorker) isTainted() bool {
	w.mu.RLock()
	defer w.mu.RUnlock()
	return w.tainted
}

func (w *ptraceWorker) lingeringState() (string, map[int]int) {
	w.mu.RLock()
	defer w.mu.RUnlock()
	if len(w.lingeringOwners) == 0 {
		return w.lingeringProcRoot, nil
	}
	cloned := make(map[int]int, len(w.lingeringOwners))
	for tid, pid := range w.lingeringOwners {
		cloned[tid] = pid
	}
	return w.lingeringProcRoot, cloned
}

func (w *ptraceWorker) loop() {
	runtime.LockOSThread()
	stillAttachedOnExit := false
	defer func() {
		// Only return this OS thread to Go's M pool when the worker was never
		// tainted and every kernel ptrace attachment on this thread detached.
		// Exiting a locked goroutine without UnlockOSThread causes Go to terminate
		// the OS thread, triggering kernel exit_ptrace() cleanup for lingering TIDs.
		if !stillAttachedOnExit && !w.isTainted() {
			runtime.UnlockOSThread()
		}
	}()
	defer close(w.doneCh)

	var activeProcRoot string
	var seizedOrder []int
	tidOwnerPID := make(map[int]int)
	pendingSignals := make(map[int]unix.Signal)
	detachCurrent := func() bool {
		var lingering []int
		var lingeringMap map[int]int
		for _, tid := range seizedOrder {
			ownerPID := tidOwnerPID[tid]
			if !detachSeizedTID(activeProcRoot, ownerPID, tid, pendingSignals[tid]) {
				lingering = append(lingering, tid)
				if lingeringMap == nil {
					lingeringMap = make(map[int]int)
				}
				lingeringMap[tid] = ownerPID
			} else {
				delete(tidOwnerPID, tid)
				delete(pendingSignals, tid)
				w.clearDetachedLingering(tid)
			}
		}
		seizedOrder = lingering
		w.setSeizedSnapshot(lingering)
		if len(lingeringMap) > 0 {
			w.recordLingering(activeProcRoot, lingeringMap)
		}
		return len(lingering) == 0
	}
	defer func() {
		if !detachCurrent() {
			retryBudget := 250 * time.Millisecond
			if w.isTainted() {
				retryBudget = 30 * time.Millisecond
			}
			deadline := time.Now().Add(retryBudget)
			for time.Now().Before(deadline) {
				time.Sleep(5 * time.Millisecond)
				if detachCurrent() {
					if w.isTainted() {
						stillAttachedOnExit = true
					}
					return
				}
			}
			stillAttachedOnExit = true
		} else if w.isTainted() {
			stillAttachedOnExit = true
		}
	}()

	for {
		select {
		case <-w.releaseCh:
			return
		case ack := <-w.detachCh:
			detachCurrent()
			close(ack)
		case req := <-w.detachSubsetCh:
			var detached []int
			if len(req.tids) > 0 && len(seizedOrder) > 0 {
				remaining := make([]int, 0, len(seizedOrder))
				var failedSubset map[int]int
				for _, tid := range seizedOrder {
					if req.tids[tid] {
						ownerPID := tidOwnerPID[tid]
						if detachSeizedTID(activeProcRoot, ownerPID, tid, pendingSignals[tid]) {
							delete(tidOwnerPID, tid)
							delete(pendingSignals, tid)
							w.clearDetachedLingering(tid)
							detached = append(detached, tid)
						} else {
							remaining = append(remaining, tid)
							if failedSubset == nil {
								failedSubset = make(map[int]int)
							}
							failedSubset[tid] = ownerPID
						}
					} else {
						remaining = append(remaining, tid)
					}
				}
				seizedOrder = remaining
				w.setSeizedSnapshot(remaining)
				if len(failedSubset) > 0 {
					w.recordLingering(activeProcRoot, failedSubset)
				}
			}
			req.resp <- detached
		case req := <-w.seizeCh:
			if len(seizedOrder) > 0 {
				detachCurrent()
			}
			if req.procRoot != "" {
				activeProcRoot = req.procRoot
			}
			tids, owners, sigs, err := seizeProcessTreeThreads(req.ctx, req.procRoot, req.pids, req.restoreTIDs, req.enableCriticalDrain)
			if err != nil {
				if len(tids) > 0 {
					for _, tid := range tids {
						if !slices.Contains(seizedOrder, tid) {
							seizedOrder = append(seizedOrder, tid)
						}
						if ownerPID, ok := owners[tid]; ok {
							tidOwnerPID[tid] = ownerPID
						}
						if sig, ok := sigs[tid]; ok && sig != 0 {
							pendingSignals[tid] = sig
						}
					}
					w.setSeizedSnapshot(seizedOrder)
					w.recordLingering(req.procRoot, owners)
				}
				req.resp <- err
				continue
			}
			for _, tid := range tids {
				if !slices.Contains(seizedOrder, tid) {
					seizedOrder = append(seizedOrder, tid)
				}
				if ownerPID, ok := owners[tid]; ok {
					tidOwnerPID[tid] = ownerPID
				}
				if sig, ok := sigs[tid]; ok && sig != 0 {
					pendingSignals[tid] = sig
				}
			}
			w.setSeizedSnapshot(seizedOrder)
			req.resp <- nil
		}
	}
}

func (w *ptraceWorker) seize(ctx context.Context, procRoot string, pids []int, restoreTIDs map[int]bool, enableCriticalDrain bool) ([]int, error) {
	resp := make(chan error, 1)
	select {
	case <-w.doneCh:
		return nil, errors.New("ptrace worker already released")
	case w.seizeCh <- ptraceSeizeRequest{
		ctx:                 ctx,
		procRoot:            procRoot,
		pids:                pids,
		restoreTIDs:         restoreTIDs,
		enableCriticalDrain: enableCriticalDrain,
		resp:                resp,
	}:
	}
	if err := <-resp; err != nil {
		return nil, err
	}
	return w.getSeizedSnapshot(), nil
}

func (w *ptraceWorker) detachTIDs(tids map[int]bool) ([]int, []int) {
	if len(tids) == 0 {
		return nil, w.getSeizedSnapshot()
	}
	resp := make(chan []int, 1)
	select {
	case <-w.doneCh:
		return nil, nil
	case w.detachSubsetCh <- ptraceDetachSubsetRequest{tids: tids, resp: resp}:
		detached := <-resp
		return detached, w.getSeizedSnapshot()
	}
}

func (w *ptraceWorker) detachAll() {
	ack := make(chan struct{})
	select {
	case <-w.doneCh:
		return
	case w.detachCh <- ack:
		<-ack
	}
}

func (w *ptraceWorker) release() {
	w.releaseOnce.Do(func() {
		close(w.releaseCh)
		<-w.doneCh
	})
}

type ptraceWorkerPool struct {
	pids    []int
	workers []*ptraceWorker
}

func newPtraceWorkerPool(pids []int) *ptraceWorkerPool {
	if quiesceAfterScanPassHook != nil || len(pids) <= 1 {
		return &ptraceWorkerPool{
			pids:    slices.Clone(pids),
			workers: []*ptraceWorker{newPtraceWorker()},
		}
	}
	workers := make([]*ptraceWorker, len(pids))
	for i := range pids {
		workers[i] = newPtraceWorker()
	}
	return &ptraceWorkerPool{
		pids:    slices.Clone(pids),
		workers: workers,
	}
}

func (p *ptraceWorkerPool) currentSeizedTIDs() []int {
	var all []int
	for _, w := range p.workers {
		all = append(all, w.getSeizedSnapshot()...)
	}
	return all
}

func (p *ptraceWorkerPool) retireWorkerAt(ctx context.Context, fallbackProcRoot string, idx int) {
	if idx < 0 || idx >= len(p.workers) {
		return
	}
	w := p.workers[idx]
	if w == nil || !w.isTainted() {
		return
	}
	lingeringRoot, lingeringOwners := w.lingeringState()
	if lingeringRoot == "" {
		lingeringRoot = fallbackProcRoot
	}
	w.release()
	waitTracerDetached(ctx, lingeringRoot, lingeringOwners, taintedTracerDetachWaitTimeout)
	p.workers[idx] = newPtraceWorker()
}

func (p *ptraceWorkerPool) replaceAllTainted(ctx context.Context, procRoot string) {
	if len(p.workers) == 1 {
		p.retireWorkerAt(ctx, procRoot, 0)
		return
	}
	var wg sync.WaitGroup
	for i := range p.workers {
		if !p.workers[i].isTainted() {
			continue
		}
		i := i
		wg.Add(1)
		go func() {
			defer wg.Done()
			p.retireWorkerAt(ctx, procRoot, i)
		}()
	}
	wg.Wait()
}

func (p *ptraceWorkerPool) replaceTaintedIndices(ctx context.Context, procRoot string, indices []int) {
	if len(p.workers) == 1 {
		p.retireWorkerAt(ctx, procRoot, 0)
		return
	}
	var wg sync.WaitGroup
	for _, idx := range indices {
		if idx < 0 || idx >= len(p.workers) || !p.workers[idx].isTainted() {
			continue
		}
		idx := idx
		wg.Add(1)
		go func() {
			defer wg.Done()
			p.retireWorkerAt(ctx, procRoot, idx)
		}()
	}
	wg.Wait()
}

func (p *ptraceWorkerPool) seizeAll(ctx context.Context, procRoot string, restoreTIDs map[int]bool, enableCriticalDrain bool) ([]int, error) {
	p.replaceAllTainted(ctx, procRoot)
	if len(p.workers) == 1 {
		return p.workers[0].seize(ctx, procRoot, p.pids, restoreTIDs, enableCriticalDrain)
	}
	errs := make([]error, len(p.workers))
	var wg sync.WaitGroup
	for i, w := range p.workers {
		i, w, pid := i, w, p.pids[i]
		wg.Add(1)
		go func() {
			defer wg.Done()
			_, errs[i] = w.seize(ctx, procRoot, []int{pid}, restoreTIDs, enableCriticalDrain)
		}()
	}
	wg.Wait()
	for _, err := range errs {
		if err != nil {
			p.detachAll()
			return nil, err
		}
	}
	return p.currentSeizedTIDs(), nil
}

func (p *ptraceWorkerPool) seizeSubset(ctx context.Context, procRoot string, indices []int, restoreTIDs map[int]bool, enableCriticalDrain bool) ([]int, error) {
	p.replaceTaintedIndices(ctx, procRoot, indices)
	if len(p.workers) == 1 {
		return p.workers[0].seize(ctx, procRoot, p.pids, restoreTIDs, enableCriticalDrain)
	}
	errs := make([]error, len(indices))
	var wg sync.WaitGroup
	for pos, idx := range indices {
		pos, idx := pos, idx
		wg.Add(1)
		go func() {
			defer wg.Done()
			_, errs[pos] = p.workers[idx].seize(ctx, procRoot, []int{p.pids[idx]}, restoreTIDs, enableCriticalDrain)
		}()
	}
	wg.Wait()
	for _, err := range errs {
		if err != nil {
			p.detachAll()
			return nil, err
		}
	}
	return p.currentSeizedTIDs(), nil
}

func (p *ptraceWorkerPool) detachIndices(indices []int) {
	if len(p.workers) == 1 {
		p.workers[0].detachAll()
		return
	}
	var wg sync.WaitGroup
	for _, idx := range indices {
		w := p.workers[idx]
		wg.Add(1)
		go func() {
			defer wg.Done()
			w.detachAll()
		}()
	}
	wg.Wait()
}

func (p *ptraceWorkerPool) detachTIDs(tids map[int]bool) ([]int, []int) {
	var allDetached []int
	var allRemaining []int
	for _, w := range p.workers {
		d, rem := w.detachTIDs(tids)
		allDetached = append(allDetached, d...)
		allRemaining = append(allRemaining, rem...)
	}
	return allDetached, allRemaining
}

func (p *ptraceWorkerPool) detachAll() {
	if len(p.workers) == 1 {
		p.workers[0].detachAll()
		return
	}
	var wg sync.WaitGroup
	for _, w := range p.workers {
		w := w
		wg.Add(1)
		go func() {
			defer wg.Done()
			w.detachAll()
		}()
	}
	wg.Wait()
}

func releaseAndWaitIfTainted(w *ptraceWorker) {
	if w == nil {
		return
	}
	wasTainted := w.isTainted()
	var lingeringRoot string
	var lingeringOwners map[int]int
	if wasTainted {
		lingeringRoot, lingeringOwners = w.lingeringState()
	}
	w.release()
	if wasTainted || w.isTainted() {
		if len(lingeringOwners) == 0 {
			lingeringRoot, lingeringOwners = w.lingeringState()
		}
		waitTracerDetached(context.Background(), lingeringRoot, lingeringOwners, taintedTracerDetachWaitTimeout)
	}
}

func (p *ptraceWorkerPool) release() {
	if len(p.workers) == 1 {
		releaseAndWaitIfTainted(p.workers[0])
		return
	}
	var wg sync.WaitGroup
	for _, w := range p.workers {
		w := w
		wg.Add(1)
		go func() {
			defer wg.Done()
			releaseAndWaitIfTainted(w)
		}()
	}
	wg.Wait()
}

func effectiveQuiesceAmbiguousStateProbeTimeout() time.Duration {
	if quiesceAmbiguousStateProbeTimeout <= 0 {
		return quiesceDefaultAmbiguousStateProbeLimit
	}
	return quiesceAmbiguousStateProbeTimeout
}

func unlockOneQuiescePID(ctx context.Context, pid int, jobFile, helperBinaryPath string, log logr.Logger) error {
	err := unlockWithJobFile(ctx, pid, jobFile, helperBinaryPath, log)
	if err == nil {
		return nil
	}
	confirmTimeout := quiesceCleanupTimeout
	if dl, ok := ctx.Deadline(); ok {
		rem := time.Until(dl)
		if rem > 0 {
			confirmTimeout = min(rem, quiesceCleanupTimeout)
		} else {
			confirmTimeout = min(quiesceCleanupTimeout, effectiveQuiesceAmbiguousStateProbeTimeout())
		}
	}
	stateCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), confirmTimeout)
	defer cancel()
	if state, sErr := getStateWithJobFile(stateCtx, pid, jobFile, helperBinaryPath); sErr == nil && state == "running" {
		log.Info("cuda-checkpoint-helper unlock returned error during quiesce but process is already running", "pid", pid)
		return nil
	}
	return err
}

type partialQuiesceUnlockError struct {
	pids  []int
	cause error
}

func (e *partialQuiesceUnlockError) Error() string {
	return e.cause.Error()
}

func (e *partialQuiesceUnlockError) Unwrap() error {
	return e.cause
}

type quiescePIDUnlockOutcome struct {
	pid                int
	stuck              bool
	uncertainAmbiguous bool
	verifiedUnlocked   bool
	err                error
}

func unlockSingleQuiescePID(pid int, isLocked, isAmbiguous bool, jobFile, helperBinaryPath string, log logr.Logger) quiescePIDUnlockOutcome {
	if pid <= 0 {
		return quiescePIDUnlockOutcome{}
	}
	shouldUnlock := isLocked
	if !shouldUnlock && isAmbiguous {
		probeTimeout := effectiveQuiesceAmbiguousStateProbeTimeout()
		probeCtx, cancelProbe := context.WithTimeout(context.Background(), probeTimeout)
		state, sErr := getStateWithJobFile(probeCtx, pid, jobFile, helperBinaryPath)
		cancelProbe()
		if sErr != nil {
			log.Info("Bounded ambiguous CUDA state probe failed or timed out during quiesce cleanup",
				"pid", pid,
				"probe_timeout_ms", probeTimeout.Milliseconds(),
				"err", sErr.Error(),
			)
			return quiescePIDUnlockOutcome{
				pid:                pid,
				uncertainAmbiguous: true,
			}
		}
		if state == "locked" {
			shouldUnlock = true
		} else if state == "running" {
			return quiescePIDUnlockOutcome{
				pid:              pid,
				verifiedUnlocked: true,
			}
		} else {
			log.Info("Bounded ambiguous CUDA state probe returned non-running state during quiesce cleanup",
				"pid", pid,
				"state", state,
			)
			return quiescePIDUnlockOutcome{
				pid:                pid,
				uncertainAmbiguous: true,
			}
		}
	}
	if !shouldUnlock {
		return quiescePIDUnlockOutcome{}
	}
	cleanupCtx, cancel := context.WithTimeout(context.Background(), quiesceCleanupTimeout)
	err := unlockOneQuiescePID(cleanupCtx, pid, jobFile, helperBinaryPath, log)
	cancel()
	if err == nil {
		return quiescePIDUnlockOutcome{
			pid:              pid,
			verifiedUnlocked: true,
		}
	}
	retryCtx, cancelRetry := context.WithTimeout(context.Background(), quiesceCleanupTimeout)
	retryErr := unlockOneQuiescePID(retryCtx, pid, jobFile, helperBinaryPath, log)
	cancelRetry()
	if retryErr != nil {
		return quiescePIDUnlockOutcome{
			pid:   pid,
			stuck: true,
			err:   fmt.Errorf("unlock pid %d: %w", pid, retryErr),
		}
	}
	return quiescePIDUnlockOutcome{
		pid:              pid,
		verifiedUnlocked: true,
	}
}

func unlockLockedQuiescePIDsDetailed(pids []int, locked, ambiguous []bool, jobFile, helperBinaryPath string, log logr.Logger) (uncertainPIDs, verifiedUnlockedPIDs []int, err error) {
	if len(pids) == 0 {
		return nil, nil, nil
	}
	outcomes := make([]quiescePIDUnlockOutcome, len(pids))
	isLockedAt := func(i int) bool { return i < len(locked) && locked[i] }
	isAmbiguousAt := func(i int) bool { return i < len(ambiguous) && ambiguous[i] }

	if jobFile == "" && len(pids) > 1 {
		sem := make(chan struct{}, min(len(pids), quiesceUnlockMaxConcurrency))
		var wg sync.WaitGroup
		for i, pid := range pids {
			lk := isLockedAt(i)
			amb := isAmbiguousAt(i)
			if !lk && !amb {
				continue
			}
			i, pid := i, pid
			wg.Add(1)
			go func() {
				defer wg.Done()
				sem <- struct{}{}
				defer func() { <-sem }()
				outcomes[i] = unlockSingleQuiescePID(pid, lk, amb, jobFile, helperBinaryPath, log)
			}()
		}
		wg.Wait()
	} else {
		for i, pid := range pids {
			lk := isLockedAt(i)
			amb := isAmbiguousAt(i)
			if !lk && !amb {
				continue
			}
			outcomes[i] = unlockSingleQuiescePID(pid, lk, amb, jobFile, helperBinaryPath, log)
		}
	}

	var errs error
	var stuckPIDs []int
	for _, out := range outcomes {
		if out.uncertainAmbiguous && out.pid > 0 {
			uncertainPIDs = append(uncertainPIDs, out.pid)
		}
		if out.verifiedUnlocked && out.pid > 0 {
			verifiedUnlockedPIDs = append(verifiedUnlockedPIDs, out.pid)
		}
		if out.stuck {
			stuckPIDs = append(stuckPIDs, out.pid)
		}
		if out.err != nil {
			errs = errors.Join(errs, out.err)
		}
	}
	if errs != nil {
		return uncertainPIDs, verifiedUnlockedPIDs, &partialQuiesceUnlockError{pids: stuckPIDs, cause: errs}
	}
	return uncertainPIDs, verifiedUnlockedPIDs, nil
}

func unlockLockedQuiescePIDs(pids []int, locked, ambiguous []bool, jobFile, helperBinaryPath string, log logr.Logger) error {
	_, _, err := unlockLockedQuiescePIDsDetailed(pids, locked, ambiguous, jobFile, helperBinaryPath, log)
	return err
}

func lockAllForQuiesceDetailed(parentCtx context.Context, attemptTimeoutMs int, pids []int, jobFile string, log logr.Logger) ([]bool, []bool, int, error) {
	locked, ambiguous, _, _, lockedCount, err := lockAllForQuiesceWithUncertain(parentCtx, attemptTimeoutMs, pids, jobFile, log)
	return locked, ambiguous, lockedCount, err
}

func lockAllForQuiesceWithUncertain(parentCtx context.Context, attemptTimeoutMs int, pids []int, jobFile string, log logr.Logger) ([]bool, []bool, []int, []int, int, error) {
	cmdBudget := time.Duration(attemptTimeoutMs)*time.Millisecond + 2*time.Second
	attemptCtx, cancel := context.WithTimeout(withLockTimeoutMs(parentCtx, attemptTimeoutMs), cmdBudget)
	defer cancel()

	locked := make([]bool, len(pids))
	ambiguous := make([]bool, len(pids))

	if jobFile == "" && len(pids) > 1 {
		var wg sync.WaitGroup
		errs := make([]error, len(pids))
		for i, pid := range pids {
			i, pid := i, pid
			wg.Add(1)
			go func() {
				defer wg.Done()
				_, err := lockWithJobFileTimed(attemptCtx, pid, jobFile, log)
				if err == nil {
					locked[i] = true
					return
				}
				if attemptCtx.Err() != nil {
					ambiguous[i] = true
				}
				errs[i] = err
			}()
		}
		wg.Wait()
		lockedCount := 0
		var firstErr error
		for i := range pids {
			if locked[i] {
				lockedCount++
			} else if firstErr == nil && errs[i] != nil {
				firstErr = errs[i]
			}
		}
		if firstErr != nil {
			uncertainPIDs, verifiedPIDs, unlockErr := unlockLockedQuiescePIDsDetailed(pids, locked, ambiguous, jobFile, cudaCheckpointHelperBinary, log)
			if unlockErr != nil {
				return locked, ambiguous, uncertainPIDs, verifiedPIDs, 0, errors.Join(firstErr, unlockErr)
			}
			return locked, ambiguous, uncertainPIDs, verifiedPIDs, lockedCount, firstErr
		}
		return locked, ambiguous, nil, nil, lockedCount, nil
	}

	lockedCount := 0
	for i, pid := range pids {
		_, err := lockWithJobFileTimed(attemptCtx, pid, jobFile, log)
		if err != nil {
			if attemptCtx.Err() != nil {
				ambiguous[i] = true
			}
			uncertainPIDs, verifiedPIDs, unlockErr := unlockLockedQuiescePIDsDetailed(pids, locked, ambiguous, jobFile, cudaCheckpointHelperBinary, log)
			if unlockErr != nil {
				return locked, ambiguous, uncertainPIDs, verifiedPIDs, 0, errors.Join(err, unlockErr)
			}
			return locked, ambiguous, uncertainPIDs, verifiedPIDs, lockedCount, err
		}
		locked[i] = true
		lockedCount++
	}
	return locked, ambiguous, nil, nil, lockedCount, nil
}

func lockAllForQuiesce(parentCtx context.Context, attemptTimeoutMs int, pids []int, jobFile string, log logr.Logger) error {
	_, _, _, err := lockAllForQuiesceDetailed(parentCtx, attemptTimeoutMs, pids, jobFile, log)
	return err
}

func unlockAllForQuiesce(ctx context.Context, pids []int, jobFile, helperBinaryPath string, log logr.Logger) error {
	allLocked := make([]bool, len(pids))
	for i := range allLocked {
		allLocked[i] = true
	}

	unlockCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), quiesceCleanupTimeout)
	defer cancel()

	if jobFile == "" && len(pids) > 1 {
		var wg sync.WaitGroup
		errs := make([]error, len(pids))
		for i, pid := range pids {
			i, pid := i, pid
			wg.Add(1)
			go func() {
				defer wg.Done()
				errs[i] = unlockOneQuiescePID(unlockCtx, pid, jobFile, helperBinaryPath, log)
			}()
		}
		wg.Wait()
		var joined error
		for _, err := range errs {
			if err != nil {
				joined = errors.Join(joined, err)
			}
		}
		return joined
	}

	return unlockLockedQuiescePIDs(pids, allLocked, make([]bool, len(pids)), jobFile, helperBinaryPath, log)
}

func quiesceAttemptLockTimeoutMs(attempts int) int {
	switch attempts {
	case 1:
		return quiesceFirstAttemptLockTimeoutMs
	case 2:
		return quiesceSecondAttemptLockTimeoutMs
	case 3:
		return quiesceThirdAttemptLockTimeoutMs
	default:
		return defaultQuiesceAttemptLockTimeoutMs
	}
}

func clampAttemptLockTimeoutMs(attempts, remUntilDeadlineMs int, hasDeadline bool) (attemptMs int, ok bool) {
	attemptMs = quiesceAttemptLockTimeoutMs(attempts)
	if !hasDeadline {
		return attemptMs, true
	}
	if remUntilDeadlineMs <= 0 && attempts > 1 {
		return 0, false
	}
	budgetMs := remUntilDeadlineMs - quiesceDeadlineSafetyReserveMs
	if attempts > 1 && budgetMs < minExplicitLockTimeoutMs {
		return 0, false
	}
	if budgetMs < attemptMs {
		attemptMs = max(minExplicitLockTimeoutMs, min(budgetMs, maxLockTimeoutMs))
	}
	return attemptMs, true
}

func clampSplitRoundLockTimeoutMs(attemptMs, splitRound, remUntilDeadlineMs int, hasDeadline bool) (roundLockMs int, ok bool) {
	roundLockMs = attemptMs
	if splitRound > 0 {
		roundLockMs = min(roundLockMs, splitCollectiveSubRoundLockCapMs)
	}
	if !hasDeadline {
		return roundLockMs, true
	}
	budgetMs := remUntilDeadlineMs - quiesceDeadlineSafetyReserveMs
	if splitRound > 0 && budgetMs < minExplicitLockTimeoutMs {
		return 0, false
	}
	if budgetMs < roundLockMs {
		roundLockMs = max(minExplicitLockTimeoutMs, min(budgetMs, maxLockTimeoutMs))
	}
	return roundLockMs, true
}

func parseQuiesceMillisEnv(envName string, defaultDur time.Duration, minMs, maxMs int) time.Duration {
	raw := strings.TrimSpace(os.Getenv(envName))
	if raw == "" {
		return defaultDur
	}
	parsed, err := strconv.Atoi(raw)
	if err != nil || parsed < minMs {
		return defaultDur
	}
	if parsed > maxMs {
		parsed = maxMs
	}
	return time.Duration(parsed) * time.Millisecond
}

func quiesceSplitCatchupDuration(splitRound int) time.Duration {
	switch splitRound {
	case 0:
		return parseQuiesceMillisEnv(QuiesceCatchupR1Env, quiesceDefaultCatchupR1, 1, 2000)
	case 1:
		return parseQuiesceMillisEnv(QuiesceCatchupR2Env, quiesceDefaultCatchupR2, 1, 2000)
	case 2:
		return parseQuiesceMillisEnv(QuiesceCatchupR3Env, quiesceDefaultCatchupR3, 1, 2000)
	case 3:
		return parseQuiesceMillisEnv(QuiesceCatchupR4Env, quiesceDefaultCatchupR4, 1, 2000)
	case 4:
		return parseQuiesceMillisEnv(QuiesceCatchupR5Env, quiesceDefaultCatchupR5, 1, 2000)
	default:
		return parseQuiesceMillisEnv(QuiesceCatchupR6Env, quiesceDefaultCatchupR6, 1, 2000)
	}
}

// waitForBusyRankDrain watches a ptrace-stopped busy rank (whose CPU threads cannot
// enqueue any subsequent collective K+1) while detached lagging ranks advance into
// collective K. Because cuCheckpointProcessLock inside libcuda.so returns 0 as soon
// as busyPID's hardware channels drain collective K, this exits immediately when
// collective K completes rather than oversleeping into collective K+1.
func waitForBusyRankDrain(quiesceCtx context.Context, busyPID int, ceiling time.Duration, jobFile string, log logr.Logger) (locked, ambiguous bool) {
	if busyPID <= 0 || ceiling <= 0 {
		return false, false
	}
	deadline := time.Now().Add(ceiling)
	for quiesceCtx.Err() == nil {
		rem := time.Until(deadline)
		if rem <= 0 {
			return false, false
		}
		if rem < time.Duration(minExplicitLockTimeoutMs)*time.Millisecond {
			select {
			case <-time.After(rem):
			case <-quiesceCtx.Done():
			}
			return false, false
		}
		probeMs := min(int(rem.Milliseconds()), maxLockTimeoutMs)
		probeBudget := time.Duration(probeMs)*time.Millisecond + 2*time.Second
		probeCtx, cancelProbe := context.WithTimeout(withLockTimeoutMs(quiesceCtx, probeMs), probeBudget)
		_, err := lockWithJobFileTimed(probeCtx, busyPID, jobFile, log)
		probeTimedOut := probeCtx.Err() != nil
		cancelProbe()
		if err == nil {
			return true, false
		}
		if probeTimedOut {
			return false, true
		}
		if IsUnsupportedCUDADriverOutput(err.Error()) {
			return false, false
		}
		remAfter := time.Until(deadline)
		if remAfter <= 0 {
			return false, false
		}
		pollStep := min(4*time.Millisecond, remAfter)
		select {
		case <-time.After(pollStep):
		case <-quiesceCtx.Done():
			return false, false
		}
	}
	return false, false
}

func quiesceSplitCatchupForAttempt(quiesceCtx context.Context, attempts, splitRound int, prevSplit bool) time.Duration {
	dur := quiesceSplitCatchupDuration(splitRound)
	if attempts > 1 && prevSplit {
		scale := time.Duration(min(attempts, 3))
		dur = min(dur*scale, quiesceMaxScaledCatchup)
	}
	if dl, ok := quiesceCtx.Deadline(); ok {
		rem := time.Until(dl)
		reserve := time.Duration(quiesceDeadlineSafetyReserveMs+minExplicitLockTimeoutMs+50) * time.Millisecond
		if rem > reserve {
			if maxCatchup := rem - reserve; dur > maxCatchup {
				dur = maxCatchup
			}
		} else if rem > 0 && dur > rem/4 {
			dur = max(5*time.Millisecond, rem/4)
		}
	}
	return dur
}

func anyPIDMapsCuInterpose(procRoot string, pids []int) bool {
	if procRoot == "" {
		procRoot = quiesceProcRoot
	}
	for _, pid := range pids {
		raw, err := os.ReadFile(filepath.Join(procRoot, strconv.Itoa(pid), "maps"))
		if err != nil {
			continue
		}
		for line := range strings.Lines(string(raw)) {
			fields := strings.Fields(strings.TrimSpace(line))
			if len(fields) < 6 {
				continue
			}
			pathname := strings.TrimSuffix(strings.Join(fields[5:], " "), " (deleted)")
			base := filepath.Base(pathname)
			if base == "libcuinterpose.so" ||
				strings.HasPrefix(base, "libcuinterpose_") ||
				strings.HasPrefix(base, "libcuinterpose.") {
				return true
			}
		}
	}
	return false
}

func subsetQuiesceHookTarget(base CuInterposeTarget, laggingPIDs []int) CuInterposeTarget {
	procRoot := base.ProcRoot
	if procRoot == "" {
		procRoot = quiesceProcRoot
	}
	lagNs := make([]int, 0, len(laggingPIDs))
	for _, hostPID := range laggingPIDs {
		mapped := 0
		if details, err := snapshotruntime.ReadProcessDetails(procRoot, hostPID); err == nil && details.InnermostPID > 0 {
			if slices.Contains(base.NamespacePIDs, details.InnermostPID) {
				mapped = details.InnermostPID
			}
		}
		if mapped == 0 && slices.Contains(base.NamespacePIDs, hostPID) {
			mapped = hostPID
		}
		if mapped > 0 {
			lagNs = append(lagNs, mapped)
		}
	}
	if len(lagNs) == 0 {
		return base
	}
	slices.Sort(lagNs)
	lagNs = slices.Compact(lagNs)
	out := base
	out.NamespacePIDs = lagNs
	return out
}

func quiesceRetryBackoffDuration(quiesceCtx context.Context) time.Duration {
	minBackoff := parseQuiesceMillisEnv(QuiesceRetryMinEnv, quiesceRetryBackoffMin, 1, 2000)
	jitterMax := parseQuiesceMillisEnv(QuiesceRetryJitterEnv, quiesceRetryBackoffJitterMax, 0, 2000)
	var jitterNs int64
	if jitterMax > 0 {
		jitterNs = rand.Int64N(int64(jitterMax) + 1)
	}
	backoff := minBackoff + time.Duration(jitterNs)
	if dl, ok := quiesceCtx.Deadline(); ok {
		if rem := time.Until(dl); rem > 0 && rem < 2*backoff {
			return max(5*time.Millisecond, rem/4)
		}
	}
	return backoff
}

// QuiesceProcessTreeForCuInterpose executes a deadlock-free, fail-closed Seize-First
// CUDA quiesce across all CUDA PIDs:
//  1. Gate all exported CuInterpose MEMORY_API hooks via PauseCuInterposeHooks so
//     zero application threads hold ProcessState or allocator locks inside Rust.
//  2. WHILE libcuda.so.1 is still in RUNNING state (avoiding the LOCKED barrier
//     flytrap where unthrottled background CUDA stream threads pile up inside
//     libcuda.so.1), PTRACE_SEIZE + PTRACE_INTERRUPT all application threads across
//     all ranks in parallel on dedicated OS-locked goroutines, micro-drain any
//     thread caught inside libcuda/libcudart/libcuinterpose/ld-linux or an active
//     glibc critical section, and re-scan /proc/<pid>/task/* to catch newly cloned
//     threads.
//  3. Lock and immediately unlock all CUDA PIDs via cuda-checkpoint-helper while
//     application threads remain TASK_TRACED outside libcuda.so.1, draining all
//     in-flight GPU hardware work and verifying driver quiescence with zero
//     threads trapped inside libcuda.so.1. If --action lock detects a split
//     multi-rank collective (0 < lockedCount < len(validPIDs)), surgically advance
//     only the lagging ranks while holding busy ranks traced; otherwise detach all
//     threads, resume hooks, jitter-sleep, and retry cleanly.
//
// On any error or timeout, all locked PIDs are unlocked, all seized threads are
// detached on their owning OS thread, and a non-nil error is returned.
func QuiesceProcessTreeForCuInterpose(ctx context.Context, pids []int, jobFile string, log logr.Logger) (release func(), retErr error) {
	validPIDs := normalizeQuiescePIDs(pids)
	if len(validPIDs) == 0 {
		return func() {}, nil
	}

	start := time.Now()
	quiesceCtx, cancel := context.WithTimeout(ctx, quiesceTimeoutForContext(ctx))
	defer cancel()

	restoreTIDs, err := collectRestoreTIDs(quiesceCtx, validPIDs, jobFile, cudaCheckpointHelperBinary)
	if err != nil {
		return nil, err
	}

	hookTarget, hasHookTarget := resolveQuiesceHookTarget(ctx, quiesceProcRoot, validPIDs)
	gateHeldOpts, gateHeld := gateHeldQuiesceFromContext(ctx)
	gateHeldRetried := false
	hooksPaused := false
	resumePausedHooks := func() {
		if !hasHookTarget || !hooksPaused {
			return
		}
		hooksPaused = false
		resumeCtx, cancelResume := context.WithTimeout(context.Background(), quiesceCleanupTimeout)
		defer cancelResume()
		if rErr := ResumeCuInterposeHooks(resumeCtx, hookTarget); rErr != nil {
			log.Error(rErr, "Failed to resume CuInterpose hooks after aborted quiesce attempt", "host_pid", hookTarget.HostPID)
		}
	}

	pool := newPtraceWorkerPool(validPIDs)
	uncertainAmbiguousPIDs := make(map[int]bool)
	updateUncertainPIDs := func(uncertain, verified []int) {
		for _, pid := range verified {
			delete(uncertainAmbiguousPIDs, pid)
		}
		for _, pid := range uncertain {
			if pid > 0 {
				uncertainAmbiguousPIDs[pid] = true
			}
		}
	}
	succeeded := false
	defer func() {
		if !succeeded {
			if len(uncertainAmbiguousPIDs) > 0 {
				sweepPIDs := make([]int, 0, len(uncertainAmbiguousPIDs))
				for pid := range uncertainAmbiguousPIDs {
					sweepPIDs = append(sweepPIDs, pid)
				}
				slices.Sort(sweepPIDs)
				allLocked := make([]bool, len(sweepPIDs))
				for i := range allLocked {
					allLocked[i] = true
				}
				log.Info("Running terminal best-effort unlock sweep over uncertain ambiguous CUDA PIDs before aborting quiesce",
					"pids", sweepPIDs,
				)
				if sweepErr := unlockLockedQuiescePIDs(sweepPIDs, allLocked, nil, jobFile, cudaCheckpointHelperBinary, log); sweepErr != nil {
					retErr = errors.Join(retErr, sweepErr)
				}
			}
			pool.release()
			resumePausedHooks()
		}
	}()

	var pausedWorkerTIDs map[int]map[int]bool
	var hasPausedWorkerTIDs bool
	var prevAttemptSplitCollective bool
	var lastErr error
	for attempts := 1; ; attempts++ {
		if err := ctx.Err(); err != nil {
			if lastErr != nil {
				return nil, fmt.Errorf("quiesce CUDA process tree %v canceled after %d attempt(s): %w", validPIDs, attempts-1, lastErr)
			}
			return nil, err
		}

		dl, hasDl := quiesceCtx.Deadline()
		remUntilDlMs := 0
		if hasDl {
			remUntilDlMs = int(time.Until(dl).Milliseconds())
		}
		attemptMs, hasAttemptBudget := clampAttemptLockTimeoutMs(attempts, remUntilDlMs, hasDl)
		if !hasAttemptBudget {
			return nil, fmt.Errorf("timed out quiescing CUDA process tree %v after %d attempt(s): %w", validPIDs, attempts-1, lastErr)
		}

		if hasHookTarget && !hooksPaused {
			// Arm hooksPaused before invoking PauseCuInterposeHooks so a partial
			// multi-rank pause followed by context timeout still reopens all ranks.
			hooksPaused = true
			pauseBudget := min(time.Duration(attemptMs)*time.Millisecond+2*time.Second, 5*time.Second)
			pauseCtx, cancelPause := context.WithTimeout(quiesceCtx, pauseBudget)
			var pauseErr error
			pausedWorkerTIDs, hasPausedWorkerTIDs, pauseErr = pauseCuInterposeHooksWithWorkerTIDs(pauseCtx, hookTarget)
			pauseTimedOut := errors.Is(pauseCtx.Err(), context.DeadlineExceeded)
			cancelPause()
			if pauseErr != nil {
				resumePausedHooks()
				lastErr = pauseErr
				retryablePause := strings.Contains(pauseErr.Error(), "CUDA_ERROR_NOT_READY") ||
					errors.Is(pauseErr, context.DeadlineExceeded) ||
					pauseTimedOut
				if !retryablePause || ctx.Err() != nil || quiesceCtx.Err() != nil {
					return nil, fmt.Errorf("pause CuInterpose hooks for %v failed after %d attempt(s): %w", validPIDs, attempts, pauseErr)
				}
				select {
				case <-time.After(quiesceRetryBackoffDuration(quiesceCtx)):
					continue
				case <-quiesceCtx.Done():
					return nil, fmt.Errorf("timed out pausing CuInterpose hooks for %v after %d attempt(s): %w", validPIDs, attempts, pauseErr)
				}
			}
		}

		seizeCtx := quiesceCtx
		if hasPausedWorkerTIDs {
			seizeCtx = WithVerifiedCuInterposeWorkerTIDs(quiesceCtx, pausedWorkerTIDs)
		}
		seizedTIDs, seizeErr := pool.seizeAll(seizeCtx, quiesceProcRoot, restoreTIDs, true)
		if seizeErr != nil {
			resumePausedHooks()
			var stopTimeoutErr *ptraceStopTimeoutError
			if errors.As(seizeErr, &stopTimeoutErr) && ctx.Err() == nil && quiesceCtx.Err() == nil {
				lastErr = seizeErr
				log.Info("Transient ptrace stop timeout while quiescing CUDA process tree; retrying",
					"pid", stopTimeoutErr.PID,
					"tid", stopTimeoutErr.TID,
					"state", stopTimeoutErr.TaskState,
					"wchan", stopTimeoutErr.Wchan,
					"attempt", attempts,
				)
				select {
				case <-time.After(quiesceRetryBackoffDuration(quiesceCtx)):
					continue
				case <-quiesceCtx.Done():
					return nil, fmt.Errorf("timed out quiescing CUDA process tree %v after %d attempt(s): %w", validPIDs, attempts, seizeErr)
				}
			}
			return nil, fmt.Errorf("seize application threads for %v: %w", validPIDs, seizeErr)
		}

		var lockErr error
		var fatalReseizeErr error
		sawSplitCollective := false
		for splitRound := 0; ; splitRound++ {
			roundDl, hasRoundDl := quiesceCtx.Deadline()
			remRoundMs := 0
			if hasRoundDl {
				remRoundMs = int(time.Until(roundDl).Milliseconds())
			}
			probeAttemptMs := attemptMs
			usedFastMultiRankInitProbe := false
			if !gateHeld && (splitRound > 0 || prevAttemptSplitCollective) {
				probeAttemptMs = min(probeAttemptMs, splitCollectiveProbeLockTimeoutMs)
			} else if !gateHeld && jobFile == "" && len(validPIDs) > 1 && probeAttemptMs > splitCollectiveInitialProbeTimeoutMs {
				probeAttemptMs = splitCollectiveInitialProbeTimeoutMs
				usedFastMultiRankInitProbe = true
			}
			roundLockMs, hasRoundBudget := clampSplitRoundLockTimeoutMs(probeAttemptMs, splitRound, remRoundMs, hasRoundDl)
			if !hasRoundBudget {
				break
			}
			var locked []bool
			var lockedCount int
			var uncertainPIDs, verifiedPIDs []int
			locked, _, uncertainPIDs, verifiedPIDs, lockedCount, lockErr = lockAllForQuiesceWithUncertain(quiesceCtx, roundLockMs, validPIDs, jobFile, log)
			updateUncertainPIDs(uncertainPIDs, verifiedPIDs)
			if lockErr != nil && usedFastMultiRankInitProbe && lockedCount == 0 {
				var initUnlockErr *partialQuiesceUnlockError
				if !errors.As(lockErr, &initUnlockErr) && !errors.Is(lockErr, context.DeadlineExceeded) && !IsUnsupportedCUDADriverOutput(lockErr.Error()) && ctx.Err() == nil && quiesceCtx.Err() == nil {
					remInitMs := 0
					if hasRoundDl {
						remInitMs = int(time.Until(roundDl).Milliseconds())
					}
					fullRemMs := max(minExplicitLockTimeoutMs, attemptMs-roundLockMs)
					if followMs, followOK := clampSplitRoundLockTimeoutMs(fullRemMs, 0, remInitMs, hasRoundDl); followOK {
						locked, _, uncertainPIDs, verifiedPIDs, lockedCount, lockErr = lockAllForQuiesceWithUncertain(quiesceCtx, followMs, validPIDs, jobFile, log)
						updateUncertainPIDs(uncertainPIDs, verifiedPIDs)
					}
				}
			}
			if lockErr == nil {
				break
			}
			if lockedCount > 0 && lockedCount < len(validPIDs) {
				sawSplitCollective = true
			}
			var partialUnlockErr *partialQuiesceUnlockError
			if gateHeld || jobFile != "" || len(validPIDs) <= 1 || len(pool.workers) <= 1 ||
				errors.As(lockErr, &partialUnlockErr) ||
				lockedCount <= 0 || lockedCount >= len(validPIDs) ||
				splitRound >= maxSplitCollectiveSubRounds ||
				IsUnsupportedCUDADriverOutput(lockErr.Error()) ||
				ctx.Err() != nil || quiesceCtx.Err() != nil {
				break
			}
			laggingIndices := make([]int, 0, lockedCount)
			laggingPIDs := make([]int, 0, lockedCount)
			busyPID := 0
			for idx, isLocked := range locked {
				if isLocked {
					laggingIndices = append(laggingIndices, idx)
					laggingPIDs = append(laggingPIDs, validPIDs[idx])
				} else if busyPID == 0 {
					busyPID = validPIDs[idx]
				}
			}
			catchupDur := quiesceSplitCatchupForAttempt(quiesceCtx, attempts, splitRound, prevAttemptSplitCollective)
			hookProcRoot := quiesceProcRoot
			if hookTarget.ProcRoot != "" {
				hookProcRoot = hookTarget.ProcRoot
			}

			// Reopen CuInterpose hooks for lagging ranks BEFORE detaching ptrace (control/peer
			// listener threads are unseized) so detached lagging threads never wake into GATE_PAUSED.
			reopenedLaggingHooks := false
			var laggingTarget CuInterposeTarget
			if hasHookTarget && hooksPaused && (splitRound > 0 || anyPIDMapsCuInterpose(hookProcRoot, laggingPIDs)) {
				laggingTarget = subsetQuiesceHookTarget(hookTarget, laggingPIDs)
				resumeLagCtx, cancelResumeLag := context.WithTimeout(quiesceCtx, min(2*time.Second, quiesceCleanupTimeout))
				rErr := ResumeCuInterposeHooks(resumeLagCtx, laggingTarget)
				cancelResumeLag()
				if rErr != nil {
					lockErr = fmt.Errorf("resume CuInterpose hooks for lagging ranks %v: %w", laggingPIDs, rErr)
					break
				}
				reopenedLaggingHooks = true
			}

			// Start watching busyPID's hardware channel drain BEFORE detaching laggingIndices
			// so cuda-checkpoint is already inside cuCheckpointProcessLock when lagging ranks
			// enter the collective, waking immediately as soon as the collective completes.
			type busyDrainResult struct {
				locked    bool
				ambiguous bool
			}
			var busyDrainCh chan busyDrainResult
			if busyPID > 0 && catchupDur >= time.Duration(minExplicitLockTimeoutMs)*time.Millisecond {
				busyDrainCh = make(chan busyDrainResult, 1)
				go func(watchPID int, watchCeiling time.Duration) {
					bLocked, bAmb := waitForBusyRankDrain(quiesceCtx, watchPID, watchCeiling, jobFile, log)
					busyDrainCh <- busyDrainResult{locked: bLocked, ambiguous: bAmb}
				}(busyPID, catchupDur)
			}

			pool.detachIndices(laggingIndices)
			log.Info("Split multi-rank CUDA lock detected; advancing lagging ranks while holding busy ranks traced",
				"lagging_pids", laggingPIDs,
				"busy_watch_pid", busyPID,
				"locked_count", lockedCount,
				"total_pids", len(validPIDs),
				"split_round", splitRound+1,
				"catchup_ms", catchupDur.Milliseconds(),
				"reopened_lagging_hooks", reopenedLaggingHooks,
			)

			var bRes busyDrainResult
			if busyDrainCh != nil {
				bRes = <-busyDrainCh
			} else {
				select {
				case <-time.After(catchupDur):
				case <-quiesceCtx.Done():
				}
			}

			// Freeze laggingIndices via direct ptrace syscalls immediately upon collective drain
			// (before subprocess fork/exec) concurrently with unlocking busyPID while busyPID is TASK_TRACED.
			var busyUnlockErr error
			var busyUncertainPIDs, busyVerifiedPIDs []int
			var busyUnlockWG sync.WaitGroup
			if bRes.locked || bRes.ambiguous {
				busyUnlockWG.Add(1)
				go func(watchPID int, wasLocked, wasAmb bool) {
					defer busyUnlockWG.Done()
					busyUncertainPIDs, busyVerifiedPIDs, busyUnlockErr = unlockLockedQuiescePIDsDetailed(
						[]int{watchPID},
						[]bool{wasLocked},
						[]bool{wasAmb},
						jobFile,
						cudaCheckpointHelperBinary,
						log,
					)
				}(busyPID, bRes.locked, bRes.ambiguous)
			}

			if ctx.Err() != nil || quiesceCtx.Err() != nil {
				busyUnlockWG.Wait()
				updateUncertainPIDs(busyUncertainPIDs, busyVerifiedPIDs)
				if busyUnlockErr != nil {
					lockErr = errors.Join(lockErr, busyUnlockErr)
				}
				break
			}

			var reseizeErr error
			seizedTIDs, reseizeErr = pool.seizeSubset(seizeCtx, quiesceProcRoot, laggingIndices, restoreTIDs, true)
			busyUnlockWG.Wait()
			updateUncertainPIDs(busyUncertainPIDs, busyVerifiedPIDs)
			if busyUnlockErr != nil {
				lockErr = busyUnlockErr
				break
			}
			if reseizeErr != nil {
				var stopTimeoutErr *ptraceStopTimeoutError
				if !errors.As(reseizeErr, &stopTimeoutErr) {
					fatalReseizeErr = reseizeErr
				}
				lockErr = reseizeErr
				break
			}

			if reopenedLaggingHooks {
				pauseBudget := min(time.Duration(roundLockMs)*time.Millisecond+2*time.Second, 5*time.Second)
				pauseLagCtx, cancelPauseLag := context.WithTimeout(quiesceCtx, pauseBudget)
				lagWorkerTIDs, lagHasWorkerTIDs, pauseLagErr := pauseCuInterposeHooksWithWorkerTIDs(pauseLagCtx, laggingTarget)
				cancelPauseLag()
				if pauseLagErr != nil {
					pool.detachIndices(laggingIndices)
					pauseFallbackCtx, cancelFallback := context.WithTimeout(quiesceCtx, pauseBudget)
					lagWorkerTIDs, lagHasWorkerTIDs, pauseLagErr = pauseCuInterposeHooksWithWorkerTIDs(pauseFallbackCtx, laggingTarget)
					cancelFallback()
					if pauseLagErr != nil {
						lockErr = fmt.Errorf("re-pause CuInterpose hooks for lagging ranks %v: %w", laggingPIDs, pauseLagErr)
						break
					}
					seizedTIDs, reseizeErr = pool.seizeSubset(seizeCtx, quiesceProcRoot, laggingIndices, restoreTIDs, true)
					if reseizeErr != nil {
						var stopTimeoutErr *ptraceStopTimeoutError
						if !errors.As(reseizeErr, &stopTimeoutErr) {
							fatalReseizeErr = reseizeErr
						}
						lockErr = reseizeErr
						break
					}
				}
				if lagHasWorkerTIDs {
					if pausedWorkerTIDs == nil {
						pausedWorkerTIDs = make(map[int]map[int]bool, len(lagWorkerTIDs))
					}
					for nsPID, tidSet := range lagWorkerTIDs {
						pausedWorkerTIDs[nsPID] = tidSet
					}
					hasPausedWorkerTIDs = true
					seizeCtx = WithVerifiedCuInterposeWorkerTIDs(quiesceCtx, pausedWorkerTIDs)
				}
			}
		}

		if fatalReseizeErr != nil {
			return nil, fmt.Errorf("seize application threads for %v: %w", validPIDs, fatalReseizeErr)
		}

		if lockErr != nil && gateHeld {
			var stuckUnlockErr *partialQuiesceUnlockError
			if errors.As(lockErr, &stuckUnlockErr) {
				_ = unlockAllForQuiesce(context.Background(), stuckUnlockErr.pids, jobFile, cudaCheckpointHelperBinary, log)
				for _, pid := range stuckUnlockErr.pids {
					delete(uncertainAmbiguousPIDs, pid)
				}
				return nil, fmt.Errorf("quiesce CUDA process tree %v aborted fail-closed after partial unlock error on attempt %d: %w", validPIDs, attempts, lockErr)
			}
			if IsUnsupportedCUDADriverOutput(lockErr.Error()) || ctx.Err() != nil {
				return nil, fmt.Errorf("quiesce CUDA process tree %v failed after %d attempt(s): %w", validPIDs, attempts, lockErr)
			}
			if !gateHeldRetried {
				gateHeldRetried = true
				if len(uncertainAmbiguousPIDs) > 0 {
					sweepPIDs := make([]int, 0, len(uncertainAmbiguousPIDs))
					for pid := range uncertainAmbiguousPIDs {
						sweepPIDs = append(sweepPIDs, pid)
					}
					slices.Sort(sweepPIDs)
					allLocked := make([]bool, len(sweepPIDs))
					for i := range allLocked {
						allLocked[i] = true
					}
					if sweepErr := unlockLockedQuiescePIDs(sweepPIDs, allLocked, nil, jobFile, cudaCheckpointHelperBinary, log); sweepErr != nil {
						return nil, fmt.Errorf("quiesce CUDA process tree %v aborted fail-closed unlocking uncertain PIDs before gate-held retry: %w", validPIDs, errors.Join(lockErr, sweepErr))
					}
					clear(uncertainAmbiguousPIDs)
				}
				if gateHeldOpts.AllRanksHeld != nil && !gateHeldOpts.AllRanksHeld(ctx) {
					return nil, fmt.Errorf("quiesce CUDA process tree %v failed and skipped gate-held retry because not all ranks remain held: %w", validPIDs, lockErr)
				}
				retryBudget := gateHeldQuiesceRetryBudget(time.Now(), gateHeldOpts.CutDeadline, ctx)
				minLockDur := time.Duration(minExplicitLockTimeoutMs) * time.Millisecond
				if retryBudget < minLockDur {
					return nil, fmt.Errorf("quiesce CUDA process tree %v failed with insufficient gate-held retry budget (%s): %w", validPIDs, retryBudget, lockErr)
				}
				retryCtx, cancelRetry := context.WithTimeout(ctx, retryBudget)
				backoff := min(quiesceRetryBackoffDuration(retryCtx), retryBudget/4)
				if retryBudget-backoff >= minLockDur && backoff > 0 {
					select {
					case <-time.After(backoff):
					case <-retryCtx.Done():
						cancelRetry()
						return nil, fmt.Errorf("timed out quiescing gate-held CUDA process tree %v before retry: %w", validPIDs, lockErr)
					}
				}
				remRetryMs := int(retryBudget.Milliseconds())
				if rdl, ok := retryCtx.Deadline(); ok {
					remRetryMs = int(time.Until(rdl).Milliseconds())
				}
				retryLockMs := max(minExplicitLockTimeoutMs, min(remRetryMs-quiesceDeadlineSafetyReserveMs, maxLockTimeoutMs))
				if remRetryMs < minExplicitLockTimeoutMs {
					cancelRetry()
					return nil, fmt.Errorf("quiesce CUDA process tree %v failed with insufficient gate-held retry budget: %w", validPIDs, lockErr)
				}
				log.Info("Gate-held CUDA lock failed; unlocked and retrying once while keeping all threads stopped",
					"pids", validPIDs,
					"retry_budget_ms", retryBudget.Milliseconds(),
					"retry_lock_ms", retryLockMs,
					"err", lockErr.Error(),
				)
				var retryUncertain, retryVerified []int
				_, _, retryUncertain, retryVerified, _, lockErr = lockAllForQuiesceWithUncertain(retryCtx, retryLockMs, validPIDs, jobFile, log)
				cancelRetry()
				updateUncertainPIDs(retryUncertain, retryVerified)
				attempts++
			}
			if lockErr != nil {
				if errors.As(lockErr, &stuckUnlockErr) {
					_ = unlockAllForQuiesce(context.Background(), stuckUnlockErr.pids, jobFile, cudaCheckpointHelperBinary, log)
					for _, pid := range stuckUnlockErr.pids {
						delete(uncertainAmbiguousPIDs, pid)
					}
					return nil, fmt.Errorf("quiesce CUDA process tree %v aborted fail-closed after partial unlock error on gate-held retry: %w", validPIDs, lockErr)
				}
				return nil, fmt.Errorf("quiesce CUDA process tree %v failed after gate-held stopped retry: %w", validPIDs, lockErr)
			}
		}

		if lockErr != nil {
			var stuckUnlockErr *partialQuiesceUnlockError
			if errors.As(lockErr, &stuckUnlockErr) {
				// Retry unlocking any potentially still-LOCKED ranks while all threads remain
				// TASK_TRACED, and fail closed without continuing outer retry attempts.
				_ = unlockAllForQuiesce(context.Background(), stuckUnlockErr.pids, jobFile, cudaCheckpointHelperBinary, log)
				for _, pid := range stuckUnlockErr.pids {
					delete(uncertainAmbiguousPIDs, pid)
				}
				return nil, fmt.Errorf("quiesce CUDA process tree %v aborted fail-closed after partial unlock error on attempt %d: %w", validPIDs, attempts, lockErr)
			}
			if IsUnsupportedCUDADriverOutput(lockErr.Error()) || ctx.Err() != nil || quiesceCtx.Err() != nil {
				return nil, fmt.Errorf("quiesce CUDA process tree %v failed after %d attempt(s): %w", validPIDs, attempts, lockErr)
			}
			nextDl, hasNextDl := quiesceCtx.Deadline()
			remNextMs := 0
			if hasNextDl {
				remNextMs = int(time.Until(nextDl).Milliseconds())
			}
			if _, hasNextAttemptBudget := clampAttemptLockTimeoutMs(attempts+1, remNextMs, hasNextDl); !hasNextAttemptBudget {
				return nil, fmt.Errorf("timed out quiescing CUDA process tree %v after %d attempt(s): %w", validPIDs, attempts, lockErr)
			}
			prevAttemptSplitCollective = sawSplitCollective
			pool.detachAll()
			resumePausedHooks()
			lastErr = lockErr
			log.Info("CUDA lock verification after thread seize timed out or busy; detached threads and retrying",
				"pids", validPIDs,
				"attempt", attempts,
				"timeout_ms", attemptMs,
				"err", lockErr.Error(),
			)
			select {
			case <-time.After(quiesceRetryBackoffDuration(quiesceCtx)):
				continue
			case <-quiesceCtx.Done():
				return nil, fmt.Errorf("timed out quiescing CUDA process tree %v after %d attempt(s): %w", validPIDs, attempts, lockErr)
			}
		}

		if err := unlockAllForQuiesce(ctx, validPIDs, jobFile, cudaCheckpointHelperBinary, log); err != nil {
			return nil, fmt.Errorf("unlock CUDA process tree %v after thread seize: %w", validPIDs, err)
		}
		clear(uncertainAmbiguousPIDs)
		if err := ctx.Err(); err != nil {
			return nil, err
		}

		log.Info("Atomically quiesced application threads for CuInterpose",
			"pids", validPIDs,
			"tids", seizedTIDs,
			"attempts", attempts,
			"elapsed_ms", time.Since(start).Milliseconds(),
		)
		succeeded = true
		return pool.release, nil
	}
}

func wakeStoppedProcessGroup(pidGroups ...[]int) int {
	seen := make(map[int]bool)
	woken := 0
	for _, group := range pidGroups {
		for _, pid := range group {
			if pid <= 0 || seen[pid] {
				continue
			}
			seen[pid] = true
			if err := unix.Kill(pid, unix.SIGCONT); err == nil {
				woken++
			}
		}
	}
	return woken
}

func stopProcessGroup(pidGroups ...[]int) int {
	seen := make(map[int]bool)
	stopped := 0
	for _, group := range pidGroups {
		for _, pid := range group {
			if pid <= 0 || seen[pid] {
				continue
			}
			seen[pid] = true
			if err := unix.Kill(pid, unix.SIGSTOP); err == nil {
				stopped++
			}
		}
	}
	return stopped
}

// StopProcesses sends SIGSTOP to every unique positive PID across pidGroups.
func StopProcesses(pidGroups ...[]int) int {
	return stopProcessGroup(pidGroups...)
}

// QuiesceRestoredProcessTreeForCuInterpose seizes all non-excluded threads across
// restored CUDA processes right after CRIU restore (while CUDA is still in
// CHECKPOINTED state), keeping application threads stopped across
// RestoreAndUnlockProcessTree and RestoreCuInterpose (LoadAllocations + Remap).
//
// When wakeStoppedPIDs is non-empty (CRIU LeaveStopped = true), all tasks in the
// restored subtree are initially frozen in TASK_STOPPED at rt_sigreturn with zero
// user-space instructions executed. This function:
//  1. Seizes all non-cuinterpose/non-cuda threads while tasks are still TASK_STOPPED.
//  2. Sends SIGCONT to every process in wakeStoppedPIDs + validPIDs, waking
//     cuinterpose-* and cuda-* threads (and parent launcher processes such as
//     torchrun) while keeping all seized threads latched in TASK_TRACED at PC 0.
//  3. Queries cuCheckpointProcessGetRestoreThreadId and detaches only restoreTIDs
//     so cuda-checkpoint --action restore/unlock can run while all application
//     threads remain frozen outside libcuda.so.1 until RestoreCuInterpose finishes.
func QuiesceRestoredProcessTreeForCuInterpose(ctx context.Context, pids []int, wakeStoppedPIDs []int, helperBinaryPath string, log logr.Logger) (func(), error) {
	validPIDs := normalizeQuiescePIDs(pids)
	if len(validPIDs) == 0 {
		if len(wakeStoppedPIDs) > 0 {
			wakeStoppedProcessGroup(wakeStoppedPIDs)
		}
		return func() {}, nil
	}
	if helperBinaryPath == "" {
		helperBinaryPath = cudaCheckpointHelperBinary
	}

	start := time.Now()
	quiesceCtx, cancel := context.WithTimeout(ctx, quiesceTimeoutForContext(ctx))
	defer cancel()

	pool := newPtraceWorkerPool(validPIDs)
	succeeded := false
	everWokeStopped := false
	defer func() {
		if !succeeded {
			// On the LeaveStopped restore path, never wake stopped or tainted
			// processes when quiesce fails. If wakeStoppedProcessGroup already ran before
			// a downstream error, queue SIGSTOP across all target PIDs before detaching
			// ptrace so zero user-space instructions execute prior to nsrestore cleanup.
			if len(wakeStoppedPIDs) > 0 && everWokeStopped {
				stopProcessGroup(wakeStoppedPIDs, validPIDs)
			}
			pool.release()
		}
	}()

	if len(wakeStoppedPIDs) > 0 {
		if _, err := pool.seizeAll(quiesceCtx, quiesceProcRoot, nil, false); err != nil {
			var stopTimeoutErr *ptraceStopTimeoutError
			if !errors.As(err, &stopTimeoutErr) || quiesceCtx.Err() != nil {
				return nil, fmt.Errorf("seize stopped restored application threads for CuInterpose %v: %w", validPIDs, err)
			}
			if _, retryErr := pool.seizeAll(quiesceCtx, quiesceProcRoot, nil, false); retryErr != nil {
				return nil, fmt.Errorf("seize stopped restored application threads for CuInterpose %v: %w", validPIDs, retryErr)
			}
		}
		wokenCount := wakeStoppedProcessGroup(wakeStoppedPIDs, validPIDs)
		everWokeStopped = true

		restoreTIDs, err := collectRestoreTIDs(quiesceCtx, validPIDs, "", helperBinaryPath)
		if err != nil {
			return nil, err
		}
		detachedRestoreTIDs, seizedTIDs := pool.detachTIDs(restoreTIDs)
		var taintedRestoreIndices []int
		for idx, w := range pool.workers {
			if w.isTainted() {
				taintedRestoreIndices = append(taintedRestoreIndices, idx)
			}
		}
		if len(taintedRestoreIndices) > 0 {
			taintedPIDs := make([]int, 0, len(taintedRestoreIndices))
			for _, idx := range taintedRestoreIndices {
				if idx >= 0 && idx < len(validPIDs) {
					pid := validPIDs[idx]
					taintedPIDs = append(taintedPIDs, pid)
					_ = unix.Kill(pid, unix.SIGSTOP)
				}
			}
			seizedTIDs, err = pool.seizeSubset(quiesceCtx, quiesceProcRoot, taintedRestoreIndices, restoreTIDs, false)
			if err != nil {
				return nil, fmt.Errorf("re-seize restored application threads after tainted restore-tid detach %v: %w", validPIDs, err)
			}
			wakeStoppedProcessGroup(taintedPIDs)
		}

		log.Info("Atomically quiesced restored application threads for CuInterpose",
			"pids", validPIDs,
			"tids", seizedTIDs,
			"detached_restore_tids", detachedRestoreTIDs,
			"woken_stopped_pids", wokenCount,
			"leave_stopped", true,
			"elapsed_ms", time.Since(start).Milliseconds(),
		)
		succeeded = true
		return pool.release, nil
	}

	restoreTIDs, err := collectRestoreTIDs(quiesceCtx, validPIDs, "", helperBinaryPath)
	if err != nil {
		return nil, err
	}

	seizedTIDs, err := pool.seizeAll(quiesceCtx, quiesceProcRoot, restoreTIDs, false)
	if err != nil {
		var stopTimeoutErr *ptraceStopTimeoutError
		if errors.As(err, &stopTimeoutErr) && quiesceCtx.Err() == nil {
			seizedTIDs, err = pool.seizeAll(quiesceCtx, quiesceProcRoot, restoreTIDs, false)
		}
		if err != nil {
			return nil, fmt.Errorf("seize restored application threads for CuInterpose %v: %w", validPIDs, err)
		}
	}

	log.Info("Atomically quiesced restored application threads for CuInterpose",
		"pids", validPIDs,
		"tids", seizedTIDs,
		"leave_stopped", false,
		"elapsed_ms", time.Since(start).Milliseconds(),
	)
	succeeded = true
	return pool.release, nil
}
