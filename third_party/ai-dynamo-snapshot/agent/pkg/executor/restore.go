// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// Modifications Copyright 2026 Google LLC
// SPDX-License-Identifier: Apache-2.0

package executor

import (
	"bufio"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"maps"
	"os"
	"os/exec"
	"path/filepath"
	"slices"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/go-logr/logr"
	"github.com/google/uuid"
	"github.com/moby/sys/mountinfo"
	specs "github.com/opencontainers/runtime-spec/specs-go"
	"golang.org/x/sys/unix"
	"k8s.io/client-go/kubernetes"

	"github.com/ai-dynamo/snapshot/agent/internal/pagebroker"
	"github.com/ai-dynamo/snapshot/agent/pkg/criu"
	"github.com/ai-dynamo/snapshot/agent/pkg/cuda"
	"github.com/ai-dynamo/snapshot/agent/pkg/logging"
	"github.com/ai-dynamo/snapshot/agent/pkg/nsmount"
	snapshotruntime "github.com/ai-dynamo/snapshot/agent/pkg/runtime"
	"github.com/ai-dynamo/snapshot/agent/pkg/types"
	"github.com/ai-dynamo/snapshot/api/compat"
	"github.com/ai-dynamo/snapshot/api/podcontract"
)

const failedRestoreTerminationTimeout = 30 * time.Second

// execNSRestoreFunc is overridden in tests: execNSRestore execs the real
// nsrestore binary inside the placeholder's namespaces, which needs a live
// placeholder process and is not something a unit test can satisfy.
var execNSRestoreFunc = execNSRestore

// validateRestoredProcessFunc is overridden in tests: validateRestoredProcess
// stats the restored process through /host/proc, which only exists on a real node.
var validateRestoredProcessFunc = validateRestoredProcess

// restorePodSliceCgroupsFunc is overridden in tests: RestorePodSliceCgroups
// updates host /sys/fs/cgroup and enters restored mount namespaces on a real node.
var restorePodSliceCgroupsFunc = snapshotruntime.RestorePodSliceCgroups

// alignRestoredProcFunc aligns the restored workload's /proc mount with its
// nested PID namespace so multi-hop (N >= 2) CRIU re-dumps never invoke
// unprivileged parasite mount("proc") under AppArmor.
var alignRestoredProcFunc = alignRestoredWorkloadProc

var (
	inspectRestoreFunc              = inspectRestore
	discoverRestoreGPUsFunc         = cuda.DiscoverGPUs
	resolveRestoreDevicePathsFunc   = cuda.ResolveDevicePaths
	refuseMIGRestoreFunc            = refuseMIGRestore
	verifyHostLibCUDAProvenanceFunc = inspectHostLibCUDAProvenance
	agentDriverLibCUDAPath          = "/usr/local/nvidia/lib64/libcuda.so.1"
	cuInterposeBundlePath           = nsmount.CuInterposeBundlePath
	preflightClockNow               = time.Now
	resolveHostPIDsForCUDAFunc      = snapshotruntime.ResolveHostPIDs
	quiesceHostCUDAProcessTreeFunc  = cuda.QuiesceRestoredProcessTreeForCuInterpose
	restoreAndUnlockHostCUDAFunc    = cuda.RestoreAndUnlockProcessTree
	killHostContainerCgroupFunc     = snapshotruntime.KillContainerCgroup
	stopHostRestoredTasksFunc       = cuda.StopProcesses
	killRestoreHostPIDFunc          = func(pid int) {
		if pid > 1 && pid != os.Getpid() {
			_ = unix.Kill(pid, unix.SIGKILL)
		}
	}
	hostCUDAHelperBinaryPath   = cuda.DefaultHelperBinaryPath
	restoreHostProcPath        = snapshotruntime.HostProcPath
	restoreNSRestoreBinaryPath = filepath.Join(nsmount.SnapshotBinSrc, "nsrestore")
)

type restoreManifestContextKey struct{}

func withRestoreManifest(ctx context.Context, m *types.CheckpointManifest) context.Context {
	if m == nil {
		return ctx
	}
	return context.WithValue(ctx, restoreManifestContextKey{}, m)
}

func restoreManifestFromContext(ctx context.Context) *types.CheckpointManifest {
	if ctx == nil {
		return nil
	}
	m, _ := ctx.Value(restoreManifestContextKey{}).(*types.CheckpointManifest)
	return m
}

type containerExitZeroVerifierContextKey struct{}

func withContainerExitZeroVerifier(ctx context.Context, fn func(context.Context) (bool, error)) context.Context {
	if fn == nil {
		return ctx
	}
	return context.WithValue(ctx, containerExitZeroVerifierContextKey{}, fn)
}

func containerExitZeroVerifierFromContext(ctx context.Context) func(context.Context) (bool, error) {
	if ctx == nil {
		return nil
	}
	fn, _ := ctx.Value(containerExitZeroVerifierContextKey{}).(func(context.Context) (bool, error))
	return fn
}

func makeContainerExitZeroVerifier(rt snapshotruntime.Runtime, containerID string) func(context.Context) (bool, error) {
	if rt == nil || strings.TrimSpace(containerID) == "" {
		return nil
	}
	exitRT, ok := rt.(snapshotruntime.ContainerExitStatusRuntime)
	if !ok {
		return nil
	}
	return func(ctx context.Context) (bool, error) {
		exited, exitCode, err := exitRT.ResolveContainerExitStatus(ctx, containerID)
		if err != nil {
			return false, err
		}
		return exited && exitCode == 0, nil
	}
}

const (
	preflightRestoreCacheTTL        = 10 * time.Minute
	preflightRestoreCacheMaxEntries = 128
)

type preflightRestoreCacheKey struct {
	containerID              string
	contentUID               string
	artifactContainerName    string
	destinationContainerName string
	podName                  string
	podNamespace             string
	imageID                  string
	sourceGPUUUIDs           string
	skipCompatCheck          bool
	withoutProxy             bool
}

type preflightRestoreCacheEntry struct {
	snapshot             *types.RestoreContainerSnapshot
	gpuDeviceMapDuration time.Duration
	expiresAt            time.Time
}

var (
	preflightRestoreCacheMu sync.Mutex
	preflightRestoreCache   = map[preflightRestoreCacheKey]preflightRestoreCacheEntry{}
)

func cloneRestoreContainerSnapshot(snap *types.RestoreContainerSnapshot) *types.RestoreContainerSnapshot {
	if snap == nil {
		return nil
	}
	cp := *snap
	cp.TargetGPUUUIDs = slices.Clone(snap.TargetGPUUUIDs)
	cp.GPUMountAliases = maps.Clone(snap.GPUMountAliases)
	if snap.VerifiedEmptyDirMounts != nil {
		cp.VerifiedEmptyDirMounts = slices.Clone(snap.VerifiedEmptyDirMounts)
	}
	return &cp
}

func makePreflightRestoreCacheKey(req RestoreRequest, manifest *types.CheckpointManifest) (preflightRestoreCacheKey, bool) {
	if req.ContainerID == "" || manifest == nil {
		return preflightRestoreCacheKey{}, false
	}
	return preflightRestoreCacheKey{
		containerID:              req.ContainerID,
		contentUID:               req.ContentUID,
		artifactContainerName:    req.ArtifactContainerName,
		destinationContainerName: req.DestinationContainerName,
		podName:                  req.PodName,
		podNamespace:             req.PodNamespace,
		imageID:                  manifest.K8s.ImageID,
		sourceGPUUUIDs:           strings.Join(manifest.CUDA.SourceGPUUUIDs, ","),
		skipCompatCheck:          req.SkipCompatCheck,
		withoutProxy:             req.WithoutProxy,
	}, true
}

func storePreflightRestoreInspection(
	req RestoreRequest,
	manifest *types.CheckpointManifest,
	snap *types.RestoreContainerSnapshot,
	dur time.Duration,
	now time.Time,
) {
	key, ok := makePreflightRestoreCacheKey(req, manifest)
	if !ok || snap == nil {
		return
	}
	preflightRestoreCacheMu.Lock()
	defer preflightRestoreCacheMu.Unlock()
	for k, entry := range preflightRestoreCache {
		if !now.Before(entry.expiresAt) {
			delete(preflightRestoreCache, k)
		}
	}
	if len(preflightRestoreCache) >= preflightRestoreCacheMaxEntries {
		var oldestKey preflightRestoreCacheKey
		var hasOldest bool
		var oldestExp time.Time
		for k, entry := range preflightRestoreCache {
			if !hasOldest || entry.expiresAt.Before(oldestExp) {
				oldestKey = k
				oldestExp = entry.expiresAt
				hasOldest = true
			}
		}
		if hasOldest {
			delete(preflightRestoreCache, oldestKey)
		}
	}
	preflightRestoreCache[key] = preflightRestoreCacheEntry{
		snapshot:             cloneRestoreContainerSnapshot(snap),
		gpuDeviceMapDuration: dur,
		expiresAt:            now.Add(preflightRestoreCacheTTL),
	}
}

func takePreflightRestoreInspection(
	req RestoreRequest,
	manifest *types.CheckpointManifest,
	now time.Time,
) (*types.RestoreContainerSnapshot, time.Duration, bool) {
	key, ok := makePreflightRestoreCacheKey(req, manifest)
	if !ok {
		return nil, 0, false
	}
	preflightRestoreCacheMu.Lock()
	defer preflightRestoreCacheMu.Unlock()
	entry, found := preflightRestoreCache[key]
	if !found {
		return nil, 0, false
	}
	delete(preflightRestoreCache, key)
	if !now.Before(entry.expiresAt) || entry.snapshot == nil {
		return nil, 0, false
	}
	return cloneRestoreContainerSnapshot(entry.snapshot), entry.gpuDeviceMapDuration, true
}

// RestoreMounter installs the read-only cuinterpose library directory inside a
// placeholder container's mount namespace when restoring CuInterpose workloads.
// Non-CuInterpose CPU/GPU restores perform zero container bind mounts.
type RestoreMounter interface {
	MountCuInterpose(ctx context.Context, namespaceMount nsmount.MountPoint) (nsmount.MountPoint, error)
}

type cuInterposePIDMounter interface {
	MountCuInterposePID(ctx context.Context, pid int) (nsmount.MountPoint, error)
}

// prepareGPUMapping produces the plan used by both mount inspection and nsrestore.
// Compatibility policy remains in the registered checks, not in this preparation.
func prepareGPUMapping(log logr.Logger, manifest *types.CheckpointManifest, uuids []string,
	resolvePaths func() (map[string]string, error),
) (string, map[string]string, error) {
	return prepareGPUMappingWithTopology(log, manifest, compat.GPUInfo{}, uuids, resolvePaths)
}

func prepareGPUMappingWithTopology(log logr.Logger, manifest *types.CheckpointManifest, targetGPUs compat.GPUInfo, uuids []string,
	resolvePaths func() (map[string]string, error),
) (string, map[string]string, error) {
	// Let the compatibility gate report count mismatches before positional pairing.
	if len(uuids) == 0 || len(uuids) != len(manifest.CUDA.SourceGPUUUIDs) {
		return "", nil, nil
	}
	var (
		deviceMap string
		err       error
	)
	sourceGPUs := manifest.SourceGPUDevices()
	if len(sourceGPUs) == len(uuids) && len(targetGPUs.Devices) == len(uuids) {
		deviceMap, err = cuda.BuildDeviceMapWithTopology(sourceGPUs, targetGPUs.Devices, log)
	} else {
		deviceMap, err = cuda.BuildDeviceMap(manifest.CUDA.SourceGPUUUIDs, uuids, log)
	}
	if err != nil {
		return "", nil, err
	}
	if len(manifest.CUDA.DevicePaths) == 0 {
		return deviceMap, nil, nil
	}
	paths, err := resolvePaths()
	if err != nil {
		return "", nil, err
	}
	aliases, err := criu.GPUMountAliases(manifest, deviceMap, paths)
	return deviceMap, aliases, err
}

// RestoreCleanupError reports a successful restore whose cleanup did not fully
// complete. The controller logs it, emits a warning event, and completes restore.
type RestoreCleanupError struct {
	Err error
}

func NewRestoreCleanupError(err error) *RestoreCleanupError {
	return &RestoreCleanupError{Err: err}
}

func (e *RestoreCleanupError) Error() string { return e.Err.Error() }
func (e *RestoreCleanupError) Unwrap() error { return e.Err }

type restoreMount struct {
	action        string
	point         nsmount.MountPoint
	keepOnSuccess bool
}

func cleanupRestoreMounts(ctx context.Context, mounts []restoreMount, restored bool) error {
	var cleanupErr error
	cleanupCtx := context.WithoutCancel(ctx)
	for i := len(mounts) - 1; i >= 0; i-- {
		if restored && mounts[i].keepOnSuccess {
			if err := mounts[i].point.Release(); err != nil {
				cleanupErr = errors.Join(cleanupErr, fmt.Errorf("release retained mount namespace: %w", err))
			}
			continue
		}
		if err := mounts[i].point.Unmount(cleanupCtx); err != nil {
			cleanupErr = errors.Join(cleanupErr, fmt.Errorf("%s: %w", mounts[i].action, err))
		}
	}
	return cleanupErr
}

// RestoreRequest holds the parameters for a restore operation.
type RestoreRequest struct {
	ContentUID                  string
	BasePath                    string
	ContainerID                 string
	StartedAt                   time.Time
	PodName                     string
	PodNamespace                string
	TargetPodIP                 string
	TargetPodIPs                []string
	ArtifactContainerName       string
	DestinationContainerName    string
	PodEmptyDirMounts           []types.PodEmptyDirMountSpec
	Clientset                   kubernetes.Interface
	CustomStorageAvailable      bool
	PageBrokerControlSocketPath string
	PageBrokerRestoreMode       string

	// PublishedArtifact, when set, switches restore to the artifact-addressed
	// RPCs; read from the content's recorded status, never reconstructed here.
	PublishedArtifact *pagebroker.PublishedArtifact

	// Decided by the caller, so both gates reach the same answer.
	SkipCompatCheck bool
	// WithoutProxy restores into a container whose PID 1 is its own command,
	// on a node without the restore proxy. Otherwise PID 1 must be the proxy.
	WithoutProxy bool
	// AutoDedup enables CRIU --auto-dedup during restore to punch holes in tmpfs pages-*.img files.
	AutoDedup bool
	// DeferredResume keeps restored tasks in TASK_STOPPED until the caller signals SIGCONT.
	DeferredResume bool
	// BeforeCUDARestore, when non-nil, runs on the host immediately after CRIU
	// restore completes and before CUDA restore / CuInterpose HtoD load begins,
	// returning a release callback invoked as soon as CUDA restore finishes.
	BeforeCUDARestore func(ctx context.Context) func()
}

// RestorePhaseTimings reports sub-phase durations for an external restore.
type RestorePhaseTimings struct {
	PageBrokerStageDuration  time.Duration
	PageBrokerMountDuration  time.Duration
	PageBrokerCommitDuration time.Duration
	GPUDeviceMapDuration     time.Duration
	OverlayCaptureDuration   time.Duration
	CRIUPrepareDuration      time.Duration
	CRIURestoreDuration      time.Duration
	CUDARestoreDuration      time.Duration
	WallDuration             time.Duration
}

// RestoreResult identifies the processes a successful restore leaves behind.
type RestoreResult struct {
	// PlaceholderHostPID is the placeholder container's host PID, so callers
	// can reach into the container's mount namespace (e.g. to write sentinels
	// under /snapshot-control) without re-resolving via the runtime.
	PlaceholderHostPID int
	// RestoredPID is the restored process, relative to the container's PID
	// namespace.
	RestoredPID int
	// Phases records individual restore sub-phase durations for telemetry.
	Phases RestorePhaseTimings
}

// fetchArtifactMetadata retrieves and parses the manifest, then releases the
// metadata transaction on every exit. Parses before the deferred Abort runs,
// since Abort invalidates the staging directory.
func fetchArtifactMetadata(ctx context.Context, broker pagebroker.Client, artifact *pagebroker.PublishedArtifact) (manifest *types.CheckpointManifest, retErr error) {
	transactionID := uuid.NewString()
	defer func() {
		abortCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), pageBrokerAbortTimeout)
		defer cancel()
		if err := broker.Abort(abortCtx, transactionID); err != nil {
			retErr = errors.Join(retErr, fmt.Errorf("abort PageBroker metadata transaction %q: %w", transactionID, err))
		}
	}()
	dir, err := broker.GetArtifactMetadata(ctx, transactionID, artifact)
	if err != nil {
		return nil, fmt.Errorf("get PageBroker artifact metadata: %w", err)
	}
	manifest, err = types.ReadManifest(dir)
	if err != nil {
		return nil, fmt.Errorf("read PageBroker artifact manifest: %w", err)
	}
	return manifest, nil
}

// PreflightManifestCompatibility runs the manifest identity, CuInterpose library hash,
// CustomStorage, and node/GPU/mount compatibility gates against a parsed manifest before
// bulk page chunks finish downloading from object storage (Step 2c).
func PreflightManifestCompatibility(ctx context.Context, rt snapshotruntime.Runtime, log logr.Logger, req RestoreRequest, manifest *types.CheckpointManifest) error {
	if manifest == nil {
		return fmt.Errorf("checkpoint manifest is nil")
	}
	if err := validateRestoreManifest(req, manifest); err != nil {
		return err
	}
	if manifest.CuInterpose != nil {
		if err := cuda.VerifyCuInterposeLibraryIdentity(cuInterposeBundlePath, manifest.CuInterpose); err != nil {
			return err
		}
	}
	if err := validateCustomStorageRestore(req, manifest); err != nil {
		return err
	}
	snap, dur, err := inspectRestoreFunc(ctx, rt, log, req, manifest)
	if err != nil {
		return err
	}
	storePreflightRestoreInspection(req, manifest, snap, dur, preflightClockNow())
	return nil
}

// Restore performs external restore for the given request.
// The DaemonSet side inspects the placeholder and launches nsrestore,
// which handles rootfs application, CRIU restore, and CUDA restore inside the namespace.
//
// A RestoreCleanupError still carries the result: the restore itself succeeded.
func Restore(ctx context.Context, rt snapshotruntime.Runtime, log logr.Logger, req RestoreRequest, mounts RestoreMounter) (restored RestoreResult, retErr error) {
	ctx = logr.NewContext(ctx, log)
	if mounts == nil {
		return RestoreResult{}, fmt.Errorf("restore mounter is required")
	}

	transactionID := ""
	broker := pagebroker.Client{ControlSocketPath: req.PageBrokerControlSocketPath}
	var gpu *pagebroker.CustomStorageExecution
	committed := false
	preparationAttempted := false
	gpuRestoreComplete := false
	usePageBrokerGPU := false
	var terminateFailedRestore func(context.Context) error

	var cleanupErr error
	var activeMounts []restoreMount
	restoreComplete := false
	cleanup := func() {
		cleanupErr = errors.Join(cleanupErr, cleanupRestoreMounts(ctx, activeMounts, restoreComplete))
		activeMounts = nil
	}
	defer func() {
		if gpu != nil {
			defer gpu.Close()
		}
		if usePageBrokerGPU && transactionID != "" && !committed && preparationAttempted {
			var err error
			if gpu != nil && !gpuRestoreComplete {
				err = abortRestoreTransaction(ctx, gpu, terminateFailedRestore)
			} else {
				err = abortPageBrokerTransaction(broker, transactionID)
			}
			if err != nil {
				if retErr != nil {
					retErr = errors.Join(retErr, fmt.Errorf("abort PageBroker restore: %w", err))
				} else {
					retErr = NewRestoreCleanupError(errors.Join(cleanupErr, fmt.Errorf("release PageBroker restore: %w", err)))
				}
			}
		}
		cleanup()
		if !usePageBrokerGPU && broker.ControlSocketPath != "" && transactionID != "" && !committed && preparationAttempted {
			if err := abortPageBrokerTransaction(broker, transactionID); err != nil {
				cleanupErr = errors.Join(cleanupErr, fmt.Errorf("abort PageBroker restore %q: %w", transactionID, err))
			}
		}
		if cleanupErr == nil {
			return
		}
		log.Error(cleanupErr, "restore cleanup failed")
		if retErr == nil {
			retErr = NewRestoreCleanupError(cleanupErr)
			return
		}
		retErr = errors.Join(retErr, cleanupErr)
	}()

	restoreStart := time.Now()
	log.Info("=== Starting external restore ===",
		"content_uid", req.ContentUID,
		"pod", req.PodName,
		"namespace", req.PodNamespace,
		"source_container", req.ArtifactContainerName,
		"destination_container", req.DestinationContainerName,
	)

	bound := req.PublishedArtifact != nil
	var artifactPath string
	var manifest *types.CheckpointManifest
	var err error
	if bound {
		manifest, err = fetchArtifactMetadata(ctx, broker, req.PublishedArtifact)
		if err != nil {
			return RestoreResult{}, err
		}
	} else {
		artifactPath, err = nsmount.ResolveArtifact(req.BasePath, req.ContentUID, req.ArtifactContainerName)
		if err != nil {
			return RestoreResult{}, fmt.Errorf("resolve checkpoint artifact: %w", err)
		}
		manifest, err = types.ReadManifest(artifactPath)
		if err != nil {
			return RestoreResult{}, fmt.Errorf("read checkpoint manifest: %w", err)
		}
	}
	if err := validateRestoreManifest(req, manifest); err != nil {
		return RestoreResult{}, err
	}
	if manifest.CuInterpose != nil {
		// These libraries belong to the checkpointed process. The agent supplies their
		// files, but an upgraded bundle may differ from the bytes loaded at capture.
		if err := cuda.VerifyCuInterposeLibraryIdentity(cuInterposeBundlePath, manifest.CuInterpose); err != nil {
			return RestoreResult{}, err
		}
	}

	usePageBrokerGPU = manifest.CUDA.CustomStorage
	if err := validateCustomStorageRestore(req, manifest); err != nil {
		return RestoreResult{}, err
	}

	snap, gpuDeviceMapDuration, cached := takePreflightRestoreInspection(req, manifest, preflightClockNow())
	if cached {
		log.V(1).Info("Reusing preflight container inspection for restore",
			"container_id", req.ContainerID,
			"placeholder_pid", snap.PlaceholderPID,
		)
		if !manifest.CUDA.IsEmpty() {
			expectedDevIno, pErr := verifyHostLibCUDAProvenanceFunc(snapshotruntime.HostProcPath, snap.PlaceholderPID, nil, agentDriverLibCUDAPath)
			if pErr != nil {
				return RestoreResult{}, pErr
			}
			snap.ExpectedLibCUDADevIno = expectedDevIno
		}
	} else {
		snap, gpuDeviceMapDuration, err = inspectRestoreFunc(ctx, rt, log, req, manifest)
		if err != nil {
			return RestoreResult{}, err
		}
	}

	var gpuContext *pagebroker.GpuContext
	if usePageBrokerGPU {
		gpuContext, err = pagebroker.NewGPUContext(manifest.CUDA.PIDs, snap.TargetGPUUUIDs, snap.CUDADeviceMap)
		if err != nil {
			return RestoreResult{}, err
		}
	}

	var targetMountPoint nsmount.MountPoint
	if manifest.CuInterpose != nil {
		var shimMount nsmount.MountPoint
		if pidMounter, ok := mounts.(cuInterposePIDMounter); ok {
			shimMount, err = pidMounter.MountCuInterposePID(ctx, snap.PlaceholderPID)
		} else {
			shimMount, err = mounts.MountCuInterpose(ctx, nil)
		}
		if err != nil {
			return RestoreResult{}, fmt.Errorf("mount cuinterpose into placeholder: %w", err)
		}
		activeMounts = append(activeMounts, restoreMount{
			action:        "unmount cuinterpose from placeholder",
			point:         shimMount,
			keepOnSuccess: true,
		})
		targetMountPoint = shimMount
	}

	var pageBrokerStageDuration, pageBrokerMountDuration, pageBrokerCommitDuration time.Duration
	transactionID = uuid.NewString()
	stageStart := time.Now()
	// Bound restore has no direct mode at the protocol level.
	direct := !bound && req.PageBrokerRestoreMode != "staged"
	var staged string
	preparationAttempted = true
	staged, gpu, err = prepareRestoreSource(ctx, broker, transactionID, bound, usePageBrokerGPU, direct, req.PublishedArtifact, artifactPath, gpuContext)
	pageBrokerStageDuration = time.Since(stageStart)
	if err != nil {
		preparationAttempted = !pagebroker.IsDialError(err)
		return RestoreResult{}, fmt.Errorf("prepare PageBroker restore: %w", err)
	}
	hostCheckpointPath := artifactPath
	if !direct {
		hostCheckpointPath = staged
	} else if hostCheckpointPath == "" && staged != "" {
		hostCheckpointPath = staged
	}
	if hostCheckpointPath == "" {
		return RestoreResult{}, fmt.Errorf("empty host checkpoint path for restore")
	}

	result, err := execNSRestoreFunc(withRestoreManifest(ctx, manifest), log, req, snap, targetMountPoint, hostCheckpointPath, gpu)
	if err != nil {
		if usePageBrokerGPU {
			// Abort may stop the placeholder before the controller can write its
			// failure marker. Preserve the one-restore-per-pod contract first.
			if markerErr := snapshotruntime.WriteControlSentinel(snap.PlaceholderPID, podcontract.RestoreFailedFile, []byte("restore failed\n")); markerErr != nil {
				log.Error(markerErr, "Failed to write restore-failed sentinel")
			}
			terminateFailedRestore = func(stopCtx context.Context) error {
				return rt.TerminateContainer(stopCtx, req.ContainerID)
			}
		}
		return RestoreResult{}, fmt.Errorf("nsrestore failed: %w", err)
	}
	gpuRestoreComplete = usePageBrokerGPU
	commitStart := time.Now()
	if broker.ControlSocketPath == "" {
		committed = true
	} else if err := broker.Commit(ctx, transactionID); err != nil {
		log.Error(err, "failed to commit PageBroker restore")
	} else {
		committed = true
	}
	pageBrokerCommitDuration = time.Since(commitStart)

	if result.CleanupError != nil {
		cleanupErr = errors.Join(cleanupErr, result.CleanupError)
	}
	verifyContainerCleanExitZero := makeContainerExitZeroVerifier(rt, req.ContainerID)
	if err := validateRestoredProcessFunc(ctx, snap.TargetRoot, result.RestoredPID, log); err != nil {
		cleanExitVerified := false
		if errors.Is(err, snapshotruntime.ErrRestoredProcGone) {
			if verifyContainerCleanExitZero != nil {
				if ok, vErr := verifyContainerCleanExitZero(ctx); vErr == nil && ok {
					log.Info("Restored container exited cleanly with exit code 0 before post-restore validation; treating as clean completion",
						"restored_pid", result.RestoredPID,
						"container_id", req.ContainerID,
					)
					cleanExitVerified = true
				}
			}
			if !cleanExitVerified {
				restoreLogPath := filepath.Join(snap.TargetRoot, "var", "criu-work", criu.RestoreLogFilename)
				logging.LogProcessDiagnostics(filepath.Join(snap.TargetRoot, "proc"), result.RestoredPID, restoreLogPath, log)
			}
		}
		if !cleanExitVerified {
			return RestoreResult{}, err
		}
	}
	if err := restorePodSliceCgroupsFunc(snap.PlaceholderPID, snap.CgroupRoot, manifest.K8s.PodCgroupSlices, manifest.K8s.ProcessCgroups, log); err != nil {
		log.Error(err, "Failed to reconcile sibling pod-slice cgroups after restore")
	}
	alignCtx := withContainerExitZeroVerifier(ctx, verifyContainerCleanExitZero)
	if err := alignRestoredProcFunc(alignCtx, snap.PlaceholderPID, snap.TargetRoot, result.RestoredPID, log); err != nil {
		if strings.TrimSpace(snap.CgroupRoot) != "" {
			if kErr := snapshotruntime.KillContainerCgroup(nsRestoreHostCgroupPath, snap.CgroupRoot); kErr != nil {
				log.Error(kErr, "Failed to write container leaf cgroup.kill after /proc alignment failure", "cgroup_root", snap.CgroupRoot)
			}
		}
		return RestoreResult{}, fmt.Errorf("%s: align restored workload /proc after restore: %w", PostCRIUSecurityFailureMarker, err)
	}

	// Restored processes still need these paths for lazy core loading and
	// LD_PRELOAD in later child processes. Only temporary restore mounts go away.
	// Release closes the agent's fd. The retained bind belongs to the workload
	// mount namespace and disappears when that namespace is destroyed.
	restoreComplete = true
	// CustomStorage restores clean up in the deferred PageBroker release path.
	if !usePageBrokerGPU {
		cleanup()
	}
	wall := time.Since(restoreStart)
	unaccounted := remainingDuration(wall,
		pageBrokerStageDuration,
		pageBrokerMountDuration,
		pageBrokerCommitDuration,
		gpuDeviceMapDuration,
		result.OverlayCaptureDuration,
		result.CRIUPrepareDuration,
		result.CRIURestoreDuration,
		result.CUDARestoreDuration,
	)
	summary := map[string]any{
		"duration": wall.String(),
		"phases": map[string]string{
			"pagebroker_stage":  pageBrokerStageDuration.String(),
			"pagebroker_mount":  pageBrokerMountDuration.String(),
			"pagebroker_commit": pageBrokerCommitDuration.String(),
			"gpu_device_map":    gpuDeviceMapDuration.String(),
			"overlay_capture":   result.OverlayCaptureDuration.String(),
			"criu_prepare":      result.CRIUPrepareDuration.String(),
			"criu_restore":      result.CRIURestoreDuration.String(),
			"cuda_restore":      result.CUDARestoreDuration.String(),
			"unaccounted":       unaccounted.String(),
		},
	}
	if !req.StartedAt.IsZero() {
		summary["started_to_complete"] = time.Since(req.StartedAt).String()
	}
	log.Info("Restore timing summary", "restore", summary)
	log.Info("=== External restore completed ===",
		"restored_pid", result.RestoredPID,
		"placeholder_host_pid", snap.PlaceholderPID,
	)

	return RestoreResult{
		PlaceholderHostPID: snap.PlaceholderPID,
		RestoredPID:        result.RestoredPID,
		Phases: RestorePhaseTimings{
			PageBrokerStageDuration:  pageBrokerStageDuration,
			PageBrokerMountDuration:  pageBrokerMountDuration,
			PageBrokerCommitDuration: pageBrokerCommitDuration,
			GPUDeviceMapDuration:     gpuDeviceMapDuration,
			OverlayCaptureDuration:   result.OverlayCaptureDuration,
			CRIUPrepareDuration:      result.CRIUPrepareDuration,
			CRIURestoreDuration:      result.CRIURestoreDuration,
			CUDARestoreDuration:      result.CUDARestoreDuration,
			WallDuration:             wall,
		},
	}, nil
}

// prepareRestoreSource starts the PageBroker transaction that stages (or, for legacy
// direct restores, opens in place) the checkpoint this restore reads from. Bound
// restore always stages, since artifact-addressed restore has no direct mode at the
// protocol level; legacy restore keeps its existing direct/staged choice.
func prepareRestoreSource(ctx context.Context, broker pagebroker.Client, transactionID string, bound, usePageBrokerGPU, direct bool, publishedArtifact *pagebroker.PublishedArtifact, artifactPath string, gpuContext *pagebroker.GpuContext) (staged string, gpu *pagebroker.CustomStorageExecution, err error) {
	if broker.ControlSocketPath == "" {
		return "", nil, nil
	}
	if bound {
		if usePageBrokerGPU {
			// Bound GPU restore.
			staged, gpu, err = broker.PrepareGPUStagedArtifactRestore(ctx, transactionID, publishedArtifact, nil, gpuContext)
			return staged, gpu, err
		}
		// Bound CPU restore.
		staged, err = broker.StagedArtifactRestore(ctx, transactionID, publishedArtifact, nil)
		return staged, nil, err
	}
	if usePageBrokerGPU {
		if direct {
			// Legacy GPU restore, direct from the filesystem artifact.
			gpu, err = broker.PrepareGPUDirectRestore(ctx, transactionID, artifactPath, gpuContext)
			return "", gpu, err
		}
		// Legacy GPU restore, staged through PageBroker.
		staged, gpu, err = broker.PrepareGPUStagedRestore(ctx, transactionID, artifactPath, gpuContext)
		return staged, gpu, err
	}
	if direct {
		// Legacy CPU restore, direct from the filesystem artifact.
		err = broker.DirectRestore(ctx, transactionID, artifactPath)
		return "", nil, err
	}
	// Legacy CPU restore, staged through PageBroker.
	staged, err = broker.StagedRestore(ctx, transactionID, artifactPath)
	return staged, nil, err
}

func remainingDuration(wall time.Duration, parts ...time.Duration) time.Duration {
	var sum time.Duration
	for _, part := range parts {
		sum += part
	}
	if wall <= sum {
		return 0
	}
	return wall - sum
}

func validateRestoredProcess(ctx context.Context, targetRoot string, restoredPID int, log logr.Logger) error {
	procRoot := filepath.Join(targetRoot, "proc")
	if err := snapshotruntime.ValidateProcessState(procRoot, restoredPID); err != nil {
		// Inside targetRoot/proc, snapshot-restore-proxy is PID 1, so require
		// PPid == 1 to guard against PID reuse before accepting a clean exit-0 zombie.
		// Multi-threaded workloads (e.g. PyTorch/CUDA) calling exit_group(0) briefly
		// present State: Z with num_threads > 1 while sibling threads finish kernel
		// teardown, so wait boundedly for num_threads to drain to 1.
		st, stErr := snapshotruntime.WaitProcCleanExitZero(ctx, procRoot, restoredPID, 1, 0)
		if stErr == nil && st.ExitedCleanlyZero() {
			log.Info("Restored process exited cleanly with exit code 0 before post-restore validation; treating as clean completion",
				"restored_pid", restoredPID,
				"state", st.State,
			)
			return nil
		}
		if errors.Is(stErr, os.ErrNotExist) || errors.Is(stErr, unix.ENOENT) || errors.Is(stErr, unix.ESRCH) {
			return fmt.Errorf("restored process failed post-restore validation: %w: %w", snapshotruntime.ErrRestoredProcGone, err)
		}
		restoreLogPath := filepath.Join(targetRoot, "var", "criu-work", criu.RestoreLogFilename)
		logging.LogProcessDiagnostics(procRoot, restoredPID, restoreLogPath, log)
		return fmt.Errorf("restored process failed post-restore validation: %w", err)
	}
	return nil
}

func alignRestoredWorkloadProc(ctx context.Context, placeholderHostPID int, targetRoot string, restoredPID int, log logr.Logger) error {
	hostProcPath := restoreHostProcPath
	if _, err := os.Stat(hostProcPath); os.IsNotExist(err) {
		return nil
	}
	if placeholderHostPID <= 0 || restoredPID <= 0 {
		return nil
	}
	verifyContainerCleanExitZero := containerExitZeroVerifierFromContext(ctx)
	workloadHostPID := 0
	if resolved, err := snapshotruntime.ResolveHostPIDs(hostProcPath, filepath.Join(targetRoot, "proc"), []int{restoredPID}); err == nil && len(resolved) == 1 {
		workloadHostPID = resolved[0]
	}
	if workloadHostPID == 0 {
		for _, candidate := range snapshotruntime.ProcessTreePIDs(placeholderHostPID) {
			if candidate == placeholderHostPID {
				continue
			}
			if d, err := snapshotruntime.ReadProcessDetails(hostProcPath, candidate); err == nil && d.ParentPID == placeholderHostPID {
				if d.InnermostPID == 1 {
					workloadHostPID = candidate
					break
				}
				if workloadHostPID == 0 {
					workloadHostPID = candidate
				}
			}
		}
	}
	if workloadHostPID <= 0 {
		if ok, source := snapshotruntime.VerifyRestoredProcCleanExitZero(
			ctx,
			filepath.Join(targetRoot, "proc"),
			restoredPID,
			1,
			verifyContainerCleanExitZero,
		); ok {
			log.Info("Restored workload exited cleanly with exit code 0 before /proc alignment host PID resolution; treating as clean completion",
				"restored_pid", restoredPID,
				"placeholder_host_pid", placeholderHostPID,
				"verification", source,
			)
			return nil
		}
		return fmt.Errorf("could not resolve host PID for restored workload PID %d under placeholder %d", restoredPID, placeholderHostPID)
	}
	return snapshotruntime.EnsureRestoredProcAlignedWithOptions(
		ctx,
		hostProcPath,
		workloadHostPID,
		restoreNSRestoreBinaryPath,
		snapshotruntime.EnsureRestoredProcAlignedOptions{
			AllowCleanExitZero:           true,
			ExpectedParentPID:            placeholderHostPID,
			VerifyContainerCleanExitZero: verifyContainerCleanExitZero,
		},
		log,
	)
}

func validateRestoreManifest(req RestoreRequest, manifest *types.CheckpointManifest) error {
	if manifest.Artifact.ContentUID != req.ContentUID || manifest.Artifact.ContainerName != req.ArtifactContainerName {
		return fmt.Errorf(
			"checkpoint manifest artifact %s/%s does not match requested artifact %s/%s",
			manifest.Artifact.ContentUID,
			manifest.Artifact.ContainerName,
			req.ContentUID,
			req.ArtifactContainerName,
		)
	}
	return nil
}

func validateCustomStorageRestore(req RestoreRequest, manifest *types.CheckpointManifest) error {
	if !manifest.CUDA.CustomStorage {
		return nil
	}
	if !req.CustomStorageAvailable {
		return fmt.Errorf("PageBroker does not support CustomStorage restore")
	}
	return nil
}

// lsmProfileFromSpec returns the security label the runtime gave the
// placeholder container, in CRIU's lsm_profile form, so the restored
// processes take the container's label, as runc does on its restores. A
// container without a label gets CRIU's "none".
func lsmProfileFromSpec(spec *specs.Spec) string {
	if spec == nil || spec.Process == nil {
		return criu.LSMProfileNone
	}
	if p := spec.Process.ApparmorProfile; p != "" && p != "unconfined" {
		return "apparmor:" + p
	}
	if spec.Process.SelinuxLabel != "" {
		return "selinux:" + spec.Process.SelinuxLabel
	}
	return criu.LSMProfileNone
}

const (
	containerNVIDIAPrefix = "/usr/local/nvidia"
	containerNVIDIALibDir = "/usr/local/nvidia/lib64"
	containerLibCUDARel   = "usr/local/nvidia/lib64/libcuda.so.1"
)

func isPodVolumeMountSource(src string) bool {
	s := strings.ToLower(strings.TrimSpace(src))
	if s == "" {
		return false
	}
	return strings.Contains(s, "/kubelet/pods/") ||
		strings.Contains(s, "kubernetes.io~") ||
		strings.Contains(s, "/kubelet/plugins/")
}

func isMountInfoReadOnly(info *mountinfo.Info) bool {
	if info == nil {
		return false
	}
	return slices.Contains(strings.Split(info.Options, ","), "ro") ||
		slices.Contains(strings.Split(info.VFSOptions, ","), "ro")
}

func isCoveringMountPoint(mp, target string) bool {
	cleanMP := filepath.Clean(mp)
	cleanTarget := filepath.Clean(target)
	if cleanMP == "/" {
		return true
	}
	return cleanTarget == cleanMP || strings.HasPrefix(cleanTarget, cleanMP+"/")
}

func inspectHostLibCUDAProvenance(
	hostProcRoot string,
	placeholderPID int,
	ociSpec *specs.Spec,
	hostDriverLibPath string,
) (string, error) {
	if placeholderPID <= 0 {
		return "", fmt.Errorf("invalid placeholder PID %d for host libcuda provenance check", placeholderPID)
	}
	hostPair, err := statRegularDevIno(hostDriverLibPath)
	if err != nil {
		return "", fmt.Errorf("stat host NVIDIA driver library %s: %w", hostDriverLibPath, err)
	}

	if ociSpec != nil {
		var coveringLibDir *specs.Mount
		coveringLibLen := -1
		var coveringPrefix *specs.Mount
		coveringPrefixLen := -1
		var ociSubmounts []specs.Mount

		for i := range ociSpec.Mounts {
			m := &ociSpec.Mounts[i]
			dest := filepath.Clean(strings.TrimSpace(m.Destination))
			if dest == "" || dest == "/" {
				continue
			}
			if isCoveringMountPoint(dest, containerNVIDIALibDir) {
				if len(dest) >= coveringLibLen {
					coveringLibDir = m
					coveringLibLen = len(dest)
				}
			} else if strings.HasPrefix(dest, containerNVIDIALibDir+"/") {
				ociSubmounts = append(ociSubmounts, *m)
			}
			if isCoveringMountPoint(dest, containerNVIDIAPrefix) {
				if len(dest) >= coveringPrefixLen {
					coveringPrefix = m
					coveringPrefixLen = len(dest)
				}
			}
		}

		validateOCIMount := func(m *specs.Mount) error {
			dest := filepath.Clean(strings.TrimSpace(m.Destination))
			if isPodVolumeMountSource(m.Source) {
				return fmt.Errorf("refusing CUDA restore: container mount %s is backed by untrusted pod volume %q", dest, m.Source)
			}
			if !slices.Contains(m.Options, "ro") {
				return fmt.Errorf("refusing CUDA restore: container mount %s is not read-only in OCI spec (%v)", dest, m.Options)
			}
			return nil
		}

		if coveringLibDir != nil {
			if err := validateOCIMount(coveringLibDir); err != nil {
				return "", err
			}
		}
		if coveringPrefix != nil && filepath.Clean(strings.TrimSpace(coveringPrefix.Destination)) == containerNVIDIAPrefix {
			if err := validateOCIMount(coveringPrefix); err != nil {
				return "", err
			}
		}
		for i := range ociSubmounts {
			if err := validateOCIMount(&ociSubmounts[i]); err != nil {
				return "", err
			}
		}
	}

	mountinfoPath := filepath.Join(hostProcRoot, strconv.Itoa(placeholderPID), "mountinfo")
	mf, err := os.Open(mountinfoPath)
	if err != nil {
		return "", fmt.Errorf("open placeholder mountinfo %s: %w", mountinfoPath, err)
	}
	defer mf.Close()

	infos, err := mountinfo.GetMountsFromReader(mf, nil)
	if err != nil {
		return "", fmt.Errorf("parse placeholder mountinfo %s: %w", mountinfoPath, err)
	}

	var covering *mountinfo.Info
	coveringLen := -1
	var submounts []*mountinfo.Info
	for _, info := range infos {
		if info == nil || info.Mountpoint == "" {
			continue
		}
		mp := filepath.Clean(info.Mountpoint)
		if isCoveringMountPoint(mp, containerNVIDIALibDir) {
			l := len(mp)
			if mp == "/" {
				l = 0
			}
			// Equal length prefers the later mountinfo entry (topmost overmount).
			if l >= coveringLen {
				covering = info
				coveringLen = l
			}
		} else if strings.HasPrefix(mp, containerNVIDIALibDir+"/") {
			submounts = append(submounts, info)
		}
	}

	if covering == nil {
		return "", fmt.Errorf("refusing CUDA restore: %s has no covering mount in %s", containerNVIDIALibDir, mountinfoPath)
	}
	coverMP := filepath.Clean(covering.Mountpoint)
	if coverMP != containerNVIDIAPrefix && coverMP != containerNVIDIALibDir {
		return "", fmt.Errorf("refusing CUDA restore: %s is backed by %q (fstype=%s) rather than a dedicated read-only host NVIDIA driver mount", containerNVIDIALibDir, coverMP, covering.FSType)
	}

	checkMount := func(m *mountinfo.Info, desc string) error {
		fsType := strings.ToLower(strings.TrimSpace(m.FSType))
		if fsType == "overlay" || fsType == "tmpfs" {
			return fmt.Errorf("refusing CUDA restore: %s (%s) uses untrusted filesystem %q", desc, m.Mountpoint, m.FSType)
		}
		if !isMountInfoReadOnly(m) {
			return fmt.Errorf("refusing CUDA restore: %s (%s) is mounted writable (options=%q)", desc, m.Mountpoint, m.Options)
		}
		if isPodVolumeMountSource(m.Root) || isPodVolumeMountSource(m.Source) {
			return fmt.Errorf("refusing CUDA restore: %s (%s) is shadowed by pod volume (root=%q source=%q)", desc, m.Mountpoint, m.Root, m.Source)
		}
		return nil
	}
	if err := checkMount(covering, "NVIDIA library directory"); err != nil {
		return "", err
	}
	for _, sub := range submounts {
		if err := checkMount(sub, "NVIDIA library submount"); err != nil {
			return "", err
		}
	}

	targetRoot := filepath.Join(hostProcRoot, strconv.Itoa(placeholderPID), "root")
	containerPair, err := statRegularDevInoInRoot(targetRoot, containerLibCUDARel)
	if err != nil {
		return "", fmt.Errorf("refusing CUDA restore: inspect %s inside placeholder root: %w", hostLibCUDAPath, err)
	}
	if containerPair != hostPair {
		return "", fmt.Errorf(
			"refusing CUDA restore: placeholder %s (dev=%d ino=%d) does not match host NVIDIA driver %s (dev=%d ino=%d)",
			hostLibCUDAPath, containerPair.dev, containerPair.ino,
			hostDriverLibPath, hostPair.dev, hostPair.ino,
		)
	}
	return formatDevIno(hostPair), nil
}

func statRegularDevInoInRoot(rootDir, relPath string) (devInoPair, error) {
	root, err := os.OpenRoot(rootDir)
	if err != nil {
		return devInoPair{}, err
	}
	defer root.Close()
	rootFile, err := root.Open(".")
	if err != nil {
		return devInoPair{}, err
	}
	defer rootFile.Close()

	fd, err := unix.Openat2(int(rootFile.Fd()), relPath, &unix.OpenHow{
		Flags:   unix.O_RDONLY | unix.O_NONBLOCK | unix.O_CLOEXEC,
		Resolve: unix.RESOLVE_IN_ROOT | unix.RESOLVE_NO_MAGICLINKS,
	})
	if err != nil {
		return devInoPair{}, err
	}
	defer unix.Close(fd)

	var st unix.Stat_t
	if err := unix.Fstat(fd, &st); err != nil {
		return devInoPair{}, err
	}
	if st.Mode&unix.S_IFMT != unix.S_IFREG {
		return devInoPair{}, fmt.Errorf("%s is not a regular file (mode=%#o)", relPath, st.Mode)
	}
	return devInoPair{dev: uint64(st.Dev), ino: st.Ino}, nil
}

// readInitCmdline returns the command line of the container's PID 1, given
// its host PID. Tests replace it.
var readInitCmdline = func(pid int) (string, error) {
	details, err := snapshotruntime.ReadProcessDetails(snapshotruntime.HostProcPath, pid)
	if err != nil {
		return "", err
	}
	return details.Cmdline, nil
}

// checkRestoreProxy refuses a container whose PID 1 is not the restore proxy.
// The agent's NRI plugin makes the proxy PID 1 when the container is created.
// Without the proxy, nothing in the container waits for the restore, and the
// container does not end when the restored workload does.
func checkRestoreProxy(pid int) error {
	cmdline, err := readInitCmdline(pid)
	if err != nil {
		return fmt.Errorf("read the command of the container's PID 1: %w", err)
	}
	if cmdline != podcontract.RestoreProxyPath {
		return fmt.Errorf("the container's PID 1 is %q, not %s: the agent's NRI plugin did not set up this container; check that NRI is enabled in the container runtime",
			cmdline, podcontract.RestoreProxyPath)
	}
	return nil
}

func inspectRestore(
	ctx context.Context,
	rt snapshotruntime.Runtime,
	log logr.Logger,
	req RestoreRequest,
	manifest *types.CheckpointManifest,
) (*types.RestoreContainerSnapshot, time.Duration, error) {
	var (
		placeholderPID int
		ociSpec        *specs.Spec
		err            error
	)
	if req.ContainerID != "" {
		placeholderPID, ociSpec, err = rt.ResolveContainer(ctx, req.ContainerID)
	} else {
		placeholderPID, ociSpec, err = rt.ResolveContainerByPod(ctx, req.PodName, req.PodNamespace, req.DestinationContainerName)
	}
	if err != nil {
		return nil, 0, fmt.Errorf("failed to resolve placeholder container: %w", err)
	}
	log.V(1).Info("Resolved placeholder container", "pid", placeholderPID)
	if !req.WithoutProxy {
		if err := checkRestoreProxy(placeholderPID); err != nil {
			return nil, 0, err
		}
	}

	// Read only for the image-digest check, which treats a blank value as
	// unknown, so neither a skipped gate nor a runtime that cannot answer is
	// worth failing a restore over.
	targetImageID := ""
	if !req.SkipCompatCheck && manifest.K8s.ImageID != "" {
		if req.ContainerID == "" {
			log.Info("No container ID for this restore; not comparing the runtime image ID")
		} else {
			targetImageID, err = rt.ResolveContainerImageID(ctx, req.ContainerID)
			if err != nil {
				log.Error(err, "Failed to resolve the placeholder image ID; not comparing it",
					"containerID", req.ContainerID)
				targetImageID = ""
			}
		}
	}

	cgroupRoot, err := snapshotruntime.ResolveCgroupRootFromHostPID(placeholderPID)
	if err != nil {
		log.Error(err, "Failed to resolve placeholder cgroup root; proceeding without explicit cgroup remap")
		cgroupRoot = ""
	}

	targetRoot := fmt.Sprintf("%s/%d/root", snapshotruntime.HostProcPath, placeholderPID)
	lsmProfile := lsmProfileFromSpec(ociSpec)

	var (
		targetGPUs            compat.GPUInfo
		targetGPUUUIDs        []string
		expectedLibCUDADevIno string
		discoverDuration      time.Duration
	)
	var ociEnv []string
	if ociSpec != nil && ociSpec.Process != nil {
		ociEnv = ociSpec.Process.Env
	}

	if !manifest.CUDA.IsEmpty() {
		if len(manifest.CUDA.SourceGPUUUIDs) == 0 {
			return nil, 0, fmt.Errorf("missing source GPU UUIDs in checkpoint manifest")
		}
		if err := refuseMIGRestoreFunc(ctx, log, placeholderPID, req.SkipCompatCheck); err != nil {
			return nil, 0, err
		}
		expectedLibCUDADevIno, err = verifyHostLibCUDAProvenanceFunc(snapshotruntime.HostProcPath, placeholderPID, ociSpec, agentDriverLibCUDAPath)
		if err != nil {
			return nil, 0, err
		}
		discoverStart := time.Now()
		targetGPUs, err = discoverRestoreGPUsFunc(ctx, req.Clientset, req.PodName, req.PodNamespace,
			req.DestinationContainerName, snapshotruntime.HostProcPath, placeholderPID, ociEnv, log)
		discoverDuration = time.Since(discoverStart)
		if err != nil {
			return nil, 0, fmt.Errorf("failed to get target GPU UUIDs: %w", err)
		}
		targetGPUUUIDs = cuda.GPUUUIDs(targetGPUs)
	}

	deviceMapStart := time.Now()
	cudaDeviceMap, gpuMountAliases, err := prepareGPUMappingWithTopology(
		log, manifest, targetGPUs, targetGPUUUIDs,
		func() (map[string]string, error) {
			return resolveRestoreDevicePathsFunc(snapshotruntime.HostProcPath, placeholderPID, targetGPUUUIDs)
		},
	)
	if err != nil {
		return nil, 0, err
	}
	deviceMapDuration := time.Since(deviceMapStart)

	if err := inspectCompatibility(log, manifest, targetGPUs, gpuMountAliases, targetRoot, targetImageID, req.SkipCompatCheck); err != nil {
		return nil, 0, err
	}
	// Even when policy checks are skipped, CUDA requires one target per source.
	if len(targetGPUUUIDs) != len(manifest.CUDA.SourceGPUUUIDs) {
		return nil, 0, fmt.Errorf("source and target GPU counts differ")
	}

	verifiedEmptyDirs, emptyDirErr := snapshotruntime.DiscoverRestoreVerifiedEmptyDirs(
		targetRoot,
		ociSpec,
		req.PodEmptyDirMounts,
		manifest.Overlay,
	)
	if emptyDirErr != nil {
		return nil, 0, fmt.Errorf("discover verified replacement emptyDir mounts: %w", emptyDirErr)
	}

	return &types.RestoreContainerSnapshot{
		TargetGPUUUIDs:         targetGPUUUIDs,
		PlaceholderPID:         placeholderPID,
		TargetRoot:             targetRoot,
		CgroupRoot:             cgroupRoot,
		LSMProfile:             lsmProfile,
		CUDADeviceMap:          cudaDeviceMap,
		GPUMountAliases:        gpuMountAliases,
		ExpectedLibCUDADevIno:  expectedLibCUDADevIno,
		VerifiedEmptyDirMounts: verifiedEmptyDirs,
	}, discoverDuration + deviceMapDuration, nil
}

// existingMountPaths reports which recorded mount destinations resolve inside
// the placeholder's rootfs. Only what the checkpoint recorded is looked up, so a
// gate on this path costs one stat per volume the checkpoint actually used.
//
// Only a path that is definitely absent is left out. Any other stat failure is
// this agent failing to look rather than the pod missing a volume, and reporting
// it as missing would refuse a restore that would have worked.
func existingMountPaths(targetRoot string, destinations []string, aliases map[string]string) []string {
	existing := make([]string, 0, len(destinations))
	for _, destination := range destinations {
		path := destination
		if alias, ok := aliases[path]; ok {
			path = alias
		}
		if _, err := os.Stat(filepath.Join(targetRoot, path)); !os.IsNotExist(err) {
			existing = append(existing, destination)
		}
	}
	return existing
}

// nsRestoreTerminationWaitDelay bounds how long execNSRestore waits after
// cancelling nsrestore before escalating to SIGKILL on its process group and
// closing inherited I/O pipes. Variable so unit tests can exercise escalation
// without waiting 10 seconds.
var nsRestoreTerminationWaitDelay = 10 * time.Second

// nsRestoreBinaryPath locates the static nsrestore binary launched inside
// hibernaut-agent's private mount namespace via criu-agent-nsenter.
var nsRestoreBinaryPath = filepath.Join(nsmount.SnapshotBinSrc, "nsrestore")

// criuAgentNsenterBinaryPath locates the static criu-agent-nsenter helper.
// Variable so unit tests can exercise execNSRestore.
var criuAgentNsenterBinaryPath = snapshotruntime.DefaultCRIUAgentNsenterPath

// nsRestoreHostProcPath locates the host /proc directory opened for GPU
// CustomStorage restores. Variable so unit tests can exercise execNSRestore.
var nsRestoreHostProcPath = snapshotruntime.HostProcPath

// nsRestoreHostCgroupPath locates the host /sys/fs/cgroup directory passed to
// nsrestore for container-scoped cgroup.kill and cgroup.freeze enforcement.
var nsRestoreHostCgroupPath = snapshotruntime.HostCgroupPath

type stuckRestoreError struct {
	cause error
}

func (e *stuckRestoreError) Error() string {
	return fmt.Sprintf("stuck restore process required forced termination: %s", e.cause)
}

func (e *stuckRestoreError) Unwrap() error { return e.cause }

// IsStuckRestoreError reports whether err came from an nsrestore invocation
// that ignored graceful SIGTERM cancellation and had to be escalated to SIGKILL
// (or abandoned after WaitDelay because a descendant held pipes open in D-state).
func IsStuckRestoreError(err error) bool {
	var stuck *stuckRestoreError
	return errors.As(err, &stuck)
}

var nsRestoreAllowedEnvKeys = []string{
	"SNAPSHOT_LOG_LEVEL",
	"HIBERNAUT_CUDA_CHECKPOINT_CONCURRENCY",
	"HIBERNAUT_QUIESCE_TIMEOUT_MS",
	"SNAPSHOT_CARRIER_TIMEOUT_SECONDS",
	"CRIU_LIBS_DIR",
	cuda.JobFileEnv,
}

func scrubbedNSRestoreEnv() []string {
	env := make([]string, 0, 1+len(nsRestoreAllowedEnvKeys))
	env = append(env, "PATH=/usr/local/bin:/snapshot-binaries:/usr/sbin:/usr/bin:/sbin:/bin")
	for _, key := range nsRestoreAllowedEnvKeys {
		if val, ok := os.LookupEnv(key); ok && val != "" {
			env = append(env, key+"="+val)
		}
	}
	return env
}

func execNSRestore(ctx context.Context, log logr.Logger, req RestoreRequest, snap *types.RestoreContainerSnapshot, mp nsmount.MountPoint, checkpointPath string, gpu *pagebroker.CustomStorageExecution) (*RestoreInNamespaceResult, error) {
	var pinnedMountNS *os.File
	if mp != nil {
		pinnedMountNS = mp.NsFd()
	}
	var placeholderMntNS *os.File
	if pinnedMountNS != nil {
		if dupFD, dupErr := unix.Dup(int(pinnedMountNS.Fd())); dupErr == nil {
			unix.CloseOnExec(dupFD)
			placeholderMntNS = os.NewFile(uintptr(dupFD), "placeholder-mntns")
			defer placeholderMntNS.Close()
		}
	} else if f, mErr := os.Open(filepath.Join(nsRestoreHostProcPath, strconv.Itoa(snap.PlaceholderPID), "ns", "mnt")); mErr == nil {
		placeholderMntNS = f
		defer placeholderMntNS.Close()
	}
	cmd, stagingMntNsFD, closeFiles, err := snapshotruntime.CommandAgentRootedInNamespaces(
		ctx,
		nsRestoreHostProcPath,
		snap.PlaceholderPID,
		pinnedMountNS,
		criuAgentNsenterBinaryPath,
		nsRestoreBinaryPath,
	)
	if err != nil {
		return nil, err
	}
	defer closeFiles()
	cmd.Env = scrubbedNSRestoreEnv()
	args := []string{
		"--checkpoint-path", checkpointPath,
		"--bundle-dir", nsmount.SnapshotBinSrc,
		"--staging-mntns-fd", strconv.Itoa(stagingMntNsFD),
	}
	if placeholderMntNS != nil {
		args = append(args, "--placeholder-mntns-fd", strconv.Itoa(firstExtraFileDescriptor+len(cmd.ExtraFiles)))
		cmd.ExtraFiles = append(cmd.ExtraFiles, placeholderMntNS)
	}

	if snap.ExpectedLibCUDADevIno != "" {
		args = append(args, "--expected-libcuda-dev-ino", snap.ExpectedLibCUDADevIno)
	}
	if snap.CUDADeviceMap != "" {
		args = append(args, "--cuda-device-map", snap.CUDADeviceMap)
	}
	if len(snap.GPUMountAliases) > 0 {
		paths, err := json.Marshal(snap.GPUMountAliases)
		if err != nil {
			return nil, err
		}
		args = append(args, "--gpu-mount-aliases", string(paths))
	}
	if snap.VerifiedEmptyDirMounts != nil {
		verifiedJSON, err := json.Marshal(snap.VerifiedEmptyDirMounts)
		if err != nil {
			return nil, err
		}
		args = append(args, "--verified-emptydir-mounts", string(verifiedJSON))
	}
	if snap.CgroupRoot != "" {
		args = append(args, "--cgroup-root", snap.CgroupRoot)
		if hostCgFile, cgErr := os.Open(nsRestoreHostCgroupPath); cgErr == nil {
			defer hostCgFile.Close()
			args = append(args, "--host-cgroup-fd", strconv.Itoa(firstExtraFileDescriptor+len(cmd.ExtraFiles)))
			cmd.ExtraFiles = append(cmd.ExtraFiles, hostCgFile)
		} else if !errors.Is(cgErr, os.ErrNotExist) {
			log.Error(cgErr, "Failed to open host cgroup directory for nsrestore", "path", nsRestoreHostCgroupPath)
		}
	}
	if snap.LSMProfile != "" {
		args = append(args, "--lsm-profile", snap.LSMProfile)
	}
	if req.TargetPodIP != "" {
		args = append(args, "--target-pod-ip", req.TargetPodIP)
	}
	if len(req.TargetPodIPs) > 0 {
		args = append(args, "--target-pod-ips", strings.Join(req.TargetPodIPs, ","))
	}
	if req.AutoDedup {
		args = append(args, "--auto-dedup")
	}
	if req.DeferredResume {
		args = append(args, "--deferred-resume")
	}

	cmd.Args = append(cmd.Args, args...)
	didEscalate := func() bool { return false }
	stopEscalation := func() {}
	if gpu != nil {
		hostProc, err := os.Open(nsRestoreHostProcPath)
		if err != nil {
			return nil, fmt.Errorf("open host proc for GPU PID resolution: %w", err)
		}
		defer hostProc.Close()
		closeGPUFiles, err := addCustomStorageFiles(ctx, cmd, gpu, hostProc)
		if err != nil {
			return nil, err
		}
		defer closeGPUFiles()
		didEscalate, stopEscalation = snapshotruntime.SetCooperativeProcessGroupCancellation(
			cmd,
			cmd.Cancel,
			nsRestoreTerminationWaitDelay,
		)
		defer stopEscalation()
	} else {
		didEscalate, stopEscalation = snapshotruntime.SetGracefulProcessGroupCancellation(cmd, nsRestoreTerminationWaitDelay)
		defer stopEscalation()
	}
	log.V(1).Info("Executing criu-agent-nsenter + nsrestore", "cmd", cmd.String())

	manifest := restoreManifestFromContext(ctx)
	if manifest == nil && checkpointPath != "" {
		if m, mErr := types.ReadManifest(checkpointPath); mErr == nil {
			manifest = m
		}
	}
	needsHostCUDAIPC := req.BeforeCUDARestore != nil ||
		(manifest != nil && !manifest.CUDA.IsEmpty() && !manifest.CUDA.CustomStorage)

	output := newNSRestoreOutput(os.Stderr)
	output.Attach(cmd)
	if needsHostCUDAIPC {
		hostIPC, err := attachHostCUDARestoreIPC(ctx, log, cmd, req, snap, checkpointPath)
		if err != nil {
			return nil, err
		}
		defer hostIPC.Finish()
		if err := cmd.Start(); err != nil {
			hostIPC.CloseChildFDs()
			stopEscalation()
			return nil, output.failure(err, ctx.Err())
		}
		hostIPC.CloseChildFDs()
		err = cmd.Wait()
		hostIPC.Finish()
		hostErr := hostIPC.Err()
		if err != nil {
			stopEscalation()
			failErr := output.failure(err, ctx.Err())
			if hostErr != nil {
				failErr = combineNSRestoreAndHostCUDAError(failErr, hostErr)
			}
			if didEscalate() || errors.Is(err, exec.ErrWaitDelay) {
				return nil, &stuckRestoreError{cause: failErr}
			}
			return nil, failErr
		}
		if hostErr != nil {
			stopEscalation()
			return nil, hostErr
		}
		return output.result()
	}
	if err := cmd.Run(); err != nil {
		stopEscalation()
		failErr := output.failure(err, ctx.Err())
		if didEscalate() || errors.Is(err, exec.ErrWaitDelay) {
			return nil, &stuckRestoreError{cause: failErr}
		}
		return nil, failErr
	}
	return output.result()
}

type nsRestoreWithHostCauseError struct {
	msg   string
	cause error
	inner error
}

func (e *nsRestoreWithHostCauseError) Error() string   { return e.msg }
func (e *nsRestoreWithHostCauseError) Unwrap() []error { return []error{e.cause, e.inner} }

func combineNSRestoreAndHostCUDAError(failErr, hostErr error) error {
	if hostErr == nil {
		return failErr
	}
	if failErr == nil {
		return hostErr
	}
	if strings.Contains(failErr.Error(), hostErr.Error()) {
		return &nsRestoreWithHostCauseError{
			msg:   failErr.Error(),
			cause: hostErr,
			inner: failErr,
		}
	}
	return fmt.Errorf("%w (%w)", hostErr, failErr)
}

type hostCUDARestoreIPC struct {
	closeChildFDs func()
	finish        func()
	hostErr       func() error
}

func (h *hostCUDARestoreIPC) CloseChildFDs() {
	if h != nil && h.closeChildFDs != nil {
		h.closeChildFDs()
	}
}

func (h *hostCUDARestoreIPC) Finish() {
	if h != nil && h.finish != nil {
		h.finish()
	}
}

func (h *hostCUDARestoreIPC) Err() error {
	if h == nil || h.hostErr == nil {
		return nil
	}
	return h.hostErr()
}

func attachCUDAPhaseHookFiles(ctx context.Context, cmd *exec.Cmd, beforeCUDA func(context.Context) func()) (closeChildFDs func(), finish func(), err error) {
	ipc, err := attachHostCUDARestoreIPC(ctx, logr.Discard(), cmd, RestoreRequest{BeforeCUDARestore: beforeCUDA}, nil, "")
	if err != nil {
		return nil, nil, err
	}
	return ipc.CloseChildFDs, ipc.Finish, nil
}

func validateResolvedHostPIDs(resolved []int, expectedCount int) error {
	if len(resolved) != expectedCount {
		return fmt.Errorf("resolved %d host PIDs, expected %d", len(resolved), expectedCount)
	}
	selfPID := os.Getpid()
	for _, pid := range resolved {
		if pid <= 1 || pid == selfPID {
			return fmt.Errorf("invalid resolved host PID %d", pid)
		}
	}
	return nil
}

func attachHostCUDARestoreIPC(
	ctx context.Context,
	log logr.Logger,
	cmd *exec.Cmd,
	req RestoreRequest,
	snap *types.RestoreContainerSnapshot,
	hostCheckpointPath string,
) (*hostCUDARestoreIPC, error) {
	notifyRead, notifyWrite, err := os.Pipe()
	if err != nil {
		return nil, fmt.Errorf("create nsrestore CUDA notify pipe: %w", err)
	}
	ackRead, ackWrite, err := os.Pipe()
	if err != nil {
		_ = notifyRead.Close()
		_ = notifyWrite.Close()
		return nil, fmt.Errorf("create nsrestore CUDA ack pipe: %w", err)
	}
	cmd.Args = append(cmd.Args,
		"--cuda-phase-notify-fd", strconv.Itoa(firstExtraFileDescriptor+len(cmd.ExtraFiles)),
		"--cuda-phase-ack-fd", strconv.Itoa(firstExtraFileDescriptor+len(cmd.ExtraFiles)+1),
	)
	cmd.ExtraFiles = append(cmd.ExtraFiles, notifyWrite, ackRead)

	var childCloseOnce sync.Once
	closeChild := func() {
		childCloseOnce.Do(func() {
			_ = notifyWrite.Close()
			_ = ackRead.Close()
		})
	}

	var (
		stateMu          sync.Mutex
		releaseBefore    func()
		releaseQuiesced  func()
		cleanupJobFile   func()
		hostRestorePIDs  []int
		hostWakePIDs     []int
		cleanReleaseSeen bool
		hostCUDAErr      error

		beforeOnce   sync.Once
		quiescedOnce sync.Once
		jobOnce      sync.Once
		killOnce     sync.Once
	)

	recordHostCUDAErr := func(e error) {
		if e == nil {
			return
		}
		stateMu.Lock()
		if hostCUDAErr == nil {
			hostCUDAErr = e
		}
		stateMu.Unlock()
	}
	getHostCUDAErr := func() error {
		stateMu.Lock()
		defer stateMu.Unlock()
		return hostCUDAErr
	}

	invokeCleanupJobFile := func() {
		jobOnce.Do(func() {
			stateMu.Lock()
			fn := cleanupJobFile
			stateMu.Unlock()
			if fn != nil {
				fn()
			}
		})
	}
	invokeReleaseBefore := func() {
		beforeOnce.Do(func() {
			stateMu.Lock()
			fn := releaseBefore
			stateMu.Unlock()
			if fn != nil {
				fn()
			}
		})
	}
	killHostRestoredTasksBeforeUnquiesce := func() {
		killOnce.Do(func() {
			stateMu.Lock()
			rPIDs := slices.Clone(hostRestorePIDs)
			wPIDs := slices.Clone(hostWakePIDs)
			stateMu.Unlock()
			if snap != nil && strings.TrimSpace(snap.CgroupRoot) != "" {
				if kErr := killHostContainerCgroupFunc(nsRestoreHostCgroupPath, snap.CgroupRoot); kErr != nil {
					log.Error(kErr, "Failed to write container leaf cgroup.kill before releasing quiesced CUDA threads", "cgroup_root", snap.CgroupRoot)
				}
			}
			for _, pid := range wPIDs {
				killRestoreHostPIDFunc(pid)
			}
			for _, pid := range rPIDs {
				killRestoreHostPIDFunc(pid)
			}
		})
	}
	invokeReleaseQuiesced := func() {
		quiescedOnce.Do(func() {
			stateMu.Lock()
			fn := releaseQuiesced
			cleanOK := cleanReleaseSeen
			stateMu.Unlock()
			if fn != nil {
				if !cleanOK {
					// Critical safety invariant: never release ptrace-quiesced
					// application threads on a failed or aborted RestoreCuInterpose
					// until leaf cgroup.kill and host SIGKILL have completed.
					killHostRestoredTasksBeforeUnquiesce()
				} else if req.DeferredResume {
					stateMu.Lock()
					rPIDs := slices.Clone(hostRestorePIDs)
					wPIDs := slices.Clone(hostWakePIDs)
					stateMu.Unlock()
					stopHostRestoredTasksFunc(rPIDs, wPIDs)
				}
				fn()
			}
		})
	}

	sendAck := func(resp cudaPhaseIPCResponse) {
		_ = json.NewEncoder(ackWrite).Encode(resp)
	}

	watcherDone := make(chan struct{})
	go func() {
		defer close(watcherDone)
		defer invokeCleanupJobFile()

		reader := bufio.NewReader(notifyRead)
		firstByte, peekErr := reader.Peek(1)
		if peekErr != nil || len(firstByte) == 0 {
			return
		}

		// Preserve single-byte S/K/E compatibility for legacy phase-hook tests.
		if firstByte[0] == 'S' {
			_, _ = reader.ReadByte()
			if req.BeforeCUDARestore != nil {
				fn := req.BeforeCUDARestore(ctx)
				stateMu.Lock()
				releaseBefore = fn
				stateMu.Unlock()
			}
			_, _ = ackWrite.Write([]byte{'K'})
			_, _ = reader.ReadByte()
			invokeReleaseBefore()
			return
		}

		dec := json.NewDecoder(reader)
		var ipcReq cudaPhaseIPCRequest
		if err := dec.Decode(&ipcReq); err != nil {
			return
		}

		switch ipcReq.Op {
		case cudaPhaseOpBeforeCUDA:
			if req.BeforeCUDARestore != nil {
				fn := req.BeforeCUDARestore(ctx)
				stateMu.Lock()
				releaseBefore = fn
				stateMu.Unlock()
			}
			sendAck(cudaPhaseIPCResponse{OK: true})
			var relMsg cudaPhaseIPCRequest
			_ = dec.Decode(&relMsg)
			invokeReleaseBefore()
			sendAck(cudaPhaseIPCResponse{OK: true})

		case cudaPhaseOpRestore:
			if snap == nil || strings.TrimSpace(snap.TargetRoot) == "" {
				hErr := errors.New("missing container snapshot for host CUDA restore")
				recordHostCUDAErr(hErr)
				sendAck(cudaPhaseIPCResponse{OK: false, Error: hErr.Error()})
				return
			}
			if len(ipcReq.RestorePIDs) == 0 {
				hErr := errors.New("empty restore_pids in host CUDA restore request")
				recordHostCUDAErr(hErr)
				sendAck(cudaPhaseIPCResponse{OK: false, Error: hErr.Error()})
				return
			}

			containerProc := filepath.Join(snap.TargetRoot, "proc")
			resolvedRestorePIDs, rErr := resolveHostPIDsForCUDAFunc(nsRestoreHostProcPath, containerProc, ipcReq.RestorePIDs)
			if rErr != nil {
				hErr := fmt.Errorf("resolve restored CUDA host PIDs: %w", rErr)
				recordHostCUDAErr(hErr)
				sendAck(cudaPhaseIPCResponse{OK: false, Error: hErr.Error()})
				return
			}
			if vErr := validateResolvedHostPIDs(resolvedRestorePIDs, len(ipcReq.RestorePIDs)); vErr != nil {
				hErr := fmt.Errorf("invalid restored CUDA host PIDs: %w", vErr)
				recordHostCUDAErr(hErr)
				sendAck(cudaPhaseIPCResponse{OK: false, Error: hErr.Error()})
				return
			}

			resolvedWakePIDs := slices.Clone(resolvedRestorePIDs)
			if !req.DeferredResume && ipcReq.UsesCoordinator && len(ipcReq.StoppedSubtreePIDs) > 0 {
				wPIDs, wErr := resolveHostPIDsForCUDAFunc(nsRestoreHostProcPath, containerProc, ipcReq.StoppedSubtreePIDs)
				if wErr != nil {
					hErr := fmt.Errorf("resolve stopped subtree host PIDs: %w", wErr)
					recordHostCUDAErr(hErr)
					sendAck(cudaPhaseIPCResponse{OK: false, Error: hErr.Error()})
					return
				}
				if vErr := validateResolvedHostPIDs(wPIDs, len(ipcReq.StoppedSubtreePIDs)); vErr != nil {
					hErr := fmt.Errorf("invalid stopped subtree host PIDs: %w", vErr)
					recordHostCUDAErr(hErr)
					sendAck(cudaPhaseIPCResponse{OK: false, Error: hErr.Error()})
					return
				}
				resolvedWakePIDs = wPIDs
			}

			stateMu.Lock()
			hostRestorePIDs = resolvedRestorePIDs
			hostWakePIDs = resolvedWakePIDs
			stateMu.Unlock()

			if req.BeforeCUDARestore != nil {
				fn := req.BeforeCUDARestore(ctx)
				stateMu.Lock()
				releaseBefore = fn
				stateMu.Unlock()
			}

			wantCUDA, pErr := parseExpectedDevIno(snap.ExpectedLibCUDADevIno)
			if pErr != nil {
				hErr := fmt.Errorf("invalid ExpectedLibCUDADevIno on host: %w", pErr)
				recordHostCUDAErr(hErr)
				killHostRestoredTasksBeforeUnquiesce()
				invokeReleaseBefore()
				sendAck(cudaPhaseIPCResponse{OK: false, Error: hErr.Error()})
				return
			}
			gotCUDA, sErr := statRegularDevIno(agentDriverLibCUDAPath)
			if sErr != nil {
				hErr := fmt.Errorf("stat agent libcuda.so.1 (%s): %w", agentDriverLibCUDAPath, sErr)
				recordHostCUDAErr(hErr)
				killHostRestoredTasksBeforeUnquiesce()
				invokeReleaseBefore()
				sendAck(cudaPhaseIPCResponse{OK: false, Error: hErr.Error()})
				return
			}
			if gotCUDA != wantCUDA {
				hErr := fmt.Errorf("agent libcuda.so.1 (%s) changed (dev, ino): got (%d, %d), want (%d, %d)", agentDriverLibCUDAPath, gotCUDA.dev, gotCUDA.ino, wantCUDA.dev, wantCUDA.ino)
				recordHostCUDAErr(hErr)
				killHostRestoredTasksBeforeUnquiesce()
				invokeReleaseBefore()
				sendAck(cudaPhaseIPCResponse{OK: false, Error: hErr.Error()})
				return
			}

			cudaCtx := ctx
			if hostCheckpointPath != "" {
				stagedJob, jErr := cuda.JobFileFromCheckpoint(hostCheckpointPath)
				if jErr != nil {
					recordHostCUDAErr(jErr)
					killHostRestoredTasksBeforeUnquiesce()
					invokeReleaseBefore()
					sendAck(cudaPhaseIPCResponse{OK: false, Error: jErr.Error()})
					return
				}
				if stagedJob != "" {
					workingJob, cleanJob, cErr := cuda.PrepareHostRestoreJobFile(stagedJob)
					if cErr != nil {
						recordHostCUDAErr(cErr)
						killHostRestoredTasksBeforeUnquiesce()
						invokeReleaseBefore()
						sendAck(cudaPhaseIPCResponse{OK: false, Error: cErr.Error()})
						return
					}
					stateMu.Lock()
					cleanupJobFile = cleanJob
					stateMu.Unlock()
					cudaCtx = cuda.WithJobFile(ctx, workingJob)
				}
			}

			quiesceCtx := cudaCtx
			if ipcReq.UsesCoordinator {
				if hostCheckpointPath != "" {
					if workerTIDs, ok := cuda.ReadCheckpointCuInterposeWorkerTIDs(hostCheckpointPath); ok {
						quiesceCtx = cuda.WithVerifiedCuInterposeWorkerTIDs(cudaCtx, workerTIDs)
					}
				}
			} else {
				quiesceCtx = cuda.WithVerifiedCuInterposeWorkerTIDs(cudaCtx, map[int]map[int]bool{})
			}

			cudaStart := time.Now()
			relQuiesced, qErr := quiesceHostCUDAProcessTreeFunc(quiesceCtx, resolvedRestorePIDs, resolvedWakePIDs, hostCUDAHelperBinaryPath, log)
			if qErr != nil {
				hErr := fmt.Errorf("quiesce restored CUDA process tree on host: %w", qErr)
				recordHostCUDAErr(hErr)
				killHostRestoredTasksBeforeUnquiesce()
				invokeReleaseBefore()
				sendAck(cudaPhaseIPCResponse{OK: false, Error: hErr.Error()})
				return
			}
			stateMu.Lock()
			releaseQuiesced = relQuiesced
			stateMu.Unlock()

			if _, uErr := restoreAndUnlockHostCUDAFunc(cudaCtx, resolvedRestorePIDs, snap.CUDADeviceMap, hostCUDAHelperBinaryPath, log); uErr != nil {
				// Record the host CUDA error before invoking cgroup.kill: nsrestore runs
				// inside the container leaf cgroup and may be SIGKILLed (exit 137) before
				// reading sendAck, so execNSRestore surfaces this root cause directly.
				recordHostCUDAErr(fmt.Errorf("CUDA restore failed: %w", uErr))
				invokeReleaseQuiesced()
				invokeReleaseBefore()
				sendAck(cudaPhaseIPCResponse{OK: false, Error: uErr.Error()})
				return
			}
			cudaDur := time.Since(cudaStart)
			sendAck(cudaPhaseIPCResponse{OK: true, CUDADurationNs: cudaDur.Nanoseconds()})

			var relMsg cudaPhaseIPCRequest
			if dErr := dec.Decode(&relMsg); dErr == nil && relMsg.Op == cudaPhaseOpRelease && relMsg.OK {
				stateMu.Lock()
				cleanReleaseSeen = true
				stateMu.Unlock()
			}
			invokeReleaseQuiesced()
			invokeReleaseBefore()
			sendAck(cudaPhaseIPCResponse{OK: true})

		default:
			hErr := fmt.Errorf("unknown CUDA phase IPC op %q", ipcReq.Op)
			recordHostCUDAErr(hErr)
			sendAck(cudaPhaseIPCResponse{OK: false, Error: hErr.Error()})
		}
	}()

	var finishOnce sync.Once
	finishFn := func() {
		finishOnce.Do(func() {
			closeChild()
			waitTimer := time.NewTimer(5 * time.Second)
			select {
			case <-watcherDone:
				if !waitTimer.Stop() {
					select {
					case <-waitTimer.C:
					default:
					}
				}
			case <-ctx.Done():
				if !waitTimer.Stop() {
					select {
					case <-waitTimer.C:
					default:
					}
				}
			case <-waitTimer.C:
			}
			_ = notifyRead.Close()
			_ = ackWrite.Close()
			<-watcherDone
			invokeReleaseQuiesced()
			invokeReleaseBefore()
			invokeCleanupJobFile()
		})
	}
	return &hostCUDARestoreIPC{
		closeChildFDs: closeChild,
		finish:        finishFn,
		hostErr:       getHostCUDAErr,
	}, nil
}

const firstExtraFileDescriptor = 3

func addCustomStorageFiles(ctx context.Context, cmd *exec.Cmd, execution *pagebroker.CustomStorageExecution, hostProc *os.File) (func(), error) {
	gpuContext, err := json.Marshal(execution.GPUContext)
	if err != nil {
		return nil, fmt.Errorf("encode GPU context: %w", err)
	}
	cancelRead, cancelWrite, err := os.Pipe()
	if err != nil {
		return nil, fmt.Errorf("create nsrestore cancellation pipe: %w", err)
	}
	// nsenter forks for PID namespace entry. Keep cancellation active even if
	// its wrapper exits while nsrestore still holds the stdout pipe open.
	stopCancel := context.AfterFunc(ctx, func() { _ = cancelWrite.Close() })
	cmd.Cancel = func() error {
		_ = cancelWrite.Close()
		return nil
	}
	inherited := []struct {
		flag string
		file *os.File
	}{
		{"--pagebroker-socket-directory-fd", execution.SocketDirectory},
		{"--host-proc-fd", hostProc},
		{"--pagebroker-execution-fd", execution.Socket},
		{"--cancel-fd", cancelRead},
		{"--pagebroker-process-fd", execution.BrokerProcess},
	}
	for _, item := range inherited {
		cmd.Args = append(cmd.Args, item.flag, strconv.Itoa(firstExtraFileDescriptor+len(cmd.ExtraFiles)))
		cmd.ExtraFiles = append(cmd.ExtraFiles, item.file)
	}
	cmd.Args = append(cmd.Args,
		"--pagebroker-transaction", execution.TransactionID,
		"--pagebroker-socket-name", execution.SocketName,
		"--gpu-context", string(gpuContext),
	)
	return func() {
		stopCancel()
		cancelRead.Close()
		cancelWrite.Close()
	}, nil
}

// abortRestoreTransaction keeps failed targets alive until the broker confirms
// that all imported CUDA mappings and storage transfers have been drained.
func abortRestoreTransaction(ctx context.Context, gpu *pagebroker.CustomStorageExecution, terminate func(context.Context) error) error {
	abortErr := gpu.Abort(ctx)
	if terminate != nil {
		stopCtx, stop := context.WithTimeout(context.Background(), failedRestoreTerminationTimeout)
		defer stop()
		if err := terminate(stopCtx); err != nil {
			return errors.Join(abortErr, fmt.Errorf("terminate failed restore after GPU drain: %w", err))
		}
	}
	return abortErr
}
