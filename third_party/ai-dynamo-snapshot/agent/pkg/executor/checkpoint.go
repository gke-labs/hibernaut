// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// Modifications Copyright 2026 Google LLC
// SPDX-License-Identifier: Apache-2.0

// Package executor provides the top-level checkpoint and restore executors.
// These wire together the lib packages (criu, cuda, etc.) into multi-step workflows.
package executor

import (
	"context"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"runtime"
	"slices"
	"strconv"
	"strings"
	"sync"
	"syscall"
	"time"

	criurpc "github.com/checkpoint-restore/go-criu/v8/rpc"
	"github.com/go-logr/logr"
	"github.com/google/uuid"
	specs "github.com/opencontainers/runtime-spec/specs-go"
	"google.golang.org/protobuf/proto"
	"k8s.io/client-go/kubernetes"

	"github.com/ai-dynamo/snapshot/agent/internal/pagebroker"
	"github.com/ai-dynamo/snapshot/agent/pkg/criu"
	"github.com/ai-dynamo/snapshot/agent/pkg/cuda"
	"github.com/ai-dynamo/snapshot/agent/pkg/nsmount"
	snapshotruntime "github.com/ai-dynamo/snapshot/agent/pkg/runtime"
	"github.com/ai-dynamo/snapshot/agent/pkg/types"
	"github.com/ai-dynamo/snapshot/api/compat"
	"github.com/ai-dynamo/snapshot/api/podcontract"
	"github.com/ai-dynamo/snapshot/api/storage/coordination"
)

const pageBrokerAbortTimeout = 30 * time.Second

// checkpointNeedsSourceKillError reports a failure after CUDA or CRIU may have left the source unsafe.
type checkpointNeedsSourceKillError struct{ cause error }

func (e *checkpointNeedsSourceKillError) Error() string { return e.cause.Error() }

func (e *checkpointNeedsSourceKillError) Unwrap() error { return e.cause }

func checkpointNeedsSourceKill(err error) error { return &checkpointNeedsSourceKillError{cause: err} }

// MarkCheckpointNeedsSourceKill wraps err so CheckpointNeedsSourceKill reports true.
func MarkCheckpointNeedsSourceKill(err error) error {
	if err == nil {
		return nil
	}
	return checkpointNeedsSourceKill(err)
}

// CheckpointNeedsSourceKill reports whether a failed checkpoint may have left the source unsafe.
func CheckpointNeedsSourceKill(err error) bool {
	var checkpointError *checkpointNeedsSourceKillError
	return errors.As(err, &checkpointError)
}

// CheckpointRequest holds the content-owned inputs for a checkpoint operation.
type CheckpointRequest struct {
	ContainerID    string
	ContainerName  string
	ContentUID     string
	StartedAt      time.Time
	NodeName       string
	PodName        string
	PodNamespace   string
	PodIP          string
	PodIPs         []string
	DNSNameservers []string
	Clientset      kubernetes.Interface

	// StoreID binds this capture to a configured store; empty means legacy.
	StoreID string

	// Pod carries the image reference and limits the target container runs with, read from
	// the live pod by the caller rather than here: the capture path has no API
	// client for the pod, and the reconciler already holds it.
	Pod compat.Environment
	// CuInterposeRequested is the workload's explicit opt-in. Capture then fails unless
	// every CUDA process loaded the shim. Without it, a loaded shim is still captured.
	CuInterposeRequested bool

	// Gang pins optional multi-node gang metadata written into manifest.yaml.
	Gang *types.GangManifest

	// PodEmptyDirMounts lists writable Pod-local emptyDir VolumeMounts from the
	// Kubernetes Pod specification (including subPath directory mounts).
	PodEmptyDirMounts []types.PodEmptyDirMountSpec

	// SharedEmptyDirMountPaths lists container mount destinations backed by pod-spec
	// emptyDir volumes mounted into more than one container in the same Pod.
	SharedEmptyDirMountPaths []string

	// PageServerPort, when > 0 and PageServerFile is nil, configures CRIU dump to
	// stream memory pages to 127.0.0.1:PageServerPort instead of writing
	// pages-*.img to disk/tmpfs.
	PageServerPort int

	// PageServerFile, when non-nil, configures CRIU dump to stream memory pages over
	// an inherited file descriptor (criuOpts.Ps.Fd) instead of a TCP loopback port.
	PageServerFile *os.File

	// OnTargetPIDsResolved, when non-nil, is invoked right after container
	// inspection resolves the deduplicated target host PIDs for the container.
	OnTargetPIDsResolved func(pids []int)

	// OnStagingDirReady, when non-nil, is invoked with the staging directory path
	// immediately after prepareCheckpointTarget creates it so live sidecar uploaders
	// can stream carriers/*.bin chunks to GCS while DtoH and CRIU dump are running.
	OnStagingDirReady func(stagingDir string)

	// LeaveRunning keeps the source process tree running after capture; when false
	// (the default), the source container is terminated after checkpoint or destructive
	// capture failure, so failed-dump rollback must never reload sidecar carriers.
	LeaveRunning bool

	// DeferSourceKill, when true with LeaveRunning == false, configures CRIU dump
	// with LeaveStopped=true so criu swrk detaches into TASK_STOPPED in ~2ms instead
	// of blocking inside pstree_wait() while the kernel tears down hundreds of GiBs
	// of CPU and GPU page tables. When DeferSourceKill is true and Checkpoint returns
	// nil, the caller must terminate the stopped container and target PIDs after
	// snapshot commit (or on any post-dump error).
	DeferSourceKill bool

	// OnSourceStopped, when non-nil and DeferSourceKill is active, is invoked with
	// the deduplicated target host PIDs once CRIU dump transitions the source
	// process tree into TASK_STOPPED without killing it.
	OnSourceStopped func(pids []int)

	// BeforeCUDACheckpoint, when non-nil and the target container uses CUDA, runs
	// immediately before CUDA quiesce/checkpoint and returns a release callback
	// invoked automatically before CRIU dump (and via defer on any early failure).
	BeforeCUDACheckpoint func(ctx context.Context) func()

	// BeforeCRIUDump, when non-nil, runs synchronously immediately after GPU
	// capture and quiesce release complete, and immediately before CRIU dump.
	// Returning a non-nil error unfreezes the cgroup, rolls back checkpointed
	// GPU state, and aborts capture before CRIU dump begins.
	BeforeCRIUDump func(ctx context.Context) error

	// SkipOrphanEpoll sets HIBERNAUT_SKIP_ORPHAN_EPOLL=1 on the per-dump criu swrk
	// subprocess so orphaned epoll targets closed by the owner are dropped instead
	// of failing CRIU dump. Default false; enable only for admitted Ray gang Pods
	// and non-gang 0-worker KubeRay head Pods.
	SkipOrphanEpoll bool

	// OnPhaseTimings, when non-nil, receives recorded checkpoint sub-phase durations.
	OnPhaseTimings func(CheckpointPhaseTimings)

	// SecurityFingerprint is an optional caller-computed digest over enforced
	// Pod security context fields, persisted in manifest.yaml when non-empty.
	SecurityFingerprint string

	// SecurityAdvisory is an optional caller-computed canonical summary of
	// warn-only seccomp, AppArmor, and SELinux profiles, persisted in manifest.yaml.
	SecurityAdvisory string
}

// CheckpointPhaseTimings reports sub-phase durations for a checkpoint capture.
type CheckpointPhaseTimings struct {
	GPUDeviceMapDuration   time.Duration
	CUDACheckpointDuration time.Duration
	CRIUDumpDuration       time.Duration
	OverlayCaptureDuration time.Duration
	SwitchDuration         time.Duration
	WallDuration           time.Duration
}

type checkpointPhaseTimings struct {
	CUDACheckpointDuration time.Duration
	CRIUDumpDuration       time.Duration
	OverlayCaptureDuration time.Duration
}

// Checkpoint captures a container through PageBroker and commits its artifact.
// The broker owns storage publication and, when supported, CUDA CustomStorage.
func Checkpoint(ctx context.Context, rt snapshotruntime.Runtime, log logr.Logger, req CheckpointRequest, cfg *types.AgentConfig) (*pagebroker.PublishedArtifact, error) {
	return checkpoint(ctx, rt, log, req, cfg, inspectContainer)
}

func checkpoint(ctx context.Context, rt snapshotruntime.Runtime, log logr.Logger, req CheckpointRequest, cfg *types.AgentConfig,
	inspect func(context.Context, snapshotruntime.Runtime, logr.Logger, CheckpointRequest) (*types.CheckpointContainerSnapshot, time.Duration, error),
) (artifact *pagebroker.PublishedArtifact, retErr error) {
	ctx = logr.NewContext(ctx, log)
	defer runtime.KeepAlive(req.PageServerFile)
	checkpointStart := time.Now()
	log.Info("=== Starting checkpoint operation ===")

	bound := req.StoreID != ""
	var target *pagebroker.ArtifactTarget
	var finalDir string
	if bound {
		if err := coordination.ValidateBinding(req.StoreID, req.ContentUID, req.ContainerName); err != nil {
			return nil, fmt.Errorf("validate storage binding: %w", err)
		}
		target = &pagebroker.ArtifactTarget{
			StoreId: req.StoreID,
			Artifact: &pagebroker.ArtifactIdentity{
				ArtifactUid:   req.ContentUID,
				ContainerName: req.ContainerName,
			},
		}
	} else {
		var err error
		finalDir, err = nsmount.ResolveArtifactPath(cfg.Storage.BasePath, req.ContentUID, req.ContainerName)
		if err != nil {
			return nil, fmt.Errorf("resolve checkpoint artifact path: %w", err)
		}
	}
	state, gpuDeviceMapDuration, err := inspect(ctx, rt, log, req)
	if err != nil {
		return nil, err
	}
	if req.OnTargetPIDsResolved != nil && state != nil {
		req.OnTargetPIDsResolved(resolveTargetHostPIDs(state))
	}
	defer func() {
		if retErr != nil && state != nil {
			_ = unfreezeHostCgroup(resolveHostCgroupDir(state.HostCgroupPath))
			for _, cgPath := range state.AgentFreezeCgroupPaths {
				_ = unfreezeHostCgroup(resolveHostCgroupDir(cgPath))
			}
		}
	}()
	usePageBrokerGPU := cfg.CustomStorageAvailable && len(state.CUDAHostPIDs) > 0
	transactionID := uuid.NewString()
	broker := pagebroker.Client{ControlSocketPath: cfg.PageBroker.ControlSocketPath}
	committed := false
	preparationAttempted := false
	var gpu *pagebroker.CustomStorageExecution
	var tmpDir string
	defer func() {
		if gpu != nil {
			defer gpu.Close()
		}
		if preparationAttempted && !committed {
			if broker.ControlSocketPath == "" {
				if tmpDir != "" {
					_ = os.RemoveAll(tmpDir)
				}
			} else if gpu != nil {
				if err := gpu.Abort(ctx); err != nil {
					retErr = errors.Join(retErr, fmt.Errorf("abort PageBroker checkpoint: %w", err))
				}
			} else {
				retErr = abortCheckpointTransaction(broker, transactionID, retErr)
			}
		}
	}()
	var executionContext *pagebroker.GpuContext
	if usePageBrokerGPU {
		executionContext, err = pagebroker.NewGPUContext(state.CUDANSPIDs, cuda.GPUUUIDs(state.GPUs), "")
		if err != nil {
			return nil, err
		}
	}
	preparationAttempted = true
	tmpDir, gpu, err = prepareCheckpointTarget(ctx, broker, transactionID, bound, target, finalDir, executionContext)
	if err != nil {
		preparationAttempted = !pagebroker.IsDialError(err)
		return nil, fmt.Errorf("prepare PageBroker checkpoint: %w", err)
	}
	if req.OnStagingDirReady != nil && tmpDir != "" {
		req.OnStagingDirReady(tmpDir)
	}

	cudaJobFile := ""
	if len(state.CUDAHostPIDs) > 0 && !usePageBrokerGPU {
		cudaJobFile, err = cuda.StageJobFile(state.RootFS, tmpDir)
		if err != nil {
			return nil, err
		}
	}

	var releaseQuiesced func()
	enteredCapture := false
	wroteCheckpointInProgress := false
	markCheckpointInProgress := func() {
		if wroteCheckpointInProgress || state == nil {
			return
		}
		if state.PID > 0 {
			if writeErr := snapshotruntime.WriteControlSentinel(state.PID, podcontract.CheckpointInProgressFile, []byte("1\n")); writeErr == nil {
				wroteCheckpointInProgress = true
				return
			}
		}
		if strings.TrimSpace(state.RootFS) != "" && state.RootFS != "/" {
			if root, rootErr := os.OpenRoot(state.RootFS); rootErr == nil {
				defer root.Close()
				relCtrl := strings.TrimPrefix(podcontract.SnapshotControlMountPath, "/")
				if dirFile, openErr := root.OpenFile(relCtrl, os.O_RDONLY|syscall.O_DIRECTORY|syscall.O_NOFOLLOW|syscall.O_NONBLOCK, 0); openErr == nil {
					defer dirFile.Close()
					if writeErr := snapshotruntime.WriteFileInDir(dirFile, podcontract.CheckpointInProgressFile, 0o644, func(w io.Writer) error {
						_, err := w.Write([]byte("1\n"))
						return err
					}); writeErr == nil {
						wroteCheckpointInProgress = true
					}
				}
			}
		}
	}
	defer func() {
		if wroteCheckpointInProgress && (retErr != nil || req.LeaveRunning) && state != nil && strings.TrimSpace(state.RootFS) != "" {
			controlDir := filepath.Join(state.RootFS, podcontract.SnapshotControlMountPath)
			_ = snapshotruntime.RemoveControlSentinel(controlDir, podcontract.CheckpointInProgressFile)
		}
	}()
	var earlyHookTarget cuda.CuInterposeTarget
	var hasEarlyHookTarget bool
	resumeHooksIfAbortedEarly := func() {
		if enteredCapture || state == nil {
			return
		}
		target := earlyHookTarget
		hasTarget := hasEarlyHookTarget
		if state.CuInterpose != nil && state.CuInterpose.UsesCoordinator() {
			target = coordinatorTarget(state.PID, state.CuInterpose.PIDs)
			hasTarget = true
		}
		if !hasTarget {
			return
		}
		resumeCtx, cancelResume := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancelResume()
		_ = resumeCuInterposeHooksFunc(resumeCtx, target)
	}
	markCheckpointInProgress()
	var releaseCUDACheckpointHook func()
	if len(state.CUDAHostPIDs) > 0 && req.BeforeCUDACheckpoint != nil {
		rawRelease := req.BeforeCUDACheckpoint(ctx)
		var releaseOnce sync.Once
		releaseCUDACheckpointHook = func() {
			releaseOnce.Do(func() {
				if rawRelease != nil {
					rawRelease()
				}
			})
		}
		defer releaseCUDACheckpointHook()
	}
	if len(state.CUDAHostPIDs) > 0 && req.CuInterposeRequested {
		earlyHookTarget, hasEarlyHookTarget = cuda.ResolveQuiesceHookTarget(ctx, snapshotruntime.HostProcPath, state.CUDAHostPIDs)
		releaseQuiesced, err = quiesceForCuInterposeFunc(ctx, state.CUDAHostPIDs, cudaJobFile, log)
		if err != nil {
			return nil, fmt.Errorf("quiesce CUDA process tree for cuinterpose: %w", err)
		}
		defer func() {
			if releaseQuiesced != nil {
				releaseQuiesced()
			}
			resumeHooksIfAbortedEarly()
		}()
	}

	state.CuInterpose, err = inspectCuInterposeFunc(ctx, state, req.CuInterposeRequested)
	if err != nil {
		return nil, err
	}
	if releaseQuiesced == nil && state.CuInterpose.UsesCoordinator() && len(state.CUDAHostPIDs) > 0 {
		earlyHookTarget = coordinatorTarget(state.PID, state.CuInterpose.PIDs)
		hasEarlyHookTarget = true
		quiesceCtx := cuda.WithQuiesceCuInterposeTarget(ctx, earlyHookTarget)
		releaseQuiesced, err = quiesceForCuInterposeFunc(quiesceCtx, state.CUDAHostPIDs, cudaJobFile, log)
		if err != nil {
			return nil, fmt.Errorf("quiesce CUDA process tree for cuinterpose: %w", err)
		}
		defer func() {
			if releaseQuiesced != nil {
				releaseQuiesced()
			}
			resumeHooksIfAbortedEarly()
		}()
	}
	if len(state.CUDAHostPIDs) > 0 && !usePageBrokerGPU {
		if err := cuda.CheckJobFile(cudaJobFile, len(state.GPUs.Devices), state.CuInterpose.UsesCoordinator()); err != nil {
			return nil, err
		}
	}

	criuOpts, data, err := configureCheckpoint(log, state, req, cfg, tmpDir, usePageBrokerGPU)
	if err != nil {
		return nil, err
	}

	wrappedBeforeCRIUDump := req.BeforeCRIUDump
	if releaseCUDACheckpointHook != nil || (req.OnTargetPIDsResolved != nil && state != nil) {
		origBefore := req.BeforeCRIUDump
		wrappedBeforeCRIUDump = func(bCtx context.Context) error {
			if releaseCUDACheckpointHook != nil {
				releaseCUDACheckpointHook()
			}
			if req.OnTargetPIDsResolved != nil && state != nil {
				req.OnTargetPIDsResolved(resolveTargetHostPIDs(state))
			}
			if origBefore != nil {
				return origBefore(bCtx)
			}
			return nil
		}
	}

	enteredCapture = true
	captureTimings, err := captureCheckpointWithDumpOptions(ctx, criuOpts, &cfg.CRIU, data, state, tmpDir, cudaJobFile, log, gpu, func() {
		if releaseQuiesced != nil {
			releaseQuiesced()
			releaseQuiesced = nil
		}
	}, wrappedBeforeCRIUDump, req.PageServerFile, req.SkipOrphanEpoll, req.LeaveRunning)
	if err != nil {
		if req.OnPhaseTimings != nil && captureTimings != nil {
			req.OnPhaseTimings(CheckpointPhaseTimings{
				GPUDeviceMapDuration:   gpuDeviceMapDuration,
				CUDACheckpointDuration: captureTimings.CUDACheckpointDuration,
				CRIUDumpDuration:       captureTimings.CRIUDumpDuration,
				OverlayCaptureDuration: captureTimings.OverlayCaptureDuration,
				WallDuration:           time.Since(checkpointStart),
			})
		}
		return nil, checkpointNeedsSourceKill(err)
	}

	switchStart := time.Now()
	artifact, err = commitCheckpointArtifact(ctx, broker, transactionID, bound, req.StoreID, tmpDir, finalDir)
	if err != nil {
		if !req.LeaveRunning && req.DeferSourceKill {
			for _, pid := range resolveTargetHostPIDs(state) {
				_ = killHostPIDFunc(pid)
			}
			return nil, checkpointNeedsSourceKill(fmt.Errorf("commit PageBroker checkpoint: %w", err))
		}
		return nil, fmt.Errorf("commit PageBroker checkpoint: %w", err)
	}
	committed = true
	if !req.LeaveRunning && req.DeferSourceKill && req.OnSourceStopped != nil {
		req.OnSourceStopped(resolveTargetHostPIDs(state))
	}
	switchDuration := time.Since(switchStart)

	wall := time.Since(checkpointStart)
	if req.OnPhaseTimings != nil {
		req.OnPhaseTimings(CheckpointPhaseTimings{
			GPUDeviceMapDuration:   gpuDeviceMapDuration,
			CUDACheckpointDuration: captureTimings.CUDACheckpointDuration,
			CRIUDumpDuration:       captureTimings.CRIUDumpDuration,
			OverlayCaptureDuration: captureTimings.OverlayCaptureDuration,
			SwitchDuration:         switchDuration,
			WallDuration:           wall,
		})
	}
	unaccounted := remainingDuration(wall,
		gpuDeviceMapDuration,
		captureTimings.CUDACheckpointDuration,
		captureTimings.CRIUDumpDuration,
		captureTimings.OverlayCaptureDuration,
		switchDuration,
	)
	summary := map[string]any{
		"duration": wall.String(),
		"phases": map[string]string{
			"gpu_device_map":                gpuDeviceMapDuration.String(),
			"cuda_checkpoint":               captureTimings.CUDACheckpointDuration.String(),
			"criu_dump":                     captureTimings.CRIUDumpDuration.String(),
			"overlay_capture":               captureTimings.OverlayCaptureDuration.String(),
			"remove_old_version_and_switch": switchDuration.String(),
			"unaccounted":                   unaccounted.String(),
		},
	}
	if !req.StartedAt.IsZero() {
		summary["started_to_complete"] = time.Since(req.StartedAt).String()
	}
	log.Info("Checkpoint timing summary", "checkpoint", summary)

	return artifact, nil
}

// WarmContainerGPUDiscovery pre-populates the per-container GPU discovery cache
// at pod start so a later checkpoint of containerID skips PodResources and
// nsenter nvidia-smi calls during inspectContainer.
func WarmContainerGPUDiscovery(
	ctx context.Context,
	rt snapshotruntime.Runtime,
	clientset kubernetes.Interface,
	podName, podNamespace, containerName, containerID string,
	log logr.Logger,
) (compat.GPUInfo, error) {
	if containerID == "" {
		return compat.GPUInfo{}, fmt.Errorf("containerID is required")
	}
	containerInitPID, ociSpec, err := rt.ResolveContainer(ctx, containerID)
	if err != nil {
		return compat.GPUInfo{}, fmt.Errorf("failed to resolve container %s: %w", containerID, err)
	}
	if err := refuseMIGCaptureFunc(ctx, log, containerInitPID); err != nil {
		return compat.GPUInfo{}, err
	}
	var env []string
	if ociSpec != nil && ociSpec.Process != nil {
		env = ociSpec.Process.Env
	}
	gpus, err := discoverGPUsFunc(ctx, clientset, podName, podNamespace, containerName,
		snapshotruntime.HostProcPath, containerInitPID, env, log)
	if err != nil {
		return compat.GPUInfo{}, err
	}
	if len(gpus.Devices) > 0 {
		cuda.CacheContainerGPUs(containerID, containerInitPID, env, gpus, true)
	}
	return gpus, nil
}

// InvalidateContainerGPUDiscovery evicts any cached GPU discovery entry for containerID.
func InvalidateContainerGPUDiscovery(containerID string) {
	cuda.InvalidateContainerGPUs(containerID)
}

func resolveCheckpointContainerGPUs(
	ctx context.Context,
	log logr.Logger,
	req CheckpointRequest,
	containerInitPID int,
	workloadPID int,
	ociSpec *specs.Spec,
) (compat.GPUInfo, map[string]string, time.Duration, error) {
	var env []string
	if ociSpec != nil && ociSpec.Process != nil {
		env = ociSpec.Process.Env
	}
	var (
		gpus                 compat.GPUInfo
		gpuDeviceMapDuration time.Duration
		err                  error
	)
	if cachedGPUs, migChecked, ok := cuda.LookupCachedContainerGPUs(req.ContainerID, containerInitPID, env); ok && len(cachedGPUs.Devices) > 0 {
		if !migChecked {
			if err := refuseMIGCaptureFunc(ctx, log, workloadPID); err != nil {
				return compat.GPUInfo{}, nil, 0, err
			}
		}
		gpus = cachedGPUs
		log.V(1).Info("Reused cached container GPU discovery for checkpoint",
			"containerID", req.ContainerID,
			"gpus", len(gpus.Devices),
		)
	} else {
		if err := refuseMIGCaptureFunc(ctx, log, workloadPID); err != nil {
			return compat.GPUInfo{}, nil, 0, err
		}
		gpuStart := time.Now()
		gpus, err = discoverGPUsFunc(ctx, req.Clientset, req.PodName, req.PodNamespace,
			req.ContainerName, snapshotruntime.HostProcPath, workloadPID, env, log)
		gpuDeviceMapDuration = time.Since(gpuStart)
		if err != nil {
			return compat.GPUInfo{}, nil, gpuDeviceMapDuration, fmt.Errorf("failed to discover source GPU UUIDs: %w", err)
		}
		if req.ContainerID != "" && len(gpus.Devices) > 0 {
			cuda.CacheContainerGPUs(req.ContainerID, containerInitPID, env, gpus, true)
		}
	}
	gpuUUIDs := cuda.GPUUUIDs(gpus)
	gpuDevicePaths, err := resolveDevicePathsFunc(snapshotruntime.HostProcPath, workloadPID, gpuUUIDs)
	if err != nil {
		return compat.GPUInfo{}, nil, gpuDeviceMapDuration, err
	}
	return gpus, gpuDevicePaths, gpuDeviceMapDuration, nil
}

func inspectContainer(ctx context.Context, rt snapshotruntime.Runtime, log logr.Logger, req CheckpointRequest) (*types.CheckpointContainerSnapshot, time.Duration, error) {
	containerID := req.ContainerID
	pid, ociSpec, err := rt.ResolveContainer(ctx, containerID)
	if err != nil {
		return nil, 0, fmt.Errorf("failed to resolve container: %w", err)
	}
	containerInitPID := pid
	// Only the image-digest check reads this, and it treats a blank value as
	// unknown, so a runtime that cannot answer costs the comparison, not the
	// checkpoint.
	imageID, err := rt.ResolveContainerImageID(ctx, containerID)
	if err != nil {
		log.Error(err, "Failed to resolve the container image ID; this checkpoint will not record it",
			"containerID", containerID)
		imageID = ""
	}

	var initCgPath string
	var hostCgroupPath string
	if cgPath, err := snapshotruntime.ResolveCgroupRootFromHostPID(pid); err == nil && cgPath != "" {
		if err := checkFreezeCgroupSafeFunc(cgPath); err != nil {
			return nil, 0, err
		}
		initCgPath = cgPath
		hostCgroupPath = filepath.Join(snapshotruntime.HostCgroupPath, cgPath)
	}

	// If the container's PID 1 is snapshot-restore-proxy (from an earlier restore),
	// dump its restored child process tree instead of the proxy itself.
	if initDetails, err := snapshotruntime.ReadProcessDetails(snapshotruntime.HostProcPath, pid); err == nil &&
		strings.TrimSpace(initDetails.Cmdline) == podcontract.RestoreProxyPath {
		treePIDs := snapshotruntime.ProcessTreePIDs(pid)
		selectedPID := 0
		for _, candidatePID := range treePIDs {
			if candidatePID == pid {
				continue
			}
			if d, err := snapshotruntime.ReadProcessDetails(snapshotruntime.HostProcPath, candidatePID); err == nil && d.ParentPID == pid {
				if d.InnermostPID == 1 {
					selectedPID = candidatePID
					break
				}
				if selectedPID == 0 {
					selectedPID = candidatePID
				}
			}
		}
		if selectedPID > 0 {
			log.Info("Detected snapshot-restore-proxy as container init; targeting restored workload root for checkpoint",
				"proxy_pid", pid, "workload_root_pid", selectedPID)
			pid = selectedPID
			// Disable cgroup freeze because snapshot-restore-proxy sits in the same cgroup outside the dumped subtree.
			hostCgroupPath = ""
			if fixErr := snapshotruntime.EnsureRestoredProcAligned(
				ctx,
				snapshotruntime.HostProcPath,
				pid,
				filepath.Join(nsmount.SnapshotBinSrc, "nsrestore"),
				log,
			); fixErr != nil {
				return nil, 0, fmt.Errorf("failed to align restored workload /proc for multi-hop checkpoint: %w", fixErr)
			}
		}
	}

	rootFS, err := snapshotruntime.GetRootFS(pid)
	if err != nil {
		return nil, 0, fmt.Errorf("failed to get rootfs: %w", err)
	}

	mountInfo, err := snapshotruntime.ReadMountInfo(pid)
	if err != nil {
		return nil, 0, fmt.Errorf("failed to parse mountinfo: %w", err)
	}
	mounts := snapshotruntime.ClassifyMounts(mountInfo, ociSpec, rootFS)
	readOnlyRootFS := isContainerRootReadOnly(ociSpec, mountInfo)

	upperDir, err := snapshotruntime.GetOverlayUpperDir(pid)
	if err != nil {
		if !readOnlyRootFS {
			return nil, 0, fmt.Errorf("failed to get overlay upperdir: %w", err)
		}
		log.Info("Container rootfs is read-only without an overlay upperdir; skipping upperdir capture", "pid", pid)
		upperDir = ""
	}

	netNSInode, err := snapshotruntime.GetNetNSInode(pid)
	if err != nil {
		return nil, 0, fmt.Errorf("failed to get net namespace inode: %w", err)
	}

	// Read stdio FD targets (like runc's getPipeFds / descriptors.json).
	stdioFDs := make([]string, 3)
	for i := range 3 {
		target, err := os.Readlink(fmt.Sprintf("%s/%d/fd/%d", snapshotruntime.HostProcPath, pid, i))
		if err != nil {
			log.V(1).Info("Failed to readlink stdio FD", "fd", i, "error", err)
			continue
		}
		stdioFDs[i] = target
	}

	// Discover CUDA processes and GPU UUIDs
	allPIDs := snapshotruntime.ProcessTreePIDs(pid)
	if hostCgroupPath != "" && hasProcessOutsideCgroup(allPIDs, initCgPath, snapshotruntime.ResolveCgroupRootFromHostPID) {
		log.Info("Disabling CRIU single-cgroup freeze because workload process tree spans sibling cgroups; using agent seize-barrier cgroup freeze",
			"root_pid", pid, "root_cgroup", initCgPath)
		hostCgroupPath = ""
	} else if hostCgroupPath != "" && hasProcessInNestedSubCgroup(allPIDs, initCgPath, snapshotruntime.ResolveCgroupRootFromHostPID) {
		log.Info("Disabling CRIU single-cgroup freeze because workload process tree spans nested sub-cgroups; using agent seize-barrier cgroup freeze",
			"root_pid", pid, "root_cgroup", initCgPath)
		hostCgroupPath = ""
	}
	agentFreezeCgroupPaths, err := collectAgentFreezeCgroupPathsChecked(initCgPath, allPIDs, snapshotruntime.ResolveCgroupRootFromHostPID)
	if err != nil {
		return nil, 0, err
	}
	podCgroupSlices, processCgroups := snapshotruntime.InspectPodSliceCgroups(
		snapshotruntime.HostProcPath,
		rootFS,
		allPIDs,
		snapshotruntime.ResolveCgroupRootFromHostPID,
	)
	if len(processCgroups) > 0 {
		log.Info("Captured sibling pod-slice cgroups for checkpoint",
			"pod_slices", podCgroupSlices,
			"process_cgroup_count", len(processCgroups),
		)
	}
	cudaHostPIDs, err := cuda.FilterProcessesChecked(ctx, allPIDs, log)
	if err != nil {
		return nil, 0, err
	}
	cudaNamespacePIDs := make([]int, 0, len(cudaHostPIDs))
	for _, cudaHostPID := range cudaHostPIDs {
		process, err := snapshotruntime.ReadProcessDetails(snapshotruntime.HostProcPath, cudaHostPID)
		if err != nil {
			return nil, 0, fmt.Errorf("failed to read process details for CUDA process %d: %w", cudaHostPID, err)
		}
		if len(process.NamespacePIDs) < 2 {
			return nil, 0, fmt.Errorf("CUDA process %d has namespace depth %d, want >= 2", cudaHostPID, len(process.NamespacePIDs))
		}
		cudaNamespacePIDs = append(cudaNamespacePIDs, process.InnermostPID)
	}
	if len(cudaHostPIDs) > 0 {
		log.V(1).Info("Resolved checkpoint CUDA PID mapping", "host_pids", cudaHostPIDs, "namespace_pids", cudaNamespacePIDs)
	}
	var gpus compat.GPUInfo
	var gpuDevicePaths map[string]string
	var gpuDeviceMapDuration time.Duration
	if len(cudaHostPIDs) > 0 {
		gpus, gpuDevicePaths, gpuDeviceMapDuration, err = resolveCheckpointContainerGPUs(
			ctx, log, req, containerInitPID, pid, ociSpec,
		)
		if err != nil {
			return nil, 0, err
		}
		if err := compat.CheckMinimumDriverVersion(gpus.DriverVersion); err != nil {
			return nil, 0, fmt.Errorf("refused as incompatible: %w", err)
		}
	}

	return &types.CheckpointContainerSnapshot{
		PID:                      pid,
		ImageID:                  imageID,
		RootFS:                   rootFS,
		ReadOnlyRootFS:           readOnlyRootFS,
		UpperDir:                 upperDir,
		OCISpec:                  ociSpec,
		PodEmptyDirMounts:        slices.Clone(req.PodEmptyDirMounts),
		SharedEmptyDirMountPaths: slices.Clone(req.SharedEmptyDirMountPaths),
		Mounts:                   mounts,
		NetNSInode:               netNSInode,
		StdioFDs:                 stdioFDs,
		HostCgroupPath:           hostCgroupPath,
		AgentFreezeCgroupPaths:   agentFreezeCgroupPaths,
		PodCgroupSlices:          podCgroupSlices,
		ProcessCgroups:           processCgroups,
		HostPIDs:                 slices.Clone(allPIDs),
		CUDAHostPIDs:             cudaHostPIDs,
		CUDANSPIDs:               cudaNamespacePIDs,
		GPUDevicePaths:           gpuDevicePaths,
		GPUs:                     gpus,
	}, gpuDeviceMapDuration, nil
}

var inspectCuInterposeFunc = inspectCuInterpose

// inspectCuInterpose verifies the shim libraries in every CUDA process and their
// delivery mount. When a coordinator is in use, it also checks every participant
// before capture becomes destructive.
func inspectCuInterpose(ctx context.Context, state *types.CheckpointContainerSnapshot, requested bool) (*types.CuInterposeManifest, error) {
	var (
		inspection *cuda.CuInterposeInspection
		err        error
	)
	if len(state.CUDAHostPIDs) == 0 && requested && state.PID > 0 {
		inspection, err = cuda.InspectDeliveredCuInterposeBundle(snapshotruntime.HostProcPath, state.PID)
	} else {
		inspection, err = cuda.InspectCuInterposeLibraries(snapshotruntime.HostProcPath, state.CUDAHostPIDs, requested)
	}
	if err != nil {
		return nil, err
	}
	if inspection == nil {
		return nil, nil
	}
	manifest := inspection.Manifest(state.CUDAHostPIDs, state.CUDANSPIDs)
	if err := checkCuInterposeMountReadOnly(state.Mounts); err != nil {
		return nil, err
	}
	if manifest.UsesCoordinator() {
		if err := cuda.InspectCuInterpose(ctx, coordinatorTarget(state.PID, manifest.PIDs)); err != nil {
			return nil, fmt.Errorf("inspect cuinterpose: %w", err)
		}
	}
	return manifest, nil
}

// checkCuInterposeMountReadOnly rejects a writable mount at or under the delivery
// path. Restore binds the agent's shared library directory at that path, and CRIU
// reapplies the source mount's flags to the bind.
func checkCuInterposeMountReadOnly(mounts []types.MountInfo) error {
	for _, m := range mounts {
		delivery := m.MountPoint == podcontract.CuInterposeMountPath ||
			strings.HasPrefix(m.MountPoint, podcontract.CuInterposeMountPath+"/")
		if delivery && !m.ReadOnly {
			return fmt.Errorf("cuinterpose delivery mount %s must be read-only", m.MountPoint)
		}
	}
	return nil
}

func coordinatorTarget(hostPID int, namespacePIDs []int) cuda.CuInterposeTarget {
	return cuda.CuInterposeTarget{
		ProcRoot:      snapshotruntime.HostProcPath,
		HostPID:       hostPID,
		NamespacePIDs: namespacePIDs,
		Binary:        cuda.DefaultCoordinatorBinaryPath,
	}
}

func configureCheckpoint(
	log logr.Logger,
	state *types.CheckpointContainerSnapshot,
	req CheckpointRequest,
	cfg *types.AgentConfig,
	checkpointDir string,
	customStorage bool,
) (*criurpc.CriuOpts, *types.CheckpointManifest, error) {
	criuOpts, err := criu.BuildDumpOptions(state, &cfg.CRIU, checkpointDir, log)
	if err != nil {
		return nil, nil, err
	}
	if !req.LeaveRunning && req.DeferSourceKill {
		criuOpts.LeaveStopped = proto.Bool(true)
	}
	if req.PageServerFile != nil {
		fd := int32(req.PageServerFile.Fd())
		criuOpts.Ps = &criurpc.CriuPageServerInfo{
			Fd: proto.Int32(fd),
		}
		log.Info("Configured CRIU dump to stream pages over inherited page-server FD", "fd", fd)
	} else if req.PageServerPort > 0 {
		criuOpts.Ps = &criurpc.CriuPageServerInfo{
			Address: proto.String("127.0.0.1"),
			Port:    proto.Int32(int32(req.PageServerPort)),
		}
		log.Info("Configured CRIU dump to stream pages to local page-server", "port", req.PageServerPort)
	}
	podEnvironment := req.Pod
	podEnvironment.ImageID = state.ImageID
	overlay := cfg.Overlay
	// GNU tar already skips sockets. The pattern keeps coordinator endpoints out of
	// the rootfs diff regardless.
	overlay.Exclusions = append(slices.Clone(overlay.Exclusions), cuda.CuInterposeSocketPattern)

	overlayManifest := types.NewOverlayManifest(overlay, state.UpperDir, state.OCISpec)
	overlayManifest.EmptyDirDests = snapshotruntime.DiscoverCaptureEmptyDirDests(
		state.RootFS,
		state.OCISpec,
		state.PodEmptyDirMounts,
		overlayManifest.EmptyDirDests,
	)
	m := types.NewCheckpointManifest(
		req.ContentUID,
		req.ContainerName,
		types.NewCRIUDumpManifest(criuOpts, cfg.CRIU),
		types.NewSourcePodManifest(req.ContainerID, state.PID, req.NodeName, req.PodName, req.PodNamespace, req.PodIP, state.StdioFDs).
			WithPodEnvironment(podEnvironment),
		overlayManifest,
		types.NewHostManifest(cfg.HostKernelVersion).WithCPUFeatures(ReadHostCPUFeatures()),
	)
	m.Gang = req.Gang
	if len(req.PodIPs) > 0 {
		m.K8s.PodIPs = slices.Clone(req.PodIPs)
	}
	if len(req.DNSNameservers) > 0 {
		m.K8s.DNSNameservers = slices.Clone(req.DNSNameservers)
	}
	if len(state.ProcessCgroups) > 0 {
		m.K8s.PodCgroupSlices = slices.Clone(state.PodCgroupSlices)
		m.K8s.ProcessCgroups = slices.Clone(state.ProcessCgroups)
	}
	if len(state.CUDANSPIDs) > 0 {
		m.CUDA = types.NewCUDAManifest(state.CUDANSPIDs, state.GPUs)
		m.CUDA.CustomStorage = customStorage
		m.CUDA.DevicePaths = state.GPUDevicePaths
		if state.OCISpec != nil && state.OCISpec.Process != nil {
			m.CUDA.NVIDIAVisibleDevices = cuda.VisibleDevicesValue(state.OCISpec.Process.Env)
		}
	}
	m.CuInterpose = state.CuInterpose
	m.SecurityFingerprint = strings.TrimSpace(req.SecurityFingerprint)
	m.SecurityAdvisory = strings.TrimSpace(req.SecurityAdvisory)

	if err := types.WriteManifest(checkpointDir, m); err != nil {
		return nil, nil, fmt.Errorf("failed to write checkpoint manifest: %w", err)
	}

	return criuOpts, m, nil
}

var (
	hostCgroupRoot                      = snapshotruntime.HostCgroupPath
	checkFreezeCgroupSafeFunc           = snapshotruntime.CheckFreezeCgroupSafe
	checkFreezeHostCgroupDirSafeFunc    = snapshotruntime.CheckFreezeHostCgroupDirSafe
	cgroupFreezePollTimeout             = 15 * time.Second
	cgroupFreezePollInterval            = 5 * time.Millisecond
	quiesceForCuInterposeFunc           = cuda.QuiesceProcessTreeForCuInterpose
	resumeCuInterposeHooksFunc          = cuda.ResumeCuInterposeHooks
	captureGPUFunc                      = captureGPU
	captureOverlayFunc                  = captureOverlay
	executeCRIUDumpFunc                 func(*criurpc.CriuOpts, string, *types.CRIUSettings, logr.Logger) (time.Duration, error)
	executeCRIUDumpWithOptsFunc         = criu.ExecuteDumpWithOptions
	countPreservedGangSocketsFunc       = criu.CountPreservedGangSockets
	rollbackCheckpointedGPUFunc         = rollbackCheckpointedGPU
	rollbackCheckpointedProcessTreeFunc = cuda.RollbackCheckpointedProcessTree
	restoreCuInterposeInContainerFunc   = cuda.RestoreCuInterposeInContainer
	discoverGPUsFunc                    = cuda.DiscoverGPUs
	resolveDevicePathsFunc              = cuda.ResolveDevicePaths
	refuseMIGCaptureFunc                = refuseMIGCapture
	statHostPIDPathFunc                 = func(pid int) error {
		_, err := os.Stat(filepath.Join(snapshotruntime.HostProcPath, strconv.Itoa(pid)))
		return err
	}
	killHostPIDFunc = func(pid int) error {
		if pid <= 1 || pid == os.Getpid() || pid == os.Getppid() {
			return nil
		}
		if err := statHostPIDPathFunc(pid); err != nil {
			return nil
		}
		if err := syscall.Kill(pid, syscall.SIGKILL); err != nil && !errors.Is(err, syscall.ESRCH) {
			return err
		}
		return nil
	}
)

func resolveTargetHostPIDs(state *types.CheckpointContainerSnapshot) []int {
	if state == nil {
		return nil
	}
	seen := make(map[int]struct{}, 1+len(state.HostPIDs)+len(state.CUDAHostPIDs))
	out := make([]int, 0, 1+len(state.HostPIDs)+len(state.CUDAHostPIDs))
	add := func(pid int) {
		if pid <= 0 {
			return
		}
		if _, ok := seen[pid]; ok {
			return
		}
		seen[pid] = struct{}{}
		out = append(out, pid)
	}
	add(state.PID)
	for _, pid := range snapshotruntime.ProcessTreePIDs(state.PID) {
		add(pid)
	}
	for _, pid := range state.HostPIDs {
		add(pid)
	}
	for _, pid := range state.CUDAHostPIDs {
		add(pid)
	}
	return out
}

func resolveHostCgroupDir(hostCgroupPath string) string {
	trimmed := strings.TrimSpace(hostCgroupPath)
	if trimmed == "" {
		return ""
	}
	clean := filepath.Clean(trimmed)
	root := filepath.Clean(hostCgroupRoot)
	if root != snapshotruntime.HostCgroupPath && strings.HasPrefix(clean, snapshotruntime.HostCgroupPath+"/") {
		rel := strings.TrimPrefix(clean, snapshotruntime.HostCgroupPath+"/")
		return filepath.Join(root, rel)
	}
	if clean == root || strings.HasPrefix(clean, root+"/") {
		return clean
	}
	if info, err := os.Stat(clean); err == nil && info.IsDir() {
		return clean
	}
	return filepath.Join(root, strings.TrimPrefix(clean, "/"))
}

func freezeHostCgroup(cgroupDir string) (bool, error) {
	if strings.TrimSpace(cgroupDir) == "" {
		return false, nil
	}
	if err := checkFreezeHostCgroupDirSafeFunc(cgroupDir, hostCgroupRoot); err != nil {
		return false, err
	}
	freezeFile := filepath.Join(cgroupDir, "cgroup.freeze")
	f, err := os.OpenFile(freezeFile, os.O_WRONLY|os.O_TRUNC, 0)
	if err != nil {
		if errors.Is(err, os.ErrNotExist) {
			return false, nil
		}
		return false, fmt.Errorf("open %s: %w", freezeFile, err)
	}
	_, writeErr := f.Write([]byte("1\n"))
	closeErr := f.Close()
	if writeErr != nil {
		if errors.Is(writeErr, os.ErrNotExist) {
			return false, nil
		}
		return false, fmt.Errorf("write %s: %w", freezeFile, writeErr)
	}
	if closeErr != nil && !errors.Is(closeErr, os.ErrNotExist) {
		return false, fmt.Errorf("close %s: %w", freezeFile, closeErr)
	}
	return true, nil
}

func unfreezeHostCgroup(cgroupDir string) error {
	return snapshotruntime.UnfreezeCgroup(cgroupDir)
}

func hasCgroupEventsFrozen(data []byte) bool {
	for _, line := range strings.Split(string(data), "\n") {
		fields := strings.Fields(line)
		if len(fields) == 2 && fields[0] == "frozen" && fields[1] == "1" {
			return true
		}
	}
	return false
}

func waitHostCgroupFrozen(ctx context.Context, cgroupDir string, log logr.Logger) error {
	if strings.TrimSpace(cgroupDir) == "" {
		return nil
	}
	timeout := cgroupFreezePollTimeout
	if dl, ok := ctx.Deadline(); ok {
		rem := time.Until(dl)
		if rem <= 0 {
			if err := ctx.Err(); err != nil {
				return err
			}
			return context.DeadlineExceeded
		}
		timeout = min(timeout, rem)
	}
	eventsFile := filepath.Join(cgroupDir, "cgroup.events")
	deadline := time.Now().Add(timeout)
	for {
		data, err := os.ReadFile(eventsFile)
		if errors.Is(err, os.ErrNotExist) {
			return nil
		}
		if err == nil && hasCgroupEventsFrozen(data) {
			return nil
		}
		if time.Now().After(deadline) {
			freezeTimeoutErr := fmt.Errorf("timed out after %s waiting for cgroup.events frozen=1 in %s", timeout, cgroupDir)
			log.Error(freezeTimeoutErr, "Mandatory cgroup freeze did not reach frozen=1 within timeout; aborting checkpoint",
				"cgroup_dir", cgroupDir,
				"timeout", timeout,
			)
			return freezeTimeoutErr
		}
		wait := cgroupFreezePollInterval
		if remaining := time.Until(deadline); remaining < wait {
			wait = remaining
		}
		if wait <= 0 {
			wait = time.Millisecond
		}
		timer := time.NewTimer(wait)
		select {
		case <-ctx.Done():
			timer.Stop()
			return ctx.Err()
		case <-timer.C:
		}
	}
}

func isSidecarHolePunchEnabled() bool {
	switch strings.ToLower(strings.TrimSpace(os.Getenv("HIBERNAUT_SIDECAR_HOLE_PUNCH"))) {
	case "false", "0", "no", "off":
		return false
	default:
		return true
	}
}

func rollbackCheckpointedGPU(
	ctx context.Context,
	data *types.CheckpointManifest,
	state *types.CheckpointContainerSnapshot,
	checkpointDir, cudaJobFile string,
	log logr.Logger,
	leaveRunning bool,
) {
	if state == nil || len(state.CUDAHostPIDs) == 0 || (data != nil && data.CUDA.CustomStorage) {
		return
	}
	var alivePIDs []int
	for _, pid := range state.CUDAHostPIDs {
		if pid <= 0 {
			continue
		}
		if err := statHostPIDPathFunc(pid); err == nil {
			alivePIDs = append(alivePIDs, pid)
		}
	}
	if len(alivePIDs) == 0 {
		return
	}
	rollbackCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), 30*time.Second)
	defer cancel()
	log.Info("Rolling back CUDA checkpoint state after failed CRIU dump so GPUs are unlocked",
		"alive_cuda_host_pids", alivePIDs,
		"leave_running", leaveRunning,
	)
	if err := rollbackCheckpointedProcessTreeFunc(rollbackCtx, alivePIDs, cudaJobFile, cuda.DefaultHelperBinaryPath, log); err != nil {
		log.Error(err, "Partial failure unlocking CUDA processes during failed-dump rollback", "pids", alivePIDs)
	}
	if data != nil && data.CuInterpose.UsesCoordinator() {
		holePunchEnabled := isSidecarHolePunchEnabled()
		if !leaveRunning || holePunchEnabled {
			log.Info("Skipping CuInterpose GPU sidecar reload during failed-dump rollback on non-leave-running or hole-punched capture to prevent reloading punched zero holes into live VRAM",
				"workload_root_pid", state.PID,
				"leave_running", leaveRunning,
				"sidecar_hole_punch_enabled", holePunchEnabled,
			)
			return
		}
		if err := restoreCuInterposeInContainerFunc(rollbackCtx, coordinatorTarget(state.PID, data.CuInterpose.PIDs), checkpointDir); err != nil {
			log.Error(err, "Failed to restore CuInterpose mappings during failed-dump rollback", "workload_root_pid", state.PID)
		}
	}
}

func captureCheckpoint(ctx context.Context, criuOpts *criurpc.CriuOpts, criuSettings *types.CRIUSettings, data *types.CheckpointManifest, state *types.CheckpointContainerSnapshot, checkpointDir, cudaJobFile string, log logr.Logger, gpu *pagebroker.CustomStorageExecution, releaseQuiesced func(), leaveRunning ...bool) (*checkpointPhaseTimings, error) {
	return captureCheckpointWithHook(ctx, criuOpts, criuSettings, data, state, checkpointDir, cudaJobFile, log, gpu, releaseQuiesced, nil, leaveRunning...)
}

func captureCheckpointWithHook(ctx context.Context, criuOpts *criurpc.CriuOpts, criuSettings *types.CRIUSettings, data *types.CheckpointManifest, state *types.CheckpointContainerSnapshot, checkpointDir, cudaJobFile string, log logr.Logger, gpu *pagebroker.CustomStorageExecution, releaseQuiesced func(), beforeCRIUDump func(context.Context) error, leaveRunning ...bool) (*checkpointPhaseTimings, error) {
	return captureCheckpointWithRunOptions(ctx, criuOpts, criuSettings, data, state, checkpointDir, cudaJobFile, log, gpu, releaseQuiesced, beforeCRIUDump, nil, leaveRunning...)
}

func captureCheckpointWithRunOptions(ctx context.Context, criuOpts *criurpc.CriuOpts, criuSettings *types.CRIUSettings, data *types.CheckpointManifest, state *types.CheckpointContainerSnapshot, checkpointDir, cudaJobFile string, log logr.Logger, gpu *pagebroker.CustomStorageExecution, releaseQuiesced func(), beforeCRIUDump func(context.Context) error, pageServerFile *os.File, leaveRunning ...bool) (*checkpointPhaseTimings, error) {
	return captureCheckpointWithDumpOptions(ctx, criuOpts, criuSettings, data, state, checkpointDir, cudaJobFile, log, gpu, releaseQuiesced, beforeCRIUDump, pageServerFile, false, leaveRunning...)
}

func captureCheckpointWithDumpOptions(ctx context.Context, criuOpts *criurpc.CriuOpts, criuSettings *types.CRIUSettings, data *types.CheckpointManifest, state *types.CheckpointContainerSnapshot, checkpointDir, cudaJobFile string, log logr.Logger, gpu *pagebroker.CustomStorageExecution, releaseQuiesced func(), beforeCRIUDump func(context.Context) error, pageServerFile *os.File, skipOrphanEpoll bool, leaveRunning ...bool) (*checkpointPhaseTimings, error) {
	keepRunning := len(leaveRunning) > 0 && leaveRunning[0]
	timings := &checkpointPhaseTimings{}

	killTargets := func(reason string) {
		for _, pid := range resolveTargetHostPIDs(state) {
			if killErr := killHostPIDFunc(pid); killErr != nil {
				log.V(1).Info("Failed to SIGKILL target PID on destructive checkpoint failure",
					"pid", pid,
					"reason", reason,
					"error", killErr,
				)
			}
		}
	}

	// GPU capture must finish before CRIU and filesystem capture.
	gpuDuration, err := captureGPUFunc(ctx, data, state, checkpointDir, cudaJobFile, log, gpu)
	if err != nil {
		if !keepRunning {
			var errFrozenDirs []string
			if state != nil {
				var candidates []string
				if strings.TrimSpace(state.HostCgroupPath) != "" {
					candidates = append(candidates, resolveHostCgroupDir(state.HostCgroupPath))
				}
				for _, cgPath := range state.AgentFreezeCgroupPaths {
					candidates = append(candidates, resolveHostCgroupDir(cgPath))
				}
				for _, dir := range candidates {
					if dir == "" || slices.Contains(errFrozenDirs, dir) {
						continue
					}
					frozen, freezeErr := freezeHostCgroup(dir)
					if freezeErr != nil {
						log.V(1).Info("Unable to freeze host cgroup before killing failed GPU capture target",
							"cgroup_dir", dir,
							"error", freezeErr,
						)
					} else if frozen {
						errFrozenDirs = append(errFrozenDirs, dir)
					}
				}
			}
			defer func() {
				for _, dir := range errFrozenDirs {
					_ = unfreezeHostCgroup(dir)
				}
			}()
			killTargets("gpu_capture_error")
			if releaseQuiesced != nil {
				releaseQuiesced()
			}
			for _, dir := range errFrozenDirs {
				_ = unfreezeHostCgroup(dir)
			}
			return timings, err
		}
		if releaseQuiesced != nil {
			releaseQuiesced()
		}
		if data != nil && data.CuInterpose.UsesCoordinator() && state != nil && !CheckpointNeedsSourceKill(err) {
			resumeCtx, cancelResume := context.WithTimeout(context.Background(), 5*time.Second)
			_ = resumeCuInterposeHooksFunc(resumeCtx, coordinatorTarget(state.PID, data.CuInterpose.PIDs))
			cancelResume()
		}
		return timings, err
	}
	timings.CUDACheckpointDuration = gpuDuration
	if !keepRunning && state != nil && strings.TrimSpace(state.RootFS) != "" &&
		(len(state.CUDAHostPIDs) > 0 || (data != nil && data.CuInterpose.UsesCoordinator())) {
		controlDir := filepath.Join(state.RootFS, podcontract.SnapshotControlMountPath)
		_ = snapshotruntime.RemoveControlSentinel(controlDir, podcontract.RestoreCompleteFile)
	}

	// Freeze the host cgroup(s) while target threads are still TASK_TRACED so they
	// transition directly from ptrace detach into the kernel cgroup freezer with
	// zero userspace instruction execution. When CRIU single-cgroup freeze is
	// disabled (sibling cgroups, nested sub-cgroups, or multi-hop proxy init),
	// freeze all AgentFreezeCgroupPaths and arm SeizeBarrierThawOptions so CRIU
	// thaws them right after PTRACE_SEIZE before compel_infect runs.
	var frozenCgroupDirs []string
	var freezeMarkerPaths []string
	var fatalFreezeErr error
	useSeizeBarrierThaw := false
	recordDumpFreezeMarker := func(cgRel string) {
		if strings.TrimSpace(cgRel) == "" {
			return
		}
		if _, mPath, mErr := snapshotruntime.PersistFrozenPodSliceMarker(
			snapshotruntime.FrozenPodSlicesMarkerDir, cgRel, nil, log,
		); mErr == nil && mPath != "" && !slices.Contains(freezeMarkerPaths, mPath) {
			freezeMarkerPaths = append(freezeMarkerPaths, mPath)
		}
	}
	removeDumpFreezeMarkers := func() {
		for _, mPath := range freezeMarkerPaths {
			_ = os.Remove(mPath)
		}
		freezeMarkerPaths = nil
	}
	if state == nil {
		log.V(1).Info("Checkpoint state nil; skipping pre-detach cgroup freeze")
	} else if strings.TrimSpace(state.HostCgroupPath) != "" {
		candidateDir := resolveHostCgroupDir(state.HostCgroupPath)
		recordDumpFreezeMarker(state.HostCgroupPath)
		frozen, freezeErr := freezeHostCgroup(candidateDir)
		switch {
		case errors.Is(freezeErr, snapshotruntime.ErrRefuseSelfCgroupFreeze):
			fatalFreezeErr = freezeErr
		case freezeErr != nil:
			log.Info("Unable to pre-freeze host cgroup before ptrace detach; falling back to CRIU freeze",
				"cgroup_dir", candidateDir,
				"error", freezeErr,
			)
		case !frozen:
			log.V(1).Info("Host cgroup v2 freeze file absent; falling back to standard ptrace detach before CRIU dump",
				"cgroup_dir", candidateDir,
			)
		default:
			frozenCgroupDirs = append(frozenCgroupDirs, candidateDir)
		}
	} else if len(state.AgentFreezeCgroupPaths) > 0 {
		useSeizeBarrierThaw = true
		for _, cgPath := range state.AgentFreezeCgroupPaths {
			candidateDir := resolveHostCgroupDir(cgPath)
			if candidateDir == "" || slices.Contains(frozenCgroupDirs, candidateDir) {
				continue
			}
			recordDumpFreezeMarker(cgPath)
			frozen, freezeErr := freezeHostCgroup(candidateDir)
			if errors.Is(freezeErr, snapshotruntime.ErrRefuseSelfCgroupFreeze) {
				fatalFreezeErr = freezeErr
				break
			}
			if freezeErr != nil {
				log.Info("Unable to pre-freeze multi-cgroup path before ptrace detach",
					"cgroup_dir", candidateDir,
					"error", freezeErr,
				)
				continue
			}
			if frozen {
				frozenCgroupDirs = append(frozenCgroupDirs, candidateDir)
			}
		}
	} else {
		log.V(1).Info("Host cgroup path empty; falling back to standard ptrace detach before CRIU dump")
	}

	unfreezeStateCgroup := func() {
		for _, dir := range frozenCgroupDirs {
			_ = unfreezeHostCgroup(dir)
		}
		if state != nil {
			if strings.TrimSpace(state.HostCgroupPath) != "" {
				_ = unfreezeHostCgroup(resolveHostCgroupDir(state.HostCgroupPath))
			}
			for _, cgPath := range state.AgentFreezeCgroupPaths {
				_ = unfreezeHostCgroup(resolveHostCgroupDir(cgPath))
			}
		}
		removeDumpFreezeMarkers()
	}
	defer func() {
		for _, dir := range frozenCgroupDirs {
			_ = unfreezeHostCgroup(dir)
		}
		removeDumpFreezeMarkers()
	}()

	abortAfterGPUCapture := func(reason string) {
		if !keepRunning {
			killTargets(reason)
		}
		unfreezeStateCgroup()
		rollbackCheckpointedGPUFunc(ctx, data, state, checkpointDir, cudaJobFile, log, keepRunning)
	}

	if releaseQuiesced != nil {
		releaseQuiesced()
	}
	if fatalFreezeErr != nil {
		abortAfterGPUCapture("refuse_self_cgroup_freeze")
		return timings, fatalFreezeErr
	}
	for _, dir := range frozenCgroupDirs {
		if err := waitHostCgroupFrozen(ctx, dir, log); err != nil {
			abortAfterGPUCapture("wait_cgroup_frozen")
			return timings, fmt.Errorf("wait for cgroup freeze after ptrace detach: %w", err)
		}
	}

	gangHookRefreshed := false
	if beforeCRIUDump != nil {
		var (
			hadGang       bool
			preCount      int
			preTuples     []string
			preTrunc      bool
			prePeerVIPs   []string
			preCPUCount   int
			preNUMALayout string
			preAffLen     int
		)
		if data != nil && data.Gang != nil {
			hadGang = true
			preCount = data.Gang.SocketCount
			preTuples = slices.Clone(data.Gang.SocketTuples)
			preTrunc = data.Gang.SocketTuplesTruncated
			prePeerVIPs = slices.Clone(data.Gang.PeerVIPs)
			preCPUCount = data.Gang.CPUCount
			preNUMALayout = data.Gang.NUMALayout
			preAffLen = len(data.Gang.ThreadAffinities)
		}
		if err := beforeCRIUDump(ctx); err != nil {
			abortAfterGPUCapture("before_criu_dump_hook")
			return timings, fmt.Errorf("before CRIU dump hook: %w", err)
		}
		if data != nil && data.Gang != nil && (!hadGang ||
			data.Gang.SocketCount != preCount ||
			data.Gang.SocketTuplesTruncated != preTrunc ||
			!slices.Equal(data.Gang.SocketTuples, preTuples) ||
			!slices.Equal(data.Gang.PeerVIPs, prePeerVIPs) ||
			data.Gang.CPUCount != preCPUCount ||
			data.Gang.NUMALayout != preNUMALayout ||
			len(data.Gang.ThreadAffinities) != preAffLen) {
			gangHookRefreshed = true
		}
	}

	var criuDumpDuration time.Duration
	if executeCRIUDumpFunc != nil {
		if ps := criuOpts.GetPs(); ps != nil && ps.Fd != nil && ps.GetFd() >= 0 {
			if err := criu.ClearCloexec(uintptr(ps.GetFd())); err != nil {
				abortAfterGPUCapture("clear_cloexec")
				return timings, err
			}
		}
		criuDumpDuration, err = executeCRIUDumpFunc(criuOpts, checkpointDir, criuSettings, log)
	} else {
		dumpRunOpts := &criu.DumpRunOptions{
			PageServerFile:  pageServerFile,
			SkipOrphanEpoll: skipOrphanEpoll,
		}
		if pageServerFile == nil {
			if ps := criuOpts.GetPs(); ps != nil && ps.Fd != nil && ps.GetFd() >= 0 {
				if err := criu.ClearCloexec(uintptr(ps.GetFd())); err != nil {
					abortAfterGPUCapture("clear_cloexec")
					return timings, err
				}
			}
		}
		if useSeizeBarrierThaw && len(frozenCgroupDirs) > 0 && state != nil && state.PID > 0 {
			dumpRunOpts.SeizeThaw = &criu.SeizeBarrierThawOptions{
				HostProcRoot:     snapshotruntime.HostProcPath,
				FrozenCgroupDirs: slices.Clone(frozenCgroupDirs),
				DumpTreeTIDs:     collectDumpTreeTIDs(state),
			}
		}
		criuDumpDuration, err = executeCRIUDumpWithOptsFunc(ctx, criuOpts, checkpointDir, criuSettings, dumpRunOpts, log)
	}
	if err != nil {
		abortAfterGPUCapture("criu_dump_error")
		return timings, err
	}
	timings.CRIUDumpDuration = criuDumpDuration

	// Re-freeze HostCgroupPath and all AgentFreezeCgroupPaths right after CRIU dump
	// (including Hop-2+ and multi-cgroup captures where SeizeBarrierThawOptions thawed
	// cgroups mid-dump) and hold them frozen until overlay and emptyDir capture finish
	// so no concurrent exec session can mutate container paths during rootfs archiving.
	if state != nil {
		var postDumpPaths []string
		if strings.TrimSpace(state.HostCgroupPath) != "" {
			postDumpPaths = append(postDumpPaths, state.HostCgroupPath)
		}
		postDumpPaths = append(postDumpPaths, state.AgentFreezeCgroupPaths...)
		for _, cgPath := range postDumpPaths {
			candidateDir := resolveHostCgroupDir(cgPath)
			if candidateDir == "" {
				continue
			}
			recordDumpFreezeMarker(cgPath)
			frozen, freezeErr := freezeHostCgroup(candidateDir)
			if errors.Is(freezeErr, snapshotruntime.ErrRefuseSelfCgroupFreeze) {
				abortAfterGPUCapture("refuse_self_cgroup_freeze_post_dump")
				return timings, freezeErr
			}
			if freezeErr != nil {
				log.Info("Unable to re-freeze host cgroup for post-dump overlay capture",
					"cgroup_dir", candidateDir,
					"error", freezeErr,
				)
				continue
			}
			if frozen {
				if !slices.Contains(frozenCgroupDirs, candidateDir) {
					frozenCgroupDirs = append(frozenCgroupDirs, candidateDir)
				}
				if wErr := waitHostCgroupFrozen(ctx, candidateDir, log); wErr != nil && !errors.Is(wErr, os.ErrNotExist) {
					abortAfterGPUCapture("wait_cgroup_frozen_post_dump")
					return timings, fmt.Errorf("wait for post-dump cgroup freeze before overlay capture: %w", wErr)
				}
			}
		}
	}

	lsmLabels, lsmErr := criu.ReadRecordedLSMLabels(checkpointDir)
	if lsmErr != nil {
		abortAfterGPUCapture("read_lsm_labels")
		return timings, fmt.Errorf("read recorded LSM labels from dump: %w", lsmErr)
	}
	if sigErr := criu.CheckPendingFatalSignals(checkpointDir); sigErr != nil {
		abortAfterGPUCapture("pending_fatal_signal")
		return timings, fmt.Errorf("post-dump signal safety check: %w", sigErr)
	}
	manifestNeedsWrite := false
	if data != nil && len(lsmLabels) > 0 {
		data.LSMLabels = lsmLabels
		manifestNeedsWrite = true
	}
	if data != nil && data.Gang != nil {
		if gangHookRefreshed {
			manifestNeedsWrite = true
		}
		gangFilter, gfErr := criu.GangSocketFilterFromManifest(data)
		if gfErr != nil {
			log.Info("Unable to compile gang socket filter after dump; keeping pre-freeze socket count", "error", gfErr)
		} else if gangFilter != nil {
			count, cntErr := countPreservedGangSocketsFunc(checkpointDir, gangFilter)
			if cntErr != nil {
				log.Info("Unable to count preserved gang sockets in files.img; keeping pre-freeze socket count", "error", cntErr)
			} else if count != data.Gang.SocketCount {
				if len(data.Gang.SocketTuples) > 0 || data.Gang.SocketTuplesTruncated {
					log.Info("Warning: preserved gang socket count in files.img differs from manifest; invalidating stale socket tuples",
						"manifestSocketCount", data.Gang.SocketCount,
						"preservedSocketCount", count,
						"tupleCount", len(data.Gang.SocketTuples),
						"tuplesTruncated", data.Gang.SocketTuplesTruncated,
					)
				}
				data.Gang.SocketCount = count
				data.Gang.SocketTuples = nil
				data.Gang.SocketTuplesTruncated = false
				manifestNeedsWrite = true
			}
		}
		if len(data.Gang.ThreadAffinities) > 0 {
			manifestNeedsWrite = true
		}
	}
	if data != nil && manifestNeedsWrite && data.Artifact.ContentUID != "" {
		if err := types.WriteManifest(checkpointDir, data); err != nil {
			abortAfterGPUCapture("write_post_dump_manifest")
			return timings, fmt.Errorf("update checkpoint manifest after dump: %w", err)
		}
	}

	if state != nil && (state.UpperDir != "" || state.OCISpec != nil) {
		overlayCaptureStart := time.Now()
		if state.UpperDir != "" {
			var overlayCfg types.OverlayManifest
			if data != nil {
				overlayCfg = data.Overlay
			}
			if err := captureOverlayFunc(state.UpperDir, overlayCfg, checkpointDir, log); err != nil {
				abortAfterGPUCapture("capture_overlay")
				return nil, err
			}
		}
		if state.OCISpec != nil {
			if err := snapshotruntime.CaptureEmptyDirVolumesWithPodSpecs(state.RootFS, state.OCISpec, state.PodEmptyDirMounts, state.SharedEmptyDirMountPaths, checkpointDir, log); err != nil {
				abortAfterGPUCapture("capture_emptydir_volumes")
				return nil, fmt.Errorf("capture pod-local emptyDir volumes: %w", err)
			}
		}
		timings.OverlayCaptureDuration = time.Since(overlayCaptureStart)
	}

	unfreezeStateCgroup()
	return timings, nil
}

// captureOverlay records the upperdir's rootfs diff and deleted files for a
// dump in checkpointDir.
//
// Overlay rootfs diff and whiteout capture fail closed: silently
// dropping upperdir writes or deletions (for example on ENOSPC) would lose
// closed files written by the training job before checkpoint.
func captureOverlay(upperDir string, overlay types.OverlayManifest, checkpointDir string, log logr.Logger) error {
	referenced, err := criu.ReadReferencedPaths(checkpointDir)
	if err != nil {
		return fmt.Errorf("read the files the dump references: %w", err)
	}
	exclusions := overlay.Exclusions
	exclusions.Exclusions = append(slices.Clone(exclusions.Exclusions), "./var/criu-work", "var/criu-work")
	diff, err := snapshotruntime.CaptureRootfsDiff(upperDir, checkpointDir, snapshotruntime.RootfsDiffOptions{
		Exclusions:     exclusions,
		BindMountDests: overlay.BindMountDests,
		Keep:           referenced,
	})
	if err != nil {
		return fmt.Errorf("capture rootfs diff: %w", err)
	}
	if len(diff.Kept) > 0 {
		log.Info("Kept referenced files matched by rootfs exclusions",
			"count", len(diff.Kept), "bytes", diff.KeptBytes, "paths", diff.Kept[:min(len(diff.Kept), 20)])
	}
	return nil
}

func captureGPU(ctx context.Context, data *types.CheckpointManifest, state *types.CheckpointContainerSnapshot,
	checkpointDir, cudaJobFile string, log logr.Logger, gpu *pagebroker.CustomStorageExecution,
) (time.Duration, error) {
	if len(state.CUDAHostPIDs) == 0 {
		return 0, nil
	}
	if data.CuInterpose.UsesCoordinator() {
		// Stream owned GPU carriers to sidecar files and remove shared mappings before
		// either CUDA checkpoint path locks the processes. All CUDA ranks are already
		// atomically quiesced by QuiesceProcessTreeForCuInterpose prior to inspectCuInterpose
		// and released immediately after captureGPU returns.
		if err := cuda.PrepareCuInterpose(ctx, coordinatorTarget(state.PID, data.CuInterpose.PIDs), checkpointDir); err != nil {
			return 0, fmt.Errorf("prepare cuinterpose: %w", err)
		}
	}
	if data.CUDA.CustomStorage {
		if gpu == nil {
			return 0, fmt.Errorf("missing PageBroker CustomStorage execution context")
		}
		pidfds, err := snapshotruntime.OpenProcessHandles(state.CUDAHostPIDs)
		if err != nil {
			return 0, err
		}
		defer func() {
			for _, file := range pidfds {
				file.Close()
			}
		}()
		start := time.Now()
		result, err := gpu.Checkpoint(ctx, state.CUDANSPIDs, state.CUDAHostPIDs, pidfds)
		if err != nil {
			return 0, fmt.Errorf("PageBroker GPU checkpoint: %w", err)
		}
		logGPUResult(log, result)
		return time.Since(start), nil
	}
	timings, err := cuda.CheckpointProcessTree(ctx, state.CUDAHostPIDs, cudaJobFile, checkpointDir, log)
	if err != nil {
		return 0, fmt.Errorf("CUDA checkpoint failed: %w", err)
	}
	return timings.TotalDuration, nil
}

// abortPageBrokerTransaction runs Abort with the shared release timeout.
func abortPageBrokerTransaction(broker pagebroker.Client, transactionID string) error {
	abortCtx, cancel := context.WithTimeout(context.Background(), pageBrokerAbortTimeout)
	defer cancel()
	return broker.Abort(abortCtx, transactionID)
}

func abortCheckpointTransaction(broker pagebroker.Client, transactionID string, cause error) error {
	if err := abortPageBrokerTransaction(broker, transactionID); err != nil {
		cause = errors.Join(cause, fmt.Errorf("abort PageBroker checkpoint %q: %w", transactionID, err))
	}
	return cause
}

func prepareCheckpoint(ctx context.Context, broker pagebroker.Client, transactionID, destination string, gpuContext *pagebroker.GpuContext) (string, *pagebroker.CustomStorageExecution, error) {
	if broker.ControlSocketPath == "" {
		tmpRoot := filepath.Join(filepath.Dir(destination), ".tmp")
		if err := os.MkdirAll(tmpRoot, 0755); err != nil {
			return "", nil, fmt.Errorf("create direct checkpoint staging root: %w", err)
		}
		tmpDir := filepath.Join(tmpRoot, transactionID)
		if err := os.MkdirAll(tmpDir, 0755); err != nil {
			return "", nil, fmt.Errorf("create direct checkpoint staging dir: %w", err)
		}
		return tmpDir, nil, nil
	}
	if gpuContext == nil {
		directory, err := broker.PrepareCheckpoint(ctx, transactionID, destination)
		return directory, nil, err
	}
	return broker.PrepareGPUCheckpoint(ctx, transactionID, destination, gpuContext)
}

// prepareCheckpointTarget prepares the PageBroker transaction for a bound (artifact-addressed)
// or legacy (filesystem) checkpoint destination.
func prepareCheckpointTarget(ctx context.Context, broker pagebroker.Client, transactionID string, bound bool, target *pagebroker.ArtifactTarget, destination string, gpuContext *pagebroker.GpuContext) (string, *pagebroker.CustomStorageExecution, error) {
	switch {
	case bound && gpuContext != nil:
		return broker.PrepareGPUArtifactCheckpoint(ctx, transactionID, target, nil, gpuContext)
	case bound:
		directory, err := broker.PrepareArtifactCheckpoint(ctx, transactionID, target, nil)
		return directory, nil, err
	default:
		return prepareCheckpoint(ctx, broker, transactionID, destination, gpuContext)
	}
}

// commitCheckpointArtifact commits the PageBroker transaction, publishing an artifact for a
// bound checkpoint or finalizing the legacy filesystem destination otherwise.
func commitCheckpointArtifact(ctx context.Context, broker pagebroker.Client, transactionID string, bound bool, storeID, tmpDir, finalDir string) (*pagebroker.PublishedArtifact, error) {
	if broker.ControlSocketPath == "" {
		if err := os.MkdirAll(filepath.Dir(finalDir), 0755); err != nil {
			return nil, fmt.Errorf("create checkpoint parent dir: %w", err)
		}
		if err := os.RemoveAll(finalDir); err != nil {
			return nil, fmt.Errorf("remove old checkpoint dir: %w", err)
		}
		if err := os.Rename(tmpDir, finalDir); err != nil {
			return nil, fmt.Errorf("finalize checkpoint dir: %w", err)
		}
		return nil, nil
	}
	if bound {
		return broker.CommitCheckpoint(ctx, transactionID, storeID)
	}
	return nil, broker.Commit(ctx, transactionID)
}

func logGPUResult(log logr.Logger, result *pagebroker.GpuComplete) {
	for _, participant := range result.GetParticipants() {
		log.Info("PageBroker GPU participant complete", "captured_pid", participant.CapturedPid,
			"bytes", participant.Bytes)
	}
}

func hasProcessOutsideCgroup(pids []int, rootCgPath string, resolveCg func(int) (string, error)) bool {
	cleanRoot := strings.TrimSuffix(rootCgPath, "/")
	if cleanRoot == "" || cleanRoot == "/" {
		return false
	}
	prefix := cleanRoot + "/"
	for _, p := range pids {
		childCg, err := resolveCg(p)
		if err != nil || childCg == "" {
			continue
		}
		cleanChild := strings.TrimSuffix(childCg, "/")
		if cleanChild != cleanRoot && !strings.HasPrefix(cleanChild, prefix) {
			return true
		}
	}
	return false
}

func hasProcessInNestedSubCgroup(pids []int, rootCgPath string, resolveCg func(int) (string, error)) bool {
	cleanRoot := strings.TrimSuffix(rootCgPath, "/")
	if cleanRoot == "" || cleanRoot == "/" {
		return false
	}
	prefix := cleanRoot + "/"
	for _, p := range pids {
		childCg, err := resolveCg(p)
		if err != nil || childCg == "" {
			continue
		}
		cleanChild := strings.TrimSuffix(childCg, "/")
		if cleanChild != cleanRoot && strings.HasPrefix(cleanChild, prefix) {
			return true
		}
	}
	return false
}

func collectAgentFreezeCgroupPaths(initCgPath string, pids []int, resolveCg func(int) (string, error)) []string {
	out, _ := collectAgentFreezeCgroupPathsChecked(initCgPath, pids, resolveCg)
	return out
}

func collectAgentFreezeCgroupPathsChecked(initCgPath string, pids []int, resolveCg func(int) (string, error)) ([]string, error) {
	var out []string
	add := func(cg string) error {
		trimmed := strings.TrimSpace(cg)
		if trimmed == "" {
			return nil
		}
		if trimmed == "/" {
			return checkFreezeCgroupSafeFunc("/")
		}
		clean := strings.TrimSuffix(trimmed, "/")
		if err := checkFreezeCgroupSafeFunc(clean); err != nil {
			return err
		}
		if !slices.Contains(out, clean) {
			out = append(out, clean)
		}
		return nil
	}
	if err := add(initCgPath); err != nil {
		return nil, err
	}
	for _, p := range pids {
		if cg, err := resolveCg(p); err == nil {
			if addErr := add(cg); addErr != nil {
				return nil, addErr
			}
		}
	}
	return out, nil
}

func isContainerRootReadOnly(ociSpec *specs.Spec, mountInfo []types.MountInfo) bool {
	if ociSpec != nil && ociSpec.Root != nil && ociSpec.Root.Readonly {
		return true
	}
	for _, m := range mountInfo {
		if m.MountPoint == "/" && m.ReadOnly {
			return true
		}
	}
	return false
}

func collectDumpTreeTIDs(state *types.CheckpointContainerSnapshot) map[int][]int {
	pids := resolveTargetHostPIDs(state)
	if len(pids) == 0 {
		return nil
	}
	out := make(map[int][]int, len(pids))
	for _, pid := range pids {
		taskDir := filepath.Join(snapshotruntime.HostProcPath, strconv.Itoa(pid), "task")
		entries, err := os.ReadDir(taskDir)
		if err != nil {
			continue
		}
		var tids []int
		for _, e := range entries {
			if tid, convErr := strconv.Atoi(e.Name()); convErr == nil && tid > 0 {
				tids = append(tids, tid)
			}
		}
		if len(tids) > 0 {
			slices.Sort(tids)
			out[pid] = tids
		}
	}
	return out
}
