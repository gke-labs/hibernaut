// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// Modifications Copyright 2026 Google LLC
// SPDX-License-Identifier: Apache-2.0

package executor

import (
	"context"
	"encoding/binary"
	"errors"
	"fmt"
	"io"
	"net"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"golang.org/x/sys/unix"

	"github.com/checkpoint-restore/go-criu/v8/crit/images/creds"
	criu_core "github.com/checkpoint-restore/go-criu/v8/crit/images/criu-core"
	criurpc "github.com/checkpoint-restore/go-criu/v8/rpc"
	"github.com/go-logr/logr"
	"github.com/go-logr/logr/funcr"
	specs "github.com/opencontainers/runtime-spec/specs-go"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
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
)

type checkpointPathRuntime struct{}

func (checkpointPathRuntime) ResolveContainer(context.Context, string) (int, *specs.Spec, error) {
	return 0, nil, errors.New("stop after path preparation")
}

func (checkpointPathRuntime) ResolveContainerIDByPod(context.Context, string, string, string) (string, error) {
	return "", errors.New("not implemented")
}

func (checkpointPathRuntime) ResolveContainerByPod(context.Context, string, string, string) (int, *specs.Spec, error) {
	return 0, nil, errors.New("not implemented")
}

func (checkpointPathRuntime) ResolveContainerImageID(context.Context, string) (string, error) {
	return "", errors.New("not implemented")
}

func (checkpointPathRuntime) ResolveContainerPodUID(context.Context, string) (string, error) {
	return "", errors.New("not implemented")
}

func (checkpointPathRuntime) TerminateContainer(context.Context, string) error {
	return errors.New("not implemented")
}

func (checkpointPathRuntime) Close() error { return nil }

type checkpointImageRuntime struct {
	checkpointPathRuntime
}

func (checkpointImageRuntime) ResolveContainer(context.Context, string) (int, *specs.Spec, error) {
	return 1, &specs.Spec{}, nil
}

func (checkpointImageRuntime) ResolveContainerImageID(context.Context, string) (string, error) {
	return "", errors.New("runtime image unavailable")
}

func TestCheckpointDoesNotCreateArtifactsBeforeInspection(t *testing.T) {
	cfg := &types.AgentConfig{Storage: types.StorageSpec{BasePath: t.TempDir()}}
	finalDir, err := nsmount.ResolveArtifactPath(cfg.Storage.BasePath, "content-uid", "main")
	require.NoError(t, err)

	_, err = Checkpoint(context.Background(), checkpointPathRuntime{}, logr.Discard(), CheckpointRequest{
		ContentUID:    "content-uid",
		ContainerName: "main",
	}, cfg)
	require.ErrorContains(t, err, "stop after path preparation")
	assert.NoDirExists(t, filepath.Dir(finalDir))
	assert.NoDirExists(t, filepath.Join(cfg.Storage.BasePath, "artifacts", "content-uid", ".tmp"))
}

func TestInspectContainerToleratesUnreadableRuntimeImageID(t *testing.T) {
	var logged []string
	log := funcr.New(func(_, args string) { logged = append(logged, args) }, funcr.Options{})

	_, _, err := inspectContainer(
		context.Background(),
		checkpointImageRuntime{},
		log,
		CheckpointRequest{ContainerID: "container-id"},
	)

	// The fake runtime has no rootfs to offer, so inspection still fails - but
	// after the image ID rather than on it.
	require.ErrorContains(t, err, "failed to get rootfs")
	require.Len(t, logged, 1)
	assert.Contains(t, logged[0], "this checkpoint will not record it")
	assert.Contains(t, logged[0], "runtime image unavailable")
}

func TestConfigureCheckpointRecordsRuntimeImageID(t *testing.T) {
	checkpointDir := t.TempDir()
	_, _, err := configureCheckpoint(
		logr.Discard(),
		&types.CheckpointContainerSnapshot{
			PID:        42,
			ImageID:    "sha256:runtime-content",
			RootFS:     "/",
			NetNSInode: 7,
		},
		CheckpointRequest{
			ContentUID:    "content-uid",
			ContainerID:   "container-id",
			ContainerName: "main",
			Pod: compat.Environment{
				Image:   "registry.example/workload:latest",
				ImageID: "sha256:kubelet-alias",
			},
		},
		&types.AgentConfig{},
		checkpointDir,
		false,
	)
	require.NoError(t, err)

	manifest, err := types.ReadManifest(checkpointDir)
	require.NoError(t, err)
	assert.Equal(t, "registry.example/workload:latest", manifest.K8s.Image)
	assert.Equal(t, "sha256:runtime-content", manifest.K8s.ImageID)
}

func TestGPUCheckpointCannotFallBackWhenExecutionIsMissing(t *testing.T) {
	_, err := captureCheckpoint(context.Background(), nil, &types.CRIUSettings{}, &types.CheckpointManifest{CUDA: types.CUDAManifest{CustomStorage: true}},
		&types.CheckpointContainerSnapshot{CUDAHostPIDs: []int{12}, CUDANSPIDs: []int{12}},
		t.TempDir(), "", logr.Discard(), nil, nil)
	require.ErrorContains(t, err, "missing PageBroker CustomStorage execution context")
}

const pageBrokerTestTimeout = 5 * time.Second

func listenPageBroker(t *testing.T) *net.UnixListener {
	t.Helper()
	listener, err := net.ListenUnix("unix", &net.UnixAddr{Name: filepath.Join(t.TempDir(), "broker.sock"), Net: "unix"})
	require.NoError(t, err)
	require.NoError(t, listener.SetDeadline(time.Now().Add(pageBrokerTestTimeout)))
	t.Cleanup(func() { _ = listener.Close() })
	return listener
}

func readPageBrokerTestRequest(connection net.Conn) (*pagebroker.Request, error) {
	if err := connection.SetDeadline(time.Now().Add(pageBrokerTestTimeout)); err != nil {
		return nil, err
	}
	var size uint32
	if err := binary.Read(connection, binary.BigEndian, &size); err != nil {
		return nil, err
	}
	message := make([]byte, size)
	if _, err := io.ReadFull(connection, message); err != nil {
		return nil, err
	}
	request := new(pagebroker.Request)
	if err := proto.Unmarshal(message, request); err != nil {
		return nil, err
	}
	return request, nil
}

func replyPageBrokerTest(connection net.Conn, request *pagebroker.Request, response *pagebroker.Response) error {
	response.RequestId = request.RequestId
	response.TransactionId = request.TransactionId
	message, err := proto.Marshal(response)
	if err != nil {
		return err
	}
	header := make([]byte, 4)
	binary.BigEndian.PutUint32(header, uint32(len(message)))
	if request.GetRequestBrokerPidfd() && (response.GetDirectCheckpointDirectory() != nil || response.GetStagedCheckpointDirectory() != nil ||
		response.GetDirectRestoreReady() != nil || response.GetStagedRestoreDirectory() != nil) {
		fd, err := unix.PidfdOpen(os.Getpid(), 0)
		if err != nil {
			return err
		}
		defer unix.Close(fd)
		if _, _, err := connection.(*net.UnixConn).WriteMsgUnix(header, unix.UnixRights(fd), nil); err != nil {
			return err
		}
	} else if _, err := connection.Write(header); err != nil {
		return err
	}
	_, err = connection.Write(message)
	return err
}

func waitPageBrokerTest(t *testing.T, result <-chan error) {
	t.Helper()
	select {
	case err := <-result:
		require.NoError(t, err)
	case <-time.After(pageBrokerTestTimeout):
		t.Fatal("PageBroker test server did not finish")
	}
}

func TestCheckpointPreparationFailure(t *testing.T) {
	// Supply only inspection data. Preparation and deferred cleanup use the real
	// client with forced failures. No runtime, CRIU, or GPU execution is tested.
	workingDirectory := t.TempDir()
	t.Chdir(workingDirectory)
	for _, format := range []string{"staged", "custom-storage"} {
		for _, outcome := range []struct{ preparation, cleanup string }{
			{"rejected", "confirmed"},
			{"rejected", "not-found"},
			{"rejected", "lost-reply"},
			{"lost-reply", "confirmed"},
			{"lost-reply", "not-found"},
			{"lost-reply", "lost-reply"},
		} {
			preparation, cleanup := outcome.preparation, outcome.cleanup
			t.Run(format+"/"+preparation+"/"+cleanup, func(t *testing.T) {
				listener := listenPageBroker(t)
				cfg := &types.AgentConfig{
					Storage:                types.StorageSpec{BasePath: t.TempDir()},
					PageBroker:             types.PageBrokerSpec{ControlSocketPath: listener.Addr().String()},
					CustomStorageAvailable: format == "custom-storage",
				}
				req := CheckpointRequest{ContentUID: "content-uid", ContainerName: "main"}
				destination, err := nsmount.ResolveArtifactPath(cfg.Storage.BasePath, req.ContentUID, req.ContainerName)
				require.NoError(t, err)
				ctx, cancel := context.WithTimeout(context.Background(), pageBrokerTestTimeout)
				defer cancel()
				transactionID := ""
				exchange := func(phase string) error {
					connection, err := listener.Accept()
					if err != nil {
						return err
					}
					defer connection.Close()
					request, err := readPageBrokerTestRequest(connection)
					if err != nil {
						return err
					}
					response := &pagebroker.Response{}
					switch phase {
					case "prepare":
						received := request.GetPrepareStagedCheckpoint().GetDestination().GetFilesystem().GetDirectory()
						if format == "custom-storage" {
							received = request.GetPrepareDirectCheckpoint().GetDestination().GetFilesystem().GetDirectory()
						}
						transactionID = request.GetTransactionId()
						if received != destination || transactionID == "" {
							return fmt.Errorf("unexpected checkpoint preparation: %v", request)
						}
						if preparation == "lost-reply" {
							return nil
						}
						response.Result = &pagebroker.Response_Failure{Failure: &pagebroker.Failure{
							Code: pagebroker.Failure_STORAGE_ERROR.Enum(), Message: proto.String("storage unavailable"),
						}}
					case "abort":
						if request.GetAbort() == nil || request.GetTransactionId() != transactionID {
							return fmt.Errorf("expected Abort for %q, got %v", transactionID, request)
						}
						if cleanup == "lost-reply" {
							return nil
						}
						response.Result = &pagebroker.Response_AbortComplete{AbortComplete: &pagebroker.AbortComplete{}}
						if cleanup == "not-found" {
							response.Result = &pagebroker.Response_Failure{Failure: &pagebroker.Failure{Code: pagebroker.Failure_TRANSACTION_NOT_FOUND.Enum()}}
						}
					}
					return replyPageBrokerTest(connection, request, response)
				}
				server := make(chan error, 1)
				go func() {
					defer listener.Close()
					for _, phase := range []string{"prepare", "abort"} {
						if err := exchange(phase); err != nil {
							server <- err
							return
						}
					}
					server <- nil
				}()
				_, err = checkpoint(ctx, nil, logr.Discard(), req, cfg,
					func(context.Context, snapshotruntime.Runtime, logr.Logger, CheckpointRequest) (*types.CheckpointContainerSnapshot, time.Duration, error) {
						state := &types.CheckpointContainerSnapshot{PID: -1, RootFS: workingDirectory}
						if format == "custom-storage" {
							state.CUDAHostPIDs = []int{-1}
							state.CUDANSPIDs = []int{12}
							state.GPUs = compat.GPUInfo{Devices: []compat.GPUDevice{{UUID: "GPU-source"}}}
						}
						return state, 0, nil
					})
				waitPageBrokerTest(t, server)
				require.ErrorContains(t, err, "prepare PageBroker checkpoint")
				if preparation == "rejected" {
					assert.ErrorContains(t, err, "STORAGE_ERROR: storage unavailable")
				} else {
					assert.ErrorContains(t, err, "prepare PageBroker checkpoint: read PageBroker response: EOF")
					assert.ErrorIs(t, err, io.EOF)
				}
				if cleanup == "confirmed" {
					assert.NotContains(t, err.Error(), "abort PageBroker checkpoint")
				} else {
					assert.ErrorContains(t, err, "abort PageBroker checkpoint")
					if cleanup == "not-found" {
						assert.ErrorContains(t, err, "TRANSACTION_NOT_FOUND")
					} else {
						assert.ErrorContains(t, err, fmt.Sprintf("abort PageBroker checkpoint %q: read PageBroker response: EOF", transactionID))
						assert.ErrorIs(t, err, io.EOF)
					}
				}
				assert.False(t, CheckpointNeedsSourceKill(err))
				for _, path := range []string{workingDirectory, cfg.Storage.BasePath} {
					entries, err := os.ReadDir(path)
					require.NoError(t, err)
					assert.Empty(t, entries, "preparation failure wrote checkpoint files in %s", path)
				}
			})
		}
	}
}

func TestConfigureCheckpointPreservesNativeAndCoordinatorParticipants(t *testing.T) {
	for _, coordinatorPIDs := range [][]int{{623}, {}} {
		t.Run(fmt.Sprint(coordinatorPIDs), func(t *testing.T) {
			directory := t.TempDir()
			identity := testCuInterposeIdentity()
			identity.PIDs = coordinatorPIDs
			state := &types.CheckpointContainerSnapshot{
				PID: 1001, RootFS: "/", NetNSInode: 7,
				CUDAHostPIDs: []int{1001, 1623}, CUDANSPIDs: []int{1, 623}, CuInterpose: identity,
			}
			_, _, err := configureCheckpoint(logr.Discard(), state,
				CheckpointRequest{ContentUID: "content", ContainerName: "main"}, &types.AgentConfig{}, directory, false)
			require.NoError(t, err)
			manifest, err := types.ReadManifest(directory)
			require.NoError(t, err)
			require.Equal(t, []int{1, 623}, manifest.CUDA.PIDs)
			require.Equal(t, identity, manifest.CuInterpose)
		})
	}
}

// Preparation changes shared state, so it runs only for coordinator participants and
// inside captureCheckpoint, whose errors Checkpoint treats as requiring source termination.
func TestCapturePreparesOnlyCoordinatorParticipants(t *testing.T) {
	for _, tc := range []struct {
		name            string
		coordinatorPIDs []int
		wantError       string
	}{
		// PID -1 makes preparation fail before any coordinator starts.
		{name: "coordinator", coordinatorPIDs: []int{1}, wantError: "prepare cuinterpose"},
		// The cancelled context stops at the native CUDA boundary without a helper.
		{name: "frontend only", coordinatorPIDs: []int{}, wantError: "CUDA checkpoint failed"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			identity := testCuInterposeIdentity()
			identity.PIDs = tc.coordinatorPIDs
			ctx, cancel := context.WithCancel(context.Background())
			if len(tc.coordinatorPIDs) == 0 {
				cancel()
			}
			defer cancel()
			_, err := captureCheckpoint(ctx, nil, &types.CRIUSettings{},
				&types.CheckpointManifest{CuInterpose: identity},
				&types.CheckpointContainerSnapshot{PID: -1, CUDAHostPIDs: []int{1}, CUDANSPIDs: []int{1}},
				t.TempDir(), "", logr.Discard(), nil, nil)
			require.ErrorContains(t, err, tc.wantError)
		})
	}
}

func TestConfigureCheckpointRecordsCuInterposeSocketExclusion(t *testing.T) {
	cfg := &types.AgentConfig{Overlay: types.OverlaySettings{Exclusions: []string{"/var/cache"}}}
	_, data, err := configureCheckpoint(logr.Discard(), &types.CheckpointContainerSnapshot{PID: 42, RootFS: "/", NetNSInode: 7},
		CheckpointRequest{ContentUID: "content", ContainerName: "main"}, cfg, t.TempDir(), false)
	require.NoError(t, err)
	require.Equal(t, []string{"/var/cache", cuda.CuInterposeSocketPattern}, data.Overlay.Exclusions.Exclusions)
}

func TestCheckCuInterposeMountReadOnly(t *testing.T) {
	for _, tc := range []struct {
		name      string
		mounts    []types.MountInfo
		wantError bool
	}{
		{name: "read-only", mounts: []types.MountInfo{{MountPoint: podcontract.CuInterposeMountPath, ReadOnly: true}}},
		{name: "writable", mounts: []types.MountInfo{{MountPoint: podcontract.CuInterposeMountPath}}, wantError: true},
		{name: "writable nested", mounts: []types.MountInfo{{MountPoint: podcontract.CuInterposeMountPath + "/libcuinterpose.so"}}, wantError: true},
		{name: "delivered in image", mounts: []types.MountInfo{{MountPoint: "/models"}}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			err := checkCuInterposeMountReadOnly(tc.mounts)
			if tc.wantError {
				require.ErrorContains(t, err, "must be read-only")
				return
			}
			require.NoError(t, err)
		})
	}
}

func TestCheckpointPageBrokerPrepareFailureDoesNotMutate(t *testing.T) {
	cfg := &types.AgentConfig{
		Storage:    types.StorageSpec{BasePath: t.TempDir()},
		PageBroker: types.PageBrokerSpec{ControlSocketPath: t.TempDir() + "/pagebroker.sock"},
	}

	ctx, cancel := context.WithTimeout(context.Background(), time.Second)
	defer cancel()
	start := time.Now()
	_, err := checkpoint(ctx, checkpointPathRuntime{}, logr.Discard(), CheckpointRequest{
		ContentUID:    "content-uid",
		ContainerName: "main",
	}, cfg, func(context.Context, snapshotruntime.Runtime, logr.Logger, CheckpointRequest) (*types.CheckpointContainerSnapshot, time.Duration, error) {
		return &types.CheckpointContainerSnapshot{}, 0, nil
	})
	require.ErrorContains(t, err, "prepare PageBroker checkpoint")
	assert.NotContains(t, err.Error(), "abort PageBroker checkpoint")
	assert.Less(t, time.Since(start), 3*time.Second)
	assert.False(t, CheckpointNeedsSourceKill(err))
	assert.NoDirExists(t, filepath.Join(cfg.Storage.BasePath, "artifacts"))
}

func TestCheckpointBoundRejectsMalformedStoreIDBeforeDialing(t *testing.T) {
	cfg := &types.AgentConfig{
		Storage:    types.StorageSpec{BasePath: t.TempDir()},
		PageBroker: types.PageBrokerSpec{ControlSocketPath: filepath.Join(t.TempDir(), "pagebroker.sock")},
	}

	_, err := Checkpoint(context.Background(), checkpointPathRuntime{}, logr.Discard(), CheckpointRequest{
		ContentUID:    "content-uid",
		ContainerName: "main",
		StoreID:       "not-a-valid-store-id",
	}, cfg)
	require.ErrorContains(t, err, "validate storage binding")
	assert.NotContains(t, err.Error(), "prepare PageBroker checkpoint")
}

func TestCheckpointBoundSendsArtifactTarget(t *testing.T) {
	storeID := "store-v1-" + fmt.Sprintf("%064x", 1)
	target := &pagebroker.ArtifactTarget{
		StoreId:  storeID,
		Artifact: &pagebroker.ArtifactIdentity{ArtifactUid: "content-uid", ContainerName: "main"},
	}
	listener := listenPageBroker(t)
	server := make(chan error, 1)
	go func() {
		for i := 0; i < 2; i++ {
			connection, err := listener.Accept()
			if err != nil {
				server <- err
				return
			}
			request, err := readPageBrokerTestRequest(connection)
			if err != nil {
				connection.Close()
				server <- err
				return
			}
			response := &pagebroker.Response{}
			if i == 0 {
				prepare := request.GetPrepareStagedCheckpoint()
				if prepare == nil || !proto.Equal(prepare.GetTarget(), target) || prepare.GetDestination() != nil {
					connection.Close()
					server <- fmt.Errorf("wrong bound preparation: %v", request)
					return
				}
				response.Result = &pagebroker.Response_Failure{Failure: &pagebroker.Failure{
					Code: pagebroker.Failure_INVALID_REQUEST.Enum(), Message: proto.String("stop after target validation"),
				}}
			} else {
				if request.GetAbort() == nil {
					connection.Close()
					server <- fmt.Errorf("expected Abort: %v", request)
					return
				}
				response.Result = &pagebroker.Response_AbortComplete{AbortComplete: &pagebroker.AbortComplete{}}
			}
			err = replyPageBrokerTest(connection, request, response)
			connection.Close()
			if err != nil {
				server <- err
				return
			}
		}
		server <- nil
	}()
	cfg := &types.AgentConfig{PageBroker: types.PageBrokerSpec{ControlSocketPath: listener.Addr().String()}}
	ctx, cancel := context.WithTimeout(context.Background(), pageBrokerTestTimeout)
	defer cancel()
	// Inspection precedes preparation; stop at the broker before CUDA or CRIU executes.
	_, err := checkpoint(ctx, nil, logr.Discard(), CheckpointRequest{
		ContentUID: "content-uid", ContainerName: "main", StoreID: storeID,
	}, cfg, func(context.Context, snapshotruntime.Runtime, logr.Logger, CheckpointRequest) (*types.CheckpointContainerSnapshot, time.Duration, error) {
		return &types.CheckpointContainerSnapshot{}, 0, nil
	})
	require.ErrorContains(t, err, "stop after target validation")
	waitPageBrokerTest(t, server)
}

func TestCheckpointNeedsSourceKill(t *testing.T) {
	assert.True(t, CheckpointNeedsSourceKill(checkpointNeedsSourceKill(errors.New("capture failed"))))
	assert.False(t, CheckpointNeedsSourceKill(errors.New("prepare failed")))
}

func TestHasProcessOutsideCgroup(t *testing.T) {
	rootCg := "/kubepods.slice/kubepods-burstable.slice/pod123.slice/cri-containerd-abc.scope"
	t.Run("all descendants inside container cgroup or sub-cgroup", func(t *testing.T) {
		cgroups := map[int]string{
			100: rootCg,
			101: rootCg,
			102: rootCg + "/subtask",
		}
		assert.False(t, hasProcessOutsideCgroup([]int{100, 101, 102}, rootCg, func(pid int) (string, error) {
			return cgroups[pid], nil
		}))
	})

	t.Run("descendant moved into sibling pod sub-cgroup", func(t *testing.T) {
		cgroups := map[int]string{
			100: rootCg,
			101: "/kubepods.slice/kubepods-burstable.slice/pod123.slice/system.slice/worker.scope/daemon",
		}
		assert.True(t, hasProcessOutsideCgroup([]int{100, 101}, rootCg, func(pid int) (string, error) {
			return cgroups[pid], nil
		}))
	})
}

func TestCaptureCheckpointRollsBackGPUOnFailedDump(t *testing.T) {
	origRollback := rollbackCheckpointedGPUFunc
	t.Cleanup(func() { rollbackCheckpointedGPUFunc = origRollback })

	rolledBack := false
	gotLeaveRunning := true
	rollbackCheckpointedGPUFunc = func(_ context.Context, _ *types.CheckpointManifest, _ *types.CheckpointContainerSnapshot, _, _ string, _ logr.Logger, leaveRunning bool) {
		rolledBack = true
		gotLeaveRunning = leaveRunning
	}

	checkpointDir := t.TempDir()
	settings := &types.CRIUSettings{BinaryPath: filepath.Join(checkpointDir, "missing-criu-binary")}
	state := &types.CheckpointContainerSnapshot{PID: 42}
	data := &types.CheckpointManifest{}

	_, err := captureCheckpoint(context.Background(), &criurpc.CriuOpts{}, settings, data, state, checkpointDir, "", logr.Discard(), nil, nil, false)
	require.Error(t, err)
	assert.True(t, rolledBack, "expected failed CRIU dump to trigger GPU checkpoint rollback")
	assert.False(t, gotLeaveRunning, "expected leaveRunning=false to be forwarded to rollbackCheckpointedGPU")
}

func TestRollbackCheckpointedGPUSkipsSidecarReloadOnNonLeaveRunningOrHolePunch(t *testing.T) {
	origStat := statHostPIDPathFunc
	origUnlock := rollbackCheckpointedProcessTreeFunc
	origRestoreSidecar := restoreCuInterposeInContainerFunc
	t.Cleanup(func() {
		statHostPIDPathFunc = origStat
		rollbackCheckpointedProcessTreeFunc = origUnlock
		restoreCuInterposeInContainerFunc = origRestoreSidecar
	})

	statHostPIDPathFunc = func(_ int) error { return nil }

	data := &types.CheckpointManifest{
		CuInterpose: &types.CuInterposeManifest{
			PIDs: []int{1},
		},
	}
	state := &types.CheckpointContainerSnapshot{
		PID:          4242,
		CUDAHostPIDs: []int{4242, 4243},
	}

	t.Run("skips RestoreCuInterposeInContainer when leaveRunning is false even if hole punch is disabled", func(t *testing.T) {
		t.Setenv("HIBERNAUT_SIDECAR_HOLE_PUNCH", "false")
		unlockCalls := 0
		restoreSidecarCalls := 0
		rollbackCheckpointedProcessTreeFunc = func(_ context.Context, pids []int, _, _ string, _ logr.Logger) error {
			unlockCalls++
			assert.Equal(t, []int{4242, 4243}, pids)
			return nil
		}
		restoreCuInterposeInContainerFunc = func(_ context.Context, _ cuda.CuInterposeTarget, _ string) error {
			restoreSidecarCalls++
			return nil
		}

		var logged []string
		log := funcr.New(func(_, args string) { logged = append(logged, args) }, funcr.Options{})
		rollbackCheckpointedGPU(context.Background(), data, state, t.TempDir(), "", log, false)

		assert.Equal(t, 1, unlockCalls, "expected CUDA process tree unlock to run best-effort")
		assert.Equal(t, 0, restoreSidecarCalls, "must never reload CuInterpose sidecar when leaveRunning=false")
		require.NotEmpty(t, logged)
	})

	t.Run("skips RestoreCuInterposeInContainer when leaveRunning is true and sidecar hole punching is enabled", func(t *testing.T) {
		t.Setenv("HIBERNAUT_SIDECAR_HOLE_PUNCH", "true")
		unlockCalls := 0
		restoreSidecarCalls := 0
		rollbackCheckpointedProcessTreeFunc = func(_ context.Context, _ []int, _, _ string, _ logr.Logger) error {
			unlockCalls++
			return nil
		}
		restoreCuInterposeInContainerFunc = func(_ context.Context, _ cuda.CuInterposeTarget, _ string) error {
			restoreSidecarCalls++
			return nil
		}

		rollbackCheckpointedGPU(context.Background(), data, state, t.TempDir(), "", logr.Discard(), true)
		assert.Equal(t, 1, unlockCalls)
		assert.Equal(t, 0, restoreSidecarCalls, "must never reload hole-punched sidecar carriers into live VRAM")
	})

	t.Run("calls RestoreCuInterposeInContainer only when leaveRunning is true and hole punching is explicitly disabled", func(t *testing.T) {
		t.Setenv("HIBERNAUT_SIDECAR_HOLE_PUNCH", "0")
		unlockCalls := 0
		restoreSidecarCalls := 0
		rollbackCheckpointedProcessTreeFunc = func(_ context.Context, _ []int, _, _ string, _ logr.Logger) error {
			unlockCalls++
			return nil
		}
		restoreCuInterposeInContainerFunc = func(_ context.Context, _ cuda.CuInterposeTarget, _ string) error {
			restoreSidecarCalls++
			return nil
		}

		rollbackCheckpointedGPU(context.Background(), data, state, t.TempDir(), "", logr.Discard(), true)
		assert.Equal(t, 1, unlockCalls)
		assert.Equal(t, 1, restoreSidecarCalls)
	})
}

func TestCheckpointPreservesRestoreCompleteSentinelUntilCaptureGPUAndResumesEarlyHooks(t *testing.T) {
	origQuiesce := quiesceForCuInterposeFunc
	origResumeHooks := resumeCuInterposeHooksFunc
	t.Cleanup(func() {
		quiesceForCuInterposeFunc = origQuiesce
		resumeCuInterposeHooksFunc = origResumeHooks
	})

	t.Run("quiesce timeout preserves restore-complete sentinel without source kill and unfreezes cgroup", func(t *testing.T) {
		rootFS := t.TempDir()
		controlDir := filepath.Join(rootFS, podcontract.SnapshotControlMountPath)
		require.NoError(t, os.MkdirAll(controlDir, 0o755))
		sentinelPath := filepath.Join(controlDir, podcontract.RestoreCompleteFile)
		require.NoError(t, os.WriteFile(sentinelPath, []byte("done"), 0o644))

		// Stage a job file inside rootFS to confirm it is staged before quiesce runs.
		jobPath := filepath.Join(rootFS, podcontract.CUDAJobFilePath)
		require.NoError(t, os.MkdirAll(filepath.Dir(jobPath), 0o755))
		require.NoError(t, os.WriteFile(jobPath, []byte("job-token"), 0o600))

		cgroupDir := t.TempDir()
		freezePath := filepath.Join(cgroupDir, "cgroup.freeze")
		require.NoError(t, os.WriteFile(freezePath, []byte("1\n"), 0o644))

		gotJobFile := ""
		quiesceForCuInterposeFunc = func(_ context.Context, pids []int, jobFile string, _ logr.Logger) (func(), error) {
			assert.Equal(t, []int{9001, 9002}, pids)
			assert.FileExists(t, sentinelPath, "restore-complete must NOT be removed before captureGPU succeeds")
			gotJobFile = jobFile
			return nil, errors.New("cuda-checkpoint lock timed out after 30000ms")
		}

		cfg := &types.AgentConfig{Storage: types.StorageSpec{BasePath: t.TempDir()}}
		_, err := checkpoint(
			context.Background(),
			nil,
			logr.Discard(),
			CheckpointRequest{
				ContentUID:           "content-uid",
				ContainerName:        "main",
				CuInterposeRequested: true,
			},
			cfg,
			func(context.Context, snapshotruntime.Runtime, logr.Logger, CheckpointRequest) (*types.CheckpointContainerSnapshot, time.Duration, error) {
				return &types.CheckpointContainerSnapshot{
					PID:            9001,
					RootFS:         rootFS,
					HostCgroupPath: cgroupDir,
					CUDAHostPIDs:   []int{9001, 9002},
					CUDANSPIDs:     []int{1, 2},
				}, 0, nil
			},
		)
		require.ErrorContains(t, err, "quiesce CUDA process tree for cuinterpose")
		assert.FileExists(t, sentinelPath, "restore-complete sentinel must remain intact when quiesce aborts with source kept running")
		assert.NotEmpty(t, gotJobFile, "cudaJobFile must be staged and forwarded to QuiesceProcessTreeForCuInterpose")
		assert.False(t, CheckpointNeedsSourceKill(err), "pre-capture quiesce failure must not mark source container for kill")

		frozenBytes, readErr := os.ReadFile(freezePath)
		require.NoError(t, readErr)
		assert.Equal(t, "0", strings.TrimSpace(string(frozenBytes)), "deferred cleanup must unfreeze container cgroup on error")
	})

	t.Run("post-quiesce inspection error releases quiesced threads and resumes hooks via early target", func(t *testing.T) {
		rootFS := t.TempDir()
		controlDir := filepath.Join(rootFS, podcontract.SnapshotControlMountPath)
		require.NoError(t, os.MkdirAll(controlDir, 0o755))
		sentinelPath := filepath.Join(controlDir, podcontract.RestoreCompleteFile)
		require.NoError(t, os.WriteFile(sentinelPath, []byte("done"), 0o644))

		released := 0
		resumed := 0
		quiesceForCuInterposeFunc = func(_ context.Context, _ []int, _ string, _ logr.Logger) (func(), error) {
			assert.FileExists(t, sentinelPath)
			return func() { released++ }, nil
		}
		resumeCuInterposeHooksFunc = func(_ context.Context, target cuda.CuInterposeTarget) error {
			resumed++
			assert.Equal(t, 4242, target.HostPID)
			assert.Equal(t, []int{11}, target.NamespacePIDs)
			return nil
		}

		ctx := cuda.WithQuiesceCuInterposeTarget(context.Background(), cuda.CuInterposeTarget{
			HostPID:       4242,
			NamespacePIDs: []int{11},
		})
		cfg := &types.AgentConfig{Storage: types.StorageSpec{BasePath: t.TempDir()}}
		_, err := checkpoint(
			ctx,
			nil,
			logr.Discard(),
			CheckpointRequest{
				ContentUID:           "content-uid",
				ContainerName:        "main",
				CuInterposeRequested: true,
			},
			cfg,
			func(context.Context, snapshotruntime.Runtime, logr.Logger, CheckpointRequest) (*types.CheckpointContainerSnapshot, time.Duration, error) {
				return &types.CheckpointContainerSnapshot{
					PID:          -999999,
					RootFS:       rootFS,
					CUDAHostPIDs: []int{-999999},
					CUDANSPIDs:   []int{1},
				}, 0, nil
			},
		)
		require.Error(t, err)
		assert.Equal(t, 1, released, "deferred releaseQuiesced must detach seized threads when later pre-capture steps fail")
		assert.Equal(t, 1, resumed, "early abort after quiesce must resume CuInterpose hooks even when state.CuInterpose is nil")
		assert.FileExists(t, sentinelPath, "restore-complete must remain intact on early inspect failure")
		assert.False(t, CheckpointNeedsSourceKill(err))
	})

	t.Run("captureCheckpoint removes restore-complete sentinel only after captureGPU succeeds", func(t *testing.T) {
		origCaptureGPU := captureGPUFunc
		origDump := executeCRIUDumpFunc
		t.Cleanup(func() {
			captureGPUFunc = origCaptureGPU
			executeCRIUDumpFunc = origDump
		})

		rootFS := t.TempDir()
		controlDir := filepath.Join(rootFS, podcontract.SnapshotControlMountPath)
		require.NoError(t, os.MkdirAll(controlDir, 0o755))
		sentinelPath := filepath.Join(controlDir, podcontract.RestoreCompleteFile)
		require.NoError(t, os.WriteFile(sentinelPath, []byte("done"), 0o644))

		captureGPUFunc = func(context.Context, *types.CheckpointManifest, *types.CheckpointContainerSnapshot, string, string, logr.Logger, *pagebroker.CustomStorageExecution) (time.Duration, error) {
			assert.FileExists(t, sentinelPath, "sentinel must still exist during captureGPU")
			return 5 * time.Millisecond, nil
		}
		executeCRIUDumpFunc = func(*criurpc.CriuOpts, string, *types.CRIUSettings, logr.Logger) (time.Duration, error) {
			_, statErr := os.Stat(sentinelPath)
			assert.ErrorIs(t, statErr, os.ErrNotExist, "sentinel must be removed immediately after captureGPU succeeds before CRIU dump")
			return 0, errors.New("stop-after-check")
		}

		state := &types.CheckpointContainerSnapshot{
			PID:          99999999,
			RootFS:       rootFS,
			CUDAHostPIDs: []int{99999999},
		}
		_, err := captureCheckpointWithRunOptions(context.Background(), &criurpc.CriuOpts{}, &types.CRIUSettings{}, &types.CheckpointManifest{}, state, t.TempDir(), "", logr.Discard(), nil, nil, nil, nil)
		require.ErrorContains(t, err, "stop-after-check")
	})
}

func TestCaptureCheckpointUnfreezesCgroupBeforeRollbackOnFailedDump(t *testing.T) {
	origRollback := rollbackCheckpointedGPUFunc
	origDump := executeCRIUDumpFunc
	t.Cleanup(func() {
		rollbackCheckpointedGPUFunc = origRollback
		executeCRIUDumpFunc = origDump
	})

	cgroupDir := t.TempDir()
	freezePath := filepath.Join(cgroupDir, "cgroup.freeze")
	require.NoError(t, os.WriteFile(freezePath, []byte("0"), 0o644))

	executeCRIUDumpFunc = func(_ *criurpc.CriuOpts, _ string, _ *types.CRIUSettings, _ logr.Logger) (time.Duration, error) {
		// Simulate CRIU freezing the cgroup and then failing midway through dump.
		_ = os.WriteFile(freezePath, []byte("1\n"), 0o644)
		return 10 * time.Millisecond, errors.New("simulated CRIU dump failure")
	}

	freezeAtRollback := ""
	rollbackCheckpointedGPUFunc = func(_ context.Context, _ *types.CheckpointManifest, _ *types.CheckpointContainerSnapshot, _, _ string, _ logr.Logger, _ bool) {
		b, err := os.ReadFile(freezePath)
		require.NoError(t, err)
		freezeAtRollback = string(b)
	}

	state := &types.CheckpointContainerSnapshot{
		PID:            42,
		HostCgroupPath: cgroupDir,
	}
	_, err := captureCheckpoint(context.Background(), &criurpc.CriuOpts{}, &types.CRIUSettings{}, &types.CheckpointManifest{}, state, t.TempDir(), "", logr.Discard(), nil, nil, true)
	require.ErrorContains(t, err, "simulated CRIU dump failure")
	assert.Equal(t, "0", strings.TrimSpace(freezeAtRollback), "cgroup must be unfrozen BEFORE rollbackCheckpointedGPU runs")
}

func TestConfigureCheckpointRecordsHostCPUFeatures(t *testing.T) {
	origCPUInfo := hostCPUInfoPath
	t.Cleanup(func() { hostCPUInfoPath = origCPUInfo })

	cpuInfoFile := filepath.Join(t.TempDir(), "cpuinfo")
	require.NoError(t, os.WriteFile(cpuInfoFile, []byte("processor\t: 0\nflags\t\t: fpu avx avx2 avx512f avx512_vnni avx2\n"), 0o600))
	hostCPUInfoPath = cpuInfoFile

	checkpointDir := t.TempDir()
	_, data, err := configureCheckpoint(
		logr.Discard(),
		&types.CheckpointContainerSnapshot{PID: 42, RootFS: "/", NetNSInode: 7},
		CheckpointRequest{ContentUID: "content-uid", ContainerName: "main"},
		&types.AgentConfig{HostKernelVersion: "6.8.0"},
		checkpointDir,
		false,
	)
	require.NoError(t, err)
	assert.Equal(t, []string{"avx", "avx2", "avx512_vnni", "avx512f", "fpu"}, data.Host.CPUFeatures)

	persisted, err := types.ReadManifest(checkpointDir)
	require.NoError(t, err)
	assert.Equal(t, []string{"avx", "avx2", "avx512_vnni", "avx512f", "fpu"}, persisted.Host.CPUFeatures)
}

func newTestCoreEntryWithLabel(label string) *criu_core.CoreEntry {
	c := &creds.CredsEntry{
		Uid: proto.Uint32(0), Gid: proto.Uint32(0), Euid: proto.Uint32(0), Egid: proto.Uint32(0),
		Suid: proto.Uint32(0), Sgid: proto.Uint32(0), Fsuid: proto.Uint32(0), Fsgid: proto.Uint32(0),
		Secbits: proto.Uint32(0),
	}
	if label != "" {
		c.LsmProfile = proto.String(label)
	}
	return &criu_core.CoreEntry{
		Mtype: criu_core.CoreEntry_X86_64.Enum(),
		ThreadCore: &criu_core.ThreadCoreEntry{
			FutexRla: proto.Uint64(0), FutexRlaLen: proto.Uint32(0), Creds: c,
		},
	}
}

func TestCaptureCheckpointRecordsManifestLSMLabelsAfterDump(t *testing.T) {
	origDump := executeCRIUDumpFunc
	t.Cleanup(func() { executeCRIUDumpFunc = origDump })

	for _, tc := range []struct {
		name       string
		coreLabels []string
		wantLabels []string
	}{
		{
			name:       "confined AppArmor tasks",
			coreLabels: []string{"cri-containerd.apparmor.d", "cri-containerd.apparmor.d"},
			wantLabels: []string{"cri-containerd.apparmor.d"},
		},
		{
			name:       "unconfined tasks preserve non-nil empty-string slice",
			coreLabels: []string{""},
			wantLabels: []string{""},
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			checkpointDir := t.TempDir()
			state := &types.CheckpointContainerSnapshot{PID: 42, RootFS: "/", NetNSInode: 7}
			criuOpts, data, err := configureCheckpoint(
				logr.Discard(),
				state,
				CheckpointRequest{ContentUID: "content-uid", ContainerName: "main"},
				&types.AgentConfig{},
				checkpointDir,
				false,
			)
			require.NoError(t, err)

			executeCRIUDumpFunc = func(_ *criurpc.CriuOpts, dir string, _ *types.CRIUSettings, _ logr.Logger) (time.Duration, error) {
				for i, label := range tc.coreLabels {
					writeOverlayTestImage(t, dir, fmt.Sprintf("core-%d.img", i+1), "CORE", newTestCoreEntryWithLabel(label))
				}
				return 5 * time.Millisecond, nil
			}

			_, err = captureCheckpoint(context.Background(), criuOpts, &types.CRIUSettings{}, data, state, checkpointDir, "", logr.Discard(), nil, nil, false)
			require.NoError(t, err)
			require.Equal(t, tc.wantLabels, data.LSMLabels)

			reloaded, err := types.ReadManifest(checkpointDir)
			require.NoError(t, err)
			require.NotNil(t, reloaded.LSMLabels)
			assert.Equal(t, tc.wantLabels, reloaded.LSMLabels)
		})
	}
}

func TestCheckpointBeforeCRIUDumpHookOrderingAndErrorRollback(t *testing.T) {
	origCaptureGPU := captureGPUFunc
	origDump := executeCRIUDumpFunc
	origRollback := rollbackCheckpointedGPUFunc
	t.Cleanup(func() {
		captureGPUFunc = origCaptureGPU
		executeCRIUDumpFunc = origDump
		rollbackCheckpointedGPUFunc = origRollback
	})

	t.Run("runs after captureGPU and releaseQuiesced and before executeCRIUDump", func(t *testing.T) {
		var order []string
		captureGPUFunc = func(context.Context, *types.CheckpointManifest, *types.CheckpointContainerSnapshot, string, string, logr.Logger, *pagebroker.CustomStorageExecution) (time.Duration, error) {
			order = append(order, "captureGPU")
			return 15 * time.Millisecond, nil
		}
		executeCRIUDumpFunc = func(*criurpc.CriuOpts, string, *types.CRIUSettings, logr.Logger) (time.Duration, error) {
			order = append(order, "executeCRIUDump")
			return 25 * time.Millisecond, nil
		}
		rollbackCheckpointedGPUFunc = func(context.Context, *types.CheckpointManifest, *types.CheckpointContainerSnapshot, string, string, logr.Logger, bool) {
			order = append(order, "rollback")
		}

		cfg := &types.AgentConfig{Storage: types.StorageSpec{BasePath: t.TempDir()}}
		_, err := checkpoint(
			context.Background(),
			nil,
			logr.Discard(),
			CheckpointRequest{
				ContentUID:    "content-uid",
				ContainerName: "main",
				BeforeCRIUDump: func(context.Context) error {
					order = append(order, "BeforeCRIUDump")
					return nil
				},
			},
			cfg,
			func(context.Context, snapshotruntime.Runtime, logr.Logger, CheckpointRequest) (*types.CheckpointContainerSnapshot, time.Duration, error) {
				return &types.CheckpointContainerSnapshot{PID: 42, RootFS: "/", NetNSInode: 7}, 0, nil
			},
		)
		require.NoError(t, err)
		assert.Equal(t, []string{"captureGPU", "BeforeCRIUDump", "executeCRIUDump"}, order)

		// Also verify releaseQuiesced runs strictly before BeforeCRIUDump.
		order = nil
		_, err = captureCheckpointWithHook(
			context.Background(),
			&criurpc.CriuOpts{},
			&types.CRIUSettings{},
			&types.CheckpointManifest{},
			&types.CheckpointContainerSnapshot{PID: 42},
			t.TempDir(),
			"",
			logr.Discard(),
			nil,
			func() { order = append(order, "releaseQuiesced") },
			func(context.Context) error {
				order = append(order, "BeforeCRIUDump")
				return nil
			},
			false,
		)
		require.NoError(t, err)
		assert.Equal(t, []string{"captureGPU", "releaseQuiesced", "BeforeCRIUDump", "executeCRIUDump"}, order)
	})

	t.Run("hook error unfreezes cgroup, rolls back GPU state, and aborts before CRIU dump", func(t *testing.T) {
		cgroupDir := t.TempDir()
		freezePath := filepath.Join(cgroupDir, "cgroup.freeze")
		require.NoError(t, os.WriteFile(freezePath, []byte("1\n"), 0o644))

		captureGPUFunc = func(context.Context, *types.CheckpointManifest, *types.CheckpointContainerSnapshot, string, string, logr.Logger, *pagebroker.CustomStorageExecution) (time.Duration, error) {
			return 12 * time.Millisecond, nil
		}
		dumpCalled := false
		executeCRIUDumpFunc = func(*criurpc.CriuOpts, string, *types.CRIUSettings, logr.Logger) (time.Duration, error) {
			dumpCalled = true
			return 0, nil
		}
		freezeAtRollback := ""
		rollbackCalled := false
		rollbackCheckpointedGPUFunc = func(context.Context, *types.CheckpointManifest, *types.CheckpointContainerSnapshot, string, string, logr.Logger, bool) {
			rollbackCalled = true
			b, readErr := os.ReadFile(freezePath)
			require.NoError(t, readErr)
			freezeAtRollback = strings.TrimSpace(string(b))
		}

		cfg := &types.AgentConfig{Storage: types.StorageSpec{BasePath: t.TempDir()}}
		_, err := checkpoint(
			context.Background(),
			nil,
			logr.Discard(),
			CheckpointRequest{
				ContentUID:    "content-uid",
				ContainerName: "main",
				LeaveRunning:  true,
				BeforeCRIUDump: func(context.Context) error {
					return errors.New("carrier upload barrier failed")
				},
			},
			cfg,
			func(context.Context, snapshotruntime.Runtime, logr.Logger, CheckpointRequest) (*types.CheckpointContainerSnapshot, time.Duration, error) {
				return &types.CheckpointContainerSnapshot{
					PID:            42,
					RootFS:         "/",
					NetNSInode:     7,
					HostCgroupPath: cgroupDir,
				}, 0, nil
			},
		)
		require.ErrorContains(t, err, "before CRIU dump hook: carrier upload barrier failed")
		assert.True(t, CheckpointNeedsSourceKill(err))
		assert.False(t, dumpCalled, "CRIU dump must not run when BeforeCRIUDump fails")
		assert.True(t, rollbackCalled, "rollbackCheckpointedGPU must run when BeforeCRIUDump fails")
		assert.Equal(t, "0", freezeAtRollback, "cgroup must be unfrozen before rollbackCheckpointedGPU runs")
	})
}

type warmGPURuntime struct {
	checkpointPathRuntime
	pid  int
	spec *specs.Spec
}

func (r warmGPURuntime) ResolveContainer(context.Context, string) (int, *specs.Spec, error) {
	return r.pid, r.spec, nil
}

func TestWarmContainerGPUDiscoveryAndCheckpointCacheReuse(t *testing.T) {
	origDiscover := discoverGPUsFunc
	origMIG := refuseMIGCaptureFunc
	origResolvePaths := resolveDevicePathsFunc
	t.Cleanup(func() {
		discoverGPUsFunc = origDiscover
		refuseMIGCaptureFunc = origMIG
		resolveDevicePathsFunc = origResolvePaths
	})

	const cid = "containerd://warm-gpu-container-1"
	t.Cleanup(func() { InvalidateContainerGPUDiscovery(cid) })

	spec := &specs.Spec{Process: &specs.Process{Env: []string{"NVIDIA_VISIBLE_DEVICES=all"}}}
	rt := warmGPURuntime{pid: 42, spec: spec}

	wantGPUs := compat.GPUInfo{
		DriverVersion: "580.65.06",
		Devices: []compat.GPUDevice{
			{UUID: "GPU-aaaaaaaa-1111-2222-3333-444444444444", ProductName: "NVIDIA H100 80GB HBM3"},
		},
	}

	discoverCalls := 0
	migCalls := 0
	var resolvedPathWorkloadPID int

	discoverGPUsFunc = func(_ context.Context, _ kubernetes.Interface, _, _, _, _ string, _ int, _ []string, _ logr.Logger) (compat.GPUInfo, error) {
		discoverCalls++
		return wantGPUs, nil
	}
	refuseMIGCaptureFunc = func(_ context.Context, _ logr.Logger, _ int) error {
		migCalls++
		return nil
	}
	resolveDevicePathsFunc = func(_ string, pid int, uuids []string) (map[string]string, error) {
		resolvedPathWorkloadPID = pid
		return map[string]string{uuids[0]: "/dev/nvidia0"}, nil
	}

	warmed, err := WarmContainerGPUDiscovery(context.Background(), rt, nil, "pod-a", "default", "main", cid, logr.Discard())
	require.NoError(t, err)
	assert.Equal(t, wantGPUs, warmed)
	assert.Equal(t, 1, discoverCalls)
	assert.Equal(t, 1, migCalls)

	// Simulate checkpoint inspection (even when workloadPID was unwrapped from proxy init PID 42 -> 1050).
	gotGPUs, gotPaths, gotDur, err := resolveCheckpointContainerGPUs(
		context.Background(),
		logr.Discard(),
		CheckpointRequest{ContainerID: cid, ContainerName: "main", PodName: "pod-a", PodNamespace: "default"},
		42,
		1050,
		spec,
	)
	require.NoError(t, err)
	assert.Equal(t, wantGPUs, gotGPUs)
	assert.Equal(t, map[string]string{"GPU-aaaaaaaa-1111-2222-3333-444444444444": "/dev/nvidia0"}, gotPaths)
	assert.Zero(t, gotDur, "cache hit must skip DiscoverGPUs timing")
	assert.Equal(t, 1, discoverCalls, "cache hit must not invoke DiscoverGPUs again")
	assert.Equal(t, 1, migCalls, "cache hit with migChecked=true must not invoke refuseMIGCapture again")
	assert.Equal(t, 1050, resolvedPathWorkloadPID, "device path validation must still use live workload PID")

	// Explicit invalidation forces live discovery on next checkpoint and re-populates cache.
	InvalidateContainerGPUDiscovery(cid)
	_, _, _, err = resolveCheckpointContainerGPUs(
		context.Background(),
		logr.Discard(),
		CheckpointRequest{ContainerID: cid, ContainerName: "main", PodName: "pod-a", PodNamespace: "default"},
		42,
		1050,
		spec,
	)
	require.NoError(t, err)
	assert.Equal(t, 2, discoverCalls)
	assert.Equal(t, 2, migCalls)

	// Subsequent multi-hop checkpoint hits the re-populated cache.
	_, _, _, err = resolveCheckpointContainerGPUs(
		context.Background(),
		logr.Discard(),
		CheckpointRequest{ContainerID: cid, ContainerName: "main", PodName: "pod-a", PodNamespace: "default"},
		42,
		1050,
		spec,
	)
	require.NoError(t, err)
	assert.Equal(t, 2, discoverCalls)
}

func TestZeroExecutionWindowCgroupFreezeBeforePtraceDetach(t *testing.T) {
	origRoot := hostCgroupRoot
	origTimeout := cgroupFreezePollTimeout
	origInterval := cgroupFreezePollInterval
	origCaptureGPU := captureGPUFunc
	origDump := executeCRIUDumpFunc
	origRollback := rollbackCheckpointedGPUFunc
	t.Cleanup(func() {
		hostCgroupRoot = origRoot
		cgroupFreezePollTimeout = origTimeout
		cgroupFreezePollInterval = origInterval
		captureGPUFunc = origCaptureGPU
		executeCRIUDumpFunc = origDump
		rollbackCheckpointedGPUFunc = origRollback
	})

	t.Run("freezes cgroup while TASK_TRACED before releaseQuiesced, polls frozen 1, and tolerates ENOENT on exit", func(t *testing.T) {
		cgRoot := t.TempDir()
		hostCgroupRoot = cgRoot
		cgroupFreezePollTimeout = 500 * time.Millisecond
		cgroupFreezePollInterval = 2 * time.Millisecond

		relCg := "/kubepods.slice/kubepods-pod123.slice/cri-containerd-abc.scope"
		cgDir := filepath.Join(cgRoot, strings.TrimPrefix(relCg, "/"))
		require.NoError(t, os.MkdirAll(cgDir, 0o755))
		freezePath := filepath.Join(cgDir, "cgroup.freeze")
		eventsPath := filepath.Join(cgDir, "cgroup.events")
		require.NoError(t, os.WriteFile(freezePath, []byte("0\n"), 0o644))
		require.NoError(t, os.WriteFile(eventsPath, []byte("populated 1\nfrozen 0\n"), 0o644))

		var order []string
		captureGPUFunc = func(context.Context, *types.CheckpointManifest, *types.CheckpointContainerSnapshot, string, string, logr.Logger, *pagebroker.CustomStorageExecution) (time.Duration, error) {
			order = append(order, "captureGPU")
			raw, readErr := os.ReadFile(freezePath)
			require.NoError(t, readErr)
			assert.Equal(t, "0", strings.TrimSpace(string(raw)), "cgroup must not be frozen before captureGPU finishes")
			return 5 * time.Millisecond, nil
		}

		releaseFn := func() {
			raw, readErr := os.ReadFile(freezePath)
			require.NoError(t, readErr)
			assert.Equal(t, "1", strings.TrimSpace(string(raw)), "cgroup.freeze must already be 1 BEFORE PTRACE_DETACH")
			order = append(order, "releaseQuiesced")
			go func() {
				time.Sleep(8 * time.Millisecond)
				_ = os.WriteFile(eventsPath, []byte("populated 1\nfrozen 1\n"), 0o644)
			}()
		}

		executeCRIUDumpFunc = func(_ *criurpc.CriuOpts, _ string, _ *types.CRIUSettings, _ logr.Logger) (time.Duration, error) {
			ev, readErr := os.ReadFile(eventsPath)
			require.NoError(t, readErr)
			assert.True(t, hasCgroupEventsFrozen(ev), "cgroup.events must show frozen 1 before CRIU dump begins")
			order = append(order, "executeCRIUDump")
			// Simulate container exit removing the cgroup directory during dump.
			require.NoError(t, os.RemoveAll(cgDir))
			return 10 * time.Millisecond, nil
		}

		state := &types.CheckpointContainerSnapshot{
			PID:            101,
			RootFS:         "/",
			NetNSInode:     7,
			HostCgroupPath: filepath.Join(snapshotruntime.HostCgroupPath, relCg),
		}
		_, err := captureCheckpointWithHook(
			context.Background(),
			&criurpc.CriuOpts{},
			&types.CRIUSettings{},
			&types.CheckpointManifest{},
			state,
			t.TempDir(),
			"",
			logr.Discard(),
			nil,
			releaseFn,
			func(context.Context) error {
				order = append(order, "beforeCRIUDump")
				return nil
			},
			false,
		)
		require.NoError(t, err)
		assert.Equal(t, []string{"captureGPU", "releaseQuiesced", "beforeCRIUDump", "executeCRIUDump"}, order)
	})

	t.Run("falls back cleanly when HostCgroupPath is empty or cgroup.freeze is absent", func(t *testing.T) {
		cgRoot := t.TempDir()
		hostCgroupRoot = cgRoot
		missingFreezeDir := filepath.Join(cgRoot, "kubepods.slice", "missing-freeze")
		require.NoError(t, os.MkdirAll(missingFreezeDir, 0o755))

		captureGPUFunc = func(context.Context, *types.CheckpointManifest, *types.CheckpointContainerSnapshot, string, string, logr.Logger, *pagebroker.CustomStorageExecution) (time.Duration, error) {
			return 0, nil
		}
		executeCRIUDumpFunc = func(*criurpc.CriuOpts, string, *types.CRIUSettings, logr.Logger) (time.Duration, error) {
			return 0, nil
		}

		for _, tc := range []struct {
			name           string
			hostCgroupPath string
		}{
			{name: "empty host cgroup path", hostCgroupPath: ""},
			{name: "missing cgroup.freeze", hostCgroupPath: "/kubepods.slice/missing-freeze"},
		} {
			t.Run(tc.name, func(t *testing.T) {
				detached := false
				_, err := captureCheckpointWithHook(
					context.Background(),
					&criurpc.CriuOpts{},
					&types.CRIUSettings{},
					&types.CheckpointManifest{},
					&types.CheckpointContainerSnapshot{PID: 55, HostCgroupPath: tc.hostCgroupPath},
					t.TempDir(),
					"",
					logr.Discard(),
					nil,
					func() { detached = true },
					nil,
					false,
				)
				require.NoError(t, err)
				assert.True(t, detached)
				_, statErr := os.Stat(filepath.Join(missingFreezeDir, "cgroup.freeze"))
				assert.True(t, os.IsNotExist(statErr), "fallback must not create a regular cgroup.freeze file")
			})
		}
	})

	t.Run("returns hard error and runs GPU rollback when cgroup.events does not reach frozen=1 within timeout", func(t *testing.T) {
		cgRoot := t.TempDir()
		hostCgroupRoot = cgRoot
		cgroupFreezePollTimeout = 35 * time.Millisecond
		cgroupFreezePollInterval = 5 * time.Millisecond

		relCg := "/kubepods.slice/kubepods-pod999.slice/cri-containerd-stuck.scope"
		cgDir := filepath.Join(cgRoot, strings.TrimPrefix(relCg, "/"))
		require.NoError(t, os.MkdirAll(cgDir, 0o755))
		require.NoError(t, os.WriteFile(filepath.Join(cgDir, "cgroup.freeze"), []byte("0\n"), 0o644))
		// cgroup.events stays at frozen 0 indefinitely.
		require.NoError(t, os.WriteFile(filepath.Join(cgDir, "cgroup.events"), []byte("populated 1\nfrozen 0\n"), 0o644))

		dumpCalled := false
		rolledBack := false
		captureGPUFunc = func(context.Context, *types.CheckpointManifest, *types.CheckpointContainerSnapshot, string, string, logr.Logger, *pagebroker.CustomStorageExecution) (time.Duration, error) {
			return 2 * time.Millisecond, nil
		}
		executeCRIUDumpFunc = func(*criurpc.CriuOpts, string, *types.CRIUSettings, logr.Logger) (time.Duration, error) {
			dumpCalled = true
			return 0, nil
		}
		rollbackCheckpointedGPUFunc = func(_ context.Context, _ *types.CheckpointManifest, _ *types.CheckpointContainerSnapshot, _, _ string, _ logr.Logger, _ bool) {
			rolledBack = true
		}

		_, err := captureCheckpointWithHook(
			context.Background(),
			&criurpc.CriuOpts{},
			&types.CRIUSettings{},
			&types.CheckpointManifest{CUDA: types.CUDAManifest{PIDs: []int{101}}},
			&types.CheckpointContainerSnapshot{
				PID:            101,
				CUDAHostPIDs:   []int{101},
				HostCgroupPath: filepath.Join(snapshotruntime.HostCgroupPath, relCg),
			},
			t.TempDir(),
			"",
			logr.Discard(),
			nil,
			func() {},
			nil,
			true,
		)
		require.Error(t, err)
		require.ErrorContains(t, err, "waiting for cgroup.events frozen=1")
		assert.False(t, dumpCalled, "CRIU dump must never run on an unfrozen cgroup")
		assert.True(t, rolledBack, "GPU rollback must run cleanly when mandatory cgroup freeze times out")
	})

	t.Run("clamps waitHostCgroupFrozen timeout to remaining context deadline", func(t *testing.T) {
		cgroupFreezePollTimeout = 15 * time.Second
		cgroupFreezePollInterval = 5 * time.Millisecond
		cgDir := t.TempDir()
		require.NoError(t, os.WriteFile(filepath.Join(cgDir, "cgroup.events"), []byte("populated 1\nfrozen 0\n"), 0o644))

		shortCtx, cancel := context.WithTimeout(context.Background(), 40*time.Millisecond)
		defer cancel()
		start := time.Now()
		err := waitHostCgroupFrozen(shortCtx, cgDir, logr.Discard())
		require.Error(t, err)
		assert.Less(t, time.Since(start), 500*time.Millisecond)
	})
}

func TestCaptureGPUErrorKillsTargetBeforePtraceDetachWhenNotLeaveRunning(t *testing.T) {
	origCaptureGPU := captureGPUFunc
	origKill := killHostPIDFunc
	origRoot := hostCgroupRoot
	t.Cleanup(func() {
		captureGPUFunc = origCaptureGPU
		killHostPIDFunc = origKill
		hostCgroupRoot = origRoot
	})

	t.Run("non-LeaveRunning freezes cgroup and SIGKILLs target PIDs before releaseQuiesced", func(t *testing.T) {
		cgRoot := t.TempDir()
		hostCgroupRoot = cgRoot
		cgDir := filepath.Join(cgRoot, "pod")
		require.NoError(t, os.MkdirAll(cgDir, 0o755))
		freezePath := filepath.Join(cgDir, "cgroup.freeze")
		require.NoError(t, os.WriteFile(freezePath, []byte("0\n"), 0o644))

		var events []string
		captureGPUFunc = func(context.Context, *types.CheckpointManifest, *types.CheckpointContainerSnapshot, string, string, logr.Logger, *pagebroker.CustomStorageExecution) (time.Duration, error) {
			events = append(events, "captureGPU_err")
			return 0, errors.New("cuinterpose unmap failed halfway")
		}
		killHostPIDFunc = func(pid int) error {
			raw, readErr := os.ReadFile(freezePath)
			require.NoError(t, readErr)
			assert.Equal(t, "1", strings.TrimSpace(string(raw)), "cgroup must be frozen before SIGKILL")
			events = append(events, fmt.Sprintf("kill:%d", pid))
			return nil
		}

		state := &types.CheckpointContainerSnapshot{
			PID:            200,
			HostPIDs:       []int{200, 201},
			CUDAHostPIDs:   []int{201, 202},
			HostCgroupPath: "/pod",
		}
		_, err := captureCheckpointWithHook(
			context.Background(),
			&criurpc.CriuOpts{},
			&types.CRIUSettings{},
			&types.CheckpointManifest{},
			state,
			t.TempDir(),
			"",
			logr.Discard(),
			nil,
			func() { events = append(events, "releaseQuiesced") },
			nil,
			false,
		)
		require.ErrorContains(t, err, "cuinterpose unmap failed halfway")
		assert.Equal(t, []string{"captureGPU_err", "kill:200", "kill:201", "kill:202", "releaseQuiesced"}, events)
		rawAfter, readErr := os.ReadFile(freezePath)
		require.NoError(t, readErr)
		assert.Equal(t, "0", strings.TrimSpace(string(rawAfter)), "cgroup must be unfrozen after SIGKILL+detach so killed tasks exit")
	})

	t.Run("LeaveRunning does not SIGKILL target PIDs on captureGPU error", func(t *testing.T) {
		var killed []int
		captureGPUFunc = func(context.Context, *types.CheckpointManifest, *types.CheckpointContainerSnapshot, string, string, logr.Logger, *pagebroker.CustomStorageExecution) (time.Duration, error) {
			return 0, errors.New("non-destructive precheck failed")
		}
		killHostPIDFunc = func(pid int) error {
			killed = append(killed, pid)
			return nil
		}
		detached := false
		_, err := captureCheckpointWithHook(
			context.Background(),
			&criurpc.CriuOpts{},
			&types.CRIUSettings{},
			&types.CheckpointManifest{},
			&types.CheckpointContainerSnapshot{PID: 200, HostPIDs: []int{200, 201}},
			t.TempDir(),
			"",
			logr.Discard(),
			nil,
			func() { detached = true },
			nil,
			true,
		)
		require.ErrorContains(t, err, "non-destructive precheck failed")
		assert.Empty(t, killed)
		assert.True(t, detached)
	})
}

func TestPageServerFileAndOnTargetPIDsResolvedPlumbing(t *testing.T) {
	origCaptureGPU := captureGPUFunc
	origDump := executeCRIUDumpFunc
	t.Cleanup(func() {
		captureGPUFunc = origCaptureGPU
		executeCRIUDumpFunc = origDump
	})

	r, w, err := os.Pipe()
	require.NoError(t, err)
	defer r.Close()
	defer w.Close()

	flagsBefore, err := unix.FcntlInt(w.Fd(), unix.F_GETFD, 0)
	require.NoError(t, err)
	require.NotZero(t, flagsBefore&unix.FD_CLOEXEC)

	var gotResolvedPIDs []int
	var gotPs *criurpc.CriuPageServerInfo
	var flagsAtDump int

	captureGPUFunc = func(context.Context, *types.CheckpointManifest, *types.CheckpointContainerSnapshot, string, string, logr.Logger, *pagebroker.CustomStorageExecution) (time.Duration, error) {
		return 0, nil
	}
	executeCRIUDumpFunc = func(opts *criurpc.CriuOpts, _ string, _ *types.CRIUSettings, _ logr.Logger) (time.Duration, error) {
		gotPs = opts.GetPs()
		var fcntlErr error
		flagsAtDump, fcntlErr = unix.FcntlInt(w.Fd(), unix.F_GETFD, 0)
		require.NoError(t, fcntlErr)
		return 0, nil
	}

	cfg := &types.AgentConfig{Storage: types.StorageSpec{BasePath: t.TempDir()}}
	_, err = checkpoint(
		context.Background(),
		nil,
		logr.Discard(),
		CheckpointRequest{
			ContentUID:     "uid-ps-fd",
			ContainerName:  "main",
			PageServerPort: 19999,
			PageServerFile: w,
			OnTargetPIDsResolved: func(pids []int) {
				gotResolvedPIDs = append([]int(nil), pids...)
			},
		},
		cfg,
		func(context.Context, snapshotruntime.Runtime, logr.Logger, CheckpointRequest) (*types.CheckpointContainerSnapshot, time.Duration, error) {
			return &types.CheckpointContainerSnapshot{
				PID:        500,
				RootFS:     "/",
				NetNSInode: 7,
				HostPIDs:   []int{500, 501, 502, 501},
			}, 0, nil
		},
	)
	require.NoError(t, err)
	assert.Equal(t, []int{500, 501, 502}, gotResolvedPIDs)
	assert.Equal(t, []int{500, 501, 502, 503}, resolveTargetHostPIDs(&types.CheckpointContainerSnapshot{
		PID:          500,
		HostPIDs:     []int{500, 501, 502},
		CUDAHostPIDs: []int{502, 503},
	}))
	require.NotNil(t, gotPs)
	require.NotNil(t, gotPs.Fd)
	assert.Equal(t, int32(w.Fd()), gotPs.GetFd())
	assert.Empty(t, gotPs.GetAddress(), "PageServerFile must take precedence over PageServerPort")
	assert.Zero(t, gotPs.GetPort())
	assert.Zero(t, flagsAtDump&unix.FD_CLOEXEC, "FD_CLOEXEC must be cleared on PageServerFile before CRIU dump")

	// Verify PageServerFile == nil preserves TCP loopback PageServerPort behavior.
	gotPs = nil
	_, err = checkpoint(
		context.Background(),
		nil,
		logr.Discard(),
		CheckpointRequest{
			ContentUID:     "uid-ps-port",
			ContainerName:  "main",
			PageServerPort: 19999,
		},
		cfg,
		func(context.Context, snapshotruntime.Runtime, logr.Logger, CheckpointRequest) (*types.CheckpointContainerSnapshot, time.Duration, error) {
			return &types.CheckpointContainerSnapshot{
				PID:        500,
				RootFS:     "/",
				NetNSInode: 7,
			}, 0, nil
		},
	)
	require.NoError(t, err)
	require.NotNil(t, gotPs)
	assert.Nil(t, gotPs.Fd)
	assert.Equal(t, "127.0.0.1", gotPs.GetAddress())
	assert.Equal(t, int32(19999), gotPs.GetPort())
}

func TestMultiCgroupSeizeBarrierThawAndExtraFilesCloexec(t *testing.T) {
	origRoot := hostCgroupRoot
	origCaptureGPU := captureGPUFunc
	origDumpWithOpts := executeCRIUDumpWithOptsFunc
	origKill := killHostPIDFunc
	origRollback := rollbackCheckpointedGPUFunc
	t.Cleanup(func() {
		hostCgroupRoot = origRoot
		captureGPUFunc = origCaptureGPU
		executeCRIUDumpWithOptsFunc = origDumpWithOpts
		killHostPIDFunc = origKill
		rollbackCheckpointedGPUFunc = origRollback
	})

	rootCg := "/kubepods.slice/pod-xyz.slice/cri-containerd-main.scope"
	nestedCg := rootCg + "/subjob"
	siblingCg := "/kubepods.slice/pod-xyz.slice/system.slice/worker.scope"
	cgroups := map[int]string{100: rootCg, 101: nestedCg}
	assert.True(t, hasProcessInNestedSubCgroup([]int{100, 101}, rootCg, func(pid int) (string, error) {
		return cgroups[pid], nil
	}))
	collected := collectAgentFreezeCgroupPaths(rootCg, []int{100, 101, 102}, func(pid int) (string, error) {
		if pid == 102 {
			return siblingCg, nil
		}
		return cgroups[pid], nil
	})
	assert.Equal(t, []string{rootCg, nestedCg, siblingCg}, collected)

	cgRoot := t.TempDir()
	hostCgroupRoot = cgRoot
	var freezePaths []string
	for _, rel := range []string{rootCg, nestedCg} {
		dir := filepath.Join(cgRoot, strings.TrimPrefix(rel, "/"))
		require.NoError(t, os.MkdirAll(dir, 0o755))
		fp := filepath.Join(dir, "cgroup.freeze")
		ep := filepath.Join(dir, "cgroup.events")
		require.NoError(t, os.WriteFile(fp, []byte("0\n"), 0o644))
		require.NoError(t, os.WriteFile(ep, []byte("populated 1\nfrozen 1\n"), 0o644))
		freezePaths = append(freezePaths, fp)
	}

	r, w, err := os.Pipe()
	require.NoError(t, err)
	defer r.Close()
	defer w.Close()

	captureGPUFunc = func(context.Context, *types.CheckpointManifest, *types.CheckpointContainerSnapshot, string, string, logr.Logger, *pagebroker.CustomStorageExecution) (time.Duration, error) {
		return 0, nil
	}

	var gotRunOpts *criu.DumpRunOptions
	var parentCloexecPreserved bool
	executeCRIUDumpWithOptsFunc = func(_ context.Context, _ *criurpc.CriuOpts, _ string, _ *types.CRIUSettings, runOpts *criu.DumpRunOptions, _ logr.Logger) (time.Duration, error) {
		gotRunOpts = runOpts
		flags, fErr := unix.FcntlInt(w.Fd(), unix.F_GETFD, 0)
		require.NoError(t, fErr)
		parentCloexecPreserved = (flags & unix.FD_CLOEXEC) != 0
		for _, fp := range freezePaths {
			raw, readErr := os.ReadFile(fp)
			require.NoError(t, readErr)
			assert.Equal(t, "1", strings.TrimSpace(string(raw)), "multi-cgroup path must be frozen entering ExecuteDumpWithOptions")
		}
		return 5 * time.Millisecond, nil
	}

	detachedAfterFreeze := false
	state := &types.CheckpointContainerSnapshot{
		PID:                    100,
		HostPIDs:               []int{100, 101},
		HostCgroupPath:         "",
		AgentFreezeCgroupPaths: []string{rootCg, nestedCg},
	}
	_, err = captureCheckpointWithRunOptions(
		context.Background(),
		&criurpc.CriuOpts{Ps: &criurpc.CriuPageServerInfo{Fd: proto.Int32(int32(w.Fd()))}},
		&types.CRIUSettings{},
		&types.CheckpointManifest{},
		state,
		t.TempDir(),
		"",
		logr.Discard(),
		nil,
		func() {
			for _, fp := range freezePaths {
				raw, readErr := os.ReadFile(fp)
				require.NoError(t, readErr)
				assert.Equal(t, "1", strings.TrimSpace(string(raw)), "AgentFreezeCgroupPaths must be frozen BEFORE ptrace detach")
			}
			detachedAfterFreeze = true
		},
		nil,
		w,
		false,
	)
	require.NoError(t, err)
	assert.True(t, detachedAfterFreeze)
	assert.True(t, parentCloexecPreserved, "parent PageServerFile FD must keep FD_CLOEXEC set when passed via ExtraFiles")
	require.NotNil(t, gotRunOpts)
	assert.Equal(t, w, gotRunOpts.PageServerFile)
	assert.False(t, gotRunOpts.SkipOrphanEpoll, "captureCheckpointWithRunOptions must leave SkipOrphanEpoll false by default")
	require.NotNil(t, gotRunOpts.SeizeThaw)
	assert.Len(t, gotRunOpts.SeizeThaw.FrozenCgroupDirs, 2)

	// Verify post-captureGPU failure with LeaveRunning=false SIGKILLs targets BEFORE unfreezing.
	require.NoError(t, os.WriteFile(freezePaths[0], []byte("0\n"), 0o644))
	var postGPUOrder []string
	killHostPIDFunc = func(pid int) error {
		raw, readErr := os.ReadFile(freezePaths[0])
		require.NoError(t, readErr)
		assert.Equal(t, "1", strings.TrimSpace(string(raw)), "cgroup must still be frozen when SIGKILL is sent on post-GPU error")
		postGPUOrder = append(postGPUOrder, fmt.Sprintf("kill:%d", pid))
		return nil
	}
	rollbackCheckpointedGPUFunc = func(_ context.Context, _ *types.CheckpointManifest, _ *types.CheckpointContainerSnapshot, _, _ string, _ logr.Logger, _ bool) {
		raw, readErr := os.ReadFile(freezePaths[0])
		require.NoError(t, readErr)
		assert.Equal(t, "0", strings.TrimSpace(string(raw)), "cgroup must be unfrozen before rollback runs")
		postGPUOrder = append(postGPUOrder, "rollback")
	}
	executeCRIUDumpWithOptsFunc = func(context.Context, *criurpc.CriuOpts, string, *types.CRIUSettings, *criu.DumpRunOptions, logr.Logger) (time.Duration, error) {
		return 0, errors.New("criu dump failed after GPU hole punch")
	}
	_, err = captureCheckpointWithRunOptions(
		context.Background(),
		&criurpc.CriuOpts{},
		&types.CRIUSettings{},
		&types.CheckpointManifest{},
		state,
		t.TempDir(),
		"",
		logr.Discard(),
		nil,
		nil,
		nil,
		nil,
		false,
	)
	require.ErrorContains(t, err, "criu dump failed after GPU hole punch")
	assert.Equal(t, []string{"kill:100", "kill:101", "rollback"}, postGPUOrder)
}

func TestKillRestoredProcessSubtreeDeduplicatesAndSkipsSelf(t *testing.T) {
	origKill := killRestoredPIDFunc
	t.Cleanup(func() { killRestoredPIDFunc = origKill })

	var killed []int
	killRestoredPIDFunc = func(pid int) {
		killed = append(killed, pid)
	}
	killRestoredProcessSubtree(700, []int{700, 701, 1, os.Getpid()}, 701, 702)
	assert.Equal(t, []int{700, 701, 702}, killed)
}

func TestCheckpointDeferSourceKillSetsLeaveStoppedAndInvokesCallback(t *testing.T) {
	origCaptureGPU := captureGPUFunc
	origExecDump := executeCRIUDumpFunc
	t.Cleanup(func() {
		captureGPUFunc = origCaptureGPU
		executeCRIUDumpFunc = origExecDump
	})

	captureGPUFunc = func(context.Context, *types.CheckpointManifest, *types.CheckpointContainerSnapshot, string, string, logr.Logger, *pagebroker.CustomStorageExecution) (time.Duration, error) {
		return 0, nil
	}
	var gotLeaveStopped bool
	var gotLeaveRunning bool
	executeCRIUDumpFunc = func(opts *criurpc.CriuOpts, _ string, _ *types.CRIUSettings, _ logr.Logger) (time.Duration, error) {
		gotLeaveStopped = opts.GetLeaveStopped()
		gotLeaveRunning = opts.GetLeaveRunning()
		return 2 * time.Millisecond, nil
	}

	var stoppedPIDs []int
	cfg := &types.AgentConfig{Storage: types.StorageSpec{BasePath: t.TempDir()}}
	_, err := checkpoint(
		context.Background(),
		nil,
		logr.Discard(),
		CheckpointRequest{
			ContentUID:      "snap-defer-kill",
			ContainerName:   "trainer",
			LeaveRunning:    false,
			DeferSourceKill: true,
			OnSourceStopped: func(pids []int) {
				stoppedPIDs = append([]int(nil), pids...)
			},
		},
		cfg,
		func(context.Context, snapshotruntime.Runtime, logr.Logger, CheckpointRequest) (*types.CheckpointContainerSnapshot, time.Duration, error) {
			return &types.CheckpointContainerSnapshot{
				PID:        21523,
				RootFS:     "/",
				NetNSInode: 99,
				HostPIDs:   []int{21523, 21818, 21825},
			}, 0, nil
		},
	)
	require.NoError(t, err)
	assert.True(t, gotLeaveStopped, "DeferSourceKill=true must set criuOpts.LeaveStopped=true")
	assert.False(t, gotLeaveRunning, "criuOpts.LeaveRunning must remain false")
	assert.Equal(t, []int{21523, 21818, 21825}, stoppedPIDs)
}

func TestCheckpointBeforeCUDACheckpointReleasesBeforeCRIUDumpAndOnEarlyError(t *testing.T) {
	origCaptureGPU := captureGPUFunc
	origExecDump := executeCRIUDumpFunc
	origQuiesce := quiesceForCuInterposeFunc
	origInspectCu := inspectCuInterposeFunc
	t.Cleanup(func() {
		captureGPUFunc = origCaptureGPU
		executeCRIUDumpFunc = origExecDump
		quiesceForCuInterposeFunc = origQuiesce
		inspectCuInterposeFunc = origInspectCu
	})
	inspectCuInterposeFunc = func(context.Context, *types.CheckpointContainerSnapshot, bool) (*types.CuInterposeManifest, error) {
		return nil, nil
	}

	t.Run("releases NVML pause hook before BeforeCRIUDump and CRIU dump", func(t *testing.T) {
		var order []string
		quiesceForCuInterposeFunc = func(context.Context, []int, string, logr.Logger) (func(), error) {
			order = append(order, "quiesce_cuda")
			return func() { order = append(order, "release_quiesce") }, nil
		}
		captureGPUFunc = func(context.Context, *types.CheckpointManifest, *types.CheckpointContainerSnapshot, string, string, logr.Logger, *pagebroker.CustomStorageExecution) (time.Duration, error) {
			order = append(order, "capture_gpu")
			return 5 * time.Millisecond, nil
		}
		executeCRIUDumpFunc = func(*criurpc.CriuOpts, string, *types.CRIUSettings, logr.Logger) (time.Duration, error) {
			order = append(order, "criu_dump")
			return 5 * time.Millisecond, nil
		}

		cfg := &types.AgentConfig{Storage: types.StorageSpec{BasePath: t.TempDir()}}
		_, err := checkpoint(
			context.Background(),
			nil,
			logr.Discard(),
			CheckpointRequest{
				ContentUID:           "snap-nvml-ckpt",
				ContainerName:        "trainer",
				CuInterposeRequested: false,
				BeforeCUDACheckpoint: func(context.Context) func() {
					order = append(order, "pause_nvml")
					return func() {
						order = append(order, "release_nvml")
					}
				},
				BeforeCRIUDump: func(context.Context) error {
					order = append(order, "before_criu_dump")
					return nil
				},
			},
			cfg,
			func(context.Context, snapshotruntime.Runtime, logr.Logger, CheckpointRequest) (*types.CheckpointContainerSnapshot, time.Duration, error) {
				return &types.CheckpointContainerSnapshot{
					PID:          21523,
					RootFS:       "/",
					NetNSInode:   99,
					HostPIDs:     []int{21523},
					CUDAHostPIDs: []int{21523},
					GPUs:         compat.GPUInfo{Devices: []compat.GPUDevice{{UUID: "GPU-0"}}},
				}, 0, nil
			},
		)
		require.NoError(t, err)
		assert.Equal(t, []string{"pause_nvml", "capture_gpu", "release_nvml", "before_criu_dump", "criu_dump"}, order)
	})

	t.Run("releases NVML pause hook via defer when CUDA quiesce fails early", func(t *testing.T) {
		var order []string
		quiesceForCuInterposeFunc = func(context.Context, []int, string, logr.Logger) (func(), error) {
			order = append(order, "quiesce_fail")
			return nil, errors.New("cuda lock timeout")
		}
		cfg := &types.AgentConfig{Storage: types.StorageSpec{BasePath: t.TempDir()}}
		_, err := checkpoint(
			context.Background(),
			nil,
			logr.Discard(),
			CheckpointRequest{
				ContentUID:           "snap-nvml-err",
				ContainerName:        "trainer",
				CuInterposeRequested: true,
				BeforeCUDACheckpoint: func(context.Context) func() {
					order = append(order, "pause_nvml")
					return func() {
						order = append(order, "release_nvml")
					}
				},
			},
			cfg,
			func(context.Context, snapshotruntime.Runtime, logr.Logger, CheckpointRequest) (*types.CheckpointContainerSnapshot, time.Duration, error) {
				return &types.CheckpointContainerSnapshot{
					PID:          21523,
					RootFS:       "/",
					NetNSInode:   99,
					HostPIDs:     []int{21523},
					CUDAHostPIDs: []int{21523},
					GPUs:         compat.GPUInfo{Devices: []compat.GPUDevice{{UUID: "GPU-0"}}},
				}, 0, nil
			},
		)
		require.ErrorContains(t, err, "cuda lock timeout")
		assert.Equal(t, []string{"pause_nvml", "quiesce_fail", "release_nvml"}, order)
	})
}

func TestCheckpointRefusesSelfOrAncestorCgroupFreeze(t *testing.T) {
	origRoot := hostCgroupRoot
	origCheckRel := checkFreezeCgroupSafeFunc
	origCheckDir := checkFreezeHostCgroupDirSafeFunc
	origDump := executeCRIUDumpFunc
	t.Cleanup(func() {
		hostCgroupRoot = origRoot
		checkFreezeCgroupSafeFunc = origCheckRel
		checkFreezeHostCgroupDirSafeFunc = origCheckDir
		executeCRIUDumpFunc = origDump
	})

	const agentSelfCg = "/kubepods.slice/kubepods-burstable.slice/kubepods-burstable-podagent.slice/cri-containerd-agent.scope"
	checkFreezeCgroupSafeFunc = func(rel string) error {
		if snapshotruntime.IsSelfOrAncestorCgroup(rel, agentSelfCg) {
			return fmt.Errorf("%w: target=%q self=%q", snapshotruntime.ErrRefuseSelfCgroupFreeze, rel, agentSelfCg)
		}
		return nil
	}

	// 1. collectAgentFreezeCgroupPathsChecked refuses self and ancestor cgroups.
	_, err := collectAgentFreezeCgroupPathsChecked("/kubepods.slice/kubepods-burstable.slice", []int{101}, func(int) (string, error) {
		return agentSelfCg, nil
	})
	require.ErrorIs(t, err, snapshotruntime.ErrRefuseSelfCgroupFreeze)

	// 2. freezeHostCgroup and captureCheckpoint hard-refuse writing "1" to self/ancestor cgroup.freeze.
	cgBase := t.TempDir()
	hostCgroupRoot = cgBase
	checkFreezeHostCgroupDirSafeFunc = func(dir, base string) error {
		rel := "/"
		if strings.HasPrefix(dir, base+"/") {
			rel = "/" + strings.TrimPrefix(dir, base+"/")
		}
		return checkFreezeCgroupSafeFunc(rel)
	}

	ancestorDir := filepath.Join(cgBase, "kubepods.slice/kubepods-burstable.slice")
	require.NoError(t, os.MkdirAll(ancestorDir, 0o755))
	freezeFile := filepath.Join(ancestorDir, "cgroup.freeze")
	require.NoError(t, os.WriteFile(freezeFile, []byte("0\n"), 0o644))

	dumpCalled := false
	executeCRIUDumpFunc = func(*criurpc.CriuOpts, string, *types.CRIUSettings, logr.Logger) (time.Duration, error) {
		dumpCalled = true
		return 0, nil
	}

	_, err = captureCheckpoint(
		context.Background(),
		&criurpc.CriuOpts{},
		&types.CRIUSettings{},
		&types.CheckpointManifest{},
		&types.CheckpointContainerSnapshot{
			PID:            42,
			HostCgroupPath: ancestorDir,
		},
		t.TempDir(),
		"",
		logr.Discard(),
		nil,
		nil,
		true,
	)
	require.ErrorIs(t, err, snapshotruntime.ErrRefuseSelfCgroupFreeze)
	assert.False(t, dumpCalled, "CRIU dump must never execute when self-cgroup freeze guard triggers")
	rawFreeze, readErr := os.ReadFile(freezeFile)
	require.NoError(t, readErr)
	assert.Equal(t, "0", strings.TrimSpace(string(rawFreeze)), "cgroup.freeze must remain 0 when self-cgroup freeze is refused")
}

func TestCaptureCheckpointWithDumpOptionsForwardsSkipOrphanEpoll(t *testing.T) {
	origGPU := captureGPUFunc
	origDump := executeCRIUDumpFunc
	origDumpOpts := executeCRIUDumpWithOptsFunc
	t.Cleanup(func() {
		captureGPUFunc = origGPU
		executeCRIUDumpFunc = origDump
		executeCRIUDumpWithOptsFunc = origDumpOpts
	})
	captureGPUFunc = func(context.Context, *types.CheckpointManifest, *types.CheckpointContainerSnapshot, string, string, logr.Logger, *pagebroker.CustomStorageExecution) (time.Duration, error) {
		return 0, nil
	}
	executeCRIUDumpFunc = nil

	var got bool
	executeCRIUDumpWithOptsFunc = func(_ context.Context, _ *criurpc.CriuOpts, _ string, _ *types.CRIUSettings, runOpts *criu.DumpRunOptions, _ logr.Logger) (time.Duration, error) {
		require.NotNil(t, runOpts)
		got = runOpts.SkipOrphanEpoll
		return 0, nil
	}
	for _, want := range []bool{false, true} {
		got = !want
		_, err := captureCheckpointWithDumpOptions(t.Context(), &criurpc.CriuOpts{}, &types.CRIUSettings{}, &types.CheckpointManifest{}, &types.CheckpointContainerSnapshot{PID: 100}, t.TempDir(), "", logr.Discard(), nil, nil, nil, nil, want, true)
		require.NoError(t, err)
		assert.Equal(t, want, got)
	}
}

func TestCheckpointGangManifestRewriteOnHookRefreshAndSocketCountOverride(t *testing.T) {
	origGPU := captureGPUFunc
	origDump := executeCRIUDumpFunc
	origCount := countPreservedGangSocketsFunc
	t.Cleanup(func() {
		captureGPUFunc = origGPU
		executeCRIUDumpFunc = origDump
		countPreservedGangSocketsFunc = origCount
	})
	captureGPUFunc = func(context.Context, *types.CheckpointManifest, *types.CheckpointContainerSnapshot, string, string, logr.Logger, *pagebroker.CustomStorageExecution) (time.Duration, error) {
		return 0, nil
	}
	executeCRIUDumpFunc = func(*criurpc.CriuOpts, string, *types.CRIUSettings, logr.Logger) (time.Duration, error) {
		return 0, nil
	}

	makeGangManifest := func() *types.CheckpointManifest {
		return &types.CheckpointManifest{
			Artifact: types.ArtifactManifest{ContentUID: "gang-snap-1", ContainerName: "trainer"},
			Gang: &types.GangManifest{
				ID:           "g1",
				Gen:          2,
				VIPCIDR:      "198.18.0.0/24",
				OwnVIP:       "198.18.0.1",
				PeerVIPs:     []string{"198.18.0.2"},
				SocketCount:  3,
				SocketTuples: []string{"198.18.0.1:1000->198.18.0.2:2000", "198.18.0.1:1001->198.18.0.2:2001", "198.18.0.1:1002->198.18.0.2:2002"},
			},
		}
	}

	t.Run("rewrites manifest when BeforeCRIUDump refreshes sockets matching files.img", func(t *testing.T) {
		dir := t.TempDir()
		m := makeGangManifest()
		require.NoError(t, types.WriteManifest(dir, m))
		countPreservedGangSocketsFunc = func(string, *criu.GangSocketFilter) (int, error) {
			return 2, nil
		}
		_, err := captureCheckpointWithHook(
			t.Context(), &criurpc.CriuOpts{}, &types.CRIUSettings{}, m,
			&types.CheckpointContainerSnapshot{PID: 42}, dir, "", logr.Discard(), nil, nil,
			func(context.Context) error {
				m.Gang.SocketCount = 2
				m.Gang.SocketTuples = []string{"198.18.0.1:1000->198.18.0.2:2000", "198.18.0.1:1001->198.18.0.2:2001"}
				return nil
			},
			false,
		)
		require.NoError(t, err)
		got, err := types.ReadManifest(dir)
		require.NoError(t, err)
		require.NotNil(t, got.Gang)
		assert.Equal(t, 2, got.Gang.SocketCount)
		assert.Equal(t, []string{"198.18.0.1:1000->198.18.0.2:2000", "198.18.0.1:1001->198.18.0.2:2001"}, got.Gang.SocketTuples)
	})

	t.Run("invalidates stale SocketTuples and warns without aborting on files.img count override", func(t *testing.T) {
		dir := t.TempDir()
		m := makeGangManifest()
		m.Gang.SocketTuplesTruncated = true
		require.NoError(t, types.WriteManifest(dir, m))
		countPreservedGangSocketsFunc = func(string, *criu.GangSocketFilter) (int, error) {
			return 1, nil
		}
		var logs []string
		logger := funcr.New(func(_, args string) { logs = append(logs, args) }, funcr.Options{})
		_, err := captureCheckpointWithHook(
			t.Context(), &criurpc.CriuOpts{}, &types.CRIUSettings{}, m,
			&types.CheckpointContainerSnapshot{PID: 42}, dir, "", logger, nil, nil, nil, false,
		)
		require.NoError(t, err)
		got, err := types.ReadManifest(dir)
		require.NoError(t, err)
		require.NotNil(t, got.Gang)
		assert.Equal(t, 1, got.Gang.SocketCount)
		assert.Empty(t, got.Gang.SocketTuples)
		assert.False(t, got.Gang.SocketTuplesTruncated)
		assert.Contains(t, strings.Join(logs, "\n"), "invalidating stale socket tuples")
	})
}
