// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// Modifications Copyright 2026 Google LLC
// SPDX-License-Identifier: Apache-2.0

package executor

import (
	"bytes"
	"context"
	"encoding/binary"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net"
	"os"
	"os/exec"
	"path/filepath"
	"reflect"
	"slices"
	"strconv"
	"strings"
	"sync"
	"syscall"
	"testing"
	"time"

	"github.com/go-logr/logr"
	"github.com/go-logr/logr/testr"
	specs "github.com/opencontainers/runtime-spec/specs-go"
	"golang.org/x/sys/unix"

	"github.com/ai-dynamo/snapshot/agent/internal/pagebroker"
	"github.com/ai-dynamo/snapshot/agent/pkg/criu"
	"github.com/ai-dynamo/snapshot/agent/pkg/cuda"
	"github.com/ai-dynamo/snapshot/agent/pkg/nsmount"
	snapshotruntime "github.com/ai-dynamo/snapshot/agent/pkg/runtime"
	"github.com/ai-dynamo/snapshot/agent/pkg/types"
	"github.com/ai-dynamo/snapshot/api/compat"
	"github.com/ai-dynamo/snapshot/api/podcontract"
	"google.golang.org/protobuf/proto"
	"k8s.io/client-go/kubernetes"
)

func TestRestoreUsesSavedCUDAFormat(t *testing.T) {
	for _, customStorageAvailable := range []bool{false, true} {
		for _, storage := range []string{"cpu", "driver", "custom"} {
			t.Run(fmt.Sprintf("available-%t/%s", customStorageAvailable, storage), func(t *testing.T) {
				base := t.TempDir()
				directory, err := nsmount.ResolveArtifactPath(base, "content", "main")
				if err != nil {
					t.Fatal(err)
				}
				if err := os.MkdirAll(directory, 0700); err != nil {
					t.Fatal(err)
				}
				manifest := types.NewCheckpointManifest("content", "main", types.CRIUDumpManifest{},
					types.SourcePodManifest{}, types.OverlayManifest{}, types.HostManifest{})
				if storage != "cpu" {
					manifest.CUDA = types.CUDAManifest{PIDs: []int{12}, CustomStorage: storage == "custom"}
				}
				if err := types.WriteManifest(directory, manifest); err != nil {
					t.Fatal(err)
				}
				log := testr.New(t)
				// checkpointPathRuntime stops at ResolveContainer, before PageBroker
				// preparation, so no fixture content past the manifest is ever read.
				_, err = Restore(context.Background(), checkpointPathRuntime{}, log, RestoreRequest{
					BasePath: base, ContentUID: "content", ArtifactContainerName: "main", ContainerID: "placeholder",
					CustomStorageAvailable: customStorageAvailable,
				}, nsmount.New(log))
				want := "stop after path preparation"
				if storage == "custom" && !customStorageAvailable {
					want = "PageBroker does not support CustomStorage restore"
				}
				if err == nil || !strings.Contains(err.Error(), want) {
					t.Fatalf("restore error=%v; want %s", err, want)
				}
			})
		}
	}
}

func TestCustomStorageRestoreRequiresExecutionSocket(t *testing.T) {
	directory := t.TempDir()
	manifest := types.NewCheckpointManifest("content", "main", types.CRIUDumpManifest{},
		types.SourcePodManifest{}, types.OverlayManifest{}, types.HostManifest{})
	manifest.CUDA = types.CUDAManifest{PIDs: []int{12}, CustomStorage: true}
	if err := types.WriteManifest(directory, manifest); err != nil {
		t.Fatal(err)
	}
	_, err := RestoreInNamespace(context.Background(), RestoreOptions{CheckpointPath: directory}, testr.New(t))
	if err == nil || !strings.Contains(err.Error(), "CustomStorage checkpoint requires PageBroker execution") {
		t.Fatalf("unexpected missing-session result: %v", err)
	}
}

func TestDriverRestoreRejectsCustomStorageExecution(t *testing.T) {
	directory := t.TempDir()
	manifest := types.NewCheckpointManifest("content", "main", types.CRIUDumpManifest{},
		types.SourcePodManifest{}, types.OverlayManifest{}, types.HostManifest{})
	if err := types.WriteManifest(directory, manifest); err != nil {
		t.Fatal(err)
	}
	_, err := RestoreInNamespace(context.Background(), RestoreOptions{
		CheckpointPath:         directory,
		CustomStorageExecution: &pagebroker.CustomStorageExecution{},
	}, testr.New(t))
	if err == nil || !strings.Contains(err.Error(), "checkpoint does not use CustomStorage") {
		t.Fatalf("unexpected format mismatch: %v", err)
	}
}

func TestInspectCompatibilityChecksMappedGPUMountAndOrdinaryMounts(t *testing.T) {
	root := t.TempDir()
	if err := os.MkdirAll(filepath.Join(root, "dev"), 0755); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(root, "dev/nvidia1"), nil, 0600); err != nil {
		t.Fatal(err)
	}
	manifest := &types.CheckpointManifest{
		CUDA: types.CUDAManifest{
			SourceGPUUUIDs: []string{"GPU-source"},
			DevicePaths:    map[string]string{"GPU-source": "/dev/nvidia0"},
		},
		CRIUDump: types.CRIUDumpManifest{ExtMnt: map[string]string{"/dev/nvidia0": "/dev/nvidia0"}},
	}
	target := compat.GPUInfo{Devices: []compat.GPUDevice{{UUID: "GPU-target"}}}
	paths := map[string]string{"GPU-target": "/dev/nvidia1"}
	check := func() error {
		_, aliases, err := prepareGPUMapping(testr.New(t), manifest, []string{"GPU-target"},
			func() (map[string]string, error) { return paths, nil })
		if err != nil {
			return err
		}
		if aliases["/dev/nvidia0"] != "/dev/nvidia1" {
			t.Fatalf("restore plan = %v", aliases)
		}
		return inspectCompatibility(testr.New(t), manifest, target, aliases, root, "", false)
	}
	if err := check(); err != nil {
		t.Fatalf("validated destination alias refused: %v", err)
	}
	manifest.CRIUDump.ExtMnt["/missing-data"] = "/missing-data"
	if err := check(); err == nil {
		t.Fatal("missing ordinary mount was accepted")
	}
	delete(manifest.CRIUDump.ExtMnt, "/missing-data")
	delete(paths, "GPU-target")
	if err := check(); err == nil {
		t.Fatal("missing GPU mount without a validated destination was accepted")
	}
}

func TestGPUMappingLeavesCountPolicyToInspectGate(t *testing.T) {
	manifest := &types.CheckpointManifest{
		CUDA: types.CUDAManifest{SourceGPUUUIDs: []string{"GPU-source"}},
	}
	target := compat.GPUInfo{Devices: []compat.GPUDevice{{UUID: "GPU-a"}, {UUID: "GPU-b"}}}
	deviceMap, aliases, err := prepareGPUMapping(testr.New(t), manifest, []string{"GPU-a", "GPU-b"},
		func() (map[string]string, error) {
			t.Fatal("count mismatch should not resolve device paths")
			return nil, nil
		})
	if err != nil || deviceMap != "" || len(aliases) != 0 {
		t.Fatalf("mapping preparation = %q, %v, %v", deviceMap, aliases, err)
	}
	err = inspectCompatibility(testr.New(t), manifest, target, aliases, t.TempDir(), "", false)
	var incompatible *compat.IncompatibleError
	if !errors.As(err, &incompatible) || incompatible.Gate != compat.GateInspect {
		t.Fatalf("expected registered inspect refusal, got %v", err)
	}
	if len(incompatible.Mismatches) != 1 || incompatible.Mismatches[0].Check != compat.CheckGPUCount {
		t.Fatalf("expected GPU count check, got %+v", incompatible.Mismatches)
	}
}

func TestInspectCompatibilityManagedCuInterposeMount(t *testing.T) {
	for _, tc := range []struct {
		name      string
		delivered bool
		mount     string
		wantError bool
	}{
		{"delivered tools installed later", true, podcontract.CuInterposeMountPath, false},
		{"unmanaged tools still required", false, podcontract.CuInterposeMountPath, true},
		{"workload mount still required", true, "/models", true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			manifest := &types.CheckpointManifest{}
			if tc.delivered {
				manifest.CuInterpose = testCuInterposeIdentity()
			}
			manifest.CRIUDump.ExtMnt = map[string]string{tc.mount: tc.mount}
			err := inspectCompatibility(testr.New(t), manifest, compat.GPUInfo{}, nil, t.TempDir(), "", false)
			if (err != nil) != tc.wantError {
				t.Fatalf("inspectCompatibility() = %v, wantError %v", err, tc.wantError)
			}
		})
	}
}

// testMountPoint satisfies nsmount.MountPoint for executor unit tests.
type testMountPoint struct {
	t          *testing.T
	name       string
	calls      *[]string
	releaseErr error
}

func (m testMountPoint) Unmount(ctx context.Context) error {
	if err := ctx.Err(); err != nil {
		m.t.Errorf("cleanup context canceled: %v", err)
	}
	*m.calls = append(*m.calls, "unmount "+m.name)
	return nil
}

func (m testMountPoint) Release() error {
	*m.calls = append(*m.calls, "release "+m.name)
	return m.releaseErr
}

func (m testMountPoint) NsFd() *os.File { return nil }

var _ nsmount.MountPoint = testMountPoint{}

func TestCleanupRestoreMountsRetainsLibrariesOnlyAfterSuccess(t *testing.T) {
	closeErr := errors.New("close namespace fd")
	for _, tc := range []struct {
		name       string
		restored   bool
		releaseErr error
		want       []string
	}{
		{"restore failed", false, nil, []string{"unmount artifact", "unmount shim", "unmount bundle"}},
		{"restored", true, nil, []string{"unmount artifact", "release shim", "unmount bundle"}},
		{"release failed", true, closeErr, []string{"unmount artifact", "release shim", "unmount bundle"}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			var calls []string
			mounts := []restoreMount{
				{point: testMountPoint{t: t, name: "bundle", calls: &calls}},
				{point: testMountPoint{t: t, name: "shim", calls: &calls, releaseErr: tc.releaseErr}, keepOnSuccess: true},
				{point: testMountPoint{t: t, name: "artifact", calls: &calls}},
			}
			ctx, cancel := context.WithCancel(context.Background())
			cancel()
			err := cleanupRestoreMounts(ctx, mounts, tc.restored)
			if !errors.Is(err, tc.releaseErr) {
				t.Fatalf("cleanup error = %v, want %v", err, tc.releaseErr)
			}
			if !reflect.DeepEqual(calls, tc.want) {
				t.Fatalf("cleanup calls = %v, want %v", calls, tc.want)
			}
		})
	}
}

// TestMain reports the restore proxy as every container's PID 1 and stubs
// host libcuda mountinfo provenance: the fake runtimes return PIDs that do not
// exist on the test machine (real provenance is tested directly in
// restore_preload_security_test.go).
func TestMain(m *testing.M) {
	readInitCmdline = func(int) (string, error) { return podcontract.RestoreProxyPath, nil }
	verifyHostLibCUDAProvenanceFunc = func(string, int, *specs.Spec, string) (string, error) { return "1:1", nil }
	os.Exit(m.Run())
}

type restoreFakeRuntime struct {
	resolvedID             string
	resolveCount           int
	resolvedByPodContainer string
	resolveByPodHit        bool
	imageID                string
	imageIDError           error
	imageIDHit             bool
	env                    []string
	apparmorProfile        string
}

func (r *restoreFakeRuntime) ResolveContainer(ctx context.Context, id string) (int, *specs.Spec, error) {
	r.resolvedID = id
	r.resolveCount++
	return 123, &specs.Spec{Process: &specs.Process{Env: r.env, ApparmorProfile: r.apparmorProfile}}, nil
}

func (r *restoreFakeRuntime) ResolveContainerIDByPod(ctx context.Context, pod, ns, ctr string) (string, error) {
	return "", errors.New("pod lookup should not be used")
}

func (r *restoreFakeRuntime) ResolveContainerByPod(ctx context.Context, pod, ns, ctr string) (int, *specs.Spec, error) {
	r.resolveByPodHit = true
	r.resolvedByPodContainer = ctr
	return 0, nil, errors.New("pod lookup should not be used")
}

func (r *restoreFakeRuntime) ResolveContainerImageID(_ context.Context, _ string) (string, error) {
	r.imageIDHit = true
	return r.imageID, r.imageIDError
}

func (r *restoreFakeRuntime) ResolveContainerPodUID(context.Context, string) (string, error) {
	return "", errors.New("not implemented")
}

func (r *restoreFakeRuntime) TerminateContainer(context.Context, string) error {
	return errors.New("not implemented")
}

func (r *restoreFakeRuntime) Close() error { return nil }

func TestInspectRestoreUsesContainerIDWhenProvided(t *testing.T) {
	manifest := types.NewCheckpointManifest(
		"content-uid-123",
		"main",
		types.CRIUDumpManifest{},
		types.NewSourcePodManifest("source-id", 456, "node-1", "source-pod", "default", "10.0.0.11", nil),
		types.OverlayManifest{},
		types.HostManifest{},
	)
	rt := &restoreFakeRuntime{}
	_, _, err := inspectRestore(
		context.Background(),
		rt,
		testr.New(t),
		RestoreRequest{
			ContentUID:               "content-uid-123",
			ContainerID:              "placeholder-id",
			PodName:                  "virtual-pod-name",
			PodNamespace:             "default",
			ArtifactContainerName:    "main",
			DestinationContainerName: "engine-0",
		},
		manifest,
	)
	if err != nil {
		t.Fatalf("inspectRestore: %v", err)
	}
	if rt.resolvedID != "placeholder-id" {
		t.Fatalf("ResolveContainer called with %q, want placeholder-id", rt.resolvedID)
	}
	if rt.resolveByPodHit {
		t.Fatal("ResolveContainerByPod should not be used when ContainerID is provided")
	}
}

func TestInspectRestoreComparesRuntimeImageID(t *testing.T) {
	const (
		captured = "sha256:1111111111111111111111111111111111111111111111111111111111111111"
		rebuilt  = "sha256:2222222222222222222222222222222222222222222222222222222222222222"
	)
	tests := []struct {
		name            string
		sourceID        string
		targetID        string
		targetError     error
		skipCompatCheck bool
		want            []compat.Mismatch
		wantNoLookup    bool
	}{
		{
			name:     "same runtime content",
			sourceID: captured,
			targetID: captured,
		},
		{
			name:     "different runtime content",
			sourceID: captured,
			targetID: rebuilt,
			want:     []compat.Mismatch{{Check: compat.CheckImageDigest, Source: captured, Target: rebuilt}},
		},
		{
			name:     "artifact without a runtime image ID",
			targetID: captured,
		},
		{
			name:     "target without a runtime image ID",
			sourceID: captured,
		},
		{
			name:        "runtime image ID unavailable is left uncompared",
			sourceID:    captured,
			targetError: errors.New("runtime unavailable"),
		},
		{
			name:            "skipped check never asks the runtime",
			sourceID:        captured,
			targetID:        rebuilt,
			skipCompatCheck: true,
			wantNoLookup:    true,
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			manifest := types.NewCheckpointManifest(
				"content-uid-123",
				"main",
				types.CRIUDumpManifest{},
				types.NewSourcePodManifest("source-id", 456, "node-1", "source-pod", "default", "10.0.0.11", nil),
				types.OverlayManifest{},
				types.HostManifest{},
			)
			manifest.K8s.ImageID = tc.sourceID
			rt := &restoreFakeRuntime{imageID: tc.targetID, imageIDError: tc.targetError}

			_, _, err := inspectRestore(
				context.Background(),
				rt,
				testr.New(t),
				RestoreRequest{
					ContentUID:               "content-uid-123",
					ContainerID:              "placeholder-id",
					PodName:                  "restore-pod",
					PodNamespace:             "default",
					ArtifactContainerName:    "main",
					DestinationContainerName: "main",
					SkipCompatCheck:          tc.skipCompatCheck,
				},
				manifest,
			)
			if tc.wantNoLookup && rt.imageIDHit {
				t.Fatal("resolved the runtime image ID while the check was skipped")
			}
			if len(tc.want) == 0 {
				if err != nil {
					t.Fatalf("inspectRestore: %v", err)
				}
				return
			}
			var incompatible *compat.IncompatibleError
			if !errors.As(err, &incompatible) {
				t.Fatalf("error = %v, want *compat.IncompatibleError", err)
			}
			if incompatible.Gate != compat.GateInspect {
				t.Fatalf("gate = %q, want %q", incompatible.Gate, compat.GateInspect)
			}
			if !reflect.DeepEqual(incompatible.Mismatches, tc.want) {
				t.Fatalf("mismatches = %+v, want %+v", incompatible.Mismatches, tc.want)
			}
		})
	}
}

func TestLSMProfileFromSpec(t *testing.T) {
	for name, tc := range map[string]struct {
		spec *specs.Spec
		want string
	}{
		"AppArmor": {spec: &specs.Spec{Process: &specs.Process{ApparmorProfile: "cri-containerd.apparmor.d"}},
			want: "apparmor:cri-containerd.apparmor.d"},
		"SELinux": {spec: &specs.Spec{Process: &specs.Process{SelinuxLabel: "system_u:system_r:container_t:s0:c1,c2"}},
			want: "selinux:system_u:system_r:container_t:s0:c1,c2"},
		"unconfined AppArmor": {spec: &specs.Spec{Process: &specs.Process{ApparmorProfile: "unconfined"}},
			want: criu.LSMProfileNone},
		"no label":   {spec: &specs.Spec{Process: &specs.Process{}}, want: criu.LSMProfileNone},
		"no process": {spec: &specs.Spec{}, want: criu.LSMProfileNone},
		"no spec":    {want: criu.LSMProfileNone},
	} {
		t.Run(name, func(t *testing.T) {
			if got := lsmProfileFromSpec(tc.spec); got != tc.want {
				t.Fatalf("lsmProfileFromSpec = %q, want %q", got, tc.want)
			}
		})
	}
}

func TestInspectRestoreTakesThePlaceholdersLSMProfile(t *testing.T) {
	manifest := types.NewCheckpointManifest(
		"content-uid-123",
		"main",
		types.CRIUDumpManifest{},
		types.NewSourcePodManifest("source-id", 456, "node-1", "source-pod", "default", "10.0.0.11", nil),
		types.OverlayManifest{},
		types.HostManifest{},
	)
	rt := &restoreFakeRuntime{apparmorProfile: "cri-containerd.apparmor.d"}

	snap, _, err := inspectRestore(context.Background(), rt, testr.New(t), RestoreRequest{
		ContentUID:               "content-uid-123",
		ContainerID:              "placeholder-id",
		PodName:                  "restore-pod",
		PodNamespace:             "default",
		ArtifactContainerName:    "main",
		DestinationContainerName: "main",
	}, manifest)

	if err != nil {
		t.Fatalf("inspectRestore: %v", err)
	}
	if snap.LSMProfile != "apparmor:cri-containerd.apparmor.d" {
		t.Fatalf("LSMProfile = %q", snap.LSMProfile)
	}
}

func TestInspectRestoreRequiresTheRestoreProxy(t *testing.T) {
	manifest := types.NewCheckpointManifest(
		"content-uid-123",
		"main",
		types.CRIUDumpManifest{},
		types.NewSourcePodManifest("source-id", 456, "node-1", "source-pod", "default", "10.0.0.11", nil),
		types.OverlayManifest{},
		types.HostManifest{},
	)
	for name, tc := range map[string]struct {
		cmdline      string
		readErr      error
		withoutProxy bool
		wantErr      string
	}{
		"the proxy":            {cmdline: "/snapshot-control/snapshot-restore-proxy"},
		"a node without it":    {cmdline: "sleep infinity", withoutProxy: true},
		"the image's command":  {cmdline: "sleep infinity", wantErr: "NRI plugin did not set up this container"},
		"the proxy with args":  {cmdline: "/snapshot-control/snapshot-restore-proxy --x", wantErr: "NRI plugin"},
		"PID 1 cannot be read": {readErr: errors.New("no such process"), wantErr: "no such process"},
	} {
		t.Run(name, func(t *testing.T) {
			var readPID int
			original := readInitCmdline
			readInitCmdline = func(pid int) (string, error) {
				readPID = pid
				return tc.cmdline, tc.readErr
			}
			t.Cleanup(func() { readInitCmdline = original })

			_, _, err := inspectRestore(context.Background(), &restoreFakeRuntime{}, testr.New(t), RestoreRequest{
				ContentUID:               "content-uid-123",
				ContainerID:              "placeholder-id",
				PodName:                  "restore-pod",
				PodNamespace:             "default",
				ArtifactContainerName:    "main",
				DestinationContainerName: "main",
				WithoutProxy:             tc.withoutProxy,
			}, manifest)

			if tc.withoutProxy {
				if err != nil || readPID != 0 {
					t.Fatalf("inspectRestore: %v, read PID %d; want no error and no PID 1 check", err, readPID)
				}
				return
			}
			if readPID != 123 {
				t.Fatalf("read PID %d, want the container's PID 1, 123", readPID)
			}
			if tc.wantErr == "" {
				if err != nil {
					t.Fatalf("inspectRestore: %v", err)
				}
				return
			}
			if err == nil || !strings.Contains(err.Error(), tc.wantErr) {
				t.Fatalf("error = %v, want it to contain %q", err, tc.wantErr)
			}
		})
	}
}

func TestInspectRestoreUsesDestinationNameForPodLookup(t *testing.T) {
	manifest := types.NewCheckpointManifest(
		"content-uid-123",
		"main",
		types.CRIUDumpManifest{},
		types.NewSourcePodManifest("source-id", 456, "node-1", "source-pod", "default", "10.0.0.11", nil),
		types.OverlayManifest{},
		types.NewHostManifest("6.17.0"),
	)
	rt := &restoreFakeRuntime{}
	_, _, err := inspectRestore(
		context.Background(),
		rt,
		testr.New(t),
		RestoreRequest{
			ContentUID:               "content-uid-123",
			PodName:                  "virtual-pod-name",
			PodNamespace:             "default",
			ArtifactContainerName:    "main",
			DestinationContainerName: "engine-0",
		},
		manifest,
	)
	if err == nil {
		t.Fatal("inspectRestore should report the fake pod lookup error")
	}
	if rt.resolvedByPodContainer != "engine-0" {
		t.Fatalf("ResolveContainerByPod called with container %q, want engine-0", rt.resolvedByPodContainer)
	}
}

func TestNewRestoreCleanupError(t *testing.T) {
	cleanupErr := errors.New("unmount failed")
	retErr := NewRestoreCleanupError(fmt.Errorf("unmount artifact: %w", cleanupErr))
	if !errors.Is(retErr, cleanupErr) || !strings.Contains(retErr.Error(), "unmount artifact") {
		t.Fatalf("cleanup error = %v", retErr)
	}
	var typedErr *RestoreCleanupError
	if !errors.As(retErr, &typedErr) {
		t.Fatalf("cleanup error type = %T, want *RestoreCleanupError", retErr)
	}
}

func TestValidateRestoreManifest(t *testing.T) {
	manifest := types.NewCheckpointManifest(
		"content-uid-123",
		"main",
		types.CRIUDumpManifest{},
		types.NewSourcePodManifest("source-id", 456, "node-1", "source-pod", "team-a", "10.0.0.11", nil),
		types.OverlayManifest{},
		types.HostManifest{},
	)

	for _, tc := range []struct {
		name string
		req  RestoreRequest
		want string
	}{
		{name: "matching identity", req: RestoreRequest{ContentUID: "content-uid-123", ArtifactContainerName: "main", DestinationContainerName: "engine-0"}},
		{
			name: "content UID mismatch",
			req:  RestoreRequest{ContentUID: "other", ArtifactContainerName: "main", DestinationContainerName: "engine-0"},
			want: "does not match requested artifact",
		},
		{
			name: "container mismatch",
			req:  RestoreRequest{ContentUID: "content-uid-123", ArtifactContainerName: "worker", DestinationContainerName: "engine-0"},
			want: "does not match requested artifact",
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			err := validateRestoreManifest(tc.req, manifest)
			if tc.want == "" && err != nil {
				t.Fatalf("validateRestoreManifest() error = %v", err)
			}
			if tc.want != "" && (err == nil || !strings.Contains(err.Error(), tc.want)) {
				t.Fatalf("validateRestoreManifest() error = %v, want substring %q", err, tc.want)
			}
		})
	}
}

func TestRestoreInNamespaceJobFileRequirement(t *testing.T) {
	for _, tc := range []struct {
		name            string
		cuInterposePIDs []int // nil means native CUDA, empty means frontend only
		wantStopsAt     string
	}{
		{name: "native multi-GPU without launch-job", wantStopsAt: "invalid target pod IP"},
		{name: "frontend-only multi-GPU without launch-job", cuInterposePIDs: []int{}, wantStopsAt: "invalid target pod IP"},
		{name: "coordinator multi-GPU missing", cuInterposePIDs: []int{43}, wantStopsAt: "invalid target pod IP"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			checkpointDir := t.TempDir()
			manifest := types.NewCheckpointManifest(
				"content-uid-123", "main", types.CRIUDumpManifest{},
				types.NewSourcePodManifest("source-id", 456, "node-1", "source-pod", "default", "10.0.0.11", nil),
				types.OverlayManifest{}, types.HostManifest{},
			)
			manifest.CUDA.PIDs = []int{42, 43}
			manifest.CUDA.SourceGPUUUIDs = []string{"GPU-aaa", "GPU-bbb"}
			if tc.cuInterposePIDs != nil {
				manifest.CuInterpose = testCuInterposeIdentity()
				manifest.CuInterpose.PIDs = tc.cuInterposePIDs
			}
			// Stopping at IP validation exercises jobfile selection in the real restore
			// preflight without reaching namespace or CUDA operations.
			manifest.CRIUDump.CRIU.TcpEstablished = true
			t.Setenv(criu.InetRemapEnvVar, "")
			if err := types.WriteManifest(checkpointDir, manifest); err != nil {
				t.Fatal(err)
			}
			_, err := RestoreInNamespace(context.Background(), RestoreOptions{
				CheckpointPath: checkpointDir, TargetPodIP: "invalid",
			}, testr.New(t))
			if err == nil || !strings.Contains(err.Error(), tc.wantStopsAt) {
				t.Fatalf("RestoreInNamespace() = %v, want preflight to stop at %q", err, tc.wantStopsAt)
			}
		})
	}
}

func TestRemainingDuration(t *testing.T) {
	got := remainingDuration(10*time.Second, 4*time.Second, 3*time.Second)
	if got != 3*time.Second {
		t.Fatalf("remainingDuration = %s, want 3s", got)
	}
	if remainingDuration(5*time.Second, 4*time.Second, 3*time.Second) != 0 {
		t.Fatal("remainingDuration should not go negative")
	}
}

func TestExistingMountPaths(t *testing.T) {
	targetRoot := t.TempDir()
	if err := os.MkdirAll(filepath.Join(targetRoot, "model-cache"), 0o755); err != nil {
		t.Fatalf("MkdirAll: %v", err)
	}
	if err := os.WriteFile(filepath.Join(targetRoot, "etc-hostname"), nil, 0o600); err != nil {
		t.Fatalf("WriteFile: %v", err)
	}

	got := existingMountPaths(targetRoot, []string{"/model-cache", "/data", "/etc-hostname"}, nil)
	want := []string{"/model-cache", "/etc-hostname"}
	if !reflect.DeepEqual(got, want) {
		t.Errorf("existingMountPaths = %#v, want %#v", got, want)
	}

	if got := existingMountPaths(targetRoot, nil, nil); len(got) != 0 {
		t.Errorf("existingMountPaths of nothing = %#v, want empty", got)
	}
}

type restoreSourceMounter struct {
	bundleDone chan struct{}
	artifact   string
	staged     string
	fail       bool
	cancel     context.CancelFunc
	events     *[]string
}

type restoreSourceMount struct {
	done   chan struct{}
	name   string
	events *[]string
}

func (m restoreSourceMount) NsFd() *os.File { return nil }
func (m restoreSourceMount) Release() error { return nil }
func (m restoreSourceMount) Unmount(ctx context.Context) error {
	if ctx.Err() != nil {
		return ctx.Err()
	}
	*m.events = append(*m.events, "unmount "+m.name)
	if m.done != nil {
		close(m.done)
	}
	return nil
}
func (m *restoreSourceMounter) MountBundle(context.Context, int) (nsmount.MountPoint, error) {
	return restoreSourceMount{done: m.bundleDone, name: "bundle", events: m.events}, nil
}
func (m *restoreSourceMounter) MountCuInterpose(context.Context, nsmount.MountPoint) (nsmount.MountPoint, error) {
	return restoreSourceMount{name: "snapshot-cuda", events: m.events}, nil
}
func (m *restoreSourceMounter) source(name string) (nsmount.MountPoint, error) {
	*m.events = append(*m.events, "mount "+name)
	if m.cancel != nil {
		m.cancel()
	}
	if m.fail {
		return nil, errors.New("mount failed")
	}
	return restoreSourceMount{name: name, events: m.events}, nil
}
func (m *restoreSourceMounter) MountArtifact(_ context.Context, _ nsmount.MountPoint, path string) (nsmount.MountPoint, error) {
	m.artifact = path
	return m.source("artifact")
}
func (m *restoreSourceMounter) MountPageBroker(_ context.Context, _ nsmount.MountPoint, path string) (nsmount.MountPoint, error) {
	m.staged = path
	return m.source("staged")
}

func TestRestoreSourceAndAbortCleanup(t *testing.T) {
	for _, tc := range []struct {
		name         string
		mode         string
		mountFailure bool
		cancel       bool
	}{
		{name: "default direct"},
		{name: "explicit staged", mode: "staged"},
		{name: "direct", mode: "direct"},
		{name: "direct exec failure", mode: "direct", mountFailure: true},
		{name: "direct cancellation", mode: "direct", mountFailure: true, cancel: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			origExec := execNSRestoreFunc
			t.Cleanup(func() { execNSRestoreFunc = origExec })

			base := t.TempDir()
			artifact, err := nsmount.ResolveArtifactPath(base, "content", "main")
			if err != nil {
				t.Fatal(err)
			}
			if err := os.MkdirAll(artifact, 0700); err != nil {
				t.Fatal(err)
			}
			manifest := &types.CheckpointManifest{Artifact: types.ArtifactManifest{ContentUID: "content", ContainerName: "main"}}
			if err := types.WriteManifest(artifact, manifest); err != nil {
				t.Fatal(err)
			}
			listener, err := net.Listen("unix", filepath.Join(t.TempDir(), "broker.sock"))
			if err != nil {
				t.Fatal(err)
			}
			defer listener.Close()
			ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
			defer cancel()
			var events []string
			bundleDone := make(chan struct{})
			mounts := &restoreSourceMounter{fail: tc.mountFailure, events: &events, bundleDone: bundleDone}

			var gotHostCheckpointPath string
			execDone := make(chan struct{})
			execNSRestoreFunc = func(_ context.Context, _ logr.Logger, _ RestoreRequest, _ *types.RestoreContainerSnapshot, _ nsmount.MountPoint, ckptPath string, _ *pagebroker.CustomStorageExecution) (*RestoreInNamespaceResult, error) {
				gotHostCheckpointPath = ckptPath
				if tc.cancel {
					cancel()
				}
				close(execDone)
				return nil, errors.New("injected nsrestore failure")
			}

			server := make(chan error, 1)
			go func() {
				transaction := ""
				for i := 0; i < 2; i++ {
					connection, err := listener.Accept()
					if err != nil {
						server <- err
						return
					}
					err = func() error {
						defer connection.Close()
						request, err := readPageBrokerTestRequest(connection)
						if err != nil {
							return err
						}
						response := &pagebroker.Response{}
						if i == 0 {
							transaction = request.GetTransactionId()
							if transaction == "" {
								return errors.New("missing transaction")
							}
							if tc.mode != "staged" {
								if request.GetDirectRestore().GetSource().GetFilesystem().GetDirectory() != artifact {
									return errors.New("wrong direct restore source")
								}
								response.Result = &pagebroker.Response_DirectRestoreReady{DirectRestoreReady: &pagebroker.DirectRestoreReady{}}
							} else {
								if request.GetStagedRestore().GetSource().GetFilesystem().GetDirectory() != artifact {
									return errors.New("wrong staged restore source")
								}
								response.Result = &pagebroker.Response_StagedRestoreDirectory{StagedRestoreDirectory: &pagebroker.StagedRestoreDirectory{ImageDirectory: proto.String("/pagebroker/staging/restore/test")}}
							}
						} else {
							if request.GetAbort() == nil || request.GetTransactionId() != transaction {
								return errors.New("expected abort of prepared restore")
							}
							select {
							case <-execDone:
							default:
								return errors.New("abort arrived before nsrestore attempt completed")
							}
							response.Result = &pagebroker.Response_AbortComplete{AbortComplete: &pagebroker.AbortComplete{}}
						}
						return replyPageBrokerTest(connection, request, response)
					}()
					if err != nil {
						server <- err
						return
					}
				}
				server <- nil
			}()
			_, err = Restore(ctx, &restoreFakeRuntime{}, testr.New(t), RestoreRequest{
				BasePath: base, ContentUID: "content", ArtifactContainerName: "main", ContainerID: "placeholder",
				SkipCompatCheck:       true,
				PageBrokerRestoreMode: tc.mode, PageBrokerControlSocketPath: listener.Addr().String(),
			}, mounts)
			if err == nil {
				t.Fatal("restore unexpectedly succeeded")
			}
			select {
			case err := <-server:
				if err != nil {
					t.Fatal(err)
				}
			case <-time.After(6 * time.Second):
				t.Fatal("restore did not abort its transaction")
			}
			wantPath := artifact
			if tc.mode == "staged" {
				wantPath = "/pagebroker/staging/restore/test"
			}
			if gotHostCheckpointPath != wantPath {
				t.Fatalf("host checkpoint path = %q, want %q", gotHostCheckpointPath, wantPath)
			}
			if len(events) != 0 || mounts.artifact != "" || mounts.staged != "" {
				t.Fatalf("expected zero container bundle/source mounts, got events=%v mounts=%+v", events, mounts)
			}
			if _, err := types.ReadManifest(artifact); err != nil {
				t.Fatalf("source was removed: %v", err)
			}
		})
	}
}

func testCuInterposeIdentity() *types.CuInterposeManifest {
	return &types.CuInterposeManifest{
		Libraries: map[string]types.CuInterposeLibraryIdentity{
			types.CuInterposeFrontend: {SHA256: strings.Repeat("a", 64)},
			types.CuInterposeCore:     {SHA256: strings.Repeat("b", 64)},
		},
		PIDs: []int{},
	}
}

type cleanupMount struct {
	count  *int
	events chan<- string
	name   string
}

func (m cleanupMount) Unmount(context.Context) error {
	*m.count++
	m.events <- "unmount " + m.name
	return nil
}

func (m cleanupMount) NsFd() *os.File {
	return nil
}

func (m cleanupMount) Release() error { return nil }

type cleanupMounter struct {
	bundle, staging, mounted int
	events                   chan<- string
}

func (m *cleanupMounter) MountBundle(context.Context, int) (nsmount.MountPoint, error) {
	m.mounted++
	return cleanupMount{&m.bundle, m.events, "bundle"}, nil
}
func (m *cleanupMounter) MountCuInterpose(context.Context, nsmount.MountPoint) (nsmount.MountPoint, error) {
	return nil, errors.New("unexpected cuinterpose mount")
}
func (m *cleanupMounter) MountPageBroker(context.Context, nsmount.MountPoint, string) (nsmount.MountPoint, error) {
	m.mounted++
	return cleanupMount{&m.staging, m.events, "staging"}, nil
}
func (m *cleanupMounter) MountArtifact(context.Context, nsmount.MountPoint, string) (nsmount.MountPoint, error) {
	return nil, errors.New("unexpected artifact mount")
}

func TestRestoreSkipsAbortAfterFailedConnection(t *testing.T) {
	base := t.TempDir()
	artifact, err := nsmount.ResolveArtifactPath(base, "content", "main")
	if err != nil {
		t.Fatal(err)
	}
	if err := os.MkdirAll(artifact, 0700); err != nil {
		t.Fatal(err)
	}
	manifest := &types.CheckpointManifest{Artifact: types.ArtifactManifest{ContentUID: "content", ContainerName: "main"}}
	if err := types.WriteManifest(artifact, manifest); err != nil {
		t.Fatal(err)
	}

	// A permanent dial error (ENOTDIR): the control socket path has a regular
	// file where a directory belongs. No listener ever runs, so an Abort
	// attempt here would surface as a second "abort PageBroker restore" error.
	regularFile := filepath.Join(t.TempDir(), "not-a-directory")
	if err := os.WriteFile(regularFile, nil, 0o600); err != nil {
		t.Fatal(err)
	}
	socketPath := filepath.Join(regularFile, "pagebroker.sock")

	ctx, cancel := context.WithTimeout(context.Background(), pageBrokerTestTimeout)
	defer cancel()
	var events []string
	mounts := &restoreSourceMounter{events: &events}
	_, err = Restore(ctx, &restoreFakeRuntime{}, testr.New(t), RestoreRequest{
		BasePath: base, ContentUID: "content", ArtifactContainerName: "main", ContainerID: "placeholder",
		PageBrokerControlSocketPath: socketPath, SkipCompatCheck: true,
	}, mounts)
	if err == nil || !strings.Contains(err.Error(), "prepare PageBroker restore") {
		t.Fatalf("restore error = %v, want a prepare failure", err)
	}
	if strings.Contains(err.Error(), "abort PageBroker restore") {
		t.Fatalf("restore error = %v, want no Abort attempt after a failed connection", err)
	}
}

func TestRestoreReturnsBothRestoreAndAbortErrorsOnCleanupFailure(t *testing.T) {
	base := t.TempDir()
	directory, err := nsmount.ResolveArtifactPath(base, "content", "main")
	if err != nil {
		t.Fatal(err)
	}
	if err := os.MkdirAll(directory, 0700); err != nil {
		t.Fatal(err)
	}
	manifest := types.NewCheckpointManifest("content", "main", types.CRIUDumpManifest{},
		types.SourcePodManifest{}, types.OverlayManifest{}, types.HostManifest{})
	if err := types.WriteManifest(directory, manifest); err != nil {
		t.Fatal(err)
	}

	listener := listenPageBroker(t)
	server := make(chan error, 1)
	go func() {
		// Stage: succeed, so nsrestore runs and fails (no real nsrestore binary).
		// Abort: close without a reply, so the Abort below also fails.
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
		response := &pagebroker.Response{
			Result: &pagebroker.Response_StagedRestoreDirectory{StagedRestoreDirectory: &pagebroker.StagedRestoreDirectory{ImageDirectory: &directory}},
		}
		if err := replyPageBrokerTest(connection, request, response); err != nil {
			connection.Close()
			server <- err
			return
		}
		connection.Close()

		connection, err = listener.Accept()
		if err != nil {
			server <- err
			return
		}
		if _, err := readPageBrokerTestRequest(connection); err != nil {
			connection.Close()
			server <- err
			return
		}
		connection.Close() // No reply: the client's Abort fails.
		server <- nil
	}()

	mounts := &cleanupMounter{events: make(chan string, 8)}
	ctx, cancel := context.WithTimeout(context.Background(), pageBrokerTestTimeout)
	defer cancel()
	_, err = Restore(ctx, &restoreFakeRuntime{}, testr.New(t), RestoreRequest{
		BasePath: base, ContentUID: "content", ArtifactContainerName: "main", ContainerID: "placeholder",
		PageBrokerControlSocketPath: listener.Addr().String(),
		PageBrokerRestoreMode:       "staged", SkipCompatCheck: true,
	}, mounts)
	if err == nil || !strings.Contains(err.Error(), "nsrestore failed") {
		t.Fatalf("restore error = %v, want the nsrestore failure", err)
	}
	if !strings.Contains(err.Error(), "abort PageBroker restore") {
		t.Fatalf("restore error = %v, want the Abort failure joined in too", err)
	}
	waitPageBrokerTest(t, server)
}

func TestRestoreSuccessfulCPURestoreUnmountsBeforeCommitAndSkipsAbort(t *testing.T) {
	base := t.TempDir()
	directory, err := nsmount.ResolveArtifactPath(base, "content", "main")
	if err != nil {
		t.Fatal(err)
	}
	if err := os.MkdirAll(directory, 0700); err != nil {
		t.Fatal(err)
	}
	manifest := types.NewCheckpointManifest("content", "main", types.CRIUDumpManifest{},
		types.SourcePodManifest{}, types.OverlayManifest{}, types.HostManifest{})
	if err := types.WriteManifest(directory, manifest); err != nil {
		t.Fatal(err)
	}

	events := make(chan string, 8)
	originalExec := execNSRestoreFunc
	t.Cleanup(func() { execNSRestoreFunc = originalExec })
	execNSRestoreFunc = func(context.Context, logr.Logger, RestoreRequest, *types.RestoreContainerSnapshot, nsmount.MountPoint, string, *pagebroker.CustomStorageExecution) (*RestoreInNamespaceResult, error) {
		return &RestoreInNamespaceResult{
			RestoredPID:  4242,
			CleanupError: &CleanupError{Action: "unmount something", Message: "fake cleanup failure"},
		}, nil
	}
	originalValidate := validateRestoredProcessFunc
	t.Cleanup(func() { validateRestoredProcessFunc = originalValidate })
	validateRestoredProcessFunc = func(context.Context, string, int, logr.Logger) error { return nil }

	listener := listenPageBroker(t)
	server := make(chan error, 1)
	go func() {
		for _, step := range []string{"stage", "commit"} {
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
			switch step {
			case "stage":
				if request.GetStagedRestore() == nil {
					err = errors.New("expected StagedRestore")
				}
				response.Result = &pagebroker.Response_StagedRestoreDirectory{StagedRestoreDirectory: &pagebroker.StagedRestoreDirectory{ImageDirectory: &directory}}
			case "commit":
				if request.GetCommit() == nil {
					err = errors.New("expected Commit")
				}
				events <- "commit request received"
				response.Result = &pagebroker.Response_CommitComplete{CommitComplete: &pagebroker.CommitComplete{}}
			}
			if err == nil {
				err = replyPageBrokerTest(connection, request, response)
			}
			connection.Close()
			if err != nil {
				server <- err
				return
			}
		}
		server <- nil
	}()

	mounts := &cleanupMounter{events: events}
	ctx, cancel := context.WithTimeout(context.Background(), pageBrokerTestTimeout)
	defer cancel()
	restored, err := Restore(ctx, &restoreFakeRuntime{}, testr.New(t), RestoreRequest{
		BasePath: base, ContentUID: "content", ArtifactContainerName: "main", ContainerID: "placeholder",
		PageBrokerControlSocketPath: listener.Addr().String(),
		PageBrokerRestoreMode:       "staged", SkipCompatCheck: true,
	}, mounts)

	var cleanupErr *RestoreCleanupError
	if !errors.As(err, &cleanupErr) {
		t.Fatalf("restore error = %v, want a *RestoreCleanupError wrapping the fake nsrestore cleanup failure", err)
	}
	if !strings.Contains(err.Error(), "fake cleanup failure") {
		t.Fatalf("restore error = %v, want it to carry the fake cleanup failure", err)
	}
	if restored.RestoredPID != 4242 {
		t.Fatalf("restore result = %+v, want the successful restore's PID preserved despite the cleanup error", restored)
	}

	waitPageBrokerTest(t, server)
	close(events)
	var observed []string
	for event := range events {
		observed = append(observed, event)
	}
	if mounts.mounted != 0 || mounts.bundle != 0 || mounts.staging != 0 {
		t.Fatalf("expected zero container mounts during CPU restore, got %+v", mounts)
	}
	want := []string{"commit request received"}
	if !reflect.DeepEqual(observed, want) {
		t.Fatalf("event order = %v, want %v (Commit received with zero container mounts, Abort never sent)", observed, want)
	}
}

func TestStagedRestoreFailureOrdersMountCleanupAndAbort(t *testing.T) {
	const gpuUUID = "GPU-11111111-1111-1111-1111-111111111111"
	for _, mode := range []string{"cpu", "invalid-context", "custom-storage"} {
		t.Run(mode, func(t *testing.T) {
			base := t.TempDir()
			directory, err := nsmount.ResolveArtifactPath(base, "content", "main")
			if err != nil {
				t.Fatal(err)
			}
			if err := os.MkdirAll(directory, 0700); err != nil {
				t.Fatal(err)
			}
			manifest := types.NewCheckpointManifest("content", "main", types.CRIUDumpManifest{},
				types.SourcePodManifest{}, types.OverlayManifest{}, types.HostManifest{})
			manifest.CUDA.CustomStorage = mode != "cpu"
			runtime := &restoreFakeRuntime{}
			if mode == "custom-storage" {
				manifest.CUDA.PIDs = []int{12}
				manifest.CUDA.SourceGPUUUIDs = []string{gpuUUID}
				runtime.env = []string{"NVIDIA_VISIBLE_DEVICES=" + gpuUUID}
				tools := t.TempDir()
				if err := os.WriteFile(filepath.Join(tools, "nvidia-smi"), []byte("#!/bin/sh\necho '"+gpuUUID+", Test GPU, 590.00'\n"), 0700); err != nil {
					t.Fatal(err)
				}
				t.Setenv("PATH", tools)
			}
			if err := types.WriteManifest(directory, manifest); err != nil {
				t.Fatal(err)
			}
			listener := listenPageBroker(t)
			server := make(chan error, 1)
			// Leave room for duplicate cleanup events so the order assertion reports them.
			events := make(chan string, 8)
			go func() {
				steps := []string{"stage", "abort"}
				if mode == "invalid-context" {
					steps = nil
				}
				for _, step := range steps {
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
					switch step {
					case "stage":
						if request.GetStagedRestore() == nil {
							err = errors.New("expected StagedRestore")
						}
						response.Result = &pagebroker.Response_StagedRestoreDirectory{StagedRestoreDirectory: &pagebroker.StagedRestoreDirectory{ImageDirectory: &directory}}
					case "abort":
						if request.GetAbort() == nil {
							err = errors.New("expected Abort")
						}
						events <- "abort"
						response.Result = &pagebroker.Response_AbortComplete{AbortComplete: &pagebroker.AbortComplete{}}
					}
					if err == nil {
						err = replyPageBrokerTest(connection, request, response)
					}
					connection.Close()
					if err != nil {
						server <- err
						return
					}
				}
				server <- nil
			}()
			mounts := &cleanupMounter{events: events}
			ctx, cancel := context.WithTimeout(context.Background(), pageBrokerTestTimeout)
			defer cancel()
			_, err = Restore(ctx, runtime, testr.New(t), RestoreRequest{
				BasePath: base, ContentUID: "content", ArtifactContainerName: "main", ContainerID: "placeholder",
				PageBrokerControlSocketPath: listener.Addr().String(),
				PageBrokerRestoreMode:       "staged", CustomStorageAvailable: true, SkipCompatCheck: true,
			}, mounts)
			if err == nil {
				t.Fatal("expected restore failure")
			}
			if mode == "invalid-context" && !strings.Contains(err.Error(), "GPU context requires captured PIDs") {
				t.Fatalf("expected GPU context failure before staging: %v", err)
			}
			if mode == "custom-storage" && !strings.Contains(err.Error(), "nsrestore failed") {
				t.Fatalf("expected failure after staging: %v", err)
			}
			if mounts.mounted != 0 || mounts.bundle != 0 || mounts.staging != 0 {
				t.Fatalf("expected zero container bundle/staging mounts, got %+v; restore: %v", mounts, err)
			}
			waitPageBrokerTest(t, server)
			close(events)
			var observed []string
			for event := range events {
				observed = append(observed, event)
			}
			var want []string
			switch mode {
			case "cpu", "custom-storage":
				want = []string{"abort"}
			}
			if !reflect.DeepEqual(observed, want) {
				t.Fatalf("cleanup order = %v, want %v", observed, want)
			}
		})
	}
}

func TestFailedRestoreWaitsForAbortBeforeTermination(t *testing.T) {
	for _, outcome := range []string{"drained", "termination-error"} {
		t.Run(outcome, func(t *testing.T) {
			listener := listenPageBroker(t)
			socketFD, err := unix.Socket(unix.AF_UNIX, unix.SOCK_STREAM|unix.SOCK_CLOEXEC, 0)
			if err != nil {
				t.Fatal(err)
			}
			directory, err := os.Open(filepath.Dir(listener.Addr().String()))
			if err != nil {
				t.Fatal(err)
			}
			brokerFD, err := unix.PidfdOpen(os.Getpid(), 0)
			if err != nil {
				t.Fatal(err)
			}
			gpu := &pagebroker.CustomStorageExecution{
				Socket: os.NewFile(uintptr(socketFD), "execution"), SocketDirectory: directory,
				BrokerProcess: os.NewFile(uintptr(brokerFD), "broker"),
				SocketName:    filepath.Base(listener.Addr().String()), TransactionID: "failed-restore", GPUContext: &pagebroker.GpuContext{},
			}
			defer gpu.Close()
			// The parent's endpoint was connected by nsrestore before it exited.
			if err := unix.Connect(int(gpu.Socket.Fd()), &unix.SockaddrUnix{Name: listener.Addr().String()}); err != nil {
				t.Fatal(err)
			}
			peer, err := listener.Accept()
			if err != nil {
				t.Fatal(err)
			}
			defer peer.Close()
			abortReceived, replyAllowed := make(chan struct{}), make(chan struct{})
			server := make(chan error, 1)
			go func() {
				connection, err := listener.Accept()
				if err != nil {
					server <- err
					return
				}
				defer connection.Close()
				request, err := readPageBrokerTestRequest(connection)
				if err != nil || request.GetAbort() == nil || request.GetTransactionId() != "failed-restore" {
					server <- fmt.Errorf("restore Abort: %v, %v", request, err)
					return
				}
				close(abortReceived)
				select {
				case <-replyAllowed:
				case <-time.After(pageBrokerTestTimeout):
					server <- errors.New("test did not release Abort reply")
					return
				}
				server <- replyPageBrokerTest(connection, request, &pagebroker.Response{
					Result: &pagebroker.Response_AbortComplete{AbortComplete: &pagebroker.AbortComplete{}},
				})
			}()
			terminated := make(chan struct{}, 1)
			finished := make(chan error, 1)
			stopError := errors.New("container termination failed")
			ctx, cancel := context.WithCancel(context.Background())
			cancel()
			go func() {
				finished <- abortRestoreTransaction(ctx, gpu, func(context.Context) error {
					terminated <- struct{}{}
					if outcome == "termination-error" {
						return stopError
					}
					return nil
				})
			}()
			select {
			case <-abortReceived:
			case err := <-server:
				t.Fatalf("Abort request failed: %v", err)
			case <-time.After(pageBrokerTestTimeout):
				t.Fatal("Abort did not arrive")
			}
			select {
			case <-terminated:
				t.Fatal("terminated before broker confirmed drain")
			case err := <-finished:
				t.Fatalf("cleanup returned before drain: %v", err)
			default:
			}
			close(replyAllowed)
			select {
			case err := <-finished:
				if outcome == "termination-error" {
					if !errors.Is(err, stopError) {
						t.Fatalf("termination error was lost: %v", err)
					}
				} else if err != nil {
					t.Fatal(err)
				}
			case <-time.After(pageBrokerTestTimeout):
				t.Fatal("cleanup did not finish after drain")
			}
			if len(terminated) != 1 {
				t.Fatal("failed container was not terminated exactly once")
			}
			waitPageBrokerTest(t, server)
		})
	}
}

func TestCustomStorageFilesReachChild(t *testing.T) {
	if os.Getenv("SNAPSHOT_TEST_CUSTOM_STORAGE_CHILD") == "wait-cancel" {
		file := os.NewFile(3, "cancellation")
		defer file.Close()
		var data [1]byte
		if _, err := file.Read(data[:]); !errors.Is(err, io.EOF) {
			t.Fatalf("cancellation pipe: %v", err)
		}
		_, _ = os.Stdout.WriteString("child observed cancellation\n")
		return
	}
	if os.Getenv("SNAPSHOT_TEST_CUSTOM_STORAGE_CHILD") == "1" {
		values := make(map[string]string)
		for i := 0; i < len(os.Args)-1; i++ {
			if strings.HasPrefix(os.Args[i], "--") {
				values[os.Args[i]] = os.Args[i+1]
			}
		}
		if values["--pagebroker-transaction"] != "restore" || values["--pagebroker-socket-name"] != "broker.sock" {
			t.Fatal("CustomStorage flags did not reach child")
		}
		for flag, want := range map[string]int{
			"--pagebroker-socket-directory-fd": firstExtraFileDescriptor + 2,
			"--host-proc-fd":                   firstExtraFileDescriptor + 3,
		} {
			fd, err := strconv.Atoi(values[flag])
			if err != nil || fd != want {
				t.Fatalf("%s=%q, want %d", flag, values[flag], want)
			}
			file := os.NewFile(uintptr(fd), flag)
			defer file.Close()
			data, err := os.ReadFile(fmt.Sprintf("/proc/self/fd/%d/marker", fd))
			if err != nil || string(data) != flag {
				t.Fatalf("inherited %s: %q, %v", flag, data, err)
			}
		}
		for flag, kind := range map[string]uint32{
			"--pagebroker-execution-fd": unix.S_IFSOCK,
			"--cancel-fd":               unix.S_IFIFO,
		} {
			fd, err := strconv.Atoi(values[flag])
			if err != nil {
				t.Fatal(err)
			}
			var info unix.Stat_t
			if err := unix.Fstat(fd, &info); err != nil || info.Mode&unix.S_IFMT != kind {
				t.Fatalf("inherited %s has wrong type: %v", flag, err)
			}
		}
		brokerFD, err := strconv.Atoi(values["--pagebroker-process-fd"])
		if err != nil {
			t.Fatal(err)
		}
		identity, err := os.ReadFile(fmt.Sprintf("/proc/self/fdinfo/%d", brokerFD))
		if err != nil || !strings.Contains(string(identity), fmt.Sprintf("Pid:\t%d\n", os.Getppid())) {
			t.Fatalf("inherited broker identity: %s, %v", identity, err)
		}
		gpuContext := new(pagebroker.GpuContext)
		if err := json.Unmarshal([]byte(values["--gpu-context"]), gpuContext); err != nil || len(gpuContext.CapturedPids) != 1 || gpuContext.CapturedPids[0] != 12 {
			t.Fatalf("inherited GPU context: %v, %v", gpuContext, err)
		}
		cancelFD, err := strconv.Atoi(values["--cancel-fd"])
		if err != nil {
			t.Fatal(err)
		}
		// Model nsenter exiting while nsrestore still owns the stdout pipe.
		child := exec.Command(os.Args[0], "-test.run=^TestCustomStorageFilesReachChild$")
		child.Env = append(os.Environ(), "SNAPSHOT_TEST_CUSTOM_STORAGE_CHILD=wait-cancel")
		child.ExtraFiles = []*os.File{os.NewFile(uintptr(cancelFD), "cancellation")}
		child.Stdout, child.Stderr = os.Stdout, os.Stderr
		if err := child.Start(); err != nil {
			t.Fatal(err)
		}
		return
	}
	openDirectory := func(marker string) *os.File {
		directory := t.TempDir()
		if err := os.WriteFile(filepath.Join(directory, "marker"), []byte(marker), 0600); err != nil {
			t.Fatal(err)
		}
		file, err := os.Open(directory)
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { _ = file.Close() })
		return file
	}
	socket, err := unix.Socket(unix.AF_UNIX, unix.SOCK_STREAM|unix.SOCK_CLOEXEC, 0)
	if err != nil {
		t.Fatal(err)
	}
	executionSocket := os.NewFile(uintptr(socket), "execution-socket")
	defer executionSocket.Close()
	brokerFD, err := unix.PidfdOpen(os.Getpid(), 0)
	if err != nil {
		t.Fatal(err)
	}
	brokerProcess := os.NewFile(uintptr(brokerFD), "broker")
	defer brokerProcess.Close()
	execution := &pagebroker.CustomStorageExecution{
		Socket:          executionSocket,
		BrokerProcess:   brokerProcess,
		SocketDirectory: openDirectory("--pagebroker-socket-directory-fd"),
		SocketName:      "broker.sock",
		GPUContext:      &pagebroker.GpuContext{CapturedPids: []uint32{12}},
		TransactionID:   "restore",
	}
	hostProc := openDirectory("--host-proc-fd")
	ctx, cancel := context.WithTimeout(context.Background(), pageBrokerTestTimeout)
	defer cancel()
	cmd := exec.CommandContext(ctx, os.Args[0], "-test.run=^TestCustomStorageFilesReachChild$", "--")
	cmd.Env = append(os.Environ(), "SNAPSHOT_TEST_CUSTOM_STORAGE_CHILD=1")
	cmd.ExtraFiles = []*os.File{openDirectory("mount-namespace"), openDirectory("nsrestore-binary")}
	closeFiles, err := addCustomStorageFiles(ctx, cmd, execution, hostProc)
	if err != nil {
		t.Fatal(err)
	}
	defer closeFiles()
	// After the wrapper exits, Cmd's process watcher no longer cancels it.
	// Disable that path so this test requires the independent context callback.
	cmd.Cancel = nil
	var output bytes.Buffer
	cmd.Stdout, cmd.Stderr = &output, &output
	wrapperPidfd := -1
	cmd.SysProcAttr = &syscall.SysProcAttr{PidFD: &wrapperPidfd}
	if err := cmd.Start(); err != nil {
		t.Fatal(err)
	}
	defer unix.Close(wrapperPidfd)
	t.Cleanup(func() { _ = cmd.Process.Kill() })
	finished := make(chan error, 1)
	go func() { finished <- cmd.Wait() }()
	poll := []unix.PollFd{{Fd: int32(wrapperPidfd), Events: unix.POLLIN}}
	if n, err := unix.Poll(poll, int(pageBrokerTestTimeout/time.Millisecond)); err != nil || n != 1 || poll[0].Revents&unix.POLLIN == 0 {
		t.Fatalf("wrapper did not exit: %v, %v", poll, err)
	}
	select {
	case err := <-finished:
		t.Fatalf("child did not retain stdout after wrapper exit: %v\n%s", err, output.String())
	default:
	}
	cancel()
	select {
	case err := <-finished:
		if err != nil && !errors.Is(err, context.Canceled) {
			t.Fatalf("child descriptor handoff: %v\n%s", err, output.String())
		}
		if !strings.Contains(output.String(), "child observed cancellation") {
			t.Fatalf("cancellation did not reach surviving child: %s", output.String())
		}
	case <-time.After(pageBrokerTestTimeout):
		t.Fatal("wrapper exit stopped cancellation of surviving child")
	}
}

// Only an AppArmor profile or "none" needs securityfs, and only where it is
// missing.
func TestMountSecurityFSForCRIUMountsOnlyWhenNeeded(t *testing.T) {
	visible := t.TempDir()
	if err := os.Mkdir(filepath.Join(visible, "apparmor"), 0o755); err != nil {
		t.Fatal(err)
	}
	for name, tc := range map[string]struct {
		path, profile string
	}{
		"no profile":               {path: t.TempDir(), profile: ""},
		"SELinux":                  {path: t.TempDir(), profile: "selinux:system_u:system_r:container_t:s0"},
		"none, AppArmor visible":   {path: visible, profile: criu.LSMProfileNone},
		"AppArmor already visible": {path: visible, profile: "apparmor:cri-containerd.apparmor.d"},
	} {
		t.Run(name, func(t *testing.T) {
			unmount, err := mountSecurityFSForCRIU(tc.path, tc.profile, testr.New(t))
			if err != nil {
				t.Fatalf("mountSecurityFSForCRIU: %v", err)
			}
			if err := unmount(); err != nil {
				t.Fatalf("unmount: %v", err)
			}
		})
	}
}

// within bounds the securityfs unmount: a call that blocks gives an error in
// time, and a call that returns passes its result through.
func TestWithin(t *testing.T) {
	unmountErr := errors.New("unmount failed")
	if err := within(time.Second, func() error { return unmountErr }); !errors.Is(err, unmountErr) {
		t.Fatalf("within(returns) = %v, want %v", err, unmountErr)
	}

	block := make(chan struct{})
	defer close(block)
	err := within(10*time.Millisecond, func() error { <-block; return nil })
	if err == nil || !strings.Contains(err.Error(), "no answer in 10ms") {
		t.Fatalf("within(blocks) = %v, want a timeout", err)
	}
}

func TestRestoreBoundFetchesMetadataAndStagesPublishedArtifact(t *testing.T) {
	publishedArtifact := &pagebroker.PublishedArtifact{
		StoreId:        "store-v1-" + strings.Repeat("a", 64),
		ArtifactHandle: "artifacts/content/containers/main",
	}
	manifestDir := t.TempDir()
	manifest := &types.CheckpointManifest{Artifact: types.ArtifactManifest{ContentUID: "content", ContainerName: "main"}}
	if err := types.WriteManifest(manifestDir, manifest); err != nil {
		t.Fatal(err)
	}

	listener, err := net.Listen("unix", filepath.Join(t.TempDir(), "broker.sock"))
	if err != nil {
		t.Fatal(err)
	}
	defer listener.Close()
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	var events []string
	bundleDone := make(chan struct{})
	mounts := &restoreSourceMounter{events: &events, bundleDone: bundleDone}

	server := make(chan error, 1)
	go func() {
		var metadataTx, mainTx string
		// 0: GetArtifactMetadata. 1: its Abort (fires before the main
		// transaction starts). 2: StagedRestore. 3: Abort of the main transaction.
		for i := 0; i < 4; i++ {
			connection, err := listener.Accept()
			if err != nil {
				server <- err
				return
			}
			err = func() error {
				defer connection.Close()
				if err := connection.SetDeadline(time.Now().Add(5 * time.Second)); err != nil {
					return err
				}
				var size uint32
				if err := binary.Read(connection, binary.BigEndian, &size); err != nil {
					return err
				}
				data := make([]byte, size)
				if _, err := io.ReadFull(connection, data); err != nil {
					return err
				}
				request := new(pagebroker.Request)
				if err := proto.Unmarshal(data, request); err != nil {
					return err
				}
				response := &pagebroker.Response{RequestId: request.RequestId, TransactionId: request.TransactionId}
				switch i {
				case 0:
					metadataTx = request.GetTransactionId()
					metadataReq := request.GetGetArtifactMetadata()
					if metadataReq == nil || !proto.Equal(metadataReq.GetArtifact(), publishedArtifact) {
						return fmt.Errorf("expected GetArtifactMetadata for the published artifact, got %v", request.GetCommand())
					}
					response.Result = &pagebroker.Response_GetArtifactMetadataComplete{
						GetArtifactMetadataComplete: &pagebroker.GetArtifactMetadataComplete{
							ManifestDirectory: manifestDir, Artifact: metadataReq.GetArtifact(),
						},
					}
				case 1:
					if request.GetAbort() == nil || request.GetTransactionId() != metadataTx {
						return fmt.Errorf("expected abort of the metadata transaction %q, got %v", metadataTx, request)
					}
					response.Result = &pagebroker.Response_AbortComplete{AbortComplete: &pagebroker.AbortComplete{}}
				case 2:
					mainTx = request.GetTransactionId()
					if mainTx == metadataTx {
						return errors.New("main transaction reused the metadata transaction ID")
					}
					staged := request.GetStagedRestore()
					if staged == nil || !proto.Equal(staged.GetArtifact(), publishedArtifact) {
						return fmt.Errorf("expected StagedRestore with the published artifact, got %v", request.GetCommand())
					}
					if staged.GetSource() != nil {
						return fmt.Errorf("bound restore must not set a legacy source: %v", staged.GetSource())
					}
					response.Result = &pagebroker.Response_StagedRestoreDirectory{
						StagedRestoreDirectory: &pagebroker.StagedRestoreDirectory{ImageDirectory: proto.String("/pagebroker/staging/restore/test")},
					}
				case 3:
					if request.GetAbort() == nil || request.GetTransactionId() != mainTx {
						return fmt.Errorf("expected abort of the main transaction %q, got %v", mainTx, request)
					}
					response.Result = &pagebroker.Response_AbortComplete{AbortComplete: &pagebroker.AbortComplete{}}
				}
				data, err = proto.Marshal(response)
				if err != nil {
					return err
				}
				if err := binary.Write(connection, binary.BigEndian, uint32(len(data))); err != nil {
					return err
				}
				_, err = connection.Write(data)
				return err
			}()
			if err != nil {
				server <- err
				return
			}
		}
		server <- nil
	}()

	origExec := execNSRestoreFunc
	t.Cleanup(func() { execNSRestoreFunc = origExec })
	var gotHostCheckpointPath string
	execNSRestoreFunc = func(_ context.Context, _ logr.Logger, _ RestoreRequest, _ *types.RestoreContainerSnapshot, _ nsmount.MountPoint, ckptPath string, _ *pagebroker.CustomStorageExecution) (*RestoreInNamespaceResult, error) {
		gotHostCheckpointPath = ckptPath
		return nil, errors.New("injected nsrestore failure")
	}

	_, err = Restore(ctx, &restoreFakeRuntime{}, testr.New(t), RestoreRequest{
		ContentUID: "content", ArtifactContainerName: "main", ContainerID: "placeholder",
		SkipCompatCheck: true, PageBrokerControlSocketPath: listener.Addr().String(),
		PublishedArtifact: publishedArtifact,
	}, mounts)
	if err == nil {
		t.Fatal("restore unexpectedly succeeded")
	}
	select {
	case err := <-server:
		if err != nil {
			t.Fatal(err)
		}
	case <-time.After(6 * time.Second):
		t.Fatal("restore did not complete its PageBroker exchange")
	}
	if gotHostCheckpointPath != "/pagebroker/staging/restore/test" {
		t.Fatalf("host checkpoint path = %q, want /pagebroker/staging/restore/test", gotHostCheckpointPath)
	}
	if mounts.staged != "" || mounts.artifact != "" {
		t.Fatalf("bound restore must not mount staging or artifact into placeholder: %+v", mounts)
	}
}

func TestRestoreInNamespaceUsesManifestLSMLabelsFastPath(t *testing.T) {
	const confinedTargetProfile = "apparmor:cri-containerd.apparmor.d"
	newManifest := func(labels []string) *types.CheckpointManifest {
		m := types.NewCheckpointManifest(
			"content-uid-123",
			"main",
			types.CRIUDumpManifest{},
			types.NewSourcePodManifest("source-id", 456, "node-1", "source-pod", "default", "10.0.0.11", nil),
			types.OverlayManifest{},
			types.HostManifest{},
		)
		m.LSMLabels = labels
		return m
	}

	t.Run("manifest LSMLabels rejects unlabeled task on confined target without reading core-*.img", func(t *testing.T) {
		checkpointDir := t.TempDir()
		if err := types.WriteManifest(checkpointDir, newManifest([]string{""})); err != nil {
			t.Fatal(err)
		}
		// Write corrupt core-1.img to prove the O(1) manifest fast path never opens it.
		if err := os.WriteFile(filepath.Join(checkpointDir, "core-1.img"), []byte("not-a-valid-criu-core-image"), 0o600); err != nil {
			t.Fatal(err)
		}

		_, err := RestoreInNamespace(context.Background(), RestoreOptions{
			CheckpointPath: checkpointDir,
			LSMProfile:     confinedTargetProfile,
		}, testr.New(t))
		if err == nil || !strings.Contains(err.Error(), "checkpoint recorded no security label for one or more processes") {
			t.Fatalf("RestoreInNamespace() = %v, want manifest LSM refusal without reading core-1.img", err)
		}
	})

	t.Run("manifest LSMLabels confined fast path skips core-*.img and reaches BuildRestoreOpts", func(t *testing.T) {
		checkpointDir := t.TempDir()
		if err := types.WriteManifest(checkpointDir, newManifest([]string{"cri-containerd.apparmor.d"})); err != nil {
			t.Fatal(err)
		}
		// Corrupt core-1.img is ignored because LSMLabels != nil.
		if err := os.WriteFile(filepath.Join(checkpointDir, "core-1.img"), []byte("not-a-valid-criu-core-image"), 0o600); err != nil {
			t.Fatal(err)
		}

		_, err := RestoreInNamespace(context.Background(), RestoreOptions{
			CheckpointPath: checkpointDir,
			LSMProfile:     confinedTargetProfile,
		}, testr.New(t))
		// BuildRestoreOpts runs immediately after LSM check and stops at missing criuDump.extMnt.
		if err == nil || !strings.Contains(err.Error(), "checkpoint manifest is missing criuDump.extMnt") {
			t.Fatalf("RestoreInNamespace() = %v, want fast path to pass LSM check and reach BuildRestoreOpts", err)
		}
	})

	t.Run("legacy manifest with nil LSMLabels falls back to CheckRecordedLSMLabels", func(t *testing.T) {
		checkpointDir := t.TempDir()
		if err := types.WriteManifest(checkpointDir, newManifest(nil)); err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(filepath.Join(checkpointDir, "core-1.img"), []byte("not-a-valid-criu-core-image"), 0o600); err != nil {
			t.Fatal(err)
		}

		_, err := RestoreInNamespace(context.Background(), RestoreOptions{
			CheckpointPath: checkpointDir,
			LSMProfile:     confinedTargetProfile,
		}, testr.New(t))
		if err == nil || !strings.Contains(err.Error(), "decode core-1.img") {
			t.Fatalf("RestoreInNamespace() = %v, want fallback CheckRecordedLSMLabels to decode core-1.img", err)
		}
	})
}

type nsFDTestMount struct {
	fd *os.File
}

func (m nsFDTestMount) NsFd() *os.File                { return m.fd }
func (m nsFDTestMount) Release() error                { return nil }
func (m nsFDTestMount) Unmount(context.Context) error { return nil }

func TestExecNSRestoreGracefulCancellationAndStuckEscalation(t *testing.T) {
	origDelay := nsRestoreTerminationWaitDelay
	origBinary := nsRestoreBinaryPath
	origNsenter := criuAgentNsenterBinaryPath
	origHostProc := nsRestoreHostProcPath
	t.Cleanup(func() {
		nsRestoreTerminationWaitDelay = origDelay
		nsRestoreBinaryPath = origBinary
		criuAgentNsenterBinaryPath = origNsenter
		nsRestoreHostProcPath = origHostProc
	})

	nsRestoreTerminationWaitDelay = 120 * time.Millisecond
	nsRestoreHostProcPath = t.TempDir()
	fakeNsDir := filepath.Join(nsRestoreHostProcPath, strconv.Itoa(os.Getpid()), "ns")
	if err := os.MkdirAll(fakeNsDir, 0o755); err != nil {
		t.Fatal(err)
	}
	for _, nsName := range []string{"pid", "uts", "ipc", "net", "mnt"} {
		if err := os.WriteFile(filepath.Join(fakeNsDir, nsName), []byte(nsName), 0o644); err != nil {
			t.Fatal(err)
		}
	}
	dummyBin := filepath.Join(t.TempDir(), "nsrestore-dummy")
	if err := os.WriteFile(dummyBin, []byte("#!/bin/sh\n"), 0o755); err != nil {
		t.Fatal(err)
	}
	nsRestoreBinaryPath = dummyBin

	openDirFD := func(t *testing.T) *os.File {
		t.Helper()
		f, err := os.Open(t.TempDir())
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { _ = f.Close() })
		return f
	}

	t.Run("graceful exit on SIGTERM is not marked as stuck restore", func(t *testing.T) {
		binDir := t.TempDir()
		readyFile := filepath.Join(t.TempDir(), "ready")
		script := "#!/bin/sh\n" +
			"trap 'exit 143' TERM\n" +
			"echo ready > " + readyFile + "\n" +
			"while :; do sleep 0.02; done\n"
		mockHelper := filepath.Join(binDir, "criu-agent-nsenter")
		if err := os.WriteFile(mockHelper, []byte(script), 0o755); err != nil {
			t.Fatal(err)
		}
		criuAgentNsenterBinaryPath = mockHelper

		ctx, cancel := context.WithCancel(context.Background())
		defer cancel()
		go func() {
			deadline := time.Now().Add(3 * time.Second)
			for time.Now().Before(deadline) {
				if _, err := os.Stat(readyFile); err == nil {
					cancel()
					return
				}
				time.Sleep(10 * time.Millisecond)
			}
		}()

		_, err := execNSRestore(
			ctx,
			testr.New(t),
			RestoreRequest{},
			&types.RestoreContainerSnapshot{PlaceholderPID: os.Getpid(), TargetRoot: t.TempDir()},
			nsFDTestMount{fd: openDirFD(t)},
			t.TempDir(),
			nil,
		)
		if err == nil {
			t.Fatal("expected cancelled execNSRestore to fail")
		}
		if IsStuckRestoreError(err) {
			t.Fatalf("IsStuckRestoreError(%v) = true, want false when helper exits cleanly on SIGTERM", err)
		}
	})

	t.Run("helper ignoring SIGTERM escalates to SIGKILL and is marked as stuck restore", func(t *testing.T) {
		binDir := t.TempDir()
		readyFile := filepath.Join(t.TempDir(), "ready")
		script := "#!/bin/sh\n" +
			"trap '' TERM\n" +
			"(trap '' TERM; sleep 30) &\n" +
			"echo ready > " + readyFile + "\n" +
			"wait\n"
		mockHelper := filepath.Join(binDir, "criu-agent-nsenter")
		if err := os.WriteFile(mockHelper, []byte(script), 0o755); err != nil {
			t.Fatal(err)
		}
		criuAgentNsenterBinaryPath = mockHelper

		ctx, cancel := context.WithTimeout(context.Background(), 200*time.Millisecond)
		defer cancel()

		start := time.Now()
		_, err := execNSRestore(
			ctx,
			testr.New(t),
			RestoreRequest{},
			&types.RestoreContainerSnapshot{PlaceholderPID: os.Getpid(), TargetRoot: t.TempDir()},
			nsFDTestMount{fd: openDirFD(t)},
			t.TempDir(),
			nil,
		)
		elapsed := time.Since(start)
		if err == nil {
			t.Fatal("expected stuck execNSRestore to fail after timeout + SIGKILL escalation")
		}
		if !IsStuckRestoreError(err) {
			t.Fatalf("IsStuckRestoreError(%v) = false, want true when helper ignores SIGTERM", err)
		}
		if !strings.Contains(err.Error(), "the restore timeout expired") {
			t.Fatalf("error = %q, want restore timeout annotation", err)
		}
		if elapsed > 3*time.Second {
			t.Fatalf("execNSRestore took %s, expected prompt SIGKILL escalation", elapsed)
		}
	})

	newTestGPUExecution := func(t *testing.T) *pagebroker.CustomStorageExecution {
		t.Helper()
		sockFD, err := unix.Socket(unix.AF_UNIX, unix.SOCK_STREAM|unix.SOCK_CLOEXEC, 0)
		if err != nil {
			t.Fatal(err)
		}
		execSock := os.NewFile(uintptr(sockFD), "exec-sock")
		t.Cleanup(func() { _ = execSock.Close() })
		brokerFD, err := unix.PidfdOpen(os.Getpid(), 0)
		if err != nil {
			t.Fatal(err)
		}
		brokerFile := os.NewFile(uintptr(brokerFD), "broker-pidfd")
		t.Cleanup(func() { _ = brokerFile.Close() })
		return &pagebroker.CustomStorageExecution{
			SocketDirectory: openDirFD(t),
			Socket:          execSock,
			BrokerProcess:   brokerFile,
			SocketName:      "broker.sock",
			GPUContext:      &pagebroker.GpuContext{CapturedPids: []uint32{1}},
			TransactionID:   "tx-gpu-cancel",
		}
	}

	t.Run("GPU restore cooperative cancel-fd exit does not escalate", func(t *testing.T) {
		prevWaitDelay := nsRestoreTerminationWaitDelay
		nsRestoreTerminationWaitDelay = 5 * time.Second
		defer func() { nsRestoreTerminationWaitDelay = prevWaitDelay }()

		binDir := t.TempDir()
		readyFile := filepath.Join(t.TempDir(), "ready-gpu-coop")
		sawCancelFile := filepath.Join(t.TempDir(), "saw-cancel-eof")
		// Use /proc/self/fd/$cancel_fd instead of <&"$cancel_fd" because POSIX
		// /bin/sh implementations such as Debian dash reject multi-digit FD
		// numbers (>= 10) in shell redirection syntax.
		script := "#!/bin/sh\n" +
			"cancel_fd=\"\"\n" +
			"while [ $# -gt 0 ]; do\n" +
			"  if [ \"$1\" = \"--cancel-fd\" ]; then cancel_fd=\"$2\"; break; fi\n" +
			"  shift\n" +
			"done\n" +
			"echo ready > " + readyFile + "\n" +
			"dd if=\"/proc/self/fd/$cancel_fd\" bs=1 count=1 >/dev/null 2>&1 && echo eof > " + sawCancelFile + "\n" +
			"exit 1\n"
		mockHelper := filepath.Join(binDir, "criu-agent-nsenter")
		if err := os.WriteFile(mockHelper, []byte(script), 0o755); err != nil {
			t.Fatal(err)
		}
		criuAgentNsenterBinaryPath = mockHelper

		ctx, cancel := context.WithCancel(context.Background())
		defer cancel()
		go func() {
			deadline := time.Now().Add(3 * time.Second)
			for time.Now().Before(deadline) {
				if _, err := os.Stat(readyFile); err == nil {
					cancel()
					return
				}
				time.Sleep(10 * time.Millisecond)
			}
		}()

		_, err := execNSRestore(
			ctx,
			testr.New(t),
			RestoreRequest{},
			&types.RestoreContainerSnapshot{PlaceholderPID: os.Getpid(), TargetRoot: t.TempDir()},
			nsFDTestMount{fd: openDirFD(t)},
			t.TempDir(),
			newTestGPUExecution(t),
		)
		if err == nil {
			t.Fatal("expected cancelled GPU execNSRestore to fail")
		}
		if IsStuckRestoreError(err) {
			t.Fatalf("IsStuckRestoreError(%v) = true, want false on cooperative cancel-fd exit", err)
		}
		if _, statErr := os.Stat(sawCancelFile); statErr != nil {
			t.Fatalf("expected GPU helper to observe cancel-fd EOF before exiting: %v", statErr)
		}
	})

	t.Run("GPU restore ignoring cancel-fd and leaking child pipe escalates to SIGKILL and WaitDelay", func(t *testing.T) {
		binDir := t.TempDir()
		readyFile := filepath.Join(t.TempDir(), "ready-gpu-stuck")
		script := "#!/bin/sh\n" +
			"trap '' TERM\n" +
			"(trap '' TERM; sleep 30) &\n" +
			"echo ready > " + readyFile + "\n" +
			"wait\n"
		mockHelper := filepath.Join(binDir, "criu-agent-nsenter")
		if err := os.WriteFile(mockHelper, []byte(script), 0o755); err != nil {
			t.Fatal(err)
		}
		criuAgentNsenterBinaryPath = mockHelper

		ctx, cancel := context.WithTimeout(context.Background(), 200*time.Millisecond)
		defer cancel()

		start := time.Now()
		_, err := execNSRestore(
			ctx,
			testr.New(t),
			RestoreRequest{},
			&types.RestoreContainerSnapshot{PlaceholderPID: os.Getpid(), TargetRoot: t.TempDir()},
			nsFDTestMount{fd: openDirFD(t)},
			t.TempDir(),
			newTestGPUExecution(t),
		)
		elapsed := time.Since(start)
		if err == nil {
			t.Fatal("expected stuck GPU execNSRestore to fail after timeout + SIGKILL escalation")
		}
		if !IsStuckRestoreError(err) {
			t.Fatalf("IsStuckRestoreError(%v) = false, want true when GPU helper ignores cancel-fd and SIGTERM", err)
		}
		if elapsed > 3*time.Second {
			t.Fatalf("GPU execNSRestore took %s, expected prompt SIGKILL and WaitDelay unblocking", elapsed)
		}
	})
}

func TestPreflightManifestCompatibilityReusesInspectionInRestore(t *testing.T) {
	origDiscover := discoverRestoreGPUsFunc
	origResolvePaths := resolveRestoreDevicePathsFunc
	origRefuseMIG := refuseMIGRestoreFunc
	origExec := execNSRestoreFunc
	origValidate := validateRestoredProcessFunc
	origCgroups := restorePodSliceCgroupsFunc
	origAlign := alignRestoredProcFunc
	origClock := preflightClockNow
	t.Cleanup(func() {
		discoverRestoreGPUsFunc = origDiscover
		resolveRestoreDevicePathsFunc = origResolvePaths
		refuseMIGRestoreFunc = origRefuseMIG
		execNSRestoreFunc = origExec
		validateRestoredProcessFunc = origValidate
		restorePodSliceCgroupsFunc = origCgroups
		alignRestoredProcFunc = origAlign
		preflightClockNow = origClock
	})

	const (
		srcUUID = "GPU-aaaaaaaa-1111-2222-3333-444444444444"
		dstUUID = "GPU-bbbbbbbb-5555-6666-7777-888888888888"
		imageID = "sha256:1111111111111111111111111111111111111111111111111111111111111111"
	)

	base := t.TempDir()
	artifactDir, err := nsmount.ResolveArtifactPath(base, "content-preflight", "main")
	if err != nil {
		t.Fatal(err)
	}
	if err := os.MkdirAll(artifactDir, 0o700); err != nil {
		t.Fatal(err)
	}
	manifest := types.NewCheckpointManifest(
		"content-preflight",
		"main",
		types.CRIUDumpManifest{},
		types.NewSourcePodManifest("src-cid", 456, "node-1", "src-pod", "default", "10.0.0.10", nil).
			WithPodEnvironment(compat.Environment{
				ImageID:       imageID,
				DriverVersion: "580.65.06",
				GPUDevices:    []compat.GPUDevice{{UUID: srcUUID, ProductName: "NVIDIA H100 80GB HBM3"}},
			}),
		types.OverlayManifest{},
		types.HostManifest{},
	)
	manifest.CUDA = types.CUDAManifest{
		PIDs:           []int{1},
		SourceGPUUUIDs: []string{srcUUID},
		DevicePaths:    map[string]string{srcUUID: "/dev/nvidia0"},
	}
	if err := types.WriteManifest(artifactDir, manifest); err != nil {
		t.Fatal(err)
	}

	discoverCalls := 0
	resolvePathCalls := 0
	refuseMIGRestoreFunc = func(context.Context, logr.Logger, int, bool) error { return nil }
	discoverRestoreGPUsFunc = func(context.Context, kubernetes.Interface, string, string, string, string, int, []string, logr.Logger) (compat.GPUInfo, error) {
		discoverCalls++
		time.Sleep(1 * time.Millisecond)
		return compat.GPUInfo{
			DriverVersion: "580.65.06",
			Devices:       []compat.GPUDevice{{UUID: dstUUID, ProductName: "NVIDIA H100 80GB HBM3"}},
		}, nil
	}
	resolveRestoreDevicePathsFunc = func(string, int, []string) (map[string]string, error) {
		resolvePathCalls++
		return map[string]string{dstUUID: "/dev/nvidia1"}, nil
	}
	var gotSnap *types.RestoreContainerSnapshot
	execNSRestoreFunc = func(_ context.Context, _ logr.Logger, _ RestoreRequest, snap *types.RestoreContainerSnapshot, _ nsmount.MountPoint, _ string, _ *pagebroker.CustomStorageExecution) (*RestoreInNamespaceResult, error) {
		gotSnap = cloneRestoreContainerSnapshot(snap)
		return &RestoreInNamespaceResult{RestoredPID: 777}, nil
	}
	validateRestoredProcessFunc = func(context.Context, string, int, logr.Logger) error { return nil }
	restorePodSliceCgroupsFunc = func(int, string, []string, []types.ProcessCgroupManifest, logr.Logger) error { return nil }
	alignRestoredProcFunc = func(context.Context, int, string, int, logr.Logger) error { return nil }

	now := time.Date(2026, 10, 30, 12, 0, 0, 0, time.UTC)
	preflightClockNow = func() time.Time { return now }

	rt := &restoreFakeRuntime{imageID: imageID}
	req := RestoreRequest{
		BasePath:                 base,
		ContentUID:               "content-preflight",
		ArtifactContainerName:    "main",
		DestinationContainerName: "main",
		ContainerID:              "containerd://placeholder-preflight-1",
		PodName:                  "restore-pod",
		PodNamespace:             "default",
	}

	if err := PreflightManifestCompatibility(context.Background(), rt, testr.New(t), req, manifest); err != nil {
		t.Fatalf("PreflightManifestCompatibility() unexpected error: %v", err)
	}
	if discoverCalls != 1 || resolvePathCalls != 1 || rt.resolveCount != 1 {
		t.Fatalf("after preflight: discoverCalls=%d resolvePathCalls=%d resolveCount=%d, want 1/1/1",
			discoverCalls, resolvePathCalls, rt.resolveCount)
	}

	// Advance clock within 10-minute TTL; Restore must consume the cached inspection without re-discovering GPUs.
	now = now.Add(4 * time.Minute)
	var mountEvents []string
	mounts := &restoreSourceMounter{events: &mountEvents}
	res, err := Restore(context.Background(), rt, testr.New(t), req, mounts)
	if err != nil {
		t.Fatalf("Restore() unexpected error: %v", err)
	}
	if res.RestoredPID != 777 || res.PlaceholderHostPID != 123 {
		t.Fatalf("Restore() = %+v, want RestoredPID=777 PlaceholderHostPID=123", res)
	}
	if res.Phases.GPUDeviceMapDuration <= 0 {
		t.Fatalf("Restore() cached GPUDeviceMapDuration = %v, want > 0", res.Phases.GPUDeviceMapDuration)
	}
	if discoverCalls != 1 || resolvePathCalls != 1 || rt.resolveCount != 1 {
		t.Fatalf("Restore did not reuse preflight cache: discoverCalls=%d resolvePathCalls=%d resolveCount=%d, want 1/1/1",
			discoverCalls, resolvePathCalls, rt.resolveCount)
	}
	if gotSnap == nil || !reflect.DeepEqual(gotSnap.TargetGPUUUIDs, []string{dstUUID}) || gotSnap.CUDADeviceMap != srcUUID+"="+dstUUID {
		t.Fatalf("execNSRestore received unexpected cached snapshot: %#v", gotSnap)
	}

	// Second Restore without another preflight must miss (entry consumed) and run live inspectRestore.
	if _, err := Restore(context.Background(), rt, testr.New(t), req, mounts); err != nil {
		t.Fatalf("second Restore() unexpected error: %v", err)
	}
	if discoverCalls != 2 || resolvePathCalls != 2 || rt.resolveCount != 2 {
		t.Fatalf("after consumed entry miss: discoverCalls=%d resolvePathCalls=%d resolveCount=%d, want 2/2/2",
			discoverCalls, resolvePathCalls, rt.resolveCount)
	}

	// Expired preflight entry (> 10m TTL) must also fall back to live inspectRestore.
	if err := PreflightManifestCompatibility(context.Background(), rt, testr.New(t), req, manifest); err != nil {
		t.Fatalf("second PreflightManifestCompatibility() unexpected error: %v", err)
	}
	if discoverCalls != 3 {
		t.Fatalf("discoverCalls after second preflight = %d, want 3", discoverCalls)
	}
	now = now.Add(11 * time.Minute)
	if _, err := Restore(context.Background(), rt, testr.New(t), req, mounts); err != nil {
		t.Fatalf("Restore() after TTL expiry unexpected error: %v", err)
	}
	if discoverCalls != 4 || resolvePathCalls != 4 || rt.resolveCount != 4 {
		t.Fatalf("after TTL expiry: discoverCalls=%d resolvePathCalls=%d resolveCount=%d, want 4/4/4",
			discoverCalls, resolvePathCalls, rt.resolveCount)
	}

	// Also verify GPUMountAliases preservation through the preflight cache when ExtMnt is populated.
	manifest.CRIUDump = types.CRIUDumpManifest{
		ExtMnt: map[string]string{"/dev/nvidia0": "/dev/nvidia0"},
	}
	if err := types.WriteManifest(artifactDir, manifest); err != nil {
		t.Fatal(err)
	}
	reqSkip := req
	reqSkip.SkipCompatCheck = true
	if err := PreflightManifestCompatibility(context.Background(), rt, testr.New(t), reqSkip, manifest); err != nil {
		t.Fatalf("PreflightManifestCompatibility(SkipCompatCheck=true) unexpected error: %v", err)
	}
	if _, err := Restore(context.Background(), rt, testr.New(t), reqSkip, mounts); err != nil {
		t.Fatalf("Restore(SkipCompatCheck=true) unexpected error: %v", err)
	}
	if discoverCalls != 5 || resolvePathCalls != 5 || rt.resolveCount != 5 {
		t.Fatalf("after SkipCompatCheck preflight+restore: discoverCalls=%d resolvePathCalls=%d resolveCount=%d, want 5/5/5",
			discoverCalls, resolvePathCalls, rt.resolveCount)
	}
	if gotSnap == nil || gotSnap.GPUMountAliases["/dev/nvidia0"] != "/dev/nvidia1" {
		t.Fatalf("execNSRestore received unexpected GPUMountAliases: %#v", gotSnap)
	}
}

func TestTrustedRestoreHelperMountVerificationAndNSRestoreEnvScrub(t *testing.T) {
	origLibCUDA := hostLibCUDAPath
	t.Cleanup(func() { hostLibCUDAPath = origLibCUDA })

	bundleDir := t.TempDir()
	loaderDir := filepath.Join(bundleDir, "libc")
	libDir := filepath.Join(bundleDir, nsmount.BundleLibDir)
	pluginDir := filepath.Join(bundleDir, "criu-plugins")
	for _, dir := range []string{loaderDir, libDir, pluginDir} {
		if err := os.MkdirAll(dir, 0o755); err != nil {
			t.Fatal(err)
		}
	}
	loaderPath := filepath.Join(loaderDir, nsmount.BundleLoader)
	if err := os.WriteFile(loaderPath, []byte("ld-linux"), 0o755); err != nil {
		t.Fatal(err)
	}
	pluginPath := filepath.Join(pluginDir, "snapshot_inet_remap.so")
	if err := os.WriteFile(pluginPath, []byte("criu-plugin"), 0o644); err != nil {
		t.Fatal(err)
	}
	fakeDriver := filepath.Join(t.TempDir(), "libcuda.so.1")
	if err := os.WriteFile(fakeDriver, []byte("host-driver"), 0o644); err != nil {
		t.Fatal(err)
	}
	hostLibCUDAPath = fakeDriver
	driverPair, err := statRegularDevIno(fakeDriver)
	if err != nil {
		t.Fatal(err)
	}

	// Non-CUDA restore verifies bundle + criu-plugins without touching libcuda.so.1.
	cpuRecorded, err := captureTrustedRestoreHelperMounts(bundleDir, false, "")
	if err != nil {
		t.Fatalf("captureTrustedRestoreHelperMounts(includeCUDA=false) unexpected error: %v", err)
	}
	if _, hasCUDA := cpuRecorded[fakeDriver]; hasCUDA {
		t.Fatal("non-CUDA restore should not record libcuda.so.1")
	}
	if _, hasPlugin := cpuRecorded[pluginPath]; !hasPlugin {
		t.Fatal("expected snapshot_inet_remap.so in trusted helper mounts")
	}

	// CUDA restore requires matching --expected-libcuda-dev-ino.
	if _, err := captureTrustedRestoreHelperMounts(bundleDir, true, ""); err == nil {
		t.Fatal("expected CUDA restore without --expected-libcuda-dev-ino to fail closed")
	}
	if _, err := captureTrustedRestoreHelperMounts(bundleDir, true, "999999:999999"); err == nil {
		t.Fatal("expected CUDA restore with mismatched --expected-libcuda-dev-ino to fail closed")
	}

	recorded, err := captureTrustedRestoreHelperMounts(bundleDir, true, formatDevIno(driverPair))
	if err != nil {
		t.Fatalf("captureTrustedRestoreHelperMounts() unexpected error: %v", err)
	}
	if err := verifyTrustedRestoreHelperMounts(recorded); err != nil {
		t.Fatalf("verifyTrustedRestoreHelperMounts() unexpected error on unchanged mounts: %v", err)
	}

	// Replacing libcuda.so.1 with a new inode must fail closed.
	tampered := fakeDriver + ".new"
	if err := os.WriteFile(tampered, []byte("rootfs-spoof"), 0o644); err != nil {
		t.Fatal(err)
	}
	if err := os.Rename(tampered, fakeDriver); err != nil {
		t.Fatal(err)
	}
	if err := verifyTrustedRestoreHelperMounts(recorded); err == nil {
		t.Fatal("expected verifyTrustedRestoreHelperMounts to fail closed on changed (dev, ino)")
	}

	// Verify scrubbedNSRestoreEnv strips secret env vars, LD_PRELOAD, GLIBC_TUNABLES, and LD_LIBRARY_PATH.
	t.Setenv("GOOGLE_APPLICATION_CREDENTIALS", "/var/secrets/gcp.json")
	t.Setenv("LD_PRELOAD", "/spoof/lib.so")
	t.Setenv("GLIBC_TUNABLES", "glibc.rtld.dynamic_sort=2")
	t.Setenv("LD_LIBRARY_PATH", "/usr/local/nvidia/lib64")
	t.Setenv("SNAPSHOT_LOG_LEVEL", "debug")
	env := scrubbedNSRestoreEnv()
	foundPath := false
	foundLogLevel := false
	for _, kv := range env {
		if strings.HasPrefix(kv, "GOOGLE_APPLICATION_CREDENTIALS=") ||
			strings.HasPrefix(kv, "LD_PRELOAD=") ||
			strings.HasPrefix(kv, "GLIBC_TUNABLES=") ||
			strings.HasPrefix(kv, "LD_LIBRARY_PATH=") {
			t.Fatalf("scrubbedNSRestoreEnv leaked forbidden variable: %s", kv)
		}
		if kv == "PATH=/usr/local/bin:/snapshot-binaries:/usr/sbin:/usr/bin:/sbin:/bin" {
			foundPath = true
		}
		if kv == "SNAPSHOT_LOG_LEVEL=debug" {
			foundLogLevel = true
		}
	}
	if !foundPath || !foundLogLevel {
		t.Fatalf("scrubbedNSRestoreEnv missing expected entries: %v", env)
	}
}

func TestAttachCUDAPhaseHookFilesHandshakeAndCrashRelease(t *testing.T) {
	t.Run("pauses on S acks with K and releases immediately on E before child exits", func(t *testing.T) {
		var mu sync.Mutex
		var events []string
		rec := func(ev string) {
			mu.Lock()
			events = append(events, ev)
			mu.Unlock()
		}

		releasedCh := make(chan struct{})
		allowChildExitR, allowChildExitW, err := os.Pipe()
		if err != nil {
			t.Fatal(err)
		}
		defer allowChildExitR.Close()
		defer allowChildExitW.Close()

		cmd := exec.Command("/bin/sh", "-c", `
notify_fd="$2"
ack_fd="$4"
printf 'S' >&"$notify_fd"
dd bs=1 count=1 <&"$ack_fd" >/dev/null 2>&1
printf 'E' >&"$notify_fd"
dd bs=1 count=1 <&3 >/dev/null 2>&1
`, "sh")
		cmd.ExtraFiles = []*os.File{allowChildExitR} // fd 3; notify/ack become fd 4 and fd 5

		closeChild, finish, err := attachCUDAPhaseHookFiles(context.Background(), cmd, func(context.Context) func() {
			rec("pause")
			return func() {
				rec("release")
				close(releasedCh)
			}
		})
		if err != nil {
			t.Fatal(err)
		}
		defer finish()

		if err := cmd.Start(); err != nil {
			t.Fatal(err)
		}
		closeChild()

		select {
		case <-releasedCh:
		case <-time.After(3 * time.Second):
			t.Fatal("timed out waiting for CUDA phase release before child exit")
		}
		rec("before_child_exit")
		_, _ = allowChildExitW.Write([]byte{'X'})
		_ = allowChildExitW.Close()
		if err := cmd.Wait(); err != nil {
			t.Fatalf("child exited with error: %v", err)
		}
		finish()

		mu.Lock()
		got := slices.Clone(events)
		mu.Unlock()
		want := []string{"pause", "release", "before_child_exit"}
		if !reflect.DeepEqual(got, want) {
			t.Fatalf("phase hook events = %v, want %v", got, want)
		}
	})

	t.Run("releases automatically when child crashes mid-CUDA phase without E", func(t *testing.T) {
		var paused, released int
		cmd := exec.Command("/bin/sh", "-c", `
notify_fd="$2"
ack_fd="$4"
printf 'S' >&"$notify_fd"
dd bs=1 count=1 <&"$ack_fd" >/dev/null 2>&1
exit 1
`, "sh")
		closeChild, finish, err := attachCUDAPhaseHookFiles(context.Background(), cmd, func(context.Context) func() {
			paused++
			return func() { released++ }
		})
		if err != nil {
			t.Fatal(err)
		}
		if err := cmd.Start(); err != nil {
			t.Fatal(err)
		}
		closeChild()
		_ = cmd.Wait()
		finish()
		if paused != 1 || released != 1 {
			t.Fatalf("after child crash: paused=%d released=%d, want 1/1", paused, released)
		}
	})

	t.Run("does not pause when child fails before CUDA phase", func(t *testing.T) {
		paused := 0
		cmd := exec.Command("/bin/sh", "-c", "exit 1")
		closeChild, finish, err := attachCUDAPhaseHookFiles(context.Background(), cmd, func(context.Context) func() {
			paused++
			return func() {}
		})
		if err != nil {
			t.Fatal(err)
		}
		if err := cmd.Start(); err != nil {
			t.Fatal(err)
		}
		closeChild()
		_ = cmd.Wait()
		finish()
		if paused != 0 {
			t.Fatalf("expected 0 pauses on CRIU-phase failure, got %d", paused)
		}
	})
}

func TestExecNSRestorePreservesHostCUDAErrorAcrossCgroupKill(t *testing.T) {
	setupFakeExecNSRestoreEnv := func(t *testing.T) (expectedDevIno string, targetRoot string, manifest *types.CheckpointManifest, openDirFD func() *os.File) {
		t.Helper()
		origDelay := nsRestoreTerminationWaitDelay
		origBinary := nsRestoreBinaryPath
		origNsenter := criuAgentNsenterBinaryPath
		origHostProc := nsRestoreHostProcPath
		origHostCgroup := nsRestoreHostCgroupPath
		origLibPath := agentDriverLibCUDAPath
		origResolve := resolveHostPIDsForCUDAFunc
		origQuiesce := quiesceHostCUDAProcessTreeFunc
		origRestore := restoreAndUnlockHostCUDAFunc
		origKillCg := killHostContainerCgroupFunc
		origKillPID := killRestoreHostPIDFunc
		t.Cleanup(func() {
			nsRestoreTerminationWaitDelay = origDelay
			nsRestoreBinaryPath = origBinary
			criuAgentNsenterBinaryPath = origNsenter
			nsRestoreHostProcPath = origHostProc
			nsRestoreHostCgroupPath = origHostCgroup
			agentDriverLibCUDAPath = origLibPath
			resolveHostPIDsForCUDAFunc = origResolve
			quiesceHostCUDAProcessTreeFunc = origQuiesce
			restoreAndUnlockHostCUDAFunc = origRestore
			killHostContainerCgroupFunc = origKillCg
			killRestoreHostPIDFunc = origKillPID
		})

		nsRestoreTerminationWaitDelay = 5 * time.Second
		nsRestoreHostProcPath = t.TempDir()
		nsRestoreHostCgroupPath = t.TempDir()
		fakeNsDir := filepath.Join(nsRestoreHostProcPath, strconv.Itoa(os.Getpid()), "ns")
		if err := os.MkdirAll(fakeNsDir, 0o755); err != nil {
			t.Fatal(err)
		}
		for _, nsName := range []string{"pid", "uts", "ipc", "net", "mnt"} {
			if err := os.WriteFile(filepath.Join(fakeNsDir, nsName), []byte(nsName), 0o644); err != nil {
				t.Fatal(err)
			}
		}
		dummyBin := filepath.Join(t.TempDir(), "nsrestore-dummy")
		if err := os.WriteFile(dummyBin, []byte("#!/bin/sh\n"), 0o755); err != nil {
			t.Fatal(err)
		}
		nsRestoreBinaryPath = dummyBin

		fakeLib := filepath.Join(t.TempDir(), "libcuda.so.1")
		if err := os.WriteFile(fakeLib, []byte("fake-libcuda"), 0o644); err != nil {
			t.Fatal(err)
		}
		pair, err := statRegularDevIno(fakeLib)
		if err != nil {
			t.Fatal(err)
		}
		agentDriverLibCUDAPath = fakeLib

		targetRoot = t.TempDir()
		if err := os.MkdirAll(filepath.Join(targetRoot, "proc"), 0o755); err != nil {
			t.Fatal(err)
		}

		manifest = types.NewCheckpointManifest(
			"dead-gpu-restore",
			"trainer",
			types.CRIUDumpManifest{ExtMnt: map[string]string{"/": "/"}},
			types.SourcePodManifest{},
			types.OverlayManifest{},
			types.HostManifest{},
		)
		manifest.CUDA = types.CUDAManifest{
			PIDs:           []int{42},
			SourceGPUUUIDs: []string{"GPU-src"},
		}

		openDirFD = func() *os.File {
			f, err := os.Open(t.TempDir())
			if err != nil {
				t.Fatal(err)
			}
			t.Cleanup(func() { _ = f.Close() })
			return f
		}
		return formatDevIno(pair), targetRoot, manifest, openDirFD
	}

	writeMockNSRestoreExit137Script := func(t *testing.T, pidFile string) string {
		t.Helper()
		script := fmt.Sprintf(`#!/bin/sh
notify_fd=""
ack_fd=""
while [ $# -gt 0 ]; do
  if [ "$1" = "--cuda-phase-notify-fd" ]; then notify_fd="$2"; shift 2; continue; fi
  if [ "$1" = "--cuda-phase-ack-fd" ]; then ack_fd="$2"; shift 2; continue; fi
  shift
done
sh -c '
  echo $$ > "$1"
  printf "{\"op\":\"cuda_restore\",\"restored_pid\":42,\"restore_pids\":[42],\"uses_coordinator\":false}\n" > "/proc/self/fd/$2"
  exec cat "/proc/self/fd/$3" >/dev/null 2>&1
' child_nsrestore %q "$notify_fd" "$ack_fd" &
child_pid=$!
wait "$child_pid"
exit $?
`, pidFile)
		mockHelper := filepath.Join(t.TempDir(), "criu-agent-nsenter")
		if err := os.WriteFile(mockHelper, []byte(script), 0o755); err != nil {
			t.Fatal(err)
		}
		return mockHelper
	}

	killPIDFromFile := func(t *testing.T, pidFile string) {
		t.Helper()
		raw, err := os.ReadFile(pidFile)
		if err != nil {
			t.Errorf("read mock nsrestore pid file %s: %v", pidFile, err)
			return
		}
		childPID, err := strconv.Atoi(strings.TrimSpace(string(raw)))
		if err != nil || childPID <= 1 {
			t.Errorf("invalid mock nsrestore pid %q: %v", string(raw), err)
			return
		}
		if err := syscall.Kill(childPID, syscall.SIGKILL); err != nil && !errors.Is(err, syscall.ESRCH) {
			t.Errorf("SIGKILL mock nsrestore pid %d: %v", childPID, err)
		}
	}

	t.Run("restore_and_unlock_cuda_not_supported_preserved_when_cgroup_kill_exits_137", func(t *testing.T) {
		expectedDevIno, targetRoot, manifest, openDirFD := setupFakeExecNSRestoreEnv(t)
		pidFile := filepath.Join(t.TempDir(), "nsrestore.pid")
		criuAgentNsenterBinaryPath = writeMockNSRestoreExit137Script(t, pidFile)

		var mu sync.Mutex
		var events []string
		rec := func(ev string) {
			mu.Lock()
			defer mu.Unlock()
			events = append(events, ev)
		}

		sentinelCUDAErr := errors.New("cuda-checkpoint-helper [--action restore --pid 14607 --device-map GPU-src=GPU-dst] failed for pid 14607 after 2ms: exit status 1 (output: CUDA_ERROR_NOT_SUPPORTED: operation not supported)")
		resolveHostPIDsForCUDAFunc = func(_, _ string, _ []int) ([]int, error) {
			return []int{14607}, nil
		}
		quiesceHostCUDAProcessTreeFunc = func(context.Context, []int, []int, string, logr.Logger) (func(), error) {
			rec("quiesce")
			return func() { rec("release_quiesced") }, nil
		}
		restoreAndUnlockHostCUDAFunc = func(context.Context, []int, string, string, logr.Logger) (cuda.RestorePhaseTimings, error) {
			rec("restore_unlock")
			return cuda.RestorePhaseTimings{}, sentinelCUDAErr
		}
		killHostContainerCgroupFunc = func(_ string, _ string) error {
			rec("kill_cgroup")
			killPIDFromFile(t, pidFile)
			return nil
		}
		killRestoreHostPIDFunc = func(pid int) {
			rec(fmt.Sprintf("kill_pid:%d", pid))
		}

		snap := &types.RestoreContainerSnapshot{
			PlaceholderPID:        os.Getpid(),
			TargetRoot:            targetRoot,
			CgroupRoot:            "/kubepods.slice/pod-dead-gpu/trainer.scope",
			CUDADeviceMap:         "GPU-src=GPU-dst",
			ExpectedLibCUDADevIno: expectedDevIno,
		}
		_, err := execNSRestore(
			withRestoreManifest(context.Background(), manifest),
			testr.New(t),
			RestoreRequest{},
			snap,
			nsFDTestMount{fd: openDirFD()},
			t.TempDir(),
			nil,
		)
		if err == nil {
			t.Fatal("expected execNSRestore to fail when host CUDA restore returns CUDA_ERROR_NOT_SUPPORTED")
		}
		if !errors.Is(err, sentinelCUDAErr) {
			t.Fatalf("expected errors.Is(err, sentinelCUDAErr) = true, got err=%v", err)
		}
		if !strings.Contains(err.Error(), "CUDA_ERROR_NOT_SUPPORTED: operation not supported") {
			t.Fatalf("expected preserved CUDA_ERROR_NOT_SUPPORTED message, got %q", err.Error())
		}
		if !strings.Contains(err.Error(), "status 137") {
			t.Fatalf("expected exit 137 context alongside host CUDA cause, got %q", err.Error())
		}
		if IsStuckRestoreError(err) {
			t.Fatalf("did not expect IsStuckRestoreError=true for cgroup.kill after CUDA failure, got %v", err)
		}

		mu.Lock()
		gotEvents := slices.Clone(events)
		mu.Unlock()
		wantOrder := []string{"quiesce", "restore_unlock", "kill_cgroup", "kill_pid:14607", "kill_pid:14607", "release_quiesced"}
		if !reflect.DeepEqual(gotEvents, wantOrder) {
			t.Fatalf("fail-closed event order = %v, want %v (cgroup.kill must precede release_quiesced)", gotEvents, wantOrder)
		}
	})

	t.Run("quiesce_error_preserved_when_cgroup_kill_exits_137", func(t *testing.T) {
		expectedDevIno, targetRoot, manifest, openDirFD := setupFakeExecNSRestoreEnv(t)
		pidFile := filepath.Join(t.TempDir(), "nsrestore-quiesce.pid")
		criuAgentNsenterBinaryPath = writeMockNSRestoreExit137Script(t, pidFile)

		sentinelQuiesceErr := errors.New("cuda-checkpoint-helper --get-restore-tid failed: CUDA_ERROR_NO_DEVICE: no CUDA-capable device is detected")
		resolveHostPIDsForCUDAFunc = func(_, _ string, _ []int) ([]int, error) {
			return []int{14608}, nil
		}
		quiesceHostCUDAProcessTreeFunc = func(context.Context, []int, []int, string, logr.Logger) (func(), error) {
			return nil, sentinelQuiesceErr
		}
		killHostContainerCgroupFunc = func(_ string, _ string) error {
			killPIDFromFile(t, pidFile)
			return nil
		}
		killRestoreHostPIDFunc = func(int) {}

		snap := &types.RestoreContainerSnapshot{
			PlaceholderPID:        os.Getpid(),
			TargetRoot:            targetRoot,
			CgroupRoot:            "/kubepods.slice/pod-dead-gpu-quiesce/trainer.scope",
			CUDADeviceMap:         "GPU-src=GPU-dst",
			ExpectedLibCUDADevIno: expectedDevIno,
		}
		_, err := execNSRestore(
			withRestoreManifest(context.Background(), manifest),
			testr.New(t),
			RestoreRequest{},
			snap,
			nsFDTestMount{fd: openDirFD()},
			t.TempDir(),
			nil,
		)
		if err == nil {
			t.Fatal("expected execNSRestore to fail when host CUDA quiesce fails")
		}
		if !errors.Is(err, sentinelQuiesceErr) {
			t.Fatalf("expected errors.Is(err, sentinelQuiesceErr) = true, got err=%v", err)
		}
		if !strings.Contains(err.Error(), "CUDA_ERROR_NO_DEVICE") {
			t.Fatalf("expected preserved quiesce CUDA_ERROR_NO_DEVICE message, got %q", err.Error())
		}
	})

	t.Run("surviving_nsrestore_reported_cause_not_duplicated_and_preserves_unwrap", func(t *testing.T) {
		expectedDevIno, targetRoot, manifest, openDirFD := setupFakeExecNSRestoreEnv(t)
		script := `#!/bin/sh
notify_fd=""
ack_fd=""
while [ $# -gt 0 ]; do
  if [ "$1" = "--cuda-phase-notify-fd" ]; then notify_fd="$2"; shift 2; continue; fi
  if [ "$1" = "--cuda-phase-ack-fd" ]; then ack_fd="$2"; shift 2; continue; fi
  shift
done
printf '{"op":"cuda_restore","restored_pid":42,"restore_pids":[42],"uses_coordinator":false}\n' > "/proc/self/fd/$notify_fd"
ack=$(head -n 1 "/proc/self/fd/$ack_fd")
printf '{"restoredPID":0,"error":"CUDA restore failed: cuda-checkpoint-helper [--action restore --pid 14609] failed: exit status 1 (output: CUDA_ERROR_NOT_SUPPORTED: operation not supported)"}\n'
exit 1
`
		mockHelper := filepath.Join(t.TempDir(), "criu-agent-nsenter")
		if err := os.WriteFile(mockHelper, []byte(script), 0o755); err != nil {
			t.Fatal(err)
		}
		criuAgentNsenterBinaryPath = mockHelper

		sentinelCUDAErr := errors.New("cuda-checkpoint-helper [--action restore --pid 14609] failed: exit status 1 (output: CUDA_ERROR_NOT_SUPPORTED: operation not supported)")
		resolveHostPIDsForCUDAFunc = func(_, _ string, _ []int) ([]int, error) {
			return []int{14609}, nil
		}
		quiesceHostCUDAProcessTreeFunc = func(context.Context, []int, []int, string, logr.Logger) (func(), error) {
			return func() {}, nil
		}
		restoreAndUnlockHostCUDAFunc = func(context.Context, []int, string, string, logr.Logger) (cuda.RestorePhaseTimings, error) {
			return cuda.RestorePhaseTimings{}, sentinelCUDAErr
		}
		killHostContainerCgroupFunc = func(string, string) error { return nil }
		killRestoreHostPIDFunc = func(int) {}

		snap := &types.RestoreContainerSnapshot{
			PlaceholderPID:        os.Getpid(),
			TargetRoot:            targetRoot,
			CgroupRoot:            "/kubepods.slice/pod-survive/trainer.scope",
			CUDADeviceMap:         "GPU-src=GPU-dst",
			ExpectedLibCUDADevIno: expectedDevIno,
		}
		_, err := execNSRestore(
			withRestoreManifest(context.Background(), manifest),
			testr.New(t),
			RestoreRequest{},
			snap,
			nsFDTestMount{fd: openDirFD()},
			t.TempDir(),
			nil,
		)
		if err == nil {
			t.Fatal("expected execNSRestore to fail")
		}
		if !errors.Is(err, sentinelCUDAErr) {
			t.Fatalf("expected errors.Is(err, sentinelCUDAErr) = true even when nsrestore reported stdout error, got %v", err)
		}
		if count := strings.Count(err.Error(), "CUDA_ERROR_NOT_SUPPORTED"); count != 1 {
			t.Fatalf("expected CUDA_ERROR_NOT_SUPPORTED once without duplication, got count=%d in %q", count, err.Error())
		}
	})
}

type fakeExitStatusRuntime struct {
	checkpointPathRuntime
	exited   bool
	exitCode int32
	err      error
}

func (f fakeExitStatusRuntime) ResolveContainerExitStatus(_ context.Context, _ string) (bool, int32, error) {
	return f.exited, f.exitCode, f.err
}

func makeExecutorTestStatLine(pid int, comm, state string, ppid, exitCodeWaitStatus int) string {
	return makeExecutorTestStatLineThreads(pid, comm, state, ppid, 1, exitCodeWaitStatus)
}

func makeExecutorTestStatLineThreads(pid int, comm, state string, ppid, numThreads, exitCodeWaitStatus int) string {
	fields := make([]string, 50)
	fields[0] = state
	fields[1] = strconv.Itoa(ppid)
	for i := 2; i < 49; i++ {
		fields[i] = "0"
	}
	fields[17] = strconv.Itoa(numThreads)
	fields[49] = strconv.Itoa(exitCodeWaitStatus)
	return fmt.Sprintf("%d (%s) %s\n", pid, comm, strings.Join(fields, " "))
}

type capturingLogSink struct {
	mu       sync.Mutex
	messages []string
}

func (s *capturingLogSink) Init(logr.RuntimeInfo) {}
func (s *capturingLogSink) Enabled(int) bool      { return true }
func (s *capturingLogSink) Info(_ int, msg string, _ ...any) {
	s.mu.Lock()
	s.messages = append(s.messages, msg)
	s.mu.Unlock()
}
func (s *capturingLogSink) Error(_ error, msg string, _ ...any) {
	s.mu.Lock()
	s.messages = append(s.messages, msg)
	s.mu.Unlock()
}
func (s *capturingLogSink) WithValues(...any) logr.LogSink { return s }
func (s *capturingLogSink) WithName(string) logr.LogSink   { return s }

func (s *capturingLogSink) contains(substr string) bool {
	s.mu.Lock()
	defer s.mu.Unlock()
	for _, m := range s.messages {
		if strings.Contains(m, substr) {
			return true
		}
	}
	return false
}

func TestAlignRestoredWorkloadProcAndValidateCleanExitZero(t *testing.T) {
	t.Run("makeContainerExitZeroVerifier", func(t *testing.T) {
		if got := makeContainerExitZeroVerifier(checkpointPathRuntime{}, "cid"); got != nil {
			t.Fatal("expected nil verifier for runtime without ContainerExitStatusRuntime")
		}
		if got := makeContainerExitZeroVerifier(fakeExitStatusRuntime{exited: true, exitCode: 0}, ""); got != nil {
			t.Fatal("expected nil verifier when container ID is empty")
		}
		ok, err := makeContainerExitZeroVerifier(fakeExitStatusRuntime{exited: true, exitCode: 0}, "cid")(context.Background())
		if err != nil || !ok {
			t.Fatalf("exited 0: got (%t, %v), want (true, nil)", ok, err)
		}
		ok, err = makeContainerExitZeroVerifier(fakeExitStatusRuntime{exited: true, exitCode: 1}, "cid")(context.Background())
		if err != nil || ok {
			t.Fatalf("exited 1: got (%t, %v), want (false, nil)", ok, err)
		}
		ok, err = makeContainerExitZeroVerifier(fakeExitStatusRuntime{exited: false, exitCode: 0}, "cid")(context.Background())
		if err != nil || ok {
			t.Fatalf("running: got (%t, %v), want (false, nil)", ok, err)
		}
		if _, err := makeContainerExitZeroVerifier(fakeExitStatusRuntime{err: errors.New("cri err")}, "cid")(context.Background()); err == nil {
			t.Fatal("expected CRI error propagation")
		}
	})

	t.Run("validateRestoredProcess handles clean exit 0 with PPID=1 and fails closed otherwise", func(t *testing.T) {
		origTimeout := snapshotruntime.ProcExitThreadDrainTimeout
		origInterval := snapshotruntime.ProcExitThreadDrainPollInterval
		t.Cleanup(func() {
			snapshotruntime.ProcExitThreadDrainTimeout = origTimeout
			snapshotruntime.ProcExitThreadDrainPollInterval = origInterval
		})
		snapshotruntime.ProcExitThreadDrainTimeout = 40 * time.Millisecond
		snapshotruntime.ProcExitThreadDrainPollInterval = 5 * time.Millisecond

		targetRoot := t.TempDir()
		procRoot := filepath.Join(targetRoot, "proc")
		writeStat := func(pid int, line string) {
			t.Helper()
			dir := filepath.Join(procRoot, strconv.Itoa(pid))
			if err := os.MkdirAll(dir, 0o755); err != nil {
				t.Fatal(err)
			}
			if err := os.WriteFile(filepath.Join(dir, "stat"), []byte(line), 0o644); err != nil {
				t.Fatal(err)
			}
		}

		// Zombie exit 0 with PPID=1 (child of snapshot-restore-proxy) -> clean completion.
		writeStat(10, makeExecutorTestStatLine(10, "worker", "Z", 1, 0))
		if err := validateRestoredProcess(context.Background(), targetRoot, 10, logr.Discard()); err != nil {
			t.Fatalf("expected clean exit-0 zombie with PPID=1 to pass validateRestoredProcess, got %v", err)
		}

		// Zombie exit 0 with non-1 PPID -> fail closed (PID reuse guard).
		writeStat(13, makeExecutorTestStatLine(13, "reused", "Z", 42, 0))
		if err := validateRestoredProcess(context.Background(), targetRoot, 13, logr.Discard()); err == nil {
			t.Fatal("expected exit-0 zombie with PPID!=1 to fail closed")
		}

		// Zombie exit 0 with num_threads > 1 (pthread_exit leader) -> fail closed.
		writeStat(14, makeExecutorTestStatLineThreads(14, "leader", "Z", 1, 2, 0))
		if err := validateRestoredProcess(context.Background(), targetRoot, 14, logr.Discard()); err == nil {
			t.Fatal("expected exit-0 zombie with num_threads > 1 to fail closed")
		}

		// Zombie exit 1 -> fail closed (not ErrRestoredProcGone).
		writeStat(11, makeExecutorTestStatLine(11, "worker", "Z", 1, 1<<8))
		if err := validateRestoredProcess(context.Background(), targetRoot, 11, logr.Discard()); err == nil || errors.Is(err, snapshotruntime.ErrRestoredProcGone) {
			t.Fatalf("expected non-zero zombie error without ErrRestoredProcGone, got %v", err)
		}

		// Zombie SIGKILL -> fail closed.
		writeStat(12, makeExecutorTestStatLine(12, "worker", "Z", 1, int(syscall.SIGKILL)))
		if err := validateRestoredProcess(context.Background(), targetRoot, 12, logr.Discard()); err == nil {
			t.Fatal("expected SIGKILL zombie to fail closed")
		}

		// Reaped /proc/<pid> -> error wrapping ErrRestoredProcGone so Restore() can check CRI.
		if err := validateRestoredProcess(context.Background(), targetRoot, 99, logr.Discard()); !errors.Is(err, snapshotruntime.ErrRestoredProcGone) {
			t.Fatalf("expected ErrRestoredProcGone for reaped process, got %v", err)
		}
	})

	t.Run("Restore logs CRIU diagnostics on ErrRestoredProcGone when CRI exit verifier is nil", func(t *testing.T) {
		origInspect := inspectRestoreFunc
		origExec := execNSRestoreFunc
		origValidate := validateRestoredProcessFunc
		t.Cleanup(func() {
			inspectRestoreFunc = origInspect
			execNSRestoreFunc = origExec
			validateRestoredProcessFunc = origValidate
		})

		base := t.TempDir()
		directory, err := nsmount.ResolveArtifactPath(base, "content-diag", "main")
		if err != nil {
			t.Fatal(err)
		}
		if err := os.MkdirAll(directory, 0o700); err != nil {
			t.Fatal(err)
		}
		manifest := types.NewCheckpointManifest("content-diag", "main", types.CRIUDumpManifest{},
			types.SourcePodManifest{}, types.OverlayManifest{}, types.HostManifest{})
		if err := types.WriteManifest(directory, manifest); err != nil {
			t.Fatal(err)
		}

		targetRoot := t.TempDir()
		criuWorkDir := filepath.Join(targetRoot, "var", "criu-work")
		if err := os.MkdirAll(criuWorkDir, 0o755); err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(filepath.Join(criuWorkDir, criu.RestoreLogFilename), []byte("Error (criu): simulated failure\n"), 0o644); err != nil {
			t.Fatal(err)
		}

		inspectRestoreFunc = func(context.Context, snapshotruntime.Runtime, logr.Logger, RestoreRequest, *types.CheckpointManifest) (*types.RestoreContainerSnapshot, time.Duration, error) {
			return &types.RestoreContainerSnapshot{
				PlaceholderPID: 500,
				TargetRoot:     targetRoot,
			}, 0, nil
		}
		execNSRestoreFunc = func(context.Context, logr.Logger, RestoreRequest, *types.RestoreContainerSnapshot, nsmount.MountPoint, string, *pagebroker.CustomStorageExecution) (*RestoreInNamespaceResult, error) {
			return &RestoreInNamespaceResult{RestoredPID: 99}, nil
		}
		validateRestoredProcessFunc = validateRestoredProcess

		sink := &capturingLogSink{}
		log := logr.New(sink)
		// checkpointPathRuntime does not implement ContainerExitStatusRuntime, so
		// verifyContainerCleanExitZero is nil.
		_, err = Restore(context.Background(), checkpointPathRuntime{}, log, RestoreRequest{
			BasePath:              base,
			ContentUID:            "content-diag",
			ArtifactContainerName: "main",
			ContainerID:           "placeholder",
		}, nsmount.New(log))
		if !errors.Is(err, snapshotruntime.ErrRestoredProcGone) {
			t.Fatalf("expected ErrRestoredProcGone, got %v", err)
		}
		if !sink.contains("CRIU restore tail") {
			t.Fatalf("expected CRIU diagnostics to be logged when CRI verifier is nil; messages=%v", sink.messages)
		}
	})

	t.Run("alignRestoredWorkloadProc 4-case matrix", func(t *testing.T) {
		origHostProc := restoreHostProcPath
		t.Cleanup(func() { restoreHostProcPath = origHostProc })

		hostProc := t.TempDir()
		restoreHostProcPath = hostProc
		targetRoot := t.TempDir()
		if err := os.MkdirAll(filepath.Join(targetRoot, "proc"), 0o755); err != nil {
			t.Fatal(err)
		}

		// Case 1: ENOENT/ESRCH (reaped before host PID resolution) + CRI exit 0 -> PASS.
		ctxExit0 := withContainerExitZeroVerifier(context.Background(), makeContainerExitZeroVerifier(
			fakeExitStatusRuntime{exited: true, exitCode: 0}, "cid",
		))
		if err := alignRestoredWorkloadProc(ctxExit0, 999999, targetRoot, 42, logr.Discard()); err != nil {
			t.Fatalf("case 1 (reaped ENOENT + CRI exit 0): got %v, want nil", err)
		}

		// Case 2: ENOENT/ESRCH + CRI non-zero exit -> FAIL CLOSED.
		ctxNonZero := withContainerExitZeroVerifier(context.Background(), makeContainerExitZeroVerifier(
			fakeExitStatusRuntime{exited: true, exitCode: 137}, "cid",
		))
		if err := alignRestoredWorkloadProc(ctxNonZero, 999999, targetRoot, 42, logr.Discard()); err == nil {
			t.Fatal("case 2 (reaped ENOENT + CRI non-zero exit): expected fail-closed error")
		}

		// Case 3: ENOENT/ESRCH + unknown exit status (CRI error and nil verifier) -> FAIL CLOSED.
		ctxCRIError := withContainerExitZeroVerifier(context.Background(), makeContainerExitZeroVerifier(
			fakeExitStatusRuntime{err: errors.New("cri down")}, "cid",
		))
		if err := alignRestoredWorkloadProc(ctxCRIError, 999999, targetRoot, 42, logr.Discard()); err == nil {
			t.Fatal("case 3a (reaped ENOENT + CRI error): expected fail-closed error")
		}
		if err := alignRestoredWorkloadProc(context.Background(), 999999, targetRoot, 42, logr.Discard()); err == nil {
			t.Fatal("case 3b (reaped ENOENT + nil verifier): expected fail-closed error")
		}

		// Case 4: Non-ENOENT/ESRCH error (invalid cgroup parse error) -> FAIL CLOSED even if CRI says exit 0.
		const (
			workloadHostPID = 7777
			restoredPID     = 42
		)
		// Create matching host and container proc entries so ResolveHostPIDs finds workloadHostPID,
		// with misaligned /proc and invalid cgroup content to force a non-ENOENT/ESRCH failure.
		hostPIDDir := filepath.Join(hostProc, strconv.Itoa(workloadHostPID))
		contPIDDir := filepath.Join(targetRoot, "proc", strconv.Itoa(restoredPID))
		for _, dir := range []string{
			filepath.Join(hostPIDDir, "ns"),
			filepath.Join(hostPIDDir, "root", "proc", "1", "ns"),
			filepath.Join(contPIDDir, "ns"),
		} {
			if err := os.MkdirAll(dir, 0o755); err != nil {
				t.Fatal(err)
			}
		}
		nsFile := filepath.Join(hostPIDDir, "ns", "pid")
		if err := os.WriteFile(nsFile, []byte("nested-pidns"), 0o644); err != nil {
			t.Fatal(err)
		}
		if err := os.Link(nsFile, filepath.Join(contPIDDir, "ns", "pid")); err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(filepath.Join(hostPIDDir, "root", "proc", "1", "ns", "pid"), []byte("outer-pidns"), 0o644); err != nil {
			t.Fatal(err)
		}
		statusContent := "Name:\tworker\nPPid:\t999999\nNSpid:\t7777\t42\n"
		if err := os.WriteFile(filepath.Join(hostPIDDir, "status"), []byte(statusContent), 0o644); err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(filepath.Join(contPIDDir, "status"), []byte("Name:\tworker\nPPid:\t1\nNSpid:\t42\n"), 0o644); err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(filepath.Join(hostPIDDir, "cgroup"), []byte("not-a-valid-cgroup-v2-entry\n"), 0o644); err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(filepath.Join(hostPIDDir, "stat"), []byte(makeExecutorTestStatLine(workloadHostPID, "worker", "Z", 999999, 0)), 0o644); err != nil {
			t.Fatal(err)
		}

		if err := alignRestoredWorkloadProc(ctxExit0, 999999, targetRoot, restoredPID, logr.Discard()); err == nil || !strings.Contains(err.Error(), "parse workload cgroup") {
			t.Fatalf("case 4 (non-ENOENT/ESRCH error with exit 0): got %v, want parse workload cgroup error", err)
		}
	})

	t.Run("multi-thread zombie drain in validateRestoredProcess, Restore, and alignRestoredWorkloadProc", func(t *testing.T) {
		withFastDrain := func(t *testing.T, timeout, interval time.Duration) {
			t.Helper()
			origTimeout := snapshotruntime.ProcExitThreadDrainTimeout
			origInterval := snapshotruntime.ProcExitThreadDrainPollInterval
			t.Cleanup(func() {
				snapshotruntime.ProcExitThreadDrainTimeout = origTimeout
				snapshotruntime.ProcExitThreadDrainPollInterval = origInterval
			})
			snapshotruntime.ProcExitThreadDrainTimeout = timeout
			snapshotruntime.ProcExitThreadDrainPollInterval = interval
		}

		writeStatAtomic := func(dir, line string) {
			tmp := filepath.Join(dir, ".stat.tmp")
			if err := os.WriteFile(tmp, []byte(line), 0o644); err == nil {
				_ = os.Rename(tmp, filepath.Join(dir, "stat"))
			}
		}

		t.Run("validateRestoredProcess passes when multi-thread exit_group(0) drains to num_threads=1", func(t *testing.T) {
			withFastDrain(t, 500*time.Millisecond, 5*time.Millisecond)

			targetRoot := t.TempDir()
			pidDir := filepath.Join(targetRoot, "proc", "37")
			if err := os.MkdirAll(pidDir, 0o755); err != nil {
				t.Fatal(err)
			}
			writeStatAtomic(pidDir, makeExecutorTestStatLineThreads(37, "python3", "Z", 1, 2, 0))

			var wg sync.WaitGroup
			wg.Add(1)
			go func() {
				defer wg.Done()
				time.Sleep(12 * time.Millisecond)
				writeStatAtomic(pidDir, makeExecutorTestStatLineThreads(37, "python3", "Z", 1, 1, 0))
			}()
			defer wg.Wait()

			if err := validateRestoredProcess(context.Background(), targetRoot, 37, logr.Discard()); err != nil {
				t.Fatalf("expected draining multi-thread exit-0 zombie to pass validateRestoredProcess, got %v", err)
			}
		})

		t.Run("validateRestoredProcess fails closed on pthread_exit(0) leader staying num_threads=2", func(t *testing.T) {
			withFastDrain(t, 45*time.Millisecond, 5*time.Millisecond)

			targetRoot := t.TempDir()
			pidDir := filepath.Join(targetRoot, "proc", "37")
			if err := os.MkdirAll(pidDir, 0o755); err != nil {
				t.Fatal(err)
			}
			writeStatAtomic(pidDir, makeExecutorTestStatLineThreads(37, "python3", "Z", 1, 2, 0))

			start := time.Now()
			err := validateRestoredProcess(context.Background(), targetRoot, 37, logr.Discard())
			if err == nil {
				t.Fatal("expected fail-closed error for persistent num_threads=2 zombie")
			}
			if errors.Is(err, snapshotruntime.ErrRestoredProcGone) {
				t.Fatalf("persistent multi-thread zombie must not return ErrRestoredProcGone, got %v", err)
			}
			if elapsed := time.Since(start); elapsed < 35*time.Millisecond {
				t.Fatalf("returned too early (%v) before bounded timeout", elapsed)
			}
		})

		t.Run("validateRestoredProcess aborts immediately and fails closed on sibling crash during drain", func(t *testing.T) {
			for _, tc := range []struct {
				name        string
				nextThreads int
				nextExit    int
			}{
				{name: "exit_137_threads_2", nextThreads: 2, nextExit: 137 << 8},
				{name: "exit_137_threads_1", nextThreads: 1, nextExit: 137 << 8},
				{name: "SIGSEGV_threads_2", nextThreads: 2, nextExit: int(syscall.SIGSEGV) | 0x80},
				{name: "SIGSEGV_threads_1", nextThreads: 1, nextExit: int(syscall.SIGSEGV)},
			} {
				t.Run(tc.name, func(t *testing.T) {
					withFastDrain(t, 5*time.Second, 5*time.Millisecond)

					targetRoot := t.TempDir()
					pidDir := filepath.Join(targetRoot, "proc", "37")
					if err := os.MkdirAll(pidDir, 0o755); err != nil {
						t.Fatal(err)
					}
					writeStatAtomic(pidDir, makeExecutorTestStatLineThreads(37, "python3", "Z", 1, 2, 0))

					var wg sync.WaitGroup
					wg.Add(1)
					go func() {
						defer wg.Done()
						time.Sleep(12 * time.Millisecond)
						writeStatAtomic(pidDir, makeExecutorTestStatLineThreads(37, "python3", "Z", 1, tc.nextThreads, tc.nextExit))
					}()
					defer wg.Wait()

					start := time.Now()
					err := validateRestoredProcess(context.Background(), targetRoot, 37, logr.Discard())
					elapsed := time.Since(start)
					if err == nil {
						t.Fatalf("%s: expected fail-closed error on sibling crash", tc.name)
					}
					if errors.Is(err, snapshotruntime.ErrRestoredProcGone) {
						t.Fatalf("%s: sibling crash must not return ErrRestoredProcGone, got %v", tc.name, err)
					}
					if elapsed >= time.Second {
						t.Fatalf("%s: waited %v instead of aborting polling immediately", tc.name, elapsed)
					}
				})
			}
		})

		t.Run("reaped during validateRestoredProcess drain falls through to CRI verifier in Restore", func(t *testing.T) {
			cases := []struct {
				name    string
				rt      snapshotruntime.Runtime
				wantErr bool
			}{
				{
					name:    "cri_confirms_exit_0",
					rt:      fakeExitStatusRuntime{exited: true, exitCode: 0},
					wantErr: false,
				},
				{
					name:    "cri_reports_nonzero",
					rt:      fakeExitStatusRuntime{exited: true, exitCode: 137},
					wantErr: true,
				},
				{
					name:    "cri_reports_still_running",
					rt:      fakeExitStatusRuntime{exited: false, exitCode: 0},
					wantErr: true,
				},
				{
					name:    "cri_verifier_nil",
					rt:      checkpointPathRuntime{},
					wantErr: true,
				},
			}

			for _, tc := range cases {
				t.Run(tc.name, func(t *testing.T) {
					withFastDrain(t, 500*time.Millisecond, 5*time.Millisecond)

					origInspect := inspectRestoreFunc
					origExec := execNSRestoreFunc
					origValidate := validateRestoredProcessFunc
					origCgroups := restorePodSliceCgroupsFunc
					origAlign := alignRestoredProcFunc
					t.Cleanup(func() {
						inspectRestoreFunc = origInspect
						execNSRestoreFunc = origExec
						validateRestoredProcessFunc = origValidate
						restorePodSliceCgroupsFunc = origCgroups
						alignRestoredProcFunc = origAlign
					})

					base := t.TempDir()
					dir, err := nsmount.ResolveArtifactPath(base, "content-reap-"+tc.name, "main")
					if err != nil {
						t.Fatal(err)
					}
					if err := os.MkdirAll(dir, 0o700); err != nil {
						t.Fatal(err)
					}
					manifest := types.NewCheckpointManifest("content-reap-"+tc.name, "main", types.CRIUDumpManifest{},
						types.SourcePodManifest{}, types.OverlayManifest{}, types.HostManifest{})
					if err := types.WriteManifest(dir, manifest); err != nil {
						t.Fatal(err)
					}

					targetRoot := t.TempDir()
					pidDir := filepath.Join(targetRoot, "proc", "37")
					if err := os.MkdirAll(pidDir, 0o755); err != nil {
						t.Fatal(err)
					}
					writeStatAtomic(pidDir, makeExecutorTestStatLineThreads(37, "python3", "Z", 1, 2, 0))

					inspectRestoreFunc = func(context.Context, snapshotruntime.Runtime, logr.Logger, RestoreRequest, *types.CheckpointManifest) (*types.RestoreContainerSnapshot, time.Duration, error) {
						return &types.RestoreContainerSnapshot{
							PlaceholderPID: 500,
							TargetRoot:     targetRoot,
						}, 0, nil
					}
					execNSRestoreFunc = func(context.Context, logr.Logger, RestoreRequest, *types.RestoreContainerSnapshot, nsmount.MountPoint, string, *pagebroker.CustomStorageExecution) (*RestoreInNamespaceResult, error) {
						return &RestoreInNamespaceResult{RestoredPID: 37}, nil
					}
					validateRestoredProcessFunc = validateRestoredProcess
					restorePodSliceCgroupsFunc = func(int, string, []string, []types.ProcessCgroupManifest, logr.Logger) error { return nil }
					alignRestoredProcFunc = func(context.Context, int, string, int, logr.Logger) error { return nil }

					var wg sync.WaitGroup
					wg.Add(1)
					go func() {
						defer wg.Done()
						time.Sleep(12 * time.Millisecond)
						_ = os.RemoveAll(pidDir)
					}()
					defer wg.Wait()

					log := logr.Discard()
					_, err = Restore(context.Background(), tc.rt, log, RestoreRequest{
						BasePath:              base,
						ContentUID:            "content-reap-" + tc.name,
						ArtifactContainerName: "main",
						ContainerID:           "placeholder-cid",
					}, nsmount.New(log))
					if tc.wantErr {
						if err == nil || !errors.Is(err, snapshotruntime.ErrRestoredProcGone) {
							t.Fatalf("%s: expected ErrRestoredProcGone fail-closed error, got %v", tc.name, err)
						}
					} else if err != nil {
						t.Fatalf("%s: expected Restore to succeed via CRI exit-0 fallback, got %v", tc.name, err)
					}
				})
			}
		})

		t.Run("alignRestoredWorkloadProc Attempt 1 root ENOENT passes on multi-thread drain and fails closed on pthread_exit", func(t *testing.T) {
			origHostProc := restoreHostProcPath
			t.Cleanup(func() { restoreHostProcPath = origHostProc })

			const (
				placeholderHostPID = 14900
				workloadHostPID    = 14954
				restoredPID        = 37
			)

			setupHostZombie := func(t *testing.T) (targetRoot, hostPIDDir string) {
				t.Helper()
				hostProc := t.TempDir()
				restoreHostProcPath = hostProc
				targetRoot = t.TempDir()

				hostPIDDir = filepath.Join(hostProc, strconv.Itoa(workloadHostPID))
				contPIDDir := filepath.Join(targetRoot, "proc", strconv.Itoa(restoredPID))
				for _, d := range []string{filepath.Join(hostPIDDir, "ns"), filepath.Join(contPIDDir, "ns")} {
					if err := os.MkdirAll(d, 0o755); err != nil {
						t.Fatal(err)
					}
				}
				nsFile := filepath.Join(hostPIDDir, "ns", "pid")
				if err := os.WriteFile(nsFile, []byte("nested-pidns"), 0o644); err != nil {
					t.Fatal(err)
				}
				if err := os.Link(nsFile, filepath.Join(contPIDDir, "ns", "pid")); err != nil {
					t.Fatal(err)
				}
				if err := os.WriteFile(filepath.Join(hostPIDDir, "status"), []byte("Name:\tpython3\nPPid:\t14900\nNSpid:\t14954\t37\n"), 0o644); err != nil {
					t.Fatal(err)
				}
				if err := os.WriteFile(filepath.Join(contPIDDir, "status"), []byte("Name:\tpython3\nPPid:\t1\nNSpid:\t37\n"), 0o644); err != nil {
					t.Fatal(err)
				}
				// Intentionally omit hostPIDDir/root to reproduce live zombie root ENOENT.
				writeStatAtomic(hostPIDDir, makeExecutorTestStatLineThreads(workloadHostPID, "python3", "Z", placeholderHostPID, 2, 0))
				return targetRoot, hostPIDDir
			}

			t.Run("drains_to_1_passes", func(t *testing.T) {
				withFastDrain(t, 500*time.Millisecond, 5*time.Millisecond)
				targetRoot, hostPIDDir := setupHostZombie(t)

				var wg sync.WaitGroup
				wg.Add(1)
				go func() {
					defer wg.Done()
					time.Sleep(12 * time.Millisecond)
					writeStatAtomic(hostPIDDir, makeExecutorTestStatLineThreads(workloadHostPID, "python3", "Z", placeholderHostPID, 1, 0))
				}()
				defer wg.Wait()

				if err := alignRestoredWorkloadProc(context.Background(), placeholderHostPID, targetRoot, restoredPID, logr.Discard()); err != nil {
					t.Fatalf("expected alignRestoredWorkloadProc to pass after thread drain, got %v", err)
				}
			})

			t.Run("stays_2_fails_closed", func(t *testing.T) {
				withFastDrain(t, 45*time.Millisecond, 5*time.Millisecond)
				targetRoot, _ := setupHostZombie(t)

				if err := alignRestoredWorkloadProc(context.Background(), placeholderHostPID, targetRoot, restoredPID, logr.Discard()); err == nil {
					t.Fatal("expected alignRestoredWorkloadProc to fail closed when num_threads stays 2")
				}
			})
		})
	})
}
