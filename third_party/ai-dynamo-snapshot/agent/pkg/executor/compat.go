// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// Modifications Copyright 2026 Google LLC
// SPDX-License-Identifier: Apache-2.0

package executor

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"slices"
	"strings"

	"github.com/go-logr/logr"

	"github.com/ai-dynamo/snapshot/agent/pkg/cuda"
	"github.com/ai-dynamo/snapshot/agent/pkg/nsmount"
	snapshotruntime "github.com/ai-dynamo/snapshot/agent/pkg/runtime"
	"github.com/ai-dynamo/snapshot/agent/pkg/types"
	"github.com/ai-dynamo/snapshot/api/compat"
	"github.com/ai-dynamo/snapshot/api/podcontract"
)

// CheckCuInterposeSHA256 identifies a SHA-256 mismatch between the checkpoint
// manifest's recorded CuInterpose library identities and the local agent bundle.
const CheckCuInterposeSHA256 = compat.Check("cuinterpose-sha256")

var localCuInterposeBundleDir = filepath.Join(nsmount.SnapshotBinSrc, "snapshot-cuda")

// HashCuInterposeBundleDir computes the SHA-256 hex digests of libcuinterpose.so
// and libcuinterpose_core.so inside bundleDir. If bundleDir does not exist on
// disk, it returns (nil, false, nil) so unit tests without /snapshot-binaries
// continue unaffected.
func HashCuInterposeBundleDir(bundleDir string) (map[string]string, bool, error) {
	dir := strings.TrimSpace(bundleDir)
	if dir == "" {
		return nil, false, nil
	}
	st, err := os.Stat(dir)
	if err != nil {
		if os.IsNotExist(err) {
			return nil, false, nil
		}
		return nil, false, err
	}
	if !st.IsDir() {
		return nil, false, fmt.Errorf("CuInterpose bundle path %s is not a directory", dir)
	}
	hashes := make(map[string]string, len(types.CuInterposeLibraries))
	for _, libName := range types.CuInterposeLibraries {
		f, err := os.Open(filepath.Join(dir, libName))
		if err != nil {
			if os.IsNotExist(err) {
				return nil, false, nil
			}
			return nil, false, fmt.Errorf("open %s in %s: %w", libName, dir, err)
		}
		h := sha256.New()
		_, cpErr := io.Copy(h, f)
		_ = f.Close()
		if cpErr != nil {
			return nil, false, fmt.Errorf("hash %s in %s: %w", libName, dir, cpErr)
		}
		hashes[libName] = hex.EncodeToString(h.Sum(nil))
	}
	return hashes, true, nil
}

// CompareCuInterposeManifestHashes compares manifest.CuInterpose library SHA-256
// digests against localHashes and returns any mismatches under CheckCuInterposeSHA256.
func CompareCuInterposeManifestHashes(manifest *types.CheckpointManifest, localHashes map[string]string) []compat.Mismatch {
	if manifest == nil || manifest.CuInterpose == nil || len(localHashes) == 0 {
		return nil
	}
	var mismatches []compat.Mismatch
	for _, libName := range types.CuInterposeLibraries {
		localSHA := strings.ToLower(strings.TrimSpace(localHashes[libName]))
		if localSHA == "" {
			continue
		}
		srcSHA := strings.ToLower(strings.TrimSpace(manifest.CuInterpose.Libraries[libName].SHA256))
		if srcSHA != localSHA {
			mismatches = append(mismatches, compat.Mismatch{
				Check:  CheckCuInterposeSHA256,
				Source: fmt.Sprintf("%s=%s", libName, srcSHA),
				Target: fmt.Sprintf("%s=%s", libName, localSHA),
			})
		}
	}
	return mismatches
}

// refuseMIGCapture fails a checkpoint of a container on a MIG slice. It runs
// before anything is locked, so the workload keeps serving.
func refuseMIGCapture(ctx context.Context, log logr.Logger, pid int) error {
	migSlices := visibleMIGSlices(ctx, log, pid)
	if len(migSlices) == 0 {
		return nil
	}
	return fmt.Errorf("refused as incompatible: %s: the container holds MIG slice %s, and Snapshot supports whole GPUs only",
		compat.CheckMIGSlice, strings.Join(migSlices, ", "))
}

// refuseMIGRestore is the inspect gate's MIG rule. It cannot wait for
// inspectCompatibility, which takes the target GPUs that discovery would first
// fail to read or misreport on a slice.
func refuseMIGRestore(ctx context.Context, log logr.Logger, pid int, skipCompatCheck bool) error {
	if skipCompatCheck {
		return nil
	}
	migSlices := visibleMIGSlices(ctx, log, pid)
	if len(migSlices) == 0 {
		return nil
	}
	return compat.NewIncompatibleError(compat.GateInspect, []compat.Mismatch{{
		Check:  compat.CheckMIGSlice,
		Source: "whole GPU",
		Target: "MIG slice " + strings.Join(migSlices, ", "),
	}})
}

var discoverMIGSlicesFn = cuda.DiscoverMIGSlices

// visibleMIGSlices treats a container whose slices cannot be listed as holding
// whole GPUs. A real slice still fails the capture or restore, only later and
// less legibly.
func visibleMIGSlices(ctx context.Context, log logr.Logger, pid int) []string {
	migSlices, err := discoverMIGSlicesFn(ctx, snapshotruntime.HostProcPath, pid)
	if err != nil {
		log.V(1).Info("Failed to list MIG slices; treating the GPUs as whole", "pid", pid, "error", err)
		return nil
	}
	return migSlices
}

// inspectCompatibility runs the inspect gate for one restore, the counterpart of
// the controller's preflightCompatibility. A nil error means the restore may go
// ahead. It gathers the target state this gate can read, which the earlier gate
// cannot: the runtime image ID, GPUs, and mounts under its rootfs.
func inspectCompatibility(
	log logr.Logger,
	manifest *types.CheckpointManifest,
	targetGPUs compat.GPUInfo,
	gpuMountAliases map[string]string,
	targetRoot string,
	targetImageID string,
	skipCompatCheck bool,
) error {
	if skipCompatCheck {
		log.Info("Restore compatibility check skipped by request", "gate", string(compat.GateInspect))
		return nil
	}

	sourceEnv := manifest.CompatEnvironment()
	if manifest.CuInterpose != nil {
		// Restore installs and validates this Snapshot-owned mount after
		// inspection. Workload mounts must already exist in the placeholder.
		sourceEnv.ExternalizedMounts = slices.DeleteFunc(sourceEnv.ExternalizedMounts, func(path string) bool {
			return path == podcontract.CuInterposeMountPath
		})
	}
	targetEnv := compat.Environment{
		CPUFeatures:        ReadHostCPUFeatures(),
		ImageID:            targetImageID,
		DriverVersion:      targetGPUs.DriverVersion,
		GPUDevices:         targetGPUs.Devices,
		ExistingMountPaths: existingMountPaths(targetRoot, sourceEnv.ExternalizedMounts, gpuMountAliases),
	}
	mismatches := compat.Compare(compat.GateInspect, sourceEnv, targetEnv)
	if len(sourceEnv.CPUFeatures) > 0 && len(targetEnv.CPUFeatures) > 0 {
		if err := compat.CheckCPUFeatures(sourceEnv.CPUFeatures, targetEnv.CPUFeatures); err != nil {
			var cpuIncompatible *compat.IncompatibleError
			if errors.As(err, &cpuIncompatible) {
				mismatches = append(mismatches, cpuIncompatible.Mismatches...)
			}
		}
	}
	if manifest.CuInterpose != nil {
		if localHashes, ok, _ := HashCuInterposeBundleDir(localCuInterposeBundleDir); ok {
			mismatches = append(mismatches, CompareCuInterposeManifestHashes(manifest, localHashes)...)
		}
	}
	if len(mismatches) == 0 {
		return nil
	}
	return compat.NewIncompatibleError(compat.GateInspect, mismatches)
}

// IsHardwareIncompatible reports whether err carries a *compat.IncompatibleError
// caused by a node CPU, ISA feature set, GPU model/count, MIG slice, or CUDA
// driver mismatch that cannot succeed by retrying on the same node hardware.
func IsHardwareIncompatible(err error) bool {
	var incompatible *compat.IncompatibleError
	return errors.As(err, &incompatible) && incompatible.HardwareIncompatible()
}
