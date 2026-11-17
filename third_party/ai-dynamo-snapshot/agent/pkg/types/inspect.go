// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// Modifications Copyright 2026 Google LLC
// SPDX-License-Identifier: Apache-2.0

package types

import (
	specs "github.com/opencontainers/runtime-spec/specs-go"

	"github.com/ai-dynamo/snapshot/api/compat"
)

// MountInfo holds parsed mount information from /proc/pid/mountinfo.
type MountInfo struct {
	MountPoint string
	Root       string // root of the mount within the filesystem (mountinfo field 4)
	Source     string // mount source after "-" separator in mountinfo
	FSType     string
	VFSOptions string // superblock options (e.g. "upperdir=...")
	ReadOnly   bool   // per-mount "ro" option, which CRIU reapplies on restore

	// IsOCIManaged is true when the mount destination matches an OCI spec entry
	// (including /run/ <-> /var/run/ aliasing). Set by ClassifyMounts.
	IsOCIManaged bool
}

// PodEmptyDirMountSpec records a writable Pod-local emptyDir VolumeMount from
// the Kubernetes Pod specification so capture and restore can resolve both
// volume roots and subPath directory mounts from host kubelet ground truth.
type PodEmptyDirMountSpec struct {
	Destination string `json:"destination" yaml:"destination"`
	VolumeName  string `json:"volumeName" yaml:"volumeName"`
	SubPath     string `json:"subPath,omitempty" yaml:"subPath,omitempty"`
}

// VerifiedEmptyDirMount records a replacement Pod-local writable emptyDir
// directory mount verified on the host together with its kernel (st_dev, st_ino).
type VerifiedEmptyDirMount struct {
	Dest string `json:"dest" yaml:"dest"`
	Dev  uint64 `json:"dev" yaml:"dev"`
	Ino  uint64 `json:"ino" yaml:"ino"`
}

// CheckpointContainerSnapshot holds runtime container state collected during checkpoint inspection.
type CheckpointContainerSnapshot struct {
	PID                      int
	ImageID                  string
	RootFS                   string
	UpperDir                 string
	OCISpec                  *specs.Spec
	PodEmptyDirMounts        []PodEmptyDirMountSpec
	SharedEmptyDirMountPaths []string
	Mounts                   []MountInfo
	NetNSInode               uint64
	StdioFDs                 []string // readlink targets for FDs 0, 1, 2 (e.g. "pipe:[12345]")
	HostCgroupPath           string   // host filesystem path for CRIU's --freeze-cgroup
	AgentFreezeCgroupPaths   []string // host cgroup v2 paths frozen by agent before ptrace detach when HostCgroupPath is empty
	ReadOnlyRootFS           bool     // true when container rootfs is mounted read-only
	PodCgroupSlices          []string
	ProcessCgroups           []ProcessCgroupManifest
	HostPIDs                 []int // host-visible PIDs across the container process tree
	CUDAHostPIDs             []int // host-visible PIDs used for checkpoint-side CUDA actions
	CUDANSPIDs               []int // namespace-relative PIDs stored in the checkpoint manifest
	GPUDevicePaths           map[string]string
	CuInterpose              *CuInterposeManifest

	// GPUs holds the GPUs the checkpointed container could see, in allocation
	// order, with the model and driver version where they could be read.
	GPUs compat.GPUInfo
}

// RestoreContainerSnapshot holds inspected state for the restore target.
type RestoreContainerSnapshot struct {
	TargetGPUUUIDs []string
	PlaceholderPID int
	TargetRoot     string
	CgroupRoot     string
	// LSMProfile is the placeholder container's AppArmor profile or SELinux
	// label, as CRIU's lsm_profile takes it ("apparmor:<name>" or
	// "selinux:<label>"), or criu.LSMProfileNone ("none:") when it has none.
	LSMProfile             string
	CUDADeviceMap          string
	GPUMountAliases        map[string]string
	ExpectedLibCUDADevIno  string
	VerifiedEmptyDirMounts []VerifiedEmptyDirMount
}
