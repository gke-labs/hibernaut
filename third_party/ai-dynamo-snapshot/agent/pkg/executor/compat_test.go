// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// Modifications Copyright 2026 Google LLC
// SPDX-License-Identifier: Apache-2.0

package executor

import (
	"context"
	"errors"
	"os"
	"path/filepath"
	"testing"

	"github.com/go-logr/logr"
	"github.com/go-logr/logr/testr"
	"github.com/stretchr/testify/require"

	"github.com/ai-dynamo/snapshot/agent/pkg/types"
	"github.com/ai-dynamo/snapshot/api/compat"
)

// installFakeMIGListing stubs MIG slice discovery for pid 42 with slices/err.
func installFakeMIGListing(t *testing.T, slices []string, retErr error) {
	t.Helper()
	orig := discoverMIGSlicesFn
	discoverMIGSlicesFn = func(_ context.Context, hostProc string, pid int) ([]string, error) {
		if pid != 42 || hostProc == "" {
			t.Fatalf("unexpected DiscoverMIGSlices(%q, %d)", hostProc, pid)
		}
		return slices, retErr
	}
	t.Cleanup(func() { discoverMIGSlicesFn = orig })
}

func TestRefuseMIGCapture(t *testing.T) {
	tests := []struct {
		name   string
		slices []string
		err    error
		want   string
	}{
		{
			name:   "a slice is refused",
			slices: []string{"1g.5gb MIG-a", "1g.5gb MIG-b"},
			want:   "refused as incompatible: mig-slice: the container holds MIG slice 1g.5gb MIG-a, 1g.5gb MIG-b, and Snapshot supports whole GPUs only",
		},
		{name: "a whole GPU is captured"},
		{name: "slices that cannot be listed are captured", err: errors.New("host nvidia-smi failed")},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			installFakeMIGListing(t, tc.slices, tc.err)
			err := refuseMIGCapture(context.Background(), logr.Discard(), 42)
			if tc.want == "" {
				require.NoError(t, err)
				return
			}
			require.EqualError(t, err, tc.want)
		})
	}
}

func TestRefuseMIGRestore(t *testing.T) {
	tests := []struct {
		name   string
		slices []string
		err    error
		skip   bool
		want   string
	}{
		{
			name:   "a slice is refused at the inspect gate",
			slices: []string{"1g.5gb MIG-a"},
			want:   "restore refused as incompatible: mig-slice: source whole GPU, target MIG slice 1g.5gb MIG-a",
		},
		{name: "a whole GPU is admitted"},
		{name: "slices that cannot be listed are admitted", err: errors.New("host nvidia-smi failed")},
		{name: "a skipped check admits a slice", slices: []string{"1g.5gb MIG-a"}, skip: true},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			installFakeMIGListing(t, tc.slices, tc.err)
			err := refuseMIGRestore(context.Background(), testr.New(t), 42, tc.skip)
			if tc.want == "" {
				if err != nil {
					t.Fatalf("refuseMIGRestore() = %v, want nil", err)
				}
				return
			}
			var incompatible *compat.IncompatibleError
			if !errors.As(err, &incompatible) || incompatible.Gate != compat.GateInspect {
				t.Fatalf("refuseMIGRestore() = %v, want an inspect gate refusal", err)
			}
			if err.Error() != tc.want {
				t.Fatalf("refuseMIGRestore() = %q, want %q", err, tc.want)
			}
		})
	}
}

func TestParseCPUInfoFeaturesAndReadHostCPUFeatures(t *testing.T) {
	origCPUInfo := hostCPUInfoPath
	t.Cleanup(func() { hostCPUInfoPath = origCPUInfo })

	x86Data := []byte("processor\t: 0\nvendor_id\t: GenuineIntel\nflags\t\t: fpu sse4_2 avx avx2 avx512f avx512_vnni\n\nprocessor\t: 1\nflags\t\t: fpu sse4_2 avx avx2 avx512f avx512_vnni\n")
	require.Equal(t, []string{"avx", "avx2", "avx512_vnni", "avx512f", "fpu", "sse4_2"}, ParseCPUInfoFeatures(x86Data))

	armData := []byte("processor\t: 0\nBogoMIPS\t: 2000.00\nFeatures\t: fp asimd evtstrm aes pmull sha1 sha2 crc32 atomics sve sve2\n")
	require.Equal(t, []string{"aes", "asimd", "atomics", "crc32", "evtstrm", "fp", "pmull", "sha1", "sha2", "sve", "sve2"}, ParseCPUInfoFeatures(armData))

	require.Nil(t, ParseCPUInfoFeatures([]byte("processor\t: 0\nmodel name\t: Unknown\n")))

	hostCPUInfoPath = filepath.Join(t.TempDir(), "missing-cpuinfo")
	require.Nil(t, ReadHostCPUFeatures())
}

func TestInspectCompatibilityCPUFeaturesAndIsHardwareIncompatible(t *testing.T) {
	origCPUInfo := hostCPUInfoPath
	t.Cleanup(func() { hostCPUInfoPath = origCPUInfo })

	cpuInfoFile := filepath.Join(t.TempDir(), "cpuinfo")
	require.NoError(t, os.WriteFile(cpuInfoFile, []byte("processor\t: 0\nflags\t\t: fpu sse4_2 avx avx2 fma\n"), 0o600))
	hostCPUInfoPath = cpuInfoFile

	newManifestWithFeatures := func(features []string) *types.CheckpointManifest {
		return types.NewCheckpointManifest(
			"content-uid",
			"main",
			types.CRIUDumpManifest{},
			types.NewSourcePodManifest("cid", 10, "node-a", "pod-a", "default", "10.0.0.1", nil),
			types.OverlayManifest{},
			types.NewHostManifest("6.8.0").WithCPUFeatures(features),
		)
	}

	t.Run("missing target ISA extension refuses restore and marks hardware incompatible", func(t *testing.T) {
		m := newManifestWithFeatures([]string{"avx", "avx2", "avx512f", "avx512_vnni"})
		err := inspectCompatibility(testr.New(t), m, compat.GPUInfo{}, nil, t.TempDir(), "", false)
		require.Error(t, err)
		require.True(t, IsHardwareIncompatible(err))
		require.ErrorContains(t, err, "cpu-features: source avx512_vnni,avx512f, target missing")
	})

	t.Run("superset target CPU and volatile source flags pass", func(t *testing.T) {
		m := newManifestWithFeatures([]string{"avx", "avx2", "hypervisor", "constant_tsc", "sme"})
		err := inspectCompatibility(testr.New(t), m, compat.GPUInfo{}, nil, t.TempDir(), "", false)
		require.NoError(t, err)
	})

	t.Run("non-hardware mount mismatch is not marked hardware incompatible", func(t *testing.T) {
		m := newManifestWithFeatures([]string{"avx", "avx2"})
		m.CRIUDump.ExtMnt = map[string]string{"/missing-volume": "/missing-volume"}
		err := inspectCompatibility(testr.New(t), m, compat.GPUInfo{}, nil, t.TempDir(), "", false)
		require.Error(t, err)
		require.False(t, IsHardwareIncompatible(err))
	})
}
