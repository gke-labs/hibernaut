// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// Modifications Copyright 2026 Google LLC
// SPDX-License-Identifier: Apache-2.0

package criu

import (
	"errors"
	"fmt"
	"io"
	"net/netip"
	"os"
	"strings"
	"sync"

	"github.com/go-logr/logr"
	"golang.org/x/sys/unix"

	"github.com/ai-dynamo/snapshot/agent/pkg/types"
	"github.com/ai-dynamo/snapshot/api/compat"
)

const (
	// InetRemapEnvVar points the CRIU INET remap plugin at the restore-time IP map.
	InetRemapEnvVar = "SNAPSHOT_CRIU_INET_REMAP_FILE"

	// CheckPodIPStack identifies a pod IP address-family mismatch between the
	// checkpoint manifest and the restore target pod.
	CheckPodIPStack = compat.Check("pod-ip-stack")

	requiredMemfdSeals = unix.F_SEAL_SEAL | unix.F_SEAL_SHRINK | unix.F_SEAL_GROW | unix.F_SEAL_WRITE
)

var (
	inetRemapMu          sync.Mutex
	activeInetRemapMemfd *os.File
)

func createSealedConfigMemfd(name, content string) (*os.File, error) {
	fd, err := unix.MemfdCreate(name, unix.MFD_CLOEXEC|unix.MFD_ALLOW_SEALING)
	if err != nil {
		return nil, fmt.Errorf("memfd_create(%s): %w", name, err)
	}
	f := os.NewFile(uintptr(fd), name)
	if _, err := f.WriteString(content); err != nil {
		_ = f.Close()
		return nil, fmt.Errorf("write memfd %s: %w", name, err)
	}
	if _, err := unix.Seek(int(f.Fd()), 0, io.SeekStart); err != nil {
		_ = f.Close()
		return nil, fmt.Errorf("rewind memfd %s: %w", name, err)
	}
	if _, err := unix.FcntlInt(f.Fd(), unix.F_ADD_SEALS, requiredMemfdSeals); err != nil {
		_ = f.Close()
		return nil, fmt.Errorf("seal memfd %s: %w", name, err)
	}
	return f, nil
}

func currentInetRemapMemfd() *os.File {
	inetRemapMu.Lock()
	defer inetRemapMu.Unlock()
	return activeInetRemapMemfd
}

// ConfigureInetRemap creates a sealed memfd containing the CRIU plugin manifest
// for pod IP changes instead of writing a file into container-writable /var/criu-work.
func ConfigureInetRemap(
	m *types.CheckpointManifest,
	targetPodIP string,
	log logr.Logger,
) error {
	return ConfigureInetRemapForIPs(m, targetPodIP, nil, log)
}

// CheckInetRemapCompatibility checks whether targetPodIP/targetPodIPs satisfy
// every IP address family recorded in m when TcpEstablished is enabled. When
// TcpEstablished is false or either side has no IPs (such as during PodPending
// pre-stage), it returns nil. On address-family mismatch it returns a typed
// *compat.IncompatibleError tagged with gate.
func CheckInetRemapCompatibility(
	gate compat.Gate,
	m *types.CheckpointManifest,
	targetPodIP string,
	targetPodIPs []string,
) error {
	_, _, err := resolveInetRemapFamilies(gate, m, targetPodIP, targetPodIPs)
	return err
}

func resolveInetRemapFamilies(
	gate compat.Gate,
	m *types.CheckpointManifest,
	targetPodIP string,
	targetPodIPs []string,
) (podIPFamilies, podIPFamilies, error) {
	if m == nil || !m.CRIUDump.CRIU.TcpEstablished {
		return podIPFamilies{}, podIPFamilies{}, nil
	}
	src, err := parsePodIPFamilies(m.K8s.PodIP, m.K8s.PodIPs, "source pod IP in checkpoint manifest")
	if err != nil {
		return podIPFamilies{}, podIPFamilies{}, err
	}
	dst, err := parsePodIPFamilies(targetPodIP, targetPodIPs, "target pod IP")
	if err != nil {
		return podIPFamilies{}, podIPFamilies{}, err
	}
	if src.count() == 0 || dst.count() == 0 {
		return src, dst, nil
	}
	if (src.v4.IsValid() && !dst.v4.IsValid()) || (src.v6.IsValid() && !dst.v6.IsValid()) {
		return podIPFamilies{}, podIPFamilies{}, compat.NewIncompatibleError(gate, []compat.Mismatch{{
			Check:  CheckPodIPStack,
			Source: src.describe(),
			Target: dst.describe(),
		}})
	}
	return src, dst, nil
}

// ConfigureInetRemapForIPs creates a sealed memfd pairing source and target pod IPs
// by address family (IPv4 to IPv4, IPv6 to IPv6) with IPv4-mapped IPv6 normalized to IPv4.
// When targetPodIPs (or manifest.K8s.PodIPs) has no non-empty entries, it falls back to
// the single primary pod IP for backward compatibility with older manifests and callers.
func ConfigureInetRemapForIPs(
	m *types.CheckpointManifest,
	targetPodIP string,
	targetPodIPs []string,
	log logr.Logger,
) error {
	if err := os.Unsetenv(InetRemapEnvVar); err != nil {
		return fmt.Errorf("failed to clear %s: %w", InetRemapEnvVar, err)
	}

	clearPrevMemfd := func() {
		inetRemapMu.Lock()
		prev := activeInetRemapMemfd
		activeInetRemapMemfd = nil
		inetRemapMu.Unlock()
		if prev != nil {
			_ = prev.Close()
		}
	}

	if !m.CRIUDump.CRIU.TcpEstablished {
		clearPrevMemfd()
		log.V(1).Info("Skipping CRIU INET socket remap: tcpEstablished is disabled")
		return nil
	}

	src, dst, err := resolveInetRemapFamilies(compat.GateInspect, m, targetPodIP, targetPodIPs)
	if err != nil {
		clearPrevMemfd()
		return err
	}
	if src.count() == 0 || dst.count() == 0 {
		clearPrevMemfd()
		log.V(1).Info("Skipping CRIU INET socket remap",
			"source_pod_ip_present", src.count() > 0,
			"target_pod_ip_present", dst.count() > 0,
		)
		return nil
	}

	var mappings []string
	if src.v4.IsValid() && src.v4 != dst.v4 {
		mappings = append(mappings, fmt.Sprintf("%s %s", src.v4.String(), dst.v4.String()))
	}
	if src.v6.IsValid() && src.v6 != dst.v6 {
		mappings = append(mappings, fmt.Sprintf("%s %s", src.v6.String(), dst.v6.String()))
	}
	if len(mappings) == 0 {
		clearPrevMemfd()
		log.V(1).Info("Skipping CRIU INET socket remap: pod IP unchanged", "pod_ips", src.describe())
		return nil
	}
	if strings.TrimSpace(m.CRIUDump.CRIU.LibDir) == "" && strings.TrimSpace(os.Getenv("CRIU_LIBS_DIR")) == "" {
		clearPrevMemfd()
		return fmt.Errorf("CRIU INET socket remap requires criu.libDir or CRIU_LIBS_DIR so CRIU can load the Snapshot CRIU plugin")
	}

	content := "# generated by Snapshot\n" + strings.Join(mappings, "\n") + "\n"
	remapMemfd, err := createSealedConfigMemfd("snapshot-inet-remap", content)
	if err != nil {
		clearPrevMemfd()
		return fmt.Errorf("failed to create sealed CRIU INET remap memfd: %w", err)
	}

	inetRemapMu.Lock()
	prev := activeInetRemapMemfd
	activeInetRemapMemfd = remapMemfd
	inetRemapMu.Unlock()
	if prev != nil {
		_ = prev.Close()
	}

	remapPath := fmt.Sprintf("/proc/self/fd/%d", remapMemfd.Fd())
	if err := os.Setenv(InetRemapEnvVar, remapPath); err != nil {
		clearPrevMemfd()
		return fmt.Errorf("failed to set %s: %w", InetRemapEnvVar, err)
	}

	log.Info("Configured CRIU INET socket remap via sealed memfd",
		"source_pod_ips", src.describe(),
		"target_pod_ips", dst.describe(),
		"mapping_count", len(mappings),
		"remap_fd", remapPath,
	)
	return nil
}

type podIPFamilies struct {
	v4 netip.Addr
	v6 netip.Addr
}

func (f podIPFamilies) count() int {
	n := 0
	if f.v4.IsValid() {
		n++
	}
	if f.v6.IsValid() {
		n++
	}
	return n
}

func (f podIPFamilies) describe() string {
	var parts []string
	if f.v4.IsValid() {
		parts = append(parts, f.v4.String())
	}
	if f.v6.IsValid() {
		parts = append(parts, f.v6.String())
	}
	return strings.Join(parts, ",")
}

func parsePodIPFamilies(primary string, list []string, role string) (podIPFamilies, error) {
	var rawIPs []string
	for _, item := range list {
		if trimmed := strings.TrimSpace(item); trimmed != "" {
			rawIPs = append(rawIPs, trimmed)
		}
	}
	if len(rawIPs) == 0 {
		if trimmed := strings.TrimSpace(primary); trimmed != "" {
			rawIPs = append(rawIPs, trimmed)
		}
	}

	var out podIPFamilies
	for _, raw := range rawIPs {
		addr, err := netip.ParseAddr(raw)
		if err != nil {
			return podIPFamilies{}, fmt.Errorf("invalid %s %q: %w", role, raw, err)
		}
		if addr.Zone() != "" {
			return podIPFamilies{}, fmt.Errorf("invalid %s %q: scoped zone identifier is not supported", role, raw)
		}
		addr = addr.Unmap()
		if addr.Is4() {
			if out.v4.IsValid() && out.v4 != addr {
				return podIPFamilies{}, fmt.Errorf("invalid %s list: multiple distinct IPv4 addresses (%q and %q)", role, out.v4.String(), addr.String())
			}
			out.v4 = addr
			continue
		}
		if out.v6.IsValid() && out.v6 != addr {
			return podIPFamilies{}, fmt.Errorf("invalid %s list: multiple distinct IPv6 addresses (%q and %q)", role, out.v6.String(), addr.String())
		}
		out.v6 = addr
	}
	return out, nil
}

// CleanupInetRemap closes any sealed INET remap memfd, removes any legacy
// non-FD path without following symlinks, and clears InetRemapEnvVar.
func CleanupInetRemap() error {
	remapPath := strings.TrimSpace(os.Getenv(InetRemapEnvVar))
	unsetErr := os.Unsetenv(InetRemapEnvVar)

	inetRemapMu.Lock()
	memfd := activeInetRemapMemfd
	activeInetRemapMemfd = nil
	inetRemapMu.Unlock()

	var closeErr error
	if memfd != nil {
		if err := memfd.Close(); err != nil && !errors.Is(err, os.ErrClosed) {
			closeErr = fmt.Errorf("close CRIU INET remap memfd: %w", err)
		}
	}

	var removeErr error
	if remapPath != "" && !strings.HasPrefix(remapPath, "/proc/self/fd/") && !strings.HasPrefix(remapPath, "/dev/fd/") {
		if err := os.Remove(remapPath); err != nil && !errors.Is(err, os.ErrNotExist) {
			removeErr = fmt.Errorf("remove CRIU INET remap file %s: %w", remapPath, err)
		}
	}
	return errors.Join(closeErr, removeErr, unsetErr)
}
