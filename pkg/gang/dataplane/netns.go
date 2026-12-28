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

package dataplane

import (
	"fmt"
	"os"
	"path/filepath"
	"runtime"
	"strings"
	"sync"

	"golang.org/x/sys/unix"
)

const (
	hostNetNSPath       = "/proc/1/ns/net"
	sysctlTCPRetries2   = "/proc/sys/net/ipv4/tcp_retries2"
	sysctlTCPRTOMaxMS   = "/proc/sys/net/ipv4/tcp_rto_max_ms"
	sysctlTCPMTUProbing = "/proc/sys/net/ipv4/tcp_mtu_probing"
	targetTCPRetries2   = "255"
	targetTCPRTOMaxMS   = "5000"
	targetTCPMTUProbing = "0"
	defaultHostProcDir  = "/proc"
)

// NetNS holds a pinned file descriptor to a Pod network namespace.
type NetNS struct {
	mu    sync.RWMutex
	fd    int
	dev   uint64
	ino   uint64
	label string
}

// OpenPodNetNS pins a Pod network namespace at netnsPath (or /proc/<pausePID>/ns/net when empty),
// verifies its inode matches pausePID's network namespace (when pausePID > 0), and refuses the host netns.
func OpenPodNetNS(netnsPath string, pausePID int) (*NetNS, error) {
	return openPodNetNSWithHost(netnsPath, pausePID, defaultHostProcDir, hostNetNSPath)
}

// OpenPodNetNSWithHost matches OpenPodNetNS using explicit procRoot and hostPath
// anchors (used by callers running with non-default procfs mounts or in tests).
func OpenPodNetNSWithHost(netnsPath string, pausePID int, procRoot, hostPath string) (*NetNS, error) {
	return openPodNetNSWithHost(netnsPath, pausePID, procRoot, hostPath)
}

func openPodNetNSWithHost(netnsPath string, pausePID int, procRoot, hostPath string) (*NetNS, error) {
	target := strings.TrimSpace(netnsPath)
	if target == "" {
		if pausePID <= 0 {
			return nil, fmt.Errorf("open pod netns: empty path and invalid pause pid %d", pausePID)
		}
		target = filepath.Join(procRoot, fmt.Sprintf("%d", pausePID), "ns", "net")
	}

	var hostSt unix.Stat_t
	if err := unix.Stat(hostPath, &hostSt); err != nil {
		return nil, fmt.Errorf("stat host netns %s: %w", hostPath, err)
	}

	fd, err := unix.Open(target, unix.O_RDONLY|unix.O_CLOEXEC, 0)
	if err != nil {
		return nil, fmt.Errorf("open netns %s: %w", target, err)
	}
	var st unix.Stat_t
	if err := unix.Fstat(fd, &st); err != nil {
		_ = unix.Close(fd)
		return nil, fmt.Errorf("fstat netns %s: %w", target, err)
	}
	if st.Dev == hostSt.Dev && st.Ino == hostSt.Ino {
		_ = unix.Close(fd)
		return nil, fmt.Errorf("refusing to operate on host network namespace (%s)", target)
	}

	if pausePID > 0 {
		pidPath := filepath.Join(procRoot, fmt.Sprintf("%d", pausePID), "ns", "net")
		var pidSt unix.Stat_t
		if err := unix.Stat(pidPath, &pidSt); err != nil {
			_ = unix.Close(fd)
			return nil, fmt.Errorf("stat pause pid %d netns: %w", pausePID, err)
		}
		if pidSt.Dev != st.Dev || pidSt.Ino != st.Ino {
			_ = unix.Close(fd)
			return nil, fmt.Errorf("netns inode mismatch between %s (%d:%d) and pause pid %d (%d:%d)", target, st.Dev, st.Ino, pausePID, pidSt.Dev, pidSt.Ino)
		}
	}

	return &NetNS{
		fd:    fd,
		dev:   st.Dev,
		ino:   st.Ino,
		label: target,
	}, nil
}

// FD returns the raw network namespace file descriptor.
func (n *NetNS) FD() int {
	if n == nil {
		return -1
	}
	n.mu.RLock()
	defer n.mu.RUnlock()
	return n.fd
}

// Inode returns the (dev, ino) identity of the pinned network namespace.
func (n *NetNS) Inode() (uint64, uint64) {
	if n == nil {
		return 0, 0
	}
	return n.dev, n.ino
}

// Close releases the pinned file descriptor.
func (n *NetNS) Close() error {
	if n == nil {
		return nil
	}
	n.mu.Lock()
	defer n.mu.Unlock()
	if n.fd < 0 {
		return nil
	}
	fd := n.fd
	n.fd = -1
	return unix.Close(fd)
}

// WithNetNS runs fn inside ns on a locked OS thread and restores the caller's original netns afterward.
// If restoring the original netns fails, the OS thread remains locked so the Go runtime terminates it
// rather than reusing a tainted thread.
func WithNetNS(ns *NetNS, fn func() error) error {
	return withNetNS(ns, fn, unix.Setns, runtime.LockOSThread, runtime.UnlockOSThread)
}

func withNetNS(
	ns *NetNS,
	fn func() error,
	setns func(fd int, nstype int) error,
	lockThread func(),
	unlockThread func(),
) (retErr error) {
	if ns == nil || ns.FD() < 0 {
		return fmt.Errorf("with netns: closed or nil netns")
	}
	lockThread()
	keepLocked := false
	defer func() {
		if !keepLocked {
			unlockThread()
		}
	}()

	origPath := fmt.Sprintf("/proc/self/task/%d/ns/net", unix.Gettid())
	origFD, err := unix.Open(origPath, unix.O_RDONLY|unix.O_CLOEXEC, 0)
	if err != nil {
		return fmt.Errorf("open thread netns %s: %w", origPath, err)
	}
	defer func() {
		_ = unix.Close(origFD)
	}()

	ns.mu.RLock()
	if ns.fd < 0 {
		ns.mu.RUnlock()
		return fmt.Errorf("with netns: closed or nil netns")
	}
	setErr := setns(ns.fd, unix.CLONE_NEWNET)
	ns.mu.RUnlock()
	if setErr != nil {
		return fmt.Errorf("setns into %s: %w", ns.label, setErr)
	}
	keepLocked = true
	defer func() {
		if err := setns(origFD, unix.CLONE_NEWNET); err != nil {
			if retErr != nil {
				retErr = fmt.Errorf("%w (and failed to restore original netns: %v)", retErr, err)
			} else {
				retErr = fmt.Errorf("restore original netns: %w", err)
			}
			return
		}
		keepLocked = false
	}()

	return fn()
}

// ApplyTCPSysctls sets net.ipv4.tcp_retries2=255 and net.ipv4.tcp_rto_max_ms=5000 atomically
// inside the Pod netns (both applied, or neither modified). It returns rtoCapSupported=false
// without error when the running kernel does not expose tcp_rto_max_ms.
func ApplyTCPSysctls(ns *NetNS) (rtoCapSupported bool, err error) {
	err = WithNetNS(ns, func() error {
		rtoCapSupported, err = applyTCPSysctlsAt(sysctlTCPRetries2, sysctlTCPRTOMaxMS)
		return err
	})
	return rtoCapSupported, err
}

func applyTCPSysctlsAt(retriesPath, rtoMaxPath string) (bool, error) {
	origRTOBytes, err := os.ReadFile(rtoMaxPath)
	if err != nil {
		if os.IsNotExist(err) {
			return false, nil
		}
		return false, fmt.Errorf("read %s: %w", rtoMaxPath, err)
	}
	origRetriesBytes, err := os.ReadFile(retriesPath)
	if err != nil {
		return false, fmt.Errorf("read %s: %w", retriesPath, err)
	}
	origRTO := strings.TrimSpace(string(origRTOBytes))
	origRetries := strings.TrimSpace(string(origRetriesBytes))

	if origRetries != targetTCPRetries2 {
		if err := os.WriteFile(retriesPath, []byte(targetTCPRetries2), 0o644); err != nil {
			return false, fmt.Errorf("write %s=%s: %w", retriesPath, targetTCPRetries2, err)
		}
	}
	if origRTO != targetTCPRTOMaxMS {
		if err := os.WriteFile(rtoMaxPath, []byte(targetTCPRTOMaxMS), 0o644); err != nil {
			if origRetries != targetTCPRetries2 {
				_ = os.WriteFile(retriesPath, []byte(origRetries), 0o644)
			}
			return false, fmt.Errorf("write %s=%s: %w", rtoMaxPath, targetTCPRTOMaxMS, err)
		}
	}
	return true, nil
}

// DisableTCPMTUProbing sets net.ipv4.tcp_mtu_probing=0 inside the Pod netns so multi-second M1
// held_v drops do not trigger Linux TCP blackhole detection and halve survivor socket MSS.
// It returns supported=false without error when the running kernel does not expose the sysctl.
func DisableTCPMTUProbing(ns *NetNS) (supported bool, err error) {
	err = WithNetNS(ns, func() error {
		supported, err = disableTCPMTUProbingAt(sysctlTCPMTUProbing)
		return err
	})
	return supported, err
}

func disableTCPMTUProbingAt(path string) (bool, error) {
	origBytes, err := os.ReadFile(path)
	if err != nil {
		if os.IsNotExist(err) {
			return false, nil
		}
		return false, fmt.Errorf("read %s: %w", path, err)
	}
	if strings.TrimSpace(string(origBytes)) != targetTCPMTUProbing {
		if err := os.WriteFile(path, []byte(targetTCPMTUProbing), 0o644); err != nil {
			return false, fmt.Errorf("write %s=%s: %w", path, targetTCPMTUProbing, err)
		}
	}
	return true, nil
}
