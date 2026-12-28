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
	"context"
	"encoding/binary"
	"errors"
	"fmt"
	"net/netip"
	"os"
	"time"

	"golang.org/x/sys/unix"

	"github.com/gke-labs/hibernaut/pkg/gang"
)

const (
	defaultCiliumCTMapPath  = "/sys/fs/bpf/tc/globals/cilium_ct4_global"
	hostProcCiliumCTMapPath = "/host/proc/1/root/sys/fs/bpf/tc/globals/cilium_ct4_global"
	defaultPrimerStallWait  = 2 * time.Second
	defaultPrimerFailWait   = 10 * time.Second
	primerPollInterval      = 200 * time.Millisecond
	primerMaxSendAttempts   = 3
)

// ErrMidstreamBlocked is returned when a restored VIP TCP socket stays stalled after reactive priming.
var ErrMidstreamBlocked = errors.New("restored VIP TCP socket remained stalled after reactive bare SYN prime")

// DetectCilium reports whether the host runs Cilium eBPF conntrack (Dataplane V2).
func DetectCilium() bool {
	return detectCiliumAt(defaultCiliumCTMapPath, hostProcCiliumCTMapPath)
}

func detectCiliumAt(paths ...string) bool {
	for _, path := range paths {
		if _, err := os.Stat(path); err == nil {
			return true
		}
	}
	return false
}

// BuildBareSYN crafts a minimal 40-byte IPv4 TCP SYN packet with valid IPv4 header and TCP checksums.
func BuildBareSYN(srcIP, dstIP netip.Addr, srcPort, dstPort uint16, seq uint32) ([]byte, error) {
	if !srcIP.IsValid() || !srcIP.Is4() || !dstIP.IsValid() || !dstIP.Is4() {
		return nil, fmt.Errorf("build bare SYN: require IPv4 addresses (got %v -> %v)", srcIP, dstIP)
	}
	pkt := make([]byte, 40)
	s4 := srcIP.As4()
	d4 := dstIP.As4()

	// IPv4 header (20 bytes).
	pkt[0] = 0x45
	binary.BigEndian.PutUint16(pkt[2:4], 40)
	pkt[8] = 64
	pkt[9] = unix.IPPROTO_TCP
	copy(pkt[12:16], s4[:])
	copy(pkt[16:20], d4[:])
	binary.BigEndian.PutUint16(pkt[10:12], inetChecksum(pkt[:20]))

	// TCP header (20 bytes).
	tcp := pkt[20:40]
	binary.BigEndian.PutUint16(tcp[0:2], srcPort)
	binary.BigEndian.PutUint16(tcp[2:4], dstPort)
	binary.BigEndian.PutUint32(tcp[4:8], seq)
	tcp[12] = 0x50 // data offset 5 (20 bytes)
	tcp[13] = tcpFlagSYN
	binary.BigEndian.PutUint16(tcp[14:16], 1024)
	binary.BigEndian.PutUint16(tcp[16:18], tcpChecksum(s4, d4, tcp))

	return pkt, nil
}

func inetChecksum(b []byte) uint16 {
	var sum uint32
	for i := 0; i+1 < len(b); i += 2 {
		sum += uint32(binary.BigEndian.Uint16(b[i : i+2]))
	}
	if len(b)%2 == 1 {
		sum += uint32(b[len(b)-1]) << 8
	}
	for sum>>16 != 0 {
		sum = (sum & 0xffff) + (sum >> 16)
	}
	return ^uint16(sum)
}

func tcpChecksum(src, dst [4]byte, tcp []byte) uint16 {
	pseudo := make([]byte, 12+len(tcp))
	copy(pseudo[0:4], src[:])
	copy(pseudo[4:8], dst[:])
	pseudo[9] = unix.IPPROTO_TCP
	binary.BigEndian.PutUint16(pseudo[10:12], uint16(len(tcp)))
	copy(pseudo[12:], tcp)
	return inetChecksum(pseudo)
}

// SendBareSYN emits one marked raw IPv4 TCP SYN using the real wire tuple inside ns.
// SO_MARK is set to gang.PrimerMark so the Pod output raw chain accepts it untouched.
func SendBareSYN(ns *NetNS, srcPodIP, dstPodIP netip.Addr, srcPort, dstPort uint16) error {
	pkt, err := BuildBareSYN(srcPodIP, dstPodIP, srcPort, dstPort, 0)
	if err != nil {
		return err
	}
	return WithNetNS(ns, func() error {
		fd, err := unix.Socket(unix.AF_INET, unix.SOCK_RAW|unix.SOCK_CLOEXEC, unix.IPPROTO_RAW)
		if err != nil {
			return fmt.Errorf("open raw socket for primer: %w", err)
		}
		defer func() {
			_ = unix.Close(fd)
		}()
		if err := unix.SetsockoptInt(fd, unix.IPPROTO_IP, unix.IP_HDRINCL, 1); err != nil {
			return fmt.Errorf("set IP_HDRINCL: %w", err)
		}
		if err := unix.SetsockoptInt(fd, unix.SOL_SOCKET, unix.SO_MARK, int(gang.PrimerMark)); err != nil {
			return fmt.Errorf("set SO_MARK: %w", err)
		}
		dst := &unix.SockaddrInet4{Port: 0, Addr: dstPodIP.As4()}
		if err := unix.Sendto(fd, pkt, 0, dst); err != nil {
			return fmt.Errorf("send bare SYN %s:%d -> %s:%d: %w", srcPodIP, srcPort, dstPodIP, dstPort, err)
		}
		return nil
	})
}

type sockKey struct {
	dstIP   netip.Addr
	srcPort uint16
	dstPort uint16
}

type stallTracker struct {
	lastBytesAcked uint64
	since          time.Time
	primedAt       time.Time
	primeAttempts  int
	lastSendErr    error
}

// MonitorAndPrime watches locally discovered preserved VIP sockets after gate open.
// Only callers with mode == gang.PrimerAuto and Cilium detected should invoke it.
// On entry it sends one initial bare SYN per discovered VIP socket so datapath entries exist
// immediately. Afterward, once isRunning reports true (or immediately when nil), if a socket
// holds unacked segments without advancing tcpi_bytes_acked for 2 s, one reactive bare SYN is
// sent using the mapped wire tuple. If it stays stalled for 10 s after that reactive prime,
// ErrMidstreamBlocked is returned.
func MonitorAndPrime(
	ctx context.Context,
	ns *NetNS,
	selfVIP netip.Addr,
	selfPodIP netip.Addr,
	vipToPod map[netip.Addr]netip.Addr,
	isRunning func() bool,
	onPrimed func(dstPod netip.Addr, srcPort, dstPort uint16),
) error {
	if len(vipToPod) == 0 {
		return nil
	}
	peerSet := make(map[netip.Addr]struct{}, len(vipToPod))
	for v := range vipToPod {
		peerSet[v] = struct{}{}
	}
	listFn := func() ([]TCPSocket, error) {
		return ListVIPSockets(ns, selfVIP, peerSet)
	}
	sendFn := func(srcPod, dstPod netip.Addr, srcPort, dstPort uint16) error {
		return SendBareSYN(ns, srcPod, dstPod, srcPort, dstPort)
	}
	return monitorAndPrimeLoop(ctx, listFn, sendFn, selfVIP, selfPodIP, vipToPod, defaultPrimerStallWait, defaultPrimerFailWait, primerPollInterval, time.Now, isRunning, onPrimed)
}

func monitorAndPrimeLoop(
	ctx context.Context,
	listFn func() ([]TCPSocket, error),
	sendFn func(srcPod, dstPod netip.Addr, srcPort, dstPort uint16) error,
	selfVIP netip.Addr,
	selfPodIP netip.Addr,
	vipToPod map[netip.Addr]netip.Addr,
	stallWait time.Duration,
	failWait time.Duration,
	pollInterval time.Duration,
	nowFn func() time.Time,
	isRunning func() bool,
	onPrimed func(dstPod netip.Addr, srcPort, dstPort uint16),
) error {
	tracked := make(map[sockKey]*stallTracker)
	initialPending := make(map[sockKey]int)
	initialPrimeSeeded := false
	var listErrSince time.Time
	listErrBudget := stallWait + failWait
	ticker := time.NewTicker(pollInterval)
	defer ticker.Stop()

	for {
		if ctx.Err() != nil {
			return nil
		}
		socks, err := listFn()
		if err != nil {
			if ctx.Err() != nil {
				return nil
			}
			now := nowFn()
			if listErrSince.IsZero() {
				listErrSince = now
			}
			if now.Sub(listErrSince) >= listErrBudget {
				return fmt.Errorf("list VIP sockets for conntrack primer failed persistently: %w", err)
			}
			select {
			case <-ctx.Done():
				return nil
			case <-ticker.C:
			}
			continue
		}
		listErrSince = time.Time{}
		now := nowFn()
		if !initialPrimeSeeded {
			initialPrimeSeeded = true
			for _, s := range socks {
				if _, mapped := vipToPod[s.DstIP]; !mapped {
					continue
				}
				k := sockKey{dstIP: s.DstIP, srcPort: s.SrcPort, dstPort: s.DstPort}
				initialPending[k] = 0
			}
		}
		if len(initialPending) > 0 {
			for _, s := range socks {
				k := sockKey{dstIP: s.DstIP, srcPort: s.SrcPort, dstPort: s.DstPort}
				attempts, pending := initialPending[k]
				if !pending {
					continue
				}
				dstPod, mapped := vipToPod[s.DstIP]
				if !mapped {
					delete(initialPending, k)
					continue
				}
				if sendErr := sendFn(selfPodIP, dstPod, s.SrcPort, s.DstPort); sendErr != nil {
					if ctx.Err() != nil {
						return nil
					}
					attempts++
					if attempts >= primerMaxSendAttempts {
						delete(initialPending, k)
					} else {
						initialPending[k] = attempts
					}
					continue
				}
				delete(initialPending, k)
				if onPrimed != nil {
					onPrimed(dstPod, s.SrcPort, s.DstPort)
				}
			}
		}
		seen := make(map[sockKey]struct{}, len(socks))
		for _, s := range socks {
			k := sockKey{dstIP: s.DstIP, srcPort: s.SrcPort, dstPort: s.DstPort}
			seen[k] = struct{}{}
			if s.Unacked == 0 {
				delete(tracked, k)
				continue
			}
			st, ok := tracked[k]
			if !ok || s.BytesAcked != st.lastBytesAcked {
				tracked[k] = &stallTracker{lastBytesAcked: s.BytesAcked, since: now}
				continue
			}
			if isRunning != nil && !isRunning() {
				st.since = now
				st.primedAt = time.Time{}
				st.primeAttempts = 0
				st.lastSendErr = nil
				continue
			}
			if st.primedAt.IsZero() && now.Sub(st.since) >= stallWait {
				dstPod, mapped := vipToPod[s.DstIP]
				if mapped {
					if st.primeAttempts < primerMaxSendAttempts {
						st.primeAttempts++
						if sendErr := sendFn(selfPodIP, dstPod, s.SrcPort, s.DstPort); sendErr != nil {
							if ctx.Err() != nil {
								return nil
							}
							st.lastSendErr = sendErr
						} else {
							st.primedAt = now
							st.lastSendErr = nil
							if onPrimed != nil {
								onPrimed(dstPod, s.SrcPort, s.DstPort)
							}
						}
					}
					if st.primedAt.IsZero() && now.Sub(st.since) >= stallWait+failWait {
						if st.lastSendErr != nil {
							return fmt.Errorf("%w: %s:%d -> %s:%d (unacked=%d bytes_acked=%d, last prime error: %w)",
								ErrMidstreamBlocked, selfVIP, s.SrcPort, s.DstIP, s.DstPort, s.Unacked, s.BytesAcked, st.lastSendErr)
						}
						return fmt.Errorf("%w: %s:%d -> %s:%d (unacked=%d bytes_acked=%d)",
							ErrMidstreamBlocked, selfVIP, s.SrcPort, s.DstIP, s.DstPort, s.Unacked, s.BytesAcked)
					}
				}
			} else if !st.primedAt.IsZero() && now.Sub(st.primedAt) >= failWait {
				return fmt.Errorf("%w: %s:%d -> %s:%d (unacked=%d bytes_acked=%d)", ErrMidstreamBlocked, selfVIP, s.SrcPort, s.DstIP, s.DstPort, s.Unacked, s.BytesAcked)
			}
		}
		for k := range tracked {
			if _, ok := seen[k]; !ok {
				delete(tracked, k)
			}
		}
		for k := range initialPending {
			if _, ok := seen[k]; !ok {
				delete(initialPending, k)
			}
		}
		select {
		case <-ctx.Done():
			return nil
		case <-ticker.C:
		}
	}
}
