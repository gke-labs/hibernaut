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
	"fmt"
	"net/netip"
	"strings"
	"time"
	"unsafe"

	"golang.org/x/sys/unix"
)

const (
	sockDiagByFamily = 20
	inetDiagInfo     = 2
	tcpEstablished   = 1
	tcpSynSent       = 2
	tcpSynRecv       = 3
	inetDiagReqSize  = 56
	inetDiagMsgSize  = 72
	// tcpTimestampOverhead is the standard 12-byte TCP timestamp option deduction.
	tcpTimestampOverhead = 12
	ipv4TCPHeaderBytes   = 40
	drainSampleInterval  = 50 * time.Millisecond
	drainDefaultTimeout  = 500 * time.Millisecond
	unixDiagReqSize      = 24
	unixDiagMsgSize      = 16
	unixDiagName         = 0
	unixDiagPeer         = 2
	udiagShowName        = 0x00000001
	udiagShowPeer        = 0x00000004
)

// UnixSocketInfo captures sock_diag identity and peer linkage for one AF_UNIX socket.
type UnixSocketInfo struct {
	Inode     uint32
	PeerInode uint32
	Path      string
}

// TCPSocket captures sock_diag fields for one established IPv4 (or v4-mapped IPv6) TCP socket.
type TCPSocket struct {
	Family       uint8
	State        uint8
	SrcIP        netip.Addr
	DstIP        netip.Addr
	SrcPort      uint16
	DstPort      uint16
	Inode        uint32
	RQueue       uint32
	WQueue       uint32
	Unacked      uint32
	NotsentBytes uint32
	BytesAcked   uint64
	SndMSS       uint32
	AdvMSS       uint32
	HasTCPInfo   bool
}

// ListVIPSockets returns established IPv4 and IPv4-mapped IPv6 TCP sockets inside ns whose source
// equals ownVIP and whose destination is in peerVIPs (excluding self-to-self sockets).
func ListVIPSockets(ns *NetNS, ownVIP netip.Addr, peerVIPs map[netip.Addr]struct{}) ([]TCPSocket, error) {
	if !ownVIP.IsValid() || !ownVIP.Is4() {
		return nil, fmt.Errorf("invalid IPv4 ownVIP %q", ownVIP)
	}
	var out []TCPSocket
	err := WithNetNS(ns, func() error {
		for _, family := range []uint8{unix.AF_INET, unix.AF_INET6} {
			socks, err := queryEstablishedTCP(family)
			if err != nil {
				return err
			}
			for _, s := range socks {
				if s.SrcIP == ownVIP && s.DstIP != ownVIP {
					if _, ok := peerVIPs[s.DstIP]; ok {
						out = append(out, s)
					}
				}
			}
		}
		return nil
	})
	return out, err
}

// ListDirectIPv6PeerSockets returns active native (non-IPv4-mapped) IPv6 TCP sockets
// (ESTABLISHED, SYN_SENT, or SYN_RECV) inside ns whose destination matches a peer IPv6
// Pod IP in peerIPv6s. Gang VIP NAT is IPv4-only, so direct IPv6 peer sockets cannot be
// preserved across restore and must decline the cut.
func ListDirectIPv6PeerSockets(ns *NetNS, peerIPv6s map[netip.Addr]struct{}) ([]TCPSocket, error) {
	if len(peerIPv6s) == 0 {
		return nil, nil
	}
	const stateMask = (1 << tcpEstablished) | (1 << tcpSynSent) | (1 << tcpSynRecv)
	var out []TCPSocket
	err := WithNetNS(ns, func() error {
		socks, err := queryTCPWithDecoder(unix.AF_INET6, stateMask, decodeDiagNativeIPv6)
		if err != nil {
			return err
		}
		out = filterDirectIPv6PeerSockets(socks, peerIPv6s)
		return nil
	})
	return out, err
}

func filterDirectIPv6PeerSockets(socks []TCPSocket, peerIPv6s map[netip.Addr]struct{}) []TCPSocket {
	if len(socks) == 0 || len(peerIPv6s) == 0 {
		return nil
	}
	var out []TCPSocket
	for _, s := range socks {
		if !s.DstIP.Is6() || s.DstIP.Is4In6() || s.SrcIP == s.DstIP {
			continue
		}
		if _, ok := peerIPv6s[s.DstIP]; ok {
			out = append(out, s)
		}
	}
	return out
}

func queryEstablishedTCP(family uint8) ([]TCPSocket, error) {
	return queryTCPWithDecoder(family, 1<<tcpEstablished, decodeDiagIPv4)
}

func queryTCPWithDecoder(family uint8, stateMask uint32, decode func(uint8, []byte) (netip.Addr, bool)) ([]TCPSocket, error) {
	fd, err := unix.Socket(unix.AF_NETLINK, unix.SOCK_DGRAM|unix.SOCK_CLOEXEC, unix.NETLINK_SOCK_DIAG)
	if err != nil {
		return nil, fmt.Errorf("open NETLINK_SOCK_DIAG socket: %w", err)
	}
	defer func() {
		_ = unix.Close(fd)
	}()

	var req [unix.NLMSG_HDRLEN + inetDiagReqSize]byte
	binary.LittleEndian.PutUint32(req[0:4], uint32(len(req)))
	binary.LittleEndian.PutUint16(req[4:6], sockDiagByFamily)
	binary.LittleEndian.PutUint16(req[6:8], unix.NLM_F_REQUEST|unix.NLM_F_DUMP)
	binary.LittleEndian.PutUint32(req[8:12], 1)

	body := req[unix.NLMSG_HDRLEN:]
	body[0] = family
	body[1] = unix.IPPROTO_TCP
	body[2] = 1 << (inetDiagInfo - 1)
	binary.LittleEndian.PutUint32(body[4:8], stateMask)

	if err := unix.Sendto(fd, req[:], 0, &unix.SockaddrNetlink{Family: unix.AF_NETLINK}); err != nil {
		return nil, fmt.Errorf("send sock_diag dump (family %d): %w", family, err)
	}

	buf := make([]byte, 64*1024)
	var out []TCPSocket
	for {
		n, _, err := unix.Recvfrom(fd, buf, 0)
		if err != nil {
			if err == unix.EINTR {
				continue
			}
			return nil, fmt.Errorf("recv sock_diag dump (family %d): %w", family, err)
		}
		msgs, err := parseNetlinkMessages(buf[:n])
		if err != nil {
			return nil, fmt.Errorf("parse sock_diag netlink message: %w", err)
		}
		for _, m := range msgs {
			switch m.msgType {
			case unix.NLMSG_DONE:
				return out, nil
			case unix.NLMSG_ERROR:
				if len(m.data) >= 4 {
					code := int32(binary.LittleEndian.Uint32(m.data[:4]))
					if code == 0 {
						continue
					}
					return nil, fmt.Errorf("sock_diag error (family %d): %w", family, unix.Errno(-code))
				}
				return nil, fmt.Errorf("sock_diag truncated error response (family %d)", family)
			case sockDiagByFamily:
				sock, ok := parseInetDiagMsgWithDecoder(m.data, decode)
				if ok {
					out = append(out, sock)
				}
			}
		}
	}
}

type rawNetlinkMsg struct {
	msgType uint16
	data    []byte
}

func parseNetlinkMessages(b []byte) ([]rawNetlinkMsg, error) {
	var msgs []rawNetlinkMsg
	for len(b) >= unix.NLMSG_HDRLEN {
		msgLen := int(binary.LittleEndian.Uint32(b[0:4]))
		msgType := binary.LittleEndian.Uint16(b[4:6])
		if msgLen < unix.NLMSG_HDRLEN || msgLen > len(b) {
			return nil, fmt.Errorf("invalid netlink message length %d (remaining %d)", msgLen, len(b))
		}
		msgs = append(msgs, rawNetlinkMsg{
			msgType: msgType,
			data:    b[unix.NLMSG_HDRLEN:msgLen],
		})
		aligned := (msgLen + unix.NLMSG_ALIGNTO - 1) &^ (unix.NLMSG_ALIGNTO - 1)
		if aligned >= len(b) {
			break
		}
		b = b[aligned:]
	}
	return msgs, nil
}

func parseInetDiagMsg(data []byte) (TCPSocket, bool) {
	return parseInetDiagMsgWithDecoder(data, decodeDiagIPv4)
}

func parseInetDiagMsgWithDecoder(data []byte, decode func(uint8, []byte) (netip.Addr, bool)) (TCPSocket, bool) {
	if len(data) < inetDiagMsgSize {
		return TCPSocket{}, false
	}
	family := data[0]
	state := data[1]
	srcPort := binary.BigEndian.Uint16(data[4:6])
	dstPort := binary.BigEndian.Uint16(data[6:8])
	srcIP, okSrc := decode(family, data[8:24])
	dstIP, okDst := decode(family, data[24:40])
	if !okSrc || !okDst {
		return TCPSocket{}, false
	}
	sock := TCPSocket{
		Family:  family,
		State:   state,
		SrcIP:   srcIP,
		DstIP:   dstIP,
		SrcPort: srcPort,
		DstPort: dstPort,
		RQueue:  binary.LittleEndian.Uint32(data[56:60]),
		WQueue:  binary.LittleEndian.Uint32(data[60:64]),
		Inode:   binary.LittleEndian.Uint32(data[68:72]),
	}

	attrs := data[inetDiagMsgSize:]
	for len(attrs) >= unix.NLA_HDRLEN {
		rtaLen := int(binary.LittleEndian.Uint16(attrs[0:2]))
		rtaType := binary.LittleEndian.Uint16(attrs[2:4])
		if rtaLen < unix.NLA_HDRLEN || rtaLen > len(attrs) {
			break
		}
		payload := attrs[unix.NLA_HDRLEN:rtaLen]
		if rtaType == inetDiagInfo {
			parseTCPInfo(payload, &sock)
		}
		aligned := (rtaLen + unix.NLA_ALIGNTO - 1) &^ (unix.NLA_ALIGNTO - 1)
		if aligned > len(attrs) {
			break
		}
		attrs = attrs[aligned:]
	}
	return sock, true
}

func decodeDiagIPv4(family uint8, raw []byte) (netip.Addr, bool) {
	if len(raw) < 16 {
		return netip.Addr{}, false
	}
	switch family {
	case unix.AF_INET:
		return netip.AddrFrom4([4]byte(raw[0:4])), true
	case unix.AF_INET6:
		addr := netip.AddrFrom16([16]byte(raw[0:16]))
		if !addr.Is4In6() {
			return netip.Addr{}, false
		}
		return addr.Unmap(), true
	default:
		return netip.Addr{}, false
	}
}

func decodeDiagNativeIPv6(family uint8, raw []byte) (netip.Addr, bool) {
	if family != unix.AF_INET6 || len(raw) < 16 {
		return netip.Addr{}, false
	}
	addr := netip.AddrFrom16([16]byte(raw[0:16]))
	if addr.Is4In6() {
		return netip.Addr{}, false
	}
	return addr, true
}

func parseTCPInfo(payload []byte, sock *TCPSocket) {
	minSize := int(unsafe.Offsetof(unix.TCPInfo{}.Advmss)) + 4
	if len(payload) < minSize {
		return
	}
	var info unix.TCPInfo
	infoBytes := unsafe.Slice((*byte)(unsafe.Pointer(&info)), int(unsafe.Sizeof(info)))
	copy(infoBytes, payload)
	sock.HasTCPInfo = true
	sock.SndMSS = info.Snd_mss
	sock.Unacked = info.Unacked
	sock.AdvMSS = info.Advmss
	bytesAckedEnd := int(unsafe.Offsetof(info.Bytes_acked) + unsafe.Sizeof(info.Bytes_acked))
	if len(payload) >= bytesAckedEnd {
		sock.BytesAcked = info.Bytes_acked
	}
	notsentEnd := int(unsafe.Offsetof(info.Notsent_bytes) + unsafe.Sizeof(info.Notsent_bytes))
	if len(payload) >= notsentEnd {
		sock.NotsentBytes = info.Notsent_bytes
	}
}

// SocketsDrained reports whether every socket has zero queued, unsent, and unacked send bytes.
func SocketsDrained(socks []TCPSocket) bool {
	for _, s := range socks {
		if s.WQueue != 0 || s.Unacked != 0 || s.NotsentBytes != 0 {
			return false
		}
	}
	return true
}

// WaitDrained waits for two consecutive drained sock_diag samples 50 ms apart, capped at timeout (default 500 ms).
func WaitDrained(ctx context.Context, ns *NetNS, ownVIP netip.Addr, peerVIPs map[netip.Addr]struct{}, timeout time.Duration) error {
	if timeout <= 0 {
		timeout = drainDefaultTimeout
	}
	deadline := time.Now().Add(timeout)
	consecutive := 0
	for {
		socks, err := ListVIPSockets(ns, ownVIP, peerVIPs)
		if err != nil {
			return err
		}
		if SocketsDrained(socks) {
			consecutive++
			if consecutive >= 2 {
				return nil
			}
		} else {
			consecutive = 0
		}
		remaining := time.Until(deadline)
		if remaining <= 0 {
			return fmt.Errorf("VIP TCP sockets did not drain within %s", timeout)
		}
		wait := drainSampleInterval
		if remaining < wait {
			wait = remaining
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

// ExpectedMinMSS computes min(routeMTU-40, clamp)-12, returning 0 when routeMTU cannot yield a valid bound.
func ExpectedMinMSS(routeMTU int, clamp uint32) uint32 {
	if routeMTU <= ipv4TCPHeaderBytes+tcpTimestampOverhead {
		return 0
	}
	base := uint32(routeMTU - ipv4TCPHeaderBytes)
	if clamp > 0 && clamp < base {
		base = clamp
	}
	if base <= tcpTimestampOverhead {
		return 0
	}
	return base - tcpTimestampOverhead
}

// CheckMSS returns the first socket whose tcpi_snd_mss falls below min(routeMTU-40, clamp)-12, if any.
// When clamp is 0 for a call, each socket's tcpi_advmss is used as the clamp upper bound when non-zero.
func CheckMSS(socks []TCPSocket, routeMTU int, clamp uint32) (low *TCPSocket, minExpected uint32) {
	for i := range socks {
		s := &socks[i]
		if !s.HasTCPInfo {
			continue
		}
		c := clamp
		if c == 0 {
			c = s.AdvMSS
		}
		floor := ExpectedMinMSS(routeMTU, c)
		if floor > 0 && s.SndMSS < floor {
			cp := *s
			return &cp, floor
		}
	}
	return nil, ExpectedMinMSS(routeMTU, clamp)
}

// ListUnixSockets returns AF_UNIX socket inode, bound/abstract path, and peer inode entries inside ns.
func ListUnixSockets(ns *NetNS) ([]UnixSocketInfo, error) {
	var out []UnixSocketInfo
	err := WithNetNS(ns, func() error {
		socks, err := queryUnixSockets()
		if err != nil {
			return err
		}
		out = socks
		return nil
	})
	return out, err
}

func queryUnixSockets() ([]UnixSocketInfo, error) {
	fd, err := unix.Socket(unix.AF_NETLINK, unix.SOCK_DGRAM|unix.SOCK_CLOEXEC, unix.NETLINK_SOCK_DIAG)
	if err != nil {
		return nil, fmt.Errorf("open NETLINK_SOCK_DIAG socket: %w", err)
	}
	defer func() {
		_ = unix.Close(fd)
	}()
	tv := unix.NsecToTimeval(int64(200 * time.Millisecond))
	_ = unix.SetsockoptTimeval(fd, unix.SOL_SOCKET, unix.SO_RCVTIMEO, &tv)

	var req [unix.NLMSG_HDRLEN + unixDiagReqSize]byte
	binary.LittleEndian.PutUint32(req[0:4], uint32(len(req)))
	binary.LittleEndian.PutUint16(req[4:6], sockDiagByFamily)
	binary.LittleEndian.PutUint16(req[6:8], unix.NLM_F_REQUEST|unix.NLM_F_DUMP)
	binary.LittleEndian.PutUint32(req[8:12], 1)

	body := req[unix.NLMSG_HDRLEN:]
	body[0] = unix.AF_UNIX
	binary.LittleEndian.PutUint32(body[4:8], 0xffffffff)
	binary.LittleEndian.PutUint32(body[12:16], udiagShowName|udiagShowPeer)

	if err := unix.Sendto(fd, req[:], 0, &unix.SockaddrNetlink{Family: unix.AF_NETLINK}); err != nil {
		return nil, fmt.Errorf("send AF_UNIX sock_diag dump: %w", err)
	}

	buf := make([]byte, 64*1024)
	var out []UnixSocketInfo
	for {
		n, _, err := unix.Recvfrom(fd, buf, 0)
		if err != nil {
			if err == unix.EINTR {
				continue
			}
			return nil, fmt.Errorf("recv AF_UNIX sock_diag dump: %w", err)
		}
		msgs, err := parseNetlinkMessages(buf[:n])
		if err != nil {
			return nil, fmt.Errorf("parse AF_UNIX sock_diag message: %w", err)
		}
		for _, m := range msgs {
			switch m.msgType {
			case unix.NLMSG_DONE:
				return out, nil
			case unix.NLMSG_ERROR:
				if len(m.data) >= 4 {
					code := int32(binary.LittleEndian.Uint32(m.data[:4]))
					if code == 0 {
						continue
					}
					return nil, fmt.Errorf("AF_UNIX sock_diag error: %w", unix.Errno(-code))
				}
				return nil, fmt.Errorf("AF_UNIX sock_diag truncated error response")
			case sockDiagByFamily:
				if sock, ok := parseUnixDiagMsg(m.data); ok {
					out = append(out, sock)
				}
			}
		}
	}
}

func parseUnixDiagMsg(data []byte) (UnixSocketInfo, bool) {
	if len(data) < unixDiagMsgSize {
		return UnixSocketInfo{}, false
	}
	sock := UnixSocketInfo{
		Inode: binary.LittleEndian.Uint32(data[4:8]),
	}
	attrs := data[unixDiagMsgSize:]
	for len(attrs) >= unix.NLA_HDRLEN {
		rtaLen := int(binary.LittleEndian.Uint16(attrs[0:2]))
		rtaType := binary.LittleEndian.Uint16(attrs[2:4])
		if rtaLen < unix.NLA_HDRLEN || rtaLen > len(attrs) {
			break
		}
		payload := attrs[unix.NLA_HDRLEN:rtaLen]
		switch rtaType {
		case unixDiagName:
			if len(payload) > 0 && payload[0] == 0 {
				sock.Path = "@" + strings.TrimRight(string(payload[1:]), "\x00")
			} else {
				sock.Path = strings.TrimRight(string(payload), "\x00")
			}
		case unixDiagPeer:
			if len(payload) >= 4 {
				sock.PeerInode = binary.LittleEndian.Uint32(payload[0:4])
			}
		}
		aligned := (rtaLen + unix.NLA_ALIGNTO - 1) &^ (unix.NLA_ALIGNTO - 1)
		if aligned > len(attrs) {
			break
		}
		attrs = attrs[aligned:]
	}
	return sock, true
}
