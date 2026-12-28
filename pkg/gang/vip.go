// Copyright 2026 Google LLC
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//     https://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

package gang

import (
	"encoding/binary"
	"fmt"
	"net/netip"
	"slices"
	"strings"

	corev1 "k8s.io/api/core/v1"
)

var alwaysReservedIPv4Prefixes = []netip.Prefix{
	netip.MustParsePrefix("0.0.0.0/8"),
	netip.MustParsePrefix("127.0.0.0/8"),
	netip.MustParsePrefix("169.254.0.0/16"),
	netip.MustParsePrefix("224.0.0.0/4"),
	netip.MustParsePrefix("240.0.0.0/4"),
}

// ParseVIPCIDR parses and normalizes the gang IPv4 VIP CIDR, defaulting to DefaultVIPCIDR when empty.
func ParseVIPCIDR(raw string) (netip.Prefix, error) {
	s := strings.TrimSpace(raw)
	if s == "" {
		s = DefaultVIPCIDR
	}
	p, err := netip.ParsePrefix(s)
	if err != nil {
		return netip.Prefix{}, fmt.Errorf("invalid gang VIP CIDR %q: %w", raw, err)
	}
	if !p.Addr().Is4() || p.Addr().Is4In6() {
		return netip.Prefix{}, fmt.Errorf("gang VIP CIDR %q must be IPv4", raw)
	}
	if p.Bits() < 8 || p.Bits() > 30 {
		return netip.Prefix{}, fmt.Errorf("gang VIP CIDR %q prefix length /%d must be between /8 and /30", raw, p.Bits())
	}
	return p.Masked(), nil
}

// UsableIPv4ForCIDR returns the count of usable host VIPs inside an IPv4 prefix
// (excluding network and broadcast addresses).
func UsableIPv4ForCIDR(p netip.Prefix) int {
	if !p.IsValid() || !p.Addr().Is4() || p.Bits() > 30 {
		return 0
	}
	hostBits := 32 - p.Bits()
	if hostBits >= 20 {
		return (1 << 20) - 2
	}
	return (1 << hostBits) - 2
}

// MaxMembersForCIDR returns the maximum supported gang size for an IPv4 VIP prefix,
// capped at min(usableIPv4, MaxGangSize) including any head member.
func MaxMembersForCIDR(p netip.Prefix) int {
	return min(UsableIPv4ForCIDR(p), MaxGangSize)
}

// MemberVIP computes the deterministic VIP (network + 1 + index) for member index.
func MemberVIP(p netip.Prefix, index int) (netip.Addr, error) {
	if !p.IsValid() || !p.Addr().Is4() {
		return netip.Addr{}, fmt.Errorf("invalid IPv4 VIP CIDR %q", p)
	}
	limit := MaxMembersForCIDR(p)
	if index < 0 || index >= limit {
		return netip.Addr{}, fmt.Errorf("gang member index %d outside VIP CIDR %s capacity (%d)", index, p, limit)
	}
	b := p.Masked().Addr().As4()
	base := binary.BigEndian.Uint32(b[:])
	var out [4]byte
	binary.BigEndian.PutUint32(out[:], base+1+uint32(index))
	return netip.AddrFrom4(out), nil
}

// ValidateCIDRNoOverlap rejects VIP ranges colliding with reserved IPv4 blocks or cluster CIDRs.
func ValidateCIDRNoOverlap(vip netip.Prefix, clusterReserved []netip.Prefix) error {
	if !vip.IsValid() || !vip.Addr().Is4() {
		return fmt.Errorf("gang VIP CIDR %q must be a valid IPv4 prefix", vip)
	}
	for _, r := range alwaysReservedIPv4Prefixes {
		if vip.Overlaps(r) {
			return fmt.Errorf("gang VIP CIDR %s overlaps reserved IPv4 range %s", vip, r)
		}
	}
	for _, r := range clusterReserved {
		if !r.IsValid() || !r.Addr().Is4() {
			continue
		}
		if vip.Overlaps(r) {
			return fmt.Errorf("gang VIP CIDR %s overlaps cluster network %s", vip, r)
		}
	}
	return nil
}

// IPInCIDRs reports whether ipStr is a valid IPv4 address contained in at least one CIDR in cidrs.
func IPInCIDRs(ipStr string, cidrs []string) bool {
	addr, err := netip.ParseAddr(strings.TrimSpace(ipStr))
	if err != nil {
		return false
	}
	addr = addr.Unmap()
	if !addr.Is4() {
		return false
	}
	for _, raw := range cidrs {
		p, pErr := netip.ParsePrefix(strings.TrimSpace(raw))
		if pErr != nil || !p.Addr().Is4() {
			continue
		}
		if p.Contains(addr) {
			return true
		}
	}
	return false
}

// IPv6InCIDRs reports whether ipStr is a valid native (non-IPv4-mapped) IPv6 address
// contained in at least one IPv6 CIDR in cidrs.
func IPv6InCIDRs(ipStr string, cidrs []string) bool {
	addr, err := netip.ParseAddr(strings.TrimSpace(ipStr))
	if err != nil || !addr.Is6() || addr.Is4In6() {
		return false
	}
	for _, raw := range cidrs {
		p, pErr := netip.ParsePrefix(strings.TrimSpace(raw))
		if pErr != nil || !p.Addr().Is6() || p.Addr().Is4In6() {
			continue
		}
		if p.Contains(addr) {
			return true
		}
	}
	return false
}

// SelectPodIPv4 returns the first valid IPv4 address from pod.Status.PodIPs, falling back
// to pod.Status.PodIP, so IPv6-primary dual-stack Pods still resolve their IPv4 Pod IP.
func SelectPodIPv4(pod *corev1.Pod) (netip.Addr, bool) {
	if pod == nil {
		return netip.Addr{}, false
	}
	for _, entry := range pod.Status.PodIPs {
		if addr, ok := parseIPv4Addr(entry.IP); ok {
			return addr, true
		}
	}
	return parseIPv4Addr(pod.Status.PodIP)
}

// PodIPv6Addrs returns deduplicated, sorted native (non-IPv4-mapped) IPv6 addresses from
// pod.Status.PodIPs and pod.Status.PodIP.
func PodIPv6Addrs(pod *corev1.Pod) []netip.Addr {
	if pod == nil {
		return nil
	}
	var out []netip.Addr
	add := func(raw string) {
		addr, err := netip.ParseAddr(strings.TrimSpace(raw))
		if err != nil || !addr.Is6() || addr.Is4In6() {
			return
		}
		if !slices.Contains(out, addr) {
			out = append(out, addr)
		}
	}
	for _, entry := range pod.Status.PodIPs {
		add(entry.IP)
	}
	add(pod.Status.PodIP)
	slices.SortFunc(out, func(a, b netip.Addr) int { return a.Compare(b) })
	return out
}

func parseIPv4Addr(raw string) (netip.Addr, bool) {
	addr, err := netip.ParseAddr(strings.TrimSpace(raw))
	if err != nil {
		return netip.Addr{}, false
	}
	addr = addr.Unmap()
	if !addr.Is4() {
		return netip.Addr{}, false
	}
	return addr, true
}
