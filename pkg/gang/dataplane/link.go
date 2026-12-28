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
	"errors"
	"fmt"
	"net"
	"net/netip"
	"os"

	"github.com/vishvananda/netlink"
	"golang.org/x/sys/unix"
)

const (
	// VIPInterfaceName is the Pod-local dummy interface holding the member VIP.
	VIPInterfaceName = "hvn0"
	// ReadyMarkerLinkName is the dummy link created last to unblock hibernaut-gang-init.
	ReadyMarkerLinkName = "hvnrdy"
)

// UplinkInfo describes the Pod's primary IPv4 interface discovered from its default route.
type UplinkInfo struct {
	Name       string
	Index      int
	MTU        int
	Gateway    net.IP
	RouteFlags int
}

// DiscoverUplink finds the Pod's default IPv4 route and uplink interface inside ns.
func DiscoverUplink(ns *NetNS) (UplinkInfo, error) {
	var info UplinkInfo
	err := WithNetNS(ns, func() error {
		h, err := netlink.NewHandle(unix.NETLINK_ROUTE)
		if err != nil {
			return fmt.Errorf("open netlink route handle: %w", err)
		}
		defer h.Close()
		info, err = discoverUplinkHandle(h)
		return err
	})
	return info, err
}

func discoverUplinkHandle(h *netlink.Handle) (UplinkInfo, error) {
	routes, err := h.RouteList(nil, netlink.FAMILY_V4)
	if err != nil {
		return UplinkInfo{}, fmt.Errorf("list IPv4 routes: %w", err)
	}
	for _, r := range routes {
		if r.Dst != nil {
			ones, _ := r.Dst.Mask.Size()
			if ones != 0 {
				continue
			}
		}
		if r.LinkIndex <= 0 {
			continue
		}
		link, err := h.LinkByIndex(r.LinkIndex)
		if err != nil {
			return UplinkInfo{}, fmt.Errorf("lookup default uplink index %d: %w", r.LinkIndex, err)
		}
		attrs := link.Attrs()
		if attrs.Name == VIPInterfaceName || attrs.Name == ReadyMarkerLinkName || attrs.Name == "lo" {
			continue
		}
		return UplinkInfo{
			Name:       attrs.Name,
			Index:      attrs.Index,
			MTU:        attrs.MTU,
			Gateway:    r.Gw,
			RouteFlags: maskCopiedRouteFlags(r.Flags),
		}, nil
	}
	return UplinkInfo{}, fmt.Errorf("no default IPv4 route found in pod netns")
}

// EnsureVIPLinkAndRoute creates or reconciles dummy interface hvn0 (IPv6 disabled, uplink MTU,
// VIP/<cidrLen> with IFA_F_NOPREFIXROUTE, UP) and installs the IPv4 route for vipCIDR via the
// default gateway with src set to selfVIP. When routeMTU > 0, the route carries that MTU override.
func EnsureVIPLinkAndRoute(ns *NetNS, vipCIDR netip.Prefix, selfVIP netip.Addr, routeMTU int) (UplinkInfo, error) {
	if !vipCIDR.IsValid() || !vipCIDR.Addr().Is4() {
		return UplinkInfo{}, fmt.Errorf("invalid IPv4 VIP CIDR %q", vipCIDR)
	}
	if !selfVIP.IsValid() || !selfVIP.Is4() {
		return UplinkInfo{}, fmt.Errorf("invalid IPv4 self VIP %q", selfVIP)
	}

	var uplink UplinkInfo
	err := WithNetNS(ns, func() error {
		h, err := netlink.NewHandle(unix.NETLINK_ROUTE)
		if err != nil {
			return fmt.Errorf("open netlink route handle: %w", err)
		}
		defer h.Close()

		uplink, err = discoverUplinkHandle(h)
		if err != nil {
			return err
		}

		link, err := h.LinkByName(VIPInterfaceName)
		if err != nil {
			var notFound netlink.LinkNotFoundError
			if !errors.As(err, &notFound) {
				return fmt.Errorf("lookup link %s: %w", VIPInterfaceName, err)
			}
			dummy := &netlink.Dummy{
				LinkAttrs: netlink.LinkAttrs{
					Name: VIPInterfaceName,
					MTU:  uplink.MTU,
				},
			}
			if addErr := h.LinkAdd(dummy); addErr != nil && !errors.Is(addErr, unix.EEXIST) {
				return fmt.Errorf("create dummy link %s: %w", VIPInterfaceName, addErr)
			}
			link, err = h.LinkByName(VIPInterfaceName)
			if err != nil {
				return fmt.Errorf("re-lookup link %s: %w", VIPInterfaceName, err)
			}
		}

		if uplink.MTU > 0 && link.Attrs().MTU != uplink.MTU {
			if err := h.LinkSetMTU(link, uplink.MTU); err != nil {
				return fmt.Errorf("set %s MTU %d: %w", VIPInterfaceName, uplink.MTU, err)
			}
		}

		disableIPv6Path := fmt.Sprintf("/proc/sys/net/ipv6/conf/%s/disable_ipv6", VIPInterfaceName)
		if err := os.WriteFile(disableIPv6Path, []byte("1"), 0o644); err != nil && !os.IsNotExist(err) {
			return fmt.Errorf("disable IPv6 on %s: %w", VIPInterfaceName, err)
		}

		vip4 := selfVIP.As4()
		wantIPNet := &net.IPNet{
			IP:   net.IPv4(vip4[0], vip4[1], vip4[2], vip4[3]),
			Mask: net.CIDRMask(vipCIDR.Bits(), 32),
		}
		existingAddrs, err := h.AddrList(link, netlink.FAMILY_V4)
		if err != nil {
			return fmt.Errorf("list IPv4 addresses on %s: %w", VIPInterfaceName, err)
		}
		hasWant := false
		for _, a := range existingAddrs {
			if a.IPNet != nil && a.IPNet.IP.Equal(wantIPNet.IP) && bytesEqualMask(a.IPNet.Mask, wantIPNet.Mask) && a.Flags&unix.IFA_F_NOPREFIXROUTE != 0 {
				hasWant = true
				continue
			}
			if delErr := h.AddrDel(link, &a); delErr != nil && !errors.Is(delErr, unix.EADDRNOTAVAIL) {
				return fmt.Errorf("remove stale address %v on %s: %w", a.IPNet, VIPInterfaceName, delErr)
			}
		}
		if !hasWant {
			addr := &netlink.Addr{
				IPNet: wantIPNet,
				Flags: unix.IFA_F_NOPREFIXROUTE,
			}
			if err := h.AddrReplace(link, addr); err != nil {
				return fmt.Errorf("assign VIP %s on %s: %w", wantIPNet, VIPInterfaceName, err)
			}
		}

		if err := h.LinkSetUp(link); err != nil {
			return fmt.Errorf("bring up %s: %w", VIPInterfaceName, err)
		}

		if err := replaceVIPRoute(h, uplink, vipCIDR, selfVIP, routeMTU); err != nil {
			return err
		}
		return nil
	})
	return uplink, err
}

// SetRouteMTU updates the VIP CIDR route inside ns to carry routeMTU (or clears the override when routeMTU <= 0).
func SetRouteMTU(ns *NetNS, vipCIDR netip.Prefix, selfVIP netip.Addr, routeMTU int) error {
	return WithNetNS(ns, func() error {
		h, err := netlink.NewHandle(unix.NETLINK_ROUTE)
		if err != nil {
			return fmt.Errorf("open netlink route handle: %w", err)
		}
		defer h.Close()
		uplink, err := discoverUplinkHandle(h)
		if err != nil {
			return err
		}
		return replaceVIPRoute(h, uplink, vipCIDR, selfVIP, routeMTU)
	})
}

func replaceVIPRoute(h *netlink.Handle, uplink UplinkInfo, vipCIDR netip.Prefix, selfVIP netip.Addr, routeMTU int) error {
	masked := vipCIDR.Masked()
	net4 := masked.Addr().As4()
	vip4 := selfVIP.As4()
	dst := &net.IPNet{
		IP:   net.IPv4(net4[0], net4[1], net4[2], net4[3]),
		Mask: net.CIDRMask(masked.Bits(), 32),
	}
	route := &netlink.Route{
		LinkIndex: uplink.Index,
		Dst:       dst,
		Gw:        uplink.Gateway,
		Src:       net.IPv4(vip4[0], vip4[1], vip4[2], vip4[3]),
		Flags:     maskCopiedRouteFlags(uplink.RouteFlags),
		MTU:       routeMTU,
	}
	if err := h.RouteReplace(route); err != nil {
		return fmt.Errorf("replace VIP route %s via %v dev %s src %s mtu %d: %w", dst, uplink.Gateway, uplink.Name, selfVIP, routeMTU, err)
	}
	return nil
}

// EnsureReadyMarker creates the dummy link hvnrdy inside ns so hibernaut-gang-init exits cleanly.
func EnsureReadyMarker(ns *NetNS) error {
	return WithNetNS(ns, func() error {
		h, err := netlink.NewHandle(unix.NETLINK_ROUTE)
		if err != nil {
			return fmt.Errorf("open netlink route handle: %w", err)
		}
		defer h.Close()
		if _, err := h.LinkByName(ReadyMarkerLinkName); err == nil {
			return nil
		}
		dummy := &netlink.Dummy{LinkAttrs: netlink.LinkAttrs{Name: ReadyMarkerLinkName}}
		if err := h.LinkAdd(dummy); err != nil && !errors.Is(err, unix.EEXIST) {
			return fmt.Errorf("create marker link %s: %w", ReadyMarkerLinkName, err)
		}
		return nil
	})
}

// HasReadyMarker reports whether dummy link hvnrdy exists inside ns.
func HasReadyMarker(ns *NetNS) (bool, error) {
	var found bool
	err := WithNetNS(ns, func() error {
		h, err := netlink.NewHandle(unix.NETLINK_ROUTE)
		if err != nil {
			return fmt.Errorf("open netlink route handle: %w", err)
		}
		defer h.Close()
		_, err = h.LinkByName(ReadyMarkerLinkName)
		if err == nil {
			found = true
			return nil
		}
		var notFound netlink.LinkNotFoundError
		if errors.As(err, &notFound) {
			return nil
		}
		return fmt.Errorf("lookup marker link %s: %w", ReadyMarkerLinkName, err)
	})
	return found, err
}

// ListNetdevNames returns the names of all network interfaces visible inside ns.
func ListNetdevNames(ns *NetNS) ([]string, error) {
	var names []string
	err := WithNetNS(ns, func() error {
		h, err := netlink.NewHandle(unix.NETLINK_ROUTE)
		if err != nil {
			return fmt.Errorf("open netlink route handle: %w", err)
		}
		defer h.Close()
		links, err := h.LinkList()
		if err != nil {
			return fmt.Errorf("list links: %w", err)
		}
		names = make([]string, 0, len(links))
		for _, l := range links {
			if l != nil && l.Attrs() != nil && l.Attrs().Name != "" {
				names = append(names, l.Attrs().Name)
			}
		}
		return nil
	})
	return names, err
}

func maskCopiedRouteFlags(flags int) int {
	return flags & unix.RTNH_F_ONLINK
}

func bytesEqualMask(a, b net.IPMask) bool {
	ao, ab := a.Size()
	bo, bb := b.Size()
	return ao == bo && ab == bb
}
