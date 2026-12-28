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

package criu

import (
	"fmt"
	"net/netip"
	"strings"

	"github.com/checkpoint-restore/go-criu/v8/crit"
	"github.com/checkpoint-restore/go-criu/v8/crit/images/fdinfo"
	"github.com/checkpoint-restore/go-criu/v8/crit/images/sk-inet"
	"golang.org/x/sys/unix"

	"github.com/ai-dynamo/snapshot/agent/pkg/types"
)

// GangSocketFilter restricts CRIU restore socket preservation to established TCP connections
// originating from one member's own IPv4 VIP and targeting its explicit peer VIP set.
type GangSocketFilter struct {
	ownVIP   netip.Addr
	peerVIPs map[netip.Addr]struct{}
}

// GangSocketFilterFromManifest compiles a GangSocketFilter from manifest.Gang.
// A nil manifest or nil Gang block yields (nil, nil), preserving stock single-node behavior.
func GangSocketFilterFromManifest(m *types.CheckpointManifest) (*GangSocketFilter, error) {
	if m == nil || m.Gang == nil {
		return nil, nil
	}
	if m.Gang.Gen == 0 {
		return nil, fmt.Errorf("invalid gang manifest generation 0: must be positive")
	}
	own, err := netip.ParseAddr(strings.TrimSpace(m.Gang.OwnVIP))
	if err != nil {
		return nil, fmt.Errorf("invalid gang manifest ownVIP %q: %w", m.Gang.OwnVIP, err)
	}
	own = own.Unmap()
	if !own.Is4() {
		return nil, fmt.Errorf("gang manifest ownVIP %q must be IPv4", m.Gang.OwnVIP)
	}
	peers := make(map[netip.Addr]struct{}, len(m.Gang.PeerVIPs))
	for _, raw := range m.Gang.PeerVIPs {
		p, pErr := netip.ParseAddr(strings.TrimSpace(raw))
		if pErr != nil {
			return nil, fmt.Errorf("invalid gang manifest peerVIP %q: %w", raw, pErr)
		}
		p = p.Unmap()
		if !p.Is4() {
			return nil, fmt.Errorf("gang manifest peerVIP %q must be IPv4", raw)
		}
		if p != own {
			peers[p] = struct{}{}
		}
	}
	return &GangSocketFilter{ownVIP: own, peerVIPs: peers}, nil
}

// ShouldPreserve reports whether socket is an established IPv4 (or IPv4-mapped IPv6) TCP socket
// strictly matching src == ownVIP and dst in peerVIPs with src != dst.
func (f *GangSocketFilter) ShouldPreserve(socket *sk_inet.InetSkEntry) bool {
	if f == nil || socket == nil || !isEstablishedTCP(socket) {
		return false
	}
	src, srcOK := normalizedIPAddress(socket.GetFamily(), socket.SrcAddr)
	dst, dstOK := normalizedIPAddress(socket.GetFamily(), socket.DstAddr)
	if !srcOK || !dstOK {
		return false
	}
	src = src.Unmap()
	dst = dst.Unmap()
	if !src.Is4() || !dst.Is4() || src != f.ownVIP || dst == src {
		return false
	}
	_, ok := f.peerVIPs[dst]
	return ok
}

// CountPreservedGangSockets decodes files.img under checkpointPath and counts non-reciprocal
// established TCP sockets that gangFilter preserves across CRIU restore.
func CountPreservedGangSockets(checkpointPath string, gangFilter *GangSocketFilter) (int, error) {
	if gangFilter == nil {
		return 0, nil
	}
	image, err := decodeFilesImage(checkpointPath)
	if err != nil {
		return 0, err
	}
	return countPreservedGangSockets(image, gangFilter), nil
}

func countPreservedGangSockets(image *crit.CriuImage, gangFilter *GangSocketFilter) int {
	if image == nil || gangFilter == nil {
		return 0
	}
	var sockets []*sk_inet.InetSkEntry
	for _, entry := range image.Entries {
		file, ok := entry.Message.(*fdinfo.FileEntry)
		if !ok || file.GetType() != fdinfo.FdTypes_INETSK || file.Isk == nil {
			continue
		}
		sockets = append(sockets, file.Isk)
	}
	preserved := 0
	for _, socket := range sockets {
		if !isEstablishedTCP(socket) || !hasSupportedTCPAddresses(socket) {
			continue
		}
		hasReciprocal := false
		for _, peer := range sockets {
			if reciprocalTCPPair(socket, peer) {
				hasReciprocal = true
				break
			}
		}
		if !hasReciprocal && gangFilter.ShouldPreserve(socket) {
			preserved++
		}
	}
	return preserved
}

func prepareRestoreImageDirGang(checkpointPath, scratchDir string, gangFilter *GangSocketFilter) (string, func() error, error) {
	// The placeholder mount namespace remains container-specific with shareProcessNamespace.
	var stat unix.Stat_t
	if err := unix.Stat(placeholderMountNamespacePath, &stat); err != nil {
		return "", nil, fmt.Errorf("failed to stat placeholder mount namespace at %s: %w", placeholderMountNamespacePath, err)
	}
	return prepareRestoreImageDirForRestoreIDGang(checkpointPath, stat.Ino, scratchDir, gangFilter)
}

func prepareRestoreImageDirForRestoreIDGang(checkpointPath string, restoreID uint64, scratchDir string, gangFilter *GangSocketFilter) (string, func() error, error) {
	return prepareRestoreImageDirForRestoreIDWithImageMountGang(checkpointPath, restoreID, scratchDir, mountImageFile, gangFilter)
}
