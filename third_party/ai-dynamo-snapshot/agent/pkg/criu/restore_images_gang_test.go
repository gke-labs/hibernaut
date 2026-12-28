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
	"encoding/binary"
	"net/netip"
	"testing"

	"github.com/checkpoint-restore/go-criu/v8/crit"
	"github.com/checkpoint-restore/go-criu/v8/crit/images/fdinfo"
	"github.com/checkpoint-restore/go-criu/v8/crit/images/sk-inet"
	"golang.org/x/sys/unix"
	"google.golang.org/protobuf/proto"

	"github.com/ai-dynamo/snapshot/agent/pkg/types"
)

func ipv4Word(s string) []uint32 {
	b := netip.MustParseAddr(s).As4()
	return []uint32{binary.LittleEndian.Uint32(b[:])}
}

func ipv4MappedWords(s string) []uint32 {
	b4 := netip.MustParseAddr(s).As4()
	var b16 [16]byte
	b16[10], b16[11] = 0xff, 0xff
	copy(b16[12:16], b4[:])
	return []uint32{
		binary.LittleEndian.Uint32(b16[0:4]),
		binary.LittleEndian.Uint32(b16[4:8]),
		binary.LittleEndian.Uint32(b16[8:12]),
		binary.LittleEndian.Uint32(b16[12:16]),
	}
}

func makeInetEntry(family uint32, src, dst []uint32, sport, dport, state uint32) *sk_inet.InetSkEntry {
	return &sk_inet.InetSkEntry{
		Family:  proto.Uint32(family),
		Type:    proto.Uint32(unix.SOCK_STREAM),
		Proto:   proto.Uint32(unix.IPPROTO_TCP),
		State:   proto.Uint32(state),
		SrcAddr: src,
		DstAddr: dst,
		SrcPort: proto.Uint32(sport),
		DstPort: proto.Uint32(dport),
		NsId:    proto.Uint32(1),
	}
}

func TestGangSocketFilter(t *testing.T) {
	if f, err := GangSocketFilterFromManifest(&types.CheckpointManifest{}); err != nil || f != nil {
		t.Fatalf("expected nil filter for single-node manifest, got f=%v err=%v", f, err)
	}
	f, err := GangSocketFilterFromManifest(&types.CheckpointManifest{
		Gang: &types.GangManifest{
			ID:       "g1",
			Gen:      2,
			VIPCIDR:  "198.18.0.0/24",
			OwnVIP:   "198.18.0.1",
			PeerVIPs: []string{"198.18.0.2"},
		},
	})
	if err != nil || f == nil {
		t.Fatalf("GangSocketFilterFromManifest failed: %v", err)
	}

	peerV4 := makeInetEntry(unix.AF_INET, ipv4Word("198.18.0.1"), ipv4Word("198.18.0.2"), 40001, 29500, linuxTCPStateEstablished)
	peerV6Mapped := makeInetEntry(unix.AF_INET6, ipv4MappedWords("198.18.0.1"), ipv4MappedWords("198.18.0.2"), 40002, 29500, linuxTCPStateEstablished)
	selfSock := makeInetEntry(unix.AF_INET, ipv4Word("198.18.0.1"), ipv4Word("198.18.0.1"), 40003, 29500, linuxTCPStateEstablished)
	extSock := makeInetEntry(unix.AF_INET, ipv4Word("10.0.0.1"), ipv4Word("10.0.0.2"), 40004, 443, linuxTCPStateEstablished)
	unlistedVIP := makeInetEntry(unix.AF_INET, ipv4Word("198.18.0.1"), ipv4Word("198.18.0.9"), 40005, 29500, linuxTCPStateEstablished)
	wrongSrc := makeInetEntry(unix.AF_INET, ipv4Word("198.18.0.2"), ipv4Word("198.18.0.2"), 40006, 29500, linuxTCPStateEstablished)

	img := &crit.CriuImage{
		Entries: []*crit.CriuEntry{
			{Message: &fdinfo.FileEntry{Type: fdinfo.FdTypes_INETSK.Enum(), Isk: peerV4}},
			{Message: &fdinfo.FileEntry{Type: fdinfo.FdTypes_INETSK.Enum(), Isk: peerV6Mapped}},
			{Message: &fdinfo.FileEntry{Type: fdinfo.FdTypes_INETSK.Enum(), Isk: selfSock}},
			{Message: &fdinfo.FileEntry{Type: fdinfo.FdTypes_INETSK.Enum(), Isk: extSock}},
			{Message: &fdinfo.FileEntry{Type: fdinfo.FdTypes_INETSK.Enum(), Isk: unlistedVIP}},
			{Message: &fdinfo.FileEntry{Type: fdinfo.FdTypes_INETSK.Enum(), Isk: wrongSrc}},
		},
	}

	// Nil filter disconnects all 6 non-reciprocal sockets (stock behavior).
	_, stockDisc, _ := planTCPPortRewrites(img)
	if len(stockDisc) != 6 {
		t.Fatalf("expected 6 disconnects with nil filter, got %d", len(stockDisc))
	}

	// Gang filter preserves only peerV4 and peerV6Mapped.
	_, gangDisc, _ := planTCPPortRewritesGang(img, f)
	if len(gangDisc) != 4 {
		t.Fatalf("expected 4 disconnects with gang filter, got %d", len(gangDisc))
	}
	for _, s := range gangDisc {
		if s == peerV4 || s == peerV6Mapped {
			t.Fatalf("peer VIP socket port %d was disconnected", s.GetSrcPort())
		}
	}
	if got := countPreservedGangSockets(img, f); got != 2 {
		t.Fatalf("countPreservedGangSockets=%d, want 2", got)
	}
	if got := countPreservedGangSockets(img, nil); got != 0 {
		t.Fatalf("countPreservedGangSockets(nil)=%d, want 0", got)
	}
}

func ipv6Words(s string) []uint32 {
	b16 := netip.MustParseAddr(s).As16()
	return []uint32{
		binary.LittleEndian.Uint32(b16[0:4]),
		binary.LittleEndian.Uint32(b16[4:8]),
		binary.LittleEndian.Uint32(b16[8:12]),
		binary.LittleEndian.Uint32(b16[12:16]),
	}
}

func TestGangSocketFilterRejectsInvalidManifestNativeIPv6AndTransientStates(t *testing.T) {
	badManifests := []struct {
		name string
		gm   *types.GangManifest
	}{
		{name: "zero gen", gm: &types.GangManifest{ID: "g1", Gen: 0, OwnVIP: "198.18.0.1", PeerVIPs: []string{"198.18.0.2"}}},
		{name: "ipv6 ownVIP", gm: &types.GangManifest{ID: "g1", Gen: 1, OwnVIP: "fd00::1", PeerVIPs: []string{"198.18.0.2"}}},
		{name: "ipv6 peerVIP", gm: &types.GangManifest{ID: "g1", Gen: 1, OwnVIP: "198.18.0.1", PeerVIPs: []string{"fd00::2"}}},
	}
	for _, tc := range badManifests {
		if f, err := GangSocketFilterFromManifest(&types.CheckpointManifest{Gang: tc.gm}); err == nil || f != nil {
			t.Fatalf("%s: expected error and nil filter, got f=%v err=%v", tc.name, f, err)
		}
	}

	f, err := GangSocketFilterFromManifest(&types.CheckpointManifest{
		Gang: &types.GangManifest{
			ID:       "g1",
			Gen:      3,
			VIPCIDR:  "198.18.0.0/24",
			OwnVIP:   "198.18.0.1",
			PeerVIPs: []string{"198.18.0.2"},
		},
	})
	if err != nil {
		t.Fatalf("GangSocketFilterFromManifest: %v", err)
	}

	estV4 := makeInetEntry(unix.AF_INET, ipv4Word("198.18.0.1"), ipv4Word("198.18.0.2"), 41001, 29500, linuxTCPStateEstablished)
	estV4Mapped := makeInetEntry(unix.AF_INET6, ipv4MappedWords("198.18.0.1"), ipv4MappedWords("198.18.0.2"), 41002, 29500, linuxTCPStateEstablished)
	nativeV6 := makeInetEntry(unix.AF_INET6, ipv6Words("fd00:1::1"), ipv6Words("fd00:1::2"), 41003, 29500, linuxTCPStateEstablished)
	transientStates := []uint32{
		linuxTCPStateSynSent,
		linuxTCPStateFinWait1,
		linuxTCPStateFinWait2,
		linuxTCPStateCloseWait,
		linuxTCPStateLastAck,
		linuxTCPStateClosing,
	}
	entries := []*crit.CriuEntry{
		{Message: &fdinfo.FileEntry{Type: fdinfo.FdTypes_INETSK.Enum(), Isk: estV4}},
		{Message: &fdinfo.FileEntry{Type: fdinfo.FdTypes_INETSK.Enum(), Isk: estV4Mapped}},
		{Message: &fdinfo.FileEntry{Type: fdinfo.FdTypes_INETSK.Enum(), Isk: nativeV6}},
	}
	for i, st := range transientStates {
		sock := makeInetEntry(unix.AF_INET, ipv4Word("198.18.0.1"), ipv4Word("198.18.0.2"), uint32(42000+i), 29500, st)
		if f.ShouldPreserve(sock) {
			t.Fatalf("expected transient TCP state %d not preserved", st)
		}
		entries = append(entries, &crit.CriuEntry{Message: &fdinfo.FileEntry{Type: fdinfo.FdTypes_INETSK.Enum(), Isk: sock}})
	}
	if f.ShouldPreserve(nativeV6) {
		t.Fatal("expected native IPv6 ESTABLISHED socket not preserved")
	}
	img := &crit.CriuImage{Entries: entries}
	_, disc, _ := planTCPPortRewritesGang(img, f)
	wantDisc := 1 + len(transientStates)
	if len(disc) != wantDisc {
		t.Fatalf("disconnected = %d, want %d (native IPv6 + all transient VIP states)", len(disc), wantDisc)
	}
	for _, s := range disc {
		if s == estV4 || s == estV4Mapped {
			t.Fatalf("established VIP socket port %d was disconnected", s.GetSrcPort())
		}
	}
	if got := countPreservedGangSockets(img, f); got != 2 {
		t.Fatalf("countPreservedGangSockets = %d, want 2", got)
	}
}
