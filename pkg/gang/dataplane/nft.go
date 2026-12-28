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
	"encoding/binary"
	"errors"
	"fmt"
	"net/netip"
	"runtime"
	"slices"
	"sort"
	"strings"

	"github.com/google/nftables"
	"github.com/google/nftables/binaryutil"
	"github.com/google/nftables/expr"
	"golang.org/x/sys/unix"

	"github.com/gke-labs/hibernaut/pkg/gang"
)

const (
	// TableName is the Pod-netns IPv4 nftables table carrying gang 1:1 VIP NAT and plug rules.
	TableName = "hibernaut_gang"

	setV2P   = "v2p"
	setP2V   = "p2v"
	setHeldV = "held_v"
	setHeldP = "held_p"
	setPeerP = "peer_p"

	chainOut    = "out"
	chainOutVIP = "out_vip"
	chainPre    = "pre"

	// CounterVIPLeak counts egress packets leaving with self VIP toward a non-VIP destination.
	CounterVIPLeak = "vip_leak"
	// CounterDirectSYN counts TCP SYN packets sent straight to a peer Pod IP instead of its VIP.
	CounterDirectSYN = "direct_syn"
	// CounterNonTCP counts non-TCP packets aimed at a peer VIP.
	CounterNonTCP = "non_tcp"
	// CounterBadSrc counts TCP packets aimed at a peer VIP whose source address is not self VIP.
	CounterBadSrc = "bad_src"
	// CounterUnmapped counts TCP packets aimed at a peer VIP absent from v2p.
	CounterUnmapped = "unmapped"

	setIDV2P   uint32 = 1
	setIDP2V   uint32 = 2
	setIDHeldV uint32 = 3
	setIDHeldP uint32 = 4
	setIDPeerP uint32 = 5

	tcpFlagRST byte = 0x04
	tcpFlagSYN byte = 0x02
	tcpFlagACK byte = 0x10

	ipv4HeaderCsumOffset uint32 = 10
	ipv4SrcOffset        uint32 = 12
	ipv4DstOffset        uint32 = 16
	tcpFlagsOffset       uint32 = 13

	// MaxSetElementsPerChunk bounds each NFT_MSG_NEWSETELEM message so large sets and maps
	// stay well below the 16-bit netlink attribute length limit inside one atomic Flush.
	MaxSetElementsPerChunk = 256
	// MaxStalePeerIPs bounds the number of stale peer Pod IPs retained in peer_p.
	MaxStalePeerIPs = gang.MaxStalePeerIPs

	probeTableName = "hibernaut_probe"
)

// PeerMapping pairs one peer's deterministic VIP with its current Pod IP and plug flag.
type PeerMapping struct {
	VIP   netip.Addr
	PodIP netip.Addr
	Plug  bool
}

// RulesetConfig fully specifies the desired table ip hibernaut_gang state for one Pod netns.
type RulesetConfig struct {
	VIPCIDR         netip.Prefix
	SelfVIP         netip.Addr
	SelfPodIP       netip.Addr
	Uplink          string
	Peers           []PeerMapping
	StalePeerIPs    []netip.Addr
	RejectSupported bool
}

// RulesetPlan is the normalized, inspectable nftables batch emitted by BuildRulesetPlan.
type RulesetPlan struct {
	Config   RulesetConfig
	Table    *nftables.Table
	Counters []*nftables.CounterObj
	Sets     []SetPlan
	Chains   []*nftables.Chain
	Rules    []*nftables.Rule
}

// SetPlan pairs a named nftables set or map definition with its sorted elements.
type SetPlan struct {
	Set      *nftables.Set
	Elements []nftables.SetElement
}

// CounterSnapshot records packet counts read from the named counters of table ip hibernaut_gang.
type CounterSnapshot struct {
	VIPLeak   uint64
	DirectSYN uint64
	NonTCP    uint64
	BadSrc    uint64
	Unmapped  uint64
}

// Add returns the element-wise sum of c and other across all five named counters.
func (c CounterSnapshot) Add(other CounterSnapshot) CounterSnapshot {
	return CounterSnapshot{
		VIPLeak:   c.VIPLeak + other.VIPLeak,
		DirectSYN: c.DirectSYN + other.DirectSYN,
		NonTCP:    c.NonTCP + other.NonTCP,
		BadSrc:    c.BadSrc + other.BadSrc,
		Unmapped:  c.Unmapped + other.Unmapped,
	}
}

// IsZero reports whether all five named counters are zero.
func (c CounterSnapshot) IsZero() bool {
	return c.VIPLeak == 0 && c.DirectSYN == 0 && c.NonTCP == 0 && c.BadSrc == 0 && c.Unmapped == 0
}

// BuildRulesetPlan validates cfg and constructs the exact netlink objects for table ip hibernaut_gang.
func BuildRulesetPlan(cfg RulesetConfig) (*RulesetPlan, error) {
	if !cfg.VIPCIDR.IsValid() || !cfg.VIPCIDR.Addr().Is4() {
		return nil, fmt.Errorf("invalid IPv4 VIP CIDR %q", cfg.VIPCIDR)
	}
	if !cfg.SelfVIP.IsValid() || !cfg.SelfVIP.Is4() {
		return nil, fmt.Errorf("invalid IPv4 self VIP %q", cfg.SelfVIP)
	}
	if !cfg.SelfPodIP.IsValid() || !cfg.SelfPodIP.Is4() {
		return nil, fmt.Errorf("invalid IPv4 self Pod IP %q", cfg.SelfPodIP)
	}
	if cfg.Uplink == "" || len(cfg.Uplink) >= unix.IFNAMSIZ {
		return nil, fmt.Errorf("invalid uplink interface name %q", cfg.Uplink)
	}
	cfg.VIPCIDR = cfg.VIPCIDR.Masked()

	// Normalize peer entries deterministically by VIP.
	peers := append([]PeerMapping(nil), cfg.Peers...)
	sort.Slice(peers, func(i, j int) bool {
		return peers[i].VIP.Compare(peers[j].VIP) < 0
	})
	var v2pElems, p2vElems, heldVElems, heldPElems []nftables.SetElement
	peerIPSet := make(map[netip.Addr]struct{}, len(peers)+min(len(cfg.StalePeerIPs), MaxStalePeerIPs))
	seenVIP := make(map[netip.Addr]struct{}, len(peers))
	seenPodIP := make(map[netip.Addr]struct{}, len(peers))
	for _, p := range peers {
		if !p.VIP.IsValid() || !p.VIP.Is4() || !p.PodIP.IsValid() || !p.PodIP.Is4() {
			return nil, fmt.Errorf("invalid IPv4 peer mapping %v -> %v", p.VIP, p.PodIP)
		}
		if p.VIP == cfg.SelfVIP || p.PodIP == cfg.SelfPodIP {
			continue
		}
		if _, dup := seenVIP[p.VIP]; dup {
			return nil, fmt.Errorf("duplicate peer VIP %s", p.VIP)
		}
		if _, dup := seenPodIP[p.PodIP]; dup {
			return nil, fmt.Errorf("duplicate peer Pod IP %s", p.PodIP)
		}
		seenVIP[p.VIP] = struct{}{}
		seenPodIP[p.PodIP] = struct{}{}
		v4 := p.VIP.As4()
		p4 := p.PodIP.As4()
		v2pElems = append(v2pElems, nftables.SetElement{Key: v4[:], Val: p4[:]})
		p2vElems = append(p2vElems, nftables.SetElement{Key: p4[:], Val: v4[:]})
		peerIPSet[p.PodIP] = struct{}{}
		if p.Plug {
			heldVElems = append(heldVElems, nftables.SetElement{Key: v4[:]})
			heldPElems = append(heldPElems, nftables.SetElement{Key: p4[:]})
		}
	}
	// Retain at most MaxStalePeerIPs most-recent unique stale IPv4 addresses not already in peerIPSet.
	var keptStale []netip.Addr
	for i := len(cfg.StalePeerIPs) - 1; i >= 0 && len(keptStale) < MaxStalePeerIPs; i-- {
		stale := cfg.StalePeerIPs[i]
		if !stale.IsValid() || !stale.Is4() || stale == cfg.SelfPodIP {
			continue
		}
		if _, exists := peerIPSet[stale]; exists {
			continue
		}
		peerIPSet[stale] = struct{}{}
		keptStale = append(keptStale, stale)
	}
	slices.Reverse(keptStale)
	cfg.StalePeerIPs = keptStale
	allPeerIPs := make([]netip.Addr, 0, len(peerIPSet))
	for ip := range peerIPSet {
		allPeerIPs = append(allPeerIPs, ip)
	}
	sort.Slice(allPeerIPs, func(i, j int) bool {
		return allPeerIPs[i].Compare(allPeerIPs[j]) < 0
	})
	peerPElems := make([]nftables.SetElement, 0, len(allPeerIPs))
	for _, ip := range allPeerIPs {
		b := ip.As4()
		peerPElems = append(peerPElems, nftables.SetElement{Key: b[:]})
	}
	sortSetByKey(p2vElems)
	sortSetByKey(heldPElems)

	cfg.Peers = peers
	table := &nftables.Table{
		Name:   TableName,
		Family: nftables.TableFamilyIPv4,
	}

	counterNames := []string{CounterVIPLeak, CounterDirectSYN, CounterNonTCP, CounterBadSrc, CounterUnmapped}
	counters := make([]*nftables.CounterObj, 0, len(counterNames))
	for _, name := range counterNames {
		counters = append(counters, &nftables.CounterObj{Table: table, Name: name})
	}

	sV2P := &nftables.Set{Table: table, ID: setIDV2P, Name: setV2P, IsMap: true, KeyType: nftables.TypeIPAddr, DataType: nftables.TypeIPAddr}
	sP2V := &nftables.Set{Table: table, ID: setIDP2V, Name: setP2V, IsMap: true, KeyType: nftables.TypeIPAddr, DataType: nftables.TypeIPAddr}
	sHeldV := &nftables.Set{Table: table, ID: setIDHeldV, Name: setHeldV, KeyType: nftables.TypeIPAddr}
	sHeldP := &nftables.Set{Table: table, ID: setIDHeldP, Name: setHeldP, KeyType: nftables.TypeIPAddr}
	sPeerP := &nftables.Set{Table: table, ID: setIDPeerP, Name: setPeerP, KeyType: nftables.TypeIPAddr}

	sets := []SetPlan{
		{Set: sV2P, Elements: v2pElems},
		{Set: sP2V, Elements: p2vElems},
		{Set: sHeldV, Elements: heldVElems},
		{Set: sHeldP, Elements: heldPElems},
		{Set: sPeerP, Elements: peerPElems},
	}

	policyAccept := nftables.ChainPolicyAccept
	cOut := &nftables.Chain{
		Name:     chainOut,
		Table:    table,
		Type:     nftables.ChainTypeFilter,
		Hooknum:  nftables.ChainHookOutput,
		Priority: nftables.ChainPriorityRaw,
		Policy:   &policyAccept,
	}
	cOutVIP := &nftables.Chain{
		Name:  chainOutVIP,
		Table: table,
	}
	cPre := &nftables.Chain{
		Name:     chainPre,
		Table:    table,
		Type:     nftables.ChainTypeFilter,
		Hooknum:  nftables.ChainHookPrerouting,
		Priority: nftables.ChainPriorityRaw,
		Policy:   &policyAccept,
	}

	net4 := cfg.VIPCIDR.Addr().As4()
	mask4 := prefixMask4(cfg.VIPCIDR.Bits())
	selfVIP4 := cfg.SelfVIP.As4()
	selfPod4 := cfg.SelfPodIP.As4()

	rejectOrDrop := func() expr.Any {
		if cfg.RejectSupported {
			return &expr.Reject{Type: unix.NFT_REJECT_TCP_RST, Code: 0}
		}
		return &expr.Verdict{Kind: expr.VerdictDrop}
	}

	var rules []*nftables.Rule

	// chain out:
	// 1. meta mark 0x48474e31 accept
	rules = append(rules, &nftables.Rule{
		Table: table,
		Chain: cOut,
		Exprs: []expr.Any{
			&expr.Meta{Key: expr.MetaKeyMARK, Register: 1},
			&expr.Cmp{Op: expr.CmpOpEq, Register: 1, Data: binaryutil.NativeEndian.PutUint32(gang.PrimerMark)},
			&expr.Verdict{Kind: expr.VerdictAccept},
		},
	})
	// 2. ip daddr $CIDR ip daddr != $SELF_VIP jump out_vip
	rules = append(rules, &nftables.Rule{
		Table: table,
		Chain: cOut,
		Exprs: []expr.Any{
			loadIPv4(ipv4DstOffset, 1),
			&expr.Bitwise{SourceRegister: 1, DestRegister: 1, Len: 4, Mask: mask4[:], Xor: []byte{0, 0, 0, 0}},
			&expr.Cmp{Op: expr.CmpOpEq, Register: 1, Data: net4[:]},
			loadIPv4(ipv4DstOffset, 1),
			&expr.Cmp{Op: expr.CmpOpNeq, Register: 1, Data: selfVIP4[:]},
			&expr.Verdict{Kind: expr.VerdictJump, Chain: chainOutVIP},
		},
	})
	// 3. ip saddr $SELF_VIP ip daddr != $CIDR counter name vip_leak drop
	rules = append(rules, &nftables.Rule{
		Table: table,
		Chain: cOut,
		Exprs: []expr.Any{
			loadIPv4(ipv4SrcOffset, 1),
			&expr.Cmp{Op: expr.CmpOpEq, Register: 1, Data: selfVIP4[:]},
			loadIPv4(ipv4DstOffset, 1),
			&expr.Bitwise{SourceRegister: 1, DestRegister: 1, Len: 4, Mask: mask4[:], Xor: []byte{0, 0, 0, 0}},
			&expr.Cmp{Op: expr.CmpOpNeq, Register: 1, Data: net4[:]},
			&expr.Objref{Type: unix.NFT_OBJECT_COUNTER, Name: CounterVIPLeak},
			&expr.Verdict{Kind: expr.VerdictDrop},
		},
	})
	// 4. ip daddr @peer_p meta l4proto tcp tcp flags & rst == rst drop
	rules = append(rules, &nftables.Rule{
		Table: table,
		Chain: cOut,
		Exprs: []expr.Any{
			loadIPv4(ipv4DstOffset, 1),
			&expr.Lookup{SourceRegister: 1, SetName: setPeerP, SetID: setIDPeerP},
			&expr.Meta{Key: expr.MetaKeyL4PROTO, Register: 1},
			&expr.Cmp{Op: expr.CmpOpEq, Register: 1, Data: []byte{unix.IPPROTO_TCP}},
			&expr.Payload{OperationType: expr.PayloadLoad, DestRegister: 1, Base: expr.PayloadBaseTransportHeader, Offset: tcpFlagsOffset, Len: 1},
			&expr.Bitwise{SourceRegister: 1, DestRegister: 1, Len: 1, Mask: []byte{tcpFlagRST}, Xor: []byte{0}},
			&expr.Cmp{Op: expr.CmpOpEq, Register: 1, Data: []byte{tcpFlagRST}},
			&expr.Verdict{Kind: expr.VerdictDrop},
		},
	})
	// 5. ip daddr @peer_p meta l4proto tcp tcp flags & (syn | ack) == syn counter name direct_syn reject with tcp reset (or drop)
	rules = append(rules, &nftables.Rule{
		Table: table,
		Chain: cOut,
		Exprs: []expr.Any{
			loadIPv4(ipv4DstOffset, 1),
			&expr.Lookup{SourceRegister: 1, SetName: setPeerP, SetID: setIDPeerP},
			&expr.Meta{Key: expr.MetaKeyL4PROTO, Register: 1},
			&expr.Cmp{Op: expr.CmpOpEq, Register: 1, Data: []byte{unix.IPPROTO_TCP}},
			&expr.Payload{OperationType: expr.PayloadLoad, DestRegister: 1, Base: expr.PayloadBaseTransportHeader, Offset: tcpFlagsOffset, Len: 1},
			&expr.Bitwise{SourceRegister: 1, DestRegister: 1, Len: 1, Mask: []byte{tcpFlagSYN | tcpFlagACK}, Xor: []byte{0}},
			&expr.Cmp{Op: expr.CmpOpEq, Register: 1, Data: []byte{tcpFlagSYN}},
			&expr.Objref{Type: unix.NFT_OBJECT_COUNTER, Name: CounterDirectSYN},
			rejectOrDrop(),
		},
	})

	// chain out_vip:
	// 1. ip daddr @held_v drop
	rules = append(rules, &nftables.Rule{
		Table: table,
		Chain: cOutVIP,
		Exprs: []expr.Any{
			loadIPv4(ipv4DstOffset, 1),
			&expr.Lookup{SourceRegister: 1, SetName: setHeldV, SetID: setIDHeldV},
			&expr.Verdict{Kind: expr.VerdictDrop},
		},
	})
	// 2. meta l4proto != tcp counter name non_tcp drop
	rules = append(rules, &nftables.Rule{
		Table: table,
		Chain: cOutVIP,
		Exprs: []expr.Any{
			&expr.Meta{Key: expr.MetaKeyL4PROTO, Register: 1},
			&expr.Cmp{Op: expr.CmpOpNeq, Register: 1, Data: []byte{unix.IPPROTO_TCP}},
			&expr.Objref{Type: unix.NFT_OBJECT_COUNTER, Name: CounterNonTCP},
			&expr.Verdict{Kind: expr.VerdictDrop},
		},
	})
	// 3. ip saddr != $SELF_VIP counter name bad_src reject with tcp reset (or drop)
	rules = append(rules, &nftables.Rule{
		Table: table,
		Chain: cOutVIP,
		Exprs: []expr.Any{
			loadIPv4(ipv4SrcOffset, 1),
			&expr.Cmp{Op: expr.CmpOpNeq, Register: 1, Data: selfVIP4[:]},
			&expr.Objref{Type: unix.NFT_OBJECT_COUNTER, Name: CounterBadSrc},
			rejectOrDrop(),
		},
	})
	// 4. lookup v2p BEFORE any rewrite; update IPv4 dst, IPv4 src, IPv4 checksum, and L4 pseudo-header checksum.
	rules = append(rules, &nftables.Rule{
		Table: table,
		Chain: cOutVIP,
		Exprs: []expr.Any{
			loadIPv4(ipv4DstOffset, 1),
			&expr.Lookup{SourceRegister: 1, DestRegister: 2, IsDestRegSet: true, SetName: setV2P, SetID: setIDV2P},
			writeIPv4WithCsum(ipv4DstOffset, 2),
			&expr.Immediate{Register: 1, Data: selfPod4[:]},
			writeIPv4WithCsum(ipv4SrcOffset, 1),
			&expr.Notrack{},
			&expr.Verdict{Kind: expr.VerdictAccept},
		},
	})
	// 5. counter name unmapped drop
	rules = append(rules, &nftables.Rule{
		Table: table,
		Chain: cOutVIP,
		Exprs: []expr.Any{
			&expr.Objref{Type: unix.NFT_OBJECT_COUNTER, Name: CounterUnmapped},
			&expr.Verdict{Kind: expr.VerdictDrop},
		},
	})

	// chain pre:
	// 1. iifname != $UPLINK accept
	rules = append(rules, &nftables.Rule{
		Table: table,
		Chain: cPre,
		Exprs: []expr.Any{
			&expr.Meta{Key: expr.MetaKeyIIFNAME, Register: 1},
			&expr.Cmp{Op: expr.CmpOpNeq, Register: 1, Data: ifnameBytes(cfg.Uplink)},
			&expr.Verdict{Kind: expr.VerdictAccept},
		},
	})
	// 2. ip saddr @held_p drop
	rules = append(rules, &nftables.Rule{
		Table: table,
		Chain: cPre,
		Exprs: []expr.Any{
			loadIPv4(ipv4SrcOffset, 1),
			&expr.Lookup{SourceRegister: 1, SetName: setHeldP, SetID: setIDHeldP},
			&expr.Verdict{Kind: expr.VerdictDrop},
		},
	})
	// 3. meta l4proto tcp ip daddr $SELF_POD lookup p2v BEFORE rewrite, rewrite src/dst with csum, notrack
	rules = append(rules, &nftables.Rule{
		Table: table,
		Chain: cPre,
		Exprs: []expr.Any{
			&expr.Meta{Key: expr.MetaKeyL4PROTO, Register: 1},
			&expr.Cmp{Op: expr.CmpOpEq, Register: 1, Data: []byte{unix.IPPROTO_TCP}},
			loadIPv4(ipv4DstOffset, 1),
			&expr.Cmp{Op: expr.CmpOpEq, Register: 1, Data: selfPod4[:]},
			loadIPv4(ipv4SrcOffset, 1),
			&expr.Lookup{SourceRegister: 1, DestRegister: 2, IsDestRegSet: true, SetName: setP2V, SetID: setIDP2V},
			writeIPv4WithCsum(ipv4SrcOffset, 2),
			&expr.Immediate{Register: 1, Data: selfVIP4[:]},
			writeIPv4WithCsum(ipv4DstOffset, 1),
			&expr.Notrack{},
		},
	})

	return &RulesetPlan{
		Config:   cfg,
		Table:    table,
		Counters: counters,
		Sets:     sets,
		Chains:   []*nftables.Chain{cOut, cOutVIP, cPre},
		Rules:    rules,
	}, nil
}

type nftBatchConn interface {
	AddTable(*nftables.Table) *nftables.Table
	DelTable(*nftables.Table)
	AddObject(nftables.Obj) nftables.Obj
	AddSet(*nftables.Set, []nftables.SetElement) error
	SetAddElements(*nftables.Set, []nftables.SetElement) error
	AddChain(*nftables.Chain) *nftables.Chain
	AddRule(*nftables.Rule) *nftables.Rule
	Flush() error
	CloseLasting() error
}

func openNFTBatchConn(fd int) (nftBatchConn, error) {
	return nftables.New(nftables.WithNetNSFd(fd))
}

// IsRejectUnsupportedError reports whether err reflects a kernel lacking nft_reject
// support for the requested expression or hook (missing module or unsupported operation).
func IsRejectUnsupportedError(err error) bool {
	if err == nil {
		return false
	}
	if errors.Is(err, unix.EPERM) || errors.Is(err, unix.EACCES) {
		return false
	}
	return errors.Is(err, unix.ENOENT) || errors.Is(err, unix.EOPNOTSUPP) || errors.Is(err, unix.ENOTSUP)
}

// ApplyRuleset installs plan inside ns as one atomic nf_tables transaction, falling back
// atomically to scoped drop if the kernel rejects nft_reject with a known unsupported error.
func ApplyRuleset(ns *NetNS, plan *RulesetPlan) error {
	_, err := ApplyRulesetWithFallback(ns, plan)
	return err
}

// ApplyRulesetWithFallback installs plan inside ns as one atomic nf_tables transaction.
// When plan.Config.RejectSupported is true and Flush fails with IsRejectUnsupportedError,
// it rebuilds the plan with RejectSupported=false (scoped drop) and retries atomically on
// a fresh connection, returning usedDropFallback=true on success.
func ApplyRulesetWithFallback(ns *NetNS, plan *RulesetPlan) (usedDropFallback bool, err error) {
	if ns == nil {
		return false, fmt.Errorf("apply nft ruleset: nil or closed netns")
	}
	if plan == nil || plan.Table == nil {
		return false, fmt.Errorf("apply nft ruleset: nil plan")
	}
	ns.mu.RLock()
	defer ns.mu.RUnlock()
	if ns.fd < 0 {
		return false, fmt.Errorf("apply nft ruleset: nil or closed netns")
	}
	fd := ns.fd
	return applyRulesetWithOpener(plan, func() (nftBatchConn, error) {
		return openNFTBatchConn(fd)
	})
}

func applyRulesetWithOpener(plan *RulesetPlan, openFn func() (nftBatchConn, error)) (bool, error) {
	err := applyRulesetOnce(plan, openFn)
	if err == nil {
		return false, nil
	}
	if !plan.Config.RejectSupported || !IsRejectUnsupportedError(err) {
		return false, err
	}
	dropCfg := plan.Config
	dropCfg.RejectSupported = false
	dropPlan, buildErr := BuildRulesetPlan(dropCfg)
	if buildErr != nil {
		return false, fmt.Errorf("build scoped-drop fallback nft plan after %v: %w", err, buildErr)
	}
	if fbErr := applyRulesetOnce(dropPlan, openFn); fbErr != nil {
		return false, fmt.Errorf("apply scoped-drop fallback nft table %s after %v: %w", TableName, err, fbErr)
	}
	return true, nil
}

func applyRulesetOnce(plan *RulesetPlan, openFn func() (nftBatchConn, error)) error {
	conn, err := openFn()
	if err != nil {
		return fmt.Errorf("open nftables conn: %w", err)
	}
	defer func() {
		_ = conn.CloseLasting()
	}()

	// AddTable + DelTable + AddTable guarantees atomic replacement even on first install.
	conn.AddTable(plan.Table)
	conn.DelTable(plan.Table)
	conn.AddTable(plan.Table)

	for _, c := range plan.Counters {
		cp := *c
		conn.AddObject(&cp)
	}
	for _, sp := range plan.Sets {
		setCopy := *sp.Set
		if err := conn.AddSet(&setCopy, nil); err != nil {
			return fmt.Errorf("stage nft set %s: %w", sp.Set.Name, err)
		}
		for start := 0; start < len(sp.Elements); start += MaxSetElementsPerChunk {
			end := min(start+MaxSetElementsPerChunk, len(sp.Elements))
			if err := conn.SetAddElements(&setCopy, sp.Elements[start:end]); err != nil {
				return fmt.Errorf("stage nft set %s elements [%d:%d]: %w", sp.Set.Name, start, end, err)
			}
		}
	}
	for _, ch := range plan.Chains {
		chCopy := *ch
		conn.AddChain(&chCopy)
	}
	for _, r := range plan.Rules {
		rCopy := *r
		conn.AddRule(&rCopy)
	}
	if err := conn.Flush(); err != nil {
		return fmt.Errorf("flush nft table %s: %w", TableName, err)
	}
	return nil
}

// ProbeRejectSupport tests once whether the kernel supports nft reject with tcp reset
// inside a freshly created ephemeral CLONE_NEWNET network namespace, never touching any
// live host or Pod network namespace. It returns false if namespace creation or the
// probe fails so callers safely default to scoped drop.
func ProbeRejectSupport() bool {
	return probeRejectSupportWith(openEphemeralNetNS, openNFTBatchConn)
}

func probeRejectSupportWith(openNS func() (int, error), openConn func(int) (nftBatchConn, error)) bool {
	fd, err := openNS()
	if err != nil || fd < 0 {
		return false
	}
	defer func() {
		_ = unix.Close(fd)
	}()
	conn, err := openConn(fd)
	if err != nil {
		return false
	}
	defer func() {
		_ = conn.CloseLasting()
	}()
	return probeRejectSupportOnConn(conn)
}

func probeRejectSupportOnConn(conn nftBatchConn) bool {
	t := &nftables.Table{Name: probeTableName, Family: nftables.TableFamilyIPv4}
	ch := buildRejectProbeChain(t)
	conn.AddTable(t)
	conn.AddChain(ch)
	conn.AddRule(&nftables.Rule{
		Table: t,
		Chain: ch,
		Exprs: []expr.Any{
			loadIPv4(ipv4DstOffset, 1),
			&expr.Cmp{Op: expr.CmpOpEq, Register: 1, Data: []byte{0, 0, 0, 0}},
			&expr.Meta{Key: expr.MetaKeyL4PROTO, Register: 1},
			&expr.Cmp{Op: expr.CmpOpEq, Register: 1, Data: []byte{unix.IPPROTO_TCP}},
			&expr.Reject{Type: unix.NFT_REJECT_TCP_RST, Code: 0},
		},
	})
	if err := conn.Flush(); err != nil {
		return false
	}
	conn.DelTable(t)
	_ = conn.Flush()
	return true
}

func openEphemeralNetNS() (int, error) {
	type result struct {
		fd  int
		err error
	}
	ch := make(chan result, 1)
	go func() {
		runtime.LockOSThread()
		tidPath := fmt.Sprintf("/proc/self/task/%d/ns/net", unix.Gettid())
		origFD, err := unix.Open(tidPath, unix.O_RDONLY|unix.O_CLOEXEC, 0)
		if err != nil {
			runtime.UnlockOSThread()
			ch <- result{fd: -1, err: fmt.Errorf("open caller netns: %w", err)}
			return
		}
		defer func() {
			_ = unix.Close(origFD)
		}()
		var origSt unix.Stat_t
		if err := unix.Fstat(origFD, &origSt); err != nil {
			runtime.UnlockOSThread()
			ch <- result{fd: -1, err: fmt.Errorf("stat caller netns: %w", err)}
			return
		}
		if err := unix.Unshare(unix.CLONE_NEWNET); err != nil {
			runtime.UnlockOSThread()
			ch <- result{fd: -1, err: fmt.Errorf("unshare CLONE_NEWNET: %w", err)}
			return
		}
		probeFD, openErr := unix.Open(tidPath, unix.O_RDONLY|unix.O_CLOEXEC, 0)
		if restoreErr := unix.Setns(origFD, unix.CLONE_NEWNET); restoreErr == nil {
			runtime.UnlockOSThread()
		}
		// Leave the OS thread locked if restoring origFD failed so Go terminates it.
		if openErr != nil {
			ch <- result{fd: -1, err: fmt.Errorf("open ephemeral netns: %w", openErr)}
			return
		}
		var probeSt unix.Stat_t
		if err := unix.Fstat(probeFD, &probeSt); err != nil {
			_ = unix.Close(probeFD)
			ch <- result{fd: -1, err: fmt.Errorf("stat ephemeral netns: %w", err)}
			return
		}
		if probeSt.Dev == origSt.Dev && probeSt.Ino == origSt.Ino {
			_ = unix.Close(probeFD)
			ch <- result{fd: -1, err: fmt.Errorf("ephemeral netns matches caller netns inode %d", probeSt.Ino)}
			return
		}
		var hostSt unix.Stat_t
		if err := unix.Stat(hostNetNSPath, &hostSt); err == nil && probeSt.Dev == hostSt.Dev && probeSt.Ino == hostSt.Ino {
			_ = unix.Close(probeFD)
			ch <- result{fd: -1, err: fmt.Errorf("ephemeral netns matches host netns inode %d", probeSt.Ino)}
			return
		}
		ch <- result{fd: probeFD}
	}()
	res := <-ch
	return res.fd, res.err
}

func buildRejectProbeChain(t *nftables.Table) *nftables.Chain {
	policyAccept := nftables.ChainPolicyAccept
	return &nftables.Chain{
		Name:     "probe",
		Table:    t,
		Type:     nftables.ChainTypeFilter,
		Hooknum:  nftables.ChainHookOutput,
		Priority: nftables.ChainPriorityRaw,
		Policy:   &policyAccept,
	}
}

// ReadCounters returns the current packet counts for table ip hibernaut_gang inside ns.
func ReadCounters(ns *NetNS) (CounterSnapshot, error) {
	var snap CounterSnapshot
	if ns == nil {
		return snap, fmt.Errorf("read nft counters: nil or closed netns")
	}
	ns.mu.RLock()
	defer ns.mu.RUnlock()
	if ns.fd < 0 {
		return snap, fmt.Errorf("read nft counters: nil or closed netns")
	}
	conn, err := nftables.New(nftables.WithNetNSFd(ns.fd))
	if err != nil {
		return snap, fmt.Errorf("open nftables conn: %w", err)
	}
	defer func() {
		_ = conn.CloseLasting()
	}()
	objs, err := conn.GetObjects(&nftables.Table{Name: TableName, Family: nftables.TableFamilyIPv4})
	if err != nil {
		return snap, err
	}
	for _, o := range objs {
		co, ok := o.(*nftables.CounterObj)
		if !ok {
			continue
		}
		switch co.Name {
		case CounterVIPLeak:
			snap.VIPLeak = co.Packets
		case CounterDirectSYN:
			snap.DirectSYN = co.Packets
		case CounterNonTCP:
			snap.NonTCP = co.Packets
		case CounterBadSrc:
			snap.BadSrc = co.Packets
		case CounterUnmapped:
			snap.Unmapped = co.Packets
		}
	}
	return snap, nil
}

// FormatCanonical renders plan into its canonical deterministic nft text form for diagnostics and tests.
func FormatCanonical(plan *RulesetPlan) string {
	if plan == nil {
		return ""
	}
	cfg := plan.Config
	rejectAction := "drop"
	if cfg.RejectSupported {
		rejectAction = "reject with tcp reset"
	}
	var b strings.Builder
	fmt.Fprintf(&b, "table ip %s {\n", TableName)
	fmt.Fprintf(&b, "  map %s { type ipv4_addr : ipv4_addr; }\n", setV2P)
	fmt.Fprintf(&b, "  map %s { type ipv4_addr : ipv4_addr; }\n", setP2V)
	fmt.Fprintf(&b, "  set %s { type ipv4_addr; }\n", setHeldV)
	fmt.Fprintf(&b, "  set %s { type ipv4_addr; }\n", setHeldP)
	fmt.Fprintf(&b, "  set %s { type ipv4_addr; }\n", setPeerP)
	fmt.Fprintf(&b, "  counter %s {}; counter %s {}; counter %s {}; counter %s {}; counter %s {}\n",
		CounterVIPLeak, CounterDirectSYN, CounterNonTCP, CounterBadSrc, CounterUnmapped)
	fmt.Fprintf(&b, "  chain %s { type filter hook output priority raw; policy accept;\n", chainOut)
	fmt.Fprintf(&b, "    meta mark 0x%08x accept\n", gang.PrimerMark)
	fmt.Fprintf(&b, "    ip daddr %s ip daddr != %s jump %s\n", cfg.VIPCIDR, cfg.SelfVIP, chainOutVIP)
	fmt.Fprintf(&b, "    ip saddr %s ip daddr != %s counter name %s drop\n", cfg.SelfVIP, cfg.VIPCIDR, CounterVIPLeak)
	fmt.Fprintf(&b, "    ip daddr @%s tcp flags & rst == rst drop\n", setPeerP)
	fmt.Fprintf(&b, "    ip daddr @%s tcp flags & (syn | ack) == syn counter name %s %s\n", setPeerP, CounterDirectSYN, rejectAction)
	b.WriteString("  }\n")
	fmt.Fprintf(&b, "  chain %s {\n", chainOutVIP)
	fmt.Fprintf(&b, "    ip daddr @%s drop\n", setHeldV)
	fmt.Fprintf(&b, "    meta l4proto != tcp counter name %s drop\n", CounterNonTCP)
	fmt.Fprintf(&b, "    ip saddr != %s counter name %s %s\n", cfg.SelfVIP, CounterBadSrc, rejectAction)
	fmt.Fprintf(&b, "    ip daddr set ip daddr map @%s ip saddr set %s notrack accept\n", setV2P, cfg.SelfPodIP)
	fmt.Fprintf(&b, "    counter name %s drop\n", CounterUnmapped)
	b.WriteString("  }\n")
	fmt.Fprintf(&b, "  chain %s { type filter hook prerouting priority raw; policy accept;\n", chainPre)
	fmt.Fprintf(&b, "    iifname != %q accept\n", cfg.Uplink)
	fmt.Fprintf(&b, "    ip saddr @%s drop\n", setHeldP)
	fmt.Fprintf(&b, "    meta l4proto tcp ip daddr %s ip saddr set ip saddr map @%s ip daddr set %s notrack\n", cfg.SelfPodIP, setP2V, cfg.SelfVIP)
	b.WriteString("  }\n")
	b.WriteString("}\n")
	return b.String()
}

func loadIPv4(offset, dstReg uint32) *expr.Payload {
	return &expr.Payload{
		OperationType: expr.PayloadLoad,
		DestRegister:  dstReg,
		Base:          expr.PayloadBaseNetworkHeader,
		Offset:        offset,
		Len:           4,
	}
}

func writeIPv4WithCsum(offset, srcReg uint32) *expr.Payload {
	return &expr.Payload{
		OperationType:  expr.PayloadWrite,
		SourceRegister: srcReg,
		Base:           expr.PayloadBaseNetworkHeader,
		Offset:         offset,
		Len:            4,
		CsumType:       expr.CsumTypeInet,
		CsumOffset:     ipv4HeaderCsumOffset,
		CsumFlags:      unix.NFT_PAYLOAD_L4CSUM_PSEUDOHDR,
	}
}

func prefixMask4(bits int) [4]byte {
	var m uint32
	if bits > 0 {
		m = ^uint32(0) << (32 - bits)
	}
	var out [4]byte
	binary.BigEndian.PutUint32(out[:], m)
	return out
}

func ifnameBytes(name string) []byte {
	buf := make([]byte, unix.IFNAMSIZ)
	copy(buf, name)
	return buf
}

func sortSetByKey(elems []nftables.SetElement) {
	sort.Slice(elems, func(i, j int) bool {
		return slices.Compare(elems[i].Key, elems[j].Key) < 0
	})
}
