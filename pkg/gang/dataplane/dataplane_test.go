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
	"net/netip"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"
	"unsafe"

	"github.com/google/nftables"
	"github.com/google/nftables/expr"
	"golang.org/x/sys/unix"
)

func TestNetNSConcurrentFDWithNetNSAndClose(t *testing.T) {
	fd, err := unix.Open("/dev/null", unix.O_RDONLY|unix.O_CLOEXEC, 0)
	if err != nil {
		t.Fatalf("open /dev/null: %v", err)
	}
	ns := &NetNS{fd: fd, label: "test-dev-null"}
	var wg sync.WaitGroup
	start := make(chan struct{})
	for range 4 {
		wg.Add(1)
		go func() {
			defer wg.Done()
			<-start
			for range 20 {
				_ = ns.FD()
				_ = WithNetNS(ns, func() error { return nil })
			}
		}()
	}
	wg.Add(1)
	go func() {
		defer wg.Done()
		<-start
		_ = ns.Close()
		_ = ns.Close()
	}()
	close(start)
	wg.Wait()
	if got := ns.FD(); got != -1 {
		t.Fatalf("expected closed NetNS.FD() = -1, got %d", got)
	}
	if err := WithNetNS(ns, func() error { return nil }); err == nil {
		t.Fatal("expected WithNetNS on closed NetNS to fail")
	}
}

func TestBuildRulesetPlanChecksumsOrderAndDegrade(t *testing.T) {
	cfg := RulesetConfig{
		VIPCIDR:   netip.MustParsePrefix("198.18.0.0/24"),
		SelfVIP:   netip.MustParseAddr("198.18.0.1"),
		SelfPodIP: netip.MustParseAddr("10.116.0.10"),
		Uplink:    "eth0",
		Peers: []PeerMapping{
			{VIP: netip.MustParseAddr("198.18.0.2"), PodIP: netip.MustParseAddr("10.116.0.11"), Plug: true},
		},
		StalePeerIPs:    []netip.Addr{netip.MustParseAddr("10.116.0.99")},
		RejectSupported: true,
	}
	plan, err := BuildRulesetPlan(cfg)
	if err != nil {
		t.Fatalf("BuildRulesetPlan failed: %v", err)
	}

	// Verify primer mark accept is rule 0 in chain out.
	if len(plan.Rules) != 13 {
		t.Fatalf("expected 13 rules across 3 chains, got %d", len(plan.Rules))
	}
	firstMeta, ok := plan.Rules[0].Exprs[0].(*expr.Meta)
	if !ok || firstMeta.Key != expr.MetaKeyMARK {
		t.Fatalf("expected first out rule to match meta mark, got %T", plan.Rules[0].Exprs[0])
	}

	// Verify lookup-before-rewrite and checksum flags on every PayloadWrite (out_vip and pre).
	writeCount := 0
	for _, r := range plan.Rules {
		sawLookup := false
		for _, e := range r.Exprs {
			if lk, isLk := e.(*expr.Lookup); isLk && lk.IsDestRegSet {
				sawLookup = true
			}
			if pw, isPW := e.(*expr.Payload); isPW && pw.OperationType == expr.PayloadWrite {
				writeCount++
				if !sawLookup {
					t.Fatalf("chain %s executes PayloadWrite before map Lookup", r.Chain.Name)
				}
				if pw.CsumType != expr.CsumTypeInet || pw.CsumOffset != 10 || pw.CsumFlags != unix.NFT_PAYLOAD_L4CSUM_PSEUDOHDR {
					t.Fatalf("chain %s PayloadWrite offset %d bad csum: type=%v off=%d flags=%#x",
						r.Chain.Name, pw.Offset, pw.CsumType, pw.CsumOffset, pw.CsumFlags)
				}
			}
		}
	}
	if writeCount != 4 {
		t.Fatalf("expected 4 IPv4 PayloadWrite expressions (2 egress + 2 ingress), got %d", writeCount)
	}

	canon := FormatCanonical(plan)
	for _, want := range []string{
		"table ip hibernaut_gang {",
		"meta mark 0x48474e31 accept",
		"reject with tcp reset",
		"ip daddr set ip daddr map @v2p ip saddr set 10.116.0.10 notrack accept",
		`iifname != "eth0" accept`,
	} {
		if !strings.Contains(canon, want) {
			t.Fatalf("canonical output missing %q:\n%s", want, canon)
		}
	}

	// Verify reject degrades to drop when RejectSupported is false.
	cfg.RejectSupported = false
	dropPlan, err := BuildRulesetPlan(cfg)
	if err != nil {
		t.Fatalf("BuildRulesetPlan(drop) failed: %v", err)
	}
	for _, r := range dropPlan.Rules {
		for _, e := range r.Exprs {
			if _, isRej := e.(*expr.Reject); isRej {
				t.Fatalf("found expr.Reject when RejectSupported=false in chain %s", r.Chain.Name)
			}
		}
	}
	if strings.Contains(FormatCanonical(dropPlan), "reject with tcp reset") {
		t.Fatalf("canonical drop output still contains reject")
	}
}

func TestBuildBareSYNChecksums(t *testing.T) {
	src := netip.MustParseAddr("10.116.0.10")
	dst := netip.MustParseAddr("10.116.0.11")
	pkt, err := BuildBareSYN(src, dst, 40000, 29500, 12345)
	if err != nil {
		t.Fatalf("BuildBareSYN: %v", err)
	}
	if len(pkt) != 40 {
		t.Fatalf("got len %d, want 40", len(pkt))
	}
	if got := inetChecksum(pkt[:20]); got != 0 {
		t.Fatalf("IPv4 header checksum verify = %#x, want 0", got)
	}
	if got := tcpChecksum(src.As4(), dst.As4(), pkt[20:40]); got != 0 {
		t.Fatalf("TCP checksum verify = %#x, want 0", got)
	}
	if pkt[33] != tcpFlagSYN {
		t.Fatalf("TCP flags = %#x, want SYN (%#x)", pkt[33], tcpFlagSYN)
	}
	if binary.BigEndian.Uint16(pkt[20:22]) != 40000 || binary.BigEndian.Uint16(pkt[22:24]) != 29500 {
		t.Fatalf("unexpected TCP ports")
	}
}

func TestCheckMSSAndSockDiagParsing(t *testing.T) {
	if got := ExpectedMinMSS(1460, 1420); got != 1408 {
		t.Fatalf("ExpectedMinMSS(1460, 1420) = %d, want 1408", got)
	}
	if got := ExpectedMinMSS(1460, 1400); got != 1388 {
		t.Fatalf("ExpectedMinMSS(1460, 1400) = %d, want 1388", got)
	}
	okSocks := []TCPSocket{{HasTCPInfo: true, SndMSS: 1408, AdvMSS: 1420}}
	if low, _ := CheckMSS(okSocks, 1460, 0); low != nil {
		t.Fatalf("expected MSS 1408 to pass, got low=%+v", low)
	}
	badSocks := []TCPSocket{{HasTCPInfo: true, SndMSS: 524, AdvMSS: 1420}}
	if low, floor := CheckMSS(badSocks, 1460, 0); low == nil || floor != 1408 {
		t.Fatalf("expected MSS 524 to fail against 1408, got low=%+v floor=%d", low, floor)
	}
	if !SocketsDrained([]TCPSocket{{WQueue: 0, Unacked: 0, NotsentBytes: 0}}) {
		t.Fatalf("expected drained")
	}
	if SocketsDrained([]TCPSocket{{Unacked: 1}}) {
		t.Fatalf("expected undrained when Unacked=1")
	}

	// Verify v4-mapped IPv6 decoding.
	var mapped [16]byte
	mapped[10], mapped[11] = 0xff, 0xff
	copy(mapped[12:16], []byte{198, 18, 0, 2})
	addr, ok := decodeDiagIPv4(unix.AF_INET6, mapped[:])
	if !ok || addr.String() != "198.18.0.2" {
		t.Fatalf("decodeDiagIPv4 v4-mapped = %v (%v), want 198.18.0.2", addr, ok)
	}
}

func TestApplyTCPSysctlsAtomic(t *testing.T) {
	dir := t.TempDir()
	retries := filepath.Join(dir, "tcp_retries2")
	rto := filepath.Join(dir, "tcp_rto_max_ms")
	if err := os.WriteFile(retries, []byte("15\n"), 0o644); err != nil {
		t.Fatal(err)
	}
	// Missing tcp_rto_max_ms leaves tcp_retries2 untouched.
	supported, err := applyTCPSysctlsAt(retries, rto)
	if err != nil || supported {
		t.Fatalf("got supported=%v err=%v, want false nil", supported, err)
	}
	got, _ := os.ReadFile(retries)
	if strings.TrimSpace(string(got)) != "15" {
		t.Fatalf("tcp_retries2 changed to %q when rto_max absent", string(got))
	}
	// Present tcp_rto_max_ms updates both.
	if err := os.WriteFile(rto, []byte("120000\n"), 0o644); err != nil {
		t.Fatal(err)
	}
	supported, err = applyTCPSysctlsAt(retries, rto)
	if err != nil || !supported {
		t.Fatalf("got supported=%v err=%v, want true nil", supported, err)
	}
	gotR, _ := os.ReadFile(retries)
	gotM, _ := os.ReadFile(rto)
	if strings.TrimSpace(string(gotR)) != "255" || strings.TrimSpace(string(gotM)) != "5000" {
		t.Fatalf("unexpected sysctls retries=%q rto=%q", string(gotR), string(gotM))
	}
}

func TestTCPInfoOffsetsRouteFlagsAndRejectProbeChain(t *testing.T) {
	var info unix.TCPInfo
	notsentOff := unsafe.Offsetof(info.Notsent_bytes)
	segsOutOff := unsafe.Offsetof(info.Segs_out)
	if notsentOff == segsOutOff || notsentOff != 144 {
		t.Fatalf("unexpected unix.TCPInfo offsets: notsent=%d segs_out=%d", notsentOff, segsOutOff)
	}
	info.Snd_mss = 1408
	info.Advmss = 1420
	info.Unacked = 4
	info.Segs_out = 999
	info.Bytes_acked = 123456789
	info.Notsent_bytes = 2048
	raw := unsafe.Slice((*byte)(unsafe.Pointer(&info)), int(unsafe.Sizeof(info)))
	var sock TCPSocket
	parseTCPInfo(raw, &sock)
	if !sock.HasTCPInfo || sock.NotsentBytes != 2048 || sock.BytesAcked != 123456789 || sock.Unacked != 4 {
		t.Fatalf("parseTCPInfo mismatch: %+v", sock)
	}

	gotFlags := maskCopiedRouteFlags(unix.RTNH_F_ONLINK | unix.RTNH_F_LINKDOWN | unix.RTNH_F_DEAD)
	if gotFlags != unix.RTNH_F_ONLINK {
		t.Fatalf("maskCopiedRouteFlags = %#x, want RTNH_F_ONLINK (%#x)", gotFlags, unix.RTNH_F_ONLINK)
	}

	tbl := &nftables.Table{Name: probeTableName, Family: nftables.TableFamilyIPv4}
	ch := buildRejectProbeChain(tbl)
	if ch.Type != nftables.ChainTypeFilter || ch.Hooknum != nftables.ChainHookOutput || ch.Priority != nftables.ChainPriorityRaw || ch.Policy == nil || *ch.Policy != nftables.ChainPolicyAccept {
		t.Fatalf("unexpected reject probe chain: %+v", ch)
	}
}

func TestMonitorAndPrimeBytesAckedAndInitialPrime(t *testing.T) {
	selfVIP := netip.MustParseAddr("198.18.0.1")
	peerVIP := netip.MustParseAddr("198.18.0.2")
	selfPod := netip.MustParseAddr("10.116.0.1")
	peerPod := netip.MustParseAddr("10.116.0.2")
	vipToPod := map[netip.Addr]netip.Addr{peerVIP: peerPod}

	// Advancing BytesAcked with steady Unacked sends only the initial prime at open and never stalls.
	var mu sync.Mutex
	now := time.Unix(1700000000, 0)
	acked := uint64(100)
	polls := 0
	primes := 0
	ctx, cancel := context.WithCancel(context.Background())
	err := monitorAndPrimeLoop(ctx, func() ([]TCPSocket, error) {
		mu.Lock()
		defer mu.Unlock()
		polls++
		acked += 1024
		now = now.Add(time.Second)
		if polls >= 15 {
			cancel()
		}
		return []TCPSocket{{DstIP: peerVIP, SrcPort: 40000, DstPort: 29500, Unacked: 8, BytesAcked: acked}}, nil
	}, func(_, _ netip.Addr, _, _ uint16) error {
		mu.Lock()
		primes++
		mu.Unlock()
		return nil
	}, selfVIP, selfPod, vipToPod, 2*time.Second, 10*time.Second, time.Millisecond, func() time.Time {
		mu.Lock()
		defer mu.Unlock()
		return now
	}, nil, nil)
	if err != nil {
		t.Fatalf("unexpected error on progressing flow: %v", err)
	}
	if primes != 1 {
		t.Fatalf("expected exactly 1 initial prime, got %d", primes)
	}

	// Flat BytesAcked with Unacked > 0 sends initial prime, reactive prime after stallWait, then ErrMidstreamBlocked.
	now = time.Unix(1700000000, 0)
	primes = 0
	err = monitorAndPrimeLoop(context.Background(), func() ([]TCPSocket, error) {
		now = now.Add(time.Second)
		return []TCPSocket{{DstIP: peerVIP, SrcPort: 40000, DstPort: 29500, Unacked: 8, BytesAcked: 500}}, nil
	}, func(_, _ netip.Addr, _, _ uint16) error {
		primes++
		return nil
	}, selfVIP, selfPod, vipToPod, 2*time.Second, 10*time.Second, time.Millisecond, func() time.Time {
		return now
	}, nil, nil)
	if !errors.Is(err, ErrMidstreamBlocked) || primes != 2 {
		t.Fatalf("expected ErrMidstreamBlocked with 2 primes, got err=%v primes=%d", err, primes)
	}

	// Cancelled ctx ignores list error cleanly.
	cCtx, cCancel := context.WithCancel(context.Background())
	err = monitorAndPrimeLoop(cCtx, func() ([]TCPSocket, error) {
		cCancel()
		return nil, unix.EBADF
	}, func(_, _ netip.Addr, _, _ uint16) error { return nil }, selfVIP, selfPod, vipToPod, 2*time.Second, 10*time.Second, time.Millisecond, time.Now, nil, nil)
	if err != nil {
		t.Fatalf("expected nil on cancelled ctx, got %v", err)
	}

	// Stall timer stays paused while isRunning returns false (PhaseResuming), then triggers once Running.
	now = time.Unix(1700000000, 0)
	polls = 0
	primes = 0
	running := false
	err = monitorAndPrimeLoop(context.Background(), func() ([]TCPSocket, error) {
		polls++
		now = now.Add(time.Second)
		if polls == 20 {
			running = true
		}
		return []TCPSocket{{DstIP: peerVIP, SrcPort: 40000, DstPort: 29500, Unacked: 8, BytesAcked: 500}}, nil
	}, func(_, _ netip.Addr, _, _ uint16) error {
		primes++
		return nil
	}, selfVIP, selfPod, vipToPod, 2*time.Second, 10*time.Second, time.Millisecond, func() time.Time {
		return now
	}, func() bool {
		return running
	}, nil)
	if !errors.Is(err, ErrMidstreamBlocked) || primes != 2 || polls < 31 {
		t.Fatalf("expected stall deferred until Running, got err=%v primes=%d polls=%d", err, primes, polls)
	}
}

func TestMonitorAndPrimeRetriesListAndIsolatesSendErrors(t *testing.T) {
	selfVIP := netip.MustParseAddr("198.18.0.1")
	peerVIP := netip.MustParseAddr("198.18.0.2")
	selfPod := netip.MustParseAddr("10.116.0.1")
	peerPod := netip.MustParseAddr("10.116.0.2")
	vipToPod := map[netip.Addr]netip.Addr{peerVIP: peerPod}

	t.Run("transient_list_error_recovers", func(t *testing.T) {
		now := time.Unix(1700000000, 0)
		polls := 0
		primes := 0
		ctx, cancel := context.WithCancel(context.Background())
		err := monitorAndPrimeLoop(ctx, func() ([]TCPSocket, error) {
			polls++
			now = now.Add(time.Second)
			if polls <= 2 {
				return nil, unix.EAGAIN
			}
			if polls >= 5 {
				cancel()
			}
			return []TCPSocket{{DstIP: peerVIP, SrcPort: 40000, DstPort: 29500, Unacked: 1, BytesAcked: uint64(polls * 100)}}, nil
		}, func(_, _ netip.Addr, _, _ uint16) error {
			primes++
			return nil
		}, selfVIP, selfPod, vipToPod, 2*time.Second, 10*time.Second, time.Millisecond, func() time.Time {
			return now
		}, nil, nil)
		if err != nil || primes != 1 || polls < 5 {
			t.Fatalf("expected recovery after transient list errors, got err=%v primes=%d polls=%d", err, primes, polls)
		}
	})

	t.Run("persistent_list_error_surfaces_without_midstream_blocked", func(t *testing.T) {
		now := time.Unix(1700000000, 0)
		polls := 0
		err := monitorAndPrimeLoop(context.Background(), func() ([]TCPSocket, error) {
			polls++
			now = now.Add(time.Second)
			return nil, unix.ENOBUFS
		}, func(_, _ netip.Addr, _, _ uint16) error {
			return nil
		}, selfVIP, selfPod, vipToPod, 2*time.Second, 10*time.Second, time.Millisecond, func() time.Time {
			return now
		}, nil, nil)
		if !errors.Is(err, unix.ENOBUFS) || errors.Is(err, ErrMidstreamBlocked) || polls < 13 {
			t.Fatalf("expected persistent ENOBUFS after retry window, got err=%v polls=%d", err, polls)
		}
	})

	t.Run("per_tuple_send_error_isolated_and_retried", func(t *testing.T) {
		now := time.Unix(1700000000, 0)
		polls := 0
		attempts := map[uint16]int{}
		primed := map[uint16]int{}
		ctx, cancel := context.WithCancel(context.Background())
		err := monitorAndPrimeLoop(ctx, func() ([]TCPSocket, error) {
			polls++
			now = now.Add(time.Second)
			if polls >= 6 {
				cancel()
			}
			return []TCPSocket{
				{DstIP: peerVIP, SrcPort: 40001, DstPort: 29500, Unacked: 0},
				{DstIP: peerVIP, SrcPort: 40002, DstPort: 29500, Unacked: 0},
				{DstIP: peerVIP, SrcPort: 40003, DstPort: 29500, Unacked: 0},
			}, nil
		}, func(_, _ netip.Addr, sport, _ uint16) error {
			attempts[sport]++
			if sport == 40001 {
				return unix.EPERM
			}
			if sport == 40002 && attempts[sport] == 1 {
				return unix.EAGAIN
			}
			return nil
		}, selfVIP, selfPod, vipToPod, 2*time.Second, 10*time.Second, time.Millisecond, func() time.Time {
			return now
		}, nil, func(_ netip.Addr, sport, _ uint16) {
			primed[sport]++
		})
		if err != nil {
			t.Fatalf("expected nil on isolated send errors with progressing sockets, got %v", err)
		}
		if attempts[40001] != primerMaxSendAttempts || primed[40001] != 0 {
			t.Fatalf("expected 40001 bounded at %d failed attempts, got attempts=%d primed=%d", primerMaxSendAttempts, attempts[40001], primed[40001])
		}
		if attempts[40002] != 2 || primed[40002] != 1 {
			t.Fatalf("expected 40002 retry to succeed once, got attempts=%d primed=%d", attempts[40002], primed[40002])
		}
		if attempts[40003] != 1 || primed[40003] != 1 {
			t.Fatalf("expected 40003 unaffected (1 prime), got attempts=%d primed=%d", attempts[40003], primed[40003])
		}
	})

	t.Run("reactive_send_failure_still_returns_midstream_blocked_after_stall_plus_fail", func(t *testing.T) {
		now := time.Unix(1700000000, 0)
		polls := 0
		sends := 0
		primed := 0
		err := monitorAndPrimeLoop(context.Background(), func() ([]TCPSocket, error) {
			polls++
			now = now.Add(time.Second)
			return []TCPSocket{{DstIP: peerVIP, SrcPort: 40010, DstPort: 29500, Unacked: 4, BytesAcked: 900}}, nil
		}, func(_, _ netip.Addr, _, _ uint16) error {
			sends++
			if sends == 1 {
				return nil // initial prime succeeds
			}
			return unix.ENETUNREACH
		}, selfVIP, selfPod, vipToPod, 2*time.Second, 10*time.Second, time.Millisecond, func() time.Time {
			return now
		}, nil, func(_ netip.Addr, _, _ uint16) {
			primed++
		})
		if !errors.Is(err, ErrMidstreamBlocked) || !errors.Is(err, unix.ENETUNREACH) {
			t.Fatalf("expected ErrMidstreamBlocked wrapping ENETUNREACH, got %v", err)
		}
		if sends != 1+primerMaxSendAttempts || primed != 1 || polls != 13 {
			t.Fatalf("expected sends=%d primed=1 polls=13, got sends=%d primed=%d polls=%d", 1+primerMaxSendAttempts, sends, primed, polls)
		}
	})
}

func TestDetectCiliumFallbackPath(t *testing.T) {
	dir := t.TempDir()
	missing := filepath.Join(dir, "missing")
	present := filepath.Join(dir, "cilium_ct4_global")
	if err := os.WriteFile(present, nil, 0o600); err != nil {
		t.Fatal(err)
	}
	if detectCiliumAt(missing, filepath.Join(dir, "also-missing")) {
		t.Fatalf("expected false when no Cilium conntrack map exists")
	}
	if !detectCiliumAt(missing, present) {
		t.Fatalf("expected true when fallback hostProc Cilium conntrack map exists")
	}
	if !detectCiliumAt(present, missing) {
		t.Fatalf("expected true when primary Cilium conntrack map exists")
	}
}

func TestDisableTCPMTUProbingAt(t *testing.T) {
	dir := t.TempDir()
	missing := filepath.Join(dir, "missing")
	supported, err := disableTCPMTUProbingAt(missing)
	if err != nil || supported {
		t.Fatalf("missing sysctl = (%v, %v), want (false, nil)", supported, err)
	}
	p := filepath.Join(dir, "tcp_mtu_probing")
	if err := os.WriteFile(p, []byte("1\n"), 0o644); err != nil {
		t.Fatal(err)
	}
	supported, err = disableTCPMTUProbingAt(p)
	if err != nil || !supported {
		t.Fatalf("disable sysctl = (%v, %v), want (true, nil)", supported, err)
	}
	got, err := os.ReadFile(p)
	if err != nil || strings.TrimSpace(string(got)) != "0" {
		t.Fatalf("tcp_mtu_probing = %q (err=%v), want 0", string(got), err)
	}
	// Idempotent when already 0 (even if read-only).
	if err := os.Chmod(p, 0o444); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = os.Chmod(p, 0o644) })
	supported, err = disableTCPMTUProbingAt(p)
	if err != nil || !supported {
		t.Fatalf("already-zero sysctl = (%v, %v), want (true, nil)", supported, err)
	}
}

type fakeNFTBatchConn struct {
	addedTables   []*nftables.Table
	deletedTables []*nftables.Table
	addedSets     []*nftables.Set
	addSetElems   map[string]int
	setChunks     map[string][]int
	rules         []*nftables.Rule
	flushErrs     []error
	flushCalls    int
	closed        bool
}

func (f *fakeNFTBatchConn) AddTable(t *nftables.Table) *nftables.Table {
	f.addedTables = append(f.addedTables, t)
	return t
}

func (f *fakeNFTBatchConn) DelTable(t *nftables.Table) {
	f.deletedTables = append(f.deletedTables, t)
}

func (f *fakeNFTBatchConn) AddObject(o nftables.Obj) nftables.Obj { return o }

func (f *fakeNFTBatchConn) AddSet(s *nftables.Set, elems []nftables.SetElement) error {
	f.addedSets = append(f.addedSets, s)
	if f.addSetElems == nil {
		f.addSetElems = make(map[string]int)
	}
	f.addSetElems[s.Name] = len(elems)
	return nil
}

func (f *fakeNFTBatchConn) SetAddElements(s *nftables.Set, elems []nftables.SetElement) error {
	if f.setChunks == nil {
		f.setChunks = make(map[string][]int)
	}
	f.setChunks[s.Name] = append(f.setChunks[s.Name], len(elems))
	return nil
}

func (f *fakeNFTBatchConn) AddChain(c *nftables.Chain) *nftables.Chain { return c }

func (f *fakeNFTBatchConn) AddRule(r *nftables.Rule) *nftables.Rule {
	f.rules = append(f.rules, r)
	return r
}

func (f *fakeNFTBatchConn) Flush() error {
	idx := f.flushCalls
	f.flushCalls++
	if idx < len(f.flushErrs) {
		return f.flushErrs[idx]
	}
	return nil
}

func (f *fakeNFTBatchConn) CloseLasting() error {
	f.closed = true
	return nil
}

func rulesContainReject(rules []*nftables.Rule) bool {
	for _, r := range rules {
		for _, e := range r.Exprs {
			if _, ok := e.(*expr.Reject); ok {
				return true
			}
		}
	}
	return false
}

func TestBuildRulesetPlanRejectsDuplicatePodIPAndCapsStale(t *testing.T) {
	cidr := netip.MustParsePrefix("198.18.0.0/24")
	selfVIP := netip.MustParseAddr("198.18.0.1")
	selfIP := netip.MustParseAddr("10.1.0.1")
	peerIP := netip.MustParseAddr("10.1.0.2")

	_, err := BuildRulesetPlan(RulesetConfig{
		VIPCIDR:   cidr,
		SelfVIP:   selfVIP,
		SelfPodIP: selfIP,
		Uplink:    "eth0",
		Peers: []PeerMapping{
			{VIP: netip.MustParseAddr("198.18.0.2"), PodIP: peerIP},
			{VIP: netip.MustParseAddr("198.18.0.3"), PodIP: peerIP},
		},
	})
	if err == nil || !strings.Contains(strings.ToLower(err.Error()), "duplicate") {
		t.Fatalf("expected duplicate peer PodIP error, got %v", err)
	}

	// Build 600 unique stale IPs plus self, live peer, and a duplicate of an early IP
	// placed at the end so it counts as most recent.
	var stale []netip.Addr
	ipFor := func(i int) netip.Addr {
		return netip.AddrFrom4([4]byte{10, 200, byte(i / 250), byte(1 + i%250)})
	}
	stale = append(stale, selfIP, peerIP)
	for i := 0; i < 600; i++ {
		stale = append(stale, ipFor(i))
	}
	stale = append(stale, ipFor(0), selfIP, peerIP)

	plan, err := BuildRulesetPlan(RulesetConfig{
		VIPCIDR:      cidr,
		SelfVIP:      selfVIP,
		SelfPodIP:    selfIP,
		Uplink:       "eth0",
		Peers:        []PeerMapping{{VIP: netip.MustParseAddr("198.18.0.2"), PodIP: peerIP}},
		StalePeerIPs: stale,
	})
	if err != nil {
		t.Fatalf("BuildRulesetPlan failed: %v", err)
	}
	if len(plan.Config.StalePeerIPs) != MaxStalePeerIPs {
		t.Fatalf("plan.Config.StalePeerIPs len = %d, want %d", len(plan.Config.StalePeerIPs), MaxStalePeerIPs)
	}
	gotStale := make(map[netip.Addr]bool, len(plan.Config.StalePeerIPs))
	for _, ip := range plan.Config.StalePeerIPs {
		gotStale[ip] = true
	}
	if gotStale[selfIP] || gotStale[peerIP] {
		t.Fatalf("stale list must exclude selfIP and live peerIP")
	}
	if !gotStale[ipFor(0)] || !gotStale[ipFor(599)] {
		t.Fatalf("expected most recent stale IPs (including re-seen ipFor(0) and ipFor(599)) retained")
	}
	if gotStale[ipFor(1)] {
		t.Fatalf("expected oldest stale IP ipFor(1) evicted")
	}
	var peerP []nftables.SetElement
	for _, sp := range plan.Sets {
		if sp.Set.Name == "peer_p" {
			peerP = sp.Elements
		}
	}
	if len(peerP) != 1+MaxStalePeerIPs {
		t.Fatalf("peer_p set len = %d, want %d (1 live peer + %d stale)", len(peerP), 1+MaxStalePeerIPs, MaxStalePeerIPs)
	}
}

func TestApplyRulesetChunksSetElementsAndFallsBackOnUnsupportedReject(t *testing.T) {
	cidr := netip.MustParsePrefix("198.18.0.0/20")
	selfVIP := netip.MustParseAddr("198.18.0.1")
	selfIP := netip.MustParseAddr("10.0.0.1")
	peers := make([]PeerMapping, 0, 600)
	for i := 0; i < 600; i++ {
		n := i + 2
		peers = append(peers, PeerMapping{
			VIP:   netip.AddrFrom4([4]byte{198, 18, byte(n / 256), byte(n % 256)}),
			PodIP: netip.AddrFrom4([4]byte{10, 50, byte(n / 256), byte(n % 256)}),
		})
	}
	plan, err := BuildRulesetPlan(RulesetConfig{
		VIPCIDR:         cidr,
		SelfVIP:         selfVIP,
		SelfPodIP:       selfIP,
		Uplink:          "eth0",
		RejectSupported: true,
		Peers:           peers,
	})
	if err != nil {
		t.Fatalf("BuildRulesetPlan: %v", err)
	}

	conn := &fakeNFTBatchConn{}
	usedFB, err := applyRulesetWithOpener(plan, func() (nftBatchConn, error) { return conn, nil })
	if err != nil || usedFB {
		t.Fatalf("applyRulesetWithOpener = (%v, %v), want (false, nil)", usedFB, err)
	}
	if !conn.closed {
		t.Fatal("expected connection closed")
	}
	for name, inlineCount := range conn.addSetElems {
		if inlineCount != 0 {
			t.Fatalf("expected AddSet(%s) called with nil elements, got %d", name, inlineCount)
		}
	}
	saw600 := false
	for name, chunks := range conn.setChunks {
		total := 0
		for _, c := range chunks {
			if c > MaxSetElementsPerChunk {
				t.Fatalf("set %s chunk %d exceeds %d", name, c, MaxSetElementsPerChunk)
			}
			total += c
		}
		if total == 600 {
			saw600 = true
			if !slices.Equal(chunks, []int{256, 256, 88}) {
				t.Fatalf("set %s chunks = %v, want [256 256 88]", name, chunks)
			}
		}
	}
	if !saw600 {
		t.Fatalf("expected at least one 600-element set, got %v", conn.setChunks)
	}

	for _, rejectErr := range []error{unix.ENOENT, unix.EOPNOTSUPP} {
		c1 := &fakeNFTBatchConn{flushErrs: []error{rejectErr}}
		c2 := &fakeNFTBatchConn{}
		conns := []*fakeNFTBatchConn{c1, c2}
		idx := 0
		fb, aErr := applyRulesetWithOpener(plan, func() (nftBatchConn, error) {
			c := conns[idx]
			idx++
			return c, nil
		})
		if aErr != nil || !fb || idx != 2 {
			t.Fatalf("err=%v: got (fb=%v, err=%v, opens=%d), want (true, nil, 2)", rejectErr, fb, aErr, idx)
		}
		if !rulesContainReject(c1.rules) {
			t.Fatalf("err=%v: expected initial attempt to contain reject rule", rejectErr)
		}
		if rulesContainReject(c2.rules) {
			t.Fatalf("err=%v: expected fallback attempt to replace reject with scoped drop", rejectErr)
		}
		if !c1.closed || !c2.closed {
			t.Fatalf("err=%v: expected both connections closed", rejectErr)
		}
	}

	for _, hardErr := range []error{unix.EPERM, unix.EACCES, unix.ENOMEM} {
		opens := 0
		fb, aErr := applyRulesetWithOpener(plan, func() (nftBatchConn, error) {
			opens++
			return &fakeNFTBatchConn{flushErrs: []error{hardErr}}, nil
		})
		if fb || opens != 1 || !errors.Is(aErr, hardErr) {
			t.Fatalf("err=%v: got (fb=%v, opens=%d, err=%v), want no fallback", hardErr, fb, opens, aErr)
		}
	}
}

func TestProbeRejectSupportGuardsAndPreservesCallerNetNS(t *testing.T) {
	if probeRejectSupportWith(func() (int, error) { return -1, unix.EPERM }, func(int) (nftBatchConn, error) {
		t.Fatal("openConn must not be called when openNS fails")
		return nil, nil
	}) {
		t.Fatal("expected false on openNS error")
	}

	openDummyFD := func() (int, error) {
		return unix.Open("/dev/null", unix.O_RDONLY|unix.O_CLOEXEC, 0)
	}
	failConn := &fakeNFTBatchConn{flushErrs: []error{unix.ENOENT}}
	if probeRejectSupportWith(openDummyFD, func(int) (nftBatchConn, error) { return failConn, nil }) {
		t.Fatal("expected false on flush error")
	}
	if !failConn.closed || len(failConn.deletedTables) != 0 {
		t.Fatalf("unexpected failConn state: closed=%v deleted=%d", failConn.closed, len(failConn.deletedTables))
	}

	okConn := &fakeNFTBatchConn{}
	if !probeRejectSupportWith(openDummyFD, func(int) (nftBatchConn, error) { return okConn, nil }) {
		t.Fatal("expected true on successful probe")
	}
	if len(okConn.rules) != 1 || !rulesContainReject(okConn.rules) {
		t.Fatalf("expected single reject probe rule, got %d", len(okConn.rules))
	}
	sawZeroDaddr := false
	for i := 0; i+1 < len(okConn.rules[0].Exprs); i++ {
		pl, ok1 := okConn.rules[0].Exprs[i].(*expr.Payload)
		cm, ok2 := okConn.rules[0].Exprs[i+1].(*expr.Cmp)
		if ok1 && ok2 && pl.Offset == ipv4DstOffset && cm.Op == expr.CmpOpEq && slices.Equal(cm.Data, []byte{0, 0, 0, 0}) {
			sawZeroDaddr = true
		}
	}
	if !sawZeroDaddr {
		t.Fatal("expected probe rule guarded by ip daddr 0.0.0.0")
	}
	if len(okConn.deletedTables) != 1 || okConn.deletedTables[0].Name != probeTableName || okConn.flushCalls != 2 || !okConn.closed {
		t.Fatalf("expected probe table deleted and flushed: deleted=%v flushes=%d closed=%v", okConn.deletedTables, okConn.flushCalls, okConn.closed)
	}

	var before, after unix.Stat_t
	if err := unix.Stat("/proc/self/ns/net", &before); err != nil {
		t.Fatalf("stat caller netns before: %v", err)
	}
	_ = ProbeRejectSupport()
	if err := unix.Stat("/proc/self/ns/net", &after); err != nil {
		t.Fatalf("stat caller netns after: %v", err)
	}
	if before.Dev != after.Dev || before.Ino != after.Ino {
		t.Fatalf("ProbeRejectSupport changed caller netns: (%d,%d) -> (%d,%d)", before.Dev, before.Ino, after.Dev, after.Ino)
	}
}

func TestCounterSnapshotAndDirectIPv6PeerFiltering(t *testing.T) {
	var zero CounterSnapshot
	if !zero.IsZero() {
		t.Fatal("expected zero snapshot IsZero=true")
	}
	a := CounterSnapshot{VIPLeak: 1, DirectSYN: 2, NonTCP: 3, BadSrc: 4, Unmapped: 5}
	b := CounterSnapshot{VIPLeak: 10, DirectSYN: 20, NonTCP: 30, BadSrc: 40, Unmapped: 50}
	if a.IsZero() {
		t.Fatal("expected non-zero snapshot IsZero=false")
	}
	want := CounterSnapshot{VIPLeak: 11, DirectSYN: 22, NonTCP: 33, BadSrc: 44, Unmapped: 55}
	if got := a.Add(b); got != want {
		t.Fatalf("Add = %+v, want %+v", got, want)
	}

	native := netip.MustParseAddr("fd00:1::2")
	nb := native.As16()
	if got, ok := decodeDiagNativeIPv6(unix.AF_INET6, nb[:]); !ok || got != native {
		t.Fatalf("decodeDiagNativeIPv6(native) = (%v, %v), want (%v, true)", got, ok, native)
	}
	mapped := netip.MustParseAddr("::ffff:10.0.0.2")
	mb := mapped.As16()
	if got, ok := decodeDiagNativeIPv6(unix.AF_INET6, mb[:]); ok {
		t.Fatalf("expected v4-mapped IPv6 rejected, got %v", got)
	}
	if _, ok := decodeDiagNativeIPv6(unix.AF_INET, nb[:]); ok {
		t.Fatal("expected AF_INET rejected")
	}
	if _, ok := decodeDiagNativeIPv6(unix.AF_INET6, nb[:8]); ok {
		t.Fatal("expected short buffer rejected")
	}

	selfV6 := netip.MustParseAddr("fd00:1::1")
	peerV6 := netip.MustParseAddr("fd00:1::2")
	extV6 := netip.MustParseAddr("2001:db8::9")
	peers := map[netip.Addr]struct{}{peerV6: {}, mapped: {}}
	socks := []TCPSocket{
		{SrcIP: selfV6, SrcPort: 40001, DstIP: peerV6, DstPort: 29500},
		{SrcIP: peerV6, SrcPort: 40002, DstIP: peerV6, DstPort: 29500},
		{SrcIP: selfV6, SrcPort: 40003, DstIP: mapped, DstPort: 29500},
		{SrcIP: selfV6, SrcPort: 40004, DstIP: extV6, DstPort: 443},
	}
	hits := filterDirectIPv6PeerSockets(socks, peers)
	if len(hits) != 1 || hits[0].SrcPort != 40001 {
		t.Fatalf("filterDirectIPv6PeerSockets = %+v, want only port 40001", hits)
	}
}
