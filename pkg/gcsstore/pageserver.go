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

package gcsstore

import (
	"bufio"
	"bytes"
	"encoding/binary"
	"errors"
	"fmt"
	"io"
	"net"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/checkpoint-restore/go-criu/v8/crit/images/pagemap"
	"golang.org/x/sys/unix"
	"google.golang.org/protobuf/proto"
)

const (
	StreamModePageServer = "page-server"

	psCmdAdd        = 1
	psCmdHole       = 2
	psCmdOpen       = 3
	psCmdOpen2      = 4
	psCmdParent     = 5
	psCmdAddF       = 6
	psCmdClose      = 0x1023
	psCmdForceClose = 0x1024

	psCmdMask  = 0xffff
	psTypeMask = 0xff

	psTypePID   = 1
	psTypeShmem = 2

	peParent       = 1 << 0
	peLazy         = 1 << 1
	pePresent      = 1 << 2
	peDirectProcVM = 1 << 14

	criuPageSize       = 4096
	imgCommonMagic     = 0x54564319
	pagemapMagic       = 0x56084025
	maxInFlightBuffers = 128 // Default 128 * 32 MiB = 4 GiB max memory buffer footprint
	directVMWorkers    = 48
)

type vmSegment struct {
	hostPID   int
	vaddr     uintptr
	dstOffset int64
	length    int64
}

type vmReadTask struct {
	pagesName string
	chunkIdx  int
	totalLen  int64
	segments  []vmSegment
}

type psAcquireHandshake struct {
	ready              chan struct{}
	done               chan error
	expectedRemoteAddr string
	aborted            bool
}

type allowedPIDMeta struct {
	nsIno  uint64
	cgroup string
}

type directPageServer struct {
	port int
	ln   net.Listener

	pidMu           sync.RWMutex
	allowedPIDs     map[int]allowedPIDMeta
	allowedNSInodes map[uint64]bool
	allowedCgroups  []string

	connsMu      sync.Mutex
	activeConns  map[net.Conn]bool // true once validated
	evictedConns map[net.Conn]bool
	acquiredConn net.Conn

	acquireMu sync.Mutex
	handshake *psAcquireHandshake
	acquired  bool
}

func newDirectPageServer(ln net.Listener, port int) *directPageServer {
	return &directPageServer{
		port:         port,
		ln:           ln,
		activeConns:  make(map[net.Conn]bool),
		evictedConns: make(map[net.Conn]bool),
	}
}

func (ps *directPageServer) registerConn(c net.Conn, validated bool) {
	if ps == nil || c == nil {
		return
	}
	ps.connsMu.Lock()
	ps.activeConns[c] = validated
	ps.connsMu.Unlock()
}

func (ps *directPageServer) markConnValidated(c net.Conn) {
	if ps == nil || c == nil {
		return
	}
	ps.connsMu.Lock()
	if _, ok := ps.activeConns[c]; ok {
		ps.activeConns[c] = true
	}
	ps.connsMu.Unlock()
}

func (ps *directPageServer) unregisterConn(c net.Conn) {
	if ps == nil || c == nil {
		return
	}
	ps.connsMu.Lock()
	delete(ps.activeConns, c)
	delete(ps.evictedConns, c)
	ps.connsMu.Unlock()
}

func (ps *directPageServer) isEvictedConn(c net.Conn) bool {
	if ps == nil || c == nil {
		return false
	}
	ps.connsMu.Lock()
	evicted := ps.evictedConns[c]
	ps.connsMu.Unlock()
	return evicted
}

func (ps *directPageServer) evictOtherConnsLocked(keep net.Conn) []net.Conn {
	var toClose []net.Conn
	for c := range ps.activeConns {
		if c != keep {
			ps.evictedConns[c] = true
			toClose = append(toClose, c)
		}
	}
	return toClose
}

func (ps *directPageServer) closeListenerAndUnvalidatedConns() {
	if ps == nil {
		return
	}
	if ps.ln != nil {
		_ = ps.ln.Close()
	}
	ps.connsMu.Lock()
	var toClose []net.Conn
	for c, valid := range ps.activeConns {
		if !valid {
			ps.evictedConns[c] = true
			toClose = append(toClose, c)
		}
	}
	ps.connsMu.Unlock()
	for _, c := range toClose {
		_ = c.Close()
	}
}

func (ps *directPageServer) closeListenerAndAllConns() {
	if ps == nil {
		return
	}
	if ps.ln != nil {
		_ = ps.ln.Close()
	}
	ps.connsMu.Lock()
	conns := make([]net.Conn, 0, len(ps.activeConns))
	for c := range ps.activeConns {
		conns = append(conns, c)
	}
	ps.connsMu.Unlock()
	for _, c := range conns {
		_ = c.Close()
	}
}

var (
	readPIDNamespaceInodeFn = readPIDNamespaceInode
	readProcessCgroupPathFn = readProcessCgroupPath
)

func readPIDNamespaceInode(hostPID int) uint64 {
	if hostPID <= 0 {
		return 0
	}
	var st unix.Stat_t
	for _, p := range []string{
		fmt.Sprintf("/proc/%d/ns/pid", hostPID),
		fmt.Sprintf("/host/proc/%d/ns/pid", hostPID),
	} {
		if err := unix.Stat(p, &st); err == nil {
			return st.Ino
		}
	}
	return 0
}

func readProcessCgroupPath(hostPID int) string {
	if hostPID <= 0 {
		return ""
	}
	for _, p := range []string{
		fmt.Sprintf("/proc/%d/cgroup", hostPID),
		fmt.Sprintf("/host/proc/%d/cgroup", hostPID),
	} {
		raw, err := os.ReadFile(p)
		if err != nil {
			continue
		}
		var fallback string
		for _, line := range strings.Split(string(raw), "\n") {
			line = strings.TrimSpace(line)
			if line == "" {
				continue
			}
			// cgroup v2 unified hierarchy: "0::/kubepods.slice/..."
			if strings.HasPrefix(line, "0::") {
				cg := filepath.Clean(strings.TrimSpace(strings.TrimPrefix(line, "0::")))
				if cg != "" && cg != "." {
					return cg
				}
			}
			if fallback == "" {
				parts := strings.SplitN(line, ":", 3)
				if len(parts) == 3 && strings.TrimSpace(parts[2]) != "" {
					fallback = filepath.Clean(strings.TrimSpace(parts[2]))
				}
			}
		}
		if fallback != "" && fallback != "." {
			return fallback
		}
	}
	return ""
}

func cgroupContainedIn(cur string, roots []string) bool {
	if cur == "" || len(roots) == 0 {
		return false
	}
	cur = filepath.Clean(cur)
	for _, r := range roots {
		r = filepath.Clean(strings.TrimSpace(r))
		if r == "" || r == "/" || r == "." {
			continue
		}
		if cur == r || strings.HasPrefix(cur, r+"/") {
			return true
		}
	}
	return false
}

// SetAllowedDirectDumpPIDs configures an explicit allowlist of host PIDs (and their
// /proc/<pid>/ns/pid namespace inodes and container cgroup v2 paths) permitted for
// PE_DIRECT_PROC_VM reads on this session's page server. PE_DIRECT_PROC_VM fails closed
// whenever SetAllowedDirectDumpPIDs has not been called or when a frame references any
// PID outside the allowed container PID namespace and cgroup.
func (s *PipelinedUploadSession) SetAllowedDirectDumpPIDs(pids []int) {
	s.SetAllowedDirectDumpScope(pids, nil)
}

// SetAllowedDirectDumpScope configures allowed host PIDs plus any additional container
// or pod-slice cgroup v2 paths so children forked inside the target container's PID
// namespace AND cgroup are allowed while sibling containers sharing shareProcessNamespace
// (same PID namespace, different container cgroup) are rejected fail-closed.
func (s *PipelinedUploadSession) SetAllowedDirectDumpScope(pids []int, extraCgroups []string) {
	if s == nil || s.pageSrv == nil {
		return
	}
	allow := make(map[int]allowedPIDMeta, len(pids))
	nsInodes := make(map[uint64]bool, len(pids))
	var cgroups []string
	seenCg := make(map[string]bool)
	addCg := func(cg string) {
		cg = filepath.Clean(strings.TrimSpace(cg))
		if cg == "" || cg == "/" || cg == "." || seenCg[cg] {
			return
		}
		seenCg[cg] = true
		cgroups = append(cgroups, cg)
	}
	for _, cg := range extraCgroups {
		addCg(cg)
	}
	selfNSIno := readPIDNamespaceInodeFn(os.Getpid())
	for _, pid := range pids {
		if pid <= 0 {
			continue
		}
		nsIno := readPIDNamespaceInodeFn(pid)
		cg := readProcessCgroupPathFn(pid)
		allow[pid] = allowedPIDMeta{
			nsIno:  nsIno,
			cgroup: cg,
		}
		if nsIno != 0 && nsIno != selfNSIno {
			nsInodes[nsIno] = true
		}
		addCg(cg)
	}
	s.pageSrv.pidMu.Lock()
	s.pageSrv.allowedPIDs = allow
	s.pageSrv.allowedNSInodes = nsInodes
	s.pageSrv.allowedCgroups = cgroups
	s.pageSrv.pidMu.Unlock()

	// defense-in-depth: evict any pre-existing external sockets other than the
	// legitimate self-acquired CRIU client socket.
	s.pageSrv.connsMu.Lock()
	stale := s.pageSrv.evictOtherConnsLocked(s.pageSrv.acquiredConn)
	s.pageSrv.connsMu.Unlock()
	for _, c := range stale {
		_ = c.Close()
	}
}

func (s *PipelinedUploadSession) isAllowedDirectDumpPID(hostPID int) bool {
	if hostPID <= 0 || s == nil || s.pageSrv == nil {
		return false
	}
	s.pageSrv.pidMu.RLock()
	allow := s.pageSrv.allowedPIDs
	nsInodes := s.pageSrv.allowedNSInodes
	cgroups := s.pageSrv.allowedCgroups
	s.pageSrv.pidMu.RUnlock()
	if len(allow) == 0 {
		return false
	}
	if meta, ok := allow[hostPID]; ok {
		if meta.nsIno != 0 {
			if curIno := readPIDNamespaceInodeFn(hostPID); curIno != meta.nsIno {
				return false
			}
		}
		if meta.cgroup != "" && meta.cgroup != "/" {
			curCg := readProcessCgroupPathFn(hostPID)
			if curCg != "" && curCg != meta.cgroup && !strings.HasPrefix(curCg, meta.cgroup+"/") && !cgroupContainedIn(curCg, cgroups) {
				return false
			}
		}
		return true
	}
	// Dynamic containment for forked children not yet present in allow: require BOTH
	// a non-host target PID namespace inode AND containment within the target container cgroup(s).
	if len(nsInodes) == 0 || len(cgroups) == 0 {
		return false
	}
	curIno := readPIDNamespaceInodeFn(hostPID)
	if curIno == 0 || !nsInodes[curIno] {
		return false
	}
	curCg := readProcessCgroupPathFn(hostPID)
	return cgroupContainedIn(curCg, cgroups)
}

// AcquirePageServerClientFile self-connects to 127.0.0.1:<port>, verifies the accepted
// socket matches clientConn.LocalAddr() (closing any stray local probe without poisoning
// s.firstErr), immediately closes the listening TCP socket so zero hostNetwork TCP port
// remains open before CRIU starts, and returns a dup'd AF_INET *os.File suitable for
// passing to CRIU via ExtraFiles / --ps-socket (preserving tcp_cork and tcp_nodelay).
func (s *PipelinedUploadSession) AcquirePageServerClientFile() (*os.File, error) {
	if s == nil || s.pageSrv == nil {
		return nil, fmt.Errorf("page-server is not initialized")
	}
	ps := s.pageSrv
	ps.acquireMu.Lock()
	defer ps.acquireMu.Unlock()

	if ps.acquired {
		return nil, fmt.Errorf("page-server client socket already acquired")
	}
	if s.aborted.Load() {
		return nil, fmt.Errorf("upload session is aborted")
	}

	hs := &psAcquireHandshake{
		ready: make(chan struct{}),
		done:  make(chan error, 1),
	}
	ps.connsMu.Lock()
	ps.handshake = hs
	// Close every pre-handover connection (validated or unvalidated) before self-dialing.
	preHandover := ps.evictOtherConnsLocked(nil)
	ps.connsMu.Unlock()
	for _, c := range preHandover {
		_ = c.Close()
	}

	addr := fmt.Sprintf("127.0.0.1:%d", ps.port)
	clientConn, err := net.DialTimeout("tcp", addr, 5*time.Second)
	if err != nil {
		ps.connsMu.Lock()
		hs.aborted = true
		if ps.handshake == hs {
			ps.handshake = nil
		}
		ps.connsMu.Unlock()
		close(hs.ready)
		return nil, fmt.Errorf("dial local page-server %s: %w", addr, err)
	}

	ps.connsMu.Lock()
	hs.expectedRemoteAddr = clientConn.LocalAddr().String()
	ps.connsMu.Unlock()
	close(hs.ready)

	select {
	case acceptErr := <-hs.done:
		if acceptErr != nil {
			_ = clientConn.Close()
			return nil, acceptErr
		}
	case <-s.abortCh:
		_ = clientConn.Close()
		return nil, fmt.Errorf("upload session aborted while acquiring page-server socket")
	case <-time.After(5 * time.Second):
		_ = clientConn.Close()
		return nil, fmt.Errorf("timed out waiting for page-server to accept local socket")
	}

	tcpConn, ok := clientConn.(*net.TCPConn)
	if !ok {
		_ = clientConn.Close()
		return nil, fmt.Errorf("unexpected non-TCP connection type %T", clientConn)
	}
	f, err := tcpConn.File()
	_ = clientConn.Close()
	if err != nil {
		return nil, fmt.Errorf("dup page-server TCP socket file: %w", err)
	}
	ps.acquired = true
	return f, nil
}

func readProcessVMSegment(hostPID int, dst []byte, vaddr uintptr) error {
	var off int64
	total := int64(len(dst))
	for off < total {
		localIov := []unix.Iovec{{
			Base: &dst[off],
			Len:  uint64(total - off),
		}}
		remoteIov := []unix.RemoteIovec{{
			Base: vaddr + uintptr(off),
			Len:  int(total - off),
		}}
		n, err := unix.ProcessVMReadv(hostPID, localIov, remoteIov, 0)
		if err != nil {
			if errors.Is(err, unix.EINTR) {
				continue
			}
			return readProcMemFallback(hostPID, dst[off:], int64(vaddr)+off)
		}
		if n <= 0 {
			return readProcMemFallback(hostPID, dst[off:], int64(vaddr)+off)
		}
		off += int64(n)
	}
	return nil
}

func readProcMemFallback(hostPID int, dst []byte, offset int64) error {
	f, err := os.Open(fmt.Sprintf("/proc/%d/mem", hostPID))
	if err != nil {
		f, err = os.Open(fmt.Sprintf("/host/proc/%d/mem", hostPID))
		if err != nil {
			return fmt.Errorf("open /proc/%d/mem fallback: %w", hostPID, err)
		}
	}
	defer f.Close()

	var done int64
	total := int64(len(dst))
	for done < total {
		n, err := unix.Pread(int(f.Fd()), dst[done:], offset+done)
		if err != nil {
			if errors.Is(err, unix.EINTR) {
				continue
			}
			return fmt.Errorf("pread /proc/%d/mem at %#x: %w", hostPID, offset+done, err)
		}
		if n <= 0 {
			return fmt.Errorf("short pread /proc/%d/mem at %#x: got %d", hostPID, offset+done, n)
		}
		done += int64(n)
	}
	return nil
}

func executeVMReadTask(buf []byte, segments []vmSegment) error {
	const maxBatchIOV = 512
	i := 0
	for i < len(segments) {
		pid := segments[i].hostPID
		j := i + 1
		for j < len(segments) && j-i < maxBatchIOV && segments[j].hostPID == pid {
			j++
		}
		if j-i == 1 {
			seg := segments[i]
			if err := readProcessVMSegment(seg.hostPID, buf[seg.dstOffset:seg.dstOffset+seg.length], seg.vaddr); err != nil {
				return err
			}
			i = j
			continue
		}
		localIovs := make([]unix.Iovec, 0, j-i)
		remoteIovs := make([]unix.RemoteIovec, 0, j-i)
		var expected int64
		for k := i; k < j; k++ {
			seg := segments[k]
			localIovs = append(localIovs, unix.Iovec{
				Base: &buf[seg.dstOffset],
				Len:  uint64(seg.length),
			})
			remoteIovs = append(remoteIovs, unix.RemoteIovec{
				Base: seg.vaddr,
				Len:  int(seg.length),
			})
			expected += seg.length
		}
		n, err := unix.ProcessVMReadv(pid, localIovs, remoteIovs, 0)
		if err != nil || int64(n) != expected {
			for k := i; k < j; k++ {
				seg := segments[k]
				if segErr := readProcessVMSegment(seg.hostPID, buf[seg.dstOffset:seg.dstOffset+seg.length], seg.vaddr); segErr != nil {
					return segErr
				}
			}
		}
		i = j
	}
	return nil
}

// maxInFlightBuffersForHost dynamically scales the in-memory page-server ring buffer
// using a host-RAM byte budget so changing chunkSize (e.g. 64 MiB or 128 MiB) keeps
// heap footprint bounded (30 GiB on >=1 TiB RAM, 5 GiB on >=256 GiB RAM, 3 GiB otherwise).
func maxInFlightBuffersForHost(chunkSize int64) int {
	if envBufs := os.Getenv("HIBERNAUT_MAX_INFLIGHT_BUFFERS"); envBufs != "" {
		if parsed, err := strconv.Atoi(envBufs); err == nil && parsed > 0 {
			return parsed
		}
	}
	if chunkSize <= 0 {
		return maxInFlightBuffers
	}
	floor := 32
	if chunkSize > DefaultChunkSize {
		floor = 16
	}
	var info unix.Sysinfo_t
	if err := unix.Sysinfo(&info); err != nil {
		return max(floor, min(512, int((4*1024*1024*1024)/chunkSize)))
	}
	totalRAM := int64(info.Totalram) * int64(info.Unit)
	var budgetBytes int64
	switch {
	case totalRAM >= 1024*1024*1024*1024:
		budgetBytes = 30 * 1024 * 1024 * 1024
	case totalRAM >= 256*1024*1024*1024:
		budgetBytes = 5 * 1024 * 1024 * 1024
	default:
		budgetBytes = 3 * 1024 * 1024 * 1024
	}
	if nodeRawLimit := nodeRawTransferBudgetBytes(); nodeRawLimit > 0 && nodeRawLimit < budgetBytes {
		budgetBytes = nodeRawLimit
		floor = min(floor, max(4, int(budgetBytes/chunkSize)))
	}
	count := int(budgetBytes / chunkSize)
	return max(floor, min(640, count))
}

// pageServerIOV matches CRIU's struct page_server_iov (32 bytes on 64-bit little-endian).
type pageServerIOV struct {
	Cmd     uint32
	Pad     uint32
	NrPages uint64
	Vaddr   uint64
	DstID   uint64
}

func decodePagemapFilename(dstID uint64) (string, error) {
	t := dstID & psTypeMask
	id := dstID >> 8
	switch t {
	case 10, 11, 16, 17, psTypePID:
		return fmt.Sprintf("pagemap-%d.img", id), nil
	case 27, 28, 29, 32, 33, 34, psTypeShmem:
		return fmt.Sprintf("pagemap-shmem-%d.img", id), nil
	default:
		return "", fmt.Errorf("unknown CRIU page-server dst_id type %d (dst_id=%#x)", t, dstID)
	}
}

func isValidInitialPSIOV(pi pageServerIOV) bool {
	cmd := pi.Cmd & psCmdMask
	flags := pi.Cmd >> 16
	const knownFlags = uint32(peParent | peLazy | pePresent | peDirectProcVM)
	if flags&^knownFlags != 0 {
		return false
	}
	switch cmd {
	case psCmdOpen, psCmdOpen2, psCmdAddF, psCmdAdd, psCmdHole:
		if _, err := decodePagemapFilename(pi.DstID); err != nil {
			return false
		}
		if pi.NrPages > (1 << 30) {
			return false
		}
		return true
	case psCmdParent, psCmdClose, psCmdForceClose:
		return flags == 0 && pi.Pad == 0 && pi.NrPages == 0 && pi.Vaddr == 0 && pi.DstID == 0
	default:
		return false
	}
}

func encodePagemapImage(pagesID uint32, entries []*pagemap.PagemapEntry) ([]byte, error) {
	var buf bytes.Buffer
	var tmp [4]byte
	binary.LittleEndian.PutUint32(tmp[:], imgCommonMagic)
	buf.Write(tmp[:])
	binary.LittleEndian.PutUint32(tmp[:], pagemapMagic)
	buf.Write(tmp[:])

	headBytes, err := proto.Marshal(&pagemap.PagemapHead{
		PagesId: proto.Uint32(pagesID),
	})
	if err != nil {
		return nil, fmt.Errorf("marshal pagemap head: %w", err)
	}
	binary.LittleEndian.PutUint32(tmp[:], uint32(len(headBytes)))
	buf.Write(tmp[:])
	buf.Write(headBytes)

	for _, pe := range entries {
		eb, err := proto.Marshal(pe)
		if err != nil {
			return nil, fmt.Errorf("marshal pagemap entry: %w", err)
		}
		binary.LittleEndian.PutUint32(tmp[:], uint32(len(eb)))
		buf.Write(tmp[:])
		buf.Write(eb)
	}
	return buf.Bytes(), nil
}

func (s *PipelinedUploadSession) acquireBuffer() []byte {
	s.bufSem <- struct{}{}
	chunkBytes := s.client.ChunkSize
	if pool := activeNodeRawPool(); pool != nil {
		_ = pool.Acquire(nil, nil, chunkBytes)
	}
	if v := s.bufPool.Get(); v != nil {
		if b, ok := v.([]byte); ok && int64(cap(b)) >= chunkBytes {
			return b[:chunkBytes]
		}
	}
	return make([]byte, chunkBytes)
}

func (s *PipelinedUploadSession) acquireBufferOrAbort() ([]byte, bool) {
	select {
	case <-s.abortCh:
		return nil, false
	case s.bufSem <- struct{}{}:
		if s.aborted.Load() {
			<-s.bufSem
			return nil, false
		}
		chunkBytes := s.client.ChunkSize
		if pool := activeNodeRawPool(); pool != nil {
			if err := pool.Acquire(s.sessionCtx, s.abortCh, chunkBytes); err != nil {
				<-s.bufSem
				return nil, false
			}
		}
		if v := s.bufPool.Get(); v != nil {
			if b, ok := v.([]byte); ok && int64(cap(b)) >= chunkBytes {
				return b[:chunkBytes], true
			}
		}
		return make([]byte, chunkBytes), true
	}
}

func (s *PipelinedUploadSession) releaseBuffer(b []byte) {
	chunkBytes := int64(cap(b))
	if s != nil && s.client != nil && s.client.ChunkSize > 0 {
		chunkBytes = s.client.ChunkSize
	}
	s.bufPool.Put(b)
	if pool := activeNodeRawPool(); pool != nil {
		pool.Release(chunkBytes)
	}
	<-s.bufSem
}

func (s *PipelinedUploadSession) enqueuePageServerTask(t uploadTask) bool {
	if t.chunked {
		s.pageStreamActive.Store(true)
	}
	if s.enqueuePriorityTask(t) {
		return true
	}
	if t.releaseMemBuf != nil {
		t.releaseMemBuf()
	}
	return false
}

func (s *PipelinedUploadSession) runPageServer(ln net.Listener) {
	var connWG sync.WaitGroup
	var vmReadWG sync.WaitGroup
	var startVMOnce sync.Once
	vmReadCh := make(chan vmReadTask, 2048)

	startVMWorkers := func() {
		startVMOnce.Do(func() {
			for i := 0; i < directVMWorkers; i++ {
				go func() {
					for task := range vmReadCh {
						func(t vmReadTask) {
							defer vmReadWG.Done()
							if s.aborted.Load() || s.firstErr.Load() != nil {
								return
							}
							buf, ok := s.acquireBufferOrAbort()
							if !ok {
								return
							}
							if err := executeVMReadTask(buf, t.segments); err != nil {
								s.releaseBuffer(buf)
								if !s.aborted.Load() {
									s.setFirstErr(fmt.Errorf("direct process_vm_readv for %s chunk %d: %w", t.pagesName, t.chunkIdx, err))
								}
								return
							}
							s.mu.Lock()
							s.streamedChunks++
							s.mu.Unlock()

							s.enqueuePageServerTask(uploadTask{
								objectName: fmt.Sprintf("%s/chunks/%s.part.%04d", s.basePrefix, t.pagesName, t.chunkIdx),
								length:     t.totalLen,
								chunked:    true,
								memBuf:     buf,
								releaseMemBuf: func() {
									s.releaseBuffer(buf)
								},
							})
						}(task)
					}
				}()
			}
		})
	}

	var nextPagesID atomic.Uint32
	nextPagesID.Store(0x10000) // First Add(1) yields 0x10001, matching CRIU up_page_ids_base()

	defer func() {
		connWG.Wait()
		vmReadWG.Wait()
		s.pageStreamActive.Store(false)
		close(vmReadCh)
		close(s.scanDoneCh)
	}()
	defer ln.Close()

	ps := s.pageSrv
	for {
		conn, err := ln.Accept()
		if err != nil {
			select {
			case <-s.stopScanCh:
				return
			case <-s.abortCh:
				return
			default:
				if errors.Is(err, net.ErrClosed) {
					return
				}
				s.setFirstErr(fmt.Errorf("accept CRIU page-server connection: %w", err))
				return
			}
		}

		if ps != nil {
			ps.connsMu.Lock()
			hs := ps.handshake
			ps.connsMu.Unlock()

			if hs != nil {
				select {
				case <-hs.ready:
				case <-s.abortCh:
					_ = conn.Close()
					return
				}
				ps.connsMu.Lock()
				abortedHS := hs.aborted
				wantAddr := hs.expectedRemoteAddr
				ps.connsMu.Unlock()

				if abortedHS {
					_ = conn.Close()
					continue
				}
				if conn.RemoteAddr().String() != wantAddr {
					// Ignore and close stray non-matching local connections without poisoning s.firstErr.
					s.log.V(1).Info("Closed stray local connection during page-server client acquisition",
						"remoteAddr", conn.RemoteAddr().String(), "expectedAddr", wantAddr)
					_ = conn.Close()
					continue
				}
				// Matching self-dialed connection accepted: close the TCP listener immediately
				// so zero listening TCP port remains open in hostNetwork before CRIU launches,
				// and evict every pre-handover connection accepted prior to handover.
				_ = ln.Close()
				ps.connsMu.Lock()
				if ps.handshake == hs {
					ps.handshake = nil
				}
				stale := ps.evictOtherConnsLocked(conn)
				ps.activeConns[conn] = true
				ps.acquiredConn = conn
				ps.connsMu.Unlock()
				for _, c := range stale {
					_ = c.Close()
				}

				connWG.Add(1)
				go func(c net.Conn) {
					defer connWG.Done()
					defer ps.unregisterConn(c)
					s.handlePageServerConn(c, true, &nextPagesID, &connWG, &vmReadWG, vmReadCh, startVMWorkers)
				}(conn)
				hs.done <- nil
				return
			}

			ps.registerConn(conn, false)
		}

		connWG.Add(1)
		go func(c net.Conn) {
			defer connWG.Done()
			if ps != nil {
				defer ps.unregisterConn(c)
			}
			s.handlePageServerConn(c, false, &nextPagesID, &connWG, &vmReadWG, vmReadCh, startVMWorkers)
		}(conn)
	}
}

func (s *PipelinedUploadSession) handlePageServerConn(
	conn net.Conn,
	preValidated bool,
	nextPagesID *atomic.Uint32,
	connWG *sync.WaitGroup,
	vmReadWG *sync.WaitGroup,
	vmReadCh chan<- vmReadTask,
	startVMWorkers func(),
) {
	defer conn.Close()

	if tcpConn, ok := conn.(*net.TCPConn); ok {
		_ = tcpConn.SetNoDelay(true)
		_ = tcpConn.SetReadBuffer(32 * 1024 * 1024)
	}
	br := bufio.NewReaderSize(conn, 8*1024*1024)

	var (
		validatedConn  = preValidated
		curOpen        bool
		curPagemapName string
		curPagesID     uint32
		curPagesName   string
		curEntries     []*pagemap.PagemapEntry
		curPagesBytes  int64
		curChunkIdx    int
		curBuf         []byte
		curBufLen      int64
		curSegments    []vmSegment
		curSegBytes    int64
	)

	flushDirectSegments := func() bool {
		if len(curSegments) == 0 || curSegBytes == 0 {
			return true
		}
		segs := curSegments
		length := curSegBytes
		chunkIdx := curChunkIdx
		pagesName := curPagesName
		curChunkIdx++
		curSegments = nil
		curSegBytes = 0

		if s.aborted.Load() {
			return false
		}
		startVMWorkers()
		vmReadWG.Add(1)
		select {
		case <-s.abortCh:
			vmReadWG.Done()
			return false
		case vmReadCh <- vmReadTask{
			pagesName: pagesName,
			chunkIdx:  chunkIdx,
			totalLen:  length,
			segments:  segs,
		}:
			return true
		}
	}

	flushPartialPagesBuf := func() bool {
		if curBuf == nil || curBufLen == 0 {
			return true
		}
		bufToUpload := curBuf
		length := curBufLen
		chunkIdx := curChunkIdx
		pagesName := curPagesName
		curChunkIdx++
		curBuf = nil
		curBufLen = 0

		s.mu.Lock()
		s.streamedChunks++
		s.mu.Unlock()

		return s.enqueuePageServerTask(uploadTask{
			objectName: fmt.Sprintf("%s/chunks/%s.part.%04d", s.basePrefix, pagesName, chunkIdx),
			length:     length,
			chunked:    true,
			memBuf:     bufToUpload,
			releaseMemBuf: func() {
				s.releaseBuffer(bufToUpload)
			},
		})
	}

	isEvicted := func() bool {
		return s.pageSrv != nil && s.pageSrv.isEvictedConn(conn)
	}

	finalizeCurrentPagemap := func(syncEncode bool) error {
		if !curOpen || isEvicted() {
			curOpen = false
			curEntries = nil
			return nil
		}
		if !flushDirectSegments() || !flushPartialPagesBuf() {
			curOpen = false
			curEntries = nil
			return nil
		}
		pagesID := curPagesID
		entries := curEntries
		pagemapName := curPagemapName
		pagesName := curPagesName
		pagesBytes := curPagesBytes
		pagesChunks := curChunkIdx
		curOpen = false
		curEntries = nil

		encodeAndQueue := func() error {
			pmBytes, err := encodePagemapImage(pagesID, entries)
			if err != nil {
				s.setFirstErr(err)
				return err
			}
			s.mu.Lock()
			s.streamedChunks++
			s.virtualFiles = append(s.virtualFiles,
				FileEntry{
					RelPath: pagemapName,
					Size:    int64(len(pmBytes)),
					Mode:    0o600,
					Chunks:  1,
				},
				FileEntry{
					RelPath: pagesName,
					Size:    pagesBytes,
					Mode:    0o600,
					Chunks:  pagesChunks,
					Chunked: true,
				},
			)
			s.mu.Unlock()

			s.enqueuePageServerTask(uploadTask{
				objectName: fmt.Sprintf("%s/files/%s", s.basePrefix, pagemapName),
				length:     int64(len(pmBytes)),
				memBuf:     pmBytes,
			})
			return nil
		}

		if syncEncode {
			return encodeAndQueue()
		}
		connWG.Add(1)
		go func() {
			defer connWG.Done()
			_ = encodeAndQueue()
		}()
		return nil
	}

	defer func() {
		if curBuf != nil {
			s.releaseBuffer(curBuf)
			curBuf = nil
		}
	}()

	var hdrBuf [32]byte
	for {
		if s.aborted.Load() || isEvicted() {
			return
		}
		_, err := io.ReadFull(br, hdrBuf[:])
		if err != nil {
			if s.aborted.Load() || isEvicted() {
				return
			}
			if errors.Is(err, io.EOF) {
				if !validatedConn {
					s.log.V(1).Info("Ignoring stray EOF probe on CRIU page-server socket",
						"remoteAddr", conn.RemoteAddr().String())
					return
				}
				s.setFirstErr(fmt.Errorf("unexpected EOF on CRIU page-server connection before close command"))
				return
			}
			if !validatedConn {
				s.log.V(1).Info("Ignoring truncated initial probe on CRIU page-server socket",
					"remoteAddr", conn.RemoteAddr().String(), "err", err)
				return
			}
			s.setFirstErr(fmt.Errorf("read CRIU page-server header: %w", err))
			return
		}

		pi := pageServerIOV{
			Cmd:     binary.LittleEndian.Uint32(hdrBuf[0:4]),
			Pad:     binary.LittleEndian.Uint32(hdrBuf[4:8]),
			NrPages: binary.LittleEndian.Uint64(hdrBuf[8:16]),
			Vaddr:   binary.LittleEndian.Uint64(hdrBuf[16:24]),
			DstID:   binary.LittleEndian.Uint64(hdrBuf[24:32]),
		}
		if !validatedConn {
			if !isValidInitialPSIOV(pi) {
				s.log.V(1).Info("Ignoring stray non-CRIU initial frame on page-server socket",
					"remoteAddr", conn.RemoteAddr().String(), "cmd", fmt.Sprintf("%#x", pi.Cmd))
				return
			}
			validatedConn = true
			if s.pageSrv != nil {
				s.pageSrv.markConnValidated(conn)
			}
		}

		cmd := pi.Cmd & psCmdMask
		flags := pi.Cmd >> 16

		switch cmd {
		case psCmdOpen, psCmdOpen2:
			if err := finalizeCurrentPagemap(false); err != nil {
				s.setFirstErr(err)
				return
			}
			pmName, err := decodePagemapFilename(pi.DstID)
			if err != nil {
				s.setFirstErr(err)
				return
			}
			curOpen = true
			curPagemapName = pmName
			curPagesID = nextPagesID.Add(1)
			curPagesName = fmt.Sprintf("pages-%d.img", curPagesID)
			curEntries = nil
			curPagesBytes = 0
			curChunkIdx = 0

			if cmd == psCmdOpen2 {
				if _, err := conn.Write([]byte{0}); err != nil {
					if !s.aborted.Load() && !isEvicted() {
						s.setFirstErr(fmt.Errorf("write page-server open2 reply: %w", err))
					}
					return
				}
			}

		case psCmdParent:
			var noParent [4]byte
			if _, err := conn.Write(noParent[:]); err != nil {
				if !s.aborted.Load() && !isEvicted() {
					s.setFirstErr(fmt.Errorf("write page-server parent reply: %w", err))
				}
				return
			}

		case psCmdAddF, psCmdAdd, psCmdHole:
			if !curOpen {
				pmName, err := decodePagemapFilename(pi.DstID)
				if err != nil {
					s.setFirstErr(err)
					return
				}
				curOpen = true
				curPagemapName = pmName
				curPagesID = nextPagesID.Add(1)
				curPagesName = fmt.Sprintf("pages-%d.img", curPagesID)
				curEntries = nil
				curPagesBytes = 0
				curChunkIdx = 0
			}
			isDirectVM := (flags & peDirectProcVM) != 0
			entryFlags := flags &^ peDirectProcVM
			if cmd == psCmdAdd {
				entryFlags = pePresent
			} else if cmd == psCmdHole {
				entryFlags = peParent
			}
			if isDirectVM && (entryFlags&pePresent != 0) {
				hostPID := int(pi.Pad)
				if !s.isAllowedDirectDumpPID(hostPID) {
					s.setFirstErr(fmt.Errorf("unauthorized PE_DIRECT_PROC_VM host PID %d: not in allowed direct-dump PIDs", hostPID))
					return
				}
			}
			curEntries = append(curEntries, &pagemap.PagemapEntry{
				Vaddr:         proto.Uint64(pi.Vaddr),
				CompatNrPages: proto.Uint32(uint32(pi.NrPages)),
				NrPages:       proto.Uint64(pi.NrPages),
				Flags:         proto.Uint32(entryFlags),
			})

			if entryFlags&pePresent != 0 {
				rem := int64(pi.NrPages) * criuPageSize
				curPagesBytes += rem
				if isDirectVM {
					if curBuf != nil && curBufLen > 0 {
						if !flushPartialPagesBuf() {
							return
						}
					}
					srcVaddr := uintptr(pi.Vaddr)
					hostPID := int(pi.Pad)
					for rem > 0 {
						space := s.client.ChunkSize - curSegBytes
						toCopy := min(rem, space)
						curSegments = append(curSegments, vmSegment{
							hostPID:   hostPID,
							vaddr:     srcVaddr,
							dstOffset: curSegBytes,
							length:    toCopy,
						})
						curSegBytes += toCopy
						srcVaddr += uintptr(toCopy)
						rem -= toCopy
						if curSegBytes == s.client.ChunkSize {
							if !flushDirectSegments() {
								return
							}
						}
					}
				} else {
					if len(curSegments) > 0 {
						if !flushDirectSegments() {
							return
						}
					}
					for rem > 0 {
						if curBuf == nil {
							var ok bool
							curBuf, ok = s.acquireBufferOrAbort()
							if !ok {
								return
							}
							curBufLen = 0
						}
						space := s.client.ChunkSize - curBufLen
						toRead := min(rem, space)
						if _, err := io.ReadFull(br, curBuf[curBufLen:curBufLen+toRead]); err != nil {
							if !s.aborted.Load() && !isEvicted() {
								s.setFirstErr(fmt.Errorf("read page-server payload (%d bytes): %w", toRead, err))
							}
							return
						}
						curBufLen += toRead
						rem -= toRead
						if curBufLen == s.client.ChunkSize {
							if !flushPartialPagesBuf() {
								return
							}
						}
					}
				}
			}

		case psCmdClose, psCmdForceClose:
			if err := finalizeCurrentPagemap(true); err != nil {
				s.setFirstErr(err)
			}
			vmReadWG.Wait()
			// Unreserve upload workers immediately on CLOSE so carrier sidecars
			// drain across the full worker pool while CRIU completes post-dump socket teardown.
			s.pageStreamActive.Store(false)
			var closeStatus [4]byte
			if s.firstErr.Load() != nil {
				binary.LittleEndian.PutUint32(closeStatus[:], 1)
			}
			if _, err := conn.Write(closeStatus[:]); err != nil {
				if !s.aborted.Load() {
					s.setFirstErr(fmt.Errorf("write page-server close status: %w", err))
				}
				return
			}
			// Wait up to 5s for CRIU client to close its side of the socket cleanly.
			_ = conn.SetReadDeadline(time.Now().Add(5 * time.Second))
			var eofByte [1]byte
			_, _ = br.Read(eofByte[:])
			return

		default:
			s.setFirstErr(fmt.Errorf("unsupported CRIU page-server command %#x", pi.Cmd))
			return
		}
	}
}
