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
	"context"
	"encoding/binary"
	"errors"
	"fmt"
	"hash/crc32"
	"io/fs"
	"net"
	"os"
	"path/filepath"
	"slices"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/go-logr/logr"
	"golang.org/x/sys/unix"
)

func newCompressedByteLimiter(limit int64) *compressedByteLimiter {
	if limit <= 0 {
		return nil
	}
	l := &compressedByteLimiter{}
	l.limit.Store(limit)
	l.cond = sync.NewCond(&l.mu)
	return l
}

// NarrowLimit tightens the limiter ceiling when limit is positive and strictly
// smaller than the current limit. It never widens an already tighter node pool.
func (l *compressedByteLimiter) NarrowLimit(limit int64) int64 {
	if l == nil {
		return 0
	}
	if limit <= 0 {
		return l.limit.Load()
	}
	l.mu.Lock()
	cur := l.limit.Load()
	if limit < cur {
		l.limit.Store(limit)
		if l.inFlight == 0 && l.peak > limit {
			l.peak = 0
		}
		cur = limit
		l.cond.Broadcast()
	}
	l.mu.Unlock()
	return cur
}

func (l *compressedByteLimiter) Acquire(ctx context.Context, abortCh <-chan struct{}, n int64) error {
	if l == nil || n <= 0 {
		return nil
	}
	if ctx != nil && ctx.Err() != nil {
		return ctx.Err()
	}
	if abortCh != nil {
		select {
		case <-abortCh:
			return context.Canceled
		default:
		}
	}

	l.mu.Lock()
	if l.inFlight+n <= l.limit.Load() || l.inFlight == 0 {
		l.inFlight += n
		if l.inFlight > l.peak {
			l.peak = l.inFlight
		}
		l.mu.Unlock()
		return nil
	}

	doneWatch := make(chan struct{})
	defer close(doneWatch)
	if (ctx != nil && ctx.Done() != nil) || abortCh != nil {
		var ctxDone <-chan struct{}
		if ctx != nil {
			ctxDone = ctx.Done()
		}
		go func() {
			select {
			case <-doneWatch:
				return
			case <-ctxDone:
			case <-abortCh:
			}
			l.mu.Lock()
			l.cond.Broadcast()
			l.mu.Unlock()
		}()
	}

	for l.inFlight+n > l.limit.Load() && l.inFlight > 0 {
		if ctx != nil && ctx.Err() != nil {
			l.mu.Unlock()
			return ctx.Err()
		}
		if abortCh != nil {
			select {
			case <-abortCh:
				l.mu.Unlock()
				return context.Canceled
			default:
			}
		}
		l.cond.Wait()
	}
	if ctx != nil && ctx.Err() != nil {
		l.mu.Unlock()
		return ctx.Err()
	}
	if abortCh != nil {
		select {
		case <-abortCh:
			l.mu.Unlock()
			return context.Canceled
		default:
		}
	}
	l.inFlight += n
	if l.inFlight > l.peak {
		l.peak = l.inFlight
	}
	l.mu.Unlock()
	return nil
}

// TryAcquire attempts to reserve n bytes immediately without blocking. It returns true
// when n fits within limit (or when inFlight == 0 so a single oversize chunk can make
// forward progress), and false otherwise without modifying inFlight.
func (l *compressedByteLimiter) TryAcquire(n int64) bool {
	if l == nil || n <= 0 {
		return true
	}
	l.mu.Lock()
	defer l.mu.Unlock()
	if l.inFlight+n <= l.limit.Load() || l.inFlight == 0 {
		l.inFlight += n
		if l.inFlight > l.peak {
			l.peak = l.inFlight
		}
		return true
	}
	return false
}

func (l *compressedByteLimiter) Release(n int64) {
	if l == nil || n <= 0 {
		return
	}
	l.mu.Lock()
	l.inFlight -= n
	if l.inFlight < 0 {
		l.inFlight = 0
	}
	l.cond.Broadcast()
	l.mu.Unlock()
}

func (l *compressedByteLimiter) InFlightBytes() int64 {
	if l == nil {
		return 0
	}
	l.mu.Lock()
	defer l.mu.Unlock()
	return l.inFlight
}

func (l *compressedByteLimiter) PeakBytes() int64 {
	if l == nil {
		return 0
	}
	l.mu.Lock()
	defer l.mu.Unlock()
	return l.peak
}

func (l *compressedByteLimiter) LimitBytes() int64 {
	if l == nil {
		return 0
	}
	return l.limit.Load()
}

func (c *Client) effectiveMaxCompressedInflightBytes() int64 {
	if c != nil && c.MaxCompressedInflightBytes > 0 {
		return c.MaxCompressedInflightBytes
	}
	if envBytes, ok := parseEnvMaxCompressedInflightBytes(); ok {
		return envBytes
	}
	return defaultMaxCompressedInflightBytesForHost()
}

// MaxInflightUploadBytes returns the maximum concurrent compressed upload slab residency
// budget (in bytes) configured for upload sessions started from c.
func (c *Client) MaxInflightUploadBytes() int64 {
	if c == nil {
		return 0
	}
	pool := activeNodeCompPool()
	envBytes, envOK := parseEnvMaxCompressedInflightBytes()
	if c.MaxCompressedInflightBytes > 0 || envOK {
		eff := c.MaxCompressedInflightBytes
		if eff <= 0 {
			eff = envBytes
		}
		if pool != nil {
			if poolLim := pool.LimitBytes(); poolLim > 0 && poolLim < eff {
				return poolLim
			}
		}
		return eff
	}
	if pool != nil {
		return pool.LimitBytes()
	}
	return c.effectiveMaxCompressedInflightBytes()
}

type byteRange struct {
	start int64
	end   int64
}

type PipelinedUploadSession struct {
	client                 *Client
	sessionCtx             context.Context
	sessionCancel          context.CancelFunc
	computeSHA256          bool
	mode                   string
	localBasePath          string
	contentUID             string
	containerName          string
	finalDir               string
	basePrefix             string
	start                  time.Time
	log                    logr.Logger
	taskSendMu             sync.RWMutex
	taskChClosed           bool
	taskCh                 chan uploadTask
	sidecarTaskCh          chan uploadTask
	stopScanCh             chan struct{}
	scanDoneCh             chan struct{}
	stopSidecarCh          chan struct{}
	sidecarDoneCh          chan struct{}
	abortCh                chan struct{}
	tailDrainCh            chan struct{}
	sidecarOnce            sync.Once
	stopSidecarOnce        sync.Once
	stopScanOnce           sync.Once
	closeTaskChOnce        sync.Once
	closeSidecarTaskChOnce sync.Once
	abortOnce              sync.Once
	tailDrainOnce          sync.Once
	sidecarStarted         atomic.Bool
	pageStreamActive       atomic.Bool
	aborted                atomic.Bool
	stopProgCh             chan struct{}
	stopProgOnce           sync.Once
	transferEndOnce        sync.Once
	workerWG               sync.WaitGroup
	inProgWG               sync.WaitGroup
	firstErr               atomicFirstErr
	mu                     sync.Mutex
	streamedChunks         int
	pageServerPort         int
	pageServerLn           net.Listener
	pageSrv                *directPageServer
	bufSem                 chan struct{}
	bufPool                sync.Pool
	compSem                chan struct{}
	sessionCompSem         chan struct{}
	uploadWorkerSem        chan struct{}
	compRawPool            sync.Pool
	compDstPool            sync.Pool
	compByteLimiter        *compressedByteLimiter
	virtualFiles           []FileEntry
	streamedRelPaths       map[string]FileEntry

	inFlightUploads atomic.Int64
	hedgeSem        chan struct{}
	hedgedChunks    atomic.Int64
	durMu           sync.Mutex
	recentChunkDurs []time.Duration

	sidecarPunchMu        sync.RWMutex
	sidecarFilePunchMu    map[string]*sync.Mutex
	punchedBytesByRel     map[string]int64
	maxPunchedEndByRel    map[string]int64
	holePunchedRanges     map[string][]byteRange
	sidecarQueuedChunks   map[string]map[int]bool
	targetCgroupPaths     []string
	earlyManifestUploaded atomic.Bool
	memAvailCacheUnixNano atomic.Int64
	memAvailCachedBytes   atomic.Int64

	crcMu               sync.Mutex
	objectCRCs          map[string]uint32
	objectSHA256s       map[string]string
	objectEncodings     map[string]string
	objectStoredSizes   map[string]int64
	uploadedChunks      atomic.Int64
	uploadedBytes       atomic.Int64
	storedBytes         atomic.Int64
	zeroChunksElided    atomic.Int64
	compressedChunks    atomic.Int64
	rawChunks           atomic.Int64
	carrierRawFallbacks atomic.Int64
}

// atomicFirstErr records the first error observed across concurrent workers
// without panicking when callers pass heterogeneous concrete error types (unlike
// sync/atomic.Value, which panics if CompareAndSwap receives differing concrete types).
type atomicFirstErr struct {
	p atomic.Pointer[error]
}

func (a *atomicFirstErr) StoreIfNil(err error) bool {
	if a == nil || err == nil {
		return false
	}
	boxed := err
	return a.p.CompareAndSwap(nil, &boxed)
}

func (a *atomicFirstErr) Load() error {
	if a == nil {
		return nil
	}
	if ep := a.p.Load(); ep != nil {
		return *ep
	}
	return nil
}

func (s *PipelinedUploadSession) setFirstErr(err error) {
	if s == nil || err == nil {
		return
	}
	s.firstErr.StoreIfNil(err)
	if IsQuotaExhausted(err) {
		// Record firstErr before setting aborted / closing abortCh so callers
		// always observe the quota exhaustion error rather than a secondary abort.
		s.aborted.Store(true)
		s.abortOnce.Do(func() {
			if s.abortCh != nil {
				close(s.abortCh)
			}
			if s.sessionCancel != nil {
				s.sessionCancel()
			}
			if s.pageSrv != nil {
				go s.pageSrv.closeListenerAndAllConns()
			} else if s.pageServerLn != nil {
				ln := s.pageServerLn
				go func() {
					_ = ln.Close()
				}()
			}
		})
	}
}

// FirstErr returns the first upload or streaming error recorded by the session, if any.
func (s *PipelinedUploadSession) FirstErr() error {
	if s == nil {
		return nil
	}
	return s.firstErr.Load()
}

func (s *PipelinedUploadSession) finishLargeTransfer(totalBytes int64) {
	if s == nil {
		return
	}
	s.transferEndOnce.Do(func() {
		bytes := max(totalBytes, max(s.uploadedBytes.Load(), s.storedBytes.Load()))
		endLargeTransfer(bytes)
	})
}

func (s *PipelinedUploadSession) PageServerPort() int {
	if s == nil {
		return 0
	}
	return s.pageServerPort
}

func (s *PipelinedUploadSession) Mode() string {
	if s == nil {
		return ""
	}
	return s.mode
}

func (s *PipelinedUploadSession) markTailDrain() {
	if s == nil {
		return
	}
	s.tailDrainOnce.Do(func() {
		close(s.tailDrainCh)
	})
}

func (s *PipelinedUploadSession) maxTailHedgeRemaining() int {
	if s != nil && s.client != nil && s.client.TailHedgeMaxRemaining > 0 {
		return s.client.TailHedgeMaxRemaining
	}
	return DefaultTailHedgeMaxRemaining
}

func (s *PipelinedUploadSession) remainingUploadChunks() int {
	if s == nil {
		return 0
	}
	return len(s.taskCh) + len(s.sidecarTaskCh) + int(s.inFlightUploads.Load())
}

func (s *PipelinedUploadSession) enqueuePriorityTask(t uploadTask) bool {
	if s == nil || s.aborted.Load() {
		return false
	}
	s.taskSendMu.RLock()
	defer s.taskSendMu.RUnlock()
	if s.taskChClosed || s.aborted.Load() {
		return false
	}
	select {
	case <-s.abortCh:
		return false
	case s.taskCh <- t:
		return true
	}
}

func (s *PipelinedUploadSession) closeUploadTaskChannels() {
	if s == nil {
		return
	}
	s.taskSendMu.Lock()
	s.taskChClosed = true
	s.closeTaskChOnce.Do(func() {
		close(s.taskCh)
	})
	s.closeSidecarTaskChOnce.Do(func() {
		if s.sidecarTaskCh != nil {
			close(s.sidecarTaskCh)
		}
	})
	s.taskSendMu.Unlock()
}

func (s *PipelinedUploadSession) nextUploadTask(
	taskCh chan uploadTask,
	sidecarCh chan uploadTask,
	allowSidecarDuringPageStream bool,
) (uploadTask, chan uploadTask, chan uploadTask, bool) {
	for taskCh != nil || sidecarCh != nil {
		if taskCh != nil {
			select {
			case t, ok := <-taskCh:
				if !ok {
					taskCh = nil
					continue
				}
				return t, taskCh, sidecarCh, true
			default:
			}
		}
		if taskCh != nil && sidecarCh != nil && !allowSidecarDuringPageStream && s.pageStreamActive.Load() {
			idleTimer := time.NewTimer(5 * time.Millisecond)
			select {
			case t, ok := <-taskCh:
				idleTimer.Stop()
				if !ok {
					taskCh = nil
					continue
				}
				return t, taskCh, sidecarCh, true
			case <-s.scanDoneCh:
				idleTimer.Stop()
				continue
			case <-s.abortCh:
				idleTimer.Stop()
				return uploadTask{}, nil, nil, false
			case <-idleTimer.C:
				// Fall through so temporarily idle reserved page-server upload
				// workers can help drain cuinterpose sidecar chunks while prioritizing taskCh next.
			}
		}
		select {
		case <-s.abortCh:
			return uploadTask{}, nil, nil, false
		case t, ok := <-taskCh:
			if !ok {
				taskCh = nil
				continue
			}
			return t, taskCh, sidecarCh, true
		case t, ok := <-sidecarCh:
			if !ok {
				sidecarCh = nil
				continue
			}
			return t, taskCh, sidecarCh, true
		}
	}
	return uploadTask{}, nil, nil, false
}

func (s *PipelinedUploadSession) recordChunkDuration(d time.Duration) {
	if s == nil || d <= 0 {
		return
	}
	s.durMu.Lock()
	if len(s.recentChunkDurs) >= 64 {
		copy(s.recentChunkDurs, s.recentChunkDurs[1:])
		s.recentChunkDurs[len(s.recentChunkDurs)-1] = d
	} else {
		s.recentChunkDurs = append(s.recentChunkDurs, d)
	}
	s.durMu.Unlock()
}

func (s *PipelinedUploadSession) medianChunkDuration() time.Duration {
	if s == nil {
		return 0
	}
	s.durMu.Lock()
	if len(s.recentChunkDurs) == 0 {
		s.durMu.Unlock()
		return 0
	}
	cp := slices.Clone(s.recentChunkDurs)
	s.durMu.Unlock()
	slices.Sort(cp)
	return cp[len(cp)/2]
}

func (s *PipelinedUploadSession) computeTailHedgeDelay() time.Duration {
	if s != nil && s.client != nil && s.client.TailHedgeDelay > 0 {
		return s.client.TailHedgeDelay
	}
	med := s.medianChunkDuration()
	return max(DefaultTailHedgeMinDelay, 2*med)
}

func (s *PipelinedUploadSession) tryAcquireTailHedge() bool {
	if s == nil || s.hedgeSem == nil {
		return false
	}
	select {
	case s.hedgeSem <- struct{}{}:
		return true
	default:
		return false
	}
}

func (s *PipelinedUploadSession) releaseTailHedge() {
	if s == nil || s.hedgeSem == nil {
		return
	}
	select {
	case <-s.hedgeSem:
	default:
	}
}

func (s *PipelinedUploadSession) recordObjectResult(objectName string, crc uint32, sha256Hex string, encoding string, storedSize int64) {
	normEnc := encoding
	if normEnc == "" {
		normEnc = ChunkEncodingRaw
	}
	s.crcMu.Lock()
	if prevCRC, exists := s.objectCRCs[objectName]; exists {
		prevEnc := s.objectEncodings[objectName]
		if prevEnc == "" {
			prevEnc = ChunkEncodingRaw
		}
		prevSHA := s.objectSHA256s[objectName]
		if prevCRC != crc || prevEnc != normEnc || (prevSHA != "" && sha256Hex != "" && !strings.EqualFold(prevSHA, sha256Hex)) {
			s.crcMu.Unlock()
			s.setFirstErr(fmt.Errorf(
				"integrity conflict on uploaded object %s: previously recorded (crc32c=%#08x, encoding=%q, sha256=%q), got (crc32c=%#08x, encoding=%q, sha256=%q)",
				objectName, prevCRC, prevEnc, prevSHA, crc, normEnc, sha256Hex,
			))
			return
		}
	}
	s.objectCRCs[objectName] = crc
	s.objectEncodings[objectName] = normEnc
	s.objectStoredSizes[objectName] = storedSize
	if sha256Hex != "" {
		s.objectSHA256s[objectName] = sha256Hex
	}
	s.crcMu.Unlock()
}

func (s *PipelinedUploadSession) markSidecarChunkQueued(rel string, chunkIdx int) {
	if s == nil || rel == "" || chunkIdx < 0 {
		return
	}
	s.sidecarPunchMu.Lock()
	if s.sidecarQueuedChunks == nil {
		s.sidecarQueuedChunks = make(map[string]map[int]bool)
	}
	if s.sidecarQueuedChunks[rel] == nil {
		s.sidecarQueuedChunks[rel] = make(map[int]bool)
	}
	s.sidecarQueuedChunks[rel][chunkIdx] = true
	s.sidecarPunchMu.Unlock()
}

func (s *PipelinedUploadSession) overlapsHolePunchedRange(rel string, offset, length int64) bool {
	if s == nil || rel == "" || length <= 0 {
		return false
	}
	end := offset + length
	s.sidecarPunchMu.RLock()
	defer s.sidecarPunchMu.RUnlock()
	if maxEnd := s.maxPunchedEndByRel[rel]; maxEnd > offset {
		return true
	}
	for _, r := range s.holePunchedRanges[rel] {
		if offset < r.end && end > r.start {
			return true
		}
	}
	return false
}

func (s *PipelinedUploadSession) sidecarFileMu(rel string) *sync.Mutex {
	s.sidecarPunchMu.Lock()
	if s.sidecarFilePunchMu == nil {
		s.sidecarFilePunchMu = make(map[string]*sync.Mutex)
	}
	mu := s.sidecarFilePunchMu[rel]
	if mu == nil {
		mu = &sync.Mutex{}
		s.sidecarFilePunchMu[rel] = mu
	}
	s.sidecarPunchMu.Unlock()
	return mu
}

// SetTargetCgroupPaths configures pod/container cgroup v2 directory paths (such as
// /host/sys/fs/cgroup/kubepods.slice/...) whose finite memory.max - memory.current
// headroom must also be checked by shouldPunchSidecarChunk so tmpfs shmem pages charged
// to a tight pod cgroup are hole-punched even on >= 384 GiB RAM hosts.
func (s *PipelinedUploadSession) SetTargetCgroupPaths(paths ...string) {
	if s == nil {
		return
	}
	var cleaned []string
	seen := make(map[string]bool, len(paths))
	for _, p := range paths {
		trimmed := strings.TrimSpace(p)
		if trimmed == "" {
			continue
		}
		clean := filepath.Clean(trimmed)
		if clean == "" || clean == "." || seen[clean] {
			continue
		}
		seen[clean] = true
		cleaned = append(cleaned, clean)
	}
	s.sidecarPunchMu.Lock()
	s.targetCgroupPaths = cleaned
	s.sidecarPunchMu.Unlock()
	s.memAvailCacheUnixNano.Store(0)
}

func readFiniteCgroupHeadroomBytes(cgDir string) (int64, bool) {
	var candidateDirs []string
	candidateDirs = append(candidateDirs, cgDir)
	if strings.HasPrefix(cgDir, "/kubepods") &&
		!strings.HasPrefix(cgDir, "/host/sys/fs/cgroup") &&
		!strings.HasPrefix(cgDir, "/sys/fs/cgroup") {
		candidateDirs = append(candidateDirs,
			filepath.Join("/host/sys/fs/cgroup", cgDir),
			filepath.Join("/sys/fs/cgroup", cgDir),
		)
	}
	for _, dir := range candidateDirs {
		rawMax, err := os.ReadFile(filepath.Join(dir, "memory.max"))
		if err != nil {
			continue
		}
		trimmedMax := strings.TrimSpace(string(rawMax))
		if trimmedMax == "" || trimmedMax == "max" {
			return 0, false
		}
		memMax, parseErr := strconv.ParseInt(trimmedMax, 10, 64)
		if parseErr != nil || memMax <= 0 {
			return 0, false
		}
		var memCur int64
		if rawCur, curErr := os.ReadFile(filepath.Join(dir, "memory.current")); curErr == nil {
			if parsedCur, cErr := strconv.ParseInt(strings.TrimSpace(string(rawCur)), 10, 64); cErr == nil && parsedCur > 0 {
				memCur = parsedCur
			}
		}
		return max(int64(0), memMax-memCur), true
	}
	return 0, false
}

// shouldPunchSidecarChunk reports whether live sidecar carrier uploads should invoke
// FALLOC_FL_PUNCH_HOLE on tmpfs. On 1 TiB+ RAM GPU hosts where host MemAvailable
// exceeds DefaultSkipSidecarHolePunchMinAvailBytes (256 GiB), the staging filesystem
// retains >= max(128 GiB, totalFS/4) free space, and no target pod cgroup has finite
// memory.max - memory.current < 256 GiB, skipping FALLOC_FL_PUNCH_HOLE eliminates
// kernel shmem inode->i_rwsem exclusive write lock contention against concurrent
// cuinterpose-coordinator pwrite and pread64 streaming, while automatically engaging
// hole-punching whenever host RAM, tmpfs free space, or pod cgroup headroom is tighter.
func (s *PipelinedUploadSession) shouldPunchSidecarChunk() bool {
	if s == nil || s.client == nil || !s.client.SidecarHolePunchEnabled {
		return false
	}
	minAvail := s.client.SkipSidecarHolePunchMinAvailBytes
	if minAvail == 0 {
		minAvail = DefaultSkipSidecarHolePunchMinAvailBytes
	}
	if minAvail < 0 {
		return true
	}
	nowNano := time.Now().UnixNano()
	cachedAt := s.memAvailCacheUnixNano.Load()
	var availBytes int64
	if cachedAt > 0 && nowNano-cachedAt < int64(time.Second) {
		availBytes = s.memAvailCachedBytes.Load()
	} else {
		_, rawAvail, ok := readHostMeminfo(s.client.ProcMeminfoPath)
		if !ok {
			return true
		}
		availBytes = max(int64(0), rawAvail-ReservedUnwrittenTmpfsBytes())
		statBase := strings.TrimSpace(s.finalDir)
		if statBase == "" {
			statBase = strings.TrimSpace(s.localBasePath)
		}
		if statBase != "" {
			st, _, fsOK := statStagingTarget(statBase)
			if !fsOK {
				return true
			}
			totalFS := int64(st.Blocks) * int64(st.Bsize)
			availFS := max(int64(0), int64(st.Bavail)*int64(st.Bsize)-ReservedUnwrittenStagingBytes(statBase))
			minFSFree := max(min(minAvail/2, int64(128*1024*1024*1024)), totalFS/4)
			if availFS < minFSFree {
				// Clamp cached bytes below minAvail so the 1s cache stays fail-closed on low Statfs headroom.
				availBytes = min(availBytes, minAvail-1)
			}
		}
		s.sidecarPunchMu.RLock()
		cgPaths := slices.Clone(s.targetCgroupPaths)
		s.sidecarPunchMu.RUnlock()
		for _, cgDir := range cgPaths {
			if cgAvail, finite := readFiniteCgroupHeadroomBytes(cgDir); finite && cgAvail < minAvail {
				availBytes = min(availBytes, minAvail-1)
				break
			}
		}
		s.memAvailCachedBytes.Store(availBytes)
		s.memAvailCacheUnixNano.Store(nowNano)
	}
	return availBytes < minAvail
}

func (s *PipelinedUploadSession) punchSidecarChunkAfterUpload(t uploadTask) {
	if s == nil || t.punchSidecarRel == "" || t.length <= 0 || !s.shouldPunchSidecarChunk() {
		return
	}
	pageSize := int64(os.Getpagesize())
	if pageSize <= 0 {
		pageSize = 4096
	}
	punchStart := ((t.offset + pageSize - 1) / pageSize) * pageSize
	punchEnd := ((t.offset + t.length) / pageSize) * pageSize
	punchLen := punchEnd - punchStart
	if punchLen <= 0 {
		return
	}
	f, err := os.OpenFile(t.localPath, os.O_RDWR, 0)
	if err != nil && os.IsNotExist(err) && t.fallbackPath != "" {
		f, err = os.OpenFile(t.fallbackPath, os.O_RDWR, 0)
	}
	if err != nil {
		return
	}
	defer f.Close()

	fileMu := s.sidecarFileMu(t.punchSidecarRel)
	fileMu.Lock()
	fErr := unix.Fallocate(int(f.Fd()), unix.FALLOC_FL_PUNCH_HOLE|unix.FALLOC_FL_KEEP_SIZE, punchStart, punchLen)
	if fErr == nil {
		s.sidecarPunchMu.Lock()
		s.punchedBytesByRel[t.punchSidecarRel] += punchLen
		if punchEnd > s.maxPunchedEndByRel[t.punchSidecarRel] {
			s.maxPunchedEndByRel[t.punchSidecarRel] = punchEnd
		}
		s.holePunchedRanges[t.punchSidecarRel] = append(s.holePunchedRanges[t.punchSidecarRel], byteRange{
			start: punchStart,
			end:   punchEnd,
		})
		s.sidecarPunchMu.Unlock()
	}
	fileMu.Unlock()
}

func (s *PipelinedUploadSession) stopProgressTicker() {
	s.stopProgOnce.Do(func() {
		close(s.stopProgCh)
	})
}

func (s *PipelinedUploadSession) stopSidecar() {
	s.stopSidecarOnce.Do(func() {
		close(s.stopSidecarCh)
	})
}

// UploadEarlyManifest uploads an in-progress checkpoint manifest to
// <basePrefix>/files/manifest.yaml.early (and signs <basePrefix>/files/manifest.yaml.early.hmac
// first when ManifestHMACKey is configured) so LiveTail and remote manifest preflight can
// verify early manifests while capture is still running without racing final Finish() writes
// to files/manifest.yaml + files/manifest.yaml.hmac + gcs-index.json.
func (c *Client) UploadEarlyManifest(ctx context.Context, contentUID, containerName string, data []byte) error {
	return c.uploadEarlyManifestNamed(ctx, contentUID, containerName, "manifest.yaml", data)
}

func (c *Client) uploadEarlyManifestNamed(ctx context.Context, contentUID, containerName, manifestName string, data []byte) error {
	if c == nil {
		return fmt.Errorf("nil gcsstore Client")
	}
	contentUID = strings.TrimSpace(contentUID)
	if contentUID == "" {
		return fmt.Errorf("UploadEarlyManifest requires non-empty contentUID")
	}
	if strings.TrimSpace(containerName) == "" {
		containerName = "trainer"
	}
	if strings.TrimSpace(manifestName) == "" {
		manifestName = "manifest.yaml"
	}
	if len(data) == 0 {
		return fmt.Errorf("UploadEarlyManifest requires non-empty manifest payload")
	}
	if ctx == nil {
		ctx = context.Background()
	}
	if c.RequireSignedManifests && len(c.ManifestHMACKey) == 0 {
		return fmt.Errorf("snapshot %s early manifest signing failed: RequireSignedManifests is true, but ManifestHMACKey is empty", contentUID)
	}
	basePrefix := c.objectPrefix(contentUID, containerName)
	if len(c.ManifestHMACKey) > 0 {
		sig := ComputeManifestBytesHMAC(contentUID, containerName, c.Namespace, data, c.ManifestHMACKey)
		earlySigObj := fmt.Sprintf("%s/files/%s.early.hmac", basePrefix, manifestName)
		if _, err := c.uploadBytesWithMode(ctx, nil, earlySigObj, []byte(sig), "text/plain", uploadModeImmutable, false); err != nil {
			return fmt.Errorf("upload early manifest HMAC %s: %w", earlySigObj, err)
		}
	}
	earlyObj := fmt.Sprintf("%s/files/%s.early", basePrefix, manifestName)
	if _, err := c.uploadBytesWithMode(ctx, nil, earlyObj, data, "application/x-yaml", uploadModeImmutable, false); err != nil {
		return fmt.Errorf("upload early manifest %s: %w", earlyObj, err)
	}
	return nil
}

// UploadEarlyManifest uploads data to files/manifest.yaml.early (+ files/manifest.yaml.early.hmac)
// for this in-progress upload session without touching final files/manifest.yaml.
func (s *PipelinedUploadSession) UploadEarlyManifest(ctx context.Context, data []byte) error {
	if s == nil || s.client == nil {
		return fmt.Errorf("nil PipelinedUploadSession")
	}
	if err := s.client.UploadEarlyManifest(ctx, s.contentUID, s.containerName, data); err != nil {
		return err
	}
	s.earlyManifestUploaded.Store(true)
	return nil
}

func (c *Client) uploadEarlyManifestBestEffort(ctx context.Context, contentUID, containerName, manifestName string, data []byte) error {
	if c == nil || len(data) == 0 {
		return nil
	}
	if c.RequireSignedManifests && len(c.ManifestHMACKey) == 0 {
		return fmt.Errorf("snapshot %s early manifest signing failed: RequireSignedManifests is true, but ManifestHMACKey is empty", contentUID)
	}
	allow412 := func() bool { return true }
	basePrefix := c.objectPrefix(contentUID, containerName)
	if len(c.ManifestHMACKey) > 0 {
		sigBytes := []byte(ComputeManifestBytesHMAC(contentUID, containerName, c.Namespace, data, c.ManifestHMACKey))
		earlySigObj := fmt.Sprintf("%s/files/%s.early.hmac", basePrefix, manifestName)
		sigCRC := crc32.Checksum(sigBytes, castagnoliTable)
		if _, err := c.uploadBytesOnce(ctx, ctx, earlySigObj, sigBytes, "text/plain", sigCRC, uploadModeImmutable, allow412); err != nil {
			return err
		}
	}
	earlyObj := fmt.Sprintf("%s/files/%s.early", basePrefix, manifestName)
	dataCRC := crc32.Checksum(data, castagnoliTable)
	if _, err := c.uploadBytesOnce(ctx, ctx, earlyObj, data, "application/x-yaml", dataCRC, uploadModeImmutable, allow412); err != nil {
		return err
	}
	return nil
}

func (s *PipelinedUploadSession) maybeUploadEarlyManifestFromDirs(dirs ...string) {
	if s == nil || s.client == nil || s.aborted.Load() || s.earlyManifestUploaded.Load() {
		return
	}
	var foundName string
	var foundBytes []byte
	for _, dir := range dirs {
		trimmed := strings.TrimSpace(dir)
		if trimmed == "" {
			continue
		}
		for _, mName := range []string{"manifest.yaml", "checkpoint-manifest.yaml"} {
			if raw, err := os.ReadFile(filepath.Join(trimmed, mName)); err == nil && len(raw) > 0 {
				foundName = mName
				foundBytes = raw
				break
			}
		}
		if len(foundBytes) > 0 {
			break
		}
	}
	if len(foundBytes) == 0 {
		return
	}
	if !s.earlyManifestUploaded.CompareAndSwap(false, true) {
		return
	}
	s.inProgWG.Add(1)
	go func(mName string, payload []byte) {
		defer s.inProgWG.Done()
		emCtx, cancel := context.WithTimeout(s.sessionCtx, 10*time.Second)
		defer cancel()
		if err := s.client.uploadEarlyManifestBestEffort(emCtx, s.contentUID, s.containerName, mName, payload); err != nil {
			s.earlyManifestUploaded.Store(false)
			s.log.V(1).Info("Best-effort early manifest upload skipped", "contentUID", s.contentUID, "error", err)
		}
	}(foundName, foundBytes)
}

// StartSidecarStreaming launches a background watcher on <stagingDir>/carriers/ that
// streams complete 64 MiB chunks of cuinterpose-carrier-<nspid>.bin to GCS while
// PrepareCuInterpose DtoH and CRIU dump are still running on the source node.
func (s *PipelinedUploadSession) StartSidecarStreaming(stagingDir string) {
	if s == nil || strings.TrimSpace(stagingDir) == "" {
		return
	}
	s.sidecarOnce.Do(func() {
		s.sidecarStarted.Store(true)
		go s.runSidecarStreamer(stagingDir)
	})
}

func sidecarStateExists(dir string) bool {
	if strings.TrimSpace(dir) == "" {
		return false
	}
	info, err := os.Stat(filepath.Join(dir, "cuinterpose.state"))
	return err == nil && info.Mode().IsRegular() && info.Size() > 0
}

func isSidecarWatermarkRelPath(rel string) bool {
	base := filepath.Base(rel)
	return strings.HasPrefix(base, "cuinterpose-carrier-") && strings.HasSuffix(base, ".bin.wm")
}

func preadSidecarWatermarkOnce(fd int) (uint64, bool) {
	var buf [8]byte
	for {
		n, pErr := unix.Pread(fd, buf[:], 0)
		if pErr != nil {
			if errors.Is(pErr, unix.EINTR) {
				continue
			}
			return 0, false
		}
		if n < 8 {
			return 0, false
		}
		return binary.LittleEndian.Uint64(buf[:]), true
	}
}

// readSidecarCommittedWatermark reads the 8-byte little-endian uint64 monotonic
// committed byte offset from the companion watermark file (<carrier>.bin.wm) written
// by host_carrier.rs after each sidecar stripe commits. It performs two consecutive
// 8-byte unix.Pread reads at offset 0 (retrying up to 8 pairs if actively advancing
// and falling back to min(v1, v2) as a conservative lower bound) so torn or mid-update
// reads can never over-report committed bytes. It returns exists=false ONLY when the
// .wm file does not exist (ENOENT).
func readSidecarCommittedWatermark(localPath, fallbackPath string) (committed uint64, exists bool) {
	var wmFile *os.File
	var err error
	if strings.TrimSpace(localPath) != "" {
		wmFile, err = os.Open(localPath + ".wm")
	} else {
		err = os.ErrNotExist
	}
	if err != nil && os.IsNotExist(err) && strings.TrimSpace(fallbackPath) != "" {
		wmFile, err = os.Open(fallbackPath + ".wm")
	}
	if err != nil {
		if os.IsNotExist(err) {
			return 0, false
		}
		return 0, true
	}
	defer wmFile.Close()

	fd := int(wmFile.Fd())
	return readSidecarCommittedWatermarkFromReader(func() (uint64, bool) {
		return preadSidecarWatermarkOnce(fd)
	})
}

func readSidecarCommittedWatermarkFromReader(readOnce func() (uint64, bool)) (committed uint64, exists bool) {
	var lastMin uint64
	havePair := false
	for attempt := 0; attempt < 8; attempt++ {
		v1, ok1 := readOnce()
		if !ok1 {
			return 0, true
		}
		v2, ok2 := readOnce()
		if !ok2 {
			return 0, true
		}
		if v1 == v2 {
			return v1, true
		}
		lastMin = min(v1, v2)
		havePair = true
	}
	if havePair {
		return lastMin, true
	}
	return 0, true
}

func (s *PipelinedUploadSession) enqueueSidecarTask(t uploadTask) bool {
	if s == nil || s.aborted.Load() {
		return false
	}
	s.taskSendMu.RLock()
	defer s.taskSendMu.RUnlock()
	if s.taskChClosed || s.aborted.Load() {
		return false
	}
	dstCh := s.sidecarTaskCh
	if dstCh == nil {
		dstCh = s.taskCh
	}
	select {
	case dstCh <- t:
		s.mu.Lock()
		s.streamedChunks++
		s.mode = StreamModePageServerSidecar
		s.mu.Unlock()
		return true
	case <-s.abortCh:
		return false
	}
}

func sidecarOpenChunkFullyWritten(fd int, st *unix.Stat_t, offset, length int64) bool {
	return sidecarOpenChunkFullyWrittenWithPunched(fd, st, 0, offset, length)
}

func sidecarOpenChunkFullyWrittenWithPunched(fd int, st *unix.Stat_t, punchedBytes, offset, length int64) bool {
	if length <= 0 {
		return true
	}
	if offset < 0 || st == nil || st.Size < offset+length {
		return false
	}
	// O(1) completeness check: sidecar carrier files are created at 0 bytes without
	// beyond-EOF fallocate, so st.Blocks*512 + punchedBytes < st.Size whenever any
	// unwritten 4 KiB page in [0, st.Size) is an unallocated sparse hole. Chunks that
	// were already uploaded and hole-punched by punchSidecarChunkAfterUpload are
	// accounted for atomically via punchedBytes under sidecarPunchMu.
	if st.Blocks*512+punchedBytes < st.Size {
		return false
	}
	// Also probe chunk boundaries with O(1) SEEK_DATA lookups (never SEEK_HOLE: on
	// Linux tmpfs/shmem, SEEK_HOLE scans every populated 4 KiB XArray entry to EOF
	// in O(N), causing O(N^2) stalls on 80+ GiB GPU carrier files, whereas SEEK_DATA
	// on a populated page returns immediately in a single lookup).
	for _, probe := range [2]int64{offset, offset + length - 1} {
		dataOff, seekErr := unix.Seek(fd, probe, unix.SEEK_DATA)
		if seekErr != nil {
			if seekErr == unix.EINVAL || seekErr == unix.EOPNOTSUPP || seekErr == unix.ENOSYS {
				return true
			}
			return false
		}
		if dataOff != probe {
			return false
		}
	}
	return true
}

func sidecarChunkFullyWritten(localPath, fallbackPath string, offset, length int64) bool {
	if length <= 0 {
		return true
	}
	if offset < 0 {
		return false
	}
	committedWM, hasWM := readSidecarCommittedWatermark(localPath, fallbackPath)

	f, err := os.Open(localPath)
	if err != nil && os.IsNotExist(err) && fallbackPath != "" {
		f, err = os.Open(fallbackPath)
	}
	if err != nil {
		return false
	}
	defer f.Close()

	var st unix.Stat_t
	if err := unix.Fstat(int(f.Fd()), &st); err != nil {
		return false
	}
	if hasWM {
		return st.Size >= offset+length && uint64(offset+length) <= committedWM
	}
	return sidecarOpenChunkFullyWritten(int(f.Fd()), &st, offset, length)
}

func (s *PipelinedUploadSession) runSidecarStreamer(stagingDir string) {
	defer close(s.sidecarDoneCh)

	chunkSize := s.client.ChunkSize
	if chunkSize <= 0 {
		chunkSize = DefaultChunkSize
	}
	nextChunkByRel := make(map[string]int)
	maxCommittedWMByRel := make(map[string]uint64)

	scanOnce := func(finalPass bool) bool {
		if s.aborted.Load() || s.firstErr.Load() != nil {
			return true
		}
		stateFinalized := sidecarStateExists(stagingDir) || sidecarStateExists(s.finalDir)
		if !stateFinalized && !finalPass {
			s.maybeUploadEarlyManifestFromDirs(stagingDir, s.finalDir)
		}

		type carrierDirEntry struct {
			entry      fs.DirEntry
			primaryDir string
		}
		var discovered []carrierDirEntry
		seenNames := make(map[string]bool)

		stageEntries, stageErr := os.ReadDir(filepath.Join(stagingDir, "carriers"))
		if stageErr == nil {
			for _, ent := range stageEntries {
				if !seenNames[ent.Name()] {
					seenNames[ent.Name()] = true
					discovered = append(discovered, carrierDirEntry{entry: ent, primaryDir: stagingDir})
				}
			}
		}
		// Always fall back to (or merge with) s.finalDir/carriers when tmpDir/carriers
		// returns os.IsNotExist or while tmpDir is renamed to s.finalDir before Finish().
		if s.finalDir != "" && filepath.Clean(s.finalDir) != filepath.Clean(stagingDir) {
			if finalEntries, finalErr := os.ReadDir(filepath.Join(s.finalDir, "carriers")); finalErr == nil {
				for _, ent := range finalEntries {
					if !seenNames[ent.Name()] {
						seenNames[ent.Name()] = true
						discovered = append(discovered, carrierDirEntry{entry: ent, primaryDir: s.finalDir})
					}
				}
				stageErr = nil
			}
		}
		if stageErr != nil && len(discovered) == 0 {
			return stateFinalized || finalPass
		}

		finalizeAll := stateFinalized || finalPass
		for _, cand := range discovered {
			entry := cand.entry
			if !finalPass {
				select {
				case <-s.stopSidecarCh:
					return false
				default:
				}
			}
			if entry.IsDir() {
				continue
			}
			name := entry.Name()
			if !strings.HasPrefix(name, "cuinterpose-carrier-") || !strings.HasSuffix(name, ".bin") {
				continue
			}
			rel := "carriers/" + name
			info, infoErr := entry.Info()
			if infoErr != nil && os.IsNotExist(infoErr) && s.finalDir != "" && cand.primaryDir != s.finalDir {
				info, infoErr = os.Stat(filepath.Join(s.finalDir, filepath.FromSlash(rel)))
				if infoErr == nil {
					cand.primaryDir = s.finalDir
				}
			}
			if infoErr != nil || !info.Mode().IsRegular() {
				continue
			}
			size := info.Size()
			nextIdx := nextChunkByRel[rel]
			localCarrierPath := filepath.Join(cand.primaryDir, filepath.FromSlash(rel))
			var fallbackCarrierPath string
			if s.finalDir != "" && filepath.Clean(s.finalDir) != filepath.Clean(cand.primaryDir) {
				fallbackCarrierPath = filepath.Join(s.finalDir, filepath.FromSlash(rel))
			}

			var carrierFile *os.File
			var carrierStat unix.Stat_t
			var punchedBytes int64
			var committedWM uint64
			hasWM := false
			hasCarrierStat := false
			if !finalizeAll && int64(nextIdx+1)*chunkSize <= size {
				committedWM, hasWM = readSidecarCommittedWatermark(localCarrierPath, fallbackCarrierPath)
				if hasWM {
					if prevWM := maxCommittedWMByRel[rel]; committedWM < prevWM {
						committedWM = prevWM
					} else {
						maxCommittedWMByRel[rel] = committedWM
					}
				}
				f, openErr := os.Open(localCarrierPath)
				if openErr != nil && os.IsNotExist(openErr) && fallbackCarrierPath != "" {
					f, openErr = os.Open(fallbackCarrierPath)
				}
				if openErr == nil {
					if hasWM {
						if fErr := unix.Fstat(int(f.Fd()), &carrierStat); fErr == nil {
							hasCarrierStat = true
							size = carrierStat.Size
						}
					} else {
						fileMu := s.sidecarFileMu(rel)
						fileMu.Lock()
						if fErr := unix.Fstat(int(f.Fd()), &carrierStat); fErr == nil {
							hasCarrierStat = true
							size = carrierStat.Size
							s.sidecarPunchMu.RLock()
							punchedBytes = s.punchedBytesByRel[rel]
							s.sidecarPunchMu.RUnlock()
						}
						fileMu.Unlock()
					}
					carrierFile = f
				}
			}

			for int64(nextIdx+1)*chunkSize <= size {
				if s.aborted.Load() || s.firstErr.Load() != nil {
					if carrierFile != nil {
						_ = carrierFile.Close()
					}
					return true
				}
				if !finalPass {
					select {
					case <-s.stopSidecarCh:
						if carrierFile != nil {
							_ = carrierFile.Close()
						}
						return false
					default:
					}
				}
				off := int64(nextIdx) * chunkSize
				if !finalizeAll {
					if hasWM {
						if !hasCarrierStat || carrierStat.Size < off+chunkSize || uint64(off+chunkSize) > committedWM {
							break
						}
					} else if carrierFile == nil || !hasCarrierStat || !sidecarOpenChunkFullyWrittenWithPunched(int(carrierFile.Fd()), &carrierStat, punchedBytes, off, chunkSize) {
						break
					}
				}
				if s.overlapsHolePunchedRange(rel, off, chunkSize) {
					if carrierFile != nil {
						_ = carrierFile.Close()
					}
					s.setFirstErr(fmt.Errorf("refusing to read hole-punched carrier %s chunk %d at offset %d", rel, nextIdx, off))
					return true
				}
				objName := fmt.Sprintf("%s/chunks/%s.part.%04d", s.basePrefix, rel, nextIdx)
				if !s.enqueueSidecarTask(uploadTask{
					localPath:       localCarrierPath,
					fallbackPath:    fallbackCarrierPath,
					relPath:         rel,
					objectName:      objName,
					offset:          off,
					length:          chunkSize,
					chunked:         true,
					punchSidecarRel: rel,
				}) {
					if carrierFile != nil {
						_ = carrierFile.Close()
					}
					return true
				}
				s.markSidecarChunkQueued(rel, nextIdx)
				nextIdx++
				nextChunkByRel[rel] = nextIdx
			}
			if carrierFile != nil {
				_ = carrierFile.Close()
			}

			if finalizeAll && size > 0 {
				numChunks := int((size + chunkSize - 1) / chunkSize)
				for idx := nextIdx; idx < numChunks; idx++ {
					off := int64(idx) * chunkSize
					length := min(chunkSize, size-off)
					if s.overlapsHolePunchedRange(rel, off, length) {
						s.setFirstErr(fmt.Errorf("refusing to read hole-punched carrier %s chunk %d at offset %d", rel, idx, off))
						return true
					}
					objName := fmt.Sprintf("%s/chunks/%s.part.%04d", s.basePrefix, rel, idx)
					if !s.enqueueSidecarTask(uploadTask{
						localPath:       localCarrierPath,
						fallbackPath:    fallbackCarrierPath,
						relPath:         rel,
						objectName:      objName,
						offset:          off,
						length:          length,
						chunked:         true,
						punchSidecarRel: rel,
					}) {
						return true
					}
					s.markSidecarChunkQueued(rel, idx)
					nextIdx = idx + 1
					nextChunkByRel[rel] = nextIdx
				}
				s.mu.Lock()
				s.streamedRelPaths[rel] = FileEntry{
					RelPath: rel,
					Size:    size,
					Mode:    info.Mode().Perm() & 0o777,
					Chunks:  numChunks,
					Chunked: true,
				}
				s.mu.Unlock()
			}
		}
		return finalizeAll
	}

	if scanOnce(false) {
		return
	}

	ticker := time.NewTicker(sidecarPollInterval)
	defer ticker.Stop()
	for {
		select {
		case <-s.abortCh:
			return
		case <-s.stopSidecarCh:
			_ = scanOnce(true)
			return
		default:
		}
		select {
		case <-s.abortCh:
			return
		case <-s.stopSidecarCh:
			_ = scanOnce(true)
			return
		case <-ticker.C:
			if scanOnce(false) {
				return
			}
		}
	}
}
