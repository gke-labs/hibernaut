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
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"hash/crc32"
	"io"
	"io/fs"
	"maps"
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

	"github.com/ai-dynamo/snapshot/agent/pkg/nsmount"
	"github.com/gke-labs/hibernaut/pkg/metrics"
)

func (c *Client) StartPipelinedUpload(ctx context.Context, localBasePath, contentUID, containerName string, log logr.Logger) (*PipelinedUploadSession, error) {
	finalDir, err := nsmount.ResolveArtifactPath(localBasePath, contentUID, containerName)
	if err != nil {
		return nil, err
	}
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		return nil, fmt.Errorf("listen for CRIU page-server: %w", err)
	}
	if c.ChunkSize <= 0 {
		c.ChunkSize = DefaultChunkSize
	}
	c.logHostTransferTelemetry(log, "upload_start", contentUID)
	workers := c.Concurrency
	if workers <= 0 {
		workers = DefaultConcurrency
	}
	uploadWorkerSem := sharedNodeUploadWorkerSem(c.Concurrency)
	if uploadWorkerSem != nil && cap(uploadWorkerSem) > 0 && cap(uploadWorkerSem) < workers {
		workers = cap(uploadWorkerSem)
	}
	compLimiter := activeNodeCompPool()
	if compLimiter != nil {
		if envBytes, envOK := parseEnvMaxCompressedInflightBytes(); c.MaxCompressedInflightBytes > 0 || envOK {
			explicitCap := c.MaxCompressedInflightBytes
			if explicitCap <= 0 {
				explicitCap = envBytes
			}
			compLimiter.NarrowLimit(explicitCap)
		}
	} else {
		compLimiter = sharedDefaultCompLimiter(c.effectiveMaxCompressedInflightBytes())
	}
	nodeSem := sharedNodeCompSem()
	compSlots := min(workers, cap(nodeSem))
	if compLimiter != nil && compLimiter.LimitBytes() > 0 && c.ChunkSize > 0 {
		maxSlotsByBudget := max(2, int(compLimiter.LimitBytes()/(2*c.ChunkSize)))
		compSlots = min(compSlots, maxSlotsByBudget)
	}
	var sessionCompSem chan struct{}
	if compSlots > 0 && compSlots < cap(nodeSem) {
		sessionCompSem = make(chan struct{}, compSlots)
	}
	hedgeCap := max(DefaultTailHedgeMaxRemaining, c.TailHedgeMaxRemaining)
	if ctx == nil {
		ctx = context.Background()
	}
	sessionCtx, sessionCancel := context.WithCancel(ctx)
	port := ln.Addr().(*net.TCPAddr).Port
	s := &PipelinedUploadSession{
		client:              c,
		sessionCtx:          sessionCtx,
		sessionCancel:       sessionCancel,
		computeSHA256:       c.chunkSHA256Enabled(),
		mode:                StreamModePageServer,
		localBasePath:       localBasePath,
		contentUID:          contentUID,
		containerName:       containerName,
		finalDir:            finalDir,
		basePrefix:          c.objectPrefix(contentUID, containerName),
		start:               time.Now(),
		log:                 log,
		taskCh:              make(chan uploadTask, 16384),
		sidecarTaskCh:       make(chan uploadTask, 16384),
		stopScanCh:          make(chan struct{}),
		scanDoneCh:          make(chan struct{}),
		stopSidecarCh:       make(chan struct{}),
		sidecarDoneCh:       make(chan struct{}),
		abortCh:             make(chan struct{}),
		tailDrainCh:         make(chan struct{}),
		stopProgCh:          make(chan struct{}),
		pageServerLn:        ln,
		pageServerPort:      port,
		pageSrv:             newDirectPageServer(ln, port),
		bufSem:              make(chan struct{}, maxInFlightBuffersForHost(c.ChunkSize)),
		compSem:             nodeSem,
		sessionCompSem:      sessionCompSem,
		uploadWorkerSem:     uploadWorkerSem,
		compByteLimiter:     compLimiter,
		hedgeSem:            make(chan struct{}, hedgeCap),
		streamedRelPaths:    make(map[string]FileEntry),
		sidecarFilePunchMu:  make(map[string]*sync.Mutex),
		punchedBytesByRel:   make(map[string]int64),
		maxPunchedEndByRel:  make(map[string]int64),
		holePunchedRanges:   make(map[string][]byteRange),
		sidecarQueuedChunks: make(map[string]map[int]bool),
		objectCRCs:          make(map[string]uint32, 1024),
		objectSHA256s:       make(map[string]string, 1024),
		objectEncodings:     make(map[string]string, 1024),
		objectStoredSizes:   make(map[string]int64, 1024),
	}
	beginLargeTransfer()
	log.Info("Initialized pipelined GCS upload session",
		"bucket", c.Bucket,
		"contentUID", contentUID,
		"nic_speed_mbps", c.NICSpeedMbps(),
		"upload_workers", workers,
		"chunk_size_mib", c.ChunkSize/(1024*1024),
		"max_inflight_upload_mib", s.MaxInflightUploadBytes()/(1024*1024),
	)

	sidecarMaxWorkers := max(1, min(workers, max(4, (workers*35)/100)))
	for w := 0; w < workers; w++ {
		allowSidecarDuringPageStream := w < sidecarMaxWorkers
		s.workerWG.Add(1)
		go func() {
			defer s.workerWG.Done()
			taskCh := s.taskCh
			sidecarCh := s.sidecarTaskCh
			for {
				var t uploadTask
				var ok bool
				t, taskCh, sidecarCh, ok = s.nextUploadTask(taskCh, sidecarCh, allowSidecarDuringPageStream)
				if !ok {
					return
				}
				if s.aborted.Load() || s.firstErr.Load() != nil {
					if t.releaseMemBuf != nil {
						t.releaseMemBuf()
					}
					continue
				}
				s.inFlightUploads.Add(1)
				taskStart := time.Now()
				crc, shaHex, enc, storedSz, err := s.uploadTaskWithAdaptiveEncoding(sessionCtx, t)
				s.inFlightUploads.Add(-1)
				if err != nil {
					if !s.aborted.Load() {
						s.setFirstErr(err)
					}
					continue
				}
				if t.chunked && enc != ChunkEncodingZero {
					s.recordChunkDuration(time.Since(taskStart))
				}
				s.recordObjectResult(t.objectName, crc, shaHex, enc, storedSz)
				s.uploadedChunks.Add(1)
				s.uploadedBytes.Add(t.length)
				s.storedBytes.Add(storedSz)
				if t.chunked {
					switch enc {
					case ChunkEncodingZero:
						s.zeroChunksElided.Add(1)
					case ChunkEncodingZstd:
						s.compressedChunks.Add(1)
					default:
						s.rawChunks.Add(1)
					}
				}
			}
		}()
	}

	go s.runPageServer(ln)

	// Publish in-progress.json asynchronously via s.inProgWG after workers and the
	// CRIU page-server listener are live so StartPipelinedUpload returns immediately
	// without delaying sidecar carrier preparation on the 120s preemption path.
	ip := InProgressSnapshot{
		ContentUID:    contentUID,
		ContainerName: containerName,
		Namespace:     c.Namespace,
		Bucket:        c.Bucket,
		ChunkSize:     c.ChunkSize,
		StartedAt:     s.start.UTC(),
	}
	if ipBytes, mErr := json.Marshal(ip); mErr == nil {
		ipObj := fmt.Sprintf("%s/%s", s.basePrefix, inProgressFileName)
		s.inProgWG.Add(1)
		go func() {
			defer s.inProgWG.Done()
			ipCtx, cancel := context.WithTimeout(sessionCtx, 10*time.Second)
			defer cancel()
			if _, uErr := c.uploadBytesWithCRC(ipCtx, ipObj, ipBytes, "application/json"); uErr != nil {
				log.V(1).Info("Best-effort in-progress marker upload skipped", "error", uErr)
			}
		}()
	}
	s.maybeUploadEarlyManifestFromDirs(s.finalDir)

	go func() {
		ticker := time.NewTicker(5 * time.Second)
		defer ticker.Stop()
		for {
			select {
			case <-s.stopProgCh:
				return
			case <-sessionCtx.Done():
				return
			case <-ticker.C:
				upChunks := s.uploadedChunks.Load()
				upBytes := s.uploadedBytes.Load()
				wireBytes := s.storedBytes.Load()
				if upChunks == 0 {
					continue
				}
				elapsed := time.Since(s.start)
				mbps := float64(upBytes) / (1024 * 1024) / max(elapsed.Seconds(), 0.001)
				s.mu.Lock()
				queued := s.streamedChunks
				s.mu.Unlock()
				log.Info("Pipelined GCS snapshot upload progress",
					"bucket", c.Bucket,
					"contentUID", contentUID,
					"elapsed", elapsed.Round(100*time.Millisecond).String(),
					"queued_stream_chunks", queued,
					"uploaded_chunks", upChunks,
					"logical_mib", fmt.Sprintf("%.1f", float64(upBytes)/(1024*1024)),
					"stored_mib", fmt.Sprintf("%.1f", float64(wireBytes)/(1024*1024)),
					"zero_chunks_elided", s.zeroChunksElided.Load(),
					"compressed_chunks", s.compressedChunks.Load(),
					"carrier_raw_fallbacks", s.carrierRawFallbacks.Load(),
					"hedged_chunks", s.hedgedChunks.Load(),
					"avg_mb_s", fmt.Sprintf("%.1f", mbps),
				)
			}
		}
	}()

	return s, nil
}

func (s *PipelinedUploadSession) acquireCompSlot(ctx context.Context) error {
	if s == nil {
		return context.Canceled
	}
	var ctxDone <-chan struct{}
	if ctx != nil {
		ctxDone = ctx.Done()
	}
	select {
	case <-ctxDone:
		return ctx.Err()
	case <-s.abortCh:
		return context.Canceled
	default:
	}
	if s.sessionCompSem != nil {
		select {
		case s.sessionCompSem <- struct{}{}:
		case <-ctxDone:
			return ctx.Err()
		case <-s.abortCh:
			return context.Canceled
		}
	}
	select {
	case s.compSem <- struct{}{}:
		return nil
	case <-ctxDone:
		if s.sessionCompSem != nil {
			<-s.sessionCompSem
		}
		return ctx.Err()
	case <-s.abortCh:
		if s.sessionCompSem != nil {
			<-s.sessionCompSem
		}
		return context.Canceled
	}
}

func (s *PipelinedUploadSession) releaseCompSlot() {
	if s == nil {
		return
	}
	<-s.compSem
	if s.sessionCompSem != nil {
		<-s.sessionCompSem
	}
}

func (s *PipelinedUploadSession) acquireUploadWorkerSlot(ctx context.Context) error {
	if s == nil || s.uploadWorkerSem == nil {
		return nil
	}
	var ctxDone <-chan struct{}
	if ctx != nil {
		ctxDone = ctx.Done()
	}
	select {
	case <-ctxDone:
		return ctx.Err()
	case <-s.abortCh:
		return context.Canceled
	default:
	}
	select {
	case s.uploadWorkerSem <- struct{}{}:
		return nil
	case <-ctxDone:
		return ctx.Err()
	case <-s.abortCh:
		return context.Canceled
	}
}

func (s *PipelinedUploadSession) releaseUploadWorkerSlot() {
	if s == nil || s.uploadWorkerSem == nil {
		return
	}
	<-s.uploadWorkerSem
}

// runWithUploadWorkerSlot executes fn while holding one slot of the shared
// node-wide upload worker semaphore (enabled by default unless explicitly
// disabled via HIBERNAUT_GCS_SHARED_UPLOAD_WORKERS). It is called strictly around
// outer GCS upload I/O (after raw buffer release and zero-chunk elision, and never
// inside tail-hedge goroutines) and always releases via defer even on panic.
func (s *PipelinedUploadSession) runWithUploadWorkerSlot(ctx context.Context, fn func() error) error {
	if s == nil || s.uploadWorkerSem == nil {
		return fn()
	}
	if err := s.acquireUploadWorkerSlot(ctx); err != nil {
		return err
	}
	defer s.releaseUploadWorkerSlot()
	if s.aborted.Load() || s.firstErr.Load() != nil {
		return context.Canceled
	}
	return fn()
}

const (
	compressedSlab8MiB  = 8 * 1024 * 1024
	compressedSlab16MiB = 16 * 1024 * 1024
	compressedSlab32MiB = 32 * 1024 * 1024
	compressedSlab68MiB = 68 * 1024 * 1024
)

var (
	compressedSlabPool8M = sync.Pool{
		New: func() any {
			b := make([]byte, compressedSlab8MiB)
			return &b
		},
	}
	compressedSlabPool16M = sync.Pool{
		New: func() any {
			b := make([]byte, compressedSlab16MiB)
			return &b
		},
	}
	compressedSlabPool32M = sync.Pool{
		New: func() any {
			b := make([]byte, compressedSlab32MiB)
			return &b
		},
	}
	compressedSlabPool68M = sync.Pool{
		New: func() any {
			b := make([]byte, compressedSlab68MiB)
			return &b
		},
	}
	compressedSlabReturns atomic.Int64
)

// acquireCompressedBufWithBudget returns a slice of length n backed by a size-classed
// sync.Pool slab (<=8 MiB, <=16 MiB, <=32 MiB, <=68 MiB) whose capacity is capped to the
// slab class via a 3-index slice expression, together with an atomic *slabFence. When
// maxBudget > 0 is smaller than the smallest fitting slab class (or n > 68 MiB), it falls
// back to exact make([]byte, n) so cap(buf) == compressedSlabCapacity(n, maxBudget).
// Callers MUST invoke fence.Release() ONLY when the HTTP upload completed cleanly with
// err == nil so a failed or canceled HTTP write goroutine can never race with recycled memory.
func acquireCompressedBufWithBudget(n int, maxBudget int64) ([]byte, *slabFence) {
	if n <= 0 {
		return make([]byte, 0), &slabFence{}
	}
	slabCap := compressedSlabCapacity(n, maxBudget)
	var pool *sync.Pool
	switch slabCap {
	case compressedSlab8MiB:
		pool = &compressedSlabPool8M
	case compressedSlab16MiB:
		pool = &compressedSlabPool16M
	case compressedSlab32MiB:
		pool = &compressedSlabPool32M
	case compressedSlab68MiB:
		pool = &compressedSlabPool68M
	default:
		b := make([]byte, n)
		return b[:n:n], &slabFence{}
	}

	ptr := pool.Get().(*[]byte)
	slab := *ptr
	if cap(slab) < slabCap {
		slab = make([]byte, slabCap)
	}
	slab = slab[:slabCap:slabCap]
	*ptr = slab
	fence := &slabFence{
		pool:    pool,
		ptr:     ptr,
		slab:    slab,
		slabCap: slabCap,
	}
	return slab[:n:slabCap], fence
}

// acquireCompressedBuf returns a slice of length n backed by a size-classed sync.Pool slab
// (<=8 MiB, <=16 MiB, <=32 MiB, <=68 MiB) and an atomic slabFence-backed release callback.
func acquireCompressedBuf(n int) ([]byte, func()) {
	buf, fence := acquireCompressedBufWithBudget(n, 0)
	return buf, func() {
		fence.Release()
	}
}

func (s *PipelinedUploadSession) acquireCompDstBuf(capHint int) []byte {
	if v := s.compDstPool.Get(); v != nil {
		b := *(v.(*[]byte))
		if cap(b) >= capHint {
			return b[:0]
		}
	}
	return make([]byte, 0, capHint)
}

func (s *PipelinedUploadSession) releaseCompDstBuf(b []byte) {
	if cap(b) == 0 {
		return
	}
	b = b[:0]
	s.compDstPool.Put(&b)
}

func (s *PipelinedUploadSession) acquireCompRawBuf(size int) []byte {
	if v := s.compRawPool.Get(); v != nil {
		b := *(v.(*[]byte))
		if cap(b) >= size {
			return b[:size]
		}
	}
	return make([]byte, size)
}

func (s *PipelinedUploadSession) releaseCompRawBuf(b []byte) {
	if cap(b) == 0 {
		return
	}
	b = b[:0]
	s.compRawPool.Put(&b)
}

func (s *PipelinedUploadSession) acquireCompressedInflightBytes(ctx context.Context, n int64) error {
	if s == nil || s.compByteLimiter == nil || n <= 0 {
		return nil
	}
	return s.compByteLimiter.Acquire(ctx, s.abortCh, n)
}

func (s *PipelinedUploadSession) releaseCompressedInflightBytes(n int64) {
	if s == nil || s.compByteLimiter == nil || n <= 0 {
		return
	}
	s.compByteLimiter.Release(n)
}

// PeakCompressedInflightBytes returns the peak concurrent compressed chunk slab capacity
// (in bytes) observed in flight during this upload session.
func (s *PipelinedUploadSession) PeakCompressedInflightBytes() int64 {
	if s == nil || s.compByteLimiter == nil {
		return 0
	}
	return s.compByteLimiter.PeakBytes()
}

// MaxInflightUploadBytes returns the maximum concurrent compressed upload slab residency
// budget (in bytes) enforced by this upload session's byte limiter.
func (s *PipelinedUploadSession) MaxInflightUploadBytes() int64 {
	if s == nil {
		return 0
	}
	if s.compByteLimiter != nil {
		return s.compByteLimiter.LimitBytes()
	}
	if s.client != nil {
		return s.client.MaxInflightUploadBytes()
	}
	return 0
}

func (s *PipelinedUploadSession) uploadTaskWithAdaptiveEncoding(ctx context.Context, t uploadTask) (uint32, string, string, int64, error) {
	origRelease := t.releaseMemBuf
	var releaseOnce sync.Once
	releaseMem := func() {
		if origRelease != nil {
			releaseOnce.Do(origRelease)
		}
	}
	t.releaseMemBuf = releaseMem
	defer releaseMem()

	if t.memBuf == nil && t.relPath != "" && s.overlapsHolePunchedRange(t.relPath, t.offset, t.length) {
		return 0, "", "", 0, fmt.Errorf("refusing to read hole-punched carrier %s at [%d, %d)", t.relPath, t.offset, t.offset+t.length)
	}

	wantSHA := s != nil && s.computeSHA256
	c := s.client
	uploadSlice := func(task uploadTask) (uint32, string, error) {
		var crc uint32
		var shaHex string
		err := s.runWithUploadWorkerSlot(ctx, func() error {
			var uErr error
			crc, shaHex, uErr = c.uploadSliceWithSession(ctx, s, task, wantSHA)
			return uErr
		})
		return crc, shaHex, err
	}
	uploadZstd := func(objName string, data []byte) error {
		return s.runWithUploadWorkerSlot(ctx, func() error {
			_, uErr := c.uploadBytesWithMode(ctx, s, objName, data, "application/zstd", uploadModeImmutable, true)
			return uErr
		})
	}
	if !t.chunked || !c.ChunkCompressionEnabled || t.length <= 0 {
		crc, shaHex, err := uploadSlice(t)
		if err != nil {
			return 0, "", "", 0, err
		}
		s.punchSidecarChunkAfterUpload(t)
		return crc, shaHex, ChunkEncodingRaw, t.length, nil
	}

	// Path 1: In-memory page-server chunk (pages-*.img / shmem).
	if t.memBuf != nil {
		rawSlice := t.memBuf[:t.length]
		if isAllZeroBytes(rawSlice) {
			crc := zeroChunkCRC32C(t.length)
			var shaHex string
			if wantSHA {
				shaHex = zeroChunkSHA256(t.length)
			}
			releaseMem()
			return crc, shaHex, ChunkEncodingZero, 0, nil
		}

		// Probe 4 x 64 KiB windows before acquiring compSem or allocating a 64 MiB zstd
		// destination buffer so incompressible FP16/BF16/optimizer RAM chunks stream raw
		// immediately with on-the-wire CRC32C and SHA-256 hashing.
		if probeSliceCompressible(rawSlice) {
			if err := s.acquireCompSlot(ctx); err != nil {
				releaseMem()
				return 0, "", "", 0, err
			}
			compDst := s.acquireCompDstBuf(zstdMaxEncodedLen(len(rawSlice)))
			compressed, ok := compressPreprobedChunkIfBeneficial(rawSlice, compDst)
			if ok {
				plainCRC := crc32.Checksum(rawSlice, castagnoliTable)
				var shaHex string
				if wantSHA {
					sum := sha256.Sum256(rawSlice)
					shaHex = hex.EncodeToString(sum[:])
				}
				// Release uncompressed page-server buffer BEFORE waiting on compressed
				// byte budget or network RTT so CRIU capture never stalls on bufSem.
				releaseMem()
				compLen := int64(len(compressed))
				zstObj := chunkObjectNameForEncoding(t.objectName, ChunkEncodingZstd)
				if compLen >= int64(cap(compressed))/2 && (s.compByteLimiter == nil || int64(cap(compressed)) <= s.compByteLimiter.LimitBytes()/2) {
					heldBytes := int64(cap(compressed))
					if err := s.acquireCompressedInflightBytes(ctx, heldBytes); err != nil {
						s.releaseCompDstBuf(compressed)
						s.releaseCompSlot()
						return 0, "", "", 0, err
					}
					s.releaseCompSlot()
					defer s.releaseCompressedInflightBytes(heldBytes)
					if err := uploadZstd(zstObj, compressed); err != nil {
						return 0, "", "", 0, err
					}
					s.releaseCompDstBuf(compressed)
					return plainCRC, shaHex, ChunkEncodingZstd, compLen, nil
				}
				var maxBudget int64
				if s.compByteLimiter != nil {
					maxBudget = s.compByteLimiter.LimitBytes()
				}
				heldBytes := int64(compressedSlabCapacity(len(compressed), maxBudget))
				if err := s.acquireCompressedInflightBytes(ctx, heldBytes); err != nil {
					s.releaseCompDstBuf(compressed)
					s.releaseCompSlot()
					return 0, "", "", 0, err
				}
				payload, payloadFence := acquireCompressedBufWithBudget(len(compressed), maxBudget)
				copy(payload, compressed)
				s.releaseCompDstBuf(compressed)
				s.releaseCompSlot()
				defer s.releaseCompressedInflightBytes(int64(cap(payload)))

				if err := uploadZstd(zstObj, payload); err != nil {
					return 0, "", "", 0, err
				}
				payloadFence.Release()
				return plainCRC, shaHex, ChunkEncodingZstd, compLen, nil
			}
			s.releaseCompDstBuf(compDst)
			s.releaseCompSlot()
		}

		crc, shaHex, err := uploadSlice(t)
		releaseMem()
		if err != nil {
			return 0, "", "", 0, err
		}
		return crc, shaHex, ChunkEncodingRaw, t.length, nil
	}

	// Path 2: File-backed chunk (carriers/*.bin or >ChunkSize regular file).
	// Probe 4 x 64 KiB windows (256 KiB total) before allocating a full-chunk read buffer so
	// dense BF16/FP8 GPU weight chunks stream raw directly from file to socket with zero copy.
	f, openErr := os.Open(t.localPath)
	if openErr != nil && os.IsNotExist(openErr) && t.fallbackPath != "" {
		f, openErr = os.Open(t.fallbackPath)
	}
	if openErr != nil {
		return 0, "", "", 0, openErr
	}
	compressible, probeErr := probeFileSectionCompressible(f, t.offset, t.length)
	if probeErr != nil || !compressible {
		_ = f.Close()
		crc, shaHex, err := uploadSlice(t)
		if err != nil {
			return 0, "", "", 0, err
		}
		s.punchSidecarChunkAfterUpload(t)
		return crc, shaHex, ChunkEncodingRaw, t.length, nil
	}

	if err := s.acquireCompSlot(ctx); err != nil {
		_ = f.Close()
		return 0, "", "", 0, err
	}
	// Never block on rawPool.Acquire while holding compSem, because Path 1
	// page-server chunks hold rawPool while waiting for compSem. On rawPool exhaustion,
	// release compSem immediately and stream raw directly from disk with zero RAM buffer.
	var rawPool *compressedByteLimiter
	var rawPoolHeld int64
	if pool := activeNodeRawPool(); pool != nil {
		if !pool.TryAcquire(t.length) {
			s.releaseCompSlot()
			_ = f.Close()
			s.carrierRawFallbacks.Add(1)
			metrics.Default().RecordCarrierRawFallback(1)
			crc, shaHex, err := uploadSlice(t)
			if err != nil {
				return 0, "", "", 0, err
			}
			s.punchSidecarChunkAfterUpload(t)
			return crc, shaHex, ChunkEncodingRaw, t.length, nil
		}
		rawPool = pool
		rawPoolHeld = t.length
	}
	rawBuf := s.acquireCompRawBuf(int(t.length))
	var releaseRawOnce sync.Once
	releaseRaw := func() {
		releaseRawOnce.Do(func() {
			s.releaseCompRawBuf(rawBuf)
			if rawPoolHeld > 0 && rawPool != nil {
				rawPool.Release(rawPoolHeld)
			}
		})
	}
	defer releaseRaw()
	_, readErr := io.ReadFull(io.NewSectionReader(f, t.offset, t.length), rawBuf)
	_ = f.Close()
	if readErr != nil {
		releaseRaw()
		s.releaseCompSlot()
		return 0, "", "", 0, readErr
	}

	if isAllZeroBytes(rawBuf) {
		releaseRaw()
		s.releaseCompSlot()
		var shaHex string
		if wantSHA {
			shaHex = zeroChunkSHA256(t.length)
		}
		s.punchSidecarChunkAfterUpload(t)
		return zeroChunkCRC32C(t.length), shaHex, ChunkEncodingZero, 0, nil
	}

	compDst := s.acquireCompDstBuf(zstdMaxEncodedLen(len(rawBuf)))
	compressed, ok := compressChunkIfBeneficial(rawBuf, compDst)
	if ok {
		plainCRC := crc32.Checksum(rawBuf, castagnoliTable)
		var shaHex string
		if wantSHA {
			sum := sha256.Sum256(rawBuf)
			shaHex = hex.EncodeToString(sum[:])
		}
		releaseRaw()
		compLen := int64(len(compressed))
		zstObj := chunkObjectNameForEncoding(t.objectName, ChunkEncodingZstd)
		if compLen >= int64(cap(compressed))/2 && (s.compByteLimiter == nil || int64(cap(compressed)) <= s.compByteLimiter.LimitBytes()/2) {
			heldBytes := int64(cap(compressed))
			if err := s.acquireCompressedInflightBytes(ctx, heldBytes); err != nil {
				s.releaseCompDstBuf(compressed)
				s.releaseCompSlot()
				return 0, "", "", 0, err
			}
			s.releaseCompSlot()
			defer s.releaseCompressedInflightBytes(heldBytes)
			if err := uploadZstd(zstObj, compressed); err != nil {
				return 0, "", "", 0, err
			}
			s.releaseCompDstBuf(compressed)
			s.punchSidecarChunkAfterUpload(t)
			return plainCRC, shaHex, ChunkEncodingZstd, compLen, nil
		}
		var maxBudget int64
		if s.compByteLimiter != nil {
			maxBudget = s.compByteLimiter.LimitBytes()
		}
		heldBytes := int64(compressedSlabCapacity(len(compressed), maxBudget))
		if err := s.acquireCompressedInflightBytes(ctx, heldBytes); err != nil {
			s.releaseCompDstBuf(compressed)
			s.releaseCompSlot()
			return 0, "", "", 0, err
		}
		payload, payloadFence := acquireCompressedBufWithBudget(len(compressed), maxBudget)
		copy(payload, compressed)
		s.releaseCompDstBuf(compressed)
		s.releaseCompSlot()
		defer s.releaseCompressedInflightBytes(int64(cap(payload)))

		if err := uploadZstd(zstObj, payload); err != nil {
			return 0, "", "", 0, err
		}
		payloadFence.Release()
		s.punchSidecarChunkAfterUpload(t)
		return plainCRC, shaHex, ChunkEncodingZstd, compLen, nil
	}
	s.releaseCompDstBuf(compDst)
	releaseRaw()
	s.releaseCompSlot()

	crc, shaHex, err := uploadSlice(t)
	if err != nil {
		return 0, "", "", 0, err
	}
	s.punchSidecarChunkAfterUpload(t)
	return crc, shaHex, ChunkEncodingRaw, t.length, nil
}

func extractCompletedPartsByRel(basePrefix string, objectCRCs map[string]uint32) map[string]map[int]bool {
	out := make(map[string]map[int]bool)
	chunksPrefix := basePrefix + "/chunks/"
	for objName := range objectCRCs {
		if rel, part, ok := parseChunkObjectRelAndPart(objName, chunksPrefix); ok {
			if out[rel] == nil {
				out[rel] = make(map[int]bool)
			}
			out[rel][part] = true
			continue
		}
		if strings.HasPrefix(objName, chunksPrefix) {
			rest := strings.TrimPrefix(objName, chunksPrefix)
			rest = strings.TrimSuffix(rest, ".zst")
			if sep := strings.LastIndex(rest, "/chunk."); sep > 0 {
				rel := rest[:sep]
				if part, pErr := strconv.Atoi(rest[sep+len("/chunk."):]); pErr == nil && part >= 0 {
					if out[rel] == nil {
						out[rel] = make(map[int]bool)
					}
					out[rel][part] = true
				}
			}
		}
	}
	return out
}

func (s *PipelinedUploadSession) Finish(ctx context.Context) (TransferStats, error) {
	if ctx == nil {
		ctx = context.Background()
	}
	if err := ctx.Err(); err != nil {
		s.Abort()
		return TransferStats{}, err
	}
	finishDone := make(chan struct{})
	var cancelAborted atomic.Bool
	if ctx.Done() != nil {
		go func() {
			select {
			case <-finishDone:
			case <-ctx.Done():
				cancelAborted.Store(true)
				s.Abort()
			}
		}()
	}
	defer close(finishDone)
	defer s.stopProgressTicker()
	defer func() {
		if s.sessionCancel != nil {
			s.sessionCancel()
		}
	}()
	var finishTransferredBytes int64
	defer func() {
		s.finishLargeTransfer(finishTransferredBytes)
	}()
	tailStart := time.Now()
	s.stopSidecar()
	if s.sidecarStarted.Load() {
		<-s.sidecarDoneCh
	}
	s.stopScanOnce.Do(func() {
		close(s.stopScanCh)
	})
	if s.pageSrv != nil {
		s.pageSrv.closeListenerAndUnvalidatedConns()
	} else if s.pageServerLn != nil {
		_ = s.pageServerLn.Close()
	}
	<-s.scanDoneCh
	sessionCtxErr := func() error {
		if s.sessionCtx != nil {
			return s.sessionCtx.Err()
		}
		return nil
	}
	canceledErr := func() error {
		if errVal := s.firstErr.Load(); IsQuotaExhausted(errVal) {
			return errVal
		}
		if cErr := ctx.Err(); cErr != nil {
			return cErr
		}
		if errVal := s.firstErr.Load(); errVal != nil && !errors.Is(errVal, context.Canceled) && !errors.Is(errVal, context.DeadlineExceeded) {
			return errVal
		}
		if sErr := sessionCtxErr(); sErr != nil {
			return sErr
		}
		return context.Canceled
	}
	if cancelAborted.Load() || ctx.Err() != nil || sessionCtxErr() != nil {
		s.markTailDrain()
		s.closeUploadTaskChannels()
		s.workerWG.Wait()
		s.inProgWG.Wait()
		return TransferStats{}, canceledErr()
	}
	if errVal := s.firstErr.Load(); errVal != nil {
		s.markTailDrain()
		s.closeUploadTaskChannels()
		s.workerWG.Wait()
		s.inProgWG.Wait()
		return TransferStats{}, errVal
	}

	var entries []FileEntry
	var totalBytes int64
	var totalChunks int

	s.mu.Lock()
	for _, vf := range s.virtualFiles {
		entries = append(entries, vf)
		totalBytes += vf.Size
		totalChunks += vf.Chunks
	}
	skipRel := maps.Clone(s.streamedRelPaths)
	sidecarRels := slices.Sorted(maps.Keys(s.streamedRelPaths))
	for _, rel := range sidecarRels {
		fe := s.streamedRelPaths[rel]
		entries = append(entries, fe)
		totalBytes += fe.Size
		totalChunks += fe.Chunks
	}
	s.mu.Unlock()

	s.sidecarPunchMu.RLock()
	sidecarQueued := make(map[string]map[int]bool, len(s.sidecarQueuedChunks))
	for rel, parts := range s.sidecarQueuedChunks {
		sidecarQueued[rel] = maps.Clone(parts)
	}
	maxPunchedEnd := maps.Clone(s.maxPunchedEndByRel)
	for rel, ranges := range s.holePunchedRanges {
		for _, r := range ranges {
			if r.end > maxPunchedEnd[rel] {
				maxPunchedEnd[rel] = r.end
			}
		}
	}
	s.sidecarPunchMu.RUnlock()

	s.crcMu.Lock()
	completedParts := extractCompletedPartsByRel(s.basePrefix, s.objectCRCs)
	s.crcMu.Unlock()

	chunkSize := s.client.ChunkSize
	if chunkSize <= 0 {
		chunkSize = DefaultChunkSize
	}

	// Upload final files/<manifest>.hmac (and legacy <manifest>.hmac) BEFORE WalkDir
	// enqueues files/<manifest> so concurrent unindexed readers never observe final
	// files/manifest.yaml before its matching .hmac signature, while leaving any prior
	// files/manifest.yaml.early +.early.hmac objects untouched.
	if len(s.client.ManifestHMACKey) > 0 {
		for _, mName := range []string{"manifest.yaml", "checkpoint-manifest.yaml"} {
			if mBytes, mErr := os.ReadFile(filepath.Join(s.finalDir, mName)); mErr == nil && len(mBytes) > 0 {
				mSig := ComputeManifestBytesHMAC(s.contentUID, s.containerName, s.client.Namespace, mBytes, s.client.ManifestHMACKey)
				filesSigObj := fmt.Sprintf("%s/files/%s.hmac", s.basePrefix, mName)
				if _, uErr := s.client.uploadBytesWithMode(ctx, s, filesSigObj, []byte(mSig), "text/plain", uploadModeImmutable, false); uErr != nil {
					s.markTailDrain()
					s.closeUploadTaskChannels()
					s.workerWG.Wait()
					s.inProgWG.Wait()
					return TransferStats{}, fmt.Errorf("upload manifest HMAC %s: %w", filesSigObj, uErr)
				}
				legacySigObj := fmt.Sprintf("%s/%s.hmac", s.basePrefix, mName)
				_ = s.client.uploadBytesWithRetry(ctx, legacySigObj, []byte(mSig), "text/plain")
				break
			}
		}
	}

	err := filepath.WalkDir(s.finalDir, func(path string, d fs.DirEntry, err error) error {
		if err != nil {
			return err
		}
		if path == s.finalDir || d.IsDir() {
			return nil
		}
		// Never record or follow symlinks in localDir when building SnapshotIndex.Files.
		if d.Type()&os.ModeSymlink != 0 {
			return nil
		}
		rel, err := filepath.Rel(s.finalDir, path)
		if err != nil {
			return err
		}
		rel = filepath.ToSlash(rel)
		if rel == stagedMarkerFileName || strings.HasPrefix(rel, ".gcs-") || isSidecarWatermarkRelPath(rel) {
			return nil
		}
		info, err := d.Info()
		if err != nil {
			return err
		}
		if info.Mode()&os.ModeSymlink != 0 {
			return nil
		}
		if !info.Mode().IsRegular() {
			return nil
		}
		cleanRel, relErr := validateSnapshotRelPath(rel)
		if relErr != nil {
			return relErr
		}
		rel = cleanRel

		if fe, alreadyStreamed := skipRel[rel]; alreadyStreamed {
			if info.Size() != fe.Size {
				return fmt.Errorf("sidecar carrier %s size changed after streaming (%d -> %d)", rel, fe.Size, info.Size())
			}
			qParts := sidecarQueued[rel]
			cParts := completedParts[rel]
			for idx := 0; idx < fe.Chunks; idx++ {
				if !qParts[idx] && !cParts[idx] {
					return fmt.Errorf("streamed carrier %s missing chunk %d of %d", rel, idx, fe.Chunks)
				}
			}
			return nil
		}

		size := info.Size()
		qParts := sidecarQueued[rel]
		cParts := completedParts[rel]
		punchedEnd := maxPunchedEnd[rel]
		if len(qParts) > 0 || len(cParts) > 0 || punchedEnd > 0 || s.overlapsHolePunchedRange(rel, 0, max(size, int64(1))) {
			if size <= 0 {
				return fmt.Errorf("partially streamed or hole-punched carrier %s has invalid size %d", rel, size)
			}
			numChunks := int((size + chunkSize - 1) / chunkSize)
			maxCoveredIdx := -1
			for idx := range qParts {
				if idx > maxCoveredIdx {
					maxCoveredIdx = idx
				}
			}
			for idx := range cParts {
				if idx > maxCoveredIdx {
					maxCoveredIdx = idx
				}
			}
			punchedChunks := 0
			if punchedEnd > 0 {
				punchedChunks = int((punchedEnd + chunkSize - 1) / chunkSize)
			}
			boundaryChunks := max(maxCoveredIdx+1, punchedChunks)
			if boundaryChunks > numChunks {
				return fmt.Errorf("partially streamed carrier %s truncated below streamed/hole-punched boundary (%d chunks > %d)", rel, boundaryChunks, numChunks)
			}
			for idx := 0; idx < boundaryChunks; idx++ {
				if !qParts[idx] && !cParts[idx] {
					return fmt.Errorf("partially streamed carrier %s missing chunk %d below streamed/hole-punched boundary %d; refusing to re-read hole-punched file", rel, idx, boundaryChunks)
				}
			}
			totalBytes += size
			totalChunks += numChunks
			for idx := boundaryChunks; idx < numChunks; idx++ {
				off := int64(idx) * chunkSize
				length := min(chunkSize, size-off)
				if s.overlapsHolePunchedRange(rel, off, length) {
					return fmt.Errorf("refusing to upload tail chunk %d of %s overlapping hole-punched range at offset %d", idx, rel, off)
				}
				objName := fmt.Sprintf("%s/chunks/%s.part.%04d", s.basePrefix, rel, idx)
				if !s.enqueuePriorityTask(uploadTask{
					localPath:  path,
					relPath:    rel,
					objectName: objName,
					offset:     off,
					length:     length,
					chunked:    true,
				}) {
					if cErr := ctx.Err(); cErr != nil {
						return cErr
					}
					return context.Canceled
				}
			}
			entries = append(entries, FileEntry{
				RelPath: rel,
				Size:    size,
				Mode:    info.Mode().Perm() & 0o777,
				Chunks:  numChunks,
				Chunked: true,
			})
			return nil
		}

		totalBytes += size
		sanitizedMode := info.Mode().Perm() & 0o777
		if size <= chunkSize {
			objName := fmt.Sprintf("%s/files/%s", s.basePrefix, rel)
			totalChunks++
			if !s.enqueuePriorityTask(uploadTask{
				localPath:  path,
				relPath:    rel,
				objectName: objName,
				offset:     0,
				length:     size,
			}) {
				if cErr := ctx.Err(); cErr != nil {
					return cErr
				}
				return context.Canceled
			}
			entries = append(entries, FileEntry{
				RelPath: rel,
				Size:    size,
				Mode:    sanitizedMode,
				Chunks:  1,
			})
		} else {
			numChunks := int((size + chunkSize - 1) / chunkSize)
			totalChunks += numChunks
			for idx := 0; idx < numChunks; idx++ {
				off := int64(idx) * chunkSize
				length := min(chunkSize, size-off)
				objName := fmt.Sprintf("%s/chunks/%s.part.%04d", s.basePrefix, rel, idx)
				if !s.enqueuePriorityTask(uploadTask{
					localPath:  path,
					relPath:    rel,
					objectName: objName,
					offset:     off,
					length:     length,
					chunked:    true,
				}) {
					if cErr := ctx.Err(); cErr != nil {
						return cErr
					}
					return context.Canceled
				}
			}
			entries = append(entries, FileEntry{
				RelPath: rel,
				Size:    size,
				Mode:    sanitizedMode,
				Chunks:  numChunks,
				Chunked: true,
			})
		}
		return nil
	})
	if err != nil {
		s.markTailDrain()
		s.closeUploadTaskChannels()
		s.workerWG.Wait()
		s.inProgWG.Wait()
		if cancelAborted.Load() || ctx.Err() != nil || sessionCtxErr() != nil {
			return TransferStats{}, canceledErr()
		}
		if errVal := s.firstErr.Load(); errVal != nil {
			return TransferStats{}, errVal
		}
		return TransferStats{}, fmt.Errorf("walk finalized snapshot dir %s: %w", s.finalDir, err)
	}

	s.markTailDrain()
	s.closeUploadTaskChannels()
	s.workerWG.Wait()
	if cancelAborted.Load() || ctx.Err() != nil || sessionCtxErr() != nil {
		s.inProgWG.Wait()
		return TransferStats{}, canceledErr()
	}
	if errVal := s.firstErr.Load(); errVal != nil {
		s.inProgWG.Wait()
		return TransferStats{}, errVal
	}

	var integrityAssembleErr error
	s.crcMu.Lock()
	for i := range entries {
		e := &entries[i]
		if e.Chunks <= 0 {
			if e.Size > 0 {
				integrityAssembleErr = fmt.Errorf("snapshot file %s (size %d) has invalid chunk count %d", e.RelPath, e.Size, e.Chunks)
				break
			}
			continue
		}
		if !e.Chunked && e.Chunks == 1 {
			objName := fmt.Sprintf("%s/files/%s", s.basePrefix, e.RelPath)
			crc, ok := s.objectCRCs[objName]
			if !ok {
				integrityAssembleErr = fmt.Errorf("missing recorded CRC32C for single-object snapshot file %s", e.RelPath)
				break
			}
			e.CRC32C = crc
			e.ChunkCRC32Cs = []uint32{crc}
			if s.computeSHA256 {
				shaHex, shaOK := s.objectSHA256s[objName]
				if !shaOK || shaHex == "" {
					integrityAssembleErr = fmt.Errorf("missing recorded SHA-256 for single-object snapshot file %s", e.RelPath)
					break
				}
				e.SHA256 = shaHex
				e.ChunkSHA256s = []string{shaHex}
			}
		} else {
			crcs := make([]uint32, e.Chunks)
			var shas []string
			if s.computeSHA256 {
				shas = make([]string, e.Chunks)
			}
			encodings := make([]string, e.Chunks)
			storedSizes := make([]int64, e.Chunks)
			anyNonRaw := false
			for part := 0; part < e.Chunks; part++ {
				objName := fmt.Sprintf("%s/chunks/%s.part.%04d", s.basePrefix, e.RelPath, part)
				crc, ok := s.objectCRCs[objName]
				if !ok {
					integrityAssembleErr = fmt.Errorf("missing recorded CRC32C for chunked snapshot file %s part %d/%d", e.RelPath, part, e.Chunks)
					break
				}
				crcs[part] = crc
				if s.computeSHA256 {
					shaHex := s.objectSHA256s[objName]
					if shaHex == "" {
						integrityAssembleErr = fmt.Errorf("missing recorded SHA-256 for chunked snapshot file %s part %d/%d", e.RelPath, part, e.Chunks)
						break
					}
					shas[part] = shaHex
				}
				enc := s.objectEncodings[objName]
				if enc == "" {
					enc = ChunkEncodingRaw
				}
				if enc != ChunkEncodingRaw {
					anyNonRaw = true
				}
				encodings[part] = enc
				storedSizes[part] = s.objectStoredSizes[objName]
			}
			if integrityAssembleErr != nil {
				break
			}
			if len(crcs) != e.Chunks {
				integrityAssembleErr = fmt.Errorf("incomplete chunk CRC32C table for %s: got %d, want %d", e.RelPath, len(crcs), e.Chunks)
				break
			}
			e.ChunkCRC32Cs = crcs
			if s.computeSHA256 {
				e.ChunkSHA256s = shas
			}
			if anyNonRaw {
				e.ChunkEncodings = encodings
				e.ChunkStoredSizes = storedSizes
			}
		}
	}
	s.crcMu.Unlock()
	if integrityAssembleErr != nil {
		s.inProgWG.Wait()
		return TransferStats{}, integrityAssembleErr
	}
	if errVal := s.firstErr.Load(); errVal != nil {
		s.inProgWG.Wait()
		return TransferStats{}, errVal
	}

	hasManifest := false
	hasPstree := false
	for _, e := range entries {
		switch e.RelPath {
		case "manifest.yaml", "checkpoint-manifest.yaml":
			hasManifest = e.Size > 0
		case "pstree.img":
			hasPstree = e.Size > 0
		}
	}
	if !hasManifest || !hasPstree {
		s.inProgWG.Wait()
		return TransferStats{}, fmt.Errorf("incomplete snapshot %s: missing manifest.yaml (%v) or pstree.img (%v)", s.contentUID, hasManifest, hasPstree)
	}

	idx := SnapshotIndex{
		ContentUID:    s.contentUID,
		ContainerName: s.containerName,
		Namespace:     s.client.Namespace,
		ChunkSize:     chunkSize,
		TotalBytes:    totalBytes,
		TotalChunks:   totalChunks,
		Files:         entries,
		CreatedAt:     time.Now().UTC(),
	}
	if len(s.client.ManifestHMACKey) > 0 {
		sig, sigErr := ComputeSnapshotIndexHMAC(idx, s.client.ManifestHMACKey)
		if sigErr != nil {
			s.inProgWG.Wait()
			return TransferStats{}, fmt.Errorf("sign snapshot index: %w", sigErr)
		}
		idx.HMACKeyID = s.client.ManifestHMACKeyID
		idx.HMACSHA256 = sig
	}
	idxBytes, err := json.Marshal(idx)
	if err != nil {
		s.inProgWG.Wait()
		return TransferStats{}, err
	}
	// Commit gcs-index.json via deadline-aware retry policy. Never delete already-uploaded
	// chunk objects if Finish fails or hits context deadline (#642 principle).
	indexObj := fmt.Sprintf("%s/%s", s.basePrefix, indexFileName)
	if err := s.client.uploadBytesWithRetry(ctx, indexObj, idxBytes, "application/json"); err != nil {
		s.inProgWG.Wait()
		return TransferStats{}, fmt.Errorf("upload snapshot index: %w", err)
	}

	// Best-effort cleanup of in-progress.json after gcs-index.json is durably committed.
	s.inProgWG.Wait()
	ipObj := fmt.Sprintf("%s/%s", s.basePrefix, inProgressFileName)
	ipDelCtx, ipDelCancel := context.WithTimeout(context.WithoutCancel(ctx), 5*time.Second)
	if ipErr := s.client.deleteObjectWithRetry(ipDelCtx, ipObj); ipErr != nil {
		s.log.V(1).Info("Best-effort in-progress marker cleanup skipped after commit", "object", ipObj, "error", ipErr)
	}
	ipDelCancel()

	dur := time.Since(s.start)
	tailDur := time.Since(tailStart)
	mbps := float64(totalBytes) / (1024 * 1024) / max(dur.Seconds(), 0.001)
	stats := TransferStats{
		StreamMode:          s.mode,
		TotalBytes:          totalBytes,
		StoredBytes:         s.storedBytes.Load(),
		TotalFiles:          len(entries),
		TotalChunks:         totalChunks,
		StreamedChunks:      s.streamedChunks,
		ZeroChunksElided:    int(s.zeroChunksElided.Load()),
		CompressedChunks:    int(s.compressedChunks.Load()),
		RawChunks:           int(s.rawChunks.Load()),
		CarrierRawFallbacks: int(s.carrierRawFallbacks.Load()),
		TailHedgedChunks:    int(s.hedgedChunks.Load()),
		CRC32CVerified:      true,
		Duration:            dur,
		TailDuration:        tailDur,
		ThroughputMBps:      mbps,
	}
	s.log.Info("Pipelined GCS snapshot upload complete",
		"bucket", s.client.Bucket,
		"contentUID", s.contentUID,
		"stream_mode", s.mode,
		"chunk_size_mib", chunkSize/(1024*1024),
		"crc32c_verified", true,
		"files", stats.TotalFiles,
		"chunks", stats.TotalChunks,
		"streamed_chunks_during_dump", stats.StreamedChunks,
		"zero_chunks_elided", stats.ZeroChunksElided,
		"compressed_chunks", stats.CompressedChunks,
		"raw_chunks", stats.RawChunks,
		"carrier_raw_fallbacks", stats.CarrierRawFallbacks,
		"tail_hedged_chunks", stats.TailHedgedChunks,
		"bytes", stats.TotalBytes,
		"stored_bytes", stats.StoredBytes,
		"total_pipeline_duration", stats.Duration.Round(time.Millisecond).String(),
		"post_dump_tail_duration", stats.TailDuration.Round(time.Millisecond).String(),
		"effective_mb_s", fmt.Sprintf("%.1f", stats.ThroughputMBps),
	)
	s.client.logHostTransferTelemetry(s.log, "upload_finish", s.contentUID)
	finishTransferredBytes = max(totalBytes, stats.StoredBytes)
	// Atomically rename the local artifact directory before background deletion so
	// tmpfs RAM is freed asynchronously without racing with same-node restores.
	trashDir := fmt.Sprintf("%s.cleanup-%d", s.finalDir, time.Now().UnixNano())
	if err := os.Rename(s.finalDir, trashDir); err == nil {
		go func(dir string) {
			_ = os.RemoveAll(dir)
		}(trashDir)
	} else {
		go func(dir string) {
			_ = os.RemoveAll(dir)
		}(s.finalDir)
	}
	return stats, nil
}

type gcsUploadResponse struct {
	Name        string `json:"name"`
	Bucket      string `json:"bucket"`
	CRC32C      string `json:"crc32c"`
	Size        string `json:"size"`
	Generation  string `json:"generation"`
	TimeCreated string `json:"timeCreated"`
	Updated     string `json:"updated"`
}

// ObjectMetadata represents parsed GCS object metadata returned by the JSON API
// (GET /storage/v1/b/{bucket}/o/{object} without alt=media).
type ObjectMetadata struct {
	Name        string
	Bucket      string
	Size        int64
	HasSize     bool
	CRC32C      uint32
	HasCRC32C   bool
	Generation  string
	TimeCreated time.Time
	Updated     time.Time
}

type uploadConditionMode int

const (
	uploadModeMutableOverwrite uploadConditionMode = iota
	uploadModeExclusiveCreate
	uploadModeImmutable
)
