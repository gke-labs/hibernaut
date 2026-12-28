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
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"hash"
	"hash/crc32"
	"io"
	"net/http"
	"net/url"
	"os"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/gke-labs/hibernaut/pkg/metrics"
)

// verifyGCSUploadResponse enforces fail-closed integrity verification on GCS media upload
// responses requested with &fields=size,crc32c. Empty bodies, malformed JSON, missing fields,
// size mismatches, or CRC32C mismatches are rejected as errors.
func verifyGCSUploadResponse(respBody []byte, expectedLen int64, localCRC uint32) error {
	if len(bytes.TrimSpace(respBody)) == 0 {
		return fmt.Errorf("GCS upload verification failed: empty response body")
	}
	var meta gcsUploadResponse
	if err := json.Unmarshal(respBody, &meta); err != nil {
		return fmt.Errorf("GCS upload verification failed: invalid JSON metadata: %w", err)
	}
	sizeStr := strings.TrimSpace(meta.Size)
	if sizeStr == "" {
		return fmt.Errorf("GCS upload verification failed: missing size field in response")
	}
	sz, pErr := strconv.ParseInt(sizeStr, 10, 64)
	if pErr != nil {
		return fmt.Errorf("GCS upload verification failed: invalid size %q: %w", meta.Size, pErr)
	}
	if sz != expectedLen {
		return fmt.Errorf("GCS upload size mismatch: server recorded %d bytes, sent %d", sz, expectedLen)
	}
	crcStr := strings.TrimSpace(meta.CRC32C)
	if crcStr == "" {
		return fmt.Errorf("GCS upload verification failed: missing crc32c field in response")
	}
	remoteCRC, ok := decodeCRC32CBase64(crcStr)
	if !ok {
		return fmt.Errorf("invalid base64 CRC32C in GCS upload response: %q", meta.CRC32C)
	}
	if remoteCRC != localCRC {
		return fmt.Errorf("GCS upload CRC32C mismatch: server %#08x != local %#08x", remoteCRC, localCRC)
	}
	return nil
}

func isPageServerChunkObject(objectName string) bool {
	return strings.Contains(objectName, "/chunks/pages-") || strings.Contains(objectName, "/chunks/checkpoint/pages-")
}

func (c *Client) verifyExistingImmutableObjectOn412(ctx context.Context, objectName string, expectedLen int64, expectedCRC uint32, expectedSHA256 string) error {
	meta, err := c.GetObjectMetadata(ctx, objectName)
	if err != nil {
		return fmt.Errorf("verify HTTP 412 existing object %s metadata: %w", objectName, err)
	}
	genStr := strings.TrimSpace(meta.Generation)
	if c.IsS3() {
		if genStr == "" {
			return &immutableConflictError{
				ObjectName: objectName,
				Reason:     fmt.Sprintf("missing S3 object ETag %q", meta.Generation),
			}
		}
	} else if genNum, gErr := strconv.ParseInt(genStr, 10, 64); gErr != nil || genNum <= 0 {
		return &immutableConflictError{
			ObjectName: objectName,
			Reason:     fmt.Sprintf("missing or non-positive object generation %q", meta.Generation),
		}
	}
	if !meta.TimeCreated.IsZero() {
		age := time.Since(meta.TimeCreated)
		if age > 2*time.Hour || age < -10*time.Minute {
			return &immutableConflictError{
				ObjectName: objectName,
				Reason:     fmt.Sprintf("stale or invalid existing object creation timestamp %s", meta.TimeCreated.UTC().Format(time.RFC3339)),
			}
		}
	}
	if meta.HasSize && meta.Size != expectedLen {
		return &immutableConflictError{
			ObjectName:   objectName,
			ExpectedSize: expectedLen,
			ActualSize:   meta.Size,
			HasSize:      meta.HasSize,
			ExpectedCRC:  expectedCRC,
			ActualCRC:    meta.CRC32C,
			HasCRC:       meta.HasCRC32C,
		}
	}
	if meta.HasCRC32C && meta.CRC32C != expectedCRC {
		return &immutableConflictError{
			ObjectName:   objectName,
			ExpectedSize: expectedLen,
			ActualSize:   meta.Size,
			HasSize:      meta.HasSize,
			ExpectedCRC:  expectedCRC,
			ActualCRC:    meta.CRC32C,
			HasCRC:       meta.HasCRC32C,
		}
	}
	wantSHA := strings.TrimSpace(expectedSHA256)
	// Metadata fast-path: when GetObjectMetadata confirms exact Size and Castagnoli CRC32C
	// match (and no explicit SHA-256 body verification was requested), accept the existing
	// immutable object without re-downloading up to 64 MiB over ?alt=media.
	if meta.HasSize && meta.HasCRC32C && wantSHA == "" {
		return nil
	}

	// Fallback when CRC32C or Size metadata is absent (or when explicit SHA-256 body
	// verification was requested): stream and verify the remote object body at generation.
	actualSize, actualCRC, actualSHA, dlErr := c.computeRemoteObjectDigests(ctx, objectName, expectedLen, genStr, wantSHA != "")
	if dlErr != nil {
		var conflictErr *immutableConflictError
		if errors.As(dlErr, &conflictErr) {
			return conflictErr
		}
		return fmt.Errorf("verify HTTP 412 existing object %s body: %w", objectName, dlErr)
	}
	if actualSize != expectedLen || actualCRC != expectedCRC {
		return &immutableConflictError{
			ObjectName:   objectName,
			ExpectedSize: expectedLen,
			ActualSize:   actualSize,
			HasSize:      true,
			ExpectedCRC:  expectedCRC,
			ActualCRC:    actualCRC,
			HasCRC:       true,
		}
	}
	if wantSHA != "" && !strings.EqualFold(actualSHA, wantSHA) {
		return &immutableConflictError{
			ObjectName:     objectName,
			ExpectedSize:   expectedLen,
			ActualSize:     actualSize,
			HasSize:        true,
			ExpectedCRC:    expectedCRC,
			ActualCRC:      actualCRC,
			HasCRC:         true,
			ExpectedSHA256: wantSHA,
			ActualSHA256:   actualSHA,
		}
	}
	return nil
}

func (c *Client) computeRemoteObjectDigests(ctx context.Context, objectName string, expectedLen int64, generation string, wantSHA bool) (int64, uint32, string, error) {
	var outSize int64
	var outCRC uint32
	var outSHAHex string
	err := c.doWithGCSRetry(ctx, "download", objectName, func(_ int) error {
		if c.IsS3() {
			sz, crc, shaHex, err := c.computeRemoteObjectDigestsS3Once(ctx, objectName, expectedLen, generation, wantSHA)
			if err != nil {
				return err
			}
			outSize, outCRC, outSHAHex = sz, crc, shaHex
			return nil
		}
		if c.shouldUseGCSXML() {
			sz, crc, shaHex, err := c.computeRemoteObjectDigestsGCSXMLOnce(ctx, objectName, expectedLen, generation, wantSHA)
			if err != nil {
				return err
			}
			outSize, outCRC, outSHAHex = sz, crc, shaHex
			return nil
		}
		if err := c.ValidateEndpoint(); err != nil {
			return c.redactClientError(err)
		}
		watchdog := newStallWatchdog(ctx, c.effectiveDownloadStallTimeout())
		defer watchdog.Stop()
		attemptCtx := watchdog.Context()

		tok, err := c.getAccessToken(attemptCtx)
		if err != nil {
			return watchdog.NormalizeError(err)
		}
		u := fmt.Sprintf("%s/storage/v1/b/%s/o/%s?alt=media",
			c.baseURL(), url.PathEscape(c.Bucket), url.PathEscape(objectName))
		if gen := strings.TrimSpace(generation); gen != "" {
			u += "&generation=" + url.QueryEscape(gen)
		}
		req, err := http.NewRequestWithContext(attemptCtx, http.MethodGet, u, nil)
		if err != nil {
			return err
		}
		req.Header.Set("Authorization", "Bearer "+tok)
		resp, err := c.pickHTTPClient().Do(req)
		if err != nil {
			err = watchdog.NormalizeError(err)
			metrics.Default().RecordGCSRequest("download", metrics.StatusClassFromHTTP(0, err))
			return err
		}
		defer resp.Body.Close()
		watchdog.Touch()
		if resp.StatusCode != http.StatusOK {
			metrics.Default().RecordGCSRequest("download", metrics.StatusClassFromHTTP(resp.StatusCode, nil))
			body, _ := io.ReadAll(io.LimitReader(&progressReader{r: resp.Body, watchdog: watchdog}, 1024))
			if c.effectiveGCSProtocol() == GCSProtocolAuto && isZonalOrRapidStorageJSONRejection(resp.StatusCode, string(body)) {
				c.markBucketUsesGCSXML()
				sz, crc, shaHex, xErr := c.computeRemoteObjectDigestsGCSXMLOnce(ctx, objectName, expectedLen, generation, wantSHA)
				if xErr != nil {
					return xErr
				}
				outSize, outCRC, outSHAHex = sz, crc, shaHex
				return nil
			}
			ra, hasRA := parseRetryAfterHeader(resp.Header.Get("Retry-After"))
			return &gcsHTTPStatusError{
				Op:         "download",
				ObjectName: objectName,
				StatusCode: resp.StatusCode,
				Body:       string(body),
				RetryAfter: ra,
				HasRetry:   hasRA,
			}
		}
		sz, crc, shaHex, hErr := c.hashRemoteDigestBody(resp, watchdog, objectName, expectedLen, wantSHA)
		if hErr != nil {
			return hErr
		}
		outSize, outCRC, outSHAHex = sz, crc, shaHex
		return nil
	})
	if err != nil {
		return 0, 0, "", err
	}
	return outSize, outCRC, outSHAHex, nil
}

type hedgedAttemptResult struct {
	crc       uint32
	sha256Hex string
	err       error
	fromHedge bool
}

// runAttemptWithOptionalTailHedge runs a single upload attempt and, if the session enters
// post-dump tail drain with <= 8 remaining chunks while the primary attempt has been running
// longer than hedgeDelay = max(1500ms, 3*medianChunkDuration), launches at most 1 hedged
// concurrent upload attempt. It strictly waits for BOTH primary and hedged goroutines (and
// their cancelSafeProgressReader fences) to exit before returning, so callers never hole-punch
// sidecar files or recycle bufPool memory while a losing HTTP goroutine is still active.
func runAttemptWithOptionalTailHedge(
	ctx context.Context,
	s *PipelinedUploadSession,
	hedgedAlready *atomic.Bool,
	attemptFn func(attemptCtx context.Context) (uint32, string, error),
) (uint32, string, error) {
	if s == nil || hedgedAlready == nil || hedgedAlready.Load() {
		return attemptFn(ctx)
	}

	primaryCtx, cancelPrimary := context.WithCancel(ctx)
	defer cancelPrimary()
	hedgeCtx, cancelHedge := context.WithCancel(ctx)
	defer cancelHedge()

	var attemptWG sync.WaitGroup
	resCh := make(chan hedgedAttemptResult, 2)

	attemptWG.Add(1)
	go func() {
		defer attemptWG.Done()
		crc, shaHex, err := attemptFn(primaryCtx)
		resCh <- hedgedAttemptResult{crc: crc, sha256Hex: shaHex, err: err, fromHedge: false}
	}()

	cleanupAndWait := func() {
		cancelPrimary()
		cancelHedge()
		attemptWG.Wait()
	}

	hedgeDelay := s.computeTailHedgeDelay()
	timer := time.NewTimer(hedgeDelay)
	select {
	case res := <-resCh:
		timer.Stop()
		cleanupAndWait()
		return res.crc, res.sha256Hex, res.err
	case <-ctx.Done():
		timer.Stop()
		cleanupAndWait()
		return 0, "", ctx.Err()
	case <-s.abortCh:
		timer.Stop()
		cleanupAndWait()
		return 0, "", context.Canceled
	case <-timer.C:
	}

	// Primary has exceeded hedgeDelay; wait until the session is in post-dump tail drain.
	select {
	case res := <-resCh:
		cleanupAndWait()
		return res.crc, res.sha256Hex, res.err
	case <-ctx.Done():
		cleanupAndWait()
		return 0, "", ctx.Err()
	case <-s.abortCh:
		cleanupAndWait()
		return 0, "", context.Canceled
	case <-s.tailDrainCh:
	}

	// Wait until <= TailHedgeMaxRemaining (default 8) chunks remain in the session.
	for s.remainingUploadChunks() > s.maxTailHedgeRemaining() {
		pollTimer := time.NewTimer(20 * time.Millisecond)
		select {
		case res := <-resCh:
			pollTimer.Stop()
			cleanupAndWait()
			return res.crc, res.sha256Hex, res.err
		case <-ctx.Done():
			pollTimer.Stop()
			cleanupAndWait()
			return 0, "", ctx.Err()
		case <-s.abortCh:
			pollTimer.Stop()
			cleanupAndWait()
			return 0, "", context.Canceled
		case <-pollTimer.C:
		}
	}

	hedgeLaunched := false
	if hedgedAlready.CompareAndSwap(false, true) {
		if s.tryAcquireTailHedge() {
			hedgeLaunched = true
			s.hedgedChunks.Add(1)
			metrics.RecordGCSRetry("upload", "tail_hedge")
			attemptWG.Add(1)
			go func() {
				defer attemptWG.Done()
				defer s.releaseTailHedge()
				crc, shaHex, err := attemptFn(hedgeCtx)
				resCh <- hedgedAttemptResult{crc: crc, sha256Hex: shaHex, err: err, fromHedge: true}
			}()
		} else {
			hedgedAlready.Store(false)
		}
	}

	if !hedgeLaunched {
		res := <-resCh
		cleanupAndWait()
		return res.crc, res.sha256Hex, res.err
	}

	first := <-resCh
	if first.err == nil {
		cleanupAndWait()
		return first.crc, first.sha256Hex, nil
	}
	var conflictErr *immutableConflictError
	if errors.As(first.err, &conflictErr) {
		cleanupAndWait()
		return 0, "", first.err
	}

	second := <-resCh
	cleanupAndWait()
	if second.err == nil {
		return second.crc, second.sha256Hex, nil
	}
	if errors.As(second.err, &conflictErr) {
		return 0, "", second.err
	}
	if !errors.Is(first.err, context.Canceled) {
		return 0, "", first.err
	}
	return 0, "", second.err
}

func (c *Client) uploadSliceWithSession(ctx context.Context, s *PipelinedUploadSession, t uploadTask, wantSHA bool) (uint32, string, error) {
	if t.memBuf != nil {
		rawSlice := t.memBuf[:t.length]
		defer func() {
			if t.releaseMemBuf != nil {
				t.releaseMemBuf()
			}
		}()
		return c.uploadMemSliceWithSession(ctx, s, t.objectName, rawSlice, wantSHA, t.chunked)
	}
	varhedged := &atomic.Bool{}
	var outCRC uint32
	var outSHA string
	err := c.doWithGCSRetry(ctx, "upload", t.objectName, func(attempt int) error {
		var crc uint32
		var shaHex string
		var aErr error
		allow412Fn := func() bool {
			return attempt > 0 || varhedged.Load() || s == nil || !isPageServerChunkObject(t.objectName)
		}
		if s != nil {
			crc, shaHex, aErr = runAttemptWithOptionalTailHedge(ctx, s, varhedged, func(attemptCtx context.Context) (uint32, string, error) {
				return c.uploadSliceOnce(attemptCtx, ctx, t, uploadModeImmutable, wantSHA, allow412Fn)
			})
		} else {
			crc, shaHex, aErr = c.uploadSliceOnce(ctx, ctx, t, uploadModeImmutable, wantSHA, allow412Fn)
		}
		if aErr == nil {
			outCRC = crc
			outSHA = shaHex
		}
		return aErr
	})
	if err != nil {
		return 0, "", err
	}
	return outCRC, outSHA, nil
}

// uploadMemSliceWithSession streams an in-memory chunk slice directly to GCS while computing
// CRC32C and optional SHA-256 on the wire via io.TeeReader so workers never pause ~50ms per
// 64 MiB chunk pre-hashing in CPU before initiating socket transmission.
func (c *Client) uploadMemSliceWithSession(
	ctx context.Context,
	s *PipelinedUploadSession,
	objectName string,
	rawSlice []byte,
	wantSHA bool,
	allowTailHedge bool,
) (uint32, string, error) {
	hedgedAlready := &atomic.Bool{}
	var outCRC uint32
	var outSHA string
	err := c.doWithGCSRetry(ctx, "upload", objectName, func(attempt int) error {
		var crc uint32
		var shaHex string
		var aErr error
		allow412Fn := func() bool {
			return attempt > 0 || hedgedAlready.Load() || s == nil || !isPageServerChunkObject(objectName)
		}
		if s != nil && allowTailHedge {
			crc, shaHex, aErr = runAttemptWithOptionalTailHedge(ctx, s, hedgedAlready, func(attemptCtx context.Context) (uint32, string, error) {
				return c.uploadMemSliceOnce(attemptCtx, ctx, objectName, rawSlice, uploadModeImmutable, wantSHA, allow412Fn)
			})
		} else {
			crc, shaHex, aErr = c.uploadMemSliceOnce(ctx, ctx, objectName, rawSlice, uploadModeImmutable, wantSHA, allow412Fn)
		}
		if aErr == nil {
			outCRC = crc
			outSHA = shaHex
		}
		return aErr
	})
	if err != nil {
		return 0, "", err
	}
	return outCRC, outSHA, nil
}

func (c *Client) uploadMemSliceOnce(
	attemptCtx context.Context,
	verifyCtx context.Context,
	objectName string,
	rawSlice []byte,
	mode uploadConditionMode,
	wantSHA bool,
	allow412Fn func() bool,
) (uint32, string, error) {
	if c.IsS3() {
		return c.uploadMemSliceS3Once(attemptCtx, verifyCtx, objectName, rawSlice, mode, wantSHA, allow412Fn)
	}
	if c.shouldUseGCSXML() {
		return c.uploadMemSliceGCSXMLOnce(attemptCtx, verifyCtx, objectName, rawSlice, mode, wantSHA, allow412Fn)
	}
	if err := c.ValidateEndpoint(); err != nil {
		return 0, "", c.redactClientError(err)
	}
	tok, err := c.getAccessToken(attemptCtx)
	if err != nil {
		return 0, "", err
	}
	watchdog := newStallWatchdog(attemptCtx, c.effectiveUploadStallTimeout())
	defer watchdog.Stop()

	crcHasher := crc32.New(castagnoliTable)
	var hashWriter io.Writer = crcHasher
	var shaHasher hash.Hash
	if wantSHA {
		shaHasher = sha256.New()
		hashWriter = io.MultiWriter(crcHasher, shaHasher)
	}

	safeBody := &cancelSafeProgressReader{
		r:        io.TeeReader(bytes.NewReader(rawSlice), hashWriter),
		watchdog: watchdog,
	}
	defer safeBody.CloseAndFence()

	u := fmt.Sprintf("%s/upload/storage/v1/b/%s/o?uploadType=media&name=%s&fields=size,crc32c",
		c.baseURL(), url.PathEscape(c.Bucket), url.QueryEscape(objectName))
	if mode == uploadModeExclusiveCreate || mode == uploadModeImmutable {
		u += "&ifGenerationMatch=0"
	}
	var bodyReader io.Reader = safeBody
	if len(rawSlice) == 0 {
		bodyReader = http.NoBody
	}
	req, err := http.NewRequestWithContext(watchdog.Context(), http.MethodPost, u, bodyReader)
	if err != nil {
		return 0, "", err
	}
	req.ContentLength = int64(len(rawSlice))
	req.Header.Set("Authorization", "Bearer "+tok)
	req.Header.Set("Content-Type", "application/octet-stream")

	resp, err := c.pickHTTPClient().Do(req)
	if err != nil {
		err = watchdog.NormalizeError(err)
		metrics.Default().RecordGCSRequest("upload", metrics.StatusClassFromHTTP(0, err))
		return 0, "", err
	}
	watchdog.Touch()
	defer resp.Body.Close()

	respReader := &progressReader{r: resp.Body, watchdog: watchdog}
	respBody, readErr := io.ReadAll(io.LimitReader(respReader, maxGCSMetadataResponseBytes))
	_, _ = io.Copy(io.Discard, respReader)
	safeBody.CloseAndFence()
	if readErr != nil {
		readErr = watchdog.NormalizeError(readErr)
		metrics.Default().RecordGCSRequest("upload", metrics.StatusClassFromHTTP(0, readErr))
		return 0, "", readErr
	}
	metrics.Default().RecordGCSRequest("upload", metrics.StatusClassFromHTTP(resp.StatusCode, nil))

	if resp.StatusCode == http.StatusPreconditionFailed && mode == uploadModeImmutable {
		if allow412Fn != nil && !allow412Fn() {
			return 0, "", &immutableConflictError{
				ObjectName: objectName,
				Reason:     "unexpected pre-existing page-server chunk on unhedged initial upload attempt",
			}
		}
		readSoFar := safeBody.BytesRead()
		if readSoFar < int64(len(rawSlice)) {
			_, _ = hashWriter.Write(rawSlice[readSoFar:])
		}
		fullCRC := crcHasher.Sum32()
		if vErr := c.verifyExistingImmutableObjectOn412(verifyCtx, objectName, int64(len(rawSlice)), fullCRC, ""); vErr != nil {
			return 0, "", vErr
		}
		var shaHex string
		if shaHasher != nil {
			shaHex = hex.EncodeToString(shaHasher.Sum(nil))
		}
		return fullCRC, shaHex, nil
	}

	if resp.StatusCode < 200 || resp.StatusCode >= 300 {
		if c.effectiveGCSProtocol() == GCSProtocolAuto && isZonalOrRapidStorageJSONRejection(resp.StatusCode, string(respBody)) {
			c.markBucketUsesGCSXML()
			return c.uploadMemSliceGCSXMLOnce(attemptCtx, verifyCtx, objectName, rawSlice, mode, wantSHA, allow412Fn)
		}
		ra, hasRA := parseRetryAfterHeader(resp.Header.Get("Retry-After"))
		return 0, "", &gcsHTTPStatusError{
			Op:         "upload",
			ObjectName: objectName,
			StatusCode: resp.StatusCode,
			Body:       string(respBody),
			RetryAfter: ra,
			HasRetry:   hasRA,
		}
	}
	if safeBody.BytesRead() != int64(len(rawSlice)) {
		return 0, "", fmt.Errorf("GCS upload verification failed: short request body read (%d/%d bytes) on %s", safeBody.BytesRead(), len(rawSlice), objectName)
	}
	sum := crcHasher.Sum32()
	if err := verifyGCSUploadResponse(respBody, int64(len(rawSlice)), sum); err != nil {
		return 0, "", fmt.Errorf("verify upload %s: %w", objectName, err)
	}
	var shaHex string
	if shaHasher != nil {
		shaHex = hex.EncodeToString(shaHasher.Sum(nil))
	}
	return sum, shaHex, nil
}

var uploadFileReadBufPool = sync.Pool{
	New: func() any {
		b := make([]byte, uploadFileReadBufSize)
		return &b
	},
}

type pooledSectionReader struct {
	sr  *io.SectionReader
	buf []byte
	pos int
	end int
	err error
}

func (r *pooledSectionReader) Read(p []byte) (int, error) {
	if len(p) == 0 {
		return 0, nil
	}
	if r.pos < r.end {
		n := copy(p, r.buf[r.pos:r.end])
		r.pos += n
		return n, nil
	}
	if r.err != nil {
		return 0, r.err
	}
	if len(p) >= len(r.buf) {
		return r.sr.Read(p)
	}
	n, err := r.sr.Read(r.buf)
	r.pos = 0
	r.end = n
	r.err = err
	if n > 0 {
		copied := copy(p, r.buf[:n])
		r.pos = copied
		return copied, nil
	}
	if err != nil {
		return 0, err
	}
	return 0, io.EOF
}

func (c *Client) uploadSliceOnce(attemptCtx, verifyCtx context.Context, t uploadTask, mode uploadConditionMode, wantSHA bool, allow412Fn func() bool) (uint32, string, error) {
	if c.IsS3() {
		return c.uploadSliceS3Once(attemptCtx, verifyCtx, t, mode, wantSHA, allow412Fn)
	}
	if c.shouldUseGCSXML() {
		return c.uploadSliceGCSXMLOnce(attemptCtx, verifyCtx, t, mode, wantSHA, allow412Fn)
	}
	if err := c.ValidateEndpoint(); err != nil {
		return 0, "", c.redactClientError(err)
	}
	tok, err := c.getAccessToken(attemptCtx)
	if err != nil {
		return 0, "", err
	}
	f, err := os.Open(t.localPath)
	if err != nil && os.IsNotExist(err) && t.fallbackPath != "" {
		f, err = os.Open(t.fallbackPath)
	}
	if err != nil {
		return 0, "", err
	}
	defer f.Close()

	watchdog := newStallWatchdog(attemptCtx, c.effectiveUploadStallTimeout())
	defer watchdog.Stop()

	crcHasher := crc32.New(castagnoliTable)
	var hashWriter io.Writer = crcHasher
	var shaHasher hash.Hash
	if wantSHA {
		shaHasher = sha256.New()
		hashWriter = io.MultiWriter(crcHasher, shaHasher)
	}
	var srcReader io.Reader = io.NewSectionReader(f, t.offset, t.length)
	if t.length > 64*1024 {
		readBufPtr := uploadFileReadBufPool.Get().(*[]byte)
		bufLen := uploadFileReadBufSize
		if t.length < int64(bufLen) {
			bufLen = int(t.length)
		}
		secReader := &pooledSectionReader{
			sr:  io.NewSectionReader(f, t.offset, t.length),
			buf: (*readBufPtr)[:bufLen],
		}
		srcReader = secReader
		defer uploadFileReadBufPool.Put(readBufPtr)
	}
	safeBody := &cancelSafeProgressReader{
		r:        io.TeeReader(srcReader, hashWriter),
		watchdog: watchdog,
	}
	defer safeBody.CloseAndFence()

	u := fmt.Sprintf("%s/upload/storage/v1/b/%s/o?uploadType=media&name=%s&fields=size,crc32c",
		c.baseURL(), url.PathEscape(c.Bucket), url.QueryEscape(t.objectName))
	if mode == uploadModeExclusiveCreate || mode == uploadModeImmutable {
		u += "&ifGenerationMatch=0"
	}
	req, err := http.NewRequestWithContext(watchdog.Context(), http.MethodPost, u, safeBody)
	if err != nil {
		return 0, "", err
	}
	req.ContentLength = t.length
	req.Header.Set("Authorization", "Bearer "+tok)
	req.Header.Set("Content-Type", "application/octet-stream")

	resp, err := c.pickHTTPClient().Do(req)
	if err != nil {
		err = watchdog.NormalizeError(err)
		metrics.Default().RecordGCSRequest("upload", metrics.StatusClassFromHTTP(0, err))
		return 0, "", err
	}
	watchdog.Touch()
	defer resp.Body.Close()

	respReader := &progressReader{r: resp.Body, watchdog: watchdog}
	respBody, readErr := io.ReadAll(io.LimitReader(respReader, maxGCSMetadataResponseBytes))
	_, _ = io.Copy(io.Discard, respReader)
	safeBody.CloseAndFence()
	if readErr != nil {
		readErr = watchdog.NormalizeError(readErr)
		metrics.Default().RecordGCSRequest("upload", metrics.StatusClassFromHTTP(0, readErr))
		return 0, "", readErr
	}
	metrics.Default().RecordGCSRequest("upload", metrics.StatusClassFromHTTP(resp.StatusCode, nil))

	if resp.StatusCode == http.StatusPreconditionFailed && mode == uploadModeImmutable {
		if allow412Fn != nil && !allow412Fn() {
			return 0, "", &immutableConflictError{
				ObjectName: t.objectName,
				Reason:     "unexpected pre-existing page-server chunk on unhedged initial upload attempt",
			}
		}
		readSoFar := safeBody.BytesRead()
		if readSoFar < t.length {
			if _, cErr := io.Copy(hashWriter, io.NewSectionReader(f, t.offset+readSoFar, t.length-readSoFar)); cErr != nil {
				return 0, "", fmt.Errorf("compute local CRC32C for 412 verification on %s: %w", t.objectName, cErr)
			}
		}
		fullCRC := crcHasher.Sum32()
		if vErr := c.verifyExistingImmutableObjectOn412(verifyCtx, t.objectName, t.length, fullCRC, ""); vErr != nil {
			return 0, "", vErr
		}
		var shaHex string
		if shaHasher != nil {
			shaHex = hex.EncodeToString(shaHasher.Sum(nil))
		}
		return fullCRC, shaHex, nil
	}

	if resp.StatusCode < 200 || resp.StatusCode >= 300 {
		if c.effectiveGCSProtocol() == GCSProtocolAuto && isZonalOrRapidStorageJSONRejection(resp.StatusCode, string(respBody)) {
			c.markBucketUsesGCSXML()
			return c.uploadSliceGCSXMLOnce(attemptCtx, verifyCtx, t, mode, wantSHA, allow412Fn)
		}
		ra, hasRA := parseRetryAfterHeader(resp.Header.Get("Retry-After"))
		return 0, "", &gcsHTTPStatusError{
			Op:         "upload",
			ObjectName: t.objectName,
			StatusCode: resp.StatusCode,
			Body:       string(respBody),
			RetryAfter: ra,
			HasRetry:   hasRA,
		}
	}
	if safeBody.BytesRead() != t.length {
		return 0, "", fmt.Errorf("GCS upload verification failed: short request body read (%d/%d bytes) on %s", safeBody.BytesRead(), t.length, t.objectName)
	}
	sum := crcHasher.Sum32()
	if err := verifyGCSUploadResponse(respBody, t.length, sum); err != nil {
		return 0, "", fmt.Errorf("verify upload %s: %w", t.objectName, err)
	}
	var shaHex string
	if shaHasher != nil {
		shaHex = hex.EncodeToString(shaHasher.Sum(nil))
	}
	return sum, shaHex, nil
}

func (c *Client) uploadBytesWithRetry(ctx context.Context, objectName string, data []byte, contentType string) error {
	_, err := c.uploadBytesWithCRC(ctx, objectName, data, contentType)
	return err
}

// UploadBytesIfNotExists uploads data only if objectName does not yet exist in GCS
// (ifGenerationMatch=0). If the object already exists, GCS returns HTTP 412 and
// UploadBytesIfNotExists returns an error wrapping ErrPreconditionFailed without retrying.
func (c *Client) UploadBytesIfNotExists(ctx context.Context, objectName string, data []byte, contentType string) (uint32, error) {
	return c.uploadBytesWithMode(ctx, nil, objectName, data, contentType, uploadModeExclusiveCreate, false)
}

func (c *Client) uploadBytesWithCRC(ctx context.Context, objectName string, data []byte, contentType string) (uint32, error) {
	return c.uploadBytesWithMode(ctx, nil, objectName, data, contentType, uploadModeMutableOverwrite, false)
}

func (c *Client) uploadBytesWithGenerationMatch(ctx context.Context, objectName string, data []byte, contentType, ifGenerationMatch string) (uint32, error) {
	localCRC := crc32.Checksum(data, castagnoliTable)
	var outCRC uint32
	err := c.doWithGCSRetry(ctx, "upload", objectName, func(_ int) error {
		crc, aErr := c.uploadBytesOnceWithGeneration(ctx, ctx, objectName, data, contentType, localCRC, uploadModeMutableOverwrite, ifGenerationMatch, nil)
		if aErr != nil {
			var statusErr *gcsHTTPStatusError
			if errors.As(aErr, &statusErr) && statusErr.StatusCode == http.StatusPreconditionFailed {
				return fmt.Errorf("%w: %v", ErrPreconditionFailed, aErr)
			}
			return aErr
		}
		outCRC = crc
		return nil
	})
	if err != nil {
		return 0, err
	}
	return outCRC, nil
}

func (c *Client) uploadBytesWithMode(
	ctx context.Context,
	s *PipelinedUploadSession,
	objectName string,
	data []byte,
	contentType string,
	mode uploadConditionMode,
	allowTailHedge bool,
) (uint32, error) {
	localCRC := crc32.Checksum(data, castagnoliTable)
	hedgedAlready := &atomic.Bool{}
	var outCRC uint32
	err := c.doWithGCSRetry(ctx, "upload", objectName, func(attempt int) error {
		var crc uint32
		var aErr error
		allow412Fn := func() bool {
			return attempt > 0 || hedgedAlready.Load() || s == nil || !isPageServerChunkObject(objectName)
		}
		if s != nil && allowTailHedge && mode == uploadModeImmutable {
			crc, _, aErr = runAttemptWithOptionalTailHedge(ctx, s, hedgedAlready, func(attemptCtx context.Context) (uint32, string, error) {
				resCRC, uErr := c.uploadBytesOnce(attemptCtx, ctx, objectName, data, contentType, localCRC, mode, allow412Fn)
				return resCRC, "", uErr
			})
		} else {
			crc, aErr = c.uploadBytesOnce(ctx, ctx, objectName, data, contentType, localCRC, mode, allow412Fn)
		}
		if aErr == nil {
			outCRC = crc
		}
		return aErr
	})
	if err != nil {
		return 0, err
	}
	return outCRC, nil
}

func (c *Client) uploadBytesOnce(
	attemptCtx context.Context,
	verifyCtx context.Context,
	objectName string,
	data []byte,
	contentType string,
	localCRC uint32,
	mode uploadConditionMode,
	allow412Fn func() bool,
) (uint32, error) {
	ifGen := ""
	if mode == uploadModeExclusiveCreate || mode == uploadModeImmutable {
		ifGen = "0"
	}
	return c.uploadBytesOnceWithGeneration(attemptCtx, verifyCtx, objectName, data, contentType, localCRC, mode, ifGen, allow412Fn)
}

func (c *Client) uploadBytesOnceWithGeneration(
	attemptCtx context.Context,
	verifyCtx context.Context,
	objectName string,
	data []byte,
	contentType string,
	localCRC uint32,
	mode uploadConditionMode,
	ifGenerationMatch string,
	allow412Fn func() bool,
) (uint32, error) {
	if c.IsS3() {
		return c.uploadBytesS3Once(attemptCtx, verifyCtx, objectName, data, contentType, localCRC, mode, ifGenerationMatch, allow412Fn)
	}
	if c.shouldUseGCSXML() {
		return c.uploadBytesGCSXMLOnce(attemptCtx, verifyCtx, objectName, data, contentType, localCRC, mode, ifGenerationMatch, allow412Fn)
	}
	if err := c.ValidateEndpoint(); err != nil {
		return 0, c.redactClientError(err)
	}
	tok, err := c.getAccessToken(attemptCtx)
	if err != nil {
		return 0, err
	}
	watchdog := newStallWatchdog(attemptCtx, c.effectiveUploadStallTimeout())
	defer watchdog.Stop()

	safeBody := &cancelSafeProgressReader{
		r:        bytes.NewReader(data),
		watchdog: watchdog,
	}
	defer safeBody.CloseAndFence()

	u := fmt.Sprintf("%s/upload/storage/v1/b/%s/o?uploadType=media&name=%s&fields=size,crc32c",
		c.baseURL(), url.PathEscape(c.Bucket), url.QueryEscape(objectName))
	if ifGen := strings.TrimSpace(ifGenerationMatch); ifGen != "" {
		u += "&ifGenerationMatch=" + url.QueryEscape(ifGen)
	}
	var bodyReader io.Reader = safeBody
	if len(data) == 0 {
		bodyReader = http.NoBody
	}
	req, err := http.NewRequestWithContext(watchdog.Context(), http.MethodPost, u, bodyReader)
	if err != nil {
		return 0, err
	}
	req.ContentLength = int64(len(data))
	req.Header.Set("Authorization", "Bearer "+tok)
	req.Header.Set("Content-Type", contentType)

	resp, err := c.pickHTTPClient().Do(req)
	if err != nil {
		err = watchdog.NormalizeError(err)
		metrics.Default().RecordGCSRequest("upload", metrics.StatusClassFromHTTP(0, err))
		return 0, err
	}
	watchdog.Touch()
	defer resp.Body.Close()

	respReader := &progressReader{r: resp.Body, watchdog: watchdog}
	body, readErr := io.ReadAll(io.LimitReader(respReader, maxGCSMetadataResponseBytes))
	_, _ = io.Copy(io.Discard, respReader)
	safeBody.CloseAndFence()
	if readErr != nil {
		readErr = watchdog.NormalizeError(readErr)
		metrics.Default().RecordGCSRequest("upload", metrics.StatusClassFromHTTP(0, readErr))
		return 0, readErr
	}
	metrics.Default().RecordGCSRequest("upload", metrics.StatusClassFromHTTP(resp.StatusCode, nil))

	if resp.StatusCode == http.StatusPreconditionFailed && mode == uploadModeImmutable {
		if allow412Fn != nil && !allow412Fn() {
			return 0, &immutableConflictError{
				ObjectName: objectName,
				Reason:     "unexpected pre-existing page-server chunk on unhedged initial upload attempt",
			}
		}
		if vErr := c.verifyExistingImmutableObjectOn412(verifyCtx, objectName, int64(len(data)), localCRC, ""); vErr != nil {
			return 0, vErr
		}
		return localCRC, nil
	}

	if resp.StatusCode >= 200 && resp.StatusCode < 300 {
		if err := verifyGCSUploadResponse(body, int64(len(data)), localCRC); err != nil {
			return 0, fmt.Errorf("verify upload %s: %w", objectName, err)
		}
		return localCRC, nil
	}
	if c.effectiveGCSProtocol() == GCSProtocolAuto && isZonalOrRapidStorageJSONRejection(resp.StatusCode, string(body)) {
		c.markBucketUsesGCSXML()
		return c.uploadBytesGCSXMLOnce(attemptCtx, verifyCtx, objectName, data, contentType, localCRC, mode, ifGenerationMatch, allow412Fn)
	}
	ra, hasRA := parseRetryAfterHeader(resp.Header.Get("Retry-After"))
	return 0, &gcsHTTPStatusError{
		Op:         "upload",
		ObjectName: objectName,
		StatusCode: resp.StatusCode,
		Body:       string(body),
		RetryAfter: ra,
		HasRetry:   hasRA,
	}
}

// GetObjectMetadata fetches and parses object metadata without downloading object media.
func (c *Client) GetObjectMetadata(ctx context.Context, objectName string) (*ObjectMetadata, error) {
	var outMeta *ObjectMetadata
	err := c.doWithGCSRetry(ctx, "metadata", objectName, func(_ int) error {
		if c.IsS3() {
			meta, mErr := c.getObjectMetadataS3Once(ctx, objectName)
			if mErr != nil {
				return mErr
			}
			outMeta = meta
			return nil
		}
		if c.shouldUseGCSXML() {
			meta, mErr := c.getObjectMetadataGCSXMLOnce(ctx, objectName)
			if mErr != nil {
				return mErr
			}
			outMeta = meta
			return nil
		}
		if err := c.ValidateEndpoint(); err != nil {
			return c.redactClientError(err)
		}
		tok, err := c.getAccessToken(ctx)
		if err != nil {
			return err
		}
		watchdog := newStallWatchdog(ctx, c.effectiveDownloadStallTimeout())
		defer watchdog.Stop()

		u := fmt.Sprintf("%s/storage/v1/b/%s/o/%s?fields=size,crc32c,name,bucket,generation,timeCreated,updated",
			c.baseURL(), url.PathEscape(c.Bucket), url.PathEscape(objectName))
		req, err := http.NewRequestWithContext(watchdog.Context(), http.MethodGet, u, nil)
		if err != nil {
			return err
		}
		req.Header.Set("Authorization", "Bearer "+tok)
		resp, err := c.pickHTTPClient().Do(req)
		if err != nil {
			err = watchdog.NormalizeError(err)
			metrics.Default().RecordGCSRequest("metadata", metrics.StatusClassFromHTTP(0, err))
			return err
		}
		watchdog.Touch()
		respReader := &progressReader{r: resp.Body, watchdog: watchdog}
		body, readErr := io.ReadAll(io.LimitReader(respReader, maxGCSMetadataResponseBytes))
		_, _ = io.Copy(io.Discard, respReader)
		resp.Body.Close()
		if readErr != nil {
			readErr = watchdog.NormalizeError(readErr)
			metrics.Default().RecordGCSRequest("metadata", metrics.StatusClassFromHTTP(0, readErr))
			return readErr
		}
		metrics.Default().RecordGCSRequest("metadata", metrics.StatusClassFromHTTP(resp.StatusCode, nil))
		if resp.StatusCode == http.StatusOK {
			var raw gcsUploadResponse
			if err := json.Unmarshal(body, &raw); err != nil {
				return fmt.Errorf("parse GCS object metadata %s: %w", objectName, err)
			}
			meta := &ObjectMetadata{
				Name:       raw.Name,
				Bucket:     raw.Bucket,
				Generation: raw.Generation,
			}
			if meta.Name == "" {
				meta.Name = objectName
			}
			if meta.Bucket == "" {
				meta.Bucket = c.Bucket
			}
			if strings.TrimSpace(raw.Size) != "" {
				sz, pErr := strconv.ParseInt(strings.TrimSpace(raw.Size), 10, 64)
				if pErr != nil {
					return fmt.Errorf("invalid size %q in GCS metadata for %s: %w", raw.Size, objectName, pErr)
				}
				meta.Size = sz
				meta.HasSize = true
			}
			if strings.TrimSpace(raw.CRC32C) != "" {
				crc, ok := decodeCRC32CBase64(raw.CRC32C)
				if !ok {
					return fmt.Errorf("invalid base64 CRC32C in GCS metadata for %s: %q", objectName, raw.CRC32C)
				}
				meta.CRC32C = crc
				meta.HasCRC32C = true
			}
			if raw.TimeCreated != "" {
				if ts, tErr := time.Parse(time.RFC3339Nano, raw.TimeCreated); tErr == nil {
					meta.TimeCreated = ts
				}
			}
			if raw.Updated != "" {
				if ts, tErr := time.Parse(time.RFC3339Nano, raw.Updated); tErr == nil {
					meta.Updated = ts
				}
			}
			outMeta = meta
			return nil
		}
		if c.effectiveGCSProtocol() == GCSProtocolAuto && isZonalOrRapidStorageJSONRejection(resp.StatusCode, string(body)) {
			c.markBucketUsesGCSXML()
			meta, mErr := c.getObjectMetadataGCSXMLOnce(ctx, objectName)
			if mErr != nil {
				return mErr
			}
			outMeta = meta
			return nil
		}
		ra, hasRA := parseRetryAfterHeader(resp.Header.Get("Retry-After"))
		return &gcsHTTPStatusError{
			Op:         "metadata",
			ObjectName: objectName,
			StatusCode: resp.StatusCode,
			Body:       string(body),
			RetryAfter: ra,
			HasRetry:   hasRA,
		}
	})
	if err != nil {
		return nil, err
	}
	return outMeta, nil
}

type downloadTask struct {
	localPath           string
	file                *os.File
	objectName          string
	offset              int64
	expectedLen         int64
	hasExpectedLen      bool
	expectedWireLen     int64
	encoding            string
	expectedCRC         uint32
	hasExpectedCRC      bool
	expectedSHA256      string
	verifyExistingFirst bool
	isChunkedPart       bool
}
