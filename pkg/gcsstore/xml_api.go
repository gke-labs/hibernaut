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
	"fmt"
	"hash/crc32"
	"io"
	"net/http"
	"net/url"
	"os"
	"strconv"
	"strings"
	"sync"

	"github.com/gke-labs/hibernaut/pkg/metrics"
)

const (
	GCSProtocolAuto = "auto"
	GCSProtocolJSON = "json"
	GCSProtocolXML  = "xml"
)

var globalXMLBucketCache sync.Map // key: "<baseURL>|<bucket>" -> true

// ResetXMLBucketCacheForTest clears the process-wide GCS XML auto-detection cache in unit tests.
func ResetXMLBucketCacheForTest() {
	globalXMLBucketCache.Range(func(k, _ any) bool {
		globalXMLBucketCache.Delete(k)
		return true
	})
}

func normalizeGCSProtocol(raw string) string {
	switch strings.ToLower(strings.TrimSpace(raw)) {
	case GCSProtocolJSON:
		return GCSProtocolJSON
	case GCSProtocolXML:
		return GCSProtocolXML
	default:
		return GCSProtocolAuto
	}
}

func (c *Client) effectiveGCSProtocol() string {
	if c == nil {
		return GCSProtocolAuto
	}
	return normalizeGCSProtocol(c.Protocol)
}

func (c *Client) xmlBucketCacheKey(bucket string) string {
	return c.baseURL() + "|" + strings.TrimSpace(bucket)
}

func (c *Client) shouldUseGCSXML() bool {
	if c == nil || c.IsS3() {
		return false
	}
	switch c.effectiveGCSProtocol() {
	case GCSProtocolXML:
		return true
	case GCSProtocolJSON:
		return false
	default:
		key := c.xmlBucketCacheKey(c.Bucket)
		if c.xmlBuckets != nil {
			if _, ok := c.xmlBuckets.Load(key); ok {
				return true
			}
		}
		_, ok := globalXMLBucketCache.Load(key)
		return ok
	}
}

func defaultXMLModeTransitionLog(bucket, endpoint string) {
	_, _ = fmt.Fprintf(os.Stdout,
		"INFO gcsstore: bucket transitioned to GCS XML API mode bucket=%s endpoint=%s\n",
		bucket, endpoint)
}

var (
	xmlModeTransitionLogMu sync.RWMutex
	xmlModeTransitionLogFn = defaultXMLModeTransitionLog
)

// SetXMLTransitionLogger registers a logger callback invoked once per process
// and bucket/endpoint when a bucket transitions to GCS XML API mode. Passing
// nil restores the default stdout logger.
func SetXMLTransitionLogger(fn func(bucket, endpoint string)) {
	xmlModeTransitionLogMu.Lock()
	if fn == nil {
		xmlModeTransitionLogFn = defaultXMLModeTransitionLog
	} else {
		xmlModeTransitionLogFn = fn
	}
	xmlModeTransitionLogMu.Unlock()
}

func (c *Client) markBucketUsesGCSXML() {
	if c == nil || c.IsS3() || strings.TrimSpace(c.Bucket) == "" {
		return
	}
	key := c.xmlBucketCacheKey(c.Bucket)
	if c.xmlBuckets != nil {
		c.xmlBuckets.Store(key, true)
	}
	if _, already := globalXMLBucketCache.LoadOrStore(key, true); !already {
		xmlModeTransitionLogMu.RLock()
		logFn := xmlModeTransitionLogFn
		xmlModeTransitionLogMu.RUnlock()
		if logFn != nil {
			logFn(strings.TrimSpace(c.Bucket), c.baseURL())
		}
	}
}

// isZonalOrRapidStorageJSONRejection detects HTTP 400/501 responses from GCS JSON API
// indicating a Zonal Bucket / Rapid Storage / Hierarchical Namespace bucket that requires
// the GCS XML API instead of JSON media endpoints.
func isZonalOrRapidStorageJSONRejection(statusCode int, body string) bool {
	if statusCode == http.StatusNotImplemented {
		return true
	}
	if statusCode != http.StatusBadRequest {
		return false
	}
	lower := strings.ToLower(body)
	for _, needle := range []string{
		"appendable object",
		"requires appendable",
		"zonal bucket",
		"zonal_bucket",
		"rapid storage",
		"rapid_storage",
		"hierarchical namespace",
		"xml api",
		"not supported for zonal",
		"not supported on zonal",
		"not supported for this bucket",
		"unsupported for this bucket",
		"operation is not supported",
	} {
		if strings.Contains(lower, needle) {
			return true
		}
	}
	if strings.Contains(lower, "zonal") && (strings.Contains(lower, "not supported") || strings.Contains(lower, "unsupported") || strings.Contains(lower, "json")) {
		return true
	}
	if strings.Contains(lower, "json api") && (strings.Contains(lower, "not supported") || strings.Contains(lower, "unsupported")) {
		return true
	}
	return false
}

func (c *Client) gcsXMLObjectURL(bucket, objectName string, query url.Values) string {
	base := c.baseURL()
	escaped := fmt.Sprintf("%s/%s", base, awsURIEncode(strings.TrimSpace(bucket), true))
	if objSegs := encodeObjectPathSegments(objectName); objSegs != "" {
		escaped += "/" + objSegs
	}
	if len(query) > 0 {
		escaped += "?" + canonicalQueryString(query)
	}
	return escaped
}

func verifyGCSXMLUploadHeaders(hdr http.Header, objectName string, localCRC uint32) error {
	if genStr := strings.TrimSpace(hdr.Get("X-Goog-Generation")); genStr != "" {
		if genNum, err := strconv.ParseInt(genStr, 10, 64); err != nil || genNum <= 0 {
			return fmt.Errorf("GCS XML upload returned invalid x-goog-generation %q on %s", genStr, objectName)
		}
	}
	if hdrCRC, ok := extractGoogHashCRC32C(hdr.Values("X-Goog-Hash")); ok {
		if hdrCRC != localCRC {
			return fmt.Errorf("GCS XML upload CRC32C mismatch on %s: server %#08x != local %#08x", objectName, hdrCRC, localCRC)
		}
	}
	return nil
}

func (c *Client) uploadBytesGCSXMLOnce(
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

	u := c.gcsXMLObjectURL(c.Bucket, objectName, nil)
	var bodyReader io.Reader = safeBody
	if len(data) == 0 {
		bodyReader = http.NoBody
	}
	req, err := http.NewRequestWithContext(watchdog.Context(), http.MethodPut, u, bodyReader)
	if err != nil {
		return 0, err
	}
	req.ContentLength = int64(len(data))
	if contentType == "" {
		contentType = "application/octet-stream"
	}
	req.Header.Set("Authorization", "Bearer "+tok)
	req.Header.Set("Content-Type", contentType)
	req.Header.Set("x-goog-hash", "crc32c="+encodeCRC32CBase64(localCRC))
	if ifGen := strings.TrimSpace(ifGenerationMatch); ifGen != "" {
		req.Header.Set("x-goog-if-generation-match", ifGen)
	}

	resp, err := c.pickHTTPClient().Do(req)
	if err != nil {
		err = c.redactClientError(watchdog.NormalizeError(err))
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
		readErr = c.redactClientError(watchdog.NormalizeError(readErr))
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
		if safeBody.BytesRead() != int64(len(data)) {
			return 0, fmt.Errorf("GCS upload verification failed: short request body read (%d/%d bytes) on %s", safeBody.BytesRead(), len(data), objectName)
		}
		if err := verifyGCSXMLUploadHeaders(resp.Header, objectName, localCRC); err != nil {
			return 0, err
		}
		return localCRC, nil
	}
	ra, hasRA := parseRetryAfterHeader(resp.Header.Get("Retry-After"))
	return 0, &gcsHTTPStatusError{
		Op:         "upload",
		ObjectName: objectName,
		StatusCode: resp.StatusCode,
		Body:       redactCredentialsText(string(body)),
		RetryAfter: ra,
		HasRetry:   hasRA,
	}
}

func (c *Client) uploadMemSliceGCSXMLOnce(
	attemptCtx context.Context,
	verifyCtx context.Context,
	objectName string,
	rawSlice []byte,
	mode uploadConditionMode,
	wantSHA bool,
	allow412Fn func() bool,
) (uint32, string, error) {
	localCRC := crc32.Checksum(rawSlice, castagnoliTable)
	var shaHex string
	if wantSHA {
		sum256 := sha256.Sum256(rawSlice)
		shaHex = hex.EncodeToString(sum256[:])
	}
	ifGen := ""
	if mode == uploadModeExclusiveCreate || mode == uploadModeImmutable {
		ifGen = "0"
	}
	crc, err := c.uploadBytesGCSXMLOnce(attemptCtx, verifyCtx, objectName, rawSlice, "application/octet-stream", localCRC, mode, ifGen, allow412Fn)
	if err != nil {
		return 0, "", err
	}
	return crc, shaHex, nil
}

func (c *Client) uploadSliceGCSXMLOnce(
	attemptCtx, verifyCtx context.Context,
	t uploadTask,
	mode uploadConditionMode,
	wantSHA bool,
	allow412Fn func() bool,
) (uint32, string, error) {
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

	// Precompute local CRC32C (and optional SHA-256 only when requested) so XML PUT carries
	// x-goog-hash: crc32c=... for atomic server-side verification on GCS Zonal Buckets.
	localCRC, shaHex, err := hashFileSectionCRCAndOptionalSHA256(f, t.offset, t.length, wantSHA)
	if err != nil {
		return 0, "", err
	}

	watchdog := newStallWatchdog(attemptCtx, c.effectiveUploadStallTimeout())
	defer watchdog.Stop()

	var srcReader io.Reader = io.NewSectionReader(f, t.offset, t.length)
	if t.length > 64*1024 {
		readBufPtr := uploadFileReadBufPool.Get().(*[]byte)
		bufLen := uploadFileReadBufSize
		if t.length < int64(bufLen) {
			bufLen = int(t.length)
		}
		srcReader = &pooledSectionReader{
			sr:  io.NewSectionReader(f, t.offset, t.length),
			buf: (*readBufPtr)[:bufLen],
		}
		defer uploadFileReadBufPool.Put(readBufPtr)
	}
	safeBody := &cancelSafeProgressReader{
		r:        srcReader,
		watchdog: watchdog,
	}
	defer safeBody.CloseAndFence()

	u := c.gcsXMLObjectURL(c.Bucket, t.objectName, nil)
	var bodyReader io.Reader = safeBody
	if t.length == 0 {
		bodyReader = http.NoBody
	}
	req, err := http.NewRequestWithContext(watchdog.Context(), http.MethodPut, u, bodyReader)
	if err != nil {
		return 0, "", err
	}
	req.ContentLength = t.length
	req.Header.Set("Authorization", "Bearer "+tok)
	req.Header.Set("Content-Type", "application/octet-stream")
	req.Header.Set("x-goog-hash", "crc32c="+encodeCRC32CBase64(localCRC))
	if mode == uploadModeExclusiveCreate || mode == uploadModeImmutable {
		req.Header.Set("x-goog-if-generation-match", "0")
	}

	resp, err := c.pickHTTPClient().Do(req)
	if err != nil {
		err = c.redactClientError(watchdog.NormalizeError(err))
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
		readErr = c.redactClientError(watchdog.NormalizeError(readErr))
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
		if vErr := c.verifyExistingImmutableObjectOn412(verifyCtx, t.objectName, t.length, localCRC, ""); vErr != nil {
			return 0, "", vErr
		}
		if !wantSHA {
			return localCRC, "", nil
		}
		return localCRC, shaHex, nil
	}

	if resp.StatusCode < 200 || resp.StatusCode >= 300 {
		ra, hasRA := parseRetryAfterHeader(resp.Header.Get("Retry-After"))
		return 0, "", &gcsHTTPStatusError{
			Op:         "upload",
			ObjectName: t.objectName,
			StatusCode: resp.StatusCode,
			Body:       redactCredentialsText(string(respBody)),
			RetryAfter: ra,
			HasRetry:   hasRA,
		}
	}
	if safeBody.BytesRead() != t.length {
		return 0, "", fmt.Errorf("GCS upload verification failed: short request body read (%d/%d bytes) on %s", safeBody.BytesRead(), t.length, t.objectName)
	}
	if err := verifyGCSXMLUploadHeaders(resp.Header, t.objectName, localCRC); err != nil {
		return 0, "", err
	}
	if !wantSHA {
		return localCRC, "", nil
	}
	return localCRC, shaHex, nil
}

func (c *Client) getObjectMetadataGCSXMLOnce(ctx context.Context, objectName string) (*ObjectMetadata, error) {
	if err := c.ValidateEndpoint(); err != nil {
		return nil, c.redactClientError(err)
	}
	tok, err := c.getAccessToken(ctx)
	if err != nil {
		return nil, err
	}
	watchdog := newStallWatchdog(ctx, c.effectiveDownloadStallTimeout())
	defer watchdog.Stop()

	u := c.gcsXMLObjectURL(c.Bucket, objectName, nil)
	req, err := http.NewRequestWithContext(watchdog.Context(), http.MethodHead, u, nil)
	if err != nil {
		return nil, err
	}
	req.Header.Set("Authorization", "Bearer "+tok)
	resp, err := c.pickHTTPClient().Do(req)
	if err != nil {
		err = c.redactClientError(watchdog.NormalizeError(err))
		metrics.Default().RecordGCSRequest("metadata", metrics.StatusClassFromHTTP(0, err))
		return nil, err
	}
	watchdog.Touch()
	_, _ = io.Copy(io.Discard, io.LimitReader(resp.Body, 4096))
	resp.Body.Close()
	metrics.Default().RecordGCSRequest("metadata", metrics.StatusClassFromHTTP(resp.StatusCode, nil))

	if resp.StatusCode == http.StatusOK {
		meta := &ObjectMetadata{
			Name:       objectName,
			Bucket:     c.Bucket,
			Generation: strings.TrimSpace(resp.Header.Get("X-Goog-Generation")),
		}
		if cl := strings.TrimSpace(resp.Header.Get("Content-Length")); cl != "" {
			sz, pErr := strconv.ParseInt(cl, 10, 64)
			if pErr != nil {
				return nil, fmt.Errorf("invalid Content-Length %q in GCS XML HEAD metadata for %s: %w", cl, objectName, pErr)
			}
			meta.Size = sz
			meta.HasSize = true
		}
		if crc, ok := extractGoogHashCRC32C(resp.Header.Values("X-Goog-Hash")); ok {
			meta.CRC32C = crc
			meta.HasCRC32C = true
		}
		if lm := strings.TrimSpace(resp.Header.Get("Last-Modified")); lm != "" {
			if ts, tErr := http.ParseTime(lm); tErr == nil {
				meta.TimeCreated = ts.UTC()
			}
		}
		return meta, nil
	}
	ra, hasRA := parseRetryAfterHeader(resp.Header.Get("Retry-After"))
	return nil, &gcsHTTPStatusError{
		Op:         "metadata",
		ObjectName: objectName,
		StatusCode: resp.StatusCode,
		Body:       "",
		RetryAfter: ra,
		HasRetry:   hasRA,
	}
}

func (c *Client) downloadBytesGCSXMLOnceStatus(ctx context.Context, objectName, rangeHeader string) ([]byte, string, int, error) {
	if err := c.ValidateEndpoint(); err != nil {
		return nil, "", 0, c.redactClientError(err)
	}
	watchdog := newStallWatchdog(ctx, c.effectiveDownloadStallTimeout())
	defer watchdog.Stop()
	attemptCtx := watchdog.Context()

	tok, err := c.getAccessToken(attemptCtx)
	if err != nil {
		return nil, "", 0, watchdog.NormalizeError(err)
	}
	u := c.gcsXMLObjectURL(c.Bucket, objectName, nil)
	req, err := http.NewRequestWithContext(attemptCtx, http.MethodGet, u, nil)
	if err != nil {
		return nil, "", 0, err
	}
	req.Header.Set("Authorization", "Bearer "+tok)
	if rangeHeader != "" {
		req.Header.Set("Range", rangeHeader)
	}
	resp, err := c.pickHTTPClient().Do(req)
	if err != nil {
		err = c.redactClientError(watchdog.NormalizeError(err))
		metrics.Default().RecordGCSRequest("download", metrics.StatusClassFromHTTP(0, err))
		return nil, "", 0, err
	}
	defer resp.Body.Close()
	watchdog.Touch()

	if resp.StatusCode == http.StatusNotFound {
		_, _ = io.Copy(io.Discard, io.LimitReader(&progressReader{r: resp.Body, watchdog: watchdog}, 4096))
		metrics.Default().RecordGCSRequest("download", metrics.StatusClassFromHTTP(resp.StatusCode, nil))
		return nil, "", http.StatusNotFound, nil
	}
	okStatus := (rangeHeader == "" && resp.StatusCode == http.StatusOK) ||
		(rangeHeader != "" && resp.StatusCode == http.StatusPartialContent)
	if !okStatus {
		body, _ := io.ReadAll(io.LimitReader(&progressReader{r: resp.Body, watchdog: watchdog}, maxGCSMetadataResponseBytes))
		metrics.Default().RecordGCSRequest("download", metrics.StatusClassFromHTTP(resp.StatusCode, nil))
		ra, hasRA := parseRetryAfterHeader(resp.Header.Get("Retry-After"))
		return nil, "", resp.StatusCode, &gcsHTTPStatusError{
			Op:         "download",
			ObjectName: objectName,
			StatusCode: resp.StatusCode,
			Body:       redactCredentialsText(string(body)),
			RetryAfter: ra,
			HasRetry:   hasRA,
		}
	}
	body, readErr := readBoundedRangeOrFullBody(&progressReader{r: resp.Body, watchdog: watchdog}, rangeHeader, objectName)
	if readErr != nil {
		readErr = c.redactClientError(watchdog.NormalizeError(readErr))
		metrics.Default().RecordGCSRequest("download", metrics.StatusClassFromHTTP(0, readErr))
		return nil, "", resp.StatusCode, readErr
	}
	if resp.ContentLength >= 0 && int64(len(body)) != resp.ContentLength {
		metrics.Default().RecordGCSRequest("download", "transport_error")
		return nil, "", resp.StatusCode, watchdog.NormalizeError(
			fmt.Errorf("short read on %s: got %d bytes, Content-Length %d", objectName, len(body), resp.ContentLength))
	}
	if rangeHeader != "" {
		if rErr := validateRangeDownloadResponse(resp, rangeHeader, body, objectName); rErr != nil {
			metrics.Default().RecordGCSRequest("download", "transport_error")
			return nil, "", resp.StatusCode, rErr
		}
	}
	metrics.Default().RecordGCSRequest("download", metrics.StatusClassFromHTTP(resp.StatusCode, nil))
	if rangeHeader == "" {
		if hdrCRC, ok := extractGoogHashCRC32C(resp.Header.Values("X-Goog-Hash")); ok {
			gotCRC := crc32.Checksum(body, castagnoliTable)
			if gotCRC != hdrCRC {
				return nil, "", resp.StatusCode, fmt.Errorf("CRC32C mismatch on %s: got %#08x, X-Goog-Hash %#08x", objectName, gotCRC, hdrCRC)
			}
		}
	}
	return body, strings.TrimSpace(resp.Header.Get("X-Goog-Generation")), resp.StatusCode, nil
}

func (c *Client) downloadSliceGCSXMLOnce(ctx context.Context, t downloadTask, buf []byte) (int64, error) {
	if err := c.ValidateEndpoint(); err != nil {
		return 0, c.redactClientError(err)
	}
	watchdog := newStallWatchdog(ctx, c.effectiveDownloadStallTimeout())
	defer watchdog.Stop()
	attemptCtx := watchdog.Context()

	tok, err := c.getAccessToken(attemptCtx)
	if err != nil {
		return 0, watchdog.NormalizeError(err)
	}
	u := c.gcsXMLObjectURL(c.Bucket, t.objectName, nil)
	req, err := http.NewRequestWithContext(attemptCtx, http.MethodGet, u, nil)
	if err != nil {
		return 0, err
	}
	req.Header.Set("Authorization", "Bearer "+tok)

	resp, err := c.pickHTTPClient().Do(req)
	if err != nil {
		err = c.redactClientError(watchdog.NormalizeError(err))
		metrics.Default().RecordGCSRequest("download", metrics.StatusClassFromHTTP(0, err))
		return 0, err
	}
	defer resp.Body.Close()
	watchdog.Touch()

	if resp.StatusCode != http.StatusOK {
		metrics.Default().RecordGCSRequest("download", metrics.StatusClassFromHTTP(resp.StatusCode, nil))
		body, _ := io.ReadAll(io.LimitReader(&progressReader{r: resp.Body, watchdog: watchdog}, 1024))
		ra, hasRA := parseRetryAfterHeader(resp.Header.Get("Retry-After"))
		return 0, &gcsHTTPStatusError{
			Op:         "download",
			ObjectName: t.objectName,
			StatusCode: resp.StatusCode,
			Body:       redactCredentialsText(string(body)),
			RetryAfter: ra,
			HasRetry:   hasRA,
		}
	}
	return c.streamDownloadResponseToTask(resp, watchdog, t, buf)
}

func (c *Client) listObjectsV2GCSXMLOnce(ctx context.Context, prefix, delimiter string, maxKeys int, contToken string) (gcsListResponse, error) {
	if err := c.ValidateEndpoint(); err != nil {
		return gcsListResponse{}, c.redactClientError(err)
	}
	q := url.Values{}
	q.Set("list-type", "2")
	if prefix != "" {
		q.Set("prefix", prefix)
	}
	if delimiter != "" {
		q.Set("delimiter", delimiter)
	}
	if maxKeys > 0 {
		q.Set("max-keys", strconv.Itoa(maxKeys))
	}
	if contToken != "" {
		q.Set("continuation-token", contToken)
	}
	u := c.gcsXMLObjectURL(c.Bucket, "", q)
	watchdog := newStallWatchdog(ctx, c.effectiveDownloadStallTimeout())
	defer watchdog.Stop()
	attemptCtx := watchdog.Context()

	tok, err := c.getAccessToken(attemptCtx)
	if err != nil {
		return gcsListResponse{}, watchdog.NormalizeError(err)
	}
	req, err := http.NewRequestWithContext(attemptCtx, http.MethodGet, u, nil)
	if err != nil {
		return gcsListResponse{}, err
	}
	req.Header.Set("Authorization", "Bearer "+tok)

	resp, err := c.pickHTTPClient().Do(req)
	if err != nil {
		err = c.redactClientError(watchdog.NormalizeError(err))
		metrics.Default().RecordGCSRequest("list", metrics.StatusClassFromHTTP(0, err))
		return gcsListResponse{}, err
	}
	watchdog.Touch()
	body, readErr := io.ReadAll(io.LimitReader(&progressReader{r: resp.Body, watchdog: watchdog}, maxListXMLResponseBytes+1))
	resp.Body.Close()
	if readErr != nil {
		readErr = c.redactClientError(watchdog.NormalizeError(readErr))
		metrics.Default().RecordGCSRequest("list", metrics.StatusClassFromHTTP(0, readErr))
		return gcsListResponse{}, readErr
	}
	if int64(len(body)) > maxListXMLResponseBytes {
		metrics.Default().RecordGCSRequest("list", "transport_error")
		return gcsListResponse{}, fmt.Errorf("GCS XML ListObjectsV2 response exceeded %d-byte safety limit", maxListXMLResponseBytes)
	}
	metrics.Default().RecordGCSRequest("list", metrics.StatusClassFromHTTP(resp.StatusCode, nil))
	if resp.StatusCode == http.StatusOK {
		return parseListObjectsV2XML(body, false)
	}
	ra, hasRA := parseRetryAfterHeader(resp.Header.Get("Retry-After"))
	return gcsListResponse{}, &gcsHTTPStatusError{
		Op:         "list",
		ObjectName: prefix,
		StatusCode: resp.StatusCode,
		Body:       redactCredentialsText(string(body)),
		RetryAfter: ra,
		HasRetry:   hasRA,
	}
}

func (c *Client) deleteObjectGCSXMLOnce(ctx context.Context, objectName, ifGenerationMatch string) error {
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
	u := c.gcsXMLObjectURL(c.Bucket, objectName, nil)
	req, err := http.NewRequestWithContext(attemptCtx, http.MethodDelete, u, nil)
	if err != nil {
		return err
	}
	req.Header.Set("Authorization", "Bearer "+tok)
	if ifGen := strings.TrimSpace(ifGenerationMatch); ifGen != "" {
		req.Header.Set("x-goog-if-generation-match", ifGen)
	}
	resp, err := c.pickHTTPClient().Do(req)
	if err != nil {
		err = c.redactClientError(watchdog.NormalizeError(err))
		metrics.Default().RecordGCSRequest("delete", metrics.StatusClassFromHTTP(0, err))
		return err
	}
	watchdog.Touch()
	body, _ := io.ReadAll(io.LimitReader(&progressReader{r: resp.Body, watchdog: watchdog}, 512))
	resp.Body.Close()
	metrics.Default().RecordGCSRequest("delete", metrics.StatusClassFromHTTP(resp.StatusCode, nil))
	if resp.StatusCode == http.StatusNoContent || resp.StatusCode == http.StatusOK || resp.StatusCode == http.StatusNotFound {
		return nil
	}
	ra, hasRA := parseRetryAfterHeader(resp.Header.Get("Retry-After"))
	return &gcsHTTPStatusError{
		Op:         "delete",
		ObjectName: objectName,
		StatusCode: resp.StatusCode,
		Body:       redactCredentialsText(string(body)),
		RetryAfter: ra,
		HasRetry:   hasRA,
	}
}

func (c *Client) computeRemoteObjectDigestsGCSXMLOnce(ctx context.Context, objectName string, expectedLen int64, generation string, wantSHA bool) (int64, uint32, string, error) {
	if err := c.ValidateEndpoint(); err != nil {
		return 0, 0, "", c.redactClientError(err)
	}
	watchdog := newStallWatchdog(ctx, c.effectiveDownloadStallTimeout())
	defer watchdog.Stop()
	attemptCtx := watchdog.Context()

	tok, err := c.getAccessToken(attemptCtx)
	if err != nil {
		return 0, 0, "", watchdog.NormalizeError(err)
	}
	var q url.Values
	if gen := strings.TrimSpace(generation); gen != "" {
		q = url.Values{"generation": []string{gen}}
	}
	u := c.gcsXMLObjectURL(c.Bucket, objectName, q)
	req, err := http.NewRequestWithContext(attemptCtx, http.MethodGet, u, nil)
	if err != nil {
		return 0, 0, "", err
	}
	req.Header.Set("Authorization", "Bearer "+tok)
	resp, err := c.pickHTTPClient().Do(req)
	if err != nil {
		err = c.redactClientError(watchdog.NormalizeError(err))
		metrics.Default().RecordGCSRequest("download", metrics.StatusClassFromHTTP(0, err))
		return 0, 0, "", err
	}
	defer resp.Body.Close()
	watchdog.Touch()
	if resp.StatusCode != http.StatusOK {
		metrics.Default().RecordGCSRequest("download", metrics.StatusClassFromHTTP(resp.StatusCode, nil))
		body, _ := io.ReadAll(io.LimitReader(&progressReader{r: resp.Body, watchdog: watchdog}, 1024))
		ra, hasRA := parseRetryAfterHeader(resp.Header.Get("Retry-After"))
		return 0, 0, "", &gcsHTTPStatusError{
			Op:         "download",
			ObjectName: objectName,
			StatusCode: resp.StatusCode,
			Body:       redactCredentialsText(string(body)),
			RetryAfter: ra,
			HasRetry:   hasRA,
		}
	}
	return c.hashRemoteDigestBody(resp, watchdog, objectName, expectedLen, wantSHA)
}

func (c *Client) prewarmGCSXMLProbeURL() string {
	q := url.Values{}
	q.Set("list-type", "2")
	q.Set("max-keys", "1")
	if prefix := c.snapshotRootPrefix(); prefix != "" {
		q.Set("prefix", prefix+"/")
	}
	return c.gcsXMLObjectURL(c.Bucket, "", q)
}
