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
	"crypto/hmac"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"hash"
	"hash/crc32"
	"io"
	"io/fs"
	"net/http"
	"net/url"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"sync/atomic"
	"syscall"
	"time"

	"github.com/go-logr/logr"
	"golang.org/x/sys/unix"

	"github.com/ai-dynamo/snapshot/agent/pkg/nsmount"
	"github.com/gke-labs/hibernaut/pkg/metrics"
)

const tmpfsSettleRetryMinThresholdBytes int64 = 4 * 1024 * 1024 * 1024 // 4 GiB

var stagingSettleRetryBackoffs = []time.Duration{
	500 * time.Millisecond,
	750 * time.Millisecond,
	1000 * time.Millisecond,
}

func tmpfsSettleRetryThreshold(volumeTotal int64) int64 {
	if volumeTotal > 0 {
		if twoPct := volumeTotal / 50; twoPct > tmpfsSettleRetryMinThresholdBytes {
			return twoPct
		}
	}
	return tmpfsSettleRetryMinThresholdBytes
}

// reserveStagingWithSettleRetry retries small tmpfs headroom shortfalls (at most
// max(4 GiB, 2% of staging volume)) with bounded backoff so transient post-exit page
// reclamation settles before spilling to ephemeral disk.
func reserveStagingWithSettleRetry(ctx context.Context, basePath, procMeminfoPath string, requiredBytes int64, log logr.Logger) (*StagingReservation, error) {
	res, err := ReserveStagingBytes(basePath, procMeminfoPath, requiredBytes, false)
	if err == nil {
		return res, nil
	}
	for attempt, delay := range stagingSettleRetryBackoffs {
		var hrErr *StagingHeadroomError
		if !errors.As(err, &hrErr) || !hrErr.IsTmpfs {
			return nil, err
		}
		threshold := tmpfsSettleRetryThreshold(hrErr.VolumeTotal)
		if hrErr.Shortfall <= 0 || hrErr.Shortfall > threshold {
			return nil, err
		}
		log.Info("Transient tmpfs staging headroom shortfall; waiting briefly before retrying reservation",
			"basePath", basePath,
			"kind", hrErr.Kind,
			"attempt", attempt+1,
			"maxAttempts", len(stagingSettleRetryBackoffs),
			"shortfallBytes", hrErr.Shortfall,
			"thresholdBytes", threshold,
			"delay", delay.String(),
		)
		if ctx.Err() != nil {
			return nil, ctx.Err()
		}
		timer := time.NewTimer(delay)
		select {
		case <-ctx.Done():
			timer.Stop()
			return nil, ctx.Err()
		case <-timer.C:
		}
		res, err = ReserveStagingBytes(basePath, procMeminfoPath, requiredBytes, false)
		if err == nil {
			return res, nil
		}
	}
	return nil, err
}

func openConfinedSnapshotFile(root *os.Root, cleanRel string, mode fs.FileMode, truncate bool) (*os.File, error) {
	if root == nil {
		return nil, fmt.Errorf("nil staging root")
	}
	parts := strings.Split(cleanRel, "/")
	for i := 0; i < len(parts)-1; i++ {
		dirRel := filepath.FromSlash(strings.Join(parts[:i+1], "/"))
		st, err := root.Lstat(dirRel)
		if err == nil {
			if st.Mode()&os.ModeSymlink != 0 {
				return nil, fmt.Errorf("symlink directory component %q rejected inside staging root", dirRel)
			}
			if !st.IsDir() {
				return nil, fmt.Errorf("non-directory component %q conflicts with snapshot path %q", dirRel, cleanRel)
			}
			continue
		}
		if !os.IsNotExist(err) {
			return nil, err
		}
		if mkErr := root.Mkdir(dirRel, 0o755); mkErr != nil && !os.IsExist(mkErr) {
			return nil, mkErr
		}
		st2, err2 := root.Lstat(dirRel)
		if err2 != nil {
			return nil, err2
		}
		if st2.Mode()&os.ModeSymlink != 0 || !st2.IsDir() {
			return nil, fmt.Errorf("invalid directory component %q inside staging root", dirRel)
		}
	}

	nativeRel := filepath.FromSlash(cleanRel)
	if leafSt, leafErr := root.Lstat(nativeRel); leafErr == nil {
		if leafSt.Mode()&os.ModeSymlink != 0 {
			return nil, fmt.Errorf("refusing to open symlink %q inside staging root", cleanRel)
		}
		if leafSt.IsDir() {
			return nil, fmt.Errorf("refusing to overwrite directory %q with snapshot file", cleanRel)
		}
	} else if !os.IsNotExist(leafErr) {
		return nil, leafErr
	}

	perm := mode.Perm() & 0o777
	if perm == 0 {
		perm = 0o644
	}
	openFlags := os.O_CREATE | os.O_RDWR | syscall.O_NOFOLLOW
	if truncate {
		openFlags |= os.O_TRUNC
	}
	f, err := root.OpenFile(nativeRel, openFlags, perm)
	if err != nil {
		return nil, err
	}
	if chmodErr := f.Chmod(perm); chmodErr != nil {
		_ = f.Close()
		return nil, chmodErr
	}
	return f, nil
}

func writeZerosAt(f *os.File, offset, length int64) error {
	rem := length
	cur := offset
	blockLen := int64(len(zeroCRCBlock))
	for rem > 0 {
		step := min(rem, blockLen)
		if _, err := f.WriteAt(zeroCRCBlock[:step], cur); err != nil {
			return err
		}
		cur += step
		rem -= step
	}
	return nil
}

func ensureZeroFileRange(f *os.File, offset, length int64) error {
	if f == nil || length <= 0 {
		return nil
	}
	pageSize := int64(os.Getpagesize())
	if pageSize <= 0 {
		pageSize = 4096
	}
	start := ((offset + pageSize - 1) / pageSize) * pageSize
	end := ((offset + length) / pageSize) * pageSize
	if end > start {
		if err := unix.Fallocate(int(f.Fd()), unix.FALLOC_FL_PUNCH_HOLE|unix.FALLOC_FL_KEEP_SIZE, start, end-start); err == nil {
			if start > offset {
				if zErr := writeZerosAt(f, offset, start-offset); zErr != nil {
					return zErr
				}
			}
			if offset+length > end {
				if zErr := writeZerosAt(f, end, (offset+length)-end); zErr != nil {
					return zErr
				}
			}
			return nil
		}
	}
	return writeZerosAt(f, offset, length)
}

func isSnapshotStagedLocally(localDir, contentUID string) bool {
	if _, err := os.Stat(filepath.Join(localDir, invalidatedMarkerFileName)); err == nil {
		return false
	}
	markerBytes, err := os.ReadFile(filepath.Join(localDir, stagedMarkerFileName))
	if err == nil {
		var marker stagedMarker
		if json.Unmarshal(markerBytes, &marker) == nil && marker.ContentUID == contentUID && marker.TotalFiles > 0 {
			if _, pErr := os.Stat(filepath.Join(localDir, "pstree.img")); pErr == nil {
				if _, mErr := os.Stat(filepath.Join(localDir, "manifest.yaml")); mErr == nil {
					return true
				}
				if _, mErr := os.Stat(filepath.Join(localDir, "checkpoint-manifest.yaml")); mErr == nil {
					return true
				}
			}
		}
	}
	return false
}

// InvalidateStagedMarker marks localDir invalidated and removes .gcs-staged.json
// before destructive in-place operations such as CRIU --auto-dedup hole-punching
// so a failed restore never reuses partially hole-punched pages-*.img files on retry.
func InvalidateStagedMarker(localBasePath, contentUID, containerName string) error {
	localDir, err := nsmount.ResolveArtifactPath(localBasePath, contentUID, containerName)
	if err != nil {
		return err
	}
	if _, sErr := os.Stat(localDir); sErr == nil {
		_ = os.WriteFile(filepath.Join(localDir, invalidatedMarkerFileName), []byte("invalidated\n"), 0o644)
	}
	err = os.Remove(filepath.Join(localDir, stagedMarkerFileName))
	if os.IsNotExist(err) {
		return nil
	}
	return err
}

// DownloadManifestBytes fetches only the checkpoint manifest (<16 KiB) from GCS so
// callers can run early node/GPU/image compatibility checks before downloading
// hundreds of gigabytes of memory pages.
// ComputeManifestBytesHMAC computes an HMAC-SHA256 signature binding raw manifest.yaml
// bytes to (contentUID, containerName, namespace) for fast pre-staging / LiveTail verification.
func ComputeManifestBytesHMAC(contentUID, containerName, namespace string, data, key []byte) string {
	if len(key) == 0 {
		return ""
	}
	mac := hmac.New(sha256.New, key)
	_, _ = fmt.Fprintf(mac, "manifest-v1|%s|%s|%s|",
		strings.TrimSpace(contentUID),
		strings.TrimSpace(containerName),
		strings.TrimSpace(namespace),
	)
	_, _ = mac.Write(data)
	return hex.EncodeToString(mac.Sum(nil))
}

func (c *Client) verifyStandaloneManifestHMAC(contentUID, containerName string, data []byte, gotSig string) error {
	sig := strings.ToLower(strings.TrimSpace(gotSig))
	var candidates [][]byte
	if len(c.ManifestHMACKey) > 0 {
		candidates = append(candidates, c.ManifestHMACKey)
	}
	if len(c.PreviousManifestHMACKey) > 0 {
		candidates = append(candidates, c.PreviousManifestHMACKey)
	}
	if len(candidates) == 0 {
		if c.RequireSignedManifests {
			return fmt.Errorf("snapshot %s manifest HMAC-SHA256 verification failed: signed manifests required, but ManifestHMACKey is empty", contentUID)
		}
		return nil
	}
	if sig == "" {
		if c.RequireSignedManifests {
			return fmt.Errorf("snapshot %s manifest HMAC-SHA256 verification failed: unsigned manifest rejected", contentUID)
		}
		return nil
	}
	for _, key := range candidates {
		expected := ComputeManifestBytesHMAC(contentUID, containerName, c.Namespace, data, key)
		if expected != "" && hmac.Equal([]byte(sig), []byte(expected)) {
			return nil
		}
	}
	return fmt.Errorf("snapshot %s manifest HMAC-SHA256 verification failed: manifest tampered", contentUID)
}

func (c *Client) DownloadManifestBytes(ctx context.Context, contentUID, containerName string) ([]byte, error) {
	if strings.TrimSpace(containerName) == "" {
		containerName = "trainer"
	}
	basePrefix := c.objectPrefix(contentUID, containerName)

	// When gcs-index.json is committed, verify index metadata + HMAC-SHA256 signature
	// and validate manifest.yaml size/CRC32C/SHA-256 against the signed index.
	var verifiedIndex *SnapshotIndex
	idxObj := fmt.Sprintf("%s/%s", basePrefix, indexFileName)
	idxRaw, idxNotFound, idxErr := c.downloadOptionalBytesWithRetry(ctx, idxObj)
	if idxErr != nil {
		return nil, fmt.Errorf("download snapshot index for manifest verification %s/%s: %w", contentUID, containerName, idxErr)
	}
	if !idxNotFound {
		var idx SnapshotIndex
		if uErr := json.Unmarshal(idxRaw, &idx); uErr != nil {
			return nil, fmt.Errorf("parse snapshot index %s: %w", idxObj, uErr)
		}
		if mErr := c.validateSnapshotIndexMetadata(idx, contentUID, containerName); mErr != nil {
			return nil, mErr
		}
		if sErr := c.verifySnapshotIndexSignature(idx); sErr != nil {
			return nil, sErr
		}
		verifiedIndex = &idx
	}

	checkHMAC := c.RequireSignedManifests || len(c.ManifestHMACKey) > 0 || len(c.PreviousManifestHMACKey) > 0
	var lastErr error
	for _, candidate := range []string{"manifest.yaml", "checkpoint-manifest.yaml"} {
		objName := fmt.Sprintf("%s/files/%s", basePrefix, candidate)
		data, notFound, err := c.downloadOptionalBytesWithRetry(ctx, objName)
		if err == nil && !notFound {
			if verifiedIndex != nil {
				matchedFile := false
				for _, fe := range verifiedIndex.Files {
					if fe.RelPath != candidate {
						continue
					}
					matchedFile = true
					if int64(len(data)) != fe.Size {
						return nil, fmt.Errorf("manifest %s size mismatch against signed index: got %d, want %d", candidate, len(data), fe.Size)
					}
					gotCRC := crc32.Checksum(data, castagnoliTable)
					if gotCRC != fe.CRC32C {
						return nil, fmt.Errorf("manifest %s CRC32C mismatch against signed index: got %08x, want %08x", candidate, gotCRC, fe.CRC32C)
					}
					if fe.SHA256 != "" {
						sum256 := sha256.Sum256(data)
						if !strings.EqualFold(hex.EncodeToString(sum256[:]), fe.SHA256) {
							return nil, fmt.Errorf("manifest %s SHA-256 mismatch against signed index", candidate)
						}
					}
					break
				}
				if !matchedFile {
					return nil, fmt.Errorf("manifest %s missing from signed snapshot index %s", candidate, contentUID)
				}
				if checkHMAC {
					sigBytes, sigFound, sigErr := c.downloadFinalManifestHMAC(ctx, basePrefix, candidate)
					if sigErr != nil {
						return nil, sigErr
					}
					if sigFound {
						if vErr := c.verifyStandaloneManifestHMAC(contentUID, containerName, data, string(sigBytes)); vErr != nil {
							return nil, vErr
						}
					}
				}
			} else if checkHMAC {
				sigBytes, sigFound, sigErr := c.downloadFinalManifestHMAC(ctx, basePrefix, candidate)
				if sigErr != nil {
					return nil, sigErr
				}
				gotSig := ""
				if sigFound {
					gotSig = string(sigBytes)
				}
				if vErr := c.verifyStandaloneManifestHMAC(contentUID, containerName, data, gotSig); vErr != nil {
					return nil, vErr
				}
			}
			return data, nil
		}
		if err != nil && !notFound {
			lastErr = err
			if ctx != nil && ctx.Err() != nil {
				return nil, err
			}
			continue
		}

		// When gcs-index.json is not yet committed (verifiedIndex == nil) and
		// final files/<candidate> is 404, fall back to files/<candidate>.early verified
		// against files/<candidate>.early.hmac. Committed restores (verifiedIndex != nil)
		// never read .early; gcs-index.json + authoritative files/manifest.yaml govern commit.
		if verifiedIndex == nil {
			earlyObj := fmt.Sprintf("%s/files/%s.early", basePrefix, candidate)
			earlyData, earlyNotFound, earlyErr := c.downloadOptionalBytesWithRetry(ctx, earlyObj)
			if earlyErr == nil && !earlyNotFound {
				if checkHMAC {
					earlySigObj := fmt.Sprintf("%s/files/%s.early.hmac", basePrefix, candidate)
					sigBytes, sigNotFound, sigErr := c.downloadOptionalBytesWithRetry(ctx, earlySigObj)
					if sigErr != nil {
						return nil, sigErr
					}
					gotSig := ""
					if !sigNotFound {
						gotSig = string(sigBytes)
					}
					if vErr := c.verifyStandaloneManifestHMAC(contentUID, containerName, earlyData, gotSig); vErr != nil {
						return nil, vErr
					}
				}
				return earlyData, nil
			}
			if earlyErr != nil && !earlyNotFound {
				lastErr = earlyErr
				if ctx != nil && ctx.Err() != nil {
					return nil, earlyErr
				}
			}
		}
	}
	if lastErr != nil {
		return nil, fmt.Errorf("download checkpoint manifest from GCS for %s/%s: %w", contentUID, containerName, lastErr)
	}
	return nil, fmt.Errorf("%w: %s/%s", ErrManifestNotFound, contentUID, containerName)
}

func (c *Client) downloadFinalManifestHMAC(ctx context.Context, basePrefix, candidate string) ([]byte, bool, error) {
	filesSigObj := fmt.Sprintf("%s/files/%s.hmac", basePrefix, candidate)
	sigBytes, notFound, err := c.downloadOptionalBytesWithRetry(ctx, filesSigObj)
	if err != nil {
		return nil, false, err
	}
	if !notFound {
		return sigBytes, true, nil
	}
	legacySigObj := fmt.Sprintf("%s/%s.hmac", basePrefix, candidate)
	sigBytes, notFound, err = c.downloadOptionalBytesWithRetry(ctx, legacySigObj)
	if err != nil {
		return nil, false, err
	}
	return sigBytes, !notFound, nil
}

func (c *Client) downloadOptionalBytesWithRetry(ctx context.Context, objectName string) ([]byte, bool, error) {
	data, _, notFound, err := c.downloadOptionalBytesWithGenRetry(ctx, objectName)
	return data, notFound, err
}

func (c *Client) downloadOptionalBytesWithGenRetry(ctx context.Context, objectName string) ([]byte, string, bool, error) {
	var result []byte
	var generation string
	var notFound bool
	err := c.doWithGCSRetry(ctx, "download", objectName, func(_ int) error {
		data, gen, code, attemptErr := c.downloadBytesRangeOnceStatusWithGen(ctx, objectName, "")
		if attemptErr != nil {
			return attemptErr
		}
		if code == http.StatusNotFound {
			notFound = true
			result = nil
			generation = ""
			return nil
		}
		result = data
		generation = gen
		notFound = false
		return nil
	})
	if err != nil {
		return nil, "", false, err
	}
	return result, generation, notFound, nil
}

func (c *Client) downloadBytesOnceStatus(ctx context.Context, objectName string) ([]byte, int, error) {
	return c.downloadBytesRangeOnceStatus(ctx, objectName, "")
}

func (c *Client) downloadBytesRangeOnceStatus(ctx context.Context, objectName, rangeHeader string) ([]byte, int, error) {
	data, _, code, err := c.downloadBytesRangeOnceStatusWithGen(ctx, objectName, rangeHeader)
	return data, code, err
}

func (c *Client) downloadBytesRangeOnceStatusWithGen(ctx context.Context, objectName, rangeHeader string) ([]byte, string, int, error) {
	if c.IsS3() {
		return c.downloadBytesS3OnceStatus(ctx, objectName, rangeHeader)
	}
	if c.shouldUseGCSXML() {
		return c.downloadBytesGCSXMLOnceStatus(ctx, objectName, rangeHeader)
	}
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
	u := fmt.Sprintf("%s/storage/v1/b/%s/o/%s?alt=media",
		c.baseURL(), url.PathEscape(c.Bucket), url.PathEscape(objectName))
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
		err = watchdog.NormalizeError(err)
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
		if c.effectiveGCSProtocol() == GCSProtocolAuto && isZonalOrRapidStorageJSONRejection(resp.StatusCode, string(body)) {
			c.markBucketUsesGCSXML()
			return c.downloadBytesGCSXMLOnceStatus(ctx, objectName, rangeHeader)
		}
		ra, hasRA := parseRetryAfterHeader(resp.Header.Get("Retry-After"))
		return nil, "", resp.StatusCode, &gcsHTTPStatusError{
			Op:         "download",
			ObjectName: objectName,
			StatusCode: resp.StatusCode,
			Body:       string(body),
			RetryAfter: ra,
			HasRetry:   hasRA,
		}
	}
	body, readErr := readBoundedRangeOrFullBody(&progressReader{r: resp.Body, watchdog: watchdog}, rangeHeader, objectName)
	if readErr != nil {
		readErr = watchdog.NormalizeError(readErr)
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

func interleaveChunkTasks(perFileChunks [][]downloadTask) []downloadTask {
	total := 0
	maxParts := 0
	for _, chunks := range perFileChunks {
		total += len(chunks)
		if len(chunks) > maxParts {
			maxParts = len(chunks)
		}
	}
	out := make([]downloadTask, 0, total)
	for part := 0; part < maxParts; part++ {
		for _, chunks := range perFileChunks {
			if part < len(chunks) {
				out = append(out, chunks[part])
			}
		}
	}
	return out
}

func (c *Client) DownloadSnapshot(ctx context.Context, localBasePath, contentUID, containerName string, log logr.Logger) (TransferStats, error) {
	start := time.Now()
	localDir, err := nsmount.ResolveArtifactPath(localBasePath, contentUID, containerName)
	if err != nil {
		return TransferStats{}, err
	}

	// Ensure any active LiveTailSession for this snapshot flushes and stops cleanly before
	// we inspect localDir or promote <localDir>.tailing.
	promoWait := c.stopLiveTailForPromotion(contentUID, containerName)
	if promoWait > 0 {
		metrics.Default().ObservePhaseDuration("restore", "livetail_promote_wait", promoWait.Seconds())
	}

	if isSnapshotStagedLocally(localDir, contentUID) {
		log.Info("Snapshot already staged locally on node; skipping GCS download", "localDir", localDir)
		return TransferStats{
			StreamMode:            "local-staged-hit",
			Duration:              time.Since(start),
			PromotionWaitDuration: promoWait,
		}, nil
	}

	c.logHostTransferTelemetry(log, "download_start", contentUID)

	basePrefix := c.objectPrefix(contentUID, containerName)
	indexObj := fmt.Sprintf("%s/%s", basePrefix, indexFileName)
	indexFetchStart := time.Now()
	idxBytes, err := c.downloadBytesWithRetry(ctx, indexObj)
	indexFetchDur := time.Since(indexFetchStart)
	if err != nil {
		return TransferStats{}, fmt.Errorf("download GCS snapshot index %s: %w", indexObj, err)
	}
	var idx SnapshotIndex
	if err := json.Unmarshal(idxBytes, &idx); err != nil {
		return TransferStats{}, fmt.Errorf("parse GCS snapshot index: %w", err)
	}
	if err := c.validateSnapshotIndexMetadata(idx, contentUID, containerName); err != nil {
		return TransferStats{}, err
	}
	if err := c.verifySnapshotIndexSignature(idx); err != nil {
		return TransferStats{}, err
	}
	if idx.ChunkSize <= 0 {
		if c.ChunkSize > 0 {
			idx.ChunkSize = c.ChunkSize
		} else {
			idx.ChunkSize = DefaultChunkSize
		}
	}

	indexedEntries := make(map[string]FileEntry, len(idx.Files))
	for i := range idx.Files {
		entry := &idx.Files[i]
		if entry.LinkTarget != "" {
			return TransferStats{}, fmt.Errorf("snapshot %s index contains disallowed symlink entry %q -> %q", contentUID, entry.RelPath, entry.LinkTarget)
		}
		cleanRel, relErr := validateSnapshotRelPath(entry.RelPath)
		if relErr != nil {
			return TransferStats{}, fmt.Errorf("snapshot %s index contains invalid file path %q: %w", contentUID, entry.RelPath, relErr)
		}
		entry.RelPath = cleanRel
		if entry.Size < 0 || entry.Chunks < 0 {
			return TransferStats{}, fmt.Errorf("snapshot %s index file %q has negative size (%d) or chunks (%d)", contentUID, entry.RelPath, entry.Size, entry.Chunks)
		}
		if entry.Size > 0 && entry.Chunks <= 0 {
			return TransferStats{}, fmt.Errorf("snapshot %s index file %q (size %d) has zero chunks", contentUID, entry.RelPath, entry.Size)
		}
		if len(entry.ChunkCRC32Cs) > 0 && len(entry.ChunkCRC32Cs) != entry.Chunks {
			return TransferStats{}, fmt.Errorf("snapshot %s index file %q has mismatched chunkCrc32cs length (%d != %d)", contentUID, entry.RelPath, len(entry.ChunkCRC32Cs), entry.Chunks)
		}
		if len(entry.ChunkSHA256s) > 0 && len(entry.ChunkSHA256s) != entry.Chunks {
			return TransferStats{}, fmt.Errorf("snapshot %s index file %q has mismatched chunkSha256s length (%d != %d)", contentUID, entry.RelPath, len(entry.ChunkSHA256s), entry.Chunks)
		}
		if (c.RequireSignedManifests || strings.TrimSpace(idx.HMACSHA256) != "") && entry.Size > 0 {
			hasFileDigest := (!entry.Chunked && entry.Chunks <= 1) && (len(entry.ChunkCRC32Cs) == 1 || entry.CRC32C != 0 || strings.TrimSpace(entry.SHA256) != "")
			hasChunkDigests := len(entry.ChunkCRC32Cs) == entry.Chunks || len(entry.ChunkSHA256s) == entry.Chunks
			if !hasFileDigest && !hasChunkDigests {
				return TransferStats{}, fmt.Errorf("signed snapshot %s index file %q missing required chunk digest table", contentUID, entry.RelPath)
			}
		}
		indexedEntries[cleanRel] = *entry
	}

	// Promote pre-tailed chunks from <localDir>.tailing if a LiveTailSession staged them.
	tailedChunks, promoErr := promoteTailedDirectoryForTarget(localDir, contentUID, containerName, c.Namespace, idx.ChunkSize, log)
	if promoErr != nil {
		if strings.Contains(promoErr.Error(), "unmount existing staging directory") || strings.Contains(promoErr.Error(), "unmount staging subpath") {
			return TransferStats{}, promoErr
		}
		log.Error(promoErr, "Failed to promote live-tailed directory; falling back to clean download", "localDir", localDir)
		tailedChunks = nil
	}
	hadPromotedDir := len(tailedChunks) > 0
	var promotedBytes int64
	if len(tailedChunks) > 0 {
		filtered := make(map[string]tailedChunkMeta, len(tailedChunks))
		for k, tc := range tailedChunks {
			ie, ok := indexedEntries[tc.RelPath]
			if !ok || (!ie.Chunked && ie.Chunks <= 1) || tc.Part < 0 || tc.Part >= ie.Chunks {
				continue
			}
			filtered[k] = tc
			if tc.Size > 0 {
				promotedBytes += tc.Size
			}
		}
		tailedChunks = filtered
	}
	zeroBytes := snapshotZeroChunkBytes(idx)
	neededBytes := max(int64(0), idx.TotalBytes-zeroBytes-promotedBytes)
	spilloverUsed := false
	stageRes, headroomErr := reserveStagingWithSettleRetry(ctx, localBasePath, c.ProcMeminfoPath, neededBytes, log)
	if headroomErr != nil {
		if ctx.Err() != nil {
			if hadPromotedDir {
				_ = unmountAndRemoveExistingLocalDir(localDir)
			}
			return TransferStats{}, ctx.Err()
		}
		ephBase := strings.TrimSpace(c.EphemeralStagingBasePath)
		if ephBase == "" || filepath.Clean(ephBase) == filepath.Clean(localBasePath) {
			if hadPromotedDir {
				_ = unmountAndRemoveExistingLocalDir(localDir)
			}
			return TransferStats{}, headroomErr
		}
		ephNeeded := max(int64(0), idx.TotalBytes-zeroBytes)
		var ephErr error
		stageRes, ephErr = ReserveEphemeralSpilloverBytes(ephBase, ephNeeded)
		if ephErr != nil {
			if hadPromotedDir {
				_ = unmountAndRemoveExistingLocalDir(localDir)
			}
			return TransferStats{}, fmt.Errorf("%w (ephemeral spillover on %s also unavailable: %v)", headroomErr, ephBase, ephErr)
		}
		ephDir, rErr := nsmount.ResolveArtifactPath(ephBase, contentUID, containerName)
		if rErr != nil {
			stageRes.Release()
			return TransferStats{}, rErr
		}
		tailedChunks = nil
		hadPromotedDir = false
		promotedBytes = 0
		if uErr := unmountAndRemoveExistingLocalDir(localDir); uErr != nil {
			stageRes.Release()
			return TransferStats{}, uErr
		}
		_ = os.RemoveAll(ephDir)
		if mkErr := os.MkdirAll(ephDir, 0o755); mkErr != nil {
			stageRes.Release()
			return TransferStats{}, fmt.Errorf("create ephemeral spillover dir %s: %w", ephDir, mkErr)
		}
		if mkErr := os.MkdirAll(localDir, 0o755); mkErr != nil {
			_ = os.RemoveAll(ephDir)
			stageRes.Release()
			return TransferStats{}, fmt.Errorf("create spillover mountpoint %s: %w", localDir, mkErr)
		}
		if mntErr := bindMountDirFn(ephDir, localDir); mntErr != nil {
			_ = unmountAndRemoveExistingLocalDir(localDir)
			_ = os.RemoveAll(ephDir)
			stageRes.Release()
			return TransferStats{}, fmt.Errorf("bind-mount ephemeral spillover %s -> %s: %w", ephDir, localDir, mntErr)
		}
		spilloverUsed = true
		log.Info("Spilling snapshot restore staging from tmpfs to node ephemeral disk",
			"contentUID", contentUID,
			"localDir", localDir,
			"ephemeralDir", ephDir,
			"needed_mib", fmt.Sprintf("%.1f", float64(ephNeeded)/(1024*1024)),
		)
	}
	defer stageRes.Release()

	if !spilloverUsed && !hadPromotedDir {
		if err := unmountAndRemoveExistingLocalDir(localDir); err != nil {
			return TransferStats{}, err
		}
		if err := os.MkdirAll(localDir, 0o755); err != nil {
			return TransferStats{}, err
		}
	}

	var priorityTasks []downloadTask
	var perPageFileChunkTasks [][]downloadTask
	var perCarrierFileChunkTasks [][]downloadTask
	var openFiles []*os.File
	var tailedReusedCount atomic.Int64
	var tailedReusedBytes atomic.Int64
	var zeroChunksElided int
	var zeroBytesElided int64
	var compressedChunks atomic.Int64
	var rawChunks atomic.Int64
	var downloadedChunks atomic.Int64
	var downloadedWireBytes atomic.Int64
	downloadSucceeded := false

	closeOpenFiles := func() error {
		var firstCloseErr error
		for _, f := range openFiles {
			if f == nil {
				continue
			}
			if err := f.Close(); err != nil && firstCloseErr == nil {
				firstCloseErr = err
			}
		}
		openFiles = nil
		return firstCloseErr
	}
	defer func() {
		_ = closeOpenFiles()
		if !downloadSucceeded {
			CleanupContainerArtifact(localBasePath, c.EphemeralStagingBasePath, contentUID, containerName)
		}
	}()

	stageRoot, err := os.OpenRoot(localDir)
	if err != nil {
		return TransferStats{}, fmt.Errorf("open confined staging root %s: %w", localDir, err)
	}
	defer func() {
		_ = stageRoot.Close()
	}()

	// Prune any unverified pre-staged files or directories not present in idx.Files (B-b).
	if err := pruneUnindexedSnapshotFiles(stageRoot, idx.Files); err != nil {
		return TransferStats{}, err
	}
	_ = stageRoot.Remove(stagedMarkerFileName)
	_ = stageRoot.WriteFile(invalidatedMarkerFileName, []byte("in-progress\n"), 0o600)

	for _, entry := range idx.Files {
		dstPath := filepath.Join(localDir, filepath.FromSlash(entry.RelPath))
		truncateFile := !hadPromotedDir || (!entry.Chunked && entry.Chunks <= 1)
		f, err := openConfinedSnapshotFile(stageRoot, entry.RelPath, entry.Mode, truncateFile)
		if err != nil {
			return TransferStats{}, err
		}
		if entry.Size >= 0 {
			if err := f.Truncate(entry.Size); err != nil {
				_ = f.Close()
				return TransferStats{}, err
			}
		}
		if entry.Size == 0 && entry.Chunks == 0 {
			_ = f.Close()
			if entry.CRC32C != 0 {
				return TransferStats{}, fmt.Errorf("snapshot %s empty file %q has non-zero CRC32C %#08x", contentUID, entry.RelPath, entry.CRC32C)
			}
			if expSHA := strings.TrimSpace(entry.SHA256); expSHA != "" && !strings.EqualFold(expSHA, zeroChunkSHA256(0)) {
				return TransferStats{}, fmt.Errorf("SHA-256 mismatch on empty snapshot file %q: index expected %s", entry.RelPath, expSHA)
			}
			continue
		}
		openFiles = append(openFiles, f)

		// Prioritize non-chunked metadata files (manifest.yaml, cuinterpose.state,
		// core-*.img, pstree.img, mm-*.img, pagemap-*.img) ahead of large pages-*.img chunks.
		if !entry.Chunked && entry.Chunks <= 1 {
			if entry.CRC32C != 0 && len(entry.ChunkCRC32Cs) == 1 && entry.CRC32C != entry.ChunkCRC32Cs[0] {
				return TransferStats{}, fmt.Errorf("snapshot %s file %q has conflicting crc32c (%#08x) and chunkCrc32cs (%#08x)", contentUID, entry.RelPath, entry.CRC32C, entry.ChunkCRC32Cs[0])
			}
			var expCRC uint32
			hasCRC := false
			if len(entry.ChunkCRC32Cs) == 1 {
				expCRC = entry.ChunkCRC32Cs[0]
				hasCRC = true
			} else if entry.CRC32C != 0 {
				expCRC = entry.CRC32C
				hasCRC = true
			}

			expSHA := strings.TrimSpace(entry.SHA256)
			if len(entry.ChunkSHA256s) == 1 && strings.TrimSpace(entry.ChunkSHA256s[0]) != "" {
				cSHA := strings.TrimSpace(entry.ChunkSHA256s[0])
				if expSHA != "" && !strings.EqualFold(expSHA, cSHA) {
					return TransferStats{}, fmt.Errorf("snapshot %s file %q has conflicting sha256 and chunkSha256s", contentUID, entry.RelPath)
				}
				expSHA = cSHA
			}

			priorityTasks = append(priorityTasks, downloadTask{
				localPath:      dstPath,
				file:           f,
				objectName:     fmt.Sprintf("%s/files/%s", basePrefix, entry.RelPath),
				offset:         0,
				expectedLen:    entry.Size,
				hasExpectedLen: true,
				encoding:       ChunkEncodingRaw,
				expectedCRC:    expCRC,
				hasExpectedCRC: hasCRC,
				expectedSHA256: expSHA,
			})
		} else {
			var fileTasks []downloadTask
			for part := 0; part < entry.Chunks; part++ {
				off := int64(part) * idx.ChunkSize
				expLen := min(idx.ChunkSize, max(int64(0), entry.Size-off))
				canonicalObj := fmt.Sprintf("%s/chunks/%s.part.%04d", basePrefix, entry.RelPath, part)
				enc := chunkEncodingAt(entry, part)

				var expCRC uint32
				hasCRC := false
				if len(entry.ChunkCRC32Cs) > part {
					expCRC = entry.ChunkCRC32Cs[part]
					hasCRC = true
				}
				var expSHA string
				if len(entry.ChunkSHA256s) == entry.Chunks {
					expSHA = strings.TrimSpace(entry.ChunkSHA256s[part])
				}

				if enc == ChunkEncodingZero {
					if hasCRC && expCRC != zeroChunkCRC32C(expLen) {
						return TransferStats{}, fmt.Errorf("CRC32C mismatch on zero-encoded chunk %s: index expected %#08x, zero CRC %#08x", canonicalObj, expCRC, zeroChunkCRC32C(expLen))
					}
					if expSHA != "" && !strings.EqualFold(expSHA, zeroChunkSHA256(expLen)) {
						return TransferStats{}, fmt.Errorf("SHA-256 mismatch on zero-encoded chunk %s: index expected %s", canonicalObj, expSHA)
					}
					zeroChunksElided++
					zeroBytesElided += expLen
					if hadPromotedDir {
						if zErr := ensureZeroFileRange(f, off, expLen); zErr != nil {
							return TransferStats{}, zErr
						}
					}
					continue
				}

				verifyFirst := false
				if tc, ok := tailedChunks[canonicalObj]; ok && tc.Size == expLen {
					crcMatches := !hasCRC || (tc.HasCRC32C && tc.CRC32C == expCRC)
					shaMatches := expSHA == "" || (tc.SHA256 != "" && strings.EqualFold(tc.SHA256, expSHA))
					if crcMatches && shaMatches {
						// Defer CRC32C/SHA-256 verification of pre-tailed chunks
						// to the parallel download worker pool instead of hashing on the planning thread.
						verifyFirst = true
					}
				}

				var expWireLen int64
				if len(entry.ChunkStoredSizes) > part && entry.ChunkStoredSizes[part] > 0 {
					expWireLen = entry.ChunkStoredSizes[part]
				}
				fileTasks = append(fileTasks, downloadTask{
					localPath:           dstPath,
					file:                f,
					objectName:          chunkObjectNameForEncoding(canonicalObj, enc),
					offset:              off,
					expectedLen:         expLen,
					hasExpectedLen:      true,
					expectedWireLen:     expWireLen,
					encoding:            enc,
					expectedCRC:         expCRC,
					hasExpectedCRC:      hasCRC,
					expectedSHA256:      expSHA,
					verifyExistingFirst: verifyFirst,
					isChunkedPart:       true,
				})
			}
			if len(fileTasks) > 0 {
				if strings.HasPrefix(entry.RelPath, "carriers/") {
					perCarrierFileChunkTasks = append(perCarrierFileChunkTasks, fileTasks)
				} else {
					perPageFileChunkTasks = append(perPageFileChunkTasks, fileTasks)
				}
			}
		}
	}

	orderedPageChunks := interleaveChunkTasks(perPageFileChunkTasks)
	orderedCarrierChunks := interleaveChunkTasks(perCarrierFileChunkTasks)

	tasks := make([]downloadTask, 0, len(priorityTasks)+len(orderedPageChunks)+len(orderedCarrierChunks))
	tasks = append(tasks, priorityTasks...)
	tasks = append(tasks, orderedPageChunks...)
	tasks = append(tasks, orderedCarrierChunks...)

	dlConc := c.DownloadConcurrency
	if dlConc <= 0 {
		_, dlConc = defaultConcurrencyForHost()
	}
	workers := 0
	var chunkTransferDur time.Duration
	var firstErr atomicFirstErr
	if len(tasks) > 0 {
		beginLargeTransfer()
		defer func() {
			dlBytes := max(int64(0), idx.TotalBytes-tailedReusedBytes.Load()-zeroBytesElided)
			endLargeTransfer(max(dlBytes, downloadedWireBytes.Load()))
		}()
		chunkTransferStart := time.Now()
		workers = min(dlConc, len(tasks))
		taskCh := make(chan downloadTask, len(tasks))
		needsLargeBuf := false
		for _, t := range tasks {
			if t.expectedLen > downloadWriteBlockSize {
				needsLargeBuf = true
			}
			taskCh <- t
		}
		close(taskCh)

		bufAllocSize := downloadWriteBlockSize
		if needsLargeBuf {
			bufAllocSize = min(max(int(idx.ChunkSize), downloadWriteBlockSize), downloadWorkerBufSize)
		}
		rawPool := activeNodeRawPool()
		dlRawPool := activeNodeDownloadRawPool()
		var wg sync.WaitGroup
		for w := 0; w < workers; w++ {
			wg.Add(1)
			go func() {
				defer wg.Done()
				for t := range taskCh {
					if firstErr.Load() != nil {
						return
					}
					if t.verifyExistingFirst && verifyFileRangeDigest(t.file, t.offset, t.expectedLen, t.expectedCRC, t.hasExpectedCRC, t.expectedSHA256) {
						tailedReusedCount.Add(1)
						tailedReusedBytes.Add(t.expectedLen)
						continue
					}
					// Acquire download raw-pool tokens per task capped at <= 50% of
					// rawPool so concurrent foreground preemption captures always retain >= 50% headroom.
					if dlRawPool != nil {
						if pErr := dlRawPool.Acquire(ctx, nil, int64(bufAllocSize)); pErr != nil {
							firstErr.StoreIfNil(pErr)
							return
						}
					}
					if rawPool != nil {
						if pErr := rawPool.Acquire(ctx, nil, int64(bufAllocSize)); pErr != nil {
							if dlRawPool != nil {
								dlRawPool.Release(int64(bufAllocSize))
							}
							firstErr.StoreIfNil(pErr)
							return
						}
					}
					buf := acquireDownloadWorkerBuf(bufAllocSize)
					wireBytes, err := c.downloadSliceWithRetry(ctx, t, buf)
					releaseDownloadWorkerBuf(buf)
					if rawPool != nil {
						rawPool.Release(int64(bufAllocSize))
					}
					if dlRawPool != nil {
						dlRawPool.Release(int64(bufAllocSize))
					}
					if err != nil {
						firstErr.StoreIfNil(err)
						return
					}
					downloadedChunks.Add(1)
					if t.isChunkedPart {
						if t.encoding == ChunkEncodingZstd {
							compressedChunks.Add(1)
						} else {
							rawChunks.Add(1)
						}
					}
					if t.expectedLen > 0 {
						stageRes.AccountWritten(t.expectedLen)
					}
					downloadedWireBytes.Add(wireBytes)
				}
			}()
		}
		wg.Wait()
		chunkTransferDur = time.Since(chunkTransferStart)
	}

	if closeErr := closeOpenFiles(); closeErr != nil && firstErr.Load() == nil {
		firstErr.StoreIfNil(closeErr)
	}
	if errVal := firstErr.Load(); errVal != nil {
		return TransferStats{}, errVal
	}

	marker := stagedMarker{
		ContentUID:    contentUID,
		ContainerName: containerName,
		Bucket:        c.Bucket,
		TotalBytes:    idx.TotalBytes,
		TotalFiles:    len(idx.Files),
		StagedAt:      time.Now().UTC(),
	}
	markerBytes, mErr := json.Marshal(marker)
	if mErr != nil {
		return TransferStats{}, fmt.Errorf("marshal staged marker: %w", mErr)
	}
	tmpMarkerName := stagedMarkerFileName + ".tmp"
	if wErr := stageRoot.WriteFile(tmpMarkerName, markerBytes, 0o600); wErr != nil {
		return TransferStats{}, fmt.Errorf("write staged marker: %w", wErr)
	}
	if rErr := stageRoot.Rename(tmpMarkerName, stagedMarkerFileName); rErr != nil {
		return TransferStats{}, fmt.Errorf("commit staged marker: %w", rErr)
	}
	_ = stageRoot.Remove(invalidatedMarkerFileName)
	downloadSucceeded = true

	dur := time.Since(start)
	netDur := indexFetchDur + chunkTransferDur
	reusedCount := int(tailedReusedCount.Load())
	reusedBytes := tailedReusedBytes.Load()
	downloadedBytes := max(int64(0), idx.TotalBytes-reusedBytes-zeroBytesElided)
	mbps := float64(downloadedBytes) / (1024 * 1024) / max(dur.Seconds(), 0.001)
	var netMBps float64
	if downloadedBytes > 0 {
		netMBps = float64(downloadedBytes) / (1024 * 1024) / max(netDur.Seconds(), 0.001)
	}
	stats := TransferStats{
		TotalBytes:            idx.TotalBytes,
		StoredBytes:           downloadedWireBytes.Load(),
		TotalFiles:            len(idx.Files),
		TotalChunks:           int(downloadedChunks.Load()),
		ZeroChunksElided:      zeroChunksElided,
		CompressedChunks:      int(compressedChunks.Load()),
		RawChunks:             int(rawChunks.Load()),
		TailedChunksReused:    reusedCount,
		TailedBytesReused:     reusedBytes,
		MmapUsed:              false,
		SpilloverUsed:         spilloverUsed,
		Interleaved:           true,
		CRC32CVerified:        true,
		Duration:              dur,
		PromotionWaitDuration: promoWait,
		ThroughputMBps:        mbps,
		NetDownloadMBps:       netMBps,
	}
	log.Info("Parallel GCS snapshot download complete",
		"bucket", c.Bucket,
		"contentUID", contentUID,
		"files", stats.TotalFiles,
		"downloaded_chunks", stats.TotalChunks,
		"zero_chunks_elided", stats.ZeroChunksElided,
		"compressed_chunks", stats.CompressedChunks,
		"raw_chunks", stats.RawChunks,
		"tailed_chunks_reused", stats.TailedChunksReused,
		"tailed_mib_reused", fmt.Sprintf("%.1f", float64(stats.TailedBytesReused)/(1024*1024)),
		"mmap_used", stats.MmapUsed,
		"spillover_used", stats.SpilloverUsed,
		"interleaved", stats.Interleaved,
		"crc32c_verified", stats.CRC32CVerified,
		"workers", workers,
		"total_snapshot_bytes", stats.TotalBytes,
		"downloaded_logical_bytes", downloadedBytes,
		"downloaded_wire_bytes", stats.StoredBytes,
		"promotion_wait", stats.PromotionWaitDuration.Round(time.Millisecond).String(),
		"duration", stats.Duration.Round(time.Millisecond).String(),
		"throughput_mb_s", fmt.Sprintf("%.1f", stats.ThroughputMBps),
		"net_download_mb_s", fmt.Sprintf("%.1f", stats.NetDownloadMBps),
	)
	metrics.Default().ObserveRestoreTransfer(downloadedBytes, stats.ThroughputMBps)
	c.logHostTransferTelemetry(log, "download_finish", contentUID)
	return stats, nil
}

func (c *Client) downloadSliceWithRetry(ctx context.Context, t downloadTask, buf []byte) (int64, error) {
	var wireBytes int64
	err := c.doWithGCSRetry(ctx, "download", t.objectName, func(_ int) error {
		n, attemptErr := c.downloadSliceOnce(ctx, t, buf)
		if attemptErr != nil {
			return attemptErr
		}
		wireBytes = n
		return nil
	})
	if err != nil {
		return 0, err
	}
	return wireBytes, nil
}

func (c *Client) downloadSliceOnce(ctx context.Context, t downloadTask, buf []byte) (int64, error) {
	if c.IsS3() {
		return c.downloadSliceS3Once(ctx, t, buf)
	}
	if c.shouldUseGCSXML() {
		return c.downloadSliceGCSXMLOnce(ctx, t, buf)
	}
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
	u := fmt.Sprintf("%s/storage/v1/b/%s/o/%s?alt=media",
		c.baseURL(), url.PathEscape(c.Bucket), url.PathEscape(t.objectName))
	req, err := http.NewRequestWithContext(attemptCtx, http.MethodGet, u, nil)
	if err != nil {
		return 0, err
	}
	req.Header.Set("Authorization", "Bearer "+tok)

	resp, err := c.pickHTTPClient().Do(req)
	if err != nil {
		err = watchdog.NormalizeError(err)
		metrics.Default().RecordGCSRequest("download", metrics.StatusClassFromHTTP(0, err))
		return 0, err
	}
	defer resp.Body.Close()
	watchdog.Touch()

	if resp.StatusCode != http.StatusOK {
		metrics.Default().RecordGCSRequest("download", metrics.StatusClassFromHTTP(resp.StatusCode, nil))
		body, _ := io.ReadAll(io.LimitReader(&progressReader{r: resp.Body, watchdog: watchdog}, 1024))
		if c.effectiveGCSProtocol() == GCSProtocolAuto && isZonalOrRapidStorageJSONRejection(resp.StatusCode, string(body)) {
			c.markBucketUsesGCSXML()
			return c.downloadSliceGCSXMLOnce(ctx, t, buf)
		}
		ra, hasRA := parseRetryAfterHeader(resp.Header.Get("Retry-After"))
		return 0, &gcsHTTPStatusError{
			Op:         "download",
			ObjectName: t.objectName,
			StatusCode: resp.StatusCode,
			Body:       string(body),
			RetryAfter: ra,
			HasRetry:   hasRA,
		}
	}
	return c.streamDownloadResponseToTask(resp, watchdog, t, buf)
}

func (c *Client) downloadBytesWithRetry(ctx context.Context, objectName string) ([]byte, error) {
	data, notFound, err := c.downloadOptionalBytesWithRetry(ctx, objectName)
	if err != nil {
		return nil, err
	}
	if notFound {
		return nil, &gcsHTTPStatusError{
			Backend:    c.storageLabel(),
			Op:         "download",
			ObjectName: objectName,
			StatusCode: http.StatusNotFound,
		}
	}
	return data, nil
}

// Abort terminates an in-progress pipelined upload session without writing gcs-index.json
// so a failed or interrupted checkpoint is never marked committed in GCS.
func (s *PipelinedUploadSession) Abort() {
	s.aborted.Store(true)
	s.abortOnce.Do(func() {
		close(s.abortCh)
		if s.sessionCancel != nil {
			s.sessionCancel()
		}
	})
	if s.pageSrv != nil {
		s.pageSrv.closeListenerAndAllConns()
	} else if s.pageServerLn != nil {
		_ = s.pageServerLn.Close()
	}
	s.stopProgressTicker()
	s.stopSidecar()
	if s.sidecarStarted.Load() {
		<-s.sidecarDoneCh
	}
	s.stopScanOnce.Do(func() {
		close(s.stopScanCh)
	})
	<-s.scanDoneCh
	s.closeUploadTaskChannels()
	s.workerWG.Wait()
	s.inProgWG.Wait()
	s.finishLargeTransfer(0)
}

var downloadWorkerBufPool sync.Pool

func acquireDownloadWorkerBuf(size int) []byte {
	if size <= 0 {
		size = downloadWriteBlockSize
	}
	if v := downloadWorkerBufPool.Get(); v != nil {
		b := *(v.(*[]byte))
		if cap(b) >= size {
			return b[:size]
		}
	}
	return make([]byte, size)
}

func releaseDownloadWorkerBuf(b []byte) {
	if cap(b) == 0 || cap(b) > downloadWorkerBufSize {
		return
	}
	b = b[:0]
	downloadWorkerBufPool.Put(&b)
}

func verifyFileRangeDigest(f *os.File, offset, length int64, expCRC uint32, hasCRC bool, expSHA string) bool {
	if f == nil || length < 0 {
		return false
	}
	st, err := f.Stat()
	if err != nil || st.Size() < offset+length {
		return false
	}
	if !hasCRC && expSHA == "" {
		return true
	}
	buf := acquireDownloadWorkerBuf(min(int(max(length, int64(4096))), downloadWriteBlockSize))
	defer releaseDownloadWorkerBuf(buf)

	crcH := crc32.New(castagnoliTable)
	var shaH hash.Hash
	if expSHA != "" {
		shaH = sha256.New()
	}
	sr := io.NewSectionReader(f, offset, length)
	for {
		n, rErr := sr.Read(buf)
		if n > 0 {
			if hasCRC {
				_, _ = crcH.Write(buf[:n])
			}
			if shaH != nil {
				_, _ = shaH.Write(buf[:n])
			}
		}
		if rErr == io.EOF {
			break
		}
		if rErr != nil {
			return false
		}
	}
	if hasCRC && crcH.Sum32() != expCRC {
		return false
	}
	if shaH != nil && !strings.EqualFold(hex.EncodeToString(shaH.Sum(nil)), expSHA) {
		return false
	}
	return true
}

// WorkloadState persists logical workload checkpoint state in GCS under
// <Prefix>/workloads/<LogicalKey>/state.json so MultiKueue or cross-cluster
// failovers can discover and restore the latest committed checkpoint on a
// replacement worker cluster after an eviction or regional Spot stockout.
type WorkloadState struct {
	LogicalKey                string            `json:"logicalKey"`
	Namespace                 string            `json:"namespace,omitempty"`
	WorkloadKind              string            `json:"workloadKind,omitempty"`
	WorkloadName              string            `json:"workloadName,omitempty"`
	HibernautUID              string            `json:"hibernautUid,omitempty"`
	OwnerUID                  string            `json:"ownerUid,omitempty"`
	ContainerName             string            `json:"containerName,omitempty"`
	PrebuiltWorkloadName      string            `json:"prebuiltWorkloadName,omitempty"`
	ExplicitWorkloadKey       bool              `json:"explicitWorkloadKey,omitempty"`
	SpecFingerprint           string            `json:"specFingerprint,omitempty"`
	LastSnapshotID            string            `json:"lastSnapshotID"`
	SnapshotBucket            string            `json:"snapshotBucket,omitempty"`
	LastSnapshotCreatedAt     string            `json:"lastSnapshotCreatedAt,omitempty"`
	PreviousSnapshotID        string            `json:"previousSnapshotID,omitempty"`
	PreviousSnapshotBucket    string            `json:"previousSnapshotBucket,omitempty"`
	PreviousSnapshotCreatedAt string            `json:"previousSnapshotCreatedAt,omitempty"`
	ActiveRestoreSnapshotID   string            `json:"activeRestoreSnapshotID,omitempty"`
	Phase                     string            `json:"phase,omitempty"`
	PreemptionCount           int64             `json:"preemptionCount,omitempty"`
	ColdRestartCount          int64             `json:"coldRestartCount,omitempty"`
	FallbackPolicy            string            `json:"fallbackPolicy,omitempty"`
	SourceCluster             string            `json:"sourceCluster,omitempty"`
	UpdatedAt                 time.Time         `json:"updatedAt"`
	HMACKeyID                 string            `json:"hmacKeyId,omitempty"`
	HMACSHA256                string            `json:"hmacSha256,omitempty"`
	Ext                       *WorkloadStateExt `json:"ext,omitempty"`
	HMACV2                    string            `json:"hmacV2,omitempty"`

	// V1Verified and V2Verified are populated during verification and never serialized.
	V1Verified bool `json:"-"`
	V2Verified bool `json:"-"`

	rawHasExt     bool
	rawHasHMACV2  bool
	rawExtInvalid bool
}

const (
	// WorkloadStateExtVersion is the supported version of WorkloadState.Ext.
	// Future schema revisions use sibling fields (for example extV3/hmacV3).
	WorkloadStateExtVersion = 2
	// WorkloadStateHMACV2Domain is the domain-separation prefix for WorkloadState.HMACV2.
	WorkloadStateHMACV2Domain = "hibernaut/workload-state/v2\n"
	// MaxWorkloadStateSlots bounds WorkloadStateExt.Slots to [newest, previous].
	MaxWorkloadStateSlots = 2
	// MaxLocalRestoreAttemptsPerSnapshot is the default per-cluster charged restore attempt cap.
	MaxLocalRestoreAttemptsPerSnapshot int64 = 2
	// MaxGlobalRestoreAttemptsPerSnapshot is the global charged restore attempt cap across rehydrations.
	MaxGlobalRestoreAttemptsPerSnapshot int64 = 6
	// MaxGlobalRestoreInterruptionsPerSnapshot is the global exempt restore interruption cap
	// across rehydrations; the 7th and subsequent interruptions charge restoreAttempts up to
	// MaxGlobalRestoreAttemptsPerSnapshot instead of marking the snapshot exhausted directly.
	MaxGlobalRestoreInterruptionsPerSnapshot int64 = 6
	// WorkloadStateReasonSecurityFingerprintMismatch matches
	// workload.EventReasonSecurityFingerprintMismatch and marks a snapshot globally
	// exhausted, preserving it against stale-epoch merges until a healthy restore
	// explicitly clears that snapshot's slot via BumpResetEpoch.
	WorkloadStateReasonSecurityFingerprintMismatch = "SecurityFingerprintMismatch"
	maxWorkloadStateSlotReasonBytes                = 256
)

// WorkloadStateSlot tracks per-snapshot restore attempt accounting keyed by (SnapshotID, Bucket).
type WorkloadStateSlot struct {
	SnapshotID            string `json:"snapshotID"`
	Bucket                string `json:"bucket,omitempty"`
	Attempts              int64  `json:"attempts,omitempty"`
	Interruptions         int64  `json:"interruptions,omitempty"`
	PostRestoreCrashCount int64  `json:"postRestoreCrashCount,omitempty"`
	Exhausted             bool   `json:"exhausted,omitempty"`
	Reason                string `json:"reason,omitempty"`
}

// WorkloadStateExt carries the optional v2 extension signed by WorkloadState.HMACV2
// while keeping all v1 fields and HMACSHA256 byte-identical for v0.2.2 compatibility.
type WorkloadStateExt struct {
	V              int                 `json:"v"`
	TemplateHashV2 string              `json:"templateHashV2,omitempty"`
	ResetEpoch     uint64              `json:"resetEpoch,omitempty"`
	Slots          []WorkloadStateSlot `json:"slots,omitempty"`
}

// Clone returns a deep copy of e.
func (e *WorkloadStateExt) Clone() *WorkloadStateExt {
	if e == nil {
		return nil
	}
	cp := *e
	if len(e.Slots) > 0 {
		cp.Slots = append([]WorkloadStateSlot(nil), e.Slots...)
	} else {
		cp.Slots = nil
	}
	return &cp
}

// FindSlot returns the slot matching (snapshotID, bucket), if present.
func (e *WorkloadStateExt) FindSlot(snapshotID, bucket string) (WorkloadStateSlot, bool) {
	if e == nil {
		return WorkloadStateSlot{}, false
	}
	id := strings.TrimSpace(snapshotID)
	bkt := strings.TrimSpace(bucket)
	if id == "" {
		return WorkloadStateSlot{}, false
	}
	for _, s := range e.Slots {
		if strings.TrimSpace(s.SnapshotID) == id && strings.TrimSpace(s.Bucket) == bkt {
			return s, true
		}
	}
	return WorkloadStateSlot{}, false
}

// WorkloadStateSaveOptions controls CAS merge behavior in SaveWorkloadStateWithOptions.
type WorkloadStateSaveOptions struct {
	ExcludedSnapshotIDs []string
	// NewSnapshotCommit indicates a freshly captured LastSnapshotID commit. It bumps
	// ResetEpoch when LastSnapshotID changes and permits replacing a corrupt prior
	// state.json under RequireSignedManifests.
	NewSnapshotCommit bool
	// BumpResetEpoch bumps ResetEpoch and clears counters on ResetSnapshotID (used
	// exclusively after the >= 60s healthy post-restore window, never immediately on Resumed).
	BumpResetEpoch      bool
	ResetSnapshotID     string
	ResetSnapshotBucket string
	// ExpectedResetEpoch, when non-nil under BumpResetEpoch, requires the
	// CAS-current state to exist and carry this exact ResetEpoch (0 when Ext is
	// nil) on every CAS attempt; otherwise the save is skipped without writing.
	ExpectedResetEpoch *uint64
	// ExpectedResetSlot, when non-nil under BumpResetEpoch, caps the allowed
	// slot charges on (ResetSnapshotID, ResetSnapshotBucket) on every CAS
	// attempt so a delayed healthy reset never wipes a newer attempt,
	// interruption, post-restore crash, or exhaustion charge. UpdatedAt is
	// intentionally never compared because controller syncs refresh it.
	ExpectedResetSlot *WorkloadStateSlot
	// ResetSkipped, when non-nil, is set to true when SaveWorkloadStateWithOptions
	// skips a BumpResetEpoch write because the CAS-current state no longer
	// satisfied the healthy-reset guard (returning existing, nil).
	ResetSkipped *bool
	// InheritResetEpoch lets a writer with no known ResetEpoch (Ext.ResetEpoch == 0)
	// merge into the existing object's current ResetEpoch instead of being dropped.
	InheritResetEpoch bool
	// OnlyIfExists skips writing when no prior state.json exists in storage.
	OnlyIfExists bool
	// SecuritySlotOnly merges only surviving Exhausted SecurityFingerprintMismatch
	// slots (plus any ExcludedSnapshotIDs) onto the CAS-current verified state,
	// preserving its identity, phase, and UpdatedAt even at an equal ResetEpoch,
	// except when ExcludedSnapshotIDs clears the existing LastSnapshotID or
	// PreviousSnapshotID (in which case UpdatedAt advances to existing.UpdatedAt
	// plus 1ms if not already strictly newer, preserving pruning order under clock
	// skew). It implies OnlyIfExists, ignores NewSnapshotCommit and BumpResetEpoch,
	// and skips writing when no verified prior exists.
	SecuritySlotOnly bool
	// PreserveExistingSelection flushes a previous-snapshot slot charge when the
	// caller's local LastSnapshotID is empty without blanking or overwriting the
	// stored snapshot selection. It ignores NewSnapshotCommit and BumpResetEpoch
	// and is evaluated after stale-epoch checks.
	PreserveExistingSelection bool
	// VerifyPreviousSnapshotCommitted is consulted on each CAS attempt under
	// PreserveExistingSelection when no state exists, when LastSnapshotID is empty
	// with a matching PreviousSnapshotID (before promoting that snapshot to
	// LastSnapshotID), or when resolving a missing bucket on a matching stored
	// LastSnapshotID or PreviousSnapshotID. When nil, the client calls
	// VerifySnapshotCommitted directly.
	VerifyPreviousSnapshotCommitted func(ctx context.Context, snapshotID, bucket, container string) (resolvedContainer string, resolvedBucket string, ok bool, err error)
}

type canonicalWorkloadStateV2 struct {
	V1        canonicalWorkloadState `json:"v1"`
	UpdatedAt time.Time              `json:"updatedAt"`
	KeyID     string                 `json:"keyId"`
	Ext       WorkloadStateExt       `json:"ext"`
}

type canonicalWorkloadState struct {
	LogicalKey                string `json:"logicalKey"`
	Namespace                 string `json:"namespace,omitempty"`
	WorkloadKind              string `json:"workloadKind,omitempty"`
	WorkloadName              string `json:"workloadName,omitempty"`
	HibernautUID              string `json:"hibernautUid,omitempty"`
	OwnerUID                  string `json:"ownerUid,omitempty"`
	ContainerName             string `json:"containerName,omitempty"`
	PrebuiltWorkloadName      string `json:"prebuiltWorkloadName,omitempty"`
	ExplicitWorkloadKey       bool   `json:"explicitWorkloadKey,omitempty"`
	SpecFingerprint           string `json:"specFingerprint,omitempty"`
	LastSnapshotID            string `json:"lastSnapshotID"`
	SnapshotBucket            string `json:"snapshotBucket,omitempty"`
	LastSnapshotCreatedAt     string `json:"lastSnapshotCreatedAt,omitempty"`
	PreviousSnapshotID        string `json:"previousSnapshotID,omitempty"`
	PreviousSnapshotBucket    string `json:"previousSnapshotBucket,omitempty"`
	PreviousSnapshotCreatedAt string `json:"previousSnapshotCreatedAt,omitempty"`
	ActiveRestoreSnapshotID   string `json:"activeRestoreSnapshotID,omitempty"`
	Phase                     string `json:"phase,omitempty"`
	PreemptionCount           int64  `json:"preemptionCount,omitempty"`
	ColdRestartCount          int64  `json:"coldRestartCount,omitempty"`
	FallbackPolicy            string `json:"fallbackPolicy,omitempty"`
	SourceCluster             string `json:"sourceCluster,omitempty"`
}
