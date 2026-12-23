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
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"os"
	"path/filepath"
	"runtime"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"golang.org/x/sys/unix"

	"github.com/gke-labs/hibernaut/pkg/metrics"
)

func defaultNodeCompressionSlots() int {
	return min(32, max(8, runtime.NumCPU()))
}

func sharedNodeCompSem() chan struct{} {
	sharedCompMu.Lock()
	defer sharedCompMu.Unlock()
	if sharedNodeCompSemCh == nil {
		sharedNodeCompSemCh = make(chan struct{}, defaultNodeCompressionSlots())
	}
	return sharedNodeCompSemCh
}

// SetNodeCompressionSlotsForTest overrides the shared process-wide compression slot
// semaphore capacity in unit tests; passing slots <= 0 restores the CPU-bounded default.
func SetNodeCompressionSlotsForTest(slots int) {
	if slots <= 0 {
		slots = defaultNodeCompressionSlots()
	}
	sharedCompMu.Lock()
	sharedNodeCompSemCh = make(chan struct{}, slots)
	sharedCompMu.Unlock()
}

func sharedDefaultCompLimiter(limit int64) *compressedByteLimiter {
	if limit <= 0 {
		return nil
	}
	sharedCompMu.Lock()
	defer sharedCompMu.Unlock()
	if sharedDefaultCompPoolPtr == nil {
		sharedDefaultCompLimit = limit
		sharedDefaultCompPoolPtr = newCompressedByteLimiter(limit)
		return sharedDefaultCompPoolPtr
	}
	sharedDefaultCompLimit = sharedDefaultCompPoolPtr.NarrowLimit(limit)
	return sharedDefaultCompPoolPtr
}

func resetSharedDefaultCompLimiterForTest() {
	sharedCompMu.Lock()
	sharedDefaultCompPoolPtr = nil
	sharedDefaultCompLimit = 0
	sharedCompMu.Unlock()
}

const maxCompressedInflightEnvVar = "GCS_MAX_COMPRESSED_INFLIGHT_MIB"

// parseEnvMaxCompressedInflightBytes parses GCS_MAX_COMPRESSED_INFLIGHT_MIB.
// It returns (bytes, true) only when the env var is an integer in [1, 262144] MiB;
// unset, "0", negative, non-numeric, or out-of-range values return (0, false) so
// they never spuriously narrow an existing node pool.
func parseEnvMaxCompressedInflightBytes() (int64, bool) {
	raw := strings.TrimSpace(os.Getenv(maxCompressedInflightEnvVar))
	if raw == "" {
		return 0, false
	}
	n, err := strconv.ParseInt(raw, 10, 64)
	if err != nil || n < 1 || n > 262144 {
		return 0, false
	}
	return n * 1024 * 1024, true
}

const sharedUploadWorkersEnvVar = "HIBERNAUT_GCS_SHARED_UPLOAD_WORKERS"

// parseSharedUploadWorkerLimit parses HIBERNAUT_GCS_SHARED_UPLOAD_WORKERS.
// Unset, empty, "true", "yes", or "on" (as well as unrecognized or negative
// values) enables the shared node-wide upload worker semaphore sized to
// defaultCap (falling back to DefaultConcurrency when defaultCap <= 0) so
// co-packed captures do not oversubscribe upload connections. Explicit "0",
// "false", "no", or "off" (case-insensitive) disables the shared semaphore
// (returning 0). A positive integer configures that exact node-wide worker cap.
func parseSharedUploadWorkerLimit(raw string, defaultCap int) int {
	fallback := defaultCap
	if fallback <= 0 {
		fallback = DefaultConcurrency
	}
	trimmed := strings.TrimSpace(raw)
	if trimmed == "" {
		return fallback
	}
	if n, err := strconv.Atoi(trimmed); err == nil {
		if n == 0 {
			return 0
		}
		if n < 0 {
			return fallback
		}
		return n
	}
	switch strings.ToLower(trimmed) {
	case "false", "no", "off":
		return 0
	case "true", "yes", "on":
		return fallback
	default:
		return fallback
	}
}

func sharedNodeUploadWorkerSem(sessionConcurrency int) chan struct{} {
	raw := strings.TrimSpace(os.Getenv(sharedUploadWorkersEnvVar))
	if parseSharedUploadWorkerLimit(raw, 1) <= 0 {
		return nil
	}
	sharedUploadWorkerMu.Lock()
	defer sharedUploadWorkerMu.Unlock()
	if sharedNodeUploadWorkerSemCh != nil {
		return sharedNodeUploadWorkerSemCh
	}
	defaultUp, _ := defaultConcurrencyForHost()
	if sessionConcurrency > defaultUp {
		defaultUp = sessionConcurrency
	}
	limit := parseSharedUploadWorkerLimit(raw, defaultUp)
	if limit <= 0 {
		return nil
	}
	sharedNodeUploadWorkerSemCh = make(chan struct{}, limit)
	return sharedNodeUploadWorkerSemCh
}

func resetSharedNodeUploadWorkerSemForTest() {
	sharedUploadWorkerMu.Lock()
	sharedNodeUploadWorkerSemCh = nil
	sharedUploadWorkerMu.Unlock()
}

// DefaultNodeMemoryBudgetForHost returns a host-RAM-scaled default transfer memory budget
// so 1 TiB+ GPU hosts (such as a3-highgpu-8g and g4-standard-384) retain full 16 GiB+ raw
// page-server buffering and disjoint compressed upload headroom.
func DefaultNodeMemoryBudgetForHost() int64 {
	var info unix.Sysinfo_t
	if err := unix.Sysinfo(&info); err != nil {
		return 8 * 1024 * 1024 * 1024
	}
	totalRAM := int64(info.Totalram) * int64(info.Unit)
	switch {
	case totalRAM >= 1024*1024*1024*1024:
		return 50 * 1024 * 1024 * 1024 // 30.0 GiB raw (480 x 64 MiB buffers) + 20.0 GiB comp
	case totalRAM >= 256*1024*1024*1024:
		return 9 * 1024 * 1024 * 1024 // 5.4 GiB raw + 3.6 GiB comp
	default:
		return 5 * 1024 * 1024 * 1024 // 3.0 GiB raw + 2.0 GiB comp
	}
}

// SetNodeMemoryBudgetBytes configures a shared node-wide memory budget across
// all concurrent PipelinedUploadSession and DownloadSnapshot transfers inside the
// hibernaut-agent process so multi-pod GPU nodes never exceed container cgroup memory.max.
// Passing limit <= 0 clears any explicit node-wide override.
func SetNodeMemoryBudgetBytes(limit int64) {
	if limit <= 0 {
		nodeMemoryBudgetBytesVal.Store(0)
		nodeRawMemoryPoolPtr.Store(nil)
		nodeDlRawMemoryPoolPtr.Store(nil)
		nodeCompMemoryPoolPtr.Store(nil)
		return
	}
	nodeMemoryBudgetBytesVal.Store(limit)
	rawBudget := max(int64(DefaultChunkSize*4), (limit*6)/10)
	dlRawBudget := max(int64(DefaultChunkSize), rawBudget/2)
	compBudget := max(int64(DefaultChunkSize*2), limit-rawBudget)
	nodeRawMemoryPoolPtr.Store(newCompressedByteLimiter(rawBudget))
	nodeDlRawMemoryPoolPtr.Store(newCompressedByteLimiter(dlRawBudget))
	nodeCompMemoryPoolPtr.Store(newCompressedByteLimiter(compBudget))
}

// NodeMemoryBudgetBytes returns the configured shared node-wide transfer memory budget.
func NodeMemoryBudgetBytes() int64 {
	return nodeMemoryBudgetBytesVal.Load()
}

func nodeRawTransferBudgetBytes() int64 {
	if p := nodeRawMemoryPoolPtr.Load(); p != nil {
		return p.LimitBytes()
	}
	return 0
}

func activeNodeRawPool() *compressedByteLimiter {
	return nodeRawMemoryPoolPtr.Load()
}

func activeNodeDownloadRawPool() *compressedByteLimiter {
	return nodeDlRawMemoryPoolPtr.Load()
}

func activeNodeCompPool() *compressedByteLimiter {
	return nodeCompMemoryPoolPtr.Load()
}

// ActiveNodeUploaderReserveMiB returns the active node-wide compressed upload pool
// capacity in MiB (or GCS_MAX_COMPRESSED_INFLIGHT_MIB when configured narrower, or
// the host default compressed in-flight limit when SetNodeMemoryBudgetBytes is unset).
func ActiveNodeUploaderReserveMiB() uint64 {
	const mib = int64(1024 * 1024)
	var limitBytes int64
	hasPool := false
	if pool := activeNodeCompPool(); pool != nil {
		limitBytes = pool.LimitBytes()
		hasPool = limitBytes > 0
	}
	if envBytes, ok := parseEnvMaxCompressedInflightBytes(); ok {
		if !hasPool || envBytes < limitBytes {
			limitBytes = envBytes
		}
	}
	if limitBytes <= 0 {
		limitBytes = defaultMaxCompressedInflightBytesForHost()
	}
	if limitBytes <= 0 {
		return 0
	}
	return max(uint64(1), uint64(limitBytes/mib))
}

// StagingHeadroomError is returned when a staging filesystem or host MemAvailable
// lacks sufficient headroom for a requested staging reservation.
type StagingHeadroomError struct {
	BasePath    string
	Kind        string
	Needed      int64
	Reserve     int64
	Available   int64
	Shortfall   int64
	VolumeTotal int64
	IsTmpfs     bool
	msg         string
}

func (e *StagingHeadroomError) Error() string {
	if e == nil {
		return ""
	}
	return e.msg
}

// StagingReservation tracks unwritten bytes reserved on a staging filesystem (and host
// RAM when backed by tmpfs) across concurrent multi-pod captures and restores.
type StagingReservation struct {
	key       stagingFSKey
	hasFS     bool
	isTmpfs   bool
	mu        sync.Mutex
	remaining int64
}

// AccountWritten subtracts newly materialized bytes from the unwritten reservation so
// subsequent Statfs/MemAvailable checks do not double-count written bytes + unwritten reserve.
func (r *StagingReservation) AccountWritten(delta int64) {
	if r == nil || delta <= 0 {
		return
	}
	r.mu.Lock()
	actual := min(delta, r.remaining)
	r.remaining -= actual
	r.mu.Unlock()
	if actual <= 0 {
		return
	}
	stagingReserveMu.Lock()
	if r.hasFS {
		cur := stagingUnwrittenByFS[r.key] - actual
		if cur <= 0 {
			delete(stagingUnwrittenByFS, r.key)
		} else {
			stagingUnwrittenByFS[r.key] = cur
		}
	}
	if r.isTmpfs {
		stagingTmpfsReserved = max(int64(0), stagingTmpfsReserved-actual)
	}
	stagingReserveMu.Unlock()
}

// Release releases any remaining unwritten staging reservation idempotently.
func (r *StagingReservation) Release() {
	if r == nil {
		return
	}
	r.mu.Lock()
	rem := r.remaining
	r.remaining = 0
	r.mu.Unlock()
	if rem <= 0 {
		return
	}
	stagingReserveMu.Lock()
	if r.hasFS {
		cur := stagingUnwrittenByFS[r.key] - rem
		if cur <= 0 {
			delete(stagingUnwrittenByFS, r.key)
		} else {
			stagingUnwrittenByFS[r.key] = cur
		}
	}
	if r.isTmpfs {
		stagingTmpfsReserved = max(int64(0), stagingTmpfsReserved-rem)
	}
	stagingReserveMu.Unlock()
}

func evaluateAndMaybeReserveStaging(basePath, procMeminfoPath string, requiredBytes int64, isBackground, reserve, enforceNodefsFloor bool) (*StagingReservation, error) {
	if requiredBytes < 0 {
		requiredBytes = 0
	}
	st, statTarget, hasStatfs := statStagingTarget(basePath)
	isTmpfs := hasStatfs && st.Type == unix.TMPFS_MAGIC
	var fsKey stagingFSKey
	if hasStatfs {
		if st.Fsid.Val != [2]int32{0, 0} {
			fsKey = stagingFSKey{fsid: st.Fsid}
		} else {
			fsKey = stagingFSKey{statPath: statTarget}
		}
	}

	var bootSt unix.Statfs_t
	var bootKey stagingFSKey
	hasDistinctBootNodefs := false
	if enforceNodefsFloor && strings.TrimSpace(bootNodefsPath) != "" {
		if _, statErr := os.Stat(bootNodefsPath); statErr == nil {
			if bst, bTarget, bOK := statStagingTarget(bootNodefsPath); bOK {
				var bk stagingFSKey
				if bst.Fsid.Val != [2]int32{0, 0} {
					bk = stagingFSKey{fsid: bst.Fsid}
				} else {
					bk = stagingFSKey{statPath: bTarget}
				}
				if !hasStatfs || bk != fsKey {
					bootSt = bst
					bootKey = bk
					hasDistinctBootNodefs = true
				}
			}
		}
	}

	stagingReserveMu.Lock()
	defer stagingReserveMu.Unlock()

	var totalFS int64
	if hasStatfs && st.Blocks > 0 && st.Bsize > 0 {
		totalFS = int64(st.Blocks) * int64(st.Bsize)
		availFS := max(int64(0), int64(st.Bavail)*int64(st.Bsize)-stagingUnwrittenByFS[fsKey])
		var fsReserve int64
		if enforceNodefsFloor {
			// Enforce a strict >= 20% free-space floor on /ephemeral-staging / boot nodefs
			// before allowing restore spillover so Hibernaut never triggers kubelet DiskPressure eviction.
			fsReserve = (totalFS + 4) / 5
			if !isTmpfs {
				fsReserve = max(fsReserve, min(int64(16*1024*1024*1024), totalFS/5))
			}
		} else if isTmpfs {
			if isBackground {
				fsReserve = min(int64(4*1024*1024*1024), totalFS/10)
			}
		} else {
			// (b): Reserve max(16 GiB, 20% of non-tmpfs filesystem) to prevent
			// kubelet nodefs/imagefs DiskPressure evictions without double-penalizing tmpfs.
			fsReserve = max(int64(16*1024*1024*1024), (totalFS+4)/5)
		}
		if requiredBytes+fsReserve > availFS {
			needed := requiredBytes + fsReserve
			return nil, &StagingHeadroomError{
				BasePath:    basePath,
				Kind:        "filesystem",
				Needed:      needed,
				Reserve:     fsReserve,
				Available:   availFS,
				Shortfall:   needed - availFS,
				VolumeTotal: totalFS,
				IsTmpfs:     isTmpfs,
				msg: fmt.Sprintf("insufficient staging filesystem space on %s: need %d bytes (+ %d 20%% floor/reserve), available %d bytes",
					basePath, requiredBytes, fsReserve, availFS),
			}
		}
	}
	if hasDistinctBootNodefs && bootSt.Blocks > 0 && bootSt.Bsize > 0 {
		bootTotal := int64(bootSt.Blocks) * int64(bootSt.Bsize)
		bootAvail := max(int64(0), int64(bootSt.Bavail)*int64(bootSt.Bsize)-stagingUnwrittenByFS[bootKey])
		bootFloor := (bootTotal + 4) / 5
		if bootAvail < bootFloor {
			return nil, fmt.Errorf("boot nodefs %s below 20%% free-space floor: available %d bytes < %d bytes floor",
				bootNodefsPath, bootAvail, bootFloor)
		}
	}

	chargeTmpfsRAM := isTmpfs && !enforceNodefsFloor
	hasExplicitMeminfo := !enforceNodefsFloor && strings.TrimSpace(procMeminfoPath) != ""
	if chargeTmpfsRAM || hasExplicitMeminfo {
		if memTotal, memAvailRaw, ok := readHostMeminfo(procMeminfoPath); ok && memTotal > 0 {
			memAvail := max(int64(0), memAvailRaw-stagingTmpfsReserved)
			var ramReserve int64
			if isBackground {
				ramReserve = min(int64(16*1024*1024*1024), memTotal/8)
			} else {
				ramReserve = min(int64(4*1024*1024*1024), memTotal/20)
			}
			volTotal := totalFS
			if volTotal <= 0 {
				volTotal = memTotal
			}
			if chargeTmpfsRAM {
				if requiredBytes+ramReserve > memAvail {
					needed := requiredBytes + ramReserve
					return nil, &StagingHeadroomError{
						BasePath:    basePath,
						Kind:        "memavailable",
						Needed:      needed,
						Reserve:     ramReserve,
						Available:   memAvail,
						Shortfall:   needed - memAvail,
						VolumeTotal: volTotal,
						IsTmpfs:     isTmpfs,
						msg: fmt.Sprintf("insufficient host MemAvailable for tmpfs staging on %s: need %d bytes (+ %d reserve), MemAvailable %d bytes",
							basePath, requiredBytes, ramReserve, memAvail),
					}
				}
			} else if memAvail < ramReserve {
				return nil, &StagingHeadroomError{
					BasePath:    basePath,
					Kind:        "memavailable",
					Needed:      ramReserve,
					Reserve:     ramReserve,
					Available:   memAvail,
					Shortfall:   ramReserve - memAvail,
					VolumeTotal: volTotal,
					IsTmpfs:     isTmpfs,
					msg: fmt.Sprintf("insufficient host MemAvailable for disk-backed staging on %s: need %d reserve bytes, MemAvailable %d bytes",
						basePath, ramReserve, memAvail),
				}
			}
		}
	}

	if !reserve || requiredBytes <= 0 {
		return &StagingReservation{}, nil
	}
	res := &StagingReservation{
		key:       fsKey,
		hasFS:     hasStatfs,
		isTmpfs:   chargeTmpfsRAM,
		remaining: requiredBytes,
	}
	if hasStatfs {
		stagingUnwrittenByFS[fsKey] += requiredBytes
	}
	if chargeTmpfsRAM {
		stagingTmpfsReserved += requiredBytes
	}
	return res, nil
}

// ReserveStagingBytes atomically checks staging filesystem and MemAvailable headroom
// (accounting for concurrent in-flight unwritten reservations) and records a reservation.
func ReserveStagingBytes(basePath, procMeminfoPath string, requiredBytes int64, isBackground bool) (*StagingReservation, error) {
	return evaluateAndMaybeReserveStaging(basePath, procMeminfoPath, requiredBytes, isBackground, true, false)
}

// ReserveEphemeralSpilloverBytes atomically reserves restore spillover space on ephBase while
// enforcing a >= 20% free-space floor on boot nodefs / ephemeral storage.
func ReserveEphemeralSpilloverBytes(ephBase string, requiredBytes int64) (*StagingReservation, error) {
	return evaluateAndMaybeReserveStaging(ephBase, "", requiredBytes, false, true, true)
}

// CheckStagingHeadroom verifies that basePath has enough filesystem free capacity (and,
// when basePath is backed by tmpfs or procMeminfoPath is explicitly provided, enough host
// MemAvailable headroom) to stage requiredBytes without triggering ENOSPC, host OOM, or
// MAP_SHARED SIGBUS faults. Background pre-staging uses a larger reserve so Pending pods
// never starve running workloads on the same node.
func CheckStagingHeadroom(basePath, procMeminfoPath string, requiredBytes int64, isBackground bool) error {
	_, err := evaluateAndMaybeReserveStaging(basePath, procMeminfoPath, requiredBytes, isBackground, false, false)
	return err
}

var statfsStagingFn = unix.Statfs

func statStagingTarget(basePath string) (unix.Statfs_t, string, bool) {
	statTarget := filepath.Clean(strings.TrimSpace(basePath))
	for statTarget != "/" && statTarget != "." && statTarget != "" {
		if _, err := os.Stat(statTarget); err == nil {
			break
		}
		statTarget = filepath.Dir(statTarget)
	}
	var st unix.Statfs_t
	if statTarget == "" {
		return st, "", false
	}
	if err := statfsStagingFn(statTarget, &st); err != nil || st.Blocks == 0 || st.Bsize <= 0 {
		return st, statTarget, false
	}
	return st, statTarget, true
}

// IsTmpfsPath reports whether basePath (or its nearest existing ancestor) resides on tmpfs.
func IsTmpfsPath(basePath string) bool {
	st, _, ok := statStagingTarget(basePath)
	return ok && st.Type == unix.TMPFS_MAGIC
}

// ReservedUnwrittenStagingBytes returns the active unwritten staging reservation bytes
// recorded on basePath's filesystem across concurrent multi-pod operations.
func ReservedUnwrittenStagingBytes(basePath string) int64 {
	st, statTarget, ok := statStagingTarget(basePath)
	if !ok {
		return 0
	}
	var fsKey stagingFSKey
	if st.Fsid.Val != [2]int32{0, 0} {
		fsKey = stagingFSKey{fsid: st.Fsid}
	} else {
		fsKey = stagingFSKey{statPath: statTarget}
	}
	stagingReserveMu.Lock()
	defer stagingReserveMu.Unlock()
	return stagingUnwrittenByFS[fsKey]
}

// ReservedUnwrittenTmpfsBytes returns the active unwritten tmpfs RAM reservation bytes.
func ReservedUnwrittenTmpfsBytes() int64 {
	stagingReserveMu.Lock()
	defer stagingReserveMu.Unlock()
	return stagingTmpfsReserved
}

func (c *Client) baseURL() string {
	if c != nil && strings.TrimSpace(c.BaseURL) != "" {
		return strings.TrimRight(strings.TrimSpace(c.BaseURL), "/")
	}
	return defaultGCSBaseURL
}

func (c *Client) tokenState() *tokenState {
	if st := c.tokenPtr.Load(); st != nil {
		return st
	}
	fresh := &tokenState{}
	if c.tokenPtr.CompareAndSwap(nil, fresh) {
		return fresh
	}
	return c.tokenPtr.Load()
}

func (c *Client) liveTailRegistry() *liveTailRegistry {
	if reg := c.tailReg.Load(); reg != nil {
		return reg
	}
	fresh := newLiveTailRegistry()
	if c.tailReg.CompareAndSwap(nil, fresh) {
		return fresh
	}
	return c.tailReg.Load()
}

func (c *Client) pickHTTPClient() *http.Client {
	if len(c.httpClients) > 0 && (c.httpClient == nil || c.httpClient == c.httpClients[0]) {
		idx := c.nextClientIdx.Add(1) - 1
		return c.httpClients[idx%uint64(len(c.httpClients))]
	}
	if c.httpClient != nil {
		return c.httpClient
	}
	return http.DefaultClient
}

func (c *Client) transportClients() []*http.Client {
	if c == nil {
		return nil
	}
	if len(c.httpClients) > 0 && (c.httpClient == nil || c.httpClient == c.httpClients[0]) {
		return c.httpClients
	}
	if c.httpClient != nil {
		return []*http.Client{c.httpClient}
	}
	return []*http.Client{http.DefaultClient}
}

func (c *Client) hasValidCachedAccessToken() bool {
	if c == nil {
		return false
	}
	ts := c.tokenState()
	ts.mu.RLock()
	defer ts.mu.RUnlock()
	return ts.cachedToken != "" && time.Now().Before(ts.tokenExpiry)
}

func (c *Client) prewarmProbeURL() string {
	base := c.baseURL()
	bucket := strings.TrimSpace(c.Bucket)
	if bucket == "" {
		return base + "/storage/v1/b?maxResults=1&fields=kind"
	}
	prefix := c.snapshotRootPrefix()
	if prefix != "" {
		prefix += "/"
	}
	return fmt.Sprintf("%s/storage/v1/b/%s/o?prefix=%s&maxResults=1&fields=kind",
		base, url.PathEscape(bucket), url.QueryEscape(prefix))
}

func (c *Client) prewarmShardOnce(ctx context.Context, hc *http.Client, u, tok string) error {
	return c.prewarmShardBarrierOnce(ctx, hc, u, tok, nil, nil)
}

func (c *Client) prewarmShardBarrierOnce(
	ctx context.Context,
	hc *http.Client,
	u, tok string,
	onHeaders func(),
	drainGate <-chan struct{},
) error {
	watchdog := newStallWatchdog(ctx, c.effectiveDownloadStallTimeout())
	defer watchdog.Stop()
	attemptCtx := watchdog.Context()

	req, err := http.NewRequestWithContext(attemptCtx, http.MethodGet, u, nil)
	if err != nil {
		if onHeaders != nil {
			onHeaders()
		}
		return err
	}
	req.Header.Set("Authorization", "Bearer "+tok)

	resp, doErr := hc.Do(req)
	if onHeaders != nil {
		onHeaders()
	}
	if doErr != nil {
		doErr = watchdog.NormalizeError(doErr)
		metrics.Default().RecordGCSRequest("prewarm", metrics.StatusClassFromHTTP(0, doErr))
		return doErr
	}
	watchdog.Touch()
	if drainGate != nil {
		waitTimer := time.NewTimer(1500 * time.Millisecond)
		select {
		case <-drainGate:
		case <-waitTimer.C:
		case <-attemptCtx.Done():
		}
		waitTimer.Stop()
	}
	body, readErr := io.ReadAll(io.LimitReader(&progressReader{r: resp.Body, watchdog: watchdog}, 64*1024))
	_, _ = io.Copy(io.Discard, &progressReader{r: resp.Body, watchdog: watchdog})
	_ = resp.Body.Close()
	if readErr != nil {
		readErr = watchdog.NormalizeError(readErr)
		metrics.Default().RecordGCSRequest("prewarm", metrics.StatusClassFromHTTP(0, readErr))
		return readErr
	}
	metrics.Default().RecordGCSRequest("prewarm", metrics.StatusClassFromHTTP(resp.StatusCode, nil))

	// HTTP 2xx/3xx and object-only IAM 403/404 responses all complete the TLS handshake
	// and return the drained HTTP/1.1 keep-alive connection to hc's idle pool.
	if (resp.StatusCode >= 200 && resp.StatusCode < 400) ||
		resp.StatusCode == http.StatusForbidden ||
		resp.StatusCode == http.StatusNotFound {
		return nil
	}
	ra, hasRA := parseRetryAfterHeader(resp.Header.Get("Retry-After"))
	return &gcsHTTPStatusError{
		Op:         "prewarm",
		ObjectName: c.Bucket,
		StatusCode: resp.StatusCode,
		Body:       string(body),
		RetryAfter: ra,
		HasRetry:   hasRA,
	}
}

// Prewarm mints and caches an OAuth2 / Workload Identity access token and establishes
// warm HTTP/TLS keep-alive connections across every sharded HTTP transport on c so the
// critical checkpoint/restore transfer path avoids cold STS exchanges and TLS handshakes.
// Under object-only IAM (no storage.objects.list permission), HTTP 403/404 responses are
// drained and treated as warm connection success; HTTP 401 invalidates the token and fails.
func (c *Client) Prewarm(ctx context.Context) error {
	return c.PrewarmConnections(ctx, 0)
}

// PrewarmConnections warms up to targetConns concurrent HTTP/1.1 TLS keep-alive connections
// distributed across all sharded HTTP transports on c (when targetConns <= 0, 1 connection
// per transport shard is warmed). Concurrent probes on each shard synchronize on response
// headers before draining bodies so Go's http.Transport opens distinct idle sockets rather
// than recycling a single socket sequentially.
func (c *Client) PrewarmConnections(ctx context.Context, targetConns int) error {
	if c == nil {
		return fmt.Errorf("nil gcsstore Client")
	}
	if ctx == nil {
		ctx = context.Background()
	}
	if err := c.ValidateEndpoint(); err != nil {
		return c.redactClientError(err)
	}
	if c.IsS3() {
		rawClients := c.transportClients()
		var clients []*http.Client
		for _, hc := range rawClients {
			if hc != nil {
				clients = append(clients, hc)
			}
		}
		perShard := 1
		if targetConns > 0 && len(clients) > 0 {
			perShard = max(1, min(16, (targetConns+len(clients)-1)/len(clients)))
		}
		var wg sync.WaitGroup
		var firstErr atomicFirstErr
		for _, hc := range clients {
			shard := hc
			if perShard == 1 {
				wg.Add(1)
				go func() {
					defer wg.Done()
					if sErr := c.prewarmS3ShardBarrierOnce(ctx, shard, nil, nil); sErr != nil {
						firstErr.StoreIfNil(sErr)
					}
				}()
				continue
			}
			gateCh := make(chan struct{})
			var gateOnce sync.Once
			var readyCount atomic.Int32
			onHeaders := func() {
				if int(readyCount.Add(1)) >= perShard {
					gateOnce.Do(func() { close(gateCh) })
				}
			}
			for k := 0; k < perShard; k++ {
				wg.Add(1)
				go func() {
					defer wg.Done()
					if sErr := c.prewarmS3ShardBarrierOnce(ctx, shard, onHeaders, gateCh); sErr != nil {
						firstErr.StoreIfNil(sErr)
						gateOnce.Do(func() { close(gateCh) })
					}
				}()
			}
		}
		wg.Wait()
		return firstErr.Load()
	}
	hadCached := c.hasValidCachedAccessToken()
	tok, err := c.getAccessToken(ctx)
	if err != nil {
		return fmt.Errorf("prewarm access token: %w", err)
	}

	probeURL := c.prewarmProbeURL()
	if c.shouldUseGCSXML() {
		probeURL = c.prewarmGCSXMLProbeURL()
	}
	rawClients := c.transportClients()
	var clients []*http.Client
	for _, hc := range rawClients {
		if hc != nil {
			clients = append(clients, hc)
		}
	}
	perShard := 1
	if targetConns > 0 && len(clients) > 0 {
		perShard = max(1, min(16, (targetConns+len(clients)-1)/len(clients)))
	}
	probeAll := func(bearer string) error {
		var wg sync.WaitGroup
		var firstErr atomicFirstErr
		for _, hc := range clients {
			shard := hc
			if perShard == 1 {
				wg.Add(1)
				go func() {
					defer wg.Done()
					if sErr := c.prewarmShardOnce(ctx, shard, probeURL, bearer); sErr != nil {
						firstErr.StoreIfNil(sErr)
					}
				}()
				continue
			}
			gateCh := make(chan struct{})
			var gateOnce sync.Once
			var readyCount atomic.Int32
			onHeaders := func() {
				if int(readyCount.Add(1)) >= perShard {
					gateOnce.Do(func() { close(gateCh) })
				}
			}
			for k := 0; k < perShard; k++ {
				wg.Add(1)
				go func() {
					defer wg.Done()
					if sErr := c.prewarmShardBarrierOnce(ctx, shard, probeURL, bearer, onHeaders, gateCh); sErr != nil {
						firstErr.StoreIfNil(sErr)
						gateOnce.Do(func() { close(gateCh) })
					}
				}()
			}
		}
		wg.Wait()
		return firstErr.Load()
	}

	err = probeAll(tok)
	if err == nil {
		return nil
	}
	var statusErr *gcsHTTPStatusError
	if c.effectiveGCSProtocol() == GCSProtocolAuto && !c.shouldUseGCSXML() &&
		errors.As(err, &statusErr) && isZonalOrRapidStorageJSONRejection(statusErr.StatusCode, statusErr.Body) {
		c.markBucketUsesGCSXML()
		probeURL = c.prewarmGCSXMLProbeURL()
		err = probeAll(tok)
		if err == nil {
			return nil
		}
	}
	if errors.As(err, &statusErr) && statusErr.StatusCode == http.StatusUnauthorized {
		c.invalidateAccessToken()
		if !hadCached {
			return err
		}
		freshTok, refreshErr := c.getAccessToken(ctx)
		if refreshErr != nil {
			return fmt.Errorf("refresh prewarm access token after 401: %w", refreshErr)
		}
		if retryErr := probeAll(freshTok); retryErr != nil {
			if errors.As(retryErr, &statusErr) && statusErr.StatusCode == http.StatusUnauthorized {
				c.invalidateAccessToken()
			}
			return retryErr
		}
		return nil
	}
	return err
}

// SetWorkloadIdentityConfigForTest overrides Workload Identity endpoints and token paths in unit tests.
func (c *Client) SetWorkloadIdentityConfigForTest(cfg *WorkloadIdentityConfig) {
	ts := c.tokenState()
	ts.mu.Lock()
	ts.configGen++
	ts.inFlight = nil
	ts.mu.Unlock()
	ts.bgWG.Wait()

	ts.mu.Lock()
	defer ts.mu.Unlock()
	if ts.kubeHTTPClient != nil {
		ts.kubeHTTPClient.CloseIdleConnections()
		ts.kubeHTTPClient = nil
		ts.kubeHasCustomCA = false
		ts.kubeCAHash = [32]byte{}
	}
	ts.configGen++
	ts.wiConfig = cfg
	ts.cachedToken = ""
	ts.tokenExpiry = time.Time{}
	ts.tokenRawExpiry = time.Time{}
	ts.proactiveTriggered = false
	ts.proactiveRetryAfter = time.Time{}
	ts.inFlight = nil
}

// invalidateAccessToken clears any cached OAuth2 access token so the next retry
// mints a fresh GKE Workload Identity or GCE metadata token after HTTP 401.
func (c *Client) invalidateAccessToken() {
	if c == nil {
		return
	}
	ts := c.tokenState()
	ts.mu.Lock()
	ts.configGen++
	ts.inFlight = nil
	ts.cachedToken = ""
	ts.tokenExpiry = time.Time{}
	ts.tokenRawExpiry = time.Time{}
	ts.proactiveTriggered = false
	ts.proactiveRetryAfter = time.Time{}
	ts.mu.Unlock()
}

// GetAccessToken returns a cached or freshly minted OAuth2 access token using GKE Workload Identity
// (when GCP_SERVICE_ACCOUNT is configured) or the GCE/GKE metadata server.
func (c *Client) GetAccessToken(ctx context.Context) (string, error) {
	return c.getAccessToken(ctx)
}

func (c *Client) getAccessToken(ctx context.Context) (string, error) {
	if c == nil {
		return "", fmt.Errorf("nil gcsstore Client")
	}
	ts := c.tokenState()
	now := time.Now()
	ts.mu.RLock()
	wiCfgNil := ts.wiConfig == nil
	tok := ts.cachedToken
	exp := ts.tokenExpiry
	rawExp := ts.tokenRawExpiry
	proactiveRunning := ts.proactiveTriggered || ts.inFlight != nil
	retryAfter := ts.proactiveRetryAfter
	ts.mu.RUnlock()

	if wiCfgNil {
		if envTok := os.Getenv("GCE_ACCESS_TOKEN"); envTok != "" {
			return envTok, nil
		}
	}
	if tok != "" && now.Before(exp) {
		remRaw := rawExp.Sub(now)
		if rawExp.IsZero() {
			remRaw = exp.Sub(now)
		}
		if remRaw < proactiveRefreshWindow && !proactiveRunning && (retryAfter.IsZero() || now.After(retryAfter)) {
			ts.mu.Lock()
			now2 := time.Now()
			if ts.cachedToken != "" && now2.Before(ts.tokenExpiry) {
				rem2 := ts.tokenRawExpiry.Sub(now2)
				if ts.tokenRawExpiry.IsZero() {
					rem2 = ts.tokenExpiry.Sub(now2)
				}
				if rem2 < proactiveRefreshWindow && !ts.proactiveTriggered && ts.inFlight == nil &&
					(ts.proactiveRetryAfter.IsZero() || now2.After(ts.proactiveRetryAfter)) {
					_ = c.ensureTokenRefreshInFlightLocked(ctx, ts, true)
				}
			}
			ts.mu.Unlock()
		}
		return tok, nil
	}

	if ctx != nil && ctx.Err() != nil {
		return "", ctx.Err()
	}

	ts.mu.Lock()
	if ts.wiConfig == nil {
		if envTok := os.Getenv("GCE_ACCESS_TOKEN"); envTok != "" {
			ts.mu.Unlock()
			return envTok, nil
		}
	}
	now = time.Now()
	if ts.cachedToken != "" && now.Before(ts.tokenExpiry) {
		tok = ts.cachedToken
		ts.mu.Unlock()
		return tok, nil
	}
	call := c.ensureTokenRefreshInFlightLocked(ctx, ts, false)
	ts.mu.Unlock()

	if ctx != nil && ctx.Done() != nil {
		select {
		case <-call.done:
		case <-ctx.Done():
			return "", ctx.Err()
		}
	} else {
		<-call.done
	}
	if call.err != nil {
		return "", call.err
	}
	return call.tok, nil
}

// SnapshotRootPrefix returns the effective snapshot prefix, including
// ns/<namespace> when namespace isolation is enabled and Namespace is set.
func (c *Client) SnapshotRootPrefix() string {
	if c == nil {
		return ""
	}
	return c.snapshotRootPrefix()
}

// SnapshotURI formats the canonical storage URI for contentUID under this client's
// bucket and effective snapshot root prefix.
func (c *Client) SnapshotURI(scheme, contentUID string) string {
	if c == nil {
		return ""
	}
	root := c.snapshotRootPrefix()
	if root == "" {
		return fmt.Sprintf("%s://%s/%s", scheme, c.Bucket, contentUID)
	}
	return fmt.Sprintf("%s://%s/%s/%s", scheme, c.Bucket, root, contentUID)
}

func (c *Client) snapshotRootPrefix() string {
	var parts []string
	if strings.TrimSpace(c.Prefix) != "" {
		parts = append(parts, strings.Trim(c.Prefix, "/"))
	}
	if c.NamespaceIsolation && strings.TrimSpace(c.Namespace) != "" {
		parts = append(parts, "ns", sanitizeNamespaceSegment(c.Namespace))
	}
	return strings.Join(parts, "/")
}

func (c *Client) objectPrefix(contentUID, containerName string) string {
	root := c.snapshotRootPrefix()
	if root == "" {
		return fmt.Sprintf("%s/%s", contentUID, containerName)
	}
	return fmt.Sprintf("%s/%s/%s", root, contentUID, containerName)
}

type uploadTask struct {
	localPath       string
	fallbackPath    string
	relPath         string
	objectName      string
	offset          int64
	length          int64
	chunked         bool
	punchSidecarRel string
	memBuf          []byte
	releaseMemBuf   func()
}

// compressedByteLimiter bounds total bytes of unpooled compressed chunk payloads
// concurrently buffered in heap while waiting for or streaming over GCS HTTP uploads.
type compressedByteLimiter struct {
	mu       sync.Mutex
	cond     *sync.Cond
	limit    atomic.Int64
	inFlight int64
	peak     int64
}
