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
	"cmp"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"hash/crc32"
	"io"
	"net/http"
	"net/url"
	"os"
	"path/filepath"
	"slices"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"syscall"
	"time"

	"github.com/go-logr/logr"
	"github.com/klauspost/compress/zstd"

	"github.com/GoogleCloudPlatform/gke-hibernaut/pkg/metrics"
	"github.com/ai-dynamo/snapshot/agent/pkg/nsmount"
)

const (
	tailedManifestFileName = ".tailed.json"
	defaultTailPollPeriod  = 1200 * time.Millisecond
	yieldTailPollPeriod    = 3000 * time.Millisecond
	maxTailWorkers         = 48
)

var (
	globalLiveTailYield     atomic.Bool
	globalLiveTailYieldRefs atomic.Int64
)

// SetLiveTailYield toggles package-wide background LiveTail bandwidth yielding.
// When yield is true, active and newly started LiveTail sessions throttle concurrent
// chunk downloads to DefaultLiveTailYieldWorkers (4) and widen their poll cadence so
// foreground wave captures and restores receive priority NIC and GCS regional bandwidth.
func SetLiveTailYield(yield bool) {
	globalLiveTailYield.Store(yield)
}

// AcquireLiveTailYield increments the package-wide reference-counted LiveTail yield
// lease and returns an idempotent release function. LiveTail remains
// yielded until all concurrent multi-pod captures and wave restores release their lease.
func AcquireLiveTailYield() func() {
	globalLiveTailYieldRefs.Add(1)
	var once sync.Once
	return func() {
		once.Do(func() {
			if globalLiveTailYieldRefs.Add(-1) < 0 {
				globalLiveTailYieldRefs.Store(0)
			}
		})
	}
}

// LiveTailYielded reports whether package-wide LiveTail bandwidth yielding is active.
func LiveTailYielded() bool {
	return globalLiveTailYield.Load() || globalLiveTailYieldRefs.Load() > 0
}

// SetLiveTailYield toggles LiveTail bandwidth yielding for this Client (and any shallow
// clones created via WithBucket or WithNamespace sharing its LiveTail registry).
func (c *Client) SetLiveTailYield(yield bool) {
	if c == nil {
		return
	}
	reg := c.liveTailRegistry()
	reg.yielded.Store(yield)
	reg.mu.Lock()
	sessions := make([]*liveTailSession, 0, len(reg.sessions))
	for _, s := range reg.sessions {
		if s != nil {
			sessions = append(sessions, s)
		}
	}
	reg.mu.Unlock()
	for _, s := range sessions {
		s.notifySlotChange()
	}
}

// LiveTailYielded reports whether LiveTail bandwidth yielding is active globally or on c.
func (c *Client) LiveTailYielded() bool {
	if LiveTailYielded() {
		return true
	}
	if c == nil {
		return false
	}
	return c.liveTailRegistry().yielded.Load()
}

func effectiveLiveTailActiveWorkers(c *Client) int {
	if c != nil && c.LiveTailActiveWorkers > 0 {
		return c.LiveTailActiveWorkers
	}
	for _, envKey := range []string{"HIBERNAUT_LIVETAIL_CONCURRENCY", "HIBERNAUT_LIVETAIL_ACTIVE_WORKERS"} {
		if raw := strings.TrimSpace(os.Getenv(envKey)); raw != "" {
			if parsed, err := strconv.Atoi(raw); err == nil && parsed > 0 {
				return parsed
			}
		}
	}
	return DefaultLiveTailActiveWorkers
}

type tailedChunkMeta struct {
	ObjectName string `json:"objectName"`
	RelPath    string `json:"relPath"`
	Part       int    `json:"part"`
	Offset     int64  `json:"offset"`
	Size       int64  `json:"size"`
	Encoding   string `json:"encoding,omitempty"`
	CRC32C     uint32 `json:"crc32c,omitempty"`
	HasCRC32C  bool   `json:"hasCrc32c,omitempty"`
	SHA256     string `json:"sha256,omitempty"`
}

type tailedManifest struct {
	ContentUID    string                     `json:"contentUID"`
	ContainerName string                     `json:"containerName"`
	Namespace     string                     `json:"namespace,omitempty"`
	ChunkSize     int64                      `json:"chunkSize"`
	CompletedAt   time.Time                  `json:"completedAt"`
	Chunks        map[string]tailedChunkMeta `json:"chunks"`
}

type liveTailRegistry struct {
	mu       sync.Mutex
	yielded  atomic.Bool
	sessions map[string]*liveTailSession
}

func newLiveTailRegistry() *liveTailRegistry {
	return &liveTailRegistry{
		sessions: make(map[string]*liveTailSession),
	}
}

type tailTask struct {
	canonicalKey string
	objectName   string
	relPath      string
	part         int
	offset       int64
	wireSize     int64
	encoding     string
	hasPartOne   bool
}

type liveTailSession struct {
	client        *Client
	localBasePath string
	localDir      string
	tailDir       string
	contentUID    string
	containerName string
	basePrefix    string
	startedAt     time.Time
	log           logr.Logger

	pollCancel context.CancelFunc
	workCancel context.CancelFunc
	doneCh     chan struct{}

	slotMu          sync.Mutex
	activeDownloads int
	peakDownloads   int
	slotNotifyCh    chan struct{}

	mu               sync.Mutex
	chunkSize        int64
	seen             map[string]bool
	completed        map[string]tailedChunkMeta
	files            map[string]*os.File
	tailRoot         *os.Root
	verifiedEarlyTag string
	abortErr         error
	aborted          bool
}

func liveTailKey(contentUID, containerName string) string {
	if strings.TrimSpace(containerName) == "" {
		containerName = "trainer"
	}
	return contentUID + "/" + containerName
}

// EnsureLiveTail starts an idempotent background live-chunk tailing session on a
// replacement node while the source node is still streaming chunks to GCS (Step 5:
// restore-from == pending:<snapID>). Newly arrived chunks are written directly into
// <localDir>.tailing/<rel> at their final file offsets so DownloadSnapshot only needs
// to fetch the remaining tail chunks and metadata once gcs-index.json commits.
func (c *Client) EnsureLiveTail(ctx context.Context, localBasePath, contentUID, containerName string, log logr.Logger) {
	if c == nil || !c.LiveTailEnabled {
		return
	}
	contentUID = strings.TrimSpace(contentUID)
	if contentUID == "" {
		return
	}
	if strings.TrimSpace(containerName) == "" {
		containerName = "trainer"
	}
	localDir, err := nsmount.ResolveArtifactPath(localBasePath, contentUID, containerName)
	if err != nil {
		return
	}
	if isSnapshotStagedLocally(localDir, contentUID) {
		return
	}
	if err := CheckStagingHeadroom(localBasePath, c.ProcMeminfoPath, max(c.ChunkSize, int64(DefaultChunkSize)), true); err != nil {
		log.V(1).Info("Skipping background live-chunk tailing due to tight staging headroom",
			"contentUID", contentUID, "error", err)
		return
	}

	reg := c.liveTailRegistry()
	key := liveTailKey(contentUID, containerName)

	reg.mu.Lock()
	if existing, ok := reg.sessions[key]; ok && existing != nil {
		reg.mu.Unlock()
		return
	}

	tailDir := localDir + ".tailing"
	_ = os.RemoveAll(tailDir)
	if err := os.MkdirAll(tailDir, 0o755); err != nil {
		reg.mu.Unlock()
		log.V(1).Info("Failed to create live-tail staging directory", "tailDir", tailDir, "error", err)
		return
	}
	tailRoot, err := os.OpenRoot(tailDir)
	if err != nil {
		_ = os.RemoveAll(tailDir)
		reg.mu.Unlock()
		log.V(1).Info("Failed to open confined live-tail root", "tailDir", tailDir, "error", err)
		return
	}

	pollCtx, pollCancel := context.WithCancel(context.Background())
	workCtx, workCancel := context.WithCancel(context.Background())
	sess := &liveTailSession{
		client:        c,
		localBasePath: localBasePath,
		localDir:      localDir,
		tailDir:       tailDir,
		tailRoot:      tailRoot,
		contentUID:    contentUID,
		containerName: containerName,
		basePrefix:    c.objectPrefix(contentUID, containerName),
		startedAt:     time.Now(),
		log:           log,
		pollCancel:    pollCancel,
		workCancel:    workCancel,
		doneCh:        make(chan struct{}),
		slotNotifyCh:  make(chan struct{}),
		seen:          make(map[string]bool),
		completed:     make(map[string]tailedChunkMeta),
		files:         make(map[string]*os.File),
	}
	reg.sessions[key] = sess
	reg.mu.Unlock()

	log.Info("Started live GCS chunk tailing for in-progress snapshot",
		"bucket", c.Bucket,
		"contentUID", contentUID,
		"container", containerName,
		"tailDir", tailDir,
	)
	go sess.run(pollCtx, workCtx)
}

func (c *Client) effectiveLiveTailPromoteWait() time.Duration {
	if c != nil {
		if c.LiveTailPromoteWait < 0 {
			return 0
		}
		if c.LiveTailPromoteWait > 0 {
			return c.LiveTailPromoteWait
		}
	}
	if raw := strings.TrimSpace(os.Getenv("HIBERNAUT_LIVETAIL_PROMOTE_WAIT_MS")); raw != "" {
		if parsed, err := strconv.ParseInt(raw, 10, 64); err == nil {
			if parsed <= 0 {
				return 0
			}
			return time.Duration(parsed) * time.Millisecond
		}
	}
	return DefaultLiveTailPromoteWait
}

func (c *Client) stopLiveTailForPromotion(contentUID, containerName string) time.Duration {
	if c == nil {
		return 0
	}
	reg := c.liveTailRegistry()
	key := liveTailKey(contentUID, containerName)

	reg.mu.Lock()
	sess := reg.sessions[key]
	delete(reg.sessions, key)
	reg.mu.Unlock()

	if sess == nil {
		return 0
	}
	waitStart := time.Now()
	sess.pollCancel()
	grace := c.effectiveLiveTailPromoteWait()
	if grace <= 0 {
		sess.workCancel()
		<-sess.doneCh
		return time.Since(waitStart)
	}
	// Allow nearly finished in-flight chunk reads up to grace (default 300ms) to complete
	// before cancelling remaining throttled workers so DownloadSnapshot proceeds at full width.
	timer := time.NewTimer(grace)
	select {
	case <-sess.doneCh:
		timer.Stop()
	case <-timer.C:
		sess.workCancel()
		<-sess.doneCh
	}
	return time.Since(waitStart)
}

// AbortLiveTail cancels any active live-tailing session for contentUID and deletes
// its uncommitted <localDir>.tailing directory (used when a source capture aborts).
func (c *Client) AbortLiveTail(localBasePath, contentUID, containerName string, log logr.Logger) {
	if c == nil {
		return
	}
	contentUID = strings.TrimSpace(contentUID)
	if contentUID == "" {
		return
	}
	if strings.TrimSpace(containerName) == "" {
		containerName = "trainer"
	}
	reg := c.liveTailRegistry()
	key := liveTailKey(contentUID, containerName)

	reg.mu.Lock()
	sess := reg.sessions[key]
	delete(reg.sessions, key)
	reg.mu.Unlock()

	if sess != nil {
		sess.mu.Lock()
		sess.aborted = true
		sess.mu.Unlock()
		sess.pollCancel()
		sess.workCancel()
		<-sess.doneCh
	}
	if localDir, err := nsmount.ResolveArtifactPath(localBasePath, contentUID, containerName); err == nil {
		_ = os.RemoveAll(localDir + ".tailing")
	}
}

// AbortOrphanLiveTails cancels and cleans up any active live-tailing sessions whose
// contentUID is not in activeSnapshotIDs and that have been running for at least minAge
// (for example when a Pending replacement pod was deleted or rescheduled).
func (c *Client) AbortOrphanLiveTails(localBasePath string, activeSnapshotIDs map[string]bool, minAge time.Duration, log logr.Logger) int {
	if c == nil {
		return 0
	}
	reg := c.liveTailRegistry()
	now := time.Now()
	var orphans []*liveTailSession

	reg.mu.Lock()
	for key, sess := range reg.sessions {
		if sess == nil {
			delete(reg.sessions, key)
			continue
		}
		if activeSnapshotIDs[sess.contentUID] {
			continue
		}
		if minAge > 0 && !sess.startedAt.IsZero() && now.Sub(sess.startedAt) < minAge {
			continue
		}
		delete(reg.sessions, key)
		orphans = append(orphans, sess)
	}
	reg.mu.Unlock()

	for _, sess := range orphans {
		sess.mu.Lock()
		sess.aborted = true
		sess.mu.Unlock()
		sess.pollCancel()
		sess.workCancel()
		<-sess.doneCh
		_ = os.RemoveAll(sess.tailDir)
		log.Info("Aborted orphaned live-chunk tailing session",
			"contentUID", sess.contentUID, "container", sess.containerName)
	}
	return len(orphans)
}

func parseChunkObjectRelAndPart(objectName, chunksPrefix string) (string, int, bool) {
	rel, part, _, ok := parseChunkObjectRelAndPartEncoding(objectName, chunksPrefix)
	return rel, part, ok
}

func parseChunkObjectRelAndPartEncoding(objectName, chunksPrefix string) (string, int, string, bool) {
	if !strings.HasPrefix(objectName, chunksPrefix) {
		return "", 0, "", false
	}
	rest := strings.TrimPrefix(objectName, chunksPrefix)
	encoding := ChunkEncodingRaw
	if strings.HasSuffix(rest, ".zst") {
		rest = strings.TrimSuffix(rest, ".zst")
		encoding = ChunkEncodingZstd
	}
	sepIdx := strings.LastIndex(rest, ".part.")
	if sepIdx <= 0 {
		return "", 0, "", false
	}
	rel := rest[:sepIdx]
	partStr := rest[sepIdx+len(".part."):]
	if rel == "" || partStr == "" {
		return "", 0, "", false
	}
	cleanRel, err := validateSnapshotRelPath(rel)
	if err != nil {
		return "", 0, "", false
	}
	part, err := strconv.Atoi(partStr)
	if err != nil || part < 0 {
		return "", 0, "", false
	}
	return cleanRel, part, encoding, true
}

func (s *liveTailSession) getOrOpenTailFile(relPath string) (*os.File, error) {
	cleanRel, err := validateSnapshotRelPath(relPath)
	if err != nil {
		return nil, err
	}
	s.mu.Lock()
	if f, ok := s.files[cleanRel]; ok && f != nil {
		s.mu.Unlock()
		return f, nil
	}
	tailRoot := s.tailRoot
	s.mu.Unlock()

	if tailRoot == nil {
		return nil, fmt.Errorf("live-tail staging root is closed")
	}
	nativeRel := filepath.FromSlash(cleanRel)
	parentRel := filepath.Dir(nativeRel)
	if parentRel != "." && parentRel != "" {
		if err := tailRoot.MkdirAll(parentRel, 0o755); err != nil {
			return nil, err
		}
	}
	f, err := tailRoot.OpenFile(nativeRel, os.O_CREATE|os.O_RDWR|syscall.O_NOFOLLOW, 0o600)
	if err != nil {
		return nil, err
	}

	s.mu.Lock()
	if s.tailRoot == nil {
		s.mu.Unlock()
		_ = f.Close()
		return nil, fmt.Errorf("live-tail staging root is closed")
	}
	if existing, ok := s.files[cleanRel]; ok && existing != nil {
		s.mu.Unlock()
		_ = f.Close()
		return existing, nil
	}
	s.files[cleanRel] = f
	s.mu.Unlock()
	return f, nil
}

func (s *liveTailSession) closeFilesAndPersist() {
	s.mu.Lock()
	aborted := s.aborted
	chunkSize := s.chunkSize
	tailRoot := s.tailRoot
	s.tailRoot = nil
	completedCopy := make(map[string]tailedChunkMeta, len(s.completed))
	var totalBytes int64
	for k, v := range s.completed {
		completedCopy[k] = v
		totalBytes += v.Size
	}
	for _, f := range s.files {
		if f != nil {
			_ = f.Close()
		}
	}
	s.files = make(map[string]*os.File)
	s.mu.Unlock()

	defer func() {
		if tailRoot != nil {
			_ = tailRoot.Close()
		}
	}()

	if aborted || len(completedCopy) == 0 || tailRoot == nil {
		_ = os.RemoveAll(s.tailDir)
		return
	}

	var clientNS string
	if s.client != nil {
		clientNS = s.client.Namespace
	}
	m := tailedManifest{
		ContentUID:    s.contentUID,
		ContainerName: s.containerName,
		Namespace:     clientNS,
		ChunkSize:     chunkSize,
		CompletedAt:   time.Now().UTC(),
		Chunks:        completedCopy,
	}
	data, err := json.Marshal(m)
	if err != nil {
		_ = os.RemoveAll(s.tailDir)
		return
	}
	tmpName := tailedManifestFileName + ".tmp"
	if err := tailRoot.WriteFile(tmpName, data, 0o600); err != nil {
		_ = os.RemoveAll(s.tailDir)
		return
	}
	if err := tailRoot.Rename(tmpName, tailedManifestFileName); err != nil {
		_ = os.RemoveAll(s.tailDir)
		return
	}
	s.log.Info("Live GCS chunk tailing session flushed",
		"contentUID", s.contentUID,
		"tailed_chunks", len(completedCopy),
		"tailed_mib", fmt.Sprintf("%.1f", float64(totalBytes)/(1024*1024)),
	)
}

func (s *liveTailSession) notifySlotChange() {
	s.slotMu.Lock()
	if s.slotNotifyCh != nil {
		close(s.slotNotifyCh)
		s.slotNotifyCh = make(chan struct{})
	}
	s.slotMu.Unlock()
}

func (s *liveTailSession) currentConcurrencyLimit(maxWorkers int) int {
	if s.client.LiveTailYielded() {
		return min(maxWorkers, DefaultLiveTailYieldWorkers)
	}
	return maxWorkers
}

func (s *liveTailSession) acquireDownloadSlot(ctx context.Context, maxWorkers int) bool {
	for {
		limit := s.currentConcurrencyLimit(maxWorkers)
		if limit < 1 {
			limit = 1
		}
		s.slotMu.Lock()
		if s.slotNotifyCh == nil {
			s.slotNotifyCh = make(chan struct{})
		}
		if s.activeDownloads < limit {
			s.activeDownloads++
			if s.activeDownloads > s.peakDownloads {
				s.peakDownloads = s.activeDownloads
			}
			s.slotMu.Unlock()
			return true
		}
		waitCh := s.slotNotifyCh
		s.slotMu.Unlock()

		timer := time.NewTimer(50 * time.Millisecond)
		select {
		case <-ctx.Done():
			timer.Stop()
			return false
		case <-waitCh:
			timer.Stop()
		case <-timer.C:
		}
	}
}

func (s *liveTailSession) releaseDownloadSlot() {
	s.slotMu.Lock()
	s.activeDownloads--
	if s.slotNotifyCh != nil {
		close(s.slotNotifyCh)
	}
	s.slotNotifyCh = make(chan struct{})
	s.slotMu.Unlock()
}

func (s *liveTailSession) pollInterval() time.Duration {
	if s.client.LiveTailYielded() {
		return yieldTailPollPeriod
	}
	return defaultTailPollPeriod
}

func (s *liveTailSession) run(pollCtx, workCtx context.Context) {
	defer close(s.doneCh)
	defer s.closeFilesAndPersist()

	activeCap := effectiveLiveTailActiveWorkers(s.client)
	dlConc := 0
	if s.client != nil {
		dlConc = s.client.DownloadConcurrency
		if dlConc <= 0 {
			_, dlConc = defaultConcurrencyForHost()
		}
	} else {
		_, dlConc = defaultConcurrencyForHost()
	}
	workers := min(maxTailWorkers, min(activeCap, max(2, dlConc/2)))
	taskCh := make(chan tailTask, 4096)
	var wg sync.WaitGroup
	for w := 0; w < workers; w++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			buf := make([]byte, downloadWriteBlockSize)
			for t := range taskCh {
				if workCtx.Err() != nil {
					return
				}
				if !s.acquireDownloadSlot(workCtx, workers) {
					return
				}
				meta, err := s.downloadTailChunk(workCtx, t, buf)
				s.releaseDownloadSlot()
				if err != nil {
					if isLocalNonRetryableFSError(err) {
						return
					}
					s.mu.Lock()
					delete(s.seen, t.canonicalKey)
					s.mu.Unlock()
					continue
				}
				s.mu.Lock()
				if t.part == 0 && t.hasPartOne && s.chunkSize <= 0 && meta.Size > 0 {
					s.chunkSize = meta.Size
				}
				s.completed[t.canonicalKey] = meta
				s.mu.Unlock()
			}
		}()
	}

	defer func() {
		close(taskCh)
		wg.Wait()
	}()

	chunksPrefix := s.basePrefix + "/chunks/"
	indexObj := s.basePrefix + "/" + indexFileName
	inProgObj := s.basePrefix + "/" + inProgressFileName
	earlyManifestObj := s.basePrefix + "/files/manifest.yaml.early"
	earlyCheckpointManifestObj := s.basePrefix + "/files/checkpoint-manifest.yaml.early"

	pollOnce := func() bool {
		items, err := s.client.listObjectsWithPrefix(pollCtx, s.basePrefix+"/")
		if err != nil {
			return false
		}
		committed := false
		hasInProg := false
		var earlyManifestItem *gcsListItem
		partZeroSizes := make(map[string]int64)
		hasPartOne := make(map[string]bool)

		for i := range items {
			item := &items[i]
			if item.Name == indexObj {
				committed = true
			} else if item.Name == inProgObj {
				hasInProg = true
			} else if item.Name == earlyManifestObj {
				earlyManifestItem = item
			} else if item.Name == earlyCheckpointManifestObj && earlyManifestItem == nil {
				earlyManifestItem = item
			} else if rel, part, enc, ok := parseChunkObjectRelAndPartEncoding(item.Name, chunksPrefix); ok {
				if part == 0 && enc == ChunkEncodingRaw {
					if sz, pErr := strconv.ParseInt(item.Size, 10, 64); pErr == nil && sz > 0 {
						partZeroSizes[rel] = sz
					}
				} else if part == 1 {
					hasPartOne[rel] = true
				}
			}
		}

		if !committed && s.client != nil {
			requireSigned := s.client.RequireSignedManifests
			verifyEarly := requireSigned || len(s.client.ManifestHMACKey) > 0 || len(s.client.PreviousManifestHMACKey) > 0
			s.mu.Lock()
			prevTag := s.verifiedEarlyTag
			s.mu.Unlock()

			if earlyManifestItem == nil {
				if prevTag != "" {
					abortErr := fmt.Errorf("verified early manifest disappeared before commit for snapshot %s", s.contentUID)
					s.log.Error(abortErr, "Aborting live-chunk tailing because verified early manifest disappeared before commit",
						"contentUID", s.contentUID)
					s.mu.Lock()
					s.aborted = true
					s.abortErr = abortErr
					s.mu.Unlock()
					s.workCancel()
					return true
				}
			} else if verifyEarly {
				earlyTag := fmt.Sprintf("%s|%s|%s|%s",
					earlyManifestItem.Name, earlyManifestItem.Updated, earlyManifestItem.CRC32C, earlyManifestItem.Size)
				if earlyTag != prevTag {
					earlyData, earlyNotFound, earlyErr := s.client.downloadOptionalBytesWithRetry(pollCtx, earlyManifestItem.Name)
					if earlyErr != nil {
						return false
					}
					if earlyNotFound {
						if prevTag != "" {
							abortErr := fmt.Errorf("verified early manifest %s disappeared before commit", earlyManifestItem.Name)
							s.log.Error(abortErr, "Aborting live-chunk tailing because verified early manifest disappeared before commit",
								"contentUID", s.contentUID, "object", earlyManifestItem.Name)
							s.mu.Lock()
							s.aborted = true
							s.abortErr = abortErr
							s.mu.Unlock()
							s.workCancel()
							return true
						}
						if requireSigned {
							return false
						}
					} else {
						sigBytes, sigNotFound, sigErr := s.client.downloadOptionalBytesWithRetry(pollCtx, earlyManifestItem.Name+".hmac")
						if sigErr != nil {
							return false
						}
						gotSig := ""
						if !sigNotFound {
							gotSig = string(sigBytes)
						}
						if vErr := s.client.verifyStandaloneManifestHMAC(s.contentUID, s.containerName, earlyData, gotSig); vErr != nil {
							s.log.Error(vErr, "Aborting live-chunk tailing due to early manifest HMAC verification failure",
								"contentUID", s.contentUID, "object", earlyManifestItem.Name)
							s.mu.Lock()
							s.aborted = true
							s.abortErr = vErr
							s.mu.Unlock()
							s.workCancel()
							return true
						}
						s.mu.Lock()
						s.verifiedEarlyTag = earlyTag
						s.mu.Unlock()
					}
				}
			}
		}

		// If snapshot already committed before we tailed a single chunk, let DownloadSnapshot
		// perform the full-width parallel download directly.
		s.mu.Lock()
		alreadySeen := len(s.seen)
		curChunkSize := s.chunkSize
		s.mu.Unlock()
		if committed && alreadySeen == 0 {
			return true
		}

		if curChunkSize <= 0 && hasInProg {
			if ipBytes, notFound, ipErr := s.client.downloadOptionalBytesWithRetry(pollCtx, inProgObj); ipErr == nil && !notFound {
				var ip InProgressSnapshot
				if json.Unmarshal(ipBytes, &ip) == nil && ip.ChunkSize > 0 {
					metaValid := (ip.ContentUID == "" || ip.ContentUID == s.contentUID) &&
						(s.containerName == "" || ip.ContainerName == "" || ip.ContainerName == s.containerName) &&
						(s.client == nil || s.client.Namespace == "" || ip.Namespace == "" || ip.Namespace == s.client.Namespace)
					if !metaValid {
						s.log.Error(nil, "Aborting live-chunk tailing due to in-progress.json metadata mismatch",
							"contentUID", s.contentUID, "gotContentUID", ip.ContentUID,
							"container", s.containerName, "gotContainer", ip.ContainerName,
							"gotNamespace", ip.Namespace)
						s.mu.Lock()
						s.aborted = true
						s.mu.Unlock()
						s.workCancel()
						return true
					}
					curChunkSize = ip.ChunkSize
					s.mu.Lock()
					s.chunkSize = curChunkSize
					s.mu.Unlock()
				}
			}
		}

		// When RequireSignedManifests is enabled and gcs-index.json is not yet committed,
		// refuse to stage any unindexed chunks into .tailing unless a signed early manifest
		// has been verified.
		if !committed && s.client != nil && s.client.RequireSignedManifests {
			s.mu.Lock()
			hasVerifiedEarly := s.verifiedEarlyTag != ""
			s.mu.Unlock()
			if earlyManifestItem == nil || !hasVerifiedEarly {
				return false
			}
		}
		if curChunkSize <= 0 {
			for rel, sz := range partZeroSizes {
				if hasPartOne[rel] && sz > 0 {
					curChunkSize = sz
					s.mu.Lock()
					s.chunkSize = curChunkSize
					s.mu.Unlock()
					break
				}
			}
		}

		type tailCandidate struct {
			canonicalKey string
			objectName   string
			relPath      string
			part         int
			wireSize     int64
			encoding     string
			timeCreated  string
		}
		var allChunks []tailCandidate
		for _, item := range items {
			rel, part, enc, ok := parseChunkObjectRelAndPartEncoding(item.Name, chunksPrefix)
			if !ok {
				continue
			}
			if part > 0 && curChunkSize <= 0 {
				continue
			}
			sz, pErr := strconv.ParseInt(item.Size, 10, 64)
			if pErr != nil || sz <= 0 {
				continue
			}
			allChunks = append(allChunks, tailCandidate{
				canonicalKey: fmt.Sprintf("%s/chunks/%s.part.%04d", s.basePrefix, rel, part),
				objectName:   item.Name,
				relPath:      rel,
				part:         part,
				wireSize:     sz,
				encoding:     enc,
				timeCreated:  item.TimeCreated,
			})
		}
		slices.SortFunc(allChunks, func(a, b tailCandidate) int {
			if a.timeCreated != b.timeCreated {
				return strings.Compare(a.timeCreated, b.timeCreated)
			}
			if a.part != b.part {
				return cmp.Compare(a.part, b.part)
			}
			return strings.Compare(a.relPath, b.relPath)
		})
		if !committed {
			minLag := s.client.LiveTailMinLagChunks
			if minLag < 0 {
				minLag = DefaultLiveTailMinLagChunks
			}
			if minLag > 0 && len(allChunks) > 1 {
				effectiveLag := min(minLag, len(allChunks)/4)
				if effectiveLag > 0 {
					allChunks = allChunks[:len(allChunks)-effectiveLag]
				}
			}
		}

		for _, c := range allChunks {
			s.mu.Lock()
			if s.seen[c.canonicalKey] {
				s.mu.Unlock()
				continue
			}
			s.mu.Unlock()
			headroomNeeded := c.wireSize
			if c.encoding == ChunkEncodingZstd {
				headroomNeeded = max(headroomNeeded, max(curChunkSize, s.client.ChunkSize))
			}
			if err := CheckStagingHeadroom(s.localBasePath, s.client.ProcMeminfoPath, headroomNeeded, true); err != nil {
				s.log.Info("Pausing live-chunk tailing session to preserve host memory headroom",
					"contentUID", s.contentUID, "reason", err.Error())
				return true
			}
			s.mu.Lock()
			if s.seen[c.canonicalKey] {
				s.mu.Unlock()
				continue
			}
			s.seen[c.canonicalKey] = true
			s.mu.Unlock()

			t := tailTask{
				canonicalKey: c.canonicalKey,
				objectName:   c.objectName,
				relPath:      c.relPath,
				part:         c.part,
				offset:       int64(c.part) * curChunkSize,
				wireSize:     c.wireSize,
				encoding:     c.encoding,
				hasPartOne:   hasPartOne[c.relPath],
			}
			select {
			case taskCh <- t:
			case <-pollCtx.Done():
				return true
			}
		}
		return committed
	}

	if pollOnce() {
		return
	}

	timer := time.NewTimer(s.pollInterval())
	defer timer.Stop()
	for {
		select {
		case <-pollCtx.Done():
			return
		case <-timer.C:
			if pollOnce() {
				return
			}
			timer.Reset(s.pollInterval())
		}
	}
}

type countingHashReader struct {
	r     io.Reader
	crc   io.Writer
	count int64
}

func (cr *countingHashReader) Read(p []byte) (int, error) {
	n, err := cr.r.Read(p)
	if n > 0 {
		cr.count += int64(n)
		if cr.crc != nil {
			_, _ = cr.crc.Write(p[:n])
		}
	}
	return n, err
}

var liveTailChunkBufPool = sync.Pool{
	New: func() any {
		b := make([]byte, DefaultChunkSize)
		return &b
	},
}

func (s *liveTailSession) maxAllowedChunkBytes() int64 {
	s.mu.Lock()
	cs := s.chunkSize
	s.mu.Unlock()
	limit := max(cs, max(s.client.ChunkSize, int64(DefaultChunkSize)))
	const hardCap = int64(512 * 1024 * 1024)
	if limit > hardCap {
		limit = hardCap
	}
	return limit
}

func (s *liveTailSession) downloadTailChunk(ctx context.Context, t tailTask, buf []byte) (tailedChunkMeta, error) {
	f, err := s.getOrOpenTailFile(t.relPath)
	if err != nil {
		return tailedChunkMeta{}, err
	}
	var result tailedChunkMeta
	err = s.client.doWithGCSRetry(ctx, "download", t.objectName, func(_ int) error {
		meta, attemptErr := s.downloadTailChunkOnce(ctx, f, t, buf)
		if attemptErr != nil {
			return attemptErr
		}
		result = meta
		return nil
	})
	if err != nil {
		return tailedChunkMeta{}, err
	}
	return result, nil
}

func (s *liveTailSession) downloadTailChunkOnce(ctx context.Context, f *os.File, t tailTask, buf []byte) (tailedChunkMeta, error) {
	// Acquire the node-wide download raw-pool slot BEFORE starting the 20s
	// stall watchdog or opening the HTTP GET stream so queued LiveTail workers neither
	// hold unread TCP sockets open nor trip false 20s stall aborts while waiting on RAM.
	maxPlain := s.maxAllowedChunkBytes()
	dlNeedBytes := maxPlain
	if maxPlain <= int64(DefaultChunkSize) {
		dlNeedBytes = int64(DefaultChunkSize)
	}
	if dlPool := activeNodeDownloadRawPool(); dlPool != nil {
		if err := dlPool.Acquire(ctx, nil, dlNeedBytes); err != nil {
			return tailedChunkMeta{}, err
		}
		defer dlPool.Release(dlNeedBytes)
	}
	if rawPool := activeNodeRawPool(); rawPool != nil {
		if err := rawPool.Acquire(ctx, nil, dlNeedBytes); err != nil {
			return tailedChunkMeta{}, err
		}
		defer rawPool.Release(dlNeedBytes)
	}

	watchdog := newStallWatchdog(ctx, s.client.effectiveDownloadStallTimeout())
	defer watchdog.Stop()
	attemptCtx := watchdog.Context()

	buildTailReq := func(useXML bool) (*http.Request, error) {
		if s.client.IsS3() {
			u, uErr := s.client.s3ObjectURL(s.client.Bucket, t.objectName, nil)
			if uErr != nil {
				return nil, s.client.redactClientError(uErr)
			}
			req, rErr := http.NewRequestWithContext(attemptCtx, http.MethodGet, u, nil)
			if rErr != nil {
				return nil, s.client.redactClientError(rErr)
			}
			if sErr := s.client.signS3Request(req, emptyPayloadSHA256); sErr != nil {
				return nil, s.client.redactClientError(sErr)
			}
			return req, nil
		}
		if err := s.client.ValidateEndpoint(); err != nil {
			return nil, s.client.redactClientError(err)
		}
		tok, tokErr := s.client.getAccessToken(attemptCtx)
		if tokErr != nil {
			return nil, watchdog.NormalizeError(tokErr)
		}
		var u string
		if useXML {
			u = s.client.gcsXMLObjectURL(s.client.Bucket, t.objectName, nil)
		} else {
			u = fmt.Sprintf("%s/storage/v1/b/%s/o/%s?alt=media",
				s.client.baseURL(), url.PathEscape(s.client.Bucket), url.PathEscape(t.objectName))
		}
		req, rErr := http.NewRequestWithContext(attemptCtx, http.MethodGet, u, nil)
		if rErr != nil {
			return nil, rErr
		}
		req.Header.Set("Authorization", "Bearer "+tok)
		return req, nil
	}

	req, err := buildTailReq(s.client.shouldUseGCSXML())
	if err != nil {
		return tailedChunkMeta{}, err
	}

	resp, err := s.client.pickHTTPClient().Do(req)
	if err != nil {
		err = s.client.redactClientError(watchdog.NormalizeError(err))
		metrics.Default().RecordGCSRequest("download", metrics.StatusClassFromHTTP(0, err))
		return tailedChunkMeta{}, err
	}
	watchdog.Touch()

	if resp.StatusCode != http.StatusOK {
		body, _ := io.ReadAll(io.LimitReader(&progressReader{r: resp.Body, watchdog: watchdog}, 512))
		resp.Body.Close()
		if !s.client.IsS3() && s.client.effectiveGCSProtocol() == GCSProtocolAuto && !s.client.shouldUseGCSXML() &&
			isZonalOrRapidStorageJSONRejection(resp.StatusCode, string(body)) {
			s.client.markBucketUsesGCSXML()
			reqXML, xErr := buildTailReq(true)
			if xErr != nil {
				return tailedChunkMeta{}, xErr
			}
			resp, err = s.client.pickHTTPClient().Do(reqXML)
			if err != nil {
				err = s.client.redactClientError(watchdog.NormalizeError(err))
				metrics.Default().RecordGCSRequest("download", metrics.StatusClassFromHTTP(0, err))
				return tailedChunkMeta{}, err
			}
			watchdog.Touch()
			if resp.StatusCode != http.StatusOK {
				metrics.Default().RecordGCSRequest("download", metrics.StatusClassFromHTTP(resp.StatusCode, nil))
				xBody, _ := io.ReadAll(io.LimitReader(&progressReader{r: resp.Body, watchdog: watchdog}, 512))
				resp.Body.Close()
				ra, hasRA := parseRetryAfterHeader(resp.Header.Get("Retry-After"))
				return tailedChunkMeta{}, &gcsHTTPStatusError{
					Op:         "download",
					ObjectName: t.objectName,
					StatusCode: resp.StatusCode,
					Body:       s.client.redactClientText(string(xBody)),
					RetryAfter: ra,
					HasRetry:   hasRA,
				}
			}
		} else {
			metrics.Default().RecordGCSRequest("download", metrics.StatusClassFromHTTP(resp.StatusCode, nil))
			ra, hasRA := parseRetryAfterHeader(resp.Header.Get("Retry-After"))
			return tailedChunkMeta{}, &gcsHTTPStatusError{
				Backend:    s.client.storageLabel(),
				Op:         "download",
				ObjectName: t.objectName,
				StatusCode: resp.StatusCode,
				Body:       s.client.redactClientText(string(body)),
				RetryAfter: ra,
				HasRetry:   hasRA,
			}
		}
	}
	defer resp.Body.Close()

	wireCRCHasher := crc32.New(castagnoliTable)
	wireReader := &countingHashReader{
		r:   &progressReader{r: resp.Body, watchdog: watchdog},
		crc: wireCRCHasher,
	}

	var srcReader io.Reader = wireReader
	var dec *zstd.Decoder
	if t.encoding == ChunkEncodingZstd {
		dec = zstdDecoderPool.Get().(*zstd.Decoder)
		if resetErr := dec.Reset(wireReader); resetErr != nil {
			resetErr = watchdog.NormalizeError(resetErr)
			zstdDecoderPool.Put(dec)
			metrics.Default().RecordGCSRequest("download", metrics.StatusClassFromHTTP(0, resetErr))
			return tailedChunkMeta{}, fmt.Errorf("reset zstd decoder for %s: %w", t.objectName, resetErr)
		}
		defer func() {
			_ = dec.Reset(nil)
			zstdDecoderPool.Put(dec)
		}()
		srcReader = dec
	}

	// Buffer and verify wire length + X-Goog-Hash CRC32C in RAM BEFORE writing
	// to disk so truncated or corrupted HTTP responses never leave dirty bytes in staging.
	var pooledPtr *[]byte
	var stagingBuf []byte
	if maxPlain <= int64(DefaultChunkSize) {
		pooledPtr = liveTailChunkBufPool.Get().(*[]byte)
		stagingBuf = (*pooledPtr)[:0]
		defer liveTailChunkBufPool.Put(pooledPtr)
	} else {
		initCap := min(maxPlain, max(t.wireSize, int64(downloadWriteBlockSize)))
		stagingBuf = make([]byte, 0, int(initCap))
	}

	var written int64
	for {
		n, readErr := io.ReadFull(srcReader, buf)
		if n > 0 {
			written += int64(n)
			if written > maxPlain {
				metrics.Default().RecordGCSRequest("download", "transport_error")
				return tailedChunkMeta{}, fmt.Errorf("oversized decompressed live-tail chunk %s: exceeded %d bytes", t.objectName, maxPlain)
			}
			stagingBuf = append(stagingBuf, buf[:n]...)
		}
		if readErr == io.EOF || readErr == io.ErrUnexpectedEOF {
			break
		}
		if readErr != nil {
			readErr = s.client.redactClientError(watchdog.NormalizeError(readErr))
			metrics.Default().RecordGCSRequest("download", metrics.StatusClassFromHTTP(0, readErr))
			return tailedChunkMeta{}, readErr
		}
	}
	if wireReader.count != t.wireSize {
		metrics.Default().RecordGCSRequest("download", "transport_error")
		return tailedChunkMeta{}, watchdog.NormalizeError(
			fmt.Errorf("short live-tail read on %s: got %d wire bytes, want %d", t.objectName, wireReader.count, t.wireSize))
	}
	wireSum := wireCRCHasher.Sum32()
	if hdrCRC, ok := extractGoogHashCRC32C(resp.Header.Values("X-Goog-Hash")); ok && wireSum != hdrCRC {
		metrics.Default().RecordGCSRequest("download", "transport_error")
		return tailedChunkMeta{}, fmt.Errorf("live-tail CRC32C mismatch on %s: got %#08x, want %#08x", t.objectName, wireSum, hdrCRC)
	}
	if crcHdr := strings.TrimSpace(resp.Header.Get("X-Amz-Checksum-Crc32c")); crcHdr != "" {
		if hdrCRC, ok := decodeCRC32CBase64(crcHdr); ok && wireSum != hdrCRC {
			metrics.Default().RecordGCSRequest("download", "transport_error")
			return tailedChunkMeta{}, fmt.Errorf("live-tail CRC32C mismatch on %s: got %#08x, X-Amz-Checksum-Crc32c want %#08x", t.objectName, wireSum, hdrCRC)
		}
	}
	metrics.Default().RecordGCSRequest("download", "2xx")

	plainSum := wireSum
	if t.encoding == ChunkEncodingZstd {
		plainSum = crc32.Checksum(stagingBuf, castagnoliTable)
	}
	plainSHA := sha256.Sum256(stagingBuf)
	if len(stagingBuf) > 0 {
		if _, wErr := f.WriteAt(stagingBuf, t.offset); wErr != nil {
			return tailedChunkMeta{}, wErr
		}
	}
	return tailedChunkMeta{
		ObjectName: t.canonicalKey,
		RelPath:    t.relPath,
		Part:       t.part,
		Offset:     t.offset,
		Size:       written,
		Encoding:   t.encoding,
		CRC32C:     plainSum,
		HasCRC32C:  true,
		SHA256:     hex.EncodeToString(plainSHA[:]),
	}, nil
}

func promoteTailedDirectoryForTarget(localDir, contentUID, expectedContainer, expectedNamespace string, expectedChunkSize int64, log logr.Logger) (map[string]tailedChunkMeta, error) {
	tailDir := localDir + ".tailing"
	manifestPath := filepath.Join(tailDir, tailedManifestFileName)
	raw, err := os.ReadFile(manifestPath)
	if err != nil {
		if os.IsNotExist(err) {
			_ = os.RemoveAll(tailDir)
			return nil, nil
		}
		_ = os.RemoveAll(tailDir)
		return nil, err
	}
	var m tailedManifest
	if err := json.Unmarshal(raw, &m); err != nil {
		_ = os.RemoveAll(tailDir)
		return nil, err
	}
	if m.ContentUID != contentUID ||
		(expectedContainer != "" && m.ContainerName != "" && m.ContainerName != expectedContainer) ||
		(expectedNamespace != "" && m.Namespace != "" && m.Namespace != expectedNamespace) ||
		len(m.Chunks) == 0 ||
		(m.ChunkSize > 0 && expectedChunkSize > 0 && m.ChunkSize != expectedChunkSize) {
		_ = os.RemoveAll(tailDir)
		return nil, nil
	}
	validatedChunks := make(map[string]tailedChunkMeta, len(m.Chunks))
	for k, tc := range m.Chunks {
		cleanRel, relErr := validateSnapshotRelPath(tc.RelPath)
		if relErr != nil {
			_ = os.RemoveAll(tailDir)
			return nil, fmt.Errorf("invalid relative path in live-tail manifest: %w", relErr)
		}
		tc.RelPath = cleanRel
		validatedChunks[k] = tc
	}
	_ = os.Remove(manifestPath)
	if err := unmountAndRemoveExistingLocalDir(localDir); err != nil {
		_ = os.RemoveAll(tailDir)
		return nil, err
	}
	if err := os.MkdirAll(filepath.Dir(localDir), 0o755); err != nil {
		_ = os.RemoveAll(tailDir)
		return nil, err
	}
	if err := os.Rename(tailDir, localDir); err != nil {
		_ = os.RemoveAll(tailDir)
		return nil, err
	}
	log.Info("Promoted live-tailed snapshot chunks into restore staging directory",
		"contentUID", contentUID,
		"localDir", localDir,
		"promoted_chunks", len(validatedChunks),
	)
	return validatedChunks, nil
}
