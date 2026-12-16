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
	"crypto/tls"
	"encoding/base64"
	"encoding/binary"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"hash/crc32"
	"io"
	"io/fs"
	mathrand "math/rand/v2"
	"net"
	"net/http"
	"net/url"
	"os"
	"path/filepath"
	"runtime"
	"runtime/debug"
	"slices"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"syscall"
	"time"

	"github.com/go-logr/logr"
	"golang.org/x/sys/unix"

	"github.com/gke-labs/hibernaut/pkg/metrics"
)

const (
	DefaultConcurrency                       = 64
	DefaultDownloadConcurrency               = 96
	DefaultLiveTailActiveWorkers             = 12
	DefaultLiveTailYieldWorkers              = 4
	DefaultLiveTailMinLagChunks              = 32
	DefaultLiveTailPromoteWait               = 300 * time.Millisecond
	DefaultChunkSize                         = 64 * 1024 * 1024 // 64 MiB default chunk size (configurable via GCS_CHUNK_SIZE_MIB)
	DefaultHTTPTransports                    = 16               // Sharded HTTP/1.1 connection pools across NIC queues
	DefaultTCPBufferMiB                      = 0                // 0 leaves SO_SNDBUF/SO_RCVBUF unset so Linux tcp_wmem/tcp_rmem autotuning scales freely
	DefaultMaxCompressedInflightMiB          = 16384            // 16 GiB cap on concurrent unpooled compressed upload slices on >= 1 TiB hosts
	DefaultRetryMaxAttempts                  = 12               // Generous attempt cap within caller ctx deadline
	DefaultRetryBaseDelay                    = 200 * time.Millisecond
	DefaultRetryMaxDelay                     = 5 * time.Second
	DefaultMaxAuthRefreshRetries             = 2
	DefaultUploadStallTimeout                = 15 * time.Second
	DefaultDownloadStallTimeout              = 20 * time.Second
	DefaultResponseHeaderTimeout             = 20 * time.Second
	DefaultTailHedgeMaxRemaining             = 16
	DefaultTailHedgeMinDelay                 = 1000 * time.Millisecond
	DefaultSkipSidecarHolePunchMinAvailBytes = 256 * 1024 * 1024 * 1024       // Skip tmpfs FALLOC_FL_PUNCH_HOLE lock contention when >= 256 GiB MemAvailable remains
	MaxCarrierNodeHeadroomReserveBytes       = int64(68 * 1024 * 1024 * 1024) // 68 GiB hard upper bound on host_carrier.rs node headroom reserve across MAX_UPLOADER_RESERVE_MIB=65536 + 16 peers (22 GiB on >=1 TiB hosts; << 256 GiB hole-punch threshold)
	uploadFileReadBufSize                    = 4 * 1024 * 1024                // 4 MiB pooled pread block size for file-backed uploads
	downloadWriteBlockSize                   = 4 * 1024 * 1024                // 4 MiB userspace block size
	maxGCSMetadataResponseBytes              = 64 * 1024                      // 64 KiB cap for GCS object metadata JSON responses
	maxRetryAfterWait                        = 30 * time.Second
	StreamModePageServerSidecar              = "page-server+sidecar-carriers"
	sidecarPollInterval                      = 25 * time.Millisecond
	indexFileName                            = "gcs-index.json"
	inProgressFileName                       = "in-progress.json"
	stagedMarkerFileName                     = ".gcs-staged.json"
	invalidatedMarkerFileName                = ".gcs-invalidated"
	defaultGCSBaseURL                        = "https://storage.googleapis.com"
)

// ErrPreconditionFailed indicates GCS rejected an operation due to an unmet generation
// precondition (HTTP 412, such as ifGenerationMatch=0 when the object already exists).
var ErrPreconditionFailed = errors.New("gcs precondition failed")

// ErrManifestNotFound indicates manifest.yaml has not been uploaded to GCS yet.
var ErrManifestNotFound = errors.New("checkpoint manifest not found in GCS")

// ErrSnapshotQuotaExhausted indicates object storage rejected a transfer because a
// bucket or project storage quota (such as Zonal Rapid storage class bytes) is exhausted.
var ErrSnapshotQuotaExhausted = errors.New("gcs snapshot storage quota exhausted")

// IsQuotaExhausted reports whether err indicates a non-retryable storage quota exhaustion
// error such as Zonal Rapid storage class byte quota exhaustion.
func IsQuotaExhausted(err error) bool {
	return errors.Is(err, ErrSnapshotQuotaExhausted)
}

func isRapidZonalQuotaExhausted(statusCode int, body string) bool {
	if statusCode != http.StatusTooManyRequests {
		return false
	}
	lower := strings.ToLower(body)
	if strings.Contains(lower, "rapid_zonal_bytes") ||
		strings.Contains(lower, "rapid storage class byte") {
		return true
	}
	return strings.Contains(lower, "rapid") &&
		strings.Contains(lower, "byte") &&
		strings.Contains(lower, "quota") &&
		(strings.Contains(lower, "exceeded") || strings.Contains(lower, "exhausted"))
}

var castagnoliTable = crc32.MakeTable(crc32.Castagnoli)

func parseBoolEnv(key string, defaultVal bool) bool {
	raw := strings.TrimSpace(os.Getenv(key))
	if raw == "" {
		return defaultVal
	}
	switch strings.ToLower(raw) {
	case "1", "true", "yes", "on":
		return true
	case "0", "false", "no", "off":
		return false
	default:
		return defaultVal
	}
}

const (
	smallNICChunkSize = 32 * 1024 * 1024 // 32 MiB default chunk size on <= 50 Gbps NIC hosts
)

func isIgnoredVirtualNICName(name string) bool {
	n := strings.ToLower(strings.TrimSpace(name))
	if n == "" || n == "lo" {
		return true
	}
	for _, prefix := range []string{
		"docker",
		"veth",
		"cbr",
		"cni",
		"flannel",
		"cali",
		"cilium",
		"tun",
		"tap",
		"virbr",
		"kube",
		"dummy",
	} {
		if strings.HasPrefix(n, prefix) {
			return true
		}
	}
	return false
}

// detectNICSpeedMbpsFromSysfs scans sysfsNetDirs in order (for example /host/sys/class/net
// then /sys/class/net), ignores loopback/virtual/container interfaces and down links,
// requires a physical/PCIe/virtio/gVNIC device entry, and returns the maximum positive link
// speed in Mbps across qualifying interfaces (never summing across multi-NIC GPUDirect-TCPXO
// adapters). It returns 0 if no qualifying positive speed is readable.
func detectNICSpeedMbpsFromSysfs(sysfsNetDirs ...string) int {
	for _, sysfsDir := range sysfsNetDirs {
		if strings.TrimSpace(sysfsDir) == "" {
			continue
		}
		entries, err := os.ReadDir(sysfsDir)
		if err != nil {
			continue
		}
		maxMbps := 0
		for _, ent := range entries {
			name := ent.Name()
			if isIgnoredVirtualNICName(name) {
				continue
			}
			ifaceDir := filepath.Join(sysfsDir, name)
			info, statErr := os.Stat(ifaceDir)
			if statErr != nil || !info.IsDir() {
				continue
			}
			if _, devErr := os.Lstat(filepath.Join(ifaceDir, "device")); devErr != nil {
				continue
			}
			if rawState, stateErr := os.ReadFile(filepath.Join(ifaceDir, "operstate")); stateErr == nil {
				if strings.EqualFold(strings.TrimSpace(string(rawState)), "down") {
					continue
				}
			}
			rawSpeed, speedErr := os.ReadFile(filepath.Join(ifaceDir, "speed"))
			if speedErr != nil {
				continue
			}
			speedVal, parseErr := strconv.ParseInt(strings.TrimSpace(string(rawSpeed)), 10, 64)
			if parseErr != nil || speedVal <= 0 || speedVal > 100_000_000 {
				continue
			}
			if int(speedVal) > maxMbps {
				maxMbps = int(speedVal)
			}
		}
		if maxMbps > 0 {
			return maxMbps
		}
	}
	return 0
}

var (
	hostNICSpeedOnce         sync.Once
	hostNICSpeedVal          int
	newClientAutotuneLogOnce sync.Once

	hostAutotuneProbeFn = func() (totalRAM int64, numCPU int, nicMbps int, hasRAM bool) {
		nic := detectHostNICSpeedMbps()
		var info unix.Sysinfo_t
		if err := unix.Sysinfo(&info); err != nil {
			return 0, runtime.NumCPU(), nic, false
		}
		return int64(info.Totalram) * int64(info.Unit), runtime.NumCPU(), nic, true
	}
)

func detectHostNICSpeedMbps() int {
	hostNICSpeedOnce.Do(func() {
		hostNICSpeedVal = detectNICSpeedMbpsFromSysfs("/host/sys/class/net", "/sys/class/net")
	})
	return hostNICSpeedVal
}

func defaultChunkSizeForNICSpeed(nicMbps int) int64 {
	if nicMbps > 0 && nicMbps <= 50_000 {
		return smallNICChunkSize
	}
	return DefaultChunkSize
}

func defaultChunkSizeForHost() int64 {
	_, _, nicMbps, _ := hostAutotuneProbeFn()
	return defaultChunkSizeForNICSpeed(nicMbps)
}

func autotuneConcurrency(totalRAM int64, numCPU, nicMbps int) (int, int) {
	const (
		gib = int64(1024 * 1024 * 1024)
		tib = 1024 * gib
	)
	var baseUp, baseDL int
	switch {
	case totalRAM >= tib: // >= 1 TiB RAM (a3-highgpu-8g / a3-megagpu-8g / a3-ultragpu-8g / g4-standard-384)
		baseUp, baseDL = 352, 224
	case totalRAM >= 256*gib: // >= 256 GiB RAM (g2-standard-96 / a2)
		baseUp, baseDL = 96, 128
	default:
		baseUp, baseDL = DefaultConcurrency, DefaultDownloadConcurrency
	}
	if nicMbps <= 0 {
		return baseUp, baseDL
	}
	if numCPU <= 0 {
		numCPU = 1
	}
	if totalRAM >= tib {
		if nicMbps >= 200_000 && numCPU >= 192 {
			return 384, 256
		}
		return baseUp, baseDL
	}
	if totalRAM >= 256*gib {
		return baseUp, baseDL
	}
	// Preserve 64 (>= 10 Gbps) and 96 (>= 32 Gbps) worker floors
	// even on < 64 GiB RAM VMs whose NIC reports >= 10 Gbps in sysfs, relying on
	// compByteLimiter rather than worker-count clamping to bound heap residency. On GCE,
	// gVNIC reports 32000 Mbps on g2-standard-4 (96/96) and virtio_net reports an unknown
	// speed (-1), which takes the nicMbps <= 0 defaults instead.
	if nicMbps >= 32_000 {
		return max(baseUp, 96), max(baseDL, 96)
	}
	if nicMbps >= 10_000 {
		upConc := max(64, min(baseUp, numCPU*6))
		dlConc := max(64, min(baseDL, numCPU*8))
		return upConc, dlConc
	}
	upConc := min(baseUp, max(24, numCPU*6))
	dlConc := min(baseDL, max(32, numCPU*8))
	return upConc, dlConc
}

func defaultConcurrencyForHostWithNIC() (int, int, int) {
	totalRAM, numCPU, nicMbps, hasRAM := hostAutotuneProbeFn()
	if !hasRAM {
		if nicMbps <= 0 {
			return DefaultConcurrency, DefaultDownloadConcurrency, nicMbps
		}
		up, dl := autotuneConcurrency(0, numCPU, nicMbps)
		return up, dl, nicMbps
	}
	up, dl := autotuneConcurrency(totalRAM, numCPU, nicMbps)
	return up, dl, nicMbps
}

func defaultConcurrencyForHost() (int, int) {
	up, dl, _ := defaultConcurrencyForHostWithNIC()
	return up, dl
}

func defaultHTTPTransportsForHost() int {
	var info unix.Sysinfo_t
	if err := unix.Sysinfo(&info); err != nil {
		return DefaultHTTPTransports
	}
	totalRAM := int64(info.Totalram) * int64(info.Unit)
	if totalRAM >= 1024*1024*1024*1024 {
		return 32
	}
	return DefaultHTTPTransports
}

func defaultMaxCompressedInflightBytesForHost() int64 {
	var info unix.Sysinfo_t
	if err := unix.Sysinfo(&info); err != nil {
		return 2 * 1024 * 1024 * 1024
	}
	totalRAM := int64(info.Totalram) * int64(info.Unit)
	switch {
	case totalRAM >= 1024*1024*1024*1024: // >= 1 TiB RAM: 16 GiB cap across concurrent zstd uploads
		return DefaultMaxCompressedInflightMiB * 1024 * 1024
	case totalRAM >= 256*1024*1024*1024: // >= 256 GiB RAM: 4 GiB cap
		return 4 * 1024 * 1024 * 1024
	default: // < 256 GiB RAM: 2 GiB cap
		return 2 * 1024 * 1024 * 1024
	}
}

func encodeCRC32CBase64(sum uint32) string {
	var b [4]byte
	binary.BigEndian.PutUint32(b[:], sum)
	return base64.StdEncoding.EncodeToString(b[:])
}

func decodeCRC32CBase64(enc string) (uint32, bool) {
	raw, err := base64.StdEncoding.DecodeString(strings.TrimSpace(enc))
	if err != nil || len(raw) != 4 {
		return 0, false
	}
	return binary.BigEndian.Uint32(raw), true
}

func extractGoogHashCRC32C(headers []string) (uint32, bool) {
	for _, h := range headers {
		for _, part := range strings.Split(h, ",") {
			trimmed := strings.TrimSpace(part)
			if strings.HasPrefix(trimmed, "crc32c=") {
				if sum, ok := decodeCRC32CBase64(strings.TrimPrefix(trimmed, "crc32c=")); ok {
					return sum, true
				}
			}
		}
	}
	return 0, false
}

type FileEntry struct {
	RelPath          string      `json:"relPath"`
	Size             int64       `json:"size"`
	Mode             fs.FileMode `json:"mode"`
	Chunks           int         `json:"chunks"`
	Chunked          bool        `json:"chunked,omitempty"`
	LinkTarget       string      `json:"linkTarget,omitempty"`
	CRC32C           uint32      `json:"crc32c,omitempty"`
	SHA256           string      `json:"sha256,omitempty"`
	ChunkCRC32Cs     []uint32    `json:"chunkCrc32cs,omitempty"`
	ChunkSHA256s     []string    `json:"chunkSha256s,omitempty"`
	ChunkEncodings   []string    `json:"chunkEncodings,omitempty"`
	ChunkStoredSizes []int64     `json:"chunkStoredSizes,omitempty"`
}

type SnapshotIndex struct {
	ContentUID    string      `json:"contentUID"`
	ContainerName string      `json:"containerName"`
	Namespace     string      `json:"namespace,omitempty"`
	ChunkSize     int64       `json:"chunkSize"`
	TotalBytes    int64       `json:"totalBytes"`
	TotalChunks   int         `json:"totalChunks"`
	Files         []FileEntry `json:"files"`
	CreatedAt     time.Time   `json:"createdAt"`
	HMACKeyID     string      `json:"hmacKeyId,omitempty"`
	HMACSHA256    string      `json:"hmacSha256,omitempty"`
}

type canonicalSnapshotIndex struct {
	ContentUID    string      `json:"contentUID"`
	ContainerName string      `json:"containerName"`
	Namespace     string      `json:"namespace,omitempty"`
	ChunkSize     int64       `json:"chunkSize"`
	TotalBytes    int64       `json:"totalBytes"`
	TotalChunks   int         `json:"totalChunks"`
	Files         []FileEntry `json:"files"`
}

// ComputeSnapshotIndexHMAC returns the hex-encoded HMAC-SHA256 digest over the
// canonical snapshot index metadata and file/chunk CRC32C and SHA-256 table (including manifest.yaml).
func ComputeSnapshotIndexHMAC(idx SnapshotIndex, key []byte) (string, error) {
	if len(key) == 0 {
		return "", fmt.Errorf("empty manifest HMAC key")
	}
	files := slices.Clone(idx.Files)
	slices.SortFunc(files, func(a, b FileEntry) int {
		return strings.Compare(a.RelPath, b.RelPath)
	})
	canon := canonicalSnapshotIndex{
		ContentUID:    idx.ContentUID,
		ContainerName: idx.ContainerName,
		Namespace:     idx.Namespace,
		ChunkSize:     idx.ChunkSize,
		TotalBytes:    idx.TotalBytes,
		TotalChunks:   idx.TotalChunks,
		Files:         files,
	}
	payload, err := json.Marshal(canon)
	if err != nil {
		return "", fmt.Errorf("marshal canonical snapshot index: %w", err)
	}
	mac := hmac.New(sha256.New, key)
	_, _ = mac.Write(payload)
	return hex.EncodeToString(mac.Sum(nil)), nil
}

// DeriveHMACKeyID returns a deterministic 16-hex-char identifier for key without exposing key bytes.
func DeriveHMACKeyID(key []byte) string {
	if len(key) == 0 {
		return ""
	}
	sum := sha256.Sum256(key)
	return hex.EncodeToString(sum[:8])
}

type InProgressSnapshot struct {
	ContentUID    string    `json:"contentUID"`
	ContainerName string    `json:"containerName"`
	Namespace     string    `json:"namespace,omitempty"`
	Bucket        string    `json:"bucket,omitempty"`
	ChunkSize     int64     `json:"chunkSize"`
	StartedAt     time.Time `json:"startedAt"`
}

type stagedMarker struct {
	ContentUID    string    `json:"contentUID"`
	ContainerName string    `json:"containerName"`
	Bucket        string    `json:"bucket,omitempty"`
	TotalBytes    int64     `json:"totalBytes"`
	TotalFiles    int       `json:"totalFiles"`
	StagedAt      time.Time `json:"stagedAt"`
}

type TransferStats struct {
	StreamMode            string
	TotalBytes            int64
	StoredBytes           int64
	TotalFiles            int
	TotalChunks           int
	StreamedChunks        int
	ZeroChunksElided      int
	CompressedChunks      int
	RawChunks             int
	CarrierRawFallbacks   int
	TailHedgedChunks      int
	TailedChunksReused    int
	TailedBytesReused     int64
	MmapUsed              bool
	SpilloverUsed         bool
	Interleaved           bool
	CRC32CVerified        bool
	Duration              time.Duration
	TailDuration          time.Duration
	PromotionWaitDuration time.Duration
	ThroughputMBps        float64
	NetDownloadMBps       float64
}

type tokenState struct {
	mu                  sync.RWMutex
	cachedToken         string
	tokenExpiry         time.Time
	tokenRawExpiry      time.Time
	wiConfig            *WorkloadIdentityConfig
	mintBoundToken      func(ctx context.Context, audience string) (string, error)
	httpClient          *http.Client
	kubeHTTPClient      *http.Client
	kubeHasCustomCA     bool
	kubeCAHash          [32]byte
	inFlight            *tokenRefreshCall
	configGen           uint64
	proactiveTriggered  bool
	proactiveRetryAfter time.Time
	bgWG                sync.WaitGroup
}

type Client struct {
	Provider                          string
	Protocol                          string
	S3                                S3Config
	AllowLoopbackEndpointForTest      bool
	Bucket                            string
	Prefix                            string
	Namespace                         string
	NamespaceIsolation                bool
	BaseURL                           string
	ProcMeminfoPath                   string
	EphemeralStagingBasePath          string
	Concurrency                       int
	DownloadConcurrency               int
	LiveTailActiveWorkers             int
	LiveTailMinLagChunks              int
	LiveTailPromoteWait               time.Duration
	ChunkSize                         int64
	MaxCompressedInflightBytes        int64
	LiveTailEnabled                   bool
	ChunkCompressionEnabled           bool
	SidecarHolePunchEnabled           bool
	SkipSidecarHolePunchMinAvailBytes int64
	ManifestHMACKey                   []byte
	ManifestHMACKeyID                 string
	PreviousManifestHMACKey           []byte
	PreviousManifestHMACKeyID         string
	RequireSignedManifests            bool

	UploadStallTimeout    time.Duration
	DownloadStallTimeout  time.Duration
	RetryMaxAttempts      int
	RetryBaseDelay        time.Duration
	RetryMaxDelay         time.Duration
	TailHedgeDelay        time.Duration
	TailHedgeMaxRemaining int

	endpointErr     error
	endpointFromEnv bool
	xmlBuckets      *sync.Map
	tcpBufferBytes  int
	nicSpeedMbps    int
	httpClient      *http.Client
	httpClients     []*http.Client
	nextClientIdx   atomic.Uint64

	tokenPtr atomic.Pointer[tokenState]
	tailReg  atomic.Pointer[liveTailRegistry]
}

// NICSpeedMbps returns the detected physical/virtual NIC link speed in Mbps captured
// when this Client was initialized (or 0 if sysfs link speed was unavailable).
func (c *Client) NICSpeedMbps() int {
	if c == nil {
		return 0
	}
	return c.nicSpeedMbps
}

// TCPBufferBytes returns the explicit SO_RCVBUF / SO_SNDBUF socket buffer override
// in bytes configured on this Client, or 0 when Linux kernel TCP autotuning is active.
func (c *Client) TCPBufferBytes() int {
	if c == nil {
		return 0
	}
	return c.tcpBufferBytes
}

// HTTPTransportCount returns the number of independent HTTP transport shards configured
// on this Client.
func (c *Client) HTTPTransportCount() int {
	if c == nil {
		return 0
	}
	if len(c.httpClients) > 0 {
		return len(c.httpClients)
	}
	if c.httpClient != nil {
		return 1
	}
	return 0
}

func newHTTPClient(tcpBufBytes int, enableHTTP2 bool) *http.Client {
	return newHTTPClientWithLoopbackPolicy(tcpBufBytes, enableHTTP2, func() bool { return true })
}

func newHTTPClientWithLoopbackPolicy(tcpBufBytes int, enableHTTP2 bool, allowLoopback func() bool) *http.Client {
	dialer := &net.Dialer{
		Timeout:   30 * time.Second,
		KeepAlive: 30 * time.Second,
		Control: func(_, address string, _ syscall.RawConn) error {
			host, _, err := net.SplitHostPort(address)
			if err != nil {
				return fmt.Errorf("storage endpoint SSRF protection: invalid dial address %q", address)
			}
			// Strip optional IPv6 zone identifier before parsing.
			if idx := strings.IndexByte(host, '%'); idx >= 0 {
				host = host[:idx]
			}
			ip := net.ParseIP(host)
			if blocked, reason := isBlockedDialIP(ip); blocked {
				return fmt.Errorf("storage endpoint SSRF protection: %s", reason)
			}
			if ip4 := ip.To4(); ip4 != nil {
				ip = ip4
			}
			if ip.IsLoopback() && (allowLoopback == nil || !allowLoopback()) {
				return fmt.Errorf("storage endpoint SSRF protection: loopback IP %q is blocked in production", ip.String())
			}
			return nil
		},
	}
	tr := &http.Transport{
		DialContext: func(ctx context.Context, network, addr string) (net.Conn, error) {
			conn, err := dialer.DialContext(ctx, network, addr)
			if err != nil {
				return nil, err
			}
			if tcpConn, ok := conn.(*net.TCPConn); ok {
				_ = tcpConn.SetNoDelay(true)
				if tcpBufBytes > 0 {
					_ = tcpConn.SetReadBuffer(tcpBufBytes)
					_ = tcpConn.SetWriteBuffer(tcpBufBytes)
				}
			}
			return conn, nil
		},
		MaxIdleConns:          256,
		MaxIdleConnsPerHost:   256,
		MaxConnsPerHost:       256,
		IdleConnTimeout:       90 * time.Second,
		TLSHandshakeTimeout:   15 * time.Second,
		ResponseHeaderTimeout: DefaultResponseHeaderTimeout,
		WriteBufferSize:       1024 * 1024,
		ReadBufferSize:        1024 * 1024,
		ForceAttemptHTTP2:     enableHTTP2,
	}
	if !enableHTTP2 {
		// Disable HTTP/2 single-connection multiplexing by default so each concurrent
		// worker gets its own dedicated TCP socket and NIC queue across multi-Gbps VM links.
		tr.TLSNextProto = make(map[string]func(authority string, c *tls.Conn) http.RoundTripper)
	}
	return &http.Client{
		Transport: tr,
		CheckRedirect: func(req *http.Request, via []*http.Request) error {
			if len(via) >= 5 {
				return fmt.Errorf("storage endpoint SSRF protection: stopped after 5 redirects")
			}
			if req == nil || req.URL == nil {
				return fmt.Errorf("storage endpoint SSRF protection: empty redirect URL")
			}
			scheme := strings.ToLower(strings.TrimSpace(req.URL.Scheme))
			if scheme != "https" && scheme != "http" {
				return fmt.Errorf("storage endpoint SSRF protection: unsupported redirect scheme %q", req.URL.Scheme)
			}
			if len(via) > 0 && via[0].URL != nil && strings.EqualFold(via[0].URL.Scheme, "https") && scheme != "https" {
				return fmt.Errorf("storage endpoint SSRF protection: refusing https-to-http redirect")
			}
			allowLB := allowLoopback != nil && allowLoopback()
			if len(via) > 0 && via[0].URL != nil && !isLoopbackHost(via[0].URL.Hostname()) && isLoopbackHost(req.URL.Hostname()) {
				return fmt.Errorf("storage endpoint SSRF protection: refusing redirect from non-loopback host to loopback host %q", req.URL.Hostname())
			}
			if blocked, reason := isBlockedMetadataOrLinkLocalHost(req.URL.Hostname(), allowLB); blocked {
				return fmt.Errorf("storage endpoint SSRF protection: redirect blocked: %s", reason)
			}
			if len(via) > 0 && via[0].URL != nil && !strings.EqualFold(req.URL.Host, via[0].URL.Host) {
				req.Header.Del("Authorization")
				req.Header.Del("X-Amz-Security-Token")
			}
			return nil
		},
	}
}

// ValidateBucketName verifies that bucket is a syntactically valid GCS bucket name
// and not an unreplaced install manifest placeholder such as "<YOUR_GCS_SNAPSHOT_BUCKET>".
func ValidateBucketName(bucket string) error {
	b := strings.TrimSpace(bucket)
	if b == "" {
		return newPermanentStorageConfigError(fmt.Errorf("GCS bucket name is empty"))
	}
	if strings.ContainsAny(b, "<>") {
		return newPermanentStorageConfigError(fmt.Errorf("GCS bucket name %q appears to be an unreplaced placeholder", b))
	}
	if strings.HasPrefix(strings.ToLower(b), "gs://") || strings.HasPrefix(strings.ToLower(b), "s3://") {
		return newPermanentStorageConfigError(fmt.Errorf("GCS bucket name %q must not include gs:// or s3:// scheme", b))
	}
	if len(b) < 3 || len(b) > 222 {
		return newPermanentStorageConfigError(fmt.Errorf("GCS bucket name %q length must be between 3 and 222 characters", b))
	}
	isAlnumLower := func(ch byte) bool {
		return (ch >= 'a' && ch <= 'z') || (ch >= '0' && ch <= '9')
	}
	if !isAlnumLower(b[0]) || !isAlnumLower(b[len(b)-1]) {
		return newPermanentStorageConfigError(fmt.Errorf("GCS bucket name %q must start and end with a lowercase letter or digit", b))
	}
	if strings.Contains(b, "..") {
		return newPermanentStorageConfigError(fmt.Errorf("GCS bucket name %q must not contain consecutive dots", b))
	}
	for _, label := range strings.Split(b, ".") {
		if len(label) < 1 || len(label) > 63 {
			return newPermanentStorageConfigError(fmt.Errorf("GCS bucket name %q has dot-separated label outside 1 to 63 characters", b))
		}
	}
	for i := 0; i < len(b); i++ {
		ch := b[i]
		if !isAlnumLower(ch) && ch != '-' && ch != '_' && ch != '.' {
			return newPermanentStorageConfigError(fmt.Errorf("GCS bucket name %q contains invalid character %q", b, ch))
		}
	}
	return nil
}

func NewClient(bucket, prefix string) *Client {
	concurrency, dlConcurrency, nicMbps := defaultConcurrencyForHostWithNIC()
	for _, envKey := range []string{"GCS_UPLOAD_CONCURRENCY", "GCS_CONCURRENCY"} {
		if envConc := strings.TrimSpace(os.Getenv(envKey)); envConc != "" {
			if parsed, err := strconv.Atoi(envConc); err == nil && parsed > 0 {
				concurrency = parsed
				break
			}
		}
	}
	if envDLConc := strings.TrimSpace(os.Getenv("GCS_DOWNLOAD_CONCURRENCY")); envDLConc != "" {
		if parsed, err := strconv.Atoi(envDLConc); err == nil && parsed > 0 {
			dlConcurrency = parsed
		}
	}
	chunkSize := int64(DefaultChunkSize)
	if envChunkMiB := strings.TrimSpace(os.Getenv("GCS_CHUNK_SIZE_MIB")); envChunkMiB != "" {
		if parsed, err := strconv.ParseInt(envChunkMiB, 10, 64); err == nil {
			if parsed == 0 {
				chunkSize = defaultChunkSizeForNICSpeed(nicMbps)
			} else if parsed > 0 {
				chunkSize = parsed * 1024 * 1024
			}
		}
	}
	var maxCompressedBytes int64
	if envMaxCompMiB := strings.TrimSpace(os.Getenv("GCS_MAX_COMPRESSED_INFLIGHT_MIB")); envMaxCompMiB != "" {
		if parsed, err := strconv.ParseInt(envMaxCompMiB, 10, 64); err == nil && parsed > 0 {
			maxCompressedBytes = parsed * 1024 * 1024
		}
	}
	numTransports := defaultHTTPTransportsForHost()
	if envTransports := os.Getenv("GCS_HTTP_TRANSPORTS"); envTransports != "" {
		if parsed, err := strconv.Atoi(envTransports); err == nil && parsed > 0 {
			numTransports = parsed
		}
	}
	tcpBufMiB := DefaultTCPBufferMiB
	if envTCPMiB := strings.TrimSpace(os.Getenv("GCS_TCP_BUFFER_MIB")); envTCPMiB != "" {
		if parsed, err := strconv.Atoi(envTCPMiB); err == nil && parsed >= 0 && parsed <= 128 {
			tcpBufMiB = parsed
		}
	}
	tcpBufBytes := tcpBufMiB * 1024 * 1024
	enableHTTP2 := parseBoolEnv("GCS_HTTP2", false)
	provider := normalizeStorageProvider(os.Getenv("HIBERNAUT_STORAGE_PROVIDER"))
	protocol := normalizeGCSProtocol(os.Getenv("GCS_PROTOCOL"))
	s3Cfg := loadS3ConfigFromEnv()
	rawGCSEndpoint := strings.TrimSpace(os.Getenv("GCS_ENDPOINT"))
	baseURL := rawGCSEndpoint
	if baseURL == "" {
		baseURL = defaultGCSBaseURL
	}
	var endpointErr error
	endpointFromEnv := false
	if provider == StorageProviderS3 {
		if s3Cfg.Endpoint != "" {
			endpointFromEnv = true
			endpointErr = ValidateStorageEndpointURL(s3Cfg.Endpoint, s3Cfg.AllowInsecureHTTP, false)
		}
	} else if rawGCSEndpoint != "" {
		endpointFromEnv = true
		endpointErr = ValidateStorageEndpointURL(rawGCSEndpoint, false, false)
	}
	liveTailWorkers := DefaultLiveTailActiveWorkers
	for _, envKey := range []string{"HIBERNAUT_LIVETAIL_CONCURRENCY", "HIBERNAUT_LIVETAIL_ACTIVE_WORKERS"} {
		if envLTWorkers := strings.TrimSpace(os.Getenv(envKey)); envLTWorkers != "" {
			if parsed, err := strconv.Atoi(envLTWorkers); err == nil && parsed > 0 {
				liveTailWorkers = parsed
				break
			}
		}
	}
	liveTailMinLag := DefaultLiveTailMinLagChunks
	if envLTLag := strings.TrimSpace(os.Getenv("HIBERNAUT_LIVETAIL_MIN_LAG_CHUNKS")); envLTLag != "" {
		if parsed, err := strconv.Atoi(envLTLag); err == nil && parsed >= 0 {
			liveTailMinLag = parsed
		}
	}
	liveTailPromoteWait := DefaultLiveTailPromoteWait
	if envWaitMS := strings.TrimSpace(os.Getenv("HIBERNAUT_LIVETAIL_PROMOTE_WAIT_MS")); envWaitMS != "" {
		if parsed, err := strconv.ParseInt(envWaitMS, 10, 64); err == nil {
			if parsed <= 0 {
				liveTailPromoteWait = -1
			} else {
				liveTailPromoteWait = time.Duration(parsed) * time.Millisecond
			}
		}
	}
	uploadStall := DefaultUploadStallTimeout
	downloadStall := DefaultDownloadStallTimeout
	if envStall := strings.TrimSpace(os.Getenv("GCS_STALL_TIMEOUT_SECONDS")); envStall != "" {
		if secs, err := strconv.ParseFloat(envStall, 64); err == nil && secs > 0 {
			d := time.Duration(secs * float64(time.Second))
			uploadStall = d
			downloadStall = d
		}
	}
	retryMaxAttempts := DefaultRetryMaxAttempts
	if envMaxAttempts := strings.TrimSpace(os.Getenv("GCS_MAX_RETRY_ATTEMPTS")); envMaxAttempts != "" {
		if parsed, err := strconv.Atoi(envMaxAttempts); err == nil && parsed > 0 {
			retryMaxAttempts = parsed
		}
	}
	var tailHedgeDelay time.Duration
	if envHedgeMS := strings.TrimSpace(os.Getenv("GCS_TAIL_HEDGE_DELAY_MS")); envHedgeMS != "" {
		if parsed, err := strconv.ParseInt(envHedgeMS, 10, 64); err == nil && parsed > 0 {
			tailHedgeDelay = time.Duration(parsed) * time.Millisecond
		}
	}
	skipPunchMinAvail := int64(DefaultSkipSidecarHolePunchMinAvailBytes)
	if envSkipPunchGiB := strings.TrimSpace(os.Getenv("HIBERNAUT_SKIP_SIDECAR_HOLE_PUNCH_MIN_AVAIL_GIB")); envSkipPunchGiB != "" {
		if parsed, err := strconv.ParseInt(envSkipPunchGiB, 10, 64); err == nil {
			if parsed <= 0 {
				skipPunchMinAvail = -1
			} else {
				skipPunchMinAvail = parsed * 1024 * 1024 * 1024
			}
		}
	}
	c := &Client{
		Provider:                          provider,
		Protocol:                          protocol,
		S3:                                s3Cfg,
		Bucket:                            bucket,
		Prefix:                            prefix,
		NamespaceIsolation:                parseBoolEnv("GCS_NAMESPACE_ISOLATION", true),
		BaseURL:                           strings.TrimRight(baseURL, "/"),
		EphemeralStagingBasePath:          strings.TrimSpace(os.Getenv("HIBERNAUT_EPHEMERAL_STAGING_DIR")),
		Concurrency:                       concurrency,
		DownloadConcurrency:               dlConcurrency,
		LiveTailActiveWorkers:             liveTailWorkers,
		LiveTailMinLagChunks:              liveTailMinLag,
		LiveTailPromoteWait:               liveTailPromoteWait,
		ChunkSize:                         chunkSize,
		MaxCompressedInflightBytes:        maxCompressedBytes,
		LiveTailEnabled:                   parseBoolEnv("HIBERNAUT_LIVE_CHUNK_TAILING", true),
		ChunkCompressionEnabled:           parseBoolEnv("HIBERNAUT_CHUNK_COMPRESSION", true),
		SidecarHolePunchEnabled:           parseBoolEnv("HIBERNAUT_SIDECAR_HOLE_PUNCH", true),
		SkipSidecarHolePunchMinAvailBytes: skipPunchMinAvail,
		RequireSignedManifests:            parseBoolEnv("GCS_REQUIRE_SIGNED_MANIFESTS", true),
		UploadStallTimeout:                uploadStall,
		DownloadStallTimeout:              downloadStall,
		RetryMaxAttempts:                  retryMaxAttempts,
		RetryBaseDelay:                    DefaultRetryBaseDelay,
		RetryMaxDelay:                     DefaultRetryMaxDelay,
		TailHedgeDelay:                    tailHedgeDelay,
		TailHedgeMaxRemaining:             DefaultTailHedgeMaxRemaining,
		endpointErr:                       endpointErr,
		endpointFromEnv:                   endpointFromEnv,
		xmlBuckets:                        &sync.Map{},
		tcpBufferBytes:                    tcpBufBytes,
		nicSpeedMbps:                      nicMbps,
	}
	clients := make([]*http.Client, numTransports)
	for i := range clients {
		clients[i] = newHTTPClientWithLoopbackPolicy(tcpBufBytes, enableHTTP2, c.allowsLoopbackTransport)
	}
	c.httpClient = clients[0]
	c.httpClients = clients
	envPrimaryKey := strings.TrimSpace(os.Getenv("HIBERNAUT_MANIFEST_HMAC_KEY"))
	envPrevKey := strings.TrimSpace(os.Getenv("HIBERNAUT_PREVIOUS_MANIFEST_HMAC_KEY"))
	if envPrimaryKey != "" || envPrevKey != "" {
		c.SetManifestHMACKeys([]byte(envPrimaryKey), []byte(envPrevKey), c.RequireSignedManifests)
	}
	c.tokenPtr.Store(&tokenState{})
	c.tailReg.Store(newLiveTailRegistry())
	newClientAutotuneLogOnce.Do(func() {
		_, _ = fmt.Fprintf(os.Stderr,
			"gcsstore: initialized client bucket=%s nic_speed_mbps=%d upload_workers=%d download_workers=%d chunk_size_mib=%d\n",
			bucket, nicMbps, concurrency, dlConcurrency, chunkSize/(1024*1024))
	})
	return c
}

func (c *Client) chunkSHA256Enabled() bool {
	return parseBoolEnv("HIBERNAUT_CHUNK_SHA256", true)
}

// SetManifestHMACKey configures HMAC-SHA256 signing and verification for SnapshotIndex
// commit markers (gcs-index.json), cryptographically binding manifest.yaml and every
// chunk CRC32C and SHA-256 digest in GCS.
func (c *Client) SetManifestHMACKey(key []byte, requireSigned bool) {
	if c == nil {
		return
	}
	if len(key) == 0 {
		c.ManifestHMACKey = nil
		c.ManifestHMACKeyID = ""
		c.RequireSignedManifests = requireSigned
		return
	}
	c.ManifestHMACKey = slices.Clone(key)
	c.ManifestHMACKeyID = DeriveHMACKeyID(key)
	c.RequireSignedManifests = requireSigned
}

// SetManifestHMACKeys configures primary and optional previous (key-rotation) HMAC-SHA256
// keys for SnapshotIndex commit markers. Uploads sign with primary when non-empty; downloads
// verify against both primary and previous keys while failing closed on untrusted key IDs.
func (c *Client) SetManifestHMACKeys(primary, previous []byte, requireSigned bool) {
	if c == nil {
		return
	}
	if len(primary) == 0 {
		c.ManifestHMACKey = nil
		c.ManifestHMACKeyID = ""
	} else {
		c.ManifestHMACKey = slices.Clone(primary)
		c.ManifestHMACKeyID = DeriveHMACKeyID(primary)
	}
	if len(previous) == 0 {
		c.PreviousManifestHMACKey = nil
		c.PreviousManifestHMACKeyID = ""
	} else {
		c.PreviousManifestHMACKey = slices.Clone(previous)
		c.PreviousManifestHMACKeyID = DeriveHMACKeyID(previous)
	}
	c.RequireSignedManifests = requireSigned
}

func (c *Client) verifySnapshotIndexSignature(idx SnapshotIndex) error {
	if c == nil {
		return nil
	}
	sig := strings.ToLower(strings.TrimSpace(idx.HMACSHA256))
	if sig == "" {
		if c.RequireSignedManifests {
			return fmt.Errorf("snapshot %s index missing required HMAC-SHA256 signature", idx.ContentUID)
		}
		return nil
	}

	hasPrimary := len(c.ManifestHMACKey) > 0
	hasPrev := len(c.PreviousManifestHMACKey) > 0
	if !hasPrimary && !hasPrev {
		if c.RequireSignedManifests {
			return fmt.Errorf("snapshot %s index requires HMAC-SHA256 verification, but no manifest HMAC key is configured", idx.ContentUID)
		}
		return nil
	}

	primaryID := c.ManifestHMACKeyID
	if hasPrimary && primaryID == "" {
		primaryID = DeriveHMACKeyID(c.ManifestHMACKey)
	}
	prevID := c.PreviousManifestHMACKeyID
	if hasPrev && prevID == "" {
		prevID = DeriveHMACKeyID(c.PreviousManifestHMACKey)
	}

	idxKeyID := strings.TrimSpace(idx.HMACKeyID)
	var candidates [][]byte
	if idxKeyID != "" {
		if hasPrimary && idxKeyID == primaryID {
			candidates = append(candidates, c.ManifestHMACKey)
		}
		if hasPrev && idxKeyID == prevID {
			candidates = append(candidates, c.PreviousManifestHMACKey)
		}
		if len(candidates) == 0 {
			return fmt.Errorf("snapshot %s index signed with untrusted keyId %q", idx.ContentUID, idxKeyID)
		}
	} else {
		if hasPrimary {
			candidates = append(candidates, c.ManifestHMACKey)
		}
		if hasPrev {
			candidates = append(candidates, c.PreviousManifestHMACKey)
		}
	}

	for _, key := range candidates {
		expected, err := ComputeSnapshotIndexHMAC(idx, key)
		if err != nil {
			return err
		}
		if hmac.Equal([]byte(sig), []byte(expected)) {
			return nil
		}
	}
	return fmt.Errorf("snapshot %s index HMAC-SHA256 verification failed: manifest or chunk index tampered", idx.ContentUID)
}

func (c *Client) validateSnapshotIndexMetadata(idx SnapshotIndex, contentUID, containerName string) error {
	if idx.ContentUID != "" && idx.ContentUID != contentUID {
		return fmt.Errorf("snapshot index contentUID mismatch: got %q, want %q", idx.ContentUID, contentUID)
	}
	if containerName != "" && idx.ContainerName != "" && idx.ContainerName != containerName {
		return fmt.Errorf("snapshot index containerName mismatch for %s: got %q, want %q", contentUID, idx.ContainerName, containerName)
	}
	if c != nil && c.Namespace != "" {
		if strings.TrimSpace(idx.Namespace) == "" || idx.Namespace != c.Namespace {
			return fmt.Errorf("snapshot index namespace mismatch for %s: got %q, want %q", contentUID, idx.Namespace, c.Namespace)
		}
	}
	return nil
}

func sanitizeNamespaceSegment(ns string) string {
	ns = strings.TrimSpace(ns)
	if ns == "" {
		return ""
	}
	r := strings.NewReplacer("/", "_", "\\", "_", "..", "_", " ", "_")
	return r.Replace(ns)
}

func sanitizeSnapshotBaseName(baseName string) string {
	s := strings.TrimSpace(baseName)
	if len(s) > 10 && isFourLowerHex(s[:4]) && strings.HasPrefix(s[4:], "-snap-") {
		s = s[10:]
	} else {
		s = strings.TrimPrefix(s, "snap-")
	}
	var b strings.Builder
	b.Grow(len(s))
	lastDash := false
	for i := 0; i < len(s); i++ {
		ch := s[i]
		if (ch >= 'a' && ch <= 'z') || (ch >= 'A' && ch <= 'Z') || (ch >= '0' && ch <= '9') || ch == '_' {
			b.WriteByte(ch)
			lastDash = false
		} else if ch == '.' {
			if b.Len() > 0 && !lastDash {
				b.WriteByte('-')
				lastDash = true
			}
		} else {
			if b.Len() > 0 && !lastDash {
				b.WriteByte('-')
				lastDash = true
			}
		}
	}
	out := strings.Trim(b.String(), "-._")
	if len(out) > 96 {
		out = strings.Trim(out[:96], "-._")
	}
	if out == "" {
		return "workload"
	}
	return out
}

func isFourLowerHex(s string) bool {
	if len(s) != 4 {
		return false
	}
	for i := 0; i < 4; i++ {
		ch := s[i]
		if !((ch >= '0' && ch <= '9') || (ch >= 'a' && ch <= 'f')) {
			return false
		}
	}
	return true
}

// IsValidSnapshotID reports whether id is a valid single-segment Hibernaut snapshot ID,
// accepting both sharded (<4hex>-snap-<name>) and legacy (snap-<name>) formats.
func IsValidSnapshotID(id string) bool {
	if id == "" || id != strings.TrimSpace(id) {
		return false
	}
	if strings.Contains(id, "/") || strings.Contains(id, "\\") || strings.Contains(id, "..") {
		return false
	}
	for i := 0; i < len(id); i++ {
		if id[i] <= 0x20 || id[i] == 0x7f {
			return false
		}
	}
	if strings.HasPrefix(id, "snap-") {
		return len(id) > len("snap-")
	}
	if len(id) > 10 && isFourLowerHex(id[:4]) && strings.HasPrefix(id[4:], "-snap-") {
		return true
	}
	return false
}

// WithBucket returns a Client targeting bucket while sharing the receiver's HTTP
// connection pools, OAuth2 token cache, and configuration flags. If bucket is empty
// or matches c.Bucket, c is returned unchanged.
func (c *Client) WithBucket(bucket string) *Client {
	if c == nil {
		return nil
	}
	return c.WithOptions(bucket, c.LiveTailEnabled)
}

// WithNamespace returns a Client scoped to Kubernetes namespace ns when
// NamespaceIsolation is enabled (<Prefix>/ns/<ns>/<contentUID>/...). When
// NamespaceIsolation is false or ns is empty, c is returned unchanged.
func (c *Client) WithNamespace(ns string) *Client {
	if c == nil || !c.NamespaceIsolation {
		return c
	}
	safeNS := sanitizeNamespaceSegment(ns)
	if safeNS == "" || safeNS == c.Namespace {
		return c
	}
	clone := c.cloneShallow()
	clone.Namespace = safeNS
	return clone
}

func (c *Client) cloneShallow() *Client {
	clone := &Client{
		Provider:                          c.Provider,
		Protocol:                          c.Protocol,
		S3:                                c.S3,
		AllowLoopbackEndpointForTest:      c.AllowLoopbackEndpointForTest,
		Bucket:                            c.Bucket,
		Prefix:                            c.Prefix,
		Namespace:                         c.Namespace,
		NamespaceIsolation:                c.NamespaceIsolation,
		BaseURL:                           c.BaseURL,
		ProcMeminfoPath:                   c.ProcMeminfoPath,
		EphemeralStagingBasePath:          c.EphemeralStagingBasePath,
		Concurrency:                       c.Concurrency,
		DownloadConcurrency:               c.DownloadConcurrency,
		LiveTailActiveWorkers:             c.LiveTailActiveWorkers,
		LiveTailMinLagChunks:              c.LiveTailMinLagChunks,
		LiveTailPromoteWait:               c.LiveTailPromoteWait,
		ChunkSize:                         c.ChunkSize,
		MaxCompressedInflightBytes:        c.MaxCompressedInflightBytes,
		LiveTailEnabled:                   c.LiveTailEnabled,
		ChunkCompressionEnabled:           c.ChunkCompressionEnabled,
		SidecarHolePunchEnabled:           c.SidecarHolePunchEnabled,
		SkipSidecarHolePunchMinAvailBytes: c.SkipSidecarHolePunchMinAvailBytes,
		ManifestHMACKey:                   c.ManifestHMACKey,
		ManifestHMACKeyID:                 c.ManifestHMACKeyID,
		PreviousManifestHMACKey:           c.PreviousManifestHMACKey,
		PreviousManifestHMACKeyID:         c.PreviousManifestHMACKeyID,
		RequireSignedManifests:            c.RequireSignedManifests,
		UploadStallTimeout:                c.UploadStallTimeout,
		DownloadStallTimeout:              c.DownloadStallTimeout,
		RetryMaxAttempts:                  c.RetryMaxAttempts,
		RetryBaseDelay:                    c.RetryBaseDelay,
		RetryMaxDelay:                     c.RetryMaxDelay,
		TailHedgeDelay:                    c.TailHedgeDelay,
		TailHedgeMaxRemaining:             c.TailHedgeMaxRemaining,
		endpointErr:                       c.endpointErr,
		endpointFromEnv:                   c.endpointFromEnv,
		xmlBuckets:                        c.xmlBuckets,
		tcpBufferBytes:                    c.tcpBufferBytes,
		nicSpeedMbps:                      c.nicSpeedMbps,
		httpClient:                        c.httpClient,
		httpClients:                       c.httpClients,
	}
	clone.tokenPtr.Store(c.tokenState())
	clone.tailReg.Store(c.liveTailRegistry())
	return clone
}

// WithOptions returns a Client sharing the receiver's HTTP connection pools,
// OAuth2 token cache, and live-tail registry while overriding target bucket and
// live-tail policy.
func (c *Client) WithOptions(bucket string, liveTail bool) *Client {
	if c == nil {
		return nil
	}
	bucket = strings.TrimSpace(bucket)
	if bucket == "" {
		bucket = c.Bucket
	}
	if bucket == c.Bucket && liveTail == c.LiveTailEnabled {
		return c
	}
	clone := c.cloneShallow()
	clone.Bucket = bucket
	clone.LiveTailEnabled = liveTail
	return clone
}

// ParseProcMeminfo extracts MemTotal and MemAvailable (in bytes) from Linux /proc/meminfo text.
func ParseProcMeminfo(raw string) (memTotalBytes, memAvailBytes int64, ok bool) {
	var hasTotal, hasAvail bool
	for _, line := range strings.Split(raw, "\n") {
		fields := strings.Fields(line)
		if len(fields) < 2 {
			continue
		}
		switch fields[0] {
		case "MemTotal:":
			if kb, err := strconv.ParseInt(fields[1], 10, 64); err == nil && kb > 0 {
				memTotalBytes = kb * 1024
				hasTotal = true
			}
		case "MemAvailable:":
			if kb, err := strconv.ParseInt(fields[1], 10, 64); err == nil && kb >= 0 {
				memAvailBytes = kb * 1024
				hasAvail = true
			}
		}
		if hasTotal && hasAvail {
			return memTotalBytes, memAvailBytes, true
		}
	}
	return 0, 0, false
}

func readHostMeminfo(overridePath string) (memTotalBytes, memAvailBytes int64, ok bool) {
	var candidates []string
	if strings.TrimSpace(overridePath) != "" {
		candidates = append(candidates, strings.TrimSpace(overridePath))
	} else {
		candidates = []string{"/host/proc/meminfo", "/proc/meminfo"}
	}
	for _, p := range candidates {
		raw, err := os.ReadFile(p)
		if err != nil {
			continue
		}
		if total, avail, parsed := ParseProcMeminfo(string(raw)); parsed {
			return total, avail, true
		}
	}
	return 0, 0, false
}

type hostTransferTelemetry struct {
	NetCoreWmemMax     string
	NetCoreRmemMax     string
	THPShmemEnabled    string
	MemAvailableKiB    int64
	ShmemKiB           int64
	ShmemHugePagesKiB  int64
	ShmemPmdMappedKiB  int64
	HasMeminfoCounters bool
}

func readFirstExistingTrimmed(paths ...string) string {
	for _, p := range paths {
		if strings.TrimSpace(p) == "" {
			continue
		}
		raw, err := os.ReadFile(p)
		if err == nil {
			return strings.TrimSpace(string(raw))
		}
	}
	return ""
}

func parseMeminfoShmemTelemetry(raw string) (memAvailKiB, shmemKiB, shmemHugeKiB, shmemPmdKiB int64, ok bool) {
	for _, line := range strings.Split(raw, "\n") {
		fields := strings.Fields(line)
		if len(fields) < 2 {
			continue
		}
		val, err := strconv.ParseInt(fields[1], 10, 64)
		if err != nil {
			continue
		}
		switch fields[0] {
		case "MemAvailable:":
			memAvailKiB = val
			ok = true
		case "Shmem:":
			shmemKiB = val
			ok = true
		case "ShmemHugePages:":
			shmemHugeKiB = val
			ok = true
		case "ShmemPmdMapped:":
			shmemPmdKiB = val
			ok = true
		}
	}
	return memAvailKiB, shmemKiB, shmemHugeKiB, shmemPmdKiB, ok
}

func collectHostTransferTelemetry(procMeminfoOverride string) hostTransferTelemetry {
	t := hostTransferTelemetry{
		NetCoreWmemMax:  readFirstExistingTrimmed("/host/proc/sys/net/core/wmem_max", "/proc/sys/net/core/wmem_max"),
		NetCoreRmemMax:  readFirstExistingTrimmed("/host/proc/sys/net/core/rmem_max", "/proc/sys/net/core/rmem_max"),
		THPShmemEnabled: readFirstExistingTrimmed("/host/sys/kernel/mm/transparent_hugepage/shmem_enabled", "/sys/kernel/mm/transparent_hugepage/shmem_enabled"),
	}
	var memCandidates []string
	if strings.TrimSpace(procMeminfoOverride) != "" {
		memCandidates = []string{strings.TrimSpace(procMeminfoOverride)}
	} else {
		memCandidates = []string{"/host/proc/meminfo", "/proc/meminfo"}
	}
	for _, p := range memCandidates {
		raw, err := os.ReadFile(p)
		if err != nil {
			continue
		}
		if avail, shmem, huge, pmd, parsed := parseMeminfoShmemTelemetry(string(raw)); parsed {
			t.MemAvailableKiB = avail
			t.ShmemKiB = shmem
			t.ShmemHugePagesKiB = huge
			t.ShmemPmdMappedKiB = pmd
			t.HasMeminfoCounters = true
			break
		}
	}
	return t
}

func (c *Client) logHostTransferTelemetry(log logr.Logger, stage, contentUID string) {
	if !log.Enabled() {
		return
	}
	memPath := ""
	if c != nil {
		memPath = c.ProcMeminfoPath
	}
	t := collectHostTransferTelemetry(memPath)
	log.Info("GCS transfer host kernel and shmem telemetry",
		"stage", stage,
		"contentUID", contentUID,
		"net_core_wmem_max", t.NetCoreWmemMax,
		"net_core_rmem_max", t.NetCoreRmemMax,
		"thp_shmem_enabled", t.THPShmemEnabled,
		"mem_available_kib", t.MemAvailableKiB,
		"shmem_kib", t.ShmemKiB,
		"shmem_hugepages_kib", t.ShmemHugePagesKiB,
		"shmem_pmd_mapped_kib", t.ShmemPmdMappedKiB,
	)
}

type gcsHTTPStatusError struct {
	// Backend labels the object storage service in Error(); empty means "GCS".
	Backend    string
	Op         string
	ObjectName string
	StatusCode int
	Body       string
	RetryAfter time.Duration
	HasRetry   bool
}

func (e *gcsHTTPStatusError) Error() string {
	backend := e.Backend
	if backend == "" {
		backend = "GCS"
	}
	return fmt.Sprintf("%s %s %s status %d: %s", backend, e.Op, e.ObjectName, e.StatusCode, redactCredentialsText(e.Body))
}

func (e *gcsHTTPStatusError) Unwrap() error {
	if e == nil {
		return nil
	}
	if e.StatusCode == http.StatusPreconditionFailed {
		return ErrPreconditionFailed
	}
	if isRapidZonalQuotaExhausted(e.StatusCode, e.Body) {
		return ErrSnapshotQuotaExhausted
	}
	return nil
}

type immutableConflictError struct {
	ObjectName     string
	Reason         string
	ExpectedSize   int64
	ActualSize     int64
	HasSize        bool
	ExpectedCRC    uint32
	ActualCRC      uint32
	HasCRC         bool
	ExpectedSHA256 string
	ActualSHA256   string
}

func (e *immutableConflictError) Error() string {
	if e.Reason != "" {
		return fmt.Sprintf("GCS immutable object %s rejected on HTTP 412: %s", e.ObjectName, e.Reason)
	}
	if e.ExpectedSHA256 != "" && e.ActualSHA256 != "" && !strings.EqualFold(e.ExpectedSHA256, e.ActualSHA256) {
		return fmt.Sprintf("GCS immutable object %s already exists with mismatched SHA-256 (%s != expected %s)",
			e.ObjectName, e.ActualSHA256, e.ExpectedSHA256)
	}
	return fmt.Sprintf("GCS immutable object %s already exists with mismatched content (size=%d/%v want %d, crc32c=%#08x/%v want %#08x)",
		e.ObjectName, e.ActualSize, e.HasSize, e.ExpectedSize, e.ActualCRC, e.HasCRC, e.ExpectedCRC)
}

func (e *immutableConflictError) Unwrap() error {
	return ErrPreconditionFailed
}

type stallTimeoutError struct {
	timeout time.Duration
}

func (e *stallTimeoutError) Error() string {
	return fmt.Sprintf("GCS progress stall watchdog aborted socket after %s of zero byte progress", e.timeout)
}

func (e *stallTimeoutError) Timeout() bool   { return true }
func (e *stallTimeoutError) Temporary() bool { return true }

func isStallTimeoutError(err error) bool {
	var st *stallTimeoutError
	return errors.As(err, &st)
}

type stallWatchdog struct {
	parentCtx   context.Context
	attemptCtx  context.Context
	cancelCause context.CancelCauseFunc
	timeout     time.Duration
	lastNano    atomic.Int64
	stalled     atomic.Bool
	doneCh      chan struct{}
	stopOnce    sync.Once
}

func newStallWatchdog(parentCtx context.Context, timeout time.Duration) *stallWatchdog {
	if parentCtx == nil {
		parentCtx = context.Background()
	}
	if timeout <= 0 {
		attemptCtx, cancel := context.WithCancelCause(parentCtx)
		return &stallWatchdog{
			parentCtx:   parentCtx,
			attemptCtx:  attemptCtx,
			cancelCause: cancel,
			doneCh:      make(chan struct{}),
		}
	}
	attemptCtx, cancel := context.WithCancelCause(parentCtx)
	w := &stallWatchdog{
		parentCtx:   parentCtx,
		attemptCtx:  attemptCtx,
		cancelCause: cancel,
		timeout:     timeout,
		doneCh:      make(chan struct{}),
	}
	w.lastNano.Store(time.Now().UnixNano())
	interval := timeout / 4
	if interval < 10*time.Millisecond {
		interval = 10 * time.Millisecond
	} else if interval > 250*time.Millisecond {
		interval = 250 * time.Millisecond
	}
	go func() {
		ticker := time.NewTicker(interval)
		defer ticker.Stop()
		for {
			select {
			case <-w.doneCh:
				return
			case <-attemptCtx.Done():
				return
			case <-ticker.C:
				idle := time.Duration(time.Now().UnixNano() - w.lastNano.Load())
				if idle >= timeout {
					w.stalled.Store(true)
					cancel(&stallTimeoutError{timeout: timeout})
					return
				}
			}
		}
	}()
	return w
}

func (w *stallWatchdog) Context() context.Context {
	return w.attemptCtx
}

func (w *stallWatchdog) Touch() {
	if w != nil {
		w.lastNano.Store(time.Now().UnixNano())
	}
}

func (w *stallWatchdog) Stop() {
	if w == nil {
		return
	}
	w.stopOnce.Do(func() {
		close(w.doneCh)
		w.cancelCause(nil)
	})
}

// redactURLError scrubs query parameters (such as upload_id= or pageToken=) from *url.Error
// values before returning or logging them while preserving errors.Is and errors.As chains.
func redactURLError(err error) error {
	if err == nil {
		return nil
	}
	var uErr *url.Error
	if errors.As(err, &uErr) && uErr != nil {
		if qIdx := strings.IndexByte(uErr.URL, '?'); qIdx >= 0 {
			cp := *uErr
			cp.URL = uErr.URL[:qIdx] + "?<redacted>"
			if err == uErr {
				return &cp
			}
			uErr.URL = cp.URL
		}
	}
	return err
}

func (w *stallWatchdog) NormalizeError(err error) error {
	err = redactURLError(err)
	if err == nil || w == nil {
		return err
	}
	if (w.parentCtx == nil || w.parentCtx.Err() == nil) && w.stalled.Load() {
		if cause := context.Cause(w.attemptCtx); isStallTimeoutError(cause) {
			return fmt.Errorf("%w: %v", cause, err)
		}
		return fmt.Errorf("%w: %v", &stallTimeoutError{timeout: w.timeout}, err)
	}
	return err
}

type progressReader struct {
	r        io.Reader
	watchdog *stallWatchdog
}

func (pr *progressReader) Read(p []byte) (int, error) {
	n, err := pr.r.Read(p)
	if n > 0 && pr.watchdog != nil {
		pr.watchdog.Touch()
	}
	return n, err
}

// cancelSafeProgressReader serializes HTTP transport body reads with attempt teardown
// so Go's background persistConn.writeLoop can never touch recycled bufPool slices or
// hole-punched sidecar carrier file ranges after an upload attempt exits or loses a hedge.
type cancelSafeProgressReader struct {
	mu       sync.Mutex
	r        io.Reader
	watchdog *stallWatchdog
	readN    int64
	closed   bool
}

func (cr *cancelSafeProgressReader) Read(p []byte) (int, error) {
	cr.mu.Lock()
	defer cr.mu.Unlock()
	if cr.closed || cr.r == nil {
		return 0, net.ErrClosed
	}
	n, err := cr.r.Read(p)
	if n > 0 {
		cr.readN += int64(n)
		if cr.watchdog != nil {
			cr.watchdog.Touch()
		}
	}
	return n, err
}

func (cr *cancelSafeProgressReader) BytesRead() int64 {
	cr.mu.Lock()
	defer cr.mu.Unlock()
	return cr.readN
}

func (cr *cancelSafeProgressReader) CloseAndFence() {
	cr.mu.Lock()
	cr.closed = true
	cr.r = nil
	cr.mu.Unlock()
}

func (c *Client) effectiveUploadStallTimeout() time.Duration {
	if c != nil && c.UploadStallTimeout > 0 {
		return c.UploadStallTimeout
	}
	return DefaultUploadStallTimeout
}

func (c *Client) effectiveDownloadStallTimeout() time.Duration {
	if c != nil && c.DownloadStallTimeout > 0 {
		return c.DownloadStallTimeout
	}
	return DefaultDownloadStallTimeout
}

func (c *Client) maxRetryAttempts() int {
	if c != nil && c.RetryMaxAttempts > 0 {
		return c.RetryMaxAttempts
	}
	return DefaultRetryMaxAttempts
}

func (c *Client) computeBackoffDelay(attempt int) time.Duration {
	base := DefaultRetryBaseDelay
	maxD := DefaultRetryMaxDelay
	if c != nil {
		if c.RetryBaseDelay > 0 {
			base = c.RetryBaseDelay
		}
		if c.RetryMaxDelay > 0 {
			maxD = c.RetryMaxDelay
		}
	}
	if maxD < base {
		maxD = base
	}
	shift := min(max(attempt, 0), 10)
	expCap := base * time.Duration(1<<shift)
	if expCap <= 0 || expCap > maxD {
		expCap = maxD
	}
	return time.Duration(mathrand.Int64N(int64(expCap) + 1))
}

func capWaitToDeadline(ctx context.Context, wait time.Duration) time.Duration {
	if wait <= 0 {
		return 0
	}
	if ctx != nil {
		if dl, ok := ctx.Deadline(); ok {
			rem := time.Until(dl)
			if rem <= 0 {
				return 0
			}
			if wait > rem {
				return rem
			}
		}
	}
	return wait
}

func parseRetryAfterHeader(raw string) (time.Duration, bool) {
	raw = strings.TrimSpace(raw)
	if raw == "" {
		return 0, false
	}
	if secs, err := strconv.ParseFloat(raw, 64); err == nil {
		if secs <= 0 {
			return 0, true
		}
		d := time.Duration(secs * float64(time.Second))
		if d > maxRetryAfterWait {
			d = maxRetryAfterWait
		}
		return d, true
	}
	if ts, err := http.ParseTime(raw); err == nil {
		d := time.Until(ts)
		if d < 0 {
			d = 0
		}
		if d > maxRetryAfterWait {
			d = maxRetryAfterWait
		}
		return d, true
	}
	return 0, false
}

func classifyGCSRetry(ctx context.Context, err error, defaultBackoff time.Duration) (retry bool, reason string, wait time.Duration) {
	if err == nil {
		return false, "", 0
	}
	if ctx != nil && ctx.Err() != nil {
		return false, "", 0
	}
	var conflictErr *immutableConflictError
	if errors.As(err, &conflictErr) {
		return false, "", 0
	}
	if errors.Is(err, ErrSnapshotQuotaExhausted) {
		return false, "", 0
	}
	if isStallTimeoutError(err) {
		return true, "stall_timeout", capWaitToDeadline(ctx, defaultBackoff)
	}
	if errors.Is(err, context.Canceled) || isLocalNonRetryableFSError(err) {
		return false, "", 0
	}
	var statusErr *gcsHTTPStatusError
	if errors.As(err, &statusErr) {
		w := defaultBackoff
		if statusErr.HasRetry {
			w = statusErr.RetryAfter
		}
		w = capWaitToDeadline(ctx, w)
		switch {
		case statusErr.StatusCode == http.StatusUnauthorized:
			return true, "http_401", w
		case statusErr.StatusCode == http.StatusRequestTimeout:
			return true, "http_408", w
		case statusErr.StatusCode == http.StatusConflict &&
			(strings.Contains(statusErr.Body, "ConditionalRequestConflict") ||
				strings.Contains(statusErr.Body, "<Code>OperationAborted</Code>")):
			return true, "s3_conditional_conflict", w
		case statusErr.StatusCode == http.StatusTooManyRequests:
			if isRapidZonalQuotaExhausted(statusErr.StatusCode, statusErr.Body) {
				return false, "", 0
			}
			return true, "rate_limited", w
		case statusErr.StatusCode == http.StatusNotImplemented:
			// 501 is permanent (for example a Zonal bucket rejecting a JSON API call), so
			// fail fast and let gcs.protocol=auto switch to the XML API on the first response.
			return false, "", 0
		case statusErr.StatusCode >= 500 && statusErr.StatusCode < 600:
			return true, "http_5xx", w
		default:
			return false, "", 0
		}
	}
	if errors.Is(err, context.DeadlineExceeded) {
		return true, "timeout", capWaitToDeadline(ctx, defaultBackoff)
	}
	var netErr net.Error
	if errors.As(err, &netErr) && netErr.Timeout() {
		return true, "timeout", capWaitToDeadline(ctx, defaultBackoff)
	}
	msg := err.Error()
	if (strings.Contains(msg, "GCP_REQUIRE_WORKLOAD_IDENTITY") &&
		!strings.Contains(msg, "STS ") &&
		!strings.Contains(msg, "IAM ") &&
		!strings.Contains(msg, "TokenRequest HTTP 5")) ||
		strings.Contains(msg, "refusing to read hole-punched") ||
		strings.Contains(msg, "storage endpoint SSRF protection") ||
		strings.Contains(msg, "insecure http storage endpoint") ||
		strings.Contains(msg, "invalid storage endpoint URL") ||
		strings.Contains(msg, "unsupported storage endpoint scheme") ||
		strings.Contains(msg, "storage endpoint URL must not embed credentials") ||
		strings.Contains(msg, "storage endpoint URL must not include query") ||
		strings.Contains(msg, "storage endpoint URL missing host") ||
		strings.Contains(msg, "S3 bucket name is empty") ||
		strings.Contains(msg, "invalid S3 bucket name") ||
		strings.Contains(msg, "invalid S3 virtual-hosted bucket name") ||
		strings.Contains(msg, "GCS bucket name ") ||
		strings.Contains(msg, "missing S3 static credentials") ||
		errors.Is(err, errPermanentStorageConfig) ||
		errors.Is(err, ErrPreconditionFailed) {
		return false, "", 0
	}
	if strings.Contains(msg, "CRC32C mismatch") ||
		strings.Contains(msg, "SHA-256 mismatch") ||
		strings.Contains(msg, "size mismatch") ||
		strings.Contains(msg, "invalid base64 CRC32C") ||
		strings.Contains(msg, "GCS upload verification failed") {
		return true, "integrity_mismatch", capWaitToDeadline(ctx, defaultBackoff)
	}
	return true, "transport_error", capWaitToDeadline(ctx, defaultBackoff)
}

func (c *Client) doWithGCSRetry(ctx context.Context, op, target string, fn func(attempt int) error) error {
	maxAttempts := c.maxRetryAttempts()
	authRefreshes := 0
	var lastErr error
	for attempt := 0; attempt < maxAttempts; attempt++ {
		if ctx != nil && ctx.Err() != nil {
			if lastErr != nil {
				return lastErr
			}
			return ctx.Err()
		}
		err := fn(attempt)
		if err == nil {
			return nil
		}
		lastErr = err

		var statusErr *gcsHTTPStatusError
		if errors.As(err, &statusErr) && statusErr.StatusCode == http.StatusUnauthorized {
			c.invalidateAccessToken()
			if authRefreshes >= DefaultMaxAuthRefreshRetries {
				return err
			}
			authRefreshes++
		}

		if attempt >= maxAttempts-1 {
			break
		}
		retry, reason, wait := classifyGCSRetry(ctx, err, c.computeBackoffDelay(attempt))
		if !retry {
			return err
		}
		metrics.RecordGCSRetry(op, reason)
		if sErr := sleepWithContext(ctx, wait); sErr != nil {
			return sErr
		}
	}
	return fmt.Errorf("%s %s failed after %d attempts: %w", op, target, maxAttempts, lastErr)
}

func sleepWithContext(ctx context.Context, d time.Duration) error {
	if d <= 0 {
		if ctx != nil {
			return ctx.Err()
		}
		return nil
	}
	timer := time.NewTimer(d)
	defer timer.Stop()
	if ctx == nil {
		<-timer.C
		return nil
	}
	select {
	case <-timer.C:
		return nil
	case <-ctx.Done():
		return ctx.Err()
	}
}

type stagingFSKey struct {
	fsid     unix.Fsid
	statPath string
}

var (
	stagingReserveMu     sync.Mutex
	stagingUnwrittenByFS = make(map[stagingFSKey]int64)
	stagingTmpfsReserved int64

	nodeMemoryBudgetBytesVal atomic.Int64
	nodeRawMemoryPoolPtr     atomic.Pointer[compressedByteLimiter]
	nodeDlRawMemoryPoolPtr   atomic.Pointer[compressedByteLimiter]
	nodeCompMemoryPoolPtr    atomic.Pointer[compressedByteLimiter]

	sharedCompMu             sync.Mutex
	sharedNodeCompSemCh      chan struct{}
	sharedDefaultCompLimit   int64
	sharedDefaultCompPoolPtr *compressedByteLimiter

	sharedUploadWorkerMu        sync.Mutex
	sharedNodeUploadWorkerSemCh chan struct{}

	bootNodefsPath = "/host/proc/1/root/var/lib/kubelet"
)

const defaultPostTransferFreeOSMemoryMinBytes = 64 * 1024 * 1024 // 64 MiB

var (
	activeLargeTransfers       atomic.Int64
	pendingFreeOSMemoryBytes   atomic.Int64
	freeOSMemoryRunning        atomic.Bool
	postTransferFreeOSMemoryMu sync.RWMutex
	postTransferFreeOSMinBytes int64 = defaultPostTransferFreeOSMemoryMinBytes
	postTransferFreeOSMemoryFn       = func() {
		debug.FreeOSMemory()
	}
)

func beginLargeTransfer() {
	activeLargeTransfers.Add(1)
}

func endLargeTransfer(transferredBytes int64) {
	if transferredBytes > 0 {
		pendingFreeOSMemoryBytes.Add(transferredBytes)
	}
	rem := activeLargeTransfers.Add(-1)
	if rem < 0 {
		activeLargeTransfers.Store(0)
		rem = 0
	}
	if rem > 0 {
		return
	}
	maybeTriggerPostTransferFreeOSMemory()
}

func maybeTriggerPostTransferFreeOSMemory() {
	if activeLargeTransfers.Load() > 0 {
		return
	}
	postTransferFreeOSMemoryMu.RLock()
	minBytes := postTransferFreeOSMinBytes
	fn := postTransferFreeOSMemoryFn
	postTransferFreeOSMemoryMu.RUnlock()
	if minBytes <= 0 {
		minBytes = defaultPostTransferFreeOSMemoryMinBytes
	}
	if fn == nil || pendingFreeOSMemoryBytes.Load() < minBytes {
		return
	}
	if !freeOSMemoryRunning.CompareAndSwap(false, true) {
		return
	}
	go func() {
		for {
			for {
				if activeLargeTransfers.Load() > 0 {
					break
				}
				postTransferFreeOSMemoryMu.RLock()
				curMin := postTransferFreeOSMinBytes
				curFn := postTransferFreeOSMemoryFn
				postTransferFreeOSMemoryMu.RUnlock()
				if curMin <= 0 {
					curMin = defaultPostTransferFreeOSMemoryMinBytes
				}
				if curFn == nil || pendingFreeOSMemoryBytes.Load() < curMin {
					break
				}
				pendingFreeOSMemoryBytes.Store(0)
				curFn()
			}
			freeOSMemoryRunning.Store(false)
			postTransferFreeOSMemoryMu.RLock()
			curMin := postTransferFreeOSMinBytes
			curFn := postTransferFreeOSMemoryFn
			postTransferFreeOSMemoryMu.RUnlock()
			if curMin <= 0 {
				curMin = defaultPostTransferFreeOSMemoryMinBytes
			}
			if curFn == nil || activeLargeTransfers.Load() > 0 || pendingFreeOSMemoryBytes.Load() < curMin {
				return
			}
			if !freeOSMemoryRunning.CompareAndSwap(false, true) {
				return
			}
		}
	}()
}
