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
	"crypto/hmac"
	"crypto/sha256"
	"crypto/tls"
	"encoding/base64"
	"encoding/binary"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"hash"
	"hash/crc32"
	"io"
	"io/fs"
	"maps"
	mathrand "math/rand/v2"
	"net"
	"net/http"
	"net/url"
	"os"
	"path/filepath"
	"runtime"
	"slices"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"syscall"
	"time"

	"github.com/go-logr/logr"
	"golang.org/x/sys/unix"

	"github.com/GoogleCloudPlatform/gke-hibernaut/pkg/metrics"
	"github.com/ai-dynamo/snapshot/agent/pkg/nsmount"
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
	if e != nil && e.StatusCode == http.StatusPreconditionFailed {
		return ErrPreconditionFailed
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

	bootNodefsPath = "/host/proc/1/root/var/lib/kubelet"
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
	if sharedDefaultCompPoolPtr == nil || sharedDefaultCompLimit != limit {
		sharedDefaultCompLimit = limit
		sharedDefaultCompPoolPtr = newCompressedByteLimiter(limit)
	}
	return sharedDefaultCompPoolPtr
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
	if raw := strings.TrimSpace(os.Getenv("GCS_MAX_COMPRESSED_INFLIGHT_MIB")); raw != "" {
		if n, err := strconv.ParseInt(raw, 10, 64); err == nil && n > 0 && n <= 262144 {
			envBytes := n * mib
			if !hasPool || envBytes < limitBytes {
				limitBytes = envBytes
			}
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

	if hasStatfs && st.Blocks > 0 && st.Bsize > 0 {
		totalFS := int64(st.Blocks) * int64(st.Bsize)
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
			return nil, fmt.Errorf("insufficient staging filesystem space on %s: need %d bytes (+ %d 20%% floor/reserve), available %d bytes",
				basePath, requiredBytes, fsReserve, availFS)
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
			if chargeTmpfsRAM {
				if requiredBytes+ramReserve > memAvail {
					return nil, fmt.Errorf("insufficient host MemAvailable for tmpfs staging on %s: need %d bytes (+ %d reserve), MemAvailable %d bytes",
						basePath, requiredBytes, ramReserve, memAvail)
				}
			} else if memAvail < ramReserve {
				return nil, fmt.Errorf("insufficient host MemAvailable for disk-backed staging on %s: need %d reserve bytes, MemAvailable %d bytes",
					basePath, ramReserve, memAvail)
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
	limit    int64
	inFlight int64
	peak     int64
}

func newCompressedByteLimiter(limit int64) *compressedByteLimiter {
	if limit <= 0 {
		return nil
	}
	l := &compressedByteLimiter{limit: limit}
	l.cond = sync.NewCond(&l.mu)
	return l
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
	if l.inFlight+n <= l.limit || l.inFlight == 0 {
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

	for l.inFlight+n > l.limit && l.inFlight > 0 {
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
	if l.inFlight+n <= l.limit || l.inFlight == 0 {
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
	return l.limit
}

func (c *Client) effectiveMaxCompressedInflightBytes() int64 {
	if c != nil && c.MaxCompressedInflightBytes > 0 {
		return c.MaxCompressedInflightBytes
	}
	if raw := strings.TrimSpace(os.Getenv("GCS_MAX_COMPRESSED_INFLIGHT_MIB")); raw != "" {
		if n, err := strconv.ParseInt(raw, 10, 64); err == nil && n > 0 && n <= 262144 {
			return n * 1024 * 1024
		}
	}
	return defaultMaxCompressedInflightBytesForHost()
}

// MaxInflightUploadBytes returns the maximum concurrent compressed upload slab residency
// budget (in bytes) configured for upload sessions started from c.
func (c *Client) MaxInflightUploadBytes() int64 {
	if c == nil {
		return 0
	}
	if c.MaxCompressedInflightBytes > 0 {
		return c.effectiveMaxCompressedInflightBytes()
	}
	if strings.TrimSpace(os.Getenv("GCS_MAX_COMPRESSED_INFLIGHT_MIB")) == "" {
		if pool := activeNodeCompPool(); pool != nil {
			return pool.LimitBytes()
		}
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
	compLimiter := activeNodeCompPool()
	if c.MaxCompressedInflightBytes > 0 {
		compLimiter = newCompressedByteLimiter(c.effectiveMaxCompressedInflightBytes())
	} else if strings.TrimSpace(os.Getenv("GCS_MAX_COMPRESSED_INFLIGHT_MIB")) != "" || compLimiter == nil {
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
	if !t.chunked || !c.ChunkCompressionEnabled || t.length <= 0 {
		crc, shaHex, err := c.uploadSliceWithSession(ctx, s, t, wantSHA)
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
					if _, err := c.uploadBytesWithMode(ctx, s, zstObj, compressed, "application/zstd", uploadModeImmutable, true); err != nil {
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

				if _, err := c.uploadBytesWithMode(ctx, s, zstObj, payload, "application/zstd", uploadModeImmutable, true); err != nil {
					return 0, "", "", 0, err
				}
				payloadFence.Release()
				return plainCRC, shaHex, ChunkEncodingZstd, compLen, nil
			}
			s.releaseCompDstBuf(compDst)
			s.releaseCompSlot()
		}

		crc, shaHex, err := c.uploadSliceWithSession(ctx, s, t, wantSHA)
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
		crc, shaHex, err := c.uploadSliceWithSession(ctx, s, t, wantSHA)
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
			crc, shaHex, err := c.uploadSliceWithSession(ctx, s, t, wantSHA)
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
			if _, err := c.uploadBytesWithMode(ctx, s, zstObj, compressed, "application/zstd", uploadModeImmutable, true); err != nil {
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

		if _, err := c.uploadBytesWithMode(ctx, s, zstObj, payload, "application/zstd", uploadModeImmutable, true); err != nil {
			return 0, "", "", 0, err
		}
		payloadFence.Release()
		s.punchSidecarChunkAfterUpload(t)
		return plainCRC, shaHex, ChunkEncodingZstd, compLen, nil
	}
	s.releaseCompDstBuf(compDst)
	releaseRaw()
	s.releaseCompSlot()

	crc, shaHex, err := c.uploadSliceWithSession(ctx, s, t, wantSHA)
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
	if cancelAborted.Load() || ctx.Err() != nil {
		s.markTailDrain()
		s.closeUploadTaskChannels()
		s.workerWG.Wait()
		s.inProgWG.Wait()
		if cErr := ctx.Err(); cErr != nil {
			return TransferStats{}, cErr
		}
		return TransferStats{}, context.Canceled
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
		if cancelAborted.Load() && ctx.Err() != nil {
			return TransferStats{}, ctx.Err()
		}
		return TransferStats{}, fmt.Errorf("walk finalized snapshot dir %s: %w", s.finalDir, err)
	}

	s.markTailDrain()
	s.closeUploadTaskChannels()
	s.workerWG.Wait()
	if cancelAborted.Load() || ctx.Err() != nil {
		s.inProgWG.Wait()
		if cErr := ctx.Err(); cErr != nil {
			return TransferStats{}, cErr
		}
		return TransferStats{}, context.Canceled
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
}

type uploadConditionMode int

const (
	uploadModeMutableOverwrite uploadConditionMode = iota
	uploadModeExclusiveCreate
	uploadModeImmutable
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

		u := fmt.Sprintf("%s/storage/v1/b/%s/o/%s?fields=size,crc32c,name,bucket,generation,timeCreated",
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
	var result []byte
	var notFound bool
	err := c.doWithGCSRetry(ctx, "download", objectName, func(_ int) error {
		data, code, attemptErr := c.downloadBytesOnceStatus(ctx, objectName)
		if attemptErr != nil {
			return attemptErr
		}
		if code == http.StatusNotFound {
			notFound = true
			result = nil
			return nil
		}
		result = data
		notFound = false
		return nil
	})
	if err != nil {
		return nil, false, err
	}
	return result, notFound, nil
}

func (c *Client) downloadBytesOnceStatus(ctx context.Context, objectName string) ([]byte, int, error) {
	return c.downloadBytesRangeOnceStatus(ctx, objectName, "")
}

func (c *Client) downloadBytesRangeOnceStatus(ctx context.Context, objectName, rangeHeader string) ([]byte, int, error) {
	if c.IsS3() {
		return c.downloadBytesS3OnceStatus(ctx, objectName, rangeHeader)
	}
	if c.shouldUseGCSXML() {
		return c.downloadBytesGCSXMLOnceStatus(ctx, objectName, rangeHeader)
	}
	if err := c.ValidateEndpoint(); err != nil {
		return nil, 0, c.redactClientError(err)
	}
	watchdog := newStallWatchdog(ctx, c.effectiveDownloadStallTimeout())
	defer watchdog.Stop()
	attemptCtx := watchdog.Context()

	tok, err := c.getAccessToken(attemptCtx)
	if err != nil {
		return nil, 0, watchdog.NormalizeError(err)
	}
	u := fmt.Sprintf("%s/storage/v1/b/%s/o/%s?alt=media",
		c.baseURL(), url.PathEscape(c.Bucket), url.PathEscape(objectName))
	req, err := http.NewRequestWithContext(attemptCtx, http.MethodGet, u, nil)
	if err != nil {
		return nil, 0, err
	}
	req.Header.Set("Authorization", "Bearer "+tok)
	if rangeHeader != "" {
		req.Header.Set("Range", rangeHeader)
	}
	resp, err := c.pickHTTPClient().Do(req)
	if err != nil {
		err = watchdog.NormalizeError(err)
		metrics.Default().RecordGCSRequest("download", metrics.StatusClassFromHTTP(0, err))
		return nil, 0, err
	}
	defer resp.Body.Close()
	watchdog.Touch()

	if resp.StatusCode == http.StatusNotFound {
		_, _ = io.Copy(io.Discard, io.LimitReader(&progressReader{r: resp.Body, watchdog: watchdog}, 4096))
		metrics.Default().RecordGCSRequest("download", metrics.StatusClassFromHTTP(resp.StatusCode, nil))
		return nil, http.StatusNotFound, nil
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
		return nil, resp.StatusCode, &gcsHTTPStatusError{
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
		return nil, resp.StatusCode, readErr
	}
	if resp.ContentLength >= 0 && int64(len(body)) != resp.ContentLength {
		metrics.Default().RecordGCSRequest("download", "transport_error")
		return nil, resp.StatusCode, watchdog.NormalizeError(
			fmt.Errorf("short read on %s: got %d bytes, Content-Length %d", objectName, len(body), resp.ContentLength))
	}
	if rangeHeader != "" {
		if rErr := validateRangeDownloadResponse(resp, rangeHeader, body, objectName); rErr != nil {
			metrics.Default().RecordGCSRequest("download", "transport_error")
			return nil, resp.StatusCode, rErr
		}
	}
	metrics.Default().RecordGCSRequest("download", metrics.StatusClassFromHTTP(resp.StatusCode, nil))
	if rangeHeader == "" {
		if hdrCRC, ok := extractGoogHashCRC32C(resp.Header.Values("X-Goog-Hash")); ok {
			gotCRC := crc32.Checksum(body, castagnoliTable)
			if gotCRC != hdrCRC {
				return nil, resp.StatusCode, fmt.Errorf("CRC32C mismatch on %s: got %#08x, X-Goog-Hash %#08x", objectName, gotCRC, hdrCRC)
			}
		}
	}
	return body, resp.StatusCode, nil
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
	stageRes, headroomErr := ReserveStagingBytes(localBasePath, c.ProcMeminfoPath, neededBytes, false)
	if headroomErr != nil {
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
	LogicalKey                string    `json:"logicalKey"`
	Namespace                 string    `json:"namespace,omitempty"`
	WorkloadKind              string    `json:"workloadKind,omitempty"`
	WorkloadName              string    `json:"workloadName,omitempty"`
	HibernautUID              string    `json:"hibernautUid,omitempty"`
	OwnerUID                  string    `json:"ownerUid,omitempty"`
	ContainerName             string    `json:"containerName,omitempty"`
	PrebuiltWorkloadName      string    `json:"prebuiltWorkloadName,omitempty"`
	ExplicitWorkloadKey       bool      `json:"explicitWorkloadKey,omitempty"`
	SpecFingerprint           string    `json:"specFingerprint,omitempty"`
	LastSnapshotID            string    `json:"lastSnapshotID"`
	SnapshotBucket            string    `json:"snapshotBucket,omitempty"`
	LastSnapshotCreatedAt     string    `json:"lastSnapshotCreatedAt,omitempty"`
	PreviousSnapshotID        string    `json:"previousSnapshotID,omitempty"`
	PreviousSnapshotBucket    string    `json:"previousSnapshotBucket,omitempty"`
	PreviousSnapshotCreatedAt string    `json:"previousSnapshotCreatedAt,omitempty"`
	ActiveRestoreSnapshotID   string    `json:"activeRestoreSnapshotID,omitempty"`
	Phase                     string    `json:"phase,omitempty"`
	PreemptionCount           int64     `json:"preemptionCount,omitempty"`
	ColdRestartCount          int64     `json:"coldRestartCount,omitempty"`
	FallbackPolicy            string    `json:"fallbackPolicy,omitempty"`
	SourceCluster             string    `json:"sourceCluster,omitempty"`
	UpdatedAt                 time.Time `json:"updatedAt"`
	HMACKeyID                 string    `json:"hmacKeyId,omitempty"`
	HMACSHA256                string    `json:"hmacSha256,omitempty"`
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

// ComputeWorkloadStateHMAC returns the hex-encoded HMAC-SHA256 digest over the
// canonical WorkloadState fields.
func ComputeWorkloadStateHMAC(st WorkloadState, key []byte) (string, error) {
	if len(key) == 0 {
		return "", fmt.Errorf("empty manifest HMAC key")
	}
	canon := canonicalWorkloadState{
		LogicalKey:                st.LogicalKey,
		Namespace:                 st.Namespace,
		WorkloadKind:              st.WorkloadKind,
		WorkloadName:              st.WorkloadName,
		HibernautUID:              st.HibernautUID,
		OwnerUID:                  st.OwnerUID,
		ContainerName:             st.ContainerName,
		PrebuiltWorkloadName:      st.PrebuiltWorkloadName,
		ExplicitWorkloadKey:       st.ExplicitWorkloadKey,
		SpecFingerprint:           st.SpecFingerprint,
		LastSnapshotID:            st.LastSnapshotID,
		SnapshotBucket:            st.SnapshotBucket,
		LastSnapshotCreatedAt:     st.LastSnapshotCreatedAt,
		PreviousSnapshotID:        st.PreviousSnapshotID,
		PreviousSnapshotBucket:    st.PreviousSnapshotBucket,
		PreviousSnapshotCreatedAt: st.PreviousSnapshotCreatedAt,
		ActiveRestoreSnapshotID:   st.ActiveRestoreSnapshotID,
		Phase:                     st.Phase,
		PreemptionCount:           st.PreemptionCount,
		ColdRestartCount:          st.ColdRestartCount,
		FallbackPolicy:            st.FallbackPolicy,
		SourceCluster:             st.SourceCluster,
	}
	payload, err := json.Marshal(canon)
	if err != nil {
		return "", fmt.Errorf("marshal canonical workload state: %w", err)
	}
	mac := hmac.New(sha256.New, key)
	_, _ = mac.Write(payload)
	return hex.EncodeToString(mac.Sum(nil)), nil
}

func (c *Client) verifyWorkloadStateSignature(st WorkloadState, allowUnsignedLegacy bool) error {
	if c == nil {
		return nil
	}
	sig := strings.ToLower(strings.TrimSpace(st.HMACSHA256))
	if sig == "" {
		if c.RequireSignedManifests && !allowUnsignedLegacy {
			return fmt.Errorf("workload state %q missing required HMAC-SHA256 signature", st.LogicalKey)
		}
		return nil
	}
	hasPrimary := len(c.ManifestHMACKey) > 0
	hasPrev := len(c.PreviousManifestHMACKey) > 0
	if !hasPrimary && !hasPrev {
		if c.RequireSignedManifests {
			return fmt.Errorf("workload state %q requires HMAC-SHA256 verification, but no manifest HMAC key is configured", st.LogicalKey)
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
	keyID := strings.TrimSpace(st.HMACKeyID)
	var candidates [][]byte
	if keyID != "" {
		if hasPrimary && keyID == primaryID {
			candidates = append(candidates, c.ManifestHMACKey)
		}
		if hasPrev && keyID == prevID {
			candidates = append(candidates, c.PreviousManifestHMACKey)
		}
		if len(candidates) == 0 {
			return fmt.Errorf("workload state %q signed with untrusted keyId %q", st.LogicalKey, keyID)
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
		expected, err := ComputeWorkloadStateHMAC(st, key)
		if err != nil {
			return err
		}
		if hmac.Equal([]byte(sig), []byte(expected)) {
			return nil
		}
	}
	return fmt.Errorf("workload state %q HMAC-SHA256 verification failed: state.json tampered", st.LogicalKey)
}

// SanitizeLogicalKey converts a logical workload key (such as "default/spot-job")
// into a safe single-segment path component for GCS object names.
func SanitizeLogicalKey(logicalKey string) string {
	k := strings.TrimSpace(logicalKey)
	if k == "" {
		return ""
	}
	r := strings.NewReplacer("/", "__", "\\", "__", "..", "_", " ", "_")
	return r.Replace(k)
}

func (c *Client) workloadStateObjectName(logicalKey string) string {
	safeKey := SanitizeLogicalKey(logicalKey)
	if c.Prefix == "" {
		return fmt.Sprintf("workloads/%s/state.json", safeKey)
	}
	return fmt.Sprintf("%s/workloads/%s/state.json", c.Prefix, safeKey)
}

func (c *Client) workloadsBasePrefix() string {
	if c.Prefix == "" {
		return "workloads/"
	}
	return c.Prefix + "/workloads/"
}

func mergeWorkloadState(existing *WorkloadState, incoming WorkloadState) WorkloadState {
	return mergeWorkloadStateWith(existing, incoming, nil)
}

// mergeWorkloadStateWith merges incoming over existing like mergeWorkloadState. When existing
// looks newer and references a different checkpoint, existingSnapshotUsable (if non-nil) is
// consulted before that checkpoint is kept over the incoming one: returning false keeps the
// incoming checkpoint, so a snapshot that definitively no longer exists is never carried
// into a newer run's state. Counters still take the maximum of both.
func mergeWorkloadStateWith(existing *WorkloadState, incoming WorkloadState, existingSnapshotUsable func(*WorkloadState) bool) WorkloadState {
	if existing == nil {
		return incoming
	}
	merged := incoming
	if existing.PreemptionCount > merged.PreemptionCount {
		merged.PreemptionCount = existing.PreemptionCount
	}
	if existing.ColdRestartCount > merged.ColdRestartCount {
		merged.ColdRestartCount = existing.ColdRestartCount
	}
	if merged.PrebuiltWorkloadName == "" {
		merged.PrebuiltWorkloadName = existing.PrebuiltWorkloadName
	}
	if merged.SpecFingerprint == "" {
		merged.SpecFingerprint = existing.SpecFingerprint
	}
	if existing.ExplicitWorkloadKey {
		merged.ExplicitWorkloadKey = true
	}

	existingNewer := existing.PreemptionCount > incoming.PreemptionCount ||
		(!existing.UpdatedAt.IsZero() && !incoming.UpdatedAt.IsZero() && existing.UpdatedAt.After(incoming.UpdatedAt))
	if existingNewer && strings.TrimSpace(existing.LastSnapshotID) != "" && existing.LastSnapshotID != incoming.LastSnapshotID &&
		(existingSnapshotUsable == nil || existingSnapshotUsable(existing)) {
		merged.LastSnapshotID = existing.LastSnapshotID
		merged.SnapshotBucket = existing.SnapshotBucket
		merged.LastSnapshotCreatedAt = existing.LastSnapshotCreatedAt
		merged.PreviousSnapshotID = existing.PreviousSnapshotID
		merged.PreviousSnapshotBucket = existing.PreviousSnapshotBucket
		merged.PreviousSnapshotCreatedAt = existing.PreviousSnapshotCreatedAt
		if strings.TrimSpace(existing.HibernautUID) != "" {
			merged.HibernautUID = existing.HibernautUID
		}
		if strings.TrimSpace(existing.OwnerUID) != "" {
			merged.OwnerUID = existing.OwnerUID
		}
		if strings.TrimSpace(existing.Phase) != "" {
			merged.Phase = existing.Phase
		}
		if existing.UpdatedAt.After(merged.UpdatedAt) {
			merged.UpdatedAt = existing.UpdatedAt
		}
	} else {
		if merged.HibernautUID == "" && existing.LastSnapshotID == incoming.LastSnapshotID {
			merged.HibernautUID = existing.HibernautUID
		}
		if merged.OwnerUID == "" && existing.LastSnapshotID == incoming.LastSnapshotID {
			merged.OwnerUID = existing.OwnerUID
		}
		if !existing.UpdatedAt.IsZero() && existing.UpdatedAt.After(merged.UpdatedAt) {
			merged.UpdatedAt = existing.UpdatedAt
		}
	}
	fillKnownSnapshotCreatedAts(&merged, existing)
	return merged
}

// fillKnownSnapshotCreatedAts copies the commit timestamps that existing records for a snapshot
// ID into the empty LastSnapshotCreatedAt / PreviousSnapshotCreatedAt fields of merged that
// reference the same ID, so a writer that does not know a snapshot's timestamp (for example a
// Hibernaut status without it) never erases a known one. A snapshot's commit time never changes.
func fillKnownSnapshotCreatedAts(merged, existing *WorkloadState) {
	known := make(map[string]string, 2)
	for _, ref := range [][2]string{
		{existing.PreviousSnapshotID, existing.PreviousSnapshotCreatedAt},
		{existing.LastSnapshotID, existing.LastSnapshotCreatedAt},
	} {
		if id, ts := strings.TrimSpace(ref[0]), strings.TrimSpace(ref[1]); id != "" && ts != "" {
			known[id] = ts
		}
	}
	if strings.TrimSpace(merged.LastSnapshotCreatedAt) == "" {
		if ts, ok := known[strings.TrimSpace(merged.LastSnapshotID)]; ok {
			merged.LastSnapshotCreatedAt = ts
		}
	}
	if strings.TrimSpace(merged.PreviousSnapshotCreatedAt) == "" {
		if ts, ok := known[strings.TrimSpace(merged.PreviousSnapshotID)]; ok {
			merged.PreviousSnapshotCreatedAt = ts
		}
	}
}

func (c *Client) getOptionalObjectMetadata(ctx context.Context, objectName string) (*ObjectMetadata, bool, error) {
	meta, err := c.GetObjectMetadata(ctx, objectName)
	if err == nil {
		return meta, false, nil
	}
	var statusErr *gcsHTTPStatusError
	if errors.As(err, &statusErr) && statusErr.StatusCode == http.StatusNotFound {
		return nil, true, nil
	}
	return nil, false, err
}

// SaveWorkloadState writes the logical workload checkpoint state to GCS using
// ifGenerationMatch CAS with up to 3 read-modify-merge attempts on HTTP 412 so
// stale updates never clobber a newer PreemptionCount or LastSnapshotID.
func (c *Client) SaveWorkloadState(ctx context.Context, st WorkloadState) error {
	return c.SaveWorkloadStateExcludingSnapshots(ctx, st)
}

// SaveWorkloadStateExcludingSnapshots behaves like SaveWorkloadState, except any snapshot ID
// listed in excludedSnapshotIDs is treated as intentionally pruned/expired and will never be
// carried back from an existing state.json under node-to-controller NTP clock skew before
// asynchronous object deletion completes. Concurrent newer preemptions referencing a different
// snapshot ID remain protected by the merge check.
func (c *Client) SaveWorkloadStateExcludingSnapshots(ctx context.Context, st WorkloadState, excludedSnapshotIDs ...string) error {
	if SanitizeLogicalKey(st.LogicalKey) == "" {
		return fmt.Errorf("empty WorkloadState.LogicalKey")
	}
	if st.UpdatedAt.IsZero() {
		st.UpdatedAt = time.Now().UTC()
	}
	var excludedSet map[string]bool
	for _, rawID := range excludedSnapshotIDs {
		if id := strings.TrimSpace(rawID); id != "" {
			if excludedSet == nil {
				excludedSet = make(map[string]bool, len(excludedSnapshotIDs))
			}
			excludedSet[id] = true
		}
	}
	objName := c.workloadStateObjectName(st.LogicalKey)

	var lastErr error
	for attempt := 0; attempt < 3; attempt++ {
		meta, notFound, metaErr := c.getOptionalObjectMetadata(ctx, objName)
		if metaErr != nil {
			return metaErr
		}

		var existing *WorkloadState
		ifGen := ""
		if notFound {
			ifGen = "0"
		} else {
			if meta != nil && strings.TrimSpace(meta.Generation) != "" {
				ifGen = strings.TrimSpace(meta.Generation)
			}
			rawExisting, dlNotFound, dlErr := c.downloadOptionalBytesWithRetry(ctx, objName)
			if dlErr != nil {
				return dlErr
			}
			if dlNotFound {
				ifGen = "0"
			} else if len(rawExisting) > 0 {
				var parsed WorkloadState
				if uErr := json.Unmarshal(rawExisting, &parsed); uErr == nil {
					if vErr := c.verifyWorkloadStateSignature(parsed, !c.RequireSignedManifests); vErr == nil {
						existing = &parsed
					}
				}
			}
		}

		candidate := mergeWorkloadStateWith(existing, st, func(ex *WorkloadState) bool {
			if ex != nil && len(excludedSet) > 0 && excludedSet[strings.TrimSpace(ex.LastSnapshotID)] {
				return false
			}
			missing, mErr := c.workloadStateSnapshotMissing(ctx, ex)
			return mErr != nil || !missing
		})
		if len(excludedSet) > 0 && excludedSet[strings.TrimSpace(candidate.PreviousSnapshotID)] {
			candidate.PreviousSnapshotID = ""
			candidate.PreviousSnapshotBucket = ""
			candidate.PreviousSnapshotCreatedAt = ""
		}
		if existing != nil && len(excludedSet) > 0 &&
			(excludedSet[strings.TrimSpace(existing.LastSnapshotID)] || excludedSet[strings.TrimSpace(existing.PreviousSnapshotID)]) &&
			!existing.UpdatedAt.IsZero() && !candidate.UpdatedAt.After(existing.UpdatedAt) {
			candidate.UpdatedAt = existing.UpdatedAt.Add(time.Millisecond)
		}
		if len(c.ManifestHMACKey) > 0 {
			sig, sigErr := ComputeWorkloadStateHMAC(candidate, c.ManifestHMACKey)
			if sigErr != nil {
				return fmt.Errorf("sign WorkloadState: %w", sigErr)
			}
			keyID := c.ManifestHMACKeyID
			if keyID == "" {
				keyID = DeriveHMACKeyID(c.ManifestHMACKey)
			}
			candidate.HMACKeyID = keyID
			candidate.HMACSHA256 = sig
		}
		data, mErr := json.Marshal(candidate)
		if mErr != nil {
			return fmt.Errorf("marshal WorkloadState: %w", mErr)
		}
		_, upErr := c.uploadBytesWithGenerationMatch(ctx, objName, data, "application/json", ifGen)
		if upErr == nil {
			return nil
		}
		lastErr = upErr
		var stErr *gcsHTTPStatusError
		isS3Conflict := c.IsS3() && errors.As(upErr, &stErr) && stErr.StatusCode == http.StatusConflict
		if !errors.Is(upErr, ErrPreconditionFailed) && !isS3Conflict {
			return upErr
		}
	}
	return fmt.Errorf("SaveWorkloadState CAS failed after 3 attempts for %s: %w", st.LogicalKey, lastErr)
}

// LoadWorkloadState loads a previously persisted logical workload state from GCS.
// If no state.json exists for logicalKey (HTTP 404), it returns (nil, nil) immediately
// without retrying.
func (c *Client) LoadWorkloadState(ctx context.Context, logicalKey string) (*WorkloadState, error) {
	if SanitizeLogicalKey(logicalKey) == "" {
		return nil, nil
	}
	objName := c.workloadStateObjectName(logicalKey)
	body, notFound, err := c.downloadOptionalBytesWithRetry(ctx, objName)
	if err != nil {
		return nil, err
	}
	if notFound {
		return nil, nil
	}
	var st WorkloadState
	if err := json.Unmarshal(body, &st); err != nil {
		return nil, fmt.Errorf("parse WorkloadState %s: %w", objName, err)
	}
	if SanitizeLogicalKey(st.LogicalKey) != "" && SanitizeLogicalKey(st.LogicalKey) != SanitizeLogicalKey(logicalKey) {
		return nil, fmt.Errorf("workload state %s logicalKey mismatch: got %q, want %q", objName, st.LogicalKey, logicalKey)
	}
	if err := c.verifyWorkloadStateSignature(st, false); err != nil {
		return nil, err
	}
	return &st, nil
}

// DeleteWorkloadState removes the persisted state.json for logicalKey from GCS.
func (c *Client) DeleteWorkloadState(ctx context.Context, logicalKey string) error {
	if SanitizeLogicalKey(logicalKey) == "" {
		return nil
	}
	return c.deleteObjectWithRetry(ctx, c.workloadStateObjectName(logicalKey))
}

func (c *Client) storageURIScheme() string {
	if c != nil && c.IsS3() {
		return "s3"
	}
	return "gs"
}

// WorkloadStateURI returns the gs:// or s3:// URI of logicalKey's state.json, or "" when
// c, its Bucket, or logicalKey is empty.
func (c *Client) WorkloadStateURI(logicalKey string) string {
	if c == nil || strings.TrimSpace(c.Bucket) == "" || SanitizeLogicalKey(logicalKey) == "" {
		return ""
	}
	return fmt.Sprintf("%s://%s/%s", c.storageURIScheme(), strings.TrimSpace(c.Bucket), c.workloadStateObjectName(logicalKey))
}

// SnapshotPrefixURI returns the gs:// or s3:// URI prefix for contentUID under c's configured
// Prefix and Namespace, or "" when c, its Bucket, or contentUID is empty.
func (c *Client) SnapshotPrefixURI(contentUID string) string {
	contentUID = strings.TrimSpace(contentUID)
	if c == nil || strings.TrimSpace(c.Bucket) == "" || contentUID == "" {
		return ""
	}
	root := c.snapshotRootPrefix()
	prefix := fmt.Sprintf("%s/", contentUID)
	if root != "" {
		prefix = fmt.Sprintf("%s/%s/", root, contentUID)
	}
	return fmt.Sprintf("%s://%s/%s", c.storageURIScheme(), strings.TrimSpace(c.Bucket), prefix)
}

// LoadWorkloadStateWithGeneration is LoadWorkloadState plus the GCS object generation of the
// returned state.json, for DeleteWorkloadStateIfGenerationMatch. The generation is read
// before the content, so a concurrent rewrite can only make the returned generation older
// than the returned content, and a later generation-matched delete then fails closed with
// HTTP 412 instead of deleting state the caller never inspected. It returns (nil, "", nil)
// when no state.json exists.
func (c *Client) LoadWorkloadStateWithGeneration(ctx context.Context, logicalKey string) (*WorkloadState, string, error) {
	if SanitizeLogicalKey(logicalKey) == "" {
		return nil, "", nil
	}
	meta, notFound, err := c.getOptionalObjectMetadata(ctx, c.workloadStateObjectName(logicalKey))
	if err != nil {
		return nil, "", err
	}
	if notFound || meta == nil {
		return nil, "", nil
	}
	st, err := c.LoadWorkloadState(ctx, logicalKey)
	if err != nil || st == nil {
		return st, "", err
	}
	return st, strings.TrimSpace(meta.Generation), nil
}

// DeleteWorkloadStateIfGenerationMatch deletes the state.json for logicalKey only while its
// GCS generation still equals generation (ifGenerationMatch). It returns an error wrapping
// ErrPreconditionFailed when someone rewrote the state in the meantime (HTTP 412, never
// retried), nil when the delete succeeded or the object is already gone, and refuses an
// unconditional delete when generation is empty.
func (c *Client) DeleteWorkloadStateIfGenerationMatch(ctx context.Context, logicalKey, generation string) error {
	if SanitizeLogicalKey(logicalKey) == "" {
		return nil
	}
	generation = strings.TrimSpace(generation)
	if generation == "" || generation == "0" {
		return fmt.Errorf("refusing unconditional delete of WorkloadState %s: unknown GCS generation %q", logicalKey, generation)
	}
	return c.deleteObjectWithGenerationMatchRetry(ctx, c.workloadStateObjectName(logicalKey), generation)
}

// SnapshotCommitIndexMissing reports whether the gcs-index.json commit marker of snapshot
// contentUID for containerName definitively does not exist in this client's bucket and
// namespace. It returns (true, nil) only for an HTTP 404. A marker that exists returns
// (false, nil) even if VerifySnapshotCommitted would reject it (HMAC keyId or signature
// mismatch, corrupt JSON, failed metadata validation, missing manifest or pstree), and every
// other failure (5xx, 401, 403, 429, timeouts, network errors) is returned as an error, so
// callers never mistake an outage or a permission problem for absence.
// SnapshotIndexObjectName returns the object path of gcs-index.json for contentUID/containerName.
func (c *Client) SnapshotIndexObjectName(contentUID, containerName string) string {
	return fmt.Sprintf("%s/%s", c.objectPrefix(strings.TrimSpace(contentUID), strings.TrimSpace(containerName)), indexFileName)
}

func (c *Client) SnapshotCommitIndexMissing(ctx context.Context, contentUID, containerName string) (bool, error) {
	contentUID = strings.TrimSpace(contentUID)
	containerName = strings.TrimSpace(containerName)
	if c == nil || contentUID == "" || containerName == "" {
		return false, fmt.Errorf("snapshot commit index lookup needs a contentUID and a containerName (got %q, %q)", contentUID, containerName)
	}
	_, notFound, err := c.getOptionalObjectMetadata(ctx, fmt.Sprintf("%s/%s", c.objectPrefix(contentUID, containerName), indexFileName))
	if err != nil {
		return false, err
	}
	return notFound, nil
}

// workloadStateSnapshotMissing reports whether ws.LastSnapshotID definitively no longer
// exists: its gcs-index.json returned HTTP 404 in the recorded ws.SnapshotBucket for the
// recorded ws.ContainerName (and recorded ws.Namespace under NamespaceIsolation). An
// unrecorded location is an error, never a definitive answer.
func (c *Client) workloadStateSnapshotMissing(ctx context.Context, ws *WorkloadState) (bool, error) {
	if c == nil || ws == nil {
		return false, errors.New("missing client or workload state")
	}
	bucket := strings.TrimSpace(ws.SnapshotBucket)
	container := strings.TrimSpace(ws.ContainerName)
	snapID := strings.TrimSpace(ws.LastSnapshotID)
	if bucket == "" || container == "" || snapID == "" {
		return false, fmt.Errorf("workload state %q does not record the snapshot bucket, container, and ID", ws.LogicalKey)
	}
	client := c.WithBucket(bucket)
	if c.NamespaceIsolation {
		ns := strings.TrimSpace(ws.Namespace)
		if ns == "" {
			return false, fmt.Errorf("workload state %q does not record its namespace", ws.LogicalKey)
		}
		client = client.WithNamespace(ns)
	}
	return client.SnapshotCommitIndexMissing(ctx, snapID, container)
}

// ReferencedWorkloadSnapshots returns the set of snapshot IDs currently referenced
// by active WorkloadState files in GCS (updated within maxAge when maxAge > 0) so
// orphan garbage collection on one worker cluster never deletes a snapshot that is
// awaiting MultiKueue restoration on another cluster. Objects whose GCS metadata
// timestamp already exceeds max(maxAge, 7d) are skipped before download ((1),
// while active corrupt or tampered state.json files fail closed.
func (c *Client) ReferencedWorkloadSnapshots(ctx context.Context, maxAge time.Duration) (map[string]bool, error) {
	return c.ReferencedWorkloadSnapshotsAt(ctx, time.Now(), maxAge)
}

// ReferencedWorkloadSnapshotsAt evaluates active WorkloadState references relative
// to caller-supplied reference clock now (falling back to time.Now() when now is zero).
func (c *Client) ReferencedWorkloadSnapshotsAt(ctx context.Context, now time.Time, maxAge time.Duration) (map[string]bool, error) {
	items, err := c.listObjectsWithPrefix(ctx, c.workloadsBasePrefix())
	if err != nil {
		return nil, err
	}
	refs := make(map[string]bool)
	if now.IsZero() {
		now = time.Now()
	}
	maxObjectAge := maxAge
	if maxObjectAge > 0 && maxObjectAge < 7*24*time.Hour {
		maxObjectAge = 7 * 24 * time.Hour
	}
	isExpiredObjectMeta := func(item gcsListItem) bool {
		if maxObjectAge <= 0 {
			return false
		}
		metaTimeRaw := strings.TrimSpace(item.Updated)
		if metaTimeRaw == "" {
			metaTimeRaw = strings.TrimSpace(item.TimeCreated)
		}
		if metaTimeRaw == "" {
			return false
		}
		metaTS, pErr := time.Parse(time.RFC3339Nano, metaTimeRaw)
		return pErr == nil && !metaTS.IsZero() && now.Sub(metaTS) > maxObjectAge
	}
	for _, item := range items {
		if !strings.HasSuffix(item.Name, "/state.json") {
			continue
		}
		if isExpiredObjectMeta(item) {
			continue
		}
		data, notFound, dErr := c.downloadOptionalBytesWithRetry(ctx, item.Name)
		if dErr != nil {
			return nil, fmt.Errorf("read workload state %s: %w", item.Name, dErr)
		}
		if notFound {
			continue
		}
		var st WorkloadState
		if err := json.Unmarshal(data, &st); err != nil {
			return nil, fmt.Errorf("parse workload state %s: %w", item.Name, err)
		}
		if err := c.verifyWorkloadStateSignature(st, !c.RequireSignedManifests); err != nil {
			return nil, fmt.Errorf("verify workload state %s: %w", item.Name, err)
		}
		effectiveMaxAge := maxAge
		phase := strings.TrimSpace(st.Phase)
		if (strings.EqualFold(phase, "Suspended") || strings.EqualFold(phase, "Migrating")) && effectiveMaxAge > 0 && effectiveMaxAge < 7*24*time.Hour {
			effectiveMaxAge = 7 * 24 * time.Hour
		}
		if effectiveMaxAge > 0 && !st.UpdatedAt.IsZero() && now.Sub(st.UpdatedAt) > effectiveMaxAge {
			continue
		}
		if s := strings.TrimSpace(st.LastSnapshotID); s != "" {
			refs[s] = true
		}
		if s := strings.TrimSpace(st.PreviousSnapshotID); s != "" {
			refs[s] = true
		}
		if s := strings.TrimSpace(st.ActiveRestoreSnapshotID); s != "" {
			refs[s] = true
		}
	}
	return refs, nil
}

type DeleteStats struct {
	DeletedObjects int
	ReclaimedBytes int64
	Duration       time.Duration
}

type SnapshotMeta struct {
	ContentUID string
	Committed  bool
	CreatedAt  time.Time
	TotalBytes int64
}

type SnapshotProgress struct {
	ContentUID        string
	Bucket            string
	StartedAt         time.Time
	LastObjectAt      time.Time
	UploadedObjects   int
	UploadedChunks    int
	UploadedBytes     int64
	ChunkSize         int64
	Committed         bool
	AvgThroughputMBps float64
}

// InspectSnapshotProgress summarizes how much of a snapshot (committed or interrupted
// mid-preemption) was uploaded to GCS so operators can estimate total snapshot duration
// even if a Spot VM was hard-terminated before gcs-index.json committed.
func (c *Client) InspectSnapshotProgress(ctx context.Context, contentUID, containerName string) (*SnapshotProgress, error) {
	contentUID = strings.TrimSpace(contentUID)
	if contentUID == "" {
		return nil, fmt.Errorf("empty contentUID")
	}
	if strings.TrimSpace(containerName) == "" {
		containerName = "trainer"
	}
	basePrefix := c.objectPrefix(contentUID, containerName)
	items, err := c.listObjectsWithPrefix(ctx, basePrefix+"/")
	if err != nil {
		return nil, err
	}
	prog := &SnapshotProgress{
		ContentUID: contentUID,
		Bucket:     c.Bucket,
	}
	if ipBytes, notFound, ipErr := c.downloadOptionalBytesWithRetry(ctx, fmt.Sprintf("%s/%s", basePrefix, inProgressFileName)); ipErr == nil && !notFound {
		var ip InProgressSnapshot
		if json.Unmarshal(ipBytes, &ip) == nil {
			prog.StartedAt = ip.StartedAt
			prog.ChunkSize = ip.ChunkSize
		}
	}
	var earliest time.Time
	for _, item := range items {
		if strings.HasSuffix(item.Name, "/"+indexFileName) {
			prog.Committed = true
			continue
		}
		if strings.HasSuffix(item.Name, "/"+inProgressFileName) {
			continue
		}
		prog.UploadedObjects++
		if strings.Contains(item.Name, "/chunks/") {
			prog.UploadedChunks++
		}
		if sz, pErr := strconv.ParseInt(item.Size, 10, 64); pErr == nil {
			prog.UploadedBytes += sz
		}
		if item.TimeCreated != "" {
			if ts, tErr := time.Parse(time.RFC3339Nano, item.TimeCreated); tErr == nil {
				if earliest.IsZero() || ts.Before(earliest) {
					earliest = ts
				}
				if ts.After(prog.LastObjectAt) {
					prog.LastObjectAt = ts
				}
			}
		}
	}
	if prog.Committed && prog.ChunkSize <= 0 {
		if idxBytes, notFound, idxErr := c.downloadOptionalBytesWithRetry(ctx, fmt.Sprintf("%s/%s", basePrefix, indexFileName)); idxErr == nil && !notFound {
			var idx SnapshotIndex
			if json.Unmarshal(idxBytes, &idx) == nil && idx.ChunkSize > 0 {
				prog.ChunkSize = idx.ChunkSize
			}
		}
	}
	if prog.StartedAt.IsZero() && !earliest.IsZero() {
		prog.StartedAt = earliest
	}
	if !prog.StartedAt.IsZero() && !prog.LastObjectAt.IsZero() && prog.LastObjectAt.After(prog.StartedAt) {
		dur := prog.LastObjectAt.Sub(prog.StartedAt)
		prog.AvgThroughputMBps = float64(prog.UploadedBytes) / (1024 * 1024) / max(dur.Seconds(), 0.001)
	}
	return prog, nil
}

// VerifySnapshotCommitted fetches and validates the snapshot's gcs-index.json commit marker
// in GCS, confirming that all chunks and metadata files (manifest.yaml, pstree.img)
// were completely uploaded and recorded.
func (c *Client) VerifySnapshotCommitted(ctx context.Context, contentUID, containerName string) (*SnapshotIndex, error) {
	if strings.TrimSpace(contentUID) == "" {
		return nil, fmt.Errorf("empty contentUID")
	}
	if strings.TrimSpace(containerName) == "" {
		containerName = "trainer"
	}
	basePrefix := c.objectPrefix(contentUID, containerName)
	indexObj := fmt.Sprintf("%s/%s", basePrefix, indexFileName)
	idxBytes, err := c.downloadBytesWithRetry(ctx, indexObj)
	if err != nil {
		return nil, fmt.Errorf("snapshot %s commit index missing or unreadable: %w", contentUID, err)
	}
	var idx SnapshotIndex
	if err := json.Unmarshal(idxBytes, &idx); err != nil {
		return nil, fmt.Errorf("snapshot %s commit index corrupted: %w", contentUID, err)
	}
	if idx.ContentUID != contentUID {
		return nil, fmt.Errorf("snapshot index contentUID mismatch: got %q, want %q", idx.ContentUID, contentUID)
	}
	if err := c.validateSnapshotIndexMetadata(idx, contentUID, containerName); err != nil {
		return nil, err
	}
	if idx.TotalBytes <= 0 || idx.TotalChunks <= 0 {
		return nil, fmt.Errorf("snapshot %s index has zero bytes (%d) or chunks (%d)", contentUID, idx.TotalBytes, idx.TotalChunks)
	}
	if err := c.verifySnapshotIndexSignature(idx); err != nil {
		return nil, err
	}
	hasManifest := false
	hasPstree := false
	for _, f := range idx.Files {
		if f.LinkTarget != "" {
			return nil, fmt.Errorf("snapshot %s index contains disallowed symlink entry %q", contentUID, f.RelPath)
		}
		if _, relErr := validateSnapshotRelPath(f.RelPath); relErr != nil {
			return nil, fmt.Errorf("snapshot %s index contains invalid file path %q: %w", contentUID, f.RelPath, relErr)
		}
		switch f.RelPath {
		case "manifest.yaml", "checkpoint-manifest.yaml":
			hasManifest = f.Size > 0
		case "pstree.img":
			hasPstree = f.Size > 0
		}
	}
	if !hasManifest || !hasPstree {
		return nil, fmt.Errorf("snapshot %s index missing required files (manifest=%v, pstree=%v)", contentUID, hasManifest, hasPstree)
	}
	return &idx, nil
}

// IsTransientVerificationError reports whether an error from VerifySnapshotCommitted
// was caused by a transient GCS/network/auth/HTTP failure (for example 5xx, 429,
// timeout, or token refresh failure) rather than a definitively missing (HTTP 404)
// or permanently corrupt/tampered gcs-index.json commit marker.
func IsTransientVerificationError(err error) bool {
	if err == nil {
		return false
	}
	var httpErr *gcsHTTPStatusError
	if errors.As(err, &httpErr) {
		return httpErr.StatusCode != http.StatusNotFound
	}
	if errors.Is(err, context.DeadlineExceeded) || errors.Is(err, context.Canceled) {
		return true
	}
	var netErr net.Error
	if errors.As(err, &netErr) {
		return true
	}
	return strings.Contains(err.Error(), "commit index missing or unreadable:")
}

type gcsListItem struct {
	Name        string `json:"name"`
	Size        string `json:"size"`
	CRC32C      string `json:"crc32c"`
	TimeCreated string `json:"timeCreated"`
	Updated     string `json:"updated"`
}

type gcsListResponse struct {
	NextPageToken string        `json:"nextPageToken"`
	Prefixes      []string      `json:"prefixes"`
	Items         []gcsListItem `json:"items"`
}

func (c *Client) listPageWithRetry(ctx context.Context, u, targetLabel string) (gcsListResponse, error) {
	if err := c.ValidateEndpoint(); err != nil {
		return gcsListResponse{}, c.redactClientError(err)
	}
	var page gcsListResponse
	err := c.doWithGCSRetry(ctx, "list", targetLabel, func(_ int) error {
		watchdog := newStallWatchdog(ctx, c.effectiveDownloadStallTimeout())
		defer watchdog.Stop()
		attemptCtx := watchdog.Context()

		tok, tokErr := c.getAccessToken(attemptCtx)
		if tokErr != nil {
			return watchdog.NormalizeError(tokErr)
		}
		req, reqErr := http.NewRequestWithContext(attemptCtx, http.MethodGet, u, nil)
		if reqErr != nil {
			return reqErr
		}
		req.Header.Set("Authorization", "Bearer "+tok)
		resp, doErr := c.pickHTTPClient().Do(req)
		if doErr != nil {
			doErr = watchdog.NormalizeError(doErr)
			metrics.Default().RecordGCSRequest("list", metrics.StatusClassFromHTTP(0, doErr))
			return doErr
		}
		watchdog.Touch()
		body, readErr := io.ReadAll(&progressReader{r: resp.Body, watchdog: watchdog})
		resp.Body.Close()
		if readErr != nil {
			readErr = watchdog.NormalizeError(readErr)
			metrics.Default().RecordGCSRequest("list", metrics.StatusClassFromHTTP(0, readErr))
			return readErr
		}
		metrics.Default().RecordGCSRequest("list", metrics.StatusClassFromHTTP(resp.StatusCode, nil))
		if resp.StatusCode == http.StatusOK {
			var parsed gcsListResponse
			if unmarshalErr := json.Unmarshal(body, &parsed); unmarshalErr != nil {
				return fmt.Errorf("decode GCS list response for %s: %w", targetLabel, unmarshalErr)
			}
			page = parsed
			return nil
		}
		ra, hasRA := parseRetryAfterHeader(resp.Header.Get("Retry-After"))
		return &gcsHTTPStatusError{
			Op:         "list",
			ObjectName: targetLabel,
			StatusCode: resp.StatusCode,
			Body:       string(body),
			RetryAfter: ra,
			HasRetry:   hasRA,
		}
	})
	if err != nil {
		return gcsListResponse{}, err
	}
	return page, nil
}

func (c *Client) listObjectsWithPrefix(ctx context.Context, prefix string) ([]gcsListItem, error) {
	var all []gcsListItem
	pageToken := ""
	for {
		var page gcsListResponse
		var err error
		if c.IsS3() {
			err = c.doWithGCSRetry(ctx, "list", prefix, func(_ int) error {
				p, lErr := c.listObjectsV2S3Once(ctx, prefix, "", 1000, pageToken)
				if lErr != nil {
					return lErr
				}
				page = p
				return nil
			})
		} else if c.shouldUseGCSXML() {
			err = c.doWithGCSRetry(ctx, "list", prefix, func(_ int) error {
				p, lErr := c.listObjectsV2GCSXMLOnce(ctx, prefix, "", 1000, pageToken)
				if lErr != nil {
					return lErr
				}
				page = p
				return nil
			})
		} else {
			u := fmt.Sprintf("%s/storage/v1/b/%s/o?prefix=%s&maxResults=1000&fields=nextPageToken,items(name,size,crc32c,timeCreated,updated)",
				c.baseURL(), url.PathEscape(c.Bucket), url.QueryEscape(prefix))
			if pageToken != "" {
				u += "&pageToken=" + url.QueryEscape(pageToken)
			}
			page, err = c.listPageWithRetry(ctx, u, prefix)
			var statusErr *gcsHTTPStatusError
			if err != nil && c.effectiveGCSProtocol() == GCSProtocolAuto &&
				errors.As(err, &statusErr) && isZonalOrRapidStorageJSONRejection(statusErr.StatusCode, statusErr.Body) {
				c.markBucketUsesGCSXML()
				err = c.doWithGCSRetry(ctx, "list", prefix, func(_ int) error {
					p, lErr := c.listObjectsV2GCSXMLOnce(ctx, prefix, "", 1000, pageToken)
					if lErr != nil {
						return lErr
					}
					page = p
					return nil
				})
			}
		}
		if err != nil {
			return nil, err
		}
		all = append(all, page.Items...)
		if page.NextPageToken == "" {
			break
		}
		pageToken = page.NextPageToken
	}
	return all, nil
}

// DeleteObject deletes a single GCS object idempotently (treating 404 Not Found as success)
// using the deadline-bounded retry policy.
func (c *Client) DeleteObject(ctx context.Context, objectName string) error {
	objectName = strings.TrimSpace(objectName)
	if objectName == "" {
		return nil
	}
	return c.deleteObjectWithRetry(ctx, objectName)
}

func (c *Client) deleteObjectWithRetry(ctx context.Context, objectName string) error {
	return c.deleteObjectWithGenerationMatchRetry(ctx, objectName, "")
}

// deleteObjectWithGenerationMatchRetry deletes objectName, adding ifGenerationMatch when
// ifGenerationMatch is non-empty. HTTP 404 counts as success; HTTP 412 surfaces as a
// gcsHTTPStatusError wrapping ErrPreconditionFailed and is never retried.
func (c *Client) deleteObjectWithGenerationMatchRetry(ctx context.Context, objectName, ifGenerationMatch string) error {
	return c.doWithGCSRetry(ctx, "delete", objectName, func(_ int) error {
		if c.IsS3() {
			return c.deleteObjectS3Once(ctx, objectName, ifGenerationMatch)
		}
		if c.shouldUseGCSXML() {
			return c.deleteObjectGCSXMLOnce(ctx, objectName, ifGenerationMatch)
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
		u := fmt.Sprintf("%s/storage/v1/b/%s/o/%s",
			c.baseURL(), url.PathEscape(c.Bucket), url.PathEscape(objectName))
		if ifGenerationMatch != "" {
			u += "?ifGenerationMatch=" + url.QueryEscape(ifGenerationMatch)
		}
		req, err := http.NewRequestWithContext(attemptCtx, http.MethodDelete, u, nil)
		if err != nil {
			return err
		}
		req.Header.Set("Authorization", "Bearer "+tok)
		resp, err := c.pickHTTPClient().Do(req)
		if err != nil {
			err = watchdog.NormalizeError(err)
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
		if c.effectiveGCSProtocol() == GCSProtocolAuto && isZonalOrRapidStorageJSONRejection(resp.StatusCode, string(body)) {
			c.markBucketUsesGCSXML()
			return c.deleteObjectGCSXMLOnce(ctx, objectName, ifGenerationMatch)
		}
		ra, hasRA := parseRetryAfterHeader(resp.Header.Get("Retry-After"))
		return &gcsHTTPStatusError{
			Op:         "delete",
			ObjectName: objectName,
			StatusCode: resp.StatusCode,
			Body:       string(body),
			RetryAfter: ra,
			HasRetry:   hasRA,
		}
	})
}

// ErrCrossNamespaceSnapshotDelete indicates that DeleteSnapshot or DeleteSnapshotInNamespace
// refused to delete a snapshot whose commit marker records a different Kubernetes namespace.
var ErrCrossNamespaceSnapshotDelete = errors.New("cross-namespace snapshot deletion refused")

// DeleteSnapshot deletes all GCS objects belonging to contentUID (<Prefix>/<contentUID>/).
// When c.Namespace is set, it verifies gcs-index.json namespace ownership before deleting.
// It deletes any gcs-index.json commit markers FIRST so the snapshot is atomically
// uncommitted before removing its data chunks across 64 parallel workers.
func (c *Client) DeleteSnapshot(ctx context.Context, contentUID string, log logr.Logger) (DeleteStats, error) {
	if c == nil {
		return DeleteStats{}, nil
	}
	return c.DeleteSnapshotInNamespace(ctx, c.Namespace, contentUID, log)
}

// DeleteSnapshotInNamespace deletes all GCS objects belonging to contentUID while verifying
// (whenever expectedNamespace is non-empty) that any gcs-index.json commit marker or
// in-progress.json marker under the snapshot prefix does not belong to a different namespace,
// even when NamespaceIsolation is disabled.
func (c *Client) DeleteSnapshotInNamespace(ctx context.Context, expectedNamespace, contentUID string, log logr.Logger) (DeleteStats, error) {
	if c == nil {
		return DeleteStats{}, nil
	}
	contentUID = strings.TrimSpace(contentUID)
	if contentUID == "" {
		return DeleteStats{}, nil
	}
	expectedNS := sanitizeNamespaceSegment(expectedNamespace)
	effective := c
	if expectedNS != "" && c.NamespaceIsolation && c.Namespace == "" {
		effective = c.WithNamespace(expectedNS)
	}
	if expectedNS == "" && effective.Namespace != "" {
		expectedNS = sanitizeNamespaceSegment(effective.Namespace)
	}

	start := time.Now()
	root := effective.snapshotRootPrefix()
	prefix := fmt.Sprintf("%s/", contentUID)
	if root != "" {
		prefix = fmt.Sprintf("%s/%s/", root, contentUID)
	}
	items, err := effective.listObjectsWithPrefix(ctx, prefix)
	if err != nil {
		return DeleteStats{}, err
	}
	if len(items) == 0 && effective.NamespaceIsolation && effective.Namespace == "" && expectedNS == "" {
		nsRoot := "ns/"
		if strings.TrimSpace(effective.Prefix) != "" {
			nsRoot = strings.Trim(effective.Prefix, "/") + "/ns/"
		}
		nsPrefixes, nsErr := effective.listDelimitedPrefixes(ctx, nsRoot)
		if nsErr != nil {
			return DeleteStats{}, nsErr
		}
		for _, nsp := range nsPrefixes {
			nsItems, iErr := effective.listObjectsWithPrefix(ctx, nsp+contentUID+"/")
			if iErr != nil {
				return DeleteStats{}, iErr
			}
			items = append(items, nsItems...)
		}
	}
	if len(items) == 0 {
		return DeleteStats{Duration: time.Since(start)}, nil
	}

	var indexObjects []string
	var inProgObjects []string
	var chunkObjects []string
	var totalBytes int64
	for _, item := range items {
		if sz, pErr := strconv.ParseInt(item.Size, 10, 64); pErr == nil {
			totalBytes += sz
		}
		if strings.HasSuffix(item.Name, "/"+indexFileName) {
			indexObjects = append(indexObjects, item.Name)
		} else {
			if strings.HasSuffix(item.Name, "/"+inProgressFileName) {
				inProgObjects = append(inProgObjects, item.Name)
			}
			chunkObjects = append(chunkObjects, item.Name)
		}
	}

	// Verify namespace ownership on commit markers (and in-progress markers if uncommitted)
	// before deleting any object so cross-namespace deletion is impossible even when
	// NamespaceIsolation=false.
	if expectedNS != "" {
		for _, idxObj := range indexObjects {
			idxBytes, notFound, dlErr := effective.downloadOptionalBytesWithRetry(ctx, idxObj)
			if dlErr != nil {
				return DeleteStats{}, fmt.Errorf("verify snapshot %s namespace from %s before delete: %w", contentUID, idxObj, dlErr)
			}
			if notFound {
				continue
			}
			var idx SnapshotIndex
			if uErr := json.Unmarshal(idxBytes, &idx); uErr != nil {
				return DeleteStats{}, fmt.Errorf("parse snapshot %s commit index %s before delete: %w", contentUID, idxObj, uErr)
			}
			if gotNS := sanitizeNamespaceSegment(idx.Namespace); gotNS != "" && gotNS != expectedNS {
				return DeleteStats{}, fmt.Errorf("%w: snapshot %s index %s belongs to namespace %q, expected %q",
					ErrCrossNamespaceSnapshotDelete, contentUID, idxObj, idx.Namespace, expectedNS)
			}
		}
		if len(indexObjects) == 0 {
			for _, ipObj := range inProgObjects {
				ipBytes, notFound, dlErr := effective.downloadOptionalBytesWithRetry(ctx, ipObj)
				if dlErr != nil {
					return DeleteStats{}, fmt.Errorf("verify snapshot %s namespace from %s before delete: %w", contentUID, ipObj, dlErr)
				}
				if notFound {
					continue
				}
				var ipMeta struct {
					Namespace string `json:"namespace"`
				}
				if json.Unmarshal(ipBytes, &ipMeta) == nil {
					if gotNS := sanitizeNamespaceSegment(ipMeta.Namespace); gotNS != "" && gotNS != expectedNS {
						return DeleteStats{}, fmt.Errorf("%w: in-progress snapshot %s (%s) belongs to namespace %q, expected %q",
							ErrCrossNamespaceSnapshotDelete, contentUID, ipObj, ipMeta.Namespace, expectedNS)
					}
				}
			}
		}
	}

	// Step 1: Delete gcs-index.json commit markers first.
	for _, idxObj := range indexObjects {
		if err := effective.deleteObjectWithRetry(ctx, idxObj); err != nil {
			return DeleteStats{}, err
		}
	}

	// Step 2: Parallel fan-out deletion of remaining chunk and metadata objects.
	workers := min(64, max(1, len(chunkObjects)))
	objCh := make(chan string, len(chunkObjects))
	for _, name := range chunkObjects {
		objCh <- name
	}
	close(objCh)

	var wg sync.WaitGroup
	var firstErr atomicFirstErr
	for w := 0; w < workers; w++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for name := range objCh {
				if firstErr.Load() != nil {
					return
				}
				if err := effective.deleteObjectWithRetry(ctx, name); err != nil {
					firstErr.StoreIfNil(err)
					return
				}
			}
		}()
	}
	wg.Wait()
	if errVal := firstErr.Load(); errVal != nil {
		return DeleteStats{}, errVal
	}

	stats := DeleteStats{
		DeletedObjects: len(items),
		ReclaimedBytes: totalBytes,
		Duration:       time.Since(start),
	}
	log.Info("GCS snapshot garbage collection complete",
		"bucket", effective.Bucket,
		"contentUID", contentUID,
		"deleted_objects", stats.DeletedObjects,
		"reclaimed_bytes", stats.ReclaimedBytes,
		"reclaimed_mib", fmt.Sprintf("%.1f", float64(stats.ReclaimedBytes)/(1024*1024)),
		"duration", stats.Duration.Round(time.Millisecond).String(),
	)
	return stats, nil
}

func (c *Client) listDelimitedPrefixes(ctx context.Context, basePrefix string) ([]string, error) {
	var prefixes []string
	pageToken := ""
	for {
		var page gcsListResponse
		var err error
		if c.IsS3() {
			err = c.doWithGCSRetry(ctx, "list", basePrefix, func(_ int) error {
				p, lErr := c.listObjectsV2S3Once(ctx, basePrefix, "/", 1000, pageToken)
				if lErr != nil {
					return lErr
				}
				page = p
				return nil
			})
		} else if c.shouldUseGCSXML() {
			err = c.doWithGCSRetry(ctx, "list", basePrefix, func(_ int) error {
				p, lErr := c.listObjectsV2GCSXMLOnce(ctx, basePrefix, "/", 1000, pageToken)
				if lErr != nil {
					return lErr
				}
				page = p
				return nil
			})
		} else {
			u := fmt.Sprintf("%s/storage/v1/b/%s/o?prefix=%s&delimiter=/&maxResults=1000&fields=nextPageToken,prefixes",
				c.baseURL(), url.PathEscape(c.Bucket), url.QueryEscape(basePrefix))
			if pageToken != "" {
				u += "&pageToken=" + url.QueryEscape(pageToken)
			}
			page, err = c.listPageWithRetry(ctx, u, basePrefix)
			var statusErr *gcsHTTPStatusError
			if err != nil && c.effectiveGCSProtocol() == GCSProtocolAuto &&
				errors.As(err, &statusErr) && isZonalOrRapidStorageJSONRejection(statusErr.StatusCode, statusErr.Body) {
				c.markBucketUsesGCSXML()
				err = c.doWithGCSRetry(ctx, "list", basePrefix, func(_ int) error {
					p, lErr := c.listObjectsV2GCSXMLOnce(ctx, basePrefix, "/", 1000, pageToken)
					if lErr != nil {
						return lErr
					}
					page = p
					return nil
				})
			}
		}
		if err != nil {
			return nil, err
		}
		prefixes = append(prefixes, page.Prefixes...)
		if page.NextPageToken == "" {
			break
		}
		pageToken = page.NextPageToken
	}
	return prefixes, nil
}

// SnapshotRef identifies a top-level snapshot directory in GCS along with its
// Kubernetes namespace when NamespaceIsolation is enabled (<Prefix>/ns/<Namespace>/<SnapshotID>/).
type SnapshotRef struct {
	Namespace  string
	SnapshotID string
}

// ListSnapshotRefs lists top-level snapshot directories (both sharded <4hex>-snap-* and
// legacy snap-*) under <Prefix>/ and <Prefix>/ns/<namespace>/ (when NamespaceIsolation is
// enabled) using delimited prefix pagination without scanning chunk objects, preserving
// each snapshot's namespace.
func (c *Client) ListSnapshotRefs(ctx context.Context) ([]SnapshotRef, error) {
	var refs []SnapshotRef
	seen := make(map[SnapshotRef]bool)

	scopedNS := ""
	if c.NamespaceIsolation {
		scopedNS = sanitizeNamespaceSegment(c.Namespace)
	}

	root := c.snapshotRootPrefix()
	rootPrefix := ""
	if root != "" {
		rootPrefix = root + "/"
	}
	prefixes, err := c.listDelimitedPrefixes(ctx, rootPrefix)
	if err != nil {
		return nil, err
	}
	for _, p := range prefixes {
		trimmed := strings.TrimSuffix(p, "/")
		if rootPrefix != "" {
			trimmed = strings.TrimPrefix(trimmed, rootPrefix)
		}
		ref := SnapshotRef{Namespace: scopedNS, SnapshotID: trimmed}
		if IsValidSnapshotID(trimmed) && !seen[ref] {
			seen[ref] = true
			refs = append(refs, ref)
		}
	}
	if c.NamespaceIsolation && c.Namespace == "" {
		nsRoot := "ns/"
		if strings.TrimSpace(c.Prefix) != "" {
			nsRoot = strings.Trim(c.Prefix, "/") + "/ns/"
		}
		nsPrefixes, nsErr := c.listDelimitedPrefixes(ctx, nsRoot)
		if nsErr != nil {
			return nil, nsErr
		}
		for _, nsp := range nsPrefixes {
			ns := strings.TrimSuffix(strings.TrimPrefix(nsp, nsRoot), "/")
			snapPrefixes, sErr := c.listDelimitedPrefixes(ctx, nsp)
			if sErr != nil {
				return nil, sErr
			}
			for _, sp := range snapPrefixes {
				trimmed := strings.TrimPrefix(strings.TrimSuffix(sp, "/"), nsp)
				ref := SnapshotRef{Namespace: ns, SnapshotID: trimmed}
				if IsValidSnapshotID(trimmed) && !seen[ref] {
					seen[ref] = true
					refs = append(refs, ref)
				}
			}
		}
	}
	return refs, nil
}

// ListSnapshots lists top-level snapshot directories (both sharded <4hex>-snap-* and
// legacy snap-*) under <Prefix>/ and <Prefix>/ns/*/ (when NamespaceIsolation is enabled).
func (c *Client) ListSnapshots(ctx context.Context) ([]string, error) {
	refs, err := c.ListSnapshotRefs(ctx)
	if err != nil {
		return nil, err
	}
	snapshots := make([]string, 0, len(refs))
	seen := make(map[string]bool, len(refs))
	for _, ref := range refs {
		if !seen[ref.SnapshotID] {
			seen[ref.SnapshotID] = true
			snapshots = append(snapshots, ref.SnapshotID)
		}
	}
	return snapshots, nil
}

// CheckBucketAccess verifies that c.Bucket exists and that the client credentials can
// list objects under the workload state prefix. It first issues a best-effort bucket
// metadata GET (tolerating HTTP 403 when object-only IAM such as roles/storage.objectAdmin
// omits storage.buckets.get while failing immediately on HTTP 404/401) followed by a
// 1-object list check on workloadsBasePrefix(). When readable, the bucket's location
// string is returned.
func (c *Client) CheckBucketAccess(ctx context.Context) (string, error) {
	if c == nil || strings.TrimSpace(c.Bucket) == "" {
		return "", fmt.Errorf("GCS bucket name is empty")
	}
	if err := c.ValidateEndpoint(); err != nil {
		return "", c.redactClientError(err)
	}
	if c.IsS3() {
		return c.checkBucketAccessS3(ctx)
	}
	prefix := c.workloadsBasePrefix()
	if c.shouldUseGCSXML() {
		err := c.doWithGCSRetry(ctx, "list", prefix, func(_ int) error {
			_, lErr := c.listObjectsV2GCSXMLOnce(ctx, prefix, "", 1, "")
			return lErr
		})
		return "", err
	}
	var location string
	metaErr := c.doWithGCSRetry(ctx, "metadata", c.Bucket, func(_ int) error {
		watchdog := newStallWatchdog(ctx, c.effectiveDownloadStallTimeout())
		defer watchdog.Stop()
		attemptCtx := watchdog.Context()

		tok, tokErr := c.getAccessToken(attemptCtx)
		if tokErr != nil {
			return watchdog.NormalizeError(tokErr)
		}
		metaURL := fmt.Sprintf("%s/storage/v1/b/%s?fields=name,location",
			c.baseURL(), url.PathEscape(c.Bucket))
		req, reqErr := http.NewRequestWithContext(attemptCtx, http.MethodGet, metaURL, nil)
		if reqErr != nil {
			return reqErr
		}
		req.Header.Set("Authorization", "Bearer "+tok)
		resp, doErr := c.pickHTTPClient().Do(req)
		if doErr != nil {
			doErr = watchdog.NormalizeError(doErr)
			metrics.Default().RecordGCSRequest("metadata", metrics.StatusClassFromHTTP(0, doErr))
			return doErr
		}
		watchdog.Touch()
		body, readErr := io.ReadAll(io.LimitReader(&progressReader{r: resp.Body, watchdog: watchdog}, 4096))
		resp.Body.Close()
		if readErr != nil {
			readErr = watchdog.NormalizeError(readErr)
			metrics.Default().RecordGCSRequest("metadata", metrics.StatusClassFromHTTP(0, readErr))
			return readErr
		}
		metrics.Default().RecordGCSRequest("metadata", metrics.StatusClassFromHTTP(resp.StatusCode, nil))
		if resp.StatusCode == http.StatusOK {
			var parsed struct {
				Location string `json:"location"`
			}
			if json.Unmarshal(body, &parsed) == nil {
				location = strings.TrimSpace(parsed.Location)
			}
			return nil
		}
		if resp.StatusCode == http.StatusForbidden {
			// roles/storage.objectAdmin grants storage.objects.list without storage.buckets.get;
			// defer authoritative access verification to the 1-object list check below.
			return nil
		}
		if c.effectiveGCSProtocol() == GCSProtocolAuto && isZonalOrRapidStorageJSONRejection(resp.StatusCode, string(body)) {
			c.markBucketUsesGCSXML()
			return nil
		}
		ra, hasRA := parseRetryAfterHeader(resp.Header.Get("Retry-After"))
		return &gcsHTTPStatusError{
			Op:         "metadata",
			ObjectName: c.Bucket,
			StatusCode: resp.StatusCode,
			Body:       string(body),
			RetryAfter: ra,
			HasRetry:   hasRA,
		}
	})
	if metaErr != nil {
		return "", metaErr
	}
	if c.shouldUseGCSXML() {
		err := c.doWithGCSRetry(ctx, "list", prefix, func(_ int) error {
			_, lErr := c.listObjectsV2GCSXMLOnce(ctx, prefix, "", 1, "")
			return lErr
		})
		return location, err
	}
	listURL := fmt.Sprintf("%s/storage/v1/b/%s/o?prefix=%s&maxResults=1&fields=items(name)",
		c.baseURL(), url.PathEscape(c.Bucket), url.QueryEscape(prefix))
	if _, err := c.listPageWithRetry(ctx, listURL, prefix); err != nil {
		var statusErr *gcsHTTPStatusError
		if c.effectiveGCSProtocol() == GCSProtocolAuto &&
			errors.As(err, &statusErr) && isZonalOrRapidStorageJSONRejection(statusErr.StatusCode, statusErr.Body) {
			c.markBucketUsesGCSXML()
			xmlErr := c.doWithGCSRetry(ctx, "list", prefix, func(_ int) error {
				_, lErr := c.listObjectsV2GCSXMLOnce(ctx, prefix, "", 1, "")
				return lErr
			})
			return location, xmlErr
		}
		return "", err
	}
	return location, nil
}
