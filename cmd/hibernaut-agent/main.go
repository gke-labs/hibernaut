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

package main

import (
	"bytes"
	"cmp"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"io/fs"
	"math"
	"net"
	"net/http"
	"os"
	"os/exec"
	"os/signal"
	"path/filepath"
	"regexp"
	"runtime"
	"runtime/debug"
	"slices"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"syscall"
	"time"
	"unicode/utf8"

	"github.com/go-logr/logr"
	"golang.org/x/sys/unix"
	batchv1 "k8s.io/api/batch/v1"
	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	apimeta "k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/labels"
	"k8s.io/apimachinery/pkg/runtime/schema"
	k8stypes "k8s.io/apimachinery/pkg/types"
	"k8s.io/client-go/dynamic"
	"k8s.io/client-go/dynamic/dynamicinformer"
	"k8s.io/client-go/informers"
	"k8s.io/client-go/kubernetes"
	corelisters "k8s.io/client-go/listers/core/v1"
	"k8s.io/client-go/rest"
	"k8s.io/client-go/tools/cache"
	"k8s.io/utils/ptr"

	"github.com/GoogleCloudPlatform/gke-hibernaut/pkg/buildinfo"
	"github.com/GoogleCloudPlatform/gke-hibernaut/pkg/events"
	"github.com/GoogleCloudPlatform/gke-hibernaut/pkg/gcsstore"
	"github.com/GoogleCloudPlatform/gke-hibernaut/pkg/internalauth"
	"github.com/GoogleCloudPlatform/gke-hibernaut/pkg/metrics"
	"github.com/GoogleCloudPlatform/gke-hibernaut/pkg/workload"
	"github.com/ai-dynamo/snapshot/agent/pkg/cuda"
	"github.com/ai-dynamo/snapshot/agent/pkg/executor"
	"github.com/ai-dynamo/snapshot/agent/pkg/logging"
	"github.com/ai-dynamo/snapshot/agent/pkg/nsmount"
	"github.com/ai-dynamo/snapshot/agent/pkg/restoreproxy"
	snapshotruntime "github.com/ai-dynamo/snapshot/agent/pkg/runtime"
	"github.com/ai-dynamo/snapshot/agent/pkg/types"
	"github.com/ai-dynamo/snapshot/api/compat"
	"github.com/ai-dynamo/snapshot/api/podcontract"
)

const (
	labelEnabled                    = workload.LabelEnabled
	annTriggerPreemption            = "hibernaut.gke.io/trigger-preemption"
	annRestoreFrom                  = "hibernaut.gke.io/restore-from"
	pendingRestorePrefix            = "pending:"
	annRestoreDone                  = "hibernaut.gke.io/restored"
	annMigrationName                = "hibernaut.gke.io/migration-name"
	annEntrypointContainer          = "hibernaut.gke.io/entrypoint-container"
	annSnapshotBucket               = "hibernaut.gke.io/snapshot-bucket"
	annUseLocalBucket               = "hibernaut.gke.io/use-local-bucket"
	annPrestageOnSchedule           = "hibernaut.gke.io/prestage-on-schedule"
	annLiveChunkTailing             = "hibernaut.gke.io/live-chunk-tailing"
	annCriuAutoDedup                = "hibernaut.gke.io/criu-auto-dedup"
	hostSeccompDir                  = "/host/proc/1/root/var/lib/kubelet/seccomp/profiles"
	hibernautBinRestoreProxySrc     = "/hibernaut-bin/snapshot-restore-proxy"
	restoreProxySrc                 = "/snapshot-binaries/snapshot-restore-proxy"
	restoreProxySharedDest          = "/checkpoints/bin/snapshot-restore-proxy"
	hostBinDir                      = "/host/proc/1/root/var/lib/hibernaut/bin"
	hostRestoreProxyDest            = "/host/proc/1/root/var/lib/hibernaut/bin/snapshot-restore-proxy"
	hostSnapshotCudaDir             = "/host/proc/1/root/var/lib/hibernaut/bin/snapshot-cuda"
	bundleSnapshotCudaDir           = "/snapshot-binaries/snapshot-cuda"
	defaultHostProcMeminfoPath      = "/host/proc/meminfo"
	defaultHostKubeletCfgPath       = "/host/proc/1/root/home/kubernetes/kubelet-config.yaml"
	defaultHostLogindDropInDir      = "/host/proc/1/root/etc/systemd/logind.conf.d"
	defaultFrozenPodSlicesDir       = "/run/hibernaut/frozen-pod-slices"
	altHostFrozenPodSlicesDir       = "/host/proc/1/root/run/hibernaut/frozen-pod-slices"
	defaultElevatedMemcgDir         = "/run/hibernaut/elevated-memcg"
	altHostElevatedMemcgDir         = "/host/proc/1/root/run/hibernaut/elevated-memcg"
	agentActiveRestoreLeaseTTL      = 15 * time.Minute
	defaultFailedSnapshotTTL        = 24 * time.Hour
	memcgHostSafetyReserveBytes     = 16 * 1024 * 1024 * 1024 // 16 GiB host reserve during GPU evacuation
	defaultMemcgPerGPUEvacuationGiB = 192                     // 192 GiB per GPU upper evacuation bound (B200-ready)
	memcgPerGPUEvacuationBytes      = defaultMemcgPerGPUEvacuationGiB * 1024 * 1024 * 1024

	reasonCuInterposeVersionSkew  = "CuInterposeVersionSkew"
	reasonUnrecognizedAccelerator = "UnrecognizedAccelerator"
)

var (
	hibernautGVR = schema.GroupVersionResource{
		Group:    "hibernaut.gke.io",
		Version:  "v1alpha1",
		Resource: "hibernauts",
	}
	jobSetGVR = schema.GroupVersionResource{
		Group:    "jobset.x-k8s.io",
		Version:  "v1alpha2",
		Resource: "jobsets",
	}
	pyTorchJobGVR = schema.GroupVersionResource{
		Group:    "kubeflow.org",
		Version:  "v1",
		Resource: "pytorchjobs",
	}
	kueueWorkloadV1Beta2GVR = schema.GroupVersionResource{
		Group:    "kueue.x-k8s.io",
		Version:  "v1beta2",
		Resource: "workloads",
	}
	kueueWorkloadGVR = schema.GroupVersionResource{
		Group:    "kueue.x-k8s.io",
		Version:  "v1beta1",
		Resource: "workloads",
	}

	checkpointExecutorFn = func(ctx context.Context, rt snapshotruntime.Runtime, log logr.Logger, req executor.CheckpointRequest, cfg *types.AgentConfig) error {
		_, err := executor.Checkpoint(ctx, rt, log, req, cfg)
		return err
	}
	restoreExecutorFn              = executor.Restore
	hostCgroupRootPath             = snapshotruntime.HostCgroupPath
	resolveCgroupRootFromHostPIDFn = snapshotruntime.ResolveCgroupRootFromHostPID
	sigkillHostPIDFn               = func(pid int) error {
		return syscall.Kill(pid, syscall.SIGKILL)
	}
	readHostPIDStartTimeFn = defaultReadHostPIDStartTime
	hostProcMeminfoPath    = defaultHostProcMeminfoPath
	statfsAvailBytesFn     = defaultStatfsAvailBytes
	writeCgroupMemoryMaxFn = func(path string, content []byte) error {
		return os.WriteFile(path, content, 0o644)
	}
	writeCgroupMemoryReclaimFn = defaultWriteCgroupMemoryReclaim
	writeCgroupFreezeFn        = func(path string, content []byte) error {
		return os.WriteFile(path, content, 0o644)
	}
	frozenPodSlicesMarkerDir         = defaultFrozenPodSlicesDir
	elevatedMemcgMarkerDir           = defaultElevatedMemcgDir
	agentShutdownRestoreDrainTimeout = 15 * time.Second
	defaultSyncfsPerMountTimeout     = 10 * time.Second
	syncfsPerMountTimeout            = defaultSyncfsPerMountTimeout
	syncfsFdFunc                     = unix.Syncfs
	syncfsMountFunc                  func(string) error
	syncfsMountContextFunc           = runBoundedSyncfsSubprocess
	syncfsSubprocessBinaryFn         = os.Executable
	syncfsSubprocessArgsFn           = func(hostMountPath string) []string {
		return []string{"--syncfs-mount-path", hostMountPath}
	}
	syncfsInRootSubprocessArgsFn = func(containerRoot, mountPoint string) []string {
		return []string{"--syncfs-mount-in-root", containerRoot, mountPoint}
	}
	restoreBackoffSleepFn            = sleepAgentWithContext
	restoreSlotPollSleepFn           = sleepAgentWithContext
	restoreContainerPollTimeout      = 45 * time.Second
	restoreContainerPollInterval     = 250 * time.Millisecond
	hostKubeletConfigPath            = defaultHostKubeletCfgPath
	hostLogindDropInDir              = defaultHostLogindDropInDir
	hostSystemdShutdownScheduledPath = "/host/proc/1/root/run/systemd/shutdown/scheduled"
	hostKubeletPodsDir               = "/var/lib/kubelet/pods"
	altHostKubeletPodsDir            = "/host/proc/1/root/var/lib/kubelet/pods"
	prestopShutdownRepollDelay       = 200 * time.Millisecond
	restartHostKubeletFn             = func() error {
		return exec.Command("nsenter", "-t", "1", "-m", "-u", "-i", "-n", "-p", "--", "systemctl", "restart", "kubelet").Run()
	}
	signalHostLogindFn = func() error {
		return exec.Command("nsenter", "-t", "1", "-m", "-u", "-i", "-n", "-p", "--", "pkill", "-HUP", "systemd-logind").Run()
	}
	hostSystemStateStoppingFn = func(ctx context.Context) bool {
		checkCtx, cancel := context.WithTimeout(ctx, 1*time.Second)
		defer cancel()
		out, _ := exec.CommandContext(checkCtx, "nsenter", "-t", "1", "-m", "-u", "-i", "-n", "-p", "--", "systemctl", "is-system-running").Output()
		if strings.TrimSpace(string(out)) == "stopping" {
			return true
		}
		// Query systemd-logind PreparingForShutdown via D-Bus on the host (1s timeout,
		// fail-open if false or error) because during GracefulNodeShutdown + InhibitDelayMaxSec,
		// `systemctl is-system-running` remains "running" throughout the entire delay window.
		busCtx, cancelBus := context.WithTimeout(ctx, 1*time.Second)
		defer cancelBus()
		busOut, busErr := exec.CommandContext(busCtx, "nsenter", "-t", "1", "-m", "-u", "-i", "-n", "-p", "--",
			"busctl", "get-property", "org.freedesktop.login1", "/org/freedesktop/login1", "org.freedesktop.login1.Manager", "PreparingForShutdown",
		).Output()
		return busErr == nil && parseLogindPreparingForShutdownOutput(string(busOut))
	}
	startShutdownInhibitorFn          = defaultStartShutdownInhibitor
	hostBootIDPath                    = "/host/proc/sys/kernel/random/boot_id"
	agentProcRootPath                 = snapshotruntime.HostProcPath
	agentCgroupMemoryMaxPath          = "/sys/fs/cgroup/memory.max"
	agentSelfCgroupFilePath           = "/proc/self/cgroup"
	restoreSlotRenewInterval          = 60 * time.Second
	queryPodVRAMUsedBytesFn           = defaultQueryPodVRAMUsedBytes
	prestopQuorumGetTimeout           = 2 * time.Second
	prestopQuorumRetryBackoffs        = []time.Duration{0, 250 * time.Millisecond, 750 * time.Millisecond}
	workloadStateSyncEventMinInterval = 10 * time.Minute
	kubeletGraceEventMinInterval      = 30 * time.Minute
	gceMetadataBaseURL                = "http://169.254.169.254"
	hostCPUArchFn                     = func() string { return runtime.GOARCH }
	readHostCPUFeaturesFn             = executor.ReadHostCPUFeatures
	agentCuInterposeBundleDir         = bundleSnapshotCudaDir
	isTmpfsStagingPathFn              = gcsstore.IsTmpfsPath
	isVerifiedNVMeLocalSSDPathFn      = defaultIsVerifiedNVMeLocalSSDPath
	restoreHeartbeatInterval          = 10 * time.Second
	hostSysClassBlockPaths            = []string{"/host/sys/class/block", "/sys/class/block"}
	hostMountInfoPaths                = []string{"/proc/self/mountinfo", "/host/proc/1/mountinfo"}
	hostBootRootPathForDevCheck       = "/host/proc/1/root"
	hostNVIDIADriverVersionPath       = "/host/proc/driver/nvidia/version"
	resolvePodHostPIDForSkewFn        func(ctx context.Context, a *HibernautAgent, pod *corev1.Pod, containerName string) int
)

const (
	deferSourceKillCommit       = "commit"
	deferSourceKillWorkersAsync = "workers_async"

	maxPreemptionRestoreInterruptions = int64(6)
)

type agentRestoreSlotLease struct {
	refs         int
	pod          *corev1.Pod
	snapshotID   string
	cancelRenew  context.CancelFunc
	releaseYield func()
}

type sharedDownload struct {
	done       chan struct{}
	cancel     context.CancelFunc
	stats      gcsstore.TransferStats
	usedBucket string
	err        error
}

type prestagedDownloadInfo struct {
	stats      gcsstore.TransferStats
	usedBucket string
}

type agentRestoreMounter interface {
	executor.RestoreMounter
	MountCuInterposePID(ctx context.Context, pid int) (nsmount.MountPoint, error)
}

type HibernautAgent struct {
	cfg                  *types.AgentConfig
	nodeName             string
	rt                   snapshotruntime.Runtime
	clientset            kubernetes.Interface
	dynClient            dynamic.Interface
	mounter              agentRestoreMounter
	gcsClient            *gcsstore.Client
	localBucket          string
	podNamespace         string
	controllerServiceURL string
	saTokenPath          string
	log                  logr.Logger

	authMu                       sync.RWMutex
	prestopHMACKey               []byte
	previousPrestopHMACKey       []byte
	manifestHMACKey              []byte
	previousManifestHMACKey      []byte
	requireManifestHMAC          bool
	customManifestHMACCache      map[string]cachedCustomManifestHMAC
	customManifestHMACCRRefCache map[string]cachedCustomManifestHMACRef
	controllerHTTPClient         *http.Client
	controllerTransport          *http.Transport
	controllerCABundle           []byte
	customControllerHTTPClient   *http.Client
	authLoadedAt                 time.Time

	bootIDOnce       sync.Once
	cachedHostBootID string

	nodeCacheMu  sync.Mutex
	cachedNode   *corev1.Node
	cachedNodeAt time.Time

	mu                       sync.Mutex
	cordonedBootID           string
	uncordonCheckedBoot      bool
	preemptionDetectedAt     time.Time
	processShutdownAt        time.Time
	activeCaptures           map[string]chan struct{}
	activeCapturePods        map[string]*corev1.Pod
	activeCaptureSnapshots   map[string]int
	activeRestoreSnapshots   map[string]int
	activeRestores           map[string]bool
	capturedPods             map[string]bool
	restoredPods             map[string]bool
	unlatchRestorePods       map[string]bool
	loggedPendingWait        map[string]bool
	loggedPendingResolved    map[string]bool
	loggedTightHeadroom      map[string]bool
	exitedRestoredPods       map[string]bool
	pendingClearRestoreDone  map[string]bool
	resumedAt                map[string]time.Time
	restoredContainers       map[string]restoredContainerIdentity
	snapshotExitCounts       map[string]int64
	loggedPreflightRejects   map[string]time.Time
	lastRestoreDoneRetry     map[string]time.Time
	loggedUnsupportedPods    map[string]time.Time
	warnedCuInterposeSkew    map[string]string
	loggedUnrecognizedAccels map[string]time.Time
	observedNodeDriver       string
	reportedNodeDriver       string
	lastDriverReportTryAt    time.Time
	lastGCSPoolPrewarmAt     time.Time
	gcsPrewarmInFlight       bool

	cuInterposeHashMu       sync.Mutex
	cachedCuInterposeDir    string
	cachedCuInterposeSig    string
	cachedCuInterposeHashes map[string]string

	inhibitMu     sync.Mutex
	inhibitCancel context.CancelFunc
	inhibitDone   chan struct{}

	dlMu                  sync.Mutex
	inflightDownloads     map[string]*sharedDownload
	prestagedStats        map[string]prestagedDownloadInfo
	activePrestages       map[string]bool
	warmedGPUPods         sync.Map
	memcgMu               sync.Mutex
	memcgReservedBytes    int64
	loggedMissingMemcgMax bool
	restoreWG             sync.WaitGroup
	bgDeleteWG            sync.WaitGroup

	slotMu           sync.Mutex
	activeSlotLeases map[string]*agentRestoreSlotLease

	podLister               corelisters.PodLister
	podInformerSynced       cache.InformerSynced
	hibernautLister         cache.GenericLister
	hibernautInformerSynced cache.InformerSynced
	reconcileWakeCh         chan struct{}

	metrics         *metrics.Registry
	nvmlPauseInitMu sync.Mutex
	nvmlPause       *nvmlCollectorPauseManager
	deferSourceKill string

	workloadStateEventMu  sync.Mutex
	lastWorkloadStateEvAt map[string]time.Time
	kubeletGraceEventMu   sync.Mutex
	lastKubeletGraceEvAt  map[string]time.Time
}

type captureIntent struct {
	shouldCapture  bool
	isKueueSuspend bool
	disownPod      bool
	preemptedNode  string
	postPhase      string
	reasonLabel    string
}

func resolveAgentBucketConfig(rawBucket, rawLocalBucket string) (string, string, error) {
	localBucket := strings.TrimSpace(rawLocalBucket)
	if localBucket != "" {
		if err := gcsstore.ValidateBucketName(localBucket); err != nil {
			return "", "", fmt.Errorf("invalid GCS_LOCAL_BUCKET %q: %w", localBucket, err)
		}
	}
	bucket := strings.TrimSpace(rawBucket)
	if bucket != "" {
		if err := gcsstore.ValidateBucketName(bucket); err != nil {
			return "", "", fmt.Errorf("invalid snapshot bucket %q from GCS_BUCKET or S3_BUCKET (replace any <...> placeholder with a real bucket name): %w", bucket, err)
		}
	}
	effectiveBucket := cmp.Or(bucket, localBucket)
	if effectiveBucket == "" {
		return "", "", fmt.Errorf("missing snapshot bucket configuration: set GCS_BUCKET, GCS_LOCAL_BUCKET, or S3_BUCKET")
	}
	return effectiveBucket, localBucket, nil
}

func buildAgentGCSStartupLogKV(bucket, localBucket, prefix string, gcsClient *gcsstore.Client) []any {
	if gcsClient == nil {
		return nil
	}
	return []any{
		"provider", cmp.Or(strings.TrimSpace(gcsClient.Provider), gcsstore.StorageProviderGCS),
		"bucket", bucket,
		"localBucket", localBucket,
		"prefix", prefix,
		"uploadWorkers", gcsClient.Concurrency,
		"downloadWorkers", gcsClient.DownloadConcurrency,
		"http_transports", gcsClient.HTTPTransportCount(),
		"liveTailActiveWorkers", gcsClient.LiveTailActiveWorkers,
		"liveTailMinLagChunks", gcsClient.LiveTailMinLagChunks,
		"chunkMiB", gcsClient.ChunkSize / (1024 * 1024),
		"liveChunkTailing", gcsClient.LiveTailEnabled,
		"ephemeralStagingDir", gcsClient.EphemeralStagingBasePath,
		"streamMode", gcsstore.StreamModePageServer,
	}
}

func parseDeferSourceKillMode(raw string, log logr.Logger) string {
	switch strings.ToLower(strings.TrimSpace(raw)) {
	case "", deferSourceKillCommit:
		return deferSourceKillCommit
	case deferSourceKillWorkersAsync:
		return deferSourceKillWorkersAsync
	default:
		log.Info("WARNING: Unrecognized HIBERNAUT_DEFER_SOURCE_KILL value; falling back to commit", "value", raw)
		return deferSourceKillCommit
	}
}

func (a *HibernautAgent) effectiveDeferSourceKillMode() string {
	if a != nil && strings.TrimSpace(a.deferSourceKill) != "" {
		return parseDeferSourceKillMode(a.deferSourceKill, a.log)
	}
	var log logr.Logger
	if a != nil {
		log = a.log
	} else {
		log = logr.Discard()
	}
	return parseDeferSourceKillMode(os.Getenv("HIBERNAUT_DEFER_SOURCE_KILL"), log)
}

func (a *HibernautAgent) configureStartupRuntimeModes() (string, nvmlPauseMode) {
	if a == nil {
		return parseDeferSourceKillMode(os.Getenv("HIBERNAUT_DEFER_SOURCE_KILL"), logr.Discard()),
			parseNVMLCollectorPauseMode(os.Getenv("HIBERNAUT_PAUSE_NVML_COLLECTORS"), logr.Discard())
	}
	rawDefer := strings.TrimSpace(a.deferSourceKill)
	if rawDefer == "" {
		rawDefer = os.Getenv("HIBERNAUT_DEFER_SOURCE_KILL")
	}
	deferMode := parseDeferSourceKillMode(rawDefer, a.log)
	a.deferSourceKill = deferMode

	nvmlMode := nvmlPauseModeAuto
	if mgr := a.ensureNVMLPauseManager(); mgr != nil {
		if mgr.mode == "" {
			mgr.mode = parseNVMLCollectorPauseMode(os.Getenv("HIBERNAUT_PAUSE_NVML_COLLECTORS"), a.log)
		}
		nvmlMode = mgr.mode
	}
	a.log.Info("Configured agent runtime execution modes",
		"deferSourceKill", deferMode,
		"pauseNvmlCollectors", string(nvmlMode),
	)
	return deferMode, nvmlMode
}

func configureAgentRestConfig(restCfg *rest.Config) {
	if restCfg == nil {
		return
	}
	qps := float32(15)
	if raw := strings.TrimSpace(os.Getenv("HIBERNAUT_KUBE_QPS")); raw != "" {
		if v, err := strconv.ParseFloat(raw, 32); err == nil && v > 0 {
			qps = float32(v)
		}
	}
	burst := parsePositiveIntEnv("HIBERNAUT_KUBE_BURST", 30)
	restCfg.QPS = qps
	restCfg.Burst = burst
}

func readAgentContainerMemoryMaxBytes() (int64, bool) {
	const maxReasonableLimit = int64(1) << 60
	if p := strings.TrimSpace(agentCgroupMemoryMaxPath); p != "" {
		if v, ok := readCgroupUintFile(p); ok && v > 0 && v < maxReasonableLimit {
			return v, true
		}
		if _, err := os.Stat(p); err == nil {
			return 0, false
		}
	}
	if rawCg, err := os.ReadFile("/proc/self/cgroup"); err == nil {
		for _, line := range strings.Split(string(rawCg), "\n") {
			parts := strings.SplitN(strings.TrimSpace(line), ":", 3)
			if len(parts) == 3 && parts[0] == "0" && strings.TrimSpace(parts[2]) != "" {
				rel := strings.TrimPrefix(strings.TrimSpace(parts[2]), "/")
				for _, base := range []string{"/sys/fs/cgroup", "/host/sys/fs/cgroup"} {
					if v, ok := readCgroupUintFile(filepath.Join(base, rel, "memory.max")); ok && v > 0 && v < maxReasonableLimit {
						return v, true
					}
				}
			}
		}
	}
	return 0, false
}

const (
	defaultAgentGoMemLimitMiB     = 12288
	defaultAgentTransferBudgetMiB = 8192
)

func defaultAgentGoMemLimitBytes(transferBudget int64) int64 {
	floor := int64(defaultAgentGoMemLimitMiB) * 1024 * 1024
	if transferBudget <= 0 {
		return floor
	}
	// Keep at least 25% Go heap headroom above the in-process raw+compressed transfer pools
	// so >= 1 TiB GPU hosts (50 GiB transfer budget -> 62.5 GiB GOMEMLIMIT) never thrash GC.
	scaled := (transferBudget * 5) / 4
	if scaled > floor {
		return scaled
	}
	return floor
}

func configureAgentMemoryLimits(log logr.Logger) {
	limitBytes, hasCgroupMax := readAgentContainerMemoryMaxBytes()

	var transferBudget int64
	if rawBudgetMiB := strings.TrimSpace(os.Getenv("HIBERNAUT_NODE_MEMORY_BUDGET_MIB")); rawBudgetMiB != "" {
		if mib, err := strconv.ParseInt(rawBudgetMiB, 10, 64); err == nil && mib > 0 {
			transferBudget = mib * 1024 * 1024
		}
	}
	if hasCgroupMax {
		cgroupTransferCap := max(int64(512*1024*1024), int64(float64(limitBytes)*0.55))
		if transferBudget <= 0 || cgroupTransferCap < transferBudget {
			transferBudget = cgroupTransferCap
		}
	} else if transferBudget <= 0 {
		transferBudget = gcsstore.DefaultNodeMemoryBudgetForHost()
	}
	gcsstore.SetNodeMemoryBudgetBytes(transferBudget)

	if strings.TrimSpace(os.Getenv("GOMEMLIMIT")) == "" {
		var targetGoMemLimit int64
		if rawGoMiB := strings.TrimSpace(os.Getenv("HIBERNAUT_GO_MEMLIMIT_MIB")); rawGoMiB != "" {
			if mib, err := strconv.ParseInt(rawGoMiB, 10, 64); err == nil && mib > 0 {
				targetGoMemLimit = mib * 1024 * 1024
			}
		}
		if hasCgroupMax {
			cgroupCap := int64(float64(limitBytes) * 0.80)
			if targetGoMemLimit <= 0 || (cgroupCap > 0 && cgroupCap < targetGoMemLimit) {
				targetGoMemLimit = cgroupCap
			}
		} else if targetGoMemLimit <= 0 {
			targetGoMemLimit = defaultAgentGoMemLimitBytes(transferBudget)
		}
		if targetGoMemLimit > 0 {
			debug.SetMemoryLimit(targetGoMemLimit)
		}
	}

	cgroupMaxMiB := int64(0)
	if hasCgroupMax {
		cgroupMaxMiB = limitBytes / (1024 * 1024)
	}
	log.Info("Configured agent in-process memory budgets",
		"cgroupMemoryMaxMiB", cgroupMaxMiB,
		"goMemLimitMiB", debug.SetMemoryLimit(-1)/(1024*1024),
		"nodeTransferBudgetMiB", gcsstore.NodeMemoryBudgetBytes()/(1024*1024),
	)
}

func main() {
	if len(os.Args) == 4 && os.Args[1] == "--syncfs-mount-in-root" {
		if err := runSyncfsMountInRootHelper(os.Args[2], os.Args[3]); err != nil {
			fmt.Fprintln(os.Stderr, err)
			os.Exit(1)
		}
		return
	}
	if len(os.Args) == 3 && os.Args[1] == "--syncfs-mount-path" {
		if err := runSyncfsMountPathHelper(os.Args[2]); err != nil {
			fmt.Fprintln(os.Stderr, err)
			os.Exit(1)
		}
		return
	}
	for _, arg := range os.Args[1:] {
		if arg == "--version" {
			fmt.Println(buildinfo.Summary("hibernaut-agent"))
			return
		}
	}
	log := logging.ConfigureLogger("stdout").WithName("hibernaut-agent")
	log.Info("Starting GKE Hibernaut node agent",
		"version", buildinfo.EffectiveVersion(),
		"gitCommit", buildinfo.EffectiveGitCommit(),
	)
	configureAgentMemoryLimits(log)
	nodeName := os.Getenv("NODE_NAME")
	if nodeName == "" {
		log.Error(nil, "NODE_NAME is required")
		os.Exit(1)
	}

	if err := ensureHostPrerequisites(log); err != nil {
		log.Error(err, "Warning while preparing host files")
	}

	timeoutSec := 300
	restoreTimeoutSec := parsePositiveIntEnv("HIBERNAUT_RESTORE_TIMEOUT_SECONDS", 300)
	cfg := &types.AgentConfig{
		NodeName: nodeName,
		Storage: types.StorageSpec{
			Type:     "pvc",
			BasePath: "/checkpoints",
		},
		Checkpoint: types.CheckpointSpec{
			CheckpointTimeoutSeconds: &timeoutSec,
		},
		Restore: types.RestoreSpec{
			RestoreTimeoutSeconds: restoreTimeoutSec,
			SkipCompatCheck:       false,
		},
		CRIU: types.CRIUSettings{
			GhostLimit:        536870912,
			LogLevel:          4,
			WorkDir:           "/var/criu-work",
			TcpClose:          false,
			TcpEstablished:    true,
			FileLocks:         true,
			OrphanPtsMaster:   true,
			ExtUnixSk:         true,
			LinkRemap:         true,
			ExtMasters:        true,
			ManageCgroupsMode: "soft",
			ImageIoMode:       "writeback",
			RstSibling:        true,
			EvasiveDevices:    true,
			ForceIrmap:        true,
			BinaryPath:        "/usr/local/sbin/criu",
			LibDir:            "/usr/local/lib/snapshot/criu-plugins",
			AllowUprobes:      true,
			SkipInFlight:      true,
		},
	}
	if kv, err := snapshotruntime.ReadKernelVersion(snapshotruntime.HostProcPath); err == nil {
		cfg.HostKernelVersion = kv
	}

	rtType := cmp.Or(os.Getenv("RUNTIME_TYPE"), snapshotruntime.RuntimeContainerd)
	rt, err := snapshotruntime.New(rtType, os.Getenv("RUNTIME_SOCKET"))
	if err != nil {
		log.Error(err, "Failed to connect to container runtime")
		os.Exit(1)
	}
	defer rt.Close()

	restCfg, err := rest.InClusterConfig()
	if err != nil {
		log.Error(err, "Failed to load in-cluster config")
		os.Exit(1)
	}
	configureAgentRestConfig(restCfg)
	clientset, err := kubernetes.NewForConfig(restCfg)
	if err != nil {
		log.Error(err, "Failed to create clientset")
		os.Exit(1)
	}
	dynClient, err := dynamic.NewForConfig(restCfg)
	if err != nil {
		log.Error(err, "Failed to create dynamic client")
		os.Exit(1)
	}

	var gcsClient *gcsstore.Client
	rawBucket := cmp.Or(strings.TrimSpace(os.Getenv("GCS_BUCKET")), strings.TrimSpace(os.Getenv("S3_BUCKET")))
	bucket, localBucket, bucketErr := resolveAgentBucketConfig(rawBucket, os.Getenv("GCS_LOCAL_BUCKET"))
	if bucketErr != nil {
		log.Error(bucketErr, "Invalid snapshot bucket configuration")
		os.Exit(1)
	}
	if bucket != "" {
		prefix := cmp.Or(strings.TrimSpace(os.Getenv("GCS_PREFIX")), "hibernaut")
		gcsClient = gcsstore.NewClient(bucket, prefix)
		if epErr := gcsClient.ValidateEndpoint(); epErr != nil {
			log.Error(epErr, "Invalid object storage endpoint configuration")
			os.Exit(1)
		}
		if gcsClient.EphemeralStagingBasePath != "" {
			if err := ensurePrivateStagingDir(gcsClient.EphemeralStagingBasePath); err != nil {
				log.Error(err, "Failed to initialize ephemeral disk spillover staging directory", "dir", gcsClient.EphemeralStagingBasePath)
			}
		}
		log.Info("Configured consolidated direct page-server object storage snapshot backend",
			buildAgentGCSStartupLogKV(bucket, localBucket, prefix, gcsClient)...,
		)
	}

	podNamespace := cmp.Or(strings.TrimSpace(os.Getenv("POD_NAMESPACE")), "hibernaut-system")
	controllerSvcURL := strings.TrimSpace(os.Getenv("CONTROLLER_SERVICE_URL"))
	saTokenPath := cmp.Or(strings.TrimSpace(os.Getenv("HIBERNAUT_SA_TOKEN_PATH")), defaultServiceAccountTokenPath)

	agent := &HibernautAgent{
		cfg:                    cfg,
		nodeName:               nodeName,
		rt:                     rt,
		clientset:              clientset,
		dynClient:              dynClient,
		mounter:                nsmount.New(log.WithName("nsmount")),
		gcsClient:              gcsClient,
		localBucket:            localBucket,
		podNamespace:           podNamespace,
		controllerServiceURL:   controllerSvcURL,
		saTokenPath:            saTokenPath,
		log:                    log,
		metrics:                metrics.Default(),
		lastWorkloadStateEvAt:  make(map[string]time.Time),
		activeCaptures:         make(map[string]chan struct{}),
		activeCapturePods:      make(map[string]*corev1.Pod),
		activeCaptureSnapshots: make(map[string]int),
		activeRestoreSnapshots: make(map[string]int),
		activeRestores:         make(map[string]bool),
		capturedPods:           make(map[string]bool),
		restoredPods:           make(map[string]bool),
		unlatchRestorePods:     make(map[string]bool),
		loggedTightHeadroom:    make(map[string]bool),
		exitedRestoredPods:     make(map[string]bool),
		resumedAt:              make(map[string]time.Time),
		restoredContainers:     make(map[string]restoredContainerIdentity),
		lastRestoreDoneRetry:   make(map[string]time.Time),
		inflightDownloads:      make(map[string]*sharedDownload),
		prestagedStats:         make(map[string]prestagedDownloadInfo),
		activePrestages:        make(map[string]bool),
		activeSlotLeases:       make(map[string]*agentRestoreSlotLease),
		reconcileWakeCh:        make(chan struct{}, 1),
	}
	if gcsClient != nil && agent.useControllerProxy() {
		gcsClient.SetBoundTokenMinter(agent.mintBoundWIToken)
	}

	ctx, stop := signal.NotifyContext(context.Background(), syscall.SIGINT, syscall.SIGTERM)
	defer stop()
	stopShutdownHook := context.AfterFunc(ctx, agent.markProcessShuttingDown)
	defer stopShutdownHook()

	if gcsClient != nil {
		gcsClient.StartBackgroundTokenRefresh(ctx, "agent", 25*time.Minute, log)
	}

	agent.configureStartupRuntimeModes()
	agent.ensureNVMLPauseManager().RecoverStrandedCollectors(ctx)
	recoverStrandedFrozenPodCgroupsOnStartup(log)
	recoverStrandedElevatedMemcgOnStartup(log)
	agent.ensureNodeKubeletGracefulShutdown(ctx)
	_ = agent.startStartupWarmupAsync(ctx, 15*time.Second)

	mux := buildAgentLoopbackMux(agent)
	srv := &http.Server{
		Addr:              "127.0.0.1:18443",
		Handler:           mux,
		ReadHeaderTimeout: 10 * time.Second,
		ReadTimeout:       30 * time.Second,
		WriteTimeout:      60 * time.Second,
		IdleTimeout:       120 * time.Second,
	}
	prestopLn, lnErr := listenPrestopLoopback("127.0.0.1:18443", log)
	if lnErr != nil {
		os.Exit(1)
	}
	go func() {
		log.Info("Listening for preStop hooks on 127.0.0.1:18443")
		if err := srv.Serve(prestopLn); err != nil && err != http.ErrServerClosed {
			log.Error(err, "HTTP server error")
		}
	}()

	metricsAddr := resolveAgentMetricsAddr(os.Getenv("METRICS_ADDR"), os.Getenv("METRICS_BIND_ALL"))
	metricsMux := buildAgentMetricsMux()
	metricsSrv := &http.Server{
		Addr:              metricsAddr,
		Handler:           metricsMux,
		ReadHeaderTimeout: 10 * time.Second,
		ReadTimeout:       30 * time.Second,
		WriteTimeout:      60 * time.Second,
		IdleTimeout:       120 * time.Second,
	}
	go func() {
		log.Info("Starting Prometheus metrics server", "addr", metricsAddr)
		if err := metricsSrv.ListenAndServe(); err != nil && err != http.ErrServerClosed {
			log.Error(err, "Metrics server error")
		}
	}()

	agent.startInformers(ctx)
	go agent.pollLoop(ctx)

	<-ctx.Done()
	agent.waitForActiveRestores(agentShutdownRestoreDrainTimeout)
	shutdownCtx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	agent.shutdownNVMLPauseManager(shutdownCtx)
	agent.syncShutdownInhibitor(false)
	_ = metricsSrv.Shutdown(shutdownCtx)
	_ = srv.Shutdown(shutdownCtx)
}

func copyHostAssetAtomic(src, dst string, mode os.FileMode) error {
	data, err := os.ReadFile(src)
	if err != nil {
		return err
	}
	if info, statErr := os.Stat(dst); statErr == nil && info.Mode().IsRegular() && info.Mode().Perm() == mode.Perm() {
		if existing, readErr := os.ReadFile(dst); readErr == nil && bytes.Equal(existing, data) {
			return nil
		}
	}
	if err := os.MkdirAll(filepath.Dir(dst), 0o755); err != nil {
		return err
	}
	tmpDst := dst + ".tmp"
	if err := os.WriteFile(tmpDst, data, mode); err != nil {
		return err
	}
	return os.Rename(tmpDst, dst)
}

func ensureHostPrerequisites(log logr.Logger) error {
	if err := installHostSeccompProfiles(hostSeccompDir, log); err != nil {
		return err
	}

	if rawSelfMI, miErr := os.ReadFile("/proc/self/mountinfo"); miErr == nil {
		for _, line := range strings.Split(string(rawSelfMI), "\n") {
			fields := strings.Fields(line)
			if len(fields) >= 6 && fields[4] == "/host/proc" {
				opts := "," + fields[5] + ","
				if strings.Contains(opts, ",ro,") {
					log.Info("Verified /host/proc is mounted read-only")
				} else {
					log.Info("WARNING: /host/proc is mounted read-write; recommend readOnly: true on host-proc volumeMount")
				}
				break
			}
		}
	}

	// Best-effort legacy hostPath setup for rolling upgrade continuity of pre-v0.0.10 running pods.
	// v0.0.10+ customer pods copy snapshot-restore-proxy and CuInterpose from initContainers into
	// pod-local Memory EmptyDirs and never mount /var/lib/hibernaut/bin.
	if err := os.MkdirAll(hostBinDir, 0o755); err == nil {
		remountCmd := exec.Command("nsenter", "-t", "1", "-m", "-u", "-i", "-n", "-p", "--",
			"sh", "-c",
			"mkdir -p /var/lib/hibernaut/bin && (mountpoint -q /var/lib/hibernaut/bin || mount --bind /var/lib/hibernaut/bin /var/lib/hibernaut/bin) && mount -o remount,exec,nosuid,nodev /var/lib/hibernaut/bin",
		)
		if out, rErr := remountCmd.CombinedOutput(); rErr != nil {
			log.V(1).Info("Host /var/lib/hibernaut/bin exec remount skipped", "error", rErr, "output", strings.TrimSpace(string(out)))
		} else {
			log.Info("Ensured host /var/lib/hibernaut/bin is mounted exec (rolling-upgrade compatible)")
		}
	}

	if rawDriverVer, err := os.ReadFile(hostNVIDIADriverVersionPath); err == nil {
		if verStr, major, ok := parseNVIDIADriverMajorVersion(string(rawDriverVer)); ok {
			if major < 580 {
				log.Error(nil, "Host NVIDIA driver is older than R580; CUDA GPU checkpointing requires NVIDIA driver >= R580 (for example GKE COS_CONTAINERD with gpu-driver-version=LATEST)",
					"driverVersion", verStr, "major", major)
			} else {
				log.Info("Verified host NVIDIA driver supports CUDA checkpointing (>= R580)",
					"driverVersion", verStr, "major", major)
			}
		}
	}

	proxySource := restoreProxySrc
	if _, err := os.Stat(hibernautBinRestoreProxySrc); err == nil {
		proxySource = hibernautBinRestoreProxySrc
	}
	if _, err := os.Stat(proxySource); err == nil {
		_ = copyHostAssetAtomic(proxySource, restoreProxySharedDest, 0o755)
		if err := copyHostAssetAtomic(proxySource, hostRestoreProxyDest, 0o755); err == nil {
			log.Info("Installed snapshot-restore-proxy on node hostPath for rolling-upgrade continuity", "path", hostRestoreProxyDest, "source", proxySource)
		}
	}

	cuInterposeAssets := []struct {
		src  string
		name string
		mode os.FileMode
	}{
		{src: "/snapshot-binaries/snapshot-cuda/libcuinterpose.so", name: "libcuinterpose.so", mode: 0o644},
		{src: "/snapshot-binaries/snapshot-cuda/libcuinterpose_core.so", name: "libcuinterpose_core.so", mode: 0o644},
		{src: "/usr/local/bin/cuinterpose-launch", name: "cuinterpose-launch", mode: 0o755},
	}
	installedCuInterpose := 0
	for _, asset := range cuInterposeAssets {
		dst := filepath.Join(hostSnapshotCudaDir, asset.name)
		if err := copyHostAssetAtomic(asset.src, dst, asset.mode); err == nil {
			installedCuInterpose++
		}
	}
	if installedCuInterpose == len(cuInterposeAssets) {
		log.Info("Installed CuInterpose NVLink/cuMem shim bundle on node hostPath for rolling-upgrade continuity", "dir", hostSnapshotCudaDir)
	}

	// Configure host systemd-logind InhibitDelayMaxSec=150s via 99-zz-hibernaut.conf
	// (lexically ordered after 99-kubelet.conf so we never overwrite GKE's own 99-kubelet.conf).
	// X-OPS-INHIBIT: Do NOT hold an unconditional systemd-inhibit lock on idle nodes; syncShutdownInhibitor
	// acquires the delay lock only while >= 1 non-terminal Hibernaut pod or capture is active on the node.
	logindDropInDir := hostLogindDropInDir
	if err := os.MkdirAll(logindDropInDir, 0o755); err == nil {
		_ = os.Remove(filepath.Join(logindDropInDir, "99-hibernaut-120s.conf"))
		dropInFile := filepath.Join(logindDropInDir, "99-zz-hibernaut.conf")
		content := "[Login]\nInhibitDelayMaxSec=150s\n"
		if err := writeFileAtomicSameDir(dropInFile, []byte(content), 0o644); err == nil {
			_ = signalHostLogindFn()
			log.Info("Configured 150s systemd-logind InhibitDelayMaxSec on host", "path", dropInFile)
		}
	}
	return nil
}

func parseLogindPreparingForShutdownOutput(raw string) bool {
	fields := strings.Fields(strings.TrimSpace(raw))
	if len(fields) == 0 {
		return false
	}
	return strings.EqualFold(fields[len(fields)-1], "true")
}

func listenPrestopLoopback(addr string, log logr.Logger) (net.Listener, error) {
	ln, err := net.Listen("tcp", addr)
	if err != nil {
		if errors.Is(err, syscall.EADDRINUSE) {
			log.Error(err, "Failed to bind loopback preStop listener; another hibernaut-agent is already bound to 127.0.0.1:18443 on this hostNetwork node (only a single cluster-wide Hibernaut install in hibernaut-system is supported per node)", "addr", addr)
		} else {
			log.Error(err, "Failed to bind loopback preStop listener", "addr", addr)
		}
		return nil, err
	}
	return ln, nil
}

func ensurePrivateStagingDir(dir string) error {
	clean := strings.TrimSpace(dir)
	if clean == "" {
		return nil
	}
	if err := os.MkdirAll(clean, 0o700); err != nil {
		return err
	}
	return os.Chmod(clean, 0o700)
}

func (a *HibernautAgent) mintBoundWIToken(ctx context.Context, audience string) (string, error) {
	aud := strings.TrimSpace(audience)
	if !gcsstore.IsValidWorkloadIdentityAudience(aud) {
		return "", fmt.Errorf("refusing Workload Identity token mint for invalid audience %q: expected <project>.svc.id.goog", aud)
	}
	resp, err := a.callControllerAgentAction(ctx, internalauth.AgentActionRequest{
		Action:   internalauth.ActionMintWIToken,
		Audience: aud,
	})
	if err != nil {
		return "", err
	}
	tok := strings.TrimSpace(resp.Token)
	if tok == "" {
		return "", fmt.Errorf("controller %s returned empty token", internalauth.ActionMintWIToken)
	}
	return tok, nil
}

func buildAgentLoopbackMux(agent *HibernautAgent) *http.ServeMux {
	mux := http.NewServeMux()
	mux.HandleFunc("/prestop", agent.handlePreStop)
	mux.Handle("/metrics", metrics.Default().Handler())
	mux.HandleFunc("/healthz", func(w http.ResponseWriter, _ *http.Request) {
		w.WriteHeader(http.StatusOK)
		_, _ = w.Write([]byte("ok"))
	})
	mux.HandleFunc("/readyz", agent.handleReadyz)
	return mux
}

// buildAgentMetricsMux exposes Prometheus /metrics ONLY without /readyz or /healthz
// so unauthenticated :2113 scrapes cannot trigger active STS/IAM token refreshes or
// leak readiness error details.
func buildAgentMetricsMux() *http.ServeMux {
	metricsMux := http.NewServeMux()
	metricsMux.Handle("/metrics", metrics.Default().Handler())
	return metricsMux
}

func (a *HibernautAgent) handleReadyz(w http.ResponseWriter, r *http.Request) {
	if a != nil && a.gcsClient != nil && !a.gcsClient.HasValidAccessToken() {
		rCtx, cancel := context.WithTimeout(r.Context(), 3*time.Second)
		err := a.gcsClient.RefreshAccessToken(rCtx)
		cancel()
		if err != nil {
			a.log.Error(err, "Readiness check failed: GCS access token unavailable")
			http.Error(w, "gcs access token unavailable", http.StatusServiceUnavailable)
			return
		}
	}
	w.WriteHeader(http.StatusOK)
	_, _ = w.Write([]byte("ok"))
}

func runPipeBoundInhibitorChild(ctx context.Context, buildCmd func(context.Context) *exec.Cmd) error {
	r, w, err := os.Pipe()
	if err != nil {
		return err
	}
	cmd := buildCmd(ctx)
	cmd.Stdin = r
	if startErr := cmd.Start(); startErr != nil {
		_ = r.Close()
		_ = w.Close()
		return startErr
	}
	_ = r.Close()
	waitCh := make(chan error, 1)
	go func() {
		waitCh <- cmd.Wait()
	}()
	select {
	case <-ctx.Done():
		_ = w.Close()
		if cmd.Process != nil {
			_ = cmd.Process.Kill()
		}
		<-waitCh
		return ctx.Err()
	case wErr := <-waitCh:
		_ = w.Close()
		return wErr
	}
}

func defaultStartShutdownInhibitor(ctx context.Context) <-chan struct{} {
	done := make(chan struct{})
	go func() {
		defer close(done)
		for ctx.Err() == nil {
			err := runPipeBoundInhibitorChild(ctx, func(cmdCtx context.Context) *exec.Cmd {
				return exec.CommandContext(cmdCtx, "nsenter", "-t", "1", "-m", "-u", "-i", "-n", "-p", "--",
					"systemd-inhibit",
					"--what=shutdown",
					"--who=hibernaut-agent",
					"--why=GKE-Hibernaut-120s-Checkpoint",
					"--mode=delay",
					"sh", "-c", "cat >/dev/null")
			})
			if err != nil && ctx.Err() == nil {
				_ = sleepAgentWithContext(ctx, 2*time.Second)
			}
		}
	}()
	return done
}

func (a *HibernautAgent) hasAnyActiveCapture() bool {
	if a == nil {
		return false
	}
	a.mu.Lock()
	defer a.mu.Unlock()
	return len(a.activeCaptures) > 0
}

// syncShutdownInhibitor holds a host systemd-inhibit delay lock ONLY while at least one
// non-terminal Hibernaut-managed Pod or in-flight capture is present on this node (X-OPS-INHIBIT).
func (a *HibernautAgent) syncShutdownInhibitor(hasActiveWork bool) {
	if a == nil {
		return
	}
	a.inhibitMu.Lock()
	if hasActiveWork {
		if a.inhibitCancel != nil {
			a.inhibitMu.Unlock()
			return
		}
		inhibitCtx, cancel := context.WithCancel(context.Background())
		a.inhibitCancel = cancel
		fn := startShutdownInhibitorFn
		var done <-chan struct{}
		if fn != nil {
			done = fn(inhibitCtx)
		}
		doneCh := make(chan struct{})
		a.inhibitDone = doneCh
		a.inhibitMu.Unlock()
		go func() {
			if done != nil {
				<-done
			}
			close(doneCh)
		}()
		return
	}
	cancel := a.inhibitCancel
	doneCh := a.inhibitDone
	a.inhibitCancel = nil
	a.inhibitDone = nil
	a.inhibitMu.Unlock()
	if cancel != nil {
		cancel()
	}
	if doneCh != nil {
		select {
		case <-doneCh:
		case <-time.After(1 * time.Second):
		}
	}
}

var (
	reKubeletShutdownGrace     = regexp.MustCompile(`(?m)^(\s*shutdownGracePeriod:\s*)\S+(.*)$`)
	reKubeletShutdownGraceCrit = regexp.MustCompile(`(?m)^(\s*shutdownGracePeriodCriticalPods:\s*)\S+(.*)$`)
	reNVIDIADriverVersion      = regexp.MustCompile(`Kernel Module\s+(?:for\s+\S+\s+)?((\d+)\.\d+(?:\.\d+)*)`)
)

func parseNVIDIADriverMajorVersion(raw string) (version string, major int, ok bool) {
	m := reNVIDIADriverVersion.FindStringSubmatch(raw)
	if len(m) < 3 {
		return "", 0, false
	}
	maj, err := strconv.Atoi(m[2])
	if err != nil || maj <= 0 {
		return "", 0, false
	}
	return m[1], maj, true
}

func patchKubeletGracefulShutdownConfig(orig string) (string, bool) {
	if hasSufficientKubeletShutdownGrace(orig) {
		return orig, false
	}
	updated := orig
	if reKubeletShutdownGrace.MatchString(updated) {
		updated = reKubeletShutdownGrace.ReplaceAllString(updated, "${1}120s${2}")
	} else {
		if !strings.HasSuffix(updated, "\n") {
			updated += "\n"
		}
		updated += "shutdownGracePeriod: 120s\n"
	}
	if reKubeletShutdownGraceCrit.MatchString(updated) {
		updated = reKubeletShutdownGraceCrit.ReplaceAllString(updated, "${1}5s${2}")
	} else {
		if !strings.HasSuffix(updated, "\n") {
			updated += "\n"
		}
		updated += "shutdownGracePeriodCriticalPods: 5s\n"
	}
	return updated, updated != orig
}

func (a *HibernautAgent) effectiveNodeName() string {
	if a == nil {
		return ""
	}
	if n := strings.TrimSpace(a.nodeName); n != "" {
		return n
	}
	if a.cfg != nil {
		return strings.TrimSpace(a.cfg.NodeName)
	}
	return ""
}

func isHibernautManagedPod(pod *corev1.Pod) bool {
	if pod == nil {
		return false
	}
	if pod.Annotations != nil && strings.TrimSpace(pod.Annotations[workload.AnnotationBypassed]) == "true" {
		return false
	}
	if v, ok := parseBoolString(pod.Labels[labelEnabled]); ok && v {
		return true
	}
	if strings.TrimSpace(pod.Labels[workload.LabelMigration]) != "" {
		return true
	}
	if pod.Annotations != nil {
		if v, ok := parseBoolString(pod.Annotations[labelEnabled]); ok && v {
			return true
		}
		if strings.TrimSpace(pod.Annotations[annRestoreFrom]) != "" {
			return true
		}
		if v, ok := parseBoolString(pod.Annotations["hibernaut.gke.io/injected"]); ok && v {
			return true
		}
		if strings.TrimSpace(pod.Annotations[annMigrationName]) != "" {
			return true
		}
	}
	return false
}

func isPodNonTerminal(pod *corev1.Pod) bool {
	if pod == nil {
		return false
	}
	return pod.Status.Phase != corev1.PodSucceeded && pod.Status.Phase != corev1.PodFailed
}

func (a *HibernautAgent) hasActiveManagedPodsOnNode(ctx context.Context) ([]string, error) {
	nodeName := a.effectiveNodeName()
	if a == nil || a.clientset == nil || nodeName == "" {
		return nil, fmt.Errorf("kubernetes client or nodeName unavailable")
	}
	listCtx, cancel := context.WithTimeout(ctx, 5*time.Second)
	defer cancel()
	pods, err := a.clientset.CoreV1().Pods("").List(listCtx, metav1.ListOptions{
		FieldSelector: "spec.nodeName=" + nodeName,
	})
	if err != nil {
		return nil, err
	}
	var active []string
	for i := range pods.Items {
		p := &pods.Items[i]
		if p.Spec.NodeName != nodeName {
			continue
		}
		if !isPodNonTerminal(p) || !isHibernautManagedPod(p) || isUnsupportedAgentPod(p) {
			continue
		}
		active = append(active, fmt.Sprintf("%s/%s(%s)", p.Namespace, p.Name, cmp.Or(string(p.Status.Phase), "Pending")))
	}
	return active, nil
}

func (a *HibernautAgent) recordKubeletGraceGauge(nonCrit time.Duration) bool {
	insufficient := nonCrit > 0 && nonCrit < 100*time.Second
	metrics.SetKubeletNonCriticalGrace(nonCrit.Seconds(), insufficient)
	if a != nil && a.metrics != nil && a.metrics != metrics.Default() {
		a.metrics.SetKubeletNonCriticalGrace(nonCrit.Seconds(), insufficient)
	}
	return insufficient
}

func (a *HibernautAgent) emitKubeletGraceWarning(ctx context.Context, key string, nonCrit time.Duration, refs ...events.ObjectRef) {
	if a == nil || a.clientset == nil || len(refs) == 0 {
		return
	}
	now := time.Now()
	a.kubeletGraceEventMu.Lock()
	if a.lastKubeletGraceEvAt == nil {
		a.lastKubeletGraceEvAt = make(map[string]time.Time)
	}
	lastAt := a.lastKubeletGraceEvAt[key]
	if !lastAt.IsZero() && now.Sub(lastAt) < kubeletGraceEventMinInterval {
		a.kubeletGraceEventMu.Unlock()
		return
	}
	a.lastKubeletGraceEvAt[key] = now
	a.kubeletGraceEventMu.Unlock()

	msg := fmt.Sprintf(
		"Host kubelet non-critical shutdown grace is %s (<100s recommended for 120s GCE Spot preemption checkpoints); update the GKE node pool with --system-config-from-file=deploy/cluster/system-config.yaml (120s/5s) or use a Hibernaut ComputeClass",
		nonCrit.Round(time.Second),
	)
	events.Emit(ctx, a.clientset, "hibernaut-agent", a.effectiveNodeName(), corev1.EventTypeWarning, events.ReasonKubeletShutdownGraceTooShort, msg, refs...)
}

func (a *HibernautAgent) auditHostKubeletGracefulShutdown(ctx context.Context) {
	if a == nil {
		return
	}
	nonCrit, ok := readHostKubeletNonCriticalGrace()
	if !ok || nonCrit <= 0 {
		return
	}
	if a.recordKubeletGraceGauge(nonCrit) {
		nodeName := a.effectiveNodeName()
		a.log.Info("WARNING: Host kubelet non-critical shutdown grace is shorter than 100s; GCE hypervisor only grants 120s Spot preemption notice when shutdownGracePeriodSeconds=120 is configured on the GKE NodePool API or ComputeClass",
			"node", nodeName,
			"nonCriticalGrace", nonCrit.String(),
			"remediation", "gcloud container node-pools update <POOL> --system-config-from-file=deploy/cluster/system-config.yaml",
		)
		if nodeRef := events.RefFromNode(nodeName); nodeRef.Name != "" {
			a.emitKubeletGraceWarning(ctx, "node/"+nodeRef.Name, nonCrit, nodeRef)
		}
	}
}

// ensureNodeKubeletGracefulShutdown audits host kubelet GracefulNodeShutdown on every node and,
// when deprecated HIBERNAUT_AUTO_PATCH_KUBELET=true is opted in and host kubelet-config.yaml has <110s
// non-critical shutdown grace, updates guest kubelet-config.yaml when no managed pods are scheduled.
// NODE-3 guards systemctl restart kubelet so it never disrupts container sandbox creation.
func (a *HibernautAgent) ensureNodeKubeletGracefulShutdown(ctx context.Context) {
	if a == nil {
		return
	}
	a.auditHostKubeletGracefulShutdown(ctx)
	if !parseBoolOption(nil, "", "HIBERNAUT_AUTO_PATCH_KUBELET", false) {
		a.log.Info("HIBERNAUT_AUTO_PATCH_KUBELET=false; relying on declarative GKE ComputeClass/node-pool kubeletConfig")
		return
	}
	kubeletConfigPath := hostKubeletConfigPath
	rawCfg, err := os.ReadFile(kubeletConfigPath)
	if err != nil {
		return
	}
	updated, changed := patchKubeletGracefulShutdownConfig(string(rawCfg))
	if !changed {
		a.log.Info("Host kubelet GracefulNodeShutdown already satisfies >=110s non-critical budget; skipping kubelet-config rewrite and restart", "path", kubeletConfigPath)
		return
	}

	activePods, listErr := a.hasActiveManagedPodsOnNode(ctx)
	if listErr != nil {
		a.log.Info("WARNING: Skipping host kubelet restart for GracefulNodeShutdown update because node pod listing failed; declare kubeletConfig.shutdownGracePeriod >= 135s on the node pool or ComputeClass",
			"node", a.effectiveNodeName(),
			"path", kubeletConfigPath,
			"error", listErr.Error(),
		)
		return
	}
	if len(activePods) > 0 {
		a.log.Info("WARNING: Skipping host kubelet restart for GracefulNodeShutdown update because Hibernaut-managed pod(s) are already scheduled on this node; restarting kubelet during cold-node scale-up would stall container sandbox creation",
			"node", a.effectiveNodeName(),
			"activeManagedPods", activePods,
			"path", kubeletConfigPath,
		)
		return
	}

	if err := writeFileAtomicSameDir(kubeletConfigPath, []byte(updated), 0o644); err == nil {
		logindDropInDir := hostLogindDropInDir
		_ = os.Remove(filepath.Join(logindDropInDir, "99-hibernaut-120s.conf"))
		_ = writeFileAtomicSameDir(filepath.Join(logindDropInDir, "99-zz-hibernaut.conf"), []byte("[Login]\nInhibitDelayMaxSec=150s\n"), 0o644)
		_ = restartHostKubeletFn()
		_ = writeFileAtomicSameDir(filepath.Join(logindDropInDir, "99-zz-hibernaut.conf"), []byte("[Login]\nInhibitDelayMaxSec=150s\n"), 0o644)
		_ = signalHostLogindFn()
		a.auditHostKubeletGracefulShutdown(ctx)
		a.log.Info("Updated GKE kubelet GracefulNodeShutdown to 120s (5s critical, 115s non-critical) and restarted kubelet", "path", kubeletConfigPath)
	}
}

// startStartupWarmupAsync warms shared internal auth material, the controller TLS keep-alive
// pool (/healthz), and the GCS STS/MDS access token cache in the background (RST-8 sub-item 3)
// so hibernaut-agent startup never blocks up to 15s during initial Helm rollout.
func (a *HibernautAgent) startStartupWarmupAsync(ctx context.Context, maxAuthWait time.Duration) <-chan struct{} {
	done := make(chan struct{})
	if a == nil {
		close(done)
		return done
	}
	go func() {
		defer close(done)
		var wg sync.WaitGroup
		wg.Add(1)
		go func() {
			defer wg.Done()
			a.waitInitialAuthMaterial(ctx, maxAuthWait)
			if ctx.Err() != nil || !a.useControllerProxy() {
				return
			}
			a.warmControllerTLSConnection(ctx)
			a.maybeReportNodeGPUDriver(ctx)
		}()
		if a.gcsClient != nil {
			wg.Add(1)
			go func() {
				defer wg.Done()
				warmCtx, cancel := context.WithTimeout(ctx, 5*time.Second)
				defer cancel()
				if err := a.gcsClient.Prewarm(warmCtx); err != nil && ctx.Err() == nil {
					a.log.V(1).Info("Background GCS auth/TLS pool prewarm deferred to first transfer", "error", err)
				}
			}()
		}
		wg.Wait()
	}()
	return done
}

func (a *HibernautAgent) warmControllerTLSConnection(ctx context.Context) {
	baseURL := strings.TrimRight(strings.TrimSpace(a.controllerServiceURL), "/")
	if baseURL == "" {
		return
	}
	a.authMu.RLock()
	client := a.customControllerHTTPClient
	if client == nil {
		client = a.controllerHTTPClient
	}
	a.authMu.RUnlock()
	if client == nil {
		return
	}
	warmCtx, cancel := context.WithTimeout(ctx, 3*time.Second)
	defer cancel()
	req, err := http.NewRequestWithContext(warmCtx, http.MethodGet, baseURL+"/healthz", nil)
	if err != nil {
		return
	}
	resp, err := client.Do(req)
	if err != nil {
		a.log.V(1).Info("Background controller TLS keep-alive warmup deferred", "error", err)
		return
	}
	_, _ = io.Copy(io.Discard, io.LimitReader(resp.Body, 4096))
	_ = resp.Body.Close()
}

// isCuInterposeEnabled returns true automatically for all GPU pods (Task 2.6) and false for CPU-only pods.
func isCuInterposeEnabled(pod *corev1.Pod) bool {
	if pod == nil {
		return false
	}
	if workload.PodRequestsGPUs(pod) {
		return true
	}
	return strings.EqualFold(strings.TrimSpace(pod.Annotations[podcontract.CuInterposeAnnotation]), "enabled")
}

func parseBoolString(raw string) (bool, bool) {
	switch strings.ToLower(strings.TrimSpace(raw)) {
	case "1", "true", "yes", "on":
		return true, true
	case "0", "false", "no", "off":
		return false, true
	default:
		return false, false
	}
}

func parseBoolOption(pod *corev1.Pod, annKey, envKey string, defaultVal bool) bool {
	if pod != nil && pod.Annotations != nil && annKey != "" {
		if val, ok := parseBoolString(pod.Annotations[annKey]); ok {
			return val
		}
	}
	if envKey != "" {
		if val, ok := parseBoolString(os.Getenv(envKey)); ok {
			return val
		}
	}
	return defaultVal
}

func (a *HibernautAgent) isPrestageEnabled(pod *corev1.Pod) bool {
	return parseBoolOption(pod, annPrestageOnSchedule, "HIBERNAUT_PRESTAGE_ON_SCHEDULE", true)
}

func (a *HibernautAgent) isLiveTailEnabled(pod *corev1.Pod) bool {
	return parseBoolOption(pod, annLiveChunkTailing, "HIBERNAUT_LIVE_CHUNK_TAILING", true)
}

func (a *HibernautAgent) isAutoDedupEnabled(pod *corev1.Pod) bool {
	return parseBoolOption(pod, annCriuAutoDedup, "HIBERNAUT_CRIU_AUTO_DEDUP", true)
}

func (a *HibernautAgent) shouldRelaxMemcgOnEvacuate(pod *corev1.Pod) bool {
	if !parseBoolOption(pod, workload.AnnotationRelaxMemcgOnEvacuate, "HIBERNAUT_RELAX_MEMCG_ON_EVACUATE", true) {
		return false
	}
	if workload.PodRequestsGPUs(pod) {
		return true
	}
	if pod != nil && pod.Annotations != nil {
		if explicit, ok := parseBoolString(pod.Annotations[workload.AnnotationRelaxMemcgOnEvacuate]); ok && explicit {
			return true
		}
	}
	return false
}

func parsePositiveIntEnv(key string, defaultVal int) int {
	raw := strings.TrimSpace(os.Getenv(key))
	if raw == "" {
		return defaultVal
	}
	if parsed, err := strconv.Atoi(raw); err == nil && parsed > 0 {
		return parsed
	}
	return defaultVal
}

func parseNonNegativeInt64Env(key string, defaultVal int64) int64 {
	raw := strings.TrimSpace(os.Getenv(key))
	if raw == "" {
		return defaultVal
	}
	if parsed, err := strconv.ParseInt(raw, 10, 64); err == nil && parsed >= 0 {
		return parsed
	}
	return defaultVal
}

// parsePositiveFloatEnv returns the finite positive float in environment variable key, or
// defaultVal when it is unset, unparsable, non-positive, NaN, or infinite (an "Inf" throughput
// would otherwise silently zero a restore budget term).
func parsePositiveFloatEnv(key string, defaultVal float64) float64 {
	raw := strings.TrimSpace(os.Getenv(key))
	if raw == "" {
		return defaultVal
	}
	if parsed, err := strconv.ParseFloat(raw, 64); err == nil && parsed > 0 && !math.IsInf(parsed, 0) && !math.IsNaN(parsed) {
		return parsed
	}
	return defaultVal
}

func sleepAgentWithContext(ctx context.Context, d time.Duration) error {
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

func defaultStatfsAvailBytes(basePath string) (int64, bool) {
	statTarget := filepath.Clean(strings.TrimSpace(basePath))
	for statTarget != "/" && statTarget != "." && statTarget != "" {
		if _, err := os.Stat(statTarget); err == nil {
			break
		}
		statTarget = filepath.Dir(statTarget)
	}
	if statTarget == "" {
		return 0, false
	}
	var st unix.Statfs_t
	if err := unix.Statfs(statTarget, &st); err != nil || st.Blocks == 0 || st.Bsize <= 0 {
		return 0, false
	}
	return int64(st.Bavail) * int64(st.Bsize), true
}

func effectiveHostMeminfoCandidates() []string {
	if strings.TrimSpace(hostProcMeminfoPath) != "" && hostProcMeminfoPath != defaultHostProcMeminfoPath {
		return []string{strings.TrimSpace(hostProcMeminfoPath)}
	}
	return []string{defaultHostProcMeminfoPath, "/proc/meminfo"}
}

func effectiveHostMeminfoOverride() string {
	if strings.TrimSpace(hostProcMeminfoPath) != "" && hostProcMeminfoPath != defaultHostProcMeminfoPath {
		return strings.TrimSpace(hostProcMeminfoPath)
	}
	return ""
}

func readHostMemAvailableBytes() (int64, bool) {
	for _, p := range effectiveHostMeminfoCandidates() {
		raw, err := os.ReadFile(p)
		if err != nil {
			continue
		}
		if _, availBytes, ok := gcsstore.ParseProcMeminfo(string(raw)); ok {
			return availBytes, true
		}
	}
	return 0, false
}

func readHostMemTotalBytes() (int64, bool) {
	for _, p := range effectiveHostMeminfoCandidates() {
		raw, err := os.ReadFile(p)
		if err != nil {
			continue
		}
		if totalBytes, _, ok := gcsstore.ParseProcMeminfo(string(raw)); ok && totalBytes > 0 {
			return totalBytes, true
		}
	}
	return 0, false
}

func clampInt64(val, low, high int64) int64 {
	if val < low {
		return low
	}
	if val > high {
		return high
	}
	return val
}

// computeTmpfsSafetyHeadroom computes the tmpfs live-headroom throttle:
// node_reserve + bounce_window + peers * progress_floor, where:
//   - node_reserve = clamp(memTotal/20, 3 GiB, 16 GiB)
//   - bounce_window = min(4 GiB, max(2 GiB, podGPUs * 512 MiB))
//   - progress_floor = 512 MiB
func computeTmpfsSafetyHeadroom(memTotalBytes int64, podGPUs int64, peerCount int64) (nodeReserve, bounceWindow, progressFloor, totalRequired int64) {
	const (
		mib = int64(1024 * 1024)
		gib = 1024 * mib
	)
	if podGPUs < 0 {
		podGPUs = 0
	}
	if peerCount < 1 {
		peerCount = 1
	}
	nodeReserve = 3 * gib
	if memTotalBytes > 0 {
		nodeReserve = clampInt64(memTotalBytes/20, 3*gib, 16*gib)
	}
	bounceWindow = min(4*gib, max(2*gib, podGPUs*512*mib))
	progressFloor = 512 * mib
	totalRequired = nodeReserve + bounceWindow + peerCount*progressFloor
	return nodeReserve, bounceWindow, progressFloor, totalRequired
}

func hasNVMeCardModelPrefixWithOptionalDigits(m string) bool {
	rest, ok := strings.CutPrefix(m, "nvme_card")
	if !ok {
		return false
	}
	for i := 0; i < len(rest); i++ {
		if rest[i] < '0' || rest[i] > '9' {
			return false
		}
	}
	return true
}

func isGCENVMeLocalSSDModel(model string) bool {
	m := strings.ToLower(strings.TrimSpace(model))
	if m == "" {
		return false
	}
	if strings.Contains(m, "-pd") || strings.Contains(m, "persistentdisk") || strings.Contains(m, "persistent disk") || strings.Contains(m, "hyperdisk") {
		return false
	}
	return hasNVMeCardModelPrefixWithOptionalDigits(m) || strings.Contains(m, "ephemeraldisk") || strings.Contains(m, "ephemeral disk") || strings.Contains(m, "local ssd")
}

func verifyBlockDeviceIsNVMeLocalSSD(sysClassBlockRoot, devName string) bool {
	devName = strings.TrimSpace(devName)
	if devName == "" {
		return false
	}
	devDir := filepath.Join(sysClassBlockRoot, devName)
	if strings.HasPrefix(devName, "md") {
		entries, err := os.ReadDir(filepath.Join(devDir, "slaves"))
		if err != nil || len(entries) == 0 {
			return false
		}
		for _, entry := range entries {
			if !verifyBlockDeviceIsNVMeLocalSSD(sysClassBlockRoot, entry.Name()) {
				return false
			}
		}
		return true
	}
	// Strip partition suffix on nvmeXnYpZ -> nvmeXnY when inspecting device/model.
	baseDev := devName
	if strings.HasPrefix(baseDev, "nvme") {
		if pIdx := strings.LastIndexByte(baseDev, 'p'); pIdx > 4 {
			if _, err := strconv.Atoi(baseDev[pIdx+1:]); err == nil {
				if _, stErr := os.Stat(filepath.Join(sysClassBlockRoot, baseDev[:pIdx], "device/model")); stErr == nil {
					baseDev = baseDev[:pIdx]
				}
			}
		}
	}
	if !strings.HasPrefix(baseDev, "nvme") {
		return false
	}
	baseDir := filepath.Join(sysClassBlockRoot, baseDev)
	if rotBytes, err := os.ReadFile(filepath.Join(baseDir, "queue/rotational")); err == nil {
		if strings.TrimSpace(string(rotBytes)) != "0" {
			return false
		}
	}
	modelBytes, err := os.ReadFile(filepath.Join(baseDir, "device/model"))
	if err != nil {
		return false
	}
	return isGCENVMeLocalSSDModel(string(modelBytes))
}

func unescapeMountInfoField(raw string) string {
	r := strings.NewReplacer(`\040`, " ", `\011`, "\t", `\012`, "\n", `\134`, `\`)
	return r.Replace(raw)
}

func findMountSourceForTargetInMountInfo(mountinfoContent, targetPath string) (mountPoint, fsType, source string, ok bool) {
	cleanTarget := filepath.Clean(strings.TrimSpace(targetPath))
	if cleanTarget == "" {
		return "", "", "", false
	}
	bestLen := -1
	for _, line := range strings.Split(mountinfoContent, "\n") {
		line = strings.TrimSpace(line)
		if line == "" {
			continue
		}
		left, right, hasSep := strings.Cut(line, " - ")
		if !hasSep {
			continue
		}
		lFields := strings.Fields(left)
		rFields := strings.Fields(right)
		if len(lFields) < 5 || len(rFields) < 2 {
			continue
		}
		mp := filepath.Clean(unescapeMountInfoField(lFields[4]))
		covers := mp == "/" || cleanTarget == mp || strings.HasPrefix(cleanTarget, mp+"/")
		if !covers {
			continue
		}
		l := len(mp)
		if mp == "/" {
			l = 0
		}
		if l >= bestLen {
			bestLen = l
			mountPoint = mp
			fsType = rFields[0]
			source = unescapeMountInfoField(rFields[1])
			ok = true
		}
	}
	return mountPoint, fsType, source, ok
}

// defaultIsVerifiedNVMeLocalSSDPath verifies that targetPath is backed by a
// dedicated GCE NVMe Local SSD (or RAID-0 md array of NVMe Local SSDs) and is
// NEVER tmpfs, overlay, or a pd-balanced/pd-standard/pd-ssd/hyperdisk boot disk.
func defaultIsVerifiedNVMeLocalSSDPath(targetPath string) bool {
	clean := filepath.Clean(strings.TrimSpace(targetPath))
	if clean == "" || clean == "/" || clean == "." {
		return false
	}
	checkPath := clean
	for checkPath != "/" && checkPath != "." && checkPath != "" {
		if _, err := os.Stat(checkPath); err == nil {
			break
		}
		checkPath = filepath.Dir(checkPath)
	}
	if checkPath == "" || checkPath == "/" {
		return false
	}
	var targetStat unix.Stat_t
	if err := unix.Stat(checkPath, &targetStat); err != nil {
		return false
	}
	if bootRoot := strings.TrimSpace(hostBootRootPathForDevCheck); bootRoot != "" {
		var bootStat unix.Stat_t
		if err := unix.Stat(bootRoot, &bootStat); err == nil && bootStat.Dev == targetStat.Dev {
			return false
		}
	}

	isHostRootTarget := strings.HasPrefix(checkPath, "/host/proc/1/root/")
	orderedMountInfos := make([]string, 0, len(hostMountInfoPaths))
	for _, miPath := range hostMountInfoPaths {
		if strings.HasPrefix(miPath, "/host/proc/1/") == isHostRootTarget {
			orderedMountInfos = append(orderedMountInfos, miPath)
		}
	}
	for _, miPath := range hostMountInfoPaths {
		if strings.HasPrefix(miPath, "/host/proc/1/") != isHostRootTarget {
			orderedMountInfos = append(orderedMountInfos, miPath)
		}
	}

	var readableMountInfos []string
	for _, miPath := range orderedMountInfos {
		if strings.TrimSpace(miPath) == "" {
			continue
		}
		if _, err := os.Stat(miPath); err == nil {
			readableMountInfos = append(readableMountInfos, miPath)
		}
	}

	for idx, miPath := range readableMountInfos {
		raw, err := os.ReadFile(miPath)
		if err != nil {
			continue
		}
		lookupTarget := checkPath
		if strings.HasPrefix(miPath, "/host/proc/1/") && strings.HasPrefix(lookupTarget, "/host/proc/1/root/") {
			lookupTarget = "/" + strings.TrimPrefix(lookupTarget, "/host/proc/1/root/")
		}
		mp, fsType, src, found := findMountSourceForTargetInMountInfo(string(raw), lookupTarget)
		if !found {
			continue
		}
		if mp == "/" {
			if idx+1 < len(readableMountInfos) {
				continue
			}
			return false
		}
		fsLower := strings.ToLower(strings.TrimSpace(fsType))
		if fsLower == "tmpfs" || fsLower == "overlay" || !strings.HasPrefix(src, "/dev/") {
			return false
		}
		devName := filepath.Base(src)
		for _, sysRoot := range hostSysClassBlockPaths {
			if _, stErr := os.Stat(sysRoot); stErr != nil {
				continue
			}
			if verifyBlockDeviceIsNVMeLocalSSD(sysRoot, devName) {
				return true
			}
		}
		return false
	}
	return false
}

func saturatingAddUint64(a, b uint64) uint64 {
	if ^uint64(0)-a < b {
		return ^uint64(0)
	}
	return a + b
}

func saturatingSubUint64(a, b uint64) uint64 {
	if a <= b {
		return 0
	}
	return a - b
}

type frozenPodSliceMarker struct {
	CgroupRoot        string   `json:"cgroupRoot"`
	PreFrozen         []string `json:"preFrozen,omitempty"`
	PreFrozenSiblings []string `json:"preFrozenSiblings,omitempty"`
}

func defaultWriteCgroupMemoryReclaim(path string, content []byte) error {
	f, err := os.OpenFile(path, os.O_WRONLY|os.O_TRUNC, 0)
	if err != nil {
		return err
	}
	_, wErr := f.Write(content)
	cErr := f.Close()
	if wErr != nil {
		return wErr
	}
	return cErr
}

func isValidKubepodsCgroupRelPath(rawRoot, cgBase string) (string, bool) {
	trimmed := strings.TrimSpace(rawRoot)
	if trimmed == "" || strings.Contains(trimmed, "..") {
		return "", false
	}
	rel := trimmed
	cleanBase := filepath.Clean(strings.TrimSpace(cgBase))
	for _, pfx := range []string{
		cleanBase + "/",
		"/host/proc/1/root/sys/fs/cgroup/",
		"/host/sys/fs/cgroup/",
		"/sys/fs/cgroup/",
	} {
		if pfx != "/" && pfx != "./" && strings.HasPrefix(rel, pfx) {
			rel = "/" + strings.TrimPrefix(rel, pfx)
			break
		}
	}
	for _, seg := range strings.Split(rel, "/") {
		if seg == ".." {
			return "", false
		}
	}
	cleanRel := strings.TrimPrefix(filepath.Clean("/"+rel), "/")
	if cleanRel == "" || cleanRel == "." || strings.Contains(cleanRel, "..") {
		return "", false
	}
	firstSeg, _, _ := strings.Cut(cleanRel, "/")
	if firstSeg != "kubepods" && !strings.HasPrefix(firstSeg, "kubepods.") && !strings.HasPrefix(firstSeg, "kubepods-") {
		return "", false
	}
	return "/" + cleanRel, true
}

func isScopePreFrozen(scopeDir string, preFrozen []string) bool {
	cleanScope := filepath.Clean(scopeDir)
	scopeBase := filepath.Base(cleanScope)
	cleanCgRoot := strings.TrimRight(filepath.Clean(strings.TrimSpace(hostCgroupRootPath)), "/")
	for _, pf := range preFrozen {
		pf = strings.TrimSpace(pf)
		if pf == "" || strings.Contains(pf, "..") {
			continue
		}
		cleanPF := filepath.Clean(pf)
		if cleanPF == cleanScope {
			return true
		}
		for _, pfx := range []string{
			cleanCgRoot + "/",
			"/host/proc/1/root/sys/fs/cgroup/",
			"/host/sys/fs/cgroup/",
			"/sys/fs/cgroup/",
		} {
			if pfx != "/" && pfx != "./" && strings.HasPrefix(cleanPF, pfx) {
				cleanPF = "/" + strings.TrimPrefix(cleanPF, pfx)
				break
			}
		}
		if cleanPF == cleanScope {
			return true
		}
		if !strings.Contains(strings.TrimPrefix(cleanPF, "/"), "/") && filepath.Base(cleanPF) == scopeBase {
			return true
		}
		if strings.HasSuffix(cleanScope, "/"+strings.TrimPrefix(cleanPF, "/")) {
			return true
		}
	}
	return false
}

func thawCgroupDirIfPresent(dir string) error {
	freezePath := filepath.Join(dir, "cgroup.freeze")
	if _, err := os.Stat(freezePath); err != nil {
		if errors.Is(err, fs.ErrNotExist) {
			return nil
		}
		return err
	}
	if err := writeCgroupFreezeFn(freezePath, []byte("0\n")); err != nil {
		if errors.Is(err, fs.ErrNotExist) || errors.Is(err, syscall.ESRCH) || errors.Is(err, syscall.ENODEV) {
			return nil
		}
		return err
	}
	return nil
}

// recoverStrandedFrozenPodCgroupsOnStartup sweeps /run/hibernaut/frozen-pod-slices/*.json
// markers left behind if a previous hibernaut-agent process crashed mid-dump while a pod
// slice or sibling scopes were frozen, thawing only cgroups under kubepods
// that were not already frozen prior to Hibernaut's freeze.
func recoverStrandedFrozenPodCgroupsOnStartup(log logr.Logger) int {
	markerDir := strings.TrimSpace(frozenPodSlicesMarkerDir)
	if markerDir == "" {
		markerDir = defaultFrozenPodSlicesDir
	}
	candidateDirs := []string{markerDir}
	if markerDir == defaultFrozenPodSlicesDir {
		if _, err := os.Stat(markerDir); err != nil {
			if _, altErr := os.Stat(altHostFrozenPodSlicesDir); altErr == nil {
				candidateDirs = []string{altHostFrozenPodSlicesDir}
			}
		}
	}
	recovered := 0
	for _, dir := range candidateDirs {
		recovered += recoverStrandedFrozenPodCgroupsInDir(dir, hostCgroupRootPath, log)
	}
	return recovered
}

func recoverStrandedFrozenPodCgroupsInDir(markerDir, cgBase string, log logr.Logger) int {
	entries, err := os.ReadDir(markerDir)
	if err != nil {
		return 0
	}
	if strings.TrimSpace(cgBase) == "" {
		cgBase = snapshotruntime.HostCgroupPath
	}
	recovered := 0
	for _, ent := range entries {
		if ent.IsDir() {
			continue
		}
		if strings.HasPrefix(ent.Name(), ".marker-") && strings.HasSuffix(ent.Name(), ".tmp") {
			_ = os.Remove(filepath.Join(markerDir, ent.Name()))
			continue
		}
		if !strings.HasSuffix(ent.Name(), ".json") {
			continue
		}
		markerPath := filepath.Join(markerDir, ent.Name())
		raw, rErr := os.ReadFile(markerPath)
		if rErr != nil {
			continue
		}
		var marker frozenPodSliceMarker
		if uErr := json.Unmarshal(raw, &marker); uErr != nil {
			log.Info("WARNING: Skipping corrupt frozen-pod-slice marker file", "path", markerPath, "error", uErr.Error())
			continue
		}
		allPreFrozen := make([]string, 0, len(marker.PreFrozen)+len(marker.PreFrozenSiblings))
		allPreFrozen = append(allPreFrozen, marker.PreFrozen...)
		allPreFrozen = append(allPreFrozen, marker.PreFrozenSiblings...)
		cgRel, valid := isValidKubepodsCgroupRelPath(marker.CgroupRoot, cgBase)
		if !valid {
			log.Info("WARNING: Refusing to thaw cgroupRoot outside kubepods or containing path traversal",
				"path", markerPath, "cgroupRoot", marker.CgroupRoot)
			continue
		}
		effectiveBase := cgBase
		if effectiveBase == snapshotruntime.HostCgroupPath {
			effectiveBase = resolveEffectiveHostCgroupBase(cgRel)
		}
		cleanBase := filepath.Clean(effectiveBase)
		targetDir := filepath.Clean(filepath.Join(cleanBase, cgRel))
		basePrefix := cleanBase
		if basePrefix != "/" {
			basePrefix += string(filepath.Separator)
		}
		if cleanBase != "/" && !strings.HasPrefix(targetDir, basePrefix) {
			log.Info("WARNING: Refusing to thaw resolved cgroup path outside host cgroup base",
				"path", markerPath, "targetDir", targetDir)
			continue
		}

		var podSliceDir string
		if podRel, subRel, parsed := snapshotruntime.ParsePodCgroupSlice(cgRel); parsed {
			podSliceDir = filepath.Clean(filepath.Join(cleanBase, podRel))
			_ = subRel
		} else if strings.HasSuffix(targetDir, ".slice") && strings.Contains(strings.ToLower(filepath.Base(targetDir)), "pod") {
			podSliceDir = targetDir
		} else {
			parent := filepath.Clean(filepath.Dir(targetDir))
			if parent != cleanBase && (strings.HasSuffix(parent, ".slice") || strings.Contains(strings.ToLower(filepath.Base(parent)), "pod")) {
				podSliceDir = parent
			}
		}

		var thawErr error
		thawedCount := 0
		if !isScopePreFrozen(targetDir, allPreFrozen) {
			if tErr := thawCgroupDirIfPresent(targetDir); tErr != nil {
				thawErr = tErr
			} else {
				thawedCount++
			}
		}
		if podSliceDir != "" && (cleanBase == "/" || strings.HasPrefix(podSliceDir, basePrefix)) {
			if podSliceDir != targetDir && !isScopePreFrozen(podSliceDir, allPreFrozen) {
				if tErr := thawCgroupDirIfPresent(podSliceDir); tErr != nil && thawErr == nil {
					thawErr = tErr
				}
			}
			if sibEntries, dErr := os.ReadDir(podSliceDir); dErr == nil {
				for _, sib := range sibEntries {
					if !sib.IsDir() {
						continue
					}
					sibDir := filepath.Clean(filepath.Join(podSliceDir, sib.Name()))
					if sibDir == targetDir || isScopePreFrozen(sibDir, allPreFrozen) {
						continue
					}
					if _, fStatErr := os.Stat(filepath.Join(sibDir, "cgroup.freeze")); fStatErr != nil {
						continue
					}
					if tErr := thawCgroupDirIfPresent(sibDir); tErr != nil {
						if thawErr == nil {
							thawErr = tErr
						}
					} else {
						thawedCount++
					}
				}
			}
		}
		if thawErr != nil {
			log.Error(thawErr, "Failed to thaw stranded frozen pod cgroup; retaining marker for retry",
				"marker", markerPath, "cgroupRoot", cgRel)
			continue
		}
		if remErr := os.Remove(markerPath); remErr == nil || errors.Is(remErr, fs.ErrNotExist) {
			recovered++
			log.Info("Recovered stranded frozen pod cgroup slice on agent startup",
				"marker", markerPath, "cgroupRoot", cgRel, "thawedScopes", thawedCount)
		}
	}
	return recovered
}

func parseCgroupMemoryStatReclaimableBytes(content string) int64 {
	const (
		maxInt64          = uint64(^uint64(0) >> 1)
		mappedHotGuardMax = uint64(256 * 1024 * 1024)
	)
	var inactiveFile, activeFile, fileMapped, fileDirty, fileWriteback uint64
	for _, line := range strings.Split(content, "\n") {
		fields := strings.Fields(line)
		if len(fields) != 2 {
			continue
		}
		val, err := strconv.ParseUint(fields[1], 10, 64)
		if err != nil {
			continue
		}
		switch fields[0] {
		case "inactive_file":
			inactiveFile = val
		case "active_file":
			activeFile = val
		case "file_mapped":
			fileMapped = val
		case "file_dirty":
			fileDirty = val
		case "file_writeback":
			fileWriteback = val
		}
	}
	reclaimable := saturatingSubUint64(
		saturatingSubUint64(
			saturatingAddUint64(inactiveFile, activeFile),
			saturatingAddUint64(fileDirty, fileWriteback),
		),
		min(fileMapped, mappedHotGuardMax),
	)
	if reclaimable > maxInt64 {
		return int64(maxInt64)
	}
	return int64(reclaimable)
}

func readCgroupReclaimableFileBytes(path string) int64 {
	raw, err := os.ReadFile(path)
	if err != nil {
		return 0
	}
	return parseCgroupMemoryStatReclaimableBytes(string(raw))
}

func requiredPodCgroupCaptureHeadroom(podGPUs int64) int64 {
	_, bounceWindow, progressFloor, _ := computeTmpfsSafetyHeadroom(0, podGPUs, 1)
	if podGPUs > 0 {
		const mib = int64(1024 * 1024)
		return bounceWindow + max(progressFloor, podGPUs*256*mib) + 256*mib
	}
	return progressFloor
}

func cgroupAncestorScopes(cgBase, cgRel string) (scopes []string, podSliceDir, containerDir string) {
	cleanBase := filepath.Clean(cgBase)
	if podRel, subRel, parsed := snapshotruntime.ParsePodCgroupSlice(cgRel); parsed && strings.TrimSpace(subRel) != "" {
		podSliceDir = filepath.Clean(filepath.Join(cleanBase, podRel))
		containerDir = filepath.Clean(filepath.Join(cleanBase, podRel, subRel))
	} else {
		containerDir = filepath.Clean(filepath.Join(cleanBase, cgRel))
		parent := filepath.Clean(filepath.Dir(containerDir))
		if parent != cleanBase && parent != "." && parent != "/" {
			podSliceDir = parent
		}
	}
	seen := make(map[string]bool, 6)
	cur := containerDir
	basePrefix := cleanBase
	if basePrefix != "/" {
		basePrefix += string(filepath.Separator)
	}
	for cur != "" && cur != "." {
		if cur != cleanBase && cleanBase != "/" && !strings.HasPrefix(cur, basePrefix) {
			break
		}
		if !seen[cur] {
			seen[cur] = true
			scopes = append(scopes, cur)
		}
		if cur == cleanBase || cur == "/" {
			break
		}
		next := filepath.Clean(filepath.Dir(cur))
		if next == cur {
			break
		}
		cur = next
	}
	return scopes, podSliceDir, containerDir
}

func (a *HibernautAgent) checkPodCgroupCaptureHeadroom(ctx context.Context, pod *corev1.Pod, containerID string, leaveRunning bool) error {
	if pod == nil {
		return nil
	}
	if a == nil || a.rt == nil || strings.TrimSpace(containerID) == "" || resolveCgroupRootFromHostPIDFn == nil {
		return nil
	}
	hostPID, _, err := a.rt.ResolveContainer(ctx, containerID)
	if err != nil || hostPID <= 0 {
		return nil
	}
	resolvedCg, err := resolveCgroupRootFromHostPIDFn(hostPID)
	if err != nil || strings.TrimSpace(resolvedCg) == "" {
		return nil
	}
	cgRel := strings.TrimSpace(resolvedCg)

	cgBase := resolveEffectiveHostCgroupBase(cgRel)
	scopes, podSliceDir, containerDir := cgroupAncestorScopes(cgBase, cgRel)

	podGPUs := workload.PodGPUCount(pod)
	requiredHeadroom := requiredPodCgroupCaptureHeadroom(podGPUs)

	var elevationDelta int64
	var ctrElevatedTarget int64
	if !leaveRunning && a.shouldRelaxMemcgOnEvacuate(pod) {
		canElevate := podGPUs > 0 || (pod.Annotations != nil && pod.Annotations[workload.AnnotationRelaxMemcgOnEvacuate] == "true")
		ctrMaxPath := filepath.Join(containerDir, "memory.max")
		_, ctrMaxErr := os.Stat(ctrMaxPath)
		if canElevate && (ctrMaxErr == nil || !os.IsNotExist(ctrMaxErr)) {
			a.memcgMu.Lock()
			reserved := a.memcgReservedBytes
			a.memcgMu.Unlock()
			if hostMemAvail, ok := readHostMemAvailableBytes(); ok {
				availHeadroom := hostMemAvail - int64(memcgHostSafetyReserveBytes) - reserved
				if availHeadroom > 0 {
					gpuCount := max(podGPUs, int64(1))
					maxBound := gpuCount * resolveMemcgPerGPUEvacuationBytes()
					elevationDelta = min(maxBound, availHeadroom)
					if elevationDelta > 0 {
						ctrCurUsage, hasCtrCur := readCgroupUintFile(filepath.Join(containerDir, "memory.current"))
						if !hasCtrCur {
							if ctrOrigRaw, rErr := os.ReadFile(ctrMaxPath); rErr == nil {
								ctrOrigStr := strings.TrimSpace(string(ctrOrigRaw))
								if ctrOrigStr != "max" {
									if parsedLim, pErr := strconv.ParseInt(ctrOrigStr, 10, 64); pErr == nil && parsedLim > 0 {
										ctrCurUsage = parsedLim / 2
									}
								}
							}
						}
						ctrElevatedTarget = pageAlign4K(ctrCurUsage + elevationDelta)
					}
				}
			}
		}
	}

	type tightestLevel struct {
		dir               string
		maxBytes          int64
		limitAfterElev    int64
		curBytes          int64
		reclaimableFile   int64
		effectiveUsed     int64
		effectiveHeadroom int64
	}
	var tightest tightestLevel
	var boundedScopes []tightestLevel
	hasBounded := false

	for _, dir := range scopes {
		maxRaw, err := os.ReadFile(filepath.Join(dir, "memory.max"))
		if err != nil {
			continue
		}
		maxStr := strings.TrimSpace(string(maxRaw))
		if maxStr == "" || maxStr == "max" {
			continue
		}
		maxBytes, pErr := strconv.ParseInt(maxStr, 10, 64)
		if pErr != nil || maxBytes <= 0 {
			continue
		}
		curBytes, ok := readCgroupUintFile(filepath.Join(dir, "memory.current"))
		if !ok {
			continue
		}
		reclaimableFile := readCgroupReclaimableFileBytes(filepath.Join(dir, "memory.stat"))
		effectiveUsed := max(int64(0), curBytes-reclaimableFile)
		currentEffectiveHeadroom := max(int64(0), maxBytes-effectiveUsed)
		levelHeadroom := currentEffectiveHeadroom
		limitAfterElev := maxBytes
		if elevationDelta > 0 {
			cleanDir := filepath.Clean(dir)
			if cleanDir == containerDir {
				elevatedTarget := max(maxBytes, ctrElevatedTarget)
				limitAfterElev = elevatedTarget
				elevatedHeadroom := max(int64(0), elevatedTarget-effectiveUsed)
				levelHeadroom = max(currentEffectiveHeadroom, elevatedHeadroom)
			} else if podSliceDir != "" && cleanDir == podSliceDir {
				elevatedTarget := max(maxBytes, max(pageAlign4K(curBytes+elevationDelta), ctrElevatedTarget))
				limitAfterElev = elevatedTarget
				elevatedHeadroom := max(int64(0), elevatedTarget-effectiveUsed)
				levelHeadroom = max(currentEffectiveHeadroom, elevatedHeadroom)
			}
		}
		level := tightestLevel{
			dir:               dir,
			maxBytes:          maxBytes,
			limitAfterElev:    limitAfterElev,
			curBytes:          curBytes,
			reclaimableFile:   reclaimableFile,
			effectiveUsed:     effectiveUsed,
			effectiveHeadroom: levelHeadroom,
		}
		boundedScopes = append(boundedScopes, level)
		if !hasBounded || levelHeadroom < tightest.effectiveHeadroom {
			hasBounded = true
			tightest = level
		}
	}
	if hasBounded && tightest.effectiveHeadroom < requiredHeadroom {
		return fmt.Errorf("insufficient pod/container cgroup memory headroom at %s for tmpfs checkpoint preflight on pod %s/%s: %d MiB available (memory.max=%d MiB, memory.current=%d MiB, reclaimable_file=%d MiB, effective_used=%d MiB) < %d MiB required",
			tightest.dir, pod.Namespace, pod.Name,
			tightest.effectiveHeadroom/(1024*1024),
			tightest.maxBytes/(1024*1024),
			tightest.curBytes/(1024*1024),
			tightest.reclaimableFile/(1024*1024),
			tightest.effectiveUsed/(1024*1024),
			requiredHeadroom/(1024*1024))
	}
	if !leaveRunning && writeCgroupMemoryReclaimFn != nil {
		for _, sc := range boundedScopes {
			if sc.reclaimableFile <= 0 {
				continue
			}
			curNow := sc.curBytes
			if refreshedCur, ok := readCgroupUintFile(filepath.Join(sc.dir, "memory.current")); ok {
				curNow = refreshedCur
			}
			rawFree := sc.maxBytes - curNow
			if rawFree >= requiredHeadroom {
				continue
			}
			var shortfall int64
			if rawFree+sc.reclaimableFile >= requiredHeadroom {
				shortfall = requiredHeadroom - rawFree
			} else if elevFree := sc.limitAfterElev - curNow; elevFree < requiredHeadroom && elevFree+sc.reclaimableFile >= requiredHeadroom {
				shortfall = requiredHeadroom - elevFree
			}
			if shortfall <= 0 {
				continue
			}
			reclaimPath := filepath.Join(sc.dir, "memory.reclaim")
			err := writeCgroupMemoryReclaimFn(reclaimPath, []byte(fmt.Sprintf("%d swappiness=0\n", shortfall)))
			if err != nil && errors.Is(err, syscall.EINVAL) {
				err = writeCgroupMemoryReclaimFn(reclaimPath, []byte(fmt.Sprintf("%d\n", shortfall)))
			}
			if err != nil {
				if !errors.Is(err, fs.ErrNotExist) {
					a.log.V(1).Info("Proactive cgroup memory.reclaim returned non-fatal error",
						"pod", pod.Name, "scope", sc.dir, "shortfallMiB", shortfall/(1024*1024), "error", err.Error())
				}
			} else {
				a.log.Info("Proactively reclaimed clean cgroup file page cache before checkpoint",
					"pod", pod.Name, "scope", sc.dir, "shortfallMiB", shortfall/(1024*1024), "reclaimableMiB", sc.reclaimableFile/(1024*1024))
			}
		}
	}
	return nil
}

func (a *HibernautAgent) activeConcurrentCapturePeers() int64 {
	if a == nil {
		return 1
	}
	a.mu.Lock()
	n := int64(len(a.activeCaptures))
	a.mu.Unlock()
	if n < 1 {
		return 1
	}
	return n
}

func (a *HibernautAgent) candidateCaptureSpilloverDir() string {
	if raw := strings.TrimSpace(os.Getenv("HIBERNAUT_CAPTURE_SPILLOVER_DIR")); raw != "" {
		return raw
	}
	if a != nil && a.gcsClient != nil && strings.TrimSpace(a.gcsClient.EphemeralStagingBasePath) != "" {
		return strings.TrimSpace(a.gcsClient.EphemeralStagingBasePath)
	}
	return ""
}

func (a *HibernautAgent) reserveCapturePreflightAtBasePath(
	ctx context.Context,
	pod *corev1.Pod,
	containerID string,
	leaveRunning bool,
	basePath string,
) (*gcsstore.StagingReservation, error) {
	const (
		mib = int64(1024 * 1024)
		gib = 1024 * mib
	)
	rawMinEnv, hasMinEnv := os.LookupEnv("HIBERNAUT_MIN_HOST_AVAILABLE_MIB")
	_, hasPerGPUEnv := os.LookupEnv("HIBERNAUT_CAPTURE_STAGING_PER_GPU_MIB")
	if hasMinEnv && strings.TrimSpace(rawMinEnv) != "" {
		if parsed, err := strconv.ParseInt(strings.TrimSpace(rawMinEnv), 10, 64); err == nil && parsed <= 0 {
			return &gcsstore.StagingReservation{}, nil
		}
	}

	isTmpfs := false
	if isTmpfsStagingPathFn != nil {
		isTmpfs = isTmpfsStagingPathFn(basePath)
	}
	podGPUs := workload.PodGPUCount(pod)
	hasExplicitEnvOverride := (hasMinEnv && strings.TrimSpace(rawMinEnv) != "") || hasPerGPUEnv

	if isTmpfs {
		if err := a.checkPodCgroupCaptureHeadroom(ctx, pod, containerID, leaveRunning); err != nil {
			return nil, err
		}
		if hasExplicitEnvOverride {
			minMiB := parseNonNegativeInt64Env("HIBERNAUT_MIN_HOST_AVAILABLE_MIB", 4096)
			if minMiB <= 0 {
				return &gcsstore.StagingReservation{}, nil
			}
			perGPUMiB := parseNonNegativeInt64Env("HIBERNAUT_CAPTURE_STAGING_PER_GPU_MIB", minMiB)
			explicitBytes := minMiB * mib
			if podGPUs > 1 && perGPUMiB > 0 {
				if gpuFootprint := podGPUs * perGPUMiB * mib; gpuFootprint > explicitBytes {
					explicitBytes = gpuFootprint
				}
			}
			if memAvailRaw, ok := readHostMemAvailableBytes(); ok {
				memAvail := max(int64(0), memAvailRaw-gcsstore.ReservedUnwrittenTmpfsBytes())
				if memAvail < explicitBytes {
					return nil, fmt.Errorf("insufficient host MemAvailable for checkpoint preflight on node %s: %d MiB available < %d MiB required (HIBERNAUT_MIN_HOST_AVAILABLE_MIB)",
						a.effectiveNodeName(), memAvail/mib, explicitBytes/mib)
				}
			}
			if statfsAvailBytesFn != nil {
				if diskAvailRaw, ok := statfsAvailBytesFn(basePath); ok {
					diskAvail := max(int64(0), diskAvailRaw-gcsstore.ReservedUnwrittenStagingBytes(basePath))
					if diskAvail < explicitBytes {
						return nil, fmt.Errorf("insufficient staging filesystem space on %s for checkpoint preflight: %d MiB available < %d MiB required (HIBERNAUT_MIN_HOST_AVAILABLE_MIB)",
							basePath, diskAvail/mib, explicitBytes/mib)
					}
				}
			}
			// Reserve only progressFloor (512 MiB) inside gcsstore so gcsstore's internal
			// ramReserve never double-charges +4 GiB on top of explicitBytes.
			resSlice := min(explicitBytes, 512*mib)
			return gcsstore.ReserveStagingBytes(basePath, "", resSlice, false)
		}

		memTotal, _ := readHostMemTotalBytes()
		peers := a.activeConcurrentCapturePeers()
		_, bounceWindow, progressFloor, _ := computeTmpfsSafetyHeadroom(memTotal, podGPUs, peers)
		nodeReserve, _, _, singlePeerRequired := computeTmpfsSafetyHeadroom(memTotal, podGPUs, 1)
		// gcsstore.ReservedUnwrittenTmpfsBytes() already accounts for (existing_peers * progressFloor),
		// so comparing memAvailRaw - ReservedUnwrittenTmpfsBytes() against nodeReserve + bounceWindow + progressFloor
		// enforces node_reserve + bounce_window + peers * progress_floor without double-charging.
		extraPeerCount := max(int64(0), peers-1)
		untrackedPeerBytes := max(int64(0), extraPeerCount*progressFloor-gcsstore.ReservedUnwrittenTmpfsBytes())
		requiredAvailAfterReserved := singlePeerRequired + untrackedPeerBytes
		if memAvailRaw, ok := readHostMemAvailableBytes(); ok {
			memAvail := max(int64(0), memAvailRaw-gcsstore.ReservedUnwrittenTmpfsBytes())
			if memAvail < requiredAvailAfterReserved {
				return nil, fmt.Errorf("insufficient host MemAvailable for tmpfs checkpoint preflight on node %s: %d MiB available < %d MiB required (node_reserve=%d MiB + bounce_window=%d MiB + %d*progress_floor=%d MiB)",
					a.effectiveNodeName(), memAvail/mib, requiredAvailAfterReserved/mib, nodeReserve/mib, bounceWindow/mib, peers, (peers*progressFloor)/mib)
			}
		}
		fsMinNeeded := bounceWindow + progressFloor
		if statfsAvailBytesFn != nil {
			if diskAvailRaw, ok := statfsAvailBytesFn(basePath); ok {
				diskAvail := max(int64(0), diskAvailRaw-gcsstore.ReservedUnwrittenStagingBytes(basePath))
				if diskAvail < fsMinNeeded {
					return nil, fmt.Errorf("insufficient staging filesystem space on %s for tmpfs checkpoint preflight: %d MiB available < %d MiB required",
						basePath, diskAvail/mib, fsMinNeeded/mib)
				}
			}
		}
		return gcsstore.ReserveStagingBytes(basePath, "", progressFloor, false)
	}

	// Disk / NVMe Local SSD staging (!isTmpfs): only require host RAM for bounce buffers +
	// upload buffers (min(4 GiB, podGPUs * 2 GiB) + gcsstore's ramReserve), never podGPUs*4GiB + 4GiB!
	var requiredRAMBytes int64
	var requiredDiskBytes int64
	if hasExplicitEnvOverride {
		minMiB := parseNonNegativeInt64Env("HIBERNAUT_MIN_HOST_AVAILABLE_MIB", 4096)
		if minMiB <= 0 {
			return &gcsstore.StagingReservation{}, nil
		}
		perGPUMiB := parseNonNegativeInt64Env("HIBERNAUT_CAPTURE_STAGING_PER_GPU_MIB", minMiB)
		requiredRAMBytes = minMiB * mib
		if podGPUs > 1 && perGPUMiB > 0 {
			if gpuFootprint := podGPUs * perGPUMiB * mib; gpuFootprint > requiredRAMBytes {
				requiredRAMBytes = gpuFootprint
			}
		}
		requiredDiskBytes = requiredRAMBytes
	} else {
		memTotal, _ := readHostMemTotalBytes()
		gcsRamReserve := int64(3 * gib)
		if memTotal > 0 {
			gcsRamReserve = min(4*gib, memTotal/20)
		}
		bounceAndUpload := min(4*gib, max(int64(0), podGPUs)*2*gib)
		requiredRAMBytes = bounceAndUpload + gcsRamReserve
		requiredDiskBytes = max(2*gib, bounceAndUpload)
	}

	if memAvailRaw, ok := readHostMemAvailableBytes(); ok {
		memAvail := max(int64(0), memAvailRaw-gcsstore.ReservedUnwrittenTmpfsBytes())
		if memAvail < requiredRAMBytes {
			return nil, fmt.Errorf("insufficient host MemAvailable for disk-backed checkpoint preflight on node %s: %d MiB available < %d MiB required",
				a.effectiveNodeName(), memAvail/mib, requiredRAMBytes/mib)
		}
	}
	if statfsAvailBytesFn != nil {
		if diskAvailRaw, ok := statfsAvailBytesFn(basePath); ok {
			diskAvail := max(int64(0), diskAvailRaw-gcsstore.ReservedUnwrittenStagingBytes(basePath))
			if diskAvail < requiredDiskBytes {
				return nil, fmt.Errorf("insufficient staging filesystem space on %s for checkpoint preflight: %d MiB available < %d MiB required",
					basePath, diskAvail/mib, requiredDiskBytes/mib)
			}
		}
	}
	res, err := gcsstore.ReserveStagingBytes(basePath, "", requiredDiskBytes, false)
	if err != nil {
		return nil, err
	}
	return res, nil
}

// reserveCapturePreflightHeadroomForCapture enforces capture
// staging headroom and allows spillover ONLY onto verified NVMe Local SSD (never
// slow pd-balanced / pd-standard boot nodefs).
func (a *HibernautAgent) reserveCapturePreflightHeadroomForCapture(
	ctx context.Context,
	pod *corev1.Pod,
	containerID string,
	leaveRunning bool,
) (*gcsstore.StagingReservation, string, error) {
	basePath := "/checkpoints"
	if a != nil && a.cfg != nil && strings.TrimSpace(a.cfg.Storage.BasePath) != "" {
		basePath = strings.TrimSpace(a.cfg.Storage.BasePath)
	}
	res, primaryErr := a.reserveCapturePreflightAtBasePath(ctx, pod, containerID, leaveRunning, basePath)
	if primaryErr == nil {
		return res, basePath, nil
	}

	spilloverCandidate := a.candidateCaptureSpilloverDir()
	if spilloverCandidate != "" && filepath.Clean(spilloverCandidate) != filepath.Clean(basePath) {
		if isVerifiedNVMeLocalSSDPathFn != nil && isVerifiedNVMeLocalSSDPathFn(spilloverCandidate) {
			if dirErr := ensurePrivateStagingDir(spilloverCandidate); dirErr == nil {
				if spillRes, spillErr := a.reserveCapturePreflightAtBasePath(ctx, pod, containerID, leaveRunning, spilloverCandidate); spillErr == nil {
					if a != nil {
						a.log.Info("Spilling capture staging onto verified NVMe Local SSD after primary tmpfs headroom shortfall",
							"primaryBasePath", basePath,
							"spilloverBasePath", spilloverCandidate,
							"primaryError", primaryErr.Error(),
						)
					}
					return spillRes, spilloverCandidate, nil
				}
			}
		} else if a != nil {
			a.log.Info("Refusing capture staging spillover onto non-Local-SSD directory (pd-balanced/pd-standard/boot nodefs prohibited)",
				"candidateDir", spilloverCandidate,
				"primaryError", primaryErr.Error(),
			)
		}
	}
	return nil, basePath, primaryErr
}

// reserveCapturePreflightHeadroom preserves the single-argument helper signature.
func (a *HibernautAgent) reserveCapturePreflightHeadroom(pod *corev1.Pod) (*gcsstore.StagingReservation, error) {
	res, _, err := a.reserveCapturePreflightHeadroomForCapture(context.Background(), pod, "", false)
	return res, err
}

func (a *HibernautAgent) checkCapturePreflightHeadroom(pod *corev1.Pod) error {
	res, err := a.reserveCapturePreflightHeadroom(pod)
	if res != nil {
		res.Release()
	}
	return err
}

type memcgElevationEntry struct {
	path          string
	origValue     string
	markerPath    string
	reservedBytes int64
	restored      bool
}

type elevatedMemcgLimitRecord struct {
	Path      string `json:"path"`
	OrigValue string `json:"origValue"`
}

type elevatedMemcgMarker struct {
	CgroupRoot   string                     `json:"cgroupRoot"`
	PodNamespace string                     `json:"podNamespace,omitempty"`
	PodName      string                     `json:"podName,omitempty"`
	PodUID       string                     `json:"podUID,omitempty"`
	ContainerID  string                     `json:"containerID,omitempty"`
	Phase        string                     `json:"phase,omitempty"`
	CreatedAt    string                     `json:"createdAt,omitempty"`
	Limits       []elevatedMemcgLimitRecord `json:"limits"`
}

func (a *HibernautAgent) waitForActiveRestores(timeout time.Duration) bool {
	if a == nil {
		return true
	}
	done := make(chan struct{})
	go func() {
		a.restoreWG.Wait()
		close(done)
	}()
	if timeout <= 0 {
		<-done
		return true
	}
	timer := time.NewTimer(timeout)
	defer timer.Stop()
	select {
	case <-done:
		return true
	case <-timer.C:
		a.log.Info("Timed out waiting for in-flight restores to finish during SIGTERM drain; startup memcg markers remain on disk for reconciliation",
			"timeout", timeout.String())
		return false
	}
}

func readProcessVisibleDevicesEnv(hostPID int) string {
	if hostPID <= 0 {
		return ""
	}
	for _, p := range []string{
		filepath.Join(agentProcRootPath, strconv.Itoa(hostPID), "environ"),
		filepath.Join("/proc", strconv.Itoa(hostPID), "environ"),
	} {
		raw, err := os.ReadFile(p)
		if err != nil || len(raw) == 0 {
			continue
		}
		for _, kv := range bytes.Split(raw, []byte{0}) {
			if bytes.HasPrefix(kv, []byte("NVIDIA_VISIBLE_DEVICES=")) {
				return strings.TrimSpace(string(bytes.TrimPrefix(kv, []byte("NVIDIA_VISIBLE_DEVICES="))))
			}
		}
	}
	return ""
}

func defaultQueryPodVRAMUsedBytes(ctx context.Context, pod *corev1.Pod, hostPID int) (int64, bool) {
	if IsAnyNVMLCollectorPauseActive() {
		return 0, false
	}
	qCtx, cancel := context.WithTimeout(ctx, 1200*time.Millisecond)
	defer cancel()

	var cmd *exec.Cmd
	if _, err := os.Stat("/usr/local/nvidia/bin/nvidia-smi"); err == nil {
		cmd = exec.CommandContext(qCtx, "/usr/local/nvidia/bin/nvidia-smi", "--query-gpu=index,uuid,memory.used", "--format=csv,noheader,nounits")
	} else if _, err := os.Stat("/host/proc/1/root/usr/local/nvidia/bin/nvidia-smi"); err == nil {
		cmd = exec.CommandContext(qCtx, "nsenter", "-t", "1", "-m", "-u", "-i", "-n", "-p", "--",
			"/usr/local/nvidia/bin/nvidia-smi", "--query-gpu=index,uuid,memory.used", "--format=csv,noheader,nounits")
	} else {
		return 0, false
	}
	cmd.Env = []string{
		"PATH=/usr/local/nvidia/bin:/usr/bin:/bin",
		"LD_LIBRARY_PATH=/usr/local/nvidia/lib64",
	}
	out, err := cmd.Output()
	if err != nil {
		return 0, false
	}
	type gpuUsed struct {
		idx       string
		uuid      string
		usedBytes int64
	}
	var all []gpuUsed
	for _, line := range strings.Split(strings.TrimSpace(string(out)), "\n") {
		parts := strings.Split(line, ",")
		if len(parts) < 3 {
			continue
		}
		usedMiB, pErr := strconv.ParseInt(strings.TrimSpace(parts[2]), 10, 64)
		if pErr != nil || usedMiB < 0 {
			continue
		}
		all = append(all, gpuUsed{
			idx:       strings.TrimSpace(parts[0]),
			uuid:      strings.TrimSpace(parts[1]),
			usedBytes: usedMiB * 1024 * 1024,
		})
	}
	if len(all) == 0 {
		return 0, false
	}

	visible := readProcessVisibleDevicesEnv(hostPID)
	if visible != "" && !strings.EqualFold(visible, "all") && !strings.EqualFold(visible, "none") && !strings.EqualFold(visible, "void") {
		tokens := make(map[string]bool)
		for _, tok := range strings.Split(visible, ",") {
			if t := strings.TrimSpace(tok); t != "" {
				tokens[t] = true
			}
		}
		var matched int64
		var matchedCount int
		for _, g := range all {
			if tokens[g.uuid] || tokens[g.idx] {
				matched += g.usedBytes
				matchedCount++
			}
		}
		if matchedCount > 0 && matched > 0 {
			return matched, true
		}
	}

	reqGPUs := int(workload.PodGPUCount(pod))
	if reqGPUs <= 0 || reqGPUs >= len(all) {
		var sum int64
		for _, g := range all {
			sum += g.usedBytes
		}
		return sum, sum > 0
	}
	slices.SortFunc(all, func(a, b gpuUsed) int {
		return cmp.Compare(b.usedBytes, a.usedBytes)
	})
	var topSum int64
	for i := 0; i < reqGPUs; i++ {
		topSum += all[i].usedBytes
	}
	return topSum, topSum > 0
}

func resolveMemcgPerGPUEvacuationBytes() int64 {
	if raw := strings.TrimSpace(os.Getenv("HIBERNAUT_MEMCG_PER_GPU_EVACUATION_GIB")); raw != "" {
		if gib, err := strconv.ParseInt(raw, 10, 64); err == nil && gib > 0 {
			return gib * 1024 * 1024 * 1024
		}
	}
	return int64(memcgPerGPUEvacuationBytes)
}

func resolveCaptureUploaderReserveMiB(uploadClient *gcsstore.Client, pipeSession *gcsstore.PipelinedUploadSession) uint64 {
	const mib = int64(1024 * 1024)
	reserveMiB := gcsstore.ActiveNodeUploaderReserveMiB()
	if pipeSession != nil {
		if sessBytes := pipeSession.MaxInflightUploadBytes(); sessBytes > 0 {
			sessMiB := max(uint64(1), uint64(sessBytes/mib))
			if reserveMiB == 0 || sessMiB < reserveMiB {
				reserveMiB = sessMiB
			}
		}
	} else if uploadClient != nil {
		if cliBytes := uploadClient.MaxInflightUploadBytes(); cliBytes > 0 {
			cliMiB := max(uint64(1), uint64(cliBytes/mib))
			if reserveMiB == 0 || cliMiB < reserveMiB {
				reserveMiB = cliMiB
			}
		}
	}
	return reserveMiB
}

func pageAlign4K(v int64) int64 {
	const page = int64(4096)
	if v <= 0 {
		return page
	}
	rem := v % page
	if rem == 0 {
		return v
	}
	return v + (page - rem)
}

func resolveEffectiveHostCgroupBase(cgRel string) string {
	base := strings.TrimSpace(hostCgroupRootPath)
	if base == "" {
		base = snapshotruntime.HostCgroupPath
	}
	if base == snapshotruntime.HostCgroupPath {
		if _, err := os.Stat(filepath.Join(base, cgRel)); err != nil {
			alt := "/host/sys/fs/cgroup"
			if _, altErr := os.Stat(filepath.Join(alt, cgRel)); altErr == nil {
				return alt
			}
		}
	}
	return base
}

func readCgroupUintFile(path string) (int64, bool) {
	raw, err := os.ReadFile(path)
	if err != nil {
		return 0, false
	}
	val, pErr := strconv.ParseInt(strings.TrimSpace(string(raw)), 10, 64)
	if pErr != nil || val < 0 {
		return 0, false
	}
	return val, true
}

// elevateMemcgForEvacuation implements dynamic cgroup v2 memory.max and
// memory.high elevation during terminal GPU evacuation (LeaveRunning == false). It
// raises the parent Kubelet Pod slice FIRST and the container scope SECOND, capped by
// currentUsage + min(neededEvacuationBytes, max(0, hostMemAvailable - 16GiB - memcgReservedBytes)),
// tracks node-wide active reservations across concurrent captures, and never lowers an
// already higher or "max" limit.
func (a *HibernautAgent) resolveContainerMemcgDirs(ctx context.Context, containerID string) (podSliceDir, containerDir string) {
	if a == nil || a.rt == nil || containerID == "" || resolveCgroupRootFromHostPIDFn == nil {
		return "", ""
	}
	hostPID, _, err := a.rt.ResolveContainer(ctx, containerID)
	if err != nil || hostPID <= 0 {
		return "", ""
	}
	cgRel, err := resolveCgroupRootFromHostPIDFn(hostPID)
	if err != nil || strings.TrimSpace(cgRel) == "" {
		return "", ""
	}
	cgBase := resolveEffectiveHostCgroupBase(cgRel)
	if podRel, subRel, parsed := snapshotruntime.ParsePodCgroupSlice(cgRel); parsed && strings.TrimSpace(subRel) != "" {
		podSliceDir = filepath.Join(cgBase, podRel)
		containerDir = filepath.Join(cgBase, podRel, subRel)
	} else {
		containerDir = filepath.Join(cgBase, cgRel)
		parent := filepath.Dir(containerDir)
		if parent != cgBase && parent != "." && parent != "/" {
			podSliceDir = parent
		}
	}
	return podSliceDir, containerDir
}

func resolveElevatedMemcgWriteDir() string {
	dir := strings.TrimSpace(elevatedMemcgMarkerDir)
	if dir == "" {
		dir = defaultElevatedMemcgDir
	}
	if dir == defaultElevatedMemcgDir {
		cgRoot := strings.TrimSpace(hostCgroupRootPath)
		if cgRoot != "" && filepath.Clean(cgRoot) != filepath.Clean(snapshotruntime.HostCgroupPath) {
			return filepath.Join(cgRoot, ".hibernaut-elevated-memcg")
		}
		if info, err := os.Stat(dir); err != nil || !info.IsDir() {
			if hostRunInfo, hErr := os.Stat(filepath.Dir(altHostElevatedMemcgDir)); hErr == nil && hostRunInfo.IsDir() {
				return altHostElevatedMemcgDir
			}
		}
	}
	return dir
}

func elevatedMemcgMarkerFilename(cgRel string) string {
	cleanRel := "/" + strings.TrimPrefix(filepath.Clean("/"+strings.TrimSpace(cgRel)), "/")
	sum := sha256.Sum256([]byte(cleanRel))
	return "memcg-" + hex.EncodeToString(sum[:12]) + ".json"
}

// persistElevatedMemcgMarkerBeforeWrite atomically records original memory.max / memory.high
// values on disk BEFORE raising cgroup limits. If a marker already exists for cgRel from a
// prior crashed agent process, its recorded origValues win and are never overwritten with
// already-elevated cgroup limits.
func persistElevatedMemcgMarkerBeforeWrite(
	cgRel string,
	pod *corev1.Pod,
	containerID string,
	phase string,
	candidatePaths []string,
) (markerPath string, origByPath map[string]string, err error) {
	origByPath = make(map[string]string, len(candidatePaths))
	markerDir := resolveElevatedMemcgWriteDir()
	if mkErr := os.MkdirAll(markerDir, 0o700); mkErr != nil {
		return "", nil, mkErr
	}
	markerPath = filepath.Join(markerDir, elevatedMemcgMarkerFilename(cgRel))
	if existingRaw, rErr := os.ReadFile(markerPath); rErr == nil && len(existingRaw) > 0 {
		var existing elevatedMemcgMarker
		if uErr := json.Unmarshal(existingRaw, &existing); uErr == nil && len(existing.Limits) > 0 {
			for _, rec := range existing.Limits {
				cleanP := filepath.Clean(strings.TrimSpace(rec.Path))
				val := strings.TrimSpace(rec.OrigValue)
				if cleanP != "" && val != "" {
					origByPath[cleanP] = val
					if rel, ok := isValidKubepodsMemcgLimitFile(cleanP, hostCgroupRootPath); ok {
						origByPath[filepath.Clean(filepath.Join(resolveEffectiveHostCgroupBase(filepath.Dir(rel)), rel))] = val
					}
				}
			}
			if len(origByPath) > 0 {
				return markerPath, origByPath, nil
			}
		}
	}

	var records []elevatedMemcgLimitRecord
	for _, p := range candidatePaths {
		cleanP := filepath.Clean(p)
		raw, rErr := os.ReadFile(cleanP)
		if rErr != nil {
			continue
		}
		orig := strings.TrimSpace(string(raw))
		if orig == "" {
			continue
		}
		origByPath[cleanP] = orig
		records = append(records, elevatedMemcgLimitRecord{
			Path:      cleanP,
			OrigValue: orig,
		})
	}
	if len(records) == 0 {
		return "", origByPath, nil
	}
	m := elevatedMemcgMarker{
		CgroupRoot:  cgRel,
		ContainerID: containerID,
		Phase:       phase,
		CreatedAt:   time.Now().UTC().Format(time.RFC3339Nano),
		Limits:      records,
	}
	if pod != nil {
		m.PodNamespace = pod.Namespace
		m.PodName = pod.Name
		m.PodUID = string(pod.UID)
	}
	payload, mErr := json.Marshal(m)
	if mErr != nil {
		return "", origByPath, mErr
	}
	tmpFile, tErr := os.CreateTemp(markerDir, ".marker-*.tmp")
	if tErr != nil {
		return "", origByPath, tErr
	}
	tmpPath := tmpFile.Name()
	if _, wErr := tmpFile.Write(payload); wErr != nil {
		_ = tmpFile.Close()
		_ = os.Remove(tmpPath)
		return "", origByPath, wErr
	}
	_ = tmpFile.Chmod(0o600)
	if sErr := tmpFile.Sync(); sErr != nil {
		_ = tmpFile.Close()
		_ = os.Remove(tmpPath)
		return "", origByPath, sErr
	}
	if cErr := tmpFile.Close(); cErr != nil {
		_ = os.Remove(tmpPath)
		return "", origByPath, cErr
	}
	if rnErr := os.Rename(tmpPath, markerPath); rnErr != nil {
		_ = os.Remove(tmpPath)
		return "", origByPath, rnErr
	}
	return markerPath, origByPath, nil
}

func isValidKubepodsMemcgLimitFile(rawPath, cgBase string) (string, bool) {
	clean := filepath.Clean(strings.TrimSpace(rawPath))
	base := filepath.Base(clean)
	if base != "memory.max" && base != "memory.high" {
		return "", false
	}
	dirRel, ok := isValidKubepodsCgroupRelPath(filepath.Dir(clean), cgBase)
	if !ok {
		return "", false
	}
	return filepath.Join(dirRel, base), true
}

func isValidMemcgOrigValue(v string) bool {
	s := strings.TrimSpace(v)
	if s == "max" {
		return true
	}
	n, err := strconv.ParseInt(s, 10, 64)
	return err == nil && n > 0
}

// recoverStrandedElevatedMemcgOnStartup sweeps /run/hibernaut/elevated-memcg/*.json markers
// left behind if hibernaut-agent crashed or restarted while Pod/container memory.max was
// temporarily elevated during capture or restore, reclaiming clean page cache and
// restoring the original Kubernetes memory limits in child-before-parent order.
func recoverStrandedElevatedMemcgOnStartup(log logr.Logger) int {
	markerDir := strings.TrimSpace(elevatedMemcgMarkerDir)
	if markerDir == "" {
		markerDir = defaultElevatedMemcgDir
	}
	candidateDirs := []string{markerDir}
	if markerDir == defaultElevatedMemcgDir {
		if _, err := os.Stat(markerDir); err != nil {
			if _, altErr := os.Stat(altHostElevatedMemcgDir); altErr == nil {
				candidateDirs = []string{altHostElevatedMemcgDir}
			}
		} else if _, altErr := os.Stat(altHostElevatedMemcgDir); altErr == nil {
			if s1, e1 := os.Stat(markerDir); e1 == nil {
				if s2, e2 := os.Stat(altHostElevatedMemcgDir); e2 == nil && !os.SameFile(s1, s2) {
					candidateDirs = append(candidateDirs, altHostElevatedMemcgDir)
				}
			}
		}
	}
	recovered := 0
	for _, dir := range candidateDirs {
		recovered += recoverStrandedElevatedMemcgInDir(dir, hostCgroupRootPath, log)
	}
	return recovered
}

func recoverStrandedElevatedMemcgInDir(markerDir, cgBase string, log logr.Logger) int {
	entries, err := os.ReadDir(markerDir)
	if err != nil {
		return 0
	}
	if strings.TrimSpace(cgBase) == "" {
		cgBase = snapshotruntime.HostCgroupPath
	}
	recovered := 0
	for _, ent := range entries {
		if ent.IsDir() {
			continue
		}
		fullMarker := filepath.Join(markerDir, ent.Name())
		if strings.HasPrefix(ent.Name(), ".marker-") && strings.HasSuffix(ent.Name(), ".tmp") {
			_ = os.Remove(fullMarker)
			continue
		}
		if !strings.HasSuffix(ent.Name(), ".json") {
			continue
		}
		raw, rErr := os.ReadFile(fullMarker)
		if rErr != nil {
			continue
		}
		var marker elevatedMemcgMarker
		if uErr := json.Unmarshal(raw, &marker); uErr != nil {
			log.Info("WARNING: Skipping corrupt elevated-memcg marker file", "path", fullMarker, "error", uErr.Error())
			continue
		}
		allOK := true
		restoredAny := false
		for i := len(marker.Limits) - 1; i >= 0; i-- {
			rec := marker.Limits[i]
			limitRel, validPath := isValidKubepodsMemcgLimitFile(rec.Path, cgBase)
			if !validPath || !isValidMemcgOrigValue(rec.OrigValue) {
				log.Info("WARNING: Refusing invalid elevated-memcg marker limit entry",
					"marker", fullMarker, "path", rec.Path, "origValue", rec.OrigValue)
				allOK = false
				continue
			}
			effectiveBase := cgBase
			if effectiveBase == snapshotruntime.HostCgroupPath {
				effectiveBase = resolveEffectiveHostCgroupBase(filepath.Dir(limitRel))
			}
			targetPath := filepath.Clean(filepath.Join(effectiveBase, limitRel))
			origVal := strings.TrimSpace(rec.OrigValue)
			if filepath.Base(targetPath) == "memory.max" && origVal != "max" && writeCgroupMemoryReclaimFn != nil {
				if origMax, pErr := strconv.ParseInt(origVal, 10, 64); pErr == nil && origMax > 0 {
					scopeDir := filepath.Dir(targetPath)
					if curBytes, ok := readCgroupUintFile(filepath.Join(scopeDir, "memory.current")); ok && curBytes > origMax {
						excess := pageAlign4K(curBytes - origMax)
						reclaimPath := filepath.Join(scopeDir, "memory.reclaim")
						if rcErr := writeCgroupMemoryReclaimFn(reclaimPath, []byte(fmt.Sprintf("%d swappiness=0\n", excess))); rcErr != nil && errors.Is(rcErr, syscall.EINVAL) {
							_ = writeCgroupMemoryReclaimFn(reclaimPath, []byte(fmt.Sprintf("%d\n", excess)))
						}
					}
				}
			}
			if wErr := writeCgroupMemoryMaxFn(targetPath, []byte(origVal+"\n")); wErr != nil {
				if !os.IsNotExist(wErr) {
					log.Error(wErr, "Failed to reconcile stranded elevated cgroup memory limit on startup",
						"marker", fullMarker, "path", targetPath, "origValue", origVal)
					allOK = false
					continue
				}
			} else {
				restoredAny = true
			}
		}
		if allOK {
			_ = os.Remove(fullMarker)
			recovered++
			if restoredAny {
				log.Info("Recovered stranded elevated Pod/container cgroup memory limits from startup marker",
					"marker", fullMarker, "pod", marker.PodName, "namespace", marker.PodNamespace, "phase", marker.Phase)
			}
		}
	}
	return recovered
}

func estimateStagedSnapshotBytes(basePath, contentUID, containerName string) int64 {
	if strings.TrimSpace(basePath) == "" || strings.TrimSpace(contentUID) == "" {
		return 0
	}
	dir, err := nsmount.ResolveArtifactPath(basePath, contentUID, containerName)
	if err != nil {
		return 0
	}
	var total int64
	_ = filepath.WalkDir(dir, func(_ string, d fs.DirEntry, walkErr error) error {
		if walkErr != nil || d == nil || d.IsDir() {
			return nil
		}
		if info, iErr := d.Info(); iErr == nil && info.Mode().IsRegular() && info.Size() > 0 {
			total += info.Size()
		}
		return nil
	})
	return total
}

func (a *HibernautAgent) elevateMemcgForRestore(
	ctx context.Context,
	pod *corev1.Pod,
	containerID string,
	contentUID string,
	containerName string,
	downloadedBytes int64,
) []memcgElevationEntry {
	var snapBytes int64
	if a != nil && a.cfg != nil {
		snapBytes = estimateStagedSnapshotBytes(a.cfg.Storage.BasePath, contentUID, containerName)
	}
	if downloadedBytes > snapBytes {
		snapBytes = downloadedBytes
	}
	return a.elevateMemcgInternal(ctx, pod, containerID, "restore", snapBytes)
}

func (a *HibernautAgent) elevateMemcgForEvacuation(ctx context.Context, pod *corev1.Pod, containerID string) []memcgElevationEntry {
	return a.elevateMemcgInternal(ctx, pod, containerID, "capture", 0)
}

func (a *HibernautAgent) elevateMemcgInternal(
	ctx context.Context,
	pod *corev1.Pod,
	containerID string,
	phase string,
	restoreSnapshotBytes int64,
) []memcgElevationEntry {
	if a == nil || a.rt == nil || containerID == "" || resolveCgroupRootFromHostPIDFn == nil {
		return nil
	}
	hostPID, _, err := a.rt.ResolveContainer(ctx, containerID)
	if err != nil || hostPID <= 0 {
		return nil
	}
	cgRel, err := resolveCgroupRootFromHostPIDFn(hostPID)
	if err != nil || strings.TrimSpace(cgRel) == "" {
		return nil
	}

	a.memcgMu.Lock()
	defer a.memcgMu.Unlock()

	hostMemAvail, ok := readHostMemAvailableBytes()
	if !ok {
		return nil
	}
	availHeadroom := hostMemAvail - int64(memcgHostSafetyReserveBytes) - a.memcgReservedBytes
	if availHeadroom <= 0 {
		a.log.Info("Skipping dynamic cgroup memory.max elevation because host MemAvailable minus active reservations is at or below 16 GiB reserve",
			"pod", pod.Name,
			"memAvailableMiB", hostMemAvail/(1024*1024),
			"reservedMiB", a.memcgReservedBytes/(1024*1024),
		)
		return nil
	}
	cgBase := resolveEffectiveHostCgroupBase(cgRel)
	var podSliceDir, containerDir string
	if podRel, subRel, parsed := snapshotruntime.ParsePodCgroupSlice(cgRel); parsed && strings.TrimSpace(subRel) != "" {
		podSliceDir = filepath.Join(cgBase, podRel)
		containerDir = filepath.Join(cgBase, podRel, subRel)
	} else {
		containerDir = filepath.Join(cgBase, cgRel)
		parent := filepath.Dir(containerDir)
		if parent != cgBase && parent != "." && parent != "/" {
			podSliceDir = parent
		}
	}

	rawGPUCount := workload.PodGPUCount(pod)
	if rawGPUCount <= 0 && (pod == nil || pod.Annotations == nil || pod.Annotations[workload.AnnotationRelaxMemcgOnEvacuate] != "true") {
		return nil
	}
	gpuCount := max(rawGPUCount, int64(1))
	maxBound := gpuCount * resolveMemcgPerGPUEvacuationBytes()
	neededBytes := maxBound
	if phase == "restore" {
		if restoreSnapshotBytes > 0 {
			pad := max(max(int64(4*1024*1024*1024), requiredPodCgroupCaptureHeadroom(rawGPUCount)), restoreSnapshotBytes/4)
			neededBytes = min(maxBound, pageAlign4K(restoreSnapshotBytes+pad))
		} else {
			fallbackPerGPU := int64(32 * 1024 * 1024 * 1024)
			neededBytes = min(maxBound, gpuCount*fallbackPerGPU)
		}
	} else if queryPodVRAMUsedBytesFn != nil {
		if usedVRAM, vramOK := queryPodVRAMUsedBytesFn(ctx, pod, hostPID); vramOK && usedVRAM > 0 {
			pad := max(max(int64(4*1024*1024*1024), requiredPodCgroupCaptureHeadroom(rawGPUCount)), usedVRAM/4)
			neededBytes = min(maxBound, pageAlign4K(usedVRAM+pad))
		}
	}
	delta := min(neededBytes, availHeadroom)
	if delta <= 0 {
		return nil
	}

	ctrMaxPath := filepath.Join(containerDir, "memory.max")
	ctrOrigRaw, ctrMaxErr := os.ReadFile(ctrMaxPath)
	if ctrMaxErr != nil && os.IsNotExist(ctrMaxErr) {
		if !a.loggedMissingMemcgMax {
			a.loggedMissingMemcgMax = true
			a.log.Info("Container cgroup v2 memory.max not found; skipping dynamic memcg elevation",
				"pod", pod.Name, "path", ctrMaxPath)
		}
		return nil
	}

	var candidatePaths []string
	if podSliceDir != "" && filepath.Clean(podSliceDir) != filepath.Clean(containerDir) {
		candidatePaths = append(candidatePaths,
			filepath.Join(podSliceDir, "memory.max"),
			filepath.Join(podSliceDir, "memory.high"),
		)
	}
	if ctrMaxErr == nil {
		candidatePaths = append(candidatePaths,
			ctrMaxPath,
			filepath.Join(containerDir, "memory.high"),
		)
	}
	markerPath, origByPath, markerErr := persistElevatedMemcgMarkerBeforeWrite(cgRel, pod, containerID, phase, candidatePaths)
	if markerErr != nil {
		a.log.Error(markerErr, "Failed to persist crash-safe memcg elevation marker; skipping cgroup memory.max elevation",
			"pod", pod.Name, "phase", phase)
		return nil
	}

	ctrOrigStr := strings.TrimSpace(cmp.Or(origByPath[filepath.Clean(ctrMaxPath)], string(ctrOrigRaw)))
	ctrCurUsage, hasCtrCur := readCgroupUintFile(filepath.Join(containerDir, "memory.current"))
	if !hasCtrCur && ctrMaxErr == nil && ctrOrigStr != "max" {
		if parsedLim, pErr := strconv.ParseInt(ctrOrigStr, 10, 64); pErr == nil && parsedLim > 0 {
			ctrCurUsage = parsedLim / 2
		}
	}
	ctrTarget := pageAlign4K(ctrCurUsage + delta)

	var elevated []memcgElevationEntry
	maybeRaise := func(limitPath string, targetBytes int64) {
		cleanP := filepath.Clean(limitPath)
		orig := strings.TrimSpace(origByPath[cleanP])
		if orig == "" {
			raw, rErr := os.ReadFile(cleanP)
			if rErr != nil {
				return
			}
			orig = strings.TrimSpace(string(raw))
		}
		if orig == "" || orig == "max" {
			return
		}
		origLim, pErr := strconv.ParseInt(orig, 10, 64)
		if pErr != nil {
			return
		}
		curRaw, curErr := os.ReadFile(cleanP)
		curLim := origLim
		if curErr == nil {
			if parsedCur, cPErr := strconv.ParseInt(strings.TrimSpace(string(curRaw)), 10, 64); cPErr == nil {
				curLim = parsedCur
			}
		}
		if origLim >= targetBytes && curLim >= targetBytes {
			return
		}
		if curLim < targetBytes {
			newStr := strconv.FormatInt(targetBytes, 10)
			if wErr := writeCgroupMemoryMaxFn(cleanP, []byte(newStr+"\n")); wErr != nil {
				a.log.Error(wErr, "Failed to elevate cgroup v2 memory limit for GPU evacuation",
					"pod", pod.Name, "path", cleanP, "from", orig, "to", newStr)
				return
			}
		}
		elevated = append(elevated, memcgElevationEntry{
			path:       cleanP,
			origValue:  orig,
			markerPath: markerPath,
		})
		a.log.Info("Elevated cgroup v2 memory limit for GPU evacuation/restore",
			"pod", pod.Name, "phase", phase, "path", cleanP, "previousBytes", origLim, "elevatedBytes", max(targetBytes, curLim))
	}

	// 1. Always raise parent Kubelet Pod slice FIRST so cgroup v2 hierarchy enforcement
	// never clamps the child container scope below its elevated ceiling.
	if podSliceDir != "" && filepath.Clean(podSliceDir) != filepath.Clean(containerDir) {
		podCurUsage, hasPodCur := readCgroupUintFile(filepath.Join(podSliceDir, "memory.current"))
		if !hasPodCur {
			podCurUsage = ctrCurUsage
		}
		podTarget := max(pageAlign4K(podCurUsage+delta), ctrTarget)
		maybeRaise(filepath.Join(podSliceDir, "memory.max"), podTarget)
		maybeRaise(filepath.Join(podSliceDir, "memory.high"), podTarget)
	}

	// 2. Raise child container scope SECOND.
	if ctrMaxErr == nil {
		maybeRaise(ctrMaxPath, ctrTarget)
		maybeRaise(filepath.Join(containerDir, "memory.high"), ctrTarget)
	}
	if len(elevated) > 0 {
		elevated[0].reservedBytes = delta
		a.memcgReservedBytes += delta
	} else if markerPath != "" {
		_ = os.Remove(markerPath)
	}
	return elevated
}

func (a *HibernautAgent) releaseMemcgReservation(entries []memcgElevationEntry) {
	if a == nil || len(entries) == 0 {
		return
	}
	a.memcgMu.Lock()
	var released int64
	for i := range entries {
		if entries[i].reservedBytes > 0 {
			released += entries[i].reservedBytes
			entries[i].reservedBytes = 0
		}
	}
	if released > 0 {
		a.memcgReservedBytes = max(0, a.memcgReservedBytes-released)
	}
	a.memcgMu.Unlock()
}

// restoreMemcgLimits releases the node-wide memcg headroom reservation and writes back
// original memory.max / memory.high limits in reverse order (child container scope first,
// parent Pod slice second), ignoring ENOENT if the cgroup was already torn down.
func (a *HibernautAgent) restoreMemcgLimits(pod *corev1.Pod, entries []memcgElevationEntry) {
	a.releaseMemcgReservation(entries)
	allRestored := true
	markerPaths := make(map[string]struct{})
	for i := len(entries) - 1; i >= 0; i-- {
		if entries[i].markerPath != "" {
			markerPaths[entries[i].markerPath] = struct{}{}
		}
		if entries[i].restored {
			continue
		}
		e := entries[i]
		if err := writeCgroupMemoryMaxFn(e.path, []byte(e.origValue+"\n")); err != nil && !os.IsNotExist(err) {
			allRestored = false
			podName := ""
			if pod != nil {
				podName = pod.Name
			}
			a.log.Error(err, "Failed to restore original cgroup v2 memory limit",
				"pod", podName, "path", e.path, "origValue", e.origValue)
			continue
		}
		entries[i].restored = true
	}
	if allRestored {
		for mp := range markerPaths {
			_ = os.Remove(mp)
		}
	}
}

// reclaimAndRestoreElevatedMemcg best-effort reclaims clean file page cache in
// child-before-parent order whenever memory.current exceeds the original
// memory.max on an elevated scope, and then restores the original Kubernetes
// memory.max and memory.high limits.
func (a *HibernautAgent) reclaimAndRestoreElevatedMemcg(pod *corev1.Pod, entries []memcgElevationEntry) {
	if a == nil || len(entries) == 0 {
		return
	}
	if writeCgroupMemoryReclaimFn != nil {
		for i := len(entries) - 1; i >= 0; i-- {
			e := entries[i]
			if e.restored || filepath.Base(e.path) != "memory.max" {
				continue
			}
			origMax, pErr := strconv.ParseInt(strings.TrimSpace(e.origValue), 10, 64)
			if pErr != nil || origMax <= 0 {
				continue
			}
			scopeDir := filepath.Dir(e.path)
			curBytes, ok := readCgroupUintFile(filepath.Join(scopeDir, "memory.current"))
			if !ok || curBytes <= origMax {
				continue
			}
			excess := pageAlign4K(curBytes - origMax)
			reclaimPath := filepath.Join(scopeDir, "memory.reclaim")
			if rErr := writeCgroupMemoryReclaimFn(reclaimPath, []byte(fmt.Sprintf("%d swappiness=0\n", excess))); rErr != nil {
				if errors.Is(rErr, syscall.EINVAL) {
					_ = writeCgroupMemoryReclaimFn(reclaimPath, []byte(fmt.Sprintf("%d\n", excess)))
				}
			}
		}
	}
	a.restoreMemcgLimits(pod, entries)
}

func (a *HibernautAgent) computeCaptureTimeout(pod *corev1.Pod, intent captureIntent, reason string) time.Duration {
	if strings.TrimSpace(intent.preemptedNode) != "" || reason == "GCESpotPreemption" {
		sec := parsePositiveIntEnv("HIBERNAUT_SPOT_CAPTURE_TIMEOUT_SECONDS", 110)
		budget := time.Duration(sec) * time.Second
		minFloor := 15 * time.Second
		if nonCrit, ok := readHostKubeletNonCriticalGrace(); ok && nonCrit > 0 {
			if a.recordKubeletGraceGauge(nonCrit) && a != nil && pod != nil {
				refs := a.eventRefsForPod(context.Background(), pod, nil)
				if nodeRef := events.RefFromNode(a.effectiveNodeName()); nodeRef.Name != "" {
					refs = append(refs, nodeRef)
				}
				a.emitKubeletGraceWarning(context.Background(), fmt.Sprintf("pod/%s/%s", pod.Namespace, pod.Name), nonCrit, refs...)
			}
			safetyMargin := 8 * time.Second
			if nonCrit <= 30*time.Second {
				safetyMargin = 2 * time.Second
			}
			kubeletBudget := max(2*time.Second, nonCrit-safetyMargin)
			if kubeletBudget < budget {
				budget = kubeletBudget
			}
			if kubeletBudget < minFloor {
				minFloor = kubeletBudget
			}
		}
		grace := budget
		if a != nil {
			a.mu.Lock()
			detectedAt := a.preemptionDetectedAt
			a.mu.Unlock()
			if !detectedAt.IsZero() {
				if elapsed := time.Since(detectedAt); elapsed > 0 {
					if elapsed >= 90*time.Second {
						return max(5*time.Second, grace-elapsed)
					}
					budget = grace - elapsed
				}
			}
		}
		if budget < minFloor {
			budget = minFloor
		}
		return budget
	}
	cfgTimeout := 300 * time.Second
	if a != nil && a.cfg != nil && a.cfg.Checkpoint.CheckpointTimeoutSeconds != nil && *a.cfg.Checkpoint.CheckpointTimeoutSeconds > 0 {
		cfgTimeout = time.Duration(*a.cfg.Checkpoint.CheckpointTimeoutSeconds) * time.Second
	}
	if pod != nil && pod.Spec.TerminationGracePeriodSeconds != nil && *pod.Spec.TerminationGracePeriodSeconds > 0 {
		grace := time.Duration(*pod.Spec.TerminationGracePeriodSeconds)*time.Second - 10*time.Second
		if grace < 5*time.Second {
			grace = 5 * time.Second
		}
		if grace < cfgTimeout {
			return grace
		}
	}
	return cfgTimeout
}

func (a *HibernautAgent) resolveRestoreTimeout() time.Duration {
	defaultSec := 300
	if a != nil && a.cfg != nil && a.cfg.Restore.RestoreTimeoutSeconds > 0 {
		defaultSec = a.cfg.Restore.RestoreTimeoutSeconds
	}
	sec := parsePositiveIntEnv("HIBERNAUT_RESTORE_TIMEOUT_SECONDS", defaultSec)
	return time.Duration(sec) * time.Second
}

const (
	// restoreBudgetFixedOverheadSeconds covers the size-independent part of a warm restore
	// (index fetch, compatibility preflight, CRIU process-tree setup, CUDA unlock).
	restoreBudgetFixedOverheadSeconds = 90.0
	// restoreBudgetTmpfsGiBPerSecond is the aggregate rate (parallel GCS download + CRIU RSS
	// restore + CUDA carrier HtoD) assumed for bytes staged in /checkpoints tmpfs.
	restoreBudgetTmpfsGiBPerSecond = 3.5
	// defaultSpilloverRestoreMinMBps is the conservative node ephemeral-disk throughput
	// (MiB/s) assumed for restore bytes that spill out of /checkpoints tmpfs onto
	// HIBERNAUT_EPHEMERAL_STAGING_DIR (boot persistent disk class), overridable via
	// HIBERNAUT_SPILLOVER_RESTORE_MIN_MBPS.
	defaultSpilloverRestoreMinMBps = 100.0
	// maxAutoScaledRestoreBudget caps the size-scaled restore budget floor.
	maxAutoScaledRestoreBudget = 1800 * time.Second
)

// checkRestoreStagingHeadroomFn is the non-reserving twin of the ReserveStagingBytes gate
// that DownloadSnapshot evaluates before spilling restore staging out of tmpfs.
var checkRestoreStagingHeadroomFn = gcsstore.CheckStagingHeadroom

// sizeScaledRestoreBudget returns the auto-scaled end-to-end restore budget floor for a
// snapshot of totalBytes logical bytes of which spilledBytes are expected to be staged on
// node ephemeral disk instead of /checkpoints tmpfs:
//
//	min(1800 s, 90 s + tmpfsGiB / 3.5 + spilledMiB / spillMBps)
//
// With spilledBytes == 0 this is exactly the RAM-speed min(1800 s, 90 s + TotalGiB / 3.5)
// floor. A non-positive spillMBps falls back to defaultSpilloverRestoreMinMBps.
func sizeScaledRestoreBudget(totalBytes, spilledBytes int64, spillMBps float64) time.Duration {
	const (
		gib = 1024.0 * 1024.0 * 1024.0
		mib = 1024.0 * 1024.0
	)
	if totalBytes <= 0 {
		return 0
	}
	spilledBytes = min(max(spilledBytes, 0), totalBytes)
	secs := restoreBudgetFixedOverheadSeconds + float64(totalBytes-spilledBytes)/gib/restoreBudgetTmpfsGiBPerSecond
	if spilledBytes > 0 {
		if !(spillMBps > 0) {
			spillMBps = defaultSpilloverRestoreMinMBps
		}
		secs += float64(spilledBytes) / mib / spillMBps
	}
	// Compare in float seconds before converting so huge or +Inf terms cannot overflow.
	if !(secs < maxAutoScaledRestoreBudget.Seconds()) {
		return maxAutoScaledRestoreBudget
	}
	return time.Duration(secs * float64(time.Second))
}

// expectedRestoreSpilloverBytes predicts how many of totalBytes the restore of (contentUID,
// containerName) stages on node ephemeral disk instead of /checkpoints tmpfs, returning a
// non-nil reason whenever the result is positive. DownloadSnapshot spills the whole snapshot
// (all or nothing) onto a distinct HIBERNAUT_EPHEMERAL_STAGING_DIR when its tmpfs staging
// reservation fails. The split is known when a pre-stage already completed
// (TransferStats.SpilloverUsed) or a download of this snapshot is in flight (its ephemeral
// staging directory exists only when it spilled). Otherwise this evaluates the same headroom
// gate, without reserving, for the full logical TotalBytes. That is conservative: zero-chunk
// elision and live-tail promotion only shrink the bytes DownloadSnapshot reserves, while
// concurrent restores may consume tmpfs headroom after this check.
func (a *HibernautAgent) expectedRestoreSpilloverBytes(contentUID, containerName string, totalBytes int64) (int64, error) {
	if a == nil || a.cfg == nil || a.gcsClient == nil || totalBytes <= 0 || checkRestoreStagingHeadroomFn == nil {
		return 0, nil
	}
	basePath := strings.TrimSpace(a.cfg.Storage.BasePath)
	ephBase := strings.TrimSpace(a.gcsClient.EphemeralStagingBasePath)
	if basePath == "" || ephBase == "" || filepath.Clean(ephBase) == filepath.Clean(basePath) {
		// Without a distinct ephemeral staging directory DownloadSnapshot never spills: it
		// stages in tmpfs or fails fast with the headroom error.
		return 0, nil
	}
	key := downloadKey(contentUID, containerName)
	a.dlMu.Lock()
	prestaged, hasPrestaged := a.prestagedStats[key]
	_, inflight := a.inflightDownloads[key]
	a.dlMu.Unlock()
	if hasPrestaged {
		if prestaged.stats.SpilloverUsed {
			return totalBytes, errors.New("snapshot was pre-staged on node ephemeral disk")
		}
		return 0, nil
	}
	if inflight {
		// The in-flight download's own reservation already consumes the headroom this
		// snapshot needs, so observe where it is staging instead of re-evaluating the gate.
		if ephDir, err := nsmount.ResolveArtifactPath(ephBase, contentUID, containerName); err == nil {
			if st, statErr := os.Stat(ephDir); statErr == nil && st.IsDir() {
				return totalBytes, errors.New("in-flight snapshot download is staging on node ephemeral disk")
			}
		}
		if localDir, err := nsmount.ResolveArtifactPath(basePath, contentUID, containerName); err == nil {
			if st, statErr := os.Stat(localDir); statErr == nil && st.IsDir() {
				return 0, nil
			}
		}
	}
	headroomErr := checkRestoreStagingHeadroomFn(basePath, a.gcsClient.ProcMeminfoPath, totalBytes, false)
	if headroomErr == nil {
		return 0, nil
	}
	return totalBytes, headroomErr
}

func (a *HibernautAgent) computeRestoreDownloadTimeout(ctx context.Context, pod *corev1.Pod, preferredBucket, contentUID, containerName string) time.Duration {
	timeout := a.resolveRestoreTimeout()
	if parseBoolOption(nil, "", "HIBERNAUT_RESTORE_TIMEOUT_STRICT", false) {
		return timeout
	}
	if a == nil || a.gcsClient == nil || strings.TrimSpace(contentUID) == "" {
		return timeout
	}
	minMBps := parsePositiveFloatEnv("HIBERNAUT_DOWNLOAD_MIN_MBPS", 0)
	probeCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), 5*time.Second)
	defer cancel()
	client := a.clientForPodAndBucket(pod, preferredBucket)
	idx, err := client.VerifySnapshotCommitted(probeCtx, contentUID, containerName)
	if err != nil && client.Bucket != a.gcsClient.Bucket {
		idx, err = a.clientForPodAndBucket(pod, a.gcsClient.Bucket).VerifySnapshotCommitted(probeCtx, contentUID, containerName)
	}
	if err == nil && idx != nil && idx.TotalBytes > 0 {
		totalGiB := float64(idx.TotalBytes) / (1024.0 * 1024.0 * 1024.0)
		if totalGiB >= 1.0 {
			// Auto-scale end-to-end restore budget (parallel GCS download + CRIU RSS restore + CUDA carrier HtoD)
			// for multi-hundred-GiB and multi-TiB snapshots (for example 3.01 TiB on a4-highgpu-8g -> ~971s).
			// When restore staging is expected to spill out of tmpfs onto node ephemeral disk, the spilled
			// bytes are budgeted at disk speed instead (for example 33.2 GiB on g2-standard-8 -> ~430s, not 300s).
			spilledBytes, spillReason := a.expectedRestoreSpilloverBytes(contentUID, containerName, idx.TotalBytes)
			spillMBps := parsePositiveFloatEnv("HIBERNAUT_SPILLOVER_RESTORE_MIN_MBPS", defaultSpilloverRestoreMinMBps)
			sizeFloor := sizeScaledRestoreBudget(idx.TotalBytes, spilledBytes, spillMBps)
			if sizeFloor > timeout {
				timeout = sizeFloor
			}
			if spilledBytes > 0 {
				a.log.Info("Scaling restore budget for expected tmpfs-to-ephemeral-disk staging spillover",
					"contentUID", contentUID,
					"totalGiB", fmt.Sprintf("%.1f", totalGiB),
					"spilledGiB", fmt.Sprintf("%.1f", float64(spilledBytes)/(1024.0*1024.0*1024.0)),
					"spillMBps", spillMBps,
					"sizeFloor", sizeFloor.String(),
					"reason", fmt.Sprint(spillReason),
				)
			}
		}
		if minMBps > 0 {
			minSec := float64(idx.TotalBytes)/(minMBps*1024.0*1024.0) + 15.0
			floorDur := time.Duration(minSec * float64(time.Second))
			if floorDur > timeout {
				timeout = floorDur
			}
		}
	}
	return timeout
}

func (a *HibernautAgent) allowedBuckets() map[string]bool {
	out := make(map[string]bool, 4)
	add := func(raw string) {
		for _, part := range strings.Split(raw, ",") {
			if b := strings.TrimSpace(part); b != "" {
				out[b] = true
			}
		}
	}
	if a != nil {
		if a.gcsClient != nil {
			add(a.gcsClient.Bucket)
		}
		add(a.localBucket)
	}
	add(os.Getenv("GCS_BUCKET"))
	add(os.Getenv("S3_BUCKET"))
	add(os.Getenv("GCS_LOCAL_BUCKET"))
	add(os.Getenv("GCS_ALLOWED_BUCKETS"))
	add(os.Getenv("S3_ALLOWED_BUCKETS"))
	return out
}

func (a *HibernautAgent) isAllowedBucket(bucket string) bool {
	b := strings.TrimSpace(bucket)
	if b == "" {
		return false
	}
	allowed := a.allowedBuckets()
	if len(allowed) == 0 {
		return false
	}
	return allowed[b]
}

func (a *HibernautAgent) sanitizeAllowedBucket(bucket string) string {
	b := strings.TrimSpace(bucket)
	if b == "" {
		return ""
	}
	if a.isAllowedBucket(b) {
		return b
	}
	fallback := ""
	if a != nil && a.gcsClient != nil {
		fallback = strings.TrimSpace(a.gcsClient.Bucket)
	}
	if a != nil {
		a.log.Info("WARNING: Rejecting unallowlisted GCS snapshot bucket; falling back to default bucket",
			"requestedBucket", b,
			"fallbackBucket", fallback,
		)
	}
	return fallback
}

type unauthorizedRestoreSnapshotError struct {
	err error
}

func (e *unauthorizedRestoreSnapshotError) Error() string {
	if e == nil || e.err == nil {
		return ""
	}
	return e.err.Error()
}

func (e *unauthorizedRestoreSnapshotError) Unwrap() error {
	if e == nil {
		return nil
	}
	return e.err
}

func isUnauthorizedRestoreSnapshotError(err error) bool {
	var target *unauthorizedRestoreSnapshotError
	return errors.As(err, &target)
}

const (
	annExpiredSnapshotID   = "hibernaut.gke.io/expired-snapshot-id"
	annOwnerUID            = "hibernaut.gke.io/owner-uid"
	minAgentMaxSnapshotAge = time.Minute
)

type expiredRestoreSnapshotError struct {
	err           error
	agentDetected bool
	expiredSnapID string
}

func (e *expiredRestoreSnapshotError) Error() string {
	if e == nil || e.err == nil {
		return ""
	}
	return e.err.Error()
}

func (e *expiredRestoreSnapshotError) Unwrap() error {
	if e == nil {
		return nil
	}
	return e.err
}

func isExpiredRestoreSnapshotError(err error) bool {
	var target *expiredRestoreSnapshotError
	return errors.As(err, &target)
}

func parseAgentMaxSnapshotAgeValue(raw string) (time.Duration, bool) {
	raw = strings.TrimSpace(raw)
	if raw == "" {
		return 0, false
	}
	if strings.EqualFold(raw, "off") || strings.EqualFold(raw, "disabled") || strings.EqualFold(raw, "none") {
		return 0, true
	}
	d, err := time.ParseDuration(raw)
	if err != nil || d < 0 {
		return 0, false
	}
	if d == 0 {
		return 0, true
	}
	if d < minAgentMaxSnapshotAge {
		return 0, false
	}
	return d, true
}

func (a *HibernautAgent) effectiveAgentMaxSnapshotAge(pod *corev1.Pod, sm *unstructured.Unstructured) time.Duration {
	if pod != nil && pod.Annotations != nil {
		if d, ok := parseAgentMaxSnapshotAgeValue(pod.Annotations[workload.AnnotationMaxSnapshotAge]); ok {
			return d
		}
	}
	if sm != nil && sm.GetAnnotations() != nil {
		if d, ok := parseAgentMaxSnapshotAgeValue(sm.GetAnnotations()[workload.AnnotationMaxSnapshotAge]); ok {
			return d
		}
	}
	if d, ok := parseAgentMaxSnapshotAgeValue(os.Getenv("HIBERNAUT_DEFAULT_MAX_SNAPSHOT_AGE")); ok {
		return d
	}
	return 0
}

func isAgentSnapshotExpiredByAge(createdAt time.Time, maxAge time.Duration, now time.Time) bool {
	if maxAge <= 0 || createdAt.IsZero() {
		return false
	}
	return now.Sub(createdAt) > maxAge
}

func expiredAnnotationMatchesSnapshot(annVal, snap string) bool {
	snap = strings.TrimSpace(snap)
	if snap == "" || strings.TrimSpace(annVal) == "" {
		return false
	}
	for _, part := range strings.Split(annVal, ",") {
		if strings.TrimSpace(part) == snap {
			return true
		}
	}
	return false
}

func parseAgentSnapshotTimestamp(raw string) time.Time {
	raw = strings.TrimSpace(raw)
	if raw == "" {
		return time.Time{}
	}
	if t, err := time.Parse(time.RFC3339Nano, raw); err == nil {
		return t
	}
	if t, err := time.Parse(time.RFC3339, raw); err == nil {
		return t
	}
	return time.Time{}
}

func snapshotCreatedAtFromSM(sm *unstructured.Unstructured, snapID string) time.Time {
	snapID = strings.TrimSpace(snapID)
	if snapID == "" || sm == nil || sm.Object == nil {
		return time.Time{}
	}
	if lastID, _, _ := unstructured.NestedString(sm.Object, "status", "lastSnapshotID"); strings.TrimSpace(lastID) == snapID {
		if raw, _, _ := unstructured.NestedString(sm.Object, "status", "lastSnapshotCreatedAt"); raw != "" {
			if ts := parseAgentSnapshotTimestamp(raw); !ts.IsZero() {
				return ts
			}
		}
	}
	if prevID, _, _ := unstructured.NestedString(sm.Object, "status", "previousSnapshotID"); strings.TrimSpace(prevID) == snapID {
		if raw, _, _ := unstructured.NestedString(sm.Object, "status", "previousSnapshotCreatedAt"); raw != "" {
			if ts := parseAgentSnapshotTimestamp(raw); !ts.IsZero() {
				return ts
			}
		}
	}
	return time.Time{}
}

func (a *HibernautAgent) resolveAgentSnapshotCreatedAt(ctx context.Context, pod *corev1.Pod, sm *unstructured.Unstructured, snapID, snapBucket, containerName string) time.Time {
	snapID = strings.TrimSpace(snapID)
	if snapID == "" {
		return time.Time{}
	}
	if ts := snapshotCreatedAtFromSM(sm, snapID); !ts.IsZero() {
		return ts
	}
	if a == nil || a.gcsClient == nil {
		return time.Time{}
	}
	if containerName == "" {
		containerName = "trainer"
		if pod != nil && len(pod.Spec.Containers) > 0 && pod.Spec.Containers[0].Name != "" {
			containerName = pod.Spec.Containers[0].Name
		}
	}
	if ctx == nil {
		ctx = context.Background()
	}
	lookupCtx, cancel := context.WithTimeout(ctx, 2*time.Second)
	defer cancel()
	c := a.clientForPodAndBucket(pod, snapBucket)
	if idx, err := c.VerifySnapshotCommitted(lookupCtx, snapID, containerName); err == nil && idx != nil && !idx.CreatedAt.IsZero() {
		return idx.CreatedAt
	}
	if meta, err := c.GetObjectMetadata(lookupCtx, c.SnapshotIndexObjectName(snapID, containerName)); err == nil && meta != nil && !meta.TimeCreated.IsZero() {
		return meta.TimeCreated
	}
	if strings.TrimSpace(snapBucket) == "" {
		checkedBkt := strings.TrimSpace(c.Bucket)
		allowedMap := a.allowedBuckets()
		extraBkts := make([]string, 0, len(allowedMap))
		for bkt := range allowedMap {
			if bkt != "" && bkt != checkedBkt {
				extraBkts = append(extraBkts, bkt)
			}
		}
		slices.Sort(extraBkts)
		for _, bkt := range extraBkts {
			lc := a.clientForPodAndBucket(pod, bkt)
			if idx, err := lc.VerifySnapshotCommitted(lookupCtx, snapID, containerName); err == nil && idx != nil && !idx.CreatedAt.IsZero() {
				return idx.CreatedAt
			}
			if meta, err := lc.GetObjectMetadata(lookupCtx, lc.SnapshotIndexObjectName(snapID, containerName)); err == nil && meta != nil && !meta.TimeCreated.IsZero() {
				return meta.TimeCreated
			}
		}
	}
	return time.Time{}
}

func findControllerOwnerRefInList(refs []metav1.OwnerReference, kind string) (metav1.OwnerReference, bool) {
	for _, ref := range refs {
		if ref.Controller == nil || !*ref.Controller {
			continue
		}
		if strings.TrimSpace(ref.Kind) == kind && strings.TrimSpace(ref.Name) != "" && strings.TrimSpace(string(ref.UID)) != "" {
			return ref, true
		}
	}
	return metav1.OwnerReference{}, false
}

func (a *HibernautAgent) lookupLiveDirectRestoreOwner(ctx context.Context, target workload.Target, ownerRef metav1.OwnerReference) (k8stypes.UID, bool, bool, string, error) {
	switch target.WorkloadKind {
	case workload.KindPyTorchJob:
		if a.dynClient == nil {
			return "", false, false, "", nil
		}
		ptj, err := a.dynClient.Resource(pyTorchJobGVR).Namespace(target.Namespace).Get(ctx, target.WorkloadName, metav1.GetOptions{})
		if err != nil {
			if apierrors.IsNotFound(err) || apimeta.IsNoMatchError(err) {
				return "", false, true, "", nil
			}
			return "", false, true, "", err
		}
		return ptj.GetUID(), true, true, "", nil
	case workload.KindJob:
		if a.clientset == nil {
			return "", false, false, "", nil
		}
		job, err := a.clientset.BatchV1().Jobs(target.Namespace).Get(ctx, target.WorkloadName, metav1.GetOptions{})
		if err != nil {
			if apierrors.IsNotFound(err) {
				return "", false, true, "", nil
			}
			return "", false, true, "", err
		}
		jobSetOwner := ""
		if jsRef, ok := findControllerOwnerRefInList(job.OwnerReferences, workload.KindJobSet); ok {
			jobSetOwner = jsRef.Name
		}
		return job.UID, true, true, jobSetOwner, nil
	case workload.KindStatefulSet:
		if a.clientset == nil {
			return "", false, false, "", nil
		}
		sts, err := a.clientset.AppsV1().StatefulSets(target.Namespace).Get(ctx, target.WorkloadName, metav1.GetOptions{})
		if err != nil {
			if apierrors.IsNotFound(err) {
				return "", false, true, "", nil
			}
			return "", false, true, "", err
		}
		return sts.UID, true, true, "", nil
	}
	return "", false, false, "", nil
}

func (a *HibernautAgent) verifyRestorePodOwnerChain(ctx context.Context, pod *corev1.Pod, target workload.Target, sm *unstructured.Unstructured, snap string) error {
	var specKind, specName string
	var smOwnerRefs []metav1.OwnerReference
	if sm != nil && sm.Object != nil {
		specKind, _, _ = unstructured.NestedString(sm.Object, "spec", "workloadKind")
		specName, _, _ = unstructured.NestedString(sm.Object, "spec", "workloadName")
		smOwnerRefs = sm.GetOwnerReferences()
	}
	specKind = strings.TrimSpace(specKind)
	specName = strings.TrimSpace(specName)
	if specKind != "" && specKind != target.WorkloadKind {
		return &unauthorizedRestoreSnapshotError{
			err: fmt.Errorf("unauthorized restore-from snapshot %q: Pod %s/%s workloadKind %q does not match Hibernaut %s spec.workloadKind %q",
				snap, pod.Namespace, pod.Name, target.WorkloadKind, target.HibernautName, specKind),
		}
	}
	if target.WorkloadKind != workload.KindPod && specName != "" && specName != target.WorkloadName {
		return &unauthorizedRestoreSnapshotError{
			err: fmt.Errorf("unauthorized restore-from snapshot %q: Pod %s/%s workloadName %q does not match Hibernaut %s spec.workloadName %q",
				snap, pod.Namespace, pod.Name, target.WorkloadName, target.HibernautName, specName),
		}
	}

	switch target.WorkloadKind {
	case workload.KindJobSet:
		podJobRef, hasJobOwner := workload.FindControllerOwnerRef(pod, workload.KindJob)
		if !hasJobOwner {
			podJSRef, hasJSOwner := workload.FindControllerOwnerRef(pod, workload.KindJobSet)
			if !hasJSOwner || strings.TrimSpace(podJSRef.Name) != target.WorkloadName {
				return &unauthorizedRestoreSnapshotError{
					err: fmt.Errorf("unauthorized restore-from snapshot %q: JobSet Pod %s/%s lacks controller OwnerReference", snap, pod.Namespace, pod.Name),
				}
			}
			if a.dynClient != nil {
				js, jsErr := a.dynClient.Resource(jobSetGVR).Namespace(target.Namespace).Get(ctx, target.WorkloadName, metav1.GetOptions{})
				if jsErr != nil {
					if apierrors.IsNotFound(jsErr) || apimeta.IsNoMatchError(jsErr) {
						return &unauthorizedRestoreSnapshotError{
							err: fmt.Errorf("unauthorized restore-from snapshot %q: JobSet %s/%s not found for Pod %s/%s",
								snap, target.Namespace, target.WorkloadName, pod.Namespace, pod.Name),
						}
					}
					return fmt.Errorf("lookup JobSet %s/%s for restore authorization: %w", target.Namespace, target.WorkloadName, jsErr)
				}
				if js.GetUID() != "" && js.GetUID() != podJSRef.UID {
					return &unauthorizedRestoreSnapshotError{
						err: fmt.Errorf("unauthorized restore-from snapshot %q: Pod %s/%s JobSet UID %q does not match live JobSet UID %q",
							snap, pod.Namespace, pod.Name, podJSRef.UID, js.GetUID()),
					}
				}
			}
			for _, ref := range smOwnerRefs {
				if ref.UID != "" && ref.UID != podJSRef.UID {
					return &unauthorizedRestoreSnapshotError{
						err: fmt.Errorf("unauthorized restore-from snapshot %q: Pod %s/%s JobSet UID %q does not match Hibernaut owner UID %q",
							snap, pod.Namespace, pod.Name, podJSRef.UID, ref.UID),
					}
				}
			}
			return nil
		}
		var liveJob *batchv1.Job
		if a.clientset != nil {
			if j, jErr := a.clientset.BatchV1().Jobs(target.Namespace).Get(ctx, podJobRef.Name, metav1.GetOptions{}); jErr == nil {
				liveJob = j
			} else if !apierrors.IsNotFound(jErr) {
				return fmt.Errorf("lookup child Job %s/%s for restore authorization: %w", target.Namespace, podJobRef.Name, jErr)
			}
		}
		var liveJS *unstructured.Unstructured
		if a.dynClient != nil {
			if js, jsErr := a.dynClient.Resource(jobSetGVR).Namespace(target.Namespace).Get(ctx, target.WorkloadName, metav1.GetOptions{}); jsErr == nil {
				liveJS = js
			} else if !apierrors.IsNotFound(jsErr) && !apimeta.IsNoMatchError(jsErr) {
				return fmt.Errorf("lookup JobSet %s/%s for restore authorization: %w", target.Namespace, target.WorkloadName, jsErr)
			}
		}
		if liveJob != nil {
			if liveJob.UID != "" && liveJob.UID != podJobRef.UID {
				return &unauthorizedRestoreSnapshotError{
					err: fmt.Errorf("unauthorized restore-from snapshot %q: Pod %s/%s controller Job %s UID %q does not match live Job UID %q",
						snap, pod.Namespace, pod.Name, podJobRef.Name, podJobRef.UID, liveJob.UID),
				}
			}
			jsRef, hasJS := findControllerOwnerRefInList(liveJob.OwnerReferences, workload.KindJobSet)
			if !hasJS || strings.TrimSpace(jsRef.Name) != target.WorkloadName {
				return &unauthorizedRestoreSnapshotError{
					err: fmt.Errorf("unauthorized restore-from snapshot %q: child Job %s/%s lacks controller OwnerReference to JobSet %q",
						snap, target.Namespace, podJobRef.Name, target.WorkloadName),
				}
			}
			if a.dynClient != nil && liveJS == nil {
				return &unauthorizedRestoreSnapshotError{
					err: fmt.Errorf("unauthorized restore-from snapshot %q: JobSet %s/%s not found for child Job %q",
						snap, target.Namespace, target.WorkloadName, podJobRef.Name),
				}
			}
			if liveJS != nil && liveJS.GetUID() != "" && liveJS.GetUID() != jsRef.UID {
				return &unauthorizedRestoreSnapshotError{
					err: fmt.Errorf("unauthorized restore-from snapshot %q: child Job %s/%s JobSet UID %q does not match live JobSet UID %q",
						snap, target.Namespace, podJobRef.Name, jsRef.UID, liveJS.GetUID()),
				}
			}
			effectiveJSUID := jsRef.UID
			if liveJS != nil {
				effectiveJSUID = cmp.Or(liveJS.GetUID(), jsRef.UID)
			}
			for _, ref := range smOwnerRefs {
				if ref.UID != "" && effectiveJSUID != "" && ref.UID != effectiveJSUID {
					return &unauthorizedRestoreSnapshotError{
						err: fmt.Errorf("unauthorized restore-from snapshot %q: JobSet %s/%s UID %q does not match Hibernaut owner UID %q",
							snap, target.Namespace, target.WorkloadName, effectiveJSUID, ref.UID),
					}
				}
			}
			return nil
		}
		if a.clientset != nil || liveJS != nil || len(smOwnerRefs) > 0 {
			return &unauthorizedRestoreSnapshotError{
				err: fmt.Errorf("unauthorized restore-from snapshot %q: JobSet child Job %s/%s not found for Hibernaut %s/%s",
					snap, target.Namespace, podJobRef.Name, target.Namespace, target.HibernautName),
			}
		}
		return nil

	case workload.KindPyTorchJob, workload.KindJob, workload.KindStatefulSet:
		podRef, ok := workload.FindControllerOwnerRef(pod, target.WorkloadKind)
		if !ok || strings.TrimSpace(podRef.Name) != target.WorkloadName {
			return &unauthorizedRestoreSnapshotError{
				err: fmt.Errorf("unauthorized restore-from snapshot %q: Pod %s/%s lacks matching controller OwnerReference to %s %q",
					snap, pod.Namespace, pod.Name, target.WorkloadKind, target.WorkloadName),
			}
		}
		liveUID, foundLive, checkedLive, jsOwner, lErr := a.lookupLiveDirectRestoreOwner(ctx, target, podRef)
		if lErr != nil {
			return fmt.Errorf("lookup %s %s/%s for restore authorization: %w", target.WorkloadKind, target.Namespace, target.WorkloadName, lErr)
		}
		if foundLive {
			if liveUID != "" && liveUID != podRef.UID {
				return &unauthorizedRestoreSnapshotError{
					err: fmt.Errorf("unauthorized restore-from snapshot %q: Pod %s/%s controller %s %s UID %q does not match live UID %q",
						snap, pod.Namespace, pod.Name, target.WorkloadKind, target.WorkloadName, podRef.UID, liveUID),
				}
			}
			if target.WorkloadKind == workload.KindJob && jsOwner != "" {
				return &unauthorizedRestoreSnapshotError{
					err: fmt.Errorf("unauthorized restore-from snapshot %q: Job %s/%s belongs to JobSet %q rather than standalone Job",
						snap, target.Namespace, target.WorkloadName, jsOwner),
				}
			}
			effectiveUID := cmp.Or(liveUID, podRef.UID)
			for _, ref := range smOwnerRefs {
				if ref.UID != "" && effectiveUID != "" && ref.UID != effectiveUID {
					return &unauthorizedRestoreSnapshotError{
						err: fmt.Errorf("unauthorized restore-from snapshot %q: %s %s/%s UID %q does not match Hibernaut owner UID %q",
							snap, target.WorkloadKind, target.Namespace, target.WorkloadName, effectiveUID, ref.UID),
					}
				}
			}
			return nil
		}
		if checkedLive {
			return &unauthorizedRestoreSnapshotError{
				err: fmt.Errorf("unauthorized restore-from snapshot %q: %s %s/%s not found for Pod %s/%s controller OwnerReference %q",
					snap, target.WorkloadKind, target.Namespace, target.WorkloadName, pod.Namespace, pod.Name, podRef.UID),
			}
		}
		for _, ref := range smOwnerRefs {
			if ref.UID != "" && ref.UID != podRef.UID {
				return &unauthorizedRestoreSnapshotError{
					err: fmt.Errorf("unauthorized restore-from snapshot %q: %s %s/%s not found while Hibernaut %q is bound to owner UID %q (pod has %q)",
						snap, target.WorkloadKind, target.Namespace, target.WorkloadName, target.HibernautName, ref.UID, podRef.UID),
				}
			}
		}
		return nil

	case workload.KindPod:
		if len(pod.OwnerReferences) > 0 {
			if unsup, _, _, unsupReason := workload.DetectUnsupportedPodOwner(pod); unsup {
				return &unauthorizedRestoreSnapshotError{
					err: fmt.Errorf("unauthorized restore-from snapshot %q: %s", snap, unsupReason),
				}
			}
			for _, ref := range pod.OwnerReferences {
				switch ref.Kind {
				case workload.KindJob, workload.KindJobSet, workload.KindPyTorchJob, workload.KindStatefulSet,
					"ReplicaSet", "Deployment", "DaemonSet", "ReplicationController":
					if ref.Controller != nil && *ref.Controller {
						return &unauthorizedRestoreSnapshotError{
							err: fmt.Errorf("unauthorized restore-from snapshot %q: controller-owned Pod %s/%s (%s/%s) cannot restore as standalone workload-key Pod",
								snap, pod.Namespace, pod.Name, ref.Kind, ref.Name),
						}
					}
				}
			}
		}
		var smKey string
		if sm != nil && sm.Object != nil {
			smKey, _, _ = unstructured.NestedString(sm.Object, "spec", "logicalKey")
		}
		if strings.TrimSpace(smKey) != "" && strings.TrimSpace(smKey) != target.LogicalKey {
			return &unauthorizedRestoreSnapshotError{
				err: fmt.Errorf("unauthorized restore-from snapshot %q: Pod %s/%s logicalKey %q does not match Hibernaut %s spec.logicalKey %q",
					snap, pod.Namespace, pod.Name, target.LogicalKey, target.HibernautName, smKey),
			}
		}
		return nil

	default:
		return &unauthorizedRestoreSnapshotError{
			err: fmt.Errorf("unauthorized restore-from snapshot %q: unsupported workloadKind %q for Pod %s/%s",
				snap, target.WorkloadKind, pod.Namespace, pod.Name),
		}
	}
}

func (a *HibernautAgent) verifyAuthorizedRestoreSnapshot(ctx context.Context, pod *corev1.Pod, snapshotID string) error {
	snap := strings.TrimSpace(strings.TrimPrefix(strings.TrimSpace(snapshotID), pendingRestorePrefix))
	if snap == "" || pod == nil || a == nil || (a.dynClient == nil && a.clientset == nil) {
		return nil
	}
	if a.dynClient == nil {
		return &unauthorizedRestoreSnapshotError{
			err: fmt.Errorf("unauthorized restore-from snapshot %q on pod %s/%s: dynamic client unavailable", snap, pod.Namespace, pod.Name),
		}
	}
	if pod.Annotations != nil && pod.Annotations[workload.AnnotationDisownedOnPreemption] == "true" {
		return &unauthorizedRestoreSnapshotError{
			err: fmt.Errorf("unauthorized restore-from snapshot %q on disowned pod %s/%s", snap, pod.Namespace, pod.Name),
		}
	}
	// Require controller OwnerReference-backed workload resolution (never fall back to
	// untrusted hibernaut.gke.io/migration-name annotations on bare pods).
	target, ok := workload.ResolvePodTarget(pod)
	if !ok || target.HibernautName == "" {
		return &unauthorizedRestoreSnapshotError{
			err: fmt.Errorf("unauthorized restore-from snapshot %q on pod %s/%s without verified workload owner", snap, pod.Namespace, pod.Name),
		}
	}
	sm, err := a.dynClient.Resource(hibernautGVR).Namespace(pod.Namespace).Get(ctx, target.HibernautName, metav1.GetOptions{})
	if apierrors.IsNotFound(err) {
		_ = sleepAgentWithContext(ctx, 150*time.Millisecond)
		sm, err = a.dynClient.Resource(hibernautGVR).Namespace(pod.Namespace).Get(ctx, target.HibernautName, metav1.GetOptions{})
	}
	if err != nil {
		if apierrors.IsNotFound(err) {
			return &unauthorizedRestoreSnapshotError{
				err: fmt.Errorf("unauthorized restore-from snapshot %q: Hibernaut %s/%s does not exist", snap, pod.Namespace, target.HibernautName),
			}
		}
		return fmt.Errorf("lookup Hibernaut %s/%s for restore authorization: %w", pod.Namespace, target.HibernautName, err)
	}
	if ownerErr := a.verifyRestorePodOwnerChain(ctx, pod, target, sm, snap); ownerErr != nil {
		return ownerErr
	}
	smPhasePre, _, _ := unstructured.NestedString(sm.Object, "status", "phase")
	smActivePodPre, _, _ := unstructured.NestedString(sm.Object, "status", "activePod")
	smActivePodUIDPre, _, _ := unstructured.NestedString(sm.Object, "status", "activePodUID")
	smMsgPre, _, _ := unstructured.NestedString(sm.Object, "status", "message")
	smColdReasonPre, _, _ := unstructured.NestedString(sm.Object, "status", "lastColdRestartReason")
	smExhaustedPre, _, _ := unstructured.NestedString(sm.Object, "status", "exhaustedSnapshotID")
	smRestoreTargetPre, _, _ := unstructured.NestedString(sm.Object, "status", "restoreTargetSnapshotID")
	smLastSnapPre, _, _ := unstructured.NestedString(sm.Object, "status", "lastSnapshotID")
	smPrevSnapPre, _, _ := unstructured.NestedString(sm.Object, "status", "previousSnapshotID")
	smPhasePre = strings.TrimSpace(smPhasePre)
	smActivePodPre = strings.TrimSpace(smActivePodPre)
	smActivePodUIDPre = strings.TrimSpace(smActivePodUIDPre)
	smExhaustedPre = strings.TrimSpace(smExhaustedPre)
	smRestoreTargetPre = strings.TrimSpace(smRestoreTargetPre)
	smLastSnapPre = strings.TrimSpace(smLastSnapPre)
	smPrevSnapPre = strings.TrimSpace(smPrevSnapPre)
	snapExhausted := smExhaustedPre != "" &&
		(smExhaustedPre == snap ||
			(smRestoreTargetPre == "" && smPrevSnapPre != "" && snap == smPrevSnapPre && (smLastSnapPre == "" || smExhaustedPre == smLastSnapPre)))
	if smPhasePre == "Failed" || smPhasePre == "Completed" {
		return &unauthorizedRestoreSnapshotError{
			err: fmt.Errorf("Hibernaut %s/%s is already in terminal phase %s (%s)",
				pod.Namespace, target.HibernautName, smPhasePre, cmp.Or(strings.TrimSpace(smMsgPre), "terminal state")),
		}
	}
	if (smPhasePre == "Running (ColdRestart)" || smPhasePre == "Running" || smPhasePre == "Resumed") &&
		((smActivePodUIDPre != "" && smActivePodUIDPre != string(pod.UID)) ||
			(smActivePodPre != "" && smActivePodPre != pod.Name)) {
		return &unauthorizedRestoreSnapshotError{
			err: fmt.Errorf("Hibernaut %s/%s is already %s on activePod %s (uid=%s); refusing restore on superseded pod %s",
				pod.Namespace, target.HibernautName, smPhasePre, smActivePodPre, smActivePodUIDPre, pod.Name),
		}
	}
	if smPhasePre == "Migrating (ColdRestart)" || smPhasePre == "Running (ColdRestart)" || snapExhausted {
		if getFallbackPolicy(pod) == workload.FallbackFail {
			return &unauthorizedRestoreSnapshotError{
				err: fmt.Errorf("snapshot %q exhausted for Hibernaut %s/%s under fallbackPolicy=Fail", snap, pod.Namespace, target.HibernautName),
			}
		}
		return &expiredRestoreSnapshotError{
			err: errors.New(cmp.Or(
				strings.TrimSpace(smColdReasonPre),
				fmt.Sprintf("Hibernaut %s/%s is in %s; starting pod from step 0", pod.Namespace, target.HibernautName, cmp.Or(smPhasePre, "ColdRestart")),
			)),
			agentDetected: false,
		}
	}
	var allowedIDs []string
	matchedSnap := false
	for _, field := range []string{
		"lastSnapshotID",
		"previousSnapshotID",
		"restoreTargetSnapshotID",
		"inProgressSnapshotID",
		"activeRestoreSnapshotID",
	} {
		v, _, _ := unstructured.NestedString(sm.Object, "status", field)
		if trimmed := strings.TrimSpace(v); trimmed != "" {
			if trimmed == snap {
				matchedSnap = true
				break
			}
			allowedIDs = append(allowedIDs, trimmed)
		}
	}
	if matchedSnap {
		// Defense-in-depth: enforce maxSnapshotAge directly on the destination agent so a
		// snapshot that crossed maxSnapshotAge while the Pod was Pending or before the
		// controller's periodic expiry pass cleared Hibernaut.status is never restored.
		if maxAge := a.effectiveAgentMaxSnapshotAge(pod, sm); maxAge > 0 {
			snapBucket := ""
			if lastID, _, _ := unstructured.NestedString(sm.Object, "status", "lastSnapshotID"); strings.TrimSpace(lastID) == snap {
				snapBucket, _, _ = unstructured.NestedString(sm.Object, "status", "snapshotBucket")
			} else if prevID, _, _ := unstructured.NestedString(sm.Object, "status", "previousSnapshotID"); strings.TrimSpace(prevID) == snap {
				snapBucket, _, _ = unstructured.NestedString(sm.Object, "status", "previousSnapshotBucket")
			}
			containerName := "trainer"
			if len(pod.Spec.Containers) > 0 && pod.Spec.Containers[0].Name != "" {
				containerName = pod.Spec.Containers[0].Name
			}
			createdAt := a.resolveAgentSnapshotCreatedAt(ctx, pod, sm, snap, snapBucket, containerName)
			now := time.Now().UTC()
			if isAgentSnapshotExpiredByAge(createdAt, maxAge, now) {
				age := now.Sub(createdAt).Truncate(time.Second)
				reason := fmt.Sprintf("Snapshot %s expired (age %s exceeds maxSnapshotAge %s)", snap, age, maxAge)
				if getFallbackPolicy(pod) == workload.FallbackFail {
					failMsg := fmt.Sprintf("%s; fallbackPolicy=Fail preventing restore from step 0", reason)
					remainLast, _, _ := unstructured.NestedString(sm.Object, "status", "lastSnapshotID")
					remainLastBkt, _, _ := unstructured.NestedString(sm.Object, "status", "snapshotBucket")
					remainPrev, _, _ := unstructured.NestedString(sm.Object, "status", "previousSnapshotID")
					remainPrevBkt, _, _ := unstructured.NestedString(sm.Object, "status", "previousSnapshotBucket")
					remainLast = strings.TrimSpace(remainLast)
					remainLastBkt = strings.TrimSpace(remainLastBkt)
					remainPrev = strings.TrimSpace(remainPrev)
					remainPrevBkt = strings.TrimSpace(remainPrevBkt)
					updFields := map[string]interface{}{
						"phase":                   "Failed",
						"restoreTargetSnapshotID": "",
						"activeRestoreSnapshotID": "",
						"activeRestoreStartedAt":  "",
						"message":                 failMsg,
					}
					excluded := []string{snap}
					expiredRefs := []agentExpiredSnapshotRef{{id: snap, bucket: snapBucket}}
					if remainLast == snap {
						remainLast = ""
						remainLastBkt = ""
						updFields["lastSnapshotID"] = ""
						updFields["snapshotBucket"] = ""
						updFields["lastSnapshotCreatedAt"] = ""
					}
					if remainPrev == snap {
						remainPrev = ""
						remainPrevBkt = ""
						updFields["previousSnapshotID"] = ""
						updFields["previousSnapshotBucket"] = ""
						updFields["previousSnapshotCreatedAt"] = ""
					}
					if remainLast == "" && remainPrev != "" {
						prevCreated := a.resolveAgentSnapshotCreatedAt(ctx, pod, sm, remainPrev, remainPrevBkt, containerName)
						if isAgentSnapshotExpiredByAge(prevCreated, maxAge, now) {
							excluded = append(excluded, remainPrev)
							expiredRefs = append(expiredRefs, agentExpiredSnapshotRef{id: remainPrev, bucket: remainPrevBkt})
							remainPrev = ""
							remainPrevBkt = ""
							updFields["previousSnapshotID"] = ""
							updFields["previousSnapshotBucket"] = ""
							updFields["previousSnapshotCreatedAt"] = ""
						}
					}
					updatedSM := a.updateHibernaut(ctx, pod, updFields, false)
					events.Emit(ctx, a.clientset, "hibernaut-agent", a.effectiveNodeName(), corev1.EventTypeWarning, events.ReasonSnapshotExpired, failMsg,
						a.eventRefsForPod(ctx, pod, updatedSM)...)
					a.persistWorkloadStateExcludingSnapshots(ctx, pod, updatedSM, containerName, remainLast, remainLastBkt, remainPrev, remainPrevBkt, "Failed", excluded...)
					a.enqueueExpiredSnapshotsDeleteAsync(pod, expiredRefs)
					return &unauthorizedRestoreSnapshotError{
						err: errors.New(failMsg),
					}
				}
				return &expiredRestoreSnapshotError{
					err:           fmt.Errorf("%s; fallbackPolicy=ColdRestart triggering restart from step 0", reason),
					agentDetected: true,
					expiredSnapID: snap,
				}
			}
		}
		return nil
	}
	phase, _, _ := unstructured.NestedString(sm.Object, "status", "phase")
	statusMsg, _, _ := unstructured.NestedString(sm.Object, "status", "message")
	lastColdReason, _, _ := unstructured.NestedString(sm.Object, "status", "lastColdRestartReason")
	expiredSnap := ""
	if smAnns := sm.GetAnnotations(); smAnns != nil {
		expiredSnap = strings.TrimSpace(smAnns[annExpiredSnapshotID])
	}
	if expiredAnnotationMatchesSnapshot(expiredSnap, snap) {
		if strings.TrimSpace(phase) != "Failed" && getFallbackPolicy(pod) != workload.FallbackFail {
			reason := cmp.Or(
				strings.TrimSpace(lastColdReason),
				fmt.Sprintf("snapshot %q expired before restore (maxSnapshotAge) for Hibernaut %s/%s; triggering ColdRestart from step 0",
					snap, pod.Namespace, target.HibernautName),
			)
			return &expiredRestoreSnapshotError{
				err: errors.New(reason),
			}
		}
		if strings.TrimSpace(phase) == "Failed" && strings.Contains(statusMsg, "exceeds maxSnapshotAge") {
			return &unauthorizedRestoreSnapshotError{
				err: errors.New(strings.TrimSpace(statusMsg)),
			}
		}
	}
	if len(allowedIDs) > 0 {
		return &unauthorizedRestoreSnapshotError{
			err: fmt.Errorf("unauthorized restore-from snapshot %q for Hibernaut %s/%s (expected one of %v)",
				snap, pod.Namespace, target.HibernautName, allowedIDs),
		}
	}
	if strings.TrimSpace(phase) == "Failed" && strings.Contains(statusMsg, snap) && strings.Contains(statusMsg, "exceeds maxSnapshotAge") {
		return &unauthorizedRestoreSnapshotError{
			err: errors.New(strings.TrimSpace(statusMsg)),
		}
	}
	return &unauthorizedRestoreSnapshotError{
		err: fmt.Errorf("unauthorized restore-from snapshot %q for Hibernaut %s/%s with no recorded checkpoints",
			snap, pod.Namespace, target.HibernautName),
	}
}

func (a *HibernautAgent) selectUploadBucket(pod *corev1.Pod) string {
	if a.gcsClient == nil {
		return ""
	}
	local := strings.TrimSpace(a.localBucket)
	if local != "" && parseBoolOption(pod, annUseLocalBucket, "HIBERNAUT_USE_LOCAL_BUCKET", true) {
		return local
	}
	return a.gcsClient.Bucket
}

// storageLabelForClient names the snapshot object store ("S3" or "GCS") configured on gcs for
// Hibernaut status messages and Events.
func storageLabelForClient(gcs *gcsstore.Client) string {
	if gcs.IsS3() {
		return "S3"
	}
	return "GCS"
}

func (a *HibernautAgent) clientForPodAndBucket(pod *corev1.Pod, bucket string) *gcsstore.Client {
	if a.gcsClient == nil {
		return nil
	}
	bucket = a.sanitizeAllowedBucket(bucket)
	liveTail := a.gcsClient.LiveTailEnabled
	podNS := ""
	if pod != nil {
		podNS = pod.Namespace
		if pod.Annotations != nil {
			if v, ok := parseBoolString(pod.Annotations[annLiveChunkTailing]); ok {
				liveTail = v
			}
		}
	}
	c := a.gcsClient.WithOptions(bucket, liveTail).WithNamespace(podNS)
	if hmacKey, prevKey, reqSig := a.getManifestHMACKeysConfigForPod(context.Background(), pod); len(hmacKey) > 0 || len(prevKey) > 0 || reqSig {
		c.SetManifestHMACKeys(hmacKey, prevKey, reqSig)
	}
	return c
}

func downloadKey(contentUID, containerName string) string {
	if strings.TrimSpace(containerName) == "" {
		containerName = "trainer"
	}
	return strings.TrimSpace(contentUID) + "/" + strings.TrimSpace(containerName)
}

func (a *HibernautAgent) cancelSharedDownload(contentUID, containerName string) {
	key := downloadKey(contentUID, containerName)
	a.dlMu.Lock()
	entry := a.inflightDownloads[key]
	a.dlMu.Unlock()
	if entry != nil && entry.cancel != nil {
		entry.cancel()
	}
}

func (a *HibernautAgent) popPrestagedInfo(contentUID, containerName string) (prestagedDownloadInfo, bool) {
	key := downloadKey(contentUID, containerName)
	a.dlMu.Lock()
	defer a.dlMu.Unlock()
	if a.prestagedStats == nil {
		return prestagedDownloadInfo{}, false
	}
	info, ok := a.prestagedStats[key]
	delete(a.prestagedStats, key)
	return info, ok
}

func (a *HibernautAgent) downloadSnapshotShared(ctx context.Context, pod *corev1.Pod, preferredBucket, contentUID, containerName string) (gcsstore.TransferStats, string, bool, error) {
	if a.gcsClient == nil {
		return gcsstore.TransferStats{}, "", false, nil
	}
	dlTimeout := a.computeRestoreDownloadTimeout(ctx, pod, preferredBucket, contentUID, containerName)
	key := downloadKey(contentUID, containerName)
	a.dlMu.Lock()
	if a.inflightDownloads == nil {
		a.inflightDownloads = make(map[string]*sharedDownload)
	}
	if existing, ok := a.inflightDownloads[key]; ok && existing != nil {
		a.dlMu.Unlock()
		select {
		case <-existing.done:
			return existing.stats, existing.usedBucket, true, existing.err
		case <-ctx.Done():
			return gcsstore.TransferStats{}, "", true, ctx.Err()
		}
	}
	dlCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), dlTimeout)
	entry := &sharedDownload{
		done:   make(chan struct{}),
		cancel: cancel,
	}
	a.inflightDownloads[key] = entry
	a.dlMu.Unlock()

	stopParentWatch := context.AfterFunc(ctx, func() {
		cancel()
	})
	defer func() {
		stopParentWatch()
		cancel()
		a.dlMu.Lock()
		delete(a.inflightDownloads, key)
		close(entry.done)
		a.dlMu.Unlock()
	}()

	primaryClient := a.clientForPodAndBucket(pod, preferredBucket)
	stats, err := primaryClient.DownloadSnapshot(dlCtx, a.cfg.Storage.BasePath, contentUID, containerName, a.log)
	usedBucket := primaryClient.Bucket
	if err != nil && dlCtx.Err() == nil && primaryClient.Bucket != a.gcsClient.Bucket {
		fallbackClient := a.clientForPodAndBucket(pod, a.gcsClient.Bucket)
		if fbStats, fbErr := fallbackClient.DownloadSnapshot(dlCtx, a.cfg.Storage.BasePath, contentUID, containerName, a.log); fbErr == nil {
			stats = fbStats
			usedBucket = fallbackClient.Bucket
			err = nil
		}
	}
	entry.stats = stats
	entry.usedBucket = usedBucket
	entry.err = err
	return stats, usedBucket, false, err
}

func (a *HibernautAgent) trackActiveCaptureSnapshot(snapID string, delta int) {
	snapID = strings.TrimSpace(snapID)
	if snapID == "" {
		return
	}
	a.mu.Lock()
	defer a.mu.Unlock()
	if a.activeCaptureSnapshots == nil {
		a.activeCaptureSnapshots = make(map[string]int)
	}
	a.activeCaptureSnapshots[snapID] += delta
	if a.activeCaptureSnapshots[snapID] <= 0 {
		delete(a.activeCaptureSnapshots, snapID)
	}
}

func (a *HibernautAgent) trackActiveRestoreSnapshot(snapID string, delta int) {
	snapID = strings.TrimSpace(snapID)
	if snapID == "" {
		return
	}
	a.mu.Lock()
	defer a.mu.Unlock()
	if a.activeRestoreSnapshots == nil {
		a.activeRestoreSnapshots = make(map[string]int)
	}
	a.activeRestoreSnapshots[snapID] += delta
	if a.activeRestoreSnapshots[snapID] <= 0 {
		delete(a.activeRestoreSnapshots, snapID)
	}
}

func (a *HibernautAgent) hasBackgroundStagingHeadroom(pod *corev1.Pod, contentUID string) bool {
	if a == nil || a.gcsClient == nil || a.cfg == nil {
		return false
	}
	minBytes := max(a.gcsClient.ChunkSize, int64(gcsstore.DefaultChunkSize))
	err := gcsstore.CheckStagingHeadroom(a.cfg.Storage.BasePath, a.gcsClient.ProcMeminfoPath, minBytes, true)
	logKey := strings.TrimSpace(contentUID)
	if pod != nil && string(pod.UID) != "" {
		logKey = string(pod.UID) + "/" + logKey
	}
	if err == nil {
		a.mu.Lock()
		if a.loggedTightHeadroom != nil {
			delete(a.loggedTightHeadroom, logKey)
		}
		a.mu.Unlock()
		return true
	}
	a.mu.Lock()
	if a.loggedTightHeadroom == nil {
		a.loggedTightHeadroom = make(map[string]bool)
	}
	alreadyLogged := a.loggedTightHeadroom[logKey]
	if !alreadyLogged {
		a.loggedTightHeadroom[logKey] = true
	}
	a.mu.Unlock()
	if !alreadyLogged {
		podName := ""
		if pod != nil {
			podName = pod.Name
		}
		a.log.Info("Skipping background snapshot pre-staging due to tight tmpfs or host memory headroom; foreground restore will evaluate headroom directly",
			"pod", podName,
			"contentUID", contentUID,
			"reason", err.Error(),
		)
	}
	return false
}

type hostNVIDIAInventory struct {
	hasGPUInventory      bool
	hasNVSwitchInventory bool
	devices              []compat.GPUDevice
	driverVersion        string
	nvswitchCount        int
}

func mapGKEAcceleratorToProductName(accel string) string {
	switch strings.ToLower(strings.TrimSpace(accel)) {
	case "nvidia-a100-80gb":
		return "NVIDIA A100-SXM4-80GB"
	case "nvidia-tesla-a100":
		return "NVIDIA A100-PCIE-40GB"
	case "nvidia-l4":
		return "NVIDIA L4"
	case "nvidia-h100-80gb":
		return "NVIDIA H100 80GB HBM3"
	case "nvidia-h100-mega-80gb":
		return "NVIDIA H100 80GB HBM3"
	case "nvidia-h200-141gb":
		return "NVIDIA H200"
	case "nvidia-b200":
		return "NVIDIA B200"
	case "nvidia-rtx-pro-6000":
		return "NVIDIA RTX PRO 6000"
	case "nvidia-tesla-t4":
		// NVML reports the T4 product name without the "NVIDIA" prefix.
		return "Tesla T4"
	default:
		return ""
	}
}

func mapProductNameToGKEAccelerator(product string) string {
	upper := strings.ToUpper(strings.TrimSpace(product))
	if idx := strings.LastIndex(upper, " X"); idx > 0 {
		if _, err := strconv.Atoi(strings.TrimSpace(upper[idx+2:])); err == nil {
			upper = strings.TrimSpace(upper[:idx])
		}
	}
	switch {
	case strings.Contains(upper, "A100") && strings.Contains(upper, "80GB"):
		return "nvidia-a100-80gb"
	case strings.Contains(upper, "A100"):
		return "nvidia-tesla-a100"
	case upper == "NVIDIA L4" || strings.HasSuffix(upper, " L4"):
		return "nvidia-l4"
	case upper == "TESLA T4" || strings.HasSuffix(upper, " T4"):
		// Whole-token match only: "Tesla P4", "NVIDIA T400", and "A100-SXM4" must not map to T4.
		return "nvidia-tesla-t4"
	case strings.Contains(upper, "RTX PRO 6000"):
		return "nvidia-rtx-pro-6000"
	case strings.Contains(upper, "H100"):
		return "nvidia-h100-80gb"
	case strings.Contains(upper, "H200"):
		return "nvidia-h200-141gb"
	case strings.Contains(upper, "B200") && !strings.Contains(upper, "GB200"):
		return "nvidia-b200"
	default:
		return ""
	}
}

func inferTargetAcceleratorFromIncompatibleError(err error) string {
	if err == nil {
		return ""
	}
	var incompatErr *compat.IncompatibleError
	if errors.As(err, &incompatErr) {
		for _, m := range incompatErr.Mismatches {
			if m.Check != compat.CheckGPUModel {
				continue
			}
			firstModel, _, _ := strings.Cut(strings.TrimSpace(m.Source), ",")
			firstModel = strings.TrimSpace(firstModel)
			if mapped := mapProductNameToGKEAccelerator(firstModel); mapped != "" {
				return mapped
			}
			if idx := strings.LastIndex(strings.ToLower(firstModel), " x"); idx > 0 {
				if _, pErr := strconv.Atoi(strings.TrimSpace(firstModel[idx+2:])); pErr == nil {
					firstModel = strings.TrimSpace(firstModel[:idx])
				}
			}
			if firstModel != "" {
				return firstModel
			}
		}
	}
	return ""
}

func isKnownNVIDIAGPUProductName(model string) bool {
	m := strings.ToUpper(strings.TrimSpace(model))
	if m == "" {
		return false
	}
	for _, known := range []string{"A100", "L4", "H100", "H200", "B200", "GB200", "V100", "T4", "L40", "A10", "RTX PRO 6000", "RTX PRO"} {
		if strings.Contains(m, known) {
			return true
		}
	}
	return false
}

func (a *HibernautAgent) emitUnrecognizedAcceleratorWarningOnce(ctx context.Context, pod *corev1.Pod, sm *unstructured.Unstructured, dedupKey, message string) {
	if a == nil || a.clientset == nil || strings.TrimSpace(dedupKey) == "" || strings.TrimSpace(message) == "" {
		return
	}
	now := time.Now()
	a.mu.Lock()
	if a.loggedUnrecognizedAccels == nil {
		a.loggedUnrecognizedAccels = make(map[string]time.Time)
	}
	if len(a.loggedUnrecognizedAccels) > 256 {
		clear(a.loggedUnrecognizedAccels)
	}
	if last, seen := a.loggedUnrecognizedAccels[dedupKey]; seen && now.Sub(last) < time.Hour {
		a.mu.Unlock()
		return
	}
	a.loggedUnrecognizedAccels[dedupKey] = now
	a.mu.Unlock()

	baseCtx := ctx
	if baseCtx == nil {
		baseCtx = context.Background()
	}
	evCtx, cancel := context.WithTimeout(context.WithoutCancel(baseCtx), 3*time.Second)
	defer cancel()

	var refs []events.ObjectRef
	if pod != nil {
		refs = append(refs, a.eventRefsForPod(evCtx, pod, sm)...)
	}
	if nodeName := a.effectiveNodeName(); nodeName != "" {
		refs = append(refs, events.RefFromNode(nodeName))
	}
	if len(refs) == 0 {
		return
	}
	events.Emit(evCtx, a.clientset, "hibernaut-agent", a.effectiveNodeName(), corev1.EventTypeWarning, reasonUnrecognizedAccelerator, message, refs...)
}

func (a *HibernautAgent) getLocalCuInterposeHashes() (map[string]string, string, bool) {
	dir := strings.TrimSpace(agentCuInterposeBundleDir)
	if dir == "" {
		return nil, "", false
	}
	var statParts []string
	for _, libName := range types.CuInterposeLibraries {
		st, err := os.Stat(filepath.Join(dir, libName))
		if err != nil || !st.Mode().IsRegular() {
			return nil, "", false
		}
		statParts = append(statParts, fmt.Sprintf("%s:%d:%d", libName, st.Size(), st.ModTime().UnixNano()))
	}
	statSig := dir + "|" + strings.Join(statParts, "|")

	if a != nil {
		a.cuInterposeHashMu.Lock()
		if a.cachedCuInterposeSig == statSig && len(a.cachedCuInterposeHashes) == len(types.CuInterposeLibraries) {
			cp := make(map[string]string, len(a.cachedCuInterposeHashes))
			for k, v := range a.cachedCuInterposeHashes {
				cp[k] = v
			}
			a.cuInterposeHashMu.Unlock()
			fp := cp[types.CuInterposeFrontend] + ":" + cp[types.CuInterposeCore]
			return cp, fp, true
		}
		a.cuInterposeHashMu.Unlock()
	}

	hashes, ok, err := executor.HashCuInterposeBundleDir(dir)
	if err != nil || !ok || len(hashes) == 0 {
		return nil, "", false
	}
	fp := hashes[types.CuInterposeFrontend] + ":" + hashes[types.CuInterposeCore]
	if a != nil {
		a.cuInterposeHashMu.Lock()
		a.cachedCuInterposeDir = dir
		a.cachedCuInterposeSig = statSig
		a.cachedCuInterposeHashes = make(map[string]string, len(hashes))
		for k, v := range hashes {
			a.cachedCuInterposeHashes[k] = v
		}
		a.cuInterposeHashMu.Unlock()
	}
	return hashes, fp, true
}

func isCuInterposeIncompatibleError(err error) bool {
	if err == nil {
		return false
	}
	var incompatErr *compat.IncompatibleError
	if errors.As(err, &incompatErr) {
		for _, m := range incompatErr.Mismatches {
			if m.Check == executor.CheckCuInterposeSHA256 || strings.Contains(strings.ToLower(string(m.Check)), "cuinterpose") {
				return true
			}
		}
	}
	return strings.Contains(strings.ToLower(err.Error()), "cuinterpose-sha256")
}

func (a *HibernautAgent) inspectRunningPodCuInterposeVersionSkew(ctx context.Context, pod *corev1.Pod, containerName string) {
	if a == nil || pod == nil || a.clientset == nil || !isCuInterposeEnabled(pod) || !isHibernautManagedPod(pod) {
		return
	}
	localHashes, localFP, ok := a.getLocalCuInterposeHashes()
	if !ok || localFP == "" {
		return
	}
	podKey := cmp.Or(strings.TrimSpace(string(pod.UID)), pod.Namespace+"/"+pod.Name)
	a.mu.Lock()
	if a.warnedCuInterposeSkew == nil {
		a.warnedCuInterposeSkew = make(map[string]string)
	}
	if len(a.warnedCuInterposeSkew) > 512 {
		clear(a.warnedCuInterposeSkew)
	}
	prevState := a.warnedCuInterposeSkew[podKey]
	a.mu.Unlock()
	if strings.HasPrefix(prevState, "warned:") || prevState == "ok:"+localFP {
		return
	}

	var hostPID int
	if resolvePodHostPIDForSkewFn != nil {
		hostPID = resolvePodHostPIDForSkewFn(ctx, a, pod, containerName)
	} else if a.rt != nil {
		cid := ""
		for _, cs := range pod.Status.ContainerStatuses {
			if cs.Name == containerName {
				cid = snapshotruntime.StripCRIScheme(cs.ContainerID)
				break
			}
		}
		if cid == "" {
			cid, _ = resolvePodContainerID(ctx, a.rt, pod, containerName)
		}
		if cid != "" {
			hostPID, _, _ = a.rt.ResolveContainer(ctx, cid)
		}
	}
	if hostPID <= 0 {
		return
	}

	insp, err := cuda.InspectDeliveredCuInterposeBundle(agentProcRootPath, hostPID)
	if err != nil || insp == nil {
		return
	}
	podManifest := insp.Manifest(nil, nil)
	if podManifest == nil || len(podManifest.Libraries) == 0 {
		return
	}

	var skewed []string
	for _, libName := range types.CuInterposeLibraries {
		podSHA := strings.ToLower(strings.TrimSpace(podManifest.Libraries[libName].SHA256))
		localSHA := strings.ToLower(strings.TrimSpace(localHashes[libName]))
		if podSHA != "" && localSHA != "" && podSHA != localSHA {
			shortPod := podSHA
			if len(shortPod) > 12 {
				shortPod = shortPod[:12]
			}
			shortLocal := localSHA
			if len(shortLocal) > 12 {
				shortLocal = shortLocal[:12]
			}
			skewed = append(skewed, fmt.Sprintf("%s (running=%s vs agent=%s)", libName, shortPod, shortLocal))
		}
	}

	a.mu.Lock()
	if a.warnedCuInterposeSkew == nil {
		a.warnedCuInterposeSkew = make(map[string]string)
	}
	if len(skewed) == 0 {
		a.warnedCuInterposeSkew[podKey] = "ok:" + localFP
		a.mu.Unlock()
		return
	}
	if strings.HasPrefix(a.warnedCuInterposeSkew[podKey], "warned:") {
		a.mu.Unlock()
		return
	}
	a.warnedCuInterposeSkew[podKey] = "warned:" + localFP
	a.mu.Unlock()

	msg := fmt.Sprintf(
		"In-place hibernaut-agent upgrade changed CuInterpose libraries relative to running GPU pod %s/%s (%s); next preemption of this pod will recover via a one-time ColdRestartFallback",
		pod.Namespace, pod.Name, strings.Join(skewed, ", "),
	)
	a.log.Info("Detected CuInterpose version skew on running GPU pod after agent upgrade",
		"pod", pod.Name,
		"namespace", pod.Namespace,
		"skew", strings.Join(skewed, ", "),
	)
	evCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), 3*time.Second)
	defer cancel()
	events.Emit(evCtx, a.clientset, "hibernaut-agent", a.effectiveNodeName(), corev1.EventTypeWarning, reasonCuInterposeVersionSkew, msg,
		a.eventRefsForPod(evCtx, pod, nil)...)
}

func (a *HibernautAgent) getNode(ctx context.Context) (*corev1.Node, error) {
	if a == nil || a.clientset == nil {
		return nil, nil
	}
	nodeName := a.effectiveNodeName()
	if nodeName == "" {
		return nil, nil
	}
	a.nodeCacheMu.Lock()
	if a.cachedNode != nil && a.cachedNode.Name == nodeName && time.Since(a.cachedNodeAt) < 30*time.Second {
		cached := a.cachedNode.DeepCopy()
		a.nodeCacheMu.Unlock()
		return cached, nil
	}
	a.nodeCacheMu.Unlock()

	gCtx := ctx
	var cancel context.CancelFunc
	if gCtx == nil {
		gCtx, cancel = context.WithTimeout(context.Background(), 3*time.Second)
		defer cancel()
	}
	node, err := a.clientset.CoreV1().Nodes().Get(gCtx, nodeName, metav1.GetOptions{})
	if err != nil || node == nil {
		return nil, err
	}
	a.nodeCacheMu.Lock()
	a.cachedNode = node.DeepCopy()
	a.cachedNodeAt = time.Now()
	a.nodeCacheMu.Unlock()
	return node, nil
}

func (a *HibernautAgent) currentNodeGKEAccelerator(ctx context.Context) string {
	node, err := a.getNode(ctx)
	if err != nil || node == nil || len(node.Labels) == 0 {
		return ""
	}
	return strings.TrimSpace(node.Labels["cloud.google.com/gke-accelerator"])
}

func (a *HibernautAgent) probeHostNVIDIAInventory(ctx context.Context) hostNVIDIAInventory {
	var inv hostNVIDIAInventory
	procRoot := strings.TrimSpace(agentProcRootPath)
	if procRoot != "" {
		nvidiaDir := filepath.Join(procRoot, "driver/nvidia")
		if st, err := os.Stat(nvidiaDir); err == nil && st.IsDir() {
			inv.hasGPUInventory = true
			inv.hasNVSwitchInventory = true
			if verBytes, vErr := os.ReadFile(filepath.Join(nvidiaDir, "version")); vErr == nil {
				if ver, _, ok := parseNVIDIADriverMajorVersion(string(verBytes)); ok {
					inv.driverVersion = ver
				}
			}
			if matches, gErr := filepath.Glob(filepath.Join(nvidiaDir, "gpus/*/information")); gErr == nil {
				slices.Sort(matches)
				for idx, infoPath := range matches {
					raw, rErr := os.ReadFile(infoPath)
					if rErr != nil {
						continue
					}
					var model, uuid string
					for _, line := range strings.Split(string(raw), "\n") {
						k, v, hasSep := strings.Cut(line, ":")
						if !hasSep {
							continue
						}
						switch strings.TrimSpace(k) {
						case "Model":
							model = strings.TrimSpace(v)
						case "GPU UUID":
							uuid = strings.TrimSpace(v)
						}
					}
					if uuid == "" {
						uuid = fmt.Sprintf("GPU-HOST-%d", idx)
					}
					inv.devices = append(inv.devices, compat.GPUDevice{
						UUID:        uuid,
						ProductName: model,
					})
				}
			}
			if swMatches, swErr := filepath.Glob(filepath.Join(procRoot, "driver/nvidia-nvswitch/devices/*")); swErr == nil && len(swMatches) > 0 {
				inv.nvswitchCount = len(swMatches)
			} else if devMatches, devErr := filepath.Glob(filepath.Join(procRoot, "1/root/dev/nvidia-nvswitch*")); devErr == nil && len(devMatches) > 0 {
				inv.nvswitchCount = len(devMatches)
			}
			return inv
		}
	}

	node, _ := a.getNode(ctx)
	if node != nil {
		const gpuRes = corev1.ResourceName("nvidia.com/gpu")
		var count int64
		if q, ok := node.Status.Allocatable[gpuRes]; ok && q.Value() > 0 {
			count = q.Value()
		} else if q, ok := node.Status.Capacity[gpuRes]; ok && q.Value() > 0 {
			count = q.Value()
		}
		rawAccel := strings.TrimSpace(node.Labels["cloud.google.com/gke-accelerator"])
		mappedProd := mapGKEAcceleratorToProductName(rawAccel)
		if rawAccel != "" && mappedProd == "" {
			a.emitUnrecognizedAcceleratorWarningOnce(ctx, nil, nil, "node-label|"+node.Name+"|"+rawAccel,
				fmt.Sprintf("Node %s carries unrecognized cloud.google.com/gke-accelerator label %q; GPU model preflight will rely on NVML/procfs or nvidia.com/gpu.product", node.Name, rawAccel))
		}
		prod := strings.TrimSpace(node.Labels["nvidia.com/gpu.product"])
		if prod == "" {
			prod = mappedProd
		}
		if count > 0 || prod != "" {
			inv.hasGPUInventory = true
			if count <= 0 && prod != "" {
				count = 1
			}
			for i := int64(0); i < count; i++ {
				inv.devices = append(inv.devices, compat.GPUDevice{
					UUID:        fmt.Sprintf("GPU-NODE-%d", i),
					ProductName: prod,
				})
			}
			machineType := strings.ToLower(strings.TrimSpace(cmp.Or(
				node.Labels["node.kubernetes.io/instance-type"],
				node.Labels["cloud.google.com/gke-Machine-Type"],
			)))
			if machineType != "" {
				inv.hasNVSwitchInventory = true
				if strings.HasPrefix(machineType, "a2-ultragpu-") ||
					strings.HasPrefix(machineType, "a3-highgpu-8g") ||
					strings.HasPrefix(machineType, "a3-megagpu-") ||
					strings.HasPrefix(machineType, "a3-ultragpu-") ||
					strings.HasPrefix(machineType, "a4-highgpu-") {
					inv.nvswitchCount = 6
				}
			}
		}
	}
	return inv
}

func manifestRequiresNVSwitch(manifest *types.CheckpointManifest) (int, string) {
	if manifest == nil {
		return 0, ""
	}
	seen := make(map[string]bool)
	recordIfNVSwitch := func(p string) {
		clean := strings.TrimSpace(p)
		if strings.Contains(strings.ToLower(clean), "nvidia-nvswitch") {
			seen[clean] = true
		}
	}
	for _, p := range manifest.Overlay.BindMountDests {
		recordIfNVSwitch(p)
	}
	for _, p := range manifest.Overlay.ExternalPaths {
		recordIfNVSwitch(p)
	}
	for _, p := range manifest.CRIUDump.External {
		recordIfNVSwitch(p)
	}
	for k, v := range manifest.CRIUDump.ExtMnt {
		recordIfNVSwitch(k)
		recordIfNVSwitch(v)
	}
	for _, p := range manifest.CUDA.DevicePaths {
		recordIfNVSwitch(p)
	}
	if len(seen) == 0 {
		return 0, ""
	}
	paths := make([]string, 0, len(seen))
	for p := range seen {
		paths = append(paths, p)
	}
	slices.Sort(paths)
	return len(paths), strings.Join(paths, ",")
}

func summarizeGPUModelsForCompat(devices []compat.GPUDevice) (string, map[string]int, bool) {
	if len(devices) == 0 {
		return "", nil, false
	}
	counts := make(map[string]int, len(devices))
	for _, d := range devices {
		name := strings.TrimSpace(d.ProductName)
		if name == "" {
			return "", nil, false
		}
		counts[name]++
	}
	names := make([]string, 0, len(counts))
	for name := range counts {
		names = append(names, name)
	}
	slices.Sort(names)
	parts := make([]string, len(names))
	for i, name := range names {
		parts[i] = fmt.Sprintf("%s x%d", name, counts[name])
	}
	return strings.Join(parts, ", "), counts, true
}

func isGPUModelOrNVSwitchIncompatibleError(err error) bool {
	if err == nil {
		return false
	}
	var incompatErr *compat.IncompatibleError
	if errors.As(err, &incompatErr) {
		for _, m := range incompatErr.Mismatches {
			chk := strings.ToLower(strings.TrimSpace(string(m.Check)))
			if m.Check == compat.CheckGPUModel || chk == "nvswitch" ||
				(m.Check == compat.CheckMount && strings.Contains(strings.ToLower(m.Source), "nvidia-nvswitch")) {
				return true
			}
		}
	}
	msg := strings.ToLower(err.Error())
	return strings.Contains(msg, "gpu-model") || strings.Contains(msg, "gpu model") || strings.Contains(msg, "nvswitch")
}

// preflightRemoteManifestCompatibility fetches and HMAC-verifies only the ~4 KiB
// manifest.yaml from GCS and validates host-level CPU arch/features, kernel, total RAM,
// GPU model/count, NVSwitch topology, and NVIDIA driver compatibility BEFORE any 64 MiB
// chunks are downloaded by Step 2d pre-staging, LiveTail, or restorePodOnce.
func (a *HibernautAgent) preflightRemoteManifestCompatibility(ctx context.Context, gcsClient *gcsstore.Client, snapshotID string) error {
	return a.preflightRemoteManifestCompatibilityForPod(ctx, nil, gcsClient, snapshotID, "trainer")
}

func (a *HibernautAgent) preflightRemoteManifestCompatibilityForPod(ctx context.Context, pod *corev1.Pod, gcsClient *gcsstore.Client, snapshotID, containerName string) error {
	snapshotID = strings.TrimSpace(snapshotID)
	if gcsClient == nil || snapshotID == "" {
		return nil
	}
	if a != nil && a.cfg != nil && a.cfg.Restore.SkipCompatCheck {
		return nil
	}
	if strings.TrimSpace(containerName) == "" {
		containerName = "trainer"
	}

	pCtx := ctx
	var cancel context.CancelFunc
	if pCtx == nil {
		pCtx, cancel = context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
	} else {
		pCtx, cancel = context.WithTimeout(pCtx, 5*time.Second)
		defer cancel()
	}

	manifestBytes, mErr := gcsClient.DownloadManifestBytes(pCtx, snapshotID, containerName)
	if mErr != nil && errors.Is(mErr, gcsstore.ErrManifestNotFound) && a != nil && a.gcsClient != nil && gcsClient.Bucket != a.gcsClient.Bucket {
		manifestBytes, mErr = a.clientForPodAndBucket(pod, a.gcsClient.Bucket).DownloadManifestBytes(pCtx, snapshotID, containerName)
	}
	if mErr != nil {
		return mErr
	}
	parsedManifest, pErr := types.ParseManifest(manifestBytes)
	if pErr != nil {
		return fmt.Errorf("parse remote checkpoint manifest %s: %w", snapshotID, pErr)
	}

	sourceEnv := parsedManifest.CompatEnvironment()
	var hostKernel string
	if a != nil && a.cfg != nil {
		hostKernel = a.cfg.HostKernelVersion
	}
	var targetMemLimit string
	if hostMemTotal, ok := readHostMemTotalBytes(); ok && hostMemTotal > 0 {
		targetMemLimit = strconv.FormatInt(hostMemTotal, 10)
	}
	var hostCPUFeatures []string
	if readHostCPUFeaturesFn != nil {
		hostCPUFeatures = readHostCPUFeaturesFn()
	}
	hostArch := runtime.GOARCH
	if hostCPUArchFn != nil {
		if arch := strings.TrimSpace(hostCPUArchFn()); arch != "" {
			hostArch = arch
		}
	}

	preflightTarget := compat.Environment{
		CPUArch:       hostArch,
		CPUFeatures:   hostCPUFeatures,
		KernelVersion: hostKernel,
		MemoryLimit:   targetMemLimit,
	}
	mismatches := compat.Compare(compat.GatePreflight, sourceEnv, preflightTarget)

	if parsedManifest.CuInterpose != nil {
		if localHashes, _, ok := a.getLocalCuInterposeHashes(); ok {
			mismatches = append(mismatches, executor.CompareCuInterposeManifestHashes(parsedManifest, localHashes)...)
		}
	}

	if !parsedManifest.CUDA.IsEmpty() || len(sourceEnv.GPUDevices) > 0 {
		for _, srcDev := range sourceEnv.GPUDevices {
			if mName := strings.TrimSpace(srcDev.ProductName); mName != "" && !isKnownNVIDIAGPUProductName(mName) {
				podKey := ""
				if pod != nil {
					podKey = pod.Namespace + "/" + pod.Name
				}
				a.emitUnrecognizedAcceleratorWarningOnce(pCtx, pod, nil, "manifest-model|"+podKey+"|"+mName,
					fmt.Sprintf("Checkpoint manifest %s records unrecognized GPU model %q during preflight compatibility evaluation", snapshotID, mName))
			}
		}
		inv := a.probeHostNVIDIAInventory(pCtx)
		srcCount := len(sourceEnv.GPUDevices)
		if srcCount == 0 {
			srcCount = len(parsedManifest.CUDA.SourceGPUUUIDs)
		}
		if pod != nil {
			if podGPUs := int(workload.PodGPUCount(pod)); podGPUs > 0 && srcCount > 0 && podGPUs != srcCount {
				mismatches = append(mismatches, compat.Mismatch{
					Check:  compat.CheckGPUCount,
					Source: strconv.Itoa(srcCount),
					Target: strconv.Itoa(podGPUs),
				})
			}
		}
		if inv.hasGPUInventory {
			if srcCount > 0 && len(inv.devices) < srcCount {
				mismatches = append(mismatches, compat.Mismatch{
					Check:  compat.CheckGPUCount,
					Source: strconv.Itoa(srcCount),
					Target: strconv.Itoa(len(inv.devices)),
				})
			}
			srcSummary, srcCounts, srcOK := summarizeGPUModelsForCompat(sourceEnv.GPUDevices)
			hostSummary, hostCounts, hostOK := summarizeGPUModelsForCompat(inv.devices)
			if srcOK && hostOK {
				modelCompat := true
				for model, need := range srcCounts {
					if hostCounts[model] < need {
						modelCompat = false
						break
					}
				}
				if !modelCompat {
					mismatches = append(mismatches, compat.Mismatch{
						Check:  compat.CheckGPUModel,
						Source: srcSummary,
						Target: hostSummary,
					})
				}
			}
		}
		if reqSw, swDesc := manifestRequiresNVSwitch(parsedManifest); reqSw > 0 && inv.hasNVSwitchInventory && inv.nvswitchCount < reqSw {
			mismatches = append(mismatches, compat.Mismatch{
				Check:  compat.Check("nvswitch"),
				Source: swDesc,
				Target: fmt.Sprintf("nvswitch x%d", inv.nvswitchCount),
			})
		}
		if inv.driverVersion != "" {
			if drvMinErr := compat.CheckMinimumDriverVersion(inv.driverVersion); drvMinErr != nil {
				var drvIncompat *compat.IncompatibleError
				if errors.As(drvMinErr, &drvIncompat) {
					mismatches = append(mismatches, drvIncompat.Mismatches...)
				}
			}
			if sourceEnv.DriverVersion != "" && sourceEnv.DriverVersion != inv.driverVersion {
				mismatches = append(mismatches, compat.Mismatch{
					Check:  compat.CheckDriverVersion,
					Source: sourceEnv.DriverVersion,
					Target: inv.driverVersion,
				})
			}
		}
	}

	if len(mismatches) > 0 {
		return compat.NewIncompatibleError(compat.GatePreflight, mismatches)
	}
	if pod != nil {
		if err := a.verifyManifestCompatibility(pCtx, pod, parsedManifest, false); err != nil {
			return err
		}
	}
	return nil
}

func (a *HibernautAgent) checkPendingRemotePreflight(ctx context.Context, pod *corev1.Pod, gcsClient *gcsstore.Client, snapshotID, containerName, stage string) bool {
	if a == nil || gcsClient == nil || strings.TrimSpace(snapshotID) == "" {
		return true
	}
	podKey := ""
	if pod != nil {
		podKey = cmp.Or(strings.TrimSpace(string(pod.UID)), pod.Namespace+"/"+pod.Name)
	}
	cacheKey := podKey + "|" + strings.TrimSpace(snapshotID) + "|" + stage
	a.mu.Lock()
	if a.loggedPreflightRejects != nil {
		if rejectedAt, seen := a.loggedPreflightRejects[cacheKey]; seen && time.Since(rejectedAt) < 5*time.Minute {
			a.mu.Unlock()
			return false
		}
	}
	a.mu.Unlock()

	err := a.preflightRemoteManifestCompatibilityForPod(ctx, pod, gcsClient, snapshotID, containerName)
	if err == nil {
		return true
	}
	if errors.Is(err, gcsstore.ErrManifestNotFound) {
		a.log.V(1).Info("Deferring background chunk download until manifest.yaml is available in GCS",
			"stage", stage, "snapshotID", snapshotID)
		return false
	}
	if isIncompatibleOrStuckRestoreError(err) || strings.Contains(strings.ToLower(err.Error()), "hmac") {
		a.mu.Lock()
		if a.loggedPreflightRejects == nil {
			a.loggedPreflightRejects = make(map[string]time.Time)
		}
		if len(a.loggedPreflightRejects) > 256 {
			clear(a.loggedPreflightRejects)
		}
		a.loggedPreflightRejects[cacheKey] = time.Now()
		a.mu.Unlock()
	}
	podName := ""
	if pod != nil {
		podName = pod.Name
	}
	a.log.Info("Skipping chunk pre-staging / LiveTail: remote manifest preflight failed on this node",
		"stage", stage,
		"pod", podName,
		"snapshotID", snapshotID,
		"reason", err.Error(),
	)
	return false
}

func (a *HibernautAgent) prestageSnapshotAsync(pod *corev1.Pod, contentUID, bucket, containerName string) {
	if a.gcsClient == nil || pod == nil || strings.TrimSpace(contentUID) == "" {
		return
	}
	if !a.hasBackgroundStagingHeadroom(pod, contentUID) {
		return
	}
	key := downloadKey(contentUID, containerName)
	a.dlMu.Lock()
	if a.activePrestages == nil {
		a.activePrestages = make(map[string]bool)
	}
	if a.prestagedStats == nil {
		a.prestagedStats = make(map[string]prestagedDownloadInfo)
	}
	if a.activePrestages[key] {
		a.dlMu.Unlock()
		return
	}
	if _, already := a.prestagedStats[key]; already {
		a.dlMu.Unlock()
		return
	}
	a.activePrestages[key] = true
	a.dlMu.Unlock()

	defer func() {
		a.dlMu.Lock()
		delete(a.activePrestages, key)
		a.dlMu.Unlock()
	}()

	prestageTimeoutSec := parsePositiveIntEnv("HIBERNAUT_RESTORE_QUEUE_TIMEOUT_SECONDS", 1800)
	prestageCtx, cancelPrestage := context.WithTimeout(context.Background(), time.Duration(prestageTimeoutSec)*time.Second)
	defer cancelPrestage()

	// Run ~4 KiB remote manifest compatibility preflight BEFORE acquiring a restore
	// slot or downloading any 64 MiB chunks!
	if !a.checkPendingRemotePreflight(prestageCtx, pod, a.clientForPodAndBucket(pod, bucket), contentUID, containerName, "prestage") {
		return
	}

	a.log.Info("Pre-staging GCS snapshot on scheduled node while replacement pod is Pending (Step 2d)",
		"pod", pod.Name,
		"contentUID", contentUID,
		"bucket", cmp.Or(bucket, a.gcsClient.Bucket),
	)

	releaseSlot, slotErr := a.waitForRestoreSlot(prestageCtx, pod, contentUID)
	if slotErr != nil {
		a.log.V(1).Info("Background pre-stage slot wait aborted cleanly", "pod", pod.Name, "contentUID", contentUID, "error", slotErr)
		return
	}
	defer releaseSlot()

	stats, usedBucket, _, err := a.downloadSnapshotShared(prestageCtx, pod, bucket, contentUID, containerName)
	if err != nil {
		a.log.V(1).Info("Background pre-stage download did not complete; restorePodOnce will retry", "pod", pod.Name, "contentUID", contentUID, "error", err)
		return
	}
	if stats.TotalBytes > 0 {
		a.dlMu.Lock()
		a.prestagedStats[key] = prestagedDownloadInfo{
			stats:      stats,
			usedBucket: usedBucket,
		}
		a.dlMu.Unlock()
	}
}

func (a *HibernautAgent) deleteSnapshotFromBuckets(ctx context.Context, podNamespace, snapID string, buckets ...string) (gcsstore.DeleteStats, error) {
	var total gcsstore.DeleteStats
	if a == nil || a.gcsClient == nil || strings.TrimSpace(snapID) == "" {
		return total, nil
	}
	seen := make(map[string]bool)
	ownedPrimary := strings.TrimSpace(a.gcsClient.Bucket)
	ownedLocal := strings.TrimSpace(a.localBucket)
	candidates := append([]string{}, buckets...)
	if ownedLocal != "" {
		candidates = append(candidates, ownedLocal)
	}
	if ownedPrimary != "" {
		candidates = append(candidates, ownedPrimary)
	}
	var firstErr error
	for _, b := range candidates {
		b = strings.TrimSpace(b)
		if b == "" || seen[b] {
			continue
		}
		seen[b] = true
		if !a.isAllowedBucket(b) {
			a.log.Info("Skipping snapshot deletion in unallowlisted bucket",
				"bucket", b,
				"snapshotID", snapID,
			)
			continue
		}
		isOwned := b == ownedPrimary || (ownedLocal != "" && b == ownedLocal)
		st, err := a.gcsClient.WithBucket(b).WithNamespace(podNamespace).DeleteSnapshot(ctx, snapID, a.log)
		if err != nil {
			if isOwned {
				if firstErr == nil {
					firstErr = err
				}
			} else {
				a.log.Info("Skipped snapshot cleanup in read-only or unreachable peer allowedBucket",
					"bucket", b,
					"snapshotID", snapID,
					"error", err,
				)
			}
			continue
		}
		total.DeletedObjects += st.DeletedObjects
		total.ReclaimedBytes += st.ReclaimedBytes
	}
	return total, firstErr
}

type agentExpiredSnapshotRef struct {
	id     string
	bucket string
}

func (a *HibernautAgent) enqueueExpiredSnapshotsDeleteAsync(pod *corev1.Pod, refs []agentExpiredSnapshotRef) {
	if a == nil || a.gcsClient == nil || len(refs) == 0 {
		return
	}
	seen := make(map[string]bool, len(refs))
	deduped := make([]agentExpiredSnapshotRef, 0, len(refs))
	for _, r := range refs {
		id := strings.TrimSpace(r.id)
		if id == "" || seen[id] {
			continue
		}
		seen[id] = true
		deduped = append(deduped, agentExpiredSnapshotRef{
			id:     id,
			bucket: strings.TrimSpace(r.bucket),
		})
	}
	if len(deduped) == 0 {
		return
	}
	var podCopy *corev1.Pod
	if pod != nil {
		podCopy = pod.DeepCopy()
	}
	a.bgDeleteWG.Add(1)
	go func() {
		defer a.bgDeleteWG.Done()
		bgCtx, cancel := context.WithTimeout(context.Background(), 3*time.Minute)
		defer cancel()

		podNS := ""
		if podCopy != nil {
			podNS = podCopy.Namespace
		}
		target, hasTarget := resolvePodMigrationTarget(podCopy)

		var deletedCount int64
		var totalObjects int
		var totalBytes int64
		var deletedIDs []string
		for _, ref := range deduped {
			if hasTarget && target.HibernautName != "" && a.dynClient != nil {
				fetched, gErr := a.dynClient.Resource(hibernautGVR).Namespace(podNS).Get(bgCtx, target.HibernautName, metav1.GetOptions{})
				if gErr != nil && !apierrors.IsNotFound(gErr) {
					a.log.Error(gErr, "Skipping expired snapshot deletion because Hibernaut CR lookup failed (fail-closed)",
						"expiredSnapshotID", ref.id, "hibernaut", target.HibernautName)
					continue
				}
				if fetched != nil {
					now := time.Now()
					lastID, _, _ := unstructured.NestedString(fetched.Object, "status", "lastSnapshotID")
					prevID, _, _ := unstructured.NestedString(fetched.Object, "status", "previousSnapshotID")
					if strings.TrimSpace(lastID) == ref.id || strings.TrimSpace(prevID) == ref.id {
						continue
					}
					if isAgentSnapshotActivelyRestoring(fetched, ref.id, now) {
						a.log.Info("Skipping expired snapshot deletion because snapshot has an active restore lease",
							"expiredSnapshotID", ref.id, "hibernaut", target.HibernautName)
						continue
					}
				}
			}
			delStats, err := a.deleteSnapshotFromBuckets(bgCtx, podNS, ref.id, ref.bucket)
			if err != nil {
				a.log.Error(err, "Failed to delete maxSnapshotAge-expired snapshot from object storage (controller orphan GC will retry)",
					"expiredSnapshotID", ref.id)
				continue
			}
			deletedCount++
			totalObjects += delStats.DeletedObjects
			totalBytes += delStats.ReclaimedBytes
			deletedIDs = append(deletedIDs, ref.id)
		}

		if deletedCount == 0 || !hasTarget || target.HibernautName == "" || a.dynClient == nil {
			return
		}
		gcNote := fmt.Sprintf("[GC: deleted %d expired snapshot(s) %s (%d objects, %.1f MiB)]",
			deletedCount, strings.Join(deletedIDs, ","), totalObjects, float64(totalBytes)/(1024*1024))
		a.recordAgentSnapshotGCStats(bgCtx, podCopy, target.HibernautName, deletedIDs, totalObjects, totalBytes, gcNote)
	}()
}

// recordAgentSnapshotGCStats updates status.gcDeletedSnapshots, status.gcReclaimedBytes, and
// status.message after background snapshot deletion without calling ActionClaimRestoreTarget
// (which would fail 403 after disownAndDeletePod or re-claim status.targetNode onto a
// Failed / Suspended / Migrating (ColdRestart) CR) and without resetting lastTransitionTime.
func clampAgentAddInt64(a, b int64) int64 {
	if b <= 0 {
		return a
	}
	if a > math.MaxInt64-b {
		return math.MaxInt64
	}
	return a + b
}

func truncateAgentUTF8Bytes(s string, maxBytes int) string {
	if maxBytes <= 0 {
		return ""
	}
	if len(s) <= maxBytes {
		return s
	}
	s = s[:maxBytes]
	for len(s) > 0 && !utf8.ValidString(s) {
		s = s[:len(s)-1]
	}
	return s
}

func appendBoundedAgentStatusMessage(curMsg, note string, maxBytes int) string {
	note = strings.TrimSpace(note)
	if note == "" {
		return truncateAgentUTF8Bytes(curMsg, maxBytes)
	}
	if maxBytes <= 0 {
		maxBytes = 4096
	}
	note = truncateAgentUTF8Bytes(note, maxBytes)
	if curMsg == "" {
		return note
	}
	if len(curMsg)+1+len(note) <= maxBytes {
		return curMsg + " " + note
	}
	budget := maxBytes - 1 - len(note)
	if budget <= 0 {
		return note
	}
	prefix := strings.TrimRight(truncateAgentUTF8Bytes(curMsg, budget), " ")
	if prefix == "" {
		return note
	}
	return prefix + " " + note
}

func (a *HibernautAgent) recordAgentSnapshotGCStats(
	ctx context.Context,
	pod *corev1.Pod,
	smName string,
	deletedIDs []string,
	deletedObjects int,
	reclaimedBytes int64,
	_ string,
) {
	if a == nil || a.dynClient == nil || pod == nil || strings.TrimSpace(smName) == "" || len(deletedIDs) == 0 {
		return
	}
	podNS := strings.TrimSpace(pod.Namespace)
	if podNS == "" {
		return
	}
	if a.useControllerProxy() {
		resp, err := a.callControllerAgentAction(ctx, internalauth.AgentActionRequest{
			Action:         internalauth.ActionRecordSnapshotGC,
			PodNamespace:   podNS,
			PodName:        pod.Name,
			ExpectedPodUID: string(pod.UID),
			HibernautName:  smName,
			SnapshotIDs:    deletedIDs,
			DeletedObjects: deletedObjects,
			ReclaimedBytes: reclaimedBytes,
		})
		if err != nil {
			a.log.Error(err, "Controller proxy record-snapshot-gc failed", "hibernaut", smName, "snapshotIDs", deletedIDs)
			return
		}
		if resp.Applied {
			return
		}
	}

	for attempt := 0; attempt < 4; attempt++ {
		smLatest, getErr := a.dynClient.Resource(hibernautGVR).Namespace(podNS).Get(ctx, smName, metav1.GetOptions{})
		if getErr != nil || smLatest == nil {
			return
		}
		curMsg, _, _ := unstructured.NestedString(smLatest.Object, "status", "message")
		var newIDs []string
		for _, id := range deletedIDs {
			if !strings.Contains(curMsg, id) || !strings.Contains(curMsg, "[GC: deleted") {
				newIDs = append(newIDs, id)
			}
		}
		if len(newIDs) == 0 {
			return
		}
		appliedBytes := int64(0)
		appliedObjects := 0
		if len(newIDs) == len(deletedIDs) && reclaimedBytes > 0 {
			appliedBytes = reclaimedBytes
		}
		if len(newIDs) == len(deletedIDs) && deletedObjects > 0 {
			appliedObjects = deletedObjects
		}
		status, _, _ := unstructured.NestedMap(smLatest.Object, "status")
		if status == nil {
			status = make(map[string]interface{})
		}
		prevDeletedCount, _, _ := unstructured.NestedInt64(smLatest.Object, "status", "gcDeletedSnapshots")
		prevReclaimedBytes, _, _ := unstructured.NestedInt64(smLatest.Object, "status", "gcReclaimedBytes")
		status["gcDeletedSnapshots"] = clampAgentAddInt64(prevDeletedCount, int64(len(newIDs)))
		status["gcReclaimedBytes"] = clampAgentAddInt64(prevReclaimedBytes, appliedBytes)
		note := fmt.Sprintf("[GC: deleted %d snapshot(s) %s (%d objects, %.1f MiB)]",
			len(newIDs), strings.Join(newIDs, ","), appliedObjects, float64(appliedBytes)/(1024*1024))
		status["message"] = appendBoundedAgentStatusMessage(curMsg, note, 4096)
		_ = unstructured.SetNestedMap(smLatest.Object, status, "status")
		if _, uErr := a.dynClient.Resource(hibernautGVR).Namespace(podNS).UpdateStatus(ctx, smLatest, metav1.UpdateOptions{}); uErr == nil {
			return
		} else if !apierrors.IsConflict(uErr) {
			return
		}
	}
}

func isControllerlessKindPod(pod *corev1.Pod) bool {
	if pod == nil {
		return false
	}
	if metav1.GetControllerOfNoCopy(pod) != nil {
		return false
	}
	t, ok := workload.ResolvePodTarget(pod)
	return ok && t.WorkloadKind == workload.KindPod
}

func (a *HibernautAgent) requestRestoreUnlatch(uid string) {
	uid = strings.TrimSpace(uid)
	if a == nil || uid == "" {
		return
	}
	a.mu.Lock()
	if a.unlatchRestorePods == nil {
		a.unlatchRestorePods = make(map[string]bool)
	}
	a.unlatchRestorePods[uid] = true
	a.mu.Unlock()
}

func (a *HibernautAgent) killPlaceholderChildrenBestEffort(ctx context.Context, pod *corev1.Pod, containerID, containerName string) {
	if a == nil || a.rt == nil || pod == nil {
		return
	}
	cid := strings.TrimSpace(containerID)
	if cid == "" {
		cid, _ = resolvePodContainerID(ctx, a.rt, pod, containerName)
	}
	if cid == "" {
		return
	}
	placeholderPID, _, err := a.rt.ResolveContainer(ctx, cid)
	if err != nil || placeholderPID <= 0 {
		return
	}
	for _, childPID := range snapshotruntime.ProcessTreePIDs(placeholderPID) {
		if childPID != placeholderPID && childPID > 1 {
			_ = syscall.Kill(childPID, syscall.SIGKILL)
		}
	}
}

func (a *HibernautAgent) writeRestoreFailedSentinelBestEffort(ctx context.Context, pod *corev1.Pod, containerID, containerName, reason string) {
	if a == nil || pod == nil {
		return
	}
	payload := []byte(reason + "\n")
	if a.rt != nil && writeControlSentinelFn != nil {
		cid := strings.TrimSpace(containerID)
		if cid == "" {
			cid, _ = resolvePodContainerID(ctx, a.rt, pod, containerName)
		}
		if cid != "" {
			if placeholderPID, _, err := a.rt.ResolveContainer(ctx, cid); err == nil && placeholderPID > 0 {
				if writeControlSentinelFn(placeholderPID, podcontract.RestoreFailedFile, payload) == nil {
					return
				}
			}
		}
	}
	if uid := strings.TrimSpace(string(pod.UID)); uid != "" && uid == filepath.Base(uid) && uid != "." && uid != ".." {
		volName := resolvePodControlVolumeName(pod)
		for _, podsBase := range []string{hostKubeletPodsDir, altHostKubeletPodsDir} {
			if strings.TrimSpace(podsBase) == "" {
				continue
			}
			ctrlDir := filepath.Join(podsBase, uid, "volumes", "kubernetes.io~empty-dir", volName)
			root, err := os.OpenRoot(ctrlDir)
			if err != nil {
				continue
			}
			randSuffix, rErr := internalauth.GenerateRandomHex(8)
			if rErr != nil || randSuffix == "" {
				_ = root.Close()
				continue
			}
			tmpName := fmt.Sprintf(".restore-failed.%s.tmp", randSuffix)
			if f, cErr := root.OpenFile(tmpName, os.O_WRONLY|os.O_CREATE|os.O_EXCL, 0o644); cErr == nil {
				_, wErr := f.Write(payload)
				clErr := f.Close()
				if wErr == nil && clErr == nil && root.Rename(tmpName, podcontract.RestoreFailedFile) == nil {
					_ = root.Close()
					return
				}
				_ = root.Remove(tmpName)
			}
			_ = root.Close()
		}
	}
}

func unlinkNonColdRestartSentinelsInDirFD(dirFD int, clearNonColdFailed bool) {
	if dirFD < 0 {
		return
	}
	_ = unix.Unlinkat(dirFD, podcontract.RestoreCompleteFile, 0)
	if !clearNonColdFailed {
		return
	}
	var st unix.Stat_t
	if err := unix.Fstatat(dirFD, podcontract.RestoreFailedFile, &st, unix.AT_SYMLINK_NOFOLLOW); err != nil {
		return
	}
	if st.Mode&unix.S_IFMT != unix.S_IFREG {
		if st.Mode&unix.S_IFMT != unix.S_IFDIR {
			_ = unix.Unlinkat(dirFD, podcontract.RestoreFailedFile, 0)
		}
		return
	}
	fd, err := unix.Openat(dirFD, podcontract.RestoreFailedFile, unix.O_RDONLY|unix.O_NOFOLLOW|unix.O_NONBLOCK|unix.O_CLOEXEC, 0)
	if err != nil {
		return
	}
	f := os.NewFile(uintptr(fd), podcontract.RestoreFailedFile)
	fi, sErr := f.Stat()
	if sErr != nil || !fi.Mode().IsRegular() {
		_ = f.Close()
		_ = unix.Unlinkat(dirFD, podcontract.RestoreFailedFile, 0)
		return
	}
	data, _ := io.ReadAll(io.LimitReader(f, 512))
	_ = f.Close()
	if !strings.HasPrefix(strings.TrimSpace(string(data)), podcontract.ColdRestartSentinelPrefix) {
		_ = unix.Unlinkat(dirFD, podcontract.RestoreFailedFile, 0)
	}
}

func (a *HibernautAgent) clearPodControlSentinelsBestEffort(ctx context.Context, pod *corev1.Pod, containerID, containerName string, clearNonColdFailed bool) {
	if pod == nil {
		return
	}
	volName := resolvePodControlVolumeName(pod)
	uidStr := strings.TrimSpace(string(pod.UID))
	if uidStr != "" && uidStr == filepath.Base(uidStr) && uidStr != "." && uidStr != ".." {
		for _, baseDir := range []string{hostKubeletPodsDir, altHostKubeletPodsDir} {
			baseDir = strings.TrimSpace(baseDir)
			if baseDir == "" {
				continue
			}
			volPath := filepath.Join(baseDir, uidStr, "volumes/kubernetes.io~empty-dir", volName)
			volFD, err := unix.Open(volPath, unix.O_RDONLY|unix.O_DIRECTORY|unix.O_NOFOLLOW|unix.O_CLOEXEC, 0)
			if err != nil {
				continue
			}
			unlinkNonColdRestartSentinelsInDirFD(volFD, clearNonColdFailed)
			_ = unix.Close(volFD)
		}
	}
	if a == nil || a.rt == nil {
		return
	}
	cid := strings.TrimSpace(containerID)
	if cid == "" && strings.TrimSpace(containerName) != "" {
		cid, _ = resolvePodContainerID(ctx, a.rt, pod, containerName)
	}
	if cid == "" {
		return
	}
	placeholderPID, _, err := a.rt.ResolveContainer(ctx, cid)
	if err != nil || placeholderPID <= 0 {
		return
	}
	procRoot := cmp.Or(strings.TrimRight(strings.TrimSpace(agentProcRootPath), "/"), snapshotruntime.HostProcPath)
	rootPath := filepath.Join(procRoot, strconv.Itoa(placeholderPID), "root")
	rootFD, err := unix.Open(rootPath, unix.O_PATH|unix.O_DIRECTORY|unix.O_CLOEXEC, 0)
	if err != nil {
		return
	}
	defer unix.Close(rootFD)
	rel := strings.TrimPrefix(podcontract.SnapshotControlMountPath, "/")
	ctrlFD, err := unix.Openat2(rootFD, rel, &unix.OpenHow{
		Flags:   unix.O_RDONLY | unix.O_DIRECTORY | unix.O_CLOEXEC,
		Resolve: unix.RESOLVE_IN_ROOT | unix.RESOLVE_NO_MAGICLINKS,
	})
	if err != nil {
		return
	}
	defer unix.Close(ctrlFD)
	unlinkNonColdRestartSentinelsInDirFD(ctrlFD, clearNonColdFailed)
}

func (a *HibernautAgent) podHasTerminalControlSentinel(ctx context.Context, pod *corev1.Pod) bool {
	if pod == nil {
		return false
	}
	if pod.Annotations != nil && pod.Annotations["hibernaut.gke.io/cold-restarted"] == "true" {
		return true
	}
	volName := resolvePodControlVolumeName(pod)
	uidStr := strings.TrimSpace(string(pod.UID))
	if uidStr != "" && uidStr == filepath.Base(uidStr) && uidStr != "." && uidStr != ".." {
		for _, baseDir := range []string{hostKubeletPodsDir, altHostKubeletPodsDir} {
			baseDir = strings.TrimSpace(baseDir)
			if baseDir == "" {
				continue
			}
			ctrlDir := filepath.Join(baseDir, uidStr, "volumes/kubernetes.io~empty-dir", volName)
			if regularSentinelExists(filepath.Join(ctrlDir, podcontract.RestoreCompleteFile)) ||
				regularSentinelExists(filepath.Join(ctrlDir, podcontract.RestoreFailedFile)) {
				return true
			}
		}
	}
	if a != nil && a.rt != nil && len(pod.Spec.Containers) > 0 {
		if hostPID, rErr := resolvePodContainerHostPID(ctx, a.rt, pod, pod.Spec.Containers[0].Name); rErr == nil && hostPID > 0 {
			procRoot := cmp.Or(strings.TrimRight(strings.TrimSpace(agentProcRootPath), "/"), snapshotruntime.HostProcPath)
			ctrCtrlDir := filepath.Join(procRoot, strconv.Itoa(hostPID), "root", podcontract.SnapshotControlMountPath)
			if regularSentinelExists(filepath.Join(ctrCtrlDir, podcontract.RestoreCompleteFile)) ||
				regularSentinelExists(filepath.Join(ctrCtrlDir, podcontract.RestoreFailedFile)) {
				return true
			}
		}
	}
	return false
}

func (a *HibernautAgent) resolveControllerlessRestoreTarget(ctx context.Context, pod *corev1.Pod, contentUID string) (string, bool) {
	if !isControllerlessKindPod(pod) || a == nil || a.dynClient == nil {
		return contentUID, false
	}
	target, ok := resolvePodMigrationTarget(pod)
	if !ok || target.HibernautName == "" {
		return contentUID, false
	}
	sm, err := a.dynClient.Resource(hibernautGVR).Namespace(pod.Namespace).Get(ctx, target.HibernautName, metav1.GetOptions{})
	if err != nil || sm == nil {
		return contentUID, false
	}
	phase, _, _ := unstructured.NestedString(sm.Object, "status", "phase")
	switch strings.TrimSpace(phase) {
	case "Failed", "Completed", "Migrating (ColdRestart)", "Running (ColdRestart)":
		if a.podHasTerminalControlSentinel(ctx, pod) {
			return contentUID, true
		}
	}
	lastID, _, _ := unstructured.NestedString(sm.Object, "status", "lastSnapshotID")
	inProgID, _, _ := unstructured.NestedString(sm.Object, "status", "inProgressSnapshotID")
	restoreTarget, _, _ := unstructured.NestedString(sm.Object, "status", "restoreTargetSnapshotID")
	lastID = strings.TrimSpace(lastID)
	inProgID = strings.TrimSpace(inProgID)
	restoreTarget = strings.TrimSpace(restoreTarget)
	trimmedUID := strings.TrimSpace(contentUID)
	if restoreTarget != "" && restoreTarget != trimmedUID && (trimmedUID == lastID || trimmedUID == inProgID) {
		return restoreTarget, false
	}
	return contentUID, false
}

func sanitizeTargetLogicalKey(namespace, hibernautName, replicaKey, explicitKey string) string {
	ns := cmp.Or(strings.TrimSpace(namespace), "default")
	defaultKey := ns + "/" + hibernautName
	lk := workload.BuildLogicalKey(ns, hibernautName, replicaKey, explicitKey)
	for _, r := range lk {
		if r < 0x20 || r == 0x7f || r == '\\' {
			return defaultKey
		}
	}
	for _, seg := range strings.Split(lk, "/") {
		if seg == "" || seg == "." || seg == ".." {
			return defaultKey
		}
	}
	return lk
}

func resolvePodMigrationTarget(pod *corev1.Pod) (workload.Target, bool) {
	if pod == nil {
		return workload.Target{}, false
	}
	if t, ok := workload.ResolvePodTarget(pod); ok {
		if t.WorkloadKind == workload.KindPod && strings.TrimSpace(t.LogicalKey) != "" {
			t.LogicalKey = sanitizeTargetLogicalKey(t.Namespace, t.HibernautName, "", t.LogicalKey)
		} else {
			t.LogicalKey = sanitizeTargetLogicalKey(t.Namespace, t.HibernautName, t.ReplicaKey, workload.ExplicitWorkloadKey(pod.Labels, pod.Annotations))
		}
		return t, true
	}
	rawMigName := strings.TrimSpace(pod.Annotations[annMigrationName])
	if rawMigName == "" {
		rawMigName = strings.TrimSpace(pod.Annotations["hibernaut.gke.io/original-migration"])
	}
	migName := workload.SanitizeDNSName(rawMigName)
	if migName != "" {
		ns := cmp.Or(strings.TrimSpace(pod.Namespace), "default")
		lk := sanitizeTargetLogicalKey(ns, migName, "", workload.ExplicitWorkloadKey(pod.Labels, pod.Annotations))
		return workload.Target{
			Namespace:     ns,
			HibernautName: migName,
			LogicalKey:    lk,
			WorkloadKind:  "Pod",
			WorkloadName:  pod.Name,
		}, true
	}
	return workload.Target{}, false
}

func (a *HibernautAgent) hasActiveCaptureForUID(uid string) bool {
	if uid == "" {
		return false
	}
	a.mu.Lock()
	defer a.mu.Unlock()
	_, active := a.activeCaptures[uid]
	return active
}

func (a *HibernautAgent) mergeActiveCapturePods(pods []corev1.Pod) []corev1.Pod {
	a.mu.Lock()
	defer a.mu.Unlock()
	if len(a.activeCapturePods) == 0 {
		return pods
	}
	seen := make(map[string]bool, len(pods))
	for i := range pods {
		seen[string(pods[i].UID)] = true
	}
	for uid, p := range a.activeCapturePods {
		if p == nil || seen[uid] {
			continue
		}
		seen[uid] = true
		pods = append(pods, *p.DeepCopy())
	}
	return pods
}

func (a *HibernautAgent) quorumGetPodForPreStop(ctx context.Context, ns, name string) (*corev1.Pod, error) {
	if a == nil || a.clientset == nil {
		return nil, fmt.Errorf("kubernetes clientset unavailable")
	}
	timeout := prestopQuorumGetTimeout
	if timeout <= 0 {
		timeout = 2 * time.Second
	}
	getCtx, cancel := context.WithTimeout(ctx, timeout)
	defer cancel()

	backoffs := prestopQuorumRetryBackoffs
	if len(backoffs) == 0 {
		backoffs = []time.Duration{0}
	}
	var lastErr error
	for _, backoff := range backoffs {
		if backoff > 0 {
			if sleepErr := sleepAgentWithContext(getCtx, backoff); sleepErr != nil {
				if lastErr != nil {
					return nil, lastErr
				}
				return nil, sleepErr
			}
		}
		livePod, err := a.clientset.CoreV1().Pods(ns).Get(getCtx, name, metav1.GetOptions{})
		if err == nil {
			return livePod, nil
		}
		if apierrors.IsNotFound(err) {
			return nil, err
		}
		lastErr = err
	}
	if lastErr == nil {
		lastErr = getCtx.Err()
	}
	return nil, lastErr
}

func (a *HibernautAgent) quorumListNodePodsForPreStop(ctx context.Context, ns string) ([]corev1.Pod, error) {
	if a == nil || a.clientset == nil {
		return nil, fmt.Errorf("kubernetes clientset unavailable")
	}
	timeout := prestopQuorumGetTimeout
	if timeout <= 0 {
		timeout = 2 * time.Second
	}
	listCtx, cancel := context.WithTimeout(ctx, timeout)
	defer cancel()

	backoffs := prestopQuorumRetryBackoffs
	if len(backoffs) == 0 {
		backoffs = []time.Duration{0}
	}
	nodeName := a.effectiveNodeName()
	opts := metav1.ListOptions{}
	if nodeName != "" {
		opts.FieldSelector = "spec.nodeName=" + nodeName
	}
	var lastErr error
	for _, backoff := range backoffs {
		if backoff > 0 {
			if sleepErr := sleepAgentWithContext(listCtx, backoff); sleepErr != nil {
				if lastErr != nil {
					return nil, lastErr
				}
				return nil, sleepErr
			}
		}
		list, err := a.clientset.CoreV1().Pods(ns).List(listCtx, opts)
		if err == nil {
			out := make([]corev1.Pod, 0, len(list.Items))
			for i := range list.Items {
				p := &list.Items[i]
				if nodeName != "" && p.Spec.NodeName != "" && p.Spec.NodeName != nodeName {
					continue
				}
				if isHibernautManagedPod(p) {
					out = append(out, *p)
				}
			}
			return out, nil
		}
		lastErr = err
	}
	if lastErr == nil {
		lastErr = listCtx.Err()
	}
	return nil, lastErr
}

func (a *HibernautAgent) recordPrestopLiveGetFailure(ctx context.Context, pod *corev1.Pod, ns, podName, smFilter string, apiErr error) {
	metrics.RecordPrestopLiveGetFailure()
	if a != nil && a.metrics != nil && a.metrics != metrics.Default() {
		a.metrics.RecordPrestopLiveGetFailure()
	}
	if a == nil {
		return
	}
	nodeName := a.effectiveNodeName()
	a.log.Error(apiErr, "Live Pod quorum refresh failed during preStop; skipping capture without token-as-proof fallback",
		"pod", podName,
		"namespace", ns,
		"hibernaut", smFilter,
		"node", nodeName,
	)
	var refs []events.ObjectRef
	if pod != nil {
		refs = append(refs, a.eventRefsForPod(ctx, pod, nil)...)
	} else if ns != "" && podName != "" {
		refs = append(refs, events.ObjectRef{
			APIVersion: "v1",
			Kind:       "Pod",
			Namespace:  ns,
			Name:       podName,
		})
	}
	if ns != "" && smFilter != "" {
		hasSM := false
		for _, r := range refs {
			if r.Kind == "Hibernaut" && r.Name == smFilter && r.Namespace == ns {
				hasSM = true
				break
			}
		}
		if !hasSM {
			refs = append(refs, events.ObjectRef{
				APIVersion: "hibernaut.gke.io/v1alpha1",
				Kind:       "Hibernaut",
				Namespace:  ns,
				Name:       smFilter,
			})
		}
	}
	if nodeRef := events.RefFromNode(nodeName); nodeRef.Name != "" {
		refs = append(refs, nodeRef)
	}
	msg := fmt.Sprintf("Skipped preStop capture on node %s (pod=%s/%s hibernaut=%s) because live Pod quorum lookup failed: %v",
		cmp.Or(nodeName, "local"), ns, podName, smFilter, apiErr)
	evCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), 3*time.Second)
	events.Emit(evCtx, a.clientset, "hibernaut-agent", nodeName, corev1.EventTypeWarning, events.ReasonPrestopLiveGetFailed, msg, refs...)
	cancel()
}

func (a *HibernautAgent) handlePreStop(w http.ResponseWriter, r *http.Request) {
	if !isLoopbackRemoteAddr(r.RemoteAddr) {
		http.Error(w, "forbidden: loopback callers only", http.StatusForbidden)
		return
	}
	r.Body = http.MaxBytesReader(w, r.Body, 64<<10)
	_ = http.NewResponseController(w).SetWriteDeadline(time.Now().Add(330 * time.Second))
	ctx := r.Context()
	podName := strings.TrimSpace(r.URL.Query().Get("pod"))
	smFilter := strings.TrimSpace(r.URL.Query().Get("sm"))
	podNS := strings.TrimSpace(r.URL.Query().Get("ns"))
	gotToken := strings.TrimSpace(r.Header.Get(internalauth.HeaderPrestopToken))
	a.log.Info("Received preStop HTTP request", "pod", podName, "hibernaut", smFilter, "namespace", podNS, "hasToken", gotToken != "")

	prestopKey := a.getPrestopHMACKey(ctx, false)

	pods, err := a.listLocalSpotPods(ctx)
	if err != nil {
		a.log.Error(err, "Failed to list local pods during preStop; falling back to active capture pod table")
		pods = nil
	}
	// Always inspect activeCapturePods even when Pods().List failed or
	// after pre-dump disownPodMetadataOnly stripped hibernaut.gke.io/enabled=true, so
	// Kubelet's preStop hook still blocks until any in-flight checkpoint finishes.
	pods = a.mergeActiveCapturePods(pods)
	if err != nil && len(pods) == 0 {
		if len(prestopKey) > 0 && !isPlausibleHexHMAC(gotToken) {
			http.Error(w, "unauthorized: missing or invalid prestop token", http.StatusUnauthorized)
			return
		}
		if podNS == "" || (podName == "" && smFilter == "") {
			if len(prestopKey) > 0 {
				http.Error(w, "unauthorized: missing X-Hibernaut-Prestop-Token", http.StatusUnauthorized)
				return
			}
			a.recordPrestopLiveGetFailure(ctx, nil, podNS, podName, smFilter, err)
			w.WriteHeader(http.StatusOK)
			return
		}
	}

	gcePreempting := a.checkGCEPreemption(ctx)
	hostShuttingDown := gcePreempting || a.isHostShuttingDown(ctx)
	if hostShuttingDown {
		a.latchPreemptionDetectedAt()
	}

	var candidates []corev1.Pod
	for i := range pods {
		p := pods[i]
		if podNS != "" && p.Namespace != podNS {
			continue
		}
		if podName != "" {
			if p.Name != podName {
				continue
			}
		} else if smFilter != "" {
			t, ok := resolvePodMigrationTarget(&p)
			if !ok || t.HibernautName != smFilter {
				continue
			}
		}
		if p.Status.Phase != corev1.PodRunning {
			continue
		}
		candidates = append(candidates, p)
	}

	// Handle podLister cache misses when zero running candidates matched locally.
	if len(candidates) == 0 {
		if len(prestopKey) > 0 && (!isPlausibleHexHMAC(gotToken) || podNS == "" || (podName == "" && smFilter == "")) {
			http.Error(w, "unauthorized: missing X-Hibernaut-Prestop-Token", http.StatusUnauthorized)
			return
		}
		if a.clientset != nil {
			if podName != "" && podNS != "" {
				livePod, gErr := a.quorumGetPodForPreStop(ctx, podNS, podName)
				if gErr != nil {
					if !apierrors.IsNotFound(gErr) {
						a.recordPrestopLiveGetFailure(ctx, nil, podNS, podName, smFilter, gErr)
					}
					w.WriteHeader(http.StatusOK)
					_, _ = w.Write([]byte("ok\n"))
					return
				}
				if livePod != nil && livePod.Status.Phase == corev1.PodRunning &&
					(a.effectiveNodeName() == "" || livePod.Spec.NodeName == "" || livePod.Spec.NodeName == a.effectiveNodeName()) {
					candidates = append(candidates, *livePod)
				}
			} else if podName == "" && podNS != "" && smFilter != "" {
				livePods, lErr := a.quorumListNodePodsForPreStop(ctx, podNS)
				if lErr != nil {
					a.recordPrestopLiveGetFailure(ctx, nil, podNS, "", smFilter, lErr)
					w.WriteHeader(http.StatusOK)
					_, _ = w.Write([]byte("ok\n"))
					return
				}
				for i := range livePods {
					lp := livePods[i]
					if lp.Status.Phase != corev1.PodRunning {
						continue
					}
					if t, ok := resolvePodMigrationTarget(&lp); ok && t.HibernautName == smFilter {
						candidates = append(candidates, lp)
					}
				}
			}
		}
	}

	var targets []corev1.Pod
	matchedRunning := 0
	rejectedAuth := 0
	for i := range candidates {
		p := candidates[i]
		activeCapture := a.hasActiveCaptureForUID(string(p.UID))
		isEvicted := strings.EqualFold(strings.TrimSpace(p.Status.Reason), "Evicted")
		podShuttingDown := !isEvicted && (hostShuttingDown || hasKubeletShutdownDisruption(&p))
		simTrigger := p.Annotations[annTriggerPreemption] == "true"

		// On any matched PodRunning candidate where DeletionTimestamp is nil and
		// neither node shutdown nor an in-flight capture is active, perform a bounded 2s quorum
		// Pods().Get refresh (retrying only on transient API errors) before dropping or capturing.
		if !podShuttingDown && p.DeletionTimestamp == nil && !activeCapture && !simTrigger {
			if (strings.TrimSpace(p.Annotations[internalauth.AnnPrestopAuth]) == internalauth.PrestopAuthHMACV1 ||
				strings.TrimSpace(p.Annotations[internalauth.AnnPrestopNonce]) != "") &&
				!a.verifyPodPrestopAuth(ctx, &p, smFilter, gotToken, false) {
				matchedRunning++
				rejectedAuth++
				a.log.Info("Rejected unauthenticated /prestop request for local pod",
					"pod", p.Name, "namespace", p.Namespace, "hibernaut", smFilter)
				continue
			}
			if a.clientset != nil {
				livePod, gErr := a.quorumGetPodForPreStop(ctx, p.Namespace, p.Name)
				if gErr != nil {
					matchedRunning++
					if !apierrors.IsNotFound(gErr) {
						// Fail safe: NO token-as-proof fallback on live Get failure.
						a.recordPrestopLiveGetFailure(ctx, &p, p.Namespace, p.Name, smFilter, gErr)
					}
					continue
				}
				if livePod != nil {
					p = *livePod
					isEvicted = strings.EqualFold(strings.TrimSpace(p.Status.Reason), "Evicted")
					podShuttingDown = !isEvicted && (hostShuttingDown || hasKubeletShutdownDisruption(&p))
					simTrigger = p.Annotations[annTriggerPreemption] == "true"
				}
			}
		}

		if isEvicted && !hostShuttingDown && !activeCapture && !simTrigger {
			matchedRunning++
			a.log.Info("Skipping preStop capture for node-pressure Evicted pod",
				"pod", p.Name, "namespace", p.Namespace, "reason", p.Status.Reason)
			continue
		}

		if !podShuttingDown && p.DeletionTimestamp == nil && !activeCapture && !simTrigger {
			matchedRunning++
			if !a.verifyPodPrestopAuth(ctx, &p, smFilter, gotToken, false) {
				rejectedAuth++
				a.log.Info("Rejected unauthenticated /prestop request for local pod",
					"pod", p.Name, "namespace", p.Namespace, "hibernaut", smFilter)
				continue
			}
			a.log.Info("Skipping preStop capture for running pod without DeletionTimestamp or shutdown disruption (liveness/startup container restart)",
				"pod", p.Name, "namespace", p.Namespace, "hibernaut", smFilter)
			continue
		}

		matchedRunning++
		allowLegacy := !isEvicted && (podShuttingDown || p.DeletionTimestamp != nil || activeCapture)
		if !a.verifyPodPrestopAuth(ctx, &p, smFilter, gotToken, allowLegacy) {
			rejectedAuth++
			a.log.Info("Rejected unauthenticated /prestop request for local pod",
				"pod", p.Name, "namespace", p.Namespace, "hibernaut", smFilter)
			continue
		}
		targets = append(targets, p)
	}

	if rejectedAuth > 0 && len(targets) == 0 {
		http.Error(w, "unauthorized: invalid or missing X-Hibernaut-Prestop-Token", http.StatusUnauthorized)
		return
	}
	if matchedRunning == 0 && len(prestopKey) > 0 {
		// Reject unauthenticated probes when no local pod matched, while allowing already-authenticated
		// kubelet preStop teardown calls whose pod already exited or disappeared.
		if !isPlausibleHexHMAC(gotToken) || podNS == "" || (podName == "" && smFilter == "") {
			http.Error(w, "unauthorized: missing X-Hibernaut-Prestop-Token", http.StatusUnauthorized)
			return
		}
	}

	var wg sync.WaitGroup
	for i := range targets {
		p := targets[i]
		wg.Add(1)
		go func(pod corev1.Pod) {
			defer wg.Done()
			a.capturePodOnce(context.Background(), &pod, "KubeletPreStopHook")
		}(p)
	}
	wg.Wait()
	w.WriteHeader(http.StatusOK)
	_, _ = w.Write([]byte("ok\n"))
}

func (a *HibernautAgent) triggerReconcile() {
	if a == nil || a.reconcileWakeCh == nil {
		return
	}
	select {
	case a.reconcileWakeCh <- struct{}{}:
	default:
	}
}

func (a *HibernautAgent) startInformers(ctx context.Context) {
	if a == nil || a.clientset == nil || a.cfg == nil || strings.TrimSpace(a.cfg.NodeName) == "" {
		return
	}
	if a.reconcileWakeCh == nil {
		a.reconcileWakeCh = make(chan struct{}, 1)
	}
	nodeFieldSelector := "spec.nodeName=" + strings.TrimSpace(a.cfg.NodeName)
	kubeFactory := informers.NewSharedInformerFactoryWithOptions(
		a.clientset,
		2*time.Minute,
		informers.WithTweakListOptions(func(opts *metav1.ListOptions) {
			opts.FieldSelector = nodeFieldSelector
		}),
	)
	podInf := kubeFactory.Core().V1().Pods()
	a.podLister = podInf.Lister()
	a.podInformerSynced = podInf.Informer().HasSynced
	_, _ = podInf.Informer().AddEventHandler(cache.ResourceEventHandlerFuncs{
		AddFunc:    func(_ interface{}) { a.triggerReconcile() },
		UpdateFunc: func(_, _ interface{}) { a.triggerReconcile() },
		DeleteFunc: func(_ interface{}) { a.triggerReconcile() },
	})
	kubeFactory.Start(ctx.Done())

	if a.dynClient != nil {
		dynFactory := dynamicinformer.NewFilteredDynamicSharedInformerFactory(a.dynClient, 2*time.Minute, corev1.NamespaceAll, nil)
		smInf := dynFactory.ForResource(hibernautGVR)
		a.hibernautLister = smInf.Lister()
		a.hibernautInformerSynced = smInf.Informer().HasSynced
		_, _ = smInf.Informer().AddEventHandler(cache.ResourceEventHandlerFuncs{
			AddFunc:    func(_ interface{}) { a.triggerReconcile() },
			UpdateFunc: func(_, _ interface{}) { a.triggerReconcile() },
			DeleteFunc: func(_ interface{}) { a.triggerReconcile() },
		})
		dynFactory.Start(ctx.Done())
	}
}

func (a *HibernautAgent) getCachedHibernaut(ctx context.Context, ns, name string) (*unstructured.Unstructured, error) {
	if a != nil && a.hibernautLister != nil && a.hibernautInformerSynced != nil && a.hibernautInformerSynced() {
		obj, err := a.hibernautLister.ByNamespace(ns).Get(name)
		if err != nil {
			return nil, err
		}
		if sm, ok := obj.(*unstructured.Unstructured); ok && sm != nil {
			return sm.DeepCopy(), nil
		}
	}
	if a == nil || a.dynClient == nil {
		return nil, fmt.Errorf("dynamic client unavailable")
	}
	return a.dynClient.Resource(hibernautGVR).Namespace(ns).Get(ctx, name, metav1.GetOptions{})
}

func (a *HibernautAgent) pollLoop(ctx context.Context) {
	preemptTicker := time.NewTicker(500 * time.Millisecond)
	defer preemptTicker.Stop()
	reconcileTicker := time.NewTicker(2 * time.Second)
	defer reconcileTicker.Stop()
	gcTicker := time.NewTicker(30 * time.Second)
	defer gcTicker.Stop()
	kubeletTicker := time.NewTicker(5 * time.Minute)
	defer kubeletTicker.Stop()

	a.reconcileNode(ctx)
	for {
		select {
		case <-ctx.Done():
			return
		case <-a.reconcileWakeCh:
			a.reconcileNode(ctx)
		case <-reconcileTicker.C:
			a.reconcileNode(ctx)
		case <-preemptTicker.C:
			hasInformers := a.podInformerSynced != nil && a.podInformerSynced()
			gcePreempt := a.checkGCEPreemption(ctx)
			if gcePreempt {
				a.latchPreemptionDetectedAt()
			}
			if !hasInformers || gcePreempt {
				a.reconcileNode(ctx)
			}
		case <-gcTicker.C:
			a.gcOrphanLocalArtifacts(ctx, 60*time.Second)
		case <-kubeletTicker.C:
			// Periodically re-check GracefulNodeShutdown config so nodes that
			// skipped kubelet patching during cold scale-up are remediated once idle.
			a.ensureNodeKubeletGracefulShutdown(ctx)
		}
	}
}

func (a *HibernautAgent) cancelAllInflightDownloadsOnPreemption() {
	if a == nil {
		return
	}
	var cancels []context.CancelFunc
	a.dlMu.Lock()
	for _, entry := range a.inflightDownloads {
		if entry != nil && entry.cancel != nil {
			cancels = append(cancels, entry.cancel)
		}
	}
	a.dlMu.Unlock()
	for _, fn := range cancels {
		fn()
	}
	if a.gcsClient != nil && a.cfg != nil && strings.TrimSpace(a.cfg.Storage.BasePath) != "" {
		a.gcsClient.AbortOrphanLiveTails(a.cfg.Storage.BasePath, nil, 0, a.log)
		if strings.TrimSpace(a.localBucket) != "" && strings.TrimSpace(a.localBucket) != a.gcsClient.Bucket {
			a.clientForPodAndBucket(nil, a.localBucket).AbortOrphanLiveTails(a.cfg.Storage.BasePath, nil, 0, a.log)
		}
	}
}

func (a *HibernautAgent) maybeRetryMarkPodRestoreDone(ctx context.Context, pod *corev1.Pod, restoreID string) {
	if a == nil || pod == nil || pod.Annotations[annRestoreDone] == "true" {
		return
	}
	uid := string(pod.UID)
	now := time.Now()
	a.mu.Lock()
	if a.lastRestoreDoneRetry == nil {
		a.lastRestoreDoneRetry = make(map[string]time.Time)
	}
	if last := a.lastRestoreDoneRetry[uid]; !last.IsZero() && now.Sub(last) < 10*time.Second {
		a.mu.Unlock()
		return
	}
	a.lastRestoreDoneRetry[uid] = now
	a.mu.Unlock()
	snapID := strings.TrimSpace(strings.TrimPrefix(strings.TrimSpace(restoreID), pendingRestorePrefix))
	go func(p *corev1.Pod, sid string) {
		rCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), 5*time.Second)
		defer cancel()
		a.markPodRestoreDone(rCtx, p, sid)
	}(pod.DeepCopy(), snapID)
}

// maybeKeepGCSConnectionsWarm refreshes the WIF token cache and keeps HTTP/1.1 TLS
// keep-alive connections warm across all sharded GCS transports every 45s (within the
// 90s IdleConnTimeout) while at least one non-terminal Hibernaut-managed Pod is on this node.
func (a *HibernautAgent) maybeKeepGCSConnectionsWarm(ctx context.Context, pods []corev1.Pod) {
	if a == nil || a.gcsClient == nil || ctx.Err() != nil || a.hasAnyActiveCapture() {
		return
	}
	var targetPod *corev1.Pod
	for i := range pods {
		if pods[i].Status.Phase == corev1.PodRunning && isHibernautManagedPod(&pods[i]) && !isUnsupportedAgentPod(&pods[i]) {
			targetPod = &pods[i]
			break
		}
	}
	if targetPod == nil {
		for i := range pods {
			if isPodNonTerminal(&pods[i]) && isHibernautManagedPod(&pods[i]) && !isUnsupportedAgentPod(&pods[i]) {
				targetPod = &pods[i]
				break
			}
		}
	}
	if targetPod == nil {
		return
	}
	now := time.Now()
	a.mu.Lock()
	if a.gcsPrewarmInFlight || (!a.lastGCSPoolPrewarmAt.IsZero() && now.Sub(a.lastGCSPoolPrewarmAt) < 45*time.Second) {
		a.mu.Unlock()
		return
	}
	a.gcsPrewarmInFlight = true
	a.lastGCSPoolPrewarmAt = now
	a.mu.Unlock()

	warmClient := a.clientForPodAndBucket(targetPod, a.selectUploadBucket(targetPod))
	go func() {
		defer func() {
			a.mu.Lock()
			a.gcsPrewarmInFlight = false
			a.mu.Unlock()
		}()
		warmCtx, cancel := context.WithTimeout(ctx, 6*time.Second)
		defer cancel()
		warmConns := max(128, min(384, warmClient.Concurrency))
		if err := warmClient.PrewarmConnections(warmCtx, warmConns); err != nil && warmCtx.Err() == nil {
			a.log.V(1).Info("Periodic GCS connection pool keep-warm skipped", "bucket", warmClient.Bucket, "error", err)
		}
	}()
}

func (a *HibernautAgent) latchPreemptionDetectedAt() {
	if a == nil {
		return
	}
	a.mu.Lock()
	if a.preemptionDetectedAt.IsZero() {
		a.preemptionDetectedAt = time.Now()
	}
	a.mu.Unlock()
}

func (a *HibernautAgent) reconcileNode(ctx context.Context) {
	gcePreempted := a.checkGCEPreemption(ctx)
	hostShuttingDown := !gcePreempted && a.isHostShuttingDown(ctx)
	preempted := gcePreempted || hostShuttingDown
	if preempted {
		a.latchPreemptionDetectedAt()
		a.cordonNodeOnPreemption(ctx)
		a.cancelAllInflightDownloadsOnPreemption()
	} else {
		a.mu.Lock()
		a.preemptionDetectedAt = time.Time{}
		a.mu.Unlock()
		a.uncordonNodeIfRebootedAfterPreemption(ctx)
		a.maybeScheduleNodeGPUDriverReport(ctx)
	}
	pods, err := a.listLocalSpotPods(ctx)
	if err != nil {
		return
	}
	nonTerminalCount := 0
	for i := range pods {
		if isPodNonTerminal(&pods[i]) && isHibernautManagedPod(&pods[i]) && !isUnsupportedAgentPod(&pods[i]) {
			nonTerminalCount++
		}
	}
	a.syncShutdownInhibitor(nonTerminalCount > 0 || a.hasAnyActiveCapture())
	if !preempted && nonTerminalCount > 0 {
		a.maybeKeepGCSConnectionsWarm(ctx, pods)
	}

	for i := range pods {
		pod := &pods[i]
		if a.refuseUnsupportedAgentPod(pod, "reconcile") {
			continue
		}
		containerName := "trainer"
		if len(pod.Spec.Containers) > 0 && pod.Spec.Containers[0].Name != "" {
			containerName = pod.Spec.Containers[0].Name
		}

		// Step 2d & Step 5: While replacement pod is scheduled onto this node in PodPending
		// (pulling image or running hibernaut-restore-init), pre-stage committed chunks or
		// live-tail newly uploaded chunks from GCS in parallel with container startup.
		if pod.Status.Phase == corev1.PodPending {
			if preempted {
				continue
			}
			restoreID := strings.TrimSpace(pod.Annotations[annRestoreFrom])
			if restoreID != "" && pod.Annotations[annRestoreDone] != "true" && pod.Annotations["hibernaut.gke.io/cold-restarted"] != "true" {
				if strings.HasPrefix(restoreID, pendingRestorePrefix) {
					resolvedID, resolvedBucket, inProgID, inProgBucket, ready, shouldColdFallback := a.resolvePendingRestoreInfo(ctx, pod, restoreID)
					if !ready {
						if inProgID != "" && a.gcsClient != nil && a.isLiveTailEnabled(pod) && a.hasBackgroundStagingHeadroom(pod, inProgID) {
							if authErr := a.verifyAuthorizedRestoreSnapshot(ctx, pod, inProgID); authErr == nil {
								tailClient := a.clientForPodAndBucket(pod, inProgBucket)
								if a.checkPendingRemotePreflight(ctx, pod, tailClient, inProgID, containerName, "livetail") {
									tailClient.EnsureLiveTail(ctx, a.cfg.Storage.BasePath, inProgID, containerName, a.log)
								}
							}
						}
						continue
					}
					if shouldColdFallback {
						if expectedSnap := strings.TrimSpace(strings.TrimPrefix(restoreID, pendingRestorePrefix)); expectedSnap != "" && a.gcsClient != nil {
							a.gcsClient.AbortLiveTail(a.cfg.Storage.BasePath, expectedSnap, containerName, a.log)
						}
						continue
					}
					if resolvedID != "" && a.isPrestageEnabled(pod) && a.hasBackgroundStagingHeadroom(pod, resolvedID) {
						if authErr := a.verifyAuthorizedRestoreSnapshot(ctx, pod, resolvedID); authErr == nil {
							go a.prestageSnapshotAsync(pod.DeepCopy(), resolvedID, resolvedBucket, containerName)
						}
					}
				} else if a.isPrestageEnabled(pod) && a.hasBackgroundStagingHeadroom(pod, restoreID) {
					if authErr := a.verifyAuthorizedRestoreSnapshot(ctx, pod, restoreID); authErr == nil {
						snapBucket := a.resolveCommittedSnapshotBucket(ctx, pod, restoreID)
						go a.prestageSnapshotAsync(pod.DeepCopy(), restoreID, snapBucket, containerName)
					} else {
						a.log.Error(authErr, "Rejected unauthorized prestage snapshot on Pending pod", "pod", pod.Name, "restoreFrom", restoreID)
					}
				}
			}
			continue
		}

		if pod.Status.Phase != corev1.PodRunning {
			continue
		}

		restoreID := strings.TrimSpace(pod.Annotations[annRestoreFrom])
		podRestored := pod.Annotations[annRestoreDone] == "true"
		deferExitCheck := false
		if restoreID != "" && !podRestored && pod.Annotations["hibernaut.gke.io/cold-restarted"] != "true" {
			// If the pod already restored (for example after an agent restart or
			// transient markPodRestoreDone error), record live container identity before
			// retrying annRestoreDone and defer exit evaluation on that tick so a healthy
			// RestartCount > 0 pod cannot trigger the legacy unannotated fallback.
			if a.hasInMemoryCompletedRestore(string(pod.UID)) || a.isPodAlreadyRestored(ctx, pod) {
				uid := string(pod.UID)
				a.mu.Lock()
				if a.restoredPods == nil {
					a.restoredPods = make(map[string]bool)
				}
				if a.resumedAt == nil {
					a.resumedAt = make(map[string]time.Time)
				}
				a.restoredPods[uid] = true
				needRestoredAt := a.resumedAt[uid].IsZero()
				a.mu.Unlock()
				if needRestoredAt {
					resolvedTS := a.resolvePodRestoredAt(ctx, pod, nil)
					if resolvedTS.IsZero() {
						resolvedTS = time.Now()
					}
					a.mu.Lock()
					if a.resumedAt[uid].IsZero() {
						a.resumedAt[uid] = resolvedTS
					}
					a.mu.Unlock()
				}
				needContainerIdentity := strings.TrimSpace(pod.Annotations[workload.AnnotationRestoredContainer]) == "" &&
					a.getRestoredContainerIdentity(uid) == nil
				if needContainerIdentity {
					if a.ensureRestoredContainerIdentityFromLivePod(ctx, pod, containerName) {
						deferExitCheck = true
					}
				}
				podRestored = true
				a.maybeRetryMarkPodRestoreDone(ctx, pod, restoreID)
			} else {
				if strings.HasPrefix(restoreID, pendingRestorePrefix) {
					resolvedID, _, inProgID, inProgBucket, ready, shouldColdFallback := a.resolvePendingRestoreInfo(ctx, pod, restoreID)
					if !ready {
						a.writePodRestoreHeartbeat(ctx, pod, containerName, "pending_snapshot_commit")
						if !preempted && inProgID != "" && a.gcsClient != nil && a.isLiveTailEnabled(pod) {
							tailClient := a.clientForPodAndBucket(pod, inProgBucket)
							if a.checkPendingRemotePreflight(ctx, pod, tailClient, inProgID, containerName, "livetail") {
								tailClient.EnsureLiveTail(ctx, a.cfg.Storage.BasePath, inProgID, containerName, a.log)
							}
						}
						continue
					}
					if shouldColdFallback {
						expectedSnap := strings.TrimSpace(strings.TrimPrefix(restoreID, pendingRestorePrefix))
						if expectedSnap != "" && a.gcsClient != nil {
							a.gcsClient.AbortLiveTail(a.cfg.Storage.BasePath, expectedSnap, containerName, a.log)
						}
						go a.handlePendingCheckpointFailedFallback(context.Background(), pod.DeepCopy(), expectedSnap)
						continue
					}
					restoreID = resolvedID
				}
				go a.restorePodOnce(ctx, pod.DeepCopy(), restoreID)
				continue
			}
		}
		if restoreID != "" && podRestored && !deferExitCheck {
			cleanRestoreID := strings.TrimSpace(strings.TrimPrefix(restoreID, pendingRestorePrefix))
			if exited, exitCode, exitReason := a.hasRestoredContainerExited(pod, podRestored); exited {
				go a.handleRestoredPodContainerExit(context.Background(), pod.DeepCopy(), cleanRestoreID, exitCode, exitReason, preempted)
				continue
			}
		}

		trigger := preempted
		reason := "GCESpotPreemption"
		if hostShuttingDown && !gcePreempted {
			reason = "GracefulNodeShutdown"
		}
		if !trigger && pod.Annotations[annTriggerPreemption] == "true" {
			trigger = true
			reason = "SimulatedPreemption"
		}
		if !trigger {
			if target, ok := resolvePodMigrationTarget(pod); ok {
				if sm, err := a.getCachedHibernaut(ctx, pod.Namespace, target.HibernautName); err == nil {
					if sm.GetAnnotations()[annTriggerPreemption] == "true" {
						trigger = true
						reason = "SimulatedPreemption"
					}
				}
			}
		}

		if trigger {
			go a.capturePodOnce(context.Background(), pod, reason)
		} else {
			a.inspectRunningPodCuInterposeVersionSkew(ctx, pod, containerName)
			a.ensureRunningStatus(ctx, pod)
		}
	}
	a.recoverStrandedNVMLCollectorsIfIdle(ctx)
}

func isActiveGCEMaintenanceSignal(endpoint, rawBody string) bool {
	val := strings.ToUpper(strings.TrimSpace(rawBody))
	if val == "" || val == "NONE" || val == "FALSE" {
		return false
	}
	switch endpoint {
	case "/computeMetadata/v1/instance/preempted":
		return val == "TRUE"
	case "/computeMetadata/v1/instance/maintenance-event":
		return val == "TERMINATE_ON_HOST_MAINTENANCE" || val == "MIGRATE_ON_HOST_MAINTENANCE"
	case "/computeMetadata/v1/instance/upcoming-maintenance":
		if strings.Contains(val, "NONE") && !strings.Contains(val, "TERMINATE_ON_HOST_MAINTENANCE") && !strings.Contains(val, "MIGRATE_ON_HOST_MAINTENANCE") {
			return false
		}
		return strings.Contains(val, "TERMINATE_ON_HOST_MAINTENANCE") || strings.Contains(val, "MIGRATE_ON_HOST_MAINTENANCE")
	default:
		return false
	}
}

func (a *HibernautAgent) checkGCEPreemption(ctx context.Context) bool {
	if a != nil && a.gcsClient != nil && a.gcsClient.IsS3() && gceMetadataBaseURL == "http://169.254.169.254" {
		return false
	}
	base := strings.TrimRight(strings.TrimSpace(gceMetadataBaseURL), "/")
	if base == "" {
		return false
	}
	if ctx == nil {
		ctx = context.Background()
	}
	probeCtx, cancel := context.WithTimeout(ctx, 250*time.Millisecond)
	defer cancel()

	endpoints := []string{
		"/computeMetadata/v1/instance/preempted",
		"/computeMetadata/v1/instance/maintenance-event",
		"/computeMetadata/v1/instance/upcoming-maintenance",
	}
	client := &http.Client{Timeout: 250 * time.Millisecond}
	resCh := make(chan bool, len(endpoints))
	for _, ep := range endpoints {
		go func(endpoint string) {
			req, err := http.NewRequestWithContext(probeCtx, http.MethodGet, base+endpoint, nil)
			if err != nil {
				resCh <- false
				return
			}
			req.Header.Set("Metadata-Flavor", "Google")
			resp, err := client.Do(req)
			if err != nil {
				resCh <- false
				return
			}
			body, _ := io.ReadAll(io.LimitReader(resp.Body, 4096))
			_ = resp.Body.Close()
			if resp.StatusCode != http.StatusOK {
				resCh <- false
				return
			}
			resCh <- isActiveGCEMaintenanceSignal(endpoint, string(body))
		}(ep)
	}

	for range endpoints {
		if <-resCh {
			cancel()
			a.latchPreemptionDetectedAt()
			return true
		}
	}
	return false
}

func (a *HibernautAgent) readCachedHostBootID() string {
	if a == nil {
		return ""
	}
	a.bootIDOnce.Do(func() {
		if raw, err := os.ReadFile(hostBootIDPath); err == nil {
			a.cachedHostBootID = strings.TrimSpace(string(raw))
		}
	})
	return a.cachedHostBootID
}

func (a *HibernautAgent) effectiveBootID(node *corev1.Node) string {
	if cached := a.readCachedHostBootID(); cached != "" {
		return cached
	}
	if node != nil {
		return strings.TrimSpace(node.Status.NodeInfo.BootID)
	}
	return ""
}

func (a *HibernautAgent) cordonNodeOnPreemption(ctx context.Context) {
	if cachedBoot := a.readCachedHostBootID(); cachedBoot != "" {
		a.mu.Lock()
		alreadyCordoned := a.cordonedBootID == cachedBoot
		a.mu.Unlock()
		if alreadyCordoned {
			return
		}
	}
	node, err := a.clientset.CoreV1().Nodes().Get(ctx, a.cfg.NodeName, metav1.GetOptions{})
	if err != nil {
		return
	}
	bootID := a.effectiveBootID(node)
	if node.Spec.Unschedulable && node.Annotations["hibernaut.gke.io/preempted-boot-id"] == bootID {
		a.mu.Lock()
		a.cordonedBootID = bootID
		a.uncordonCheckedBoot = false
		a.mu.Unlock()
		return
	}
	if a.useControllerProxy() {
		if _, pErr := a.callControllerAgentAction(ctx, internalauth.AgentActionRequest{
			Action:     internalauth.ActionCordonNode,
			Preempting: true,
		}); pErr == nil {
			a.mu.Lock()
			if bootID != "" {
				a.cordonedBootID = bootID
			}
			a.uncordonCheckedBoot = false
			a.mu.Unlock()
			a.log.Info("Cordoned preempting Spot node via controller proxy", "node", a.cfg.NodeName, "bootID", bootID)
		} else {
			a.log.Error(pErr, "Controller proxy cordonNodeOnPreemption failed", "node", a.cfg.NodeName)
		}
		return
	}
	node.Spec.Unschedulable = true
	if node.Annotations == nil {
		node.Annotations = map[string]string{}
	}
	node.Annotations["hibernaut.gke.io/preempted-at"] = time.Now().UTC().Format(time.RFC3339)
	node.Annotations["hibernaut.gke.io/preempted-boot-id"] = bootID
	if _, uErr := a.clientset.CoreV1().Nodes().Update(ctx, node, metav1.UpdateOptions{}); uErr == nil {
		a.mu.Lock()
		if bootID != "" {
			a.cordonedBootID = bootID
		}
		a.uncordonCheckedBoot = false
		a.mu.Unlock()
		a.log.Info("Cordoned preempting Spot node so replacement pods schedule onto healthy nodes", "node", a.cfg.NodeName, "bootID", bootID)
	}
}

func isNodeReadyForUncordon(node *corev1.Node) bool {
	if node == nil {
		return false
	}
	if len(node.Status.Conditions) == 0 {
		return true
	}
	for _, cond := range node.Status.Conditions {
		if cond.Type == corev1.NodeReady {
			return cond.Status == corev1.ConditionTrue
		}
	}
	return false
}

func (a *HibernautAgent) uncordonNodeIfRebootedAfterPreemption(ctx context.Context) {
	a.mu.Lock()
	alreadyChecked := a.uncordonCheckedBoot
	a.mu.Unlock()
	if alreadyChecked {
		return
	}
	node, err := a.clientset.CoreV1().Nodes().Get(ctx, a.cfg.NodeName, metav1.GetOptions{})
	if err != nil {
		return
	}
	if !node.Spec.Unschedulable {
		a.mu.Lock()
		a.uncordonCheckedBoot = true
		a.mu.Unlock()
		return
	}
	preemptedAt := strings.TrimSpace(node.Annotations["hibernaut.gke.io/preempted-at"])
	hasPreemptLabel := node.Labels != nil && node.Labels["hibernaut.gke.io/preempting"] == "true"
	if preemptedAt == "" && !hasPreemptLabel {
		a.mu.Lock()
		a.uncordonCheckedBoot = true
		a.mu.Unlock()
		return
	}
	bootID := a.effectiveBootID(node)
	preemptedBootID := strings.TrimSpace(node.Annotations["hibernaut.gke.io/preempted-boot-id"])
	if preemptedBootID != "" && preemptedBootID == bootID {
		return
	}
	if preemptedBootID == "" && preemptedAt != "" {
		if ts, pErr := time.Parse(time.RFC3339, preemptedAt); pErr == nil && time.Since(ts) < 3*time.Minute {
			return
		}
	}
	if !isNodeReadyForUncordon(node) {
		return
	}
	if a.useControllerProxy() {
		if _, pErr := a.callControllerAgentAction(ctx, internalauth.AgentActionRequest{
			Action: internalauth.ActionUncordonNode,
		}); pErr == nil {
			a.mu.Lock()
			a.uncordonCheckedBoot = true
			a.cordonedBootID = ""
			a.mu.Unlock()
			a.log.Info("Uncordoned Spot node after post-preemption reboot via controller proxy", "node", a.cfg.NodeName, "newBootID", bootID, "oldBootID", preemptedBootID)
		} else {
			a.log.Error(pErr, "Controller proxy uncordonNodeIfRebootedAfterPreemption failed", "node", a.cfg.NodeName)
		}
		return
	}
	node.Spec.Unschedulable = false
	if node.Labels != nil {
		delete(node.Labels, "hibernaut.gke.io/preempting")
	}
	delete(node.Annotations, "hibernaut.gke.io/preempted-at")
	delete(node.Annotations, "hibernaut.gke.io/preempted-boot-id")
	if _, uErr := a.clientset.CoreV1().Nodes().Update(ctx, node, metav1.UpdateOptions{}); uErr == nil {
		a.mu.Lock()
		a.uncordonCheckedBoot = true
		a.cordonedBootID = ""
		a.mu.Unlock()
		a.log.Info("Uncordoned Spot node after post-preemption reboot into healthy instance", "node", a.cfg.NodeName, "newBootID", bootID, "oldBootID", preemptedBootID)
	}
}

func (a *HibernautAgent) listLocalSpotPods(ctx context.Context) ([]corev1.Pod, error) {
	if a != nil && a.podLister != nil && a.podInformerSynced != nil && a.podInformerSynced() {
		cached, err := a.podLister.List(labels.SelectorFromSet(labels.Set{labelEnabled: "true"}))
		if err == nil {
			out := make([]corev1.Pod, 0, len(cached))
			for _, p := range cached {
				if p == nil || p.Spec.NodeName != a.cfg.NodeName {
					continue
				}
				if isHibernautManagedPod(p) {
					out = append(out, *p.DeepCopy())
				}
			}
			return out, nil
		}
	}
	list, err := a.clientset.CoreV1().Pods("").List(ctx, metav1.ListOptions{
		FieldSelector: "spec.nodeName=" + a.cfg.NodeName,
		LabelSelector: labelEnabled + "=true",
	})
	if err != nil {
		return nil, err
	}
	out := make([]corev1.Pod, 0, len(list.Items))
	for i := range list.Items {
		if isHibernautManagedPod(&list.Items[i]) {
			out = append(out, list.Items[i])
		}
	}
	return out, nil
}

func (a *HibernautAgent) isHostShuttingDown(ctx context.Context) bool {
	if schedPath := strings.TrimSpace(hostSystemdShutdownScheduledPath); schedPath != "" {
		if _, err := os.Stat(schedPath); err == nil {
			return true
		}
	}
	if a != nil && a.clientset != nil && a.effectiveNodeName() != "" {
		nodeCtx, cancel := context.WithTimeout(ctx, 1*time.Second)
		node, err := a.clientset.CoreV1().Nodes().Get(nodeCtx, a.effectiveNodeName(), metav1.GetOptions{})
		cancel()
		if err == nil && node != nil {
			if node.DeletionTimestamp != nil {
				return true
			}
			if node.Labels != nil && node.Labels["hibernaut.gke.io/preempting"] == "true" {
				return true
			}
			bootID := a.effectiveBootID(node)
			if bootID != "" && strings.TrimSpace(node.Annotations["hibernaut.gke.io/preempted-boot-id"]) == bootID {
				return true
			}
			for _, taint := range node.Spec.Taints {
				switch strings.TrimSpace(taint.Key) {
				case "karpenter.sh/disrupted",
					"node.kubernetes.io/out-of-service",
					"cloud.google.com/impending-node-termination",
					"cloud.google.com/gke-spot-termination",
					"cloud.google.com/gke-preempted":
					return true
				}
			}
			for _, cond := range node.Status.Conditions {
				if (strings.Contains(strings.ToLower(string(cond.Type)), "preempt") ||
					strings.Contains(strings.ToLower(cond.Reason), "shutdown") ||
					strings.Contains(strings.ToLower(cond.Reason), "preempt")) &&
					cond.Status == corev1.ConditionTrue {
					return true
				}
			}
		}
	}
	if hostSystemStateStoppingFn != nil && hostSystemStateStoppingFn(ctx) {
		return true
	}
	return false
}

func (a *HibernautAgent) hasDetectedPreemption() bool {
	if a == nil {
		return false
	}
	a.mu.Lock()
	defer a.mu.Unlock()
	return !a.preemptionDetectedAt.IsZero()
}

func (a *HibernautAgent) isPreemptionOrShutdownActive(ctx context.Context) bool {
	if a == nil {
		return false
	}
	if a.hasDetectedPreemption() {
		return true
	}
	return a.isHostShuttingDown(ctx)
}

func hasKubeletShutdownDisruption(pod *corev1.Pod) bool {
	if pod == nil {
		return false
	}
	podReason := strings.TrimSpace(pod.Status.Reason)
	if strings.EqualFold(podReason, "Evicted") {
		return false
	}
	if strings.EqualFold(podReason, "TerminationByKubelet") || strings.EqualFold(podReason, "Shutdown") {
		return true
	}
	for _, cond := range pod.Status.Conditions {
		if cond.Status != corev1.ConditionTrue {
			continue
		}
		if strings.EqualFold(strings.TrimSpace(cond.Reason), "TerminationByKubelet") {
			return true
		}
	}
	return false
}

func hasNonShutdownDisruptionCondition(pod *corev1.Pod) bool {
	if pod == nil || hasKubeletShutdownDisruption(pod) {
		return false
	}
	for _, cond := range pod.Status.Conditions {
		if cond.Status != corev1.ConditionTrue {
			continue
		}
		if strings.EqualFold(strings.TrimSpace(cond.Reason), "TerminationByKubelet") {
			continue
		}
		if cond.Type == corev1.DisruptionTarget || cond.Type == corev1.PodConditionType("TerminationTarget") {
			return true
		}
	}
	return false
}

func hasPodTerminationTargetCondition(pod *corev1.Pod) bool {
	if pod == nil || hasKubeletShutdownDisruption(pod) {
		return false
	}
	for _, cond := range pod.Status.Conditions {
		if cond.Status != corev1.ConditionTrue {
			continue
		}
		if cond.Type == corev1.PodConditionType("TerminationTarget") {
			return true
		}
	}
	return false
}

func isAgentKueueShortHexHash(s string) bool {
	if len(s) != 5 {
		return false
	}
	for i := 0; i < len(s); i++ {
		ch := s[i]
		if !((ch >= '0' && ch <= '9') || (ch >= 'a' && ch <= 'f')) {
			return false
		}
	}
	return true
}

func isAgentNonControllerKueueWorkloadOwnerRef(ref metav1.OwnerReference) bool {
	if ref.Controller != nil && *ref.Controller {
		return false
	}
	apiVer := strings.TrimSpace(ref.APIVersion)
	return ref.Kind == "Workload" && (apiVer == "kueue.x-k8s.io" || strings.HasPrefix(apiVer, "kueue.x-k8s.io/"))
}

func agentPodEffectiveOwnerRef(pod *corev1.Pod) *metav1.OwnerReference {
	if pod == nil {
		return nil
	}
	if ctrlRef := metav1.GetControllerOfNoCopy(pod); ctrlRef != nil {
		if ctrlRef.UID != "" && ctrlRef.UID != pod.UID {
			return ctrlRef
		}
		return nil
	}
	for i := range pod.OwnerReferences {
		ref := &pod.OwnerReferences[i]
		if isAgentNonControllerKueueWorkloadOwnerRef(*ref) {
			continue
		}
		if ref.UID != "" && ref.UID != pod.UID {
			return ref
		}
	}
	return nil
}

func matchesAgentPodKueueWorkload(wl *unstructured.Unstructured, pod *corev1.Pod) bool {
	if wl == nil || pod == nil {
		return false
	}
	target, _ := resolvePodMigrationTarget(pod)
	wlLabels := wl.GetLabels()
	wlAnns := wl.GetAnnotations()
	wlJobUID := strings.TrimSpace(wlLabels["kueue.x-k8s.io/job-uid"])
	prebuilt := strings.TrimSpace(pod.Labels[workload.LabelKueuePrebuiltWorkload])
	effRef := agentPodEffectiveOwnerRef(pod)
	var ownerUID k8stypes.UID
	var ownerKind, ownerName string
	if effRef != nil {
		ownerUID = effRef.UID
		ownerKind = effRef.Kind
		ownerName = effRef.Name
	}

	if target.WorkloadKind == "" || target.WorkloadKind == workload.KindPod {
		hasVerifiedOwnerMatch := false
		hasForeignNonPodOwner := false
		hasPodOwnerRef := false
		for _, ref := range wl.GetOwnerReferences() {
			if ref.Kind == workload.KindPod {
				hasPodOwnerRef = true
				if pod.UID != "" && ref.UID != "" {
					if ref.UID == pod.UID || (ownerUID != "" && ref.UID == ownerUID) {
						hasVerifiedOwnerMatch = true
						break
					}
					continue
				}
				if (pod.UID != "" && ref.UID == pod.UID) ||
					(ownerUID != "" && ref.UID == ownerUID) ||
					(pod.Name != "" && ref.Name == pod.Name) {
					hasVerifiedOwnerMatch = true
					break
				}
			} else if ownerUID != "" && ref.UID == ownerUID {
				hasVerifiedOwnerMatch = true
				break
			} else {
				hasForeignNonPodOwner = true
			}
		}
		if hasVerifiedOwnerMatch {
			return true
		}
		pgName := strings.TrimSpace(pod.Labels[workload.LabelKueuePodGroupName])
		if pgName != "" && !hasForeignNonPodOwner {
			foreignJobUID := wlJobUID != "" &&
				wlJobUID != "unknown" &&
				(pod.UID == "" || wlJobUID != string(pod.UID)) &&
				(ownerUID == "" || wlJobUID != string(ownerUID))
			if !foreignJobUID {
				wlName := wl.GetName()
				hasPGMetadata := strings.TrimSpace(wlLabels[workload.LabelKueuePodGroupName]) == pgName ||
					strings.TrimSpace(wlAnns[workload.LabelKueuePodGroupName]) == pgName
				if hasPGMetadata {
					return true
				}
				foreignSinglePodOwner := hasPodOwnerRef && wlJobUID != "unknown"
				if !foreignSinglePodOwner {
					if wlName == pgName {
						return true
					}
					if suffix, ok := strings.CutPrefix(wlName, "pod-"+pgName+"-"); ok && isAgentKueueShortHexHash(suffix) {
						return true
					}
				}
			}
		}
		if prebuilt != "" && wl.GetName() == prebuilt {
			return false
		}
		if wlJobUID != "" {
			if (pod.UID != "" && wlJobUID == string(pod.UID)) ||
				(ownerUID != "" && wlJobUID == string(ownerUID)) {
				return true
			}
		}
		return false
	}

	if prebuilt != "" && wl.GetName() == prebuilt {
		if wlJobUID != "" && (ownerUID == "" || wlJobUID != string(ownerUID)) {
			return false
		}
		for _, ref := range wl.GetOwnerReferences() {
			if ref.UID != "" && ownerUID != "" && ref.UID != ownerUID {
				return false
			}
			if (ref.Kind != "" && ownerKind != "" && ref.Kind != ownerKind) ||
				(ref.Name != "" && ownerName != "" && ref.Name != ownerName) {
				return false
			}
		}
		return true
	}
	if ownerUID != "" && wlJobUID == string(ownerUID) {
		return true
	}
	for _, ref := range wl.GetOwnerReferences() {
		if ownerUID != "" && ref.UID != "" && ref.UID == ownerUID {
			return true
		}
	}
	return false
}

func (a *HibernautAgent) hasLiveKueueWorkloadEvictedForPod(ctx context.Context, pod *corev1.Pod) bool {
	if a == nil || a.dynClient == nil || pod == nil {
		return false
	}
	var items []unstructured.Unstructured
	func() {
		defer func() {
			_ = recover()
		}()
		qCtx, cancel := context.WithTimeout(ctx, time.Second)
		defer cancel()
		for _, gvr := range []schema.GroupVersionResource{kueueWorkloadV1Beta2GVR, kueueWorkloadGVR} {
			if wlList, err := a.dynClient.Resource(gvr).Namespace(pod.Namespace).List(qCtx, metav1.ListOptions{}); err == nil && wlList != nil {
				items = append(items, wlList.Items...)
				break
			}
		}
	}()
	if len(items) == 0 {
		return false
	}
	for i := range items {
		wl := &items[i]
		if wl.GetDeletionTimestamp() != nil || !isUnstructuredConditionTrue(wl, "Evicted") {
			continue
		}
		if matchesAgentPodKueueWorkload(wl, pod) {
			return true
		}
	}
	return false
}

func hasPodDisruptionTargetCondition(pod *corev1.Pod) bool {
	if pod == nil {
		return false
	}
	if hasKubeletShutdownDisruption(pod) {
		return true
	}
	for _, cond := range pod.Status.Conditions {
		if cond.Status != corev1.ConditionTrue {
			continue
		}
		// Standard Kubernetes eviction/preemption stamps DisruptionTarget; upstream Kueue's
		// Pod/PodGroup integration stamps TerminationTarget (for example WorkloadEvictedDueToPreempted).
		if cond.Type == corev1.DisruptionTarget || cond.Type == corev1.PodConditionType("TerminationTarget") {
			return true
		}
	}
	return false
}

func parseAgentPodOrdinal(name string) (int, bool) {
	idx := strings.LastIndexByte(strings.TrimSpace(name), '-')
	if idx <= 0 || idx >= len(name)-1 {
		return 0, false
	}
	ord, err := strconv.Atoi(name[idx+1:])
	if err != nil || ord < 0 {
		return 0, false
	}
	return ord, true
}

func isUnstructuredConditionTrue(obj *unstructured.Unstructured, condType string) bool {
	conds, _, _ := unstructured.NestedSlice(obj.Object, "status", "conditions")
	for _, raw := range conds {
		cm, ok := raw.(map[string]interface{})
		if !ok {
			continue
		}
		t, _ := cm["type"].(string)
		s, _ := cm["status"].(string)
		if t == condType && s == "True" {
			return true
		}
	}
	return false
}

func (a *HibernautAgent) hasInMemoryCompletedRestore(podUID string) bool {
	if a == nil || podUID == "" {
		return false
	}
	a.mu.Lock()
	defer a.mu.Unlock()
	return !a.resumedAt[podUID].IsZero()
}

func isUnrestoredPlaceholderPod(pod *corev1.Pod, hasInMemoryRestore bool) bool {
	if pod == nil || hasInMemoryRestore {
		return false
	}
	if strings.TrimSpace(pod.Annotations[annRestoreDone]) != "" {
		return false
	}
	if strings.TrimSpace(pod.Annotations[annRestoreFrom]) != "" {
		return true
	}
	for i := range pod.Spec.Containers {
		for _, arg := range pod.Spec.Containers[i].Command {
			if strings.Contains(arg, "snapshot-restore-proxy") {
				return true
			}
		}
	}
	return false
}

// classifyCaptureIntent distinguishes GCE Spot VM Preemption, Kueue Priority Preemption /
// Suspension / MultiKueue Cross-Cluster Eviction, and normal user deletion.
func (a *HibernautAgent) classifyCaptureIntent(ctx context.Context, pod *corev1.Pod, reason string) captureIntent {
	if a.refuseUnsupportedAgentPod(pod, "capture-intent") {
		return captureIntent{shouldCapture: false}
	}
	gcePreempting := a.checkGCEPreemption(ctx) || reason == "GCESpotPreemption"
	simPreempt := pod.Annotations[annTriggerPreemption] == "true" || reason == "SimulatedPreemption"

	target, hasTarget := resolvePodMigrationTarget(pod)
	var sm *unstructured.Unstructured
	if hasTarget && a.dynClient != nil {
		if fetched, err := a.dynClient.Resource(hibernautGVR).Namespace(pod.Namespace).Get(ctx, target.HibernautName, metav1.GetOptions{}); err == nil {
			sm = fetched
			if sm.GetAnnotations()[annTriggerPreemption] == "true" {
				simPreempt = true
			}
		}
	}

	// Refresh live Pod metadata upfront so terminal phase and placeholder checks see
	// up-to-date annotations (such as hibernaut.gke.io/restored) and DeletionTimestamp.
	livePod := pod
	if a.clientset != nil && pod != nil {
		if fetchedPod, pErr := a.clientset.CoreV1().Pods(pod.Namespace).Get(ctx, pod.Name, metav1.GetOptions{}); pErr == nil && fetchedPod != nil {
			livePod = fetchedPod
			if a.refuseUnsupportedAgentPod(livePod, "capture-intent") {
				return captureIntent{shouldCapture: false}
			}
		}
	}
	if livePod != nil && livePod.Annotations[annTriggerPreemption] == "true" {
		simPreempt = true
	}

	if sm != nil {
		smPhase, _, _ := unstructured.NestedString(sm.Object, "status", "phase")
		if smPhase == "Completed" || smPhase == "Failed" {
			a.log.Info("Skipping capture because Hibernaut CR is already in terminal phase",
				"pod", pod.Name, "hibernaut", target.HibernautName, "phase", smPhase, "reason", reason)
			return captureIntent{shouldCapture: false}
		}
	}
	alreadyRestored := livePod != nil && (a.hasInMemoryCompletedRestore(string(livePod.UID)) || a.isPodAlreadyRestored(ctx, livePod))
	if livePod != nil && isUnrestoredPlaceholderPod(livePod, alreadyRestored) {
		a.log.Info("Skipping capture for un-restored placeholder pod",
			"pod", livePod.Name, "restoreFrom", livePod.Annotations[annRestoreFrom], "reason", reason)
		return captureIntent{shouldCapture: false}
	}

	disownForMigrating := !isControllerlessKindPod(livePod)

	if gcePreempting {
		return captureIntent{
			shouldCapture:  true,
			isKueueSuspend: false,
			disownPod:      disownForMigrating,
			preemptedNode:  a.effectiveNodeName(),
			postPhase:      "Migrating",
			reasonLabel:    cmp.Or(reason, "GCESpotPreemption"),
		}
	}
	// (a): SimulatedPreemption (trigger-preemption) must NOT set preemptedNode or cordon
	// the healthy GPU node.
	if simPreempt {
		return captureIntent{
			shouldCapture:  true,
			isKueueSuspend: false,
			disownPod:      disownForMigrating,
			preemptedNode:  "",
			postPhase:      "Migrating",
			reasonLabel:    "SimulatedPreemption",
		}
	}

	// Fast path for verified host shutdown (for example DWS Flex-Start
	// maxRunDuration expiry or Spot GracefulNodeShutdown before GCE metadata or Pod
	// DeletionTimestamp propagates).
	if livePod.DeletionTimestamp == nil && (a.isHostShuttingDown(ctx) || hasKubeletShutdownDisruption(livePod)) {
		return captureIntent{
			shouldCapture:  true,
			isKueueSuspend: false,
			disownPod:      disownForMigrating,
			preemptedNode:  a.effectiveNodeName(),
			postPhase:      "Migrating",
			reasonLabel:    cmp.Or(reason, "GracefulNodeShutdown"),
		}
	}

	if !hasTarget {
		if livePod.DeletionTimestamp == nil && prestopShutdownRepollDelay > 0 {
			_ = sleepAgentWithContext(ctx, prestopShutdownRepollDelay)
			if a.checkGCEPreemption(ctx) || a.isHostShuttingDown(ctx) || hasKubeletShutdownDisruption(livePod) {
				return captureIntent{
					shouldCapture:  true,
					isKueueSuspend: false,
					disownPod:      disownForMigrating,
					preemptedNode:  a.effectiveNodeName(),
					postPhase:      "Migrating",
					reasonLabel:    cmp.Or(reason, "GracefulNodeShutdown"),
				}
			}
		}
		return captureIntent{shouldCapture: false}
	}

	if sm != nil {
		if sm.GetAnnotations()[workload.AnnotationPurgeOnDelete] == "true" || sm.GetLabels()[workload.AnnotationPurgeOnDelete] == "true" {
			return captureIntent{shouldCapture: false}
		}
	}
	if livePod.Annotations[workload.AnnotationPurgeOnDelete] == "true" || livePod.Labels[workload.AnnotationPurgeOnDelete] == "true" {
		return captureIntent{shouldCapture: false}
	}

	// Inspect root workload (JobSet, PyTorchJob, standalone Job, StatefulSet, or Pod)
	// to distinguish Kueue suspension / MultiKueue mirror eviction from normal user deletion.
	rootFound := false
	rootDeleting := false
	rootCompleted := false
	rootSuspended := false
	standalonePodUnmarkedDelete := false
	crossCluster := livePod.Annotations[workload.AnnotationCrossCluster] == "true" ||
		livePod.Labels[workload.LabelCrossCluster] == "true" ||
		livePod.Labels[workload.LabelKueuePrebuiltWorkload] != ""
	smKueueEvicted := false
	if sm != nil && sm.Object != nil {
		smCross, _, _ := unstructured.NestedBool(sm.Object, "status", "crossCluster")
		smPrebuilt, _, _ := unstructured.NestedString(sm.Object, "spec", "prebuiltWorkloadName")
		if smCross || strings.TrimSpace(smPrebuilt) != "" {
			crossCluster = true
		}
		smKueueEvicted, _, _ = unstructured.NestedBool(sm.Object, "status", "kueueEvicted")
	}

	switch target.WorkloadKind {
	case workload.KindJobSet:
		js, err := a.dynClient.Resource(jobSetGVR).Namespace(pod.Namespace).Get(ctx, target.WorkloadName, metav1.GetOptions{})
		if err == nil {
			rootFound = true
			rootDeleting = js.GetDeletionTimestamp() != nil
			termState, _, _ := unstructured.NestedString(js.Object, "status", "terminalState")
			rootCompleted = termState == "Completed" || isUnstructuredConditionTrue(js, "Completed")
			rootSuspended, _, _ = unstructured.NestedBool(js.Object, "spec", "suspend")
			if js.GetAnnotations()[workload.AnnotationCrossCluster] == "true" ||
				js.GetLabels()[workload.LabelCrossCluster] == "true" ||
				js.GetLabels()[workload.LabelKueuePrebuiltWorkload] != "" {
				crossCluster = true
			}
			if js.GetAnnotations()[workload.AnnotationPurgeOnDelete] == "true" {
				return captureIntent{shouldCapture: false}
			}
		} else if !apierrors.IsNotFound(err) {
			rootFound = true
		}
	case workload.KindPyTorchJob:
		ptj, err := a.dynClient.Resource(pyTorchJobGVR).Namespace(pod.Namespace).Get(ctx, target.WorkloadName, metav1.GetOptions{})
		if err == nil {
			rootFound = true
			rootDeleting = ptj.GetDeletionTimestamp() != nil
			rootCompleted = isUnstructuredConditionTrue(ptj, "Succeeded")
			rootSuspended, _, _ = unstructured.NestedBool(ptj.Object, "spec", "runPolicy", "suspend")
			if ptj.GetAnnotations()[workload.AnnotationCrossCluster] == "true" ||
				ptj.GetLabels()[workload.LabelCrossCluster] == "true" ||
				ptj.GetLabels()[workload.LabelKueuePrebuiltWorkload] != "" {
				crossCluster = true
			}
			if ptj.GetAnnotations()[workload.AnnotationPurgeOnDelete] == "true" {
				return captureIntent{shouldCapture: false}
			}
		} else if !apierrors.IsNotFound(err) {
			rootFound = true
		}
	case workload.KindJob:
		job, err := a.clientset.BatchV1().Jobs(pod.Namespace).Get(ctx, target.WorkloadName, metav1.GetOptions{})
		if err == nil {
			rootFound = true
			rootDeleting = job.DeletionTimestamp != nil
			completions := int32(ptr.Deref(job.Spec.Completions, 1))
			if completions <= 0 {
				completions = 1
			}
			rootCompleted = job.Status.Succeeded >= completions
			rootSuspended = ptr.Deref(job.Spec.Suspend, false)
			for _, cond := range job.Status.Conditions {
				if cond.Type == batchv1.JobComplete && cond.Status == corev1.ConditionTrue {
					rootCompleted = true
				}
			}
			if job.Annotations[workload.AnnotationCrossCluster] == "true" ||
				job.Labels[workload.LabelCrossCluster] == "true" ||
				job.Labels[workload.LabelKueuePrebuiltWorkload] != "" {
				crossCluster = true
			}
			if job.Annotations[workload.AnnotationPurgeOnDelete] == "true" {
				return captureIntent{shouldCapture: false}
			}
		} else if !apierrors.IsNotFound(err) {
			rootFound = true
		}
	case workload.KindStatefulSet:
		if a.clientset != nil {
			sts, err := a.clientset.AppsV1().StatefulSets(pod.Namespace).Get(ctx, target.WorkloadName, metav1.GetOptions{})
			if err == nil && sts != nil {
				rootFound = true
				rootDeleting = sts.DeletionTimestamp != nil
				if sts.Annotations[workload.AnnotationPurgeOnDelete] == "true" {
					return captureIntent{shouldCapture: false}
				}
				if sts.Annotations[workload.AnnotationCrossCluster] == "true" ||
					sts.Labels[workload.LabelCrossCluster] == "true" {
					crossCluster = true
				}
				reps := int32(ptr.Deref(sts.Spec.Replicas, 1))
				if ord, okOrd := parseAgentPodOrdinal(pod.Name); (okOrd && int32(ord) >= reps) || reps <= 0 {
					if sts.Annotations["hibernaut.gke.io/checkpoint-on-scale-down"] != "true" {
						return captureIntent{shouldCapture: false}
					}
					rootSuspended = true
				}
			} else if !apierrors.IsNotFound(err) {
				rootFound = true
			}
		}
	case workload.KindPod:
		// Standalone Pod, Kueue PodGroup Pod, or custom-CRD-owned Pod with hibernaut.gke.io/workload-key:
		// distinguish Spot/node shutdown, Kueue eviction, and parent custom-CRD deletion.
		rootFound = true
		if livePod.Annotations[workload.AnnotationPurgeOnDelete] == "true" {
			return captureIntent{shouldCapture: false}
		}
		if livePod.Status.Phase == corev1.PodSucceeded {
			rootCompleted = true
			break
		}
		hostShutdown := a.isHostShuttingDown(ctx) || hasKubeletShutdownDisruption(livePod)
		isKueueEviction := (!hostShutdown && hasPodTerminationTargetCondition(livePod)) ||
			smKueueEvicted ||
			(sm != nil && sm.GetAnnotations()[workload.AnnotationKueuePreempted] == "true") ||
			a.hasLiveKueueWorkloadEvictedForPod(ctx, livePod)
		hasExplicitEviction := isKueueEviction ||
			(!hostShutdown && hasNonShutdownDisruptionCondition(livePod)) ||
			livePod.Annotations["hibernaut.gke.io/evicted"] == "true"

		if ownerRef := metav1.GetControllerOfNoCopy(livePod); ownerRef != nil && a.dynClient != nil && !crossCluster {
			parentGVR, _ := apimeta.UnsafeGuessKindToResource(schema.FromAPIVersionAndKind(ownerRef.APIVersion, ownerRef.Kind))
			parentObj, err := a.dynClient.Resource(parentGVR).Namespace(pod.Namespace).Get(ctx, ownerRef.Name, metav1.GetOptions{})
			if err == nil && parentObj != nil {
				if ownerRef.UID != "" && parentObj.GetUID() != "" && parentObj.GetUID() != ownerRef.UID {
					rootFound = false
				} else {
					rootFound = true
					rootDeleting = parentObj.GetDeletionTimestamp() != nil
					if parentObj.GetAnnotations()[workload.AnnotationPurgeOnDelete] == "true" {
						return captureIntent{shouldCapture: false}
					}
					if parentObj.GetAnnotations()[workload.AnnotationCrossCluster] == "true" ||
						parentObj.GetLabels()[workload.LabelCrossCluster] == "true" ||
						parentObj.GetLabels()[workload.LabelKueuePrebuiltWorkload] != "" {
						crossCluster = true
					}
					if isUnstructuredConditionTrue(parentObj, "Completed") || isUnstructuredConditionTrue(parentObj, "Succeeded") {
						rootCompleted = true
					}
					parentSuspended := false
					if specMap, ok := parentObj.Object["spec"].(map[string]interface{}); ok && specMap != nil {
						if s, ok := specMap["suspend"].(bool); ok && s {
							parentSuspended = true
						}
						if rp, ok := specMap["runPolicy"].(map[string]interface{}); ok && rp != nil {
							if s, ok := rp["suspend"].(bool); ok && s {
								parentSuspended = true
							}
						}
					}
					if !hostShutdown && (parentSuspended || isKueueEviction || (livePod.DeletionTimestamp != nil && crossCluster)) {
						rootSuspended = true
					}
				}
			} else if apierrors.IsNotFound(err) || apierrors.IsForbidden(err) || apimeta.IsNoMatchError(err) {
				if hostShutdown {
					rootFound = true
				} else if isKueueEviction {
					rootFound = true
					rootSuspended = true
				} else if hasExplicitEviction && !apierrors.IsNotFound(err) {
					rootFound = true
					rootSuspended = false
				} else if livePod.DeletionTimestamp != nil {
					rootFound = false
				}
			} else {
				rootFound = true
				if !hostShutdown && isKueueEviction {
					rootSuspended = true
				}
			}
		} else {
			if !hostShutdown && (hasExplicitEviction || (livePod.DeletionTimestamp != nil && (crossCluster || metav1.GetControllerOfNoCopy(livePod) != nil))) {
				rootSuspended = true
			} else if !hostShutdown {
				standalonePodUnmarkedDelete = true
			}
		}
	default:
		rootFound = true
	}

	if rootCompleted {
		return captureIntent{shouldCapture: false}
	}

	// If the root workload is being deleted (or already gone) and is NOT a MultiKueue mirror /
	// cross-cluster continuation workload, skip capture immediately so `kubectl delete` exits
	// in <10ms without wasting a checkpoint.
	if (!rootFound || rootDeleting) && !crossCluster {
		a.log.Info("Skipping preStop checkpoint because parent workload is being deleted",
			"pod", pod.Name,
			"workloadKind", target.WorkloadKind,
			"workloadName", target.WorkloadName,
		)
		return captureIntent{shouldCapture: false}
	}

	// Verified node shutdown / preemption takes precedence over Kueue suspension and PodEviction
	// even when DeletionTimestamp != nil (for example Karpenter/Spot taint drain or Kubelet
	// GracefulNodeShutdown TerminationByKubelet), cordoning the dying GPU node and migrating.
	if a.isHostShuttingDown(ctx) || hasKubeletShutdownDisruption(livePod) {
		return captureIntent{
			shouldCapture:  true,
			isKueueSuspend: false,
			disownPod:      disownForMigrating,
			preemptedNode:  a.effectiveNodeName(),
			postPhase:      "Migrating",
			reasonLabel:    cmp.Or(reason, "GracefulNodeShutdown"),
		}
	}

	isMultiKueueDeleting := crossCluster && (!rootFound || rootDeleting)

	// Kueue priority preemption / suspension (`spec.suspend = true`) or MultiKueue mirror eviction:
	// checkpoint GPU + CPU state to GCS, do NOT cordon the healthy GPU node, and transition to Suspended.
	if rootSuspended || isMultiKueueDeleting || smKueueEvicted {
		evLabel := "KueuePreemption"
		if isMultiKueueDeleting {
			evLabel = "MultiKueueEviction"
		}
		return captureIntent{
			shouldCapture:  true,
			isKueueSuspend: true,
			disownPod:      false,
			preemptedNode:  "",
			postPhase:      "Suspended",
			reasonLabel:    evLabel,
		}
	}

	// If kubelet invoked preStop while the Pod has NO DeletionTimestamp
	// (and parent workload is not Kueue-suspended), require verified host shutdown (systemd
	// scheduled shutdown, node preempting state, or GCE metadata notice after a brief re-poll)
	// before treating it as GracefulNodeShutdown. In-place container restarts or liveness
	// probe failures never trigger bogus checkpoints.
	if livePod.DeletionTimestamp == nil {
		hostStopping := a.isHostShuttingDown(ctx) || hasKubeletShutdownDisruption(livePod)
		if !hostStopping && prestopShutdownRepollDelay > 0 {
			_ = sleepAgentWithContext(ctx, prestopShutdownRepollDelay)
			if a.clientset != nil && pod != nil {
				if fetchedPod, pErr := a.clientset.CoreV1().Pods(pod.Namespace).Get(ctx, pod.Name, metav1.GetOptions{}); pErr == nil && fetchedPod != nil {
					livePod = fetchedPod
				}
			}
			if livePod.DeletionTimestamp == nil {
				hostStopping = a.checkGCEPreemption(ctx) || a.isHostShuttingDown(ctx) || hasKubeletShutdownDisruption(livePod)
			} else if a.checkGCEPreemption(ctx) || a.isHostShuttingDown(ctx) || hasKubeletShutdownDisruption(livePod) {
				return captureIntent{
					shouldCapture:  true,
					isKueueSuspend: false,
					disownPod:      disownForMigrating,
					preemptedNode:  a.effectiveNodeName(),
					postPhase:      "Migrating",
					reasonLabel:    cmp.Or(reason, "GracefulNodeShutdown"),
				}
			}
		}
		if livePod.DeletionTimestamp == nil {
			if hostStopping {
				return captureIntent{
					shouldCapture:  true,
					isKueueSuspend: false,
					disownPod:      disownForMigrating,
					preemptedNode:  a.effectiveNodeName(),
					postPhase:      "Migrating",
					reasonLabel:    cmp.Or(reason, "GracefulNodeShutdown"),
				}
			}
			a.log.Info("Skipping preStop capture because Pod has no DeletionTimestamp and host is not shutting down",
				"pod", livePod.Name, "node", a.effectiveNodeName(), "reason", reason)
			return captureIntent{shouldCapture: false}
		}
	}

	if standalonePodUnmarkedDelete {
		if hasNonShutdownDisruptionCondition(livePod) || livePod.Annotations["hibernaut.gke.io/evicted"] == "true" ||
			crossCluster || metav1.GetControllerOfNoCopy(livePod) != nil {
			return captureIntent{
				shouldCapture:  true,
				isKueueSuspend: true,
				disownPod:      false,
				preemptedNode:  "",
				postPhase:      "Suspended",
				reasonLabel:    "PodEviction",
			}
		}
		return captureIntent{shouldCapture: false}
	}

	// Explicit pod eviction/deletion while parent workload remains active and unsuspended
	// (e.g., kubectl delete pod, Descheduler, or Pod Disruption): checkpoint without cordoning node.
	return captureIntent{
		shouldCapture:  true,
		isKueueSuspend: false,
		disownPod:      disownForMigrating,
		preemptedNode:  "",
		postPhase:      "Migrating",
		reasonLabel:    "PodEviction",
	}
}

func isTimeoutOrCancelError(err error) bool {
	if err == nil {
		return false
	}
	if errors.Is(err, context.DeadlineExceeded) || errors.Is(err, context.Canceled) {
		return true
	}
	lower := strings.ToLower(err.Error())
	return strings.Contains(lower, "context deadline exceeded") ||
		strings.Contains(lower, "context canceled") ||
		strings.Contains(lower, "client.timeout exceeded") ||
		strings.Contains(lower, "i/o timeout")
}

func (a *HibernautAgent) verifySnapshotCommittedWithRetry(ctx context.Context, client *gcsstore.Client, contentUID, containerName string) (*gcsstore.SnapshotIndex, error) {
	if client == nil {
		return nil, fmt.Errorf("gcs client is nil")
	}
	backoffs := []time.Duration{0, 150 * time.Millisecond, 300 * time.Millisecond, 600 * time.Millisecond}
	var lastErr error
	for i, wait := range backoffs {
		callCtx := ctx
		var cancel context.CancelFunc
		if callCtx == nil || callCtx.Err() != nil {
			callCtx, cancel = context.WithTimeout(context.Background(), 5*time.Second)
		}
		if wait > 0 {
			_ = sleepAgentWithContext(callCtx, wait)
		}
		idx, err := client.VerifySnapshotCommitted(callCtx, contentUID, containerName)
		if cancel != nil {
			cancel()
		}
		if err == nil {
			return idx, nil
		}
		lastErr = err
		if i == len(backoffs)-1 {
			break
		}
	}
	return nil, lastErr
}

func isAgentSnapshotActivelyRestoring(sm *unstructured.Unstructured, snapID string, now time.Time) bool {
	snapID = strings.TrimSpace(snapID)
	if sm == nil || snapID == "" {
		return false
	}
	activeID, _, _ := unstructured.NestedString(sm.Object, "status", "activeRestoreSnapshotID")
	if strings.TrimSpace(activeID) != snapID {
		return false
	}
	startedRaw, _, _ := unstructured.NestedString(sm.Object, "status", "activeRestoreStartedAt")
	startedRaw = strings.TrimSpace(startedRaw)
	if startedRaw == "" {
		return true
	}
	ts, err := time.Parse(time.RFC3339, startedRaw)
	if err != nil {
		ts, err = time.Parse(time.RFC3339Nano, startedRaw)
	}
	if err != nil {
		return false
	}
	return now.Sub(ts) < agentActiveRestoreLeaseTTL
}

func isAgentWithinFailedSnapshotTTL(sm *unstructured.Unstructured, now time.Time) bool {
	if sm == nil {
		return false
	}
	rawTTL := strings.TrimSpace(os.Getenv("HIBERNAUT_FAILED_SNAPSHOT_TTL_HOURS"))
	ttl := defaultFailedSnapshotTTL
	if rawTTL != "" {
		const maxTTLHours = float64(math.MaxInt64) / float64(time.Hour)
		if d, err := time.ParseDuration(rawTTL); err == nil && d >= 0 {
			ttl = d
		} else if h, err := strconv.ParseFloat(rawTTL, 64); err == nil && !math.IsNaN(h) && !math.IsInf(h, 0) && h >= 0 && h <= maxTTLHours {
			if ns := h * float64(time.Hour); ns >= 0 && ns < float64(math.MaxInt64) {
				ttl = time.Duration(ns)
			}
		}
	}
	if ttl <= 0 {
		return false
	}
	tsRaw, _, _ := unstructured.NestedString(sm.Object, "status", "lastRestoreFailureTime")
	tsRaw = strings.TrimSpace(tsRaw)
	if tsRaw == "" {
		return false
	}
	ts, err := time.Parse(time.RFC3339, tsRaw)
	if err != nil {
		ts, err = time.Parse(time.RFC3339Nano, tsRaw)
	}
	if err != nil {
		return false
	}
	return now.Sub(ts) < ttl
}

// containerExitStatusWait bounds how long capture waits for kubelet to publish the terminal
// state of a workload container whose runtime task is already gone.
var containerExitStatusWait = 5 * time.Second

// containerCompletedBeforeCapture reports whether the workload container already exited with
// code 0 on its own before capture started: the container runtime no longer has a running task
// for containerID, and the live Pod reports the container terminated with exit code 0 (or the
// Pod Succeeded). It polls the Pod for up to containerExitStatusWait because kubelet publishes
// the exit about a second after the task ends, and it stops early if the task resolves again,
// kubelet reports a different running container, or the container terminated with a non-zero
// code, so those captures keep their existing path.
func (a *HibernautAgent) containerCompletedBeforeCapture(ctx context.Context, pod *corev1.Pod, containerID, containerName string) bool {
	if a.rt == nil || a.clientset == nil || pod == nil || containerID == "" {
		return false
	}
	if _, _, err := a.rt.ResolveContainer(ctx, containerID); err == nil {
		return false
	}
	deadline := time.Now().Add(containerExitStatusWait)
	for {
		live, err := a.clientset.CoreV1().Pods(pod.Namespace).Get(ctx, pod.Name, metav1.GetOptions{})
		if err == nil && (pod.UID == "" || live.UID == pod.UID) {
			if live.Status.Phase == corev1.PodSucceeded {
				return true
			}
			for _, cs := range live.Status.ContainerStatuses {
				if cs.Name != containerName {
					continue
				}
				if cs.State.Terminated != nil {
					return cs.State.Terminated.ExitCode == 0
				}
				if cs.State.Running != nil && snapshotruntime.StripCRIScheme(cs.ContainerID) != containerID {
					return false
				}
			}
		}
		if !time.Now().Before(deadline) || sleepAgentWithContext(ctx, 250*time.Millisecond) != nil {
			return false
		}
		if _, _, err := a.rt.ResolveContainer(ctx, containerID); err == nil {
			return false
		}
	}
}

func (a *HibernautAgent) capturePodOnce(ctx context.Context, pod *corev1.Pod, reason string) {
	if pod == nil || a.refuseUnsupportedAgentPod(pod, "capture-preflight") {
		return
	}
	uid := string(pod.UID)
	a.mu.Lock()
	if ch, active := a.activeCaptures[uid]; active {
		a.mu.Unlock()
		<-ch
		return
	}
	if a.capturedPods[uid] {
		a.mu.Unlock()
		return
	}
	ch := make(chan struct{})
	if a.activeCaptures == nil {
		a.activeCaptures = make(map[string]chan struct{})
	}
	a.activeCaptures[uid] = ch
	if a.activeCapturePods == nil {
		a.activeCapturePods = make(map[string]*corev1.Pod)
	}
	if pod != nil {
		a.activeCapturePods[uid] = pod.DeepCopy()
	}
	a.mu.Unlock()
	a.syncShutdownInhibitor(true)

	start := time.Now()
	captured := false
	defer func() {
		a.mu.Lock()
		if captured {
			if a.capturedPods == nil {
				a.capturedPods = make(map[string]bool)
			}
			a.capturedPods[uid] = true
		}
		delete(a.activeCaptures, uid)
		delete(a.activeCapturePods, uid)
		close(ch)
		a.mu.Unlock()
	}()

	if len(pod.Spec.Containers) == 0 {
		return
	}

	classifyCtx, cancelClassify := context.WithTimeout(ctx, 15*time.Second)
	intent := a.classifyCaptureIntent(classifyCtx, pod, reason)
	cancelClassify()
	if !intent.shouldCapture {
		// Do not permanently latch capturedPods[uid] when skipping capture
		// (for example on a probe-induced preStop without shutdown evidence), unless the pod
		// has already entered a terminal Succeeded/Failed phase.
		if pod.Status.Phase == corev1.PodSucceeded || pod.Status.Phase == corev1.PodFailed {
			captured = true
		}
		return
	}
	captured = true

	captureBudget := a.computeCaptureTimeout(pod, intent, reason)
	captureCtx, cancelCapture := context.WithDeadline(ctx, start.Add(captureBudget))
	defer cancelCapture()

	statusCtx, cancelStatus := context.WithTimeout(context.WithoutCancel(ctx), 15*time.Second)
	defer cancelStatus()
	if intent.preemptedNode != "" {
		a.latchPreemptionDetectedAt()
		a.cordonNodeOnPreemption(statusCtx)
	}

	containerName := pod.Spec.Containers[0].Name
	containerID := ""
	for _, cs := range pod.Status.ContainerStatuses {
		if cs.Name == containerName {
			containerID = snapshotruntime.StripCRIScheme(cs.ContainerID)
			break
		}
	}
	if containerID == "" {
		var err error
		containerID, err = resolvePodContainerID(captureCtx, a.rt, pod, containerName)
		if err != nil {
			a.log.Error(err, "Failed to resolve container ID for capture", "pod", pod.Name)
			return
		}
	}
	// A workload that exits 0 on its own just before a preemption signal leaves no running task
	// to capture. Skip capture so the Pod is neither disowned nor replaced and its parent
	// workload records the completion instead of re-running it from step 0.
	if a.containerCompletedBeforeCapture(captureCtx, pod, containerID, containerName) {
		a.log.Info("Skipping capture because the workload container already completed successfully",
			"pod", pod.Name, "reason", intent.reasonLabel)
		return
	}

	contentUID := workload.FormatShardedSnapshotID(pod.Name, start)
	a.trackActiveCaptureSnapshot(contentUID, 1)
	defer a.trackActiveCaptureSnapshot(contentUID, -1)
	releaseCaptureYield := gcsstore.AcquireLiveTailYield()
	defer releaseCaptureYield()

	prevCommittedID, prevCommittedBucket, evictedPrevID, evictedPrevBucket, prevExhaustedID := a.getCommittedAndPreviousSnapshotInfo(statusCtx, pod)
	uploadBucket := a.selectUploadBucket(pod)
	uploadClient := a.clientForPodAndBucket(pod, uploadBucket)
	a.log.Info("Starting checkpoint on preemption/eviction signal",
		"pod", pod.Name,
		"node", a.effectiveNodeName(),
		"reason", intent.reasonLabel,
		"kueueSuspend", intent.isKueueSuspend,
		"contentUID", contentUID,
		"uploadBucket", uploadBucket,
		"captureBudget", captureBudget.String(),
		"previousCommittedSnapshotID", prevCommittedID,
	)

	// Verify host MemAvailable, cgroup headroom, and staging
	// filesystem headroom (allowing spillover strictly onto verified NVMe Local SSD) before
	// touching GPU state or dispatching background "Snapshotting" status/disown updates.
	captureStageRes, captureBasePath, preflightErr := a.reserveCapturePreflightHeadroomForCapture(captureCtx, pod, containerID, false)
	if preflightErr != nil {
		a.log.Error(preflightErr, "Checkpoint pre-flight headroom check rejected capture", "pod", pod.Name, "contentUID", contentUID)
		a.handleFailedCheckpointOrUpload(statusCtx, pod, contentUID, uploadBucket, prevCommittedID, prevCommittedBucket, evictedPrevID, evictedPrevBucket, prevExhaustedID, containerName, start, intent, fmt.Errorf("checkpoint preflight headroom check failed: %w", preflightErr))
		return
	}
	defer captureStageRes.Release()

	// Record inProgressSnapshotID without overwriting lastSnapshotID so that if this
	// checkpoint fails or is cut short by VM termination before commit, the previous
	// committed snapshot (lastSnapshotID) remains intact for rollback.
	//
	// Launch the Kubernetes "Snapshotting" status update, PreemptionDetected
	// event emission, and Pod OwnerReference/label disownment concurrently in a background
	// goroutine so GPU quiesce and CUDA host evacuation start ~100-350ms sooner.
	detectMsg := fmt.Sprintf("Eviction/preemption detected (%s); snapshotting GPU + CPU state to %s", intent.reasonLabel, contentUID)
	snapFields := map[string]interface{}{
		"phase":                    "Snapshotting",
		"inProgressSnapshotID":     contentUID,
		"inProgressSnapshotBucket": uploadBucket,
		"captureDeadline":          start.Add(captureBudget).UTC().Format(time.RFC3339),
		"containerName":            containerName,
		"activePod":                pod.Name,
		"activePodUID":             string(pod.UID),
		"currentNode":              a.effectiveNodeName(),
		"targetNode":               "",
		"preemptedNode":            intent.preemptedNode,
		"message":                  detectMsg,
	}
	if intent.isKueueSuspend {
		snapFields["kueueEvicted"] = true
	}
	metrics.Default().RecordPreemption(intent.reasonLabel)
	var earlyStatusPersisted atomic.Bool
	earlyStatusDone := make(chan struct{})
	waitPreDump := a.startPreDumpMetadataTasksWithStatus(ctx, pod, snapFields, detectMsg, intent.disownPod, &earlyStatusPersisted, earlyStatusDone)
	joinPreDumpMetadata := func(joinCtx context.Context) {
		_ = waitPreDump(joinCtx)
	}

	var stagedTmpDirMu sync.Mutex
	var stagedTmpDir string
	var deferredKillMu sync.Mutex
	var deferredKillTargets []capturedHostPID
	var deferredInitHostPID int
	var deferredSelectedHostPID int
	var sourceStopped bool
	var sourceTerminated bool
	var workersAsyncWG sync.WaitGroup

	preCaptureInitPID := 0
	var preCaptureInitEntries []capturedHostPID
	if a.rt != nil && containerID != "" {
		if pid, _, rErr := a.rt.ResolveContainer(captureCtx, containerID); rErr == nil && pid > 1 {
			preCaptureInitPID = pid
			preCaptureInitEntries, _ = captureHostPIDIdentitiesWithInit([]int{pid}, pid)
		}
	}

	req := executor.CheckpointRequest{
		ContainerID:   containerID,
		ContainerName: containerName,
		ContentUID:    contentUID,
		StartedAt:     start,
		NodeName:      a.effectiveNodeName(),
		PodName:       pod.Name,
		PodNamespace:  pod.Namespace,
		PodIP:         pod.Status.PodIP,
		Pod: compat.Environment{
			Image: pod.Spec.Containers[0].Image,
		},
		PodEmptyDirMounts:        podEmptyDirMountSpecs(pod, containerName),
		SharedEmptyDirMountPaths: sharedEmptyDirMountPaths(pod, containerName),
		LeaveRunning:             false,
		DeferSourceKill:          true,
		BeforeCUDACheckpoint: func(hookCtx context.Context) func() {
			return a.ensureNVMLPauseManager().PauseForPhase(hookCtx, "checkpoint", pod)
		},
		OnSourceStopped: func(pids []int) {
			initPID := preCaptureInitPID
			if initPID <= 1 && len(pids) > 0 && pids[0] > 1 {
				initPID = pids[0]
			}
			selectedPID := 0
			if preCaptureInitPID != 0 && len(pids) > 0 && pids[0] > 1 {
				selectedPID = pids[0]
			}
			identities, verified := captureHostPIDIdentitiesWithInit(pids, initPID)
			if len(preCaptureInitEntries) > 0 {
				hasInit := false
				for i := range identities {
					if identities[i].isInit {
						hasInit = true
						break
					}
				}
				if !hasInit {
					identities = append(slices.Clone(preCaptureInitEntries), identities...)
					verified = true
				}
			}
			deferredKillMu.Lock()
			sourceStopped = verified || len(pids) == 0
			deferredInitHostPID = initPID
			deferredSelectedHostPID = selectedPID
			deferredKillTargets = identities
			deferredKillMu.Unlock()
		},
		BeforeCRIUDump:       waitPreDump,
		CuInterposeRequested: isCuInterposeEnabled(pod),
		Clientset:            a.clientset,
		OnPhaseTimings:       recordCheckpointPhaseMetrics,
	}

	// Task 2.6: Single consolidated streaming engine (direct page-server + parallel GCS workers).
	var pipeSession *gcsstore.PipelinedUploadSession
	var pageServerClientFile *os.File
	closePageServerClientFile := func() {
		if pageServerClientFile != nil {
			_ = pageServerClientFile.Close()
			pageServerClientFile = nil
		}
	}
	defer closePageServerClientFile()
	if uploadClient != nil {
		var pipeErr error
		pipeSession, pipeErr = uploadClient.StartPipelinedUpload(captureCtx, captureBasePath, contentUID, containerName, a.log)
		if pipeErr != nil {
			a.log.Error(pipeErr, "Failed to initialize direct page-server GCS uploader", "pod", pod.Name)
			failStatusCtx, cancelFail := context.WithTimeout(context.WithoutCancel(ctx), 15*time.Second)
			defer cancelFail()
			joinPreDumpMetadata(failStatusCtx)
			a.handleFailedCheckpointOrUploadWithEarlyStatus(failStatusCtx, pod, contentUID, uploadBucket, prevCommittedID, prevCommittedBucket, evictedPrevID, evictedPrevBucket, prevExhaustedID, containerName, start, intent, fmt.Errorf("initialize page-server uploader: %w", pipeErr), &earlyStatusPersisted, earlyStatusDone)
			return
		}
		pageServerClientFile, pipeErr = pipeSession.AcquirePageServerClientFile()
		if pipeErr != nil {
			pipeSession.Abort()
			a.log.Error(pipeErr, "Failed to acquire pre-connected page-server socket", "pod", pod.Name)
			failStatusCtx, cancelFail := context.WithTimeout(context.WithoutCancel(ctx), 15*time.Second)
			defer cancelFail()
			joinPreDumpMetadata(failStatusCtx)
			a.handleFailedCheckpointOrUploadWithEarlyStatus(failStatusCtx, pod, contentUID, uploadBucket, prevCommittedID, prevCommittedBucket, evictedPrevID, evictedPrevBucket, prevExhaustedID, containerName, start, intent, fmt.Errorf("acquire page-server socket: %w", pipeErr), &earlyStatusPersisted, earlyStatusDone)
			return
		}
		req.PageServerFile = pageServerClientFile
		req.PageServerPort = 0
		req.OnTargetPIDsResolved = pipeSession.SetAllowedDirectDumpPIDs
		req.OnStagingDirReady = pipeSession.StartSidecarStreaming
	}

	prevStagingCb := req.OnStagingDirReady
	req.OnStagingDirReady = func(dir string) {
		stagedTmpDirMu.Lock()
		stagedTmpDir = dir
		stagedTmpDirMu.Unlock()
		if prevStagingCb != nil {
			prevStagingCb(dir)
		}
	}

	// Elevate parent Pod slice + container scope cgroup v2 memory.max / memory.high during terminal GPU evacuation,
	// with an unconditional defer restoring original memory.max limits on any aborted or panicking checkpoint path.
	var elevatedMemcg []memcgElevationEntry
	captureCommitted := false
	if !req.LeaveRunning && a.shouldRelaxMemcgOnEvacuate(pod) {
		elevatedMemcg = a.elevateMemcgForEvacuation(captureCtx, pod, containerID)
		// On committed terminal capture, the source container is SIGKILLed immediately after commit,
		// so clear the on-disk memcg marker alongside releasing the in-memory reservation.
		defer func() {
			if !captureCommitted {
				a.restoreMemcgLimits(pod, elevatedMemcg)
			} else {
				a.releaseMemcgReservation(elevatedMemcg)
				for _, e := range elevatedMemcg {
					if e.markerPath != "" {
						_ = os.Remove(e.markerPath)
					}
				}
			}
		}()
	}
	if pipeSession != nil {
		if podSliceDir, containerDir := a.resolveContainerMemcgDirs(captureCtx, containerID); podSliceDir != "" || containerDir != "" {
			pipeSession.SetTargetCgroupPaths(podSliceDir, containerDir)
		}
	}
	ensureDeferredSourceTerminated := func(reason string) {
		// rule 4: Wait for any in-flight workers_async goroutine before running
		// the full post-commit container termination.
		workersAsyncWG.Wait()
		deferredKillMu.Lock()
		if !sourceStopped || sourceTerminated {
			deferredKillMu.Unlock()
			return
		}
		sourceTerminated = true
		targets := slices.Clone(deferredKillTargets)
		deferredKillMu.Unlock()

		killCtx, cancelKill := context.WithTimeout(context.WithoutCancel(ctx), 10*time.Second)
		defer cancelKill()
		a.terminateStoppedCheckpointedContainer(killCtx, pod, containerID, targets, reason)
	}
	defer ensureDeferredSourceTerminated("capture_exit_guard")

	captureCfg := a.cfg
	if captureCfg != nil && strings.TrimSpace(captureBasePath) != "" && captureBasePath != captureCfg.Storage.BasePath {
		cfgCopy := *captureCfg
		cfgCopy.Storage.BasePath = captureBasePath
		captureCfg = &cfgCopy
	}
	execCtx := captureCtx
	if uploaderReserveMiB := resolveCaptureUploaderReserveMiB(uploadClient, pipeSession); uploaderReserveMiB > 0 {
		execCtx = cuda.WithUploaderReserveMiB(execCtx, uploaderReserveMiB)
	}
	err := checkpointExecutorFn(execCtx, a.rt, a.log.WithValues("pod", pod.Name, "contentUID", contentUID), req, captureCfg)
	closePageServerClientFile()
	localDuration := time.Since(start).Round(time.Millisecond)
	if err != nil {
		if pipeSession != nil {
			pipeSession.Abort()
		}
		postFailCtx, cancelPostFail := context.WithTimeout(context.WithoutCancel(ctx), 15*time.Second)
		defer cancelPostFail()
		// Join pre-dump metadata tasks BEFORE any source container SIGKILL and BEFORE rollback/failure
		// status writes so Pod disownment settles before exit 137 and "Snapshotting" never overwrites rollback.
		joinPreDumpMetadata(postFailCtx)

		workersAsyncWG.Wait()
		timedOutOrCanceled := isTimeoutOrCancelError(err) || captureCtx.Err() != nil
		survivingNode := strings.TrimSpace(intent.preemptedNode) == ""
		deferredKillMu.Lock()
		wasStopped := sourceStopped
		sourceTerminated = true
		extraTargets := slices.Clone(deferredKillTargets)
		deferredKillMu.Unlock()
		// Force-terminate the container before cleaning staged tmpfs or restoring tight memory.max
		// whenever GPU/CRIU state was mutated, memcg was elevated, or capture timed out on a surviving node.
		if wasStopped {
			a.terminateStoppedCheckpointedContainer(postFailCtx, pod, containerID, extraTargets, "checkpoint_error")
		} else if len(elevatedMemcg) > 0 || executor.CheckpointNeedsSourceKill(err) || (survivingNode && timedOutOrCanceled) {
			a.forceKillUnsafeCheckpointedContainer(postFailCtx, pod, containerID, err)
			for _, entry := range extraTargets {
				if sigkillHostPIDFn != nil && matchesCapturedHostPID(entry, "") {
					_ = sigkillHostPIDFn(entry.pid)
				}
			}
		}
		// Always free staged tmpfs / artifact directories synchronously on failed capture,
		// even when the pod has no cgroup memory limit (len(elevatedMemcg) == 0).
		stagedTmpDirMu.Lock()
		tmpDirToClean := strings.TrimSpace(stagedTmpDir)
		stagedTmpDirMu.Unlock()
		if tmpDirToClean != "" {
			_ = os.RemoveAll(tmpDirToClean)
		}
		ephemBase := ""
		if a.gcsClient != nil {
			ephemBase = a.gcsClient.EphemeralStagingBasePath
		}
		if strings.TrimSpace(captureBasePath) != "" {
			gcsstore.CleanupSnapshotArtifactRoot(captureBasePath, ephemBase, contentUID)
		}
		if a.cfg != nil && strings.TrimSpace(a.cfg.Storage.BasePath) != "" && a.cfg.Storage.BasePath != captureBasePath {
			gcsstore.CleanupSnapshotArtifactRoot(a.cfg.Storage.BasePath, ephemBase, contentUID)
		}
		if len(elevatedMemcg) > 0 {
			a.restoreMemcgLimits(pod, elevatedMemcg)
		}
		a.log.Error(err, "Checkpoint failed", "pod", pod.Name, "duration", localDuration.String())
		a.handleFailedCheckpointOrUploadWithEarlyStatus(postFailCtx, pod, contentUID, uploadBucket, prevCommittedID, prevCommittedBucket, evictedPrevID, evictedPrevBucket, prevExhaustedID, containerName, start, intent, fmt.Errorf("checkpoint failed after %s: %w", localDuration.String(), err), &earlyStatusPersisted, earlyStatusDone)
		return
	}
	joinPreDumpMetadata(captureCtx)

	// Flush dirty filesystem state on every writable externalized persistent/dataset
	// mount (CSI PD ext4/xfs, Filestore nfs/nfs4, lustre, fuse*) via unix.Syncfs after CRIU
	// dump stops all workload tasks and BEFORE committing gcs-index.json to GCS so a Spot VM
	// power-off immediately post-commit never loses buffered dataset/checkpoint writes.
	deferredKillMu.Lock()
	syncInitPID := deferredInitHostPID
	deferredKillMu.Unlock()
	if syncInitPID <= 1 {
		syncInitPID = preCaptureInitPID
	}
	if syncErr := a.syncWritableExternalMountsBeforeCommit(captureCtx, pod, containerName, syncInitPID); syncErr != nil {
		if pipeSession != nil {
			pipeSession.Abort()
		}
		a.log.Error(syncErr, "Pre-commit syncfs on writable externalized mount failed; aborting snapshot commit",
			"pod", pod.Name, "contentUID", contentUID)
		ensureDeferredSourceTerminated("syncfs_failed")
		stagedTmpDirMu.Lock()
		tmpDirToClean := strings.TrimSpace(stagedTmpDir)
		stagedTmpDirMu.Unlock()
		if tmpDirToClean != "" {
			_ = os.RemoveAll(tmpDirToClean)
		}
		ephemBase := ""
		if a.gcsClient != nil {
			ephemBase = a.gcsClient.EphemeralStagingBasePath
		}
		if strings.TrimSpace(captureBasePath) != "" {
			gcsstore.CleanupSnapshotArtifactRoot(captureBasePath, ephemBase, contentUID)
		}
		if a.cfg != nil && strings.TrimSpace(a.cfg.Storage.BasePath) != "" && a.cfg.Storage.BasePath != captureBasePath {
			gcsstore.CleanupSnapshotArtifactRoot(a.cfg.Storage.BasePath, ephemBase, contentUID)
		}
		if len(elevatedMemcg) > 0 {
			a.restoreMemcgLimits(pod, elevatedMemcg)
		}
		failStatusCtx, cancelFail := context.WithTimeout(context.WithoutCancel(ctx), 15*time.Second)
		defer cancelFail()
		a.handleFailedCheckpointOrUploadWithEarlyStatus(failStatusCtx, pod, contentUID, uploadBucket, prevCommittedID, prevCommittedBucket, evictedPrevID, evictedPrevBucket, prevExhaustedID, containerName, start, intent, fmt.Errorf("pre-commit syncfs failed: %w", syncErr), &earlyStatusPersisted, earlyStatusDone)
		return
	}

	// In opt-in workers_async mode, asynchronously SIGKILL only verified
	// non-init worker PIDs while retaining stopped container PID 1 (initHostPID) AND Hop 2+
	// restored root child pids[0] (selectedHostPID) until post-commit so snapshot-restore-proxy
	// never wakes up from wait() and exits 137 while GCS upload is still in flight.
	if a.effectiveDeferSourceKillMode() == deferSourceKillWorkersAsync {
		deferredKillMu.Lock()
		wasStopped := sourceStopped
		alreadyTerm := sourceTerminated
		initPIDSnap := deferredInitHostPID
		selectedPIDSnap := deferredSelectedHostPID
		allTargets := slices.Clone(deferredKillTargets)
		deferredKillMu.Unlock()
		if wasStopped && !alreadyTerm {
			workerTargets := make([]capturedHostPID, 0, len(allTargets))
			for _, entry := range allTargets {
				if entry.pid <= 1 || entry.isInit || (initPIDSnap > 1 && entry.pid == initPIDSnap) || (selectedPIDSnap > 1 && entry.pid == selectedPIDSnap) {
					continue
				}
				workerTargets = append(workerTargets, entry)
			}
			if len(workerTargets) == 0 {
				a.log.Info("no non-init worker targets for workers_async; retaining stopped init until post-commit",
					"pod", pod.Name,
					"contentUID", contentUID,
					"initHostPID", initPIDSnap,
					"selectedHostPID", selectedPIDSnap,
				)
			} else {
				workersAsyncWG.Add(1)
				go func(nonInit []capturedHostPID, keepInitPID, keepSelectedPID int) {
					defer workersAsyncWG.Done()
					killedWorkers := 0
					for _, entry := range nonInit {
						if entry.pid <= 1 || entry.isInit || (keepInitPID > 1 && entry.pid == keepInitPID) || (keepSelectedPID > 1 && entry.pid == keepSelectedPID) {
							continue
						}
						if sigkillHostPIDFn != nil && matchesCapturedHostPID(entry, "") {
							if kErr := sigkillHostPIDFn(entry.pid); kErr == nil || errors.Is(kErr, syscall.ESRCH) {
								killedWorkers++
							}
						}
					}
					a.log.Info("Terminated non-init dump-tree workers asynchronously during GCS upload tail",
						"pod", pod.Name,
						"contentUID", contentUID,
						"initHostPID", keepInitPID,
						"selectedHostPID", keepSelectedPID,
						"workerTargetCount", len(nonInit),
						"verifiedKilledWorkers", killedWorkers,
					)
				}(workerTargets, initPIDSnap, selectedPIDSnap)
			}
		}
	}

	uploadSummary := ""
	var totalBytes int64
	var throughputMBps float64
	if uploadClient != nil && pipeSession != nil {
		stats, upErr := pipeSession.Finish(captureCtx)
		if upErr != nil {
			a.log.Error(upErr, "Pipelined GCS upload failed", "pod", pod.Name, "contentUID", contentUID)
			ensureDeferredSourceTerminated("gcs_upload_failed")
			failStatusCtx, cancelFail := context.WithTimeout(context.WithoutCancel(ctx), 15*time.Second)
			defer cancelFail()
			a.handleFailedCheckpointOrUploadWithEarlyStatus(failStatusCtx, pod, contentUID, uploadBucket, prevCommittedID, prevCommittedBucket, evictedPrevID, evictedPrevBucket, prevExhaustedID, containerName, start, intent, fmt.Errorf("%s upload failed: %w", storageLabelForClient(uploadClient), upErr), &earlyStatusPersisted, earlyStatusDone)
			return
		}
		if stats.TailDuration > 0 {
			metrics.Default().ObservePhaseDuration("checkpoint", "gcs_upload_tail", stats.TailDuration.Seconds())
		}
		// Explicitly verify (with short backoff retries for transient errors) that gcs-index.json,
		// checkpoint-manifest.yaml, and pstree.img are durably committed in GCS before promoting contentUID.
		if _, verifyErr := a.verifySnapshotCommittedWithRetry(captureCtx, uploadClient, contentUID, containerName); verifyErr != nil {
			a.log.Error(verifyErr, "Snapshot commit verification failed in GCS", "pod", pod.Name, "contentUID", contentUID)
			ensureDeferredSourceTerminated("gcs_verify_failed")
			failStatusCtx, cancelFail := context.WithTimeout(context.WithoutCancel(ctx), 15*time.Second)
			defer cancelFail()
			a.handleFailedCheckpointOrUploadWithEarlyStatus(failStatusCtx, pod, contentUID, uploadBucket, prevCommittedID, prevCommittedBucket, evictedPrevID, evictedPrevBucket, prevExhaustedID, containerName, start, intent, fmt.Errorf("%s commit verification failed: %w", storageLabelForClient(uploadClient), verifyErr), &earlyStatusPersisted, earlyStatusDone)
			return
		}
		totalBytes = stats.TotalBytes
		throughputMBps = stats.ThroughputMBps
		mb := float64(stats.TotalBytes) / (1024.0 * 1024.0)
		storageLabel := "GCS"
		storageScheme := "gs"
		if uploadClient != nil && uploadClient.IsS3() {
			storageLabel = "S3"
			storageScheme = "s3"
		}
		uploadSummary = fmt.Sprintf(" [%s %s upload: %.1f MiB across %d chunks (%d streamed during dump, post-dump tail %s, effective %.1f MiB/s) to %s://%s/%s/%s]",
			storageLabel, cmp.Or(stats.StreamMode, "page-server"), mb, stats.TotalChunks, stats.StreamedChunks, stats.TailDuration.Round(time.Millisecond), stats.ThroughputMBps, storageScheme, uploadClient.Bucket, uploadClient.Prefix, contentUID)
	}

	captureCommitted = true
	if strings.TrimSpace(intent.preemptedNode) == "" {
		// On surviving nodes (Kueue eviction, manual trigger-preemption, or fixed-identity
		// pods), terminate the TASK_STOPPED container before publishing Migrating/Suspended
		// status so node GPUs and container resources are released before replacement scheduling.
		ensureDeferredSourceTerminated("post_commit_surviving_node")
	}
	commitCtx, cancelCommit := context.WithTimeout(context.WithoutCancel(ctx), 15*time.Second)
	defer cancelCommit()
	a.promoteCommittedCaptureWithEarlyStatus(commitCtx, pod, contentUID, uploadBucket, prevCommittedID, prevCommittedBucket, evictedPrevID, evictedPrevBucket, containerName, start, localDuration, totalBytes, throughputMBps, uploadSummary, intent, &earlyStatusPersisted, earlyStatusDone)
	ensureDeferredSourceTerminated("post_commit_preempted_node")
}

// podEmptyDirMountSpecs returns writable Pod-local emptyDir VolumeMounts for
// targetContainer so capture and restore can resolve both volume roots and
// subPath directory mounts from host kubelet ground truth.
func podEmptyDirMountSpecs(pod *corev1.Pod, targetContainer string) []types.PodEmptyDirMountSpec {
	if pod == nil {
		return nil
	}
	emptyDirVols := make(map[string]bool)
	for _, v := range pod.Spec.Volumes {
		if v.EmptyDir != nil && !workload.IsReservedHibernautVolumeName(v.Name) && v.Name != "snapshot-control" && v.Name != "hibernaut-control" {
			emptyDirVols[v.Name] = true
		}
	}
	if len(emptyDirVols) == 0 {
		return nil
	}
	var out []types.PodEmptyDirMountSpec
	seenDest := make(map[string]bool)
	for _, c := range pod.Spec.Containers {
		if targetContainer != "" && c.Name != targetContainer {
			continue
		}
		for _, vm := range c.VolumeMounts {
			if vm.ReadOnly || !emptyDirVols[vm.Name] {
				continue
			}
			dest := filepath.Clean("/" + strings.TrimSpace(vm.MountPath))
			if dest == "" || dest == "/" || dest == "/dev/shm" || seenDest[dest] {
				continue
			}
			// SubPathExpr expands container env vars inside kubelet; omit SubPath so
			// openConfinedKubeletEmptyDirWithSpec validates volume-subpaths via st.Dev.
			subPath := strings.TrimSpace(vm.SubPath)
			if strings.TrimSpace(vm.SubPathExpr) != "" {
				subPath = ""
			}
			seenDest[dest] = true
			out = append(out, types.PodEmptyDirMountSpec{
				Destination: dest,
				VolumeName:  vm.Name,
				SubPath:     subPath,
			})
		}
	}
	return out
}

// sharedEmptyDirMountPaths returns targetContainer mount destinations backed by pod-spec
// emptyDir volumes that are mounted into at least two concurrent containers in the Pod.
func sharedEmptyDirMountPaths(pod *corev1.Pod, targetContainer string) []string {
	if pod == nil {
		return nil
	}
	emptyDirVols := make(map[string]bool)
	for _, v := range pod.Spec.Volumes {
		if v.EmptyDir != nil && v.Name != "snapshot-control" && v.Name != "hibernaut-control" {
			emptyDirVols[v.Name] = true
		}
	}
	if len(emptyDirVols) == 0 {
		return nil
	}
	mountCounts := make(map[string]int, len(emptyDirVols))
	var targetMounts []corev1.VolumeMount
	for _, c := range pod.Spec.Containers {
		seen := make(map[string]bool)
		if c.Name == targetContainer {
			targetMounts = c.VolumeMounts
		}
		for _, vm := range c.VolumeMounts {
			if emptyDirVols[vm.Name] && !seen[vm.Name] {
				seen[vm.Name] = true
				mountCounts[vm.Name]++
			}
		}
	}
	for _, ic := range pod.Spec.InitContainers {
		if ic.RestartPolicy == nil || *ic.RestartPolicy != corev1.ContainerRestartPolicyAlways {
			continue
		}
		seen := make(map[string]bool)
		for _, vm := range ic.VolumeMounts {
			if emptyDirVols[vm.Name] && !seen[vm.Name] {
				seen[vm.Name] = true
				mountCounts[vm.Name]++
			}
		}
	}
	var out []string
	seenPath := make(map[string]bool)
	for _, vm := range targetMounts {
		if mountCounts[vm.Name] >= 2 {
			p := strings.TrimSpace(vm.MountPath)
			if p != "" && p != "/snapshot-control" && !seenPath[p] {
				seenPath[p] = true
				out = append(out, p)
			}
		}
	}
	return out
}

var procPIDRootSplitRe = regexp.MustCompile(`^(.*?/[0-9]+/root)(/.+)$`)

func splitContainerRootMountPath(hostMountPath string) (containerRoot, mountPoint string, ok bool) {
	clean := filepath.Clean(strings.TrimSpace(hostMountPath))
	if m := procPIDRootSplitRe.FindStringSubmatch(clean); len(m) == 3 {
		return m[1], m[2], true
	}
	return "", "", false
}

func sameMountIdentityStatx(a, b unix.Statx_t) bool {
	if a.Mask&unix.STATX_MNT_ID != 0 && b.Mask&unix.STATX_MNT_ID != 0 {
		return a.Mnt_id == b.Mnt_id
	}
	return a.Dev_major == b.Dev_major && a.Dev_minor == b.Dev_minor
}

// runSyncfsMountInRootHelper resolves mountPoint strictly inside containerRoot
// via openat2(O_PATH|O_NOFOLLOW, RESOLVE_IN_ROOT|RESOLVE_NO_MAGICLINKS), verifies
// fstat is S_IFDIR or S_IFREG (never blocking on FIFOs or opening device nodes)
// and STATX_MNT_ID != rootfsMntID, reopens /proc/self/fd/<pfd> with
// O_RDONLY|O_NONBLOCK|O_CLOEXEC, and invokes unix.Syncfs.
func runSyncfsMountInRootHelper(containerRoot, mountPoint string) error {
	cleanRoot := filepath.Clean(strings.TrimSpace(containerRoot))
	rel := strings.TrimPrefix(filepath.Clean("/"+strings.TrimSpace(mountPoint)), "/")
	if cleanRoot == "" || rel == "" || rel == "." {
		return fmt.Errorf("invalid syncfs containerRoot=%q mountPoint=%q: %w", containerRoot, mountPoint, unix.EINVAL)
	}
	rootFD, err := unix.Open(cleanRoot, unix.O_RDONLY|unix.O_DIRECTORY|unix.O_CLOEXEC, 0)
	if err != nil {
		return err
	}
	defer unix.Close(rootFD)

	var rootStx unix.Statx_t
	if err := unix.Statx(
		rootFD,
		"",
		unix.AT_EMPTY_PATH|unix.AT_SYMLINK_NOFOLLOW,
		unix.STATX_BASIC_STATS|unix.STATX_MNT_ID,
		&rootStx,
	); err != nil {
		return fmt.Errorf("statx container root: %w", err)
	}

	pfd, err := unix.Openat2(rootFD, rel, &unix.OpenHow{
		Flags:   unix.O_PATH | unix.O_NOFOLLOW | unix.O_CLOEXEC,
		Resolve: unix.RESOLVE_IN_ROOT | unix.RESOLVE_NO_MAGICLINKS,
	})
	if err != nil {
		return err
	}
	return reopenAndSyncfsPathFD(pfd, rootStx, true)
}

func reopenAndSyncfsPathFD(pfd int, rootStx unix.Statx_t, enforceDistinctMount bool) error {
	closedPFD := false
	defer func() {
		if !closedPFD {
			_ = unix.Close(pfd)
		}
	}()

	var st unix.Stat_t
	if err := unix.Fstat(pfd, &st); err != nil {
		return err
	}
	switch st.Mode & unix.S_IFMT {
	case unix.S_IFDIR, unix.S_IFREG:
	case unix.S_IFLNK:
		return fmt.Errorf("refusing syncfs on symlink leaf: %w", unix.ELOOP)
	default:
		return fmt.Errorf("refusing syncfs on non-regular/non-directory inode mode %#o: %w", st.Mode, unix.EINVAL)
	}

	if enforceDistinctMount {
		var targetStx unix.Statx_t
		if err := unix.Statx(
			pfd,
			"",
			unix.AT_EMPTY_PATH|unix.AT_SYMLINK_NOFOLLOW,
			unix.STATX_BASIC_STATS|unix.STATX_MNT_ID,
			&targetStx,
		); err != nil {
			return fmt.Errorf("statx syncfs target: %w", err)
		}
		if sameMountIdentityStatx(rootStx, targetStx) {
			return fmt.Errorf("refusing syncfs on unmounted path sharing container rootfs mount ID: %w", unix.EXDEV)
		}
	}

	fdPath := fmt.Sprintf("/proc/self/fd/%d", pfd)
	fd, err := unix.Open(fdPath, unix.O_RDONLY|unix.O_NONBLOCK|unix.O_CLOEXEC, 0)
	if err != nil {
		return err
	}
	closedPFD = true
	_ = unix.Close(pfd)
	defer unix.Close(fd)

	if syncfsFdFunc != nil {
		return syncfsFdFunc(fd)
	}
	return unix.Syncfs(fd)
}

func runSyncfsMountPathHelper(hostMountPath string) error {
	if containerRoot, mountPoint, ok := splitContainerRootMountPath(hostMountPath); ok {
		return runSyncfsMountInRootHelper(containerRoot, mountPoint)
	}
	clean := filepath.Clean(strings.TrimSpace(hostMountPath))
	if clean == "" || clean == "." || clean == "/" {
		return fmt.Errorf("invalid syncfs mount path %q: %w", hostMountPath, unix.EINVAL)
	}
	parentFD, err := unix.Open(filepath.Dir(clean), unix.O_RDONLY|unix.O_DIRECTORY|unix.O_CLOEXEC, 0)
	if err != nil {
		return err
	}
	var parentStx unix.Statx_t
	_ = unix.Statx(parentFD, "", unix.AT_EMPTY_PATH|unix.AT_SYMLINK_NOFOLLOW, unix.STATX_BASIC_STATS|unix.STATX_MNT_ID, &parentStx)
	pfd, err := unix.Openat2(parentFD, filepath.Base(clean), &unix.OpenHow{
		Flags:   unix.O_PATH | unix.O_NOFOLLOW | unix.O_CLOEXEC,
		Resolve: unix.RESOLVE_BENEATH | unix.RESOLVE_NO_SYMLINKS | unix.RESOLVE_NO_MAGICLINKS,
	})
	_ = unix.Close(parentFD)
	if err != nil {
		return err
	}
	return reopenAndSyncfsPathFD(pfd, parentStx, parentStx.Mask != 0)
}

func defaultSyncfsMountPath(hostMountPath string) error {
	return runSyncfsMountPathHelper(hostMountPath)
}

func deriveSyncfsMountContext(parent context.Context) (context.Context, context.CancelFunc) {
	if parent == nil {
		parent = context.Background()
	}
	timeout := syncfsPerMountTimeout
	if timeout <= 0 {
		timeout = defaultSyncfsPerMountTimeout
	}
	if dl, ok := parent.Deadline(); ok {
		if rem := time.Until(dl); rem < timeout {
			timeout = max(rem, time.Millisecond)
		}
	}
	return context.WithTimeout(parent, timeout)
}

// runBoundedSyncfsSubprocess executes --syncfs-mount-path inside an isolated
// child process without blocking on cmd.Wait() if mountCtx expires, ensuring a
// dead hard-NFS mount wedged in kernel D-state can never stall capturePodOnce.
func runBoundedSyncfsSubprocess(mountCtx context.Context, hostMountPath string) error {
	if mountCtx != nil && mountCtx.Err() != nil {
		return mountCtx.Err()
	}
	binPath, err := syncfsSubprocessBinaryFn()
	if err != nil {
		return fmt.Errorf("resolve executable for syncfs helper: %w", err)
	}
	args := syncfsSubprocessArgsFn(hostMountPath)
	cmd := exec.Command(binPath, args...)
	cmd.Stdin = nil
	cmd.Stdout = nil
	cmd.Stderr = nil
	if err := cmd.Start(); err != nil {
		return fmt.Errorf("start syncfs helper for %s: %w", hostMountPath, err)
	}
	done := make(chan error, 1)
	go func() {
		done <- cmd.Wait()
	}()
	if mountCtx == nil {
		if waitErr := <-done; waitErr != nil {
			return fmt.Errorf("syncfs helper failed for %s: %w", hostMountPath, waitErr)
		}
		return nil
	}
	select {
	case waitErr := <-done:
		if waitErr != nil {
			return fmt.Errorf("syncfs helper failed for %s: %w", hostMountPath, waitErr)
		}
		return nil
	case <-mountCtx.Done():
		if cmd.Process != nil {
			_ = cmd.Process.Kill()
		}
		return fmt.Errorf("syncfs helper timed out for %s: %w", hostMountPath, mountCtx.Err())
	}
}

func hasMountOptionToken(optsCSV, want string) bool {
	for _, tok := range strings.Split(optsCSV, ",") {
		if strings.TrimSpace(tok) == want {
			return true
		}
	}
	return false
}

func isExcludedOrPodLocalSyncfsFSType(fsType string) bool {
	fsLower := strings.ToLower(strings.TrimSpace(fsType))
	if fsLower == "" {
		return true
	}
	if strings.HasPrefix(fsLower, "cgroup") {
		return true
	}
	switch fsLower {
	case "overlay", "aufs", "proc", "sysfs", "tmpfs", "ramfs", "devtmpfs",
		"devpts", "mqueue", "hugetlbfs", "pstore", "bpf", "tracefs", "debugfs",
		"securityfs", "configfs", "fusectl", "autofs", "nsfs", "sockfs", "pipefs",
		"rpc_pipefs", "squashfs", "erofs", "iso9660", "selinuxfs", "efivarfs":
		return true
	default:
		return false
	}
}

func isPodLocalNonPersistentVolume(v corev1.Volume) bool {
	return v.EmptyDir != nil ||
		v.HostPath != nil ||
		v.ConfigMap != nil ||
		v.Secret != nil ||
		v.DownwardAPI != nil ||
		v.Projected != nil
}

type writableExternalMount struct {
	mountPoint string
	fsType     string
	source     string
}

func addMountPathWithVarRunAlias(dst map[string]bool, rawPath string) {
	p := filepath.Clean("/" + strings.TrimSpace(rawPath))
	if p == "" || p == "/" || p == "." {
		return
	}
	dst[p] = true
	switch {
	case p == "/var/run":
		dst["/run"] = true
	case strings.HasPrefix(p, "/var/run/"):
		dst["/run/"+strings.TrimPrefix(p, "/var/run/")] = true
	case p == "/run":
		dst["/var/run"] = true
	case strings.HasPrefix(p, "/run/"):
		dst["/var/run/"+strings.TrimPrefix(p, "/run/")] = true
	}
}

func parseWritableExternalizedMountsFromMountInfo(mountinfoContent string, pod *corev1.Pod, containerName string) []writableExternalMount {
	return parseWritableExternalizedMountsInRoot(mountinfoContent, "", pod, containerName)
}

func parseWritableExternalizedMountsInRoot(mountinfoContent, containerRoot string, pod *corev1.Pod, containerName string) []writableExternalMount {
	podLocalMountPaths := make(map[string]bool)
	var hostPathRoots []string
	addHostPathRoot := func(raw string) {
		hp := filepath.Clean("/" + strings.TrimSpace(raw))
		if hp == "" || hp == "." || hp == "/" {
			return
		}
		candidates := []string{hp}
		switch {
		case hp == "/var/run":
			candidates = append(candidates, "/run")
		case strings.HasPrefix(hp, "/var/run/"):
			candidates = append(candidates, "/run/"+strings.TrimPrefix(hp, "/var/run/"))
		case hp == "/run":
			candidates = append(candidates, "/var/run")
		case strings.HasPrefix(hp, "/run/"):
			candidates = append(candidates, "/var/run/"+strings.TrimPrefix(hp, "/run/"))
		}
		for _, c := range candidates {
			if !slices.Contains(hostPathRoots, c) {
				hostPathRoots = append(hostPathRoots, c)
			}
		}
	}

	if pod != nil {
		podLocalVolNames := make(map[string]bool)
		hostPathByVol := make(map[string]string)
		for _, v := range pod.Spec.Volumes {
			if isPodLocalNonPersistentVolume(v) || workload.IsReservedHibernautVolumeName(v.Name) {
				podLocalVolNames[v.Name] = true
			}
			if v.HostPath != nil && strings.TrimSpace(v.HostPath.Path) != "" {
				hp := filepath.Clean("/" + strings.TrimSpace(v.HostPath.Path))
				hostPathByVol[v.Name] = hp
				addHostPathRoot(hp)
			}
		}
		var rawPodLocalDests []string
		recordMounts := func(vms []corev1.VolumeMount) {
			for _, vm := range vms {
				mp := filepath.Clean("/" + strings.TrimSpace(vm.MountPath))
				if vm.ReadOnly || podLocalVolNames[vm.Name] {
					addMountPathWithVarRunAlias(podLocalMountPaths, mp)
					rawPodLocalDests = append(rawPodLocalDests, mp)
				}
				if hp, ok := hostPathByVol[vm.Name]; ok && strings.TrimSpace(vm.SubPath) != "" {
					addHostPathRoot(filepath.Join(hp, vm.SubPath))
				}
			}
		}
		for _, c := range pod.Spec.Containers {
			if containerName == "" || c.Name == containerName {
				recordMounts(c.VolumeMounts)
			}
		}
		if strings.TrimSpace(containerRoot) != "" && len(rawPodLocalDests) > 0 {
			for _, resolved := range snapshotruntime.ResolveEmptyDirDestsInRoot(containerRoot, rawPodLocalDests) {
				addMountPathWithVarRunAlias(podLocalMountPaths, resolved)
			}
		}
	}

	matchesHostPathSourceOrRoot := func(mountRoot, mountSrc string) bool {
		if len(hostPathRoots) == 0 {
			return false
		}
		cleanRoot := filepath.Clean("/" + strings.TrimSpace(mountRoot))
		cleanSrc := filepath.Clean("/" + strings.TrimSpace(mountSrc))
		for _, hp := range hostPathRoots {
			if cleanRoot == hp || strings.HasPrefix(cleanRoot, hp+"/") {
				return true
			}
			if strings.HasPrefix(strings.TrimSpace(mountSrc), "/") && (cleanSrc == hp || strings.HasPrefix(cleanSrc, hp+"/")) {
				return true
			}
		}
		return false
	}

	var out []writableExternalMount
	seenMountPoint := make(map[string]bool)
	for _, rawLine := range strings.Split(mountinfoContent, "\n") {
		line := strings.TrimSpace(rawLine)
		if line == "" {
			continue
		}
		left, right, hasSep := strings.Cut(line, " - ")
		if !hasSep {
			continue
		}
		lFields := strings.Fields(left)
		rFields := strings.Fields(right)
		if len(lFields) < 6 || len(rFields) < 2 {
			continue
		}
		mountRoot := unescapeMountInfoField(lFields[3])
		mp := filepath.Clean(unescapeMountInfoField(lFields[4]))
		mountOpts := lFields[5]
		fsType := strings.TrimSpace(rFields[0])
		mountSrc := unescapeMountInfoField(rFields[1])
		superOpts := ""
		if len(rFields) >= 3 {
			superOpts = rFields[2]
		}

		if hasMountOptionToken(mountOpts, "ro") || hasMountOptionToken(superOpts, "ro") {
			continue
		}
		if isExcludedOrPodLocalSyncfsFSType(fsType) {
			continue
		}
		if mp == "/" || mp == "." ||
			mp == "/proc" || strings.HasPrefix(mp, "/proc/") ||
			mp == "/sys" || strings.HasPrefix(mp, "/sys/") ||
			mp == "/dev" || strings.HasPrefix(mp, "/dev/") ||
			mp == "/etc/hosts" || mp == "/etc/hostname" || mp == "/etc/resolv.conf" ||
			mp == "/snapshot-control" || strings.HasPrefix(mp, "/snapshot-control/") ||
			mp == "/tmp/snapshot-cuda" || strings.HasPrefix(mp, "/tmp/snapshot-cuda/") ||
			mp == "/var/criu-work" || strings.HasPrefix(mp, "/var/criu-work/") ||
			mp == "/spot-bin" || strings.HasPrefix(mp, "/spot-bin/") {
			continue
		}
		if podLocalMountPaths[mp] || matchesHostPathSourceOrRoot(mountRoot, mountSrc) {
			continue
		}
		if strings.Contains(mountRoot, "kubernetes.io~empty-dir") ||
			strings.Contains(mountRoot, "kubernetes.io~secret") ||
			strings.Contains(mountRoot, "kubernetes.io~configmap") ||
			strings.Contains(mountRoot, "kubernetes.io~projected") ||
			strings.Contains(mountRoot, "kubernetes.io~downward-api") ||
			strings.HasSuffix(mountRoot, "/etc-hosts") ||
			strings.Contains(mountRoot, "/containers/") {
			continue
		}
		if seenMountPoint[mp] {
			continue
		}
		seenMountPoint[mp] = true
		out = append(out, writableExternalMount{
			mountPoint: mp,
			fsType:     fsType,
			source:     mountSrc,
		})
	}
	return out
}

func (a *HibernautAgent) syncWritableExternalMountsBeforeCommit(ctx context.Context, pod *corev1.Pod, containerName string, hostPID int) error {
	if hostPID <= 1 || (syncfsMountFunc == nil && syncfsMountContextFunc == nil) {
		return nil
	}
	if ctx != nil && ctx.Err() != nil {
		return ctx.Err()
	}
	procRoot := strings.TrimSpace(agentProcRootPath)
	if procRoot == "" {
		procRoot = snapshotruntime.HostProcPath
	}
	pidStr := strconv.Itoa(hostPID)
	mountInfoPath := filepath.Join(procRoot, pidStr, "mountinfo")
	rawMountInfo, err := os.ReadFile(mountInfoPath)
	if err != nil {
		if errors.Is(err, fs.ErrNotExist) || errors.Is(err, syscall.ESRCH) {
			return nil
		}
		return fmt.Errorf("read container mountinfo %s: %w", mountInfoPath, err)
	}
	containerRoot := filepath.Join(procRoot, pidStr, "root")
	mounts := parseWritableExternalizedMountsInRoot(string(rawMountInfo), containerRoot, pod, containerName)
	if len(mounts) == 0 {
		return nil
	}
	for _, m := range mounts {
		if ctx != nil && ctx.Err() != nil {
			return ctx.Err()
		}
		podName := ""
		if pod != nil {
			podName = pod.Name
		}
		if a != nil && strings.HasPrefix(strings.ToLower(strings.TrimSpace(m.fsType)), "fuse") {
			a.log.Info("Advisory: FUSE mount syncfs flushes kernel page cache only; open-write file handles require application fsync or close for remote durability",
				"pod", podName,
				"mountPoint", m.mountPoint,
				"fsType", m.fsType,
				"source", m.source,
			)
		}
		relMP := strings.TrimPrefix(m.mountPoint, "/")
		hostMountPath := filepath.Join(containerRoot, relMP)
		t0 := time.Now()
		var syncErr error
		if syncfsMountFunc != nil {
			syncErr = syncfsMountFunc(hostMountPath)
		} else {
			mountCtx, cancelMount := deriveSyncfsMountContext(ctx)
			syncErr = syncfsMountContextFunc(mountCtx, hostMountPath)
			cancelMount()
		}
		if syncErr != nil {
			return fmt.Errorf("syncfs writable externalized mount %s (fsType=%s source=%s) via %s: %w",
				m.mountPoint, m.fsType, m.source, hostMountPath, syncErr)
		}
		elapsedMs := time.Since(t0).Milliseconds()
		if a != nil {
			a.log.Info("Synced writable externalized mount before GCS checkpoint commit",
				"pod", podName,
				"mountPoint", m.mountPoint,
				"fsType", m.fsType,
				"source", m.source,
				"elapsedMs", elapsedMs,
			)
		}
	}
	return nil
}

func (a *HibernautAgent) promoteCommittedCapture(
	ctx context.Context,
	pod *corev1.Pod,
	contentUID, uploadBucket, prevCommittedID, prevCommittedBucket, evictedPrevID, evictedPrevBucket, containerName string,
	start time.Time,
	localDuration time.Duration,
	totalBytes int64,
	throughputMBps float64,
	uploadSummary string,
	intent captureIntent,
) {
	a.promoteCommittedCaptureWithEarlyStatus(ctx, pod, contentUID, uploadBucket, prevCommittedID, prevCommittedBucket, evictedPrevID, evictedPrevBucket, containerName, start, localDuration, totalBytes, throughputMBps, uploadSummary, intent, nil, nil)
}

func (a *HibernautAgent) isWorkloadCurrentlyKueueSuspended(ctx context.Context, pod *corev1.Pod) bool {
	if a == nil || pod == nil {
		return true
	}
	target, ok := resolvePodMigrationTarget(pod)
	if !ok {
		return true
	}
	checkCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), 3*time.Second)
	defer cancel()

	// 1. Inspect Hibernaut CR: if already in Migrating/Restoring/Resumed or a replacement
	// destination node claimed targetNode, the workload is no longer suspended. Also recover
	// spec.workloadKind / spec.workloadName if pod was already disowned mid-capture.
	myNode := strings.TrimSpace(a.effectiveNodeName())
	if a.dynClient != nil && target.HibernautName != "" {
		if sm, err := a.dynClient.Resource(hibernautGVR).Namespace(pod.Namespace).Get(checkCtx, target.HibernautName, metav1.GetOptions{}); err == nil && sm != nil {
			smPhase, _, _ := unstructured.NestedString(sm.Object, "status", "phase")
			smPhase = strings.TrimSpace(smPhase)
			if smPhase == "Migrating" || smPhase == "Restoring" || smPhase == "Resumed" {
				return false
			}
			smTarget, _, _ := unstructured.NestedString(sm.Object, "status", "targetNode")
			smTarget = strings.TrimSpace(smTarget)
			if smTarget != "" && smTarget != myNode {
				return false
			}
			if target.WorkloadKind == workload.KindPod {
				specKind, _, _ := unstructured.NestedString(sm.Object, "spec", "workloadKind")
				specName, _, _ := unstructured.NestedString(sm.Object, "spec", "workloadName")
				if strings.TrimSpace(specKind) != "" && strings.TrimSpace(specName) != "" {
					target.WorkloadKind = strings.TrimSpace(specKind)
					target.WorkloadName = strings.TrimSpace(specName)
				}
			}
		}
	}

	// 2. Check if a non-terminating replacement Pod (e.g., carrying restore-from) already exists.
	if a.clientset != nil && target.HibernautName != "" {
		if podList, err := a.clientset.CoreV1().Pods(pod.Namespace).List(checkCtx, metav1.ListOptions{
			LabelSelector: workload.LabelMigration + "=" + target.HibernautName,
		}); err == nil && podList != nil {
			for i := range podList.Items {
				p := &podList.Items[i]
				if p.UID == pod.UID || p.Name == pod.Name {
					continue
				}
				if p.DeletionTimestamp != nil || p.Status.Phase == corev1.PodSucceeded || p.Status.Phase == corev1.PodFailed {
					continue
				}
				if p.Annotations[workload.AnnotationDisownedOnPreemption] == "true" {
					continue
				}
				if strings.TrimSpace(p.Annotations[annRestoreFrom]) != "" || len(p.OwnerReferences) > 0 {
					return false
				}
			}
		}
	}

	// 3. Check live parent workload suspension state. On NotFound (such as MultiKueue worker
	// mirror eviction or tests without a parent object) or transient error, default conservatively
	// to true so genuine suspensions remain Suspended.
	switch target.WorkloadKind {
	case workload.KindJob:
		if a.clientset == nil {
			return true
		}
		job, err := a.clientset.BatchV1().Jobs(pod.Namespace).Get(checkCtx, target.WorkloadName, metav1.GetOptions{})
		if err != nil || job == nil || job.DeletionTimestamp != nil {
			return true
		}
		return ptr.Deref(job.Spec.Suspend, false)
	case workload.KindJobSet:
		if a.dynClient == nil {
			return true
		}
		js, err := a.dynClient.Resource(jobSetGVR).Namespace(pod.Namespace).Get(checkCtx, target.WorkloadName, metav1.GetOptions{})
		if err != nil || js == nil || js.GetDeletionTimestamp() != nil {
			return true
		}
		susp, _, _ := unstructured.NestedBool(js.Object, "spec", "suspend")
		return susp
	case workload.KindPyTorchJob:
		if a.dynClient == nil {
			return true
		}
		ptj, err := a.dynClient.Resource(pyTorchJobGVR).Namespace(pod.Namespace).Get(checkCtx, target.WorkloadName, metav1.GetOptions{})
		if err != nil || ptj == nil || ptj.GetDeletionTimestamp() != nil {
			return true
		}
		susp, _, _ := unstructured.NestedBool(ptj.Object, "spec", "runPolicy", "suspend")
		return susp
	case workload.KindStatefulSet:
		if a.clientset == nil {
			return true
		}
		sts, err := a.clientset.AppsV1().StatefulSets(pod.Namespace).Get(checkCtx, target.WorkloadName, metav1.GetOptions{})
		if err != nil || sts == nil || sts.DeletionTimestamp != nil {
			return true
		}
		reps := int32(ptr.Deref(sts.Spec.Replicas, 1))
		if ord, okOrd := parseAgentPodOrdinal(pod.Name); (okOrd && int32(ord) >= reps) || reps <= 0 {
			return true
		}
		return false
	default:
		return true
	}
}

func (a *HibernautAgent) promoteCommittedCaptureWithEarlyStatus(
	ctx context.Context,
	pod *corev1.Pod,
	contentUID, uploadBucket, prevCommittedID, prevCommittedBucket, evictedPrevID, evictedPrevBucket, containerName string,
	start time.Time,
	localDuration time.Duration,
	totalBytes int64,
	throughputMBps float64,
	uploadSummary string,
	intent captureIntent,
	earlyStatusPersisted *atomic.Bool,
	earlyStatusDone <-chan struct{},
) {
	nodeName := a.effectiveNodeName()
	elapsed := time.Since(start)
	duration := elapsed.Round(time.Millisecond).String()
	metrics.Default().ObserveCheckpoint(elapsed.Seconds(), totalBytes, throughputMBps)
	a.cleanupLocalSnapshotAsync(contentUID, containerName)

	// If Kueue re-admitted the workload (or spawned a replacement Pod) while
	// this preemption capture was still uploading, promote directly to Migrating instead of Suspended.
	midCaptureReadmitted := false
	if intent.postPhase == "Suspended" && !a.isWorkloadCurrentlyKueueSuspended(ctx, pod) {
		intent.postPhase = "Migrating"
		intent.isKueueSuspend = false
		intent.disownPod = !isControllerlessKindPod(pod)
		midCaptureReadmitted = true
	}

	a.log.Info("Checkpoint completed and verified committed",
		"pod", pod.Name,
		"contentUID", contentUID,
		"bucket", uploadBucket,
		"postPhase", intent.postPhase,
		"midCaptureReadmitted", midCaptureReadmitted,
		"localDuration", localDuration.String(),
		"totalDuration", duration,
	)

	msg := fmt.Sprintf("Snapshot %s saved in %s (local dump %s)%s; migrating workload off node %s",
		contentUID, duration, localDuration.String(), uploadSummary, nodeName)
	if midCaptureReadmitted {
		msg = fmt.Sprintf("Snapshot %s saved in %s (local dump %s)%s; workload re-admitted during capture, migrating off node %s",
			contentUID, duration, localDuration.String(), uploadSummary, nodeName)
	} else if intent.isKueueSuspend {
		msg = fmt.Sprintf("Snapshot %s saved in %s (local dump %s)%s; workload suspended on Kueue eviction (%s) and ready for re-admission",
			contentUID, duration, localDuration.String(), uploadSummary, intent.reasonLabel)
	}

	migrationFields := map[string]interface{}{
		"phase":                    intent.postPhase,
		"lastSnapshotID":           contentUID,
		"snapshotBucket":           uploadBucket,
		"lastSnapshotCreatedAt":    time.Now().UTC().Format(time.RFC3339),
		"inProgressSnapshotID":     "",
		"inProgressSnapshotBucket": "",
		"captureDeadline":          "",
		"containerName":            containerName,
		"lastSnapshotDuration":     duration,
		"currentNode":              "",
		"targetNode":               "",
		"preemptedNode":            intent.preemptedNode,
		"restoreAttempts":          int64(0),
		"restoreInterruptions":     int64(0),
		"postRestoreCrashCount":    int64(0),
		"restoreTargetSnapshotID":  "",
		"exhaustedSnapshotID":      "",
		"activeRestoreSnapshotID":  "",
		"activeRestoreStartedAt":   "",
		"failedRestoreNodes":       []interface{}{},
		"incompatibleRestoreNodes": []interface{}{},
		"incompatibleAccelerators": []interface{}{},
		"targetAccelerator":        nil,
		"message":                  msg,
	}
	if srcAccel := a.currentNodeGKEAccelerator(ctx); srcAccel != "" {
		migrationFields["targetAccelerator"] = srcAccel
	}
	a.clearSnapshotExitCountsForPod(pod)
	if intent.isKueueSuspend {
		migrationFields["kueueEvicted"] = true
	} else if midCaptureReadmitted {
		migrationFields["kueueEvicted"] = false
	}
	if prevCommittedID != "" && prevCommittedID != contentUID {
		migrationFields["previousSnapshotID"] = prevCommittedID
		migrationFields["previousSnapshotBucket"] = prevCommittedBucket
	}
	sm, outcome, curLastSnap := a.casPromoteCommittedCaptureWithEarlyStatus(ctx, pod, contentUID, migrationFields, earlyStatusPersisted, earlyStatusDone)
	if outcome == promoteAbortedByWatchdog {
		curLastSnap = strings.TrimSpace(curLastSnap)
		prevTrim := strings.TrimSpace(prevCommittedID)
		noNewerReplacement := (prevTrim != "" && curLastSnap == prevTrim) || (prevTrim == "" && curLastSnap == "")
		if noNewerReplacement {
			retainMsg := fmt.Sprintf("Retaining committed snapshot %s in %s after watchdog promotion abort because Hibernaut lastSnapshotID (%q) has no newer replacement; orphan GC will manage lifecycle",
				contentUID, storageLabelForClient(a.gcsClient), curLastSnap)
			a.log.Info("WARNING: "+retainMsg,
				"pod", pod.Name,
				"contentUID", contentUID,
				"bucket", uploadBucket,
				"curLastSnapshotID", curLastSnap,
				"prevCommittedID", prevTrim,
			)
			refs := a.eventRefsForPod(ctx, pod, sm)
			events.Emit(ctx, a.clientset, "hibernaut-agent", nodeName, corev1.EventTypeWarning, events.ReasonSnapshotRetainedOnAbort, retainMsg, refs...)
			return
		}
		a.log.Info("WARNING: Aborting late snapshot promotion because Hibernaut CR was already replaced by newer snapshot",
			"pod", pod.Name,
			"contentUID", contentUID,
			"bucket", uploadBucket,
			"curLastSnapshotID", curLastSnap,
		)
		if a.gcsClient != nil && strings.TrimSpace(contentUID) != "" {
			delCtx, cancelDel := context.WithTimeout(context.Background(), 45*time.Second)
			defer cancelDel()
			_, _ = a.deleteSnapshotFromBuckets(delCtx, pod.Namespace, contentUID, uploadBucket)
		}
		return
	}
	if outcome == promoteSuperseded {
		supMsg := fmt.Sprintf("Retaining committed snapshot %s in %s without overwriting Hibernaut status or state.json because another pod superseded %s",
			contentUID, storageLabelForClient(a.gcsClient), pod.Name)
		a.log.Info("WARNING: "+supMsg, "pod", pod.Name, "contentUID", contentUID, "bucket", uploadBucket)
		refs := a.eventRefsForPod(ctx, pod, sm)
		events.Emit(ctx, a.clientset, "hibernaut-agent", nodeName, corev1.EventTypeWarning, "SnapshotSuperseded", supMsg, refs...)
		if intent.disownPod {
			a.disownAndDeletePod(ctx, pod)
		}
		return
	}
	if outcome == promoteFailedTransient {
		a.log.Error(nil, "Skipping state.json overwrite and retaining committed snapshot and N-2 snapshot in GCS after transient Hibernaut status promotion error",
			"pod", pod.Name, "contentUID", contentUID, "evictedPrevID", evictedPrevID)
		if intent.disownPod {
			a.disownAndDeletePod(ctx, pod)
		}
		return
	}

	refs := a.eventRefsForPod(ctx, pod, sm)
	events.Emit(ctx, a.clientset, "hibernaut-agent", nodeName, corev1.EventTypeNormal, events.ReasonSnapshotSaved, msg, refs...)
	if intent.isKueueSuspend {
		events.Emit(ctx, a.clientset, "hibernaut-agent", nodeName, corev1.EventTypeNormal, events.ReasonKueueSuspended, msg, refs...)
	}

	// Section 4.2 & Persist cross-cluster WorkloadState in GCS only after status
	// promotion succeeded or confirmed NotFound (MultiKueue mirror CR deleted), never on unknown transient API failure.
	a.persistWorkloadState(ctx, pod, sm, containerName, contentUID, uploadBucket, prevCommittedID, prevCommittedBucket, intent.postPhase)

	if intent.disownPod {
		a.disownAndDeletePod(ctx, pod)
	}

	if outcome != promoteSucceeded {
		return
	}

	// Retain prevCommittedID (N-1) in GCS so can fall back to N-1 if N fails restore;
	// only garbage-collect evictedPrevID (N-2) when neither active restore lease nor 24h TTL applies.
	if a.gcsClient != nil && evictedPrevID != "" && evictedPrevID != contentUID && evictedPrevID != prevCommittedID {
		a.deleteEvictedSnapshotAfterCommit(pod, contentUID, uploadBucket, evictedPrevID, evictedPrevBucket, containerName)
	}
}

func (a *HibernautAgent) recordWorkloadStateSyncFailure(ctx context.Context, pod *corev1.Pod, sm *unstructured.Unstructured, logicalKey, lastSnapID string, saveErr error) {
	metrics.RecordWorkloadStateSyncFailure("agent")
	if a != nil && a.metrics != nil && a.metrics != metrics.Default() {
		a.metrics.RecordWorkloadStateSyncFailure("agent")
	}
	if a == nil {
		return
	}
	now := time.Now()
	a.workloadStateEventMu.Lock()
	if a.lastWorkloadStateEvAt == nil {
		a.lastWorkloadStateEvAt = make(map[string]time.Time)
	}
	lastAt := a.lastWorkloadStateEvAt[logicalKey]
	if !lastAt.IsZero() && now.Sub(lastAt) < workloadStateSyncEventMinInterval {
		a.workloadStateEventMu.Unlock()
		return
	}
	a.lastWorkloadStateEvAt[logicalKey] = now
	a.workloadStateEventMu.Unlock()

	baseCtx := ctx
	if baseCtx == nil {
		baseCtx = context.Background()
	}
	evCtx, cancelEv := context.WithTimeout(context.WithoutCancel(baseCtx), 5*time.Second)
	defer cancelEv()
	msg := fmt.Sprintf("Failed to sync cross-cluster WorkloadState for %s (snapshot %s) to %s bucket %s: %v",
		logicalKey, lastSnapID, storageLabelForClient(a.gcsClient), cmp.Or(a.gcsClient.Bucket, "unknown"), saveErr)
	refs := a.eventRefsForPod(evCtx, pod, sm)
	events.Emit(evCtx, a.clientset, "hibernaut-agent", a.effectiveNodeName(), corev1.EventTypeWarning, events.ReasonWorkloadStateSyncFailed, msg, refs...)
}

const (
	defaultWorkloadStatePersistTimeout = 30 * time.Second
	agentProcessShutdownPersistBudget  = 12 * time.Second
	minWorkloadStatePersistTimeout     = 2 * time.Second
	workloadStateShutdownSafetyMargin  = 2 * time.Second
)

func (a *HibernautAgent) markProcessShuttingDown() {
	if a == nil {
		return
	}
	a.mu.Lock()
	if a.processShutdownAt.IsZero() {
		a.processShutdownAt = time.Now()
	}
	a.mu.Unlock()
}

func (a *HibernautAgent) persistWorkloadStateTimeout(pod *corev1.Pod) time.Duration {
	budget := defaultWorkloadStatePersistTimeout
	if a != nil {
		a.mu.Lock()
		detectedAt := a.preemptionDetectedAt
		procStopAt := a.processShutdownAt
		a.mu.Unlock()
		if !detectedAt.IsZero() {
			grace := time.Duration(parsePositiveIntEnv("HIBERNAUT_SPOT_CAPTURE_TIMEOUT_SECONDS", 110)) * time.Second
			if nonCrit, ok := readHostKubeletNonCriticalGrace(); ok && nonCrit > 0 {
				grace = nonCrit
			}
			rem := grace - time.Since(detectedAt) - workloadStateShutdownSafetyMargin
			if rem < minWorkloadStatePersistTimeout {
				rem = minWorkloadStatePersistTimeout
			}
			if rem < budget {
				budget = rem
			}
		}
		if !procStopAt.IsZero() {
			rem := agentProcessShutdownPersistBudget - time.Since(procStopAt) - workloadStateShutdownSafetyMargin
			if rem < minWorkloadStatePersistTimeout {
				rem = minWorkloadStatePersistTimeout
			}
			if rem < budget {
				budget = rem
			}
		}
	}
	if pod != nil && hasKubeletShutdownDisruption(pod) && pod.DeletionTimestamp != nil {
		rem := time.Until(pod.DeletionTimestamp.Time) - workloadStateShutdownSafetyMargin
		if rem < minWorkloadStatePersistTimeout {
			rem = minWorkloadStatePersistTimeout
		}
		if rem < budget {
			budget = rem
		}
	}
	return budget
}

func (a *HibernautAgent) persistWorkloadState(ctx context.Context, pod *corev1.Pod, sm *unstructured.Unstructured, containerName, lastSnapID, lastSnapBucket, prevSnapID, prevSnapBucket, phase string) {
	a.persistWorkloadStateExcludingSnapshots(ctx, pod, sm, containerName, lastSnapID, lastSnapBucket, prevSnapID, prevSnapBucket, phase)
}

func (a *HibernautAgent) persistWorkloadStateExcludingSnapshots(ctx context.Context, pod *corev1.Pod, sm *unstructured.Unstructured, containerName, lastSnapID, lastSnapBucket, prevSnapID, prevSnapBucket, phase string, excludedSnapshotIDs ...string) {
	if a.gcsClient == nil {
		return
	}
	target, ok := resolvePodMigrationTarget(pod)
	if !ok || target.LogicalKey == "" {
		return
	}
	if ctx == nil {
		ctx = context.Background()
	}
	persistCtx, cancelPersist := context.WithTimeout(context.WithoutCancel(ctx), a.persistWorkloadStateTimeout(pod))
	defer cancelPersist()

	stateClient := a.clientForPodAndBucket(pod, a.gcsClient.Bucket).WithNamespace("")
	if strings.TrimSpace(lastSnapID) == "" && len(excludedSnapshotIDs) == 0 {
		_ = stateClient.DeleteWorkloadState(persistCtx, target.LogicalKey)
		return
	}
	var preempts, coldRestarts int64
	var activeRestoreSnap string
	if sm != nil {
		preempts, _, _ = unstructured.NestedInt64(sm.Object, "status", "preemptionCount")
		coldRestarts, _, _ = unstructured.NestedInt64(sm.Object, "status", "coldRestartCount")
		activeRestoreSnap, _, _ = unstructured.NestedString(sm.Object, "status", "activeRestoreSnapshotID")
		if strings.TrimSpace(lastSnapID) != "" && lastSnapBucket == "" {
			lastSnapBucket, _, _ = unstructured.NestedString(sm.Object, "status", "snapshotBucket")
		}
		if strings.TrimSpace(prevSnapID) != "" && prevSnapBucket == "" {
			prevSnapBucket, _, _ = unstructured.NestedString(sm.Object, "status", "previousSnapshotBucket")
		}
	}
	if preempts == 0 {
		preempts = 1
	}
	var prebuiltWorkload string
	if pod != nil && len(pod.Labels) > 0 {
		prebuiltWorkload = strings.TrimSpace(pod.Labels[workload.LabelKueuePrebuiltWorkload])
	}
	explicitWorkloadKey := workload.PodHasExplicitWorkloadKey(pod, target)
	var specFingerprint, hibUID, ownerUID string
	if sm != nil {
		hibUID = strings.TrimSpace(string(sm.GetUID()))
		for _, ref := range sm.GetOwnerReferences() {
			if ref.Controller != nil && *ref.Controller && ref.UID != "" {
				ownerUID = strings.TrimSpace(string(ref.UID))
				break
			}
		}
		if ownerUID == "" && target.WorkloadKind == workload.KindPod && sm.GetAnnotations() != nil {
			ownerUID = strings.TrimSpace(sm.GetAnnotations()[annOwnerUID])
		}
		if smPrebuilt, _, _ := unstructured.NestedString(sm.Object, "spec", "prebuiltWorkloadName"); strings.TrimSpace(smPrebuilt) != "" && prebuiltWorkload == "" {
			prebuiltWorkload = strings.TrimSpace(smPrebuilt)
		}
		if smExplicit, hasExplicit, _ := unstructured.NestedBool(sm.Object, "spec", "explicitWorkloadKey"); hasExplicit {
			explicitWorkloadKey = smExplicit
		}
		if smFP, _, _ := unstructured.NestedString(sm.Object, "spec", "specFingerprint"); strings.TrimSpace(smFP) != "" {
			specFingerprint = strings.TrimSpace(smFP)
		}
	}
	if hibUID == "" && a.hibernautLister != nil && pod != nil && strings.TrimSpace(target.HibernautName) != "" {
		if obj, err := a.hibernautLister.ByNamespace(pod.Namespace).Get(target.HibernautName); err == nil {
			if u, uOK := obj.(*unstructured.Unstructured); uOK && u != nil {
				hibUID = strings.TrimSpace(string(u.GetUID()))
			}
		}
	}
	if ownerUID == "" && pod != nil && target.WorkloadKind != "" && target.WorkloadKind != workload.KindPod && target.WorkloadKind != workload.KindJobSet {
		if ref, hasRef := workload.FindControllerOwnerRef(pod, target.WorkloadKind); hasRef {
			ownerUID = strings.TrimSpace(string(ref.UID))
		}
	}
	if specFingerprint == "" && pod != nil {
		specFingerprint = workload.ComputePodSpecFingerprint(target.WorkloadKind, &pod.Spec)
	}
	lastCreatedAt, prevCreatedAt := snapshotCreatedAtsForState(sm, lastSnapID, prevSnapID)
	if saveErr := stateClient.SaveWorkloadStateExcludingSnapshots(persistCtx, gcsstore.WorkloadState{
		LogicalKey:                target.LogicalKey,
		Namespace:                 target.Namespace,
		WorkloadKind:              target.WorkloadKind,
		WorkloadName:              target.WorkloadName,
		HibernautUID:              hibUID,
		OwnerUID:                  ownerUID,
		PrebuiltWorkloadName:      prebuiltWorkload,
		ExplicitWorkloadKey:       explicitWorkloadKey,
		SpecFingerprint:           specFingerprint,
		ContainerName:             containerName,
		LastSnapshotID:            lastSnapID,
		SnapshotBucket:            strings.TrimSpace(lastSnapBucket),
		LastSnapshotCreatedAt:     lastCreatedAt,
		PreviousSnapshotID:        prevSnapID,
		PreviousSnapshotBucket:    strings.TrimSpace(prevSnapBucket),
		PreviousSnapshotCreatedAt: prevCreatedAt,
		ActiveRestoreSnapshotID:   strings.TrimSpace(activeRestoreSnap),
		Phase:                     phase,
		PreemptionCount:           preempts,
		ColdRestartCount:          coldRestarts,
		FallbackPolicy:            getFallbackPolicy(pod),
		UpdatedAt:                 time.Now().UTC(),
	}, excludedSnapshotIDs...); saveErr != nil {
		a.log.Error(saveErr, "Failed to persist cross-cluster WorkloadState to GCS", "logicalKey", target.LogicalKey, "snapshotID", lastSnapID)
		a.recordWorkloadStateSyncFailure(persistCtx, pod, sm, target.LogicalKey, lastSnapID, saveErr)
	}
}

// snapshotCreatedAtsForState returns the commit timestamps that sm's status records for
// lastSnapID and prevSnapID, matching each ID against status.lastSnapshotID and
// status.previousSnapshotID so a stale or not-yet-promoted CR never stamps another
// snapshot's timestamp. A timestamp that sm does not record (nil sm, pre-v0.1.2 status, or
// an ID sm does not reference) is returned empty rather than guessed, so maxSnapshotAge
// hydration falls back to the snapshot index CreatedAt.
func snapshotCreatedAtsForState(sm *unstructured.Unstructured, lastSnapID, prevSnapID string) (lastCreatedAt, prevCreatedAt string) {
	if sm == nil {
		return "", ""
	}
	recorded := make(map[string]string, 2)
	for _, f := range [][2]string{
		{"previousSnapshotID", "previousSnapshotCreatedAt"},
		{"lastSnapshotID", "lastSnapshotCreatedAt"},
	} {
		id, _, _ := unstructured.NestedString(sm.Object, "status", f[0])
		createdAt, _, _ := unstructured.NestedString(sm.Object, "status", f[1])
		if id = strings.TrimSpace(id); id != "" {
			recorded[id] = strings.TrimSpace(createdAt)
		}
	}
	return recorded[strings.TrimSpace(lastSnapID)], recorded[strings.TrimSpace(prevSnapID)]
}

// startPreDumpMetadataTasks runs the initial "Snapshotting" Hibernaut status update,
// PreemptionDetected Kubernetes Event emission, and Pod OwnerReference/label disownment
// concurrently in a background goroutine so GPU quiesce and CUDA
// host evacuation start immediately.
//
// The returned waitPreDump barrier is idempotent and race-free across repeated or concurrent
// calls (e.g., both executor.CheckpointRequest.BeforeCRIUDump and post-Checkpoint join).
// Even when waitCtx expires early, waitPreDump cancels the background task context and waits
// for the goroutine to settle before returning so background status updates can never race
// with subsequent rollback/commit mutations.
func (a *HibernautAgent) startPreDumpMetadataTasks(
	parentCtx context.Context,
	pod *corev1.Pod,
	snapFields map[string]interface{},
	detectMsg string,
	disownPod bool,
) func(context.Context) error {
	return a.startPreDumpMetadataTasksWithStatus(parentCtx, pod, snapFields, detectMsg, disownPod, nil, nil)
}

func (a *HibernautAgent) startPreDumpMetadataTasksWithStatus(
	parentCtx context.Context,
	pod *corev1.Pod,
	snapFields map[string]interface{},
	detectMsg string,
	disownPod bool,
	earlyStatusPersisted *atomic.Bool,
	earlyStatusDone chan struct{},
) func(context.Context) error {
	if parentCtx == nil {
		parentCtx = context.Background()
	}
	var podSnap *corev1.Pod
	if pod != nil {
		podSnap = pod.DeepCopy()
	}
	fieldsCopy := make(map[string]interface{}, len(snapFields))
	for k, v := range snapFields {
		fieldsCopy[k] = v
	}

	taskCtx, cancelTask := context.WithTimeout(context.WithoutCancel(parentCtx), 15*time.Second)
	done := make(chan struct{})
	var cancelOnce sync.Once
	var settleOnce sync.Once

	go func() {
		defer func() {
			if earlyStatusDone != nil {
				close(earlyStatusDone)
			}
			close(done)
		}()
		nodeName := a.effectiveNodeName()
		target, hasTarget := resolvePodMigrationTarget(podSnap)
		var smPre *unstructured.Unstructured
		snapshottingPersisted := a.dynClient == nil || !hasTarget || target.HibernautName == ""
		if !snapshottingPersisted {
			var uErr error
			for attempt := 0; attempt < 3; attempt++ {
				smPre, uErr = a.updateHibernautWithStatus(taskCtx, podSnap, fieldsCopy, false)
				if uErr == nil {
					snapshottingPersisted = true
					if earlyStatusPersisted != nil && smPre != nil {
						persistedInProg, _, _ := unstructured.NestedString(smPre.Object, "status", "inProgressSnapshotID")
						if strings.TrimSpace(persistedInProg) != "" {
							earlyStatusPersisted.Store(true)
						}
					}
					break
				}
				if apierrors.IsNotFound(uErr) {
					snapshottingPersisted = true
					break
				}
				if sleepAgentWithContext(taskCtx, 100*time.Millisecond) != nil {
					break
				}
			}
			if !snapshottingPersisted && uErr != nil {
				a.log.Error(uErr, "Failed to persist Snapshotting status before pre-dump disownment; skipping early disownment",
					"pod", podSnap.Name, "hibernaut", target.HibernautName)
			}
		}
		events.Emit(taskCtx, a.clientset, "hibernaut-agent", nodeName, corev1.EventTypeWarning, events.ReasonPreemptionDetected, detectMsg,
			a.eventRefsForPod(taskCtx, podSnap, smPre)...)
		// Only perform early pre-dump Pod disownment AFTER inProgressSnapshotID
		// has been persisted on the Hibernaut CR, and NEVER disown FixedPodIdentity workloads
		// (opted-in StatefulSet) pre-dump so fixed-ordinal pod recreation waits until post-commit delete.
		if disownPod && snapshottingPersisted && (!hasTarget || !target.FixedPodIdentity) {
			a.disownPodMetadataOnly(taskCtx, podSnap)
		}
	}()

	return func(waitCtx context.Context) error {
		if waitCtx == nil {
			waitCtx = context.Background()
		}
		select {
		case <-done:
			settleOnce.Do(func() {
				cancelOnce.Do(cancelTask)
			})
			return nil
		default:
		}
		var retErr error
		select {
		case <-done:
		case <-waitCtx.Done():
			retErr = waitCtx.Err()
			cancelOnce.Do(cancelTask)
			<-done
		}
		settleOnce.Do(func() {
			cancelOnce.Do(cancelTask)
			<-done
		})
		return retErr
	}
}

var agentDisownWatchFlushDelay = 150 * time.Millisecond

func (a *HibernautAgent) disownPodMetadataOnly(ctx context.Context, pod *corev1.Pod) bool {
	if pod == nil {
		return false
	}
	if t, ok := resolvePodMigrationTarget(pod); ok && t.FixedPodIdentity {
		return true
	}
	if a.useControllerProxy() {
		resp, err := a.callControllerAgentAction(ctx, internalauth.AgentActionRequest{
			Action:         internalauth.ActionDisownPod,
			PodNamespace:   pod.Namespace,
			PodName:        pod.Name,
			ExpectedPodUID: string(pod.UID),
		})
		if err != nil {
			a.log.Error(err, "Controller proxy disownPodMetadataOnly failed", "pod", pod.Name)
			return false
		}
		if !resp.Skipped {
			a.log.Info("Disowned preempted Pod via controller proxy to prevent PodFailurePolicy failure and backoff", "pod", pod.Name)
		}
		return true
	}
	if a.clientset == nil {
		return false
	}
	ns := pod.Namespace
	name := pod.Name
	for attempt := 0; attempt < 3; attempt++ {
		livePod, err := a.clientset.CoreV1().Pods(ns).Get(ctx, name, metav1.GetOptions{})
		if err != nil {
			if apierrors.IsNotFound(err) {
				return true
			}
			return false
		}
		if pod.UID != "" && livePod.UID != "" && livePod.UID != pod.UID {
			return true
		}
		if t, ok := resolvePodMigrationTarget(livePod); ok && t.FixedPodIdentity {
			return true
		}
		targetUID := livePod.UID

		// Phase 1: Strip OwnerReferences and controller-tracking labels
		// while preserving "batch.kubernetes.io/job-tracking" so kube-apiserver never deletes
		// an exited terminating Pod atomically inside Update without emitting MODIFIED.
		if livePod.Annotations == nil {
			livePod.Annotations = map[string]string{}
		}
		annChanged := false
		if t, ok := resolvePodMigrationTarget(livePod); ok && t.HibernautName != "" {
			if livePod.Annotations[workload.AnnotationOriginalMigration] != t.HibernautName {
				livePod.Annotations[workload.AnnotationOriginalMigration] = t.HibernautName
				annChanged = true
			}
		}
		if livePod.Annotations[workload.AnnotationDisownedOnPreemption] != "true" {
			livePod.Annotations[workload.AnnotationDisownedOnPreemption] = "true"
			annChanged = true
		}
		if _, hasReason := livePod.Annotations[workload.AnnotationDisownedReason]; hasReason {
			delete(livePod.Annotations, workload.AnnotationDisownedReason)
			annChanged = true
		}
		strippedChanged, hadJobTracking := workload.StripControllerOwnershipKeepFinalizers(livePod)
		phase1Updated := false
		if annChanged || strippedChanged {
			updatedPod, uErr := a.clientset.CoreV1().Pods(ns).Update(ctx, livePod, metav1.UpdateOptions{})
			if uErr != nil {
				if apierrors.IsNotFound(uErr) {
					return true
				}
				continue
			}
			if updatedPod != nil {
				livePod = updatedPod
			}
			phase1Updated = true
		}

		if phase1Updated && hadJobTracking && livePod.DeletionTimestamp != nil && agentDisownWatchFlushDelay > 0 {
			_ = sleepAgentWithContext(ctx, agentDisownWatchFlushDelay)
		}

		// Phase 2: Remove "batch.kubernetes.io/job-tracking" in a separate
		// Pods.Update call after Phase 1 persisted the orphaned Pod metadata.
		if hadJobTracking {
			phase2Done := false
			for fAttempt := 0; fAttempt < 3; fAttempt++ {
				if fAttempt > 0 {
					refetched, gErr := a.clientset.CoreV1().Pods(ns).Get(ctx, name, metav1.GetOptions{})
					if gErr != nil {
						if apierrors.IsNotFound(gErr) {
							return true
						}
						break
					}
					if targetUID != "" && refetched.UID != targetUID {
						return true
					}
					if len(refetched.OwnerReferences) > 0 {
						break
					}
					livePod = refetched
				}
				if !workload.StripJobTrackingFinalizer(livePod) {
					phase2Done = true
					break
				}
				if _, uErr2 := a.clientset.CoreV1().Pods(ns).Update(ctx, livePod, metav1.UpdateOptions{}); uErr2 == nil || apierrors.IsNotFound(uErr2) {
					phase2Done = true
					break
				} else if !apierrors.IsConflict(uErr2) {
					break
				}
			}
			if !phase2Done {
				continue
			}
		}

		if phase1Updated || hadJobTracking {
			a.log.Info("Disowned preempted Pod from workload controller to prevent PodFailurePolicy failure and backoff", "pod", name)
		}
		return true
	}
	return false
}

func resolvePodContainerID(ctx context.Context, rt snapshotruntime.Runtime, pod *corev1.Pod, containerName string) (string, error) {
	if rt == nil || pod == nil {
		return "", fmt.Errorf("runtime or pod is nil")
	}
	podUID := strings.TrimSpace(string(pod.UID))
	if uidRT, ok := rt.(snapshotruntime.PodUIDRuntime); ok && podUID != "" {
		return uidRT.ResolveContainerIDByPodUID(ctx, pod.Name, pod.Namespace, podUID, containerName)
	}
	return rt.ResolveContainerIDByPod(ctx, pod.Name, pod.Namespace, containerName)
}

func resolvePodContainerHostPID(ctx context.Context, rt snapshotruntime.Runtime, pod *corev1.Pod, containerName string) (int, error) {
	if rt == nil || pod == nil {
		return 0, fmt.Errorf("runtime or pod is nil")
	}
	podUID := strings.TrimSpace(string(pod.UID))
	if uidRT, ok := rt.(snapshotruntime.PodUIDRuntime); ok && podUID != "" {
		pid, _, err := uidRT.ResolveContainerByPodUID(ctx, pod.Name, pod.Namespace, podUID, containerName)
		return pid, err
	}
	pid, _, err := rt.ResolveContainerByPod(ctx, pod.Name, pod.Namespace, containerName)
	return pid, err
}

func (a *HibernautAgent) terminateFixedIdentityContainerBestEffort(ctx context.Context, pod *corev1.Pod) {
	if a == nil || a.rt == nil || pod == nil || len(pod.Spec.Containers) == 0 {
		return
	}
	containerName := pod.Spec.Containers[0].Name
	containerID := ""
	for _, cs := range pod.Status.ContainerStatuses {
		if cs.Name == containerName && strings.TrimSpace(cs.ContainerID) != "" {
			containerID = cs.ContainerID
			break
		}
	}
	termCtx, cancel := context.WithTimeout(ctx, 5*time.Second)
	defer cancel()
	if containerID == "" {
		if resolved, err := resolvePodContainerID(termCtx, a.rt, pod, containerName); err == nil && resolved != "" {
			containerID = resolved
		}
	}
	if containerID != "" {
		_ = a.rt.TerminateContainer(termCtx, containerID)
	}
}

func (a *HibernautAgent) disownAndDeletePod(ctx context.Context, pod *corev1.Pod) {
	if pod == nil {
		return
	}
	fixedIdentity := false
	if t, ok := resolvePodMigrationTarget(pod); ok && t.FixedPodIdentity {
		fixedIdentity = true
		// Stop the checkpointed ordinal container in CRI before zero-grace pod deletion so
		// restartPolicy=Always cannot respawn it or hold GPUs when the recreated ordinal schedules.
		a.terminateFixedIdentityContainerBestEffort(ctx, pod)
	}
	if a.useControllerProxy() {
		action := internalauth.ActionDisownAndDeletePod
		if fixedIdentity {
			action = internalauth.ActionDeleteFixedIdentityPod
		}
		if _, err := a.callControllerAgentAction(ctx, internalauth.AgentActionRequest{
			Action:         action,
			PodNamespace:   pod.Namespace,
			PodName:        pod.Name,
			ExpectedPodUID: string(pod.UID),
		}); err != nil {
			a.log.Error(err, "Controller proxy pod delete failed", "pod", pod.Name, "action", action)
		}
		return
	}
	if a.clientset == nil {
		return
	}
	if !fixedIdentity && !a.disownPodMetadataOnly(ctx, pod) {
		a.log.Error(nil, "Refusing to force-delete still-owned Pod after disownment failed", "pod", pod.Name)
		return
	}
	grace := int64(0)
	delOpts := metav1.DeleteOptions{
		GracePeriodSeconds: &grace,
	}
	if pod.UID != "" {
		uid := pod.UID
		delOpts.Preconditions = &metav1.Preconditions{UID: &uid}
	}
	_ = a.clientset.CoreV1().Pods(pod.Namespace).Delete(ctx, pod.Name, delOpts)
}

func (a *HibernautAgent) getCommittedAndPreviousSnapshotInfo(ctx context.Context, pod *corev1.Pod) (string, string, string, string, string) {
	target, ok := resolvePodMigrationTarget(pod)
	if !ok || target.HibernautName == "" || a.dynClient == nil {
		return "", "", "", "", ""
	}
	sm, err := a.dynClient.Resource(hibernautGVR).Namespace(pod.Namespace).Get(ctx, target.HibernautName, metav1.GetOptions{})
	if err != nil {
		return "", "", "", "", ""
	}
	lastID, _, _ := unstructured.NestedString(sm.Object, "status", "lastSnapshotID")
	lastBucket, _, _ := unstructured.NestedString(sm.Object, "status", "snapshotBucket")
	prevID, _, _ := unstructured.NestedString(sm.Object, "status", "previousSnapshotID")
	prevBucket, _, _ := unstructured.NestedString(sm.Object, "status", "previousSnapshotBucket")
	exhaustedID, _, _ := unstructured.NestedString(sm.Object, "status", "exhaustedSnapshotID")
	return strings.TrimSpace(lastID), strings.TrimSpace(lastBucket), strings.TrimSpace(prevID), strings.TrimSpace(prevBucket), strings.TrimSpace(exhaustedID)
}

func (a *HibernautAgent) resolveCommittedSnapshotBucket(ctx context.Context, pod *corev1.Pod, snapID string) string {
	if pod != nil && pod.Annotations != nil {
		if b := strings.TrimSpace(pod.Annotations[annSnapshotBucket]); b != "" {
			if sanitized := a.sanitizeAllowedBucket(b); sanitized != "" {
				return sanitized
			}
		}
	}
	if target, ok := resolvePodMigrationTarget(pod); ok && target.HibernautName != "" && a.dynClient != nil {
		if sm, err := a.dynClient.Resource(hibernautGVR).Namespace(pod.Namespace).Get(ctx, target.HibernautName, metav1.GetOptions{}); err == nil {
			lastID, _, _ := unstructured.NestedString(sm.Object, "status", "lastSnapshotID")
			lastBucket, _, _ := unstructured.NestedString(sm.Object, "status", "snapshotBucket")
			prevID, _, _ := unstructured.NestedString(sm.Object, "status", "previousSnapshotID")
			prevBucket, _, _ := unstructured.NestedString(sm.Object, "status", "previousSnapshotBucket")
			if strings.TrimSpace(lastID) == snapID && strings.TrimSpace(lastBucket) != "" {
				if sanitized := a.sanitizeAllowedBucket(lastBucket); sanitized != "" {
					return sanitized
				}
			}
			if strings.TrimSpace(prevID) == snapID && strings.TrimSpace(prevBucket) != "" {
				if sanitized := a.sanitizeAllowedBucket(prevBucket); sanitized != "" {
					return sanitized
				}
			}
			if strings.TrimSpace(lastBucket) != "" {
				if sanitized := a.sanitizeAllowedBucket(lastBucket); sanitized != "" {
					return sanitized
				}
			}
		}
	}
	if a.localBucket != "" {
		return a.localBucket
	}
	if a.gcsClient != nil {
		return a.gcsClient.Bucket
	}
	return ""
}

func (a *HibernautAgent) handleFailedCheckpointOrUpload(
	ctx context.Context,
	pod *corev1.Pod,
	failedContentUID, failedBucket, prevCommittedID, prevCommittedBucket, evictedPrevID, evictedPrevBucket, prevExhaustedID, containerName string,
	start time.Time,
	intent captureIntent,
	failErr error,
) {
	a.handleFailedCheckpointOrUploadWithEarlyStatus(ctx, pod, failedContentUID, failedBucket, prevCommittedID, prevCommittedBucket, evictedPrevID, evictedPrevBucket, prevExhaustedID, containerName, start, intent, failErr, nil, nil)
}

func (a *HibernautAgent) handleFailedCheckpointOrUploadWithEarlyStatus(
	ctx context.Context,
	pod *corev1.Pod,
	failedContentUID, failedBucket, prevCommittedID, prevCommittedBucket, evictedPrevID, evictedPrevBucket, prevExhaustedID, containerName string,
	start time.Time,
	intent captureIntent,
	failErr error,
	earlyStatusPersisted *atomic.Bool,
	earlyStatusDone <-chan struct{},
) {
	// (#642): Before treating the capture as failed or deleting any objects, check
	// whether gcs-index.json actually committed in GCS right before the timeout/RPC error.
	if a.gcsClient != nil && strings.TrimSpace(failedContentUID) != "" {
		verifyCtx, cancelVerify := context.WithTimeout(context.WithoutCancel(ctx), 10*time.Second)
		failedClient := a.clientForPodAndBucket(pod, failedBucket)
		idx, vErr := a.verifySnapshotCommittedWithRetry(verifyCtx, failedClient, failedContentUID, containerName)
		cancelVerify()
		if vErr == nil && idx != nil {
			a.log.Info("Recovered committed GCS snapshot despite late upload/commit error; promoting to lastSnapshotID",
				"pod", pod.Name, "contentUID", failedContentUID, "bucket", failedClient.Bucket, "originalErr", failErr.Error())
			localDur := time.Since(start).Round(time.Millisecond)
			mb := float64(idx.TotalBytes) / (1024.0 * 1024.0)
			storageLabel := "GCS"
			storageScheme := "gs"
			if failedClient != nil && failedClient.IsS3() {
				storageLabel = "S3"
				storageScheme = "s3"
			}
			summary := fmt.Sprintf(" [%s recovered commit: %.1f MiB across %d chunks to %s://%s/%s/%s]",
				storageLabel, mb, idx.TotalChunks, storageScheme, failedClient.Bucket, failedClient.Prefix, failedContentUID)
			a.promoteCommittedCaptureWithEarlyStatus(ctx, pod, failedContentUID, failedClient.Bucket, prevCommittedID, prevCommittedBucket, evictedPrevID, evictedPrevBucket, containerName, start, localDur, idx.TotalBytes, 0, summary, intent, earlyStatusPersisted, earlyStatusDone)
			return
		}
	}

	a.cleanupLocalSnapshotAsync(failedContentUID, containerName)
	var partialNote string
	shouldDeletePartial := false
	if a.gcsClient != nil && failedContentUID != "" && failedContentUID != prevCommittedID {
		if isTimeoutOrCancelError(failErr) {
			// Skip synchronous DeleteSnapshot on timeout/deadline so preemption budget
			// goes to status rollback; controller orphan GC cleans uncommitted in-progress.json chunks.
			partialNote = " (partial uncommitted objects deferred to controller orphan GC after timeout)"
			a.log.Info("Skipping synchronous partial snapshot deletion after capture timeout/cancellation; controller orphan GC will clean uncommitted objects",
				"contentUID", failedContentUID, "bucket", failedBucket)
		} else {
			// Roll back Hibernaut.status, WorkloadState, and pod disownment FIRST
			// before calling slow best-effort InspectSnapshotProgress / DeleteSnapshot.
			shouldDeletePartial = true
		}
	}
	if shouldDeletePartial {
		defer func() {
			bgCtx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
			defer cancel()
			failedClient := a.clientForPodAndBucket(pod, failedBucket)
			if prog, pErr := failedClient.InspectSnapshotProgress(bgCtx, failedContentUID, containerName); pErr == nil && prog != nil && prog.UploadedObjects > 0 {
				progGiB := float64(prog.UploadedBytes) / (1024 * 1024 * 1024)
				elapsedUp := time.Duration(0)
				if !prog.StartedAt.IsZero() && !prog.LastObjectAt.IsZero() && prog.LastObjectAt.After(prog.StartedAt) {
					elapsedUp = prog.LastObjectAt.Sub(prog.StartedAt).Round(100 * time.Millisecond)
				}
				a.log.Info("Partial snapshot progress before interruption",
					"contentUID", failedContentUID,
					"bucket", prog.Bucket,
					"uploadedChunks", prog.UploadedChunks,
					"uploadedGiB", fmt.Sprintf("%.2f", progGiB),
					"uploadElapsed", elapsedUp.String(),
					"avgThroughputMBps", fmt.Sprintf("%.1f", prog.AvgThroughputMBps),
				)
			}
			if delStats, delErr := failedClient.DeleteSnapshot(bgCtx, failedContentUID, a.log); delErr != nil {
				a.log.Error(delErr, "Failed to clean up partial uncommitted snapshot from GCS", "contentUID", failedContentUID, "bucket", failedClient.Bucket)
			} else if delStats.DeletedObjects > 0 {
				partialGiB := float64(delStats.ReclaimedBytes) / (1024 * 1024 * 1024)
				a.log.Info("Cleaned up partial uncommitted snapshot from GCS",
					"contentUID", failedContentUID,
					"bucket", failedClient.Bucket,
					"deletedObjects", delStats.DeletedObjects,
					"reclaimedBytes", delStats.ReclaimedBytes,
					"partialGiB", fmt.Sprintf("%.2f", partialGiB),
				)
			}
		}()
	}

	var currentSM *unstructured.Unstructured
	if target, ok := resolvePodMigrationTarget(pod); ok && target.HibernautName != "" && a.dynClient != nil {
		if fetched, gErr := a.dynClient.Resource(hibernautGVR).Namespace(pod.Namespace).Get(ctx, target.HibernautName, metav1.GetOptions{}); gErr == nil {
			currentSM = fetched
		}
	}
	maxAge := a.effectiveAgentMaxSnapshotAge(pod, currentSM)
	now := time.Now().UTC()
	var expiredIDs []string
	var expiredRefs []agentExpiredSnapshotRef
	expiredPriorMsg := ""

	if evictedPrevID != "" && maxAge > 0 {
		evCreatedAt := a.resolveAgentSnapshotCreatedAt(ctx, pod, currentSM, evictedPrevID, evictedPrevBucket, containerName)
		if isAgentSnapshotExpiredByAge(evCreatedAt, maxAge, now) {
			expiredIDs = append(expiredIDs, evictedPrevID)
			expiredRefs = append(expiredRefs, agentExpiredSnapshotRef{id: evictedPrevID, bucket: evictedPrevBucket})
			evictedPrevID = ""
			evictedPrevBucket = ""
		}
	}

	if prevCommittedID != "" && prevExhaustedID != prevCommittedID {
		canRollback := true
		resolvedPrevBucket := prevCommittedBucket
		var prevIdx *gcsstore.SnapshotIndex
		if a.gcsClient != nil {
			prevClient := a.clientForPodAndBucket(pod, prevCommittedBucket)
			if idx, verifyErr := prevClient.VerifySnapshotCommitted(ctx, prevCommittedID, containerName); verifyErr != nil {
				if prevClient.Bucket != a.gcsClient.Bucket {
					if fbIdx, fbErr := a.clientForPodAndBucket(pod, a.gcsClient.Bucket).VerifySnapshotCommitted(ctx, prevCommittedID, containerName); fbErr == nil {
						resolvedPrevBucket = a.gcsClient.Bucket
						prevIdx = fbIdx
					} else {
						a.log.Error(verifyErr, "Previous snapshot could not be verified for rollback", "previousSnapshotID", prevCommittedID)
						canRollback = false
					}
				} else {
					a.log.Error(verifyErr, "Previous snapshot could not be verified for rollback", "previousSnapshotID", prevCommittedID)
					canRollback = false
				}
			} else {
				resolvedPrevBucket = prevClient.Bucket
				prevIdx = idx
			}
		}
		if canRollback && maxAge > 0 {
			var prevCreatedAt time.Time
			if prevIdx != nil && !prevIdx.CreatedAt.IsZero() {
				prevCreatedAt = prevIdx.CreatedAt
			} else {
				prevCreatedAt = a.resolveAgentSnapshotCreatedAt(ctx, pod, currentSM, prevCommittedID, resolvedPrevBucket, containerName)
			}
			if isAgentSnapshotExpiredByAge(prevCreatedAt, maxAge, now) {
				canRollback = false
				age := now.Sub(prevCreatedAt).Truncate(time.Second)
				expiredPriorMsg = fmt.Sprintf("Prior snapshot %s expired (age %s exceeds maxSnapshotAge %s)", prevCommittedID, age, maxAge)
				a.log.Info("Refusing rollback to expired prior snapshot after failed checkpoint (maxSnapshotAge)",
					"pod", pod.Name, "failedSnapshotID", failedContentUID, "expiredSnapshotID", prevCommittedID, "age", age.String(), "maxSnapshotAge", maxAge.String())
				events.Emit(ctx, a.clientset, "hibernaut-agent", a.effectiveNodeName(), corev1.EventTypeWarning, events.ReasonSnapshotExpired, expiredPriorMsg,
					a.eventRefsForPod(ctx, pod, currentSM)...)
				expiredIDs = append(expiredIDs, prevCommittedID)
				expiredRefs = append(expiredRefs, agentExpiredSnapshotRef{id: prevCommittedID, bucket: resolvedPrevBucket})
				prevCommittedID = ""
				prevCommittedBucket = ""
			}
		}
		if canRollback {
			a.log.Info("Rolling back to previous verified committed snapshot after failed checkpoint",
				"pod", pod.Name,
				"failedSnapshotID", failedContentUID,
				"rollbackSnapshotID", prevCommittedID,
				"rollbackBucket", resolvedPrevBucket,
				"reason", failErr.Error(),
			)
			rbFields := map[string]interface{}{
				"phase":                    intent.postPhase,
				"lastSnapshotID":           prevCommittedID,
				"snapshotBucket":           resolvedPrevBucket,
				"inProgressSnapshotID":     "",
				"inProgressSnapshotBucket": "",
				"captureDeadline":          "",
				"currentNode":              "",
				"targetNode":               "",
				"preemptedNode":            intent.preemptedNode,
				"message":                  fmt.Sprintf("Snapshot %s did not complete%s (%v); preserved and rolling back to previous committed snapshot %s", failedContentUID, partialNote, failErr, prevCommittedID),
			}
			if evictedPrevID != "" && evictedPrevID != prevCommittedID {
				rbFields["previousSnapshotID"] = evictedPrevID
				rbFields["previousSnapshotBucket"] = evictedPrevBucket
			} else if len(expiredIDs) > 0 {
				rbFields["previousSnapshotID"] = ""
				rbFields["previousSnapshotBucket"] = ""
				rbFields["previousSnapshotCreatedAt"] = ""
			}
			sm := a.updateHibernaut(ctx, pod, rbFields, true)
			a.persistWorkloadStateExcludingSnapshots(ctx, pod, sm, containerName, prevCommittedID, resolvedPrevBucket, evictedPrevID, evictedPrevBucket, intent.postPhase, expiredIDs...)
			a.enqueueExpiredSnapshotsDeleteAsync(pod, expiredRefs)
			if intent.disownPod {
				a.disownAndDeletePod(ctx, pod)
			}
			return
		}
	} else if prevCommittedID != "" && maxAge > 0 {
		prevCreatedAt := a.resolveAgentSnapshotCreatedAt(ctx, pod, currentSM, prevCommittedID, prevCommittedBucket, containerName)
		if isAgentSnapshotExpiredByAge(prevCreatedAt, maxAge, now) {
			age := now.Sub(prevCreatedAt).Truncate(time.Second)
			expiredPriorMsg = fmt.Sprintf("Prior snapshot %s expired (age %s exceeds maxSnapshotAge %s)", prevCommittedID, age, maxAge)
			events.Emit(ctx, a.clientset, "hibernaut-agent", a.effectiveNodeName(), corev1.EventTypeWarning, events.ReasonSnapshotExpired, expiredPriorMsg,
				a.eventRefsForPod(ctx, pod, currentSM)...)
			expiredIDs = append(expiredIDs, prevCommittedID)
			expiredRefs = append(expiredRefs, agentExpiredSnapshotRef{id: prevCommittedID, bucket: prevCommittedBucket})
			prevCommittedID = ""
			prevCommittedBucket = ""
		}
	}

	if getFallbackPolicy(pod) == workload.FallbackColdRestart {
		coldCount := a.getColdRestartCount(ctx, pod) + 1
		nextPhase := "Migrating (ColdRestart)"
		if intent.isKueueSuspend {
			nextPhase = "Suspended"
		}
		a.log.Info("Preemption checkpoint failed with no usable prior snapshot; fallbackPolicy=ColdRestart will restart replacement pod from step 0",
			"pod", pod.Name, "failedSnapshotID", failedContentUID, "reason", failErr.Error(), "coldRestartCount", coldCount)
		coldReason := failErr.Error() + partialNote
		coldMsg := fmt.Sprintf("Snapshot %s failed with no usable prior snapshot%s (%v); fallbackPolicy=ColdRestart starting replacement pod from step 0", failedContentUID, partialNote, failErr)
		if expiredPriorMsg != "" {
			coldReason = coldReason + "; " + expiredPriorMsg
			coldMsg = fmt.Sprintf("Snapshot %s failed%s (%v) and %s; fallbackPolicy=ColdRestart starting replacement pod from step 0", failedContentUID, partialNote, failErr, expiredPriorMsg)
		}
		coldFields := map[string]interface{}{
			"phase":                    nextPhase,
			"activePod":                "",
			"activePodUID":             "",
			"lastSnapshotID":           prevCommittedID,
			"snapshotBucket":           prevCommittedBucket,
			"inProgressSnapshotID":     "",
			"inProgressSnapshotBucket": "",
			"captureDeadline":          "",
			"coldRestartCount":         coldCount,
			"lastColdRestartReason":    coldReason,
			"currentNode":              "",
			"targetNode":               "",
			"preemptedNode":            intent.preemptedNode,
			"message":                  coldMsg,
		}
		if prevCommittedID != "" {
			coldFields["exhaustedSnapshotID"] = prevCommittedID
		} else if len(expiredIDs) > 0 {
			coldFields["lastSnapshotCreatedAt"] = ""
			coldFields["restoreTargetSnapshotID"] = ""
		}
		if evictedPrevID == "" && len(expiredIDs) > 0 {
			coldFields["previousSnapshotID"] = ""
			coldFields["previousSnapshotBucket"] = ""
			coldFields["previousSnapshotCreatedAt"] = ""
		}
		sm := a.updateHibernaut(ctx, pod, coldFields, true)
		metrics.Default().RecordColdRestart("checkpoint")
		events.Emit(ctx, a.clientset, "hibernaut-agent", a.effectiveNodeName(), corev1.EventTypeWarning, events.ReasonColdRestartFallback, coldMsg,
			a.eventRefsForPod(ctx, pod, sm)...)
		a.persistWorkloadStateExcludingSnapshots(ctx, pod, sm, containerName, prevCommittedID, prevCommittedBucket, evictedPrevID, evictedPrevBucket, nextPhase, expiredIDs...)
		a.enqueueExpiredSnapshotsDeleteAsync(pod, expiredRefs)
		if intent.disownPod {
			a.disownAndDeletePod(ctx, pod)
		}
		return
	}

	failMsg := failErr.Error() + partialNote
	if expiredPriorMsg != "" {
		failMsg = failMsg + "; " + expiredPriorMsg
	}
	failFields := map[string]interface{}{
		"phase":                    "Failed",
		"inProgressSnapshotID":     "",
		"inProgressSnapshotBucket": "",
		"captureDeadline":          "",
		"currentNode":              "",
		"targetNode":               "",
		"message":                  failMsg,
	}
	if len(expiredIDs) > 0 {
		failFields["lastSnapshotID"] = prevCommittedID
		failFields["snapshotBucket"] = prevCommittedBucket
		if prevCommittedID == "" {
			failFields["lastSnapshotCreatedAt"] = ""
			failFields["restoreTargetSnapshotID"] = ""
		}
		if evictedPrevID == "" {
			failFields["previousSnapshotID"] = ""
			failFields["previousSnapshotBucket"] = ""
			failFields["previousSnapshotCreatedAt"] = ""
		}
	}
	sm := a.updateHibernaut(ctx, pod, failFields, false)
	if len(expiredIDs) > 0 {
		a.persistWorkloadStateExcludingSnapshots(ctx, pod, sm, containerName, prevCommittedID, prevCommittedBucket, evictedPrevID, evictedPrevBucket, "Failed", expiredIDs...)
		a.enqueueExpiredSnapshotsDeleteAsync(pod, expiredRefs)
	}
	// Under fallbackPolicy=Fail, keep the pod owned by its parent Job/JobSet so
	// controller/webhook terminal enforcement halts the workload instead of hiding
	// the failure via pod disownment.
}

func getFallbackPolicy(pod *corev1.Pod) string {
	if pod != nil && pod.Annotations != nil {
		return workload.NormalizeFallbackPolicy(pod.Annotations[workload.AnnotationFallbackPolicy])
	}
	return workload.FallbackColdRestart
}

func (a *HibernautAgent) getColdRestartCount(ctx context.Context, pod *corev1.Pod) int64 {
	target, ok := resolvePodMigrationTarget(pod)
	if !ok || target.HibernautName == "" || a.dynClient == nil {
		return 0
	}
	sm, err := a.dynClient.Resource(hibernautGVR).Namespace(pod.Namespace).Get(ctx, target.HibernautName, metav1.GetOptions{})
	if err != nil {
		return 0
	}
	count, _, _ := unstructured.NestedInt64(sm.Object, "status", "coldRestartCount")
	return count
}

// deleteEvictedSnapshotAfterCommit garbage-collects an evicted N-2 snapshot only after
// newCommittedID (N) is verified committed in GCS, while retaining N-1 (status.previousSnapshotID)
// for restore fallback and honoring 's 15-minute active-restore lease and 's 24h TTL.
func (a *HibernautAgent) deleteEvictedSnapshotAfterCommit(pod *corev1.Pod, newCommittedID, newCommittedBucket, evictedSnapshotID, evictedSnapshotBucket, containerName string) {
	if a.gcsClient == nil || evictedSnapshotID == "" || evictedSnapshotID == newCommittedID {
		return
	}
	bgCtx, cancel := context.WithTimeout(context.Background(), 3*time.Minute)
	defer cancel()

	var sm *unstructured.Unstructured
	target, hasTarget := resolvePodMigrationTarget(pod)
	if hasTarget && target.HibernautName != "" && a.dynClient != nil {
		fetched, gErr := a.dynClient.Resource(hibernautGVR).Namespace(pod.Namespace).Get(bgCtx, target.HibernautName, metav1.GetOptions{})
		if gErr != nil {
			// Fail closed when Hibernaut.Get returns an error so transient apiserver
			// outages or NotFound races never blindly delete an N-2 snapshot that may still be
			// referenced by status or an active restore lease.
			a.log.Error(gErr, "Skipping N-2 snapshot deletion because Hibernaut CR lookup failed (fail-closed)",
				"evictedSnapshotID", evictedSnapshotID, "hibernaut", target.HibernautName)
			return
		}
		sm = fetched
		now := time.Now()
		lastID, _, _ := unstructured.NestedString(sm.Object, "status", "lastSnapshotID")
		prevID, _, _ := unstructured.NestedString(sm.Object, "status", "previousSnapshotID")
		if strings.TrimSpace(lastID) == evictedSnapshotID || strings.TrimSpace(prevID) == evictedSnapshotID {
			return
		}
		if isAgentSnapshotActivelyRestoring(sm, evictedSnapshotID, now) {
			a.log.Info("Skipping N-2 snapshot deletion because snapshot has an active restore lease",
				"evictedSnapshotID", evictedSnapshotID, "hibernaut", target.HibernautName)
			return
		}
		if isAgentWithinFailedSnapshotTTL(sm, now) {
			a.log.Info("Skipping N-2 snapshot deletion within failed-snapshot retention TTL",
				"evictedSnapshotID", evictedSnapshotID, "hibernaut", target.HibernautName)
			return
		}
	}

	// Double-check that newCommittedID is durably committed in GCS before deleting evictedSnapshotID.
	newClient := a.clientForPodAndBucket(pod, newCommittedBucket)
	if _, err := newClient.VerifySnapshotCommitted(bgCtx, newCommittedID, containerName); err != nil {
		a.log.Error(err, "Skipping N-2 snapshot deletion because new snapshot commit check failed", "newSnapshotID", newCommittedID, "evictedSnapshotID", evictedSnapshotID)
		return
	}

	podNS := ""
	if pod != nil {
		podNS = pod.Namespace
	}
	delStats, err := a.deleteSnapshotFromBuckets(bgCtx, podNS, evictedSnapshotID, evictedSnapshotBucket)
	if err != nil {
		a.log.Error(err, "Failed to delete evicted N-2 snapshot in GCS (controller will retry)", "evictedSnapshotID", evictedSnapshotID)
		return
	}

	if !hasTarget || target.HibernautName == "" || a.dynClient == nil {
		return
	}
	gcNote := fmt.Sprintf("[GC: deleted superseded N-2 snapshot %s (%d objects, %.1f MiB)]",
		evictedSnapshotID, delStats.DeletedObjects, float64(delStats.ReclaimedBytes)/(1024*1024))
	a.recordAgentSnapshotGCStats(bgCtx, pod, target.HibernautName, []string{evictedSnapshotID}, delStats.DeletedObjects, delStats.ReclaimedBytes, gcNote)
}

func (a *HibernautAgent) cleanupLocalSnapshotAsync(contentUID, containerName string) {
	if a.gcsClient == nil {
		return
	}
	a.dlMu.Lock()
	if a.prestagedStats != nil {
		delete(a.prestagedStats, downloadKey(contentUID, containerName))
	}
	a.dlMu.Unlock()
	var basePath string
	if a.cfg != nil {
		basePath = a.cfg.Storage.BasePath
	}
	ephemeralBase := a.gcsClient.EphemeralStagingBasePath
	spilloverBase := a.candidateCaptureSpilloverDir()
	go func(base, ephem, spill, uid, ctr string) {
		cleanExtraSpill := strings.TrimSpace(spill) != "" &&
			(strings.TrimSpace(base) == "" || filepath.Clean(spill) != filepath.Clean(base)) &&
			(strings.TrimSpace(ephem) == "" || filepath.Clean(spill) != filepath.Clean(ephem))
		if strings.TrimSpace(uid) != "" {
			gcsstore.CleanupSnapshotArtifactRoot(base, ephem, uid)
			if cleanExtraSpill {
				gcsstore.CleanupSnapshotArtifactRoot(spill, "", uid)
			}
		} else if strings.TrimSpace(ctr) != "" {
			gcsstore.CleanupContainerArtifact(base, ephem, uid, ctr)
			if cleanExtraSpill {
				gcsstore.CleanupContainerArtifact(spill, "", uid, ctr)
			}
		}
	}(basePath, ephemeralBase, spilloverBase, contentUID, containerName)
}

func latestSubtreeModTime(root string) (time.Time, error) {
	var newest time.Time
	err := filepath.WalkDir(root, func(_ string, d fs.DirEntry, walkErr error) error {
		if walkErr != nil {
			return walkErr
		}
		info, iErr := d.Info()
		if iErr != nil {
			return iErr
		}
		if info.ModTime().After(newest) {
			newest = info.ModTime()
		}
		return nil
	})
	return newest, err
}

func (a *HibernautAgent) isSnapshotActiveInMemory(snapID string) bool {
	snapID = strings.TrimSpace(snapID)
	if snapID == "" {
		return false
	}
	a.mu.Lock()
	inCap := a.activeCaptureSnapshots[snapID] > 0
	inRes := a.activeRestoreSnapshots[snapID] > 0
	a.mu.Unlock()
	if inCap || inRes {
		return true
	}
	prefix := snapID + "/"
	a.dlMu.Lock()
	defer a.dlMu.Unlock()
	for k := range a.inflightDownloads {
		if strings.HasPrefix(k, prefix) {
			return true
		}
	}
	for k := range a.activePrestages {
		if strings.HasPrefix(k, prefix) {
			return true
		}
	}
	return false
}

// gcOrphanLocalArtifacts sweeps node-local tmpfs /checkpoints/artifacts directories and
// active LiveTail sessions that are no longer referenced by any local Pending/Running pod
// or in-flight capture/restore operation (for example when a Pending replacement pod was
// cancelled, preempted, or rescheduled to another node before reaching PodRunning).
func (a *HibernautAgent) gcOrphanLocalArtifacts(ctx context.Context, orphanMinAge time.Duration) int {
	if a != nil {
		a.recoverStrandedNVMLCollectorsIfIdle(ctx)
	}
	if a == nil || a.gcsClient == nil || a.cfg == nil || a.clientset == nil {
		return 0
	}
	basePath := strings.TrimSpace(a.cfg.Storage.BasePath)
	if basePath == "" {
		return 0
	}
	pods, err := a.listLocalSpotPods(ctx)
	if err != nil {
		a.log.V(1).Info("Skipping orphan local artifact GC because pod listing failed", "error", err)
		return 0
	}

	referenced := make(map[string]bool)
	a.mu.Lock()
	for snapID, cnt := range a.activeCaptureSnapshots {
		if cnt > 0 {
			referenced[snapID] = true
		}
	}
	for snapID, cnt := range a.activeRestoreSnapshots {
		if cnt > 0 {
			referenced[snapID] = true
		}
	}
	a.mu.Unlock()

	a.dlMu.Lock()
	for k := range a.inflightDownloads {
		if snapID, _, ok := strings.Cut(k, "/"); ok && snapID != "" {
			referenced[snapID] = true
		}
	}
	for k := range a.activePrestages {
		if snapID, _, ok := strings.Cut(k, "/"); ok && snapID != "" {
			referenced[snapID] = true
		}
	}
	a.dlMu.Unlock()

	for i := range pods {
		pod := &pods[i]
		if pod.Status.Phase == corev1.PodSucceeded || pod.Status.Phase == corev1.PodFailed {
			continue
		}
		if pod.Annotations[annRestoreDone] == "true" {
			continue
		}
		rawRestore := strings.TrimSpace(pod.Annotations[annRestoreFrom])
		if rawRestore == "" {
			continue
		}
		isPendingRef := strings.HasPrefix(rawRestore, pendingRestorePrefix)
		if stripped := strings.TrimSpace(strings.TrimPrefix(rawRestore, pendingRestorePrefix)); stripped != "" {
			referenced[stripped] = true
		}
		target, ok := resolvePodMigrationTarget(pod)
		if !ok || target.HibernautName == "" {
			continue
		}
		if a.dynClient == nil {
			if isPendingRef {
				return 0
			}
			continue
		}
		sm, gErr := a.dynClient.Resource(hibernautGVR).Namespace(pod.Namespace).Get(ctx, target.HibernautName, metav1.GetOptions{})
		if gErr != nil {
			if !apierrors.IsNotFound(gErr) {
				a.log.V(1).Info("Skipping orphan local artifact GC because Hibernaut CR lookup failed", "hibernaut", target.HibernautName, "error", gErr)
				return 0
			}
			continue
		}
		for _, field := range []string{"inProgressSnapshotID", "lastSnapshotID", "previousSnapshotID", "restoreTargetSnapshotID", "activeRestoreSnapshotID"} {
			if val, _, _ := unstructured.NestedString(sm.Object, "status", field); strings.TrimSpace(val) != "" {
				referenced[strings.TrimSpace(val)] = true
			}
		}
	}

	reclaimed := a.gcsClient.AbortOrphanLiveTails(basePath, referenced, orphanMinAge, a.log)
	ephemBase := strings.TrimSpace(a.gcsClient.EphemeralStagingBasePath)

	sweepDir := func(artifactsDir string, detachBindMounts bool) {
		entries, rErr := os.ReadDir(artifactsDir)
		if rErr != nil {
			return
		}
		now := time.Now()
		for _, entry := range entries {
			name := entry.Name()
			snapKey := name
			if idx := strings.Index(snapKey, ".cleanup-"); idx > 0 {
				snapKey = snapKey[:idx]
			}
			if idx := strings.Index(snapKey, ".gc-"); idx > 0 {
				snapKey = snapKey[:idx]
			}
			if referenced[name] || referenced[snapKey] {
				continue
			}
			fullPath := filepath.Join(artifactsDir, name)
			newestMod, mErr := latestSubtreeModTime(fullPath)
			if mErr != nil {
				continue
			}
			if orphanMinAge > 0 && !newestMod.IsZero() && now.Sub(newestMod) < orphanMinAge {
				continue
			}
			if a.isSnapshotActiveInMemory(snapKey) {
				continue
			}
			if detachBindMounts && name == snapKey {
				gcsstore.CleanupSnapshotArtifactRoot(basePath, ephemBase, snapKey)
			}
			if _, statErr := os.Stat(fullPath); statErr == nil {
				trashPath := fmt.Sprintf("%s.gc-%d", fullPath, time.Now().UnixNano())
				if err := os.Rename(fullPath, trashPath); err == nil {
					_ = os.RemoveAll(trashPath)
				} else {
					_ = os.RemoveAll(fullPath)
				}
			}
			prefix := snapKey + "/"
			a.dlMu.Lock()
			for k := range a.prestagedStats {
				if strings.HasPrefix(k, prefix) {
					delete(a.prestagedStats, k)
				}
			}
			a.dlMu.Unlock()
			reclaimed++
			a.log.Info("Garbage-collected orphaned local snapshot directory",
				"artifactsDir", artifactsDir,
				"snapshotDir", name,
				"age", now.Sub(newestMod).Round(time.Second).String(),
			)
		}
	}

	sweepDir(filepath.Join(basePath, "artifacts"), true)
	if ephemBase != "" && filepath.Clean(ephemBase) != filepath.Clean(basePath) {
		sweepDir(filepath.Join(ephemBase, "artifacts"), false)
	}
	return reclaimed
}

var (
	writeControlSentinelFn  = snapshotruntime.WriteControlSentinel
	removeControlSentinelFn = func(hostPID int, name string) error {
		return snapshotruntime.RemoveContainerControlSentinelAt(agentProcRootPath, hostPID, name)
	}
)

func (a *HibernautAgent) prepareInPlaceColdRestart(
	ctx context.Context,
	pod *corev1.Pod,
	containerID string,
	sentinelReason string,
	killChildren bool,
) error {
	if containerID == "" {
		return fmt.Errorf("empty containerID for in-place ColdRestart")
	}
	if a.rt == nil {
		return fmt.Errorf("container runtime is nil for in-place ColdRestart")
	}
	placeholderPID, _, err := a.rt.ResolveContainer(ctx, containerID)
	if err != nil {
		return fmt.Errorf("resolve placeholder PID: %w", err)
	}
	if placeholderPID <= 0 {
		return fmt.Errorf("invalid placeholder PID %d", placeholderPID)
	}
	if killChildren {
		for _, childPID := range snapshotruntime.ProcessTreePIDs(placeholderPID) {
			if childPID != placeholderPID && childPID > 1 {
				_ = syscall.Kill(childPID, syscall.SIGKILL)
			}
		}
	}
	if isCuInterposeEnabled(pod) {
		if a.mounter == nil {
			return fmt.Errorf("nsmount mounter is nil for CuInterpose in-place ColdRestart")
		}
		// Mount /tmp/snapshot-cuda directly by PID via MountCuInterposePID and
		// never call MountBundle / bundleMount.Unmount, because self-locks /tmp
		// inside MountBundle and detaches /tmp (including /tmp/snapshot-cuda) on Unmount.
		shimMount, sErr := a.mounter.MountCuInterposePID(ctx, placeholderPID)
		if sErr != nil {
			return fmt.Errorf("mount CuInterpose binaries for ColdRestart: %w", sErr)
		}
		if rErr := shimMount.Release(); rErr != nil {
			_ = shimMount.Unmount(ctx)
			return fmt.Errorf("release CuInterpose mount for ColdRestart: %w", rErr)
		}
	}
	// Stamp cold-restarted="true" and strip restore-from BEFORE writing the control
	// sentinel so no concurrent reconcile tick can observe an unpatched Pod running step-0
	// processes or race with duplicate pod recreation.
	if !a.markPodColdRestarted(ctx, pod, sentinelReason) {
		return fmt.Errorf("mark pod cold-restarted before sentinel write")
	}
	if killChildren {
		ctrName := ""
		if pod != nil && len(pod.Spec.Containers) > 0 {
			ctrName = pod.Spec.Containers[0].Name
		}
		a.clearPodControlSentinelsBestEffort(ctx, pod, containerID, ctrName, false)
	}
	sentinelBytes := []byte(fmt.Sprintf("%s: %s\n", podcontract.ColdRestartSentinelPrefix, sentinelReason))
	if wErr := writeControlSentinelFn(placeholderPID, podcontract.RestoreFailedFile, sentinelBytes); wErr != nil {
		return fmt.Errorf("write ColdRestart sentinel: %w", wErr)
	}
	return nil
}

func (a *HibernautAgent) prepareControllerlessInPlaceColdRestart(
	ctx context.Context,
	pod *corev1.Pod,
	containerID string,
	containerName string,
	sentinelReason string,
) error {
	if a == nil || a.rt == nil {
		return fmt.Errorf("container runtime is nil for controllerless in-place ColdRestart")
	}
	if pod == nil {
		return fmt.Errorf("pod is nil for controllerless in-place ColdRestart")
	}
	if strings.TrimSpace(containerName) == "" && len(pod.Spec.Containers) > 0 {
		containerName = pod.Spec.Containers[0].Name
	}
	// Clear stale restore-complete / non-cold-restart restore-failed immediately so
	// any container restarted by kubelet (OnFailure/Always) enters waitForRestore
	// instead of exiting 70 on the previous attempt's marker.
	a.clearPodControlSentinelsBestEffort(ctx, pod, containerID, containerName, true)

	deadCID := ""
	if cid := strings.TrimSpace(containerID); cid != "" {
		if pid, _, rErr := a.rt.ResolveContainer(ctx, cid); rErr == nil && pid > 0 {
			return a.prepareInPlaceColdRestart(ctx, pod, cid, sentinelReason, true)
		}
		deadCID = snapshotruntime.StripCRIScheme(cid)
	}

	if pod.Spec.RestartPolicy == corev1.RestartPolicyNever {
		liveCID, rErr := resolvePodContainerID(ctx, a.rt, pod, containerName)
		if rErr != nil || liveCID == "" || (deadCID != "" && snapshotruntime.StripCRIScheme(liveCID) == deadCID) {
			if rErr != nil {
				return fmt.Errorf("resolve running container for RestartPolicy=Never ColdRestart: %w", rErr)
			}
			return fmt.Errorf("container %q already exited under RestartPolicy=Never", containerID)
		}
		return a.prepareInPlaceColdRestart(ctx, pod, liveCID, sentinelReason, true)
	}

	pollTimeout := restoreContainerPollTimeout
	if pollTimeout <= 0 {
		pollTimeout = 45 * time.Second
	}
	pollInterval := restoreContainerPollInterval
	if pollInterval <= 0 {
		pollInterval = 250 * time.Millisecond
	}
	deadline := time.Now().Add(pollTimeout)
	var lastErr error
	for {
		a.clearPodControlSentinelsBestEffort(ctx, pod, "", containerName, true)
		liveCID, rErr := resolvePodContainerID(ctx, a.rt, pod, containerName)
		if rErr != nil {
			lastErr = rErr
		} else if liveCID != "" && (deadCID == "" || snapshotruntime.StripCRIScheme(liveCID) != deadCID) {
			if pid, _, pidErr := a.rt.ResolveContainer(ctx, liveCID); pidErr == nil && pid > 0 {
				return a.prepareInPlaceColdRestart(ctx, pod, liveCID, sentinelReason, true)
			} else if pidErr != nil {
				lastErr = pidErr
			}
		}
		if time.Now().After(deadline) || sleepAgentWithContext(ctx, pollInterval) != nil {
			break
		}
	}
	if lastErr != nil {
		return fmt.Errorf("timed out waiting for restarted container on controllerless pod %s: %w", pod.Name, lastErr)
	}
	return fmt.Errorf("timed out waiting for restarted container on controllerless pod %s", pod.Name)
}

func (a *HibernautAgent) checkPodAlreadyRestored(ctx context.Context, pod *corev1.Pod) (bool, error) {
	if pod == nil {
		return false, nil
	}
	if pod.Annotations[annRestoreDone] == "true" {
		return true, nil
	}
	if a != nil && a.hasInMemoryCompletedRestore(string(pod.UID)) {
		return true, nil
	}
	// gap 1: Check both local restore-complete filesystem sentinels BEFORE
	// performing any remote dynamic client Get so transient apiserver errors cannot
	// re-trigger restore on an already-restored container.
	if string(pod.UID) != "" {
		volName := resolvePodControlVolumeName(pod)
		for _, baseDir := range []string{hostKubeletPodsDir, altHostKubeletPodsDir} {
			if strings.TrimSpace(baseDir) == "" {
				continue
			}
			sentinelPath := filepath.Join(baseDir, string(pod.UID), "volumes/kubernetes.io~empty-dir", volName, podcontract.RestoreCompleteFile)
			if regularSentinelExists(sentinelPath) {
				return true, nil
			}
		}
	}
	if a != nil && a.rt != nil && len(pod.Spec.Containers) > 0 {
		if hostPID, rErr := resolvePodContainerHostPID(ctx, a.rt, pod, pod.Spec.Containers[0].Name); rErr == nil && hostPID > 0 {
			procRoot := cmp.Or(strings.TrimRight(strings.TrimSpace(agentProcRootPath), "/"), snapshotruntime.HostProcPath)
			ctrSentinel := filepath.Join(procRoot, strconv.Itoa(hostPID), "root", podcontract.SnapshotControlMountPath, podcontract.RestoreCompleteFile)
			if regularSentinelExists(ctrSentinel) {
				return true, nil
			}
		}
	}
	if target, ok := resolvePodMigrationTarget(pod); ok && target.HibernautName != "" && a.dynClient != nil {
		sm, err := a.dynClient.Resource(hibernautGVR).Namespace(pod.Namespace).Get(ctx, target.HibernautName, metav1.GetOptions{})
		if err != nil {
			if !apierrors.IsNotFound(err) {
				return false, err
			}
		} else {
			phase, _, _ := unstructured.NestedString(sm.Object, "status", "phase")
			activePod, _, _ := unstructured.NestedString(sm.Object, "status", "activePod")
			// For FixedPodIdentity workloads (opt-in StatefulSet), require a matching
			// status.activePodUID so recreated pods with the same ordinal name rely strictly
			// on pod-UID-matched identity and local sentinel checks.
			activePodUID, _, _ := unstructured.NestedString(sm.Object, "status", "activePodUID")
			if phase == "Resumed" && activePod == pod.Name {
				if activePodUID != "" && activePodUID != string(pod.UID) {
					return false, nil
				}
				if isUnrestoredPlaceholderPod(pod, false) || (target.FixedPodIdentity && (activePodUID == "" || string(pod.UID) == "")) {
					return false, nil
				}
				return true, nil
			}
		}
	}
	return false, nil
}

func (a *HibernautAgent) isPodAlreadyRestored(ctx context.Context, pod *corev1.Pod) bool {
	already, _ := a.checkPodAlreadyRestored(ctx, pod)
	return already
}

func (a *HibernautAgent) markPodRestoreDone(ctx context.Context, pod *corev1.Pod, contentUID string) {
	if pod == nil {
		return
	}
	var explicitCID string
	if id := a.getRestoredContainerIdentity(string(pod.UID)); id != nil {
		explicitCID = id.ContainerID
	}
	if a.useControllerProxy() {
		var lastErr error
		reqCID := ""
		if workload.IsValidRestoredContainerID(explicitCID) {
			reqCID = workload.StripContainerIDScheme(explicitCID)
		}
		for attempt := 0; attempt < 4; attempt++ {
			if _, err := a.callControllerAgentAction(ctx, internalauth.AgentActionRequest{
				Action:              internalauth.ActionMarkPodRestoreDone,
				PodNamespace:        pod.Namespace,
				PodName:             pod.Name,
				ExpectedPodUID:      string(pod.UID),
				RestoredContainerID: reqCID,
				SnapshotID:          strings.TrimSpace(contentUID),
			}); err == nil {
				return
			} else {
				lastErr = err
			}
			delay := 250 * time.Millisecond
			if attempt > 0 {
				delay = 500 * time.Millisecond
			}
			if sleepAgentWithContext(ctx, delay) != nil {
				break
			}
		}
		if lastErr != nil {
			a.log.Error(lastErr, "Controller proxy markPodRestoreDone failed after retries", "pod", pod.Name)
		}
		return
	}
	if a.clientset == nil {
		return
	}
	anns := map[string]string{
		annRestoreDone: "true",
	}
	if pod.Annotations == nil || strings.TrimSpace(pod.Annotations[workload.AnnotationRestoredAt]) == "" {
		anns[workload.AnnotationRestoredAt] = time.Now().UTC().Format(time.RFC3339Nano)
	}
	if idVal := workload.FormatRestoredContainerIdentity(pod, explicitCID); idVal != "" {
		anns[workload.AnnotationRestoredContainer] = idVal
	}
	if strings.TrimSpace(contentUID) != "" {
		anns[annRestoreFrom] = strings.TrimSpace(contentUID)
	}
	patchPayload := map[string]interface{}{
		"metadata": map[string]interface{}{
			"annotations": anns,
		},
	}
	patchBytes, err := json.Marshal(patchPayload)
	if err != nil {
		return
	}
	for attempt := 0; attempt < 4; attempt++ {
		if _, pErr := a.clientset.CoreV1().Pods(pod.Namespace).Patch(ctx, pod.Name, k8stypes.MergePatchType, patchBytes, metav1.PatchOptions{}); pErr == nil {
			return
		}
		delay := 250 * time.Millisecond
		if attempt > 0 {
			delay = 500 * time.Millisecond
		}
		if sleepAgentWithContext(ctx, delay) != nil {
			break
		}
	}
}

func (a *HibernautAgent) resolvePendingRestore(ctx context.Context, pod *corev1.Pod, pendingRestoreID string) (resolvedID string, ready bool, shouldColdFallback bool) {
	resolvedID, _, _, _, ready, shouldColdFallback = a.resolvePendingRestoreInfo(ctx, pod, pendingRestoreID)
	return resolvedID, ready, shouldColdFallback
}

func (a *HibernautAgent) resolvePendingRestoreInfo(ctx context.Context, pod *corev1.Pod, pendingRestoreID string) (resolvedID, resolvedBucket, inProgID, inProgBucket string, ready bool, shouldColdFallback bool) {
	if pod == nil || a.dynClient == nil {
		return "", "", "", "", false, false
	}
	target, ok := resolvePodMigrationTarget(pod)
	if !ok || target.HibernautName == "" {
		return "", "", "", "", false, false
	}
	sm, err := a.dynClient.Resource(hibernautGVR).Namespace(pod.Namespace).Get(ctx, target.HibernautName, metav1.GetOptions{})
	if err != nil {
		return "", "", "", "", false, false
	}
	phase, _, _ := unstructured.NestedString(sm.Object, "status", "phase")
	inProg, _, _ := unstructured.NestedString(sm.Object, "status", "inProgressSnapshotID")
	inProgBkt, _, _ := unstructured.NestedString(sm.Object, "status", "inProgressSnapshotBucket")
	lastSnap, _, _ := unstructured.NestedString(sm.Object, "status", "lastSnapshotID")
	lastBkt, _, _ := unstructured.NestedString(sm.Object, "status", "snapshotBucket")
	prevSnap, _, _ := unstructured.NestedString(sm.Object, "status", "previousSnapshotID")
	prevBkt, _, _ := unstructured.NestedString(sm.Object, "status", "previousSnapshotBucket")
	restoreTarget, _, _ := unstructured.NestedString(sm.Object, "status", "restoreTargetSnapshotID")
	exhaustedSnap, _, _ := unstructured.NestedString(sm.Object, "status", "exhaustedSnapshotID")
	inProg = strings.TrimSpace(inProg)
	inProgBkt = strings.TrimSpace(inProgBkt)
	lastSnap = strings.TrimSpace(lastSnap)
	lastBkt = strings.TrimSpace(lastBkt)
	prevSnap = strings.TrimSpace(prevSnap)
	prevBkt = strings.TrimSpace(prevBkt)
	restoreTarget = strings.TrimSpace(restoreTarget)
	exhaustedSnap = strings.TrimSpace(exhaustedSnap)
	if inProgBkt == "" && pod.Annotations != nil {
		inProgBkt = strings.TrimSpace(pod.Annotations[annSnapshotBucket])
	}
	inProgBkt = a.sanitizeAllowedBucket(inProgBkt)
	if inProgBkt == "" {
		inProgBkt = a.localBucket
	}
	if lastBkt == "" && pod.Annotations != nil {
		lastBkt = strings.TrimSpace(pod.Annotations[annSnapshotBucket])
	}
	lastBkt = a.sanitizeAllowedBucket(lastBkt)
	prevBkt = a.sanitizeAllowedBucket(prevBkt)
	expectedSnap := strings.TrimSpace(strings.TrimPrefix(pendingRestoreID, pendingRestorePrefix))
	containerName := "trainer"
	if len(pod.Spec.Containers) > 0 && pod.Spec.Containers[0].Name != "" {
		containerName = pod.Spec.Containers[0].Name
	}
	abortExpectedPending := func() {
		if expectedSnap == "" {
			return
		}
		// Race 2: Immediately cancel any background prestage download or LiveTail session
		// for a pending:<snapID> capture that rolled back, failed, or was superseded.
		a.cancelSharedDownload(expectedSnap, containerName)
		if a.gcsClient != nil && a.cfg != nil {
			a.gcsClient.AbortLiveTail(a.cfg.Storage.BasePath, expectedSnap, containerName, a.log)
		}
	}

	waitElapsed := time.Duration(0)
	if !pod.CreationTimestamp.IsZero() {
		waitElapsed = time.Since(pod.CreationTimestamp.Time)
	}
	maxPendingWait := time.Duration(parsePositiveIntEnv("HIBERNAUT_PENDING_CAPTURE_WAIT_SECONDS", 330)) * time.Second
	withinWaitWindow := waitElapsed < maxPendingWait
	if dlStr, _, _ := unstructured.NestedString(sm.Object, "status", "captureDeadline"); strings.TrimSpace(dlStr) != "" {
		if dl, pErr := time.Parse(time.RFC3339, strings.TrimSpace(dlStr)); pErr == nil {
			// Allow 45s past captureDeadline so the controller watchdog (dl + 30s) has 15s to
			// verify and promote a committed snapshot before the destination agent times out.
			withinWaitWindow = time.Now().Before(dl.Add(45 * time.Second))
		}
	}

	if phase == "Snapshotting" && withinWaitWindow {
		if expectedSnap != "" && inProg != "" && inProg != expectedSnap {
			abortExpectedPending()
		}
		uid := string(pod.UID)
		a.mu.Lock()
		if a.loggedPendingWait == nil {
			a.loggedPendingWait = make(map[string]bool)
		}
		alreadyLogged := a.loggedPendingWait[uid]
		if !alreadyLogged {
			a.loggedPendingWait[uid] = true
		}
		a.mu.Unlock()
		if !alreadyLogged {
			a.log.Info("Replacement pod waiting for parallel preemption snapshot to commit in GCS",
				"pod", pod.Name, "podPhase", pod.Status.Phase, "node", a.cfg.NodeName, "inProgressSnapshotID", inProg, "bucket", inProgBkt, "expectedSnapshotID", expectedSnap)
		}
		return "", "", inProg, inProgBkt, false, false
	}

	// Defense-in-depth: if the wait window expired while the CR still tracks an in-progress
	// snapshot (for example if the source VM powered off immediately after writing gcs-index.json
	// and the controller watchdog has not yet promoted it), check GCS directly before failing.
	if phase == "Snapshotting" && inProg != "" && a.gcsClient != nil {
		if _, vErr := a.clientForPodAndBucket(pod, inProgBkt).VerifySnapshotCommitted(ctx, inProg, containerName); vErr == nil {
			a.log.Info("Verified in-progress preemption snapshot directly in GCS after wait deadline",
				"pod", pod.Name, "inProgressSnapshotID", inProg, "bucket", inProgBkt)
			return inProg, inProgBkt, "", "", true, false
		}
	}

	effectiveSnap := lastSnap
	effectiveBkt := lastBkt
	if restoreTarget != "" && restoreTarget != exhaustedSnap {
		effectiveSnap = restoreTarget
		if restoreTarget == prevSnap {
			effectiveBkt = prevBkt
		}
	}

	if (effectiveSnap == "" && lastSnap != "" && exhaustedSnap == lastSnap) ||
		(effectiveSnap != "" && exhaustedSnap == effectiveSnap) {
		abortExpectedPending()
		return "", "", "", "", true, true
	}

	if effectiveSnap != "" {
		if maxAge := a.effectiveAgentMaxSnapshotAge(pod, sm); maxAge > 0 {
			createdAt := a.resolveAgentSnapshotCreatedAt(ctx, pod, sm, effectiveSnap, effectiveBkt, containerName)
			if isAgentSnapshotExpiredByAge(createdAt, maxAge, time.Now().UTC()) {
				a.log.Info("Refusing expired committed snapshot during pending-restore resolution (maxSnapshotAge)",
					"pod", pod.Name, "pendingRestoreID", pendingRestoreID, "expiredSnapshotID", effectiveSnap, "maxSnapshotAge", maxAge.String())
				abortExpectedPending()
				return "", "", "", "", true, true
			}
		}
		if expectedSnap != "" && effectiveSnap != expectedSnap {
			abortExpectedPending()
		}
		uid := string(pod.UID)
		a.mu.Lock()
		if a.loggedPendingResolved == nil {
			a.loggedPendingResolved = make(map[string]bool)
		}
		alreadyLogged := a.loggedPendingResolved[uid]
		if !alreadyLogged {
			a.loggedPendingResolved[uid] = true
		}
		a.mu.Unlock()
		if !alreadyLogged {
			a.log.Info("Resolved pending-restore pod to committed GCS snapshot",
				"pod", pod.Name, "pendingRestoreID", pendingRestoreID, "resolvedSnapshotID", effectiveSnap, "bucket", effectiveBkt, "phase", phase)
		}
		return effectiveSnap, effectiveBkt, "", "", true, false
	}

	abortExpectedPending()
	return "", "", "", "", true, true
}

func (a *HibernautAgent) handlePendingCheckpointFailedFallback(ctx context.Context, pod *corev1.Pod, failedSnapID string) {
	if pod == nil {
		return
	}
	uid := string(pod.UID)
	a.mu.Lock()
	if a.restoredPods == nil {
		a.restoredPods = make(map[string]bool)
	}
	if a.activeRestores == nil {
		a.activeRestores = make(map[string]bool)
	}
	if a.restoredPods[uid] || a.activeRestores[uid] {
		a.mu.Unlock()
		return
	}
	a.activeRestores[uid] = true
	a.mu.Unlock()

	latchRestored := false
	defer func() {
		a.mu.Lock()
		delete(a.activeRestores, uid)
		unlatched := a.unlatchRestorePods != nil && a.unlatchRestorePods[uid]
		if a.unlatchRestorePods != nil {
			delete(a.unlatchRestorePods, uid)
		}
		if latchRestored && !unlatched {
			a.restoredPods[uid] = true
		}
		a.mu.Unlock()
	}()

	containerName := "trainer"
	if len(pod.Spec.Containers) > 0 && pod.Spec.Containers[0].Name != "" {
		containerName = pod.Spec.Containers[0].Name
	}
	reasonMsg := fmt.Sprintf("preemption snapshot %s did not commit before node termination and no usable prior snapshot exists", failedSnapID)
	retainedLastID, retainedLastBkt, retainedPrevID, retainedPrevBkt, _ := a.getCommittedAndPreviousSnapshotInfo(ctx, pod)

	var existingSM *unstructured.Unstructured
	var existingPhase, existingMsg, existingColdReason, expiredAnn, existingActivePod, existingActivePodUID string
	controllerAlreadyExpired := false
	expiredByMaxAge := false
	var expiredEventMsg string
	var expiredIDs []string
	var expiredRefs []agentExpiredSnapshotRef
	if target, ok := resolvePodMigrationTarget(pod); ok && target.HibernautName != "" && a.dynClient != nil {
		if sm, gErr := a.dynClient.Resource(hibernautGVR).Namespace(pod.Namespace).Get(ctx, target.HibernautName, metav1.GetOptions{}); gErr == nil && sm != nil {
			existingSM = sm
			existingPhase, _, _ = unstructured.NestedString(sm.Object, "status", "phase")
			existingPhase = strings.TrimSpace(existingPhase)
			if existingPhase == "Completed" {
				latchRestored = true
				a.log.Info("Skipping pending checkpoint fallback because Hibernaut is already Completed",
					"pod", pod.Name, "hibernaut", target.HibernautName)
				return
			}
			existingMsg, _, _ = unstructured.NestedString(sm.Object, "status", "message")
			existingColdReason, _, _ = unstructured.NestedString(sm.Object, "status", "lastColdRestartReason")
			existingActivePod, _, _ = unstructured.NestedString(sm.Object, "status", "activePod")
			existingActivePodUID, _, _ = unstructured.NestedString(sm.Object, "status", "activePodUID")
			existingActivePod = strings.TrimSpace(existingActivePod)
			existingActivePodUID = strings.TrimSpace(existingActivePodUID)
			if anns := sm.GetAnnotations(); anns != nil {
				expiredAnn = strings.TrimSpace(anns[annExpiredSnapshotID])
			}
			trimmedFailedSnap := strings.TrimSpace(failedSnapID)
			if trimmedFailedSnap != "" && (expiredAnnotationMatchesSnapshot(expiredAnn, trimmedFailedSnap) ||
				(strings.Contains(existingColdReason, trimmedFailedSnap) && strings.Contains(existingColdReason, "exceeds maxSnapshotAge")) ||
				(existingPhase == "Failed" && strings.Contains(existingMsg, trimmedFailedSnap) && strings.Contains(existingMsg, "exceeds maxSnapshotAge"))) {
				controllerAlreadyExpired = true
				expiredByMaxAge = true
				reasonMsg = cmp.Or(
					strings.TrimSpace(existingColdReason),
					strings.TrimSpace(existingMsg),
					fmt.Sprintf("Snapshot %s expired before restore (maxSnapshotAge)", failedSnapID),
				)
			}
		}
	}

	otherPodOwnsActive := (existingActivePodUID != "" && existingActivePodUID != string(pod.UID)) ||
		(existingActivePod != "" && existingActivePod != pod.Name)
	isSupersededRunning := (existingPhase == "Running (ColdRestart)" || existingPhase == "Running" || existingPhase == "Resumed") && otherPodOwnsActive
	isTerminalFailed := existingPhase == "Failed"

	if !isTerminalFailed && !isSupersededRunning {
		if maxAge := a.effectiveAgentMaxSnapshotAge(pod, existingSM); maxAge > 0 {
			now := time.Now().UTC()
			if retainedLastID != "" {
				createdAt := a.resolveAgentSnapshotCreatedAt(ctx, pod, existingSM, retainedLastID, retainedLastBkt, containerName)
				if isAgentSnapshotExpiredByAge(createdAt, maxAge, now) {
					age := now.Sub(createdAt).Truncate(time.Second)
					expMsg := fmt.Sprintf("Snapshot %s expired (age %s exceeds maxSnapshotAge %s)", retainedLastID, age, maxAge)
					if !controllerAlreadyExpired {
						reasonMsg = expMsg
					}
					expiredByMaxAge = true
					expiredEventMsg = expMsg
					expiredIDs = append(expiredIDs, retainedLastID)
					expiredRefs = append(expiredRefs, agentExpiredSnapshotRef{id: retainedLastID, bucket: retainedLastBkt})
					retainedLastID = ""
					retainedLastBkt = ""
				}
			}
			if retainedPrevID != "" {
				prevCreatedAt := a.resolveAgentSnapshotCreatedAt(ctx, pod, existingSM, retainedPrevID, retainedPrevBkt, containerName)
				if isAgentSnapshotExpiredByAge(prevCreatedAt, maxAge, now) {
					expiredIDs = append(expiredIDs, retainedPrevID)
					expiredRefs = append(expiredRefs, agentExpiredSnapshotRef{id: retainedPrevID, bucket: retainedPrevBkt})
					retainedPrevID = ""
					retainedPrevBkt = ""
				}
			}
		}
	}
	emitExpiredEvent := func(targetSM *unstructured.Unstructured) {
		if expiredEventMsg == "" {
			return
		}
		refSM := targetSM
		if refSM == nil {
			refSM = existingSM
		}
		events.Emit(ctx, a.clientset, "hibernaut-agent", a.effectiveNodeName(), corev1.EventTypeWarning, events.ReasonSnapshotExpired, expiredEventMsg,
			a.eventRefsForPod(ctx, pod, refSM)...)
	}

	var containerID string
	if a.rt != nil {
		pollTimeout := restoreContainerPollTimeout
		if pollTimeout <= 0 {
			pollTimeout = 45 * time.Second
		}
		pollInterval := restoreContainerPollInterval
		if pollInterval <= 0 {
			pollInterval = 250 * time.Millisecond
		}
		deadline := time.Now().Add(pollTimeout)
		for {
			id, err := resolvePodContainerID(ctx, a.rt, pod, containerName)
			if err == nil && id != "" {
				containerID = id
				break
			}
			if time.Now().After(deadline) || sleepAgentWithContext(ctx, pollInterval) != nil {
				break
			}
		}
	}

	confirmControllerlessTerminalSentinel := func(msg string) bool {
		if pod.DeletionTimestamp != nil || pod.Status.Phase == corev1.PodSucceeded || pod.Status.Phase == corev1.PodFailed {
			return true
		}
		if a.rt == nil {
			a.writeRestoreFailedSentinelBestEffort(ctx, pod, containerID, containerName, msg)
			return true
		}
		if containerID != "" {
			if placeholderPID, _, err := a.rt.ResolveContainer(ctx, containerID); err == nil && placeholderPID > 0 {
				if wErr := writeControlSentinelFn(placeholderPID, podcontract.RestoreFailedFile, []byte(msg+"\n")); wErr == nil {
					return true
				}
			}
		}
		a.writeRestoreFailedSentinelBestEffort(ctx, pod, containerID, containerName, msg)
		return a.podHasTerminalControlSentinel(ctx, pod)
	}

	if isTerminalFailed {
		failMsg := cmp.Or(strings.TrimSpace(existingMsg), reasonMsg, "Hibernaut is already in terminal Failed phase")
		if isControllerlessKindPod(pod) {
			if !confirmControllerlessTerminalSentinel(failMsg) {
				a.log.Info("Container not yet ready to receive RestoreFailedFile for already-Failed Hibernaut; leaving controllerless pod unlatched to retry",
					"pod", pod.Name, "failedSnapID", failedSnapID)
				return
			}
		} else {
			wrote := false
			if containerID != "" && a.rt != nil {
				if placeholderPID, _, err := a.rt.ResolveContainer(ctx, containerID); err == nil && placeholderPID > 0 {
					if wErr := writeControlSentinelFn(placeholderPID, podcontract.RestoreFailedFile, []byte(failMsg+"\n")); wErr == nil {
						wrote = true
					}
				}
			}
			if !wrote {
				a.writeRestoreFailedSentinelBestEffort(ctx, pod, containerID, containerName, failMsg)
			}
		}
		latchRestored = true
		a.log.Info("Failing closed in handlePendingCheckpointFailedFallback because Hibernaut is already Failed",
			"pod", pod.Name, "failedSnapID", failedSnapID)
		return
	}

	if isSupersededRunning {
		supersededMsg := fmt.Sprintf("Pod %s superseded because Hibernaut is already %s on activePod %s",
			pod.Name, existingPhase, cmp.Or(existingActivePod, existingActivePodUID))
		if isControllerlessKindPod(pod) {
			if !confirmControllerlessTerminalSentinel(supersededMsg) {
				a.log.Info("Container not yet ready to receive RestoreFailedFile for superseded pod; leaving controllerless pod unlatched to retry",
					"pod", pod.Name, "failedSnapID", failedSnapID, "phase", existingPhase)
				return
			}
		} else {
			wrote := false
			if containerID != "" && a.rt != nil {
				if placeholderPID, _, err := a.rt.ResolveContainer(ctx, containerID); err == nil && placeholderPID > 0 {
					if wErr := writeControlSentinelFn(placeholderPID, podcontract.RestoreFailedFile, []byte(supersededMsg+"\n")); wErr == nil {
						wrote = true
					}
				}
			}
			if !wrote {
				a.writeRestoreFailedSentinelBestEffort(ctx, pod, containerID, containerName, supersededMsg)
			}
		}
		latchRestored = true
		a.log.Info("Skipping pending checkpoint fallback because another Pod already owns active Hibernaut phase",
			"pod", pod.Name, "phase", existingPhase, "activePod", existingActivePod, "activePodUID", existingActivePodUID)
		return
	}

	if getFallbackPolicy(pod) != workload.FallbackColdRestart {
		if isControllerlessKindPod(pod) {
			if !confirmControllerlessTerminalSentinel(reasonMsg) {
				a.log.Info("Container not yet ready to receive RestoreFailedFile for pending checkpoint fallback under fallbackPolicy=Fail; leaving controllerless pod unlatched to retry",
					"pod", pod.Name, "failedSnapID", failedSnapID)
				return
			}
		} else if containerID != "" && a.rt != nil {
			if placeholderPID, _, err := a.rt.ResolveContainer(ctx, containerID); err == nil && placeholderPID > 0 {
				_ = writeControlSentinelFn(placeholderPID, podcontract.RestoreFailedFile, []byte(reasonMsg+"\n"))
			}
		}
		latchRestored = true
		failFields := map[string]interface{}{
			"phase":                    "Failed",
			"inProgressSnapshotID":     "",
			"inProgressSnapshotBucket": "",
			"captureDeadline":          "",
			"activeRestoreSnapshotID":  "",
			"activeRestoreStartedAt":   "",
			"message":                  reasonMsg,
		}
		if len(expiredIDs) > 0 {
			failFields["lastSnapshotID"] = retainedLastID
			failFields["snapshotBucket"] = retainedLastBkt
			failFields["previousSnapshotID"] = retainedPrevID
			failFields["previousSnapshotBucket"] = retainedPrevBkt
			failFields["restoreTargetSnapshotID"] = ""
			if retainedLastID == "" {
				failFields["lastSnapshotCreatedAt"] = ""
			}
			if retainedPrevID == "" {
				failFields["previousSnapshotCreatedAt"] = ""
			}
		}
		sm := a.updateHibernaut(ctx, pod, failFields, false)
		emitExpiredEvent(sm)
		if len(expiredIDs) > 0 {
			a.persistWorkloadStateExcludingSnapshots(ctx, pod, sm, containerName, retainedLastID, retainedLastBkt, retainedPrevID, retainedPrevBkt, "Failed", expiredIDs...)
			a.enqueueExpiredSnapshotsDeleteAsync(pod, expiredRefs)
		}
		return
	}

	// Check whether controller or source agent already incremented coldRestartCount on the failed
	// or maxSnapshotAge-expired checkpoint.
	coldCount := a.getColdRestartCount(ctx, pod)
	alreadyCounted := false
	if existingSM != nil {
		ph, _, _ := unstructured.NestedString(existingSM.Object, "status", "phase")
		ph = strings.TrimSpace(ph)
		if (ph == "Migrating (ColdRestart)" || controllerAlreadyExpired ||
			(ph == "Pending" && (expiredAnn != "" || strings.Contains(existingColdReason, "exceeds maxSnapshotAge")))) && coldCount > 0 {
			alreadyCounted = true
		}
	}
	commitColdCount := func() {
		if !alreadyCounted {
			coldCount++
			metrics.Default().RecordColdRestart("checkpoint")
		}
	}

	buildColdFields := func(phase, msg string, active bool) map[string]interface{} {
		fields := map[string]interface{}{
			"phase":                    phase,
			"lastSnapshotID":           retainedLastID,
			"snapshotBucket":           retainedLastBkt,
			"previousSnapshotID":       retainedPrevID,
			"previousSnapshotBucket":   retainedPrevBkt,
			"inProgressSnapshotID":     "",
			"inProgressSnapshotBucket": "",
			"captureDeadline":          "",
			"restoreTargetSnapshotID":  "",
			"activeRestoreSnapshotID":  "",
			"activeRestoreStartedAt":   "",
			"incompatibleRestoreNodes": []interface{}{},
			"incompatibleAccelerators": []interface{}{},
			"targetAccelerator":        nil,
			"coldRestartCount":         coldCount,
			"lastColdRestartReason":    reasonMsg,
			"message":                  msg,
		}
		if retainedLastID != "" {
			fields["exhaustedSnapshotID"] = retainedLastID
		} else if len(expiredIDs) > 0 {
			fields["lastSnapshotCreatedAt"] = ""
		}
		if retainedPrevID == "" && len(expiredIDs) > 0 {
			fields["previousSnapshotCreatedAt"] = ""
		}
		if active {
			fields["activePod"] = pod.Name
			fields["activePodUID"] = string(pod.UID)
			fields["currentNode"] = a.effectiveNodeName()
			fields["targetNode"] = ""
			fields["preemptedNode"] = ""
			fields["kueueEvicted"] = false
		} else {
			fields["activePod"] = ""
			fields["activePodUID"] = ""
			fields["currentNode"] = ""
			fields["targetNode"] = ""
		}
		return fields
	}

	if pod.Annotations[annEntrypointContainer] == "true" {
		if isControllerlessKindPod(pod) {
			coldMsg := fmt.Sprintf("Snapshot %s interrupted with no usable prior snapshot; controllerless pod %s uses image ENTRYPOINT without explicit command and has no controller owner to recreate it (failing placeholder without deleting pod)",
				failedSnapID, pod.Name)
			if expiredByMaxAge {
				coldMsg = fmt.Sprintf("%s; controllerless pod %s uses image ENTRYPOINT without explicit command and has no controller owner to recreate it (failing placeholder without deleting pod)",
					reasonMsg, pod.Name)
			}
			if !confirmControllerlessTerminalSentinel(coldMsg) {
				a.log.Info("Container not yet ready to receive RestoreFailedFile for pending checkpoint fallback on controllerless ENTRYPOINT-only container; leaving pod unlatched to retry",
					"pod", pod.Name, "failedSnapID", failedSnapID)
				return
			}
			latchRestored = true
			commitColdCount()
			sm := a.updateHibernaut(ctx, pod, buildColdFields("Migrating (ColdRestart)", coldMsg, false), false)
			emitExpiredEvent(sm)
			if !alreadyCounted {
				events.Emit(ctx, a.clientset, "hibernaut-agent", a.effectiveNodeName(), corev1.EventTypeWarning, events.ReasonColdRestartFallback, coldMsg,
					a.eventRefsForPod(ctx, pod, sm)...)
			}
			a.persistWorkloadStateExcludingSnapshots(ctx, pod, sm, containerName, retainedLastID, retainedLastBkt, retainedPrevID, retainedPrevBkt, "Migrating (ColdRestart)", expiredIDs...)
			a.enqueueExpiredSnapshotsDeleteAsync(pod, expiredRefs)
			return
		}
		latchRestored = true
		commitColdCount()
		coldMsg := fmt.Sprintf("Snapshot %s interrupted with no usable prior snapshot; recreating ENTRYPOINT container from step 0", failedSnapID)
		if expiredByMaxAge {
			coldMsg = fmt.Sprintf("%s; recreating ENTRYPOINT container from step 0", reasonMsg)
		}
		sm := a.updateHibernaut(ctx, pod, buildColdFields("Migrating (ColdRestart)", coldMsg, false), false)
		emitExpiredEvent(sm)
		a.persistWorkloadStateExcludingSnapshots(ctx, pod, sm, containerName, retainedLastID, retainedLastBkt, retainedPrevID, retainedPrevBkt, "Migrating (ColdRestart)", expiredIDs...)
		a.enqueueExpiredSnapshotsDeleteAsync(pod, expiredRefs)
		a.disownAndDeletePod(ctx, pod)
		return
	}

	if isControllerlessKindPod(pod) && a.rt != nil && containerID == "" {
		a.log.Info("Container not yet started for in-place ColdRestart during pending checkpoint fallback (for example slow image pull); leaving controllerless pod unlatched to retry",
			"pod", pod.Name, "failedSnapID", failedSnapID)
		return
	}

	if prepErr := a.prepareInPlaceColdRestart(ctx, pod, containerID, reasonMsg, false); prepErr != nil {
		if isControllerlessKindPod(pod) {
			a.log.Error(prepErr, "In-place ColdRestart preparation failed on controllerless pod; failing placeholder without deleting pod", "pod", pod.Name)
			coldMsg := fmt.Sprintf("Snapshot %s interrupted with no usable prior snapshot and in-place ColdRestart setup failed (%v) on controllerless pod %s; failing placeholder without deleting pod (no controller owner)",
				failedSnapID, prepErr, pod.Name)
			if expiredByMaxAge {
				coldMsg = fmt.Sprintf("%s and in-place ColdRestart setup failed (%v) on controllerless pod %s; failing placeholder without deleting pod (no controller owner)",
					reasonMsg, prepErr, pod.Name)
			}
			if !confirmControllerlessTerminalSentinel(coldMsg) {
				a.log.Info("Container not yet ready to receive RestoreFailedFile after failed in-place ColdRestart setup on controllerless pod; leaving pod unlatched to retry",
					"pod", pod.Name, "failedSnapID", failedSnapID)
				return
			}
			latchRestored = true
			commitColdCount()
			sm := a.updateHibernaut(ctx, pod, buildColdFields("Migrating (ColdRestart)", coldMsg, false), false)
			emitExpiredEvent(sm)
			if !alreadyCounted {
				events.Emit(ctx, a.clientset, "hibernaut-agent", a.effectiveNodeName(), corev1.EventTypeWarning, events.ReasonColdRestartFallback, coldMsg,
					a.eventRefsForPod(ctx, pod, sm)...)
			}
			a.persistWorkloadStateExcludingSnapshots(ctx, pod, sm, containerName, retainedLastID, retainedLastBkt, retainedPrevID, retainedPrevBkt, "Migrating (ColdRestart)", expiredIDs...)
			a.enqueueExpiredSnapshotsDeleteAsync(pod, expiredRefs)
			return
		}
		latchRestored = true
		commitColdCount()
		a.log.Error(prepErr, "In-place ColdRestart preparation failed for pending-restore fallback; recreating pod from step 0", "pod", pod.Name)
		coldMsg := fmt.Sprintf("Snapshot %s interrupted with no usable prior snapshot and in-place ColdRestart setup failed (%v); recreating pod %s from step 0",
			failedSnapID, prepErr, pod.Name)
		if expiredByMaxAge {
			coldMsg = fmt.Sprintf("%s and in-place ColdRestart setup failed (%v); recreating pod %s from step 0",
				reasonMsg, prepErr, pod.Name)
		}
		sm := a.updateHibernaut(ctx, pod, buildColdFields("Migrating (ColdRestart)", coldMsg, false), false)
		emitExpiredEvent(sm)
		if !alreadyCounted {
			events.Emit(ctx, a.clientset, "hibernaut-agent", a.effectiveNodeName(), corev1.EventTypeWarning, events.ReasonColdRestartFallback, coldMsg,
				a.eventRefsForPod(ctx, pod, sm)...)
		}
		a.persistWorkloadStateExcludingSnapshots(ctx, pod, sm, containerName, retainedLastID, retainedLastBkt, retainedPrevID, retainedPrevBkt, "Migrating (ColdRestart)", expiredIDs...)
		a.enqueueExpiredSnapshotsDeleteAsync(pod, expiredRefs)
		a.disownAndDeletePod(ctx, pod)
		return
	}

	latchRestored = true
	commitColdCount()
	coldMsg := fmt.Sprintf("Snapshot %s interrupted before deadline with no usable prior snapshot; fallbackPolicy=ColdRestart started workload from step 0 in replacement pod %s on node %s",
		failedSnapID, pod.Name, a.effectiveNodeName())
	if expiredByMaxAge {
		coldMsg = fmt.Sprintf("%s; fallbackPolicy=ColdRestart started workload from step 0 in replacement pod %s on node %s",
			reasonMsg, pod.Name, a.effectiveNodeName())
	}
	sm := a.updateHibernaut(ctx, pod, buildColdFields("Running (ColdRestart)", coldMsg, true), false)
	emitExpiredEvent(sm)
	if !alreadyCounted {
		events.Emit(ctx, a.clientset, "hibernaut-agent", a.effectiveNodeName(), corev1.EventTypeWarning, events.ReasonColdRestartFallback, coldMsg,
			a.eventRefsForPod(ctx, pod, sm)...)
	}
	a.persistWorkloadStateExcludingSnapshots(ctx, pod, sm, containerName, retainedLastID, retainedLastBkt, retainedPrevID, retainedPrevBkt, "Running (ColdRestart)", expiredIDs...)
	a.enqueueExpiredSnapshotsDeleteAsync(pod, expiredRefs)
}

func podInitContainersStillRunning(pod *corev1.Pod) bool {
	if pod == nil || len(pod.Spec.InitContainers) == 0 {
		return false
	}
	if len(pod.Status.InitContainerStatuses) < len(pod.Spec.InitContainers) {
		return true
	}
	for _, ics := range pod.Status.InitContainerStatuses {
		if ics.State.Terminated == nil {
			return true
		}
	}
	return false
}

var errRestorePodTerminatedInQueue = errors.New("pod deleted or entered terminal phase while queued for restore slot")

func (a *HibernautAgent) isRestoreTargetPodGoneOrTerminal(ctx context.Context, pod *corev1.Pod) bool {
	if a == nil || a.clientset == nil || pod == nil {
		return false
	}
	checkCtx, cancel := context.WithTimeout(ctx, 3*time.Second)
	defer cancel()
	livePod, err := a.clientset.CoreV1().Pods(pod.Namespace).Get(checkCtx, pod.Name, metav1.GetOptions{})
	if err != nil {
		return apierrors.IsNotFound(err)
	}
	if pod.UID != "" && livePod.UID != "" && livePod.UID != pod.UID {
		return true
	}
	if livePod.DeletionTimestamp != nil {
		return true
	}
	return livePod.Status.Phase == corev1.PodSucceeded || livePod.Status.Phase == corev1.PodFailed
}

func restoreSlotLeaseKey(pod *corev1.Pod, contentUID string) string {
	if pod != nil && strings.TrimSpace(string(pod.UID)) != "" {
		return strings.TrimSpace(string(pod.UID))
	}
	if pod != nil {
		return pod.Namespace + "/" + pod.Name + "/" + strings.TrimSpace(contentUID)
	}
	return strings.TrimSpace(contentUID)
}

func (a *HibernautAgent) releaseSharedRestoreSlotLease(leaseKey string) {
	a.slotMu.Lock()
	entry, ok := a.activeSlotLeases[leaseKey]
	if !ok || entry == nil {
		a.slotMu.Unlock()
		return
	}
	entry.refs--
	if entry.refs > 0 {
		a.slotMu.Unlock()
		return
	}
	delete(a.activeSlotLeases, leaseKey)
	cancelRenew := entry.cancelRenew
	releaseYield := entry.releaseYield
	entry.releaseYield = nil
	podCopy := entry.pod
	snapID := entry.snapshotID
	a.slotMu.Unlock()

	if cancelRenew != nil {
		cancelRenew()
	}
	if releaseYield != nil {
		releaseYield()
	}
	relCtx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	a.releaseRestoreSlot(relCtx, podCopy, snapID)
}

func (a *HibernautAgent) startRestoreSlotLeaseRenewal(renewCtx context.Context, leaseKey string) {
	interval := restoreSlotRenewInterval
	if interval <= 0 {
		interval = 60 * time.Second
	}
	ticker := time.NewTicker(interval)
	defer ticker.Stop()
	for {
		select {
		case <-renewCtx.Done():
			return
		case <-ticker.C:
			a.slotMu.Lock()
			entry := a.activeSlotLeases[leaseKey]
			var podCopy *corev1.Pod
			var snapID string
			if entry != nil && entry.refs > 0 {
				podCopy = entry.pod
				snapID = entry.snapshotID
			}
			a.slotMu.Unlock()
			if podCopy == nil {
				return
			}
			reqCtx, cancel := context.WithTimeout(renewCtx, 10*time.Second)
			resp, err := a.acquireRestoreSlot(reqCtx, podCopy, snapID)
			cancel()
			if err != nil {
				continue
			}
			a.slotMu.Lock()
			cur := a.activeSlotLeases[leaseKey]
			if cur != nil && cur.refs > 0 {
				if resp.WaveActive && cur.releaseYield == nil {
					cur.releaseYield = gcsstore.AcquireLiveTailYield()
				} else if !resp.WaveActive && cur.releaseYield != nil {
					rel := cur.releaseYield
					cur.releaseYield = nil
					rel()
				}
			}
			a.slotMu.Unlock()
		}
	}
}

func (a *HibernautAgent) waitForRestoreSlot(ctx context.Context, pod *corev1.Pod, contentUID string) (func(), error) {
	noop := func() {}
	if !a.useControllerProxy() || pod == nil {
		return noop, nil
	}
	leaseKey := restoreSlotLeaseKey(pod, contentUID)
	a.slotMu.Lock()
	if a.activeSlotLeases == nil {
		a.activeSlotLeases = make(map[string]*agentRestoreSlotLease)
	}
	if existing := a.activeSlotLeases[leaseKey]; existing != nil && existing.refs > 0 {
		existing.refs++
		a.slotMu.Unlock()
		var once sync.Once
		return func() {
			once.Do(func() { a.releaseSharedRestoreSlotLease(leaseKey) })
		}, nil
	}
	a.slotMu.Unlock()

	var waitYield func()
	clearWaitYield := func() {
		if waitYield != nil {
			waitYield()
			waitYield = nil
		}
	}
	defer clearWaitYield()

	loggedWave := false
	for {
		if a.isRestoreTargetPodGoneOrTerminal(ctx, pod) {
			return noop, errRestorePodTerminatedInQueue
		}
		resp, err := a.acquireRestoreSlot(ctx, pod, contentUID)
		if err != nil {
			return noop, err
		}
		if resp.Granted {
			clearWaitYield()
			a.slotMu.Lock()
			if existing := a.activeSlotLeases[leaseKey]; existing != nil && existing.refs > 0 {
				existing.refs++
				a.slotMu.Unlock()
				var once sync.Once
				return func() {
					once.Do(func() { a.releaseSharedRestoreSlotLease(leaseKey) })
				}, nil
			}
			renewCtx, cancelRenew := context.WithCancel(context.Background())
			var leaseYield func()
			if resp.WaveActive {
				leaseYield = gcsstore.AcquireLiveTailYield()
			}
			a.activeSlotLeases[leaseKey] = &agentRestoreSlotLease{
				refs:         1,
				pod:          pod.DeepCopy(),
				snapshotID:   strings.TrimSpace(contentUID),
				cancelRenew:  cancelRenew,
				releaseYield: leaseYield,
			}
			a.slotMu.Unlock()
			go a.startRestoreSlotLeaseRenewal(renewCtx, leaseKey)

			var once sync.Once
			return func() {
				once.Do(func() { a.releaseSharedRestoreSlotLease(leaseKey) })
			}, nil
		}
		if resp.WaveActive && waitYield == nil {
			waitYield = gcsstore.AcquireLiveTailYield()
		} else if !resp.WaveActive && waitYield != nil {
			clearWaitYield()
		}
		retryWait := 2 * time.Second
		if resp.RetryAfterMs > 0 {
			retryWait = min(time.Duration(resp.RetryAfterMs)*time.Millisecond, 10*time.Second)
		}
		if !loggedWave {
			loggedWave = true
			a.log.Info("Regional restore bandwidth budget saturated; queuing snapshot download in wave",
				"pod", pod.Name,
				"contentUID", contentUID,
				"wave_active", resp.WaveActive,
				"usedGbps", resp.UsedGbps,
				"budgetGbps", resp.BudgetGbps,
				"retryAfterMs", retryWait.Milliseconds(),
			)
		}
		if sErr := restoreSlotPollSleepFn(ctx, retryWait); sErr != nil {
			return noop, sErr
		}
	}
}

func (a *HibernautAgent) clearActiveRestoreLease(ctx context.Context, pod *corev1.Pod) {
	if pod == nil || a.dynClient == nil {
		return
	}
	clearCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), 10*time.Second)
	defer cancel()
	_ = a.updateHibernaut(clearCtx, pod, map[string]interface{}{
		"activeRestoreSnapshotID": "",
		"activeRestoreStartedAt":  "",
	}, false)
}

func resolvePodControlVolumeName(pod *corev1.Pod) string {
	if pod != nil {
		for i := range pod.Spec.Containers {
			for _, vm := range pod.Spec.Containers[i].VolumeMounts {
				if filepath.Clean(strings.TrimSpace(vm.MountPath)) == podcontract.SnapshotControlMountPath && strings.TrimSpace(vm.Name) != "" {
					return strings.TrimSpace(vm.Name)
				}
			}
		}
	}
	return podcontract.SnapshotControlVolumeName
}

func (a *HibernautAgent) computeRestoreHeartbeatCeilingSeconds() int64 {
	queueSec := parsePositiveIntEnv("HIBERNAUT_RESTORE_QUEUE_TIMEOUT_SECONDS",
		parsePositiveIntEnv(restoreproxy.RestoreQueueTimeoutSecondsEnv, int(restoreproxy.DefaultQueueWaitTimeout/time.Second)))
	queueTimeout := time.Duration(queueSec) * time.Second

	maxRestoreTimeout := a.resolveRestoreTimeout()
	if !parseBoolOption(nil, "", "HIBERNAUT_RESTORE_TIMEOUT_STRICT", false) && maxRestoreTimeout < restoreproxy.DefaultMaxRestoreTimeout {
		maxRestoreTimeout = restoreproxy.DefaultMaxRestoreTimeout
	}
	for _, envKey := range []string{"HIBERNAUT_MAX_RESTORE_TIMEOUT_SECONDS", restoreproxy.MaxRestoreTimeoutSecondsEnv} {
		if sec := parsePositiveIntEnv(envKey, 0); sec > 0 {
			if d := time.Duration(sec) * time.Second; d > maxRestoreTimeout {
				maxRestoreTimeout = d
			}
		}
	}

	ceiling := min(restoreproxy.ComputeMaxRestoreWaitCeiling(queueTimeout, maxRestoreTimeout), restoreproxy.MaxHardRestoreWaitCeiling)
	return int64(ceiling / time.Second)
}

func resolvePlaceholderContainerIDForControl(ctx context.Context, rt snapshotruntime.Runtime, pod *corev1.Pod, containerName string) string {
	if pod == nil {
		return ""
	}
	if strings.TrimSpace(containerName) == "" && len(pod.Spec.Containers) > 0 {
		containerName = pod.Spec.Containers[0].Name
	}
	for _, cs := range pod.Status.ContainerStatuses {
		if cs.Name == containerName {
			if cid := snapshotruntime.StripCRIScheme(cs.ContainerID); cid != "" {
				return cid
			}
		}
	}
	if rt != nil && strings.TrimSpace(containerName) != "" {
		cid, _ := resolvePodContainerID(ctx, rt, pod, containerName)
		return cid
	}
	return ""
}

func (a *HibernautAgent) writePodRestoreHeartbeat(ctx context.Context, pod *corev1.Pod, containerName, stage string) {
	if a == nil || pod == nil {
		return
	}
	ceilingSec := a.computeRestoreHeartbeatCeilingSeconds()
	payload := []byte(fmt.Sprintf("ts=%d\nstage=%s\nceiling_seconds=%d\n", time.Now().UnixNano(), stage, ceilingSec))
	wrote := false
	if uid := strings.TrimSpace(string(pod.UID)); uid != "" && !strings.Contains(uid, "/") && uid != "." && uid != ".." {
		volName := resolvePodControlVolumeName(pod)
		for _, podsBase := range []string{hostKubeletPodsDir, altHostKubeletPodsDir} {
			if strings.TrimSpace(podsBase) == "" {
				continue
			}
			ctrlDir := filepath.Join(podsBase, uid, "volumes", "kubernetes.io~empty-dir", volName)
			root, err := os.OpenRoot(ctrlDir)
			if err != nil {
				continue
			}
			randSuffix, rErr := internalauth.GenerateRandomHex(8)
			if rErr != nil || randSuffix == "" {
				_ = root.Close()
				continue
			}
			tmpName := fmt.Sprintf(".restore-heartbeat.%s.tmp", randSuffix)
			if f, cErr := root.OpenFile(tmpName, os.O_WRONLY|os.O_CREATE|os.O_EXCL, 0o644); cErr == nil {
				_, wErr := f.Write(payload)
				clErr := f.Close()
				if wErr == nil && clErr == nil && root.Rename(tmpName, podcontract.RestoreHeartbeatFile) == nil {
					wrote = true
				} else {
					_ = root.Remove(tmpName)
				}
			}
			_ = root.Close()
			if wrote {
				break
			}
		}
	}
	if !wrote && a.rt != nil && writeControlSentinelFn != nil {
		if cid := resolvePlaceholderContainerIDForControl(ctx, a.rt, pod, containerName); cid != "" {
			if placeholderPID, _, err := a.rt.ResolveContainer(ctx, cid); err == nil && placeholderPID > 0 {
				_ = writeControlSentinelFn(placeholderPID, podcontract.RestoreHeartbeatFile, payload)
			}
		}
	}
}

func (a *HibernautAgent) removePodRestoreHeartbeat(ctx context.Context, pod *corev1.Pod, containerName string) {
	if a == nil || pod == nil {
		return
	}
	removed := false
	if uid := strings.TrimSpace(string(pod.UID)); uid != "" && !strings.Contains(uid, "/") && uid != "." && uid != ".." {
		volName := resolvePodControlVolumeName(pod)
		for _, podsBase := range []string{hostKubeletPodsDir, altHostKubeletPodsDir} {
			if strings.TrimSpace(podsBase) == "" {
				continue
			}
			ctrlDir := filepath.Join(podsBase, uid, "volumes", "kubernetes.io~empty-dir", volName)
			if root, err := os.OpenRoot(ctrlDir); err == nil {
				rmErr := root.Remove(podcontract.RestoreHeartbeatFile)
				_ = root.Close()
				if rmErr == nil || errors.Is(rmErr, os.ErrNotExist) {
					removed = true
				}
			}
		}
	}
	if !removed && a.rt != nil && removeControlSentinelFn != nil {
		baseCtx := ctx
		if baseCtx == nil {
			baseCtx = context.Background()
		}
		rmCtx, cancel := context.WithTimeout(context.WithoutCancel(baseCtx), 2*time.Second)
		defer cancel()
		if cid := resolvePlaceholderContainerIDForControl(rmCtx, a.rt, pod, containerName); cid != "" {
			if placeholderPID, _, err := a.rt.ResolveContainer(rmCtx, cid); err == nil && placeholderPID > 0 {
				_ = removeControlSentinelFn(placeholderPID, podcontract.RestoreHeartbeatFile)
			}
		}
	}
}

func (a *HibernautAgent) startPodRestoreHeartbeatLoop(ctx context.Context, pod *corev1.Pod, containerName string) func() {
	hbCtx, cancel := context.WithCancel(ctx)
	done := make(chan struct{})
	interval := restoreHeartbeatInterval
	if interval <= 0 {
		interval = 10 * time.Second
	}
	a.writePodRestoreHeartbeat(hbCtx, pod, containerName, "restore_active")
	go func() {
		defer close(done)
		ticker := time.NewTicker(interval)
		defer ticker.Stop()
		for {
			select {
			case <-hbCtx.Done():
				return
			case <-ticker.C:
				a.writePodRestoreHeartbeat(hbCtx, pod, containerName, "restore_active")
			}
		}
	}()
	var once sync.Once
	return func() {
		once.Do(func() {
			cancel()
			<-done
			a.removePodRestoreHeartbeat(ctx, pod, containerName)
		})
	}
}

func (a *HibernautAgent) enforcePostCRIUCgroupKillBackstop(ctx context.Context, _ *corev1.Pod, containerID string, restoreErr error) error {
	if !executor.IsPostCRIUSecurityFailure(restoreErr) {
		return nil
	}
	var cgRel string
	if a != nil && a.rt != nil && strings.TrimSpace(containerID) != "" && resolveCgroupRootFromHostPIDFn != nil {
		if hostPID, _, err := a.rt.ResolveContainer(ctx, containerID); err == nil && hostPID > 0 {
			cgRel, _ = resolveCgroupRootFromHostPIDFn(hostPID)
		}
	}
	relClean, vErr := snapshotruntime.ValidateContainerLeafCgroupForKill(cgRel)
	if vErr != nil {
		if a != nil {
			a.log.Error(vErr, "Host-side post-CRIU cgroup.kill backstop rejected invalid or unsafe cgroup path",
				"cgroup", cgRel, "containerID", containerID)
		}
		return vErr
	}

	cgBase := strings.TrimSpace(hostCgroupRootPath)
	if cgBase == "" || cgBase == snapshotruntime.HostCgroupPath {
		if _, err := os.Stat(filepath.Join("/host/sys/fs/cgroup", relClean)); err == nil {
			cgBase = "/host/sys/fs/cgroup"
		} else {
			cgBase = resolveEffectiveHostCgroupBase(cgRel)
		}
	}
	if err := snapshotruntime.KillContainerCgroup(cgBase, cgRel); err != nil {
		if a != nil {
			a.log.Error(err, "Host-side post-CRIU cgroup.kill backstop failed",
				"cgroupBase", cgBase, "cgroup", cgRel)
		}
		return err
	}
	if a != nil {
		a.log.Info("Enforced host-side container leaf cgroup.kill backstop after post-CRIU cleanup/security failure",
			"cgroupBase", cgBase, "cgroup", cgRel)
	}
	return nil
}

func (a *HibernautAgent) restorePodOnce(ctx context.Context, pod *corev1.Pod, contentUID string) {
	if pod == nil || len(pod.Spec.Containers) == 0 || a.refuseUnsupportedAgentPod(pod, "restore-preflight") {
		return
	}
	uid := string(pod.UID)
	a.mu.Lock()
	if a.restoredPods == nil {
		a.restoredPods = make(map[string]bool)
	}
	if a.activeRestores == nil {
		a.activeRestores = make(map[string]bool)
	}
	if a.resumedAt == nil {
		a.resumedAt = make(map[string]time.Time)
	}
	if a.restoredPods[uid] || a.activeRestores[uid] {
		a.mu.Unlock()
		return
	}
	a.activeRestores[uid] = true
	a.restoreWG.Add(1)
	delete(a.unlatchRestorePods, uid)
	delete(a.loggedPendingWait, uid)
	delete(a.loggedPendingResolved, uid)
	a.mu.Unlock()

	latchRestored := false
	defer func() {
		a.mu.Lock()
		delete(a.activeRestores, uid)
		if a.unlatchRestorePods != nil && a.unlatchRestorePods[uid] {
			delete(a.unlatchRestorePods, uid)
			delete(a.restoredPods, uid)
		} else if latchRestored {
			a.restoredPods[uid] = true
		}
		a.mu.Unlock()
		a.restoreWG.Done()
	}()

	if effectiveUID, skipTerminal := a.resolveControllerlessRestoreTarget(ctx, pod, contentUID); skipTerminal {
		latchRestored = true
		return
	} else if strings.TrimSpace(effectiveUID) != "" {
		contentUID = strings.TrimSpace(effectiveUID)
	}

	a.trackActiveRestoreSnapshot(contentUID, 1)
	defer a.trackActiveRestoreSnapshot(contentUID, -1)

	containerName := pod.Spec.Containers[0].Name
	alreadyRestored, checkErr := a.checkPodAlreadyRestored(ctx, pod)
	if checkErr != nil {
		a.log.Error(checkErr, "Transient Hibernaut CR lookup error before restore; leaving pod unlatched to retry", "pod", pod.Name, "contentUID", contentUID)
		return
	}
	if alreadyRestored {
		latchRestored = true
		a.log.Info("Skipping duplicate restore after agent restart because pod was already restored", "pod", pod.Name, "contentUID", contentUID)
		resolvedTS := a.resolvePodRestoredAt(ctx, pod, nil)
		if resolvedTS.IsZero() {
			resolvedTS = time.Now()
		}
		a.mu.Lock()
		a.resumedAt[uid] = resolvedTS
		a.mu.Unlock()
		a.ensureRestoredContainerIdentityFromLivePod(ctx, pod, containerName)
		a.markPodRestoreDone(ctx, pod, contentUID)
		return
	}

	handleRestoreAuthErr := func(authErr error) {
		var expErr *expiredRestoreSnapshotError
		if errors.As(authErr, &expErr) {
			buildExpiredStatusFields := func(phase, activePod, node string) (map[string]interface{}, string, string, string, string, []string, []agentExpiredSnapshotRef) {
				activePodUID := ""
				if activePod != "" {
					activePodUID = string(pod.UID)
				}
				fields := map[string]interface{}{
					"phase":                 phase,
					"activePod":             activePod,
					"activePodUID":          activePodUID,
					"currentNode":           node,
					"targetNode":            "",
					"lastColdRestartReason": authErr.Error(),
					"message":               authErr.Error(),
				}
				if !expErr.agentDetected {
					return fields, "", "", "", "", nil, nil
				}
				coldCount := a.getColdRestartCount(ctx, pod) + 1
				fields["coldRestartCount"] = coldCount
				fields["restoreTargetSnapshotID"] = ""
				fields["activeRestoreSnapshotID"] = ""
				fields["activeRestoreStartedAt"] = ""
				remainLast, remainLastBkt, remainPrev, remainPrevBkt, _ := a.getCommittedAndPreviousSnapshotInfo(ctx, pod)
				var smBefore *unstructured.Unstructured
				if target, ok := resolvePodMigrationTarget(pod); ok && target.HibernautName != "" && a.dynClient != nil {
					if fetched, gErr := a.dynClient.Resource(hibernautGVR).Namespace(pod.Namespace).Get(ctx, target.HibernautName, metav1.GetOptions{}); gErr == nil {
						smBefore = fetched
					}
				}
				var excluded []string
				var expiredRefs []agentExpiredSnapshotRef
				expSnap := strings.TrimSpace(expErr.expiredSnapID)
				expSnapBkt := ""
				if strings.TrimSpace(remainLast) == expSnap && expSnap != "" {
					expSnapBkt = remainLastBkt
					remainLast = ""
					remainLastBkt = ""
					fields["lastSnapshotID"] = ""
					fields["snapshotBucket"] = ""
					fields["lastSnapshotCreatedAt"] = ""
				}
				if strings.TrimSpace(remainPrev) == expSnap && expSnap != "" {
					if expSnapBkt == "" {
						expSnapBkt = remainPrevBkt
					}
					remainPrev = ""
					remainPrevBkt = ""
					fields["previousSnapshotID"] = ""
					fields["previousSnapshotBucket"] = ""
					fields["previousSnapshotCreatedAt"] = ""
				}
				if expSnap != "" {
					excluded = append(excluded, expSnap)
					expiredRefs = append(expiredRefs, agentExpiredSnapshotRef{id: expSnap, bucket: expSnapBkt})
				}
				if remainLast == "" && remainPrev != "" {
					if maxAge := a.effectiveAgentMaxSnapshotAge(pod, smBefore); maxAge > 0 {
						prevCreated := a.resolveAgentSnapshotCreatedAt(ctx, pod, smBefore, remainPrev, remainPrevBkt, containerName)
						if isAgentSnapshotExpiredByAge(prevCreated, maxAge, time.Now().UTC()) {
							excluded = append(excluded, remainPrev)
							expiredRefs = append(expiredRefs, agentExpiredSnapshotRef{id: remainPrev, bucket: remainPrevBkt})
							remainPrev = ""
							remainPrevBkt = ""
							fields["previousSnapshotID"] = ""
							fields["previousSnapshotBucket"] = ""
							fields["previousSnapshotCreatedAt"] = ""
						}
					}
				}
				return fields, remainLast, remainLastBkt, remainPrev, remainPrevBkt, excluded, expiredRefs
			}
			if pod.Annotations[annEntrypointContainer] == "true" {
				fields, rLast, rLastBkt, rPrev, rPrevBkt, excluded, expiredRefs := buildExpiredStatusFields("Migrating (ColdRestart)", "", "")
				if isControllerlessKindPod(pod) {
					coldMsg := fmt.Sprintf("%s; controllerless pod %s uses image ENTRYPOINT without explicit command and has no controller owner to recreate it (failing placeholder without deleting pod)",
						authErr.Error(), pod.Name)
					fields["message"] = coldMsg
					a.log.Info("Snapshot expired by maxSnapshotAge before restore on controllerless ENTRYPOINT-only container; failing placeholder without deleting pod",
						"pod", pod.Name, "contentUID", contentUID)
					sentinelConfirmed := pod.DeletionTimestamp != nil || pod.Status.Phase == corev1.PodSucceeded || pod.Status.Phase == corev1.PodFailed
					if !sentinelConfirmed {
						if a.rt == nil {
							a.writeRestoreFailedSentinelBestEffort(ctx, pod, "", containerName, coldMsg)
							sentinelConfirmed = true
						} else {
							if cid, rErr := resolvePodContainerID(ctx, a.rt, pod, containerName); rErr == nil && cid != "" {
								if placeholderPID, _, pErr := a.rt.ResolveContainer(ctx, cid); pErr == nil && placeholderPID > 0 {
									if wErr := writeControlSentinelFn(placeholderPID, podcontract.RestoreFailedFile, []byte(coldMsg+"\n")); wErr == nil {
										sentinelConfirmed = true
									}
								}
							}
							if !sentinelConfirmed {
								a.writeRestoreFailedSentinelBestEffort(ctx, pod, "", containerName, coldMsg)
								sentinelConfirmed = a.podHasTerminalControlSentinel(ctx, pod)
							}
						}
					}
					if !sentinelConfirmed {
						a.log.Info("Container not yet ready to receive RestoreFailedFile for expired snapshot on controllerless ENTRYPOINT-only container; leaving pod unlatched to retry",
							"pod", pod.Name, "contentUID", contentUID)
						return
					}
					latchRestored = true
					sm := a.updateHibernaut(ctx, pod, fields, false)
					if expErr.agentDetected {
						metrics.Default().RecordColdRestart("restore")
						events.Emit(ctx, a.clientset, "hibernaut-agent", a.effectiveNodeName(), corev1.EventTypeWarning, events.ReasonSnapshotExpired, coldMsg,
							a.eventRefsForPod(ctx, pod, sm)...)
						a.persistWorkloadStateExcludingSnapshots(ctx, pod, sm, containerName, rLast, rLastBkt, rPrev, rPrevBkt, "Migrating (ColdRestart)", excluded...)
						a.enqueueExpiredSnapshotsDeleteAsync(pod, expiredRefs)
					}
					return
				}
				latchRestored = true
				a.log.Info("Snapshot expired by maxSnapshotAge before restore on ENTRYPOINT-only container; recreating pod from step 0",
					"pod", pod.Name, "contentUID", contentUID)
				sm := a.updateHibernaut(ctx, pod, fields, false)
				if expErr.agentDetected {
					metrics.Default().RecordColdRestart("restore")
					events.Emit(ctx, a.clientset, "hibernaut-agent", a.effectiveNodeName(), corev1.EventTypeWarning, events.ReasonSnapshotExpired, authErr.Error(),
						a.eventRefsForPod(ctx, pod, sm)...)
					a.persistWorkloadStateExcludingSnapshots(ctx, pod, sm, containerName, rLast, rLastBkt, rPrev, rPrevBkt, "Migrating (ColdRestart)", excluded...)
					a.enqueueExpiredSnapshotsDeleteAsync(pod, expiredRefs)
				}
				a.disownAndDeletePod(ctx, pod)
				return
			}
			a.log.Info("Snapshot expired by maxSnapshotAge before restore; triggering in-place ColdRestart from step 0",
				"pod", pod.Name, "contentUID", contentUID)
			if a.rt != nil {
				if cid, rErr := resolvePodContainerID(ctx, a.rt, pod, containerName); rErr == nil && cid != "" {
					if crErr := a.prepareInPlaceColdRestart(ctx, pod, cid, authErr.Error(), false); crErr == nil {
						latchRestored = true
						fields, rLast, rLastBkt, rPrev, rPrevBkt, excluded, expiredRefs := buildExpiredStatusFields("Running (ColdRestart)", pod.Name, a.effectiveNodeName())
						sm := a.updateHibernaut(ctx, pod, fields, false)
						if expErr.agentDetected {
							metrics.Default().RecordColdRestart("restore")
							events.Emit(ctx, a.clientset, "hibernaut-agent", a.effectiveNodeName(), corev1.EventTypeWarning, events.ReasonSnapshotExpired, authErr.Error(),
								a.eventRefsForPod(ctx, pod, sm)...)
							a.persistWorkloadStateExcludingSnapshots(ctx, pod, sm, containerName, rLast, rLastBkt, rPrev, rPrevBkt, "Running (ColdRestart)", excluded...)
							a.enqueueExpiredSnapshotsDeleteAsync(pod, expiredRefs)
						}
						return
					} else {
						if !isControllerlessKindPod(pod) && ctx.Err() == nil && !errors.Is(crErr, context.Canceled) && !errors.Is(crErr, context.DeadlineExceeded) {
							latchRestored = true
							a.log.Error(crErr, "In-place ColdRestart after snapshot expiration failed on controller-owned pod; recreating pod from step 0",
								"pod", pod.Name, "contentUID", contentUID)
							fields, rLast, rLastBkt, rPrev, rPrevBkt, excluded, expiredRefs := buildExpiredStatusFields("Migrating (ColdRestart)", "", "")
							coldMsg := fmt.Sprintf("%s and in-place ColdRestart setup failed (%v); recreating pod %s from step 0", authErr.Error(), crErr, pod.Name)
							fields["message"] = coldMsg
							sm := a.updateHibernaut(ctx, pod, fields, false)
							if expErr.agentDetected {
								metrics.Default().RecordColdRestart("restore")
								events.Emit(ctx, a.clientset, "hibernaut-agent", a.effectiveNodeName(), corev1.EventTypeWarning, events.ReasonSnapshotExpired, coldMsg,
									a.eventRefsForPod(ctx, pod, sm)...)
								a.persistWorkloadStateExcludingSnapshots(ctx, pod, sm, containerName, rLast, rLastBkt, rPrev, rPrevBkt, "Migrating (ColdRestart)", excluded...)
								a.enqueueExpiredSnapshotsDeleteAsync(pod, expiredRefs)
							}
							a.disownAndDeletePod(ctx, pod)
							return
						}
						a.log.Error(crErr, "In-place ColdRestart after snapshot expiration failed; leaving pod unlatched to retry", "pod", pod.Name, "contentUID", contentUID)
						return
					}
				}
			}
			a.log.Info("Container not yet ready for in-place ColdRestart after snapshot expiration; retrying", "pod", pod.Name, "contentUID", contentUID)
			return
		}
		if isUnauthorizedRestoreSnapshotError(authErr) {
			a.log.Error(authErr, "Rejected unauthorized restore-from annotation on Pod", "pod", pod.Name, "contentUID", contentUID)
			if pod.DeletionTimestamp != nil || pod.Status.Phase == corev1.PodSucceeded || pod.Status.Phase == corev1.PodFailed {
				latchRestored = true
				return
			}
			if a.rt == nil {
				a.writeRestoreFailedSentinelBestEffort(ctx, pod, "", containerName, authErr.Error())
				latchRestored = true
				return
			}
			if cid, rErr := resolvePodContainerID(ctx, a.rt, pod, containerName); rErr == nil && cid != "" {
				if placeholderPID, _, pErr := a.rt.ResolveContainer(ctx, cid); pErr == nil && placeholderPID > 0 {
					if wErr := writeControlSentinelFn(placeholderPID, podcontract.RestoreFailedFile, []byte(authErr.Error()+"\n")); wErr == nil {
						latchRestored = true
						return
					} else {
						a.log.Error(wErr, "Failed writing RestoreFailedFile for rejected restore-from annotation; leaving pod unlatched to retry", "pod", pod.Name, "contentUID", contentUID)
						return
					}
				}
			}
			if a.podHasTerminalControlSentinel(ctx, pod) {
				latchRestored = true
				return
			}
			a.writeRestoreFailedSentinelBestEffort(ctx, pod, "", containerName, authErr.Error())
			if a.podHasTerminalControlSentinel(ctx, pod) {
				latchRestored = true
				return
			}
			a.log.Info("Container not yet ready to receive RestoreFailedFile for rejected restore-from annotation; retrying", "pod", pod.Name, "contentUID", contentUID)
			return
		}
		a.log.Error(authErr, "Transient Hibernaut CR lookup error during restore authorization; leaving pod unlatched to retry", "pod", pod.Name, "contentUID", contentUID)
	}

	// Cross-check restore-from against the owning Hibernaut CR's authorized
	// snapshot IDs before staging or restoring any checkpoint.
	if authErr := a.verifyAuthorizedRestoreSnapshot(ctx, pod, contentUID); authErr != nil {
		handleRestoreAuthErr(authErr)
		return
	}

	snapBucket := a.resolveCommittedSnapshotBucket(ctx, pod, contentUID)
	stopRestoreHeartbeat := a.startPodRestoreHeartbeatLoop(ctx, pod, containerName)
	defer stopRestoreHeartbeat()

	// Acquire the regional restore bandwidth slot BEFORE starting the per-attempt
	// restoreTimeout clock, and never increment restoreAttempts while queued for a slot.
	slotQueueTimeoutSec := parsePositiveIntEnv("HIBERNAUT_RESTORE_QUEUE_TIMEOUT_SECONDS", 1800)
	slotWaitCtx, cancelSlotWait := context.WithTimeout(ctx, time.Duration(slotQueueTimeoutSec)*time.Second)
	releaseSlot, slotErr := a.waitForRestoreSlot(slotWaitCtx, pod, contentUID)
	cancelSlotWait()
	if slotErr != nil {
		if errors.Is(slotErr, errRestorePodTerminatedInQueue) {
			latchRestored = true
			a.log.Info("Pod deleted or terminated while queued for regional restore slot; aborting restore cleanly", "pod", pod.Name, "contentUID", contentUID)
			return
		}
		if isPermanentControllerActionError(slotErr) {
			a.log.Error(slotErr, "Controller rejected restore-slot request; leaving pod unlatched without burning restoreAttempts", "pod", pod.Name, "contentUID", contentUID)
			return
		}
		a.log.Info("Restore slot wait interrupted or timed out before execution started; leaving pod unlatched to retry without burning restoreAttempts",
			"pod", pod.Name, "contentUID", contentUID, "error", slotErr.Error())
		return
	}
	defer releaseSlot()

	// Re-verify snapshot authorization AFTER returning from waitForRestoreSlot so snapshots
	// that expired, became exhausted, or were superseded while queued never start restoring.
	if postSlotAuthErr := a.verifyAuthorizedRestoreSnapshot(ctx, pod, contentUID); postSlotAuthErr != nil {
		releaseSlot()
		handleRestoreAuthErr(postSlotAuthErr)
		return
	}

	start := time.Now()
	restoreBudget := a.computeRestoreDownloadTimeout(ctx, pod, snapBucket, contentUID, containerName)
	restoreCtx, cancelRestore := context.WithTimeout(ctx, restoreBudget)
	defer cancelRestore()

	// Only honor node-operator-configured Restore.SkipCompatCheck; never allow
	// untrusted pod annotations to bypass GPU/driver/kernel compatibility validation.
	skipCompat := a.cfg.Restore.SkipCompatCheck
	autoDedup := a.isAutoDedupEnabled(pod)

	nodeName := a.effectiveNodeName()
	startMsg := fmt.Sprintf("Restoring snapshot %s into pod %s on node %s", contentUID, pod.Name, nodeName)
	a.log.Info("Starting CRIU + CUDA restore", "pod", pod.Name, "contentUID", contentUID, "bucket", snapBucket, "node", nodeName, "restoreBudget", restoreBudget.String())
	statusCtx, cancelStatus := context.WithTimeout(context.WithoutCancel(ctx), 15*time.Second)
	smStart, startErr := a.updateHibernautWithStatus(statusCtx, pod, map[string]interface{}{
		"phase":                   "Restoring",
		"containerName":           containerName,
		"activePod":               pod.Name,
		"activePodUID":            string(pod.UID),
		"currentNode":             nodeName,
		"targetNode":              "",
		"kueueEvicted":            false,
		"activeRestoreSnapshotID": contentUID,
		"activeRestoreStartedAt":  time.Now().UTC().Format(time.RFC3339),
		"message":                 startMsg,
	}, false)
	var smStartPhase string
	if smStart != nil {
		smStartPhase, _, _ = unstructured.NestedString(smStart.Object, "status", "phase")
		smStartPhase = strings.TrimSpace(smStartPhase)
	}
	if startErr != nil || smStartPhase == "Failed" || smStartPhase == "Completed" {
		cancelStatus()
		releaseSlot()
		if smStartPhase == "Failed" || smStartPhase == "Completed" {
			a.log.Info("Aborting restore before persisting WorkloadState because Hibernaut transitioned to terminal phase",
				"pod", pod.Name, "contentUID", contentUID, "phase", smStartPhase)
			if smStartPhase == "Failed" {
				smMsg, _, _ := unstructured.NestedString(smStart.Object, "status", "message")
				handleRestoreAuthErr(&unauthorizedRestoreSnapshotError{
					err: fmt.Errorf("Hibernaut transitioned to terminal phase %s (%s)", smStartPhase, cmp.Or(strings.TrimSpace(smMsg), "terminal state")),
				})
			} else {
				latchRestored = true
			}
			return
		}
		a.log.Error(startErr, "Aborting restore before persisting WorkloadState because Hibernaut status update was rejected",
			"pod", pod.Name, "contentUID", contentUID)
		if isPermanentControllerActionError(startErr) || apierrors.IsForbidden(startErr) {
			handleRestoreAuthErr(&unauthorizedRestoreSnapshotError{
				err: fmt.Errorf("Hibernaut status update rejected before restore start: %w", startErr),
			})
		}
		return
	}
	if smStart != nil {
		lastID, _, _ := unstructured.NestedString(smStart.Object, "status", "lastSnapshotID")
		lastBkt, _, _ := unstructured.NestedString(smStart.Object, "status", "snapshotBucket")
		prevID, _, _ := unstructured.NestedString(smStart.Object, "status", "previousSnapshotID")
		prevBkt, _, _ := unstructured.NestedString(smStart.Object, "status", "previousSnapshotBucket")
		if strings.TrimSpace(lastID) == "" {
			lastID = contentUID
			lastBkt = snapBucket
		}
		a.persistWorkloadState(statusCtx, pod, smStart, containerName, lastID, lastBkt, prevID, prevBkt, "Restoring")
	}
	events.Emit(statusCtx, a.clientset, "hibernaut-agent", nodeName, corev1.EventTypeNormal, events.ReasonRestoreStarted, startMsg,
		a.eventRefsForPod(statusCtx, pod, smStart)...)
	cancelStatus()

	// Fetch and HMAC-verify ~4 KiB manifest.yaml and run host-level compatibility
	// checks BEFORE launching any parallel 64 MiB chunk downloads!
	if a.gcsClient != nil && !skipCompat {
		earlyCompatErr := a.preflightRemoteManifestCompatibilityForPod(restoreCtx, pod, a.clientForPodAndBucket(pod, snapBucket), contentUID, containerName)
		if earlyCompatErr != nil && (isIncompatibleOrStuckRestoreError(earlyCompatErr) || strings.Contains(strings.ToLower(earlyCompatErr.Error()), "hmac")) {
			latchRestored = true
			releaseSlot()
			var earlyCID string
			if getFallbackPolicy(pod) != workload.FallbackColdRestart && a.rt != nil {
				earlyCID, _ = resolvePodContainerID(restoreCtx, a.rt, pod, containerName)
			}
			duration := time.Since(start).Round(time.Millisecond).String()
			a.log.Error(earlyCompatErr, "Preflight remote manifest compatibility gate refused restore before chunk download",
				"pod", pod.Name, "contentUID", contentUID, "duration", duration)
			preemptActive := !isIncompatibleOrStuckRestoreError(earlyCompatErr) && a.isPreemptionOrShutdownActive(ctx)
			a.handleRestoreAttemptFailure(ctx, pod, earlyCID, contentUID, containerName, duration, earlyCompatErr, false, preemptActive, !preemptActive)
			return
		}
	}

	// Overlap container ID resolution with GCS snapshot download (or join in-flight PodPending pre-stage).
	type dlResult struct {
		stats      gcsstore.TransferStats
		usedBucket string
		joined     bool
		err        error
	}
	var dlCh chan dlResult
	if a.gcsClient != nil {
		dlCh = make(chan dlResult, 1)
		go func() {
			stats, usedBkt, joined, dlErr := a.downloadSnapshotShared(restoreCtx, pod, snapBucket, contentUID, containerName)
			dlCh <- dlResult{stats: stats, usedBucket: usedBkt, joined: joined, err: dlErr}
		}()
	}

	pollTimeout := restoreContainerPollTimeout
	if pollTimeout <= 0 {
		pollTimeout = 45 * time.Second
	}
	pollInterval := restoreContainerPollInterval
	if pollInterval <= 0 {
		pollInterval = 250 * time.Millisecond
	}
	pollStart := time.Now()
	pollDeadline := pollStart.Add(pollTimeout)
	extendedForInit := false
	var containerID string
	if a.rt != nil {
		for {
			id, err := resolvePodContainerID(restoreCtx, a.rt, pod, containerName)
			if err == nil && id != "" {
				containerID = id
				break
			}
			if time.Now().After(pollDeadline) {
				if !extendedForInit && a.clientset != nil && restoreCtx.Err() == nil {
					if livePod, gErr := a.clientset.CoreV1().Pods(pod.Namespace).Get(restoreCtx, pod.Name, metav1.GetOptions{}); gErr == nil && podInitContainersStillRunning(livePod) {
						extendedForInit = true
						pollDeadline = time.Now().Add(pollTimeout)
					} else {
						break
					}
				} else {
					break
				}
			}
			if sleepAgentWithContext(restoreCtx, pollInterval) != nil {
				break
			}
		}
	}
	if containerID == "" {
		a.log.Error(nil, "Timed out waiting for container ID during restore; leaving pod unlatched to retry", "pod", pod.Name, "pollTimeout", pollTimeout.String())
		a.cancelSharedDownload(contentUID, containerName)
		if dlCh != nil {
			res := <-dlCh
			if res.err != nil && a.gcsClient != nil && a.cfg != nil {
				gcsstore.CleanupSnapshotArtifactRoot(a.cfg.Storage.BasePath, a.gcsClient.EphemeralStagingBasePath, contentUID)
			}
		}
		releaseSlot()
		a.clearActiveRestoreLease(ctx, pod)
		return
	}

	latchRestored = true
	// Clean up staged tmpfs artifacts asynchronously once this terminal restore attempt completes.
	defer a.cleanupLocalSnapshotAsync(contentUID, containerName)
	a.logRestoreNodeBringUpTimeline(restoreCtx, pod, containerName, contentUID, time.Now())

	req := executor.RestoreRequest{
		ContentUID:               contentUID,
		BasePath:                 a.cfg.Storage.BasePath,
		ContainerID:              containerID,
		StartedAt:                start,
		PodName:                  pod.Name,
		PodNamespace:             pod.Namespace,
		TargetPodIP:              pod.Status.PodIP,
		ArtifactContainerName:    containerName,
		DestinationContainerName: containerName,
		PodEmptyDirMounts:        podEmptyDirMountSpecs(pod, containerName),
		SkipCompatCheck:          skipCompat,
		WithoutProxy:             false,
		AutoDedup:                autoDedup,
		Clientset:                a.clientset,
		BeforeCUDARestore: func(hookCtx context.Context) func() {
			return a.ensureNVMLPauseManager().PauseForPhase(hookCtx, "restore", pod)
		},
	}

	var gotDlRes bool
	var dlRes dlResult
	if dlCh != nil && !skipCompat {
		select {
		case dlRes = <-dlCh:
			gotDlRes = true
		default:
			manifestClient := a.clientForPodAndBucket(pod, snapBucket)
			manifestBytes, mErr := manifestClient.DownloadManifestBytes(restoreCtx, contentUID, containerName)
			if mErr != nil && manifestClient.Bucket != a.gcsClient.Bucket {
				manifestBytes, mErr = a.clientForPodAndBucket(pod, a.gcsClient.Bucket).DownloadManifestBytes(restoreCtx, contentUID, containerName)
			}
			if mErr == nil && len(manifestBytes) > 0 {
				if parsedManifest, pErr := types.ParseManifest(manifestBytes); pErr == nil {
					earlyErr := a.verifyManifestCompatibility(restoreCtx, pod, parsedManifest, skipCompat)
					if earlyErr == nil && a.rt != nil {
						earlyErr = executor.PreflightManifestCompatibility(restoreCtx, a.rt, a.log.WithValues("pod", pod.Name, "contentUID", contentUID), req, parsedManifest)
					}
					if earlyErr != nil {
						a.cancelSharedDownload(contentUID, containerName)
						<-dlCh
						releaseSlot()
						duration := time.Since(start).Round(time.Millisecond).String()
						a.log.Error(earlyErr, "Early manifest compatibility gate refused restore and aborted in-flight GCS download (Step 2c)", "pod", pod.Name, "contentUID", contentUID)
						preemptActive := !isIncompatibleOrStuckRestoreError(earlyErr) && a.isPreemptionOrShutdownActive(ctx)
						a.handleRestoreAttemptFailure(ctx, pod, containerID, contentUID, containerName, duration, earlyErr, false, preemptActive, !preemptActive)
						return
					}
				}
			}
		}
	}

	usedBucket := snapBucket
	downloadSummary := ""
	var restoreDownloadedBytes int64
	if dlCh != nil {
		if !gotDlRes {
			dlRes = <-dlCh
		}
		releaseSlot()
		if dlRes.err != nil {
			duration := time.Since(start).Round(time.Millisecond).String()
			a.log.Error(dlRes.err, "Parallel GCS download failed", "pod", pod.Name, "contentUID", contentUID)
			preemptActive := a.isPreemptionOrShutdownActive(ctx)
			a.handleRestoreAttemptFailure(ctx, pod, containerID, contentUID, containerName, duration, fmt.Errorf("%s download failed: %w", storageLabelForClient(a.gcsClient), dlRes.err), false, preemptActive, !preemptActive)
			return
		}
		if dlRes.usedBucket != "" {
			usedBucket = dlRes.usedBucket
		}
		stats := dlRes.stats
		prestageHit := false
		if stats.TotalBytes == 0 {
			if preInfo, ok := a.popPrestagedInfo(contentUID, containerName); ok {
				stats = preInfo.stats
				if preInfo.usedBucket != "" {
					usedBucket = preInfo.usedBucket
				}
				prestageHit = true
			}
		}
		restoreDownloadedBytes = stats.TotalBytes
		if stats.Duration > 0 {
			metrics.Default().ObservePhaseDuration("restore", "gcs_download", stats.Duration.Seconds())
		}
		storageLabel := "GCS"
		storageScheme := "gs"
		if a.gcsClient != nil && a.gcsClient.IsS3() {
			storageLabel = "S3"
			storageScheme = "s3"
		}
		if stats.TotalBytes > 0 {
			mb := float64(stats.TotalBytes) / (1024.0 * 1024.0)
			modeLabel := storageLabel + " parallel download"
			if prestageHit || dlRes.joined {
				modeLabel = storageLabel + " pre-staged download"
			}
			if usedBucket != "" {
				downloadSummary = fmt.Sprintf(" [%s: %.1f MiB across %d chunks in %s (%.1f MiB/s) from %s://%s]",
					modeLabel, mb, stats.TotalChunks, stats.Duration.Round(time.Millisecond), stats.ThroughputMBps, storageScheme, usedBucket)
			} else {
				downloadSummary = fmt.Sprintf(" [%s: %.1f MiB across %d chunks in %s (%.1f MiB/s)]",
					modeLabel, mb, stats.TotalChunks, stats.Duration.Round(time.Millisecond), stats.ThroughputMBps)
			}
		} else if usedBucket != "" {
			downloadSummary = fmt.Sprintf(" [%s staged/live-tailed locally from %s://%s]", storageLabel, storageScheme, usedBucket)
		}
	} else {
		releaseSlot()
	}

	if compatErr := a.verifyRestoreCompatibility(restoreCtx, pod, contentUID, containerName, skipCompat); compatErr != nil {
		duration := time.Since(start).Round(time.Millisecond).String()
		a.log.Error(compatErr, "Compatibility gate refused restore", "pod", pod.Name, "contentUID", contentUID)
		preemptActive := !isIncompatibleOrStuckRestoreError(compatErr) && a.isPreemptionOrShutdownActive(ctx)
		a.handleRestoreAttemptFailure(ctx, pod, containerID, contentUID, containerName, duration, compatErr, false, preemptActive, !preemptActive)
		return
	}

	_ = gcsstore.InvalidateStagedMarker(a.cfg.Storage.BasePath, contentUID, containerName)

	var elevatedRestoreMemcg []memcgElevationEntry
	var cleanupRestoreMemcgOnce sync.Once
	cleanupRestoreMemcg := func() {
		cleanupRestoreMemcgOnce.Do(func() {
			a.reclaimAndRestoreElevatedMemcg(pod, elevatedRestoreMemcg)
		})
	}
	if a.shouldRelaxMemcgOnEvacuate(pod) {
		elevatedRestoreMemcg = a.elevateMemcgForRestore(restoreCtx, pod, containerID, contentUID, containerName, restoreDownloadedBytes)
		defer cleanupRestoreMemcg()
	}

	res, err := restoreExecutorFn(restoreCtx, a.rt, a.log.WithValues("pod", pod.Name, "contentUID", contentUID), req, a.mounter)
	recordRestorePhaseMetrics(res.Phases)
	duration := time.Since(start).Round(time.Millisecond).String()
	if err != nil {
		if executor.IsPostCRIUSecurityFailure(err) {
			_ = a.enforcePostCRIUCgroupKillBackstop(restoreCtx, pod, containerID, err)
		}
		cleanupRestoreMemcg()
		stopRestoreHeartbeat()
		a.log.Error(err, "Restore failed", "pod", pod.Name, "duration", duration)
		preemptActive := !isIncompatibleOrStuckRestoreError(err) && a.isPreemptionOrShutdownActive(ctx)
		a.handleRestoreAttemptFailure(ctx, pod, containerID, contentUID, containerName, duration, fmt.Errorf("restore failed after %s: %w", duration, err), false, preemptActive, !preemptActive)
		return
	}
	cleanupRestoreMemcg()
	stopRestoreHeartbeat()

	podInfoJSON := fmt.Sprintf(`{"pod":%q,"node":%q,"restored_from":%q,"restore_duration":%q,"restored_at_unix":%d}`+"\n",
		pod.Name, a.cfg.NodeName, contentUID, duration, time.Now().Unix())
	_ = writeControlSentinelFn(res.PlaceholderHostPID, "pod-info.json", []byte(podInfoJSON))

	contents := podcontract.FormatRestoreComplete(podcontract.RestoreComplete{PID: res.RestoredPID})
	if err := writeControlSentinelFn(res.PlaceholderHostPID, podcontract.RestoreCompleteFile, contents); err != nil {
		a.log.Error(err, "Failed to write restore-complete sentinel", "pod", pod.Name)
		preemptActive := a.isPreemptionOrShutdownActive(ctx)
		a.handleRestoreAttemptFailure(ctx, pod, containerID, contentUID, containerName, duration, fmt.Errorf("write restore-complete sentinel: %w", err), false, preemptActive, !preemptActive)
		return
	}

	a.log.Info("Restore succeeded", "pod", pod.Name, "restoredPID", res.RestoredPID, "duration", duration)
	a.mu.Lock()
	a.resumedAt[uid] = time.Now()
	a.mu.Unlock()
	a.recordRestoredContainerIdentity(pod, containerID)

	doneCtx, cancelDone := context.WithTimeout(context.WithoutCancel(ctx), 15*time.Second)
	defer cancelDone()
	a.markPodRestoreDone(doneCtx, pod, contentUID)

	curLastID, _, curPrevID, curPrevBkt, _ := a.getCommittedAndPreviousSnapshotInfo(doneCtx, pod)
	resumedMsg := fmt.Sprintf("Resumed from snapshot %s on node %s in %s (PID %d)%s", contentUID, nodeName, duration, res.RestoredPID, downloadSummary)
	metrics.Default().ObserveRestore(time.Since(start).Seconds())
	statusUpdate := map[string]interface{}{
		"phase":                   "Resumed",
		"containerName":           containerName,
		"activePod":               pod.Name,
		"activePodUID":            string(pod.UID),
		"currentNode":             nodeName,
		"targetNode":              "",
		"preemptedNode":           "",
		"kueueEvicted":            false,
		"restoreAttempts":         int64(0),
		"restoreInterruptions":    int64(0),
		"restoreTargetSnapshotID": "",
		"exhaustedSnapshotID":     "",
		"activeRestoreSnapshotID": "",
		"activeRestoreStartedAt":  "",
		"lastRestoreDuration":     duration,
		"message":                 resumedMsg,
	}
	var curSM *unstructured.Unstructured
	if target, ok := resolvePodMigrationTarget(pod); ok && target.HibernautName != "" && a.dynClient != nil {
		if fetched, gErr := a.dynClient.Resource(hibernautGVR).Namespace(pod.Namespace).Get(doneCtx, target.HibernautName, metav1.GetOptions{}); gErr == nil && fetched != nil {
			curSM = fetched
		}
	}
	var smForState *unstructured.Unstructured
	if curSM != nil {
		smForState = curSM.DeepCopy()
		_ = unstructured.SetNestedField(smForState.Object, "", "status", "activeRestoreSnapshotID")
		_ = unstructured.SetNestedField(smForState.Object, "", "status", "activeRestoreStartedAt")
	}
	statePrevID := curPrevID
	statePrevBkt := curPrevBkt
	if curPrevID != "" && contentUID == curPrevID {
		prevCreatedAt := ""
		if curSM != nil {
			prevCreatedAt, _, _ = unstructured.NestedString(curSM.Object, "status", "previousSnapshotCreatedAt")
			prevCreatedAt = strings.TrimSpace(prevCreatedAt)
		}
		statusUpdate["lastSnapshotID"] = contentUID
		statusUpdate["lastSnapshotCreatedAt"] = prevCreatedAt
		statusUpdate["previousSnapshotID"] = ""
		statusUpdate["previousSnapshotBucket"] = ""
		statusUpdate["previousSnapshotCreatedAt"] = ""
		if smForState != nil {
			_ = unstructured.SetNestedField(smForState.Object, contentUID, "status", "lastSnapshotID")
			_ = unstructured.SetNestedField(smForState.Object, prevCreatedAt, "status", "lastSnapshotCreatedAt")
			_ = unstructured.SetNestedField(smForState.Object, "", "status", "previousSnapshotID")
			_ = unstructured.SetNestedField(smForState.Object, "", "status", "previousSnapshotBucket")
			_ = unstructured.SetNestedField(smForState.Object, "", "status", "previousSnapshotCreatedAt")
		}
		statePrevID = ""
		statePrevBkt = ""
	} else if curLastID == "" && contentUID != "" {
		statusUpdate["lastSnapshotID"] = contentUID
	}
	if usedBucket != "" {
		statusUpdate["snapshotBucket"] = usedBucket
	}
	// Persist Resumed WorkloadState BEFORE publishing phase="Resumed" on the Hibernaut CR
	// so controller post-resume pruning (maxFallbackSnapshots=0) cannot race ahead and get
	// its cleared state.json overwritten by a late agent persistWorkloadState write.
	a.persistWorkloadState(doneCtx, pod, smForState, containerName, contentUID, usedBucket, statePrevID, statePrevBkt, "Resumed")
	sm := a.updateHibernaut(doneCtx, pod, statusUpdate, false)
	events.Emit(doneCtx, a.clientset, "hibernaut-agent", nodeName, corev1.EventTypeNormal, events.ReasonRestoreSucceeded, resumedMsg,
		a.eventRefsForPod(doneCtx, pod, sm)...)
}

type restoredContainerIdentity struct {
	ContainerID  string
	RestartCount int32
	LastTermCID  string
}

var clearRestoreDoneRetryDelay = 150 * time.Millisecond

func (a *HibernautAgent) recordRestoredContainerIdentity(pod *corev1.Pod, explicitCID string) {
	if a == nil || pod == nil {
		return
	}
	uid := strings.TrimSpace(string(pod.UID))
	if uid == "" {
		return
	}
	rc, cid, lastCID, ok := workload.ParseRestoredContainerIdentity(workload.FormatRestoredContainerIdentity(pod, explicitCID))
	if !ok {
		return
	}
	id := restoredContainerIdentity{
		ContainerID:  cid,
		RestartCount: rc,
		LastTermCID:  lastCID,
	}
	a.mu.Lock()
	if a.restoredContainers == nil {
		a.restoredContainers = make(map[string]restoredContainerIdentity)
	}
	if len(a.restoredContainers) >= 4096 {
		clear(a.restoredContainers)
	}
	a.restoredContainers[uid] = id
	a.mu.Unlock()
}

func (a *HibernautAgent) getRestoredContainerIdentity(uid string) *restoredContainerIdentity {
	if a == nil {
		return nil
	}
	uid = strings.TrimSpace(uid)
	if uid == "" {
		return nil
	}
	a.mu.Lock()
	defer a.mu.Unlock()
	if a.restoredContainers == nil {
		return nil
	}
	id, ok := a.restoredContainers[uid]
	if !ok {
		return nil
	}
	cp := id
	return &cp
}

func (a *HibernautAgent) ensureRestoredContainerIdentityFromLivePod(ctx context.Context, pod *corev1.Pod, containerName string) bool {
	if a == nil || pod == nil {
		return false
	}
	uid := strings.TrimSpace(string(pod.UID))
	if uid == "" || strings.TrimSpace(pod.Annotations[workload.AnnotationRestoredContainer]) != "" || a.getRestoredContainerIdentity(uid) != nil {
		return false
	}
	var liveCID string
	var targetCS *corev1.ContainerStatus
	targetName := workload.RestoredTargetContainerName(pod)
	for i := range pod.Status.ContainerStatuses {
		cs := &pod.Status.ContainerStatuses[i]
		if targetName == "" || cs.Name == targetName {
			targetCS = cs
			if cs.State.Running != nil && strings.TrimSpace(cs.ContainerID) != "" {
				liveCID = strings.TrimSpace(cs.ContainerID)
			}
			break
		}
	}
	// Only fall back to runtime CRI lookup when kubelet does not already report
	// the target container as Terminated or Waiting (for example CrashLoopBackOff),
	// so a genuine post-restore crash is never masked as the healthy restored container.
	canQueryRuntime := targetCS == nil || (targetCS.State.Terminated == nil && targetCS.State.Waiting == nil)
	if liveCID == "" && canQueryRuntime && a.rt != nil {
		if cid, rErr := resolvePodContainerID(ctx, a.rt, pod, cmp.Or(targetName, containerName)); rErr == nil && strings.TrimSpace(cid) != "" {
			liveCID = strings.TrimSpace(cid)
		}
	}
	if liveCID != "" {
		a.recordRestoredContainerIdentity(pod, liveCID)
		return true
	}
	return false
}

func (a *HibernautAgent) markPendingClearRestoreDone(podUID, exitKey string) {
	if a == nil || podUID == "" {
		return
	}
	a.mu.Lock()
	if a.pendingClearRestoreDone == nil {
		a.pendingClearRestoreDone = make(map[string]bool)
	}
	if len(a.pendingClearRestoreDone) >= 4096 {
		clear(a.pendingClearRestoreDone)
	}
	a.pendingClearRestoreDone[podUID] = true
	if exitKey != "" {
		delete(a.exitedRestoredPods, exitKey)
	}
	a.mu.Unlock()
}

func (a *HibernautAgent) isPendingClearRestoreDone(podUID string) bool {
	if a == nil || podUID == "" {
		return false
	}
	a.mu.Lock()
	defer a.mu.Unlock()
	return a.pendingClearRestoreDone != nil && a.pendingClearRestoreDone[podUID]
}

func (a *HibernautAgent) clearPendingClearRestoreDoneKey(podUID string) {
	if a == nil || podUID == "" {
		return
	}
	a.mu.Lock()
	delete(a.pendingClearRestoreDone, podUID)
	a.mu.Unlock()
}

func (a *HibernautAgent) hasRestoredContainerExited(pod *corev1.Pod, verifiedRestored bool) (bool, int32, string) {
	var id *restoredContainerIdentity
	if a != nil && pod != nil {
		id = a.getRestoredContainerIdentity(string(pod.UID))
	}
	return hasRestoredContainerExitedWithIdentity(pod, verifiedRestored, id)
}

func hasRestoredContainerExitedInPlace(pod *corev1.Pod) (bool, int32, string) {
	return hasRestoredContainerExitedInPlaceOrVerified(pod, pod != nil && pod.Annotations[annRestoreDone] == "true")
}

func hasRestoredContainerExitedInPlaceOrVerified(pod *corev1.Pod, verifiedRestored bool) (bool, int32, string) {
	return hasRestoredContainerExitedWithIdentity(pod, verifiedRestored, nil)
}

func hasRestoredContainerExitedWithIdentity(pod *corev1.Pod, verifiedRestored bool, inMemID *restoredContainerIdentity) (bool, int32, string) {
	if pod == nil || pod.Annotations[annRestoreFrom] == "" || !verifiedRestored || pod.Annotations["hibernaut.gke.io/cold-restarted"] == "true" {
		return false, 0, ""
	}
	targetName := workload.RestoredTargetContainerName(pod)
	var targetCS *corev1.ContainerStatus
	for i := range pod.Status.ContainerStatuses {
		cs := &pod.Status.ContainerStatuses[i]
		if targetName == "" || cs.Name == targetName {
			targetCS = cs
			break
		}
	}
	if targetCS == nil {
		return false, 0, ""
	}

	var id restoredContainerIdentity
	id.RestartCount = -1
	hasIdentity := false
	if inMemID != nil && (inMemID.ContainerID != "" || inMemID.RestartCount >= 0 || inMemID.LastTermCID != "") {
		id = *inMemID
		hasIdentity = true
	} else if pod.Annotations != nil {
		if rc, cid, lastCID, ok := workload.ParseRestoredContainerIdentity(pod.Annotations[workload.AnnotationRestoredContainer]); ok {
			id = restoredContainerIdentity{
				ContainerID:  cid,
				RestartCount: rc,
				LastTermCID:  lastCID,
			}
			hasIdentity = true
		}
	}

	if targetCS.State.Terminated != nil {
		if targetCS.State.Terminated.ExitCode == 0 {
			return false, 0, ""
		}
		if hasIdentity {
			if termCID := workload.StripContainerIDScheme(targetCS.State.Terminated.ContainerID); termCID != "" {
				if id.ContainerID != "" && termCID == id.ContainerID {
					return true, targetCS.State.Terminated.ExitCode, cmp.Or(targetCS.State.Terminated.Reason, "Terminated")
				}
				if id.LastTermCID != "" && termCID == id.LastTermCID {
					return false, 0, ""
				}
				if id.ContainerID != "" && termCID != id.ContainerID && id.RestartCount >= 0 && targetCS.RestartCount <= id.RestartCount {
					return false, 0, ""
				}
			}
		}
		return true, targetCS.State.Terminated.ExitCode, cmp.Or(targetCS.State.Terminated.Reason, "Terminated")
	}

	if targetCS.RestartCount > 0 {
		curCID := workload.StripContainerIDScheme(targetCS.ContainerID)
		var lastTermCID string
		if targetCS.LastTerminationState.Terminated != nil {
			lastTermCID = workload.StripContainerIDScheme(targetCS.LastTerminationState.Terminated.ContainerID)
		}
		if hasIdentity {
			exited := false
			switch {
			case id.ContainerID != "" && lastTermCID != "" && lastTermCID == id.ContainerID:
				exited = true
			case id.ContainerID != "" && curCID != "" && curCID == id.ContainerID:
				exited = false
			case id.ContainerID != "" && curCID != "" && curCID != id.ContainerID:
				exited = id.LastTermCID == "" || curCID != id.LastTermCID
			case id.RestartCount >= 0 && targetCS.RestartCount > id.RestartCount:
				exited = true
			case id.LastTermCID != "" && lastTermCID != "" && lastTermCID == id.LastTermCID && (id.RestartCount < 0 || targetCS.RestartCount <= id.RestartCount):
				exited = false
			case id.RestartCount >= 0 && targetCS.RestartCount <= id.RestartCount:
				exited = false
			default:
				exited = true
			}
			if !exited {
				return false, 0, ""
			}
		} else {
			// Legacy fallback when neither in-memory identity nor AnnotationRestoredContainer
			// is populated (for example older Pods restored before this field existed): ignore
			// a much older prior LastTerminationState (>10s before restored-at) while never
			// dropping same-second crashes or small cross-node clock skew.
			var restoredAtTS time.Time
			hasRestoredAt := false
			if pod.Annotations != nil {
				restoredAtTS, hasRestoredAt = parseTimestampRFC3339Any(pod.Annotations[workload.AnnotationRestoredAt])
			}
			if targetCS.State.Waiting == nil && hasRestoredAt &&
				targetCS.LastTerminationState.Terminated != nil &&
				!targetCS.LastTerminationState.Terminated.FinishedAt.IsZero() &&
				restoredAtTS.Truncate(time.Second).After(targetCS.LastTerminationState.Terminated.FinishedAt.Time.Add(10*time.Second)) {
				return false, 0, ""
			}
		}

		var code int32 = int32(podcontract.RestoreNotRepeatableExitCode)
		reason := "RestoreNotRepeatable"
		if targetCS.LastTerminationState.Terminated != nil {
			if targetCS.LastTerminationState.Terminated.ExitCode != 0 {
				code = targetCS.LastTerminationState.Terminated.ExitCode
			}
			if targetCS.LastTerminationState.Terminated.Reason != "" {
				reason = targetCS.LastTerminationState.Terminated.Reason
			}
		} else if targetCS.State.Waiting != nil && targetCS.State.Waiting.Reason != "" {
			reason = targetCS.State.Waiting.Reason
		}
		return true, code, reason
	}
	return false, 0, ""
}

func restoredPodExitKey(pod *corev1.Pod) string {
	if pod == nil {
		return ""
	}
	uid := strings.TrimSpace(string(pod.UID))
	targetName := workload.RestoredTargetContainerName(pod)
	for i := range pod.Status.ContainerStatuses {
		cs := &pod.Status.ContainerStatuses[i]
		if targetName != "" && cs.Name != targetName {
			continue
		}
		if cs.State.Terminated != nil && cs.State.Terminated.ExitCode != 0 {
			cid := cmp.Or(
				strings.TrimSpace(cs.State.Terminated.ContainerID),
				strings.TrimSpace(cs.ContainerID),
				fmt.Sprintf("term-rc-%d", cs.RestartCount),
			)
			return uid + "|" + cid
		}
		if cs.RestartCount > 0 {
			var lastCID string
			if cs.LastTerminationState.Terminated != nil {
				lastCID = strings.TrimSpace(cs.LastTerminationState.Terminated.ContainerID)
			}
			cid := cmp.Or(lastCID, fmt.Sprintf("restart-%d", cs.RestartCount))
			return uid + "|" + cid
		}
		break
	}
	return uid
}

func (a *HibernautAgent) clearPodRestoreDoneForRetry(ctx context.Context, pod *corev1.Pod, containerID, containerName string) error {
	if a == nil || pod == nil {
		return nil
	}
	a.clearPodControlSentinelsBestEffort(ctx, pod, containerID, containerName, true)
	uid := string(pod.UID)

	baseDelay := clearRestoreDoneRetryDelay
	if baseDelay <= 0 {
		baseDelay = 150 * time.Millisecond
	}
	var lastErr error
	if a.useControllerProxy() {
		for attempt := 0; attempt < 4; attempt++ {
			if attempt > 0 {
				delay := baseDelay * time.Duration(1<<(attempt-1))
				if delay > 600*time.Millisecond {
					delay = 600 * time.Millisecond
				}
				if sErr := sleepAgentWithContext(ctx, delay); sErr != nil {
					if lastErr != nil {
						return lastErr
					}
					return sErr
				}
			}
			_, err := a.callControllerAgentAction(ctx, internalauth.AgentActionRequest{
				Action:         internalauth.ActionClearPodRestoreDone,
				PodNamespace:   pod.Namespace,
				PodName:        pod.Name,
				ExpectedPodUID: uid,
			})
			if err == nil {
				lastErr = nil
				break
			}
			lastErr = err
			if isPermanentControllerActionError(err) {
				break
			}
		}
		if lastErr != nil {
			a.log.Error(lastErr, "Controller proxy clearPodRestoreDoneForRetry failed after retries", "pod", pod.Name)
			return lastErr
		}
	} else if a.clientset != nil && strings.TrimSpace(pod.Name) != "" {
		patchPayload := map[string]interface{}{
			"metadata": map[string]interface{}{
				"annotations": map[string]interface{}{
					annRestoreDone:                       nil,
					workload.AnnotationRestoredAt:        nil,
					workload.AnnotationRestoredContainer: nil,
				},
			},
		}
		patchBytes, err := json.Marshal(patchPayload)
		if err != nil {
			return err
		}
		for attempt := 0; attempt < 4; attempt++ {
			if attempt > 0 {
				delay := baseDelay * time.Duration(1<<(attempt-1))
				if delay > 600*time.Millisecond {
					delay = 600 * time.Millisecond
				}
				if sErr := sleepAgentWithContext(ctx, delay); sErr != nil {
					if lastErr != nil {
						return lastErr
					}
					return sErr
				}
			}
			_, pErr := a.clientset.CoreV1().Pods(pod.Namespace).Patch(ctx, pod.Name, k8stypes.MergePatchType, patchBytes, metav1.PatchOptions{})
			if pErr == nil || apierrors.IsNotFound(pErr) {
				lastErr = nil
				break
			}
			lastErr = pErr
		}
		if lastErr != nil {
			a.log.Error(lastErr, "Direct pod patch clearPodRestoreDoneForRetry failed after retries", "pod", pod.Name)
			return lastErr
		}
	}

	a.mu.Lock()
	delete(a.restoredPods, uid)
	delete(a.resumedAt, uid)
	delete(a.restoredContainers, uid)
	delete(a.lastRestoreDoneRetry, uid)
	if a.pendingClearRestoreDone != nil && uid != "" {
		delete(a.pendingClearRestoreDone, uid)
	}
	if a.activeRestores != nil && a.activeRestores[uid] {
		if a.unlatchRestorePods == nil {
			a.unlatchRestorePods = make(map[string]bool)
		}
		a.unlatchRestorePods[uid] = true
	}
	a.mu.Unlock()

	if pod.Annotations != nil {
		delete(pod.Annotations, annRestoreDone)
		delete(pod.Annotations, workload.AnnotationRestoredAt)
		delete(pod.Annotations, workload.AnnotationRestoredContainer)
	}
	return nil
}

func snapshotExitCounterPrefix(pod *corev1.Pod) string {
	if pod == nil {
		return ""
	}
	ns := cmp.Or(strings.TrimSpace(pod.Namespace), "default")
	if target, ok := resolvePodMigrationTarget(pod); ok && strings.TrimSpace(target.HibernautName) != "" {
		return ns + "/" + strings.TrimSpace(target.HibernautName) + "/"
	}
	return ns + "/" + strings.TrimSpace(pod.Name) + "/"
}

func (a *HibernautAgent) recordSnapshotExitCount(pod *corev1.Pod, snapshotID string) int {
	if a == nil || pod == nil || strings.TrimSpace(snapshotID) == "" {
		return 0
	}
	key := snapshotExitCounterPrefix(pod) + strings.TrimSpace(snapshotID)
	a.mu.Lock()
	defer a.mu.Unlock()
	if a.snapshotExitCounts == nil {
		a.snapshotExitCounts = make(map[string]int64)
	}
	if len(a.snapshotExitCounts) > 1024 {
		clear(a.snapshotExitCounts)
	}
	a.snapshotExitCounts[key]++
	return int(a.snapshotExitCounts[key])
}

func (a *HibernautAgent) clearSnapshotExitCountsForPod(pod *corev1.Pod) {
	if a == nil || pod == nil {
		return
	}
	prefix := snapshotExitCounterPrefix(pod)
	if prefix == "" {
		return
	}
	a.mu.Lock()
	defer a.mu.Unlock()
	for k := range a.snapshotExitCounts {
		if strings.HasPrefix(k, prefix) {
			delete(a.snapshotExitCounts, k)
		}
	}
}

func parseTimestampRFC3339Any(raw string) (time.Time, bool) {
	s := strings.TrimSpace(raw)
	if s == "" {
		return time.Time{}, false
	}
	if ts, err := time.Parse(time.RFC3339Nano, s); err == nil && !ts.IsZero() {
		return ts, true
	}
	if ts, err := time.Parse(time.RFC3339, s); err == nil && !ts.IsZero() {
		return ts, true
	}
	return time.Time{}, false
}

// resolvePodRestoredAt resolves when a warm-restored Pod resumed execution, consulting
// in-memory state first, then durable pod.Annotations[workload.AnnotationRestoredAt]
// (RFC3339Nano) across agent restarts, then PodReady Condition.LastTransitionTime,
// then Hibernaut status.lastTransitionTime, and finally pod.CreationTimestamp.
func (a *HibernautAgent) resolvePodRestoredAt(ctx context.Context, pod *corev1.Pod, sm *unstructured.Unstructured) time.Time {
	if pod == nil {
		return time.Time{}
	}
	uid := string(pod.UID)
	if a != nil && uid != "" {
		a.mu.Lock()
		ts := a.resumedAt[uid]
		a.mu.Unlock()
		if !ts.IsZero() {
			return ts
		}
	}
	if pod.Annotations != nil {
		if ts, ok := parseTimestampRFC3339Any(pod.Annotations[workload.AnnotationRestoredAt]); ok {
			return ts
		}
	}
	for _, cond := range pod.Status.Conditions {
		if cond.Type == corev1.PodReady && !cond.LastTransitionTime.IsZero() {
			return cond.LastTransitionTime.Time
		}
	}
	if sm == nil && a != nil && a.dynClient != nil {
		if target, ok := resolvePodMigrationTarget(pod); ok && target.HibernautName != "" {
			if fetched, err := a.dynClient.Resource(hibernautGVR).Namespace(pod.Namespace).Get(ctx, target.HibernautName, metav1.GetOptions{}); err == nil {
				sm = fetched
			}
		}
	}
	if sm != nil {
		if ltt, _, _ := unstructured.NestedString(sm.Object, "status", "lastTransitionTime"); ltt != "" {
			if ts, ok := parseTimestampRFC3339Any(ltt); ok {
				return ts
			}
		}
	}
	if !pod.CreationTimestamp.IsZero() {
		return pod.CreationTimestamp.Time
	}
	return time.Time{}
}

func (a *HibernautAgent) handleRestoredPodContainerExit(ctx context.Context, pod *corev1.Pod, restoreID string, exitCode int32, exitReason string, preempted bool) {
	uid := string(pod.UID)
	exitKey := restoredPodExitKey(pod)
	a.mu.Lock()
	if a.exitedRestoredPods == nil {
		a.exitedRestoredPods = make(map[string]bool)
	}
	if len(a.exitedRestoredPods) >= 4096 {
		clear(a.exitedRestoredPods)
	}
	if a.exitedRestoredPods[exitKey] || a.activeCaptures[uid] != nil || a.capturedPods[uid] {
		a.mu.Unlock()
		return
	}
	a.exitedRestoredPods[exitKey] = true
	a.mu.Unlock()

	var sm *unstructured.Unstructured
	if target, ok := resolvePodMigrationTarget(pod); ok && target.HibernautName != "" && a.dynClient != nil {
		sm, _ = a.dynClient.Resource(hibernautGVR).Namespace(pod.Namespace).Get(ctx, target.HibernautName, metav1.GetOptions{})
	}
	containerName := "trainer"
	if len(pod.Spec.Containers) > 0 && pod.Spec.Containers[0].Name != "" {
		containerName = pod.Spec.Containers[0].Name
	}
	if sm != nil {
		smPhase, _, _ := unstructured.NestedString(sm.Object, "status", "phase")
		smPhase = strings.TrimSpace(smPhase)
		smActivePod, _, _ := unstructured.NestedString(sm.Object, "status", "activePod")
		smActivePodUID, _, _ := unstructured.NestedString(sm.Object, "status", "activePodUID")
		smActivePod = strings.TrimSpace(smActivePod)
		smActivePodUID = strings.TrimSpace(smActivePodUID)
		otherPodOwns := (smActivePodUID != "" && smActivePodUID != string(pod.UID)) ||
			(smActivePod != "" && smActivePod != pod.Name)
		switch smPhase {
		case "Failed", "Completed", "Running (ColdRestart)":
			a.clearPendingClearRestoreDoneKey(uid)
			if smPhase == "Failed" && isControllerlessKindPod(pod) {
				smMsg, _, _ := unstructured.NestedString(sm.Object, "status", "message")
				a.clearPodControlSentinelsBestEffort(ctx, pod, "", containerName, false)
				a.writeRestoreFailedSentinelBestEffort(ctx, pod, "", containerName, cmp.Or(strings.TrimSpace(smMsg), "Hibernaut is in terminal Failed phase"))
			}
			return
		case "Running", "Resumed":
			if otherPodOwns {
				a.clearPendingClearRestoreDoneKey(uid)
				a.log.Info("Skipping handleRestoredPodContainerExit because another Pod already owns active Hibernaut phase",
					"pod", pod.Name, "phase", smPhase, "activePod", smActivePod, "activePodUID", smActivePodUID)
				return
			}
		case "Migrating (ColdRestart)":
			if isControllerlessKindPod(pod) {
				isEntrypointOnly := pod.Annotations[annEntrypointContainer] == "true"
				if !isEntrypointOnly && pod.Spec.RestartPolicy != corev1.RestartPolicyNever {
					if !preempted && !a.isPreemptionOrShutdownActive(ctx) {
						retryCtx, cancelRetry := context.WithTimeout(context.WithoutCancel(ctx), 30*time.Second)
						clearErr := a.clearPodRestoreDoneForRetry(retryCtx, pod, "", containerName)
						cancelRetry()
						if clearErr != nil {
							a.log.Error(clearErr, "Retrying clearPodRestoreDoneForRetry while Hibernaut is already in Migrating (ColdRestart) failed; rolling back exit latch", "pod", pod.Name)
							a.markPendingClearRestoreDone(uid, exitKey)
							return
						}
						a.clearSnapshotExitCountsForPod(pod)
					}
					return
				}
				a.clearPendingClearRestoreDoneKey(uid)
				smMsg, _, _ := unstructured.NestedString(sm.Object, "status", "message")
				a.clearPodControlSentinelsBestEffort(ctx, pod, "", containerName, false)
				a.writeRestoreFailedSentinelBestEffort(ctx, pod, "", containerName, cmp.Or(strings.TrimSpace(smMsg), "Hibernaut is in Migrating (ColdRestart)"))
				return
			}
			// Non-controllerless Pod exiting while Hibernaut is already in Migrating (ColdRestart):
			// disown and delete the stale Pod cleanly without re-entering handleRestoreAttemptFailure
			// or double-incrementing coldRestartCount.
			a.clearPendingClearRestoreDoneKey(uid)
			a.clearSnapshotExitCountsForPod(pod)
			if !preempted && !a.isPreemptionOrShutdownActive(ctx) {
				disownCtx, cancelDisown := context.WithTimeout(context.WithoutCancel(ctx), 30*time.Second)
				a.disownAndDeletePod(disownCtx, pod)
				cancelDisown()
			}
			return
		}
	}
	if a.isPendingClearRestoreDone(uid) {
		if isControllerlessKindPod(pod) && pod.Spec.RestartPolicy != corev1.RestartPolicyNever && !preempted && !a.isPreemptionOrShutdownActive(ctx) {
			retryCtx, cancelRetry := context.WithTimeout(context.WithoutCancel(ctx), 30*time.Second)
			clearErr := a.clearPodRestoreDoneForRetry(retryCtx, pod, "", containerName)
			cancelRetry()
			if clearErr != nil {
				a.log.Error(clearErr, "Retrying pending clearPodRestoreDoneForRetry failed; keeping exit unlatched without double-counting", "pod", pod.Name)
				a.markPendingClearRestoreDone(uid, exitKey)
				return
			}
		} else {
			a.clearPendingClearRestoreDoneKey(uid)
		}
		return
	}

	resumedTime := a.resolvePodRestoredAt(ctx, pod, sm)

	runDuration := time.Since(resumedTime)

	preemptActive := preempted || a.isPreemptionOrShutdownActive(ctx)
	curLastID, curLastBkt, curPrevID, curPrevBkt, _ := a.getCommittedAndPreviousSnapshotInfo(ctx, pod)
	if curLastID == "" {
		curLastID = restoreID
	}
	snapKeyID := cmp.Or(strings.TrimSpace(restoreID), strings.TrimSpace(curLastID))
	exitCount := 0
	exitCountIncremented := false
	if !preemptActive {
		exitCount = a.recordSnapshotExitCount(pod, snapKeyID)
		exitCountIncremented = exitCount > 0
	}
	rollbackExitLatch := func() {
		a.mu.Lock()
		delete(a.exitedRestoredPods, exitKey)
		if exitCountIncremented && snapKeyID != "" && a.snapshotExitCounts != nil {
			key := snapshotExitCounterPrefix(pod) + snapKeyID
			if a.snapshotExitCounts[key] > 1 {
				a.snapshotExitCounts[key]--
			} else {
				delete(a.snapshotExitCounts, key)
			}
		}
		a.mu.Unlock()
	}

	if !preemptActive && exitCount >= 3 {
		repeatErr := fmt.Errorf("snapshot %s exited non-zero %d times after restore (last runDuration=%s, exitCode=%d, reason=%s)",
			snapKeyID, exitCount, runDuration.Round(time.Second), exitCode, exitReason)
		nodeName := strings.TrimSpace(a.effectiveNodeName())
		nowRFC := time.Now().UTC().Format(time.RFC3339)
		if getFallbackPolicy(pod) != workload.FallbackColdRestart {
			a.clearSnapshotExitCountsForPod(pod)
			failMsg := fmt.Sprintf("Snapshot %s exited non-zero %d times (%v); fallbackPolicy=Fail preserving snapshots in %s",
				snapKeyID, exitCount, repeatErr, storageLabelForClient(a.gcsClient))
			if isControllerlessKindPod(pod) {
				a.clearPodControlSentinelsBestEffort(ctx, pod, "", containerName, false)
				a.writeRestoreFailedSentinelBestEffort(ctx, pod, "", containerName, failMsg)
			}
			a.updateHibernaut(ctx, pod, map[string]interface{}{
				"phase":                    "Failed",
				"lastSnapshotID":           curLastID,
				"snapshotBucket":           curLastBkt,
				"previousSnapshotID":       curPrevID,
				"previousSnapshotBucket":   curPrevBkt,
				"inProgressSnapshotID":     "",
				"inProgressSnapshotBucket": "",
				"restoreTargetSnapshotID":  "",
				"exhaustedSnapshotID":      cmp.Or(curLastID, snapKeyID),
				"activeRestoreSnapshotID":  "",
				"activeRestoreStartedAt":   "",
				"lastRestoreFailureTime":   nowRFC,
				"currentNode":              "",
				"targetNode":               "",
				"message":                  failMsg,
			}, false)
			return
		}
		coldCount := a.getColdRestartCount(ctx, pod) + 1
		backoff := computeRestoreBackoffDuration(int64(exitCount))
		if isControllerlessKindPod(pod) {
			isEntrypointOnly := pod.Annotations[annEntrypointContainer] == "true"
			if !isEntrypointOnly && a.rt != nil {
				prepTimeout := restoreContainerPollTimeout
				if prepTimeout <= 0 {
					prepTimeout = 45 * time.Second
				}
				prepTimeout += 5 * time.Second
				prepCtx, cancelPrep := context.WithTimeout(context.WithoutCancel(ctx), prepTimeout)
				prepErr := a.prepareControllerlessInPlaceColdRestart(prepCtx, pod, "", containerName, repeatErr.Error())
				cancelPrep()
				if prepErr == nil {
					postCtx, cancelPost := context.WithTimeout(context.WithoutCancel(ctx), 30*time.Second)
					defer cancelPost()
					a.clearSnapshotExitCountsForPod(pod)
					coldMsg := fmt.Sprintf("Snapshot %s exited non-zero %d times (%v); fallbackPolicy=ColdRestart started controllerless pod %s in-place from step 0 while retaining snapshots in %s",
						snapKeyID, exitCount, repeatErr, pod.Name, storageLabelForClient(a.gcsClient))
					smCold := a.updateHibernaut(postCtx, pod, map[string]interface{}{
						"phase":                    "Running (ColdRestart)",
						"activePod":                pod.Name,
						"activePodUID":             string(pod.UID),
						"lastSnapshotID":           curLastID,
						"snapshotBucket":           curLastBkt,
						"previousSnapshotID":       curPrevID,
						"previousSnapshotBucket":   curPrevBkt,
						"inProgressSnapshotID":     "",
						"inProgressSnapshotBucket": "",
						"restoreTargetSnapshotID":  "",
						"exhaustedSnapshotID":      cmp.Or(curLastID, snapKeyID),
						"restoreAttempts":          int64(0),
						"restoreInterruptions":     int64(0),
						"postRestoreCrashCount":    int64(0),
						"activeRestoreSnapshotID":  "",
						"activeRestoreStartedAt":   "",
						"incompatibleRestoreNodes": []interface{}{},
						"incompatibleAccelerators": []interface{}{},
						"targetAccelerator":        nil,
						"lastRestoreFailureTime":   nowRFC,
						"coldRestartCount":         coldCount,
						"lastColdRestartReason":    repeatErr.Error(),
						"currentNode":              nodeName,
						"targetNode":               "",
						"preemptedNode":            "",
						"message":                  coldMsg,
					}, false)
					metrics.Default().RecordColdRestart("post_restore_crash")
					events.Emit(postCtx, a.clientset, "hibernaut-agent", nodeName, corev1.EventTypeWarning, events.ReasonColdRestartFallback, coldMsg,
						a.eventRefsForPod(postCtx, pod, smCold)...)
					a.persistWorkloadState(postCtx, pod, smCold, containerName, curLastID, curLastBkt, curPrevID, curPrevBkt, "Running (ColdRestart)")
					return
				}
			}
			postCtx, cancelPost := context.WithTimeout(context.WithoutCancel(ctx), 30*time.Second)
			defer cancelPost()
			coldMsg := fmt.Sprintf("Snapshot %s exited non-zero %d times on controllerless pod %s (%v); retaining snapshots in %s without deleting pod (no controller owner to recreate pod)",
				snapKeyID, exitCount, pod.Name, repeatErr, storageLabelForClient(a.gcsClient))
			if isEntrypointOnly || pod.Spec.RestartPolicy == corev1.RestartPolicyNever {
				a.clearPodControlSentinelsBestEffort(postCtx, pod, "", containerName, false)
				a.writeRestoreFailedSentinelBestEffort(postCtx, pod, "", containerName, coldMsg)
			}
			smCold := a.updateHibernaut(postCtx, pod, map[string]interface{}{
				"phase":                    "Migrating (ColdRestart)",
				"activePod":                "",
				"activePodUID":             "",
				"lastSnapshotID":           curLastID,
				"snapshotBucket":           curLastBkt,
				"previousSnapshotID":       curPrevID,
				"previousSnapshotBucket":   curPrevBkt,
				"inProgressSnapshotID":     "",
				"inProgressSnapshotBucket": "",
				"restoreTargetSnapshotID":  "",
				"exhaustedSnapshotID":      cmp.Or(curLastID, snapKeyID),
				"restoreAttempts":          int64(0),
				"restoreInterruptions":     int64(0),
				"postRestoreCrashCount":    int64(0),
				"activeRestoreSnapshotID":  "",
				"activeRestoreStartedAt":   "",
				"incompatibleRestoreNodes": []interface{}{},
				"incompatibleAccelerators": []interface{}{},
				"targetAccelerator":        nil,
				"lastRestoreFailureTime":   nowRFC,
				"coldRestartCount":         coldCount,
				"lastColdRestartReason":    repeatErr.Error(),
				"currentNode":              "",
				"targetNode":               "",
				"preemptedNode":            "",
				"message":                  coldMsg,
			}, false)
			metrics.Default().RecordColdRestart("post_restore_crash")
			events.Emit(postCtx, a.clientset, "hibernaut-agent", nodeName, corev1.EventTypeWarning, events.ReasonColdRestartFallback, coldMsg,
				a.eventRefsForPod(postCtx, pod, smCold)...)
			a.persistWorkloadState(postCtx, pod, smCold, containerName, curLastID, curLastBkt, curPrevID, curPrevBkt, "Migrating (ColdRestart)")
			if !isEntrypointOnly && pod.Spec.RestartPolicy != corev1.RestartPolicyNever && !preemptActive {
				if clearErr := a.clearPodRestoreDoneForRetry(postCtx, pod, "", containerName); clearErr != nil {
					a.log.Error(clearErr, "Failed clearing restored annotation after controllerless ColdRestart timeout; rolling back exit latch to retry", "pod", pod.Name)
					rollbackExitLatch()
					a.markPendingClearRestoreDone(uid, exitKey)
					return
				}
			}
			a.clearSnapshotExitCountsForPod(pod)
			return
		}
		a.clearSnapshotExitCountsForPod(pod)
		coldMsg := fmt.Sprintf("Snapshot %s exited non-zero %d times (%v); fallbackPolicy=ColdRestart recreating pod from step 0 while retaining snapshots in %s",
			snapKeyID, exitCount, repeatErr, storageLabelForClient(a.gcsClient))
		a.log.Info("Triggering ColdRestart after repeated post-restore non-zero exits on same snapshot",
			"pod", pod.Name,
			"snapshotID", snapKeyID,
			"exitCount", exitCount,
			"coldRestartCount", coldCount,
			"runDuration", runDuration.Round(time.Second),
		)
		coldFields := map[string]interface{}{
			"phase":                    "Migrating (ColdRestart)",
			"activePod":                "",
			"activePodUID":             "",
			"lastSnapshotID":           curLastID,
			"snapshotBucket":           curLastBkt,
			"previousSnapshotID":       curPrevID,
			"previousSnapshotBucket":   curPrevBkt,
			"inProgressSnapshotID":     "",
			"inProgressSnapshotBucket": "",
			"restoreTargetSnapshotID":  "",
			"exhaustedSnapshotID":      cmp.Or(curLastID, snapKeyID),
			"restoreAttempts":          int64(0),
			"restoreInterruptions":     int64(0),
			"postRestoreCrashCount":    int64(0),
			"activeRestoreSnapshotID":  "",
			"activeRestoreStartedAt":   "",
			"incompatibleRestoreNodes": []interface{}{},
			"incompatibleAccelerators": []interface{}{},
			"targetAccelerator":        nil,
			"lastRestoreFailureTime":   nowRFC,
			"coldRestartCount":         coldCount,
			"lastColdRestartReason":    repeatErr.Error(),
			"currentNode":              "",
			"targetNode":               "",
			"preemptedNode":            "",
			"message":                  coldMsg,
		}
		smCold := a.updateHibernaut(ctx, pod, coldFields, false)
		metrics.Default().RecordColdRestart("post_restore_crash")
		events.Emit(ctx, a.clientset, "hibernaut-agent", nodeName, corev1.EventTypeWarning, events.ReasonColdRestartFallback, coldMsg,
			a.eventRefsForPod(ctx, pod, smCold)...)
		a.persistWorkloadState(ctx, pod, smCold, containerName, curLastID, curLastBkt, curPrevID, curPrevBkt, "Migrating (ColdRestart)")
		_ = restoreBackoffSleepFn(ctx, backoff)
		a.disownAndDeletePod(ctx, pod)
		return
	}

	if runDuration < 60*time.Second {
		crashErr := fmt.Errorf("restored pod crashed within %s of restore (exitCode=%d, reason=%s)",
			runDuration.Round(time.Second), exitCode, exitReason)
		a.handleRestoreAttemptFailure(ctx, pod, "", restoreID, containerName, runDuration.Round(time.Millisecond).String(), crashErr, true, preemptActive, !preemptActive)
		return
	}

	avoidNode := ""
	if preempted {
		avoidNode = a.effectiveNodeName()
	}
	if isControllerlessKindPod(pod) {
		a.log.Info("Restored controllerless pod container exited in-place after healthy run; retaining committed snapshot without deleting pod",
			"pod", pod.Name, "snapshotID", restoreID, "exitCode", exitCode, "reason", exitReason, "runDuration", runDuration.Round(time.Second), "snapshotExitCount", exitCount)
		sm := a.updateHibernaut(ctx, pod, map[string]interface{}{
			"phase":                    "Migrating",
			"activePod":                "",
			"activePodUID":             "",
			"lastSnapshotID":           curLastID,
			"inProgressSnapshotID":     "",
			"inProgressSnapshotBucket": "",
			"activeRestoreSnapshotID":  "",
			"activeRestoreStartedAt":   "",
			"postRestoreCrashCount":    int64(0),
			"currentNode":              "",
			"targetNode":               "",
			"preemptedNode":            avoidNode,
			"message":                  fmt.Sprintf("Restored controllerless pod %s container exited in-place after %s (exitCode=%d, reason=%s); retaining committed snapshot %s for replacement pod without deleting pod (no controller owner)", pod.Name, runDuration.Round(time.Second), exitCode, exitReason, curLastID),
		}, preempted)
		a.persistWorkloadState(ctx, pod, sm, containerName, curLastID, curLastBkt, curPrevID, curPrevBkt, "Migrating")
		if pod.Spec.RestartPolicy != corev1.RestartPolicyNever && !preemptActive {
			if clearErr := a.clearPodRestoreDoneForRetry(ctx, pod, "", containerName); clearErr != nil {
				a.log.Error(clearErr, "Failed clearing restored annotation after controllerless healthy-run exit; marking pending retry without double-counting", "pod", pod.Name)
				a.markPendingClearRestoreDone(uid, exitKey)
			}
		}
		return
	}
	a.log.Info("Restored pod container exited in-place after healthy run (one-shot restore spent); disowning and deleting pod to re-restore in a fresh pod",
		"pod", pod.Name, "snapshotID", restoreID, "exitCode", exitCode, "reason", exitReason, "runDuration", runDuration.Round(time.Second), "snapshotExitCount", exitCount)
	a.updateHibernaut(ctx, pod, map[string]interface{}{
		"phase":                    "Migrating",
		"lastSnapshotID":           curLastID,
		"inProgressSnapshotID":     "",
		"inProgressSnapshotBucket": "",
		"activeRestoreSnapshotID":  "",
		"activeRestoreStartedAt":   "",
		"postRestoreCrashCount":    int64(0),
		"currentNode":              "",
		"targetNode":               "",
		"preemptedNode":            avoidNode,
		"message":                  fmt.Sprintf("Restored pod %s container exited in-place after %s (exitCode=%d, reason=%s); recreating pod to restore from committed snapshot %s", pod.Name, runDuration.Round(time.Second), exitCode, exitReason, curLastID),
	}, preempted)
	_ = restoreBackoffSleepFn(ctx, computeRestoreBackoffDuration(1))
	a.disownAndDeletePod(ctx, pod)
}

func (a *HibernautAgent) hasActiveOrCompletedCapture(uid string) bool {
	if a == nil || uid == "" {
		return false
	}
	a.mu.Lock()
	defer a.mu.Unlock()
	return a.activeCaptures[uid] != nil || a.capturedPods[uid]
}

func (a *HibernautAgent) ensureRunningStatus(ctx context.Context, pod *corev1.Pod) {
	if pod == nil || pod.DeletionTimestamp != nil || a.hasActiveOrCompletedCapture(string(pod.UID)) {
		return
	}
	target, ok := resolvePodMigrationTarget(pod)
	if !ok || target.HibernautName == "" {
		return
	}
	sm, err := a.dynClient.Resource(hibernautGVR).Namespace(pod.Namespace).Get(ctx, target.HibernautName, metav1.GetOptions{})
	if err != nil {
		return
	}
	if pod.DeletionTimestamp != nil || a.hasActiveOrCompletedCapture(string(pod.UID)) {
		return
	}
	if inProg, _, _ := unstructured.NestedString(sm.Object, "status", "inProgressSnapshotID"); strings.TrimSpace(inProg) != "" {
		return
	}
	if anns := sm.GetAnnotations(); anns != nil && anns[workload.AnnotationKueuePreempted] == "true" {
		return
	}
	containerName := "trainer"
	if len(pod.Spec.Containers) > 0 && pod.Spec.Containers[0].Name != "" {
		containerName = pod.Spec.Containers[0].Name
	}
	a.warmPodGPUDiscoveryOnce(pod, containerName)
	nodeName := a.effectiveNodeName()
	phase, _, _ := unstructured.NestedString(sm.Object, "status", "phase")
	activePod, _, _ := unstructured.NestedString(sm.Object, "status", "activePod")
	activePodUID, _, _ := unstructured.NestedString(sm.Object, "status", "activePodUID")
	currentNode, _, _ := unstructured.NestedString(sm.Object, "status", "currentNode")
	lastSnap, _, _ := unstructured.NestedString(sm.Object, "status", "lastSnapshotID")
	crashCount, _, _ := unstructured.NestedInt64(sm.Object, "status", "postRestoreCrashCount")
	if crashCount > 0 && (pod.Annotations[annRestoreDone] == "true" || a.hasInMemoryCompletedRestore(string(pod.UID))) {
		if restoredAt := a.resolvePodRestoredAt(ctx, pod, sm); !restoredAt.IsZero() && time.Since(restoredAt) >= 60*time.Second {
			a.updateHibernaut(ctx, pod, map[string]interface{}{
				"postRestoreCrashCount": int64(0),
			}, false)
		}
	}
	podUIDStr := strings.TrimSpace(string(pod.UID))
	activePodUID = strings.TrimSpace(activePodUID)
	if phase == "" || phase == "Pending" || (phase == "Suspended" && lastSnap == "") {
		a.updateHibernaut(ctx, pod, map[string]interface{}{
			"phase":         "Running",
			"containerName": containerName,
			"activePod":     pod.Name,
			"activePodUID":  podUIDStr,
			"currentNode":   nodeName,
			"targetNode":    "",
			"kueueEvicted":  false,
			"message":       fmt.Sprintf("Training running on Spot node %s", nodeName),
		}, false)
	} else if phase == "Migrating (ColdRestart)" && strings.TrimSpace(pod.Annotations[annRestoreFrom]) == "" && (activePod != pod.Name || (activePodUID != "" && podUIDStr != "" && activePodUID != podUIDStr) || (strings.TrimSpace(currentNode) == "" && pod.DeletionTimestamp == nil)) {
		a.updateHibernaut(ctx, pod, map[string]interface{}{
			"phase":         "Running (ColdRestart)",
			"containerName": containerName,
			"activePod":     pod.Name,
			"activePodUID":  podUIDStr,
			"currentNode":   nodeName,
			"targetNode":    "",
			"kueueEvicted":  false,
			"message":       fmt.Sprintf("Training running on Spot node %s after ColdRestart fallback (pod %s)", nodeName, pod.Name),
		}, false)
	} else if (phase == "Running" || phase == "Running (ColdRestart)" || phase == "Resumed") &&
		activePod == pod.Name && podUIDStr != "" && activePodUID != podUIDStr {
		a.updateHibernaut(ctx, pod, map[string]interface{}{
			"activePodUID": podUIDStr,
		}, false)
	}
}

func (a *HibernautAgent) warmPodGPUDiscoveryOnce(pod *corev1.Pod, containerName string) {
	if a == nil || pod == nil || a.rt == nil || workload.PodGPUCount(pod) <= 0 {
		return
	}
	uid := string(pod.UID)
	if uid == "" {
		return
	}
	if _, loaded := a.warmedGPUPods.LoadOrStore(uid, true); loaded {
		return
	}
	podCopy := pod.DeepCopy()
	go func() {
		warmCtx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
		defer cancel()
		cid, err := resolvePodContainerID(warmCtx, a.rt, podCopy, containerName)
		if err != nil || cid == "" {
			a.warmedGPUPods.Delete(uid)
			return
		}
		if _, err := executor.WarmContainerGPUDiscovery(warmCtx, a.rt, a.clientset, podCopy.Name, podCopy.Namespace, containerName, cid, a.log); err != nil {
			a.warmedGPUPods.Delete(uid)
		}
	}()
}

func (a *HibernautAgent) updateHibernaut(ctx context.Context, pod *corev1.Pod, fields map[string]interface{}, incrementPreemptions bool) *unstructured.Unstructured {
	sm, _ := a.updateHibernautWithStatus(ctx, pod, fields, incrementPreemptions)
	return sm
}

func (a *HibernautAgent) updateHibernautWithStatus(ctx context.Context, pod *corev1.Pod, fields map[string]interface{}, incrementPreemptions bool) (*unstructured.Unstructured, error) {
	if a == nil || a.dynClient == nil {
		return nil, nil
	}
	target, ok := resolvePodMigrationTarget(pod)
	if !ok || target.HibernautName == "" {
		return nil, nil
	}
	myNode := strings.TrimSpace(a.effectiveNodeName())
	clearedTrigger := false
	var lastSM *unstructured.Unstructured
	var lastErr error
	for attempt := 0; attempt < 4; attempt++ {
		sm, err := a.dynClient.Resource(hibernautGVR).Namespace(pod.Namespace).Get(ctx, target.HibernautName, metav1.GetOptions{})
		if err != nil {
			return lastSM, err
		}
		lastSM = sm
		curPhase, _, _ := unstructured.NestedString(sm.Object, "status", "phase")
		if curPhase == "Failed" || curPhase == "Completed" {
			if nextPhase, hasPhase := fields["phase"].(string); hasPhase && nextPhase != "" && nextPhase != curPhase {
				a.log.Info("Refusing to overwrite terminal Hibernaut phase",
					"hibernaut", target.HibernautName, "currentPhase", curPhase, "attemptedPhase", nextPhase)
				return sm, nil
			}
		}
		curCurrent, _, _ := unstructured.NestedString(sm.Object, "status", "currentNode")
		curTarget, _, _ := unstructured.NestedString(sm.Object, "status", "targetNode")
		curCurrent = strings.TrimSpace(curCurrent)
		curTarget = strings.TrimSpace(curTarget)
		if a.useControllerProxy() && myNode != "" && curCurrent != myNode && curTarget != myNode {
			if claimErr := a.claimRestoreTargetWithRetry(ctx, pod, target.HibernautName); claimErr != nil {
				return sm, claimErr
			}
			refreshed, rErr := a.dynClient.Resource(hibernautGVR).Namespace(pod.Namespace).Get(ctx, target.HibernautName, metav1.GetOptions{})
			if rErr != nil {
				return sm, rErr
			}
			sm = refreshed
			lastSM = sm
			curPhase, _, _ = unstructured.NestedString(sm.Object, "status", "phase")
			curCurrent, _, _ = unstructured.NestedString(sm.Object, "status", "currentNode")
			curTarget, _, _ = unstructured.NestedString(sm.Object, "status", "targetNode")
			curCurrent = strings.TrimSpace(curCurrent)
			curTarget = strings.TrimSpace(curTarget)
			if curPhase == "Failed" || curPhase == "Completed" {
				if nextPhase, hasPhase := fields["phase"].(string); hasPhase && nextPhase != "" && nextPhase != curPhase {
					a.log.Info("Refusing to overwrite terminal Hibernaut phase",
						"hibernaut", target.HibernautName, "currentPhase", curPhase, "attemptedPhase", nextPhase)
					return sm, nil
				}
			}
		}
		if incrementPreemptions && !clearedTrigger {
			anns := sm.GetAnnotations()
			if anns != nil && anns[annTriggerPreemption] != "" {
				clearedTrigger = true
				if a.clearHibernautTriggerAnnotationsForPod(ctx, pod, pod.Namespace, target.HibernautName, annTriggerPreemption) {
					if refreshed, rErr := a.dynClient.Resource(hibernautGVR).Namespace(pod.Namespace).Get(ctx, target.HibernautName, metav1.GetOptions{}); rErr == nil {
						sm = refreshed
						lastSM = sm
						curCurrent, _, _ = unstructured.NestedString(sm.Object, "status", "currentNode")
						curTarget, _, _ = unstructured.NestedString(sm.Object, "status", "targetNode")
						curCurrent = strings.TrimSpace(curCurrent)
						curTarget = strings.TrimSpace(curTarget)
					}
				}
			}
		}
		status, _, _ := unstructured.NestedMap(sm.Object, "status")
		if status == nil {
			status = make(map[string]interface{})
		}
		for k, v := range fields {
			if v == nil {
				delete(status, k)
			} else {
				status[k] = v
			}
		}
		// Keep status.activePodUID synchronized whenever a caller sets or clears status.activePod
		// without explicitly passing status.activePodUID so activePodUID is never left stale.
		if apRaw, hasAP := fields["activePod"]; hasAP {
			if _, hasAPUID := fields["activePodUID"]; !hasAPUID {
				if apStr, ok := apRaw.(string); ok {
					if strings.TrimSpace(apStr) == "" {
						status["activePodUID"] = ""
					} else if pod != nil && apStr == pod.Name {
						status["activePodUID"] = string(pod.UID)
					}
				}
			}
		}
		// when a departing source node clears currentNode/targetNode into a migration
		// phase while a parallel destination node already holds targetNode != myNode, preserve
		// targetNode so the destination agent retains status write authorization.
		nextPhaseStr, _ := fields["phase"].(string)
		if fields["currentNode"] == "" && fields["targetNode"] == "" &&
			(nextPhaseStr == "Migrating" || nextPhaseStr == "Migrating (ColdRestart)") &&
			curTarget != "" && myNode != "" && curTarget != myNode {
			status["targetNode"] = curTarget
		}
		if incrementPreemptions {
			count, _, _ := unstructured.NestedInt64(sm.Object, "status", "preemptionCount")
			status["preemptionCount"] = count + 1
		}
		status["lastTransitionTime"] = time.Now().UTC().Format(time.RFC3339)
		_ = unstructured.SetNestedMap(sm.Object, status, "status")
		updated, uErr := a.dynClient.Resource(hibernautGVR).Namespace(pod.Namespace).UpdateStatus(ctx, sm, metav1.UpdateOptions{})
		if uErr == nil {
			return updated, nil
		}
		lastErr = uErr
		if !apierrors.IsConflict(uErr) {
			return lastSM, uErr
		}
	}
	return lastSM, lastErr
}

type promoteOutcome int

const (
	promoteSucceeded promoteOutcome = iota
	promoteAbortedByWatchdog
	promoteSuperseded
	promoteNotFound
	promoteFailedTransient
)

// casPromoteCommittedCapture promotes contentUID onto Hibernaut.status via a
// resourceVersion-checked CAS loop, distinguishing:
//   - promoteSucceeded: status updated cleanly
//   - promoteAbortedByWatchdog: controller watchdog already rolled back Snapshotting or
//     another capture on this pod replaced inProgressSnapshotID (safe to delete orphaned contentUID)
//   - promoteSuperseded: another pod or node now owns the Hibernaut CR (keep contentUID in GCS,
//     skip state.json, emit Warning Event)
//   - promoteNotFound: local mirror Hibernaut CR was deleted (persist cross-cluster state.json,
//     retain both contentUID and N-2)
//   - promoteFailedTransient: transient K8s API or controller claim error (do NOT overwrite
//     state.json; retain both contentUID and N-2 for controller watchdog recovery).
func (a *HibernautAgent) casPromoteCommittedCapture(
	ctx context.Context,
	pod *corev1.Pod,
	contentUID string,
	migrationFields map[string]interface{},
) (*unstructured.Unstructured, promoteOutcome) {
	sm, outcome, _ := a.casPromoteCommittedCaptureWithEarlyStatus(ctx, pod, contentUID, migrationFields, nil, nil)
	return sm, outcome
}

func (a *HibernautAgent) casPromoteCommittedCaptureWithEarlyStatus(
	ctx context.Context,
	pod *corev1.Pod,
	contentUID string,
	migrationFields map[string]interface{},
	earlyStatusPersisted *atomic.Bool,
	earlyStatusDone <-chan struct{},
) (*unstructured.Unstructured, promoteOutcome, string) {
	if a == nil || a.dynClient == nil || pod == nil {
		return nil, promoteSucceeded, ""
	}
	target, ok := resolvePodMigrationTarget(pod)
	if !ok || target.HibernautName == "" {
		return nil, promoteSucceeded, ""
	}

	earlyPersisted := true
	if earlyStatusPersisted != nil || earlyStatusDone != nil {
		earlyPersisted = false
		if earlyStatusDone != nil {
			waitTimer := time.NewTimer(2 * time.Second)
			select {
			case <-earlyStatusDone:
				if !waitTimer.Stop() {
					select {
					case <-waitTimer.C:
					default:
					}
				}
				if earlyStatusPersisted != nil {
					earlyPersisted = earlyStatusPersisted.Load()
				}
			case <-waitTimer.C:
				earlyPersisted = false
			case <-ctx.Done():
				if !waitTimer.Stop() {
					select {
					case <-waitTimer.C:
					default:
					}
				}
				earlyPersisted = false
			}
		} else if earlyStatusPersisted != nil {
			earlyPersisted = earlyStatusPersisted.Load()
		}
	}

	myNode := strings.TrimSpace(a.effectiveNodeName())
	clearedTrigger := false
	var lastSM *unstructured.Unstructured
	var lastSeenSnap string
	for attempt := 0; attempt < 5; attempt++ {
		if attempt > 0 {
			if sleepAgentWithContext(ctx, 200*time.Millisecond) != nil {
				return lastSM, promoteFailedTransient, lastSeenSnap
			}
		}
		sm, err := a.dynClient.Resource(hibernautGVR).Namespace(pod.Namespace).Get(ctx, target.HibernautName, metav1.GetOptions{})
		if err != nil {
			if apierrors.IsNotFound(err) {
				return lastSM, promoteNotFound, lastSeenSnap
			}
			continue
		}
		lastSM = sm

		classifyState := func(cur *unstructured.Unstructured) (promoteOutcome, bool, string, string, string) {
			curInProg, _, _ := unstructured.NestedString(cur.Object, "status", "inProgressSnapshotID")
			curLast, _, _ := unstructured.NestedString(cur.Object, "status", "lastSnapshotID")
			curPhase, _, _ := unstructured.NestedString(cur.Object, "status", "phase")
			curActivePod, _, _ := unstructured.NestedString(cur.Object, "status", "activePod")
			curActivePodUID, _, _ := unstructured.NestedString(cur.Object, "status", "activePodUID")
			curCurrent, _, _ := unstructured.NestedString(cur.Object, "status", "currentNode")
			curTarget, _, _ := unstructured.NestedString(cur.Object, "status", "targetNode")
			curInProg = strings.TrimSpace(curInProg)
			curLast = strings.TrimSpace(curLast)
			curPhase = strings.TrimSpace(curPhase)
			curActivePod = strings.TrimSpace(curActivePod)
			curActivePodUID = strings.TrimSpace(curActivePodUID)
			curCurrent = strings.TrimSpace(curCurrent)
			curTarget = strings.TrimSpace(curTarget)

			if curLast == contentUID {
				return promoteSucceeded, false, curCurrent, curTarget, curLast
			}
			if curActivePod != "" && curActivePod != pod.Name {
				return promoteSuperseded, false, curCurrent, curTarget, curLast
			}
			if curActivePodUID != "" && pod.UID != "" && curActivePodUID != string(pod.UID) {
				return promoteSuperseded, false, curCurrent, curTarget, curLast
			}
			if curCurrent != "" && myNode != "" && curCurrent != myNode {
				return promoteSuperseded, false, curCurrent, curTarget, curLast
			}
			// During parallel preemption streaming (pending:<inProgressSnapshotID>), the destination
			// node claims status.targetNode while this source node still owns status.currentNode and/or
			// status.inProgressSnapshotID == contentUID. Treat curTarget != myNode as superseding ONLY
			// when neither currentNode nor an active Snapshotting inProgressSnapshotID matches us.
			if curCurrent == "" && !(curPhase == "Snapshotting" && curInProg == contentUID) &&
				curTarget != "" && myNode != "" && curTarget != myNode {
				return promoteSuperseded, false, curCurrent, curTarget, curLast
			}
			if curPhase == "Failed" || curPhase == "Completed" {
				return promoteAbortedByWatchdog, false, curCurrent, curTarget, curLast
			}
			if curInProg != "" && curInProg != contentUID {
				return promoteAbortedByWatchdog, false, curCurrent, curTarget, curLast
			}
			if curInProg == contentUID {
				if curPhase != "Snapshotting" && curPhase != "Suspended" && curPhase != "Migrating" {
					return promoteAbortedByWatchdog, false, curCurrent, curTarget, curLast
				}
				return promoteSucceeded, true, curCurrent, curTarget, curLast
			}
			// curInProg == "":
			// If this capture's early Snapshotting status write never persisted (!earlyPersisted),
			// the controller watchdog could not have rolled back inProgressSnapshotID, even when
			// Kueue already reflected phase == "Suspended" on a Hop 2+ CR (curLast != "").
			if !earlyPersisted && curPhase != "Failed" && curPhase != "Completed" && curPhase != "Migrating (ColdRestart)" && (curActivePod == "" || curActivePod == pod.Name) {
				return promoteSucceeded, true, curCurrent, curTarget, curLast
			}
			ownsActive := curActivePod == pod.Name && (curPhase == "Running" || curPhase == "Running (ColdRestart)" || curPhase == "Resumed" || curPhase == "Snapshotting")
			unstampedHop1 := (curActivePod == "" || curActivePod == pod.Name) && (curPhase == "" || curPhase == "Pending" || (curPhase == "Suspended" && curLast == ""))
			if ownsActive || unstampedHop1 {
				return promoteSucceeded, true, curCurrent, curTarget, curLast
			}
			return promoteAbortedByWatchdog, false, curCurrent, curTarget, curLast
		}

		earlyOutcome, eligible, curCurrent, curTarget, curLast := classifyState(sm)
		lastSeenSnap = curLast
		if !eligible {
			return sm, earlyOutcome, curLast
		}

		if a.useControllerProxy() && myNode != "" && curCurrent != myNode && curTarget != myNode {
			if claimErr := a.claimRestoreTargetWithRetry(ctx, pod, target.HibernautName); claimErr != nil {
				if isPermanentControllerActionError(claimErr) {
					return sm, promoteSuperseded, lastSeenSnap
				}
				return sm, promoteFailedTransient, lastSeenSnap
			}
			refreshed, rErr := a.dynClient.Resource(hibernautGVR).Namespace(pod.Namespace).Get(ctx, target.HibernautName, metav1.GetOptions{})
			if rErr != nil {
				if apierrors.IsNotFound(rErr) {
					return sm, promoteNotFound, lastSeenSnap
				}
				continue
			}
			sm = refreshed
			lastSM = sm
			var postOutcome promoteOutcome
			var postEligible bool
			postOutcome, postEligible, curCurrent, curTarget, curLast = classifyState(sm)
			lastSeenSnap = curLast
			if !postEligible {
				return sm, postOutcome, curLast
			}
		}

		if !clearedTrigger {
			anns := sm.GetAnnotations()
			if anns != nil && anns[annTriggerPreemption] != "" {
				clearedTrigger = true
				if a.clearHibernautTriggerAnnotationsForPod(ctx, pod, pod.Namespace, target.HibernautName, annTriggerPreemption) {
					if refreshed, rErr := a.dynClient.Resource(hibernautGVR).Namespace(pod.Namespace).Get(ctx, target.HibernautName, metav1.GetOptions{}); rErr == nil {
						sm = refreshed
						lastSM = sm
						_, _, curCurrent, curTarget, curLast = classifyState(sm)
						lastSeenSnap = curLast
					}
				}
			}
		}

		status, _, _ := unstructured.NestedMap(sm.Object, "status")
		if status == nil {
			status = make(map[string]interface{})
		}
		if nextPrev, okPrev := migrationFields["previousSnapshotID"].(string); okPrev && strings.TrimSpace(nextPrev) != "" {
			if _, hasPrevTS := migrationFields["previousSnapshotCreatedAt"]; !hasPrevTS {
				priorLastTS, _, _ := unstructured.NestedString(sm.Object, "status", "lastSnapshotCreatedAt")
				status["previousSnapshotCreatedAt"] = strings.TrimSpace(priorLastTS)
			}
		}
		for k, v := range migrationFields {
			if v == nil {
				delete(status, k)
			} else {
				status[k] = v
			}
		}
		// always clear our own currentNode/targetNode on departure, while preserving any
		// pre-staged destination targetNode != myNode waiting on parallel pending-restore.
		if migrationFields["targetNode"] == "" && curTarget != "" && myNode != "" && curTarget != myNode {
			status["targetNode"] = curTarget
		}
		count, _, _ := unstructured.NestedInt64(sm.Object, "status", "preemptionCount")
		status["preemptionCount"] = count + 1
		status["lastTransitionTime"] = time.Now().UTC().Format(time.RFC3339)
		_ = unstructured.SetNestedMap(sm.Object, status, "status")
		updated, uErr := a.dynClient.Resource(hibernautGVR).Namespace(pod.Namespace).UpdateStatus(ctx, sm, metav1.UpdateOptions{})
		if uErr == nil {
			return updated, promoteSucceeded, contentUID
		}
		if apierrors.IsNotFound(uErr) {
			return lastSM, promoteNotFound, lastSeenSnap
		}
		if !apierrors.IsConflict(uErr) {
			a.log.Error(uErr, "Transient failure updating Hibernaut status during snapshot promotion; retrying", "hibernaut", target.HibernautName, "contentUID", contentUID, "attempt", attempt+1)
		}
	}
	return lastSM, promoteFailedTransient, lastSeenSnap
}

func (a *HibernautAgent) verifyRestoreCompatibility(ctx context.Context, pod *corev1.Pod, contentUID, containerName string, skipCompat bool) error {
	artifactPath, err := nsmount.ResolveArtifact(a.cfg.Storage.BasePath, contentUID, containerName)
	if err != nil {
		return fmt.Errorf("resolve checkpoint artifact: %w", err)
	}
	manifest, err := types.ReadManifest(artifactPath)
	if err != nil {
		return fmt.Errorf("read checkpoint manifest: %w", err)
	}
	return a.verifyManifestCompatibility(ctx, pod, manifest, skipCompat)
}

func (a *HibernautAgent) verifyManifestCompatibility(ctx context.Context, pod *corev1.Pod, manifest *types.CheckpointManifest, skipCompat bool) error {
	if manifest == nil {
		return fmt.Errorf("checkpoint manifest is nil")
	}
	if skipCompat {
		return nil
	}

	sourceEnv := manifest.CompatEnvironment()
	hostArch := runtime.GOARCH
	if hostCPUArchFn != nil {
		if arch := strings.TrimSpace(hostCPUArchFn()); arch != "" {
			hostArch = arch
		}
	}
	var hostKernel string
	if a != nil && a.cfg != nil {
		hostKernel = a.cfg.HostKernelVersion
	}
	preflightTarget := compat.Environment{
		CPUArch:       hostArch,
		KernelVersion: hostKernel,
	}
	if mismatches := compat.Compare(compat.GatePreflight, sourceEnv, preflightTarget); len(mismatches) > 0 {
		return compat.NewIncompatibleError(compat.GatePreflight, mismatches)
	}

	var simSpec string
	if strings.EqualFold(strings.TrimSpace(os.Getenv("HIBERNAUT_ENABLE_TEST_FAULT_ANNOTATIONS")), "true") {
		if pod != nil && pod.Annotations != nil {
			simSpec = strings.TrimSpace(pod.Annotations["hibernaut.gke.io/simulate-compat-mismatch"])
		}
		if simSpec == "" && pod != nil && a != nil && a.dynClient != nil {
			if target, ok := resolvePodMigrationTarget(pod); ok && target.HibernautName != "" {
				if sm, gErr := a.dynClient.Resource(hibernautGVR).Namespace(pod.Namespace).Get(ctx, target.HibernautName, metav1.GetOptions{}); gErr == nil {
					anns := sm.GetAnnotations()
					if anns != nil && strings.TrimSpace(anns["hibernaut.gke.io/simulate-compat-mismatch"]) != "" {
						simSpec = strings.TrimSpace(anns["hibernaut.gke.io/simulate-compat-mismatch"])
						_ = a.clearHibernautTriggerAnnotationsForPod(ctx, pod, pod.Namespace, target.HibernautName, "hibernaut.gke.io/simulate-compat-mismatch")
					}
				}
			}
		}
	}
	if simSpec != "" {
		simTarget := sourceEnv
		simTarget.ExistingMountPaths = sourceEnv.ExternalizedMounts
		for _, part := range strings.Split(simSpec, ",") {
			k, v, ok := strings.Cut(strings.TrimSpace(part), "=")
			if !ok {
				continue
			}
			k = strings.ToLower(strings.TrimSpace(k))
			v = strings.TrimSpace(v)
			switch k {
			case "driver-version", "driver":
				simTarget.DriverVersion = v
			case "gpu-model", "model":
				count := max(len(sourceEnv.GPUDevices), 1)
				simTarget.GPUDevices = make([]compat.GPUDevice, count)
				for i := range count {
					simTarget.GPUDevices[i] = compat.GPUDevice{UUID: fmt.Sprintf("GPU-SIM-%d", i), ProductName: v}
				}
			case "gpu-count", "count":
				if n, nErr := strconv.Atoi(v); nErr == nil && n >= 0 {
					model := "NVIDIA L4"
					if len(sourceEnv.GPUDevices) > 0 && sourceEnv.GPUDevices[0].ProductName != "" {
						model = sourceEnv.GPUDevices[0].ProductName
					}
					simTarget.GPUDevices = make([]compat.GPUDevice, n)
					for i := range n {
						simTarget.GPUDevices[i] = compat.GPUDevice{UUID: fmt.Sprintf("GPU-SIM-%d", i), ProductName: model}
					}
				}
			}
		}
		if mismatches := compat.Compare(compat.GateInspect, sourceEnv, simTarget); len(mismatches) > 0 {
			return compat.NewIncompatibleError(compat.GateInspect, mismatches)
		}
	}
	return nil
}

func computeRestoreBackoffDuration(attempt int64) time.Duration {
	if attempt < 1 {
		attempt = 1
	}
	shift := min(attempt-1, int64(3))
	d := (2 * time.Second) << shift
	if d > 15*time.Second {
		return 15 * time.Second
	}
	return d
}

func appendUniqueBoundedStrings(existing []string, item string, capLimit int) []string {
	item = strings.TrimSpace(item)
	out := make([]string, 0, len(existing)+1)
	for _, s := range existing {
		s = strings.TrimSpace(s)
		if s == "" || s == item {
			continue
		}
		out = append(out, s)
	}
	if item != "" {
		out = append(out, item)
	}
	if capLimit > 0 && len(out) > capLimit {
		out = out[len(out)-capLimit:]
	}
	return out
}

func toInterfaceSlice(items []string) []interface{} {
	out := make([]interface{}, len(items))
	for i, s := range items {
		out[i] = s
	}
	return out
}

func extractStrictKernelOrDriverMismatches(err error) (wantKernel, wantDriver, gotKernel, gotDriver string, ok bool) {
	if err == nil {
		return "", "", "", "", false
	}
	var incompatErr *compat.IncompatibleError
	if !errors.As(err, &incompatErr) || incompatErr == nil || len(incompatErr.Mismatches) == 0 {
		return "", "", "", "", false
	}
	for _, m := range incompatErr.Mismatches {
		switch m.Check {
		case compat.CheckKernelVersion:
			wantKernel = strings.TrimSpace(m.Source)
			gotKernel = strings.TrimSpace(m.Target)
		case compat.CheckDriverVersion:
			wantDriver = strings.TrimSpace(m.Source)
			gotDriver = strings.TrimSpace(m.Target)
		default:
			return "", "", "", "", false
		}
	}
	if wantKernel == "" && wantDriver == "" {
		return "", "", "", "", false
	}
	return wantKernel, wantDriver, gotKernel, gotDriver, true
}

func (a *HibernautAgent) effectiveObservedNodeDriver() string {
	if a == nil {
		return ""
	}
	a.mu.Lock()
	cached := strings.TrimSpace(a.observedNodeDriver)
	a.mu.Unlock()
	if workload.IsNumericDriverVersion(cached) {
		return cached
	}
	drvPath := strings.TrimSpace(hostNVIDIADriverVersionPath)
	if drvPath == "" {
		return ""
	}
	raw, err := os.ReadFile(drvPath)
	if err != nil {
		return ""
	}
	verStr, _, ok := parseNVIDIADriverMajorVersion(string(raw))
	verStr = strings.TrimSpace(verStr)
	if !ok || !workload.IsNumericDriverVersion(verStr) {
		return ""
	}
	a.mu.Lock()
	a.observedNodeDriver = verStr
	a.mu.Unlock()
	return verStr
}

func (a *HibernautAgent) maybeScheduleNodeGPUDriverReport(ctx context.Context) {
	if a == nil || !a.useControllerProxy() || ctx.Err() != nil {
		return
	}
	drv := a.effectiveObservedNodeDriver()
	if !workload.IsNumericDriverVersion(drv) {
		return
	}
	a.mu.Lock()
	alreadyReported := a.reportedNodeDriver == drv
	recentTry := !a.lastDriverReportTryAt.IsZero() && time.Since(a.lastDriverReportTryAt) < 10*time.Second
	a.mu.Unlock()
	if alreadyReported || recentTry {
		return
	}
	go a.maybeReportNodeGPUDriver(ctx)
}

func (a *HibernautAgent) maybeReportNodeGPUDriver(ctx context.Context) {
	if a == nil || !a.useControllerProxy() || ctx.Err() != nil {
		return
	}
	drv := a.effectiveObservedNodeDriver()
	if !workload.IsNumericDriverVersion(drv) {
		return
	}
	now := time.Now()
	a.mu.Lock()
	if a.reportedNodeDriver == drv || (!a.lastDriverReportTryAt.IsZero() && now.Sub(a.lastDriverReportTryAt) < 10*time.Second) {
		a.mu.Unlock()
		return
	}
	a.lastDriverReportTryAt = now
	a.mu.Unlock()

	var hostKernel string
	if a.cfg != nil {
		hostKernel = strings.TrimSpace(a.cfg.HostKernelVersion)
	}
	rCtx, cancel := context.WithTimeout(ctx, 5*time.Second)
	defer cancel()
	resp, err := a.callControllerAgentAction(rCtx, internalauth.AgentActionRequest{
		Action:           internalauth.ActionReportNodeGPUDriver,
		CallerNodeKernel: hostKernel,
		CallerNodeDriver: drv,
	})
	if err != nil || !resp.OK {
		a.log.V(1).Info("Deferred reporting host NVIDIA GPU driver version to controller",
			"driverVersion", drv, "error", err)
		return
	}
	a.mu.Lock()
	a.reportedNodeDriver = drv
	a.mu.Unlock()
	a.log.Info("Reported observed host NVIDIA GPU driver version to controller",
		"node", a.effectiveNodeName(), "driverVersion", drv)
}

func (a *HibernautAgent) isClusterWideKernelOrDriverSkew(
	ctx context.Context,
	pod *corev1.Pod,
	wantKernel, wantDriver, callerNodeKernel, callerNodeDriver string,
) bool {
	wantKernel = strings.TrimSpace(wantKernel)
	wantDriver = strings.TrimSpace(wantDriver)
	if a == nil || (wantKernel == "" && wantDriver == "") {
		return false
	}
	callerNode := strings.TrimSpace(a.effectiveNodeName())
	if strings.TrimSpace(callerNodeKernel) == "" && a.cfg != nil {
		callerNodeKernel = strings.TrimSpace(a.cfg.HostKernelVersion)
	}
	if !workload.IsNumericDriverVersion(callerNodeDriver) {
		if obs := a.effectiveObservedNodeDriver(); obs != "" {
			callerNodeDriver = obs
		}
	}
	if a.useControllerProxy() && pod != nil {
		resp, err := a.callControllerAgentAction(ctx, internalauth.AgentActionRequest{
			Action:           internalauth.ActionCheckPoolKernelDriverCompat,
			PodNamespace:     pod.Namespace,
			PodName:          pod.Name,
			ExpectedPodUID:   string(pod.UID),
			WantKernel:       wantKernel,
			WantDriver:       wantDriver,
			CallerNodeKernel: callerNodeKernel,
			CallerNodeDriver: callerNodeDriver,
		})
		if err == nil {
			return resp.AllNodesMismatch
		}
		return false
	}
	if a.clientset == nil {
		return false
	}
	nodeList, err := a.clientset.CoreV1().Nodes().List(ctx, metav1.ListOptions{})
	if err != nil || nodeList == nil || len(nodeList.Items) == 0 {
		return false
	}
	var ccObj *unstructured.Unstructured
	if pod != nil && pod.Spec.NodeSelector != nil && a.dynClient != nil {
		if ccName := strings.TrimSpace(pod.Spec.NodeSelector["cloud.google.com/compute-class"]); ccName != "" {
			ccGVR := schema.GroupVersionResource{Group: "cloud.google.com", Version: "v1", Resource: "computeclasses"}
			ccObj, _ = a.dynClient.Resource(ccGVR).Get(ctx, ccName, metav1.GetOptions{})
		}
	}
	nodePtrs := make([]*corev1.Node, len(nodeList.Items))
	for i := range nodeList.Items {
		nodePtrs[i] = &nodeList.Items[i]
	}
	return workload.EvaluateClusterWideKernelOrDriverSkew(nodePtrs, pod, ccObj, wantKernel, wantDriver, callerNode, callerNodeKernel, callerNodeDriver, nil)
}

func (a *HibernautAgent) loadSnapshotManifestForSkewCheck(ctx context.Context, pod *corev1.Pod, snapID, snapBucket, containerName string) *types.CheckpointManifest {
	snapID = strings.TrimSpace(snapID)
	if a == nil || snapID == "" {
		return nil
	}
	if strings.TrimSpace(containerName) == "" {
		containerName = "trainer"
	}
	if a.cfg != nil && strings.TrimSpace(a.cfg.Storage.BasePath) != "" {
		if artifactPath, err := nsmount.ResolveArtifact(a.cfg.Storage.BasePath, snapID, containerName); err == nil {
			if m, rErr := types.ReadManifest(artifactPath); rErr == nil && m != nil {
				return m
			}
		}
	}
	if a.gcsClient == nil {
		return nil
	}
	primary := a.clientForPodAndBucket(pod, snapBucket)
	raw, err := primary.DownloadManifestBytes(ctx, snapID, containerName)
	if err != nil && primary.Bucket != a.gcsClient.Bucket {
		raw, err = a.clientForPodAndBucket(pod, a.gcsClient.Bucket).DownloadManifestBytes(ctx, snapID, containerName)
	}
	if err != nil || len(raw) == 0 {
		return nil
	}
	m, pErr := types.ParseManifest(raw)
	if pErr != nil {
		return nil
	}
	return m
}

func (a *HibernautAgent) snapshotManifestHasClusterWideKernelOrDriverSkew(
	ctx context.Context,
	pod *corev1.Pod,
	snapID, snapBucket, containerName, callerNodeKernel, callerNodeDriver string,
) bool {
	m := a.loadSnapshotManifestForSkewCheck(ctx, pod, snapID, snapBucket, containerName)
	if m == nil {
		return false
	}
	env := m.CompatEnvironment()
	return a.isClusterWideKernelOrDriverSkew(ctx, pod, env.KernelVersion, env.DriverVersion, callerNodeKernel, callerNodeDriver)
}

func isIncompatibleOrStuckRestoreError(err error) bool {
	if err == nil {
		return false
	}
	if executor.IsHardwareIncompatible(err) || executor.IsStuckRestoreError(err) {
		return true
	}
	var incompatErr *compat.IncompatibleError
	if errors.As(err, &incompatErr) {
		return true
	}
	var hwIncompat interface{ HardwareIncompatible() bool }
	if errors.As(err, &hwIncompat) && hwIncompat.HardwareIncompatible() {
		return true
	}
	var stuckHelper interface{ StuckRestoreHelper() bool }
	if errors.As(err, &stuckHelper) && stuckHelper.StuckRestoreHelper() {
		return true
	}
	msg := strings.ToLower(err.Error())
	for _, needle := range []string{
		"refused as incompatible",
		"compatibility check failed",
		"hardware incompatible",
		"driver version",
		"gpu model",
		"cpu arch",
		"mig slice",
		"source and target gpu counts differ",
		"stuck restore helper",
		"restore helper stuck",
	} {
		if strings.Contains(msg, needle) {
			return true
		}
	}
	return false
}

func (a *HibernautAgent) evaluatePreviousSnapshotForFallback(
	ctx context.Context,
	pod *corev1.Pod,
	prevSnapID, prevSnapBucket, containerName string,
) (verifiedBucket string, ok bool, expired bool, expiredReason string) {
	prevSnapID = strings.TrimSpace(prevSnapID)
	if prevSnapID == "" {
		return "", false, false, ""
	}
	prevSnapBucket = strings.TrimSpace(prevSnapBucket)
	var sm *unstructured.Unstructured
	if target, hasTarget := resolvePodMigrationTarget(pod); hasTarget && target.HibernautName != "" && a.dynClient != nil {
		if fetched, err := a.dynClient.Resource(hibernautGVR).Namespace(pod.Namespace).Get(ctx, target.HibernautName, metav1.GetOptions{}); err == nil {
			sm = fetched
		}
	}
	maxAge := a.effectiveAgentMaxSnapshotAge(pod, sm)
	now := time.Now().UTC()
	if maxAge > 0 {
		if smCreatedAt := snapshotCreatedAtFromSM(sm, prevSnapID); isAgentSnapshotExpiredByAge(smCreatedAt, maxAge, now) {
			age := now.Sub(smCreatedAt).Truncate(time.Second)
			reason := fmt.Sprintf("Previous snapshot %s expired (age %s exceeds maxSnapshotAge %s)", prevSnapID, age, maxAge)
			a.log.Info("Skipping fallback to expired previous snapshot (maxSnapshotAge)",
				"pod", pod.Name, "previousSnapshotID", prevSnapID, "age", age.String(), "maxSnapshotAge", maxAge.String())
			return prevSnapBucket, false, true, reason
		}
	}
	if a.gcsClient == nil {
		return prevSnapBucket, true, false, ""
	}
	primary := a.clientForPodAndBucket(pod, prevSnapBucket)
	if idx, err := a.verifySnapshotCommittedWithRetry(ctx, primary, prevSnapID, containerName); err == nil {
		if maxAge > 0 {
			createdAt := time.Time{}
			if idx != nil && !idx.CreatedAt.IsZero() {
				createdAt = idx.CreatedAt
			} else {
				createdAt = a.resolveAgentSnapshotCreatedAt(ctx, pod, sm, prevSnapID, primary.Bucket, containerName)
			}
			if isAgentSnapshotExpiredByAge(createdAt, maxAge, now) {
				age := now.Sub(createdAt).Truncate(time.Second)
				reason := fmt.Sprintf("Previous snapshot %s expired (age %s exceeds maxSnapshotAge %s)", prevSnapID, age, maxAge)
				a.log.Info("Skipping fallback to expired previous snapshot from index timestamp (maxSnapshotAge)",
					"pod", pod.Name, "previousSnapshotID", prevSnapID, "age", age.String(), "maxSnapshotAge", maxAge.String())
				return primary.Bucket, false, true, reason
			}
		}
		return primary.Bucket, true, false, ""
	}
	if primary.Bucket != a.gcsClient.Bucket {
		fallback := a.clientForPodAndBucket(pod, a.gcsClient.Bucket)
		if idx, err := a.verifySnapshotCommittedWithRetry(ctx, fallback, prevSnapID, containerName); err == nil {
			if maxAge > 0 {
				createdAt := time.Time{}
				if idx != nil && !idx.CreatedAt.IsZero() {
					createdAt = idx.CreatedAt
				} else {
					createdAt = a.resolveAgentSnapshotCreatedAt(ctx, pod, sm, prevSnapID, fallback.Bucket, containerName)
				}
				if isAgentSnapshotExpiredByAge(createdAt, maxAge, now) {
					age := now.Sub(createdAt).Truncate(time.Second)
					reason := fmt.Sprintf("Previous snapshot %s expired (age %s exceeds maxSnapshotAge %s)", prevSnapID, age, maxAge)
					a.log.Info("Skipping fallback to expired previous snapshot from fallback bucket index (maxSnapshotAge)",
						"pod", pod.Name, "previousSnapshotID", prevSnapID, "age", age.String(), "maxSnapshotAge", maxAge.String())
					return fallback.Bucket, false, true, reason
				}
			}
			return fallback.Bucket, true, false, ""
		}
	}
	return "", false, false, ""
}

func (a *HibernautAgent) canFallbackToPreviousSnapshot(ctx context.Context, pod *corev1.Pod, prevSnapID, prevSnapBucket, containerName string) (string, bool) {
	bkt, ok, _, _ := a.evaluatePreviousSnapshotForFallback(ctx, pod, prevSnapID, prevSnapBucket, containerName)
	return bkt, ok
}

// handleRestoreAttemptFailure implements safe restore retry and fallback:
//   - Never deletes committed snapshots in GCS on restore failure.
//   - Records transient vs incompatible node failures (failedRestoreNodes vs incompatibleRestoreNodes)
//     and lastRestoreFailureTime for 24h forensic snapshot retention.
//   - Retries snapshot N up to HIBERNAUT_MAX_RESTORE_ATTEMPTS_PER_SNAPSHOT (default 2), then falls
//     back to snapshot N-1 (status.previousSnapshotID) if committed, and finally triggers ColdRestart
//     (status.exhaustedSnapshotID = lastSnapshotID) or Failed while keeping N and N-1 intact.
//   - Persists Hibernaut.status and sleeps bounded exponential backoff BEFORE disowning/deleting the Pod.
func (a *HibernautAgent) handleRestoreAttemptFailure(
	ctx context.Context,
	pod *corev1.Pod,
	containerID, contentUID, containerName, duration string,
	failErr error,
	isPostRestoreCrash bool,
	preempted bool,
	countAttempt bool,
) {
	if pod == nil {
		return
	}
	opCtx, cancelOp := context.WithTimeout(context.WithoutCancel(ctx), 30*time.Second)
	defer cancelOp()

	var (
		lastSnapID        string
		lastSnapBucket    string
		prevSnapID        string
		prevSnapBucket    string
		restoreTarget     string
		prevAttempts      int64
		prevInterruptions int64
		prevCrashCount    int64
		prevPreemptedNode string
		failedNodes       []string
		incompatNodes     []string
		incompatAccels    []string
		targetAccel       string
	)
	if target, ok := resolvePodMigrationTarget(pod); ok && target.HibernautName != "" && a.dynClient != nil {
		if sm, err := a.dynClient.Resource(hibernautGVR).Namespace(pod.Namespace).Get(opCtx, target.HibernautName, metav1.GetOptions{}); err == nil && sm != nil {
			smPhase, _, _ := unstructured.NestedString(sm.Object, "status", "phase")
			smPhase = strings.TrimSpace(smPhase)
			smMsg, _, _ := unstructured.NestedString(sm.Object, "status", "message")
			smActivePod, _, _ := unstructured.NestedString(sm.Object, "status", "activePod")
			smActivePodUID, _, _ := unstructured.NestedString(sm.Object, "status", "activePodUID")
			smActivePod = strings.TrimSpace(smActivePod)
			smActivePodUID = strings.TrimSpace(smActivePodUID)
			switch smPhase {
			case "Failed", "Completed":
				a.log.Info("Skipping handleRestoreAttemptFailure because Hibernaut is already in terminal phase",
					"pod", pod.Name, "hibernaut", target.HibernautName, "phase", smPhase)
				if smPhase == "Failed" && (!isPostRestoreCrash || isControllerlessKindPod(pod)) {
					if isControllerlessKindPod(pod) {
						a.clearPodControlSentinelsBestEffort(opCtx, pod, containerID, containerName, false)
					}
					a.writeRestoreFailedSentinelBestEffort(opCtx, pod, containerID, containerName, cmp.Or(strings.TrimSpace(smMsg), "Hibernaut is in terminal Failed phase"))
				}
				return
			case "Running (ColdRestart)":
				a.log.Info("Skipping handleRestoreAttemptFailure because Hibernaut is already in Running (ColdRestart)",
					"pod", pod.Name, "hibernaut", target.HibernautName)
				otherPodOwns := (smActivePodUID != "" && smActivePodUID != string(pod.UID)) ||
					(smActivePod != "" && smActivePod != pod.Name)
				if !isPostRestoreCrash && otherPodOwns {
					a.writeRestoreFailedSentinelBestEffort(opCtx, pod, containerID, containerName, cmp.Or(strings.TrimSpace(smMsg), "Hibernaut is already Running (ColdRestart) on another Pod"))
				}
				return
			case "Running", "Resumed":
				otherPodOwns := (smActivePodUID != "" && smActivePodUID != string(pod.UID)) ||
					(smActivePod != "" && smActivePod != pod.Name)
				if otherPodOwns {
					a.log.Info("Skipping handleRestoreAttemptFailure because another Pod already owns active Hibernaut phase",
						"pod", pod.Name, "hibernaut", target.HibernautName, "phase", smPhase, "activePod", smActivePod, "activePodUID", smActivePodUID)
					if !isPostRestoreCrash {
						a.writeRestoreFailedSentinelBestEffort(opCtx, pod, containerID, containerName, cmp.Or(strings.TrimSpace(smMsg), fmt.Sprintf("Hibernaut is already %s on another Pod", smPhase)))
					}
					return
				}
			case "Migrating (ColdRestart)":
				a.log.Info("Hibernaut is already in Migrating (ColdRestart) during handleRestoreAttemptFailure; preserving ColdRestart phase without resurrecting snapshots",
					"pod", pod.Name, "hibernaut", target.HibernautName)
				a.clearSnapshotExitCountsForPod(pod)
				if isControllerlessKindPod(pod) {
					isEntrypointOnly := pod.Annotations[annEntrypointContainer] == "true"
					if !isEntrypointOnly && pod.Spec.RestartPolicy != corev1.RestartPolicyNever && !preempted {
						postCtx, cancelPost := context.WithTimeout(context.WithoutCancel(ctx), 30*time.Second)
						defer cancelPost()
						if !isPostRestoreCrash {
							a.killPlaceholderChildrenBestEffort(postCtx, pod, containerID, containerName)
							a.clearPodControlSentinelsBestEffort(postCtx, pod, containerID, containerName, true)
							a.requestRestoreUnlatch(string(pod.UID))
						} else if clearErr := a.clearPodRestoreDoneForRetry(postCtx, pod, containerID, containerName); clearErr != nil {
							a.markPendingClearRestoreDone(string(pod.UID), restoredPodExitKey(pod))
						}
						return
					}
					a.clearPodControlSentinelsBestEffort(opCtx, pod, containerID, containerName, false)
					a.writeRestoreFailedSentinelBestEffort(opCtx, pod, containerID, containerName, cmp.Or(strings.TrimSpace(smMsg), "Hibernaut is already in Migrating (ColdRestart)"))
					return
				}
				if !preempted {
					postCtx, cancelPost := context.WithTimeout(context.WithoutCancel(ctx), 30*time.Second)
					defer cancelPost()
					a.disownAndDeletePod(postCtx, pod)
				}
				return
			}
			lastSnapID, _, _ = unstructured.NestedString(sm.Object, "status", "lastSnapshotID")
			lastSnapBucket, _, _ = unstructured.NestedString(sm.Object, "status", "snapshotBucket")
			prevSnapID, _, _ = unstructured.NestedString(sm.Object, "status", "previousSnapshotID")
			prevSnapBucket, _, _ = unstructured.NestedString(sm.Object, "status", "previousSnapshotBucket")
			restoreTarget, _, _ = unstructured.NestedString(sm.Object, "status", "restoreTargetSnapshotID")
			prevAttempts, _, _ = unstructured.NestedInt64(sm.Object, "status", "restoreAttempts")
			prevInterruptions, _, _ = unstructured.NestedInt64(sm.Object, "status", "restoreInterruptions")
			prevCrashCount, _, _ = unstructured.NestedInt64(sm.Object, "status", "postRestoreCrashCount")
			prevPreemptedNode, _, _ = unstructured.NestedString(sm.Object, "status", "preemptedNode")
			failedNodes, _, _ = unstructured.NestedStringSlice(sm.Object, "status", "failedRestoreNodes")
			incompatNodes, _, _ = unstructured.NestedStringSlice(sm.Object, "status", "incompatibleRestoreNodes")
			incompatAccels, _, _ = unstructured.NestedStringSlice(sm.Object, "status", "incompatibleAccelerators")
			targetAccel, _, _ = unstructured.NestedString(sm.Object, "status", "targetAccelerator")
		}
	}
	targetAccel = strings.TrimSpace(targetAccel)
	lastSnapID = strings.TrimSpace(lastSnapID)
	lastSnapBucket = strings.TrimSpace(lastSnapBucket)
	prevSnapID = strings.TrimSpace(prevSnapID)
	prevSnapBucket = strings.TrimSpace(prevSnapBucket)
	restoreTarget = strings.TrimSpace(restoreTarget)
	prevPreemptedNode = strings.TrimSpace(prevPreemptedNode)
	contentUID = strings.TrimSpace(contentUID)
	if lastSnapID == "" && contentUID != "" {
		lastSnapID = contentUID
		lastSnapBucket = a.resolveCommittedSnapshotBucket(opCtx, pod, lastSnapID)
	}
	attemptedSnapID := contentUID
	if attemptedSnapID == "" {
		attemptedSnapID = cmp.Or(restoreTarget, lastSnapID)
	}

	nowRFC := time.Now().UTC().Format(time.RFC3339)
	nodeName := strings.TrimSpace(a.effectiveNodeName())
	avoidNode := ""
	if preempted {
		avoidNode = nodeName
	}
	controllerlessPod := isControllerlessKindPod(pod)

	var expiredPrevRefs []agentExpiredSnapshotRef
	var excludedPrevIDs []string
	clearPreviousCreatedAt := false
	recordExpiredPrevious := func(expID, expBkt, expReason string) {
		expID = strings.TrimSpace(expID)
		if expID == "" {
			return
		}
		events.Emit(opCtx, a.clientset, "hibernaut-agent", nodeName, corev1.EventTypeWarning, events.ReasonSnapshotExpired, expReason,
			a.eventRefsForPod(opCtx, pod, nil)...)
		expiredPrevRefs = append(expiredPrevRefs, agentExpiredSnapshotRef{
			id:     expID,
			bucket: cmp.Or(strings.TrimSpace(expBkt), prevSnapBucket),
		})
		excludedPrevIDs = append(excludedPrevIDs, expID)
		prevSnapID = ""
		prevSnapBucket = ""
		clearPreviousCreatedAt = true
	}
	applyClearedPreviousFields := func(fields map[string]interface{}) {
		if clearPreviousCreatedAt {
			fields["previousSnapshotID"] = ""
			fields["previousSnapshotBucket"] = ""
			fields["previousSnapshotCreatedAt"] = ""
		}
	}

	// When node preemption or host shutdown interrupts an in-flight restore
	// (or terminates a newly restored Pod within 60s), record restoreInterruptions without
	// charging restoreAttempts while interruptions <= maxPreemptionRestoreInterruptions (6).
	nextInterruptions := prevInterruptions
	if !countAttempt && preempted {
		nextInterruptions = prevInterruptions + 1
		if nextInterruptions <= maxPreemptionRestoreInterruptions {
			interruptMsg := fmt.Sprintf("Restore of snapshot %s on node %s was interrupted by Spot node preemption (%d/%d; %v); recreating pod on a healthy node without charging restoreAttempts",
				attemptedSnapID, nodeName, nextInterruptions, maxPreemptionRestoreInterruptions, failErr)
			if controllerlessPod {
				interruptMsg = fmt.Sprintf("Restore of snapshot %s on node %s was interrupted by Spot node preemption (%d/%d; %v); controllerless pod %s left intact while retaining snapshot without charging restoreAttempts",
					attemptedSnapID, nodeName, nextInterruptions, maxPreemptionRestoreInterruptions, failErr, pod.Name)
			}
			a.log.Info("Restore interrupted by active node preemption; preserving restoreAttempts and rescheduling onto healthy node",
				"pod", pod.Name,
				"snapshotID", attemptedSnapID,
				"restoreAttempts", prevAttempts,
				"restoreInterruptions", nextInterruptions,
				"avoidNode", avoidNode,
			)
			interruptFields := map[string]interface{}{
				"phase":                    "Migrating",
				"lastSnapshotID":           lastSnapID,
				"snapshotBucket":           lastSnapBucket,
				"previousSnapshotID":       prevSnapID,
				"previousSnapshotBucket":   prevSnapBucket,
				"inProgressSnapshotID":     "",
				"inProgressSnapshotBucket": "",
				"restoreTargetSnapshotID":  attemptedSnapID,
				"restoreAttempts":          prevAttempts,
				"restoreInterruptions":     nextInterruptions,
				"postRestoreCrashCount":    prevCrashCount,
				"activeRestoreSnapshotID":  "",
				"activeRestoreStartedAt":   "",
				"failedRestoreNodes":       toInterfaceSlice(failedNodes),
				"incompatibleRestoreNodes": toInterfaceSlice(incompatNodes),
				"incompatibleAccelerators": toInterfaceSlice(incompatAccels),
				"currentNode":              "",
				"targetNode":               "",
				"preemptedNode":            avoidNode,
				"message":                  interruptMsg,
			}
			if targetAccel != "" {
				interruptFields["targetAccelerator"] = targetAccel
			}
			sm := a.updateHibernaut(opCtx, pod, interruptFields, true)
			a.persistWorkloadState(opCtx, pod, sm, containerName, lastSnapID, lastSnapBucket, prevSnapID, prevSnapBucket, "Migrating")
			if controllerlessPod {
				return
			}
			if (avoidNode != "" && avoidNode == prevPreemptedNode) || nextInterruptions > 1 || a.isHostShuttingDown(opCtx) {
				floorBackoff := computeRestoreBackoffDuration(1)
				a.log.Info("Applying floor backoff before recreating preempted restore pod to avoid tight reschedule loop",
					"pod", pod.Name,
					"avoidNode", avoidNode,
					"prevPreemptedNode", prevPreemptedNode,
					"restoreInterruptions", nextInterruptions,
					"backoff", floorBackoff.String(),
				)
				sleepCtx, cancelSleep := context.WithTimeout(context.WithoutCancel(ctx), max(30*time.Second, floorBackoff+5*time.Second))
				_ = restoreBackoffSleepFn(sleepCtx, floorBackoff)
				cancelSleep()
			}
			postCtx, cancelPost := context.WithTimeout(context.WithoutCancel(ctx), 30*time.Second)
			defer cancelPost()
			a.disownAndDeletePod(postCtx, pod)
			return
		}
		a.log.Info("WARNING: Preemption restore interruptions exceeded cap; falling back to normal restoreAttempts accounting",
			"pod", pod.Name,
			"snapshotID", attemptedSnapID,
			"restoreInterruptions", nextInterruptions,
			"cap", maxPreemptionRestoreInterruptions,
		)
	}

	// Cluster-wide CuInterpose library SHA-256 mismatch (for example after an
	// in-place hibernaut-agent DaemonSet upgrade) cannot succeed by retrying the same
	// checkpoint on another node. Skip node tainting and retry backoffs so ColdRestartFallback
	// completes in < 0.5s with zero chunk downloads.
	if !isPostRestoreCrash && isCuInterposeIncompatibleError(failErr) {
		if prevSnapID != "" && prevSnapID != attemptedSnapID {
			if verifiedPrevBkt, ok, prevExpired, prevExpReason := a.evaluatePreviousSnapshotForFallback(opCtx, pod, prevSnapID, prevSnapBucket, containerName); ok {
				if verifiedPrevBkt != "" {
					prevSnapBucket = verifiedPrevBkt
				}
				fbMsg := fmt.Sprintf("Snapshot %s CuInterpose SHA-256 differs from upgraded agent bundle (%v); falling back immediately to previous snapshot %s",
					attemptedSnapID, failErr, prevSnapID)
				if controllerlessPod {
					fbMsg = fmt.Sprintf("Snapshot %s CuInterpose SHA-256 differs from upgraded agent bundle (%v); falling back in-place on controllerless pod %s to previous snapshot %s",
						attemptedSnapID, failErr, pod.Name, prevSnapID)
				}
				sm := a.updateHibernaut(opCtx, pod, map[string]interface{}{
					"phase":                    "Migrating",
					"lastSnapshotID":           lastSnapID,
					"snapshotBucket":           lastSnapBucket,
					"previousSnapshotID":       prevSnapID,
					"previousSnapshotBucket":   prevSnapBucket,
					"inProgressSnapshotID":     "",
					"inProgressSnapshotBucket": "",
					"restoreTargetSnapshotID":  prevSnapID,
					"restoreAttempts":          int64(0),
					"restoreInterruptions":     int64(0),
					"postRestoreCrashCount":    int64(0),
					"activeRestoreSnapshotID":  "",
					"activeRestoreStartedAt":   "",
					"lastRestoreFailureTime":   nowRFC,
					"currentNode":              "",
					"targetNode":               "",
					"preemptedNode":            avoidNode,
					"message":                  fbMsg,
				}, preempted)
				a.persistWorkloadState(opCtx, pod, sm, containerName, lastSnapID, lastSnapBucket, prevSnapID, prevSnapBucket, "Migrating")
				if controllerlessPod {
					if !preempted {
						a.killPlaceholderChildrenBestEffort(opCtx, pod, containerID, containerName)
						a.clearPodControlSentinelsBestEffort(opCtx, pod, containerID, containerName, true)
						a.requestRestoreUnlatch(string(pod.UID))
					}
					return
				}
				a.disownAndDeletePod(opCtx, pod)
				return
			} else if prevExpired {
				recordExpiredPrevious(prevSnapID, verifiedPrevBkt, prevExpReason)
			}
		}
		if getFallbackPolicy(pod) != workload.FallbackColdRestart {
			failMsg := fmt.Sprintf("Snapshot %s CuInterpose SHA-256 differs from local agent bundle (%v); fallbackPolicy=Fail preserving snapshots in %s",
				attemptedSnapID, failErr, storageLabelForClient(a.gcsClient))
			a.writeRestoreFailedSentinelBestEffort(opCtx, pod, containerID, containerName, failMsg)
			failFields := map[string]interface{}{
				"phase":                    "Failed",
				"lastSnapshotID":           lastSnapID,
				"snapshotBucket":           lastSnapBucket,
				"previousSnapshotID":       prevSnapID,
				"previousSnapshotBucket":   prevSnapBucket,
				"inProgressSnapshotID":     "",
				"inProgressSnapshotBucket": "",
				"restoreTargetSnapshotID":  "",
				"exhaustedSnapshotID":      cmp.Or(lastSnapID, attemptedSnapID),
				"restoreAttempts":          prevAttempts + 1,
				"activeRestoreSnapshotID":  "",
				"activeRestoreStartedAt":   "",
				"lastRestoreFailureTime":   nowRFC,
				"currentNode":              "",
				"targetNode":               "",
				"message":                  failMsg,
			}
			applyClearedPreviousFields(failFields)
			sm := a.updateHibernaut(opCtx, pod, failFields, preempted)
			if len(excludedPrevIDs) > 0 {
				a.persistWorkloadStateExcludingSnapshots(opCtx, pod, sm, containerName, lastSnapID, lastSnapBucket, prevSnapID, prevSnapBucket, "Failed", excludedPrevIDs...)
				a.enqueueExpiredSnapshotsDeleteAsync(pod, expiredPrevRefs)
			}
			return
		}
		coldCount := a.getColdRestartCount(opCtx, pod) + 1
		a.clearSnapshotExitCountsForPod(pod)
		if pod.Annotations[annEntrypointContainer] != "true" {
			var prepErr error
			if controllerlessPod {
				prepTimeout := restoreContainerPollTimeout
				if prepTimeout <= 0 {
					prepTimeout = 45 * time.Second
				}
				prepCtx, cancelPrep := context.WithTimeout(context.WithoutCancel(ctx), prepTimeout+5*time.Second)
				prepErr = a.prepareControllerlessInPlaceColdRestart(prepCtx, pod, containerID, containerName, failErr.Error())
				cancelPrep()
			} else {
				cid := containerID
				if cid == "" && a.rt != nil {
					cid, _ = resolvePodContainerID(opCtx, a.rt, pod, containerName)
				}
				if cid != "" {
					prepErr = a.prepareInPlaceColdRestart(opCtx, pod, cid, failErr.Error(), false)
				} else {
					prepErr = fmt.Errorf("empty containerID")
				}
			}
			if prepErr == nil {
				postCtx, cancelPost := context.WithTimeout(context.WithoutCancel(ctx), 30*time.Second)
				defer cancelPost()
				coldMsg := fmt.Sprintf("Snapshot %s CuInterpose SHA-256 differs from upgraded agent bundle (%v); fallbackPolicy=ColdRestart started workload in-place from step 0 in %s with 0 chunk downloads",
					attemptedSnapID, failErr, duration)
				inPlaceFields := map[string]interface{}{
					"phase":                    "Running (ColdRestart)",
					"activePod":                pod.Name,
					"activePodUID":             string(pod.UID),
					"lastSnapshotID":           lastSnapID,
					"snapshotBucket":           lastSnapBucket,
					"previousSnapshotID":       prevSnapID,
					"previousSnapshotBucket":   prevSnapBucket,
					"inProgressSnapshotID":     "",
					"inProgressSnapshotBucket": "",
					"restoreTargetSnapshotID":  "",
					"exhaustedSnapshotID":      cmp.Or(lastSnapID, attemptedSnapID),
					"restoreAttempts":          int64(0),
					"restoreInterruptions":     int64(0),
					"postRestoreCrashCount":    int64(0),
					"activeRestoreSnapshotID":  "",
					"activeRestoreStartedAt":   "",
					"incompatibleRestoreNodes": []interface{}{},
					"incompatibleAccelerators": []interface{}{},
					"targetAccelerator":        nil,
					"lastRestoreFailureTime":   nowRFC,
					"coldRestartCount":         coldCount,
					"lastColdRestartReason":    failErr.Error(),
					"currentNode":              nodeName,
					"targetNode":               "",
					"preemptedNode":            "",
					"message":                  coldMsg,
				}
				applyClearedPreviousFields(inPlaceFields)
				sm := a.updateHibernaut(postCtx, pod, inPlaceFields, false)
				metrics.Default().RecordColdRestart("restore")
				events.Emit(postCtx, a.clientset, "hibernaut-agent", nodeName, corev1.EventTypeWarning, events.ReasonColdRestartFallback, coldMsg,
					a.eventRefsForPod(postCtx, pod, sm)...)
				a.persistWorkloadStateExcludingSnapshots(postCtx, pod, sm, containerName, lastSnapID, lastSnapBucket, prevSnapID, prevSnapBucket, "Running (ColdRestart)", excludedPrevIDs...)
				a.enqueueExpiredSnapshotsDeleteAsync(pod, expiredPrevRefs)
				return
			}
		}
		postCtx, cancelPost := context.WithTimeout(context.WithoutCancel(ctx), 30*time.Second)
		defer cancelPost()
		coldMsg := fmt.Sprintf("Snapshot %s CuInterpose SHA-256 differs from upgraded agent bundle after %s (%v); fallbackPolicy=ColdRestart recreating pod immediately from step 0 with 0 chunk downloads",
			attemptedSnapID, duration, failErr)
		if controllerlessPod {
			isEntrypointOnly := pod.Annotations[annEntrypointContainer] == "true"
			coldMsg = fmt.Sprintf("Snapshot %s CuInterpose SHA-256 differs from upgraded agent bundle after %s (%v); controllerless pod %s cannot cold-restart in place and has no controller owner (failing placeholder without deleting pod)",
				attemptedSnapID, duration, failErr, pod.Name)
			if isEntrypointOnly || pod.Spec.RestartPolicy == corev1.RestartPolicyNever {
				a.clearPodControlSentinelsBestEffort(postCtx, pod, containerID, containerName, false)
				a.writeRestoreFailedSentinelBestEffort(postCtx, pod, containerID, containerName, coldMsg)
			}
		}
		coldFields := map[string]interface{}{
			"phase":                    "Migrating (ColdRestart)",
			"activePod":                "",
			"activePodUID":             "",
			"lastSnapshotID":           lastSnapID,
			"snapshotBucket":           lastSnapBucket,
			"previousSnapshotID":       prevSnapID,
			"previousSnapshotBucket":   prevSnapBucket,
			"inProgressSnapshotID":     "",
			"inProgressSnapshotBucket": "",
			"restoreTargetSnapshotID":  "",
			"exhaustedSnapshotID":      cmp.Or(lastSnapID, attemptedSnapID),
			"restoreAttempts":          int64(0),
			"restoreInterruptions":     int64(0),
			"postRestoreCrashCount":    int64(0),
			"activeRestoreSnapshotID":  "",
			"activeRestoreStartedAt":   "",
			"failedRestoreNodes":       toInterfaceSlice(failedNodes),
			"incompatibleRestoreNodes": []interface{}{},
			"incompatibleAccelerators": []interface{}{},
			"targetAccelerator":        nil,
			"lastRestoreFailureTime":   nowRFC,
			"coldRestartCount":         coldCount,
			"lastColdRestartReason":    failErr.Error(),
			"currentNode":              "",
			"targetNode":               "",
			"preemptedNode":            avoidNode,
			"message":                  coldMsg,
		}
		applyClearedPreviousFields(coldFields)
		sm := a.updateHibernaut(postCtx, pod, coldFields, preempted)
		metrics.Default().RecordColdRestart("restore")
		events.Emit(postCtx, a.clientset, "hibernaut-agent", nodeName, corev1.EventTypeWarning, events.ReasonColdRestartFallback, coldMsg,
			a.eventRefsForPod(postCtx, pod, sm)...)
		a.persistWorkloadStateExcludingSnapshots(postCtx, pod, sm, containerName, lastSnapID, lastSnapBucket, prevSnapID, prevSnapBucket, "Migrating (ColdRestart)", excludedPrevIDs...)
		a.enqueueExpiredSnapshotsDeleteAsync(pod, expiredPrevRefs)
		if controllerlessPod {
			if pod.Annotations[annEntrypointContainer] != "true" && pod.Spec.RestartPolicy != corev1.RestartPolicyNever && !preempted {
				a.clearPodControlSentinelsBestEffort(postCtx, pod, containerID, containerName, true)
				a.requestRestoreUnlatch(string(pod.UID))
			}
		} else {
			a.disownAndDeletePod(postCtx, pod)
		}
		return
	}

	if !isPostRestoreCrash {
		if wantKernel, wantDriver, gotKernel, gotDriver, isStrictKD := extractStrictKernelOrDriverMismatches(failErr); isStrictKD {
			if a.isClusterWideKernelOrDriverSkew(opCtx, pod, wantKernel, wantDriver, gotKernel, gotDriver) {
				if prevSnapID != "" && prevSnapID != attemptedSnapID {
					if verifiedPrevBkt, ok, prevExpired, prevExpReason := a.evaluatePreviousSnapshotForFallback(opCtx, pod, prevSnapID, prevSnapBucket, containerName); ok {
						if verifiedPrevBkt != "" {
							prevSnapBucket = verifiedPrevBkt
						}
						if !a.snapshotManifestHasClusterWideKernelOrDriverSkew(opCtx, pod, prevSnapID, prevSnapBucket, containerName, gotKernel, gotDriver) {
							fbMsg := fmt.Sprintf("Snapshot %s kernel/driver mismatches all Ready GPU nodes (%v), while previous snapshot %s remains compatible; falling back immediately to %s",
								attemptedSnapID, failErr, prevSnapID, prevSnapID)
							if controllerlessPod {
								fbMsg = fmt.Sprintf("Snapshot %s kernel/driver mismatches all Ready GPU nodes (%v), while previous snapshot %s remains compatible; falling back in-place on controllerless pod %s to %s",
									attemptedSnapID, failErr, prevSnapID, pod.Name, prevSnapID)
							}
							sm := a.updateHibernaut(opCtx, pod, map[string]interface{}{
								"phase":                    "Migrating",
								"lastSnapshotID":           lastSnapID,
								"snapshotBucket":           lastSnapBucket,
								"previousSnapshotID":       prevSnapID,
								"previousSnapshotBucket":   prevSnapBucket,
								"inProgressSnapshotID":     "",
								"inProgressSnapshotBucket": "",
								"restoreTargetSnapshotID":  prevSnapID,
								"restoreAttempts":          int64(0),
								"restoreInterruptions":     int64(0),
								"postRestoreCrashCount":    int64(0),
								"activeRestoreSnapshotID":  "",
								"activeRestoreStartedAt":   "",
								"lastRestoreFailureTime":   nowRFC,
								"currentNode":              "",
								"targetNode":               "",
								"preemptedNode":            avoidNode,
								"message":                  fbMsg,
							}, preempted)
							a.persistWorkloadState(opCtx, pod, sm, containerName, lastSnapID, lastSnapBucket, prevSnapID, prevSnapBucket, "Migrating")
							if controllerlessPod {
								if !preempted {
									a.killPlaceholderChildrenBestEffort(opCtx, pod, containerID, containerName)
									a.clearPodControlSentinelsBestEffort(opCtx, pod, containerID, containerName, true)
									a.requestRestoreUnlatch(string(pod.UID))
								}
								return
							}
							a.disownAndDeletePod(opCtx, pod)
							return
						}
					} else if prevExpired {
						recordExpiredPrevious(prevSnapID, verifiedPrevBkt, prevExpReason)
					}
				}
				if getFallbackPolicy(pod) != workload.FallbackColdRestart {
					failMsg := fmt.Sprintf("Snapshot %s kernel/driver mismatches all matching Ready GPU nodes in cluster (%v); fallbackPolicy=Fail preserving snapshots in %s",
						attemptedSnapID, failErr, storageLabelForClient(a.gcsClient))
					a.writeRestoreFailedSentinelBestEffort(opCtx, pod, containerID, containerName, failMsg)
					failFields := map[string]interface{}{
						"phase":                    "Failed",
						"lastSnapshotID":           lastSnapID,
						"snapshotBucket":           lastSnapBucket,
						"previousSnapshotID":       prevSnapID,
						"previousSnapshotBucket":   prevSnapBucket,
						"inProgressSnapshotID":     "",
						"inProgressSnapshotBucket": "",
						"restoreTargetSnapshotID":  "",
						"exhaustedSnapshotID":      cmp.Or(lastSnapID, attemptedSnapID),
						"restoreAttempts":          prevAttempts + 1,
						"activeRestoreSnapshotID":  "",
						"activeRestoreStartedAt":   "",
						"lastRestoreFailureTime":   nowRFC,
						"currentNode":              "",
						"targetNode":               "",
						"message":                  failMsg,
					}
					applyClearedPreviousFields(failFields)
					sm := a.updateHibernaut(opCtx, pod, failFields, preempted)
					if len(excludedPrevIDs) > 0 {
						a.persistWorkloadStateExcludingSnapshots(opCtx, pod, sm, containerName, lastSnapID, lastSnapBucket, prevSnapID, prevSnapBucket, "Failed", excludedPrevIDs...)
						a.enqueueExpiredSnapshotsDeleteAsync(pod, expiredPrevRefs)
					}
					return
				}
				coldCount := a.getColdRestartCount(opCtx, pod) + 1
				a.clearSnapshotExitCountsForPod(pod)
				if pod.Annotations[annEntrypointContainer] != "true" {
					var prepErr error
					if controllerlessPod {
						prepTimeout := restoreContainerPollTimeout
						if prepTimeout <= 0 {
							prepTimeout = 45 * time.Second
						}
						prepCtx, cancelPrep := context.WithTimeout(context.WithoutCancel(ctx), prepTimeout+5*time.Second)
						prepErr = a.prepareControllerlessInPlaceColdRestart(prepCtx, pod, containerID, containerName, failErr.Error())
						cancelPrep()
					} else {
						cid := containerID
						if cid == "" && a.rt != nil {
							cid, _ = resolvePodContainerID(opCtx, a.rt, pod, containerName)
						}
						if cid != "" {
							prepErr = a.prepareInPlaceColdRestart(opCtx, pod, cid, failErr.Error(), false)
						} else {
							prepErr = fmt.Errorf("empty containerID")
						}
					}
					if prepErr == nil {
						postCtx, cancelPost := context.WithTimeout(context.WithoutCancel(ctx), 30*time.Second)
						defer cancelPost()
						coldMsg := fmt.Sprintf("Snapshot %s kernel/driver mismatches all matching Ready GPU nodes (%v); fallbackPolicy=ColdRestart started workload in-place from step 0 in %s",
							attemptedSnapID, failErr, duration)
						inPlaceFields := map[string]interface{}{
							"phase":                    "Running (ColdRestart)",
							"activePod":                pod.Name,
							"activePodUID":             string(pod.UID),
							"lastSnapshotID":           lastSnapID,
							"snapshotBucket":           lastSnapBucket,
							"previousSnapshotID":       prevSnapID,
							"previousSnapshotBucket":   prevSnapBucket,
							"inProgressSnapshotID":     "",
							"inProgressSnapshotBucket": "",
							"restoreTargetSnapshotID":  "",
							"exhaustedSnapshotID":      cmp.Or(lastSnapID, attemptedSnapID),
							"restoreAttempts":          int64(0),
							"restoreInterruptions":     int64(0),
							"postRestoreCrashCount":    int64(0),
							"activeRestoreSnapshotID":  "",
							"activeRestoreStartedAt":   "",
							"incompatibleRestoreNodes": []interface{}{},
							"incompatibleAccelerators": []interface{}{},
							"targetAccelerator":        nil,
							"lastRestoreFailureTime":   nowRFC,
							"coldRestartCount":         coldCount,
							"lastColdRestartReason":    failErr.Error(),
							"currentNode":              nodeName,
							"targetNode":               "",
							"preemptedNode":            "",
							"message":                  coldMsg,
						}
						applyClearedPreviousFields(inPlaceFields)
						sm := a.updateHibernaut(postCtx, pod, inPlaceFields, false)
						metrics.Default().RecordColdRestart("restore")
						events.Emit(postCtx, a.clientset, "hibernaut-agent", nodeName, corev1.EventTypeWarning, events.ReasonColdRestartFallback, coldMsg,
							a.eventRefsForPod(postCtx, pod, sm)...)
						a.persistWorkloadStateExcludingSnapshots(postCtx, pod, sm, containerName, lastSnapID, lastSnapBucket, prevSnapID, prevSnapBucket, "Running (ColdRestart)", excludedPrevIDs...)
						a.enqueueExpiredSnapshotsDeleteAsync(pod, expiredPrevRefs)
						return
					}
				}
				postCtx, cancelPost := context.WithTimeout(context.WithoutCancel(ctx), 30*time.Second)
				defer cancelPost()
				coldMsg := fmt.Sprintf("Snapshot %s kernel/driver mismatches all matching Ready GPU nodes after %s (%v); fallbackPolicy=ColdRestart recreating pod immediately from step 0",
					attemptedSnapID, duration, failErr)
				if controllerlessPod {
					isEntrypointOnly := pod.Annotations[annEntrypointContainer] == "true"
					coldMsg = fmt.Sprintf("Snapshot %s kernel/driver mismatches all matching Ready GPU nodes after %s (%v); controllerless pod %s cannot cold-restart in place and has no controller owner (failing placeholder without deleting pod)",
						attemptedSnapID, duration, failErr, pod.Name)
					if isEntrypointOnly || pod.Spec.RestartPolicy == corev1.RestartPolicyNever {
						a.clearPodControlSentinelsBestEffort(postCtx, pod, containerID, containerName, false)
						a.writeRestoreFailedSentinelBestEffort(postCtx, pod, containerID, containerName, coldMsg)
					}
				}
				coldFields := map[string]interface{}{
					"phase":                    "Migrating (ColdRestart)",
					"activePod":                "",
					"activePodUID":             "",
					"lastSnapshotID":           lastSnapID,
					"snapshotBucket":           lastSnapBucket,
					"previousSnapshotID":       prevSnapID,
					"previousSnapshotBucket":   prevSnapBucket,
					"inProgressSnapshotID":     "",
					"inProgressSnapshotBucket": "",
					"restoreTargetSnapshotID":  "",
					"exhaustedSnapshotID":      cmp.Or(lastSnapID, attemptedSnapID),
					"restoreAttempts":          int64(0),
					"restoreInterruptions":     int64(0),
					"postRestoreCrashCount":    int64(0),
					"activeRestoreSnapshotID":  "",
					"activeRestoreStartedAt":   "",
					"failedRestoreNodes":       toInterfaceSlice(failedNodes),
					"incompatibleRestoreNodes": []interface{}{},
					"incompatibleAccelerators": []interface{}{},
					"targetAccelerator":        nil,
					"lastRestoreFailureTime":   nowRFC,
					"coldRestartCount":         coldCount,
					"lastColdRestartReason":    failErr.Error(),
					"currentNode":              "",
					"targetNode":               "",
					"preemptedNode":            avoidNode,
					"message":                  coldMsg,
				}
				applyClearedPreviousFields(coldFields)
				sm := a.updateHibernaut(postCtx, pod, coldFields, preempted)
				metrics.Default().RecordColdRestart("restore")
				events.Emit(postCtx, a.clientset, "hibernaut-agent", nodeName, corev1.EventTypeWarning, events.ReasonColdRestartFallback, coldMsg,
					a.eventRefsForPod(postCtx, pod, sm)...)
				a.persistWorkloadStateExcludingSnapshots(postCtx, pod, sm, containerName, lastSnapID, lastSnapBucket, prevSnapID, prevSnapBucket, "Migrating (ColdRestart)", excludedPrevIDs...)
				a.enqueueExpiredSnapshotsDeleteAsync(pod, expiredPrevRefs)
				if controllerlessPod {
					if pod.Annotations[annEntrypointContainer] != "true" && pod.Spec.RestartPolicy != corev1.RestartPolicyNever && !preempted {
						a.clearPodControlSentinelsBestEffort(postCtx, pod, containerID, containerName, true)
						a.requestRestoreUnlatch(string(pod.UID))
					}
				} else {
					a.disownAndDeletePod(postCtx, pod)
				}
				return
			}
		}
	}

	if !isPostRestoreCrash && isIncompatibleOrStuckRestoreError(failErr) {
		incompatNodes = appendUniqueBoundedStrings(incompatNodes, nodeName, 16)
		if isGPUModelOrNVSwitchIncompatibleError(failErr) {
			if targetAccel == "" {
				targetAccel = inferTargetAcceleratorFromIncompatibleError(failErr)
			}
			if accel := a.currentNodeGKEAccelerator(opCtx); accel != "" {
				incompatAccels = appendUniqueBoundedStrings(incompatAccels, accel, 16)
				if mapGKEAcceleratorToProductName(accel) == "" {
					a.emitUnrecognizedAcceleratorWarningOnce(opCtx, pod, nil, "incompat-accel|"+nodeName+"|"+accel,
						fmt.Sprintf("Node %s carries unrecognized cloud.google.com/gke-accelerator label %q during GPU restore compatibility mismatch (%v); recorded in status.incompatibleAccelerators", nodeName, accel, failErr))
				}
			} else {
				a.emitUnrecognizedAcceleratorWarningOnce(opCtx, pod, nil, "missing-accel|"+nodeName,
					fmt.Sprintf("Node %s has no cloud.google.com/gke-accelerator label during GPU restore compatibility mismatch (%v); unable to populate status.incompatibleAccelerators", nodeName, failErr))
			}
		}
	} else {
		failedNodes = appendUniqueBoundedStrings(failedNodes, nodeName, 8)
	}

	var targetAccelField interface{}
	if targetAccel != "" {
		targetAccelField = targetAccel
	}

	maxAttempts := int64(parsePositiveIntEnv("HIBERNAUT_MAX_RESTORE_ATTEMPTS_PER_SNAPSHOT", 2))
	attempts := prevAttempts + 1
	nextCrashCount := prevCrashCount
	if isPostRestoreCrash {
		nextCrashCount = prevCrashCount + 1
		if nextCrashCount > attempts {
			attempts = nextCrashCount
		}
	}
	backoff := computeRestoreBackoffDuration(attempts)

	// 1. Retry the current target snapshot (N or N-1) when attempts < maxAttempts.
	if attempts < maxAttempts {
		nextTarget := ""
		if attemptedSnapID != "" && attemptedSnapID != lastSnapID {
			nextTarget = attemptedSnapID
		}
		retryMsg := fmt.Sprintf("Restore attempt %d/%d of snapshot %s failed on node %s (%v); retrying in a replacement pod after %s backoff",
			attempts, maxAttempts, attemptedSnapID, nodeName, failErr, backoff)
		if controllerlessPod {
			if !isPostRestoreCrash && !preempted {
				retryMsg = fmt.Sprintf("Restore attempt %d/%d of snapshot %s failed on controllerless pod %s on node %s (%v); retrying in place after %s backoff",
					attempts, maxAttempts, attemptedSnapID, pod.Name, nodeName, failErr, backoff)
			} else {
				retryMsg = fmt.Sprintf("Restore attempt %d/%d of snapshot %s failed on controllerless pod %s on node %s (%v); retaining snapshot without deleting pod (no controller owner)",
					attempts, maxAttempts, attemptedSnapID, pod.Name, nodeName, failErr)
			}
		}
		a.log.Info("Scheduling bounded restore retry (committed snapshots preserved)",
			"pod", pod.Name, "snapshotID", attemptedSnapID, "attempt", attempts, "maxAttempts", maxAttempts, "backoff", backoff.String(), "controllerless", controllerlessPod)
		sm := a.updateHibernaut(opCtx, pod, map[string]interface{}{
			"phase":                    "Migrating",
			"lastSnapshotID":           lastSnapID,
			"snapshotBucket":           lastSnapBucket,
			"previousSnapshotID":       prevSnapID,
			"previousSnapshotBucket":   prevSnapBucket,
			"inProgressSnapshotID":     "",
			"inProgressSnapshotBucket": "",
			"restoreTargetSnapshotID":  nextTarget,
			"restoreAttempts":          attempts,
			"restoreInterruptions":     nextInterruptions,
			"postRestoreCrashCount":    nextCrashCount,
			"activeRestoreSnapshotID":  "",
			"activeRestoreStartedAt":   "",
			"failedRestoreNodes":       toInterfaceSlice(failedNodes),
			"incompatibleRestoreNodes": toInterfaceSlice(incompatNodes),
			"incompatibleAccelerators": toInterfaceSlice(incompatAccels),
			"targetAccelerator":        targetAccelField,
			"lastRestoreFailureTime":   nowRFC,
			"currentNode":              "",
			"targetNode":               "",
			"preemptedNode":            avoidNode,
			"message":                  retryMsg,
		}, preempted)
		a.persistWorkloadState(opCtx, pod, sm, containerName, lastSnapID, lastSnapBucket, prevSnapID, prevSnapBucket, "Migrating")
		if controllerlessPod {
			if !preempted {
				if !isPostRestoreCrash {
					a.killPlaceholderChildrenBestEffort(opCtx, pod, containerID, containerName)
					a.clearPodControlSentinelsBestEffort(opCtx, pod, containerID, containerName, true)
					sleepCtx, cancelSleep := context.WithTimeout(context.WithoutCancel(ctx), max(30*time.Second, backoff+5*time.Second))
					_ = restoreBackoffSleepFn(sleepCtx, backoff)
					cancelSleep()
					a.requestRestoreUnlatch(string(pod.UID))
				} else if pod.Spec.RestartPolicy != corev1.RestartPolicyNever {
					sleepCtx, cancelSleep := context.WithTimeout(context.WithoutCancel(ctx), max(30*time.Second, backoff+5*time.Second))
					_ = restoreBackoffSleepFn(sleepCtx, backoff)
					cancelSleep()
					postCtx, cancelPost := context.WithTimeout(context.WithoutCancel(ctx), 30*time.Second)
					clearErr := a.clearPodRestoreDoneForRetry(postCtx, pod, containerID, containerName)
					cancelPost()
					if clearErr != nil {
						a.markPendingClearRestoreDone(string(pod.UID), restoredPodExitKey(pod))
					}
				}
			}
			return
		}
		sleepCtx, cancelSleep := context.WithTimeout(context.WithoutCancel(ctx), max(30*time.Second, backoff+5*time.Second))
		_ = restoreBackoffSleepFn(sleepCtx, backoff)
		cancelSleep()
		postCtx, cancelPost := context.WithTimeout(context.WithoutCancel(ctx), 30*time.Second)
		defer cancelPost()
		a.disownAndDeletePod(postCtx, pod)
		return
	}

	// 2. Snapshot N exhausted maxAttempts: fall back to committed N-1 (previousSnapshotID) if available.
	if prevSnapID != "" && prevSnapID != attemptedSnapID {
		if verifiedPrevBkt, ok, prevExpired, prevExpReason := a.evaluatePreviousSnapshotForFallback(opCtx, pod, prevSnapID, prevSnapBucket, containerName); ok {
			if verifiedPrevBkt != "" {
				prevSnapBucket = verifiedPrevBkt
			}
			fbMsg := fmt.Sprintf("Snapshot %s exhausted %d restore attempts (%v); falling back to previous committed snapshot %s after %s backoff",
				attemptedSnapID, attempts, failErr, prevSnapID, backoff)
			if controllerlessPod {
				if !isPostRestoreCrash && !preempted {
					fbMsg = fmt.Sprintf("Snapshot %s exhausted %d restore attempts (%v); falling back in-place on controllerless pod %s to previous committed snapshot %s after %s backoff",
						attemptedSnapID, attempts, failErr, pod.Name, prevSnapID, backoff)
				} else {
					fbMsg = fmt.Sprintf("Snapshot %s exhausted %d restore attempts on controllerless pod %s (%v); targeting previous committed snapshot %s without deleting pod (no controller owner)",
						attemptedSnapID, attempts, pod.Name, failErr, prevSnapID)
				}
			}
			a.log.Info("Falling back from exhausted snapshot N to previous committed snapshot N-1 (both snapshots preserved in GCS)",
				"pod", pod.Name, "exhaustedN", attemptedSnapID, "fallbackPreviousSnapshotID", prevSnapID, "backoff", backoff.String(), "controllerless", controllerlessPod)
			sm := a.updateHibernaut(opCtx, pod, map[string]interface{}{
				"phase":                    "Migrating",
				"lastSnapshotID":           lastSnapID,
				"snapshotBucket":           lastSnapBucket,
				"previousSnapshotID":       prevSnapID,
				"previousSnapshotBucket":   prevSnapBucket,
				"inProgressSnapshotID":     "",
				"inProgressSnapshotBucket": "",
				"restoreTargetSnapshotID":  prevSnapID,
				"restoreAttempts":          int64(0),
				"restoreInterruptions":     int64(0),
				"postRestoreCrashCount":    int64(0),
				"activeRestoreSnapshotID":  "",
				"activeRestoreStartedAt":   "",
				"failedRestoreNodes":       toInterfaceSlice(failedNodes),
				"incompatibleRestoreNodes": toInterfaceSlice(incompatNodes),
				"incompatibleAccelerators": toInterfaceSlice(incompatAccels),
				"targetAccelerator":        targetAccelField,
				"lastRestoreFailureTime":   nowRFC,
				"currentNode":              "",
				"targetNode":               "",
				"preemptedNode":            avoidNode,
				"message":                  fbMsg,
			}, preempted)
			a.persistWorkloadState(opCtx, pod, sm, containerName, lastSnapID, lastSnapBucket, prevSnapID, prevSnapBucket, "Migrating")
			if controllerlessPod {
				if !preempted {
					if !isPostRestoreCrash {
						a.killPlaceholderChildrenBestEffort(opCtx, pod, containerID, containerName)
						a.clearPodControlSentinelsBestEffort(opCtx, pod, containerID, containerName, true)
						sleepCtx, cancelSleep := context.WithTimeout(context.WithoutCancel(ctx), max(30*time.Second, backoff+5*time.Second))
						_ = restoreBackoffSleepFn(sleepCtx, backoff)
						cancelSleep()
						a.requestRestoreUnlatch(string(pod.UID))
					} else if pod.Spec.RestartPolicy != corev1.RestartPolicyNever {
						sleepCtx, cancelSleep := context.WithTimeout(context.WithoutCancel(ctx), max(30*time.Second, backoff+5*time.Second))
						_ = restoreBackoffSleepFn(sleepCtx, backoff)
						cancelSleep()
						postCtx, cancelPost := context.WithTimeout(context.WithoutCancel(ctx), 30*time.Second)
						clearErr := a.clearPodRestoreDoneForRetry(postCtx, pod, containerID, containerName)
						cancelPost()
						if clearErr != nil {
							a.markPendingClearRestoreDone(string(pod.UID), restoredPodExitKey(pod))
						}
					}
				}
				return
			}
			sleepCtx, cancelSleep := context.WithTimeout(context.WithoutCancel(ctx), max(30*time.Second, backoff+5*time.Second))
			_ = restoreBackoffSleepFn(sleepCtx, backoff)
			cancelSleep()
			postCtx, cancelPost := context.WithTimeout(context.WithoutCancel(ctx), 30*time.Second)
			defer cancelPost()
			a.disownAndDeletePod(postCtx, pod)
			return
		} else if prevExpired {
			recordExpiredPrevious(prevSnapID, verifiedPrevBkt, prevExpReason)
		}
	}

	// 3. All available snapshots exhausted: apply FallbackFail or FallbackColdRestart WITHOUT deleting snapshots.
	if getFallbackPolicy(pod) != workload.FallbackColdRestart {
		failMsg := fmt.Sprintf("Restore exhausted %d attempts on snapshot %s (%v); fallbackPolicy=Fail preserving snapshots in %s",
			attempts, attemptedSnapID, failErr, storageLabelForClient(a.gcsClient))
		if !isPostRestoreCrash || controllerlessPod {
			if controllerlessPod {
				a.clearPodControlSentinelsBestEffort(opCtx, pod, containerID, containerName, false)
			}
			a.writeRestoreFailedSentinelBestEffort(opCtx, pod, containerID, containerName, failMsg)
		}
		failFields := map[string]interface{}{
			"phase":                    "Failed",
			"lastSnapshotID":           lastSnapID,
			"snapshotBucket":           lastSnapBucket,
			"previousSnapshotID":       prevSnapID,
			"previousSnapshotBucket":   prevSnapBucket,
			"inProgressSnapshotID":     "",
			"inProgressSnapshotBucket": "",
			"restoreTargetSnapshotID":  "",
			"exhaustedSnapshotID":      cmp.Or(lastSnapID, attemptedSnapID),
			"restoreAttempts":          attempts,
			"restoreInterruptions":     nextInterruptions,
			"postRestoreCrashCount":    nextCrashCount,
			"activeRestoreSnapshotID":  "",
			"activeRestoreStartedAt":   "",
			"failedRestoreNodes":       toInterfaceSlice(failedNodes),
			"incompatibleRestoreNodes": toInterfaceSlice(incompatNodes),
			"incompatibleAccelerators": toInterfaceSlice(incompatAccels),
			"targetAccelerator":        targetAccelField,
			"lastRestoreFailureTime":   nowRFC,
			"currentNode":              "",
			"targetNode":               "",
			"message":                  failMsg,
		}
		applyClearedPreviousFields(failFields)
		sm := a.updateHibernaut(opCtx, pod, failFields, preempted)
		if len(excludedPrevIDs) > 0 {
			a.persistWorkloadStateExcludingSnapshots(opCtx, pod, sm, containerName, lastSnapID, lastSnapBucket, prevSnapID, prevSnapBucket, "Failed", excludedPrevIDs...)
			a.enqueueExpiredSnapshotsDeleteAsync(pod, expiredPrevRefs)
		}
		return
	}

	coldCount := a.getColdRestartCount(opCtx, pod) + 1
	metricReason := "restore"
	if isPostRestoreCrash {
		metricReason = "post_restore_crash"
	}
	a.clearSnapshotExitCountsForPod(pod)

	if controllerlessPod {
		isEntrypointOnly := pod.Annotations[annEntrypointContainer] == "true"
		if !isEntrypointOnly {
			prepTimeout := restoreContainerPollTimeout
			if prepTimeout <= 0 {
				prepTimeout = 45 * time.Second
			}
			prepCtx, cancelPrep := context.WithTimeout(context.WithoutCancel(ctx), prepTimeout+5*time.Second)
			prepErr := a.prepareControllerlessInPlaceColdRestart(prepCtx, pod, containerID, containerName, failErr.Error())
			cancelPrep()
			if prepErr == nil {
				postCtx, cancelPost := context.WithTimeout(context.WithoutCancel(ctx), 30*time.Second)
				defer cancelPost()
				coldMsg := fmt.Sprintf("Restore of snapshot %s exhausted %d attempts after %s (%v); fallbackPolicy=ColdRestart started controllerless pod %s in-place from step 0 while retaining snapshots in %s",
					attemptedSnapID, attempts, duration, failErr, pod.Name, storageLabelForClient(a.gcsClient))
				inPlaceFields := map[string]interface{}{
					"phase":                    "Running (ColdRestart)",
					"activePod":                pod.Name,
					"activePodUID":             string(pod.UID),
					"lastSnapshotID":           lastSnapID,
					"snapshotBucket":           lastSnapBucket,
					"previousSnapshotID":       prevSnapID,
					"previousSnapshotBucket":   prevSnapBucket,
					"inProgressSnapshotID":     "",
					"inProgressSnapshotBucket": "",
					"restoreTargetSnapshotID":  "",
					"exhaustedSnapshotID":      cmp.Or(lastSnapID, attemptedSnapID),
					"restoreAttempts":          int64(0),
					"restoreInterruptions":     int64(0),
					"postRestoreCrashCount":    int64(0),
					"activeRestoreSnapshotID":  "",
					"activeRestoreStartedAt":   "",
					"failedRestoreNodes":       toInterfaceSlice(failedNodes),
					"incompatibleRestoreNodes": []interface{}{},
					"incompatibleAccelerators": []interface{}{},
					"targetAccelerator":        nil,
					"lastRestoreFailureTime":   nowRFC,
					"coldRestartCount":         coldCount,
					"lastColdRestartReason":    failErr.Error(),
					"currentNode":              nodeName,
					"targetNode":               "",
					"preemptedNode":            "",
					"message":                  coldMsg,
				}
				applyClearedPreviousFields(inPlaceFields)
				sm := a.updateHibernaut(postCtx, pod, inPlaceFields, false)
				metrics.Default().RecordColdRestart(metricReason)
				events.Emit(postCtx, a.clientset, "hibernaut-agent", nodeName, corev1.EventTypeWarning, events.ReasonColdRestartFallback, coldMsg,
					a.eventRefsForPod(postCtx, pod, sm)...)
				a.persistWorkloadStateExcludingSnapshots(postCtx, pod, sm, containerName, lastSnapID, lastSnapBucket, prevSnapID, prevSnapBucket, "Running (ColdRestart)", excludedPrevIDs...)
				a.enqueueExpiredSnapshotsDeleteAsync(pod, expiredPrevRefs)
				return
			}
		}
		postCtx, cancelPost := context.WithTimeout(context.WithoutCancel(ctx), 30*time.Second)
		defer cancelPost()
		coldMsg := fmt.Sprintf("Restore of snapshot %s exhausted %d attempts after %s on controllerless pod %s (%v); cannot cold-restart in place and no controller owner exists to recreate pod (retaining snapshots in %s without deleting pod)",
			attemptedSnapID, attempts, duration, pod.Name, failErr, storageLabelForClient(a.gcsClient))
		if isEntrypointOnly || pod.Spec.RestartPolicy == corev1.RestartPolicyNever {
			a.clearPodControlSentinelsBestEffort(postCtx, pod, containerID, containerName, false)
			a.writeRestoreFailedSentinelBestEffort(postCtx, pod, containerID, containerName, coldMsg)
		}
		coldFields := map[string]interface{}{
			"phase":                    "Migrating (ColdRestart)",
			"activePod":                "",
			"activePodUID":             "",
			"lastSnapshotID":           lastSnapID,
			"snapshotBucket":           lastSnapBucket,
			"previousSnapshotID":       prevSnapID,
			"previousSnapshotBucket":   prevSnapBucket,
			"inProgressSnapshotID":     "",
			"inProgressSnapshotBucket": "",
			"restoreTargetSnapshotID":  "",
			"exhaustedSnapshotID":      cmp.Or(lastSnapID, attemptedSnapID),
			"restoreAttempts":          int64(0),
			"restoreInterruptions":     int64(0),
			"postRestoreCrashCount":    int64(0),
			"activeRestoreSnapshotID":  "",
			"activeRestoreStartedAt":   "",
			"failedRestoreNodes":       toInterfaceSlice(failedNodes),
			"incompatibleRestoreNodes": []interface{}{},
			"incompatibleAccelerators": []interface{}{},
			"targetAccelerator":        nil,
			"lastRestoreFailureTime":   nowRFC,
			"coldRestartCount":         coldCount,
			"lastColdRestartReason":    failErr.Error(),
			"currentNode":              "",
			"targetNode":               "",
			"preemptedNode":            avoidNode,
			"message":                  coldMsg,
		}
		applyClearedPreviousFields(coldFields)
		sm := a.updateHibernaut(postCtx, pod, coldFields, preempted)
		metrics.Default().RecordColdRestart(metricReason)
		events.Emit(postCtx, a.clientset, "hibernaut-agent", nodeName, corev1.EventTypeWarning, events.ReasonColdRestartFallback, coldMsg,
			a.eventRefsForPod(postCtx, pod, sm)...)
		a.persistWorkloadStateExcludingSnapshots(postCtx, pod, sm, containerName, lastSnapID, lastSnapBucket, prevSnapID, prevSnapBucket, "Migrating (ColdRestart)", excludedPrevIDs...)
		a.enqueueExpiredSnapshotsDeleteAsync(pod, expiredPrevRefs)
		if !isEntrypointOnly && pod.Spec.RestartPolicy != corev1.RestartPolicyNever && !preempted {
			if !isPostRestoreCrash {
				a.clearPodControlSentinelsBestEffort(postCtx, pod, containerID, containerName, true)
				a.requestRestoreUnlatch(string(pod.UID))
			} else if clearErr := a.clearPodRestoreDoneForRetry(postCtx, pod, containerID, containerName); clearErr != nil {
				a.markPendingClearRestoreDone(string(pod.UID), restoredPodExitKey(pod))
			}
		}
		return
	}

	coldMsg := fmt.Sprintf("Restore of snapshot %s exhausted %d attempts after %s (%v); fallbackPolicy=ColdRestart recreating pod from step 0 while retaining snapshots in %s",
		attemptedSnapID, attempts, duration, failErr, storageLabelForClient(a.gcsClient))
	a.log.Info("Triggering ColdRestart pod recreation after exhausting available snapshot retries (snapshots preserved in GCS)",
		"pod", pod.Name,
		"exhaustedSnapshotID", lastSnapID,
		"previousSnapshotID", prevSnapID,
		"coldRestartCount", coldCount,
		"backoff", backoff.String(),
		"reason", failErr.Error(),
	)
	coldFields := map[string]interface{}{
		"phase":                    "Migrating (ColdRestart)",
		"activePod":                "",
		"activePodUID":             "",
		"lastSnapshotID":           lastSnapID,
		"snapshotBucket":           lastSnapBucket,
		"previousSnapshotID":       prevSnapID,
		"previousSnapshotBucket":   prevSnapBucket,
		"inProgressSnapshotID":     "",
		"inProgressSnapshotBucket": "",
		"restoreTargetSnapshotID":  "",
		"exhaustedSnapshotID":      cmp.Or(lastSnapID, attemptedSnapID),
		"restoreAttempts":          int64(0),
		"restoreInterruptions":     int64(0),
		"postRestoreCrashCount":    int64(0),
		"activeRestoreSnapshotID":  "",
		"activeRestoreStartedAt":   "",
		"failedRestoreNodes":       toInterfaceSlice(failedNodes),
		"incompatibleRestoreNodes": []interface{}{},
		"incompatibleAccelerators": []interface{}{},
		"targetAccelerator":        nil,
		"lastRestoreFailureTime":   nowRFC,
		"coldRestartCount":         coldCount,
		"lastColdRestartReason":    failErr.Error(),
		"currentNode":              "",
		"targetNode":               "",
		"preemptedNode":            avoidNode,
		"message":                  coldMsg,
	}
	applyClearedPreviousFields(coldFields)
	sm := a.updateHibernaut(opCtx, pod, coldFields, preempted)
	metrics.Default().RecordColdRestart(metricReason)
	events.Emit(opCtx, a.clientset, "hibernaut-agent", nodeName, corev1.EventTypeWarning, events.ReasonColdRestartFallback, coldMsg,
		a.eventRefsForPod(opCtx, pod, sm)...)
	a.persistWorkloadStateExcludingSnapshots(opCtx, pod, sm, containerName, lastSnapID, lastSnapBucket, prevSnapID, prevSnapBucket, "Migrating (ColdRestart)", excludedPrevIDs...)
	a.enqueueExpiredSnapshotsDeleteAsync(pod, expiredPrevRefs)
	sleepCtx, cancelSleep := context.WithTimeout(context.WithoutCancel(ctx), max(30*time.Second, backoff+5*time.Second))
	_ = restoreBackoffSleepFn(sleepCtx, backoff)
	cancelSleep()
	postCtx, cancelPost := context.WithTimeout(context.WithoutCancel(ctx), 30*time.Second)
	defer cancelPost()
	a.disownAndDeletePod(postCtx, pod)
}

func (a *HibernautAgent) eventRefsForPod(ctx context.Context, pod *corev1.Pod, sm *unstructured.Unstructured) []events.ObjectRef {
	var refs []events.ObjectRef
	if pod != nil {
		refs = append(refs, events.RefFromPod(pod))
	}
	if sm != nil {
		refs = append(refs, events.RefFromUnstructured(sm, "hibernaut.gke.io/v1alpha1", "Hibernaut"))
		for _, or := range sm.GetOwnerReferences() {
			refs = append(refs, events.ObjectRef{
				APIVersion: or.APIVersion,
				Kind:       or.Kind,
				Namespace:  sm.GetNamespace(),
				Name:       or.Name,
				UID:        or.UID,
			})
		}
		return refs
	}
	if pod != nil && a != nil && a.dynClient != nil {
		if target, ok := resolvePodMigrationTarget(pod); ok && target.HibernautName != "" {
			if fetched, err := a.dynClient.Resource(hibernautGVR).Namespace(pod.Namespace).Get(ctx, target.HibernautName, metav1.GetOptions{}); err == nil {
				refs = append(refs, events.RefFromUnstructured(fetched, "hibernaut.gke.io/v1alpha1", "Hibernaut"))
				for _, or := range fetched.GetOwnerReferences() {
					refs = append(refs, events.ObjectRef{
						APIVersion: or.APIVersion,
						Kind:       or.Kind,
						Namespace:  fetched.GetNamespace(),
						Name:       or.Name,
						UID:        or.UID,
					})
				}
			}
		}
	}
	return refs
}

func podHostNamespacesDetail(pod *corev1.Pod) string {
	if pod == nil {
		return ""
	}
	var shared []string
	if pod.Spec.HostNetwork {
		shared = append(shared, "hostNetwork=true")
	}
	if pod.Spec.HostPID {
		shared = append(shared, "hostPID=true")
	}
	if pod.Spec.HostIPC {
		shared = append(shared, "hostIPC=true")
	}
	return strings.Join(shared, ", ")
}

func isUnsupportedAgentPod(pod *corev1.Pod) bool {
	if pod == nil {
		return false
	}
	if isSlurm, _ := workload.IsSlurmPod(pod); isSlurm {
		return true
	}
	if podHostNamespacesDetail(pod) != "" {
		return true
	}
	if isPriv, _ := workload.HasPrivilegedContainer(pod); isPriv {
		return true
	}
	if bypass, _ := workload.PodRequiresSecurityBypass(pod); bypass {
		return true
	}
	return false
}

func (a *HibernautAgent) shouldLogUnsupportedAgentPod(pod *corev1.Pod, phase string) bool {
	if a == nil || pod == nil {
		return false
	}
	if phase != "reconcile" && phase != "capture-intent" {
		return true
	}
	podID := cmp.Or(strings.TrimSpace(string(pod.UID)), pod.Namespace+"/"+pod.Name)
	key := podID + "|" + phase
	now := time.Now()
	a.mu.Lock()
	defer a.mu.Unlock()
	if a.loggedUnsupportedPods == nil {
		a.loggedUnsupportedPods = make(map[string]time.Time)
	}
	if len(a.loggedUnsupportedPods) > 512 {
		clear(a.loggedUnsupportedPods)
	}
	if last, seen := a.loggedUnsupportedPods[key]; seen && now.Sub(last) < time.Hour {
		return false
	}
	a.loggedUnsupportedPods[key] = now
	return true
}

func (a *HibernautAgent) emitUnsupportedPodWarningEventOnce(pod *corev1.Pod, reason, message string) {
	if a == nil || a.clientset == nil || pod == nil || strings.TrimSpace(reason) == "" {
		return
	}
	podID := cmp.Or(strings.TrimSpace(string(pod.UID)), pod.Namespace+"/"+pod.Name)
	key := "event|" + podID + "|" + reason
	now := time.Now()
	a.mu.Lock()
	if a.loggedUnsupportedPods == nil {
		a.loggedUnsupportedPods = make(map[string]time.Time)
	}
	if len(a.loggedUnsupportedPods) > 512 {
		clear(a.loggedUnsupportedPods)
	}
	if last, seen := a.loggedUnsupportedPods[key]; seen && now.Sub(last) < time.Hour {
		a.mu.Unlock()
		return
	}
	a.loggedUnsupportedPods[key] = now
	a.mu.Unlock()

	evCtx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
	defer cancel()
	events.Emit(evCtx, a.clientset, "hibernaut-agent", a.effectiveNodeName(), corev1.EventTypeWarning, reason, message,
		a.eventRefsForPod(evCtx, pod, nil)...)
}

func (a *HibernautAgent) refuseUnsupportedAgentPod(pod *corev1.Pod, phase string) bool {
	if pod == nil {
		return false
	}
	if isSlurm, detail := workload.IsSlurmPod(pod); isSlurm {
		if a.shouldLogUnsupportedAgentPod(pod, phase) {
			a.log.Info("Skipping unsupported Slurm pod in defense-in-depth preflight; agent performs no Slurm action",
				"pod", pod.Name,
				"namespace", pod.Namespace,
				"phase", phase,
				"detail", detail,
			)
		}
		return true
	}
	if hostDetail := podHostNamespacesDetail(pod); hostDetail != "" {
		if a.shouldLogUnsupportedAgentPod(pod, phase) {
			a.log.Info("Skipping unsupported host-namespace pod in defense-in-depth preflight",
				"pod", pod.Name,
				"namespace", pod.Namespace,
				"phase", phase,
				"detail", hostDetail,
			)
		}
		a.emitUnsupportedPodWarningEventOnce(pod, events.ReasonHostNamespaceUnsupported,
			fmt.Sprintf("Refused Hibernaut checkpoint/restore for pod %s/%s sharing host namespaces (%s)", pod.Namespace, pod.Name, hostDetail))
		return true
	}
	if isPriv, cname := workload.HasPrivilegedContainer(pod); isPriv {
		if a.shouldLogUnsupportedAgentPod(pod, phase) {
			a.log.Info("Skipping unsupported privileged container pod in defense-in-depth preflight",
				"pod", pod.Name,
				"namespace", pod.Namespace,
				"phase", phase,
				"container", cname,
			)
		}
		a.emitUnsupportedPodWarningEventOnce(pod, events.ReasonPrivilegedUnsupported,
			fmt.Sprintf("Refused Hibernaut checkpoint/restore for pod %s/%s running privileged container %q", pod.Namespace, pod.Name, cname))
		return true
	}
	if bypass, reason := workload.PodRequiresSecurityBypass(pod); bypass {
		if a.shouldLogUnsupportedAgentPod(pod, phase) {
			a.log.Info("Skipping unsupported security-bypass pod in defense-in-depth preflight",
				"pod", pod.Name,
				"namespace", pod.Namespace,
				"phase", phase,
				"reason", reason,
			)
		}
		a.emitUnsupportedPodWarningEventOnce(pod, events.ReasonUnsupportedWorkload,
			fmt.Sprintf("Refused Hibernaut checkpoint/restore for pod %s/%s: %s", pod.Namespace, pod.Name, reason))
		return true
	}
	return false
}

func regularSentinelExists(path string) bool {
	if strings.TrimSpace(path) == "" {
		return false
	}
	fd, err := unix.Open(path, unix.O_RDONLY|unix.O_NOFOLLOW|unix.O_NONBLOCK|unix.O_CLOEXEC, 0)
	if err != nil {
		return false
	}
	f := os.NewFile(uintptr(fd), path)
	if f == nil {
		_ = unix.Close(fd)
		return false
	}
	defer f.Close()
	info, sErr := f.Stat()
	return sErr == nil && info.Mode().IsRegular()
}

func parseSelfCgroupRelPaths(raw string) []string {
	var out []string
	for _, line := range strings.Split(raw, "\n") {
		line = strings.TrimSpace(line)
		if line == "" {
			continue
		}
		first := strings.IndexByte(line, ':')
		if first < 0 {
			continue
		}
		rest := line[first+1:]
		second := strings.IndexByte(rest, ':')
		if second < 0 {
			continue
		}
		cgPath := strings.TrimSpace(rest[second+1:])
		cgPath = strings.TrimSuffix(cgPath, " (deleted)")
		norm := normalizeCgroupRelPath(cgPath)
		if norm != "" && norm != "." && !slices.Contains(out, norm) {
			out = append(out, norm)
		}
	}
	return out
}

func isSafeTargetContainerCgroup(cgRel string) bool {
	trimmed := strings.TrimSpace(cgRel)
	if trimmed == "" || trimmed == "/" || trimmed == "." {
		return false
	}
	for _, seg := range strings.Split(trimmed, "/") {
		if seg == "." || seg == ".." {
			return false
		}
	}
	norm := normalizeCgroupRelPath(trimmed)
	if norm == "" || norm == "." {
		return false
	}
	hostRoot := filepath.Clean(strings.TrimSpace(hostCgroupRootPath))
	if hostRoot == "" || hostRoot == "." {
		return false
	}
	fullTarget := filepath.Clean(filepath.Join(hostRoot, norm))
	if fullTarget == hostRoot || !strings.HasPrefix(fullTarget, hostRoot+string(filepath.Separator)) {
		return false
	}
	selfPath := strings.TrimSpace(agentSelfCgroupFilePath)
	if selfPath != "" {
		if rawSelf, err := os.ReadFile(selfPath); err == nil {
			for _, selfRel := range parseSelfCgroupRelPaths(string(rawSelf)) {
				if norm == selfRel || strings.HasPrefix(selfRel, norm+"/") {
					return false
				}
			}
		}
	}
	return true
}

func (a *HibernautAgent) forceKillUnsafeCheckpointedContainer(ctx context.Context, pod *corev1.Pod, containerID string, checkpointErr error) {
	podName := ""
	if pod != nil {
		podName = pod.Name
	}
	killCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), 15*time.Second)
	defer cancel()

	hostPID := 0
	if a.rt != nil && containerID != "" {
		if pid, _, rErr := a.rt.ResolveContainer(killCtx, containerID); rErr == nil && pid > 0 {
			hostPID = pid
		}
	}
	if hostPID > 0 && resolveCgroupRootFromHostPIDFn != nil {
		if cgRel, cgErr := resolveCgroupRootFromHostPIDFn(hostPID); cgErr == nil && strings.TrimSpace(cgRel) != "" {
			if isSafeTargetContainerCgroup(cgRel) {
				freezePath := filepath.Join(hostCgroupRootPath, normalizeCgroupRelPath(cgRel), "cgroup.freeze")
				if wErr := os.WriteFile(freezePath, []byte("0"), 0o644); wErr != nil && !os.IsNotExist(wErr) {
					a.log.Error(wErr, "Best-effort cgroup unfreeze failed before force-terminating container",
						"pod", podName, "containerID", containerID, "freezePath", freezePath)
				}
			} else {
				a.log.Info("Refusing cgroup.freeze write for unsafe or self/ancestor target cgroup",
					"pod", podName, "containerID", containerID, "cgroupRel", cgRel)
			}
		}
	}
	if a.rt != nil && containerID != "" {
		if termErr := a.rt.TerminateContainer(killCtx, containerID); termErr != nil {
			a.log.Error(termErr, "Runtime TerminateContainer failed after unsafe checkpoint failure",
				"pod", podName, "containerID", containerID)
		}
	}
	if hostPID > 0 && sigkillHostPIDFn != nil {
		if kErr := sigkillHostPIDFn(hostPID); kErr != nil && kErr != syscall.ESRCH {
			a.log.Error(kErr, "Direct SIGKILL to container init PID failed after unsafe checkpoint failure",
				"pod", podName, "hostPID", hostPID)
		}
	}
	a.log.Info("Force-terminated container after unsafe checkpoint failure",
		"pod", podName,
		"containerID", containerID,
		"hostPID", hostPID,
		"checkpointErr", checkpointErr,
	)
}

type capturedHostPID struct {
	pid       int
	startTime uint64
	cgroupRel string
	isInit    bool
}

func normalizeCgroupRelPath(rel string) string {
	return strings.Trim(strings.TrimSpace(rel), "/")
}

func defaultReadHostPIDStartTime(pid int) (uint64, bool) {
	if pid <= 0 {
		return 0, false
	}
	procRoot := strings.TrimSpace(agentProcRootPath)
	var candidates []string
	if procRoot != "" {
		candidates = append(candidates, filepath.Join(procRoot, strconv.Itoa(pid), "stat"))
	}
	candidates = append(candidates, filepath.Join("/proc", strconv.Itoa(pid), "stat"))
	for _, statPath := range candidates {
		rawBytes, err := os.ReadFile(statPath)
		if err != nil {
			continue
		}
		raw := string(rawBytes)
		lastParen := strings.LastIndexByte(raw, ')')
		if lastParen < 0 || lastParen+1 >= len(raw) {
			continue
		}
		// In /proc/<pid>/stat, field 3 (state) is fields[0] after ')', so field 22 (starttime) is fields[19].
		fields := strings.Fields(raw[lastParen+1:])
		if len(fields) <= 19 {
			continue
		}
		st, pErr := strconv.ParseUint(fields[19], 10, 64)
		if pErr == nil && st > 0 {
			return st, true
		}
	}
	return 0, false
}

func captureHostPIDIdentitiesWithInit(pids []int, initHostPID int) ([]capturedHostPID, bool) {
	if len(pids) == 0 && initHostPID <= 1 {
		return nil, false
	}
	seen := make(map[int]bool, len(pids)+1)
	ordered := make([]int, 0, len(pids)+1)
	if initHostPID > 1 {
		seen[initHostPID] = true
		ordered = append(ordered, initHostPID)
	}
	for _, pid := range pids {
		if pid <= 1 || seen[pid] {
			continue
		}
		seen[pid] = true
		ordered = append(ordered, pid)
	}
	out := make([]capturedHostPID, 0, len(ordered))
	for _, pid := range ordered {
		var st uint64
		if readHostPIDStartTimeFn != nil {
			st, _ = readHostPIDStartTimeFn(pid)
		}
		var cg string
		if resolveCgroupRootFromHostPIDFn != nil {
			if rel, err := resolveCgroupRootFromHostPIDFn(pid); err == nil {
				cg = normalizeCgroupRelPath(rel)
			}
		}
		// If a PID (including initHostPID) already exited (ESRCH) before identity
		// capture, skip recording an empty unverified entry while preserving verified children.
		if st == 0 && cg == "" {
			continue
		}
		out = append(out, capturedHostPID{
			pid:       pid,
			startTime: st,
			cgroupRel: cg,
			isInit:    initHostPID > 1 && pid == initHostPID,
		})
	}
	return out, len(out) > 0
}

func matchesCapturedHostPID(entry capturedHostPID, fallbackContainerCgroup string) bool {
	if entry.pid <= 1 {
		return false
	}
	// Always prefer each dump-tree entry's own recorded cgroup path over the
	// init container's cgroup so sibling pod-slice processes (e.g. shareProcessNamespace)
	// verify against their own recorded cgroup.
	expectedCg := normalizeCgroupRelPath(entry.cgroupRel)
	if expectedCg == "" {
		expectedCg = normalizeCgroupRelPath(fallbackContainerCgroup)
	}
	// Fail closed if neither starttime nor cgroup membership was captured/available.
	if entry.startTime == 0 && expectedCg == "" {
		return false
	}
	if entry.startTime > 0 && readHostPIDStartTimeFn != nil {
		liveST, ok := readHostPIDStartTimeFn(entry.pid)
		if !ok || liveST != entry.startTime {
			return false
		}
	}
	if expectedCg != "" && resolveCgroupRootFromHostPIDFn != nil {
		liveRel, err := resolveCgroupRootFromHostPIDFn(entry.pid)
		if err != nil {
			return false
		}
		liveCg := normalizeCgroupRelPath(liveRel)
		if liveCg != expectedCg && !strings.HasPrefix(liveCg, expectedCg+"/") {
			return false
		}
	}
	return true
}

func readHostPIDCgroupMembership(pid int) (string, string) {
	if pid <= 1 {
		return "", ""
	}
	var cgRel string
	var rawParts []string
	if resolveCgroupRootFromHostPIDFn != nil {
		if rel, err := resolveCgroupRootFromHostPIDFn(pid); err == nil {
			cgRel = normalizeCgroupRelPath(rel)
			if cgRel != "" {
				rawParts = append(rawParts, cgRel)
			}
		}
	}
	procRoot := strings.TrimSpace(agentProcRootPath)
	var procCandidates []string
	if procRoot != "" {
		procCandidates = append(procCandidates, filepath.Join(procRoot, strconv.Itoa(pid), "cgroup"))
	}
	procCandidates = append(procCandidates, filepath.Join("/proc", strconv.Itoa(pid), "cgroup"))
	for _, p := range procCandidates {
		if rawBytes, err := os.ReadFile(p); err == nil && len(rawBytes) > 0 {
			rawStr := strings.TrimSpace(string(rawBytes))
			if rawStr != "" {
				rawParts = append(rawParts, rawStr)
			}
			break
		}
	}
	return cgRel, strings.Join(rawParts, "\n")
}

func verifyResolvedContainerInitPID(hostPID int, containerID string, targets []capturedHostPID) (bool, string) {
	if hostPID <= 1 {
		return false, ""
	}
	rawContainerID := stripContainerRuntimePrefix(containerID)
	var recordedInit *capturedHostPID
	for i := range targets {
		if targets[i].isInit {
			recordedInit = &targets[i]
			break
		}
	}
	if recordedInit != nil {
		if recordedInit.pid > 1 && recordedInit.pid != hostPID {
			return false, ""
		}
		if recordedInit.startTime > 0 && readHostPIDStartTimeFn != nil {
			liveST, ok := readHostPIDStartTimeFn(hostPID)
			if !ok || liveST != recordedInit.startTime {
				return false, ""
			}
		}
	} else {
		for _, entry := range targets {
			if entry.pid == hostPID && entry.startTime > 0 && readHostPIDStartTimeFn != nil {
				liveST, ok := readHostPIDStartTimeFn(hostPID)
				if !ok || liveST != entry.startTime {
					return false, ""
				}
			}
		}
	}
	cgRel, rawCg := readHostPIDCgroupMembership(hostPID)
	if rawCg == "" {
		return false, ""
	}
	if rawContainerID != "" && !strings.Contains(rawCg, rawContainerID) {
		return false, ""
	}
	return true, cgRel
}

func (a *HibernautAgent) terminateStoppedCheckpointedContainer(ctx context.Context, pod *corev1.Pod, containerID string, targets []capturedHostPID, reason string) {
	podName := ""
	if pod != nil {
		podName = pod.Name
	}
	hostPID := 0
	if a.rt != nil && containerID != "" {
		if pid, _, rErr := a.rt.ResolveContainer(ctx, containerID); rErr == nil && pid > 0 {
			hostPID = pid
		}
	}
	rawContainerID := stripContainerRuntimePrefix(containerID)
	// Never trust ResolveContainer's PID blindly; verify starttime against the
	// recorded initStarttime (when available) AND verify /proc/<initPID>/cgroup contains
	// the target container ID before touching cgroup.freeze/cgroup.kill or sending SIGKILL.
	hostPIDVerified, verifiedCgroupRel := verifyResolvedContainerInitPID(hostPID, containerID, targets)
	if !hostPIDVerified {
		// Only unfreeze/kill a recorded container cgroup if at least one captured target in
		// that container cgroup still matches BOTH its recorded starttime AND cgroup.
		for _, entry := range targets {
			if entry.startTime > 0 && entry.cgroupRel != "" &&
				(rawContainerID == "" || strings.Contains(entry.cgroupRel, rawContainerID)) &&
				matchesCapturedHostPID(entry, entry.cgroupRel) {
				verifiedCgroupRel = normalizeCgroupRelPath(entry.cgroupRel)
				break
			}
		}
	}
	if verifiedCgroupRel != "" {
		if isSafeTargetContainerCgroup(verifiedCgroupRel) {
			cgDir := filepath.Join(hostCgroupRootPath, normalizeCgroupRelPath(verifiedCgroupRel))
			_ = os.WriteFile(filepath.Join(cgDir, "cgroup.freeze"), []byte("0"), 0o644)
			_ = os.WriteFile(filepath.Join(cgDir, "cgroup.kill"), []byte("1"), 0o644)
		} else {
			a.log.Info("Refusing cgroup.freeze/cgroup.kill write for unsafe or self/ancestor target cgroup",
				"pod", podName, "containerID", containerID, "cgroupRel", verifiedCgroupRel)
			verifiedCgroupRel = ""
		}
	}
	killedPIDs := make(map[int]bool, len(targets)+1)
	if sigkillHostPIDFn != nil {
		for _, entry := range targets {
			if matchesCapturedHostPID(entry, verifiedCgroupRel) {
				_ = sigkillHostPIDFn(entry.pid)
				killedPIDs[entry.pid] = true
			}
		}
		if hostPIDVerified && hostPID > 1 && !killedPIDs[hostPID] {
			_ = sigkillHostPIDFn(hostPID)
			killedPIDs[hostPID] = true
		}
	}
	if a.rt != nil && containerID != "" {
		if termErr := a.rt.TerminateContainer(ctx, containerID); termErr != nil {
			a.log.V(1).Info("Runtime TerminateContainer returned error after post-dump SIGKILL",
				"pod", podName, "containerID", containerID, "reason", reason, "error", termErr)
		}
	}
	a.log.Info("Terminated TASK_STOPPED source container after deferred checkpoint kill",
		"pod", podName,
		"containerID", containerID,
		"hostPID", hostPID,
		"hostPIDVerified", hostPIDVerified,
		"targetPIDCount", len(targets),
		"verifiedKilledCount", len(killedPIDs),
		"reason", reason,
	)
}

func recordCheckpointPhaseMetrics(t executor.CheckpointPhaseTimings) {
	m := metrics.Default()
	observe := func(phase string, d time.Duration) {
		if d > 0 {
			m.ObservePhaseDuration("checkpoint", phase, d.Seconds())
		}
	}
	observe("gpu_device_map", t.GPUDeviceMapDuration)
	observe("cuda_checkpoint", t.CUDACheckpointDuration)
	observe("criu_dump", t.CRIUDumpDuration)
	observe("overlay_capture", t.OverlayCaptureDuration)
	observe("commit_switch", t.SwitchDuration)
}

func recordRestorePhaseMetrics(t executor.RestorePhaseTimings) {
	m := metrics.Default()
	observe := func(phase string, d time.Duration) {
		if d > 0 {
			m.ObservePhaseDuration("restore", phase, d.Seconds())
		}
	}
	observe("page_broker_stage", t.PageBrokerStageDuration)
	observe("page_broker_mount", t.PageBrokerMountDuration)
	observe("page_broker_commit", t.PageBrokerCommitDuration)
	observe("gpu_device_map", t.GPUDeviceMapDuration)
	observe("overlay_restore", t.OverlayCaptureDuration)
	observe("criu_prepare", t.CRIUPrepareDuration)
	observe("criu_restore", t.CRIURestoreDuration)
	observe("cuda_restore", t.CUDARestoreDuration)
}

type nodeBringUpTimeline struct {
	WarmNode                       bool
	PodCreatedToScheduledMs        int64
	NodeCreatedToReadyMs           int64
	NodeReadyToPodScheduledMs      int64
	PodScheduledToInitDoneMs       int64
	InitDoneToMainRunningMs        int64
	MainRunningToRestoreStartedMs  int64
	PodScheduledToRestoreStartedMs int64
}

func computeNodeBringUpTimeline(node *corev1.Node, pod *corev1.Pod, targetContainerName string, restoreStartedAt time.Time) (nodeBringUpTimeline, bool) {
	if pod == nil {
		return nodeBringUpTimeline{}, false
	}

	var nodeCreated, nodeReady time.Time
	if node != nil {
		if !node.CreationTimestamp.IsZero() {
			nodeCreated = node.CreationTimestamp.Time
		}
		for _, cond := range node.Status.Conditions {
			if cond.Type == corev1.NodeReady && cond.Status == corev1.ConditionTrue && !cond.LastTransitionTime.IsZero() {
				nodeReady = cond.LastTransitionTime.Time
				break
			}
		}
	}

	var podCreated, podScheduled time.Time
	if !pod.CreationTimestamp.IsZero() {
		podCreated = pod.CreationTimestamp.Time
	}
	for _, cond := range pod.Status.Conditions {
		if cond.Type == corev1.PodScheduled && cond.Status == corev1.ConditionTrue && !cond.LastTransitionTime.IsZero() {
			podScheduled = cond.LastTransitionTime.Time
			break
		}
	}
	if podScheduled.IsZero() {
		podScheduled = podCreated
	}

	hasInit := len(pod.Spec.InitContainers) > 0 || len(pod.Status.InitContainerStatuses) > 0
	var initDone time.Time
	for _, ics := range pod.Status.InitContainerStatuses {
		if ics.State.Terminated != nil && !ics.State.Terminated.FinishedAt.IsZero() {
			fin := ics.State.Terminated.FinishedAt.Time
			if initDone.IsZero() || fin.After(initDone) {
				initDone = fin
			}
		}
	}

	var mainRunning time.Time
	for _, cs := range pod.Status.ContainerStatuses {
		if cs.Name == targetContainerName && cs.State.Running != nil && !cs.State.Running.StartedAt.IsZero() {
			mainRunning = cs.State.Running.StartedAt.Time
			break
		}
	}
	if mainRunning.IsZero() && len(pod.Status.ContainerStatuses) > 0 {
		if cs := pod.Status.ContainerStatuses[0]; cs.State.Running != nil && !cs.State.Running.StartedAt.IsZero() {
			mainRunning = cs.State.Running.StartedAt.Time
		}
	}

	clampedMs := func(from, to time.Time) int64 {
		if from.IsZero() || to.IsZero() {
			return -1
		}
		ms := to.Sub(from).Milliseconds()
		if ms < 0 {
			return 0
		}
		return ms
	}
	signedMs := func(from, to time.Time) int64 {
		if from.IsZero() || to.IsZero() {
			return -1
		}
		return to.Sub(from).Milliseconds()
	}

	warmNode := false
	if !nodeReady.IsZero() {
		if !podCreated.IsZero() {
			warmNode = !nodeReady.After(podCreated)
		} else if !podScheduled.IsZero() {
			warmNode = !nodeReady.After(podScheduled) && podScheduled.Sub(nodeReady) >= 30*time.Second
		}
	}

	tl := nodeBringUpTimeline{
		WarmNode:                       warmNode,
		PodCreatedToScheduledMs:        clampedMs(podCreated, podScheduled),
		NodeCreatedToReadyMs:           clampedMs(nodeCreated, nodeReady),
		NodeReadyToPodScheduledMs:      signedMs(nodeReady, podScheduled),
		MainRunningToRestoreStartedMs:  clampedMs(mainRunning, restoreStartedAt),
		PodScheduledToRestoreStartedMs: clampedMs(podScheduled, restoreStartedAt),
	}

	effectiveInitDone := podScheduled
	if hasInit {
		tl.PodScheduledToInitDoneMs = clampedMs(podScheduled, initDone)
		effectiveInitDone = initDone
	} else {
		tl.PodScheduledToInitDoneMs = 0
	}
	tl.InitDoneToMainRunningMs = clampedMs(effectiveInitDone, mainRunning)

	return tl, true
}

func (a *HibernautAgent) logRestoreNodeBringUpTimeline(ctx context.Context, pod *corev1.Pod, containerName, contentUID string, restoreStartedAt time.Time) {
	if pod == nil {
		return
	}
	livePod := pod
	var node *corev1.Node
	nodeName := strings.TrimSpace(pod.Spec.NodeName)
	if nodeName == "" && a.cfg != nil {
		nodeName = strings.TrimSpace(a.cfg.NodeName)
	}
	if a.clientset != nil {
		tCtx, cancel := context.WithTimeout(ctx, 3*time.Second)
		defer cancel()
		if fetchedPod, err := a.clientset.CoreV1().Pods(pod.Namespace).Get(tCtx, pod.Name, metav1.GetOptions{}); err == nil && fetchedPod != nil {
			livePod = fetchedPod
			if strings.TrimSpace(fetchedPod.Spec.NodeName) != "" {
				nodeName = strings.TrimSpace(fetchedPod.Spec.NodeName)
			}
		}
		if nodeName != "" {
			if fetchedNode, err := a.clientset.CoreV1().Nodes().Get(tCtx, nodeName, metav1.GetOptions{}); err == nil {
				node = fetchedNode
			}
		}
	}
	tl, ok := computeNodeBringUpTimeline(node, livePod, containerName, restoreStartedAt)
	if !ok {
		return
	}
	a.log.Info("Restore cold/warm node bring-up timeline",
		"pod", livePod.Name,
		"namespace", livePod.Namespace,
		"node", nodeName,
		"contentUID", contentUID,
		"warm_node", tl.WarmNode,
		"pod_created_to_scheduled_ms", tl.PodCreatedToScheduledMs,
		"node_created_to_ready_ms", tl.NodeCreatedToReadyMs,
		"node_ready_to_pod_scheduled_ms", tl.NodeReadyToPodScheduledMs,
		"pod_scheduled_to_init_done_ms", tl.PodScheduledToInitDoneMs,
		"init_done_to_main_running_ms", tl.InitDoneToMainRunningMs,
		"main_running_to_restore_started_ms", tl.MainRunningToRestoreStartedMs,
		"pod_scheduled_to_restore_started_ms", tl.PodScheduledToRestoreStartedMs,
	)
}
