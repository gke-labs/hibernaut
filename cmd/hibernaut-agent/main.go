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
	"cmp"
	"context"
	"fmt"
	"net/http"
	"os"
	"os/exec"
	"os/signal"
	"path/filepath"
	"runtime"
	"runtime/debug"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"syscall"
	"time"

	"github.com/go-logr/logr"
	"golang.org/x/sys/unix"
	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"k8s.io/client-go/dynamic"
	"k8s.io/client-go/kubernetes"
	corelisters "k8s.io/client-go/listers/core/v1"
	"k8s.io/client-go/rest"
	"k8s.io/client-go/tools/cache"

	"github.com/ai-dynamo/snapshot/agent/pkg/executor"
	"github.com/ai-dynamo/snapshot/agent/pkg/logging"
	"github.com/ai-dynamo/snapshot/agent/pkg/nsmount"
	snapshotruntime "github.com/ai-dynamo/snapshot/agent/pkg/runtime"
	"github.com/ai-dynamo/snapshot/agent/pkg/types"
	"github.com/gke-labs/hibernaut/pkg/buildinfo"
	"github.com/gke-labs/hibernaut/pkg/gcsstore"
	"github.com/gke-labs/hibernaut/pkg/metrics"
	"github.com/gke-labs/hibernaut/pkg/workload"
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
	rayClusterGVR = schema.GroupVersionResource{
		Group:    "ray.io",
		Version:  "v1",
		Resource: "rayclusters",
	}
	rayJobGVR = schema.GroupVersionResource{
		Group:    "ray.io",
		Version:  "v1",
		Resource: "rayjobs",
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
	queryHostGPUMemorySamplesFn       = defaultQueryHostGPUMemorySamples
	listAllPodGPUUUIDsFn              = defaultListAllPodGPUUUIDs
	getPodGPUUUIDsFn                  func(ctx context.Context, pod *corev1.Pod) ([]string, error)
	queryPerGPUMemoryTotalBytesFn     = defaultQueryPerGPUMemoryTotalBytes
	podVRAMCacheTTL                   = defaultPodVRAMCacheTTL
	podVRAMCacheNowFn                 = time.Now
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
	cfg                   *types.AgentConfig
	nodeName              string
	nodeClass             string
	cpuAgentNodeSelector  map[string]string
	allowedRuntimeClasses []string
	rt                    snapshotruntime.Runtime
	clientset             kubernetes.Interface
	dynClient             dynamic.Interface
	mounter               agentRestoreMounter
	gcsClient             *gcsstore.Client
	localBucket           string
	bucketsByZone         map[string]string
	bucketsByQueue        map[string]string
	retiredBuckets        []string
	zoneMu                sync.Mutex
	zoneResolved          bool
	cachedZone            string
	zoneNextRetryAt       time.Time
	zoneLastWarnAt        time.Time
	zoneRetryCooldown     time.Duration
	zoneNowFn             func() time.Time
	requireSeccompReady   bool
	seccompReady          atomic.Bool
	seccompDirOverride    string
	podNamespace          string
	controllerServiceURL  string
	saTokenPath           string
	log                   logr.Logger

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

	nodeCacheMu       sync.Mutex
	cachedNode        *corev1.Node
	cachedNodeAt      time.Time
	flexStartMu       sync.Mutex
	flexStartResolved bool
	isFlexStartNode   bool
	flexACPIWarnMu    sync.Mutex
	flexACPIWarnedRaw string
	flexTermWarnMu    sync.Mutex
	flexTermWarnedRaw string
	flexNowFn         func() time.Time

	mu                       sync.Mutex
	cordonedBootID           string
	plannedCordonedBootID    string
	uncordonCheckedBoot      bool
	preemptionDetectedAt     time.Time
	spotPreempted            bool
	gcePreemptedTrue         bool
	gceHostMaintenance       bool
	liveMigrateActive        map[string]bool
	liveMigrateLoggedBoot    map[string]string
	liveMigrateLoggedAt      map[string]time.Time
	shutdownDetailsPending   bool
	shutdownMaxDuration      time.Duration
	shutdownRequestTime      time.Time
	shutdownDetectedAt       time.Time
	plannedTermTriggered     map[string]string
	processShutdownAt        time.Time
	agentShuttingDown        atomic.Bool
	activeCaptures           map[string]chan struct{}
	activeCapturePods        map[string]*corev1.Pod
	activeCaptureSnapshots   map[string]int
	restoreAttemptEpochs     map[string]restoreAttemptEpoch
	healthyResetPersisted    map[string]string
	healthyResetInFlight     map[string]*healthyResetJob
	healthyResetBackoff      map[string]healthyResetBackoffEntry
	healthyResetBaseline     map[string]healthyResetBaselineEntry
	healthyResetBlocked      map[string]int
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
	restoredSnapshotID       map[string]string
	restoreDoneInFlight      map[string]bool
	snapshotExitCounts       map[string]int64
	loggedPreflightRejects   map[string]time.Time
	lastRestoreDoneRetry     map[string]time.Time
	loggedUnsupportedPods    map[string]time.Time
	warnedWritableFUSE       map[string]time.Time
	failedHandoffNegCache    map[string]string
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
	healthyResetWG        sync.WaitGroup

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

	workloadStateEventMu    sync.Mutex
	lastWorkloadStateEvAt   map[string]time.Time
	kubeletGraceEventMu     sync.Mutex
	lastKubeletGraceEvAt    map[string]time.Time
	cpuGraceNodeWarnEmitted bool

	runtimeNameCacheMu    sync.Mutex
	runtimeNameCache      map[string]string
	runtimeWarmInFlight   map[string]context.CancelFunc
	runtimeWarmRetryAfter map[string]time.Time
	runtimeWarmPodCID     map[string]string
	runtimeWarmWG         sync.WaitGroup

	gangMgr            *gangManager
	gangDegradedReason string
}

type captureIntent struct {
	shouldCapture     bool
	isKueueSuspend    bool
	isHostMaintenance bool
	isPendingStop     bool
	disownPod         bool
	preemptedNode     string
	postPhase         string
	reasonLabel       string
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
		if isCPUNodeClassEnv() {
			return parseDeferSourceKillMode(os.Getenv("HIBERNAUT_DEFER_SOURCE_KILL"), logr.Discard()), nvmlPauseModeOff
		}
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
	if a.isCPUNodeClass() {
		nvmlMode = nvmlPauseModeOff
		if mgr := a.ensureNVMLPauseManager(); mgr != nil {
			mgr.mode = nvmlPauseModeOff
		}
	} else if mgr := a.ensureNVMLPauseManager(); mgr != nil {
		if mgr.mode == "" {
			mgr.mode = parseNVMLCollectorPauseMode(os.Getenv("HIBERNAUT_PAUSE_NVML_COLLECTORS"), a.log)
		}
		nvmlMode = mgr.mode
	}
	a.log.Info("Configured agent runtime execution modes",
		"nodeClass", cmp.Or(strings.ToLower(strings.TrimSpace(a.nodeClass)), strings.ToLower(strings.TrimSpace(os.Getenv("HIBERNAUT_NODE_CLASS"))), "gpu"),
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
	// Install the host seccomp profile at the very start of process startup so the
	// profile is on disk before runtime/API clients initialize and before /readyz serves 200.
	seccompInstallErr := installHostSeccompProfiles(hostSeccompDir, log)
	if seccompInstallErr != nil {
		log.Error(seccompInstallErr, "Initial host seccomp profile installation failed; /readyz will retry before signaling Ready")
	}
	gcsstore.SetXMLTransitionLogger(func(bucket, endpoint string) {
		log.Info("Bucket transitioned to GCS XML API mode", "bucket", bucket, "endpoint", endpoint)
	})
	gcsstore.SetWorkloadStateWarnLogger(func(bucket, logicalKey, reason string, err error) {
		log.Info("WARNING: Malformed or unverified prior WorkloadState encountered during save",
			"bucket", bucket, "logicalKey", logicalKey, "reason", reason, "error", err.Error())
	})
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
	} else if seccompInstallErr != nil {
		seccompInstallErr = nil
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
	bucketsByZone, bzErr := gcsstore.ParseBucketsByZone(os.Getenv("GCS_BUCKETS_BY_ZONE"))
	if bzErr != nil {
		log.Error(bzErr, "Invalid GCS_BUCKETS_BY_ZONE configuration")
		os.Exit(1)
	}
	bucketsByQueue, bqErr := gcsstore.ParseBucketsByQueue(os.Getenv("GCS_BUCKETS_BY_QUEUE"))
	if bqErr != nil {
		log.Error(bqErr, "Invalid GCS_BUCKETS_BY_QUEUE configuration")
		os.Exit(1)
	}
	retiredBuckets, rbErr := gcsstore.ParseBucketList(os.Getenv("GCS_RETIRED_BUCKETS"))
	if rbErr != nil {
		log.Error(rbErr, "Invalid GCS_RETIRED_BUCKETS configuration")
		os.Exit(1)
	}
	var allowedBucketsRaw []string
	for _, rawEnv := range []string{os.Getenv("GCS_ALLOWED_BUCKETS"), os.Getenv("S3_ALLOWED_BUCKETS")} {
		for _, item := range strings.Split(rawEnv, ",") {
			if b := strings.TrimSpace(item); b != "" {
				allowedBucketsRaw = append(allowedBucketsRaw, b)
			}
		}
	}
	if bucket != "" {
		prefix := cmp.Or(strings.TrimSpace(os.Getenv("GCS_PREFIX")), "hibernaut")
		gcsClient = gcsstore.NewClient(bucket, prefix)
		if epErr := gcsClient.ValidateEndpoint(); epErr != nil {
			log.Error(epErr, "Invalid object storage endpoint configuration")
			os.Exit(1)
		}
		if algErr := gcsstore.ValidateBucketRoutingConfigWithQueues(gcsClient.Provider, bucket, localBucket, bucketsByZone, bucketsByQueue, retiredBuckets, allowedBucketsRaw); algErr != nil {
			log.Error(algErr, "Invalid bucket routing configuration")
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

	allowedRuntimeClasses, suspiciousRuntimeClasses := workload.ParseAllowedRuntimeClasses(os.Getenv(workload.EnvAllowedRuntimeClasses))
	if len(suspiciousRuntimeClasses) > 0 {
		log.Info("WARNING: HIBERNAUT_ALLOWED_RUNTIME_CLASSES includes non-runc or sandbox runtime class name(s); CRIU checkpoint/restore only supports io.containerd.runc.v2 and unsupported runtimes will be refused at runtime",
			"suspicious", suspiciousRuntimeClasses,
			"allowed", allowedRuntimeClasses,
		)
	}
	agent := &HibernautAgent{
		cfg:                    cfg,
		nodeName:               nodeName,
		nodeClass:              strings.ToLower(strings.TrimSpace(os.Getenv("HIBERNAUT_NODE_CLASS"))),
		cpuAgentNodeSelector:   parseAgentNodeSelectorEnv(os.Getenv("HIBERNAUT_CPU_AGENT_NODE_SELECTOR")),
		allowedRuntimeClasses:  allowedRuntimeClasses,
		rt:                     rt,
		clientset:              clientset,
		dynClient:              dynClient,
		mounter:                nsmount.New(log.WithName("nsmount")),
		gcsClient:              gcsClient,
		localBucket:            localBucket,
		bucketsByZone:          bucketsByZone,
		bucketsByQueue:         bucketsByQueue,
		retiredBuckets:         retiredBuckets,
		requireSeccompReady:    true,
		podNamespace:           podNamespace,
		controllerServiceURL:   controllerSvcURL,
		saTokenPath:            saTokenPath,
		log:                    log,
		metrics:                metrics.Default(),
		lastWorkloadStateEvAt:  make(map[string]time.Time),
		activeCaptures:         make(map[string]chan struct{}),
		plannedTermTriggered:   make(map[string]string),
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
		restoredSnapshotID:     make(map[string]string),
		restoreDoneInFlight:    make(map[string]bool),
		lastRestoreDoneRetry:   make(map[string]time.Time),
		inflightDownloads:      make(map[string]*sharedDownload),
		prestagedStats:         make(map[string]prestagedDownloadInfo),
		activePrestages:        make(map[string]bool),
		activeSlotLeases:       make(map[string]*agentRestoreSlotLease),
		reconcileWakeCh:        make(chan struct{}, 1),
	}
	if seccompInstallErr == nil {
		agent.seccompReady.Store(true)
	}
	if gcsClient != nil && agent.useControllerProxy() {
		gcsClient.SetBoundTokenMinter(agent.mintBoundWIToken)
	}

	sigCtx, stop := signal.NotifyContext(context.Background(), syscall.SIGINT, syscall.SIGTERM)
	defer stop()
	ctx, cancelAgent := context.WithCancel(context.Background())
	defer cancelAgent()
	go func() {
		select {
		case <-sigCtx.Done():
			agent.markProcessShuttingDown()
			cancelAgent()
		case <-ctx.Done():
		}
	}()
	if len(bucketsByZone) > 0 {
		zoneCtx, zoneCancel := context.WithTimeout(ctx, 5*time.Second)
		resolvedZone := agent.resolveNodeZone(zoneCtx)
		zoneCancel()
		log.Info("Resolved node zone for multi-zone upload bucket routing",
			"node", nodeName,
			"zone", resolvedZone,
			"zoneBucket", bucketsByZone[resolvedZone],
		)
	}
	nodeCtx, nodeCancel := context.WithTimeout(ctx, 5*time.Second)
	flexStart := agent.isFlexStartHost(nodeCtx)
	nodeCancel()
	if flexStart {
		log.Info("Detected DWS Flex-Start node provisioning labels", "node", nodeName)
	}

	if gcsClient != nil {
		gcsClient.StartBackgroundTokenRefresh(ctx, "agent", 25*time.Minute, log)
	}

	agent.configureStartupRuntimeModes()
	if !agent.isCPUNodeClass() {
		agent.ensureNVMLPauseManager().RecoverStrandedCollectors(ctx)
	}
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
	// Initialize gangMgr before serving preStop hooks so incoming capture requests
	// never race with agent.gangMgr assignment or observe a nil manager during startup.
	if err := agent.initGangManagerWithRetry(ctx); err != nil {
		agent.recordGangManagerInitDegraded(ctx, err)
	} else if agent.gangMgr != nil {
		agent.gangMgr.startNCCLInterceptionWatch(ctx)
	}
	defer agent.gangMgr.close()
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
	agent.markProcessShuttingDown()
	agent.waitForActiveRestores(agentShutdownRestoreDrainTimeout)
	shutdownCtx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	agent.shutdownNVMLPauseManager(shutdownCtx)
	agent.syncShutdownInhibitor(false)
	_ = metricsSrv.Shutdown(shutdownCtx)
	_ = srv.Shutdown(shutdownCtx)
}
