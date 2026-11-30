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
	"container/list"
	"context"
	"crypto/rand"
	"crypto/rsa"
	"crypto/sha256"
	"crypto/tls"
	"crypto/x509"
	"crypto/x509/pkix"
	"encoding/hex"
	"encoding/json"
	"encoding/pem"
	"errors"
	"fmt"
	"hash/maphash"
	"io"
	"maps"
	"math"
	"math/big"
	"net/http"
	"net/url"
	"os"
	"os/signal"
	"reflect"
	"slices"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"syscall"
	"time"

	"github.com/go-logr/logr"
	admissionv1 "k8s.io/api/admission/v1"
	appsv1 "k8s.io/api/apps/v1"
	batchv1 "k8s.io/api/batch/v1"
	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/labels"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/apimachinery/pkg/util/intstr"
	"k8s.io/client-go/dynamic"
	"k8s.io/client-go/dynamic/dynamicinformer"
	"k8s.io/client-go/informers"
	"k8s.io/client-go/kubernetes"
	appslisters "k8s.io/client-go/listers/apps/v1"
	batchlisters "k8s.io/client-go/listers/batch/v1"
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
	"github.com/ai-dynamo/snapshot/agent/pkg/logging"
	"github.com/ai-dynamo/snapshot/api/podcontract"
)

const (
	labelEnabled                 = workload.LabelEnabled
	annRestoreFrom               = "hibernaut.gke.io/restore-from"
	annSnapshotBucket            = "hibernaut.gke.io/snapshot-bucket"
	annUseLocalBucket            = "hibernaut.gke.io/use-local-bucket"
	annPrestageOnSchedule        = "hibernaut.gke.io/prestage-on-schedule"
	annLiveChunkTailing          = "hibernaut.gke.io/live-chunk-tailing"
	annCriuAutoDedup             = "hibernaut.gke.io/criu-auto-dedup"
	annCuInterposeCarriersForAll = "hibernaut.gke.io/cuinterpose-carriers-for-all"
	annMemoryLimitAdvisory       = workload.AnnotationMemoryLimitAdvisory
	annStockoutHoldUntil         = "hibernaut.gke.io/stockout-hold-until"
	annStockoutPrevStopPolicy    = "hibernaut.gke.io/stockout-prev-stop-policy"
	annStockoutHoldStreak        = "hibernaut.gke.io/stockout-hold-streak"
	annStockoutLastReleasedAt    = "hibernaut.gke.io/stockout-last-released-at"
	annStockoutPrevHoldDuration  = "hibernaut.gke.io/stockout-prev-hold-duration"
	annOwnerUID                  = "hibernaut.gke.io/owner-uid"
	annExpiredSnapshotID         = "hibernaut.gke.io/expired-snapshot-id"
	lastAppliedConfigAnnotation  = "kubectl.kubernetes.io/last-applied-configuration"
	podByMigrationIndex          = "byMigration"
	pendingRestorePrefix         = "pending:"
	webhookConfigName            = "hibernaut-webhook"
	gcFinalizer                  = "hibernaut.gke.io/gcs-cleanup"

	reasonTightMemoryLimitAdvisory              = "TightMemoryLimitAdvisory"
	reasonIncompatibleAcceleratorFallback       = "IncompatibleAcceleratorFallback"
	reasonPendingPodNotRecreated                = "PendingPodNotRecreated"
	reasonPendingPodRecreateRetrying            = events.ReasonPendingPodRecreateRetrying
	failureReasonIncompatibleAccelUnschedulable = "IncompatibleAcceleratorUnschedulable"
	defaultFailedSnapshotTTL                    = 24 * time.Hour
	defaultActiveRestoreLeaseTTL                = 15 * time.Minute
	defaultRegionalBudgetGbps                   = 200.0
	defaultNodeRestoreGbps                      = 80.0
	defaultSmallPodRestoreGbps                  = 25.0
	defaultRestoreSlotLeaseTTL                  = 180 * time.Second
	defaultAntiAffinityRelaxAfter               = 30 * time.Second
	defaultIncompatibleAccelPendingTimeout      = 3 * time.Minute
	defaultIncompatibleAccelRetryMaxRunningAge  = 10 * time.Minute
	defaultOrphanSweepTimeout                   = 30 * time.Second
	defaultHydrationInitialBackoff              = 2 * time.Second
	defaultHydrationMaxBackoff                  = 30 * time.Second
	defaultGCInitialBackoff                     = 2 * time.Second
	defaultGCMaxBackoff                         = 5 * time.Minute
	defaultGCMaxRetryAge                        = time.Hour
	defaultPendingRecreateInitialBackoff        = 2 * time.Second
	defaultPendingRecreateMaxBackoff            = 2 * time.Minute
	pendingRecreateWarnAfterFailures            = 3
	defaultCrossClusterStockoutEvictAfter       = 10 * time.Minute
	defaultMultiKueueStockoutHoldDuration       = 45 * time.Second
	minMultiKueueStockoutHoldDuration           = 5 * time.Second
	maxMultiKueueStockoutHoldDuration           = 60 * time.Minute
	defaultMultiKueueStockoutMaxHoldDuration    = 15 * time.Minute
	defaultMultiKueueStockoutBackoffFactor      = 2.0
	defaultMaxFallbackSnapshots                 = 1
	defaultSuspendedPodRetention                = 24 * time.Hour
	optionalCRDReprobeInterval                  = 60 * time.Second
	defaultInformerResyncPeriod                 = 30 * time.Minute
	webhookCAReverifyInterval                   = 5 * time.Minute
	webhookHydrationTimeout                     = 5 * time.Second
	reconcileHydrationTimeout                   = 15 * time.Second
	danglingStateClearTimeout                   = 5 * time.Second
	webhookExpiryStateSaveTimeout               = 2 * time.Second
	defaultSnapshotIndexCacheMaxEntries         = 2048
	defaultSnapshotIndexCacheTTL                = 60 * time.Second
	minRestoreStartupWindowSec                  = int32(900)
	defaultControllerKubeQPS                    = float32(50.0)
	defaultControllerKubeBurst                  = 100
	defaultWebhookKubeQPS                       = float32(100.0)
	defaultWebhookKubeBurst                     = 200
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
	kueueWorkloadV1Beta1GVR = schema.GroupVersionResource{
		Group:    "kueue.x-k8s.io",
		Version:  "v1beta1",
		Resource: "workloads",
	}
	kueueWorkloadV1Beta2GVR = schema.GroupVersionResource{
		Group:    "kueue.x-k8s.io",
		Version:  "v1beta2",
		Resource: "workloads",
	}
	kueueLocalQueueV1Beta1GVR = schema.GroupVersionResource{
		Group:    "kueue.x-k8s.io",
		Version:  "v1beta1",
		Resource: "localqueues",
	}
	kueueLocalQueueV1Beta2GVR = schema.GroupVersionResource{
		Group:    "kueue.x-k8s.io",
		Version:  "v1beta2",
		Resource: "localqueues",
	}
)

type restoreSlotLease struct {
	NodeName     string    `json:"nodeName"`
	PodNamespace string    `json:"podNamespace,omitempty"`
	PodName      string    `json:"podName,omitempty"`
	PodUID       string    `json:"podUid,omitempty"`
	SnapshotID   string    `json:"snapshotId,omitempty"`
	Gbps         float64   `json:"gbps"`
	ExpiresAt    time.Time `json:"expiresAt"`
}

type restoreSlotWaiter struct {
	Key          string    `json:"key"`
	NodeName     string    `json:"nodeName"`
	PodNamespace string    `json:"podNamespace,omitempty"`
	PodName      string    `json:"podName,omitempty"`
	PodUID       string    `json:"podUid,omitempty"`
	SnapshotID   string    `json:"snapshotId,omitempty"`
	Gbps         float64   `json:"gbps"`
	EnqueuedAt   time.Time `json:"enqueuedAt"`
	LastPolledAt time.Time `json:"lastPolledAt"`
}

type asyncDeleteTask struct {
	ns           string
	snapID       string
	extraBuckets []string
}

type snapshotIndexCacheKey struct {
	bucket             string
	namespace          string
	contentUID         string
	preferredContainer string
	hmacKeyID          string
}

type snapshotIndexCacheEntry struct {
	key       snapshotIndexCacheKey
	container string
	bucket    string
	expiresAt time.Time
}

type committedSnapshotLRU struct {
	mu         sync.Mutex
	maxEntries int
	ttl        time.Duration
	ll         *list.List
	items      map[snapshotIndexCacheKey]*list.Element
	bySnapID   map[string]map[snapshotIndexCacheKey]struct{}
}

func (l *committedSnapshotLRU) ensureInitLocked() {
	if l.maxEntries <= 0 {
		l.maxEntries = defaultSnapshotIndexCacheMaxEntries
	}
	if l.ttl <= 0 {
		l.ttl = defaultSnapshotIndexCacheTTL
	}
	if l.ll == nil {
		l.ll = list.New()
	}
	if l.items == nil {
		l.items = make(map[snapshotIndexCacheKey]*list.Element)
	}
	if l.bySnapID == nil {
		l.bySnapID = make(map[string]map[snapshotIndexCacheKey]struct{})
	}
}

func (l *committedSnapshotLRU) removeElementLocked(elem *list.Element) {
	if elem == nil {
		return
	}
	l.ll.Remove(elem)
	ent, ok := elem.Value.(*snapshotIndexCacheEntry)
	if !ok || ent == nil {
		return
	}
	delete(l.items, ent.key)
	if keys, exists := l.bySnapID[ent.key.contentUID]; exists {
		delete(keys, ent.key)
		if len(keys) == 0 {
			delete(l.bySnapID, ent.key.contentUID)
		}
	}
}

func (l *committedSnapshotLRU) Get(key snapshotIndexCacheKey, now time.Time) (string, string, bool) {
	if l == nil {
		return "", "", false
	}
	l.mu.Lock()
	defer l.mu.Unlock()
	if l.items == nil {
		return "", "", false
	}
	elem, exists := l.items[key]
	if !exists {
		return "", "", false
	}
	ent := elem.Value.(*snapshotIndexCacheEntry)
	if !now.Before(ent.expiresAt) {
		l.removeElementLocked(elem)
		return "", "", false
	}
	l.ll.MoveToFront(elem)
	return ent.container, ent.bucket, true
}

func (l *committedSnapshotLRU) Put(key snapshotIndexCacheKey, container, bucket string, now time.Time) {
	if l == nil || key.contentUID == "" {
		return
	}
	l.mu.Lock()
	defer l.mu.Unlock()
	l.ensureInitLocked()
	if elem, exists := l.items[key]; exists {
		ent := elem.Value.(*snapshotIndexCacheEntry)
		ent.container = container
		ent.bucket = bucket
		ent.expiresAt = now.Add(l.ttl)
		l.ll.MoveToFront(elem)
		return
	}
	for l.ll.Len() >= l.maxEntries {
		l.removeElementLocked(l.ll.Back())
	}
	ent := &snapshotIndexCacheEntry{
		key:       key,
		container: container,
		bucket:    bucket,
		expiresAt: now.Add(l.ttl),
	}
	elem := l.ll.PushFront(ent)
	l.items[key] = elem
	keys := l.bySnapID[key.contentUID]
	if keys == nil {
		keys = make(map[snapshotIndexCacheKey]struct{})
		l.bySnapID[key.contentUID] = keys
	}
	keys[key] = struct{}{}
}

func (l *committedSnapshotLRU) InvalidateSnapshot(contentUID string) {
	contentUID = strings.TrimSpace(contentUID)
	if l == nil || contentUID == "" {
		return
	}
	l.mu.Lock()
	defer l.mu.Unlock()
	keys, exists := l.bySnapID[contentUID]
	if !exists {
		return
	}
	for k := range keys {
		if elem, ok := l.items[k]; ok {
			l.ll.Remove(elem)
			delete(l.items, k)
		}
	}
	delete(l.bySnapID, contentUID)
}

func (l *committedSnapshotLRU) Len() int {
	if l == nil {
		return 0
	}
	l.mu.Lock()
	defer l.mu.Unlock()
	if l.ll == nil {
		return 0
	}
	return l.ll.Len()
}

type snapshotSingleflightCall struct {
	done    chan struct{}
	cancel  context.CancelFunc
	waiters int
	val     interface{}
	err     error
}

type snapshotSingleflightGroup struct {
	mu sync.Mutex
	m  map[string]*snapshotSingleflightCall
}

func (g *snapshotSingleflightGroup) Do(ctx context.Context, key string, fn func(context.Context) (interface{}, error)) (interface{}, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	g.mu.Lock()
	if g.m == nil {
		g.m = make(map[string]*snapshotSingleflightCall)
	}
	call, inFlight := g.m[key]
	if inFlight {
		call.waiters++
		g.mu.Unlock()
	} else {
		sfCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), 10*time.Second)
		call = &snapshotSingleflightCall{
			done:    make(chan struct{}),
			cancel:  cancel,
			waiters: 1,
		}
		g.m[key] = call
		g.mu.Unlock()

		go func(c *snapshotSingleflightCall) {
			defer c.cancel()
			defer func() {
				g.mu.Lock()
				if g.m[key] == c {
					delete(g.m, key)
				}
				g.mu.Unlock()
				close(c.done)
			}()
			c.val, c.err = fn(sfCtx)
		}(call)
	}

	select {
	case <-call.done:
		return call.val, call.err
	case <-ctx.Done():
		g.mu.Lock()
		call.waiters--
		if call.waiters <= 0 {
			if g.m[key] == call {
				delete(g.m, key)
			}
			call.cancel()
		}
		g.mu.Unlock()
		return nil, ctx.Err()
	}
}

type Controller struct {
	clientset                               kubernetes.Interface
	dynClient                               dynamic.Interface
	webhookClientset                        kubernetes.Interface
	webhookDynClient                        dynamic.Interface
	gcsClient                               *gcsstore.Client
	localBucket                             string
	stateBucketExplicit                     bool
	cuInterposeCarriersForAll               bool
	capacityAdvisor                         *CapacityAdvisor
	asyncEvents                             *events.AsyncDispatcher
	webhookName                             string
	webhookSvcName                          string
	storageURI                              string
	podNamespace                            string
	podName                                 string
	podServiceAccount                       string
	agentServiceAccount                     string
	allowLegacyAgentSA                      bool
	initImage                               string
	agentNodeSelector                       map[string]string
	prestopHMACKey                          []byte
	orphanSweepGraceSec                     int64
	orphanSweepTimeout                      time.Duration
	failedSnapshotTTL                       time.Duration
	antiAffinityRelaxAfter                  time.Duration
	incompatibleAccelPendingTimeout         time.Duration
	defaultCrossClusterStockoutEvict        time.Duration
	defaultCrossClusterStockoutEvictDisable bool
	multiKueueStockoutHoldEnabled           bool
	multiKueueStockoutHoldDuration          time.Duration
	multiKueueStockoutMaxHoldDuration       time.Duration
	multiKueueStockoutBackoffFactor         float64
	defaultMaxFallbackSnapshots             int
	defaultMaxFallbackSnapshotsSet          bool
	defaultMaxSnapshotAge                   time.Duration
	suspendedPodRetention                   time.Duration
	stockoutStreakMu                        sync.Mutex
	activeStockoutStreaks                   map[string]bool
	stockoutStreakResetCheck                map[string]time.Time
	regionalEgressBudgetGbps                float64
	estimatedNodeRestoreGbps                float64
	restoreSlotLeaseTTL                     time.Duration
	nowFn                                   func() time.Time
	log                                     logr.Logger
	lastOrphanSweep                         time.Time
	lastTLSCheck                            time.Time
	lastStateHeartbeat                      map[string]time.Time
	missingDesiredPasses                    map[string]int
	missingDesiredSince                     map[string]time.Time
	lastManagedPods                         []corev1.Pod
	tlsCertPtr                              atomic.Pointer[tls.Certificate]
	gcsClientPtr                            atomic.Pointer[gcsstore.Client]
	prestopKeyPtr                           atomic.Pointer[[]byte]
	prevPrestopKeyPtr                       atomic.Pointer[[]byte]
	ephemeralPass1KeyOnce                   sync.Once
	ephemeralPass1Key                       []byte
	leaderElectionEnabled                   atomic.Bool
	isLeader                                atomic.Bool
	initialTokenMinted                      atomic.Bool
	currentLeaderID                         atomic.Pointer[string]
	tokenReviewMu                           sync.Mutex
	tokenReviewCache                        map[[32]byte]cachedTokenReviewEntry
	informersSynced                         atomic.Bool
	informersMu                             sync.RWMutex
	informerGen                             atomic.Uint64
	podLister                               corelisters.PodLister
	podIndexer                              cache.Indexer
	podInformerSynced                       cache.InformerSynced
	nodeLister                              corelisters.NodeLister
	nodeInformerSynced                      cache.InformerSynced
	jobLister                               batchlisters.JobLister
	jobInformerSynced                       cache.InformerSynced
	stsLister                               appslisters.StatefulSetLister
	stsInformerSynced                       cache.InformerSynced
	hibernautLister                         cache.GenericLister
	hibernautInformerSynced                 cache.InformerSynced
	jobSetLister                            cache.GenericLister
	jobSetInformerSynced                    cache.InformerSynced
	pyTorchJobLister                        cache.GenericLister
	pyTorchJobInformerSynced                cache.InformerSynced
	computeClassLister                      cache.GenericLister
	computeClassInformerSynced              cache.InformerSynced
	kueueWorkloadLister                     cache.GenericLister
	kueueWorkloadInformerSynced             cache.InformerSynced
	dynFactory                              dynamicinformer.DynamicSharedInformerFactory
	optionalWakeHandler                     cache.ResourceEventHandlerFuncs
	pendingOptionalGVRs                     []schema.GroupVersionResource
	lastOptionalCRDProbe                    time.Time
	reconcileWakeCh                         chan struct{}
	disabledStockoutHoldCleaned             atomic.Bool
	leaderFwdMu                             sync.Mutex
	leaderFwdLeaderID                       string
	leaderFwdPodIP                          string
	leaderFwdExpiresAt                      time.Time
	leaderFwdCAHash                         [32]byte
	leaderFwdServerName                     string
	leaderFwdTransport                      *http.Transport
	caMu                                    sync.RWMutex
	caBundlePEM                             []byte
	webhookCAMu                             sync.Mutex
	lastPatchedWebhookCA                    []byte
	lastPatchedWebhookAt                    time.Time
	snapshotIndexCache                      committedSnapshotLRU
	snapshotVerifySF                        snapshotSingleflightGroup
	warnMu                                  sync.Mutex
	multiNodeWarned                         map[string]time.Time
	unsupportedWarned                       map[string]time.Time
	statefulSetPVCWarned                    map[string]time.Time
	rwoPVCWarned                            map[string]time.Time
	memoryLimitWarned                       map[string]time.Time
	fallbackFailHaltedWarned                map[string]time.Time
	staleCRDWarned                          map[string]time.Time
	rateLimitedWarned                       map[string]time.Time
	failedSnapshotProtectedMu               sync.Mutex
	failedSnapshotProtectedTill             map[string]time.Time
	restoreSlotMu                           sync.Mutex
	restoreSlotLeases                       map[string]restoreSlotLease
	restoreSlotWaiters                      []restoreSlotWaiter
	asyncDeleteMu                           sync.Mutex
	asyncDeleteCh                           chan asyncDeleteTask
	asyncDeletePending                      map[string]bool
	asyncDeleteWG                           sync.WaitGroup
	hydrationBackoffMu                      sync.Mutex
	hydrationBackoff                        map[string]hydrationBackoffEntry
	reconcileHydrationPassBudget            time.Duration
	fixedIdentityGracefulDeleteWait         time.Duration
	gcMaxRetryAge                           time.Duration
	gcRetryMu                               sync.Mutex
	gcRetryBackoff                          map[string]gcRetryEntry
	incompatibleAccelRetryMaxRunningAge     time.Duration
	pendingRecreateBackoffMu                sync.Mutex
	pendingRecreateBackoff                  map[string]pendingRecreateBackoffEntry
	passMu                                  sync.Mutex
	completedWorkloadsMu                    sync.Mutex
	completedWorkloads                      map[uint64]completedWorkloadEntry
	completedWorkloadsSeq                   uint64
	completedWorkloadsPrunedAtNano          int64
	standbyTombstoneOnce                    sync.Once
	standbyHibernautLister                  cache.GenericLister
	standbyHibernautInformerSynced          cache.InformerSynced
	nodeObservedDriversMu                   sync.RWMutex
	nodeObservedDrivers                     map[string]string
	recentAgentAuthMu                       sync.Mutex
	recentAgentAuthNodes                    map[string]time.Time
}

const (
	maxReconcileHydrationPassBudget    = 15 * time.Second
	minReconcileHydrationAttemptBudget = 1 * time.Second
)

type hydrationBackoffEntry struct {
	failures  int
	nextRetry time.Time
	ownerUID  types.UID
}

type gcRetryEntry struct {
	failures      int
	firstFailedAt time.Time
	nextRetry     time.Time
}

type pendingRecreateBackoffEntry struct {
	failures  int
	nextRetry time.Time
	smUID     types.UID
	podUID    types.UID
}

type patchOp struct {
	Op    string      `json:"op"`
	Path  string      `json:"path"`
	Value interface{} `json:"value,omitempty"`
}

type desiredMigration struct {
	Namespace            string
	Name                 string
	LogicalKey           string
	WorkloadKind         string
	WorkloadName         string
	OwnerAPIVer          string
	OwnerUID             types.UID
	ActivePodName        string
	ActivePodUID         types.UID
	FallbackPolicy       string
	PrebuiltWorkloadName string
	ExplicitWorkloadKey  bool
	SpecFingerprint      string
	CrossCluster         bool
	Labels               map[string]string
	Annotations          map[string]string
	PodCreatedAt         time.Time
	Completed            bool
	CompletionMsg        string
	Suspended            bool
	KueueEvicted         bool
	EvictionReason       string
}

func wrapRestConfigTransport(restCfg *rest.Config, component string) {
	if restCfg == nil {
		return
	}
	prev := restCfg.WrapTransport
	restCfg.WrapTransport = func(rt http.RoundTripper) http.RoundTripper {
		if prev != nil {
			rt = prev(rt)
		}
		return metrics.WrapK8sClientTransport(component, rt)
	}
}

func configureControllerRestConfig(restCfg *rest.Config) {
	if restCfg == nil {
		return
	}
	restCfg.QPS = float32(parsePositiveFloatEnv("HIBERNAUT_KUBE_QPS", float64(defaultControllerKubeQPS)))
	burst := defaultControllerKubeBurst
	if raw := strings.TrimSpace(os.Getenv("HIBERNAUT_KUBE_BURST")); raw != "" {
		if n, err := strconv.Atoi(raw); err == nil && n > 0 {
			burst = n
		}
	}
	restCfg.Burst = burst
	wrapRestConfigTransport(restCfg, "controller")
}

func configureWebhookRestConfig(restCfg *rest.Config) {
	if restCfg == nil {
		return
	}
	restCfg.QPS = float32(parsePositiveFloatEnv("HIBERNAUT_WEBHOOK_KUBE_QPS", float64(defaultWebhookKubeQPS)))
	burst := defaultWebhookKubeBurst
	if raw := strings.TrimSpace(os.Getenv("HIBERNAUT_WEBHOOK_KUBE_BURST")); raw != "" {
		if n, err := strconv.Atoi(raw); err == nil && n > 0 {
			burst = n
		}
	}
	restCfg.Burst = burst
	wrapRestConfigTransport(restCfg, "webhook")
}

func (c *Controller) webhookKubeClient() kubernetes.Interface {
	if c == nil {
		return nil
	}
	if c.webhookClientset != nil {
		return c.webhookClientset
	}
	return c.clientset
}

func (c *Controller) webhookDynamicClient() dynamic.Interface {
	if c == nil {
		return nil
	}
	if c.webhookDynClient != nil {
		return c.webhookDynClient
	}
	return c.dynClient
}

func (c *Controller) listersReady() bool {
	return c != nil && c.informersSynced.Load()
}

func (c *Controller) informersReadyForGC() bool {
	if c == nil {
		return true
	}
	c.informersMu.RLock()
	gen := c.informerGen.Load()
	var syncFuncs []cache.InformerSynced
	for _, fn := range []cache.InformerSynced{
		c.podInformerSynced,
		c.nodeInformerSynced,
		c.jobInformerSynced,
		c.stsInformerSynced,
		c.hibernautInformerSynced,
		c.jobSetInformerSynced,
		c.pyTorchJobInformerSynced,
	} {
		if fn != nil {
			syncFuncs = append(syncFuncs, fn)
		}
	}
	c.informersMu.RUnlock()
	if gen == 0 && len(syncFuncs) == 0 {
		return true
	}
	if !c.informersSynced.Load() {
		return false
	}
	for _, fn := range syncFuncs {
		if !fn() {
			return false
		}
	}
	return true
}

func (c *Controller) emitEvent(ctx context.Context, eventType, reason, message string, refs ...events.ObjectRef) {
	if c == nil || strings.TrimSpace(reason) == "" {
		return
	}
	if c.asyncEvents != nil {
		c.asyncEvents.Emit("hibernaut-controller", "", eventType, reason, message, refs...)
		return
	}
	if c.clientset == nil {
		return
	}
	events.Emit(ctx, c.clientset, "hibernaut-controller", "", eventType, reason, message, refs...)
}

func (c *Controller) canEmitEvents() bool {
	return c != nil && (c.asyncEvents != nil || c.clientset != nil)
}

func (c *Controller) invalidateCommittedSnapshotCache(snapID string) {
	if c == nil {
		return
	}
	c.snapshotIndexCache.InvalidateSnapshot(snapID)
}

func stripLastAppliedAnnotationMap(anns map[string]string) (map[string]string, bool) {
	if len(anns) == 0 {
		return anns, false
	}
	if _, has := anns[lastAppliedConfigAnnotation]; !has {
		return anns, false
	}
	cleaned := make(map[string]string, len(anns)-1)
	for k, v := range anns {
		if k != lastAppliedConfigAnnotation {
			cleaned[k] = v
		}
	}
	if len(cleaned) == 0 {
		return nil, true
	}
	return cleaned, true
}

func podMigrationIndexFunc(obj interface{}) ([]string, error) {
	if d, ok := obj.(cache.DeletedFinalStateUnknown); ok {
		obj = d.Obj
	}
	p, ok := obj.(*corev1.Pod)
	if !ok || p == nil {
		return nil, nil
	}
	if p.Annotations != nil && p.Annotations[workload.AnnotationBypassed] == "true" {
		return nil, nil
	}
	ns := strings.TrimSpace(p.Namespace)
	if ns == "" {
		ns = "default"
	}
	var keys []string
	addKey := func(mig string) {
		mig = strings.TrimSpace(mig)
		if mig == "" {
			return
		}
		k := ns + "/" + mig
		if !slices.Contains(keys, k) {
			keys = append(keys, k)
		}
	}
	if p.Labels != nil {
		addKey(p.Labels[workload.LabelMigration])
	}
	if p.Annotations != nil {
		addKey(p.Annotations[workload.LabelMigration])
		addKey(p.Annotations["hibernaut.gke.io/migration-name"])
		addKey(p.Annotations["hibernaut.gke.io/original-migration"])
	}
	if isHibernautManagedPod(p) {
		if t, ok := workload.ResolvePodTarget(p); ok {
			addKey(t.HibernautName)
		}
	}
	return keys, nil
}

func (c *Controller) informerTransformFunc() cache.TransformFunc {
	return func(obj interface{}) (interface{}, error) {
		switch v := obj.(type) {
		case *corev1.Pod:
			if v == nil {
				return obj, nil
			}
			cp := *v
			cp.ManagedFields = nil
			if cleaned, changed := stripLastAppliedAnnotationMap(cp.Annotations); changed {
				cp.Annotations = cleaned
			}
			ctrlNS := "hibernaut-system"
			if c != nil && strings.TrimSpace(c.podNamespace) != "" {
				ctrlNS = strings.TrimSpace(c.podNamespace)
			}
			if !isHibernautManagedPod(&cp) && cp.Namespace != ctrlNS && cp.Namespace != "hibernaut-system" {
				cp.Spec.Volumes = nil
				cp.Spec.InitContainers = nil
				cp.Spec.Tolerations = nil
				cp.Status.ContainerStatuses = nil
				cp.Status.InitContainerStatuses = nil
			}
			return &cp, nil
		case *corev1.Node:
			if v == nil {
				return obj, nil
			}
			cp := *v
			cp.ManagedFields = nil
			if cleaned, changed := stripLastAppliedAnnotationMap(cp.Annotations); changed {
				cp.Annotations = cleaned
			}
			cp.Status.Images = nil
			return &cp, nil
		case *batchv1.Job:
			if v == nil {
				return obj, nil
			}
			cp := *v
			cp.ManagedFields = nil
			if cleaned, changed := stripLastAppliedAnnotationMap(cp.Annotations); changed {
				cp.Annotations = cleaned
			}
			return &cp, nil
		case *appsv1.StatefulSet:
			if v == nil {
				return obj, nil
			}
			cp := *v
			cp.ManagedFields = nil
			if cleaned, changed := stripLastAppliedAnnotationMap(cp.Annotations); changed {
				cp.Annotations = cleaned
			}
			return &cp, nil
		case *unstructured.Unstructured:
			if v == nil || v.Object == nil {
				return obj, nil
			}
			rawMeta, ok := v.Object["metadata"].(map[string]interface{})
			if !ok {
				return obj, nil
			}
			_, hasMF := rawMeta["managedFields"]
			anns := v.GetAnnotations()
			_, hasLA := anns[lastAppliedConfigAnnotation]
			if !hasMF && !hasLA {
				return obj, nil
			}
			objCopy := make(map[string]interface{}, len(v.Object))
			for k, val := range v.Object {
				objCopy[k] = val
			}
			metaCopy := make(map[string]interface{}, len(rawMeta))
			for k, val := range rawMeta {
				if k != "managedFields" {
					metaCopy[k] = val
				}
			}
			objCopy["metadata"] = metaCopy
			cp := &unstructured.Unstructured{Object: objCopy}
			if cleaned, changed := stripLastAppliedAnnotationMap(anns); changed {
				cp.SetAnnotations(cleaned)
			}
			return cp, nil
		default:
			if acc, err := meta.Accessor(obj); err == nil && acc != nil {
				if len(acc.GetManagedFields()) > 0 {
					acc.SetManagedFields(nil)
				}
				if cleaned, changed := stripLastAppliedAnnotationMap(acc.GetAnnotations()); changed {
					acc.SetAnnotations(cleaned)
				}
			}
			return obj, nil
		}
	}
}

func (c *Controller) getCachedPodReadOnly(ns, name string) *corev1.Pod {
	if !c.listersReady() || ns == "" || name == "" {
		return nil
	}
	c.informersMu.RLock()
	lister := c.podLister
	synced := c.podInformerSynced
	c.informersMu.RUnlock()
	if lister == nil || synced == nil || !synced() {
		return nil
	}
	p, err := lister.Pods(ns).Get(name)
	if err != nil || p == nil {
		return nil
	}
	return p
}

func (c *Controller) getCachedPod(ns, name string) *corev1.Pod {
	p := c.getCachedPodReadOnly(ns, name)
	if p == nil {
		return nil
	}
	return p.DeepCopy()
}

func (c *Controller) getCachedNodeReadOnly(name string) *corev1.Node {
	if !c.listersReady() || name == "" {
		return nil
	}
	c.informersMu.RLock()
	lister := c.nodeLister
	synced := c.nodeInformerSynced
	c.informersMu.RUnlock()
	if lister == nil || synced == nil || !synced() {
		return nil
	}
	n, err := lister.Get(name)
	if err != nil || n == nil {
		return nil
	}
	return n
}

func (c *Controller) getCachedNode(name string) *corev1.Node {
	n := c.getCachedNodeReadOnly(name)
	if n == nil {
		return nil
	}
	return n.DeepCopy()
}

func (c *Controller) getCachedJobReadOnly(ns, name string) *batchv1.Job {
	if !c.listersReady() || ns == "" || name == "" {
		return nil
	}
	c.informersMu.RLock()
	lister := c.jobLister
	synced := c.jobInformerSynced
	c.informersMu.RUnlock()
	if lister == nil || synced == nil || !synced() {
		return nil
	}
	j, err := lister.Jobs(ns).Get(name)
	if err != nil || j == nil {
		return nil
	}
	return j
}

func (c *Controller) getCachedStatefulSetReadOnly(ns, name string) *appsv1.StatefulSet {
	if !c.listersReady() || ns == "" || name == "" {
		return nil
	}
	c.informersMu.RLock()
	lister := c.stsLister
	synced := c.stsInformerSynced
	c.informersMu.RUnlock()
	if lister == nil || synced == nil || !synced() {
		return nil
	}
	sts, err := lister.StatefulSets(ns).Get(name)
	if err != nil || sts == nil {
		return nil
	}
	return sts
}

func (c *Controller) getCachedHibernautReadOnly(ns, name string) (*unstructured.Unstructured, bool) {
	if !c.listersReady() || ns == "" || name == "" {
		return nil, false
	}
	c.informersMu.RLock()
	lister := c.hibernautLister
	synced := c.hibernautInformerSynced
	c.informersMu.RUnlock()
	if lister == nil || synced == nil || !synced() {
		return nil, false
	}
	obj, err := lister.ByNamespace(ns).Get(name)
	if err != nil {
		if apierrors.IsNotFound(err) {
			return nil, true
		}
		return nil, false
	}
	u, ok := obj.(*unstructured.Unstructured)
	if !ok || u == nil {
		return nil, false
	}
	return u, true
}

func isNilDynamicClient(d dynamic.Interface) bool {
	if d == nil {
		return true
	}
	v := reflect.ValueOf(d)
	return v.Kind() == reflect.Ptr && v.IsNil()
}

func (c *Controller) getHibernautReadOnly(ctx context.Context, ns, name string) (*unstructured.Unstructured, error) {
	if u, authoritative := c.getCachedHibernautReadOnly(ns, name); authoritative {
		if u == nil {
			return nil, apierrors.NewNotFound(hibernautGVR.GroupResource(), name)
		}
		return u, nil
	}
	if c == nil || isNilDynamicClient(c.dynClient) {
		return nil, fmt.Errorf("missing dynamic client")
	}
	return c.dynClient.Resource(hibernautGVR).Namespace(ns).Get(ctx, name, metav1.GetOptions{})
}

func (c *Controller) getCachedJobSetReadOnly(ns, name string) *unstructured.Unstructured {
	if !c.listersReady() || ns == "" || name == "" {
		return nil
	}
	c.informersMu.RLock()
	lister := c.jobSetLister
	synced := c.jobSetInformerSynced
	c.informersMu.RUnlock()
	if lister == nil || synced == nil || !synced() {
		return nil
	}
	obj, err := lister.ByNamespace(ns).Get(name)
	if err != nil || obj == nil {
		return nil
	}
	u, ok := obj.(*unstructured.Unstructured)
	if !ok {
		return nil
	}
	return u
}

func (c *Controller) getCachedPyTorchJobReadOnly(ns, name string) *unstructured.Unstructured {
	if !c.listersReady() || ns == "" || name == "" {
		return nil
	}
	c.informersMu.RLock()
	lister := c.pyTorchJobLister
	synced := c.pyTorchJobInformerSynced
	c.informersMu.RUnlock()
	if lister == nil || synced == nil || !synced() {
		return nil
	}
	obj, err := lister.ByNamespace(ns).Get(name)
	if err != nil || obj == nil {
		return nil
	}
	u, ok := obj.(*unstructured.Unstructured)
	if !ok {
		return nil
	}
	return u
}

func (c *Controller) getCachedComputeClass(name string) *unstructured.Unstructured {
	if !c.listersReady() || name == "" {
		return nil
	}
	c.informersMu.RLock()
	lister := c.computeClassLister
	synced := c.computeClassInformerSynced
	c.informersMu.RUnlock()
	if lister == nil || synced == nil || !synced() {
		return nil
	}
	obj, err := lister.Get(name)
	if err != nil || obj == nil {
		return nil
	}
	u, ok := obj.(*unstructured.Unstructured)
	if !ok || u == nil {
		return nil
	}
	return u.DeepCopy()
}

func (c *Controller) listPodsForMigrationReadOnly(ctx context.Context, ns, smName string) ([]*corev1.Pod, error) {
	ns = strings.TrimSpace(ns)
	smName = strings.TrimSpace(smName)
	if c == nil || ns == "" || smName == "" {
		return nil, nil
	}
	if c.listersReady() {
		c.informersMu.RLock()
		indexer := c.podIndexer
		synced := c.podInformerSynced
		c.informersMu.RUnlock()
		if indexer != nil && synced != nil && synced() {
			objs, err := indexer.ByIndex(podByMigrationIndex, ns+"/"+smName)
			if err == nil {
				out := make([]*corev1.Pod, 0, len(objs))
				for _, obj := range objs {
					if p, ok := obj.(*corev1.Pod); ok && p != nil && p.Namespace == ns && podMatchesMigration(p, smName) {
						out = append(out, p)
					}
				}
				return out, nil
			}
		}
	}
	kubeClient := c.clientset
	if kubeClient == nil {
		kubeClient = c.webhookKubeClient()
	}
	if kubeClient == nil {
		return nil, nil
	}
	list, err := kubeClient.CoreV1().Pods(ns).List(ctx, metav1.ListOptions{
		LabelSelector: labelEnabled + "=true",
	})
	if err != nil {
		return nil, err
	}
	out := make([]*corev1.Pod, 0, len(list.Items))
	for i := range list.Items {
		p := &list.Items[i]
		if podMatchesMigration(p, smName) {
			out = append(out, p)
		}
	}
	return out, nil
}

func (c *Controller) listOptionalGVRReadOnly(ctx context.Context, gvr schema.GroupVersionResource) ([]*unstructured.Unstructured, error) {
	if c == nil {
		return nil, nil
	}
	if c.listersReady() {
		c.informersMu.RLock()
		var lister cache.GenericLister
		var synced cache.InformerSynced
		switch gvr {
		case jobSetGVR:
			lister = c.jobSetLister
			synced = c.jobSetInformerSynced
		case pyTorchJobGVR:
			lister = c.pyTorchJobLister
			synced = c.pyTorchJobInformerSynced
		}
		isPending := slices.Contains(c.pendingOptionalGVRs, gvr)
		c.informersMu.RUnlock()
		if lister != nil && synced != nil && synced() {
			objs, err := lister.List(labels.Everything())
			if err == nil {
				out := make([]*unstructured.Unstructured, 0, len(objs))
				for _, obj := range objs {
					if u, ok := obj.(*unstructured.Unstructured); ok && u != nil {
						out = append(out, u)
					}
				}
				return out, nil
			}
		} else if lister == nil && isPending {
			return nil, nil
		}
	}
	if c.dynClient == nil {
		return nil, nil
	}
	list, err := c.dynClient.Resource(gvr).Namespace("").List(ctx, metav1.ListOptions{ResourceVersion: "0"})
	if err != nil {
		if apierrors.IsNotFound(err) || meta.IsNoMatchError(err) {
			return nil, nil
		}
		return nil, err
	}
	out := make([]*unstructured.Unstructured, 0, len(list.Items))
	for i := range list.Items {
		out = append(out, &list.Items[i])
	}
	return out, nil
}

func (c *Controller) listJobsReadOnly(ctx context.Context) ([]*batchv1.Job, error) {
	if c == nil {
		return nil, nil
	}
	if c.listersReady() {
		c.informersMu.RLock()
		lister := c.jobLister
		synced := c.jobInformerSynced
		c.informersMu.RUnlock()
		if lister != nil && synced != nil && synced() {
			jobs, err := lister.List(labels.Everything())
			if err == nil {
				return jobs, nil
			}
		}
	}
	if c.clientset == nil {
		return nil, fmt.Errorf("missing kubernetes client")
	}
	list, err := c.clientset.BatchV1().Jobs("").List(ctx, metav1.ListOptions{ResourceVersion: "0"})
	if err != nil {
		return nil, err
	}
	out := make([]*batchv1.Job, 0, len(list.Items))
	for i := range list.Items {
		out = append(out, &list.Items[i])
	}
	return out, nil
}

func (c *Controller) listEnabledPodsClusterWideReadOnly(ctx context.Context) ([]*corev1.Pod, error) {
	if c == nil {
		return nil, nil
	}
	if c.listersReady() {
		c.informersMu.RLock()
		lister := c.podLister
		synced := c.podInformerSynced
		c.informersMu.RUnlock()
		if lister != nil && synced != nil && synced() {
			sel := labels.SelectorFromSet(labels.Set{labelEnabled: "true"})
			pods, err := lister.List(sel)
			if err == nil {
				return pods, nil
			}
		}
	}
	if c.clientset == nil {
		return nil, fmt.Errorf("missing kubernetes client")
	}
	list, err := c.clientset.CoreV1().Pods("").List(ctx, metav1.ListOptions{
		LabelSelector: labelEnabled + "=true",
	})
	if err != nil {
		return nil, err
	}
	out := make([]*corev1.Pod, 0, len(list.Items))
	for i := range list.Items {
		out = append(out, &list.Items[i])
	}
	return out, nil
}

func (c *Controller) listStatefulSetsReadOnly(ctx context.Context) ([]*appsv1.StatefulSet, error) {
	if c == nil {
		return nil, nil
	}
	if c.listersReady() {
		c.informersMu.RLock()
		lister := c.stsLister
		synced := c.stsInformerSynced
		c.informersMu.RUnlock()
		if lister != nil && synced != nil && synced() {
			stss, err := lister.List(labels.Everything())
			if err == nil {
				return stss, nil
			}
		}
	}
	if c.clientset == nil {
		return nil, nil
	}
	list, err := c.clientset.AppsV1().StatefulSets("").List(ctx, metav1.ListOptions{ResourceVersion: "0"})
	if err != nil {
		if apierrors.IsNotFound(err) || meta.IsNoMatchError(err) {
			return nil, nil
		}
		return nil, err
	}
	out := make([]*appsv1.StatefulSet, 0, len(list.Items))
	for i := range list.Items {
		out = append(out, &list.Items[i])
	}
	return out, nil
}

func (c *Controller) listHibernautsReadOnly(ctx context.Context) ([]*unstructured.Unstructured, error) {
	if c == nil {
		return nil, nil
	}
	if c.listersReady() {
		c.informersMu.RLock()
		lister := c.hibernautLister
		synced := c.hibernautInformerSynced
		c.informersMu.RUnlock()
		if lister != nil && synced != nil && synced() {
			objs, err := lister.List(labels.Everything())
			if err == nil {
				out := make([]*unstructured.Unstructured, 0, len(objs))
				for _, obj := range objs {
					if u, ok := obj.(*unstructured.Unstructured); ok && u != nil {
						out = append(out, u)
					}
				}
				return out, nil
			}
		}
	}
	if c.dynClient == nil {
		return nil, fmt.Errorf("missing dynamic client")
	}
	list, err := c.dynClient.Resource(hibernautGVR).Namespace("").List(ctx, metav1.ListOptions{})
	if err != nil {
		return nil, err
	}
	out := make([]*unstructured.Unstructured, 0, len(list.Items))
	for i := range list.Items {
		out = append(out, &list.Items[i])
	}
	return out, nil
}

func parseDefaultCrossClusterStockoutEnv() (time.Duration, bool) {
	raw := strings.TrimSpace(os.Getenv("HIBERNAUT_DEFAULT_CROSS_CLUSTER_STOCKOUT_EVICT_AFTER"))
	if raw == "" {
		return defaultCrossClusterStockoutEvictAfter, false
	}
	if raw == "0" || strings.EqualFold(raw, "0s") || strings.EqualFold(raw, "false") || strings.EqualFold(raw, "off") || strings.EqualFold(raw, "disabled") || strings.EqualFold(raw, "none") {
		return 0, true
	}
	if d, err := time.ParseDuration(raw); err == nil {
		if d == 0 {
			return 0, true
		}
		if d > 0 {
			return d, false
		}
	}
	return defaultCrossClusterStockoutEvictAfter, false
}

const minOrphanSweepGraceSec int64 = 300

func parseOrphanSweepGraceSec(raw string) int64 {
	graceSec := int64(defaultOrphanSweepGrace.Seconds())
	if trimmed := strings.TrimSpace(raw); trimmed != "" {
		if d, dErr := time.ParseDuration(trimmed); dErr == nil && d > 0 {
			graceSec = int64(d.Seconds())
		} else if n, nErr := strconv.ParseInt(trimmed, 10, 64); nErr == nil && n > 0 {
			graceSec = n
		}
	}
	if graceSec < minOrphanSweepGraceSec {
		graceSec = minOrphanSweepGraceSec
	}
	return graceSec
}

func parsePositiveDurationEnv(key string, fallback time.Duration) time.Duration {
	raw := strings.TrimSpace(os.Getenv(key))
	if raw == "" {
		return fallback
	}
	if d, err := time.ParseDuration(raw); err == nil && d > 0 {
		return d
	}
	return fallback
}

func clampMultiKueueStockoutHoldDuration(dur time.Duration) (time.Duration, bool) {
	if dur <= 0 {
		return defaultMultiKueueStockoutHoldDuration, false
	}
	if dur < minMultiKueueStockoutHoldDuration {
		return minMultiKueueStockoutHoldDuration, true
	}
	if dur > maxMultiKueueStockoutHoldDuration {
		return maxMultiKueueStockoutHoldDuration, true
	}
	return dur, false
}

func main() {
	if slices.Contains(os.Args[1:], "--version") {
		fmt.Println(buildinfo.Summary("hibernaut-controller"))
		return
	}
	log := logging.ConfigureLogger("stdout").WithName("hibernaut-controller")
	log.Info("Starting GKE Hibernaut controller",
		"version", buildinfo.EffectiveVersion(),
		"gitCommit", buildinfo.EffectiveGitCommit(),
	)

	baseRestCfg, err := rest.InClusterConfig()
	if err != nil {
		log.Error(err, "Failed to get in-cluster config")
		os.Exit(1)
	}
	restCfg := rest.CopyConfig(baseRestCfg)
	configureControllerRestConfig(restCfg)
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
	webhookRestCfg := rest.CopyConfig(baseRestCfg)
	configureWebhookRestConfig(webhookRestCfg)
	webhookClientset, err := kubernetes.NewForConfig(webhookRestCfg)
	if err != nil {
		log.Error(err, "Failed to create dedicated webhook clientset")
		os.Exit(1)
	}
	webhookDynClient, err := dynamic.NewForConfig(webhookRestCfg)
	if err != nil {
		log.Error(err, "Failed to create dedicated webhook dynamic client")
		os.Exit(1)
	}

	rawPrimaryBucket := strings.TrimSpace(os.Getenv("GCS_BUCKET"))
	if rawPrimaryBucket == "" {
		rawPrimaryBucket = strings.TrimSpace(os.Getenv("S3_BUCKET"))
	}
	bucket, localBucket, stateBucketExplicit, bktErr := resolveControllerBuckets(
		rawPrimaryBucket,
		os.Getenv("GCS_LOCAL_BUCKET"),
		os.Getenv("GCS_STATE_BUCKET_EXPLICIT"),
	)
	if bktErr != nil {
		log.Error(bktErr, "Invalid object storage bucket configuration",
			"gcsBucket", strings.TrimSpace(os.Getenv("GCS_BUCKET")),
			"s3Bucket", strings.TrimSpace(os.Getenv("S3_BUCKET")),
			"gcsLocalBucket", strings.TrimSpace(os.Getenv("GCS_LOCAL_BUCKET")),
		)
		os.Exit(1)
	}
	prefix := strings.TrimSpace(os.Getenv("GCS_PREFIX"))
	if prefix == "" {
		prefix = "hibernaut"
	}
	gcsClient := gcsstore.NewClient(bucket, prefix)
	if epErr := gcsClient.ValidateEndpoint(); epErr != nil {
		log.Error(epErr, "Invalid object storage endpoint configuration")
		os.Exit(1)
	}
	carriersForAll := parseControllerBoolEnv("HIBERNAUT_CUINTERPOSE_CARRIERS_FOR_ALL", true)
	storageScheme := "gs"
	if gcsClient.IsS3() {
		storageScheme = "s3"
	}
	storageURI := fmt.Sprintf("%s://%s/%s", storageScheme, bucket, prefix)
	log.Info("Configured object storage snapshot & cross-cluster state client",
		"provider", cmp.Or(strings.TrimSpace(gcsClient.Provider), gcsstore.StorageProviderGCS),
		"protocol", cmp.Or(strings.TrimSpace(gcsClient.Protocol), gcsstore.GCSProtocolAuto),
		"bucket", gcsClient.Bucket,
		"localBucket", localBucket,
		"stateBucketExplicit", stateBucketExplicit,
		"prefix", gcsClient.Prefix,
		"http_transports", gcsClient.HTTPTransportCount(),
		"cuInterposeCarriersForAll", carriersForAll,
	)

	podNamespace := cmp.Or(strings.TrimSpace(os.Getenv("POD_NAMESPACE")), "hibernaut-system")
	podName := strings.TrimSpace(os.Getenv("POD_NAME"))
	podServiceAccount := cmp.Or(strings.TrimSpace(os.Getenv("POD_SERVICE_ACCOUNT")), "hibernaut-controller-sa")
	webhookName := cmp.Or(strings.TrimSpace(os.Getenv("WEBHOOK_NAME")), webhookConfigName)
	webhookSvc := cmp.Or(strings.TrimSpace(os.Getenv("WEBHOOK_SERVICE_NAME")), "hibernaut-controller")
	agentSA := cmp.Or(strings.TrimSpace(os.Getenv("HIBERNAUT_AGENT_SA")), "hibernaut-agent-sa")
	allowLegacySA := parseControllerBoolEnv("HIBERNAUT_ALLOW_LEGACY_AGENT_SA", false)
	initImage := cmp.Or(strings.TrimSpace(os.Getenv("HIBERNAUT_INIT_IMAGE")), defaultHibernautInitImage)
	warnIfUnpinnedInitImage(log, initImage)
	agentNodeSelector, nsSelErr := parseAgentNodeSelectorEnv(os.Getenv("HIBERNAUT_AGENT_NODE_SELECTOR"))
	if nsSelErr != nil {
		log.Error(nsSelErr, "Invalid HIBERNAUT_AGENT_NODE_SELECTOR environment variable")
		os.Exit(1)
	}
	orphanSweepGraceSec := parseOrphanSweepGraceSec(os.Getenv("HIBERNAUT_ORPHAN_SWEEP_GRACE"))
	failedSnapshotTTL := parseFailedSnapshotTTLEnv()
	defaultCrossClusterStockout, defaultCrossClusterStockoutDisabled := parseDefaultCrossClusterStockoutEnv()
	mkStockoutHoldEnabled := parseControllerBoolEnv("HIBERNAUT_MULTIKUEUE_STOCKOUT_HOLD_ENABLED", false)
	mkStockoutHoldDur := parsePositiveDurationEnv("HIBERNAUT_MULTIKUEUE_STOCKOUT_HOLD_DURATION", defaultMultiKueueStockoutHoldDuration)
	if clampedHoldDur, clamped := clampMultiKueueStockoutHoldDuration(mkStockoutHoldDur); clamped {
		log.Info("WARNING: Clamped HIBERNAUT_MULTIKUEUE_STOCKOUT_HOLD_DURATION to [5s, 60m] safety bounds",
			"configured", mkStockoutHoldDur.String(),
			"effective", clampedHoldDur.String(),
		)
		mkStockoutHoldDur = clampedHoldDur
	}
	mkStockoutMaxHoldDur := parsePositiveDurationEnv("HIBERNAUT_MULTIKUEUE_STOCKOUT_MAX_HOLD_DURATION", defaultMultiKueueStockoutMaxHoldDuration)
	if clampedMaxHoldDur, clamped := clampMultiKueueStockoutMaxHoldDuration(mkStockoutHoldDur, mkStockoutMaxHoldDur); clamped {
		log.Info("WARNING: Clamped HIBERNAUT_MULTIKUEUE_STOCKOUT_MAX_HOLD_DURATION to [holdDuration, 60m] safety bounds",
			"configured", mkStockoutMaxHoldDur.String(),
			"effective", clampedMaxHoldDur.String(),
		)
		mkStockoutMaxHoldDur = clampedMaxHoldDur
	}
	mkStockoutBackoffFactor := parseMultiKueueStockoutBackoffFactor(os.Getenv("HIBERNAUT_MULTIKUEUE_STOCKOUT_BACKOFF_FACTOR"))
	defMaxFallbackSnaps, defMaxFallbackSnapsSet := parseDefaultMaxFallbackSnapshotsEnv()
	defMaxSnapshotAge := parseDefaultMaxSnapshotAgeEnv()
	suspendedPodRetention := parseSuspendedPodRetentionEnv()
	regionalBudgetGbps := parsePositiveFloatEnv("HIBERNAUT_REGIONAL_EGRESS_BUDGET_GBPS", defaultRegionalBudgetGbps)
	nodeRestoreGbps := parsePositiveFloatEnv("HIBERNAUT_ESTIMATED_NODE_RESTORE_GBPS", defaultNodeRestoreGbps)
	capAdvEnabled := !gcsClient.IsS3() && !strings.EqualFold(strings.TrimSpace(os.Getenv("ENABLE_CAPACITY_ADVISOR")), "false")
	metricsAddr := cmp.Or(strings.TrimSpace(os.Getenv("METRICS_ADDR")), ":2112")
	metrics.Default().EnableControllerMetrics()

	capAdvisor := NewCapacityAdvisor(capAdvEnabled, gcsClient.GetAccessToken, log.WithName("capacity-advisor"))
	capAdvisor.SetDynamicClient(dynClient)

	ctx, stop := signal.NotifyContext(context.Background(), syscall.SIGINT, syscall.SIGTERM)
	defer stop()

	tlsCert, caPEM, prestopKey, manifestKey, err := ensureSharedControllerSecrets(ctx, clientset, podNamespace, webhookSvc)
	if err != nil {
		log.Error(err, "Failed to bootstrap shared webhook TLS and internal auth secrets")
		os.Exit(1)
	}
	prevManifestKey := resolvePreviousManifestHMACKey(ctx, clientset, podNamespace)
	gcsClient.SetManifestHMACKeys(manifestKey, prevManifestKey, resolveRequireManifestHMAC())

	ctrl := &Controller{
		clientset:                               clientset,
		dynClient:                               dynClient,
		webhookClientset:                        webhookClientset,
		webhookDynClient:                        webhookDynClient,
		gcsClient:                               gcsClient,
		localBucket:                             localBucket,
		stateBucketExplicit:                     stateBucketExplicit,
		cuInterposeCarriersForAll:               carriersForAll,
		capacityAdvisor:                         capAdvisor,
		asyncEvents:                             events.NewAsyncDispatcher(ctx, clientset, events.DefaultAsyncQueueSize, events.DefaultAsyncWorkers),
		webhookName:                             webhookName,
		webhookSvcName:                          webhookSvc,
		storageURI:                              storageURI,
		podNamespace:                            podNamespace,
		podName:                                 podName,
		podServiceAccount:                       podServiceAccount,
		agentServiceAccount:                     agentSA,
		allowLegacyAgentSA:                      allowLegacySA,
		initImage:                               initImage,
		agentNodeSelector:                       agentNodeSelector,
		prestopHMACKey:                          prestopKey,
		orphanSweepGraceSec:                     orphanSweepGraceSec,
		failedSnapshotTTL:                       failedSnapshotTTL,
		defaultCrossClusterStockoutEvict:        defaultCrossClusterStockout,
		defaultCrossClusterStockoutEvictDisable: defaultCrossClusterStockoutDisabled,
		multiKueueStockoutHoldEnabled:           mkStockoutHoldEnabled,
		multiKueueStockoutHoldDuration:          mkStockoutHoldDur,
		multiKueueStockoutMaxHoldDuration:       mkStockoutMaxHoldDur,
		multiKueueStockoutBackoffFactor:         mkStockoutBackoffFactor,
		defaultMaxFallbackSnapshots:             defMaxFallbackSnaps,
		defaultMaxFallbackSnapshotsSet:          defMaxFallbackSnapsSet,
		defaultMaxSnapshotAge:                   defMaxSnapshotAge,
		suspendedPodRetention:                   suspendedPodRetention,
		regionalEgressBudgetGbps:                regionalBudgetGbps,
		estimatedNodeRestoreGbps:                nodeRestoreGbps,
		restoreSlotLeaseTTL:                     defaultRestoreSlotLeaseTTL,
		lastStateHeartbeat:                      make(map[string]time.Time),
		missingDesiredPasses:                    make(map[string]int),
		missingDesiredSince:                     make(map[string]time.Time),
		multiNodeWarned:                         make(map[string]time.Time),
		memoryLimitWarned:                       make(map[string]time.Time),
		failedSnapshotProtectedTill:             make(map[string]time.Time),
		restoreSlotLeases:                       make(map[string]restoreSlotLease),
		reconcileWakeCh:                         make(chan struct{}, 1),
		log:                                     log,
	}
	ctrl.setTLSCertificate(tlsCert, caPEM)
	ctrl.reloadAuthKeysFromSecret(ctx)
	ctrl.startAsyncDeleteWorkers(ctx, 4)

	initTokCtx, initTokCancel := context.WithTimeout(ctx, 10*time.Second)
	if rErr := gcsClient.RefreshAccessToken(initTokCtx); rErr != nil {
		log.Error(rErr, "Initial GCS token mint failed on startup; /readyz will wait until token mint succeeds")
	} else {
		ctrl.initialTokenMinted.Store(true)
	}
	initTokCancel()
	ctrl.startControllerTokenRefresh(ctx, 25*time.Minute)
	go ctrl.checkStateBucketAccessOnce(ctx)

	if err := ctrl.patchWebhookCABundle(ctx, caPEM); err != nil {
		log.Error(err, "Warning patching webhook CA bundle on startup")
	}

	go ctrl.startLeaderElectedReconciler(ctx, os.Getenv("POD_NAME"), caPEM)
	go func() {
		ticker := time.NewTicker(1 * time.Minute)
		defer ticker.Stop()
		for {
			select {
			case <-ctx.Done():
				return
			case <-ticker.C:
				ctrl.reloadTLSFromSecret(ctx)
				ctrl.reloadAuthKeysFromSecret(ctx)
			}
		}
	}()

	metricsMux := http.NewServeMux()
	metricsMux.Handle("/metrics", controllerMetricsHandler())
	metricsMux.HandleFunc("/healthz", func(w http.ResponseWriter, _ *http.Request) {
		w.WriteHeader(http.StatusOK)
		_, _ = w.Write([]byte("ok"))
	})
	metricsMux.HandleFunc("/readyz", ctrl.handleReadyz)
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
			log.Error(err, "Metrics server exited with error")
		}
	}()

	mux := http.NewServeMux()
	mux.HandleFunc("/mutate-pods", ctrl.handleMutatePods)
	mux.HandleFunc(internalauth.AgentActionPath, ctrl.handleAgentAction)
	mux.Handle("/metrics", controllerMetricsHandler())
	mux.HandleFunc("/healthz", func(w http.ResponseWriter, _ *http.Request) {
		w.WriteHeader(http.StatusOK)
		_, _ = w.Write([]byte("ok"))
	})
	mux.HandleFunc("/readyz", ctrl.handleReadyz)

	srv := &http.Server{
		Addr:              ":8443",
		Handler:           mux,
		ReadHeaderTimeout: 10 * time.Second,
		ReadTimeout:       30 * time.Second,
		WriteTimeout:      60 * time.Second,
		IdleTimeout:       120 * time.Second,
		TLSConfig: &tls.Config{
			MinVersion:     tls.VersionTLS12,
			GetCertificate: ctrl.getWebhookCertificate,
		},
	}

	go func() {
		log.Info("Starting mutating webhook server on :8443")
		if err := srv.ListenAndServeTLS("", ""); err != nil && err != http.ErrServerClosed {
			log.Error(err, "Webhook server exited with error")
			os.Exit(1)
		}
	}()

	<-ctx.Done()
	ctrl.WaitAsyncDeletes()
	if ctrl.asyncEvents != nil {
		ctrl.asyncEvents.Close()
	}
	shutdownCtx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	_ = metricsSrv.Shutdown(shutdownCtx)
	_ = srv.Shutdown(shutdownCtx)
}

func generateWebhookTLSPEMAt(svcName, namespace string, now time.Time) ([]byte, []byte, error) {
	priv, err := rsa.GenerateKey(rand.Reader, 2048)
	if err != nil {
		return nil, nil, err
	}
	serial, err := rand.Int(rand.Reader, new(big.Int).Lsh(big.NewInt(1), 128))
	if err != nil {
		return nil, nil, err
	}
	tmpl := x509.Certificate{
		SerialNumber: serial,
		Subject: pkix.Name{
			CommonName: fmt.Sprintf("%s.%s.svc", svcName, namespace),
		},
		NotBefore:             now.Add(-1 * time.Hour),
		NotAfter:              now.Add(365 * 24 * time.Hour),
		KeyUsage:              x509.KeyUsageKeyEncipherment | x509.KeyUsageDigitalSignature | x509.KeyUsageCertSign,
		ExtKeyUsage:           []x509.ExtKeyUsage{x509.ExtKeyUsageServerAuth},
		BasicConstraintsValid: true,
		IsCA:                  true,
		DNSNames: []string{
			svcName,
			fmt.Sprintf("%s.%s", svcName, namespace),
			fmt.Sprintf("%s.%s.svc", svcName, namespace),
			fmt.Sprintf("%s.%s.svc.cluster.local", svcName, namespace),
		},
	}
	derBytes, err := x509.CreateCertificate(rand.Reader, &tmpl, &tmpl, &priv.PublicKey, priv)
	if err != nil {
		return nil, nil, err
	}
	certPEM := pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: derBytes})
	keyPEM := pem.EncodeToMemory(&pem.Block{Type: "RSA PRIVATE KEY", Bytes: x509.MarshalPKCS1PrivateKey(priv)})
	return certPEM, keyPEM, nil
}

func (c *Controller) patchWebhookCABundle(ctx context.Context, caPEM []byte) error {
	if c == nil || c.clientset == nil {
		return nil
	}
	now := c.now()
	if len(caPEM) > 0 {
		c.webhookCAMu.Lock()
		if len(c.lastPatchedWebhookCA) > 0 &&
			bytes.Equal(caPEM, c.lastPatchedWebhookCA) &&
			!c.lastPatchedWebhookAt.IsZero() &&
			!now.Before(c.lastPatchedWebhookAt) &&
			now.Sub(c.lastPatchedWebhookAt) < webhookCAReverifyInterval {
			c.webhookCAMu.Unlock()
			return nil
		}
		c.webhookCAMu.Unlock()
	}

	whName := cmp.Or(c.webhookName, webhookConfigName)
	mwc, err := c.clientset.AdmissionregistrationV1().MutatingWebhookConfigurations().Get(ctx, whName, metav1.GetOptions{})
	if err != nil {
		return err
	}
	changed := false
	for i := range mwc.Webhooks {
		if !bytes.Equal(mwc.Webhooks[i].ClientConfig.CABundle, caPEM) {
			mwc.Webhooks[i].ClientConfig.CABundle = slices.Clone(caPEM)
			changed = true
		}
	}
	if !changed {
		if len(caPEM) > 0 {
			c.webhookCAMu.Lock()
			c.lastPatchedWebhookCA = slices.Clone(caPEM)
			c.lastPatchedWebhookAt = c.now()
			c.webhookCAMu.Unlock()
		}
		return nil
	}
	_, err = c.clientset.AdmissionregistrationV1().MutatingWebhookConfigurations().Update(ctx, mwc, metav1.UpdateOptions{})
	if err == nil {
		if len(caPEM) > 0 {
			c.webhookCAMu.Lock()
			c.lastPatchedWebhookCA = slices.Clone(caPEM)
			c.lastPatchedWebhookAt = c.now()
			c.webhookCAMu.Unlock()
		}
		c.log.Info("Updated MutatingWebhookConfiguration CA bundle", "name", whName)
	}
	return err
}

func (c *Controller) triggerReconcile() {
	if c == nil || c.reconcileWakeCh == nil {
		return
	}
	select {
	case c.reconcileWakeCh <- struct{}{}:
	default:
	}
}

func (c *Controller) startStandbyParentTombstoneInformers(ctx context.Context) {
	if c == nil || c.clientset == nil || c.dynClient == nil {
		return
	}
	c.standbyTombstoneOnce.Do(func() {
		transformFn := c.informerTransformFunc()
		kubeFactory := informers.NewSharedInformerFactory(c.clientset, defaultInformerResyncPeriod)
		jobInf := kubeFactory.Batch().V1().Jobs()
		_ = jobInf.Informer().SetTransform(transformFn)
		_, _ = jobInf.Informer().AddEventHandler(cache.ResourceEventHandlerFuncs{
			AddFunc: func(obj interface{}) {
				if v, ok := obj.(*batchv1.Job); ok && v != nil && batchJobSucceeded(v) &&
					c.parentWorkloadManagedByHibernaut(workload.KindJob, v, v.Spec.Template.Labels[labelEnabled] == "true") {
					c.rememberParentObservation(workload.KindJob, v.Namespace, v.Name, v.UID, true, true, ptr.Deref(v.Spec.Completions, 1) <= 1)
				}
			},
			UpdateFunc: func(_, newObj interface{}) {
				if v, ok := newObj.(*batchv1.Job); ok && v != nil && batchJobSucceeded(v) &&
					c.parentWorkloadManagedByHibernaut(workload.KindJob, v, v.Spec.Template.Labels[labelEnabled] == "true") {
					c.rememberParentObservation(workload.KindJob, v.Namespace, v.Name, v.UID, true, true, ptr.Deref(v.Spec.Completions, 1) <= 1)
				}
			},
			DeleteFunc: func(obj interface{}) { c.recordParentTombstone(workload.KindJob, obj) },
		})
		podInf := kubeFactory.Core().V1().Pods()
		_ = podInf.Informer().SetTransform(transformFn)
		_, _ = podInf.Informer().AddEventHandler(cache.ResourceEventHandlerFuncs{
			AddFunc: func(obj interface{}) {
				if p, ok := obj.(*corev1.Pod); ok && p != nil && p.Status.Phase == corev1.PodSucceeded {
					c.recordParentTombstone(workload.KindPod, p)
				}
			},
			UpdateFunc: func(oldObj, newObj interface{}) {
				oldPod, _ := oldObj.(*corev1.Pod)
				if p, ok := newObj.(*corev1.Pod); ok && p != nil &&
					(oldPod == nil || oldPod.Status.Phase != corev1.PodSucceeded) &&
					p.Status.Phase == corev1.PodSucceeded {
					c.recordParentTombstone(workload.KindPod, p)
				}
			},
			DeleteFunc: func(obj interface{}) { c.recordParentTombstone(workload.KindPod, obj) },
		})

		dynFactory := dynamicinformer.NewDynamicSharedInformerFactory(c.dynClient, defaultInformerResyncPeriod)
		hibInf := dynFactory.ForResource(hibernautGVR)
		_ = hibInf.Informer().SetTransform(transformFn)
		c.informersMu.Lock()
		c.standbyHibernautLister = hibInf.Lister()
		c.standbyHibernautInformerSynced = hibInf.Informer().HasSynced
		c.informersMu.Unlock()

		var syncFuncs []cache.InformerSynced
		syncFuncs = append(syncFuncs, jobInf.Informer().HasSynced, podInf.Informer().HasSynced, hibInf.Informer().HasSynced)
		for _, entry := range []struct {
			gvr  schema.GroupVersionResource
			kind string
		}{
			{gvr: jobSetGVR, kind: workload.KindJobSet},
			{gvr: pyTorchJobGVR, kind: workload.KindPyTorchJob},
		} {
			if c.hasOptionalCRDResource(ctx, entry.gvr) {
				k := entry.kind
				inf := dynFactory.ForResource(entry.gvr)
				_ = inf.Informer().SetTransform(transformFn)
				_, _ = inf.Informer().AddEventHandler(cache.ResourceEventHandlerFuncs{
					AddFunc: func(obj interface{}) {
						if u, ok := obj.(*unstructured.Unstructured); ok && u != nil && unstructuredParentSucceeded(k, u) &&
							c.parentWorkloadManagedByHibernaut(k, u, unstructuredParentTemplateEnabled(k, u)) {
							c.rememberCompletedWorkload(k, u.GetNamespace(), u.GetName(), u.GetUID())
						}
					},
					UpdateFunc: func(_, newObj interface{}) {
						if u, ok := newObj.(*unstructured.Unstructured); ok && u != nil && unstructuredParentSucceeded(k, u) &&
							c.parentWorkloadManagedByHibernaut(k, u, unstructuredParentTemplateEnabled(k, u)) {
							c.rememberCompletedWorkload(k, u.GetNamespace(), u.GetName(), u.GetUID())
						}
					},
					DeleteFunc: func(obj interface{}) { c.recordParentTombstone(k, obj) },
				})
				syncFuncs = append(syncFuncs, inf.Informer().HasSynced)
			}
		}

		kubeFactory.Start(ctx.Done())
		dynFactory.Start(ctx.Done())
		syncCtx, cancel := context.WithTimeout(ctx, 5*time.Second)
		defer cancel()
		_ = cache.WaitForCacheSync(syncCtx.Done(), syncFuncs...)
	})
}

func (c *Controller) startLeaderInformers(ctx context.Context) {
	if c == nil || c.clientset == nil || c.dynClient == nil {
		return
	}
	if c.reconcileWakeCh == nil {
		c.reconcileWakeCh = make(chan struct{}, 1)
	}
	wakeHandler := cache.ResourceEventHandlerFuncs{
		AddFunc:    func(_ interface{}) { c.triggerReconcile() },
		UpdateFunc: func(_, _ interface{}) { c.triggerReconcile() },
		DeleteFunc: func(_ interface{}) { c.triggerReconcile() },
	}
	transformFn := c.informerTransformFunc()

	kubeFactory := informers.NewSharedInformerFactory(c.clientset, defaultInformerResyncPeriod)
	podInf := kubeFactory.Core().V1().Pods()
	_ = podInf.Informer().SetTransform(transformFn)
	_ = podInf.Informer().AddIndexers(cache.Indexers{
		podByMigrationIndex: podMigrationIndexFunc,
	})
	_, _ = podInf.Informer().AddEventHandler(cache.ResourceEventHandlerFuncs{
		AddFunc: func(obj interface{}) {
			if p, ok := obj.(*corev1.Pod); ok {
				if p.Status.Phase == corev1.PodSucceeded {
					c.recordParentTombstone(workload.KindPod, p)
				}
				if isHibernautManagedPod(p) || p.Namespace == c.podNamespace {
					c.triggerReconcile()
				}
			}
		},
		UpdateFunc: func(oldObj, newObj interface{}) {
			newPod, ok := newObj.(*corev1.Pod)
			if !ok {
				return
			}
			oldPod, _ := oldObj.(*corev1.Pod)
			if (oldPod == nil || oldPod.Status.Phase != corev1.PodSucceeded) && newPod.Status.Phase == corev1.PodSucceeded {
				c.recordParentTombstone(workload.KindPod, newPod)
			}
			if isHibernautManagedPod(newPod) || newPod.Namespace == c.podNamespace {
				c.triggerReconcile()
				return
			}
			if oldPod, ok := oldObj.(*corev1.Pod); ok && isHibernautManagedPod(oldPod) {
				c.triggerReconcile()
			}
		},
		DeleteFunc: func(obj interface{}) {
			c.recordParentTombstone(workload.KindPod, obj)
			c.triggerReconcile()
		},
	})
	nodeInf := kubeFactory.Core().V1().Nodes()
	_ = nodeInf.Informer().SetTransform(transformFn)
	_, _ = nodeInf.Informer().AddEventHandler(wakeHandler)

	jobInf := kubeFactory.Batch().V1().Jobs()
	_ = jobInf.Informer().SetTransform(transformFn)
	_, _ = jobInf.Informer().AddEventHandler(wakeHandler)
	_, _ = jobInf.Informer().AddEventHandler(c.parentTombstoneHandler(workload.KindJob))

	stsInf := kubeFactory.Apps().V1().StatefulSets()
	_ = stsInf.Informer().SetTransform(transformFn)
	_, _ = stsInf.Informer().AddEventHandler(wakeHandler)

	dynFactory := dynamicinformer.NewDynamicSharedInformerFactory(c.dynClient, defaultInformerResyncPeriod)
	hibInf := dynFactory.ForResource(hibernautGVR)
	_ = hibInf.Informer().SetTransform(transformFn)
	_, _ = hibInf.Informer().AddEventHandler(wakeHandler)

	var (
		jsLister  cache.GenericLister
		jsSynced  cache.InformerSynced
		ptjLister cache.GenericLister
		ptjSynced cache.InformerSynced
		ccLister  cache.GenericLister
		ccSynced  cache.InformerSynced
		kwLister  cache.GenericLister
		kwSynced  cache.InformerSynced
	)
	var pendingOptional []schema.GroupVersionResource
	optionalGVRs := []schema.GroupVersionResource{jobSetGVR, pyTorchJobGVR}
	if curGCS := c.currentGCSClient(); curGCS == nil || !curGCS.IsS3() {
		optionalGVRs = append(optionalGVRs, computeClassGVR)
	}
	for _, gvr := range optionalGVRs {
		if c.hasOptionalCRDResource(ctx, gvr) {
			inf := dynFactory.ForResource(gvr)
			_ = inf.Informer().SetTransform(transformFn)
			_, _ = inf.Informer().AddEventHandler(wakeHandler)
			switch gvr {
			case jobSetGVR:
				_, _ = inf.Informer().AddEventHandler(c.parentTombstoneHandler(workload.KindJobSet))
				jsLister = inf.Lister()
				jsSynced = inf.Informer().HasSynced
			case pyTorchJobGVR:
				_, _ = inf.Informer().AddEventHandler(c.parentTombstoneHandler(workload.KindPyTorchJob))
				ptjLister = inf.Lister()
				ptjSynced = inf.Informer().HasSynced
			case computeClassGVR:
				ccLister = inf.Lister()
				ccSynced = inf.Informer().HasSynced
			}
		} else {
			pendingOptional = append(pendingOptional, gvr)
		}
	}
	if c.hasOptionalCRDResource(ctx, kueueWorkloadV1Beta2GVR) {
		inf := dynFactory.ForResource(kueueWorkloadV1Beta2GVR)
		_ = inf.Informer().SetTransform(transformFn)
		_, _ = inf.Informer().AddEventHandler(wakeHandler)
		kwLister = inf.Lister()
		kwSynced = inf.Informer().HasSynced
	} else if c.hasOptionalCRDResource(ctx, kueueWorkloadV1Beta1GVR) {
		inf := dynFactory.ForResource(kueueWorkloadV1Beta1GVR)
		_ = inf.Informer().SetTransform(transformFn)
		_, _ = inf.Informer().AddEventHandler(wakeHandler)
		kwLister = inf.Lister()
		kwSynced = inf.Informer().HasSynced
	} else {
		pendingOptional = append(pendingOptional, kueueWorkloadV1Beta2GVR, kueueWorkloadV1Beta1GVR)
	}

	podSynced := podInf.Informer().HasSynced
	nodeSynced := nodeInf.Informer().HasSynced
	jobSynced := jobInf.Informer().HasSynced
	stsSynced := stsInf.Informer().HasSynced
	hibSynced := hibInf.Informer().HasSynced

	c.informersMu.Lock()
	myGen := c.informerGen.Add(1)
	c.informersSynced.Store(false)
	c.podLister = podInf.Lister()
	c.podIndexer = podInf.Informer().GetIndexer()
	c.podInformerSynced = podSynced
	c.nodeLister = nodeInf.Lister()
	c.nodeInformerSynced = nodeSynced
	c.jobLister = jobInf.Lister()
	c.jobInformerSynced = jobSynced
	c.stsLister = stsInf.Lister()
	c.stsInformerSynced = stsSynced
	c.hibernautLister = hibInf.Lister()
	c.hibernautInformerSynced = hibSynced
	c.jobSetLister = jsLister
	c.jobSetInformerSynced = jsSynced
	c.pyTorchJobLister = ptjLister
	c.pyTorchJobInformerSynced = ptjSynced
	c.computeClassLister = ccLister
	c.computeClassInformerSynced = ccSynced
	c.kueueWorkloadLister = kwLister
	c.kueueWorkloadInformerSynced = kwSynced
	c.dynFactory = dynFactory
	c.optionalWakeHandler = wakeHandler
	c.pendingOptionalGVRs = pendingOptional
	c.lastOptionalCRDProbe = c.now()
	c.informersMu.Unlock()

	kubeFactory.Start(ctx.Done())
	dynFactory.Start(ctx.Done())

	syncCtx, cancel := context.WithTimeout(ctx, 10*time.Second)
	defer cancel()
	syncFuncs := []cache.InformerSynced{podSynced, nodeSynced, jobSynced, stsSynced, hibSynced}
	if jsSynced != nil {
		syncFuncs = append(syncFuncs, jsSynced)
	}
	if ptjSynced != nil {
		syncFuncs = append(syncFuncs, ptjSynced)
	}
	if ccSynced != nil {
		syncFuncs = append(syncFuncs, ccSynced)
	}
	if kwSynced != nil {
		syncFuncs = append(syncFuncs, kwSynced)
	}
	if cache.WaitForCacheSync(syncCtx.Done(), syncFuncs...) {
		if c.informerGen.Load() == myGen && ctx.Err() == nil {
			c.informersSynced.Store(true)
		}
	} else {
		go func(gen uint64) {
			if cache.WaitForCacheSync(ctx.Done(), syncFuncs...) {
				if c.informerGen.Load() == gen && ctx.Err() == nil {
					c.informersSynced.Store(true)
				}
			}
		}(myGen)
	}

	go func(gen uint64) {
		<-ctx.Done()
		c.informersMu.Lock()
		if c.informerGen.Load() == gen {
			c.informersSynced.Store(false)
			c.podLister = nil
			c.podIndexer = nil
			c.podInformerSynced = nil
			c.nodeLister = nil
			c.nodeInformerSynced = nil
			c.jobLister = nil
			c.jobInformerSynced = nil
			c.stsLister = nil
			c.stsInformerSynced = nil
			c.hibernautLister = nil
			c.hibernautInformerSynced = nil
			c.jobSetLister = nil
			c.jobSetInformerSynced = nil
			c.pyTorchJobLister = nil
			c.pyTorchJobInformerSynced = nil
			c.computeClassLister = nil
			c.computeClassInformerSynced = nil
			c.kueueWorkloadLister = nil
			c.kueueWorkloadInformerSynced = nil
			c.dynFactory = nil
			c.pendingOptionalGVRs = nil
		}
		c.informersMu.Unlock()
	}(myGen)
}

func parseAgentNodeSelectorEnv(raw string) (map[string]string, error) {
	trimmed := strings.TrimSpace(raw)
	if trimmed == "" || trimmed == "{}" || trimmed == "null" {
		return nil, nil
	}
	if strings.HasPrefix(trimmed, "{") {
		var parsed map[string]string
		if err := json.Unmarshal([]byte(trimmed), &parsed); err != nil {
			return nil, fmt.Errorf("parse JSON HIBERNAUT_AGENT_NODE_SELECTOR: %w", err)
		}
		out := make(map[string]string, len(parsed))
		for k, v := range parsed {
			kk := strings.TrimSpace(k)
			vv := strings.TrimSpace(v)
			if kk == "" {
				continue
			}
			out[kk] = vv
		}
		if len(out) == 0 {
			return nil, nil
		}
		return out, nil
	}
	out := make(map[string]string)
	for _, pair := range strings.Split(trimmed, ",") {
		pair = strings.TrimSpace(pair)
		if pair == "" {
			continue
		}
		k, v, ok := strings.Cut(pair, "=")
		if !ok || strings.TrimSpace(k) == "" {
			return nil, fmt.Errorf("invalid key=value entry %q in HIBERNAUT_AGENT_NODE_SELECTOR", pair)
		}
		out[strings.TrimSpace(k)] = strings.TrimSpace(v)
	}
	if len(out) == 0 {
		return nil, nil
	}
	return out, nil
}

func resolveControllerBuckets(rawBucket, rawLocalBucket, rawExplicit string) (string, string, bool, error) {
	explicitBucket := strings.TrimSpace(rawBucket)
	localBucket := strings.TrimSpace(rawLocalBucket)
	effectiveBucket := cmp.Or(explicitBucket, localBucket)
	if effectiveBucket == "" {
		return "", "", false, fmt.Errorf("at least one of GCS_BUCKET, GCS_LOCAL_BUCKET, or S3_BUCKET must be configured")
	}
	if err := gcsstore.ValidateBucketName(effectiveBucket); err != nil {
		return "", "", false, fmt.Errorf("validate effective snapshot bucket %q: %w", effectiveBucket, err)
	}
	if localBucket != "" && localBucket != effectiveBucket {
		if err := gcsstore.ValidateBucketName(localBucket); err != nil {
			return "", "", false, fmt.Errorf("validate GCS_LOCAL_BUCKET %q: %w", localBucket, err)
		}
	}
	stateBucketExplicit := explicitBucket != ""
	if strings.TrimSpace(rawExplicit) != "" {
		stateBucketExplicit = parseControllerBool(rawExplicit, stateBucketExplicit)
	}
	return effectiveBucket, localBucket, stateBucketExplicit, nil
}

func (c *Controller) allowRateLimitedWarning(key string, window time.Duration) bool {
	if c == nil {
		return false
	}
	now := c.now()
	c.warnMu.Lock()
	defer c.warnMu.Unlock()
	if c.rateLimitedWarned == nil {
		c.rateLimitedWarned = make(map[string]time.Time)
	}
	if last, seen := c.rateLimitedWarned[key]; seen && now.Sub(last) < window {
		return false
	}
	c.rateLimitedWarned[key] = now
	return true
}

// hibernautScopedWarningPrefixes are the allowRateLimitedWarning key prefixes whose keys
// are "<prefix>:<namespace>/<hibernaut>" or "<prefix>:<namespace>/<hibernaut>/...".
var hibernautScopedWarningPrefixes = []string{
	"pending-pod-not-recreated",
	"pending-recreate-retry",
	"pending-recreate-warn",
	"hibernaut-gc-retry",
	"completed-gc-retry",
	"gc-cleanup-incomplete",
	"peer-bucket-cleanup-skipped",
	"workload-state-hydrate",
	"workload-state-sync",
}

// pruneRateLimitedWarningsForHibernaut drops every Hibernaut-scoped rate-limited warning
// key and pending-recreate backoff entry of Hibernaut ns/name once it is deleted, so per-Pod
// keys do not accumulate forever.
func (c *Controller) pruneRateLimitedWarningsForHibernaut(ns, name string) {
	if c == nil || strings.TrimSpace(ns) == "" || strings.TrimSpace(name) == "" {
		return
	}
	scope := strings.TrimSpace(ns) + "/" + strings.TrimSpace(name)
	c.clearPendingRecreateBackoff(scope)
	c.warnMu.Lock()
	defer c.warnMu.Unlock()
	for key := range c.rateLimitedWarned {
		prefix, rest, ok := strings.Cut(key, ":")
		if !ok || !slices.Contains(hibernautScopedWarningPrefixes, prefix) {
			continue
		}
		if rest == scope || strings.HasPrefix(rest, scope+"/") {
			delete(c.rateLimitedWarned, key)
		}
	}
}

func (c *Controller) controllerEventObjectRef() events.ObjectRef {
	ns := "hibernaut-system"
	if c != nil && strings.TrimSpace(c.podNamespace) != "" {
		ns = strings.TrimSpace(c.podNamespace)
	}
	if c != nil && strings.TrimSpace(c.podName) != "" {
		return events.ObjectRef{
			APIVersion: "v1",
			Kind:       "Pod",
			Namespace:  ns,
			Name:       strings.TrimSpace(c.podName),
		}
	}
	sa := "hibernaut-controller-sa"
	if c != nil && strings.TrimSpace(c.podServiceAccount) != "" {
		sa = strings.TrimSpace(c.podServiceAccount)
	}
	return events.ObjectRef{
		APIVersion: "v1",
		Kind:       "ServiceAccount",
		Namespace:  ns,
		Name:       sa,
	}
}

func (c *Controller) handleReadyz(w http.ResponseWriter, r *http.Request) {
	if c != nil && !c.initialTokenMinted.Load() {
		gcs := c.currentGCSClient()
		if gcs == nil || gcs.HasValidAccessToken() {
			c.initialTokenMinted.Store(true)
		} else {
			rCtx, cancel := context.WithTimeout(r.Context(), 3*time.Second)
			err := gcs.RefreshAccessToken(rCtx)
			cancel()
			if err != nil {
				http.Error(w, "gcs access token unavailable: "+err.Error(), http.StatusServiceUnavailable)
				return
			}
			c.initialTokenMinted.Store(true)
		}
	}
	w.WriteHeader(http.StatusOK)
	_, _ = w.Write([]byte("ok"))
}

func (c *Controller) refreshControllerAccessTokenOnce(ctx context.Context) error {
	if c == nil {
		return nil
	}
	gcs := c.currentGCSClient()
	if gcs == nil {
		return nil
	}
	rCtx, cancel := context.WithTimeout(ctx, 10*time.Second)
	err := gcs.RefreshAccessToken(rCtx)
	cancel()
	if err == nil {
		c.initialTokenMinted.Store(true)
		return nil
	}
	metrics.RecordTokenRefreshFailure("controller")
	c.log.Error(err, "Periodic GCS access token refresh failed on controller")
	if c.canEmitEvents() && c.allowRateLimitedWarning("token-refresh-failed", 10*time.Minute) {
		msg := fmt.Sprintf("Failed to refresh controller GCS access token: %v", err)
		c.emitEvent(ctx, corev1.EventTypeWarning, events.ReasonTokenRefreshFailed, msg, c.controllerEventObjectRef())
	}
	return err
}

func (c *Controller) startControllerTokenRefresh(ctx context.Context, baseInterval time.Duration) {
	if c == nil {
		return
	}
	if baseInterval <= 0 {
		baseInterval = 25 * time.Minute
	}
	go func() {
		wait := baseInterval
		timer := time.NewTimer(wait)
		defer timer.Stop()
		for {
			select {
			case <-ctx.Done():
				return
			case <-timer.C:
				if err := c.refreshControllerAccessTokenOnce(ctx); err != nil {
					if wait > time.Minute {
						wait = 30 * time.Second
					} else if wait < 5*time.Minute {
						wait = min(wait*2, 5*time.Minute)
					}
				} else {
					wait = baseInterval
				}
				timer.Reset(wait)
			}
		}
	}()
}

func storageSchemeForClient(gcs *gcsstore.Client) string {
	if gcs != nil && gcs.IsS3() {
		return "s3"
	}
	return "gs"
}

func storageLabelForClient(gcs *gcsstore.Client) string {
	if gcs != nil && gcs.IsS3() {
		return "S3"
	}
	return "GCS"
}

func (c *Controller) checkStateBucketAccessOnce(ctx context.Context) {
	if c == nil {
		return
	}
	gcs := c.currentGCSClient()
	if gcs == nil || strings.TrimSpace(gcs.Bucket) == "" {
		return
	}
	scheme := storageSchemeForClient(gcs)
	label := storageLabelForClient(gcs)
	checkCtx, cancel := context.WithTimeout(ctx, 5*time.Second)
	loc, err := gcs.CheckBucketAccess(checkCtx)
	cancel()
	if err != nil {
		c.log.Info("WARNING: Non-blocking startup object storage state bucket check failed; continuing without gating /readyz",
			"provider", label,
			"bucket", gcs.Bucket,
			"error", err.Error(),
		)
		if c.canEmitEvents() && c.allowRateLimitedWarning("state-bucket-check:"+gcs.Bucket, 10*time.Minute) {
			msg := fmt.Sprintf("Startup %s state bucket check failed for %s://%s: %v", label, scheme, gcs.Bucket, err)
			c.emitEvent(ctx, corev1.EventTypeWarning, events.ReasonStateBucketCheckFailed, msg, c.controllerEventObjectRef())
		}
		return
	}
	c.log.Info("Verified object storage state bucket access on startup",
		"provider", label,
		"bucket", gcs.Bucket,
		"location", loc,
	)
}

func hasCrossClusterOrStockoutOptIn(labels, annotations map[string]string) (bool, string) {
	if strings.EqualFold(strings.TrimSpace(labels[workload.LabelCrossCluster]), "true") {
		return true, workload.LabelCrossCluster
	}
	if strings.EqualFold(strings.TrimSpace(annotations[workload.AnnotationCrossCluster]), "true") {
		return true, workload.AnnotationCrossCluster
	}
	if strings.TrimSpace(labels[workload.LabelKueueMultiKueueOrigin]) != "" || strings.TrimSpace(annotations[workload.LabelKueueMultiKueueOrigin]) != "" {
		return true, workload.LabelKueueMultiKueueOrigin
	}
	if strings.TrimSpace(annotations[workload.AnnotationStockoutEvict]) != "" || strings.TrimSpace(labels[workload.AnnotationStockoutEvict]) != "" {
		return true, workload.AnnotationStockoutEvict
	}
	return false, ""
}

func (c *Controller) crossClusterBucketUnsetMessage(trigger string) string {
	bkt := ""
	if c != nil {
		if gcs := c.currentGCSClient(); gcs != nil {
			bkt = gcs.Bucket
		}
	}
	return fmt.Sprintf("Workload sets %s while controller gcs.bucket was omitted and defaulted to regional gcs.localBucket (%q); configure a shared gcs.bucket across all MultiKueue peer clusters for cross-cluster continuation", trigger, bkt)
}

func (c *Controller) emitCrossClusterBucketUnsetOnce(ctx context.Context, key, trigger string, refs ...events.ObjectRef) {
	if c == nil || c.stateBucketExplicit || !c.canEmitEvents() {
		return
	}
	if !c.allowRateLimitedWarning("cross-cluster-bucket-unset:"+key, 10*time.Minute) {
		return
	}
	msg := c.crossClusterBucketUnsetMessage(trigger)
	c.log.Info("WARNING: Cross-cluster opt-in detected without explicit shared gcs.bucket", "workload", key, "trigger", trigger)
	c.emitEvent(ctx, corev1.EventTypeWarning, events.ReasonCrossClusterBucketUnset, msg, refs...)
}

func (c *Controller) emitOrphanSweepFailedOnce(ctx context.Context, key, msg string, err error) {
	if c == nil {
		return
	}
	if !c.allowRateLimitedWarning("orphan-sweep-failed:"+key, 10*time.Minute) {
		return
	}
	c.log.Error(err, msg)
	if c.canEmitEvents() {
		c.emitEvent(ctx, corev1.EventTypeWarning, events.ReasonOrphanSweepFailed, msg, c.controllerEventObjectRef())
	}
}

func (c *Controller) hasOptionalCRDResource(ctx context.Context, gvr schema.GroupVersionResource) bool {
	return c.probeOptionalCRDResource(ctx, gvr, true)
}

func (c *Controller) probeOptionalCRDResource(ctx context.Context, gvr schema.GroupVersionResource, logNotInstalled bool) bool {
	if c == nil || c.dynClient == nil {
		return false
	}
	if gvr == computeClassGVR {
		if curGCS := c.currentGCSClient(); curGCS != nil && curGCS.IsS3() {
			return false
		}
	}
	probeCtx, cancel := context.WithTimeout(ctx, 3*time.Second)
	defer cancel()
	list, err := listOptionalDynamicResource(probeCtx, c.dynClient, gvr)
	if err == nil && list == nil {
		return false
	}
	if err != nil && (apierrors.IsNotFound(err) || apierrors.IsForbidden(err) || meta.IsNoMatchError(err)) {
		if logNotInstalled {
			if apierrors.IsForbidden(err) {
				c.log.Info("Optional CRD watch skipped because RBAC is not granted (for example computeClasses.enabled=false or storage.provider=s3)",
					"group", gvr.Group, "version", gvr.Version, "resource", gvr.Resource)
			} else {
				c.log.Info("Optional CRD not yet installed at startup; will re-probe periodically in background",
					"group", gvr.Group, "version", gvr.Version, "resource", gvr.Resource)
			}
		}
		return false
	}
	return true
}

func (c *Controller) probePendingOptionalCRDs(ctx context.Context) {
	if c == nil {
		return
	}
	now := c.now()
	c.informersMu.RLock()
	pendingCount := len(c.pendingOptionalGVRs)
	lastProbe := c.lastOptionalCRDProbe
	dynFac := c.dynFactory
	wakeHandler := c.optionalWakeHandler
	pendingSnapshot := slices.Clone(c.pendingOptionalGVRs)
	c.informersMu.RUnlock()

	if pendingCount == 0 || (!lastProbe.IsZero() && now.Sub(lastProbe) < optionalCRDReprobeInterval) {
		return
	}

	var remaining []schema.GroupVersionResource
	var newlyDiscovered []schema.GroupVersionResource
	for _, gvr := range pendingSnapshot {
		if c.probeOptionalCRDResource(ctx, gvr, false) {
			newlyDiscovered = append(newlyDiscovered, gvr)
		} else {
			remaining = append(remaining, gvr)
		}
	}

	c.informersMu.Lock()
	c.lastOptionalCRDProbe = now
	c.pendingOptionalGVRs = remaining
	if dynFac != nil && len(newlyDiscovered) > 0 {
		transformFn := c.informerTransformFunc()
		for _, gvr := range newlyDiscovered {
			inf := dynFac.ForResource(gvr)
			_ = inf.Informer().SetTransform(transformFn)
			_, _ = inf.Informer().AddEventHandler(wakeHandler)
			switch gvr {
			case jobSetGVR:
				_, _ = inf.Informer().AddEventHandler(c.parentTombstoneHandler(workload.KindJobSet))
				c.jobSetLister = inf.Lister()
				c.jobSetInformerSynced = inf.Informer().HasSynced
			case pyTorchJobGVR:
				_, _ = inf.Informer().AddEventHandler(c.parentTombstoneHandler(workload.KindPyTorchJob))
				c.pyTorchJobLister = inf.Lister()
				c.pyTorchJobInformerSynced = inf.Informer().HasSynced
			case computeClassGVR:
				c.computeClassLister = inf.Lister()
				c.computeClassInformerSynced = inf.Informer().HasSynced
			case kueueWorkloadV1Beta2GVR, kueueWorkloadV1Beta1GVR:
				if c.kueueWorkloadLister == nil {
					c.kueueWorkloadLister = inf.Lister()
					c.kueueWorkloadInformerSynced = inf.Informer().HasSynced
				}
			}
			c.log.Info("Detected newly installed optional CRD; started dynamic informer",
				"group", gvr.Group, "version", gvr.Version, "resource", gvr.Resource)
		}
		dynFac.Start(ctx.Done())
	}
	c.informersMu.Unlock()
}

func (c *Controller) reconcileLoop(ctx context.Context, caPEM []byte) {
	const minReconcilePassInterval = 2 * time.Second
	ticker := time.NewTicker(minReconcilePassInterval)
	defer ticker.Stop()

	var lastPassEnd time.Time
	runPass := func() {
		c.passMu.Lock()
		defer c.passMu.Unlock()
		if ctx.Err() != nil {
			return
		}
		now := c.now()
		c.probePendingOptionalCRDs(ctx)
		if c.lastTLSCheck.IsZero() || now.Sub(c.lastTLSCheck) >= 5*time.Minute {
			c.lastTLSCheck = now
			if rotatedCA, rErr := c.maybeRotateControllerTLS(ctx, c.webhookSvcName); rErr == nil && len(rotatedCA) > 0 {
				caPEM = rotatedCA
			}
		}
		activeCA := c.currentCABundle()
		if len(activeCA) == 0 {
			activeCA = caPEM
		}
		if len(activeCA) > 0 {
			_ = c.patchWebhookCABundle(ctx, activeCA)
		}
		c.reconcileWorkloads(ctx)
		lastPassEnd = c.now()
	}

	runPass()
	for {
		select {
		case <-ctx.Done():
			return
		case <-c.reconcileWakeCh:
			waitDur := 100 * time.Millisecond
			if !lastPassEnd.IsZero() {
				if rem := minReconcilePassInterval - c.now().Sub(lastPassEnd); rem > waitDur {
					waitDur = rem
				}
			}
			coalesce := time.NewTimer(waitDur)
			select {
			case <-ctx.Done():
				coalesce.Stop()
				return
			case <-coalesce.C:
			}
			select {
			case <-c.reconcileWakeCh:
			default:
			}
			runPass()
		case <-ticker.C:
			if !lastPassEnd.IsZero() && c.now().Sub(lastPassEnd) < minReconcilePassInterval {
				continue
			}
			runPass()
		}
	}
}

type kueueEvictionInfo struct {
	evicted bool
	reason  string
}

func (c *Controller) listKueueWorkloadsReadOnly(ctx context.Context, ns string) []*unstructured.Unstructured {
	if c == nil {
		return nil
	}
	if c.listersReady() {
		c.informersMu.RLock()
		lister := c.kueueWorkloadLister
		synced := c.kueueWorkloadInformerSynced
		pendingBoth := slices.Contains(c.pendingOptionalGVRs, kueueWorkloadV1Beta2GVR) && slices.Contains(c.pendingOptionalGVRs, kueueWorkloadV1Beta1GVR)
		c.informersMu.RUnlock()
		if lister != nil && synced != nil && synced() {
			var objs []interface{}
			if ns != "" {
				raw, err := lister.ByNamespace(ns).List(labels.Everything())
				if err == nil {
					for _, o := range raw {
						objs = append(objs, o)
					}
				}
			} else {
				raw, err := lister.List(labels.Everything())
				if err == nil {
					for _, o := range raw {
						objs = append(objs, o)
					}
				}
			}
			out := make([]*unstructured.Unstructured, 0, len(objs))
			for _, o := range objs {
				if u, ok := o.(*unstructured.Unstructured); ok && u != nil {
					out = append(out, u)
				}
			}
			return out
		}
		if lister == nil && pendingBoth {
			return nil
		}
	}
	dynClient := c.dynClient
	if dynClient == nil {
		dynClient = c.webhookDynamicClient()
	}
	if dynClient == nil {
		return nil
	}
	for _, gvr := range []schema.GroupVersionResource{kueueWorkloadV1Beta2GVR, kueueWorkloadV1Beta1GVR} {
		list, err := listOptionalDynamicResource(ctx, dynClient, gvr)
		if err != nil || list == nil {
			continue
		}
		var out []*unstructured.Unstructured
		for i := range list.Items {
			if ns == "" || list.Items[i].GetNamespace() == ns {
				out = append(out, &list.Items[i])
			}
		}
		if len(list.Items) > 0 || gvr == kueueWorkloadV1Beta2GVR {
			if len(out) > 0 {
				return out
			}
		}
	}
	return nil
}

func (c *Controller) listKueueEvictions(ctx context.Context) map[string]kueueEvictionInfo {
	res := make(map[string]kueueEvictionInfo)
	items := c.listKueueWorkloadsReadOnly(ctx, "")
	for _, wl := range items {
		ns := wl.GetNamespace()
		evicted := false
		reason := ""
		conds, _, _ := unstructured.NestedSlice(wl.Object, "status", "conditions")
		for _, raw := range conds {
			cm, ok := raw.(map[string]interface{})
			if !ok {
				continue
			}
			cType, _ := cm["type"].(string)
			cStatus, _ := cm["status"].(string)
			if cType == "Evicted" && cStatus == "True" {
				evicted = true
				reason, _ = cm["reason"].(string)
				break
			}
		}
		if !evicted {
			continue
		}
		info := kueueEvictionInfo{evicted: true, reason: reason}
		wlName := wl.GetName()
		res[ns+"/workload/"+wlName] = info
		wlJobUID := ""
		if wlLabels := wl.GetLabels(); wlLabels != nil {
			if jobUID := strings.TrimSpace(wlLabels["kueue.x-k8s.io/job-uid"]); jobUID != "" {
				wlJobUID = jobUID
				if jobUID != "unknown" {
					res[ns+"/uid/"+jobUID] = info
				}
			}
		}
		hasPodOwnerRef := false
		hasForeignNonPodOwner := false
		for _, ref := range wl.GetOwnerReferences() {
			if ref.Kind == workload.KindPod {
				hasPodOwnerRef = true
			} else {
				hasForeignNonPodOwner = true
			}
			res[fmt.Sprintf("%s/%s/%s", ns, ref.Kind, ref.Name)] = info
			if ref.UID != "" {
				res[fmt.Sprintf("%s/uid/%s", ns, string(ref.UID))] = info
			}
		}
		if !hasForeignNonPodOwner {
			if wlLabels := wl.GetLabels(); wlLabels != nil {
				if pgName := strings.TrimSpace(wlLabels[workload.LabelKueuePodGroupName]); pgName != "" {
					res[ns+"/pod-group/"+pgName] = info
				}
			}
			if wlAnns := wl.GetAnnotations(); wlAnns != nil {
				if pgName := strings.TrimSpace(wlAnns[workload.LabelKueuePodGroupName]); pgName != "" {
					res[ns+"/pod-group/"+pgName] = info
				}
			}
		}
		// Upstream Kueue PodGroup Workloads carry job-uid="unknown" (or omit job-uid when
		// unowned) and are named "pod-<podGroupName>-<5hex>" (or "<podGroupName>") without a
		// foreign controller owner. Single-Pod Workloads (bound to a real Pod UID or owned by
		// a Pod without job-uid="unknown") and non-Pod Workloads are never indexed as PodGroups.
		isPodGroupWorkload := !hasForeignNonPodOwner && (wlJobUID == "unknown" || (wlJobUID == "" && !hasPodOwnerRef))
		if isPodGroupWorkload {
			res[ns+"/pod-group/"+wlName] = info
			if pgName, ok := podGroupNameFromKueueWorkloadName(wlName); ok {
				res[ns+"/pod-group/"+pgName] = info
			}
		}
	}
	return res
}

func mergeStringMaps(maps ...map[string]string) map[string]string {
	out := make(map[string]string)
	for _, m := range maps {
		for k, v := range m {
			if _, exists := out[k]; !exists && v != "" {
				out[k] = v
			}
		}
	}
	return out
}

func parseControllerBool(raw string, def bool) bool {
	switch strings.ToLower(strings.TrimSpace(raw)) {
	case "1", "true", "yes", "on", "enabled":
		return true
	case "0", "false", "no", "off", "disabled":
		return false
	default:
		return def
	}
}

func parseControllerBoolEnv(key string, def bool) bool {
	return parseControllerBool(os.Getenv(key), def)
}

func parsePositiveFloatEnv(key string, def float64) float64 {
	raw := strings.TrimSpace(os.Getenv(key))
	if raw == "" {
		return def
	}
	if v, err := strconv.ParseFloat(raw, 64); err == nil && v > 0 {
		return v
	}
	return def
}

func parseFailedSnapshotTTLEnv() time.Duration {
	raw := strings.TrimSpace(os.Getenv("HIBERNAUT_FAILED_SNAPSHOT_TTL_HOURS"))
	if raw == "" {
		return defaultFailedSnapshotTTL
	}
	if d, err := time.ParseDuration(raw); err == nil && d >= 0 {
		return d
	}
	const maxTTLHours = float64(math.MaxInt64) / float64(time.Hour)
	if h, err := strconv.ParseFloat(raw, 64); err == nil && !math.IsNaN(h) && !math.IsInf(h, 0) && h >= 0 && h <= maxTTLHours {
		if ns := h * float64(time.Hour); ns >= 0 && ns < float64(math.MaxInt64) {
			return time.Duration(ns)
		}
	}
	return defaultFailedSnapshotTTL
}

func (c *Controller) now() time.Time {
	if c != nil && c.nowFn != nil {
		return c.nowFn()
	}
	return time.Now()
}

func (c *Controller) effectiveFailedSnapshotTTL() time.Duration {
	if c != nil && c.failedSnapshotTTL > 0 {
		return c.failedSnapshotTTL
	}
	return parseFailedSnapshotTTLEnv()
}

func (c *Controller) effectiveRegionalBudgetGbps() float64 {
	if c != nil && c.regionalEgressBudgetGbps > 0 {
		return c.regionalEgressBudgetGbps
	}
	return parsePositiveFloatEnv("HIBERNAUT_REGIONAL_EGRESS_BUDGET_GBPS", defaultRegionalBudgetGbps)
}

func (c *Controller) effectiveEstimatedNodeRestoreGbps() float64 {
	if c != nil && c.estimatedNodeRestoreGbps > 0 {
		return c.estimatedNodeRestoreGbps
	}
	return parsePositiveFloatEnv("HIBERNAUT_ESTIMATED_NODE_RESTORE_GBPS", defaultNodeRestoreGbps)
}

func (c *Controller) effectiveRestoreSlotLeaseTTL() time.Duration {
	if c != nil && c.restoreSlotLeaseTTL > 0 {
		return c.restoreSlotLeaseTTL
	}
	return defaultRestoreSlotLeaseTTL
}

func (c *Controller) effectiveAntiAffinityRelaxAfter() time.Duration {
	if c != nil && c.antiAffinityRelaxAfter > 0 {
		return c.antiAffinityRelaxAfter
	}
	if raw := strings.TrimSpace(os.Getenv("HIBERNAUT_ANTIAFFINITY_RELAX_AFTER")); raw != "" {
		if d, err := time.ParseDuration(raw); err == nil && d > 0 {
			return d
		}
	}
	return defaultAntiAffinityRelaxAfter
}

func (c *Controller) effectiveIncompatibleAccelPendingTimeout() time.Duration {
	if c != nil && c.incompatibleAccelPendingTimeout > 0 {
		return c.incompatibleAccelPendingTimeout
	}
	if raw := strings.TrimSpace(os.Getenv("HIBERNAUT_INCOMPATIBLE_ACCEL_PENDING_TIMEOUT")); raw != "" {
		if d, err := time.ParseDuration(raw); err == nil && d > 0 {
			return d
		}
	}
	return defaultIncompatibleAccelPendingTimeout
}

func (c *Controller) effectiveOrphanSweepTimeout() time.Duration {
	if c != nil && c.orphanSweepTimeout > 0 {
		return c.orphanSweepTimeout
	}
	if raw := strings.TrimSpace(os.Getenv("HIBERNAUT_ORPHAN_SWEEP_TIMEOUT")); raw != "" {
		if d, err := time.ParseDuration(raw); err == nil && d > 0 {
			return d
		}
	}
	return defaultOrphanSweepTimeout
}

func (c *Controller) shouldBackoffReconcileHydration(migKey string, ownerUID types.UID, now time.Time) (bool, time.Duration) {
	if c == nil || migKey == "" {
		return false, 0
	}
	c.hydrationBackoffMu.Lock()
	defer c.hydrationBackoffMu.Unlock()
	entry, ok := c.hydrationBackoff[migKey]
	if !ok {
		return false, 0
	}
	if ownerUID != "" && entry.ownerUID != "" && entry.ownerUID != ownerUID {
		delete(c.hydrationBackoff, migKey)
		return false, 0
	}
	if now.Before(entry.nextRetry) {
		return true, entry.nextRetry.Sub(now)
	}
	return false, 0
}

func (c *Controller) recordReconcileHydrationBackoff(migKey string, ownerUID types.UID, now time.Time) time.Duration {
	if c == nil || migKey == "" {
		return 0
	}
	c.hydrationBackoffMu.Lock()
	defer c.hydrationBackoffMu.Unlock()
	if c.hydrationBackoff == nil {
		c.hydrationBackoff = make(map[string]hydrationBackoffEntry)
	}
	failures := c.hydrationBackoff[migKey].failures + 1
	delay := defaultHydrationInitialBackoff
	for step := 1; step < failures && delay < defaultHydrationMaxBackoff; step++ {
		delay *= 2
		if delay > defaultHydrationMaxBackoff {
			delay = defaultHydrationMaxBackoff
		}
	}
	c.hydrationBackoff[migKey] = hydrationBackoffEntry{
		failures:  failures,
		nextRetry: now.Add(delay),
		ownerUID:  ownerUID,
	}
	return delay
}

func (c *Controller) clearHydrationBackoff(migKey string) {
	if c == nil || migKey == "" {
		return
	}
	c.hydrationBackoffMu.Lock()
	delete(c.hydrationBackoff, migKey)
	c.hydrationBackoffMu.Unlock()
}

func (c *Controller) pruneHydrationBackoff(active map[string]bool) {
	if c == nil {
		return
	}
	c.hydrationBackoffMu.Lock()
	for k := range c.hydrationBackoff {
		if !active[k] {
			delete(c.hydrationBackoff, k)
		}
	}
	c.hydrationBackoffMu.Unlock()
}

func (c *Controller) effectiveGCMaxRetryAge() time.Duration {
	if c != nil && c.gcMaxRetryAge > 0 {
		return c.gcMaxRetryAge
	}
	if raw := strings.TrimSpace(os.Getenv("HIBERNAUT_GC_MAX_RETRY_AGE")); raw != "" {
		if d, err := time.ParseDuration(raw); err == nil && d > 0 {
			return d
		}
	}
	return defaultGCMaxRetryAge
}

func (c *Controller) effectiveIncompatibleAccelRetryMaxRunningAge() time.Duration {
	if c != nil && c.incompatibleAccelRetryMaxRunningAge > 0 {
		return c.incompatibleAccelRetryMaxRunningAge
	}
	if raw := strings.TrimSpace(os.Getenv("HIBERNAUT_INCOMPATIBLE_ACCEL_RETRY_MAX_RUNNING_AGE")); raw != "" {
		if d, err := time.ParseDuration(raw); err == nil && d > 0 {
			return d
		}
	}
	return defaultIncompatibleAccelRetryMaxRunningAge
}

func gcRetryKey(sm *unstructured.Unstructured) string {
	if sm == nil {
		return ""
	}
	if uid := strings.TrimSpace(string(sm.GetUID())); uid != "" {
		return uid
	}
	ns, name := strings.TrimSpace(sm.GetNamespace()), strings.TrimSpace(sm.GetName())
	if ns == "" || name == "" {
		return ""
	}
	return ns + "/" + name
}

func (c *Controller) shouldBackoffGCRetry(uidKey string, now time.Time) bool {
	if c == nil || uidKey == "" {
		return false
	}
	c.gcRetryMu.Lock()
	defer c.gcRetryMu.Unlock()
	entry, ok := c.gcRetryBackoff[uidKey]
	return ok && now.Before(entry.nextRetry)
}

// recordGCFailureAndCheckExpired updates the per-UID exponential backoff (2s initial up to
// 5m cap) for Hibernaut uidKey after a failed owned-bucket GC attempt and reports whether
// the failure has persisted at or past effectiveGCMaxRetryAge() (measured strictly from
// firstFailedAt observed by the controller, never releasing on the first failure when
// deletionTimestamp was already old). When allowExpire is true and a retry deadline is
// approaching, nextRetry is clamped to that deadline so the final attempt runs promptly.
func (c *Controller) recordGCFailure(uidKey string, now time.Time, allowExpire bool) (expired bool, retryAge time.Duration, delay time.Duration) {
	return c.recordGCFailureWithSeed(uidKey, now, allowExpire, time.Time{})
}

func (c *Controller) recordGCFailureWithSeed(uidKey string, now time.Time, allowExpire bool, persistedFirstAt time.Time) (expired bool, retryAge time.Duration, delay time.Duration) {
	if c == nil || uidKey == "" {
		return false, 0, 0
	}
	maxAge := c.effectiveGCMaxRetryAge()
	c.gcRetryMu.Lock()
	defer c.gcRetryMu.Unlock()
	if c.gcRetryBackoff == nil {
		c.gcRetryBackoff = make(map[string]gcRetryEntry)
	}
	prev := c.gcRetryBackoff[uidKey]
	firstAt := prev.firstFailedAt
	prevFailures := prev.failures
	if firstAt.IsZero() && !persistedFirstAt.IsZero() {
		firstAt = persistedFirstAt
		if prevFailures == 0 && persistedFirstAt.Before(now) {
			prevFailures = 1
		}
	}
	if firstAt.IsZero() {
		firstAt = now
	}
	retryAge = max(time.Duration(0), now.Sub(firstAt))
	if allowExpire && prevFailures >= 1 && maxAge > 0 && retryAge >= maxAge {
		delete(c.gcRetryBackoff, uidKey)
		return true, retryAge, 0
	}
	failures := prevFailures + 1
	delay = defaultGCInitialBackoff
	for step := 1; step < failures && delay < defaultGCMaxBackoff; step++ {
		delay *= 2
		if delay > defaultGCMaxBackoff {
			delay = defaultGCMaxBackoff
		}
	}
	nextRetry := now.Add(delay)
	if allowExpire && maxAge > 0 {
		if deadline := firstAt.Add(maxAge); nextRetry.After(deadline) && now.Before(deadline) {
			nextRetry = deadline
			delay = deadline.Sub(now)
		}
	}
	c.gcRetryBackoff[uidKey] = gcRetryEntry{
		failures:      failures,
		firstFailedAt: firstAt,
		nextRetry:     nextRetry,
	}
	return false, retryAge, delay
}

func parsePersistedGCFirstFailedAt(sm *unstructured.Unstructured) time.Time {
	if sm == nil {
		return time.Time{}
	}
	raw, _, _ := unstructured.NestedString(sm.Object, "status", "gcFirstFailedAt")
	raw = strings.TrimSpace(raw)
	if raw == "" {
		return time.Time{}
	}
	ts, err := time.Parse(time.RFC3339, raw)
	if err != nil {
		return time.Time{}
	}
	return ts
}

func (c *Controller) persistGCFirstFailedAtStatus(ctx context.Context, sm *unstructured.Unstructured, firstAt time.Time) *unstructured.Unstructured {
	if c == nil || c.dynClient == nil || sm == nil || firstAt.IsZero() {
		return sm
	}
	if cur, _, _ := unstructured.NestedString(sm.Object, "status", "gcFirstFailedAt"); strings.TrimSpace(cur) != "" {
		return sm
	}
	updated, err := c.updateCompletedHibernautStatus(ctx, sm, map[string]interface{}{
		"gcFirstFailedAt": firstAt.UTC().Format(time.RFC3339),
	})
	if err == nil && updated != nil {
		return updated
	}
	return sm
}

func (c *Controller) clearGCFirstFailedAtStatus(ctx context.Context, sm *unstructured.Unstructured) *unstructured.Unstructured {
	if c == nil || c.dynClient == nil || sm == nil {
		return sm
	}
	cur, _, _ := unstructured.NestedString(sm.Object, "status", "gcFirstFailedAt")
	if strings.TrimSpace(cur) == "" {
		return sm
	}
	updated, err := c.updateCompletedHibernautStatus(ctx, sm, map[string]interface{}{
		"gcFirstFailedAt": "",
	})
	if err == nil && updated != nil {
		return updated
	}
	return sm
}

func (c *Controller) recordGCFailureAndCheckExpired(uidKey string, now time.Time) (expired bool, retryAge time.Duration, delay time.Duration) {
	return c.recordGCFailure(uidKey, now, true)
}

func (c *Controller) clearGCRetryBackoff(uidKey string) {
	if c == nil || uidKey == "" {
		return
	}
	c.gcRetryMu.Lock()
	delete(c.gcRetryBackoff, uidKey)
	c.gcRetryMu.Unlock()
}

func (c *Controller) pruneGCRetryBackoff(liveUIDs map[string]bool) {
	if c == nil {
		return
	}
	c.gcRetryMu.Lock()
	for k := range c.gcRetryBackoff {
		if !liveUIDs[k] {
			delete(c.gcRetryBackoff, k)
		}
	}
	c.gcRetryMu.Unlock()
}

func (c *Controller) shouldBackoffPendingRecreate(migKey string, smUID, podUID types.UID, now time.Time) (bool, time.Duration) {
	if c == nil || migKey == "" {
		return false, 0
	}
	c.pendingRecreateBackoffMu.Lock()
	defer c.pendingRecreateBackoffMu.Unlock()
	entry, ok := c.pendingRecreateBackoff[migKey]
	if !ok {
		return false, 0
	}
	if (smUID != "" && entry.smUID != "" && entry.smUID != smUID) || (podUID != "" && entry.podUID != "" && entry.podUID != podUID) {
		delete(c.pendingRecreateBackoff, migKey)
		return false, 0
	}
	if now.Before(entry.nextRetry) {
		return true, entry.nextRetry.Sub(now)
	}
	return false, 0
}

func (c *Controller) recordPendingRecreateBackoff(migKey string, smUID, podUID types.UID, now time.Time) (failures int, delay time.Duration) {
	if c == nil || migKey == "" {
		return 0, 0
	}
	c.pendingRecreateBackoffMu.Lock()
	defer c.pendingRecreateBackoffMu.Unlock()
	if c.pendingRecreateBackoff == nil {
		c.pendingRecreateBackoff = make(map[string]pendingRecreateBackoffEntry)
	}
	prev := c.pendingRecreateBackoff[migKey]
	if (smUID != "" && prev.smUID != "" && prev.smUID != smUID) || (podUID != "" && prev.podUID != "" && prev.podUID != podUID) {
		prev = pendingRecreateBackoffEntry{}
	}
	failures = prev.failures + 1
	delay = defaultPendingRecreateInitialBackoff
	for step := 1; step < failures && delay < defaultPendingRecreateMaxBackoff; step++ {
		delay *= 2
		if delay > defaultPendingRecreateMaxBackoff {
			delay = defaultPendingRecreateMaxBackoff
		}
	}
	c.pendingRecreateBackoff[migKey] = pendingRecreateBackoffEntry{
		failures:  failures,
		nextRetry: now.Add(delay),
		smUID:     smUID,
		podUID:    podUID,
	}
	return failures, delay
}

func (c *Controller) clearPendingRecreateBackoff(migKey string) {
	if c == nil || migKey == "" {
		return
	}
	c.pendingRecreateBackoffMu.Lock()
	delete(c.pendingRecreateBackoff, migKey)
	c.pendingRecreateBackoffMu.Unlock()
}

func (c *Controller) prunePendingRecreateBackoff(active map[string]bool) {
	if c == nil {
		return
	}
	c.pendingRecreateBackoffMu.Lock()
	for k := range c.pendingRecreateBackoff {
		if !active[k] {
			delete(c.pendingRecreateBackoff, k)
		}
	}
	c.pendingRecreateBackoffMu.Unlock()
}

func parseBucketFromStorageURI(uri string) string {
	uri = strings.TrimSpace(uri)
	var rest string
	switch {
	case strings.HasPrefix(uri, "gs://"):
		rest = strings.TrimPrefix(uri, "gs://")
	case strings.HasPrefix(uri, "s3://"):
		rest = strings.TrimPrefix(uri, "s3://")
	default:
		return ""
	}
	if idx := strings.IndexByte(rest, '/'); idx >= 0 {
		return strings.TrimSpace(rest[:idx])
	}
	return strings.TrimSpace(rest)
}

// ownedBucketList returns the deduplicated storage buckets owned by this cluster ({effective
// state bucket, regional localBucket}). Peer buckets listed only in GCS_ALLOWED_BUCKETS or on
// hydrated status fields are read-only MultiKueue reference sources and are never included.
func (c *Controller) ownedBucketList() []string {
	var out []string
	seen := make(map[string]bool)
	add := func(b string) {
		b = strings.TrimSpace(b)
		if b != "" && !seen[b] {
			seen[b] = true
			out = append(out, b)
		}
	}
	if c != nil {
		if gcs := c.currentGCSClient(); gcs != nil {
			add(gcs.Bucket)
		}
		add(parseBucketFromStorageURI(c.storageURI))
		add(c.localBucket)
	}
	add(os.Getenv("GCS_BUCKET"))
	add(os.Getenv("GCS_LOCAL_BUCKET"))
	add(os.Getenv("S3_BUCKET"))
	return out
}

func (c *Controller) ownedBuckets() map[string]bool {
	out := make(map[string]bool)
	for _, b := range c.ownedBucketList() {
		out[b] = true
	}
	return out
}

func (c *Controller) allowedBuckets() map[string]bool {
	out := make(map[string]bool)
	add := func(b string) {
		b = strings.TrimSpace(b)
		if b != "" {
			out[b] = true
		}
	}
	if c != nil {
		if gcs := c.currentGCSClient(); gcs != nil {
			add(gcs.Bucket)
		}
		add(parseBucketFromStorageURI(c.storageURI))
		add(c.localBucket)
	}
	add(os.Getenv("GCS_BUCKET"))
	add(os.Getenv("GCS_LOCAL_BUCKET"))
	add(os.Getenv("S3_BUCKET"))
	for _, item := range strings.Split(os.Getenv("GCS_ALLOWED_BUCKETS"), ",") {
		add(item)
	}
	for _, item := range strings.Split(os.Getenv("S3_ALLOWED_BUCKETS"), ",") {
		add(item)
	}
	return out
}

func (c *Controller) isAllowedBucket(bucket string) bool {
	bucket = strings.TrimSpace(bucket)
	if bucket == "" {
		return false
	}
	return c.allowedBuckets()[bucket]
}

func (c *Controller) sanitizeTrackingAnnotations(anns map[string]string) map[string]string {
	if len(anns) == 0 {
		return anns
	}
	delete(anns, annAuthorizedGC)
	delete(anns, annRecordedGCSnapshots)
	delete(anns, annOwnerUID)
	delete(anns, annExpiredSnapshotID)
	if bkt, exists := anns[annSnapshotBucket]; exists && !c.isAllowedBucket(bkt) {
		c.log.Info("Stripping unallowlisted hibernaut.gke.io/snapshot-bucket from workload tracking metadata", "bucket", bkt)
		delete(anns, annSnapshotBucket)
	}
	return anns
}

// sanitizeIncomingPodAnnotationsOnCreate strips all hibernaut.gke.io/* and privileged
// nvidia.com/snapshot-* / nvidia.com/restore-* annotations on Pod CREATE except the
// explicit allowlist of safe user-configurable policy knobs and allowlisted buckets.
func (c *Controller) sanitizeIncomingPodAnnotationsOnCreate(in map[string]string) map[string]string {
	if len(in) == 0 {
		return nil
	}
	out := make(map[string]string, len(in))
	for k, v := range in {
		if strings.HasPrefix(k, "nvidia.com/snapshot-") || strings.HasPrefix(k, "nvidia.com/restore-") || k == "nvidia.com/enable-cuinterpose" {
			c.log.Info("Stripping privileged nvidia.com snapshot annotation on Pod CREATE", "annotation", k)
			continue
		}
		if !strings.HasPrefix(k, "hibernaut.gke.io/") {
			out[k] = v
			continue
		}
		switch k {
		case workload.AnnotationFallbackPolicy,
			workload.AnnotationWorkloadKey,
			workload.AnnotationCrossCluster,
			workload.AnnotationPurgeOnDelete,
			workload.AnnotationStockoutEvict,
			workload.AnnotationRelaxMemcgOnEvacuate,
			workload.AnnotationAllowStatefulSet,
			workload.AnnotationMaxFallbackSnapshots,
			workload.AnnotationMaxSnapshotAge,
			workload.AnnotationReplicaIndex,
			workload.AnnotationOrphanGracePeriod,
			annIndependentTasks,
			annUseLocalBucket,
			annPrestageOnSchedule,
			annLiveChunkTailing,
			annCriuAutoDedup,
			annCuInterposeCarriersForAll:
			out[k] = v
		case annSnapshotBucket:
			if c.isAllowedBucket(v) {
				out[k] = strings.TrimSpace(v)
			} else {
				c.log.Info("Stripping unallowlisted hibernaut.gke.io/snapshot-bucket on Pod CREATE", "bucket", v)
			}
		default:
			c.log.Info("Stripping privileged or internal hibernaut.gke.io annotation on Pod CREATE", "annotation", k)
		}
	}
	if len(out) == 0 {
		return nil
	}
	return out
}

func (c *Controller) startAsyncDeleteWorkers(ctx context.Context, workers int) {
	if c == nil || workers <= 0 {
		return
	}
	c.asyncDeleteMu.Lock()
	if c.asyncDeleteCh != nil {
		c.asyncDeleteMu.Unlock()
		return
	}
	ch := make(chan asyncDeleteTask, 256)
	c.asyncDeleteCh = ch
	if c.asyncDeletePending == nil {
		c.asyncDeletePending = make(map[string]bool)
	}
	c.asyncDeleteMu.Unlock()

	for i := 0; i < workers; i++ {
		go func() {
			for {
				select {
				case <-ctx.Done():
					return
				case task, ok := <-ch:
					if !ok {
						return
					}
					delCtx, cancel := context.WithTimeout(context.Background(), 2*time.Minute)
					_, _ = c.deleteSnapshotAcrossBucketsWithNS(delCtx, task.ns, task.snapID, task.extraBuckets...)
					cancel()
					c.asyncDeleteMu.Lock()
					delete(c.asyncDeletePending, task.ns+"/"+task.snapID)
					c.asyncDeleteMu.Unlock()
					c.asyncDeleteWG.Done()
				}
			}
		}()
	}
}

func (c *Controller) enqueueAsyncSnapshotDelete(ctx context.Context, ns, snapID string, extraBuckets ...string) {
	snapID = strings.TrimSpace(snapID)
	if c == nil || snapID == "" {
		return
	}
	c.invalidateCommittedSnapshotCache(snapID)
	if c.currentGCSClient() == nil {
		return
	}
	c.asyncDeleteMu.Lock()
	ch := c.asyncDeleteCh
	if ch == nil {
		c.asyncDeleteMu.Unlock()
		_, _ = c.deleteSnapshotAcrossBucketsWithNS(ctx, ns, snapID, extraBuckets...)
		return
	}
	dedupKey := ns + "/" + snapID
	if c.asyncDeletePending[dedupKey] {
		c.asyncDeleteMu.Unlock()
		return
	}
	c.asyncDeletePending[dedupKey] = true
	c.asyncDeleteWG.Add(1)
	c.asyncDeleteMu.Unlock()

	task := asyncDeleteTask{
		ns:           ns,
		snapID:       snapID,
		extraBuckets: slices.Clone(extraBuckets),
	}
	select {
	case ch <- task:
	default:
		// Queue full: execute synchronously in caller to maintain bounded memory without dropping GC work.
		_, _ = c.deleteSnapshotAcrossBucketsWithNS(ctx, ns, snapID, extraBuckets...)
		c.asyncDeleteMu.Lock()
		delete(c.asyncDeletePending, dedupKey)
		c.asyncDeleteMu.Unlock()
		c.asyncDeleteWG.Done()
	}
}

// WaitAsyncDeletes blocks until all currently queued background snapshot deletions complete.
func (c *Controller) WaitAsyncDeletes() {
	if c == nil {
		return
	}
	c.asyncDeleteWG.Wait()
}

func isSnapshotActivelyRestoring(sm *unstructured.Unstructured, snapID string, now time.Time) bool {
	if sm == nil || strings.TrimSpace(snapID) == "" {
		return false
	}
	activeID, _, _ := unstructured.NestedString(sm.Object, "status", "activeRestoreSnapshotID")
	if strings.TrimSpace(activeID) == "" || strings.TrimSpace(activeID) != strings.TrimSpace(snapID) {
		return false
	}
	startedRaw, _, _ := unstructured.NestedString(sm.Object, "status", "activeRestoreStartedAt")
	startedRaw = strings.TrimSpace(startedRaw)
	if startedRaw == "" {
		return true
	}
	startedAt, err := time.Parse(time.RFC3339, startedRaw)
	if err != nil {
		return false
	}
	return now.Sub(startedAt) < defaultActiveRestoreLeaseTTL
}

func failedSnapshotExpiryFromHibernaut(sm *unstructured.Unstructured, ttl time.Duration) (time.Time, bool) {
	if sm == nil || ttl <= 0 {
		return time.Time{}, false
	}
	phase, _, _ := unstructured.NestedString(sm.Object, "status", "phase")
	if phase == "Completed" {
		return time.Time{}, false
	}
	if cleaned, _, _ := unstructured.NestedBool(sm.Object, "status", "gcCleanedUp"); cleaned {
		return time.Time{}, false
	}
	failRaw, _, _ := unstructured.NestedString(sm.Object, "status", "lastRestoreFailureTime")
	failRaw = strings.TrimSpace(failRaw)
	if failRaw != "" {
		if ts, err := time.Parse(time.RFC3339, failRaw); err == nil {
			return ts.Add(ttl), true
		}
	}
	if phase == "Failed" {
		if ltt, _, _ := unstructured.NestedString(sm.Object, "status", "lastTransitionTime"); strings.TrimSpace(ltt) != "" {
			if ts, err := time.Parse(time.RFC3339, strings.TrimSpace(ltt)); err == nil {
				return ts.Add(ttl), true
			}
		}
	}
	return time.Time{}, false
}

type abandonedSnapshotRecord struct {
	snapID string
	bucket string
	expiry time.Time
}

func parseAbandonedSnapshotsAnnotation(raw string) []abandonedSnapshotRecord {
	raw = strings.TrimSpace(raw)
	if raw == "" {
		return nil
	}
	var out []abandonedSnapshotRecord
	for _, entry := range strings.Split(raw, ",") {
		entry = strings.TrimSpace(entry)
		if entry == "" {
			continue
		}
		lhs, rhs, ok := strings.Cut(entry, "=")
		if !ok {
			continue
		}
		exp, err := time.Parse(time.RFC3339, strings.TrimSpace(rhs))
		if err != nil {
			continue
		}
		snapPart := strings.TrimSpace(lhs)
		bucket := ""
		if at := strings.IndexByte(snapPart, '@'); at >= 0 {
			bucket = strings.TrimSpace(snapPart[at+1:])
			snapPart = strings.TrimSpace(snapPart[:at])
		}
		if snapPart == "" {
			continue
		}
		out = append(out, abandonedSnapshotRecord{
			snapID: snapPart,
			bucket: bucket,
			expiry: exp.UTC(),
		})
	}
	return out
}

func parseAbandonedSnapshotsFromSM(sm *unstructured.Unstructured) []abandonedSnapshotRecord {
	if sm == nil {
		return nil
	}
	statusRaw, _, _ := unstructured.NestedString(sm.Object, "status", "abandonedSnapshots")
	records := parseAbandonedSnapshotsAnnotation(strings.TrimSpace(statusRaw))
	if len(records) <= 1 {
		return records
	}
	bySnap := make(map[string]abandonedSnapshotRecord, len(records))
	var order []string
	for _, r := range records {
		prev, seen := bySnap[r.snapID]
		if !seen {
			order = append(order, r.snapID)
			bySnap[r.snapID] = r
			continue
		}
		if r.bucket != "" && prev.bucket == "" {
			prev.bucket = r.bucket
		}
		if r.expiry.After(prev.expiry) {
			prev.expiry = r.expiry
		}
		bySnap[r.snapID] = prev
	}
	out := make([]abandonedSnapshotRecord, 0, len(order))
	for _, id := range order {
		out = append(out, bySnap[id])
	}
	return out
}

func buildAbandonedSnapshotsAnnotationForSM(sm *unstructured.Unstructured, exp time.Time, now time.Time) string {
	if sm == nil || exp.IsZero() {
		return ""
	}
	existing := parseAbandonedSnapshotsFromSM(sm)
	bySnap := make(map[string]abandonedSnapshotRecord, len(existing)+4)
	var order []string
	for _, rec := range existing {
		if !now.Before(rec.expiry) {
			continue
		}
		if _, seen := bySnap[rec.snapID]; !seen {
			order = append(order, rec.snapID)
		}
		bySnap[rec.snapID] = rec
	}
	addField := func(idField, bktField string) {
		id, _, _ := unstructured.NestedString(sm.Object, "status", idField)
		id = strings.TrimSpace(id)
		if id == "" {
			return
		}
		bkt := ""
		if bktField != "" {
			bkt, _, _ = unstructured.NestedString(sm.Object, "status", bktField)
			bkt = strings.TrimSpace(bkt)
		}
		prev, seen := bySnap[id]
		if !seen {
			order = append(order, id)
			bySnap[id] = abandonedSnapshotRecord{snapID: id, bucket: bkt, expiry: exp.UTC()}
			return
		}
		if bkt != "" && prev.bucket == "" {
			prev.bucket = bkt
		}
		if exp.After(prev.expiry) {
			prev.expiry = exp.UTC()
		}
		bySnap[id] = prev
	}
	addField("lastSnapshotID", "snapshotBucket")
	addField("previousSnapshotID", "previousSnapshotBucket")
	addField("restoreTargetSnapshotID", "snapshotBucket")
	addField("exhaustedSnapshotID", "snapshotBucket")

	var parts []string
	for _, id := range order {
		rec := bySnap[id]
		lhs := rec.snapID
		if rec.bucket != "" {
			lhs = lhs + "@" + rec.bucket
		}
		parts = append(parts, lhs+"="+rec.expiry.UTC().Format(time.RFC3339))
	}
	return strings.Join(parts, ",")
}

func isWithinFailedSnapshotTTL(sm *unstructured.Unstructured, ttl time.Duration, now time.Time) bool {
	if exp, ok := failedSnapshotExpiryFromHibernaut(sm, ttl); ok && now.Before(exp) {
		return true
	}
	if sm != nil {
		for _, rec := range parseAbandonedSnapshotsFromSM(sm) {
			if now.Before(rec.expiry) {
				return true
			}
		}
	}
	return false
}

func (c *Controller) clearFailedSnapshotProtectionForHibernaut(sm *unstructured.Unstructured) {
	if c == nil || sm == nil {
		return
	}
	c.failedSnapshotProtectedMu.Lock()
	defer c.failedSnapshotProtectedMu.Unlock()
	if len(c.failedSnapshotProtectedTill) == 0 {
		return
	}
	for _, field := range []string{"lastSnapshotID", "previousSnapshotID", "restoreTargetSnapshotID", "exhaustedSnapshotID"} {
		if id, _, _ := unstructured.NestedString(sm.Object, "status", field); strings.TrimSpace(id) != "" {
			delete(c.failedSnapshotProtectedTill, strings.TrimSpace(id))
		}
	}
	for _, rec := range parseAbandonedSnapshotsFromSM(sm) {
		delete(c.failedSnapshotProtectedTill, rec.snapID)
	}
}

func (c *Controller) recordFailedSnapshotProtection(sm *unstructured.Unstructured, now time.Time) {
	if c == nil || sm == nil {
		return
	}
	exp, hasStatusExp := failedSnapshotExpiryFromHibernaut(sm, c.effectiveFailedSnapshotTTL())
	abandoned := parseAbandonedSnapshotsFromSM(sm)
	if (!hasStatusExp || !now.Before(exp)) && len(abandoned) == 0 {
		return
	}
	c.failedSnapshotProtectedMu.Lock()
	defer c.failedSnapshotProtectedMu.Unlock()
	if c.failedSnapshotProtectedTill == nil {
		c.failedSnapshotProtectedTill = make(map[string]time.Time)
	}
	if hasStatusExp && now.Before(exp) {
		for _, field := range []string{"lastSnapshotID", "previousSnapshotID", "restoreTargetSnapshotID", "exhaustedSnapshotID"} {
			id, _, _ := unstructured.NestedString(sm.Object, "status", field)
			id = strings.TrimSpace(id)
			if id == "" {
				continue
			}
			if prevExp, exists := c.failedSnapshotProtectedTill[id]; !exists || exp.After(prevExp) {
				c.failedSnapshotProtectedTill[id] = exp
			}
		}
	}
	for _, rec := range abandoned {
		if !now.Before(rec.expiry) {
			continue
		}
		if prevExp, exists := c.failedSnapshotProtectedTill[rec.snapID]; !exists || rec.expiry.After(prevExp) {
			c.failedSnapshotProtectedTill[rec.snapID] = rec.expiry
		}
	}
}

func (c *Controller) isProtectedFailedSnapshot(snapID string, now time.Time) bool {
	if c == nil || strings.TrimSpace(snapID) == "" {
		return false
	}
	c.failedSnapshotProtectedMu.Lock()
	defer c.failedSnapshotProtectedMu.Unlock()
	if len(c.failedSnapshotProtectedTill) == 0 {
		return false
	}
	for k, exp := range c.failedSnapshotProtectedTill {
		if !now.Before(exp) {
			delete(c.failedSnapshotProtectedTill, k)
		}
	}
	exp, ok := c.failedSnapshotProtectedTill[strings.TrimSpace(snapID)]
	return ok && now.Before(exp)
}

func (c *Controller) emitMemoryLimitAdvisoryOnce(ctx context.Context, key, msg string, refs ...events.ObjectRef) {
	if !c.canEmitEvents() {
		return
	}
	now := c.now()
	c.warnMu.Lock()
	if c.memoryLimitWarned == nil {
		c.memoryLimitWarned = make(map[string]time.Time)
	}
	last, seen := c.memoryLimitWarned[key]
	if seen && now.Sub(last) < 10*time.Minute {
		c.warnMu.Unlock()
		return
	}
	c.memoryLimitWarned[key] = now
	c.warnMu.Unlock()

	c.emitEvent(ctx, corev1.EventTypeWarning, reasonTightMemoryLimitAdvisory, msg, refs...)
}

func inspectTightMemoryLimitAdvisory(pod *corev1.Pod) (bool, string) {
	if pod == nil {
		return false, ""
	}
	const (
		giB            = int64(1024 * 1024 * 1024)
		minReqHeadroom = 16 * giB
		perGPUHeadroom = 24 * giB
		gpuResource    = corev1.ResourceName("nvidia.com/gpu")
	)
	for i := range pod.Spec.Containers {
		ctr := &pod.Spec.Containers[i]
		var gpuCount int64
		if q, ok := ctr.Resources.Limits[gpuResource]; ok && q.Value() > 0 {
			gpuCount = q.Value()
		} else if q, ok := ctr.Resources.Requests[gpuResource]; ok && q.Value() > 0 {
			gpuCount = q.Value()
		}
		if gpuCount <= 0 {
			continue
		}
		limMem, hasLim := ctr.Resources.Limits[corev1.ResourceMemory]
		if !hasLim || limMem.IsZero() || limMem.Value() <= 0 {
			continue
		}
		limBytes := limMem.Value()
		reqMem, hasReq := ctr.Resources.Requests[corev1.ResourceMemory]
		reqBytes := int64(0)
		if hasReq && !reqMem.IsZero() && reqMem.Value() > 0 {
			reqBytes = reqMem.Value()
		}
		neededHeadroom := max(minReqHeadroom, gpuCount*perGPUHeadroom)
		tight := false
		var detail string
		if reqBytes > 0 {
			headroom := limBytes - reqBytes
			if headroom < neededHeadroom {
				tight = true
				detail = fmt.Sprintf("container %q sets tight resources.limits.memory=%s with requests.memory=%s (%.1f GiB headroom < %.1f GiB recommended for %d GPU(s))",
					ctr.Name, limMem.String(), reqMem.String(), float64(headroom)/float64(giB), float64(neededHeadroom)/float64(giB), gpuCount)
			}
		} else if limBytes < neededHeadroom {
			tight = true
			detail = fmt.Sprintf("container %q sets tight resources.limits.memory=%s (< %.1f GiB recommended for %d GPU(s))",
				ctr.Name, limMem.String(), float64(neededHeadroom)/float64(giB), gpuCount)
		}
		if tight {
			msg := detail + "; Hibernaut dynamically relaxes cgroup v2 memory.max during terminal GPU evacuation when HIBERNAUT_RELAX_MEMCG_ON_EVACUATE=true without modifying Pod QoS"
			return true, msg
		}
	}
	return false, ""
}

func perfFeatureAnnotationKeys() []string {
	return []string{
		annSnapshotBucket,
		annUseLocalBucket,
		annPrestageOnSchedule,
		annLiveChunkTailing,
		annCriuAutoDedup,
		annCuInterposeCarriersForAll,
		workload.AnnotationRelaxMemcgOnEvacuate,
	}
}

func extractTrackingMetadata(labels, annotations map[string]string) (map[string]string, map[string]string) {
	keptLabels := make(map[string]string)
	for _, k := range []string{
		workload.LabelKueueQueueName,
		workload.LabelKueuePrebuiltWorkload,
		workload.LabelKueueMultiKueueOrigin,
		workload.LabelKueuePodGroupName,
		workload.LabelKueuePodGroupTotalCount,
		workload.LabelKueuePodGroupPodIndex,
		workload.LabelReplicaIndex,
		workload.LabelCrossCluster,
	} {
		if v := strings.TrimSpace(labels[k]); v != "" {
			keptLabels[k] = v
		}
	}
	keptAnns := make(map[string]string)
	annKeys := append([]string{
		workload.AnnotationCrossCluster,
		workload.AnnotationWorkloadKey,
		workload.AnnotationPurgeOnDelete,
		workload.AnnotationStockoutEvict,
		workload.AnnotationAllowStatefulSet,
		workload.AnnotationMaxFallbackSnapshots,
		workload.AnnotationMaxSnapshotAge,
		workload.AnnotationReplicaIndex,
		workload.AnnotationOrphanGracePeriod,
		annIndependentTasks,
		workload.LabelKueueQueueName,
		workload.LabelKueuePrebuiltWorkload,
		workload.LabelKueueMultiKueueOrigin,
		workload.LabelKueuePodGroupName,
		workload.LabelKueuePodGroupTotalCount,
		workload.LabelKueuePodGroupPodIndex,
	}, perfFeatureAnnotationKeys()...)
	for _, k := range annKeys {
		if v := strings.TrimSpace(annotations[k]); v != "" {
			keptAnns[k] = v
		}
	}
	return keptLabels, keptAnns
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

func (c *Controller) collectDesiredMigrations(ctx context.Context) (map[string]desiredMigration, bool, error) {
	desired := make(map[string]desiredMigration)
	kueueEvictions := c.listKueueEvictions(ctx)
	managedJobSetNames := make(map[string]bool)

	lookupEviction := func(ns, kind, name string, labels, _ map[string]string) kueueEvictionInfo {
		if info, ok := kueueEvictions[fmt.Sprintf("%s/%s/%s", ns, kind, name)]; ok {
			return info
		}
		prebuilt := strings.TrimSpace(labels[workload.LabelKueuePrebuiltWorkload])
		if prebuilt != "" {
			if info, ok := kueueEvictions[ns+"/workload/"+prebuilt]; ok {
				return info
			}
		}
		return kueueEvictionInfo{}
	}

	// 1. Reconcile JobSets (jobset.x-k8s.io/v1alpha2).
	if jsItems, err := c.listOptionalGVRReadOnly(ctx, jobSetGVR); err != nil {
		return nil, false, fmt.Errorf("list JobSets: %w", err)
	} else {
		for _, js := range jsItems {
			if js == nil || js.GetDeletionTimestamp() != nil {
				continue
			}
			ns := js.GetNamespace()
			jsName := js.GetName()
			if multi, msg := isMultiPodJobSet(js); multi {
				c.emitMultiNodeWarningOnce(ctx, ns+"/JobSet/"+jsName, msg, events.RefFromUnstructured(js, "jobset.x-k8s.io/v1alpha2", workload.KindJobSet))
				managedJobSetNames[ns+"/"+jsName] = true
				continue
			}
			topEnabled := js.GetLabels()[labelEnabled] == "true"
			suspended, _, _ := unstructured.NestedBool(js.Object, "spec", "suspend")
			termState, _, _ := unstructured.NestedString(js.Object, "status", "terminalState")
			completed := termState == "Completed" || isUnstructuredConditionTrue(js, "Completed")

			repJobs, _, _ := unstructured.NestedSlice(js.Object, "spec", "replicatedJobs")
			matchedAny := false
			for _, rawRJ := range repJobs {
				rj, ok := rawRJ.(map[string]interface{})
				if !ok {
					continue
				}
				repName, _ := rj["name"].(string)
				replicas64, hasRep, _ := unstructured.NestedInt64(rj, "replicas")
				if !hasRep || replicas64 <= 0 {
					replicas64 = 1
				}
				podLabels, _, _ := unstructured.NestedStringMap(rj, "template", "spec", "template", "metadata", "labels")
				podAnns, _, _ := unstructured.NestedStringMap(rj, "template", "spec", "template", "metadata", "annotations")
				if !topEnabled && podLabels[labelEnabled] != "true" {
					continue
				}
				matchedAny = true
				completions64, hasComp, _ := unstructured.NestedInt64(rj, "template", "spec", "completions")
				if !hasComp || completions64 <= 0 {
					completions64 = 1
				}
				if unstructuredPodSpecUsesHostNamespaces(rj, "template", "spec", "template", "spec") {
					hostMsg := fmt.Sprintf("JobSet %s/%s replicatedJob %q uses host namespaces (hostNetwork, hostPID, or hostIPC), which CRIU cannot checkpoint or restore safely; skipping Hibernaut CR creation", ns, jsName, repName)
					c.emitHostNamespaceWorkloadWarningOnce(ctx, ns+"/JobSet/"+jsName+"/"+repName, hostMsg, events.RefFromUnstructured(js, "jobset.x-k8s.io/v1alpha2", workload.KindJobSet))
					for r := 0; r < int(replicas64); r++ {
						for comp := 0; comp < int(completions64); comp++ {
							c.markPreExistingHostNsHibernautBypassed(ctx, ns, workload.ReplicaMigrationName(workload.KindJobSet, jsName, repName, r, comp), hostMsg)
						}
					}
					continue
				}
				mergedLabels := mergeStringMaps(js.GetLabels(), podLabels)
				jsPodSynth := syntheticPodFromUnstructuredSpec(mergedLabels, map[string]string{
					workload.LabelJobSetName:        jsName,
					workload.LabelReplicatedJobName: repName,
				}, rj, "template", "spec", "template", "spec")
				if evReason, warnMsg := c.detectSlurmOrPrivilegedBypass(&jsPodSynth); evReason != "" {
					c.emitUnsupportedPodSpecWorkloadWarningOnce(ctx, evReason, ns+"/JobSet/"+jsName+"/"+repName, warnMsg, events.RefFromUnstructured(js, "jobset.x-k8s.io/v1alpha2", workload.KindJobSet))
					for r := 0; r < int(replicas64); r++ {
						for comp := 0; comp < int(completions64); comp++ {
							c.markPreExistingHostNsHibernautBypassed(ctx, ns, workload.ReplicaMigrationName(workload.KindJobSet, jsName, repName, r, comp), warnMsg)
						}
					}
					continue
				}
				if rwoWarn := c.detectPodSpecRWOPVCWarning(ctx, workload.KindJobSet, ns, jsName, &jsPodSynth.Spec); rwoWarn != "" {
					c.emitRWOPVCAttachDelayWarningOnce(ctx, ns+"/JobSet/"+jsName+"/"+repName, rwoWarn, events.RefFromUnstructured(js, "jobset.x-k8s.io/v1alpha2", workload.KindJobSet))
				}
				mergedAnns := mergeStringMaps(js.GetAnnotations(), podAnns)
				fb := workload.NormalizeFallbackPolicy(mergedAnns[workload.AnnotationFallbackPolicy])
				explicitKey := workload.ExplicitWorkloadKey(mergedLabels, mergedAnns)
				hasExplicitKey := explicitKey != ""
				prebuiltWL := extractPrebuiltWorkloadName(mergedLabels, mergedAnns)
				specFP := workload.ComputePodSpecFingerprint(workload.KindJobSet, &jsPodSynth.Spec)
				evInfo := lookupEviction(ns, workload.KindJobSet, jsName, mergedLabels, mergedAnns)
				tLabels, tAnns := extractTrackingMetadata(mergedLabels, mergedAnns)
				tAnns = c.sanitizeTrackingAnnotations(tAnns)

				for r := 0; r < int(replicas64); r++ {
					for comp := 0; comp < int(completions64); comp++ {
						smName := workload.ReplicaMigrationName(workload.KindJobSet, jsName, repName, r, comp)
						repKey := fmt.Sprintf("%s-%d", repName, r)
						if comp > 0 {
							repKey = fmt.Sprintf("%s-%d", repKey, comp)
						}
						desired[ns+"/"+smName] = desiredMigration{
							Namespace:            ns,
							Name:                 smName,
							LogicalKey:           workload.BuildLogicalKey(ns, smName, repKey, explicitKey),
							WorkloadKind:         workload.KindJobSet,
							WorkloadName:         jsName,
							OwnerAPIVer:          "jobset.x-k8s.io/v1alpha2",
							OwnerUID:             js.GetUID(),
							FallbackPolicy:       fb,
							PrebuiltWorkloadName: prebuiltWL,
							ExplicitWorkloadKey:  hasExplicitKey,
							SpecFingerprint:      specFP,
							CrossCluster:         hasCrossClusterMetadata(tLabels, tAnns),
							Labels:               tLabels,
							Annotations:          tAnns,
							Completed:            completed,
							CompletionMsg:        fmt.Sprintf("JobSet %s (%s/%d) completed successfully", jsName, repName, r),
							Suspended:            suspended,
							KueueEvicted:         evInfo.evicted || (suspended && (tLabels[workload.LabelKueueQueueName] != "" || tLabels[workload.LabelKueuePrebuiltWorkload] != "")),
							EvictionReason:       evInfo.reason,
						}
					}
				}
			}
			if matchedAny {
				managedJobSetNames[ns+"/"+jsName] = true
			}
		}
	}

	// 2. Reconcile Kubeflow PyTorchJobs (kubeflow.org/v1).
	if ptjItems, err := c.listOptionalGVRReadOnly(ctx, pyTorchJobGVR); err != nil {
		return nil, false, fmt.Errorf("list PyTorchJobs: %w", err)
	} else {
		for _, ptj := range ptjItems {
			if ptj == nil || ptj.GetDeletionTimestamp() != nil {
				continue
			}
			ns := ptj.GetNamespace()
			ptjName := ptj.GetName()
			if multi, msg := isMultiPodPyTorchJob(ptj); multi {
				c.emitMultiNodeWarningOnce(ctx, ns+"/PyTorchJob/"+ptjName, msg, events.RefFromUnstructured(ptj, "kubeflow.org/v1", workload.KindPyTorchJob))
				continue
			}
			topEnabled := ptj.GetLabels()[labelEnabled] == "true"
			suspended, _, _ := unstructured.NestedBool(ptj.Object, "spec", "runPolicy", "suspend")
			completed := isUnstructuredConditionTrue(ptj, "Succeeded")

			repSpecs, _, _ := unstructured.NestedMap(ptj.Object, "spec", "pytorchReplicaSpecs")
			for rType, rawSpec := range repSpecs {
				specMap, ok := rawSpec.(map[string]interface{})
				if !ok {
					continue
				}
				replicas64, hasRep, _ := unstructured.NestedInt64(specMap, "replicas")
				if !hasRep || replicas64 <= 0 {
					replicas64 = 1
				}
				podLabels, _, _ := unstructured.NestedStringMap(specMap, "template", "metadata", "labels")
				podAnns, _, _ := unstructured.NestedStringMap(specMap, "template", "metadata", "annotations")
				if !topEnabled && podLabels[labelEnabled] != "true" {
					continue
				}
				rtLower := strings.ToLower(rType)
				if unstructuredPodSpecUsesHostNamespaces(specMap, "template", "spec") {
					hostMsg := fmt.Sprintf("PyTorchJob %s/%s replica %q uses host namespaces (hostNetwork, hostPID, or hostIPC), which CRIU cannot checkpoint or restore safely; skipping Hibernaut CR creation", ns, ptjName, rType)
					c.emitHostNamespaceWorkloadWarningOnce(ctx, ns+"/PyTorchJob/"+ptjName+"/"+rtLower, hostMsg, events.RefFromUnstructured(ptj, "kubeflow.org/v1", workload.KindPyTorchJob))
					for r := 0; r < int(replicas64); r++ {
						c.markPreExistingHostNsHibernautBypassed(ctx, ns, workload.ReplicaMigrationName(workload.KindPyTorchJob, ptjName, rtLower, r, 0), hostMsg)
					}
					continue
				}
				mergedLabels := mergeStringMaps(ptj.GetLabels(), podLabels)
				ptjPodSynth := syntheticPodFromUnstructuredSpec(mergedLabels, nil, specMap, "template", "spec")
				if evReason, warnMsg := c.detectSlurmOrPrivilegedBypass(&ptjPodSynth); evReason != "" {
					c.emitUnsupportedPodSpecWorkloadWarningOnce(ctx, evReason, ns+"/PyTorchJob/"+ptjName+"/"+rtLower, warnMsg, events.RefFromUnstructured(ptj, "kubeflow.org/v1", workload.KindPyTorchJob))
					for r := 0; r < int(replicas64); r++ {
						c.markPreExistingHostNsHibernautBypassed(ctx, ns, workload.ReplicaMigrationName(workload.KindPyTorchJob, ptjName, rtLower, r, 0), warnMsg)
					}
					continue
				}
				if rwoWarn := c.detectPodSpecRWOPVCWarning(ctx, workload.KindPyTorchJob, ns, ptjName, &ptjPodSynth.Spec); rwoWarn != "" {
					c.emitRWOPVCAttachDelayWarningOnce(ctx, ns+"/PyTorchJob/"+ptjName+"/"+rtLower, rwoWarn, events.RefFromUnstructured(ptj, "kubeflow.org/v1", workload.KindPyTorchJob))
				}
				mergedAnns := mergeStringMaps(ptj.GetAnnotations(), podAnns)
				fb := workload.NormalizeFallbackPolicy(mergedAnns[workload.AnnotationFallbackPolicy])
				explicitKey := workload.ExplicitWorkloadKey(mergedLabels, mergedAnns)
				hasExplicitKey := explicitKey != ""
				prebuiltWL := extractPrebuiltWorkloadName(mergedLabels, mergedAnns)
				specFP := workload.ComputePodSpecFingerprint(workload.KindPyTorchJob, &ptjPodSynth.Spec)
				evInfo := lookupEviction(ns, workload.KindPyTorchJob, ptjName, mergedLabels, mergedAnns)
				tLabels, tAnns := extractTrackingMetadata(mergedLabels, mergedAnns)
				tAnns = c.sanitizeTrackingAnnotations(tAnns)

				for r := 0; r < int(replicas64); r++ {
					smName := workload.ReplicaMigrationName(workload.KindPyTorchJob, ptjName, rtLower, r, 0)
					repKey := fmt.Sprintf("%s-%d", rtLower, r)
					desired[ns+"/"+smName] = desiredMigration{
						Namespace:            ns,
						Name:                 smName,
						LogicalKey:           workload.BuildLogicalKey(ns, smName, repKey, explicitKey),
						WorkloadKind:         workload.KindPyTorchJob,
						WorkloadName:         ptjName,
						OwnerAPIVer:          "kubeflow.org/v1",
						OwnerUID:             ptj.GetUID(),
						FallbackPolicy:       fb,
						PrebuiltWorkloadName: prebuiltWL,
						ExplicitWorkloadKey:  hasExplicitKey,
						SpecFingerprint:      specFP,
						CrossCluster:         hasCrossClusterMetadata(tLabels, tAnns),
						Labels:               tLabels,
						Annotations:          tAnns,
						Completed:            completed,
						CompletionMsg:        fmt.Sprintf("PyTorchJob %s (%s/%d) completed successfully", ptjName, rtLower, r),
						Suspended:            suspended,
						KueueEvicted:         evInfo.evicted || (suspended && (tLabels[workload.LabelKueueQueueName] != "" || tLabels[workload.LabelKueuePrebuiltWorkload] != "")),
						EvictionReason:       evInfo.reason,
					}
				}
			}
		}
	}

	// 3. Reconcile standalone batch/v1 Jobs (supporting both top-level and pod-template labels).
	jobItems, err := c.listJobsReadOnly(ctx)
	if err != nil {
		return nil, false, fmt.Errorf("list Jobs: %w", err)
	}
	for _, job := range jobItems {
		if job == nil || job.DeletionTimestamp != nil {
			continue
		}
		ns := job.Namespace
		if jsName := strings.TrimSpace(job.Labels[workload.LabelJobSetName]); jsName != "" && managedJobSetNames[ns+"/"+jsName] {
			continue
		}
		if job.Labels[labelEnabled] != "true" && job.Spec.Template.Labels[labelEnabled] != "true" {
			continue
		}
		if multi, msg := isMultiPodJob(job); multi {
			c.emitMultiNodeWarningOnce(ctx, ns+"/Job/"+job.Name, msg, events.ObjectRef{
				APIVersion: "batch/v1",
				Kind:       workload.KindJob,
				Namespace:  job.Namespace,
				Name:       job.Name,
				UID:        job.UID,
			})
			c.markPreExistingHostNsHibernautBypassed(ctx, ns, workload.ReplicaMigrationName(workload.KindJob, job.Name, "", 0, 0), msg)
			continue
		}
		if podSpecUsesHostNamespaces(&job.Spec.Template.Spec) {
			hostMsg := fmt.Sprintf("Job %s/%s Pod template uses host namespaces (hostNetwork, hostPID, or hostIPC), which CRIU cannot checkpoint or restore safely; skipping Hibernaut CR creation", ns, job.Name)
			c.emitHostNamespaceWorkloadWarningOnce(ctx, ns+"/Job/"+job.Name, hostMsg, events.ObjectRef{
				APIVersion: "batch/v1",
				Kind:       workload.KindJob,
				Namespace:  job.Namespace,
				Name:       job.Name,
				UID:        job.UID,
			})
			completions := max(1, int(ptr.Deref(job.Spec.Completions, 1)))
			isIndexed := job.Spec.CompletionMode != nil && *job.Spec.CompletionMode == batchv1.IndexedCompletion
			count := 1
			if isIndexed && completions > 1 {
				count = completions
			}
			for comp := 0; comp < count; comp++ {
				c.markPreExistingHostNsHibernautBypassed(ctx, ns, workload.ReplicaMigrationName(workload.KindJob, job.Name, "", 0, comp), hostMsg)
			}
			continue
		}
		mergedLabels := mergeStringMaps(job.Labels, job.Spec.Template.Labels)
		jobPodSynth := corev1.Pod{
			ObjectMeta: metav1.ObjectMeta{Labels: mergedLabels},
			Spec:       job.Spec.Template.Spec,
		}
		if evReason, warnMsg := c.detectSlurmOrPrivilegedBypass(&jobPodSynth); evReason != "" {
			c.emitUnsupportedPodSpecWorkloadWarningOnce(ctx, evReason, ns+"/Job/"+job.Name, warnMsg, events.ObjectRef{
				APIVersion: "batch/v1",
				Kind:       workload.KindJob,
				Namespace:  job.Namespace,
				Name:       job.Name,
				UID:        job.UID,
			})
			completions := max(1, int(ptr.Deref(job.Spec.Completions, 1)))
			isIndexed := job.Spec.CompletionMode != nil && *job.Spec.CompletionMode == batchv1.IndexedCompletion
			count := 1
			if isIndexed && completions > 1 {
				count = completions
			}
			for comp := 0; comp < count; comp++ {
				c.markPreExistingHostNsHibernautBypassed(ctx, ns, workload.ReplicaMigrationName(workload.KindJob, job.Name, "", 0, comp), warnMsg)
			}
			continue
		}
		if rwoWarn := c.detectPodSpecRWOPVCWarning(ctx, workload.KindJob, ns, job.Name, &job.Spec.Template.Spec); rwoWarn != "" {
			c.emitRWOPVCAttachDelayWarningOnce(ctx, ns+"/Job/"+job.Name, rwoWarn, events.ObjectRef{
				APIVersion: "batch/v1",
				Kind:       workload.KindJob,
				Namespace:  job.Namespace,
				Name:       job.Name,
				UID:        job.UID,
			})
		}
		mergedAnns := mergeStringMaps(job.Annotations, job.Spec.Template.Annotations)
		fb := workload.NormalizeFallbackPolicy(mergedAnns[workload.AnnotationFallbackPolicy])
		explicitKey := workload.ExplicitWorkloadKey(mergedLabels, mergedAnns)
		hasExplicitKey := explicitKey != ""
		prebuiltWL := extractPrebuiltWorkloadName(mergedLabels, mergedAnns)
		specFP := workload.ComputePodSpecFingerprint(workload.KindJob, &job.Spec.Template.Spec)
		evInfo := lookupEviction(ns, workload.KindJob, job.Name, mergedLabels, mergedAnns)
		tLabels, tAnns := extractTrackingMetadata(mergedLabels, mergedAnns)
		tAnns = c.sanitizeTrackingAnnotations(tAnns)

		completions := int(ptr.Deref(job.Spec.Completions, 1))
		if completions <= 0 {
			completions = 1
		}
		isIndexed := job.Spec.CompletionMode != nil && *job.Spec.CompletionMode == batchv1.IndexedCompletion
		count := 1
		if isIndexed && completions > 1 {
			count = completions
		}
		suspended := ptr.Deref(job.Spec.Suspend, false)
		completed := job.Status.Succeeded >= int32(completions)

		for comp := 0; comp < count; comp++ {
			smName := workload.ReplicaMigrationName(workload.KindJob, job.Name, "", 0, comp)
			repKey := ""
			if comp > 0 {
				repKey = strconv.Itoa(comp)
			}
			desired[ns+"/"+smName] = desiredMigration{
				Namespace:            ns,
				Name:                 smName,
				LogicalKey:           workload.BuildLogicalKey(ns, smName, repKey, explicitKey),
				WorkloadKind:         workload.KindJob,
				WorkloadName:         job.Name,
				OwnerAPIVer:          "batch/v1",
				OwnerUID:             job.UID,
				FallbackPolicy:       fb,
				PrebuiltWorkloadName: prebuiltWL,
				ExplicitWorkloadKey:  hasExplicitKey,
				SpecFingerprint:      specFP,
				CrossCluster:         hasCrossClusterMetadata(tLabels, tAnns),
				Labels:               tLabels,
				Annotations:          tAnns,
				Completed:            completed,
				CompletionMsg:        fmt.Sprintf("Job %s completed successfully (%d/%d succeeded)", job.Name, job.Status.Succeeded, completions),
				Suspended:            suspended,
				KueueEvicted:         evInfo.evicted || (suspended && (tLabels[workload.LabelKueueQueueName] != "" || tLabels[workload.LabelKueuePrebuiltWorkload] != "")),
				EvictionReason:       evInfo.reason,
			}
		}
	}

	// 4. Fail-closed Pod listing check: ensure transient apiserver/RBAC/timeout errors on
	// Pods never allow incomplete cluster state to drive destructive Hibernaut GC.
	podItems, err := c.listEnabledPodsClusterWideReadOnly(ctx)
	if err != nil {
		return nil, false, fmt.Errorf("list Pods: %w", err)
	}
	managedPods := make([]corev1.Pod, 0, len(podItems))
	for _, p := range podItems {
		if p != nil {
			managedPods = append(managedPods, *p)
		}
	}
	c.lastManagedPods = managedPods

	// 5. Reconcile explicitly opted-in apps/v1 StatefulSets.
	if stsItems, stsErr := c.listStatefulSetsReadOnly(ctx); stsErr != nil {
		return nil, false, fmt.Errorf("list StatefulSets: %w", stsErr)
	} else {
		for _, sts := range stsItems {
			if sts == nil || sts.DeletionTimestamp != nil {
				continue
			}
			ns := sts.Namespace
			if sts.Labels[labelEnabled] != "true" && sts.Spec.Template.Labels[labelEnabled] != "true" {
				continue
			}
			mergedLabels := mergeStringMaps(sts.Labels, sts.Spec.Template.Labels)
			mergedAnns := mergeStringMaps(sts.Annotations, sts.Spec.Template.Annotations)
			stsRef := events.ObjectRef{
				APIVersion: "apps/v1",
				Kind:       workload.KindStatefulSet,
				Namespace:  ns,
				Name:       sts.Name,
				UID:        sts.UID,
			}
			replicas := int(ptr.Deref(sts.Spec.Replicas, 1))
			if replicas <= 0 {
				continue
			}
			stsPodSynth := corev1.Pod{
				ObjectMeta: metav1.ObjectMeta{Labels: mergedLabels},
				Spec:       sts.Spec.Template.Spec,
			}
			if evReason, warnMsg := c.detectSlurmOrPrivilegedBypass(&stsPodSynth); evReason != "" {
				c.emitUnsupportedPodSpecWorkloadWarningOnce(ctx, evReason, ns+"/StatefulSet/"+sts.Name, warnMsg, stsRef)
				for ord := 0; ord < replicas; ord++ {
					c.markPreExistingHostNsHibernautBypassed(ctx, ns, workload.FixedPodMigrationName(workload.KindStatefulSet, fmt.Sprintf("%s-%d", sts.Name, ord)), warnMsg)
				}
				continue
			}
			if !workload.IsStatefulSetAllowed(mergedLabels, mergedAnns) {
				msg := fmt.Sprintf("StatefulSet %s/%s sets %s=true without %s=\"true\"; bypassing Hibernaut until explicitly opted in",
					ns, sts.Name, labelEnabled, workload.AnnotationAllowStatefulSet)
				c.emitUnsupportedWorkloadWarningOnce(ctx, ns+"/StatefulSet/"+sts.Name, msg, stsRef)
				continue
			}
			if rwoWarn := c.detectStatefulSetRWOPVCWarning(ctx, sts); rwoWarn != "" {
				c.emitStatefulSetPVCWarningOnce(ctx, ns+"/StatefulSet/"+sts.Name, rwoWarn, stsRef)
			}
			if podSpecUsesHostNamespaces(&sts.Spec.Template.Spec) {
				hostMsg := fmt.Sprintf("StatefulSet %s/%s Pod template uses host namespaces (hostNetwork, hostPID, or hostIPC), which CRIU cannot checkpoint or restore safely; skipping Hibernaut CR creation", ns, sts.Name)
				c.emitHostNamespaceWorkloadWarningOnce(ctx, ns+"/StatefulSet/"+sts.Name, hostMsg, stsRef)
				for ord := 0; ord < replicas; ord++ {
					c.markPreExistingHostNsHibernautBypassed(ctx, ns, workload.FixedPodMigrationName(workload.KindStatefulSet, fmt.Sprintf("%s-%d", sts.Name, ord)), hostMsg)
				}
				continue
			}
			fb := workload.NormalizeFallbackPolicy(mergedAnns[workload.AnnotationFallbackPolicy])
			explicitKey := workload.ExplicitWorkloadKey(mergedLabels, mergedAnns)
			hasExplicitKey := explicitKey != ""
			prebuiltWL := extractPrebuiltWorkloadName(mergedLabels, mergedAnns)
			specFP := workload.ComputePodSpecFingerprint(workload.KindStatefulSet, &sts.Spec.Template.Spec)
			evInfo := lookupEviction(ns, workload.KindStatefulSet, sts.Name, mergedLabels, mergedAnns)
			tLabels, tAnns := extractTrackingMetadata(mergedLabels, mergedAnns)
			tAnns = c.sanitizeTrackingAnnotations(tAnns)

			for ord := 0; ord < replicas; ord++ {
				podName := fmt.Sprintf("%s-%d", sts.Name, ord)
				smName := workload.FixedPodMigrationName(workload.KindStatefulSet, podName)
				desired[ns+"/"+smName] = desiredMigration{
					Namespace:            ns,
					Name:                 smName,
					LogicalKey:           workload.BuildLogicalKey(ns, smName, podName, explicitKey),
					WorkloadKind:         workload.KindStatefulSet,
					WorkloadName:         sts.Name,
					OwnerAPIVer:          "apps/v1",
					OwnerUID:             sts.UID,
					FallbackPolicy:       fb,
					PrebuiltWorkloadName: prebuiltWL,
					ExplicitWorkloadKey:  hasExplicitKey,
					SpecFingerprint:      specFP,
					CrossCluster:         hasCrossClusterMetadata(tLabels, tAnns),
					Labels:               tLabels,
					Annotations:          tAnns,
					KueueEvicted:         evInfo.evicted,
					EvictionReason:       evInfo.reason,
				}
			}
		}
	}

	// 6. Preserve desired entries for live standalone / PodGroup / custom-CRD KindPod Pods,
	// and emit Completed: true desired entries for cleanly Succeeded KindPod Pods so snapshots
	// and WorkloadState are garbage-collected immediately without waiting 60s.
	for i := range managedPods {
		p := &managedPods[i]
		if p.DeletionTimestamp != nil ||
			p.Annotations[workload.AnnotationBypassed] == "true" ||
			p.Status.Phase == corev1.PodSucceeded ||
			p.Status.Phase == corev1.PodFailed {
			continue
		}
		target, ok := workload.ResolvePodTarget(p)
		if !ok || target.WorkloadKind != workload.KindPod {
			continue
		}
		if evReason, warnMsg := c.detectSlurmOrPrivilegedBypass(p); evReason != "" {
			c.emitUnsupportedPodSpecWorkloadWarningOnce(ctx, evReason, p.Namespace+"/Pod/"+p.Name, warnMsg, events.RefFromPod(p))
			c.markPreExistingHostNsHibernautBypassed(ctx, target.Namespace, target.HibernautName, warnMsg)
			continue
		}
		if podSpecUsesHostNamespaces(&p.Spec) {
			hostMsg := fmt.Sprintf("Pod %s/%s uses host namespaces (hostNetwork, hostPID, or hostIPC), which CRIU cannot checkpoint or restore safely; skipping Hibernaut CR creation", p.Namespace, p.Name)
			c.markPreExistingHostNsHibernautBypassed(ctx, target.Namespace, target.HibernautName, hostMsg)
			continue
		}
		key := target.Namespace + "/" + target.HibernautName
		if _, exists := desired[key]; exists {
			continue
		}
		tLabels, tAnns := extractTrackingMetadata(p.Labels, p.Annotations)
		tAnns = c.sanitizeTrackingAnnotations(tAnns)
		ownerAPIVer := "v1"
		ownerUID := p.UID
		if effRef := kindPodEffectiveOwnerRef(p); effRef != nil {
			ownerAPIVer = cmp.Or(strings.TrimSpace(effRef.APIVersion), "v1")
			ownerUID = effRef.UID
		}
		evInfo := lookupKindPodKueueEviction(kueueEvictions, p, ownerUID)
		desired[key] = desiredMigration{
			Namespace:            target.Namespace,
			Name:                 target.HibernautName,
			LogicalKey:           target.LogicalKey,
			WorkloadKind:         workload.KindPod,
			WorkloadName:         p.Name,
			OwnerAPIVer:          ownerAPIVer,
			OwnerUID:             ownerUID,
			ActivePodName:        p.Name,
			ActivePodUID:         p.UID,
			FallbackPolicy:       workload.NormalizeFallbackPolicy(p.Annotations[workload.AnnotationFallbackPolicy]),
			PrebuiltWorkloadName: extractPrebuiltWorkloadName(p.Labels, p.Annotations),
			ExplicitWorkloadKey:  workload.PodHasExplicitWorkloadKey(p, target),
			SpecFingerprint:      workload.ComputePodSpecFingerprint(workload.KindPod, &p.Spec),
			CrossCluster:         hasCrossClusterMetadata(tLabels, tAnns),
			Labels:               tLabels,
			Annotations:          tAnns,
			Suspended:            evInfo.evicted,
			KueueEvicted:         evInfo.evicted,
			EvictionReason:       evInfo.reason,
		}
	}
	for i := range managedPods {
		p := &managedPods[i]
		if p.DeletionTimestamp != nil || !isInjectedHibernautPod(p) || !kindPodSucceededCleanly(p) {
			continue
		}
		target, ok := workload.ResolvePodTarget(p)
		if !ok || target.WorkloadKind != workload.KindPod {
			continue
		}
		if reason, _ := c.detectSlurmOrPrivilegedBypass(p); reason != "" || podSpecUsesHostNamespaces(&p.Spec) {
			continue
		}
		key := target.Namespace + "/" + target.HibernautName
		if _, exists := desired[key]; exists {
			continue
		}
		effRef := kindPodEffectiveOwnerRef(p)
		effOwnerUID := kindPodEffectiveOwnerUID(p)
		podCreatedAt := p.CreationTimestamp.Time
		if existingSM, err := c.getHibernautReadOnly(ctx, target.Namespace, target.HibernautName); err == nil && existingSM != nil {
			crCreated := existingSM.GetCreationTimestamp()
			if !crCreated.IsZero() && !p.CreationTimestamp.IsZero() && p.CreationTimestamp.Before(&crCreated) &&
				!kindPodMatchesActiveSMBinding(p, existingSM) {
				continue
			}
			if existingOwnerUID := strings.TrimSpace(existingSM.GetAnnotations()[annOwnerUID]); existingOwnerUID != "" {
				if string(effOwnerUID) != existingOwnerUID {
					continue
				}
			}
			if !c.kindPodSucceededCompletesExistingSM(ctx, p, existingSM, true) {
				continue
			}
			if !crCreated.IsZero() {
				minTS := crCreated.Time.Truncate(time.Second)
				if podCreatedAt.IsZero() || podCreatedAt.Before(minTS) {
					podCreatedAt = minTS
				}
			}
		}
		tLabels, tAnns := extractTrackingMetadata(p.Labels, p.Annotations)
		tAnns = c.sanitizeTrackingAnnotations(tAnns)
		ownerAPIVer := "v1"
		ownerUID := p.UID
		if effRef != nil {
			ownerAPIVer = cmp.Or(strings.TrimSpace(effRef.APIVersion), "v1")
			ownerUID = effRef.UID
		}
		desired[key] = desiredMigration{
			Namespace:            target.Namespace,
			Name:                 target.HibernautName,
			LogicalKey:           target.LogicalKey,
			WorkloadKind:         workload.KindPod,
			WorkloadName:         p.Name,
			OwnerAPIVer:          ownerAPIVer,
			OwnerUID:             ownerUID,
			ActivePodName:        p.Name,
			ActivePodUID:         p.UID,
			FallbackPolicy:       workload.NormalizeFallbackPolicy(p.Annotations[workload.AnnotationFallbackPolicy]),
			PrebuiltWorkloadName: extractPrebuiltWorkloadName(p.Labels, p.Annotations),
			ExplicitWorkloadKey:  workload.PodHasExplicitWorkloadKey(p, target),
			SpecFingerprint:      workload.ComputePodSpecFingerprint(workload.KindPod, &p.Spec),
			CrossCluster:         hasCrossClusterMetadata(tLabels, tAnns),
			Labels:               tLabels,
			Annotations:          tAnns,
			PodCreatedAt:         podCreatedAt,
			Completed:            true,
			CompletionMsg:        fmt.Sprintf("Pod %s completed successfully", p.Name),
		}
	}

	return desired, true, nil
}

func warnIfUnpinnedInitImage(log logr.Logger, initImage string) bool {
	if strings.Contains(strings.TrimSpace(initImage), "@sha256:") {
		return false
	}
	log.Info("WARNING: HIBERNAUT_INIT_IMAGE is not pinned to an immutable @sha256: digest; set image.digest in Helm values for production deployments",
		"initImage", initImage,
	)
	return true
}

func extractUnstructuredContainers(specObj map[string]interface{}, specPath ...string) []corev1.Container {
	rawSlice, found, _ := unstructured.NestedSlice(specObj, specPath...)
	if !found || len(rawSlice) == 0 {
		return nil
	}
	out := make([]corev1.Container, 0, len(rawSlice))
	for _, item := range rawSlice {
		cm, ok := item.(map[string]interface{})
		if !ok {
			continue
		}
		name, _ := cm["name"].(string)
		cmd, _, _ := unstructured.NestedStringSlice(cm, "command")
		args, _, _ := unstructured.NestedStringSlice(cm, "args")
		priv, hasPriv, _ := unstructured.NestedBool(cm, "securityContext", "privileged")
		c := corev1.Container{
			Name:    name,
			Command: cmd,
			Args:    args,
		}
		if hasPriv {
			c.SecurityContext = &corev1.SecurityContext{Privileged: ptr.To(priv)}
		}
		out = append(out, c)
	}
	return out
}

func extractPrebuiltWorkloadName(labels, _ map[string]string) string {
	if labels != nil {
		if v := strings.TrimSpace(labels[workload.LabelKueuePrebuiltWorkload]); v != "" {
			return v
		}
	}
	return ""
}

func podSpecFromUnstructured(obj map[string]interface{}, specPath ...string) (corev1.PodSpec, bool) {
	if obj == nil {
		return corev1.PodSpec{}, false
	}
	rawSpec, found, _ := unstructured.NestedMap(obj, specPath...)
	if !found || len(rawSpec) == 0 {
		return corev1.PodSpec{}, false
	}
	b, err := json.Marshal(rawSpec)
	if err != nil {
		return corev1.PodSpec{}, false
	}
	var spec corev1.PodSpec
	if err := json.Unmarshal(b, &spec); err != nil {
		return corev1.PodSpec{}, false
	}
	return spec, true
}

func syntheticPodFromUnstructuredSpec(labels, extraLabels map[string]string, obj map[string]interface{}, specPath ...string) corev1.Pod {
	merged := mergeStringMaps(labels, extraLabels)
	if spec, ok := podSpecFromUnstructured(obj, specPath...); ok {
		return corev1.Pod{
			ObjectMeta: metav1.ObjectMeta{Labels: merged},
			Spec:       spec,
		}
	}
	ctrsPath := append(append([]string(nil), specPath...), "containers")
	initPath := append(append([]string(nil), specPath...), "initContainers")
	return corev1.Pod{
		ObjectMeta: metav1.ObjectMeta{Labels: merged},
		Spec: corev1.PodSpec{
			Containers:     extractUnstructuredContainers(obj, ctrsPath...),
			InitContainers: extractUnstructuredContainers(obj, initPath...),
		},
	}
}

func (c *Controller) detectSlurmOrPrivilegedBypass(pod *corev1.Pod) (string, string) {
	if isSlurm, detail := workload.IsSlurmPod(pod); isSlurm {
		return events.ReasonSlurmUnsupported, fmt.Sprintf("Slurm / Slinky / K8s Bridge pods (%s) are not supported in GKE Hibernaut v0.1.0; pod admitted unmutated", detail)
	}
	if isBypass, reason := workload.PodRequiresSecurityBypass(pod); isBypass {
		return events.ReasonPrivilegedUnsupported, reason
	}
	if !c.hasVerifiedPass1Injection(pod) {
		if isReserved, reason := workload.PodHasReservedHibernautMountOrVolume(pod); isReserved {
			return events.ReasonPrivilegedUnsupported, reason
		}
	}
	return "", ""
}

func (c *Controller) emitUnsupportedPodSpecWorkloadWarningOnce(ctx context.Context, reason, key, msg string, refs ...events.ObjectRef) {
	if !c.canEmitEvents() {
		return
	}
	if !c.allowRateLimitedWarning("unsupported-podspec:"+reason+":"+key, 10*time.Minute) {
		return
	}
	c.log.Info("Skipping Hibernaut CR creation for unsupported pod specification", "workload", key, "reasonCode", reason, "reason", msg)
	c.emitEvent(ctx, corev1.EventTypeWarning, reason, msg, refs...)
}

func (c *Controller) emitUnsupportedWorkloadWarningOnce(ctx context.Context, key, msg string, refs ...events.ObjectRef) {
	if !c.canEmitEvents() {
		return
	}
	now := c.now()
	c.warnMu.Lock()
	if c.unsupportedWarned == nil {
		c.unsupportedWarned = make(map[string]time.Time)
	}
	if last, seen := c.unsupportedWarned[key]; seen && now.Sub(last) < 10*time.Minute {
		c.warnMu.Unlock()
		return
	}
	c.unsupportedWarned[key] = now
	c.warnMu.Unlock()

	c.log.Info("Bypassing unsupported Hibernaut workload owner", "workload", key, "reason", msg)
	c.emitEvent(ctx, corev1.EventTypeWarning, events.ReasonUnsupportedWorkload, msg, refs...)
}

var (
	webhookBypassedMu     sync.RWMutex
	webhookBypassedTotals = make(map[string]uint64)
)

func recordWebhookBypassed(reason string) {
	reason = strings.TrimSpace(reason)
	if reason == "" {
		reason = "Unknown"
	}
	webhookBypassedMu.Lock()
	webhookBypassedTotals[reason]++
	webhookBypassedMu.Unlock()
}

func webhookBypassedCount(reason string) uint64 {
	webhookBypassedMu.RLock()
	defer webhookBypassedMu.RUnlock()
	return webhookBypassedTotals[strings.TrimSpace(reason)]
}

func resetWebhookBypassedMetricsForTest() {
	webhookBypassedMu.Lock()
	clear(webhookBypassedTotals)
	webhookBypassedMu.Unlock()
}

func controllerMetricsHandler() http.Handler {
	base := metrics.Default().Handler()
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		base.ServeHTTP(w, r)
		webhookBypassedMu.RLock()
		reasons := make([]string, 0, len(webhookBypassedTotals))
		snapshot := make(map[string]uint64, len(webhookBypassedTotals))
		for k, v := range webhookBypassedTotals {
			reasons = append(reasons, k)
			snapshot[k] = v
		}
		webhookBypassedMu.RUnlock()
		slices.Sort(reasons)

		var extra strings.Builder
		extra.WriteString("# HELP hibernaut_webhook_bypassed_total Total Pods bypassed by the Hibernaut mutating admission webhook by reason.\n")
		extra.WriteString("# TYPE hibernaut_webhook_bypassed_total counter\n")
		for _, reason := range reasons {
			escaped := strings.NewReplacer(`\`, `\\`, "\n", `\n`, `"`, `\"`).Replace(reason)
			fmt.Fprintf(&extra, "hibernaut_webhook_bypassed_total{reason=%q} %d\n", escaped, snapshot[reason])
		}
		_, _ = io.WriteString(w, extra.String())
	})
}

func podSpecUsesHostNamespaces(spec *corev1.PodSpec) bool {
	if spec == nil {
		return false
	}
	return spec.HostNetwork || spec.HostPID || spec.HostIPC
}

func unstructuredPodSpecUsesHostNamespaces(obj map[string]interface{}, specPath ...string) bool {
	if obj == nil {
		return false
	}
	for _, field := range []string{"hostNetwork", "hostPID", "hostIPC"} {
		path := append(append([]string(nil), specPath...), field)
		if enabled, found, _ := unstructured.NestedBool(obj, path...); found && enabled {
			return true
		}
	}
	return false
}

func resolvePodPrimaryOwnerObjectRef(pod *corev1.Pod, fallbackNS string) events.ObjectRef {
	if pod == nil || len(pod.OwnerReferences) == 0 {
		return events.ObjectRef{}
	}
	ns := cmp.Or(strings.TrimSpace(pod.Namespace), strings.TrimSpace(fallbackNS))
	chosen := pod.OwnerReferences[0]
	for _, ref := range pod.OwnerReferences {
		if ref.Controller != nil && *ref.Controller && strings.TrimSpace(ref.Name) != "" {
			chosen = ref
			break
		}
	}
	if strings.TrimSpace(chosen.Name) == "" {
		return events.ObjectRef{}
	}
	return events.ObjectRef{
		APIVersion: chosen.APIVersion,
		Kind:       chosen.Kind,
		Namespace:  ns,
		Name:       chosen.Name,
		UID:        chosen.UID,
	}
}

func (c *Controller) emitHostNamespaceWorkloadWarningOnce(ctx context.Context, key, msg string, refs ...events.ObjectRef) {
	if !c.canEmitEvents() {
		return
	}
	if !c.allowRateLimitedWarning("host-ns-workload:"+key, 10*time.Minute) {
		return
	}
	c.log.Info("Skipping Hibernaut CR creation for workload using host namespaces", "workload", key, "reason", msg)
	c.emitEvent(ctx, corev1.EventTypeWarning, events.ReasonHostNamespaceUnsupported, msg, refs...)
}

func (c *Controller) markPreExistingHostNsHibernautBypassed(ctx context.Context, ns, smName, msg string) {
	if c == nil || c.dynClient == nil || strings.TrimSpace(ns) == "" || strings.TrimSpace(smName) == "" {
		return
	}
	sm, err := c.getHibernautReadOnly(ctx, ns, smName)
	if err != nil || sm == nil {
		return
	}
	curPhase, _, _ := unstructured.NestedString(sm.Object, "status", "phase")
	lastSnap, _, _ := unstructured.NestedString(sm.Object, "status", "lastSnapshotID")
	inProgSnap, _, _ := unstructured.NestedString(sm.Object, "status", "inProgressSnapshotID")
	if curPhase == "Bypassed" || strings.TrimSpace(lastSnap) != "" || strings.TrimSpace(inProgSnap) != "" {
		return
	}
	if curPhase != "" && curPhase != "Pending" {
		return
	}
	smCopy := sm.DeepCopy()
	status, _, _ := unstructured.NestedMap(smCopy.Object, "status")
	if status == nil {
		status = map[string]interface{}{}
	}
	status["phase"] = "Bypassed"
	status["message"] = msg
	status["lastTransitionTime"] = c.now().UTC().Format(time.RFC3339)
	_ = unstructured.SetNestedMap(smCopy.Object, status, "status")
	_, _ = c.dynClient.Resource(hibernautGVR).Namespace(ns).UpdateStatus(ctx, smCopy, metav1.UpdateOptions{})
}

func (c *Controller) emitStatefulSetPVCWarningOnce(ctx context.Context, key, msg string, refs ...events.ObjectRef) {
	if !c.canEmitEvents() {
		return
	}
	now := c.now()
	c.warnMu.Lock()
	if c.statefulSetPVCWarned == nil {
		c.statefulSetPVCWarned = make(map[string]time.Time)
	}
	if last, seen := c.statefulSetPVCWarned[key]; seen && now.Sub(last) < 10*time.Minute {
		c.warnMu.Unlock()
		return
	}
	c.statefulSetPVCWarned[key] = now
	c.warnMu.Unlock()

	c.log.Info("StatefulSet uses ReadWriteOnce PVC on Spot/preemptible nodes", "statefulSet", key, "warning", msg)
	c.emitEvent(ctx, corev1.EventTypeWarning, events.ReasonStatefulSetPVCWarning, msg, refs...)
}

func hasSingleWriterAccessMode(modes []corev1.PersistentVolumeAccessMode) bool {
	if len(modes) == 0 {
		return true
	}
	for _, m := range modes {
		if m == corev1.ReadWriteOnce || m == corev1.ReadWriteOncePod {
			return true
		}
	}
	return false
}

func (c *Controller) detectStatefulSetRWOPVCWarning(ctx context.Context, sts *appsv1.StatefulSet) string {
	if sts == nil {
		return ""
	}
	for i := range sts.Spec.VolumeClaimTemplates {
		vct := &sts.Spec.VolumeClaimTemplates[i]
		if hasSingleWriterAccessMode(vct.Spec.AccessModes) {
			return fmt.Sprintf(
				"StatefulSet %s/%s volumeClaimTemplate %q uses ReadWriteOnce/ReadWriteOncePod storage; GCE VolumeAttachment detach from a dead Spot VM can stall replacement Pod startup for up to 6 minutes",
				sts.Namespace, sts.Name, vct.Name,
			)
		}
	}
	if c != nil && c.clientset != nil {
		for i := range sts.Spec.Template.Spec.Volumes {
			v := &sts.Spec.Template.Spec.Volumes[i]
			if v.PersistentVolumeClaim == nil || strings.TrimSpace(v.PersistentVolumeClaim.ClaimName) == "" {
				continue
			}
			pvc, err := c.clientset.CoreV1().PersistentVolumeClaims(sts.Namespace).Get(ctx, strings.TrimSpace(v.PersistentVolumeClaim.ClaimName), metav1.GetOptions{})
			if err == nil && pvc != nil && hasSingleWriterAccessMode(pvc.Spec.AccessModes) {
				return fmt.Sprintf(
					"StatefulSet %s/%s PVC %q uses ReadWriteOnce/ReadWriteOncePod storage; GCE VolumeAttachment detach from a dead Spot VM can stall replacement Pod startup for up to 6 minutes",
					sts.Namespace, sts.Name, pvc.Name,
				)
			}
		}
	}
	return ""
}

func (c *Controller) detectPodSpecRWOPVCWarning(ctx context.Context, workloadKind, ns, workloadName string, podSpec *corev1.PodSpec) string {
	if c == nil || c.clientset == nil || podSpec == nil || ns == "" {
		return ""
	}
	for i := range podSpec.Volumes {
		v := &podSpec.Volumes[i]
		if v.PersistentVolumeClaim == nil || strings.TrimSpace(v.PersistentVolumeClaim.ClaimName) == "" {
			continue
		}
		claimName := strings.TrimSpace(v.PersistentVolumeClaim.ClaimName)
		pvc, err := c.clientset.CoreV1().PersistentVolumeClaims(ns).Get(ctx, claimName, metav1.GetOptions{})
		if err == nil && pvc != nil && hasSingleWriterAccessMode(pvc.Spec.AccessModes) {
			return fmt.Sprintf(
				"%s %s/%s mounts PVC %q with ReadWriteOnce/ReadWriteOncePod accessMode; GCE VolumeAttachment detach from a preempted Spot VM can delay replacement Pod attach by up to 6 minutes (prefer ReadWriteMany Filestore/GCS Fuse for cross-node warm restore)",
				workloadKind, ns, workloadName, pvc.Name,
			)
		}
	}
	return ""
}

func (c *Controller) emitRWOPVCAttachDelayWarningOnce(ctx context.Context, key, msg string, refs ...events.ObjectRef) {
	if !c.canEmitEvents() {
		return
	}
	now := c.now()
	c.warnMu.Lock()
	if c.rwoPVCWarned == nil {
		c.rwoPVCWarned = make(map[string]time.Time)
	}
	if last, seen := c.rwoPVCWarned[key]; seen && now.Sub(last) < 10*time.Minute {
		c.warnMu.Unlock()
		return
	}
	c.rwoPVCWarned[key] = now
	c.warnMu.Unlock()

	c.log.Info("Opted-in workload mounts ReadWriteOnce PVC on Spot/preemptible nodes", "workload", key, "warning", msg)
	c.emitEvent(ctx, corev1.EventTypeWarning, events.ReasonRWOPVCAttachDelayWarning, msg, refs...)
}

func listOptionalDynamicResource(ctx context.Context, dynClient dynamic.Interface, gvr schema.GroupVersionResource) (list *unstructured.UnstructuredList, err error) {
	if dynClient == nil {
		return nil, nil
	}
	defer func() {
		if r := recover(); r != nil {
			msg := fmt.Sprint(r)
			if strings.Contains(msg, "not registered") || strings.Contains(msg, "ListKind") || strings.Contains(msg, "register resource to list kind") {
				list = nil
				err = nil
				return
			}
			panic(r)
		}
	}()
	return dynClient.Resource(gvr).Namespace("").List(ctx, metav1.ListOptions{ResourceVersion: "0"})
}

func defaultOwnerAPIVersionForKind(kind string) string {
	switch kind {
	case workload.KindJob:
		return "batch/v1"
	case workload.KindJobSet:
		return "jobset.x-k8s.io/v1alpha2"
	case workload.KindPyTorchJob:
		return "kubeflow.org/v1"
	case workload.KindStatefulSet:
		return "apps/v1"
	case workload.KindPod:
		return "v1"
	default:
		return ""
	}
}

func (c *Controller) recordHydrationFailure(ctx context.Context, dm desiredMigration, pod *corev1.Pod, isDryRun bool, err error) {
	if c == nil || err == nil || isDryRun {
		return
	}
	metrics.IncWorkloadStateSyncFailure("hydrate")
	c.log.Error(err, "Failed to hydrate GCS WorkloadState; failing closed without creating unhydrated Hibernaut CR",
		"hibernaut", dm.Name,
		"namespace", dm.Namespace,
		"logicalKey", dm.LogicalKey,
	)
	if !c.canEmitEvents() || !c.allowRateLimitedWarning("workload-state-hydrate:"+dm.Namespace+"/"+dm.Name, 10*time.Minute) {
		return
	}
	var refs []events.ObjectRef
	if dm.WorkloadName != "" && dm.WorkloadKind != "" && dm.WorkloadKind != workload.KindPod {
		refs = append(refs, events.ObjectRef{
			APIVersion: cmp.Or(dm.OwnerAPIVer, defaultOwnerAPIVersionForKind(dm.WorkloadKind)),
			Kind:       dm.WorkloadKind,
			Namespace:  dm.Namespace,
			Name:       dm.WorkloadName,
			UID:        dm.OwnerUID,
		})
	}
	if pod != nil {
		if pod.Name != "" {
			refs = append(refs, events.RefFromPod(pod))
		} else if ownerRef := resolvePodPrimaryOwnerObjectRef(pod, dm.Namespace); ownerRef.Name != "" {
			refs = append(refs, ownerRef)
		}
	}
	if len(refs) == 0 && dm.Name != "" {
		refs = append(refs, events.ObjectRef{
			APIVersion: "v1",
			Kind:       "Pod",
			Namespace:  dm.Namespace,
			Name:       cmp.Or(dm.WorkloadName, dm.Name),
		})
	}
	evCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), 3*time.Second)
	defer cancel()
	msg := fmt.Sprintf("Failed to hydrate %s WorkloadState (%s) before creating Hibernaut %s/%s: %v", storageLabelForClient(c.currentGCSClient()), dm.LogicalKey, dm.Namespace, dm.Name, err)
	c.emitEvent(evCtx, corev1.EventTypeWarning, events.ReasonWorkloadStateHydrationFailed, msg, refs...)
}

func (c *Controller) recordAdmissionSnapshotVerifyFailure(
	ctx context.Context,
	sm *unstructured.Unstructured,
	target workload.Target,
	pod *corev1.Pod,
	isDryRun bool,
	snapID string,
	err error,
) {
	if c == nil || err == nil || isDryRun {
		return
	}
	metrics.Default().IncWorkloadStateSyncFailure("hydrate")
	c.log.Error(err, "Transient GCS error verifying committed snapshot during Pod admission; failing closed for retry",
		"hibernaut", target.HibernautName,
		"namespace", target.Namespace,
		"snapshotID", snapID,
	)
	if !c.canEmitEvents() || !c.allowRateLimitedWarning("workload-state-hydrate:"+target.Namespace+"/"+target.HibernautName, 10*time.Minute) {
		return
	}
	var refs []events.ObjectRef
	if sm != nil {
		refs = append(refs, events.RefFromUnstructured(sm, "hibernaut.gke.io/v1alpha1", "Hibernaut"))
	}
	if pod != nil {
		if ownerRef := resolvePodPrimaryOwnerObjectRef(pod, target.Namespace); ownerRef.Name != "" {
			refs = append(refs, ownerRef)
		}
		if pod.Name != "" {
			refs = append(refs, events.RefFromPod(pod))
		}
	}
	if len(refs) == 0 && target.WorkloadName != "" && target.WorkloadKind != "" && target.WorkloadKind != workload.KindPod {
		refs = append(refs, events.ObjectRef{
			APIVersion: defaultOwnerAPIVersionForKind(target.WorkloadKind),
			Kind:       target.WorkloadKind,
			Namespace:  target.Namespace,
			Name:       target.WorkloadName,
		})
	}
	evCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), 3*time.Second)
	defer cancel()
	msg := fmt.Sprintf("Transient %s error verifying committed snapshot %s for Hibernaut %s/%s during Pod admission: %v", storageLabelForClient(c.currentGCSClient()), snapID, target.Namespace, target.HibernautName, err)
	c.emitEvent(evCtx, corev1.EventTypeWarning, events.ReasonWorkloadStateHydrationFailed, msg, refs...)
}

func (c *Controller) buildHydratedHibernautInMemory(ctx context.Context, dm desiredMigration, skipStateHydration bool) (*unstructured.Unstructured, map[string]interface{}, string, error) {
	return c.buildHydratedHibernaut(ctx, dm, skipStateHydration, false)
}

// hydrationCleanup applies the storage and event side effects of a maxSnapshotAge expiry
// found during hydration. cr and pod, either of which may be nil, are the SnapshotExpired
// event references; a non-nil pod also marks the webhook Pod admission path.
type hydrationCleanup func(ctx context.Context, cr *unstructured.Unstructured, pod *corev1.Pod)

// buildHydratedHibernaut is buildHydratedHibernautDeferringCleanup for callers without a
// separate CR creation step: expiry cleanup runs immediately when clearDangling is set and
// never on the side-effect-free in-memory (dry-run) path.
func (c *Controller) buildHydratedHibernaut(ctx context.Context, dm desiredMigration, skipStateHydration, clearDangling bool) (*unstructured.Unstructured, map[string]interface{}, string, error) {
	newSM, status, hydratedSnap, cleanup, err := c.buildHydratedHibernautDeferringCleanup(ctx, dm, skipStateHydration, clearDangling)
	if err == nil && clearDangling && cleanup != nil {
		cleanup(ctx, newSM, nil)
	}
	return newSM, status, hydratedSnap, err
}

// buildHydratedHibernautDeferringCleanup builds the in-memory Hibernaut for dm, hydrating its
// status from the GCS WorkloadState. clearDangling is set only on the real (non-dry-run)
// creation path: it lets hydration clear a WorkloadState whose referenced snapshots are
// verified not committed. maxSnapshotAge expiry side effects (WorkloadState write-back, async
// snapshot deletion, and the SnapshotExpired event) are not applied here; they are returned
// as a hydrationCleanup (nil when nothing expired) for the caller to run once the Hibernaut
// CR exists, so a failed or lost Create never deletes snapshots or rewrites state.json.
func (c *Controller) buildHydratedHibernautDeferringCleanup(ctx context.Context, dm desiredMigration, skipStateHydration, clearDangling bool) (*unstructured.Unstructured, map[string]interface{}, string, hydrationCleanup, error) {
	metaMap := map[string]interface{}{
		"name":       dm.Name,
		"namespace":  dm.Namespace,
		"finalizers": []interface{}{gcFinalizer},
	}
	if len(dm.Labels) > 0 {
		lbls := make(map[string]interface{}, len(dm.Labels))
		for k, v := range dm.Labels {
			lbls[k] = v
		}
		metaMap["labels"] = lbls
	}
	anns := make(map[string]interface{}, len(dm.Annotations)+1)
	for k, v := range dm.Annotations {
		anns[k] = v
	}
	if dm.WorkloadKind == workload.KindPod && dm.OwnerUID != "" && dm.OwnerUID != dm.ActivePodUID {
		anns[annOwnerUID] = string(dm.OwnerUID)
	}
	if len(anns) > 0 {
		metaMap["annotations"] = anns
	}
	if dm.OwnerUID != "" && dm.WorkloadName != "" && dm.OwnerAPIVer != "" && dm.WorkloadKind != workload.KindPod {
		metaMap["ownerReferences"] = []interface{}{
			map[string]interface{}{
				"apiVersion": dm.OwnerAPIVer,
				"kind":       dm.WorkloadKind,
				"name":       dm.WorkloadName,
				"uid":        string(dm.OwnerUID),
				"controller": true,
			},
		}
	}

	specMap := map[string]interface{}{
		"jobName":             dm.WorkloadName,
		"workloadKind":        dm.WorkloadKind,
		"workloadName":        dm.WorkloadName,
		"logicalKey":          dm.LogicalKey,
		"storagePVC":          c.storageURI,
		"fallbackPolicy":      dm.FallbackPolicy,
		"explicitWorkloadKey": dm.ExplicitWorkloadKey,
	}
	if dm.PrebuiltWorkloadName != "" {
		specMap["prebuiltWorkloadName"] = dm.PrebuiltWorkloadName
	}
	if dm.SpecFingerprint != "" {
		specMap["specFingerprint"] = dm.SpecFingerprint
	}
	newSM := &unstructured.Unstructured{
		Object: map[string]interface{}{
			"apiVersion": "hibernaut.gke.io/v1alpha1",
			"kind":       "Hibernaut",
			"metadata":   metaMap,
			"spec":       specMap,
		},
	}

	phase := "Pending"
	msg := fmt.Sprintf("Hibernaut created for %s %s", dm.WorkloadKind, dm.WorkloadName)
	var hydratedSnap, hydratedSnapBucket, hydratedSnapCreatedAt, hydratedPrevSnap, hydratedPrevSnapBucket, hydratedPrevSnapCreatedAt, hydratedContainer, hydratedStateUID, hydratedColdRestartReason string
	var hydratedKnownSnapIDs []string
	var preemptCount, coldCount int64
	var cleanup hydrationCleanup
	hydrateMaxAge := c.effectiveMaxSnapshotAge(nil, nil, dm.Annotations)

	// Section 4.2 + Hydrate GCS WorkloadState BEFORE creating the CR in apiserver
	// and fail closed on any GCS/network/permission/timeout/verification error so transient
	// GCS outages never create a blank Pending CR that wipes MultiKueue progress to step 0.
	if gcs := c.currentGCSClient(); gcs != nil && !skipStateHydration && dm.LogicalKey != "" && !dm.Completed {
		candidateKeys := []string{dm.LogicalKey}
		if dm.WorkloadKind == workload.KindJobSet {
			suffix := strings.TrimPrefix(dm.Name, workload.SanitizeDNSName(dm.WorkloadName)+"-")
			if suffix != "" && suffix != dm.Name {
				candidateKeys = append(candidateKeys, dm.LogicalKey+"/"+suffix)
			}
		}
		type danglingCandidate struct {
			key     string
			ws      *gcsstore.WorkloadState
			snapBkt string
			prevBkt string
		}
		var danglingCandidates []danglingCandidate
		for _, key := range candidateKeys {
			if err := ctx.Err(); err != nil {
				return nil, nil, "", nil, fmt.Errorf("hydrate WorkloadState (%s): %w", key, err)
			}
			if !isValidNamespaceLogicalKey(dm.Namespace, key) {
				c.log.Info("Ignoring invalid or cross-namespace candidate logicalKey during hydration",
					"hibernaut", dm.Name,
					"namespace", dm.Namespace,
					"logicalKey", key,
				)
				continue
			}
			ws, loadErr := gcs.LoadWorkloadState(ctx, key)
			if loadErr != nil {
				return nil, nil, "", nil, fmt.Errorf("hydrate WorkloadState (%s): %w", key, loadErr)
			}
			if dm.Namespace != "" && dm.Name != "" {
				c.clearHydrationBackoff(dm.Namespace + "/" + dm.Name)
			}
			if ws == nil {
				continue
			}
			if wsNS := strings.TrimSpace(ws.Namespace); wsNS != "" && wsNS != dm.Namespace {
				c.log.Info("Ignoring cross-namespace GCS WorkloadState during hydration",
					"hibernaut", dm.Name,
					"namespace", dm.Namespace,
					"stateNamespace", wsNS,
					"logicalKey", key,
				)
				continue
			}
			wsFP := strings.TrimSpace(ws.SpecFingerprint)
			dmFP := strings.TrimSpace(dm.SpecFingerprint)
			if wsFP != "" && dmFP != "" && wsFP != dmFP {
				c.log.Info("Skipping GCS WorkloadState hydration: PodSpec fingerprint changed; starting cleanly from step 0",
					"hibernaut", dm.Name,
					"namespace", dm.Namespace,
					"logicalKey", key,
					"explicitWorkloadKey", dm.ExplicitWorkloadKey || ws.ExplicitWorkloadKey,
				)
				continue
			}
			if !ws.ExplicitWorkloadKey && !dm.ExplicitWorkloadKey {
				wsPrebuilt := strings.TrimSpace(ws.PrebuiltWorkloadName)
				dmPrebuilt := strings.TrimSpace(dm.PrebuiltWorkloadName)
				if wsPrebuilt != "" && dmPrebuilt != "" && wsPrebuilt != dmPrebuilt {
					c.log.Info("Skipping GCS WorkloadState hydration: MultiKueue prebuilt-workload-name changed (deleted and recreated workload); starting cleanly from step 0",
						"hibernaut", dm.Name,
						"namespace", dm.Namespace,
						"logicalKey", key,
						"statePrebuiltWorkloadName", wsPrebuilt,
						"incomingPrebuiltWorkloadName", dmPrebuilt,
					)
					continue
				}
				wsKind := strings.TrimSpace(ws.WorkloadKind)
				if wsKind != "" && wsKind != dm.WorkloadKind {
					c.log.Info("Skipping GCS WorkloadState hydration: workloadKind changed without explicit workload-key; starting cleanly from step 0",
						"hibernaut", dm.Name,
						"namespace", dm.Namespace,
						"logicalKey", key,
						"stateWorkloadKind", wsKind,
						"incomingWorkloadKind", dm.WorkloadKind,
					)
					continue
				}
			}
			if strings.TrimSpace(ws.LastSnapshotID) == "" {
				if ws.PreemptionCount > preemptCount {
					preemptCount = ws.PreemptionCount
				}
				if ws.ColdRestartCount > coldCount {
					coldCount = ws.ColdRestartCount
				}
				continue
			}
			wsSnapBkt := strings.TrimSpace(ws.SnapshotBucket)
			if wsSnapBkt != "" && !c.isAllowedBucket(wsSnapBkt) {
				c.log.Info("Ignoring unallowlisted snapshotBucket from GCS WorkloadState", "logicalKey", key, "bucket", wsSnapBkt)
				wsSnapBkt = ""
			}
			wsPrevBkt := strings.TrimSpace(ws.PreviousSnapshotBucket)
			if wsPrevBkt != "" && !c.isAllowedBucket(wsPrevBkt) {
				c.log.Info("Ignoring unallowlisted previousSnapshotBucket from GCS WorkloadState", "logicalKey", key, "bucket", wsPrevBkt)
				wsPrevBkt = ""
			}
			matchedContainer, matchedBucket, ok, verifyErr := c.resolveCommittedSnapshotContainerAndBucketWithNSChecked(ctx, dm.Namespace, nil, ws.LastSnapshotID, ws.ContainerName, wsSnapBkt, wsPrevBkt)
			if verifyErr != nil {
				return nil, nil, "", nil, fmt.Errorf("verify hydrated snapshot %s from WorkloadState (%s): %w", ws.LastSnapshotID, key, verifyErr)
			}
			lastHydrateExpired := false
			var lastHydrateCreatedAt time.Time
			if ok && hydrateMaxAge > 0 {
				if raw := strings.TrimSpace(ws.LastSnapshotCreatedAt); raw != "" {
					if ts, tErr := time.Parse(time.RFC3339Nano, raw); tErr == nil {
						lastHydrateCreatedAt = ts.UTC()
					}
				}
				if lastHydrateCreatedAt.IsZero() {
					lastHydrateCreatedAt = c.resolveSnapshotCreatedAt(ctx, dm.Namespace, nil, ws.LastSnapshotID, matchedBucket, matchedContainer, false)
				}
				if isSnapshotExpiredByAge(lastHydrateCreatedAt, hydrateMaxAge, c.now()) {
					lastHydrateExpired = true
					ok = false
				}
			}
			if ok {
				hydratedSnap = ws.LastSnapshotID
				hydratedSnapBucket = matchedBucket
				hydratedSnapCreatedAt = strings.TrimSpace(ws.LastSnapshotCreatedAt)
				if hydratedSnapCreatedAt == "" && !lastHydrateCreatedAt.IsZero() {
					hydratedSnapCreatedAt = lastHydrateCreatedAt.UTC().Format(time.RFC3339)
				}
				hydratedPrevSnap = ws.PreviousSnapshotID
				hydratedPrevSnapBucket = wsPrevBkt
				hydratedPrevSnapCreatedAt = strings.TrimSpace(ws.PreviousSnapshotCreatedAt)
				hydratedKnownSnapIDs = append(hydratedKnownSnapIDs, hydratedSnap, hydratedPrevSnap)
				hydratedContainer = matchedContainer
				preemptCount = ws.PreemptionCount
				coldCount = ws.ColdRestartCount
				if !dm.ExplicitWorkloadKey && !ws.ExplicitWorkloadKey && strings.TrimSpace(ws.HibernautUID) != "" {
					hydratedStateUID = strings.TrimSpace(ws.HibernautUID)
				}
				phase = "Migrating"
				if prevID := strings.TrimSpace(hydratedPrevSnap); hydrateMaxAge > 0 && prevID != "" && prevID != strings.TrimSpace(hydratedSnap) {
					var prevCreatedAt time.Time
					if hydratedPrevSnapCreatedAt != "" {
						if ts, tErr := time.Parse(time.RFC3339Nano, hydratedPrevSnapCreatedAt); tErr == nil {
							prevCreatedAt = ts.UTC()
						}
					}
					if prevCreatedAt.IsZero() {
						prevCreatedAt = c.resolveSnapshotCreatedAt(ctx, dm.Namespace, nil, prevID, cmp.Or(wsPrevBkt, matchedBucket), matchedContainer, true)
					}
					if isSnapshotExpiredByAge(prevCreatedAt, hydrateMaxAge, c.now()) {
						expiredPrevBkt := cmp.Or(wsPrevBkt, matchedBucket)
						expiredAge := c.now().Sub(prevCreatedAt).Round(time.Second)
						expMsg := fmt.Sprintf("Previous snapshot %s expired (age %s exceeds maxSnapshotAge %s); pruning stale fallback while keeping %s",
							prevID, expiredAge, hydrateMaxAge, hydratedSnap)
						hydratedPrevSnap = ""
						hydratedPrevSnapBucket = ""
						hydratedPrevSnapCreatedAt = ""
						prunedWS := *ws
						prunedWS.LogicalKey = key
						prunedWS.LastSnapshotID = hydratedSnap
						prunedWS.SnapshotBucket = hydratedSnapBucket
						prunedWS.LastSnapshotCreatedAt = hydratedSnapCreatedAt
						prunedWS.PreviousSnapshotID = ""
						prunedWS.PreviousSnapshotBucket = ""
						prunedWS.PreviousSnapshotCreatedAt = ""
						prunedWS.ContainerName = hydratedContainer
						prunedWS.Phase = phase
						prunedWS.PreemptionCount = preemptCount
						prunedWS.ColdRestartCount = coldCount
						prunedWS.UpdatedAt = c.now().UTC()
						cleanup = c.expiredSnapshotCleanup(gcs, dm.Namespace, prunedWS, expMsg, []string{prevID},
							[]snapshotRef{{id: prevID, bucket: expiredPrevBkt}})
					}
				}
				scheme := "gs"
				if gcs.IsS3() {
					scheme = "s3"
				}
				msg = fmt.Sprintf("Hydrated committed checkpoint %s from WorkloadState (%s) in %s://%s for cross-cluster restoration", hydratedSnap, key, scheme, matchedBucket)
				c.log.Info("Hydrated Hibernaut from WorkloadState for cross-cluster continuation",
					"hibernaut", dm.Name,
					"namespace", dm.Namespace,
					"logicalKey", key,
					"snapshotID", hydratedSnap,
					"snapshotBucket", hydratedSnapBucket,
					"containerName", hydratedContainer,
				)
				break
			}
			prevHydrateExpired := false
			var prevHydrateCreatedAt time.Time
			prevExpiredBucket := ""
			if prevID := strings.TrimSpace(ws.PreviousSnapshotID); prevID != "" && prevID != ws.LastSnapshotID {
				prevContainer, prevBucket, prevOK, prevVerifyErr := c.resolveCommittedSnapshotContainerAndBucketWithNSChecked(ctx, dm.Namespace, nil, prevID, ws.ContainerName, wsPrevBkt, wsSnapBkt)
				if prevVerifyErr != nil {
					return nil, nil, "", nil, fmt.Errorf("verify fallback snapshot %s from WorkloadState (%s): %w", prevID, key, prevVerifyErr)
				}
				if prevOK && hydrateMaxAge > 0 {
					if raw := strings.TrimSpace(ws.PreviousSnapshotCreatedAt); raw != "" {
						if ts, tErr := time.Parse(time.RFC3339Nano, raw); tErr == nil {
							prevHydrateCreatedAt = ts.UTC()
						}
					}
					if prevHydrateCreatedAt.IsZero() {
						prevHydrateCreatedAt = c.resolveSnapshotCreatedAt(ctx, dm.Namespace, nil, prevID, prevBucket, prevContainer, true)
					}
					if isSnapshotExpiredByAge(prevHydrateCreatedAt, hydrateMaxAge, c.now()) {
						prevHydrateExpired = true
						prevExpiredBucket = prevBucket
						prevOK = false
					}
				}
				if prevOK {
					hydratedSnap = prevID
					hydratedSnapBucket = prevBucket
					hydratedSnapCreatedAt = strings.TrimSpace(ws.PreviousSnapshotCreatedAt)
					if hydratedSnapCreatedAt == "" && !prevHydrateCreatedAt.IsZero() {
						hydratedSnapCreatedAt = prevHydrateCreatedAt.UTC().Format(time.RFC3339)
					}
					hydratedKnownSnapIDs = append(hydratedKnownSnapIDs, hydratedSnap)
					if lastHydrateExpired {
						hydratedKnownSnapIDs = append(hydratedKnownSnapIDs, strings.TrimSpace(ws.LastSnapshotID))
					}
					hydratedContainer = prevContainer
					preemptCount = ws.PreemptionCount
					coldCount = ws.ColdRestartCount
					if !dm.ExplicitWorkloadKey && !ws.ExplicitWorkloadKey && strings.TrimSpace(ws.HibernautUID) != "" {
						hydratedStateUID = strings.TrimSpace(ws.HibernautUID)
					}
					phase = "Migrating"
					scheme := "gs"
					if gcs.IsS3() {
						scheme = "s3"
					}
					msg = fmt.Sprintf("Hydrated fallback committed checkpoint %s from WorkloadState (%s) in %s://%s for cross-cluster restoration", hydratedSnap, key, scheme, prevBucket)
					if lastHydrateExpired {
						expiredLastID := strings.TrimSpace(ws.LastSnapshotID)
						expiredAge := c.now().Sub(lastHydrateCreatedAt).Round(time.Second)
						expMsg := fmt.Sprintf("Snapshot %s expired (age %s exceeds maxSnapshotAge %s); falling back to previous snapshot %s",
							expiredLastID, expiredAge, hydrateMaxAge, prevID)
						promotedWS := *ws
						promotedWS.LogicalKey = key
						promotedWS.LastSnapshotID = prevID
						promotedWS.SnapshotBucket = prevBucket
						promotedWS.LastSnapshotCreatedAt = hydratedSnapCreatedAt
						promotedWS.PreviousSnapshotID = ""
						promotedWS.PreviousSnapshotBucket = ""
						promotedWS.PreviousSnapshotCreatedAt = ""
						promotedWS.ActiveRestoreSnapshotID = ""
						promotedWS.ContainerName = prevContainer
						promotedWS.Phase = phase
						promotedWS.PreemptionCount = preemptCount
						promotedWS.ColdRestartCount = coldCount
						promotedWS.UpdatedAt = c.now().UTC()
						cleanup = c.expiredSnapshotCleanup(gcs, dm.Namespace, promotedWS, expMsg, []string{expiredLastID},
							[]snapshotRef{{id: expiredLastID, bucket: cmp.Or(matchedBucket, wsSnapBkt)}})
					}
					c.log.Info("Hydrated fallback N-1 Hibernaut snapshot from WorkloadState for cross-cluster continuation",
						"hibernaut", dm.Name,
						"namespace", dm.Namespace,
						"logicalKey", key,
						"snapshotID", hydratedSnap,
						"snapshotBucket", hydratedSnapBucket,
						"containerName", hydratedContainer,
					)
					break
				}
			}
			if lastHydrateExpired || prevHydrateExpired {
				preemptCount = max(preemptCount, ws.PreemptionCount)
				coldCount = max(coldCount, ws.ColdRestartCount)
				expiredID := strings.TrimSpace(ws.LastSnapshotID)
				expiredCreatedAt := lastHydrateCreatedAt
				if !lastHydrateExpired {
					expiredID = strings.TrimSpace(ws.PreviousSnapshotID)
					expiredCreatedAt = prevHydrateCreatedAt
				}
				expiredAge := c.now().Sub(expiredCreatedAt).Round(time.Second)
				expMsg := fmt.Sprintf("Snapshot %s expired (age %s exceeds maxSnapshotAge %s)", expiredID, expiredAge, hydrateMaxAge)
				if workload.NormalizeFallbackPolicy(dm.FallbackPolicy) == workload.FallbackFail {
					phase = "Failed"
					msg = fmt.Sprintf("hibernaut %s/%s: %s under fallback-policy=Fail; refusing step-0 cold restart", dm.Namespace, dm.Name, expMsg)
				} else {
					coldCount++
					hydratedColdRestartReason = expMsg
					msg = expMsg + "; falling back to ColdRestart from step 0"
				}
				clearedWS := *ws
				clearedWS.LogicalKey = key
				clearedWS.LastSnapshotID = ""
				clearedWS.SnapshotBucket = ""
				clearedWS.LastSnapshotCreatedAt = ""
				clearedWS.PreviousSnapshotID = ""
				clearedWS.PreviousSnapshotBucket = ""
				clearedWS.PreviousSnapshotCreatedAt = ""
				clearedWS.ActiveRestoreSnapshotID = ""
				clearedWS.Phase = phase
				clearedWS.PreemptionCount = preemptCount
				clearedWS.ColdRestartCount = coldCount
				clearedWS.UpdatedAt = c.now().UTC()
				delLastID := strings.TrimSpace(ws.LastSnapshotID)
				delPrevID := strings.TrimSpace(ws.PreviousSnapshotID)
				hydratedKnownSnapIDs = append(hydratedKnownSnapIDs, delLastID, delPrevID)
				var expired []snapshotRef
				if lastHydrateExpired {
					expired = append(expired, snapshotRef{id: delLastID, bucket: cmp.Or(matchedBucket, wsSnapBkt)})
				}
				if delPrevID != "" && delPrevID != delLastID {
					expired = append(expired, snapshotRef{id: delPrevID, bucket: cmp.Or(prevExpiredBucket, wsPrevBkt)})
				}
				cleanup = c.expiredSnapshotCleanup(gcs, dm.Namespace, clearedWS, expMsg, []string{delLastID, delPrevID}, expired)
				break
			}
			// Neither referenced snapshot verified as committed, so this
			// WorkloadState is never a restore target here: the new run starts cleanly from step
			// 0 (in memory only). Collect dangling candidates and clear them only AFTER the
			// candidate-key loop on a separate bounded timeout so a dangling first JobSet key
			// never consumes the hydration budget of remaining candidate keys.
			if clearDangling {
				danglingCandidates = append(danglingCandidates, danglingCandidate{
					key:     key,
					ws:      ws,
					snapBkt: wsSnapBkt,
					prevBkt: wsPrevBkt,
				})
			}
		}
		if clearDangling && len(danglingCandidates) > 0 && ctx.Err() == nil {
			clearCtx, clearCancel := context.WithTimeout(context.WithoutCancel(ctx), danglingStateClearTimeout)
			for _, dc := range danglingCandidates {
				if clearCtx.Err() != nil {
					break
				}
				c.clearDanglingWorkloadState(clearCtx, gcs, dm, dc.key, dc.ws, dc.snapBkt, dc.prevBkt)
			}
			clearCancel()
		}
	}

	status := map[string]interface{}{
		"phase":              phase,
		"preemptionCount":    preemptCount,
		"coldRestartCount":   coldCount,
		"message":            msg,
		"lastTransitionTime": c.now().UTC().Format(time.RFC3339),
	}
	if hydratedColdRestartReason != "" {
		status["lastColdRestartReason"] = hydratedColdRestartReason
	}
	if hydratedSnap != "" {
		status["lastSnapshotID"] = hydratedSnap
	}
	if hydratedSnapBucket != "" {
		status["snapshotBucket"] = hydratedSnapBucket
	}
	if hydratedSnapCreatedAt != "" {
		status["lastSnapshotCreatedAt"] = hydratedSnapCreatedAt
	}
	if hydratedPrevSnap != "" {
		status["previousSnapshotID"] = hydratedPrevSnap
	}
	if hydratedPrevSnapBucket != "" {
		status["previousSnapshotBucket"] = hydratedPrevSnapBucket
	}
	if hydratedPrevSnapCreatedAt != "" {
		status["previousSnapshotCreatedAt"] = hydratedPrevSnapCreatedAt
	}
	if hydratedContainer != "" {
		status["containerName"] = hydratedContainer
	}
	if hydratedStateUID != "" {
		status["hydratedStateUID"] = hydratedStateUID
	}
	if dm.WorkloadKind == workload.KindPod {
		if ap := strings.TrimSpace(dm.ActivePodName); ap != "" {
			status["activePod"] = ap
		}
		if apUID := strings.TrimSpace(string(dm.ActivePodUID)); apUID != "" {
			status["activePodUID"] = apUID
		}
	}
	if knownIDs := appendBoundedUniqueSnapshotIDs(nil, maxAuthorizedGCSnapshots, hydratedKnownSnapIDs...); len(knownIDs) > 0 {
		if encoded, mErr := json.Marshal(persistedGCAuthState{KnownIDs: knownIDs}); mErr == nil {
			smAnns := newSM.GetAnnotations()
			if smAnns == nil {
				smAnns = make(map[string]string, 1)
			}
			smAnns[annAuthorizedGC] = string(encoded)
			newSM.SetAnnotations(smAnns)
		}
	}
	status["crossCluster"] = dm.CrossCluster || hasCrossClusterMetadata(dm.Labels, dm.Annotations)
	return newSM, status, hydratedSnap, cleanup, nil
}

// snapshotRef identifies a snapshot and the bucket recorded for it.
type snapshotRef struct {
	id, bucket string
}

// expiredSnapshotCleanup returns the hydrationCleanup for a maxSnapshotAge expiry found
// during hydration: it persists ws without excludedIDs (so the expired snapshots are never
// written back), enqueues async deletion of the expired snapshots, and emits a Warning
// SnapshotExpired event with msg. The WorkloadState write is skipped when ctx is already
// done and is bounded by danglingStateClearTimeout, or webhookExpiryStateSaveTimeout on the
// webhook Pod admission path (pod != nil).
func (c *Controller) expiredSnapshotCleanup(gcs *gcsstore.Client, ns string, ws gcsstore.WorkloadState, msg string, excludedIDs []string, expired []snapshotRef) hydrationCleanup {
	return func(ctx context.Context, cr *unstructured.Unstructured, pod *corev1.Pod) {
		if ctx.Err() == nil {
			saveTimeout := danglingStateClearTimeout
			if pod != nil {
				saveTimeout = min(saveTimeout, webhookExpiryStateSaveTimeout)
			}
			saveCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), saveTimeout)
			_ = gcs.SaveWorkloadStateExcludingSnapshots(saveCtx, ws, excludedIDs...)
			cancel()
		}
		for _, snap := range expired {
			c.enqueueAsyncSnapshotDelete(ctx, ns, snap.id, snap.bucket)
		}
		if !c.canEmitEvents() {
			return
		}
		var refs []events.ObjectRef
		if cr != nil {
			refs = append(refs, events.RefFromUnstructured(cr, "hibernaut.gke.io/v1alpha1", "Hibernaut"))
		}
		if pod != nil && pod.Name != "" {
			refs = append(refs, events.RefFromPod(pod))
		}
		if len(refs) > 0 {
			c.emitEvent(ctx, corev1.EventTypeWarning, events.ReasonSnapshotExpired, msg, refs...)
		}
	}
}

// snapshotDefinitivelyMissing reports whether snapshot snapID definitively no longer exists:
// its gcs-index.json returned HTTP 404 in bucket (already allowlist-filtered; empty means
// unknown) for the recorded containerName in namespace ns. Any other outcome, including a
// present but unverifiable index, a transient or permission error, or an unrecorded bucket
// or container, is not definitive.
func (c *Controller) snapshotDefinitivelyMissing(ctx context.Context, gcs *gcsstore.Client, ns, bucket, snapID, containerName string) bool {
	bucket, snapID, containerName = strings.TrimSpace(bucket), strings.TrimSpace(snapID), strings.TrimSpace(containerName)
	if gcs == nil || bucket == "" || snapID == "" || containerName == "" {
		return false
	}
	missing, err := gcs.WithBucket(bucket).WithNamespace(ns).SnapshotCommitIndexMissing(ctx, snapID, containerName)
	return err == nil && missing
}

// sameWorkloadStateSnapshots reports whether a and b reference the same snapshots at the same
// recorded locations.
func sameWorkloadStateSnapshots(a, b *gcsstore.WorkloadState) bool {
	return a != nil && b != nil &&
		strings.TrimSpace(a.LastSnapshotID) == strings.TrimSpace(b.LastSnapshotID) &&
		strings.TrimSpace(a.SnapshotBucket) == strings.TrimSpace(b.SnapshotBucket) &&
		strings.TrimSpace(a.PreviousSnapshotID) == strings.TrimSpace(b.PreviousSnapshotID) &&
		strings.TrimSpace(a.PreviousSnapshotBucket) == strings.TrimSpace(b.PreviousSnapshotBucket) &&
		strings.TrimSpace(a.ContainerName) == strings.TrimSpace(b.ContainerName) &&
		strings.TrimSpace(a.Namespace) == strings.TrimSpace(b.Namespace)
}

// clearDanglingWorkloadState deletes the GCS WorkloadState stored under key only when every
// snapshot it references definitively no longer exists: the
// gcs-index.json of lastSnapshotID (and of previousSnapshotID, when set) returned HTTP 404 in
// its recorded, allowlisted bucket (snapBkt and prevBkt, empty when unrecorded or not
// allowlisted) for the recorded ws.ContainerName. HMAC keyId or signature mismatches,
// RequireSignedManifests mismatches, corrupt JSON, failed validation, cross-namespace
// indexes, missing manifest or pstree, transient errors, and an empty ws.ContainerName never
// clear anything; the caller then only skips the warm restore in memory. The delete is
// generation-matched: the state is re-read with its GCS generation, must still reference the
// same snapshots, and is deleted with ifGenerationMatch, so a concurrent rewrite (HTTP 412)
// is kept. If the delete is skipped, SaveWorkloadState never carries a definitively missing
// lastSnapshotID into a newer run's state either.
func (c *Controller) clearDanglingWorkloadState(ctx context.Context, gcs *gcsstore.Client, dm desiredMigration, key string, ws *gcsstore.WorkloadState, snapBkt, prevBkt string) {
	if c == nil || gcs == nil || ws == nil {
		return
	}
	container := strings.TrimSpace(ws.ContainerName)
	if container == "" {
		return
	}
	if !c.snapshotDefinitivelyMissing(ctx, gcs, dm.Namespace, snapBkt, ws.LastSnapshotID, container) {
		return
	}
	if prevID := strings.TrimSpace(ws.PreviousSnapshotID); prevID != "" && prevID != strings.TrimSpace(ws.LastSnapshotID) {
		if !c.snapshotDefinitivelyMissing(ctx, gcs, dm.Namespace, prevBkt, prevID, container) {
			return
		}
	}
	latest, generation, err := gcs.LoadWorkloadStateWithGeneration(ctx, key)
	if err != nil || latest == nil || generation == "" || !sameWorkloadStateSnapshots(latest, ws) {
		return
	}
	if dErr := gcs.DeleteWorkloadStateIfGenerationMatch(ctx, key, generation); dErr != nil {
		if errors.Is(dErr, gcsstore.ErrPreconditionFailed) {
			c.log.Info("Keeping GCS WorkloadState that was rewritten while hydration verified its snapshots are gone",
				"hibernaut", dm.Name, "namespace", dm.Namespace, "logicalKey", key, "snapshotID", ws.LastSnapshotID)
			return
		}
		c.log.Error(dErr, "Failed to clear dangling GCS WorkloadState",
			"hibernaut", dm.Name, "namespace", dm.Namespace, "logicalKey", key, "snapshotID", ws.LastSnapshotID)
		return
	}
	c.log.Info("Cleared dangling GCS WorkloadState whose snapshots definitively no longer exist (HTTP 404); starting cleanly from step 0",
		"hibernaut", dm.Name,
		"namespace", dm.Namespace,
		"logicalKey", key,
		"snapshotID", ws.LastSnapshotID,
		"previousSnapshotID", ws.PreviousSnapshotID,
		"generation", generation,
	)
}

func (c *Controller) effectiveReconcileHydrationPassBudget() time.Duration {
	if c != nil && c.reconcileHydrationPassBudget > 0 {
		return c.reconcileHydrationPassBudget
	}
	if c != nil && c.reconcileHydrationPassBudget < 0 {
		return 0
	}
	if raw := strings.TrimSpace(os.Getenv("HIBERNAUT_RECONCILE_HYDRATION_PASS_BUDGET")); raw != "" {
		if d, err := time.ParseDuration(raw); err == nil && d > 0 {
			return d
		}
	}
	return maxReconcileHydrationPassBudget
}

func (c *Controller) ensureOrCreateHibernaut(ctx context.Context, dm desiredMigration) (*unstructured.Unstructured, error) {
	return c.ensureOrCreateHibernautWithHydrationTimeout(ctx, dm, reconcileHydrationTimeout)
}

func (c *Controller) ensureOrCreateHibernautWithPassBudget(
	ctx context.Context,
	dm desiredMigration,
	passBudget time.Duration,
	passSpent *time.Duration,
) (*unstructured.Unstructured, error) {
	migKey := dm.Namespace + "/" + dm.Name
	if u, authoritative := c.getCachedHibernautReadOnly(dm.Namespace, dm.Name); authoritative && u != nil && u.GetDeletionTimestamp() == nil {
		c.clearHydrationBackoff(migKey)
		return u, nil
	}
	dynClient := c.dynClient
	if dynClient == nil {
		dynClient = c.webhookDynClient
	}
	if dynClient == nil {
		return nil, fmt.Errorf("missing dynamic client")
	}
	if sm, err := dynClient.Resource(hibernautGVR).Namespace(dm.Namespace).Get(ctx, dm.Name, metav1.GetOptions{}); err == nil {
		c.clearHydrationBackoff(migKey)
		return sm, nil
	} else if !apierrors.IsNotFound(err) {
		return nil, err
	}
	needsGCSHydration := c.currentGCSClient() != nil && dm.LogicalKey != "" && !dm.Completed
	if needsGCSHydration && passBudget > 0 && passSpent != nil && (passBudget-*passSpent) < minReconcileHydrationAttemptBudget {
		if c.allowRateLimitedWarning("hydration-pass-budget:"+migKey, 30*time.Second) {
			c.log.Info("Deferring CR-less workload GCS hydration to next reconcile pass after reaching per-pass hydration wall-clock budget",
				"hibernaut", dm.Name, "namespace", dm.Namespace, "spent", passSpent.Round(time.Millisecond).String(), "budget", passBudget.String())
		}
		c.triggerReconcile()
		return nil, nil
	}
	timeout := reconcileHydrationTimeout
	budgetClamped := false
	if needsGCSHydration && passBudget > 0 && passSpent != nil {
		rem := passBudget - *passSpent
		if rem > 0 && rem < timeout {
			timeout = rem
			budgetClamped = true
		}
	}
	wallStart := time.Now()
	clockStart := c.now()
	sm, err := c.ensureOrCreateHibernautWithClientAndTimeout(ctx, dynClient, dm, nil, timeout)
	if needsGCSHydration && passSpent != nil {
		elapsed := time.Since(wallStart)
		if clockDelta := c.now().Sub(clockStart); clockDelta > elapsed {
			elapsed = clockDelta
		}
		if elapsed > 0 {
			*passSpent += elapsed
		}
		if err != nil && budgetClamped && errors.Is(err, context.DeadlineExceeded) && *passSpent < passBudget {
			*passSpent = passBudget
		}
	}
	return sm, err
}

func (c *Controller) ensureOrCreateHibernautWithHydrationTimeout(ctx context.Context, dm desiredMigration, hydrationTimeout time.Duration) (*unstructured.Unstructured, error) {
	return c.ensureOrCreateHibernautWithClientAndTimeout(ctx, c.dynClient, dm, nil, hydrationTimeout)
}

func removeGCFinalizerOnly(finalizers []string) ([]string, bool) {
	if len(finalizers) == 0 {
		return nil, false
	}
	remaining := make([]string, 0, len(finalizers))
	hadGC := false
	for _, f := range finalizers {
		if f == gcFinalizer {
			hadGC = true
			continue
		}
		remaining = append(remaining, f)
	}
	return remaining, hadGC
}

func (c *Controller) ensureOrCreateHibernautWithClientAndTimeout(
	ctx context.Context,
	dynClient dynamic.Interface,
	dm desiredMigration,
	pod *corev1.Pod,
	hydrationTimeout time.Duration,
) (*unstructured.Unstructured, error) {
	return c.createHibernautWithClientAndTimeout(ctx, dynClient, dm, pod, hydrationTimeout, false, false)
}

func (c *Controller) createHibernautWithClientAndTimeout(
	ctx context.Context,
	dynClient dynamic.Interface,
	dm desiredMigration,
	pod *corev1.Pod,
	hydrationTimeout time.Duration,
	skipStateHydration bool,
	bypassCache bool,
) (*unstructured.Unstructured, error) {
	migKey := dm.Namespace + "/" + dm.Name
	if pod == nil && !bypassCache {
		if u, authoritative := c.getCachedHibernautReadOnly(dm.Namespace, dm.Name); authoritative && u != nil && u.GetDeletionTimestamp() == nil {
			c.clearHydrationBackoff(migKey)
			return u, nil
		}
	}
	if dynClient == nil {
		dynClient = c.dynClient
	}
	if dynClient == nil {
		dynClient = c.webhookDynClient
	}
	if dynClient == nil {
		return nil, fmt.Errorf("missing dynamic client")
	}
	sm, err := dynClient.Resource(hibernautGVR).Namespace(dm.Namespace).Get(ctx, dm.Name, metav1.GetOptions{})
	if err == nil {
		c.clearHydrationBackoff(migKey)
		return sm, nil
	}
	if !apierrors.IsNotFound(err) {
		return nil, err
	}

	if pod == nil && !skipStateHydration {
		if inBackoff, waitRem := c.shouldBackoffReconcileHydration(migKey, dm.OwnerUID, c.now()); inBackoff {
			return nil, fmt.Errorf("skipping WorkloadState hydration for %s during negative backoff (%s remaining)", migKey, waitRem.Round(time.Millisecond))
		}
	}

	hydCtx := ctx
	var cancel context.CancelFunc
	if hydrationTimeout > 0 {
		hydCtx, cancel = context.WithTimeout(ctx, hydrationTimeout)
	}
	// Skip synchronous dangling-state write-backs on the tight 5s webhook Pod admission path
	// (pod != nil); reconcile and SaveWorkloadState's no-resurrection rule handle cleanup.
	// maxSnapshotAge expiry cleanup runs below, only after CR Create + UpdateStatus succeed.
	newSM, status, hydratedSnap, expiryCleanup, hydErr := c.buildHydratedHibernautDeferringCleanup(hydCtx, dm, skipStateHydration, pod == nil)
	if cancel != nil {
		cancel()
	}
	if hydErr != nil {
		if pod == nil {
			c.recordReconcileHydrationBackoff(migKey, dm.OwnerUID, c.now())
		}
		c.recordHydrationFailure(ctx, dm, pod, false, hydErr)
		return nil, hydErr
	}
	c.clearHydrationBackoff(migKey)

	created, createErr := dynClient.Resource(hibernautGVR).Namespace(dm.Namespace).Create(ctx, newSM, metav1.CreateOptions{})
	if createErr != nil {
		if apierrors.IsAlreadyExists(createErr) {
			return dynClient.Resource(hibernautGVR).Namespace(dm.Namespace).Get(ctx, dm.Name, metav1.GetOptions{})
		}
		return nil, createErr
	}
	if !dm.Completed && dm.WorkloadKind == workload.KindPod {
		ownerUID := dm.OwnerUID
		if ownerUID == dm.ActivePodUID {
			ownerUID = ""
		}
		c.forgetKindPodCompletion(dm.Namespace, dm.Name, ownerUID)
	}

	statusCtx, statusCancel := context.WithTimeout(context.WithoutCancel(ctx), 5*time.Second)
	defer statusCancel()

	candidate := created.DeepCopy()
	var uErr error
	statusPersisted := false
	backoff := 40 * time.Millisecond
	for attempt := 0; attempt < 6; attempt++ {
		if attempt > 0 {
			timer := time.NewTimer(backoff)
			select {
			case <-statusCtx.Done():
				timer.Stop()
			case <-timer.C:
			}
			if statusCtx.Err() != nil {
				break
			}
			if backoff < 320*time.Millisecond {
				backoff *= 2
			}
			latest, gErr := dynClient.Resource(hibernautGVR).Namespace(dm.Namespace).Get(statusCtx, dm.Name, metav1.GetOptions{})
			if gErr == nil && latest != nil {
				existingPhase, _, _ := unstructured.NestedString(latest.Object, "status", "phase")
				if strings.TrimSpace(existingPhase) != "" {
					created = latest
					statusPersisted = true
					uErr = nil
					break
				}
				candidate = latest.DeepCopy()
			} else if apierrors.IsNotFound(gErr) {
				uErr = gErr
				break
			}
		}
		statusCopy := make(map[string]interface{}, len(status))
		for k, v := range status {
			statusCopy[k] = v
		}
		_ = unstructured.SetNestedMap(candidate.Object, statusCopy, "status")
		updated, updErr := dynClient.Resource(hibernautGVR).Namespace(dm.Namespace).UpdateStatus(statusCtx, candidate, metav1.UpdateOptions{})
		if updErr == nil {
			c.detectAndWarnStaleCRDSchema(statusCtx, dm.Namespace, dm.Name, statusCopy, updated)
			created = updated
			statusPersisted = true
			uErr = nil
			break
		}
		uErr = updErr
		if apierrors.IsNotFound(updErr) {
			break
		}
		if apierrors.IsConflict(updErr) {
			backoff = 10 * time.Millisecond
		}
		if statusCtx.Err() != nil {
			break
		}
	}

	if !statusPersisted {
		cleanCtx, cleanCancel := context.WithTimeout(context.WithoutCancel(ctx), 5*time.Second)
		defer cleanCancel()
		if latest, gErr := dynClient.Resource(hibernautGVR).Namespace(dm.Namespace).Get(cleanCtx, dm.Name, metav1.GetOptions{}); gErr == nil && latest != nil {
			existingPhase, _, _ := unstructured.NestedString(latest.Object, "status", "phase")
			if strings.TrimSpace(existingPhase) != "" {
				created = latest
				statusPersisted = true
			} else {
				uid := latest.GetUID()
				if uid == "" {
					uid = created.GetUID()
				}
				if remaining, hadGC := removeGCFinalizerOnly(latest.GetFinalizers()); hadGC {
					cleanCopy := latest.DeepCopy()
					cleanCopy.SetFinalizers(remaining)
					_, _ = dynClient.Resource(hibernautGVR).Namespace(dm.Namespace).Update(cleanCtx, cleanCopy, metav1.UpdateOptions{})
				}
				delOpts := metav1.DeleteOptions{}
				if uid != "" {
					delOpts.Preconditions = &metav1.Preconditions{UID: &uid}
				}
				_ = dynClient.Resource(hibernautGVR).Namespace(dm.Namespace).Delete(cleanCtx, dm.Name, delOpts)
			}
		} else if gErr != nil && !apierrors.IsNotFound(gErr) {
			uid := created.GetUID()
			if remaining, hadGC := removeGCFinalizerOnly(created.GetFinalizers()); hadGC {
				cleanCopy := created.DeepCopy()
				cleanCopy.SetFinalizers(remaining)
				_, _ = dynClient.Resource(hibernautGVR).Namespace(dm.Namespace).Update(cleanCtx, cleanCopy, metav1.UpdateOptions{})
			}
			delOpts := metav1.DeleteOptions{}
			if uid != "" {
				delOpts.Preconditions = &metav1.Preconditions{UID: &uid}
			}
			_ = dynClient.Resource(hibernautGVR).Namespace(dm.Namespace).Delete(cleanCtx, dm.Name, delOpts)
		}
		if !statusPersisted {
			persistErr := fmt.Errorf("persist hydrated Hibernaut status for %s/%s: %w", dm.Namespace, dm.Name, uErr)
			c.recordHydrationFailure(ctx, dm, pod, false, persistErr)
			return nil, persistErr
		}
	}
	if expiryCleanup != nil {
		expiryCleanup(ctx, created, pod)
	}
	c.log.Info("Created companion Hibernaut CR",
		"name", dm.Name,
		"namespace", dm.Namespace,
		"workloadKind", dm.WorkloadKind,
		"workloadName", dm.WorkloadName,
		"hydratedSnapshotID", hydratedSnap,
	)
	return created, nil
}

func (c *Controller) confirmWorkloadLiveCompleted(ctx context.Context, dm desiredMigration) bool {
	if c == nil {
		return false
	}
	switch dm.WorkloadKind {
	case workload.KindJob:
		if c.clientset == nil {
			return true
		}
		job, err := c.clientset.BatchV1().Jobs(dm.Namespace).Get(ctx, dm.WorkloadName, metav1.GetOptions{})
		if err != nil || job == nil {
			return false
		}
		completions := int(ptr.Deref(job.Spec.Completions, 1))
		if completions <= 0 {
			completions = 1
		}
		return job.Status.Succeeded >= int32(completions)
	case workload.KindJobSet:
		if c.dynClient == nil {
			return true
		}
		js, err := c.dynClient.Resource(jobSetGVR).Namespace(dm.Namespace).Get(ctx, dm.WorkloadName, metav1.GetOptions{})
		if err != nil || js == nil {
			return false
		}
		termState, _, _ := unstructured.NestedString(js.Object, "status", "terminalState")
		return termState == "Completed" || isUnstructuredConditionTrue(js, "Completed")
	case workload.KindPyTorchJob:
		if c.dynClient == nil {
			return true
		}
		ptj, err := c.dynClient.Resource(pyTorchJobGVR).Namespace(dm.Namespace).Get(ctx, dm.WorkloadName, metav1.GetOptions{})
		if err != nil || ptj == nil {
			return false
		}
		return isUnstructuredConditionTrue(ptj, "Succeeded")
	case workload.KindPod:
		if c.clientset == nil {
			return true
		}
		podName := cmp.Or(strings.TrimSpace(dm.ActivePodName), strings.TrimSpace(dm.WorkloadName))
		if podName == "" {
			return false
		}
		pod, err := c.clientset.CoreV1().Pods(dm.Namespace).Get(ctx, podName, metav1.GetOptions{})
		if err != nil || pod == nil {
			return false
		}
		if dm.ActivePodUID != "" && pod.UID != "" && pod.UID != dm.ActivePodUID {
			return false
		}
		return isInjectedHibernautPod(pod) && kindPodSucceededCleanly(pod)
	default:
		return true
	}
}

// completedWorkloadMemoTTL bounds how long the controller remembers a parent workload
// observation (its completion, or the shape of a deleted Job) after it last observed it.
const completedWorkloadMemoTTL = 6 * time.Hour

// completedWorkloadEntry is what the controller remembers about one parent workload
// incarnation (UID). Kept pointer-free (noscan) so bounded map operations incur zero GC
// write-barrier or pointer-scanning overhead in high-churn clusters.
type completedWorkloadEntry struct {
	sig                uint64
	atUnixNano         int64
	podCreatedUnixNano int64
	seq                uint64
	// completed reports that the parent finished successfully.
	completed bool
	// shapeKnown reports that singleCompletion was read from the parent's spec (a batch/v1
	// Job delete tombstone carries spec.completions even when its status is stale).
	shapeKnown       bool
	singleCompletion bool
}

var (
	cwSeedKind = maphash.MakeSeed()
	cwSeedNS   = maphash.MakeSeed()
	cwSeedName = maphash.MakeSeed()
	cwSeedUID  = maphash.MakeSeed()
)

func completedWorkloadHash(kind, ns, name string, uid types.UID) (uint64, uint64, bool) {
	if kind != "" && (kind[0] <= ' ' || kind[0] >= 0x80 || kind[len(kind)-1] <= ' ' || kind[len(kind)-1] >= 0x80) {
		kind = strings.TrimSpace(kind)
	}
	if ns != "" && (ns[0] <= ' ' || ns[0] >= 0x80 || ns[len(ns)-1] <= ' ' || ns[len(ns)-1] >= 0x80) {
		ns = strings.TrimSpace(ns)
	}
	if name != "" && (name[0] <= ' ' || name[0] >= 0x80 || name[len(name)-1] <= ' ' || name[len(name)-1] >= 0x80) {
		name = strings.TrimSpace(name)
	}
	u := string(uid)
	if u != "" && (u[0] <= ' ' || u[0] >= 0x80 || u[len(u)-1] <= ' ' || u[len(u)-1] >= 0x80) {
		u = strings.TrimSpace(u)
	}
	if u == "" || kind == "" || ns == "" || name == "" {
		return 0, 0, false
	}
	hk := maphash.String(cwSeedKind, kind)
	hn := maphash.String(cwSeedNS, ns)
	hm := maphash.String(cwSeedName, name)
	hu := maphash.String(cwSeedUID, u)
	h1 := hk ^ hn ^ hm ^ hu
	h2 := (hk * 0x9e3779b97f4a7c15) ^ (hn * 0xbf58476d1ce4e5b9) ^ (hm * 0x94d049bb133111eb) ^ hu
	return h1, h2, true
}

// rememberParentObservation merges an observation of parent workload kind ns/name (UID uid)
// into the controller's UID-keyed memory: completion is sticky per incarnation and a known
// Job shape is kept, while recreating a workload under the same kind/ns/name with a new UID
// never overwrites an older incarnation's completed entry before TTL expiry.
func (c *Controller) rememberParentObservation(kind, ns, name string, uid types.UID, completed, shapeKnown, singleCompletion bool) {
	if c == nil || uid == "" {
		return
	}
	key, sig, ok := completedWorkloadHash(kind, ns, name, uid)
	if !ok {
		return
	}
	nowNano := c.now().UnixNano()
	const ttlNano = int64(completedWorkloadMemoTTL)
	const pruneIntervalNano = int64(10 * time.Minute)
	c.completedWorkloadsMu.Lock()
	if c.completedWorkloads == nil {
		c.completedWorkloads = make(map[uint64]completedWorkloadEntry, 16384)
	}
	if c.completedWorkloadsPrunedAtNano == 0 || nowNano-c.completedWorkloadsPrunedAtNano >= pruneIntervalNano {
		for k, e := range c.completedWorkloads {
			if nowNano-e.atUnixNano > ttlNano {
				delete(c.completedWorkloads, k)
			}
		}
		c.completedWorkloadsPrunedAtNano = nowNano
	}
	if len(c.completedWorkloads) >= 16384 {
		// Single-pass zero-allocation eviction down to 12,288 (4,096-entry hysteresis)
		// by monotonic insertion sequence + TTL so high-churn clusters remain strictly bounded
		// <= 16,384 in O(1) amortized time without O(N) rescans or O(N log N) sorting.
		const targetAfterEviction = 12288
		var cutoffSeq uint64
		if c.completedWorkloadsSeq > targetAfterEviction-1 {
			cutoffSeq = c.completedWorkloadsSeq - (targetAfterEviction - 1)
		}
		for k, e := range c.completedWorkloads {
			if nowNano-e.atUnixNano > ttlNano || (cutoffSeq > 0 && e.seq <= cutoffSeq) {
				delete(c.completedWorkloads, k)
			}
		}
		c.completedWorkloadsPrunedAtNano = nowNano
	}
	c.completedWorkloadsSeq++
	entry := completedWorkloadEntry{
		sig:              sig,
		atUnixNano:       nowNano,
		seq:              c.completedWorkloadsSeq,
		completed:        completed,
		shapeKnown:       shapeKnown,
		singleCompletion: singleCompletion,
	}
	if prev, exists := c.completedWorkloads[key]; exists && prev.sig == sig && nowNano-prev.atUnixNano <= ttlNano {
		entry.completed = entry.completed || prev.completed
		if prev.podCreatedUnixNano > entry.podCreatedUnixNano {
			entry.podCreatedUnixNano = prev.podCreatedUnixNano
		}
		if !entry.shapeKnown && prev.shapeKnown {
			entry.shapeKnown, entry.singleCompletion = true, prev.singleCompletion
		}
	}
	c.completedWorkloads[key] = entry
	c.completedWorkloadsMu.Unlock()
}

// rememberCompletedWorkload records that parent workload kind ns/name (UID uid) completed
// successfully. Hibernaut GC consults the record so it never preserves a completed run's
// snapshot and WorkloadState for MultiKueue continuation after the parent object and its
// Hibernaut are deleted, even when the completion status update was lost.
func (c *Controller) rememberCompletedWorkload(kind, ns, name string, uid types.UID) {
	c.rememberParentObservation(kind, ns, name, uid, true, false, false)
}

// rememberedParentObservation returns the unexpired memory entry for the exact incarnation
// uid of parent workload kind ns/name. An empty uid never matches any incarnation.
func (c *Controller) rememberedParentObservation(kind, ns, name string, uid types.UID) (completedWorkloadEntry, bool) {
	if c == nil || uid == "" {
		return completedWorkloadEntry{}, false
	}
	key, sig, ok := completedWorkloadHash(kind, ns, name, uid)
	if !ok {
		return completedWorkloadEntry{}, false
	}
	nowNano := c.now().UnixNano()
	c.completedWorkloadsMu.Lock()
	e, exists := c.completedWorkloads[key]
	c.completedWorkloadsMu.Unlock()
	if !exists || e.sig != sig || nowNano-e.atUnixNano > int64(completedWorkloadMemoTTL) {
		return completedWorkloadEntry{}, false
	}
	return e, true
}

// completedWorkloadRemembered reports whether the completion of the exact incarnation uid of
// parent workload kind ns/name was recorded within completedWorkloadMemoTTL. An empty uid
// (for example, a Hibernaut created without an owner reference) never matches.
func (c *Controller) completedWorkloadRemembered(kind, ns, name string, uid types.UID) bool {
	e, ok := c.rememberedParentObservation(kind, ns, name, uid)
	return ok && e.completed
}

const completedKindPodBucket = "HibernautPod"

func kindPodTombstoneUID(ownerUID types.UID, smName string) types.UID {
	if trimmed := strings.TrimSpace(string(ownerUID)); trimmed != "" {
		return types.UID(trimmed)
	}
	smName = strings.TrimSpace(smName)
	if smName == "" {
		return ""
	}
	return types.UID("standalone:" + smName)
}

func (c *Controller) rememberKindPodCompletion(ns, smName string, ownerUID types.UID, podCreated time.Time) {
	if c == nil || strings.TrimSpace(ns) == "" || strings.TrimSpace(smName) == "" {
		return
	}
	uid := kindPodTombstoneUID(ownerUID, smName)
	if uid == "" {
		return
	}
	c.rememberParentObservation(completedKindPodBucket, ns, smName, uid, true, false, false)
	if podCreated.IsZero() {
		return
	}
	key, sig, ok := completedWorkloadHash(completedKindPodBucket, ns, smName, uid)
	if !ok {
		return
	}
	// Truncate to RFC3339 whole-second granularity matching kube-apiserver metav1.Time
	// so sub-second c.now() timestamps never out-rank a newly created Hibernaut CR in the same second.
	createdNano := podCreated.Truncate(time.Second).UnixNano()
	c.completedWorkloadsMu.Lock()
	if e, exists := c.completedWorkloads[key]; exists && e.sig == sig && createdNano > e.podCreatedUnixNano {
		e.podCreatedUnixNano = createdNano
		c.completedWorkloads[key] = e
	}
	c.completedWorkloadsMu.Unlock()
}

func (c *Controller) forgetKindPodCompletion(ns, smName string, ownerUID types.UID) {
	if c == nil || strings.TrimSpace(ns) == "" || strings.TrimSpace(smName) == "" {
		return
	}
	for _, candUID := range []types.UID{kindPodTombstoneUID(ownerUID, smName), kindPodTombstoneUID("", smName)} {
		if candUID == "" {
			continue
		}
		key, sig, ok := completedWorkloadHash(completedKindPodBucket, ns, smName, candUID)
		if !ok {
			continue
		}
		c.completedWorkloadsMu.Lock()
		if e, exists := c.completedWorkloads[key]; exists && e.sig == sig {
			delete(c.completedWorkloads, key)
		}
		c.completedWorkloadsMu.Unlock()
	}
}

func (c *Controller) completedKindPodRemembered(ns, smName string, ownerUID types.UID, crCreated time.Time) bool {
	uid := kindPodTombstoneUID(ownerUID, smName)
	e, ok := c.rememberedParentObservation(completedKindPodBucket, ns, smName, uid)
	if !ok || !e.completed {
		return false
	}
	if !crCreated.IsZero() && e.podCreatedUnixNano > 0 && e.podCreatedUnixNano < crCreated.Truncate(time.Second).UnixNano() {
		return false
	}
	return true
}

func (c *Controller) completedKindPodRememberedForSM(ctx context.Context, sm *unstructured.Unstructured, ownerUID types.UID) bool {
	if c == nil || sm == nil {
		return false
	}
	ns := sm.GetNamespace()
	smName := sm.GetName()
	crCreated := sm.GetCreationTimestamp().Time
	uid := kindPodTombstoneUID(ownerUID, smName)
	e, ok := c.rememberedParentObservation(completedKindPodBucket, ns, smName, uid)
	if !ok || !e.completed {
		return false
	}
	if !crCreated.IsZero() && e.podCreatedUnixNano > 0 && e.podCreatedUnixNano < crCreated.Truncate(time.Second).UnixNano() {
		return false
	}
	if smActiveStateNewerThan(sm, time.Unix(0, e.atUnixNano), false) {
		return false
	}
	if c.hasUnfinishedKueueWorkloadForHibernaut(ctx, sm) {
		return false
	}
	return true
}

func (c *Controller) hibernautRecordsKindPod(ns, smName string) bool {
	if c == nil || strings.TrimSpace(ns) == "" || strings.TrimSpace(smName) == "" {
		return false
	}
	c.informersMu.RLock()
	var lister cache.GenericLister
	var synced cache.InformerSynced
	if c.listersReady() && c.hibernautLister != nil && c.hibernautInformerSynced != nil {
		lister = c.hibernautLister
		synced = c.hibernautInformerSynced
	} else {
		lister = c.standbyHibernautLister
		synced = c.standbyHibernautInformerSynced
	}
	c.informersMu.RUnlock()
	if lister != nil && synced != nil && synced() {
		obj, err := lister.ByNamespace(ns).Get(smName)
		if err != nil || obj == nil {
			return false
		}
		sm, ok := obj.(*unstructured.Unstructured)
		if !ok || sm == nil {
			return false
		}
		specKind, _, _ := unstructured.NestedString(sm.Object, "spec", "workloadKind")
		return strings.TrimSpace(specKind) == workload.KindPod
	}
	if !isNilDynamicClient(c.dynClient) {
		getCtx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
		defer cancel()
		if sm, err := c.dynClient.Resource(hibernautGVR).Namespace(ns).Get(getCtx, smName, metav1.GetOptions{}); err == nil && sm != nil {
			specKind, _, _ := unstructured.NestedString(sm.Object, "spec", "workloadKind")
			return strings.TrimSpace(specKind) == workload.KindPod
		}
	}
	return false
}

// batchJobSucceeded reports whether a batch/v1 Job finished successfully: a Complete or
// SuccessCriteriaMet condition, or status.succeeded >= spec.completions.
func batchJobSucceeded(job *batchv1.Job) bool {
	if job == nil {
		return false
	}
	for _, cond := range job.Status.Conditions {
		if (cond.Type == batchv1.JobComplete || cond.Type == batchv1.JobSuccessCriteriaMet) && cond.Status == corev1.ConditionTrue {
			return true
		}
	}
	completions := max(1, int(ptr.Deref(job.Spec.Completions, 1)))
	return job.Status.Succeeded >= int32(completions)
}

// unstructuredParentSucceeded applies the completion rules of the given parent kind to a
// JobSet (status.terminalState Completed or a Completed condition) or a Kubeflow PyTorchJob
// (a Succeeded condition), the same rules confirmWorkloadLiveCompleted uses. Job-only
// criteria such as status.succeeded never apply to these kinds.
func unstructuredParentSucceeded(kind string, u *unstructured.Unstructured) bool {
	if u == nil {
		return false
	}
	switch kind {
	case workload.KindJobSet:
		termState, _, _ := unstructured.NestedString(u.Object, "status", "terminalState")
		return termState == "Completed" || isUnstructuredConditionTrue(u, "Completed")
	case workload.KindPyTorchJob:
		return isUnstructuredConditionTrue(u, "Succeeded")
	}
	return false
}

// unstructuredParentTemplateEnabled reports whether any Pod template of a JobSet or
// PyTorchJob carries hibernaut.gke.io/enabled: "true".
func unstructuredParentTemplateEnabled(kind string, u *unstructured.Unstructured) bool {
	if u == nil {
		return false
	}
	switch kind {
	case workload.KindJobSet:
		repJobs, _, _ := unstructured.NestedSlice(u.Object, "spec", "replicatedJobs")
		for _, raw := range repJobs {
			if rj, ok := raw.(map[string]interface{}); ok {
				if lbls, _, _ := unstructured.NestedStringMap(rj, "template", "spec", "template", "metadata", "labels"); lbls[labelEnabled] == "true" {
					return true
				}
			}
		}
	case workload.KindPyTorchJob:
		specs, _, _ := unstructured.NestedMap(u.Object, "spec", "pytorchReplicaSpecs")
		for _, raw := range specs {
			if spec, ok := raw.(map[string]interface{}); ok {
				if lbls, _, _ := unstructured.NestedStringMap(spec, "template", "metadata", "labels"); lbls[labelEnabled] == "true" {
					return true
				}
			}
		}
	}
	return false
}

// hibernautRecordsParent reports whether a cached Hibernaut in namespace ns names parent
// workload kind/name (UID uid) as its controller owner or its spec workload.
func (c *Controller) hibernautRecordsParent(kind, ns, name string, uid types.UID) bool {
	if c == nil || ns == "" {
		return false
	}
	c.informersMu.RLock()
	var lister cache.GenericLister
	var synced cache.InformerSynced
	if c.listersReady() && c.hibernautLister != nil && c.hibernautInformerSynced != nil {
		lister = c.hibernautLister
		synced = c.hibernautInformerSynced
	} else {
		lister = c.standbyHibernautLister
		synced = c.standbyHibernautInformerSynced
	}
	c.informersMu.RUnlock()
	if lister == nil || synced == nil || !synced() {
		return false
	}
	objs, err := lister.ByNamespace(ns).List(labels.Everything())
	if err != nil {
		return false
	}
	for _, obj := range objs {
		sm, ok := obj.(*unstructured.Unstructured)
		if !ok || sm == nil {
			continue
		}
		specKind, specName, ownerUID := hibernautParentWorkload(sm)
		if (uid != "" && ownerUID == uid) || (specKind == kind && specName == name) {
			return true
		}
	}
	return false
}

// parentWorkloadManagedByHibernaut reports whether a parent Job, JobSet, or PyTorchJob opted
// into Hibernaut (hibernaut.gke.io/enabled on the object or in a Pod template) or an existing
// Hibernaut records it as its parent workload.
func (c *Controller) parentWorkloadManagedByHibernaut(kind string, obj metav1.Object, templateEnabled bool) bool {
	if obj == nil {
		return false
	}
	if obj.GetLabels()[labelEnabled] == "true" || templateEnabled {
		return true
	}
	return c.hibernautRecordsParent(kind, obj.GetNamespace(), obj.GetName(), obj.GetUID())
}

// recordParentTombstone handles the delete event (or its DeletedFinalStateUnknown tombstone)
// of a parent workload of the given kind. The event carries the parent's last observed
// spec and status, which is often the only evidence of completion when the MultiKueue
// manager deletes the worker-cluster copy right after it finishes, before any reconcile
// observed the completion. Only workloads that Hibernaut manages are recorded. For a
// batch/v1 Job the spec.completions shape is remembered even without completion, so the
// Succeeded-Pod signal can tell single-completion Jobs apart.
func (c *Controller) recordParentTombstone(kind string, obj interface{}) {
	if c == nil {
		return
	}
	if d, ok := obj.(cache.DeletedFinalStateUnknown); ok {
		obj = d.Obj
	}
	switch v := obj.(type) {
	case *batchv1.Job:
		if v == nil || !c.parentWorkloadManagedByHibernaut(workload.KindJob, v, v.Spec.Template.Labels[labelEnabled] == "true") {
			return
		}
		c.rememberParentObservation(workload.KindJob, v.Namespace, v.Name, v.UID, batchJobSucceeded(v), true, ptr.Deref(v.Spec.Completions, 1) <= 1)
	case *unstructured.Unstructured:
		if v == nil {
			return
		}
		k := cmp.Or(strings.TrimSpace(kind), v.GetKind())
		if k != workload.KindJobSet && k != workload.KindPyTorchJob {
			return
		}
		if !c.parentWorkloadManagedByHibernaut(k, v, unstructuredParentTemplateEnabled(k, v)) {
			return
		}
		if unstructuredParentSucceeded(k, v) {
			c.rememberCompletedWorkload(k, v.GetNamespace(), v.GetName(), v.GetUID())
		}
	case *corev1.Pod:
		if v == nil || !isInjectedHibernautPod(v) || !kindPodSucceededCleanly(v) {
			return
		}
		target, ok := workload.ResolvePodTarget(v)
		if !ok || target.WorkloadKind != workload.KindPod || strings.TrimSpace(target.HibernautName) == "" {
			return
		}
		if v.Labels[labelEnabled] != "true" && !c.hibernautRecordsKindPod(v.Namespace, target.HibernautName) {
			return
		}
		ownerUID := kindPodEffectiveOwnerUID(v)
		createdAt := v.CreationTimestamp.Time
		if createdAt.IsZero() {
			createdAt = c.now()
		}
		getCtx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
		existingSM, err := c.getHibernautReadOnly(getCtx, v.Namespace, target.HibernautName)
		cancel()
		if err == nil && existingSM != nil {
			crCreated := existingSM.GetCreationTimestamp()
			if !crCreated.IsZero() && !v.CreationTimestamp.IsZero() && v.CreationTimestamp.Before(&crCreated) &&
				!kindPodMatchesActiveSMBinding(v, existingSM) {
				return
			}
			if existingOwnerUID := strings.TrimSpace(existingSM.GetAnnotations()[annOwnerUID]); existingOwnerUID != "" {
				if string(ownerUID) != existingOwnerUID {
					return
				}
			}
			if !c.kindPodSucceededCompletesExistingSM(context.Background(), v, existingSM, false) {
				return
			}
			if !crCreated.IsZero() {
				minTS := crCreated.Time.Truncate(time.Second)
				if createdAt.Before(minTS) {
					createdAt = minTS
				}
			}
		}
		c.rememberKindPodCompletion(v.Namespace, target.HibernautName, ownerUID, createdAt)
	}
}

// recordCompletedParentTombstone is recordParentTombstone with the parent kind taken from
// the object (batch/v1 Job, or the Kind of a JobSet or PyTorchJob object).
func (c *Controller) recordCompletedParentTombstone(obj interface{}) {
	c.recordParentTombstone("", obj)
}

// parentTombstoneHandler registers recordParentTombstone for parent workload kind on its
// informer.
func (c *Controller) parentTombstoneHandler(kind string) cache.ResourceEventHandlerFuncs {
	return cache.ResourceEventHandlerFuncs{DeleteFunc: func(obj interface{}) { c.recordParentTombstone(kind, obj) }}
}

// hibernautParentWorkload returns the parent workload kind, name, and controller owner UID
// recorded on Hibernaut sm.
func hibernautParentWorkload(sm *unstructured.Unstructured) (kind, name string, uid types.UID) {
	if sm == nil {
		return "", "", ""
	}
	kind, _, _ = unstructured.NestedString(sm.Object, "spec", "workloadKind")
	name, _, _ = unstructured.NestedString(sm.Object, "spec", "workloadName")
	kind, name = strings.TrimSpace(kind), strings.TrimSpace(name)
	for _, ref := range sm.GetOwnerReferences() {
		if ref.Controller == nil || !*ref.Controller {
			continue
		}
		if kind == "" {
			kind = ref.Kind
		}
		if name == "" {
			name = ref.Name
		}
		if ref.Kind == kind && ref.Name == name {
			uid = ref.UID
		}
		break
	}
	if uid == "" && kind == workload.KindPod && sm.GetAnnotations() != nil {
		if rawUID := strings.TrimSpace(sm.GetAnnotations()[annOwnerUID]); rawUID != "" {
			uid = types.UID(rawUID)
		}
	}
	return kind, name, uid
}

// cachedParentWorkloadCompleted reports whether the exact incarnation uid of the parent
// workload is still present in the informer cache (for example, before its delete event was
// processed) and finished successfully under the completion rules of its own kind. An empty
// uid never matches.
func (c *Controller) cachedParentWorkloadCompleted(kind, ns, name string, uid types.UID) bool {
	if uid == "" {
		return false
	}
	switch kind {
	case workload.KindJob:
		if job := c.getCachedJobReadOnly(ns, name); job != nil && job.UID == uid {
			return batchJobSucceeded(job)
		}
	case workload.KindJobSet:
		if js := c.getCachedJobSetReadOnly(ns, name); js != nil && js.GetUID() == uid {
			return unstructuredParentSucceeded(kind, js)
		}
	case workload.KindPyTorchJob:
		if ptj := c.getCachedPyTorchJobReadOnly(ns, name); ptj != nil && ptj.GetUID() == uid {
			return unstructuredParentSucceeded(kind, ptj)
		}
	}
	return false
}

// parentJobSingleCompletion reports whether batch/v1 Job ns/name with UID uid runs a single
// completion (spec.completions unset or 1), read from the cached Job or the remembered
// delete tombstone of that exact incarnation. known is false when neither is available.
func (c *Controller) parentJobSingleCompletion(ns, name string, uid types.UID) (single, known bool) {
	if c == nil || uid == "" {
		return false, false
	}
	if job := c.getCachedJobReadOnly(ns, name); job != nil && job.UID == uid {
		return ptr.Deref(job.Spec.Completions, 1) <= 1, true
	}
	if e, ok := c.rememberedParentObservation(workload.KindJob, ns, name, uid); ok && e.shapeKnown {
		return e.singleCompletion, true
	}
	return false, false
}

// podExitedZeroBeforeDeletion reports whether Succeeded Pod p's container containerName
// terminated with exit code 0 strictly before anyone requested the Pod's deletion
// (deletionTimestamp minus deletionGracePeriodSeconds). A container that exited 0 only after
// the deletion request (for example, on SIGTERM during a Kueue or MultiKueue eviction) is
// not evidence that the workload completed. metav1.Time has one-second granularity, so an
// exit in the same second as the request does not count either.
func podExitedZeroBeforeDeletion(p *corev1.Pod, containerName string) bool {
	if p == nil || p.Status.Phase != corev1.PodSucceeded || strings.TrimSpace(containerName) == "" {
		return false
	}
	var term *corev1.ContainerStateTerminated
	for i := range p.Status.ContainerStatuses {
		if p.Status.ContainerStatuses[i].Name == containerName {
			term = p.Status.ContainerStatuses[i].State.Terminated
			break
		}
	}
	if term == nil || term.ExitCode != 0 {
		return false
	}
	if p.DeletionTimestamp == nil {
		return true
	}
	if term.FinishedAt.IsZero() {
		return false
	}
	requested := p.DeletionTimestamp.Time
	if p.DeletionGracePeriodSeconds != nil {
		requested = requested.Add(-time.Duration(*p.DeletionGracePeriodSeconds) * time.Second)
	}
	return term.FinishedAt.Time.Before(requested)
}

func kindPodSucceededCleanly(p *corev1.Pod) bool {
	if p == nil || p.Status.Phase != corev1.PodSucceeded {
		return false
	}
	if p.Annotations[workload.AnnotationBypassed] == "true" ||
		p.Annotations[workload.AnnotationDisownedOnPreemption] == "true" ||
		p.Annotations[workload.AnnotationDisownedReason] != "" {
		return false
	}
	container := ""
	if len(p.Spec.Containers) > 0 {
		container = p.Spec.Containers[0].Name
	} else if len(p.Status.ContainerStatuses) > 0 {
		container = p.Status.ContainerStatuses[0].Name
	}
	if p.DeletionTimestamp != nil || len(p.Status.ContainerStatuses) > 0 {
		return podExitedZeroBeforeDeletion(p, container)
	}
	return true
}

func isInjectedHibernautPod(p *corev1.Pod) bool {
	return p != nil && p.Annotations != nil && p.Annotations["hibernaut.gke.io/injected"] == "true"
}

func isNonControllerKueueWorkloadOwnerRef(ref metav1.OwnerReference) bool {
	if ref.Controller != nil && *ref.Controller {
		return false
	}
	apiVer := strings.TrimSpace(ref.APIVersion)
	return ref.Kind == "Workload" && (apiVer == "kueue.x-k8s.io" || strings.HasPrefix(apiVer, "kueue.x-k8s.io/"))
}

func kindPodEffectiveOwnerRef(p *corev1.Pod) *metav1.OwnerReference {
	if p == nil {
		return nil
	}
	if ctrlRef := metav1.GetControllerOfNoCopy(p); ctrlRef != nil {
		if ctrlRef.UID != "" && ctrlRef.UID != p.UID {
			return ctrlRef
		}
		return nil
	}
	for i := range p.OwnerReferences {
		ref := &p.OwnerReferences[i]
		if isNonControllerKueueWorkloadOwnerRef(*ref) {
			continue
		}
		if ref.UID != "" && ref.UID != p.UID {
			return ref
		}
	}
	return nil
}

func kindPodEffectiveOwnerUID(p *corev1.Pod) types.UID {
	if ref := kindPodEffectiveOwnerRef(p); ref != nil {
		return ref.UID
	}
	return ""
}

func kindPodMatchesActiveSMBinding(p *corev1.Pod, sm *unstructured.Unstructured) bool {
	if p == nil || sm == nil {
		return false
	}
	activePodUID, _, _ := unstructured.NestedString(sm.Object, "status", "activePodUID")
	activePodUID = strings.TrimSpace(activePodUID)
	if activePodUID != "" && p.UID != "" {
		return string(p.UID) == activePodUID
	}
	activePod, _, _ := unstructured.NestedString(sm.Object, "status", "activePod")
	activePod = strings.TrimSpace(activePod)
	if activePod != "" {
		return p.Name != "" && p.Name == activePod
	}
	// When both status.activePod and status.activePodUID are unset (for example a fast-exiting
	// KindPod created across a second boundary before status was stamped), allow matching
	// spec.workloadName with matching ownerUID within a tight second-boundary skew window.
	specName, _, _ := unstructured.NestedString(sm.Object, "spec", "workloadName")
	specName = strings.TrimSpace(specName)
	if specName == "" || p.Name == "" || p.Name != specName {
		return false
	}
	if existingOwnerUID := strings.TrimSpace(sm.GetAnnotations()[annOwnerUID]); existingOwnerUID != "" {
		if string(kindPodEffectiveOwnerUID(p)) != existingOwnerUID {
			return false
		}
	}
	crCreated := sm.GetCreationTimestamp()
	if !crCreated.IsZero() && !p.CreationTimestamp.IsZero() && p.CreationTimestamp.Before(&crCreated) {
		if crCreated.Time.Sub(p.CreationTimestamp.Time) > 10*time.Second {
			return false
		}
	}
	return true
}

func kindPodFinishedOrCreatedTime(p *corev1.Pod, preferredContainer string) time.Time {
	if p == nil {
		return time.Time{}
	}
	container := strings.TrimSpace(preferredContainer)
	if container == "" && len(p.Spec.Containers) > 0 {
		container = strings.TrimSpace(p.Spec.Containers[0].Name)
	}
	for i := range p.Status.ContainerStatuses {
		cs := &p.Status.ContainerStatuses[i]
		if container == "" || cs.Name == container {
			if cs.State.Terminated != nil && !cs.State.Terminated.FinishedAt.IsZero() {
				return cs.State.Terminated.FinishedAt.Time
			}
			break
		}
	}
	return p.CreationTimestamp.Time
}

func parseRFC3339StatusTime(raw string) (time.Time, bool) {
	raw = strings.TrimSpace(raw)
	if raw == "" {
		return time.Time{}, false
	}
	if ts, err := time.Parse(time.RFC3339Nano, raw); err == nil {
		return ts, true
	}
	if ts, err := time.Parse(time.RFC3339, raw); err == nil {
		return ts, true
	}
	return time.Time{}, false
}

func smActiveStateNewerThan(sm *unstructured.Unstructured, refTime time.Time, samePodUIDRunningOrResumed bool) bool {
	if sm == nil || refTime.IsZero() {
		return false
	}
	lastSnap, _, _ := unstructured.NestedString(sm.Object, "status", "lastSnapshotID")
	inProgSnap, _, _ := unstructured.NestedString(sm.Object, "status", "inProgressSnapshotID")
	kueueEvicted, _, _ := unstructured.NestedBool(sm.Object, "status", "kueueEvicted")
	phase, _, _ := unstructured.NestedString(sm.Object, "status", "phase")
	phase = strings.TrimSpace(phase)
	holdsActiveState := strings.TrimSpace(lastSnap) != "" ||
		strings.TrimSpace(inProgSnap) != "" ||
		kueueEvicted ||
		phase == "Suspended" ||
		phase == "Migrating"
	if !holdsActiveState {
		return false
	}
	refSec := refTime.Truncate(time.Second)
	if raw, _, _ := unstructured.NestedString(sm.Object, "status", "lastSnapshotCreatedAt"); raw != "" {
		if ts, ok := parseRFC3339StatusTime(raw); ok && ts.Truncate(time.Second).After(refSec) {
			return true
		}
	}
	skipTransitionSkew := samePodUIDRunningOrResumed &&
		strings.TrimSpace(inProgSnap) == "" &&
		!kueueEvicted &&
		phase != "Suspended" &&
		phase != "Migrating"
	if !skipTransitionSkew {
		if raw, _, _ := unstructured.NestedString(sm.Object, "status", "lastTransitionTime"); raw != "" {
			if ts, ok := parseRFC3339StatusTime(raw); ok && ts.Truncate(time.Second).After(refSec) {
				return true
			}
		}
	}
	return false
}

func (c *Controller) kindPodSucceededCompletesExistingSM(ctx context.Context, p *corev1.Pod, existingSM *unstructured.Unstructured, checkKueueWorkload bool) bool {
	if p == nil {
		return false
	}
	if existingSM == nil {
		return true
	}
	activePod, _, _ := unstructured.NestedString(existingSM.Object, "status", "activePod")
	activePod = strings.TrimSpace(activePod)
	if activePod != "" && activePod != p.Name {
		return false
	}
	activePodUID, _, _ := unstructured.NestedString(existingSM.Object, "status", "activePodUID")
	activePodUID = strings.TrimSpace(activePodUID)
	if activePodUID != "" && p.UID != "" && string(p.UID) != activePodUID {
		return false
	}
	sameUID := activePodUID != "" && p.UID != "" && string(p.UID) == activePodUID
	statusContainer, _, _ := unstructured.NestedString(existingSM.Object, "status", "containerName")
	podRefTime := kindPodFinishedOrCreatedTime(p, statusContainer)
	if smActiveStateNewerThan(existingSM, podRefTime, sameUID) {
		return false
	}
	if checkKueueWorkload && c.hasUnfinishedKueueWorkloadForHibernaut(ctx, existingSM) {
		return false
	}
	return true
}

// succeededPodForMigration returns the name of a Pod of Hibernaut sm whose success proves
// that its workload (parent kind and name, controller owner UID ownerUID) completed, or "".
// A Succeeded Pod is completion evidence only when all of these
// hold, so a genuine eviction is never turned into a completion:
//   - The workload is single-completion: a standalone workload-key Pod (KindPod), or a
//     batch/v1 Job whose spec.completions is unset or 1, read from the cached Job or its
//     remembered delete tombstone. JobSet, PyTorchJob, Jobs with completions > 1, and Jobs
//     of unknown shape rely on the UID-scoped parent signals only.
//   - The Pod belongs to the current incarnation: it was created no earlier than the
//     Hibernaut, it is controlled by the Job with UID ownerUID (KindJob) or by no controller
//     (KindPod), and it matches status.activePod when recorded.
//   - The Pod was never disowned.
//   - Its main container (status.containerName, else the first container) terminated with
//     exit code 0 strictly before the Pod's deletion was requested.
func (c *Controller) succeededPodForMigration(ctx context.Context, sm *unstructured.Unstructured, kind, name string, ownerUID types.UID) string {
	if c == nil || sm == nil {
		return ""
	}
	ns := sm.GetNamespace()
	switch kind {
	case workload.KindPod:
	case workload.KindJob:
		if single, known := c.parentJobSingleCompletion(ns, name, ownerUID); !known || !single {
			return ""
		}
	default:
		return ""
	}
	crCreated := sm.GetCreationTimestamp()
	if crCreated.IsZero() {
		return ""
	}
	activePod, _, _ := unstructured.NestedString(sm.Object, "status", "activePod")
	statusContainer, _, _ := unstructured.NestedString(sm.Object, "status", "containerName")
	activePod, statusContainer = strings.TrimSpace(activePod), strings.TrimSpace(statusContainer)
	pods, err := c.listPodsForMigrationReadOnly(ctx, ns, sm.GetName())
	if err != nil {
		return ""
	}
	for _, p := range pods {
		if p == nil || p.CreationTimestamp.IsZero() {
			continue
		}
		if p.CreationTimestamp.Before(&crCreated) && !(kind == workload.KindPod && kindPodMatchesActiveSMBinding(p, sm)) {
			continue
		}
		if p.Annotations[workload.AnnotationDisownedOnPreemption] == "true" || p.Annotations[workload.AnnotationDisownedReason] != "" {
			continue
		}
		if activePod != "" && p.Name != activePod {
			continue
		}
		if kind == workload.KindPod {
			if !isInjectedHibernautPod(p) {
				continue
			}
			if t, ok := workload.ResolvePodTarget(p); ok {
				if t.WorkloadKind != workload.KindPod || t.HibernautName != sm.GetName() {
					continue
				}
			} else if !podMatchesMigration(p, sm.GetName()) {
				continue
			}
		}
		ref := metav1.GetControllerOfNoCopy(p)
		if kind == workload.KindJob && (ref == nil || ref.Kind != workload.KindJob || ref.UID != ownerUID) {
			continue
		}
		if kind == workload.KindPod {
			if ref != nil {
				switch ref.Kind {
				case workload.KindJob, workload.KindJobSet, workload.KindPyTorchJob, workload.KindStatefulSet,
					"ReplicaSet", "Deployment", "DaemonSet", "ReplicationController":
					continue
				}
			}
			effOwnerUID := kindPodEffectiveOwnerUID(p)
			if ownerUID != "" && effOwnerUID != ownerUID {
				continue
			}
			if !c.kindPodSucceededCompletesExistingSM(ctx, p, sm, true) {
				continue
			}
		}
		container := statusContainer
		if container == "" && len(p.Spec.Containers) > 0 {
			container = p.Spec.Containers[0].Name
		}
		if !podExitedZeroBeforeDeletion(p, container) {
			continue
		}
		return p.Name
	}
	return ""
}

// hibernautWorkloadCompleted reports whether the workload behind Hibernaut sm completed
// successfully, and why, using every signal that survives the parent workload's deletion:
// Hibernaut status (phase Completed or gcCleanedUp), completions of the same parent UID
// remembered from reconcile observations and parent informer delete tombstones, the same
// parent UID still cached in the informer, and the restricted Succeeded-Pod signal of
// succeededPodForMigration.
func (c *Controller) hibernautWorkloadCompleted(ctx context.Context, sm *unstructured.Unstructured) (bool, string) {
	if c == nil || sm == nil {
		return false, ""
	}
	if phase, _, _ := unstructured.NestedString(sm.Object, "status", "phase"); phase == "Completed" {
		return true, "status.phase=Completed"
	}
	if cleaned, _, _ := unstructured.NestedBool(sm.Object, "status", "gcCleanedUp"); cleaned {
		return true, "status.gcCleanedUp=true"
	}
	ns := sm.GetNamespace()
	kind, name, ownerUID := hibernautParentWorkload(sm)
	if kind == workload.KindPod && c.completedKindPodRememberedForSM(ctx, sm, ownerUID) {
		return true, fmt.Sprintf("completion of Pod migration %s/%s was observed before its deletion", ns, sm.GetName())
	}
	if kind != "" && name != "" {
		if c.completedWorkloadRemembered(kind, ns, name, ownerUID) {
			return true, fmt.Sprintf("completion of %s %s/%s was observed before its deletion", kind, ns, name)
		}
		if c.cachedParentWorkloadCompleted(kind, ns, name, ownerUID) {
			return true, fmt.Sprintf("cached %s %s/%s finished successfully", kind, ns, name)
		}
	}
	if podName := c.succeededPodForMigration(ctx, sm, kind, name, ownerUID); podName != "" {
		return true, fmt.Sprintf("Pod %s/%s of the single-completion workload exited 0 before its deletion was requested", ns, podName)
	}
	return false, ""
}

func (c *Controller) parentWorkloadMetadataForHibernaut(ctx context.Context, sm *unstructured.Unstructured) (map[string]string, map[string]string, bool) {
	if c == nil || sm == nil {
		return nil, nil, false
	}
	ns := strings.TrimSpace(sm.GetNamespace())
	kind, name, ownerUID := hibernautParentWorkload(sm)
	if ns == "" || kind == "" || name == "" {
		return nil, nil, false
	}
	switch kind {
	case workload.KindJob:
		job := c.getCachedJobReadOnly(ns, name)
		if job != nil && ownerUID != "" && job.UID != ownerUID {
			job = nil
		}
		if job == nil && c.clientset != nil {
			if fetched, err := c.clientset.BatchV1().Jobs(ns).Get(ctx, name, metav1.GetOptions{}); err == nil && fetched != nil && (ownerUID == "" || fetched.UID == ownerUID) {
				job = fetched
			}
		}
		if job != nil {
			return mergeStringMaps(job.Labels, job.Spec.Template.Labels), mergeStringMaps(job.Annotations, job.Spec.Template.Annotations), true
		}
	case workload.KindJobSet:
		js := c.getCachedJobSetReadOnly(ns, name)
		if js != nil && ownerUID != "" && js.GetUID() != ownerUID {
			js = nil
		}
		if js == nil && c.dynClient != nil {
			if fetched, err := c.dynClient.Resource(jobSetGVR).Namespace(ns).Get(ctx, name, metav1.GetOptions{}); err == nil && fetched != nil && (ownerUID == "" || fetched.GetUID() == ownerUID) {
				js = fetched
			}
		}
		if js != nil {
			return js.GetLabels(), js.GetAnnotations(), true
		}
	case workload.KindPyTorchJob:
		ptj := c.getCachedPyTorchJobReadOnly(ns, name)
		if ptj != nil && ownerUID != "" && ptj.GetUID() != ownerUID {
			ptj = nil
		}
		if ptj == nil && c.dynClient != nil {
			if fetched, err := c.dynClient.Resource(pyTorchJobGVR).Namespace(ns).Get(ctx, name, metav1.GetOptions{}); err == nil && fetched != nil && (ownerUID == "" || fetched.GetUID() == ownerUID) {
				ptj = fetched
			}
		}
		if ptj != nil {
			return ptj.GetLabels(), ptj.GetAnnotations(), true
		}
	case workload.KindStatefulSet:
		sts := c.getCachedStatefulSetReadOnly(ns, name)
		if sts != nil && ownerUID != "" && sts.UID != ownerUID {
			sts = nil
		}
		if sts == nil && c.clientset != nil {
			if fetched, err := c.clientset.AppsV1().StatefulSets(ns).Get(ctx, name, metav1.GetOptions{}); err == nil && fetched != nil && (ownerUID == "" || fetched.UID == ownerUID) {
				sts = fetched
			}
		}
		if sts != nil {
			return mergeStringMaps(sts.Labels, sts.Spec.Template.Labels), mergeStringMaps(sts.Annotations, sts.Spec.Template.Annotations), true
		}
	}
	return nil, nil, false
}

// shouldPreserveSnapshotsOnDelete evaluates hibernautWorkloadCompleted BEFORE
// workload.ShouldPreserveSnapshotOnDelete: a completed run is never preserved for MultiKueue
// continuation and never retained under failed-snapshot post-mortem TTL, even on a retried GC
// pass after status.phase=Completed was persisted. completedReason is
// non-empty whenever the workload completed. Delete-time retention trusts only controller-owned
// spec/status fields and live verified parent workload metadata, never user-writable Hibernaut
// CR annotations or labels.
func (c *Controller) shouldPreserveSnapshotsOnDelete(ctx context.Context, sm *unstructured.Unstructured) (preserve bool, completedReason string) {
	if done, why := c.hibernautWorkloadCompleted(ctx, sm); done {
		return false, why
	}
	if sm == nil {
		return false, ""
	}
	if sm.GetAnnotations()[workload.AnnotationPurgeOnDelete] == "true" || sm.GetLabels()[workload.AnnotationPurgeOnDelete] == "true" {
		return false, ""
	}
	lastSnap, _, _ := unstructured.NestedString(sm.Object, "status", "lastSnapshotID")
	if strings.TrimSpace(lastSnap) == "" {
		return false, ""
	}
	wlKind, _, _ := unstructured.NestedString(sm.Object, "spec", "workloadKind")
	hasExternalFinalizersOnly := len(sm.GetFinalizers()) > 0 && !slices.Contains(sm.GetFinalizers(), gcFinalizer)
	if (strings.TrimSpace(wlKind) == workload.KindPod || (strings.TrimSpace(wlKind) == "" && len(sm.GetOwnerReferences()) == 0)) &&
		len(sm.GetOwnerReferences()) == 0 && sm.GetDeletionTimestamp() != nil && !hasExternalFinalizersOnly {
		return false, ""
	}
	if workload.ShouldPreserveSnapshotOnDelete(sm) {
		return true, ""
	}
	if parentLabels, parentAnns, ok := c.parentWorkloadMetadataForHibernaut(ctx, sm); ok {
		if parentAnns[workload.AnnotationPurgeOnDelete] == "true" || parentLabels[workload.AnnotationPurgeOnDelete] == "true" {
			return false, ""
		}
		if hasCrossClusterMetadata(parentLabels, parentAnns) {
			return true, ""
		}
		phase, _, _ := unstructured.NestedString(sm.Object, "status", "phase")
		kueueEvicted, _, _ := unstructured.NestedBool(sm.Object, "status", "kueueEvicted")
		if strings.TrimSpace(parentLabels[workload.LabelKueuePrebuiltWorkload]) != "" {
			if kueueEvicted || phase == "Suspended" || phase == "Migrating" || phase == "Snapshotting" || phase == "Resumed" {
				return true, ""
			}
		}
	}
	return false, ""
}

// updateCompletedHibernautStatus merges updates into the status of Hibernaut live and persists
// them, re-reading the live object on conflicts (for example, when the garbage collector marks
// the Hibernaut for deletion right after its parent completed and was deleted) so the
// completed-workload GC markers are not silently lost. It returns the
// persisted Hibernaut, or nil without an error when the Hibernaut is gone or was replaced by
// another incarnation.
func (c *Controller) updateCompletedHibernautStatus(ctx context.Context, live *unstructured.Unstructured, updates map[string]interface{}) (*unstructured.Unstructured, error) {
	if c == nil || c.dynClient == nil || live == nil {
		return nil, nil
	}
	ns, name, uid := live.GetNamespace(), live.GetName(), live.GetUID()
	cur := live
	var lastErr error
	for attempt := 0; attempt < 3; attempt++ {
		if attempt > 0 {
			latest, err := c.dynClient.Resource(hibernautGVR).Namespace(ns).Get(ctx, name, metav1.GetOptions{})
			if err != nil {
				if apierrors.IsNotFound(err) {
					return nil, nil
				}
				return nil, err
			}
			if uid != "" && latest.GetUID() != "" && latest.GetUID() != uid {
				return nil, nil
			}
			cur = latest
		}
		obj := cur.DeepCopy()
		status, _, _ := unstructured.NestedMap(obj.Object, "status")
		if status == nil {
			status = map[string]interface{}{}
		}
		for k, v := range updates {
			if v == nil {
				delete(status, k)
			} else {
				status[k] = v
			}
		}
		_ = unstructured.SetNestedMap(obj.Object, status, "status")
		updated, err := c.dynClient.Resource(hibernautGVR).Namespace(ns).UpdateStatus(ctx, obj, metav1.UpdateOptions{})
		if err == nil {
			c.detectAndWarnStaleCRDSchema(ctx, ns, name, status, updated)
			return updated, nil
		}
		if apierrors.IsNotFound(err) {
			return nil, nil
		}
		if !apierrors.IsConflict(err) {
			return nil, err
		}
		lastErr = err
	}
	return nil, lastErr
}

func (c *Controller) reconcileWorkloads(ctx context.Context) {
	c.uncordonRecoveredNodes(ctx)
	desired, complete, err := c.collectDesiredMigrations(ctx)
	if err != nil || !complete {
		if err != nil {
			c.log.Error(err, "Skipping workload reconciliation and GC due to incomplete cluster resource listing")
		}
		c.releaseExpiredLocalQueueStockoutHolds(ctx)
		return
	}

	activeMigrations := make(map[string]bool, len(desired))
	nsMigrationPods := make(map[string][]*corev1.Pod)
	hydrationBudget := c.effectiveReconcileHydrationPassBudget()
	var passHydrationSpent time.Duration
	desiredKeys := make([]string, 0, len(desired))
	for k := range desired {
		desiredKeys = append(desiredKeys, k)
	}
	slices.Sort(desiredKeys)
	for _, key := range desiredKeys {
		dm := desired[key]
		if ctx.Err() != nil {
			return
		}
		activeMigrations[key] = true
		if dm.Completed {
			// Remember the observed completion before anything else so Hibernaut
			// GC never preserves this run for MultiKueue continuation once the parent is deleted.
			if dm.WorkloadKind == workload.KindPod {
				ownerUID := dm.OwnerUID
				if ownerUID == dm.ActivePodUID {
					ownerUID = ""
				}
				podTS := dm.PodCreatedAt
				if podTS.IsZero() {
					podTS = c.now()
				}
				if existingSM, gErr := c.getHibernautReadOnly(ctx, dm.Namespace, dm.Name); gErr == nil && existingSM != nil {
					if crCreated := existingSM.GetCreationTimestamp(); !crCreated.IsZero() {
						minTS := crCreated.Time.Truncate(time.Second)
						if podTS.Before(minTS) {
							podTS = minTS
						}
					}
				}
				c.rememberKindPodCompletion(dm.Namespace, dm.Name, ownerUID, podTS)
			} else {
				c.rememberCompletedWorkload(dm.WorkloadKind, dm.Namespace, dm.WorkloadName, dm.OwnerUID)
			}
		} else if dm.WorkloadKind == workload.KindPod {
			ownerUID := dm.OwnerUID
			if ownerUID == dm.ActivePodUID {
				ownerUID = ""
			}
			c.forgetKindPodCompletion(dm.Namespace, dm.Name, ownerUID)
		}
		sm, err := c.ensureOrCreateHibernautWithPassBudget(ctx, dm, hydrationBudget, &passHydrationSpent)
		if err != nil || sm == nil {
			continue
		}
		if sm.GetDeletionTimestamp() != nil {
			continue
		}
		if !dm.Completed && dm.WorkloadKind == workload.KindPod {
			smPhaseNow, _, _ := unstructured.NestedString(sm.Object, "status", "phase")
			smCleanedNow, _, _ := unstructured.NestedBool(sm.Object, "status", "gcCleanedUp")
			if smPhaseNow == "Completed" || smCleanedNow {
				// Step 1: If Run 1 storage/WorkloadState GC has not completed yet, execute it FIRST
				// and fail closed (do not reset out of Completed) if GC fails.
				if !smCleanedNow {
					if gcs := c.currentGCSClient(); gcs != nil {
						gcLogicalKey, validKey := validatedCRLogicalKey(sm, dm.LogicalKey)
						if _, _, gcErr := c.garbageCollectHibernautStorage(ctx, gcs, sm.DeepCopy(), gcLogicalKey, validKey); gcErr != nil {
							if c.allowRateLimitedWarning("completed-reset-gc:"+dm.Namespace+"/"+dm.Name, time.Minute) {
								c.log.Error(gcErr, "Refusing to reset Completed KindPod Hibernaut for new run until prior storage/WorkloadState GC succeeds",
									"hibernaut", dm.Name, "namespace", dm.Namespace, "logicalKey", gcLogicalKey)
							}
							continue
						}
						c.clearFailedSnapshotProtectionForHibernaut(sm)
						c.clearGCRetryBackoff(gcRetryKey(sm))
					}
				}

				// Step 2: Clear Run 1 completion tombstones for BOTH old and new owner UIDs.
				if existingOwnerAnn := strings.TrimSpace(sm.GetAnnotations()[annOwnerUID]); existingOwnerAnn != "" {
					c.forgetKindPodCompletion(dm.Namespace, dm.Name, types.UID(existingOwnerAnn))
				}
				if _, _, prevOwnerUID := hibernautParentWorkload(sm); prevOwnerUID != "" {
					c.forgetKindPodCompletion(dm.Namespace, dm.Name, prevOwnerUID)
				}
				c.forgetKindPodCompletion(dm.Namespace, dm.Name, "")
				if dm.OwnerUID != "" && dm.OwnerUID != dm.ActivePodUID {
					c.forgetKindPodCompletion(dm.Namespace, dm.Name, dm.OwnerUID)
				}

				// Step 3: Check whether CRD-immutable spec fields or ownership changed for Run 2.
				// Because deploy/charts/gke-hibernaut/crds/hibernauts.yaml enforces CEL immutability
				// on spec.workloadKind, spec.workloadName, spec.jobName, spec.logicalKey, spec.storagePVC,
				// spec.specFingerprint (once set), spec.prebuiltWorkloadName (once set), and
				// spec.explicitWorkloadKey (once set), delete (preserving any external finalizers)
				// and recreate the CR cleanly when immutable fields or ownerReferences differ;
				// otherwise clean Run 1 metadata atomically BEFORE resetting status in place.
				curWLKind, _, _ := unstructured.NestedString(sm.Object, "spec", "workloadKind")
				curWLName, _, _ := unstructured.NestedString(sm.Object, "spec", "workloadName")
				curJobName, _, _ := unstructured.NestedString(sm.Object, "spec", "jobName")
				curFP, _, _ := unstructured.NestedString(sm.Object, "spec", "specFingerprint")
				curPrebuilt, _, _ := unstructured.NestedString(sm.Object, "spec", "prebuiltWorkloadName")
				curLogicalKey, _, _ := unstructured.NestedString(sm.Object, "spec", "logicalKey")
				curStoragePVC, _, _ := unstructured.NestedString(sm.Object, "spec", "storagePVC")
				curExplicit, hasCurExplicit, _ := unstructured.NestedBool(sm.Object, "spec", "explicitWorkloadKey")
				immutableSpecChanged := (curWLKind != "" && curWLKind != dm.WorkloadKind) ||
					len(sm.GetOwnerReferences()) > 0 ||
					(dm.WorkloadName != "" && curWLName != dm.WorkloadName) ||
					(dm.WorkloadName != "" && curJobName != dm.WorkloadName) ||
					(curFP != "" && curFP != dm.SpecFingerprint) ||
					(curPrebuilt != "" && curPrebuilt != dm.PrebuiltWorkloadName) ||
					(hasCurExplicit && curExplicit != dm.ExplicitWorkloadKey) ||
					(curLogicalKey != "" && dm.LogicalKey != "" && curLogicalKey != dm.LogicalKey) ||
					(curStoragePVC != "" && c.storageURI != "" && curStoragePVC != c.storageURI)
				if immutableSpecChanged {
					curSM := sm
					var finErr error
					var remainingFinals []string
					for fAttempt := 0; fAttempt < 3; fAttempt++ {
						remaining, hadGC := removeGCFinalizerOnly(curSM.GetFinalizers())
						remainingFinals = remaining
						if !hadGC {
							finErr = nil
							break
						}
						cleanCopy := curSM.DeepCopy()
						cleanCopy.SetFinalizers(remaining)
						updatedFin, uErr := c.dynClient.Resource(hibernautGVR).Namespace(dm.Namespace).Update(ctx, cleanCopy, metav1.UpdateOptions{})
						if uErr == nil {
							curSM = updatedFin
							finErr = nil
							break
						}
						if apierrors.IsNotFound(uErr) {
							curSM = nil
							remainingFinals = nil
							finErr = nil
							break
						}
						if apierrors.IsConflict(uErr) {
							latest, gErr := c.dynClient.Resource(hibernautGVR).Namespace(dm.Namespace).Get(ctx, dm.Name, metav1.GetOptions{})
							if gErr == nil && latest != nil && (sm.GetUID() == "" || latest.GetUID() == sm.GetUID()) {
								curSM = latest
								finErr = uErr
								continue
							}
						}
						finErr = uErr
						break
					}
					if finErr != nil {
						continue
					}
					// Request Delete even when external finalizers remain so real kube-apiserver
					// sets metadata.deletionTimestamp and wakes external finalizer controllers
					// instead of deadlocking forever; defer CR recreation until they finish.
					if curSM != nil && curSM.GetDeletionTimestamp() == nil {
						delOpts := metav1.DeleteOptions{}
						if smUID := curSM.GetUID(); smUID != "" {
							delOpts.Preconditions = &metav1.Preconditions{UID: &smUID}
						}
						if dErr := c.dynClient.Resource(hibernautGVR).Namespace(dm.Namespace).Delete(ctx, dm.Name, delOpts); dErr != nil && !apierrors.IsNotFound(dErr) {
							continue
						}
					}
					if len(remainingFinals) > 0 {
						if c.allowRateLimitedWarning("completed-reset-ext-fin:"+dm.Namespace+"/"+dm.Name, time.Minute) {
							c.log.Info("Requested deletion of Completed KindPod CR and deferring recreation until external finalizers complete",
								"hibernaut", dm.Name, "namespace", dm.Namespace, "finalizers", remainingFinals)
						}
						continue
					}
					c.pruneRateLimitedWarningsForHibernaut(dm.Namespace, dm.Name)
					recreatedSM, rErr := c.createHibernautWithClientAndTimeout(ctx, c.dynClient, dm, nil, 0, true, true)
					if rErr != nil || recreatedSM == nil {
						continue
					}
					sm = recreatedSM
				} else {
					// Clean Run 1 metadata/labels/annotations/spec via conflict-retried Update
					// BEFORE transitioning status out of Completed, failing closed if metadata
					// cleanup fails so Run 2 never runs with stale Run 1 GC/Kueue/owner state.
					wantOwnerUIDAnn := ""
					if dm.OwnerUID != "" && dm.OwnerUID != dm.ActivePodUID {
						wantOwnerUIDAnn = string(dm.OwnerUID)
					}
					curSM := sm
					var metaCleanErr error
					for mAttempt := 0; mAttempt < 3; mAttempt++ {
						if curSM == nil || curSM.GetDeletionTimestamp() != nil {
							metaCleanErr = fmt.Errorf("completed KindPod CR %s/%s is missing or deleting during metadata reset", dm.Namespace, dm.Name)
							break
						}
						smCopy := curSM.DeepCopy()
						changed := false
						if !slices.Contains(smCopy.GetFinalizers(), gcFinalizer) {
							smCopy.SetFinalizers(append(smCopy.GetFinalizers(), gcFinalizer))
							changed = true
						}
						normFB := workload.NormalizeFallbackPolicy(dm.FallbackPolicy)
						if dm.FallbackPolicy != "" {
							curFB, _, _ := unstructured.NestedString(smCopy.Object, "spec", "fallbackPolicy")
							if workload.NormalizeFallbackPolicy(curFB) != normFB {
								_ = unstructured.SetNestedField(smCopy.Object, normFB, "spec", "fallbackPolicy")
								changed = true
							}
						}
						if dm.PrebuiltWorkloadName != "" {
							curPB, _, _ := unstructured.NestedString(smCopy.Object, "spec", "prebuiltWorkloadName")
							if strings.TrimSpace(curPB) == "" {
								_ = unstructured.SetNestedField(smCopy.Object, dm.PrebuiltWorkloadName, "spec", "prebuiltWorkloadName")
								changed = true
							}
						}
						if _, hasExp, _ := unstructured.NestedBool(smCopy.Object, "spec", "explicitWorkloadKey"); !hasExp {
							_ = unstructured.SetNestedField(smCopy.Object, dm.ExplicitWorkloadKey, "spec", "explicitWorkloadKey")
							changed = true
						}
						if dm.SpecFingerprint != "" {
							curSpecFP, _, _ := unstructured.NestedString(smCopy.Object, "spec", "specFingerprint")
							if strings.TrimSpace(curSpecFP) == "" {
								_ = unstructured.SetNestedField(smCopy.Object, dm.SpecFingerprint, "spec", "specFingerprint")
								changed = true
							}
						}

						curLbls := smCopy.GetLabels()
						newLbls := make(map[string]string, len(curLbls)+len(dm.Labels))
						for k, v := range curLbls {
							if strings.HasPrefix(k, "hibernaut.gke.io/") || strings.HasPrefix(k, "kueue.x-k8s.io/") {
								if _, keep := dm.Labels[k]; !keep {
									continue
								}
							}
							newLbls[k] = v
						}
						for k, v := range dm.Labels {
							newLbls[k] = v
						}
						if !maps.Equal(curLbls, newLbls) {
							if len(newLbls) == 0 {
								smCopy.SetLabels(nil)
							} else {
								smCopy.SetLabels(newLbls)
							}
							changed = true
						}

						curAnns := smCopy.GetAnnotations()
						newAnns := make(map[string]string, len(curAnns)+len(dm.Annotations)+2)
						for k, v := range curAnns {
							if strings.HasPrefix(k, "hibernaut.gke.io/") || strings.HasPrefix(k, "kueue.x-k8s.io/") {
								if _, keep := dm.Annotations[k]; !keep {
									continue
								}
							}
							newAnns[k] = v
						}
						for k, v := range dm.Annotations {
							newAnns[k] = v
						}
						delete(newAnns, annAuthorizedGC)
						delete(newAnns, annRecordedGCSnapshots)
						delete(newAnns, annExpiredSnapshotID)
						if wantOwnerUIDAnn != "" {
							newAnns[annOwnerUID] = wantOwnerUIDAnn
						} else {
							delete(newAnns, annOwnerUID)
						}
						if dm.KueueEvicted {
							newAnns[workload.AnnotationKueuePreempted] = "true"
						} else if !dm.Suspended {
							delete(newAnns, workload.AnnotationKueuePreempted)
						}
						if !maps.Equal(curAnns, newAnns) {
							if len(newAnns) == 0 {
								smCopy.SetAnnotations(nil)
							} else {
								smCopy.SetAnnotations(newAnns)
							}
							changed = true
						}

						if !changed {
							metaCleanErr = nil
							break
						}
						updatedMeta, uErr := c.dynClient.Resource(hibernautGVR).Namespace(dm.Namespace).Update(ctx, smCopy, metav1.UpdateOptions{})
						if uErr == nil {
							curSM = updatedMeta
							metaCleanErr = nil
							break
						}
						if apierrors.IsConflict(uErr) {
							latest, gErr := c.dynClient.Resource(hibernautGVR).Namespace(dm.Namespace).Get(ctx, dm.Name, metav1.GetOptions{})
							if gErr == nil && latest != nil && (sm.GetUID() == "" || latest.GetUID() == sm.GetUID()) && latest.GetDeletionTimestamp() == nil {
								latestPhase, _, _ := unstructured.NestedString(latest.Object, "status", "phase")
								latestCleaned, _, _ := unstructured.NestedBool(latest.Object, "status", "gcCleanedUp")
								if (latestPhase == "Completed" || latestCleaned) && len(latest.GetOwnerReferences()) == 0 {
									curSM = latest
									metaCleanErr = uErr
									continue
								}
							}
						}
						metaCleanErr = uErr
						break
					}
					if metaCleanErr != nil || curSM == nil {
						if c.allowRateLimitedWarning("completed-reset-meta:"+dm.Namespace+"/"+dm.Name, time.Minute) {
							c.log.Error(metaCleanErr, "Refusing to reset Completed KindPod Hibernaut status until Run 1 metadata cleanup succeeds",
								"hibernaut", dm.Name, "namespace", dm.Namespace)
						}
						continue
					}
					sm = curSM

					resetUpdates := map[string]interface{}{
						"phase":                     "Pending",
						"gcCleanedUp":               false,
						"kueueEvicted":              dm.KueueEvicted,
						"activePod":                 dm.ActivePodName,
						"activePodUID":              string(dm.ActivePodUID),
						"currentNode":               "",
						"targetNode":                "",
						"preemptedNode":             "",
						"failureReason":             "",
						"lastSnapshotID":            "",
						"snapshotBucket":            "",
						"lastSnapshotCreatedAt":     "",
						"previousSnapshotID":        "",
						"previousSnapshotBucket":    "",
						"previousSnapshotCreatedAt": "",
						"inProgressSnapshotID":      "",
						"inProgressSnapshotBucket":  "",
						"captureDeadline":           "",
						"restoreTargetSnapshotID":   "",
						"exhaustedSnapshotID":       "",
						"activeRestoreSnapshotID":   "",
						"activeRestoreStartedAt":    "",
						"lastRestoreFailureTime":    "",
						"lastColdRestartReason":     "",
						"lastSnapshotDuration":      "",
						"lastRestoreDuration":       "",
						"containerName":             "",
						"hydratedStateUID":          "",
						"gcFirstFailedAt":           "",
						"abandonedSnapshots":        "",
						"pendingRecreatePodUID":     "",
						"pendingRecreateReason":     "",
						"antiAffinityRelaxed":       false,
						"preemptionCount":           int64(0),
						"coldRestartCount":          int64(0),
						"postRestoreCrashCount":     int64(0),
						"restoreAttempts":           int64(0),
						"restoreInterruptions":      int64(0),
						"gcDeletedSnapshots":        int64(0),
						"gcReclaimedBytes":          int64(0),
						"failedRestoreNodes":        []interface{}{},
						"incompatibleRestoreNodes":  []interface{}{},
						"incompatibleAccelerators":  []interface{}{},
						"targetAccelerator":         nil,
						"message":                   fmt.Sprintf("Hibernaut reset for new Pod %s after prior completion", dm.WorkloadName),
						"lastTransitionTime":        c.now().UTC().Format(time.RFC3339),
					}
					if dm.KueueEvicted {
						resetUpdates["phase"] = "Suspended"
					}
					c.clearRecentAuthorizedNodesForHibernaut(dm.Namespace, dm.Name)
					updated, uErr := c.updateCompletedHibernautStatus(ctx, sm, resetUpdates)
					if uErr != nil || updated == nil {
						continue
					}
					c.clearRecentAuthorizedNodesForHibernaut(dm.Namespace, dm.Name)
					sm = updated
				}
			}
		}

		// Sync tracking labels/annotations, spec.fallbackPolicy, and finalizer onto existing Hibernaut CRs.
		// Never mutate cached objects in place: inspect read-only first and DeepCopy only when metaChanged.
		if sm.GetDeletionTimestamp() == nil {
			curInitPhase, _, _ := unstructured.NestedString(sm.Object, "status", "phase")
			needFinalizer := !slices.Contains(sm.GetFinalizers(), gcFinalizer)
			normFB := workload.NormalizeFallbackPolicy(dm.FallbackPolicy)
			needFB := false
			if dm.FallbackPolicy != "" {
				curFB, _, _ := unstructured.NestedString(sm.Object, "spec", "fallbackPolicy")
				needFB = workload.NormalizeFallbackPolicy(curFB) != normFB
			}
			needPrebuilt := false
			if dm.PrebuiltWorkloadName != "" {
				curPrebuilt, _, _ := unstructured.NestedString(sm.Object, "spec", "prebuiltWorkloadName")
				needPrebuilt = strings.TrimSpace(curPrebuilt) == ""
			}
			_, hasExplicit, _ := unstructured.NestedBool(sm.Object, "spec", "explicitWorkloadKey")
			needExplicit := !hasExplicit
			needFP := false
			if dm.SpecFingerprint != "" {
				curFP, _, _ := unstructured.NestedString(sm.Object, "spec", "specFingerprint")
				needFP = strings.TrimSpace(curFP) == ""
			}
			curLbls := sm.GetLabels()
			needLabels := false
			for k, v := range dm.Labels {
				if curLbls[k] != v {
					needLabels = true
					break
				}
			}
			curAnns := sm.GetAnnotations()
			needAnns := false
			for k, v := range dm.Annotations {
				if curAnns[k] != v {
					needAnns = true
					break
				}
			}
			wantOwnerUIDAnn := ""
			if dm.WorkloadKind == workload.KindPod && dm.OwnerUID != "" && dm.OwnerUID != dm.ActivePodUID {
				wantOwnerUIDAnn = string(dm.OwnerUID)
			}
			if dm.WorkloadKind == workload.KindPod {
				if wantOwnerUIDAnn != "" && curAnns[annOwnerUID] != wantOwnerUIDAnn {
					needAnns = true
				} else if wantOwnerUIDAnn == "" && curAnns[annOwnerUID] != "" {
					needAnns = true
				}
			}
			if dm.KueueEvicted && curInitPhase != "Failed" {
				if curAnns[workload.AnnotationKueuePreempted] != "true" {
					needAnns = true
				}
			} else if curAnns != nil && curAnns[workload.AnnotationKueuePreempted] != "" && !dm.Suspended {
				needAnns = true
			}
			metaChanged := needFinalizer || needFB || needPrebuilt || needExplicit || needFP || needLabels || needAnns
			if metaChanged {
				smCopy := sm.DeepCopy()
				if needFinalizer {
					smCopy.SetFinalizers(append(smCopy.GetFinalizers(), gcFinalizer))
				}
				if needFB {
					_ = unstructured.SetNestedField(smCopy.Object, normFB, "spec", "fallbackPolicy")
				}
				if needPrebuilt {
					_ = unstructured.SetNestedField(smCopy.Object, dm.PrebuiltWorkloadName, "spec", "prebuiltWorkloadName")
				}
				if needExplicit {
					_ = unstructured.SetNestedField(smCopy.Object, dm.ExplicitWorkloadKey, "spec", "explicitWorkloadKey")
				}
				if needFP {
					_ = unstructured.SetNestedField(smCopy.Object, dm.SpecFingerprint, "spec", "specFingerprint")
				}
				if needLabels {
					lbls := smCopy.GetLabels()
					if lbls == nil {
						lbls = make(map[string]string, len(dm.Labels))
					}
					for k, v := range dm.Labels {
						lbls[k] = v
					}
					smCopy.SetLabels(lbls)
				}
				if needAnns {
					anns := smCopy.GetAnnotations()
					if anns == nil {
						anns = make(map[string]string, len(dm.Annotations)+1)
					}
					for k, v := range dm.Annotations {
						anns[k] = v
					}
					if dm.WorkloadKind == workload.KindPod {
						if wantOwnerUIDAnn != "" {
							anns[annOwnerUID] = wantOwnerUIDAnn
						} else {
							delete(anns, annOwnerUID)
						}
					}
					if dm.KueueEvicted && curInitPhase != "Failed" {
						anns[workload.AnnotationKueuePreempted] = "true"
					} else if anns[workload.AnnotationKueuePreempted] != "" && !dm.Suspended {
						delete(anns, workload.AnnotationKueuePreempted)
					}
					if len(anns) == 0 {
						smCopy.SetAnnotations(nil)
					} else {
						smCopy.SetAnnotations(anns)
					}
				}
				if updated, uErr := c.dynClient.Resource(hibernautGVR).Namespace(dm.Namespace).Update(ctx, smCopy, metav1.UpdateOptions{}); uErr == nil {
					sm = updated
				}
			}
			curCrossCluster, _, _ := unstructured.NestedBool(sm.Object, "status", "crossCluster")
			wantCrossCluster := dm.CrossCluster || hasCrossClusterMetadata(dm.Labels, dm.Annotations)
			if curCrossCluster != wantCrossCluster {
				if updated, uErr := c.updateCompletedHibernautStatus(ctx, sm, map[string]interface{}{
					"crossCluster": wantCrossCluster,
				}); uErr == nil && updated != nil {
					sm = updated
				}
			}
		}

		if !c.stateBucketExplicit {
			if optedIn, trigger := hasCrossClusterOrStockoutOptIn(mergeStringMaps(sm.GetLabels(), dm.Labels), mergeStringMaps(sm.GetAnnotations(), dm.Annotations)); optedIn {
				c.emitCrossClusterBucketUnsetOnce(ctx, dm.Namespace+"/"+dm.Name, trigger, events.RefFromUnstructured(sm, "hibernaut.gke.io/v1alpha1", "Hibernaut"))
			}
		}

		// Section 4.3: Reflect Kueue Priority Preemption / Suspension state onto Hibernaut status.
		curKueueEvicted, _, _ := unstructured.NestedBool(sm.Object, "status", "kueueEvicted")
		curPhase, _, _ := unstructured.NestedString(sm.Object, "status", "phase")
		curInProg, _, _ := unstructured.NestedString(sm.Object, "status", "inProgressSnapshotID")
		if dm.KueueEvicted && !curKueueEvicted && curPhase != "Completed" && curPhase != "Failed" {
			smCopy := sm.DeepCopy()
			status, _, _ := unstructured.NestedMap(smCopy.Object, "status")
			if status == nil {
				status = map[string]interface{}{}
			}
			status["kueueEvicted"] = true
			if curPhase != "Snapshotting" && strings.TrimSpace(curInProg) == "" {
				status["phase"] = "Suspended"
				status["currentNode"] = ""
				status["targetNode"] = ""
			} else if strings.TrimSpace(curInProg) != "" {
				status["phase"] = "Snapshotting"
			}
			evReason := dm.EvictionReason
			if evReason == "" {
				evReason = "Suspended"
			}
			evMsg := fmt.Sprintf("Kueue preemption/suspension detected (%s); preserving GPU + CPU state for re-admission", evReason)
			status["message"] = evMsg
			status["lastTransitionTime"] = c.now().UTC().Format(time.RFC3339)
			_ = unstructured.SetNestedMap(smCopy.Object, status, "status")
			if updated, uErr := c.dynClient.Resource(hibernautGVR).Namespace(dm.Namespace).UpdateStatus(ctx, smCopy, metav1.UpdateOptions{}); uErr == nil {
				sm = updated
				c.syncWorkloadStateToGCS(ctx, sm, dm.LogicalKey)
			}
			c.emitEvent(ctx, corev1.EventTypeNormal, events.ReasonKueueSuspended, evMsg,
				events.RefFromUnstructured(sm, "hibernaut.gke.io/v1alpha1", "Hibernaut"),
				events.ObjectRef{APIVersion: dm.OwnerAPIVer, Kind: dm.WorkloadKind, Namespace: dm.Namespace, Name: dm.WorkloadName, UID: dm.OwnerUID},
			)
		} else if dm.KueueEvicted && curKueueEvicted && curPhase != "Suspended" && curPhase != "Completed" && curPhase != "Failed" && strings.TrimSpace(curInProg) == "" {
			smCopy := sm.DeepCopy()
			status, _, _ := unstructured.NestedMap(smCopy.Object, "status")
			if status == nil {
				status = map[string]interface{}{}
			}
			lastSnap, _, _ := unstructured.NestedString(smCopy.Object, "status", "lastSnapshotID")
			evReason := cmp.Or(dm.EvictionReason, "Suspended")
			evMsg := fmt.Sprintf("Kueue preemption/suspension capture settled (%s); workload suspended", evReason)
			if strings.TrimSpace(lastSnap) != "" {
				evMsg = fmt.Sprintf("Kueue preemption/suspension capture settled (%s); preserving checkpoint %s for re-admission", evReason, strings.TrimSpace(lastSnap))
			}
			status["phase"] = "Suspended"
			status["currentNode"] = ""
			status["targetNode"] = ""
			status["message"] = evMsg
			status["lastTransitionTime"] = c.now().UTC().Format(time.RFC3339)
			_ = unstructured.SetNestedMap(smCopy.Object, status, "status")
			if updated, uErr := c.dynClient.Resource(hibernautGVR).Namespace(dm.Namespace).UpdateStatus(ctx, smCopy, metav1.UpdateOptions{}); uErr == nil {
				sm = updated
				c.syncWorkloadStateToGCS(ctx, sm, dm.LogicalKey)
			}
		} else if !dm.Suspended && !dm.KueueEvicted && curKueueEvicted {
			if _, hasStatus, _ := unstructured.NestedMap(sm.Object, "status"); hasStatus {
				smCopy := sm.DeepCopy()
				status, _, _ := unstructured.NestedMap(smCopy.Object, "status")
				if status != nil {
					status["kueueEvicted"] = false
					if strings.TrimSpace(curInProg) != "" {
						status["phase"] = "Snapshotting"
						status["message"] = fmt.Sprintf("Workload re-admitted by Kueue while checkpoint %s is still capturing; streaming in parallel", strings.TrimSpace(curInProg))
					} else if curPhase == "Suspended" {
						lastSnap, _, _ := unstructured.NestedString(smCopy.Object, "status", "lastSnapshotID")
						if lastSnap != "" {
							status["phase"] = "Migrating"
							status["message"] = fmt.Sprintf("Workload re-admitted by Kueue; restoring from checkpoint %s", lastSnap)
						} else {
							status["phase"] = "Pending"
						}
					}
					status["lastTransitionTime"] = c.now().UTC().Format(time.RFC3339)
					_ = unstructured.SetNestedMap(smCopy.Object, status, "status")
					if updated, uErr := c.dynClient.Resource(hibernautGVR).Namespace(dm.Namespace).UpdateStatus(ctx, smCopy, metav1.UpdateOptions{}); uErr == nil {
						sm = updated
					}
				}
			}
		}

		// If Kueue re-admitted the workload (!dm.Suspended && !dm.KueueEvicted)
		// while a preemption capture is still uploading (inProgressSnapshotID != ""), disown the
		// terminating source Pod's metadata (without force-deleting it) so job-controller/jobset/
		// pytorchjob immediately creates the replacement Pod (restore-from=pending:<snapID>) for LiveTail.
		if !dm.Suspended && !dm.KueueEvicted {
			latestInProg, _, _ := unstructured.NestedString(sm.Object, "status", "inProgressSnapshotID")
			if strings.TrimSpace(latestInProg) != "" {
				c.disownActiveCapturePodOnReadmission(ctx, sm, dm, strings.TrimSpace(latestInProg))
			}
		}

		// Stamp status.targetNode when an active or replacement Pod is scheduled onto a node
		// so node-scoped admission policies and agent actions authorize the destination node.
		sm = c.syncScheduledTargetNode(ctx, sm, dm)

		// Delete orphaned stuck Pending replacement Pods that an earlier,
		// interrupted recovery disowned (defense in depth when status.pendingRecreatePodUID was
		// lost); their workload controllers already replaced them.
		c.sweepDisownedStuckPendingPodsInPass(ctx, dm.Namespace, dm.Name, sm, nsMigrationPods)

		// Relax hard incompatibleRestoreNodes anti-affinity on stuck Pending replacement pods
		// and recreate the unscheduled Pending pod so mutatePod injects preferred anti-affinity.
		// It also retries a recreation recorded in status.pendingRecreatePodUID.
		sm = c.checkPendingAntiAffinityRelaxation(ctx, sm, dm)

		// Break mixed-GPU nodeAffinity deadlocks when a warm-restore replacement Pod with
		// status.incompatibleAccelerators remains Unschedulable past incompatibleAccelPendingTimeout.
		// It also retries a recreation recorded in status.pendingRecreatePodUID.
		sm = c.checkPendingIncompatibleAcceleratorFallback(ctx, sm, dm)

		// Section 5.2 preview / Kueue stockout failover: if hibernaut.gke.io/stockout-evict-after
		// is configured and a replacement pod has been Unschedulable past the threshold, mark the
		// Kueue Workload for eviction / suspend so MultiKueue can fail over to another region.
		c.checkStockoutFailover(ctx, sm, dm)

		if !dm.Completed {
			sm = c.reconcileInterruptedOrSupersededSnapshots(ctx, sm, dm)
		}

		// Enforce terminal halt on parent JobSet/PyTorchJob/Job when Hibernaut enters Failed
		// under fallback-policy=Fail so JobSet maxRestarts or Job backoffLimit never restarts from step 0.
		if sm != nil && !dm.Completed {
			if curPhaseNow, _, _ := unstructured.NestedString(sm.Object, "status", "phase"); curPhaseNow == "Failed" {
				effectiveFB := dm.FallbackPolicy
				if effectiveFB == "" {
					effectiveFB, _, _ = unstructured.NestedString(sm.Object, "spec", "fallbackPolicy")
				}
				if workload.NormalizeFallbackPolicy(effectiveFB) == workload.FallbackFail {
					c.haltParentWorkloadOnTerminalFailure(ctx, sm, dm, desired)
				}
			}
		}

		// Periodically refresh WorkloadState.UpdatedAt in GCS while a workload holds a
		// committed checkpoint (for example while Suspended >24h awaiting MultiKueue quota)
		// so ReferencedWorkloadSnapshots never treats active suspended checkpoints as stale.
		if !dm.Completed && c.currentGCSClient() != nil {
			if lastSnap, _, _ := unstructured.NestedString(sm.Object, "status", "lastSnapshotID"); strings.TrimSpace(lastSnap) != "" {
				if c.lastStateHeartbeat == nil {
					c.lastStateHeartbeat = make(map[string]time.Time)
				}
				if time.Since(c.lastStateHeartbeat[key]) >= workloadStateHeartbeat {
					c.lastStateHeartbeat[key] = time.Now()
					c.syncWorkloadStateToGCS(ctx, sm, dm.LogicalKey)
				}
			}
		}

		if dm.Completed {
			phase, _, _ := unstructured.NestedString(sm.Object, "status", "phase")
			gcCleanedUp, _, _ := unstructured.NestedBool(sm.Object, "status", "gcCleanedUp")
			now := c.now()
			if phase == "Completed" && !gcCleanedUp && c.shouldBackoffGCRetry(gcRetryKey(sm), now) {
				// Respect per-UID GC backoff while a completed live workload awaits retry.
			} else if (phase != "Completed" || !gcCleanedUp) && c.confirmWorkloadLiveCompleted(ctx, dm) {
				liveSM, liveErr := c.dynClient.Resource(hibernautGVR).Namespace(dm.Namespace).Get(ctx, dm.Name, metav1.GetOptions{})
				if liveErr == nil && liveSM != nil && (sm.GetUID() == "" || liveSM.GetUID() == "" || liveSM.GetUID() == sm.GetUID()) {
					livePhase, _, _ := unstructured.NestedString(liveSM.Object, "status", "phase")
					liveCleanedUp, _, _ := unstructured.NestedBool(liveSM.Object, "status", "gcCleanedUp")
					liveUIDKey := gcRetryKey(liveSM)
					updates := map[string]interface{}{}
					gcSummary := ""
					shouldWriteStatus := livePhase != "Completed" || !liveCleanedUp
					if gcs := c.currentGCSClient(); gcs != nil && !liveCleanedUp {
						if c.shouldBackoffGCRetry(liveUIDKey, now) {
							updates["gcCleanedUp"] = false
							shouldWriteStatus = livePhase != "Completed"
						} else {
							// Share garbageCollectHibernautStorage so
							// completed-workload GC always deletes WorkloadState in owned bucket(s) FIRST
							// before deleting any snapshot, treats peer allowedBuckets as non-blocking, and
							// records gcCleanedUp (clearing snapshot IDs) only once storage cleanup succeeds.
							validKey := isValidNamespaceLogicalKey(dm.Namespace, dm.LogicalKey)
							deletedCount, reclaimedBytes, gcErr := c.garbageCollectHibernautStorage(ctx, gcs, liveSM.DeepCopy(), dm.LogicalKey, validKey)
							stateCleared := gcErr == nil
							if gcErr != nil {
								persistedFirst := parsePersistedGCFirstFailedAt(liveSM)
								_, retryAge, nextDelay := c.recordGCFailureWithSeed(liveUIDKey, now, false, persistedFirst)
								seedAt := persistedFirst
								if seedAt.IsZero() {
									seedAt = now
								}
								liveSM = c.persistGCFirstFailedAtStatus(ctx, liveSM, seedAt)
								updates["gcFirstFailedAt"] = seedAt.UTC().Format(time.RFC3339)
								if c.allowRateLimitedWarning("completed-gc-retry:"+dm.Namespace+"/"+dm.Name, time.Minute) {
									c.log.Error(gcErr, "Failed to garbage-collect GCS WorkloadState or owned snapshots of completed workload; retrying with exponential backoff",
										"hibernaut", dm.Name, "namespace", dm.Namespace, "logicalKey", dm.LogicalKey,
										"retryAge", retryAge.Round(time.Second).String(), "nextDelay", nextDelay.Round(time.Second).String())
								}
							} else {
								c.clearGCRetryBackoff(liveUIDKey)
								liveSM = c.clearGCFirstFailedAtStatus(ctx, liveSM)
								updates["gcFirstFailedAt"] = ""
							}
							prevDeleted, _, _ := unstructured.NestedInt64(liveSM.Object, "status", "gcDeletedSnapshots")
							prevReclaimed, _, _ := unstructured.NestedInt64(liveSM.Object, "status", "gcReclaimedBytes")
							updates["gcCleanedUp"] = stateCleared
							if stateCleared {
								c.clearFailedSnapshotProtectionForHibernaut(liveSM)
								updates["lastSnapshotID"] = ""
								updates["snapshotBucket"] = ""
								updates["lastSnapshotCreatedAt"] = ""
								updates["previousSnapshotID"] = ""
								updates["previousSnapshotBucket"] = ""
								updates["previousSnapshotCreatedAt"] = ""
								updates["inProgressSnapshotID"] = ""
								updates["inProgressSnapshotBucket"] = ""
							}
							updates["kueueEvicted"] = false
							updates["gcDeletedSnapshots"] = prevDeleted + int64(deletedCount)
							updates["gcReclaimedBytes"] = prevReclaimed + reclaimedBytes
							if deletedCount > 0 {
								backendName := "GCS"
								if curGCS := c.currentGCSClient(); curGCS != nil && curGCS.IsS3() {
									backendName = "S3"
								}
								gcSummary = fmt.Sprintf(" [GC: deleted %d snapshot(s), reclaimed %.1f MiB from %s]", deletedCount, float64(reclaimedBytes)/(1024*1024), backendName)
							}
							// Avoid self-waking Hibernaut/status updates on every failed retry when
							// Completed + gcCleanedUp=false is already persisted and no new snapshots were deleted.
							shouldWriteStatus = livePhase != "Completed" || stateCleared || deletedCount > 0
						}
					} else {
						c.clearGCRetryBackoff(liveUIDKey)
						updates["gcCleanedUp"] = true
					}
					if shouldWriteStatus {
						updates["phase"] = "Completed"
						updates["currentNode"] = ""
						updates["targetNode"] = ""
						updates["message"] = dm.CompletionMsg + gcSummary
						updates["lastTransitionTime"] = now.UTC().Format(time.RFC3339)
						if _, uErr := c.updateCompletedHibernautStatus(ctx, liveSM, updates); uErr != nil {
							c.log.Error(uErr, "Failed to persist Completed status after completed-workload GC",
								"hibernaut", dm.Name, "namespace", dm.Namespace)
						}
					}
				}
			}
		}
	}

	if ctx.Err() != nil {
		return
	}
	c.pruneHydrationBackoff(activeMigrations)
	c.prunePendingRecreateBackoff(activeMigrations)
	c.reconcileDeadNodePods(ctx, desired)
	c.reconcileRestoreSlots(ctx)
	c.releaseExpiredLocalQueueStockoutHolds(ctx)
	c.reconcileHibernautsAndGC(ctx, activeMigrations)
}

func (c *Controller) isNodeReachableForRunningPod(ctx context.Context, nodeName string, unknownThreshold time.Duration) bool {
	nodeName = strings.TrimSpace(nodeName)
	if nodeName == "" || c == nil || c.clientset == nil {
		return true
	}
	node := c.getCachedNode(nodeName)
	if node == nil {
		var err error
		node, err = c.clientset.CoreV1().Nodes().Get(ctx, nodeName, metav1.GetOptions{})
		if err != nil {
			return !apierrors.IsNotFound(err)
		}
	}
	now := c.now()
	for _, cond := range node.Status.Conditions {
		if cond.Type == corev1.NodeReady {
			if cond.Status == corev1.ConditionUnknown {
				if cond.LastTransitionTime.IsZero() {
					return false
				}
				return now.Sub(cond.LastTransitionTime.Time) < unknownThreshold
			}
			return true
		}
	}
	return true
}

// reconcileDeadNodePods force-cleans lingering managed Pods (especially FixedPodIdentity
// StatefulSet pods that cannot recreate <name>-<ord> until the old Pod object disappears)
// when their assigned Spot VM is confirmed dead (Node NotFound or NodeReady=Unknown >= 20s) and
// their companion Hibernaut CR has already transitioned to Migrating or Restoring ((1)).
func (c *Controller) reconcileDeadNodePods(ctx context.Context, desired map[string]desiredMigration) {
	if c == nil || c.clientset == nil || c.dynClient == nil || len(c.lastManagedPods) == 0 {
		return
	}
	for i := range c.lastManagedPods {
		p := &c.lastManagedPods[i]
		if p.Annotations[workload.AnnotationBypassed] == "true" ||
			p.Annotations["hibernaut.gke.io/disowned-on-preemption"] == "true" ||
			p.Status.Phase == corev1.PodSucceeded ||
			p.Status.Phase == corev1.PodFailed {
			continue
		}
		nodeName := strings.TrimSpace(p.Spec.NodeName)
		if nodeName == "" {
			continue
		}
		target, ok := workload.ResolvePodTarget(p)
		if !ok {
			continue
		}
		unreachThreshold := 20 * time.Second
		if target.FixedPodIdentity {
			// Require >= 60s node unreachability or NodeNotFound before force-deleting
			// FixedPodIdentity StatefulSet pods so brief kubelet heartbeats never split-brain ordinals.
			unreachThreshold = 60 * time.Second
		}
		if c.isNodeReachableForRunningPod(ctx, nodeName, unreachThreshold) {
			continue
		}
		dm, exists := desired[p.Namespace+"/"+target.HibernautName]
		if !exists || dm.Suspended || dm.Completed {
			continue
		}
		sm, err := c.getHibernautReadOnly(ctx, p.Namespace, target.HibernautName)
		if err != nil || sm == nil {
			continue
		}
		phase, _, _ := unstructured.NestedString(sm.Object, "status", "phase")
		if phase == "Migrating" || phase == "Migrating (ColdRestart)" || phase == "Restoring" {
			// For FixedPodIdentity (StatefulSet) pods in Restoring phase, never
			// force-delete with GracePeriodSeconds: 0 solely because NodeReady=Unknown >= 60s
			// unless the Node object is deleted or bears a confirmed GCE preemption/shutdown
			// condition or taint, preventing dual-ordinal split-brain during transient partitions.
			if target.FixedPodIdentity && phase == "Restoring" && !c.isNodeDeletedOrConfirmedPreempted(ctx, nodeName) {
				continue
			}
			if !podRecreatableByController(p) {
				continue
			}
			c.log.Info("Cleaning up lingering Pod on dead unreachable node so replacement Pod can start",
				"pod", p.Name, "namespace", p.Namespace, "deadNode", nodeName, "hibernaut", target.HibernautName, "phase", phase)
			c.disownAndDeletePod(ctx, p.Namespace, p.Name)
		}
	}
}

func (c *Controller) isNodeDeletedOrConfirmedPreempted(ctx context.Context, nodeName string) bool {
	nodeName = strings.TrimSpace(nodeName)
	if nodeName == "" || c == nil || c.clientset == nil {
		return false
	}
	node, err := c.clientset.CoreV1().Nodes().Get(ctx, nodeName, metav1.GetOptions{})
	if err != nil {
		return apierrors.IsNotFound(err)
	}
	if node == nil || node.DeletionTimestamp != nil {
		return true
	}
	for _, cond := range node.Status.Conditions {
		ctLower := strings.ToLower(strings.TrimSpace(string(cond.Type)))
		reasonLower := strings.ToLower(strings.TrimSpace(cond.Reason))
		if cond.Status == corev1.ConditionTrue && (strings.Contains(ctLower, "preempt") ||
			strings.Contains(ctLower, "shutdown") ||
			strings.Contains(ctLower, "shuttingdown") ||
			strings.Contains(ctLower, "terminat") ||
			strings.Contains(ctLower, "maintenance")) {
			return true
		}
		if cond.Type == corev1.NodeReady && cond.Status != corev1.ConditionTrue &&
			(strings.Contains(reasonLower, "preempt") || strings.Contains(reasonLower, "shutdown") || strings.Contains(reasonLower, "terminat")) {
			return true
		}
	}
	for _, taint := range node.Spec.Taints {
		tk := strings.ToLower(strings.TrimSpace(taint.Key))
		if tk == "cloud.google.com/impending-node-termination" ||
			tk == "cloud.google.com/gke-spot-termination" ||
			tk == "cloud.google.com/gke-preempted" ||
			tk == "node.kubernetes.io/out-of-service" ||
			tk == "hibernaut.gke.io/node-preempted" ||
			tk == "karpenter.sh/disrupted" ||
			strings.Contains(tk, "preempt") ||
			strings.Contains(tk, "shutdown") ||
			strings.Contains(tk, "impending-node-termination") {
			return true
		}
	}
	if node.Labels != nil {
		if node.Labels["hibernaut.gke.io/preempted"] == "true" || node.Labels["cloud.google.com/gke-nodepool-preempted"] == "true" {
			return true
		}
	}
	if node.Annotations != nil && node.Annotations["hibernaut.gke.io/preempted"] == "true" {
		return true
	}
	return false
}

func hasCrossClusterMetadata(labels, annotations map[string]string) bool {
	if labels != nil {
		if strings.EqualFold(strings.TrimSpace(labels[workload.LabelCrossCluster]), "true") ||
			strings.TrimSpace(labels[workload.LabelKueueMultiKueueOrigin]) != "" {
			return true
		}
	}
	if annotations != nil {
		if strings.EqualFold(strings.TrimSpace(annotations[workload.AnnotationCrossCluster]), "true") ||
			strings.TrimSpace(annotations[workload.LabelKueueMultiKueueOrigin]) != "" {
			return true
		}
	}
	return false
}

func isCrossClusterOrMultiKueueMigration(dm desiredMigration) bool {
	return dm.CrossCluster || hasCrossClusterMetadata(dm.Labels, dm.Annotations)
}

func (c *Controller) resolveEffectiveStockoutTimeout(dm desiredMigration) (time.Duration, bool) {
	rawDur := strings.TrimSpace(dm.Annotations[workload.AnnotationStockoutEvict])
	if rawDur != "" {
		if rawDur == "0" || rawDur == "0s" || strings.EqualFold(rawDur, "false") || strings.EqualFold(rawDur, "off") || strings.EqualFold(rawDur, "disabled") {
			return 0, false
		}
		if strings.EqualFold(rawDur, "true") {
			if c != nil && c.defaultCrossClusterStockoutEvict > 0 {
				return c.defaultCrossClusterStockoutEvict, true
			}
			return defaultCrossClusterStockoutEvictAfter, true
		}
		if strings.EqualFold(rawDur, "auto") {
			if c != nil && c.defaultCrossClusterStockoutEvictDisable {
				return 0, false
			}
			if c != nil && c.defaultCrossClusterStockoutEvict > 0 {
				return c.defaultCrossClusterStockoutEvict, true
			}
			return defaultCrossClusterStockoutEvictAfter, true
		}
		timeout, err := time.ParseDuration(rawDur)
		if err != nil || timeout <= 0 {
			return 0, false
		}
		return timeout, true
	}
	if !isCrossClusterOrMultiKueueMigration(dm) {
		return 0, false
	}
	if c != nil && c.defaultCrossClusterStockoutEvictDisable {
		return 0, false
	}
	if c != nil && c.defaultCrossClusterStockoutEvict > 0 {
		return c.defaultCrossClusterStockoutEvict, true
	}
	return defaultCrossClusterStockoutEvictAfter, true
}

func hasKueueQueueOrPrebuiltLabel(dm desiredMigration) bool {
	return strings.TrimSpace(dm.Labels[workload.LabelKueueQueueName]) != "" ||
		strings.TrimSpace(dm.Annotations[workload.LabelKueueQueueName]) != "" ||
		strings.TrimSpace(dm.Labels[workload.LabelKueuePrebuiltWorkload]) != ""
}

func (c *Controller) hasMatchingKueueWorkload(ctx context.Context, dm desiredMigration) bool {
	if c == nil || c.dynClient == nil {
		return false
	}
	for _, wl := range c.listKueueWorkloadsReadOnly(ctx, dm.Namespace) {
		if wl != nil && wl.GetNamespace() == dm.Namespace && matchesKueueWorkload(wl, dm) {
			return true
		}
	}
	return false
}

func (c *Controller) emitStockoutAnnotationIgnoredOnce(ctx context.Context, sm *unstructured.Unstructured, dm desiredMigration, pod *corev1.Pod) {
	if c == nil {
		return
	}
	warnKey := fmt.Sprintf("stockout-ignored:%s/%s/%s", dm.Namespace, cmp.Or(dm.WorkloadKind, "Workload"), cmp.Or(dm.WorkloadName, dm.Name))
	if !c.allowRateLimitedWarning(warnKey, 1*time.Hour) {
		return
	}
	msg := fmt.Sprintf("Annotation %s is ignored because no Kueue Workload manages %s %s/%s; %s applies only to MultiKueue / cross-cluster Kueue workloads",
		workload.AnnotationStockoutEvict,
		cmp.Or(dm.WorkloadKind, "Workload"),
		dm.Namespace,
		cmp.Or(dm.WorkloadName, dm.Name),
		workload.AnnotationStockoutEvict,
	)
	c.log.Info("Ignoring stockout-evict-after annotation on non-Kueue workload (rate-limited 1h)",
		"hibernaut", dm.Name,
		"namespace", dm.Namespace,
		"workloadKind", dm.WorkloadKind,
		"workloadName", dm.WorkloadName,
	)
	if c.canEmitEvents() {
		var refs []events.ObjectRef
		if pod != nil && pod.Name != "" {
			refs = append(refs, events.RefFromPod(pod))
		}
		if sm != nil {
			refs = append(refs, events.RefFromUnstructured(sm, "hibernaut.gke.io/v1alpha1", "Hibernaut"))
		}
		if dm.WorkloadName != "" {
			refs = append(refs, events.ObjectRef{APIVersion: dm.OwnerAPIVer, Kind: dm.WorkloadKind, Namespace: dm.Namespace, Name: dm.WorkloadName, UID: dm.OwnerUID})
		}
		c.emitEvent(ctx, corev1.EventTypeWarning, events.ReasonStockoutAnnotationIgnored, msg, refs...)
	}
}

func (c *Controller) checkStockoutFailover(ctx context.Context, sm *unstructured.Unstructured, dm desiredMigration) {
	if dm.Suspended || dm.Completed {
		return
	}
	timeout, ok := c.resolveEffectiveStockoutTimeout(dm)
	if !ok || timeout <= 0 {
		return
	}
	if strings.TrimSpace(dm.Annotations[workload.AnnotationStockoutEvict]) != "" &&
		!hasKueueQueueOrPrebuiltLabel(dm) && !c.hasMatchingKueueWorkload(ctx, dm) {
		c.emitStockoutAnnotationIgnoredOnce(ctx, sm, dm, nil)
		return
	}
	if sm != nil {
		curPhase, _, _ := unstructured.NestedString(sm.Object, "status", "phase")
		inProg, _, _ := unstructured.NestedString(sm.Object, "status", "inProgressSnapshotID")
		if curPhase == "Suspended" || curPhase == "Snapshotting" || curPhase == "Failed" || strings.TrimSpace(inProg) != "" {
			return
		}
	}
	pods, err := c.listPodsForMigrationReadOnly(ctx, dm.Namespace, dm.Name)
	if err != nil {
		return
	}
	for _, p := range pods {
		if p == nil {
			continue
		}
		t, ok := workload.ResolvePodTarget(p)
		if !ok || t.HibernautName != dm.Name {
			continue
		}
		if p.Status.Phase != corev1.PodPending {
			continue
		}
		for _, cond := range p.Status.Conditions {
			if cond.Type == corev1.PodScheduled && cond.Status == corev1.ConditionFalse && cond.Reason == corev1.PodReasonUnschedulable {
				if !cond.LastTransitionTime.IsZero() && time.Since(cond.LastTransitionTime.Time) >= timeout {
					c.evictWorkloadOnStockout(ctx, sm, dm, p.DeepCopy(), time.Since(cond.LastTransitionTime.Time))
					return
				}
			}
		}
	}
}

func (c *Controller) evictWorkloadOnStockout(ctx context.Context, sm *unstructured.Unstructured, dm desiredMigration, pod *corev1.Pod, waited time.Duration) {
	stockoutMsg := fmt.Sprintf("Regional Spot capacity stockout after %s; suspending workload for MultiKueue failover", waited.Round(time.Second))

	// Only evict workloads managed by a Kueue Workload CR. Never fall back to raw
	// spec.suspend=true on non-Kueue workloads because nothing would ever resume them,
	// which would permanently wedge plain annotated Jobs/JobSets/PyTorchJobs in Suspended.
	if !c.evictKueueWorkloadForMigration(ctx, dm, stockoutMsg) {
		c.emitStockoutAnnotationIgnoredOnce(ctx, sm, dm, pod)
		if sm != nil && c.dynClient != nil {
			curPhase, _, _ := unstructured.NestedString(sm.Object, "status", "phase")
			if curPhase == "Suspended" && !dm.Suspended {
				smCopy := sm.DeepCopy()
				status, _, _ := unstructured.NestedMap(smCopy.Object, "status")
				if status == nil {
					status = map[string]interface{}{}
				}
				lastSnap, _, _ := unstructured.NestedString(smCopy.Object, "status", "lastSnapshotID")
				if strings.TrimSpace(lastSnap) != "" {
					status["phase"] = "Migrating"
				} else {
					status["phase"] = "Pending"
				}
				status["kueueEvicted"] = false
				status["lastTransitionTime"] = c.now().UTC().Format(time.RFC3339)
				_ = unstructured.SetNestedMap(smCopy.Object, status, "status")
				_, _ = c.dynClient.Resource(hibernautGVR).Namespace(dm.Namespace).UpdateStatus(ctx, smCopy, metav1.UpdateOptions{})
			}
		}
		return
	}

	c.log.Info("Triggering regional Spot stockout suspension/eviction for MultiKueue failover",
		"hibernaut", dm.Name,
		"namespace", dm.Namespace,
		"waited", waited.Round(time.Second).String(),
	)
	if sm != nil && c.dynClient != nil {
		smCopy := sm.DeepCopy()
		status, _, _ := unstructured.NestedMap(smCopy.Object, "status")
		if status == nil {
			status = map[string]interface{}{}
		}
		status["kueueEvicted"] = true
		status["phase"] = "Suspended"
		status["currentNode"] = ""
		status["targetNode"] = ""
		status["message"] = stockoutMsg
		status["lastTransitionTime"] = time.Now().UTC().Format(time.RFC3339)
		_ = unstructured.SetNestedMap(smCopy.Object, status, "status")
		if updated, uErr := c.dynClient.Resource(hibernautGVR).Namespace(dm.Namespace).UpdateStatus(ctx, smCopy, metav1.UpdateOptions{}); uErr == nil {
			sm = updated
			c.syncWorkloadStateToGCS(ctx, sm, dm.LogicalKey)
		}
	}
	var refs []events.ObjectRef
	if pod != nil {
		refs = append(refs, events.RefFromPod(pod))
	}
	if sm != nil {
		refs = append(refs, events.RefFromUnstructured(sm, "hibernaut.gke.io/v1alpha1", "Hibernaut"))
	}
	if dm.WorkloadName != "" {
		refs = append(refs, events.ObjectRef{APIVersion: dm.OwnerAPIVer, Kind: dm.WorkloadKind, Namespace: dm.Namespace, Name: dm.WorkloadName, UID: dm.OwnerUID})
	}
	c.emitEvent(ctx, corev1.EventTypeWarning, events.ReasonStockoutSuspended, stockoutMsg, refs...)
}

func isKueueShortHexHash(s string) bool {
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

// podGroupNameFromKueueWorkloadName returns the pod group name embedded in an upstream
// Kueue PodGroup Workload name of the form "pod-<podGroupName>-<5 hex chars>".
func podGroupNameFromKueueWorkloadName(wlName string) (string, bool) {
	rest, ok := strings.CutPrefix(wlName, "pod-")
	if !ok {
		return "", false
	}
	dash := strings.LastIndexByte(rest, '-')
	if dash <= 0 || !isKueueShortHexHash(rest[dash+1:]) {
		return "", false
	}
	return rest[:dash], true
}

func matchesKueueWorkload(wl *unstructured.Unstructured, dm desiredMigration) bool {
	if wl == nil {
		return false
	}
	wlJobUID := strings.TrimSpace(wl.GetLabels()["kueue.x-k8s.io/job-uid"])
	prebuilt := strings.TrimSpace(dm.Labels[workload.LabelKueuePrebuiltWorkload])

	// Kueue Pod and PodGroup matching: match by verified Pod or custom-CRD OwnerReference,
	// PodGroup name (refusing Workloads bound to another controller/Job or another standalone Pod),
	// or job-uid. Prebuilt Workloads without a verified OwnerReference remain blocked for KindPod
	// so standalone Pods cannot forge prebuilt-workload-name to evict an unrelated Workload.
	if dm.WorkloadKind == workload.KindPod {
		hasVerifiedOwnerMatch := false
		hasForeignNonPodOwner := false
		hasPodOwnerRef := false
		for _, ref := range wl.GetOwnerReferences() {
			if ref.Kind == workload.KindPod {
				hasPodOwnerRef = true
				if dm.ActivePodUID != "" && ref.UID != "" {
					if ref.UID == dm.ActivePodUID || (dm.OwnerUID != "" && ref.UID == dm.OwnerUID) {
						hasVerifiedOwnerMatch = true
						break
					}
					continue
				}
				if (dm.ActivePodUID != "" && ref.UID == dm.ActivePodUID) ||
					(dm.OwnerUID != "" && ref.UID == dm.OwnerUID) ||
					(dm.ActivePodName != "" && ref.Name == dm.ActivePodName) ||
					(dm.WorkloadName != "" && ref.Name == dm.WorkloadName) {
					hasVerifiedOwnerMatch = true
					break
				}
			} else if dm.OwnerUID != "" && ref.UID == dm.OwnerUID {
				hasVerifiedOwnerMatch = true
				break
			} else {
				hasForeignNonPodOwner = true
			}
		}
		if hasVerifiedOwnerMatch {
			return true
		}
		podGroupName := ""
		if dm.Labels != nil {
			podGroupName = strings.TrimSpace(dm.Labels[workload.LabelKueuePodGroupName])
		}
		if podGroupName != "" && !hasForeignNonPodOwner {
			// Reject Workloads explicitly bound to another Job or standalone Pod UID
			// (Kueue PodGroup Workloads carry job-uid="unknown" or omit job-uid).
			foreignJobUID := wlJobUID != "" &&
				wlJobUID != "unknown" &&
				(dm.ActivePodUID == "" || wlJobUID != string(dm.ActivePodUID)) &&
				(dm.OwnerUID == "" || wlJobUID != string(dm.OwnerUID))
			if !foreignJobUID {
				wlName := wl.GetName()
				hasPGMetadata := strings.TrimSpace(wl.GetLabels()[workload.LabelKueuePodGroupName]) == podGroupName ||
					strings.TrimSpace(wl.GetAnnotations()[workload.LabelKueuePodGroupName]) == podGroupName
				if hasPGMetadata {
					return true
				}
				// A single-Pod Workload owned exclusively by another Pod (without job-uid="unknown"
				// PodGroup marker or pod-group-name metadata) must not be hijacked by a forged
				// pod-group-name label on a different Pod.
				foreignSinglePodOwner := hasPodOwnerRef && wlJobUID != "unknown"
				if !foreignSinglePodOwner {
					if wlName == podGroupName {
						return true
					}
					if suffix, ok := strings.CutPrefix(wlName, "pod-"+podGroupName+"-"); ok && isKueueShortHexHash(suffix) {
						return true
					}
				}
			}
		}
		if prebuilt != "" && wl.GetName() == prebuilt {
			return false
		}
		if wlJobUID != "" {
			if (dm.ActivePodUID != "" && wlJobUID == string(dm.ActivePodUID)) ||
				(dm.OwnerUID != "" && wlJobUID == string(dm.OwnerUID)) {
				return true
			}
		}
		return false
	}

	if prebuilt != "" && wl.GetName() == prebuilt {
		if wlJobUID != "" && (dm.OwnerUID == "" || wlJobUID != string(dm.OwnerUID)) {
			return false
		}
		for _, ref := range wl.GetOwnerReferences() {
			if ref.UID != "" && dm.OwnerUID != "" && ref.UID != dm.OwnerUID {
				return false
			}
			if (ref.Kind != "" && dm.WorkloadKind != "" && ref.Kind != dm.WorkloadKind) ||
				(ref.Name != "" && dm.WorkloadName != "" && ref.Name != dm.WorkloadName) {
				return false
			}
		}
		return true
	}
	if dm.OwnerUID != "" && wlJobUID == string(dm.OwnerUID) {
		return true
	}
	for _, ref := range wl.GetOwnerReferences() {
		if dm.OwnerUID != "" && ref.UID != "" {
			if ref.UID == dm.OwnerUID {
				return true
			}
			continue
		}
		if ref.Kind == dm.WorkloadKind && ref.Name == dm.WorkloadName && dm.WorkloadName != "" {
			return true
		}
	}
	return false
}

func (c *Controller) evictKueueWorkloadForMigration(ctx context.Context, dm desiredMigration, stockoutMsg string) bool {
	if c.dynClient == nil {
		return false
	}
	nowTime := time.Now().UTC()
	now := nowTime.Format(time.RFC3339)
	requeueAt := nowTime.Add(90 * time.Second).Format(time.RFC3339)
	for _, gvr := range []schema.GroupVersionResource{kueueWorkloadV1Beta2GVR, kueueWorkloadV1Beta1GVR} {
		list, err := c.dynClient.Resource(gvr).Namespace(dm.Namespace).List(ctx, metav1.ListOptions{})
		if err != nil {
			continue
		}
		if len(list.Items) == 0 {
			if gvr == kueueWorkloadV1Beta2GVR {
				return false
			}
			continue
		}
		for i := range list.Items {
			wl := list.Items[i].DeepCopy()
			if !matchesKueueWorkload(wl, dm) {
				continue
			}
			// Apply opt-in LocalQueue stopPolicy=Hold BEFORE patching Evicted=True
			// onto the Kueue Workload so MultiKueue manager cannot recreate and re-admit a
			// replacement Workload in the gap before the hold lands; roll back if UpdateStatus fails.
			rollbackHold := c.applyLocalQueueStockoutHold(ctx, dm, wl)

			conds, _, _ := unstructured.NestedSlice(wl.Object, "status", "conditions")
			evictedCond := map[string]interface{}{
				"type":               "Evicted",
				"status":             "True",
				"reason":             "PodsReadyTimeout",
				"message":            stockoutMsg,
				"lastTransitionTime": now,
				"observedGeneration": wl.GetGeneration(),
			}
			replaced := false
			for idx, raw := range conds {
				if cm, ok := raw.(map[string]interface{}); ok {
					if t, _ := cm["type"].(string); t == "Evicted" {
						conds[idx] = evictedCond
						replaced = true
						break
					}
				}
			}
			if !replaced {
				conds = append(conds, evictedCond)
			}
			_ = unstructured.SetNestedSlice(wl.Object, conds, "status", "conditions")

			// Set status.requeueState.requeueAt in the future (matching Kueue's own
			// WaitForPodsReady eviction path) so the local worker Kueue scheduler holds
			// Evicted=True in backoff long enough for MultiKueue Manager to observe it
			// across cross-region WAN links and reset AdmissionCheck to Retry.
			// Preserve existing requeueState.count (capped at max(prevCount, 1)) instead of
			// incrementing on every stockout probe cycle so Kueue backoffLimitCount never permanently
			// deactivates long-running Spot waits.
			prevCount, _, _ := unstructured.NestedInt64(wl.Object, "status", "requeueState", "count")
			nextCount := max(prevCount, int64(1))
			_ = unstructured.SetNestedMap(wl.Object, map[string]interface{}{
				"count":     nextCount,
				"requeueAt": requeueAt,
			}, "status", "requeueState")

			if _, uErr := c.dynClient.Resource(gvr).Namespace(dm.Namespace).UpdateStatus(ctx, wl, metav1.UpdateOptions{}); uErr == nil {
				c.log.Info("Evicted Kueue Workload on stockout for MultiKueue failover",
					"workload", wl.GetName(),
					"namespace", dm.Namespace,
					"gvr", gvr.Version,
					"requeueAt", requeueAt,
				)
				return true
			} else {
				if rollbackHold != nil {
					rollbackHold()
				}
				c.log.Error(uErr, "Failed to update Kueue Workload status for stockout eviction; rolled back LocalQueue hold",
					"workload", wl.GetName(),
					"namespace", dm.Namespace,
				)
			}
		}
	}
	return false
}

func (c *Controller) applyLocalQueueStockoutHold(ctx context.Context, dm desiredMigration, wl *unstructured.Unstructured) func() {
	if c == nil || !c.multiKueueStockoutHoldEnabled || c.dynClient == nil {
		return nil
	}
	isMultiKueue := isCrossClusterOrMultiKueueMigration(dm) ||
		(wl != nil && strings.TrimSpace(wl.GetLabels()[workload.LabelKueueMultiKueueOrigin]) != "")
	if !isMultiKueue {
		return nil
	}
	var queueName string
	if wl != nil {
		queueName, _, _ = unstructured.NestedString(wl.Object, "spec", "queueName")
	}
	queueName = cmp.Or(strings.TrimSpace(queueName), strings.TrimSpace(dm.Labels[workload.LabelKueueQueueName]), strings.TrimSpace(dm.Annotations[workload.LabelKueueQueueName]))
	if queueName == "" {
		return nil
	}
	baseHoldDur, _ := clampMultiKueueStockoutHoldDuration(c.multiKueueStockoutHoldDuration)
	maxHoldDur, _ := clampMultiKueueStockoutMaxHoldDuration(baseHoldDur, c.multiKueueStockoutMaxHoldDuration)
	backoffFactor := c.multiKueueStockoutBackoffFactor
	if backoffFactor < 1.0 {
		backoffFactor = 1.0
	}
	now := c.now().UTC()

	for _, gvr := range []schema.GroupVersionResource{kueueLocalQueueV1Beta2GVR, kueueLocalQueueV1Beta1GVR} {
		lq, err := c.dynClient.Resource(gvr).Namespace(dm.Namespace).Get(ctx, queueName, metav1.GetOptions{})
		if err != nil || lq == nil {
			continue
		}
		origAnns := make(map[string]string, len(lq.GetAnnotations()))
		for k, v := range lq.GetAnnotations() {
			origAnns[k] = v
		}
		origStopPolicy, hadOrigStopPolicy, _ := unstructured.NestedString(lq.Object, "spec", "stopPolicy")
		trimmedStop := strings.TrimSpace(origStopPolicy)
		existingHoldUntil := strings.TrimSpace(lq.GetAnnotations()[annStockoutHoldUntil])
		if trimmedStop == "HoldAndDrain" || (trimmedStop == "Hold" && existingHoldUntil == "") {
			c.log.Info("Preserving operator-owned LocalQueue stopPolicy during MultiKueue stockout eviction",
				"localQueue", queueName, "namespace", dm.Namespace, "stopPolicy", trimmedStop)
			return nil
		}
		if trimmedStop == "Hold" && existingHoldUntil != "" {
			if existingUntil, pErr := time.Parse(time.RFC3339, existingHoldUntil); pErr == nil && now.Before(existingUntil) {
				c.log.Info("LocalQueue already under active Hibernaut stockout hold; preserving current hold window and backoff streak",
					"localQueue", queueName, "namespace", dm.Namespace, "holdUntil", existingHoldUntil)
				return nil
			}
		}

		holdDur, nextStreak := computeStockoutHoldBackoff(baseHoldDur, maxHoldDur, backoffFactor, origAnns, now)
		holdUntil := now.Add(holdDur).Format(time.RFC3339)

		lqCopy := lq.DeepCopy()
		anns := lqCopy.GetAnnotations()
		if anns == nil {
			anns = make(map[string]string, 4)
		}
		if strings.TrimSpace(anns[annStockoutHoldUntil]) == "" {
			prev := strings.TrimSpace(origStopPolicy)
			if prev == "" {
				prev = "None"
			}
			anns[annStockoutPrevStopPolicy] = prev
		}
		anns[annStockoutHoldUntil] = holdUntil
		delete(anns, annStockoutLastReleasedAt)
		if backoffFactor > 1.0 {
			anns[annStockoutHoldStreak] = strconv.Itoa(nextStreak)
			anns[annStockoutPrevHoldDuration] = holdDur.String()
		} else {
			delete(anns, annStockoutHoldStreak)
			delete(anns, annStockoutPrevHoldDuration)
		}
		lqCopy.SetAnnotations(anns)
		_ = unstructured.SetNestedField(lqCopy.Object, "Hold", "spec", "stopPolicy")
		if _, uErr := c.dynClient.Resource(gvr).Namespace(dm.Namespace).Update(ctx, lqCopy, metav1.UpdateOptions{}); uErr == nil {
			c.disabledStockoutHoldCleaned.Store(false)
			if backoffFactor > 1.0 {
				c.stockoutStreakMu.Lock()
				if c.activeStockoutStreaks == nil {
					c.activeStockoutStreaks = make(map[string]bool)
				}
				c.activeStockoutStreaks[dm.Namespace+"/"+queueName] = true
				c.stockoutStreakMu.Unlock()
			}
			c.log.Info("Applied temporary LocalQueue stopPolicy=Hold before MultiKueue stockout eviction",
				"localQueue", queueName, "namespace", dm.Namespace, "holdUntil", holdUntil,
				"holdDuration", holdDur.String(), "streak", nextStreak)
			capturedGVR := gvr
			return func() {
				curLQ, gErr := c.dynClient.Resource(capturedGVR).Namespace(dm.Namespace).Get(ctx, queueName, metav1.GetOptions{})
				if gErr != nil || curLQ == nil {
					return
				}
				revert := curLQ.DeepCopy()
				if len(origAnns) == 0 {
					revert.SetAnnotations(nil)
				} else {
					revert.SetAnnotations(origAnns)
				}
				if hadOrigStopPolicy {
					_ = unstructured.SetNestedField(revert.Object, origStopPolicy, "spec", "stopPolicy")
				} else {
					unstructured.RemoveNestedField(revert.Object, "spec", "stopPolicy")
				}
				if _, rErr := c.dynClient.Resource(capturedGVR).Namespace(dm.Namespace).Update(ctx, revert, metav1.UpdateOptions{}); rErr == nil {
					c.log.Info("Rolled back LocalQueue stopPolicy=Hold after Kueue Workload UpdateStatus failure",
						"localQueue", queueName, "namespace", dm.Namespace)
				}
			}
		}
	}
	return nil
}

func (c *Controller) releaseExpiredLocalQueueStockoutHolds(ctx context.Context) {
	if c == nil || c.dynClient == nil {
		return
	}
	if !c.multiKueueStockoutHoldEnabled && c.disabledStockoutHoldCleaned.Load() {
		return
	}
	now := c.now().UTC()
	anyPendingOrFailed := false
	probedAny := false
	for _, gvr := range []schema.GroupVersionResource{kueueLocalQueueV1Beta2GVR, kueueLocalQueueV1Beta1GVR} {
		list, err := listOptionalDynamicResource(ctx, c.dynClient, gvr)
		if err != nil {
			if !apierrors.IsNotFound(err) && !meta.IsNoMatchError(err) {
				anyPendingOrFailed = true
			}
			continue
		}
		probedAny = true
		if list == nil {
			continue
		}
		for i := range list.Items {
			lq := &list.Items[i]
			anns := lq.GetAnnotations()
			rawUntil := strings.TrimSpace(anns[annStockoutHoldUntil])
			if rawUntil == "" {
				continue
			}
			if c.multiKueueStockoutHoldEnabled {
				until, pErr := time.Parse(time.RFC3339, rawUntil)
				if pErr == nil && now.Before(until) {
					anyPendingOrFailed = true
					continue
				}
			}
			curStop, _, _ := unstructured.NestedString(lq.Object, "spec", "stopPolicy")
			lqCopy := lq.DeepCopy()
			prev := strings.TrimSpace(anns[annStockoutPrevStopPolicy])
			if prev == "" {
				prev = "None"
			}
			copyAnns := lqCopy.GetAnnotations()
			delete(copyAnns, annStockoutHoldUntil)
			delete(copyAnns, annStockoutPrevStopPolicy)
			if c.multiKueueStockoutHoldEnabled {
				if strings.TrimSpace(copyAnns[annStockoutHoldStreak]) != "" {
					copyAnns[annStockoutLastReleasedAt] = now.Format(time.RFC3339)
				}
			} else {
				delete(copyAnns, annStockoutHoldStreak)
				delete(copyAnns, annStockoutLastReleasedAt)
				delete(copyAnns, annStockoutPrevHoldDuration)
			}
			if len(copyAnns) == 0 {
				lqCopy.SetAnnotations(nil)
			} else {
				lqCopy.SetAnnotations(copyAnns)
			}
			trimmedCurStop := strings.TrimSpace(curStop)
			restored := prev
			if trimmedCurStop != "Hold" {
				restored = cmp.Or(trimmedCurStop, "None")
			} else {
				_ = unstructured.SetNestedField(lqCopy.Object, prev, "spec", "stopPolicy")
			}
			if _, uErr := c.dynClient.Resource(gvr).Namespace(lqCopy.GetNamespace()).Update(ctx, lqCopy, metav1.UpdateOptions{}); uErr == nil {
				c.log.Info("Released LocalQueue stockout hold",
					"localQueue", lqCopy.GetName(),
					"namespace", lqCopy.GetNamespace(),
					"restoredStopPolicy", restored,
					"holdFeatureEnabled", c.multiKueueStockoutHoldEnabled,
				)
			} else {
				anyPendingOrFailed = true
				remediationCmd := fmt.Sprintf(
					`kubectl patch localqueue -n %s %s --type=merge -p '{"metadata":{"annotations":{"%s":null,"%s":null}},"spec":{"stopPolicy":%q}}'`,
					lqCopy.GetNamespace(), lqCopy.GetName(), annStockoutHoldUntil, annStockoutPrevStopPolicy, restored,
				)
				warnKey := "stockout-hold-release:" + lqCopy.GetNamespace() + "/" + lqCopy.GetName()
				if c.allowRateLimitedWarning(warnKey, 5*time.Minute) {
					c.log.Error(uErr, "Failed to release expired LocalQueue stockout hold; remediate manually if LocalQueue update permission was removed",
						"localQueue", lqCopy.GetName(),
						"namespace", lqCopy.GetNamespace(),
						"remediation", remediationCmd,
					)
					if c.canEmitEvents() {
						baseCtx := ctx
						if baseCtx == nil {
							baseCtx = context.Background()
						}
						evCtx, cancelEv := context.WithTimeout(context.WithoutCancel(baseCtx), 5*time.Second)
						msg := fmt.Sprintf("Failed to release expired stockout hold on LocalQueue %s/%s (%v); remediate with: %s",
							lqCopy.GetNamespace(), lqCopy.GetName(), uErr, remediationCmd)
						c.emitEvent(evCtx, corev1.EventTypeWarning, events.ReasonStockoutHoldReleaseFailed, msg,
							events.RefFromUnstructured(lq, gvr.Group+"/"+gvr.Version, "LocalQueue"))
						cancelEv()
					}
				}
			}
		}
		if len(list.Items) > 0 && gvr == kueueLocalQueueV1Beta2GVR {
			break
		}
	}
	if !c.multiKueueStockoutHoldEnabled && probedAny && !anyPendingOrFailed {
		c.disabledStockoutHoldCleaned.Store(true)
	}
}

func (c *Controller) deactivateKueueWorkloadForMigration(ctx context.Context, dm desiredMigration) (matched bool, deactivated bool) {
	if c == nil || c.dynClient == nil {
		return false, false
	}
	for _, gvr := range []schema.GroupVersionResource{kueueWorkloadV1Beta2GVR, kueueWorkloadV1Beta1GVR} {
		list, err := c.dynClient.Resource(gvr).Namespace(dm.Namespace).List(ctx, metav1.ListOptions{})
		if err != nil {
			continue
		}
		if len(list.Items) == 0 {
			if gvr == kueueWorkloadV1Beta2GVR {
				return false, false
			}
			continue
		}
		for i := range list.Items {
			wl := list.Items[i].DeepCopy()
			if !matchesKueueWorkload(wl, dm) {
				continue
			}
			matched = true
			if active, found, _ := unstructured.NestedBool(wl.Object, "spec", "active"); found && !active {
				return true, true
			}
			_ = unstructured.SetNestedField(wl.Object, false, "spec", "active")
			if _, uErr := c.dynClient.Resource(gvr).Namespace(dm.Namespace).Update(ctx, wl, metav1.UpdateOptions{}); uErr == nil {
				c.log.Info("Deactivated Kueue Workload after terminal Hibernaut failure under fallback-policy=Fail",
					"workload", wl.GetName(),
					"namespace", dm.Namespace,
					"gvr", gvr.Version,
				)
				return true, true
			} else {
				c.log.Error(uErr, "Failed to set spec.active=false on Kueue Workload after terminal failure",
					"workload", wl.GetName(),
					"namespace", dm.Namespace,
				)
			}
		}
	}
	return matched, false
}

var rc15RequiredStatusSchemaKeys = []string{
	"crossCluster",
	"abandonedSnapshots",
	"gcFirstFailedAt",
	"hydratedStateUID",
	"activePodUID",
	"lastSnapshotCreatedAt",
	"previousSnapshotCreatedAt",
}

func isStatusFieldNonEmptyForCRDCheck(val interface{}) bool {
	switch v := val.(type) {
	case nil:
		return false
	case bool:
		return true
	case string:
		return strings.TrimSpace(v) != ""
	case []interface{}:
		return len(v) > 0
	case []string:
		return len(v) > 0
	default:
		return true
	}
}

func (c *Controller) detectAndWarnStaleCRDSchema(
	ctx context.Context,
	ns, name string,
	desiredStatus map[string]interface{},
	updated *unstructured.Unstructured,
) {
	if c == nil || updated == nil || len(desiredStatus) == 0 {
		return
	}
	gotStatus, _, _ := unstructured.NestedMap(updated.Object, "status")
	var dropped []string
	for _, k := range rc15RequiredStatusSchemaKeys {
		wantVal, hasWant := desiredStatus[k]
		if !hasWant || !isStatusFieldNonEmptyForCRDCheck(wantVal) {
			continue
		}
		if gotStatus == nil {
			dropped = append(dropped, k)
			continue
		}
		if _, exists := gotStatus[k]; !exists {
			dropped = append(dropped, k)
		}
	}
	if len(dropped) == 0 {
		return
	}

	warnKey := ns + "/" + name
	c.warnMu.Lock()
	if c.staleCRDWarned == nil {
		c.staleCRDWarned = make(map[string]time.Time)
	}
	now := c.now()
	if last, seen := c.staleCRDWarned[warnKey]; seen && now.Sub(last) < 10*time.Minute {
		c.warnMu.Unlock()
		return
	}
	c.staleCRDWarned[warnKey] = now
	c.warnMu.Unlock()

	msg := fmt.Sprintf(
		"Hibernaut %s/%s status write dropped fields %v on API server read-back due to an outdated CustomResourceDefinition schema (Helm v3 does not upgrade crds/ during helm upgrade); apply the current CRD immediately with: kubectl apply -f deploy/charts/gke-hibernaut/crds/hibernauts.yaml",
		ns, name, dropped,
	)
	c.log.Error(nil, "Detected stale Hibernaut CRD schema pruning controller status fields",
		"namespace", ns,
		"hibernaut", name,
		"droppedStatusFields", dropped,
		"remediation", "kubectl apply -f deploy/charts/gke-hibernaut/crds/hibernauts.yaml",
	)
	if c.canEmitEvents() {
		c.emitEvent(
			ctx,
			corev1.EventTypeWarning,
			events.ReasonStaleHibernautCRDSchema,
			msg,
			events.RefFromUnstructured(updated, "hibernaut.gke.io/v1alpha1", "Hibernaut"),
		)
	}
}

func (c *Controller) emitFallbackFailHaltedOnce(ctx context.Context, key, msg string, refs ...events.ObjectRef) {
	if !c.canEmitEvents() {
		return
	}
	c.warnMu.Lock()
	if c.fallbackFailHaltedWarned == nil {
		c.fallbackFailHaltedWarned = make(map[string]time.Time)
	}
	last, seen := c.fallbackFailHaltedWarned[key]
	now := c.now()
	if seen && now.Sub(last) < 10*time.Minute {
		c.warnMu.Unlock()
		return
	}
	c.fallbackFailHaltedWarned[key] = now
	c.warnMu.Unlock()
	c.emitEvent(ctx, corev1.EventTypeWarning, events.ReasonFallbackFailHalted, msg, refs...)
}

func (c *Controller) haltParentWorkloadOnTerminalFailure(ctx context.Context, sm *unstructured.Unstructured, dm desiredMigration, allDesired map[string]desiredMigration) {
	if c == nil || sm == nil || dm.Completed || dm.Suspended {
		return
	}
	failReason, _, _ := unstructured.NestedString(sm.Object, "status", "message")
	ownerRef := events.ObjectRef{APIVersion: dm.OwnerAPIVer, Kind: dm.WorkloadKind, Namespace: dm.Namespace, Name: dm.WorkloadName, UID: dm.OwnerUID}

	// FixedPodIdentity workloads (opt-in StatefulSet) and
	// multi-replica independent-tasks workloads (JobSet, Indexed Job) isolate
	// terminal failures per replica: mutatePod denies replacement pods for this failed
	// replica CR while healthy sibling replicas continue running uninterrupted.
	if dm.WorkloadKind == workload.KindStatefulSet {
		isoMsg := fmt.Sprintf("Isolated terminal Failed state on %s replica %s/%s under fallback-policy=Fail (%s); healthy sibling ordinals continue running",
			dm.WorkloadKind, dm.Namespace, dm.Name, cmp.Or(strings.TrimSpace(failReason), "checkpoint or restore failed"))
		c.emitFallbackFailHaltedOnce(ctx, dm.Namespace+"/"+dm.Name, isoMsg,
			events.RefFromUnstructured(sm, "hibernaut.gke.io/v1alpha1", "Hibernaut"),
			ownerRef,
		)
		return
	}

	if c.hasActiveIndependentSiblingReplica(ctx, dm, allDesired) {
		isoMsg := fmt.Sprintf("Isolated terminal Failed state on independent-tasks replica %s/%s of %s %s (%s); replacement pods for this replica are blocked while active sibling replicas continue",
			dm.Namespace, dm.Name, dm.WorkloadKind, dm.WorkloadName, cmp.Or(strings.TrimSpace(failReason), "checkpoint or restore failed"))
		c.emitFallbackFailHaltedOnce(ctx, dm.Namespace+"/"+dm.Name+"/isolated", isoMsg,
			events.RefFromUnstructured(sm, "hibernaut.gke.io/v1alpha1", "Hibernaut"),
			ownerRef,
		)
		return
	}

	haltMsg := fmt.Sprintf("Halting %s %s/%s via spec.suspend=true because Hibernaut entered terminal Failed phase under fallback-policy=Fail (%s)",
		dm.WorkloadKind, dm.Namespace, dm.WorkloadName, cmp.Or(strings.TrimSpace(failReason), "checkpoint or restore failed"))

	matchedKueue, kueueDeactivated := c.deactivateKueueWorkloadForMigration(ctx, dm)
	suspendedParent := false
	// Only mutate spec.suspend directly when either no Kueue Workload CR owns this workload
	// or Kueue deactivation (spec.active=false) succeeded, preventing admission-loop fights.
	if !matchedKueue || kueueDeactivated {
		switch dm.WorkloadKind {
		case workload.KindJobSet:
			if c.dynClient != nil {
				if js, err := c.dynClient.Resource(jobSetGVR).Namespace(dm.Namespace).Get(ctx, dm.WorkloadName, metav1.GetOptions{}); err == nil {
					if cur, _, _ := unstructured.NestedBool(js.Object, "spec", "suspend"); !cur {
						jsCopy := js.DeepCopy()
						_ = unstructured.SetNestedField(jsCopy.Object, true, "spec", "suspend")
						if _, uErr := c.dynClient.Resource(jobSetGVR).Namespace(dm.Namespace).Update(ctx, jsCopy, metav1.UpdateOptions{}); uErr == nil {
							suspendedParent = true
						}
					} else {
						suspendedParent = true
					}
				}
			}
		case workload.KindPyTorchJob:
			if c.dynClient != nil {
				if ptj, err := c.dynClient.Resource(pyTorchJobGVR).Namespace(dm.Namespace).Get(ctx, dm.WorkloadName, metav1.GetOptions{}); err == nil {
					if cur, _, _ := unstructured.NestedBool(ptj.Object, "spec", "runPolicy", "suspend"); !cur {
						ptjCopy := ptj.DeepCopy()
						_ = unstructured.SetNestedField(ptjCopy.Object, true, "spec", "runPolicy", "suspend")
						if _, uErr := c.dynClient.Resource(pyTorchJobGVR).Namespace(dm.Namespace).Update(ctx, ptjCopy, metav1.UpdateOptions{}); uErr == nil {
							suspendedParent = true
						}
					} else {
						suspendedParent = true
					}
				}
			}
		case workload.KindJob:
			if c.clientset != nil {
				if job, err := c.clientset.BatchV1().Jobs(dm.Namespace).Get(ctx, dm.WorkloadName, metav1.GetOptions{}); err == nil {
					if job.Spec.Suspend == nil || !*job.Spec.Suspend {
						jobCopy := job.DeepCopy()
						jobCopy.Spec.Suspend = ptr.To(true)
						if _, uErr := c.clientset.BatchV1().Jobs(dm.Namespace).Update(ctx, jobCopy, metav1.UpdateOptions{}); uErr == nil {
							suspendedParent = true
						}
					} else {
						suspendedParent = true
					}
				}
			}
		}
	}

	if suspendedParent || kueueDeactivated {
		c.log.Info("Halted parent workload after terminal Hibernaut failure under fallback-policy=Fail",
			"hibernaut", dm.Name,
			"namespace", dm.Namespace,
			"workloadKind", dm.WorkloadKind,
			"workloadName", dm.WorkloadName,
			"kueueDeactivated", kueueDeactivated,
			"suspendedParent", suspendedParent,
		)
		c.emitFallbackFailHaltedOnce(ctx, dm.Namespace+"/"+dm.Name, haltMsg,
			events.RefFromUnstructured(sm, "hibernaut.gke.io/v1alpha1", "Hibernaut"),
			events.ObjectRef{APIVersion: dm.OwnerAPIVer, Kind: dm.WorkloadKind, Namespace: dm.Namespace, Name: dm.WorkloadName, UID: dm.OwnerUID},
		)
	}
}

func (c *Controller) hasActiveIndependentSiblingReplica(ctx context.Context, dm desiredMigration, allDesired map[string]desiredMigration) bool {
	if c == nil || c.dynClient == nil || len(allDesired) <= 1 || dm.WorkloadName == "" {
		return false
	}
	isIndep := dm.Annotations[annIndependentTasks] == "true"
	siblingCount := 0
	for _, sib := range allDesired {
		if sib.Namespace == dm.Namespace && sib.WorkloadKind == dm.WorkloadKind && sib.WorkloadName == dm.WorkloadName {
			siblingCount++
			if sib.Annotations[annIndependentTasks] == "true" {
				isIndep = true
			}
		}
	}
	if !isIndep || siblingCount <= 1 {
		return false
	}
	for _, sib := range allDesired {
		if sib.Namespace != dm.Namespace || sib.WorkloadKind != dm.WorkloadKind || sib.WorkloadName != dm.WorkloadName || sib.Name == dm.Name {
			continue
		}
		if sib.Completed {
			continue
		}
		sibSM, err := c.getHibernautReadOnly(ctx, sib.Namespace, sib.Name)
		if err != nil {
			// Sibling CR not yet created or transiently unreadable -> treat sibling as still active.
			return true
		}
		sibPhase, _, _ := unstructured.NestedString(sibSM.Object, "status", "phase")
		if sibPhase != "Failed" && sibPhase != "Completed" {
			return true
		}
	}
	return false
}

func podMatchesMigration(p *corev1.Pod, smName string) bool {
	if p == nil || strings.TrimSpace(smName) == "" {
		return false
	}
	if p.Annotations != nil && p.Annotations[workload.AnnotationBypassed] == "true" {
		return false
	}
	smName = strings.TrimSpace(smName)
	if p.Labels != nil && strings.TrimSpace(p.Labels[workload.LabelMigration]) == smName {
		return true
	}
	if p.Annotations != nil {
		if strings.TrimSpace(p.Annotations[workload.LabelMigration]) == smName ||
			strings.TrimSpace(p.Annotations["hibernaut.gke.io/migration-name"]) == smName ||
			strings.TrimSpace(p.Annotations["hibernaut.gke.io/original-migration"]) == smName {
			return true
		}
	}
	if t, ok := workload.ResolvePodTarget(p); ok && t.HibernautName == smName {
		return true
	}
	return false
}

func podHasHardHostnameAntiAffinity(p *corev1.Pod) bool {
	if p == nil || p.Spec.Affinity == nil || p.Spec.Affinity.NodeAffinity == nil ||
		p.Spec.Affinity.NodeAffinity.RequiredDuringSchedulingIgnoredDuringExecution == nil {
		return false
	}
	for _, term := range p.Spec.Affinity.NodeAffinity.RequiredDuringSchedulingIgnoredDuringExecution.NodeSelectorTerms {
		for _, expr := range term.MatchExpressions {
			if expr.Key == "kubernetes.io/hostname" && expr.Operator == corev1.NodeSelectorOpNotIn && len(expr.Values) > 0 {
				return true
			}
		}
	}
	return false
}

func (c *Controller) listNamespaceEnabledPods(ctx context.Context, ns string) ([]corev1.Pod, error) {
	if c == nil {
		return nil, nil
	}
	if c.listersReady() {
		c.informersMu.RLock()
		lister := c.podLister
		synced := c.podInformerSynced
		c.informersMu.RUnlock()
		if lister != nil && synced != nil && synced() {
			sel := labels.SelectorFromSet(labels.Set{labelEnabled: "true"})
			ptrs, err := lister.Pods(ns).List(sel)
			if err == nil {
				out := make([]corev1.Pod, 0, len(ptrs))
				for _, p := range ptrs {
					if p != nil {
						out = append(out, *p.DeepCopy())
					}
				}
				return out, nil
			}
		}
	}
	kubeClient := c.clientset
	if kubeClient == nil {
		kubeClient = c.webhookKubeClient()
	}
	if kubeClient == nil {
		return nil, nil
	}
	list, err := kubeClient.CoreV1().Pods(ns).List(ctx, metav1.ListOptions{
		LabelSelector: labelEnabled + "=true",
	})
	if err != nil {
		return nil, err
	}
	return list.Items, nil
}

func (c *Controller) activeScheduledReplacementNode(ctx context.Context, ns, smName, excludeNode string) string {
	pods, err := c.listPodsForMigrationReadOnly(ctx, ns, smName)
	if err != nil {
		return ""
	}
	excludeNode = strings.TrimSpace(excludeNode)
	var bestPod *corev1.Pod
	for _, p := range pods {
		if p == nil ||
			p.DeletionTimestamp != nil ||
			p.Annotations["hibernaut.gke.io/disowned-on-preemption"] == "true" ||
			p.Status.Phase == corev1.PodSucceeded ||
			p.Status.Phase == corev1.PodFailed {
			continue
		}
		n := strings.TrimSpace(p.Spec.NodeName)
		if n == "" || (excludeNode != "" && n == excludeNode) || !podMatchesMigration(p, smName) {
			continue
		}
		if bestPod == nil || p.CreationTimestamp.After(bestPod.CreationTimestamp.Time) {
			bestPod = p
		}
	}
	if bestPod == nil {
		return ""
	}
	return strings.TrimSpace(bestPod.Spec.NodeName)
}

func (c *Controller) syncScheduledTargetNode(ctx context.Context, sm *unstructured.Unstructured, dm desiredMigration) *unstructured.Unstructured {
	if c == nil || c.clientset == nil || c.dynClient == nil || sm == nil || dm.Completed || dm.Suspended {
		return sm
	}
	initPhase, _, _ := unstructured.NestedString(sm.Object, "status", "phase")
	initPhase = strings.TrimSpace(initPhase)
	if initPhase == "Completed" || initPhase == "Failed" {
		return sm
	}
	pods, err := c.listPodsForMigrationReadOnly(ctx, dm.Namespace, dm.Name)
	if err != nil {
		return sm
	}
	var liveMatching []*corev1.Pod
	var bestPod *corev1.Pod
	for _, p := range pods {
		if p == nil ||
			p.DeletionTimestamp != nil ||
			isPodDisowned(p) ||
			p.Status.Phase == corev1.PodSucceeded ||
			p.Status.Phase == corev1.PodFailed {
			continue
		}
		if strings.TrimSpace(p.Spec.NodeName) == "" || !podMatchesMigration(p, dm.Name) {
			continue
		}
		liveMatching = append(liveMatching, p)
		if bestPod == nil || p.CreationTimestamp.After(bestPod.CreationTimestamp.Time) {
			bestPod = p
		}
	}
	if bestPod == nil {
		return sm
	}
	if bestPod.Status.Phase == corev1.PodRunning {
		c.maybeResetLocalQueueStockoutStreakOnPodRunning(ctx, dm, bestPod)
	}
	curPhaseCheck, _, _ := unstructured.NestedString(sm.Object, "status", "phase")
	if curPhaseCheck == "Migrating" || curPhaseCheck == "Pending" || curPhaseCheck == "Suspended" {
		updatedSM, expired, failClosed, _ := c.expireStaleSnapshotsIfNeeded(ctx, sm, dm.Namespace, bestPod, &dm, false)
		if updatedSM != nil {
			sm = updatedSM
		}
		if expired && failClosed {
			return sm
		}
	}
	targetNode := strings.TrimSpace(bestPod.Spec.NodeName)
	curPhase, _, _ := unstructured.NestedString(sm.Object, "status", "phase")
	curInProg, _, _ := unstructured.NestedString(sm.Object, "status", "inProgressSnapshotID")
	curCurrent, _, _ := unstructured.NestedString(sm.Object, "status", "currentNode")
	curTarget, _, _ := unstructured.NestedString(sm.Object, "status", "targetNode")
	curActivePod, _, _ := unstructured.NestedString(sm.Object, "status", "activePod")
	curActivePodUID, _, _ := unstructured.NestedString(sm.Object, "status", "activePodUID")
	curPhase = strings.TrimSpace(curPhase)
	if curPhase == "Completed" || curPhase == "Failed" {
		return sm
	}
	curInProg = strings.TrimSpace(curInProg)
	curCurrent = strings.TrimSpace(curCurrent)
	curTarget = strings.TrimSpace(curTarget)
	curActivePod = strings.TrimSpace(curActivePod)
	curActivePodUID = strings.TrimSpace(curActivePodUID)
	activeParallelSnap := false
	if curPhase == "Snapshotting" && curInProg != "" {
		if dl, hasDL := effectiveCaptureWatchdogDeadline(sm, 155*time.Second); !hasDL || c.now().Before(dl) {
			activeParallelSnap = true
		}
	}
	bestPodUID := strings.TrimSpace(string(bestPod.UID))
	bestIsUnrestoredPlaceholder := strings.TrimSpace(bestPod.Annotations[annRestoreFrom]) != "" &&
		bestPod.Annotations["hibernaut.gke.io/restored"] != "true"
	needActivePodUIDSync := !activeParallelSnap && bestPodUID != "" && curActivePod == bestPod.Name && curActivePodUID != bestPodUID &&
		(curActivePodUID == "" || curPhase != "Resumed") &&
		!(curPhase == "Resumed" && bestIsUnrestoredPlaceholder)
	needKindPodActiveSync := !activeParallelSnap && dm.WorkloadKind == workload.KindPod && curActivePod == "" && bestPod.Name != "" &&
		(curPhase == "" || curPhase == "Pending" || curPhase == "Running" || curPhase == "Running (ColdRestart)" || (curPhase == "Resumed" && !bestIsUnrestoredPlaceholder))
	needMigratingActivePodSync := !activeParallelSnap && len(liveMatching) == 1 && bestPod.Name != "" &&
		(curPhase == "Migrating" || curPhase == "Migrating (ColdRestart)" || curPhase == "Suspended") &&
		(curActivePod != bestPod.Name || (bestPodUID != "" && curActivePodUID != bestPodUID))
	if curTarget == targetNode && (activeParallelSnap || curCurrent == "" || curCurrent == targetNode) && !needActivePodUIDSync && !needKindPodActiveSync && !needMigratingActivePodSync {
		if curCurrent != "" && curCurrent == targetNode {
			sm = c.refreshActiveHolderGCAuthIfNeeded(ctx, c.dynClient, sm, curCurrent)
		} else if curCurrent == "" && curTarget == targetNode {
			sm = c.refreshActiveHolderGCAuthIfNeeded(ctx, c.dynClient, sm, curTarget)
		}
		return sm
	}
	hasOtherReachableLivePod := false
	for _, p := range liveMatching {
		if p.UID == bestPod.UID {
			continue
		}
		if c.isNodeReachableForRunningPod(ctx, strings.TrimSpace(p.Spec.NodeName), 20*time.Second) {
			hasOtherReachableLivePod = true
			break
		}
	}
	holderless := (curCurrent == "" && curTarget == "") || isHolderlessMigrationPhase(curPhase)
	if !holderless && hasOtherReachableLivePod && curCurrent != targetNode && curTarget != targetNode {
		return sm
	}
	smCopy := sm.DeepCopy()
	status, _, _ := unstructured.NestedMap(smCopy.Object, "status")
	if status == nil {
		status = map[string]interface{}{}
	}
	status["targetNode"] = targetNode
	// Preserve currentNode while the disowned source pod's node is still streaming an
	// active Snapshotting capture in parallel with the pending-restore destination pod;
	// casPromoteCommittedCapture clears currentNode on source departure.
	if !activeParallelSnap && curCurrent != "" && curCurrent != targetNode {
		status["currentNode"] = ""
	}
	if needKindPodActiveSync || needMigratingActivePodSync {
		status["activePod"] = bestPod.Name
		if bestPodUID != "" {
			status["activePodUID"] = bestPodUID
		} else {
			status["activePodUID"] = ""
		}
	} else if needActivePodUIDSync {
		status["activePodUID"] = bestPodUID
	}
	_ = unstructured.SetNestedMap(smCopy.Object, status, "status")
	if updated, uErr := c.dynClient.Resource(hibernautGVR).Namespace(dm.Namespace).UpdateStatus(ctx, smCopy, metav1.UpdateOptions{}); uErr == nil {
		if refreshed := c.persistAuthorizedGCOnHibernautWithClient(ctx, c.dynClient, dm.Namespace, dm.Name, targetNode, podRestoreFromSnapshotID(bestPod)); refreshed != nil {
			return refreshed
		}
		if refreshed, gErr := c.dynClient.Resource(hibernautGVR).Namespace(dm.Namespace).Get(ctx, dm.Name, metav1.GetOptions{}); gErr == nil && refreshed != nil {
			return refreshed
		}
		return updated
	}
	return sm
}

func podHasRelaxableHardHostnameAntiAffinity(p *corev1.Pod, hardKeep []string) bool {
	if p == nil || p.Spec.Affinity == nil || p.Spec.Affinity.NodeAffinity == nil ||
		p.Spec.Affinity.NodeAffinity.RequiredDuringSchedulingIgnoredDuringExecution == nil {
		return false
	}
	keepSet := make(map[string]bool, len(hardKeep))
	for _, n := range hardKeep {
		if t := strings.TrimSpace(n); t != "" {
			keepSet[t] = true
		}
	}
	for _, term := range p.Spec.Affinity.NodeAffinity.RequiredDuringSchedulingIgnoredDuringExecution.NodeSelectorTerms {
		for _, expr := range term.MatchExpressions {
			if expr.Key == "kubernetes.io/hostname" && expr.Operator == corev1.NodeSelectorOpNotIn {
				for _, v := range expr.Values {
					if vt := strings.TrimSpace(v); vt != "" && !keepSet[vt] {
						return true
					}
				}
			}
		}
	}
	return false
}

// stuckPendingPodIsUnscheduled reports whether pod is still the unscheduled, Pending,
// non-terminating Pod with UID uid (any UID when uid is empty) that a stuck-Pending
// recovery path decided to recreate.
func stuckPendingPodIsUnscheduled(pod *corev1.Pod, uid types.UID) bool {
	return pod != nil &&
		(uid == "" || pod.UID == uid) &&
		pod.DeletionTimestamp == nil &&
		strings.TrimSpace(pod.Spec.NodeName) == "" &&
		pod.Status.Phase == corev1.PodPending
}

// podUnschedulableFor returns how long Pod p has been PodScheduled=False with reason
// Unschedulable, and whether that is at least minDur. When fallbackToCreation is set, a
// zero LastTransitionTime falls back to the Pod creationTimestamp.
func podUnschedulableFor(p *corev1.Pod, now time.Time, minDur time.Duration, fallbackToCreation bool) (time.Duration, bool) {
	if p == nil {
		return 0, false
	}
	for _, cond := range p.Status.Conditions {
		if cond.Type != corev1.PodScheduled || cond.Status != corev1.ConditionFalse || cond.Reason != corev1.PodReasonUnschedulable {
			continue
		}
		since := cond.LastTransitionTime.Time
		if since.IsZero() && fallbackToCreation && !p.CreationTimestamp.IsZero() {
			since = p.CreationTimestamp.Time
		}
		if since.IsZero() || now.Before(since) {
			return 0, false
		}
		waited := now.Sub(since)
		return waited, waited >= minDur
	}
	return 0, false
}

const (
	// pendingRecreateReasonAntiAffinity is the status.pendingRecreateReason recorded by
	// checkPendingAntiAffinityRelaxation.
	pendingRecreateReasonAntiAffinity = "AntiAffinityRelaxation"
	// pendingRecreateReasonIncompatibleAccel is the status.pendingRecreateReason recorded by
	// checkPendingIncompatibleAcceleratorFallback.
	pendingRecreateReasonIncompatibleAccel = reasonIncompatibleAcceleratorFallback
	// stuckPendingRecreateTimeout bounds one disown-then-delete sequence, which runs on a
	// context detached from leader-election cancellation.
	stuckPendingRecreateTimeout = 30 * time.Second
)

// stuckPendingRecreateResult is the outcome of one attempt to remove a stuck Pending
// replacement Pod so that its workload controller recreates it.
type stuckPendingRecreateResult int

const (
	// stuckPendingRecreateRetry means the Pod was not removed yet (a disown or delete call
	// failed, the Pod was re-adopted, or the bounded timeout expired). The caller keeps
	// status.pendingRecreatePodUID and the next reconcile retries.
	stuckPendingRecreateRetry stuckPendingRecreateResult = iota
	// stuckPendingRecreateDone means the Pod was deleted, is already being deleted, or is gone.
	stuckPendingRecreateDone
	// stuckPendingRecreateKept means the Pod is intentionally kept: it was scheduled while
	// still owned on the anti-affinity path, it already terminated, or no workload
	// controller would recreate it.
	stuckPendingRecreateKept
)

// stuckPendingRecreateTarget identifies a stuck Pending replacement Pod being recreated.
type stuckPendingRecreateTarget struct {
	ns      string
	smName  string
	podName string
	podUID  types.UID
	// reason is pendingRecreateReasonAntiAffinity, pendingRecreateReasonIncompatibleAccel, or DisownedSweep.
	reason string
	// gracePeriodSeconds is passed to Pods.Delete for unscheduled Pods; nil keeps the API server default.
	// Bound Pods (Spec.NodeName != "") always use nil regardless of this field.
	gracePeriodSeconds *int64
	// sm is the optional Hibernaut CR for staleness and active-capture sweep guards.
	sm *unstructured.Unstructured
}

func newStuckPendingRecreateTargetWithSM(dm desiredMigration, sm *unstructured.Unstructured, pod *corev1.Pod, reason string) stuckPendingRecreateTarget {
	t := stuckPendingRecreateTarget{ns: dm.Namespace, smName: dm.Name, reason: reason, sm: sm}
	if pod != nil {
		t.podName, t.podUID = pod.Name, pod.UID
	}
	if reason != pendingRecreateReasonIncompatibleAccel && (pod == nil || strings.TrimSpace(pod.Spec.NodeName) == "") {
		grace := int64(0)
		t.gracePeriodSeconds = &grace
	}
	return t
}

func newStuckPendingRecreateTarget(dm desiredMigration, pod *corev1.Pod, reason string) stuckPendingRecreateTarget {
	return newStuckPendingRecreateTargetWithSM(dm, nil, pod, reason)
}

func podHasJobTrackingFinalizer(pod *corev1.Pod) bool {
	return pod != nil && slices.Contains(pod.Finalizers, workload.JobTrackingFinalizer)
}

// podDisownedForStuckPendingRecreate reports whether pod is a stuck Pending replacement Pod
// that hibernaut-controller already disowned in order to recreate it: it carries
// hibernaut.gke.io/disowned-reason: stuck-pending-recreate and has no controller owner. A
// Pod that its workload controller re-adopted is owned again and never matches.
func podDisownedForStuckPendingRecreate(pod *corev1.Pod) bool {
	return pod != nil &&
		pod.Annotations[workload.AnnotationDisownedReason] == workload.DisownedReasonStuckPendingRecreate &&
		metav1.GetControllerOfNoCopy(pod) == nil
}

// podRecreatableByController reports whether deleting pod makes its workload controller
// create a replacement, or pod is an orphan that an earlier recovery already disowned (its
// controller already replaced it). Standalone workload-key Pods and every other Pod without
// a controller owner are never deleted, because nothing would recreate them.
func podRecreatableByController(pod *corev1.Pod) bool {
	return pod != nil && (metav1.GetControllerOfNoCopy(pod) != nil || podDisownedForStuckPendingRecreate(pod))
}

func podHasStaleDisownMarkers(pod *corev1.Pod) bool {
	return pod != nil &&
		(pod.Annotations[workload.AnnotationDisownedReason] != "" ||
			pod.Annotations[workload.AnnotationDisownedOnPreemption] != "" ||
			pod.Annotations[workload.AnnotationOriginalMigration] != "")
}

// clearStaleDisownMarkersOnOwnedPod strips hibernaut.gke.io/disowned-reason,
// hibernaut.gke.io/disowned-on-preemption, and hibernaut.gke.io/original-migration from an
// owned Pod (for example, after a manualSelector Job re-adopted a disowned Pod) and restores
// hibernaut.gke.io/enabled: "true" when disown stripped it on a non-bypassed Pod of smName,
// using RV-preconditioned Pods.Update with Conflict retry while verifying on every read that
// the Pod still has a controller owner. It is a zero-write no-op when the Pod has no
// stale disown annotations or is no longer controller-owned.
func (c *Controller) clearStaleDisownMarkersOnOwnedPod(ctx context.Context, ns, smName, podName string, expectedUID types.UID, initial *corev1.Pod) *corev1.Pod {
	if c == nil || c.clientset == nil || ns == "" || podName == "" {
		return initial
	}
	if initial != nil && (!podHasStaleDisownMarkers(initial) || metav1.GetControllerOfNoCopy(initial) == nil || initial.DeletionTimestamp != nil) {
		return initial
	}
	pods := c.clientset.CoreV1().Pods(ns)
	cur := initial
	for attempt := 0; attempt < 3; attempt++ {
		if attempt > 0 || cur == nil {
			latest, err := pods.Get(ctx, podName, metav1.GetOptions{})
			if err != nil || latest == nil {
				return cur
			}
			cur = latest
		}
		if (expectedUID != "" && cur.UID != expectedUID) || cur.DeletionTimestamp != nil || metav1.GetControllerOfNoCopy(cur) == nil {
			return cur
		}
		if !podHasStaleDisownMarkers(cur) {
			return cur
		}
		belongsToMigration := smName != "" && podMatchesMigration(cur, smName)
		upd := cur.DeepCopy()
		delete(upd.Annotations, workload.AnnotationDisownedReason)
		delete(upd.Annotations, workload.AnnotationDisownedOnPreemption)
		delete(upd.Annotations, workload.AnnotationOriginalMigration)
		if len(upd.Annotations) == 0 {
			upd.Annotations = nil
		}
		_, hasEnabledLabel := upd.Labels[labelEnabled]
		if belongsToMigration &&
			cur.Annotations["hibernaut.gke.io/injected"] == "true" &&
			cur.Annotations[workload.AnnotationBypassed] != "true" &&
			!hasEnabledLabel {
			if upd.Labels == nil {
				upd.Labels = make(map[string]string, 1)
			}
			upd.Labels[labelEnabled] = "true"
		}
		updated, uErr := pods.Update(ctx, upd, metav1.UpdateOptions{})
		if uErr == nil {
			if updated != nil {
				return updated
			}
			return upd
		}
		if !apierrors.IsConflict(uErr) {
			return cur
		}
	}
	return cur
}

// isIncompatibleAccelRetryStale reports whether an owned target Pod of an
// IncompatibleAcceleratorFallback pendingRecreate intent should be kept rather than killed:
// either status.lastSnapshotID advanced since the fallback intent was recorded, or the Pod
// has been Running or Ready for longer than effectiveIncompatibleAccelRetryMaxRunningAge().
func (c *Controller) isIncompatibleAccelRetryStale(sm *unstructured.Unstructured, pod *corev1.Pod, now time.Time) bool {
	if pod == nil || metav1.GetControllerOfNoCopy(pod) == nil || podDisownedForStuckPendingRecreate(pod) {
		return false
	}
	if sm != nil {
		curSnap, _, _ := unstructured.NestedString(sm.Object, "status", "lastSnapshotID")
		curSnap = strings.TrimSpace(curSnap)
		podRestoreFrom := strings.TrimSpace(strings.TrimPrefix(strings.TrimSpace(pod.Annotations[annRestoreFrom]), pendingRestorePrefix))
		if curSnap != "" && curSnap != podRestoreFrom {
			return true
		}
	}
	maxAge := c.effectiveIncompatibleAccelRetryMaxRunningAge()
	if maxAge <= 0 {
		return false
	}
	for _, cond := range pod.Status.Conditions {
		if cond.Type == corev1.PodReady && cond.Status == corev1.ConditionTrue && !cond.LastTransitionTime.IsZero() && now.Sub(cond.LastTransitionTime.Time) > maxAge {
			return true
		}
	}
	if pod.Status.Phase == corev1.PodRunning {
		if pod.Status.StartTime != nil && !pod.Status.StartTime.IsZero() && now.Sub(pod.Status.StartTime.Time) > maxAge {
			return true
		}
		for i := range pod.Status.ContainerStatuses {
			if r := pod.Status.ContainerStatuses[i].State.Running; r != nil && !r.StartedAt.IsZero() && now.Sub(r.StartedAt.Time) > maxAge {
				return true
			}
		}
	}
	return false
}

func sweepShouldSkipPodForHibernaut(sm *unstructured.Unstructured, pod *corev1.Pod) bool {
	if sm == nil || pod == nil {
		return false
	}
	activePod, _, _ := unstructured.NestedString(sm.Object, "status", "activePod")
	if strings.TrimSpace(activePod) != "" && pod.Name == strings.TrimSpace(activePod) {
		return true
	}
	inProg, _, _ := unstructured.NestedString(sm.Object, "status", "inProgressSnapshotID")
	if strings.TrimSpace(inProg) != "" && strings.TrimSpace(pod.Spec.NodeName) != "" && pod.Status.Phase == corev1.PodRunning {
		return true
	}
	return false
}

// stuckPendingPodDeleteOpts returns Pods.Delete options with UID and ResourceVersion
// preconditions taken from pod, the live object read right before the delete, so
// kube-apiserver rejects the delete if the Pod changed in between (for example, if
// kube-scheduler bound it or job-controller re-adopted it). Whenever the live Pod is bound
// to a node (Spec.NodeName != ""), GracePeriodSeconds is forced to nil (the API server
// default grace, never 0) so kubelet tears down the container cleanly without a GPU
// double-allocation window.
func stuckPendingPodDeleteOpts(pod *corev1.Pod, gracePeriodSeconds *int64) metav1.DeleteOptions {
	effectiveGrace := gracePeriodSeconds
	if pod != nil && strings.TrimSpace(pod.Spec.NodeName) != "" {
		effectiveGrace = nil
	}
	delOpts := metav1.DeleteOptions{GracePeriodSeconds: effectiveGrace}
	var pre metav1.Preconditions
	if pod.UID != "" {
		uid := pod.UID
		pre.UID = &uid
	}
	if pod.ResourceVersion != "" {
		rv := pod.ResourceVersion
		pre.ResourceVersion = &rv
	}
	if pre.UID != nil || pre.ResourceVersion != nil {
		delOpts.Preconditions = &pre
	}
	return delOpts
}

// logStuckPendingRecreateRetry logs, at most once per minute per Pod, that a stuck Pending
// replacement Pod was not removed yet and that status.pendingRecreatePodUID keeps the intent.
func (c *Controller) logStuckPendingRecreateRetry(t stuckPendingRecreateTarget, why string, err error) {
	if c == nil || !c.allowRateLimitedWarning("pending-recreate-retry:"+t.ns+"/"+t.smName+"/"+t.podName, time.Minute) {
		return
	}
	kv := []interface{}{"hibernaut", t.smName, "namespace", t.ns, "pod", t.podName, "pendingRecreateReason", t.reason, "why", why}
	if err != nil {
		kv = append(kv, "error", err.Error())
	}
	c.log.Info("Stuck Pending replacement pod not removed yet; status.pendingRecreatePodUID keeps the intent and the next reconcile retries", kv...)
}

// removeStuckPendingReplacementPod removes the stuck Pending replacement Pod t after the
// caller persisted the relaxed or fallback decision together with
// status.pendingRecreatePodUID, so the Pod that the workload controller creates next is
// admitted with that state (mutatePod reads Hibernaut.status live). The whole sequence runs
// on a context detached from ctx cancellation and bounded by stuckPendingRecreateTimeout, so
// a leader handover or ctx cancel cannot stop it between the disown and the delete. It
// returns the outcome and the last live Pod it read (nil when none).
//
// The deletion mechanics are keyed on the actual cause of the spurious
// Job.status.failed: the batch.kubernetes.io/job-tracking finalizer keeps a deleted
// unscheduled Pod alive long enough for PodGC (gcUnscheduledTerminating) to mark it Failed,
// and job-controller then counts it against spec.backoffLimit. A Pod that carries
// job-tracking is therefore disowned first with the two-phase disownPodMetadataOnlyIf
// (Phase 1 strips OwnerReferences and controller labels, keeps every finalizer, and stamps
// hibernaut.gke.io/disowned-reason: stuck-pending-recreate; parent Job wakeup; watch flush;
// Phase 2 removes job-tracking) and deleted only while it is still disowned. Every other
// controller-owned Pod (StatefulSet, PyTorchJob training-operator, or any Pod without
// job-tracking) is deleted directly. Both deletes carry UID and ResourceVersion
// preconditions from a live read. A Pod without a controller owner that hibernaut never
// disowned is never deleted.
func (c *Controller) removeStuckPendingReplacementPod(ctx context.Context, t stuckPendingRecreateTarget) (stuckPendingRecreateResult, *corev1.Pod) {
	if c == nil || c.clientset == nil || t.ns == "" || t.podName == "" {
		return stuckPendingRecreateRetry, nil
	}
	rctx, cancel := context.WithTimeout(context.WithoutCancel(ctx), stuckPendingRecreateTimeout)
	defer cancel()
	pods := c.clientset.CoreV1().Pods(t.ns)
	cur, err := pods.Get(rctx, t.podName, metav1.GetOptions{})
	if err != nil {
		if apierrors.IsNotFound(err) {
			return stuckPendingRecreateDone, nil
		}
		c.logStuckPendingRecreateRetry(t, "reading the Pod failed", err)
		return stuckPendingRecreateRetry, nil
	}
	if (t.podUID != "" && cur.UID != t.podUID) || cur.DeletionTimestamp != nil {
		return stuckPendingRecreateDone, cur
	}
	if podDisownedForStuckPendingRecreate(cur) {
		// An earlier, interrupted attempt already disowned it and its workload controller
		// already created the replacement, so it is deleted even if it got bound since.
		return c.deleteDisownedStuckPendingPod(rctx, t, cur.UID), cur
	}
	if metav1.GetControllerOfNoCopy(cur) == nil {
		return stuckPendingRecreateKept, cur
	}
	if cur.Status.Phase == corev1.PodSucceeded || cur.Status.Phase == corev1.PodFailed {
		cur = c.clearStaleDisownMarkersOnOwnedPod(rctx, t.ns, t.smName, t.podName, cur.UID, cur)
		return stuckPendingRecreateKept, cur
	}
	if t.reason != pendingRecreateReasonIncompatibleAccel && !stuckPendingPodIsUnscheduled(cur, cur.UID) {
		// AntiAffinityRelaxation: kube-scheduler bound the still-owned Pod, which was the goal.
		// IncompatibleAcceleratorFallback already committed the fallback (lastSnapshotID was
		// cleared or the Hibernaut Failed), so its Pod is recreated even if it got bound.
		cur = c.clearStaleDisownMarkersOnOwnedPod(rctx, t.ns, t.smName, t.podName, cur.UID, cur)
		return stuckPendingRecreateKept, cur
	}
	if t.reason == pendingRecreateReasonIncompatibleAccel && c.isIncompatibleAccelRetryStale(t.sm, cur, c.now()) {
		cur = c.clearStaleDisownMarkersOnOwnedPod(rctx, t.ns, t.smName, t.podName, cur.UID, cur)
		return stuckPendingRecreateKept, cur
	}
	if rctx.Err() != nil {
		c.logStuckPendingRecreateRetry(t, "the bounded recreate timeout expired", rctx.Err())
		return stuckPendingRecreateRetry, cur
	}
	if !podHasJobTrackingFinalizer(cur) {
		return c.deleteStuckPendingPodDirectly(rctx, t, cur), cur
	}
	uid := cur.UID
	precondition := func(p *corev1.Pod) bool {
		if p == nil || p.UID != uid || p.DeletionTimestamp != nil {
			return false
		}
		return t.reason == pendingRecreateReasonIncompatibleAccel || stuckPendingPodIsUnscheduled(p, uid)
	}
	disowned, _, fixedIdentity := c.disownPodMetadataOnlyIf(rctx, t.ns, t.podName, uid, false, precondition, workload.DisownedReasonStuckPendingRecreate)
	if !disowned {
		latest, gErr := pods.Get(rctx, t.podName, metav1.GetOptions{})
		switch {
		case apierrors.IsNotFound(gErr):
			return stuckPendingRecreateDone, nil
		case gErr != nil:
			c.logStuckPendingRecreateRetry(t, "the disown did not complete and re-reading the Pod failed", gErr)
			return stuckPendingRecreateRetry, cur
		case latest.UID != uid || latest.DeletionTimestamp != nil:
			return stuckPendingRecreateDone, latest
		case podDisownedForStuckPendingRecreate(latest):
			// Phase 1 persisted but Phase 2 did not: the Pod is already an orphan that its
			// workload controller replaced, so finish it now.
			return c.deleteDisownedStuckPendingPod(rctx, t, uid), latest
		case metav1.GetControllerOfNoCopy(latest) == nil:
			// Another actor (for example, hibernaut-agent mid-capture on preemption) disowned
			// the Pod without the stuck-pending-recreate marker; keep it undisturbed.
			return stuckPendingRecreateKept, latest
		case t.reason != pendingRecreateReasonIncompatibleAccel && !stuckPendingPodIsUnscheduled(latest, uid):
			latest = c.clearStaleDisownMarkersOnOwnedPod(rctx, t.ns, t.smName, t.podName, latest.UID, latest)
			return stuckPendingRecreateKept, latest
		case t.reason == pendingRecreateReasonIncompatibleAccel && c.isIncompatibleAccelRetryStale(t.sm, latest, c.now()):
			latest = c.clearStaleDisownMarkersOnOwnedPod(rctx, t.ns, t.smName, t.podName, latest.UID, latest)
			return stuckPendingRecreateKept, latest
		}
		latest = c.clearStaleDisownMarkersOnOwnedPod(rctx, t.ns, t.smName, t.podName, latest.UID, latest)
		c.logStuckPendingRecreateRetry(t, "the disown from its workload controller did not complete", nil)
		return stuckPendingRecreateRetry, latest
	}
	if fixedIdentity {
		// Never true for a Pod carrying job-tracking; kept so a FixedPodIdentity Pod is never orphaned.
		latest, gErr := pods.Get(rctx, t.podName, metav1.GetOptions{})
		if gErr != nil || latest.UID != uid {
			return stuckPendingRecreateRetry, cur
		}
		return c.deleteStuckPendingPodDirectly(rctx, t, latest), latest
	}
	sleepDisownWatchFlush(rctx)
	return c.deleteDisownedStuckPendingPod(rctx, t, uid), cur
}

// deleteStuckPendingPodDirectly deletes a controller-owned stuck Pending Pod that does not
// carry batch.kubernetes.io/job-tracking (StatefulSet, PyTorchJob training-operator, and
// other controllers that do no failure accounting for a deleted Pending Pod and recreate it,
// often under the same deterministic name), with UID and ResourceVersion preconditions from
// the live read pod.
func (c *Controller) deleteStuckPendingPodDirectly(ctx context.Context, t stuckPendingRecreateTarget, pod *corev1.Pod) stuckPendingRecreateResult {
	err := c.clientset.CoreV1().Pods(t.ns).Delete(ctx, pod.Name, stuckPendingPodDeleteOpts(pod, t.gracePeriodSeconds))
	if err == nil || apierrors.IsNotFound(err) {
		return stuckPendingRecreateDone
	}
	c.logStuckPendingRecreateRetry(t, "deleting the Pod failed", err)
	return stuckPendingRecreateRetry
}

// deleteDisownedStuckPendingPod deletes a stuck replacement Pod that was disowned for
// recreation. Right before every delete attempt it re-reads the Pod and re-checks that it is
// still disowned: a Pod that its workload controller re-adopted (for example, a Job
// with manualSelector whose selector labels Phase 1 does not strip) is never deleted while
// owned, and the next reconcile retries the disown. It finishes an interrupted Phase 2
// (job-tracking removal) on a best-effort basis; job-controller no longer owns the orphan,
// so it never counts it even if that finalizer is still present. The delete carries UID
// and ResourceVersion preconditions from the re-read, and the Pod is deleted even if
// kube-scheduler bound it after the disown, because its workload controller already created
// the replacement and it would otherwise run as an untracked duplicate of the workload.
func (c *Controller) deleteDisownedStuckPendingPod(ctx context.Context, t stuckPendingRecreateTarget, uid types.UID) stuckPendingRecreateResult {
	pods := c.clientset.CoreV1().Pods(t.ns)
	for attempt := 0; attempt < 3; attempt++ {
		if ctx.Err() != nil {
			c.logStuckPendingRecreateRetry(t, "the bounded recreate timeout expired", ctx.Err())
			return stuckPendingRecreateRetry
		}
		cur, err := pods.Get(ctx, t.podName, metav1.GetOptions{})
		if err != nil {
			if apierrors.IsNotFound(err) {
				return stuckPendingRecreateDone
			}
			c.logStuckPendingRecreateRetry(t, "re-reading the disowned Pod failed", err)
			return stuckPendingRecreateRetry
		}
		if (uid != "" && cur.UID != uid) || cur.DeletionTimestamp != nil {
			return stuckPendingRecreateDone
		}
		if !podDisownedForStuckPendingRecreate(cur) {
			if metav1.GetControllerOfNoCopy(cur) != nil {
				_ = c.clearStaleDisownMarkersOnOwnedPod(ctx, t.ns, t.smName, t.podName, cur.UID, cur)
			}
			c.logStuckPendingRecreateRetry(t, "the Pod was re-adopted by its workload controller after the disown, so it is not deleted while owned", nil)
			return stuckPendingRecreateRetry
		}
		if t.reason == "DisownedSweep" && sweepShouldSkipPodForHibernaut(t.sm, cur) {
			return stuckPendingRecreateKept
		}
		if podHasJobTrackingFinalizer(cur) {
			stripped := cur.DeepCopy()
			if workload.StripJobTrackingFinalizer(stripped) {
				updated, uErr := pods.Update(ctx, stripped, metav1.UpdateOptions{})
				switch {
				case uErr == nil && updated != nil:
					cur = updated
				case apierrors.IsNotFound(uErr):
					return stuckPendingRecreateDone
				case apierrors.IsConflict(uErr):
					continue
				}
			}
		}
		if !stuckPendingPodIsUnscheduled(cur, uid) {
			c.log.Info("Deleting disowned replacement pod that changed after it was disowned; its workload controller already created a replacement",
				"hibernaut", t.smName, "namespace", t.ns, "pod", t.podName, "node", cur.Spec.NodeName, "phase", string(cur.Status.Phase))
		}
		dErr := pods.Delete(ctx, t.podName, stuckPendingPodDeleteOpts(cur, t.gracePeriodSeconds))
		if dErr == nil || apierrors.IsNotFound(dErr) {
			return stuckPendingRecreateDone
		}
		if apierrors.IsConflict(dErr) {
			continue
		}
		c.logStuckPendingRecreateRetry(t, "deleting the disowned Pod failed", dErr)
		return stuckPendingRecreateRetry
	}
	c.logStuckPendingRecreateRetry(t, "the disowned Pod kept changing", nil)
	return stuckPendingRecreateRetry
}

// pendingRecreateIntent returns status.pendingRecreatePodUID and status.pendingRecreateReason.
func pendingRecreateIntent(sm *unstructured.Unstructured) (types.UID, string) {
	if sm == nil {
		return "", ""
	}
	uid, _, _ := unstructured.NestedString(sm.Object, "status", "pendingRecreatePodUID")
	reason, _, _ := unstructured.NestedString(sm.Object, "status", "pendingRecreateReason")
	return types.UID(strings.TrimSpace(uid)), strings.TrimSpace(reason)
}

// finishPendingRecreate clears status.pendingRecreatePodUID and status.pendingRecreateReason
// once res reports that the Pod was removed or intentionally kept. It re-reads the live
// Hibernaut on conflicts, never clears a newer intent recorded for another Pod, and returns
// the latest Hibernaut it observed.
func (c *Controller) finishPendingRecreate(ctx context.Context, sm *unstructured.Unstructured, podUID types.UID, res stuckPendingRecreateResult) *unstructured.Unstructured {
	if c == nil || c.dynClient == nil || sm == nil || podUID == "" || res == stuckPendingRecreateRetry {
		return sm
	}
	ns, name, smUID := sm.GetNamespace(), sm.GetName(), sm.GetUID()
	c.clearPendingRecreateBackoff(ns + "/" + name)
	cur := sm
	for attempt := 0; attempt < 3; attempt++ {
		if attempt > 0 {
			latest, err := c.dynClient.Resource(hibernautGVR).Namespace(ns).Get(ctx, name, metav1.GetOptions{})
			if err != nil || latest == nil || (smUID != "" && latest.GetUID() != "" && latest.GetUID() != smUID) {
				return sm
			}
			cur = latest
		}
		if curUID, _ := pendingRecreateIntent(cur); curUID != podUID {
			return cur
		}
		obj := cur.DeepCopy()
		status, _, _ := unstructured.NestedMap(obj.Object, "status")
		if status == nil {
			return cur
		}
		delete(status, "pendingRecreatePodUID")
		delete(status, "pendingRecreateReason")
		_ = unstructured.SetNestedMap(obj.Object, status, "status")
		updated, err := c.dynClient.Resource(hibernautGVR).Namespace(ns).UpdateStatus(ctx, obj, metav1.UpdateOptions{})
		if err == nil && updated != nil {
			return updated
		}
		if !apierrors.IsConflict(err) {
			return cur
		}
	}
	return sm
}

// listPodsForMigrationIncludingDisowned lists the Pods of Hibernaut ns/smName including Pods
// disowned from their workload controller, which lose hibernaut.gke.io/enabled but keep (or
// are backfilled with) hibernaut.gke.io/migration. The informer byMigration index covers
// both; without it, the hibernaut.gke.io/enabled=true list is merged with a
// hibernaut.gke.io/migration=<smName> list, and either list failing fails the call.
func (c *Controller) listPodsForMigrationIncludingDisowned(ctx context.Context, ns, smName string) ([]*corev1.Pod, error) {
	ns, smName = strings.TrimSpace(ns), strings.TrimSpace(smName)
	if c == nil || ns == "" || smName == "" {
		return nil, nil
	}
	if c.listersReady() {
		c.informersMu.RLock()
		indexer := c.podIndexer
		synced := c.podInformerSynced
		c.informersMu.RUnlock()
		if indexer != nil && synced != nil && synced() {
			return c.listPodsForMigrationReadOnly(ctx, ns, smName)
		}
	}
	out, err := c.listPodsForMigrationReadOnly(ctx, ns, smName)
	if err != nil || c.clientset == nil {
		return out, err
	}
	list, err := c.clientset.CoreV1().Pods(ns).List(ctx, metav1.ListOptions{LabelSelector: workload.LabelMigration + "=" + smName})
	if err != nil {
		return nil, err
	}
	seen := make(map[types.UID]bool, len(out))
	for _, p := range out {
		if p != nil {
			seen[p.UID] = true
		}
	}
	for i := range list.Items {
		p := &list.Items[i]
		if !seen[p.UID] && podMatchesMigration(p, smName) {
			seen[p.UID] = true
			out = append(out, p)
		}
	}
	return out, nil
}

func (c *Controller) recordPendingRecreateRetryAndMaybeWarn(ctx context.Context, sm *unstructured.Unstructured, dm desiredMigration, pod *corev1.Pod, podUID types.UID, reason string) {
	if c == nil || sm == nil || podUID == "" {
		return
	}
	migKey := dm.Namespace + "/" + dm.Name
	failures, delay := c.recordPendingRecreateBackoff(migKey, sm.GetUID(), podUID, c.now())
	if failures < pendingRecreateWarnAfterFailures || !c.canEmitEvents() {
		return
	}
	if !c.allowRateLimitedWarning("pending-recreate-warn:"+migKey+"/"+string(podUID), 10*time.Minute) {
		return
	}
	podName := string(podUID)
	if pod != nil && pod.Name != "" {
		podName = pod.Name
	}
	msg := fmt.Sprintf("Replacement Pod %s/%s recorded in status.pendingRecreatePodUID (%s) could not be removed after %d attempts (for example, manualSelector re-adoption or apiserver contention); backing off retries (%s next delay)",
		dm.Namespace, podName, reason, failures, delay.Round(time.Second))
	var refs []events.ObjectRef
	refs = append(refs, events.RefFromUnstructured(sm, "hibernaut.gke.io/v1alpha1", "Hibernaut"))
	if pod != nil && pod.Name != "" {
		refs = append(refs, events.RefFromPod(pod))
	}
	c.emitEvent(ctx, corev1.EventTypeWarning, reasonPendingPodRecreateRetrying, msg, refs...)
}

// retryPendingRecreate resumes the stuck-Pending recreation recorded in
// status.pendingRecreatePodUID. It finds that Pod by UID among the
// migration's Pods (owned or ownerless): a Pod that is gone clears the intent immediately,
// an owned Pod that already settled as Kept (scheduled on AntiAffinityRelaxation, terminal,
// or stale on IncompatibleAcceleratorFallback) clears stale disown markers and the intent
// without waiting for retry backoff, and a Pod that still needs removal respects per-CR
// exponential backoff (2s -> 2m cap).
func (c *Controller) retryPendingRecreate(ctx context.Context, sm *unstructured.Unstructured, dm desiredMigration, podUID types.UID, reason string) *unstructured.Unstructured {
	if ctx.Err() != nil {
		return sm
	}
	if dm.Completed {
		return c.finishPendingRecreate(ctx, sm, podUID, stuckPendingRecreateKept)
	}
	pods, err := c.listPodsForMigrationIncludingDisowned(ctx, dm.Namespace, dm.Name)
	if err != nil {
		return sm
	}
	var target *corev1.Pod
	for _, p := range pods {
		if p != nil && p.UID == podUID {
			target = p
			break
		}
	}
	if target == nil {
		return c.finishPendingRecreate(ctx, sm, podUID, stuckPendingRecreateDone)
	}
	if target.DeletionTimestamp != nil {
		return c.finishPendingRecreate(ctx, sm, podUID, stuckPendingRecreateDone)
	}
	now := c.now()
	if !podDisownedForStuckPendingRecreate(target) {
		if metav1.GetControllerOfNoCopy(target) == nil {
			if target.Annotations[workload.AnnotationDisownedOnPreemption] != "true" && stuckPendingPodIsUnscheduled(target, target.UID) {
				waited, _ := podUnschedulableFor(target, now, 0, true)
				c.warnStuckPendingPodNotRecreated(ctx, sm, dm, target, waited, "Pod without a controller owner", pendingRecreateConstraint(reason))
			}
			return c.finishPendingRecreate(ctx, sm, podUID, stuckPendingRecreateKept)
		}
		if target.Status.Phase == corev1.PodSucceeded || target.Status.Phase == corev1.PodFailed ||
			(reason != pendingRecreateReasonIncompatibleAccel && !stuckPendingPodIsUnscheduled(target, target.UID)) ||
			(reason == pendingRecreateReasonIncompatibleAccel && c.isIncompatibleAccelRetryStale(sm, target, now)) {
			if ctx.Err() == nil {
				rctx, cancel := context.WithTimeout(context.WithoutCancel(ctx), stuckPendingRecreateTimeout)
				_ = c.clearStaleDisownMarkersOnOwnedPod(rctx, dm.Namespace, dm.Name, target.Name, target.UID, target)
				cancel()
			}
			return c.finishPendingRecreate(ctx, sm, podUID, stuckPendingRecreateKept)
		}
	}
	if dm.Suspended && metav1.GetControllerOfNoCopy(target) != nil {
		// Suspension makes the workload controller delete its own active Pods; keep the
		// intent until the Pod is gone or the workload resumes.
		return sm
	}
	migKey := dm.Namespace + "/" + dm.Name
	if inBackoff, _ := c.shouldBackoffPendingRecreate(migKey, sm.GetUID(), podUID, now); inBackoff {
		return sm
	}
	if ctx.Err() != nil {
		return sm
	}
	res, live := c.removeStuckPendingReplacementPod(ctx, newStuckPendingRecreateTargetWithSM(dm, sm, target, reason))
	switch {
	case res == stuckPendingRecreateRetry:
		c.recordPendingRecreateRetryAndMaybeWarn(ctx, sm, dm, cmp.Or(live, target), podUID, reason)
		return sm
	case res == stuckPendingRecreateDone:
		c.log.Info("Removed stuck Pending replacement pod recorded in status.pendingRecreatePodUID",
			"hibernaut", dm.Name, "namespace", dm.Namespace, "pod", target.Name, "pendingRecreateReason", reason)
	case res == stuckPendingRecreateKept && live != nil && !podRecreatableByController(live) &&
		live.Annotations[workload.AnnotationDisownedOnPreemption] != "true" && stuckPendingPodIsUnscheduled(live, live.UID):
		waited, _ := podUnschedulableFor(live, c.now(), 0, true)
		c.warnStuckPendingPodNotRecreated(ctx, sm, dm, live, waited, "Pod without a controller owner", pendingRecreateConstraint(reason))
	}
	return c.finishPendingRecreate(ctx, sm, podUID, res)
}

func pendingRecreateConstraint(reason string) string {
	if reason == pendingRecreateReasonIncompatibleAccel {
		return "incompatibleAccelerators nodeAffinity"
	}
	return "transient node anti-affinity"
}

func (c *Controller) listMigrationTaggedPodsForSweep(ctx context.Context, ns, smName string, nsCache map[string][]*corev1.Pod) ([]*corev1.Pod, error) {
	ns, smName = strings.TrimSpace(ns), strings.TrimSpace(smName)
	if c == nil || ns == "" || smName == "" {
		return nil, nil
	}
	if c.listersReady() {
		c.informersMu.RLock()
		indexer := c.podIndexer
		synced := c.podInformerSynced
		c.informersMu.RUnlock()
		if indexer != nil && synced != nil && synced() {
			return c.listPodsForMigrationReadOnly(ctx, ns, smName)
		}
	}
	if c.clientset == nil {
		return nil, nil
	}
	if nsCache != nil {
		cached, ok := nsCache[ns]
		if !ok {
			// Phase 1 of StripControllerOwnershipKeepFinalizers always sets hibernaut.gke.io/migration,
			// so listing that label once per namespace per pass avoids 2x apiserver LISTs per Hibernaut
			// when informers are not synced.
			list, err := c.clientset.CoreV1().Pods(ns).List(ctx, metav1.ListOptions{LabelSelector: workload.LabelMigration})
			if err != nil {
				return nil, err
			}
			cached = make([]*corev1.Pod, 0, len(list.Items))
			for i := range list.Items {
				cached = append(cached, &list.Items[i])
			}
			nsCache[ns] = cached
		}
		var out []*corev1.Pod
		for _, p := range cached {
			if p != nil && podMatchesMigration(p, smName) {
				out = append(out, p)
			}
		}
		return out, nil
	}
	list, err := c.clientset.CoreV1().Pods(ns).List(ctx, metav1.ListOptions{LabelSelector: workload.LabelMigration + "=" + smName})
	if err != nil {
		return nil, err
	}
	out := make([]*corev1.Pod, 0, len(list.Items))
	for i := range list.Items {
		p := &list.Items[i]
		if podMatchesMigration(p, smName) {
			out = append(out, p)
		}
	}
	return out, nil
}

// sweepDisownedStuckPendingPods deletes every non-terminating Pod of Hibernaut ns/smName
// that hibernaut-controller disowned in order to recreate it (it carries
// hibernaut.gke.io/disowned-reason: stuck-pending-recreate) and that has no controller
// owner, whether or not it is bound. Its workload controller already replaced it, so it
// would otherwise hold a node or run as an untracked duplicate of the workload. This is the
// defense in depth for a recreation whose status.pendingRecreatePodUID was lost. Pods
// disowned for any other reason, or matching status.activePod or Running during an active
// inProgressSnapshotID capture, are never touched.
func (c *Controller) sweepDisownedStuckPendingPods(ctx context.Context, ns, smName string) {
	var sm *unstructured.Unstructured
	if c != nil && (c.listersReady() || c.dynClient != nil) {
		if fetched, err := c.getHibernautReadOnly(ctx, ns, smName); err == nil {
			sm = fetched
		}
	}
	c.sweepDisownedStuckPendingPodsInPass(ctx, ns, smName, sm, nil)
}

func (c *Controller) sweepDisownedStuckPendingPodsInPass(ctx context.Context, ns, smName string, sm *unstructured.Unstructured, nsCache map[string][]*corev1.Pod) {
	if c == nil || c.clientset == nil || ctx.Err() != nil {
		return
	}
	pods, err := c.listMigrationTaggedPodsForSweep(ctx, ns, smName, nsCache)
	if err != nil {
		return
	}
	for _, p := range pods {
		if ctx.Err() != nil {
			return
		}
		if p == nil || p.DeletionTimestamp != nil || !podDisownedForStuckPendingRecreate(p) {
			continue
		}
		if sweepShouldSkipPodForHibernaut(sm, p) {
			continue
		}
		t := stuckPendingRecreateTarget{ns: ns, smName: smName, podName: p.Name, podUID: p.UID, reason: "DisownedSweep", sm: sm}
		if strings.TrimSpace(p.Spec.NodeName) == "" {
			grace := int64(0)
			t.gracePeriodSeconds = &grace
		}
		rctx, cancel := context.WithTimeout(context.WithoutCancel(ctx), stuckPendingRecreateTimeout)
		res := c.deleteDisownedStuckPendingPod(rctx, t, p.UID)
		cancel()
		if res == stuckPendingRecreateDone {
			c.log.Info("Deleted orphaned stuck Pending replacement pod that an earlier recovery disowned; its workload controller already replaced it",
				"hibernaut", smName, "namespace", ns, "pod", p.Name, "node", p.Spec.NodeName)
		}
	}
}

// warnStuckPendingPodNotRecreated logs and emits a rate-limited Warning Event when a stuck
// Pending Pod would have to be deleted to pick up relaxed or fallback scheduling state but
// no workload controller would recreate it.
func (c *Controller) warnStuckPendingPodNotRecreated(ctx context.Context, sm *unstructured.Unstructured, dm desiredMigration, pod *corev1.Pod, waited time.Duration, podKind, constraint string) {
	if c == nil || pod == nil {
		return
	}
	if !c.allowRateLimitedWarning("pending-pod-not-recreated:"+dm.Namespace+"/"+dm.Name+"/"+pod.Name+"/"+string(pod.UID), 10*time.Minute) {
		return
	}
	waitedStr := waited.Round(time.Second).String()
	msg := fmt.Sprintf("%s %s/%s has been Pending (Unschedulable) for %s with %s; Hibernaut does not delete it because no workload controller would recreate it, so delete and recreate the Pod manually to reschedule it",
		podKind, dm.Namespace, pod.Name, waitedStr, constraint)
	c.log.Info("Skipped deleting stuck Pending pod that no workload controller would recreate",
		"hibernaut", dm.Name,
		"namespace", dm.Namespace,
		"pod", pod.Name,
		"waited", waitedStr,
		"constraint", constraint,
	)
	if !c.canEmitEvents() {
		return
	}
	var refs []events.ObjectRef
	if sm != nil {
		refs = append(refs, events.RefFromUnstructured(sm, "hibernaut.gke.io/v1alpha1", "Hibernaut"))
	}
	refs = append(refs, events.RefFromPod(pod))
	c.emitEvent(ctx, corev1.EventTypeWarning, reasonPendingPodNotRecreated, msg, refs...)
}

// recordAntiAffinityRelaxed persists status.antiAffinityRelaxed=true. When podUID is
// non-empty it records status.pendingRecreatePodUID (reason AntiAffinityRelaxation) in the
// same status update, before the stuck Pod is disowned or deleted, so a crash, leader
// handover, or failed call can never lose the recreation intent.
func (c *Controller) recordAntiAffinityRelaxed(ctx context.Context, sm *unstructured.Unstructured, podName string, waited time.Duration, podUID types.UID) (*unstructured.Unstructured, bool) {
	smCopy := sm.DeepCopy()
	status, _, _ := unstructured.NestedMap(smCopy.Object, "status")
	if status == nil {
		status = map[string]interface{}{}
	}
	status["antiAffinityRelaxed"] = true
	if podUID != "" {
		status["pendingRecreatePodUID"] = string(podUID)
		status["pendingRecreateReason"] = pendingRecreateReasonAntiAffinity
		status["message"] = fmt.Sprintf("Relaxed transient node anti-affinity after %s Unschedulable while keeping incompatible nodes/accelerators hard-avoided; recreating Pending pod %s", waited.Round(time.Second), podName)
	} else {
		status["message"] = fmt.Sprintf("Relaxed transient node anti-affinity after %s Unschedulable; Pending pod %s only prefers to avoid those nodes, so it is not recreated", waited.Round(time.Second), podName)
	}
	_ = unstructured.SetNestedMap(smCopy.Object, status, "status")
	updated, err := c.dynClient.Resource(hibernautGVR).Namespace(sm.GetNamespace()).UpdateStatus(ctx, smCopy, metav1.UpdateOptions{})
	if err != nil || updated == nil {
		return sm, false
	}
	return updated, true
}

func (c *Controller) checkPendingAntiAffinityRelaxation(ctx context.Context, sm *unstructured.Unstructured, dm desiredMigration) *unstructured.Unstructured {
	if c == nil || c.clientset == nil || c.dynClient == nil || sm == nil || ctx.Err() != nil {
		return sm
	}
	if podUID, reason := pendingRecreateIntent(sm); podUID != "" {
		if reason == pendingRecreateReasonIncompatibleAccel {
			return sm
		}
		return c.retryPendingRecreate(ctx, sm, dm, podUID, pendingRecreateReasonAntiAffinity)
	}
	if dm.Completed || dm.Suspended {
		return sm
	}
	incompat, _, _ := unstructured.NestedStringSlice(sm.Object, "status", "incompatibleRestoreNodes")
	failedNodes, _, _ := unstructured.NestedStringSlice(sm.Object, "status", "failedRestoreNodes")
	preemptedNode, _, _ := unstructured.NestedString(sm.Object, "status", "preemptedNode")
	relaxed, _, _ := unstructured.NestedBool(sm.Object, "status", "antiAffinityRelaxed")
	hasTransientAvoid := len(dedupTrimmedStrings(append(failedNodes, preemptedNode)...)) > 0
	if !hasTransientAvoid && !relaxed {
		return sm
	}
	relaxAfter := c.effectiveAntiAffinityRelaxAfter()
	if relaxAfter <= 0 {
		return sm
	}
	specKind, _, _ := unstructured.NestedString(sm.Object, "spec", "workloadKind")
	standaloneWorkload := cmp.Or(strings.TrimSpace(dm.WorkloadKind), strings.TrimSpace(specKind)) == workload.KindPod
	pods, err := c.listPodsForMigrationReadOnly(ctx, dm.Namespace, dm.Name)
	if err != nil {
		return sm
	}
	now := c.now()
	for _, p := range pods {
		if ctx.Err() != nil {
			return sm
		}
		if p == nil || p.DeletionTimestamp != nil || p.Status.Phase != corev1.PodPending || strings.TrimSpace(p.Spec.NodeName) != "" {
			continue
		}
		if !podMatchesMigration(p, dm.Name) || podDisownedForStuckPendingRecreate(p) {
			continue
		}
		unschedDur, isUnsched := podUnschedulableFor(p, now, relaxAfter, false)
		if !isUnsched {
			continue
		}
		if !podHasRelaxableHardHostnameAntiAffinity(p, incompat) {
			// this release injects failedRestoreNodes and preemptedNode
			// avoidance as preferred terms only, and a preferred term never makes a Pod
			// Unschedulable, so recreating this Pod cannot help. Leave it alone and only record
			// the relaxation, so later replacement Pods are admitted without that preference.
			if !relaxed && hasTransientAvoid {
				if updated, ok := c.recordAntiAffinityRelaxed(ctx, sm, p.Name, unschedDur, ""); ok {
					sm, relaxed = updated, true
				}
			}
			continue
		}
		livePod, gErr := c.clientset.CoreV1().Pods(dm.Namespace).Get(ctx, p.Name, metav1.GetOptions{})
		if gErr != nil || !stuckPendingPodIsUnscheduled(livePod, p.UID) {
			return sm
		}
		if !podRecreatableByController(livePod) {
			podDesc := "Pod without a controller owner"
			if standaloneWorkload {
				podDesc = "Standalone workload-key Pod"
			}
			c.warnStuckPendingPodNotRecreated(ctx, sm, dm, livePod, unschedDur, podDesc, "transient node anti-affinity")
			return sm
		}
		// Keep status.incompatibleRestoreNodes and status.incompatibleAccelerators intact
		// as hard RequiredDuringSchedulingIgnoredDuringExecution constraints; only relax transient
		// failedRestoreNodes and preemptedNode avoidance. The relaxation and the recreation
		// intent are persisted in one status update before the Pod is disowned or deleted:
		// job-controller creates the replacement right after Phase 1, and mutatePod reads
		// Hibernaut.status live when admitting it.
		updated, ok := c.recordAntiAffinityRelaxed(ctx, sm, livePod.Name, unschedDur, livePod.UID)
		if !ok {
			return sm
		}
		sm = updated
		res, live := c.removeStuckPendingReplacementPod(ctx, newStuckPendingRecreateTargetWithSM(dm, sm, livePod, pendingRecreateReasonAntiAffinity))
		if res == stuckPendingRecreateRetry {
			c.recordPendingRecreateRetryAndMaybeWarn(ctx, sm, dm, cmp.Or(live, livePod), livePod.UID, pendingRecreateReasonAntiAffinity)
			return sm
		}
		if res == stuckPendingRecreateDone {
			c.log.Info("Deleted stuck Pending replacement pod after relaxing transient node anti-affinity",
				"hibernaut", dm.Name,
				"namespace", dm.Namespace,
				"pod", livePod.Name,
				"waited", unschedDur.Round(time.Second).String(),
			)
		}
		return c.finishPendingRecreate(ctx, sm, livePod.UID, res)
	}
	return sm
}

func podHasHardIncompatibleAcceleratorAntiAffinity(p *corev1.Pod) bool {
	if p == nil || p.Spec.Affinity == nil || p.Spec.Affinity.NodeAffinity == nil ||
		p.Spec.Affinity.NodeAffinity.RequiredDuringSchedulingIgnoredDuringExecution == nil {
		return false
	}
	for _, term := range p.Spec.Affinity.NodeAffinity.RequiredDuringSchedulingIgnoredDuringExecution.NodeSelectorTerms {
		for _, expr := range term.MatchExpressions {
			if expr.Key == "cloud.google.com/gke-accelerator" && expr.Operator == corev1.NodeSelectorOpNotIn && len(expr.Values) > 0 {
				return true
			}
		}
	}
	return false
}

func (c *Controller) checkPendingIncompatibleAcceleratorFallback(ctx context.Context, sm *unstructured.Unstructured, dm desiredMigration) *unstructured.Unstructured {
	if c == nil || c.clientset == nil || c.dynClient == nil || sm == nil || ctx.Err() != nil {
		return sm
	}
	// A committed fallback whose Pod removal did not finish is retried on every
	// reconcile, even after the fallback cleared incompatibleAccelerators or Failed the
	// Hibernaut.
	if podUID, reason := pendingRecreateIntent(sm); podUID != "" {
		if reason != pendingRecreateReasonIncompatibleAccel {
			return sm
		}
		return c.retryPendingRecreate(ctx, sm, dm, podUID, reason)
	}
	if dm.Completed || dm.Suspended {
		return sm
	}
	specKind, _, _ := unstructured.NestedString(sm.Object, "spec", "workloadKind")
	standaloneWorkload := cmp.Or(strings.TrimSpace(dm.WorkloadKind), strings.TrimSpace(specKind)) == workload.KindPod
	curPhase, _, _ := unstructured.NestedString(sm.Object, "status", "phase")
	if curPhase == "Completed" || curPhase == "Failed" {
		return sm
	}
	rawIncompat, _, _ := unstructured.NestedStringSlice(sm.Object, "status", "incompatibleAccelerators")
	incompatAccels := dedupTrimmedStrings(rawIncompat...)
	if len(incompatAccels) == 0 {
		return sm
	}
	timeout := c.effectiveIncompatibleAccelPendingTimeout()
	if timeout <= 0 {
		return sm
	}
	pods, err := c.listPodsForMigrationReadOnly(ctx, dm.Namespace, dm.Name)
	if err != nil {
		return sm
	}
	now := c.now()
	for _, p := range pods {
		if ctx.Err() != nil {
			return sm
		}
		if p == nil || p.DeletionTimestamp != nil || p.Status.Phase != corev1.PodPending || strings.TrimSpace(p.Spec.NodeName) != "" {
			continue
		}
		if !podMatchesMigration(p, dm.Name) || podDisownedForStuckPendingRecreate(p) {
			continue
		}
		restoreFrom := strings.TrimSpace(p.Annotations[annRestoreFrom])
		if !podHasHardIncompatibleAcceleratorAntiAffinity(p) || restoreFrom == "" || strings.HasPrefix(restoreFrom, pendingRestorePrefix) {
			continue
		}
		unschedDur, isUnsched := podUnschedulableFor(p, now, timeout, true)
		if !isUnsched {
			continue
		}

		livePod, pErr := c.clientset.CoreV1().Pods(dm.Namespace).Get(ctx, p.Name, metav1.GetOptions{})
		if pErr != nil || !stuckPendingPodIsUnscheduled(livePod, p.UID) {
			return sm
		}
		liveRestoreFrom := strings.TrimSpace(livePod.Annotations[annRestoreFrom])
		if !podHasHardIncompatibleAcceleratorAntiAffinity(livePod) || liveRestoreFrom == "" || strings.HasPrefix(liveRestoreFrom, pendingRestorePrefix) {
			return sm
		}
		// Decide before mutating Hibernaut.status whether the stuck Pod can
		// be recreated at all; a standalone workload-key Pod or any other Pod without a
		// controller owner would never come back.
		if !podRecreatableByController(livePod) {
			podDesc := "Pod without a controller owner"
			if standaloneWorkload {
				podDesc = "Standalone workload-key Pod"
			}
			c.warnStuckPendingPodNotRecreated(ctx, sm, dm, livePod, unschedDur, podDesc, "incompatibleAccelerators nodeAffinity")
			return sm
		}

		liveSM, gErr := c.dynClient.Resource(hibernautGVR).Namespace(dm.Namespace).Get(ctx, dm.Name, metav1.GetOptions{})
		if gErr != nil || liveSM == nil {
			return sm
		}
		if liveUID, _ := pendingRecreateIntent(liveSM); liveUID != "" {
			return liveSM
		}
		livePhase, _, _ := unstructured.NestedString(liveSM.Object, "status", "phase")
		if livePhase == "Completed" || livePhase == "Failed" {
			return liveSM
		}
		liveRawIncompat, _, _ := unstructured.NestedStringSlice(liveSM.Object, "status", "incompatibleAccelerators")
		liveIncompatAccels := dedupTrimmedStrings(liveRawIncompat...)
		if len(liveIncompatAccels) == 0 {
			return liveSM
		}
		targetAccel, _, _ := unstructured.NestedString(liveSM.Object, "status", "targetAccelerator")
		targetAccel = strings.TrimSpace(targetAccel)
		accelDesc := "compatible accelerator"
		if targetAccel != "" {
			accelDesc = fmt.Sprintf("matching targetAccelerator %q", targetAccel)
		}

		effectiveFB := dm.FallbackPolicy
		if effectiveFB == "" {
			effectiveFB, _, _ = unstructured.NestedString(liveSM.Object, "spec", "fallbackPolicy")
		}
		if livePod.Annotations != nil && strings.TrimSpace(livePod.Annotations[workload.AnnotationFallbackPolicy]) != "" {
			effectiveFB = strings.TrimSpace(livePod.Annotations[workload.AnnotationFallbackPolicy])
		}
		isFailClosed := workload.NormalizeFallbackPolicy(effectiveFB) == workload.FallbackFail

		var refs []events.ObjectRef
		refs = append(refs, events.RefFromUnstructured(liveSM, "hibernaut.gke.io/v1alpha1", "Hibernaut"))
		if livePod.Name != "" {
			refs = append(refs, events.RefFromPod(livePod))
		}
		var ownerRef events.ObjectRef
		if dm.WorkloadName != "" && dm.WorkloadKind != "" && dm.WorkloadKind != workload.KindPod {
			ownerRef = events.ObjectRef{
				APIVersion: cmp.Or(dm.OwnerAPIVer, defaultOwnerAPIVersionForKind(dm.WorkloadKind)),
				Kind:       dm.WorkloadKind,
				Namespace:  dm.Namespace,
				Name:       dm.WorkloadName,
				UID:        dm.OwnerUID,
			}
			refs = append(refs, ownerRef)
		} else if ctrlRef := metav1.GetControllerOfNoCopy(livePod); ctrlRef != nil && ctrlRef.Name != "" && ctrlRef.Kind != "" {
			ownerRef = events.ObjectRef{
				APIVersion: cmp.Or(ctrlRef.APIVersion, "v1"),
				Kind:       ctrlRef.Kind,
				Namespace:  dm.Namespace,
				Name:       ctrlRef.Name,
				UID:        ctrlRef.UID,
			}
			refs = append(refs, ownerRef)
		}

		smCopy := liveSM.DeepCopy()
		status, _, _ := unstructured.NestedMap(smCopy.Object, "status")
		if status == nil {
			status = map[string]interface{}{}
		}
		nowStr := now.UTC().Format(time.RFC3339)
		// Record the recreation intent in the same status update that commits the
		// fallback, before the Pod is disowned or deleted.
		status["pendingRecreatePodUID"] = string(livePod.UID)
		status["pendingRecreateReason"] = pendingRecreateReasonIncompatibleAccel

		if isFailClosed {
			msg := fmt.Sprintf("Warm-restore replacement Pod %s/%s remained Pending (Unschedulable) for %s (>= %s) with excluded incompatibleAccelerators [%s] and no schedulable %s capacity; transitioning to Failed under fallbackPolicy=Fail",
				dm.Namespace, livePod.Name, unschedDur.Round(time.Second), timeout, strings.Join(liveIncompatAccels, ", "), accelDesc)
			status["phase"] = "Failed"
			status["failureReason"] = failureReasonIncompatibleAccelUnschedulable
			status["message"] = msg
			status["activePod"] = ""
			status["activePodUID"] = ""
			status["targetNode"] = ""
			status["currentNode"] = ""
			status["lastTransitionTime"] = nowStr
			status["lastRestoreFailureTime"] = nowStr
			_ = unstructured.SetNestedMap(smCopy.Object, status, "status")
			updated, uErr := c.dynClient.Resource(hibernautGVR).Namespace(dm.Namespace).UpdateStatus(ctx, smCopy, metav1.UpdateOptions{})
			if uErr != nil {
				return liveSM
			}
			sm = updated
			c.recordFailedSnapshotProtection(sm, now)
			c.emitEvent(ctx, corev1.EventTypeWarning, reasonIncompatibleAcceleratorFallback, msg, refs...)
			c.syncWorkloadStateToGCS(ctx, sm, dm.LogicalKey)
		} else {
			// Persist abandoned snapshot IDs + expiry atomically in
			// Hibernaut.status before clearing status.lastSnapshotID / previousSnapshotID so
			// failedSnapshotProtectedTill survives controller leader failover without trusting CR annotations.
			abandTTL := c.effectiveFailedSnapshotTTL()
			if abandTTL > 0 {
				abandExp := now.Add(abandTTL)
				if expFromStatus, okExp := failedSnapshotExpiryFromHibernaut(liveSM, abandTTL); okExp && expFromStatus.After(abandExp) {
					abandExp = expFromStatus
				}
				if abandCSV := buildAbandonedSnapshotsAnnotationForSM(liveSM, abandExp, now); abandCSV != "" {
					status["abandonedSnapshots"] = abandCSV
				}
			}
			c.recordFailedSnapshotProtection(liveSM, now)
			coldCount, _, _ := unstructured.NestedInt64(smCopy.Object, "status", "coldRestartCount")
			msg := fmt.Sprintf("Warm-restore replacement Pod %s/%s remained Pending (Unschedulable) for %s (>= %s) with excluded incompatibleAccelerators [%s] and no schedulable %s capacity; clearing incompatibleAccelerators and falling back to step-0 ColdRestart",
				dm.Namespace, livePod.Name, unschedDur.Round(time.Second), timeout, strings.Join(liveIncompatAccels, ", "), accelDesc)
			status["phase"] = "Migrating (ColdRestart)"
			status["coldRestartCount"] = coldCount + 1
			status["activePod"] = ""
			status["activePodUID"] = ""
			status["targetNode"] = ""
			status["currentNode"] = ""
			delete(status, "targetAccelerator")
			status["incompatibleAccelerators"] = []interface{}{}
			status["incompatibleRestoreNodes"] = []interface{}{}
			status["failedRestoreNodes"] = []interface{}{}
			status["antiAffinityRelaxed"] = false
			status["lastSnapshotID"] = ""
			status["snapshotBucket"] = ""
			status["lastSnapshotCreatedAt"] = ""
			status["previousSnapshotID"] = ""
			status["previousSnapshotBucket"] = ""
			status["previousSnapshotCreatedAt"] = ""
			status["restoreTargetSnapshotID"] = ""
			status["exhaustedSnapshotID"] = ""
			status["activeRestoreSnapshotID"] = ""
			status["lastColdRestartReason"] = reasonIncompatibleAcceleratorFallback
			status["message"] = msg
			status["lastTransitionTime"] = nowStr
			_ = unstructured.SetNestedMap(smCopy.Object, status, "status")
			updated, uErr := c.dynClient.Resource(hibernautGVR).Namespace(dm.Namespace).UpdateStatus(ctx, smCopy, metav1.UpdateOptions{})
			if uErr != nil {
				return liveSM
			}
			sm = updated
			c.recordFailedSnapshotProtection(sm, now)
			metrics.Default().RecordColdRestart("compat")
			c.emitEvent(ctx, corev1.EventTypeWarning, reasonIncompatibleAcceleratorFallback, msg, refs...)
			var coldRefs []events.ObjectRef
			coldRefs = append(coldRefs, events.RefFromUnstructured(sm, "hibernaut.gke.io/v1alpha1", "Hibernaut"))
			if ownerRef.Name != "" {
				coldRefs = append(coldRefs, ownerRef)
			}
			c.emitEvent(ctx, corev1.EventTypeWarning, events.ReasonColdRestartFallback, msg, coldRefs...)
			c.syncWorkloadStateToGCS(ctx, sm, dm.LogicalKey)
		}

		// Hibernaut.status (Failed, or ColdRestart with cleared incompatibleAccelerators) and the
		// recreation intent are persisted above, before removeStuckPendingReplacementPod
		// disowns or deletes the Pod, so the replacement Pod that the workload controller
		// creates is admitted with them.
		res, live := c.removeStuckPendingReplacementPod(ctx, newStuckPendingRecreateTargetWithSM(dm, sm, livePod, pendingRecreateReasonIncompatibleAccel))
		if res == stuckPendingRecreateRetry {
			c.recordPendingRecreateRetryAndMaybeWarn(ctx, sm, dm, cmp.Or(live, livePod), livePod.UID, pendingRecreateReasonIncompatibleAccel)
			return sm
		}
		if res == stuckPendingRecreateDone {
			c.log.Info("Deleted stuck Pending replacement pod after IncompatibleAcceleratorFallback",
				"hibernaut", dm.Name,
				"namespace", dm.Namespace,
				"pod", livePod.Name,
				"fallbackPolicy", workload.NormalizeFallbackPolicy(effectiveFB),
				"waited", unschedDur.Round(time.Second).String(),
			)
		}
		return c.finishPendingRecreate(ctx, sm, livePod.UID, res)
	}
	return sm
}

func (c *Controller) candidateBuckets(extra ...string) []string {
	var out []string
	seen := make(map[string]bool)
	allowed := c.allowedBuckets()
	add := func(b string, checkAllowlist bool) {
		b = strings.TrimSpace(b)
		if b == "" || seen[b] {
			return
		}
		if checkAllowlist && len(allowed) > 0 && !allowed[b] {
			return
		}
		seen[b] = true
		out = append(out, b)
	}
	for _, b := range extra {
		add(b, true)
	}
	if c != nil {
		add(c.localBucket, false)
		if gcs := c.currentGCSClient(); gcs != nil {
			add(gcs.Bucket, false)
		}
		add(parseBucketFromStorageURI(c.storageURI), false)
	}
	add(os.Getenv("GCS_LOCAL_BUCKET"), false)
	add(os.Getenv("GCS_BUCKET"), false)
	add(os.Getenv("S3_BUCKET"), false)
	for _, item := range strings.Split(os.Getenv("GCS_ALLOWED_BUCKETS"), ",") {
		add(item, false)
	}
	for _, item := range strings.Split(os.Getenv("S3_ALLOWED_BUCKETS"), ",") {
		add(item, false)
	}
	return out
}

func (c *Controller) deleteSnapshotAcrossBucketsWithNS(ctx context.Context, ns, snapID string, extraBuckets ...string) (gcsstore.DeleteStats, error) {
	return c.deleteSnapshotAcrossBucketsForMigration(ctx, ns, snapID, nil, extraBuckets...)
}

// deleteSnapshotAcrossBucketsForMigration deletes snapID across candidateBuckets, treating
// only this cluster's owned buckets ({effectiveBucket, localBucket}) as blocking GC targets
// Peer allowedBuckets are read-only MultiKueue reference sources: best-effort cleanup
// is attempted, and any error on a peer bucket (such as 403 Forbidden or 404 Not Found on a
// decommissioned peer bucket) logs and emits a rate-limited GCSCleanupPeerBucketSkipped
// Warning Event without failing GC or masking owned-bucket errors.
func (c *Controller) deleteSnapshotAcrossBucketsForMigration(ctx context.Context, ns, snapID string, sm *unstructured.Unstructured, extraBuckets ...string) (gcsstore.DeleteStats, error) {
	var total gcsstore.DeleteStats
	snapID = strings.TrimSpace(snapID)
	if snapID != "" {
		c.invalidateCommittedSnapshotCache(snapID)
	}
	gcs := c.currentGCSClient()
	if gcs == nil || snapID == "" {
		return total, nil
	}
	owned := c.ownedBuckets()
	var firstOwnedErr error
	for _, bkt := range c.candidateBuckets(extraBuckets...) {
		st, err := gcs.WithBucket(bkt).DeleteSnapshotInNamespace(ctx, ns, snapID, c.log)
		if err != nil {
			if owned[bkt] {
				if firstOwnedErr == nil {
					firstOwnedErr = err
				}
				continue
			}
			c.warnPeerBucketCleanupSkipped(ctx, sm, ns, bkt, snapID, err)
			continue
		}
		total.DeletedObjects += st.DeletedObjects
		total.ReclaimedBytes += st.ReclaimedBytes
	}
	return total, firstOwnedErr
}

func (c *Controller) warnPeerBucketCleanupSkipped(ctx context.Context, sm *unstructured.Unstructured, ns, bucket, snapID string, err error) {
	if c == nil {
		return
	}
	scope := strings.TrimSpace(ns) + "/" + strings.TrimSpace(bucket)
	if sm != nil && sm.GetName() != "" {
		scope = strings.TrimSpace(sm.GetNamespace()) + "/" + strings.TrimSpace(sm.GetName()) + "/" + strings.TrimSpace(bucket)
	}
	if !c.allowRateLimitedWarning("peer-bucket-cleanup-skipped:"+scope, 10*time.Minute) {
		return
	}
	scheme := storageSchemeForClient(c.currentGCSClient())
	msg := fmt.Sprintf("Skipped snapshot %s cleanup in read-only or unreachable peer allowedBucket %s://%s (%v); leaving peer-region objects for that peer cluster's orphan sweep",
		snapID, scheme, bucket, err)
	c.log.Info(msg, "namespace", ns, "bucket", bucket, "snapshotID", snapID)
	if !c.canEmitEvents() {
		return
	}
	var refs []events.ObjectRef
	if sm != nil && sm.GetName() != "" {
		refs = append(refs, events.RefFromUnstructured(sm, "hibernaut.gke.io/v1alpha1", "Hibernaut"))
	} else {
		refs = append(refs, c.controllerEventObjectRef())
	}
	c.emitEvent(ctx, corev1.EventTypeWarning, events.ReasonGCSCleanupPeerBucketSkipped, msg, refs...)
}

func (c *Controller) inspectSnapshotProgressAcrossBuckets(ctx context.Context, ns, snapID, preferredContainer string, extraBuckets ...string) *gcsstore.SnapshotProgress {
	gcs := c.currentGCSClient()
	if gcs == nil || strings.TrimSpace(snapID) == "" {
		return nil
	}
	cont := cmp.Or(strings.TrimSpace(preferredContainer), "trainer")
	var best *gcsstore.SnapshotProgress
	for _, bkt := range c.candidateBuckets(extraBuckets...) {
		prog, err := gcs.WithBucket(bkt).WithNamespace(ns).InspectSnapshotProgress(ctx, snapID, cont)
		if err == nil && prog != nil && prog.UploadedObjects > 0 {
			if best == nil || prog.UploadedBytes >= best.UploadedBytes {
				best = prog
			}
		}
	}
	return best
}

func isValidNamespaceLogicalKey(ns, logicalKey string) bool {
	ns = strings.TrimSpace(ns)
	logicalKey = strings.TrimSpace(logicalKey)
	if ns == "" || strings.Contains(ns, "/") || !strings.HasPrefix(logicalKey, ns+"/") {
		return false
	}
	if len(strings.TrimSpace(logicalKey[len(ns)+1:])) == 0 {
		return false
	}
	if strings.Contains(logicalKey, "..") {
		return false
	}
	return true
}

func validatedCRLogicalKey(sm *unstructured.Unstructured, fallbackKey string) (string, bool) {
	if sm == nil {
		return "", false
	}
	rawKey, _, _ := unstructured.NestedString(sm.Object, "spec", "logicalKey")
	rawKey = strings.TrimSpace(rawKey)
	ns := strings.TrimSpace(sm.GetNamespace())
	if rawKey == "" {
		candidate := strings.TrimSpace(fallbackKey)
		if candidate == "" && ns != "" && strings.TrimSpace(sm.GetName()) != "" {
			candidate = ns + "/" + strings.TrimSpace(sm.GetName())
		}
		if !isValidNamespaceLogicalKey(ns, candidate) {
			return "", false
		}
		return candidate, true
	}
	if !isValidNamespaceLogicalKey(ns, rawKey) {
		return "", false
	}
	return rawKey, true
}

func (c *Controller) syncWorkloadStateToGCS(ctx context.Context, sm *unstructured.Unstructured, logicalKey string) {
	c.syncWorkloadStateToGCSAllowEmpty(ctx, sm, logicalKey, false)
}

func (c *Controller) syncWorkloadStateToGCSAllowEmpty(ctx context.Context, sm *unstructured.Unstructured, logicalKey string, allowEmptySnapshot bool, excludedSnapshotIDs ...string) {
	gcs := c.currentGCSClient()
	if gcs == nil || sm == nil {
		return
	}
	logicalKey = strings.TrimSpace(logicalKey)
	var ok bool
	if logicalKey != "" {
		ok = isValidNamespaceLogicalKey(sm.GetNamespace(), logicalKey)
	} else {
		logicalKey, ok = validatedCRLogicalKey(sm, "")
	}
	if !ok {
		c.log.Info("Refusing to sync WorkloadState for cross-namespace or invalid logicalKey",
			"hibernaut", sm.GetName(),
			"namespace", sm.GetNamespace(),
			"logicalKey", logicalKey,
		)
		return
	}
	lastSnap, _, _ := unstructured.NestedString(sm.Object, "status", "lastSnapshotID")
	if !allowEmptySnapshot && strings.TrimSpace(lastSnap) == "" {
		return
	}
	snapBucket, _, _ := unstructured.NestedString(sm.Object, "status", "snapshotBucket")
	lastSnapCreatedAt, _, _ := unstructured.NestedString(sm.Object, "status", "lastSnapshotCreatedAt")
	prevSnap, _, _ := unstructured.NestedString(sm.Object, "status", "previousSnapshotID")
	prevSnapBucket, _, _ := unstructured.NestedString(sm.Object, "status", "previousSnapshotBucket")
	prevSnapCreatedAt, _, _ := unstructured.NestedString(sm.Object, "status", "previousSnapshotCreatedAt")
	containerName, _, _ := unstructured.NestedString(sm.Object, "status", "containerName")
	if strings.TrimSpace(lastSnap) != "" && (strings.TrimSpace(containerName) == "" || strings.TrimSpace(snapBucket) == "") {
		if resolvedCont, resolvedBkt, ok := c.resolveCommittedSnapshotContainerAndBucket(ctx, sm, lastSnap, containerName, snapBucket); ok {
			if strings.TrimSpace(containerName) == "" {
				containerName = resolvedCont
			}
			if strings.TrimSpace(snapBucket) == "" {
				snapBucket = resolvedBkt
			}
		}
	}
	phase, _, _ := unstructured.NestedString(sm.Object, "status", "phase")
	activeRestoreSnap, _, _ := unstructured.NestedString(sm.Object, "status", "activeRestoreSnapshotID")
	preempts, _, _ := unstructured.NestedInt64(sm.Object, "status", "preemptionCount")
	coldRestarts, _, _ := unstructured.NestedInt64(sm.Object, "status", "coldRestartCount")
	wlKind, _, _ := unstructured.NestedString(sm.Object, "spec", "workloadKind")
	wlName, _, _ := unstructured.NestedString(sm.Object, "spec", "workloadName")
	fb, _, _ := unstructured.NestedString(sm.Object, "spec", "fallbackPolicy")
	prebuiltWL, _, _ := unstructured.NestedString(sm.Object, "spec", "prebuiltWorkloadName")
	if strings.TrimSpace(prebuiltWL) == "" {
		prebuiltWL = extractPrebuiltWorkloadName(sm.GetLabels(), sm.GetAnnotations())
	}
	explicitKeyFlag, hasExplicitFlag, _ := unstructured.NestedBool(sm.Object, "spec", "explicitWorkloadKey")
	if !hasExplicitFlag {
		explicitKeyFlag = workload.HasExplicitWorkloadKey(sm)
	}
	specFP, _, _ := unstructured.NestedString(sm.Object, "spec", "specFingerprint")
	_, _, smOwnerUID := hibernautParentWorkload(sm)
	if err := gcs.SaveWorkloadStateExcludingSnapshots(ctx, gcsstore.WorkloadState{
		LogicalKey:                logicalKey,
		Namespace:                 sm.GetNamespace(),
		WorkloadKind:              wlKind,
		WorkloadName:              wlName,
		HibernautUID:              strings.TrimSpace(string(sm.GetUID())),
		OwnerUID:                  strings.TrimSpace(string(smOwnerUID)),
		PrebuiltWorkloadName:      strings.TrimSpace(prebuiltWL),
		ExplicitWorkloadKey:       explicitKeyFlag,
		SpecFingerprint:           strings.TrimSpace(specFP),
		ContainerName:             containerName,
		LastSnapshotID:            lastSnap,
		SnapshotBucket:            snapBucket,
		LastSnapshotCreatedAt:     strings.TrimSpace(lastSnapCreatedAt),
		PreviousSnapshotID:        prevSnap,
		PreviousSnapshotBucket:    prevSnapBucket,
		PreviousSnapshotCreatedAt: strings.TrimSpace(prevSnapCreatedAt),
		ActiveRestoreSnapshotID:   strings.TrimSpace(activeRestoreSnap),
		Phase:                     phase,
		PreemptionCount:           preempts,
		ColdRestartCount:          coldRestarts,
		FallbackPolicy:            fb,
		UpdatedAt:                 c.now().UTC(),
	}, excludedSnapshotIDs...); err != nil {
		metrics.RecordWorkloadStateSyncFailure("controller")
		c.log.Error(err, "Failed to persist WorkloadState to object storage",
			"provider", storageLabelForClient(gcs),
			"hibernaut", sm.GetName(),
			"namespace", sm.GetNamespace(),
			"logicalKey", logicalKey,
			"bucket", gcs.Bucket,
		)
		if c.canEmitEvents() && c.allowRateLimitedWarning("workload-state-sync:"+sm.GetNamespace()+"/"+sm.GetName(), 10*time.Minute) {
			baseCtx := ctx
			if baseCtx == nil {
				baseCtx = context.Background()
			}
			evCtx, cancelEv := context.WithTimeout(context.WithoutCancel(baseCtx), 5*time.Second)
			msg := fmt.Sprintf("Failed to sync WorkloadState (%s) to %s://%s: %v", logicalKey, storageSchemeForClient(gcs), gcs.Bucket, err)
			c.emitEvent(evCtx, corev1.EventTypeWarning, events.ReasonWorkloadStateSyncFailed, msg, events.RefFromUnstructured(sm, "hibernaut.gke.io/v1alpha1", "Hibernaut"))
			cancelEv()
		}
	}
}

func snapshotManifestHMACKeyID(gcs *gcsstore.Client) string {
	if gcs == nil {
		return "nil"
	}
	h := sha256.New()
	if gcs.RequireSignedManifests {
		_, _ = h.Write([]byte("req=1;"))
	} else {
		_, _ = h.Write([]byte("req=0;"))
	}
	_, _ = h.Write([]byte("cur="))
	_, _ = h.Write(gcs.ManifestHMACKey)
	_, _ = h.Write([]byte(";prev="))
	_, _ = h.Write(gcs.PreviousManifestHMACKey)
	_, _ = h.Write([]byte(";pfx=" + strings.TrimSpace(gcs.Prefix) + ";url=" + strings.TrimSpace(gcs.BaseURL)))
	return hex.EncodeToString(h.Sum(nil))
}

type verifiedSnapshotResult struct {
	container    string
	bucket       string
	ok           bool
	transientErr error
}

func (c *Controller) resolveCommittedSnapshotContainerAndBucket(ctx context.Context, sm *unstructured.Unstructured, contentUID, preferredContainer string, extraBuckets ...string) (string, string, bool) {
	cand, bkt, ok, _ := c.resolveCommittedSnapshotContainerAndBucketChecked(ctx, sm, contentUID, preferredContainer, extraBuckets...)
	return cand, bkt, ok
}

func (c *Controller) resolveCommittedSnapshotContainerAndBucketWithNS(ctx context.Context, ns string, sm *unstructured.Unstructured, contentUID, preferredContainer string, extraBuckets ...string) (string, string, bool) {
	cand, bkt, ok, _ := c.resolveCommittedSnapshotContainerAndBucketWithNSChecked(ctx, ns, sm, contentUID, preferredContainer, extraBuckets...)
	return cand, bkt, ok
}

func (c *Controller) resolveCommittedSnapshotContainerAndBucketChecked(ctx context.Context, sm *unstructured.Unstructured, contentUID, preferredContainer string, extraBuckets ...string) (string, string, bool, error) {
	ns := ""
	if sm != nil {
		ns = sm.GetNamespace()
	}
	return c.resolveCommittedSnapshotContainerAndBucketWithNSChecked(ctx, ns, sm, contentUID, preferredContainer, extraBuckets...)
}

func (c *Controller) resolveCommittedSnapshotContainerAndBucketWithNSChecked(ctx context.Context, ns string, sm *unstructured.Unstructured, contentUID, preferredContainer string, extraBuckets ...string) (string, string, bool, error) {
	gcs := c.currentGCSClient()
	contentUID = strings.TrimSpace(contentUID)
	if gcs == nil || contentUID == "" {
		return "", "", false, nil
	}
	ns = strings.TrimSpace(ns)
	preferred := strings.TrimSpace(preferredContainer)
	candidates := make([]string, 0, 6)
	if preferred != "" {
		candidates = append(candidates, preferred)
	}
	var smBuckets []string
	var statusContainer string
	if sm != nil {
		if ns == "" {
			ns = strings.TrimSpace(sm.GetNamespace())
		}
		if cn, _, _ := unstructured.NestedString(sm.Object, "status", "containerName"); strings.TrimSpace(cn) != "" {
			statusContainer = strings.TrimSpace(cn)
			if !slices.Contains(candidates, statusContainer) {
				candidates = append(candidates, statusContainer)
			}
		}
		for _, bf := range []string{"snapshotBucket", "inProgressSnapshotBucket", "previousSnapshotBucket"} {
			if bv, _, _ := unstructured.NestedString(sm.Object, "status", bf); strings.TrimSpace(bv) != "" {
				smBuckets = append(smBuckets, strings.TrimSpace(bv))
			}
		}
		if anns := sm.GetAnnotations(); anns != nil && strings.TrimSpace(anns[annSnapshotBucket]) != "" {
			smBuckets = append(smBuckets, strings.TrimSpace(anns[annSnapshotBucket]))
		}
	}
	for _, cand := range []string{"trainer", "pytorch", "worker", "main"} {
		if !slices.Contains(candidates, cand) {
			candidates = append(candidates, cand)
		}
	}

	prefKey := preferred
	if statusContainer != "" && statusContainer != preferred {
		if prefKey == "" {
			prefKey = statusContainer
		} else {
			prefKey = preferred + "\x00" + statusContainer
		}
	}
	hmacKeyID := snapshotManifestHMACKeyID(gcs)
	allExtra := append(append([]string{}, extraBuckets...), smBuckets...)
	buckets := c.candidateBuckets(allExtra...)
	now := c.now()

	for _, bkt := range buckets {
		key := snapshotIndexCacheKey{
			bucket:             bkt,
			namespace:          ns,
			contentUID:         contentUID,
			preferredContainer: prefKey,
			hmacKeyID:          hmacKeyID,
		}
		if cand, cachedBkt, hit := c.snapshotIndexCache.Get(key, now); hit {
			return cand, cachedBkt, true, nil
		}
	}

	var firstTransientErr error
	for _, bkt := range buckets {
		if err := ctx.Err(); err != nil {
			if firstTransientErr == nil {
				firstTransientErr = err
			}
			break
		}
		key := snapshotIndexCacheKey{
			bucket:             bkt,
			namespace:          ns,
			contentUID:         contentUID,
			preferredContainer: prefKey,
			hmacKeyID:          hmacKeyID,
		}
		sfKey := fmt.Sprintf("%s\x00%s\x00%s\x00%s\x00%s", bkt, ns, contentUID, prefKey, hmacKeyID)
		val, sfErr := c.snapshotVerifySF.Do(ctx, sfKey, func(sfCtx context.Context) (interface{}, error) {
			if cand, cachedBkt, hit := c.snapshotIndexCache.Get(key, c.now()); hit {
				return verifiedSnapshotResult{container: cand, bucket: cachedBkt, ok: true}, nil
			}
			client := gcs.WithBucket(bkt).WithNamespace(ns)
			var localTransient error
			for _, cand := range candidates {
				if idx, err := client.VerifySnapshotCommitted(sfCtx, contentUID, cand); err == nil {
					if ns != "" && idx != nil {
						if idxNS := strings.TrimSpace(idx.Namespace); idxNS != "" && idxNS != ns {
							c.log.Info("Rejecting cross-namespace committed snapshot index",
								"expectedNamespace", ns,
								"snapshotNamespace", idxNS,
								"snapshotID", contentUID,
								"container", cand,
								"bucket", bkt,
							)
							continue
						}
					}
					c.snapshotIndexCache.Put(key, cand, bkt, c.now())
					return verifiedSnapshotResult{container: cand, bucket: bkt, ok: true}, nil
				} else if gcsstore.IsTransientVerificationError(err) || errors.Is(err, context.DeadlineExceeded) || errors.Is(err, context.Canceled) {
					if localTransient == nil {
						localTransient = err
					}
					break
				}
			}
			return verifiedSnapshotResult{transientErr: localTransient}, nil
		})
		if sfErr != nil {
			if firstTransientErr == nil {
				firstTransientErr = sfErr
			}
			break
		}
		res, _ := val.(verifiedSnapshotResult)
		if res.ok {
			return res.container, res.bucket, true, nil
		}
		if firstTransientErr == nil && res.transientErr != nil {
			firstTransientErr = res.transientErr
		}
	}
	return "", "", false, firstTransientErr
}

// effectiveCaptureWatchdogDeadline returns the time until which an in-progress Snapshotting CR
// must be protected from premature watchdog rollback and destructive GC. When status.captureDeadline
// is stamped by hibernaut-agent, a 30s post-deadline buffer is added; otherwise fallbackWindow
// (155s for watchdog, 185s for GC) from lastTransitionTime or creationTimestamp is used.
func effectiveCaptureWatchdogDeadline(sm *unstructured.Unstructured, fallbackWindow time.Duration) (time.Time, bool) {
	if sm == nil {
		return time.Time{}, false
	}
	if dlRaw, _, _ := unstructured.NestedString(sm.Object, "status", "captureDeadline"); strings.TrimSpace(dlRaw) != "" {
		if dl, err := time.Parse(time.RFC3339, strings.TrimSpace(dlRaw)); err == nil {
			return dl.Add(30 * time.Second), true
		}
	}
	if lttRaw, _, _ := unstructured.NestedString(sm.Object, "status", "lastTransitionTime"); strings.TrimSpace(lttRaw) != "" {
		if ltt, err := time.Parse(time.RFC3339, strings.TrimSpace(lttRaw)); err == nil {
			return ltt.Add(fallbackWindow), true
		}
	}
	if ct := sm.GetCreationTimestamp(); !ct.IsZero() {
		return ct.Time.Add(fallbackWindow), true
	}
	return time.Time{}, false
}

func (c *Controller) reconcileInterruptedOrSupersededSnapshots(ctx context.Context, sm *unstructured.Unstructured, dm desiredMigration) *unstructured.Unstructured {
	if c.currentGCSClient() == nil || sm == nil {
		return sm
	}
	ns := sm.GetNamespace()
	name := sm.GetName()
	phase, _, _ := unstructured.NestedString(sm.Object, "status", "phase")
	lastSnapshotID, _, _ := unstructured.NestedString(sm.Object, "status", "lastSnapshotID")
	snapshotBucket, _, _ := unstructured.NestedString(sm.Object, "status", "snapshotBucket")
	previousSnapshotID, _, _ := unstructured.NestedString(sm.Object, "status", "previousSnapshotID")
	previousSnapshotBucket, _, _ := unstructured.NestedString(sm.Object, "status", "previousSnapshotBucket")
	inProgressSnapshotID, _, _ := unstructured.NestedString(sm.Object, "status", "inProgressSnapshotID")
	inProgressSnapshotBucket, _, _ := unstructured.NestedString(sm.Object, "status", "inProgressSnapshotBucket")
	containerName, _, _ := unstructured.NestedString(sm.Object, "status", "containerName")
	activePod, _, _ := unstructured.NestedString(sm.Object, "status", "activePod")
	restoreTargetSnapshotID, _, _ := unstructured.NestedString(sm.Object, "status", "restoreTargetSnapshotID")
	now := c.now()
	c.recordFailedSnapshotProtection(sm, now)

	// 1. Commit-Gated N-1 Deletion: retain previousSnapshotID (N-1) while N is still
	// migrating/restoring so can fall back to N-1 on restore failure, and skip
	// deletion whenever an active restore lease or 24h failed-snapshot TTL applies.
	if previousSnapshotID != "" &&
		lastSnapshotID != "" &&
		previousSnapshotID != lastSnapshotID &&
		phase == "Resumed" &&
		strings.TrimSpace(restoreTargetSnapshotID) != previousSnapshotID &&
		!isSnapshotActivelyRestoring(sm, previousSnapshotID, now) &&
		!isWithinFailedSnapshotTTL(sm, c.effectiveFailedSnapshotTTL(), now) {
		if _, verifiedBkt, ok := c.resolveCommittedSnapshotContainerAndBucket(ctx, sm, lastSnapshotID, containerName, snapshotBucket); ok {
			liveSM, lErr := c.dynClient.Resource(hibernautGVR).Namespace(ns).Get(ctx, name, metav1.GetOptions{})
			if lErr == nil && liveSM != nil {
				livePhase, _, _ := unstructured.NestedString(liveSM.Object, "status", "phase")
				liveLast, _, _ := unstructured.NestedString(liveSM.Object, "status", "lastSnapshotID")
				livePrev, _, _ := unstructured.NestedString(liveSM.Object, "status", "previousSnapshotID")
				livePrevBkt, _, _ := unstructured.NestedString(liveSM.Object, "status", "previousSnapshotBucket")
				liveSnapBkt, _, _ := unstructured.NestedString(liveSM.Object, "status", "snapshotBucket")
				liveRT, _, _ := unstructured.NestedString(liveSM.Object, "status", "restoreTargetSnapshotID")
				if livePhase == "Resumed" &&
					liveLast == lastSnapshotID &&
					livePrev == previousSnapshotID &&
					strings.TrimSpace(liveRT) != previousSnapshotID &&
					!isSnapshotActivelyRestoring(liveSM, previousSnapshotID, now) &&
					!isWithinFailedSnapshotTTL(liveSM, c.effectiveFailedSnapshotTTL(), now) {
					smCopy := liveSM.DeepCopy()
					status, _, _ := unstructured.NestedMap(smCopy.Object, "status")
					if status == nil {
						status = map[string]interface{}{}
					}
					prevDeleted, _, _ := unstructured.NestedInt64(smCopy.Object, "status", "gcDeletedSnapshots")
					curMsg, _, _ := unstructured.NestedString(smCopy.Object, "status", "message")
					if !strings.Contains(curMsg, previousSnapshotID) {
						curMsg += fmt.Sprintf(" [GC: scheduled deletion of superseded snapshot %s]", previousSnapshotID)
					}
					if liveSnapBkt == "" && verifiedBkt != "" {
						status["snapshotBucket"] = verifiedBkt
					}
					status["previousSnapshotID"] = ""
					status["previousSnapshotBucket"] = ""
					status["previousSnapshotCreatedAt"] = ""
					status["gcDeletedSnapshots"] = prevDeleted + 1
					status["message"] = curMsg
					_ = unstructured.SetNestedMap(smCopy.Object, status, "status")
					if updated, uErr := c.dynClient.Resource(hibernautGVR).Namespace(ns).UpdateStatus(ctx, smCopy, metav1.UpdateOptions{}); uErr == nil {
						sm = updated
						if refreshed := c.persistAuthorizedGCOnHibernautWithClient(ctx, c.dynClient, ns, name, "", previousSnapshotID); refreshed != nil {
							sm = refreshed
						}
						c.syncWorkloadStateToGCS(ctx, sm, dm.LogicalKey)
						c.enqueueAsyncSnapshotDelete(ctx, ns, previousSnapshotID, cmp.Or(livePrevBkt, previousSnapshotBucket))
					}
				}
			}
		}
	}

	// 1b. Post-Resume Fallback Pruning when maxFallbackSnapshots == 0.
	sm = c.pruneFallbackSnapshotIfZeroOnResume(ctx, sm, dm)

	// 1c. Proactive Snapshot Age Expiry while Migrating/Pending/Suspended waiting for
	// GPU capacity or Kueue re-admission, so stale snapshots are pruned promptly and
	// annExpiredSnapshotID is stamped before any Pending Pod schedules onto a GPU node.
	if phase == "Migrating" || phase == "Pending" || phase == "Suspended" {
		hasRunningPod := false
		if pods, pErr := c.listPodsForMigrationReadOnly(ctx, ns, name); pErr == nil {
			for _, p := range pods {
				if p != nil && p.DeletionTimestamp == nil &&
					p.Annotations[workload.AnnotationDisownedOnPreemption] != "true" &&
					p.Status.Phase == corev1.PodRunning &&
					strings.TrimSpace(p.Annotations[annRestoreFrom]) == "" &&
					podMatchesMigration(p, name) {
					hasRunningPod = true
					break
				}
			}
		}
		if !hasRunningPod {
			if updatedSM, _, _, _ := c.expireStaleSnapshotsIfNeeded(ctx, sm, ns, nil, &dm, false); updatedSM != nil {
				sm = updatedSM
				phase, _, _ = unstructured.NestedString(sm.Object, "status", "phase")
				lastSnapshotID, _, _ = unstructured.NestedString(sm.Object, "status", "lastSnapshotID")
				previousSnapshotID, _, _ = unstructured.NestedString(sm.Object, "status", "previousSnapshotID")
			}
		}
	}

	// 2. Interrupted Snapshot Recovery.
	if phase == "Snapshotting" && inProgressSnapshotID != "" {
		podStillSnapshotting := false
		snapElapsed := time.Duration(0)
		if ltt, _, _ := unstructured.NestedString(sm.Object, "status", "lastTransitionTime"); ltt != "" {
			if parsed, pErr := time.Parse(time.RFC3339, ltt); pErr == nil && now.After(parsed) {
				snapElapsed = now.Sub(parsed)
			}
		} else if ct := sm.GetCreationTimestamp(); !ct.IsZero() && now.After(ct.Time) {
			snapElapsed = now.Sub(ct.Time)
		}
		currentNode, _, _ := unstructured.NestedString(sm.Object, "status", "currentNode")
		preemptedNode, _, _ := unstructured.NestedString(sm.Object, "status", "preemptedNode")
		captureDeadlineRaw, _, _ := unstructured.NestedString(sm.Object, "status", "captureDeadline")
		if strings.TrimSpace(preemptedNode) != "" &&
			strings.TrimSpace(currentNode) != "" &&
			strings.TrimSpace(currentNode) == strings.TrimSpace(preemptedNode) &&
			c.clientset != nil {
			// Declarative fallback: cordon ONLY confirmed Spot-preempted nodes (never healthy
			// nodes during Kueue/API evictions where preemptedNode is empty), stamping reboot-recovery metadata.
			_ = c.cordonPreemptedNode(ctx, strings.TrimSpace(currentNode))
		}
		withinCaptureWindow := true
		if dl, hasDL := effectiveCaptureWatchdogDeadline(sm, 155*time.Second); hasDL {
			withinCaptureWindow = now.Before(dl)
		}
		if withinCaptureWindow {
			nodeName := strings.TrimSpace(currentNode)
			podExists := false
			if activePod != "" && c.clientset != nil {
				if cachedPod := c.getCachedPodReadOnly(ns, activePod); cachedPod != nil {
					podExists = true
					if nodeName == "" {
						nodeName = strings.TrimSpace(cachedPod.Spec.NodeName)
					}
				} else if p, pErr := c.clientset.CoreV1().Pods(ns).Get(ctx, activePod, metav1.GetOptions{}); pErr == nil {
					podExists = true
					if nodeName == "" {
						nodeName = strings.TrimSpace(p.Spec.NodeName)
					}
				} else if !apierrors.IsNotFound(pErr) {
					podExists = true
				}
			}
			// Do not require p.Status.Phase == PodRunning or activePod existence when captureDeadline
			// or currentNode is tracked: during post-dump GCS tail upload (pipeSession.Finish) on
			// evicted/disowned pods, container PID 1 has exited and the pod may already be deleted
			// while hibernaut-agent on nodeName is still uploading tail chunks within captureDeadline.
			if (podExists || nodeName != "" || strings.TrimSpace(captureDeadlineRaw) != "" || snapElapsed < 15*time.Second) &&
				c.isPodNodeAlive(ctx, nodeName, snapElapsed) {
				podStillSnapshotting = true
			}
		}
		if !podStillSnapshotting {
			liveSM, lErr := c.dynClient.Resource(hibernautGVR).Namespace(ns).Get(ctx, name, metav1.GetOptions{})
			if lErr != nil || liveSM == nil {
				return sm
			}
			livePhase, _, _ := unstructured.NestedString(liveSM.Object, "status", "phase")
			liveInProg, _, _ := unstructured.NestedString(liveSM.Object, "status", "inProgressSnapshotID")
			if livePhase != "Snapshotting" || liveInProg != inProgressSnapshotID {
				return liveSM
			}
			if dl, hasDL := effectiveCaptureWatchdogDeadline(liveSM, 155*time.Second); !hasDL || now.Before(dl) {
				liveCurrentNode, _, _ := unstructured.NestedString(liveSM.Object, "status", "currentNode")
				liveActivePod, _, _ := unstructured.NestedString(liveSM.Object, "status", "activePod")
				liveDL, _, _ := unstructured.NestedString(liveSM.Object, "status", "captureDeadline")
				liveNodeName := strings.TrimSpace(liveCurrentNode)
				livePodExists := false
				if liveActivePod != "" && c.clientset != nil {
					if p, pErr := c.clientset.CoreV1().Pods(ns).Get(ctx, liveActivePod, metav1.GetOptions{}); pErr == nil {
						livePodExists = true
						if liveNodeName == "" {
							liveNodeName = strings.TrimSpace(p.Spec.NodeName)
						}
					} else if !apierrors.IsNotFound(pErr) {
						livePodExists = true
					}
				}
				if (livePodExists || liveNodeName != "" || strings.TrimSpace(liveDL) != "" || snapElapsed < 15*time.Second) &&
					c.isPodNodeAliveLive(ctx, liveNodeName, snapElapsed) {
					return liveSM
				}
			}

			smCopy := liveSM.DeepCopy()
			lastSnapshotID, _, _ = unstructured.NestedString(smCopy.Object, "status", "lastSnapshotID")
			snapshotBucket, _, _ = unstructured.NestedString(smCopy.Object, "status", "snapshotBucket")
			previousSnapshotID, _, _ = unstructured.NestedString(smCopy.Object, "status", "previousSnapshotID")
			previousSnapshotBucket, _, _ = unstructured.NestedString(smCopy.Object, "status", "previousSnapshotBucket")
			inProgressSnapshotBucket, _, _ = unstructured.NestedString(smCopy.Object, "status", "inProgressSnapshotBucket")
			containerName, _, _ = unstructured.NestedString(smCopy.Object, "status", "containerName")
			activePod, _, _ = unstructured.NestedString(smCopy.Object, "status", "activePod")
			currentNode, _, _ = unstructured.NestedString(smCopy.Object, "status", "currentNode")

			status, _, _ := unstructured.NestedMap(smCopy.Object, "status")
			if status == nil {
				status = map[string]interface{}{}
			}
			nextPhase := "Migrating"
			if dm.Suspended || dm.KueueEvicted {
				nextPhase = "Suspended"
			}
			nextTargetNode := ""
			if nextPhase == "Migrating" {
				nextTargetNode = c.activeScheduledReplacementNode(ctx, ns, name, currentNode)
			}
			matchedCont, verifiedBkt, ok, transientErr := c.resolveCommittedSnapshotContainerAndBucketChecked(ctx, smCopy, inProgressSnapshotID, containerName, inProgressSnapshotBucket)
			if transientErr != nil {
				c.log.Info("Skipping interrupted snapshot watchdog tick after transient GCS verification error",
					"migration", name, "snapshotID", inProgressSnapshotID, "error", transientErr.Error())
				return smCopy
			}
			if ok {
				c.log.Info("Promoting completed in-progress snapshot after source pod exit",
					"migration", name, "snapshotID", inProgressSnapshotID, "bucket", verifiedBkt)
				priorLastCreatedAt, _, _ := unstructured.NestedString(smCopy.Object, "status", "lastSnapshotCreatedAt")
				if lastSnapshotID != "" && lastSnapshotID != inProgressSnapshotID {
					status["previousSnapshotID"] = lastSnapshotID
					status["previousSnapshotBucket"] = snapshotBucket
					status["previousSnapshotCreatedAt"] = strings.TrimSpace(priorLastCreatedAt)
				}
				promotedCreatedAt := c.resolveSnapshotCreatedAt(ctx, ns, nil, inProgressSnapshotID, verifiedBkt, cmp.Or(matchedCont, containerName), false)
				if promotedCreatedAt.IsZero() {
					promotedCreatedAt = now.UTC()
				}
				status["lastSnapshotID"] = inProgressSnapshotID
				status["snapshotBucket"] = verifiedBkt
				status["lastSnapshotCreatedAt"] = promotedCreatedAt.UTC().Format(time.RFC3339)
				status["inProgressSnapshotID"] = ""
				status["inProgressSnapshotBucket"] = ""
				status["captureDeadline"] = ""
				status["activePod"] = ""
				status["activePodUID"] = ""
				status["currentNode"] = ""
				status["targetNode"] = nextTargetNode
				status["restoreAttempts"] = int64(0)
				status["restoreTargetSnapshotID"] = ""
				status["exhaustedSnapshotID"] = ""
				status["antiAffinityRelaxed"] = false
				status["failedRestoreNodes"] = []interface{}{}
				status["incompatibleRestoreNodes"] = []interface{}{}
				status["incompatibleAccelerators"] = []interface{}{}
				delete(status, "targetAccelerator")
				if matchedCont != "" {
					status["containerName"] = matchedCont
				}
				status["phase"] = nextPhase
				storageScheme := "gs"
				if curGCS := c.currentGCSClient(); curGCS != nil && curGCS.IsS3() {
					storageScheme = "s3"
				}
				status["message"] = fmt.Sprintf("Snapshot %s verified committed in %s://%s after pod termination; state=%s", inProgressSnapshotID, storageScheme, verifiedBkt, nextPhase)
				status["lastTransitionTime"] = now.UTC().Format(time.RFC3339)
				_ = unstructured.SetNestedMap(smCopy.Object, status, "status")
				updated, uErr := c.dynClient.Resource(hibernautGVR).Namespace(ns).UpdateStatus(ctx, smCopy, metav1.UpdateOptions{})
				if uErr != nil {
					c.log.Info("Skipping post-promotion cleanup after UpdateStatus conflict or error",
						"migration", name, "snapshotID", inProgressSnapshotID, "error", uErr.Error())
					return liveSM
				}
				c.detectAndWarnStaleCRDSchema(ctx, ns, name, status, updated)
				sm = updated
				if nextTargetNode != "" {
					if refreshed := c.persistAuthorizedGCOnHibernautWithClient(ctx, c.dynClient, ns, name, nextTargetNode); refreshed != nil {
						sm = refreshed
					}
				}
				c.syncWorkloadStateToGCS(ctx, sm, dm.LogicalKey)
				if previousSnapshotID != "" && previousSnapshotID != lastSnapshotID && previousSnapshotID != inProgressSnapshotID {
					if !isSnapshotActivelyRestoring(sm, previousSnapshotID, now) && !isWithinFailedSnapshotTTL(sm, c.effectiveFailedSnapshotTTL(), now) {
						if refreshed := c.persistAuthorizedGCOnHibernautWithClient(ctx, c.dynClient, ns, name, "", previousSnapshotID); refreshed != nil {
							sm = refreshed
						}
						c.enqueueAsyncSnapshotDelete(ctx, ns, previousSnapshotID, previousSnapshotBucket)
					}
				}
			} else {
				prog := c.inspectSnapshotProgressAcrossBuckets(ctx, ns, inProgressSnapshotID, containerName, inProgressSnapshotBucket)
				partialNote := ""
				if prog != nil && prog.UploadedBytes > 0 {
					gib := float64(prog.UploadedBytes) / (1024 * 1024 * 1024)
					elapsedSec := 0.0
					if !prog.StartedAt.IsZero() && !prog.LastObjectAt.IsZero() && prog.LastObjectAt.After(prog.StartedAt) {
						elapsedSec = prog.LastObjectAt.Sub(prog.StartedAt).Seconds()
					}
					if prog.AvgThroughputMBps > 0 {
						partialNote = fmt.Sprintf(" (partial capture before preemption: %.2f GiB across %d chunks/%d objects in %.1fs at %.1f MiB/s)",
							gib, prog.UploadedChunks, prog.UploadedObjects, elapsedSec, prog.AvgThroughputMBps)
					} else {
						partialNote = fmt.Sprintf(" (partial capture before preemption: %.2f GiB across %d chunks/%d objects)",
							gib, prog.UploadedChunks, prog.UploadedObjects)
					}
					c.log.Info("Interrupted preemption snapshot partial progress telemetry",
						"migration", name,
						"interruptedSnapshotID", inProgressSnapshotID,
						"bucket", prog.Bucket,
						"partialBytes", prog.UploadedBytes,
						"partialGiB", fmt.Sprintf("%.2f", gib),
						"completedChunks", prog.UploadedChunks,
						"partialObjects", prog.UploadedObjects,
						"elapsedSec", fmt.Sprintf("%.1f", elapsedSec),
						"throughputMiBps", fmt.Sprintf("%.1f", prog.AvgThroughputMBps),
					)
				}
				status["inProgressSnapshotID"] = ""
				status["inProgressSnapshotBucket"] = ""
				status["captureDeadline"] = ""
				status["activePod"] = ""
				status["activePodUID"] = ""
				status["currentNode"] = ""
				status["targetNode"] = nextTargetNode
				var emitColdRestart bool
				var coldMsg string
				var expiredEventMsg string
				var expiredSnapRefs []snapshotRef
				var excludedStateIDs []string
				var expiredAnnVal string
				allowEmptyStateSync := false

				rollbackLastID := lastSnapshotID
				rollbackLastBkt := snapshotBucket
				if rollbackLastID != "" {
					if maxAge := c.effectiveMaxSnapshotAge(liveSM, nil, dm.Annotations); maxAge > 0 {
						lastCreatedAt := c.resolveSnapshotCreatedAt(ctx, ns, liveSM, rollbackLastID, rollbackLastBkt, containerName, false)
						if isSnapshotExpiredByAge(lastCreatedAt, maxAge, now) {
							expiredAge := now.Sub(lastCreatedAt).Round(time.Second)
							expiredEventMsg = fmt.Sprintf("Snapshot %s expired (age %s exceeds maxSnapshotAge %s)", rollbackLastID, expiredAge, maxAge)
							expiredSnapRefs = append(expiredSnapRefs, snapshotRef{id: rollbackLastID, bucket: rollbackLastBkt})
							excludedStateIDs = append(excludedStateIDs, rollbackLastID)

							prevStillFresh := false
							var prevCreatedAt time.Time
							if previousSnapshotID != "" && previousSnapshotID != rollbackLastID {
								prevCreatedAt = c.resolveSnapshotCreatedAt(ctx, ns, liveSM, previousSnapshotID, previousSnapshotBucket, containerName, true)
								if !isSnapshotExpiredByAge(prevCreatedAt, maxAge, now) {
									prevStillFresh = true
								} else {
									expiredSnapRefs = append(expiredSnapRefs, snapshotRef{id: previousSnapshotID, bucket: previousSnapshotBucket})
									excludedStateIDs = append(excludedStateIDs, previousSnapshotID)
								}
							}
							prevDeleted, _, _ := unstructured.NestedInt64(smCopy.Object, "status", "gcDeletedSnapshots")
							status["gcDeletedSnapshots"] = prevDeleted + int64(len(expiredSnapRefs))
							if prevStillFresh {
								status["lastSnapshotID"] = previousSnapshotID
								status["snapshotBucket"] = previousSnapshotBucket
								if !prevCreatedAt.IsZero() {
									status["lastSnapshotCreatedAt"] = prevCreatedAt.UTC().Format(time.RFC3339)
								} else {
									status["lastSnapshotCreatedAt"] = ""
								}
								status["previousSnapshotID"] = ""
								status["previousSnapshotBucket"] = ""
								status["previousSnapshotCreatedAt"] = ""
								rollbackLastID = previousSnapshotID
								rollbackLastBkt = previousSnapshotBucket
							} else {
								status["lastSnapshotID"] = ""
								status["snapshotBucket"] = ""
								status["lastSnapshotCreatedAt"] = ""
								status["previousSnapshotID"] = ""
								status["previousSnapshotBucket"] = ""
								status["previousSnapshotCreatedAt"] = ""
								status["restoreTargetSnapshotID"] = ""
								allowEmptyStateSync = true
								expiredAnnVal = formatExpiredSnapshotAnnotation(inProgressSnapshotID, lastSnapshotID, previousSnapshotID)
								rollbackLastID = ""
								rollbackLastBkt = ""
							}
						}
					}
				}

				if rollbackLastID != "" {
					c.log.Info("Rolling back to previous committed snapshot after interrupted preemption snapshot",
						"migration", name,
						"interruptedSnapshotID", inProgressSnapshotID,
						"rollbackSnapshotID", rollbackLastID,
					)
					status["phase"] = nextPhase
					status["message"] = fmt.Sprintf("Snapshot %s interrupted before deadline%s; cleaning up partial objects and rolling back to previous committed snapshot %s", inProgressSnapshotID, partialNote, rollbackLastID)
				} else if workload.NormalizeFallbackPolicy(dm.FallbackPolicy) == workload.FallbackColdRestart {
					coldCount, _, _ := unstructured.NestedInt64(smCopy.Object, "status", "coldRestartCount")
					if expiredEventMsg != "" {
						coldMsg = fmt.Sprintf("Snapshot %s interrupted before deadline%s and %s; fallbackPolicy=ColdRestart restarting from step 0", inProgressSnapshotID, partialNote, expiredEventMsg)
						status["lastColdRestartReason"] = expiredEventMsg
					} else {
						coldMsg = fmt.Sprintf("Snapshot %s interrupted with no prior snapshot%s; fallbackPolicy=ColdRestart restarting from step 0", inProgressSnapshotID, partialNote)
					}
					status["phase"] = "Migrating (ColdRestart)"
					status["activePod"] = ""
					status["activePodUID"] = ""
					status["coldRestartCount"] = coldCount + 1
					status["message"] = coldMsg
					emitColdRestart = true
				} else {
					status["phase"] = "Failed"
					if expiredEventMsg != "" {
						status["message"] = fmt.Sprintf("hibernaut %s/%s: Snapshot %s interrupted before deadline%s and %s under fallback-policy=Fail; refusing step-0 cold restart",
							ns, name, inProgressSnapshotID, partialNote, expiredEventMsg)
					} else {
						status["message"] = fmt.Sprintf("Snapshot %s interrupted before deadline%s and no previous snapshot exists", inProgressSnapshotID, partialNote)
					}
				}
				status["lastTransitionTime"] = now.UTC().Format(time.RFC3339)
				_ = unstructured.SetNestedMap(smCopy.Object, status, "status")
				// Perform resourceVersion-checked UpdateStatus rollback FIRST.
				// If UpdateStatus fails (e.g. 409 Conflict because hibernaut-agent concurrently
				// promoted the snapshot), skip GCS deletion completely on this tick.
				updated, uErr := c.dynClient.Resource(hibernautGVR).Namespace(ns).UpdateStatus(ctx, smCopy, metav1.UpdateOptions{})
				if uErr != nil {
					c.log.Info("Skipping interrupted snapshot GCS deletion after UpdateStatus conflict or error",
						"migration", name, "snapshotID", inProgressSnapshotID, "error", uErr.Error())
					return liveSM
				}
				sm = updated
				if expiredAnnVal != "" && status["phase"] != "Failed" {
					annCopy := sm.DeepCopy()
					anns := annCopy.GetAnnotations()
					if anns == nil {
						anns = make(map[string]string, 1)
					}
					if anns[annExpiredSnapshotID] != expiredAnnVal {
						anns[annExpiredSnapshotID] = expiredAnnVal
						annCopy.SetAnnotations(anns)
						if annUpdated, aErr := c.dynClient.Resource(hibernautGVR).Namespace(ns).Update(ctx, annCopy, metav1.UpdateOptions{}); aErr == nil && annUpdated != nil {
							sm = annUpdated
						}
					}
				}
				if expiredEventMsg != "" && c.canEmitEvents() {
					c.emitEvent(ctx, corev1.EventTypeWarning, events.ReasonSnapshotExpired, expiredEventMsg,
						events.RefFromUnstructured(sm, "hibernaut.gke.io/v1alpha1", "Hibernaut"),
						events.ObjectRef{APIVersion: dm.OwnerAPIVer, Kind: dm.WorkloadKind, Namespace: dm.Namespace, Name: dm.WorkloadName, UID: dm.OwnerUID},
					)
				}
				if emitColdRestart {
					metrics.Default().RecordColdRestart("checkpoint")
					c.emitEvent(ctx, corev1.EventTypeWarning, events.ReasonColdRestartFallback, coldMsg,
						events.RefFromUnstructured(sm, "hibernaut.gke.io/v1alpha1", "Hibernaut"),
						events.ObjectRef{APIVersion: dm.OwnerAPIVer, Kind: dm.WorkloadKind, Namespace: dm.Namespace, Name: dm.WorkloadName, UID: dm.OwnerUID},
					)
				}
				if allowEmptyStateSync || len(excludedStateIDs) > 0 {
					c.syncWorkloadStateToGCSAllowEmpty(ctx, sm, dm.LogicalKey, allowEmptyStateSync, excludedStateIDs...)
				} else {
					c.syncWorkloadStateToGCS(ctx, sm, dm.LogicalKey)
				}
				c.enqueueAsyncSnapshotDelete(ctx, ns, inProgressSnapshotID, inProgressSnapshotBucket)
				for _, expRef := range expiredSnapRefs {
					c.enqueueAsyncSnapshotDelete(ctx, ns, expRef.id, expRef.bucket)
				}
				expIDs := make([]string, 0, len(expiredSnapRefs)+1)
				expIDs = append(expIDs, inProgressSnapshotID)
				for _, expRef := range expiredSnapRefs {
					expIDs = append(expIDs, expRef.id)
				}
				if refreshed := c.persistAuthorizedGCOnHibernautWithClient(ctx, c.dynClient, ns, name, strings.TrimSpace(currentNode), expIDs...); refreshed != nil {
					sm = refreshed
				}
				if nextTargetNode != "" && nextTargetNode != strings.TrimSpace(currentNode) {
					if refreshed := c.persistAuthorizedGCOnHibernautWithClient(ctx, c.dynClient, ns, name, nextTargetNode); refreshed != nil {
						sm = refreshed
					}
				}
			}
			if activePod != "" && !dm.Suspended && status["phase"] != "Failed" {
				p := c.getCachedPodReadOnly(ns, activePod)
				if p == nil && c.clientset != nil {
					if fetched, pErr := c.clientset.CoreV1().Pods(ns).Get(ctx, activePod, metav1.GetOptions{}); pErr == nil {
						p = fetched
					}
				}
				if p != nil && podRecreatableByController(p) {
					c.disownAndDeletePod(ctx, ns, activePod)
				}
			}
		}
	}

	// 3. Ensure any lingering source Pod in Migrating phase (when not suspended) is disowned.
	if phase == "Migrating" && !dm.Suspended && activePod != "" && lastSnapshotID != "" {
		p := c.getCachedPodReadOnly(ns, activePod)
		if p == nil && c.clientset != nil {
			if fetched, pErr := c.clientset.CoreV1().Pods(ns).Get(ctx, activePod, metav1.GetOptions{}); pErr == nil {
				p = fetched
			}
		}
		if p != nil {
			rf := strings.TrimSpace(p.Annotations[annRestoreFrom])
			if podRecreatableByController(p) &&
				rf != lastSnapshotID &&
				(previousSnapshotID == "" || rf != previousSnapshotID) &&
				(strings.TrimSpace(restoreTargetSnapshotID) == "" || rf != strings.TrimSpace(restoreTargetSnapshotID)) &&
				!strings.HasPrefix(rf, pendingRestorePrefix) {
				c.disownAndDeletePod(ctx, ns, activePod)
			}
		}
	}
	return sm
}

func isPodNodeConditionsAlive(node *corev1.Node, snapElapsed time.Duration) bool {
	if node == nil {
		return false
	}
	for _, cond := range node.Status.Conditions {
		if cond.Type == corev1.NodeReady {
			// When GKE kubelet begins GracefulNodeShutdown on Spot preemption, it immediately
			// sets NodeReady to ConditionFalse (Reason: KubeletNotReady, "node is shutting down")
			// while continuing to run preStop hooks for up to 133s. Only ConditionUnknown
			// (kubelet stopped heartbeating after physical VM power-off) indicates a dead node.
			if cond.Status == corev1.ConditionUnknown && snapElapsed > 15*time.Second {
				return false
			}
			return true
		}
	}
	return true
}

func (c *Controller) isPodNodeAlive(ctx context.Context, nodeName string, snapElapsed time.Duration) bool {
	if nodeName == "" || c.clientset == nil {
		return true
	}
	if cached := c.getCachedNodeReadOnly(nodeName); cached != nil && isPodNodeConditionsAlive(cached, snapElapsed) {
		return true
	}
	return c.isPodNodeAliveLive(ctx, nodeName, snapElapsed)
}

func (c *Controller) isPodNodeAliveLive(ctx context.Context, nodeName string, snapElapsed time.Duration) bool {
	if nodeName == "" || c.clientset == nil {
		return true
	}
	node, err := c.clientset.CoreV1().Nodes().Get(ctx, nodeName, metav1.GetOptions{})
	if err != nil {
		if apierrors.IsNotFound(err) && snapElapsed > 5*time.Second {
			return false
		}
		return true
	}
	return isPodNodeConditionsAlive(node, snapElapsed)
}

// disownActiveCapturePodOnReadmission detaches a terminating
// capturing source Pod's metadata from its parent controller (without force-deleting
// the Pod) when Kueue re-admits the workload mid-capture (!dm.Suspended &&
// !dm.KueueEvicted && inProgressSnapshotID != ""). Disowning metadata immediately
// clears Job.status.terminating so job-controller, jobset, or pytorchjob spawns the
// replacement Pod (restore-from=pending:<inProgressSnapshotID>) for parallel LiveTail
// while the source Pod continues uploading chunks inside terminationGracePeriodSeconds.
func (c *Controller) disownActiveCapturePodOnReadmission(ctx context.Context, sm *unstructured.Unstructured, dm desiredMigration, inProgSnapID string) {
	if c == nil || c.clientset == nil || sm == nil || inProgSnapID == "" || dm.Suspended || dm.KueueEvicted || dm.Completed {
		return
	}
	if dm.WorkloadKind == workload.KindStatefulSet || dm.WorkloadKind == workload.KindPod {
		return
	}
	activePod, _, _ := unstructured.NestedString(sm.Object, "status", "activePod")
	currentNode, _, _ := unstructured.NestedString(sm.Object, "status", "currentNode")
	activePod = strings.TrimSpace(activePod)
	currentNode = strings.TrimSpace(currentNode)

	var candidates []*corev1.Pod
	seenNames := make(map[string]bool)
	if listed, err := c.listPodsForMigrationReadOnly(ctx, dm.Namespace, dm.Name); err == nil {
		for _, p := range listed {
			if p != nil && p.Name != "" && !seenNames[p.Name] {
				seenNames[p.Name] = true
				candidates = append(candidates, p)
			}
		}
	}
	if activePod != "" && !seenNames[activePod] {
		if cached := c.getCachedPodReadOnly(dm.Namespace, activePod); cached != nil {
			seenNames[activePod] = true
			candidates = append(candidates, cached)
		} else if fetched, gErr := c.clientset.CoreV1().Pods(dm.Namespace).Get(ctx, activePod, metav1.GetOptions{}); gErr == nil && fetched != nil {
			seenNames[activePod] = true
			candidates = append(candidates, fetched)
		}
	}

	pendingTag := pendingRestorePrefix + inProgSnapID
	for _, p := range candidates {
		if p == nil || p.DeletionTimestamp == nil || len(p.OwnerReferences) == 0 {
			continue
		}
		if strings.TrimSpace(p.Annotations[annRestoreFrom]) == pendingTag {
			continue
		}
		matchesActive := activePod != "" && p.Name == activePod
		matchesNode := podMatchesMigration(p, dm.Name) && (currentNode == "" || strings.TrimSpace(p.Spec.NodeName) == currentNode)
		if !matchesActive && !matchesNode {
			continue
		}
		if disowned, _, fixed := c.disownPodMetadataOnly(ctx, dm.Namespace, p.Name, p.UID, true); disowned && !fixed {
			c.log.Info("Disowned mid-capture source Pod after Kueue re-admission to unlock parallel LiveTail replacement Pod",
				"hibernaut", dm.Name,
				"namespace", dm.Namespace,
				"pod", p.Name,
				"inProgressSnapshotID", inProgSnapID,
			)
		}
	}
}

func (c *Controller) disownPodMetadataOnly(
	ctx context.Context,
	ns, name string,
	expectedUID types.UID,
	requireTerminating bool,
) (disownedOK bool, targetUID types.UID, fixedIdentity bool) {
	return c.disownPodMetadataOnlyIf(ctx, ns, name, expectedUID, requireTerminating, nil, "")
}

// podMetadataAlreadyDisowned reports whether a previous Phase 1 already stripped every
// OwnerReference from pod and marked it hibernaut.gke.io/disowned-on-preemption.
func podMetadataAlreadyDisowned(pod *corev1.Pod) bool {
	return pod != nil && len(pod.OwnerReferences) == 0 &&
		pod.Annotations[workload.AnnotationDisownedOnPreemption] == "true"
}

// disownPodMetadataOnlyIf runs the two-phase disownPodMetadataOnly sequence, but first
// requires precondition(livePod) on every live Pod read that still precedes Phase 1.
// Phase 1 sends the exact ResourceVersion that precondition inspected, so if the Pod
// changes in between (for example, kube-scheduler binds it), kube-apiserver rejects
// Phase 1 with a Conflict and the retry re-evaluates precondition on the fresh object.
// A Pod that Phase 1 already orphaned skips precondition so Phase 2 can always finish.
// A non-empty disownReason is stamped as hibernaut.gke.io/disowned-reason in Phase 1.
func (c *Controller) disownPodMetadataOnlyIf(
	ctx context.Context,
	ns, name string,
	expectedUID types.UID,
	requireTerminating bool,
	precondition func(*corev1.Pod) bool,
	disownReason string,
) (disownedOK bool, targetUID types.UID, fixedIdentity bool) {
	if name == "" || c.clientset == nil {
		return false, "", false
	}
	var (
		parentJobName string
		wokeParentJob bool
	)
	for attempt := 0; attempt < 3; attempt++ {
		livePod, err := c.clientset.CoreV1().Pods(ns).Get(ctx, name, metav1.GetOptions{})
		if err != nil {
			if apierrors.IsNotFound(err) {
				if parentJobName != "" && !wokeParentJob {
					wakeParentBatchJobAfterDisown(ctx, c.clientset, ns, parentJobName, name)
				}
				return true, targetUID, false
			}
			return false, "", false
		}
		if expectedUID != "" && livePod.UID != expectedUID {
			return false, "", false
		}
		if requireTerminating && livePod.DeletionTimestamp == nil {
			return false, livePod.UID, false
		}
		alreadyDisowned := podMetadataAlreadyDisowned(livePod)
		alreadyDisownedForReason := alreadyDisowned && disownReason != "" && livePod.Annotations[workload.AnnotationDisownedReason] == disownReason
		if disownReason != "" && !alreadyDisownedForReason && metav1.GetControllerOfNoCopy(livePod) == nil {
			// Another actor (for example, hibernaut-agent mid-capture on preemption) already
			// disowned the Pod without disownReason; never stamp disownReason onto it.
			return false, livePod.UID, false
		}
		bypassPrecond := alreadyDisowned
		if disownReason != "" {
			bypassPrecond = alreadyDisownedForReason
		}
		if precondition != nil && !bypassPrecond && !precondition(livePod) {
			return false, livePod.UID, false
		}
		targetUID = livePod.UID
		if t, ok := workload.ResolvePodTarget(livePod); ok && t.FixedPodIdentity {
			// Never strip OwnerReferences from FixedPodIdentity pods (StatefulSet);
			// delete directly with UID precondition when deleting so parent controller recreates <name>-<ord>.
			return true, targetUID, true
		}
		if jn := workload.ParentBatchJobName(livePod); jn != "" {
			parentJobName = jn
		}
		hadControllerBefore := metav1.GetControllerOfNoCopy(livePod) != nil

		// Phase 1: Strip OwnerReferences and controller-tracking labels
		// while preserving "batch.kubernetes.io/job-tracking" so kube-apiserver never deletes
		// an exited terminating Pod atomically inside Update without emitting MODIFIED.
		if livePod.Annotations == nil {
			livePod.Annotations = map[string]string{}
		}
		annChanged := false
		if t, ok := workload.ResolvePodTarget(livePod); ok && t.HibernautName != "" {
			if livePod.Annotations[workload.AnnotationOriginalMigration] != t.HibernautName {
				livePod.Annotations[workload.AnnotationOriginalMigration] = t.HibernautName
				annChanged = true
			}
		}
		if livePod.Annotations[workload.AnnotationDisownedOnPreemption] != "true" {
			livePod.Annotations[workload.AnnotationDisownedOnPreemption] = "true"
			annChanged = true
		}
		if disownReason == "" {
			if _, hasReason := livePod.Annotations[workload.AnnotationDisownedReason]; hasReason {
				delete(livePod.Annotations, workload.AnnotationDisownedReason)
				annChanged = true
			}
		} else if (hadControllerBefore || alreadyDisownedForReason) && livePod.Annotations[workload.AnnotationDisownedReason] != disownReason {
			livePod.Annotations[workload.AnnotationDisownedReason] = disownReason
			annChanged = true
		}
		strippedChanged, hadJobTracking := workload.StripControllerOwnershipKeepFinalizers(livePod)
		phase1Updated := false
		if annChanged || strippedChanged {
			updatedPod, uErr := c.clientset.CoreV1().Pods(ns).Update(ctx, livePod, metav1.UpdateOptions{})
			if uErr != nil {
				if apierrors.IsNotFound(uErr) {
					if parentJobName != "" && !wokeParentJob {
						wakeParentBatchJobAfterDisown(ctx, c.clientset, ns, parentJobName, name)
					}
					return true, targetUID, false
				}
				continue
			}
			if updatedPod != nil {
				livePod = updatedPod
			}
			phase1Updated = true
		}

		if parentJobName != "" && !wokeParentJob {
			wakeParentBatchJobAfterDisown(ctx, c.clientset, ns, parentJobName, name)
			wokeParentJob = true
		}
		if phase1Updated && hadJobTracking && livePod.DeletionTimestamp != nil {
			sleepDisownWatchFlush(ctx)
		}

		// Phase 2: Remove "batch.kubernetes.io/job-tracking" in a separate
		// Pods.Update call after Phase 1 persisted the orphaned Pod metadata.
		if hadJobTracking {
			phase2Done := false
			for fAttempt := 0; fAttempt < 3; fAttempt++ {
				if fAttempt > 0 {
					refetched, gErr := c.clientset.CoreV1().Pods(ns).Get(ctx, name, metav1.GetOptions{})
					if gErr != nil {
						if apierrors.IsNotFound(gErr) {
							return true, targetUID, false
						}
						break
					}
					if targetUID != "" && refetched.UID != targetUID {
						return false, "", false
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
				if _, uErr2 := c.clientset.CoreV1().Pods(ns).Update(ctx, livePod, metav1.UpdateOptions{}); uErr2 == nil || apierrors.IsNotFound(uErr2) {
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
			c.log.Info("Disowned preempted Pod from workload controller", "pod", name, "namespace", ns)
		}
		return true, targetUID, false
	}
	return false, targetUID, false
}

func (c *Controller) disownAndDeletePod(ctx context.Context, ns, name string) {
	if name == "" || c.clientset == nil {
		return
	}
	disownedOK, targetUID, fixedIdentity := c.disownPodMetadataOnly(ctx, ns, name, "", false)
	if !disownedOK {
		c.log.Info("Skipping force-delete of Pod because ownerReference disownment did not succeed", "pod", name, "namespace", ns)
		return
	}
	if !fixedIdentity {
		sleepDisownWatchFlush(ctx)
	}
	grace := int64(0)
	delOpts := metav1.DeleteOptions{
		GracePeriodSeconds: &grace,
	}
	if targetUID != "" {
		delOpts.Preconditions = &metav1.Preconditions{UID: &targetUID}
	}
	_ = c.clientset.CoreV1().Pods(ns).Delete(ctx, name, delOpts)
}

func (c *Controller) deleteSnapshotsForMigration(ctx context.Context, sm *unstructured.Unstructured) (int, int64) {
	deletedCount, reclaimedBytes, _ := c.deleteSnapshotsForMigrationChecked(ctx, sm)
	return deletedCount, reclaimedBytes
}

// deleteSnapshotsForMigrationChecked deletes every snapshot recorded on Hibernaut sm across
// the candidate buckets and returns the first owned-bucket deletion error (already-deleted
// snapshots and peer allowedBucket errors are not blocking errors).
func (c *Controller) deleteSnapshotsForMigrationChecked(ctx context.Context, sm *unstructured.Unstructured) (int, int64, error) {
	return c.deleteSnapshotsForMigrationCheckedExcept(ctx, sm, nil)
}

func (c *Controller) deleteSnapshotsForMigrationCheckedExcept(ctx context.Context, sm *unstructured.Unstructured, skipSnapIDs map[string]bool) (int, int64, error) {
	if c == nil || sm == nil {
		return 0, 0, nil
	}
	abandoned := parseAbandonedSnapshotsFromSM(sm)
	for _, field := range []string{"lastSnapshotID", "previousSnapshotID", "inProgressSnapshotID"} {
		if snapID, _, _ := unstructured.NestedString(sm.Object, "status", field); strings.TrimSpace(snapID) != "" {
			if !skipSnapIDs[strings.TrimSpace(snapID)] {
				c.invalidateCommittedSnapshotCache(snapID)
			}
		}
	}
	for _, rec := range abandoned {
		if !skipSnapIDs[rec.snapID] {
			c.invalidateCommittedSnapshotCache(rec.snapID)
		}
	}
	if c.currentGCSClient() == nil {
		return 0, 0, nil
	}
	var extraBuckets []string
	for _, bf := range []string{"snapshotBucket", "previousSnapshotBucket", "inProgressSnapshotBucket"} {
		if bv, _, _ := unstructured.NestedString(sm.Object, "status", bf); strings.TrimSpace(bv) != "" {
			extraBuckets = append(extraBuckets, strings.TrimSpace(bv))
		}
	}
	for _, rec := range abandoned {
		if rec.bucket != "" {
			extraBuckets = append(extraBuckets, rec.bucket)
		}
	}
	var candidateSnaps []string
	seen := make(map[string]bool)
	for _, field := range []string{"lastSnapshotID", "previousSnapshotID", "inProgressSnapshotID"} {
		snapID, _, _ := unstructured.NestedString(sm.Object, "status", field)
		snapID = strings.TrimSpace(snapID)
		if snapID != "" && !seen[snapID] && !skipSnapIDs[snapID] {
			seen[snapID] = true
			candidateSnaps = append(candidateSnaps, snapID)
		}
	}
	for _, rec := range abandoned {
		if rec.snapID != "" && !seen[rec.snapID] && !skipSnapIDs[rec.snapID] {
			seen[rec.snapID] = true
			candidateSnaps = append(candidateSnaps, rec.snapID)
		}
	}
	var deletedCount int
	var reclaimedBytes int64
	var firstErr error
	for _, snapID := range candidateSnaps {
		stats, err := c.deleteSnapshotAcrossBucketsForMigration(ctx, sm.GetNamespace(), snapID, sm, extraBuckets...)
		if err != nil {
			c.log.Error(err, "Failed to delete snapshot in owned bucket during Hibernaut GC", "snapshotID", snapID)
			if firstErr == nil {
				firstErr = fmt.Errorf("delete snapshot %s: %w", snapID, err)
			}
			continue
		}
		if stats.DeletedObjects > 0 {
			deletedCount++
			reclaimedBytes += stats.ReclaimedBytes
		}
	}
	return deletedCount, reclaimedBytes, firstErr
}

func collectHibernautRecordedSnapshots(sm *unstructured.Unstructured) map[string]bool {
	out := make(map[string]bool)
	if sm == nil {
		return out
	}
	for _, field := range []string{
		"lastSnapshotID",
		"previousSnapshotID",
		"inProgressSnapshotID",
		"restoreTargetSnapshotID",
		"exhaustedSnapshotID",
		"activeRestoreSnapshotID",
	} {
		if id, _, _ := unstructured.NestedString(sm.Object, "status", field); strings.TrimSpace(id) != "" {
			out[strings.TrimSpace(id)] = true
		}
	}
	for _, rec := range parseAbandonedSnapshotsFromSM(sm) {
		if rec.snapID != "" {
			out[rec.snapID] = true
		}
	}
	return out
}

func collectWorkloadStateSnapshots(ws *gcsstore.WorkloadState) []string {
	if ws == nil {
		return nil
	}
	var out []string
	for _, raw := range []string{ws.LastSnapshotID, ws.PreviousSnapshotID, ws.ActiveRestoreSnapshotID} {
		if s := strings.TrimSpace(raw); s != "" && !slices.Contains(out, s) {
			out = append(out, s)
		}
	}
	return out
}

func workloadStateBelongsToOtherOwner(sm *unstructured.Unstructured, ws *gcsstore.WorkloadState) (bool, string) {
	if sm == nil || ws == nil {
		return false, ""
	}
	smUID := strings.TrimSpace(string(sm.GetUID()))
	_, _, smOwnerUIDVal := hibernautParentWorkload(sm)
	smOwnerUID := strings.TrimSpace(string(smOwnerUIDVal))
	rawHydratedUID, _, _ := unstructured.NestedString(sm.Object, "status", "hydratedStateUID")
	hydratedUID := strings.TrimSpace(rawHydratedUID)

	wsHibUID := strings.TrimSpace(ws.HibernautUID)
	wsOwnerUID := strings.TrimSpace(ws.OwnerUID)

	if wsHibUID != "" {
		if smUID != "" && wsHibUID != smUID && (hydratedUID == "" || wsHibUID != hydratedUID) {
			return true, fmt.Sprintf("hibernautUID mismatch (state=%s, deleting=%s)", wsHibUID, smUID)
		}
		if smUID == "" && wsOwnerUID != "" && smOwnerUID != "" && wsOwnerUID != smOwnerUID {
			return true, fmt.Sprintf("ownerUID mismatch (state=%s, deleting=%s)", wsOwnerUID, smOwnerUID)
		}
		if wsOwnerUID != "" && smOwnerUID != "" && wsOwnerUID != smOwnerUID && (hydratedUID == "" || wsHibUID != hydratedUID) {
			return true, fmt.Sprintf("ownerUID mismatch (state=%s, deleting=%s)", wsOwnerUID, smOwnerUID)
		}
		return false, ""
	}
	if wsOwnerUID != "" {
		if smOwnerUID != "" && wsOwnerUID != smOwnerUID {
			return true, fmt.Sprintf("ownerUID mismatch (state=%s, deleting=%s)", wsOwnerUID, smOwnerUID)
		}
		return false, ""
	}

	wsSnaps := collectWorkloadStateSnapshots(ws)
	if len(wsSnaps) > 0 {
		smSnaps := collectHibernautRecordedSnapshots(sm)
		overlap := false
		for _, s := range wsSnaps {
			if smSnaps[s] {
				overlap = true
				break
			}
		}
		if !overlap {
			return true, fmt.Sprintf("legacy state snapshots %v are disjoint from deleting Hibernaut snapshots", wsSnaps)
		}
	}
	return false, ""
}

func (c *Controller) deleteOwnedWorkloadStateInBucket(ctx context.Context, bktClient *gcsstore.Client, sm *unstructured.Unstructured, logicalKey string, foreignProtected map[string]bool) error {
	if bktClient == nil {
		return nil
	}
	ws, gen, loadErr := bktClient.LoadWorkloadStateWithGeneration(ctx, logicalKey)
	if loadErr != nil {
		return loadErr
	}
	if ws == nil {
		return nil
	}
	if foreign, reason := workloadStateBelongsToOtherOwner(sm, ws); foreign {
		for _, snap := range collectWorkloadStateSnapshots(ws) {
			if foreignProtected != nil {
				foreignProtected[snap] = true
			}
		}
		smName, smNS := "", ""
		if sm != nil {
			smName = sm.GetName()
			smNS = sm.GetNamespace()
		}
		c.log.Info("Skipping WorkloadState deletion during Hibernaut GC because a newer or shared workload owns state.json",
			"hibernaut", smName,
			"namespace", smNS,
			"logicalKey", logicalKey,
			"bucket", bktClient.Bucket,
			"reason", reason,
		)
		return nil
	}
	if strings.TrimSpace(gen) == "" || strings.TrimSpace(gen) == "0" {
		return bktClient.DeleteWorkloadState(ctx, logicalKey)
	}
	delErr := bktClient.DeleteWorkloadStateIfGenerationMatch(ctx, logicalKey, gen)
	if delErr != nil && errors.Is(delErr, gcsstore.ErrPreconditionFailed) {
		c.log.Info("Concurrent WorkloadState replacement detected during generation-matched GC delete; keeping replacement state.json intact",
			"logicalKey", logicalKey,
			"bucket", bktClient.Bucket,
			"expectedGeneration", gen,
		)
		return nil
	}
	return delErr
}

func (c *Controller) deleteOwnedWorkloadState(ctx context.Context, gcs *gcsstore.Client, sm *unstructured.Unstructured, logicalKey string, validKey bool) error {
	_, err := c.deleteOwnedWorkloadStateCollectingForeign(ctx, gcs, sm, logicalKey, validKey)
	return err
}

func (c *Controller) deleteOwnedWorkloadStateCollectingForeign(ctx context.Context, gcs *gcsstore.Client, sm *unstructured.Unstructured, logicalKey string, validKey bool) (map[string]bool, error) {
	if c == nil || gcs == nil {
		return nil, nil
	}
	if !validKey {
		if sm != nil {
			rawKey, _, _ := unstructured.NestedString(sm.Object, "spec", "logicalKey")
			c.log.Info("Refusing to delete WorkloadState for cross-namespace or invalid logicalKey during GC",
				"hibernaut", sm.GetName(),
				"namespace", sm.GetNamespace(),
				"logicalKey", rawKey,
			)
		}
		return nil, nil
	}
	foreignProtected := make(map[string]bool)
	stateBuckets := c.ownedBucketList()
	if len(stateBuckets) == 0 {
		if err := c.deleteOwnedWorkloadStateInBucket(ctx, gcs, sm, logicalKey, foreignProtected); err != nil {
			return nil, err
		}
		return foreignProtected, nil
	}
	for _, bkt := range stateBuckets {
		if err := c.deleteOwnedWorkloadStateInBucket(ctx, gcs.WithBucket(bkt), sm, logicalKey, foreignProtected); err != nil {
			return nil, err
		}
	}
	return foreignProtected, nil
}

// garbageCollectHibernautStorage deletes the GCS WorkloadState of Hibernaut sm in owned
// bucket(s) FIRST, so a failure can never leave a state.json behind that references snapshots
// deleted after it, and then every snapshot recorded on sm across candidate buckets (treating
// peer allowedBuckets as best-effort / non-blocking;). An invalid
// or cross-namespace logicalKey is never deleted.
func (c *Controller) garbageCollectHibernautStorage(ctx context.Context, gcs *gcsstore.Client, sm *unstructured.Unstructured, logicalKey string, validKey bool) (int, int64, error) {
	if c == nil || gcs == nil || sm == nil {
		return 0, 0, nil
	}
	foreignProtected, err := c.deleteOwnedWorkloadStateCollectingForeign(ctx, gcs, sm, logicalKey, validKey)
	if err != nil {
		return 0, 0, fmt.Errorf("delete WorkloadState %s: %w", logicalKey, err)
	}
	return c.deleteSnapshotsForMigrationCheckedExcept(ctx, sm, foreignProtected)
}

func (c *Controller) describeHibernautGCSPaths(gcs *gcsstore.Client, sm *unstructured.Unstructured, logicalKey string, validKey bool) string {
	if c == nil || gcs == nil || sm == nil {
		return ""
	}
	var paths []string
	ownedList := c.ownedBucketList()
	if validKey {
		for _, bkt := range ownedList {
			if uri := gcs.WithBucket(bkt).WorkloadStateURI(logicalKey); uri != "" && !slices.Contains(paths, uri) {
				paths = append(paths, uri)
			}
		}
	}
	ns := sm.GetNamespace()
	seenSnaps := make(map[string]bool)
	for _, field := range []string{"lastSnapshotID", "previousSnapshotID", "inProgressSnapshotID"} {
		snapID, _, _ := unstructured.NestedString(sm.Object, "status", field)
		snapID = strings.TrimSpace(snapID)
		if snapID == "" || seenSnaps[snapID] {
			continue
		}
		seenSnaps[snapID] = true
		for _, bkt := range ownedList {
			if uri := gcs.WithBucket(bkt).WithNamespace(ns).SnapshotPrefixURI(snapID); uri != "" && !slices.Contains(paths, uri) {
				paths = append(paths, uri)
			}
		}
	}
	return strings.Join(paths, ", ")
}

func (c *Controller) isMigrationDesiredLiveInAPIServer(ctx context.Context, sm *unstructured.Unstructured) (bool, error) {
	if c == nil || sm == nil {
		return false, nil
	}
	ns := strings.TrimSpace(sm.GetNamespace())
	smName := strings.TrimSpace(sm.GetName())
	wlKind, _, _ := unstructured.NestedString(sm.Object, "spec", "workloadKind")
	wlName, _, _ := unstructured.NestedString(sm.Object, "spec", "workloadName")
	wlKind = strings.TrimSpace(wlKind)
	wlName = strings.TrimSpace(wlName)
	if (wlKind == "" || wlName == "") && len(sm.GetOwnerReferences()) > 0 {
		for _, ref := range sm.GetOwnerReferences() {
			if ref.Controller != nil && *ref.Controller {
				if wlKind == "" {
					wlKind = strings.TrimSpace(ref.Kind)
				}
				if wlName == "" {
					wlName = strings.TrimSpace(ref.Name)
				}
				break
			}
		}
	}
	switch wlKind {
	case workload.KindJob:
		if c.clientset == nil || wlName == "" {
			return false, nil
		}
		job, err := c.clientset.BatchV1().Jobs(ns).Get(ctx, wlName, metav1.GetOptions{})
		if err != nil {
			if apierrors.IsNotFound(err) {
				return false, nil
			}
			return true, err
		}
		if job == nil || job.DeletionTimestamp != nil {
			return false, nil
		}
		if job.Labels[labelEnabled] != "true" && job.Spec.Template.Labels[labelEnabled] != "true" {
			return false, nil
		}
		if multi, _ := isMultiPodJob(job); multi || podSpecUsesHostNamespaces(&job.Spec.Template.Spec) {
			return false, nil
		}
		jobPodSynth := corev1.Pod{
			ObjectMeta: metav1.ObjectMeta{Labels: mergeStringMaps(job.Labels, job.Spec.Template.Labels)},
			Spec:       job.Spec.Template.Spec,
		}
		if evReason, _ := c.detectSlurmOrPrivilegedBypass(&jobPodSynth); evReason != "" {
			return false, nil
		}
		completions := max(1, int(ptr.Deref(job.Spec.Completions, 1)))
		isIndexed := job.Spec.CompletionMode != nil && *job.Spec.CompletionMode == batchv1.IndexedCompletion
		count := 1
		if isIndexed && completions > 1 {
			count = completions
		}
		for comp := 0; comp < count; comp++ {
			if workload.ReplicaMigrationName(workload.KindJob, job.Name, "", 0, comp) == smName {
				return true, nil
			}
		}
		return false, nil

	case workload.KindStatefulSet:
		if c.clientset == nil || wlName == "" {
			return false, nil
		}
		sts, err := c.clientset.AppsV1().StatefulSets(ns).Get(ctx, wlName, metav1.GetOptions{})
		if err != nil {
			if apierrors.IsNotFound(err) || meta.IsNoMatchError(err) {
				return false, nil
			}
			return true, err
		}
		if sts == nil || sts.DeletionTimestamp != nil {
			return false, nil
		}
		if sts.Labels[labelEnabled] != "true" && sts.Spec.Template.Labels[labelEnabled] != "true" {
			return false, nil
		}
		mergedLabels := mergeStringMaps(sts.Labels, sts.Spec.Template.Labels)
		mergedAnns := mergeStringMaps(sts.Annotations, sts.Spec.Template.Annotations)
		if !workload.IsStatefulSetAllowed(mergedLabels, mergedAnns) || podSpecUsesHostNamespaces(&sts.Spec.Template.Spec) {
			return false, nil
		}
		stsPodSynth := corev1.Pod{ObjectMeta: metav1.ObjectMeta{Labels: mergedLabels}, Spec: sts.Spec.Template.Spec}
		if evReason, _ := c.detectSlurmOrPrivilegedBypass(&stsPodSynth); evReason != "" {
			return false, nil
		}
		replicas := int(ptr.Deref(sts.Spec.Replicas, 1))
		for ord := 0; ord < replicas; ord++ {
			if workload.FixedPodMigrationName(workload.KindStatefulSet, fmt.Sprintf("%s-%d", sts.Name, ord)) == smName {
				return true, nil
			}
		}
		return false, nil

	case workload.KindJobSet:
		if c.dynClient == nil || wlName == "" {
			return false, nil
		}
		js, err := c.dynClient.Resource(jobSetGVR).Namespace(ns).Get(ctx, wlName, metav1.GetOptions{})
		if err != nil {
			if apierrors.IsNotFound(err) || meta.IsNoMatchError(err) {
				return false, nil
			}
			return true, err
		}
		if js == nil || js.GetDeletionTimestamp() != nil {
			return false, nil
		}
		if multi, _ := isMultiPodJobSet(js); multi {
			return false, nil
		}
		topEnabled := js.GetLabels()[labelEnabled] == "true"
		repJobs, _, _ := unstructured.NestedSlice(js.Object, "spec", "replicatedJobs")
		for _, rawRJ := range repJobs {
			rj, ok := rawRJ.(map[string]interface{})
			if !ok {
				continue
			}
			repName, _ := rj["name"].(string)
			podLabels, _, _ := unstructured.NestedStringMap(rj, "template", "spec", "template", "metadata", "labels")
			if !topEnabled && podLabels[labelEnabled] != "true" {
				continue
			}
			if unstructuredPodSpecUsesHostNamespaces(rj, "template", "spec", "template", "spec") {
				continue
			}
			jsPodSynth := syntheticPodFromUnstructuredSpec(mergeStringMaps(js.GetLabels(), podLabels), map[string]string{
				workload.LabelJobSetName:        wlName,
				workload.LabelReplicatedJobName: repName,
			}, rj, "template", "spec", "template", "spec")
			if evReason, _ := c.detectSlurmOrPrivilegedBypass(&jsPodSynth); evReason != "" {
				continue
			}
			replicas64, hasRep, _ := unstructured.NestedInt64(rj, "replicas")
			if !hasRep || replicas64 <= 0 {
				replicas64 = 1
			}
			completions64, hasComp, _ := unstructured.NestedInt64(rj, "template", "spec", "completions")
			if !hasComp || completions64 <= 0 {
				completions64 = 1
			}
			for r := 0; r < int(replicas64); r++ {
				for comp := 0; comp < int(completions64); comp++ {
					if workload.ReplicaMigrationName(workload.KindJobSet, wlName, repName, r, comp) == smName {
						return true, nil
					}
				}
			}
		}
		return false, nil

	case workload.KindPyTorchJob:
		if c.dynClient == nil || wlName == "" {
			return false, nil
		}
		ptj, err := c.dynClient.Resource(pyTorchJobGVR).Namespace(ns).Get(ctx, wlName, metav1.GetOptions{})
		if err != nil {
			if apierrors.IsNotFound(err) || meta.IsNoMatchError(err) {
				return false, nil
			}
			return true, err
		}
		if ptj == nil || ptj.GetDeletionTimestamp() != nil {
			return false, nil
		}
		if multi, _ := isMultiPodPyTorchJob(ptj); multi {
			return false, nil
		}
		topEnabled := ptj.GetLabels()[labelEnabled] == "true"
		repSpecs, _, _ := unstructured.NestedMap(ptj.Object, "spec", "pytorchReplicaSpecs")
		for rType, rawSpec := range repSpecs {
			specMap, ok := rawSpec.(map[string]interface{})
			if !ok {
				continue
			}
			podLabels, _, _ := unstructured.NestedStringMap(specMap, "template", "metadata", "labels")
			if !topEnabled && podLabels[labelEnabled] != "true" {
				continue
			}
			if unstructuredPodSpecUsesHostNamespaces(specMap, "template", "spec") {
				continue
			}
			ptjPodSynth := syntheticPodFromUnstructuredSpec(mergeStringMaps(ptj.GetLabels(), podLabels), nil, specMap, "template", "spec")
			if evReason, _ := c.detectSlurmOrPrivilegedBypass(&ptjPodSynth); evReason != "" {
				continue
			}
			replicas64, hasRep, _ := unstructured.NestedInt64(specMap, "replicas")
			if !hasRep || replicas64 <= 0 {
				replicas64 = 1
			}
			rtLower := strings.ToLower(rType)
			for r := 0; r < int(replicas64); r++ {
				if workload.ReplicaMigrationName(workload.KindPyTorchJob, wlName, rtLower, r, 0) == smName {
					return true, nil
				}
			}
		}
		return false, nil

	case workload.KindPod:
		if c.clientset == nil {
			return false, nil
		}
		if wlName != "" {
			if p, err := c.clientset.CoreV1().Pods(ns).Get(ctx, wlName, metav1.GetOptions{}); err != nil && !apierrors.IsNotFound(err) {
				return true, err
			} else if p != nil && p.DeletionTimestamp == nil &&
				p.Annotations[workload.AnnotationBypassed] != "true" &&
				p.Status.Phase != corev1.PodSucceeded && p.Status.Phase != corev1.PodFailed {
				if evReason, _ := c.detectSlurmOrPrivilegedBypass(p); evReason == "" {
					if t, ok := workload.ResolvePodTarget(p); ok && t.HibernautName == smName {
						return true, nil
					}
				}
			}
		}
		podList, err := c.clientset.CoreV1().Pods(ns).List(ctx, metav1.ListOptions{
			LabelSelector: labelEnabled + "=true",
		})
		if err != nil {
			return true, err
		}
		for i := range podList.Items {
			p := &podList.Items[i]
			if p.DeletionTimestamp != nil ||
				p.Annotations[workload.AnnotationBypassed] == "true" ||
				p.Status.Phase == corev1.PodSucceeded ||
				p.Status.Phase == corev1.PodFailed {
				continue
			}
			if evReason, _ := c.detectSlurmOrPrivilegedBypass(p); evReason != "" {
				continue
			}
			if t, ok := workload.ResolvePodTarget(p); ok && t.WorkloadKind == workload.KindPod && t.HibernautName == smName {
				return true, nil
			}
		}
		if c.shouldRetainSuspendedKindPod(ctx, sm, c.now()) {
			return true, nil
		}
		return false, nil
	}
	return false, nil
}

func (c *Controller) reconcileHibernautsAndGC(ctx context.Context, activeMigrations map[string]bool) {
	if !c.informersReadyForGC() {
		c.log.Info("Skipping Hibernaut GC and orphan sweep until informer caches are synced")
		return
	}
	smItems, err := c.listHibernautsReadOnly(ctx)
	if err != nil {
		return
	}
	now := c.now()
	failedTTL := c.effectiveFailedSnapshotTTL()
	statusSnapFields := []string{
		"lastSnapshotID",
		"previousSnapshotID",
		"inProgressSnapshotID",
		"restoreTargetSnapshotID",
		"exhaustedSnapshotID",
		"activeRestoreSnapshotID",
	}
	recordReferenced := func(sm *unstructured.Unstructured, into map[string]bool) {
		for _, field := range statusSnapFields {
			if id, _, _ := unstructured.NestedString(sm.Object, "status", field); strings.TrimSpace(id) != "" {
				into[strings.TrimSpace(id)] = true
			}
		}
		if sm != nil {
			for _, rec := range parseAbandonedSnapshotsFromSM(sm) {
				if now.Before(rec.expiry) && rec.snapID != "" {
					into[rec.snapID] = true
				}
			}
		}
	}
	if c.missingDesiredPasses == nil {
		c.missingDesiredPasses = make(map[string]int)
	}
	if c.missingDesiredSince == nil {
		c.missingDesiredSince = make(map[string]time.Time)
	}
	seenCRs := make(map[string]bool, len(smItems))
	seenGCUIDs := make(map[string]bool, len(smItems))
	nsMigrationPods := make(map[string][]*corev1.Pod)
	referencedSnapshots := make(map[string]bool)
	phaseCounts := make(map[string]int64)
	for _, sm := range smItems {
		if ctx.Err() != nil {
			return
		}
		if sm == nil {
			continue
		}
		ns := sm.GetNamespace()
		name := sm.GetName()
		migKey := ns + "/" + name
		uidKey := gcRetryKey(sm)
		seenCRs[migKey] = true
		if uidKey != "" {
			seenGCUIDs[uidKey] = true
		}
		c.recordFailedSnapshotProtection(sm, now)
		if activeMigrations[migKey] {
			delete(c.missingDesiredPasses, migKey)
			delete(c.missingDesiredSince, migKey)
			smPhase, _, _ := unstructured.NestedString(sm.Object, "status", "phase")
			smCleanedUp, _, _ := unstructured.NestedBool(sm.Object, "status", "gcCleanedUp")
			if smPhase != "Completed" || smCleanedUp {
				c.clearGCRetryBackoff(uidKey)
			}
		}
		explicitDelete := sm.GetDeletionTimestamp() != nil
		if explicitDelete && !slices.Contains(sm.GetFinalizers(), gcFinalizer) {
			recordReferenced(sm, referencedSnapshots)
			continue
		}
		deleting := explicitDelete || !activeMigrations[migKey]
		if !deleting {
			ph, _, _ := unstructured.NestedString(sm.Object, "status", "phase")
			if ph == "" {
				ph = "Pending"
			}
			phaseCounts[ph]++
		}
		if deleting {
			// Expire stale snapshots on suspended/migrating/pending CRs before retention or
			// missing-desired orphan GC runs so a KindPod whose maxSnapshotAge has elapsed
			// always emits SnapshotExpired, clears WorkloadState, and deletes the expired
			// snapshot instead of falling straight into preserve-on-delete with stale state.
			if !explicitDelete && !activeMigrations[migKey] {
				smPhase, _, _ := unstructured.NestedString(sm.Object, "status", "phase")
				smKueueEvicted, _, _ := unstructured.NestedBool(sm.Object, "status", "kueueEvicted")
				smLastSnap, _, _ := unstructured.NestedString(sm.Object, "status", "lastSnapshotID")
				smPrevSnap, _, _ := unstructured.NestedString(sm.Object, "status", "previousSnapshotID")
				if (strings.TrimSpace(smLastSnap) != "" || strings.TrimSpace(smPrevSnap) != "") &&
					(smPhase == "Suspended" || smPhase == "Migrating" || smPhase == "Pending" || smKueueEvicted) {
					if done, _ := c.hibernautWorkloadCompleted(ctx, sm); !done {
						if updatedSM, _, _, _ := c.expireStaleSnapshotsIfNeeded(ctx, sm, ns, nil, nil, false); updatedSM != nil {
							sm = updatedSM
						}
					}
				}
			}

			// Protect Kueue-evicted / suspended KindPod Hibernaut CRs (or those with an active
			// unfinished Kueue Workload) from the 60s standalone missing-desired orphan GC while
			// waiting for quota to recreate the Pod, up to effectiveOrphanGracePeriod.
			if !explicitDelete && !activeMigrations[migKey] && c.shouldRetainSuspendedKindPod(ctx, sm, now) {
				delete(c.missingDesiredPasses, migKey)
				delete(c.missingDesiredSince, migKey)
				recordReferenced(sm, referencedSnapshots)
				continue
			}

			// Require at least 2 consecutive reconcile passes AND a 60s
			// wall-clock floor before garbage-collecting a non-DeletionTimestamp Hibernaut CR
			// solely because it was absent from desired.
			if !explicitDelete && !activeMigrations[migKey] {
				if _, seen := c.missingDesiredSince[migKey]; !seen {
					c.missingDesiredSince[migKey] = now
				}
				c.missingDesiredPasses[migKey]++
				if c.missingDesiredPasses[migKey] < 2 || now.Sub(c.missingDesiredSince[migKey]) < 60*time.Second {
					recordReferenced(sm, referencedSnapshots)
					continue
				}
			}

			// Respect per-UID exponential backoff after an owned-bucket GC error so a GCS
			// outage cannot hammer GCS every 2s or stall the single-goroutine reconcile loop.
			if c.shouldBackoffGCRetry(uidKey, now) {
				recordReferenced(sm, referencedSnapshots)
				continue
			}

			// Never delete snapshots or strip finalizers while an active Snapshotting
			// capture is within its captureDeadline + 30s window (even after criu dump kills PID 1
			// and transitions the evicted pod to PodFailed while tail chunks are still uploading)
			// or while any matching Pod is still terminating/running.
			ph, _, _ := unstructured.NestedString(sm.Object, "status", "phase")
			inProgSnap, _, _ := unstructured.NestedString(sm.Object, "status", "inProgressSnapshotID")
			if strings.TrimSpace(inProgSnap) != "" && ph != "Completed" && ph != "Failed" {
				if dl, hasDL := effectiveCaptureWatchdogDeadline(sm, 185*time.Second); !hasDL || now.Before(dl) {
					recordReferenced(sm, referencedSnapshots)
					continue
				}
			}
			// Orphans disowned for stuck-Pending recreation have no owner
			// reference, so deleting the parent never cascades to them; delete them here.
			c.sweepDisownedStuckPendingPodsInPass(ctx, ns, name, sm, nsMigrationPods)
			if c.hasTerminatingPodForMigration(ctx, ns, name) {
				recordReferenced(sm, referencedSnapshots)
				continue
			}

			// safety invariant: confirm via fresh live apiserver Get before any destructive GC
			// action so watch-cache lag never deletes an active Hibernaut CR or its GCS snapshots.
			liveSM, liveErr := c.dynClient.Resource(hibernautGVR).Namespace(ns).Get(ctx, name, metav1.GetOptions{})
			if liveErr != nil {
				if apierrors.IsNotFound(liveErr) {
					delete(c.missingDesiredPasses, migKey)
					delete(c.missingDesiredSince, migKey)
					c.clearGCRetryBackoff(uidKey)
					c.pruneRateLimitedWarningsForHibernaut(ns, name)
					continue
				}
				recordReferenced(sm, referencedSnapshots)
				continue
			}
			if sm.GetUID() != "" && liveSM.GetUID() != "" && liveSM.GetUID() != sm.GetUID() {
				delete(c.missingDesiredPasses, migKey)
				delete(c.missingDesiredSince, migKey)
				c.clearGCRetryBackoff(uidKey)
				recordReferenced(liveSM, referencedSnapshots)
				continue
			}
			liveUIDKey := gcRetryKey(liveSM)
			if liveUIDKey != "" {
				seenGCUIDs[liveUIDKey] = true
			}
			c.recordFailedSnapshotProtection(liveSM, now)
			liveExplicitDelete := liveSM.GetDeletionTimestamp() != nil
			if liveExplicitDelete && !slices.Contains(liveSM.GetFinalizers(), gcFinalizer) {
				recordReferenced(liveSM, referencedSnapshots)
				continue
			}
			livePhase, _, _ := unstructured.NestedString(liveSM.Object, "status", "phase")
			liveInProg, _, _ := unstructured.NestedString(liveSM.Object, "status", "inProgressSnapshotID")
			if strings.TrimSpace(liveInProg) != "" && livePhase != "Completed" && livePhase != "Failed" {
				if dl, hasDL := effectiveCaptureWatchdogDeadline(liveSM, 185*time.Second); !hasDL || now.Before(dl) {
					recordReferenced(liveSM, referencedSnapshots)
					continue
				}
			}
			if !liveExplicitDelete {
				if stillDesired, dErr := c.isMigrationDesiredLiveInAPIServer(ctx, liveSM); stillDesired {
					if dErr == nil {
						delete(c.missingDesiredPasses, migKey)
						delete(c.missingDesiredSince, migKey)
						c.clearGCRetryBackoff(liveUIDKey)
					}
					recordReferenced(liveSM, referencedSnapshots)
					continue
				}
			}
			if c.hasTerminatingPodForMigrationLive(ctx, ns, name) {
				recordReferenced(liveSM, referencedSnapshots)
				continue
			}

			logicalKey, validKey := validatedCRLogicalKey(liveSM, migKey)
			forcePurge := liveSM.GetAnnotations()[workload.AnnotationPurgeOnDelete] == "true" || liveSM.GetLabels()[workload.AnnotationPurgeOnDelete] == "true"
			preserve, completedReason := c.shouldPreserveSnapshotsOnDelete(ctx, liveSM)
			protectFailed := !forcePurge && completedReason == "" && isWithinFailedSnapshotTTL(liveSM, failedTTL, now)
			if completedReason != "" {
				// Preservation for MultiKueue continuation, failed-snapshot
				// TTL retention, and completed-workload GC are mutually exclusive. A completed run's
				// snapshots and WorkloadState are always garbage-collected across retries so a later
				// hydration can never warm-restore a completed run or chase a deleted snapshot.
				protectFailed = false
				c.clearFailedSnapshotProtectionForHibernaut(liveSM)
				c.log.Info("Garbage-collecting committed GCS snapshot and WorkloadState of a completed workload instead of preserving them for MultiKueue continuation",
					"hibernaut", name,
					"namespace", ns,
					"logicalKey", logicalKey,
					"reason", completedReason,
				)
				// Persist the completion before anything is deleted: a GC pass retried after a
				// failure or a controller restart, when the in-memory and informer
				// completion signals may be gone, must never flip to preservation and rewrite a
				// WorkloadState that references the snapshots deleted below.
				if livePhase != "Completed" {
					updated, uErr := c.updateCompletedHibernautStatus(ctx, liveSM, map[string]interface{}{
						"phase":              "Completed",
						"message":            fmt.Sprintf("Workload completed (%s); garbage-collecting its snapshots and WorkloadState", completedReason),
						"lastTransitionTime": now.UTC().Format(time.RFC3339),
					})
					if uErr != nil || updated == nil {
						if uErr != nil {
							c.log.Error(uErr, "Failed to persist completion before Hibernaut GC; retrying on the next reconcile",
								"hibernaut", name, "namespace", ns)
						}
						recordReferenced(liveSM, referencedSnapshots)
						continue
					}
					liveSM = updated
				}
			}
			if gcs := c.currentGCSClient(); gcs != nil {
				if preserve {
					c.clearGCRetryBackoff(liveUIDKey)
					lastSnap, _, _ := unstructured.NestedString(liveSM.Object, "status", "lastSnapshotID")
					inProgBkt, _, _ := unstructured.NestedString(liveSM.Object, "status", "inProgressSnapshotBucket")
					prevBkt, _, _ := unstructured.NestedString(liveSM.Object, "status", "previousSnapshotBucket")
					restoreTargetSnap, _, _ := unstructured.NestedString(liveSM.Object, "status", "restoreTargetSnapshotID")
					referencedSnapshots[strings.TrimSpace(lastSnap)] = true
					if validKey {
						smToPreserve := liveSM.DeepCopy()
						curPhase, _, _ := unstructured.NestedString(smToPreserve.Object, "status", "phase")
						// Normalize preserved WorkloadState.Phase (for example when deleted while in
						// "Resumed") to "Migrating" so GCS orphan GC applies the 7-day preserved-state retention.
						if !strings.EqualFold(strings.TrimSpace(curPhase), "Suspended") && !strings.EqualFold(strings.TrimSpace(curPhase), "Migrating") {
							_ = unstructured.SetNestedField(smToPreserve.Object, "Migrating", "status", "phase")
						}
						c.syncWorkloadStateToGCS(ctx, smToPreserve, logicalKey)
					} else {
						rawKey, _, _ := unstructured.NestedString(liveSM.Object, "spec", "logicalKey")
						c.log.Info("Refusing to sync WorkloadState for cross-namespace or invalid logicalKey during GC preservation",
							"hibernaut", name,
							"namespace", ns,
							"logicalKey", rawKey,
						)
					}
					for _, extraField := range []string{"inProgressSnapshotID", "previousSnapshotID"} {
						extraID, _, _ := unstructured.NestedString(liveSM.Object, "status", extraField)
						extraID = strings.TrimSpace(extraID)
						if extraID == "" || extraID == lastSnap {
							continue
						}
						if extraField == "previousSnapshotID" && (protectFailed || strings.TrimSpace(restoreTargetSnap) == extraID || isSnapshotActivelyRestoring(liveSM, extraID, now)) {
							referencedSnapshots[extraID] = true
							continue
						}
						c.enqueueAsyncSnapshotDelete(ctx, ns, extraID, inProgBkt, prevBkt)
					}
					if validKey {
						c.log.Info("Preserved committed GCS snapshot and WorkloadState across cluster eviction for MultiKueue continuation",
							"hibernaut", name,
							"namespace", ns,
							"logicalKey", logicalKey,
							"snapshotID", lastSnap,
						)
					}
				} else if protectFailed {
					c.clearGCRetryBackoff(liveUIDKey)
					recordReferenced(liveSM, referencedSnapshots)
					c.log.Info("Retaining snapshots under failed-snapshot post-mortem TTL protection",
						"hibernaut", name,
						"namespace", ns,
						"ttlHours", failedTTL.Hours(),
					)
				} else if _, _, gcErr := c.garbageCollectHibernautStorage(ctx, gcs, liveSM, logicalKey, validKey); gcErr != nil {
					persistedFirst := parsePersistedGCFirstFailedAt(liveSM)
					expired, retryAge, nextDelay := c.recordGCFailureWithSeed(liveUIDKey, now, true, persistedFirst)
					if !expired {
						seedAt := persistedFirst
						if seedAt.IsZero() {
							seedAt = now
						}
						liveSM = c.persistGCFirstFailedAtStatus(ctx, liveSM, seedAt)
						// Keep the GC finalizer and back off exponentially up to
						// HIBERNAUT_GC_MAX_RETRY_AGE; never leave a WorkloadState behind that
						// references deleted snapshots during transient owned-bucket outages.
						if c.allowRateLimitedWarning("hibernaut-gc-retry:"+migKey, time.Minute) {
							c.log.Error(gcErr, "Keeping the Hibernaut GC finalizer because garbage-collecting its GCS WorkloadState or snapshots failed; retrying with exponential backoff",
								"hibernaut", name,
								"namespace", ns,
								"logicalKey", logicalKey,
								"retryAge", retryAge.Round(time.Second).String(),
								"nextDelay", nextDelay.Round(time.Second).String(),
							)
						}
						recordReferenced(liveSM, referencedSnapshots)
						continue
					}
					pathsDesc := c.describeHibernautGCSPaths(gcs, liveSM, logicalKey, validKey)
					incMsg := fmt.Sprintf("Releasing %s finalizer on Hibernaut %s/%s after %s (>= %s max retry age) of owned-bucket %s cleanup errors (%v); manual cleanup or orphan sweep required for [%s]",
						gcFinalizer, ns, name, retryAge.Round(time.Second), c.effectiveGCMaxRetryAge().Round(time.Second), storageLabelForClient(gcs), gcErr, pathsDesc)
					c.log.Error(gcErr, incMsg, "hibernaut", name, "namespace", ns, "logicalKey", logicalKey, "paths", pathsDesc)
					if c.canEmitEvents() {
						c.emitEvent(ctx, corev1.EventTypeWarning, events.ReasonGCSCleanupIncomplete, incMsg,
							events.RefFromUnstructured(liveSM, "hibernaut.gke.io/v1alpha1", "Hibernaut"),
							c.controllerEventObjectRef(),
						)
					}
				} else {
					c.clearGCRetryBackoff(liveUIDKey)
				}
			}
			finals := liveSM.GetFinalizers()
			if slices.Contains(finals, gcFinalizer) {
				var updatedFinals []string
				for _, f := range finals {
					if f != gcFinalizer {
						updatedFinals = append(updatedFinals, f)
					}
				}
				smCopy := liveSM.DeepCopy()
				smCopy.SetFinalizers(updatedFinals)
				if _, uErr := c.dynClient.Resource(hibernautGVR).Namespace(ns).Update(ctx, smCopy, metav1.UpdateOptions{}); uErr != nil {
					if !apierrors.IsNotFound(uErr) {
						c.log.Error(uErr, "Failed to remove GC finalizer from Hibernaut; retrying on next reconcile without deleting CR",
							"hibernaut", name, "namespace", ns)
						recordReferenced(liveSM, referencedSnapshots)
					} else {
						c.pruneRateLimitedWarningsForHibernaut(ns, name)
					}
					continue
				}
				c.pruneRateLimitedWarningsForHibernaut(ns, name)
			}
			if !liveExplicitDelete && !activeMigrations[migKey] {
				delOpts := metav1.DeleteOptions{}
				if smUID := liveSM.GetUID(); smUID != "" {
					delOpts.Preconditions = &metav1.Preconditions{UID: &smUID}
				}
				_ = c.dynClient.Resource(hibernautGVR).Namespace(ns).Delete(ctx, name, delOpts)
				delete(c.missingDesiredPasses, migKey)
				delete(c.missingDesiredSince, migKey)
			}
			continue
		}

		recordReferenced(sm, referencedSnapshots)
	}
	for k := range c.missingDesiredPasses {
		if !seenCRs[k] {
			delete(c.missingDesiredPasses, k)
			delete(c.missingDesiredSince, k)
		}
	}
	c.pruneGCRetryBackoff(seenGCUIDs)
	c.prunePendingRecreateBackoff(seenCRs)
	metrics.Default().SetActiveMigrationsByPhase(phaseCounts)

	if gcs := c.currentGCSClient(); gcs != nil && now.Sub(c.lastOrphanSweep) >= 60*time.Second {
		c.lastOrphanSweep = now
		// Protect every non-terminal Pod's hibernaut.gke.io/restore-from snapshot ID
		// (stripping pending:) before running orphan sweep, and fail closed if Pod listing fails.
		refsComplete := true
		for i := range c.lastManagedPods {
			p := &c.lastManagedPods[i]
			if p.Status.Phase == corev1.PodSucceeded || p.Status.Phase == corev1.PodFailed {
				continue
			}
			if rf := strings.TrimSpace(strings.TrimPrefix(strings.TrimSpace(p.Annotations[annRestoreFrom]), pendingRestorePrefix)); rf != "" {
				referencedSnapshots[rf] = true
			}
		}
		if liveRefs, rErr := c.collectAllLivePodRestoreRefs(ctx); rErr != nil {
			metrics.RecordOrphanSweepError()
			c.emitOrphanSweepFailedOnce(ctx, "pod-list", fmt.Sprintf("Skipping orphan snapshot sweep across all buckets due to Pod list error while collecting live restore-from references: %v", rErr), rErr)
			refsComplete = false
		} else {
			for snapID := range liveRefs {
				referencedSnapshots[snapID] = true
			}
		}
		if refsComplete {
			c.sweepOrphanSnapshots(ctx, referencedSnapshots)
		}
	}
}

func (c *Controller) collectAllLivePodRestoreRefs(ctx context.Context) (map[string]bool, error) {
	refs := make(map[string]bool)
	if c == nil {
		return refs, nil
	}
	if c.listersReady() {
		c.informersMu.RLock()
		lister := c.podLister
		synced := c.podInformerSynced
		c.informersMu.RUnlock()
		if lister != nil && synced != nil && synced() {
			ptrs, err := lister.List(labels.Everything())
			if err != nil {
				return nil, err
			}
			for _, p := range ptrs {
				if p == nil || p.Status.Phase == corev1.PodSucceeded || p.Status.Phase == corev1.PodFailed || isPodDisowned(p) {
					continue
				}
				if rf := strings.TrimSpace(strings.TrimPrefix(strings.TrimSpace(p.Annotations[annRestoreFrom]), pendingRestorePrefix)); rf != "" {
					refs[rf] = true
				}
			}
			return refs, nil
		}
	}
	if c.clientset == nil {
		return refs, nil
	}
	list, err := c.clientset.CoreV1().Pods("").List(ctx, metav1.ListOptions{})
	if err != nil {
		return nil, err
	}
	for i := range list.Items {
		p := &list.Items[i]
		if p.Status.Phase == corev1.PodSucceeded || p.Status.Phase == corev1.PodFailed || isPodDisowned(p) {
			continue
		}
		if rf := strings.TrimSpace(strings.TrimPrefix(strings.TrimSpace(p.Annotations[annRestoreFrom]), pendingRestorePrefix)); rf != "" {
			refs[rf] = true
		}
	}
	return refs, nil
}

func (c *Controller) isSnapshotReferencedLiveInAPIServer(ctx context.Context, ns, snapID string) bool {
	snapID = strings.TrimSpace(snapID)
	if c == nil || snapID == "" {
		return false
	}
	ns = strings.TrimSpace(ns)
	if c.dynClient != nil {
		smList, err := c.dynClient.Resource(hibernautGVR).Namespace(ns).List(ctx, metav1.ListOptions{})
		if err != nil {
			return true
		}
		now := c.now()
		for i := range smList.Items {
			sm := &smList.Items[i]
			for _, field := range []string{"lastSnapshotID", "previousSnapshotID", "inProgressSnapshotID", "restoreTargetSnapshotID", "exhaustedSnapshotID", "activeRestoreSnapshotID"} {
				if id, _, _ := unstructured.NestedString(sm.Object, "status", field); strings.TrimSpace(id) == snapID {
					return true
				}
			}
			for _, rec := range parseAbandonedSnapshotsFromSM(sm) {
				if now.Before(rec.expiry) && rec.snapID == snapID {
					return true
				}
			}
		}
	}
	if c.clientset != nil {
		podList, err := c.clientset.CoreV1().Pods(ns).List(ctx, metav1.ListOptions{})
		if err != nil {
			return true
		}
		for i := range podList.Items {
			p := &podList.Items[i]
			if p.Status.Phase == corev1.PodSucceeded || p.Status.Phase == corev1.PodFailed || isPodDisowned(p) {
				continue
			}
			if rf := strings.TrimSpace(strings.TrimPrefix(strings.TrimSpace(p.Annotations[annRestoreFrom]), pendingRestorePrefix)); rf == snapID {
				return true
			}
		}
	}
	return false
}

func (c *Controller) sweepOrphanSnapshots(ctx context.Context, baseReferenced map[string]bool) {
	if !c.informersReadyForGC() {
		c.log.Info("Skipping GCS orphan snapshot sweep until informer caches are synced")
		return
	}
	gcs := c.currentGCSClient()
	if gcs == nil {
		return
	}
	sweepCtx, cancel := context.WithTimeout(ctx, c.effectiveOrphanSweepTimeout())
	defer cancel()

	referenced := make(map[string]bool, len(baseReferenced))
	for k, v := range baseReferenced {
		if v {
			referenced[k] = true
		}
	}

	// Per-bucket fail-closed orphan GC scoping with 10-minute rate limiting.
	// If ReferencedWorkloadSnapshots fails on effectiveBucket, localBucket, or any peer regional bucket
	// in GCS_ALLOWED_BUCKETS, abort sweeping all buckets so cross-cluster / MultiKueue checkpoints stay
	// protected. Peer regional buckets in GCS_ALLOWED_BUCKETS are queried as reference sources only and
	// are never swept or deleted by this cluster's orphan GC.
	stateTTL := max(24*time.Hour, c.effectiveFailedSnapshotTTL())
	refNow := c.now()
	effectiveBucket := cmp.Or(strings.TrimSpace(gcs.Bucket), parseBucketFromStorageURI(c.storageURI))
	localBucket := cmp.Or(strings.TrimSpace(c.localBucket), strings.TrimSpace(os.Getenv("GCS_LOCAL_BUCKET")))
	buckets := c.candidateBuckets()

	scheme := storageSchemeForClient(gcs)
	if effectiveBucket != "" {
		stateRefs, rErr := gcs.WithBucket(effectiveBucket).ReferencedWorkloadSnapshotsAt(sweepCtx, refNow, stateTTL)
		if rErr != nil {
			metrics.RecordOrphanSweepError()
			c.emitOrphanSweepFailedOnce(ctx, "effective-bucket:"+effectiveBucket, fmt.Sprintf("Skipping orphan snapshot sweep across all buckets: ReferencedWorkloadSnapshots failed on authoritative state bucket %s://%s: %v", scheme, effectiveBucket, rErr), rErr)
			return
		}
		for snapID := range stateRefs {
			referenced[snapID] = true
		}
	}
	if localBucket != "" && localBucket != effectiveBucket {
		localRefs, rErr := gcs.WithBucket(localBucket).ReferencedWorkloadSnapshotsAt(sweepCtx, refNow, stateTTL)
		if rErr != nil {
			metrics.RecordOrphanSweepError()
			c.emitOrphanSweepFailedOnce(ctx, "local-bucket:"+localBucket, fmt.Sprintf("Skipping orphan snapshot sweep across all buckets: ReferencedWorkloadSnapshots failed on local bucket %s://%s: %v", scheme, localBucket, rErr), rErr)
			return
		}
		for snapID := range localRefs {
			referenced[snapID] = true
		}
	}
	for _, bkt := range buckets {
		if bkt == "" || bkt == effectiveBucket || bkt == localBucket {
			continue
		}
		peerRefs, rErr := gcs.WithBucket(bkt).ReferencedWorkloadSnapshotsAt(sweepCtx, refNow, stateTTL)
		if rErr != nil {
			metrics.RecordOrphanSweepError()
			c.emitOrphanSweepFailedOnce(ctx, "peer-bucket:"+bkt, fmt.Sprintf("Skipping orphan snapshot sweep across all buckets: ReferencedWorkloadSnapshots failed on peer allowed bucket %s://%s: %v", scheme, bkt, rErr), rErr)
			return
		}
		for snapID := range peerRefs {
			referenced[snapID] = true
		}
	}

	var sweepBuckets []string
	if effectiveBucket != "" {
		sweepBuckets = append(sweepBuckets, effectiveBucket)
	}
	if localBucket != "" && localBucket != effectiveBucket {
		sweepBuckets = append(sweepBuckets, localBucket)
	}

	nowTime := c.now()
	now := nowTime.Unix()
	graceSec := c.orphanSweepGraceSec
	if graceSec <= 0 {
		graceSec = int64(defaultOrphanSweepGrace.Seconds())
	}
	if graceSec < minOrphanSweepGraceSec {
		graceSec = minOrphanSweepGraceSec
	}
	for _, bkt := range sweepBuckets {
		if sweepCtx.Err() != nil {
			return
		}
		client := gcs.WithBucket(bkt)
		refs, err := client.ListSnapshotRefs(sweepCtx)
		if err != nil {
			metrics.RecordOrphanSweepError()
			c.emitOrphanSweepFailedOnce(ctx, "list-snapshots:"+bkt, fmt.Sprintf("Skipping orphan snapshot sweep on bucket %s://%s: ListSnapshotRefs failed: %v", scheme, bkt, err), err)
			continue
		}
		for _, ref := range refs {
			if sweepCtx.Err() != nil {
				return
			}
			snapID := ref.SnapshotID
			if referenced[snapID] || c.isProtectedFailedSnapshot(snapID, nowTime) {
				continue
			}
			// Fail closed on snapshot IDs without a valid trailing Unix-seconds timestamp
			// instead of deleting custom/manual snapshot directories immediately at age 0s.
			parts := strings.Split(snapID, "-")
			if len(parts) < 2 {
				c.log.V(1).Info("Skipping orphan sweep for snapshot ID without timestamp suffix", "snapshotID", snapID, "bucket", bkt)
				continue
			}
			ts, pErr := strconv.ParseInt(parts[len(parts)-1], 10, 64)
			if pErr != nil || ts <= 0 {
				c.log.V(1).Info("Skipping orphan sweep for snapshot ID with unparsable timestamp suffix", "snapshotID", snapID, "bucket", bkt)
				continue
			}
			if now-ts < graceSec {
				continue
			}
			if c.isSnapshotReferencedLiveInAPIServer(sweepCtx, ref.Namespace, snapID) {
				referenced[snapID] = true
				continue
			}
			c.invalidateCommittedSnapshotCache(snapID)
			c.log.Info("Garbage-collecting unreferenced orphan snapshot from GCS",
				"snapshotID", snapID,
				"namespace", ref.Namespace,
				"bucket", bkt,
				"graceSec", graceSec,
			)
			_, _ = client.DeleteSnapshotInNamespace(sweepCtx, ref.Namespace, snapID, c.log)
		}
	}
}

func (c *Controller) handleMutatePods(w http.ResponseWriter, r *http.Request) {
	r.Body = http.MaxBytesReader(w, r.Body, 4<<20)
	body, err := io.ReadAll(r.Body)
	if err != nil {
		http.Error(w, err.Error(), http.StatusBadRequest)
		return
	}
	var review admissionv1.AdmissionReview
	if err := json.Unmarshal(body, &review); err != nil || review.Request == nil {
		http.Error(w, "invalid admission review", http.StatusBadRequest)
		return
	}

	resp := c.mutatePod(r.Context(), review.Request)
	resp.UID = review.Request.UID
	outReview := admissionv1.AdmissionReview{
		TypeMeta: metav1.TypeMeta{
			APIVersion: "admission.k8s.io/v1",
			Kind:       "AdmissionReview",
		},
		Response: resp,
	}
	w.Header().Set("Content-Type", "application/json")
	_ = json.NewEncoder(w).Encode(outReview)
}

func podIsTerminatingOrActiveForMigration(p *corev1.Pod, smName string) bool {
	if p == nil || !podMatchesMigration(p, smName) {
		return false
	}
	if p.DeletionTimestamp != nil && p.Status.Phase != corev1.PodSucceeded && p.Status.Phase != corev1.PodFailed {
		return true
	}
	if p.Status.Phase == corev1.PodRunning && p.Annotations[workload.AnnotationDisownedOnPreemption] != "true" {
		return true
	}
	return false
}

func (c *Controller) hasTerminatingPodForMigration(ctx context.Context, ns, smName string) bool {
	smName = strings.TrimSpace(smName)
	if c == nil || c.clientset == nil || smName == "" {
		return false
	}
	if c.listersReady() {
		pods, err := c.listPodsForMigrationReadOnly(ctx, ns, smName)
		if err != nil {
			c.log.Error(err, "Pod index lookup failed in hasTerminatingPodForMigration; failing closed", "namespace", ns, "hibernaut", smName)
			return true
		}
		for _, p := range pods {
			if podIsTerminatingOrActiveForMigration(p, smName) {
				return true
			}
		}
		return false
	}
	return c.hasTerminatingPodForMigrationLive(ctx, ns, smName)
}

func (c *Controller) hasTerminatingPodForMigrationLive(ctx context.Context, ns, smName string) bool {
	smName = strings.TrimSpace(smName)
	if c == nil || c.clientset == nil || smName == "" {
		return false
	}
	// 17.6 / Filter with hibernaut.gke.io/migration=<smName> (stamped by mutatePod
	// and preserved by StripControllerTracking across disown) so shared namespaces do not issue
	// unfiltered whole-namespace Pod lists, while still failing closed on any Pod List error.
	list, err := c.clientset.CoreV1().Pods(ns).List(ctx, metav1.ListOptions{
		LabelSelector: workload.LabelMigration + "=" + smName,
	})
	if err != nil {
		c.log.Error(err, "Pod list failed in hasTerminatingPodForMigration; failing closed", "namespace", ns, "hibernaut", smName)
		return true
	}
	for i := range list.Items {
		if podIsTerminatingOrActiveForMigration(&list.Items[i], smName) {
			return true
		}
	}
	return false
}

func findControllerOwnerRefInSlice(refs []metav1.OwnerReference, kind string) (metav1.OwnerReference, bool) {
	for _, ref := range refs {
		if ref.Kind == kind &&
			ref.Controller != nil && *ref.Controller &&
			ref.BlockOwnerDeletion != nil && *ref.BlockOwnerDeletion &&
			strings.TrimSpace(ref.Name) != "" && ref.UID != "" {
			return ref, true
		}
	}
	return metav1.OwnerReference{}, false
}

func effectivePodServiceAccountName(sa string) string {
	sa = strings.TrimSpace(sa)
	if sa == "" {
		return "default"
	}
	return sa
}

func extractJobSetReplicaPodSpec(liveJS *unstructured.Unstructured, pod *corev1.Pod) (*corev1.PodSpec, bool) {
	if liveJS == nil {
		return nil, false
	}
	repJobs, found, _ := unstructured.NestedSlice(liveJS.Object, "spec", "replicatedJobs")
	if !found || len(repJobs) == 0 {
		return nil, false
	}
	wantRep := ""
	if pod != nil && pod.Labels != nil {
		wantRep = strings.TrimSpace(pod.Labels[workload.LabelReplicatedJobName])
	}
	for _, rawRJ := range repJobs {
		rj, ok := rawRJ.(map[string]interface{})
		if !ok {
			continue
		}
		rjName, _ := rj["name"].(string)
		if wantRep != "" && strings.TrimSpace(rjName) != wantRep {
			continue
		}
		if spec, ok := podSpecFromUnstructured(rj, "template", "spec", "template", "spec"); ok {
			return &spec, true
		}
	}
	return nil, false
}

func extractPyTorchJobReplicaPodSpec(livePTJ *unstructured.Unstructured, pod *corev1.Pod) (*corev1.PodSpec, bool) {
	if livePTJ == nil {
		return nil, false
	}
	repSpecs, found, _ := unstructured.NestedMap(livePTJ.Object, "spec", "pytorchReplicaSpecs")
	if !found || len(repSpecs) == 0 {
		return nil, false
	}
	wantType := "master"
	if pod != nil && pod.Labels != nil {
		if rt := strings.TrimSpace(pod.Labels[workload.LabelPyTorchReplicaType]); rt != "" {
			wantType = rt
		}
	}
	for rType, rawSpec := range repSpecs {
		if !strings.EqualFold(strings.TrimSpace(rType), wantType) {
			continue
		}
		specMap, ok := rawSpec.(map[string]interface{})
		if !ok {
			continue
		}
		if spec, ok := podSpecFromUnstructured(specMap, "template", "spec"); ok {
			return &spec, true
		}
	}
	return nil, false
}

func verifyPodMatchesTemplateAndCR(target workload.Target, pod *corev1.Pod, ownerSpec *corev1.PodSpec, existingSM *unstructured.Unstructured, checkExistingSMFP bool) string {
	if pod == nil {
		return ""
	}
	if ownerSpec != nil && (len(ownerSpec.Containers) > 0 || strings.TrimSpace(ownerSpec.ServiceAccountName) != "") {
		podSA := effectivePodServiceAccountName(pod.Spec.ServiceAccountName)
		ownerSA := effectivePodServiceAccountName(ownerSpec.ServiceAccountName)
		if podSA != ownerSA {
			return fmt.Sprintf("Pod serviceAccountName %q does not match %s %s/%s template serviceAccountName %q",
				podSA, target.WorkloadKind, target.Namespace, target.WorkloadName, ownerSA)
		}
		if len(ownerSpec.Containers) > 0 {
			podFP := workload.ComputePodSpecFingerprint(target.WorkloadKind, &pod.Spec)
			ownerFP := workload.ComputePodSpecFingerprint(target.WorkloadKind, ownerSpec)
			if podFP != ownerFP {
				return fmt.Sprintf("Pod container specification fingerprint does not match live %s %s/%s PodTemplateSpec",
					target.WorkloadKind, target.Namespace, target.WorkloadName)
			}
		}
	}
	if checkExistingSMFP && existingSM != nil && len(pod.Spec.Containers) > 0 {
		crFP, _, _ := unstructured.NestedString(existingSM.Object, "spec", "specFingerprint")
		crFP = strings.TrimSpace(crFP)
		if crFP != "" {
			podFP := workload.ComputePodSpecFingerprint(target.WorkloadKind, &pod.Spec)
			if podFP != crFP {
				return fmt.Sprintf("Pod specification fingerprint does not match existing Hibernaut %s/%s spec.specFingerprint",
					target.Namespace, existingSM.GetName())
			}
		}
	}
	return ""
}

func existingSMBelongsToLiveOwner(existingSM *unstructured.Unstructured, kind, name string, liveUID types.UID) bool {
	if existingSM == nil {
		return false
	}
	specKind, _, _ := unstructured.NestedString(existingSM.Object, "spec", "workloadKind")
	if specKind != "" && specKind != kind {
		return false
	}
	for _, ref := range existingSM.GetOwnerReferences() {
		if ref.Kind == kind && ref.Name == name && ref.UID != "" {
			return liveUID == "" || ref.UID == liveUID
		}
	}
	return true
}

func (c *Controller) lookupLiveDirectOwnerWithSpec(ctx context.Context, target workload.Target, pod *corev1.Pod) (ownerUID types.UID, ownerSpec *corev1.PodSpec, found bool, checked bool, jobSetOwner string, err error) {
	kubeClient := c.webhookKubeClient()
	dynClient := c.webhookDynamicClient()
	var wantUID types.UID
	if pod != nil {
		if ref, ok := workload.FindControllerOwnerRef(pod, target.WorkloadKind); ok && ref.Name == target.WorkloadName {
			wantUID = ref.UID
		}
	}
	switch target.WorkloadKind {
	case workload.KindPyTorchJob:
		if pod != nil {
			if cachedPTJ := c.getCachedPyTorchJobReadOnly(target.Namespace, target.WorkloadName); cachedPTJ != nil && (wantUID == "" || cachedPTJ.GetUID() == wantUID) {
				spec, _ := extractPyTorchJobReplicaPodSpec(cachedPTJ, pod)
				if verifyPodMatchesTemplateAndCR(target, pod, spec, nil, false) == "" {
					return cachedPTJ.GetUID(), spec, true, true, "", nil
				}
			}
		}
		if dynClient == nil {
			return "", nil, false, false, "", nil
		}
		ptj, gErr := dynClient.Resource(pyTorchJobGVR).Namespace(target.Namespace).Get(ctx, target.WorkloadName, metav1.GetOptions{})
		if gErr != nil {
			if apierrors.IsNotFound(gErr) || meta.IsNoMatchError(gErr) {
				return "", nil, false, true, "", nil
			}
			return "", nil, false, true, "", gErr
		}
		spec, _ := extractPyTorchJobReplicaPodSpec(ptj, pod)
		return ptj.GetUID(), spec, true, true, "", nil
	case workload.KindJob:
		if pod != nil {
			if cachedJob := c.getCachedJobReadOnly(target.Namespace, target.WorkloadName); cachedJob != nil && (wantUID == "" || cachedJob.UID == wantUID) {
				var jsOwner string
				if jsRef, ok := findControllerOwnerRefInSlice(cachedJob.OwnerReferences, workload.KindJobSet); ok {
					jsOwner = jsRef.Name
				}
				spec := cachedJob.Spec.Template.Spec
				if jsOwner == "" && verifyPodMatchesTemplateAndCR(target, pod, &spec, nil, false) == "" {
					return cachedJob.UID, &spec, true, true, "", nil
				}
			}
		}
		if kubeClient == nil {
			return "", nil, false, false, "", nil
		}
		job, gErr := kubeClient.BatchV1().Jobs(target.Namespace).Get(ctx, target.WorkloadName, metav1.GetOptions{})
		if gErr != nil {
			if apierrors.IsNotFound(gErr) {
				return "", nil, false, true, "", nil
			}
			return "", nil, false, true, "", gErr
		}
		if jsRef, ok := findControllerOwnerRefInSlice(job.OwnerReferences, workload.KindJobSet); ok {
			jobSetOwner = jsRef.Name
		}
		spec := job.Spec.Template.Spec
		return job.UID, &spec, true, true, jobSetOwner, nil
	case workload.KindStatefulSet:
		if pod != nil {
			if cachedSTS := c.getCachedStatefulSetReadOnly(target.Namespace, target.WorkloadName); cachedSTS != nil && (wantUID == "" || cachedSTS.UID == wantUID) {
				spec := cachedSTS.Spec.Template.Spec
				if verifyPodMatchesTemplateAndCR(target, pod, &spec, nil, false) == "" {
					return cachedSTS.UID, &spec, true, true, "", nil
				}
			}
		}
		if kubeClient == nil {
			return "", nil, false, false, "", nil
		}
		sts, gErr := kubeClient.AppsV1().StatefulSets(target.Namespace).Get(ctx, target.WorkloadName, metav1.GetOptions{})
		if gErr != nil {
			if apierrors.IsNotFound(gErr) {
				return "", nil, false, true, "", nil
			}
			return "", nil, false, true, "", gErr
		}
		spec := sts.Spec.Template.Spec
		return sts.UID, &spec, true, true, "", nil
	}
	return "", nil, false, false, "", nil
}

func (c *Controller) lookupLiveDirectOwner(ctx context.Context, target workload.Target, ownerAPIVersion string) (ownerUID types.UID, found bool, checked bool, jobSetOwner string, err error) {
	uid, _, f, ch, js, e := c.lookupLiveDirectOwnerWithSpec(ctx, target, nil)
	return uid, f, ch, js, e
}

func (c *Controller) verifyIncomingPodOwnerChain(ctx context.Context, target workload.Target, pod *corev1.Pod, existingSM *unstructured.Unstructured) (liveOwnerUID types.UID, spoofReason string, err error) {
	if c == nil || pod == nil {
		return "", "", nil
	}
	kubeClient := c.webhookKubeClient()
	dynClient := c.webhookDynamicClient()

	switch target.WorkloadKind {
	case workload.KindJobSet:
		podJobRef, ok := workload.FindControllerOwnerRef(pod, workload.KindJob)
		if !ok {
			return "", fmt.Sprintf("JobSet Pod is missing controller OwnerReference to child Job %q", target.JobName), nil
		}
		var liveJob *batchv1.Job
		if cachedJob := c.getCachedJobReadOnly(target.Namespace, podJobRef.Name); cachedJob != nil && (podJobRef.UID == "" || cachedJob.UID == podJobRef.UID) {
			liveJob = cachedJob
		}
		if liveJob == nil && kubeClient != nil {
			if j, jErr := kubeClient.BatchV1().Jobs(target.Namespace).Get(ctx, podJobRef.Name, metav1.GetOptions{}); jErr == nil {
				liveJob = j
			} else if !apierrors.IsNotFound(jErr) {
				return "", "", jErr
			}
		}
		var liveJS *unstructured.Unstructured
		var wantJSUID types.UID
		if liveJob != nil {
			if jsRef, hasJS := findControllerOwnerRefInSlice(liveJob.OwnerReferences, workload.KindJobSet); hasJS && jsRef.Name == target.WorkloadName {
				wantJSUID = jsRef.UID
			}
		}
		if cachedJS := c.getCachedJobSetReadOnly(target.Namespace, target.WorkloadName); cachedJS != nil && (wantJSUID == "" || cachedJS.GetUID() == wantJSUID) {
			liveJS = cachedJS
		}
		if liveJS == nil && dynClient != nil {
			if js, jsErr := dynClient.Resource(jobSetGVR).Namespace(target.Namespace).Get(ctx, target.WorkloadName, metav1.GetOptions{}); jsErr == nil {
				liveJS = js
			} else if !apierrors.IsNotFound(jsErr) && !meta.IsNoMatchError(jsErr) {
				return "", "", jsErr
			}
		}
		if liveJob != nil {
			if liveJob.UID != "" && liveJob.UID != podJobRef.UID {
				return "", fmt.Sprintf("Pod controller Job %s/%s UID %q does not match live Job UID %q", target.Namespace, podJobRef.Name, podJobRef.UID, liveJob.UID), nil
			}
			jsRef, hasJS := findControllerOwnerRefInSlice(liveJob.OwnerReferences, workload.KindJobSet)
			if !hasJS || jsRef.Name != target.WorkloadName {
				return "", fmt.Sprintf("child Job %s/%s does not have controller OwnerReference to JobSet %q", target.Namespace, podJobRef.Name, target.WorkloadName), nil
			}
			if dynClient != nil && liveJS == nil {
				return "", fmt.Sprintf("JobSet %s/%s not found for child Job %q", target.Namespace, target.WorkloadName, podJobRef.Name), nil
			}
			if liveJS != nil && liveJS.GetUID() != "" && liveJS.GetUID() != jsRef.UID {
				return "", fmt.Sprintf("child Job %s/%s OwnerReference UID %q does not match live JobSet %s UID %q", target.Namespace, podJobRef.Name, jsRef.UID, target.WorkloadName, liveJS.GetUID()), nil
			}
			resolvedUID := jsRef.UID
			if liveJS != nil {
				resolvedUID = cmp.Or(liveJS.GetUID(), jsRef.UID)
			}
			var ownerSpec *corev1.PodSpec
			if len(liveJob.Spec.Template.Spec.Containers) > 0 || strings.TrimSpace(liveJob.Spec.Template.Spec.ServiceAccountName) != "" {
				s := liveJob.Spec.Template.Spec
				ownerSpec = &s
			} else if jsSpec, ok := extractJobSetReplicaPodSpec(liveJS, pod); ok {
				ownerSpec = jsSpec
			} else {
				s := liveJob.Spec.Template.Spec
				ownerSpec = &s
			}
			sameExisting := existingSMBelongsToLiveOwner(existingSM, workload.KindJobSet, target.WorkloadName, resolvedUID)
			if mismatch := verifyPodMatchesTemplateAndCR(target, pod, ownerSpec, existingSM, sameExisting); mismatch != "" {
				return "", mismatch, nil
			}
			return resolvedUID, "", nil
		}
		if kubeClient != nil || liveJS != nil {
			return "", fmt.Sprintf("JobSet child Job %s/%s not found for JobSet %q", target.Namespace, podJobRef.Name, target.WorkloadName), nil
		}
		if existingSM != nil {
			specKind, _, _ := unstructured.NestedString(existingSM.Object, "spec", "workloadKind")
			specName, _, _ := unstructured.NestedString(existingSM.Object, "spec", "workloadName")
			if (specKind != "" && specKind != workload.KindJobSet) || (specName != "" && specName != target.WorkloadName) {
				return "", fmt.Sprintf("Pod collides with existing %s Hibernaut %s/%s", cmp.Or(specKind, "controller"), target.Namespace, existingSM.GetName()), nil
			}
			if len(existingSM.GetOwnerReferences()) > 0 {
				return "", fmt.Sprintf("JobSet child Job %s/%s not found for owned Hibernaut %s/%s", target.Namespace, podJobRef.Name, target.Namespace, existingSM.GetName()), nil
			}
			if mismatch := verifyPodMatchesTemplateAndCR(target, pod, nil, existingSM, true); mismatch != "" {
				return "", mismatch, nil
			}
		}
		return "", "", nil

	case workload.KindPyTorchJob, workload.KindJob, workload.KindStatefulSet:
		podRef, ok := workload.FindControllerOwnerRef(pod, target.WorkloadKind)
		if !ok || podRef.Name != target.WorkloadName {
			return "", fmt.Sprintf("Pod is missing matching controller OwnerReference to %s %q", target.WorkloadKind, target.WorkloadName), nil
		}
		liveUID, ownerSpec, foundLive, checkedLive, jsOwner, lErr := c.lookupLiveDirectOwnerWithSpec(ctx, target, pod)
		if lErr != nil {
			return "", "", lErr
		}
		if foundLive {
			if liveUID != "" && liveUID != podRef.UID {
				return "", fmt.Sprintf("Pod controller %s %s/%s UID %q does not match live %s UID %q", target.WorkloadKind, target.Namespace, target.WorkloadName, podRef.UID, target.WorkloadKind, liveUID), nil
			}
			if target.WorkloadKind == workload.KindJob && jsOwner != "" {
				return "", fmt.Sprintf("Job %s/%s belongs to JobSet %q rather than standalone Job", target.Namespace, target.WorkloadName, jsOwner), nil
			}
			resolvedUID := cmp.Or(liveUID, podRef.UID)
			sameExisting := existingSMBelongsToLiveOwner(existingSM, target.WorkloadKind, target.WorkloadName, resolvedUID)
			if mismatch := verifyPodMatchesTemplateAndCR(target, pod, ownerSpec, existingSM, sameExisting); mismatch != "" {
				return "", mismatch, nil
			}
			return resolvedUID, "", nil
		}
		if checkedLive {
			return "", fmt.Sprintf("%s %s/%s not found for Pod controller OwnerReference %q", target.WorkloadKind, target.Namespace, target.WorkloadName, podRef.UID), nil
		}
		if existingSM != nil {
			specKind, _, _ := unstructured.NestedString(existingSM.Object, "spec", "workloadKind")
			specName, _, _ := unstructured.NestedString(existingSM.Object, "spec", "workloadName")
			if (specKind != "" && specKind != target.WorkloadKind) || (specName != "" && specName != target.WorkloadName) {
				return "", fmt.Sprintf("Pod collides with existing %s Hibernaut %s/%s", cmp.Or(specKind, "controller"), target.Namespace, existingSM.GetName()), nil
			}
			for _, ref := range existingSM.GetOwnerReferences() {
				if ref.UID != "" && ref.UID != podRef.UID {
					return "", fmt.Sprintf("%s %s/%s not found while Hibernaut %q is bound to owner UID %q", target.WorkloadKind, target.Namespace, target.WorkloadName, existingSM.GetName(), ref.UID), nil
				}
			}
			if mismatch := verifyPodMatchesTemplateAndCR(target, pod, nil, existingSM, true); mismatch != "" {
				return "", mismatch, nil
			}
		}
		return podRef.UID, "", nil

	case workload.KindPod:
		if len(pod.OwnerReferences) > 0 {
			if unsup, _, _, unsupReason := workload.DetectUnsupportedPodOwner(pod); unsup {
				return "", unsupReason, nil
			}
			for _, ref := range pod.OwnerReferences {
				switch ref.Kind {
				case workload.KindJob, workload.KindJobSet, workload.KindPyTorchJob, workload.KindStatefulSet,
					"ReplicaSet", "Deployment", "DaemonSet", "ReplicationController":
					return "", fmt.Sprintf("workload-key Pod cannot bypass built-in controller owner %s/%s", ref.Kind, ref.Name), nil
				}
			}
			if _, ok := workload.ResolvePodTarget(pod); !ok {
				return "", "custom-owner Pod must set hibernaut.gke.io/workload-key or kueue.x-k8s.io/pod-group-name", nil
			}
		}
		if existingSM != nil {
			specKind, _, _ := unstructured.NestedString(existingSM.Object, "spec", "workloadKind")
			if (specKind != "" && specKind != workload.KindPod) || len(existingSM.GetOwnerReferences()) > 0 {
				return "", fmt.Sprintf("standalone workload-key Pod cannot attach to %s-backed Hibernaut %s/%s", cmp.Or(specKind, "controller"), target.Namespace, existingSM.GetName()), nil
			}
			existingPhase, _, _ := unstructured.NestedString(existingSM.Object, "status", "phase")
			existingCleaned, _, _ := unstructured.NestedBool(existingSM.Object, "status", "gcCleanedUp")
			existingCompleted := existingPhase == "Completed" || existingCleaned
			if !existingCompleted {
				existingCompleted, _ = c.hibernautWorkloadCompleted(ctx, existingSM)
			}
			if !existingCompleted {
				if mismatch := verifyPodMatchesTemplateAndCR(target, pod, nil, existingSM, true); mismatch != "" {
					return "", mismatch, nil
				}
			}
			activePod, _, _ := unstructured.NestedString(existingSM.Object, "status", "activePod")
			activePod = strings.TrimSpace(activePod)
			if kubeClient != nil && activePod != "" && activePod != strings.TrimSpace(pod.Name) {
				if otherPod, oErr := kubeClient.CoreV1().Pods(target.Namespace).Get(ctx, activePod, metav1.GetOptions{}); oErr == nil && otherPod != nil {
					if otherPod.DeletionTimestamp == nil &&
						otherPod.Status.Phase != corev1.PodSucceeded &&
						otherPod.Status.Phase != corev1.PodFailed &&
						otherPod.Annotations[workload.AnnotationDisownedOnPreemption] != "true" &&
						c.isNodeReachableForRunningPod(ctx, otherPod.Spec.NodeName, 20*time.Second) {
						return "", fmt.Sprintf("standalone workload-key %q is already bound to active Pod %s/%s", target.LogicalKey, target.Namespace, activePod), nil
					}
				}
			}
		}
		return "", "", nil
	}
	return "", "", nil
}

func (c *Controller) resolveLiveWorkloadOwnerUID(ctx context.Context, target workload.Target, ownerAPIVersion string) (types.UID, error) {
	if c == nil || target.WorkloadName == "" {
		return "", nil
	}
	switch target.WorkloadKind {
	case workload.KindJobSet:
		if dynClient := c.webhookDynamicClient(); dynClient != nil {
			js, err := dynClient.Resource(jobSetGVR).Namespace(target.Namespace).Get(ctx, target.WorkloadName, metav1.GetOptions{})
			if err != nil {
				if apierrors.IsNotFound(err) || meta.IsNoMatchError(err) {
					return "", nil
				}
				return "", err
			}
			if js != nil && js.GetDeletionTimestamp() == nil {
				return js.GetUID(), nil
			}
		}
	default:
		uid, found, _, _, err := c.lookupLiveDirectOwner(ctx, target, ownerAPIVersion)
		if err != nil {
			if apierrors.IsNotFound(err) || meta.IsNoMatchError(err) {
				return "", nil
			}
			return "", err
		}
		if found {
			return uid, nil
		}
	}
	return "", nil
}

func (c *Controller) evaluateHibernautWorkloadOwnerMatch(ctx context.Context, sm *unstructured.Unstructured, target workload.Target, pod *corev1.Pod) (matches bool, recreated bool, spoofReason string, err error) {
	liveUID, reason, vErr := c.verifyIncomingPodOwnerChain(ctx, target, pod, sm)
	if vErr != nil {
		return false, false, "", vErr
	}
	if reason != "" {
		return false, false, reason, nil
	}
	if sm == nil {
		return true, false, "", nil
	}
	specKind, _, _ := unstructured.NestedString(sm.Object, "spec", "workloadKind")
	specName, _, _ := unstructured.NestedString(sm.Object, "spec", "workloadName")
	if target.WorkloadKind == workload.KindPod {
		smPhase, _, _ := unstructured.NestedString(sm.Object, "status", "phase")
		smCleaned, _, _ := unstructured.NestedBool(sm.Object, "status", "gcCleanedUp")
		smCompleted := smPhase == "Completed" || smCleaned
		if !smCompleted {
			smCompleted, _ = c.hibernautWorkloadCompleted(ctx, sm)
		}
		if smCompleted &&
			pod != nil &&
			pod.DeletionTimestamp == nil &&
			pod.Status.Phase != corev1.PodSucceeded &&
			pod.Status.Phase != corev1.PodFailed {
			return false, true, "", nil
		}
		return true, false, "", nil
	}
	if specKind != "" && specKind != target.WorkloadKind {
		// Previous CR had a different kind; check if previous owner still exists before resetting.
		prevTarget := workload.Target{
			Namespace:    target.Namespace,
			WorkloadKind: specKind,
			WorkloadName: specName,
		}
		var prevOwnerAPIVer string
		for _, ref := range sm.GetOwnerReferences() {
			if ref.Kind == specKind {
				prevOwnerAPIVer = ref.APIVersion
				break
			}
		}
		if specKind == workload.KindPod {
			return false, false, fmt.Sprintf("Hibernaut %s/%s is already bound to active %s %q", target.Namespace, sm.GetName(), specKind, specName), nil
		}
		prevLiveUID, prevErr := c.resolveLiveWorkloadOwnerUID(ctx, prevTarget, prevOwnerAPIVer)
		if prevErr != nil {
			return false, false, "", prevErr
		}
		if prevLiveUID != "" {
			return false, false, fmt.Sprintf("Hibernaut %s/%s is already bound to active %s %q", target.Namespace, sm.GetName(), specKind, specName), nil
		}
		return false, true, "", nil
	}
	for _, ref := range sm.GetOwnerReferences() {
		if ref.Kind == target.WorkloadKind && ref.Name == target.WorkloadName && ref.UID != "" {
			if liveUID != "" && ref.UID != liveUID {
				return false, true, "", nil
			}
			return true, false, "", nil
		}
	}
	return true, false, "", nil
}

func (c *Controller) resetStaleHibernautForRecreatedWorkload(ctx context.Context, sm *unstructured.Unstructured, target workload.Target, pod *corev1.Pod, isDryRun bool) (*unstructured.Unstructured, error) {
	dynClient := c.webhookDynamicClient()
	if c == nil || (dynClient == nil && !isDryRun) {
		return nil, fmt.Errorf("missing dynamic client")
	}
	if isDryRun {
		skipStateHydration := false
		if sm != nil {
			if preserve, _ := c.shouldPreserveSnapshotsOnDelete(ctx, sm); !preserve {
				skipStateHydration = true
			}
		}
		return c.synthesizeHibernautFromPod(ctx, target, pod, skipStateHydration)
	}
	ns := strings.TrimSpace(target.Namespace)
	if ns == "" && sm != nil {
		ns = strings.TrimSpace(sm.GetNamespace())
	}
	skipStateHydration := false
	if sm != nil {
		now := c.now()
		failedTTL := c.effectiveFailedSnapshotTTL()
		forcePurge := sm.GetAnnotations()[workload.AnnotationPurgeOnDelete] == "true" || sm.GetLabels()[workload.AnnotationPurgeOnDelete] == "true"
		// Never carry a completed run's WorkloadState or failed-TTL
		// snapshot retention over to a recreated workload.
		preserve, completedReason := c.shouldPreserveSnapshotsOnDelete(ctx, sm)
		skipStateHydration = !preserve
		protectFailed := !forcePurge && completedReason == "" && isWithinFailedSnapshotTTL(sm, failedTTL, now)
		if protectFailed {
			c.recordFailedSnapshotProtection(sm, now)
		} else if completedReason != "" {
			c.clearFailedSnapshotProtectionForHibernaut(sm)
		}
		logicalKey, validKey := validatedCRLogicalKey(sm, ns+"/"+sm.GetName())
		if gcs := c.currentGCSClient(); gcs != nil && !preserve {
			// Delete the WorkloadState in owned bucket(s) before enqueuing any snapshot
			// deletion, and keep the finalizer (fail the admission so it is retried) when that
			// delete fails, so this path never leaves a state.json that references deleted snapshots.
			if dErr := c.deleteOwnedWorkloadState(ctx, gcs, sm, logicalKey, validKey); dErr != nil {
				c.log.Error(dErr, "Keeping stale Hibernaut and its finalizer because deleting its GCS WorkloadState failed; retrying",
					"hibernaut", sm.GetName(), "namespace", ns, "logicalKey", logicalKey)
				return nil, fmt.Errorf("delete WorkloadState %s of stale Hibernaut %s/%s: %w", logicalKey, ns, sm.GetName(), dErr)
			}
			if !protectFailed {
				var extraBuckets []string
				for _, bf := range []string{"snapshotBucket", "previousSnapshotBucket", "inProgressSnapshotBucket"} {
					if bv, _, _ := unstructured.NestedString(sm.Object, "status", bf); strings.TrimSpace(bv) != "" {
						extraBuckets = append(extraBuckets, strings.TrimSpace(bv))
					}
				}
				seen := make(map[string]bool)
				for _, sf := range []string{"lastSnapshotID", "previousSnapshotID", "inProgressSnapshotID"} {
					sid, _, _ := unstructured.NestedString(sm.Object, "status", sf)
					sid = strings.TrimSpace(sid)
					if sid != "" && !seen[sid] {
						seen[sid] = true
						c.enqueueAsyncSnapshotDelete(ctx, ns, sid, extraBuckets...)
					}
				}
			}
		}
		curSM := sm
		var remainingFinals []string
		for fAttempt := 0; fAttempt < 3; fAttempt++ {
			remaining, hadGC := removeGCFinalizerOnly(curSM.GetFinalizers())
			remainingFinals = remaining
			if !hadGC {
				break
			}
			clean := curSM.DeepCopy()
			clean.SetFinalizers(remaining)
			updated, uErr := dynClient.Resource(hibernautGVR).Namespace(ns).Update(ctx, clean, metav1.UpdateOptions{})
			if uErr == nil {
				if updated != nil {
					curSM = updated
					remainingFinals, _ = removeGCFinalizerOnly(updated.GetFinalizers())
				}
				break
			}
			if apierrors.IsNotFound(uErr) {
				curSM = nil
				remainingFinals = nil
				break
			}
			if apierrors.IsConflict(uErr) {
				latest, gErr := dynClient.Resource(hibernautGVR).Namespace(ns).Get(ctx, sm.GetName(), metav1.GetOptions{})
				if gErr == nil && latest != nil && latest.GetUID() == sm.GetUID() {
					curSM = latest
					if fAttempt < 2 {
						continue
					}
				}
			}
			return nil, fmt.Errorf("remove %s finalizer from stale Hibernaut %s/%s: %w", gcFinalizer, ns, sm.GetName(), uErr)
		}
		// Request Delete even when external finalizers remain so real kube-apiserver sets
		// metadata.deletionTimestamp and wakes external finalizer controllers rather than
		// deadlocking forever, then return a retryable error until those finalizers finish.
		if curSM != nil && curSM.GetDeletionTimestamp() == nil {
			smUID := curSM.GetUID()
			delOpts := metav1.DeleteOptions{}
			if smUID != "" {
				delOpts.Preconditions = &metav1.Preconditions{UID: &smUID}
			}
			if dErr := dynClient.Resource(hibernautGVR).Namespace(ns).Delete(ctx, sm.GetName(), delOpts); dErr != nil && !apierrors.IsNotFound(dErr) {
				return nil, fmt.Errorf("delete stale Hibernaut %s/%s: %w", ns, sm.GetName(), dErr)
			}
		}
		if len(remainingFinals) > 0 {
			return nil, fmt.Errorf("stale Hibernaut %s/%s retains external finalizers %v; deletion requested, retrying after external finalization", ns, sm.GetName(), remainingFinals)
		}
		if _, _, prevOwnerUID := hibernautParentWorkload(sm); prevOwnerUID != "" {
			c.forgetKindPodCompletion(ns, sm.GetName(), prevOwnerUID)
		}
		c.forgetKindPodCompletion(ns, sm.GetName(), "")
		c.forgetKindPodCompletion(ns, sm.GetName(), kindPodEffectiveOwnerUID(pod))
		c.pruneRateLimitedWarningsForHibernaut(ns, sm.GetName())
	}
	return c.ensureHibernautFromPodWithHydration(ctx, target, pod, false, skipStateHydration)
}

func (c *Controller) buildDesiredMigrationFromPod(ctx context.Context, target workload.Target, pod *corev1.Pod) (desiredMigration, error) {
	dynClient := c.webhookDynamicClient()
	kubeClient := c.webhookKubeClient()
	var ownerAPIVer string
	var ownerUID types.UID
	parentLabels := map[string]string{}
	parentAnns := map[string]string{}

	var ownerTemplateLabels, ownerTemplateAnns map[string]string
	switch target.WorkloadKind {
	case workload.KindJobSet:
		var wantUID types.UID
		if pod != nil {
			if ref, ok := workload.FindControllerOwnerRef(pod, workload.KindJobSet); ok && ref.Name == target.WorkloadName {
				wantUID = ref.UID
			}
		}
		js := c.getCachedJobSetReadOnly(target.Namespace, target.WorkloadName)
		if js != nil && wantUID != "" && js.GetUID() != wantUID {
			js = nil
		}
		if js == nil && dynClient != nil {
			fetched, gErr := dynClient.Resource(jobSetGVR).Namespace(target.Namespace).Get(ctx, target.WorkloadName, metav1.GetOptions{})
			if gErr != nil {
				if !apierrors.IsNotFound(gErr) && !meta.IsNoMatchError(gErr) {
					return desiredMigration{}, fmt.Errorf("get parent JobSet %s/%s: %w", target.Namespace, target.WorkloadName, gErr)
				}
			} else {
				js = fetched
			}
		}
		if js != nil {
			ownerAPIVer = cmp.Or(strings.TrimSpace(js.GetAPIVersion()), "jobset.x-k8s.io/v1alpha2")
			ownerUID = js.GetUID()
			parentLabels = js.GetLabels()
			parentAnns = js.GetAnnotations()
		}
	case workload.KindPyTorchJob:
		var wantUID types.UID
		if pod != nil {
			if ref, ok := workload.FindControllerOwnerRef(pod, workload.KindPyTorchJob); ok && ref.Name == target.WorkloadName {
				wantUID = ref.UID
			}
		}
		ptj := c.getCachedPyTorchJobReadOnly(target.Namespace, target.WorkloadName)
		if ptj != nil && wantUID != "" && ptj.GetUID() != wantUID {
			ptj = nil
		}
		if ptj == nil && dynClient != nil {
			fetched, gErr := dynClient.Resource(pyTorchJobGVR).Namespace(target.Namespace).Get(ctx, target.WorkloadName, metav1.GetOptions{})
			if gErr != nil {
				if !apierrors.IsNotFound(gErr) && !meta.IsNoMatchError(gErr) {
					return desiredMigration{}, fmt.Errorf("get parent PyTorchJob %s/%s: %w", target.Namespace, target.WorkloadName, gErr)
				}
			} else {
				ptj = fetched
			}
		}
		if ptj != nil {
			ownerAPIVer = cmp.Or(strings.TrimSpace(ptj.GetAPIVersion()), "kubeflow.org/v1")
			ownerUID = ptj.GetUID()
			parentLabels = ptj.GetLabels()
			parentAnns = ptj.GetAnnotations()
		}
	case workload.KindJob:
		var wantUID types.UID
		if pod != nil {
			if ref, ok := workload.FindControllerOwnerRef(pod, workload.KindJob); ok && ref.Name == target.WorkloadName {
				wantUID = ref.UID
			}
		}
		job := c.getCachedJobReadOnly(target.Namespace, target.WorkloadName)
		if job != nil && wantUID != "" && job.UID != wantUID {
			job = nil
		}
		if job == nil && kubeClient != nil {
			fetched, gErr := kubeClient.BatchV1().Jobs(target.Namespace).Get(ctx, target.WorkloadName, metav1.GetOptions{})
			if gErr != nil {
				if !apierrors.IsNotFound(gErr) {
					return desiredMigration{}, fmt.Errorf("get parent Job %s/%s: %w", target.Namespace, target.WorkloadName, gErr)
				}
			} else {
				job = fetched
			}
		}
		if job != nil {
			ownerAPIVer = "batch/v1"
			ownerUID = job.UID
			parentLabels = job.Labels
			parentAnns = job.Annotations
			ownerTemplateLabels = job.Spec.Template.Labels
			ownerTemplateAnns = job.Spec.Template.Annotations
		}
	case workload.KindStatefulSet:
		var wantUID types.UID
		if pod != nil {
			if ref, ok := workload.FindControllerOwnerRef(pod, workload.KindStatefulSet); ok && ref.Name == target.WorkloadName {
				wantUID = ref.UID
			}
		}
		sts := c.getCachedStatefulSetReadOnly(target.Namespace, target.WorkloadName)
		if sts != nil && wantUID != "" && sts.UID != wantUID {
			sts = nil
		}
		if sts == nil && kubeClient != nil {
			fetched, gErr := kubeClient.AppsV1().StatefulSets(target.Namespace).Get(ctx, target.WorkloadName, metav1.GetOptions{})
			if gErr != nil {
				if !apierrors.IsNotFound(gErr) {
					return desiredMigration{}, fmt.Errorf("get parent StatefulSet %s/%s: %w", target.Namespace, target.WorkloadName, gErr)
				}
			} else {
				sts = fetched
			}
		}
		if sts != nil {
			ownerAPIVer = "apps/v1"
			ownerUID = sts.UID
			parentLabels = sts.Labels
			parentAnns = sts.Annotations
			ownerTemplateLabels = sts.Spec.Template.Labels
			ownerTemplateAnns = sts.Spec.Template.Annotations
		}
	case workload.KindPod:
		ownerAPIVer = "v1"
		if pod != nil {
			ownerUID = pod.UID
			if effRef := kindPodEffectiveOwnerRef(pod); effRef != nil {
				ownerAPIVer = cmp.Or(strings.TrimSpace(effRef.APIVersion), "v1")
				ownerUID = effRef.UID
			}
		}
	}

	var podLabels, podAnns map[string]string
	podAlreadyInjected := false
	var specFP string
	if pod != nil {
		podLabels = pod.Labels
		podAnns = pod.Annotations
		podAlreadyInjected = pod.Annotations != nil && pod.Annotations["hibernaut.gke.io/injected"] == "true"
		specFP = workload.ComputePodSpecFingerprint(target.WorkloadKind, &pod.Spec)
	}
	mergedLabels := mergeStringMaps(parentLabels, podLabels)
	mergedAnns := mergeStringMaps(parentAnns, podAnns)
	tLabels, tAnns := extractTrackingMetadata(mergedLabels, mergedAnns)
	tAnns = c.sanitizeTrackingAnnotations(tAnns)
	explicitKey := workload.ExplicitWorkloadKey(mergedLabels, mergedAnns)
	hasExplicitKey := workload.PodHasExplicitWorkloadKey(pod, target) ||
		workload.ExplicitWorkloadKey(mergeStringMaps(parentLabels, ownerTemplateLabels), mergeStringMaps(parentAnns, ownerTemplateAnns)) != "" ||
		(!podAlreadyInjected && workload.ExplicitWorkloadKey(podLabels, podAnns) != "") ||
		(explicitKey != "" && explicitKey != target.Namespace+"/"+target.HibernautName)
	logicalKey := workload.BuildLogicalKey(target.Namespace, target.HibernautName, target.ReplicaKey, explicitKey)
	if target.WorkloadKind == workload.KindPod && strings.TrimSpace(target.LogicalKey) != "" {
		logicalKey = strings.TrimSpace(target.LogicalKey)
	}
	var activePodName string
	var activePodUID types.UID
	if pod != nil {
		activePodName = pod.Name
		activePodUID = pod.UID
	}
	fb := workload.NormalizeFallbackPolicy(mergedAnns[workload.AnnotationFallbackPolicy])

	return desiredMigration{
		Namespace:            target.Namespace,
		Name:                 target.HibernautName,
		LogicalKey:           logicalKey,
		WorkloadKind:         target.WorkloadKind,
		WorkloadName:         target.WorkloadName,
		OwnerAPIVer:          ownerAPIVer,
		OwnerUID:             ownerUID,
		ActivePodName:        activePodName,
		ActivePodUID:         activePodUID,
		FallbackPolicy:       fb,
		PrebuiltWorkloadName: extractPrebuiltWorkloadName(mergedLabels, mergedAnns),
		ExplicitWorkloadKey:  hasExplicitKey,
		SpecFingerprint:      specFP,
		CrossCluster:         hasCrossClusterMetadata(tLabels, tAnns),
		Labels:               tLabels,
		Annotations:          tAnns,
	}, nil
}

func (c *Controller) synthesizeHibernautFromPod(ctx context.Context, target workload.Target, pod *corev1.Pod, skipStateHydration bool) (*unstructured.Unstructured, error) {
	dm, dmErr := c.buildDesiredMigrationFromPod(ctx, target, pod)
	if dmErr != nil {
		return nil, dmErr
	}
	hydCtx, cancel := context.WithTimeout(ctx, webhookHydrationTimeout)
	defer cancel()
	newSM, status, _, err := c.buildHydratedHibernautInMemory(hydCtx, dm, skipStateHydration)
	if err != nil {
		return nil, err
	}
	_ = unstructured.SetNestedMap(newSM.Object, status, "status")
	return newSM, nil
}

func (c *Controller) ensureHibernautFromPod(ctx context.Context, target workload.Target, pod *corev1.Pod, isDryRun bool) (*unstructured.Unstructured, error) {
	return c.ensureHibernautFromPodWithHydration(ctx, target, pod, isDryRun, false)
}

func (c *Controller) ensureHibernautFromPodWithHydration(ctx context.Context, target workload.Target, pod *corev1.Pod, isDryRun, skipStateHydration bool) (*unstructured.Unstructured, error) {
	if !isDryRun {
		c.clearHydrationBackoff(target.Namespace + "/" + target.HibernautName)
	}
	dynClient := c.webhookDynamicClient()
	if dynClient != nil {
		sm, err := dynClient.Resource(hibernautGVR).Namespace(target.Namespace).Get(ctx, target.HibernautName, metav1.GetOptions{})
		if err == nil {
			return sm, nil
		}
		if !apierrors.IsNotFound(err) {
			return nil, err
		}
	} else if !isDryRun {
		return nil, fmt.Errorf("missing webhook dynamic client")
	}
	if isDryRun {
		return c.synthesizeHibernautFromPod(ctx, target, pod, skipStateHydration)
	}
	dm, dmErr := c.buildDesiredMigrationFromPod(ctx, target, pod)
	if dmErr != nil {
		return nil, dmErr
	}
	return c.createHibernautWithClientAndTimeout(ctx, dynClient, dm, pod, webhookHydrationTimeout, skipStateHydration, false)
}

func prependLDPreload(envs []corev1.EnvVar, libPath string) []corev1.EnvVar {
	for i := range envs {
		if envs[i].Name == "LD_PRELOAD" {
			cur := strings.TrimSpace(envs[i].Value)
			if strings.Contains(cur, libPath) {
				return envs
			}
			if cur == "" {
				envs[i].Value = libPath
			} else {
				envs[i].Value = libPath + ":" + cur
			}
			return envs
		}
	}
	return append(envs, corev1.EnvVar{
		Name:  "LD_PRELOAD",
		Value: libPath,
	})
}

func extendContainerProbesForWarmRestore(c *corev1.Container, minWindowSec int32) string {
	if c == nil || minWindowSec <= 0 {
		return ""
	}
	var execWarn string
	if c.StartupProbe != nil {
		sp := c.StartupProbe.DeepCopy()
		period := sp.PeriodSeconds
		if period <= 0 {
			period = 10
			sp.PeriodSeconds = period
		}
		initialDelay := max(int32(0), sp.InitialDelaySeconds)
		failThresh := max(int32(1), sp.FailureThreshold)
		if initialDelay+period*failThresh < minWindowSec {
			rem := minWindowSec - initialDelay
			needed := (rem + period - 1) / period
			if needed > sp.FailureThreshold {
				sp.FailureThreshold = needed
			}
		}
		c.StartupProbe = sp
		if sp.Exec != nil {
			execWarn = fmt.Sprintf("Container %q configures an exec startupProbe on a warm-restored Pod; prefer httpGet or tcpSocket probes so kubelet does not spawn extra processes during CRIU restore", c.Name)
		}
		return execWarn
	}
	if c.LivenessProbe != nil {
		if c.LivenessProbe.Exec != nil {
			lp := c.LivenessProbe.DeepCopy()
			if lp.InitialDelaySeconds < minWindowSec {
				lp.InitialDelaySeconds = minWindowSec
			}
			c.LivenessProbe = lp
			return fmt.Sprintf("Container %q configures an exec livenessProbe without a startupProbe on a warm-restored Pod; extended livenessProbe.initialDelaySeconds to %ds, and prefer httpGet or tcpSocket probes", c.Name, lp.InitialDelaySeconds)
		}
		sp := c.LivenessProbe.DeepCopy()
		if sp.InitialDelaySeconds < 0 {
			sp.InitialDelaySeconds = 0
		}
		period := sp.PeriodSeconds
		if period <= 0 {
			period = 10
			sp.PeriodSeconds = period
		}
		needed := (minWindowSec + period - 1) / period
		if needed > sp.FailureThreshold {
			sp.FailureThreshold = needed
		}
		c.StartupProbe = sp
	}
	return ""
}

func (c *Controller) mutatePod(ctx context.Context, req *admissionv1.AdmissionRequest) *admissionv1.AdmissionResponse {
	var pod corev1.Pod
	if err := json.Unmarshal(req.Object.Raw, &pod); err != nil {
		return &admissionv1.AdmissionResponse{Allowed: true}
	}
	if pod.Labels[labelEnabled] != "true" {
		return &admissionv1.AdmissionResponse{Allowed: true}
	}
	isDryRun := req.DryRun != nil && *req.DryRun

	ns := req.Namespace
	if ns == "" {
		ns = pod.Namespace
	}
	if ns == "" {
		ns = "default"
	}
	pod.Namespace = ns

	if rejected, reason := rejectCustomerHibernautHostPath(&pod); rejected {
		c.log.Info("Rejected workload pod mounting prohibited Hibernaut hostPath", "namespace", ns, "pod", cmp.Or(pod.Name, pod.GenerateName), "reason", reason)
		return &admissionv1.AdmissionResponse{
			Allowed: false,
			Result: &metav1.Status{
				Status:  metav1.StatusFailure,
				Message: reason,
				Reason:  metav1.StatusReasonForbidden,
				Code:    http.StatusForbidden,
			},
		}
	}

	hadIncomingAnnotations := pod.Annotations != nil
	isCreateOp := req.Operation == "" || req.Operation == admissionv1.Create
	var wasInjectedPass1, wasEntrypointOnlyPass1 bool
	if isCreateOp {
		wasInjectedPass1, wasEntrypointOnlyPass1 = c.verifyPass1ReinvocationOnCreate(ctx, &pod, ns)
	} else {
		wasInjectedPass1 = pod.Annotations != nil && pod.Annotations["hibernaut.gke.io/injected"] == "true"
		wasEntrypointOnlyPass1 = pod.Annotations != nil && pod.Annotations["hibernaut.gke.io/entrypoint-container"] == "true"
	}
	if wasInjectedPass1 {
		stripPass1HibernautSpecMutations(&pod, wasEntrypointOnlyPass1)
	}
	if isCreateOp {
		pod.Annotations = c.sanitizeIncomingPodAnnotationsOnCreate(pod.Annotations)
	}

	if pod.Spec.HostNetwork || pod.Spec.HostPID || pod.Spec.HostIPC {
		hostNsReason := "Pod uses host namespaces (hostNetwork, hostPID, or hostIPC), which CRIU cannot checkpoint or restore safely; bypassing Hibernaut mutation"
		if !isDryRun {
			recordWebhookBypassed(events.ReasonHostNamespaceUnsupported)
			if c.canEmitEvents() {
				ownerRef := resolvePodPrimaryOwnerObjectRef(&pod, ns)
				warnKey := fmt.Sprintf("host-ns:%s/%s/%s", ns, cmp.Or(ownerRef.Kind, "Pod"), cmp.Or(ownerRef.Name, pod.GenerateName, pod.Name, "pod"))
				if c.allowRateLimitedWarning(warnKey, 10*time.Minute) {
					var refs []events.ObjectRef
					if pod.Name != "" {
						refs = append(refs, events.RefFromPod(&pod))
					} else if ownerRef.Name != "" {
						refs = append(refs, ownerRef)
					}
					c.emitEvent(ctx, corev1.EventTypeWarning, events.ReasonHostNamespaceUnsupported, hostNsReason, refs...)
				}
			}
		}
		return c.buildSanitizedBypassAdmissionResponseWithReinvoke(&pod, hadIncomingAnnotations, wasInjectedPass1, hostNsReason)
	}

	if isSlurm, detail := workload.IsSlurmPod(&pod); isSlurm {
		slurmWarn := fmt.Sprintf("Slurm / Slinky / K8s Bridge pods (%s) are not supported in GKE Hibernaut v0.1.0; pod admitted unmutated", detail)
		if !isDryRun {
			recordWebhookBypassed("slurm_unsupported")
			if c.canEmitEvents() {
				ownerRef := resolvePodPrimaryOwnerObjectRef(&pod, ns)
				warnKey := fmt.Sprintf("slurm-unsup:%s/%s/%s", ns, cmp.Or(ownerRef.Kind, "Pod"), cmp.Or(ownerRef.Name, pod.Name, pod.GenerateName, "pod"))
				if c.allowRateLimitedWarning(warnKey, 10*time.Minute) {
					var refs []events.ObjectRef
					if pod.Name != "" {
						refs = append(refs, events.RefFromPod(&pod))
					}
					if ownerRef.Name != "" {
						refs = append(refs, ownerRef)
					}
					c.emitEvent(ctx, corev1.EventTypeWarning, events.ReasonSlurmUnsupported, slurmWarn, refs...)
				}
			}
		}
		if isDryRun && !wasInjectedPass1 {
			return &admissionv1.AdmissionResponse{Allowed: true, Warnings: []string{slurmWarn}}
		}
		return c.buildSanitizedBypassAdmissionResponseWithReinvoke(&pod, hadIncomingAnnotations, wasInjectedPass1, slurmWarn)
	}

	isSecBypass, secWarn := workload.PodRequiresSecurityBypass(&pod)
	if !isSecBypass && !wasInjectedPass1 {
		isSecBypass, secWarn = workload.PodHasReservedHibernautMountOrVolume(&pod)
	}
	if isSecBypass {
		if !isDryRun {
			recordWebhookBypassed("privileged_unsupported")
			if c.canEmitEvents() {
				ownerRef := resolvePodPrimaryOwnerObjectRef(&pod, ns)
				warnKey := fmt.Sprintf("priv-unsup:%s/%s/%s", ns, cmp.Or(ownerRef.Kind, "Pod"), cmp.Or(ownerRef.Name, pod.Name, pod.GenerateName, "pod"))
				if c.allowRateLimitedWarning(warnKey, 10*time.Minute) {
					var refs []events.ObjectRef
					if pod.Name != "" {
						refs = append(refs, events.RefFromPod(&pod))
					}
					if ownerRef.Name != "" {
						refs = append(refs, ownerRef)
					}
					c.emitEvent(ctx, corev1.EventTypeWarning, events.ReasonPrivilegedUnsupported, secWarn, refs...)
				}
			}
		}
		if isDryRun && !wasInjectedPass1 {
			return &admissionv1.AdmissionResponse{Allowed: true, Warnings: []string{secWarn}}
		}
		return c.buildSanitizedBypassAdmissionResponseWithReinvoke(&pod, hadIncomingAnnotations, wasInjectedPass1, secWarn)
	}

	target, hasTarget := workload.ResolvePodTarget(&pod)
	if isMulti, reason, ownerRef := c.detectMultiPodDistributedWorkload(ctx, &pod, target, hasTarget); isMulti {
		if !isDryRun {
			recordWebhookBypassed(events.ReasonMultiNodeUnsupported)
			warnKey := fmt.Sprintf("%s/%s/%s", ns, cmp.Or(target.WorkloadKind, "Pod"), cmp.Or(target.WorkloadName, pod.GenerateName, pod.Name))
			var refs []events.ObjectRef
			if ownerRef.Name != "" {
				refs = append(refs, ownerRef)
			}
			if pod.Name != "" {
				refs = append(refs, events.RefFromPod(&pod))
			}
			c.emitMultiNodeWarningOnce(ctx, warnKey, reason, refs...)
		}
		return c.buildSanitizedBypassAdmissionResponseWithReinvoke(&pod, hadIncomingAnnotations, wasInjectedPass1, reason)
	}
	if !hasTarget {
		// Unsupported owners (Deployment/ReplicaSet, DaemonSet,
		// un-opted-in StatefulSet, bare Pod without workload-key) are admitted cleanly with
		// hibernaut.gke.io/bypassed="true" and stripped restore annotations so multiple replicas
		// never collide on a single Hibernaut CR and hibernaut-agent never touches them.
		_, ownerKind, ownerName, reason := workload.DetectUnsupportedPodOwner(&pod)
		if reason == "" {
			reason = "Pod owner is not supported by Hibernaut; bypassing Hibernaut mutation"
		}
		if !isDryRun {
			recordWebhookBypassed(events.ReasonUnsupportedWorkload)
			warnKey := fmt.Sprintf("%s/%s/%s", ns, cmp.Or(ownerKind, "Pod"), cmp.Or(ownerName, pod.GenerateName, pod.Name))
			var refs []events.ObjectRef
			if pod.Name != "" {
				refs = append(refs, events.RefFromPod(&pod))
			}
			c.emitUnsupportedWorkloadWarningOnce(ctx, warnKey, reason, refs...)
		}
		return c.buildSanitizedBypassAdmissionResponseWithReinvoke(&pod, hadIncomingAnnotations, wasInjectedPass1, reason)
	}
	containerName := ""
	if len(pod.Spec.Containers) > 0 && strings.TrimSpace(pod.Spec.Containers[0].Name) != "" {
		containerName = strings.TrimSpace(pod.Spec.Containers[0].Name)
	}

	var restoreTarget, restoreBucket, preemptedNode, fallbackPolicy string
	var failedRestoreNodes, incompatibleRestoreNodes, incompatibleAccelerators []string
	var antiAffinityRelaxed bool
	var smObj *unstructured.Unstructured
	var smAnns map[string]string
	if hasTarget {
		if !isDryRun {
			c.clearHydrationBackoff(ns + "/" + target.HibernautName)
		}
		whDyn := c.webhookDynamicClient()
		var preExistingSM *unstructured.Unstructured
		var dryRunSM *unstructured.Unstructured
		if whDyn != nil {
			existing, gErr := whDyn.Resource(hibernautGVR).Namespace(ns).Get(ctx, target.HibernautName, metav1.GetOptions{})
			if gErr != nil && !apierrors.IsNotFound(gErr) {
				return &admissionv1.AdmissionResponse{
					Allowed: false,
					Result: &metav1.Status{
						Status:  metav1.StatusFailure,
						Message: fmt.Sprintf("failed to inspect companion Hibernaut %s/%s: %v", ns, target.HibernautName, gErr),
						Reason:  metav1.StatusReasonInternalError,
						Code:    http.StatusInternalServerError,
					},
				}
			}
			if gErr == nil {
				preExistingSM = existing
			}
		}
		if _, recreatedPre, spoofReason, oErr := c.evaluateHibernautWorkloadOwnerMatch(ctx, preExistingSM, target, &pod); oErr != nil {
			return &admissionv1.AdmissionResponse{
				Allowed: false,
				Result: &metav1.Status{
					Status:  metav1.StatusFailure,
					Message: fmt.Sprintf("failed to verify workload owner chain: %v", oErr),
					Reason:  metav1.StatusReasonInternalError,
					Code:    http.StatusInternalServerError,
				},
			}
		} else if spoofReason != "" {
			if !isDryRun {
				warnKey := fmt.Sprintf("%s/%s/%s", ns, cmp.Or(target.WorkloadKind, "Pod"), cmp.Or(target.WorkloadName, pod.GenerateName, pod.Name))
				var refs []events.ObjectRef
				if pod.Name != "" {
					refs = append(refs, events.RefFromPod(&pod))
				}
				c.emitUnsupportedWorkloadWarningOnce(ctx, warnKey, spoofReason, refs...)
			}
			return c.buildSanitizedBypassAdmissionResponseWithReinvoke(&pod, hadIncomingAnnotations, wasInjectedPass1, spoofReason)
		} else if preExistingSM == nil && !recreatedPre && (whDyn != nil || isDryRun) {
			createdSM, ensureErr := c.ensureHibernautFromPod(ctx, target, &pod, isDryRun)
			if ensureErr != nil {
				return &admissionv1.AdmissionResponse{
					Allowed: false,
					Result: &metav1.Status{
						Status:  metav1.StatusFailure,
						Message: fmt.Sprintf("failed to hydrate or ensure companion Hibernaut %s/%s: %v", ns, target.HibernautName, ensureErr),
						Reason:  metav1.StatusReasonInternalError,
						Code:    http.StatusInternalServerError,
					},
				}
			}
			if isDryRun {
				dryRunSM = createdSM
			}
		}
		for wait := 0; wait < 12; wait++ {
			var sm *unstructured.Unstructured
			var err error
			if isDryRun && dryRunSM != nil {
				sm = dryRunSM
			} else if whDyn != nil {
				sm, err = whDyn.Resource(hibernautGVR).Namespace(ns).Get(ctx, target.HibernautName, metav1.GetOptions{})
			} else {
				break
			}
			if err != nil {
				if !apierrors.IsNotFound(err) {
					if wait < 2 && ctx.Err() == nil {
						time.Sleep(25 * time.Millisecond)
						continue
					}
					return &admissionv1.AdmissionResponse{
						Allowed: false,
						Result: &metav1.Status{
							Status:  metav1.StatusFailure,
							Message: fmt.Sprintf("failed to re-fetch companion Hibernaut %s/%s during admission: %v", ns, target.HibernautName, err),
							Reason:  metav1.StatusReasonInternalError,
							Code:    http.StatusInternalServerError,
						},
					}
				}
				break
			}
			if sm == nil {
				break
			}
			matchesOwner, recreatedOwner, spoofReason, oErr := c.evaluateHibernautWorkloadOwnerMatch(ctx, sm, target, &pod)
			if oErr != nil {
				return &admissionv1.AdmissionResponse{
					Allowed: false,
					Result: &metav1.Status{
						Status:  metav1.StatusFailure,
						Message: fmt.Sprintf("failed to verify workload owner chain: %v", oErr),
						Reason:  metav1.StatusReasonInternalError,
						Code:    http.StatusInternalServerError,
					},
				}
			}
			if spoofReason != "" {
				if !isDryRun {
					warnKey := fmt.Sprintf("%s/%s/%s", ns, cmp.Or(target.WorkloadKind, "Pod"), cmp.Or(target.WorkloadName, pod.GenerateName, pod.Name))
					var refs []events.ObjectRef
					if pod.Name != "" {
						refs = append(refs, events.RefFromPod(&pod))
					}
					c.emitUnsupportedWorkloadWarningOnce(ctx, warnKey, spoofReason, refs...)
				}
				return c.buildSanitizedBypassAdmissionResponseWithReinvoke(&pod, hadIncomingAnnotations, wasInjectedPass1, spoofReason)
			}
			if sm.GetDeletionTimestamp() != nil || (!matchesOwner && recreatedOwner) {
				refreshed, rErr := c.resetStaleHibernautForRecreatedWorkload(ctx, sm, target, &pod, isDryRun)
				if rErr != nil {
					return &admissionv1.AdmissionResponse{
						Allowed: false,
						Result: &metav1.Status{
							Status:  metav1.StatusFailure,
							Message: fmt.Sprintf("failed to refresh companion Hibernaut %s/%s: %v", ns, target.HibernautName, rErr),
							Reason:  metav1.StatusReasonInternalError,
							Code:    http.StatusInternalServerError,
						},
					}
				}
				if refreshed == nil {
					return &admissionv1.AdmissionResponse{
						Allowed: false,
						Result: &metav1.Status{
							Status:  metav1.StatusFailure,
							Message: fmt.Sprintf("companion Hibernaut %s/%s unavailable after stale CR reset; retry Pod admission", ns, target.HibernautName),
							Reason:  metav1.StatusReasonInternalError,
							Code:    http.StatusInternalServerError,
						},
					}
				}
				matchesRefreshed, recreatedRefreshed, spoofRefreshed, roErr := c.evaluateHibernautWorkloadOwnerMatch(ctx, refreshed, target, &pod)
				if roErr != nil {
					return &admissionv1.AdmissionResponse{
						Allowed: false,
						Result: &metav1.Status{
							Status:  metav1.StatusFailure,
							Message: fmt.Sprintf("failed to verify refreshed companion Hibernaut %s/%s owner chain: %v", ns, target.HibernautName, roErr),
							Reason:  metav1.StatusReasonInternalError,
							Code:    http.StatusInternalServerError,
						},
					}
				}
				if spoofRefreshed != "" {
					if !isDryRun {
						warnKey := fmt.Sprintf("%s/%s/%s", ns, cmp.Or(target.WorkloadKind, "Pod"), cmp.Or(target.WorkloadName, pod.GenerateName, pod.Name))
						var refs []events.ObjectRef
						if pod.Name != "" {
							refs = append(refs, events.RefFromPod(&pod))
						}
						c.emitUnsupportedWorkloadWarningOnce(ctx, warnKey, spoofRefreshed, refs...)
					}
					return c.buildSanitizedBypassAdmissionResponseWithReinvoke(&pod, hadIncomingAnnotations, wasInjectedPass1, spoofRefreshed)
				}
				if refreshed.GetDeletionTimestamp() != nil || !matchesRefreshed || recreatedRefreshed {
					return &admissionv1.AdmissionResponse{
						Allowed: false,
						Result: &metav1.Status{
							Status:  metav1.StatusFailure,
							Message: fmt.Sprintf("companion Hibernaut %s/%s still terminating or bound to stale owner UID after reset; retry Pod admission", ns, target.HibernautName),
							Reason:  metav1.StatusReasonInternalError,
							Code:    http.StatusInternalServerError,
						},
					}
				}
				sm = refreshed
				if isDryRun {
					dryRunSM = refreshed
				}
			}
			smObj = sm
			smAnns = c.sanitizeTrackingAnnotations(mergeStringMaps(nil, sm.GetAnnotations()))
			phase, _, _ := unstructured.NestedString(sm.Object, "status", "phase")
			inProgressID, _, _ := unstructured.NestedString(sm.Object, "status", "inProgressSnapshotID")
			inProgressBucket, _, _ := unstructured.NestedString(sm.Object, "status", "inProgressSnapshotBucket")
			lastSnapshotID, _, _ := unstructured.NestedString(sm.Object, "status", "lastSnapshotID")
			snapshotBucket, _, _ := unstructured.NestedString(sm.Object, "status", "snapshotBucket")
			previousSnapshotID, _, _ := unstructured.NestedString(sm.Object, "status", "previousSnapshotID")
			previousSnapshotBucket, _, _ := unstructured.NestedString(sm.Object, "status", "previousSnapshotBucket")
			restoreTargetSnapshotID, _, _ := unstructured.NestedString(sm.Object, "status", "restoreTargetSnapshotID")
			exhaustedSnapshotID, _, _ := unstructured.NestedString(sm.Object, "status", "exhaustedSnapshotID")
			antiAffinityRelaxed, _, _ = unstructured.NestedBool(sm.Object, "status", "antiAffinityRelaxed")
			failedRestoreNodes, _, _ = unstructured.NestedStringSlice(sm.Object, "status", "failedRestoreNodes")
			incompatibleRestoreNodes, _, _ = unstructured.NestedStringSlice(sm.Object, "status", "incompatibleRestoreNodes")
			incompatibleAccelerators, _, _ = unstructured.NestedStringSlice(sm.Object, "status", "incompatibleAccelerators")
			preemptedNode, _, _ = unstructured.NestedString(sm.Object, "status", "preemptedNode")
			currentNode, _, _ := unstructured.NestedString(sm.Object, "status", "currentNode")
			fallbackPolicy, _, _ = unstructured.NestedString(sm.Object, "spec", "fallbackPolicy")
			inProgressID = strings.TrimSpace(inProgressID)
			inProgressBucket = strings.TrimSpace(inProgressBucket)
			lastSnapshotID = strings.TrimSpace(lastSnapshotID)
			snapshotBucket = strings.TrimSpace(snapshotBucket)
			previousSnapshotID = strings.TrimSpace(previousSnapshotID)
			previousSnapshotBucket = strings.TrimSpace(previousSnapshotBucket)
			restoreTargetSnapshotID = strings.TrimSpace(restoreTargetSnapshotID)
			exhaustedSnapshotID = strings.TrimSpace(exhaustedSnapshotID)

			effectiveFB := fallbackPolicy
			if pod.Annotations != nil && strings.TrimSpace(pod.Annotations[workload.AnnotationFallbackPolicy]) != "" {
				effectiveFB = strings.TrimSpace(pod.Annotations[workload.AnnotationFallbackPolicy])
			}
			isFailClosed := workload.NormalizeFallbackPolicy(effectiveFB) == workload.FallbackFail

			if phase == "" && !isDryRun {
				if wait < 6 {
					time.Sleep(100 * time.Millisecond)
					continue
				}
				return &admissionv1.AdmissionResponse{
					Allowed: false,
					Result: &metav1.Status{
						Status:  metav1.StatusFailure,
						Message: fmt.Sprintf("Hibernaut CR %s/%s status initialization still in progress; retry Pod admission", ns, target.HibernautName),
						Reason:  metav1.StatusReasonInternalError,
						Code:    http.StatusInternalServerError,
					},
				}
			}
			if phase == "Failed" {
				if isFailClosed {
					failMsg, _, _ := unstructured.NestedString(sm.Object, "status", "message")
					denyMsg := fmt.Sprintf("hibernaut %s/%s is in terminal Failed phase under fallback-policy=Fail; refusing replacement pod creation (%s)",
						ns, target.HibernautName, cmp.Or(strings.TrimSpace(failMsg), "checkpoint or restore failed"))
					c.log.Info("Denied replacement pod admission for terminal Failed Hibernaut with fallback-policy=Fail",
						"namespace", ns, "hibernaut", target.HibernautName, "pod", cmp.Or(pod.Name, pod.GenerateName), "reason", failMsg)
					return &admissionv1.AdmissionResponse{
						Allowed: false,
						Result: &metav1.Status{
							Status:  metav1.StatusFailure,
							Message: denyMsg,
							Reason:  metav1.StatusReasonForbidden,
							Code:    http.StatusForbidden,
						},
					}
				}
				restoreTarget = ""
				restoreBucket = ""
				break
			}
			// Admit replacement Pod immediately in pending-restore mode while the in-progress
			// preemption snapshot streams to GCS so new Spot VM provisioning and container
			// image pulls run 100% in parallel with large multi-GPU checkpoints (>27s)
			// instead of hitting the Kubernetes 30s admission webhook deadline.
			if phase == "Snapshotting" && inProgressID != "" {
				restoreTarget = pendingRestorePrefix + inProgressID
				restoreBucket = cmp.Or(inProgressBucket, c.localBucket, snapshotBucket)
				if preemptedNode == "" {
					preemptedNode = currentNode
				}
				c.log.Info("Admitting replacement Pod in pending-restore mode while snapshot streams in parallel",
					"hibernaut", target.HibernautName, "inProgressSnapshotID", inProgressID, "bucket", restoreBucket, "preemptedNode", preemptedNode)
				break
			}
			if !isDryRun && phase != "Migrating" && phase != "Migrating (ColdRestart)" && c.hasTerminatingPodForMigration(ctx, ns, target.HibernautName) && wait < 11 {
				time.Sleep(200 * time.Millisecond)
				continue
			}
			if lastSnapshotID != "" || previousSnapshotID != "" {
				updatedSM, expired, failClosed, denyMsg := c.expireStaleSnapshotsIfNeeded(ctx, sm, ns, &pod, nil, isDryRun)
				if updatedSM != nil {
					sm = updatedSM
					smObj = sm
					lastSnapshotID, _, _ = unstructured.NestedString(sm.Object, "status", "lastSnapshotID")
					snapshotBucket, _, _ = unstructured.NestedString(sm.Object, "status", "snapshotBucket")
					previousSnapshotID, _, _ = unstructured.NestedString(sm.Object, "status", "previousSnapshotID")
					previousSnapshotBucket, _, _ = unstructured.NestedString(sm.Object, "status", "previousSnapshotBucket")
					restoreTargetSnapshotID, _, _ = unstructured.NestedString(sm.Object, "status", "restoreTargetSnapshotID")
					lastSnapshotID = strings.TrimSpace(lastSnapshotID)
					snapshotBucket = strings.TrimSpace(snapshotBucket)
					previousSnapshotID = strings.TrimSpace(previousSnapshotID)
					previousSnapshotBucket = strings.TrimSpace(previousSnapshotBucket)
					restoreTargetSnapshotID = strings.TrimSpace(restoreTargetSnapshotID)
				}
				if expired {
					if failClosed {
						return &admissionv1.AdmissionResponse{
							Allowed: false,
							Result: &metav1.Status{
								Status:  metav1.StatusFailure,
								Message: denyMsg,
								Reason:  metav1.StatusReasonForbidden,
								Code:    http.StatusForbidden,
							},
						}
					}
					restoreTarget = ""
					restoreBucket = ""
					break
				}
			}
			if restoreTargetSnapshotID != "" && restoreTargetSnapshotID == previousSnapshotID && previousSnapshotID != "" && restoreTargetSnapshotID != exhaustedSnapshotID {
				if c.currentGCSClient() != nil {
					verifyCtx, cancelVerify := context.WithTimeout(ctx, 4*time.Second)
					_, prevBkt, prevOK, prevTransientErr := c.resolveCommittedSnapshotContainerAndBucketWithNSChecked(verifyCtx, ns, sm, previousSnapshotID, containerName, previousSnapshotBucket)
					cancelVerify()
					if prevOK {
						restoreTarget = previousSnapshotID
						restoreBucket = prevBkt
						c.log.Info("Admitting replacement Pod targeting N-1 fallback snapshot",
							"hibernaut", target.HibernautName, "previousSnapshotID", previousSnapshotID, "bucket", prevBkt)
					} else if prevTransientErr != nil {
						c.recordAdmissionSnapshotVerifyFailure(ctx, sm, target, &pod, isDryRun, previousSnapshotID, prevTransientErr)
						msg := fmt.Sprintf("transient %s error verifying N-1 snapshot %s for %s/%s: %v",
							storageLabelForClient(c.currentGCSClient()), previousSnapshotID, ns, target.HibernautName, prevTransientErr)
						return &admissionv1.AdmissionResponse{
							Allowed: false,
							Result: &metav1.Status{
								Status:  metav1.StatusFailure,
								Message: msg,
								Reason:  metav1.StatusReasonInternalError,
								Code:    http.StatusInternalServerError,
							},
						}
					} else if isFailClosed {
						denyMsg := fmt.Sprintf("requested N-1 snapshot %s for %s/%s is uncommitted or corrupted in %s under fallback-policy=Fail; refusing step-0 cold restart",
							previousSnapshotID, ns, target.HibernautName, storageLabelForClient(c.currentGCSClient()))
						c.markHibernautFailedFromAdmission(ctx, sm, target, denyMsg, isDryRun)
						return &admissionv1.AdmissionResponse{
							Allowed: false,
							Result: &metav1.Status{
								Status:  metav1.StatusFailure,
								Message: denyMsg,
								Reason:  metav1.StatusReasonForbidden,
								Code:    http.StatusForbidden,
							},
						}
					} else {
						c.log.Info("Requested N-1 restoreTargetSnapshotID is not committed in GCS; omitting restore-from",
							"hibernaut", target.HibernautName, "previousSnapshotID", previousSnapshotID)
					}
				} else {
					restoreTarget = previousSnapshotID
					restoreBucket = previousSnapshotBucket
				}
				break
			}
			if exhaustedSnapshotID != "" && (exhaustedSnapshotID == lastSnapshotID || (restoreTargetSnapshotID != "" && exhaustedSnapshotID == restoreTargetSnapshotID)) {
				if isFailClosed {
					denyMsg := fmt.Sprintf("hibernaut %s/%s exhausted restore retries for snapshot %s under fallback-policy=Fail; refusing step-0 cold restart",
						ns, target.HibernautName, exhaustedSnapshotID)
					c.markHibernautFailedFromAdmission(ctx, sm, target, denyMsg, isDryRun)
					return &admissionv1.AdmissionResponse{
						Allowed: false,
						Result: &metav1.Status{
							Status:  metav1.StatusFailure,
							Message: denyMsg,
							Reason:  metav1.StatusReasonForbidden,
							Code:    http.StatusForbidden,
						},
					}
				}
				c.log.Info("Admitting replacement Pod in ColdRestart step-0 mode after snapshot retries exhausted while retaining snapshots in GCS",
					"hibernaut", target.HibernautName, "exhaustedSnapshotID", exhaustedSnapshotID)
				restoreTarget = ""
				restoreBucket = ""
				break
			}
			if lastSnapshotID != "" {
				if c.currentGCSClient() != nil {
					verifyCtx, cancelVerify := context.WithTimeout(ctx, 4*time.Second)
					_, verifiedBkt, ok, lastTransientErr := c.resolveCommittedSnapshotContainerAndBucketWithNSChecked(verifyCtx, ns, sm, lastSnapshotID, containerName, snapshotBucket)
					cancelVerify()
					if ok {
						restoreBucket = verifiedBkt
					} else if lastTransientErr != nil {
						c.recordAdmissionSnapshotVerifyFailure(ctx, sm, target, &pod, isDryRun, lastSnapshotID, lastTransientErr)
						msg := fmt.Sprintf("transient %s error verifying snapshot %s for %s/%s: %v",
							storageLabelForClient(c.currentGCSClient()), lastSnapshotID, ns, target.HibernautName, lastTransientErr)
						return &admissionv1.AdmissionResponse{
							Allowed: false,
							Result: &metav1.Status{
								Status:  metav1.StatusFailure,
								Message: msg,
								Reason:  metav1.StatusReasonInternalError,
								Code:    http.StatusInternalServerError,
							},
						}
					} else {
						c.log.Info("Webhook detected uncommitted or corrupt lastSnapshotID; checking previousSnapshotID for rollback",
							"hibernaut", target.HibernautName, "uncommittedSnapshot", lastSnapshotID, "previousSnapshot", previousSnapshotID)
						if previousSnapshotID != "" {
							prevCtx, cancelPrev := context.WithTimeout(ctx, 4*time.Second)
							_, prevBkt, prevOK, prevTransientErr := c.resolveCommittedSnapshotContainerAndBucketWithNSChecked(prevCtx, ns, sm, previousSnapshotID, containerName, previousSnapshotBucket)
							cancelPrev()
							if prevTransientErr != nil {
								c.recordAdmissionSnapshotVerifyFailure(ctx, sm, target, &pod, isDryRun, previousSnapshotID, prevTransientErr)
								msg := fmt.Sprintf("transient %s error verifying N-1 fallback snapshot %s for %s/%s: %v",
									storageLabelForClient(c.currentGCSClient()), previousSnapshotID, ns, target.HibernautName, prevTransientErr)
								return &admissionv1.AdmissionResponse{
									Allowed: false,
									Result: &metav1.Status{
										Status:  metav1.StatusFailure,
										Message: msg,
										Reason:  metav1.StatusReasonInternalError,
										Code:    http.StatusInternalServerError,
									},
								}
							}
							if prevOK {
								c.log.Info("Webhook rolling back replacement Pod to verified previousSnapshotID",
									"hibernaut", target.HibernautName, "rollbackSnapshot", previousSnapshotID, "bucket", prevBkt)
								lastSnapshotID = previousSnapshotID
								restoreBucket = prevBkt
							} else {
								lastSnapshotID = ""
							}
						} else {
							lastSnapshotID = ""
						}
						if lastSnapshotID == "" && isFailClosed {
							denyMsg := fmt.Sprintf("snapshot for %s/%s is missing, uncommitted, or corrupted in %s under fallback-policy=Fail; refusing step-0 cold restart",
								ns, target.HibernautName, storageLabelForClient(c.currentGCSClient()))
							c.markHibernautFailedFromAdmission(ctx, sm, target, denyMsg, isDryRun)
							return &admissionv1.AdmissionResponse{
								Allowed: false,
								Result: &metav1.Status{
									Status:  metav1.StatusFailure,
									Message: denyMsg,
									Reason:  metav1.StatusReasonForbidden,
									Code:    http.StatusForbidden,
								},
							}
						}
					}
				} else {
					restoreBucket = snapshotBucket
				}
				restoreTarget = lastSnapshotID
			}
			break
		}
	}

	if restoreBucket != "" && len(c.allowedBuckets()) > 0 && !c.isAllowedBucket(restoreBucket) {
		c.log.Info("Ignoring unallowlisted restoreBucket on Hibernaut status", "bucket", restoreBucket)
		restoreBucket = ""
	}

	if pod.Annotations != nil && strings.TrimSpace(pod.Annotations[workload.AnnotationFallbackPolicy]) != "" {
		fallbackPolicy = strings.TrimSpace(pod.Annotations[workload.AnnotationFallbackPolicy])
	}
	fallbackPolicy = workload.NormalizeFallbackPolicy(fallbackPolicy)

	// Task 2.6: CuInterpose is automatically enabled whenever nvidia.com/gpu >= 1 and off for CPU-only pods.
	cuInterpose := workload.PodRequestsGPUs(&pod)
	entrypointOnly := len(pod.Spec.Containers) > 0 && len(pod.Spec.Containers[0].Command) == 0

	var admissionWarnings []string
	var tightMemAdvisory string
	if cuInterpose {
		if len(pod.Spec.Containers) > 1 && workload.ContainerGPUCount(&pod.Spec.Containers[0]) == 0 {
			c0Msg := fmt.Sprintf("Pod defines %d containers and containers[0] (%q) requests 0 nvidia.com/gpu while secondary container(s) request GPUs; Hibernaut checkpoints containers[0], so place the GPU container first in spec.containers",
				len(pod.Spec.Containers), pod.Spec.Containers[0].Name)
			admissionWarnings = append(admissionWarnings, c0Msg)
			if !isDryRun && c.canEmitEvents() {
				warnKey := fmt.Sprintf("container-zero-nogpu:%s/%s", ns, cmp.Or(target.HibernautName, pod.GenerateName, pod.Name, "pod"))
				if c.allowRateLimitedWarning(warnKey, 10*time.Minute) {
					var refs []events.ObjectRef
					if smObj != nil {
						refs = append(refs, events.RefFromUnstructured(smObj, "hibernaut.gke.io/v1alpha1", "Hibernaut"))
					}
					if pod.Name != "" {
						refs = append(refs, events.RefFromPod(&pod))
					}
					c.emitEvent(ctx, corev1.EventTypeWarning, events.ReasonContainerZeroNoGPU, c0Msg, refs...)
				}
			}
		}
		if tight, msg := inspectTightMemoryLimitAdvisory(&pod); tight {
			tightMemAdvisory = msg
			admissionWarnings = append(admissionWarnings, msg)
			if !isDryRun {
				warnKey := fmt.Sprintf("%s/%s", ns, cmp.Or(target.HibernautName, pod.GenerateName, pod.Name, "pod"))
				var refs []events.ObjectRef
				if smObj != nil {
					refs = append(refs, events.RefFromUnstructured(smObj, "hibernaut.gke.io/v1alpha1", "Hibernaut"))
				}
				if pod.Name != "" {
					refs = append(refs, events.RefFromPod(&pod))
				}
				c.emitMemoryLimitAdvisoryOnce(ctx, warnKey, msg, refs...)
			}
		}
	}
	if !c.stateBucketExplicit {
		var smLabels map[string]string
		if smObj != nil {
			smLabels = smObj.GetLabels()
		}
		if optedIn, trigger := hasCrossClusterOrStockoutOptIn(mergeStringMaps(smLabels, pod.Labels), mergeStringMaps(smAnns, pod.Annotations)); optedIn {
			admissionWarnings = append(admissionWarnings, c.crossClusterBucketUnsetMessage(trigger))
			if !isDryRun {
				warnKey := fmt.Sprintf("%s/%s", ns, cmp.Or(target.HibernautName, pod.GenerateName, pod.Name, "pod"))
				var refs []events.ObjectRef
				if smObj != nil && smObj.GetUID() != "" {
					refs = append(refs, events.RefFromUnstructured(smObj, "hibernaut.gke.io/v1alpha1", "Hibernaut"))
				}
				if pod.Name != "" {
					refs = append(refs, events.RefFromPod(&pod))
				}
				if len(refs) == 0 && smObj != nil {
					refs = append(refs, events.RefFromUnstructured(smObj, "hibernaut.gke.io/v1alpha1", "Hibernaut"))
				}
				c.emitCrossClusterBucketUnsetOnce(ctx, warnKey, trigger, refs...)
			}
		}
	}

	if len(c.agentNodeSelector) > 0 && pod.Spec.NodeSelector != nil {
		for k, reqVal := range c.agentNodeSelector {
			if existingVal, exists := pod.Spec.NodeSelector[k]; exists && existingVal != reqVal {
				msg := fmt.Sprintf("Pod nodeSelector %s=%q conflicts with Hibernaut agent.nodeSelector %s=%q", k, existingVal, k, reqVal)
				return &admissionv1.AdmissionResponse{
					Allowed: false,
					Result: &metav1.Status{
						Status:  metav1.StatusFailure,
						Message: msg,
						Reason:  metav1.StatusReasonForbidden,
						Code:    http.StatusForbidden,
					},
				}
			}
		}
	}

	var ops []patchOp

	stripSpoofedLabels := req.Operation == "" || req.Operation == admissionv1.Create
	lbls := make(map[string]string, len(pod.Labels)+1)
	labelsChanged := false
	for k, v := range pod.Labels {
		if stripSpoofedLabels && strings.HasPrefix(k, "hibernaut.gke.io/") && !isAllowedUserPodLabel(k) {
			labelsChanged = true
			continue
		}
		lbls[k] = v
	}
	if hasTarget && target.HibernautName != "" {
		if lbls[workload.LabelMigration] != target.HibernautName {
			labelsChanged = true
		}
		lbls[workload.LabelMigration] = target.HibernautName
	}
	if labelsChanged {
		lblOp := "replace"
		if pod.Labels == nil {
			lblOp = "add"
		}
		ops = append(ops, patchOp{Op: lblOp, Path: "/metadata/labels", Value: lbls})
	}

	anns := make(map[string]string, len(pod.Annotations)+8)
	for _, k := range perfFeatureAnnotationKeys() {
		if v := strings.TrimSpace(smAnns[k]); v != "" {
			anns[k] = v
		}
	}
	for k, v := range pod.Annotations {
		anns[k] = v
	}
	anns[workload.AnnotationFallbackPolicy] = fallbackPolicy
	if hasTarget {
		anns["hibernaut.gke.io/migration-name"] = target.HibernautName
		anns[workload.AnnotationWorkloadKey] = target.LogicalKey
	}
	if restoreTarget != "" {
		anns[annRestoreFrom] = restoreTarget
		if restoreBucket != "" {
			// Always enforce the verified checkpoint bucket on restore;
			// never let a user-supplied snapshot-bucket override restoreBucket.
			anns[annSnapshotBucket] = restoreBucket
		}
	}
	if cuInterpose {
		anns[podcontract.CuInterposeAnnotation] = "enabled"
		if tightMemAdvisory != "" {
			anns[annMemoryLimitAdvisory] = tightMemAdvisory
		}
	}
	if entrypointOnly {
		anns["hibernaut.gke.io/entrypoint-container"] = "true"
	}
	smForToken := cmp.Or(target.HibernautName, pod.Name, pod.GenerateName, "standalone")
	randNonce, nErr := internalauth.GenerateRandomHex(16)
	if nErr != nil || randNonce == "" {
		randNonce = fmt.Sprintf("nonce-%d", time.Now().UnixNano())
	}
	prestopNonce := internalauth.SignPass1ReinvocationNonce(
		c.effectivePass1SigningKey(),
		c.now().Unix(),
		randNonce,
		ns,
		pod.Name,
		pod.GenerateName,
		entrypointOnly,
	)
	if prestopNonce == "" {
		prestopNonce = randNonce
	}
	anns[internalauth.AnnPrestopNonce] = prestopNonce
	var prestopToken string
	if prestopKey := c.currentPrestopHMACKey(); len(prestopKey) > 0 {
		prestopToken = internalauth.ComputePrestopToken(prestopKey, ns, smForToken, prestopNonce)
		if prestopToken != "" {
			anns[internalauth.AnnPrestopAuth] = internalauth.PrestopAuthHMACV1
		}
	}
	anns["hibernaut.gke.io/injected"] = "true"
	annOp := "replace"
	if !hadIncomingAnnotations {
		annOp = "add"
	}
	ops = append(ops, patchOp{Op: annOp, Path: "/metadata/annotations", Value: anns})

	// Ensure at least 180s terminationGracePeriodSeconds so Kueue priority preemption
	// (API-initiated pod deletion) gives preStop enough headroom for max-VRAM 8-GPU checkpoints.
	grace := int64(180)
	if pod.Spec.TerminationGracePeriodSeconds != nil && *pod.Spec.TerminationGracePeriodSeconds > grace {
		grace = *pod.Spec.TerminationGracePeriodSeconds
	}
	graceOp := "replace"
	if pod.Spec.TerminationGracePeriodSeconds == nil {
		graceOp = "add"
	}
	ops = append(ops, patchOp{Op: graceOp, Path: "/spec/terminationGracePeriodSeconds", Value: grace})

	secCtx := pod.Spec.SecurityContext
	if secCtx == nil {
		secCtx = &corev1.PodSecurityContext{}
	}
	hasCustomLocalhostSeccomp := secCtx.SeccompProfile != nil &&
		secCtx.SeccompProfile.Type == corev1.SeccompProfileTypeLocalhost &&
		secCtx.SeccompProfile.LocalhostProfile != nil &&
		strings.TrimSpace(*secCtx.SeccompProfile.LocalhostProfile) != ""
	if !hasCustomLocalhostSeccomp {
		secCtx.SeccompProfile = &corev1.SeccompProfile{
			Type:             corev1.SeccompProfileTypeLocalhost,
			LocalhostProfile: ptr.To(internalauth.SeccompProfileRelPath),
		}
	}
	secOp := "replace"
	if pod.Spec.SecurityContext == nil {
		secOp = "add"
	}
	ops = append(ops, patchOp{Op: secOp, Path: "/spec/securityContext", Value: secCtx})

	volumes := pod.Spec.Volumes
	hasControlVol := false
	hasDshmVol := false
	hasSnapshotCudaVol := false
	existingVolNames := make(map[string]bool, len(volumes)+4)
	for _, v := range volumes {
		existingVolNames[v.Name] = true
		switch v.Name {
		case "snapshot-control":
			hasControlVol = true
		case "dshm":
			hasDshmVol = true
		case "snapshot-cuda":
			hasSnapshotCudaVol = true
		}
	}
	if !hasControlVol {
		volumes = append(volumes, corev1.Volume{
			Name: "snapshot-control",
			VolumeSource: corev1.VolumeSource{
				EmptyDir: &corev1.EmptyDirVolumeSource{
					Medium: corev1.StorageMediumMemory,
				},
			},
		})
	}
	if !hasDshmVol {
		volumes = append(volumes, corev1.Volume{
			Name: "dshm",
			VolumeSource: corev1.VolumeSource{
				EmptyDir: &corev1.EmptyDirVolumeSource{
					Medium: corev1.StorageMediumMemory,
				},
			},
		})
	}
	if cuInterpose && restoreTarget == "" && !hasSnapshotCudaVol {
		volumes = append(volumes, corev1.Volume{
			Name: "snapshot-cuda",
			VolumeSource: corev1.VolumeSource{
				EmptyDir: &corev1.EmptyDirVolumeSource{
					Medium: corev1.StorageMediumMemory,
				},
			},
		})
	}
	for i := range pod.Spec.Containers {
		roRoot := false
		if pod.Spec.Containers[i].SecurityContext != nil && pod.Spec.Containers[i].SecurityContext.ReadOnlyRootFilesystem != nil {
			roRoot = *pod.Spec.Containers[i].SecurityContext.ReadOnlyRootFilesystem
		}
		if !roRoot {
			continue
		}
		hasTmp := false
		hasCriuWork := false
		for _, m := range pod.Spec.Containers[i].VolumeMounts {
			switch strings.TrimRight(strings.TrimSpace(m.MountPath), "/") {
			case "/tmp":
				hasTmp = true
			case "/var/criu-work":
				hasCriuWork = true
			}
		}
		tmpVolName := workload.HibernautTmpVolumeName(i)
		if !hasTmp && !existingVolNames[tmpVolName] {
			existingVolNames[tmpVolName] = true
			volumes = append(volumes, corev1.Volume{
				Name: tmpVolName,
				VolumeSource: corev1.VolumeSource{
					EmptyDir: &corev1.EmptyDirVolumeSource{},
				},
			})
		}
		criuWorkVolName := workload.HibernautCriuWorkVolumeName(i)
		if !hasCriuWork && !existingVolNames[criuWorkVolName] {
			existingVolNames[criuWorkVolName] = true
			volumes = append(volumes, corev1.Volume{
				Name: criuWorkVolName,
				VolumeSource: corev1.VolumeSource{
					EmptyDir: &corev1.EmptyDirVolumeSource{},
				},
			})
		}
	}
	volOp := "replace"
	if len(pod.Spec.Volumes) == 0 {
		volOp = "add"
	}
	ops = append(ops, patchOp{Op: volOp, Path: "/spec/volumes", Value: volumes})

	containers := pod.Spec.Containers
	if len(containers) > 0 {
		for i := range containers {
			// X-SECCOMP-1: Rewrite container-level RuntimeDefault seccomp to hibernaut-runtime-default.json
			// so container-level seccomp cannot override pod-level io_uring and AMX protections.
			if containers[i].SecurityContext != nil &&
				containers[i].SecurityContext.SeccompProfile != nil &&
				containers[i].SecurityContext.SeccompProfile.Type == corev1.SeccompProfileTypeRuntimeDefault {
				scCopy := containers[i].SecurityContext.DeepCopy()
				scCopy.SeccompProfile = &corev1.SeccompProfile{
					Type:             corev1.SeccompProfileTypeLocalhost,
					LocalhostProfile: ptr.To(internalauth.SeccompProfileRelPath),
				}
				containers[i].SecurityContext = scCopy
			}
			// (c) / Ensure isolated per-container writable /tmp and /var/criu-work
			// emptyDir mounts when readOnlyRootFilesystem is enabled (never shared across containers).
			roRoot := false
			if containers[i].SecurityContext != nil && containers[i].SecurityContext.ReadOnlyRootFilesystem != nil {
				roRoot = *containers[i].SecurityContext.ReadOnlyRootFilesystem
			}
			if roRoot {
				hasTmp := false
				hasCriuWork := false
				for _, m := range containers[i].VolumeMounts {
					switch strings.TrimRight(strings.TrimSpace(m.MountPath), "/") {
					case "/tmp":
						hasTmp = true
					case "/var/criu-work":
						hasCriuWork = true
					}
				}
				if !hasTmp {
					containers[i].VolumeMounts = append(containers[i].VolumeMounts, corev1.VolumeMount{
						Name:      workload.HibernautTmpVolumeName(i),
						MountPath: "/tmp",
					})
				}
				if !hasCriuWork {
					containers[i].VolumeMounts = append(containers[i].VolumeMounts, corev1.VolumeMount{
						Name:      workload.HibernautCriuWorkVolumeName(i),
						MountPath: "/var/criu-work",
					})
				}
			}
		}
		hasControlMount := false
		hasShmMount := false
		hasCudaMount := false
		for _, m := range containers[0].VolumeMounts {
			if m.MountPath == "/snapshot-control" {
				hasControlMount = true
			}
			if m.MountPath == "/dev/shm" {
				hasShmMount = true
			}
			if m.MountPath == podcontract.CuInterposeMountPath {
				hasCudaMount = true
			}
		}
		if !hasControlMount {
			containers[0].VolumeMounts = append(containers[0].VolumeMounts, corev1.VolumeMount{
				Name:      "snapshot-control",
				MountPath: "/snapshot-control",
			})
		}
		if !hasShmMount {
			containers[0].VolumeMounts = append(containers[0].VolumeMounts, corev1.VolumeMount{
				Name:      "dshm",
				MountPath: "/dev/shm",
			})
		}
		if cuInterpose && restoreTarget == "" && !hasCudaMount {
			containers[0].VolumeMounts = append(containers[0].VolumeMounts, corev1.VolumeMount{
				Name:      "snapshot-cuda",
				MountPath: podcontract.CuInterposeMountPath,
				ReadOnly:  true,
			})
		}

		defaultEnvs := []corev1.EnvVar{
			{Name: podcontract.SnapshotControlDirEnv, Value: podcontract.SnapshotControlMountPath},
			{Name: "HIBERNAUT_ABSORB_SIGTERM", Value: "1"},
		}
		if cuInterpose {
			cuEnvs := []corev1.EnvVar{
				{Name: "NCCL_NVLS_ENABLE", Value: "0"},
				{Name: "NCCL_SOCKET_IFNAME", Value: "lo"},
				{Name: "GLOO_SOCKET_IFNAME", Value: "lo"},
			}
			if parseControllerBool(anns[annCuInterposeCarriersForAll], c.cuInterposeCarriersForAll) {
				cuEnvs = append(cuEnvs, corev1.EnvVar{Name: "CUINTERPOSE_CARRIERS_FOR_ALL", Value: "1"})
			}
			for _, tuneKey := range []string{"CUINTERPOSE_SIDECAR_WINDOW_MIB", "CUINTERPOSE_DMA_STREAMS", "CUINTERPOSE_CARRIER_MIN_BYTES"} {
				if tv := strings.TrimSpace(os.Getenv(tuneKey)); tv != "" {
					cuEnvs = append(cuEnvs, corev1.EnvVar{Name: tuneKey, Value: tv})
				}
			}
			defaultEnvs = append(defaultEnvs, cuEnvs...)
		}

		if len(containers[0].Command) > 0 {
			coldStartCmd := append(append([]string(nil), containers[0].Command...), containers[0].Args...)
			if cuInterpose {
				prefix := podcontract.CuInterposeLauncherPrefix()
				if len(coldStartCmd) < len(prefix) || !slices.Equal(coldStartCmd[:len(prefix)], prefix) {
					coldStartCmd = append(prefix, coldStartCmd...)
				}
			}
			if coldCmdJSON, err := json.Marshal(coldStartCmd); err == nil {
				defaultEnvs = append(defaultEnvs, corev1.EnvVar{
					Name:  podcontract.ColdRestartCommandEnv,
					Value: string(coldCmdJSON),
				})
			}
		} else if len(containers[0].Args) > 0 {
			if origArgsJSON, err := json.Marshal(containers[0].Args); err == nil {
				defaultEnvs = append(defaultEnvs, corev1.EnvVar{
					Name:  workload.OriginalArgsEnv,
					Value: string(origArgsJSON),
				})
			}
		}

		for _, de := range defaultEnvs {
			found := false
			for _, existing := range containers[0].Env {
				if existing.Name == de.Name {
					found = true
					break
				}
			}
			if !found {
				containers[0].Env = append(containers[0].Env, de)
			}
		}

		q := url.Values{}
		q.Set("ns", ns)
		if hasTarget {
			q.Set("sm", target.HibernautName)
		} else {
			q.Set("sm", smForToken)
		}
		if pod.Name != "" {
			q.Set("pod", pod.Name)
		}
		var preservedPostStart *corev1.LifecycleHandler
		if restoreTarget == "" && containers[0].Lifecycle != nil && containers[0].Lifecycle.PostStart != nil {
			preservedPostStart = containers[0].Lifecycle.PostStart.DeepCopy()
		}
		hadUserPreStop := containers[0].Lifecycle != nil &&
			containers[0].Lifecycle.PreStop != nil &&
			!isHibernautPreStopHandler(containers[0].Lifecycle.PreStop)
		var prestopHeaders []corev1.HTTPHeader
		if prestopToken != "" {
			prestopHeaders = []corev1.HTTPHeader{
				{Name: internalauth.HeaderPrestopToken, Value: prestopToken},
			}
		}
		containers[0].Lifecycle = &corev1.Lifecycle{
			PostStart: preservedPostStart,
			PreStop: &corev1.LifecycleHandler{
				HTTPGet: &corev1.HTTPGetAction{
					Host:        "127.0.0.1",
					Port:        intstr.FromInt32(18443),
					Path:        "/prestop?" + q.Encode(),
					Scheme:      corev1.URISchemeHTTP,
					HTTPHeaders: prestopHeaders,
				},
			},
		}

		advisoryRefs := func() []events.ObjectRef {
			var refs []events.ObjectRef
			if smObj != nil {
				refs = append(refs, events.RefFromUnstructured(smObj, "hibernaut.gke.io/v1alpha1", "Hibernaut"))
			}
			if ownerRef := resolvePodPrimaryOwnerObjectRef(&pod, ns); ownerRef.Name != "" {
				refs = append(refs, ownerRef)
			}
			if pod.Name != "" {
				refs = append(refs, events.RefFromPod(&pod))
			}
			return refs
		}
		if hadUserPreStop {
			preStopMsg := fmt.Sprintf("Container %q previously defined a custom lifecycle.preStop hook, which Hibernaut replaced with its Spot preemption checkpoint trigger (/prestop on 127.0.0.1:18443)", containers[0].Name)
			admissionWarnings = append(admissionWarnings, preStopMsg)
			if !isDryRun && c.canEmitEvents() {
				warnKey := fmt.Sprintf("prestop-overwritten:%s/%s", ns, cmp.Or(target.HibernautName, pod.GenerateName, pod.Name, "pod"))
				if c.allowRateLimitedWarning(warnKey, 10*time.Minute) {
					c.emitEvent(ctx, corev1.EventTypeWarning, events.ReasonPreStopHookOverwritten, preStopMsg, advisoryRefs()...)
				}
			}
		}
		if execProbeContainer := findFirstExecProbeContainer(containers, pod.Spec.InitContainers); execProbeContainer != "" {
			probeMsg := fmt.Sprintf("Container %q defines an exec probe (livenessProbe, readinessProbe, or startupProbe); after CRIU warm restore, kubelet exec probes run in a fresh container child process outside the restored CUDA/LD_PRELOAD state (prefer HTTP/TCP probes where possible)", execProbeContainer)
			if !isDryRun && c.canEmitEvents() {
				warnKey := fmt.Sprintf("exec-probe-note:%s/%s", ns, cmp.Or(target.HibernautName, pod.GenerateName, pod.Name, "pod"))
				if c.allowRateLimitedWarning(warnKey, 10*time.Minute) {
					c.emitEvent(ctx, corev1.EventTypeWarning, events.ReasonExecProbeNamespaceNote, probeMsg, advisoryRefs()...)
				}
			}
		}

		if restoreTarget != "" {
			containers[0].Command = []string{"/snapshot-control/snapshot-restore-proxy"}
			containers[0].Args = nil
			if execProbeWarn := extendContainerProbesForWarmRestore(&containers[0], minRestoreStartupWindowSec); execProbeWarn != "" {
				admissionWarnings = append(admissionWarnings, execProbeWarn)
				if !isDryRun && c.canEmitEvents() {
					warnKey := fmt.Sprintf("restore-exec-probe:%s/%s", ns, cmp.Or(target.HibernautName, pod.GenerateName, pod.Name, "pod"))
					if c.allowRateLimitedWarning(warnKey, 10*time.Minute) {
						var refs []events.ObjectRef
						if smObj != nil {
							refs = append(refs, events.RefFromUnstructured(smObj, "hibernaut.gke.io/v1alpha1", "Hibernaut"))
						}
						if pod.Name != "" {
							refs = append(refs, events.RefFromPod(&pod))
						}
						c.emitEvent(ctx, corev1.EventTypeWarning, events.ReasonRestoreExecProbeWarning, execProbeWarn, refs...)
					}
				}
			}
		} else if cuInterpose {
			if len(containers[0].Command) > 0 {
				prefix := podcontract.CuInterposeLauncherPrefix()
				if len(containers[0].Command) < len(prefix) || !slices.Equal(containers[0].Command[:len(prefix)], prefix) {
					containers[0].Command = append(prefix, containers[0].Command...)
				}
			} else {
				// ENTRYPOINT-only container (such as a PyTorch image without explicit command):
				// inject LD_PRELOAD directly while preserving the image's native ENTRYPOINT and Args.
				containers[0].Env = prependLDPreload(containers[0].Env, podcontract.CuInterposeLibraryPath)
			}
		}
		ops = append(ops, patchOp{Op: "replace", Path: "/spec/containers", Value: containers})
	}

	initImg := cmp.Or(strings.TrimSpace(c.initImage), defaultHibernautInitImage)
	initSecCtx := buildInjectedInitSecurityContext(pod.Spec.SecurityContext)
	baseInitContainers := filterOutHibernautInitContainers(pod.Spec.InitContainers)
	for i := range baseInitContainers {
		// Rewrite RuntimeDefault seccomp on native sidecar initContainers
		// (restartPolicy == Always) to hibernaut-runtime-default.json so sidecar
		// containers cannot bypass pod-level io_uring and AMX protections.
		if baseInitContainers[i].RestartPolicy != nil &&
			*baseInitContainers[i].RestartPolicy == corev1.ContainerRestartPolicyAlways &&
			baseInitContainers[i].SecurityContext != nil &&
			baseInitContainers[i].SecurityContext.SeccompProfile != nil &&
			baseInitContainers[i].SecurityContext.SeccompProfile.Type == corev1.SeccompProfileTypeRuntimeDefault {
			scCopy := baseInitContainers[i].SecurityContext.DeepCopy()
			scCopy.SeccompProfile = &corev1.SeccompProfile{
				Type:             corev1.SeccompProfileTypeLocalhost,
				LocalhostProfile: ptr.To(internalauth.SeccompProfileRelPath),
			}
			baseInitContainers[i].SecurityContext = scCopy
		}
	}
	if restoreTarget == "" {
		initContainers := baseInitContainers
		if cuInterpose {
			initContainers = append([]corev1.Container{
				{
					Name:            "hibernaut-cuinterpose-init",
					Image:           initImg,
					ImagePullPolicy: corev1.PullIfNotPresent,
					SecurityContext: initSecCtx,
					Command: []string{
						"/bin/sh",
						"-c",
						`chmod 0755 /snapshot-control 2>/dev/null || true; chmod 0755 /tmp/snapshot-cuda 2>/dev/null || true; for b in cuinterpose-launch libcuinterpose.so libcuinterpose_core.so; do rm -f "/tmp/snapshot-cuda/.$b.tmp" && cp -f "/snapshot-binaries/snapshot-cuda/$b" "/tmp/snapshot-cuda/.$b.tmp" && if [ "$b" = "cuinterpose-launch" ]; then chmod 0755 "/tmp/snapshot-cuda/.$b.tmp"; else chmod 0644 "/tmp/snapshot-cuda/.$b.tmp"; fi && mv -f "/tmp/snapshot-cuda/.$b.tmp" "/tmp/snapshot-cuda/$b" || exit 1; done && /tmp/snapshot-cuda/cuinterpose-launch --library /tmp/snapshot-cuda/libcuinterpose.so -- /bin/true && rm -f /snapshot-control/.restore-complete.tmp && printf 'pid=1\n' > /snapshot-control/.restore-complete.tmp && chmod 0644 /snapshot-control/.restore-complete.tmp && mv -f /snapshot-control/.restore-complete.tmp /snapshot-control/restore-complete`,
					},
					VolumeMounts: []corev1.VolumeMount{
						{Name: "snapshot-cuda", MountPath: podcontract.CuInterposeMountPath},
						{Name: "snapshot-control", MountPath: "/snapshot-control"},
					},
				},
			}, initContainers...)
		} else {
			initContainers = append([]corev1.Container{
				{
					Name:            "hibernaut-control-init",
					Image:           initImg,
					ImagePullPolicy: corev1.PullIfNotPresent,
					SecurityContext: initSecCtx,
					Command: []string{
						"/bin/sh",
						"-c",
						`chmod 0755 /snapshot-control 2>/dev/null || true; rm -f /snapshot-control/.restore-complete.tmp && printf 'pid=1\n' > /snapshot-control/.restore-complete.tmp && chmod 0644 /snapshot-control/.restore-complete.tmp && mv -f /snapshot-control/.restore-complete.tmp /snapshot-control/restore-complete`,
					},
					VolumeMounts: []corev1.VolumeMount{
						{Name: "snapshot-control", MountPath: "/snapshot-control"},
					},
				},
			}, initContainers...)
		}
		initOp := "replace"
		if len(pod.Spec.InitContainers) == 0 && !wasInjectedPass1 {
			initOp = "add"
		}
		ops = append(ops, patchOp{Op: initOp, Path: "/spec/initContainers", Value: initContainers})
	} else {
		initContainers := baseInitContainers
		initContainers = append([]corev1.Container{
			{
				Name:            "hibernaut-restore-init",
				Image:           initImg,
				ImagePullPolicy: corev1.PullIfNotPresent,
				SecurityContext: initSecCtx,
				Command: []string{
					"/bin/sh",
					"-c",
					`chmod 0755 /snapshot-control 2>/dev/null || true; rm -f /snapshot-control/.snapshot-restore-proxy.tmp && cp -f /snapshot-binaries/snapshot-restore-proxy /snapshot-control/.snapshot-restore-proxy.tmp && chmod 0755 /snapshot-control/.snapshot-restore-proxy.tmp && mv -f /snapshot-control/.snapshot-restore-proxy.tmp /snapshot-control/snapshot-restore-proxy && rm -f /snapshot-control/restore-complete /snapshot-control/restore-failed`,
				},
				VolumeMounts: []corev1.VolumeMount{
					{Name: "snapshot-control", MountPath: "/snapshot-control"},
				},
			},
		}, initContainers...)
		initOp := "replace"
		if len(pod.Spec.InitContainers) == 0 && !wasInjectedPass1 {
			initOp = "add"
		}
		ops = append(ops, patchOp{Op: initOp, Path: "/spec/initContainers", Value: initContainers})
	}

	var extraPreferredTerms []corev1.PreferredSchedulingTerm
	if c.capacityAdvisor != nil {
		extraPreferredTerms = append(extraPreferredTerms, c.capacityAdvisor.PreferredZoneTermsForPod(ctx, &pod)...)
	}
	var softAvoidCandidates []string
	if !antiAffinityRelaxed {
		softAvoidCandidates = append(softAvoidCandidates, preemptedNode)
		softAvoidCandidates = append(softAvoidCandidates, failedRestoreNodes...)
	}
	var requiredAvoidNodes []string
	var requiredAvoidAccels []string
	if restoreTarget != "" {
		// Keep incompatibleRestoreNodes and incompatibleAccelerators hard-avoided in
		// RequiredDuringSchedulingIgnoredDuringExecution even when antiAffinityRelaxed == true.
		requiredAvoidNodes = dedupTrimmedStrings(incompatibleRestoreNodes...)
		requiredAvoidAccels = dedupTrimmedStrings(incompatibleAccelerators...)
	}
	preferredAvoidNodes := dedupTrimmedStrings(softAvoidCandidates...)
	if len(preferredAvoidNodes) > 0 {
		extraPreferredTerms = append(extraPreferredTerms, corev1.PreferredSchedulingTerm{
			Weight: 100,
			Preference: corev1.NodeSelectorTerm{
				MatchExpressions: []corev1.NodeSelectorRequirement{
					{
						Key:      "kubernetes.io/hostname",
						Operator: corev1.NodeSelectorOpNotIn,
						Values:   preferredAvoidNodes,
					},
				},
			},
		})
	}
	verifiedCC, ccWarnings := c.inspectPodComputeClass(ctx, &pod, smObj, isDryRun)
	if len(ccWarnings) > 0 {
		admissionWarnings = append(admissionWarnings, ccWarnings...)
	}
	var requiredMatchExprs []corev1.NodeSelectorRequirement
	if len(c.agentNodeSelector) > 0 && !verifiedCC {
		selKeys := make([]string, 0, len(c.agentNodeSelector))
		for k := range c.agentNodeSelector {
			selKeys = append(selKeys, k)
		}
		slices.Sort(selKeys)
		for _, k := range selKeys {
			requiredMatchExprs = append(requiredMatchExprs, corev1.NodeSelectorRequirement{
				Key:      k,
				Operator: corev1.NodeSelectorOpIn,
				Values:   []string{c.agentNodeSelector[k]},
			})
		}
	}
	if len(requiredAvoidNodes) > 0 {
		requiredMatchExprs = append(requiredMatchExprs, corev1.NodeSelectorRequirement{
			Key:      "kubernetes.io/hostname",
			Operator: corev1.NodeSelectorOpNotIn,
			Values:   requiredAvoidNodes,
		})
	}
	if len(requiredAvoidAccels) > 0 {
		requiredMatchExprs = append(requiredMatchExprs, corev1.NodeSelectorRequirement{
			Key:      "cloud.google.com/gke-accelerator",
			Operator: corev1.NodeSelectorOpNotIn,
			Values:   requiredAvoidAccels,
		})
	}
	if len(extraPreferredTerms) > 0 || len(requiredMatchExprs) > 0 {
		var affinity *corev1.Affinity
		if pod.Spec.Affinity != nil {
			affinity = pod.Spec.Affinity.DeepCopy()
		} else {
			affinity = &corev1.Affinity{}
		}
		if affinity.NodeAffinity == nil {
			affinity.NodeAffinity = &corev1.NodeAffinity{}
		}
		if len(extraPreferredTerms) > 0 {
			affinity.NodeAffinity.PreferredDuringSchedulingIgnoredDuringExecution = appendDedupPreferredTerms(
				affinity.NodeAffinity.PreferredDuringSchedulingIgnoredDuringExecution,
				extraPreferredTerms...,
			)
		}
		if len(requiredMatchExprs) > 0 {
			if affinity.NodeAffinity.RequiredDuringSchedulingIgnoredDuringExecution == nil {
				affinity.NodeAffinity.RequiredDuringSchedulingIgnoredDuringExecution = &corev1.NodeSelector{}
			}
			reqSel := affinity.NodeAffinity.RequiredDuringSchedulingIgnoredDuringExecution
			if len(reqSel.NodeSelectorTerms) == 0 {
				reqSel.NodeSelectorTerms = []corev1.NodeSelectorTerm{
					{MatchExpressions: append([]corev1.NodeSelectorRequirement(nil), requiredMatchExprs...)},
				}
			} else {
				for i := range reqSel.NodeSelectorTerms {
					reqSel.NodeSelectorTerms[i].MatchExpressions = appendDedupMatchExpressions(reqSel.NodeSelectorTerms[i].MatchExpressions, requiredMatchExprs...)
				}
			}
		}
		affOp := "replace"
		if pod.Spec.Affinity == nil && !wasInjectedPass1 {
			affOp = "add"
		}
		ops = append(ops, patchOp{Op: affOp, Path: "/spec/affinity", Value: affinity})
	}

	patchBytes, err := json.Marshal(ops)
	if err != nil {
		c.log.Error(err, "Failed to marshal webhook patch")
		return &admissionv1.AdmissionResponse{
			Allowed: false,
			Result: &metav1.Status{
				Status:  metav1.StatusFailure,
				Message: fmt.Sprintf("failed to marshal webhook patch: %v", err),
				Reason:  metav1.StatusReasonInternalError,
				Code:    http.StatusInternalServerError,
			},
		}
	}

	c.log.Info("Mutated Spot training Pod",
		"hibernaut", target.HibernautName,
		"workloadKind", target.WorkloadKind,
		"cuInterpose", cuInterpose,
		"entrypointOnly", entrypointOnly,
		"restoreFrom", restoreTarget,
		"avoidNode", preemptedNode,
		"preferredAvoidNodes", preferredAvoidNodes,
		"requiredAvoidNodes", requiredAvoidNodes,
	)

	pt := admissionv1.PatchTypeJSONPatch
	return &admissionv1.AdmissionResponse{
		Allowed:   true,
		Patch:     patchBytes,
		PatchType: &pt,
		Warnings:  admissionWarnings,
	}
}

func dedupTrimmedStrings(vals ...string) []string {
	var out []string
	seen := make(map[string]bool, len(vals))
	for _, raw := range vals {
		v := strings.TrimSpace(raw)
		if v == "" || seen[v] {
			continue
		}
		seen[v] = true
		out = append(out, v)
	}
	return out
}

func isAllowedUserPodLabel(key string) bool {
	switch key {
	case labelEnabled,
		workload.LabelAllowStatefulSet,
		workload.LabelWorkloadKey,
		workload.LabelCrossCluster,
		workload.LabelReplicaIndex:
		return true
	default:
		return false
	}
}

const (
	reasonMixedComputeClassGPUs                = "MixedComputeClassGPUs"
	reasonComputeClassMissingAgentNodeSelector = "ComputeClassMissingAgentNodeSelector"
)

func (c *Controller) lookupComputeClassObject(ctx context.Context, ccName string) *unstructured.Unstructured {
	ccName = strings.TrimSpace(ccName)
	if c == nil || ccName == "" {
		return nil
	}
	if cached := c.getCachedComputeClass(ccName); cached != nil {
		return cached
	}
	whDyn := c.webhookDynamicClient()
	if whDyn == nil {
		return nil
	}
	ccCtx, cancel := context.WithTimeout(ctx, 1500*time.Millisecond)
	defer cancel()
	obj, err := whDyn.Resource(computeClassGVR).Get(ccCtx, ccName, metav1.GetOptions{})
	if err != nil || obj == nil {
		return nil
	}
	return obj
}

func computeClassHasAgentNodeSelector(ccObj *unstructured.Unstructured, agentSel map[string]string) (bool, []string) {
	if ccObj == nil {
		return false, nil
	}
	if len(agentSel) == 0 {
		return true, nil
	}
	nodeLabels, _, _ := unstructured.NestedStringMap(ccObj.Object, "spec", "nodePoolConfig", "nodeLabels")
	keys := make([]string, 0, len(agentSel))
	for k := range agentSel {
		keys = append(keys, k)
	}
	slices.Sort(keys)
	var missing []string
	for _, k := range keys {
		if k == "cloud.google.com/gke-spot" || k == "cloud.google.com/gke-provisioning" || k == "kubernetes.io/os" || k == "kubernetes.io/arch" {
			continue
		}
		wantVal := agentSel[k]
		if gotVal, ok := nodeLabels[k]; !ok || gotVal != wantVal {
			missing = append(missing, fmt.Sprintf("%s=%s", k, wantVal))
		}
	}
	return len(missing) == 0, missing
}

func (c *Controller) podTargetsVerifiedHibernautComputeClass(ctx context.Context, pod *corev1.Pod) bool {
	if c == nil || pod == nil || pod.Spec.NodeSelector == nil {
		return false
	}
	ccName := strings.TrimSpace(pod.Spec.NodeSelector["cloud.google.com/compute-class"])
	if ccName == "" {
		return false
	}
	ccObj := c.lookupComputeClassObject(ctx, ccName)
	if ccObj == nil {
		return false
	}
	ok, _ := computeClassHasAgentNodeSelector(ccObj, c.agentNodeSelector)
	return ok
}

func (c *Controller) inspectPodComputeClass(ctx context.Context, pod *corev1.Pod, smObj *unstructured.Unstructured, isDryRun bool) (bool, []string) {
	if c == nil || pod == nil || pod.Spec.NodeSelector == nil {
		return false, nil
	}
	ccName := strings.TrimSpace(pod.Spec.NodeSelector["cloud.google.com/compute-class"])
	if ccName == "" {
		return false, nil
	}
	ccObj := c.lookupComputeClassObject(ctx, ccName)
	if ccObj == nil {
		return false, nil
	}

	buildRefs := func() []events.ObjectRef {
		var refs []events.ObjectRef
		refs = append(refs, events.RefFromUnstructured(ccObj, "cloud.google.com/v1", "ComputeClass"))
		if smObj != nil && smObj.GetName() != "" {
			refs = append(refs, events.RefFromUnstructured(smObj, "hibernaut.gke.io/v1alpha1", "Hibernaut"))
		}
		if pod.Name != "" {
			refs = append(refs, events.RefFromPod(pod))
		} else if ownerRef := resolvePodPrimaryOwnerObjectRef(pod, pod.Namespace); ownerRef.Name != "" {
			refs = append(refs, ownerRef)
		}
		return refs
	}

	var warnings []string
	if gpuTypes := workload.ExtractComputeClassGPUTypes(ccObj); len(gpuTypes) >= 2 {
		mixedMsg := fmt.Sprintf(
			"ComputeClass %q mixes multiple GPU types (%s) in spec.priorities; cross-architecture GPU failover cannot warm-restore CUDA checkpoints and triggers ColdRestart from step 0",
			ccName, strings.Join(gpuTypes, ", "),
		)
		warnings = append(warnings, mixedMsg)
		if !isDryRun && c.canEmitEvents() && c.allowRateLimitedWarning("mixed-cc-gpus:"+ccName, 10*time.Minute) {
			c.emitEvent(ctx, corev1.EventTypeWarning, reasonMixedComputeClassGPUs, mixedMsg, buildRefs()...)
		}
	}

	verified, missing := computeClassHasAgentNodeSelector(ccObj, c.agentNodeSelector)
	if !verified && len(missing) > 0 {
		missMsg := fmt.Sprintf(
			"ComputeClass %q spec.nodePoolConfig.nodeLabels is missing agent.nodeSelector (%s); keeping Pod nodeAffinity requirement (add these labels to ComputeClass spec.nodePoolConfig.nodeLabels to avoid GKE 1.37 NAP 0->1 UNHELPABLE scale-up failures)",
			ccName, strings.Join(missing, ", "),
		)
		warnings = append(warnings, missMsg)
		if !isDryRun && c.canEmitEvents() && c.allowRateLimitedWarning("cc-missing-nodesel:"+ccName, 10*time.Minute) {
			c.emitEvent(ctx, corev1.EventTypeWarning, reasonComputeClassMissingAgentNodeSelector, missMsg, buildRefs()...)
		}
	}
	return verified, warnings
}

func filterOutHibernautInitContainers(in []corev1.Container) []corev1.Container {
	if len(in) == 0 {
		return nil
	}
	out := make([]corev1.Container, 0, len(in))
	for i := range in {
		switch in[i].Name {
		case "hibernaut-cuinterpose-init", "hibernaut-control-init", "hibernaut-restore-init":
			continue
		default:
			out = append(out, in[i])
		}
	}
	return out
}

func appendDedupMatchExpressions(existing []corev1.NodeSelectorRequirement, add ...corev1.NodeSelectorRequirement) []corev1.NodeSelectorRequirement {
	out := append([]corev1.NodeSelectorRequirement(nil), existing...)
	for _, item := range add {
		dup := false
		for i := range out {
			if out[i].Key == item.Key && out[i].Operator == item.Operator {
				if slices.Equal(out[i].Values, item.Values) {
					dup = true
				} else {
					out[i].Values = slices.Clone(item.Values)
					dup = true
				}
				break
			}
		}
		if !dup {
			out = append(out, item)
		}
	}
	return out
}

func appendDedupPreferredTerms(existing []corev1.PreferredSchedulingTerm, add ...corev1.PreferredSchedulingTerm) []corev1.PreferredSchedulingTerm {
	out := append([]corev1.PreferredSchedulingTerm(nil), existing...)
	for _, term := range add {
		dup := false
		for i := range out {
			if out[i].Weight == term.Weight &&
				len(out[i].Preference.MatchFields) == len(term.Preference.MatchFields) &&
				len(out[i].Preference.MatchExpressions) == len(term.Preference.MatchExpressions) {
				same := true
				for j := range term.Preference.MatchExpressions {
					a := out[i].Preference.MatchExpressions[j]
					b := term.Preference.MatchExpressions[j]
					if a.Key != b.Key || a.Operator != b.Operator || !slices.Equal(a.Values, b.Values) {
						same = false
						break
					}
				}
				if same {
					dup = true
					break
				}
			}
		}
		if !dup {
			out = append(out, term)
		}
	}
	return out
}

func stripPass1HibernautSpecMutations(pod *corev1.Pod, wasEntrypointOnly bool) {
	if pod == nil {
		return
	}
	pod.Spec.InitContainers = filterOutHibernautInitContainers(pod.Spec.InitContainers)

	if len(pod.Spec.Containers) > 0 {
		c0 := &pod.Spec.Containers[0]
		cuPrefix := podcontract.CuInterposeLauncherPrefix()
		if len(c0.Command) == 1 && c0.Command[0] == "/snapshot-control/snapshot-restore-proxy" {
			var recoveredCmd []string
			hasRecoveredCmd := false
			var recoveredArgs []string
			for _, e := range c0.Env {
				if e.Name == podcontract.ColdRestartCommandEnv && strings.TrimSpace(e.Value) != "" {
					if json.Unmarshal([]byte(e.Value), &recoveredCmd) == nil {
						if len(recoveredCmd) >= len(cuPrefix) && slices.Equal(recoveredCmd[:len(cuPrefix)], cuPrefix) {
							recoveredCmd = recoveredCmd[len(cuPrefix):]
						}
						hasRecoveredCmd = true
					}
				} else if e.Name == workload.OriginalArgsEnv && strings.TrimSpace(e.Value) != "" {
					_ = json.Unmarshal([]byte(e.Value), &recoveredArgs)
				}
			}
			if !wasEntrypointOnly && hasRecoveredCmd {
				c0.Command = recoveredCmd
				c0.Args = nil
			} else {
				c0.Command = nil
				c0.Args = recoveredArgs
			}
		} else if len(c0.Command) >= len(cuPrefix) && slices.Equal(c0.Command[:len(cuPrefix)], cuPrefix) {
			c0.Command = append([]string(nil), c0.Command[len(cuPrefix):]...)
		}

		var keptEnvs []corev1.EnvVar
		for _, e := range c0.Env {
			switch e.Name {
			case podcontract.SnapshotControlDirEnv,
				"HIBERNAUT_ABSORB_SIGTERM",
				podcontract.ColdRestartCommandEnv,
				workload.OriginalArgsEnv,
				"CUINTERPOSE_CARRIERS_FOR_ALL":
				continue
			case "LD_PRELOAD":
				parts := strings.Split(e.Value, ":")
				var rem []string
				for _, p := range parts {
					if pt := strings.TrimSpace(p); pt != "" && pt != podcontract.CuInterposeLibraryPath {
						rem = append(rem, pt)
					}
				}
				if len(rem) > 0 {
					e.Value = strings.Join(rem, ":")
					keptEnvs = append(keptEnvs, e)
				}
			default:
				keptEnvs = append(keptEnvs, e)
			}
		}
		c0.Env = keptEnvs

		if c0.Lifecycle != nil && c0.Lifecycle.PreStop != nil && c0.Lifecycle.PreStop.HTTPGet != nil &&
			c0.Lifecycle.PreStop.HTTPGet.Port.IntVal == 18443 && strings.HasPrefix(c0.Lifecycle.PreStop.HTTPGet.Path, "/prestop") {
			c0.Lifecycle.PreStop = nil
			if c0.Lifecycle.PostStart == nil {
				c0.Lifecycle = nil
			}
		}
	}

	for i := range pod.Spec.Containers {
		var keptMounts []corev1.VolumeMount
		for _, m := range pod.Spec.Containers[i].VolumeMounts {
			if workload.IsReservedHibernautVolumeName(m.Name) {
				continue
			}
			keptMounts = append(keptMounts, m)
		}
		pod.Spec.Containers[i].VolumeMounts = keptMounts
	}

	var keptVols []corev1.Volume
	for _, v := range pod.Spec.Volumes {
		if workload.IsReservedHibernautVolumeName(v.Name) {
			continue
		}
		keptVols = append(keptVols, v)
	}
	pod.Spec.Volumes = keptVols

	if pod.Spec.SecurityContext != nil &&
		pod.Spec.SecurityContext.SeccompProfile != nil &&
		pod.Spec.SecurityContext.SeccompProfile.Type == corev1.SeccompProfileTypeLocalhost &&
		pod.Spec.SecurityContext.SeccompProfile.LocalhostProfile != nil &&
		*pod.Spec.SecurityContext.SeccompProfile.LocalhostProfile == internalauth.SeccompProfileRelPath {
		pod.Spec.SecurityContext.SeccompProfile = nil
	}
}

func (c *Controller) buildSanitizedBypassAdmissionResponse(pod *corev1.Pod, hadIncomingAnnotations bool, reason string) *admissionv1.AdmissionResponse {
	return c.buildSanitizedBypassAdmissionResponseWithReinvoke(pod, hadIncomingAnnotations, false, reason)
}

// buildSanitizedBypassAdmissionResponseWithReinvoke admits an unsupported or bypassed Pod while
// stripping privileged hibernaut.gke.io/* and nvidia.com/* runtime annotations (and neutralizing
// any Pass-1 Hibernaut spec mutations when reinvoked on Pass 2 after a late mutating webhook)
// and stamping hibernaut.gke.io/bypassed="true".
func (c *Controller) buildSanitizedBypassAdmissionResponseWithReinvoke(pod *corev1.Pod, hadIncomingAnnotations bool, unwindPass1Spec bool, reason string) *admissionv1.AdmissionResponse {
	var warnings []string
	if strings.TrimSpace(reason) != "" {
		warnings = []string{reason}
	}
	if pod == nil {
		return &admissionv1.AdmissionResponse{Allowed: true, Warnings: warnings}
	}

	anns := make(map[string]string, len(pod.Annotations)+1)
	for k, v := range pod.Annotations {
		anns[k] = v
	}
	delete(anns, labelEnabled)
	delete(anns, annRestoreFrom)
	delete(anns, "hibernaut.gke.io/restored")
	delete(anns, workload.AnnotationRestoredAt)
	delete(anns, workload.AnnotationRestoredContainer)
	delete(anns, "hibernaut.gke.io/injected")
	delete(anns, "hibernaut.gke.io/migration-name")
	delete(anns, "hibernaut.gke.io/entrypoint-container")
	delete(anns, annMemoryLimitAdvisory)
	delete(anns, podcontract.CuInterposeAnnotation)
	delete(anns, internalauth.AnnPrestopNonce)
	delete(anns, internalauth.AnnPrestopAuth)
	anns[workload.AnnotationBypassed] = "true"

	annOp := "replace"
	if !hadIncomingAnnotations {
		annOp = "add"
	}
	ops := []patchOp{{Op: annOp, Path: "/metadata/annotations", Value: anns}}
	if pod.Labels != nil {
		lbls := make(map[string]string, len(pod.Labels))
		strippedLabel := false
		for k, v := range pod.Labels {
			if strings.HasPrefix(k, "hibernaut.gke.io/") && !isAllowedUserPodLabel(k) {
				strippedLabel = true
				continue
			}
			lbls[k] = v
		}
		if strippedLabel {
			ops = append(ops, patchOp{Op: "replace", Path: "/metadata/labels", Value: lbls})
		}
	}
	if unwindPass1Spec {
		ops = append(ops,
			patchOp{Op: "replace", Path: "/spec/initContainers", Value: pod.Spec.InitContainers},
			patchOp{Op: "replace", Path: "/spec/containers", Value: pod.Spec.Containers},
			patchOp{Op: "replace", Path: "/spec/volumes", Value: pod.Spec.Volumes},
		)
		if pod.Spec.SecurityContext != nil {
			ops = append(ops, patchOp{Op: "replace", Path: "/spec/securityContext", Value: pod.Spec.SecurityContext})
		}
	}

	patchBytes, err := json.Marshal(ops)
	if err != nil {
		return &admissionv1.AdmissionResponse{
			Allowed: false,
			Result: &metav1.Status{
				Status:  metav1.StatusFailure,
				Message: fmt.Sprintf("failed to marshal sanitized bypass patch: %v", err),
				Reason:  metav1.StatusReasonInternalError,
				Code:    http.StatusInternalServerError,
			},
		}
	}
	pt := admissionv1.PatchTypeJSONPatch
	return &admissionv1.AdmissionResponse{
		Allowed:   true,
		Patch:     patchBytes,
		PatchType: &pt,
		Warnings:  warnings,
	}
}

func (c *Controller) markHibernautFailedFromAdmission(ctx context.Context, sm *unstructured.Unstructured, target workload.Target, msg string, isDryRun bool) {
	if isDryRun || c == nil || c.dynClient == nil || sm == nil {
		return
	}
	copySM := sm.DeepCopy()
	status, _, _ := unstructured.NestedMap(copySM.Object, "status")
	if status == nil {
		status = map[string]interface{}{}
	}
	now := c.now().UTC().Format(time.RFC3339)
	status["phase"] = "Failed"
	status["message"] = msg
	status["lastTransitionTime"] = now
	status["lastRestoreFailureTime"] = now
	_ = unstructured.SetNestedMap(copySM.Object, status, "status")
	if updated, err := c.dynClient.Resource(hibernautGVR).Namespace(target.Namespace).UpdateStatus(ctx, copySM, metav1.UpdateOptions{}); err == nil {
		c.recordFailedSnapshotProtection(updated, c.now())
		c.syncWorkloadStateToGCS(ctx, updated, target.LogicalKey)
	}
}

func isHibernautPreStopHandler(h *corev1.LifecycleHandler) bool {
	if h == nil || h.HTTPGet == nil {
		return false
	}
	return h.HTTPGet.Host == "127.0.0.1" &&
		h.HTTPGet.Port.IntValue() == 18443 &&
		(h.HTTPGet.Path == "/prestop" || strings.HasPrefix(h.HTTPGet.Path, "/prestop?"))
}

func containerHasExecProbe(c corev1.Container) bool {
	return (c.LivenessProbe != nil && c.LivenessProbe.Exec != nil) ||
		(c.ReadinessProbe != nil && c.ReadinessProbe.Exec != nil) ||
		(c.StartupProbe != nil && c.StartupProbe.Exec != nil)
}

func findFirstExecProbeContainer(containers, initContainers []corev1.Container) string {
	for _, c := range containers {
		if containerHasExecProbe(c) {
			return c.Name
		}
	}
	for _, ic := range initContainers {
		if ic.RestartPolicy != nil && *ic.RestartPolicy == corev1.ContainerRestartPolicyAlways && containerHasExecProbe(ic) {
			return ic.Name
		}
	}
	return ""
}
