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
	"crypto/tls"
	"crypto/x509"
	"crypto/x509/pkix"
	"encoding/json"
	"encoding/pem"
	"errors"
	"fmt"
	"math/big"
	"net/http"
	"os"
	"os/signal"
	"slices"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"syscall"
	"time"

	"github.com/go-logr/logr"
	appsv1 "k8s.io/api/apps/v1"
	batchv1 "k8s.io/api/batch/v1"
	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/client-go/discovery"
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

	"github.com/ai-dynamo/snapshot/agent/pkg/logging"
	"github.com/gke-labs/hibernaut/pkg/buildinfo"
	"github.com/gke-labs/hibernaut/pkg/events"
	"github.com/gke-labs/hibernaut/pkg/gang"
	"github.com/gke-labs/hibernaut/pkg/gcsstore"
	"github.com/gke-labs/hibernaut/pkg/internalauth"
	"github.com/gke-labs/hibernaut/pkg/metrics"
	"github.com/gke-labs/hibernaut/pkg/workload"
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
	podByRestoreFromIndex        = "byRestoreFrom"
	pendingRestorePrefix         = "pending:"
	webhookConfigName            = "z-hibernaut-webhook"
	gcFinalizer                  = "hibernaut.gke.io/gcs-cleanup"

	reasonTightMemoryLimitAdvisory                    = "TightMemoryLimitAdvisory"
	reasonIncompatibleAcceleratorFallback             = "IncompatibleAcceleratorFallback"
	reasonPendingPodNotRecreated                      = "PendingPodNotRecreated"
	reasonPendingPodRecreateRetrying                  = events.ReasonPendingPodRecreateRetrying
	failureReasonIncompatibleAccelUnschedulable       = "IncompatibleAcceleratorUnschedulable"
	failureReasonIncompatibleRestoreNodeUnschedulable = "IncompatibleRestoreNodeUnschedulable"
	defaultFailedSnapshotTTL                          = 24 * time.Hour
	defaultActiveRestoreLeaseTTL                      = 15 * time.Minute
	defaultRegionalBudgetGbps                         = 200.0
	defaultNodeRestoreGbps                            = 80.0
	defaultSmallPodRestoreGbps                        = 25.0
	defaultZeroGPURestoreFloorGbps                    = 10.0
	defaultZeroGPURestoreTargetSeconds                = 15.0
	defaultRestoreSlotLeaseTTL                        = 180 * time.Second
	defaultAntiAffinityRelaxAfter                     = 30 * time.Second
	defaultIncompatibleAccelPendingTimeout            = 3 * time.Minute
	defaultIncompatibleAccelRetryMaxRunningAge        = 10 * time.Minute
	defaultOrphanSweepTimeout                         = 30 * time.Second
	defaultHydrationInitialBackoff                    = 2 * time.Second
	defaultHydrationMaxBackoff                        = 30 * time.Second
	defaultGCInitialBackoff                           = 2 * time.Second
	defaultGCMaxBackoff                               = 5 * time.Minute
	defaultGCMaxRetryAge                              = time.Hour
	defaultPendingRecreateInitialBackoff              = 2 * time.Second
	defaultPendingRecreateMaxBackoff                  = 2 * time.Minute
	pendingRecreateWarnAfterFailures                  = 3
	defaultCrossClusterStockoutEvictAfter             = 10 * time.Minute
	defaultMultiKueueStockoutHoldDuration             = 45 * time.Second
	minMultiKueueStockoutHoldDuration                 = 5 * time.Second
	maxMultiKueueStockoutHoldDuration                 = 60 * time.Minute
	defaultMultiKueueStockoutMaxHoldDuration          = 15 * time.Minute
	defaultMultiKueueStockoutBackoffFactor            = 2.0
	defaultMaxFallbackSnapshots                       = 1
	defaultSuspendedPodRetention                      = 24 * time.Hour
	optionalCRDReprobeInterval                        = 60 * time.Second
	defaultInformerResyncPeriod                       = 30 * time.Minute
	webhookCAReverifyInterval                         = 5 * time.Minute
	webhookHydrationTimeout                           = 5 * time.Second
	reconcileHydrationTimeout                         = 15 * time.Second
	defaultAdmissionDeadlineBudget                    = 24 * time.Second
	defaultAdmissionVerifyTimeout                     = 8 * time.Second
	minAdmissionVerifyTimeout                         = 4 * time.Second
	maxAdmissionVerifyTimeout                         = 12 * time.Second
	defaultAdmissionVerifyDeadlineSlack               = 1 * time.Second
	defaultTerminatingPodWaitBudget                   = 2 * time.Second
	defaultSnapshotSingleflightTimeout                = 12 * time.Second
	danglingStateClearTimeout                         = 5 * time.Second
	webhookExpiryStateSaveTimeout                     = 2 * time.Second
	defaultSnapshotIndexCacheMaxEntries               = 16384
	defaultSnapshotIndexCacheTTL                      = 60 * time.Second
	defaultZeroGPUSnapshotBytesCacheMaxEntries        = 4096
	defaultZeroGPUSnapshotBytesCacheTTL               = 60 * time.Second
	defaultZeroGPUSnapshotBytesLookupTimeout          = 300 * time.Millisecond
	minRestoreStartupWindowSec                        = int32(900)
	defaultControllerKubeQPS                          = float32(100.0)
	defaultControllerKubeBurst                        = 200
	defaultWebhookKubeQPS                             = float32(150.0)
	defaultWebhookKubeBurst                           = 300
	defaultGangKubeQPS                                = float32(1000.0)
	defaultGangKubeBurst                              = 2000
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
	trainJobGVR = schema.GroupVersionResource{
		Group:    "trainer.kubeflow.org",
		Version:  "v1alpha1",
		Resource: "trainjobs",
	}
	lwsGVR = schema.GroupVersionResource{
		Group:    "leaderworkerset.x-k8s.io",
		Version:  "v1",
		Resource: "leaderworkersets",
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
	dedupKey            string
	bucket              string
	ns                  string
	snapID              string
	extraBuckets        []string
	orphanSweep         bool
	explicitStatusFirst bool
	liveConfirm         *sweepLiveConfirmCache
	expectedLeaderTerm  uint64
	enforceLeaderTerm   bool
	pinRetryCount       int
}

type snapshotIndexCacheKey struct {
	bucket             string
	namespace          string
	contentUID         string
	preferredContainer string
	hmacKeyID          string
}

type snapshotIndexCacheEntry struct {
	key        snapshotIndexCacheKey
	container  string
	bucket     string
	totalBytes int64
	expiresAt  time.Time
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
	l.PutWithBytes(key, container, bucket, 0, now)
}

func (l *committedSnapshotLRU) PutWithBytes(key snapshotIndexCacheKey, container, bucket string, totalBytes int64, now time.Time) {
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
		if totalBytes > 0 {
			ent.totalBytes = totalBytes
		}
		ent.expiresAt = now.Add(l.ttl)
		l.ll.MoveToFront(elem)
		return
	}
	for l.ll.Len() >= l.maxEntries {
		l.removeElementLocked(l.ll.Back())
	}
	ent := &snapshotIndexCacheEntry{
		key:        key,
		container:  container,
		bucket:     bucket,
		totalBytes: totalBytes,
		expiresAt:  now.Add(l.ttl),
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

func (l *committedSnapshotLRU) GetTotalBytesBySnapshotID(namespace, contentUID string, now time.Time) (int64, bool) {
	namespace = strings.TrimSpace(namespace)
	contentUID = strings.TrimSpace(contentUID)
	if l == nil || contentUID == "" {
		return 0, false
	}
	l.mu.Lock()
	defer l.mu.Unlock()
	keys, exists := l.bySnapID[contentUID]
	if !exists {
		return 0, false
	}
	var best int64
	var expired []*list.Element
	for k := range keys {
		if namespace != "" && k.namespace != namespace {
			continue
		}
		elem, ok := l.items[k]
		if !ok {
			continue
		}
		ent := elem.Value.(*snapshotIndexCacheEntry)
		if !now.Before(ent.expiresAt) {
			expired = append(expired, elem)
			continue
		}
		if ent.totalBytes > best {
			best = ent.totalBytes
		}
	}
	for _, elem := range expired {
		l.removeElementLocked(elem)
	}
	return best, best > 0
}

type zeroGPUSnapBytesKey struct {
	namespace string
	snapID    string
}

type zeroGPUSnapBytesEntry struct {
	key        zeroGPUSnapBytesKey
	totalBytes int64
	expiresAt  time.Time
}

type zeroGPUSnapBytesLRU struct {
	mu         sync.Mutex
	maxEntries int
	ttl        time.Duration
	ll         *list.List
	items      map[zeroGPUSnapBytesKey]*list.Element
	bySnapID   map[string]map[zeroGPUSnapBytesKey]struct{}
}

func (l *zeroGPUSnapBytesLRU) ensureInitLocked() {
	if l.maxEntries <= 0 {
		l.maxEntries = defaultZeroGPUSnapshotBytesCacheMaxEntries
	}
	if l.ttl <= 0 {
		l.ttl = defaultZeroGPUSnapshotBytesCacheTTL
	}
	if l.ll == nil {
		l.ll = list.New()
	}
	if l.items == nil {
		l.items = make(map[zeroGPUSnapBytesKey]*list.Element)
	}
	if l.bySnapID == nil {
		l.bySnapID = make(map[string]map[zeroGPUSnapBytesKey]struct{})
	}
}

func (l *zeroGPUSnapBytesLRU) removeElementLocked(elem *list.Element) {
	if elem == nil {
		return
	}
	l.ll.Remove(elem)
	ent, ok := elem.Value.(*zeroGPUSnapBytesEntry)
	if !ok || ent == nil {
		return
	}
	delete(l.items, ent.key)
	if keys, exists := l.bySnapID[ent.key.snapID]; exists {
		delete(keys, ent.key)
		if len(keys) == 0 {
			delete(l.bySnapID, ent.key.snapID)
		}
	}
}

func (l *zeroGPUSnapBytesLRU) Get(namespace, snapID string, now time.Time) (int64, bool) {
	if l == nil {
		return 0, false
	}
	key := zeroGPUSnapBytesKey{
		namespace: strings.TrimSpace(namespace),
		snapID:    strings.TrimSpace(snapID),
	}
	if key.snapID == "" {
		return 0, false
	}
	l.mu.Lock()
	defer l.mu.Unlock()
	if l.items == nil {
		return 0, false
	}
	elem, exists := l.items[key]
	if !exists {
		return 0, false
	}
	ent := elem.Value.(*zeroGPUSnapBytesEntry)
	if !now.Before(ent.expiresAt) {
		l.removeElementLocked(elem)
		return 0, false
	}
	l.ll.MoveToFront(elem)
	return ent.totalBytes, true
}

func (l *zeroGPUSnapBytesLRU) Put(namespace, snapID string, totalBytes int64, now time.Time) {
	if l == nil {
		return
	}
	key := zeroGPUSnapBytesKey{
		namespace: strings.TrimSpace(namespace),
		snapID:    strings.TrimSpace(snapID),
	}
	if key.snapID == "" {
		return
	}
	if totalBytes < 0 {
		totalBytes = 0
	}
	l.mu.Lock()
	defer l.mu.Unlock()
	l.ensureInitLocked()
	if elem, exists := l.items[key]; exists {
		ent := elem.Value.(*zeroGPUSnapBytesEntry)
		ent.totalBytes = totalBytes
		ent.expiresAt = now.Add(l.ttl)
		l.ll.MoveToFront(elem)
		return
	}
	for l.ll.Len() >= l.maxEntries {
		l.removeElementLocked(l.ll.Back())
	}
	ent := &zeroGPUSnapBytesEntry{
		key:        key,
		totalBytes: totalBytes,
		expiresAt:  now.Add(l.ttl),
	}
	elem := l.ll.PushFront(ent)
	l.items[key] = elem
	keys := l.bySnapID[key.snapID]
	if keys == nil {
		keys = make(map[zeroGPUSnapBytesKey]struct{})
		l.bySnapID[key.snapID] = keys
	}
	keys[key] = struct{}{}
}

func (l *zeroGPUSnapBytesLRU) InvalidateSnapshot(snapID string) {
	snapID = strings.TrimSpace(snapID)
	if l == nil || snapID == "" {
		return
	}
	l.mu.Lock()
	defer l.mu.Unlock()
	keys, exists := l.bySnapID[snapID]
	if !exists {
		return
	}
	for k := range keys {
		if elem, ok := l.items[k]; ok {
			l.ll.Remove(elem)
			delete(l.items, k)
		}
	}
	delete(l.bySnapID, snapID)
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
	return g.DoWithTimeout(ctx, key, defaultSnapshotSingleflightTimeout, fn)
}

func (g *snapshotSingleflightGroup) DoWithTimeout(ctx context.Context, key string, timeout time.Duration, fn func(context.Context) (interface{}, error)) (interface{}, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	if timeout <= 0 {
		timeout = defaultSnapshotSingleflightTimeout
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
		sfCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), timeout)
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
	gangClientset                           kubernetes.Interface
	gangDynClient                           dynamic.Interface
	gcsClient                               *gcsstore.Client
	localBucket                             string
	bucketsByZone                           map[string]string
	bucketsByQueue                          map[string]string
	retiredBuckets                          []string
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
	cpuAgentNodeSelector                    map[string]string
	allowedRuntimeClasses                   []string
	hostFaultNodeAvoidTTL                   time.Duration
	prestopHMACKey                          []byte
	orphanSweepGraceSec                     int64
	orphanSweepTimeout                      time.Duration
	orphanSweepInterval                     time.Duration
	orphanSweepReconcilePeriod              time.Duration
	orphanRefScanBucketTimeout              time.Duration
	orphanListBucketTimeout                 time.Duration
	orphanSweepPageSize                     int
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
	admissionDeadlineBudget                 time.Duration
	admissionVerifyTimeout                  time.Duration
	admissionVerifyDeadlineSlack            time.Duration
	terminatingPodWaitBudget                time.Duration
	abiSkewGCDelay                          time.Duration
	nowFn                                   func() time.Time
	log                                     logr.Logger
	lastTLSCheck                            time.Time
	lastStateHeartbeat                      map[string]time.Time
	lastStateSlotSig                        map[string]string
	passDesiredKeys                         map[string]bool
	passGangStockoutChecks                  map[string]string
	passDrainedEmptySiblings                map[string]struct{}
	passGangStockoutInlineSyncs             int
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
	leaderTerm                              atomic.Uint64
	orphanRefSnap                           atomic.Pointer[orphanRefSnapshot]
	orphanSweepRunning                      atomic.Bool
	orphanSweepMu                           sync.Mutex
	orphanCursors                           map[string]*orphanBucketCursor
	orphanBucketRotateIdx                   int
	orphanSweepConsecutiveStale             int
	retiredCleanPasses                      map[string]int
	retiredDrainedEmitted                   map[string]bool
	cpuStartupTaintStuckAfter               time.Duration
	cpuStartupTaintMu                       sync.Mutex
	cpuStartupTaintFirstSeen                map[string]time.Time
	cpuTaintNodeCh                          chan string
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
	disownedPodLister                       corelisters.PodLister
	disownedPodIndexer                      cache.Indexer
	disownedPodInformerSynced               cache.InformerSynced
	cpuAgentPodLister                       corelisters.PodLister
	cpuAgentPodInformerSynced               cache.InformerSynced
	nodeLister                              corelisters.NodeLister
	nodeInformerSynced                      cache.InformerSynced
	jobLister                               batchlisters.JobLister
	jobInformerSynced                       cache.InformerSynced
	stsLister                               appslisters.StatefulSetLister
	stsInformerSynced                       cache.InformerSynced
	deployLister                            appslisters.DeploymentLister
	deployInformerSynced                    cache.InformerSynced
	rsLister                                appslisters.ReplicaSetLister
	rsInformerSynced                        cache.InformerSynced
	hibernautLister                         cache.GenericLister
	hibernautInformerSynced                 cache.InformerSynced
	jobSetLister                            cache.GenericLister
	jobSetInformerSynced                    cache.InformerSynced
	pyTorchJobLister                        cache.GenericLister
	pyTorchJobInformerSynced                cache.InformerSynced
	trainJobLister                          cache.GenericLister
	trainJobInformerSynced                  cache.InformerSynced
	lwsLister                               cache.GenericLister
	lwsInformerSynced                       cache.InformerSynced
	rayClusterLister                        cache.GenericLister
	rayClusterInformerSynced                cache.InformerSynced
	rayJobLister                            cache.GenericLister
	rayJobInformerSynced                    cache.InformerSynced
	computeClassLister                      cache.GenericLister
	computeClassInformerSynced              cache.InformerSynced
	kueueWorkloadLister                     cache.GenericLister
	kueueWorkloadInformerSynced             cache.InformerSynced
	kueueEvictionIdx                        *kueueEvictionIndex
	kueueEvictionIdxReady                   atomic.Bool
	dynFactory                              dynamicinformer.DynamicSharedInformerFactory
	optionalWakeHandler                     cache.ResourceEventHandlerFuncs
	pendingOptionalGVRs                     []schema.GroupVersionResource
	optionalCRDStates                       map[schema.GroupVersionResource]optionalCRDState
	optionalCRDNextProbe                    map[schema.GroupVersionResource]time.Time
	optionalCRDUnsyncedStep                 map[schema.GroupVersionResource]int
	optionalDiscoveryMu                     sync.Mutex
	optionalDiscoveryInFlight               map[string]*discoveryCall
	requeueAtSkipMu                         sync.Mutex
	requeueAtForeignRV                      map[types.UID]string
	requeueAtErrBackoff                     map[types.UID]requeueAtBackoffEntry
	lastOptionalCRDProbe                    time.Time
	reconcileWakeCh                         chan struct{}
	disabledStockoutHoldCleaned             atomic.Bool
	stockoutHoldIdleScanMu                  sync.Mutex
	stockoutHoldLastIdleScan                time.Time
	stockoutHoldIdleScanGen                 uint64
	stockoutHoldNeedConsistentScan          bool
	leaderFwdMu                             sync.Mutex
	leaderFwdLeaderID                       string
	leaderFwdPodIP                          string
	leaderFwdExpiresAt                      time.Time
	leaderFwdCAHash                         [32]byte
	leaderFwdServerName                     string
	gangMu                                  sync.RWMutex
	gang                                    *gangController
	gangDegradedReason                      string
	gangDegradedPermanent                   bool
	gangLoopsOnce                           sync.Once
	gangRetryOnce                           sync.Once
	gangPinCheckFn                          func(ctx context.Context, bucket, ns, snapID string) (bool, error)
	leaderFwdTransport                      *http.Transport
	caMu                                    sync.RWMutex
	caBundlePEM                             []byte
	webhookCAMu                             sync.Mutex
	lastPatchedWebhookCA                    []byte
	lastPatchedWebhookAt                    time.Time
	snapshotIndexCache                      committedSnapshotLRU
	zeroGPUSnapBytesCache                   zeroGPUSnapBytesLRU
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
	failedSnapshotClearedTill               map[string]time.Time
	admissionGCTailSemOnce                  sync.Once
	admissionGCTailSem                      chan struct{}
	admissionGCTailWG                       sync.WaitGroup
	restoreSlotMu                           sync.Mutex
	restoreSlotLeases                       map[string]restoreSlotLease
	restoreSlotWaiters                      []restoreSlotWaiter
	asyncDeleteMu                           sync.Mutex
	asyncDeleteCtx                          context.Context
	asyncDeleteCh                           chan asyncDeleteTask
	asyncDeleteClosed                       bool
	asyncDeletePending                      map[string]bool
	asyncDeleteRetryTimers                  map[*time.Timer]func() bool
	asyncDeleteWG                           sync.WaitGroup
	asyncDeleteWorkerWG                     sync.WaitGroup
	hydrationBackoffMu                      sync.Mutex
	hydrationBackoff                        map[string]hydrationBackoffEntry
	deployRSWaitSince                       map[string]deployRSWaitEntry
	stateSyncRetryAt                        map[string]time.Time
	pendingNewSnapshotCommit                map[string]pendingSnapshotCommit
	suppressedStateSlot                     map[string]suppressedStateSlotEntry
	pendingPreTransition                    map[string]pendingPreTransitionEntry
	reconcileHydrationPassBudget            time.Duration
	gcMaxRetryAge                           time.Duration
	gcRetryMu                               sync.Mutex
	gcRetryBackoff                          map[string]gcRetryEntry
	gcPinDeferBackoff                       map[string]gcPinDeferEntry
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
	standbyPodIndexer                       cache.Indexer
	standbyPodInformerSynced                cache.InformerSynced
	standbyDisownedPodIndexer               cache.Indexer
	standbyDisownedPodInformerSynced        cache.InformerSynced
	standbyJobLister                        batchlisters.JobLister
	standbyJobInformerSynced                cache.InformerSynced
	standbyDeployLister                     appslisters.DeploymentLister
	standbyDeployInformerSynced             cache.InformerSynced
	standbyRSLister                         appslisters.ReplicaSetLister
	standbyRSInformerSynced                 cache.InformerSynced
	standbyNodeLister                       corelisters.NodeLister
	standbyNodeInformerSynced               cache.InformerSynced
	nodeObservedDriversMu                   sync.RWMutex
	nodeObservedDrivers                     map[string]string
	sourceMachineFamilyMu                   sync.RWMutex
	nodeMachineFamilies                     map[string]string
	migrationSourceFamily                   map[string]string
	recentAgentAuthMu                       sync.Mutex
	recentAgentAuthNodes                    map[string]time.Time
	abiSkewGCBackoffMu                      sync.Mutex
	abiSkewGCBackoff                        map[string]abiSkewGCBackoffEntry
	abiSkewGCBackoffInterval                time.Duration
}

type abiSkewGCBackoffEntry struct {
	lastEval        time.Time
	resourceVersion string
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

type deployRSWaitEntry struct {
	firstSeen time.Time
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
	Namespace              string
	Name                   string
	LogicalKey             string
	WorkloadKind           string
	WorkloadName           string
	OwnerAPIVer            string
	OwnerKind              string
	OwnerName              string
	OwnerUID               types.UID
	KueueOwnerKind         string
	KueueOwnerName         string
	KueueOwnerUID          types.UID
	KueueParentOwnerKind   string
	KueueParentOwnerName   string
	KueueParentOwnerUID    types.UID
	ActivePodName          string
	ActivePodUID           types.UID
	FallbackPolicy         string
	PrebuiltWorkloadName   string
	ExplicitWorkloadKey    bool
	SpecFingerprint        string
	TemplateHash           string
	TemplateHashV2         string
	DeploymentReplicas     *int32
	MultiGroupLWS          bool
	MultiNodeLWS           bool
	CrossCluster           bool
	Labels                 map[string]string
	Annotations            map[string]string
	PodCreatedAt           time.Time
	Completed              bool
	CompletionMsg          string
	Suspended              bool
	KueueEvicted           bool
	EvictionReason         string
	TemplatePod            *corev1.Pod
	SkipZeroGPUDynamicGate bool
}

func main() {
	if slices.Contains(os.Args[1:], "--version") {
		fmt.Println(buildinfo.Summary("hibernaut-controller"))
		return
	}
	log := logging.ConfigureLogger("stdout").WithName("hibernaut-controller")
	gcsstore.SetXMLTransitionLogger(func(bucket, endpoint string) {
		log.Info("Bucket transitioned to GCS XML API mode", "bucket", bucket, "endpoint", endpoint)
	})
	gcsstore.SetWorkloadStateWarnLogger(func(bucket, logicalKey, reason string, err error) {
		log.Info("WARNING: Malformed or unverified prior WorkloadState encountered during save",
			"bucket", bucket, "logicalKey", logicalKey, "reason", reason, "error", err.Error())
	})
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
	var (
		gangClientset kubernetes.Interface
		gangDynClient dynamic.Interface
	)
	if parseControllerBoolEnv(gang.EnvMultiNodeEnabled, false) {
		gangRestCfg := rest.CopyConfig(baseRestCfg)
		configureGangRestConfig(gangRestCfg)
		gangClientset, err = kubernetes.NewForConfig(gangRestCfg)
		if err != nil {
			log.Error(err, "Failed to create dedicated gang clientset")
			os.Exit(1)
		}
		gangDynClient, err = dynamic.NewForConfig(gangRestCfg)
		if err != nil {
			log.Error(err, "Failed to create dedicated gang dynamic client")
			os.Exit(1)
		}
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
	if algErr := gcsstore.ValidateBucketRoutingConfigWithQueues(gcsClient.Provider, bucket, localBucket, bucketsByZone, bucketsByQueue, retiredBuckets, allowedBucketsRaw); algErr != nil {
		log.Error(algErr, "Invalid bucket routing configuration")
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
		"bucketsByZoneCount", len(bucketsByZone),
		"bucketsByQueueCount", len(bucketsByQueue),
		"retiredBucketsCount", len(retiredBuckets),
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
	cpuAgentNodeSelector, cpuSelErr := parseNodeSelectorEnv("HIBERNAUT_CPU_AGENT_NODE_SELECTOR", os.Getenv("HIBERNAUT_CPU_AGENT_NODE_SELECTOR"))
	if cpuSelErr != nil {
		log.Error(cpuSelErr, "Invalid HIBERNAUT_CPU_AGENT_NODE_SELECTOR environment variable")
		os.Exit(1)
	}
	allowedRuntimeClasses, suspiciousRuntimeClasses := workload.ParseAllowedRuntimeClasses(os.Getenv(workload.EnvAllowedRuntimeClasses))
	if len(suspiciousRuntimeClasses) > 0 {
		log.Info("WARNING: HIBERNAUT_ALLOWED_RUNTIME_CLASSES includes non-runc or sandbox runtime class name(s); CRIU checkpoint/restore only supports io.containerd.runc.v2 and unsupported runtimes will be refused at runtime",
			"suspicious", suspiciousRuntimeClasses,
			"allowed", allowedRuntimeClasses,
		)
	}
	hostFaultNodeAvoidTTL := workload.ClampHostFaultNodeAvoidTTL(parsePositiveDurationEnv("HIBERNAUT_HOST_FAULT_NODE_AVOID_TTL", workload.DefaultHostFaultNodeAvoidTTL))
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
	admissionVerifyTimeout, admissionVerifyClamped, admissionVerifyMalformed := parseAdmissionVerifyTimeoutEnv(os.Getenv("HIBERNAUT_ADMISSION_VERIFY_TIMEOUT_SECONDS"))
	if admissionVerifyMalformed {
		log.Info("WARNING: Invalid HIBERNAUT_ADMISSION_VERIFY_TIMEOUT_SECONDS (expected integer seconds); falling back to default",
			"configured", strings.TrimSpace(os.Getenv("HIBERNAUT_ADMISSION_VERIFY_TIMEOUT_SECONDS")),
			"effective", admissionVerifyTimeout.String(),
		)
	} else if admissionVerifyClamped {
		log.Info("WARNING: Clamped HIBERNAUT_ADMISSION_VERIFY_TIMEOUT_SECONDS to [4s, 12s] safety bounds",
			"configured", strings.TrimSpace(os.Getenv("HIBERNAUT_ADMISSION_VERIFY_TIMEOUT_SECONDS")),
			"effective", admissionVerifyTimeout.String(),
		)
	}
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
		gangClientset:                           gangClientset,
		gangDynClient:                           gangDynClient,
		gcsClient:                               gcsClient,
		localBucket:                             localBucket,
		bucketsByZone:                           bucketsByZone,
		bucketsByQueue:                          bucketsByQueue,
		retiredBuckets:                          retiredBuckets,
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
		cpuAgentNodeSelector:                    cpuAgentNodeSelector,
		allowedRuntimeClasses:                   allowedRuntimeClasses,
		hostFaultNodeAvoidTTL:                   hostFaultNodeAvoidTTL,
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
		admissionDeadlineBudget:                 defaultAdmissionDeadlineBudget,
		admissionVerifyTimeout:                  admissionVerifyTimeout,
		admissionVerifyDeadlineSlack:            defaultAdmissionVerifyDeadlineSlack,
		terminatingPodWaitBudget:                defaultTerminatingPodWaitBudget,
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
	ctrl.startAsyncDeleteWorkers(ctx, defaultAsyncDeleteWorkers)
	if err := ctrl.initMultiNodeWithRetry(ctx); err != nil {
		ctrl.recordMultiNodeInitDegraded(ctx, err)
		ctrl.startGangShardInformer(ctx)
		ctrl.startMultiNodeInitRetryLoop(ctx)
	} else {
		ctrl.startGangLoops(ctx)
	}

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
		podFactory := informers.NewSharedInformerFactoryWithOptions(
			c.clientset,
			defaultInformerResyncPeriod,
			informers.WithTweakListOptions(func(o *metav1.ListOptions) {
				o.LabelSelector = labelEnabled + "=true"
			}),
		)
		podInf := podFactory.Core().V1().Pods()
		_ = podInf.Informer().SetTransform(transformFn)
		_ = podInf.Informer().AddIndexers(cache.Indexers{
			podByMigrationIndex:   podMigrationIndexFunc,
			podByRestoreFromIndex: podRestoreFromIndexFunc,
		})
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
		disownedPodFactory := informers.NewSharedInformerFactoryWithOptions(
			c.clientset,
			defaultInformerResyncPeriod,
			informers.WithTweakListOptions(func(o *metav1.ListOptions) {
				o.LabelSelector = workload.LabelMigration + "," + labelEnabled + "!=true"
			}),
		)
		disownedPodInf := disownedPodFactory.Core().V1().Pods()
		_ = disownedPodInf.Informer().SetTransform(transformFn)
		_ = disownedPodInf.Informer().AddIndexers(cache.Indexers{
			podByMigrationIndex:   podMigrationIndexFunc,
			podByRestoreFromIndex: podRestoreFromIndexFunc,
		})
		nodeInf := kubeFactory.Core().V1().Nodes()
		_ = nodeInf.Informer().SetTransform(transformFn)
		_, _ = nodeInf.Informer().AddEventHandler(cache.ResourceEventHandlerFuncs{
			AddFunc:    func(obj interface{}) { c.recordNodeMachineFamilyFromObj(obj) },
			UpdateFunc: func(_, newObj interface{}) { c.recordNodeMachineFamilyFromObj(newObj) },
		})
		deployInf := kubeFactory.Apps().V1().Deployments()
		_ = deployInf.Informer().SetTransform(transformFn)
		rsFactory := informers.NewSharedInformerFactoryWithOptions(
			c.clientset,
			defaultInformerResyncPeriod,
			informers.WithTweakListOptions(func(o *metav1.ListOptions) {
				o.LabelSelector = labelEnabled + "=true"
			}),
		)
		rsInf := rsFactory.Apps().V1().ReplicaSets()
		_ = rsInf.Informer().SetTransform(transformFn)

		dynFactory := dynamicinformer.NewDynamicSharedInformerFactory(c.dynClient, defaultInformerResyncPeriod)
		hibInf := dynFactory.ForResource(hibernautGVR)
		_ = hibInf.Informer().SetTransform(transformFn)
		c.informersMu.Lock()
		c.standbyHibernautLister = hibInf.Lister()
		c.standbyHibernautInformerSynced = hibInf.Informer().HasSynced
		c.standbyPodIndexer = podInf.Informer().GetIndexer()
		c.standbyPodInformerSynced = podInf.Informer().HasSynced
		c.standbyDisownedPodIndexer = disownedPodInf.Informer().GetIndexer()
		c.standbyDisownedPodInformerSynced = disownedPodInf.Informer().HasSynced
		c.standbyJobLister = jobInf.Lister()
		c.standbyJobInformerSynced = jobInf.Informer().HasSynced
		c.standbyDeployLister = deployInf.Lister()
		c.standbyDeployInformerSynced = deployInf.Informer().HasSynced
		c.standbyRSLister = rsInf.Lister()
		c.standbyRSInformerSynced = rsInf.Informer().HasSynced
		c.standbyNodeLister = nodeInf.Lister()
		c.standbyNodeInformerSynced = nodeInf.Informer().HasSynced
		c.informersMu.Unlock()

		var syncFuncs []cache.InformerSynced
		syncFuncs = append(syncFuncs, jobInf.Informer().HasSynced, deployInf.Informer().HasSynced, rsInf.Informer().HasSynced, podInf.Informer().HasSynced, disownedPodInf.Informer().HasSynced, nodeInf.Informer().HasSynced, hibInf.Informer().HasSynced)
		tombstoneEntries := []struct {
			gvr  schema.GroupVersionResource
			kind string
		}{
			{gvr: jobSetGVR, kind: workload.KindJobSet},
			{gvr: pyTorchJobGVR, kind: workload.KindPyTorchJob},
		}
		if c.multiNodeConfigured() {
			tombstoneEntries = append(tombstoneEntries, struct {
				gvr  schema.GroupVersionResource
				kind string
			}{gvr: trainJobGVR, kind: workload.KindTrainJob})
		}
		if c.multiNodeRayConfigured() {
			tombstoneEntries = append(tombstoneEntries, struct {
				gvr  schema.GroupVersionResource
				kind string
			}{gvr: rayJobGVR, kind: workload.KindRayJob})
		}
		for _, entry := range tombstoneEntries {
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
			}
		}

		kubeFactory.Start(ctx.Done())
		rsFactory.Start(ctx.Done())
		podFactory.Start(ctx.Done())
		disownedPodFactory.Start(ctx.Done())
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
	if c.cpuTaintNodeCh == nil {
		c.cpuTaintNodeCh = make(chan string, 256)
	}
	go c.runCPUStartupTaintWorker(ctx)
	wakeHandler := cache.ResourceEventHandlerFuncs{
		AddFunc:    func(_ interface{}) { c.triggerReconcile() },
		UpdateFunc: func(_, _ interface{}) { c.triggerReconcile() },
		DeleteFunc: func(_ interface{}) { c.triggerReconcile() },
	}
	transformFn := c.informerTransformFunc()

	kubeFactory := informers.NewSharedInformerFactory(c.clientset, defaultInformerResyncPeriod)
	// Scope the controller Pod informer to hibernaut.gke.io/enabled=true so unopted-in
	// cluster Pod churn never enters controller memory, plus a strictly disjoint tiny informer
	// for disowned migration-tagged Pods that had hibernaut.gke.io/enabled stripped on disown.
	podFactory := informers.NewSharedInformerFactoryWithOptions(
		c.clientset,
		defaultInformerResyncPeriod,
		informers.WithTweakListOptions(func(o *metav1.ListOptions) {
			o.LabelSelector = labelEnabled + "=true"
		}),
	)
	podInf := podFactory.Core().V1().Pods()
	_ = podInf.Informer().SetTransform(transformFn)
	_ = podInf.Informer().AddIndexers(cache.Indexers{
		podByMigrationIndex:   podMigrationIndexFunc,
		podByRestoreFromIndex: podRestoreFromIndexFunc,
	})
	podEventHandler := cache.ResourceEventHandlerFuncs{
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
			if oldPod != nil && oldPod.ResourceVersion != "" && oldPod.ResourceVersion == newPod.ResourceVersion {
				return
			}
			if isHibernautManagedPod(newPod) || newPod.Namespace == c.podNamespace {
				c.triggerReconcile()
				return
			}
			if oldPod != nil && isHibernautManagedPod(oldPod) {
				c.triggerReconcile()
			}
		},
		DeleteFunc: func(obj interface{}) {
			c.recordParentTombstone(workload.KindPod, obj)
			c.triggerReconcile()
		},
	}
	_, _ = podInf.Informer().AddEventHandler(podEventHandler)

	disownedPodFactory := informers.NewSharedInformerFactoryWithOptions(
		c.clientset,
		defaultInformerResyncPeriod,
		informers.WithTweakListOptions(func(o *metav1.ListOptions) {
			o.LabelSelector = workload.LabelMigration + "," + labelEnabled + "!=true"
		}),
	)
	disownedPodInf := disownedPodFactory.Core().V1().Pods()
	_ = disownedPodInf.Informer().SetTransform(transformFn)
	_ = disownedPodInf.Informer().AddIndexers(cache.Indexers{
		podByMigrationIndex:   podMigrationIndexFunc,
		podByRestoreFromIndex: podRestoreFromIndexFunc,
	})
	_, _ = disownedPodInf.Informer().AddEventHandler(podEventHandler)

	ctrlNS := cmp.Or(strings.TrimSpace(c.podNamespace), "hibernaut-system")
	cpuAgentPodFactory := informers.NewSharedInformerFactoryWithOptions(
		c.clientset,
		defaultInformerResyncPeriod,
		informers.WithNamespace(ctrlNS),
		informers.WithTweakListOptions(func(o *metav1.ListOptions) {
			o.LabelSelector = cpuAgentAppLabelSelector
		}),
	)
	cpuAgentPodInf := cpuAgentPodFactory.Core().V1().Pods()
	_ = cpuAgentPodInf.Informer().SetTransform(transformFn)
	_, _ = cpuAgentPodInf.Informer().AddEventHandler(cache.ResourceEventHandlerFuncs{
		AddFunc: func(obj interface{}) {
			if p, ok := obj.(*corev1.Pod); ok && p != nil && p.Spec.NodeName != "" && isPodReadyConditionTrue(p) {
				c.enqueueCPUStartupTaintNode(p.Spec.NodeName)
			}
		},
		UpdateFunc: func(_, newObj interface{}) {
			if p, ok := newObj.(*corev1.Pod); ok && p != nil && p.Spec.NodeName != "" && isPodReadyConditionTrue(p) {
				c.enqueueCPUStartupTaintNode(p.Spec.NodeName)
			}
		},
	})

	nodeInf := kubeFactory.Core().V1().Nodes()
	_ = nodeInf.Informer().SetTransform(transformFn)
	_, _ = nodeInf.Informer().AddEventHandler(cache.ResourceEventHandlerFuncs{
		AddFunc: func(obj interface{}) {
			c.recordNodeMachineFamilyFromObj(obj)
			if n, ok := obj.(*corev1.Node); ok && n != nil && nodeHasCPUStartupTaint(n) {
				c.enqueueCPUStartupTaintNode(n.Name)
			}
			c.triggerReconcile()
		},
		UpdateFunc: func(oldObj, newObj interface{}) {
			c.recordNodeMachineFamilyFromObj(newObj)
			if n, ok := newObj.(*corev1.Node); ok && n != nil && nodeHasCPUStartupTaint(n) {
				c.enqueueCPUStartupTaintNode(n.Name)
			}
			if shouldWakeOnNodeUpdate(oldObj, newObj) {
				c.triggerReconcile()
			}
		},
		DeleteFunc: func(_ interface{}) { c.triggerReconcile() },
	})

	jobInf := kubeFactory.Batch().V1().Jobs()
	_ = jobInf.Informer().SetTransform(transformFn)
	_, _ = jobInf.Informer().AddEventHandler(wakeHandler)
	_, _ = jobInf.Informer().AddEventHandler(c.parentTombstoneHandler(workload.KindJob))

	stsInf := kubeFactory.Apps().V1().StatefulSets()
	_ = stsInf.Informer().SetTransform(transformFn)
	_, _ = stsInf.Informer().AddEventHandler(wakeHandler)

	isOptedInDeployment := func(obj interface{}) bool {
		if d, ok := obj.(cache.DeletedFinalStateUnknown); ok {
			obj = d.Obj
		}
		dep, ok := obj.(*appsv1.Deployment)
		return ok && dep != nil && (dep.Labels[labelEnabled] == "true" || dep.Spec.Template.Labels[labelEnabled] == "true")
	}
	deployInf := kubeFactory.Apps().V1().Deployments()
	_ = deployInf.Informer().SetTransform(transformFn)
	_, _ = deployInf.Informer().AddEventHandler(cache.ResourceEventHandlerFuncs{
		AddFunc: func(obj interface{}) {
			if isOptedInDeployment(obj) {
				c.triggerReconcile()
			}
		},
		UpdateFunc: func(oldObj, newObj interface{}) {
			if isOptedInDeployment(oldObj) || isOptedInDeployment(newObj) {
				c.triggerReconcile()
			}
		},
		DeleteFunc: func(obj interface{}) {
			if isOptedInDeployment(obj) {
				c.triggerReconcile()
			}
		},
	})

	rsFactory := informers.NewSharedInformerFactoryWithOptions(
		c.clientset,
		defaultInformerResyncPeriod,
		informers.WithTweakListOptions(func(o *metav1.ListOptions) {
			o.LabelSelector = labelEnabled + "=true"
		}),
	)
	rsInf := rsFactory.Apps().V1().ReplicaSets()
	_ = rsInf.Informer().SetTransform(transformFn)

	dynFactory := dynamicinformer.NewDynamicSharedInformerFactory(c.dynClient, defaultInformerResyncPeriod)
	hibInf := dynFactory.ForResource(hibernautGVR)
	_ = hibInf.Informer().SetTransform(transformFn)
	_, _ = hibInf.Informer().AddEventHandler(cache.ResourceEventHandlerFuncs{
		AddFunc: func(_ interface{}) { c.triggerReconcile() },
		UpdateFunc: func(oldObj, newObj interface{}) {
			if shouldWakeOnHibernautUpdate(oldObj, newObj) {
				c.triggerReconcile()
			}
		},
		DeleteFunc: func(_ interface{}) { c.triggerReconcile() },
	})

	var (
		jsLister  cache.GenericLister
		jsSynced  cache.InformerSynced
		ptjLister cache.GenericLister
		ptjSynced cache.InformerSynced
		tjLister  cache.GenericLister
		tjSynced  cache.InformerSynced
		lwsLister cache.GenericLister
		lwsSynced cache.InformerSynced
		rcLister  cache.GenericLister
		rcSynced  cache.InformerSynced
		rjLister  cache.GenericLister
		rjSynced  cache.InformerSynced
		ccLister  cache.GenericLister
		ccSynced  cache.InformerSynced
		kwLister  cache.GenericLister
		kwSynced  cache.InformerSynced
	)
	var pendingOptional []schema.GroupVersionResource
	initialStates := make(map[schema.GroupVersionResource]optionalCRDState, 9)
	initialNextProbe := make(map[schema.GroupVersionResource]time.Time, 9)
	initialUnsyncedStep := make(map[schema.GroupVersionResource]int, 9)
	schedulePending := func(gvr schema.GroupVersionResource, st optionalCRDState, doneAt time.Time) {
		pendingOptional = append(pendingOptional, gvr)
		if st == optionalCRDStateUnsynced {
			initialNextProbe[gvr] = doneAt.Add(optionalCRDUnsyncedBackoff(0))
			initialUnsyncedStep[gvr] = 1
		} else {
			initialNextProbe[gvr] = doneAt.Add(optionalCRDReprobeInterval)
			initialUnsyncedStep[gvr] = 0
		}
	}
	optionalGVRs := []schema.GroupVersionResource{jobSetGVR, pyTorchJobGVR}
	if c.multiNodeConfigured() {
		optionalGVRs = append(optionalGVRs, trainJobGVR, lwsGVR)
	} else {
		initialStates[trainJobGVR] = optionalCRDStateAbsent
		initialStates[lwsGVR] = optionalCRDStateAbsent
	}
	if c.multiNodeRayConfigured() {
		optionalGVRs = append(optionalGVRs, rayClusterGVR, rayJobGVR)
	} else {
		initialStates[rayClusterGVR] = optionalCRDStateAbsent
		initialStates[rayJobGVR] = optionalCRDStateAbsent
	}
	if curGCS := c.currentGCSClient(); curGCS == nil || !curGCS.IsS3() {
		optionalGVRs = append(optionalGVRs, computeClassGVR)
	} else {
		initialStates[computeClassGVR] = optionalCRDStateAbsent
	}
	for _, gvr := range optionalGVRs {
		st := c.probeOptionalCRDState(ctx, gvr, true)
		doneAt := c.now()
		initialStates[gvr] = st
		if st == optionalCRDStateSynced {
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
			case trainJobGVR:
				_, _ = inf.Informer().AddEventHandler(c.parentTombstoneHandler(workload.KindTrainJob))
				tjLister = inf.Lister()
				tjSynced = inf.Informer().HasSynced
			case lwsGVR:
				lwsLister = inf.Lister()
				lwsSynced = inf.Informer().HasSynced
			case rayClusterGVR:
				rcLister = inf.Lister()
				rcSynced = inf.Informer().HasSynced
			case rayJobGVR:
				_, _ = inf.Informer().AddEventHandler(c.parentTombstoneHandler(workload.KindRayJob))
				rjLister = inf.Lister()
				rjSynced = inf.Informer().HasSynced
			case computeClassGVR:
				ccLister = inf.Lister()
				ccSynced = inf.Informer().HasSynced
			}
		} else {
			schedulePending(gvr, st, doneAt)
		}
	}
	termEvictionIdx := &kueueEvictionIndex{}
	kueueWLHandler := c.kueueWorkloadEventHandler(termEvictionIdx)
	kwIdxRegistered := false
	kwV1B2State := c.probeOptionalCRDState(ctx, kueueWorkloadV1Beta2GVR, true)
	kwV1B2DoneAt := c.now()
	initialStates[kueueWorkloadV1Beta2GVR] = kwV1B2State
	if kwV1B2State == optionalCRDStateSynced {
		inf := dynFactory.ForResource(kueueWorkloadV1Beta2GVR)
		_ = inf.Informer().SetTransform(transformFn)
		reg, _ := inf.Informer().AddEventHandler(kueueWLHandler)
		kwLister = inf.Lister()
		kwSynced = informerAndHandlerSynced(inf.Informer(), reg)
		kwIdxRegistered = true
	} else {
		kwV1B1State := c.probeOptionalCRDState(ctx, kueueWorkloadV1Beta1GVR, true)
		kwV1B1DoneAt := c.now()
		initialStates[kueueWorkloadV1Beta1GVR] = kwV1B1State
		if kwV1B1State == optionalCRDStateSynced {
			inf := dynFactory.ForResource(kueueWorkloadV1Beta1GVR)
			_ = inf.Informer().SetTransform(transformFn)
			reg, _ := inf.Informer().AddEventHandler(kueueWLHandler)
			kwLister = inf.Lister()
			kwSynced = informerAndHandlerSynced(inf.Informer(), reg)
			kwIdxRegistered = true
		} else {
			schedulePending(kueueWorkloadV1Beta2GVR, kwV1B2State, kwV1B2DoneAt)
			schedulePending(kueueWorkloadV1Beta1GVR, kwV1B1State, kwV1B1DoneAt)
		}
	}

	podSynced := podInf.Informer().HasSynced
	disownedPodSynced := disownedPodInf.Informer().HasSynced
	cpuAgentPodSynced := cpuAgentPodInf.Informer().HasSynced
	nodeSynced := nodeInf.Informer().HasSynced
	jobSynced := jobInf.Informer().HasSynced
	stsSynced := stsInf.Informer().HasSynced
	deploySynced := deployInf.Informer().HasSynced
	rsSynced := rsInf.Informer().HasSynced
	hibSynced := hibInf.Informer().HasSynced

	c.informersMu.Lock()
	myGen := c.informerGen.Add(1)
	c.informersSynced.Store(false)
	c.podLister = podInf.Lister()
	c.podIndexer = podInf.Informer().GetIndexer()
	c.podInformerSynced = podSynced
	c.disownedPodLister = disownedPodInf.Lister()
	c.disownedPodIndexer = disownedPodInf.Informer().GetIndexer()
	c.disownedPodInformerSynced = disownedPodSynced
	c.cpuAgentPodLister = cpuAgentPodInf.Lister()
	c.cpuAgentPodInformerSynced = cpuAgentPodSynced
	c.nodeLister = nodeInf.Lister()
	c.nodeInformerSynced = nodeSynced
	c.jobLister = jobInf.Lister()
	c.jobInformerSynced = jobSynced
	c.stsLister = stsInf.Lister()
	c.stsInformerSynced = stsSynced
	c.deployLister = deployInf.Lister()
	c.deployInformerSynced = deploySynced
	c.rsLister = rsInf.Lister()
	c.rsInformerSynced = rsSynced
	c.hibernautLister = hibInf.Lister()
	c.hibernautInformerSynced = hibSynced
	c.jobSetLister = jsLister
	c.jobSetInformerSynced = jsSynced
	c.pyTorchJobLister = ptjLister
	c.pyTorchJobInformerSynced = ptjSynced
	c.trainJobLister = tjLister
	c.trainJobInformerSynced = tjSynced
	c.lwsLister = lwsLister
	c.lwsInformerSynced = lwsSynced
	c.rayClusterLister = rcLister
	c.rayClusterInformerSynced = rcSynced
	c.rayJobLister = rjLister
	c.rayJobInformerSynced = rjSynced
	c.computeClassLister = ccLister
	c.computeClassInformerSynced = ccSynced
	c.kueueWorkloadLister = kwLister
	c.kueueWorkloadInformerSynced = kwSynced
	if kwIdxRegistered {
		c.kueueEvictionIdx = termEvictionIdx
	} else {
		c.kueueEvictionIdx = nil
	}
	c.kueueEvictionIdxReady.Store(kwIdxRegistered)
	c.dynFactory = dynFactory
	c.optionalWakeHandler = wakeHandler
	c.pendingOptionalGVRs = pendingOptional
	c.optionalCRDStates = initialStates
	c.optionalCRDNextProbe = initialNextProbe
	c.optionalCRDUnsyncedStep = initialUnsyncedStep
	c.lastOptionalCRDProbe = c.now()
	c.informersMu.Unlock()
	c.resetRequeueAtMemo()

	kubeFactory.Start(ctx.Done())
	rsFactory.Start(ctx.Done())
	podFactory.Start(ctx.Done())
	disownedPodFactory.Start(ctx.Done())
	cpuAgentPodFactory.Start(ctx.Done())
	dynFactory.Start(ctx.Done())

	syncCtx, cancel := context.WithTimeout(ctx, 10*time.Second)
	defer cancel()
	syncFuncs := []cache.InformerSynced{podSynced, disownedPodSynced, cpuAgentPodSynced, nodeSynced, jobSynced, stsSynced, deploySynced, rsSynced, hibSynced}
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
			c.disownedPodLister = nil
			c.disownedPodIndexer = nil
			c.disownedPodInformerSynced = nil
			c.cpuAgentPodLister = nil
			c.cpuAgentPodInformerSynced = nil
			c.nodeLister = nil
			c.nodeInformerSynced = nil
			c.jobLister = nil
			c.jobInformerSynced = nil
			c.stsLister = nil
			c.stsInformerSynced = nil
			c.deployLister = nil
			c.deployInformerSynced = nil
			c.rsLister = nil
			c.rsInformerSynced = nil
			c.hibernautLister = nil
			c.hibernautInformerSynced = nil
			c.jobSetLister = nil
			c.jobSetInformerSynced = nil
			c.pyTorchJobLister = nil
			c.pyTorchJobInformerSynced = nil
			c.trainJobLister = nil
			c.trainJobInformerSynced = nil
			c.lwsLister = nil
			c.lwsInformerSynced = nil
			c.rayClusterLister = nil
			c.rayClusterInformerSynced = nil
			c.rayJobLister = nil
			c.rayJobInformerSynced = nil
			c.computeClassLister = nil
			c.computeClassInformerSynced = nil
			c.kueueWorkloadLister = nil
			c.kueueWorkloadInformerSynced = nil
			c.kueueEvictionIdx = nil
			c.kueueEvictionIdxReady.Store(false)
			c.dynFactory = nil
			c.pendingOptionalGVRs = nil
			c.optionalCRDStates = nil
			c.optionalCRDNextProbe = nil
			c.optionalCRDUnsyncedStep = nil
			c.resetRequeueAtMemo()
		}
		c.informersMu.Unlock()
	}(myGen)
}

func parseAgentNodeSelectorEnv(raw string) (map[string]string, error) {
	return parseNodeSelectorEnv("HIBERNAUT_AGENT_NODE_SELECTOR", raw)
}

func parseNodeSelectorEnv(envName, raw string) (map[string]string, error) {
	trimmed := strings.TrimSpace(raw)
	if trimmed == "" || trimmed == "{}" || trimmed == "null" {
		return nil, nil
	}
	if strings.HasPrefix(trimmed, "{") {
		var parsed map[string]string
		if err := json.Unmarshal([]byte(trimmed), &parsed); err != nil {
			return nil, fmt.Errorf("parse JSON %s: %w", envName, err)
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
			return nil, fmt.Errorf("invalid key=value entry %q in %s", pair, envName)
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
	"gang-pin-delete-deferred",
	"gang-pin-active-deferred",
	"gang-pin-prune-deferred",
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

type optionalCRDState int

const (
	optionalCRDStateAbsent optionalCRDState = iota
	optionalCRDStateForbidden
	optionalCRDStateUnsynced
	optionalCRDStateSynced
)

func (s optionalCRDState) String() string {
	switch s {
	case optionalCRDStateAbsent:
		return "absent"
	case optionalCRDStateForbidden:
		return "forbidden"
	case optionalCRDStateUnsynced:
		return "unsynced"
	case optionalCRDStateSynced:
		return "synced"
	default:
		return "unknown"
	}
}

type discoveryResult struct {
	resources *metav1.APIResourceList
	err       error
}

type discoveryCall struct {
	done    chan struct{}
	res     discoveryResult
	waiters int
}

var optionalCRDUnsyncedBackoffSchedule = []time.Duration{
	5 * time.Second,
	15 * time.Second,
	60 * time.Second,
}

func optionalCRDUnsyncedBackoff(step int) time.Duration {
	if step <= 0 {
		return optionalCRDUnsyncedBackoffSchedule[0]
	}
	if step >= len(optionalCRDUnsyncedBackoffSchedule) {
		return optionalCRDUnsyncedBackoffSchedule[len(optionalCRDUnsyncedBackoffSchedule)-1]
	}
	return optionalCRDUnsyncedBackoffSchedule[step]
}

func (c *Controller) discoverGroupVersionResources(ctx context.Context, gv string) (*metav1.APIResourceList, error) {
	if c == nil || c.clientset == nil || c.clientset.Discovery() == nil {
		return nil, nil
	}
	disc := c.clientset.Discovery()
	if ctxDisc, ok := disc.(discovery.ServerResourcesInterfaceWithContext); ok {
		return ctxDisc.ServerResourcesForGroupVersionWithContext(ctx, gv)
	}
	return c.discoverGroupVersionResourcesLegacy(ctx, disc, gv)
}

// discoverGroupVersionResourcesLegacy deduplicates concurrent non-context discovery calls
// per GroupVersion so a slow API server cannot accumulate unbounded goroutines across retries.
func (c *Controller) discoverGroupVersionResourcesLegacy(ctx context.Context, disc discovery.DiscoveryInterface, gv string) (*metav1.APIResourceList, error) {
	c.optionalDiscoveryMu.Lock()
	if c.optionalDiscoveryInFlight == nil {
		c.optionalDiscoveryInFlight = make(map[string]*discoveryCall)
	}
	call, exists := c.optionalDiscoveryInFlight[gv]
	if !exists {
		call = &discoveryCall{done: make(chan struct{})}
		c.optionalDiscoveryInFlight[gv] = call
		go func() {
			res, err := disc.ServerResourcesForGroupVersion(gv)
			call.res = discoveryResult{resources: res, err: err}
			c.optionalDiscoveryMu.Lock()
			delete(c.optionalDiscoveryInFlight, gv)
			c.optionalDiscoveryMu.Unlock()
			close(call.done)
		}()
	}
	call.waiters++
	c.optionalDiscoveryMu.Unlock()
	select {
	case <-call.done:
		return call.res.resources, call.res.err
	case <-ctx.Done():
		return nil, ctx.Err()
	}
}

func (c *Controller) hasOptionalCRDResource(ctx context.Context, gvr schema.GroupVersionResource) bool {
	return c.probeOptionalCRDResource(ctx, gvr, true)
}

func (c *Controller) probeOptionalCRDResource(ctx context.Context, gvr schema.GroupVersionResource, logNotInstalled bool) bool {
	return c.probeOptionalCRDState(ctx, gvr, logNotInstalled) == optionalCRDStateSynced
}

func (c *Controller) probeOptionalCRDState(ctx context.Context, gvr schema.GroupVersionResource, logResult bool) optionalCRDState {
	if c == nil || c.dynClient == nil {
		return optionalCRDStateAbsent
	}
	if gvr == computeClassGVR {
		if curGCS := c.currentGCSClient(); curGCS != nil && curGCS.IsS3() {
			return optionalCRDStateAbsent
		}
	}
	baseCtx := ctx
	if baseCtx == nil {
		baseCtx = context.Background()
	}
	probeCtx, cancel := context.WithTimeout(baseCtx, 3*time.Second)
	defer cancel()

	if c.clientset != nil && c.clientset.Discovery() != nil {
		gv := gvr.GroupVersion().String()
		resList, dErr := c.discoverGroupVersionResources(probeCtx, gv)
		if dErr != nil {
			if apierrors.IsNotFound(dErr) || meta.IsNoMatchError(dErr) {
				if logResult {
					c.log.Info("Optional CRD not yet installed at startup; will re-probe periodically in background",
						"group", gvr.Group, "version", gvr.Version, "resource", gvr.Resource)
				}
				return optionalCRDStateAbsent
			}
			if apierrors.IsForbidden(dErr) {
				if logResult {
					c.log.Info("Optional CRD discovery forbidden by RBAC; retaining existing snapshots until access is restored",
						"group", gvr.Group, "version", gvr.Version, "resource", gvr.Resource)
				}
				return optionalCRDStateForbidden
			}
			if logResult {
				c.log.Info("Optional CRD discovery failed transiently; will retry with backoff and retain existing snapshots",
					"group", gvr.Group, "version", gvr.Version, "resource", gvr.Resource, "error", dErr.Error())
			}
			return optionalCRDStateUnsynced
		}
		if resList != nil {
			foundResource := false
			for _, r := range resList.APIResources {
				if r.Name == gvr.Resource {
					foundResource = true
					break
				}
			}
			if !foundResource {
				if logResult {
					c.log.Info("Optional CRD resource not present in discovered GroupVersion; will re-probe periodically in background",
						"group", gvr.Group, "version", gvr.Version, "resource", gvr.Resource)
				}
				return optionalCRDStateAbsent
			}
		}
	}

	// Probe RBAC with a bounded Limit=1 LIST and ResourceVersion UNSET (not "0") so API
	// servers without watch-cache pagination enforce the page limit and 403 Forbidden is
	// distinguished from transient errors.
	list, err := listOptionalDynamicResourceWithOptions(probeCtx, c.dynClient, gvr, metav1.ListOptions{Limit: 1})
	if err == nil && list == nil {
		return optionalCRDStateAbsent
	}
	if err != nil {
		if apierrors.IsNotFound(err) || meta.IsNoMatchError(err) {
			if logResult {
				c.log.Info("Optional CRD not yet installed at startup; will re-probe periodically in background",
					"group", gvr.Group, "version", gvr.Version, "resource", gvr.Resource)
			}
			return optionalCRDStateAbsent
		}
		if apierrors.IsForbidden(err) {
			if logResult {
				c.log.Info("Optional CRD watch skipped because RBAC is not granted (for example computeClasses.enabled=false or storage.provider=s3)",
					"group", gvr.Group, "version", gvr.Version, "resource", gvr.Resource)
			}
			return optionalCRDStateForbidden
		}
		if logResult {
			c.log.Info("Optional CRD probe LIST failed transiently; will retry with backoff and retain existing snapshots",
				"group", gvr.Group, "version", gvr.Version, "resource", gvr.Resource, "error", err.Error())
		}
		return optionalCRDStateUnsynced
	}
	return optionalCRDStateSynced
}

func (c *Controller) probePendingOptionalCRDs(ctx context.Context) {
	if c == nil {
		return
	}
	now := c.now()
	c.informersMu.RLock()
	startGen := c.informerGen.Load()
	pendingCount := len(c.pendingOptionalGVRs)
	lastProbe := c.lastOptionalCRDProbe
	dynFac := c.dynFactory
	wakeHandler := c.optionalWakeHandler
	pendingSnapshot := slices.Clone(c.pendingOptionalGVRs)
	nextProbeSnapshot := make(map[schema.GroupVersionResource]time.Time, len(c.optionalCRDNextProbe))
	for k, v := range c.optionalCRDNextProbe {
		nextProbeSnapshot[k] = v
	}
	stepSnapshot := make(map[schema.GroupVersionResource]int, len(c.optionalCRDUnsyncedStep))
	for k, v := range c.optionalCRDUnsyncedStep {
		stepSnapshot[k] = v
	}
	c.informersMu.RUnlock()

	if pendingCount == 0 {
		return
	}

	var due []schema.GroupVersionResource
	dueSet := make(map[schema.GroupVersionResource]bool, len(pendingSnapshot))
	for _, gvr := range pendingSnapshot {
		nextAt := nextProbeSnapshot[gvr]
		isDue := false
		if !nextAt.IsZero() {
			isDue = !now.Before(nextAt)
		} else {
			isDue = lastProbe.IsZero() || now.Sub(lastProbe) >= optionalCRDReprobeInterval
		}
		if isDue {
			due = append(due, gvr)
			dueSet[gvr] = true
		}
	}
	if len(due) == 0 {
		return
	}

	var remaining []schema.GroupVersionResource
	var newlyDiscovered []schema.GroupVersionResource
	probedStates := make(map[schema.GroupVersionResource]optionalCRDState, len(due))
	probedAt := make(map[schema.GroupVersionResource]time.Time, len(due))
	kueueWorkloadDiscovered := false
	for _, gvr := range pendingSnapshot {
		if !dueSet[gvr] {
			remaining = append(remaining, gvr)
			continue
		}
		if (gvr == kueueWorkloadV1Beta2GVR || gvr == kueueWorkloadV1Beta1GVR) && kueueWorkloadDiscovered {
			continue
		}
		st := c.probeOptionalCRDState(ctx, gvr, false)
		probedStates[gvr] = st
		probedAt[gvr] = c.now()
		if st == optionalCRDStateSynced {
			newlyDiscovered = append(newlyDiscovered, gvr)
			if gvr == kueueWorkloadV1Beta2GVR || gvr == kueueWorkloadV1Beta1GVR {
				kueueWorkloadDiscovered = true
			}
		} else {
			remaining = append(remaining, gvr)
		}
	}
	if kueueWorkloadDiscovered {
		filtered := remaining[:0]
		for _, gvr := range remaining {
			if gvr == kueueWorkloadV1Beta2GVR || gvr == kueueWorkloadV1Beta1GVR {
				continue
			}
			filtered = append(filtered, gvr)
		}
		remaining = filtered
	}

	c.informersMu.Lock()
	if startGen != 0 && c.informerGen.Load() != startGen {
		c.informersMu.Unlock()
		return
	}
	if c.optionalCRDStates == nil {
		c.optionalCRDStates = make(map[schema.GroupVersionResource]optionalCRDState)
	}
	if c.optionalCRDNextProbe == nil {
		c.optionalCRDNextProbe = make(map[schema.GroupVersionResource]time.Time)
	}
	if c.optionalCRDUnsyncedStep == nil {
		c.optionalCRDUnsyncedStep = make(map[schema.GroupVersionResource]int)
	}
	for gvr, st := range probedStates {
		c.optionalCRDStates[gvr] = st
		finishedAt := probedAt[gvr]
		if finishedAt.IsZero() {
			finishedAt = c.now()
		}
		if st == optionalCRDStateUnsynced {
			step := stepSnapshot[gvr]
			c.optionalCRDNextProbe[gvr] = finishedAt.Add(optionalCRDUnsyncedBackoff(step))
			c.optionalCRDUnsyncedStep[gvr] = step + 1
		} else if st == optionalCRDStateSynced {
			delete(c.optionalCRDNextProbe, gvr)
			delete(c.optionalCRDUnsyncedStep, gvr)
		} else {
			c.optionalCRDNextProbe[gvr] = finishedAt.Add(optionalCRDReprobeInterval)
			c.optionalCRDUnsyncedStep[gvr] = 0
		}
	}
	c.lastOptionalCRDProbe = c.now()
	c.pendingOptionalGVRs = remaining
	if dynFac != nil && len(newlyDiscovered) > 0 {
		transformFn := c.informerTransformFunc()
		for _, gvr := range newlyDiscovered {
			if (gvr == kueueWorkloadV1Beta2GVR || gvr == kueueWorkloadV1Beta1GVR) && c.kueueWorkloadLister != nil {
				continue
			}
			inf := dynFac.ForResource(gvr)
			_ = inf.Informer().SetTransform(transformFn)
			switch gvr {
			case jobSetGVR:
				_, _ = inf.Informer().AddEventHandler(wakeHandler)
				_, _ = inf.Informer().AddEventHandler(c.parentTombstoneHandler(workload.KindJobSet))
				c.jobSetLister = inf.Lister()
				c.jobSetInformerSynced = inf.Informer().HasSynced
			case pyTorchJobGVR:
				_, _ = inf.Informer().AddEventHandler(wakeHandler)
				_, _ = inf.Informer().AddEventHandler(c.parentTombstoneHandler(workload.KindPyTorchJob))
				c.pyTorchJobLister = inf.Lister()
				c.pyTorchJobInformerSynced = inf.Informer().HasSynced
			case trainJobGVR:
				_, _ = inf.Informer().AddEventHandler(wakeHandler)
				_, _ = inf.Informer().AddEventHandler(c.parentTombstoneHandler(workload.KindTrainJob))
				c.trainJobLister = inf.Lister()
				c.trainJobInformerSynced = inf.Informer().HasSynced
			case lwsGVR:
				_, _ = inf.Informer().AddEventHandler(wakeHandler)
				c.lwsLister = inf.Lister()
				c.lwsInformerSynced = inf.Informer().HasSynced
			case rayClusterGVR:
				_, _ = inf.Informer().AddEventHandler(wakeHandler)
				c.rayClusterLister = inf.Lister()
				c.rayClusterInformerSynced = inf.Informer().HasSynced
			case rayJobGVR:
				_, _ = inf.Informer().AddEventHandler(wakeHandler)
				_, _ = inf.Informer().AddEventHandler(c.parentTombstoneHandler(workload.KindRayJob))
				c.rayJobLister = inf.Lister()
				c.rayJobInformerSynced = inf.Informer().HasSynced
			case computeClassGVR:
				_, _ = inf.Informer().AddEventHandler(wakeHandler)
				c.computeClassLister = inf.Lister()
				c.computeClassInformerSynced = inf.Informer().HasSynced
			case kueueWorkloadV1Beta2GVR, kueueWorkloadV1Beta1GVR:
				termEvictionIdx := &kueueEvictionIndex{}
				reg, _ := inf.Informer().AddEventHandler(c.kueueWorkloadEventHandler(termEvictionIdx))
				c.kueueEvictionIdx = termEvictionIdx
				c.kueueWorkloadLister = inf.Lister()
				c.kueueWorkloadInformerSynced = informerAndHandlerSynced(inf.Informer(), reg)
				c.kueueEvictionIdxReady.Store(true)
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

var errAdmissionVerifyBudgetExhausted = errors.New("admission webhook deadline budget exhausted before snapshot verification")

func parseAdmissionVerifyTimeoutEnv(raw string) (time.Duration, bool, bool) {
	trimmed := strings.TrimSpace(raw)
	if trimmed == "" {
		return defaultAdmissionVerifyTimeout, false, false
	}
	secs, err := strconv.Atoi(trimmed)
	if err != nil {
		return defaultAdmissionVerifyTimeout, false, true
	}
	d := time.Duration(secs) * time.Second
	if d < minAdmissionVerifyTimeout {
		return minAdmissionVerifyTimeout, true, false
	}
	if d > maxAdmissionVerifyTimeout {
		return maxAdmissionVerifyTimeout, true, false
	}
	return d, false, false
}

func (c *Controller) effectiveAdmissionDeadlineBudget() time.Duration {
	if c != nil && c.admissionDeadlineBudget > 0 {
		return c.admissionDeadlineBudget
	}
	return defaultAdmissionDeadlineBudget
}

func (c *Controller) effectiveAdmissionVerifyTimeout() time.Duration {
	if c != nil && c.admissionVerifyTimeout > 0 {
		return c.admissionVerifyTimeout
	}
	return defaultAdmissionVerifyTimeout
}

func (c *Controller) effectiveAdmissionVerifyDeadlineSlack() time.Duration {
	if c != nil && c.admissionVerifyDeadlineSlack > 0 {
		return c.admissionVerifyDeadlineSlack
	}
	return defaultAdmissionVerifyDeadlineSlack
}

func (c *Controller) effectiveTerminatingPodWaitBudget() time.Duration {
	if c != nil && c.terminatingPodWaitBudget > 0 {
		return c.terminatingPodWaitBudget
	}
	return defaultTerminatingPodWaitBudget
}

func (c *Controller) admissionVerifyContext(ctx context.Context, admissionDeadline time.Time) (context.Context, context.CancelFunc, error) {
	remaining := admissionDeadline.Sub(c.now()) - c.effectiveAdmissionVerifyDeadlineSlack()
	if remaining <= 0 {
		return nil, func() {}, fmt.Errorf("%w: %w", errAdmissionVerifyBudgetExhausted, context.DeadlineExceeded)
	}
	timeout := c.effectiveAdmissionVerifyTimeout()
	if remaining < timeout {
		timeout = remaining
	}
	vCtx, cancel := context.WithTimeout(ctx, timeout)
	return vCtx, cancel, nil
}

func sleepWithContext(ctx context.Context, d time.Duration) bool {
	if d <= 0 {
		return ctx.Err() == nil
	}
	timer := time.NewTimer(d)
	defer timer.Stop()
	select {
	case <-ctx.Done():
		return false
	case <-timer.C:
		return true
	}
}
