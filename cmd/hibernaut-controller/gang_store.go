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
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"maps"
	"math/rand/v2"
	"net/http"
	"net/netip"
	"slices"
	"sort"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/labels"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/client-go/informers"
	corelisters "k8s.io/client-go/listers/core/v1"
	"k8s.io/client-go/tools/cache"

	"github.com/gke-labs/hibernaut/pkg/gang"
	"github.com/gke-labs/hibernaut/pkg/gcsstore"
)

const (
	gangStoreMaxCASAttempts        = 24
	gangStoreMinJitterMS           = 5
	gangStoreMaxJitterMS           = 40
	gangGroupCommitWindow          = 10 * time.Millisecond
	gangGroupCommitMaxBatch        = 256
	gangGroupCommitDrainMaxAttempt = 8
	gangShardCASAttemptTimeout     = 5 * time.Second
	gangShardStrictMarshalBytes    = 600 * 1024
	gangShardMaxConfigMapBytes     = 1024 * 1024
	gangManifestFlushTimeout       = 10 * time.Second
	gangManifestFlushConcurrency   = 16
	gangWarningRateLimit           = time.Minute
	gangManifestConflictBackoff    = 30 * time.Second
	gangRateLimitMapMaxEntries     = 512
	gangPinCachePositiveDefaultTTL = 30 * time.Second
	gangPinCacheNegativeDefaultTTL = 2 * time.Second
	gangPinCacheErrorDefaultTTL    = 30 * time.Second
	gangPinCacheDefaultTTL         = gangPinCacheNegativeDefaultTTL
	gangPinScanConcurrency         = 4
	gangShardDeletedUIDRingSize    = 16
	gangDecodedShardCacheMax       = 64
	gangWKeyReservationPrefix      = "wkey."
	gangWKeyOrphanSweepInterval    = time.Minute
	gangStateLabelPartOfKey        = "app.kubernetes.io/part-of"
	gangStateLabelPartOfVal        = "gke-hibernaut"
	gangStateLabelComponentKey     = "app.kubernetes.io/component"
	gangStateLabelComponentVal     = "gang-state"
	gangStateLabelSelector         = "app.kubernetes.io/part-of=gke-hibernaut,app.kubernetes.io/component=gang-state"
)

var (
	errGangNeedsHydration   = errors.New("gang record requires cross-cluster hydration")
	errGangBatchRetryStrict = errors.New("gang shard batch requires strict cloned replay")
)

// gangRetryableAdmissionError marks transient cross-cluster hydration, claim contention,
// stale-read, cluster-ID, or opening-fence failures that must reject admission with HTTP 503
// instead of starting cold.
type gangRetryableAdmissionError struct {
	err error
}

func (e *gangRetryableAdmissionError) Error() string {
	if e == nil || e.err == nil {
		return "gang admission temporarily unavailable; retry"
	}
	return e.err.Error()
}

func (e *gangRetryableAdmissionError) Unwrap() error {
	if e == nil {
		return nil
	}
	return e.err
}

func newGangRetryableError(format string, args ...any) error {
	return &gangRetryableAdmissionError{err: fmt.Errorf(format, args...)}
}

// gangStateCapacityError reports that a gang ConfigMap shard cannot accept a new gang or
// non-abort growth without exceeding its configured capacity guard.
type gangStateCapacityError struct {
	shard string
	msg   string
}

func (e *gangStateCapacityError) Error() string {
	if e == nil || e.msg == "" {
		return gang.ReasonStateCapacityExceeded
	}
	return e.msg
}

// gangConflictAdmissionError marks a deterministic workload-key collision that rejects
// admission with HTTP 409 Conflict and an accompanying warning.
type gangConflictAdmissionError struct {
	msg string
}

func (e *gangConflictAdmissionError) Error() string {
	if e == nil || e.msg == "" {
		return gang.ReasonConfigConflict
	}
	return e.msg
}

// gangForbiddenAdmissionError marks a terminal fail-closed gang admission denial
// (for example, an exhausted required gang snapshot under fallback-policy=Fail).
type gangForbiddenAdmissionError struct {
	msg string
}

func (e *gangForbiddenAdmissionError) Error() string {
	if e == nil || e.msg == "" {
		return "gang admission forbidden"
	}
	return e.msg
}

func gangAdmissionErrorStatus(err error) (metav1.StatusReason, int32) {
	var forbiddenErr *gangForbiddenAdmissionError
	if errors.As(err, &forbiddenErr) {
		return metav1.StatusReasonForbidden, http.StatusForbidden
	}
	var conflictErr *gangConflictAdmissionError
	if errors.As(err, &conflictErr) {
		return metav1.StatusReasonConflict, http.StatusConflict
	}
	var retryErr *gangRetryableAdmissionError
	var capErr *gangStateCapacityError
	if errors.As(err, &retryErr) || errors.As(err, &capErr) {
		return metav1.StatusReasonServiceUnavailable, http.StatusServiceUnavailable
	}
	return metav1.StatusReasonInternalError, http.StatusInternalServerError
}

func gangStateShardLabels() map[string]string {
	return map[string]string{
		gangStateLabelPartOfKey:    gangStateLabelPartOfVal,
		gangStateLabelComponentKey: gangStateLabelComponentVal,
	}
}

func hasGangStateShardLabels(cm *corev1.ConfigMap) bool {
	if cm == nil || cm.Labels == nil {
		return false
	}
	return cm.Labels[gangStateLabelPartOfKey] == gangStateLabelPartOfVal &&
		cm.Labels[gangStateLabelComponentKey] == gangStateLabelComponentVal
}

type gangMutateReq struct {
	ctx              context.Context
	key              string
	fn               func(cur *gang.Record) (*gang.Record, bool, error)
	directivesSynced bool
	batchReadOnly    bool
	done             chan struct{}
	rec              *gang.Record
	changed          bool
	err              error
}

type gangDecodedRecordEntry struct {
	raw string
	rec *gang.Record
}

type gangDecodedShardCache struct {
	mu      sync.RWMutex
	uid     types.UID
	rv      string
	entries map[string]gangDecodedRecordEntry
}

type gangShardCommitter struct {
	mu      sync.Mutex
	queue   []*gangMutateReq
	running bool
	fullCh  chan struct{}
}

type gangController struct {
	enabled               bool
	rayEnabled            bool
	vipCIDR               netip.Prefix
	restoreBarrierTimeout time.Duration
	holdPolicy            gang.HoldPolicy
	registry              *gang.Registry
	shardMu               [gang.NumStateShards]sync.Mutex
	committers            [gang.NumStateShards]gangShardCommitter
	fanOut                gangFanOutPool
	hydrateSF             snapshotSingleflightGroup
	wkeySF                snapshotSingleflightGroup
	clusterIDMu           sync.Mutex
	clusterID             string
	casAttemptTimeout     time.Duration
	skippedManifestsTotal atomic.Int64

	shardInfMu            sync.RWMutex
	loopCtx               context.Context
	shardInfCancel        context.CancelFunc
	shardInfStarted       bool
	shardLister           corelisters.ConfigMapLister
	shardSynced           cache.InformerSynced
	lastShardCM           [gang.NumStateShards]*corev1.ConfigMap
	shardDeleteSeq        [gang.NumStateShards]uint64
	shardUIDlessDeleteSeq [gang.NumStateShards]uint64
	shardDeletedUIDs      [gang.NumStateShards][]types.UID
	decodedShards         [gang.NumStateShards]gangDecodedShardCache

	flushMu      sync.Mutex
	flushActive  map[string]bool
	flushPending map[string]func(context.Context)
	flushWait    map[string]chan struct{}
	flushCount   int
	flushSem     chan struct{}
	flushIdleCh  chan struct{}

	warnMu               sync.Mutex
	lastWarnAt           map[string]time.Time
	manifestBackoffUntil map[string]time.Time
	openFenceBackoff     map[string]time.Time
	openFenceLastErr     map[string]string
	lastWKeySweepAt      time.Time

	seedMu        sync.Mutex
	seedInFlight  map[string]int
	seedReleasing map[string]chan struct{}

	pinCacheMu         sync.Mutex
	pinCacheTTL        time.Duration // negative pin cache TTL (clamped to <= 2s when positive)
	pinCachePosTTL     time.Duration // positive pin cache TTL (30s in production, invalidated on tombstone)
	pinCacheErrTTL     time.Duration // scan error cache TTL (30s in production, never caches caller cancel)
	pinCacheGen        uint64
	pinCacheKey        string
	pinCacheAt         time.Time
	pinCacheIDs        map[string]bool
	pinCacheBuckets    map[string]bool
	pinCacheUnbucketed bool
	pinCacheErr        error
	pinCacheErrKey     string
	pinCacheErrGen     uint64
	pinCacheErrAt      time.Time
	pinScanSF          snapshotSingleflightGroup
}

func (c *Controller) currentGang() *gangController {
	if c == nil {
		return nil
	}
	c.gangMu.RLock()
	g := c.gang
	c.gangMu.RUnlock()
	return g
}

func (c *Controller) currentGangState() (*gangController, string, bool) {
	if c == nil {
		return nil, "", false
	}
	c.gangMu.RLock()
	g := c.gang
	reason := c.gangDegradedReason
	permanent := c.gangDegradedPermanent
	c.gangMu.RUnlock()
	return g, reason, permanent
}

func (c *Controller) gangDegradedState() (string, bool) {
	if c == nil {
		return "", false
	}
	c.gangMu.RLock()
	reason := c.gangDegradedReason
	permanent := c.gangDegradedPermanent
	c.gangMu.RUnlock()
	return reason, permanent
}

func (c *Controller) multiNodeActive() bool {
	g := c.currentGang()
	return g != nil && g.enabled
}

func (c *Controller) multiNodeRayActive() bool {
	g := c.currentGang()
	return g != nil && g.enabled && g.rayEnabled
}

// multiNodeConfigured reports whether multi-node coordination is enabled in
// configuration, including when startup preflight degraded it (enabled=false).
// Retention, desired-set, live-check, GC pinning, and informer gates use this
// so a degraded replica never discards active or suspended gang state.
func (c *Controller) multiNodeConfigured() bool {
	if c == nil {
		return false
	}
	c.gangMu.RLock()
	configured := c.gang != nil || c.gangDegradedReason != ""
	c.gangMu.RUnlock()
	return configured
}

func (c *Controller) multiNodeRayConfigured() bool {
	g := c.currentGang()
	return g != nil && g.rayEnabled
}

func (c *Controller) gangNamespace() string {
	return cmp.Or(strings.TrimSpace(c.podNamespace), "hibernaut-system")
}

func (c *Controller) gangBackgroundContext() context.Context {
	g := c.currentGang()
	if g == nil {
		return context.Background()
	}
	g.shardInfMu.RLock()
	ctx := g.loopCtx
	g.shardInfMu.RUnlock()
	if ctx == nil {
		return context.Background()
	}
	return ctx
}

// startGangShardInformer starts the namespace-scoped, label-selected ConfigMap informer
// backing gang shard reads on both active and degraded multi-node replicas.
func (c *Controller) startGangShardInformer(ctx context.Context) {
	if c == nil || !c.multiNodeConfigured() {
		return
	}
	g := c.currentGang()
	if g == nil {
		return
	}
	kubeClient := c.gangKubeClient()
	if kubeClient == nil {
		return
	}
	if ctx == nil {
		ctx = context.Background()
	}
	g.shardInfMu.Lock()
	if g.loopCtx == nil {
		g.loopCtx = ctx
	}
	if g.shardInfStarted {
		g.shardInfMu.Unlock()
		return
	}
	infCtx, cancel := context.WithCancel(ctx)
	ns := c.gangNamespace()
	factory := informers.NewSharedInformerFactoryWithOptions(
		kubeClient,
		0,
		informers.WithNamespace(ns),
		informers.WithTweakListOptions(func(opts *metav1.ListOptions) {
			opts.LabelSelector = gangStateLabelSelector
		}),
	)
	cmInf := factory.Core().V1().ConfigMaps()
	_, _ = cmInf.Informer().AddEventHandler(cache.ResourceEventHandlerFuncs{
		AddFunc: func(obj interface{}) {
			g.handleShardInformerUpsert(obj)
		},
		UpdateFunc: func(_, newObj interface{}) {
			g.handleShardInformerUpsert(newObj)
		},
		DeleteFunc: func(obj interface{}) {
			g.handleShardInformerDelete(obj)
		},
	})
	g.shardInfCancel = cancel
	g.shardLister = cmInf.Lister()
	g.shardSynced = cmInf.Informer().HasSynced
	g.shardInfStarted = true
	g.shardInfMu.Unlock()

	factory.Start(infCtx.Done())
}

func (c *Controller) waitGangShardInformerSync(ctx context.Context) bool {
	g := c.currentGang()
	if g == nil {
		return false
	}
	g.shardInfMu.RLock()
	started := g.shardInfStarted
	synced := g.shardSynced
	g.shardInfMu.RUnlock()
	if !started || synced == nil {
		return false
	}
	return cache.WaitForCacheSync(ctx.Done(), synced)
}

func (g *gangController) stopGangShardInformer() (context.Context, bool) {
	if g == nil {
		return nil, false
	}
	g.shardInfMu.Lock()
	cancel := g.shardInfCancel
	loopCtx := g.loopCtx
	wasStarted := g.shardInfStarted
	g.shardInfCancel = nil
	g.shardInfMu.Unlock()
	if cancel != nil {
		cancel()
	}
	return loopCtx, wasStarted
}

func parseGangShardIndex(name string) (int, bool) {
	if !strings.HasPrefix(name, gang.StateShardPrefix) {
		return -1, false
	}
	suffix := strings.TrimPrefix(name, gang.StateShardPrefix)
	idx, err := strconv.Atoi(suffix)
	if err != nil || idx < 0 || idx >= gang.NumStateShards || strconv.Itoa(idx) != suffix {
		return -1, false
	}
	return idx, true
}

func (g *gangController) invalidateClusterID(expectedUID types.UID) {
	if g == nil {
		return
	}
	want := strings.TrimSpace(string(expectedUID))
	g.clusterIDMu.Lock()
	if g.clusterID != "" && (want == "" || g.clusterID == want) {
		g.clusterID = ""
	}
	g.clusterIDMu.Unlock()
}

func (g *gangController) observeShard0UID(uid types.UID) {
	if g == nil {
		return
	}
	got := strings.TrimSpace(string(uid))
	if got == "" {
		return
	}
	g.clusterIDMu.Lock()
	if g.clusterID != "" && g.clusterID != got {
		g.clusterID = ""
	}
	g.clusterIDMu.Unlock()
}

type gangShardDeleteToken struct {
	delSeq        uint64
	uidlessDelSeq uint64
	prevUID       types.UID
}

func (g *gangController) captureShardDeleteToken(shardIdx int) gangShardDeleteToken {
	if g == nil || shardIdx < 0 || shardIdx >= gang.NumStateShards {
		return gangShardDeleteToken{}
	}
	g.shardInfMu.RLock()
	tok := gangShardDeleteToken{
		delSeq:        g.shardDeleteSeq[shardIdx],
		uidlessDelSeq: g.shardUIDlessDeleteSeq[shardIdx],
	}
	if prev := g.lastShardCM[shardIdx]; prev != nil {
		tok.prevUID = prev.UID
	}
	g.shardInfMu.RUnlock()
	return tok
}

func (g *gangController) recordDeletedShardUIDLocked(shardIdx int, uid types.UID) {
	if uid == "" {
		return
	}
	ring := g.shardDeletedUIDs[shardIdx]
	if idx := slices.Index(ring, uid); idx >= 0 {
		ring = append(ring[:idx], ring[idx+1:]...)
	}
	ring = append(ring, uid)
	if len(ring) > gangShardDeletedUIDRingSize {
		copy(ring, ring[len(ring)-gangShardDeletedUIDRingSize:])
		ring = ring[:gangShardDeletedUIDRingSize]
	}
	g.shardDeletedUIDs[shardIdx] = ring
}

func (g *gangController) isDeletedShardUIDLocked(shardIdx int, uid types.UID) bool {
	return uid != "" && slices.Contains(g.shardDeletedUIDs[shardIdx], uid)
}

func (g *gangController) isStaleShardResponseLocked(shardIdx int, cm *corev1.ConfigMap, tok gangShardDeleteToken) bool {
	if g.isDeletedShardUIDLocked(shardIdx, cm.UID) {
		return true
	}
	if g.shardUIDlessDeleteSeq[shardIdx] != tok.uidlessDelSeq {
		return true
	}
	if cm.UID == "" && g.shardDeleteSeq[shardIdx] != tok.delSeq {
		return true
	}
	if prev := g.lastShardCM[shardIdx]; prev != nil && prev.UID != "" && cm.UID != "" && prev.UID != cm.UID {
		rvCmp := compareResourceVersion(cm.ResourceVersion, prev.ResourceVersion)
		if rvCmp < 0 || (rvCmp == 0 && prev.CreationTimestamp.After(cm.CreationTimestamp.Time)) {
			return true
		}
	}
	return false
}

func (g *gangController) observeShard0CMWithToken(cm *corev1.ConfigMap, tok gangShardDeleteToken) {
	if g == nil || cm == nil || cm.UID == "" {
		return
	}
	g.shardInfMu.RLock()
	stale := g.isStaleShardResponseLocked(0, cm, tok)
	g.shardInfMu.RUnlock()
	if !stale {
		g.observeShard0UID(cm.UID)
	}
}

func (g *gangController) clearLastShardCM(shardIdx int, deletedUID types.UID) {
	if g == nil || shardIdx < 0 || shardIdx >= gang.NumStateShards {
		return
	}
	g.shardInfMu.Lock()
	g.shardDeleteSeq[shardIdx]++
	prev := g.lastShardCM[shardIdx]
	if deletedUID != "" {
		g.recordDeletedShardUIDLocked(shardIdx, deletedUID)
	} else {
		// Never blacklist an inferred prev.UID on a UID-less clear; a delayed 404
		// or tombstone may predate a live Create, so only drop in-flight tokens.
		g.shardUIDlessDeleteSeq[shardIdx]++
	}
	if prev != nil && (deletedUID == "" || prev.UID == "" || prev.UID == deletedUID) {
		g.lastShardCM[shardIdx] = nil
	}
	g.shardInfMu.Unlock()
	dc := &g.decodedShards[shardIdx]
	dc.mu.Lock()
	if deletedUID == "" || dc.uid == "" || dc.uid == deletedUID {
		dc.uid = ""
		dc.rv = ""
		clear(dc.entries)
	}
	dc.mu.Unlock()
	if shardIdx == 0 {
		g.invalidateClusterID(deletedUID)
	}
}

func (g *gangController) clearLastShardCMOnNotFound(shardIdx int, tok gangShardDeleteToken) {
	if g == nil || shardIdx < 0 || shardIdx >= gang.NumStateShards {
		return
	}
	g.shardInfMu.Lock()
	prev := g.lastShardCM[shardIdx]
	if prev != nil && prev.UID != "" && prev.UID != tok.prevUID {
		g.shardInfMu.Unlock()
		return
	}
	g.shardDeleteSeq[shardIdx]++
	g.shardUIDlessDeleteSeq[shardIdx]++
	if prev != nil {
		g.lastShardCM[shardIdx] = nil
	}
	g.shardInfMu.Unlock()
	if shardIdx == 0 {
		g.invalidateClusterID("")
	}
}

func (g *gangController) handleShardInformerUpsert(obj interface{}) {
	cm, ok := obj.(*corev1.ConfigMap)
	if !ok || cm == nil {
		return
	}
	idx, ok := parseGangShardIndex(cm.Name)
	if !ok {
		return
	}
	observe := true
	g.shardInfMu.Lock()
	if g.isDeletedShardUIDLocked(idx, cm.UID) {
		observe = false
	} else if prev := g.lastShardCM[idx]; prev != nil && prev.UID != "" && cm.UID != "" && prev.UID != cm.UID {
		rvCmp := compareResourceVersion(cm.ResourceVersion, prev.ResourceVersion)
		if rvCmp > 0 || (rvCmp == 0 && cm.CreationTimestamp.After(prev.CreationTimestamp.Time)) {
			g.recordDeletedShardUIDLocked(idx, prev.UID)
			g.shardDeleteSeq[idx]++
			g.lastShardCM[idx] = nil
		} else if rvCmp < 0 || prev.CreationTimestamp.After(cm.CreationTimestamp.Time) {
			observe = false
		}
	}
	g.shardInfMu.Unlock()
	if observe && idx == 0 && cm.UID != "" {
		g.observeShard0UID(cm.UID)
	}
}

func (g *gangController) handleShardInformerDelete(obj interface{}) {
	if d, ok := obj.(cache.DeletedFinalStateUnknown); ok {
		if cm, ok := d.Obj.(*corev1.ConfigMap); ok && cm != nil {
			if idx, ok := parseGangShardIndex(cm.Name); ok {
				g.clearLastShardCM(idx, cm.UID)
			}
			return
		}
		if _, name, err := cache.SplitMetaNamespaceKey(d.Key); err == nil {
			if idx, ok := parseGangShardIndex(name); ok {
				g.clearLastShardCM(idx, "")
			}
		}
		return
	}
	cm, ok := obj.(*corev1.ConfigMap)
	if !ok || cm == nil {
		return
	}
	if idx, ok := parseGangShardIndex(cm.Name); ok {
		g.clearLastShardCM(idx, cm.UID)
	}
}

func (g *gangController) recordLastShardCM(shardIdx int, cm *corev1.ConfigMap) {
	g.recordLastShardCMWithToken(shardIdx, cm, g.captureShardDeleteToken(shardIdx))
}

func (g *gangController) recordLastShardCMWithToken(shardIdx int, cm *corev1.ConfigMap, tok gangShardDeleteToken) {
	if g == nil || cm == nil || shardIdx < 0 || shardIdx >= gang.NumStateShards {
		return
	}
	hasRV := strings.TrimSpace(cm.ResourceVersion) != ""
	var cp *corev1.ConfigMap
	if hasRV {
		cp = cm.DeepCopy()
	}
	observe := false
	g.shardInfMu.Lock()
	if !g.isStaleShardResponseLocked(shardIdx, cm, tok) {
		observe = true
		if hasRV {
			prev := g.lastShardCM[shardIdx]
			if prev != nil && prev.UID != "" && cp.UID != "" && prev.UID != cp.UID {
				rvCmp := compareResourceVersion(cp.ResourceVersion, prev.ResourceVersion)
				if rvCmp > 0 || (rvCmp == 0 && cp.CreationTimestamp.After(prev.CreationTimestamp.Time)) {
					g.recordDeletedShardUIDLocked(shardIdx, prev.UID)
					g.shardDeleteSeq[shardIdx]++
				}
				g.lastShardCM[shardIdx] = cp
			} else if prev == nil || compareResourceVersion(cp.ResourceVersion, prev.ResourceVersion) >= 0 {
				g.lastShardCM[shardIdx] = cp
			}
		}
	}
	g.shardInfMu.Unlock()
	if observe && shardIdx == 0 && cm.UID != "" {
		g.observeShard0UID(cm.UID)
	}
}

func compareResourceVersion(a, b string) int {
	na, errA := strconv.ParseUint(strings.TrimSpace(a), 10, 64)
	nb, errB := strconv.ParseUint(strings.TrimSpace(b), 10, 64)
	if errA != nil || errB != nil {
		return 0
	}
	return cmp.Compare(na, nb)
}

func pickNewerShardCMWithAmbiguity(cached, last *corev1.ConfigMap) (*corev1.ConfigMap, bool) {
	if last == nil || strings.TrimSpace(last.ResourceVersion) == "" {
		return cached, false
	}
	if cached == nil {
		return last, false
	}
	if cached.UID != "" && last.UID != "" && cached.UID != last.UID {
		switch compareResourceVersion(last.ResourceVersion, cached.ResourceVersion) {
		case 1:
			return last, false
		case -1:
			return cached, false
		}
		if last.CreationTimestamp.After(cached.CreationTimestamp.Time) {
			return last, false
		}
		if cached.CreationTimestamp.After(last.CreationTimestamp.Time) {
			return cached, false
		}
		return cached, true
	}
	if compareResourceVersion(last.ResourceVersion, cached.ResourceVersion) > 0 {
		return last, false
	}
	return cached, false
}

func pickNewerShardCM(cached, last *corev1.ConfigMap) *corev1.ConfigMap {
	chosen, _ := pickNewerShardCMWithAmbiguity(cached, last)
	return chosen
}

func (c *Controller) getCachedGangShardCM(shardIdx int, shardName string) (*corev1.ConfigMap, bool) {
	g := c.currentGang()
	if g == nil || shardIdx < 0 || shardIdx >= gang.NumStateShards {
		return nil, false
	}
	g.shardInfMu.RLock()
	started := g.shardInfStarted
	lister := g.shardLister
	synced := g.shardSynced
	last := g.lastShardCM[shardIdx]
	g.shardInfMu.RUnlock()
	if !started || lister == nil || synced == nil || !synced() {
		return nil, false
	}
	cached, err := lister.ConfigMaps(c.gangNamespace()).Get(shardName)
	if err != nil {
		if !apierrors.IsNotFound(err) {
			return nil, false
		}
		cached = nil
	}
	chosen, ambiguous := pickNewerShardCMWithAmbiguity(cached, last)
	if ambiguous {
		return nil, false
	}
	return chosen, true
}

func (c *Controller) getCachedGangRecord(id types.UID) *gang.Record {
	return c.getCachedGangRecordReadOnly(id).Clone()
}

// getCachedGangRecordReadOnly returns a decoded gang Record from the synced
// shard cache, sharing a single cached decode per (UID, resourceVersion, raw)
// so concurrent RPCs do not repeatedly unmarshal the same shard entry.
// Callers must never mutate the returned Record or its members.
func (c *Controller) getCachedGangRecordReadOnly(id types.UID) *gang.Record {
	shardIdx := gang.ShardIndex(id)
	cm, ok := c.getCachedGangShardCM(shardIdx, gang.ShardName(id))
	if !ok || cm == nil {
		return nil
	}
	key := string(id)
	raw := strings.TrimSpace(cm.Data[key])
	if raw == "" {
		return nil
	}
	g := c.currentGang()
	if g == nil || shardIdx < 0 || shardIdx >= gang.NumStateShards {
		rec, err := decodeGangRecord(raw, key)
		if err != nil {
			return nil
		}
		return rec
	}
	dc := &g.decodedShards[shardIdx]
	dc.mu.RLock()
	if dc.uid == cm.UID && dc.rv == cm.ResourceVersion {
		if ent, hit := dc.entries[key]; hit && ent.raw == raw {
			dc.mu.RUnlock()
			return ent.rec
		}
	}
	dc.mu.RUnlock()

	dc.mu.Lock()
	defer dc.mu.Unlock()
	if dc.uid == cm.UID && dc.rv == cm.ResourceVersion {
		if ent, hit := dc.entries[key]; hit && ent.raw == raw {
			return ent.rec
		}
	}
	rec, err := decodeGangRecord(raw, key)
	if err != nil {
		return nil
	}
	if dc.uid != cm.UID || dc.rv != cm.ResourceVersion {
		dc.uid = cm.UID
		dc.rv = cm.ResourceVersion
		clear(dc.entries)
	}
	if dc.entries == nil {
		dc.entries = make(map[string]gangDecodedRecordEntry, 4)
	} else if len(dc.entries) >= gangDecodedShardCacheMax {
		clear(dc.entries)
	}
	dc.entries[key] = gangDecodedRecordEntry{raw: raw, rec: rec}
	return rec
}

func (g *gangController) acquireGangSeedLease(ctx context.Context, id types.UID) (string, error) {
	key := string(id)
	if g == nil || key == "" {
		return "", nil
	}
	for {
		g.seedMu.Lock()
		if waitCh, busy := g.seedReleasing[key]; busy {
			g.seedMu.Unlock()
			select {
			case <-waitCh:
				continue
			case <-ctx.Done():
				return "", ctx.Err()
			}
		}
		if g.seedInFlight == nil {
			g.seedInFlight = make(map[string]int)
		}
		g.seedInFlight[key]++
		g.seedMu.Unlock()
		return key, nil
	}
}

func (g *gangController) releaseGangSeedLease(key string) {
	if g == nil || key == "" {
		return
	}
	g.seedMu.Lock()
	if n := g.seedInFlight[key] - 1; n <= 0 {
		delete(g.seedInFlight, key)
	} else {
		g.seedInFlight[key] = n
	}
	g.seedMu.Unlock()
}

// beginExclusiveGangSeedRollback atomically checks that the caller is the sole
// local seed holder for key and blocks new local seeders until the returned
// finish callback runs.
func (g *gangController) beginExclusiveGangSeedRollback(key string) (func(), bool) {
	if g == nil || key == "" {
		return nil, false
	}
	g.seedMu.Lock()
	defer g.seedMu.Unlock()
	if g.seedInFlight[key] != 1 {
		return nil, false
	}
	if _, busy := g.seedReleasing[key]; busy {
		return nil, false
	}
	if g.seedReleasing == nil {
		g.seedReleasing = make(map[string]chan struct{})
	}
	ch := make(chan struct{})
	g.seedReleasing[key] = ch
	return func() {
		g.seedMu.Lock()
		if g.seedReleasing[key] == ch {
			delete(g.seedReleasing, key)
		}
		g.seedMu.Unlock()
		close(ch)
	}, true
}

func (g *gangController) setGangOpenFenceBackoff(id string, now time.Time) {
	if g == nil || id == "" {
		return
	}
	delay := time.Second + time.Duration(rand.Int64N(int64(2*time.Second)))
	g.warnMu.Lock()
	defer g.warnMu.Unlock()
	if g.openFenceBackoff == nil {
		g.openFenceBackoff = make(map[string]time.Time)
	}
	if len(g.openFenceBackoff) >= gangRateLimitMapMaxEntries {
		for k, until := range g.openFenceBackoff {
			if !now.Before(until) {
				delete(g.openFenceBackoff, k)
			}
		}
		if len(g.openFenceBackoff) >= gangRateLimitMapMaxEntries {
			clear(g.openFenceBackoff)
		}
	}
	g.openFenceBackoff[id] = now.Add(delay)
}

func (g *gangController) isGangOpenFenceBackedOff(id string, now time.Time) bool {
	if g == nil || id == "" {
		return false
	}
	g.warnMu.Lock()
	defer g.warnMu.Unlock()
	until, ok := g.openFenceBackoff[id]
	if !ok {
		return false
	}
	if !now.Before(until) {
		delete(g.openFenceBackoff, id)
		return false
	}
	return true
}

func (g *gangController) setGangOpenFenceError(id string, gen uint64, err error) {
	if g == nil || id == "" {
		return
	}
	key := fmt.Sprintf("%s:%d", id, gen)
	g.warnMu.Lock()
	defer g.warnMu.Unlock()
	if err == nil {
		delete(g.openFenceLastErr, key)
		return
	}
	if g.openFenceLastErr == nil {
		g.openFenceLastErr = make(map[string]string)
	}
	if len(g.openFenceLastErr) >= gangRateLimitMapMaxEntries {
		clear(g.openFenceLastErr)
	}
	g.openFenceLastErr[key] = gang.TruncateText(err.Error(), gang.MaxDetailBytes)
}

func (g *gangController) getGangOpenFenceError(id string, gen uint64) string {
	if g == nil || id == "" {
		return ""
	}
	key := fmt.Sprintf("%s:%d", id, gen)
	g.warnMu.Lock()
	defer g.warnMu.Unlock()
	return g.openFenceLastErr[key]
}

func gangManifestBackoffKey(rec *gang.Record) string {
	if rec == nil {
		return ""
	}
	return fmt.Sprintf("%s:%d:%d:%d:%t", rec.ID, rec.Gen, rec.ManifestGen, rec.Rev, rec.ManifestTombstone)
}

func (g *gangController) shouldEmitGangWarning(key string, now time.Time, interval time.Duration) bool {
	if g == nil || key == "" || interval <= 0 {
		return true
	}
	g.warnMu.Lock()
	defer g.warnMu.Unlock()
	if g.lastWarnAt == nil {
		g.lastWarnAt = make(map[string]time.Time)
	}
	if prev, ok := g.lastWarnAt[key]; ok && now.Sub(prev) < interval {
		return false
	}
	if len(g.lastWarnAt) >= gangRateLimitMapMaxEntries {
		for k, ts := range g.lastWarnAt {
			if now.Sub(ts) >= interval {
				delete(g.lastWarnAt, k)
			}
		}
		if len(g.lastWarnAt) >= gangRateLimitMapMaxEntries {
			clear(g.lastWarnAt)
		}
	}
	g.lastWarnAt[key] = now
	return true
}

func (g *gangController) setGangManifestBackoff(key string, now time.Time, d time.Duration) {
	if g == nil || key == "" || d <= 0 {
		return
	}
	g.warnMu.Lock()
	defer g.warnMu.Unlock()
	if g.manifestBackoffUntil == nil {
		g.manifestBackoffUntil = make(map[string]time.Time)
	}
	if len(g.manifestBackoffUntil) >= gangRateLimitMapMaxEntries {
		for k, until := range g.manifestBackoffUntil {
			if !now.Before(until) {
				delete(g.manifestBackoffUntil, k)
			}
		}
		if len(g.manifestBackoffUntil) >= gangRateLimitMapMaxEntries {
			clear(g.manifestBackoffUntil)
		}
	}
	g.manifestBackoffUntil[key] = now.Add(d)
}

func (g *gangController) isGangManifestBackedOff(key string, now time.Time) bool {
	if g == nil || key == "" {
		return false
	}
	g.warnMu.Lock()
	defer g.warnMu.Unlock()
	until, ok := g.manifestBackoffUntil[key]
	if !ok {
		return false
	}
	if !now.Before(until) {
		delete(g.manifestBackoffUntil, key)
		return false
	}
	return true
}

// dispatchGangManifestSync schedules a detached 10s GCS manifest flush for rec, coalescing
// concurrent updates per gang so a stalled GCS call never blocks RPCs or the 3s leader sweep.
func (c *Controller) dispatchGangManifestSync(rec *gang.Record) {
	if !c.multiNodeActive() || rec == nil || !rec.CrossCluster || strings.TrimSpace(rec.WKey) == "" {
		return
	}
	if !rec.ManifestDirty && !rec.ManifestTombstone {
		return
	}
	if !rec.ManifestTombstone && (rec.ClaimFenced || rec.ClaimReleasePending) {
		return
	}
	if c.currentGCSClient() == nil {
		return
	}
	if g := c.currentGang(); g != nil && g.isGangManifestBackedOff(gangManifestBackoffKey(rec), c.now()) {
		return
	}
	snap := rec.Clone()
	c.dispatchGangStorageOp("manifest:"+snap.ID, func(opCtx context.Context) {
		if sErr := c.syncGangManifest(opCtx, snap); sErr != nil {
			c.log.Info("Gang manifest sync deferred; tick loop will retry", "gang", snap.ID, "gen", snap.Gen, "error", sErr.Error())
		}
	})
}

func (c *Controller) dispatchGangStorageOp(key string, fn func(context.Context)) {
	g := c.currentGang()
	if g == nil || fn == nil {
		return
	}
	g.flushMu.Lock()
	if g.flushActive == nil {
		g.flushActive = make(map[string]bool)
	}
	if g.flushPending == nil {
		g.flushPending = make(map[string]func(context.Context))
	}
	if g.flushSem == nil {
		g.flushSem = make(chan struct{}, gangManifestFlushConcurrency)
	}
	if g.flushActive[key] {
		g.flushPending[key] = fn
		g.flushMu.Unlock()
		return
	}
	g.flushActive[key] = true
	g.flushCount++
	if g.flushIdleCh == nil {
		g.flushIdleCh = make(chan struct{})
	}
	sem := g.flushSem
	g.flushMu.Unlock()

	go c.runGangStorageOpLoop(g, key, sem, fn)
}

func (g *gangController) releaseGangStorageKeyLocked(key string) {
	delete(g.flushPending, key)
	delete(g.flushActive, key)
	if ch := g.flushWait[key]; ch != nil {
		delete(g.flushWait, key)
		close(ch)
	}
	g.flushCount--
	if g.flushCount == 0 && g.flushIdleCh != nil {
		close(g.flushIdleCh)
		g.flushIdleCh = nil
	}
}

func (c *Controller) runGangStorageOpLoop(g *gangController, key string, sem chan struct{}, cur func(context.Context)) {
	for cur != nil {
		baseCtx := c.gangBackgroundContext()
		select {
		case sem <- struct{}{}:
			if baseCtx.Err() == nil {
				opCtx, cancel := context.WithTimeout(baseCtx, gangManifestFlushTimeout)
				cur(opCtx)
				cancel()
			}
			<-sem
		case <-baseCtx.Done():
		}
		g.flushMu.Lock()
		next, hasNext := g.flushPending[key]
		if hasNext && baseCtx.Err() == nil {
			delete(g.flushPending, key)
			g.flushMu.Unlock()
			cur = next
			continue
		}
		g.releaseGangStorageKeyLocked(key)
		g.flushMu.Unlock()
		return
	}
}

func (c *Controller) finishOrDrainGangStorageOp(g *gangController, key string, sem chan struct{}) {
	baseCtx := c.gangBackgroundContext()
	g.flushMu.Lock()
	next, hasNext := g.flushPending[key]
	if hasNext && baseCtx.Err() == nil {
		delete(g.flushPending, key)
		g.flushMu.Unlock()
		go c.runGangStorageOpLoop(g, key, sem, next)
		return
	}
	g.releaseGangStorageKeyLocked(key)
	g.flushMu.Unlock()
}

// runGangStorageOpSync executes fn synchronously under the same per-key serialization
// and concurrency bound as dispatchGangStorageOp, draining any queued pending op when done.
func (c *Controller) runGangStorageOpSync(ctx context.Context, key string, fn func(context.Context)) error {
	if fn == nil {
		return nil
	}
	g := c.currentGang()
	if g == nil {
		fn(ctx)
		return nil
	}
	if ctx == nil {
		ctx = context.Background()
	}
	var sem chan struct{}
	for {
		g.flushMu.Lock()
		if g.flushActive == nil {
			g.flushActive = make(map[string]bool)
		}
		if g.flushPending == nil {
			g.flushPending = make(map[string]func(context.Context))
		}
		if g.flushSem == nil {
			g.flushSem = make(chan struct{}, gangManifestFlushConcurrency)
		}
		if !g.flushActive[key] {
			g.flushActive[key] = true
			g.flushCount++
			if g.flushIdleCh == nil {
				g.flushIdleCh = make(chan struct{})
			}
			sem = g.flushSem
			g.flushMu.Unlock()
			break
		}
		if g.flushWait == nil {
			g.flushWait = make(map[string]chan struct{})
		}
		waitCh := g.flushWait[key]
		if waitCh == nil {
			waitCh = make(chan struct{})
			g.flushWait[key] = waitCh
		}
		g.flushMu.Unlock()
		select {
		case <-waitCh:
		case <-ctx.Done():
			return ctx.Err()
		}
	}
	defer c.finishOrDrainGangStorageOp(g, key, sem)
	select {
	case sem <- struct{}{}:
		defer func() { <-sem }()
		if err := ctx.Err(); err != nil {
			return err
		}
		fn(ctx)
		return nil
	case <-ctx.Done():
		return ctx.Err()
	}
}

func (c *Controller) waitGangManifestFlushes(ctx context.Context) {
	g := c.currentGang()
	if g == nil {
		return
	}
	for {
		g.flushMu.Lock()
		if g.flushCount == 0 {
			g.flushMu.Unlock()
			return
		}
		ch := g.flushIdleCh
		if ch == nil {
			ch = make(chan struct{})
			g.flushIdleCh = ch
		}
		g.flushMu.Unlock()
		if ctx == nil {
			<-ch
			continue
		}
		select {
		case <-ch:
		case <-ctx.Done():
			return
		}
	}
}

func gangCASJitter() time.Duration {
	span := gangStoreMaxJitterMS - gangStoreMinJitterMS + 1
	return time.Duration(gangStoreMinJitterMS+rand.IntN(span)) * time.Millisecond
}

func decodeGangRecord(raw, id string) (*gang.Record, error) {
	var rec gang.Record
	if err := json.Unmarshal([]byte(raw), &rec); err != nil {
		return nil, fmt.Errorf("decode gang record %s: %w", id, err)
	}
	if rec.SchemaVersion != 0 && rec.SchemaVersion != gang.RecordSchemaVersion {
		return nil, fmt.Errorf("gang record %s has unsupported schemaVersion %d (expected %d)", id, rec.SchemaVersion, gang.RecordSchemaVersion)
	}
	return &rec, nil
}

func marshalGangRecord(rec *gang.Record, id string) ([]byte, error) {
	if rec.SchemaVersion == 0 {
		rec.SchemaVersion = gang.RecordSchemaVersion
	}
	if rec.SchemaVersion != gang.RecordSchemaVersion {
		return nil, fmt.Errorf("gang record %s has unsupported schemaVersion %d (expected %d)", id, rec.SchemaVersion, gang.RecordSchemaVersion)
	}
	if rec.Size > gang.LargeGangDetailThreshold && rec.Members != nil {
		capBytes := gang.MaxDetailBytesForSize(rec.Size)
		for _, m := range rec.Members {
			if m != nil && len(m.Detail) > capBytes {
				m.Detail = gang.TruncateText(m.Detail, capBytes)
			}
		}
	}
	gang.SyncDirectiveRevs(rec)
	raw, err := json.Marshal(rec)
	if err != nil {
		return nil, fmt.Errorf("marshal gang record %s: %w", id, err)
	}
	return raw, nil
}

func configMapDataBytes(data map[string]string, binaryData map[string][]byte) int {
	total := 0
	for k, v := range data {
		total += len(k) + len(v)
	}
	for k, v := range binaryData {
		total += len(k) + len(v)
	}
	return total
}

func isGangAbortOrCleanupMutation(cur, next *gang.Record) bool {
	if next == nil {
		return true
	}
	if next.Phase == gang.PhaseAborting {
		return true
	}
	if cur == nil {
		return false
	}
	if next.Phase == gang.PhaseForming && (cur.Phase == gang.PhaseAborting || next.Gen > cur.Gen) {
		return true
	}
	if cur.ManifestTombstone != next.ManifestTombstone {
		return true
	}
	if cur.ManifestDirty && !next.ManifestDirty {
		return true
	}
	if (!cur.ClaimFenced && next.ClaimFenced) || cur.ClaimReleasePending != next.ClaimReleasePending {
		return true
	}
	return false
}

func (c *Controller) checkGangShardAdmitCapacity(ctx context.Context, id types.UID, size int) error {
	shardIdx := gang.ShardIndex(id)
	shardName := gang.ShardName(id)
	if size > gang.MaxGangSize {
		return &gangStateCapacityError{
			shard: shardName,
			msg:   fmt.Sprintf("%s: gang size %d exceeds maximum supported size %d", gang.ReasonStateCapacityExceeded, size, gang.MaxGangSize),
		}
	}
	cm, ok := c.getCachedGangShardCM(shardIdx, shardName)
	if !ok {
		kubeClient := c.gangKubeClient()
		if kubeClient == nil {
			return fmt.Errorf("kubernetes client unavailable")
		}
		var err error
		cm, err = kubeClient.CoreV1().ConfigMaps(c.gangNamespace()).Get(ctx, shardName, metav1.GetOptions{})
		if err != nil {
			if !apierrors.IsNotFound(err) {
				return err
			}
			cm = nil
		}
	}
	if cm == nil {
		return nil
	}
	if strings.TrimSpace(cm.Data[string(id)]) != "" {
		return nil
	}
	shardBytes := configMapDataBytes(cm.Data, cm.BinaryData)
	est := gang.EstimatedRecordBytes(size)
	if shardBytes+est > gang.ShardAdmitSoftLimitBytes {
		return &gangStateCapacityError{
			shard: shardName,
			msg: fmt.Sprintf("%s: gang shard %s (%d bytes) plus estimated gang size %d (%d bytes) exceeds %d-byte admission limit",
				gang.ReasonStateCapacityExceeded, shardName, shardBytes, size, est, gang.ShardAdmitSoftLimitBytes),
		}
	}
	return nil
}

func (c *Controller) getGangRecord(ctx context.Context, id types.UID) (*gang.Record, error) {
	kubeClient := c.gangKubeClient()
	if kubeClient == nil {
		return nil, fmt.Errorf("kubernetes client unavailable")
	}
	shardIdx := gang.ShardIndex(id)
	g := c.currentGang()
	getTok := g.captureShardDeleteToken(shardIdx)
	cm, err := kubeClient.CoreV1().ConfigMaps(c.gangNamespace()).Get(ctx, gang.ShardName(id), metav1.GetOptions{})
	if err != nil {
		if apierrors.IsNotFound(err) {
			g.clearLastShardCMOnNotFound(shardIdx, getTok)
			return nil, nil
		}
		return nil, err
	}
	g.recordLastShardCMWithToken(shardIdx, cm, getTok)
	raw := strings.TrimSpace(cm.Data[string(id)])
	if raw == "" {
		return nil, nil
	}
	return decodeGangRecord(raw, string(id))
}

// mutateGangRecord batches and serializes updates per shard within this replica using a
// 10ms / 256-event group commit and commits via ConfigMap GET -> mutate -> UPDATE with
// resourceVersion (no patch verb), retrying up to 24 times with 5-40ms jitter. Callers must
// never perform GCS I/O inside fn. fn receives nil when id is absent and returns
// (nextRecord, persist, err). Returning (nil, true, nil) deletes id.
func (c *Controller) mutateGangRecord(
	ctx context.Context,
	id types.UID,
	fn func(cur *gang.Record) (*gang.Record, bool, error),
) (*gang.Record, bool, error) {
	return c.mutateGangRecordWithOpts(ctx, id, false, false, fn)
}

// mutateGangRecordBatchReadOnly behaves like mutateGangRecord for high-fan-in
// batch callers that:
//  1. Leave cur unmodified whenever returning persist=false or a non-nil error
//     (or return errGangBatchRetryStrict to trigger a cloned strict replay).
//  2. Do not read DirectiveRev/DirectiveHash inside fn (allowing
//     gang.AdvanceDeferredSync with SyncDirectiveRevs deferred once per dirty
//     key in marshalGangRecord).
//  3. Treat the returned *gang.Record as strictly read-only; when changed is
//     true, callers in the same group-commit batch share the final synced
//     committed Record for id.
func (c *Controller) mutateGangRecordBatchReadOnly(
	ctx context.Context,
	id types.UID,
	fn func(cur *gang.Record) (*gang.Record, bool, error),
) (*gang.Record, bool, error) {
	return c.mutateGangRecordWithOpts(ctx, id, false, true, fn)
}

func (c *Controller) mutateGangRecordWithOpts(
	ctx context.Context,
	id types.UID,
	directivesSynced bool,
	batchReadOnly bool,
	fn func(cur *gang.Record) (*gang.Record, bool, error),
) (*gang.Record, bool, error) {
	g := c.currentGang()
	if g == nil || !g.enabled {
		return nil, false, fmt.Errorf("multi-node coordination is disabled")
	}
	if c.gangKubeClient() == nil {
		return nil, false, fmt.Errorf("kubernetes client unavailable")
	}
	if ctx == nil {
		ctx = context.Background()
	}
	if err := ctx.Err(); err != nil {
		return nil, false, err
	}
	shardIdx := gang.ShardIndex(id)
	shardName := gang.ShardName(id)
	ns := c.gangNamespace()
	req := &gangMutateReq{
		ctx:              ctx,
		key:              string(id),
		fn:               fn,
		directivesSynced: directivesSynced,
		batchReadOnly:    batchReadOnly,
		done:             make(chan struct{}),
	}

	sc := &g.committers[shardIdx]
	sc.mu.Lock()
	if sc.fullCh == nil {
		sc.fullCh = make(chan struct{}, 1)
	}
	sc.queue = append(sc.queue, req)
	start := !sc.running
	if start {
		sc.running = true
	} else if len(sc.queue) >= gangGroupCommitMaxBatch {
		select {
		case sc.fullCh <- struct{}{}:
		default:
		}
	}
	sc.mu.Unlock()

	if start {
		go c.runGangShardCommitter(g, shardIdx, shardName, ns)
	}
	// Always wait on req.done so caller-captured closure variables are never read while fn runs.
	<-req.done
	return req.rec, req.changed, req.err
}

func (sc *gangShardCommitter) drainLocked(dst []*gangMutateReq, limit int) []*gangMutateReq {
	if limit <= 0 || len(sc.queue) == 0 {
		return dst
	}
	n := min(limit, len(sc.queue))
	dst = append(dst, sc.queue[:n]...)
	rem := copy(sc.queue, sc.queue[n:])
	clear(sc.queue[rem:])
	sc.queue = sc.queue[:rem]
	return dst
}

func (c *Controller) runGangShardCommitter(g *gangController, shardIdx int, shardName, ns string) {
	sc := &g.committers[shardIdx]
	for {
		sc.mu.Lock()
		if len(sc.queue) == 0 {
			sc.running = false
			sc.mu.Unlock()
			return
		}
		needWait := len(sc.queue) < gangGroupCommitMaxBatch
		firstCtx := sc.queue[0].ctx
		fullCh := sc.fullCh
		if needWait {
			select {
			case <-fullCh:
			default:
			}
			sc.mu.Unlock()
			timer := time.NewTimer(gangGroupCommitWindow)
			select {
			case <-timer.C:
			case <-fullCh:
				timer.Stop()
			case <-firstCtx.Done():
				timer.Stop()
			}
			sc.mu.Lock()
		}
		batch := sc.drainLocked(make([]*gangMutateReq, 0, min(len(sc.queue), gangGroupCommitMaxBatch)), gangGroupCommitMaxBatch)
		sc.mu.Unlock()
		if len(batch) > 0 {
			c.commitGangShardBatch(g, shardIdx, shardName, ns, batch)
		}
	}
}

func finishGangMutateReq(req *gangMutateReq, rec *gang.Record, changed bool, err error) {
	req.rec = rec
	req.changed = changed
	req.err = err
	close(req.done)
}

func pruneCanceledGangReqs(batch []*gangMutateReq) []*gangMutateReq {
	kept := batch[:0]
	for _, req := range batch {
		if err := req.ctx.Err(); err != nil {
			finishGangMutateReq(req, nil, false, err)
			continue
		}
		kept = append(kept, req)
	}
	clear(batch[len(kept):])
	return kept
}

func (g *gangController) effectiveCASAttemptTimeout() time.Duration {
	if g != nil && g.casAttemptTimeout > 0 {
		return g.casAttemptTimeout
	}
	return gangShardCASAttemptTimeout
}

func newGangBatchContext(batch []*gangMutateReq) (context.Context, context.CancelFunc) {
	return newGangBatchAttemptContext(batch, 0)
}

func newGangBatchAttemptContext(batch []*gangMutateReq, timeout time.Duration) (context.Context, context.CancelFunc) {
	base := context.WithoutCancel(batch[0].ctx)
	var (
		opCtx  context.Context
		cancel context.CancelFunc
	)
	if timeout > 0 {
		opCtx, cancel = context.WithTimeout(base, timeout)
	} else {
		opCtx, cancel = context.WithCancel(base)
	}
	var remaining atomic.Int32
	remaining.Store(int32(len(batch)))
	stops := make([]func() bool, 0, len(batch))
	for _, req := range batch {
		stop := context.AfterFunc(req.ctx, func() {
			if remaining.Add(-1) == 0 {
				cancel()
			}
		})
		stops = append(stops, stop)
	}
	return opCtx, func() {
		for _, stop := range stops {
			stop()
		}
		cancel()
	}
}

type gangMutateOutcome struct {
	rec     *gang.Record
	changed bool
	err     error
}

type gangShardTransition struct {
	id       string
	oldPhase gang.Phase
	newPhase gang.Phase
	oldGen   uint64
	newGen   uint64
	rev      uint64
	reason   string
}

func (c *Controller) commitGangShardBatch(g *gangController, shardIdx int, shardName, ns string, batch []*gangMutateReq) {
	sc := &g.committers[shardIdx]
	g.shardMu[shardIdx].Lock()
	defer g.shardMu[shardIdx].Unlock()

	failAll := func(err error) {
		for _, req := range batch {
			if cErr := req.ctx.Err(); cErr != nil {
				finishGangMutateReq(req, nil, false, cErr)
			} else {
				finishGangMutateReq(req, nil, false, err)
			}
		}
	}

	var lastErr error
	for attempt := 0; attempt < gangStoreMaxCASAttempts; attempt++ {
		batch = pruneCanceledGangReqs(batch)
		if len(batch) == 0 {
			return
		}
		if attempt > 0 {
			waitCtx, cancelWait := newGangBatchContext(batch)
			timer := time.NewTimer(gangCASJitter())
			select {
			case <-waitCtx.Done():
				timer.Stop()
				cancelWait()
				batch = pruneCanceledGangReqs(batch)
				if len(batch) == 0 {
					return
				}
			case <-timer.C:
				cancelWait()
			}
			if attempt < gangGroupCommitDrainMaxAttempt && len(batch) < gangGroupCommitMaxBatch {
				sc.mu.Lock()
				batch = sc.drainLocked(batch, gangGroupCommitMaxBatch-len(batch))
				sc.mu.Unlock()
			}
			batch = pruneCanceledGangReqs(batch)
			if len(batch) == 0 {
				return
			}
		}

		kubeClient := c.gangKubeClient()
		if kubeClient == nil {
			failAll(fmt.Errorf("kubernetes client unavailable"))
			return
		}

		attemptTimeout := g.effectiveCASAttemptTimeout()
		opCtx, cancelOp := newGangBatchAttemptContext(batch, attemptTimeout)
		getTok := g.captureShardDeleteToken(shardIdx)
		cm, err := kubeClient.CoreV1().ConfigMaps(ns).Get(opCtx, shardName, metav1.GetOptions{})
		if err != nil && !apierrors.IsNotFound(err) {
			cancelOp()
			failAll(fmt.Errorf("get gang shard %s: %w", shardName, err))
			return
		}
		exists := err == nil && cm != nil
		if apierrors.IsNotFound(err) {
			g.clearLastShardCM(shardIdx, "")
		} else if exists && shardIdx == 0 && cm.UID != "" {
			g.observeShard0CMWithToken(cm, getTok)
		}

		if attempt < gangGroupCommitDrainMaxAttempt && len(batch) < gangGroupCommitMaxBatch {
			prevLen := len(batch)
			sc.mu.Lock()
			batch = sc.drainLocked(batch, gangGroupCommitMaxBatch-len(batch))
			sc.mu.Unlock()
			if len(batch) != prevLen {
				cancelOp()
				batch = pruneCanceledGangReqs(batch)
				if len(batch) == 0 {
					return
				}
				opCtx, cancelOp = newGangBatchAttemptContext(batch, attemptTimeout)
			}
		}

		var baseData map[string]string
		var baseBinary map[string][]byte
		if exists {
			baseData = cm.Data
			baseBinary = cm.BinaryData
		}
		strict := configMapDataBytes(baseData, baseBinary) > gangShardStrictMarshalBytes || len(batch) == 1
		data, outcomes, transitions, anyPersist, retryStrict := applyGangShardBatch(shardName, exists, baseData, baseBinary, batch, strict)
		if retryStrict {
			data, outcomes, transitions, anyPersist, _ = applyGangShardBatch(shardName, exists, baseData, baseBinary, batch, true)
		}

		if !anyPersist {
			cancelOp()
			if exists && cm != nil {
				// Refresh the cached shard snapshot on no-op GETs so a stalled
				// watch cannot keep feeding stale revisions to subsequent ticks.
				g.recordLastShardCMWithToken(shardIdx, cm, getTok)
			}
			for i, req := range batch {
				finishGangMutateReq(req, outcomes[i].rec, outcomes[i].changed, outcomes[i].err)
			}
			return
		}

		if !exists {
			newCM := &corev1.ConfigMap{
				ObjectMeta: metav1.ObjectMeta{
					Name:      shardName,
					Namespace: ns,
					Labels:    gangStateShardLabels(),
				},
				Data: data,
			}
			createTok := g.captureShardDeleteToken(shardIdx)
			created, cErr := kubeClient.CoreV1().ConfigMaps(ns).Create(opCtx, newCM, metav1.CreateOptions{})
			cancelOp()
			if cErr == nil {
				g.recordLastShardCMWithToken(shardIdx, created, createTok)
				for _, tr := range transitions {
					c.logGangTransition(tr)
				}
				for i, req := range batch {
					finishGangMutateReq(req, outcomes[i].rec, outcomes[i].changed, outcomes[i].err)
				}
				return
			}
			if apierrors.IsAlreadyExists(cErr) || apierrors.IsConflict(cErr) {
				lastErr = cErr
				continue
			}
			failAll(fmt.Errorf("create gang shard %s: %w", shardName, cErr))
			return
		}

		cmCopy := cm.DeepCopy()
		cmCopy.Data = data
		updated, uErr := kubeClient.CoreV1().ConfigMaps(ns).Update(opCtx, cmCopy, metav1.UpdateOptions{})
		cancelOp()
		if uErr == nil {
			g.recordLastShardCMWithToken(shardIdx, updated, getTok)
			for _, tr := range transitions {
				c.logGangTransition(tr)
			}
			for i, req := range batch {
				finishGangMutateReq(req, outcomes[i].rec, outcomes[i].changed, outcomes[i].err)
			}
			return
		}
		if apierrors.IsNotFound(uErr) {
			g.clearLastShardCM(shardIdx, cm.UID)
			lastErr = uErr
			continue
		}
		if apierrors.IsConflict(uErr) {
			lastErr = uErr
			continue
		}
		failAll(fmt.Errorf("update gang shard %s: %w", shardName, uErr))
		return
	}
	failAll(fmt.Errorf("gang shard %s CAS conflict after %d attempts: %w", shardName, gangStoreMaxCASAttempts, lastErr))
}

func applyGangShardBatch(
	shardName string,
	exists bool,
	baseData map[string]string,
	baseBinary map[string][]byte,
	batch []*gangMutateReq,
	strictMarshal bool,
) (map[string]string, []gangMutateOutcome, []gangShardTransition, bool, bool) {
	data := make(map[string]string, len(baseData)+1)
	maps.Copy(data, baseData)
	shardBytes := configMapDataBytes(data, baseBinary)

	working := make(map[string]*gang.Record)
	loaded := make(map[string]bool)
	decodeErrs := make(map[string]error)
	completeMembers := make(map[string]bool)
	dirtyUnmarshaled := make(map[string]bool)
	unsynced := make(map[string]bool)
	hasDeferred := make(map[string]bool)
	deferredOutcomes := make([]bool, len(batch))
	outcomes := make([]gangMutateOutcome, len(batch))
	var transitions []gangShardTransition
	anyPersist := false

	loadKey := func(key string) (*gang.Record, error) {
		if loaded[key] {
			return working[key], decodeErrs[key]
		}
		loaded[key] = true
		raw := strings.TrimSpace(data[key])
		if raw == "" {
			return nil, nil
		}
		parsed, uErr := decodeGangRecord(raw, key)
		if uErr != nil {
			err := fmt.Errorf("in %s: %w", shardName, uErr)
			decodeErrs[key] = err
			return nil, err
		}
		if !strictMarshal && parsed.Members != nil && len(parsed.Members) >= parsed.Size {
			allPresent := true
			for i := 0; i < parsed.Size; i++ {
				if parsed.Members[i] == nil {
					allPresent = false
					break
				}
			}
			completeMembers[key] = allPresent
		}
		working[key] = parsed
		return parsed, nil
	}

	entryLen := func(key string) int {
		v, ok := data[key]
		if !ok {
			return 0
		}
		return len(key) + len(v)
	}

	setRaw := func(key, raw string) {
		shardBytes -= entryLen(key)
		data[key] = raw
		shardBytes += len(key) + len(raw)
		delete(dirtyUnmarshaled, key)
	}

	stripOtherHealthyDetails := func(skipKey string, stripAllAndStale bool, target int) {
		if shardBytes <= target {
			return
		}
		keys := make([]string, 0, len(data))
		for k := range data {
			if k != skipKey {
				keys = append(keys, k)
			}
		}
		sort.Strings(keys)
		for _, k := range keys {
			if shardBytes <= target {
				return
			}
			rec, err := loadKey(k)
			if err != nil || rec == nil {
				continue
			}
			cp := rec.Clone()
			freed := gang.StripHealthyMemberDetails(cp)
			if stripAllAndStale {
				for _, m := range cp.Members {
					if m != nil && m.Detail != "" {
						freed += len(m.Detail)
						m.Detail = ""
					}
				}
				if len(cp.StaleIPs) > 0 {
					freed += len(cp.StaleIPs)
					cp.StaleIPs = nil
				}
			}
			if freed == 0 {
				continue
			}
			raw, mErr := marshalGangRecord(cp, k)
			if mErr != nil || len(k)+len(raw) >= entryLen(k) {
				continue
			}
			setRaw(k, string(raw))
			working[k] = cp
			anyPersist = true
		}
	}

	for i, req := range batch {
		if cErr := req.ctx.Err(); cErr != nil {
			outcomes[i] = gangMutateOutcome{err: cErr}
			continue
		}
		key := req.key
		cur, dErr := loadKey(key)
		if dErr != nil {
			outcomes[i] = gangMutateOutcome{err: dErr}
			continue
		}
		hadCur := cur != nil
		var (
			prevPhase gang.Phase
			prevGen   uint64
		)
		if hadCur {
			prevPhase = cur.Phase
			prevGen = cur.Gen
		}
		inPlace := !strictMarshal && req.batchReadOnly && hadCur && completeMembers[key]
		var input *gang.Record
		if inPlace {
			input = cur
		} else if hadCur {
			if unsynced[key] {
				gang.SyncDirectiveRevs(cur)
				delete(unsynced, key)
			}
			input = cur.Clone()
		}
		next, persist, fnErr := req.fn(input)
		if errors.Is(fnErr, errGangBatchRetryStrict) {
			if inPlace {
				return nil, nil, nil, false, true
			}
			// Already running on a cloned input; discard the mutated clone and
			// preserve the caller's rejection fields without calling req.fn again.
			next = nil
			persist = false
			fnErr = nil
		}
		if fnErr != nil {
			if inPlace && unsynced[key] {
				gang.SyncDirectiveRevs(cur)
				delete(unsynced, key)
			}
			outcomes[i] = gangMutateOutcome{rec: cur.Clone(), err: fnErr}
			continue
		}
		if !persist {
			if inPlace && unsynced[key] {
				gang.SyncDirectiveRevs(cur)
				delete(unsynced, key)
			}
			outcomes[i] = gangMutateOutcome{rec: cur.Clone()}
			continue
		}
		if next == nil {
			if hasDeferred[key] {
				return nil, nil, nil, false, true
			}
			_, hadKey := data[key]
			if !hadKey && !dirtyUnmarshaled[key] {
				outcomes[i] = gangMutateOutcome{rec: nil, changed: false}
				continue
			}
			shardBytes -= entryLen(key)
			delete(data, key)
			delete(dirtyUnmarshaled, key)
			delete(unsynced, key)
			delete(completeMembers, key)
			working[key] = nil
			if exists || len(data) > 0 {
				anyPersist = true
			}
			outcomes[i] = gangMutateOutcome{rec: nil, changed: true}
			continue
		}

		if cur == nil && next.Size > gang.MaxGangSize {
			outcomes[i] = gangMutateOutcome{
				err: &gangStateCapacityError{
					shard: shardName,
					msg:   fmt.Sprintf("%s: gang size %d exceeds maximum supported size %d", gang.ReasonStateCapacityExceeded, next.Size, gang.MaxGangSize),
				},
			}
			continue
		}

		if cur == nil || strictMarshal {
			if !strictMarshal && len(dirtyUnmarshaled) > 0 {
				return nil, nil, nil, false, true
			}
			raw, mErr := marshalGangRecord(next, key)
			if mErr != nil {
				outcomes[i] = gangMutateOutcome{err: mErr}
				continue
			}
			oldLen := entryLen(key)
			newLen := len(key) + len(raw)
			// Exempt only a re-inserted fenced opening cleanup record from the soft
			// admission gate; the hard growth limits below still apply.
			isOpeningCleanup := next.ClaimFenced && next.ClaimOpening && next.ManifestWritten
			if cur == nil && !isOpeningCleanup {
				est := max(newLen, gang.EstimatedRecordBytes(next.Size))
				if shardBytes-oldLen+est > gang.ShardAdmitSoftLimitBytes {
					outcomes[i] = gangMutateOutcome{
						err: &gangStateCapacityError{
							shard: shardName,
							msg: fmt.Sprintf("%s: gang shard %s (%d bytes) plus estimated gang size %d (%d bytes) exceeds %d-byte admission limit",
								gang.ReasonStateCapacityExceeded, shardName, shardBytes-oldLen, next.Size, est, gang.ShardAdmitSoftLimitBytes),
						},
					}
					continue
				}
			}
			projected := shardBytes - oldLen + newLen
			if projected > gang.ShardStripDetailLimitBytes {
				if gang.StripHealthyMemberDetails(next) > 0 {
					if stripped, sErr := marshalGangRecord(next, key); sErr == nil {
						raw = stripped
						newLen = len(key) + len(raw)
						projected = shardBytes - oldLen + newLen
					}
				}
				if projected > gang.ShardStripDetailLimitBytes {
					// Temporarily strip healthy details on sibling records to stay below 896 KiB.
					savedData := maps.Clone(data)
					savedWorking := maps.Clone(working)
					savedLoaded := maps.Clone(loaded)
					savedDecodeErrs := maps.Clone(decodeErrs)
					savedBytes := shardBytes
					savedPersist := anyPersist
					stripOtherHealthyDetails(key, false, gang.ShardStripDetailLimitBytes-(newLen-oldLen))
					projected = shardBytes - oldLen + newLen
					if projected > gang.ShardHardGrowthLimitBytes && newLen > oldLen && !isGangAbortOrCleanupMutation(cur, next) {
						data = savedData
						working = savedWorking
						loaded = savedLoaded
						decodeErrs = savedDecodeErrs
						shardBytes = savedBytes
						anyPersist = savedPersist
						outcomes[i] = gangMutateOutcome{
							rec: cur.Clone(),
							err: &gangStateCapacityError{
								shard: shardName,
								msg: fmt.Sprintf("%s: gang shard %s update (%d bytes) exceeds %d-byte hard growth limit",
									gang.ReasonStateCapacityExceeded, shardName, projected, gang.ShardHardGrowthLimitBytes),
							},
						}
						continue
					}
				}
			}
			if projected > gang.ShardHardGrowthLimitBytes && newLen > oldLen && !isGangAbortOrCleanupMutation(cur, next) {
				outcomes[i] = gangMutateOutcome{
					rec: cur.Clone(),
					err: &gangStateCapacityError{
						shard: shardName,
						msg: fmt.Sprintf("%s: gang shard %s update (%d bytes) exceeds %d-byte hard growth limit",
							gang.ReasonStateCapacityExceeded, shardName, projected, gang.ShardHardGrowthLimitBytes),
					},
				}
				continue
			}
			if projected > gangShardMaxConfigMapBytes && isGangAbortOrCleanupMutation(cur, next) {
				for _, m := range next.Members {
					if m != nil {
						m.Detail = ""
					}
				}
				next.StaleIPs = nil
				if stripped, sErr := marshalGangRecord(next, key); sErr == nil {
					raw = stripped
					newLen = len(key) + len(raw)
					projected = shardBytes - oldLen + newLen
				}
				if projected > gangShardMaxConfigMapBytes {
					stripOtherHealthyDetails(key, true, gangShardMaxConfigMapBytes-(newLen-oldLen))
				}
			}
			setRaw(key, string(raw))
		} else {
			if next.SchemaVersion == 0 {
				next.SchemaVersion = gang.RecordSchemaVersion
			}
			if next.SchemaVersion != gang.RecordSchemaVersion {
				if inPlace {
					return nil, nil, nil, false, true
				}
				outcomes[i] = gangMutateOutcome{
					err: fmt.Errorf("gang record %s has unsupported schemaVersion %d (expected %d)", key, next.SchemaVersion, gang.RecordSchemaVersion),
				}
				continue
			}
			if inPlace {
				unsynced[key] = true
			} else {
				if next.Size > gang.LargeGangDetailThreshold && next.Members != nil {
					capBytes := gang.MaxDetailBytesForSize(next.Size)
					for _, m := range next.Members {
						if m != nil && len(m.Detail) > capBytes {
							m.Detail = gang.TruncateText(m.Detail, capBytes)
						}
					}
				}
				if !req.directivesSynced {
					gang.SyncDirectiveRevs(next)
				}
				delete(unsynced, key)
				if !req.batchReadOnly {
					delete(completeMembers, key)
				}
			}
			dirtyUnmarshaled[key] = true
		}

		working[key] = next
		anyPersist = true
		if !hadCur || prevPhase != next.Phase || prevGen != next.Gen {
			transitions = append(transitions, gangShardTransition{
				id:       next.ID,
				oldPhase: prevPhase,
				newPhase: next.Phase,
				oldGen:   prevGen,
				newGen:   next.Gen,
				rev:      next.Rev,
				reason:   next.LastReason,
			})
		}
		if inPlace {
			outcomes[i] = gangMutateOutcome{changed: true}
			deferredOutcomes[i] = true
			hasDeferred[key] = true
		} else {
			outcomes[i] = gangMutateOutcome{rec: next.Clone(), changed: true}
		}
	}

	if len(dirtyUnmarshaled) > 0 {
		for key := range dirtyUnmarshaled {
			rec := working[key]
			if rec == nil {
				continue
			}
			raw, mErr := marshalGangRecord(rec, key)
			if mErr != nil {
				return nil, nil, nil, false, true
			}
			setRaw(key, string(raw))
		}
		if shardBytes > gang.ShardStripDetailLimitBytes {
			return nil, nil, nil, false, true
		}
	}
	if len(hasDeferred) > 0 {
		for i, def := range deferredOutcomes {
			if def {
				outcomes[i].rec = working[batch[i].key]
			}
		}
	}
	if !exists && len(data) == 0 {
		anyPersist = false
	}
	return data, outcomes, transitions, anyPersist, false
}

func (c *Controller) logGangTransition(tr gangShardTransition) {
	if c == nil {
		return
	}
	if tr.oldPhase == tr.newPhase && tr.oldGen == tr.newGen {
		return
	}
	c.log.Info("Gang state transition",
		"gang", tr.id,
		"old", string(tr.oldPhase),
		"new", string(tr.newPhase),
		"oldGen", tr.oldGen,
		"gen", tr.newGen,
		"rev", tr.rev,
		"reason", tr.reason)
}

func (c *Controller) listAllGangRecords(ctx context.Context) ([]*gang.Record, error) {
	return c.listAllGangRecordsWithMode(ctx, false)
}

// listAllGangRecordsStrict lists all local gang records and fails closed on any
// read, sync, context, JSON decode, or unsupported schemaVersion error (used for GC pinning).
func (c *Controller) listAllGangRecordsStrict(ctx context.Context) ([]*gang.Record, error) {
	return c.listAllGangRecordsWithMode(ctx, true)
}

func (c *Controller) listAllGangRecordsWithMode(ctx context.Context, failOnDecodeErr bool) ([]*gang.Record, error) {
	if !c.multiNodeConfigured() {
		return nil, nil
	}
	if ctx != nil {
		if err := ctx.Err(); err != nil {
			return nil, err
		}
	}
	ns := c.gangNamespace()
	var shards []*corev1.ConfigMap

	g := c.currentGang()
	var (
		infStarted bool
		lister     corelisters.ConfigMapLister
		synced     cache.InformerSynced
		lastSnap   [gang.NumStateShards]*corev1.ConfigMap
	)
	if g != nil {
		g.shardInfMu.RLock()
		infStarted = g.shardInfStarted
		lister = g.shardLister
		synced = g.shardSynced
		lastSnap = g.lastShardCM
		g.shardInfMu.RUnlock()
	}

	if infStarted {
		if lister == nil || synced == nil || !synced() {
			return nil, fmt.Errorf("gang shard informer is not yet synced")
		}
		listed, err := lister.ConfigMaps(ns).List(labels.Everything())
		if err != nil {
			return nil, fmt.Errorf("list cached gang shards: %w", err)
		}
		byName := make(map[string]*corev1.ConfigMap, len(listed))
		for _, cm := range listed {
			if cm != nil && strings.HasPrefix(cm.Name, gang.StateShardPrefix) {
				byName[cm.Name] = cm
			}
		}
		for i := 0; i < gang.NumStateShards; i++ {
			name := fmt.Sprintf("%s%d", gang.StateShardPrefix, i)
			if chosen := pickNewerShardCM(byName[name], lastSnap[i]); chosen != nil {
				byName[name] = chosen
			}
		}
		names := make([]string, 0, len(byName))
		for name := range byName {
			names = append(names, name)
		}
		sort.Strings(names)
		shards = make([]*corev1.ConfigMap, 0, len(names))
		for _, name := range names {
			shards = append(shards, byName[name])
		}
	} else {
		// Bare callers without a started shard informer (unit tests) fetch the 8 fixed
		// shard names by Get so gang_store never issues a live ConfigMaps.List.
		kubeClient := c.gangKubeClient()
		if kubeClient == nil {
			return nil, fmt.Errorf("kubernetes client unavailable")
		}
		for i := 0; i < gang.NumStateShards; i++ {
			name := fmt.Sprintf("%s%d", gang.StateShardPrefix, i)
			cm, err := kubeClient.CoreV1().ConfigMaps(ns).Get(ctx, name, metav1.GetOptions{})
			if err != nil {
				if apierrors.IsNotFound(err) {
					continue
				}
				return nil, fmt.Errorf("get gang shard %s: %w", name, err)
			}
			if !hasGangStateShardLabels(cm) {
				continue
			}
			shards = append(shards, cm)
		}
	}

	var out []*gang.Record
	for _, cm := range shards {
		if cm == nil || !strings.HasPrefix(cm.Name, gang.StateShardPrefix) {
			continue
		}
		for k, raw := range cm.Data {
			trimmed := strings.TrimSpace(raw)
			if trimmed == "" {
				continue
			}
			rec, uErr := decodeGangRecord(trimmed, k)
			if uErr != nil {
				if failOnDecodeErr {
					return nil, fmt.Errorf("read gang state entry %s in %s: %w", k, cm.Name, uErr)
				}
				c.log.Error(uErr, "Skipping unreadable gang state entry", "shard", cm.Name, "gang", k)
				continue
			}
			out = append(out, rec)
		}
	}
	return out, nil
}

// gangWKeyReservation stores an atomic explicit workload-key ownership entry in
// ConfigMap.BinaryData on the deterministic shard for "wkey:"+ns+"/"+wkey so it
// shares shard capacity checks without polluting ConfigMap.Data or annotations.
type gangWKeyReservation struct {
	ID      string `json:"id"`
	NS      string `json:"ns"`
	Kind    string `json:"kind"`
	Name    string `json:"name"`
	RootUID string `json:"rootUID"`
	WKey    string `json:"wkey"`
}

func gangWKeyReservationFromRecord(rec *gang.Record) *gangWKeyReservation {
	if rec == nil || !rec.ExplicitWKey || strings.TrimSpace(rec.WKey) == "" || strings.TrimSpace(rec.ID) == "" {
		return nil
	}
	return &gangWKeyReservation{
		ID:      rec.ID,
		NS:      strings.TrimSpace(rec.Namespace),
		Kind:    rec.RootKind,
		Name:    rec.RootName,
		RootUID: gangRecordRootUID(rec),
		WKey:    strings.TrimSpace(rec.WKey),
	}
}

func gangWKeyReservationShardID(ns, wkey string) types.UID {
	return types.UID("wkey:" + ns + "/" + gcsstore.SanitizeLogicalKey(wkey))
}

func gangWKeyReservationKey(ns, wkey string) string {
	sum := sha256.Sum256([]byte(ns + "/" + gcsstore.SanitizeLogicalKey(wkey)))
	return gangWKeyReservationPrefix + hex.EncodeToString(sum[:])[:32]
}

func (c *Controller) mutateGangShardBinary(
	ctx context.Context,
	shardIdx int,
	binKey string,
	fn func(cur []byte) ([]byte, bool, error),
) (bool, error) {
	g := c.currentGang()
	if g == nil || !g.enabled {
		return false, fmt.Errorf("multi-node coordination is disabled")
	}
	if shardIdx < 0 || shardIdx >= gang.NumStateShards || binKey == "" || fn == nil {
		return false, fmt.Errorf("invalid gang shard binary mutation")
	}
	if ctx == nil {
		ctx = context.Background()
	}
	if err := ctx.Err(); err != nil {
		return false, err
	}
	shardName := fmt.Sprintf("%s%d", gang.StateShardPrefix, shardIdx)
	ns := c.gangNamespace()

	g.shardMu[shardIdx].Lock()
	defer g.shardMu[shardIdx].Unlock()

	var lastErr error
	for attempt := 0; attempt < gangStoreMaxCASAttempts; attempt++ {
		if err := ctx.Err(); err != nil {
			return false, err
		}
		if attempt > 0 {
			timer := time.NewTimer(gangCASJitter())
			select {
			case <-ctx.Done():
				timer.Stop()
				return false, ctx.Err()
			case <-timer.C:
			}
		}
		kubeClient := c.gangKubeClient()
		if kubeClient == nil {
			return false, fmt.Errorf("kubernetes client unavailable")
		}
		opCtx, cancelOp := context.WithTimeout(ctx, g.effectiveCASAttemptTimeout())
		getTok := g.captureShardDeleteToken(shardIdx)
		cm, err := kubeClient.CoreV1().ConfigMaps(ns).Get(opCtx, shardName, metav1.GetOptions{})
		if err != nil && !apierrors.IsNotFound(err) {
			cancelOp()
			return false, fmt.Errorf("get gang shard %s: %w", shardName, err)
		}
		exists := err == nil && cm != nil
		if apierrors.IsNotFound(err) {
			g.clearLastShardCM(shardIdx, "")
		} else if exists && shardIdx == 0 && cm.UID != "" {
			g.observeShard0CMWithToken(cm, getTok)
		}
		var (
			curVal []byte
			hadKey bool
		)
		if exists && cm.BinaryData != nil {
			curVal, hadKey = cm.BinaryData[binKey]
		}
		nextVal, persist, fnErr := fn(slices.Clone(curVal))
		if fnErr != nil {
			cancelOp()
			return false, fnErr
		}
		if !persist {
			cancelOp()
			return false, nil
		}
		if nextVal == nil {
			if !exists || !hadKey {
				cancelOp()
				return false, nil
			}
			cmCopy := cm.DeepCopy()
			delete(cmCopy.BinaryData, binKey)
			updated, uErr := kubeClient.CoreV1().ConfigMaps(ns).Update(opCtx, cmCopy, metav1.UpdateOptions{})
			cancelOp()
			if uErr == nil {
				g.recordLastShardCMWithToken(shardIdx, updated, getTok)
				return true, nil
			}
			if apierrors.IsNotFound(uErr) {
				g.clearLastShardCM(shardIdx, cm.UID)
				return false, nil
			}
			if apierrors.IsConflict(uErr) {
				lastErr = uErr
				continue
			}
			return false, fmt.Errorf("update gang shard %s: %w", shardName, uErr)
		}
		if exists {
			if _, inData := cm.Data[binKey]; inData {
				cancelOp()
				return false, fmt.Errorf("gang shard %s binary key %s collides with Data entry", shardName, binKey)
			}
		}
		var shardBytes, oldLen int
		if exists {
			shardBytes = configMapDataBytes(cm.Data, cm.BinaryData)
			if hadKey {
				oldLen = len(binKey) + len(curVal)
			}
		}
		newLen := len(binKey) + len(nextVal)
		limit := gang.ShardAdmitSoftLimitBytes
		if hadKey {
			limit = gang.ShardHardGrowthLimitBytes
		}
		if newLen > oldLen && shardBytes-oldLen+newLen > limit {
			cancelOp()
			return false, &gangStateCapacityError{
				shard: shardName,
				msg: fmt.Sprintf("%s: gang shard %s (%d bytes) plus workload-key reservation (%d bytes) exceeds %d-byte limit",
					gang.ReasonStateCapacityExceeded, shardName, shardBytes-oldLen, newLen, limit),
			}
		}
		if !exists {
			newCM := &corev1.ConfigMap{
				ObjectMeta: metav1.ObjectMeta{
					Name:      shardName,
					Namespace: ns,
					Labels:    gangStateShardLabels(),
				},
				BinaryData: map[string][]byte{binKey: slices.Clone(nextVal)},
			}
			createTok := g.captureShardDeleteToken(shardIdx)
			created, cErr := kubeClient.CoreV1().ConfigMaps(ns).Create(opCtx, newCM, metav1.CreateOptions{})
			cancelOp()
			if cErr == nil {
				g.recordLastShardCMWithToken(shardIdx, created, createTok)
				return true, nil
			}
			if apierrors.IsAlreadyExists(cErr) || apierrors.IsConflict(cErr) {
				lastErr = cErr
				continue
			}
			return false, fmt.Errorf("create gang shard %s: %w", shardName, cErr)
		}
		cmCopy := cm.DeepCopy()
		if cmCopy.BinaryData == nil {
			cmCopy.BinaryData = make(map[string][]byte, 1)
		}
		cmCopy.BinaryData[binKey] = slices.Clone(nextVal)
		updated, uErr := kubeClient.CoreV1().ConfigMaps(ns).Update(opCtx, cmCopy, metav1.UpdateOptions{})
		cancelOp()
		if uErr == nil {
			g.recordLastShardCMWithToken(shardIdx, updated, getTok)
			return true, nil
		}
		if apierrors.IsNotFound(uErr) {
			g.clearLastShardCM(shardIdx, cm.UID)
			lastErr = uErr
			continue
		}
		if apierrors.IsConflict(uErr) {
			lastErr = uErr
			continue
		}
		return false, fmt.Errorf("update gang shard %s: %w", shardName, uErr)
	}
	return false, fmt.Errorf("gang shard %s CAS conflict after %d attempts: %w", shardName, gangStoreMaxCASAttempts, lastErr)
}

func (c *Controller) reserveExplicitGangWKey(ctx context.Context, pod *corev1.Pod, spec *gang.Spec) error {
	if c == nil || spec == nil {
		return nil
	}
	ns := strings.TrimSpace(spec.Namespace)
	wkey := strings.TrimSpace(spec.WKey)
	id := strings.TrimSpace(string(spec.ID))
	if ns == "" || wkey == "" || id == "" {
		return nil
	}
	g := c.currentGang()
	if g == nil || !g.enabled {
		return newGangRetryableError("multi-node coordination is unavailable")
	}
	rootUID := strings.TrimSpace(string(cmp.Or(spec.EffectiveRootUID(), spec.ID)))
	want := gangWKeyReservation{
		ID:      id,
		NS:      ns,
		Kind:    spec.RootKind,
		Name:    spec.RootName,
		RootUID: rootUID,
		WKey:    wkey,
	}
	normWKey := gcsstore.SanitizeLogicalKey(wkey)
	shardID := gangWKeyReservationShardID(ns, wkey)
	shardIdx := gang.ShardIndex(shardID)
	shardName := gang.ShardName(shardID)
	binKey := gangWKeyReservationKey(ns, wkey)

	// Fast-path same-owner no-write when the synced shard cache already reflects our reservation.
	if cached, ok := c.getCachedGangShardCM(shardIdx, shardName); ok && cached != nil {
		if raw := cached.BinaryData[binKey]; len(raw) > 0 {
			var existing gangWKeyReservation
			if json.Unmarshal(raw, &existing) == nil &&
				existing.ID == want.ID && existing.RootUID == want.RootUID &&
				existing.NS == want.NS && gcsstore.SanitizeLogicalKey(existing.WKey) == normWKey {
				return nil
			}
		}
	}

	wantRaw, mErr := json.Marshal(want)
	if mErr != nil {
		return fmt.Errorf("marshal gang workload-key reservation: %w", mErr)
	}
	sfKey := ns + "\x00" + normWKey + "\x00" + id + "\x00" + rootUID
	_, err := g.wkeySF.DoWithTimeout(ctx, sfKey, gangManifestFlushTimeout, func(sfCtx context.Context) (interface{}, error) {
		var (
			hasReplace     bool
			replaceID      string
			replaceRootUID string
		)
		for round := 0; round < 4; round++ {
			var conflict *gangWKeyReservation
			_, casErr := c.mutateGangShardBinary(sfCtx, shardIdx, binKey, func(cur []byte) ([]byte, bool, error) {
				conflict = nil
				if len(cur) == 0 {
					return wantRaw, true, nil
				}
				var existing gangWKeyReservation
				if json.Unmarshal(cur, &existing) != nil || strings.TrimSpace(existing.ID) == "" {
					return wantRaw, true, nil
				}
				if existing.NS != want.NS || gcsstore.SanitizeLogicalKey(existing.WKey) != normWKey {
					return cur, false, &gangConflictAdmissionError{
						msg: fmt.Sprintf("Gang workload key %q reservation slot collides with %s/%s (gang %s)",
							wkey, existing.NS, existing.WKey, existing.ID),
					}
				}
				if existing.ID == want.ID && existing.RootUID == want.RootUID {
					return cur, false, nil
				}
				if hasReplace && existing.ID == replaceID && existing.RootUID == replaceRootUID {
					return wantRaw, true, nil
				}
				cp := existing
				conflict = &cp
				return cur, false, nil
			})
			if casErr != nil {
				var scErr *gangStateCapacityError
				var cfErr *gangConflictAdmissionError
				if errors.As(casErr, &scErr) || errors.As(casErr, &cfErr) {
					return nil, casErr
				}
				return nil, newGangRetryableError("reserve gang workload key %s: %w", wkey, casErr)
			}
			if conflict == nil {
				return nil, nil
			}
			otherSpec := &gang.Spec{
				ID:        types.UID(conflict.ID),
				RootUID:   types.UID(conflict.RootUID),
				Namespace: conflict.NS,
				RootKind:  conflict.Kind,
				RootName:  conflict.Name,
				WKey:      conflict.WKey,
			}
			rs, rsErr := c.resolveGangRootState(sfCtx, otherSpec)
			if rsErr != nil {
				return nil, newGangRetryableError("check live owner of gang workload key %s (%s/%s): %w",
					wkey, conflict.Kind, conflict.Name, rsErr)
			}
			if rs.Exists && !rs.Deleted && !rs.Completed && !rs.Failed {
				msg := fmt.Sprintf("Gang workload key %q is already in use by live %s %s/%s (gang %s); two simultaneously live roots cannot share one workload key",
					wkey, conflict.Kind, conflict.NS, conflict.Name, conflict.ID)
				return nil, &gangConflictAdmissionError{msg: msg}
			}
			hasReplace = true
			replaceID = conflict.ID
			replaceRootUID = conflict.RootUID
		}
		return nil, newGangRetryableError("reserve gang workload key %s: concurrent owner replacement; retry", wkey)
	})
	if err != nil {
		var cfErr *gangConflictAdmissionError
		if errors.As(err, &cfErr) {
			c.emitGangEvent(ctx, pod, spec, gang.ReasonConfigConflict, cfErr.Error(), false)
			return err
		}
		var scErr *gangStateCapacityError
		if errors.As(err, &scErr) {
			c.emitGangEvent(ctx, pod, spec, gang.ReasonStateCapacityExceeded, scErr.Error(), false)
			return err
		}
		var retryErr *gangRetryableAdmissionError
		if errors.As(err, &retryErr) {
			return err
		}
		return newGangRetryableError("reserve gang workload key %s: %w", wkey, err)
	}
	return nil
}

func (c *Controller) deleteExplicitGangWKeyReservation(ctx context.Context, ns, wkey, id, rootUID string) error {
	if c == nil {
		return nil
	}
	ns = strings.TrimSpace(ns)
	wkey = strings.TrimSpace(wkey)
	id = strings.TrimSpace(id)
	rootUID = strings.TrimSpace(rootUID)
	if ns == "" || wkey == "" || id == "" {
		return nil
	}
	shardID := gangWKeyReservationShardID(ns, wkey)
	shardIdx := gang.ShardIndex(shardID)
	shardName := gang.ShardName(shardID)
	binKey := gangWKeyReservationKey(ns, wkey)
	if cached, ok := c.getCachedGangShardCM(shardIdx, shardName); ok && (cached == nil || len(cached.BinaryData[binKey]) == 0) {
		return nil
	}
	_, err := c.mutateGangShardBinary(ctx, shardIdx, binKey, func(cur []byte) ([]byte, bool, error) {
		if len(cur) == 0 {
			return nil, false, nil
		}
		var existing gangWKeyReservation
		if json.Unmarshal(cur, &existing) != nil {
			return cur, false, nil
		}
		if existing.ID == id && existing.RootUID == rootUID {
			return nil, true, nil
		}
		return cur, false, nil
	})
	return err
}

func (c *Controller) shouldSweepOrphanGangWKeys(now time.Time) bool {
	g := c.currentGang()
	if g == nil {
		return false
	}
	g.warnMu.Lock()
	defer g.warnMu.Unlock()
	if !g.lastWKeySweepAt.IsZero() && now.Sub(g.lastWKeySweepAt) < gangWKeyOrphanSweepInterval {
		return false
	}
	g.lastWKeySweepAt = now
	return true
}

func (c *Controller) sweepOrphanGangWKeyReservations(ctx context.Context, records []*gang.Record) {
	if c == nil {
		return
	}
	type candidate struct {
		shardIdx int
		key      string
		raw      []byte
	}
	var cands []candidate
	for i := 0; i < gang.NumStateShards; i++ {
		cm, ok := c.getCachedGangShardCM(i, fmt.Sprintf("%s%d", gang.StateShardPrefix, i))
		if !ok || cm == nil || len(cm.BinaryData) == 0 {
			continue
		}
		for k, raw := range cm.BinaryData {
			if strings.HasPrefix(k, gangWKeyReservationPrefix) && len(raw) > 0 {
				cands = append(cands, candidate{shardIdx: i, key: k, raw: slices.Clone(raw)})
			}
		}
	}
	if len(cands) == 0 {
		return
	}
	liveIDs := make(map[string]bool, len(records))
	for _, rec := range records {
		if rec != nil && rec.ID != "" {
			liveIDs[rec.ID] = true
		}
	}
	for _, cand := range cands {
		if ctx != nil && ctx.Err() != nil {
			return
		}
		var entry gangWKeyReservation
		if json.Unmarshal(cand.raw, &entry) != nil || strings.TrimSpace(entry.ID) == "" {
			wantRaw := cand.raw
			_, _ = c.mutateGangShardBinary(ctx, cand.shardIdx, cand.key, func(cur []byte) ([]byte, bool, error) {
				if slices.Equal(cur, wantRaw) {
					return nil, true, nil
				}
				return cur, false, nil
			})
			continue
		}
		if liveIDs[entry.ID] {
			continue
		}
		rs, rsErr := c.resolveGangRootState(ctx, &gang.Spec{
			ID:        types.UID(entry.ID),
			RootUID:   types.UID(entry.RootUID),
			Namespace: entry.NS,
			RootKind:  entry.Kind,
			RootName:  entry.Name,
			WKey:      entry.WKey,
		})
		if rsErr != nil || (rs.Exists && !rs.Deleted && !rs.Completed && !rs.Failed) {
			continue
		}
		wantID := entry.ID
		wantRootUID := entry.RootUID
		if _, dErr := c.mutateGangShardBinary(ctx, cand.shardIdx, cand.key, func(cur []byte) ([]byte, bool, error) {
			if len(cur) == 0 {
				return nil, false, nil
			}
			var existing gangWKeyReservation
			if json.Unmarshal(cur, &existing) != nil {
				return cur, false, nil
			}
			if existing.ID == wantID && existing.RootUID == wantRootUID {
				return nil, true, nil
			}
			return cur, false, nil
		}); dErr != nil {
			c.log.Info("Deferred orphan gang workload-key reservation cleanup",
				"gang", entry.ID, "wkey", entry.WKey, "error", dErr.Error())
		}
	}
}
