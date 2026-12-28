// Copyright 2026 Google LLC
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//     http://www.apache.org/licenses/LICENSE-2.0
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
	"encoding/json"
	"errors"
	"fmt"
	"net/netip"
	"os"
	"sort"
	"strconv"
	"strings"
	"sync"
	"time"

	"golang.org/x/sync/errgroup"
	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/labels"
	"k8s.io/apimachinery/pkg/types"

	"github.com/gke-labs/hibernaut/pkg/events"
	"github.com/gke-labs/hibernaut/pkg/gang"
	"github.com/gke-labs/hibernaut/pkg/metrics"
	"github.com/gke-labs/hibernaut/pkg/workload"
)

const (
	gangTickInterval                 = time.Second
	gangTickSweepTimeout             = 3 * time.Second
	gangEscalationEvictRetryInterval = 60 * time.Second
	gangTickConcurrency              = 16
	gangStandbyOverdueGrace          = 3 * time.Second
	gangDirectiveRepairGrace         = 2 * time.Second
	gangRosterValidationTimeout      = 3 * time.Second
	gangRosterValidationConcurrency  = 16
	gangInitMaxAttempts              = 5
	gangInitBaseRetryDelay           = 500 * time.Millisecond
	gangInitBgRetryBaseDelay         = 5 * time.Second
	gangInitBgRetryMaxDelay          = 60 * time.Second
)

type gangPreflightPermanentError struct {
	err error
}

func (e *gangPreflightPermanentError) Error() string { return e.err.Error() }
func (e *gangPreflightPermanentError) Unwrap() error { return e.err }

// initMultiNodeWithRetry retries initMultiNode with exponential backoff on startup when
// HIBERNAUT_MULTI_NODE_ENABLED is true so transient API errors recover before degrading
// gang mode. Deterministic preflight failures (invalid/overlapping VIP CIDR or IPv6-only
// clusters) return immediately without retrying.
func (c *Controller) initMultiNodeWithRetry(ctx context.Context) error {
	if !parseControllerBoolEnv(gang.EnvMultiNodeEnabled, false) {
		return nil
	}
	var lastErr error
	delay := gangInitBaseRetryDelay
	for attempt := 1; attempt <= gangInitMaxAttempts; attempt++ {
		if err := c.initMultiNode(ctx); err == nil {
			return nil
		} else {
			lastErr = err
			var permErr *gangPreflightPermanentError
			if errors.As(err, &permErr) || attempt == gangInitMaxAttempts {
				break
			}
			c.log.Info("Retrying multi-node startup initialization after error", "attempt", attempt, "delay", delay.String(), "error", err.Error())
			timer := time.NewTimer(delay)
			select {
			case <-ctx.Done():
				timer.Stop()
				return fmt.Errorf("multi-node startup initialization cancelled: %w (last error: %v)", ctx.Err(), lastErr)
			case <-timer.C:
			}
			delay *= 2
		}
	}
	return lastErr
}

// recordMultiNodeInitDegraded disables active gang coordination non-fatally after a
// startup preflight failure while keeping a non-nil gangController (enabled=false) so
// gang CR retention, GC pinning, and orphan-sweep protection remain active. Only
// gangPreflightPermanentError latches permanent degradation; transient failures can
// be retried in the background via startMultiNodeInitRetryLoop.
func (c *Controller) recordMultiNodeInitDegraded(ctx context.Context, err error) {
	if c == nil || err == nil {
		return
	}
	var permErr *gangPreflightPermanentError
	permanent := errors.As(err, &permErr)
	rayEnabled := parseControllerBoolEnv(gang.EnvMultiNodeRayEnabled, false)
	registry := gang.NewDefaultRegistry()
	if rayEnabled {
		registry = gang.NewDefaultRegistryWithRay()
	}
	rawVIPCIDR := strings.TrimSpace(os.Getenv(gang.EnvMultiNodeVIPCIDR))
	var vipCIDR netip.Prefix
	if parsed, parseErr := gang.ParseVIPCIDR(rawVIPCIDR); parseErr == nil {
		vipCIDR = parsed
	}
	var replaced *gangController
	c.gangMu.Lock()
	if rawVIPCIDR == "" && c.gang != nil && c.gang.vipCIDR.IsValid() {
		vipCIDR = c.gang.vipCIDR
	}
	if c.gang == nil || c.gang.enabled || c.gang.rayEnabled != rayEnabled || c.gang.vipCIDR != vipCIDR {
		replaced = c.gang
		c.gang = &gangController{
			enabled:               false,
			rayEnabled:            rayEnabled,
			vipCIDR:               vipCIDR,
			restoreBarrierTimeout: gang.DefaultRestoreBarrierTimeout,
			registry:              registry,
			pinCacheTTL:           gangPinCacheNegativeDefaultTTL,
			pinCachePosTTL:        gangPinCachePositiveDefaultTTL,
			pinCacheErrTTL:        gangPinCacheErrorDefaultTTL,
		}
	}
	c.gangDegradedReason = err.Error()
	c.gangDegradedPermanent = permanent
	c.gangMu.Unlock()
	if replaced != nil {
		if prevCtx, wasStarted := replaced.stopGangShardInformer(); wasStarted && prevCtx != nil && prevCtx.Err() == nil {
			c.startGangShardInformer(prevCtx)
		}
	}
	msg := fmt.Sprintf("Multi-node gang coordination disabled after startup preflight failure (single-node protection remains active): %v", err)
	c.log.Error(err, "WARNING: Multi-node gang coordination disabled after startup preflight failure; continuing with single-node protection", "permanent", permanent)
	if c.canEmitEvents() {
		podName := cmp.Or(strings.TrimSpace(c.podName), strings.TrimSpace(os.Getenv("POD_NAME")))
		if podName != "" {
			ns := c.gangNamespace()
			c.emitEvent(ctx, corev1.EventTypeWarning, gang.ReasonDegraded, msg, events.ObjectRef{
				APIVersion: "v1",
				Kind:       "Pod",
				Namespace:  ns,
				Name:       podName,
			})
		}
	}
}

// startMultiNodeInitRetryLoop retries initMultiNode in the background with bounded
// exponential backoff when startup degraded on a transient (non-permanent) error.
func (c *Controller) startMultiNodeInitRetryLoop(ctx context.Context) {
	c.startMultiNodeInitRetryLoopWithBackoff(ctx, gangInitBgRetryBaseDelay, gangInitBgRetryMaxDelay)
}

func (c *Controller) startMultiNodeInitRetryLoopWithBackoff(ctx context.Context, baseDelay, maxDelay time.Duration) {
	if c == nil || c.multiNodeActive() {
		return
	}
	reason, permanent := c.gangDegradedState()
	if reason == "" || permanent {
		return
	}
	if baseDelay <= 0 {
		baseDelay = gangInitBgRetryBaseDelay
	}
	if maxDelay < baseDelay {
		maxDelay = baseDelay
	}
	c.gangRetryOnce.Do(func() {
		go func() {
			delay := baseDelay
			for {
				timer := time.NewTimer(delay)
				select {
				case <-ctx.Done():
					timer.Stop()
					return
				case <-timer.C:
				}
				if c.multiNodeActive() {
					return
				}
				if _, perm := c.gangDegradedState(); perm {
					return
				}
				err := c.initMultiNode(ctx)
				if err == nil {
					c.startGangLoops(ctx)
					return
				}
				var permErr *gangPreflightPermanentError
				if errors.As(err, &permErr) {
					c.recordMultiNodeInitDegraded(ctx, err)
					return
				}
				c.gangMu.Lock()
				if c.gang == nil || !c.gang.enabled {
					c.gangDegradedReason = err.Error()
				}
				c.gangMu.Unlock()
				delay = min(delay*2, maxDelay)
				c.log.Info("Background multi-node initialization retry failed; keeping degraded retention active",
					"nextDelay", delay.String(), "error", err.Error())
			}
		}()
	})
}

// initMultiNode validates multi-node env config and ensures the configured IPv4 VIP CIDR does not
// overlap cluster node Pod CIDRs, node addresses, or the default/kubernetes Service IP.
// Callers invoke initMultiNodeWithRetry at startup and call recordMultiNodeInitDegraded on error.
func (c *Controller) initMultiNode(ctx context.Context) error {
	if !parseControllerBoolEnv(gang.EnvMultiNodeEnabled, false) {
		return nil
	}
	vipCIDR, err := gang.ParseVIPCIDR(os.Getenv(gang.EnvMultiNodeVIPCIDR))
	if err != nil {
		return &gangPreflightPermanentError{err: err}
	}
	restoreBarrierTimeout, err := gang.ParseRestoreBarrierTimeout(os.Getenv(gang.EnvMultiNodeRestoreBarrierTimeout))
	if err != nil {
		return &gangPreflightPermanentError{err: err}
	}
	holdPolicy, err := gang.ParseHoldPolicy(os.Getenv(gang.EnvMultiNodeHoldPolicy))
	if err != nil {
		return &gangPreflightPermanentError{err: err}
	}
	reserved, hasIPv4PodCIDR, hasIPv6PodCIDR, err := c.collectClusterIPv4Reserved(ctx)
	if err != nil {
		return fmt.Errorf("discover cluster IPv4 networks: %w", err)
	}
	if !hasIPv4PodCIDR {
		noV4Err := fmt.Errorf("multi-node requires an IPv4 node Pod CIDR, but none was found")
		if hasIPv6PodCIDR {
			return &gangPreflightPermanentError{err: fmt.Errorf("%w (IPv6-only cluster detected)", noV4Err)}
		}
		return noV4Err
	}
	if err := gang.ValidateCIDRNoOverlap(vipCIDR, reserved); err != nil {
		return &gangPreflightPermanentError{err: err}
	}
	rayEnabled := parseControllerBoolEnv(gang.EnvMultiNodeRayEnabled, false)
	registry := gang.NewDefaultRegistry()
	if rayEnabled {
		registry = gang.NewDefaultRegistryWithRay()
	}
	next := &gangController{
		enabled:               true,
		rayEnabled:            rayEnabled,
		vipCIDR:               vipCIDR,
		restoreBarrierTimeout: restoreBarrierTimeout,
		holdPolicy:            holdPolicy,
		registry:              registry,
		pinCacheTTL:           gangPinCacheNegativeDefaultTTL,
		pinCachePosTTL:        gangPinCachePositiveDefaultTTL,
		pinCacheErrTTL:        gangPinCacheErrorDefaultTTL,
	}
	c.gangMu.Lock()
	prev := c.gang
	c.gangDegradedReason = ""
	c.gangDegradedPermanent = false
	c.gang = next
	c.gangMu.Unlock()
	if prev != nil {
		if prevCtx, wasStarted := prev.stopGangShardInformer(); wasStarted && prevCtx != nil && prevCtx.Err() == nil {
			c.startGangShardInformer(prevCtx)
		}
	}
	c.log.Info("Enabled multi-node gang coordination", "vipCIDR", vipCIDR.String(), "rayEnabled", rayEnabled, "restoreBarrierTimeout", restoreBarrierTimeout.String())
	return nil
}

func (c *Controller) collectClusterIPv4Reserved(ctx context.Context) ([]netip.Prefix, bool, bool, error) {
	kubeClient := c.webhookKubeClient()
	if kubeClient == nil {
		return nil, false, false, fmt.Errorf("kubernetes client unavailable")
	}
	var reserved []netip.Prefix
	hasIPv4PodCIDR := false
	hasIPv6PodCIDR := false
	nodes, err := kubeClient.CoreV1().Nodes().List(ctx, metav1.ListOptions{})
	if err != nil {
		return nil, false, false, fmt.Errorf("list nodes: %w", err)
	}
	for i := range nodes.Items {
		n := &nodes.Items[i]
		for _, raw := range nodePodCIDRs(n) {
			p, pErr := netip.ParsePrefix(strings.TrimSpace(raw))
			if pErr != nil {
				continue
			}
			if p.Addr().Is4() {
				hasIPv4PodCIDR = true
				reserved = append(reserved, p.Masked())
			} else if p.Addr().Is6() && !p.Addr().Is4In6() {
				hasIPv6PodCIDR = true
			}
		}
		for _, a := range n.Status.Addresses {
			addr, aErr := netip.ParseAddr(strings.TrimSpace(a.Address))
			if aErr == nil && addr.Unmap().Is4() {
				reserved = append(reserved, netip.PrefixFrom(addr.Unmap(), 32))
			}
		}
	}
	if raw := strings.TrimSpace(os.Getenv("KUBERNETES_SERVICE_HOST")); raw != "" {
		if addr, aErr := netip.ParseAddr(raw); aErr == nil && addr.Unmap().Is4() {
			reserved = append(reserved, netip.PrefixFrom(addr.Unmap(), 32))
		}
	}
	return reserved, hasIPv4PodCIDR, hasIPv6PodCIDR, nil
}

// startGangLoops runs on EVERY controller replica. The leader executes the 1s sweep
// (16x concurrency, 3s budget, detached 10s GCS flush); standby replicas serve RPCs,
// fan out their own winning CAS transitions, and act only on cut/resume deadlines
// overdue by at least 3s.
func (c *Controller) startGangLoops(ctx context.Context) {
	if !c.multiNodeActive() {
		return
	}
	c.startGangShardInformer(ctx)
	c.gangLoopsOnce.Do(func() {
		go func() {
			cidCtx, cidCancel := context.WithTimeout(ctx, 5*time.Second)
			if _, err := c.effectiveGangClusterID(cidCtx); err != nil && ctx.Err() == nil {
				c.log.Info("Deferred gang cluster ID initialization; will retry on first cross-cluster use", "error", err.Error())
			}
			cidCancel()
		}()
		go func() {
			ticker := time.NewTicker(gangTickInterval)
			defer ticker.Stop()
			for {
				select {
				case <-ctx.Done():
					return
				case <-ticker.C:
					tickCtx, cancel := context.WithTimeout(ctx, gangTickSweepTimeout)
					c.runGangTickSweep(tickCtx)
					cancel()
				}
			}
		}()
	})
}

// runGangTickOnce executes one gang sweep and waits for detached GCS flushes and async
// directive fan-out to drain (or ctx to finish).
func (c *Controller) runGangTickOnce(ctx context.Context) {
	c.runGangTickSweep(ctx)
	c.waitGangManifestFlushes(ctx)
	c.waitGangFanOut(ctx)
}

// runGangTickSweep runs one bounded (16x) non-blocking gang sweep, dispatching directive
// fan-out and 10s GCS manifest/claim operations asynchronously so slow storage never
// stalls the 3s sweep.
func (c *Controller) runGangTickSweep(ctx context.Context) {
	records, err := c.listAllGangRecords(ctx)
	if err != nil {
		c.log.Info("Gang tick failed to list state shards", "error", err.Error())
		return
	}
	now := c.now()
	isLeader := !c.isStandby()
	suspendedRetention := c.effectiveGangUnclaimedTTL()
	var eg errgroup.Group
	eg.SetLimit(gangTickConcurrency)
	for _, rec := range records {
		if rec == nil || rec.ID == "" {
			continue
		}
		rec := rec
		eg.Go(func() error {
			if ctx.Err() != nil {
				return nil
			}
			if !isLeader {
				c.runGangStandbyTickRecord(ctx, rec, now, suspendedRetention)
				return nil
			}
			c.runGangLeaderTickRecord(ctx, rec, now, suspendedRetention)
			return nil
		})
	}
	_ = eg.Wait()
	if isLeader && (ctx == nil || ctx.Err() == nil) && c.shouldSweepOrphanGangWKeys(now) {
		c.sweepOrphanGangWKeyReservations(ctx, records)
	}
}

func (c *Controller) runGangStandbyTickRecord(ctx context.Context, rec *gang.Record, now time.Time, suspendedRetention time.Duration) {
	if !isGangStandbyDeadlineOverdue(rec, now) {
		return
	}
	if rec.Phase == gang.PhaseSuspended && !rec.ClaimFenced && gang.AllMembersRestored(rec) {
		if advRec, advFanOut, _ := c.validateAndAdvanceSuspendedRoster(ctx, rec, "standby-tick"); advFanOut && advRec != nil {
			c.enqueueGangFanOut(advRec)
		}
		return
	}
	grace := int64(gangStandbyOverdueGrace / time.Second)
	if rec.Phase == gang.PhaseResuming && rec.OpenFencePending && !rec.ClaimFenced && !rec.ClaimReleasePending &&
		(rec.ResumeDeadlineUnix <= 0 || now.Unix()-rec.ResumeDeadlineUnix < grace) {
		c.dispatchGangOpenFence(rec, now, "Standby gang opening fence retry deferred")
		return
	}
	defaultBucket := ""
	if gcs := c.currentGCSClient(); gcs != nil {
		defaultBucket = gcs.Bucket
	}
	var needsFanOut bool
	updated, didMutate, mErr := c.mutateGangRecord(ctx, types.UID(rec.ID), func(cur *gang.Record) (*gang.Record, bool, error) {
		needsFanOut = false
		if cur == nil || !isGangStandbyDeadlineOverdue(cur, now) {
			return cur, false, nil
		}
		populateManifestSelectionDigest(cur, defaultBucket)
		didChange, res := gang.Advance(cur, gang.Event{Kind: gang.EventTick, SuspendedRetention: suspendedRetention}, now)
		needsFanOut = res.NeedsFanOut
		return cur, didChange, nil
	})
	if mErr != nil || !didMutate || updated == nil {
		return
	}
	if needsFanOut {
		c.enqueueGangFanOut(updated)
	}
	if updated.CrossCluster && (updated.ManifestDirty || updated.ManifestTombstone) {
		c.dispatchGangManifestSync(updated)
	}
}

func hasReleasablePreOpenClaim(rec *gang.Record) bool {
	if rec == nil || !rec.CrossCluster || strings.TrimSpace(rec.WKey) == "" || rec.ClaimClusterID == "" {
		return false
	}
	if rec.ClaimOpening || rec.ResumeOpenRev > 0 || rec.ManifestTombstone {
		return false
	}
	if rec.ClaimGen != 0 && rec.ClaimGen != rec.Gen && !rec.ClaimReleasePending {
		return false
	}
	return rec.Phase != gang.PhaseRunning || rec.ClaimReleasePending
}

func (c *Controller) dispatchGangClaimRelease(rec *gang.Record, reason string) {
	if rec == nil || rec.ID == "" {
		return
	}
	id := rec.ID
	ref := gangClaimRefFromRecord(rec)
	c.dispatchGangStorageOp("claim:"+id, func(opCtx context.Context) {
		if err := c.releaseGangClaimPreOpenFor(opCtx, types.UID(id), &ref, reason); err != nil {
			c.log.Info("Gang pre-open claim release deferred; tick loop will retry",
				"gang", id, "claimGen", ref.gen, "claimEpoch", ref.epoch, "reason", reason, "error", err.Error())
		}
	})
}

func (c *Controller) dispatchGangOpenFence(rec *gang.Record, now time.Time, deferMsg string) {
	if rec == nil || rec.ID == "" {
		return
	}
	if g := c.currentGang(); g != nil && g.isGangOpenFenceBackedOff(rec.ID, now) {
		return
	}
	snap := rec.Clone()
	c.dispatchGangStorageOp("openfence:"+snap.ID, func(opCtx context.Context) {
		target := snap
		id := types.UID(snap.ID)
		if cached := c.getCachedGangRecord(id); cached != nil {
			if cached.Gen > snap.Gen {
				if g := c.currentGang(); g != nil {
					g.setGangOpenFenceError(snap.ID, snap.Gen, nil)
				}
				return
			}
			if cached.Gen == snap.Gen && cached.Rev > snap.Rev {
				target = cached
			}
		} else if cm, cacheOK := c.getCachedGangShardCM(gang.ShardIndex(id), gang.ShardName(id)); cacheOK && (cm == nil || strings.TrimSpace(cm.Data[snap.ID]) == "") {
			if g := c.currentGang(); g != nil {
				g.setGangOpenFenceError(snap.ID, snap.Gen, nil)
			}
			return
		}
		if !isReadyForOpeningFence(target) || !target.RequiresOpeningFence() {
			if g := c.currentGang(); g != nil {
				g.setGangOpenFenceError(snap.ID, snap.Gen, nil)
			}
			return
		}
		if _, _, err := c.persistOpeningFenceAndAdvance(opCtx, target); err != nil {
			if !errors.Is(err, errGangOpenFenceSuperseded) {
				if g := c.currentGang(); g != nil {
					g.setGangOpenFenceBackoff(snap.ID, c.now())
				}
			}
			c.log.Info(deferMsg, "gang", snap.ID, "error", err.Error())
		}
	})
}

// areGangMemberPodsAbsentOrTerminalLive performs a bounded authoritative live GET
// check on every recorded member Pod of rec. DeletionTimestamp alone does not count
// as absent or terminal; only NotFound, a different UID, Succeeded, or Failed does.
func (c *Controller) areGangMemberPodsAbsentOrTerminalLive(ctx context.Context, rec *gang.Record) (bool, error) {
	if c == nil || rec == nil {
		return false, fmt.Errorf("missing gang record")
	}
	kubeClient := c.gangKubeClient()
	if kubeClient == nil {
		return false, fmt.Errorf("kubernetes client unavailable")
	}
	checkCtx, cancel := context.WithTimeout(ctx, 5*time.Second)
	defer cancel()
	var (
		mu       sync.Mutex
		allGone  = true
		firstErr error
	)
	eg, egCtx := errgroup.WithContext(checkCtx)
	eg.SetLimit(gangTickConcurrency)
	wantGen := strconv.FormatUint(rec.Gen, 10)
	for i := 0; i < rec.Size; i++ {
		m := rec.Members[i]
		if m == nil || strings.TrimSpace(m.PodName) == "" {
			continue
		}
		ns := cmp.Or(strings.TrimSpace(m.Namespace), rec.Namespace)
		podName := strings.TrimSpace(m.PodName)
		podUID := strings.TrimSpace(m.PodUID)
		eg.Go(func() error {
			mu.Lock()
			stop := !allGone || firstErr != nil
			mu.Unlock()
			if stop {
				return nil
			}
			live, err := kubeClient.CoreV1().Pods(ns).Get(egCtx, podName, metav1.GetOptions{})
			if err != nil {
				if apierrors.IsNotFound(err) {
					return nil
				}
				mu.Lock()
				if firstErr == nil {
					firstErr = err
				}
				allGone = false
				mu.Unlock()
				return nil
			}
			if live == nil {
				return nil
			}
			if podUID != "" {
				if string(live.UID) != podUID {
					return nil
				}
			} else if live.Annotations == nil || live.Annotations[gang.AnnGangID] != rec.ID || live.Annotations[gang.AnnGangGen] != wantGen {
				return nil
			}
			if live.Status.Phase == corev1.PodSucceeded || live.Status.Phase == corev1.PodFailed {
				return nil
			}
			mu.Lock()
			allGone = false
			mu.Unlock()
			return nil
		})
	}
	_ = eg.Wait()
	return allGone && firstErr == nil, firstErr
}

func (c *Controller) runGangLeaderTickRecord(ctx context.Context, rec *gang.Record, now time.Time, suspendedRetention time.Duration) {
	spec := specFromRecord(rec)
	rootState, rsErr := c.resolveGangRootStateForRecord(ctx, spec, rec)
	rootMissing := rsErr == nil && !rootState.Exists
	rootCompleted := rsErr == nil && rootState.Exists && rootState.Completed
	rootFailed := rsErr == nil && rootState.Exists && rootState.Failed && !rootState.Completed
	if rootMissing {
		if hasReleasablePreOpenClaim(rec) && !(rec.ClaimReleasePending && isManifestTombstoneRetentionExpired(rec, now, suspendedRetention)) {
			c.dispatchGangClaimRelease(rec, "root-missing")
			return
		}
		if rec.CrossCluster && strings.TrimSpace(rec.WKey) != "" {
			if rec.ClaimOpening {
				if rec.ManifestTombstone {
					if !isManifestTombstoneRetentionExpired(rec, now, suspendedRetention) {
						c.dispatchGangManifestSync(rec)
						return
					}
				} else {
					if !rec.ClaimFenced && rec.ResumeOpenRev == 0 {
						fenced, didFence, fErr := c.mutateGangRecord(ctx, types.UID(rec.ID), func(cur *gang.Record) (*gang.Record, bool, error) {
							if cur == nil || cur.Gen != rec.Gen || !cur.ClaimOpening || cur.ResumeOpenRev > 0 || cur.ClaimFenced {
								return cur, false, nil
							}
							cur.ClaimFenced = true
							cur.OpenFencePending = false
							cur.RestoreGo = false
							cur.UpdatedAtUnix = now.Unix()
							cur.Rev++
							return cur, true, nil
						})
						if fErr != nil || fenced == nil {
							return
						}
						if didFence {
							c.enqueueGangFanOut(fenced)
						}
						rec = fenced
					}
					allGone, pErr := c.areGangMemberPodsAbsentOrTerminalLive(ctx, rec)
					if pErr != nil {
						c.log.Info("Deferred deleted opening gang tombstone; member pod liveness check failed", "gang", rec.ID, "error", pErr.Error())
						return
					}
					if !allGone {
						return
					}
					type memberPodRef struct{ name, uid string }
					checked := make(map[int]memberPodRef, rec.Size)
					for i := 0; i < rec.Size; i++ {
						if m := rec.Members[i]; m != nil {
							checked[i] = memberPodRef{name: strings.TrimSpace(m.PodName), uid: strings.TrimSpace(m.PodUID)}
						}
					}
					defaultBucket := ""
					if gcs := c.currentGCSClient(); gcs != nil {
						defaultBucket = gcs.Bucket
					}
					updated, _, mErr := c.mutateGangRecord(ctx, types.UID(rec.ID), func(cur *gang.Record) (*gang.Record, bool, error) {
						if cur == nil || cur.Gen != rec.Gen || !cur.ClaimOpening || cur.ManifestTombstone {
							return cur, false, nil
						}
						for i := 0; i < cur.Size; i++ {
							var got memberPodRef
							if m := cur.Members[i]; m != nil {
								got = memberPodRef{name: strings.TrimSpace(m.PodName), uid: strings.TrimSpace(m.PodUID)}
							}
							if got != checked[i] {
								return cur, false, nil
							}
						}
						cur.ManifestWritten = true
						if cur.ManifestGen == 0 {
							cur.ManifestGen = cur.Gen
						}
						populateManifestSelectionDigest(cur, defaultBucket)
						cur.ManifestTombstone = true
						cur.ManifestDirty = false
						cur.OpenFencePending = false
						cur.UpdatedAtUnix = now.Unix()
						cur.Rev++
						return cur, true, nil
					})
					if mErr == nil && updated != nil && updated.ManifestTombstone {
						c.dispatchGangManifestSync(updated)
					}
					return
				}
			} else if rec.Phase == gang.PhaseResuming && rec.OpenFencePending && !hasCurrentGenGangClaim(rec) && !rec.ManifestTombstone &&
				!isManifestTombstoneRetentionExpired(rec, now, suspendedRetention) {
				snap := rec.Clone()
				c.dispatchGangStorageOp("openfence:"+snap.ID, func(opCtx context.Context) {
					if err := c.reconcileDeletedSourceOpenFence(opCtx, snap); err != nil {
						c.log.Info("Deferred deleted source gang opening-fence check", "gang", snap.ID, "error", err.Error())
					}
				})
				return
			}
		}
		if !shouldRetainDeletedCrossClusterGang(rec, now, suspendedRetention) {
			// Deleting the local ConfigMap record must never delete the cross-cluster bucket manifest.
			var (
				deletedCrossCluster bool
				deletedOpening      bool
				deletedWKey         *gangWKeyReservation
			)
			_, deleted, dErr := c.mutateGangRecord(ctx, types.UID(rec.ID), func(cur *gang.Record) (*gang.Record, bool, error) {
				deletedCrossCluster = false
				deletedOpening = false
				deletedWKey = nil
				if cur == nil || shouldRetainDeletedCrossClusterGang(cur, now, suspendedRetention) {
					return cur, false, nil
				}
				deletedCrossCluster = cur.CrossCluster
				deletedOpening = cur.ClaimOpening && cur.ManifestTombstone
				deletedWKey = gangWKeyReservationFromRecord(cur)
				return nil, true, nil
			})
			if dErr == nil && deleted {
				if deletedOpening {
					c.log.Info("WARNING: Deleting missing-root opening gang record after manifest tombstone retry exceeded retention",
						"gang", rec.ID, "wkey", rec.WKey, "gen", rec.Gen)
				}
				if deletedCrossCluster {
					c.invalidateGangPinCache()
				}
				if deletedWKey != nil {
					if rErr := c.deleteExplicitGangWKeyReservation(ctx, deletedWKey.NS, deletedWKey.WKey, deletedWKey.ID, deletedWKey.RootUID); rErr != nil {
						c.log.Info("Deferred explicit gang workload-key reservation cleanup", "gang", deletedWKey.ID, "wkey", deletedWKey.WKey, "error", rErr.Error())
					}
				}
			}
			return
		}
	}
	if rootCompleted {
		hasWKey := strings.TrimSpace(rec.WKey) != ""
		if rec.CrossCluster && hasWKey && ((rec.ManifestWritten && !rec.ManifestTombstone) || rec.ManifestDirty || (rec.ManifestTombstone && rec.UpdatedAtUnix <= 0)) {
			updated, _, mErr := c.mutateGangRecord(ctx, types.UID(rec.ID), func(cur *gang.Record) (*gang.Record, bool, error) {
				if cur == nil || !cur.CrossCluster || strings.TrimSpace(cur.WKey) == "" {
					return cur, false, nil
				}
				needsTomb := cur.ManifestWritten && !cur.ManifestTombstone
				needsStamp := cur.ManifestTombstone && cur.UpdatedAtUnix <= 0
				if !needsTomb && !cur.ManifestDirty && !needsStamp {
					return cur, false, nil
				}
				if cur.ManifestWritten {
					cur.ManifestTombstone = true
					if cur.ManifestGen == 0 {
						cur.ManifestGen = cur.Gen
					}
				}
				cur.ManifestDirty = false
				if needsTomb || !cur.ManifestTombstone || cur.UpdatedAtUnix <= 0 {
					cur.UpdatedAtUnix = now.Unix()
				}
				return cur, true, nil
			})
			if mErr != nil {
				c.log.Info("Gang tick failed to mark completed gang manifest for tombstone", "gang", rec.ID, "error", mErr.Error())
				return
			}
			if updated == nil {
				return
			}
			rec = updated
			hasWKey = strings.TrimSpace(rec.WKey) != ""
		}
		if rec.CrossCluster && rec.ManifestTombstone && hasWKey && !isManifestTombstoneRetentionExpired(rec, now, suspendedRetention) {
			c.dispatchGangManifestSync(rec)
			return
		}
		if canDel, _ := canDeleteCompletedGangRecord(rec, now, suspendedRetention); canDel {
			var (
				deletedCrossCluster bool
				deletedExpired      bool
				deletedWKey         *gangWKeyReservation
			)
			_, deleted, dErr := c.mutateGangRecord(ctx, types.UID(rec.ID), func(cur *gang.Record) (*gang.Record, bool, error) {
				deletedCrossCluster = false
				deletedExpired = false
				deletedWKey = nil
				ok, expired := canDeleteCompletedGangRecord(cur, now, suspendedRetention)
				if !ok {
					return cur, false, nil
				}
				deletedCrossCluster = cur.CrossCluster
				deletedExpired = expired
				deletedWKey = gangWKeyReservationFromRecord(cur)
				return nil, true, nil
			})
			if dErr == nil && deleted {
				if deletedExpired {
					effRetention := suspendedRetention
					if effRetention <= 0 {
						effRetention = gang.DefaultSuspendedRetention
					}
					c.log.Info("WARNING: Deleting completed gang record after manifest tombstone retry exceeded retention before flush",
						"gang", rec.ID, "wkey", rec.WKey, "retention", effRetention.String())
				}
				if deletedCrossCluster {
					c.invalidateGangPinCache()
				}
				if deletedWKey != nil {
					if rErr := c.deleteExplicitGangWKeyReservation(ctx, deletedWKey.NS, deletedWKey.WKey, deletedWKey.ID, deletedWKey.RootUID); rErr != nil {
						c.log.Info("Deferred explicit gang workload-key reservation cleanup", "gang", deletedWKey.ID, "wkey", deletedWKey.WKey, "error", rErr.Error())
					}
				}
			}
		}
		return
	}
	if rootFailed {
		if hasReleasablePreOpenClaim(rec) && !(rec.ClaimReleasePending && isManifestTombstoneRetentionExpired(rec, now, suspendedRetention)) {
			c.dispatchGangClaimRelease(rec, "root-failed")
			return
		}
		if rec.CrossCluster && strings.TrimSpace(rec.WKey) != "" &&
			(rec.ManifestDirty || rec.ManifestTombstone || rec.ClaimReleasePending) && rec.UpdatedAtUnix <= 0 {
			updated, _, mErr := c.mutateGangRecord(ctx, types.UID(rec.ID), func(cur *gang.Record) (*gang.Record, bool, error) {
				if cur == nil || cur.UpdatedAtUnix > 0 || !cur.CrossCluster || strings.TrimSpace(cur.WKey) == "" ||
					(!cur.ManifestDirty && !cur.ManifestTombstone && !cur.ClaimReleasePending) {
					return cur, false, nil
				}
				cur.UpdatedAtUnix = now.Unix()
				return cur, true, nil
			})
			if mErr == nil && updated != nil {
				rec = updated
			}
		}
		if canDel, _ := canDeleteFailedGangRecord(rec, now, suspendedRetention); canDel {
			// Failed roots never mint a new tombstone or cancel an in-flight ManifestDirty cut;
			// deleting the local record preserves any unclaimed cross-cluster bucket manifest.
			var (
				deletedCrossCluster bool
				deletedExpired      bool
				deletedWKey         *gangWKeyReservation
			)
			_, deleted, dErr := c.mutateGangRecord(ctx, types.UID(rec.ID), func(cur *gang.Record) (*gang.Record, bool, error) {
				deletedCrossCluster = false
				deletedExpired = false
				deletedWKey = nil
				ok, expired := canDeleteFailedGangRecord(cur, now, suspendedRetention)
				if !ok {
					return cur, false, nil
				}
				deletedCrossCluster = cur.CrossCluster
				deletedExpired = expired
				deletedWKey = gangWKeyReservationFromRecord(cur)
				return nil, true, nil
			})
			if dErr == nil && deleted {
				if deletedExpired {
					effRetention := suspendedRetention
					if effRetention <= 0 {
						effRetention = gang.DefaultSuspendedRetention
					}
					c.log.Info("WARNING: Deleting failed gang record after pending manifest retry exceeded retention before flush",
						"gang", rec.ID, "wkey", rec.WKey, "retention", effRetention.String())
				}
				if deletedCrossCluster {
					c.invalidateGangPinCache()
				}
				if deletedWKey != nil {
					if rErr := c.deleteExplicitGangWKeyReservation(ctx, deletedWKey.NS, deletedWKey.WKey, deletedWKey.ID, deletedWKey.RootUID); rErr != nil {
						c.log.Info("Deferred explicit gang workload-key reservation cleanup", "gang", deletedWKey.ID, "wkey", deletedWKey.WKey, "error", rErr.Error())
					}
				}
			}
			return
		}
	}

	if hasReleasablePreOpenClaim(rec) {
		if rec.ClaimReleasePending {
			c.dispatchGangClaimRelease(rec, "retry-pending")
			if c.isDirectiveRepairDue(rec, now) && c.hasStaleCachedRunningDirective(rec) {
				c.enqueueStaleCachedGangFanOut(rec)
			}
			return
		} else if rsErr == nil && (rootState.Deleted || rootState.Suspended || rootState.Evicted) {
			reason := "root-suspended"
			if rootState.Deleted {
				reason = "root-deleted"
			} else if rootState.Evicted {
				reason = "root-evicted"
			}
			c.dispatchGangClaimRelease(rec, reason)
			return
		}
	}

	var commits []discoveredGangCommit
	if !(rootMissing && rec.ManifestTombstone) {
		commits = c.reconcileCommittedSnapshots(ctx, rec)
	}
	deadRestoredGen := rec.Gen
	observedRev := rec.Rev
	observedBindDeadline := rec.BindDeadlineUnix
	observedHoldDeadline := rec.HoldDeadlineUnix
	deadRestored := c.findDeadSuspendedRestoredMembers(ctx, rec, -1)
	triggerRestoreGo := !rootMissing && c.shouldTriggerOrderedRestoreGo(rec, now)
	var unboundVictims []unboundVictimObs
	if rec.Phase == gang.PhaseHoldM1 && rec.BindDeadlineUnix > 0 && now.Unix() >= rec.BindDeadlineUnix {
		unboundVictims = c.unboundHoldM1Victims(rec)
	}
	lateForceIdx, lateForceReason, hasLateForce := c.findLateForcedFullGangVictim(rec)
	needsMutate := isGangDeadlineDue(rec, now) || len(unboundVictims) > 0 || hasLateForce || (rsErr == nil && rootStateWouldTransition(rec, rootState)) || len(commits) > 0 || len(deadRestored) > 0 || triggerRestoreGo
	var (
		changed             bool
		formingTimedOut     bool
		formingReason       string
		assemblyWarned      bool
		assemblyTimedOut    bool
		assemblyReason      string
		needsClaimRelease   bool
		openFenceDelayed    bool
		openFenceReason     string
		upgradeMetricReason string
		adopted             []discoveredGangCommit
		reclaimed           []deadSuspendedMember
	)
	if needsMutate {
		defaultBucket := ""
		if gcs := c.currentGCSClient(); gcs != nil {
			defaultBucket = gcs.Bucket
		}
		updated, didMutate, mErr := c.mutateGangRecord(ctx, types.UID(rec.ID), func(cur *gang.Record) (*gang.Record, bool, error) {
			formingTimedOut = false
			formingReason = ""
			assemblyWarned = false
			assemblyTimedOut = false
			assemblyReason = ""
			needsClaimRelease = false
			openFenceDelayed = false
			openFenceReason = ""
			upgradeMetricReason = ""
			adopted = adopted[:0]
			reclaimed = reclaimed[:0]
			if cur == nil {
				return nil, false, nil
			}
			populateManifestSelectionDigest(cur, defaultBucket)
			holdUnbound := len(unboundVictims) > 0 &&
				cur.Gen == deadRestoredGen &&
				cur.Phase == gang.PhaseHoldM1 &&
				cur.BindDeadlineUnix == observedBindDeadline &&
				cur.HoldDeadlineUnix == observedHoldDeadline &&
				c.anyUnboundVictimStillUnbound(cur, unboundVictims)
			didChange, tRes := gang.Advance(cur, gang.Event{
				Kind:                   gang.EventTick,
				SuspendedRetention:     suspendedRetention,
				HoldReplacementUnbound: holdUnbound,
			}, now)
			if tRes.FormingTimedOut {
				formingTimedOut = true
				formingReason = tRes.Reason
			}
			if tRes.AssemblyWarned {
				assemblyWarned = true
				assemblyReason = tRes.Reason
			}
			if tRes.AssemblyTimedOut {
				assemblyTimedOut = true
				assemblyReason = tRes.Reason
			}
			if tRes.NeedsClaimRelease {
				needsClaimRelease = true
			}
			if tRes.OpenFenceDelayed {
				openFenceDelayed = true
				openFenceReason = tRes.Reason
			}
			if rsErr == nil {
				prevMode := cur.CutMode
				if rc, _ := gang.Advance(cur, gang.Event{Kind: gang.EventRootState, Root: rootState, SuspendedRetention: suspendedRetention}, now); rc {
					didChange = true
					if prevMode != gang.ModeFullGang && cur.CutMode == gang.ModeFullGang {
						switch {
						case rootState.Deleted:
							upgradeMetricReason = gang.CutReasonRootDeleted
						case rootState.Evicted:
							upgradeMetricReason = gang.CutReasonKueueEviction
						default:
							upgradeMetricReason = gang.CutReasonRootSuspended
						}
					}
				}
			}
			if hasLateForce && cur.Gen == deadRestoredGen && cur.CutMode != gang.ModeFullGang &&
				(cur.Phase == gang.PhaseQuiescing || cur.Phase == gang.PhaseCutting || cur.Phase == gang.PhaseHoldM1) {
				if fc, _ := gang.Advance(cur, gang.Event{
					Kind:               gang.EventCutRequest,
					Index:              lateForceIdx,
					Gen:                cur.Gen,
					ForceFullGang:      true,
					Reason:             lateForceReason,
					SuspendedRetention: suspendedRetention,
				}, now); fc {
					didChange = true
					if cur.CutMode == gang.ModeFullGang {
						upgradeMetricReason = lateForceReason
					}
				}
			}
			if !(rootMissing && cur.ManifestTombstone) {
				for _, cm := range commits {
					if cc, _ := applyDiscoveredGangCommit(cur, cm, suspendedRetention, now); cc {
						didChange = true
						adopted = append(adopted, cm)
					}
				}
			}
			if len(deadRestored) > 0 && cur.Phase == gang.PhaseSuspended && cur.Gen == deadRestoredGen {
				for _, dm := range deadRestored {
					if gang.ReclaimDeadSuspendedRestored(cur, dm.index, dm.podUID, "reclaimed dead restored gang member on tick") {
						didChange = true
						reclaimed = append(reclaimed, dm)
					}
				}
			}
			if triggerRestoreGo && len(reclaimed) == 0 && cur.Phase == gang.PhaseSuspended && cur.Gen == deadRestoredGen && !cur.RestoreGo && !cur.ClaimFenced {
				if rg, _ := gang.Advance(cur, gang.Event{
					Kind:   gang.EventRestoreGo,
					Gen:    deadRestoredGen,
					Rev:    observedRev,
					Reason: "ordered-controller restore escape valve after 60s",
				}, now); rg {
					didChange = true
				}
			}
			return cur, didChange, nil
		})
		if mErr == nil && didMutate {
			changed = true
		} else {
			formingTimedOut = false
			assemblyWarned = false
			assemblyTimedOut = false
			needsClaimRelease = false
			openFenceDelayed = false
		}
		if mErr == nil && updated != nil {
			rec = updated
			if didMutate {
				if upgradeMetricReason != "" {
					metrics.Default().RecordGangCut(upgradeMetricReason, gang.ModeFullGang)
				}
				for _, cm := range adopted {
					c.logGangCommitAdopted("tick", rec.ID, cm.index, cm.gen, cm.snapID)
				}
				for _, dm := range reclaimed {
					c.logGangSuspendedRestoredReclaimed("tick", rec.ID, dm.index, deadRestoredGen, dm.podUID)
				}
			}
		}
	}

	if formingTimedOut {
		c.emitGangEvent(ctx, nil, spec, gang.ReasonFormingStalled, formingReason, false)
	}
	if assemblyWarned {
		c.emitGangEvent(ctx, nil, spec, gang.ReasonAssemblyStalled,
			fmt.Sprintf("Gang %s gen %d destination assembly has waited past %s: %s", rec.ID, rec.Gen, gang.DefaultAssemblyWarnAfter, assemblyReason), false)
	}
	if assemblyTimedOut {
		c.emitGangEvent(ctx, nil, spec, gang.ReasonAssemblyTimedOut,
			fmt.Sprintf("Gang %s gen %d destination assembly exceeded %s: %s", rec.ID, rec.Gen, gang.DefaultAssemblyTimeout, assemblyReason), false)
	}
	if openFenceDelayed {
		detail := openFenceReason
		if g := c.currentGang(); g != nil {
			if lastErr := g.getGangOpenFenceError(rec.ID, rec.Gen); lastErr != "" {
				detail = fmt.Sprintf("%s (last error: %s)", openFenceReason, lastErr)
			}
		}
		c.emitGangEventRateLimited(ctx, fmt.Sprintf("openfence-delay:%s:%d", rec.ID, rec.Gen),
			gangWarningRateLimit, spec, gang.ReasonDegraded,
			fmt.Sprintf("Gang %s gen %d resume open delayed while persisting cross-cluster opening fence: %s", rec.ID, rec.Gen, detail))
	}
	if needsClaimRelease {
		c.dispatchGangClaimRelease(rec, "assembly-timeout")
	}
	if !needsClaimRelease && rec.Phase == gang.PhaseSuspended && !rec.ClaimFenced && gang.AllMembersRestored(rec) {
		if advRec, advFanOut, vErr := c.validateAndAdvanceSuspendedRoster(ctx, rec, "tick"); vErr == nil && advRec != nil {
			rec = advRec
			if advFanOut {
				changed = true
			}
		}
	}
	if rec.Phase == gang.PhaseResuming && rec.OpenFencePending && !rec.ClaimFenced && !rec.ClaimReleasePending {
		c.dispatchGangOpenFence(rec, now, "Gang tick opening fence deferred")
	}
	if !needsClaimRelease && isGangClaimRenewalDue(rec, now) {
		snap := rec.Clone()
		c.dispatchGangStorageOp("renew:"+snap.ID, func(opCtx context.Context) {
			if err := c.renewGangClaimIfDue(opCtx, snap); err != nil {
				c.log.Info("Gang claim lease renewal deferred", "gang", snap.ID, "error", err.Error())
			}
		})
	}
	if changed || (needsDirectiveRepair(rec) && c.isDirectiveRepairDue(rec, now)) {
		c.enqueueGangFanOut(rec)
	} else if c.isDirectiveRepairDue(rec, now) && c.hasStaleCachedRunningDirective(rec) {
		c.enqueueStaleCachedGangFanOut(rec)
	}
	if rec.CrossCluster && (rec.ManifestDirty || rec.ManifestTombstone) {
		c.dispatchGangManifestSync(rec)
	}
	if !rootMissing && (rec.Phase == gang.PhaseEscalating || (rec.Phase == gang.PhaseCutting && rec.CutMode == gang.ModeFullGang)) {
		c.driveGangEscalation(ctx, rec, spec, rootState)
	}
	if !rootMissing && ((rec.Phase == gang.PhaseSuspended && rec.EscalationSuspended) ||
		rec.Phase == gang.PhaseAborting || (rec.Phase == gang.PhaseForming && rec.LastAbortedGen > 0)) {
		c.driveEscalationRestoreGates(ctx, rec, spec)
	}
}

func isManifestTombstoneRetentionExpired(rec *gang.Record, now time.Time, suspendedRetention time.Duration) bool {
	if rec == nil || rec.UpdatedAtUnix <= 0 {
		return false
	}
	if suspendedRetention <= 0 {
		suspendedRetention = gang.DefaultSuspendedRetention
	}
	return now.Unix()-rec.UpdatedAtUnix >= int64(suspendedRetention/time.Second)
}

func canDeleteCompletedGangRecord(rec *gang.Record, now time.Time, suspendedRetention time.Duration) (canDelete bool, expiredTombstone bool) {
	if rec == nil {
		return false, false
	}
	if !rec.CrossCluster || strings.TrimSpace(rec.WKey) == "" {
		return true, false
	}
	if !rec.ManifestDirty && !rec.ManifestTombstone && !rec.ManifestWritten {
		return true, false
	}
	if rec.ManifestTombstone && !rec.ManifestDirty && isManifestTombstoneRetentionExpired(rec, now, suspendedRetention) {
		return true, true
	}
	return false, false
}

func canDeleteFailedGangRecord(rec *gang.Record, now time.Time, suspendedRetention time.Duration) (canDelete bool, expiredPending bool) {
	if rec == nil {
		return false, false
	}
	// Never delete mid-PhaseAborting; let DefaultAbortGrace advance it to PhaseForming first.
	switch rec.Phase {
	case gang.PhaseForming, gang.PhaseRunning, gang.PhaseSuspended:
	default:
		return false, false
	}
	if !rec.CrossCluster || strings.TrimSpace(rec.WKey) == "" {
		return true, false
	}
	if shouldRetainDeletedCrossClusterGang(rec, now, suspendedRetention) {
		return false, false
	}
	if rec.ManifestDirty || rec.ManifestTombstone || rec.ClaimReleasePending {
		if isManifestTombstoneRetentionExpired(rec, now, suspendedRetention) {
			return true, true
		}
		if rec.Phase == gang.PhaseSuspended && rec.ManifestDirty && !rec.ManifestTombstone && !rec.ClaimReleasePending &&
			rec.SuspendedDeadlineUnix > 0 && now.Unix() >= rec.SuspendedDeadlineUnix {
			return true, true
		}
		return false, false
	}
	return true, false
}

// shouldRetainDeletedCrossClusterGang keeps the local ConfigMap shard alive after a cross-cluster
// root workload (for example a MultiKueue mirror Job) is deleted mid-cut or with a pending
// manifest tombstone so in-flight cut RPCs, final committed reports, and the bucket manifest
// update or tombstone can flush before cleanup, bounded by suspendedRetention from UpdatedAtUnix
// (ManifestTombstone), AlignDeadlineUnix (Quiescing), CutDeadlineUnix (Cutting, Escalating),
// HoldDeadlineUnix (HoldM1), or SuspendedDeadlineUnix (Suspended).
func shouldRetainDeletedCrossClusterGang(rec *gang.Record, now time.Time, suspendedRetention time.Duration) bool {
	if rec == nil || !rec.CrossCluster {
		return false
	}
	if suspendedRetention <= 0 {
		suspendedRetention = gang.DefaultSuspendedRetention
	}
	nowUnix := now.Unix()
	if rec.ManifestTombstone && !isManifestTombstoneRetentionExpired(rec, now, suspendedRetention) {
		return true
	}
	if rec.ClaimReleasePending && !isManifestTombstoneRetentionExpired(rec, now, suspendedRetention) {
		return true
	}
	if hasReleasablePreOpenClaim(rec) && !(rec.ClaimReleasePending && isManifestTombstoneRetentionExpired(rec, now, suspendedRetention)) {
		return true
	}
	if rec.ClaimOpening && !rec.ManifestTombstone && strings.TrimSpace(rec.WKey) != "" {
		return true
	}
	if rec.Phase == gang.PhaseResuming && rec.OpenFencePending && !rec.ManifestTombstone &&
		strings.TrimSpace(rec.WKey) != "" && !isManifestTombstoneRetentionExpired(rec, now, suspendedRetention) {
		return true
	}
	switch rec.Phase {
	case gang.PhaseQuiescing:
		return rec.AlignDeadlineUnix == 0 || nowUnix < rec.AlignDeadlineUnix
	case gang.PhaseCutting, gang.PhaseEscalating:
		return rec.CutDeadlineUnix == 0 || nowUnix < rec.CutDeadlineUnix
	case gang.PhaseHoldM1:
		return gang.IsHoldM1Active(rec, now)
	case gang.PhaseSuspended:
		if rec.SuspendedDeadlineUnix > 0 {
			if nowUnix >= rec.SuspendedDeadlineUnix {
				return false
			}
		} else if rec.UpdatedAtUnix > 0 && nowUnix-rec.UpdatedAtUnix >= int64(suspendedRetention/time.Second) {
			return false
		}
		return rec.ManifestDirty && (rec.CutDeadlineUnix == 0 || nowUnix < rec.CutDeadlineUnix)
	default:
		return false
	}
}

func snapshotCreatedAtFresh(rawCreated string, cutStartedAtUnix int64, requireTimestamp bool) bool {
	if cutStartedAtUnix <= 0 {
		return true
	}
	raw := strings.TrimSpace(rawCreated)
	if raw == "" {
		return !requireTimestamp
	}
	if ts, err := time.Parse(time.RFC3339Nano, raw); err == nil {
		return ts.Unix() >= cutStartedAtUnix-5
	}
	if ts, err := time.Parse(time.RFC3339, raw); err == nil {
		return ts.Unix() >= cutStartedAtUnix-5
	}
	return !requireTimestamp
}

type discoveredGangCommit struct {
	index       int
	gen         uint64
	snapID      string
	bucket      string
	podUID      string
	priorSnapID string
}

func (c *Controller) logGangCommitAdopted(source, gangID string, index int, gen uint64, snapID string) {
	if c == nil {
		return
	}
	c.log.Info("Adopted committed gang member snapshot",
		"source", source,
		"gang", gangID,
		"index", index,
		"gen", gen,
		"snapshotID", snapID)
}

func isMemberEligibleForCommitAdoption(m *gang.MemberRecord) bool {
	if m == nil || !m.Victim || m.PodUID == "" {
		return false
	}
	switch m.State {
	case gang.MemberCommitted, gang.MemberStaged, gang.MemberRestored, gang.MemberMapped, gang.MemberOpen, gang.MemberFailed:
		return false
	}
	return true
}

func applyDiscoveredGangCommit(cur *gang.Record, cm discoveredGangCommit, suspendedRetention time.Duration, now time.Time) (bool, gang.TransitionResult) {
	if cur == nil || (cur.Phase != gang.PhaseCutting && cur.Phase != gang.PhaseEscalating) || cur.Gen != cm.gen {
		return false, gang.TransitionResult{}
	}
	m := cur.Members[cm.index]
	if !isMemberEligibleForCommitAdoption(m) || m.PodUID != cm.podUID || m.PriorSnapshotID != cm.priorSnapID {
		return false, gang.TransitionResult{}
	}
	return gang.Advance(cur, gang.Event{
		Kind:               gang.EventReport,
		Index:              cm.index,
		Gen:                cm.gen,
		State:              gang.MemberCommitted,
		SnapshotID:         cm.snapID,
		SnapshotBucket:     cm.bucket,
		SuspendedRetention: suspendedRetention,
		Detail:             "reconciled from Hibernaut status.lastSnapshotID",
	}, now)
}

type deadSuspendedMember struct {
	index  int
	podUID string
}

func (c *Controller) logGangSuspendedRestoredReclaimed(source, gangID string, index int, gen uint64, podUID string) {
	if c == nil {
		return
	}
	c.log.Info("Reclaimed dead restored gang member in Suspended phase",
		"source", source, "gang", gangID, "index", index, "gen", gen, "podUID", podUID)
}

func (c *Controller) findDeadSuspendedRestoredMembers(ctx context.Context, rec *gang.Record, skipIdx int) []deadSuspendedMember {
	dead, _ := c.findDeadSuspendedRestoredMembersWithErr(ctx, rec, skipIdx)
	return dead
}

func (c *Controller) findDeadSuspendedRestoredMembersWithErr(ctx context.Context, rec *gang.Record, skipIdx int) ([]deadSuspendedMember, error) {
	if rec == nil || rec.Phase != gang.PhaseSuspended {
		return nil, nil
	}
	var (
		mu       sync.Mutex
		out      []deadSuspendedMember
		firstErr error
		eg       errgroup.Group
	)
	eg.SetLimit(gangRosterValidationConcurrency)
	for i := 0; i < rec.Size; i++ {
		if i == skipIdx {
			continue
		}
		m := rec.Members[i]
		if m == nil || (m.State != gang.MemberRestored && m.State != gang.MemberStaged) ||
			m.PodUID == "" || strings.TrimSpace(m.PodName) == "" ||
			m.SnapshotGen != rec.Gen || strings.TrimSpace(m.SnapshotID) == "" {
			continue
		}
		idx := i
		ns := cmp.Or(m.Namespace, rec.Namespace)
		podName := m.PodName
		podUID := m.PodUID
		eg.Go(func() error {
			st, _, err := c.isRecordedGangMemberDeadCacheFirst(ctx, ns, podName, podUID)
			if err != nil {
				mu.Lock()
				if firstErr == nil {
					firstErr = err
				}
				mu.Unlock()
				return nil
			}
			if st == gangSlotDead {
				mu.Lock()
				out = append(out, deadSuspendedMember{index: idx, podUID: podUID})
				mu.Unlock()
			}
			return nil
		})
	}
	_ = eg.Wait()
	sort.Slice(out, func(i, j int) bool { return out[i].index < out[j].index })
	return out, firstErr
}

// validateAndAdvanceSuspendedRoster performs one bounded (16x) cache-first roster validation
// after all members report restored in PhaseSuspended, reclaiming any verified-dead members or
// advancing to PhaseResuming (map) fenced strictly to (rec.Gen, rec.Rev).
func (c *Controller) validateAndAdvanceSuspendedRoster(ctx context.Context, rec *gang.Record, source string) (*gang.Record, bool, error) {
	if rec == nil || rec.Phase != gang.PhaseSuspended || rec.ClaimFenced || !gang.AllMembersRestored(rec) {
		return rec, false, nil
	}
	dead, probeErr := c.findDeadSuspendedRestoredMembersWithErr(ctx, rec, -1)
	if len(dead) > 0 {
		var reclaimed []deadSuspendedMember
		updated, didMutate, mErr := c.mutateGangRecord(ctx, types.UID(rec.ID), func(cur *gang.Record) (*gang.Record, bool, error) {
			reclaimed = reclaimed[:0]
			if cur == nil || cur.Phase != gang.PhaseSuspended || cur.Gen != rec.Gen {
				return cur, false, nil
			}
			for _, dm := range dead {
				if gang.ReclaimDeadSuspendedRestored(cur, dm.index, dm.podUID, "reclaimed dead restored gang member before resume") {
					reclaimed = append(reclaimed, dm)
				}
			}
			if len(reclaimed) > 0 {
				cur.UpdatedAtUnix = c.now().Unix()
			}
			return cur, len(reclaimed) > 0, nil
		})
		if mErr != nil {
			return rec, false, mErr
		}
		if didMutate && updated != nil {
			for _, dm := range reclaimed {
				c.logGangSuspendedRestoredReclaimed(source, updated.ID, dm.index, rec.Gen, dm.podUID)
			}
		}
		if updated != nil {
			return updated, false, nil
		}
		return rec, false, nil
	}
	if probeErr != nil {
		return rec, false, probeErr
	}
	var fanOut bool
	retention := c.effectiveGangUnclaimedTTL()
	updated, didMutate, mErr := c.mutateGangRecord(ctx, types.UID(rec.ID), func(cur *gang.Record) (*gang.Record, bool, error) {
		fanOut = false
		if cur == nil {
			return nil, false, nil
		}
		didChange, res := gang.Advance(cur, gang.Event{
			Kind:               gang.EventConfirmRoster,
			Gen:                rec.Gen,
			Rev:                rec.Rev,
			SuspendedRetention: retention,
		}, c.now())
		fanOut = res.NeedsFanOut
		return cur, didChange, nil
	})
	if mErr != nil {
		return rec, false, mErr
	}
	if updated == nil {
		return rec, false, nil
	}
	return updated, didMutate && fanOut, nil
}

type unboundVictimObs struct {
	index       int
	state       gang.MemberState
	podUID      string
	snapshotGen uint64
	snapshotID  string
}

func (c *Controller) boundHoldM1VictimSet(rec *gang.Record) (map[int]bool, bool) {
	if c == nil || rec == nil || rec.Phase != gang.PhaseHoldM1 || rec.Size <= 0 || !c.listersReady() {
		return nil, false
	}
	c.informersMu.RLock()
	lister := c.podLister
	synced := c.podInformerSynced
	c.informersMu.RUnlock()
	if lister == nil || synced == nil || !synced() {
		return nil, false
	}
	pods, err := lister.Pods(rec.Namespace).List(labels.Everything())
	if err != nil {
		return nil, false
	}
	bound := make(map[int]bool, rec.Size)
	for _, p := range pods {
		if p == nil || p.DeletionTimestamp != nil || p.Status.Phase == corev1.PodFailed || p.Status.Phase == corev1.PodSucceeded {
			continue
		}
		if isPodDisowned(p) || strings.EqualFold(strings.TrimSpace(p.Annotations[workload.AnnotationDisownedOnPreemption]), "true") {
			continue
		}
		if p.Annotations == nil || p.Annotations[gang.AnnGangID] != rec.ID || strings.TrimSpace(p.Spec.NodeName) == "" {
			continue
		}
		idx, err := strconv.Atoi(strings.TrimSpace(p.Annotations[gang.AnnGangIndex]))
		if err != nil || idx < 0 || idx >= rec.Size {
			continue
		}
		m := rec.Members[idx]
		if m == nil || !m.Victim {
			continue
		}
		isRestoringState := m.State == gang.MemberStaged || m.State == gang.MemberRestored ||
			m.State == gang.MemberMapped || m.State == gang.MemberOpen
		if !isRestoringState && m.PodUID != "" && string(p.UID) == m.PodUID {
			// Ignore the original committed victim Pod before its replacement is created.
			continue
		}
		bound[idx] = true
	}
	return bound, true
}

func (c *Controller) unboundHoldM1Victims(rec *gang.Record) []unboundVictimObs {
	bound, ok := c.boundHoldM1VictimSet(rec)
	if !ok {
		return nil
	}
	var out []unboundVictimObs
	for i := 0; i < rec.Size; i++ {
		m := rec.Members[i]
		if m != nil && m.Victim && !bound[i] {
			out = append(out, unboundVictimObs{
				index:       i,
				state:       m.State,
				podUID:      m.PodUID,
				snapshotGen: m.SnapshotGen,
				snapshotID:  m.SnapshotID,
			})
		}
	}
	return out
}

// anyUnboundVictimStillUnbound reports whether at least one previously observed
// unbound victim remains a victim with unchanged (State, PodUID, SnapshotGen, SnapshotID)
// in cur and still lacks a bound replacement in the fresh synced Pod cache.
func (c *Controller) anyUnboundVictimStillUnbound(cur *gang.Record, obs []unboundVictimObs) bool {
	if cur == nil || len(obs) == 0 {
		return false
	}
	var bound map[int]bool
	checkedCache := false
	for _, o := range obs {
		m := cur.Members[o.index]
		if m == nil || !m.Victim || m.State != o.state || m.PodUID != o.podUID ||
			m.SnapshotGen != o.snapshotGen || m.SnapshotID != o.snapshotID {
			continue
		}
		if !checkedCache {
			var ok bool
			bound, ok = c.boundHoldM1VictimSet(cur)
			if !ok {
				return false
			}
			checkedCache = true
		}
		if !bound[o.index] {
			return true
		}
	}
	return false
}

// findLateForcedFullGangVictim checks cached victim Pods during an active survivor-hold cut
// for a late-arriving disruption condition (such as PreemptionByScheduler or EvictionByEvictionAPI)
// that must upgrade the cut to full-gang mode without issuing live API calls.
func (c *Controller) findLateForcedFullGangVictim(rec *gang.Record) (int, string, bool) {
	if c == nil || rec == nil || rec.CutMode == gang.ModeFullGang {
		return -1, "", false
	}
	switch rec.Phase {
	case gang.PhaseQuiescing, gang.PhaseCutting, gang.PhaseHoldM1:
	default:
		return -1, "", false
	}
	for i := 0; i < rec.Size; i++ {
		m := rec.Members[i]
		if m == nil || !m.Victim || m.PodName == "" || m.PodUID == "" {
			continue
		}
		ns := m.Namespace
		if ns == "" {
			ns = rec.Namespace
		}
		cached, synced := c.getCachedGangPodReadOnly(ns, m.PodName)
		if !synced || cached == nil || string(cached.UID) != m.PodUID {
			continue
		}
		recordedSourceLoss := m.State == gang.MemberCommitted &&
			m.SnapshotGen == rec.Gen &&
			m.SnapshotID != "" &&
			(m.NodeName == "" || strings.TrimSpace(cached.Spec.NodeName) == m.NodeName) &&
			strings.TrimSpace(cached.Annotations[annRestoreFrom]) != m.SnapshotID
		if reason := podForcedFullGangReasonForRecordedLoss(cached, recordedSourceLoss); reason != "" {
			return i, reason, true
		}
	}
	return -1, "", false
}

// shouldTriggerOrderedRestoreGo implements the ordered-controller staged-restore escape valve:
// when at least one member has no Pod object yet (in the synced Pod lister) and every existing
// member Pod has been staged for at least 60s, release restoreGo to avoid deadlocking ordered
// controllers that wait for earlier ordinals to become Ready before creating later Pods.
func (c *Controller) shouldTriggerOrderedRestoreGo(rec *gang.Record, now time.Time) bool {
	if c == nil || rec == nil || rec.Phase != gang.PhaseSuspended || rec.RestoreGo || rec.ClaimFenced || rec.Size <= 0 {
		return false
	}
	if !c.listersReady() {
		return false
	}
	c.informersMu.RLock()
	lister := c.podLister
	synced := c.podInformerSynced
	c.informersMu.RUnlock()
	if lister == nil || synced == nil || !synced() {
		return false
	}
	pods, err := lister.Pods(rec.Namespace).List(labels.Everything())
	if err != nil {
		return false
	}
	existingUIDs := make(map[int][]string, rec.Size)
	for _, p := range pods {
		if p == nil || p.DeletionTimestamp != nil || p.Status.Phase == corev1.PodFailed || p.Status.Phase == corev1.PodSucceeded {
			continue
		}
		if isPodDisowned(p) || strings.EqualFold(strings.TrimSpace(p.Annotations[workload.AnnotationDisownedOnPreemption]), "true") {
			continue
		}
		if p.Annotations == nil || p.Annotations[gang.AnnGangID] != rec.ID {
			continue
		}
		idx, err := strconv.Atoi(strings.TrimSpace(p.Annotations[gang.AnnGangIndex]))
		if err != nil || idx < 0 || idx >= rec.Size {
			continue
		}
		m := rec.Members[idx]
		isRestoringState := m != nil && (m.State == gang.MemberStaged || m.State == gang.MemberRestored ||
			m.State == gang.MemberMapped || m.State == gang.MemberOpen)
		if !isRestoringState && m != nil && m.PodUID != "" && string(p.UID) == m.PodUID {
			// Ignore the original committed victim Pod before its replacement is created.
			continue
		}
		existingUIDs[idx] = append(existingUIDs[idx], string(p.UID))
	}
	if len(existingUIDs) == 0 {
		return false
	}
	escapeSec := int64(gang.DefaultOrderedRestoreEscapeTimeout / time.Second)
	nowUnix := now.Unix()
	anyMissing := false
	for i := 0; i < rec.Size; i++ {
		uids := existingUIDs[i]
		if len(uids) == 0 {
			anyMissing = true
			continue
		}
		m := rec.Members[i]
		if m == nil || m.PodUID == "" {
			return false
		}
		for _, uid := range uids {
			if uid != m.PodUID {
				return false
			}
		}
		switch m.State {
		case gang.MemberStaged:
			if m.StagedAtUnix <= 0 || nowUnix-m.StagedAtUnix < escapeSec {
				return false
			}
		case gang.MemberRestored, gang.MemberMapped, gang.MemberOpen:
			if m.StagedAtUnix > 0 && nowUnix-m.StagedAtUnix < escapeSec {
				return false
			}
		default:
			return false
		}
	}
	return anyMissing
}

func (c *Controller) reconcileCommittedSnapshots(ctx context.Context, rec *gang.Record) []discoveredGangCommit {
	if rec == nil || (rec.Phase != gang.PhaseCutting && rec.Phase != gang.PhaseEscalating) {
		return nil
	}
	var (
		mu  sync.Mutex
		out []discoveredGangCommit
		eg  errgroup.Group
	)
	eg.SetLimit(gangTickConcurrency)
	for i := 0; i < rec.Size; i++ {
		if !isMemberEligibleForCommitAdoption(rec.Members[i]) {
			continue
		}
		idx := i
		eg.Go(func() error {
			if cm, ok, _ := c.reconcileCommittedSnapshotForMember(ctx, rec, idx, "tick"); ok {
				mu.Lock()
				out = append(out, cm)
				mu.Unlock()
			}
			return nil
		})
	}
	_ = eg.Wait()
	sort.Slice(out, func(i, j int) bool { return out[i].index < out[j].index })
	return out
}

func (c *Controller) reconcileCommittedSnapshotForMember(ctx context.Context, rec *gang.Record, i int, source string) (discoveredGangCommit, bool, error) {
	if rec == nil || (rec.Phase != gang.PhaseCutting && rec.Phase != gang.PhaseEscalating) || i < 0 || i >= rec.Size {
		return discoveredGangCommit{}, false, nil
	}
	dynClient := c.gangDynamicClient()
	if dynClient == nil {
		return discoveredGangCommit{}, false, nil
	}
	m := rec.Members[i]
	if !isMemberEligibleForCommitAdoption(m) {
		return discoveredGangCommit{}, false, nil
	}
	src := cmp.Or(strings.TrimSpace(source), "reconcile")
	ns := cmp.Or(strings.TrimSpace(m.Namespace), rec.Namespace)
	migName := strings.TrimSpace(m.HibernautName)
	if migName == "" {
		migName = workload.ReplicaMigrationName(rec.RootKind, rec.RootName, "", 0, i)
	}
	sm, err := dynClient.Resource(hibernautGVR).Namespace(ns).Get(ctx, migName, metav1.GetOptions{})
	if err != nil {
		if apierrors.IsNotFound(err) {
			if rec.CrossCluster && strings.TrimSpace(m.LogicalKey) != "" && isValidNamespaceLogicalKey(ns, m.LogicalKey) {
				if gcs := c.currentGCSClient(); gcs != nil {
					ws, wErr := gcs.LoadWorkloadState(ctx, m.LogicalKey)
					if wErr != nil {
						c.log.Info("Failed to load WorkloadState for commit reconciliation", "source", src, "gang", rec.ID, "member", i, "error", wErr.Error())
						return discoveredGangCommit{}, false, wErr
					}
					if ws == nil {
						return discoveredGangCommit{}, false, nil
					}
					wsPhase := strings.TrimSpace(ws.Phase)
					wsSnap := strings.TrimSpace(ws.LastSnapshotID)
					if (wsPhase != "Migrating" && wsPhase != "Suspended") || wsSnap == "" || wsSnap == m.PriorSnapshotID {
						return discoveredGangCommit{}, false, nil
					}
					if !snapshotCreatedAtFresh(ws.LastSnapshotCreatedAt, rec.CutStartedAtUnix, true) {
						return discoveredGangCommit{}, false, nil
					}
					return discoveredGangCommit{
						index:       i,
						gen:         rec.Gen,
						snapID:      wsSnap,
						bucket:      strings.TrimSpace(ws.SnapshotBucket),
						podUID:      m.PodUID,
						priorSnapID: m.PriorSnapshotID,
					}, true, nil
				}
			}
			return discoveredGangCommit{}, false, nil
		}
		c.log.Info("Failed to read member Hibernaut for commit reconciliation", "source", src, "gang", rec.ID, "member", i, "error", err.Error())
		return discoveredGangCommit{}, false, err
	}
	inProg, _, _ := unstructured.NestedString(sm.Object, "status", "inProgressSnapshotID")
	if strings.TrimSpace(inProg) != "" {
		return discoveredGangCommit{}, false, nil
	}
	phase, _, _ := unstructured.NestedString(sm.Object, "status", "phase")
	if phase != "Migrating" && phase != "Suspended" && phase != "Restoring" && phase != "Resumed" {
		return discoveredGangCommit{}, false, nil
	}
	lastID, _, _ := unstructured.NestedString(sm.Object, "status", "lastSnapshotID")
	lastID = strings.TrimSpace(lastID)
	if lastID == "" || lastID == m.PriorSnapshotID {
		return discoveredGangCommit{}, false, nil
	}
	if rawCreated, _, _ := unstructured.NestedString(sm.Object, "status", "lastSnapshotCreatedAt"); !snapshotCreatedAtFresh(rawCreated, rec.CutStartedAtUnix, false) {
		return discoveredGangCommit{}, false, nil
	}
	bkt, _, _ := unstructured.NestedString(sm.Object, "status", "snapshotBucket")
	return discoveredGangCommit{
		index:       i,
		gen:         rec.Gen,
		snapID:      lastID,
		bucket:      strings.TrimSpace(bkt),
		podUID:      m.PodUID,
		priorSnapID: m.PriorSnapshotID,
	}, true, nil
}

func canRetryHoldM1Resume(rec *gang.Record) bool {
	if rec == nil || rec.Phase != gang.PhaseHoldM1 || rec.ResumeRetries <= 0 {
		return false
	}
	anyVictim := false
	for i := 0; i < rec.Size; i++ {
		m := rec.Members[i]
		if m == nil || m.State == gang.MemberFailed {
			return false
		}
		if m.Victim {
			anyVictim = true
			if m.State != gang.MemberRestored && m.State != gang.MemberMapped && m.State != gang.MemberOpen {
				return false
			}
		} else if m.State == gang.MemberPending || m.State == gang.MemberReady || m.State == gang.MemberHeld {
			return false
		}
	}
	return anyVictim
}

func isGangStandbyDeadlineOverdue(rec *gang.Record, now time.Time) bool {
	if rec == nil {
		return false
	}
	nowUnix := now.Unix()
	grace := int64(gangStandbyOverdueGrace / time.Second)
	switch rec.Phase {
	case gang.PhaseQuiescing:
		return rec.AlignDeadlineUnix > 0 && nowUnix-rec.AlignDeadlineUnix >= grace
	case gang.PhaseCutting, gang.PhaseEscalating:
		return rec.CutDeadlineUnix > 0 && nowUnix-rec.CutDeadlineUnix >= grace
	case gang.PhaseHoldM1:
		return rec.HoldDeadlineUnix > 0 && nowUnix-rec.HoldDeadlineUnix >= grace
	case gang.PhaseSuspended:
		return !rec.ClaimFenced && gang.AllMembersRestored(rec) && rec.UpdatedAtUnix > 0 && nowUnix-rec.UpdatedAtUnix >= grace
	case gang.PhaseResuming:
		if rec.ClaimFenced || rec.ClaimReleasePending {
			return false
		}
		if rec.ResumeDeadlineUnix > 0 && nowUnix-rec.ResumeDeadlineUnix >= grace {
			return true
		}
		return rec.OpenFencePending && rec.UpdatedAtUnix > 0 && nowUnix-rec.UpdatedAtUnix >= grace
	case gang.PhaseAborting:
		if rec.AbortDeadlineUnix > 0 {
			return nowUnix-rec.AbortDeadlineUnix >= grace
		}
		return rec.UpdatedAtUnix > 0 && nowUnix-rec.UpdatedAtUnix >= grace
	default:
		return false
	}
}

func isGangDeadlineDue(rec *gang.Record, now time.Time) bool {
	if rec == nil {
		return false
	}
	nowUnix := now.Unix()
	if rec.DegradedUntilUnix > 0 && nowUnix >= rec.DegradedUntilUnix {
		return true
	}
	switch rec.Phase {
	case gang.PhaseForming:
		return rec.FormingDeadlineUnix > 0 && nowUnix >= rec.FormingDeadlineUnix && !rec.FormingWarned
	case gang.PhaseQuiescing:
		return rec.AlignDeadlineUnix > 0 && nowUnix >= rec.AlignDeadlineUnix
	case gang.PhaseCutting, gang.PhaseEscalating:
		return rec.CutDeadlineUnix > 0 && nowUnix >= rec.CutDeadlineUnix
	case gang.PhaseHoldM1:
		return (rec.HoldDeadlineUnix > 0 && nowUnix >= rec.HoldDeadlineUnix) || canRetryHoldM1Resume(rec)
	case gang.PhaseSuspended:
		deadline := rec.AssemblyDeadlineUnix
		if deadline <= 0 && rec.AssemblyStartedAtUnix > 0 {
			deadline = rec.AssemblyStartedAtUnix + int64(gang.DefaultAssemblyTimeout/time.Second)
		}
		if deadline > 0 && nowUnix >= deadline && !rec.AssemblyTimedOut {
			return true
		}
		return rec.AssemblyStartedAtUnix > 0 && !rec.AssemblyWarned &&
			nowUnix >= rec.AssemblyStartedAtUnix+int64(gang.DefaultAssemblyWarnAfter/time.Second)
	case gang.PhaseResuming:
		if rec.ClaimFenced || rec.ClaimReleasePending {
			return false
		}
		return rec.ResumeDeadlineUnix > 0 && nowUnix >= rec.ResumeDeadlineUnix
	case gang.PhaseAborting:
		return rec.AbortDeadlineUnix == 0 || nowUnix >= rec.AbortDeadlineUnix
	default:
		return false
	}
}

func rootStateWouldTransition(rec *gang.Record, rs gang.RootState) bool {
	if rec == nil || (!rs.Suspended && !rs.Evicted && !rs.Deleted) {
		return false
	}
	switch rec.Phase {
	case gang.PhaseHoldM1:
		return true
	case gang.PhaseQuiescing, gang.PhaseCutting:
		return rec.CutMode != gang.ModeFullGang
	default:
		return false
	}
}

// isDirectiveRepairDue delays unchanged leader-tick directive repair briefly when leader
// election is active so the leader does not collide with a peer replica's in-flight async
// fan-out immediately after that peer wins a shard CAS.
func (c *Controller) isDirectiveRepairDue(rec *gang.Record, now time.Time) bool {
	if c == nil || rec == nil || !c.leaderElectionEnabled.Load() || rec.UpdatedAtUnix <= 0 {
		return true
	}
	return now.Unix()-rec.UpdatedAtUnix >= int64(gangDirectiveRepairGrace/time.Second)
}

func needsDirectiveRepair(rec *gang.Record) bool {
	if rec.Phase == gang.PhaseForming {
		if rec.Gen <= 1 {
			return false
		}
		for _, m := range rec.Members {
			if m != nil && strings.TrimSpace(m.PodName) != "" && strings.TrimSpace(m.PodUID) == "" {
				return true
			}
		}
		return false
	}
	switch rec.Phase {
	case gang.PhaseQuiescing, gang.PhaseCutting, gang.PhaseHoldM1, gang.PhaseEscalating, gang.PhaseAborting:
		return true
	case gang.PhaseResuming:
		return !rec.ClaimFenced && !rec.ClaimReleasePending
	case gang.PhaseSuspended:
		return rec.RestoreGo && !rec.ClaimFenced
	default:
		return false
	}
}

func specFromRecord(rec *gang.Record) *gang.Spec {
	var groupIdx *int
	if rec.GroupIndex != nil {
		g := *rec.GroupIndex
		groupIdx = &g
	}
	return &gang.Spec{
		ID:              types.UID(rec.ID),
		RootUID:         types.UID(rec.RootUID),
		ChildRootName:   rec.ChildRootName,
		ChildRootUID:    types.UID(rec.ChildRootUID),
		GroupIndex:      groupIdx,
		WKey:            rec.WKey,
		ExplicitWKey:    rec.ExplicitWKey,
		Namespace:       rec.Namespace,
		RootKind:        rec.RootKind,
		RootName:        rec.RootName,
		Size:            rec.Size,
		SurvivorHold:    rec.SurvivorHold,
		AllowSilentGPU:  rec.AllowSilentGPU,
		DeferredResume:  rec.DeferredResume,
		HeadServiceName: rec.HeadServiceName,
	}
}

func (c *Controller) resolveGangRootState(ctx context.Context, spec *gang.Spec) (gang.RootState, error) {
	return c.resolveGangRootStateForRecord(ctx, spec, nil)
}

func (c *Controller) resolveGangRootStateForRecord(ctx context.Context, spec *gang.Spec, rec *gang.Record) (gang.RootState, error) {
	g := c.currentGang()
	if g == nil || !g.enabled || spec == nil {
		return gang.RootState{}, nil
	}
	res := g.registry.ByKind(spec.RootKind)
	if res == nil {
		return gang.RootState{Exists: true}, nil
	}
	rs, err := res.RootState(ctx, controllerGangReader{c: c, useGangClient: true}, spec)
	if err != nil {
		return rs, err
	}
	if rs.Exists && c.isGangRootKueueEvicted(ctx, spec, rec) {
		rs.Evicted = true
	}
	return rs, nil
}

func (c *Controller) isMultiGroupLWSSpec(spec *gang.Spec) bool {
	return c.isMultiGroupLWSSpecWithContext(context.Background(), spec)
}

func (c *Controller) isMultiGroupLWSSpecWithContext(ctx context.Context, spec *gang.Spec) bool {
	if c == nil || spec == nil || (spec.RootKind != workload.KindLWS && spec.RootKind != workload.KindLeaderWorkerSet) {
		return false
	}
	if spec.GroupIndex != nil && *spec.GroupIndex != 0 {
		return true
	}
	wantUID := spec.EffectiveRootUID()
	if lws, st := c.getCachedOptionalGVRWithState(lwsGVR, spec.Namespace, spec.RootName); st == optionalCRDStateSynced &&
		lws != nil &&
		(wantUID == "" || lws.GetUID() == wantUID) &&
		gang.LWSReplicas(lws) == 1 {
		return false
	}
	if !c.listersReady() && c.informerGen.Load() == 0 && !c.isStandby() && spec.RootName != "" {
		dynClient := c.dynClient
		if dynClient == nil {
			dynClient = c.webhookDynamicClient()
		}
		if dynClient != nil {
			if ctx == nil {
				ctx = context.Background()
			}
			getCtx, cancel := withDefaultTimeout(ctx, 2*time.Second)
			lws, err := dynClient.Resource(lwsGVR).Namespace(spec.Namespace).Get(getCtx, spec.RootName, metav1.GetOptions{})
			cancel()
			if err == nil && lws != nil && (wantUID == "" || lws.GetUID() == wantUID) && gang.LWSReplicas(lws) == 1 {
				return false
			}
		}
	}
	return true
}

func (c *Controller) gangRootMetadataReadOnly(spec *gang.Spec) (map[string]string, map[string]string) {
	return c.gangRootMetadataForRecordReadOnly(spec, nil)
}

func (c *Controller) gangRootMetadataForRecordReadOnly(spec *gang.Spec, rec *gang.Record) (map[string]string, map[string]string) {
	if spec == nil {
		return nil, nil
	}
	lbls, anns := spec.RootLabels, spec.RootAnnotations
	if c == nil {
		return lbls, anns
	}
	wantUID := spec.EffectiveRootUID()
	uidMatches := func(got types.UID) bool {
		return wantUID == "" || got == "" || got == wantUID
	}
	if len(lbls) == 0 && len(anns) == 0 {
		switch spec.RootKind {
		case workload.KindJob:
			if j := c.getCachedJobReadOnly(spec.Namespace, spec.RootName); j != nil && uidMatches(j.UID) {
				lbls, anns = j.Labels, j.Annotations
			}
		case workload.KindJobSet:
			if js := c.getCachedJobSetReadOnly(spec.Namespace, spec.RootName); js != nil && uidMatches(js.GetUID()) {
				lbls, anns = js.GetLabels(), js.GetAnnotations()
			}
		case workload.KindPyTorchJob:
			if ptj := c.getCachedPyTorchJobReadOnly(spec.Namespace, spec.RootName); ptj != nil && uidMatches(ptj.GetUID()) {
				lbls, anns = ptj.GetLabels(), ptj.GetAnnotations()
			}
		case workload.KindTrainJob:
			if tj := c.getCachedTrainJobReadOnly(spec.Namespace, spec.RootName); tj != nil && uidMatches(tj.GetUID()) {
				lbls, anns = tj.GetLabels(), tj.GetAnnotations()
			}
		case workload.KindLWS:
			if lws := c.getCachedLWSReadOnly(spec.Namespace, spec.RootName); lws != nil && uidMatches(lws.GetUID()) {
				lbls, anns = lws.GetLabels(), lws.GetAnnotations()
			}
		case workload.KindRayJob:
			if rj := c.getCachedRayJobReadOnly(spec.Namespace, spec.RootName); rj != nil && uidMatches(rj.GetUID()) {
				lbls, anns = rj.GetLabels(), rj.GetAnnotations()
			}
		case workload.KindRayCluster:
			if rc := c.getCachedRayClusterReadOnly(spec.Namespace, spec.RootName); rc != nil && uidMatches(rc.GetUID()) {
				lbls, anns = rc.GetLabels(), rc.GetAnnotations()
			}
		}
	}
	if spec.RootKind == workload.KindLWS && spec.GroupIndex != nil && strings.TrimSpace(lbls[workload.LabelKueuePodGroupName]) == "" {
		if pg := c.cachedLWSGroupPodGroupName(spec, rec); pg != "" {
			cp := make(map[string]string, len(lbls)+1)
			for k, v := range lbls {
				cp[k] = v
			}
			cp[workload.LabelKueuePodGroupName] = pg
			lbls = cp
		}
	}
	return lbls, anns
}

func (c *Controller) cachedLWSGroupPodGroupName(spec *gang.Spec, rec *gang.Record) string {
	if c == nil || spec == nil || spec.GroupIndex == nil {
		return ""
	}
	wantGroup := strconv.Itoa(*spec.GroupIndex)
	checkPod := func(p *corev1.Pod, wantUID string) string {
		if p == nil || (wantUID != "" && string(p.UID) != wantUID) {
			return ""
		}
		if strings.TrimSpace(p.Labels[workload.LabelLWSName]) != spec.RootName {
			return ""
		}
		if strings.TrimSpace(p.Labels[workload.LabelLWSGroupIndex]) != wantGroup {
			return ""
		}
		return strings.TrimSpace(p.Labels[workload.LabelKueuePodGroupName])
	}
	if rec != nil {
		for i := 0; i < rec.Size; i++ {
			m := rec.Members[i]
			if m == nil || m.PodName == "" {
				continue
			}
			ns := cmp.Or(m.Namespace, spec.Namespace)
			if p, synced := c.getCachedGangPodReadOnly(ns, m.PodName); synced {
				if pg := checkPod(p, m.PodUID); pg != "" {
					return pg
				}
			}
		}
	}
	groupName := fmt.Sprintf("%s-%d", spec.RootName, *spec.GroupIndex)
	if p := c.getCachedPodReadOnly(spec.Namespace, groupName); p != nil {
		if pg := checkPod(p, ""); pg != "" {
			return pg
		}
	}
	if sts := c.getCachedStatefulSetReadOnly(spec.Namespace, groupName); sts != nil {
		if pg := cmp.Or(strings.TrimSpace(sts.Labels[workload.LabelKueuePodGroupName]), strings.TrimSpace(sts.Spec.Template.Labels[workload.LabelKueuePodGroupName])); pg != "" {
			if strings.TrimSpace(sts.Labels[workload.LabelLWSName]) == "" || strings.TrimSpace(sts.Labels[workload.LabelLWSName]) == spec.RootName {
				return pg
			}
		}
	}
	return ""
}

func (c *Controller) gangRootDesiredMigration(spec *gang.Spec, rec *gang.Record) desiredMigration {
	return c.gangRootDesiredMigrationWithContext(context.Background(), spec, rec)
}

func (c *Controller) gangRootDesiredMigrationWithContext(ctx context.Context, spec *gang.Spec, rec *gang.Record) desiredMigration {
	rootLabels, rootAnns := c.gangRootMetadataForRecordReadOnly(spec, rec)
	return desiredMigration{
		Namespace:     spec.Namespace,
		WorkloadKind:  spec.RootKind,
		WorkloadName:  spec.RootName,
		OwnerUID:      spec.EffectiveRootUID(),
		MultiGroupLWS: c.isMultiGroupLWSSpecWithContext(ctx, spec),
		Labels:        rootLabels,
		Annotations:   rootAnns,
	}
}

func (c *Controller) isGangRootKueueEvicted(ctx context.Context, spec *gang.Spec, rec *gang.Record) bool {
	if c == nil || spec == nil {
		return false
	}
	dm := c.gangRootDesiredMigrationWithContext(ctx, spec, rec)
	if evIdx := c.readyKueueEvictionIndex(); evIdx != nil && !evIdx.hasAnyEvictedCandidate(dm) {
		return false
	}
	res := c.matchKueueWorkloads(ctx, dm)
	if res.state != kueueMatchStateMatch || len(res.matches) != 1 {
		return false
	}
	ev, _ := extractKueueWorkloadEvictionInfo(res.matches[0])
	return ev
}

// isKueueManagedRoot classifies whether a gang root is Kueue-managed strictly
// for scheduling-gate placement; it must never authorize Kueue Workload mutations.
func (c *Controller) isKueueManagedRoot(ctx context.Context, spec *gang.Spec, rec *gang.Record) bool {
	if c == nil || spec == nil {
		return false
	}
	dm := c.gangRootDesiredMigrationWithContext(ctx, spec, rec)
	if c.isStandby() {
		return hasKueueQueueOrPrebuiltLabel(dm)
	}
	if c.dynClient == nil {
		return false
	}
	switch c.matchKueueWorkloads(ctx, dm).state {
	case kueueMatchStateMatch:
		return true
	case kueueMatchStateAmbiguous, kueueMatchStateUnavailable:
		return hasKueueQueueOrPrebuiltLabel(dm)
	default:
		return false
	}
}

func podDirectiveHasCaptureForGen(pod *corev1.Pod, wantGen uint64) bool {
	if pod == nil || pod.Annotations == nil {
		return false
	}
	raw := strings.TrimSpace(pod.Annotations[gang.AnnGangDirective])
	if raw == "" {
		return false
	}
	var dir struct {
		Gen     uint64 `json:"gen"`
		Capture bool   `json:"capture"`
	}
	if err := json.Unmarshal([]byte(raw), &dir); err != nil {
		return false
	}
	return dir.Gen == wantGen && dir.Capture
}

func (c *Controller) driveGangEscalation(ctx context.Context, rec *gang.Record, spec *gang.Spec, rootState gang.RootState) {
	dm := c.gangRootDesiredMigrationWithContext(ctx, spec, rec)
	matchRes := kueueMatchResult{state: kueueMatchStateNone}
	if c.isStandby() {
		if hasKueueWorkloadMetadata(dm) {
			return
		}
	} else if c.dynClient != nil || c.readyKueueEvictionIndex() != nil || c.listersReady() {
		matchRes = c.matchKueueWorkloads(ctx, dm)
	}
	if matchRes.state == kueueMatchStateAmbiguous ||
		(matchRes.state == kueueMatchStateUnavailable && hasKueueWorkloadMetadata(dm)) {
		if c.allowRateLimitedWarning("gang-escalation-kueue-ambiguous:"+rec.ID, time.Minute) {
			c.log.Info("Deferring gang escalation because Kueue Workload match is ambiguous or unavailable",
				"gang", rec.ID, "namespace", spec.Namespace, "rootKind", spec.RootKind, "rootName", spec.RootName)
		}
		return
	}
	if matchRes.state == kueueMatchStateMatch {
		if rootState.Evicted || rootState.Suspended || rootState.Deleted {
			return
		}
		nowUnix := c.now().Unix()
		if rec.EvictedGen == rec.Gen && rec.EvictedAtUnix > 0 &&
			nowUnix-rec.EvictedAtUnix < int64(gangEscalationEvictRetryInterval/time.Second) {
			return
		}
		firstMigName := ""
		if m0 := rec.Members[0]; m0 != nil {
			firstMigName = strings.TrimSpace(m0.HibernautName)
		}
		if firstMigName == "" {
			firstMigName = workload.ReplicaMigrationName(spec.RootKind, spec.RootName, "", 0, 0)
		}
		dm.Name = firstMigName
		dm.CrossCluster = rec.CrossCluster
		if c.evictKueueWorkloadForMigrationWithBackoff(ctx, dm, fmt.Sprintf("Hibernaut gang %s escalated to full-gang checkpoint: %s", rec.ID, rec.LastReason), rec.CrossCluster) {
			evictGen := rec.Gen
			_, _, _ = c.mutateGangRecord(ctx, types.UID(rec.ID), func(cur *gang.Record) (*gang.Record, bool, error) {
				if cur == nil || cur.Gen != evictGen {
					return cur, false, nil
				}
				if cur.EvictedGen == evictGen && cur.EvictedAtUnix >= nowUnix {
					return cur, false, nil
				}
				cur.EvictedGen = evictGen
				cur.EvictedAtUnix = nowUnix
				return cur, true, nil
			})
		}
		return
	}
	kubeClient := c.gangKubeClient()
	if kubeClient == nil {
		return
	}
	for i := 0; i < rec.Size; i++ {
		m := rec.Members[i]
		if m == nil || m.PodName == "" || m.PodUID == "" {
			continue
		}
		if m.State == gang.MemberCommitted || m.State == gang.MemberStaged || m.State == gang.MemberRestored ||
			m.State == gang.MemberMapped || m.State == gang.MemberOpen || m.State == gang.MemberFailed {
			continue
		}
		ns := m.Namespace
		if ns == "" {
			ns = rec.Namespace
		}
		if cached, synced := c.getCachedGangPodReadOnly(ns, m.PodName); synced {
			if cached != nil && string(cached.UID) == m.PodUID && cached.DeletionTimestamp != nil {
				continue
			}
			if cached != nil && string(cached.UID) == m.PodUID && !podDirectiveHasCaptureForGen(cached, rec.Gen) {
				continue
			}
		}
		live, err := kubeClient.CoreV1().Pods(ns).Get(ctx, m.PodName, metav1.GetOptions{})
		if err != nil || string(live.UID) != m.PodUID || live.DeletionTimestamp != nil {
			continue
		}
		// Ensure directive with current gen and capture=true landed before deleting survivor so preStop captures cleanly.
		if !podDirectiveHasCaptureForGen(live, rec.Gen) {
			continue
		}
		uid := types.UID(m.PodUID)
		_ = kubeClient.CoreV1().Pods(ns).Delete(ctx, m.PodName, metav1.DeleteOptions{
			Preconditions: &metav1.Preconditions{UID: &uid},
		})
	}
}

// driveEscalationRestoreGates lifts hibernaut.gke.io/gang-restore in two waves for standalone
// IndexedJobs suspended by escalation: previously preempted indexes first, then remaining members
// once every preempted index is scheduled onto a node.
func (c *Controller) driveEscalationRestoreGates(ctx context.Context, rec *gang.Record, spec *gang.Spec) {
	kubeClient := c.gangKubeClient()
	if kubeClient == nil || !c.listersReady() {
		return
	}
	c.informersMu.RLock()
	lister := c.podLister
	synced := c.podInformerSynced
	c.informersMu.RUnlock()
	if lister == nil || synced == nil || !synced() {
		return
	}
	podPtrs, err := lister.Pods(spec.Namespace).List(labels.Everything())
	if err != nil {
		return
	}
	preempted := make(map[int]bool, len(rec.PreemptedIndexes))
	if rec.Phase != gang.PhaseAborting && rec.Phase != gang.PhaseForming {
		for _, idx := range rec.PreemptedIndexes {
			preempted[idx] = true
		}
	}
	byIndex := make(map[int]*corev1.Pod, rec.Size)
	for _, p := range podPtrs {
		if p == nil || p.DeletionTimestamp != nil || p.Status.Phase == corev1.PodFailed || p.Status.Phase == corev1.PodSucceeded {
			continue
		}
		if isPodDisowned(p) || strings.EqualFold(strings.TrimSpace(p.Annotations[workload.AnnotationDisownedOnPreemption]), "true") {
			continue
		}
		if p.Annotations == nil || p.Annotations[gang.AnnGangID] != rec.ID {
			continue
		}
		var idx int
		if _, err := fmt.Sscanf(p.Annotations[gang.AnnGangIndex], "%d", &idx); err != nil {
			continue
		}
		byIndex[idx] = p
	}
	allPreemptedScheduled := true
	for idx := range preempted {
		p := byIndex[idx]
		if p == nil || strings.TrimSpace(p.Spec.NodeName) == "" {
			allPreemptedScheduled = false
			break
		}
	}
	for idx, p := range byIndex {
		if len(preempted) > 0 && !preempted[idx] && !allPreemptedScheduled {
			continue
		}
		if !hasSchedulingGate(p, gang.SchedulingGateRestore) {
			continue
		}
		live, gErr := kubeClient.CoreV1().Pods(p.Namespace).Get(ctx, p.Name, metav1.GetOptions{})
		if gErr != nil {
			if !apierrors.IsNotFound(gErr) {
				c.log.Info("Failed to fetch live pod before removing gang restore scheduling gate", "pod", p.Namespace+"/"+p.Name, "error", gErr.Error())
			}
			continue
		}
		if live.UID != p.UID || !hasSchedulingGate(live, gang.SchedulingGateRestore) {
			continue
		}
		updated := live.DeepCopy()
		var kept []corev1.PodSchedulingGate
		for _, g := range updated.Spec.SchedulingGates {
			if g.Name != gang.SchedulingGateRestore {
				kept = append(kept, g)
			}
		}
		updated.Spec.SchedulingGates = kept
		if _, uErr := kubeClient.CoreV1().Pods(p.Namespace).Update(ctx, updated, metav1.UpdateOptions{}); uErr != nil && !apierrors.IsNotFound(uErr) {
			c.log.Info("Failed to remove gang restore scheduling gate", "pod", p.Namespace+"/"+p.Name, "error", uErr.Error())
		}
	}
}

func isActiveGangPhaseForLWSRetention(phase gang.Phase) bool {
	switch phase {
	case gang.PhaseQuiescing, gang.PhaseCutting, gang.PhaseEscalating, gang.PhaseHoldM1, gang.PhaseSuspended, gang.PhaseResuming:
		return true
	default:
		return false
	}
}

func (c *Controller) hasActiveGangRecordForLWS(ctx context.Context, ns string, lwsUID types.UID, groupIdx int) bool {
	if !c.multiNodeConfigured() || lwsUID == "" || groupIdx < 0 {
		return false
	}
	rec, err := c.getGangRecord(ctx, gang.LWSGroupGangID(lwsUID, groupIdx))
	if err != nil {
		return true
	}
	return rec != nil && rec.Namespace == ns && rec.RootKind == workload.KindLWS && isActiveGangPhaseForLWSRetention(rec.Phase)
}

func (c *Controller) hasActiveGangRecordForLWSLeaderSM(ctx context.Context, ns, lwsName string, lwsUID types.UID, smName string) bool {
	if !c.multiNodeConfigured() || lwsUID == "" {
		return false
	}
	records, err := c.listAllGangRecordsStrict(ctx)
	if err != nil {
		return true
	}
	for _, rec := range records {
		if rec == nil || rec.Namespace != ns || rec.RootKind != workload.KindLWS || rec.RootUID != string(lwsUID) || rec.GroupIndex == nil {
			continue
		}
		if !isActiveGangPhaseForLWSRetention(rec.Phase) {
			continue
		}
		if workload.FixedPodMigrationName(workload.KindStatefulSet, fmt.Sprintf("%s-%d", lwsName, *rec.GroupIndex)) == smName {
			return true
		}
	}
	return false
}

func hasSchedulingGate(p *corev1.Pod, name string) bool {
	if p == nil {
		return false
	}
	for _, g := range p.Spec.SchedulingGates {
		if g.Name == name {
			return true
		}
	}
	return false
}
