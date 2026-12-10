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
	"math"
	"strconv"
	"strings"
	"time"

	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime/schema"

	"github.com/gke-labs/hibernaut/pkg/workload"
)

func clampMultiKueueStockoutMaxHoldDuration(base, maxDur time.Duration) (time.Duration, bool) {
	if base <= 0 {
		base = defaultMultiKueueStockoutHoldDuration
	}
	if maxDur <= 0 {
		maxDur = defaultMultiKueueStockoutMaxHoldDuration
	}
	clamped := false
	if maxDur < base {
		maxDur = base
		clamped = true
	}
	if maxDur > maxMultiKueueStockoutHoldDuration {
		maxDur = maxMultiKueueStockoutHoldDuration
		clamped = true
	}
	return maxDur, clamped
}

func parseMultiKueueStockoutBackoffFactor(raw string) float64 {
	raw = strings.TrimSpace(raw)
	if raw == "" {
		return defaultMultiKueueStockoutBackoffFactor
	}
	v, err := strconv.ParseFloat(raw, 64)
	if err != nil || math.IsNaN(v) || math.IsInf(v, 0) || v < 1.0 {
		return 1.0
	}
	return v
}

const minStockoutHoldStreakDecayWindow = 45 * time.Minute

// computeStockoutHoldDecayWindow computes the MultiKueue stockout hold backoff streak decay
// window as max(45m, 3*stockoutEvictAfter, 2*prevHold), preventing streaks from resetting
// between MultiKueue stockout probes when stockoutEvictAfter is 10m or longer.
func computeStockoutHoldDecayWindow(stockoutEvictAfter, prevHold time.Duration) time.Duration {
	window := minStockoutHoldStreakDecayWindow
	if scaledEvict := 3 * stockoutEvictAfter; scaledEvict > window {
		window = scaledEvict
	}
	if doubledHold := 2 * prevHold; doubledHold > window {
		window = doubledHold
	}
	return window
}

// computeStockoutHoldBackoff calculates the next MultiKueue LocalQueue hold duration
// and resulting streak counter given the queue's prior stockout hold annotations, using
// the default cross-cluster stockout eviction timeout.
func computeStockoutHoldBackoff(base, maxHold time.Duration, factor float64, lqAnns map[string]string, now time.Time) (time.Duration, int) {
	return computeStockoutHoldBackoffWithEvictAfter(base, maxHold, factor, defaultCrossClusterStockoutEvictAfter, lqAnns, now)
}

// computeStockoutHoldBackoffWithEvictAfter calculates the next MultiKueue LocalQueue hold
// duration and resulting streak counter given stockoutEvictAfter and prior hold annotations.
// Hold #1 uses base (exponent 0), and subsequent stockouts within
// max(45m, 3*stockoutEvictAfter, 2*prevHold) scale geometrically by factor^streak up to maxHold.
func computeStockoutHoldBackoffWithEvictAfter(base, maxHold time.Duration, factor float64, stockoutEvictAfter time.Duration, lqAnns map[string]string, now time.Time) (time.Duration, int) {
	base, _ = clampMultiKueueStockoutHoldDuration(base)
	maxHold, _ = clampMultiKueueStockoutMaxHoldDuration(base, maxHold)
	if math.IsNaN(factor) || math.IsInf(factor, 0) || factor < 1.0 {
		factor = 1.0
	}

	prevStreak := 0
	if lqAnns != nil {
		if raw := strings.TrimSpace(lqAnns[annStockoutHoldStreak]); raw != "" {
			if n, err := strconv.Atoi(raw); err == nil && n > 0 {
				prevStreak = n
			}
		}
	}
	prevHold := base
	if lqAnns != nil {
		if raw := strings.TrimSpace(lqAnns[annStockoutPrevHoldDuration]); raw != "" {
			if d, err := time.ParseDuration(raw); err == nil && d > 0 {
				prevHold = d
			}
		}
	}

	window := computeStockoutHoldDecayWindow(stockoutEvictAfter, prevHold)

	var refTime time.Time
	if lqAnns != nil {
		if raw := strings.TrimSpace(lqAnns[annStockoutLastReleasedAt]); raw != "" {
			if parsed, err := time.Parse(time.RFC3339, raw); err == nil {
				refTime = parsed
			}
		}
		if raw := strings.TrimSpace(lqAnns[annStockoutHoldUntil]); raw != "" {
			if parsed, err := time.Parse(time.RFC3339, raw); err == nil && (refTime.IsZero() || parsed.After(refTime)) {
				refTime = parsed
			}
		}
	}

	exponent := 0
	if prevStreak > 0 && !refTime.IsZero() && now.Sub(refTime) <= window {
		exponent = prevStreak
	}

	effective := base
	if factor > 1.0 && exponent > 0 {
		scaled := float64(base) * math.Pow(factor, float64(exponent))
		if math.IsInf(scaled, 0) || math.IsNaN(scaled) || scaled >= float64(maxHold) {
			effective = maxHold
		} else {
			effective = time.Duration(scaled)
		}
	}
	if effective < base {
		effective = base
	}
	if effective > maxHold {
		effective = maxHold
	}
	return effective, exponent + 1
}

func (c *Controller) maybeResetLocalQueueStockoutStreakOnPodRunning(ctx context.Context, dm desiredMigration, pod *corev1.Pod) {
	if c == nil || !c.multiKueueStockoutHoldEnabled || c.dynClient == nil || pod == nil {
		return
	}
	if pod.Status.Phase != corev1.PodRunning || pod.DeletionTimestamp != nil || pod.Annotations[workload.AnnotationDisownedOnPreemption] == "true" {
		return
	}
	if !isCrossClusterOrMultiKueueMigration(dm) {
		return
	}
	queueName := cmp.Or(
		strings.TrimSpace(dm.Labels[workload.LabelKueueQueueName]),
		strings.TrimSpace(dm.Annotations[workload.LabelKueueQueueName]),
		strings.TrimSpace(pod.Labels[workload.LabelKueueQueueName]),
	)
	if queueName == "" {
		return
	}
	var podRefTime time.Time
	if pod.Status.StartTime != nil && !pod.Status.StartTime.IsZero() {
		podRefTime = pod.Status.StartTime.Time.UTC()
	} else if !pod.CreationTimestamp.IsZero() {
		podRefTime = pod.CreationTimestamp.Time.UTC()
	}
	c.resetLocalQueueStockoutStreak(ctx, dm.Namespace, queueName, podRefTime)
}

func (c *Controller) resetLocalQueueStockoutStreak(ctx context.Context, ns, queueName string, podRefTime time.Time) {
	if c == nil || c.dynClient == nil || ns == "" || queueName == "" {
		return
	}
	key := ns + "/" + queueName
	c.stockoutStreakMu.Lock()
	knownActive := c.activeStockoutStreaks != nil && c.activeStockoutStreaks[key]
	lastCheck := c.stockoutStreakResetCheck[key]
	now := c.now()
	if !knownActive && !lastCheck.IsZero() && now.Sub(lastCheck) < 60*time.Second {
		c.stockoutStreakMu.Unlock()
		return
	}
	if c.stockoutStreakResetCheck == nil {
		c.stockoutStreakResetCheck = make(map[string]time.Time)
	}
	c.stockoutStreakResetCheck[key] = now
	c.stockoutStreakMu.Unlock()

	for _, gvr := range []schema.GroupVersionResource{kueueLocalQueueV1Beta2GVR, kueueLocalQueueV1Beta1GVR} {
		lq, err := c.dynClient.Resource(gvr).Namespace(ns).Get(ctx, queueName, metav1.GetOptions{})
		if err != nil || lq == nil {
			continue
		}
		anns := lq.GetAnnotations()
		if anns == nil || (anns[annStockoutHoldStreak] == "" && anns[annStockoutLastReleasedAt] == "" && anns[annStockoutPrevHoldDuration] == "") {
			c.stockoutStreakMu.Lock()
			if c.activeStockoutStreaks != nil {
				delete(c.activeStockoutStreaks, key)
			}
			c.stockoutStreakMu.Unlock()
			return
		}
		// Never wipe a backoff streak while a stockout hold is currently active on this LocalQueue.
		if strings.TrimSpace(anns[annStockoutHoldUntil]) != "" {
			c.stockoutStreakMu.Lock()
			if c.activeStockoutStreaks == nil {
				c.activeStockoutStreaks = make(map[string]bool)
			}
			c.activeStockoutStreaks[key] = true
			c.stockoutStreakMu.Unlock()
			return
		}
		// Only reset the streak when a Pod started/created strictly AFTER the previous hold
		// released reaches PodRunning (ignoring pre-existing Pods that were already Running
		// before the stockout occurred).
		if rawReleased := strings.TrimSpace(anns[annStockoutLastReleasedAt]); rawReleased != "" && !podRefTime.IsZero() {
			if releasedAt, pErr := time.Parse(time.RFC3339, rawReleased); pErr == nil && !podRefTime.After(releasedAt) {
				c.stockoutStreakMu.Lock()
				if c.activeStockoutStreaks == nil {
					c.activeStockoutStreaks = make(map[string]bool)
				}
				c.activeStockoutStreaks[key] = true
				c.stockoutStreakMu.Unlock()
				return
			}
		}
		lqCopy := lq.DeepCopy()
		copyAnns := lqCopy.GetAnnotations()
		delete(copyAnns, annStockoutHoldStreak)
		delete(copyAnns, annStockoutLastReleasedAt)
		delete(copyAnns, annStockoutPrevHoldDuration)
		if len(copyAnns) == 0 {
			lqCopy.SetAnnotations(nil)
		} else {
			lqCopy.SetAnnotations(copyAnns)
		}
		if _, uErr := c.dynClient.Resource(gvr).Namespace(ns).Update(ctx, lqCopy, metav1.UpdateOptions{}); uErr == nil {
			c.stockoutStreakMu.Lock()
			if c.activeStockoutStreaks != nil {
				delete(c.activeStockoutStreaks, key)
			}
			c.stockoutStreakMu.Unlock()
			c.log.Info("Reset LocalQueue stockout hold backoff streak after MultiKueue Pod reached Running",
				"localQueue", queueName,
				"namespace", ns,
			)
		}
		return
	}
}
