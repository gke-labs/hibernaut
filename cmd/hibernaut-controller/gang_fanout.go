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
	"encoding/json"
	"fmt"
	"maps"
	"strconv"
	"strings"
	"sync"
	"time"

	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/client-go/kubernetes"
	"k8s.io/client-go/kubernetes/scheme"

	"github.com/gke-labs/hibernaut/pkg/gang"
)

const (
	gangFanOutGlobalWorkers  = 64
	gangFanOutPerGangWorkers = 32
	gangFanOutItemTimeout    = 10 * time.Second
	gangFanOutMaxAttempts    = 4
	gangFanOutRetryBaseDelay = 25 * time.Millisecond
	gangFanOutRetryMaxDelay  = 200 * time.Millisecond
)

type gangFanOutKey struct {
	gangID  string
	ns      string
	podName string
	podUID  string
}

type gangFanOutVersion struct {
	gen uint64
	rev uint64
}

func (v gangFanOutVersion) atLeast(gen, rev uint64) bool {
	return v.gen > gen || (v.gen == gen && v.rev >= rev)
}

type gangFanOutTask struct {
	key                  gangFanOutKey
	gangID               string
	ns                   string
	podName              string
	podUID               string
	index                int
	memberIdxStr         string
	allowUnboundForming  bool
	skipMissingCommitted bool
	cacheOnly            bool
	gen                  uint64
	rev                  uint64
	priority             bool
	rec                  *gang.Record
	dirBatch             *gang.DirectiveBatch
}

// gangFanOutPool dispatches gang directive Pod annotation updates asynchronously with
// bounded global (64) and per-gang (32) concurrency, priority for active cuts, and
// coalescing of the latest (UID, gen, rev) per target Pod. Workers start on demand and
// exit when idle so tests and inactive controllers leak no goroutines.
type gangFanOutPool struct {
	mu            sync.Mutex
	maxGlobal     int
	maxPerGang    int
	pending       map[gangFanOutKey]*gangFanOutTask
	highQueue     []gangFanOutKey
	lowQueue      []gangFanOutKey
	inFlight      map[gangFanOutKey]gangFanOutVersion
	gangActive    map[string]int
	activeWorkers int
	idleCh        chan struct{}
	execFn        func(task *gangFanOutTask)
}

func isHighPriorityGangPhase(phase gang.Phase) bool {
	switch phase {
	case gang.PhaseQuiescing, gang.PhaseCutting, gang.PhaseEscalating, gang.PhaseResuming, gang.PhaseAborting:
		return true
	default:
		return false
	}
}

func (p *gangFanOutPool) limitsLocked() (int, int) {
	maxGlobal := p.maxGlobal
	if maxGlobal <= 0 {
		maxGlobal = gangFanOutGlobalWorkers
	}
	maxPerGang := p.maxPerGang
	if maxPerGang <= 0 {
		maxPerGang = gangFanOutPerGangWorkers
	}
	return maxGlobal, maxPerGang
}

func (p *gangFanOutPool) enqueueBatch(c *Controller, tasks []*gangFanOutTask) {
	if p == nil || len(tasks) == 0 {
		return
	}
	p.mu.Lock()
	if p.pending == nil {
		p.pending = make(map[gangFanOutKey]*gangFanOutTask)
	}
	if p.inFlight == nil {
		p.inFlight = make(map[gangFanOutKey]gangFanOutVersion)
	}
	if p.gangActive == nil {
		p.gangActive = make(map[string]int)
	}
	for _, task := range tasks {
		if task == nil {
			continue
		}
		if existing, ok := p.pending[task.key]; ok {
			if (gangFanOutVersion{gen: existing.gen, rev: existing.rev}).atLeast(task.gen, task.rev) {
				if task.priority && !existing.priority {
					existing.priority = true
					p.highQueue = append(p.highQueue, task.key)
				}
				continue
			}
			wasHigh := existing.priority
			if wasHigh {
				task.priority = true
			}
			p.pending[task.key] = task
			if task.priority && !wasHigh {
				p.highQueue = append(p.highQueue, task.key)
			}
			continue
		}
		if inf, ok := p.inFlight[task.key]; ok && inf.atLeast(task.gen, task.rev) {
			continue
		}
		p.pending[task.key] = task
		if task.priority {
			p.highQueue = append(p.highQueue, task.key)
		} else {
			p.lowQueue = append(p.lowQueue, task.key)
		}
	}
	if p.idleCh == nil && (p.activeWorkers > 0 || len(p.pending) > 0) {
		p.idleCh = make(chan struct{})
	}
	p.spawnWorkersLocked(c)
	p.mu.Unlock()
}

func (p *gangFanOutPool) popFromQueueLocked(q *[]gangFanOutKey, wantHigh bool, maxPerGang int) *gangFanOutTask {
	keys := *q
	if len(keys) == 0 {
		return nil
	}
	var chosen *gangFanOutTask
	writeIdx := 0
	for i, k := range keys {
		t, ok := p.pending[k]
		if !ok || t.priority != wantHigh {
			continue
		}
		if chosen == nil {
			if _, busy := p.inFlight[k]; !busy && p.gangActive[t.gangID] < maxPerGang {
				chosen = t
				delete(p.pending, k)
				p.inFlight[k] = gangFanOutVersion{gen: t.gen, rev: t.rev}
				p.gangActive[t.gangID]++
				writeIdx += copy(keys[writeIdx:], keys[i+1:])
				break
			}
		}
		keys[writeIdx] = k
		writeIdx++
	}
	clear(keys[writeIdx:])
	*q = keys[:writeIdx]
	return chosen
}

func (p *gangFanOutPool) popNextLocked() *gangFanOutTask {
	if len(p.pending) == 0 {
		if len(p.highQueue) > 0 {
			clear(p.highQueue)
			p.highQueue = p.highQueue[:0]
		}
		if len(p.lowQueue) > 0 {
			clear(p.lowQueue)
			p.lowQueue = p.lowQueue[:0]
		}
		return nil
	}
	_, maxPerGang := p.limitsLocked()
	if t := p.popFromQueueLocked(&p.highQueue, true, maxPerGang); t != nil {
		return t
	}
	return p.popFromQueueLocked(&p.lowQueue, false, maxPerGang)
}

func (p *gangFanOutPool) spawnWorkersLocked(c *Controller) {
	maxGlobal, _ := p.limitsLocked()
	for p.activeWorkers < maxGlobal {
		task := p.popNextLocked()
		if task == nil {
			return
		}
		p.activeWorkers++
		if p.idleCh == nil {
			p.idleCh = make(chan struct{})
		}
		go p.runWorker(c, task)
	}
}

func (p *gangFanOutPool) runWorker(c *Controller, task *gangFanOutTask) {
	for task != nil {
		p.mu.Lock()
		execFn := p.execFn
		p.mu.Unlock()
		if execFn != nil {
			execFn(task)
		} else if c != nil {
			c.writeGangPodDirective(task)
		}

		p.mu.Lock()
		delete(p.inFlight, task.key)
		if n := p.gangActive[task.gangID] - 1; n <= 0 {
			delete(p.gangActive, task.gangID)
		} else {
			p.gangActive[task.gangID] = n
		}
		next := p.popNextLocked()
		if next == nil {
			p.activeWorkers--
			if p.activeWorkers == 0 && len(p.pending) == 0 && p.idleCh != nil {
				close(p.idleCh)
				p.idleCh = nil
			}
			p.mu.Unlock()
			return
		}
		// If next belongs to a different gang, spawn another worker if the just-freed gang
		// still has runnable work and global capacity remains.
		p.spawnWorkersLocked(c)
		p.mu.Unlock()
		task = next
	}
}

func (p *gangFanOutPool) wait(ctx context.Context) {
	if p == nil {
		return
	}
	for {
		p.mu.Lock()
		if p.activeWorkers == 0 && len(p.pending) == 0 {
			p.mu.Unlock()
			return
		}
		ch := p.idleCh
		if ch == nil {
			ch = make(chan struct{})
			p.idleCh = ch
		}
		p.mu.Unlock()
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

type directiveVersionHeader struct {
	Gen uint64 `json:"gen"`
	Rev uint64 `json:"rev"`
}

// parseDirectiveVersionPrefix extracts (gen, rev) from the canonical leading
// fields of a json.Marshal-encoded gang.Directive without copying or scanning
// the trailing peers map. It returns ok=false on any non-canonical layout,
// whitespace, escape sequence, or overflow so callers fall back to json.Unmarshal.
func parseDirectiveVersionPrefix(raw string) (uint64, uint64, bool) {
	const prefix = `{"v":`
	if !strings.HasPrefix(raw, prefix) {
		return 0, 0, false
	}
	readUint := func(s string, pos int) (uint64, int, bool) {
		start := pos
		for pos < len(s) && s[pos] >= '0' && s[pos] <= '9' {
			pos++
		}
		if pos == start || (pos-start > 1 && s[start] == '0') {
			return 0, 0, false
		}
		v, err := strconv.ParseUint(s[start:pos], 10, 64)
		if err != nil {
			return 0, 0, false
		}
		return v, pos, true
	}
	skipSimpleString := func(s string, pos int) (int, bool) {
		if pos >= len(s) || s[pos] != '"' {
			return 0, false
		}
		pos++
		for pos < len(s) {
			c := s[pos]
			if c == '"' {
				return pos + 1, true
			}
			if c == '\\' || c < 0x20 {
				return 0, false
			}
			pos++
		}
		return 0, false
	}
	_, pos, ok := readUint(raw, len(prefix))
	if !ok || !strings.HasPrefix(raw[pos:], `,"gang":`) {
		return 0, 0, false
	}
	pos, ok = skipSimpleString(raw, pos+len(`,"gang":`))
	if !ok {
		return 0, 0, false
	}
	if strings.HasPrefix(raw[pos:], `,"wkey":`) {
		pos, ok = skipSimpleString(raw, pos+len(`,"wkey":`))
		if !ok {
			return 0, 0, false
		}
	}
	if !strings.HasPrefix(raw[pos:], `,"gen":`) {
		return 0, 0, false
	}
	g, pos, ok := readUint(raw, pos+len(`,"gen":`))
	if !ok || !strings.HasPrefix(raw[pos:], `,"rev":`) {
		return 0, 0, false
	}
	r, pos, ok := readUint(raw, pos+len(`,"rev":`))
	if !ok || !strings.HasPrefix(raw[pos:], `,"phase":"`) {
		return 0, 0, false
	}
	return g, r, true
}

func podDirectiveAtLeast(pod *corev1.Pod, gen, rev uint64) bool {
	if pod == nil || pod.Annotations == nil {
		return false
	}
	raw := pod.Annotations[gang.AnnGangDirective]
	if raw == "" {
		return false
	}
	// Fast-reject strictly older canonical directives without scanning the full
	// peers map; still run full json.Unmarshal before returning true so a
	// malformed trailing payload can never suppress a directive update.
	if g, r, ok := parseDirectiveVersionPrefix(raw); ok && (g < gen || (g == gen && r < rev)) {
		return false
	}
	var hdr directiveVersionHeader
	if err := json.Unmarshal([]byte(raw), &hdr); err != nil {
		return false
	}
	return hdr.Gen > gen || (hdr.Gen == gen && hdr.Rev >= rev)
}

// podDirectiveAtLeastFull always performs a full JSON header decode so a later
// duplicate gen or rev key cannot be skipped on the live-GET overwrite check.
func podDirectiveAtLeastFull(pod *corev1.Pod, gen, rev uint64) bool {
	if pod == nil || pod.Annotations == nil {
		return false
	}
	raw := pod.Annotations[gang.AnnGangDirective]
	if raw == "" {
		return false
	}
	var hdr directiveVersionHeader
	if err := json.Unmarshal([]byte(raw), &hdr); err != nil {
		return false
	}
	return hdr.Gen > gen || (hdr.Gen == gen && hdr.Rev >= rev)
}

func isCommittedSourceVictim(phase gang.Phase, m *gang.MemberRecord) bool {
	if m == nil || m.State != gang.MemberCommitted {
		return false
	}
	switch phase {
	case gang.PhaseCutting, gang.PhaseHoldM1, gang.PhaseEscalating:
		return m.Victim
	case gang.PhaseSuspended:
		return true
	default:
		return false
	}
}

func shouldSkipGangDirectiveFromCache(cached *corev1.Pod, synced bool, gangID, memberIdxStr, podUID string, allowUnboundForming bool, gen, rev uint64) bool {
	if !synced {
		return false
	}
	if allowUnboundForming {
		return !matchesUnboundFormingPod(cached, gangID, memberIdxStr) || podDirectiveAtLeast(cached, gen, rev)
	}
	if cached == nil || string(cached.UID) != podUID {
		return false
	}
	if cached.Status.Phase == corev1.PodFailed || cached.Status.Phase == corev1.PodSucceeded {
		return true
	}
	return podDirectiveAtLeast(cached, gen, rev)
}

func isCachedGangPodDirectiveStale(cached *corev1.Pod, synced bool, podUID string, gen, rev uint64) bool {
	if !synced || cached == nil || podUID == "" || string(cached.UID) != podUID {
		return false
	}
	if cached.Status.Phase == corev1.PodFailed || cached.Status.Phase == corev1.PodSucceeded {
		return false
	}
	return !podDirectiveAtLeast(cached, gen, rev)
}

// hasStaleCachedRunningDirective reports whether a PhaseRunning gang, a fenced
// PhaseSuspended gang, or a fenced/release-pending PhaseResuming gang has at least
// one synced, live, UID-matched cached member Pod whose directive annotation lags
// behind (rec.Gen, DirectiveRev). It never issues live API GETs when the cache is
// unsynced, absent, or current.
func (c *Controller) hasStaleCachedRunningDirective(rec *gang.Record) bool {
	if c == nil || rec == nil {
		return false
	}
	fencedSuspended := rec.Phase == gang.PhaseSuspended && rec.ClaimFenced
	fencedResuming := rec.Phase == gang.PhaseResuming && (rec.ClaimFenced || rec.ClaimReleasePending)
	if rec.Phase != gang.PhaseRunning && !fencedSuspended && !fencedResuming {
		return false
	}
	for i := 0; i < rec.Size; i++ {
		m := rec.Members[i]
		if m == nil || strings.TrimSpace(m.PodName) == "" {
			continue
		}
		podUID := strings.TrimSpace(m.PodUID)
		if podUID == "" {
			continue
		}
		ns := cmp.Or(strings.TrimSpace(m.Namespace), rec.Namespace)
		dirRev := rec.Rev
		if m.DirectiveRev > 0 {
			dirRev = m.DirectiveRev
		}
		cached, synced := c.getCachedGangPodReadOnly(ns, m.PodName)
		if isCachedGangPodDirectiveStale(cached, synced, podUID, rec.Gen, dirRev) {
			return true
		}
	}
	return false
}

// enqueueGangFanOut schedules asynchronous directive updates for changed member Pods of rec
// without blocking the caller on Pod GET/Update I/O.
func (c *Controller) enqueueGangFanOut(rec *gang.Record) {
	c.enqueueGangFanOutWithMode(rec, false)
}

// enqueueStaleCachedGangFanOut schedules directive updates strictly for synced, live,
// UID-matched cached member Pods whose directive lags behind rec, avoiding live GETs
// for current or absent Pods.
func (c *Controller) enqueueStaleCachedGangFanOut(rec *gang.Record) {
	c.enqueueGangFanOutWithMode(rec, true)
}

func (c *Controller) enqueueGangFanOutWithMode(rec *gang.Record, cacheOnly bool) {
	if !c.multiNodeActive() || rec == nil {
		return
	}
	g := c.currentGang()
	if g == nil || !g.enabled {
		return
	}
	if c.gangKubeClient() == nil {
		g.fanOut.mu.Lock()
		hasExec := g.fanOut.execFn != nil
		g.fanOut.mu.Unlock()
		if !hasExec {
			return
		}
	}
	snap := rec.Clone()
	gang.SyncDirectiveRevs(snap)
	priority := isHighPriorityGangPhase(snap.Phase)
	var tasks []*gangFanOutTask
	for i := 0; i < snap.Size; i++ {
		m := snap.Members[i]
		if m == nil || strings.TrimSpace(m.PodName) == "" {
			continue
		}
		podUID := strings.TrimSpace(m.PodUID)
		allowUnboundForming := podUID == "" && snap.Phase == gang.PhaseForming
		if podUID == "" && !allowUnboundForming {
			continue
		}
		ns := cmp.Or(strings.TrimSpace(m.Namespace), snap.Namespace)
		podName := m.PodName
		memberIdxStr := strconv.Itoa(i)
		dirRev := snap.Rev
		if m.DirectiveRev > 0 {
			dirRev = m.DirectiveRev
		}
		cached, synced := c.getCachedGangPodReadOnly(ns, podName)
		skipMissingCommitted := isCommittedSourceVictim(snap.Phase, m)
		if cacheOnly {
			if !isCachedGangPodDirectiveStale(cached, synced, podUID, snap.Gen, dirRev) {
				continue
			}
		} else {
			if skipMissingCommitted && synced && (cached == nil || string(cached.UID) != podUID) {
				continue
			}
			if shouldSkipGangDirectiveFromCache(cached, synced, snap.ID, memberIdxStr, podUID, allowUnboundForming, snap.Gen, dirRev) {
				continue
			}
		}
		if tasks == nil {
			tasks = make([]*gangFanOutTask, 0, snap.Size-i)
		}
		tasks = append(tasks, &gangFanOutTask{
			key: gangFanOutKey{
				gangID:  snap.ID,
				ns:      ns,
				podName: podName,
				podUID:  podUID,
			},
			gangID:               snap.ID,
			ns:                   ns,
			podName:              podName,
			podUID:               podUID,
			index:                i,
			memberIdxStr:         memberIdxStr,
			allowUnboundForming:  allowUnboundForming,
			skipMissingCommitted: skipMissingCommitted,
			cacheOnly:            cacheOnly,
			gen:                  snap.Gen,
			rev:                  dirRev,
			priority:             priority,
			rec:                  snap,
		})
	}
	if len(tasks) > 0 {
		if dirBatch, err := gang.NewDirectiveBatch(snap); err == nil {
			for _, t := range tasks {
				t.dirBatch = dirBatch
			}
		}
		g.fanOut.enqueueBatch(c, tasks)
	}
}

// waitGangFanOut blocks until all currently queued and in-flight gang directive updates drain
// or ctx finishes.
func (c *Controller) waitGangFanOut(ctx context.Context) {
	g := c.currentGang()
	if g == nil {
		return
	}
	g.fanOut.wait(ctx)
}

func (c *Controller) writeGangPodDirective(task *gangFanOutTask) {
	if c == nil || task == nil || task.rec == nil {
		return
	}
	kubeClient := c.gangKubeClient()
	if kubeClient == nil {
		return
	}
	cached, synced := c.getCachedGangPodReadOnly(task.ns, task.podName)
	if task.cacheOnly {
		if !isCachedGangPodDirectiveStale(cached, synced, task.podUID, task.gen, task.rev) {
			return
		}
	} else {
		if task.skipMissingCommitted && synced && (cached == nil || string(cached.UID) != task.podUID) {
			return
		}
		if shouldSkipGangDirectiveFromCache(cached, synced, task.gangID, task.memberIdxStr, task.podUID, task.allowUnboundForming, task.gen, task.rev) {
			return
		}
	}
	var (
		dir    gang.Directive
		rawDir string
		err    error
	)
	if task.dirBatch != nil {
		rawDir, dir, err = task.dirBatch.MarshalFor(task.index)
		if err != nil {
			return
		}
	} else {
		dir, err = gang.DirectiveFor(task.rec, task.index)
		if err != nil {
			return
		}
		rawBytes, mErr := json.Marshal(dir)
		if mErr != nil {
			return
		}
		rawDir = string(rawBytes)
	}
	baseCtx := c.gangBackgroundContext()
	if baseCtx.Err() != nil {
		return
	}
	ctx, cancel := context.WithTimeout(baseCtx, gangFanOutItemTimeout)
	defer cancel()

	isTransientFanOutErr := func(err error) bool {
		return apierrors.IsServiceUnavailable(err) ||
			apierrors.IsTooManyRequests(err) ||
			apierrors.IsServerTimeout(err) ||
			apierrors.IsTimeout(err)
	}
	sleepBackoff := func(attempt int) bool {
		if attempt+1 >= gangFanOutMaxAttempts {
			return false
		}
		delay := gangFanOutRetryBaseDelay << attempt
		if delay > gangFanOutRetryMaxDelay {
			delay = gangFanOutRetryMaxDelay
		}
		timer := time.NewTimer(delay)
		defer timer.Stop()
		select {
		case <-timer.C:
			return true
		case <-ctx.Done():
			return false
		}
	}

	// Keep live GET + resourceVersion Update with UID and monotone (gen, rev) checks;
	// never update from slim cached Pods and never use the Pod patch verb.
	for attempt := 0; attempt < gangFanOutMaxAttempts; attempt++ {
		live, gErr := kubeClient.CoreV1().Pods(task.ns).Get(ctx, task.podName, metav1.GetOptions{})
		if gErr != nil {
			if isTransientFanOutErr(gErr) && sleepBackoff(attempt) {
				continue
			}
			if !apierrors.IsNotFound(gErr) && baseCtx.Err() == nil {
				c.log.Info("Failed to get pod for gang directive annotation", "pod", task.ns+"/"+task.podName, "gen", dir.Gen, "rev", dir.Rev, "error", gErr.Error())
			}
			return
		}
		if task.allowUnboundForming {
			if !matchesUnboundFormingPod(live, task.gangID, task.memberIdxStr) {
				return
			}
		} else if string(live.UID) != task.podUID {
			return
		}
		if live.Annotations != nil && live.Annotations[gang.AnnGangDirective] == rawDir {
			return
		}
		if podDirectiveAtLeastFull(live, dir.Gen, dir.Rev) {
			return
		}
		prevAnnBytes := gang.PodAnnotationsBytes(live.Annotations)
		updated := *live
		if live.Annotations != nil {
			updated.Annotations = maps.Clone(live.Annotations)
		} else {
			updated.Annotations = make(map[string]string, 2)
		}
		updated.Annotations[gang.AnnGangDirective] = rawDir
		updated.Annotations[gang.AnnGangGen] = strconv.FormatUint(dir.Gen, 10)
		if annBytes := gang.PodAnnotationsBytes(updated.Annotations); annBytes > gang.MaxPodMetadataBytes {
			essential := dir.Phase == gang.PhaseAborting || dir.Gate == gang.GateOpen || dir.ClaimFenced
			nonGrowing := annBytes <= prevAnnBytes
			if !((essential || nonGrowing) && annBytes <= gang.MaxK8sAnnotationsBytes) {
				c.log.Info("WARNING: Skipping gang directive update because Pod annotations exceed metadata budget",
					"pod", task.ns+"/"+task.podName, "gang", task.gangID, "phase", string(dir.Phase), "gate", dir.Gate,
					"bytes", annBytes, "prevBytes", prevAnnBytes, "limit", gang.MaxPodMetadataBytes, "hardLimit", gang.MaxK8sAnnotationsBytes)
				c.emitGangEventRateLimited(ctx, "fanout-budget:"+task.gangID+":"+task.podName, gangWarningRateLimit,
					specFromRecord(task.rec), gang.ReasonDegraded,
					fmt.Sprintf("Skipping gang directive update for pod %s/%s (phase=%s gate=%s): annotations (%d bytes) exceed metadata budget",
						task.ns, task.podName, dir.Phase, dir.Gate, annBytes))
				return
			}
		}
		if uErr := updateGangPodDiscardResponse(ctx, kubeClient, task.ns, &updated); uErr == nil {
			return
		} else if apierrors.IsConflict(uErr) {
			continue
		} else if isTransientFanOutErr(uErr) && sleepBackoff(attempt) {
			continue
		} else {
			if baseCtx.Err() == nil {
				c.log.Info("Failed to update gang directive annotation", "pod", task.ns+"/"+task.podName, "error", uErr.Error())
			}
			return
		}
	}
	c.log.Info("Gave up updating gang directive annotation after repeated conflicts", "pod", task.ns+"/"+task.podName, "gen", dir.Gen, "rev", dir.Rev, "attempts", gangFanOutMaxAttempts)
}

// updateGangPodDiscardResponse issues the same resourceVersion-guarded HTTP PUT
// as Pods(ns).Update while skipping deserialization of the unused 2xx response
// Pod body on real client-go Clientsets (preserving StatusError decoding on
// non-2xx responses and falling back to Pods(ns).Update for fake/mock clients).
func updateGangPodDiscardResponse(ctx context.Context, kubeClient kubernetes.Interface, ns string, updated *corev1.Pod) error {
	if cs, ok := kubeClient.(*kubernetes.Clientset); ok && cs != nil {
		if rc := cs.CoreV1().RESTClient(); rc != nil {
			opts := metav1.UpdateOptions{}
			return rc.Put().
				UseProtobufAsDefault().
				NamespaceIfScoped(ns, ns != "").
				Resource("pods").
				Name(updated.Name).
				VersionedParams(&opts, scheme.ParameterCodec).
				Body(updated).
				Do(ctx).
				Error()
		}
	}
	_, err := kubeClient.CoreV1().Pods(ns).Update(ctx, updated, metav1.UpdateOptions{})
	return err
}
