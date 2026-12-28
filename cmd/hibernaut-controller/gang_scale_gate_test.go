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
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"net/netip"
	"runtime"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/go-logr/logr"
	admissionv1 "k8s.io/api/admission/v1"
	batchv1 "k8s.io/api/batch/v1"
	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/api/resource"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/labels"
	k8sruntime "k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/client-go/dynamic"
	"k8s.io/client-go/kubernetes"
	batchlisters "k8s.io/client-go/listers/batch/v1"
	corelisters "k8s.io/client-go/listers/core/v1"
	"k8s.io/client-go/rest"
	"k8s.io/client-go/tools/cache"
	"k8s.io/utils/ptr"

	"github.com/gke-labs/hibernaut/pkg/gang"
	"github.com/gke-labs/hibernaut/pkg/internalauth"
	"github.com/gke-labs/hibernaut/pkg/workload"
)

const (
	gangScaleGateMaxShardBytes = 700 * 1024
	gangScaleGateMaxRSSBytes   = 1536 * 1024 * 1024
	gangScaleGateMaxCMBytes    = 1024 * 1024
	gangScaleGateMaxShardWrite = 40
	gangScaleGateContenders    = 2
	gangScaleGateContenderSize = 8
	gangScaleGateStageTimeout  = 20 * time.Second
)

type gangScaleGateLatency struct {
	Get       time.Duration
	Write     time.Duration
	Tail      time.Duration
	TailEvery uint64
}

func defaultGangScaleGateLatency() gangScaleGateLatency {
	return gangScaleGateLatency{
		Get:       4 * time.Millisecond,
		Write:     12 * time.Millisecond,
		Tail:      40 * time.Millisecond,
		TailEvery: 100,
	}
}

type fakeCMWatchEvent struct {
	typ string
	cm  *corev1.ConfigMap
}

type fakeCMWatcher struct {
	ns  string
	sel labels.Selector
	ch  chan fakeCMWatchEvent
}

type fakeGangAPIServer struct {
	lat     gangScaleGateLatency
	srv     *httptest.Server
	closeCh chan struct{}

	mu         sync.RWMutex
	rv         uint64
	configMaps map[string]*corev1.ConfigMap
	pods       map[string]*corev1.Pod
	nodes      map[string]*corev1.Node
	jobs       map[string]*batchv1.Job
	hibernauts map[string]*unstructured.Unstructured
	watchers   map[*fakeCMWatcher]struct{}
	onPodWrite func(pod *corev1.Pod, deleted bool)
	podNotify  chan struct{}
	listByKind map[string]int64

	reqSeq           atomic.Uint64
	counting         atomic.Bool
	liveLists        atomic.Int64
	podGets          atomic.Int64
	podWrites        atomic.Int64
	primaryPodWrites atomic.Int64
	podConflicts     atomic.Int64
	podPatches       atomic.Int64
	shardWrites      atomic.Int64
	shardConflicts   atomic.Int64
	maxShardBytes    atomic.Int64
	primaryPrefix    string
}

func newFakeGangAPIServer(tb testing.TB, lat gangScaleGateLatency, primaryPrefix string) *fakeGangAPIServer {
	tb.Helper()
	s := &fakeGangAPIServer{
		lat:           lat,
		closeCh:       make(chan struct{}),
		rv:            1,
		configMaps:    make(map[string]*corev1.ConfigMap),
		pods:          make(map[string]*corev1.Pod),
		nodes:         make(map[string]*corev1.Node),
		jobs:          make(map[string]*batchv1.Job),
		hibernauts:    make(map[string]*unstructured.Unstructured),
		watchers:      make(map[*fakeCMWatcher]struct{}),
		podNotify:     make(chan struct{}),
		listByKind:    make(map[string]int64),
		primaryPrefix: primaryPrefix,
	}
	s.srv = httptest.NewServer(http.HandlerFunc(s.serveHTTP))
	tb.Cleanup(func() {
		close(s.closeCh)
		s.srv.CloseClientConnections()
		s.srv.Close()
	})
	return s
}

func (s *fakeGangAPIServer) nextRVLocked() string {
	s.rv++
	return strconv.FormatUint(s.rv, 10)
}

func (s *fakeGangAPIServer) resetAndStartCounting() {
	s.mu.Lock()
	clear(s.listByKind)
	s.mu.Unlock()
	s.liveLists.Store(0)
	s.podGets.Store(0)
	s.podWrites.Store(0)
	s.primaryPodWrites.Store(0)
	s.podConflicts.Store(0)
	s.podPatches.Store(0)
	s.shardWrites.Store(0)
	s.shardConflicts.Store(0)
	s.counting.Store(true)
}

func (s *fakeGangAPIServer) recordList(kind string) {
	if !s.counting.Load() {
		return
	}
	s.liveLists.Add(1)
	s.mu.Lock()
	s.listByKind[kind]++
	s.mu.Unlock()
}

func (s *fakeGangAPIServer) listBreakdown() string {
	s.mu.RLock()
	defer s.mu.RUnlock()
	if len(s.listByKind) == 0 {
		return "none"
	}
	parts := make([]string, 0, len(s.listByKind))
	for k, v := range s.listByKind {
		parts = append(parts, fmt.Sprintf("%s=%d", k, v))
	}
	return strings.Join(parts, ",")
}

func (s *fakeGangAPIServer) sleepLatency(ctx context.Context, base time.Duration) bool {
	d := base
	if s.lat.TailEvery > 0 && s.lat.Tail > d && s.reqSeq.Add(1)%s.lat.TailEvery == 0 {
		d = s.lat.Tail
	}
	if d <= 0 {
		return true
	}
	t := time.NewTimer(d)
	defer t.Stop()
	select {
	case <-t.C:
		return true
	case <-ctx.Done():
		return false
	case <-s.closeCh:
		return false
	}
}

func (s *fakeGangAPIServer) recordShardSize(cm *corev1.ConfigMap) int {
	if cm == nil {
		return 0
	}
	raw, err := json.Marshal(cm)
	if err != nil {
		return 0
	}
	n := int64(len(raw))
	for {
		cur := s.maxShardBytes.Load()
		if n <= cur || s.maxShardBytes.CompareAndSwap(cur, n) {
			break
		}
	}
	return len(raw)
}

func fakeCMDataBytes(cm *corev1.ConfigMap) int {
	total := 0
	for _, v := range cm.Data {
		total += len(v)
	}
	for _, v := range cm.BinaryData {
		total += len(v)
	}
	return total
}

func (s *fakeGangAPIServer) broadcastCMLocked(typ string, cm *corev1.ConfigMap) {
	if len(s.watchers) == 0 {
		return
	}
	lbls := labels.Set(cm.Labels)
	for w := range s.watchers {
		if w.ns != "" && w.ns != cm.Namespace {
			continue
		}
		if w.sel != nil && !w.sel.Matches(lbls) {
			continue
		}
		select {
		case w.ch <- fakeCMWatchEvent{typ: typ, cm: cm.DeepCopy()}:
		default:
		}
	}
}

func (s *fakeGangAPIServer) signalPodLocked() {
	close(s.podNotify)
	s.podNotify = make(chan struct{})
}

func (s *fakeGangAPIServer) seedConfigMap(cm *corev1.ConfigMap) {
	cp := cm.DeepCopy()
	cp.TypeMeta = metav1.TypeMeta{APIVersion: "v1", Kind: "ConfigMap"}
	s.mu.Lock()
	cp.ResourceVersion = s.nextRVLocked()
	if cp.UID == "" {
		cp.UID = types.UID("cm-uid-" + cp.Namespace + "-" + cp.Name)
	}
	s.configMaps[cp.Namespace+"/"+cp.Name] = cp
	s.broadcastCMLocked("MODIFIED", cp)
	s.mu.Unlock()
	if strings.HasPrefix(cp.Name, gang.StateShardPrefix) {
		s.recordShardSize(cp)
	}
}

func (s *fakeGangAPIServer) seedPod(pod *corev1.Pod) {
	cp := pod.DeepCopy()
	cp.TypeMeta = metav1.TypeMeta{APIVersion: "v1", Kind: "Pod"}
	s.mu.Lock()
	cp.ResourceVersion = s.nextRVLocked()
	s.pods[cp.Namespace+"/"+cp.Name] = cp
	cb := s.onPodWrite
	s.signalPodLocked()
	s.mu.Unlock()
	if cb != nil {
		cb(cp.DeepCopy(), false)
	}
}

func (s *fakeGangAPIServer) deletePodDirect(ns, name string) {
	s.mu.Lock()
	old := s.pods[ns+"/"+name]
	delete(s.pods, ns+"/"+name)
	cb := s.onPodWrite
	s.signalPodLocked()
	s.mu.Unlock()
	if old != nil && cb != nil {
		cb(old.DeepCopy(), true)
	}
}

func (s *fakeGangAPIServer) seedNode(node *corev1.Node) {
	cp := node.DeepCopy()
	cp.TypeMeta = metav1.TypeMeta{APIVersion: "v1", Kind: "Node"}
	s.mu.Lock()
	cp.ResourceVersion = s.nextRVLocked()
	s.nodes[cp.Name] = cp
	s.mu.Unlock()
}

func (s *fakeGangAPIServer) seedJob(job *batchv1.Job) {
	cp := job.DeepCopy()
	cp.TypeMeta = metav1.TypeMeta{APIVersion: "batch/v1", Kind: "Job"}
	s.mu.Lock()
	cp.ResourceVersion = s.nextRVLocked()
	s.jobs[cp.Namespace+"/"+cp.Name] = cp
	s.mu.Unlock()
}

func (s *fakeGangAPIServer) seedHibernaut(u *unstructured.Unstructured) {
	cp := u.DeepCopy()
	s.mu.Lock()
	cp.SetResourceVersion(s.nextRVLocked())
	s.hibernauts[cp.GetNamespace()+"/"+cp.GetName()] = cp
	s.mu.Unlock()
}

func (s *fakeGangAPIServer) setHibernautLastSnapshot(ns, name, snapID, bucket string) {
	s.mu.Lock()
	if u := s.hibernauts[ns+"/"+name]; u != nil {
		cp := u.DeepCopy()
		_ = unstructured.SetNestedField(cp.Object, snapID, "status", "lastSnapshotID")
		_ = unstructured.SetNestedField(cp.Object, bucket, "status", "snapshotBucket")
		_ = unstructured.SetNestedField(cp.Object, "Migrating", "status", "phase")
		cp.SetResourceVersion(s.nextRVLocked())
		s.hibernauts[ns+"/"+name] = cp
	}
	s.mu.Unlock()
}

func (s *fakeGangAPIServer) waitForPodDirectives(
	ctx context.Context,
	ns string,
	podNames []string,
	match func(d gang.Directive) bool,
) ([]gang.Directive, error) {
	out := make([]gang.Directive, len(podNames))
	done := make([]bool, len(podNames))
	lastRV := make([]string, len(podNames))
	type pendingCheck struct {
		idx int
		raw string
	}
	var checks []pendingCheck
	matched := 0
	for {
		checks = checks[:0]
		s.mu.RLock()
		ch := s.podNotify
		for i, name := range podNames {
			if done[i] {
				continue
			}
			p := s.pods[ns+"/"+name]
			if p == nil || p.Annotations == nil || p.ResourceVersion == lastRV[i] {
				continue
			}
			lastRV[i] = p.ResourceVersion
			raw := p.Annotations[gang.AnnGangDirective]
			if raw == "" {
				continue
			}
			checks = append(checks, pendingCheck{idx: i, raw: raw})
		}
		s.mu.RUnlock()
		for _, ck := range checks {
			var d gang.Directive
			if json.Unmarshal([]byte(ck.raw), &d) == nil && match(d) {
				out[ck.idx] = d
				done[ck.idx] = true
				matched++
			}
		}
		if matched == len(podNames) {
			return out, nil
		}
		select {
		case <-ch:
		case <-ctx.Done():
			return nil, fmt.Errorf("matched %d/%d pod directives: %w", matched, len(podNames), ctx.Err())
		}
	}
}

func writeFakeK8sStatus(w http.ResponseWriter, code int, reason metav1.StatusReason, msg string) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(code)
	_ = json.NewEncoder(w).Encode(metav1.Status{
		TypeMeta: metav1.TypeMeta{APIVersion: "v1", Kind: "Status"},
		Status:   metav1.StatusFailure,
		Code:     int32(code),
		Reason:   reason,
		Message:  msg,
	})
}

func writeFakeK8sJSON(w http.ResponseWriter, code int, obj any) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(code)
	_ = json.NewEncoder(w).Encode(obj)
}

func (s *fakeGangAPIServer) serveHTTP(w http.ResponseWriter, r *http.Request) {
	ctx := r.Context()
	parts := strings.Split(strings.Trim(r.URL.Path, "/"), "/")
	if len(parts) >= 2 && parts[0] == "api" && parts[1] == "v1" {
		if len(parts) >= 3 && parts[2] == "nodes" {
			s.handleNodes(ctx, w, r, parts[3:])
			return
		}
		if len(parts) >= 5 && parts[2] == "namespaces" {
			ns, res, restParts := parts[3], parts[4], parts[5:]
			switch res {
			case "configmaps":
				s.handleConfigMaps(ctx, w, r, ns, restParts)
				return
			case "pods":
				s.handlePods(ctx, w, r, ns, restParts)
				return
			case "events":
				if r.Method == http.MethodPost {
					if !s.sleepLatency(ctx, s.lat.Write) {
						return
					}
					_, _ = io.Copy(io.Discard, r.Body)
					writeFakeK8sJSON(w, http.StatusCreated, &corev1.Event{
						TypeMeta: metav1.TypeMeta{APIVersion: "v1", Kind: "Event"},
					})
					return
				}
			}
		}
	}
	if len(parts) >= 3 && parts[0] == "apis" {
		group, ver := parts[1], parts[2]
		if group == "batch" && ver == "v1" && len(parts) >= 6 && parts[3] == "namespaces" && parts[5] == "jobs" {
			s.handleJobs(ctx, w, r, parts[4], parts[6:])
			return
		}
		if group == "hibernaut.gke.io" && len(parts) >= 6 && parts[3] == "namespaces" && parts[5] == "hibernauts" {
			s.handleHibernauts(ctx, w, r, parts[4], parts[6:])
			return
		}
		if group == "kueue.x-k8s.io" && (parts[len(parts)-1] == "workloads") && r.Method == http.MethodGet {
			s.recordList("workloads")
			if !s.sleepLatency(ctx, s.lat.Tail) {
				return
			}
			writeFakeK8sJSON(w, http.StatusOK, map[string]any{
				"apiVersion": group + "/" + ver,
				"kind":       "WorkloadList",
				"metadata":   map[string]any{"resourceVersion": "1"},
				"items":      []any{},
			})
			return
		}
	}
	writeFakeK8sStatus(w, http.StatusNotFound, metav1.StatusReasonNotFound, "not found: "+r.URL.Path)
}

func (s *fakeGangAPIServer) handleNodes(ctx context.Context, w http.ResponseWriter, r *http.Request, restParts []string) {
	if r.Method != http.MethodGet {
		writeFakeK8sStatus(w, http.StatusMethodNotAllowed, metav1.StatusReasonMethodNotAllowed, "unsupported")
		return
	}
	if len(restParts) == 0 {
		s.recordList("nodes")
		if !s.sleepLatency(ctx, s.lat.Tail) {
			return
		}
		s.mu.RLock()
		items := make([]corev1.Node, 0, len(s.nodes))
		for _, n := range s.nodes {
			items = append(items, *n.DeepCopy())
		}
		rv := strconv.FormatUint(s.rv, 10)
		s.mu.RUnlock()
		writeFakeK8sJSON(w, http.StatusOK, &corev1.NodeList{
			TypeMeta: metav1.TypeMeta{APIVersion: "v1", Kind: "NodeList"},
			ListMeta: metav1.ListMeta{ResourceVersion: rv},
			Items:    items,
		})
		return
	}
	if !s.sleepLatency(ctx, s.lat.Get) {
		return
	}
	s.mu.RLock()
	n := s.nodes[restParts[0]]
	var cp *corev1.Node
	if n != nil {
		cp = n.DeepCopy()
	}
	s.mu.RUnlock()
	if cp == nil {
		writeFakeK8sStatus(w, http.StatusNotFound, metav1.StatusReasonNotFound, "node not found")
		return
	}
	writeFakeK8sJSON(w, http.StatusOK, cp)
}

func (s *fakeGangAPIServer) handleJobs(ctx context.Context, w http.ResponseWriter, r *http.Request, ns string, restParts []string) {
	if r.Method != http.MethodGet {
		writeFakeK8sStatus(w, http.StatusMethodNotAllowed, metav1.StatusReasonMethodNotAllowed, "unsupported")
		return
	}
	if len(restParts) == 0 {
		s.recordList("jobs")
		if !s.sleepLatency(ctx, s.lat.Tail) {
			return
		}
		s.mu.RLock()
		var items []batchv1.Job
		for _, j := range s.jobs {
			if j.Namespace == ns {
				items = append(items, *j.DeepCopy())
			}
		}
		rv := strconv.FormatUint(s.rv, 10)
		s.mu.RUnlock()
		writeFakeK8sJSON(w, http.StatusOK, &batchv1.JobList{
			TypeMeta: metav1.TypeMeta{APIVersion: "batch/v1", Kind: "JobList"},
			ListMeta: metav1.ListMeta{ResourceVersion: rv},
			Items:    items,
		})
		return
	}
	if !s.sleepLatency(ctx, s.lat.Get) {
		return
	}
	s.mu.RLock()
	j := s.jobs[ns+"/"+restParts[0]]
	var cp *batchv1.Job
	if j != nil {
		cp = j.DeepCopy()
	}
	s.mu.RUnlock()
	if cp == nil {
		writeFakeK8sStatus(w, http.StatusNotFound, metav1.StatusReasonNotFound, "job not found")
		return
	}
	writeFakeK8sJSON(w, http.StatusOK, cp)
}

func (s *fakeGangAPIServer) handleHibernauts(ctx context.Context, w http.ResponseWriter, r *http.Request, ns string, restParts []string) {
	if len(restParts) == 0 {
		if r.Method == http.MethodGet {
			s.recordList("hibernauts")
			if !s.sleepLatency(ctx, s.lat.Tail) {
				return
			}
			writeFakeK8sJSON(w, http.StatusOK, map[string]any{
				"apiVersion": "hibernaut.gke.io/v1alpha1",
				"kind":       "HibernautList",
				"metadata":   map[string]any{"resourceVersion": "1"},
				"items":      []any{},
			})
			return
		}
		if r.Method == http.MethodPost {
			var u unstructured.Unstructured
			if err := json.NewDecoder(r.Body).Decode(&u); err != nil {
				writeFakeK8sStatus(w, http.StatusBadRequest, metav1.StatusReasonBadRequest, err.Error())
				return
			}
			if !s.sleepLatency(ctx, s.lat.Write) {
				return
			}
			u.SetNamespace(ns)
			s.mu.Lock()
			key := ns + "/" + u.GetName()
			if _, exists := s.hibernauts[key]; exists {
				s.mu.Unlock()
				writeFakeK8sStatus(w, http.StatusConflict, metav1.StatusReasonAlreadyExists, "already exists")
				return
			}
			u.SetResourceVersion(s.nextRVLocked())
			s.hibernauts[key] = u.DeepCopy()
			s.mu.Unlock()
			writeFakeK8sJSON(w, http.StatusCreated, &u)
			return
		}
	}
	key := ns + "/" + restParts[0]
	switch r.Method {
	case http.MethodGet:
		if !s.sleepLatency(ctx, s.lat.Get) {
			return
		}
		s.mu.RLock()
		u := s.hibernauts[key]
		var cp *unstructured.Unstructured
		if u != nil {
			cp = u.DeepCopy()
		}
		s.mu.RUnlock()
		if cp == nil {
			writeFakeK8sStatus(w, http.StatusNotFound, metav1.StatusReasonNotFound, "hibernaut not found")
			return
		}
		writeFakeK8sJSON(w, http.StatusOK, cp)
	case http.MethodPut:
		var u unstructured.Unstructured
		if err := json.NewDecoder(r.Body).Decode(&u); err != nil {
			writeFakeK8sStatus(w, http.StatusBadRequest, metav1.StatusReasonBadRequest, err.Error())
			return
		}
		if !s.sleepLatency(ctx, s.lat.Write) {
			return
		}
		s.mu.Lock()
		cur := s.hibernauts[key]
		if cur == nil {
			s.mu.Unlock()
			writeFakeK8sStatus(w, http.StatusNotFound, metav1.StatusReasonNotFound, "hibernaut not found")
			return
		}
		if u.GetResourceVersion() != "" && u.GetResourceVersion() != cur.GetResourceVersion() {
			s.mu.Unlock()
			writeFakeK8sStatus(w, http.StatusConflict, metav1.StatusReasonConflict, "resourceVersion conflict")
			return
		}
		u.SetNamespace(ns)
		u.SetResourceVersion(s.nextRVLocked())
		s.hibernauts[key] = u.DeepCopy()
		s.mu.Unlock()
		writeFakeK8sJSON(w, http.StatusOK, &u)
	default:
		writeFakeK8sStatus(w, http.StatusMethodNotAllowed, metav1.StatusReasonMethodNotAllowed, "unsupported")
	}
}

func (s *fakeGangAPIServer) handleConfigMaps(ctx context.Context, w http.ResponseWriter, r *http.Request, ns string, restParts []string) {
	if len(restParts) == 0 {
		if r.Method == http.MethodGet {
			sel := labels.Everything()
			if rawSel := r.URL.Query().Get("labelSelector"); rawSel != "" {
				if parsed, err := labels.Parse(rawSel); err == nil {
					sel = parsed
				}
			}
			if r.URL.Query().Get("watch") == "true" {
				s.serveConfigMapWatch(ctx, w, r, ns, sel)
				return
			}
			s.recordList("configmaps")
			if !s.sleepLatency(ctx, s.lat.Tail) {
				return
			}
			s.mu.RLock()
			var items []corev1.ConfigMap
			for _, cm := range s.configMaps {
				if cm.Namespace == ns && sel.Matches(labels.Set(cm.Labels)) {
					items = append(items, *cm.DeepCopy())
				}
			}
			rv := strconv.FormatUint(s.rv, 10)
			s.mu.RUnlock()
			writeFakeK8sJSON(w, http.StatusOK, &corev1.ConfigMapList{
				TypeMeta: metav1.TypeMeta{APIVersion: "v1", Kind: "ConfigMapList"},
				ListMeta: metav1.ListMeta{ResourceVersion: rv},
				Items:    items,
			})
			return
		}
		if r.Method == http.MethodPost {
			var cm corev1.ConfigMap
			if err := json.NewDecoder(r.Body).Decode(&cm); err != nil {
				writeFakeK8sStatus(w, http.StatusBadRequest, metav1.StatusReasonBadRequest, err.Error())
				return
			}
			if !s.sleepLatency(ctx, s.lat.Write) {
				return
			}
			if fakeCMDataBytes(&cm) > gangScaleGateMaxCMBytes {
				writeFakeK8sStatus(w, http.StatusUnprocessableEntity, metav1.StatusReasonInvalid, "configmap exceeds 1 MiB")
				return
			}
			cm.Namespace = ns
			cm.TypeMeta = metav1.TypeMeta{APIVersion: "v1", Kind: "ConfigMap"}
			key := ns + "/" + cm.Name
			s.mu.Lock()
			if _, exists := s.configMaps[key]; exists {
				s.mu.Unlock()
				if s.counting.Load() && strings.HasPrefix(cm.Name, gang.StateShardPrefix) {
					s.shardConflicts.Add(1)
				}
				writeFakeK8sStatus(w, http.StatusConflict, metav1.StatusReasonAlreadyExists, "already exists")
				return
			}
			if cm.UID == "" {
				cm.UID = types.UID("cm-uid-" + ns + "-" + cm.Name)
			}
			cm.ResourceVersion = s.nextRVLocked()
			cp := cm.DeepCopy()
			s.configMaps[key] = cp
			s.broadcastCMLocked("ADDED", cp)
			s.mu.Unlock()
			if strings.HasPrefix(cm.Name, gang.StateShardPrefix) {
				if s.counting.Load() {
					s.shardWrites.Add(1)
				}
				s.recordShardSize(cp)
			}
			writeFakeK8sJSON(w, http.StatusCreated, cp)
			return
		}
	}
	name := restParts[0]
	key := ns + "/" + name
	switch r.Method {
	case http.MethodGet:
		if !s.sleepLatency(ctx, s.lat.Get) {
			return
		}
		s.mu.RLock()
		cm := s.configMaps[key]
		var cp *corev1.ConfigMap
		if cm != nil {
			cp = cm.DeepCopy()
		}
		s.mu.RUnlock()
		if cp == nil {
			writeFakeK8sStatus(w, http.StatusNotFound, metav1.StatusReasonNotFound, "configmap not found")
			return
		}
		writeFakeK8sJSON(w, http.StatusOK, cp)
	case http.MethodPut:
		var cm corev1.ConfigMap
		if err := json.NewDecoder(r.Body).Decode(&cm); err != nil {
			writeFakeK8sStatus(w, http.StatusBadRequest, metav1.StatusReasonBadRequest, err.Error())
			return
		}
		if !s.sleepLatency(ctx, s.lat.Write) {
			return
		}
		if fakeCMDataBytes(&cm) > gangScaleGateMaxCMBytes {
			writeFakeK8sStatus(w, http.StatusUnprocessableEntity, metav1.StatusReasonInvalid, "configmap exceeds 1 MiB")
			return
		}
		cm.Namespace = ns
		cm.Name = name
		cm.TypeMeta = metav1.TypeMeta{APIVersion: "v1", Kind: "ConfigMap"}
		s.mu.Lock()
		cur := s.configMaps[key]
		if cur == nil {
			s.mu.Unlock()
			writeFakeK8sStatus(w, http.StatusNotFound, metav1.StatusReasonNotFound, "configmap not found")
			return
		}
		if cm.ResourceVersion != cur.ResourceVersion {
			s.mu.Unlock()
			if s.counting.Load() && strings.HasPrefix(name, gang.StateShardPrefix) {
				s.shardConflicts.Add(1)
			}
			writeFakeK8sStatus(w, http.StatusConflict, metav1.StatusReasonConflict, "configmap resourceVersion conflict")
			return
		}
		cm.UID = cur.UID
		cm.ResourceVersion = s.nextRVLocked()
		cp := cm.DeepCopy()
		s.configMaps[key] = cp
		s.broadcastCMLocked("MODIFIED", cp)
		s.mu.Unlock()
		if strings.HasPrefix(name, gang.StateShardPrefix) {
			if s.counting.Load() {
				s.shardWrites.Add(1)
			}
			s.recordShardSize(cp)
		}
		writeFakeK8sJSON(w, http.StatusOK, cp)
	default:
		writeFakeK8sStatus(w, http.StatusMethodNotAllowed, metav1.StatusReasonMethodNotAllowed, "unsupported")
	}
}

func (s *fakeGangAPIServer) serveConfigMapWatch(ctx context.Context, w http.ResponseWriter, r *http.Request, ns string, sel labels.Selector) {
	flusher, ok := w.(http.Flusher)
	if !ok {
		writeFakeK8sStatus(w, http.StatusInternalServerError, metav1.StatusReasonInternalError, "streaming unsupported")
		return
	}
	sendInitial := r.URL.Query().Get("sendInitialEvents") == "true"
	sinceRV, _ := strconv.ParseUint(r.URL.Query().Get("resourceVersion"), 10, 64)
	watcher := &fakeCMWatcher{ns: ns, sel: sel, ch: make(chan fakeCMWatchEvent, 256)}
	s.mu.Lock()
	s.watchers[watcher] = struct{}{}
	var initial []*corev1.ConfigMap
	for _, cm := range s.configMaps {
		if cm.Namespace != ns || !sel.Matches(labels.Set(cm.Labels)) {
			continue
		}
		cmRV, _ := strconv.ParseUint(cm.ResourceVersion, 10, 64)
		if sendInitial || (sinceRV > 0 && cmRV > sinceRV) {
			initial = append(initial, cm.DeepCopy())
		}
	}
	curRV := strconv.FormatUint(s.rv, 10)
	s.mu.Unlock()
	defer func() {
		s.mu.Lock()
		delete(s.watchers, watcher)
		s.mu.Unlock()
	}()

	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(http.StatusOK)
	enc := json.NewEncoder(w)
	for _, cm := range initial {
		evType := "MODIFIED"
		if sendInitial {
			evType = "ADDED"
		}
		_ = enc.Encode(map[string]any{"type": evType, "object": cm})
	}
	if sendInitial {
		_ = enc.Encode(map[string]any{
			"type": "BOOKMARK",
			"object": &corev1.ConfigMap{
				TypeMeta: metav1.TypeMeta{APIVersion: "v1", Kind: "ConfigMap"},
				ObjectMeta: metav1.ObjectMeta{
					ResourceVersion: curRV,
					Annotations:     map[string]string{"k8s.io/initial-events-end": "true"},
				},
			},
		})
	}
	flusher.Flush()

	for {
		select {
		case ev := <-watcher.ch:
			if err := enc.Encode(map[string]any{"type": ev.typ, "object": ev.cm}); err != nil {
				return
			}
			flusher.Flush()
		case <-ctx.Done():
			return
		case <-s.closeCh:
			return
		}
	}
}

func (s *fakeGangAPIServer) handlePods(ctx context.Context, w http.ResponseWriter, r *http.Request, ns string, restParts []string) {
	if r.Method == http.MethodPatch {
		s.podPatches.Add(1)
		writeFakeK8sStatus(w, http.StatusForbidden, metav1.StatusReasonForbidden, "pod patch verb forbidden")
		return
	}
	if len(restParts) == 0 {
		if r.Method == http.MethodGet {
			s.recordList("pods")
			if !s.sleepLatency(ctx, s.lat.Tail) {
				return
			}
			s.mu.RLock()
			var items []corev1.Pod
			for _, p := range s.pods {
				if p.Namespace == ns {
					items = append(items, *p.DeepCopy())
				}
			}
			rv := strconv.FormatUint(s.rv, 10)
			s.mu.RUnlock()
			writeFakeK8sJSON(w, http.StatusOK, &corev1.PodList{
				TypeMeta: metav1.TypeMeta{APIVersion: "v1", Kind: "PodList"},
				ListMeta: metav1.ListMeta{ResourceVersion: rv},
				Items:    items,
			})
			return
		}
		writeFakeK8sStatus(w, http.StatusMethodNotAllowed, metav1.StatusReasonMethodNotAllowed, "unsupported")
		return
	}
	name := restParts[0]
	key := ns + "/" + name
	switch r.Method {
	case http.MethodGet:
		if s.counting.Load() {
			s.podGets.Add(1)
		}
		if !s.sleepLatency(ctx, s.lat.Get) {
			return
		}
		s.mu.RLock()
		p := s.pods[key]
		var cp *corev1.Pod
		if p != nil {
			cp = p.DeepCopy()
		}
		s.mu.RUnlock()
		if cp == nil {
			writeFakeK8sStatus(w, http.StatusNotFound, metav1.StatusReasonNotFound, "pod not found")
			return
		}
		writeFakeK8sJSON(w, http.StatusOK, cp)
	case http.MethodPut:
		var p corev1.Pod
		if err := json.NewDecoder(r.Body).Decode(&p); err != nil {
			writeFakeK8sStatus(w, http.StatusBadRequest, metav1.StatusReasonBadRequest, err.Error())
			return
		}
		if !s.sleepLatency(ctx, s.lat.Write) {
			return
		}
		p.Namespace = ns
		p.Name = name
		p.TypeMeta = metav1.TypeMeta{APIVersion: "v1", Kind: "Pod"}
		s.mu.Lock()
		cur := s.pods[key]
		if cur == nil {
			s.mu.Unlock()
			writeFakeK8sStatus(w, http.StatusNotFound, metav1.StatusReasonNotFound, "pod not found")
			return
		}
		if p.ResourceVersion != cur.ResourceVersion {
			s.mu.Unlock()
			if s.counting.Load() {
				s.podConflicts.Add(1)
			}
			writeFakeK8sStatus(w, http.StatusConflict, metav1.StatusReasonConflict, "pod resourceVersion conflict")
			return
		}
		p.UID = cur.UID
		p.ResourceVersion = s.nextRVLocked()
		cp := p.DeepCopy()
		s.pods[key] = cp
		cb := s.onPodWrite
		s.signalPodLocked()
		s.mu.Unlock()
		if s.counting.Load() {
			s.podWrites.Add(1)
			if strings.HasPrefix(name, s.primaryPrefix) {
				s.primaryPodWrites.Add(1)
			}
		}
		if cb != nil {
			cb(cp.DeepCopy(), false)
		}
		writeFakeK8sJSON(w, http.StatusOK, cp)
	case http.MethodDelete:
		if !s.sleepLatency(ctx, s.lat.Write) {
			return
		}
		s.mu.Lock()
		cur := s.pods[key]
		if cur == nil {
			s.mu.Unlock()
			writeFakeK8sStatus(w, http.StatusNotFound, metav1.StatusReasonNotFound, "pod not found")
			return
		}
		now := metav1.Now()
		cp := cur.DeepCopy()
		cp.DeletionTimestamp = &now
		cp.ResourceVersion = s.nextRVLocked()
		s.pods[key] = cp
		cb := s.onPodWrite
		s.signalPodLocked()
		s.mu.Unlock()
		if cb != nil {
			cb(cp.DeepCopy(), false)
		}
		writeFakeK8sJSON(w, http.StatusOK, cp)
	default:
		writeFakeK8sStatus(w, http.StatusMethodNotAllowed, metav1.StatusReasonMethodNotAllowed, "unsupported")
	}
}

func findSameShardGangUIDs(targetShard, count int, prefix string) []types.UID {
	out := make([]types.UID, 0, count)
	for i := 0; len(out) < count; i++ {
		uid := types.UID(fmt.Sprintf("%s-%04d", prefix, i))
		if gang.ShardIndex(uid) == targetShard {
			out = append(out, uid)
		}
	}
	return out
}

func makeScaleGateFullPod(
	ns, jobName string,
	jobUID types.UID,
	size, idx int,
	vipCIDR netip.Prefix,
	aliases []corev1.HostAlias,
	podUID types.UID,
	podName, nodeName, podIP, migName string,
	rec *gang.Record,
	restoreSnap string,
) *corev1.Pod {
	vip, _ := gang.MemberVIP(vipCIDR, idx)
	dir, _ := gang.DirectiveFor(rec, idx)
	dirRaw, _ := json.Marshal(dir)
	envs := make([]corev1.EnvVar, 0, 24)
	for e := 0; e < 24; e++ {
		envs = append(envs, corev1.EnvVar{
			Name:  fmt.Sprintf("TRAIN_CONFIG_VAR_%02d", e),
			Value: fmt.Sprintf("value-%02d-%s", e, strings.Repeat("x", 64)),
		})
	}
	anns := map[string]string{
		"hibernaut.gke.io/injected":                  "true",
		gang.AnnMultiNode:                            "true",
		gang.AnnGangMode:                             gang.ModeFullGang,
		gang.AnnGangID:                               string(jobUID),
		gang.AnnGangIndex:                            strconv.Itoa(idx),
		gang.AnnGangSize:                             strconv.Itoa(size),
		gang.AnnGangVIP:                              vip.String(),
		gang.AnnGangGen:                              strconv.FormatUint(rec.Gen, 10),
		gang.AnnGangDirective:                        string(dirRaw),
		workload.AnnotationMigrationName:             migName,
		"batch.kubernetes.io/job-completion-index":   strconv.Itoa(idx),
		"example.com/workload-metadata-padding-blob": strings.Repeat("m", 4096),
	}
	if restoreSnap != "" {
		anns[annRestoreFrom] = restoreSnap
	}
	return &corev1.Pod{
		TypeMeta: metav1.TypeMeta{APIVersion: "v1", Kind: "Pod"},
		ObjectMeta: metav1.ObjectMeta{
			Name:      podName,
			Namespace: ns,
			UID:       podUID,
			Labels: map[string]string{
				labelEnabled:                               "true",
				"batch.kubernetes.io/job-name":             jobName,
				"batch.kubernetes.io/job-completion-index": strconv.Itoa(idx),
				workload.LabelMigration:                    migName,
			},
			Annotations: anns,
			OwnerReferences: []metav1.OwnerReference{{
				APIVersion:         "batch/v1",
				Kind:               "Job",
				Name:               jobName,
				UID:                jobUID,
				Controller:         ptr.To(true),
				BlockOwnerDeletion: ptr.To(true),
			}},
		},
		Spec: corev1.PodSpec{
			NodeName:                      nodeName,
			RestartPolicy:                 corev1.RestartPolicyNever,
			Subdomain:                     jobName + "-svc",
			TerminationGracePeriodSeconds: ptr.To(int64(300)),
			HostAliases:                   aliases,
			Containers: []corev1.Container{{
				Name:  "trainer",
				Image: "example.invalid/trainer:v1",
				Env:   envs,
				Resources: corev1.ResourceRequirements{
					Requests: corev1.ResourceList{
						corev1.ResourceCPU:    resource.MustParse("4"),
						corev1.ResourceMemory: resource.MustParse("16Gi"),
					},
				},
				VolumeMounts: []corev1.VolumeMount{
					{Name: gang.VolumeName, MountPath: gang.MountPath, ReadOnly: true},
					{Name: "dshm", MountPath: "/dev/shm"},
				},
			}},
			Volumes: []corev1.Volume{
				{Name: gang.VolumeName, VolumeSource: corev1.VolumeSource{EmptyDir: &corev1.EmptyDirVolumeSource{Medium: corev1.StorageMediumMemory}}},
				{Name: "dshm", VolumeSource: corev1.VolumeSource{EmptyDir: &corev1.EmptyDirVolumeSource{Medium: corev1.StorageMediumMemory}}},
			},
			Tolerations: []corev1.Toleration{
				{Key: "cloud.google.com/gke-spot", Operator: corev1.TolerationOpEqual, Value: "true", Effect: corev1.TaintEffectNoSchedule},
			},
		},
		Status: corev1.PodStatus{
			Phase:  corev1.PodRunning,
			PodIP:  podIP,
			PodIPs: []corev1.PodIP{{IP: podIP}},
			Conditions: []corev1.PodCondition{
				{Type: corev1.PodScheduled, Status: corev1.ConditionTrue},
				{Type: corev1.PodReady, Status: corev1.ConditionTrue},
			},
		},
	}
}

func makeScaleGateJob(ns, name string, uid types.UID, size int) *batchv1.Job {
	return &batchv1.Job{
		TypeMeta: metav1.TypeMeta{APIVersion: "batch/v1", Kind: "Job"},
		ObjectMeta: metav1.ObjectMeta{
			Name:      name,
			Namespace: ns,
			UID:       uid,
			Annotations: map[string]string{
				gang.AnnMultiNode: "true",
				gang.AnnGangMode:  gang.ModeFullGang,
			},
		},
		Spec: batchv1.JobSpec{
			Completions:    ptr.To(int32(size)),
			Parallelism:    ptr.To(int32(size)),
			CompletionMode: ptr.To(batchv1.IndexedCompletion),
			Template: corev1.PodTemplateSpec{
				ObjectMeta: metav1.ObjectMeta{
					Labels: map[string]string{labelEnabled: "true"},
					Annotations: map[string]string{
						gang.AnnMultiNode: "true",
						gang.AnnGangMode:  gang.ModeFullGang,
					},
				},
				Spec: corev1.PodSpec{
					RestartPolicy: corev1.RestartPolicyNever,
					Subdomain:     name + "-svc",
					Containers:    []corev1.Container{{Name: "trainer", Image: "example.invalid/trainer:v1"}},
				},
			},
		},
	}
}

func makeScaleGateHibernaut(ns, name, jobName string, jobUID types.UID) *unstructured.Unstructured {
	return &unstructured.Unstructured{Object: map[string]any{
		"apiVersion": "hibernaut.gke.io/v1alpha1",
		"kind":       "Hibernaut",
		"metadata": map[string]any{
			"name":      name,
			"namespace": ns,
			"uid":       "sm-uid-" + name,
			"ownerReferences": []any{map[string]any{
				"apiVersion": "batch/v1",
				"kind":       "Job",
				"name":       jobName,
				"uid":        string(jobUID),
				"controller": true,
			}},
		},
		"spec": map[string]any{
			"workloadKind": "Job",
			"workloadName": jobName,
		},
		"status": map[string]any{
			"phase": "Running",
		},
	}}
}

type scaleGateGang struct {
	id       types.UID
	name     string
	ns       string
	size     int
	ipOctet  int
	vipCIDR  netip.Prefix
	aliases  []corev1.HostAlias
	podNames []string
	podUIDs  []string
	nodes    []string
	migNames []string
	rec      *gang.Record
}

func buildScaleGateReplica(
	tb testing.TB,
	baseURL string,
	name string,
	isLeader bool,
	vipCIDR netip.Prefix,
	nowFn func() time.Time,
	podIdx, disownedIdx, jobIdx, nodeIdx, hibIdx, kwIdx cache.Indexer,
) *Controller {
	tb.Helper()
	newBase := func() *rest.Config {
		return &rest.Config{
			Host: baseURL,
			ContentConfig: rest.ContentConfig{
				ContentType: "application/json",
			},
			Transport: &http.Transport{
				MaxIdleConns:        512,
				MaxIdleConnsPerHost: 512,
				IdleConnTimeout:     30 * time.Second,
			},
		}
	}
	ctrlCfg := newBase()
	configureControllerRestConfig(ctrlCfg)
	whCfg := newBase()
	configureWebhookRestConfig(whCfg)
	gangCfg := newBase()
	configureGangRestConfig(gangCfg)

	cs, err := kubernetes.NewForConfig(ctrlCfg)
	if err != nil {
		tb.Fatalf("new controller clientset: %v", err)
	}
	dc, err := dynamic.NewForConfig(ctrlCfg)
	if err != nil {
		tb.Fatalf("new controller dyn client: %v", err)
	}
	whCS, err := kubernetes.NewForConfig(whCfg)
	if err != nil {
		tb.Fatalf("new webhook clientset: %v", err)
	}
	whDC, err := dynamic.NewForConfig(whCfg)
	if err != nil {
		tb.Fatalf("new webhook dyn client: %v", err)
	}
	gangCS, err := kubernetes.NewForConfig(gangCfg)
	if err != nil {
		tb.Fatalf("new gang clientset: %v", err)
	}
	gangDC, err := dynamic.NewForConfig(gangCfg)
	if err != nil {
		tb.Fatalf("new gang dyn client: %v", err)
	}

	alwaysSynced := func() bool { return true }
	c := &Controller{
		clientset:         cs,
		dynClient:         dc,
		webhookClientset:  whCS,
		webhookDynClient:  whDC,
		gangClientset:     gangCS,
		gangDynClient:     gangDC,
		podNamespace:      "hibernaut-system",
		podName:           name,
		initImage:         "example.invalid/hibernaut:test",
		nowFn:             nowFn,
		multiNodeWarned:   make(map[string]time.Time),
		unsupportedWarned: make(map[string]time.Time),
		rateLimitedWarned: make(map[string]time.Time),
		log:               logr.Discard(),
		gang: &gangController{
			enabled:        true,
			vipCIDR:        vipCIDR,
			registry:       gang.NewDefaultRegistry(),
			pinCacheTTL:    gangPinCacheNegativeDefaultTTL,
			pinCachePosTTL: gangPinCachePositiveDefaultTTL,
			pinCacheErrTTL: gangPinCacheErrorDefaultTTL,
		},
	}
	c.leaderElectionEnabled.Store(true)
	c.isLeader.Store(isLeader)
	if isLeader {
		c.podLister = corelisters.NewPodLister(podIdx)
		c.podIndexer = podIdx
		c.podInformerSynced = alwaysSynced
		c.disownedPodLister = corelisters.NewPodLister(disownedIdx)
		c.disownedPodIndexer = disownedIdx
		c.disownedPodInformerSynced = alwaysSynced
		c.jobLister = batchlisters.NewJobLister(jobIdx)
		c.jobInformerSynced = alwaysSynced
		c.nodeLister = corelisters.NewNodeLister(nodeIdx)
		c.nodeInformerSynced = alwaysSynced
		c.hibernautLister = cache.NewGenericLister(hibIdx, schema.GroupResource{Group: "hibernaut.gke.io", Resource: "hibernauts"})
		c.hibernautInformerSynced = alwaysSynced
		c.kueueWorkloadLister = cache.NewGenericLister(kwIdx, schema.GroupResource{Group: "kueue.x-k8s.io", Resource: "workloads"})
		c.kueueWorkloadInformerSynced = alwaysSynced
		c.informersSynced.Store(true)
	} else {
		c.standbyPodIndexer = podIdx
		c.standbyPodInformerSynced = alwaysSynced
		c.standbyDisownedPodIndexer = disownedIdx
		c.standbyDisownedPodInformerSynced = alwaysSynced
		c.standbyJobLister = batchlisters.NewJobLister(jobIdx)
		c.standbyJobInformerSynced = alwaysSynced
		c.standbyNodeLister = corelisters.NewNodeLister(nodeIdx)
		c.standbyNodeInformerSynced = alwaysSynced
		c.standbyHibernautLister = cache.NewGenericLister(hibIdx, schema.GroupResource{Group: "hibernaut.gke.io", Resource: "hibernauts"})
		c.standbyHibernautInformerSynced = alwaysSynced
	}
	return c
}

func sendScaleGateAction(ctx context.Context, c *Controller, action, node string, payload any) (int, gang.RPCResponse, string) {
	raw, _ := json.Marshal(payload)
	var (
		code   int
		resp   gang.RPCResponse
		errMsg string
	)
	for attempt := 0; attempt < 16; attempt++ {
		c.handleGangAgentAction(ctx, action, node, raw, func(sc int, r any, msg string, _ bool) {
			code = sc
			if rr, ok := r.(gang.RPCResponse); ok {
				resp = rr
			}
			errMsg = msg
		})
		if code != http.StatusServiceUnavailable || ctx.Err() != nil {
			return code, resp, errMsg
		}
		delay := 25 * time.Millisecond
		if resp.RetryAfterMs > 0 && resp.RetryAfterMs < 100 {
			delay = time.Duration(resp.RetryAfterMs) * time.Millisecond
		}
		t := time.NewTimer(delay)
		select {
		case <-t.C:
		case <-ctx.Done():
			t.Stop()
			return code, resp, errMsg
		}
	}
	return code, resp, errMsg
}

type gangScaleGateReport struct {
	n                 int
	completed         bool
	failStage         string
	barrierDurs       map[string]time.Duration
	barrierP50        time.Duration
	barrierP99        time.Duration
	rpcP99            time.Duration
	webhookP50        time.Duration
	webhookP99        time.Duration
	webhookSamples    int
	webhookAllowed    int
	webhookRejected   int
	webhookRejectMsg  string
	contendersTotal   int
	contendersDone    int
	contenderErrCount int
	contenderFirstErr string
	primaryPodWrites  int64
	totalPodWrites    int64
	podConflicts      int64
	podGets           int64
	podPatches        int64
	shardWrites       int64
	shardConflicts    int64
	maxShardBytes     int64
	liveLists         int64
	listBreakdown     string
	rssBytes          int64
	peakRSSBytes      int64
	hwmRSSBytes       int64
	hasRSS            bool
	heapAllocBytes    uint64
}

func runGangScaleGateRung(tb testing.TB, n int, lat gangScaleGateLatency) gangScaleGateReport {
	tb.Helper()
	const ns = "ml"
	vipCIDR := netip.MustParsePrefix(gang.DefaultVIPCIDR)
	primaryName := fmt.Sprintf("pg-%d", n)
	api := newFakeGangAPIServer(tb, lat, primaryName+"-")

	nowBase := time.Now().UTC()
	nowFn := func() time.Time { return time.Now().UTC() }

	podIdx := cache.NewIndexer(cache.MetaNamespaceKeyFunc, cache.Indexers{
		cache.NamespaceIndex:  cache.MetaNamespaceIndexFunc,
		podByMigrationIndex:   podMigrationIndexFunc,
		podByRestoreFromIndex: podRestoreFromIndexFunc,
	})
	disownedIdx := cache.NewIndexer(cache.MetaNamespaceKeyFunc, cache.Indexers{
		cache.NamespaceIndex:  cache.MetaNamespaceIndexFunc,
		podByMigrationIndex:   podMigrationIndexFunc,
		podByRestoreFromIndex: podRestoreFromIndexFunc,
	})
	jobIdx := cache.NewIndexer(cache.MetaNamespaceKeyFunc, cache.Indexers{cache.NamespaceIndex: cache.MetaNamespaceIndexFunc})
	nodeIdx := cache.NewIndexer(cache.MetaNamespaceKeyFunc, cache.Indexers{})
	hibIdx := cache.NewIndexer(cache.MetaNamespaceKeyFunc, cache.Indexers{cache.NamespaceIndex: cache.MetaNamespaceIndexFunc})
	kwIdx := cache.NewIndexer(cache.MetaNamespaceKeyFunc, cache.Indexers{cache.NamespaceIndex: cache.MetaNamespaceIndexFunc})

	leader := buildScaleGateReplica(tb, api.srv.URL, "ctrl-0", true, vipCIDR, nowFn, podIdx, disownedIdx, jobIdx, nodeIdx, hibIdx, kwIdx)
	standby := buildScaleGateReplica(tb, api.srv.URL, "ctrl-1", false, vipCIDR, nowFn, podIdx, disownedIdx, jobIdx, nodeIdx, hibIdx, kwIdx)
	replicas := []*Controller{leader, standby}

	api.mu.Lock()
	api.onPodWrite = func(pod *corev1.Pod, deleted bool) {
		if deleted {
			_ = podIdx.Delete(pod)
			return
		}
		_ = podIdx.Update(leader.slimPodForCache(pod))
	}
	api.mu.Unlock()

	// Seed shard 0 with a stable UID for cluster-ID resolution.
	api.seedConfigMap(&corev1.ConfigMap{
		ObjectMeta: metav1.ObjectMeta{
			Name:      gang.StateShardPrefix + "0",
			Namespace: "hibernaut-system",
			UID:       "cluster-shard0-uid",
			Labels: map[string]string{
				"app.kubernetes.io/part-of":   "gke-hibernaut",
				"app.kubernetes.io/component": "gang-state",
			},
		},
		Data: map[string]string{},
	})

	const targetShard = 3
	uids := findSameShardGangUIDs(targetShard, 1+gangScaleGateContenders, fmt.Sprintf("gang-%d", n))
	shardData := make(map[string]string, len(uids))

	seedGang := func(uid types.UID, name string, size, ipOctet int) *scaleGateGang {
		job := makeScaleGateJob(ns, name, uid, size)
		api.seedJob(job)
		_ = jobIdx.Add(job)
		aliases, err := gang.BuildHostAliases(size, vipCIDR, func(i int) []string {
			return gang.IndexedJobHostnames(name, name+"-svc", ns, gang.DefaultClusterDomain, i)
		})
		if err != nil {
			tb.Fatalf("build host aliases: %v", err)
		}
		spec := &gang.Spec{
			ID:           uid,
			RootUID:      uid,
			WKey:         ns + "/job/" + name,
			Namespace:    ns,
			RootKind:     workload.KindJob,
			RootName:     name,
			Size:         size,
			SurvivorHold: true,
		}
		rec := gang.NewRecord(spec, vipCIDR.String(), gang.ModeFullGang, gang.DefaultHoldTimeout, "fp-"+name, false, nowBase)
		rec.Phase = gang.PhaseRunning
		rec.FormingDeadlineUnix = 0
		rec.LastReason = "all members ready"
		sg := &scaleGateGang{
			id:       uid,
			name:     name,
			ns:       ns,
			size:     size,
			ipOctet:  ipOctet,
			vipCIDR:  vipCIDR,
			aliases:  aliases,
			podNames: make([]string, size),
			podUIDs:  make([]string, size),
			nodes:    make([]string, size),
			migNames: make([]string, size),
			rec:      rec,
		}
		for i := 0; i < size; i++ {
			nodeName := fmt.Sprintf("node-%d-%d", ipOctet, i)
			cidr := fmt.Sprintf("10.%d.%d.0/24", ipOctet, i)
			podIP := fmt.Sprintf("10.%d.%d.10", ipOctet, i)
			podName := fmt.Sprintf("%s-%d-g1", name, i)
			podUID := fmt.Sprintf("uid-%s-%d-g1", name, i)
			migName := workload.ReplicaMigrationName(workload.KindJob, name, "", 0, i)
			node := &corev1.Node{
				ObjectMeta: metav1.ObjectMeta{Name: nodeName},
				Spec:       corev1.NodeSpec{PodCIDR: cidr, PodCIDRs: []string{cidr}},
			}
			api.seedNode(node)
			_ = nodeIdx.Add(slimNodeForCache(node))
			sm := makeScaleGateHibernaut(ns, migName, name, uid)
			api.seedHibernaut(sm)
			_ = hibIdx.Add(sm)
			sg.podNames[i] = podName
			sg.podUIDs[i] = podUID
			sg.nodes[i] = nodeName
			sg.migNames[i] = migName
			rec.Members[i] = &gang.MemberRecord{
				Index:         i,
				Namespace:     ns,
				PodUID:        podUID,
				PodName:       podName,
				NodeName:      nodeName,
				PodIP:         podIP,
				HibernautName: migName,
				LogicalKey:    ns + "/" + migName,
				State:         gang.MemberReady,
			}
		}
		for i := 0; i < size; i++ {
			pod := makeScaleGateFullPod(ns, name, uid, size, i, vipCIDR, aliases, types.UID(sg.podUIDs[i]), sg.podNames[i], sg.nodes[i], rec.Members[i].PodIP, sg.migNames[i], rec, "")
			api.seedPod(pod)
		}
		raw, err := marshalGangRecord(rec, string(uid))
		if err != nil {
			tb.Fatalf("marshal gang record: %v", err)
		}
		shardData[string(uid)] = string(raw)
		return sg
	}

	primary := seedGang(uids[0], primaryName, n, 100)
	contenders := make([]*scaleGateGang, gangScaleGateContenders)
	for cIdx := 0; cIdx < gangScaleGateContenders; cIdx++ {
		contenders[cIdx] = seedGang(uids[1+cIdx], fmt.Sprintf("cg-%d-%d", n, cIdx), gangScaleGateContenderSize, 110+cIdx)
	}
	api.seedConfigMap(&corev1.ConfigMap{
		ObjectMeta: metav1.ObjectMeta{
			Name:      fmt.Sprintf("%s%d", gang.StateShardPrefix, targetShard),
			Namespace: "hibernaut-system",
			UID:       "cluster-shard3-uid",
			Labels: map[string]string{
				"app.kubernetes.io/part-of":   "gke-hibernaut",
				"app.kubernetes.io/component": "gang-state",
			},
		},
		Data: shardData,
	})

	// Seed single-node opted-in Jobs outside jobIdx so webhook probes exercise live
	// webhookKubeClient and webhookDynamicClient GETs concurrently with gang storms.
	const whProbeCount = 40
	whReqs := make([]*admissionv1.AdmissionRequest, whProbeCount)
	for i := 0; i < whProbeCount; i++ {
		jName := fmt.Sprintf("sn-job-%d", i)
		jUID := types.UID(fmt.Sprintf("sn-uid-%d", i))
		job := &batchv1.Job{
			ObjectMeta: metav1.ObjectMeta{Name: jName, Namespace: ns, UID: jUID},
			Spec: batchv1.JobSpec{
				Completions: ptr.To(int32(1)),
				Parallelism: ptr.To(int32(1)),
				Template: corev1.PodTemplateSpec{
					ObjectMeta: metav1.ObjectMeta{Labels: map[string]string{labelEnabled: "true"}},
					Spec: corev1.PodSpec{
						RestartPolicy: corev1.RestartPolicyNever,
						Containers:    []corev1.Container{{Name: "app", Image: "example.invalid/app:v1"}},
					},
				},
			},
		}
		api.seedJob(job)
		migName := workload.ReplicaMigrationName(workload.KindJob, jName, "", 0, 0)
		sm := makeScaleGateHibernaut(ns, migName, jName, jUID)
		api.seedHibernaut(sm)
		_ = hibIdx.Add(sm)
		pod := &corev1.Pod{
			ObjectMeta: metav1.ObjectMeta{
				GenerateName: jName + "-",
				Namespace:    ns,
				Labels:       map[string]string{labelEnabled: "true", "batch.kubernetes.io/job-name": jName},
				OwnerReferences: []metav1.OwnerReference{{
					APIVersion: "batch/v1", Kind: "Job", Name: jName, UID: jUID, Controller: ptr.To(true),
				}},
			},
			Spec: corev1.PodSpec{
				RestartPolicy: corev1.RestartPolicyNever,
				Containers:    []corev1.Container{{Name: "app", Image: "example.invalid/app:v1"}},
			},
		}
		rawPod, _ := json.Marshal(pod)
		whReqs[i] = &admissionv1.AdmissionRequest{
			UID:       types.UID(fmt.Sprintf("adm-%d", i)),
			Operation: admissionv1.Create,
			Namespace: ns,
			DryRun:    ptr.To(true),
			Object:    k8sruntime.RawExtension{Raw: rawPod},
		}
	}

	loopCtx, cancelLoops := context.WithCancel(context.Background())
	defer cancelLoops()
	leader.startGangLoops(loopCtx)
	standby.startGangLoops(loopCtx)
	syncCtx, cancelSync := context.WithTimeout(loopCtx, 5*time.Second)
	if !leader.waitGangShardInformerSync(syncCtx) || !standby.waitGangShardInformerSync(syncCtx) {
		cancelSync()
		tb.Fatal("gang shard informer failed to sync before scale gate")
	}
	cancelSync()
	if _, err := leader.effectiveGangClusterID(loopCtx); err != nil {
		tb.Fatalf("leader cluster ID init: %v", err)
	}
	if _, err := standby.effectiveGangClusterID(loopCtx); err != nil {
		tb.Fatalf("standby cluster ID init: %v", err)
	}
	time.Sleep(50 * time.Millisecond)

	api.resetAndStartCounting()

	var (
		mu                sync.Mutex
		barrierList       []time.Duration
		barrierMap        = make(map[string]time.Duration)
		rpcDurs           []time.Duration
		whDurs            []time.Duration
		whAllowed         int
		whRejected        int
		whRejectMsg       string
		contenderDone     int
		contenderErrCount int
		contenderFirstErr string
		peakRSS           atomic.Int64
		whSeq             atomic.Int64
	)

	sampleRSS := func() {
		if rss, ok := readProcessRSSBytes(); ok {
			for {
				cur := peakRSS.Load()
				if rss <= cur || peakRSS.CompareAndSwap(cur, rss) {
					break
				}
			}
		}
	}
	sampleRSS()
	rssStop := make(chan struct{})
	var rssWG sync.WaitGroup
	rssWG.Add(1)
	go func() {
		defer rssWG.Done()
		ticker := time.NewTicker(25 * time.Millisecond)
		defer ticker.Stop()
		for {
			select {
			case <-ticker.C:
				sampleRSS()
			case <-rssStop:
				return
			}
		}
	}()

	recordContenderErr := func(stage string, sg *scaleGateGang, err error) {
		if err == nil {
			return
		}
		mu.Lock()
		contenderErrCount++
		if contenderFirstErr == "" {
			contenderFirstErr = fmt.Sprintf("%s/%s: %v", stage, sg.name, err)
		}
		mu.Unlock()
	}

	probeWebhooks := func(ctx context.Context, count int) *sync.WaitGroup {
		var wg sync.WaitGroup
		wg.Add(1)
		go func() {
			defer wg.Done()
			for i := 0; i < count; i++ {
				if ctx.Err() != nil {
					return
				}
				idx := int(whSeq.Add(1)-1) % len(whReqs)
				rep := replicas[i%len(replicas)]
				t0 := time.Now()
				pCtx, pCancel := context.WithTimeout(ctx, 5*time.Second)
				resp := rep.mutatePod(pCtx, whReqs[idx])
				pCancel()
				d := time.Since(t0)
				mu.Lock()
				whDurs = append(whDurs, d)
				if resp != nil && resp.Allowed {
					whAllowed++
				} else {
					whRejected++
					if whRejectMsg == "" {
						if resp == nil {
							whRejectMsg = "nil AdmissionResponse"
						} else if resp.Result != nil {
							whRejectMsg = fmt.Sprintf("code=%d reason=%s msg=%s", resp.Result.Code, resp.Result.Reason, resp.Result.Message)
						} else {
							whRejectMsg = "Allowed=false with nil Result"
						}
					}
				}
				mu.Unlock()
			}
		}()
		return &wg
	}

	runContenderStage := func(ctx context.Context, fn func(sg *scaleGateGang)) *sync.WaitGroup {
		var wg sync.WaitGroup
		for _, cg := range contenders {
			wg.Add(1)
			go func(sg *scaleGateGang) {
				defer wg.Done()
				if ctx.Err() == nil {
					fn(sg)
				}
			}(cg)
		}
		return &wg
	}

	sendReports := func(ctx context.Context, sg *scaleGateGang, gen uint64, state gang.MemberState, revs []uint64, snapPrefix string, recordRPC bool, afterEach func(i int)) (time.Time, error) {
		var (
			wg        sync.WaitGroup
			firstErr  error
			errOnce   sync.Once
			lastStart atomic.Int64
		)
		for i := 0; i < sg.size; i++ {
			wg.Add(1)
			go func(idx int) {
				defer wg.Done()
				req := gang.ReportRequest{
					PodNamespace:   sg.ns,
					PodName:        sg.podNames[idx],
					ExpectedPodUID: sg.podUIDs[idx],
					Gang:           gang.ActionRef{ID: string(sg.id), Index: idx, Gen: gen},
					State:          state,
				}
				if idx < len(revs) {
					req.Gang.Rev = revs[idx]
				}
				if snapPrefix != "" {
					req.SnapshotID = fmt.Sprintf("%s-%d", snapPrefix, idx)
				}
				t0 := time.Now()
				ts := t0.UnixNano()
				for {
					cur := lastStart.Load()
					if ts <= cur || lastStart.CompareAndSwap(cur, ts) {
						break
					}
				}
				code, _, msg := sendScaleGateAction(ctx, replicas[idx%len(replicas)], internalauth.ActionGangReport, sg.nodes[idx], req)
				if recordRPC {
					d := time.Since(t0)
					mu.Lock()
					rpcDurs = append(rpcDurs, d)
					mu.Unlock()
				}
				if code != http.StatusOK {
					errOnce.Do(func() {
						firstErr = fmt.Errorf("gang %s member %d state %s got %d: %s", sg.name, idx, state, code, msg)
					})
					return
				}
				if afterEach != nil {
					afterEach(idx)
				}
			}(i)
		}
		wg.Wait()
		return time.Unix(0, lastStart.Load()), firstErr
	}

	recordBarrier := func(name string, d time.Duration) {
		sampleRSS()
		mu.Lock()
		barrierMap[name] = d
		barrierList = append(barrierList, d)
		mu.Unlock()
	}

	failStage := ""
	stageTimeout := gangScaleGateStageTimeout
	if scaleGateRaceDetectorEnabled {
		stageTimeout = 30 * time.Second
	}
	const cutGen uint64 = 2
	runCycle := func() {
		// 1. Cut request -> Quiescing (hold).
		{
			sCtx, cancel := context.WithTimeout(loopCtx, stageTimeout)
			defer cancel()
			whWG := probeWebhooks(sCtx, 6)
			cWG := runContenderStage(sCtx, func(sg *scaleGateGang) {
				cCode, _, cMsg := sendScaleGateAction(sCtx, replicas[1], internalauth.ActionGangCutRequest, sg.nodes[0], gang.CutRequest{
					PodNamespace: sg.ns, PodName: sg.podNames[0], ExpectedPodUID: sg.podUIDs[0],
					Gang: gang.ActionRef{ID: string(sg.id), Index: 0, Gen: 1}, Reason: "spot",
				})
				if cCode != http.StatusOK {
					recordContenderErr("cut", sg, fmt.Errorf("got %d: %s", cCode, cMsg))
				}
			})
			t0 := time.Now()
			code, _, msg := sendScaleGateAction(sCtx, leader, internalauth.ActionGangCutRequest, primary.nodes[0], gang.CutRequest{
				PodNamespace: primary.ns, PodName: primary.podNames[0], ExpectedPodUID: primary.podUIDs[0],
				Gang: gang.ActionRef{ID: string(primary.id), Index: 0, Gen: 1}, Reason: "spot",
			})
			if code != http.StatusOK {
				failStage = fmt.Sprintf("cut-request: %d %s", code, msg)
				cWG.Wait()
				whWG.Wait()
				return
			}
			if _, err := api.waitForPodDirectives(sCtx, ns, primary.podNames, func(d gang.Directive) bool {
				return d.Gen == cutGen && d.Phase == gang.PhaseQuiescing && d.Gate == gang.GateHold
			}); err != nil {
				recordBarrier("cut", time.Since(t0))
				failStage = "cut-fanout: " + err.Error()
				cWG.Wait()
				whWG.Wait()
				return
			}
			recordBarrier("cut", time.Since(t0))
			cWG.Wait()
			whWG.Wait()
		}

		// 2. Held -> Quiescing (target).
		{
			sCtx, cancel := context.WithTimeout(loopCtx, stageTimeout)
			defer cancel()
			whWG := probeWebhooks(sCtx, 6)
			cWG := runContenderStage(sCtx, func(sg *scaleGateGang) {
				if _, cErr := sendReports(sCtx, sg, cutGen, gang.MemberHeld, nil, "", false, nil); cErr != nil {
					recordContenderErr("held", sg, cErr)
				}
			})
			lastStart, err := sendReports(sCtx, primary, cutGen, gang.MemberHeld, nil, "", true, nil)
			if err != nil {
				recordBarrier("held", time.Since(lastStart))
				failStage = "held: " + err.Error()
				cWG.Wait()
				whWG.Wait()
				return
			}
			if _, err := api.waitForPodDirectives(sCtx, ns, primary.podNames, func(d gang.Directive) bool {
				return d.Gen == cutGen && d.Phase == gang.PhaseQuiescing && d.Gate == gang.GateTarget
			}); err != nil {
				recordBarrier("held", time.Since(lastStart))
				failStage = "held-fanout: " + err.Error()
				cWG.Wait()
				whWG.Wait()
				return
			}
			recordBarrier("held", time.Since(lastStart))
			cWG.Wait()
			whWG.Wait()
		}

		// 3. Aligned -> Cutting.
		{
			sCtx, cancel := context.WithTimeout(loopCtx, stageTimeout)
			defer cancel()
			whWG := probeWebhooks(sCtx, 6)
			cWG := runContenderStage(sCtx, func(sg *scaleGateGang) {
				if _, cErr := sendReports(sCtx, sg, cutGen, gang.MemberAligned, nil, "", false, nil); cErr != nil {
					recordContenderErr("aligned", sg, cErr)
				}
			})
			lastStart, err := sendReports(sCtx, primary, cutGen, gang.MemberAligned, nil, "", true, nil)
			if err != nil {
				recordBarrier("aligned", time.Since(lastStart))
				failStage = "aligned: " + err.Error()
				cWG.Wait()
				whWG.Wait()
				return
			}
			if _, err := api.waitForPodDirectives(sCtx, ns, primary.podNames, func(d gang.Directive) bool {
				return d.Gen == cutGen && d.Phase == gang.PhaseCutting && d.Capture
			}); err != nil {
				recordBarrier("aligned", time.Since(lastStart))
				failStage = "aligned-fanout: " + err.Error()
				cWG.Wait()
				whWG.Wait()
				return
			}
			recordBarrier("aligned", time.Since(lastStart))
			cWG.Wait()
			whWG.Wait()
		}

		// Exercise both leader and standby tick in Cutting (checks live_lists=0 and sweep safety).
		{
			tCtx, cancel := context.WithTimeout(loopCtx, stageTimeout)
			leader.runGangTickOnce(tCtx)
			standby.runGangTickOnce(tCtx)
			cancel()
			sampleRSS()
		}

		// 4. Committed -> Suspended (each agent deletes its old victim Pod after commit ack).
		for i := 0; i < primary.size; i++ {
			api.setHibernautLastSnapshot(ns, primary.migNames[i], fmt.Sprintf("snap-p-%d", i), "scale-bkt")
		}
		for _, cg := range contenders {
			for i := 0; i < cg.size; i++ {
				api.setHibernautLastSnapshot(ns, cg.migNames[i], fmt.Sprintf("snap-%s-%d", cg.name, i), "scale-bkt")
			}
		}
		{
			sCtx, cancel := context.WithTimeout(loopCtx, stageTimeout)
			defer cancel()
			whWG := probeWebhooks(sCtx, 6)
			cWG := runContenderStage(sCtx, func(sg *scaleGateGang) {
				if _, cErr := sendReports(sCtx, sg, cutGen, gang.MemberCommitted, nil, "snap-"+sg.name, false, func(idx int) {
					api.deletePodDirect(ns, sg.podNames[idx])
				}); cErr != nil {
					recordContenderErr("committed", sg, cErr)
				}
			})
			lastStart, err := sendReports(sCtx, primary, cutGen, gang.MemberCommitted, nil, "snap-p", true, func(idx int) {
				api.deletePodDirect(ns, primary.podNames[idx])
			})
			recordBarrier("committed", time.Since(lastStart))
			if err != nil {
				failStage = "committed: " + err.Error()
				cWG.Wait()
				whWG.Wait()
				return
			}
			cWG.Wait()
			whWG.Wait()
		}

		// Seed replacement Pods in Suspended phase (simulating post-admission restore Pods).
		replaceGangPods := func(sg *scaleGateGang, snapPrefix string) {
			suspRec := sg.rec.Clone()
			suspRec.Gen = cutGen
			suspRec.Phase = gang.PhaseSuspended
			suspRec.CutMode = gang.ModeFullGang
			for i := 0; i < sg.size; i++ {
				podName := fmt.Sprintf("%s-%d-g2", sg.name, i)
				podUID := fmt.Sprintf("uid-%s-%d-g2", sg.name, i)
				podIP := fmt.Sprintf("10.%d.%d.20", sg.ipOctet, i)
				snapID := fmt.Sprintf("%s-%d", snapPrefix, i)
				sg.podNames[i] = podName
				sg.podUIDs[i] = podUID
				pod := makeScaleGateFullPod(ns, sg.name, sg.id, sg.size, i, sg.vipCIDR, sg.aliases, types.UID(podUID), podName, sg.nodes[i], podIP, sg.migNames[i], suspRec, snapID)
				api.seedPod(pod)
			}
		}
		replaceGangPods(primary, "snap-p")
		for _, cg := range contenders {
			replaceGangPods(cg, "snap-"+cg.name)
		}

		// Exercise both leader and standby tick in Suspended (checks live_lists=0).
		{
			tCtx, cancel := context.WithTimeout(loopCtx, 5*time.Second)
			leader.runGangTickOnce(tCtx)
			standby.runGangTickOnce(tCtx)
			cancel()
		}

		// 4b. Staged -> Suspended (restoreGo=true).
		{
			sCtx, cancel := context.WithTimeout(loopCtx, stageTimeout)
			defer cancel()
			whWG := probeWebhooks(sCtx, 4)
			cWG := runContenderStage(sCtx, func(sg *scaleGateGang) {
				if _, cErr := sendReports(sCtx, sg, cutGen, gang.MemberStaged, nil, "snap-"+sg.name, false, nil); cErr != nil {
					recordContenderErr("staged", sg, cErr)
				}
			})
			lastStart, err := sendReports(sCtx, primary, cutGen, gang.MemberStaged, nil, "snap-p", true, nil)
			if err != nil {
				recordBarrier("staged", time.Since(lastStart))
				failStage = "staged: " + err.Error()
				cWG.Wait()
				whWG.Wait()
				return
			}
			if _, err := api.waitForPodDirectives(sCtx, ns, primary.podNames, func(d gang.Directive) bool {
				return d.Gen == cutGen && d.Phase == gang.PhaseSuspended && d.RestoreGo
			}); err != nil {
				recordBarrier("staged", time.Since(lastStart))
				failStage = "staged-fanout: " + err.Error()
				cWG.Wait()
				whWG.Wait()
				return
			}
			recordBarrier("staged", time.Since(lastStart))
			cWG.Wait()
			whWG.Wait()
		}

		// 5. Restored -> Resuming (map, GateHold).
		var mapRevs []uint64
		contenderMapRevs := make(map[types.UID][]uint64, len(contenders))
		var cRevMu sync.Mutex
		{
			sCtx, cancel := context.WithTimeout(loopCtx, stageTimeout)
			defer cancel()
			whWG := probeWebhooks(sCtx, 8)
			cWG := runContenderStage(sCtx, func(sg *scaleGateGang) {
				if _, err := sendReports(sCtx, sg, cutGen, gang.MemberRestored, nil, "snap-"+sg.name, false, nil); err != nil {
					recordContenderErr("restored", sg, err)
					return
				}
				if dirs, err := api.waitForPodDirectives(sCtx, ns, sg.podNames, func(d gang.Directive) bool {
					return d.Gen == cutGen && d.Phase == gang.PhaseResuming && d.Gate == gang.GateHold
				}); err == nil {
					revs := make([]uint64, len(dirs))
					for i, d := range dirs {
						revs[i] = d.Rev
					}
					cRevMu.Lock()
					contenderMapRevs[sg.id] = revs
					cRevMu.Unlock()
				} else {
					recordContenderErr("restored-fanout", sg, err)
				}
			})
			lastStart, err := sendReports(sCtx, primary, cutGen, gang.MemberRestored, nil, "snap-p", true, nil)
			if err != nil {
				recordBarrier("restored", time.Since(lastStart))
				failStage = "restored: " + err.Error()
				cWG.Wait()
				whWG.Wait()
				return
			}
			dirs, err := api.waitForPodDirectives(sCtx, ns, primary.podNames, func(d gang.Directive) bool {
				return d.Gen == cutGen && d.Phase == gang.PhaseResuming && d.Gate == gang.GateHold
			})
			recordBarrier("restored", time.Since(lastStart))
			if err != nil {
				failStage = "restored-fanout: " + err.Error()
				cWG.Wait()
				whWG.Wait()
				return
			}
			mapRevs = make([]uint64, len(dirs))
			for i, d := range dirs {
				mapRevs[i] = d.Rev
			}
			cWG.Wait()
			whWG.Wait()
		}

		// 6. Mapped -> Resuming (open, GateOpen).
		var openRevs []uint64
		contenderOpenRevs := make(map[types.UID][]uint64, len(contenders))
		{
			sCtx, cancel := context.WithTimeout(loopCtx, stageTimeout)
			defer cancel()
			whWG := probeWebhooks(sCtx, 4)
			cWG := runContenderStage(sCtx, func(sg *scaleGateGang) {
				cRevMu.Lock()
				revs := contenderMapRevs[sg.id]
				cRevMu.Unlock()
				if len(revs) != sg.size {
					recordContenderErr("mapped", sg, fmt.Errorf("missing map revs: got %d want %d", len(revs), sg.size))
					return
				}
				if _, err := sendReports(sCtx, sg, cutGen, gang.MemberMapped, revs, "", false, nil); err != nil {
					recordContenderErr("mapped", sg, err)
					return
				}
				if dirs, err := api.waitForPodDirectives(sCtx, ns, sg.podNames, func(d gang.Directive) bool {
					return d.Gen == cutGen && d.Phase == gang.PhaseResuming && d.Gate == gang.GateOpen
				}); err == nil {
					orevs := make([]uint64, len(dirs))
					for i, d := range dirs {
						orevs[i] = d.Rev
					}
					cRevMu.Lock()
					contenderOpenRevs[sg.id] = orevs
					cRevMu.Unlock()
				} else {
					recordContenderErr("mapped-fanout", sg, err)
				}
			})
			lastStart, err := sendReports(sCtx, primary, cutGen, gang.MemberMapped, mapRevs, "", true, nil)
			if err != nil {
				recordBarrier("mapped", time.Since(lastStart))
				failStage = "mapped: " + err.Error()
				cWG.Wait()
				whWG.Wait()
				return
			}
			dirs, err := api.waitForPodDirectives(sCtx, ns, primary.podNames, func(d gang.Directive) bool {
				return d.Gen == cutGen && d.Phase == gang.PhaseResuming && d.Gate == gang.GateOpen
			})
			recordBarrier("mapped", time.Since(lastStart))
			if err != nil {
				failStage = "mapped-fanout: " + err.Error()
				cWG.Wait()
				whWG.Wait()
				return
			}
			openRevs = make([]uint64, len(dirs))
			for i, d := range dirs {
				openRevs[i] = d.Rev
			}
			cWG.Wait()
			whWG.Wait()
		}

		// 7. Open -> Running.
		{
			sCtx, cancel := context.WithTimeout(loopCtx, stageTimeout)
			defer cancel()
			whWG := probeWebhooks(sCtx, 4)
			cWG := runContenderStage(sCtx, func(sg *scaleGateGang) {
				cRevMu.Lock()
				revs := contenderOpenRevs[sg.id]
				cRevMu.Unlock()
				if len(revs) != sg.size {
					recordContenderErr("open", sg, fmt.Errorf("missing open revs: got %d want %d", len(revs), sg.size))
					return
				}
				if _, err := sendReports(sCtx, sg, cutGen, gang.MemberOpen, revs, "", false, nil); err != nil {
					recordContenderErr("open", sg, err)
					return
				}
				if _, err := api.waitForPodDirectives(sCtx, ns, sg.podNames, func(d gang.Directive) bool {
					return d.Gen == cutGen && d.Phase == gang.PhaseRunning && d.Gate == gang.GateOpen
				}); err != nil {
					recordContenderErr("open-fanout", sg, err)
					return
				}
				mu.Lock()
				contenderDone++
				mu.Unlock()
			})
			lastStart, err := sendReports(sCtx, primary, cutGen, gang.MemberOpen, openRevs, "", true, nil)
			if err != nil {
				recordBarrier("open", time.Since(lastStart))
				failStage = "open: " + err.Error()
				cWG.Wait()
				whWG.Wait()
				return
			}
			if _, err := api.waitForPodDirectives(sCtx, ns, primary.podNames, func(d gang.Directive) bool {
				return d.Gen == cutGen && d.Phase == gang.PhaseRunning && d.Gate == gang.GateOpen
			}); err != nil {
				recordBarrier("open", time.Since(lastStart))
				failStage = "open-fanout: " + err.Error()
				cWG.Wait()
				whWG.Wait()
				return
			}
			recordBarrier("open", time.Since(lastStart))
			cWG.Wait()
			whWG.Wait()
		}

		// Final leader + standby tick in Running.
		{
			tCtx, cancel := context.WithTimeout(loopCtx, 5*time.Second)
			leader.runGangTickOnce(tCtx)
			standby.runGangTickOnce(tCtx)
			cancel()
		}
	}
	runCycle()
	sampleRSS()
	close(rssStop)
	rssWG.Wait()
	hwm, _ := readProcessPeakRSSBytes()
	cancelLoops()

	runtime.GC()
	var ms runtime.MemStats
	runtime.ReadMemStats(&ms)
	rss, hasRSS := readProcessRSSBytes()
	peak := max(peakRSS.Load(), rss)

	return gangScaleGateReport{
		n:                 n,
		completed:         failStage == "",
		failStage:         failStage,
		barrierDurs:       barrierMap,
		barrierP50:        percentileDuration(barrierList, 0.50),
		barrierP99:        percentileDuration(barrierList, 0.99),
		rpcP99:            percentileDuration(rpcDurs, 0.99),
		webhookP50:        percentileDuration(whDurs, 0.50),
		webhookP99:        percentileDuration(whDurs, 0.99),
		webhookSamples:    len(whDurs),
		webhookAllowed:    whAllowed,
		webhookRejected:   whRejected,
		webhookRejectMsg:  whRejectMsg,
		contendersTotal:   len(contenders),
		contendersDone:    contenderDone,
		contenderErrCount: contenderErrCount,
		contenderFirstErr: contenderFirstErr,
		primaryPodWrites:  api.primaryPodWrites.Load(),
		totalPodWrites:    api.podWrites.Load(),
		podConflicts:      api.podConflicts.Load(),
		podGets:           api.podGets.Load(),
		podPatches:        api.podPatches.Load(),
		shardWrites:       api.shardWrites.Load(),
		shardConflicts:    api.shardConflicts.Load(),
		maxShardBytes:     api.maxShardBytes.Load(),
		liveLists:         api.liveLists.Load(),
		listBreakdown:     api.listBreakdown(),
		rssBytes:          rss,
		peakRSSBytes:      peak,
		hwmRSSBytes:       hwm,
		hasRSS:            hasRSS,
		heapAllocBytes:    ms.HeapAlloc,
	}
}

func TestGangScaleGate(t *testing.T) {
	lat := defaultGangScaleGateLatency()
	for _, n := range []int{64, 128, 254} {
		t.Run(fmt.Sprintf("N=%d", n), func(t *testing.T) {
			rep := runGangScaleGateRung(t, n, lat)
			t.Logf(
				"GANG_SCALE_GATE_REPORT n=%d completed=%v fail_stage=%q barrier_p50=%s barrier_p99=%s rpc_p99=%s stages=%v webhook_p50=%s webhook_p99=%s webhook_n=%d webhook_allowed=%d contenders=%d/%d contender_errs=%d primary_pod_writes=%d (limit=%d) total_pod_writes=%d pod_conflicts=%d pod_gets=%d pod_patches=%d shard_writes=%d (limit=%d) shard_conflicts=%d max_shard_kib=%.1f live_lists=%d (%s) heap_alloc_mib=%.1f rss_mib=%.1f peak_rss_mib=%.1f hwm_rss_mib=%.1f race=%v",
				rep.n,
				rep.completed,
				rep.failStage,
				rep.barrierP50.Round(time.Millisecond),
				rep.barrierP99.Round(time.Millisecond),
				rep.rpcP99.Round(time.Millisecond),
				rep.barrierDurs,
				rep.webhookP50.Round(time.Millisecond),
				rep.webhookP99.Round(time.Millisecond),
				rep.webhookSamples,
				rep.webhookAllowed,
				rep.contendersDone,
				rep.contendersTotal,
				rep.contenderErrCount,
				rep.primaryPodWrites,
				8*n,
				rep.totalPodWrites,
				rep.podConflicts,
				rep.podGets,
				rep.podPatches,
				rep.shardWrites,
				gangScaleGateMaxShardWrite,
				rep.shardConflicts,
				float64(rep.maxShardBytes)/1024.0,
				rep.liveLists,
				rep.listBreakdown,
				float64(rep.heapAllocBytes)/(1024.0*1024.0),
				float64(rep.rssBytes)/(1024.0*1024.0),
				float64(rep.peakRSSBytes)/(1024.0*1024.0),
				float64(rep.hwmRSSBytes)/(1024.0*1024.0),
				scaleGateRaceDetectorEnabled,
			)
			if !rep.completed {
				t.Errorf("N=%d cycle did not complete: %s", n, rep.failStage)
			}
			barrierLimit := time.Second
			webhookLimit := 150 * time.Millisecond
			if scaleGateRaceDetectorEnabled {
				// Under -race, TSAN adds ~10x CPU overhead on in-process JSON serialization
				// of full-size Pods (up to 254 hostAliases each) across the fake apiserver
				// and both replicas. Keep all completion, count, shard-size, and HeapAlloc
				// invariants strict while relaxing TSAN-inflated latency ceilings.
				barrierLimit = 15 * time.Second
				webhookLimit = 3 * time.Second
			}
			if rep.barrierP99 >= barrierLimit {
				t.Errorf("N=%d barrier p99 %s >= %s", n, rep.barrierP99, barrierLimit)
			}
			if rep.webhookP99 >= webhookLimit {
				t.Errorf("N=%d webhook p99 %s >= %s", n, rep.webhookP99, webhookLimit)
			}
			if rep.webhookSamples == 0 || rep.webhookRejected != 0 || rep.webhookAllowed != rep.webhookSamples {
				t.Errorf("N=%d webhook probes allowed=%d/%d rejected=%d first=%q",
					n, rep.webhookAllowed, rep.webhookSamples, rep.webhookRejected, rep.webhookRejectMsg)
			}
			if rep.contendersDone != rep.contendersTotal || rep.contenderErrCount != 0 {
				t.Errorf("N=%d contenders completed=%d/%d errs=%d first=%q",
					n, rep.contendersDone, rep.contendersTotal, rep.contenderErrCount, rep.contenderFirstErr)
			}
			if rep.hasRSS && !scaleGateRaceDetectorEnabled {
				if rep.rssBytes >= gangScaleGateMaxRSSBytes {
					t.Errorf("N=%d RSS %.1f MiB >= 1536 MiB", n, float64(rep.rssBytes)/(1024.0*1024.0))
				}
				if rep.peakRSSBytes >= gangScaleGateMaxRSSBytes {
					t.Errorf("N=%d in-cycle peak RSS %.1f MiB >= 1536 MiB", n, float64(rep.peakRSSBytes)/(1024.0*1024.0))
				}
				if rep.hwmRSSBytes >= gangScaleGateMaxRSSBytes {
					t.Errorf("N=%d VmHWM peak RSS %.1f MiB >= 1536 MiB", n, float64(rep.hwmRSSBytes)/(1024.0*1024.0))
				}
			}
			if rep.heapAllocBytes >= gangScaleGateMaxRSSBytes {
				t.Errorf("N=%d HeapAlloc %.1f MiB >= 1536 MiB", n, float64(rep.heapAllocBytes)/(1024.0*1024.0))
			}
			if rep.maxShardBytes >= gangScaleGateMaxShardBytes {
				t.Errorf("N=%d max shard size %d bytes >= %d bytes (700 KiB)", n, rep.maxShardBytes, gangScaleGateMaxShardBytes)
			}
			if rep.liveLists != 0 {
				t.Errorf("N=%d live_lists=%d (%s), want 0", n, rep.liveLists, rep.listBreakdown)
			}
			if rep.podPatches != 0 {
				t.Errorf("N=%d pod_patches=%d, want 0", n, rep.podPatches)
			}
			if rep.primaryPodWrites > int64(8*n) {
				t.Errorf("N=%d primary_pod_writes=%d > 8N (%d)", n, rep.primaryPodWrites, 8*n)
			}
			if rep.shardWrites > gangScaleGateMaxShardWrite {
				t.Errorf("N=%d shard_writes=%d > %d", n, rep.shardWrites, gangScaleGateMaxShardWrite)
			}
		})
	}
}

func TestGangScaleGateRejectsOversizedOnWideCIDR(t *testing.T) {
	ctx := context.Background()
	for _, cidrStr := range []string{"198.18.0.0/20", "198.18.0.0/16"} {
		for _, tc := range []struct {
			size        int
			wantDecline bool
		}{
			{size: 254, wantDecline: false},
			{size: 255, wantDecline: true},
		} {
			t.Run(fmt.Sprintf("%s/N=%d", cidrStr, tc.size), func(t *testing.T) {
				uid := types.UID(fmt.Sprintf("wide-%d", tc.size))
				job, pod := makeIndexedGangJobAndPod("default", "wide-job", uid, tc.size, 0, "", "", "", "", false)
				c := newTestGangController(t, nil, nil, nil, true)
				c.gang.vipCIDR = netip.MustParsePrefix(cidrStr)
				jobIdx := cache.NewIndexer(cache.MetaNamespaceKeyFunc, cache.Indexers{cache.NamespaceIndex: cache.MetaNamespaceIndexFunc})
				_ = jobIdx.Add(job)
				c.jobLister = batchlisters.NewJobLister(jobIdx)
				c.jobInformerSynced = func() bool { return true }
				c.informersSynced.Store(true)

				gctx, decline, _, err := c.gangValidateOptInDetailed(ctx, pod, captureGangRawPodShape(pod), true)
				if err != nil {
					t.Fatalf("unexpected error: %v", err)
				}
				if tc.wantDecline {
					if gctx != nil || decline == nil {
						t.Fatalf("expected N=%d on %s to be declined, got gctx=%v decline=%v", tc.size, cidrStr, gctx != nil, decline)
					}
				} else if gctx == nil || decline != nil {
					t.Fatalf("expected N=%d on %s to be accepted, got gctx=%v decline=%v", tc.size, cidrStr, gctx != nil, decline)
				}
			})
		}
	}
}

func BenchmarkGangScaleGate(b *testing.B) {
	lat := defaultGangScaleGateLatency()
	for _, n := range []int{64, 128, 254} {
		b.Run(fmt.Sprintf("N=%d", n), func(b *testing.B) {
			for i := 0; i < b.N; i++ {
				rep := runGangScaleGateRung(b, n, lat)
				b.ReportMetric(float64(rep.barrierP99.Milliseconds()), "barrier_p99_ms")
				b.ReportMetric(float64(rep.webhookP99.Milliseconds()), "webhook_p99_ms")
				b.ReportMetric(float64(rep.primaryPodWrites), "pod_writes")
				b.ReportMetric(float64(rep.shardWrites), "shard_writes")
				b.ReportMetric(float64(rep.liveLists), "live_lists")
			}
		})
	}
}
