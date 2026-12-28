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

package events

import (
	"context"
	"fmt"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/client-go/kubernetes"

	"github.com/gke-labs/hibernaut/pkg/metrics"
)

var eventSeq atomic.Uint64

const (
	DefaultAsyncQueueSize     = 1024
	DefaultAsyncWorkers       = 4
	DefaultAsyncCreateTimeout = 5 * time.Second
)

const (
	ReasonPreemptionDetected            = "PreemptionDetected"
	ReasonSnapshotSaved                 = "SnapshotSaved"
	ReasonRestoreStarted                = "RestoreStarted"
	ReasonRestoreSucceeded              = "RestoreSucceeded"
	ReasonColdRestartFallback           = "ColdRestartFallback"
	ReasonKueueSuspended                = "KueueSuspended"
	ReasonStockoutSuspended             = "StockoutSuspended"
	ReasonMultiNodeUnsupported          = "MultiNodeUnsupported"
	ReasonUnsupportedWorkload           = "UnsupportedWorkload"
	ReasonStatefulSetPVCWarning         = "StatefulSetPVCWarning"
	ReasonFallbackFailHalted            = "FallbackFailHalted"
	ReasonNVMLCollectorsPaused          = "NVMLCollectorsPaused"
	ReasonNVMLCollectorsResumed         = "NVMLCollectorsResumed"
	ReasonNVMLCollectorsSkipped         = "NVMLCollectorsSkipped"
	ReasonPrestopLiveGetFailed          = "PrestopLiveGetFailed"
	ReasonSnapshotRetainedOnAbort       = "SnapshotRetainedOnAbort"
	ReasonWorkloadStateSyncFailed       = "WorkloadStateSyncFailed"
	ReasonWorkloadStateHydrationFailed  = "WorkloadStateHydrationFailed"
	ReasonWorkloadStateHydrationSkipped = "WorkloadStateHydrationSkipped"
	ReasonOrphanSweepFailed             = "OrphanSweepFailed"
	ReasonStateBucketCheckFailed        = "StateBucketCheckFailed"
	ReasonTokenRefreshFailed            = "TokenRefreshFailed"
	ReasonCrossClusterBucketUnset       = "CrossClusterBucketUnset"
	ReasonKubeletShutdownGraceTooShort  = "KubeletShutdownGraceTooShort"
	ReasonHostNamespaceUnsupported      = "HostNamespaceUnsupported"
	ReasonSlurmUnsupported              = "SlurmUnsupported"
	ReasonPrivilegedUnsupported         = "PrivilegedUnsupported"
	ReasonStockoutAnnotationIgnored     = "StockoutAnnotationIgnored"
	ReasonContainerZeroNoGPU            = "ContainerZeroNoGPU"
	ReasonRestoreExecProbeWarning       = "RestoreExecProbeWarning"
	ReasonGCSCleanupPeerBucketSkipped   = "GCSCleanupPeerBucketSkipped"
	ReasonGCSCleanupIncomplete          = "GCSCleanupIncomplete"
	ReasonPendingPodRecreateRetrying    = "PendingPodRecreateRetrying"
	ReasonPreStopHookOverwritten        = "PreStopHookOverwritten"
	ReasonExecProbeNamespaceNote        = "ExecProbeNamespaceNote"
	ReasonRWOPVCAttachDelayWarning      = "RWOPVCAttachDelayWarning"
	ReasonStaleHibernautCRDSchema       = "StaleHibernautCRDSchema"
	ReasonStockoutHoldReleaseFailed     = "StockoutHoldReleaseFailed"
	ReasonSnapshotExpired               = "SnapshotExpired"
	ReasonRetiredBucketDrained          = "RetiredBucketDrained"
	ReasonCPUStartupTaintStuck          = "CPUStartupTaintStuck"
	ReasonLiveMigrationIgnored          = "LiveMigrationIgnored"
)

// ObjectRef identifies a Kubernetes object to attach an Event to.
type ObjectRef struct {
	APIVersion string
	Kind       string
	Namespace  string
	Name       string
	UID        types.UID
}

func RefFromNode(nodeName string) ObjectRef {
	name := strings.TrimSpace(nodeName)
	if name == "" {
		return ObjectRef{}
	}
	return ObjectRef{
		APIVersion: "v1",
		Kind:       "Node",
		Name:       name,
	}
}

func isClusterScopedKind(kind string) bool {
	switch strings.TrimSpace(kind) {
	case "Node", "ClusterRole", "ClusterRoleBinding", "PersistentVolume", "ComputeClass":
		return true
	default:
		return false
	}
}

func RefFromPod(pod *corev1.Pod) ObjectRef {
	if pod == nil {
		return ObjectRef{}
	}
	return ObjectRef{
		APIVersion: "v1",
		Kind:       "Pod",
		Namespace:  pod.Namespace,
		Name:       pod.Name,
		UID:        pod.UID,
	}
}

func RefFromUnstructured(obj *unstructured.Unstructured, defaultAPIVersion, defaultKind string) ObjectRef {
	if obj == nil {
		return ObjectRef{}
	}
	apiVer := obj.GetAPIVersion()
	if apiVer == "" {
		apiVer = defaultAPIVersion
	}
	kind := obj.GetKind()
	if kind == "" {
		kind = defaultKind
	}
	return ObjectRef{
		APIVersion: apiVer,
		Kind:       kind,
		Namespace:  obj.GetNamespace(),
		Name:       obj.GetName(),
		UID:        obj.GetUID(),
	}
}

func buildEvents(component, host, eventType, reason, message string, refs ...ObjectRef) []*corev1.Event {
	if strings.TrimSpace(reason) == "" || len(refs) == 0 {
		return nil
	}
	now := metav1.NewTime(time.Now().UTC())
	seen := make(map[string]bool, len(refs))
	out := make([]*corev1.Event, 0, len(refs))
	for _, ref := range refs {
		if strings.TrimSpace(ref.Name) == "" || strings.TrimSpace(ref.Kind) == "" {
			continue
		}
		eventNS := strings.TrimSpace(ref.Namespace)
		if eventNS == "" {
			eventNS = "default"
		}
		involvedNS := strings.TrimSpace(ref.Namespace)
		if involvedNS == "" && !isClusterScopedKind(ref.Kind) {
			involvedNS = "default"
		}
		dedupKey := fmt.Sprintf("%s/%s/%s", involvedNS, ref.Kind, ref.Name)
		if seen[dedupKey] {
			continue
		}
		seen[dedupKey] = true

		out = append(out, &corev1.Event{
			ObjectMeta: metav1.ObjectMeta{
				Name:      fmt.Sprintf("%s.%x-%x", strings.ToLower(ref.Name), now.UnixNano(), eventSeq.Add(1)),
				Namespace: eventNS,
			},
			InvolvedObject: corev1.ObjectReference{
				APIVersion: ref.APIVersion,
				Kind:       ref.Kind,
				Namespace:  involvedNS,
				Name:       ref.Name,
				UID:        ref.UID,
			},
			Reason:         reason,
			Message:        message,
			FirstTimestamp: now,
			LastTimestamp:  now,
			Count:          1,
			Type:           eventType,
			Source: corev1.EventSource{
				Component: component,
				Host:      host,
			},
			ReportingController: component,
			ReportingInstance:   cmpHost(host, component),
		})
	}
	return out
}

// Emit creates standard Kubernetes v1 Event objects synchronously for each non-empty ObjectRef so
// `kubectl describe pod/job/jobset/hibernaut` and `kubectl get events` surface
// preemption, snapshot, restore, Kueue suspension, and stockout transitions.
func Emit(ctx context.Context, clientset kubernetes.Interface, component, host, eventType, reason, message string, refs ...ObjectRef) {
	if clientset == nil || strings.TrimSpace(reason) == "" {
		return
	}
	for _, ev := range buildEvents(component, host, eventType, reason, message, refs...) {
		if _, err := clientset.CoreV1().Events(ev.Namespace).Create(ctx, ev, metav1.CreateOptions{}); err != nil {
			metrics.IncEventsDropped()
		}
	}
}

// AsyncDispatcher dispatches Kubernetes v1 Events asynchronously over a bounded buffered
// channel using fixed background workers and a bounded per-event Create timeout so slow
// apiserver responses never stall reconciliation or admission webhook paths.
type AsyncDispatcher struct {
	clientset     kubernetes.Interface
	createTimeout time.Duration
	ch            chan *corev1.Event
	dropped       atomic.Uint64

	mu       sync.Mutex
	cond     *sync.Cond
	inFlight int
	closed   bool
	workerWG sync.WaitGroup
}

// NewAsyncDispatcher starts background workers that drain up to queueSize queued Events
// with a 5s per-event Create timeout until ctx is done or Close is called.
func NewAsyncDispatcher(ctx context.Context, clientset kubernetes.Interface, queueSize, workers int) *AsyncDispatcher {
	return NewAsyncDispatcherWithTimeout(ctx, clientset, queueSize, workers, DefaultAsyncCreateTimeout)
}

// NewAsyncDispatcherWithTimeout starts an AsyncDispatcher with an explicit per-event Create timeout.
func NewAsyncDispatcherWithTimeout(ctx context.Context, clientset kubernetes.Interface, queueSize, workers int, createTimeout time.Duration) *AsyncDispatcher {
	if queueSize <= 0 {
		queueSize = DefaultAsyncQueueSize
	}
	if workers <= 0 {
		workers = DefaultAsyncWorkers
	}
	if createTimeout <= 0 {
		createTimeout = DefaultAsyncCreateTimeout
	}
	d := &AsyncDispatcher{
		clientset:     clientset,
		createTimeout: createTimeout,
		ch:            make(chan *corev1.Event, queueSize),
	}
	d.cond = sync.NewCond(&d.mu)

	for i := 0; i < workers; i++ {
		d.workerWG.Add(1)
		go func() {
			defer d.workerWG.Done()
			for ev := range d.ch {
				if d.clientset != nil && ev != nil {
					evCtx, cancel := context.WithTimeout(context.Background(), d.createTimeout)
					if _, err := d.clientset.CoreV1().Events(ev.Namespace).Create(evCtx, ev, metav1.CreateOptions{}); err != nil {
						metrics.IncEventsDropped()
					}
					cancel()
				}
				d.mu.Lock()
				d.inFlight--
				if d.inFlight == 0 {
					d.cond.Broadcast()
				}
				d.mu.Unlock()
			}
		}()
	}

	if ctx != nil {
		go func() {
			<-ctx.Done()
			d.Close()
		}()
	}
	return d
}

// Emit enqueues distinct ObjectRef Events without blocking; if the queue is full or closed,
// excess events are dropped and counted via Dropped().
func (d *AsyncDispatcher) Emit(component, host, eventType, reason, message string, refs ...ObjectRef) {
	if d == nil || d.clientset == nil || strings.TrimSpace(reason) == "" {
		return
	}
	evs := buildEvents(component, host, eventType, reason, message, refs...)
	if len(evs) == 0 {
		return
	}
	d.mu.Lock()
	if d.closed {
		d.mu.Unlock()
		d.dropped.Add(uint64(len(evs)))
		metrics.AddEventsDropped(uint64(len(evs)))
		return
	}
	for _, ev := range evs {
		d.inFlight++
		select {
		case d.ch <- ev:
		default:
			d.inFlight--
			d.dropped.Add(1)
			metrics.IncEventsDropped()
		}
	}
	d.mu.Unlock()
}

// Flush blocks until all currently queued and in-flight Events have completed their Create call.
func (d *AsyncDispatcher) Flush() {
	if d == nil {
		return
	}
	d.mu.Lock()
	for d.inFlight > 0 {
		d.cond.Wait()
	}
	d.mu.Unlock()
}

// Close closes the dispatcher queue idempotently and waits for background workers to drain.
func (d *AsyncDispatcher) Close() {
	if d == nil {
		return
	}
	d.mu.Lock()
	if !d.closed {
		d.closed = true
		close(d.ch)
	}
	d.mu.Unlock()
	d.workerWG.Wait()
}

// Dropped returns the total number of Events dropped due to a full or closed queue.
func (d *AsyncDispatcher) Dropped() uint64 {
	if d == nil {
		return 0
	}
	return d.dropped.Load()
}

func cmpHost(host, fallback string) string {
	if strings.TrimSpace(host) != "" {
		return host
	}
	return fallback
}
