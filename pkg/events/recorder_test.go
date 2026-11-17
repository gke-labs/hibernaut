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
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/client-go/kubernetes"
	"k8s.io/client-go/kubernetes/fake"
	typedcorev1 "k8s.io/client-go/kubernetes/typed/core/v1"
	k8stesting "k8s.io/client-go/testing"

	"github.com/GoogleCloudPlatform/gke-hibernaut/pkg/metrics"
)

func TestEmitCreatesEventsForDistinctRefs(t *testing.T) {
	cs := fake.NewClientset()
	pod := &corev1.Pod{
		ObjectMeta: metav1.ObjectMeta{
			Name:      "train-0-0",
			Namespace: "default",
			UID:       types.UID("uid-pod-1"),
		},
	}
	smRef := ObjectRef{
		APIVersion: "hibernaut.gke.io/v1alpha1",
		Kind:       "Hibernaut",
		Namespace:  "default",
		Name:       "train-worker-0",
		UID:        types.UID("uid-sm-1"),
	}
	Emit(context.Background(), cs, "hibernaut-agent", "node-a", corev1.EventTypeNormal, ReasonSnapshotSaved,
		"Snapshot snap-1 saved (13.1 GiB in 12.4s)", RefFromPod(pod), smRef, RefFromPod(pod))

	list, err := cs.CoreV1().Events("default").List(context.Background(), metav1.ListOptions{})
	require.NoError(t, err)
	require.Len(t, list.Items, 2)
	reasons := []string{list.Items[0].Reason, list.Items[1].Reason}
	require.Equal(t, []string{ReasonSnapshotSaved, ReasonSnapshotSaved}, reasons)
}

func TestEmitNodeScopedEventKeepsEmptyInvolvedObjectNamespace(t *testing.T) {
	cs := fake.NewClientset()
	Emit(context.Background(), cs, "hibernaut-agent", "gke-a2-ultra-0", corev1.EventTypeNormal, ReasonNVMLCollectorsPaused,
		"Paused NVML collectors [dcgm-exporter(pid=1234)] for CUDA checkpoint", RefFromNode("gke-a2-ultra-0"))

	list, err := cs.CoreV1().Events("default").List(context.Background(), metav1.ListOptions{})
	require.NoError(t, err)
	require.Len(t, list.Items, 1)
	require.Equal(t, "default", list.Items[0].Namespace)
	require.Equal(t, "Node", list.Items[0].InvolvedObject.Kind)
	require.Equal(t, "gke-a2-ultra-0", list.Items[0].InvolvedObject.Name)
	require.Equal(t, "", list.Items[0].InvolvedObject.Namespace)
	require.Equal(t, ReasonNVMLCollectorsPaused, list.Items[0].Reason)
}

func TestAsyncDispatcherFlushCloseAndNonBlockingDrop(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	cs := fake.NewClientset()
	blockCh := make(chan struct{})
	var workerEntered sync.WaitGroup
	workerEntered.Add(1)
	var unblockOnce sync.Once
	unblock := func() { unblockOnce.Do(func() { close(blockCh) }) }
	defer unblock()

	var blockedFirst atomic.Bool
	cs.PrependReactor("create", "events", func(_ k8stesting.Action) (bool, runtime.Object, error) {
		if blockedFirst.CompareAndSwap(false, true) {
			workerEntered.Done()
			<-blockCh
		}
		return false, nil, nil
	})

	disp := NewAsyncDispatcher(ctx, cs, 2, 1)
	defer disp.Close()

	// 1st event enters the single worker and blocks; next 2 fill buffer (cap=2); next 5 drop non-blockingly.
	disp.Emit("hibernaut-controller", "", corev1.EventTypeNormal, ReasonKueueSuspended, "first",
		ObjectRef{APIVersion: "v1", Kind: "Pod", Namespace: "default", Name: "pod-0"})
	workerEntered.Wait()

	start := time.Now()
	for i := 1; i <= 7; i++ {
		disp.Emit("hibernaut-controller", "", corev1.EventTypeNormal, ReasonKueueSuspended, "burst",
			ObjectRef{APIVersion: "v1", Kind: "Pod", Namespace: "default", Name: fmt.Sprintf("pod-%d", i)})
	}
	require.Less(t, time.Since(start), 250*time.Millisecond)
	require.Equal(t, uint64(5), disp.Dropped())

	unblock()
	disp.Flush()

	list, err := cs.CoreV1().Events("default").List(context.Background(), metav1.ListOptions{})
	require.NoError(t, err)
	require.Len(t, list.Items, 3)

	disp.Close()
	disp.Emit("hibernaut-controller", "", corev1.EventTypeNormal, ReasonKueueSuspended, "after-close",
		ObjectRef{APIVersion: "v1", Kind: "Pod", Namespace: "default", Name: "pod-late"})
	require.Equal(t, uint64(6), disp.Dropped())
}

type slowEventClientset struct {
	kubernetes.Interface
	core typedcorev1.CoreV1Interface
}

func (s *slowEventClientset) CoreV1() typedcorev1.CoreV1Interface { return s.core }

type slowCoreV1 struct {
	typedcorev1.CoreV1Interface
	onCreate func(context.Context, *corev1.Event) (*corev1.Event, error)
}

func (c *slowCoreV1) Events(ns string) typedcorev1.EventInterface {
	return &slowEventInterface{EventInterface: c.CoreV1Interface.Events(ns), onCreate: c.onCreate}
}

type slowEventInterface struct {
	typedcorev1.EventInterface
	onCreate func(context.Context, *corev1.Event) (*corev1.Event, error)
}

func (e *slowEventInterface) Create(ctx context.Context, ev *corev1.Event, _ metav1.CreateOptions) (*corev1.Event, error) {
	return e.onCreate(ctx, ev)
}

func TestAsyncDispatcherPerEventTimeout(t *testing.T) {
	baseCS := fake.NewClientset()
	var sawDeadline atomic.Bool
	var timedOut atomic.Bool
	wrapped := &slowEventClientset{
		Interface: baseCS,
		core: &slowCoreV1{
			CoreV1Interface: baseCS.CoreV1(),
			onCreate: func(ctx context.Context, ev *corev1.Event) (*corev1.Event, error) {
				if _, ok := ctx.Deadline(); ok {
					sawDeadline.Store(true)
				}
				<-ctx.Done()
				timedOut.Store(true)
				return nil, ctx.Err()
			},
		},
	}

	disp := NewAsyncDispatcherWithTimeout(context.Background(), wrapped, 8, 2, 50*time.Millisecond)
	defer disp.Close()

	beforeRender := metrics.Default().RenderText()
	disp.Emit("hibernaut-controller", "", corev1.EventTypeWarning, ReasonOrphanSweepFailed, "stalled apiserver",
		ObjectRef{APIVersion: "v1", Kind: "Pod", Namespace: "default", Name: "ctrl-0"})
	start := time.Now()
	disp.Flush()
	require.Less(t, time.Since(start), time.Second)
	require.True(t, sawDeadline.Load())
	require.True(t, timedOut.Load())
	afterRender := metrics.Default().RenderText()
	require.NotEqual(t, beforeRender, afterRender)
	require.NotContains(t, afterRender, "hibernaut_events_dropped_total 0\n")
}
