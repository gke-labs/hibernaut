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
	"fmt"
	"net/http"
	"os"
	"reflect"
	"slices"
	"strconv"
	"strings"
	"time"

	appsv1 "k8s.io/api/apps/v1"
	batchv1 "k8s.io/api/batch/v1"
	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/labels"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"k8s.io/client-go/dynamic"
	"k8s.io/client-go/kubernetes"
	"k8s.io/client-go/rest"
	"k8s.io/client-go/tools/cache"

	"github.com/gke-labs/hibernaut/pkg/events"
	"github.com/gke-labs/hibernaut/pkg/metrics"
	"github.com/gke-labs/hibernaut/pkg/workload"
)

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
