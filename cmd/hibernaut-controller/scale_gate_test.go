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
	"bufio"
	"bytes"
	"context"
	"encoding/base64"
	"encoding/binary"
	"encoding/json"
	"fmt"
	"hash/crc32"
	"io"
	"math"
	"net/http"
	"net/http/httptest"
	"os"
	"runtime"
	"runtime/debug"
	"slices"
	"strconv"
	"strings"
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
	dynamicfake "k8s.io/client-go/dynamic/fake"
	k8sfake "k8s.io/client-go/kubernetes/fake"
	appslisters "k8s.io/client-go/listers/apps/v1"
	batchlisters "k8s.io/client-go/listers/batch/v1"
	corelisters "k8s.io/client-go/listers/core/v1"
	k8stesting "k8s.io/client-go/testing"
	"k8s.io/client-go/tools/cache"
	"k8s.io/utils/ptr"

	"github.com/gke-labs/hibernaut/pkg/gcsstore"
	"github.com/gke-labs/hibernaut/pkg/workload"
)

const (
	scaleGateWorkloadCount       = 50000
	scaleGatePodCount            = 100000
	scaleGateHibernautCount      = 10000
	scaleGateUnoptedJobCount     = 40000
	scaleGateEvictedCount        = 500
	scaleGateWarmRestoreSamples  = 100
	scaleGateCollisionSamples    = 50
	scaleGateUnoptedWebhookCount = 50
	scaleGateNodeCount           = 500
	scaleGateNamespaceCount      = 20
)

type scaleGateFixture struct {
	ctrl                 *Controller
	gcsServer            *httptest.Server
	liveListCalls        *atomic.Int64
	livePodGetCalls      *atomic.Int64
	admittedPods         int
	excludedPods         int
	admittedDisownedPods int
	warmRestoreBodies    [][]byte
	collisionBodies      [][]byte
	unoptedBodies        [][]byte
	now                  time.Time
}

func readProcessRSSBytes() (int64, bool) {
	return readProcStatusKiBField("VmRSS:")
}

func readProcessPeakRSSBytes() (int64, bool) {
	return readProcStatusKiBField("VmHWM:")
}

func readProcStatusKiBField(prefix string) (int64, bool) {
	f, err := os.Open("/proc/self/status")
	if err != nil {
		return 0, false
	}
	defer f.Close()
	sc := bufio.NewScanner(f)
	for sc.Scan() {
		line := sc.Text()
		if !strings.HasPrefix(line, prefix) {
			continue
		}
		fields := strings.Fields(line)
		if len(fields) < 2 {
			return 0, false
		}
		kb, err := strconv.ParseInt(fields[1], 10, 64)
		if err != nil {
			return 0, false
		}
		return kb * 1024, true
	}
	return 0, false
}

// percentileDuration returns the nearest-rank percentile duration (ceil(pct * n) - 1),
// so small sample counts (n < 100) report the true worst-case sample at p99 instead of truncating it.
func percentileDuration(samples []time.Duration, pct float64) time.Duration {
	if len(samples) == 0 {
		return 0
	}
	sorted := append([]time.Duration(nil), samples...)
	slices.Sort(sorted)
	rank := int(math.Ceil(pct * float64(len(sorted))))
	if rank < 1 {
		rank = 1
	}
	if rank > len(sorted) {
		rank = len(sorted)
	}
	return sorted[rank-1]
}

func buildScaleGateFixture(tb testing.TB) *scaleGateFixture {
	tb.Helper()
	tb.Setenv("GCE_ACCESS_TOKEN", "fake-unit-test-token")
	now := time.Date(2026, 12, 8, 1, 0, 0, 0, time.UTC)

	castagnoli := crc32.MakeTable(crc32.Castagnoli)
	gcsSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		if r.Method == http.MethodPost || r.Method == http.MethodPut {
			body, _ := io.ReadAll(r.Body)
			var crcBuf [4]byte
			binary.BigEndian.PutUint32(crcBuf[:], crc32.Checksum(body, castagnoli))
			_ = json.NewEncoder(w).Encode(map[string]interface{}{
				"name":   r.URL.Query().Get("name"),
				"size":   strconv.Itoa(len(body)),
				"crc32c": base64.StdEncoding.EncodeToString(crcBuf[:]),
			})
			return
		}
		http.NotFound(w, r)
	}))
	tb.Cleanup(gcsSrv.Close)

	gcsCli := gcsstore.NewClient("scale-gate-bucket", "hibernaut")
	gcsCli.BaseURL = gcsSrv.URL
	gcsHMACKeyID := snapshotManifestHMACKeyID(gcsCli)

	seededPods := make([]k8sruntime.Object, 0, scaleGateCollisionSamples)
	seededCRs := make([]k8sruntime.Object, 0, scaleGateWarmRestoreSamples+scaleGateCollisionSamples)

	var liveListCalls atomic.Int64
	var livePodGetCalls atomic.Int64

	ctrl := &Controller{
		log:                 logr.Discard(),
		storageURI:          "gcs://scale-gate-bucket",
		gcsClient:           gcsCli,
		localBucket:         "scale-gate-bucket",
		podNamespace:        "hibernaut-system",
		nowFn:               func() time.Time { return now },
		stateBucketExplicit: true,
	}

	transform := ctrl.informerTransformFunc()
	alwaysSynced := func() bool { return true }

	podSelector, err := labels.Parse(labelEnabled + "=true")
	if err != nil {
		tb.Fatalf("parse pod selector: %v", err)
	}
	disownedSelector, err := labels.Parse(workload.LabelMigration + "," + labelEnabled + "!=true")
	if err != nil {
		tb.Fatalf("parse disowned selector: %v", err)
	}

	nodeIndexer := cache.NewIndexer(cache.MetaNamespaceKeyFunc, cache.Indexers{})
	jobIndexer := cache.NewIndexer(cache.MetaNamespaceKeyFunc, cache.Indexers{cache.NamespaceIndex: cache.MetaNamespaceIndexFunc})
	stsIndexer := cache.NewIndexer(cache.MetaNamespaceKeyFunc, cache.Indexers{cache.NamespaceIndex: cache.MetaNamespaceIndexFunc})
	podIndexer := cache.NewIndexer(cache.MetaNamespaceKeyFunc, cache.Indexers{
		cache.NamespaceIndex: cache.MetaNamespaceIndexFunc,
		podByMigrationIndex:  podMigrationIndexFunc,
	})
	disownedPodIndexer := cache.NewIndexer(cache.MetaNamespaceKeyFunc, cache.Indexers{
		cache.NamespaceIndex: cache.MetaNamespaceIndexFunc,
		podByMigrationIndex:  podMigrationIndexFunc,
	})
	hibernautIndexer := cache.NewIndexer(cache.MetaNamespaceKeyFunc, cache.Indexers{cache.NamespaceIndex: cache.MetaNamespaceIndexFunc})
	jobSetIndexer := cache.NewIndexer(cache.MetaNamespaceKeyFunc, cache.Indexers{cache.NamespaceIndex: cache.MetaNamespaceIndexFunc})
	ptjIndexer := cache.NewIndexer(cache.MetaNamespaceKeyFunc, cache.Indexers{cache.NamespaceIndex: cache.MetaNamespaceIndexFunc})
	kueueWLIndexer := cache.NewIndexer(cache.MetaNamespaceKeyFunc, cache.Indexers{cache.NamespaceIndex: cache.MetaNamespaceIndexFunc})

	bigLastApplied := strings.Repeat(`{"key":"value-padding-for-realistic-k8s-object-bloat"}`, 16)
	dummyManagedFields := []metav1.ManagedFieldsEntry{{
		Manager:    "kube-controller-manager",
		Operation:  metav1.ManagedFieldsOperationApply,
		APIVersion: "v1",
	}}
	gpuQty := resource.MustParse("1")
	makeOptedJobPodSpec := func(idx int) corev1.PodSpec {
		return corev1.PodSpec{
			ServiceAccountName: "trainer-sa",
			Containers: []corev1.Container{{
				Name:    "trainer",
				Image:   "us-docker.pkg.dev/test/trainer:v1",
				Command: []string{"python3", "/app/train.py"},
				Args:    []string{"--epochs=100", "--batch-size=64"},
				Env: []corev1.EnvVar{
					{Name: "NCCL_DEBUG", Value: "INFO"},
					{Name: "RUN_CONFIG", Value: fmt.Sprintf("run-cfg-%05d-seed-%03d", idx, idx%997)},
				},
				Resources: corev1.ResourceRequirements{
					Limits:   corev1.ResourceList{"nvidia.com/gpu": gpuQty},
					Requests: corev1.ResourceList{"nvidia.com/gpu": gpuQty},
				},
			}},
		}
	}
	sampleSpec := makeOptedJobPodSpec(0)
	specFP := workload.ComputePodSpecFingerprint(workload.KindJob, &sampleSpec)

	// 1. Populate 500 slimmed cluster Nodes with distinct per-node names and addresses.
	for i := 0; i < scaleGateNodeCount; i++ {
		node := &corev1.Node{
			ObjectMeta: metav1.ObjectMeta{
				Name:          fmt.Sprintf("gke-spot-node-%04d", i),
				ManagedFields: dummyManagedFields,
				Labels: map[string]string{
					"cloud.google.com/gke-spot":        "true",
					"cloud.google.com/gke-accelerator": "nvidia-tesla-t4",
					"topology.kubernetes.io/zone":      fmt.Sprintf("us-central1-%c", 'a'+(i%3)),
				},
				Annotations: map[string]string{
					lastAppliedConfigAnnotation: bigLastApplied,
				},
			},
			Status: corev1.NodeStatus{
				Conditions: []corev1.NodeCondition{
					{Type: corev1.NodeReady, Status: corev1.ConditionTrue},
				},
				Images: []corev1.ContainerImage{
					{Names: []string{fmt.Sprintf("us-docker.pkg.dev/test/trainer:node-%04d", i)}, SizeBytes: 4 << 30},
				},
				Addresses: []corev1.NodeAddress{
					{Type: corev1.NodeInternalIP, Address: fmt.Sprintf("10.128.%d.%d", i/256, i%256)},
				},
			},
		}
		slimObj, err := transform(node)
		if err != nil {
			tb.Fatalf("transform node %d: %v", i, err)
		}
		if err := nodeIndexer.Add(slimObj); err != nil {
			tb.Fatalf("add node %d: %v", i, err)
		}
	}

	// 2. Populate 50,000 Kueue Workloads with distinct per-object strings via slim transform
	//    and incremental eviction index.
	evictionIdx := &kueueEvictionIndex{}
	for i := 0; i < scaleGateWorkloadCount; i++ {
		ns := fmt.Sprintf("ns-%02d", i%scaleGateNamespaceCount)
		wlName := fmt.Sprintf("job-scale-job-%05d-wl", i)
		ownerName := fmt.Sprintf("scale-job-%05d", i)
		queueName := fmt.Sprintf("local-queue-%02d", i%scaleGateNamespaceCount)
		evicted := i < scaleGateEvictedCount
		condStatus := "False"
		condReason := "Admitted"
		if evicted {
			condStatus = "True"
			condReason = "PreemptedByHigherPriority"
		}
		wl := &unstructured.Unstructured{Object: map[string]interface{}{
			"apiVersion": "kueue.x-k8s.io/v1beta1",
			"kind":       "Workload",
			"metadata": map[string]interface{}{
				"name":      wlName,
				"namespace": ns,
				"uid":       fmt.Sprintf("wl-uid-%05d", i),
				"annotations": map[string]interface{}{
					lastAppliedConfigAnnotation: bigLastApplied,
				},
				"managedFields": []interface{}{
					map[string]interface{}{"manager": "kueue"},
				},
				"ownerReferences": []interface{}{
					map[string]interface{}{
						"apiVersion": "batch/v1",
						"kind":       "Job",
						"name":       ownerName,
						"uid":        fmt.Sprintf("job-uid-%05d", i),
					},
				},
			},
			"spec": map[string]interface{}{
				"queueName": queueName,
				"podSets": []interface{}{
					map[string]interface{}{
						"name":  "main",
						"count": int64(1),
						"template": map[string]interface{}{
							"spec": map[string]interface{}{
								"containers": []interface{}{
									map[string]interface{}{"name": "trainer", "image": fmt.Sprintf("us-docker.pkg.dev/test/trainer:wl-%05d", i)},
								},
							},
						},
					},
				},
			},
			"status": map[string]interface{}{
				"admission": map[string]interface{}{
					"clusterQueue": "cluster-queue",
				},
				"conditions": []interface{}{
					map[string]interface{}{
						"type":    "Evicted",
						"status":  condStatus,
						"reason":  condReason,
						"message": fmt.Sprintf("wl-state-%05d", i),
					},
				},
			},
		}}
		slimObj, err := transform(wl)
		if err != nil {
			tb.Fatalf("transform workload %d: %v", i, err)
		}
		if err := kueueWLIndexer.Add(slimObj); err != nil {
			tb.Fatalf("add workload %d: %v", i, err)
		}
		if slimWL, ok := slimObj.(*unstructured.Unstructured); ok {
			evictionIdx.Upsert(slimWL)
		}
	}

	// 3. Populate 10,000 opted-in Jobs + 40,000 unopted-in slimmed Jobs (50,000 Jobs total)
	//    and 10,000 matching steady-state Hibernaut CRs.
	for i := 0; i < scaleGateHibernautCount; i++ {
		ns := fmt.Sprintf("ns-%02d", i%scaleGateNamespaceCount)
		jobName := fmt.Sprintf("scale-job-%05d", i)
		queueName := fmt.Sprintf("local-queue-%02d", i%scaleGateNamespaceCount)
		smName := workload.ReplicaMigrationName(workload.KindJob, jobName, "", 0, 0)
		podName := fmt.Sprintf("%s-pod-0", jobName)
		podUID := types.UID(fmt.Sprintf("pod-uid-%05d", i))
		jobUID := types.UID(fmt.Sprintf("job-uid-%05d", i))
		nodeName := fmt.Sprintf("gke-spot-node-%04d", i%scaleGateNodeCount)
		evicted := i < scaleGateEvictedCount

		job := &batchv1.Job{
			ObjectMeta: metav1.ObjectMeta{
				Name:          jobName,
				Namespace:     ns,
				UID:           jobUID,
				ManagedFields: dummyManagedFields,
				Labels: map[string]string{
					labelEnabled:                 "true",
					workload.LabelKueueQueueName: queueName,
				},
				Annotations: map[string]string{
					lastAppliedConfigAnnotation: bigLastApplied,
				},
			},
			Spec: batchv1.JobSpec{
				Parallelism: ptr.To(int32(1)),
				Completions: ptr.To(int32(1)),
				Suspend:     ptr.To(evicted),
				Template: corev1.PodTemplateSpec{
					ObjectMeta: metav1.ObjectMeta{
						Labels: map[string]string{
							labelEnabled:                 "true",
							workload.LabelKueueQueueName: queueName,
						},
					},
					Spec: makeOptedJobPodSpec(i),
				},
			},
		}
		slimJobObj, err := transform(job)
		if err != nil {
			tb.Fatalf("transform job %d: %v", i, err)
		}
		if err := jobIndexer.Add(slimJobObj); err != nil {
			tb.Fatalf("add job %d: %v", i, err)
		}

		smPhase := "Running"
		curNode := nodeName
		tgtNode := nodeName
		smAnns := map[string]string{
			lastAppliedConfigAnnotation: bigLastApplied,
		}
		statusObj := map[string]interface{}{
			"phase":        smPhase,
			"activePod":    podName,
			"activePodUID": string(podUID),
			"currentNode":  curNode,
			"targetNode":   tgtNode,
			"kueueEvicted": evicted,
			"crossCluster": false,
			"message":      fmt.Sprintf("steady-state-%05d", i),
		}
		if evicted {
			statusObj["phase"] = "Suspended"
			statusObj["currentNode"] = ""
			statusObj["targetNode"] = ""
			smAnns[workload.AnnotationKueuePreempted] = "true"
		}
		// Seed 100 warm-restore target CRs with committed snapshots + failedRestoreNodes
		// and pre-populate verified snapshotIndexCache entries so /mutate-pods executes the
		// real warm-restore + anti-affinity + CR fingerprint injection path.
		if i < scaleGateWarmRestoreSamples {
			snapID := fmt.Sprintf("a1b2-snap-%05d-1796000000", i)
			statusObj["lastSnapshotID"] = snapID
			statusObj["snapshotBucket"] = "scale-gate-bucket"
			statusObj["containerName"] = "trainer"
			statusObj["failedRestoreNodes"] = []interface{}{"gke-spot-node-0499"}
			ctrl.snapshotIndexCache.PutWithBytes(snapshotIndexCacheKey{
				bucket:             "scale-gate-bucket",
				namespace:          ns,
				contentUID:         snapID,
				preferredContainer: "trainer",
				hmacKeyID:          gcsHMACKeyID,
			}, "trainer", "scale-gate-bucket", 10<<30, now)
		}

		sm := &unstructured.Unstructured{Object: map[string]interface{}{
			"apiVersion": "hibernaut.gke.io/v1alpha1",
			"kind":       "Hibernaut",
			"metadata": map[string]interface{}{
				"name":              smName,
				"namespace":         ns,
				"uid":               fmt.Sprintf("sm-uid-%05d", i),
				"creationTimestamp": now.Add(-10 * time.Minute).UTC().Format(time.RFC3339),
				"finalizers":        []interface{}{gcFinalizer},
				"managedFields":     []interface{}{map[string]interface{}{"manager": "hibernaut-controller"}},
				"labels": map[string]interface{}{
					workload.LabelKueueQueueName: queueName,
				},
				"annotations": func() map[string]interface{} {
					m := make(map[string]interface{}, len(smAnns))
					for k, v := range smAnns {
						m[k] = v
					}
					return m
				}(),
				"ownerReferences": []interface{}{
					map[string]interface{}{
						"apiVersion":         "batch/v1",
						"kind":               "Job",
						"name":               jobName,
						"uid":                string(jobUID),
						"controller":         true,
						"blockOwnerDeletion": true,
					},
				},
			},
			"spec": map[string]interface{}{
				"workloadKind":        workload.KindJob,
				"workloadName":        jobName,
				"jobName":             jobName,
				"logicalKey":          workload.BuildLogicalKey(ns, smName, "", ""),
				"fallbackPolicy":      workload.FallbackColdRestart,
				"explicitWorkloadKey": false,
				"specFingerprint":     specFP,
				"storagePVC":          "gcs://scale-gate-bucket",
			},
			"status": statusObj,
		}}
		slimSMObj, err := transform(sm)
		if err != nil {
			tb.Fatalf("transform hibernaut %d: %v", i, err)
		}
		if err := hibernautIndexer.Add(slimSMObj); err != nil {
			tb.Fatalf("add hibernaut %d: %v", i, err)
		}
		if i < scaleGateWarmRestoreSamples || (i >= scaleGateEvictedCount && i < scaleGateEvictedCount+scaleGateCollisionSamples) {
			if slimSM, ok := slimSMObj.(*unstructured.Unstructured); ok {
				seededCRs = append(seededCRs, slimSM.DeepCopy())
			}
		}
	}

	// Add 40,000 unopted-in slimmed Jobs (representing a realistic 50k-Job cluster where
	// the batch/v1 Job informer is unselected and slimJobForCache strips Template.Spec).
	for i := scaleGateHibernautCount; i < scaleGateHibernautCount+scaleGateUnoptedJobCount; i++ {
		ns := fmt.Sprintf("ns-%02d", i%scaleGateNamespaceCount)
		job := &batchv1.Job{
			ObjectMeta: metav1.ObjectMeta{
				Name:          fmt.Sprintf("bg-batch-job-%05d", i),
				Namespace:     ns,
				UID:           types.UID(fmt.Sprintf("bg-job-uid-%05d", i)),
				ManagedFields: dummyManagedFields,
				Labels: map[string]string{
					"app": fmt.Sprintf("etl-%03d", i%200),
				},
				Annotations: map[string]string{
					lastAppliedConfigAnnotation: bigLastApplied,
				},
			},
			Spec: batchv1.JobSpec{
				Template: corev1.PodTemplateSpec{
					Spec: corev1.PodSpec{
						Containers: []corev1.Container{{
							Name:  "etl",
							Image: fmt.Sprintf("us-docker.pkg.dev/test/etl:v%d", i%50),
							Env:   []corev1.EnvVar{{Name: "BATCH_ID", Value: fmt.Sprintf("batch-%05d", i)}},
						}},
					},
				},
			},
		}
		slimJobObj, err := transform(job)
		if err != nil {
			tb.Fatalf("transform unopted job %d: %v", i, err)
		}
		if err := jobIndexer.Add(slimJobObj); err != nil {
			tb.Fatalf("add unopted job %d: %v", i, err)
		}
	}

	// 4. Stream 100,000 cluster Pods through the exact Pod informer label selector
	//    (10,000 opted-in Pods + 90,000 unopted-in background cluster Pods, including 100 disowned Pods).
	admittedPods := 0
	excludedPods := 0
	admittedDisownedPods := 0
	for i := 0; i < scaleGatePodCount; i++ {
		ns := fmt.Sprintf("ns-%02d", i%scaleGateNamespaceCount)
		if i < scaleGateHibernautCount {
			jobName := fmt.Sprintf("scale-job-%05d", i)
			queueName := fmt.Sprintf("local-queue-%02d", i%scaleGateNamespaceCount)
			smName := workload.ReplicaMigrationName(workload.KindJob, jobName, "", 0, 0)
			nodeName := fmt.Sprintf("gke-spot-node-%04d", i%scaleGateNodeCount)
			p := &corev1.Pod{
				ObjectMeta: metav1.ObjectMeta{
					Name:              fmt.Sprintf("%s-pod-0", jobName),
					Namespace:         ns,
					UID:               types.UID(fmt.Sprintf("pod-uid-%05d", i)),
					CreationTimestamp: metav1.NewTime(now.Add(-5 * time.Minute)),
					ManagedFields:     dummyManagedFields,
					Labels: map[string]string{
						labelEnabled:                 "true",
						workload.LabelMigration:      smName,
						"job-name":                   jobName,
						workload.LabelKueueQueueName: queueName,
					},
					Annotations: map[string]string{
						lastAppliedConfigAnnotation: bigLastApplied,
						"hibernaut.gke.io/injected": "true",
					},
					OwnerReferences: []metav1.OwnerReference{{
						APIVersion:         "batch/v1",
						Kind:               "Job",
						Name:               jobName,
						UID:                types.UID(fmt.Sprintf("job-uid-%05d", i)),
						Controller:         ptr.To(true),
						BlockOwnerDeletion: ptr.To(true),
					}},
				},
				Spec: makeOptedJobPodSpec(i),
				Status: corev1.PodStatus{
					Phase:  corev1.PodRunning,
					PodIP:  fmt.Sprintf("10.10.%d.%d", (i/256)%256, i%256),
					HostIP: fmt.Sprintf("10.128.%d.%d", (i%scaleGateNodeCount)/256, (i%scaleGateNodeCount)%256),
					ContainerStatuses: []corev1.ContainerStatus{{
						Name:  "trainer",
						Ready: true,
						State: corev1.ContainerState{Running: &corev1.ContainerStateRunning{}},
					}},
				},
			}
			p.Spec.NodeName = nodeName
			if i < scaleGateEvictedCount {
				p.Status.Phase = corev1.PodSucceeded
			}
			if i >= scaleGateEvictedCount && i < scaleGateEvictedCount+scaleGateCollisionSamples {
				seededPods = append(seededPods, p.DeepCopy())
			}
			if podSelector.Matches(labels.Set(p.Labels)) {
				slimObj, err := transform(p)
				if err != nil {
					tb.Fatalf("transform pod %d: %v", i, err)
				}
				if err := podIndexer.Add(slimObj); err != nil {
					tb.Fatalf("add pod %d: %v", i, err)
				}
				admittedPods++
			}
			continue
		}

		lbls := map[string]string{"app": "cluster-bg-service"}
		if i < scaleGateHibernautCount+100 {
			idx := i - scaleGateHibernautCount
			smName := workload.ReplicaMigrationName(workload.KindJob, fmt.Sprintf("scale-job-%05d", idx), "", 0, 0)
			lbls[workload.LabelMigration] = smName
		}
		if podSelector.Matches(labels.Set(lbls)) {
			tb.Fatalf("unopted-in pod %d unexpectedly matched enabled selector", i)
		}
		excludedPods++
		if disownedSelector.Matches(labels.Set(lbls)) {
			idx := i - scaleGateHibernautCount
			p := &corev1.Pod{
				ObjectMeta: metav1.ObjectMeta{
					Name:          fmt.Sprintf("disowned-pod-%03d", idx),
					Namespace:     fmt.Sprintf("ns-%02d", idx%scaleGateNamespaceCount),
					UID:           types.UID(fmt.Sprintf("disowned-uid-%03d", idx)),
					ManagedFields: dummyManagedFields,
					Labels:        lbls,
					Annotations: map[string]string{
						workload.AnnotationDisownedOnPreemption: "true",
					},
				},
				Status: corev1.PodStatus{Phase: corev1.PodFailed},
			}
			slimObj, err := transform(p)
			if err != nil {
				tb.Fatalf("transform disowned pod %d: %v", idx, err)
			}
			if err := disownedPodIndexer.Add(slimObj); err != nil {
				tb.Fatalf("add disowned pod %d: %v", idx, err)
			}
			admittedDisownedPods++
		}
	}

	k8sClient := k8sfake.NewSimpleClientset(seededPods...)
	scheme := k8sruntime.NewScheme()
	dynClient := dynamicfake.NewSimpleDynamicClientWithCustomListKinds(scheme, map[schema.GroupVersionResource]string{
		hibernautGVR:            "HibernautList",
		jobSetGVR:               "JobSetList",
		pyTorchJobGVR:           "PyTorchJobList",
		kueueWorkloadV1Beta1GVR: "WorkloadList",
		kueueWorkloadV1Beta2GVR: "WorkloadList",
		computeClassGVR:         "ComputeClassList",
	}, seededCRs...)

	k8sClient.PrependReactor("list", "*", func(action k8stesting.Action) (bool, k8sruntime.Object, error) {
		liveListCalls.Add(1)
		return false, nil, nil
	})
	k8sClient.PrependReactor("get", "pods", func(action k8stesting.Action) (bool, k8sruntime.Object, error) {
		livePodGetCalls.Add(1)
		return false, nil, nil
	})
	dynClient.PrependReactor("list", "*", func(action k8stesting.Action) (bool, k8sruntime.Object, error) {
		liveListCalls.Add(1)
		return false, nil, nil
	})

	ctrl.clientset = k8sClient
	ctrl.dynClient = dynClient

	ctrl.informersMu.Lock()
	ctrl.nodeLister = corelisters.NewNodeLister(nodeIndexer)
	ctrl.nodeInformerSynced = alwaysSynced
	ctrl.jobLister = batchlisters.NewJobLister(jobIndexer)
	ctrl.jobInformerSynced = alwaysSynced
	ctrl.stsLister = appslisters.NewStatefulSetLister(stsIndexer)
	ctrl.stsInformerSynced = alwaysSynced
	deployIndexer := cache.NewIndexer(cache.MetaNamespaceKeyFunc, cache.Indexers{cache.NamespaceIndex: cache.MetaNamespaceIndexFunc})
	rsIndexer := cache.NewIndexer(cache.MetaNamespaceKeyFunc, cache.Indexers{cache.NamespaceIndex: cache.MetaNamespaceIndexFunc})
	ctrl.deployLister = appslisters.NewDeploymentLister(deployIndexer)
	ctrl.deployInformerSynced = alwaysSynced
	ctrl.rsLister = appslisters.NewReplicaSetLister(rsIndexer)
	ctrl.rsInformerSynced = alwaysSynced
	ctrl.podIndexer = podIndexer
	ctrl.podLister = corelisters.NewPodLister(podIndexer)
	ctrl.podInformerSynced = alwaysSynced
	ctrl.disownedPodIndexer = disownedPodIndexer
	ctrl.disownedPodLister = corelisters.NewPodLister(disownedPodIndexer)
	ctrl.disownedPodInformerSynced = alwaysSynced
	ctrl.hibernautLister = cache.NewGenericLister(hibernautIndexer, hibernautGVR.GroupResource())
	ctrl.hibernautInformerSynced = alwaysSynced
	ctrl.jobSetLister = cache.NewGenericLister(jobSetIndexer, jobSetGVR.GroupResource())
	ctrl.jobSetInformerSynced = alwaysSynced
	ctrl.pyTorchJobLister = cache.NewGenericLister(ptjIndexer, pyTorchJobGVR.GroupResource())
	ctrl.pyTorchJobInformerSynced = alwaysSynced
	ctrl.kueueWorkloadLister = cache.NewGenericLister(kueueWLIndexer, kueueWorkloadV1Beta1GVR.GroupResource())
	ctrl.kueueWorkloadInformerSynced = alwaysSynced
	ctrl.kueueEvictionIdx = evictionIdx
	ctrl.kueueEvictionIdxReady.Store(true)
	ctrl.informerGen.Store(1)
	ctrl.informersSynced.Store(true)
	ctrl.informersMu.Unlock()

	marshalReview := func(uid, ns string, pod *corev1.Pod) []byte {
		rawPod, err := json.Marshal(pod)
		if err != nil {
			tb.Fatalf("marshal webhook pod %s: %v", pod.Name, err)
		}
		review := admissionv1.AdmissionReview{
			TypeMeta: metav1.TypeMeta{APIVersion: "admission.k8s.io/v1", Kind: "AdmissionReview"},
			Request: &admissionv1.AdmissionRequest{
				UID:       types.UID(uid),
				Namespace: ns,
				Operation: admissionv1.Create,
				Object:    k8sruntime.RawExtension{Raw: rawPod},
			},
		}
		rawReview, err := json.Marshal(review)
		if err != nil {
			tb.Fatalf("marshal admission review %s: %v", uid, err)
		}
		return rawReview
	}

	// Build 100 warm-restore opted-in replacement Pods targeting seeded Suspended CRs with committed snapshots.
	warmRestoreBodies := make([][]byte, 0, scaleGateWarmRestoreSamples)
	for i := 0; i < scaleGateWarmRestoreSamples; i++ {
		ns := fmt.Sprintf("ns-%02d", i%scaleGateNamespaceCount)
		queueName := fmt.Sprintf("local-queue-%02d", i%scaleGateNamespaceCount)
		jobName := fmt.Sprintf("scale-job-%05d", i)
		pod := &corev1.Pod{
			ObjectMeta: metav1.ObjectMeta{
				Name:      fmt.Sprintf("%s-replacement-%03d", jobName, i),
				Namespace: ns,
				Labels: map[string]string{
					labelEnabled:                 "true",
					"job-name":                   jobName,
					workload.LabelKueueQueueName: queueName,
				},
				OwnerReferences: []metav1.OwnerReference{{
					APIVersion:         "batch/v1",
					Kind:               "Job",
					Name:               jobName,
					UID:                types.UID(fmt.Sprintf("job-uid-%05d", i)),
					Controller:         ptr.To(true),
					BlockOwnerDeletion: ptr.To(true),
				}},
			},
			Spec: makeOptedJobPodSpec(i),
		}
		warmRestoreBodies = append(warmRestoreBodies, marshalReview(fmt.Sprintf("warm-uid-%03d", i), ns, pod))
	}

	// Build 50 colliding opted-in Pods targeting seeded Running CRs with active live Pods
	// (exercises podByMigrationIndex + live Pods.Get WorkloadKeyCollision confirmation).
	collisionBodies := make([][]byte, 0, scaleGateCollisionSamples)
	for offset := 0; offset < scaleGateCollisionSamples; offset++ {
		i := scaleGateEvictedCount + offset
		ns := fmt.Sprintf("ns-%02d", i%scaleGateNamespaceCount)
		queueName := fmt.Sprintf("local-queue-%02d", i%scaleGateNamespaceCount)
		jobName := fmt.Sprintf("scale-job-%05d", i)
		pod := &corev1.Pod{
			ObjectMeta: metav1.ObjectMeta{
				Name:      fmt.Sprintf("%s-collider-%03d", jobName, offset),
				Namespace: ns,
				Labels: map[string]string{
					labelEnabled:                 "true",
					"job-name":                   jobName,
					workload.LabelKueueQueueName: queueName,
				},
				OwnerReferences: []metav1.OwnerReference{{
					APIVersion:         "batch/v1",
					Kind:               "Job",
					Name:               jobName,
					UID:                types.UID(fmt.Sprintf("job-uid-%05d", i)),
					Controller:         ptr.To(true),
					BlockOwnerDeletion: ptr.To(true),
				}},
			},
			Spec: makeOptedJobPodSpec(i),
		}
		collisionBodies = append(collisionBodies, marshalReview(fmt.Sprintf("col-uid-%03d", offset), ns, pod))
	}

	// Build 50 unopted-in Pods measured separately so they never dilute opted-in webhook p99.
	unoptedBodies := make([][]byte, 0, scaleGateUnoptedWebhookCount)
	for i := 0; i < scaleGateUnoptedWebhookCount; i++ {
		ns := fmt.Sprintf("ns-%02d", i%scaleGateNamespaceCount)
		pod := &corev1.Pod{
			ObjectMeta: metav1.ObjectMeta{
				Name:      fmt.Sprintf("bg-unopted-pod-%03d", i),
				Namespace: ns,
				Labels:    map[string]string{"app": fmt.Sprintf("web-%02d", i%10)},
			},
			Spec: corev1.PodSpec{
				Containers: []corev1.Container{{Name: "web", Image: "nginx:1.27"}},
			},
		}
		unoptedBodies = append(unoptedBodies, marshalReview(fmt.Sprintf("unopt-uid-%03d", i), ns, pod))
	}

	return &scaleGateFixture{
		ctrl:                 ctrl,
		gcsServer:            gcsSrv,
		liveListCalls:        &liveListCalls,
		livePodGetCalls:      &livePodGetCalls,
		admittedPods:         admittedPods,
		excludedPods:         excludedPods,
		admittedDisownedPods: admittedDisownedPods,
		warmRestoreBodies:    warmRestoreBodies,
		collisionBodies:      collisionBodies,
		unoptedBodies:        unoptedBodies,
		now:                  now,
	}
}

func TestControllerScaleGateLargeCluster(t *testing.T) {
	resetControllerLatencyHistogramsForTest()

	fixtureStart := time.Now()
	fx := buildScaleGateFixture(t)
	fixtureDur := time.Since(fixtureStart)

	if fx.admittedPods != scaleGateHibernautCount {
		t.Fatalf("expected %d admitted opted-in pods, got %d", scaleGateHibernautCount, fx.admittedPods)
	}
	if fx.excludedPods != scaleGatePodCount-scaleGateHibernautCount {
		t.Fatalf("expected %d excluded unopted-in pods, got %d", scaleGatePodCount-scaleGateHibernautCount, fx.excludedPods)
	}
	if fx.admittedDisownedPods != 100 {
		t.Fatalf("expected 100 admitted disowned pods, got %d", fx.admittedDisownedPods)
	}
	if gotEvicted := fx.ctrl.kueueEvictionIdx.EvictedWorkloadCount(); gotEvicted != scaleGateEvictedCount {
		t.Fatalf("expected %d evicted workloads in incremental index, got %d", scaleGateEvictedCount, gotEvicted)
	}

	ctx := context.Background()

	// Warm up one pass and reclaim fixture-construction temporaries before measuring RSS and steady-state latency.
	fx.ctrl.reconcileWorkloads(ctx)
	runtime.GC()
	debug.FreeOSMemory()

	reconcilePasses := 10
	if scaleGateRaceDetectorEnabled {
		reconcilePasses = 3
	}
	reconcileDurations := make([]time.Duration, 0, reconcilePasses)
	for pass := 0; pass < reconcilePasses; pass++ {
		start := time.Now()
		fx.ctrl.reconcileWorkloads(ctx)
		reconcileDurations = append(reconcileDurations, time.Since(start))
	}

	optedInWebhookDurations := make([]time.Duration, 0, len(fx.warmRestoreBodies)+len(fx.collisionBodies))
	warmRestorePatched := 0
	for i, body := range fx.warmRestoreBodies {
		req := httptest.NewRequest(http.MethodPost, "/mutate-pods", bytes.NewReader(body))
		rec := httptest.NewRecorder()
		start := time.Now()
		fx.ctrl.handleMutatePods(rec, req)
		optedInWebhookDurations = append(optedInWebhookDurations, time.Since(start))
		if rec.Code != http.StatusOK {
			t.Fatalf("warm-restore webhook request %d returned HTTP %d: %s", i, rec.Code, rec.Body.String())
		}
		var out admissionv1.AdmissionReview
		if err := json.Unmarshal(rec.Body.Bytes(), &out); err != nil || out.Response == nil || !out.Response.Allowed {
			t.Fatalf("warm-restore webhook request %d failed or denied: err=%v resp=%+v", i, err, out.Response)
		}
		patchStr := string(out.Response.Patch)
		if strings.Contains(patchStr, "restore-from") && strings.Contains(patchStr, "gke-spot-node-0499") {
			warmRestorePatched++
		}
	}

	collisionBypassed := 0
	for i, body := range fx.collisionBodies {
		req := httptest.NewRequest(http.MethodPost, "/mutate-pods", bytes.NewReader(body))
		rec := httptest.NewRecorder()
		start := time.Now()
		fx.ctrl.handleMutatePods(rec, req)
		optedInWebhookDurations = append(optedInWebhookDurations, time.Since(start))
		if rec.Code != http.StatusOK {
			t.Fatalf("collision webhook request %d returned HTTP %d: %s", i, rec.Code, rec.Body.String())
		}
		var out admissionv1.AdmissionReview
		if err := json.Unmarshal(rec.Body.Bytes(), &out); err != nil || out.Response == nil || !out.Response.Allowed {
			t.Fatalf("collision webhook request %d failed or denied: err=%v resp=%+v", i, err, out.Response)
		}
		patchStr := string(out.Response.Patch)
		if strings.Contains(patchStr, "bypassed") {
			collisionBypassed++
		}
	}

	unoptedWebhookDurations := make([]time.Duration, 0, len(fx.unoptedBodies))
	for i, body := range fx.unoptedBodies {
		req := httptest.NewRequest(http.MethodPost, "/mutate-pods", bytes.NewReader(body))
		rec := httptest.NewRecorder()
		start := time.Now()
		fx.ctrl.handleMutatePods(rec, req)
		unoptedWebhookDurations = append(unoptedWebhookDurations, time.Since(start))
		if rec.Code != http.StatusOK {
			t.Fatalf("unopted webhook request %d returned HTTP %d: %s", i, rec.Code, rec.Body.String())
		}
	}

	if warmRestorePatched != scaleGateWarmRestoreSamples {
		t.Fatalf("expected all %d warm-restore webhook requests to emit restore-from + anti-affinity patches, got %d",
			scaleGateWarmRestoreSamples, warmRestorePatched)
	}
	if collisionBypassed != scaleGateCollisionSamples {
		t.Fatalf("expected all %d collision webhook requests to trigger WorkloadKeyCollision bypass, got %d",
			scaleGateCollisionSamples, collisionBypassed)
	}
	if fx.livePodGetCalls.Load() < scaleGateCollisionSamples {
		t.Fatalf("expected >=%d live Pods.Get collision confirmations, got %d",
			scaleGateCollisionSamples, fx.livePodGetCalls.Load())
	}
	if lists := fx.liveListCalls.Load(); lists != 0 {
		t.Fatalf("expected 0 live apiserver List calls during steady-state scale gate, got %d", lists)
	}

	runtime.GC()
	var memStats runtime.MemStats
	runtime.ReadMemStats(&memStats)
	rssBytes, hasRSS := readProcessRSSBytes()

	recP50 := percentileDuration(reconcileDurations, 0.50)
	recP99 := percentileDuration(reconcileDurations, 0.99)
	recMax := percentileDuration(reconcileDurations, 1.00)
	whP50 := percentileDuration(optedInWebhookDurations, 0.50)
	whP99 := percentileDuration(optedInWebhookDurations, 0.99)
	whMax := percentileDuration(optedInWebhookDurations, 1.00)
	unoptP99 := percentileDuration(unoptedWebhookDurations, 0.99)

	heapAllocMiB := float64(memStats.HeapAlloc) / (1024 * 1024)
	heapInuseMiB := float64(memStats.HeapInuse) / (1024 * 1024)
	rssMiB := float64(rssBytes) / (1024 * 1024)

	t.Logf(
		"SCALE_GATE_REPORT workloads=%d jobs=%d (opted=%d unopted_slim=%d) pods=%d (cached=%d disowned=%d excluded=%d) hibernauts=%d nodes=%d fixture=%s reconcile_p50=%s reconcile_p99=%s reconcile_max=%s opted_webhook_p50=%s opted_webhook_p99=%s opted_webhook_max=%s unopted_webhook_p99=%s warm_restore_patched=%d collision_bypassed=%d live_pod_gets=%d heap_alloc_mib=%.1f heap_inuse_mib=%.1f rss_mib=%.1f live_lists=%d",
		scaleGateWorkloadCount,
		scaleGateHibernautCount+scaleGateUnoptedJobCount,
		scaleGateHibernautCount,
		scaleGateUnoptedJobCount,
		scaleGatePodCount,
		fx.admittedPods,
		fx.admittedDisownedPods,
		fx.excludedPods,
		scaleGateHibernautCount,
		scaleGateNodeCount,
		fixtureDur.Round(time.Millisecond),
		recP50.Round(time.Microsecond),
		recP99.Round(time.Microsecond),
		recMax.Round(time.Microsecond),
		whP50.Round(time.Microsecond),
		whP99.Round(time.Microsecond),
		whMax.Round(time.Microsecond),
		unoptP99.Round(time.Microsecond),
		warmRestorePatched,
		collisionBypassed,
		fx.livePodGetCalls.Load(),
		heapAllocMiB,
		heapInuseMiB,
		rssMiB,
		fx.liveListCalls.Load(),
	)

	// Gate thresholds from v0.2.0-rc.1 Phase 1 scale targets:
	// reconcile pass p99 < 1s, opted-in webhook p99 < 150ms, RSS < 1.5 GiB (1536 MiB).
	// Under -race, Go TSAN adds ~5x CPU and >1 GiB shadow memory overhead, so -race runs
	// execute the full 50k/100k/10k fixture for concurrency safety and enforce HeapAlloc
	// and opted-in webhook latency bounds while relaxing TSAN-inflated RSS and reconcile CPU ceilings.
	reconcileMaxP99 := time.Second
	if scaleGateRaceDetectorEnabled {
		reconcileMaxP99 = 5 * time.Second
	}
	if recP99 >= reconcileMaxP99 {
		t.Fatalf("reconcile pass p99 %s exceeded %s scale gate threshold (race=%v)", recP99, reconcileMaxP99, scaleGateRaceDetectorEnabled)
	}
	if whP99 >= 150*time.Millisecond {
		t.Fatalf("opted-in webhook mutate p99 %s exceeded 150ms scale gate threshold", whP99)
	}
	const maxRSSBytes = 1536 * 1024 * 1024 // 1.5 GiB
	if hasRSS && !scaleGateRaceDetectorEnabled && rssBytes >= maxRSSBytes {
		t.Fatalf("process RSS %.1f MiB exceeded 1536 MiB (1.5 GiB) scale gate threshold", rssMiB)
	}
	if memStats.HeapAlloc >= maxRSSBytes {
		t.Fatalf("HeapAlloc %.1f MiB exceeded 1536 MiB (1.5 GiB) scale gate threshold", heapAllocMiB)
	}

	// Verify latency histograms captured every pass and webhook call.
	var metricsBuf strings.Builder
	renderControllerLatencyHistograms(&metricsBuf)
	metricsText := metricsBuf.String()
	wantRecCount := fmt.Sprintf("hibernaut_controller_reconcile_pass_duration_seconds_count %d", reconcilePasses+1)
	if !strings.Contains(metricsText, wantRecCount) {
		t.Fatalf("expected %q in histogram metrics output:\n%s", wantRecCount, metricsText)
	}
	totalWH := len(fx.warmRestoreBodies) + len(fx.collisionBodies) + len(fx.unoptedBodies)
	wantWHCount := fmt.Sprintf("hibernaut_controller_webhook_mutate_duration_seconds_count %d", totalWH)
	if !strings.Contains(metricsText, wantWHCount) {
		t.Fatalf("expected %q in histogram metrics output:\n%s", wantWHCount, metricsText)
	}
}

func BenchmarkControllerScaleGateLargeCluster(b *testing.B) {
	fx := buildScaleGateFixture(b)
	ctx := context.Background()
	fx.ctrl.reconcileWorkloads(ctx)
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		fx.ctrl.reconcileWorkloads(ctx)
	}
}
