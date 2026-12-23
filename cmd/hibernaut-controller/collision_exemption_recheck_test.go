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
	"errors"
	"fmt"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/go-logr/logr"
	admissionv1 "k8s.io/api/admission/v1"
	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/api/resource"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/types"
	dynamicfake "k8s.io/client-go/dynamic/fake"
	k8sfake "k8s.io/client-go/kubernetes/fake"
	k8stesting "k8s.io/client-go/testing"
	"k8s.io/client-go/tools/cache"

	"github.com/gke-labs/hibernaut/pkg/gcsstore"
	"github.com/gke-labs/hibernaut/pkg/workload"
)

func TestDeferredKillCollisionExemptionLiveRecheck(t *testing.T) {
	t.Setenv("GCE_ACCESS_TOKEN", "fake-unit-test-token")
	ctx := context.Background()
	baseNow := time.Date(2026, 12, 15, 14, 0, 0, 0, time.UTC)

	gcsCli, _ := newFakeControllerGCS(t, "recheck-bkt", "hibernaut")
	gcsCli.NamespaceIsolation = true
	snapID := workload.FormatShardedSnapshotID("recheck-snap", time.Unix(1796004000, 0))
	seedCommittedSnapshotInFakeGCS(t, gcsCli, "ml", snapID, "trainer")

	makeCustomPod := func(name string, uid types.UID, phase corev1.PodPhase) *corev1.Pod {
		return &corev1.Pod{
			ObjectMeta: metav1.ObjectMeta{
				Name:        name,
				Namespace:   "ml",
				UID:         uid,
				Labels:      map[string]string{labelEnabled: "true"},
				Annotations: map[string]string{workload.AnnotationWorkloadKey: "recheck-ctrl-job"},
			},
			Spec: corev1.PodSpec{
				Containers: []corev1.Container{{
					Name:  "trainer",
					Image: "pytorch:2.5",
					Resources: corev1.ResourceRequirements{
						Limits: corev1.ResourceList{"nvidia.com/gpu": resource.MustParse("1")},
					},
				}},
			},
			Status: corev1.PodStatus{Phase: phase},
		}
	}

	srcPod := makeCustomPod("src-pod-0", "uid-src-recheck", corev1.PodRunning)
	target, ok := workload.ResolvePodTarget(srcPod)
	if !ok {
		t.Fatal("failed to resolve pod target")
	}
	srcPod.Labels[workload.LabelMigration] = target.HibernautName
	srcPod.Annotations["hibernaut.gke.io/migration-name"] = target.HibernautName
	replPod := makeCustomPod("repl-pod-1", "uid-repl-recheck", corev1.PodPending)
	rawRepl, _ := json.Marshal(replPod)

	makeSM := func(status map[string]interface{}) *unstructured.Unstructured {
		return &unstructured.Unstructured{
			Object: map[string]interface{}{
				"apiVersion": "hibernaut.gke.io/v1alpha1",
				"kind":       "Hibernaut",
				"metadata":   map[string]interface{}{"name": target.HibernautName, "namespace": "ml"},
				"spec": map[string]interface{}{
					"workloadKind":        workload.KindPod,
					"workloadName":        srcPod.Name,
					"logicalKey":          target.LogicalKey,
					"explicitWorkloadKey": true,
				},
				"status": status,
			},
		}
	}

	t.Run("initial check skips redundant CR GET and live recheck rejects stale exemption", func(t *testing.T) {
		podIdx := cache.NewIndexer(cache.MetaNamespaceKeyFunc, cache.Indexers{
			cache.NamespaceIndex: cache.MetaNamespaceIndexFunc,
			podByMigrationIndex:  podMigrationIndexFunc,
		})
		_ = podIdx.Add(srcPod.DeepCopy())
		staleSM := makeSM(map[string]interface{}{
			"phase":                    "Snapshotting",
			"activePod":                srcPod.Name,
			"activePodUID":             string(srcPod.UID),
			"inProgressSnapshotID":     snapID,
			"inProgressSnapshotBucket": "recheck-bkt",
			"captureDeadline":          baseNow.Add(90 * time.Second).Format(time.RFC3339),
			"containerName":            "trainer",
		})
		liveSM := makeSM(map[string]interface{}{
			"phase":        "Running",
			"activePod":    srcPod.Name,
			"activePodUID": string(srcPod.UID),
		})
		scheme, listKinds := newAdmissionFencingDynamicScheme(t)
		dynClient := dynamicfake.NewSimpleDynamicClientWithCustomListKinds(scheme, listKinds, liveSM)
		var smGets atomic.Int32
		dynClient.PrependReactor("get", "hibernauts", func(action k8stesting.Action) (bool, runtime.Object, error) {
			smGets.Add(1)
			return false, nil, nil
		})
		k8sClient := k8sfake.NewSimpleClientset(srcPod.DeepCopy())
		ctrl := &Controller{
			clientset:                k8sClient,
			webhookClientset:         k8sClient,
			dynClient:                dynClient,
			webhookDynClient:         dynClient,
			standbyPodIndexer:        podIdx,
			standbyPodInformerSynced: func() bool { return true },
			nowFn:                    func() time.Time { return baseNow },
			log:                      logr.Discard(),
		}
		colliding, _, _, exempted := ctrl.detectWorkloadKeyCollisionAtAdmissionDetailed(ctx, "ml", target.HibernautName, replPod, staleSM)
		if colliding || len(exempted) != 1 || exempted[0].name != srcPod.Name {
			t.Fatalf("expected initial check to reuse preExistingSM and defer recheck, got colliding=%v exempted=%+v", colliding, exempted)
		}
		if got := smGets.Load(); got != 0 {
			t.Fatalf("expected 0 redundant hibernauts GETs in detectWorkloadKeyCollisionAtAdmissionDetailed, got %d", got)
		}
		reColliding, podName, _, reErr := ctrl.recheckDeferredKillCollisionExemptions(ctx, "ml", target.HibernautName, replPod, exempted)
		if reErr != nil || !reColliding || podName != srcPod.Name {
			t.Fatalf("expected live recheck to fail closed against live Running CR, got colliding=%v pod=%q err=%v", reColliding, podName, reErr)
		}
	})

	t.Run("capture watchdog closing mid-admission bypasses newcomer while source pod is active", func(t *testing.T) {
		var clockMu sync.Mutex
		curNow := baseNow
		podIdx := cache.NewIndexer(cache.MetaNamespaceKeyFunc, cache.Indexers{
			cache.NamespaceIndex: cache.MetaNamespaceIndexFunc,
			podByMigrationIndex:  podMigrationIndexFunc,
		})
		_ = podIdx.Add(srcPod.DeepCopy())
		sm := makeSM(map[string]interface{}{
			"phase":                    "Snapshotting",
			"activePod":                srcPod.Name,
			"activePodUID":             string(srcPod.UID),
			"inProgressSnapshotID":     snapID,
			"inProgressSnapshotBucket": "recheck-bkt",
			"captureDeadline":          baseNow.Add(60 * time.Second).Format(time.RFC3339),
			"containerName":            "trainer",
		})
		scheme, listKinds := newAdmissionFencingDynamicScheme(t)
		dynClient := dynamicfake.NewSimpleDynamicClientWithCustomListKinds(scheme, listKinds, sm)
		var smGets atomic.Int32
		dynClient.PrependReactor("get", "hibernauts", func(action k8stesting.Action) (bool, runtime.Object, error) {
			// Advance past captureDeadline + 30s grace on the final live re-check (get #2).
			if smGets.Add(1) >= 2 {
				clockMu.Lock()
				curNow = baseNow.Add(5 * time.Minute)
				clockMu.Unlock()
			}
			return false, nil, nil
		})
		k8sClient := k8sfake.NewSimpleClientset(srcPod.DeepCopy())
		ctrl := &Controller{
			clientset:                k8sClient,
			webhookClientset:         k8sClient,
			dynClient:                dynClient,
			webhookDynClient:         dynClient,
			gcsClient:                gcsCli,
			localBucket:              "recheck-bkt",
			standbyPodIndexer:        podIdx,
			standbyPodInformerSynced: func() bool { return true },
			nowFn: func() time.Time {
				clockMu.Lock()
				defer clockMu.Unlock()
				return curNow
			},
			log: logr.Discard(),
		}
		resp := ctrl.mutatePod(ctx, &admissionv1.AdmissionRequest{
			UID:       "req-recheck-expire",
			Namespace: "ml",
			Operation: admissionv1.Create,
			Object:    runtime.RawExtension{Raw: rawRepl},
		})
		if !resp.Allowed || !strings.Contains(string(resp.Patch), workload.AnnotationBypassed) {
			t.Fatalf("expected newcomer bypassed when capture watchdog closed mid-admission, got allowed=%v patch=%s", resp.Allowed, string(resp.Patch))
		}
	})

	t.Run("capture watchdog closing mid-admission still allows newcomer if source pod already terminated", func(t *testing.T) {
		var clockMu sync.Mutex
		curNow := baseNow
		podIdx := cache.NewIndexer(cache.MetaNamespaceKeyFunc, cache.Indexers{
			cache.NamespaceIndex: cache.MetaNamespaceIndexFunc,
			podByMigrationIndex:  podMigrationIndexFunc,
		})
		_ = podIdx.Add(srcPod.DeepCopy())
		sm := makeSM(map[string]interface{}{
			"phase":                    "Snapshotting",
			"activePod":                srcPod.Name,
			"activePodUID":             string(srcPod.UID),
			"inProgressSnapshotID":     snapID,
			"inProgressSnapshotBucket": "recheck-bkt",
			"captureDeadline":          baseNow.Add(60 * time.Second).Format(time.RFC3339),
			"containerName":            "trainer",
		})
		scheme, listKinds := newAdmissionFencingDynamicScheme(t)
		dynClient := dynamicfake.NewSimpleDynamicClientWithCustomListKinds(scheme, listKinds, sm)
		k8sClient := k8sfake.NewSimpleClientset(srcPod.DeepCopy())
		var smGets atomic.Int32
		dynClient.PrependReactor("get", "hibernauts", func(action k8stesting.Action) (bool, runtime.Object, error) {
			if smGets.Add(1) == 2 {
				clockMu.Lock()
				curNow = baseNow.Add(5 * time.Minute)
				clockMu.Unlock()
				_ = k8sClient.CoreV1().Pods("ml").Delete(ctx, srcPod.Name, metav1.DeleteOptions{})
			}
			return false, nil, nil
		})
		ctrl := &Controller{
			clientset:                k8sClient,
			webhookClientset:         k8sClient,
			dynClient:                dynClient,
			webhookDynClient:         dynClient,
			gcsClient:                gcsCli,
			localBucket:              "recheck-bkt",
			standbyPodIndexer:        podIdx,
			standbyPodInformerSynced: func() bool { return true },
			nowFn: func() time.Time {
				clockMu.Lock()
				defer clockMu.Unlock()
				return curNow
			},
			log: logr.Discard(),
		}
		resp := ctrl.mutatePod(ctx, &admissionv1.AdmissionRequest{
			UID:       "req-recheck-gone",
			Namespace: "ml",
			Operation: admissionv1.Create,
			Object:    runtime.RawExtension{Raw: rawRepl},
		})
		if !resp.Allowed || strings.Contains(string(resp.Patch), workload.AnnotationBypassed) {
			t.Fatalf("expected newcomer admitted when source pod deleted before re-check, got allowed=%v patch=%s", resp.Allowed, string(resp.Patch))
		}
	})

	t.Run("pass2 reinvocation mid-admission expiry unwinds all Hibernaut mutations cleanly", func(t *testing.T) {
		var clockMu sync.Mutex
		curNow := baseNow
		podIdx := cache.NewIndexer(cache.MetaNamespaceKeyFunc, cache.Indexers{
			cache.NamespaceIndex: cache.MetaNamespaceIndexFunc,
			podByMigrationIndex:  podMigrationIndexFunc,
		})
		_ = podIdx.Add(srcPod.DeepCopy())
		sm := makeSM(map[string]interface{}{
			"phase":                    "Snapshotting",
			"activePod":                srcPod.Name,
			"activePodUID":             string(srcPod.UID),
			"inProgressSnapshotID":     snapID,
			"inProgressSnapshotBucket": "recheck-bkt",
			"captureDeadline":          baseNow.Add(60 * time.Second).Format(time.RFC3339),
			"containerName":            "trainer",
		})
		scheme, listKinds := newAdmissionFencingDynamicScheme(t)
		dynClient := dynamicfake.NewSimpleDynamicClientWithCustomListKinds(scheme, listKinds, sm)
		var expireOnPass2 atomic.Bool
		var pass2Gets atomic.Int32
		dynClient.PrependReactor("get", "hibernauts", func(action k8stesting.Action) (bool, runtime.Object, error) {
			if expireOnPass2.Load() && pass2Gets.Add(1) >= 2 {
				clockMu.Lock()
				curNow = baseNow.Add(5 * time.Minute)
				clockMu.Unlock()
			}
			return false, nil, nil
		})
		k8sClient := k8sfake.NewSimpleClientset(srcPod.DeepCopy())
		ctrl := &Controller{
			clientset:                k8sClient,
			webhookClientset:         k8sClient,
			dynClient:                dynClient,
			webhookDynClient:         dynClient,
			gcsClient:                gcsCli,
			localBucket:              "recheck-bkt",
			prestopHMACKey:           []byte("0123456789abcdef0123456789abcdef"),
			standbyPodIndexer:        podIdx,
			standbyPodInformerSynced: func() bool { return true },
			nowFn: func() time.Time {
				clockMu.Lock()
				defer clockMu.Unlock()
				return curNow
			},
			log: logr.Discard(),
		}
		origPod := replPod.DeepCopy()
		origPod.Spec.Containers[0].Command = []string{"python3", "train.py"}
		rawOrig, _ := json.Marshal(origPod)
		resp1 := ctrl.mutatePod(ctx, &admissionv1.AdmissionRequest{
			UID:       "req-pass1-ex",
			Namespace: "ml",
			Operation: admissionv1.Create,
			Object:    runtime.RawExtension{Raw: rawOrig},
		})
		if !resp1.Allowed {
			t.Fatalf("pass 1 denied: %+v", resp1.Result)
		}
		pass1Pod := applyAdmissionPodPatchForTest(t, origPod, resp1.Patch)
		if pass1Pod.Annotations["hibernaut.gke.io/injected"] != "true" {
			t.Fatalf("expected pass 1 to inject pod, got annotations=%+v", pass1Pod.Annotations)
		}

		// Reset CR status/gets and invoke Pass 2 where capture watchdog expires before recheck.
		expireOnPass2.Store(true)
		rawPass1, _ := json.Marshal(pass1Pod)
		resp2 := ctrl.mutatePod(ctx, &admissionv1.AdmissionRequest{
			UID:       "req-pass2-ex",
			Namespace: "ml",
			Operation: admissionv1.Create,
			Object:    runtime.RawExtension{Raw: rawPass1},
		})
		if !resp2.Allowed || !strings.Contains(string(resp2.Patch), workload.AnnotationBypassed) {
			t.Fatalf("expected pass 2 bypass on mid-admission expiry, got allowed=%v patch=%s", resp2.Allowed, string(resp2.Patch))
		}
		unwound := applyAdmissionPodPatchForTest(t, pass1Pod, resp2.Patch)
		if unwound.Annotations["hibernaut.gke.io/injected"] != "" {
			t.Fatalf("expected injected annotation cleared, got %+v", unwound.Annotations)
		}
		if len(unwound.Spec.InitContainers) != 0 {
			t.Fatalf("expected zero initContainers after unwind, got %+v", unwound.Spec.InitContainers)
		}
		for _, v := range unwound.Spec.Volumes {
			if workload.IsReservedHibernautVolumeName(v.Name) {
				t.Fatalf("expected zero Hibernaut volumes after unwind, found %q", v.Name)
			}
		}
		ctr := unwound.Spec.Containers[0]
		for _, vm := range ctr.VolumeMounts {
			if workload.IsReservedHibernautVolumeName(vm.Name) || strings.HasPrefix(vm.MountPath, "/snapshot-") || vm.MountPath == "/spot-bin" || vm.MountPath == "/var/criu-work" {
				t.Fatalf("expected zero Hibernaut volumeMounts after unwind, found %+v", vm)
			}
		}
		if len(ctr.Command) != 2 || ctr.Command[0] != "python3" || ctr.Command[1] != "train.py" {
			t.Fatalf("expected original Command restored without wrapper, got %v", ctr.Command)
		}
		if ctr.Lifecycle != nil && ctr.Lifecycle.PreStop != nil {
			t.Fatalf("expected preStop removed after unwind, got %+v", ctr.Lifecycle.PreStop)
		}
		if unwound.Spec.SecurityContext != nil && unwound.Spec.SecurityContext.SeccompProfile != nil &&
			unwound.Spec.SecurityContext.SeccompProfile.Type == corev1.SeccompProfileTypeLocalhost {
			t.Fatalf("expected no Localhost seccompProfile after unwind, got %+v", unwound.Spec.SecurityContext.SeccompProfile)
		}
	})

	t.Run("transient smErr and pErr on recheck return retryable 500 deny instead of bypass", func(t *testing.T) {
		for _, mode := range []string{"smErr", "pErr", "smNotFound"} {
			t.Run(mode, func(t *testing.T) {
				podIdx := cache.NewIndexer(cache.MetaNamespaceKeyFunc, cache.Indexers{
					cache.NamespaceIndex: cache.MetaNamespaceIndexFunc,
					podByMigrationIndex:  podMigrationIndexFunc,
				})
				_ = podIdx.Add(srcPod.DeepCopy())
				sm := makeSM(map[string]interface{}{
					"phase":                    "Snapshotting",
					"activePod":                srcPod.Name,
					"activePodUID":             string(srcPod.UID),
					"inProgressSnapshotID":     snapID,
					"inProgressSnapshotBucket": "recheck-bkt",
					"captureDeadline":          baseNow.Add(60 * time.Second).Format(time.RFC3339),
					"containerName":            "trainer",
				})
				scheme, listKinds := newAdmissionFencingDynamicScheme(t)
				dynClient := dynamicfake.NewSimpleDynamicClientWithCustomListKinds(scheme, listKinds, sm)
				k8sClient := k8sfake.NewSimpleClientset(srcPod.DeepCopy())
				var smGets, podGets atomic.Int32
				dynClient.PrependReactor("get", "hibernauts", func(action k8stesting.Action) (bool, runtime.Object, error) {
					if smGets.Add(1) >= 2 {
						switch mode {
						case "smErr":
							return true, nil, errors.New("apiserver timeout")
						case "smNotFound":
							return true, nil, apierrors.NewNotFound(hibernautGVR.GroupResource(), target.HibernautName)
						}
					}
					return false, nil, nil
				})
				k8sClient.PrependReactor("get", "pods", func(action k8stesting.Action) (bool, runtime.Object, error) {
					if mode == "pErr" && podGets.Add(1) >= 2 {
						return true, nil, errors.New("etcd unavailable")
					}
					return false, nil, nil
				})
				ctrl := &Controller{
					clientset:                k8sClient,
					webhookClientset:         k8sClient,
					dynClient:                dynClient,
					webhookDynClient:         dynClient,
					gcsClient:                gcsCli,
					localBucket:              "recheck-bkt",
					standbyPodIndexer:        podIdx,
					standbyPodInformerSynced: func() bool { return true },
					nowFn:                    func() time.Time { return baseNow },
					log:                      logr.Discard(),
				}
				resp := ctrl.mutatePod(ctx, &admissionv1.AdmissionRequest{
					UID:       types.UID("req-" + mode),
					Namespace: "ml",
					Operation: admissionv1.Create,
					Object:    runtime.RawExtension{Raw: rawRepl},
				})
				if mode == "smNotFound" {
					if !resp.Allowed || !strings.Contains(string(resp.Patch), workload.AnnotationBypassed) {
						t.Fatalf("expected CR NotFound on recheck to bypass newcomer, got allowed=%v patch=%s", resp.Allowed, string(resp.Patch))
					}
					return
				}
				if resp.Allowed || resp.Result == nil || resp.Result.Code != http.StatusInternalServerError {
					t.Fatalf("expected transient %s on recheck to deny with HTTP 500, got allowed=%v result=%+v patch=%s", mode, resp.Allowed, resp.Result, string(resp.Patch))
				}
			})
		}
	})
}

func TestRequeueAtMemoUpdateExistingAtCapacityDoesNotClear(t *testing.T) {
	now := time.Date(2026, 12, 15, 14, 0, 0, 0, time.UTC)
	rvCtrl := &Controller{}
	errCtrl := &Controller{}
	for i := 0; i < maxRequeueAtMemoEntries; i++ {
		uid := types.UID(fmt.Sprintf("uid-%d", i))
		rvCtrl.recordRequeueAtForeignRV(uid, "rv-1")
		errCtrl.recordRequeueAtErrorBackoff(uid, now)
	}
	// Updating an existing entry at capacity must NOT clear either map.
	rvCtrl.recordRequeueAtForeignRV("uid-0", "rv-2")
	errCtrl.recordRequeueAtErrorBackoff("uid-1", now)
	rvCtrl.requeueAtSkipMu.Lock()
	rvLen := len(rvCtrl.requeueAtForeignRV)
	rvGot := rvCtrl.requeueAtForeignRV["uid-0"]
	rvCtrl.requeueAtSkipMu.Unlock()
	errCtrl.requeueAtSkipMu.Lock()
	errLen := len(errCtrl.requeueAtErrBackoff)
	errStep := errCtrl.requeueAtErrBackoff["uid-1"].step
	errCtrl.requeueAtSkipMu.Unlock()
	if rvLen != maxRequeueAtMemoEntries || rvGot != "rv-2" {
		t.Fatalf("requeueAtForeignRV cleared on existing-key update: len=%d rv=%q", rvLen, rvGot)
	}
	if errLen != maxRequeueAtMemoEntries || errStep != 2 {
		t.Fatalf("requeueAtErrBackoff cleared on existing-key update: len=%d step=%d", errLen, errStep)
	}
}

func TestDeploymentRolloutDeferredKillExemptionPreservesStatus(t *testing.T) {
	t.Setenv("GCE_ACCESS_TOKEN", "fake-unit-test-token")
	ctx := context.Background()
	baseNow := time.Date(2026, 12, 16, 6, 0, 0, 0, time.UTC)

	cases := []struct {
		name   string
		phase  string
		status map[string]interface{}
	}{
		{
			name:  "Migrating within deferred-kill window",
			phase: "Migrating",
			status: map[string]interface{}{
				"phase":                 "Migrating",
				"activePod":             "svc-h1-pod",
				"activePodUID":          "uid-pod-h1",
				"templateHash":          "h1",
				"lastSnapshotID":        "aaaa-snap-deploy-svc-1",
				"snapshotBucket":        "owned-bkt",
				"lastTransitionTime":    baseNow.Add(-10 * time.Second).Format(time.RFC3339),
				"lastSnapshotCreatedAt": baseNow.Add(-15 * time.Second).Format(time.RFC3339),
			},
		},
		{
			name:  "Snapshotting with empty inProgressSnapshotID",
			phase: "Snapshotting",
			status: map[string]interface{}{
				"phase":                "Snapshotting",
				"activePod":            "svc-h1-pod",
				"activePodUID":         "uid-pod-h1",
				"templateHash":         "h1",
				"lastSnapshotID":       "aaaa-snap-deploy-svc-1",
				"snapshotBucket":       "owned-bkt",
				"inProgressSnapshotID": "",
				"captureDeadline":      baseNow.Add(60 * time.Second).Format(time.RFC3339),
			},
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			var gcsDeletes atomic.Int32
			gcsSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				if r.Method == http.MethodDelete {
					gcsDeletes.Add(1)
				}
				w.WriteHeader(http.StatusOK)
				_, _ = w.Write([]byte(`{}`))
			}))
			defer gcsSrv.Close()
			t.Setenv("STORAGE_EMULATOR_HOST", gcsSrv.URL)

			_, rs1, pod1 := makeControllerDeployPod("svc", "default", "h1", "img:v1")
			pod1.UID = "uid-pod-h1"
			pod1.Status.Phase = corev1.PodRunning
			pod1.Labels[workload.LabelMigration] = "deploy-svc"
			pod1.Annotations = map[string]string{"hibernaut.gke.io/migration-name": "deploy-svc"}

			dep2, rs2, pod2 := makeControllerDeployPod("svc", "default", "h2", "img:v2")
			pod2.UID = "uid-pod-h2"

			oldFP := workload.ComputePodSpecFingerprint(workload.KindDeployment, &pod1.Spec)
			sm := &unstructured.Unstructured{
				Object: map[string]interface{}{
					"apiVersion": "hibernaut.gke.io/v1alpha1",
					"kind":       "Hibernaut",
					"metadata": map[string]interface{}{
						"name":      "deploy-svc",
						"namespace": "default",
						"ownerReferences": []interface{}{
							map[string]interface{}{
								"apiVersion": "apps/v1",
								"kind":       workload.KindDeployment,
								"name":       "svc",
								"uid":        string(dep2.UID),
								"controller": true,
							},
						},
					},
					"spec": map[string]interface{}{
						"workloadKind":    workload.KindDeployment,
						"workloadName":    "svc",
						"logicalKey":      "default/deploy-svc",
						"specFingerprint": oldFP,
					},
					"status": tc.status,
				},
			}

			podIdx := cache.NewIndexer(cache.MetaNamespaceKeyFunc, cache.Indexers{
				cache.NamespaceIndex: cache.MetaNamespaceIndexFunc,
				podByMigrationIndex:  podMigrationIndexFunc,
			})
			_ = podIdx.Add(pod1.DeepCopy())

			dynClient := makeDynamicFakeForWorkloads(sm)
			k8sClient := k8sfake.NewSimpleClientset(dep2, rs1, rs2, pod1.DeepCopy())
			delCh := make(chan asyncDeleteTask, 8)
			ctrl := &Controller{
				clientset:                k8sClient,
				webhookClientset:         k8sClient,
				dynClient:                dynClient,
				webhookDynClient:         dynClient,
				gcsClient:                gcsstore.NewClient("owned-bkt", "hibernaut"),
				localBucket:              "owned-bkt",
				asyncDeleteCh:            delCh,
				asyncDeletePending:       make(map[string]bool),
				standbyPodIndexer:        podIdx,
				standbyPodInformerSynced: func() bool { return true },
				nowFn:                    func() time.Time { return baseNow },
				log:                      logr.Discard(),
			}

			resp := callMutatePod(t, ctrl, pod2, false)
			ctrl.waitForAdmissionGCTail()

			if resp.Allowed || resp.Result == nil || resp.Result.Code != http.StatusInternalServerError {
				t.Fatalf("expected HTTP 500 Allowed=false, got allowed=%v result=%+v patch=%s", resp.Allowed, resp.Result, string(resp.Patch))
			}
			for _, act := range dynClient.Actions() {
				if act.GetVerb() == "update" || act.GetVerb() == "patch" || act.GetVerb() == "delete" {
					t.Fatalf("expected no mutating dynamic action, got %+v", act)
				}
			}
			gotSM, err := dynClient.Resource(hibernautGVR).Namespace("default").Get(ctx, "deploy-svc", metav1.GetOptions{})
			if err != nil {
				t.Fatalf("failed to get Hibernaut: %v", err)
			}
			if gotPhase, _, _ := unstructured.NestedString(gotSM.Object, "status", "phase"); gotPhase != tc.phase {
				t.Fatalf("status.phase = %q, want %q", gotPhase, tc.phase)
			}
			if gotSnap, _, _ := unstructured.NestedString(gotSM.Object, "status", "lastSnapshotID"); gotSnap != "aaaa-snap-deploy-svc-1" {
				t.Fatalf("status.lastSnapshotID = %q, want aaaa-snap-deploy-svc-1", gotSnap)
			}
			if gotHash, _, _ := unstructured.NestedString(gotSM.Object, "status", "templateHash"); gotHash != "h1" {
				t.Fatalf("status.templateHash = %q, want h1", gotHash)
			}
			if gotAbandoned, _, _ := unstructured.NestedString(gotSM.Object, "status", "abandonedSnapshots"); gotAbandoned != "" {
				t.Fatalf("status.abandonedSnapshots = %q, want empty", gotAbandoned)
			}
			if len(delCh) != 0 {
				t.Fatalf("expected 0 queued deletes, got %d", len(delCh))
			}
			if gotDel := gcsDeletes.Load(); gotDel != 0 {
				t.Fatalf("expected 0 GCS DELETE requests, got %d", gotDel)
			}
		})
	}
}
