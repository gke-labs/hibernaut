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
	"context"
	"fmt"
	"net/http"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"testing"

	"github.com/go-logr/logr"
	"golang.org/x/sys/unix"
	appsv1 "k8s.io/api/apps/v1"
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/runtime/schema"
	dynfake "k8s.io/client-go/dynamic/fake"
	k8sfake "k8s.io/client-go/kubernetes/fake"
	"k8s.io/utils/ptr"

	"github.com/gke-labs/hibernaut/pkg/gang"
	"github.com/gke-labs/hibernaut/pkg/workload"
)

func cpuSetOf(cpus ...int) unix.CPUSet {
	var s unix.CPUSet
	for _, c := range cpus {
		s.Set(c)
	}
	return s
}

func TestCPUListFormatParseAndIntersect(t *testing.T) {
	orig := cpuSetOf(0, 1, 2, 5, 10, 11, 12, 13)
	got := formatCPUList(&orig)
	if got != "0-2,5,10-13" {
		t.Fatalf("formatCPUList=%q, want 0-2,5,10-13", got)
	}
	parsed, err := parseCPUList(got)
	if err != nil || parsed != orig {
		t.Fatalf("parseCPUList(%q) mismatch: err=%v got=%q", got, err, formatCPUList(&parsed))
	}
	if _, err := parseCPUList("5-2"); err == nil {
		t.Fatal("expected error for reversed cpu range")
	}
	if _, err := parseCPUList(""); err == nil {
		t.Fatal("expected error for empty cpu list")
	}
	inter, ok := intersectCPUSets(orig, cpuSetOf(2, 3, 4, 5, 12))
	if !ok || formatCPUList(&inter) != "2,5,12" {
		t.Fatalf("unexpected intersection: ok=%v list=%q", ok, formatCPUList(&inter))
	}
	if _, ok := intersectCPUSets(cpuSetOf(0, 1), cpuSetOf(2, 3)); ok {
		t.Fatal("expected empty intersection for disjoint sets")
	}
}

func writeFakeTaskWithPIDNS(t *testing.T, procRoot string, hostPID, hostTID int, nsPIDLine, pidNS string) {
	t.Helper()
	procDir := filepath.Join(procRoot, fmt.Sprintf("%d", hostPID))
	procNSDir := filepath.Join(procDir, "ns")
	if err := os.MkdirAll(procNSDir, 0o755); err != nil {
		t.Fatalf("mkdir %s: %v", procNSDir, err)
	}
	if hostPID == hostTID {
		body := fmt.Sprintf("Name:\tworker\nPid:\t%d\nNSpid:\t%s\n", hostPID, nsPIDLine)
		if err := os.WriteFile(filepath.Join(procDir, "status"), []byte(body), 0o600); err != nil {
			t.Fatalf("write proc status: %v", err)
		}
		_ = os.Remove(filepath.Join(procNSDir, "pid"))
		if err := os.Symlink(pidNS, filepath.Join(procNSDir, "pid")); err != nil {
			t.Fatalf("symlink proc pidns: %v", err)
		}
	}
	dir := filepath.Join(procDir, "task", fmt.Sprintf("%d", hostTID))
	nsDir := filepath.Join(dir, "ns")
	if err := os.MkdirAll(nsDir, 0o755); err != nil {
		t.Fatalf("mkdir %s: %v", nsDir, err)
	}
	body := fmt.Sprintf("Name:\tworker\nPid:\t%d\nNSpid:\t%s\n", hostTID, nsPIDLine)
	if err := os.WriteFile(filepath.Join(dir, "status"), []byte(body), 0o600); err != nil {
		t.Fatalf("write status: %v", err)
	}
	_ = os.Remove(filepath.Join(nsDir, "pid"))
	if err := os.Symlink(pidNS, filepath.Join(nsDir, "pid")); err != nil {
		t.Fatalf("symlink task pidns: %v", err)
	}
}

func TestCaptureAndRestoreThreadAffinities(t *testing.T) {
	srcProc := t.TempDir()
	// Outer snapshot-restore-proxy (depth 2, different pidns) shares inner TIDs 1 and 2 and must be ignored.
	writeFakeTaskWithPIDNS(t, srcProc, 400, 400, "400\t1", "pid:[4026532000]")
	writeFakeTaskWithPIDNS(t, srcProc, 400, 401, "401\t2", "pid:[4026532000]")
	// Inner CRIU-restored workload (depth 3, workload pidns).
	writeFakeTaskWithPIDNS(t, srcProc, 500, 500, "500\t10\t1", "pid:[4026532999]")
	writeFakeTaskWithPIDNS(t, srcProc, 500, 501, "501\t11\t2", "pid:[4026532999]")
	writeFakeTaskWithPIDNS(t, srcProc, 500, 502, "502\t12\t3", "pid:[4026532999]")
	writeFakeTaskWithPIDNS(t, srcProc, 500, 503, "503\t13\t4", "pid:[4026532999]")

	srcMasks := map[int]unix.CPUSet{
		400: cpuSetOf(0, 1, 2, 3),
		401: cpuSetOf(3),
		500: cpuSetOf(0, 1, 2, 3), // root default mask: omitted
		501: cpuSetOf(0, 1),       // strict subset: captured
		502: cpuSetOf(0, 1),       // strict subset: captured
		503: cpuSetOf(0, 1, 2, 3), // matches root mask: omitted
	}
	aff, truncated, count, rootPID := captureThreadAffinitiesAt(srcProc, 0, []int{400, 500}, 16, func(tid int) (unix.CPUSet, error) {
		m, ok := srcMasks[tid]
		if !ok {
			return unix.CPUSet{}, unix.ESRCH
		}
		return m, nil
	})
	if rootPID != 500 {
		t.Fatalf("expected workload rootPID=500 (skipping outer proxy 400), got %d", rootPID)
	}
	if truncated || count != 2 {
		t.Fatalf("expected truncated=false count=2 (strict subsets only), got truncated=%v count=%d aff=%+v", truncated, count, aff)
	}
	if _, hasDefault := aff["0-3"]; hasDefault {
		t.Fatalf("expected default root mask 0-3 to be excluded, got %+v", aff)
	}
	if !slices.Equal(aff["0-1"], []int{2, 3}) {
		t.Fatalf("unexpected captured affinities: %+v", aff)
	}

	// Verify cap enforcement applies only to strict-subset threads.
	_, truncCap, capCount, _ := captureThreadAffinitiesAt(srcProc, 500, []int{400, 500}, 1, func(tid int) (unix.CPUSet, error) {
		return srcMasks[tid], nil
	})
	if !truncCap || capCount != 1 {
		t.Fatalf("expected cap truncation at 1, got truncated=%v count=%d", truncCap, capCount)
	}

	// Restore onto new host TIDs with outer proxy sharing inner TID 2 (must not be touched).
	dstProc := t.TempDir()
	writeFakeTaskWithPIDNS(t, dstProc, 800, 800, "800\t1", "pid:[4026533000]")
	writeFakeTaskWithPIDNS(t, dstProc, 800, 801, "801\t2", "pid:[4026533000]")
	writeFakeTaskWithPIDNS(t, dstProc, 900, 900, "900\t20\t1", "pid:[4026533999]")
	writeFakeTaskWithPIDNS(t, dstProc, 900, 901, "901\t21\t2", "pid:[4026533999]")
	writeFakeTaskWithPIDNS(t, dstProc, 900, 902, "902\t22\t3", "pid:[4026533999]")
	dstCur := map[int]unix.CPUSet{
		800: cpuSetOf(1, 2, 3),
		801: cpuSetOf(1, 2, 3),
		900: cpuSetOf(1, 2, 3),
		901: cpuSetOf(1, 2, 3),
		902: cpuSetOf(1, 2, 3),
	}
	applied := map[int]string{}
	saved := map[string][]int{
		"0-3":   {1},
		"0-1":   {2, 3, 99},
		"10-11": {4},
	}
	restored, skipped, warnings, gotRoot := restoreThreadAffinitiesAt(
		dstProc,
		900,
		[]int{800, 900},
		saved,
		func(tid int) (unix.CPUSet, error) { return dstCur[tid], nil },
		func(tid int, set *unix.CPUSet) error {
			if tid == 902 {
				return unix.ESRCH
			}
			applied[tid] = formatCPUList(set)
			return nil
		},
	)
	if gotRoot != 900 {
		t.Fatalf("expected rootPID=900, got %d", gotRoot)
	}
	if restored != 1 || applied[901] != "1" {
		t.Fatalf("expected only host tid 901 set to 1, got restored=%d applied=%+v", restored, applied)
	}
	if _, touchedProxy := applied[801]; touchedProxy {
		t.Fatalf("expected outer proxy tid 801 in distinct pidns not to be touched")
	}
	if _, touched := applied[900]; touched {
		t.Fatalf("expected unchanged host tid 900 not to invoke setAffinity")
	}
	if skipped != 3 || len(warnings) != 2 {
		t.Fatalf("expected skipped=3 warnings=2, got skipped=%d warnings=%v", skipped, warnings)
	}
}

func TestGangThreadAffinityIgnoresOutOfCgroupRootPID(t *testing.T) {
	procRoot := t.TempDir()
	// Unrelated host PID 41 (same numeric value as a container-PIDNS restoredPID) with matching NSpid 41.
	writeFakeTaskWithPIDNS(t, procRoot, 41, 41, "41", "pid:[4026531836]")
	// Outer snapshot-restore-proxy (depth 2).
	writeFakeTaskWithPIDNS(t, procRoot, 7547, 7547, "7547\t1", "pid:[4026533000]")
	// Actual restored workload root (depth 3, container PID 41, inner PID 1) + two worker threads.
	writeFakeTaskWithPIDNS(t, procRoot, 7610, 7610, "7610\t41\t1", "pid:[4026533999]")
	writeFakeTaskWithPIDNS(t, procRoot, 7610, 7611, "7611\t42\t2", "pid:[4026533999]")
	writeFakeTaskWithPIDNS(t, procRoot, 7610, 7612, "7612\t43\t3", "pid:[4026533999]")

	full := cpuSetOf(0, 1, 2, 3, 4, 5, 6, 7)
	cur := map[int]unix.CPUSet{
		7610: full,
		7611: full,
		7612: full,
	}
	getFn := func(tid int) (unix.CPUSet, error) {
		if tid == 41 {
			t.Fatalf("getAffinity unexpectedly touched out-of-cgroup host PID 41")
		}
		m, ok := cur[tid]
		if !ok {
			return unix.CPUSet{}, unix.ESRCH
		}
		return m, nil
	}
	applied := map[int]string{}
	setFn := func(tid int, set *unix.CPUSet) error {
		if tid == 41 {
			t.Fatalf("setAffinity unexpectedly touched out-of-cgroup host PID 41")
		}
		applied[tid] = formatCPUList(set)
		cur[tid] = *set
		return nil
	}
	saved := map[string][]int{
		"0-3": {2},
		"4-5": {3},
		"4":   {41}, // would collide with host PID 41 if host PIDNS were used
	}
	restored, skipped, warnings, gotRoot := restoreThreadAffinitiesAt(procRoot, 41, []int{7547, 7610}, saved, getFn, setFn)
	if gotRoot != 7610 {
		t.Fatalf("expected fallback rootPID=7610, got %d", gotRoot)
	}
	if restored != 2 || skipped != 1 {
		t.Fatalf("expected restored=2 skipped=1, got restored=%d skipped=%d warnings=%v", restored, skipped, warnings)
	}
	if applied[7611] != "0-3" || applied[7612] != "4-5" || len(applied) != 2 {
		t.Fatalf("unexpected applied affinities: %+v", applied)
	}
	if len(warnings) != 1 || !strings.Contains(warnings[0], "out-of-cgroup root pid 41") {
		t.Fatalf("expected out-of-cgroup warning for pid 41, got %v", warnings)
	}

	// Capture path also rejects out-of-cgroup rootPID 41 without calling getAffinity(41).
	aff, truncated, count, capRoot := captureThreadAffinitiesAt(procRoot, 41, []int{7547, 7610}, 16, getFn)
	if capRoot != 7610 || truncated || count != 2 || !slices.Equal(aff["0-3"], []int{2}) || !slices.Equal(aff["4-5"], []int{3}) {
		t.Fatalf("unexpected capture result: root=%d trunc=%v count=%d aff=%+v", capRoot, truncated, count, aff)
	}

	// Empty container host PID list still refuses to touch out-of-cgroup rootPID 41.
	r0, s0, w0, root0 := restoreThreadAffinitiesAt(procRoot, 41, nil, map[string][]int{"4": {41}}, getFn, setFn)
	if r0 != 0 || s0 != 1 || root0 != 0 || len(w0) != 2 {
		t.Fatalf("expected empty hostPIDs fallback fail-closed with 2 warnings, got r=%d s=%d root=%d w=%v", r0, s0, root0, w0)
	}
}

func TestHostCPUTopologyGuard(t *testing.T) {
	writeTopo := func(online string, nodes map[string]string) string {
		root := t.TempDir()
		cpuDir := filepath.Join(root, "devices", "system", "cpu")
		if err := os.MkdirAll(cpuDir, 0o755); err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(filepath.Join(cpuDir, "online"), []byte(online+"\n"), 0o600); err != nil {
			t.Fatal(err)
		}
		for name, list := range nodes {
			nd := filepath.Join(root, "devices", "system", "node", name)
			if err := os.MkdirAll(nd, 0o755); err != nil {
				t.Fatal(err)
			}
			if err := os.WriteFile(filepath.Join(nd, "cpulist"), []byte(list+"\n"), 0o600); err != nil {
				t.Fatal(err)
			}
		}
		return root
	}
	src := writeTopo("0-7", map[string]string{"node0": "0-3", "node1": "4-7"})
	same := writeTopo("0-7", map[string]string{"node0": "0-3", "node1": "4-7"})
	diffNUMA := writeTopo("0-7", map[string]string{"node0": "0,2,4,6", "node1": "1,3,5,7"})
	diffCount := writeTopo("0-15", map[string]string{"node0": "0-7", "node1": "8-15"})

	cpus, layout := readHostCPUTopology(src)
	if cpus != 8 || layout != "online=0-7;n0:0-3;n1:4-7" {
		t.Fatalf("unexpected topology: cpus=%d layout=%q", cpus, layout)
	}
	if skip, _, _ := shouldSkipAffinityRestoreForTopology(cpus, layout, same); skip {
		t.Fatal("expected matching topology not to skip")
	}
	if skip, _, _ := shouldSkipAffinityRestoreForTopology(cpus, layout, diffNUMA); !skip {
		t.Fatal("expected differing NUMA layout to skip")
	}
	if skip, _, _ := shouldSkipAffinityRestoreForTopology(cpus, layout, diffCount); !skip {
		t.Fatal("expected differing CPU count to skip")
	}
	if skip, _, _ := shouldSkipAffinityRestoreForTopology(0, "", diffCount); skip {
		t.Fatal("expected empty source topology to remain compatible")
	}
}

func TestIsDisownedCutRefusal(t *testing.T) {
	if !isDisownedCutRefusal(http.StatusForbidden, "forbidden: disowned pod default/p may only report committed or failed") {
		t.Fatal("expected 403 disowned refusal to match")
	}
	if isDisownedCutRefusal(http.StatusConflict, "disowned") || isDisownedCutRefusal(http.StatusForbidden, "other reason") {
		t.Fatal("unexpected match for non-disowned or non-403 response")
	}
}

func TestVerifyAuthorizedRestoreSnapshotLWS(t *testing.T) {
	ctx := context.Background()
	leaderSTS := &appsv1.StatefulSet{
		ObjectMeta: metav1.ObjectMeta{
			Name:      "run",
			Namespace: "ml",
			UID:       "lsts-1",
			OwnerReferences: []metav1.OwnerReference{{
				APIVersion: "leaderworkerset.x-k8s.io/v1",
				Kind:       workload.KindLWS,
				Name:       "run",
				UID:        "lws-1",
				Controller: ptr.To(true),
			}},
		},
	}
	leaderPod := &corev1.Pod{
		ObjectMeta: metav1.ObjectMeta{
			Name:      "run-0",
			Namespace: "ml",
			UID:       "lpod-2",
			Labels: map[string]string{
				workload.LabelLWSName:       "run",
				workload.LabelLWSGroupIndex: "0",
				workload.LabelLWSSize:       "2",
			},
			Annotations: map[string]string{gang.AnnGangID: "gang-0"},
			OwnerReferences: []metav1.OwnerReference{{
				APIVersion:         "apps/v1",
				Kind:               workload.KindStatefulSet,
				Name:               "run",
				UID:                "lsts-1",
				Controller:         ptr.To(true),
				BlockOwnerDeletion: ptr.To(true),
			}},
		},
	}
	workerSTS := &appsv1.StatefulSet{
		ObjectMeta: metav1.ObjectMeta{
			Name:      "run-0",
			Namespace: "ml",
			UID:       "wsts-2", // recreated UID after group restart
			OwnerReferences: []metav1.OwnerReference{{
				APIVersion: "v1",
				Kind:       workload.KindPod,
				Name:       "run-0",
				UID:        "lpod-2",
				Controller: ptr.To(true),
			}},
		},
	}
	workerPod := &corev1.Pod{
		ObjectMeta: metav1.ObjectMeta{
			Name:      "run-0-1",
			Namespace: "ml",
			UID:       "wpod-2",
			Labels: map[string]string{
				workload.LabelLWSName:        "run",
				workload.LabelLWSGroupIndex:  "0",
				workload.LabelLWSWorkerIndex: "1",
				workload.LabelLWSSize:        "2",
			},
			Annotations: map[string]string{gang.AnnGangID: "gang-0"},
			OwnerReferences: []metav1.OwnerReference{{
				APIVersion:         "apps/v1",
				Kind:               workload.KindStatefulSet,
				Name:               "run-0",
				UID:                "wsts-2",
				Controller:         ptr.To(true),
				BlockOwnerDeletion: ptr.To(true),
			}},
		},
	}
	leaderSMName := workload.FixedPodMigrationName(workload.KindStatefulSet, "run-0")
	workerSMName := workload.FixedPodMigrationName(workload.KindStatefulSet, "run-0-1")
	leaderSM := &unstructured.Unstructured{
		Object: map[string]interface{}{
			"apiVersion": "hibernaut.gke.io/v1alpha1",
			"kind":       "Hibernaut",
			"metadata": map[string]interface{}{
				"name":      leaderSMName,
				"namespace": "ml",
				"ownerReferences": []interface{}{map[string]interface{}{
					"apiVersion": "apps/v1",
					"kind":       workload.KindStatefulSet,
					"name":       "run",
					"uid":        "lsts-1",
					"controller": true,
				}},
			},
			"spec":   map[string]interface{}{"workloadKind": workload.KindStatefulSet, "workloadName": "run"},
			"status": map[string]interface{}{"phase": "Suspended", "lastSnapshotID": "snap-0"},
		},
	}
	workerSM := &unstructured.Unstructured{
		Object: map[string]interface{}{
			"apiVersion": "hibernaut.gke.io/v1alpha1",
			"kind":       "Hibernaut",
			"metadata": map[string]interface{}{
				"name":      workerSMName,
				"namespace": "ml",
				"ownerReferences": []interface{}{map[string]interface{}{
					"apiVersion": "leaderworkerset.x-k8s.io/v1",
					"kind":       workload.KindLWS,
					"name":       "run",
					"uid":        "lws-1",
					"controller": true,
				}},
			},
			"spec":   map[string]interface{}{"workloadKind": workload.KindStatefulSet, "workloadName": "run-0"},
			"status": map[string]interface{}{"phase": "Suspended", "lastSnapshotID": "snap-1"},
		},
	}
	scheme := runtime.NewScheme()
	dyn := dynfake.NewSimpleDynamicClientWithCustomListKinds(scheme, map[schema.GroupVersionResource]string{
		hibernautGVR: "HibernautList",
	}, leaderSM, workerSM)
	kube := k8sfake.NewSimpleClientset(leaderSTS, workerSTS, leaderPod, workerPod)
	agent := &HibernautAgent{clientset: kube, dynClient: dyn, log: logr.Discard()}

	if err := agent.verifyAuthorizedRestoreSnapshot(ctx, leaderPod, "snap-0"); err != nil {
		t.Fatalf("expected LWS leader restore authorized, got %v", err)
	}
	if err := agent.verifyAuthorizedRestoreSnapshot(ctx, workerPod, "snap-1"); err != nil {
		t.Fatalf("expected LWS worker restore authorized across recreated workerSTS UID, got %v", err)
	}
	nonGangWorker := workerPod.DeepCopy()
	nonGangWorker.Annotations = nil
	if err := agent.verifyAuthorizedRestoreSnapshot(ctx, nonGangWorker, "snap-1"); err == nil {
		t.Fatal("expected non-gang multi-worker LWS pod rejected")
	}
	wrongLWSSM := workerSM.DeepCopy()
	_ = unstructured.SetNestedSlice(wrongLWSSM.Object, []interface{}{map[string]interface{}{
		"apiVersion": "leaderworkerset.x-k8s.io/v1",
		"kind":       workload.KindLWS,
		"name":       "run",
		"uid":        "lws-old",
		"controller": true,
	}}, "metadata", "ownerReferences")
	if _, err := dyn.Resource(hibernautGVR).Namespace("ml").Update(ctx, wrongLWSSM, metav1.UpdateOptions{}); err != nil {
		t.Fatal(err)
	}
	if err := agent.verifyAuthorizedRestoreSnapshot(ctx, workerPod, "snap-1"); err == nil {
		t.Fatal("expected LWS worker restore rejected on LeaderWorkerSet owner UID mismatch")
	}
	badWSTS := workerSTS.DeepCopy()
	badWSTS.OwnerReferences[0].UID = "lpod-wrong"
	if _, err := kube.AppsV1().StatefulSets("ml").Update(ctx, badWSTS, metav1.UpdateOptions{}); err != nil {
		t.Fatal(err)
	}
	if _, err := dyn.Resource(hibernautGVR).Namespace("ml").Update(ctx, workerSM, metav1.UpdateOptions{}); err != nil {
		t.Fatal(err)
	}
	if err := agent.verifyAuthorizedRestoreSnapshot(ctx, workerPod, "snap-1"); err == nil {
		t.Fatal("expected LWS worker restore rejected on leader Pod UID mismatch")
	}
}

func TestIsGangEscalationCaptureAndLWSStatefulSetOrdinals(t *testing.T) {
	ctx := context.Background()
	pod := &corev1.Pod{
		ObjectMeta: metav1.ObjectMeta{
			Name:        "run-0-1",
			Namespace:   "ml",
			UID:         "wpod-1",
			Labels:      map[string]string{workload.LabelLWSName: "run", workload.LabelLWSGroupIndex: "0", workload.LabelLWSSize: "2"},
			Annotations: map[string]string{gang.AnnGangID: "g1", gang.AnnGangIndex: "1"},
			OwnerReferences: []metav1.OwnerReference{{
				APIVersion:         "apps/v1",
				Kind:               workload.KindStatefulSet,
				Name:               "run-0",
				UID:                "wsts-1",
				Controller:         ptr.To(true),
				BlockOwnerDeletion: ptr.To(true),
			}},
		},
	}
	mgr := &gangManager{
		pods: map[string]*gangPodState{
			"wpod-1": {directive: &gang.Directive{Phase: gang.PhaseCutting, Capture: true}},
		},
	}
	agent := &HibernautAgent{gangMgr: mgr, log: logr.Discard()}
	if !agent.isGangEscalationCapture(pod) {
		t.Fatal("expected isGangEscalationCapture=true during PhaseCutting with capture=true")
	}
	mgr.pods["wpod-1"].directive.Capture = false
	if agent.isGangEscalationCapture(pod) {
		t.Fatal("expected isGangEscalationCapture=false when capture=false")
	}

	// Worker StatefulSet with ordinals.start=1 and replicas=1 must not treat ordinal 1 as scaled down.
	start := int32(1)
	reps := int32(1)
	sts := &appsv1.StatefulSet{
		ObjectMeta: metav1.ObjectMeta{Name: "run-0", Namespace: "ml", UID: "wsts-1"},
		Spec:       appsv1.StatefulSetSpec{Replicas: &reps, Ordinals: &appsv1.StatefulSetOrdinals{Start: start}},
	}
	smName := workload.FixedPodMigrationName(workload.KindStatefulSet, "run-0-1")
	sm := &unstructured.Unstructured{
		Object: map[string]interface{}{
			"apiVersion": "hibernaut.gke.io/v1alpha1",
			"kind":       "Hibernaut",
			"metadata":   map[string]interface{}{"name": smName, "namespace": "ml"},
			"status":     map[string]interface{}{"kueueEvicted": true},
		},
	}
	delTS := metav1.Now()
	delPod := pod.DeepCopy()
	delPod.DeletionTimestamp = &delTS
	scheme := runtime.NewScheme()
	dyn := dynfake.NewSimpleDynamicClientWithCustomListKinds(scheme, map[schema.GroupVersionResource]string{
		hibernautGVR: "HibernautList",
	}, sm)
	kube := k8sfake.NewSimpleClientset(sts, delPod)
	agent.clientset = kube
	agent.dynClient = dyn
	if intent := agent.classifyCaptureIntent(ctx, delPod, ""); !intent.shouldCapture {
		t.Fatalf("expected capture allowed for ordinals.start=1 replicas=1 pod run-0-1, got %+v", intent)
	}

	// Kueue scale-to-0 (replicas=0) still captures when smKueueEvicted is true.
	zero := int32(0)
	stsZero := sts.DeepCopy()
	stsZero.Spec.Replicas = &zero
	if _, err := kube.AppsV1().StatefulSets("ml").Update(ctx, stsZero, metav1.UpdateOptions{}); err != nil {
		t.Fatal(err)
	}
	if intent := agent.classifyCaptureIntent(ctx, delPod, ""); !intent.shouldCapture {
		t.Fatalf("expected capture allowed for replicas=0 when smKueueEvicted=true, got %+v", intent)
	}

	// Non-evicted scale-to-0 without checkpoint-on-scale-down stays skipped.
	_ = unstructured.SetNestedField(sm.Object, false, "status", "kueueEvicted")
	if _, err := dyn.Resource(hibernautGVR).Namespace("ml").Update(ctx, sm, metav1.UpdateOptions{}); err != nil {
		t.Fatal(err)
	}
	if intent := agent.classifyCaptureIntent(ctx, delPod, ""); intent.shouldCapture {
		t.Fatalf("expected capture skipped for non-evicted replicas=0 StatefulSet, got %+v", intent)
	}
}
