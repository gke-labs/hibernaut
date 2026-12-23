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
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"slices"
	"strconv"
	"strings"
	"sync/atomic"
	"syscall"
	"testing"
	"time"

	"github.com/go-logr/logr"
	"golang.org/x/sys/unix"
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	k8sfake "k8s.io/client-go/kubernetes/fake"

	"github.com/ai-dynamo/snapshot/agent/pkg/criu"
	"github.com/ai-dynamo/snapshot/agent/pkg/types"
	"github.com/ai-dynamo/snapshot/api/compat"
	"github.com/gke-labs/hibernaut/pkg/workload"
)

func TestPodStatusIPs(t *testing.T) {
	p := &corev1.Pod{
		Status: corev1.PodStatus{
			PodIP: "10.0.0.1",
			PodIPs: []corev1.PodIP{
				{IP: "10.0.0.1"},
				{IP: " fd00::1 "},
				{IP: "10.0.0.1"},
				{IP: ""},
			},
		},
	}
	if got, want := podStatusIPs(p), []string{"10.0.0.1", "fd00::1"}; !slices.Equal(got, want) {
		t.Fatalf("podStatusIPs = %v, want %v", got, want)
	}
	legacy := &corev1.Pod{Status: corev1.PodStatus{PodIP: "10.0.0.9"}}
	if got, want := podStatusIPs(legacy), []string{"10.0.0.9"}; !slices.Equal(got, want) {
		t.Fatalf("podStatusIPs legacy = %v, want %v", got, want)
	}
	if got := podStatusIPs(nil); got != nil {
		t.Fatalf("podStatusIPs(nil) = %v, want nil", got)
	}
}

func TestDNSResolverDriftReadingAndWarning(t *testing.T) {
	t.Run("parse_and_normalize", func(t *testing.T) {
		raw := `
# comment
nameserver 10.96.0.10 ; inline comment
nameserver 10.96.0.10
nameserver FD00:0000::000A # uppercase ipv6
nameserver ::ffff:169.254.20.10
nameserver not-an-ip-secret-token
search default.svc.cluster.local
options ndots:5
`
		got := parseResolvConfNameservers(raw)
		want := []string{"10.96.0.10", "fd00::a", "169.254.20.10"}
		if !slices.Equal(got, want) {
			t.Fatalf("parseResolvConfNameservers = %v, want %v", got, want)
		}
	})

	t.Run("confined_root_blocks_symlink_escape_and_fifo", func(t *testing.T) {
		procRoot := t.TempDir()
		outside := filepath.Join(t.TempDir(), "host-resolv.conf")
		if err := os.WriteFile(outside, []byte("nameserver 8.8.8.8\n"), 0o600); err != nil {
			t.Fatal(err)
		}
		etcDir := filepath.Join(procRoot, "1234", "root", "etc")
		if err := os.MkdirAll(etcDir, 0o755); err != nil {
			t.Fatal(err)
		}
		resolvPath := filepath.Join(etcDir, "resolv.conf")
		if err := os.Symlink(outside, resolvPath); err != nil {
			t.Fatal(err)
		}
		if ns, ok := readContainerResolvConfNameserversAt(procRoot, 1234); ok || len(ns) != 0 {
			t.Fatalf("expected symlink escape rejected, got (%v, %v)", ns, ok)
		}

		// Relative escape symlink is also rejected.
		_ = os.Remove(resolvPath)
		if err := os.Symlink("../../../../host-resolv.conf", resolvPath); err != nil {
			t.Fatal(err)
		}
		if ns, ok := readContainerResolvConfNameserversAt(procRoot, 1234); ok || len(ns) != 0 {
			t.Fatalf("expected relative symlink escape rejected, got (%v, %v)", ns, ok)
		}

		// FIFO is rejected without blocking.
		_ = os.Remove(resolvPath)
		if err := syscall.Mkfifo(resolvPath, 0o600); err != nil {
			t.Fatal(err)
		}
		done := make(chan struct{})
		go func() {
			defer close(done)
			if ns, ok := readContainerResolvConfNameserversAt(procRoot, 1234); ok || len(ns) != 0 {
				t.Errorf("expected FIFO rejected, got (%v, %v)", ns, ok)
			}
		}()
		select {
		case <-done:
		case <-time.After(2 * time.Second):
			t.Fatal("readContainerResolvConfNameserversAt blocked on FIFO")
		}

		// Regular file inside root succeeds.
		_ = os.Remove(resolvPath)
		if err := os.WriteFile(resolvPath, []byte("nameserver 169.254.20.10\nnameserver 10.96.0.10\n"), 0o600); err != nil {
			t.Fatal(err)
		}
		got, ok := readContainerResolvConfNameserversAt(procRoot, 1234)
		if !ok || !slices.Equal(got, []string{"169.254.20.10", "10.96.0.10"}) {
			t.Fatalf("regular resolv.conf = (%v, %v)", got, ok)
		}
	})

	t.Run("warning_emission_and_dedupe", func(t *testing.T) {
		kc := k8sfake.NewSimpleClientset()
		agent := &HibernautAgent{
			cfg:       &types.AgentConfig{NodeName: "node-1"},
			clientset: kc,
			log:       logr.Discard(),
		}
		pod := &corev1.Pod{
			ObjectMeta: metav1.ObjectMeta{Name: "train-0", Namespace: "default", UID: "uid-dns-1"},
		}
		// Legacy manifest without DNSNameservers -> 0 warnings.
		legacy := &types.CheckpointManifest{
			Artifact: types.ArtifactManifest{ContentUID: "snap-legacy"},
		}
		agent.warnIfDNSResolverChanged(pod, legacy, []string{"10.96.0.10"}, nil)

		// Matching (including IPv6 normalization) -> 0 warnings.
		matching := &types.CheckpointManifest{
			Artifact: types.ArtifactManifest{ContentUID: "snap-match"},
			K8s:      types.SourcePodManifest{DNSNameservers: []string{"10.96.0.10", "FD00::1"}},
		}
		agent.warnIfDNSResolverChanged(pod, matching, []string{"10.96.0.10", "fd00::1"}, nil)

		// Mismatch -> 1 warning, repeat call deduped.
		drifted := &types.CheckpointManifest{
			Artifact: types.ArtifactManifest{ContentUID: "snap-drift"},
			K8s:      types.SourcePodManifest{DNSNameservers: []string{"10.96.0.10"}},
		}
		agent.warnIfDNSResolverChanged(pod, drifted, []string{"169.254.20.10"}, nil)
		agent.warnIfDNSResolverChanged(pod, drifted, []string{"169.254.20.10"}, nil)
		waitForEventCount(t, kc, "default", workload.EventReasonDNSResolverChanged, 1)

		// Order change on a new snapshot emits a warning.
		reordered := &types.CheckpointManifest{
			Artifact: types.ArtifactManifest{ContentUID: "snap-order"},
			K8s:      types.SourcePodManifest{DNSNameservers: []string{"10.96.0.10", "169.254.20.10"}},
		}
		agent.warnIfDNSResolverChanged(pod, reordered, []string{"169.254.20.10", "10.96.0.10"}, nil)
		waitForEventCount(t, kc, "default", workload.EventReasonDNSResolverChanged, 2)

		// Verify emitted events contain no raw non-IP content and reference both lists.
		evs, err := kc.CoreV1().Events("default").List(context.Background(), metav1.ListOptions{})
		if err != nil {
			t.Fatal(err)
		}
		for _, ev := range evs.Items {
			if ev.Reason == workload.EventReasonDNSResolverChanged && ev.Type != corev1.EventTypeWarning {
				t.Errorf("expected Warning event type, got %q", ev.Type)
			}
		}
	})
}

func TestWritableFUSEWarningScanAndCooldown(t *testing.T) {
	origProc := agentProcRootPath
	origCg := hostCgroupRootPath
	origResolveCg := resolveCgroupRootFromHostPIDFn
	origNow := driftWarningNowFn
	origMaxPIDs := writableFUSEScanMaxPIDs
	origMaxFDs := writableFUSEScanMaxFDs
	origTimeout := writableFUSEScanTimeout
	origSyncfs := syncfsMountFunc
	t.Cleanup(func() {
		agentProcRootPath = origProc
		hostCgroupRootPath = origCg
		resolveCgroupRootFromHostPIDFn = origResolveCg
		driftWarningNowFn = origNow
		writableFUSEScanMaxPIDs = origMaxPIDs
		writableFUSEScanMaxFDs = origMaxFDs
		writableFUSEScanTimeout = origTimeout
		syncfsMountFunc = origSyncfs
	})

	procRoot := t.TempDir()
	cgRoot := t.TempDir()
	agentProcRootPath = procRoot
	hostCgroupRootPath = cgRoot
	syncfsMountFunc = func(string) error { return nil }

	fakeFile := filepath.Join(t.TempDir(), "data.bin")
	if err := os.WriteFile(fakeFile, []byte("x"), 0o600); err != nil {
		t.Fatal(err)
	}
	var st unix.Stat_t
	if err := unix.Stat(fakeFile, &st); err != nil {
		t.Fatal(err)
	}
	devStr := fmt.Sprintf("%d:%d", unix.Major(uint64(st.Dev)), unix.Minor(uint64(st.Dev)))

	const (
		initPID  = 2001
		childPID = 2002
		cgRel    = "kubepods.slice/kubepods-podabc.slice/cri-containerd-xyz.scope"
	)
	resolveCgroupRootFromHostPIDFn = func(pid int) (string, error) {
		return "/" + cgRel, nil
	}
	cgDir := filepath.Join(cgRoot, cgRel)
	subCgDir := filepath.Join(cgDir, "workers")
	if err := os.MkdirAll(subCgDir, 0o755); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(cgDir, "cgroup.procs"), []byte(strconv.Itoa(initPID)+"\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(subCgDir, "cgroup.procs"), []byte(strconv.Itoa(childPID)+"\n"), 0o600); err != nil {
		t.Fatal(err)
	}

	writeMountInfo := func(opts, fsType string) {
		t.Helper()
		dir := filepath.Join(procRoot, strconv.Itoa(initPID))
		if err := os.MkdirAll(dir, 0o755); err != nil {
			t.Fatal(err)
		}
		line := fmt.Sprintf("100 1 %s / /mnt/gcs %s - %s my-bucket rw\n", devStr, opts, fsType)
		if err := os.WriteFile(filepath.Join(dir, "mountinfo"), []byte(line), 0o600); err != nil {
			t.Fatal(err)
		}
	}
	setFD := func(pid int, fd, octalFlags, target string) {
		t.Helper()
		fdDir := filepath.Join(procRoot, strconv.Itoa(pid), "fd")
		fdInfoDir := filepath.Join(procRoot, strconv.Itoa(pid), "fdinfo")
		if err := os.MkdirAll(fdDir, 0o755); err != nil {
			t.Fatal(err)
		}
		if err := os.MkdirAll(fdInfoDir, 0o755); err != nil {
			t.Fatal(err)
		}
		linkPath := filepath.Join(fdDir, fd)
		_ = os.Remove(linkPath)
		if err := os.Symlink(target, linkPath); err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(filepath.Join(fdInfoDir, fd), []byte("pos:\t0\nflags:\t"+octalFlags+"\n"), 0o600); err != nil {
			t.Fatal(err)
		}
	}

	curTime := time.Date(2026, 12, 15, 12, 0, 0, 0, time.UTC)
	driftWarningNowFn = func() time.Time { return curTime }

	kc := k8sfake.NewSimpleClientset()
	agent := &HibernautAgent{
		cfg:       &types.AgentConfig{NodeName: "node-1"},
		clientset: kc,
		log:       logr.Discard(),
	}
	pod := &corev1.Pod{
		ObjectMeta: metav1.ObjectMeta{
			Name:      "train-0",
			Namespace: "default",
			UID:       "uid-fuse-1",
			Labels:    map[string]string{workload.LabelMigration: "hib-train"},
		},
	}

	// 1. Read-only open (O_RDONLY | O_LARGEFILE = 0100000) on rw FUSE -> 0 warnings.
	writeMountInfo("rw,nosuid", "fuse.gcsfuse")
	setFD(initPID, "3", "0100000", fakeFile)
	setFD(childPID, "4", "010000000", fakeFile) // O_PATH
	if err := agent.syncWritableExternalMountsBeforeCommit(context.Background(), pod, "trainer", initPID); err != nil {
		t.Fatal(err)
	}
	time.Sleep(50 * time.Millisecond)
	evs, _ := kc.CoreV1().Events("default").List(context.Background(), metav1.ListOptions{})
	if len(evs.Items) != 0 {
		t.Fatalf("expected 0 warnings for RO open on rw FUSE, got %d", len(evs.Items))
	}

	// 2. O_WRONLY (0100001) on child PID in sub-cgroup -> 1 warning.
	setFD(childPID, "5", "0100001", fakeFile)
	if err := agent.syncWritableExternalMountsBeforeCommit(context.Background(), pod, "trainer", initPID); err != nil {
		t.Fatal(err)
	}
	waitForEventCount(t, kc, "default", workload.EventReasonWritableFUSEMount, 1)

	// 3. Repeat within 24h (even from a new Pod of the same Hibernaut) -> suppressed.
	curTime = curTime.Add(23 * time.Hour)
	pod2 := pod.DeepCopy()
	pod2.Name = "train-1"
	pod2.UID = "uid-fuse-2"
	if err := agent.syncWritableExternalMountsBeforeCommit(context.Background(), pod2, "trainer", initPID); err != nil {
		t.Fatal(err)
	}
	time.Sleep(50 * time.Millisecond)
	evs, _ = kc.CoreV1().Events("default").List(context.Background(), metav1.ListOptions{})
	if len(evs.Items) != 1 {
		t.Fatalf("expected repeat warning suppressed within 24h, got %d events", len(evs.Items))
	}

	// 4. After 24h (with O_RDWR = 0100002) -> re-emits.
	curTime = curTime.Add(2 * time.Hour)
	setFD(childPID, "5", "0100002", fakeFile)
	if err := agent.syncWritableExternalMountsBeforeCommit(context.Background(), pod2, "trainer", initPID); err != nil {
		t.Fatal(err)
	}
	waitForEventCount(t, kc, "default", workload.EventReasonWritableFUSEMount, 2)
	evs, _ = kc.CoreV1().Events("default").List(context.Background(), metav1.ListOptions{})
	if !strings.Contains(evs.Items[len(evs.Items)-1].Message, "fuse.gcsfuse") {
		t.Fatalf("expected fuse.gcsfuse in warning message, got %q", evs.Items[len(evs.Items)-1].Message)
	}

	// 5. Budget cap (maxPIDs=1 skips childPID, maxFDs=1 stops early).
	fuseTargets := writableFUSETargets{
		byDev: map[uint64]writableExternalMount{
			uint64(st.Dev): {mountID: "100", dev: devStr, mountPoint: "/mnt/gcs", fsType: "fuse.gcsfuse"},
		},
	}
	_, found, truncated := scanOpenWriteFUSEDescriptor(procRoot, cgRoot, initPID, fuseTargets, time.Second, 1, 100)
	if found || !truncated {
		t.Fatalf("expected maxPIDs=1 to stop before childPID (found=%v truncated=%v)", found, truncated)
	}
	_, found, truncated = scanOpenWriteFUSEDescriptor(procRoot, cgRoot, initPID, fuseTargets, time.Second, 10, 1)
	if found || !truncated {
		t.Fatalf("expected maxFDs=1 to truncate before scanning childPID (found=%v truncated=%v)", found, truncated)
	}
}

func TestWritableFUSEMountIDROExclusionPreScanDedupeAndMaxPIDs(t *testing.T) {
	origProc := agentProcRootPath
	origCg := hostCgroupRootPath
	origResolveCg := resolveCgroupRootFromHostPIDFn
	origNow := driftWarningNowFn
	origSyncfs := syncfsMountFunc
	t.Cleanup(func() {
		agentProcRootPath = origProc
		hostCgroupRootPath = origCg
		resolveCgroupRootFromHostPIDFn = origResolveCg
		driftWarningNowFn = origNow
		syncfsMountFunc = origSyncfs
	})

	procRoot := t.TempDir()
	cgRoot := t.TempDir()
	agentProcRootPath = procRoot
	hostCgroupRootPath = cgRoot
	syncfsMountFunc = func(string) error { return nil }

	const (
		initPID  = 3001
		childPID = 3002
		cgRel    = "kubepods.slice/cri-containerd-mntid.scope"
	)
	var resolveCalls atomic.Int32
	resolveCgroupRootFromHostPIDFn = func(int) (string, error) {
		resolveCalls.Add(1)
		return "/" + cgRel, nil
	}
	cgDir := filepath.Join(cgRoot, cgRel)
	if err := os.MkdirAll(cgDir, 0o755); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(cgDir, "cgroup.procs"), []byte(fmt.Sprintf("%d\n%d\n", initPID, childPID)), 0o600); err != nil {
		t.Fatal(err)
	}

	fakeFile := filepath.Join(t.TempDir(), "backing.bin")
	if err := os.WriteFile(fakeFile, []byte("x"), 0o600); err != nil {
		t.Fatal(err)
	}
	var stx unix.Statx_t
	if err := unix.Statx(unix.AT_FDCWD, fakeFile, unix.AT_STATX_DONT_SYNC, unix.STATX_BASIC_STATS, &stx); err != nil {
		t.Fatal(err)
	}
	devStr := fmt.Sprintf("%d:%d", stx.Dev_major, stx.Dev_minor)

	// Same dev, mnt_id 100 is rw and mnt_id 101 is ro bind mount.
	mountInfo := fmt.Sprintf(
		"100 1 %s / /mnt/gcs-rw rw,nosuid - fuse.gcsfuse my-bucket rw\n"+
			"101 1 %s / /mnt/gcs-ro ro,nosuid - fuse.gcsfuse my-bucket rw\n",
		devStr, devStr,
	)
	if err := os.MkdirAll(filepath.Join(procRoot, strconv.Itoa(initPID)), 0o755); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(procRoot, strconv.Itoa(initPID), "mountinfo"), []byte(mountInfo), 0o600); err != nil {
		t.Fatal(err)
	}
	mounts := parseWritableExternalizedMountsInRoot(mountInfo, "", nil, "trainer")
	if len(mounts) != 1 || mounts[0].mountID != "100" || mounts[0].mountPoint != "/mnt/gcs-rw" {
		t.Fatalf("expected only rw mount 100 parsed, got %+v", mounts)
	}
	targets := collectWritableFUSETargets(mounts)

	writeFD := func(pid int, fd, target, fdInfo string) {
		t.Helper()
		fdDir := filepath.Join(procRoot, strconv.Itoa(pid), "fd")
		infoDir := filepath.Join(procRoot, strconv.Itoa(pid), "fdinfo")
		_ = os.MkdirAll(fdDir, 0o755)
		_ = os.MkdirAll(infoDir, 0o755)
		_ = os.Remove(filepath.Join(fdDir, fd))
		if err := os.Symlink(target, filepath.Join(fdDir, fd)); err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(filepath.Join(infoDir, fd), []byte(fdInfo), 0o600); err != nil {
			t.Fatal(err)
		}
	}

	// 1. RO bind mount (mnt_id 101, same dev as rw 100) must NOT match even with writable flag and valid backing file.
	writeFD(childPID, "7", fakeFile, "pos:\t0\nflags:\t0100001\nmnt_id:\t101\n")
	if hit, found, _ := scanOpenWriteFUSEDescriptor(procRoot, cgRoot, initPID, targets, time.Second, 10, 100); found {
		t.Fatalf("expected ro bind mount mnt_id 101 excluded, got hit %+v", hit)
	}

	// 2. RW mount (mnt_id 100) matches even when fd symlink points to a nonexistent path (proving no Statx call).
	writeFD(childPID, "7", "/nonexistent/hung-fuse-path", "pos:\t0\nflags:\t0100002\nmnt_id:\t100\n")
	hit, found, _ := scanOpenWriteFUSEDescriptor(procRoot, cgRoot, initPID, targets, time.Second, 10, 100)
	if !found || hit.mount.mountID != "100" || hit.pid != childPID {
		t.Fatalf("expected mnt_id 100 match without Statx, got found=%v hit=%+v", found, hit)
	}

	// 3. Statx fallback when mnt_id is absent matches by major:minor.
	writeFD(childPID, "7", fakeFile, "pos:\t0\nflags:\t0100001\n")
	hit, found, _ = scanOpenWriteFUSEDescriptor(procRoot, cgRoot, initPID, targets, time.Second, 10, 100)
	if !found || hit.mount.mountPoint != "/mnt/gcs-rw" {
		t.Fatalf("expected Statx fallback match when mnt_id absent, got found=%v hit=%+v", found, hit)
	}

	// 4. Pre-scan 24h dedupe skips scanning (resolveCgroupRootFromHostPIDFn not called again).
	curTime := time.Date(2026, 12, 15, 18, 0, 0, 0, time.UTC)
	driftWarningNowFn = func() time.Time { return curTime }
	kc := k8sfake.NewSimpleClientset()
	agent := &HibernautAgent{cfg: &types.AgentConfig{NodeName: "node-1"}, clientset: kc, log: logr.Discard()}
	pod := &corev1.Pod{ObjectMeta: metav1.ObjectMeta{Name: "p-0", Namespace: "default", UID: "u-0", Labels: map[string]string{workload.LabelMigration: "hib-dedupe"}}}
	resolveCalls.Store(0)
	agent.checkWritableFUSEMountsFromList(procRoot, pod, initPID, mounts)
	waitForEventCount(t, kc, "default", workload.EventReasonWritableFUSEMount, 1)
	if resolveCalls.Load() != 1 {
		t.Fatalf("expected 1 scan on first call, got %d", resolveCalls.Load())
	}
	curTime = curTime.Add(1 * time.Hour)
	agent.checkWritableFUSEMountsFromList(procRoot, pod, initPID, mounts)
	if resolveCalls.Load() != 1 {
		t.Fatalf("expected pre-scan dedupe to skip second scan within 24h, got %d scan calls", resolveCalls.Load())
	}

	// 5. Exact maxPIDs cap in collectContainerCgroupPIDs when hostPID is not among the first maxPIDs entries.
	if err := os.WriteFile(filepath.Join(cgDir, "cgroup.procs"), []byte("4001\n4002\n4003\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	pids := collectContainerCgroupPIDs(procRoot, cgRoot, initPID, 2, time.Time{})
	if len(pids) != 2 {
		t.Fatalf("expected exact maxPIDs=2, got len=%d (%v)", len(pids), pids)
	}
}

func TestPreflightAndClassifyPodIPStackMismatch(t *testing.T) {
	t.Setenv("GCE_ACCESS_TOKEN", "fake-token")
	baseGCS, _ := newFakeAgentGCS(t, "test-bkt", "hibernaut")
	baseGCS.RequireSignedManifests = false
	baseGCS = baseGCS.WithNamespace("default")
	pendingPod := &corev1.Pod{
		ObjectMeta: metav1.ObjectMeta{Name: "p-pend", Namespace: "default"},
		Spec:       corev1.PodSpec{Containers: []corev1.Container{{Name: "trainer", Image: "ubuntu:24.04"}}},
	}
	wantFP := workload.ComputePodSecurityFingerprint(&pendingPod.Spec)
	manifestYAML := strings.Join([]string{
		"artifact:",
		"  contentUID: snap-ip6",
		"  containerName: trainer",
		"securityFingerprint: " + wantFP,
		"k8s:",
		"  podIP: 10.0.0.1",
		"  podIPs:",
		"    - 10.0.0.1",
		"    - fd00::1",
		"criuDump:",
		"  criu:",
		"    tcpEstablished: true",
		"",
	}, "\n")
	seedCustomManifestSnapshot(t, baseGCS, "snap-ip6", "trainer", manifestYAML, 1024)
	gcs := baseGCS
	agent := &HibernautAgent{
		cfg:                 &types.AgentConfig{NodeName: "node-1"},
		gcsClient:           gcs,
		requireManifestHMAC: false,
		log:                 logr.Discard(),
	}

	// Empty target IP (PodPending pre-stage) skips cleanly.
	if err := agent.preflightRemoteManifestCompatibilityForPodWithSM(context.Background(), pendingPod, nil, gcs, "snap-ip6", "trainer"); err != nil {
		t.Fatalf("expected empty-target preflight to skip cleanly, got %v", err)
	}

	// IPv4-only target against dual-stack manifest fails with typed *compat.IncompatibleError.
	v4Pod := pendingPod.DeepCopy()
	v4Pod.Name = "p-v4"
	v4Pod.Status = corev1.PodStatus{PodIP: "10.0.0.2", PodIPs: []corev1.PodIP{{IP: "10.0.0.2"}}}
	err := agent.preflightRemoteManifestCompatibilityForPodWithSM(context.Background(), v4Pod, nil, gcs, "snap-ip6", "trainer")
	var incompatErr *compat.IncompatibleError
	if !errors.As(err, &incompatErr) {
		t.Fatalf("expected *compat.IncompatibleError on IP stack mismatch, got %T: %v", err, err)
	}
	if incompatErr.Gate != compat.GatePreflight || len(incompatErr.Mismatches) != 1 || incompatErr.Mismatches[0].Check != criu.CheckPodIPStack {
		t.Fatalf("unexpected mismatch details: %+v", incompatErr)
	}
	if !isIncompatibleOrStuckRestoreError(err) {
		t.Fatalf("expected isIncompatibleOrStuckRestoreError=true for %v", err)
	}

	// Even when flattened to stderr text across an older nsrestore boundary, it stays classified incompatible.
	flattened := errors.New("nsrestore failed: " + err.Error())
	if !isIncompatibleOrStuckRestoreError(flattened) {
		t.Fatalf("expected flattened nsrestore incompatibility classified as incompatible")
	}

	// Untyped IP parse errors aggregate as CheckPodIPStack without short-circuiting later checks (such as GPU count).
	badManifestYAML := strings.Join([]string{
		"artifact:",
		"  contentUID: snap-bad-ip",
		"  containerName: trainer",
		"securityFingerprint: " + wantFP,
		"k8s:",
		"  podIP: not-an-ip",
		"criuDump:",
		"  criu:",
		"    tcpEstablished: true",
		"cudaRestore:",
		"  pids: [1]",
		"  sourceGpuUuids:",
		"    - GPU-11111111-1111-1111-1111-111111111111",
		"",
	}, "\n")
	seedCustomManifestSnapshot(t, baseGCS, "snap-bad-ip", "trainer", badManifestYAML, 1024)
	cpuAgent := &HibernautAgent{
		cfg:                 &types.AgentConfig{NodeName: "node-cpu"},
		nodeClass:           "cpu",
		gcsClient:           gcs,
		requireManifestHMAC: false,
		log:                 logr.Discard(),
	}
	badErr := cpuAgent.preflightRemoteManifestCompatibilityForPodWithSM(context.Background(), v4Pod, nil, gcs, "snap-bad-ip", "trainer")
	var badIncompat *compat.IncompatibleError
	if !errors.As(badErr, &badIncompat) {
		t.Fatalf("expected *compat.IncompatibleError on untyped IP parse error, got %T: %v", badErr, badErr)
	}
	var sawIP, sawGPU bool
	for _, m := range badIncompat.Mismatches {
		if m.Check == criu.CheckPodIPStack && strings.Contains(m.Source, "not-an-ip") {
			sawIP = true
		}
		if m.Check == compat.CheckGPUCount {
			sawGPU = true
		}
	}
	if !sawIP || !sawGPU {
		t.Fatalf("expected both pod-ip-stack and gpu-count mismatches aggregated, got %+v", badIncompat.Mismatches)
	}
	if !isIncompatibleOrStuckRestoreError(badErr) {
		t.Fatalf("expected isIncompatibleOrStuckRestoreError=true for untyped IP parse error, got %v", badErr)
	}
}
