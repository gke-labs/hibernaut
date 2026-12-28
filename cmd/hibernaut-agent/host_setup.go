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
	"bytes"
	"cmp"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"io/fs"
	"math"
	"net"
	"net/http"
	"net/http/pprof"
	"os"
	"os/exec"
	"path/filepath"
	"regexp"
	"strconv"
	"strings"
	"sync"
	"syscall"
	"time"

	"github.com/go-logr/logr"
	"golang.org/x/sys/unix"
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"

	snapshotruntime "github.com/ai-dynamo/snapshot/agent/pkg/runtime"
	"github.com/ai-dynamo/snapshot/api/podcontract"
	"github.com/gke-labs/hibernaut/pkg/events"
	"github.com/gke-labs/hibernaut/pkg/gcsstore"
	"github.com/gke-labs/hibernaut/pkg/internalauth"
	"github.com/gke-labs/hibernaut/pkg/metrics"
	"github.com/gke-labs/hibernaut/pkg/workload"
)

const nodeClassCPU = "cpu"

func isCPUNodeClassEnv() bool {
	return strings.EqualFold(strings.TrimSpace(os.Getenv("HIBERNAUT_NODE_CLASS")), nodeClassCPU)
}

func (a *HibernautAgent) isCPUNodeClass() bool {
	if a != nil {
		if nc := strings.TrimSpace(a.nodeClass); nc != "" {
			return strings.EqualFold(nc, nodeClassCPU)
		}
	}
	return isCPUNodeClassEnv()
}

func parseAgentNodeSelectorEnv(raw string) map[string]string {
	s := strings.TrimSpace(raw)
	if s == "" {
		return nil
	}
	if strings.HasPrefix(s, "{") {
		var m map[string]string
		if err := json.Unmarshal([]byte(s), &m); err == nil && len(m) > 0 {
			out := make(map[string]string, len(m))
			for k, v := range m {
				k = strings.TrimSpace(k)
				if k != "" {
					out[k] = strings.TrimSpace(v)
				}
			}
			if len(out) > 0 {
				return out
			}
		}
		return nil
	}
	out := make(map[string]string)
	for _, part := range strings.Split(s, ",") {
		part = strings.TrimSpace(part)
		if part == "" {
			continue
		}
		k, v, ok := strings.Cut(part, "=")
		if !ok {
			continue
		}
		k = strings.TrimSpace(k)
		if k != "" {
			out[k] = strings.TrimSpace(v)
		}
	}
	if len(out) == 0 {
		return nil
	}
	return out
}

func (a *HibernautAgent) effectiveCPUAgentNodeSelector() map[string]string {
	if a != nil && len(a.cpuAgentNodeSelector) > 0 {
		out := make(map[string]string, len(a.cpuAgentNodeSelector))
		for k, v := range a.cpuAgentNodeSelector {
			out[k] = v
		}
		return out
	}
	return parseAgentNodeSelectorEnv(os.Getenv("HIBERNAUT_CPU_AGENT_NODE_SELECTOR"))
}

func copyHostAssetAtomic(src, dst string, mode os.FileMode) error {
	data, err := os.ReadFile(src)
	if err != nil {
		return err
	}
	if info, statErr := os.Stat(dst); statErr == nil && info.Mode().IsRegular() && info.Mode().Perm() == mode.Perm() {
		if existing, readErr := os.ReadFile(dst); readErr == nil && bytes.Equal(existing, data) {
			return nil
		}
	}
	if err := os.MkdirAll(filepath.Dir(dst), 0o755); err != nil {
		return err
	}
	tmpDst := dst + ".tmp"
	if err := os.WriteFile(tmpDst, data, mode); err != nil {
		return err
	}
	return os.Rename(tmpDst, dst)
}

func ensureHostPrerequisites(log logr.Logger) error {
	if err := installHostSeccompProfiles(hostSeccompDir, log); err != nil {
		return err
	}

	if rawSelfMI, miErr := os.ReadFile("/proc/self/mountinfo"); miErr == nil {
		for _, line := range strings.Split(string(rawSelfMI), "\n") {
			fields := strings.Fields(line)
			if len(fields) >= 6 && fields[4] == "/host/proc" {
				opts := "," + fields[5] + ","
				if strings.Contains(opts, ",ro,") {
					log.Info("Verified /host/proc is mounted read-only")
				} else {
					log.Info("WARNING: /host/proc is mounted read-write; recommend readOnly: true on host-proc volumeMount")
				}
				break
			}
		}
	}

	// Best-effort legacy hostPath setup for rolling upgrade continuity of pre-v0.0.10 running pods.
	// v0.0.10+ customer pods copy snapshot-restore-proxy and CuInterpose from initContainers into
	// pod-local Memory EmptyDirs and never mount /var/lib/hibernaut/bin.
	if err := os.MkdirAll(hostBinDir, 0o755); err == nil {
		remountCmd := exec.Command("nsenter", "-t", "1", "-m", "-u", "-i", "-n", "-p", "--",
			"sh", "-c",
			"mkdir -p /var/lib/hibernaut/bin && (mountpoint -q /var/lib/hibernaut/bin || mount --bind /var/lib/hibernaut/bin /var/lib/hibernaut/bin) && mount -o remount,exec,nosuid,nodev /var/lib/hibernaut/bin",
		)
		if out, rErr := remountCmd.CombinedOutput(); rErr != nil {
			log.V(1).Info("Host /var/lib/hibernaut/bin exec remount skipped", "error", rErr, "output", strings.TrimSpace(string(out)))
		} else {
			log.Info("Ensured host /var/lib/hibernaut/bin is mounted exec (rolling-upgrade compatible)")
		}
	}

	if !isCPUNodeClassEnv() {
		if rawDriverVer, err := os.ReadFile(hostNVIDIADriverVersionPath); err == nil {
			if verStr, major, ok := parseNVIDIADriverMajorVersion(string(rawDriverVer)); ok {
				if major < 580 {
					log.Error(nil, "Host NVIDIA driver is older than R580; CUDA GPU checkpointing requires NVIDIA driver >= R580 (for example GKE COS_CONTAINERD with gpu-driver-version=LATEST)",
						"driverVersion", verStr, "major", major)
				} else {
					log.Info("Verified host NVIDIA driver supports CUDA checkpointing (>= R580)",
						"driverVersion", verStr, "major", major)
				}
			}
		}
	}

	proxySource := restoreProxySrc
	if _, err := os.Stat(hibernautBinRestoreProxySrc); err == nil {
		proxySource = hibernautBinRestoreProxySrc
	}
	if _, err := os.Stat(proxySource); err == nil {
		_ = copyHostAssetAtomic(proxySource, restoreProxySharedDest, 0o755)
		if err := copyHostAssetAtomic(proxySource, hostRestoreProxyDest, 0o755); err == nil {
			log.Info("Installed snapshot-restore-proxy on node hostPath for rolling-upgrade continuity", "path", hostRestoreProxyDest, "source", proxySource)
		}
	}

	if !isCPUNodeClassEnv() {
		cuInterposeAssets := []struct {
			src  string
			name string
			mode os.FileMode
		}{
			{src: "/snapshot-binaries/snapshot-cuda/libcuinterpose.so", name: "libcuinterpose.so", mode: 0o644},
			{src: "/snapshot-binaries/snapshot-cuda/libcuinterpose_core.so", name: "libcuinterpose_core.so", mode: 0o644},
			{src: "/usr/local/bin/cuinterpose-launch", name: "cuinterpose-launch", mode: 0o755},
		}
		installedCuInterpose := 0
		for _, asset := range cuInterposeAssets {
			dst := filepath.Join(hostSnapshotCudaDir, asset.name)
			if err := copyHostAssetAtomic(asset.src, dst, asset.mode); err == nil {
				installedCuInterpose++
			}
		}
		if installedCuInterpose == len(cuInterposeAssets) {
			log.Info("Installed CuInterpose NVLink/cuMem shim bundle on node hostPath for rolling-upgrade continuity", "dir", hostSnapshotCudaDir)
		}
		if err := copyHostAssetAtomic(bundledGateLibPath, filepath.Join(hostSnapshotCudaDir, "libhibernaut_nccl_gate.so"), 0o644); err == nil {
			log.Info("Installed NCCL gang gate library on node hostPath for restore continuity", "dir", hostSnapshotCudaDir)
		} else {
			log.Error(err, "Failed to install NCCL gang gate library on node hostPath", "src", bundledGateLibPath, "dir", hostSnapshotCudaDir)
		}
	}

	// Configure host systemd-logind InhibitDelayMaxSec=150s via 99-zz-hibernaut.conf
	// (lexically ordered after 99-kubelet.conf so we never overwrite GKE's own 99-kubelet.conf).
	// X-OPS-INHIBIT: Do NOT hold an unconditional systemd-inhibit lock on idle nodes; syncShutdownInhibitor
	// acquires the delay lock only while >= 1 non-terminal Hibernaut pod or capture is active on the node.
	logindDropInDir := hostLogindDropInDir
	if err := os.MkdirAll(logindDropInDir, 0o755); err == nil {
		_ = os.Remove(filepath.Join(logindDropInDir, "99-hibernaut-120s.conf"))
		dropInFile := filepath.Join(logindDropInDir, "99-zz-hibernaut.conf")
		content := "[Login]\nInhibitDelayMaxSec=150s\n"
		if err := writeFileAtomicSameDir(dropInFile, []byte(content), 0o644); err == nil {
			_ = signalHostLogindFn()
			log.Info("Configured 150s systemd-logind InhibitDelayMaxSec on host", "path", dropInFile)
		}
	}
	return nil
}

func parseLogindPreparingForShutdownOutput(raw string) bool {
	fields := strings.Fields(strings.TrimSpace(raw))
	if len(fields) == 0 {
		return false
	}
	return strings.EqualFold(fields[len(fields)-1], "true")
}

func listenPrestopLoopback(addr string, log logr.Logger) (net.Listener, error) {
	ln, err := net.Listen("tcp", addr)
	if err != nil {
		if errors.Is(err, syscall.EADDRINUSE) {
			log.Error(err, "Failed to bind loopback preStop listener; another hibernaut-agent is already bound to 127.0.0.1:18443 on this hostNetwork node (only a single cluster-wide Hibernaut install in hibernaut-system is supported per node)", "addr", addr)
		} else {
			log.Error(err, "Failed to bind loopback preStop listener", "addr", addr)
		}
		return nil, err
	}
	return ln, nil
}

func ensurePrivateStagingDir(dir string) error {
	clean := strings.TrimSpace(dir)
	if clean == "" {
		return nil
	}
	if err := os.MkdirAll(clean, 0o700); err != nil {
		return err
	}
	return os.Chmod(clean, 0o700)
}

func (a *HibernautAgent) mintBoundWIToken(ctx context.Context, audience string) (string, error) {
	aud := strings.TrimSpace(audience)
	if !gcsstore.IsValidWorkloadIdentityAudience(aud) {
		return "", fmt.Errorf("refusing Workload Identity token mint for invalid audience %q: expected <project>.svc.id.goog", aud)
	}
	resp, err := a.callControllerAgentAction(ctx, internalauth.AgentActionRequest{
		Action:   internalauth.ActionMintWIToken,
		Audience: aud,
	})
	if err != nil {
		return "", err
	}
	tok := strings.TrimSpace(resp.Token)
	if tok == "" {
		return "", fmt.Errorf("controller %s returned empty token", internalauth.ActionMintWIToken)
	}
	return tok, nil
}

func agentPprofEnabled() bool {
	v := strings.TrimSpace(os.Getenv("HIBERNAUT_AGENT_PPROF"))
	return v == "1" || strings.EqualFold(v, "true")
}

func buildAgentLoopbackMux(agent *HibernautAgent) *http.ServeMux {
	mux := http.NewServeMux()
	mux.HandleFunc("/prestop", agent.handlePreStop)
	mux.Handle("/metrics", metrics.Default().Handler())
	mux.HandleFunc("/healthz", func(w http.ResponseWriter, _ *http.Request) {
		w.WriteHeader(http.StatusOK)
		_, _ = w.Write([]byte("ok"))
	})
	mux.HandleFunc("/readyz", agent.handleReadyz)
	if agentPprofEnabled() {
		mux.HandleFunc("/debug/pprof/", pprof.Index)
		mux.HandleFunc("/debug/pprof/cmdline", pprof.Cmdline)
		mux.HandleFunc("/debug/pprof/profile", pprof.Profile)
		mux.HandleFunc("/debug/pprof/symbol", pprof.Symbol)
		mux.HandleFunc("/debug/pprof/trace", pprof.Trace)
	}
	return mux
}

// buildAgentMetricsMux exposes Prometheus /metrics ONLY without /readyz or /healthz
// so unauthenticated :2113 scrapes cannot trigger active STS/IAM token refreshes or
// leak readiness error details.
func buildAgentMetricsMux() *http.ServeMux {
	metricsMux := http.NewServeMux()
	metricsMux.Handle("/metrics", metrics.Default().Handler())
	return metricsMux
}

func (a *HibernautAgent) effectiveSeccompDir() string {
	if a != nil && strings.TrimSpace(a.seccompDirOverride) != "" {
		return strings.TrimSpace(a.seccompDirOverride)
	}
	return hostSeccompDir
}

func (a *HibernautAgent) handleReadyz(w http.ResponseWriter, r *http.Request) {
	if a != nil && a.requireSeccompReady && !a.seccompReady.Load() {
		if err := installHostSeccompProfiles(a.effectiveSeccompDir(), a.log); err != nil {
			a.log.Error(err, "Readiness check failed: host seccomp profile not installed")
			http.Error(w, "seccomp profile not installed", http.StatusServiceUnavailable)
			return
		}
		a.seccompReady.Store(true)
	}
	if a != nil && a.gcsClient != nil && !a.gcsClient.HasValidAccessToken() {
		rCtx, cancel := context.WithTimeout(r.Context(), 3*time.Second)
		err := a.gcsClient.RefreshAccessToken(rCtx)
		cancel()
		if err != nil {
			a.log.Error(err, "Readiness check failed: GCS access token unavailable")
			http.Error(w, "gcs access token unavailable", http.StatusServiceUnavailable)
			return
		}
	}
	w.WriteHeader(http.StatusOK)
	_, _ = w.Write([]byte("ok"))
}

func runPipeBoundInhibitorChild(ctx context.Context, buildCmd func(context.Context) *exec.Cmd) error {
	r, w, err := os.Pipe()
	if err != nil {
		return err
	}
	cmd := buildCmd(ctx)
	cmd.Stdin = r
	if startErr := cmd.Start(); startErr != nil {
		_ = r.Close()
		_ = w.Close()
		return startErr
	}
	_ = r.Close()
	waitCh := make(chan error, 1)
	go func() {
		waitCh <- cmd.Wait()
	}()
	select {
	case <-ctx.Done():
		_ = w.Close()
		if cmd.Process != nil {
			_ = cmd.Process.Kill()
		}
		<-waitCh
		return ctx.Err()
	case wErr := <-waitCh:
		_ = w.Close()
		return wErr
	}
}

func defaultStartShutdownInhibitor(ctx context.Context) <-chan struct{} {
	done := make(chan struct{})
	go func() {
		defer close(done)
		for ctx.Err() == nil {
			err := runPipeBoundInhibitorChild(ctx, func(cmdCtx context.Context) *exec.Cmd {
				return exec.CommandContext(cmdCtx, "nsenter", "-t", "1", "-m", "-u", "-i", "-n", "-p", "--",
					"systemd-inhibit",
					"--what=shutdown",
					"--who=hibernaut-agent",
					"--why=GKE-Hibernaut-120s-Checkpoint",
					"--mode=delay",
					"sh", "-c", "cat >/dev/null")
			})
			if err != nil && ctx.Err() == nil {
				_ = sleepAgentWithContext(ctx, 2*time.Second)
			}
		}
	}()
	return done
}

func (a *HibernautAgent) hasAnyActiveCapture() bool {
	if a == nil {
		return false
	}
	a.mu.Lock()
	defer a.mu.Unlock()
	return len(a.activeCaptures) > 0
}

// syncShutdownInhibitor holds a host systemd-inhibit delay lock ONLY while at least one
// non-terminal Hibernaut-managed Pod or in-flight capture is present on this node (X-OPS-INHIBIT).
func (a *HibernautAgent) syncShutdownInhibitor(hasActiveWork bool) {
	if a == nil {
		return
	}
	a.inhibitMu.Lock()
	if hasActiveWork {
		if a.inhibitCancel != nil {
			a.inhibitMu.Unlock()
			return
		}
		inhibitCtx, cancel := context.WithCancel(context.Background())
		a.inhibitCancel = cancel
		fn := startShutdownInhibitorFn
		var done <-chan struct{}
		if fn != nil {
			done = fn(inhibitCtx)
		}
		doneCh := make(chan struct{})
		a.inhibitDone = doneCh
		a.inhibitMu.Unlock()
		go func() {
			if done != nil {
				<-done
			}
			close(doneCh)
		}()
		return
	}
	cancel := a.inhibitCancel
	doneCh := a.inhibitDone
	a.inhibitCancel = nil
	a.inhibitDone = nil
	a.inhibitMu.Unlock()
	if cancel != nil {
		cancel()
	}
	if doneCh != nil {
		select {
		case <-doneCh:
		case <-time.After(1 * time.Second):
		}
	}
}

var (
	reKubeletShutdownGrace     = regexp.MustCompile(`(?m)^(\s*shutdownGracePeriod:\s*)\S+(.*)$`)
	reKubeletShutdownGraceCrit = regexp.MustCompile(`(?m)^(\s*shutdownGracePeriodCriticalPods:\s*)\S+(.*)$`)
	reNVIDIADriverVersion      = regexp.MustCompile(`Kernel Module\s+(?:for\s+\S+\s+)?((\d+)\.\d+(?:\.\d+)*)`)
)

func parseNVIDIADriverMajorVersion(raw string) (version string, major int, ok bool) {
	m := reNVIDIADriverVersion.FindStringSubmatch(raw)
	if len(m) < 3 {
		return "", 0, false
	}
	maj, err := strconv.Atoi(m[2])
	if err != nil || maj <= 0 {
		return "", 0, false
	}
	return m[1], maj, true
}

func patchKubeletGracefulShutdownConfig(orig string) (string, bool) {
	if hasSufficientKubeletShutdownGrace(orig) {
		return orig, false
	}
	updated := orig
	if reKubeletShutdownGrace.MatchString(updated) {
		updated = reKubeletShutdownGrace.ReplaceAllString(updated, "${1}120s${2}")
	} else {
		if !strings.HasSuffix(updated, "\n") {
			updated += "\n"
		}
		updated += "shutdownGracePeriod: 120s\n"
	}
	if reKubeletShutdownGraceCrit.MatchString(updated) {
		updated = reKubeletShutdownGraceCrit.ReplaceAllString(updated, "${1}5s${2}")
	} else {
		if !strings.HasSuffix(updated, "\n") {
			updated += "\n"
		}
		updated += "shutdownGracePeriodCriticalPods: 5s\n"
	}
	return updated, updated != orig
}

func (a *HibernautAgent) effectiveNodeName() string {
	if a == nil {
		return ""
	}
	if n := strings.TrimSpace(a.nodeName); n != "" {
		return n
	}
	if a.cfg != nil {
		return strings.TrimSpace(a.cfg.NodeName)
	}
	return ""
}

func isHibernautManagedPod(pod *corev1.Pod) bool {
	if pod == nil {
		return false
	}
	if pod.Annotations != nil && strings.TrimSpace(pod.Annotations[workload.AnnotationBypassed]) == "true" {
		return false
	}
	if v, ok := parseBoolString(pod.Labels[labelEnabled]); ok && v {
		return true
	}
	if strings.TrimSpace(pod.Labels[workload.LabelMigration]) != "" {
		return true
	}
	if pod.Annotations != nil {
		if v, ok := parseBoolString(pod.Annotations[labelEnabled]); ok && v {
			return true
		}
		if strings.TrimSpace(pod.Annotations[annRestoreFrom]) != "" {
			return true
		}
		if v, ok := parseBoolString(pod.Annotations["hibernaut.gke.io/injected"]); ok && v {
			return true
		}
		if strings.TrimSpace(pod.Annotations[annMigrationName]) != "" {
			return true
		}
	}
	return false
}

func isPodNonTerminal(pod *corev1.Pod) bool {
	if pod == nil {
		return false
	}
	return pod.Status.Phase != corev1.PodSucceeded && pod.Status.Phase != corev1.PodFailed
}

func (a *HibernautAgent) hasActiveManagedPodsOnNode(ctx context.Context) ([]string, error) {
	nodeName := a.effectiveNodeName()
	if a == nil || a.clientset == nil || nodeName == "" {
		return nil, fmt.Errorf("kubernetes client or nodeName unavailable")
	}
	listCtx, cancel := context.WithTimeout(ctx, 5*time.Second)
	defer cancel()
	pods, err := a.clientset.CoreV1().Pods("").List(listCtx, metav1.ListOptions{
		FieldSelector: "spec.nodeName=" + nodeName,
	})
	if err != nil {
		return nil, err
	}
	var active []string
	for i := range pods.Items {
		p := &pods.Items[i]
		if p.Spec.NodeName != nodeName {
			continue
		}
		if !isPodNonTerminal(p) || !isHibernautManagedPod(p) || a.isUnsupportedPod(p) {
			continue
		}
		active = append(active, fmt.Sprintf("%s/%s(%s)", p.Namespace, p.Name, cmp.Or(string(p.Status.Phase), "Pending")))
	}
	return active, nil
}

func (a *HibernautAgent) recordKubeletGraceGauge(nonCrit time.Duration) bool {
	insufficient := nonCrit > 0 && nonCrit < 100*time.Second
	metrics.SetKubeletNonCriticalGrace(nonCrit.Seconds(), insufficient)
	if a != nil && a.metrics != nil && a.metrics != metrics.Default() {
		a.metrics.SetKubeletNonCriticalGrace(nonCrit.Seconds(), insufficient)
	}
	return insufficient
}

func (a *HibernautAgent) canEmitKubeletGraceWarning(key string) bool {
	if a == nil || a.clientset == nil {
		return false
	}
	a.kubeletGraceEventMu.Lock()
	defer a.kubeletGraceEventMu.Unlock()
	lastAt := a.lastKubeletGraceEvAt[key]
	return lastAt.IsZero() || time.Since(lastAt) >= kubeletGraceEventMinInterval
}

func (a *HibernautAgent) emitKubeletGraceWarning(ctx context.Context, key string, nonCrit time.Duration, refs ...events.ObjectRef) {
	if a == nil || a.clientset == nil || len(refs) == 0 {
		return
	}
	now := time.Now()
	a.kubeletGraceEventMu.Lock()
	if a.lastKubeletGraceEvAt == nil {
		a.lastKubeletGraceEvAt = make(map[string]time.Time)
	}
	lastAt := a.lastKubeletGraceEvAt[key]
	if !lastAt.IsZero() && now.Sub(lastAt) < kubeletGraceEventMinInterval {
		a.kubeletGraceEventMu.Unlock()
		return
	}
	a.lastKubeletGraceEvAt[key] = now
	a.kubeletGraceEventMu.Unlock()

	msg := fmt.Sprintf(
		"Host kubelet non-critical shutdown grace is %s (<100s recommended for 120s GCE Spot preemption checkpoints); update the GKE node pool with --system-config-from-file=deploy/cluster/system-config.yaml (120s/5s) or use a Hibernaut ComputeClass",
		nonCrit.Round(time.Second),
	)
	events.Emit(ctx, a.clientset, "hibernaut-agent", a.effectiveNodeName(), corev1.EventTypeWarning, events.ReasonKubeletShutdownGraceTooShort, msg, refs...)
}

func (a *HibernautAgent) emitCPUKubeletGraceWarningOnce(ctx context.Context, nonCrit time.Duration, nodeRef events.ObjectRef) {
	if a == nil || a.clientset == nil || nodeRef.Name == "" {
		return
	}
	a.kubeletGraceEventMu.Lock()
	if a.cpuGraceNodeWarnEmitted {
		a.kubeletGraceEventMu.Unlock()
		return
	}
	a.cpuGraceNodeWarnEmitted = true
	a.kubeletGraceEventMu.Unlock()

	msg := fmt.Sprintf(
		"Host kubelet non-critical shutdown grace on CPU node is %s (<100s); capture timeout is automatically clamped to the available Spot window. For larger CPU checkpoints, configure GKE 1.35+ preemptionNoticeDuration: 120s (and kubelet shutdownGracePeriod: 120s / shutdownGracePeriodCriticalPods: 5s) on the node pool or ComputeClass",
		nonCrit.Round(time.Second),
	)
	events.Emit(ctx, a.clientset, "hibernaut-agent", a.effectiveNodeName(), corev1.EventTypeWarning, events.ReasonKubeletShutdownGraceTooShort, msg, nodeRef)
}

func (a *HibernautAgent) auditHostKubeletGracefulShutdown(ctx context.Context) {
	if a == nil {
		return
	}
	nonCrit, ok := readHostKubeletNonCriticalGrace()
	if !ok || nonCrit <= 0 {
		return
	}
	if a.recordKubeletGraceGauge(nonCrit) {
		nodeName := a.effectiveNodeName()
		if a.isFlexStartHost(ctx) {
			a.log.Info("Flex-Start node uses GKE's fixed kubelet non-critical shutdown grace (custom shutdownGracePeriodSeconds is rejected on Flex-Start); configure flexStart.nodeRecycling.leadTimeSeconds or rely on planned handoff / PENDING_STOP for large checkpoints",
				"node", nodeName,
				"nonCriticalGrace", nonCrit.String(),
			)
			return
		}
		if a.isCPUNodeClass() {
			a.log.Info("CPU node kubelet non-critical shutdown grace is shorter than 100s; capture timeout clamps dynamically to the available Spot window (configure GKE 1.35+ preemptionNoticeDuration: 120s for larger CPU checkpoints)",
				"node", nodeName,
				"nonCriticalGrace", nonCrit.String(),
			)
			if nodeRef := events.RefFromNode(nodeName); nodeRef.Name != "" {
				a.emitCPUKubeletGraceWarningOnce(ctx, nonCrit, nodeRef)
			}
			return
		}
		a.log.Info("WARNING: Host kubelet non-critical shutdown grace is shorter than 100s; GCE hypervisor only grants 120s Spot preemption notice when shutdownGracePeriodSeconds=120 is configured on the GKE NodePool API or ComputeClass",
			"node", nodeName,
			"nonCriticalGrace", nonCrit.String(),
			"remediation", "gcloud container node-pools update <POOL> --system-config-from-file=deploy/cluster/system-config.yaml",
		)
		if nodeRef := events.RefFromNode(nodeName); nodeRef.Name != "" {
			a.emitKubeletGraceWarning(ctx, "node/"+nodeRef.Name, nonCrit, nodeRef)
		}
	}
}

// ensureNodeKubeletGracefulShutdown audits host kubelet GracefulNodeShutdown on every node and,
// when deprecated HIBERNAUT_AUTO_PATCH_KUBELET=true is opted in and host kubelet-config.yaml has <110s
// non-critical shutdown grace, updates guest kubelet-config.yaml when no managed pods are scheduled.
// NODE-3 guards systemctl restart kubelet so it never disrupts container sandbox creation.
func (a *HibernautAgent) ensureNodeKubeletGracefulShutdown(ctx context.Context) {
	if a == nil {
		return
	}
	a.auditHostKubeletGracefulShutdown(ctx)
	if !parseBoolOption(nil, "", "HIBERNAUT_AUTO_PATCH_KUBELET", false) {
		a.log.Info("HIBERNAUT_AUTO_PATCH_KUBELET=false; relying on declarative GKE ComputeClass/node-pool kubeletConfig")
		return
	}
	kubeletConfigPath := hostKubeletConfigPath
	rawCfg, err := os.ReadFile(kubeletConfigPath)
	if err != nil {
		return
	}
	updated, changed := patchKubeletGracefulShutdownConfig(string(rawCfg))
	if !changed {
		a.log.Info("Host kubelet GracefulNodeShutdown already satisfies >=110s non-critical budget; skipping kubelet-config rewrite and restart", "path", kubeletConfigPath)
		return
	}

	activePods, listErr := a.hasActiveManagedPodsOnNode(ctx)
	if listErr != nil {
		a.log.Info("WARNING: Skipping host kubelet restart for GracefulNodeShutdown update because node pod listing failed; declare kubeletConfig.shutdownGracePeriod >= 135s on the node pool or ComputeClass",
			"node", a.effectiveNodeName(),
			"path", kubeletConfigPath,
			"error", listErr.Error(),
		)
		return
	}
	if len(activePods) > 0 {
		a.log.Info("WARNING: Skipping host kubelet restart for GracefulNodeShutdown update because Hibernaut-managed pod(s) are already scheduled on this node; restarting kubelet during cold-node scale-up would stall container sandbox creation",
			"node", a.effectiveNodeName(),
			"activeManagedPods", activePods,
			"path", kubeletConfigPath,
		)
		return
	}

	if err := writeFileAtomicSameDir(kubeletConfigPath, []byte(updated), 0o644); err == nil {
		logindDropInDir := hostLogindDropInDir
		_ = os.Remove(filepath.Join(logindDropInDir, "99-hibernaut-120s.conf"))
		_ = writeFileAtomicSameDir(filepath.Join(logindDropInDir, "99-zz-hibernaut.conf"), []byte("[Login]\nInhibitDelayMaxSec=150s\n"), 0o644)
		_ = restartHostKubeletFn()
		_ = writeFileAtomicSameDir(filepath.Join(logindDropInDir, "99-zz-hibernaut.conf"), []byte("[Login]\nInhibitDelayMaxSec=150s\n"), 0o644)
		_ = signalHostLogindFn()
		a.auditHostKubeletGracefulShutdown(ctx)
		a.log.Info("Updated GKE kubelet GracefulNodeShutdown to 120s (5s critical, 115s non-critical) and restarted kubelet", "path", kubeletConfigPath)
	}
}

// startStartupWarmupAsync warms shared internal auth material, the controller TLS keep-alive
// pool (/healthz), and the GCS STS/MDS access token cache in the background (RST-8 sub-item 3)
// so hibernaut-agent startup never blocks up to 15s during initial Helm rollout.
func (a *HibernautAgent) startStartupWarmupAsync(ctx context.Context, maxAuthWait time.Duration) <-chan struct{} {
	done := make(chan struct{})
	if a == nil {
		close(done)
		return done
	}
	go func() {
		defer close(done)
		var wg sync.WaitGroup
		wg.Add(1)
		go func() {
			defer wg.Done()
			a.waitInitialAuthMaterial(ctx, maxAuthWait)
			if ctx.Err() != nil || !a.useControllerProxy() {
				return
			}
			a.warmControllerTLSConnection(ctx)
			if !a.isCPUNodeClass() {
				a.maybeReportNodeGPUDriver(ctx)
			}
		}()
		if a.gcsClient != nil {
			wg.Add(1)
			go func() {
				defer wg.Done()
				warmCtx, cancel := context.WithTimeout(ctx, 5*time.Second)
				defer cancel()
				if err := a.gcsClient.Prewarm(warmCtx); err != nil && ctx.Err() == nil {
					a.log.V(1).Info("Background GCS auth/TLS pool prewarm deferred to first transfer", "error", err)
				}
			}()
		}
		wg.Wait()
	}()
	return done
}

func (a *HibernautAgent) warmControllerTLSConnection(ctx context.Context) {
	baseURL := strings.TrimRight(strings.TrimSpace(a.controllerServiceURL), "/")
	if baseURL == "" {
		return
	}
	a.authMu.RLock()
	client := a.customControllerHTTPClient
	if client == nil {
		client = a.controllerHTTPClient
	}
	a.authMu.RUnlock()
	if client == nil {
		return
	}
	warmCtx, cancel := context.WithTimeout(ctx, 3*time.Second)
	defer cancel()
	req, err := http.NewRequestWithContext(warmCtx, http.MethodGet, baseURL+"/healthz", nil)
	if err != nil {
		return
	}
	resp, err := client.Do(req)
	if err != nil {
		a.log.V(1).Info("Background controller TLS keep-alive warmup deferred", "error", err)
		return
	}
	_, _ = io.Copy(io.Discard, io.LimitReader(resp.Body, 4096))
	_ = resp.Body.Close()
}

// isCuInterposeEnabled returns true automatically for all GPU pods (Task 2.6) and false for CPU-only pods.
func isCuInterposeEnabled(pod *corev1.Pod) bool {
	if pod == nil {
		return false
	}
	if workload.PodRequestsGPUs(pod) {
		return true
	}
	return strings.EqualFold(strings.TrimSpace(pod.Annotations[podcontract.CuInterposeAnnotation]), "enabled")
}

func parseBoolString(raw string) (bool, bool) {
	switch strings.ToLower(strings.TrimSpace(raw)) {
	case "1", "true", "yes", "on":
		return true, true
	case "0", "false", "no", "off":
		return false, true
	default:
		return false, false
	}
}

func parseBoolOption(pod *corev1.Pod, annKey, envKey string, defaultVal bool) bool {
	if pod != nil && pod.Annotations != nil && annKey != "" {
		if val, ok := parseBoolString(pod.Annotations[annKey]); ok {
			return val
		}
	}
	if envKey != "" {
		if val, ok := parseBoolString(os.Getenv(envKey)); ok {
			return val
		}
	}
	return defaultVal
}

func (a *HibernautAgent) isPrestageEnabled(pod *corev1.Pod) bool {
	return parseBoolOption(pod, annPrestageOnSchedule, "HIBERNAUT_PRESTAGE_ON_SCHEDULE", true)
}

func (a *HibernautAgent) isLiveTailEnabled(pod *corev1.Pod) bool {
	return parseBoolOption(pod, annLiveChunkTailing, "HIBERNAUT_LIVE_CHUNK_TAILING", true)
}

func (a *HibernautAgent) isAutoDedupEnabled(pod *corev1.Pod) bool {
	return parseBoolOption(pod, annCriuAutoDedup, "HIBERNAUT_CRIU_AUTO_DEDUP", true)
}

func (a *HibernautAgent) shouldRelaxMemcgOnEvacuate(pod *corev1.Pod) bool {
	if !parseBoolOption(pod, workload.AnnotationRelaxMemcgOnEvacuate, "HIBERNAUT_RELAX_MEMCG_ON_EVACUATE", true) {
		return false
	}
	if workload.PodRequestsGPUs(pod) {
		return true
	}
	if pod != nil && pod.Annotations != nil {
		if explicit, ok := parseBoolString(pod.Annotations[workload.AnnotationRelaxMemcgOnEvacuate]); ok && explicit {
			return true
		}
	}
	return false
}

func parsePositiveIntEnv(key string, defaultVal int) int {
	raw := strings.TrimSpace(os.Getenv(key))
	if raw == "" {
		return defaultVal
	}
	if parsed, err := strconv.Atoi(raw); err == nil && parsed > 0 {
		return parsed
	}
	return defaultVal
}

func parseNonNegativeInt64Env(key string, defaultVal int64) int64 {
	raw := strings.TrimSpace(os.Getenv(key))
	if raw == "" {
		return defaultVal
	}
	if parsed, err := strconv.ParseInt(raw, 10, 64); err == nil && parsed >= 0 {
		return parsed
	}
	return defaultVal
}

// parsePositiveFloatEnv returns the finite positive float in environment variable key, or
// defaultVal when it is unset, unparsable, non-positive, NaN, or infinite (an "Inf" throughput
// would otherwise silently zero a restore budget term).
func parsePositiveFloatEnv(key string, defaultVal float64) float64 {
	raw := strings.TrimSpace(os.Getenv(key))
	if raw == "" {
		return defaultVal
	}
	if parsed, err := strconv.ParseFloat(raw, 64); err == nil && parsed > 0 && !math.IsInf(parsed, 0) && !math.IsNaN(parsed) {
		return parsed
	}
	return defaultVal
}

func sleepAgentWithContext(ctx context.Context, d time.Duration) error {
	if d <= 0 {
		if ctx != nil {
			return ctx.Err()
		}
		return nil
	}
	timer := time.NewTimer(d)
	defer timer.Stop()
	if ctx == nil {
		<-timer.C
		return nil
	}
	select {
	case <-timer.C:
		return nil
	case <-ctx.Done():
		return ctx.Err()
	}
}

func defaultStatfsAvailBytes(basePath string) (int64, bool) {
	statTarget := filepath.Clean(strings.TrimSpace(basePath))
	for statTarget != "/" && statTarget != "." && statTarget != "" {
		if _, err := os.Stat(statTarget); err == nil {
			break
		}
		statTarget = filepath.Dir(statTarget)
	}
	if statTarget == "" {
		return 0, false
	}
	var st unix.Statfs_t
	if err := unix.Statfs(statTarget, &st); err != nil || st.Blocks == 0 || st.Bsize <= 0 {
		return 0, false
	}
	return int64(st.Bavail) * int64(st.Bsize), true
}

func effectiveHostMeminfoCandidates() []string {
	if strings.TrimSpace(hostProcMeminfoPath) != "" && hostProcMeminfoPath != defaultHostProcMeminfoPath {
		return []string{strings.TrimSpace(hostProcMeminfoPath)}
	}
	return []string{defaultHostProcMeminfoPath, "/proc/meminfo"}
}

func effectiveHostMeminfoOverride() string {
	if strings.TrimSpace(hostProcMeminfoPath) != "" && hostProcMeminfoPath != defaultHostProcMeminfoPath {
		return strings.TrimSpace(hostProcMeminfoPath)
	}
	return ""
}

func readHostMemAvailableBytes() (int64, bool) {
	for _, p := range effectiveHostMeminfoCandidates() {
		raw, err := os.ReadFile(p)
		if err != nil {
			continue
		}
		if _, availBytes, ok := gcsstore.ParseProcMeminfo(string(raw)); ok {
			return availBytes, true
		}
	}
	return 0, false
}

func readHostMemTotalBytes() (int64, bool) {
	for _, p := range effectiveHostMeminfoCandidates() {
		raw, err := os.ReadFile(p)
		if err != nil {
			continue
		}
		if totalBytes, _, ok := gcsstore.ParseProcMeminfo(string(raw)); ok && totalBytes > 0 {
			return totalBytes, true
		}
	}
	return 0, false
}

func clampInt64(val, low, high int64) int64 {
	if val < low {
		return low
	}
	if val > high {
		return high
	}
	return val
}

// computeTmpfsSafetyHeadroom computes the tmpfs live-headroom throttle:
// node_reserve + bounce_window + peers * progress_floor, where:
//   - node_reserve = clamp(memTotal/20, 3 GiB, 16 GiB)
//   - bounce_window = min(4 GiB, max(2 GiB, podGPUs * 512 MiB))
//   - progress_floor = 512 MiB
func computeTmpfsSafetyHeadroom(memTotalBytes int64, podGPUs int64, peerCount int64) (nodeReserve, bounceWindow, progressFloor, totalRequired int64) {
	const (
		mib = int64(1024 * 1024)
		gib = 1024 * mib
	)
	if podGPUs < 0 {
		podGPUs = 0
	}
	if peerCount < 1 {
		peerCount = 1
	}
	nodeReserve = 3 * gib
	if memTotalBytes > 0 {
		nodeReserve = clampInt64(memTotalBytes/20, 3*gib, 16*gib)
	}
	bounceWindow = min(4*gib, max(2*gib, podGPUs*512*mib))
	progressFloor = 512 * mib
	totalRequired = nodeReserve + bounceWindow + peerCount*progressFloor
	return nodeReserve, bounceWindow, progressFloor, totalRequired
}

func hasNVMeCardModelPrefixWithOptionalDigits(m string) bool {
	rest, ok := strings.CutPrefix(m, "nvme_card")
	if !ok {
		return false
	}
	for i := 0; i < len(rest); i++ {
		if rest[i] < '0' || rest[i] > '9' {
			return false
		}
	}
	return true
}

func isGCENVMeLocalSSDModel(model string) bool {
	m := strings.ToLower(strings.TrimSpace(model))
	if m == "" {
		return false
	}
	if strings.Contains(m, "-pd") || strings.Contains(m, "persistentdisk") || strings.Contains(m, "persistent disk") || strings.Contains(m, "hyperdisk") {
		return false
	}
	return hasNVMeCardModelPrefixWithOptionalDigits(m) || strings.Contains(m, "ephemeraldisk") || strings.Contains(m, "ephemeral disk") || strings.Contains(m, "local ssd")
}

func verifyBlockDeviceIsNVMeLocalSSD(sysClassBlockRoot, devName string) bool {
	devName = strings.TrimSpace(devName)
	if devName == "" {
		return false
	}
	devDir := filepath.Join(sysClassBlockRoot, devName)
	if strings.HasPrefix(devName, "md") {
		entries, err := os.ReadDir(filepath.Join(devDir, "slaves"))
		if err != nil || len(entries) == 0 {
			return false
		}
		for _, entry := range entries {
			if !verifyBlockDeviceIsNVMeLocalSSD(sysClassBlockRoot, entry.Name()) {
				return false
			}
		}
		return true
	}
	// Strip partition suffix on nvmeXnYpZ -> nvmeXnY when inspecting device/model.
	baseDev := devName
	if strings.HasPrefix(baseDev, "nvme") {
		if pIdx := strings.LastIndexByte(baseDev, 'p'); pIdx > 4 {
			if _, err := strconv.Atoi(baseDev[pIdx+1:]); err == nil {
				if _, stErr := os.Stat(filepath.Join(sysClassBlockRoot, baseDev[:pIdx], "device/model")); stErr == nil {
					baseDev = baseDev[:pIdx]
				}
			}
		}
	}
	if !strings.HasPrefix(baseDev, "nvme") {
		return false
	}
	baseDir := filepath.Join(sysClassBlockRoot, baseDev)
	if rotBytes, err := os.ReadFile(filepath.Join(baseDir, "queue/rotational")); err == nil {
		if strings.TrimSpace(string(rotBytes)) != "0" {
			return false
		}
	}
	modelBytes, err := os.ReadFile(filepath.Join(baseDir, "device/model"))
	if err != nil {
		return false
	}
	return isGCENVMeLocalSSDModel(string(modelBytes))
}

func unescapeMountInfoField(raw string) string {
	r := strings.NewReplacer(`\040`, " ", `\011`, "\t", `\012`, "\n", `\134`, `\`)
	return r.Replace(raw)
}

func findMountSourceForTargetInMountInfo(mountinfoContent, targetPath string) (mountPoint, fsType, source string, ok bool) {
	cleanTarget := filepath.Clean(strings.TrimSpace(targetPath))
	if cleanTarget == "" {
		return "", "", "", false
	}
	bestLen := -1
	for _, line := range strings.Split(mountinfoContent, "\n") {
		line = strings.TrimSpace(line)
		if line == "" {
			continue
		}
		left, right, hasSep := strings.Cut(line, " - ")
		if !hasSep {
			continue
		}
		lFields := strings.Fields(left)
		rFields := strings.Fields(right)
		if len(lFields) < 5 || len(rFields) < 2 {
			continue
		}
		mp := filepath.Clean(unescapeMountInfoField(lFields[4]))
		covers := mp == "/" || cleanTarget == mp || strings.HasPrefix(cleanTarget, mp+"/")
		if !covers {
			continue
		}
		l := len(mp)
		if mp == "/" {
			l = 0
		}
		if l >= bestLen {
			bestLen = l
			mountPoint = mp
			fsType = rFields[0]
			source = unescapeMountInfoField(rFields[1])
			ok = true
		}
	}
	return mountPoint, fsType, source, ok
}

// defaultIsVerifiedNVMeLocalSSDPath verifies that targetPath is backed by a
// dedicated GCE NVMe Local SSD (or RAID-0 md array of NVMe Local SSDs) and is
// NEVER tmpfs, overlay, or a pd-balanced/pd-standard/pd-ssd/hyperdisk boot disk.
func defaultIsVerifiedNVMeLocalSSDPath(targetPath string) bool {
	clean := filepath.Clean(strings.TrimSpace(targetPath))
	if clean == "" || clean == "/" || clean == "." {
		return false
	}
	checkPath := clean
	for checkPath != "/" && checkPath != "." && checkPath != "" {
		if _, err := os.Stat(checkPath); err == nil {
			break
		}
		checkPath = filepath.Dir(checkPath)
	}
	if checkPath == "" || checkPath == "/" {
		return false
	}
	var targetStat unix.Stat_t
	if err := unix.Stat(checkPath, &targetStat); err != nil {
		return false
	}
	if bootRoot := strings.TrimSpace(hostBootRootPathForDevCheck); bootRoot != "" {
		var bootStat unix.Stat_t
		if err := unix.Stat(bootRoot, &bootStat); err == nil && bootStat.Dev == targetStat.Dev {
			return false
		}
	}

	isHostRootTarget := strings.HasPrefix(checkPath, "/host/proc/1/root/")
	orderedMountInfos := make([]string, 0, len(hostMountInfoPaths))
	for _, miPath := range hostMountInfoPaths {
		if strings.HasPrefix(miPath, "/host/proc/1/") == isHostRootTarget {
			orderedMountInfos = append(orderedMountInfos, miPath)
		}
	}
	for _, miPath := range hostMountInfoPaths {
		if strings.HasPrefix(miPath, "/host/proc/1/") != isHostRootTarget {
			orderedMountInfos = append(orderedMountInfos, miPath)
		}
	}

	var readableMountInfos []string
	for _, miPath := range orderedMountInfos {
		if strings.TrimSpace(miPath) == "" {
			continue
		}
		if _, err := os.Stat(miPath); err == nil {
			readableMountInfos = append(readableMountInfos, miPath)
		}
	}

	for idx, miPath := range readableMountInfos {
		raw, err := os.ReadFile(miPath)
		if err != nil {
			continue
		}
		lookupTarget := checkPath
		if strings.HasPrefix(miPath, "/host/proc/1/") && strings.HasPrefix(lookupTarget, "/host/proc/1/root/") {
			lookupTarget = "/" + strings.TrimPrefix(lookupTarget, "/host/proc/1/root/")
		}
		mp, fsType, src, found := findMountSourceForTargetInMountInfo(string(raw), lookupTarget)
		if !found {
			continue
		}
		if mp == "/" {
			if idx+1 < len(readableMountInfos) {
				continue
			}
			return false
		}
		fsLower := strings.ToLower(strings.TrimSpace(fsType))
		if fsLower == "tmpfs" || fsLower == "overlay" || !strings.HasPrefix(src, "/dev/") {
			return false
		}
		devName := filepath.Base(src)
		for _, sysRoot := range hostSysClassBlockPaths {
			if _, stErr := os.Stat(sysRoot); stErr != nil {
				continue
			}
			if verifyBlockDeviceIsNVMeLocalSSD(sysRoot, devName) {
				return true
			}
		}
		return false
	}
	return false
}

func saturatingAddUint64(a, b uint64) uint64 {
	if ^uint64(0)-a < b {
		return ^uint64(0)
	}
	return a + b
}

func saturatingSubUint64(a, b uint64) uint64 {
	if a <= b {
		return 0
	}
	return a - b
}

type frozenPodSliceMarker struct {
	CgroupRoot        string   `json:"cgroupRoot"`
	PreFrozen         []string `json:"preFrozen,omitempty"`
	PreFrozenSiblings []string `json:"preFrozenSiblings,omitempty"`
}

func defaultWriteCgroupMemoryReclaim(path string, content []byte) error {
	f, err := os.OpenFile(path, os.O_WRONLY|os.O_TRUNC, 0)
	if err != nil {
		return err
	}
	_, wErr := f.Write(content)
	cErr := f.Close()
	if wErr != nil {
		return wErr
	}
	return cErr
}

func isValidKubepodsCgroupRelPath(rawRoot, cgBase string) (string, bool) {
	trimmed := strings.TrimSpace(rawRoot)
	if trimmed == "" || strings.Contains(trimmed, "..") {
		return "", false
	}
	rel := trimmed
	cleanBase := filepath.Clean(strings.TrimSpace(cgBase))
	for _, pfx := range []string{
		cleanBase + "/",
		"/host/proc/1/root/sys/fs/cgroup/",
		"/host/sys/fs/cgroup/",
		"/sys/fs/cgroup/",
	} {
		if pfx != "/" && pfx != "./" && strings.HasPrefix(rel, pfx) {
			rel = "/" + strings.TrimPrefix(rel, pfx)
			break
		}
	}
	for _, seg := range strings.Split(rel, "/") {
		if seg == ".." {
			return "", false
		}
	}
	cleanRel := strings.TrimPrefix(filepath.Clean("/"+rel), "/")
	if cleanRel == "" || cleanRel == "." || strings.Contains(cleanRel, "..") {
		return "", false
	}
	firstSeg, _, _ := strings.Cut(cleanRel, "/")
	if firstSeg != "kubepods" && !strings.HasPrefix(firstSeg, "kubepods.") && !strings.HasPrefix(firstSeg, "kubepods-") {
		return "", false
	}
	return "/" + cleanRel, true
}

func isScopePreFrozen(scopeDir string, preFrozen []string) bool {
	cleanScope := filepath.Clean(scopeDir)
	scopeBase := filepath.Base(cleanScope)
	cleanCgRoot := strings.TrimRight(filepath.Clean(strings.TrimSpace(hostCgroupRootPath)), "/")
	for _, pf := range preFrozen {
		pf = strings.TrimSpace(pf)
		if pf == "" || strings.Contains(pf, "..") {
			continue
		}
		cleanPF := filepath.Clean(pf)
		if cleanPF == cleanScope {
			return true
		}
		for _, pfx := range []string{
			cleanCgRoot + "/",
			"/host/proc/1/root/sys/fs/cgroup/",
			"/host/sys/fs/cgroup/",
			"/sys/fs/cgroup/",
		} {
			if pfx != "/" && pfx != "./" && strings.HasPrefix(cleanPF, pfx) {
				cleanPF = "/" + strings.TrimPrefix(cleanPF, pfx)
				break
			}
		}
		if cleanPF == cleanScope {
			return true
		}
		if !strings.Contains(strings.TrimPrefix(cleanPF, "/"), "/") && filepath.Base(cleanPF) == scopeBase {
			return true
		}
		if strings.HasSuffix(cleanScope, "/"+strings.TrimPrefix(cleanPF, "/")) {
			return true
		}
	}
	return false
}

func thawCgroupDirIfPresent(dir string) error {
	freezePath := filepath.Join(dir, "cgroup.freeze")
	if _, err := os.Stat(freezePath); err != nil {
		if errors.Is(err, fs.ErrNotExist) {
			return nil
		}
		return err
	}
	if err := writeCgroupFreezeFn(freezePath, []byte("0\n")); err != nil {
		if errors.Is(err, fs.ErrNotExist) || errors.Is(err, syscall.ESRCH) || errors.Is(err, syscall.ENODEV) {
			return nil
		}
		return err
	}
	return nil
}

// recoverStrandedFrozenPodCgroupsOnStartup sweeps /run/hibernaut/frozen-pod-slices/*.json
// markers left behind if a previous hibernaut-agent process crashed mid-dump while a pod
// slice or sibling scopes were frozen, thawing only cgroups under kubepods
// that were not already frozen prior to Hibernaut's freeze.
func recoverStrandedFrozenPodCgroupsOnStartup(log logr.Logger) int {
	markerDir := strings.TrimSpace(frozenPodSlicesMarkerDir)
	if markerDir == "" {
		markerDir = defaultFrozenPodSlicesDir
	}
	candidateDirs := []string{markerDir}
	if markerDir == defaultFrozenPodSlicesDir {
		if _, err := os.Stat(markerDir); err != nil {
			if _, altErr := os.Stat(altHostFrozenPodSlicesDir); altErr == nil {
				candidateDirs = []string{altHostFrozenPodSlicesDir}
			}
		}
	}
	recovered := 0
	for _, dir := range candidateDirs {
		recovered += recoverStrandedFrozenPodCgroupsInDir(dir, hostCgroupRootPath, log)
	}
	return recovered
}

func recoverStrandedFrozenPodCgroupsInDir(markerDir, cgBase string, log logr.Logger) int {
	entries, err := os.ReadDir(markerDir)
	if err != nil {
		return 0
	}
	if strings.TrimSpace(cgBase) == "" {
		cgBase = snapshotruntime.HostCgroupPath
	}
	recovered := 0
	for _, ent := range entries {
		if ent.IsDir() {
			continue
		}
		if strings.HasPrefix(ent.Name(), ".marker-") && strings.HasSuffix(ent.Name(), ".tmp") {
			_ = os.Remove(filepath.Join(markerDir, ent.Name()))
			continue
		}
		if !strings.HasSuffix(ent.Name(), ".json") {
			continue
		}
		markerPath := filepath.Join(markerDir, ent.Name())
		raw, rErr := os.ReadFile(markerPath)
		if rErr != nil {
			continue
		}
		var marker frozenPodSliceMarker
		if uErr := json.Unmarshal(raw, &marker); uErr != nil {
			log.Info("WARNING: Skipping corrupt frozen-pod-slice marker file", "path", markerPath, "error", uErr.Error())
			continue
		}
		allPreFrozen := make([]string, 0, len(marker.PreFrozen)+len(marker.PreFrozenSiblings))
		allPreFrozen = append(allPreFrozen, marker.PreFrozen...)
		allPreFrozen = append(allPreFrozen, marker.PreFrozenSiblings...)
		cgRel, valid := isValidKubepodsCgroupRelPath(marker.CgroupRoot, cgBase)
		if !valid {
			log.Info("WARNING: Refusing to thaw cgroupRoot outside kubepods or containing path traversal",
				"path", markerPath, "cgroupRoot", marker.CgroupRoot)
			continue
		}
		effectiveBase := cgBase
		if effectiveBase == snapshotruntime.HostCgroupPath {
			effectiveBase = resolveEffectiveHostCgroupBase(cgRel)
		}
		cleanBase := filepath.Clean(effectiveBase)
		targetDir := filepath.Clean(filepath.Join(cleanBase, cgRel))
		basePrefix := cleanBase
		if basePrefix != "/" {
			basePrefix += string(filepath.Separator)
		}
		if cleanBase != "/" && !strings.HasPrefix(targetDir, basePrefix) {
			log.Info("WARNING: Refusing to thaw resolved cgroup path outside host cgroup base",
				"path", markerPath, "targetDir", targetDir)
			continue
		}

		var podSliceDir string
		if podRel, subRel, parsed := snapshotruntime.ParsePodCgroupSlice(cgRel); parsed {
			podSliceDir = filepath.Clean(filepath.Join(cleanBase, podRel))
			_ = subRel
		} else if strings.HasSuffix(targetDir, ".slice") && strings.Contains(strings.ToLower(filepath.Base(targetDir)), "pod") {
			podSliceDir = targetDir
		} else {
			parent := filepath.Clean(filepath.Dir(targetDir))
			if parent != cleanBase && (strings.HasSuffix(parent, ".slice") || strings.Contains(strings.ToLower(filepath.Base(parent)), "pod")) {
				podSliceDir = parent
			}
		}

		var thawErr error
		thawedCount := 0
		if !isScopePreFrozen(targetDir, allPreFrozen) {
			if tErr := thawCgroupDirIfPresent(targetDir); tErr != nil {
				thawErr = tErr
			} else {
				thawedCount++
			}
		}
		if podSliceDir != "" && (cleanBase == "/" || strings.HasPrefix(podSliceDir, basePrefix)) {
			if podSliceDir != targetDir && !isScopePreFrozen(podSliceDir, allPreFrozen) {
				if tErr := thawCgroupDirIfPresent(podSliceDir); tErr != nil && thawErr == nil {
					thawErr = tErr
				}
			}
			if sibEntries, dErr := os.ReadDir(podSliceDir); dErr == nil {
				for _, sib := range sibEntries {
					if !sib.IsDir() {
						continue
					}
					sibDir := filepath.Clean(filepath.Join(podSliceDir, sib.Name()))
					if sibDir == targetDir || isScopePreFrozen(sibDir, allPreFrozen) {
						continue
					}
					if _, fStatErr := os.Stat(filepath.Join(sibDir, "cgroup.freeze")); fStatErr != nil {
						continue
					}
					if tErr := thawCgroupDirIfPresent(sibDir); tErr != nil {
						if thawErr == nil {
							thawErr = tErr
						}
					} else {
						thawedCount++
					}
				}
			}
		}
		if thawErr != nil {
			log.Error(thawErr, "Failed to thaw stranded frozen pod cgroup; retaining marker for retry",
				"marker", markerPath, "cgroupRoot", cgRel)
			continue
		}
		if remErr := os.Remove(markerPath); remErr == nil || errors.Is(remErr, fs.ErrNotExist) {
			recovered++
			log.Info("Recovered stranded frozen pod cgroup slice on agent startup",
				"marker", markerPath, "cgroupRoot", cgRel, "thawedScopes", thawedCount)
		}
	}
	return recovered
}
