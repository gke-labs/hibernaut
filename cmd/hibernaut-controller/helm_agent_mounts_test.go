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
	"errors"
	"io"
	"os"
	"os/exec"
	"path/filepath"
	"reflect"
	"strings"
	"testing"

	"github.com/gke-labs/hibernaut/pkg/workload"
	appsv1 "k8s.io/api/apps/v1"
	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/runtime"
	k8syaml "k8s.io/apimachinery/pkg/util/yaml"
)

type k8sYAMLDocumentHeader struct {
	APIVersion string `json:"apiVersion"`
	Kind       string `json:"kind"`
	Metadata   struct {
		Name      string `json:"name"`
		Namespace string `json:"namespace"`
	} `json:"metadata"`
}

func resolveHelmBinaryForAgentMountsTest(t *testing.T) string {
	t.Helper()
	if envHelm := strings.TrimSpace(os.Getenv("HELM")); envHelm != "" {
		if info, err := os.Stat(envHelm); err == nil && !info.IsDir() && info.Mode()&0o111 != 0 {
			return envHelm
		}
	}
	if home := strings.TrimSpace(os.Getenv("HOME")); home != "" {
		homeHelm := filepath.Join(home, "bin", "helm")
		if info, err := os.Stat(homeHelm); err == nil && !info.IsDir() && info.Mode()&0o111 != 0 {
			return homeHelm
		}
	}
	if p, err := exec.LookPath("helm"); err == nil {
		return p
	}
	return resolveHelmBinaryForTest(t)
}

func assertCompleteK8sYAMLDocuments(t *testing.T, sourceDesc, rawYAML string, requireAgentDaemonSet bool) []k8sYAMLDocumentHeader {
	t.Helper()
	reader := k8syaml.NewYAMLReader(bufio.NewReader(strings.NewReader(rawYAML)))
	var headers []k8sYAMLDocumentHeader
	foundAgentDS := false
	docIndex := 0
	for {
		docBytes, err := reader.Read()
		if errors.Is(err, io.EOF) {
			break
		}
		if err != nil {
			t.Fatalf("%s: failed reading YAML document %d: %v", sourceDesc, docIndex+1, err)
		}
		docIndex++
		var rawAny interface{}
		if err := k8syaml.Unmarshal(docBytes, &rawAny); err != nil {
			t.Fatalf("%s: YAML document %d failed to unmarshal: %v\n%s", sourceDesc, docIndex, err, string(docBytes))
		}
		if rawAny == nil {
			continue
		}
		if _, ok := rawAny.(map[string]interface{}); !ok {
			t.Fatalf("%s: YAML document %d is not a mapping (%T):\n%s", sourceDesc, docIndex, rawAny, string(docBytes))
		}
		var hdr k8sYAMLDocumentHeader
		if err := k8syaml.Unmarshal(docBytes, &hdr); err != nil {
			t.Fatalf("%s: YAML document %d failed header unmarshal: %v\n%s", sourceDesc, docIndex, err, string(docBytes))
		}
		hdr.APIVersion = strings.TrimSpace(hdr.APIVersion)
		hdr.Kind = strings.TrimSpace(hdr.Kind)
		if hdr.APIVersion == "" {
			t.Fatalf("%s: YAML document %d (kind=%q name=%q) has empty top-level apiVersion:\n%s", sourceDesc, docIndex, hdr.Kind, hdr.Metadata.Name, string(docBytes))
		}
		if hdr.Kind == "" {
			t.Fatalf("%s: YAML document %d (apiVersion=%q name=%q) has empty top-level kind:\n%s", sourceDesc, docIndex, hdr.APIVersion, hdr.Metadata.Name, string(docBytes))
		}
		if hdr.Kind == "DaemonSet" && hdr.Metadata.Name == "hibernaut-agent" {
			if hdr.APIVersion != "apps/v1" {
				t.Fatalf("%s: DaemonSet/hibernaut-agent expected apiVersion=\"apps/v1\", got %q", sourceDesc, hdr.APIVersion)
			}
			foundAgentDS = true
		}
		headers = append(headers, hdr)
	}
	if len(headers) == 0 {
		t.Fatalf("%s: expected at least 1 non-empty YAML document, got 0", sourceDesc)
	}
	if requireAgentDaemonSet && !foundAgentDS {
		t.Fatalf("%s: missing apps/v1 DaemonSet hibernaut-agent", sourceDesc)
	}
	return headers
}

func renderHelmChartForAgentMountsTest(t *testing.T, helmBin, chartDir string, extraArgs ...string) (string, map[string]string, appsv1.DaemonSet) {
	t.Helper()
	args := []string{
		"template", "gke-hibernaut", chartDir,
		"--namespace", "hibernaut-system",
		"--set", "image.repository=example.pkg.dev/test-project/gke-hibernaut/gke-hibernaut",
		"--set", "image.digest=sha256:0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef",
		"--set", "gcs.bucket=test-hibernaut-bucket",
	}
	args = append(args, extraArgs...)
	cmd := exec.Command(helmBin, args...)
	out, err := cmd.CombinedOutput()
	if err != nil {
		t.Fatalf("helm template (%v) failed: %v\n%s", extraArgs, err, string(out))
	}
	raw := string(out)
	assertCompleteK8sYAMLDocuments(t, "helm template", raw, true)
	docs := splitYAMLDocsByKindAndName(raw)
	agentDoc := docs["DaemonSet/hibernaut-agent"]
	if agentDoc == "" {
		t.Fatalf("DaemonSet/hibernaut-agent missing from rendered output")
	}
	var ds appsv1.DaemonSet
	if err := k8syaml.Unmarshal([]byte(agentDoc), &ds); err != nil {
		t.Fatalf("failed to unmarshal DaemonSet/hibernaut-agent: %v\n%s", err, agentDoc)
	}
	if ds.APIVersion != "apps/v1" || ds.Kind != "DaemonSet" {
		t.Fatalf("DaemonSet/hibernaut-agent unexpected TypeMeta apiVersion=%q kind=%q\n%s", ds.APIVersion, ds.Kind, agentDoc)
	}
	return raw, docs, ds
}

func TestHelmAgentMountsAndEnvModes(t *testing.T) {
	helmBin := resolveHelmBinaryForAgentMountsTest(t)
	chartDir := filepath.Join("..", "..", "deploy", "charts", "gke-hibernaut")

	t.Run("container-private /run tmpfs precedes /run submounts, hibernaut-run is DirectoryOrCreate, and zero host-var-run or Bidirectional mounts exist", func(t *testing.T) {
		raw, docs, ds := renderHelmChartForAgentMountsTest(
			t, helmBin, chartDir,
			"--set", "workloadIdentity.workloadIdentityPool=test.svc.id.goog",
		)
		if strings.Contains(raw, "host-var-run") {
			t.Fatalf("expected zero host-var-run references in rendered manifests:\n%s", docs["DaemonSet/hibernaut-agent"])
		}
		if strings.Contains(raw, "Bidirectional") {
			t.Fatalf("expected zero Bidirectional mountPropagation references in rendered manifests:\n%s", docs["DaemonSet/hibernaut-agent"])
		}

		if len(ds.Spec.Template.Spec.Containers) != 1 {
			t.Fatalf("expected 1 container in hibernaut-agent DaemonSet, got %d", len(ds.Spec.Template.Spec.Containers))
		}
		ctr := ds.Spec.Template.Spec.Containers[0]
		if len(ctr.VolumeMounts) == 0 {
			t.Fatalf("expected non-empty volumeMounts on hibernaut-agent")
		}

		mountIdx := make(map[string]int, len(ctr.VolumeMounts))
		mountByName := make(map[string]corev1.VolumeMount, len(ctr.VolumeMounts))
		for idx, vm := range ctr.VolumeMounts {
			mountIdx[vm.Name] = idx
			mountByName[vm.Name] = vm
			if vm.MountPropagation != nil && *vm.MountPropagation == corev1.MountPropagationBidirectional {
				t.Fatalf("unexpected Bidirectional mountPropagation on volumeMount %q", vm.Name)
			}
			if vm.MountPath == "/var/run" {
				t.Fatalf("unexpected /var/run volumeMount %q", vm.Name)
			}
		}

		// 1. agent-run must be mounted first at /run with default (nil) mountPropagation.
		if ctr.VolumeMounts[0].Name != "agent-run" || ctr.VolumeMounts[0].MountPath != "/run" {
			t.Fatalf("expected volumeMounts[0] to be agent-run at /run, got name=%q mountPath=%q", ctr.VolumeMounts[0].Name, ctr.VolumeMounts[0].MountPath)
		}
		if ctr.VolumeMounts[0].MountPropagation != nil {
			t.Fatalf("expected agent-run mountPropagation to be nil, got %v", *ctr.VolumeMounts[0].MountPropagation)
		}

		// 2. containerd-sock (/run/containerd), hibernaut-run (/run/hibernaut), and wi-ksa-token (/run/secrets/hibernaut.gke.io/wi) must appear after agent-run.
		sockMount, ok := mountByName["containerd-sock"]
		if !ok || sockMount.MountPath != "/run/containerd" {
			t.Fatalf("expected containerd-sock mounted at /run/containerd, got %+v (ok=%v)", sockMount, ok)
		}
		if sockMount.MountPropagation != nil {
			t.Fatalf("expected containerd-sock mountPropagation nil, got %v", *sockMount.MountPropagation)
		}
		if mountIdx["containerd-sock"] <= mountIdx["agent-run"] {
			t.Fatalf("expected containerd-sock (idx=%d) after agent-run (idx=%d)", mountIdx["containerd-sock"], mountIdx["agent-run"])
		}

		hbRunMount, ok := mountByName["hibernaut-run"]
		if !ok || hbRunMount.MountPath != "/run/hibernaut" {
			t.Fatalf("expected hibernaut-run mounted at /run/hibernaut, got %+v (ok=%v)", hbRunMount, ok)
		}
		if hbRunMount.MountPropagation != nil {
			t.Fatalf("expected hibernaut-run mountPropagation nil, got %v", *hbRunMount.MountPropagation)
		}
		if mountIdx["hibernaut-run"] <= mountIdx["agent-run"] {
			t.Fatalf("expected hibernaut-run (idx=%d) after agent-run (idx=%d)", mountIdx["hibernaut-run"], mountIdx["agent-run"])
		}

		wiMount, ok := mountByName["wi-ksa-token"]
		if !ok || wiMount.MountPath != "/run/secrets/hibernaut.gke.io/wi" || !wiMount.ReadOnly {
			t.Fatalf("expected wi-ksa-token mounted readOnly at /run/secrets/hibernaut.gke.io/wi, got %+v (ok=%v)", wiMount, ok)
		}
		if wiMount.MountPropagation != nil {
			t.Fatalf("expected wi-ksa-token mountPropagation nil, got %v", *wiMount.MountPropagation)
		}
		if mountIdx["wi-ksa-token"] <= mountIdx["agent-run"] {
			t.Fatalf("expected wi-ksa-token (idx=%d) after agent-run (idx=%d)", mountIdx["wi-ksa-token"], mountIdx["agent-run"])
		}

		agentDoc := docs["DaemonSet/hibernaut-agent"]
		if !docHasEnvValue(agentDoc, "GCP_KSA_TOKEN_FILE", "/run/secrets/hibernaut.gke.io/wi/token") {
			t.Fatalf("expected GCP_KSA_TOKEN_FILE=\"/run/secrets/hibernaut.gke.io/wi/token\" in hibernaut-agent:\n%s", agentDoc)
		}

		// 3. Verify volumes agent-run (emptyDir Memory) and hibernaut-run (hostPath /run/hibernaut DirectoryOrCreate).
		volsByName := make(map[string]corev1.Volume, len(ds.Spec.Template.Spec.Volumes))
		for _, v := range ds.Spec.Template.Spec.Volumes {
			volsByName[v.Name] = v
		}
		agentRunVol, ok := volsByName["agent-run"]
		if !ok || agentRunVol.EmptyDir == nil || agentRunVol.EmptyDir.Medium != corev1.StorageMediumMemory {
			t.Fatalf("expected agent-run emptyDir.medium=Memory, got %+v (ok=%v)", agentRunVol, ok)
		}
		hbRunVol, ok := volsByName["hibernaut-run"]
		if !ok || hbRunVol.HostPath == nil || hbRunVol.HostPath.Path != "/run/hibernaut" || hbRunVol.HostPath.Type == nil || *hbRunVol.HostPath.Type != corev1.HostPathDirectoryOrCreate {
			t.Fatalf("expected hibernaut-run hostPath=/run/hibernaut type=DirectoryOrCreate, got %+v (ok=%v)", hbRunVol, ok)
		}
	})

	t.Run("boolean-safe HIBERNAUT_PAUSE_NVML_COLLECTORS and HIBERNAUT_DEFER_SOURCE_KILL rendering", func(t *testing.T) {
		cases := []struct {
			name          string
			extraArgs     []string
			wantPauseNvml string
			wantDeferKill string
		}{
			{
				name:          "defaults",
				extraArgs:     nil,
				wantPauseNvml: "auto",
				wantDeferKill: "commit",
			},
			{
				name:          "boolean false renders off",
				extraArgs:     []string{"--set", "agent.pauseNvmlCollectors=false"},
				wantPauseNvml: "off",
				wantDeferKill: "commit",
			},
			{
				name:          "boolean true renders always",
				extraArgs:     []string{"--set", "agent.pauseNvmlCollectors=true"},
				wantPauseNvml: "always",
				wantDeferKill: "commit",
			},
			{
				name: "explicit strings off and workers_async render trimmed",
				extraArgs: []string{
					"--set-string", "agent.pauseNvmlCollectors= off ",
					"--set-string", "agent.deferSourceKill=workers_async",
				},
				wantPauseNvml: "off",
				wantDeferKill: "workers_async",
			},
			{
				name: "empty or null values fall back to auto and commit",
				extraArgs: []string{
					"--set", "agent.pauseNvmlCollectors=null",
					"--set-string", "agent.deferSourceKill=",
				},
				wantPauseNvml: "auto",
				wantDeferKill: "commit",
			},
		}

		for _, tc := range cases {
			t.Run(tc.name, func(t *testing.T) {
				_, docs, _ := renderHelmChartForAgentMountsTest(t, helmBin, chartDir, tc.extraArgs...)
				agentDoc := docs["DaemonSet/hibernaut-agent"]
				if !docHasEnvValue(agentDoc, "HIBERNAUT_PAUSE_NVML_COLLECTORS", tc.wantPauseNvml) {
					t.Fatalf("expected HIBERNAUT_PAUSE_NVML_COLLECTORS=%q, rendered:\n%s", tc.wantPauseNvml, agentDoc)
				}
				if !docHasEnvValue(agentDoc, "HIBERNAUT_DEFER_SOURCE_KILL", tc.wantDeferKill) {
					t.Fatalf("expected HIBERNAUT_DEFER_SOURCE_KILL=%q, rendered:\n%s", tc.wantDeferKill, agentDoc)
				}
			})
		}
	})

	t.Run("agent.nvidiaDriverHostPath default, custom override, and invalid path rejection", func(t *testing.T) {
		getNvidiaHostPath := func(t *testing.T, ds appsv1.DaemonSet) string {
			t.Helper()
			for _, v := range ds.Spec.Template.Spec.Volumes {
				if v.Name == "nvidia-install-dir-host" && v.HostPath != nil {
					return v.HostPath.Path
				}
			}
			t.Fatal("missing nvidia-install-dir-host hostPath volume")
			return ""
		}

		// Default and empty fallback both render /home/kubernetes/bin/nvidia.
		for _, tc := range []struct {
			name string
			args []string
			want string
		}{
			{name: "default", args: nil, want: "/home/kubernetes/bin/nvidia"},
			{name: "empty_fallback", args: []string{"--set-string", "agent.nvidiaDriverHostPath="}, want: "/home/kubernetes/bin/nvidia"},
			{name: "custom_non_gke_path", args: []string{"--set-string", "agent.nvidiaDriverHostPath=/opt/nvidia"}, want: "/opt/nvidia"},
		} {
			t.Run(tc.name, func(t *testing.T) {
				_, _, ds := renderHelmChartForAgentMountsTest(t, helmBin, chartDir, tc.args...)
				if got := getNvidiaHostPath(t, ds); got != tc.want {
					t.Fatalf("nvidia-install-dir-host hostPath = %q, want %q", got, tc.want)
				}
			})
		}

		// Relative, root-only, traversal, or whitespace paths fail closed at render time.
		for _, bad := range []string{"/", "relative/nvidia", "/run/nvidia/../etc", "/run/nvidia driver"} {
			t.Run("reject_"+strings.ReplaceAll(bad, "/", "_"), func(t *testing.T) {
				args := []string{
					"template", "gke-hibernaut", chartDir,
					"--namespace", "hibernaut-system",
					"--set", "image.repository=example.pkg.dev/test-project/gke-hibernaut/gke-hibernaut",
					"--set", "image.digest=sha256:0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef",
					"--set", "gcs.bucket=test-hibernaut-bucket",
					"--set-string", "agent.nvidiaDriverHostPath=" + bad,
				}
				out, err := exec.Command(helmBin, args...).CombinedOutput()
				if err == nil {
					t.Fatalf("expected helm template to reject agent.nvidiaDriverHostPath=%q, succeeded:\n%s", bad, string(out))
				}
				if !strings.Contains(string(out), "agent.nvidiaDriverHostPath") {
					t.Fatalf("expected error mentioning agent.nvidiaDriverHostPath for %q, got:\n%s", bad, string(out))
				}
			})
		}
	})
}

func TestPinImageDigestPreservesGoProvenance(t *testing.T) {
	tmpRoot := t.TempDir()
	for _, relDir := range []string{
		"hack",
		filepath.Join("deploy", "charts", "gke-hibernaut"),
		filepath.Join("cmd", "hibernaut-controller"),
	} {
		if err := os.MkdirAll(filepath.Join(tmpRoot, relDir), 0o755); err != nil {
			t.Fatalf("mkdir %s: %v", relDir, err)
		}
	}

	origScript, err := os.ReadFile(filepath.Join("..", "..", "hack", "pin-image-digest.sh"))
	if err != nil {
		t.Fatalf("read pin-image-digest.sh: %v", err)
	}
	scriptPath := filepath.Join(tmpRoot, "hack", "pin-image-digest.sh")
	if err := os.WriteFile(scriptPath, origScript, 0o755); err != nil {
		t.Fatalf("write temp pin-image-digest.sh: %v", err)
	}

	valuesPath := filepath.Join(tmpRoot, "deploy", "charts", "gke-hibernaut", "values.yaml")
	initialValues := "image:\n  repository: example.pkg.dev/proj/repo/gke-hibernaut\n  tag: v0.1.0-alpha.11\n  digest: \"\"\n"
	if err := os.WriteFile(valuesPath, []byte(initialValues), 0o644); err != nil {
		t.Fatalf("write temp values.yaml: %v", err)
	}

	secHAPath := filepath.Join(tmpRoot, "cmd", "hibernaut-controller", "security_ha.go")
	sentinelGo := "package main\nconst defaultHibernautInitImage = \"example.pkg.dev/proj/repo/gke-hibernaut:v0.1.0-alpha.11\"\n"
	if err := os.WriteFile(secHAPath, []byte(sentinelGo), 0o644); err != nil {
		t.Fatalf("write temp security_ha.go: %v", err)
	}

	wantDigest := "sha256:0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef"
	pinCmd := exec.Command("bash", scriptPath, wantDigest)
	pinCmd.Env = append(os.Environ(), "SKIP_RENDER_MANIFESTS=1")
	if out, err := pinCmd.CombinedOutput(); err != nil {
		t.Fatalf("pin-image-digest.sh pin failed: %v\n%s", err, string(out))
	}

	gotValues, err := os.ReadFile(valuesPath)
	if err != nil {
		t.Fatalf("read pinned values.yaml: %v", err)
	}
	if !strings.Contains(string(gotValues), `digest: "`+wantDigest+`"`) {
		t.Fatalf("expected pinned digest in values.yaml, got:\n%s", string(gotValues))
	}
	gotSecHA, err := os.ReadFile(secHAPath)
	if err != nil {
		t.Fatalf("read security_ha.go: %v", err)
	}
	if string(gotSecHA) != sentinelGo {
		t.Fatalf("expected security_ha.go to remain untouched, got:\n%s", string(gotSecHA))
	}

	clearCmd := exec.Command("bash", scriptPath, "--clear")
	clearCmd.Env = append(os.Environ(), "SKIP_RENDER_MANIFESTS=1")
	if out, err := clearCmd.CombinedOutput(); err != nil {
		t.Fatalf("pin-image-digest.sh --clear failed: %v\n%s", err, string(out))
	}
	gotCleared, err := os.ReadFile(valuesPath)
	if err != nil {
		t.Fatalf("read cleared values.yaml: %v", err)
	}
	if !strings.Contains(string(gotCleared), `digest: ""`) {
		t.Fatalf("expected cleared digest in values.yaml, got:\n%s", string(gotCleared))
	}
}

func TestMultiDocYAMLAPIVersionAndKindGuards(t *testing.T) {
	helmBin := resolveHelmBinaryForAgentMountsTest(t)
	chartDir := filepath.Join("..", "..", "deploy", "charts", "gke-hibernaut")
	manifestsDir := filepath.Join("..", "..", "deploy", "manifests")

	flagCombos := []struct {
		name      string
		extraArgs []string
		wantCount int
	}{
		{
			name:      "default values",
			extraArgs: nil,
			wantCount: 32,
		},
		{
			name:      "default values with crds",
			extraArgs: []string{"--include-crds"},
			wantCount: 33,
		},
		{
			name:      "computeClasses=false with crds",
			extraArgs: []string{"--include-crds", "--set", "computeClasses.enabled=false"},
			wantCount: 24,
		},
		{
			name:      "gpuNodesOnly=false skips cpu daemonset",
			extraArgs: []string{"--set", "agent.gpuNodesOnly=false"},
			wantCount: 31,
		},
		{
			name:      "conflicting hibernaut-enabled skips cpu daemonset",
			extraArgs: []string{"--set-string", "agent.nodeSelector.hibernaut-enabled=yes"},
			wantCount: 31,
		},
		{
			name:      "pauseNvmlCollectors=true",
			extraArgs: []string{"--include-crds", "--set", "agent.pauseNvmlCollectors=true"},
			wantCount: 33,
		},
		{
			name:      "pauseNvmlCollectors=false",
			extraArgs: []string{"--include-crds", "--set", "agent.pauseNvmlCollectors=false"},
			wantCount: 33,
		},
		{
			name:      "pauseNvmlCollectors=auto",
			extraArgs: []string{"--include-crds", "--set-string", "agent.pauseNvmlCollectors=auto"},
			wantCount: 33,
		},
		{
			name:      "deferSourceKill=workers_async",
			extraArgs: []string{"--include-crds", "--set-string", "agent.deferSourceKill=workers_async"},
			wantCount: 33,
		},
		{
			name: "pauseNvmlCollectors=true and deferSourceKill=workers_async with computeClasses=false",
			extraArgs: []string{
				"--include-crds",
				"--set", "agent.pauseNvmlCollectors=true",
				"--set-string", "agent.deferSourceKill=workers_async",
				"--set", "computeClasses.enabled=false",
			},
			wantCount: 24,
		},
	}

	for _, tc := range flagCombos {
		t.Run("helm template "+tc.name, func(t *testing.T) {
			raw, _, ds := renderHelmChartForAgentMountsTest(t, helmBin, chartDir, tc.extraArgs...)
			hdrs := assertCompleteK8sYAMLDocuments(t, "helm template ("+tc.name+")", raw, true)
			if len(hdrs) != tc.wantCount {
				t.Fatalf("expected %d complete Kubernetes YAML documents for %q, got %d", tc.wantCount, tc.name, len(hdrs))
			}
			if ds.APIVersion != "apps/v1" || ds.Kind != "DaemonSet" || ds.Name != "hibernaut-agent" {
				t.Fatalf("unexpected DaemonSet/hibernaut-agent TypeMeta/ObjectMeta: apiVersion=%q kind=%q name=%q", ds.APIVersion, ds.Kind, ds.Name)
			}
		})
	}

	t.Run("deploy/manifests/install.yaml has 25 complete documents including apps/v1 DaemonSets hibernaut-agent and hibernaut-agent-cpu", func(t *testing.T) {
		installPath := filepath.Join(manifestsDir, "install.yaml")
		rawBytes, err := os.ReadFile(installPath)
		if err != nil {
			t.Fatalf("read %s: %v", installPath, err)
		}
		hdrs := assertCompleteK8sYAMLDocuments(t, "deploy/manifests/install.yaml", string(rawBytes), true)
		if len(hdrs) != 25 {
			t.Fatalf("expected 25 complete Kubernetes documents in deploy/manifests/install.yaml, got %d", len(hdrs))
		}
		foundCPU := false
		for _, h := range hdrs {
			if h.APIVersion == "apps/v1" && h.Kind == "DaemonSet" && h.Metadata.Name == "hibernaut-agent-cpu" {
				foundCPU = true
				break
			}
		}
		if !foundCPU {
			t.Fatalf("missing apps/v1 DaemonSet hibernaut-agent-cpu in deploy/manifests/install.yaml")
		}
	})

	t.Run("deploy/manifests/computeclasses.yaml documents all have non-empty apiVersion and kind", func(t *testing.T) {
		ccPath := filepath.Join(manifestsDir, "computeclasses.yaml")
		rawBytes, err := os.ReadFile(ccPath)
		if err != nil {
			t.Fatalf("read %s: %v", ccPath, err)
		}
		hdrs := assertCompleteK8sYAMLDocuments(t, "deploy/manifests/computeclasses.yaml", string(rawBytes), false)
		for idx, h := range hdrs {
			if h.APIVersion != "cloud.google.com/v1" || h.Kind != "ComputeClass" {
				t.Fatalf("computeclasses.yaml document %d unexpected TypeMeta apiVersion=%q kind=%q name=%q", idx+1, h.APIVersion, h.Kind, h.Metadata.Name)
			}
		}
	})

	t.Run("bottom-up ComputeClass priority ordering and gcs Helm knobs", func(t *testing.T) {
		type ccDoc struct {
			Spec struct {
				Priorities []struct {
					MachineType string `json:"machineType"`
					Spot        bool   `json:"spot"`
					GPU         struct {
						Count int `json:"count"`
					} `json:"gpu"`
				} `json:"priorities"`
			} `json:"spec"`
		}

		_, docs, dsDefault := renderHelmChartForAgentMountsTest(
			t, helmBin, chartDir,
			"--set", "computeClasses.flexStartFallback=true",
			"--set", "computeClasses.flexStartClasses=true",
		)
		wantMachines := map[string][]string{
			"ComputeClass/hibernaut-spot-l4":           {"g2-standard-12", "g2-standard-16", "g2-standard-8", "g2-standard-24", "g2-standard-48", "g2-standard-96"},
			"ComputeClass/hibernaut-flex-start-l4":     {"g2-standard-12", "g2-standard-16", "g2-standard-8", "g2-standard-24", "g2-standard-48", "g2-standard-96"},
			"ComputeClass/hibernaut-spot-rtx-pro-6000": {"g4-standard-48", "g4-standard-96", "g4-standard-192", "g4-standard-384"},
			"ComputeClass/hibernaut-spot-a100":         {"a2-highgpu-1g", "a2-highgpu-2g", "a2-highgpu-4g", "a2-highgpu-8g"},
			"ComputeClass/hibernaut-spot-a100-80gb":    {"a2-ultragpu-1g", "a2-ultragpu-2g", "a2-ultragpu-4g", "a2-ultragpu-8g"},
			"ComputeClass/hibernaut-spot-h100":         {"a3-highgpu-1g", "a3-highgpu-2g", "a3-highgpu-4g", "a3-highgpu-8g"},
			"ComputeClass/hibernaut-flex-start-h100":   {"a3-highgpu-1g", "a3-highgpu-2g", "a3-highgpu-4g", "a3-highgpu-8g"},
		}
		for docKey, wantOrder := range wantMachines {
			rawDoc := docs[docKey]
			if rawDoc == "" {
				t.Fatalf("missing rendered %s", docKey)
			}
			var parsed ccDoc
			if err := k8syaml.Unmarshal([]byte(rawDoc), &parsed); err != nil {
				t.Fatalf("unmarshal %s: %v", docKey, err)
			}
			if len(parsed.Spec.Priorities) < len(wantOrder) {
				t.Fatalf("%s: expected >= %d priorities, got %d", docKey, len(wantOrder), len(parsed.Spec.Priorities))
			}
			for i, wantMT := range wantMachines[docKey] {
				gotMT := parsed.Spec.Priorities[i].MachineType
				if gotMT != wantMT {
					t.Fatalf("%s priority[%d]: expected bottom-up machineType %q, got %q", docKey, i, wantMT, gotMT)
				}
				if i > 0 && parsed.Spec.Priorities[i].GPU.Count < parsed.Spec.Priorities[i-1].GPU.Count {
					t.Fatalf("%s priority[%d] GPU count %d decreased below priority[%d] GPU count %d",
						docKey, i, parsed.Spec.Priorities[i].GPU.Count, i-1, parsed.Spec.Priorities[i-1].GPU.Count)
				}
			}
			if parsed.Spec.Priorities[len(wantOrder)-1].GPU.Count <= parsed.Spec.Priorities[0].GPU.Count {
				t.Fatalf("%s: expected multi-GPU fallback tiers after 1-GPU shapes", docKey)
			}
		}

		// Default controller renders HIBERNAUT_MULTIKUEUE_STOCKOUT_HOLD_ENABLED="true" ("45s")
		// and RollingUpdate maxSurge=0 / maxUnavailable=1 for replicas >= 2.
		defaultCtrlDoc := docs["Deployment/hibernaut-controller"]
		if !docHasEnvValue(defaultCtrlDoc, "HIBERNAUT_MULTIKUEUE_STOCKOUT_HOLD_ENABLED", "true") {
			t.Fatalf("expected default HIBERNAUT_MULTIKUEUE_STOCKOUT_HOLD_ENABLED=\"true\", got:\n%s", defaultCtrlDoc)
		}
		if !docHasEnvValue(defaultCtrlDoc, "HIBERNAUT_MULTIKUEUE_STOCKOUT_HOLD_DURATION", "45s") {
			t.Fatalf("expected default HIBERNAUT_MULTIKUEUE_STOCKOUT_HOLD_DURATION=\"45s\", got:\n%s", defaultCtrlDoc)
		}
		var ctrlDep appsv1.Deployment
		if err := k8syaml.Unmarshal([]byte(defaultCtrlDoc), &ctrlDep); err != nil {
			t.Fatalf("unmarshal Deployment/hibernaut-controller: %v", err)
		}
		if ctrlDep.Spec.Strategy.Type != appsv1.RollingUpdateDeploymentStrategyType ||
			ctrlDep.Spec.Strategy.RollingUpdate == nil ||
			ctrlDep.Spec.Strategy.RollingUpdate.MaxSurge == nil ||
			ctrlDep.Spec.Strategy.RollingUpdate.MaxSurge.IntVal != 0 ||
			ctrlDep.Spec.Strategy.RollingUpdate.MaxUnavailable == nil ||
			ctrlDep.Spec.Strategy.RollingUpdate.MaxUnavailable.IntVal != 1 {
			t.Fatalf("expected Deployment/hibernaut-controller RollingUpdate maxSurge=0 maxUnavailable=1, got %+v", ctrlDep.Spec.Strategy)
		}
		// Spot ComputeClasses preserve shutdownGracePeriodSeconds; Flex-Start ComputeClasses omit it.
		for docKey, rawDoc := range docs {
			if strings.HasPrefix(docKey, "ComputeClass/hibernaut-spot-") {
				if !strings.Contains(rawDoc, "shutdownGracePeriodSeconds:") {
					t.Fatalf("expected Spot %s to preserve shutdownGracePeriodSeconds", docKey)
				}
			} else if strings.HasPrefix(docKey, "ComputeClass/hibernaut-flex-start-") {
				if strings.Contains(rawDoc, "shutdownGracePeriodSeconds") || strings.Contains(rawDoc, "shutdownGracePeriodCriticalPodsSeconds") {
					t.Fatalf("expected Flex-Start %s to omit shutdownGracePeriodSeconds, got:\n%s", docKey, rawDoc)
				}
			}
		}

		// Mixed Spot+Flex-Start ComputeClasses (flexStartFallback=true): zero priorityDefaults.nodeSystemConfig,
		// per-priority shutdownGracePeriodSeconds on every spot: true rule, and zero on every flexStart rule.
		for _, tc := range []struct {
			name        string
			extraArgs   []string
			expectZones bool
		}{
			{
				name:        "mixed_without_zones",
				extraArgs:   []string{"--set", "computeClasses.flexStartFallback=true"},
				expectZones: false,
			},
			{
				name: "mixed_with_zones",
				extraArgs: []string{
					"--set", "computeClasses.flexStartFallback=true",
					"--set", "computeClasses.zones={us-central1-a,us-central1-b}",
				},
				expectZones: true,
			},
		} {
			t.Run(tc.name, func(t *testing.T) {
				_, mixedDocs, _ := renderHelmChartForAgentMountsTest(t, helmBin, chartDir, tc.extraArgs...)
				checkedMixed := 0
				for docKey, rawDoc := range mixedDocs {
					if !strings.HasPrefix(docKey, "ComputeClass/hibernaut-spot-") {
						continue
					}
					checkedMixed++
					var obj unstructured.Unstructured
					if err := k8syaml.Unmarshal([]byte(rawDoc), &obj.Object); err != nil {
						t.Fatalf("unmarshal %s: %v", docKey, err)
					}
					pd, hasPD, err := unstructured.NestedMap(obj.Object, "spec", "priorityDefaults")
					if err != nil {
						t.Fatalf("%s spec.priorityDefaults: %v", docKey, err)
					}
					if tc.expectZones {
						if !hasPD {
							t.Fatalf("expected %s to keep spec.priorityDefaults for zones", docKey)
						}
						if _, hasNSC := pd["nodeSystemConfig"]; hasNSC {
							t.Fatalf("expected mixed %s to omit spec.priorityDefaults.nodeSystemConfig, got %+v", docKey, pd)
						}
						zones, hasZones, _ := unstructured.NestedStringSlice(pd, "location", "zones")
						if !hasZones || len(zones) != 2 {
							t.Fatalf("expected mixed %s priorityDefaults.location.zones to keep 2 zones, got %v", docKey, zones)
						}
					} else if hasPD {
						t.Fatalf("expected mixed %s without zones to omit spec.priorityDefaults, got %+v", docKey, pd)
					}

					priorities, found, err := unstructured.NestedSlice(obj.Object, "spec", "priorities")
					if err != nil || !found || len(priorities) == 0 {
						t.Fatalf("expected non-empty spec.priorities on %s (found=%v err=%v)", docKey, found, err)
					}
					spotCount := 0
					flexCount := 0
					for idx, rawP := range priorities {
						pm, ok := rawP.(map[string]any)
						if !ok {
							t.Fatalf("%s priority[%d] is not a map: %T", docKey, idx, rawP)
						}
						spotVal, _ := pm["spot"].(bool)
						flexEnabled, _, _ := unstructured.NestedBool(pm, "flexStart", "enabled")
						if spotVal {
							spotCount++
							grace, hasGrace, _ := unstructured.NestedInt64(pm, "nodeSystemConfig", "kubeletConfig", "shutdownGracePeriodSeconds")
							crit, hasCrit, _ := unstructured.NestedInt64(pm, "nodeSystemConfig", "kubeletConfig", "shutdownGracePeriodCriticalPodsSeconds")
							if !hasGrace || grace != 120 || !hasCrit || crit != 5 {
								t.Fatalf("expected spot priority[%d] on %s to set shutdownGracePeriodSeconds=120 and critical=5, got %+v", idx, docKey, pm)
							}
						} else if flexEnabled {
							flexCount++
							if _, hasNSC := pm["nodeSystemConfig"]; hasNSC {
								t.Fatalf("expected flexStart priority[%d] on %s to omit nodeSystemConfig, got %+v", idx, docKey, pm)
							}
						} else {
							t.Fatalf("unexpected priority[%d] on %s that is neither spot nor flexStart: %+v", idx, docKey, pm)
						}
					}
					if spotCount == 0 || spotCount != flexCount {
						t.Fatalf("expected matching non-zero spot (%d) and flexStart (%d) priorities on %s", spotCount, flexCount, docKey)
					}
				}
				if checkedMixed != 9 {
					t.Fatalf("expected 9 mixed hibernaut-spot-* ComputeClasses, checked %d", checkedMixed)
				}
			})
		}

		// Default: GCS_CHUNK_SIZE_MIB="64" and GCS_UPLOAD_CONCURRENCY omitted when 0.
		defaultAgentDoc := docs["DaemonSet/hibernaut-agent"]
		if !docHasEnvValue(defaultAgentDoc, "GCS_CHUNK_SIZE_MIB", "64") {
			t.Fatalf("expected default GCS_CHUNK_SIZE_MIB=\"64\", got:\n%s", defaultAgentDoc)
		}
		for _, env := range dsDefault.Spec.Template.Spec.Containers[0].Env {
			if env.Name == "GCS_UPLOAD_CONCURRENCY" {
				t.Fatalf("expected GCS_UPLOAD_CONCURRENCY omitted when gcs.uploadConcurrency=0, got %q", env.Value)
			}
		}

		// Explicit gcs.chunkSizeMiB=0 and gcs.uploadConcurrency=144.
		_, customDocs, _ := renderHelmChartForAgentMountsTest(
			t, helmBin, chartDir,
			"--set", "gcs.chunkSizeMiB=0",
			"--set", "gcs.uploadConcurrency=144",
		)
		customAgentDoc := customDocs["DaemonSet/hibernaut-agent"]
		if !docHasEnvValue(customAgentDoc, "GCS_CHUNK_SIZE_MIB", "0") {
			t.Fatalf("expected explicit gcs.chunkSizeMiB=0 to render GCS_CHUNK_SIZE_MIB=\"0\", got:\n%s", customAgentDoc)
		}
		if !docHasEnvValue(customAgentDoc, "GCS_UPLOAD_CONCURRENCY", "144") {
			t.Fatalf("expected gcs.uploadConcurrency=144 to render GCS_UPLOAD_CONCURRENCY=\"144\", got:\n%s", customAgentDoc)
		}
	})
}

func collectPodTemplateSpecs(node any, out *[]map[string]any) {
	switch val := node.(type) {
	case map[string]any:
		if tmpl, ok := val["template"].(map[string]any); ok {
			if spec, ok := tmpl["spec"].(map[string]any); ok {
				if _, hasCtrs := spec["containers"]; hasCtrs {
					*out = append(*out, spec)
				}
			}
		}
		for _, child := range val {
			collectPodTemplateSpecs(child, out)
		}
	case []any:
		for _, item := range val {
			collectPodTemplateSpecs(item, out)
		}
	}
}

func TestTurnkeyExampleWorkloadsSatisfyTightMemoryLimitAdvisory(t *testing.T) {
	exampleGlobs := []string{
		filepath.Join("..", "..", "examples", "workloads", "*.yaml"),
		filepath.Join("..", "..", "examples", "benchmarks", "*.yaml"),
	}
	checkedTemplates := 0
	foundOneGPUExample := false

	for _, pattern := range exampleGlobs {
		paths, err := filepath.Glob(pattern)
		if err != nil {
			t.Fatalf("glob %s: %v", pattern, err)
		}
		for _, path := range paths {
			if filepath.Base(path) == "pytorch-spot-1gpu-job.yaml" {
				foundOneGPUExample = true
			}
			raw, err := os.ReadFile(path)
			if err != nil {
				t.Fatalf("read %s: %v", path, err)
			}
			dec := k8syaml.NewYAMLOrJSONDecoder(bufio.NewReader(strings.NewReader(string(raw))), 4096)
			for {
				var obj unstructured.Unstructured
				if dErr := dec.Decode(&obj); dErr != nil {
					if errors.Is(dErr, io.EOF) {
						break
					}
					t.Fatalf("decode %s: %v", path, dErr)
				}
				if len(obj.Object) == 0 {
					continue
				}
				var specs []map[string]any
				collectPodTemplateSpecs(obj.Object, &specs)
				for idx, specMap := range specs {
					var podSpec corev1.PodSpec
					if cErr := runtime.DefaultUnstructuredConverter.FromUnstructured(specMap, &podSpec); cErr != nil {
						t.Fatalf("%s (%s#%d): convert PodSpec: %v", path, obj.GetName(), idx, cErr)
					}
					checkedTemplates++
					pod := corev1.Pod{Spec: podSpec}
					if tight, msg := inspectTightMemoryLimitAdvisory(&pod); tight {
						t.Fatalf("%s (%s#%d) triggers TightMemoryLimitAdvisory: %s", path, obj.GetName(), idx, msg)
					}
				}
			}
		}
	}

	if !foundOneGPUExample {
		t.Fatal("expected examples/workloads/pytorch-spot-1gpu-job.yaml to exist")
	}
	if checkedTemplates < 10 {
		t.Fatalf("expected at least 10 PodSpec templates across examples/, checked %d", checkedTemplates)
	}
}

func TestHelmCPUAgentDaemonSetAndGuards(t *testing.T) {
	helmBin := resolveHelmBinaryForAgentMountsTest(t)
	chartDir := filepath.Join("..", "..", "deploy", "charts", "gke-hibernaut")

	getEnv := func(envs []corev1.EnvVar, name string) (string, bool) {
		for _, e := range envs {
			if e.Name == name {
				return e.Value, true
			}
		}
		return "", false
	}

	t.Run("default render includes hibernaut-agent-cpu with disjoint selector, zero NVIDIA mounts, non-GPU/TPU affinity, and matching controller selector", func(t *testing.T) {
		_, docs, gpuDS := renderHelmChartForAgentMountsTest(
			t, helmBin, chartDir,
			"--set", "metrics.podMonitoring.enabled=true",
			"--set", "workloadIdentity.workloadIdentityPool=test.svc.id.goog",
		)
		cpuRaw := docs["DaemonSet/hibernaut-agent-cpu"]
		if cpuRaw == "" {
			t.Fatalf("expected DaemonSet/hibernaut-agent-cpu in default render")
		}
		var cpuDS appsv1.DaemonSet
		if err := k8syaml.Unmarshal([]byte(cpuRaw), &cpuDS); err != nil {
			t.Fatalf("unmarshal DaemonSet/hibernaut-agent-cpu: %v\n%s", err, cpuRaw)
		}
		if cpuDS.Name != "hibernaut-agent-cpu" ||
			cpuDS.Labels["app"] != "hibernaut-agent-cpu" ||
			cpuDS.Spec.Selector == nil ||
			cpuDS.Spec.Selector.MatchLabels["app"] != "hibernaut-agent-cpu" ||
			cpuDS.Spec.Template.Labels["app"] != "hibernaut-agent-cpu" {
			t.Fatalf("unexpected hibernaut-agent-cpu identity/selector labels: %+v", cpuDS.ObjectMeta)
		}

		podSpec := cpuDS.Spec.Template.Spec
		if podSpec.ServiceAccountName != "hibernaut-agent-sa" || podSpec.PriorityClassName != "system-node-critical" {
			t.Fatalf("unexpected SA=%q priorityClass=%q", podSpec.ServiceAccountName, podSpec.PriorityClassName)
		}
		if !podSpec.HostPID || !podSpec.HostNetwork {
			t.Fatalf("expected hostPID=true and hostNetwork=true on hibernaut-agent-cpu")
		}
		wantDefaultSel := map[string]string{"hibernaut-enabled": "true"}
		if !reflect.DeepEqual(podSpec.NodeSelector, wantDefaultSel) {
			t.Fatalf("hibernaut-agent-cpu nodeSelector = %v, want %v", podSpec.NodeSelector, wantDefaultSel)
		}

		if podSpec.Affinity == nil || podSpec.Affinity.NodeAffinity == nil ||
			podSpec.Affinity.NodeAffinity.RequiredDuringSchedulingIgnoredDuringExecution == nil {
			t.Fatalf("expected required nodeAffinity on hibernaut-agent-cpu")
		}
		terms := podSpec.Affinity.NodeAffinity.RequiredDuringSchedulingIgnoredDuringExecution.NodeSelectorTerms
		if len(terms) != 1 || len(terms[0].MatchExpressions) != 5 {
			t.Fatalf("expected 1 nodeSelectorTerm with 5 matchExpressions, got %+v", terms)
		}
		gotExprs := make(map[string]corev1.NodeSelectorRequirement, 5)
		for _, expr := range terms[0].MatchExpressions {
			gotExprs[expr.Key] = expr
		}
		if req, ok := gotExprs["cloud.google.com/gke-accelerator"]; !ok || req.Operator != corev1.NodeSelectorOpDoesNotExist {
			t.Fatalf("expected cloud.google.com/gke-accelerator DoesNotExist, got %+v", req)
		}
		if req, ok := gotExprs["nvidia.com/gpu.present"]; !ok || req.Operator != corev1.NodeSelectorOpNotIn || !reflect.DeepEqual(req.Values, []string{"true"}) {
			t.Fatalf("expected nvidia.com/gpu.present NotIn [true], got %+v", req)
		}
		if req, ok := gotExprs["cloud.google.com/gke-tpu-accelerator"]; !ok || req.Operator != corev1.NodeSelectorOpDoesNotExist {
			t.Fatalf("expected cloud.google.com/gke-tpu-accelerator DoesNotExist, got %+v", req)
		}
		if req, ok := gotExprs["kubernetes.io/arch"]; !ok || req.Operator != corev1.NodeSelectorOpIn || !reflect.DeepEqual(req.Values, []string{"amd64"}) {
			t.Fatalf("expected kubernetes.io/arch In [amd64], got %+v", req)
		}
		if req, ok := gotExprs["kubernetes.io/os"]; !ok || req.Operator != corev1.NodeSelectorOpIn || !reflect.DeepEqual(req.Values, []string{"linux"}) {
			t.Fatalf("expected kubernetes.io/os In [linux], got %+v", req)
		}
		for _, tol := range podSpec.Tolerations {
			if tol.Key == "nvidia.com/gpu" {
				t.Fatalf("hibernaut-agent-cpu must not include nvidia.com/gpu toleration: %+v", tol)
			}
		}

		if len(podSpec.Containers) != 1 {
			t.Fatalf("expected 1 container on hibernaut-agent-cpu, got %d", len(podSpec.Containers))
		}
		ctr := podSpec.Containers[0]
		gpuCtr := gpuDS.Spec.Template.Spec.Containers[0]
		if ctr.Image != gpuCtr.Image {
			t.Fatalf("hibernaut-agent-cpu image %q != hibernaut-agent image %q", ctr.Image, gpuCtr.Image)
		}
		if val, ok := getEnv(ctr.Env, "HIBERNAUT_NODE_CLASS"); !ok || val != "cpu" {
			t.Fatalf("expected HIBERNAUT_NODE_CLASS=\"cpu\" on hibernaut-agent-cpu, got %q (ok=%v)", val, ok)
		}
		if _, ok := getEnv(gpuCtr.Env, "HIBERNAUT_NODE_CLASS"); ok {
			t.Fatalf("did not expect HIBERNAUT_NODE_CLASS on GPU hibernaut-agent")
		}
		for _, forbiddenEnv := range []string{"LD_LIBRARY_PATH", "HIBERNAUT_PAUSE_NVML_COLLECTORS", "HIBERNAUT_CUDA_CHECKPOINT_CONCURRENCY"} {
			if _, ok := getEnv(ctr.Env, forbiddenEnv); ok {
				t.Fatalf("unexpected GPU-only env %s on hibernaut-agent-cpu", forbiddenEnv)
			}
		}
		if pathVal, ok := getEnv(ctr.Env, "PATH"); ok && strings.Contains(pathVal, "/usr/local/nvidia") {
			t.Fatalf("hibernaut-agent-cpu PATH must not reference /usr/local/nvidia: %q", pathVal)
		}

		if ctr.VolumeMounts[0].Name != "agent-run" || ctr.VolumeMounts[0].MountPath != "/run" {
			t.Fatalf("expected agent-run at /run first on hibernaut-agent-cpu, got %+v", ctr.VolumeMounts[0])
		}
		for _, vm := range ctr.VolumeMounts {
			if vm.Name == "nvidia-install-dir-host" || strings.Contains(vm.MountPath, "/usr/local/nvidia") {
				t.Fatalf("unexpected NVIDIA volumeMount on hibernaut-agent-cpu: %+v", vm)
			}
			if vm.MountPropagation != nil && *vm.MountPropagation == corev1.MountPropagationBidirectional {
				t.Fatalf("unexpected Bidirectional mountPropagation on hibernaut-agent-cpu: %+v", vm)
			}
		}
		for _, v := range podSpec.Volumes {
			if v.Name == "nvidia-install-dir-host" || (v.HostPath != nil && strings.Contains(v.HostPath.Path, "nvidia")) {
				t.Fatalf("unexpected NVIDIA volume on hibernaut-agent-cpu: %+v", v)
			}
		}

		// Smaller requests than GPU agent and zero memory limit.
		if ctr.Resources.Requests.Cpu().Cmp(*gpuCtr.Resources.Requests.Cpu()) >= 0 {
			t.Fatalf("expected CPU agent CPU request (%s) < GPU agent (%s)", ctr.Resources.Requests.Cpu(), gpuCtr.Resources.Requests.Cpu())
		}
		if ctr.Resources.Requests.Memory().Cmp(*gpuCtr.Resources.Requests.Memory()) >= 0 {
			t.Fatalf("expected CPU agent memory request (%s) < GPU agent (%s)", ctr.Resources.Requests.Memory(), gpuCtr.Resources.Requests.Memory())
		}
		if _, hasMemLim := ctr.Resources.Limits[corev1.ResourceMemory]; hasMemLim {
			t.Fatalf("hibernaut-agent-cpu must not set limits.memory (cgroup v2 tmpfs safety): %+v", ctr.Resources.Limits)
		}

		// Controller HIBERNAUT_CPU_AGENT_NODE_SELECTOR matches CPU DS nodeSelector via parseNodeSelectorEnv.
		var ctrlDep appsv1.Deployment
		if err := k8syaml.Unmarshal([]byte(docs["Deployment/hibernaut-controller"]), &ctrlDep); err != nil {
			t.Fatalf("unmarshal controller Deployment: %v", err)
		}
		rawCPUSel, ok := getEnv(ctrlDep.Spec.Template.Spec.Containers[0].Env, "HIBERNAUT_CPU_AGENT_NODE_SELECTOR")
		if !ok {
			t.Fatalf("expected HIBERNAUT_CPU_AGENT_NODE_SELECTOR on hibernaut-controller")
		}
		parsedSel, err := parseNodeSelectorEnv("HIBERNAUT_CPU_AGENT_NODE_SELECTOR", rawCPUSel)
		if err != nil {
			t.Fatalf("parseNodeSelectorEnv(%q): %v", rawCPUSel, err)
		}
		if !reflect.DeepEqual(parsedSel, podSpec.NodeSelector) {
			t.Fatalf("controller HIBERNAUT_CPU_AGENT_NODE_SELECTOR %v != CPU DS nodeSelector %v", parsedSel, podSpec.NodeSelector)
		}

		// Third PodMonitoring targeting hibernaut-agent-cpu.
		cpuPMRaw := docs["PodMonitoring/hibernaut-agent-cpu-metrics"]
		if cpuPMRaw == "" {
			t.Fatalf("expected PodMonitoring/hibernaut-agent-cpu-metrics when podMonitoring.enabled=true")
		}
		var cpuPM unstructured.Unstructured
		if err := k8syaml.Unmarshal([]byte(cpuPMRaw), &cpuPM.Object); err != nil {
			t.Fatalf("unmarshal PodMonitoring/hibernaut-agent-cpu-metrics: %v", err)
		}
		matchLabels, _, _ := unstructured.NestedStringMap(cpuPM.Object, "spec", "selector", "matchLabels")
		if !reflect.DeepEqual(matchLabels, map[string]string{"app": "hibernaut-agent-cpu"}) {
			t.Fatalf("PodMonitoring/hibernaut-agent-cpu-metrics matchLabels = %v", matchLabels)
		}
	})

	t.Run("AND-composed effectiveCPUSelector and YAML bool true handling", func(t *testing.T) {
		for _, tc := range []struct {
			name      string
			extraArgs []string
			wantSel   map[string]string
		}{
			{
				name:      "custom team label",
				extraArgs: []string{"--set", "agent.nodeSelector.team=ml"},
				wantSel:   map[string]string{"hibernaut-enabled": "true", "team": "ml"},
			},
			{
				name:      "yaml bool true",
				extraArgs: []string{"--set", "agent.nodeSelector.hibernaut-enabled=true"},
				wantSel:   map[string]string{"hibernaut-enabled": "true"},
			},
		} {
			t.Run(tc.name, func(t *testing.T) {
				_, docs, _ := renderHelmChartForAgentMountsTest(t, helmBin, chartDir, tc.extraArgs...)
				var cpuDS appsv1.DaemonSet
				if err := k8syaml.Unmarshal([]byte(docs["DaemonSet/hibernaut-agent-cpu"]), &cpuDS); err != nil {
					t.Fatalf("unmarshal DaemonSet/hibernaut-agent-cpu: %v", err)
				}
				if !reflect.DeepEqual(cpuDS.Spec.Template.Spec.NodeSelector, tc.wantSel) {
					t.Fatalf("CPU DS nodeSelector = %v, want %v", cpuDS.Spec.Template.Spec.NodeSelector, tc.wantSel)
				}
				var ctrlDep appsv1.Deployment
				if err := k8syaml.Unmarshal([]byte(docs["Deployment/hibernaut-controller"]), &ctrlDep); err != nil {
					t.Fatalf("unmarshal controller Deployment: %v", err)
				}
				rawCPUSel, ok := getEnv(ctrlDep.Spec.Template.Spec.Containers[0].Env, "HIBERNAUT_CPU_AGENT_NODE_SELECTOR")
				if !ok {
					t.Fatalf("expected HIBERNAUT_CPU_AGENT_NODE_SELECTOR on controller")
				}
				parsedSel, err := parseNodeSelectorEnv("HIBERNAUT_CPU_AGENT_NODE_SELECTOR", rawCPUSel)
				if err != nil {
					t.Fatalf("parseNodeSelectorEnv(%q): %v", rawCPUSel, err)
				}
				if !reflect.DeepEqual(parsedSel, tc.wantSel) {
					t.Fatalf("parsed HIBERNAUT_CPU_AGENT_NODE_SELECTOR = %v, want %v", parsedSel, tc.wantSel)
				}
			})
		}
	})

	t.Run("skip guards omit CPU DS, controller env, and CPU PodMonitoring", func(t *testing.T) {
		for _, tc := range []struct {
			name      string
			extraArgs []string
		}{
			{
				name:      "gpuNodesOnly=false",
				extraArgs: []string{"--set", "agent.gpuNodesOnly=false", "--set", "metrics.podMonitoring.enabled=true"},
			},
			{
				name:      "hibernaut-enabled=yes",
				extraArgs: []string{"--set-string", "agent.nodeSelector.hibernaut-enabled=yes", "--set", "metrics.podMonitoring.enabled=true"},
			},
			{
				name:      "hibernaut-enabled=false",
				extraArgs: []string{"--set", "agent.nodeSelector.hibernaut-enabled=false", "--set", "metrics.podMonitoring.enabled=true"},
			},
		} {
			t.Run(tc.name, func(t *testing.T) {
				_, docs, _ := renderHelmChartForAgentMountsTest(t, helmBin, chartDir, tc.extraArgs...)
				if docs["DaemonSet/hibernaut-agent-cpu"] != "" {
					t.Fatalf("expected DaemonSet/hibernaut-agent-cpu omitted for %s", tc.name)
				}
				if docs["PodMonitoring/hibernaut-agent-cpu-metrics"] != "" {
					t.Fatalf("expected PodMonitoring/hibernaut-agent-cpu-metrics omitted for %s", tc.name)
				}
				if docs["PodMonitoring/hibernaut-agent-metrics"] == "" {
					t.Fatalf("expected GPU PodMonitoring/hibernaut-agent-metrics retained for %s", tc.name)
				}
				var ctrlDep appsv1.Deployment
				if err := k8syaml.Unmarshal([]byte(docs["Deployment/hibernaut-controller"]), &ctrlDep); err != nil {
					t.Fatalf("unmarshal controller Deployment: %v", err)
				}
				if val, ok := getEnv(ctrlDep.Spec.Template.Spec.Containers[0].Env, "HIBERNAUT_CPU_AGENT_NODE_SELECTOR"); ok {
					t.Fatalf("expected HIBERNAUT_CPU_AGENT_NODE_SELECTOR omitted for %s, got %q", tc.name, val)
				}
			})
		}
	})

	t.Run("NOTES.txt warns when hibernaut-agent-cpu is skipped and notes pre-existing CPU pool upgrades", func(t *testing.T) {
		tmpChart := filepath.Join(t.TempDir(), "chart")
		if err := filepath.Walk(chartDir, func(srcPath string, info os.FileInfo, walkErr error) error {
			if walkErr != nil {
				return walkErr
			}
			rel, err := filepath.Rel(chartDir, srcPath)
			if err != nil {
				return err
			}
			dstPath := filepath.Join(tmpChart, rel)
			if info.IsDir() {
				return os.MkdirAll(dstPath, 0o755)
			}
			data, err := os.ReadFile(srcPath)
			if err != nil {
				return err
			}
			return os.WriteFile(dstPath, data, info.Mode())
		}); err != nil {
			t.Fatalf("copy chart: %v", err)
		}
		notesRaw, err := os.ReadFile(filepath.Join(tmpChart, "templates", "NOTES.txt"))
		if err != nil {
			t.Fatalf("read NOTES.txt: %v", err)
		}
		tplBody := "{{- define \"notes_cpu_test\" -}}\n" + string(notesRaw) + "\n{{- end -}}\n"
		if err := os.WriteFile(filepath.Join(tmpChart, "templates", "_notes_cpu_test.tpl"), []byte(tplBody), 0o644); err != nil {
			t.Fatal(err)
		}
		wrapperYAML := "apiVersion: v1\nkind: ConfigMap\nmetadata:\n  name: notes-cpu-render\ndata:\n  notes: |\n{{ include \"notes_cpu_test\" . | indent 4 }}\n"
		if err := os.WriteFile(filepath.Join(tmpChart, "templates", "notes-cpu-render.yaml"), []byte(wrapperYAML), 0o644); err != nil {
			t.Fatal(err)
		}

		renderNotes := func(extraArgs ...string) string {
			t.Helper()
			args := []string{
				"template", "gke-hibernaut", tmpChart,
				"--show-only", "templates/notes-cpu-render.yaml",
				"--namespace", "hibernaut-system",
				"--set", "image.repository=example.pkg.dev/test-project/gke-hibernaut/gke-hibernaut",
				"--set", "image.digest=sha256:0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef",
				"--set", "gcs.bucket=test-hibernaut-bucket",
			}
			args = append(args, extraArgs...)
			out, err := exec.Command(helmBin, args...).CombinedOutput()
			if err != nil {
				t.Fatalf("render NOTES.txt (%v): %v\n%s", extraArgs, err, string(out))
			}
			return string(out)
		}

		defaultNotes := renderNotes()
		if !strings.Contains(defaultNotes, "CPU-ONLY UPGRADE NOTE") || !strings.Contains(defaultNotes, "pre-existing CPU node pool") {
			t.Fatalf("expected CPU upgrade note in default NOTES.txt:\n%s", defaultNotes)
		}
		if strings.Contains(defaultNotes, "hibernaut-agent-cpu DaemonSet was skipped") {
			t.Fatalf("unexpected CPU skip warning in default NOTES.txt:\n%s", defaultNotes)
		}

		skipGPUNotes := renderNotes("--set", "agent.gpuNodesOnly=false")
		if !strings.Contains(skipGPUNotes, "WARNING: hibernaut-agent-cpu DaemonSet was skipped because agent.gpuNodesOnly=false") {
			t.Fatalf("expected gpuNodesOnly=false skip warning in NOTES.txt:\n%s", skipGPUNotes)
		}

		skipConflictNotes := renderNotes("--set-string", "agent.nodeSelector.hibernaut-enabled=yes")
		if !strings.Contains(skipConflictNotes, "WARNING: hibernaut-agent-cpu DaemonSet was skipped because agent.nodeSelector sets") {
			t.Fatalf("expected nodeSelector conflict skip warning in NOTES.txt:\n%s", skipConflictNotes)
		}
	})

	t.Run("spot-cpu-computeclass example passes ValidateCPUOnlyComputeClass", func(t *testing.T) {
		exPath := filepath.Join("..", "..", "examples", "spot-cpu-computeclass.yaml")
		raw, err := os.ReadFile(exPath)
		if err != nil {
			t.Fatalf("read %s: %v", exPath, err)
		}
		var ccObj unstructured.Unstructured
		if err := k8syaml.Unmarshal(raw, &ccObj.Object); err != nil {
			t.Fatalf("unmarshal %s: %v", exPath, err)
		}
		if ok, reason := workload.ValidateCPUOnlyComputeClass(&ccObj, map[string]string{"hibernaut-enabled": "true"}); !ok {
			t.Fatalf("examples/spot-cpu-computeclass.yaml failed ValidateCPUOnlyComputeClass: %s", reason)
		}
	})
}
