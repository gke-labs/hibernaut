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

package internalauth

import (
	"crypto/hmac"
	"crypto/rand"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"slices"
	"strconv"
	"strings"

	cseccomp "github.com/containerd/containerd/v2/contrib/seccomp"
	specs "github.com/opencontainers/runtime-spec/specs-go"
)

const (
	WebhookTLSSecretName   = "hibernaut-webhook-tls"
	InternalAuthSecretName = "hibernaut-internal-auth"

	SecretKeyTLSCert              = "tls.crt"
	SecretKeyTLSKey               = "tls.key"
	SecretKeyCACert               = "ca.crt"
	SecretKeyPrestopHMAC          = "prestop-hmac-key"
	SecretKeyPreviousPrestopHMAC  = "previous-prestop-hmac-key"
	SecretKeyManifestHMAC         = "manifest-hmac-key"
	SecretKeyPreviousManifestHMAC = "previous-manifest-hmac-key"

	HeaderPrestopToken = "X-Hibernaut-Prestop-Token"
	AnnPrestopAuth     = "hibernaut.gke.io/prestop-auth"
	AnnPrestopNonce    = "hibernaut.gke.io/prestop-nonce"
	PrestopAuthHMACV1  = "hmac-v1"

	SeccompProfileFileName     = "hibernaut-runtime-default.json"
	SeccompProfileRelPath      = "profiles/" + SeccompProfileFileName
	CRIUSeccompProfileFileName = "hibernaut-criu.json"
	CRIUSeccompProfileRelPath  = "profiles/" + CRIUSeccompProfileFileName
	CompatCRIUSeccompFileName  = "criu-seccomp.json"
	CompatCRIUSeccompRelPath   = "profiles/" + CompatCRIUSeccompFileName
	LegacySeccompFileName      = "block-iouring.json"
	LegacySeccompRelPath       = "profiles/" + LegacySeccompFileName

	// ArchPrctlReqXcompPerm is Linux x86_64 arch_prctl(ARCH_REQ_XCOMP_PERM = 0x1023),
	// requested by glibc/OneDNN/PyTorch/OpenBLAS to enable Intel AMX XTILEDATA state.
	// Denying it with EINVAL forces AVX-512 fallback so CRIU dump/restore never fails
	// on AMX extended FPU xsave state on Sapphire/Emerald Rapids hosts.
	ArchPrctlReqXcompPerm = uint64(0x1023)

	AgentActionPath = "/internal/agent-action"

	ActionCordonNode                  = "cordon-node"
	ActionUncordonNode                = "uncordon-node"
	ActionDisownPod                   = "disown-pod"
	ActionDisownAndDeletePod          = "disown-and-delete-pod"
	ActionMarkPodRestoreDone          = "mark-pod-restore-done"
	ActionClearPodRestoreDone         = "clear-pod-restore-done"
	ActionMarkPodColdRestarted        = "mark-pod-cold-restarted"
	ActionClearHibernautAnnotations   = "clear-hibernaut-annotations"
	ActionDeleteFixedIdentityPod      = "delete-fixed-identity-pod"
	ActionMintWIToken                 = "mint-wi-token"
	ActionClaimRestoreTarget          = "claim-restore-target"
	ActionCheckPoolKernelDriverCompat = "check-pool-kernel-driver-compat"
	ActionReportNodeGPUDriver         = "report-node-gpu-driver"
	ActionRecordSnapshotGC            = "record-snapshot-gc"
	ActionGangCutRequest              = "gang-cut-request"
	ActionGangReport                  = "gang-report"
)

// AgentActionRequest describes a node-scoped mutation requested by hibernaut-agent
// and executed by hibernaut-controller after verifying the agent's bound KSA JWT
// and node ownership via authentication.k8s.io/v1 TokenReview.
type AgentActionRequest struct {
	Action              string   `json:"action"`
	NodeName            string   `json:"nodeName"`
	Preempting          bool     `json:"preempting,omitempty"`
	PodNamespace        string   `json:"podNamespace,omitempty"`
	PodName             string   `json:"podName,omitempty"`
	ExpectedPodUID      string   `json:"expectedPodUID,omitempty"`
	RestoredContainerID string   `json:"restoredContainerId,omitempty"`
	SnapshotID          string   `json:"snapshotId,omitempty"`
	SnapshotIDs         []string `json:"snapshotIds,omitempty"`
	DeletedObjects      int      `json:"deletedObjects,omitempty"`
	ReclaimedBytes      int64    `json:"reclaimedBytes,omitempty"`
	Reason              string   `json:"reason,omitempty"`
	HibernautName       string   `json:"hibernautName,omitempty"`
	AnnotationKeys      []string `json:"annotationKeys,omitempty"`
	Audience            string   `json:"audience,omitempty"`
	WantKernel          string   `json:"wantKernel,omitempty"`
	WantDriver          string   `json:"wantDriver,omitempty"`
	CallerNodeKernel    string   `json:"callerNodeKernel,omitempty"`
	CallerNodeDriver    string   `json:"callerNodeDriver,omitempty"`
}

// AgentActionResponse is returned by POST /internal/agent-action.
type AgentActionResponse struct {
	OK               bool   `json:"ok"`
	Applied          bool   `json:"applied,omitempty"`
	Error            string `json:"error,omitempty"`
	Skipped          bool   `json:"skipped,omitempty"`
	Token            string `json:"token,omitempty"`
	ExpiresIn        int    `json:"expiresIn,omitempty"`
	AllNodesMismatch bool   `json:"allNodesMismatch,omitempty"`
}

// GenerateRandomHex returns nBytes of CSPRNG entropy encoded as lowercase hex.
func GenerateRandomHex(nBytes int) (string, error) {
	if nBytes <= 0 {
		nBytes = 16
	}
	b := make([]byte, nBytes)
	if _, err := rand.Read(b); err != nil {
		return "", fmt.Errorf("read random bytes: %w", err)
	}
	return hex.EncodeToString(b), nil
}

// ComputePrestopToken computes a hex HMAC-SHA256 token over (namespace, hibernautName, nonce).
// Using a per-pod admission nonce avoids depending on pod.Name, which is empty at admission
// time for GenerateName pods created by Job/JobSet controllers, while still uniquely binding
// each token to a single pod's live annotations.
func ComputePrestopToken(key []byte, namespace, hibernautName, nonce string) string {
	if len(key) == 0 || strings.TrimSpace(namespace) == "" || strings.TrimSpace(hibernautName) == "" || strings.TrimSpace(nonce) == "" {
		return ""
	}
	mac := hmac.New(sha256.New, key)
	_, _ = mac.Write([]byte("prestop-v1|"))
	_, _ = mac.Write([]byte(strings.TrimSpace(namespace)))
	_, _ = mac.Write([]byte("|"))
	_, _ = mac.Write([]byte(strings.TrimSpace(hibernautName)))
	_, _ = mac.Write([]byte("|"))
	_, _ = mac.Write([]byte(strings.TrimSpace(nonce)))
	return hex.EncodeToString(mac.Sum(nil))
}

// VerifyPrestopToken verifies a /prestop HMAC-SHA256 token in constant time.
func VerifyPrestopToken(key []byte, namespace, hibernautName, nonce, gotToken string) bool {
	expected := ComputePrestopToken(key, namespace, hibernautName, nonce)
	if expected == "" || strings.TrimSpace(gotToken) == "" {
		return false
	}
	return hmac.Equal([]byte(strings.ToLower(strings.TrimSpace(gotToken))), []byte(expected))
}

func computePass1ReinvocationMAC(key []byte, unixSec int64, randHex, namespace, podName, generateName string, entrypointOnly bool) string {
	mac := hmac.New(sha256.New, key)
	_, _ = mac.Write([]byte("pass1-reinvoke-v1|"))
	_, _ = mac.Write([]byte(strconv.FormatInt(unixSec, 10)))
	_, _ = mac.Write([]byte("|"))
	_, _ = mac.Write([]byte(strings.TrimSpace(randHex)))
	_, _ = mac.Write([]byte("|"))
	_, _ = mac.Write([]byte(strings.TrimSpace(namespace)))
	_, _ = mac.Write([]byte("|"))
	_, _ = mac.Write([]byte(strings.TrimSpace(podName)))
	_, _ = mac.Write([]byte("|"))
	_, _ = mac.Write([]byte(strings.TrimSpace(generateName)))
	_, _ = mac.Write([]byte("|"))
	_, _ = mac.Write([]byte(strconv.FormatBool(entrypointOnly)))
	return hex.EncodeToString(mac.Sum(nil))
}

// SignPass1ReinvocationNonce formats an HMAC-authenticated Pass-1 webhook nonce
// ("v1.<unixSec>.<randHex>.<macHex>") bound to (namespace, podName, generateName, entrypointOnly).
func SignPass1ReinvocationNonce(key []byte, unixSec int64, randHex, namespace, podName, generateName string, entrypointOnly bool) string {
	cleanRand := strings.TrimSpace(randHex)
	cleanNS := strings.TrimSpace(namespace)
	if len(key) == 0 || cleanRand == "" || cleanNS == "" {
		return ""
	}
	macHex := computePass1ReinvocationMAC(key, unixSec, cleanRand, cleanNS, podName, generateName, entrypointOnly)
	return fmt.Sprintf("v1.%d.%s.%s", unixSec, cleanRand, macHex)
}

// VerifyPass1ReinvocationNonce verifies a Pass-1 webhook reinvocation nonce in constant time,
// returning (unixSec, entrypointOnly, true) only when the HMAC signature matches.
func VerifyPass1ReinvocationNonce(key []byte, nonce, namespace, podName, generateName string) (int64, bool, bool) {
	if len(key) == 0 || strings.TrimSpace(namespace) == "" {
		return 0, false, false
	}
	parts := strings.Split(strings.TrimSpace(nonce), ".")
	if len(parts) != 4 || parts[0] != "v1" || parts[2] == "" || len(parts[3]) != 64 {
		return 0, false, false
	}
	unixSec, err := strconv.ParseInt(parts[1], 10, 64)
	if err != nil {
		return 0, false, false
	}
	gotMAC := []byte(strings.ToLower(parts[3]))
	for _, epOnly := range []bool{false, true} {
		wantMAC := computePass1ReinvocationMAC(key, unixSec, parts[2], namespace, podName, generateName, epOnly)
		if hmac.Equal(gotMAC, []byte(wantMAC)) {
			return unixSec, epOnly, true
		}
	}
	return 0, false, false
}

// GenerateRuntimeDefaultBlockIOUringProfile builds a containerd RuntimeDefault seccomp
// profile (defaultAction: SCMP_ACT_ERRNO) augmented with explicit ENOSYS=38 blocking
// for io_uring syscalls so CRIU never encounters uncheckpointable io_uring fds while
// container isolation remains at RuntimeDefault strength.
func GenerateRuntimeDefaultBlockIOUringProfile() ([]byte, error) {
	// Include standard CRI container capabilities plus CAP_SYS_NICE so multi-NUMA
	// PyTorch/NCCL/CUDA topology queries (get_mempolicy, mbind, set_mempolicy) are
	// permitted while privileged kernel syscalls (mount, unshare, setns, bpf, kexec_load,
	// init_module, perf_event_open, userfaultfd, reboot, etc.) remain blocked by SCMP_ACT_ERRNO.
	caps := []string{
		"CAP_CHOWN",
		"CAP_DAC_OVERRIDE",
		"CAP_FSETID",
		"CAP_FOWNER",
		"CAP_MKNOD",
		"CAP_NET_RAW",
		"CAP_SETGID",
		"CAP_SETUID",
		"CAP_SETFCAP",
		"CAP_SETPCAP",
		"CAP_NET_BIND_SERVICE",
		"CAP_SYS_CHROOT",
		"CAP_KILL",
		"CAP_AUDIT_WRITE",
		"CAP_SYS_NICE",
	}
	sp := &specs.Spec{
		Process: &specs.Process{
			Capabilities: &specs.LinuxCapabilities{
				Bounding:    caps,
				Effective:   caps,
				Permitted:   caps,
				Inheritable: caps,
			},
		},
	}
	prof := cseccomp.DefaultProfile(sp)
	if prof == nil {
		return nil, fmt.Errorf("containerd DefaultProfile returned nil")
	}

	blockedUnconditional := map[string]bool{
		"io_uring_enter":    true,
		"io_uring_register": true,
		"io_uring_setup":    true,
		"arch_prctl":        true,
	}

	filtered := make([]specs.LinuxSyscall, 0, len(prof.Syscalls)+3)
	for _, rule := range prof.Syscalls {
		if rule.Action == specs.ActAllow && len(rule.Args) == 0 {
			names := make([]string, 0, len(rule.Names))
			for _, n := range rule.Names {
				if !blockedUnconditional[n] {
					names = append(names, n)
				}
			}
			if len(names) == 0 {
				continue
			}
			rule.Names = names
		}
		filtered = append(filtered, rule)
	}

	nosys := uint(38)  // ENOSYS on x86_64 and aarch64 Linux
	einval := uint(22) // EINVAL on x86_64 and aarch64 Linux
	filtered = slices.Insert(filtered, 0,
		specs.LinuxSyscall{
			Names:    []string{"io_uring_enter", "io_uring_register", "io_uring_setup"},
			Action:   specs.ActErrno,
			ErrnoRet: &nosys,
		},
		specs.LinuxSyscall{
			Names:  []string{"arch_prctl"},
			Action: specs.ActAllow,
			Args: []specs.LinuxSeccompArg{
				{
					Index: 0,
					Value: ArchPrctlReqXcompPerm,
					Op:    specs.OpNotEqual,
				},
			},
		},
		specs.LinuxSyscall{
			Names:    []string{"arch_prctl"},
			Action:   specs.ActErrno,
			ErrnoRet: &einval,
			Args: []specs.LinuxSeccompArg{
				{
					Index: 0,
					Value: ArchPrctlReqXcompPerm,
					Op:    specs.OpEqualTo,
				},
			},
		},
	)
	prof.Syscalls = filtered

	return json.MarshalIndent(prof, "", "  ")
}
