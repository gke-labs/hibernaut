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

package workload

import (
	"fmt"
	"slices"
	"strings"
	"time"
)

const (
	// EventReasonWorkloadKeyCollision is emitted when multiple active Pods map to the same
	// Hibernaut migration identity without distinct replica discriminators.
	EventReasonWorkloadKeyCollision = "WorkloadKeyCollision"

	// EventReasonRDMAUnsupported is emitted when a Pod requests RDMA devices/networks or
	// holds open InfiniBand uverbs descriptors that cannot be safely checkpointed by CRIU.
	EventReasonRDMAUnsupported = "RDMAUnsupported"

	// EventReasonRayUnsupported is emitted when a Pod belongs to a KubeRay RayCluster or RayJob.
	EventReasonRayUnsupported = "RayUnsupported"

	// EventReasonCPUOnlyUnsupported is emitted when a 0-GPU/0-TPU Pod has no eligible CPU
	// checkpointing nodes or CPU-only auto-created ComputeClass configured.
	EventReasonCPUOnlyUnsupported = "CPUOnlyUnsupported"

	// EventReasonTPUUnsupported is emitted when a Pod requests google.com/tpu resources.
	EventReasonTPUUnsupported = "TPUUnsupported"

	// EventReasonRuntimeClassUnsupported is emitted when a Pod requests a spec.runtimeClassName
	// outside the allowed list or runs under a containerd runtime other than io.containerd.runc.v2.
	EventReasonRuntimeClassUnsupported = "RuntimeClassUnsupported"

	// EventReasonLegacySnapshotSecurityFingerprint is emitted once when accepting a legacy
	// checkpoint manifest that predates securityFingerprint recording.
	EventReasonLegacySnapshotSecurityFingerprint = "LegacySnapshotSecurityFingerprint"

	// EventReasonSecurityFingerprintMismatch is emitted when a warm-restore destination Pod's
	// security context fingerprint differs from the HMAC-verified checkpoint manifest.
	EventReasonSecurityFingerprintMismatch = "SecurityFingerprintMismatch"

	// EventReasonSecurityContextDrift is emitted as a warning when advisory security profiles
	// (seccomp, AppArmor, or SELinux) differ between capture and restore.
	EventReasonSecurityContextDrift = "SecurityContextDrift"

	// EventReasonDNSResolverChanged is emitted as a warning when the target container's
	// /etc/resolv.conf nameserver list differs from the list recorded at capture time.
	EventReasonDNSResolverChanged = "DNSResolverChanged"

	// EventReasonWritableFUSEMount is emitted (at most once per Hibernaut per 24h) as a
	// warning when a container process holds an open writable descriptor on an rw FUSE mount.
	EventReasonWritableFUSEMount = "WritableFUSEMount"

	// EnvAllowedRuntimeClasses is the optional comma-separated env var listing additional
	// spec.runtimeClassName values permitted beyond unset and "runc".
	EnvAllowedRuntimeClasses = "HIBERNAUT_ALLOWED_RUNTIME_CLASSES"

	// EventReasonSnapshotQuotaExhausted is emitted when GCS rejects snapshot writes due to
	// storage-class byte quota exhaustion.
	EventReasonSnapshotQuotaExhausted = "SnapshotQuotaExhausted"

	// EventReasonSnapshotBucketIgnored is emitted when a user-supplied snapshot-bucket
	// annotation on first-launch Pod admission is stripped so owned-bucket GC remains sound.
	EventReasonSnapshotBucketIgnored = "SnapshotBucketIgnored"

	// EventReasonSnapshotBucketNotWritable is emitted when a user-supplied snapshot-bucket
	// annotation on first-launch Pod admission names a bucket outside the controller's
	// configured writable set W and is stripped.
	EventReasonSnapshotBucketNotWritable = "SnapshotBucketNotWritable"

	// FailureReasonHostGPURestoreFault marks a restore failure caused by a host-level GPU/CUDA
	// runtime fault on an uncordoned node (for example CUDA_ERROR_NOT_SUPPORTED or Xid 79).
	FailureReasonHostGPURestoreFault = "HostGPURestoreFault"

	// FailureReasonRepeatSameNodeRestoreFailure marks a node that failed restore repeatedly for
	// the same migration and was promoted to TTL-bounded hard avoidance.
	FailureReasonRepeatSameNodeRestoreFailure = "RepeatSameNodeRestoreFailure"

	// FailureReasonAgentShutdownRestoreInterrupted marks a pre-CRIU restore that was interrupted
	// by a healthy agent SIGTERM/SIGINT rollout and kept its Pod in place for the successor agent.
	FailureReasonAgentShutdownRestoreInterrupted = "AgentShutdownRestoreInterrupted"

	// ColdRestartCauseClusterWideABISkew records that a ColdRestart was triggered because all
	// matching Ready nodes had an incompatible kernel or GPU driver ABI for the snapshot.
	ColdRestartCauseClusterWideABISkew = "ClusterWideABISkew"

	// FlexStartPlannedHandoffReason identifies a proactive Flex-Start planned node recycling
	// capture that cordons the source node without marking it as preempting.
	FlexStartPlannedHandoffReason = "FlexStartPlannedHandoff"

	// PlannedFlexStartHandoffSnapshottingPrefix is the leading status.message prefix written
	// by hibernaut-agent when starting a FlexStartPlannedHandoff capture.
	PlannedFlexStartHandoffSnapshottingPrefix = "Eviction/preemption detected (" + FlexStartPlannedHandoffReason + ");"

	// DefaultHostFaultNodeAvoidTTL bounds how long a node promoted via hostFaultRestoreNodes
	// stays in hard requiredAvoidNodes before becoming eligible again.
	DefaultHostFaultNodeAvoidTTL = 15 * time.Minute
	MinHostFaultNodeAvoidTTL     = 1 * time.Minute
	MaxHostFaultNodeAvoidTTL     = 2 * time.Hour
	MaxHostFaultRestoreNodes     = 16
)

// FormatCaptureDetectedMessage formats the capture-start status.message shared between
// hibernaut-agent and hibernaut-controller's FlexStartPlannedHandoff prefix check.
func FormatCaptureDetectedMessage(reasonLabel, stateLabel, contentUID string) string {
	return fmt.Sprintf("Eviction/preemption detected (%s); snapshotting %s to %s", reasonLabel, stateLabel, contentUID)
}

// HostFaultRestoreNode represents one TTL-bounded hard-avoid entry stored in
// Hibernaut.status.hostFaultRestoreNodes.
type HostFaultRestoreNode struct {
	Node      string
	Reason    string
	ExpiresAt string
}

// ClampHostFaultNodeAvoidTTL bounds a configured host-fault node avoid TTL to safe limits.
func ClampHostFaultNodeAvoidTTL(d time.Duration) time.Duration {
	if d <= 0 {
		return DefaultHostFaultNodeAvoidTTL
	}
	if d < MinHostFaultNodeAvoidTTL {
		return MinHostFaultNodeAvoidTTL
	}
	if d > MaxHostFaultNodeAvoidTTL {
		return MaxHostFaultNodeAvoidTTL
	}
	return d
}

// IsHostGPURestoreFaultError reports whether err indicates a fatal host-GPU or CUDA runtime fault
// on the destination node rather than a corrupted snapshot or user workload bug.
func IsHostGPURestoreFaultError(err error) bool {
	if err == nil {
		return false
	}
	return IsHostGPURestoreFaultMessage(err.Error())
}

// IsHostGPURestoreFaultMessage reports whether msg contains a known host-GPU or CUDA node fault
// signature (such as Xid 79, GPU fallen off the bus, lost NVML GPU, ECC uncorrectable, or
// CUDA_ERROR_NOT_SUPPORTED / CUDA_ERROR_NO_DEVICE without unsupported-driver markers).
func IsHostGPURestoreFaultMessage(msg string) bool {
	lower := strings.ToLower(strings.TrimSpace(msg))
	if lower == "" {
		return false
	}
	for _, needle := range []string{
		"xid 79",
		"xid: 79",
		"xid=79",
		"xid-79",
		"gpu has fallen off the bus",
		"nvml_error_gpu_is_lost",
		"cuda_error_ecc_uncorrectable",
	} {
		if strings.Contains(lower, needle) {
			return true
		}
	}
	if strings.Contains(lower, "cuda_error_not_supported") || strings.Contains(lower, "cuda_error_no_device") {
		for _, unsupportedDriverMarker := range []string{
			"does not support cuda checkpointing",
			"cucheckpointprocess",
			"symbol lookup error",
		} {
			if strings.Contains(lower, unsupportedDriverMarker) {
				return false
			}
		}
		return true
	}
	return false
}

// ParseHostFaultRestoreNodes parses Hibernaut.status.hostFaultRestoreNodes from an unstructured slice.
func ParseHostFaultRestoreNodes(raw []interface{}) []HostFaultRestoreNode {
	if len(raw) == 0 {
		return nil
	}
	out := make([]HostFaultRestoreNode, 0, len(raw))
	for _, item := range raw {
		m, ok := item.(map[string]interface{})
		if !ok {
			continue
		}
		node, _ := m["node"].(string)
		reason, _ := m["reason"].(string)
		expiresAt, _ := m["expiresAt"].(string)
		node = strings.TrimSpace(node)
		if node == "" {
			continue
		}
		out = append(out, HostFaultRestoreNode{
			Node:      node,
			Reason:    strings.TrimSpace(reason),
			ExpiresAt: strings.TrimSpace(expiresAt),
		})
	}
	return out
}

// ActiveHostFaultRestoreNodeNames returns deduplicated node names from status.hostFaultRestoreNodes
// whose RFC3339 expiresAt timestamp is strictly after now.
func ActiveHostFaultRestoreNodeNames(raw []interface{}, now time.Time) []string {
	entries := ParseHostFaultRestoreNodes(raw)
	if len(entries) == 0 {
		return nil
	}
	var out []string
	for _, ent := range entries {
		if ent.Node == "" || ent.ExpiresAt == "" {
			continue
		}
		exp, err := time.Parse(time.RFC3339, ent.ExpiresAt)
		if err != nil || !now.Before(exp) {
			continue
		}
		if !slices.Contains(out, ent.Node) {
			out = append(out, ent.Node)
		}
	}
	return out
}

// UpsertHostFaultRestoreNode prunes expired entries from existing, upserts node with a bounded
// expiresAt timestamp, and returns an unstructured-ready []interface{} slice capped at capLimit.
func UpsertHostFaultRestoreNode(
	existing []HostFaultRestoreNode,
	node, reason string,
	now time.Time,
	ttl time.Duration,
	capLimit int,
) []interface{} {
	node = strings.TrimSpace(node)
	reason = strings.TrimSpace(reason)
	ttl = ClampHostFaultNodeAvoidTTL(ttl)
	if capLimit <= 0 {
		capLimit = MaxHostFaultRestoreNodes
	}
	active := make([]HostFaultRestoreNode, 0, len(existing)+1)
	for _, ent := range existing {
		entNode := strings.TrimSpace(ent.Node)
		if entNode == "" || entNode == node {
			continue
		}
		if ent.ExpiresAt == "" {
			continue
		}
		exp, err := time.Parse(time.RFC3339, ent.ExpiresAt)
		if err != nil || !now.Before(exp) {
			continue
		}
		active = append(active, HostFaultRestoreNode{
			Node:      entNode,
			Reason:    strings.TrimSpace(ent.Reason),
			ExpiresAt: exp.UTC().Format(time.RFC3339),
		})
	}
	if node != "" {
		active = append(active, HostFaultRestoreNode{
			Node:      node,
			Reason:    reason,
			ExpiresAt: now.Add(ttl).UTC().Format(time.RFC3339),
		})
	}
	if len(active) > capLimit {
		active = active[len(active)-capLimit:]
	}
	out := make([]interface{}, len(active))
	for i, ent := range active {
		out[i] = map[string]interface{}{
			"node":      ent.Node,
			"reason":    ent.Reason,
			"expiresAt": ent.ExpiresAt,
		}
	}
	return out
}

// RepeatedNodeNames returns deduplicated node names that appear at least twice in nodes.
func RepeatedNodeNames(nodes []string) []string {
	if len(nodes) < 2 {
		return nil
	}
	counts := make(map[string]int, len(nodes))
	var out []string
	for _, raw := range nodes {
		n := strings.TrimSpace(raw)
		if n == "" {
			continue
		}
		counts[n]++
		if counts[n] == 2 {
			out = append(out, n)
		}
	}
	return out
}
