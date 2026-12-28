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

package gang

import (
	"fmt"
	"hash/fnv"
	"math"
	"strings"
	"time"

	"k8s.io/apimachinery/pkg/types"
)

const (
	// User-supplied multi-node opt-in annotations (accepted only when multi-node is enabled).
	AnnMultiNode                 = "hibernaut.gke.io/multi-node"
	AnnGangMode                  = "hibernaut.gke.io/gang-mode"
	AnnGangHoldTimeout           = "hibernaut.gke.io/gang-hold-timeout"
	AnnGangRestoreBarrierTimeout = "hibernaut.gke.io/gang-restore-barrier-timeout"

	// Controller-owned gang annotations stamped at admission or updated via directive fan-out.
	AnnGangID         = "hibernaut.gke.io/gang-id"
	AnnGangIndex      = "hibernaut.gke.io/gang-index"
	AnnGangSize       = "hibernaut.gke.io/gang-size"
	AnnGangVIP        = "hibernaut.gke.io/gang-vip"
	AnnGangGen        = "hibernaut.gke.io/gang-gen"
	AnnGangDirective  = "hibernaut.gke.io/gang-directive"
	AnnGangSlot       = "hibernaut.gke.io/gang-slot"
	LabelGangSlot     = "hibernaut.gke.io/gang-slot"
	AnnGangGhostLimit = "hibernaut.gke.io/gang-ghost-limit"
	AnnGangRayOrig    = "hibernaut.gke.io/gang-ray-orig"

	// AnnIndependentTasks is kept aligned with the controller's single-node array annotation.
	AnnIndependentTasks = "hibernaut.gke.io/independent-tasks"

	// SchedulingGateRestore gates replacement Pods of standalone gangs while suspended by escalation.
	SchedulingGateRestore = "hibernaut.gke.io/gang-restore"

	// Reserved volume, mount, command file, init container, and gate shared library paths.
	VolumeName        = "hibernaut-gang"
	MountPath         = "/hibernaut-gang"
	CmdFileName       = "cmd"
	CmdFilePath       = MountPath + "/" + CmdFileName
	InitContainerName = "hibernaut-gang-init"
	GateLibName       = "libhibernaut_nccl_gate.so"
	GateLibPath       = "/tmp/snapshot-cuda/" + GateLibName

	// Environment variables wired by Helm when multiNode.enabled is true.
	EnvMultiNodeEnabled               = "HIBERNAUT_MULTI_NODE_ENABLED"
	EnvMultiNodeRayEnabled            = "HIBERNAUT_MULTI_NODE_RAY_ENABLED"
	EnvMultiNodeVIPCIDR               = "HIBERNAUT_MULTI_NODE_VIP_CIDR"
	EnvMultiNodeConntrackPrimer       = "HIBERNAUT_MULTI_NODE_CONNTRACK_PRIMER"
	EnvMultiNodeRestoreMSSFix         = "HIBERNAUT_MULTI_NODE_RESTORE_MSS_FIX"
	EnvMultiNodeRestoreBarrierTimeout = "HIBERNAUT_MULTI_NODE_RESTORE_BARRIER_TIMEOUT"

	// Defaults and safety bounds.
	DefaultVIPCIDR                       = "198.18.0.0/24"
	DefaultClusterDomain                 = "cluster.local"
	MaxGangSize                          = 254
	LargeGangDetailThreshold             = 64
	MaxLargeGangDetailBytes              = 128
	ShardAdmitSoftLimitBytes             = 700 * 1024
	ShardStripDetailLimitBytes           = 896 * 1024
	ShardHardGrowthLimitBytes            = 980 * 1024
	MaxPodMetadataBytes                  = 240 * 1024
	MaxK8sAnnotationsBytes               = 256 * 1024
	DefaultHoldTimeout                   = 240 * time.Second
	MinHoldTimeout                       = 10 * time.Second
	MaxHoldTimeout                       = 30 * time.Minute
	SpotCutBudget                        = 107 * time.Second
	CutGraceMargin                       = 8 * time.Second
	MinCutBudget                         = 5 * time.Second
	DefaultAlignTimeout                  = 15 * time.Second
	MinAlignTimeout                      = 5 * time.Second
	MaxAlignTimeout                      = 60 * time.Second
	AlignSafetyMargin                    = 15 * time.Second
	DefaultGPUSaveEstimate               = 60 * time.Second
	DefaultCPUSaveEstimate               = 30 * time.Second
	DefaultCutTimeout                    = time.Duration(MinGracePeriodSec+60) * time.Second
	DefaultFormingTimeout                = 10 * time.Minute
	DefaultAssemblyTimeout               = 30 * time.Minute
	DefaultAssemblyWarnAfter             = 10 * time.Minute
	DefaultRestoreBarrierTimeout         = 15 * time.Minute
	MinRestoreBarrierTimeout             = 10 * time.Second
	MaxRestoreBarrierTimeout             = 2 * time.Hour
	DefaultOrderedRestoreEscapeTimeout   = 60 * time.Second
	DefaultResumeTimeout                 = 30 * time.Second
	MaxResumeRetries                     = 3
	DefaultAbortGrace                    = 2 * time.Second
	MinGracePeriodSec                    = int64(300)
	WarnCounterSpread                    = uint64(256)
	MaxCounterSpread                     = uint64(1 << 20)
	MaxDetailBytes                       = 512
	MaxStalePeerIPs                      = 512
	MaxCutsPerHour                       = 6
	RateLimitWindow                      = time.Hour
	ClaimLeaseTTL                        = 30 * time.Minute
	ClaimRenewInterval                   = 10 * time.Minute
	PendingManifestTTL                   = 10 * time.Minute
	UnclaimedManifestTTL                 = 24 * time.Hour
	DefaultSuspendedRetention            = 24 * time.Hour
	RaySlotReservationTTL                = 30 * time.Second
	DeferredResumeSkewWarnThreshold      = 10 * time.Second
	DefaultNCCLUninterceptedBusyDuration = 120 * time.Second
	DirectiveVersion                     = 1

	// PrimerMark marks reactive raw SYN packets so the Pod netns output raw chain bypasses NAT/drops.
	PrimerMark uint32 = 0x48474e31

	// Sharded ConfigMap store layout in the controller release namespace.
	NumStateShards   = 8
	StateShardPrefix = "hibernaut-gang-state-"

	// Conntrack primer modes.
	PrimerAuto = "auto"
	PrimerOff  = "off"

	// Restore MSS fix modes.
	MSSFixCRIU  = "criu"
	MSSFixRoute = "route"
	MSSFixBoth  = "both"

	// Gang preemption modes.
	ModeAuto         = "auto"
	ModeSurvivorHold = "survivor-hold"
	ModeFullGang     = "full-gang"

	// Gate command modes encoded in Directive.Gate.
	GateOpen   = "open"
	GateHold   = "hold"
	GateTarget = "target"

	// ErrMsgClaimFenced is the canonical HTTP 409 error string returned when a
	// gang RPC is rejected because the local cross-cluster claim is fenced.
	ErrMsgClaimFenced = "gang claim is fenced"

	// Event reasons emitted by gang admission, control plane, and agent.
	ReasonOptInDeclined         = "GangOptInDeclined"
	ReasonConfigConflict        = "GangConfigConflict"
	ReasonDirectPeerConnect     = "GangDirectPeerConnect"
	ReasonMidstreamBlocked      = "GangMidstreamBlocked"
	ReasonLowRestoredMSS        = "GangLowRestoredMSS"
	ReasonDegraded              = "GangDegraded"
	ReasonHydrationSkipped      = "GangHydrationSkipped"
	ReasonFormingStalled        = "GangFormingStalled"
	ReasonRaySlotNameSquatted   = "GangRaySlotNameSquatted"
	ReasonResumeSkewHigh        = "GangResumeSkewHigh"
	ReasonRayGhostLimitCapped   = "GangRayGhostLimitCapped"
	ReasonStateCapacityExceeded = "GangStateCapacityExceeded"
	ReasonAssemblyStalled       = "GangAssemblyStalled"
	ReasonAssemblyTimedOut      = "GangAssemblyTimedOut"
	ReasonOpeningFenceExpired   = "GangOpeningFenceExpired"
	ReasonNCCLNotIntercepted    = "GangNCCLNotIntercepted"
	ReasonNCCLIntercepted       = "GangNCCLIntercepted"
	ReasonNCCLUnalignable       = "GangNCCLUnalignable"
	ReasonGhostFileTooLarge     = "GhostFileTooLarge"

	// Gate status flag bits shared with libhibernaut_nccl_gate.c and pkg/gang/gate.
	GateFlagNCCLSeen          uint32 = 1 << 0
	GateFlagConcurrentLaunch  uint32 = 1 << 1
	GateFlagSyncUnavailable   uint32 = 1 << 2
	GateFlagSyncTimeout       uint32 = 1 << 3
	GateFlagCmdUnmapped       uint32 = 1 << 4
	GateFlagDefaultStreamUsed uint32 = 1 << 5
	// GateFlagSilentGPUVerified is set strictly by the agent (never read from the C gate struct)
	// after verifying every CUDA process in the container maps the trusted gate library cleanly.
	GateFlagSilentGPUVerified uint32 = 1 << 6
	// GateFlagMultiProvider is set by the C gate when a process resolves NCCL
	// symbols from multiple providers or cannot retain an explicit provider.
	GateFlagMultiProvider uint32 = 1 << 7
	GateFlagsUnalignable         = GateFlagConcurrentLaunch | GateFlagMultiProvider
)

// Phase represents the lifecycle phase of a coordinated gang record.
type Phase string

const (
	PhaseForming    Phase = "Forming"
	PhaseRunning    Phase = "Running"
	PhaseQuiescing  Phase = "Quiescing"
	PhaseCutting    Phase = "Cutting"
	PhaseHoldM1     Phase = "HoldM1"
	PhaseEscalating Phase = "Escalating"
	PhaseSuspended  Phase = "Suspended"
	PhaseResuming   Phase = "Resuming"
	PhaseAborting   Phase = "Aborting"
)

// MemberState tracks monotonic progress of one gang member within a cut generation.
type MemberState string

const (
	MemberPending   MemberState = "pending"
	MemberReady     MemberState = "ready"
	MemberHeld      MemberState = "held"
	MemberAligned   MemberState = "aligned"
	MemberPlugged   MemberState = "plugged"
	MemberCommitted MemberState = "committed"
	MemberStaged    MemberState = "staged"
	MemberRestored  MemberState = "restored"
	MemberMapped    MemberState = "mapped"
	MemberOpen      MemberState = "open"
	MemberFailed    MemberState = "failed"
)

// Counters summarizes aggregated NCCL gate status across all ranks inside one member Pod.
type Counters struct {
	Ranks  int    `json:"ranks"`
	Min    uint64 `json:"min"`
	Max    uint64 `json:"max"`
	Synced int    `json:"synced"`
	Silent int    `json:"silent"`
	Flags  uint32 `json:"flags"`
}

// PeerEntry describes the current Pod IP mapping and plug state for one peer index.
type PeerEntry struct {
	IP   string   `json:"ip"`
	IPv6 []string `json:"ipv6,omitempty"`
	Plug bool     `json:"plug"`
}

// Directive is the controller-authored per-member instruction stored in AnnGangDirective
// and embedded in every gang RPC response.
type Directive struct {
	V                        int                  `json:"v"`
	Gang                     string               `json:"gang"`
	WKey                     string               `json:"wkey,omitempty"`
	Gen                      uint64               `json:"gen"`
	Rev                      uint64               `json:"rev"`
	Phase                    Phase                `json:"phase"`
	Index                    int                  `json:"index"`
	Size                     int                  `json:"size"`
	VIP                      string               `json:"vip"`
	CIDR                     string               `json:"cidr"`
	Gate                     string               `json:"gate"`
	Target                   uint64               `json:"target"`
	Capture                  bool                 `json:"capture"`
	RestoreGo                bool                 `json:"restoreGo,omitempty"`
	ClaimFenced              bool                 `json:"claimFenced,omitempty"`
	ClaimEpoch               uint64               `json:"claimEpoch,omitempty"`
	HoldTimeoutSec           int64                `json:"holdTimeoutSec,omitempty"`
	RestoreBarrierTimeoutSec int64                `json:"restoreBarrierTimeoutSec,omitempty"`
	Peers                    map[string]PeerEntry `json:"peers"`
	Stale                    []string             `json:"stale,omitempty"`
	DeadlineUnix             int64                `json:"deadlineUnix,omitempty"`
	Reason                   string               `json:"reason,omitempty"`
	AllowSilentGPU           bool                 `json:"allowSilentGPU,omitempty"`
	DeferredResume           bool                 `json:"deferredResume,omitempty"`
	OpenDispatchedAtUnixMs   int64                `json:"openDispatchedAtUnixMs,omitempty"`
}

// ActionRef identifies the gang, member index, cut generation, and optional directive revision in an RPC.
type ActionRef struct {
	ID    string `json:"id"`
	Index int    `json:"index"`
	Gen   uint64 `json:"gen"`
	Rev   uint64 `json:"rev,omitempty"`
}

// CutRequest is the typed payload for the gang-cut-request agent action.
type CutRequest struct {
	Action         string    `json:"action"`
	NodeName       string    `json:"nodeName"`
	PodNamespace   string    `json:"podNamespace"`
	PodName        string    `json:"podName"`
	ExpectedPodUID string    `json:"expectedPodUID"`
	Gang           ActionRef `json:"gang"`
	Reason         string    `json:"reason"`
	DeadlineUnix   int64     `json:"deadlineUnix,omitempty"`
	SaveEstSec     int64     `json:"saveEstSec,omitempty"`
}

// ReportRequest is the typed payload for the gang-report agent action.
// Addresses are intentionally absent and always read from kube-apiserver Pod.Status.PodIPs/PodIP.
type ReportRequest struct {
	Action             string      `json:"action"`
	NodeName           string      `json:"nodeName"`
	PodNamespace       string      `json:"podNamespace"`
	PodName            string      `json:"podName"`
	ExpectedPodUID     string      `json:"expectedPodUID"`
	Gang               ActionRef   `json:"gang"`
	ClaimEpoch         uint64      `json:"claimEpoch,omitempty"`
	State              MemberState `json:"state"`
	SnapshotID         string      `json:"snapshotId,omitempty"`
	Detail             string      `json:"detail,omitempty"`
	SnapshotStillValid bool        `json:"snapshotStillValid,omitempty"`
	WaitTimeout        bool        `json:"waitTimeout,omitempty"`
	MidstreamBlocked   bool        `json:"midstreamBlocked,omitempty"`
	NCCLUnprotected    *bool       `json:"ncclUnprotected,omitempty"`
	NCCLUnalignable    bool        `json:"ncclUnalignable,omitempty"`
	Counters           Counters    `json:"counters"`
}

// RPCResponse is returned for gang-cut-request and gang-report actions.
type RPCResponse struct {
	OK           bool       `json:"ok"`
	Error        string     `json:"error,omitempty"`
	RetryAfterMs int        `json:"retryAfterMs,omitempty"`
	Directive    *Directive `json:"directive,omitempty"`
}

// MemberRecord persists state for a single gang member index inside a ConfigMap shard.
type MemberRecord struct {
	Index           int         `json:"index"`
	PodUID          string      `json:"podUID,omitempty"`
	PodName         string      `json:"podName,omitempty"`
	Namespace       string      `json:"namespace,omitempty"`
	NodeName        string      `json:"nodeName,omitempty"`
	PodIP           string      `json:"podIP,omitempty"`
	PodIPv6         []string    `json:"podIPv6,omitempty"`
	HibernautName   string      `json:"hibernautName,omitempty"`
	LogicalKey      string      `json:"logicalKey,omitempty"`
	HasGPU          bool        `json:"hasGPU,omitempty"`
	GPUCount        int64       `json:"gpuCount,omitempty"`
	NCCLUnprotected bool        `json:"ncclUnprotected,omitempty"`
	NCCLUnalignable bool        `json:"ncclUnalignable,omitempty"`
	Stage           int         `json:"stage,omitempty"`
	Victim          bool        `json:"victim,omitempty"`
	State           MemberState `json:"state"`
	SnapshotID      string      `json:"snapshotId,omitempty"`
	PriorSnapshotID string      `json:"priorSnapshotId,omitempty"`
	SnapshotBucket  string      `json:"snapshotBucket,omitempty"`
	SnapshotGen     uint64      `json:"snapshotGen,omitempty"`
	Ranks           int         `json:"ranks,omitempty"`
	HeldMin         uint64      `json:"heldMin,omitempty"`
	HeldMax         uint64      `json:"heldMax,omitempty"`
	GateFlags       uint32      `json:"gateFlags,omitempty"`
	MappedRev       uint64      `json:"mappedRev,omitempty"`
	OpenRev         uint64      `json:"openRev,omitempty"`
	SlotGroup       string      `json:"slotGroup,omitempty"`
	ReservedPodName string      `json:"reservedPodName,omitempty"`
	ReservedGen     uint64      `json:"reservedGen,omitempty"`
	ReservedAtUnix  int64       `json:"reservedAtUnix,omitempty"`
	StagedAtUnix    int64       `json:"stagedAtUnix,omitempty"`
	DirectiveRev    uint64      `json:"directiveRev,omitempty"`
	DirectiveHash   string      `json:"directiveHash,omitempty"`
	Detail          string      `json:"detail,omitempty"`
}

// RecordSchemaVersion is the current serialized schema version for gang.Record.
const RecordSchemaVersion = 1

// Record is the authoritative CAS-stored state of one gang keyed by its cluster-local root UID.
type Record struct {
	SchemaVersion            int                   `json:"schemaVersion"`
	ID                       string                `json:"id"`
	RootUID                  string                `json:"rootUID,omitempty"`
	ChildRootName            string                `json:"childRootName,omitempty"`
	ChildRootUID             string                `json:"childRootUID,omitempty"`
	PreviousChildRootName    string                `json:"previousChildRootName,omitempty"`
	PreviousChildRootUID     string                `json:"previousChildRootUID,omitempty"`
	GroupIndex               *int                  `json:"groupIndex,omitempty"`
	WKey                     string                `json:"wkey"`
	ExplicitWKey             bool                  `json:"explicitWKey,omitempty"`
	Namespace                string                `json:"namespace"`
	RootKind                 string                `json:"rootKind"`
	RootName                 string                `json:"rootName"`
	Size                     int                   `json:"size"`
	VIPCIDR                  string                `json:"vipCIDR"`
	SpecFingerprint          string                `json:"specFingerprint,omitempty"`
	Mode                     string                `json:"mode"`
	ModeExplicit             bool                  `json:"modeExplicit,omitempty"`
	CutMode                  string                `json:"cutMode,omitempty"`
	HoldTimeoutSec           int64                 `json:"holdTimeoutSec"`
	HoldTimeoutExplicit      bool                  `json:"holdTimeoutExplicit,omitempty"`
	CutHoldTimeoutSec        int64                 `json:"cutHoldTimeoutSec,omitempty"`
	BindTimeoutSec           int64                 `json:"bindTimeoutSec,omitempty"`
	RestoreBarrierTimeoutSec int64                 `json:"restoreBarrierTimeoutSec,omitempty"`
	CutTimeoutSec            int64                 `json:"cutTimeoutSec,omitempty"`
	FallbackPolicy           string                `json:"fallbackPolicy,omitempty"`
	SurvivorHold             bool                  `json:"survivorHold"`
	AllowSilentGPU           bool                  `json:"allowSilentGPU,omitempty"`
	DeferredResume           bool                  `json:"deferredResume,omitempty"`
	HeadServiceName          string                `json:"headServiceName,omitempty"`
	PreviousHeadServiceNames []string              `json:"previousHeadServiceNames,omitempty"`
	CrossCluster             bool                  `json:"crossCluster,omitempty"`
	Gen                      uint64                `json:"gen"`
	Rev                      uint64                `json:"rev"`
	Phase                    Phase                 `json:"phase"`
	Target                   uint64                `json:"target,omitempty"`
	TargetSet                bool                  `json:"targetSet,omitempty"`
	ResumeMapRev             uint64                `json:"resumeMapRev,omitempty"`
	ResumeOpenRev            uint64                `json:"resumeOpenRev,omitempty"`
	OpenDispatchedAtUnixMs   int64                 `json:"openDispatchedAtUnixMs,omitempty"`
	RestoreGo                bool                  `json:"restoreGo,omitempty"`
	ResumeRetries            int                   `json:"resumeRetries,omitempty"`
	FormingDeadlineUnix      int64                 `json:"formingDeadlineUnix,omitempty"`
	FormingWarned            bool                  `json:"formingWarned,omitempty"`
	CutStartedAtUnix         int64                 `json:"cutStartedAtUnix,omitempty"`
	AlignDeadlineUnix        int64                 `json:"alignDeadlineUnix,omitempty"`
	CutDeadlineUnix          int64                 `json:"cutDeadlineUnix,omitempty"`
	HoldDeadlineUnix         int64                 `json:"holdDeadlineUnix,omitempty"`
	BindDeadlineUnix         int64                 `json:"bindDeadlineUnix,omitempty"`
	AssemblyStartedAtUnix    int64                 `json:"assemblyStartedAtUnix,omitempty"`
	AssemblyDeadlineUnix     int64                 `json:"assemblyDeadlineUnix,omitempty"`
	AssemblyWarned           bool                  `json:"assemblyWarned,omitempty"`
	AssemblyTimedOut         bool                  `json:"assemblyTimedOut,omitempty"`
	SuspendedDeadlineUnix    int64                 `json:"suspendedDeadlineUnix,omitempty"`
	ResumeDeadlineUnix       int64                 `json:"resumeDeadlineUnix,omitempty"`
	AbortDeadlineUnix        int64                 `json:"abortDeadlineUnix,omitempty"`
	EscalationSuspended      bool                  `json:"escalationSuspended,omitempty"`
	EvictedGen               uint64                `json:"evictedGen,omitempty"`
	EvictedAtUnix            int64                 `json:"evictedAtUnix,omitempty"`
	PreemptedIndexes         []int                 `json:"preemptedIndexes,omitempty"`
	StaleIPs                 []string              `json:"staleIPs,omitempty"`
	Members                  map[int]*MemberRecord `json:"members"`
	CutStartsUnix            []int64               `json:"cutStartsUnix,omitempty"`
	DegradedUntilUnix        int64                 `json:"degradedUntilUnix,omitempty"`
	NCCLUnprotected          bool                  `json:"ncclUnprotected,omitempty"`
	ManifestWritten          bool                  `json:"manifestWritten,omitempty"`
	ManifestGen              uint64                `json:"manifestGen,omitempty"`
	ManifestSelectionDigest  string                `json:"manifestSelectionDigest,omitempty"`
	ManifestDirty            bool                  `json:"manifestDirty,omitempty"`
	ManifestTombstone        bool                  `json:"manifestTombstone,omitempty"`
	ClaimClusterID           string                `json:"claimClusterID,omitempty"`
	ClaimRootUID             string                `json:"claimRootUID,omitempty"`
	ClaimEpoch               uint64                `json:"claimEpoch,omitempty"`
	ClaimGen                 uint64                `json:"claimGen,omitempty"`
	ClaimOpenedGen           uint64                `json:"claimOpenedGen,omitempty"`
	ClaimExpiresUnix         int64                 `json:"claimExpiresUnix,omitempty"`
	ClaimSelectionDigest     string                `json:"claimSelectionDigest,omitempty"`
	ClaimOpening             bool                  `json:"claimOpening,omitempty"`
	ClaimFenced              bool                  `json:"claimFenced,omitempty"`
	ClaimReleasePending      bool                  `json:"claimReleasePending,omitempty"`
	OpenFencePending         bool                  `json:"openFencePending,omitempty"`
	LastAbortedGen           uint64                `json:"lastAbortedGen,omitempty"`
	LastReason               string                `json:"lastReason,omitempty"`
	UpdatedAtUnix            int64                 `json:"updatedAtUnix"`
}

// IsNCCLUnprotected reports whether any gang member is currently marked
// unprotected because no NCCL calls were intercepted after sustained busy GPU work.
func (r *Record) IsNCCLUnprotected() bool {
	if r == nil {
		return false
	}
	if r.NCCLUnprotected {
		return true
	}
	for _, m := range r.Members {
		if m != nil && m.NCCLUnprotected {
			return true
		}
	}
	return false
}

// IsNCCLUnalignable reports whether any currently unprotected gang member
// reported unalignable NCCL gate state (such as concurrent launching threads
// or multiple NCCL providers).
func (r *Record) IsNCCLUnalignable() bool {
	if r == nil {
		return false
	}
	for _, m := range r.Members {
		if m != nil && m.NCCLUnprotected && m.NCCLUnalignable {
			return true
		}
	}
	return false
}

// ParseMode validates and normalizes hibernaut.gke.io/gang-mode.
func ParseMode(raw string) (string, error) {
	v := strings.ToLower(strings.TrimSpace(raw))
	switch v {
	case "", ModeAuto:
		return ModeAuto, nil
	case ModeSurvivorHold, ModeFullGang:
		return v, nil
	default:
		return "", fmt.Errorf("invalid %s %q: want auto, survivor-hold, or full-gang", AnnGangMode, raw)
	}
}

// ParseHoldTimeout validates hibernaut.gke.io/gang-hold-timeout in [10s, 30m].
func ParseHoldTimeout(raw string) (time.Duration, error) {
	v := strings.TrimSpace(raw)
	if v == "" {
		return DefaultHoldTimeout, nil
	}
	d, err := time.ParseDuration(v)
	if err != nil {
		return 0, fmt.Errorf("invalid %s %q: %w", AnnGangHoldTimeout, raw, err)
	}
	if d < MinHoldTimeout || d > MaxHoldTimeout {
		return 0, fmt.Errorf("invalid %s %q: must be between %s and %s", AnnGangHoldTimeout, raw, MinHoldTimeout, MaxHoldTimeout)
	}
	return d, nil
}

// ParseRestoreBarrierTimeout validates hibernaut.gke.io/gang-restore-barrier-timeout in [10s, 2h].
func ParseRestoreBarrierTimeout(raw string) (time.Duration, error) {
	return ParseRestoreBarrierTimeoutWithDefault(raw, DefaultRestoreBarrierTimeout)
}

// ParseRestoreBarrierTimeoutWithDefault validates hibernaut.gke.io/gang-restore-barrier-timeout
// in [10s, 2h], returning def (or DefaultRestoreBarrierTimeout when def <= 0) when raw is blank.
func ParseRestoreBarrierTimeoutWithDefault(raw string, def time.Duration) (time.Duration, error) {
	v := strings.TrimSpace(raw)
	if v == "" {
		if def <= 0 {
			return DefaultRestoreBarrierTimeout, nil
		}
		return def, nil
	}
	d, err := time.ParseDuration(v)
	if err != nil {
		return 0, fmt.Errorf("invalid %s %q: %w", AnnGangRestoreBarrierTimeout, raw, err)
	}
	if d < MinRestoreBarrierTimeout || d > MaxRestoreBarrierTimeout {
		return 0, fmt.Errorf("invalid %s %q: must be between %s and %s", AnnGangRestoreBarrierTimeout, raw, MinRestoreBarrierTimeout, MaxRestoreBarrierTimeout)
	}
	return d, nil
}

// MaxDetailBytesForSize returns the per-member Detail byte cap for a gang of size members.
func MaxDetailBytesForSize(size int) int {
	if size > LargeGangDetailThreshold {
		return MaxLargeGangDetailBytes
	}
	return MaxDetailBytes
}

// EstimatedRecordBytes returns a conservative serialized ConfigMap entry size estimate for a gang.
func EstimatedRecordBytes(size int) int {
	if size <= 0 {
		return 0
	}
	return 1024 + size*1330
}

// EstimateDirectiveBytes returns a conservative serialized AnnGangDirective byte estimate for a gang.
func EstimateDirectiveBytes(size int) int {
	if size <= 0 {
		return 0
	}
	stale := min(2*size, MaxStalePeerIPs)
	return 1024 + size*110 + stale*20
}

// ResumeTimeoutForSize returns max(30s, 10s + 0.25s*N) for the resume barrier deadline.
func ResumeTimeoutForSize(size int) time.Duration {
	if size <= 0 {
		return DefaultResumeTimeout
	}
	d := 10*time.Second + time.Duration(size)*250*time.Millisecond
	return max(DefaultResumeTimeout, d)
}

// DefaultSaveEstimate returns the fallback snapshot save duration estimate used for align budgeting.
func DefaultSaveEstimate(hasGPU bool) time.Duration {
	if hasGPU {
		return DefaultGPUSaveEstimate
	}
	return DefaultCPUSaveEstimate
}

// ClampSecondsToDuration converts a non-negative second count to time.Duration
// without overflowing int64 nanoseconds.
func ClampSecondsToDuration(sec int64) time.Duration {
	if sec <= 0 {
		return 0
	}
	const maxSec = math.MaxInt64 / int64(time.Second)
	if sec > maxSec {
		return time.Duration(math.MaxInt64)
	}
	return time.Duration(sec) * time.Second
}

// ComputeAlignBudget returns clamp(timeLeft - 1.25*saveEst - 15s, 5s, 60s).
func ComputeAlignBudget(timeLeft, saveEst time.Duration) time.Duration {
	if saveEst < 0 {
		saveEst = 0
	}
	if timeLeft <= 0 {
		return MinAlignTimeout
	}
	// Guard against overflow when scaling very large save estimates.
	if saveEst >= timeLeft || saveEst > time.Duration(math.MaxInt64)/2 {
		return MinAlignTimeout
	}
	budget := timeLeft - (saveEst + saveEst/4) - AlignSafetyMargin
	if budget < MinAlignTimeout {
		return MinAlignTimeout
	}
	if budget > MaxAlignTimeout {
		return MaxAlignTimeout
	}
	return budget
}

// ComputeCutDeadline computes the victim-driven cut deadline as the minimum of
// 107s (Spot victims only), kubelet grace minus CutGraceMargin, Pod deadline,
// and any caller-reported deadline. An explicit expired deadline (<= now.Unix())
// is returned as-is rather than extended so callers can decline the cut.
func ComputeCutDeadline(now time.Time, isSpot bool, podGraceSec, podDeadlineUnix, reqDeadlineUnix int64) int64 {
	var best int64
	consider := func(dl int64) {
		if dl > 0 && (best == 0 || dl < best) {
			best = dl
		}
	}
	if isSpot {
		consider(now.Add(SpotCutBudget).Unix())
	}
	if podGraceSec > 0 {
		grace := ClampSecondsToDuration(podGraceSec) - CutGraceMargin
		if grace < MinCutBudget {
			grace = MinCutBudget
		}
		consider(now.Add(grace).Unix())
	}
	consider(podDeadlineUnix)
	consider(reqDeadlineUnix)
	if best == 0 {
		best = now.Add(DefaultCutTimeout).Unix()
	}
	return best
}

// ParseConntrackPrimer validates multiNode.conntrackPrimer (auto or off).
func ParseConntrackPrimer(raw string) (string, error) {
	v := strings.ToLower(strings.TrimSpace(raw))
	switch v {
	case "", PrimerAuto:
		return PrimerAuto, nil
	case PrimerOff:
		return PrimerOff, nil
	default:
		return "", fmt.Errorf("invalid conntrackPrimer %q: want auto or off", raw)
	}
}

// ParseRestoreMSSFix validates multiNode.restoreMssFix (criu, route, or both).
func ParseRestoreMSSFix(raw string) (string, error) {
	v := strings.ToLower(strings.TrimSpace(raw))
	switch v {
	case "", MSSFixCRIU:
		return MSSFixCRIU, nil
	case MSSFixRoute, MSSFixBoth:
		return v, nil
	default:
		return "", fmt.Errorf("invalid restoreMssFix %q: want criu, route, or both", raw)
	}
}

// IsMultiNodeOptedIn evaluates the multi-node opt-in consistently across Pod, template, and root annotations.
func IsMultiNodeOptedIn(annotationMaps ...map[string]string) bool {
	for _, m := range annotationMaps {
		if m != nil && strings.EqualFold(strings.TrimSpace(m[AnnMultiNode]), "true") {
			return true
		}
	}
	return false
}

// HasIndependentTasks reports whether any annotation map sets hibernaut.gke.io/independent-tasks=true.
func HasIndependentTasks(annotationMaps ...map[string]string) bool {
	for _, m := range annotationMaps {
		if m != nil && strings.EqualFold(strings.TrimSpace(m[AnnIndependentTasks]), "true") {
			return true
		}
	}
	return false
}

// IsUserGangAnnotation reports whether key is one of the user-supplied multi-node annotations.
func IsUserGangAnnotation(key string) bool {
	switch key {
	case AnnMultiNode, AnnGangMode, AnnGangHoldTimeout, AnnGangRestoreBarrierTimeout:
		return true
	default:
		return false
	}
}

// ShardIndex deterministically maps a gang UID to [0, NumStateShards).
func ShardIndex(id types.UID) int {
	h := fnv.New32a()
	_, _ = h.Write([]byte(id))
	return int(h.Sum32() % NumStateShards)
}

// ShardName returns the ConfigMap name holding records for id.
func ShardName(id types.UID) string {
	return fmt.Sprintf("%s%d", StateShardPrefix, ShardIndex(id))
}

// TruncateText trims whitespace and bounds s to at most maxBytes UTF-8 bytes without splitting runes.
func TruncateText(s string, maxBytes int) string {
	s = strings.TrimSpace(s)
	if maxBytes <= 0 || len(s) <= maxBytes {
		return s
	}
	cut := maxBytes
	for cut > 0 && (s[cut]&0xc0) == 0x80 {
		cut--
	}
	return s[:cut]
}

// EffectiveHoldTimeout returns the active cut's hold timeout, falling back to the
// configured record hold timeout or DefaultHoldTimeout.
func (r *Record) EffectiveHoldTimeout() time.Duration {
	if r == nil {
		return DefaultHoldTimeout
	}
	if r.CutHoldTimeoutSec > 0 {
		return time.Duration(r.CutHoldTimeoutSec) * time.Second
	}
	if r.HoldTimeoutSec <= 0 {
		return DefaultHoldTimeout
	}
	return time.Duration(r.HoldTimeoutSec) * time.Second
}

// EffectiveRestoreBarrierTimeout returns the configured restore barrier timeout duration for rec.
func (r *Record) EffectiveRestoreBarrierTimeout() time.Duration {
	if r == nil || r.RestoreBarrierTimeoutSec <= 0 {
		return DefaultRestoreBarrierTimeout
	}
	return time.Duration(r.RestoreBarrierTimeoutSec) * time.Second
}

// HasActiveClaim reports whether r tracks a cross-cluster manifest claim bound to its current generation.
func (r *Record) HasActiveClaim() bool {
	return r != nil && r.ClaimClusterID != "" && r.ClaimGen == r.Gen
}

// RequiresOpeningFence reports whether r must persist claim.State="opening" via CAS before
// dispatching ResumeOpenRev for the current generation.
func (r *Record) RequiresOpeningFence() bool {
	if r == nil || !r.CrossCluster || strings.TrimSpace(r.WKey) == "" {
		return false
	}
	if r.ClaimOpening && (r.ClaimGen == 0 || r.ClaimGen == r.Gen) {
		return false
	}
	return r.HasActiveClaim() || (r.ManifestWritten && r.ManifestGen == r.Gen)
}

// ClearClaim removes all persisted cross-cluster claim tracking fields from r.
func (r *Record) ClearClaim() {
	if r == nil {
		return
	}
	r.ClaimClusterID = ""
	r.ClaimRootUID = ""
	r.ClaimEpoch = 0
	r.ClaimGen = 0
	r.ClaimOpenedGen = 0
	r.ClaimExpiresUnix = 0
	r.ClaimSelectionDigest = ""
	r.ClaimOpening = false
	r.ClaimFenced = false
	r.ClaimReleasePending = false
	r.OpenFencePending = false
}

// IsDegraded reports whether rec is currently rate-limited past MaxCutsPerHour.
func (r *Record) IsDegraded(now time.Time) bool {
	return r != nil && r.DegradedUntilUnix > 0 && now.Unix() < r.DegradedUntilUnix
}

// IsHoldM1Active reports whether rec is in PhaseHoldM1 within its bounded hold deadline.
func IsHoldM1Active(rec *Record, now time.Time) bool {
	return rec != nil && rec.Phase == PhaseHoldM1 && rec.HoldDeadlineUnix > 0 && now.Unix() <= rec.HoldDeadlineUnix
}

// Clone returns a deep copy of r.
func (r *Record) Clone() *Record {
	if r == nil {
		return nil
	}
	cp := *r
	if r.GroupIndex != nil {
		g := *r.GroupIndex
		cp.GroupIndex = &g
	}
	if r.PreviousHeadServiceNames != nil {
		cp.PreviousHeadServiceNames = append([]string(nil), r.PreviousHeadServiceNames...)
	}
	if r.PreemptedIndexes != nil {
		cp.PreemptedIndexes = append([]int(nil), r.PreemptedIndexes...)
	}
	if r.StaleIPs != nil {
		cp.StaleIPs = append([]string(nil), r.StaleIPs...)
	}
	if r.CutStartsUnix != nil {
		cp.CutStartsUnix = append([]int64(nil), r.CutStartsUnix...)
	}
	if r.Members != nil {
		cp.Members = make(map[int]*MemberRecord, len(r.Members))
		for k, v := range r.Members {
			if v != nil {
				mc := *v
				if v.PodIPv6 != nil {
					mc.PodIPv6 = append([]string(nil), v.PodIPv6...)
				}
				cp.Members[k] = &mc
			}
		}
	}
	return &cp
}
