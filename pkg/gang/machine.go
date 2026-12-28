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

package gang

import (
	"bytes"
	"crypto/sha256"
	"encoding/binary"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"net/netip"
	"slices"
	"sort"
	"strconv"
	"strings"
	"time"
)

// EventKind selects the state-machine input delivered to Advance.
type EventKind string

const (
	EventAdmit            EventKind = "admit"
	EventCutRequest       EventKind = "cut-request"
	EventReport           EventKind = "report"
	EventTick             EventKind = "tick"
	EventRootState        EventKind = "root-state"
	EventConfirmRoster    EventKind = "confirm-roster"
	EventRestoreGo        EventKind = "restore-go"
	EventConfirmOpenFence EventKind = "confirm-open-fence"
)

// Event is a pure input to Advance.
type Event struct {
	Kind                   EventKind
	Index                  int
	PodUID                 string
	PodName                string
	Namespace              string
	NodeName               string
	PodIP                  string
	PodIPv6                []string
	HibernautName          string
	LogicalKey             string
	HasGPU                 bool
	GPUCount               int64
	Gen                    uint64
	Rev                    uint64
	ClaimEpoch             uint64
	State                  MemberState
	SnapshotID             string
	SnapshotBucket         string
	SnapshotStillValid     bool
	WaitTimeout            bool
	MidstreamBlocked       bool
	NCCLUnprotected        *bool
	NCCLUnalignable        bool
	ReplaceDeadSlot        bool
	ForceFullGang          bool
	PolicyMode             string
	HoldTimeout            time.Duration
	BindTimeout            time.Duration
	HoldReplacementUnbound bool
	Reason                 string
	Detail                 string
	Counters               Counters
	Root                   RootState
	AlignTimeout           time.Duration
	CutTimeout             time.Duration
	CutDeadlineUnix        int64
	SaveEstimate           time.Duration
	FormingTimeout         time.Duration
	AssemblyTimeout        time.Duration
	AssemblyWarnAfter      time.Duration
	ResumeTimeout          time.Duration
	AbortGrace             time.Duration
	SuspendedRetention     time.Duration
	DeferSuspendedResume   bool
	RequireOpeningFence    bool
}

// TransitionResult summarizes the outcome of Advance for callers.
type TransitionResult struct {
	Accepted              bool
	StaleGen              bool
	Degraded              bool
	RolledBack            bool
	PhaseChanged          bool
	NeedsFanOut           bool
	NeedsManifest         bool
	NeedsTomb             bool
	NeedsRosterValidation bool
	NeedsOpenFence        bool
	NeedsClaimRelease     bool
	FormingTimedOut       bool
	AssemblyWarned        bool
	AssemblyTimedOut      bool
	ResumeRecovered       bool
	OpenFenceDelayed      bool
	SpreadWarning         string
	Reason                string
}

var memberStateOrder = map[MemberState]int{
	MemberPending:   0,
	MemberReady:     1,
	MemberHeld:      2,
	MemberAligned:   3,
	MemberPlugged:   4,
	MemberCommitted: 5,
	MemberStaged:    6,
	MemberRestored:  7,
	MemberMapped:    8,
	MemberOpen:      9,
	MemberFailed:    10,
}

// IsPreOpenRestoringPhase reports whether rec is in a phase where replacement
// Pods may stage or restore before resume open is dispatched.
func IsPreOpenRestoringPhase(rec *Record) bool {
	if rec == nil {
		return false
	}
	switch rec.Phase {
	case PhaseCutting, PhaseHoldM1, PhaseEscalating, PhaseSuspended:
		return true
	case PhaseResuming:
		return rec.ResumeOpenRev == 0
	default:
		return false
	}
}

// IsActiveRestoringMemberState reports whether state represents a replacement
// Pod actively bound to a pre-Open restore slot.
func IsActiveRestoringMemberState(state MemberState) bool {
	return state == MemberStaged || state == MemberRestored || state == MemberMapped
}

func hasCommittedGenSnapshot(rec *Record, m *MemberRecord) bool {
	return rec != nil && m != nil && m.SnapshotGen == rec.Gen && strings.TrimSpace(m.SnapshotID) != ""
}

func isCommittedMemberBindingCleared(m *MemberRecord) bool {
	return m != nil &&
		m.State == MemberCommitted &&
		m.PodUID == "" &&
		m.PodIP == "" &&
		len(m.PodIPv6) == 0 &&
		m.NodeName == "" &&
		m.ReservedPodName == "" &&
		m.StagedAtUnix == 0 &&
		m.MappedRev == 0 &&
		m.OpenRev == 0 &&
		m.ReservedGen == 0 &&
		m.ReservedAtUnix == 0
}

func resetCommittedMemberBinding(rec *Record, m *MemberRecord, detail string) {
	oldIP := m.PodIP
	m.PodUID = ""
	m.PodIP = ""
	m.PodIPv6 = nil
	m.NodeName = ""
	m.StagedAtUnix = 0
	m.MappedRev = 0
	m.OpenRev = 0
	m.State = MemberCommitted
	m.ReservedPodName = ""
	m.ReservedGen = 0
	m.ReservedAtUnix = 0
	if oldIP != "" {
		addStaleIP(rec, oldIP)
	}
	m.Detail = detail
}

// NewRecord initializes a gang Record in PhaseForming at generation 1.
func NewRecord(spec *Spec, vipCIDR, mode string, holdTimeout time.Duration, specFingerprint string, crossCluster bool, now time.Time) *Record {
	members := make(map[int]*MemberRecord, spec.Size)
	for i := 0; i < spec.Size; i++ {
		stage := 0
		if spec.Stage != nil {
			stage = spec.Stage(i)
		}
		hibName := ""
		if spec.MemberIdentity != nil {
			hibName, _ = spec.MemberIdentity(i)
		}
		members[i] = &MemberRecord{
			Index:         i,
			Namespace:     spec.Namespace,
			HibernautName: hibName,
			Stage:         stage,
			State:         MemberPending,
		}
	}
	var groupIdx *int
	if spec.GroupIndex != nil {
		g := *spec.GroupIndex
		groupIdx = &g
	}
	if !spec.SurvivorHold && mode == ModeSurvivorHold {
		mode = ModeFullGang
	}
	rec := &Record{
		SchemaVersion:       RecordSchemaVersion,
		ID:                  string(spec.ID),
		RootUID:             string(spec.RootUID),
		ChildRootName:       spec.ChildRootName,
		ChildRootUID:        string(spec.ChildRootUID),
		GroupIndex:          groupIdx,
		WKey:                spec.WKey,
		ExplicitWKey:        spec.HasExplicitWKey(),
		Namespace:           spec.Namespace,
		RootKind:            spec.RootKind,
		RootName:            spec.RootName,
		Size:                spec.Size,
		VIPCIDR:             vipCIDR,
		SpecFingerprint:     specFingerprint,
		Mode:                mode,
		HoldTimeoutSec:      int64(holdTimeout / time.Second),
		SurvivorHold:        spec.SurvivorHold,
		AllowSilentGPU:      spec.AllowSilentGPU,
		DeferredResume:      spec.DeferredResume,
		HeadServiceName:     spec.HeadServiceName,
		CrossCluster:        crossCluster,
		Gen:                 1,
		Rev:                 1,
		Phase:               PhaseForming,
		FormingDeadlineUnix: now.Add(DefaultFormingTimeout).Unix(),
		Members:             members,
		UpdatedAtUnix:       now.Unix(),
	}
	SyncDirectiveRevs(rec)
	return rec
}

// Advance applies ev to rec deterministically without performing I/O.
// Callers persist rec only when changed is true.
func Advance(rec *Record, ev Event, now time.Time) (bool, TransitionResult) {
	return advance(rec, ev, now, true)
}

// AdvanceDeferredSync applies ev to rec identically to Advance except it skips
// the trailing SyncDirectiveRevs pass. Batch callers must invoke
// SyncDirectiveRevs on rec before persisting it or calling DirectiveForSynced.
func AdvanceDeferredSync(rec *Record, ev Event, now time.Time) (bool, TransitionResult) {
	return advance(rec, ev, now, false)
}

func advance(rec *Record, ev Event, now time.Time, syncDirectives bool) (bool, TransitionResult) {
	if rec == nil || rec.Size <= 0 {
		return false, TransitionResult{Reason: "invalid gang record"}
	}
	if rec.Members == nil {
		rec.Members = make(map[int]*MemberRecord, rec.Size)
	}
	for i := 0; i < rec.Size; i++ {
		if rec.Members[i] == nil {
			rec.Members[i] = &MemberRecord{Index: i, Namespace: rec.Namespace, State: MemberPending}
		}
	}
	explicitCutTimeout := ev.CutTimeout > 0
	if ev.CutTimeout <= 0 {
		if rec.CutTimeoutSec > 0 {
			ev.CutTimeout = time.Duration(rec.CutTimeoutSec) * time.Second
		} else {
			ev.CutTimeout = DefaultCutTimeout
		}
	}
	if ev.FormingTimeout <= 0 {
		ev.FormingTimeout = DefaultFormingTimeout
	}
	if ev.AssemblyTimeout <= 0 {
		ev.AssemblyTimeout = DefaultAssemblyTimeout
	}
	if ev.AssemblyWarnAfter <= 0 {
		ev.AssemblyWarnAfter = DefaultAssemblyWarnAfter
	}
	if ev.ResumeTimeout <= 0 {
		ev.ResumeTimeout = ResumeTimeoutForSize(rec.Size)
	}
	if ev.AbortGrace <= 0 {
		ev.AbortGrace = DefaultAbortGrace
	}

	origPhase := rec.Phase
	var changed bool
	var res TransitionResult

	switch ev.Kind {
	case EventAdmit:
		changed, res = advanceAdmit(rec, ev, now)
	case EventCutRequest:
		changed, res = advanceCutRequest(rec, ev, explicitCutTimeout, now)
	case EventReport:
		changed, res = advanceReport(rec, ev, now)
	case EventTick:
		changed, res = advanceTick(rec, ev, now)
	case EventRootState:
		changed, res = advanceRootState(rec, ev, now)
	case EventConfirmRoster:
		changed, res = advanceConfirmRoster(rec, ev, now)
	case EventRestoreGo:
		changed, res = advanceRestoreGo(rec, ev)
	case EventConfirmOpenFence:
		changed, res = advanceConfirmOpenFence(rec, ev, now)
	default:
		return false, TransitionResult{Reason: "unknown event kind"}
	}

	if changed {
		rec.UpdatedAtUnix = now.Unix()
		if syncDirectives {
			SyncDirectiveRevs(rec)
		}
		if rec.Phase != origPhase {
			res.PhaseChanged = true
			res.NeedsFanOut = true
		}
		if rec.ManifestDirty {
			res.NeedsManifest = true
		}
		if rec.ManifestTombstone {
			res.NeedsTomb = true
		}
	}
	return changed, res
}

func advanceAdmit(rec *Record, ev Event, now time.Time) (bool, TransitionResult) {
	if ev.Index < 0 || ev.Index >= rec.Size {
		return false, TransitionResult{Reason: "member index out of range"}
	}
	m := rec.Members[ev.Index]
	isReplacement := m.PodUID != "" && ((ev.PodUID != "" && m.PodUID != ev.PodUID) || ev.ReplaceDeadSlot)
	switch rec.Phase {
	case PhaseForming:
		changed := false
		if isReplacement {
			m.PodUID = ev.PodUID
			m.PodName = ev.PodName
			m.State = MemberPending
			m.PodIP = ""
			m.PodIPv6 = nil
			m.NodeName = ""
			m.NCCLUnprotected = false
			m.NCCLUnalignable = false
			syncNCCLUnprotected(rec)
			changed = true
		} else if ev.PodUID != "" && m.PodUID != ev.PodUID {
			m.PodUID = ev.PodUID
			m.State = MemberPending
			m.PodIP = ""
			m.PodIPv6 = nil
			m.NodeName = ""
			m.NCCLUnprotected = false
			m.NCCLUnalignable = false
			syncNCCLUnprotected(rec)
			changed = true
		}
		if ev.PodName != "" && m.PodName != ev.PodName {
			m.PodName = ev.PodName
			changed = true
		}
		if ev.HibernautName != "" && m.HibernautName != ev.HibernautName {
			m.HibernautName = ev.HibernautName
			changed = true
		}
		if ev.LogicalKey != "" && m.LogicalKey != ev.LogicalKey {
			m.LogicalKey = ev.LogicalKey
			changed = true
		}
		if m.HasGPU != ev.HasGPU {
			m.HasGPU = ev.HasGPU
			changed = true
		}
		if ev.GPUCount > 0 && m.GPUCount != ev.GPUCount {
			m.GPUCount = ev.GPUCount
			changed = true
		}
		if changed {
			rec.Rev++
		}
		return changed, TransitionResult{Accepted: true}

	case PhaseRunning:
		if isReplacement {
			resetToForming(rec, fmt.Sprintf("member %d replaced outside a cut", ev.Index), now, ev.FormingTimeout)
			nm := rec.Members[ev.Index]
			nm.PodUID = ev.PodUID
			nm.PodName = ev.PodName
			if ev.HibernautName != "" {
				nm.HibernautName = ev.HibernautName
			}
			nm.LogicalKey = ev.LogicalKey
			nm.HasGPU = ev.HasGPU
			if ev.GPUCount > 0 {
				nm.GPUCount = ev.GPUCount
			}
			return true, TransitionResult{Accepted: true, NeedsFanOut: true, Reason: rec.LastReason}
		}
		return false, TransitionResult{Accepted: true}

	case PhaseQuiescing:
		if isReplacement {
			resetToForming(rec, fmt.Sprintf("member %d replaced during quiescing", ev.Index), now, ev.FormingTimeout)
			nm := rec.Members[ev.Index]
			nm.PodUID = ev.PodUID
			nm.PodName = ev.PodName
			if ev.HibernautName != "" {
				nm.HibernautName = ev.HibernautName
			}
			nm.LogicalKey = ev.LogicalKey
			nm.HasGPU = ev.HasGPU
			if ev.GPUCount > 0 {
				nm.GPUCount = ev.GPUCount
			}
			return true, TransitionResult{Accepted: true, NeedsFanOut: true, Reason: rec.LastReason}
		}
		return false, TransitionResult{Accepted: true}

	case PhaseCutting, PhaseHoldM1, PhaseEscalating:
		if isReplacement {
			if !m.Victim {
				enterAborting(rec, fmt.Sprintf("live survivor %d replaced during %s", ev.Index, rec.Phase), now, ev.AbortGrace)
				return true, TransitionResult{Accepted: true, NeedsFanOut: true, Reason: rec.LastReason}
			}
			if (ev.LogicalKey != "" && m.LogicalKey != ev.LogicalKey) || (ev.HibernautName != "" && m.HibernautName != ev.HibernautName) {
				if ev.LogicalKey != "" {
					m.LogicalKey = ev.LogicalKey
				}
				if ev.HibernautName != "" {
					m.HibernautName = ev.HibernautName
				}
				rec.Rev++
				return true, TransitionResult{Accepted: true}
			}
		}
		return false, TransitionResult{Accepted: true}

	case PhaseSuspended:
		if (isReplacement || m.PodUID == "") && ((ev.LogicalKey != "" && m.LogicalKey != ev.LogicalKey) || (ev.HibernautName != "" && m.HibernautName != ev.HibernautName)) {
			if ev.LogicalKey != "" {
				m.LogicalKey = ev.LogicalKey
			}
			if ev.HibernautName != "" {
				m.HibernautName = ev.HibernautName
			}
			rec.Rev++
			return true, TransitionResult{Accepted: true}
		}
		return false, TransitionResult{Accepted: true}

	case PhaseResuming:
		if isReplacement {
			if tryRecoverPreOpenResume(rec, ev.Index, fmt.Sprintf("member %d replaced before resume open", ev.Index), now, ev) {
				if ev.LogicalKey != "" {
					m.LogicalKey = ev.LogicalKey
				}
				if ev.HibernautName != "" {
					m.HibernautName = ev.HibernautName
				}
				return true, TransitionResult{Accepted: true, NeedsFanOut: true, ResumeRecovered: true, Reason: rec.LastReason}
			}
			enterAborting(rec, fmt.Sprintf("member %d replaced during resume", ev.Index), now, ev.AbortGrace)
			return true, TransitionResult{Accepted: true, NeedsFanOut: true, Reason: rec.LastReason}
		}
		return false, TransitionResult{Accepted: true}

	case PhaseAborting:
		return false, TransitionResult{Accepted: true, Reason: "gang aborting; replacement starts cold"}
	}
	return false, TransitionResult{}
}

func advanceCutRequest(rec *Record, ev Event, explicitCutTimeout bool, now time.Time) (bool, TransitionResult) {
	if ev.Index < 0 || ev.Index >= rec.Size {
		return false, TransitionResult{Reason: "member index out of range"}
	}
	if rec.IsDegraded(now) {
		return false, TransitionResult{Degraded: true, Reason: "gang is rate-limited (degraded)"}
	}
	m := rec.Members[ev.Index]

	switch rec.Phase {
	case PhaseRunning:
		if ev.Gen != 0 && ev.Gen != rec.Gen {
			return false, TransitionResult{StaleGen: true, Reason: "stale generation"}
		}
		if ev.CutDeadlineUnix > 0 && ev.CutDeadlineUnix <= now.Unix() {
			return false, TransitionResult{Reason: "victim cut deadline expired"}
		}
		if rec.IsNCCLUnprotected() {
			reason := fmt.Sprintf("gang is unprotected (%s): no NCCL calls intercepted after busy GPU work", ReasonNCCLNotIntercepted)
			if rec.IsNCCLUnalignable() {
				reason = fmt.Sprintf("gang is unprotected (%s): a member reported unalignable NCCL gate state", ReasonNCCLUnalignable)
			}
			return false, TransitionResult{
				Degraded: true,
				Reason:   reason,
			}
		}
		cutoff := now.Add(-RateLimitWindow).Unix()
		kept := rec.CutStartsUnix[:0]
		for _, ts := range rec.CutStartsUnix {
			if ts > cutoff {
				kept = append(kept, ts)
			}
		}
		rec.CutStartsUnix = kept
		if len(rec.CutStartsUnix) >= MaxCutsPerHour {
			rec.DegradedUntilUnix = now.Add(RateLimitWindow).Unix()
			rec.Rev++
			rec.LastReason = "cut rate limit exceeded (degraded)"
			return true, TransitionResult{Degraded: true, Reason: rec.LastReason}
		}
		rec.CutStartsUnix = append(rec.CutStartsUnix, now.Unix())
		prevGen := rec.Gen
		rec.Gen++
		rec.Rev++
		rec.Phase = PhaseQuiescing
		rec.Target = 0
		rec.TargetSet = false
		rec.ResumeMapRev = 0
		rec.ResumeOpenRev = 0
		rec.OpenDispatchedAtUnixMs = 0
		rec.RestoreGo = false
		rec.ResumeRetries = 0
		rec.OpenFencePending = false
		rec.CutStartedAtUnix = now.Unix()
		rec.CutTimeoutSec = int64(ev.CutTimeout / time.Second)
		rec.CutDeadlineUnix = resolveEventCutDeadline(ev, now)
		rec.HoldDeadlineUnix = 0
		rec.BindDeadlineUnix = 0
		rec.CutHoldTimeoutSec = 0
		rec.BindTimeoutSec = 0
		if ev.HoldTimeout > 0 {
			rec.CutHoldTimeoutSec = int64(ev.HoldTimeout / time.Second)
		}
		if ev.BindTimeout > 0 {
			rec.BindTimeoutSec = int64(ev.BindTimeout / time.Second)
		}
		clearAssemblyClock(rec)
		rec.SuspendedDeadlineUnix = 0
		rec.ResumeDeadlineUnix = 0
		rec.EscalationSuspended = false
		rec.EvictedGen = 0
		rec.EvictedAtUnix = 0
		rec.PreemptedIndexes = nil
		rec.StaleIPs = nil
		rec.ManifestDirty = false
		if rec.ManifestTombstone {
			if rec.ManifestGen == 0 {
				rec.ManifestGen = prevGen
			}
			rec.ClaimOpening = false
			rec.ClaimFenced = false
			rec.ClaimReleasePending = false
		} else {
			rec.ManifestWritten = false
			rec.ManifestGen = 0
			rec.ManifestSelectionDigest = ""
			rec.ClearClaim()
		}
		alignTimeout := ev.AlignTimeout
		if alignTimeout <= 0 {
			if ev.CutDeadlineUnix > 0 || ev.SaveEstimate > 0 {
				timeLeft := time.Unix(rec.CutDeadlineUnix, 0).Sub(now)
				alignTimeout = ComputeAlignBudget(timeLeft, ev.SaveEstimate)
			} else {
				alignTimeout = DefaultAlignTimeout
			}
		}
		rec.AlignDeadlineUnix = now.Add(alignTimeout).Unix()
		if rec.CutDeadlineUnix > 0 && rec.AlignDeadlineUnix > rec.CutDeadlineUnix {
			rec.AlignDeadlineUnix = rec.CutDeadlineUnix
		}
		rec.LastReason = TruncateText(ev.Reason, MaxDetailBytes)
		for i := 0; i < rec.Size; i++ {
			rec.Members[i].Victim = false
			rec.Members[i].PriorSnapshotID = rec.Members[i].SnapshotID
			rec.Members[i].State = MemberReady
			rec.Members[i].Ranks = 0
			rec.Members[i].HeldMin = 0
			rec.Members[i].HeldMax = 0
			rec.Members[i].GateFlags = 0
			rec.Members[i].StagedAtUnix = 0
		}
		if ev.HasGPU {
			m.HasGPU = true
		}
		if ev.GPUCount > 0 {
			m.GPUCount = ev.GPUCount
		}
		m.Victim = true
		effMode := rec.Mode
		if strings.TrimSpace(ev.PolicyMode) != "" {
			effMode = strings.TrimSpace(ev.PolicyMode)
		}
		rec.CutMode = ChooseCutMode(effMode, rec.SurvivorHold, rec.Size, 1, ev.ForceFullGang)
		if rec.CutMode == ModeFullGang {
			capturePreemptedBeforeFullGang(rec)
			markAllVictims(rec)
		}
		return true, TransitionResult{Accepted: true, NeedsFanOut: true}

	case PhaseQuiescing:
		if ev.Gen != 0 && ev.Gen != rec.Gen && ev.Gen != rec.Gen-1 {
			return false, TransitionResult{StaleGen: true, Reason: "stale generation"}
		}
		changed := false
		if ev.CutDeadlineUnix > 0 || explicitCutTimeout || !m.Victim {
			v2DL := resolveEventCutDeadline(ev, now)
			newDL := minCutDeadline(rec.CutDeadlineUnix, v2DL)
			if newDL != rec.CutDeadlineUnix {
				rec.CutDeadlineUnix = newDL
				if rec.AlignDeadlineUnix > rec.CutDeadlineUnix {
					rec.AlignDeadlineUnix = rec.CutDeadlineUnix
				}
				changed = true
			}
		}
		if ev.SaveEstimate > 0 || ev.AlignTimeout > 0 {
			var candAlign time.Duration
			if ev.SaveEstimate > 0 && rec.CutDeadlineUnix > 0 {
				timeLeft := time.Unix(rec.CutDeadlineUnix, 0).Sub(now)
				candAlign = ComputeAlignBudget(timeLeft, ev.SaveEstimate)
			}
			if ev.AlignTimeout > 0 && (candAlign <= 0 || ev.AlignTimeout < candAlign) {
				candAlign = ev.AlignTimeout
			}
			if candAlign > 0 {
				candDL := now.Add(candAlign).Unix()
				if rec.CutDeadlineUnix > 0 && candDL > rec.CutDeadlineUnix {
					candDL = rec.CutDeadlineUnix
				}
				if rec.AlignDeadlineUnix <= 0 || candDL < rec.AlignDeadlineUnix {
					rec.AlignDeadlineUnix = candDL
					changed = true
				}
			}
		}
		if explicitCutTimeout {
			if sec := int64(ev.CutTimeout / time.Second); sec > 0 && (rec.CutTimeoutSec <= 0 || sec < rec.CutTimeoutSec) {
				rec.CutTimeoutSec = sec
				changed = true
			}
		}
		if ev.HasGPU && !m.HasGPU {
			m.HasGPU = true
			changed = true
		}
		if ev.GPUCount > 0 && m.GPUCount != ev.GPUCount {
			m.GPUCount = ev.GPUCount
			changed = true
		}
		if ev.HoldTimeout > 0 {
			if sec := int64(ev.HoldTimeout / time.Second); sec > 0 && (rec.CutHoldTimeoutSec <= 0 || sec < rec.CutHoldTimeoutSec) {
				rec.CutHoldTimeoutSec = sec
				changed = true
			}
		}
		if ev.BindTimeout > 0 {
			if sec := int64(ev.BindTimeout / time.Second); sec > 0 && (rec.BindTimeoutSec <= 0 || sec < rec.BindTimeoutSec) {
				rec.BindTimeoutSec = sec
				changed = true
			}
		}
		if !m.Victim {
			m.Victim = true
			changed = true
		}
		if rec.CutMode != ModeFullGang {
			effMode := rec.Mode
			if strings.TrimSpace(ev.PolicyMode) != "" {
				effMode = strings.TrimSpace(ev.PolicyMode)
			}
			newMode := ChooseCutMode(effMode, rec.SurvivorHold, rec.Size, countVictims(rec), ev.ForceFullGang)
			if newMode != rec.CutMode {
				rec.CutMode = newMode
				if newMode == ModeFullGang {
					capturePreemptedBeforeFullGang(rec)
					markAllVictims(rec)
				}
				changed = true
			}
		}
		if changed {
			rec.Rev++
		}
		return changed, TransitionResult{Accepted: true, NeedsFanOut: changed}

	case PhaseCutting:
		if ev.Gen != 0 && ev.Gen != rec.Gen {
			return false, TransitionResult{StaleGen: true, Reason: "stale generation"}
		}
		if m.Victim {
			if ev.ForceFullGang && rec.CutMode != ModeFullGang {
				newDL := minCutDeadline(rec.CutDeadlineUnix, resolveEventCutDeadline(ev, now))
				enterEscalatingWithDeadline(rec, fmt.Sprintf("forced full-gang upgrade on member %d during cutting", ev.Index), newDL)
				return true, TransitionResult{Accepted: true, NeedsFanOut: true, Reason: rec.LastReason}
			}
			if ev.CutDeadlineUnix > 0 && (rec.CutDeadlineUnix <= 0 || ev.CutDeadlineUnix < rec.CutDeadlineUnix) {
				rec.CutDeadlineUnix = ev.CutDeadlineUnix
				rec.Rev++
				return true, TransitionResult{Accepted: true, NeedsFanOut: true}
			}
			return false, TransitionResult{Accepted: true}
		}
		m.Victim = true
		addPreemptedIndex(rec, ev.Index)
		newDL := minCutDeadline(rec.CutDeadlineUnix, resolveEventCutDeadline(ev, now))
		enterEscalatingWithDeadline(rec, fmt.Sprintf("second preemption on member %d during cutting", ev.Index), newDL)
		return true, TransitionResult{Accepted: true, NeedsFanOut: true, Reason: rec.LastReason}

	case PhaseHoldM1:
		if ev.Gen != 0 && ev.Gen != rec.Gen {
			return false, TransitionResult{StaleGen: true, Reason: "stale generation"}
		}
		if m.Victim {
			if ev.ForceFullGang {
				enterEscalatingWithDeadline(rec, fmt.Sprintf("forced full-gang upgrade on member %d during hold", ev.Index), resolveEventCutDeadline(ev, now))
				return true, TransitionResult{Accepted: true, NeedsFanOut: true, Reason: rec.LastReason}
			}
			return false, TransitionResult{Accepted: true}
		}
		m.Victim = true
		addPreemptedIndex(rec, ev.Index)
		enterEscalatingWithDeadline(rec, fmt.Sprintf("second preemption on member %d during hold", ev.Index), resolveEventCutDeadline(ev, now))
		return true, TransitionResult{Accepted: true, NeedsFanOut: true, Reason: rec.LastReason}

	case PhaseEscalating:
		if ev.Gen != 0 && ev.Gen != rec.Gen {
			return false, TransitionResult{StaleGen: true, Reason: "stale generation"}
		}
		if ev.CutDeadlineUnix > 0 && (rec.CutDeadlineUnix <= 0 || ev.CutDeadlineUnix < rec.CutDeadlineUnix) {
			rec.CutDeadlineUnix = ev.CutDeadlineUnix
			rec.Rev++
			return true, TransitionResult{Accepted: true, NeedsFanOut: true}
		}
		return false, TransitionResult{Accepted: true}

	case PhaseResuming:
		if ev.Gen != 0 && ev.Gen != rec.Gen {
			return false, TransitionResult{StaleGen: true, Reason: "stale generation"}
		}
		if rec.ResumeOpenRev > 0 {
			enterAborting(rec, fmt.Sprintf("preemption on member %d after resume open", ev.Index), now, ev.AbortGrace)
			return true, TransitionResult{Accepted: true, NeedsFanOut: true, Reason: rec.LastReason}
		}
		if rec.ClaimFenced || rec.ClaimReleasePending {
			return false, TransitionResult{Reason: ErrMsgClaimFenced}
		}
		wasVictim := m.Victim
		m.Victim = true
		if !wasVictim && rec.CutMode != ModeFullGang {
			addPreemptedIndex(rec, ev.Index)
		}
		reason := fmt.Sprintf("second preemption on member %d during resume", ev.Index)
		if allMembersHaveGenSnapshot(rec) {
			prevSuspDL := rec.SuspendedDeadlineUnix
			enterSuspended(rec, now, ev.SuspendedRetention, ev.AssemblyTimeout)
			if prevSuspDL > 0 {
				rec.SuspendedDeadlineUnix = prevSuspDL
			}
			rec.CutMode = ModeFullGang
			capturePreemptedBeforeFullGang(rec)
			markAllVictims(rec)
			rec.EscalationSuspended = true
			rec.RestoreGo = true
			rec.OpenFencePending = false
			rec.ResumeDeadlineUnix = 0
			rec.ResumeMapRev = 0
			rec.ResumeOpenRev = 0
			rec.OpenDispatchedAtUnixMs = 0
			rec.CutDeadlineUnix = 0
			rec.HoldDeadlineUnix = 0
			rec.BindDeadlineUnix = 0
			markManifestDirty(rec)
			rec.LastReason = TruncateText(reason, MaxDetailBytes)
			for i := 0; i < rec.Size; i++ {
				mi := rec.Members[i]
				mi.MappedRev = 0
				mi.OpenRev = 0
				if mi.State == MemberMapped || mi.State == MemberOpen {
					mi.State = MemberRestored
				}
			}
			m.State = MemberCommitted
			m.StagedAtUnix = 0
			rec.Rev++
			return true, TransitionResult{Accepted: true, NeedsFanOut: true, Reason: rec.LastReason}
		}
		if m.SnapshotGen == rec.Gen && m.SnapshotID != "" {
			m.State = MemberCommitted
			m.StagedAtUnix = 0
		}
		enterEscalatingWithDeadline(rec, reason, resolveEventCutDeadline(ev, now))
		return true, TransitionResult{Accepted: true, NeedsFanOut: true, Reason: rec.LastReason}

	default:
		return false, TransitionResult{Reason: fmt.Sprintf("cannot start cut in phase %s", rec.Phase)}
	}
}

func advanceReport(rec *Record, ev Event, now time.Time) (bool, TransitionResult) {
	if ev.Index < 0 || ev.Index >= rec.Size {
		return false, TransitionResult{Reason: "member index out of range"}
	}
	if ev.Gen != rec.Gen {
		return false, TransitionResult{StaleGen: true, Reason: fmt.Sprintf("stale generation %d (current %d)", ev.Gen, rec.Gen)}
	}
	m := rec.Members[ev.Index]

	switch ev.State {
	case MemberReady:
		if rec.Phase != PhaseForming && rec.Phase != PhaseRunning {
			return false, TransitionResult{Accepted: true}
		}
		if strings.TrimSpace(ev.PodIP) == "" {
			return false, TransitionResult{Reason: "member ready report requires Pod IP"}
		}
		if rec.Phase == PhaseRunning && ev.ReplaceDeadSlot && m.PodUID != "" && ev.PodUID != "" && m.PodUID != ev.PodUID {
			resetToForming(rec, fmt.Sprintf("member %d replacement reported ready", ev.Index), now, ev.FormingTimeout)
			nm := rec.Members[ev.Index]
			nm.PodUID = ev.PodUID
			nm.PodName = ev.PodName
			nm.NodeName = ev.NodeName
			nm.PodIP = ev.PodIP
			nm.PodIPv6 = cloneNonEmptyStrings(ev.PodIPv6)
			if ev.LogicalKey != "" {
				nm.LogicalKey = ev.LogicalKey
			}
			nm.HasGPU = ev.HasGPU
			if ev.GPUCount > 0 {
				nm.GPUCount = ev.GPUCount
			}
			nm.State = MemberReady
			return true, TransitionResult{Accepted: true, NeedsFanOut: true, Reason: rec.LastReason}
		}
		changed := false
		if m.PodUID != ev.PodUID && ev.PodUID != "" {
			m.PodUID = ev.PodUID
			m.ReservedPodName = ""
			m.ReservedGen = 0
			m.ReservedAtUnix = 0
			m.NCCLUnprotected = false
			m.NCCLUnalignable = false
			syncNCCLUnprotected(rec)
			changed = true
		}
		if m.PodName != ev.PodName && ev.PodName != "" {
			m.PodName = ev.PodName
			changed = true
		}
		if m.NodeName != ev.NodeName && ev.NodeName != "" {
			m.NodeName = ev.NodeName
			changed = true
		}
		if m.PodIP != ev.PodIP {
			m.PodIP = ev.PodIP
			removeStaleIP(rec, ev.PodIP)
			changed = true
		}
		if !slices.Equal(m.PodIPv6, ev.PodIPv6) {
			m.PodIPv6 = cloneNonEmptyStrings(ev.PodIPv6)
			changed = true
		}
		if ev.LogicalKey != "" && m.LogicalKey != ev.LogicalKey {
			m.LogicalKey = ev.LogicalKey
			changed = true
		}
		m.HasGPU = ev.HasGPU
		if ev.GPUCount > 0 && m.GPUCount != ev.GPUCount {
			m.GPUCount = ev.GPUCount
			changed = true
		}
		if !m.HasGPU {
			if m.NCCLUnprotected || m.NCCLUnalignable {
				m.NCCLUnprotected = false
				m.NCCLUnalignable = false
				syncNCCLUnprotected(rec)
				changed = true
			}
		} else if ev.NCCLUnprotected != nil {
			wantUnprot := *ev.NCCLUnprotected
			wantUnalign := wantUnprot && (ev.NCCLUnalignable || m.NCCLUnalignable)
			if m.NCCLUnprotected != wantUnprot || m.NCCLUnalignable != wantUnalign {
				m.NCCLUnprotected = wantUnprot
				m.NCCLUnalignable = wantUnalign
				syncNCCLUnprotected(rec)
				changed = true
			}
		}
		if memberStateOrder[m.State] < memberStateOrder[MemberReady] {
			m.State = MemberReady
			changed = true
		}
		if rec.Phase == PhaseForming && allMembersAtLeast(rec, MemberReady) && allMembersHaveIP(rec) {
			rec.Phase = PhaseRunning
			rec.FormingDeadlineUnix = 0
			rec.FormingWarned = false
			rec.LastReason = "all members ready"
			rec.Rev++
			return true, TransitionResult{Accepted: true, NeedsFanOut: true}
		}
		if changed {
			rec.Rev++
		}
		return changed, TransitionResult{Accepted: true}

	case MemberHeld:
		if rec.Phase != PhaseQuiescing {
			return false, TransitionResult{Accepted: true}
		}
		if memberStateOrder[m.State] >= memberStateOrder[MemberHeld] {
			return false, TransitionResult{Accepted: true}
		}
		if failReason := validateHeldCounters(ev.Index, m.HasGPU || ev.HasGPU, rec.AllowSilentGPU, ev.Counters); failReason != "" {
			rollbackToRunning(rec, failReason)
			return true, TransitionResult{Accepted: true, RolledBack: true, NeedsFanOut: true, Reason: failReason}
		}
		m.HasGPU = m.HasGPU || ev.HasGPU
		m.State = MemberHeld
		m.Ranks = ev.Counters.Ranks
		m.HeldMin = ev.Counters.Min
		m.HeldMax = ev.Counters.Max
		m.GateFlags = ev.Counters.Flags
		m.Detail = TruncateText(ev.Detail, MaxDetailBytesForSize(rec.Size))
		rec.Rev++
		if !rec.TargetSet && allMembersAtLeast(rec, MemberHeld) {
			var globalMin, globalMax uint64
			haveRanks := false
			for i := 0; i < rec.Size; i++ {
				mi := rec.Members[i]
				if mi.Ranks <= 0 {
					continue
				}
				if !haveRanks {
					globalMin, globalMax = mi.HeldMin, mi.HeldMax
					haveRanks = true
					continue
				}
				if mi.HeldMin < globalMin {
					globalMin = mi.HeldMin
				}
				if mi.HeldMax > globalMax {
					globalMax = mi.HeldMax
				}
			}
			var spreadWarn string
			if haveRanks && globalMax-globalMin > MaxCounterSpread {
				reason := fmt.Sprintf("gang counter spread %d exceeds limit %d", globalMax-globalMin, MaxCounterSpread)
				rollbackToRunning(rec, reason)
				return true, TransitionResult{Accepted: true, RolledBack: true, NeedsFanOut: true, Reason: reason}
			}
			if haveRanks && globalMax-globalMin > WarnCounterSpread {
				spreadWarn = fmt.Sprintf("gang counter spread %d exceeds advisory threshold %d (min=%d max=%d)", globalMax-globalMin, WarnCounterSpread, globalMin, globalMax)
			}
			rec.Target = globalMax
			rec.TargetSet = true
			return true, TransitionResult{Accepted: true, NeedsFanOut: true, SpreadWarning: spreadWarn}
		}
		return true, TransitionResult{Accepted: true}

	case MemberAligned:
		if rec.Phase != PhaseQuiescing {
			return false, TransitionResult{Accepted: true}
		}
		if !rec.TargetSet {
			return false, TransitionResult{Reason: "target not yet selected"}
		}
		if memberStateOrder[m.State] >= memberStateOrder[MemberAligned] {
			return false, TransitionResult{Accepted: true}
		}
		if failReason := validateAlignedCounters(ev.Index, ev.Counters); failReason != "" {
			rollbackToRunning(rec, failReason)
			return true, TransitionResult{Accepted: true, RolledBack: true, NeedsFanOut: true, Reason: failReason}
		}
		if m.Ranks > 0 && ev.Counters.Ranks < m.Ranks {
			failReason := fmt.Sprintf("member %d aligned rank count %d is below held rank count %d", ev.Index, ev.Counters.Ranks, m.Ranks)
			rollbackToRunning(rec, failReason)
			return true, TransitionResult{Accepted: true, RolledBack: true, NeedsFanOut: true, Reason: failReason}
		}
		m.State = MemberAligned
		m.GateFlags |= ev.Counters.Flags
		m.Detail = TruncateText(ev.Detail, MaxDetailBytesForSize(rec.Size))
		rec.Rev++
		if allMembersAtLeast(rec, MemberAligned) {
			rec.Phase = PhaseCutting
			rec.AlignDeadlineUnix = 0
			if rec.CutDeadlineUnix <= 0 {
				rec.CutDeadlineUnix = now.Add(ev.CutTimeout).Unix()
			}
			if rec.CutMode == ModeFullGang {
				capturePreemptedBeforeFullGang(rec)
				markAllVictims(rec)
				markManifestDirty(rec)
			}
			return true, TransitionResult{Accepted: true, NeedsFanOut: true}
		}
		return true, TransitionResult{Accepted: true}

	case MemberPlugged:
		if rec.Phase != PhaseCutting && rec.Phase != PhaseHoldM1 && rec.Phase != PhaseEscalating {
			return false, TransitionResult{Accepted: true}
		}
		if memberStateOrder[m.State] >= memberStateOrder[MemberPlugged] {
			return false, TransitionResult{Accepted: true}
		}
		m.State = MemberPlugged
		rec.Rev++
		return true, TransitionResult{Accepted: true}

	case MemberCommitted:
		if rec.Phase != PhaseCutting && rec.Phase != PhaseHoldM1 && rec.Phase != PhaseEscalating {
			return false, TransitionResult{Accepted: true}
		}
		if strings.TrimSpace(ev.SnapshotID) == "" {
			return false, TransitionResult{Reason: "committed report requires snapshotId"}
		}
		if memberStateOrder[m.State] >= memberStateOrder[MemberCommitted] {
			return false, TransitionResult{Accepted: true}
		}
		m.State = MemberCommitted
		m.SnapshotID = strings.TrimSpace(ev.SnapshotID)
		m.SnapshotBucket = strings.TrimSpace(ev.SnapshotBucket)
		m.SnapshotGen = rec.Gen
		if ev.LogicalKey != "" {
			m.LogicalKey = ev.LogicalKey
		}
		m.Detail = TruncateText(ev.Detail, MaxDetailBytesForSize(rec.Size))
		rec.Rev++
		if completed, needsRoster := maybeCompleteCutting(rec, now, ev.ResumeTimeout, ev.SuspendedRetention, ev.AssemblyTimeout, ev.DeferSuspendedResume); completed {
			return true, TransitionResult{Accepted: true, NeedsFanOut: true, NeedsRosterValidation: needsRoster}
		}
		if rec.Phase == PhaseEscalating && allMembersAtLeast(rec, MemberCommitted) {
			enterSuspended(rec, now, ev.SuspendedRetention, ev.AssemblyTimeout)
			rec.CutDeadlineUnix = 0
			rec.EscalationSuspended = true
			rec.HoldDeadlineUnix = 0
			if allMembersAtLeast(rec, MemberStaged) {
				rec.RestoreGo = true
			}
			markManifestDirty(rec)
			return true, TransitionResult{Accepted: true, NeedsFanOut: true}
		}
		return true, TransitionResult{Accepted: true}

	case MemberStaged:
		if rec.ClaimFenced {
			return false, TransitionResult{Reason: ErrMsgClaimFenced}
		}
		if rec.Phase == PhaseResuming && rec.ResumeOpenRev > 0 {
			return false, TransitionResult{Reason: "cannot stage member after resume open"}
		}
		if rec.Phase == PhaseRunning {
			if ev.PodUID != "" && m.PodUID != "" && m.PodUID != ev.PodUID {
				return false, TransitionResult{Reason: "cannot stage member after resume open"}
			}
			return false, TransitionResult{Accepted: true}
		}
		if rec.Phase != PhaseCutting && rec.Phase != PhaseHoldM1 && rec.Phase != PhaseEscalating && rec.Phase != PhaseSuspended && rec.Phase != PhaseResuming {
			return false, TransitionResult{Accepted: true}
		}
		if rec.Phase != PhaseSuspended && !m.Victim {
			return false, TransitionResult{Reason: "non-victim member cannot report staged in M1"}
		}
		if IsPreOpenRestoringPhase(rec) && m.PodUID != "" && ev.PodUID != "" && m.PodUID != ev.PodUID &&
			IsActiveRestoringMemberState(m.State) && !ev.ReplaceDeadSlot {
			return false, TransitionResult{Reason: "cannot rebind active restoring member while prior pod is live"}
		}
		hasGenSnap := hasCommittedGenSnapshot(rec, m)
		needsSnapBackfill := !hasGenSnap && strings.TrimSpace(ev.SnapshotID) != ""
		if !hasGenSnap && !needsSnapBackfill {
			return false, TransitionResult{Reason: "staged report requires committed or verified snapshot for current generation"}
		}
		samePodAlreadyStagedOrBeyond := m.PodUID == ev.PodUID && m.State != MemberFailed && memberStateOrder[m.State] >= memberStateOrder[MemberStaged]
		if samePodAlreadyStagedOrBeyond && !needsSnapBackfill {
			return false, TransitionResult{Accepted: true}
		}
		if !samePodAlreadyStagedOrBeyond {
			m.PodUID = ev.PodUID
			m.ReservedPodName = ""
			m.ReservedGen = 0
			m.ReservedAtUnix = 0
			if ev.PodName != "" {
				m.PodName = ev.PodName
			}
			if ev.NodeName != "" {
				m.NodeName = ev.NodeName
			}
			m.StagedAtUnix = now.Unix()
			if rec.Phase == PhaseResuming {
				m.MappedRev = 0
				m.OpenRev = 0
				rec.OpenFencePending = false
			}
			m.State = MemberStaged
		}
		if needsSnapBackfill {
			m.SnapshotID = strings.TrimSpace(ev.SnapshotID)
			m.SnapshotBucket = strings.TrimSpace(ev.SnapshotBucket)
			m.SnapshotGen = rec.Gen
		}
		m.Detail = TruncateText(ev.Detail, MaxDetailBytesForSize(rec.Size))
		rec.Rev++
		if m.SnapshotGen == rec.Gen && m.SnapshotID != "" {
			if completed, needsRoster := maybeCompleteCutting(rec, now, ev.ResumeTimeout, ev.SuspendedRetention, ev.AssemblyTimeout, ev.DeferSuspendedResume); completed {
				return true, TransitionResult{Accepted: true, NeedsFanOut: true, NeedsRosterValidation: needsRoster}
			}
			if rec.Phase == PhaseEscalating && allMembersAtLeast(rec, MemberCommitted) {
				enterSuspended(rec, now, ev.SuspendedRetention, ev.AssemblyTimeout)
				rec.CutDeadlineUnix = 0
				rec.EscalationSuspended = true
				rec.HoldDeadlineUnix = 0
				if allMembersAtLeast(rec, MemberStaged) {
					rec.RestoreGo = true
				}
				markManifestDirty(rec)
				return true, TransitionResult{Accepted: true, NeedsFanOut: true}
			}
		}
		if rec.Phase == PhaseSuspended && !rec.RestoreGo && allMembersAtLeast(rec, MemberStaged) {
			rec.RestoreGo = true
			return true, TransitionResult{Accepted: true, NeedsFanOut: true}
		}
		return true, TransitionResult{Accepted: true, NeedsFanOut: false}

	case MemberRestored:
		if rec.ClaimFenced {
			return false, TransitionResult{Reason: ErrMsgClaimFenced}
		}
		if rec.Phase == PhaseResuming && rec.ResumeOpenRev > 0 {
			if ev.PodUID != "" && m.PodUID == ev.PodUID && m.State != MemberFailed && memberStateOrder[m.State] >= memberStateOrder[MemberRestored] {
				return false, TransitionResult{Accepted: true}
			}
			return false, TransitionResult{Reason: "late member restore rejected after resume open"}
		}
		if rec.Phase == PhaseRunning {
			if ev.PodUID != "" && m.PodUID != "" && m.PodUID != ev.PodUID {
				return false, TransitionResult{Reason: "late member restore rejected after resume open"}
			}
			return false, TransitionResult{Accepted: true}
		}
		if rec.Phase != PhaseCutting && rec.Phase != PhaseHoldM1 && rec.Phase != PhaseEscalating && rec.Phase != PhaseSuspended && rec.Phase != PhaseResuming {
			return false, TransitionResult{Accepted: true}
		}
		if rec.Phase != PhaseSuspended && !m.Victim {
			return false, TransitionResult{Reason: "non-victim member cannot report restored in M1"}
		}
		if IsPreOpenRestoringPhase(rec) && m.PodUID != "" && ev.PodUID != "" && m.PodUID != ev.PodUID &&
			IsActiveRestoringMemberState(m.State) && !ev.ReplaceDeadSlot {
			return false, TransitionResult{Reason: "cannot rebind active restoring member while prior pod is live"}
		}
		if strings.TrimSpace(ev.PodIP) == "" {
			return false, TransitionResult{Reason: "restored report requires Pod IP"}
		}
		if (m.State == MemberRestored || (rec.Phase == PhaseResuming && m.State == MemberMapped)) &&
			m.PodUID == ev.PodUID && m.PodIP == ev.PodIP && slices.Equal(m.PodIPv6, ev.PodIPv6) {
			return false, TransitionResult{Accepted: true}
		}
		oldPodIP := m.PodIP
		m.PodUID = ev.PodUID
		m.ReservedPodName = ""
		m.ReservedGen = 0
		m.ReservedAtUnix = 0
		if ev.PodName != "" {
			m.PodName = ev.PodName
		}
		if ev.NodeName != "" {
			m.NodeName = ev.NodeName
		}
		m.PodIP = ev.PodIP
		m.PodIPv6 = cloneNonEmptyStrings(ev.PodIPv6)
		removeStaleIP(rec, ev.PodIP)
		if oldPodIP != "" && oldPodIP != ev.PodIP {
			addStaleIP(rec, oldPodIP)
		}
		m.State = MemberRestored
		m.MappedRev = 0
		m.OpenRev = 0
		if (m.SnapshotGen != rec.Gen || m.SnapshotID == "") && strings.TrimSpace(ev.SnapshotID) != "" {
			m.SnapshotID = strings.TrimSpace(ev.SnapshotID)
			m.SnapshotBucket = strings.TrimSpace(ev.SnapshotBucket)
			m.SnapshotGen = rec.Gen
		}
		m.Detail = TruncateText(ev.Detail, MaxDetailBytesForSize(rec.Size))
		rec.Rev++
		if rec.Phase == PhaseResuming {
			rec.OpenFencePending = false
			rec.ResumeMapRev = rec.Rev
			rec.ResumeDeadlineUnix = now.Add(ev.ResumeTimeout).Unix()
			return true, TransitionResult{Accepted: true, NeedsFanOut: true}
		}
		if completed, needsRoster := maybeCompleteCutting(rec, now, ev.ResumeTimeout, ev.SuspendedRetention, ev.AssemblyTimeout, ev.DeferSuspendedResume); completed {
			return true, TransitionResult{Accepted: true, NeedsFanOut: true, NeedsRosterValidation: needsRoster}
		}
		if rec.Phase == PhaseEscalating && allMembersAtLeast(rec, MemberCommitted) {
			enterSuspended(rec, now, ev.SuspendedRetention, ev.AssemblyTimeout)
			rec.CutDeadlineUnix = 0
			rec.EscalationSuspended = true
			rec.HoldDeadlineUnix = 0
			markManifestDirty(rec)
			if allMembersAtLeast(rec, MemberRestored) {
				if ev.DeferSuspendedResume {
					rec.RestoreGo = true
					return true, TransitionResult{Accepted: true, NeedsFanOut: true, NeedsRosterValidation: true}
				}
				enterResuming(rec, now, ev.ResumeTimeout)
				return true, TransitionResult{Accepted: true, NeedsFanOut: true}
			}
			if allMembersAtLeast(rec, MemberStaged) {
				rec.RestoreGo = true
			}
			return true, TransitionResult{Accepted: true, NeedsFanOut: true}
		}
		if rec.Phase == PhaseHoldM1 && allVictimsAtLeast(rec, MemberRestored) && allSurvivorsLive(rec) {
			enterResuming(rec, now, ev.ResumeTimeout)
			return true, TransitionResult{Accepted: true, NeedsFanOut: true}
		}
		if rec.Phase == PhaseSuspended {
			if allMembersAtLeast(rec, MemberRestored) {
				if ev.DeferSuspendedResume {
					rec.RestoreGo = true
					return true, TransitionResult{Accepted: true, NeedsFanOut: false, NeedsRosterValidation: true}
				}
				enterResuming(rec, now, ev.ResumeTimeout)
				return true, TransitionResult{Accepted: true, NeedsFanOut: true}
			}
			if !rec.RestoreGo && allMembersAtLeast(rec, MemberStaged) {
				rec.RestoreGo = true
				return true, TransitionResult{Accepted: true, NeedsFanOut: true}
			}
			return true, TransitionResult{Accepted: true, NeedsFanOut: false}
		}
		needsFanOut := rec.Phase == PhaseHoldM1 || (rec.Phase == PhaseCutting && rec.CutMode != ModeFullGang)
		return true, TransitionResult{Accepted: true, NeedsFanOut: needsFanOut}

	case MemberMapped:
		if rec.Phase != PhaseResuming {
			return false, TransitionResult{Accepted: true}
		}
		if ev.Rev < rec.ResumeMapRev {
			return false, TransitionResult{Accepted: true, Reason: "waiting for current map revision"}
		}
		if m.State == MemberMapped && m.MappedRev >= rec.ResumeMapRev {
			return false, TransitionResult{Accepted: true, NeedsOpenFence: rec.OpenFencePending && !rec.ClaimFenced}
		}
		if memberStateOrder[m.State] >= memberStateOrder[MemberOpen] && m.OpenRev >= rec.ResumeOpenRev && rec.ResumeOpenRev > 0 {
			return false, TransitionResult{Accepted: true}
		}
		m.State = MemberMapped
		m.MappedRev = ev.Rev
		rec.Rev++
		if rec.ResumeOpenRev == 0 && allMembersMappedAt(rec, rec.ResumeMapRev) {
			if rec.ClaimFenced {
				return true, TransitionResult{Accepted: true, Reason: ErrMsgClaimFenced}
			}
			if (ev.RequireOpeningFence || rec.HasActiveClaim()) && rec.RequiresOpeningFence() {
				rec.OpenFencePending = true
				return true, TransitionResult{Accepted: true, NeedsOpenFence: true}
			}
			rec.OpenFencePending = false
			rec.RestoreGo = false
			rec.ResumeOpenRev = rec.Rev
			rec.OpenDispatchedAtUnixMs = now.UnixMilli()
			return true, TransitionResult{Accepted: true, NeedsFanOut: true}
		}
		return true, TransitionResult{Accepted: true}

	case MemberOpen:
		if rec.Phase != PhaseResuming {
			return false, TransitionResult{Accepted: true}
		}
		if rec.ResumeOpenRev == 0 || ev.Rev < rec.ResumeOpenRev {
			return false, TransitionResult{Accepted: true, Reason: "waiting for open revision"}
		}
		if m.State == MemberOpen && m.OpenRev >= rec.ResumeOpenRev {
			return false, TransitionResult{Accepted: true}
		}
		m.State = MemberOpen
		m.OpenRev = ev.Rev
		rec.Rev++
		if allMembersOpenAt(rec, rec.ResumeOpenRev) {
			rec.Phase = PhaseRunning
			rec.CutMode = ""
			rec.CutTimeoutSec = 0
			rec.Target = 0
			rec.TargetSet = false
			rec.ResumeMapRev = 0
			rec.ResumeOpenRev = 0
			rec.OpenDispatchedAtUnixMs = 0
			rec.RestoreGo = false
			rec.ResumeRetries = 0
			rec.OpenFencePending = false
			rec.HoldDeadlineUnix = 0
			rec.BindDeadlineUnix = 0
			rec.SuspendedDeadlineUnix = 0
			rec.CutHoldTimeoutSec = 0
			rec.BindTimeoutSec = 0
			rec.ResumeDeadlineUnix = 0
			clearAssemblyClock(rec)
			rec.EscalationSuspended = false
			rec.PreemptedIndexes = nil
			rec.StaleIPs = nil
			rec.LastReason = "resumed"
			if rec.ManifestWritten && rec.ManifestGen == rec.Gen {
				if rec.ClaimOpening || rec.HasActiveClaim() {
					rec.ClaimOpenedGen = rec.Gen
				}
				rec.ManifestTombstone = true
				rec.ManifestDirty = false
			} else if !rec.ManifestTombstone {
				rec.ClearClaim()
			}
			for i := 0; i < rec.Size; i++ {
				mi := rec.Members[i]
				mi.Victim = false
				mi.State = MemberReady
				mi.MappedRev = 0
				mi.OpenRev = 0
				mi.StagedAtUnix = 0
				mi.PriorSnapshotID = ""
			}
			return true, TransitionResult{Accepted: true, NeedsFanOut: true}
		}
		return true, TransitionResult{Accepted: true}

	case MemberFailed:
		if rec.ClaimFenced || rec.ClaimReleasePending {
			return false, TransitionResult{Accepted: true, Reason: ErrMsgClaimFenced}
		}
		if rec.HasActiveClaim() && rec.ClaimEpoch > 0 && ev.ClaimEpoch != rec.ClaimEpoch && (rec.Phase != PhaseRunning || ev.ClaimEpoch > 0) {
			return false, TransitionResult{Reason: ErrMsgClaimFenced}
		}
		detailCap := MaxDetailBytesForSize(rec.Size)
		detail := TruncateText(ev.Detail, detailCap)
		if detail == "" {
			detail = TruncateText(fmt.Sprintf("member %d reported failure", ev.Index), detailCap)
		}
		switch rec.Phase {
		case PhaseRunning:
			if ev.MidstreamBlocked {
				m.State = MemberFailed
				m.Detail = detail
				enterAborting(rec, fmt.Sprintf("member %d midstream TCP traffic blocked: %s", ev.Index, detail), now, ev.AbortGrace)
				return true, TransitionResult{Accepted: true, NeedsFanOut: true, Reason: rec.LastReason}
			}
			return false, TransitionResult{Accepted: true}
		case PhaseQuiescing:
			rollbackToRunning(rec, detail)
			return true, TransitionResult{Accepted: true, RolledBack: true, NeedsFanOut: true, Reason: detail}
		case PhaseCutting:
			if m.Victim && ev.SnapshotStillValid && hasCommittedGenSnapshot(rec, m) {
				if IsActiveRestoringMemberState(m.State) && ev.PodUID != "" && m.PodUID != "" && m.PodUID != ev.PodUID {
					return false, TransitionResult{Accepted: true}
				}
				resetCommittedMemberBinding(rec, m, detail)
				rec.Rev++
				return true, TransitionResult{Accepted: true, NeedsFanOut: rec.CutMode != ModeFullGang, Reason: detail}
			}
			// A failed uncommitted victim capture cannot be repaired by capturing survivors; abort the generation.
			m.State = MemberFailed
			m.Detail = detail
			enterAborting(rec, fmt.Sprintf("member %d capture failed: %s", ev.Index, detail), now, ev.AbortGrace)
			return true, TransitionResult{Accepted: true, NeedsFanOut: true, Reason: rec.LastReason}
		case PhaseHoldM1:
			if m.Victim && ev.SnapshotStillValid && hasCommittedGenSnapshot(rec, m) {
				if IsActiveRestoringMemberState(m.State) && ev.PodUID != "" && m.PodUID != "" && m.PodUID != ev.PodUID {
					return false, TransitionResult{Accepted: true}
				}
				if ev.WaitTimeout && isCommittedMemberBindingCleared(m) {
					return false, TransitionResult{Accepted: true}
				}
				resetCommittedMemberBinding(rec, m, detail)
				if ev.WaitTimeout {
					rec.Rev++
					return true, TransitionResult{Accepted: true, NeedsFanOut: true, Reason: detail}
				}
				enterEscalatingWithDeadline(rec, fmt.Sprintf("victim %d restore failed (snapshot valid): %s", ev.Index, detail), resolveEventCutDeadline(ev, now))
				return true, TransitionResult{Accepted: true, NeedsFanOut: true, Reason: rec.LastReason}
			}
			m.State = MemberFailed
			m.Detail = detail
			enterAborting(rec, fmt.Sprintf("member %d failed in hold: %s", ev.Index, detail), now, ev.AbortGrace)
			return true, TransitionResult{Accepted: true, NeedsFanOut: true, Reason: rec.LastReason}
		case PhaseEscalating:
			if m.Victim && ev.SnapshotStillValid && hasCommittedGenSnapshot(rec, m) {
				if IsActiveRestoringMemberState(m.State) && ev.PodUID != "" && m.PodUID != "" && m.PodUID != ev.PodUID {
					return false, TransitionResult{Accepted: true}
				}
				resetCommittedMemberBinding(rec, m, detail)
				rec.Rev++
				return true, TransitionResult{Accepted: true, NeedsFanOut: false, Reason: detail}
			}
			m.State = MemberFailed
			m.Detail = detail
			enterAborting(rec, fmt.Sprintf("member %d failed during escalation: %s", ev.Index, detail), now, ev.AbortGrace)
			return true, TransitionResult{Accepted: true, NeedsFanOut: true, Reason: rec.LastReason}
		case PhaseSuspended:
			if ev.WaitTimeout && (m.State == MemberRestored || m.State == MemberStaged) {
				if ev.PodUID != "" && m.PodUID != "" && m.PodUID != ev.PodUID {
					return false, TransitionResult{Accepted: true}
				}
				// Nothing ran after restore, so the snapshot of this generation remains valid.
				m.PodUID = ""
				m.PodIP = ""
				m.PodIPv6 = nil
				m.NodeName = ""
				m.StagedAtUnix = 0
				m.State = MemberCommitted
				m.ReservedPodName = ""
				m.ReservedGen = 0
				m.ReservedAtUnix = 0
				m.Detail = detail
				rec.Rev++
				return true, TransitionResult{Accepted: true, NeedsFanOut: false, Reason: detail}
			}
			if ev.SnapshotStillValid {
				if ev.PodUID != "" && m.PodUID != "" && m.PodUID != ev.PodUID {
					return false, TransitionResult{Accepted: true}
				}
				// Retryable pre-restore refusal (such as a 0-GPU cpu-features reschedule) leaves
				// the committed snapshot intact; clear the failed Pod binding and await replacement.
				m.PodUID = ""
				m.StagedAtUnix = 0
				m.State = MemberCommitted
				m.ReservedPodName = ""
				m.ReservedGen = 0
				m.ReservedAtUnix = 0
				m.Detail = detail
				rec.Rev++
				return true, TransitionResult{Accepted: true, NeedsFanOut: false, Reason: detail}
			}
			m.State = MemberFailed
			m.Detail = detail
			enterAborting(rec, fmt.Sprintf("member %d failed while suspended: %s", ev.Index, detail), now, ev.AbortGrace)
			return true, TransitionResult{Accepted: true, NeedsFanOut: true, Reason: rec.LastReason}
		case PhaseResuming:
			if (ev.SnapshotStillValid || ev.WaitTimeout) && rec.ResumeOpenRev == 0 {
				if ev.PodUID != "" && m.PodUID != "" && m.PodUID != ev.PodUID {
					return false, TransitionResult{Accepted: true}
				}
				if tryRecoverPreOpenResume(rec, ev.Index, fmt.Sprintf("member %d failed before resume open (snapshot valid): %s", ev.Index, detail), now, ev) {
					m.Detail = detail
					return true, TransitionResult{Accepted: true, NeedsFanOut: true, ResumeRecovered: true, Reason: rec.LastReason}
				}
			}
			m.State = MemberFailed
			m.Detail = detail
			enterAborting(rec, fmt.Sprintf("member %d failed during resume: %s", ev.Index, detail), now, ev.AbortGrace)
			return true, TransitionResult{Accepted: true, NeedsFanOut: true, Reason: rec.LastReason}
		default:
			return false, TransitionResult{Accepted: true}
		}
	default:
		return false, TransitionResult{Reason: fmt.Sprintf("unknown member state %q", ev.State)}
	}
}

// ReclaimDeadSuspendedRestored resets a verified-dead MemberRestored or MemberStaged slot back to
// MemberCommitted in PhaseSuspended, keeping PodName for diagnostics while clearing the dead Pod
// binding and reservation.
func ReclaimDeadSuspendedRestored(rec *Record, idx int, expectedPodUID, detail string) bool {
	if rec == nil || rec.Phase != PhaseSuspended || idx < 0 || idx >= rec.Size {
		return false
	}
	m := rec.Members[idx]
	if m == nil || (m.State != MemberRestored && m.State != MemberStaged) || m.PodUID == "" || m.PodUID != expectedPodUID ||
		m.SnapshotGen != rec.Gen || strings.TrimSpace(m.SnapshotID) == "" {
		return false
	}
	m.PodUID = ""
	m.PodIP = ""
	m.PodIPv6 = nil
	m.NodeName = ""
	m.StagedAtUnix = 0
	m.State = MemberCommitted
	m.ReservedPodName = ""
	m.ReservedGen = 0
	m.ReservedAtUnix = 0
	m.Detail = TruncateText(detail, MaxDetailBytesForSize(rec.Size))
	rec.Rev++
	SyncDirectiveRevs(rec)
	return true
}

// AllMembersRestored reports whether every member in rec is at least MemberRestored (and not failed).
func AllMembersRestored(rec *Record) bool {
	if rec == nil || rec.Size <= 0 || rec.Members == nil {
		return false
	}
	return allMembersAtLeast(rec, MemberRestored)
}

// StripHealthyMemberDetails clears Detail on all non-failed members and returns bytes removed.
func StripHealthyMemberDetails(rec *Record) int {
	if rec == nil || rec.Members == nil {
		return 0
	}
	freed := 0
	for _, m := range rec.Members {
		if m != nil && m.State != MemberFailed && m.Detail != "" {
			freed += len(m.Detail)
			m.Detail = ""
		}
	}
	return freed
}

func advanceConfirmRoster(rec *Record, ev Event, now time.Time) (bool, TransitionResult) {
	if rec.Phase != PhaseSuspended {
		return false, TransitionResult{Reason: "gang is not suspended"}
	}
	if rec.ClaimFenced {
		return false, TransitionResult{Reason: ErrMsgClaimFenced}
	}
	if ev.Gen != 0 && ev.Gen != rec.Gen {
		return false, TransitionResult{StaleGen: true, Reason: "stale roster generation"}
	}
	if ev.Rev != 0 && ev.Rev != rec.Rev {
		return false, TransitionResult{Reason: "stale roster revision"}
	}
	if !allMembersAtLeast(rec, MemberRestored) || !allMembersHaveIP(rec) {
		return false, TransitionResult{Reason: "not all members restored with Pod IP"}
	}
	enterResuming(rec, now, ev.ResumeTimeout)
	return true, TransitionResult{Accepted: true, NeedsFanOut: true}
}

func advanceRestoreGo(rec *Record, ev Event) (bool, TransitionResult) {
	if rec.Phase != PhaseSuspended {
		return false, TransitionResult{Accepted: true}
	}
	if rec.ClaimFenced {
		return false, TransitionResult{Reason: ErrMsgClaimFenced}
	}
	if ev.Gen != 0 && ev.Gen != rec.Gen {
		return false, TransitionResult{StaleGen: true, Reason: "stale generation"}
	}
	if ev.Rev != rec.Rev {
		return false, TransitionResult{Reason: "stale restore-go revision"}
	}
	if rec.RestoreGo {
		return false, TransitionResult{Accepted: true}
	}
	hasStagedOrRestored := false
	for i := 0; i < rec.Size; i++ {
		if mi := rec.Members[i]; mi != nil && mi.State != MemberFailed && memberStateOrder[mi.State] >= memberStateOrder[MemberStaged] {
			hasStagedOrRestored = true
			break
		}
	}
	if !hasStagedOrRestored {
		return false, TransitionResult{Reason: "no staged or restored member"}
	}
	rec.RestoreGo = true
	rec.Rev++
	return true, TransitionResult{Accepted: true, NeedsFanOut: true, Reason: TruncateText(ev.Reason, MaxDetailBytes)}
}

func advanceConfirmOpenFence(rec *Record, ev Event, now time.Time) (bool, TransitionResult) {
	if ev.Gen != 0 && ev.Gen != rec.Gen {
		return false, TransitionResult{StaleGen: true, Reason: "stale generation"}
	}
	if rec.Phase != PhaseResuming || rec.ResumeOpenRev > 0 {
		return false, TransitionResult{Reason: "gang is not awaiting resume open"}
	}
	if rec.ClaimFenced {
		return false, TransitionResult{Reason: ErrMsgClaimFenced}
	}
	if !allMembersMappedAt(rec, rec.ResumeMapRev) {
		return false, TransitionResult{Reason: "not all members mapped at current map revision"}
	}
	rt := ev.ResumeTimeout
	if rt <= 0 {
		rt = ResumeTimeoutForSize(rec.Size)
	}
	rec.ClaimOpening = true
	rec.ClaimOpenedGen = rec.Gen
	rec.OpenFencePending = false
	rec.RestoreGo = false
	rec.ResumeDeadlineUnix = max(rec.ResumeDeadlineUnix, now.Add(rt).Unix())
	rec.Rev++
	rec.ResumeOpenRev = rec.Rev
	rec.OpenDispatchedAtUnixMs = now.UnixMilli()
	return true, TransitionResult{Accepted: true, NeedsFanOut: true}
}

func advanceTick(rec *Record, ev Event, now time.Time) (bool, TransitionResult) {
	nowUnix := now.Unix()
	changed := false
	if rec.DegradedUntilUnix > 0 && nowUnix >= rec.DegradedUntilUnix {
		rec.DegradedUntilUnix = 0
		rec.Rev++
		changed = true
	}
	switch rec.Phase {
	case PhaseForming:
		if rec.FormingDeadlineUnix > 0 && nowUnix >= rec.FormingDeadlineUnix && !rec.FormingWarned {
			rec.FormingWarned = true
			rec.Rev++
			return true, TransitionResult{Accepted: true, FormingTimedOut: true, Reason: "gang remained in Forming past deadline"}
		}
	case PhaseQuiescing:
		if rec.AlignDeadlineUnix > 0 && nowUnix >= rec.AlignDeadlineUnix {
			rollbackToRunning(rec, "align deadline expired")
			return true, TransitionResult{Accepted: true, RolledBack: true, NeedsFanOut: true, Reason: rec.LastReason}
		}
	case PhaseCutting, PhaseEscalating:
		if rec.CutDeadlineUnix > 0 && nowUnix >= rec.CutDeadlineUnix {
			enterAborting(rec, fmt.Sprintf("%s deadline expired", strings.ToLower(string(rec.Phase))), now, ev.AbortGrace)
			return true, TransitionResult{Accepted: true, NeedsFanOut: true, Reason: rec.LastReason}
		}
	case PhaseHoldM1:
		if rec.HoldDeadlineUnix > 0 && nowUnix >= rec.HoldDeadlineUnix {
			enterEscalatingWithDeadline(rec, "hold deadline expired", resolveEventCutDeadline(ev, now))
			return true, TransitionResult{Accepted: true, NeedsFanOut: true, Reason: rec.LastReason}
		}
		if rec.BindDeadlineUnix > 0 && nowUnix >= rec.BindDeadlineUnix && ev.HoldReplacementUnbound {
			enterEscalatingWithDeadline(rec, "hold replacement bind deadline expired", resolveEventCutDeadline(ev, now))
			return true, TransitionResult{Accepted: true, NeedsFanOut: true, Reason: rec.LastReason}
		}
		if rec.ResumeRetries > 0 && allVictimsAtLeast(rec, MemberRestored) && allSurvivorsLive(rec) {
			enterResuming(rec, now, ev.ResumeTimeout)
			return true, TransitionResult{Accepted: true, NeedsFanOut: true}
		}
	case PhaseSuspended:
		deadline := rec.AssemblyDeadlineUnix
		if deadline <= 0 && rec.AssemblyStartedAtUnix > 0 {
			deadline = rec.AssemblyStartedAtUnix + int64(ev.AssemblyTimeout/time.Second)
		}
		if deadline > 0 && nowUnix >= deadline && !rec.AssemblyTimedOut {
			rec.AssemblyTimedOut = true
			rec.AssemblyWarned = true
			needsRelease := rec.HasActiveClaim() && !rec.ClaimOpening
			needsFanOut := false
			if needsRelease {
				rec.ClaimReleasePending = true
				rec.ClaimFenced = true
				rec.RestoreGo = false
				rec.OpenFencePending = false
				rec.ManifestDirty = false
				needsFanOut = true
			}
			rec.Rev++
			return true, TransitionResult{
				Accepted:          true,
				NeedsFanOut:       needsFanOut,
				AssemblyTimedOut:  true,
				NeedsClaimRelease: needsRelease,
				Reason:            "gang destination assembly deadline expired",
			}
		}
		if rec.AssemblyStartedAtUnix > 0 && nowUnix >= rec.AssemblyStartedAtUnix+int64(ev.AssemblyWarnAfter/time.Second) && !rec.AssemblyWarned {
			rec.AssemblyWarned = true
			rec.Rev++
			return true, TransitionResult{
				Accepted:       true,
				AssemblyWarned: true,
				Reason:         "gang destination assembly stalled",
			}
		}
	case PhaseResuming:
		if rec.ClaimFenced || rec.ClaimReleasePending {
			break
		}
		if rec.ResumeDeadlineUnix > 0 && nowUnix >= rec.ResumeDeadlineUnix {
			if rec.OpenFencePending && rec.ResumeOpenRev == 0 {
				bound := minCutDeadline(rec.SuspendedDeadlineUnix, rec.HoldDeadlineUnix)
				if bound <= 0 || nowUnix < bound {
					nextDL := now.Add(ev.ResumeTimeout).Unix()
					if bound > 0 && nextDL > bound {
						nextDL = bound
					}
					rec.ResumeDeadlineUnix = nextDL
					rec.Rev++
					return true, TransitionResult{
						Accepted:         true,
						NeedsOpenFence:   true,
						OpenFenceDelayed: true,
						Reason:           "waiting for cross-cluster opening fence persistence",
					}
				}
				if tryRecoverPreOpenResume(rec, -1, "resume opening fence deadline expired", now, ev) {
					return true, TransitionResult{Accepted: true, NeedsFanOut: true, ResumeRecovered: true, Reason: rec.LastReason}
				}
				enterAborting(rec, "resume opening fence deadline expired", now, ev.AbortGrace)
				return true, TransitionResult{Accepted: true, NeedsFanOut: true, Reason: rec.LastReason}
			}
			if tryRecoverPreOpenResume(rec, -1, "resume ack deadline expired before open", now, ev) {
				return true, TransitionResult{Accepted: true, NeedsFanOut: true, ResumeRecovered: true, Reason: rec.LastReason}
			}
			enterAborting(rec, "resume ack deadline expired", now, ev.AbortGrace)
			return true, TransitionResult{Accepted: true, NeedsFanOut: true, Reason: rec.LastReason}
		}
	case PhaseAborting:
		if rec.AbortDeadlineUnix == 0 || nowUnix >= rec.AbortDeadlineUnix {
			resetToForming(rec, rec.LastReason, now, ev.FormingTimeout)
			return true, TransitionResult{Accepted: true, NeedsFanOut: true, Reason: rec.LastReason}
		}
	}
	return changed, TransitionResult{Accepted: true}
}

func advanceRootState(rec *Record, ev Event, now time.Time) (bool, TransitionResult) {
	disrupted := ev.Root.Suspended || ev.Root.Evicted || ev.Root.Deleted
	if !disrupted {
		return false, TransitionResult{Accepted: true}
	}
	switch rec.Phase {
	case PhaseHoldM1:
		enterEscalatingWithDeadline(rec, "root workload suspended, evicted, or deleted during hold", resolveEventCutDeadline(ev, now))
		return true, TransitionResult{Accepted: true, NeedsFanOut: true, Reason: rec.LastReason}
	case PhaseQuiescing:
		if rec.CutMode != ModeFullGang {
			rec.CutMode = ModeFullGang
			capturePreemptedBeforeFullGang(rec)
			markAllVictims(rec)
			rec.Rev++
			return true, TransitionResult{Accepted: true, NeedsFanOut: true}
		}
	case PhaseCutting:
		if rec.CutMode != ModeFullGang {
			newDL := minCutDeadline(rec.CutDeadlineUnix, resolveEventCutDeadline(ev, now))
			enterEscalatingWithDeadline(rec, "root workload suspended, evicted, or deleted during cutting", newDL)
			return true, TransitionResult{Accepted: true, NeedsFanOut: true, Reason: rec.LastReason}
		}
	}
	return false, TransitionResult{Accepted: true}
}

// ChooseCutMode selects ModeSurvivorHold or ModeFullGang per the locked auto-mode rule:
// auto picks survivor-hold when survivorHold is allowed, at least 1 member survives, and
// disrupted == 1 or disrupted*2 < size.
func ChooseCutMode(mode string, survivorHold bool, size, disrupted int, forceFullGang bool) string {
	survived := size - disrupted
	if forceFullGang || !survivorHold || mode == ModeFullGang || survived < 1 {
		return ModeFullGang
	}
	if mode == ModeSurvivorHold {
		return ModeSurvivorHold
	}
	if disrupted == 1 || disrupted*2 < size {
		return ModeSurvivorHold
	}
	return ModeFullGang
}

type directivePhaseSpec struct {
	gate                   string
	target                 uint64
	restoreGo              bool
	claimFenced            bool
	claimEpoch             uint64
	deadlineUnix           int64
	reason                 string
	openDispatchedAtUnixMs int64
	includePeers           bool
	plug                   bool
	includeStale           bool
}

func computeDirectivePhaseSpec(rec *Record) directivePhaseSpec {
	ps := directivePhaseSpec{
		gate:        GateOpen,
		claimFenced: rec.ClaimFenced && rec.ResumeOpenRev == 0,
	}
	if rec.HasActiveClaim() && (rec.Phase == PhaseSuspended || rec.Phase == PhaseResuming || rec.Phase == PhaseHoldM1 || rec.Phase == PhaseEscalating) {
		ps.claimEpoch = rec.ClaimEpoch
	}
	switch rec.Phase {
	case PhaseForming:
		ps.gate = GateOpen
	case PhaseRunning:
		ps.gate = GateOpen
		ps.reason = rec.LastReason
		ps.includePeers = true
	case PhaseQuiescing:
		if rec.TargetSet {
			ps.gate = GateTarget
			ps.target = rec.Target
		} else {
			ps.gate = GateHold
		}
		ps.deadlineUnix = rec.AlignDeadlineUnix
		ps.includePeers = true
	case PhaseCutting:
		ps.gate = GateHold
		ps.target = rec.Target
		ps.restoreGo = rec.CutMode != ModeFullGang && !rec.ClaimFenced
		ps.deadlineUnix = rec.CutDeadlineUnix
		ps.includePeers = true
		ps.plug = true
		ps.includeStale = true
	case PhaseHoldM1:
		ps.gate = GateHold
		ps.target = rec.Target
		ps.restoreGo = !rec.ClaimFenced
		ps.deadlineUnix = rec.HoldDeadlineUnix
		ps.includePeers = true
		ps.plug = true
		ps.includeStale = true
	case PhaseEscalating:
		ps.gate = GateHold
		ps.target = rec.Target
		ps.deadlineUnix = rec.CutDeadlineUnix
		ps.includePeers = true
		ps.plug = true
		ps.includeStale = true
	case PhaseSuspended:
		ps.gate = GateHold
		ps.target = rec.Target
		ps.restoreGo = rec.RestoreGo && !rec.ClaimFenced
	case PhaseResuming:
		ps.target = rec.Target
		ps.restoreGo = !rec.ClaimFenced && rec.ResumeOpenRev == 0
		ps.deadlineUnix = rec.ResumeDeadlineUnix
		ps.includePeers = true
		if rec.ResumeOpenRev > 0 {
			ps.gate = GateOpen
			ps.openDispatchedAtUnixMs = rec.OpenDispatchedAtUnixMs
		} else {
			ps.gate = GateHold
			ps.plug = true
			ps.includeStale = true
		}
	case PhaseAborting:
		ps.gate = GateOpen
		ps.deadlineUnix = rec.AbortDeadlineUnix
		ps.includePeers = true
	}
	return ps
}

func memberDirectiveCapture(phase Phase, self *MemberRecord) bool {
	if self == nil {
		return false
	}
	switch phase {
	case PhaseCutting:
		return self.Victim && memberStateOrder[self.State] < memberStateOrder[MemberCommitted]
	case PhaseEscalating:
		return memberStateOrder[self.State] < memberStateOrder[MemberCommitted]
	default:
		return false
	}
}

func appendHashStr(buf []byte, s string) []byte {
	buf = binary.BigEndian.AppendUint32(buf, uint32(len(s)))
	return append(buf, s...)
}

func appendHashBool(buf []byte, b bool) []byte {
	if b {
		return append(buf, 1)
	}
	return append(buf, 0)
}

func xorDigest32(dst *[32]byte, src [32]byte) {
	for i := range dst {
		dst[i] ^= src[i]
	}
}

func directiveBaseDigest(rec *Record, cidr netip.Prefix, ps directivePhaseSpec, buf []byte) [32]byte {
	buf = buf[:0]
	buf = binary.BigEndian.AppendUint32(buf, DirectiveVersion)
	buf = appendHashStr(buf, rec.ID)
	buf = appendHashStr(buf, rec.WKey)
	buf = binary.BigEndian.AppendUint64(buf, rec.Gen)
	buf = appendHashStr(buf, string(rec.Phase))
	buf = binary.BigEndian.AppendUint32(buf, uint32(rec.Size))
	buf = appendHashStr(buf, cidr.String())
	buf = appendHashStr(buf, ps.gate)
	buf = binary.BigEndian.AppendUint64(buf, ps.target)
	buf = appendHashBool(buf, ps.restoreGo)
	buf = appendHashBool(buf, ps.claimFenced)
	buf = binary.BigEndian.AppendUint64(buf, ps.claimEpoch)
	buf = binary.BigEndian.AppendUint64(buf, uint64(rec.EffectiveHoldTimeout()/time.Second))
	buf = binary.BigEndian.AppendUint64(buf, uint64(rec.EffectiveRestoreBarrierTimeout()/time.Second))
	hashDeadline := ps.deadlineUnix
	if rec.Phase == PhaseResuming && rec.ResumeOpenRev == 0 {
		// Extending ResumeDeadlineUnix while OpenFencePending must not bump
		// DirectiveRev and trigger redundant peer remaps; real remaps bump ResumeMapRev.
		hashDeadline = 0
	}
	buf = binary.BigEndian.AppendUint64(buf, uint64(hashDeadline))
	buf = appendHashStr(buf, ps.reason)
	buf = appendHashBool(buf, rec.AllowSilentGPU)
	buf = appendHashBool(buf, rec.DeferredResume)
	buf = binary.BigEndian.AppendUint64(buf, uint64(ps.openDispatchedAtUnixMs))
	buf = appendHashBool(buf, ps.includePeers)
	buf = appendHashBool(buf, ps.plug)
	buf = appendHashBool(buf, ps.includeStale)
	// Keep barrier tokens inside semantic equality so every new map/open barrier forces fresh acks.
	buf = binary.BigEndian.AppendUint64(buf, rec.ResumeMapRev)
	buf = binary.BigEndian.AppendUint64(buf, rec.ResumeOpenRev)
	return sha256.Sum256(buf)
}

func directivePeerDigest(idx int, m *MemberRecord, buf []byte) [32]byte {
	buf = buf[:0]
	buf = binary.BigEndian.AppendUint32(buf, uint32(idx))
	buf = appendHashStr(buf, m.PodIP)
	buf = binary.BigEndian.AppendUint32(buf, uint32(len(m.PodIPv6)))
	for _, ip6 := range m.PodIPv6 {
		buf = appendHashStr(buf, ip6)
	}
	return sha256.Sum256(buf)
}

func directiveMemberHashHex(base [32]byte, idx int, vip netip.Addr, capture bool, peerXOR, staleXOR [32]byte, out *[32]byte) {
	var raw [32 + 4 + 4 + 1 + 32 + 32]byte
	off := copy(raw[:], base[:])
	binary.BigEndian.PutUint32(raw[off:], uint32(idx))
	off += 4
	v4 := vip.As4()
	off += copy(raw[off:], v4[:])
	if capture {
		raw[off] = 1
	}
	off++
	off += copy(raw[off:], peerXOR[:])
	copy(raw[off:], staleXOR[:])
	sum := sha256.Sum256(raw[:])
	hex.Encode(out[:], sum[:16])
}

// SyncDirectiveRevs updates each member's DirectiveRev and DirectiveHash in O(N) time,
// bumping DirectiveRev only when that member's semantic directive payload (including
// ResumeMapRev and ResumeOpenRev barrier tokens) changes.
func SyncDirectiveRevs(rec *Record) bool {
	if rec == nil || rec.Size <= 0 || rec.Members == nil {
		return false
	}
	cidr, err := ParseVIPCIDR(rec.VIPCIDR)
	if err != nil {
		return false
	}
	ps := computeDirectivePhaseSpec(rec)
	buf := make([]byte, 0, 256)
	base := directiveBaseDigest(rec, cidr, ps, buf)

	var peerAll [32]byte
	var peerDigests [][32]byte
	if ps.includePeers {
		peerDigests = make([][32]byte, rec.Size)
		for i := 0; i < rec.Size; i++ {
			m := rec.Members[i]
			if m == nil || strings.TrimSpace(m.PodIP) == "" {
				continue
			}
			d := directivePeerDigest(i, m, buf)
			peerDigests[i] = d
			xorDigest32(&peerAll, d)
		}
	}

	var staleAll [32]byte
	var staleDigests map[string][32]byte
	if ps.includeStale && len(rec.StaleIPs) > 0 {
		staleDigests = make(map[string][32]byte, len(rec.StaleIPs))
		for _, ip := range rec.StaleIPs {
			if ip == "" {
				continue
			}
			if _, seen := staleDigests[ip]; seen {
				continue
			}
			d := sha256.Sum256([]byte(ip))
			staleDigests[ip] = d
			xorDigest32(&staleAll, d)
		}
	}

	if rec.Rev == 0 {
		rec.Rev = 1
	}
	targetRev := rec.Rev
	for i := 0; i < rec.Size; i++ {
		if m := rec.Members[i]; m != nil && m.DirectiveRev > targetRev {
			targetRev = m.DirectiveRev
		}
	}
	changed := false
	var hexBuf [32]byte
	for i := 0; i < rec.Size; i++ {
		m := rec.Members[i]
		if m == nil {
			continue
		}
		vip, vErr := MemberVIP(cidr, i)
		if vErr != nil {
			continue
		}
		peerXOR := peerAll
		if ps.includePeers {
			xorDigest32(&peerXOR, peerDigests[i])
		}
		staleXOR := staleAll
		if ps.includeStale && m.PodIP != "" {
			if sd, ok := staleDigests[m.PodIP]; ok {
				xorDigest32(&staleXOR, sd)
			}
		}
		directiveMemberHashHex(base, i, vip, memberDirectiveCapture(rec.Phase, m), peerXOR, staleXOR, &hexBuf)
		if m.DirectiveRev > 0 && m.DirectiveHash == string(hexBuf[:]) {
			continue
		}
		nextRev := targetRev
		if nextRev <= m.DirectiveRev {
			nextRev = m.DirectiveRev + 1
		}
		m.DirectiveRev = nextRev
		m.DirectiveHash = string(hexBuf[:])
		if nextRev > rec.Rev {
			rec.Rev = nextRev
		}
		changed = true
	}
	return changed
}

func computeSingleDirectiveHash(rec *Record, cidr netip.Prefix, vip netip.Addr, index int, ps directivePhaseSpec, self *MemberRecord) [32]byte {
	buf := make([]byte, 0, 256)
	base := directiveBaseDigest(rec, cidr, ps, buf)
	var peerXOR [32]byte
	if ps.includePeers {
		for i := 0; i < rec.Size; i++ {
			if i == index {
				continue
			}
			m := rec.Members[i]
			if m == nil || strings.TrimSpace(m.PodIP) == "" {
				continue
			}
			xorDigest32(&peerXOR, directivePeerDigest(i, m, buf))
		}
	}
	var staleXOR [32]byte
	selfIP := ""
	if self != nil {
		selfIP = self.PodIP
	}
	if ps.includeStale && len(rec.StaleIPs) > 0 {
		for _, ip := range filteredStale(rec.StaleIPs, selfIP) {
			xorDigest32(&staleXOR, sha256.Sum256([]byte(ip)))
		}
	}
	var hexBuf [32]byte
	directiveMemberHashHex(base, index, vip, memberDirectiveCapture(rec.Phase, self), peerXOR, staleXOR, &hexBuf)
	return hexBuf
}

// DirectiveFor projects the authoritative gang Record into the caller's own Directive.
func DirectiveFor(rec *Record, index int) (Directive, error) {
	return directiveFor(rec, index, false)
}

// DirectiveForSynced projects rec into the caller's own Directive without
// recomputing the member's semantic hash. Callers must ensure SyncDirectiveRevs
// has already run on rec with no subsequent directive-affecting mutation.
func DirectiveForSynced(rec *Record, index int) (Directive, error) {
	return directiveFor(rec, index, true)
}

func directiveFor(rec *Record, index int, assumeSynced bool) (Directive, error) {
	if rec == nil {
		return Directive{}, fmt.Errorf("nil gang record")
	}
	if index < 0 || index >= rec.Size {
		return Directive{}, fmt.Errorf("index %d out of range [0,%d)", index, rec.Size)
	}
	cidr, err := ParseVIPCIDR(rec.VIPCIDR)
	if err != nil {
		return Directive{}, err
	}
	vip, err := MemberVIP(cidr, index)
	if err != nil {
		return Directive{}, err
	}
	ps := computeDirectivePhaseSpec(rec)
	self := rec.Members[index]
	selfIP := ""
	if self != nil {
		selfIP = self.PodIP
	}
	rev := rec.Rev
	if self != nil && self.DirectiveRev > 0 && self.DirectiveHash != "" {
		if assumeSynced {
			rev = self.DirectiveRev
		} else {
			curHash := computeSingleDirectiveHash(rec, cidr, vip, index, ps, self)
			if self.DirectiveHash == string(curHash[:]) {
				rev = self.DirectiveRev
			}
		}
	}
	peerCap := 0
	if ps.includePeers && rec.Size > 1 {
		peerCap = rec.Size - 1
	}
	d := Directive{
		V:                        DirectiveVersion,
		Gang:                     rec.ID,
		WKey:                     rec.WKey,
		Gen:                      rec.Gen,
		Rev:                      rev,
		Phase:                    rec.Phase,
		Index:                    index,
		Size:                     rec.Size,
		VIP:                      vip.String(),
		CIDR:                     cidr.String(),
		Gate:                     ps.gate,
		Target:                   ps.target,
		Capture:                  memberDirectiveCapture(rec.Phase, self),
		RestoreGo:                ps.restoreGo,
		ClaimFenced:              ps.claimFenced,
		ClaimEpoch:               ps.claimEpoch,
		HoldTimeoutSec:           int64(rec.EffectiveHoldTimeout() / time.Second),
		RestoreBarrierTimeoutSec: int64(rec.EffectiveRestoreBarrierTimeout() / time.Second),
		DeadlineUnix:             ps.deadlineUnix,
		Reason:                   ps.reason,
		AllowSilentGPU:           rec.AllowSilentGPU,
		DeferredResume:           rec.DeferredResume,
		OpenDispatchedAtUnixMs:   ps.openDispatchedAtUnixMs,
		Peers:                    make(map[string]PeerEntry, peerCap),
	}
	if ps.includePeers {
		populatePeers(rec, index, ps.plug, d.Peers)
	}
	if ps.includeStale {
		d.Stale = filteredStale(rec.StaleIPs, selfIP)
	}
	return d, nil
}

type directivePeerJSON struct {
	idx  int
	key  string
	frag string
}

type directiveStaleJSON struct {
	ip     string
	quoted string
}

// DirectiveBatch pre-encodes the shared, sorted peer and stale-IP JSON fragments
// for an immutable, already-synced Record snapshot so fan-out workers can emit
// per-member Directive JSON byte-identical to json.Marshal(DirectiveFor(rec, i))
// without repeating O(N) hashing, map allocation, or map-key sorting per member.
type DirectiveBatch struct {
	rec             *Record
	cidr            netip.Prefix
	cidrStr         string
	ps              directivePhaseSpec
	holdTimeoutSec  int64
	restoreBarSec   int64
	peers           []directivePeerJSON
	peersTotalBytes int
	stale           []directiveStaleJSON
	staleTotalBytes int
}

var (
	emptyDirectivePeers       = map[string]PeerEntry{}
	directiveEmptyPeersMarker = []byte(`,"peers":{}`)
)

// NewDirectiveBatch prepares a reusable JSON encoder for rec. Callers must run
// SyncDirectiveRevs(rec) beforehand and must not mutate rec while the batch is
// in use.
func NewDirectiveBatch(rec *Record) (*DirectiveBatch, error) {
	if rec == nil {
		return nil, fmt.Errorf("nil gang record")
	}
	if rec.Size < 0 {
		return nil, fmt.Errorf("invalid negative gang size %d", rec.Size)
	}
	cidr, err := ParseVIPCIDR(rec.VIPCIDR)
	if err != nil {
		return nil, err
	}
	ps := computeDirectivePhaseSpec(rec)
	b := &DirectiveBatch{
		rec:            rec,
		cidr:           cidr,
		cidrStr:        cidr.String(),
		ps:             ps,
		holdTimeoutSec: int64(rec.EffectiveHoldTimeout() / time.Second),
		restoreBarSec:  int64(rec.EffectiveRestoreBarrierTimeout() / time.Second),
	}
	if ps.includePeers {
		b.peers = make([]directivePeerJSON, 0, rec.Size)
		for i := 0; i < rec.Size; i++ {
			m := rec.Members[i]
			if m == nil || strings.TrimSpace(m.PodIP) == "" {
				continue
			}
			key := strconv.Itoa(i)
			entryBytes, mErr := json.Marshal(PeerEntry{IP: m.PodIP, IPv6: m.PodIPv6, Plug: ps.plug})
			if mErr != nil {
				return nil, mErr
			}
			frag := `"` + key + `":` + string(entryBytes)
			b.peers = append(b.peers, directivePeerJSON{idx: i, key: key, frag: frag})
			b.peersTotalBytes += len(frag) + 1
		}
		sort.Slice(b.peers, func(i, j int) bool {
			return b.peers[i].key < b.peers[j].key
		})
	}
	if ps.includeStale && len(rec.StaleIPs) > 0 {
		sorted := filteredStale(rec.StaleIPs, "")
		if len(sorted) > 0 {
			b.stale = make([]directiveStaleJSON, 0, len(sorted))
			for _, ip := range sorted {
				q, mErr := json.Marshal(ip)
				if mErr != nil {
					return nil, mErr
				}
				qs := string(q)
				b.stale = append(b.stale, directiveStaleJSON{ip: ip, quoted: qs})
				b.staleTotalBytes += len(qs) + 1
			}
		}
	}
	return b, nil
}

// MarshalFor returns the serialized Directive JSON for index along with the
// scalar Directive header fields (Peers and Stale are left empty on the returned
// struct; they are populated in the returned JSON string).
func (b *DirectiveBatch) MarshalFor(index int) (string, Directive, error) {
	if b == nil || b.rec == nil {
		return "", Directive{}, fmt.Errorf("nil directive batch")
	}
	rec := b.rec
	if index < 0 || index >= rec.Size {
		return "", Directive{}, fmt.Errorf("index %d out of range [0,%d)", index, rec.Size)
	}
	vip, err := MemberVIP(b.cidr, index)
	if err != nil {
		return "", Directive{}, err
	}
	self := rec.Members[index]
	selfIP := ""
	if self != nil {
		selfIP = self.PodIP
	}
	rev := rec.Rev
	if self != nil && self.DirectiveRev > 0 && self.DirectiveHash != "" {
		rev = self.DirectiveRev
	}
	ps := b.ps
	d := Directive{
		V:                        DirectiveVersion,
		Gang:                     rec.ID,
		WKey:                     rec.WKey,
		Gen:                      rec.Gen,
		Rev:                      rev,
		Phase:                    rec.Phase,
		Index:                    index,
		Size:                     rec.Size,
		VIP:                      vip.String(),
		CIDR:                     b.cidrStr,
		Gate:                     ps.gate,
		Target:                   ps.target,
		Capture:                  memberDirectiveCapture(rec.Phase, self),
		RestoreGo:                ps.restoreGo,
		ClaimFenced:              ps.claimFenced,
		ClaimEpoch:               ps.claimEpoch,
		HoldTimeoutSec:           b.holdTimeoutSec,
		RestoreBarrierTimeoutSec: b.restoreBarSec,
		DeadlineUnix:             ps.deadlineUnix,
		Reason:                   ps.reason,
		AllowSilentGPU:           rec.AllowSilentGPU,
		DeferredResume:           rec.DeferredResume,
		OpenDispatchedAtUnixMs:   ps.openDispatchedAtUnixMs,
		Peers:                    emptyDirectivePeers,
	}
	hdr, err := json.Marshal(d)
	if err != nil {
		return "", Directive{}, err
	}
	d.Peers = nil
	if len(b.peers) == 0 && len(b.stale) == 0 {
		return string(hdr), d, nil
	}
	// Inside valid JSON, every quote in a string literal is preceded by '\', so
	// the unescaped sequence `,"peers":{}` uniquely locates Directive.Peers.
	pos := bytes.Index(hdr, directiveEmptyPeersMarker)
	if pos < 0 {
		full, fErr := DirectiveForSynced(rec, index)
		if fErr != nil {
			return "", Directive{}, fErr
		}
		raw, mErr := json.Marshal(full)
		if mErr != nil {
			return "", Directive{}, mErr
		}
		return string(raw), d, nil
	}
	out := make([]byte, 0, len(hdr)+b.peersTotalBytes+b.staleTotalBytes+16)
	out = append(out, hdr[:pos]...)
	out = append(out, `,"peers":{`...)
	wrotePeer := false
	for _, p := range b.peers {
		if p.idx == index {
			continue
		}
		if wrotePeer {
			out = append(out, ',')
		}
		out = append(out, p.frag...)
		wrotePeer = true
	}
	out = append(out, '}')
	if len(b.stale) > 0 && !(len(b.stale) == 1 && b.stale[0].ip == selfIP) {
		out = append(out, `,"stale":[`...)
		wroteStale := false
		for _, s := range b.stale {
			if s.ip == selfIP {
				continue
			}
			if wroteStale {
				out = append(out, ',')
			}
			out = append(out, s.quoted...)
			wroteStale = true
		}
		out = append(out, ']')
	}
	out = append(out, hdr[pos+len(directiveEmptyPeersMarker):]...)
	return string(out), d, nil
}

// AllowsRestoreOf checks the single-generation invariant for a replacement Pod at index.
// When pending is true, snapID names an in-progress capture still uploading.
func AllowsRestoreOf(rec *Record, index int, snapID string, pending bool) bool {
	if rec == nil || rec.ClaimFenced || snapID == "" || index < 0 || index >= rec.Size {
		return false
	}
	switch rec.Phase {
	case PhaseCutting, PhaseHoldM1, PhaseEscalating, PhaseSuspended:
	case PhaseResuming:
		if rec.ResumeOpenRev > 0 {
			return false
		}
	default:
		return false
	}
	m := rec.Members[index]
	if m == nil {
		return false
	}
	if !m.Victim && rec.Phase != PhaseSuspended {
		return false
	}
	if m.SnapshotGen == rec.Gen && m.SnapshotID != "" {
		return m.SnapshotID == snapID
	}
	return pending && (rec.Phase == PhaseCutting || rec.Phase == PhaseEscalating) && m.Victim && memberStateOrder[m.State] < memberStateOrder[MemberCommitted]
}

func validateHeldCounters(index int, hasGPU, allowSilentGPU bool, c Counters) string {
	if c.Ranks < 0 || c.Synced < 0 || c.Silent < 0 {
		return fmt.Sprintf("member %d reported negative gate counters", index)
	}
	if c.Flags&GateFlagConcurrentLaunch != 0 {
		return fmt.Sprintf("member %d detected concurrent NCCL launching threads", index)
	}
	if c.Flags&GateFlagMultiProvider != 0 {
		return fmt.Sprintf("member %d detected multiple NCCL providers", index)
	}
	if c.Flags&GateFlagCmdUnmapped != 0 {
		return fmt.Sprintf("member %d failed to map gate command page", index)
	}
	if hasGPU && (c.Ranks == 0 || c.Flags&GateFlagNCCLSeen == 0) {
		if !(allowSilentGPU && c.Flags&GateFlagSilentGPUVerified != 0) {
			return fmt.Sprintf("GPU member %d reported no intercepted NCCL calls", index)
		}
	}
	if c.Max < c.Min {
		return fmt.Sprintf("member %d reported inverted counter bounds (%d < %d)", index, c.Max, c.Min)
	}
	if c.Max-c.Min > MaxCounterSpread {
		return fmt.Sprintf("member %d local counter spread %d exceeds limit %d", index, c.Max-c.Min, MaxCounterSpread)
	}
	return ""
}

func validateAlignedCounters(index int, c Counters) string {
	if c.Flags&GateFlagSyncTimeout != 0 {
		return fmt.Sprintf("member %d timed out draining CUDA streams at park", index)
	}
	if c.Flags&GateFlagSyncUnavailable != 0 {
		return fmt.Sprintf("member %d could not resolve CUDA stream sync symbols", index)
	}
	if c.Flags&GateFlagConcurrentLaunch != 0 {
		return fmt.Sprintf("member %d detected concurrent NCCL launching threads", index)
	}
	if c.Flags&GateFlagMultiProvider != 0 {
		return fmt.Sprintf("member %d detected multiple NCCL providers", index)
	}
	if c.Flags&GateFlagCmdUnmapped != 0 {
		return fmt.Sprintf("member %d lost gate command page mapping", index)
	}
	return ""
}

func rollbackToRunning(rec *Record, reason string) {
	// Keep rec.Gen unchanged because no member was frozen or snapped.
	rec.Phase = PhaseRunning
	rec.CutMode = ""
	rec.Target = 0
	rec.TargetSet = false
	rec.CutStartedAtUnix = 0
	rec.CutTimeoutSec = 0
	rec.AlignDeadlineUnix = 0
	rec.CutDeadlineUnix = 0
	rec.HoldDeadlineUnix = 0
	rec.BindDeadlineUnix = 0
	rec.CutHoldTimeoutSec = 0
	rec.BindTimeoutSec = 0
	rec.ResumeDeadlineUnix = 0
	rec.ResumeMapRev = 0
	rec.ResumeOpenRev = 0
	rec.OpenDispatchedAtUnixMs = 0
	rec.RestoreGo = false
	rec.ResumeRetries = 0
	rec.OpenFencePending = false
	clearAssemblyClock(rec)
	rec.StaleIPs = nil
	rec.PreemptedIndexes = nil
	rec.LastReason = TruncateText(reason, MaxDetailBytes)
	for i := 0; i < rec.Size; i++ {
		mi := rec.Members[i]
		mi.Victim = false
		mi.PriorSnapshotID = ""
		mi.State = MemberReady
		mi.Ranks = 0
		mi.HeldMin = 0
		mi.HeldMax = 0
		mi.GateFlags = 0
	}
	rec.Rev++
}

func markManifestDirty(rec *Record) {
	if !rec.CrossCluster {
		return
	}
	if rec.ManifestTombstone && rec.ManifestGen > 0 && rec.ManifestGen >= rec.Gen {
		return
	}
	if rec.ManifestGen != rec.Gen {
		rec.ManifestSelectionDigest = ""
	}
	rec.ManifestWritten = true
	rec.ManifestGen = rec.Gen
	rec.ManifestDirty = true
	rec.ManifestTombstone = false
}

func resolveEventCutDeadline(ev Event, now time.Time) int64 {
	if ev.CutDeadlineUnix > 0 {
		return ev.CutDeadlineUnix
	}
	return now.Add(ev.CutTimeout).Unix()
}

func minCutDeadline(existing, candidate int64) int64 {
	if existing <= 0 {
		return candidate
	}
	if candidate <= 0 {
		return existing
	}
	return min(existing, candidate)
}

func clearAssemblyClock(rec *Record) {
	rec.AssemblyStartedAtUnix = 0
	rec.AssemblyDeadlineUnix = 0
	rec.AssemblyWarned = false
	rec.AssemblyTimedOut = false
}

func maybeCompleteCutting(rec *Record, now time.Time, resumeTimeout, suspendedRetention, assemblyTimeout time.Duration, deferSuspendedResume bool) (bool, bool) {
	if rec.Phase != PhaseCutting || !allVictimsAtLeast(rec, MemberCommitted) {
		return false, false
	}
	rec.CutDeadlineUnix = 0
	if rec.CutMode == ModeFullGang {
		markManifestDirty(rec)
		if allMembersAtLeast(rec, MemberRestored) {
			if deferSuspendedResume {
				enterSuspended(rec, now, suspendedRetention, assemblyTimeout)
				rec.EscalationSuspended = true
				rec.RestoreGo = true
				return true, true
			}
			enterResuming(rec, now, resumeTimeout)
			return true, false
		}
		enterSuspended(rec, now, suspendedRetention, assemblyTimeout)
		rec.EscalationSuspended = true
		if allMembersAtLeast(rec, MemberStaged) {
			rec.RestoreGo = true
		}
		return true, false
	}
	rec.PreemptedIndexes = victimIndexes(rec)
	rec.CutTimeoutSec = 0
	if allVictimsAtLeast(rec, MemberRestored) && allSurvivorsLive(rec) {
		enterResuming(rec, now, resumeTimeout)
		return true, false
	}
	rec.Phase = PhaseHoldM1
	setHoldM1Deadlines(rec, now)
	return true, false
}

func enterSuspended(rec *Record, now time.Time, retention, assemblyTimeout time.Duration) {
	if retention <= 0 {
		retention = DefaultSuspendedRetention
	}
	if assemblyTimeout <= 0 {
		assemblyTimeout = DefaultAssemblyTimeout
	}
	rec.Phase = PhaseSuspended
	rec.SuspendedDeadlineUnix = now.Add(retention).Unix()
	if rec.AssemblyStartedAtUnix <= 0 {
		rec.AssemblyStartedAtUnix = now.Unix()
		rec.AssemblyDeadlineUnix = now.Add(assemblyTimeout).Unix()
		rec.AssemblyWarned = false
		rec.AssemblyTimedOut = false
	} else if rec.AssemblyDeadlineUnix <= 0 {
		rec.AssemblyDeadlineUnix = rec.AssemblyStartedAtUnix + int64(assemblyTimeout/time.Second)
	}
}

func enterEscalatingWithDeadline(rec *Record, reason string, cutDeadlineUnix int64) {
	capturePreemptedBeforeFullGang(rec)
	rec.Phase = PhaseEscalating
	rec.CutMode = ModeFullGang
	markAllVictims(rec)
	rec.CutDeadlineUnix = cutDeadlineUnix
	rec.HoldDeadlineUnix = 0
	rec.BindDeadlineUnix = 0
	rec.SuspendedDeadlineUnix = 0
	rec.ResumeDeadlineUnix = 0
	rec.ResumeMapRev = 0
	rec.ResumeOpenRev = 0
	rec.OpenDispatchedAtUnixMs = 0
	rec.RestoreGo = false
	rec.OpenFencePending = false
	clearAssemblyClock(rec)
	markManifestDirty(rec)
	rec.LastReason = TruncateText(reason, MaxDetailBytes)
	for i := 0; i < rec.Size; i++ {
		mi := rec.Members[i]
		mi.MappedRev = 0
		mi.OpenRev = 0
		if (mi.SnapshotGen != rec.Gen || mi.SnapshotID == "") && memberStateOrder[mi.State] >= memberStateOrder[MemberCommitted] {
			mi.State = MemberPlugged
			mi.StagedAtUnix = 0
		}
	}
	rec.Rev++
}

func tryRecoverPreOpenResume(rec *Record, resetIdx int, reason string, now time.Time, ev Event) bool {
	if rec.Phase != PhaseResuming || rec.ResumeOpenRev > 0 || rec.ResumeRetries >= MaxResumeRetries {
		return false
	}
	isFullGang := rec.CutMode == ModeFullGang || allMembersHaveGenSnapshot(rec)
	if isFullGang {
		if !allMembersHaveGenSnapshot(rec) {
			return false
		}
	} else {
		if !allSurvivorsLive(rec) {
			return false
		}
		for i := 0; i < rec.Size; i++ {
			mi := rec.Members[i]
			if mi == nil {
				return false
			}
			if mi.Victim && (mi.SnapshotGen != rec.Gen || strings.TrimSpace(mi.SnapshotID) == "") {
				return false
			}
		}
	}
	if resetIdx >= 0 {
		if resetIdx >= rec.Size {
			return false
		}
		rm := rec.Members[resetIdx]
		if rm == nil || rm.SnapshotGen != rec.Gen || strings.TrimSpace(rm.SnapshotID) == "" {
			return false
		}
		if !isFullGang && !rm.Victim {
			return false
		}
	}

	rec.ResumeRetries++
	rec.ResumeDeadlineUnix = 0
	rec.ResumeMapRev = 0
	rec.ResumeOpenRev = 0
	rec.OpenDispatchedAtUnixMs = 0
	rec.OpenFencePending = false
	rec.LastReason = TruncateText(reason, MaxDetailBytes)
	for i := 0; i < rec.Size; i++ {
		mi := rec.Members[i]
		mi.MappedRev = 0
		mi.OpenRev = 0
		if i == resetIdx {
			oldIP := mi.PodIP
			mi.PodUID = ""
			mi.PodIP = ""
			mi.PodIPv6 = nil
			mi.NodeName = ""
			mi.StagedAtUnix = 0
			mi.State = MemberCommitted
			mi.ReservedPodName = ""
			mi.ReservedGen = 0
			mi.ReservedAtUnix = 0
			if oldIP != "" {
				addStaleIP(rec, oldIP)
			}
			continue
		}
		if isFullGang || mi.Victim {
			if mi.State == MemberMapped || mi.State == MemberOpen {
				mi.State = MemberRestored
			}
		} else if mi.State == MemberMapped || mi.State == MemberOpen {
			mi.State = MemberPlugged
		}
	}
	if isFullGang {
		prevSuspDL := rec.SuspendedDeadlineUnix
		enterSuspended(rec, now, ev.SuspendedRetention, ev.AssemblyTimeout)
		if prevSuspDL > 0 {
			rec.SuspendedDeadlineUnix = prevSuspDL
		}
		rec.RestoreGo = true
	} else {
		prevHoldDL := rec.HoldDeadlineUnix
		rec.Phase = PhaseHoldM1
		rec.CutTimeoutSec = 0
		if prevHoldDL > 0 {
			rec.HoldDeadlineUnix = prevHoldDL
			rec.BindDeadlineUnix = 0
			if rec.BindTimeoutSec > 0 {
				bindDL := now.Add(time.Duration(rec.BindTimeoutSec) * time.Second).Unix()
				rec.BindDeadlineUnix = min(bindDL, prevHoldDL)
			}
		} else {
			setHoldM1Deadlines(rec, now)
		}
	}
	rec.Rev++
	return true
}

func enterResuming(rec *Record, now time.Time, resumeTimeout time.Duration) {
	rec.Phase = PhaseResuming
	rec.CutDeadlineUnix = 0
	rec.BindDeadlineUnix = 0
	// Preserve HoldDeadlineUnix and SuspendedDeadlineUnix across pre-Open resume
	// so recoveries and OpenFencePending retries stay bounded by the original budget.
	// If SuspendedDeadlineUnix already expired before resume began, grant one bounded
	// restore-barrier window without ever extending HoldDeadlineUnix.
	nowUnix := now.Unix()
	if rec.SuspendedDeadlineUnix > 0 && rec.SuspendedDeadlineUnix <= nowUnix {
		rec.SuspendedDeadlineUnix = now.Add(rec.EffectiveRestoreBarrierTimeout()).Unix()
	}
	rec.ResumeDeadlineUnix = now.Add(resumeTimeout).Unix()
	rec.Rev++
	rec.ResumeMapRev = rec.Rev
	rec.ResumeOpenRev = 0
	rec.OpenDispatchedAtUnixMs = 0
	rec.OpenFencePending = false
}

func enterAborting(rec *Record, reason string, now time.Time, grace time.Duration) {
	rec.Phase = PhaseAborting
	rec.LastAbortedGen = rec.Gen
	rec.LastReason = TruncateText(reason, MaxDetailBytes)
	rec.AlignDeadlineUnix = 0
	rec.CutDeadlineUnix = 0
	rec.HoldDeadlineUnix = 0
	rec.BindDeadlineUnix = 0
	rec.SuspendedDeadlineUnix = 0
	rec.ResumeDeadlineUnix = 0
	rec.RestoreGo = false
	rec.OpenFencePending = false
	clearAssemblyClock(rec)
	rec.AbortDeadlineUnix = now.Add(grace).Unix()
	if rec.ManifestWritten && rec.ManifestGen == rec.Gen && !((rec.ClaimFenced || rec.ClaimReleasePending) && !rec.ClaimOpening) {
		rec.ManifestTombstone = true
		rec.ManifestDirty = false
	} else if (rec.ClaimFenced || rec.ClaimReleasePending) && !rec.ClaimOpening {
		rec.ManifestDirty = false
	}
	rec.Rev++
}

func resetToForming(rec *Record, reason string, now time.Time, formingTimeout time.Duration) {
	prevGen := rec.Gen
	rec.Gen++
	rec.Rev++
	rec.Phase = PhaseForming
	rec.FormingDeadlineUnix = now.Add(formingTimeout).Unix()
	rec.FormingWarned = false
	rec.CutMode = ""
	rec.CutStartedAtUnix = 0
	rec.CutTimeoutSec = 0
	rec.Target = 0
	rec.TargetSet = false
	rec.ResumeMapRev = 0
	rec.ResumeOpenRev = 0
	rec.OpenDispatchedAtUnixMs = 0
	rec.RestoreGo = false
	rec.ResumeRetries = 0
	rec.OpenFencePending = false
	rec.AlignDeadlineUnix = 0
	rec.CutDeadlineUnix = 0
	rec.HoldDeadlineUnix = 0
	rec.BindDeadlineUnix = 0
	rec.CutHoldTimeoutSec = 0
	rec.BindTimeoutSec = 0
	clearAssemblyClock(rec)
	rec.SuspendedDeadlineUnix = 0
	rec.ResumeDeadlineUnix = 0
	rec.AbortDeadlineUnix = 0
	rec.EscalationSuspended = false
	rec.EvictedGen = 0
	rec.EvictedAtUnix = 0
	rec.NCCLUnprotected = false
	rec.PreemptedIndexes = nil
	rec.StaleIPs = nil
	rec.ManifestDirty = false
	if rec.ManifestTombstone {
		if rec.ManifestGen == 0 {
			rec.ManifestGen = prevGen
		}
		rec.ClaimOpening = false
		rec.ClaimFenced = false
		rec.ClaimReleasePending = false
	} else {
		rec.ManifestWritten = false
		rec.ManifestGen = 0
		rec.ManifestSelectionDigest = ""
		if !rec.ClaimReleasePending {
			rec.ClearClaim()
		} else {
			rec.ClaimOpening = false
			rec.ClaimFenced = false
		}
	}
	rec.LastReason = TruncateText(reason, MaxDetailBytes)
	for i := 0; i < rec.Size; i++ {
		mi := rec.Members[i]
		mi.Victim = false
		mi.NCCLUnprotected = false
		mi.NCCLUnalignable = false
		mi.PodUID = ""
		mi.PodIP = ""
		mi.PodIPv6 = nil
		mi.NodeName = ""
		mi.State = MemberPending
		mi.SnapshotID = ""
		mi.PriorSnapshotID = ""
		mi.SnapshotBucket = ""
		mi.SnapshotGen = 0
		mi.Ranks = 0
		mi.HeldMin = 0
		mi.HeldMax = 0
		mi.GateFlags = 0
		mi.MappedRev = 0
		mi.OpenRev = 0
		mi.StagedAtUnix = 0
		if mi.ReservedGen != rec.Gen {
			mi.ReservedPodName = ""
			mi.ReservedGen = 0
			mi.ReservedAtUnix = 0
		}
	}
}

func syncNCCLUnprotected(rec *Record) {
	if rec == nil {
		return
	}
	for _, m := range rec.Members {
		if m != nil && m.NCCLUnprotected {
			rec.NCCLUnprotected = true
			return
		}
	}
	rec.NCCLUnprotected = false
}

func allMembersHaveGenSnapshot(rec *Record) bool {
	for i := 0; i < rec.Size; i++ {
		mi := rec.Members[i]
		if mi == nil || mi.SnapshotGen != rec.Gen || mi.SnapshotID == "" {
			return false
		}
	}
	return true
}

func setHoldM1Deadlines(rec *Record, now time.Time) {
	rec.HoldDeadlineUnix = now.Add(rec.EffectiveHoldTimeout()).Unix()
	rec.BindDeadlineUnix = 0
	if rec.BindTimeoutSec > 0 {
		bindDL := now.Add(time.Duration(rec.BindTimeoutSec) * time.Second).Unix()
		rec.BindDeadlineUnix = min(bindDL, rec.HoldDeadlineUnix)
	}
}

func capturePreemptedBeforeFullGang(rec *Record) {
	if len(rec.PreemptedIndexes) == 0 {
		rec.PreemptedIndexes = victimIndexes(rec)
	}
}

func addPreemptedIndex(rec *Record, idx int) {
	if len(rec.PreemptedIndexes) == 0 {
		rec.PreemptedIndexes = victimIndexes(rec)
	}
	if !slices.Contains(rec.PreemptedIndexes, idx) {
		rec.PreemptedIndexes = append(rec.PreemptedIndexes, idx)
		sort.Ints(rec.PreemptedIndexes)
	}
}

func markAllVictims(rec *Record) {
	for i := 0; i < rec.Size; i++ {
		rec.Members[i].Victim = true
	}
}

func countVictims(rec *Record) int {
	n := 0
	for i := 0; i < rec.Size; i++ {
		if rec.Members[i].Victim {
			n++
		}
	}
	return n
}

func victimIndexes(rec *Record) []int {
	var out []int
	for i := 0; i < rec.Size; i++ {
		if rec.Members[i].Victim {
			out = append(out, i)
		}
	}
	return out
}

func allMembersAtLeast(rec *Record, want MemberState) bool {
	w := memberStateOrder[want]
	for i := 0; i < rec.Size; i++ {
		m := rec.Members[i]
		if m == nil || m.State == MemberFailed || memberStateOrder[m.State] < w {
			return false
		}
	}
	return true
}

func allMembersHaveIP(rec *Record) bool {
	for i := 0; i < rec.Size; i++ {
		if strings.TrimSpace(rec.Members[i].PodIP) == "" {
			return false
		}
	}
	return true
}

func allVictimsAtLeast(rec *Record, want MemberState) bool {
	w := memberStateOrder[want]
	anyVictim := false
	for i := 0; i < rec.Size; i++ {
		m := rec.Members[i]
		if !m.Victim {
			continue
		}
		anyVictim = true
		if m.State == MemberFailed || memberStateOrder[m.State] < w {
			return false
		}
	}
	return anyVictim
}

func allSurvivorsLive(rec *Record) bool {
	for i := 0; i < rec.Size; i++ {
		m := rec.Members[i]
		if m.Victim {
			continue
		}
		if m.State == MemberFailed || memberStateOrder[m.State] < memberStateOrder[MemberAligned] {
			return false
		}
	}
	return true
}

// AllMembersMapped reports whether rec has a positive size, a nonzero
// ResumeMapRev, and every member slot present and mapped (or open) at or
// above rec.ResumeMapRev.
func AllMembersMapped(rec *Record) bool {
	if rec == nil || rec.Size <= 0 || rec.ResumeMapRev == 0 {
		return false
	}
	return allMembersMappedAt(rec, rec.ResumeMapRev)
}

func allMembersMappedAt(rec *Record, rev uint64) bool {
	if rec == nil || rec.Size <= 0 {
		return false
	}
	for i := 0; i < rec.Size; i++ {
		m := rec.Members[i]
		if m == nil || (m.State != MemberMapped && m.State != MemberOpen) {
			return false
		}
		if m.MappedRev < rev {
			return false
		}
	}
	return true
}

func allMembersOpenAt(rec *Record, rev uint64) bool {
	for i := 0; i < rec.Size; i++ {
		m := rec.Members[i]
		if m.State != MemberOpen || m.OpenRev < rev {
			return false
		}
	}
	return true
}

func addStaleIP(rec *Record, ip string) {
	ip = strings.TrimSpace(ip)
	if ip == "" {
		return
	}
	for _, m := range rec.Members {
		if m != nil && strings.TrimSpace(m.PodIP) == ip {
			return
		}
	}
	removeStaleIP(rec, ip)
	rec.StaleIPs = append(rec.StaleIPs, ip)
	limit := MaxStalePeerIPs
	if rec.Size > 0 && 2*rec.Size < limit {
		limit = 2 * rec.Size
	}
	if len(rec.StaleIPs) > limit {
		rec.StaleIPs = append([]string(nil), rec.StaleIPs[len(rec.StaleIPs)-limit:]...)
	}
}

func removeStaleIP(rec *Record, ip string) {
	ip = strings.TrimSpace(ip)
	if ip == "" || len(rec.StaleIPs) == 0 {
		return
	}
	rec.StaleIPs = slices.DeleteFunc(rec.StaleIPs, func(s string) bool {
		return strings.TrimSpace(s) == ip
	})
}

func cloneNonEmptyStrings(in []string) []string {
	if len(in) == 0 {
		return nil
	}
	return append([]string(nil), in...)
}

func populatePeers(rec *Record, selfIndex int, plug bool, dst map[string]PeerEntry) {
	for i := 0; i < rec.Size; i++ {
		if i == selfIndex {
			continue
		}
		m := rec.Members[i]
		if m == nil || strings.TrimSpace(m.PodIP) == "" {
			continue
		}
		dst[strconv.Itoa(i)] = PeerEntry{IP: m.PodIP, IPv6: cloneNonEmptyStrings(m.PodIPv6), Plug: plug}
	}
}

func filteredStale(stale []string, selfIP string) []string {
	if len(stale) == 0 {
		return nil
	}
	out := make([]string, 0, len(stale))
	for _, ip := range stale {
		if ip == "" || ip == selfIP {
			continue
		}
		out = append(out, ip)
	}
	if len(out) == 0 {
		return nil
	}
	sort.Strings(out)
	return slices.Compact(out)
}
