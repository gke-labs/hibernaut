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
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"fmt"
	"slices"
	"strings"
	"time"

	"k8s.io/apimachinery/pkg/types"
)

const (
	maxDNSLabelLen              = 63
	MaxPreviousHeadServiceNames = 8
)

// ErrNoAvailableRaySlot reports that every slot in the requested Ray group range is currently
// occupied, terminating, or uncommitted; callers should retry Pod admission.
var ErrNoAvailableRaySlot = errors.New("no available Ray gang slot in group range")

// SlotOccupancy summarizes the live API-server state of a Pod previously recorded in a slot.
type SlotOccupancy int

const (
	SlotUnknown SlotOccupancy = iota
	SlotAlive
	SlotDead
	SlotTerminatingActive
)

// SlotProbe pairs a pre-CAS live occupancy verdict with the recorded Pod UID that was probed so
// a stale dead verdict cannot be applied to a newer Pod UID occupying the same slot.
type SlotProbe struct {
	Occupancy SlotOccupancy
	PodUID    string
}

func liveSlotOccupancyForUID(probes map[int]SlotProbe, idx int, podUID string) SlotOccupancy {
	p, ok := probes[idx]
	if !ok {
		return SlotUnknown
	}
	if p.PodUID != "" && p.PodUID != podUID {
		return SlotUnknown
	}
	if p.Occupancy == SlotDead && (podUID == "" || p.PodUID != podUID) {
		return SlotUnknown
	}
	return p.Occupancy
}

// RaySlotRequest supplies the inputs for a single CAS-safe Ray slot allocation attempt.
type RaySlotRequest struct {
	Group          string
	Offset         int
	Count          int
	Hint           int
	Pass1Slot      int
	Pass1Name      string
	GenerateName   string
	LiveStatus     map[int]SlotProbe
	ReservedStatus map[int]SlotOccupancy
	TTL            time.Duration
}

// RaySlotAllocation describes the slot and canonical Option A Pod name chosen by AllocateRaySlot.
type RaySlotAllocation struct {
	Slot           int
	TargetGen      uint64
	CanonicalName  string
	IsRestore      bool
	ReplacingDead  bool
	ReusedPass1    bool
	CheckedDeadUID string
}

// AllocateRaySlot deterministically selects a slot in [req.Offset, req.Offset+req.Count) for an
// incoming Ray Pod CREATE without performing I/O. It runs inside the controller's mutateGangRecord
// CAS closure. Callers commit the returned slot's final Pod name (including any squat suffix) with
// ReserveRaySlot before returning from the CAS closure.
func AllocateRaySlot(rec *Record, req RaySlotRequest, now time.Time) (RaySlotAllocation, error) {
	if rec == nil {
		return RaySlotAllocation{}, fmt.Errorf("nil gang record")
	}
	if req.Offset < 0 || req.Count <= 0 || req.Offset+req.Count > rec.Size {
		return RaySlotAllocation{}, fmt.Errorf("ray slot range [%d,%d) outside gang size %d", req.Offset, req.Offset+req.Count, rec.Size)
	}
	gen := rec.Gen
	if gen == 0 {
		gen = 1
	}
	ttl := req.TTL
	if ttl <= 0 {
		ttl = RaySlotReservationTTL
	}
	if req.Pass1Slot >= req.Offset && req.Pass1Slot < req.Offset+req.Count {
		name := strings.TrimSpace(req.Pass1Name)
		if name == "" {
			name = FormatRaySlotPodName(req.GenerateName, req.Pass1Slot, gen)
		}
		var deadUID string
		if m := rec.Members[req.Pass1Slot]; m != nil && m.PodUID != "" && liveSlotOccupancyForUID(req.LiveStatus, req.Pass1Slot, m.PodUID) == SlotDead {
			deadUID = m.PodUID
		}
		return RaySlotAllocation{
			Slot:           req.Pass1Slot,
			TargetGen:      gen,
			CanonicalName:  name,
			IsRestore:      isRayRestorePhase(rec.Phase),
			ReplacingDead:  (rec.Phase == PhaseRunning || rec.Phase == PhaseQuiescing) && deadUID != "",
			ReusedPass1:    true,
			CheckedDeadUID: deadUID,
		}, nil
	}

	candidates := raySlotCandidateOrder(req.Offset, req.Count, req.Hint)
	sawTerminating := false
	sawReserved := false
	sawUncommitted := false

	switch rec.Phase {
	case PhaseSuspended, PhaseCutting, PhaseHoldM1, PhaseEscalating:
		for _, idx := range candidates {
			m := rec.Members[idx]
			if m == nil {
				sawUncommitted = true
				continue
			}
			if rec.Phase != PhaseSuspended && !m.Victim {
				continue
			}
			if m.SnapshotGen != gen || strings.TrimSpace(m.SnapshotID) == "" || m.State != MemberCommitted {
				sawUncommitted = true
				continue
			}
			if IsRaySlotReservationActive(rec, m, req.ReservedStatus[idx], now, ttl) {
				sawReserved = true
				continue
			}
			var deadUID string
			if m.PodUID != "" && liveSlotOccupancyForUID(req.LiveStatus, idx, m.PodUID) == SlotDead {
				deadUID = m.PodUID
			}
			return RaySlotAllocation{
				Slot:           idx,
				TargetGen:      gen,
				CanonicalName:  FormatRaySlotPodName(req.GenerateName, idx, gen),
				IsRestore:      true,
				CheckedDeadUID: deadUID,
			}, nil
		}

	case PhaseForming:
		for _, idx := range candidates {
			m := rec.Members[idx]
			if m != nil && IsRaySlotReservationActive(rec, m, req.ReservedStatus[idx], now, ttl) {
				sawReserved = true
				continue
			}
			var liveOcc SlotOccupancy
			if m != nil && m.PodUID != "" {
				liveOcc = liveSlotOccupancyForUID(req.LiveStatus, idx, m.PodUID)
				switch liveOcc {
				case SlotDead:
				case SlotTerminatingActive:
					sawTerminating = true
					continue
				default:
					continue
				}
			}
			var deadUID string
			if m != nil && m.PodUID != "" && liveOcc == SlotDead {
				deadUID = m.PodUID
			}
			return RaySlotAllocation{
				Slot:           idx,
				TargetGen:      gen,
				CanonicalName:  FormatRaySlotPodName(req.GenerateName, idx, gen),
				CheckedDeadUID: deadUID,
			}, nil
		}

	case PhaseRunning, PhaseQuiescing:
		for _, idx := range candidates {
			m := rec.Members[idx]
			if m == nil {
				continue
			}
			if IsRaySlotReservationActive(rec, m, req.ReservedStatus[idx], now, ttl) {
				sawReserved = true
				continue
			}
			if m.PodUID == "" {
				continue
			}
			switch liveSlotOccupancyForUID(req.LiveStatus, idx, m.PodUID) {
			case SlotDead:
				return RaySlotAllocation{
					Slot:           idx,
					TargetGen:      gen + 1,
					CanonicalName:  FormatRaySlotPodName(req.GenerateName, idx, gen+1),
					ReplacingDead:  true,
					CheckedDeadUID: m.PodUID,
				}, nil
			case SlotTerminatingActive:
				sawTerminating = true
			}
		}

	case PhaseResuming, PhaseAborting:
		return RaySlotAllocation{}, fmt.Errorf("%w: group %q waiting while gang is in phase %s", ErrNoAvailableRaySlot, req.Group, rec.Phase)
	}

	switch {
	case sawTerminating:
		return RaySlotAllocation{}, fmt.Errorf("%w: group %q has slot still terminating in phase %s", ErrNoAvailableRaySlot, req.Group, rec.Phase)
	case sawUncommitted && isRayRestorePhase(rec.Phase):
		return RaySlotAllocation{}, fmt.Errorf("%w: group %q has no unclaimed committed slot in gen %d (phase %s)", ErrNoAvailableRaySlot, req.Group, gen, rec.Phase)
	case sawReserved:
		return RaySlotAllocation{}, fmt.Errorf("%w: group %q slots have active in-flight reservations in phase %s", ErrNoAvailableRaySlot, req.Group, rec.Phase)
	default:
		return RaySlotAllocation{}, fmt.Errorf("%w: group %q all %d slots occupied in phase %s", ErrNoAvailableRaySlot, req.Group, req.Count, rec.Phase)
	}
}

// ReserveRaySlot records the chosen Option A Pod name reservation on rec.Members[slot].
func ReserveRaySlot(rec *Record, slot int, group, podName string, targetGen uint64, now time.Time) {
	if rec == nil || slot < 0 || slot >= rec.Size {
		return
	}
	if rec.Members == nil {
		rec.Members = make(map[int]*MemberRecord, rec.Size)
	}
	m := rec.Members[slot]
	if m == nil {
		m = &MemberRecord{Index: slot, Namespace: rec.Namespace, State: MemberPending}
		rec.Members[slot] = m
	}
	m.SlotGroup = group
	m.ReservedPodName = strings.TrimSpace(podName)
	m.ReservedGen = targetGen
	m.ReservedAtUnix = now.Unix()
	if rec.Phase == PhaseForming {
		m.PodName = m.ReservedPodName
	}
}

// capRayPreviousHeadServiceNames bounds history to MaxPreviousHeadServiceNames while
// pinning the birth head Service name at index 0 alongside the most recent
// MaxPreviousHeadServiceNames-1 entries, so restored Ray processes that captured the
// original head Service hostname at startup continue to resolve it across many hops.
func capRayPreviousHeadServiceNames(in []string) []string {
	if len(in) <= MaxPreviousHeadServiceNames {
		return in
	}
	if MaxPreviousHeadServiceNames <= 1 {
		return []string{in[0]}
	}
	out := make([]string, 0, MaxPreviousHeadServiceNames)
	out = append(out, in[0])
	out = append(out, in[len(in)-(MaxPreviousHeadServiceNames-1):]...)
	return out
}

// RecordRayHeadService updates the gang record's current child RayCluster and head Service name,
// preserving distinct prior head Service names (bounded to MaxPreviousHeadServiceNames, pinning
// the birth head Service at index 0 plus the most recent trailing entries) so restored RayJob
// workers retain alias mappings for a recreated child RayCluster.
func RecordRayHeadService(rec *Record, childName string, childUID types.UID, headSvc string) bool {
	if rec == nil {
		return false
	}
	childName = strings.TrimSpace(childName)
	childUIDStr := strings.TrimSpace(string(childUID))
	headSvc = strings.TrimSpace(headSvc)
	changed := false
	if rec.HeadServiceName != "" && headSvc != "" && rec.HeadServiceName != headSvc {
		if !slices.Contains(rec.PreviousHeadServiceNames, rec.HeadServiceName) {
			rec.PreviousHeadServiceNames = capRayPreviousHeadServiceNames(append(rec.PreviousHeadServiceNames, rec.HeadServiceName))
			changed = true
		}
	}
	if headSvc != "" && rec.HeadServiceName != headSvc {
		rec.HeadServiceName = headSvc
		changed = true
	}
	prevChildName := rec.ChildRootName
	if childName != "" && rec.ChildRootName != childName {
		rec.ChildRootName = childName
		changed = true
	}
	if childUIDStr != "" && rec.ChildRootUID != childUIDStr {
		if rec.ChildRootUID != "" {
			rec.PreviousChildRootUID = rec.ChildRootUID
			rec.PreviousChildRootName = prevChildName
		}
		rec.ChildRootUID = childUIDStr
		changed = true
	}
	return changed
}

// SeedRayPreviousHeadServiceNames populates rec.PreviousHeadServiceNames from a hydrated
// cross-cluster manifest's history plus its current head Service name, skipping blanks, duplicates,
// and non-birth occurrences of rec.HeadServiceName. The first non-empty entry of previous is kept
// pinned at index 0 even when it equals rec.HeadServiceName so hopping back to the birth cluster
// cannot lose the birth pin on later hops; at most MaxPreviousHeadServiceNames entries are retained.
func SeedRayPreviousHeadServiceNames(rec *Record, previous []string, currentHeadSvc string) {
	if rec == nil {
		return
	}
	active := strings.TrimSpace(rec.HeadServiceName)
	var out []string
	sawBirth := false
	add := func(raw string, allowActive bool) {
		name := strings.TrimSpace(raw)
		if name == "" || (!allowActive && name == active) || slices.Contains(out, name) {
			return
		}
		out = append(out, name)
	}
	for _, p := range previous {
		name := strings.TrimSpace(p)
		if name == "" {
			continue
		}
		if !sawBirth {
			sawBirth = true
			add(name, true)
			continue
		}
		add(name, false)
	}
	add(currentHeadSvc, false)
	rec.PreviousHeadServiceNames = capRayPreviousHeadServiceNames(out)
}

func isRayRestorePhase(p Phase) bool {
	switch p {
	case PhaseSuspended, PhaseCutting, PhaseHoldM1, PhaseEscalating:
		return true
	default:
		return false
	}
}

// IsRaySlotReservationActive reports whether m holds an in-flight slot reservation that blocks reuse.
func IsRaySlotReservationActive(rec *Record, m *MemberRecord, resStatus SlotOccupancy, now time.Time, ttl time.Duration) bool {
	if m == nil || strings.TrimSpace(m.ReservedPodName) == "" {
		return false
	}
	if resStatus == SlotAlive || resStatus == SlotTerminatingActive {
		return true
	}
	if m.ReservedGen != rec.Gen && !((rec.Phase == PhaseRunning || rec.Phase == PhaseQuiescing) && m.ReservedGen == rec.Gen+1) {
		return false
	}
	if m.ReservedAtUnix > 0 && now.Unix()-m.ReservedAtUnix < int64(ttl/time.Second) {
		return true
	}
	return false
}

func raySlotCandidateOrder(offset, count, hint int) []int {
	out := make([]int, 0, count)
	if hint >= offset && hint < offset+count {
		out = append(out, hint)
	}
	for i := offset; i < offset+count; i++ {
		if i == hint {
			continue
		}
		out = append(out, i)
	}
	return out
}

// FormatRaySlotPodName constructs a valid RFC 1123 DNS label (<= 63 chars) of the form
// "<generateName>h<slot>g<gen>", preserving the trailing "h<slot>g<gen>" suffix when
// truncation with a deterministic hash is required.
func FormatRaySlotPodName(generateName string, slot int, gen uint64) string {
	if gen == 0 {
		gen = 1
	}
	suffix := fmt.Sprintf("h%dg%d", slot, gen)
	prefix := sanitizeDNSLabelKeepTrailingDash(generateName)
	if prefix == "" || prefix[0] == '-' {
		prefix = "ray-"
	}
	if len(prefix)+len(suffix) <= maxDNSLabelLen {
		return prefix + suffix
	}
	sum := sha256.Sum256([]byte(generateName))
	tag := "-" + hex.EncodeToString(sum[:2]) + "-" + suffix
	keep := maxDNSLabelLen - len(tag)
	if keep <= 0 {
		return suffix
	}
	base := strings.TrimRight(prefix, "-")
	if len(base) > keep {
		base = strings.TrimRight(base[:keep], "-")
	}
	if base == "" {
		base = "r"
	}
	return base + tag
}

// FormatRaySlotPodNameWithSuffix appends a short deterministic disambiguator ("-<tag><4hex>")
// to canonical while keeping the result a valid RFC 1123 DNS label (<= 63 chars) and preserving
// any trailing "h<slot>g<gen>" marker.
func FormatRaySlotPodNameWithSuffix(canonical, tag, seed string, attempt int) string {
	cleanTag := sanitizeDNSLabelKeepTrailingDash(tag)
	cleanTag = strings.Trim(cleanTag, "-")
	if cleanTag == "" {
		cleanTag = "s"
	}
	sum := sha256.Sum256([]byte(fmt.Sprintf("%s|%s|%d", canonical, seed, attempt)))
	extra := fmt.Sprintf("-%s%s", cleanTag, hex.EncodeToString(sum[:2]))
	base := strings.Trim(sanitizeDNSLabelKeepTrailingDash(canonical), "-")
	if base == "" {
		base = "ray"
	}
	if len(base)+len(extra) <= maxDNSLabelLen {
		return base + extra
	}
	marker := extractRaySlotMarker(base)
	keep := maxDNSLabelLen - len(extra)
	if marker != "" && len(marker)+1 < keep {
		left := strings.TrimSuffix(base, marker)
		leftKeep := keep - len(marker)
		if len(left) > leftKeep {
			left = left[:leftKeep]
		}
		if left == "" {
			left = "r"
		}
		if len(left)+len(marker)+len(extra) <= maxDNSLabelLen {
			return left + marker + extra
		}
	}
	if keep <= 0 {
		return strings.TrimLeft(extra, "-")
	}
	left := strings.TrimRight(base[:keep], "-")
	if left == "" {
		left = "r"
	}
	return left + extra
}

func extractRaySlotMarker(name string) string {
	idx := strings.LastIndexByte(name, 'h')
	if idx < 0 {
		return ""
	}
	cand := name[idx:]
	gIdx := strings.IndexByte(cand, 'g')
	if gIdx <= 1 || gIdx >= len(cand)-1 {
		return ""
	}
	for i := 1; i < len(cand); i++ {
		if i == gIdx {
			continue
		}
		if cand[i] < '0' || cand[i] > '9' {
			return ""
		}
	}
	return cand
}

func sanitizeDNSLabelKeepTrailingDash(raw string) string {
	raw = strings.ToLower(strings.TrimSpace(raw))
	if raw == "" {
		return ""
	}
	var b strings.Builder
	b.Grow(len(raw))
	lastDash := false
	for i := 0; i < len(raw); i++ {
		c := raw[i]
		if (c >= 'a' && c <= 'z') || (c >= '0' && c <= '9') {
			b.WriteByte(c)
			lastDash = false
		} else if !lastDash && b.Len() > 0 {
			b.WriteByte('-')
			lastDash = true
		}
	}
	return b.String()
}
