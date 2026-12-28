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
	"encoding/json"
	"fmt"
	"io"
	"math"
	"strings"
	"time"
)

const (
	// EnvMultiNodeHoldPolicy carries optional JSON survivor-hold policy overrides when
	// multiNode.enabled is true.
	EnvMultiNodeHoldPolicy = "HIBERNAUT_MULTI_NODE_HOLD_POLICY"

	// Default survivor-hold policy timeouts and caps per workload/disruption class.
	DefaultGPUHoldTimeout  = 900 * time.Second
	DefaultGPUBindTimeout  = 480 * time.Second
	DefaultGPUMaxHoldNodes = 8
	DefaultCPUHoldTimeout  = 300 * time.Second
	DefaultCPUBindTimeout  = 180 * time.Second
	DefaultCPUMaxHoldNodes = 16

	// Minimum hold duration derived from idleBudgetGPUHours before snapping to full-gang.
	MinIdleBudgetGPUHold = 180 * time.Second
	MinIdleBudgetCPUHold = 60 * time.Second

	// Bounded cut-reason classifications used for policy routing and telemetry.
	CutReasonSpot                = "spot"
	CutReasonHostMaintenance     = "host-maintenance"
	CutReasonNodeShutdown        = "node-shutdown"
	CutReasonSchedulerPreemption = "scheduler-preemption"
	CutReasonKueueEviction       = "kueue-eviction"
	CutReasonRootSuspended       = "root-suspended"
	CutReasonRootDeleted         = "root-deleted"
	CutReasonEvictionAPI         = "eviction-api"
	CutReasonFlexStartMRD        = "flex-start-mrd"
	CutReasonUnknown             = "unknown"
)

// HoldClassPolicy defines survivor-hold defaults for one (Spot/non-Spot, GPU/CPU) class.
type HoldClassPolicy struct {
	Mode         string
	BindTimeout  time.Duration
	HoldTimeout  time.Duration
	MaxHoldNodes int
}

func (c HoldClassPolicy) isZero() bool {
	return c.Mode == "" && c.BindTimeout == 0 && c.HoldTimeout == 0 && c.MaxHoldNodes == 0
}

func (c HoldClassPolicy) withDefaults(def HoldClassPolicy) HoldClassPolicy {
	if c.isZero() {
		return def
	}
	if c.Mode == "" {
		c.Mode = def.Mode
	}
	if c.HoldTimeout <= 0 {
		c.HoldTimeout = def.HoldTimeout
	}
	if c.BindTimeout <= 0 {
		c.BindTimeout = min(def.BindTimeout, c.HoldTimeout)
	}
	if c.BindTimeout > c.HoldTimeout {
		c.BindTimeout = c.HoldTimeout
	}
	if c.MaxHoldNodes < 0 {
		c.MaxHoldNodes = 0
	}
	if c.MaxHoldNodes > MaxGangSize {
		c.MaxHoldNodes = MaxGangSize
	}
	return c
}

// HoldPolicy holds per-class survivor-hold defaults and the optional idle-budget cap.
type HoldPolicy struct {
	SpotGPU            HoldClassPolicy
	NonSpotGPU         HoldClassPolicy
	SpotCPU            HoldClassPolicy
	NonSpotCPU         HoldClassPolicy
	IdleBudgetGPUHours float64
}

// DefaultHoldPolicy returns the default survivor-hold policy.
func DefaultHoldPolicy() HoldPolicy {
	return HoldPolicy{
		SpotGPU: HoldClassPolicy{
			Mode:         ModeAuto,
			BindTimeout:  DefaultGPUBindTimeout,
			HoldTimeout:  DefaultGPUHoldTimeout,
			MaxHoldNodes: DefaultGPUMaxHoldNodes,
		},
		NonSpotGPU: HoldClassPolicy{
			Mode:         ModeAuto,
			BindTimeout:  DefaultGPUBindTimeout,
			HoldTimeout:  DefaultGPUHoldTimeout,
			MaxHoldNodes: DefaultGPUMaxHoldNodes,
		},
		SpotCPU: HoldClassPolicy{
			Mode:         ModeAuto,
			BindTimeout:  DefaultCPUBindTimeout,
			HoldTimeout:  DefaultCPUHoldTimeout,
			MaxHoldNodes: DefaultCPUMaxHoldNodes,
		},
		NonSpotCPU: HoldClassPolicy{
			Mode:         ModeAuto,
			BindTimeout:  DefaultCPUBindTimeout,
			HoldTimeout:  DefaultCPUHoldTimeout,
			MaxHoldNodes: DefaultCPUMaxHoldNodes,
		},
		IdleBudgetGPUHours: 0,
	}
}

// Normalized returns p with any unset class replaced by DefaultHoldPolicy.
func (p HoldPolicy) Normalized() HoldPolicy {
	def := DefaultHoldPolicy()
	out := HoldPolicy{
		SpotGPU:            p.SpotGPU.withDefaults(def.SpotGPU),
		NonSpotGPU:         p.NonSpotGPU.withDefaults(def.NonSpotGPU),
		SpotCPU:            p.SpotCPU.withDefaults(def.SpotCPU),
		NonSpotCPU:         p.NonSpotCPU.withDefaults(def.NonSpotCPU),
		IdleBudgetGPUHours: p.IdleBudgetGPUHours,
	}
	if out.IdleBudgetGPUHours < 0 || math.IsNaN(out.IdleBudgetGPUHours) || math.IsInf(out.IdleBudgetGPUHours, 0) {
		out.IdleBudgetGPUHours = 0
	}
	return out
}

// ClassFor returns the class name and normalized policy for (isSpot, isGPU).
func (p HoldPolicy) ClassFor(isSpot, isGPU bool) (string, HoldClassPolicy) {
	n := p.Normalized()
	switch {
	case isSpot && isGPU:
		return "spotGPU", n.SpotGPU
	case !isSpot && isGPU:
		return "nonSpotGPU", n.NonSpotGPU
	case isSpot && !isGPU:
		return "spotCPU", n.SpotCPU
	default:
		return "nonSpotCPU", n.NonSpotCPU
	}
}

type holdClassPolicyJSON struct {
	Mode         *string `json:"mode,omitempty"`
	BindTimeout  *string `json:"bindTimeout,omitempty"`
	HoldTimeout  *string `json:"holdTimeout,omitempty"`
	MaxHoldNodes *int    `json:"maxHoldNodes,omitempty"`
}

type holdPolicyJSON struct {
	SpotGPU            *holdClassPolicyJSON `json:"spotGPU,omitempty"`
	NonSpotGPU         *holdClassPolicyJSON `json:"nonSpotGPU,omitempty"`
	SpotCPU            *holdClassPolicyJSON `json:"spotCPU,omitempty"`
	NonSpotCPU         *holdClassPolicyJSON `json:"nonSpotCPU,omitempty"`
	IdleBudgetGPUHours *float64             `json:"idleBudgetGPUHours,omitempty"`
}

func parsePolicyDuration(field, raw string) (time.Duration, error) {
	d, err := time.ParseDuration(strings.TrimSpace(raw))
	if err != nil {
		return 0, fmt.Errorf("invalid %s %q: %w", field, raw, err)
	}
	if d < MinHoldTimeout || d > MaxHoldTimeout {
		return 0, fmt.Errorf("invalid %s %q: must be between %s and %s", field, raw, MinHoldTimeout, MaxHoldTimeout)
	}
	return d, nil
}

func applyHoldClassJSON(name string, def HoldClassPolicy, in *holdClassPolicyJSON) (HoldClassPolicy, error) {
	if in == nil {
		return def, nil
	}
	out := def
	if in.Mode != nil && strings.TrimSpace(*in.Mode) != "" {
		m, err := ParseMode(*in.Mode)
		if err != nil {
			return HoldClassPolicy{}, fmt.Errorf("invalid holdPolicy.%s.mode %q: want auto, survivor-hold, or full-gang", name, *in.Mode)
		}
		out.Mode = m
	}
	if in.HoldTimeout != nil && strings.TrimSpace(*in.HoldTimeout) != "" {
		d, err := parsePolicyDuration("holdPolicy."+name+".holdTimeout", *in.HoldTimeout)
		if err != nil {
			return HoldClassPolicy{}, err
		}
		out.HoldTimeout = d
	}
	bindExplicit := false
	if in.BindTimeout != nil && strings.TrimSpace(*in.BindTimeout) != "" {
		d, err := parsePolicyDuration("holdPolicy."+name+".bindTimeout", *in.BindTimeout)
		if err != nil {
			return HoldClassPolicy{}, err
		}
		out.BindTimeout = d
		bindExplicit = true
	}
	if out.BindTimeout > out.HoldTimeout {
		if bindExplicit {
			return HoldClassPolicy{}, fmt.Errorf("invalid holdPolicy.%s: bindTimeout (%s) must not exceed holdTimeout (%s)", name, out.BindTimeout, out.HoldTimeout)
		}
		out.BindTimeout = out.HoldTimeout
	}
	if in.MaxHoldNodes != nil {
		if *in.MaxHoldNodes < 0 || *in.MaxHoldNodes > MaxGangSize {
			return HoldClassPolicy{}, fmt.Errorf("invalid holdPolicy.%s.maxHoldNodes %d: must be between 0 and %d", name, *in.MaxHoldNodes, MaxGangSize)
		}
		out.MaxHoldNodes = *in.MaxHoldNodes
	}
	return out, nil
}

// ParseHoldPolicy parses and validates a JSON HoldPolicy document, merging any omitted
// fields onto DefaultHoldPolicy. A blank input returns DefaultHoldPolicy.
func ParseHoldPolicy(raw string) (HoldPolicy, error) {
	trimmed := strings.TrimSpace(raw)
	def := DefaultHoldPolicy()
	if trimmed == "" {
		return def, nil
	}
	dec := json.NewDecoder(strings.NewReader(trimmed))
	dec.DisallowUnknownFields()
	var doc holdPolicyJSON
	if err := dec.Decode(&doc); err != nil {
		return HoldPolicy{}, fmt.Errorf("invalid %s JSON: %w", EnvMultiNodeHoldPolicy, err)
	}
	if err := dec.Decode(&struct{}{}); err != io.EOF {
		return HoldPolicy{}, fmt.Errorf("invalid %s JSON: trailing data", EnvMultiNodeHoldPolicy)
	}
	var err error
	if def.SpotGPU, err = applyHoldClassJSON("spotGPU", def.SpotGPU, doc.SpotGPU); err != nil {
		return HoldPolicy{}, err
	}
	if def.NonSpotGPU, err = applyHoldClassJSON("nonSpotGPU", def.NonSpotGPU, doc.NonSpotGPU); err != nil {
		return HoldPolicy{}, err
	}
	if def.SpotCPU, err = applyHoldClassJSON("spotCPU", def.SpotCPU, doc.SpotCPU); err != nil {
		return HoldPolicy{}, err
	}
	if def.NonSpotCPU, err = applyHoldClassJSON("nonSpotCPU", def.NonSpotCPU, doc.NonSpotCPU); err != nil {
		return HoldPolicy{}, err
	}
	if doc.IdleBudgetGPUHours != nil {
		v := *doc.IdleBudgetGPUHours
		if math.IsNaN(v) || math.IsInf(v, 0) || v < 0 {
			return HoldPolicy{}, fmt.Errorf("invalid holdPolicy.idleBudgetGPUHours %v: must be a finite non-negative number", v)
		}
		def.IdleBudgetGPUHours = v
	}
	return def, nil
}

// HoldDecisionInput describes the cut-time inputs for survivor-hold policy evaluation.
type HoldDecisionInput struct {
	Policy              HoldPolicy
	IsSpot              bool
	IsGPU               bool
	Size                int
	Disrupted           int
	SurvivorGPUs        int64
	SurvivorHold        bool
	ForcedFullGang      bool
	ModeOverride        string
	ModeExplicit        bool
	HoldTimeoutOverride time.Duration
	HoldTimeoutExplicit bool
}

// HoldDecision is the resolved survivor-hold mode and timeout pair for a gang cut.
type HoldDecision struct {
	Class         string
	Mode          string
	CutMode       string
	HoldTimeout   time.Duration
	BindTimeout   time.Duration
	ForceFullGang bool
	PolicyReason  string
}

// ResolveHoldDecision evaluates forced full-gang rules, per-workload annotation overrides,
// class defaults, maxHoldNodes, and idleBudgetGPUHours in strict precedence order.
func ResolveHoldDecision(in HoldDecisionInput) HoldDecision {
	policy := in.Policy.Normalized()
	className, cls := policy.ClassFor(in.IsSpot, in.IsGPU)

	hold := cls.HoldTimeout
	if in.HoldTimeoutExplicit && in.HoldTimeoutOverride > 0 {
		hold = in.HoldTimeoutOverride
	}
	bind := min(cls.BindTimeout, hold)

	mode := cls.Mode
	if in.ModeExplicit && strings.TrimSpace(in.ModeOverride) != "" {
		mode = strings.TrimSpace(in.ModeOverride)
	}

	force := in.ForcedFullGang
	policyReason := ""
	if force {
		policyReason = "forced"
	}
	explicitSurvivorHold := in.ModeExplicit && mode == ModeSurvivorHold

	if !force && !explicitSurvivorHold && in.Size > cls.MaxHoldNodes {
		force = true
		policyReason = "max-hold-nodes"
	}

	survived := in.Size - in.Disrupted
	if !force && policy.IdleBudgetGPUHours > 0 && survived > 0 && !in.HoldTimeoutExplicit {
		var units int64
		minSnap := MinIdleBudgetCPUHold
		if in.IsGPU {
			minSnap = MinIdleBudgetGPUHold
			units = in.SurvivorGPUs
		} else {
			units = int64(survived)
		}
		if units > 0 {
			capSec := (policy.IdleBudgetGPUHours * 3600.0) / float64(units)
			if capSec < minSnap.Seconds() {
				if !explicitSurvivorHold {
					force = true
					policyReason = "idle-budget"
				} else {
					capDur := max(MinHoldTimeout, time.Duration(math.Floor(capSec))*time.Second)
					if capDur < hold {
						hold = capDur
					}
				}
			} else if capSec < hold.Seconds() {
				hold = max(MinHoldTimeout, time.Duration(math.Floor(capSec))*time.Second)
			}
			bind = min(bind, hold)
		}
	}

	cutMode := ChooseCutMode(mode, in.SurvivorHold, in.Size, in.Disrupted, force)
	return HoldDecision{
		Class:         className,
		Mode:          mode,
		CutMode:       cutMode,
		HoldTimeout:   hold,
		BindTimeout:   bind,
		ForceFullGang: force,
		PolicyReason:  policyReason,
	}
}
