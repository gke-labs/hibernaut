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

package gcsstore

import (
	"bytes"
	"cmp"
	"context"
	"crypto/hmac"
	"crypto/sha256"
	"encoding/base64"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	stdlog "log"
	"net"
	"net/http"
	"net/url"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/go-logr/logr"
	"golang.org/x/sync/errgroup"

	"github.com/gke-labs/hibernaut/pkg/metrics"
)

var (
	workloadStateWarnLogMu sync.RWMutex
	workloadStateWarnLogFn = defaultWorkloadStateWarnLog
)

func defaultWorkloadStateWarnLog(bucket, logicalKey, reason string, err error) {
	stdlog.Printf("WARNING: malformed prior WorkloadState bucket=%q logicalKey=%q reason=%q err=%v", bucket, logicalKey, reason, err)
}

// SetWorkloadStateWarnLogger registers a callback invoked when SaveWorkloadState
// encounters malformed, empty, or signature-invalid prior bytes. Passing nil restores
// the default logger.
func SetWorkloadStateWarnLogger(fn func(bucket, logicalKey, reason string, err error)) {
	workloadStateWarnLogMu.Lock()
	if fn == nil {
		workloadStateWarnLogFn = defaultWorkloadStateWarnLog
	} else {
		workloadStateWarnLogFn = fn
	}
	workloadStateWarnLogMu.Unlock()
}

func logWorkloadStateMalformedPrior(bucket, logicalKey, reason string, err error) {
	workloadStateWarnLogMu.RLock()
	fn := workloadStateWarnLogFn
	workloadStateWarnLogMu.RUnlock()
	if fn != nil {
		fn(bucket, logicalKey, reason, err)
	}
}

func toCanonicalWorkloadState(st WorkloadState) canonicalWorkloadState {
	return canonicalWorkloadState{
		LogicalKey:                st.LogicalKey,
		Namespace:                 st.Namespace,
		WorkloadKind:              st.WorkloadKind,
		WorkloadName:              st.WorkloadName,
		HibernautUID:              st.HibernautUID,
		OwnerUID:                  st.OwnerUID,
		ContainerName:             st.ContainerName,
		PrebuiltWorkloadName:      st.PrebuiltWorkloadName,
		ExplicitWorkloadKey:       st.ExplicitWorkloadKey,
		SpecFingerprint:           st.SpecFingerprint,
		LastSnapshotID:            st.LastSnapshotID,
		SnapshotBucket:            st.SnapshotBucket,
		LastSnapshotCreatedAt:     st.LastSnapshotCreatedAt,
		PreviousSnapshotID:        st.PreviousSnapshotID,
		PreviousSnapshotBucket:    st.PreviousSnapshotBucket,
		PreviousSnapshotCreatedAt: st.PreviousSnapshotCreatedAt,
		ActiveRestoreSnapshotID:   st.ActiveRestoreSnapshotID,
		Phase:                     st.Phase,
		PreemptionCount:           st.PreemptionCount,
		ColdRestartCount:          st.ColdRestartCount,
		FallbackPolicy:            st.FallbackPolicy,
		SourceCluster:             st.SourceCluster,
	}
}

// ComputeWorkloadStateHMAC returns the hex-encoded HMAC-SHA256 digest over the
// canonical WorkloadState v1 fields.
func ComputeWorkloadStateHMAC(st WorkloadState, key []byte) (string, error) {
	if len(key) == 0 {
		return "", fmt.Errorf("empty manifest HMAC key")
	}
	payload, err := json.Marshal(toCanonicalWorkloadState(st))
	if err != nil {
		return "", fmt.Errorf("marshal canonical workload state: %w", err)
	}
	mac := hmac.New(sha256.New, key)
	_, _ = mac.Write(payload)
	return hex.EncodeToString(mac.Sum(nil)), nil
}

// ComputeWorkloadStateHMACV2 returns the hex-encoded domain-separated HMAC-SHA256 digest
// over (v1, updatedAt UTC, keyId, ext) for a WorkloadState carrying a v2 extension.
func ComputeWorkloadStateHMACV2(st WorkloadState, key []byte) (string, error) {
	if len(key) == 0 {
		return "", fmt.Errorf("empty manifest HMAC key")
	}
	if st.Ext == nil || st.Ext.V != WorkloadStateExtVersion {
		return "", fmt.Errorf("workload state v2 extension missing or unsupported version")
	}
	canon := canonicalWorkloadStateV2{
		V1:        toCanonicalWorkloadState(st),
		UpdatedAt: st.UpdatedAt.UTC(),
		KeyID:     strings.TrimSpace(st.HMACKeyID),
		Ext:       *st.Ext,
	}
	payload, err := json.Marshal(canon)
	if err != nil {
		return "", fmt.Errorf("marshal canonical workload state v2: %w", err)
	}
	mac := hmac.New(sha256.New, key)
	_, _ = mac.Write([]byte(WorkloadStateHMACV2Domain))
	_, _ = mac.Write(payload)
	return hex.EncodeToString(mac.Sum(nil)), nil
}

type workloadStateIntegrityError struct {
	msg string
	err error
}

func (e *workloadStateIntegrityError) Error() string { return e.msg }
func (e *workloadStateIntegrityError) Unwrap() error { return e.err }

// IsWorkloadStateIntegrityError reports whether err indicates a WorkloadState
// signature, tamper, logicalKey-mismatch, or malformed-payload failure rather
// than a transient transport or HTTP error.
func IsWorkloadStateIntegrityError(err error) bool {
	var target *workloadStateIntegrityError
	return errors.As(err, &target)
}

func workloadStateTamperedError(logicalKey string) error {
	return &workloadStateIntegrityError{
		msg: fmt.Sprintf("workload state %q HMAC-SHA256 verification failed: state.json tampered", logicalKey),
	}
}

func isValidWorkloadStateExt(ext *WorkloadStateExt) bool {
	if ext == nil || ext.V != WorkloadStateExtVersion || len(ext.Slots) > MaxWorkloadStateSlots {
		return false
	}
	for _, s := range ext.Slots {
		if strings.TrimSpace(s.SnapshotID) == "" || s.Attempts < 0 || s.Interruptions < 0 || s.PostRestoreCrashCount < 0 {
			return false
		}
	}
	return true
}

func decodeWorkloadState(data []byte) (WorkloadState, error) {
	var st WorkloadState
	if err := json.Unmarshal(data, &st); err != nil {
		return WorkloadState{}, err
	}
	var presence struct {
		Ext    json.RawMessage `json:"ext"`
		HMACV2 json.RawMessage `json:"hmacV2"`
	}
	if err := json.Unmarshal(data, &presence); err != nil {
		return WorkloadState{}, err
	}
	st.rawHasExt = len(presence.Ext) > 0
	st.rawHasHMACV2 = len(presence.HMACV2) > 0
	if st.rawHasExt {
		trimmed := bytes.TrimSpace(presence.Ext)
		if bytes.Equal(trimmed, []byte("null")) {
			st.rawExtInvalid = true
		} else {
			dec := json.NewDecoder(bytes.NewReader(trimmed))
			dec.DisallowUnknownFields()
			var strict WorkloadStateExt
			if err := dec.Decode(&strict); err != nil {
				st.rawExtInvalid = true
			}
		}
	}
	return st, nil
}

func (c *Client) verifyWorkloadStateSignature(st WorkloadState, allowUnsignedLegacy bool) error {
	return c.verifyWorkloadStateSignatureWithResult(&st, allowUnsignedLegacy)
}

func (c *Client) verifyWorkloadStateSignatureWithResult(st *WorkloadState, allowUnsignedLegacy bool) error {
	if st == nil {
		return nil
	}
	st.V1Verified = false
	st.V2Verified = false
	if c == nil {
		return nil
	}
	sig := strings.ToLower(strings.TrimSpace(st.HMACSHA256))
	sigV2 := strings.ToLower(strings.TrimSpace(st.HMACV2))
	hasExt := st.Ext != nil || st.rawHasExt
	hasV2 := sigV2 != "" || st.rawHasHMACV2
	extValid := !st.rawExtInvalid && isValidWorkloadStateExt(st.Ext)
	hasPrimary := len(c.ManifestHMACKey) > 0
	hasPrev := len(c.PreviousManifestHMACKey) > 0

	if sig == "" {
		if c.RequireSignedManifests && !allowUnsignedLegacy {
			return &workloadStateIntegrityError{
				msg: fmt.Sprintf("workload state %q missing required HMAC-SHA256 signature", st.LogicalKey),
			}
		}
		if hasV2 || hasExt {
			return workloadStateTamperedError(st.LogicalKey)
		}
		return nil
	}
	if !hasPrimary && !hasPrev {
		if c.RequireSignedManifests {
			return &workloadStateIntegrityError{
				msg: fmt.Sprintf("workload state %q requires HMAC-SHA256 verification, but no manifest HMAC key is configured", st.LogicalKey),
			}
		}
		if (hasExt || hasV2) && (!hasExt || !hasV2 || sigV2 == "" || !extValid) {
			return workloadStateTamperedError(st.LogicalKey)
		}
		return nil
	}
	primaryID := c.ManifestHMACKeyID
	if hasPrimary && primaryID == "" {
		primaryID = DeriveHMACKeyID(c.ManifestHMACKey)
	}
	prevID := c.PreviousManifestHMACKeyID
	if hasPrev && prevID == "" {
		prevID = DeriveHMACKeyID(c.PreviousManifestHMACKey)
	}
	keyID := strings.TrimSpace(st.HMACKeyID)
	var candidates [][]byte
	if keyID != "" {
		if hasPrimary && keyID == primaryID {
			candidates = append(candidates, c.ManifestHMACKey)
		}
		if hasPrev && keyID == prevID {
			candidates = append(candidates, c.PreviousManifestHMACKey)
		}
		if len(candidates) == 0 {
			return &workloadStateIntegrityError{
				msg: fmt.Sprintf("workload state %q signed with untrusted keyId %q", st.LogicalKey, keyID),
			}
		}
	} else {
		if hasPrimary {
			candidates = append(candidates, c.ManifestHMACKey)
		}
		if hasPrev {
			candidates = append(candidates, c.PreviousManifestHMACKey)
		}
	}
	var matchedKey []byte
	for _, key := range candidates {
		expected, err := ComputeWorkloadStateHMAC(*st, key)
		if err != nil {
			return err
		}
		if hmac.Equal([]byte(sig), []byte(expected)) {
			matchedKey = key
			break
		}
	}
	if matchedKey == nil {
		return workloadStateTamperedError(st.LogicalKey)
	}
	if !hasExt && !hasV2 {
		st.V1Verified = true
		return nil
	}
	if !hasExt || !hasV2 || sigV2 == "" || !extValid {
		st.V1Verified = false
		return workloadStateTamperedError(st.LogicalKey)
	}
	expectedV2, err := ComputeWorkloadStateHMACV2(*st, matchedKey)
	if err != nil || !hmac.Equal([]byte(sigV2), []byte(expectedV2)) {
		st.V1Verified = false
		return workloadStateTamperedError(st.LogicalKey)
	}
	st.V1Verified = true
	st.V2Verified = true
	return nil
}

// SanitizeLogicalKey converts a logical workload key (such as "default/spot-job")
// into a safe single-segment path component for GCS object names.
func SanitizeLogicalKey(logicalKey string) string {
	k := strings.TrimSpace(logicalKey)
	if k == "" {
		return ""
	}
	r := strings.NewReplacer("/", "__", "\\", "__", "..", "_", " ", "_")
	return r.Replace(k)
}

func (c *Client) workloadStateObjectName(logicalKey string) string {
	safeKey := SanitizeLogicalKey(logicalKey)
	if c.Prefix == "" {
		return fmt.Sprintf("workloads/%s/state.json", safeKey)
	}
	return fmt.Sprintf("%s/workloads/%s/state.json", c.Prefix, safeKey)
}

func (c *Client) workloadsBasePrefix() string {
	if c.Prefix == "" {
		return "workloads/"
	}
	return c.Prefix + "/workloads/"
}

func mergeWorkloadState(existing *WorkloadState, incoming WorkloadState) WorkloadState {
	return mergeWorkloadStateWith(existing, incoming, nil)
}

// mergeWorkloadStateWith merges incoming over existing like mergeWorkloadState. When existing
// looks newer and references a different checkpoint, existingSnapshotUsable (if non-nil) is
// consulted before that checkpoint is kept over the incoming one: returning false keeps the
// incoming checkpoint, so a snapshot that definitively no longer exists is never carried
// into a newer run's state. Counters still take the maximum of both.
func mergeWorkloadStateWith(existing *WorkloadState, incoming WorkloadState, existingSnapshotUsable func(*WorkloadState) bool) WorkloadState {
	return mergeWorkloadStateWithOptions(existing, incoming, existingSnapshotUsable, WorkloadStateSaveOptions{}, nil)
}

func mergeWorkloadStateWithOptions(
	existing *WorkloadState,
	incoming WorkloadState,
	existingSnapshotUsable func(*WorkloadState) bool,
	opts WorkloadStateSaveOptions,
	excludedSet map[string]bool,
) WorkloadState {
	if existing == nil {
		merged := incoming
		if len(excludedSet) > 0 && excludedSet[strings.TrimSpace(merged.PreviousSnapshotID)] {
			merged.PreviousSnapshotID = ""
			merged.PreviousSnapshotBucket = ""
			merged.PreviousSnapshotCreatedAt = ""
		}
		merged.Ext = mergeWorkloadStateExt(nil, incoming, &merged, false, opts, excludedSet)
		return merged
	}
	staleWriter := isStaleEpochWriter(existing, incoming, opts)
	if staleWriter && (len(excludedSet) == 0 || !excludedSet[strings.TrimSpace(existing.LastSnapshotID)]) {
		// Preserve the CAS-current record intact (clearing only an excluded
		// previous snapshot) and let mergeWorkloadStateExt merge only surviving
		// SecurityFingerprintMismatch slots.
		merged := *existing
		if len(excludedSet) > 0 && excludedSet[strings.TrimSpace(merged.PreviousSnapshotID)] {
			merged.PreviousSnapshotID = ""
			merged.PreviousSnapshotBucket = ""
			merged.PreviousSnapshotCreatedAt = ""
		}
		merged.Ext = mergeWorkloadStateExt(existing, incoming, &merged, true, opts, excludedSet)
		return merged
	}
	merged := incoming
	if existing.PreemptionCount > merged.PreemptionCount {
		merged.PreemptionCount = existing.PreemptionCount
	}
	if existing.ColdRestartCount > merged.ColdRestartCount {
		merged.ColdRestartCount = existing.ColdRestartCount
	}
	if merged.PrebuiltWorkloadName == "" {
		merged.PrebuiltWorkloadName = existing.PrebuiltWorkloadName
	}
	if merged.SpecFingerprint == "" {
		merged.SpecFingerprint = existing.SpecFingerprint
	}
	if existing.ExplicitWorkloadKey {
		merged.ExplicitWorkloadKey = true
	}

	existingNewer := staleWriter || existing.PreemptionCount > incoming.PreemptionCount ||
		(!existing.UpdatedAt.IsZero() && !incoming.UpdatedAt.IsZero() && existing.UpdatedAt.After(incoming.UpdatedAt))
	keptExistingSnap := false
	if existingNewer && strings.TrimSpace(existing.LastSnapshotID) != "" && existing.LastSnapshotID != incoming.LastSnapshotID &&
		(existingSnapshotUsable == nil || existingSnapshotUsable(existing)) {
		keptExistingSnap = true
		merged.LastSnapshotID = existing.LastSnapshotID
		merged.SnapshotBucket = existing.SnapshotBucket
		merged.LastSnapshotCreatedAt = existing.LastSnapshotCreatedAt
		merged.PreviousSnapshotID = existing.PreviousSnapshotID
		merged.PreviousSnapshotBucket = existing.PreviousSnapshotBucket
		merged.PreviousSnapshotCreatedAt = existing.PreviousSnapshotCreatedAt
		if strings.TrimSpace(existing.HibernautUID) != "" {
			merged.HibernautUID = existing.HibernautUID
		}
		if strings.TrimSpace(existing.OwnerUID) != "" {
			merged.OwnerUID = existing.OwnerUID
		}
		if strings.TrimSpace(existing.Phase) != "" {
			merged.Phase = existing.Phase
		}
		if existing.UpdatedAt.After(merged.UpdatedAt) {
			merged.UpdatedAt = existing.UpdatedAt
		}
	} else {
		if merged.HibernautUID == "" && existing.LastSnapshotID == incoming.LastSnapshotID {
			merged.HibernautUID = existing.HibernautUID
		}
		if merged.OwnerUID == "" && existing.LastSnapshotID == incoming.LastSnapshotID {
			merged.OwnerUID = existing.OwnerUID
		}
		if !existing.UpdatedAt.IsZero() && existing.UpdatedAt.After(merged.UpdatedAt) {
			merged.UpdatedAt = existing.UpdatedAt
		}
	}
	if staleWriter {
		merged.HibernautUID = existing.HibernautUID
		merged.OwnerUID = existing.OwnerUID
		merged.Phase = existing.Phase
		if !existing.UpdatedAt.IsZero() {
			merged.UpdatedAt = existing.UpdatedAt
		}
	}
	if len(excludedSet) > 0 && excludedSet[strings.TrimSpace(merged.PreviousSnapshotID)] {
		merged.PreviousSnapshotID = ""
		merged.PreviousSnapshotBucket = ""
		merged.PreviousSnapshotCreatedAt = ""
	}
	fillKnownSnapshotCreatedAts(&merged, existing)
	merged.Ext = mergeWorkloadStateExt(existing, incoming, &merged, keptExistingSnap, opts, excludedSet)
	return merged
}

// isStaleEpochWriter reports whether a non-bump incoming write observed a
// strictly older ResetEpoch than existing and carries either a different
// HibernautUID or slot charges. Its identity, phase, and UpdatedAt must not
// overwrite the newer-epoch record (which would disarm delayed-writer checks
// on subsequent syncs).
func isStaleEpochWriter(existing *WorkloadState, incoming WorkloadState, opts WorkloadStateSaveOptions) bool {
	if existing == nil {
		return false
	}
	if opts.SecuritySlotOnly {
		return true
	}
	if opts.NewSnapshotCommit || opts.BumpResetEpoch || existing.Ext == nil || incoming.Ext == nil {
		return false
	}
	if existing.Ext.ResetEpoch <= incoming.Ext.ResetEpoch {
		return false
	}
	if opts.InheritResetEpoch && incoming.Ext.ResetEpoch == 0 {
		return false
	}
	exUID := strings.TrimSpace(existing.HibernautUID)
	inUID := strings.TrimSpace(incoming.HibernautUID)
	return (exUID != "" && exUID != inUID) || len(incoming.Ext.Slots) > 0
}

func isSecurityExhaustionSlot(s WorkloadStateSlot) bool {
	return s.Exhausted && s.Reason == WorkloadStateReasonSecurityFingerprintMismatch
}

func hasSurvivingSecuritySlot(existing *WorkloadState, incoming WorkloadState, opts WorkloadStateSaveOptions) bool {
	if existing == nil || incoming.Ext == nil {
		return false
	}
	lastID := strings.TrimSpace(existing.LastSnapshotID)
	lastBkt := strings.TrimSpace(existing.SnapshotBucket)
	var exEpoch uint64
	if existing.Ext != nil {
		exEpoch = existing.Ext.ResetEpoch
	}
	inEpoch := incoming.Ext.ResetEpoch
	if opts.InheritResetEpoch && inEpoch == 0 {
		inEpoch = exEpoch
	}
	prevID := ""
	prevBkt := ""
	if exEpoch <= inEpoch {
		prevID = strings.TrimSpace(existing.PreviousSnapshotID)
		prevBkt = strings.TrimSpace(existing.PreviousSnapshotBucket)
	}
	if lastID == "" && prevID == "" {
		return false
	}
	for _, raw := range incoming.Ext.Slots {
		s := normalizeWorkloadStateSlot(raw)
		if !isSecurityExhaustionSlot(s) {
			continue
		}
		if (lastID != "" && s.SnapshotID == lastID && s.Bucket == lastBkt) ||
			(prevID != "" && s.SnapshotID == prevID && s.Bucket == prevBkt) {
			return true
		}
	}
	return false
}

type workloadStateSlotKey struct {
	snapshotID string
	bucket     string
}

func normalizeWorkloadStateSlot(s WorkloadStateSlot) WorkloadStateSlot {
	s.SnapshotID = strings.TrimSpace(s.SnapshotID)
	s.Bucket = strings.TrimSpace(s.Bucket)
	if s.Attempts < 0 {
		s.Attempts = 0
	}
	if s.Interruptions < 0 {
		s.Interruptions = 0
	}
	if s.PostRestoreCrashCount < 0 {
		s.PostRestoreCrashCount = 0
	}
	s.Reason = strings.TrimSpace(s.Reason)
	if len(s.Reason) > maxWorkloadStateSlotReasonBytes {
		cut := maxWorkloadStateSlotReasonBytes
		for cut > 0 && (s.Reason[cut]&0xc0) == 0x80 {
			cut--
		}
		s.Reason = s.Reason[:cut]
	}
	if s.Attempts >= MaxGlobalRestoreAttemptsPerSnapshot {
		s.Exhausted = true
		if s.Reason == "" {
			s.Reason = "global-attempts-exhausted"
		}
	}
	return s
}

func mergeWorkloadStateSlot(a, b WorkloadStateSlot) WorkloadStateSlot {
	a = normalizeWorkloadStateSlot(a)
	b = normalizeWorkloadStateSlot(b)
	reason := cmp.Or(b.Reason, a.Reason)
	switch {
	case (a.Exhausted && a.Reason == WorkloadStateReasonSecurityFingerprintMismatch) ||
		(b.Exhausted && b.Reason == WorkloadStateReasonSecurityFingerprintMismatch):
		reason = WorkloadStateReasonSecurityFingerprintMismatch
	case b.Exhausted && b.Reason != "":
		reason = b.Reason
	case a.Exhausted && a.Reason != "":
		reason = a.Reason
	}
	return normalizeWorkloadStateSlot(WorkloadStateSlot{
		SnapshotID:            cmp.Or(a.SnapshotID, b.SnapshotID),
		Bucket:                cmp.Or(a.Bucket, b.Bucket),
		Attempts:              max(a.Attempts, b.Attempts),
		Interruptions:         max(a.Interruptions, b.Interruptions),
		PostRestoreCrashCount: max(a.PostRestoreCrashCount, b.PostRestoreCrashCount),
		Exhausted:             a.Exhausted || b.Exhausted,
		Reason:                reason,
	})
}

func mergeWorkloadStateExt(
	existing *WorkloadState,
	incoming WorkloadState,
	merged *WorkloadState,
	keptExistingSnap bool,
	opts WorkloadStateSaveOptions,
	excludedSet map[string]bool,
) *WorkloadStateExt {
	var exExt *WorkloadStateExt
	if existing != nil {
		exExt = existing.Ext
	}
	inExt := incoming.Ext
	if exExt == nil && inExt == nil && !opts.NewSnapshotCommit && !opts.BumpResetEpoch {
		return nil
	}
	out := &WorkloadStateExt{V: WorkloadStateExtVersion}

	mergedLastID := strings.TrimSpace(merged.LastSnapshotID)
	mergedLastBkt := strings.TrimSpace(merged.SnapshotBucket)
	mergedPrevID := strings.TrimSpace(merged.PreviousSnapshotID)
	mergedPrevBkt := strings.TrimSpace(merged.PreviousSnapshotBucket)
	exLastID := ""
	if existing != nil {
		exLastID = strings.TrimSpace(existing.LastSnapshotID)
	}

	switch {
	case keptExistingSnap:
		if exExt != nil {
			out.TemplateHashV2 = strings.TrimSpace(exExt.TemplateHashV2)
		}
	case mergedLastID == "":
		if strings.EqualFold(strings.TrimSpace(merged.Phase), "Failed") {
			if inExt != nil && strings.TrimSpace(inExt.TemplateHashV2) != "" {
				out.TemplateHashV2 = strings.TrimSpace(inExt.TemplateHashV2)
			} else if exExt != nil {
				out.TemplateHashV2 = strings.TrimSpace(exExt.TemplateHashV2)
			}
		} else {
			out.TemplateHashV2 = ""
		}
	case inExt != nil && strings.TrimSpace(inExt.TemplateHashV2) != "":
		out.TemplateHashV2 = strings.TrimSpace(inExt.TemplateHashV2)
	case exExt != nil && exLastID == mergedLastID:
		out.TemplateHashV2 = strings.TrimSpace(exExt.TemplateHashV2)
	}

	var exEpoch, inEpoch uint64
	if exExt != nil {
		exEpoch = exExt.ResetEpoch
	}
	if inExt != nil {
		inEpoch = inExt.ResetEpoch
	}

	slotMap := make(map[workloadStateSlotKey]WorkloadStateSlot, 4)
	addSlots := func(slots []WorkloadStateSlot) {
		for _, raw := range slots {
			s := normalizeWorkloadStateSlot(raw)
			if s.SnapshotID == "" || (len(excludedSet) > 0 && excludedSet[s.SnapshotID]) {
				continue
			}
			k := workloadStateSlotKey{snapshotID: s.SnapshotID, bucket: s.Bucket}
			if prev, ok := slotMap[k]; ok {
				slotMap[k] = mergeWorkloadStateSlot(prev, s)
			} else {
				slotMap[k] = s
			}
		}
	}

	addIncomingSlots := func(slots []WorkloadStateSlot) {
		if !opts.SecuritySlotOnly {
			addSlots(slots)
			return
		}
		for _, raw := range slots {
			s := normalizeWorkloadStateSlot(raw)
			if isSecurityExhaustionSlot(s) {
				addSlots([]WorkloadStateSlot{s})
			}
		}
	}

	isNewSnap := opts.NewSnapshotCommit && !opts.SecuritySlotOnly && !keptExistingSnap && mergedLastID != "" && (existing == nil || exLastID != mergedLastID)
	switch {
	case isNewSnap:
		if exExt != nil {
			out.ResetEpoch = exEpoch + 1
		} else {
			out.ResetEpoch = inEpoch + 1
		}
		if exExt != nil {
			addSlots(exExt.Slots)
		}
		delete(slotMap, workloadStateSlotKey{snapshotID: mergedLastID, bucket: mergedLastBkt})
		if inExt != nil {
			addSlots(inExt.Slots)
		}
	case opts.BumpResetEpoch && !opts.SecuritySlotOnly && !keptExistingSnap:
		if exExt != nil {
			out.ResetEpoch = exEpoch + 1
		} else {
			out.ResetEpoch = inEpoch + 1
		}
		if exExt != nil {
			addSlots(exExt.Slots)
		}
		if inExt != nil {
			addSlots(inExt.Slots)
		}
		resetID := cmp.Or(strings.TrimSpace(opts.ResetSnapshotID), mergedLastID)
		resetBkt := strings.TrimSpace(opts.ResetSnapshotBucket)
		if strings.TrimSpace(opts.ResetSnapshotID) == "" {
			resetBkt = mergedLastBkt
		}
		if resetID != "" {
			delete(slotMap, workloadStateSlotKey{snapshotID: resetID, bucket: resetBkt})
		}
	case inExt == nil:
		out.ResetEpoch = exEpoch
		if exExt != nil {
			addSlots(exExt.Slots)
		}
	case exExt == nil:
		if opts.SecuritySlotOnly {
			out.ResetEpoch = 0
		} else {
			out.ResetEpoch = inEpoch
		}
		addIncomingSlots(inExt.Slots)
	default:
		if opts.InheritResetEpoch && inEpoch == 0 {
			inEpoch = exEpoch
		}
		switch {
		case inEpoch > exEpoch:
			// Non-bump writes must not advance ResetEpoch or wipe durable slots;
			// only NewSnapshotCommit or BumpResetEpoch advances the epoch.
			out.ResetEpoch = exEpoch
			addSlots(exExt.Slots)
			addIncomingSlots(inExt.Slots)
		case exEpoch > inEpoch:
			out.ResetEpoch = exEpoch
			addSlots(exExt.Slots)
			// Never drop a SecurityFingerprintMismatch exhaustion for the current
			// snapshot even when the writer observed an older ResetEpoch.
			if mergedLastID != "" {
				for _, raw := range inExt.Slots {
					s := normalizeWorkloadStateSlot(raw)
					if s.SnapshotID == mergedLastID && s.Bucket == mergedLastBkt && isSecurityExhaustionSlot(s) {
						addSlots([]WorkloadStateSlot{s})
					}
				}
			}
		default:
			out.ResetEpoch = exEpoch
			addSlots(exExt.Slots)
			addIncomingSlots(inExt.Slots)
		}
	}

	// Keep at most 2 slots ordered [newest, previous] keyed by (snapshotID, bucket).
	var ordered []WorkloadStateSlot
	if mergedLastID != "" && !excludedSet[mergedLastID] {
		if s, ok := slotMap[workloadStateSlotKey{snapshotID: mergedLastID, bucket: mergedLastBkt}]; ok {
			ordered = append(ordered, s)
		}
	}
	if mergedPrevID != "" && !excludedSet[mergedPrevID] && (mergedPrevID != mergedLastID || mergedPrevBkt != mergedLastBkt) {
		if s, ok := slotMap[workloadStateSlotKey{snapshotID: mergedPrevID, bucket: mergedPrevBkt}]; ok {
			ordered = append(ordered, s)
		}
	}
	if len(ordered) > MaxWorkloadStateSlots {
		ordered = ordered[:MaxWorkloadStateSlots]
	}
	out.Slots = ordered
	return out
}

// fillKnownSnapshotCreatedAts copies the commit timestamps that existing records for a snapshot
// ID into the empty LastSnapshotCreatedAt / PreviousSnapshotCreatedAt fields of merged that
// reference the same ID, so a writer that does not know a snapshot's timestamp (for example a
// Hibernaut status without it) never erases a known one. A snapshot's commit time never changes.
func fillKnownSnapshotCreatedAts(merged, existing *WorkloadState) {
	known := make(map[string]string, 2)
	for _, ref := range [][2]string{
		{existing.PreviousSnapshotID, existing.PreviousSnapshotCreatedAt},
		{existing.LastSnapshotID, existing.LastSnapshotCreatedAt},
	} {
		if id, ts := strings.TrimSpace(ref[0]), strings.TrimSpace(ref[1]); id != "" && ts != "" {
			known[id] = ts
		}
	}
	if strings.TrimSpace(merged.LastSnapshotCreatedAt) == "" {
		if ts, ok := known[strings.TrimSpace(merged.LastSnapshotID)]; ok {
			merged.LastSnapshotCreatedAt = ts
		}
	}
	if strings.TrimSpace(merged.PreviousSnapshotCreatedAt) == "" {
		if ts, ok := known[strings.TrimSpace(merged.PreviousSnapshotID)]; ok {
			merged.PreviousSnapshotCreatedAt = ts
		}
	}
}

func (c *Client) getOptionalObjectMetadata(ctx context.Context, objectName string) (*ObjectMetadata, bool, error) {
	meta, err := c.GetObjectMetadata(ctx, objectName)
	if err == nil {
		return meta, false, nil
	}
	var statusErr *gcsHTTPStatusError
	if errors.As(err, &statusErr) && statusErr.StatusCode == http.StatusNotFound {
		return nil, true, nil
	}
	return nil, false, err
}

// SaveWorkloadState writes the logical workload checkpoint state to GCS using
// ifGenerationMatch CAS with up to 3 read-modify-merge attempts on HTTP 412 so
// stale updates never clobber a newer PreemptionCount or LastSnapshotID.
func (c *Client) SaveWorkloadState(ctx context.Context, st WorkloadState) error {
	return c.SaveWorkloadStateExcludingSnapshots(ctx, st)
}

// SaveWorkloadStateExcludingSnapshots behaves like SaveWorkloadState, except any snapshot ID
// listed in excludedSnapshotIDs is treated as intentionally pruned/expired and will never be
// carried back from an existing state.json under node-to-controller NTP clock skew before
// asynchronous object deletion completes. Concurrent newer preemptions referencing a different
// snapshot ID remain protected by the merge check.
func (c *Client) SaveWorkloadStateExcludingSnapshots(ctx context.Context, st WorkloadState, excludedSnapshotIDs ...string) error {
	_, err := c.SaveWorkloadStateWithOptions(ctx, st, WorkloadStateSaveOptions{
		ExcludedSnapshotIDs: excludedSnapshotIDs,
	})
	return err
}

func workloadStateSlotHasNewCharge(cur, base WorkloadStateSlot) bool {
	cur = normalizeWorkloadStateSlot(cur)
	base = normalizeWorkloadStateSlot(base)
	if cur.Exhausted && !base.Exhausted {
		return true
	}
	if isSecurityExhaustionSlot(cur) && !isSecurityExhaustionSlot(base) {
		return true
	}
	return cur.Attempts > base.Attempts ||
		cur.Interruptions > base.Interruptions ||
		cur.PostRestoreCrashCount > base.PostRestoreCrashCount
}

func evaluateHealthyResetGuard(
	existing *WorkloadState,
	st WorkloadState,
	opts WorkloadStateSaveOptions,
	hasBaseline bool,
	baseEpoch uint64,
	baseSlot WorkloadStateSlot,
) (skip bool, exEpoch uint64, exSlot WorkloadStateSlot) {
	if existing == nil {
		return opts.OnlyIfExists || opts.ExpectedResetEpoch != nil || opts.ExpectedResetSlot != nil || hasBaseline, 0, WorkloadStateSlot{}
	}
	resetID := cmp.Or(strings.TrimSpace(opts.ResetSnapshotID), strings.TrimSpace(st.LastSnapshotID))
	resetBkt := strings.TrimSpace(opts.ResetSnapshotBucket)
	if strings.TrimSpace(opts.ResetSnapshotID) == "" {
		resetBkt = strings.TrimSpace(st.SnapshotBucket)
	}
	exLastID := strings.TrimSpace(existing.LastSnapshotID)
	exLastBkt := strings.TrimSpace(existing.SnapshotBucket)
	if existing.Ext != nil {
		exEpoch = existing.Ext.ResetEpoch
		if s, ok := existing.Ext.FindSlot(resetID, resetBkt); ok {
			exSlot = normalizeWorkloadStateSlot(s)
		} else if resetBkt != exLastBkt {
			if s, ok := existing.Ext.FindSlot(resetID, exLastBkt); ok {
				exSlot = normalizeWorkloadStateSlot(s)
			}
		}
	}
	// Never compare UpdatedAt here: routine controller syncs advance UpdatedAt
	// without changing the snapshot, epoch, phase, or failure charges.
	if resetID == "" || exLastID != resetID {
		return true, exEpoch, exSlot
	}
	if resetBkt != "" && exLastBkt != "" && exLastBkt != resetBkt {
		return true, exEpoch, exSlot
	}
	if strings.EqualFold(strings.TrimSpace(existing.Phase), "Failed") {
		return true, exEpoch, exSlot
	}
	if opts.ExpectedResetEpoch != nil && exEpoch != *opts.ExpectedResetEpoch {
		return true, exEpoch, exSlot
	}
	if opts.ExpectedResetSlot != nil && workloadStateSlotHasNewCharge(exSlot, *opts.ExpectedResetSlot) {
		return true, exEpoch, exSlot
	}
	if hasBaseline && (exEpoch != baseEpoch || workloadStateSlotHasNewCharge(exSlot, baseSlot)) {
		return true, exEpoch, exSlot
	}
	return false, exEpoch, exSlot
}

// SaveWorkloadStateWithOptions writes the logical workload checkpoint state using
// ifGenerationMatch CAS with up to 3 read-modify-merge attempts, returning the persisted
// state (or (nil, nil) when OnlyIfExists is set and no prior object exists).
func (c *Client) SaveWorkloadStateWithOptions(ctx context.Context, st WorkloadState, opts WorkloadStateSaveOptions) (*WorkloadState, error) {
	if opts.ResetSkipped != nil {
		*opts.ResetSkipped = false
	}
	if SanitizeLogicalKey(st.LogicalKey) == "" {
		return nil, fmt.Errorf("empty WorkloadState.LogicalKey")
	}
	if st.Ext != nil {
		if st.Ext.V != 0 && st.Ext.V != WorkloadStateExtVersion {
			return nil, fmt.Errorf("unsupported WorkloadState.Ext.V %d (want %d)", st.Ext.V, WorkloadStateExtVersion)
		}
		st.Ext = st.Ext.Clone()
		st.Ext.V = WorkloadStateExtVersion
	}
	if st.UpdatedAt.IsZero() {
		st.UpdatedAt = time.Now().UTC()
	} else {
		st.UpdatedAt = st.UpdatedAt.UTC()
	}
	if opts.SecuritySlotOnly {
		opts.OnlyIfExists = true
	}
	if opts.SecuritySlotOnly || opts.PreserveExistingSelection {
		opts.NewSnapshotCommit = false
		opts.BumpResetEpoch = false
	}
	var excludedSet map[string]bool
	for _, rawID := range opts.ExcludedSnapshotIDs {
		if id := strings.TrimSpace(rawID); id != "" {
			if excludedSet == nil {
				excludedSet = make(map[string]bool, len(opts.ExcludedSnapshotIDs))
			}
			excludedSet[id] = true
		}
	}
	objName := c.workloadStateObjectName(st.LogicalKey)

	var (
		lastErr          error
		hasResetBaseline bool
		resetBaseEpoch   uint64
		resetBaseSlot    WorkloadStateSlot
	)
	for attempt := 0; attempt < 3; attempt++ {
		meta, notFound, metaErr := c.getOptionalObjectMetadata(ctx, objName)
		if metaErr != nil {
			return nil, metaErr
		}

		var existing *WorkloadState
		priorSignedV2 := false
		priorUnverified := false
		dlNotFound := false
		ifGen := ""
		if notFound {
			if opts.OnlyIfExists {
				return nil, nil
			}
			ifGen = "0"
		} else {
			if meta != nil && strings.TrimSpace(meta.Generation) != "" {
				ifGen = strings.TrimSpace(meta.Generation)
			}
			var rawExisting []byte
			var dlErr error
			rawExisting, dlNotFound, dlErr = c.downloadOptionalBytesWithRetry(ctx, objName)
			if dlErr != nil {
				return nil, dlErr
			}
			if dlNotFound {
				if opts.OnlyIfExists {
					return nil, nil
				}
				ifGen = "0"
			} else if len(rawExisting) == 0 {
				priorUnverified = true
				emptyErr := errors.New("empty state.json body")
				metrics.Default().RecordWorkloadStateMalformedPrior("empty")
				logWorkloadStateMalformedPrior(c.Bucket, st.LogicalKey, "empty", emptyErr)
				if c.RequireSignedManifests && !opts.NewSnapshotCommit {
					return nil, fmt.Errorf("prior workload state %q is empty: %w", st.LogicalKey, emptyErr)
				}
			} else {
				parsed, uErr := decodeWorkloadState(rawExisting)
				if uErr != nil {
					priorUnverified = true
					metrics.Default().RecordWorkloadStateMalformedPrior("unmarshal")
					logWorkloadStateMalformedPrior(c.Bucket, st.LogicalKey, "unmarshal", uErr)
					if c.RequireSignedManifests && !opts.NewSnapshotCommit {
						return nil, fmt.Errorf("prior workload state %q is malformed JSON: %w", st.LogicalKey, uErr)
					}
				} else {
					if strings.TrimSpace(parsed.HMACV2) != "" && strings.TrimSpace(parsed.HMACSHA256) != "" {
						priorSignedV2 = true
					}
					if vErr := c.verifyWorkloadStateSignatureWithResult(&parsed, !c.RequireSignedManifests); vErr != nil {
						priorUnverified = true
						metrics.Default().RecordWorkloadStateMalformedPrior("signature")
						logWorkloadStateMalformedPrior(c.Bucket, st.LogicalKey, "signature", vErr)
						if c.RequireSignedManifests && !opts.NewSnapshotCommit {
							return nil, fmt.Errorf("prior workload state %q failed signature verification: %w", st.LogicalKey, vErr)
						}
					} else {
						existing = &parsed
					}
				}
			}
		}

		if opts.SecuritySlotOnly && existing == nil {
			return nil, nil
		}
		if opts.SecuritySlotOnly && len(c.ManifestHMACKey) == 0 && len(excludedSet) == 0 {
			return existing, nil
		}
		if opts.BumpResetEpoch {
			skip, exEpoch, exSlot := evaluateHealthyResetGuard(existing, st, opts, hasResetBaseline, resetBaseEpoch, resetBaseSlot)
			if skip {
				if opts.ResetSkipped != nil {
					*opts.ResetSkipped = true
				}
				return existing, nil
			}
			if !notFound && !dlNotFound && (strings.TrimSpace(ifGen) == "" || strings.TrimSpace(ifGen) == "0") {
				return nil, fmt.Errorf("refusing unversioned healthy reset write for %q: missing object generation", st.LogicalKey)
			}
			if existing != nil && !hasResetBaseline {
				hasResetBaseline = true
				resetBaseEpoch = exEpoch
				resetBaseSlot = exSlot
			}
		}
		staleWriter := isStaleEpochWriter(existing, st, opts)
		if len(c.ManifestHMACKey) > 0 && staleWriter &&
			len(excludedSet) == 0 && !hasSurvivingSecuritySlot(existing, st, opts) {
			return existing, nil
		}
		var candidate WorkloadState
		if opts.PreserveExistingSelection && !staleWriter {
			if len(c.ManifestHMACKey) == 0 || (existing == nil && priorUnverified) {
				return existing, nil
			}
			var write bool
			var pErr error
			candidate, write, pErr = c.mergeWorkloadStatePreservingSelection(ctx, existing, st, opts, excludedSet)
			if pErr != nil {
				return nil, pErr
			}
			if !write {
				return existing, nil
			}
		} else {
			candidate = mergeWorkloadStateWithOptions(existing, st, func(ex *WorkloadState) bool {
				if ex != nil && len(excludedSet) > 0 && excludedSet[strings.TrimSpace(ex.LastSnapshotID)] {
					return false
				}
				missing, mErr := c.workloadStateSnapshotMissing(ctx, ex)
				return mErr != nil || !missing
			}, opts, excludedSet)
		}
		if existing != nil && len(excludedSet) > 0 &&
			(excludedSet[strings.TrimSpace(existing.LastSnapshotID)] || excludedSet[strings.TrimSpace(existing.PreviousSnapshotID)]) &&
			!existing.UpdatedAt.IsZero() && !candidate.UpdatedAt.After(existing.UpdatedAt) {
			candidate.UpdatedAt = existing.UpdatedAt.Add(time.Millisecond)
		}
		candidate.UpdatedAt = candidate.UpdatedAt.UTC()
		if len(c.ManifestHMACKey) > 0 {
			sig, sigErr := ComputeWorkloadStateHMAC(candidate, c.ManifestHMACKey)
			if sigErr != nil {
				return nil, fmt.Errorf("sign WorkloadState: %w", sigErr)
			}
			keyID := c.ManifestHMACKeyID
			if keyID == "" {
				keyID = DeriveHMACKeyID(c.ManifestHMACKey)
			}
			candidate.HMACKeyID = keyID
			candidate.HMACSHA256 = sig
			if candidate.Ext != nil {
				sigV2, sigV2Err := ComputeWorkloadStateHMACV2(candidate, c.ManifestHMACKey)
				if sigV2Err != nil {
					return nil, fmt.Errorf("sign WorkloadState v2: %w", sigV2Err)
				}
				candidate.HMACV2 = sigV2
			} else {
				candidate.HMACV2 = ""
			}
		} else {
			// Without a signing key, emit legacy-only v1 (omit both ext and hmacV2)
			// and refuse to silently downgrade an existing signed v2 record to unsigned.
			if priorSignedV2 || (existing != nil && (existing.V2Verified ||
				(strings.TrimSpace(existing.HMACV2) != "" && strings.TrimSpace(existing.HMACSHA256) != ""))) {
				return nil, fmt.Errorf("refusing to overwrite signed WorkloadState v2 %q without a configured manifest HMAC key", st.LogicalKey)
			}
			candidate.Ext = nil
			candidate.HMACKeyID = ""
			candidate.HMACSHA256 = ""
			candidate.HMACV2 = ""
			candidate.V1Verified = false
			candidate.V2Verified = false
		}
		data, mErr := json.Marshal(candidate)
		if mErr != nil {
			return nil, fmt.Errorf("marshal WorkloadState: %w", mErr)
		}
		_, upErr := c.uploadBytesWithGenerationMatch(ctx, objName, data, "application/json", ifGen)
		if upErr == nil {
			return &candidate, nil
		}
		lastErr = upErr
		var stErr *gcsHTTPStatusError
		isS3Conflict := c.IsS3() && errors.As(upErr, &stErr) && stErr.StatusCode == http.StatusConflict
		if !errors.Is(upErr, ErrPreconditionFailed) && !isS3Conflict {
			return nil, upErr
		}
	}
	return nil, fmt.Errorf("SaveWorkloadState CAS failed after 3 attempts for %s: %w", st.LogicalKey, lastErr)
}

func (c *Client) verifyPreviousSnapshotCommitted(ctx context.Context, st WorkloadState, snapID, bucket, container string) (string, string, bool, error) {
	bkt := cmp.Or(strings.TrimSpace(bucket), strings.TrimSpace(c.Bucket))
	cont := strings.TrimSpace(container)
	if bkt == "" || cont == "" || snapID == "" {
		return "", "", false, fmt.Errorf("workload state %q does not record previous snapshot bucket, container, and ID", st.LogicalKey)
	}
	client := c.WithBucket(bkt)
	ns := strings.TrimSpace(st.Namespace)
	if c.NamespaceIsolation {
		if ns == "" {
			return "", "", false, fmt.Errorf("workload state %q does not record its namespace", st.LogicalKey)
		}
		client = client.WithNamespace(ns)
	}
	idx, err := client.VerifySnapshotCommitted(ctx, snapID, cont)
	if err != nil {
		if IsTransientVerificationError(err) || errors.Is(err, context.DeadlineExceeded) || errors.Is(err, context.Canceled) {
			return "", "", false, err
		}
		return "", "", false, nil
	}
	if ns != "" && idx != nil {
		if idxNS := strings.TrimSpace(idx.Namespace); idxNS != "" && idxNS != ns {
			return "", "", false, nil
		}
	}
	return cont, bkt, true, nil
}

func (c *Client) mergeWorkloadStatePreservingSelection(
	ctx context.Context,
	existing *WorkloadState,
	st WorkloadState,
	opts WorkloadStateSaveOptions,
	excludedSet map[string]bool,
) (WorkloadState, bool, error) {
	pID := strings.TrimSpace(st.PreviousSnapshotID)
	pBkt := strings.TrimSpace(st.PreviousSnapshotBucket)
	if pID == "" || st.Ext == nil || (len(excludedSet) > 0 && excludedSet[pID]) {
		return WorkloadState{}, false, nil
	}
	var pSlots []WorkloadStateSlot
	for _, raw := range st.Ext.Slots {
		s := normalizeWorkloadStateSlot(raw)
		if s.SnapshotID == pID && s.Bucket == pBkt {
			pSlots = append(pSlots, s)
		}
	}
	if len(pSlots) == 0 {
		return WorkloadState{}, false, nil
	}
	pOnly := st
	pOnly.Ext = st.Ext.Clone()
	pOnly.Ext.Slots = pSlots
	preserveOpts := opts
	preserveOpts.NewSnapshotCommit = false
	preserveOpts.BumpResetEpoch = false
	preserveOpts.PreserveExistingSelection = false

	contHint := strings.TrimSpace(st.ContainerName)
	if contHint == "" && existing != nil {
		contHint = strings.TrimSpace(existing.ContainerName)
	}
	verifyPrev := func(candBkt string) (string, string, bool, error) {
		var (
			resCont string
			resBkt  string
			ok      bool
			vErr    error
		)
		if opts.VerifyPreviousSnapshotCommitted != nil {
			resCont, resBkt, ok, vErr = opts.VerifyPreviousSnapshotCommitted(ctx, pID, candBkt, contHint)
		} else {
			resCont, resBkt, ok, vErr = c.verifyPreviousSnapshotCommitted(ctx, st, pID, candBkt, contHint)
		}
		if vErr != nil {
			return "", "", false, fmt.Errorf("verify previous snapshot %s before saving WorkloadState %q: %w", pID, st.LogicalKey, vErr)
		}
		return strings.TrimSpace(resCont), strings.TrimSpace(resBkt), ok, nil
	}
	rewriteEmptySlotBucket := func(slots []WorkloadStateSlot, targetBkt string) {
		for i := range slots {
			if slots[i].SnapshotID == pID && slots[i].Bucket == "" {
				slots[i].Bucket = targetBkt
			}
		}
	}
	withCarriedEmptyBucketSlot := func(ex *WorkloadState, targetBkt string) *WorkloadState {
		if ex == nil || ex.Ext == nil || targetBkt == "" {
			return ex
		}
		exSlot, found := ex.Ext.FindSlot(pID, "")
		if !found {
			return ex
		}
		exCopy := *ex
		exCopy.Ext = ex.Ext.Clone()
		exSlot.Bucket = targetBkt
		exCopy.Ext.Slots = append(exCopy.Ext.Slots, exSlot)
		return &exCopy
	}

	exPrevBkt := ""
	if existing != nil {
		exLast := strings.TrimSpace(existing.LastSnapshotID)
		exLastBkt := strings.TrimSpace(existing.SnapshotBucket)
		exPrev := strings.TrimSpace(existing.PreviousSnapshotID)
		exPrevBkt = strings.TrimSpace(existing.PreviousSnapshotBucket)
		if exLast != "" {
			matchesLast := exLast == pID && exLastBkt == pBkt
			matchesPrev := exPrev == pID && exPrevBkt == pBkt
			merged := *existing
			exForMerge := existing
			verifiedCont := ""
			if !matchesLast && !matchesPrev {
				// Resolve symmetric missing-bucket matches only when ID matches
				// and exactly one side omits the bucket; never conflate two
				// distinct non-empty buckets.
				if exLast == pID && (pBkt == "") != (exLastBkt == "") {
					candBkt := cmp.Or(pBkt, exLastBkt)
					resCont, resBkt, ok, vErr := verifyPrev(candBkt)
					if vErr != nil {
						return WorkloadState{}, false, vErr
					}
					if !ok || resBkt != candBkt {
						return WorkloadState{}, false, nil
					}
					verifiedCont = resCont
					if pBkt == "" {
						rewriteEmptySlotBucket(pOnly.Ext.Slots, candBkt)
					} else {
						merged.SnapshotBucket = pBkt
						exForMerge = withCarriedEmptyBucketSlot(existing, pBkt)
					}
					matchesLast = true
				} else if exPrev == pID && (pBkt == "") != (exPrevBkt == "") {
					candBkt := cmp.Or(pBkt, exPrevBkt)
					resCont, resBkt, ok, vErr := verifyPrev(candBkt)
					if vErr != nil {
						return WorkloadState{}, false, vErr
					}
					if !ok || resBkt != candBkt {
						return WorkloadState{}, false, nil
					}
					verifiedCont = resCont
					if pBkt == "" {
						rewriteEmptySlotBucket(pOnly.Ext.Slots, candBkt)
					} else {
						merged.PreviousSnapshotBucket = pBkt
						exForMerge = withCarriedEmptyBucketSlot(existing, pBkt)
					}
					matchesPrev = true
				}
			}
			attachPrev := !matchesLast && !matchesPrev && exLast != pID && exPrev == ""
			if !matchesLast && !matchesPrev && !attachPrev {
				// Unrelated stored selection: skip writing and let callers treat as synced.
				return WorkloadState{}, false, nil
			}
			if attachPrev {
				merged.PreviousSnapshotID = pID
				merged.PreviousSnapshotBucket = pBkt
				merged.PreviousSnapshotCreatedAt = strings.TrimSpace(st.PreviousSnapshotCreatedAt)
			}
			merged.PreemptionCount = max(merged.PreemptionCount, st.PreemptionCount)
			merged.ColdRestartCount = max(merged.ColdRestartCount, st.ColdRestartCount)
			if strings.TrimSpace(merged.ContainerName) == "" {
				merged.ContainerName = cmp.Or(strings.TrimSpace(st.ContainerName), verifiedCont)
			}
			if merged.UpdatedAt.IsZero() ||
				(strings.TrimSpace(existing.HibernautUID) == strings.TrimSpace(st.HibernautUID) && st.UpdatedAt.After(merged.UpdatedAt)) {
				merged.UpdatedAt = st.UpdatedAt
			}
			fillKnownSnapshotCreatedAts(&merged, &st)
			merged.Ext = mergeWorkloadStateExt(exForMerge, pOnly, &merged, true, preserveOpts, excludedSet)
			return merged, true, nil
		}
		if strings.EqualFold(strings.TrimSpace(existing.Phase), "Failed") || exPrev == "" || exPrev != pID ||
			(pBkt != "" && exPrevBkt != "" && exPrevBkt != pBkt) {
			// Preserve deliberate clears, terminal Failed halts, and unrelated previous records.
			return WorkloadState{}, false, nil
		}
	}

	wantBkt := cmp.Or(pBkt, exPrevBkt)
	resCont, resBkt, ok, vErr := verifyPrev(wantBkt)
	if vErr != nil {
		return WorkloadState{}, false, vErr
	}
	if !ok {
		return WorkloadState{}, false, nil
	}
	if wantBkt != "" && resBkt != wantBkt {
		return WorkloadState{}, false, nil
	}
	resolvedBkt := cmp.Or(resBkt, wantBkt)
	promoted := pOnly
	promoted.LastSnapshotID = pID
	promoted.SnapshotBucket = resolvedBkt
	promoted.LastSnapshotCreatedAt = strings.TrimSpace(st.PreviousSnapshotCreatedAt)
	if promoted.LastSnapshotCreatedAt == "" && existing != nil {
		promoted.LastSnapshotCreatedAt = strings.TrimSpace(existing.PreviousSnapshotCreatedAt)
	}
	promoted.PreviousSnapshotID = ""
	promoted.PreviousSnapshotBucket = ""
	promoted.PreviousSnapshotCreatedAt = ""
	if resCont != "" {
		promoted.ContainerName = resCont
	}
	exForMerge := existing
	if exPrevBkt == "" && resolvedBkt != "" {
		exForMerge = withCarriedEmptyBucketSlot(existing, resolvedBkt)
	}
	if pBkt == "" && resolvedBkt != "" {
		rewriteEmptySlotBucket(promoted.Ext.Slots, resolvedBkt)
	}
	if strings.TrimSpace(promoted.Ext.TemplateHashV2) == "" && existing != nil && existing.Ext != nil {
		promoted.Ext.TemplateHashV2 = strings.TrimSpace(existing.Ext.TemplateHashV2)
	}
	return mergeWorkloadStateWithOptions(exForMerge, promoted, nil, preserveOpts, excludedSet), true, nil
}

// LoadWorkloadState loads a previously persisted logical workload state from GCS.
// If no state.json exists for logicalKey (HTTP 404), it returns (nil, nil) immediately
// without retrying.
func (c *Client) LoadWorkloadState(ctx context.Context, logicalKey string) (*WorkloadState, error) {
	if SanitizeLogicalKey(logicalKey) == "" {
		return nil, nil
	}
	objName := c.workloadStateObjectName(logicalKey)
	body, notFound, err := c.downloadOptionalBytesWithRetry(ctx, objName)
	if err != nil {
		return nil, err
	}
	if notFound {
		return nil, nil
	}
	st, err := decodeWorkloadState(body)
	if err != nil {
		return nil, &workloadStateIntegrityError{
			msg: fmt.Sprintf("parse WorkloadState %s: %v", objName, err),
			err: err,
		}
	}
	if SanitizeLogicalKey(st.LogicalKey) != "" && SanitizeLogicalKey(st.LogicalKey) != SanitizeLogicalKey(logicalKey) {
		return nil, &workloadStateIntegrityError{
			msg: fmt.Sprintf("workload state %s logicalKey mismatch: got %q, want %q", objName, st.LogicalKey, logicalKey),
		}
	}
	if err := c.verifyWorkloadStateSignatureWithResult(&st, false); err != nil {
		return nil, err
	}
	return &st, nil
}

// DeleteWorkloadState removes the persisted state.json for logicalKey from GCS.
func (c *Client) DeleteWorkloadState(ctx context.Context, logicalKey string) error {
	if SanitizeLogicalKey(logicalKey) == "" {
		return nil
	}
	return c.deleteObjectWithRetry(ctx, c.workloadStateObjectName(logicalKey))
}

func (c *Client) storageURIScheme() string {
	if c != nil && c.IsS3() {
		return "s3"
	}
	return "gs"
}

// WorkloadStateURI returns the gs:// or s3:// URI of logicalKey's state.json, or "" when
// c, its Bucket, or logicalKey is empty.
func (c *Client) WorkloadStateURI(logicalKey string) string {
	if c == nil || strings.TrimSpace(c.Bucket) == "" || SanitizeLogicalKey(logicalKey) == "" {
		return ""
	}
	return fmt.Sprintf("%s://%s/%s", c.storageURIScheme(), strings.TrimSpace(c.Bucket), c.workloadStateObjectName(logicalKey))
}

// SnapshotPrefixURI returns the gs:// or s3:// URI prefix for contentUID under c's configured
// Prefix and Namespace, or "" when c, its Bucket, or contentUID is empty.
func (c *Client) SnapshotPrefixURI(contentUID string) string {
	contentUID = strings.TrimSpace(contentUID)
	if c == nil || strings.TrimSpace(c.Bucket) == "" || contentUID == "" {
		return ""
	}
	root := c.snapshotRootPrefix()
	prefix := fmt.Sprintf("%s/", contentUID)
	if root != "" {
		prefix = fmt.Sprintf("%s/%s/", root, contentUID)
	}
	return fmt.Sprintf("%s://%s/%s", c.storageURIScheme(), strings.TrimSpace(c.Bucket), prefix)
}

// LoadWorkloadStateWithGeneration is LoadWorkloadState plus the GCS object generation of the
// returned state.json, for DeleteWorkloadStateIfGenerationMatch. The generation is read
// before the content, so a concurrent rewrite can only make the returned generation older
// than the returned content, and a later generation-matched delete then fails closed with
// HTTP 412 instead of deleting state the caller never inspected. It returns (nil, "", nil)
// when no state.json exists.
func (c *Client) LoadWorkloadStateWithGeneration(ctx context.Context, logicalKey string) (*WorkloadState, string, error) {
	if SanitizeLogicalKey(logicalKey) == "" {
		return nil, "", nil
	}
	meta, notFound, err := c.getOptionalObjectMetadata(ctx, c.workloadStateObjectName(logicalKey))
	if err != nil {
		return nil, "", err
	}
	if notFound || meta == nil {
		return nil, "", nil
	}
	st, err := c.LoadWorkloadState(ctx, logicalKey)
	if err != nil || st == nil {
		return st, "", err
	}
	return st, strings.TrimSpace(meta.Generation), nil
}

// DeleteWorkloadStateIfGenerationMatch deletes the state.json for logicalKey only while its
// GCS generation still equals generation (ifGenerationMatch). It returns an error wrapping
// ErrPreconditionFailed when someone rewrote the state in the meantime (HTTP 412, never
// retried), nil when the delete succeeded or the object is already gone, and refuses an
// unconditional delete when generation is empty.
func (c *Client) DeleteWorkloadStateIfGenerationMatch(ctx context.Context, logicalKey, generation string) error {
	if SanitizeLogicalKey(logicalKey) == "" {
		return nil
	}
	generation = strings.TrimSpace(generation)
	if generation == "" || generation == "0" {
		return fmt.Errorf("refusing unconditional delete of WorkloadState %s: unknown GCS generation %q", logicalKey, generation)
	}
	return c.deleteObjectWithGenerationMatchRetry(ctx, c.workloadStateObjectName(logicalKey), generation)
}

// SnapshotCommitIndexMissing reports whether the gcs-index.json commit marker of snapshot
// contentUID for containerName definitively does not exist in this client's bucket and
// namespace. It returns (true, nil) only for an HTTP 404. A marker that exists returns
// (false, nil) even if VerifySnapshotCommitted would reject it (HMAC keyId or signature
// mismatch, corrupt JSON, failed metadata validation, missing manifest or pstree), and every
// other failure (5xx, 401, 403, 429, timeouts, network errors) is returned as an error, so
// callers never mistake an outage or a permission problem for absence.
// SnapshotIndexObjectName returns the object path of gcs-index.json for contentUID/containerName.
func (c *Client) SnapshotIndexObjectName(contentUID, containerName string) string {
	return fmt.Sprintf("%s/%s", c.objectPrefix(strings.TrimSpace(contentUID), strings.TrimSpace(containerName)), indexFileName)
}

func (c *Client) SnapshotCommitIndexMissing(ctx context.Context, contentUID, containerName string) (bool, error) {
	contentUID = strings.TrimSpace(contentUID)
	containerName = strings.TrimSpace(containerName)
	if c == nil || contentUID == "" || containerName == "" {
		return false, fmt.Errorf("snapshot commit index lookup needs a contentUID and a containerName (got %q, %q)", contentUID, containerName)
	}
	_, notFound, err := c.getOptionalObjectMetadata(ctx, fmt.Sprintf("%s/%s", c.objectPrefix(contentUID, containerName), indexFileName))
	if err != nil {
		return false, err
	}
	return notFound, nil
}

// workloadStateSnapshotMissing reports whether ws.LastSnapshotID definitively no longer
// exists: its gcs-index.json returned HTTP 404 in the recorded ws.SnapshotBucket for the
// recorded ws.ContainerName (and recorded ws.Namespace under NamespaceIsolation). An
// unrecorded location is an error, never a definitive answer.
func (c *Client) workloadStateSnapshotMissing(ctx context.Context, ws *WorkloadState) (bool, error) {
	if c == nil || ws == nil {
		return false, errors.New("missing client or workload state")
	}
	bucket := strings.TrimSpace(ws.SnapshotBucket)
	container := strings.TrimSpace(ws.ContainerName)
	snapID := strings.TrimSpace(ws.LastSnapshotID)
	if bucket == "" || container == "" || snapID == "" {
		return false, fmt.Errorf("workload state %q does not record the snapshot bucket, container, and ID", ws.LogicalKey)
	}
	client := c.WithBucket(bucket)
	if c.NamespaceIsolation {
		ns := strings.TrimSpace(ws.Namespace)
		if ns == "" {
			return false, fmt.Errorf("workload state %q does not record its namespace", ws.LogicalKey)
		}
		client = client.WithNamespace(ns)
	}
	return client.SnapshotCommitIndexMissing(ctx, snapID, container)
}

// ReferencedWorkloadSnapshots returns the set of snapshot IDs currently referenced
// by active WorkloadState files in GCS (updated within maxAge when maxAge > 0) so
// orphan garbage collection on one worker cluster never deletes a snapshot that is
// awaiting MultiKueue restoration on another cluster. Objects whose GCS metadata
// timestamp already exceeds max(maxAge, 7d) are skipped before download, while active
// corrupt or tampered state.json files fail closed.
func (c *Client) ReferencedWorkloadSnapshots(ctx context.Context, maxAge time.Duration) (map[string]bool, error) {
	return c.ReferencedWorkloadSnapshotsAt(ctx, time.Now(), maxAge)
}

// ReferencedWorkloadSnapshotsAt evaluates active WorkloadState references relative
// to caller-supplied reference clock now (falling back to time.Now() when now is zero).
func (c *Client) ReferencedWorkloadSnapshotsAt(ctx context.Context, now time.Time, maxAge time.Duration) (map[string]bool, error) {
	refs, _, err := c.ReferencedWorkloadSnapshotsWithBucketsAt(ctx, now, maxAge)
	return refs, err
}

// IsHTTPStatusCode reports whether err wraps a GCS/S3 HTTP error with the given status code.
func IsHTTPStatusCode(err error, statusCode int) bool {
	if err == nil {
		return false
	}
	var statusErr *gcsHTTPStatusError
	return errors.As(err, &statusErr) && statusErr.StatusCode == statusCode
}

const workloadStateDownloadConcurrency = 16

// ReferencedWorkloadSnapshotsWithBucketsAt evaluates active WorkloadState references
// relative to now and returns both the referenced snapshot IDs and the set of bucket
// names explicitly referenced by active SnapshotBucket or PreviousSnapshotBucket fields.
func (c *Client) ReferencedWorkloadSnapshotsWithBucketsAt(ctx context.Context, now time.Time, maxAge time.Duration) (map[string]bool, map[string]bool, error) {
	items, err := c.listObjectsWithPrefix(ctx, c.workloadsBasePrefix())
	if err != nil {
		return nil, nil, err
	}
	refs := make(map[string]bool)
	refBuckets := make(map[string]bool)
	if now.IsZero() {
		now = time.Now()
	}
	maxObjectAge := maxAge
	if maxObjectAge > 0 && maxObjectAge < 7*24*time.Hour {
		maxObjectAge = 7 * 24 * time.Hour
	}
	isExpiredObjectMeta := func(item gcsListItem) bool {
		if maxObjectAge <= 0 {
			return false
		}
		metaTimeRaw := strings.TrimSpace(item.Updated)
		if metaTimeRaw == "" {
			metaTimeRaw = strings.TrimSpace(item.TimeCreated)
		}
		if metaTimeRaw == "" {
			return false
		}
		metaTS, pErr := time.Parse(time.RFC3339Nano, metaTimeRaw)
		return pErr == nil && !metaTS.IsZero() && now.Sub(metaTS) > maxObjectAge
	}
	candidates := make([]gcsListItem, 0, len(items))
	for _, item := range items {
		if !strings.HasSuffix(item.Name, "/state.json") {
			continue
		}
		if isExpiredObjectMeta(item) {
			continue
		}
		candidates = append(candidates, item)
	}
	if len(candidates) == 0 {
		return refs, refBuckets, nil
	}

	var mu sync.Mutex
	eg, egCtx := errgroup.WithContext(ctx)
	eg.SetLimit(workloadStateDownloadConcurrency)
	for _, item := range candidates {
		itemName := item.Name
		eg.Go(func() error {
			data, notFound, dErr := c.downloadOptionalBytesWithRetry(egCtx, itemName)
			if dErr != nil {
				return fmt.Errorf("read workload state %s: %w", itemName, dErr)
			}
			if notFound {
				return nil
			}
			st, err := decodeWorkloadState(data)
			if err != nil {
				return fmt.Errorf("parse workload state %s: %w", itemName, err)
			}
			if err := c.verifyWorkloadStateSignatureWithResult(&st, !c.RequireSignedManifests); err != nil {
				return fmt.Errorf("verify workload state %s: %w", itemName, err)
			}
			effectiveMaxAge := maxAge
			phase := strings.TrimSpace(st.Phase)
			if (strings.EqualFold(phase, "Suspended") || strings.EqualFold(phase, "Migrating")) && effectiveMaxAge > 0 && effectiveMaxAge < 7*24*time.Hour {
				effectiveMaxAge = 7 * 24 * time.Hour
			}
			if effectiveMaxAge > 0 && !st.UpdatedAt.IsZero() && now.Sub(st.UpdatedAt) > effectiveMaxAge {
				return nil
			}
			lastID := strings.TrimSpace(st.LastSnapshotID)
			prevID := strings.TrimSpace(st.PreviousSnapshotID)
			activeRestoreID := strings.TrimSpace(st.ActiveRestoreSnapshotID)
			snapBkt := strings.TrimSpace(st.SnapshotBucket)
			prevBkt := strings.TrimSpace(st.PreviousSnapshotBucket)

			mu.Lock()
			if lastID != "" {
				refs[lastID] = true
				if snapBkt != "" {
					refBuckets[snapBkt] = true
				}
			}
			if prevID != "" {
				refs[prevID] = true
				if prevBkt != "" {
					refBuckets[prevBkt] = true
				}
			}
			if activeRestoreID != "" {
				refs[activeRestoreID] = true
				if snapBkt != "" {
					refBuckets[snapBkt] = true
				}
			}
			mu.Unlock()
			return nil
		})
	}
	if err := eg.Wait(); err != nil {
		return nil, nil, err
	}
	return refs, refBuckets, nil
}

type DeleteStats struct {
	DeletedObjects int
	ReclaimedBytes int64
	Duration       time.Duration
}

type SnapshotMeta struct {
	ContentUID string
	Committed  bool
	CreatedAt  time.Time
	TotalBytes int64
}

type SnapshotProgress struct {
	ContentUID        string
	Bucket            string
	StartedAt         time.Time
	LastObjectAt      time.Time
	UploadedObjects   int
	UploadedChunks    int
	UploadedBytes     int64
	ChunkSize         int64
	Committed         bool
	AvgThroughputMBps float64
}

// InspectSnapshotProgress summarizes how much of a snapshot (committed or interrupted
// mid-preemption) was uploaded to GCS so operators can estimate total snapshot duration
// even if a Spot VM was hard-terminated before gcs-index.json committed.
func (c *Client) InspectSnapshotProgress(ctx context.Context, contentUID, containerName string) (*SnapshotProgress, error) {
	contentUID = strings.TrimSpace(contentUID)
	if contentUID == "" {
		return nil, fmt.Errorf("empty contentUID")
	}
	if strings.TrimSpace(containerName) == "" {
		containerName = "trainer"
	}
	basePrefix := c.objectPrefix(contentUID, containerName)
	items, err := c.listObjectsWithPrefix(ctx, basePrefix+"/")
	if err != nil {
		return nil, err
	}
	prog := &SnapshotProgress{
		ContentUID: contentUID,
		Bucket:     c.Bucket,
	}
	if ipBytes, notFound, ipErr := c.downloadOptionalBytesWithRetry(ctx, fmt.Sprintf("%s/%s", basePrefix, inProgressFileName)); ipErr == nil && !notFound {
		var ip InProgressSnapshot
		if json.Unmarshal(ipBytes, &ip) == nil {
			prog.StartedAt = ip.StartedAt
			prog.ChunkSize = ip.ChunkSize
		}
	}
	var earliest time.Time
	for _, item := range items {
		if strings.HasSuffix(item.Name, "/"+indexFileName) {
			prog.Committed = true
			continue
		}
		if strings.HasSuffix(item.Name, "/"+inProgressFileName) {
			continue
		}
		prog.UploadedObjects++
		if strings.Contains(item.Name, "/chunks/") {
			prog.UploadedChunks++
		}
		if sz, pErr := strconv.ParseInt(item.Size, 10, 64); pErr == nil {
			prog.UploadedBytes += sz
		}
		if item.TimeCreated != "" {
			if ts, tErr := time.Parse(time.RFC3339Nano, item.TimeCreated); tErr == nil {
				if earliest.IsZero() || ts.Before(earliest) {
					earliest = ts
				}
				if ts.After(prog.LastObjectAt) {
					prog.LastObjectAt = ts
				}
			}
		}
	}
	if prog.Committed && prog.ChunkSize <= 0 {
		if idxBytes, notFound, idxErr := c.downloadOptionalBytesWithRetry(ctx, fmt.Sprintf("%s/%s", basePrefix, indexFileName)); idxErr == nil && !notFound {
			var idx SnapshotIndex
			if json.Unmarshal(idxBytes, &idx) == nil && idx.ChunkSize > 0 {
				prog.ChunkSize = idx.ChunkSize
			}
		}
	}
	if prog.StartedAt.IsZero() && !earliest.IsZero() {
		prog.StartedAt = earliest
	}
	if !prog.StartedAt.IsZero() && !prog.LastObjectAt.IsZero() && prog.LastObjectAt.After(prog.StartedAt) {
		dur := prog.LastObjectAt.Sub(prog.StartedAt)
		prog.AvgThroughputMBps = float64(prog.UploadedBytes) / (1024 * 1024) / max(dur.Seconds(), 0.001)
	}
	return prog, nil
}

// VerifySnapshotCommitted fetches and validates the snapshot's gcs-index.json commit marker
// in GCS, confirming that all chunks and metadata files (manifest.yaml, pstree.img)
// were completely uploaded and recorded.
func (c *Client) VerifySnapshotCommitted(ctx context.Context, contentUID, containerName string) (*SnapshotIndex, error) {
	if strings.TrimSpace(contentUID) == "" {
		return nil, fmt.Errorf("empty contentUID")
	}
	if strings.TrimSpace(containerName) == "" {
		containerName = "trainer"
	}
	basePrefix := c.objectPrefix(contentUID, containerName)
	indexObj := fmt.Sprintf("%s/%s", basePrefix, indexFileName)
	idxBytes, err := c.downloadBytesWithRetry(ctx, indexObj)
	if err != nil {
		return nil, fmt.Errorf("snapshot %s commit index missing or unreadable: %w", contentUID, err)
	}
	var idx SnapshotIndex
	if err := json.Unmarshal(idxBytes, &idx); err != nil {
		return nil, fmt.Errorf("snapshot %s commit index corrupted: %w", contentUID, err)
	}
	if idx.ContentUID != contentUID {
		return nil, fmt.Errorf("snapshot index contentUID mismatch: got %q, want %q", idx.ContentUID, contentUID)
	}
	if err := c.validateSnapshotIndexMetadata(idx, contentUID, containerName); err != nil {
		return nil, err
	}
	if idx.TotalBytes <= 0 || idx.TotalChunks <= 0 {
		return nil, fmt.Errorf("snapshot %s index has zero bytes (%d) or chunks (%d)", contentUID, idx.TotalBytes, idx.TotalChunks)
	}
	if err := c.verifySnapshotIndexSignature(idx); err != nil {
		return nil, err
	}
	hasManifest := false
	hasPstree := false
	for _, f := range idx.Files {
		if f.LinkTarget != "" {
			return nil, fmt.Errorf("snapshot %s index contains disallowed symlink entry %q", contentUID, f.RelPath)
		}
		if _, relErr := validateSnapshotRelPath(f.RelPath); relErr != nil {
			return nil, fmt.Errorf("snapshot %s index contains invalid file path %q: %w", contentUID, f.RelPath, relErr)
		}
		switch f.RelPath {
		case "manifest.yaml", "checkpoint-manifest.yaml":
			hasManifest = f.Size > 0
		case "pstree.img":
			hasPstree = f.Size > 0
		}
	}
	if !hasManifest || !hasPstree {
		return nil, fmt.Errorf("snapshot %s index missing required files (manifest=%v, pstree=%v)", contentUID, hasManifest, hasPstree)
	}
	return &idx, nil
}

// IsTransientVerificationError reports whether an error from VerifySnapshotCommitted
// was caused by a transient GCS/network/auth/HTTP failure (for example 5xx, 429,
// timeout, or token refresh failure) rather than a definitively missing (HTTP 404)
// or permanently corrupt/tampered gcs-index.json commit marker.
func IsTransientVerificationError(err error) bool {
	if err == nil {
		return false
	}
	var httpErr *gcsHTTPStatusError
	if errors.As(err, &httpErr) {
		return httpErr.StatusCode != http.StatusNotFound
	}
	if errors.Is(err, context.DeadlineExceeded) || errors.Is(err, context.Canceled) {
		return true
	}
	var netErr net.Error
	if errors.As(err, &netErr) {
		return true
	}
	return strings.Contains(err.Error(), "commit index missing or unreadable:")
}

type gcsListItem struct {
	Name        string `json:"name"`
	Generation  string `json:"generation"`
	Size        string `json:"size"`
	CRC32C      string `json:"crc32c"`
	TimeCreated string `json:"timeCreated"`
	Updated     string `json:"updated"`
}

type gcsListResponse struct {
	NextPageToken string        `json:"nextPageToken"`
	Prefixes      []string      `json:"prefixes"`
	Items         []gcsListItem `json:"items"`
}

func (c *Client) listPageWithRetry(ctx context.Context, u, targetLabel string) (gcsListResponse, error) {
	if err := c.ValidateEndpoint(); err != nil {
		return gcsListResponse{}, c.redactClientError(err)
	}
	var page gcsListResponse
	err := c.doWithGCSRetry(ctx, "list", targetLabel, func(_ int) error {
		watchdog := newStallWatchdog(ctx, c.effectiveDownloadStallTimeout())
		defer watchdog.Stop()
		attemptCtx := watchdog.Context()

		tok, tokErr := c.getAccessToken(attemptCtx)
		if tokErr != nil {
			return watchdog.NormalizeError(tokErr)
		}
		req, reqErr := http.NewRequestWithContext(attemptCtx, http.MethodGet, u, nil)
		if reqErr != nil {
			return reqErr
		}
		req.Header.Set("Authorization", "Bearer "+tok)
		resp, doErr := c.pickHTTPClient().Do(req)
		if doErr != nil {
			doErr = watchdog.NormalizeError(doErr)
			metrics.Default().RecordGCSRequest("list", metrics.StatusClassFromHTTP(0, doErr))
			return doErr
		}
		watchdog.Touch()
		body, readErr := io.ReadAll(&progressReader{r: resp.Body, watchdog: watchdog})
		resp.Body.Close()
		if readErr != nil {
			readErr = watchdog.NormalizeError(readErr)
			metrics.Default().RecordGCSRequest("list", metrics.StatusClassFromHTTP(0, readErr))
			return readErr
		}
		metrics.Default().RecordGCSRequest("list", metrics.StatusClassFromHTTP(resp.StatusCode, nil))
		if resp.StatusCode == http.StatusOK {
			var parsed gcsListResponse
			if unmarshalErr := json.Unmarshal(body, &parsed); unmarshalErr != nil {
				return fmt.Errorf("decode GCS list response for %s: %w", targetLabel, unmarshalErr)
			}
			page = parsed
			return nil
		}
		ra, hasRA := parseRetryAfterHeader(resp.Header.Get("Retry-After"))
		return &gcsHTTPStatusError{
			Op:         "list",
			ObjectName: targetLabel,
			StatusCode: resp.StatusCode,
			Body:       string(body),
			RetryAfter: ra,
			HasRetry:   hasRA,
		}
	})
	if err != nil {
		return gcsListResponse{}, err
	}
	return page, nil
}

func (c *Client) listObjectsWithPrefix(ctx context.Context, prefix string) ([]gcsListItem, error) {
	var all []gcsListItem
	pageToken := ""
	for {
		var page gcsListResponse
		var err error
		if c.IsS3() {
			err = c.doWithGCSRetry(ctx, "list", prefix, func(_ int) error {
				p, lErr := c.listObjectsV2S3Once(ctx, prefix, "", 1000, pageToken)
				if lErr != nil {
					return lErr
				}
				page = p
				return nil
			})
		} else if c.shouldUseGCSXML() {
			err = c.doWithGCSRetry(ctx, "list", prefix, func(_ int) error {
				p, lErr := c.listObjectsV2GCSXMLOnce(ctx, prefix, "", 1000, pageToken)
				if lErr != nil {
					return lErr
				}
				page = p
				return nil
			})
		} else {
			u := fmt.Sprintf("%s/storage/v1/b/%s/o?prefix=%s&maxResults=1000&fields=nextPageToken,items(name,generation,size,crc32c,timeCreated,updated)",
				c.baseURL(), url.PathEscape(c.Bucket), url.QueryEscape(prefix))
			if pageToken != "" {
				u += "&pageToken=" + url.QueryEscape(pageToken)
			}
			page, err = c.listPageWithRetry(ctx, u, prefix)
			var statusErr *gcsHTTPStatusError
			if err != nil && c.effectiveGCSProtocol() == GCSProtocolAuto &&
				errors.As(err, &statusErr) && isZonalOrRapidStorageJSONRejection(statusErr.StatusCode, statusErr.Body) {
				c.markBucketUsesGCSXML()
				err = c.doWithGCSRetry(ctx, "list", prefix, func(_ int) error {
					p, lErr := c.listObjectsV2GCSXMLOnce(ctx, prefix, "", 1000, pageToken)
					if lErr != nil {
						return lErr
					}
					page = p
					return nil
				})
			}
		}
		if err != nil {
			return nil, err
		}
		all = append(all, page.Items...)
		if page.NextPageToken == "" {
			break
		}
		pageToken = page.NextPageToken
	}
	return all, nil
}

// DeleteObject deletes a single GCS object idempotently (treating 404 Not Found as success)
// using the deadline-bounded retry policy.
func (c *Client) DeleteObject(ctx context.Context, objectName string) error {
	objectName = strings.TrimSpace(objectName)
	if objectName == "" {
		return nil
	}
	return c.deleteObjectWithRetry(ctx, objectName)
}

const defaultGlobalObjectDeleteConcurrency = 128

var (
	globalObjectDeleteSemMu sync.RWMutex
	globalObjectDeleteSemCh = make(chan struct{}, defaultGlobalObjectDeleteConcurrency)
)

func acquireGlobalObjectDeleteSlot(ctx context.Context) (func(), error) {
	globalObjectDeleteSemMu.RLock()
	sem := globalObjectDeleteSemCh
	globalObjectDeleteSemMu.RUnlock()
	if sem == nil {
		return func() {}, nil
	}
	if ctx != nil && ctx.Err() != nil {
		return nil, ctx.Err()
	}
	var ctxDone <-chan struct{}
	if ctx != nil {
		ctxDone = ctx.Done()
	}
	select {
	case sem <- struct{}{}:
		var once sync.Once
		return func() {
			once.Do(func() {
				<-sem
			})
		}, nil
	case <-ctxDone:
		return nil, ctx.Err()
	}
}

func setGlobalObjectDeleteConcurrencyForTest(limit int) func() {
	if limit <= 0 {
		limit = defaultGlobalObjectDeleteConcurrency
	}
	globalObjectDeleteSemMu.Lock()
	prev := globalObjectDeleteSemCh
	globalObjectDeleteSemCh = make(chan struct{}, limit)
	globalObjectDeleteSemMu.Unlock()
	return func() {
		globalObjectDeleteSemMu.Lock()
		globalObjectDeleteSemCh = prev
		globalObjectDeleteSemMu.Unlock()
	}
}

func (c *Client) deleteObjectWithRetry(ctx context.Context, objectName string) error {
	return c.deleteObjectWithGenerationMatchRetry(ctx, objectName, "")
}

// deleteObjectWithGenerationMatchRetry deletes objectName, adding ifGenerationMatch when
// ifGenerationMatch is non-empty. HTTP 404 counts as success; HTTP 412 surfaces as a
// gcsHTTPStatusError wrapping ErrPreconditionFailed and is never retried.
func (c *Client) deleteObjectWithGenerationMatchRetry(ctx context.Context, objectName, ifGenerationMatch string) error {
	return c.doWithGCSRetry(ctx, "delete", objectName, func(_ int) error {
		releaseSlot, semErr := acquireGlobalObjectDeleteSlot(ctx)
		if semErr != nil {
			return semErr
		}
		defer releaseSlot()
		if c.IsS3() {
			return c.deleteObjectS3Once(ctx, objectName, ifGenerationMatch)
		}
		if c.shouldUseGCSXML() {
			return c.deleteObjectGCSXMLOnce(ctx, objectName, ifGenerationMatch)
		}
		if err := c.ValidateEndpoint(); err != nil {
			return c.redactClientError(err)
		}
		watchdog := newStallWatchdog(ctx, c.effectiveDownloadStallTimeout())
		defer watchdog.Stop()
		attemptCtx := watchdog.Context()

		tok, err := c.getAccessToken(attemptCtx)
		if err != nil {
			return watchdog.NormalizeError(err)
		}
		u := fmt.Sprintf("%s/storage/v1/b/%s/o/%s",
			c.baseURL(), url.PathEscape(c.Bucket), url.PathEscape(objectName))
		if ifGenerationMatch != "" {
			u += "?ifGenerationMatch=" + url.QueryEscape(ifGenerationMatch)
		}
		req, err := http.NewRequestWithContext(attemptCtx, http.MethodDelete, u, nil)
		if err != nil {
			return err
		}
		req.Header.Set("Authorization", "Bearer "+tok)
		resp, err := c.pickHTTPClient().Do(req)
		if err != nil {
			err = watchdog.NormalizeError(err)
			metrics.Default().RecordGCSRequest("delete", metrics.StatusClassFromHTTP(0, err))
			return err
		}
		watchdog.Touch()
		body, _ := io.ReadAll(io.LimitReader(&progressReader{r: resp.Body, watchdog: watchdog}, 512))
		resp.Body.Close()
		metrics.Default().RecordGCSRequest("delete", metrics.StatusClassFromHTTP(resp.StatusCode, nil))
		if resp.StatusCode == http.StatusNoContent || resp.StatusCode == http.StatusOK || resp.StatusCode == http.StatusNotFound {
			return nil
		}
		if c.effectiveGCSProtocol() == GCSProtocolAuto && isZonalOrRapidStorageJSONRejection(resp.StatusCode, string(body)) {
			c.markBucketUsesGCSXML()
			return c.deleteObjectGCSXMLOnce(ctx, objectName, ifGenerationMatch)
		}
		ra, hasRA := parseRetryAfterHeader(resp.Header.Get("Retry-After"))
		return &gcsHTTPStatusError{
			Op:         "delete",
			ObjectName: objectName,
			StatusCode: resp.StatusCode,
			Body:       string(body),
			RetryAfter: ra,
			HasRetry:   hasRA,
		}
	})
}

// ErrCrossNamespaceSnapshotDelete indicates that DeleteSnapshot or DeleteSnapshotInNamespace
// refused to delete a snapshot whose commit marker records a different Kubernetes namespace.
var ErrCrossNamespaceSnapshotDelete = errors.New("cross-namespace snapshot deletion refused")

// DeleteSnapshot deletes all GCS objects belonging to contentUID (<Prefix>/<contentUID>/).
// When c.Namespace is set, it verifies gcs-index.json namespace ownership before deleting.
// It deletes any gcs-index.json commit markers FIRST so the snapshot is atomically
// uncommitted before removing its data chunks across 64 parallel workers.
func (c *Client) DeleteSnapshot(ctx context.Context, contentUID string, log logr.Logger) (DeleteStats, error) {
	if c == nil {
		return DeleteStats{}, nil
	}
	return c.DeleteSnapshotInNamespace(ctx, c.Namespace, contentUID, log)
}

// DeleteSnapshotInNamespace deletes all GCS objects belonging to contentUID while verifying
// (whenever expectedNamespace is non-empty) that any gcs-index.json commit marker or
// in-progress.json marker under the snapshot prefix does not belong to a different namespace,
// even when NamespaceIsolation is disabled.
func (c *Client) DeleteSnapshotInNamespace(ctx context.Context, expectedNamespace, contentUID string, log logr.Logger) (DeleteStats, error) {
	if c == nil {
		return DeleteStats{}, nil
	}
	contentUID = strings.TrimSpace(contentUID)
	if contentUID == "" {
		return DeleteStats{}, nil
	}
	expectedNS := sanitizeNamespaceSegment(expectedNamespace)
	effective := c
	if expectedNS != "" && c.NamespaceIsolation && c.Namespace == "" {
		effective = c.WithNamespace(expectedNS)
	}
	if expectedNS == "" && effective.Namespace != "" {
		expectedNS = sanitizeNamespaceSegment(effective.Namespace)
	}

	start := time.Now()
	root := effective.snapshotRootPrefix()
	prefix := fmt.Sprintf("%s/", contentUID)
	if root != "" {
		prefix = fmt.Sprintf("%s/%s/", root, contentUID)
	}
	items, err := effective.listObjectsWithPrefix(ctx, prefix)
	if err != nil {
		return DeleteStats{}, err
	}
	if len(items) == 0 && effective.NamespaceIsolation && effective.Namespace == "" && expectedNS == "" {
		nsRoot := "ns/"
		if strings.TrimSpace(effective.Prefix) != "" {
			nsRoot = strings.Trim(effective.Prefix, "/") + "/ns/"
		}
		nsPrefixes, nsErr := effective.listDelimitedPrefixes(ctx, nsRoot)
		if nsErr != nil {
			return DeleteStats{}, nsErr
		}
		for _, nsp := range nsPrefixes {
			nsItems, iErr := effective.listObjectsWithPrefix(ctx, nsp+contentUID+"/")
			if iErr != nil {
				return DeleteStats{}, iErr
			}
			items = append(items, nsItems...)
		}
	}
	if len(items) == 0 {
		return DeleteStats{Duration: time.Since(start)}, nil
	}

	var indexObjects []string
	var inProgObjects []string
	var chunkObjects []string
	var totalBytes int64
	for _, item := range items {
		if sz, pErr := strconv.ParseInt(item.Size, 10, 64); pErr == nil {
			totalBytes += sz
		}
		if strings.HasSuffix(item.Name, "/"+indexFileName) {
			indexObjects = append(indexObjects, item.Name)
		} else {
			if strings.HasSuffix(item.Name, "/"+inProgressFileName) {
				inProgObjects = append(inProgObjects, item.Name)
			}
			chunkObjects = append(chunkObjects, item.Name)
		}
	}

	// Verify namespace ownership on commit markers (and in-progress markers if uncommitted)
	// before deleting any object so cross-namespace deletion is impossible even when
	// NamespaceIsolation=false.
	if expectedNS != "" {
		for _, idxObj := range indexObjects {
			idxBytes, notFound, dlErr := effective.downloadOptionalBytesWithRetry(ctx, idxObj)
			if dlErr != nil {
				return DeleteStats{}, fmt.Errorf("verify snapshot %s namespace from %s before delete: %w", contentUID, idxObj, dlErr)
			}
			if notFound {
				continue
			}
			var idx SnapshotIndex
			if uErr := json.Unmarshal(idxBytes, &idx); uErr != nil {
				return DeleteStats{}, fmt.Errorf("parse snapshot %s commit index %s before delete: %w", contentUID, idxObj, uErr)
			}
			if gotNS := sanitizeNamespaceSegment(idx.Namespace); gotNS != "" && gotNS != expectedNS {
				return DeleteStats{}, fmt.Errorf("%w: snapshot %s index %s belongs to namespace %q, expected %q",
					ErrCrossNamespaceSnapshotDelete, contentUID, idxObj, idx.Namespace, expectedNS)
			}
		}
		if len(indexObjects) == 0 {
			for _, ipObj := range inProgObjects {
				ipBytes, notFound, dlErr := effective.downloadOptionalBytesWithRetry(ctx, ipObj)
				if dlErr != nil {
					return DeleteStats{}, fmt.Errorf("verify snapshot %s namespace from %s before delete: %w", contentUID, ipObj, dlErr)
				}
				if notFound {
					continue
				}
				var ipMeta struct {
					Namespace string `json:"namespace"`
				}
				if json.Unmarshal(ipBytes, &ipMeta) == nil {
					if gotNS := sanitizeNamespaceSegment(ipMeta.Namespace); gotNS != "" && gotNS != expectedNS {
						return DeleteStats{}, fmt.Errorf("%w: in-progress snapshot %s (%s) belongs to namespace %q, expected %q",
							ErrCrossNamespaceSnapshotDelete, contentUID, ipObj, ipMeta.Namespace, expectedNS)
					}
				}
			}
		}
	}

	// Step 1: Delete gcs-index.json commit markers first.
	for _, idxObj := range indexObjects {
		if err := effective.deleteObjectWithRetry(ctx, idxObj); err != nil {
			return DeleteStats{}, err
		}
	}

	// Step 2: Parallel fan-out deletion of remaining chunk and metadata objects.
	workers := min(64, max(1, len(chunkObjects)))
	objCh := make(chan string, len(chunkObjects))
	for _, name := range chunkObjects {
		objCh <- name
	}
	close(objCh)

	var wg sync.WaitGroup
	var firstErr atomicFirstErr
	for w := 0; w < workers; w++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for name := range objCh {
				if firstErr.Load() != nil {
					return
				}
				if err := effective.deleteObjectWithRetry(ctx, name); err != nil {
					firstErr.StoreIfNil(err)
					return
				}
			}
		}()
	}
	wg.Wait()
	if errVal := firstErr.Load(); errVal != nil {
		return DeleteStats{}, errVal
	}

	stats := DeleteStats{
		DeletedObjects: len(items),
		ReclaimedBytes: totalBytes,
		Duration:       time.Since(start),
	}
	log.Info("GCS snapshot garbage collection complete",
		"bucket", effective.Bucket,
		"contentUID", contentUID,
		"deleted_objects", stats.DeletedObjects,
		"reclaimed_bytes", stats.ReclaimedBytes,
		"reclaimed_mib", fmt.Sprintf("%.1f", float64(stats.ReclaimedBytes)/(1024*1024)),
		"duration", stats.Duration.Round(time.Millisecond).String(),
	)
	return stats, nil
}

const defaultListSnapshotRefsPageSize = 1000

func (c *Client) listDelimitedPrefixesPage(ctx context.Context, basePrefix string, pageSize int, pageToken string) ([]string, string, error) {
	if pageSize <= 0 {
		pageSize = defaultListSnapshotRefsPageSize
	}
	var page gcsListResponse
	var err error
	if c.IsS3() {
		err = c.doWithGCSRetry(ctx, "list", basePrefix, func(_ int) error {
			p, lErr := c.listObjectsV2S3Once(ctx, basePrefix, "/", pageSize, pageToken)
			if lErr != nil {
				return lErr
			}
			page = p
			return nil
		})
	} else if c.shouldUseGCSXML() {
		err = c.doWithGCSRetry(ctx, "list", basePrefix, func(_ int) error {
			p, lErr := c.listObjectsV2GCSXMLOnce(ctx, basePrefix, "/", pageSize, pageToken)
			if lErr != nil {
				return lErr
			}
			page = p
			return nil
		})
	} else {
		u := fmt.Sprintf("%s/storage/v1/b/%s/o?prefix=%s&delimiter=/&maxResults=%d&fields=nextPageToken,prefixes",
			c.baseURL(), url.PathEscape(c.Bucket), url.QueryEscape(basePrefix), pageSize)
		if pageToken != "" {
			u += "&pageToken=" + url.QueryEscape(pageToken)
		}
		page, err = c.listPageWithRetry(ctx, u, basePrefix)
		var statusErr *gcsHTTPStatusError
		if err != nil && c.effectiveGCSProtocol() == GCSProtocolAuto &&
			errors.As(err, &statusErr) && isZonalOrRapidStorageJSONRejection(statusErr.StatusCode, statusErr.Body) {
			c.markBucketUsesGCSXML()
			err = c.doWithGCSRetry(ctx, "list", basePrefix, func(_ int) error {
				p, lErr := c.listObjectsV2GCSXMLOnce(ctx, basePrefix, "/", pageSize, pageToken)
				if lErr != nil {
					return lErr
				}
				page = p
				return nil
			})
		}
	}
	if err != nil {
		return nil, "", err
	}
	return page.Prefixes, page.NextPageToken, nil
}

func (c *Client) listDelimitedPrefixes(ctx context.Context, basePrefix string) ([]string, error) {
	var prefixes []string
	pageToken := ""
	for {
		pagePrefixes, nextToken, err := c.listDelimitedPrefixesPage(ctx, basePrefix, defaultListSnapshotRefsPageSize, pageToken)
		if err != nil {
			return nil, err
		}
		prefixes = append(prefixes, pagePrefixes...)
		if nextToken == "" {
			break
		}
		pageToken = nextToken
	}
	return prefixes, nil
}

// SnapshotRef identifies a top-level snapshot directory in GCS along with its
// Kubernetes namespace when NamespaceIsolation is enabled (<Prefix>/ns/<Namespace>/<SnapshotID>/).
type SnapshotRef struct {
	Namespace  string
	SnapshotID string
}

const snapshotRefCursorVersionPrefix = "v1:"

type snapshotRefPageCursor struct {
	Stage        string   `json:"s"`
	BackendToken string   `json:"t,omitempty"`
	NSListToken  string   `json:"nt,omitempty"`
	PendingNS    []string `json:"p,omitempty"`
	CurrentNS    string   `json:"c,omitempty"`
}

func encodeSnapshotRefPageCursor(cur snapshotRefPageCursor) string {
	raw, err := json.Marshal(cur)
	if err != nil {
		return ""
	}
	return snapshotRefCursorVersionPrefix + base64.RawURLEncoding.EncodeToString(raw)
}

func decodeSnapshotRefPageCursor(token string) (snapshotRefPageCursor, error) {
	if token == "" {
		return snapshotRefPageCursor{Stage: "root"}, nil
	}
	if !strings.HasPrefix(token, snapshotRefCursorVersionPrefix) {
		return snapshotRefPageCursor{}, fmt.Errorf("invalid snapshot pageToken: unsupported cursor format")
	}
	decoded, err := base64.RawURLEncoding.DecodeString(strings.TrimPrefix(token, snapshotRefCursorVersionPrefix))
	if err != nil {
		return snapshotRefPageCursor{}, fmt.Errorf("invalid snapshot pageToken: %w", err)
	}
	var cur snapshotRefPageCursor
	if err := json.Unmarshal(decoded, &cur); err != nil {
		return snapshotRefPageCursor{}, fmt.Errorf("invalid snapshot pageToken payload: %w", err)
	}
	switch cur.Stage {
	case "root", "ns_list", "ns_items":
		return cur, nil
	default:
		return snapshotRefPageCursor{}, fmt.Errorf("invalid snapshot pageToken stage %q", cur.Stage)
	}
}

// ListSnapshotRefsPage returns a single bounded page of top-level snapshot directories
// under <Prefix>/ (and <Prefix>/ns/<namespace>/ when NamespaceIsolation is enabled with
// an unscoped client) together with an opaque resumption cursor. An empty nextPageToken
// indicates that a full listing pass over the bucket has completed.
func (c *Client) ListSnapshotRefsPage(ctx context.Context, pageToken string, pageSize int) ([]SnapshotRef, string, error) {
	if c == nil {
		return nil, "", fmt.Errorf("nil gcsstore Client")
	}
	if pageSize <= 0 {
		pageSize = defaultListSnapshotRefsPageSize
	}
	cur, err := decodeSnapshotRefPageCursor(strings.TrimSpace(pageToken))
	if err != nil {
		return nil, "", err
	}

	scopedNS := ""
	if c.NamespaceIsolation {
		scopedNS = sanitizeNamespaceSegment(c.Namespace)
	}
	scanIsolatedNamespaces := c.NamespaceIsolation && c.Namespace == ""

	root := c.snapshotRootPrefix()
	rootPrefix := ""
	if root != "" {
		rootPrefix = root + "/"
	}
	nsRoot := "ns/"
	if strings.TrimSpace(c.Prefix) != "" {
		nsRoot = strings.Trim(c.Prefix, "/") + "/ns/"
	}

	var refs []SnapshotRef
	seen := make(map[SnapshotRef]bool)
	const maxEmptyHops = 16
	emptyHops := 0

	for {
		switch cur.Stage {
		case "root":
			prefixes, nextTok, lErr := c.listDelimitedPrefixesPage(ctx, rootPrefix, pageSize, cur.BackendToken)
			if lErr != nil {
				return nil, "", lErr
			}
			for _, p := range prefixes {
				trimmed := strings.TrimSuffix(p, "/")
				if rootPrefix != "" {
					trimmed = strings.TrimPrefix(trimmed, rootPrefix)
				}
				ref := SnapshotRef{Namespace: scopedNS, SnapshotID: trimmed}
				if IsValidSnapshotID(trimmed) && !seen[ref] {
					seen[ref] = true
					refs = append(refs, ref)
				}
			}
			if nextTok != "" {
				cur.BackendToken = nextTok
				return refs, encodeSnapshotRefPageCursor(cur), nil
			}
			if !scanIsolatedNamespaces {
				return refs, "", nil
			}
			cur.Stage = "ns_list"
			cur.BackendToken = ""
			if len(refs) > 0 {
				return refs, encodeSnapshotRefPageCursor(cur), nil
			}
			emptyHops++
			if emptyHops >= maxEmptyHops {
				return refs, encodeSnapshotRefPageCursor(cur), nil
			}

		case "ns_list":
			nsPrefixes, nextNSTok, nsErr := c.listDelimitedPrefixesPage(ctx, nsRoot, pageSize, cur.NSListToken)
			if nsErr != nil {
				return nil, "", nsErr
			}
			cur.PendingNS = append(cur.PendingNS, nsPrefixes...)
			cur.NSListToken = nextNSTok
			if len(cur.PendingNS) > 0 {
				cur.CurrentNS = cur.PendingNS[0]
				cur.PendingNS = cur.PendingNS[1:]
				cur.Stage = "ns_items"
				cur.BackendToken = ""
				emptyHops++
				if emptyHops >= maxEmptyHops {
					return refs, encodeSnapshotRefPageCursor(cur), nil
				}
				continue
			}
			if cur.NSListToken != "" {
				return refs, encodeSnapshotRefPageCursor(cur), nil
			}
			return refs, "", nil

		case "ns_items":
			if cur.CurrentNS == "" {
				if len(cur.PendingNS) > 0 {
					cur.CurrentNS = cur.PendingNS[0]
					cur.PendingNS = cur.PendingNS[1:]
					cur.BackendToken = ""
					continue
				}
				if cur.NSListToken != "" {
					cur.Stage = "ns_list"
					continue
				}
				return refs, "", nil
			}
			snapPrefixes, nextSnapTok, sErr := c.listDelimitedPrefixesPage(ctx, cur.CurrentNS, pageSize, cur.BackendToken)
			if sErr != nil {
				return nil, "", sErr
			}
			ns := strings.TrimSuffix(strings.TrimPrefix(cur.CurrentNS, nsRoot), "/")
			for _, sp := range snapPrefixes {
				trimmed := strings.TrimPrefix(strings.TrimSuffix(sp, "/"), cur.CurrentNS)
				ref := SnapshotRef{Namespace: ns, SnapshotID: trimmed}
				if IsValidSnapshotID(trimmed) && !seen[ref] {
					seen[ref] = true
					refs = append(refs, ref)
				}
			}
			if nextSnapTok != "" {
				cur.BackendToken = nextSnapTok
				return refs, encodeSnapshotRefPageCursor(cur), nil
			}
			cur.CurrentNS = ""
			cur.BackendToken = ""
			if len(cur.PendingNS) > 0 {
				cur.CurrentNS = cur.PendingNS[0]
				cur.PendingNS = cur.PendingNS[1:]
				if len(refs) > 0 {
					return refs, encodeSnapshotRefPageCursor(cur), nil
				}
				emptyHops++
				if emptyHops >= maxEmptyHops {
					return refs, encodeSnapshotRefPageCursor(cur), nil
				}
				continue
			}
			if cur.NSListToken != "" {
				cur.Stage = "ns_list"
				if len(refs) > 0 {
					return refs, encodeSnapshotRefPageCursor(cur), nil
				}
				emptyHops++
				if emptyHops >= maxEmptyHops {
					return refs, encodeSnapshotRefPageCursor(cur), nil
				}
				continue
			}
			return refs, "", nil
		}
	}
}

// ListSnapshotRefs lists top-level snapshot directories (both sharded <4hex>-snap-* and
// legacy snap-*) under <Prefix>/ and <Prefix>/ns/<namespace>/ (when NamespaceIsolation is
// enabled) using delimited prefix pagination without scanning chunk objects, preserving
// each snapshot's namespace.
func (c *Client) ListSnapshotRefs(ctx context.Context) ([]SnapshotRef, error) {
	var refs []SnapshotRef
	seen := make(map[SnapshotRef]bool)

	scopedNS := ""
	if c.NamespaceIsolation {
		scopedNS = sanitizeNamespaceSegment(c.Namespace)
	}

	root := c.snapshotRootPrefix()
	rootPrefix := ""
	if root != "" {
		rootPrefix = root + "/"
	}
	prefixes, err := c.listDelimitedPrefixes(ctx, rootPrefix)
	if err != nil {
		return nil, err
	}
	for _, p := range prefixes {
		trimmed := strings.TrimSuffix(p, "/")
		if rootPrefix != "" {
			trimmed = strings.TrimPrefix(trimmed, rootPrefix)
		}
		ref := SnapshotRef{Namespace: scopedNS, SnapshotID: trimmed}
		if IsValidSnapshotID(trimmed) && !seen[ref] {
			seen[ref] = true
			refs = append(refs, ref)
		}
	}
	if c.NamespaceIsolation && c.Namespace == "" {
		nsRoot := "ns/"
		if strings.TrimSpace(c.Prefix) != "" {
			nsRoot = strings.Trim(c.Prefix, "/") + "/ns/"
		}
		nsPrefixes, nsErr := c.listDelimitedPrefixes(ctx, nsRoot)
		if nsErr != nil {
			return nil, nsErr
		}
		for _, nsp := range nsPrefixes {
			ns := strings.TrimSuffix(strings.TrimPrefix(nsp, nsRoot), "/")
			snapPrefixes, sErr := c.listDelimitedPrefixes(ctx, nsp)
			if sErr != nil {
				return nil, sErr
			}
			for _, sp := range snapPrefixes {
				trimmed := strings.TrimPrefix(strings.TrimSuffix(sp, "/"), nsp)
				ref := SnapshotRef{Namespace: ns, SnapshotID: trimmed}
				if IsValidSnapshotID(trimmed) && !seen[ref] {
					seen[ref] = true
					refs = append(refs, ref)
				}
			}
		}
	}
	return refs, nil
}

// ListSnapshots lists top-level snapshot directories (both sharded <4hex>-snap-* and
// legacy snap-*) under <Prefix>/ and <Prefix>/ns/*/ (when NamespaceIsolation is enabled).
func (c *Client) ListSnapshots(ctx context.Context) ([]string, error) {
	refs, err := c.ListSnapshotRefs(ctx)
	if err != nil {
		return nil, err
	}
	snapshots := make([]string, 0, len(refs))
	seen := make(map[string]bool, len(refs))
	for _, ref := range refs {
		if !seen[ref.SnapshotID] {
			seen[ref.SnapshotID] = true
			snapshots = append(snapshots, ref.SnapshotID)
		}
	}
	return snapshots, nil
}

// CheckBucketAccess verifies that c.Bucket exists and that the client credentials can
// list objects under the workload state prefix. It first issues a best-effort bucket
// metadata GET (tolerating HTTP 403 when object-only IAM such as roles/storage.objectAdmin
// omits storage.buckets.get while failing immediately on HTTP 404/401) followed by a
// 1-object list check on workloadsBasePrefix(). When readable, the bucket's location
// string is returned.
func (c *Client) CheckBucketAccess(ctx context.Context) (string, error) {
	if c == nil || strings.TrimSpace(c.Bucket) == "" {
		return "", fmt.Errorf("GCS bucket name is empty")
	}
	if err := c.ValidateEndpoint(); err != nil {
		return "", c.redactClientError(err)
	}
	if c.IsS3() {
		return c.checkBucketAccessS3(ctx)
	}
	prefix := c.workloadsBasePrefix()
	if c.shouldUseGCSXML() {
		err := c.doWithGCSRetry(ctx, "list", prefix, func(_ int) error {
			_, lErr := c.listObjectsV2GCSXMLOnce(ctx, prefix, "", 1, "")
			return lErr
		})
		return "", err
	}
	var location string
	metaErr := c.doWithGCSRetry(ctx, "metadata", c.Bucket, func(_ int) error {
		watchdog := newStallWatchdog(ctx, c.effectiveDownloadStallTimeout())
		defer watchdog.Stop()
		attemptCtx := watchdog.Context()

		tok, tokErr := c.getAccessToken(attemptCtx)
		if tokErr != nil {
			return watchdog.NormalizeError(tokErr)
		}
		metaURL := fmt.Sprintf("%s/storage/v1/b/%s?fields=name,location",
			c.baseURL(), url.PathEscape(c.Bucket))
		req, reqErr := http.NewRequestWithContext(attemptCtx, http.MethodGet, metaURL, nil)
		if reqErr != nil {
			return reqErr
		}
		req.Header.Set("Authorization", "Bearer "+tok)
		resp, doErr := c.pickHTTPClient().Do(req)
		if doErr != nil {
			doErr = watchdog.NormalizeError(doErr)
			metrics.Default().RecordGCSRequest("metadata", metrics.StatusClassFromHTTP(0, doErr))
			return doErr
		}
		watchdog.Touch()
		body, readErr := io.ReadAll(io.LimitReader(&progressReader{r: resp.Body, watchdog: watchdog}, 4096))
		resp.Body.Close()
		if readErr != nil {
			readErr = watchdog.NormalizeError(readErr)
			metrics.Default().RecordGCSRequest("metadata", metrics.StatusClassFromHTTP(0, readErr))
			return readErr
		}
		metrics.Default().RecordGCSRequest("metadata", metrics.StatusClassFromHTTP(resp.StatusCode, nil))
		if resp.StatusCode == http.StatusOK {
			var parsed struct {
				Location string `json:"location"`
			}
			if json.Unmarshal(body, &parsed) == nil {
				location = strings.TrimSpace(parsed.Location)
			}
			return nil
		}
		if resp.StatusCode == http.StatusForbidden {
			// roles/storage.objectAdmin grants storage.objects.list without storage.buckets.get;
			// defer authoritative access verification to the 1-object list check below.
			return nil
		}
		if c.effectiveGCSProtocol() == GCSProtocolAuto && isZonalOrRapidStorageJSONRejection(resp.StatusCode, string(body)) {
			c.markBucketUsesGCSXML()
			return nil
		}
		ra, hasRA := parseRetryAfterHeader(resp.Header.Get("Retry-After"))
		return &gcsHTTPStatusError{
			Op:         "metadata",
			ObjectName: c.Bucket,
			StatusCode: resp.StatusCode,
			Body:       string(body),
			RetryAfter: ra,
			HasRetry:   hasRA,
		}
	})
	if metaErr != nil {
		return "", metaErr
	}
	if c.shouldUseGCSXML() {
		err := c.doWithGCSRetry(ctx, "list", prefix, func(_ int) error {
			_, lErr := c.listObjectsV2GCSXMLOnce(ctx, prefix, "", 1, "")
			return lErr
		})
		return location, err
	}
	listURL := fmt.Sprintf("%s/storage/v1/b/%s/o?prefix=%s&maxResults=1&fields=items(name)",
		c.baseURL(), url.PathEscape(c.Bucket), url.QueryEscape(prefix))
	if _, err := c.listPageWithRetry(ctx, listURL, prefix); err != nil {
		var statusErr *gcsHTTPStatusError
		if c.effectiveGCSProtocol() == GCSProtocolAuto &&
			errors.As(err, &statusErr) && isZonalOrRapidStorageJSONRejection(statusErr.StatusCode, statusErr.Body) {
			c.markBucketUsesGCSXML()
			xmlErr := c.doWithGCSRetry(ctx, "list", prefix, func(_ int) error {
				_, lErr := c.listObjectsV2GCSXMLOnce(ctx, prefix, "", 1, "")
				return lErr
			})
			return location, xmlErr
		}
		return "", err
	}
	return location, nil
}
