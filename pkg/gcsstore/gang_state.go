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

package gcsstore

import (
	"context"
	"crypto/hmac"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"math/rand/v2"
	"net/http"
	"sort"
	"strings"
	"time"
)

const (
	gangStateCASMaxAttempts = 8
	gangStateCASBaseBackoff = 10 * time.Millisecond
	gangStateCASMaxBackoff  = 160 * time.Millisecond
	// GangStateSchemaVersion is the current cross-cluster gang manifest schema version.
	GangStateSchemaVersion = 1
	// GangStateHMACDomainV1 is the domain-separation prefix prepended to canonical
	// GangState JSON bytes before computing HMAC-SHA256.
	GangStateHMACDomainV1 = "hibernaut/gang-state/v1\n"
	// GangManifestUnverifiableMaxAge is the grace period during which corrupt or unverifiable
	// gang manifests fail GC closed (protecting staggered cross-cluster HMAC key rollouts).
	// Objects whose server-side timestamp is strictly older than this are skipped with a warning.
	GangManifestUnverifiableMaxAge = 24 * time.Hour
	// GangManifestTombstoneRetention is how long tombstoned gang manifests are retained before cleanup.
	GangManifestTombstoneRetention = 24 * time.Hour
	// GangManifestUnclaimedTTL bounds how long an unclaimed gang manifest pins member snapshots.
	GangManifestUnclaimedTTL = 24 * time.Hour
	// GangClaimStateClaimed marks a pre-Open destination-cluster lease that may be renewed,
	// released, or reclaimed after expiry.
	GangClaimStateClaimed = "claimed"
	// GangClaimStateOpening marks an irrevocable opening fence persisted before dispatching
	// any Open directive; lease expiry never authorizes a second warm restore.
	GangClaimStateOpening = "opening"
	// gangStateSelectionDomainV1 separates immutable claim-selection digests from other hashes.
	gangStateSelectionDomainV1 = "hibernaut/gang-state-selection/v1\n"
)

// GangSnapshotRefs summarizes active, non-tombstoned gang manifest references in one bucket.
type GangSnapshotRefs struct {
	SnapshotIDs       map[string]bool
	ReferencedBuckets map[string]bool
	// HasUnbucketedRef is true when at least one active pinned member omitted Bucket,
	// requiring callers to conservatively protect all candidate buckets.
	HasUnbucketedRef bool
	Skips            []GangManifestSkip
}

// GangManifestSkip describes one corrupt or unverifiable gang manifest skipped past the fail-closed window.
type GangManifestSkip struct {
	ObjectName string
	UpdatedAt  time.Time
	Err        error
}

// GangManifestUnverifiableError reports a gang manifest object that could not be decoded,
// failed schemaVersion validation, or failed HMAC verification, along with its observed
// object generation and server-side timestamp when available.
type GangManifestUnverifiableError struct {
	Bucket     string
	ObjectName string
	Generation string
	UpdatedAt  time.Time
	HasUpdated bool
	Err        error
}

func (e *GangManifestUnverifiableError) Error() string {
	if e == nil {
		return "unverifiable gang manifest"
	}
	if e.Err != nil {
		return e.Err.Error()
	}
	return fmt.Sprintf("unverifiable gang manifest %s", e.ObjectName)
}

func (e *GangManifestUnverifiableError) Unwrap() error {
	if e == nil {
		return nil
	}
	return e.Err
}

// GangManifestUnverifiableGrace returns the effective fail-closed grace period for corrupt
// or unverifiable gang manifests: max(GangManifestUnverifiableMaxAge, maxUnclaimedAge).
func GangManifestUnverifiableGrace(maxUnclaimedAge time.Duration) time.Duration {
	return max(GangManifestUnverifiableMaxAge, maxUnclaimedAge)
}

// IsExpired reports whether the unverifiable manifest carries a server-side timestamp
// strictly older than GangManifestUnverifiableGrace(maxUnclaimedAge).
func (e *GangManifestUnverifiableError) IsExpired(now time.Time, maxUnclaimedAge time.Duration) bool {
	return e != nil && e.HasUpdated && now.Sub(e.UpdatedAt) > GangManifestUnverifiableGrace(maxUnclaimedAge)
}

// GangManifestIdentityMismatchError reports a verified gang manifest whose
// embedded wkey disagrees with the requested wkey (for example a relocated
// object or a sanitized-path collision). Unlike GangManifestUnverifiableError,
// it is never age-expirable and must never be overwritten via OverwriteExpiredUnverifiable.
type GangManifestIdentityMismatchError struct {
	Bucket       string
	ObjectName   string
	Generation   string
	ExpectedWKey string
	ActualWKey   string
}

func (e *GangManifestIdentityMismatchError) Error() string {
	if e == nil {
		return "gang manifest workload key mismatch"
	}
	return fmt.Sprintf("gang state %q identity mismatch: object %s belongs to %q", e.ExpectedWKey, e.ObjectName, e.ActualWKey)
}

// GangStateCASOptions configures optional behavior for MutateGangStateCASWithOptions.
type GangStateCASOptions struct {
	// OverwriteExpiredUnverifiable permits treating an expired, generation-verified
	// GangManifestUnverifiableError (with a non-empty Generation) as cur=nil and
	// overwriting it strictly via ifGenerationMatch against that observed generation.
	OverwriteExpiredUnverifiable bool
	Now                          time.Time
	MaxUnclaimedAge              time.Duration
}

// GangStateMember records one committed member snapshot inside a cross-cluster gang manifest.
type GangStateMember struct {
	Index      int    `json:"index"`
	LogicalKey string `json:"logicalKey"`
	SnapshotID string `json:"snapshotId,omitempty"`
	Bucket     string `json:"bucket,omitempty"`
}

// GangStateClaim holds a time-bounded destination-cluster lease written via GCS CAS before restore.
type GangStateClaim struct {
	ClusterID        string `json:"clusterID"`
	RootUID          string `json:"rootUID,omitempty"`
	Epoch            uint64 `json:"epoch,omitempty"`
	Gen              uint64 `json:"gen,omitempty"`
	State            string `json:"state,omitempty"`
	SelectionDigest  string `json:"selectionDigest,omitempty"`
	ClaimExpiresUnix int64  `json:"claimExpiresUnix"`
}

// GangState is the HMAC-signed cross-cluster gang manifest stored at <prefix>/gangs/<wkey>/state.json.
type GangState struct {
	SchemaVersion            int               `json:"schemaVersion"`
	WKey                     string            `json:"wkey"`
	Namespace                string            `json:"namespace"`
	RootKind                 string            `json:"rootKind"`
	RootName                 string            `json:"rootName"`
	CreatorClusterID         string            `json:"creatorClusterID,omitempty"`
	CreatorRootUID           string            `json:"creatorRootUID,omitempty"`
	Gen                      uint64            `json:"gen"`
	Target                   uint64            `json:"target"`
	Size                     int               `json:"size"`
	VIPCIDR                  string            `json:"vipCIDR"`
	SpecFingerprint          string            `json:"specFingerprint,omitempty"`
	HeadServiceName          string            `json:"headServiceName,omitempty"`
	PreviousHeadServiceNames []string          `json:"previousHeadServiceNames,omitempty"`
	Members                  []GangStateMember `json:"members"`
	Complete                 bool              `json:"complete"`
	Claim                    *GangStateClaim   `json:"claim,omitempty"`
	LastClaimEpoch           uint64            `json:"lastClaimEpoch,omitempty"`
	Tombstone                bool              `json:"tombstone,omitempty"`
	UpdatedAtUnix            int64             `json:"updatedAtUnix"`
	HMACKeyID                string            `json:"hmacKeyId,omitempty"`
	HMACSHA256               string            `json:"hmacSha256,omitempty"`
}

type canonicalGangState struct {
	SchemaVersion            int               `json:"schemaVersion"`
	WKey                     string            `json:"wkey"`
	Namespace                string            `json:"namespace"`
	RootKind                 string            `json:"rootKind"`
	RootName                 string            `json:"rootName"`
	CreatorClusterID         string            `json:"creatorClusterID,omitempty"`
	CreatorRootUID           string            `json:"creatorRootUID,omitempty"`
	Gen                      uint64            `json:"gen"`
	Target                   uint64            `json:"target"`
	Size                     int               `json:"size"`
	VIPCIDR                  string            `json:"vipCIDR"`
	SpecFingerprint          string            `json:"specFingerprint,omitempty"`
	HeadServiceName          string            `json:"headServiceName,omitempty"`
	PreviousHeadServiceNames []string          `json:"previousHeadServiceNames,omitempty"`
	Members                  []GangStateMember `json:"members"`
	Complete                 bool              `json:"complete"`
	Claim                    *GangStateClaim   `json:"claim,omitempty"`
	LastClaimEpoch           uint64            `json:"lastClaimEpoch,omitempty"`
	Tombstone                bool              `json:"tombstone,omitempty"`
	UpdatedAtUnix            int64             `json:"updatedAtUnix"`
}

func validateGangStateSchemaVersion(st GangState) error {
	if st.SchemaVersion != GangStateSchemaVersion {
		return fmt.Errorf("gang state %q has unsupported schemaVersion %d (expected %d)", st.WKey, st.SchemaVersion, GangStateSchemaVersion)
	}
	return nil
}

// ComputeGangStateHMAC computes the lowercase hex HMAC-SHA256 over the v1 domain-separation
// prefix and canonical GangState fields.
func ComputeGangStateHMAC(st GangState, key []byte) (string, error) {
	if len(key) == 0 {
		return "", fmt.Errorf("empty manifest HMAC key")
	}
	schemaVer := st.SchemaVersion
	if schemaVer == 0 {
		schemaVer = GangStateSchemaVersion
	}
	if schemaVer != GangStateSchemaVersion {
		return "", fmt.Errorf("gang state %q has unsupported schemaVersion %d (expected %d)", st.WKey, schemaVer, GangStateSchemaVersion)
	}
	members := append([]GangStateMember(nil), st.Members...)
	sort.Slice(members, func(i, j int) bool {
		return members[i].Index < members[j].Index
	})
	var claimCopy *GangStateClaim
	if st.Claim != nil {
		cc := *st.Claim
		claimCopy = &cc
	}
	var prevHeadSvcs []string
	if len(st.PreviousHeadServiceNames) > 0 {
		prevHeadSvcs = append([]string(nil), st.PreviousHeadServiceNames...)
	}
	canon := canonicalGangState{
		SchemaVersion:            schemaVer,
		WKey:                     st.WKey,
		Namespace:                st.Namespace,
		RootKind:                 st.RootKind,
		RootName:                 st.RootName,
		CreatorClusterID:         st.CreatorClusterID,
		CreatorRootUID:           st.CreatorRootUID,
		Gen:                      st.Gen,
		Target:                   st.Target,
		Size:                     st.Size,
		VIPCIDR:                  st.VIPCIDR,
		SpecFingerprint:          st.SpecFingerprint,
		HeadServiceName:          st.HeadServiceName,
		PreviousHeadServiceNames: prevHeadSvcs,
		Members:                  members,
		Complete:                 st.Complete,
		Claim:                    claimCopy,
		LastClaimEpoch:           st.LastClaimEpoch,
		Tombstone:                st.Tombstone,
		UpdatedAtUnix:            st.UpdatedAtUnix,
	}
	payload, err := json.Marshal(canon)
	if err != nil {
		return "", fmt.Errorf("marshal canonical gang state: %w", err)
	}
	mac := hmac.New(sha256.New, key)
	_, _ = mac.Write([]byte(GangStateHMACDomainV1))
	_, _ = mac.Write(payload)
	return hex.EncodeToString(mac.Sum(nil)), nil
}

type canonicalGangSelection struct {
	Gen             uint64            `json:"gen"`
	Size            int               `json:"size"`
	SpecFingerprint string            `json:"specFingerprint"`
	VIPCIDR         string            `json:"vipCIDR"`
	Target          uint64            `json:"target"`
	Members         []GangStateMember `json:"members"`
}

// ComputeGangStateSelectionDigest returns the lowercase hex SHA-256 digest of the immutable
// gang selection (Gen, Size, SpecFingerprint, VIPCIDR, Target, and ordered members with
// Index, LogicalKey, SnapshotID, and Bucket).
func ComputeGangStateSelectionDigest(st GangState) string {
	members := make([]GangStateMember, len(st.Members))
	for i, m := range st.Members {
		members[i] = GangStateMember{
			Index:      m.Index,
			LogicalKey: strings.TrimSpace(m.LogicalKey),
			SnapshotID: strings.TrimSpace(m.SnapshotID),
			Bucket:     strings.TrimSpace(m.Bucket),
		}
	}
	sort.Slice(members, func(i, j int) bool {
		if members[i].Index != members[j].Index {
			return members[i].Index < members[j].Index
		}
		if members[i].LogicalKey != members[j].LogicalKey {
			return members[i].LogicalKey < members[j].LogicalKey
		}
		if members[i].SnapshotID != members[j].SnapshotID {
			return members[i].SnapshotID < members[j].SnapshotID
		}
		return members[i].Bucket < members[j].Bucket
	})
	sel := canonicalGangSelection{
		Gen:             st.Gen,
		Size:            st.Size,
		SpecFingerprint: strings.TrimSpace(st.SpecFingerprint),
		VIPCIDR:         strings.TrimSpace(st.VIPCIDR),
		Target:          st.Target,
		Members:         members,
	}
	payload, _ := json.Marshal(sel)
	h := sha256.New()
	_, _ = h.Write([]byte(gangStateSelectionDomainV1))
	_, _ = h.Write(payload)
	return hex.EncodeToString(h.Sum(nil))
}

func (c *Client) signGangState(st *GangState) error {
	if c == nil || len(c.ManifestHMACKey) == 0 {
		if c != nil && c.RequireSignedManifests {
			return fmt.Errorf("gang state %q requires HMAC signing, but no manifest HMAC key is configured", st.WKey)
		}
		st.HMACKeyID = ""
		st.HMACSHA256 = ""
		return nil
	}
	sig, err := ComputeGangStateHMAC(*st, c.ManifestHMACKey)
	if err != nil {
		return err
	}
	keyID := c.ManifestHMACKeyID
	if keyID == "" {
		keyID = DeriveHMACKeyID(c.ManifestHMACKey)
	}
	st.HMACKeyID = keyID
	st.HMACSHA256 = sig
	return nil
}

func (c *Client) verifyGangStateSignature(st GangState) error {
	if c == nil {
		return nil
	}
	sig := strings.ToLower(strings.TrimSpace(st.HMACSHA256))
	if sig == "" {
		if c.RequireSignedManifests {
			return fmt.Errorf("gang state %q missing required HMAC-SHA256 signature", st.WKey)
		}
		return nil
	}
	hasPrimary := len(c.ManifestHMACKey) > 0
	hasPrev := len(c.PreviousManifestHMACKey) > 0
	if !hasPrimary && !hasPrev {
		if c.RequireSignedManifests {
			return fmt.Errorf("gang state %q requires HMAC-SHA256 verification, but no key is configured", st.WKey)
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
			return fmt.Errorf("gang state %q signed with untrusted keyId %q", st.WKey, keyID)
		}
	} else {
		if hasPrimary {
			candidates = append(candidates, c.ManifestHMACKey)
		}
		if hasPrev {
			candidates = append(candidates, c.PreviousManifestHMACKey)
		}
	}
	for _, key := range candidates {
		expected, err := ComputeGangStateHMAC(st, key)
		if err != nil {
			return err
		}
		if hmac.Equal([]byte(sig), []byte(expected)) {
			return nil
		}
	}
	return fmt.Errorf("gang state %q HMAC-SHA256 verification failed", st.WKey)
}

func (c *Client) gangStateObjectName(wkey string) string {
	safeKey := SanitizeLogicalKey(wkey)
	if c.Prefix == "" {
		return fmt.Sprintf("gangs/%s/state.json", safeKey)
	}
	return fmt.Sprintf("%s/gangs/%s/state.json", c.Prefix, safeKey)
}

func (c *Client) gangsBasePrefix() string {
	if c.Prefix == "" {
		return "gangs/"
	}
	return c.Prefix + "/gangs/"
}

// GangStateObjectName returns the object path for wkey inside c's bucket.
func (c *Client) GangStateObjectName(wkey string) string {
	return c.gangStateObjectName(wkey)
}

func (c *Client) gangGenerationsEqual(a, b string) bool {
	a = strings.TrimSpace(a)
	b = strings.TrimSpace(b)
	if c != nil && c.IsS3() {
		return normalizeS3ETag(a) == normalizeS3ETag(b)
	}
	return a == b
}

// LoadGangState fetches and verifies the gang manifest for wkey, returning its object generation string.
func (c *Client) LoadGangState(ctx context.Context, wkey string) (*GangState, string, bool, error) {
	if SanitizeLogicalKey(wkey) == "" {
		return nil, "", false, fmt.Errorf("empty gang workload key")
	}
	objName := c.gangStateObjectName(wkey)
	meta, notFound, err := c.getOptionalObjectMetadata(ctx, objName)
	if err != nil {
		return nil, "", false, err
	}
	if notFound {
		return nil, "0", false, nil
	}
	gen := ""
	if meta != nil {
		gen = strings.TrimSpace(meta.Generation)
	}
	updatedAt, hasUpdated := objectMetadataTimestamp(meta)
	raw, dlGen, dlNotFound, err := c.downloadOptionalBytesWithGenRetry(ctx, objName)
	if err != nil {
		return nil, "", false, err
	}
	if dlNotFound {
		return nil, "0", false, nil
	}
	if gen != "" && dlGen != "" && !c.gangGenerationsEqual(dlGen, gen) {
		return nil, "", false, fmt.Errorf("gang state %q generation changed during read (%s -> %s): %w", wkey, gen, dlGen, ErrPreconditionFailed)
	}
	if gen == "" && dlGen != "" {
		gen = dlGen
	}
	var st GangState
	var unverCause error
	if len(raw) == 0 {
		unverCause = fmt.Errorf("decode gang state %q: empty object", wkey)
	} else if err := json.Unmarshal(raw, &st); err != nil {
		unverCause = fmt.Errorf("decode gang state %q: %w", wkey, err)
	} else if err := validateGangStateSchemaVersion(st); err != nil {
		unverCause = err
	} else if err := c.verifyGangStateSignature(st); err != nil {
		unverCause = err
	}
	if unverCause != nil {
		if gen != "" && dlGen == "" {
			meta2, nf2, mErr := c.getOptionalObjectMetadata(ctx, objName)
			if mErr != nil {
				return nil, "", false, fmt.Errorf("re-check gang state %q metadata after verification error (%v): %w", wkey, unverCause, mErr)
			}
			if nf2 {
				return nil, "0", false, nil
			}
			gen2 := ""
			if meta2 != nil {
				gen2 = strings.TrimSpace(meta2.Generation)
			}
			if !c.gangGenerationsEqual(gen2, gen) {
				return nil, "", false, fmt.Errorf("gang state %q generation changed during read (%s -> %s): %w", wkey, gen, gen2, ErrPreconditionFailed)
			}
			if ts2, ok := objectMetadataTimestamp(meta2); ok {
				updatedAt, hasUpdated = ts2, true
			}
		}
		return nil, gen, false, &GangManifestUnverifiableError{
			Bucket:     c.Bucket,
			ObjectName: objName,
			Generation: gen,
			UpdatedAt:  updatedAt,
			HasUpdated: hasUpdated,
			Err:        unverCause,
		}
	}
	wantWKey := strings.TrimSpace(wkey)
	gotWKey := strings.TrimSpace(st.WKey)
	if gotWKey != wantWKey {
		idErr := &GangManifestIdentityMismatchError{
			Bucket:       c.Bucket,
			ObjectName:   objName,
			Generation:   gen,
			ExpectedWKey: wantWKey,
			ActualWKey:   gotWKey,
		}
		if gen != "" && dlGen == "" {
			meta2, nf2, mErr := c.getOptionalObjectMetadata(ctx, objName)
			if mErr != nil {
				return nil, "", false, fmt.Errorf("re-check gang state %q metadata after identity mismatch (%v): %w", wkey, idErr, mErr)
			}
			if nf2 {
				return nil, "0", false, nil
			}
			gen2 := ""
			if meta2 != nil {
				gen2 = strings.TrimSpace(meta2.Generation)
			}
			if !c.gangGenerationsEqual(gen2, gen) {
				return nil, "", false, fmt.Errorf("gang state %q generation changed during read (%s -> %s): %w", wkey, gen, gen2, ErrPreconditionFailed)
			}
		}
		return nil, gen, false, idErr
	}
	return &st, gen, true, nil
}

// SaveGangStateCAS signs and writes st using ifGenerationMatch ("0" to require creation).
func (c *Client) SaveGangStateCAS(ctx context.Context, st GangState, ifGenerationMatch string) error {
	if SanitizeLogicalKey(st.WKey) == "" {
		return fmt.Errorf("empty gang workload key")
	}
	ifGenerationMatch = strings.TrimSpace(ifGenerationMatch)
	if ifGenerationMatch == "" {
		return fmt.Errorf("save gang state %q: empty ifGenerationMatch precondition", st.WKey)
	}
	if st.SchemaVersion == 0 {
		st.SchemaVersion = GangStateSchemaVersion
	}
	if err := validateGangStateSchemaVersion(st); err != nil {
		return err
	}
	sort.Slice(st.Members, func(i, j int) bool {
		return st.Members[i].Index < st.Members[j].Index
	})
	if err := c.signGangState(&st); err != nil {
		return err
	}
	data, err := json.Marshal(st)
	if err != nil {
		return fmt.Errorf("marshal gang state %q: %w", st.WKey, err)
	}
	_, err = c.uploadBytesWithGenerationMatch(ctx, c.gangStateObjectName(st.WKey), data, "application/json", ifGenerationMatch)
	return err
}

// MutateGangStateCAS executes a conditional read-modify-write on wkey's gang manifest.
// fn receives nil when no object exists yet and returns (nextState, write, err).
func (c *Client) MutateGangStateCAS(ctx context.Context, wkey string, fn func(cur *GangState) (*GangState, bool, error)) (*GangState, bool, error) {
	return c.MutateGangStateCASWithOptions(ctx, wkey, GangStateCASOptions{}, fn)
}

func gangStateCASRetryDelay(attempt int) time.Duration {
	if attempt <= 0 {
		return 0
	}
	capDelay := gangStateCASBaseBackoff
	for i := 1; i < attempt && capDelay < gangStateCASMaxBackoff; i++ {
		capDelay *= 2
	}
	if capDelay > gangStateCASMaxBackoff {
		capDelay = gangStateCASMaxBackoff
	}
	half := capDelay / 2
	if half <= 0 {
		return capDelay
	}
	return half + time.Duration(rand.Int64N(int64(capDelay-half)+1))
}

// MutateGangStateCASWithOptions executes a conditional read-modify-write on wkey's gang manifest.
// When opts.OverwriteExpiredUnverifiable is true and the existing object returns an expired
// GangManifestUnverifiableError with a non-empty Generation, fn receives cur=nil and any write
// is guarded by ifGenerationMatch against that observed generation.
func (c *Client) MutateGangStateCASWithOptions(ctx context.Context, wkey string, opts GangStateCASOptions, fn func(cur *GangState) (*GangState, bool, error)) (*GangState, bool, error) {
	var lastErr error
	for attempt := 0; attempt < gangStateCASMaxAttempts; attempt++ {
		if attempt > 0 {
			timer := time.NewTimer(gangStateCASRetryDelay(attempt))
			select {
			case <-ctx.Done():
				timer.Stop()
				if lastErr != nil {
					return nil, false, fmt.Errorf("gang state %q CAS canceled during retry backoff (%v): %w", wkey, lastErr, ctx.Err())
				}
				return nil, false, ctx.Err()
			case <-timer.C:
			}
		}
		cur, gen, found, err := c.LoadGangState(ctx, wkey)
		if err != nil {
			if errors.Is(err, ErrPreconditionFailed) {
				lastErr = err
				continue
			}
			var unverErr *GangManifestUnverifiableError
			if opts.OverwriteExpiredUnverifiable && errors.As(err, &unverErr) && strings.TrimSpace(unverErr.Generation) != "" {
				now := opts.Now
				if now.IsZero() {
					now = time.Now().UTC()
				}
				if unverErr.IsExpired(now, opts.MaxUnclaimedAge) {
					cur = nil
					gen = strings.TrimSpace(unverErr.Generation)
					found = true
					err = nil
				}
			}
			if err != nil {
				return nil, false, err
			}
		}
		if !found {
			cur = nil
			gen = "0"
		} else {
			gen = strings.TrimSpace(gen)
		}
		next, shouldWrite, err := fn(cur)
		if err != nil || !shouldWrite || next == nil {
			return cur, false, err
		}
		if found && gen == "" {
			return nil, false, fmt.Errorf("gang state %q CAS refused: existing object missing generation/ETag precondition", wkey)
		}
		next.WKey = wkey
		if next.SchemaVersion == 0 {
			next.SchemaVersion = GangStateSchemaVersion
		}
		err = c.SaveGangStateCAS(ctx, *next, gen)
		if err == nil {
			return next, true, nil
		}
		lastErr = err
		var stErr *gcsHTTPStatusError
		isS3Conflict := c.IsS3() && errors.As(err, &stErr) && stErr.StatusCode == http.StatusConflict
		if !errors.Is(err, ErrPreconditionFailed) && !isS3Conflict {
			return nil, false, err
		}
	}
	return nil, false, fmt.Errorf("gang state %q CAS exceeded retries: %w", wkey, lastErr)
}

// ReferencedGangSnapshots returns snapshot IDs pinned by non-tombstoned, unexpired gang manifests.
// Storage listing and read errors always fail closed. Individual unreadable or unverifiable manifests
// fail closed when their server-side timestamp is missing or at most max(24h, maxUnclaimedAge) old,
// and are skipped when older.
func (c *Client) ReferencedGangSnapshots(ctx context.Context, now time.Time, maxUnclaimedAge time.Duration) (map[string]bool, error) {
	pinned, _, err := c.ReferencedGangSnapshotsWithSkips(ctx, now, maxUnclaimedAge)
	return pinned, err
}

// ReferencedGangSnapshotsWithSkips matches ReferencedGangSnapshots and also returns metadata for any
// unverifiable state.json objects skipped because their server-side timestamp exceeded max(24h, maxUnclaimedAge).
// It is strictly read-only and never deletes or mutates objects (including expired tombstones);
// callers must invoke PruneExpiredGangTombstones separately on owned buckets only.
func (c *Client) ReferencedGangSnapshotsWithSkips(ctx context.Context, now time.Time, maxUnclaimedAge time.Duration) (map[string]bool, []GangManifestSkip, error) {
	refs, err := c.ReferencedGangSnapshotRefs(ctx, now, maxUnclaimedAge)
	if err != nil {
		return nil, nil, err
	}
	return refs.SnapshotIDs, refs.Skips, nil
}

// ReferencedGangSnapshotRefs performs a strictly read-only scan of gang manifests in c's bucket,
// returning pinned snapshot IDs, referenced member buckets, whether any active member omitted
// its bucket name, and any unverifiable manifests skipped past max(GangManifestUnverifiableMaxAge, maxUnclaimedAge).
// It never issues delete or write requests so it is safe to run against read-only peer buckets.
func (c *Client) ReferencedGangSnapshotRefs(ctx context.Context, now time.Time, maxUnclaimedAge time.Duration) (GangSnapshotRefs, error) {
	if err := ctx.Err(); err != nil {
		return GangSnapshotRefs{}, err
	}
	items, err := c.listObjectsWithPrefix(ctx, c.gangsBasePrefix())
	if err != nil {
		return GangSnapshotRefs{}, fmt.Errorf("list gang manifests: %w", err)
	}
	out := GangSnapshotRefs{
		SnapshotIDs:       make(map[string]bool),
		ReferencedBuckets: make(map[string]bool),
	}
	nowUnix := now.Unix()
	unverifiableGrace := GangManifestUnverifiableGrace(maxUnclaimedAge)
	for _, item := range items {
		if err := ctx.Err(); err != nil {
			return GangSnapshotRefs{}, err
		}
		if !strings.HasSuffix(item.Name, "/state.json") {
			continue
		}
		raw, dlGen, notFound, err := c.downloadOptionalBytesWithGenRetry(ctx, item.Name)
		if err != nil {
			return GangSnapshotRefs{}, fmt.Errorf("read gang manifest %s: %w", item.Name, err)
		}
		if notFound {
			continue
		}
		updatedAt, hasUpdated := parseGCSItemTimestamp(item)
		olderThanGrace := hasUpdated && now.Sub(updatedAt) > unverifiableGrace
		var st GangState
		var unverCause error
		if len(raw) == 0 {
			unverCause = fmt.Errorf("empty gang manifest %s", item.Name)
		} else if err := json.Unmarshal(raw, &st); err != nil {
			unverCause = fmt.Errorf("decode gang manifest %s: %w", item.Name, err)
		} else if err := validateGangStateSchemaVersion(st); err != nil {
			unverCause = fmt.Errorf("validate gang manifest %s: %w", item.Name, err)
		} else if err := c.verifyGangStateSignature(st); err != nil {
			unverCause = fmt.Errorf("verify gang manifest %s: %w", item.Name, err)
		}
		if unverCause != nil {
			listGen := strings.TrimSpace(item.Generation)
			obsGen := listGen
			if dlGen != "" {
				obsGen = dlGen
			}
			if olderThanGrace {
				if listGen != "" {
					if dlGen != "" {
						if !c.gangGenerationsEqual(dlGen, listGen) {
							return GangSnapshotRefs{}, fmt.Errorf("gang manifest %s generation changed between list and read (%s -> %s): %w", item.Name, listGen, dlGen, unverCause)
						}
					} else {
						meta, metaNF, metaErr := c.getOptionalObjectMetadata(ctx, item.Name)
						if metaErr != nil {
							return GangSnapshotRefs{}, fmt.Errorf("re-check gang manifest %s metadata after verification error (%v): %w", item.Name, unverCause, metaErr)
						}
						if metaNF {
							continue
						}
						metaGen := ""
						if meta != nil {
							metaGen = strings.TrimSpace(meta.Generation)
						}
						if !c.gangGenerationsEqual(metaGen, listGen) {
							return GangSnapshotRefs{}, fmt.Errorf("gang manifest %s generation changed between list and read (%s -> %s): %w", item.Name, listGen, metaGen, unverCause)
						}
						if ts2, ok := objectMetadataTimestamp(meta); ok {
							updatedAt = ts2
							if now.Sub(ts2) <= unverifiableGrace {
								olderThanGrace = false
							}
						}
					}
				} else {
					meta, metaNF, metaErr := c.getOptionalObjectMetadata(ctx, item.Name)
					if metaErr != nil {
						return GangSnapshotRefs{}, fmt.Errorf("re-check gang manifest %s metadata after verification error (%v): %w", item.Name, unverCause, metaErr)
					}
					if metaNF {
						continue
					}
					metaGen := ""
					if meta != nil {
						metaGen = strings.TrimSpace(meta.Generation)
					}
					if metaGen == "" {
						return GangSnapshotRefs{}, fmt.Errorf("gang manifest %s missing authoritative generation during verification re-check: %w", item.Name, unverCause)
					}
					if dlGen != "" && !c.gangGenerationsEqual(metaGen, dlGen) {
						return GangSnapshotRefs{}, fmt.Errorf("gang manifest %s generation changed between read and metadata re-check (%s -> %s): %w", item.Name, dlGen, metaGen, unverCause)
					}
					obsGen = metaGen
					ts2, ok := objectMetadataTimestamp(meta)
					if !ok {
						hasUpdated = false
						olderThanGrace = false
					} else {
						updatedAt = ts2
						hasUpdated = true
						if now.Sub(ts2) <= unverifiableGrace {
							olderThanGrace = false
						}
					}
				}
				if olderThanGrace {
					out.Skips = append(out.Skips, GangManifestSkip{ObjectName: item.Name, UpdatedAt: updatedAt, Err: unverCause})
					continue
				}
			}
			return GangSnapshotRefs{}, &GangManifestUnverifiableError{
				Bucket:     c.Bucket,
				ObjectName: item.Name,
				Generation: obsGen,
				UpdatedAt:  updatedAt,
				HasUpdated: hasUpdated,
				Err:        unverCause,
			}
		}
		if st.Tombstone {
			continue
		}
		effectiveMaxAge := max(maxUnclaimedAge, GangManifestUnclaimedTTL)
		hasActiveClaim := st.Claim != nil && st.Claim.ClaimExpiresUnix > nowUnix
		if !hasActiveClaim && st.UpdatedAtUnix > 0 && nowUnix-st.UpdatedAtUnix > int64(effectiveMaxAge/time.Second) {
			continue
		}
		for _, m := range st.Members {
			id := strings.TrimSpace(m.SnapshotID)
			if id == "" {
				continue
			}
			out.SnapshotIDs[id] = true
			if bkt := strings.TrimSpace(m.Bucket); bkt != "" {
				out.ReferencedBuckets[bkt] = true
			} else {
				out.HasUnbucketedRef = true
				if selfBkt := strings.TrimSpace(c.Bucket); selfBkt != "" {
					out.ReferencedBuckets[selfBkt] = true
				}
			}
		}
	}
	return out, nil
}

// PruneExpiredGangTombstones deletes verified, tombstoned gang manifests in c's bucket whose
// server-side timestamp is strictly older than GangManifestTombstoneRetention using
// ifGenerationMatch. Callers MUST invoke this strictly from a leader-only pass over owned buckets,
// never against read-only peer buckets.
func (c *Client) PruneExpiredGangTombstones(ctx context.Context, now time.Time) (int, error) {
	if err := ctx.Err(); err != nil {
		return 0, err
	}
	items, err := c.listObjectsWithPrefix(ctx, c.gangsBasePrefix())
	if err != nil {
		return 0, fmt.Errorf("list gang manifests for tombstone pruning: %w", err)
	}
	pruned := 0
	var firstErr error
	for _, item := range items {
		if err := ctx.Err(); err != nil {
			return pruned, err
		}
		if !strings.HasSuffix(item.Name, "/state.json") || strings.TrimSpace(item.Generation) == "" {
			continue
		}
		updatedAt, hasUpdated := parseGCSItemTimestamp(item)
		if !hasUpdated || now.Sub(updatedAt) <= GangManifestTombstoneRetention {
			continue
		}
		raw, notFound, err := c.downloadOptionalBytesWithRetry(ctx, item.Name)
		if err != nil {
			if firstErr == nil {
				firstErr = fmt.Errorf("read gang manifest %s: %w", item.Name, err)
			}
			continue
		}
		if notFound || len(raw) == 0 {
			continue
		}
		var st GangState
		if err := json.Unmarshal(raw, &st); err != nil {
			continue
		}
		if err := validateGangStateSchemaVersion(st); err != nil {
			continue
		}
		if err := c.verifyGangStateSignature(st); err != nil {
			continue
		}
		if !st.Tombstone {
			continue
		}
		if dErr := c.deleteObjectWithGenerationMatchRetry(ctx, item.Name, item.Generation); dErr != nil {
			var stErr *gcsHTTPStatusError
			isS3Conflict := c.IsS3() && errors.As(dErr, &stErr) && stErr.StatusCode == http.StatusConflict
			if errors.Is(dErr, ErrPreconditionFailed) || IsHTTPStatusCode(dErr, http.StatusNotFound) || isS3Conflict {
				continue
			}
			if firstErr == nil {
				firstErr = fmt.Errorf("delete expired gang tombstone %s: %w", item.Name, dErr)
			}
			continue
		}
		pruned++
	}
	return pruned, firstErr
}

func objectMetadataTimestamp(meta *ObjectMetadata) (time.Time, bool) {
	if meta == nil {
		return time.Time{}, false
	}
	if !meta.Updated.IsZero() {
		return meta.Updated, true
	}
	if !meta.TimeCreated.IsZero() {
		return meta.TimeCreated, true
	}
	return time.Time{}, false
}

func parseGCSItemTimestamp(item gcsListItem) (time.Time, bool) {
	for _, raw := range []string{item.Updated, item.TimeCreated} {
		raw = strings.TrimSpace(raw)
		if raw == "" {
			continue
		}
		if ts, err := time.Parse(time.RFC3339Nano, raw); err == nil {
			return ts, true
		}
		if ts, err := time.Parse(time.RFC3339, raw); err == nil {
			return ts, true
		}
	}
	return time.Time{}, false
}
