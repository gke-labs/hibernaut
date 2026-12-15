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
	"context"
	"crypto/hmac"
	"crypto/sha256"
	"encoding/base64"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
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

// ComputeWorkloadStateHMAC returns the hex-encoded HMAC-SHA256 digest over the
// canonical WorkloadState fields.
func ComputeWorkloadStateHMAC(st WorkloadState, key []byte) (string, error) {
	if len(key) == 0 {
		return "", fmt.Errorf("empty manifest HMAC key")
	}
	canon := canonicalWorkloadState{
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
	payload, err := json.Marshal(canon)
	if err != nil {
		return "", fmt.Errorf("marshal canonical workload state: %w", err)
	}
	mac := hmac.New(sha256.New, key)
	_, _ = mac.Write(payload)
	return hex.EncodeToString(mac.Sum(nil)), nil
}

func (c *Client) verifyWorkloadStateSignature(st WorkloadState, allowUnsignedLegacy bool) error {
	if c == nil {
		return nil
	}
	sig := strings.ToLower(strings.TrimSpace(st.HMACSHA256))
	if sig == "" {
		if c.RequireSignedManifests && !allowUnsignedLegacy {
			return fmt.Errorf("workload state %q missing required HMAC-SHA256 signature", st.LogicalKey)
		}
		return nil
	}
	hasPrimary := len(c.ManifestHMACKey) > 0
	hasPrev := len(c.PreviousManifestHMACKey) > 0
	if !hasPrimary && !hasPrev {
		if c.RequireSignedManifests {
			return fmt.Errorf("workload state %q requires HMAC-SHA256 verification, but no manifest HMAC key is configured", st.LogicalKey)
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
			return fmt.Errorf("workload state %q signed with untrusted keyId %q", st.LogicalKey, keyID)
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
		expected, err := ComputeWorkloadStateHMAC(st, key)
		if err != nil {
			return err
		}
		if hmac.Equal([]byte(sig), []byte(expected)) {
			return nil
		}
	}
	return fmt.Errorf("workload state %q HMAC-SHA256 verification failed: state.json tampered", st.LogicalKey)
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
	if existing == nil {
		return incoming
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

	existingNewer := existing.PreemptionCount > incoming.PreemptionCount ||
		(!existing.UpdatedAt.IsZero() && !incoming.UpdatedAt.IsZero() && existing.UpdatedAt.After(incoming.UpdatedAt))
	if existingNewer && strings.TrimSpace(existing.LastSnapshotID) != "" && existing.LastSnapshotID != incoming.LastSnapshotID &&
		(existingSnapshotUsable == nil || existingSnapshotUsable(existing)) {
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
	fillKnownSnapshotCreatedAts(&merged, existing)
	return merged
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
	if SanitizeLogicalKey(st.LogicalKey) == "" {
		return fmt.Errorf("empty WorkloadState.LogicalKey")
	}
	if st.UpdatedAt.IsZero() {
		st.UpdatedAt = time.Now().UTC()
	}
	var excludedSet map[string]bool
	for _, rawID := range excludedSnapshotIDs {
		if id := strings.TrimSpace(rawID); id != "" {
			if excludedSet == nil {
				excludedSet = make(map[string]bool, len(excludedSnapshotIDs))
			}
			excludedSet[id] = true
		}
	}
	objName := c.workloadStateObjectName(st.LogicalKey)

	var lastErr error
	for attempt := 0; attempt < 3; attempt++ {
		meta, notFound, metaErr := c.getOptionalObjectMetadata(ctx, objName)
		if metaErr != nil {
			return metaErr
		}

		var existing *WorkloadState
		ifGen := ""
		if notFound {
			ifGen = "0"
		} else {
			if meta != nil && strings.TrimSpace(meta.Generation) != "" {
				ifGen = strings.TrimSpace(meta.Generation)
			}
			rawExisting, dlNotFound, dlErr := c.downloadOptionalBytesWithRetry(ctx, objName)
			if dlErr != nil {
				return dlErr
			}
			if dlNotFound {
				ifGen = "0"
			} else if len(rawExisting) > 0 {
				var parsed WorkloadState
				if uErr := json.Unmarshal(rawExisting, &parsed); uErr == nil {
					if vErr := c.verifyWorkloadStateSignature(parsed, !c.RequireSignedManifests); vErr == nil {
						existing = &parsed
					}
				}
			}
		}

		candidate := mergeWorkloadStateWith(existing, st, func(ex *WorkloadState) bool {
			if ex != nil && len(excludedSet) > 0 && excludedSet[strings.TrimSpace(ex.LastSnapshotID)] {
				return false
			}
			missing, mErr := c.workloadStateSnapshotMissing(ctx, ex)
			return mErr != nil || !missing
		})
		if len(excludedSet) > 0 && excludedSet[strings.TrimSpace(candidate.PreviousSnapshotID)] {
			candidate.PreviousSnapshotID = ""
			candidate.PreviousSnapshotBucket = ""
			candidate.PreviousSnapshotCreatedAt = ""
		}
		if existing != nil && len(excludedSet) > 0 &&
			(excludedSet[strings.TrimSpace(existing.LastSnapshotID)] || excludedSet[strings.TrimSpace(existing.PreviousSnapshotID)]) &&
			!existing.UpdatedAt.IsZero() && !candidate.UpdatedAt.After(existing.UpdatedAt) {
			candidate.UpdatedAt = existing.UpdatedAt.Add(time.Millisecond)
		}
		if len(c.ManifestHMACKey) > 0 {
			sig, sigErr := ComputeWorkloadStateHMAC(candidate, c.ManifestHMACKey)
			if sigErr != nil {
				return fmt.Errorf("sign WorkloadState: %w", sigErr)
			}
			keyID := c.ManifestHMACKeyID
			if keyID == "" {
				keyID = DeriveHMACKeyID(c.ManifestHMACKey)
			}
			candidate.HMACKeyID = keyID
			candidate.HMACSHA256 = sig
		}
		data, mErr := json.Marshal(candidate)
		if mErr != nil {
			return fmt.Errorf("marshal WorkloadState: %w", mErr)
		}
		_, upErr := c.uploadBytesWithGenerationMatch(ctx, objName, data, "application/json", ifGen)
		if upErr == nil {
			return nil
		}
		lastErr = upErr
		var stErr *gcsHTTPStatusError
		isS3Conflict := c.IsS3() && errors.As(upErr, &stErr) && stErr.StatusCode == http.StatusConflict
		if !errors.Is(upErr, ErrPreconditionFailed) && !isS3Conflict {
			return upErr
		}
	}
	return fmt.Errorf("SaveWorkloadState CAS failed after 3 attempts for %s: %w", st.LogicalKey, lastErr)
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
	var st WorkloadState
	if err := json.Unmarshal(body, &st); err != nil {
		return nil, fmt.Errorf("parse WorkloadState %s: %w", objName, err)
	}
	if SanitizeLogicalKey(st.LogicalKey) != "" && SanitizeLogicalKey(st.LogicalKey) != SanitizeLogicalKey(logicalKey) {
		return nil, fmt.Errorf("workload state %s logicalKey mismatch: got %q, want %q", objName, st.LogicalKey, logicalKey)
	}
	if err := c.verifyWorkloadStateSignature(st, false); err != nil {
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
			var st WorkloadState
			if err := json.Unmarshal(data, &st); err != nil {
				return fmt.Errorf("parse workload state %s: %w", itemName, err)
			}
			if err := c.verifyWorkloadStateSignature(st, !c.RequireSignedManifests); err != nil {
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
			u := fmt.Sprintf("%s/storage/v1/b/%s/o?prefix=%s&maxResults=1000&fields=nextPageToken,items(name,size,crc32c,timeCreated,updated)",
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
