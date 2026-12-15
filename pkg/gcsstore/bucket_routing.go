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
	"encoding/json"
	"fmt"
	"regexp"
	"sort"
	"strings"
)

var gceZonePattern = regexp.MustCompile(`^[a-z]+-[a-z]+[0-9]+-([a-z]|ai[0-9]+[a-z])$`)

// ZoneRegion returns the GCE region prefix for a validated GCE zone (for example
// "us-central1-a" -> "us-central1" and "us-central1-ai1a" -> "us-central1").
func ZoneRegion(zone string) string {
	z := strings.TrimSpace(zone)
	idx := strings.LastIndexByte(z, '-')
	if idx <= 0 {
		return ""
	}
	return z[:idx]
}

// ValidateGCEZone verifies that zone matches the standard GCE zone format
// (for example "us-central1-a", "europe-west4-b", or "us-central1-ai1a").
func ValidateGCEZone(zone string) error {
	z := strings.TrimSpace(zone)
	if z == "" {
		return fmt.Errorf("empty GCE zone")
	}
	if !gceZonePattern.MatchString(z) {
		return fmt.Errorf("invalid GCE zone %q (must match %s)", z, gceZonePattern.String())
	}
	return nil
}

// ParseBucketsByZone parses GCS_BUCKETS_BY_ZONE from either a JSON object
// ({"us-central1-a":"bkt-a"}) or a comma-separated zone=bucket list, validating
// every GCE zone key and GCS bucket name.
func ParseBucketsByZone(raw string) (map[string]string, error) {
	trimmed := strings.TrimSpace(raw)
	if trimmed == "" {
		return nil, nil
	}
	out := make(map[string]string)
	if strings.HasPrefix(trimmed, "{") {
		var parsed map[string]string
		if err := json.Unmarshal([]byte(trimmed), &parsed); err != nil {
			return nil, fmt.Errorf("parse GCS_BUCKETS_BY_ZONE JSON: %w", err)
		}
		for rawZone, rawBucket := range parsed {
			zone := strings.TrimSpace(rawZone)
			bucket := strings.TrimSpace(rawBucket)
			if err := ValidateGCEZone(zone); err != nil {
				return nil, fmt.Errorf("GCS_BUCKETS_BY_ZONE: %w", err)
			}
			if err := ValidateBucketName(bucket); err != nil {
				return nil, fmt.Errorf("GCS_BUCKETS_BY_ZONE[%s]: %w", zone, err)
			}
			if prev, dup := out[zone]; dup && prev != bucket {
				return nil, fmt.Errorf("GCS_BUCKETS_BY_ZONE: duplicate zone %q", zone)
			}
			out[zone] = bucket
		}
		if len(out) == 0 {
			return nil, nil
		}
		return out, nil
	}
	for _, entry := range strings.Split(trimmed, ",") {
		part := strings.TrimSpace(entry)
		if part == "" {
			continue
		}
		eq := strings.IndexByte(part, '=')
		if eq <= 0 || eq == len(part)-1 {
			return nil, fmt.Errorf("GCS_BUCKETS_BY_ZONE: invalid entry %q (expected zone=bucket)", part)
		}
		zone := strings.TrimSpace(part[:eq])
		bucket := strings.TrimSpace(part[eq+1:])
		if err := ValidateGCEZone(zone); err != nil {
			return nil, fmt.Errorf("GCS_BUCKETS_BY_ZONE: %w", err)
		}
		if err := ValidateBucketName(bucket); err != nil {
			return nil, fmt.Errorf("GCS_BUCKETS_BY_ZONE[%s]: %w", zone, err)
		}
		if _, dup := out[zone]; dup {
			return nil, fmt.Errorf("GCS_BUCKETS_BY_ZONE: duplicate zone %q", zone)
		}
		out[zone] = bucket
	}
	if len(out) == 0 {
		return nil, nil
	}
	return out, nil
}

// ParseBucketList parses a comma-separated list of GCS bucket names (for example
// GCS_RETIRED_BUCKETS), deduplicating entries while preserving order and validating
// each bucket name.
func ParseBucketList(raw string) ([]string, error) {
	trimmed := strings.TrimSpace(raw)
	if trimmed == "" {
		return nil, nil
	}
	var out []string
	seen := make(map[string]bool)
	for _, entry := range strings.Split(trimmed, ",") {
		b := strings.TrimSpace(entry)
		if b == "" {
			continue
		}
		if err := ValidateBucketName(b); err != nil {
			return nil, err
		}
		if !seen[b] {
			seen[b] = true
			out = append(out, b)
		}
	}
	return out, nil
}

// SortedBucketsByZoneValues returns the deduplicated, deterministically sorted bucket
// names configured as values in byZone.
func SortedBucketsByZoneValues(byZone map[string]string) []string {
	if len(byZone) == 0 {
		return nil
	}
	seen := make(map[string]bool, len(byZone))
	out := make([]string, 0, len(byZone))
	for _, raw := range byZone {
		b := strings.TrimSpace(raw)
		if b != "" && !seen[b] {
			seen[b] = true
			out = append(out, b)
		}
	}
	sort.Strings(out)
	return out
}

// ValidateBucketRoutingConfig enforces the strict W <= O <= A bucket set invariants:
//   - bucketsByZone and retiredBuckets are rejected when storage.provider is s3.
//   - every zone in bucketsByZone is a valid GCE zone, every bucket name is valid,
//     and all zones in bucketsByZone belong to a single GCE region (this cluster's region).
//   - values(bucketsByZone) and retiredBuckets are disjoint from allowed (peer) buckets.
//   - retiredBuckets are disjoint from W = {primary, local} U values(bucketsByZone).
func ValidateBucketRoutingConfig(provider, primary, local string, byZone map[string]string, retired, allowed []string) error {
	if normalizeStorageProvider(provider) == StorageProviderS3 {
		if len(byZone) > 0 || len(retired) > 0 {
			return fmt.Errorf("GCS_BUCKETS_BY_ZONE and GCS_RETIRED_BUCKETS are not supported with storage provider %q", StorageProviderS3)
		}
		return nil
	}

	writable := make(map[string]bool, 2+len(byZone))
	if b := strings.TrimSpace(primary); b != "" {
		writable[b] = true
	}
	if b := strings.TrimSpace(local); b != "" {
		writable[b] = true
	}

	byZoneValues := make(map[string]bool, len(byZone))
	sortedZones := make([]string, 0, len(byZone))
	for z := range byZone {
		sortedZones = append(sortedZones, z)
	}
	sort.Strings(sortedZones)
	var firstRegion, firstZone string
	for _, z := range sortedZones {
		zone := strings.TrimSpace(z)
		bucket := strings.TrimSpace(byZone[z])
		if err := ValidateGCEZone(zone); err != nil {
			return err
		}
		if err := ValidateBucketName(bucket); err != nil {
			return fmt.Errorf("bucketsByZone[%s]: %w", zone, err)
		}
		reg := ZoneRegion(zone)
		if firstRegion == "" {
			firstRegion = reg
			firstZone = zone
		} else if reg != firstRegion {
			return fmt.Errorf("bucketsByZone must only contain zones from a single GCE region (got %q in %q and %q in %q; list only this cluster's zones in bucketsByZone and use allowedBuckets for peer regions)", firstZone, firstRegion, zone, reg)
		}
		byZoneValues[bucket] = true
		writable[bucket] = true
	}

	allowedSet := make(map[string]bool, len(allowed))
	for _, raw := range allowed {
		if b := strings.TrimSpace(raw); b != "" {
			allowedSet[b] = true
		}
	}
	for _, b := range SortedBucketsByZoneValues(byZone) {
		if allowedSet[b] {
			return fmt.Errorf("bucket %q cannot appear in both bucketsByZone and allowedBuckets (peer restore buckets must remain disjoint from zonal writable buckets)", b)
		}
	}

	for _, raw := range retired {
		b := strings.TrimSpace(raw)
		if b == "" {
			continue
		}
		if err := ValidateBucketName(b); err != nil {
			return fmt.Errorf("retiredBuckets: %w", err)
		}
		if writable[b] {
			return fmt.Errorf("retired bucket %q must not also be configured as a writable bucket (bucket, localBucket, or bucketsByZone)", b)
		}
		if allowedSet[b] {
			return fmt.Errorf("retired bucket %q cannot also appear in allowedBuckets (peer restore buckets must remain disjoint from owned retiredBuckets)", b)
		}
	}
	return nil
}
