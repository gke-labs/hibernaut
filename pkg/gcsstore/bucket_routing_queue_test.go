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
	"strings"
	"testing"
)

func TestValidateBucketQueueKeyAndParseBucketsByQueue(t *testing.T) {
	validKeys := []string{
		"a",
		"train-lq",
		"team.queue-1",
		"team-a/train-lq",
		"ns1/sub.domain-queue",
		strings.Repeat("a", 63) + "/" + strings.Repeat("b", 63),
	}
	for _, k := range validKeys {
		if err := ValidateBucketQueueKey(k); err != nil {
			t.Errorf("ValidateBucketQueueKey(%q) unexpected error: %v", k, err)
		}
	}

	invalidKeys := []string{
		"",
		" ",
		" train-lq",
		"train-lq ",
		"team a/train-lq",
		"Team-A/train-lq",
		"team-a/Train-LQ",
		"/train-lq",
		"team-a/",
		"a/b/c",
		"team-a//train-lq",
		"-bad/train-lq",
		"bad-/train-lq",
		"team-a/-bad",
		"team-a/bad-",
		"team.dot/train-lq",
		"team-a/bad..queue",
		strings.Repeat("a", 64) + "/train-lq",
		"team-a/" + strings.Repeat("b", 64),
		strings.Repeat("b", 63) + "." + strings.Repeat("c", 63) + "." + strings.Repeat("d", 63) + "." + strings.Repeat("e", 62), // 254 chars
	}
	for _, k := range invalidKeys {
		if err := ValidateBucketQueueKey(k); err == nil {
			t.Errorf("ValidateBucketQueueKey(%q) = nil, want error", k)
		}
	}

	fromJSON, err := ParseBucketsByQueue(`{"team-a/q1":"bkt-a","q2":"bkt-b"}`)
	if err != nil {
		t.Fatalf("ParseBucketsByQueue JSON: %v", err)
	}
	if fromJSON["team-a/q1"] != "bkt-a" || fromJSON["q2"] != "bkt-b" {
		t.Fatalf("unexpected JSON map: %+v", fromJSON)
	}

	fromCSV, err := ParseBucketsByQueue("team-a/q1=bkt-a, q2=bkt-b")
	if err != nil {
		t.Fatalf("ParseBucketsByQueue CSV: %v", err)
	}
	if fromCSV["team-a/q1"] != "bkt-a" || fromCSV["q2"] != "bkt-b" {
		t.Fatalf("unexpected CSV map: %+v", fromCSV)
	}

	if empty, err := ParseBucketsByQueue("   "); err != nil || empty != nil {
		t.Fatalf("ParseBucketsByQueue empty = (%v, %v), want (nil, nil)", empty, err)
	}
	if emptyObj, err := ParseBucketsByQueue("{}"); err != nil || emptyObj != nil {
		t.Fatalf("ParseBucketsByQueue {} = (%v, %v), want (nil, nil)", emptyObj, err)
	}

	badRaw := []string{
		`{"bad/key/extra":"bkt-a"}`,
		`{" bad":"bkt-a"}`,
		`{"q1":"bad..bucket"}`,
		`{"q1":"` + strings.Repeat("a", 64) + `"}`,
		`{"q1":"gs://bkt-a"}`,
		`{not-json`,
		`q1`,
		`=bkt-a`,
		`q1=`,
		`q1=bkt-a,q1=bkt-b`,
	}
	for _, raw := range badRaw {
		if _, err := ParseBucketsByQueue(raw); err == nil {
			t.Errorf("ParseBucketsByQueue(%q) = nil, want error", raw)
		}
	}
}

func TestValidateBucketRoutingConfigWithQueues(t *testing.T) {
	dotted222 := strings.Join([]string{strings.Repeat("a", 63), strings.Repeat("b", 63), strings.Repeat("c", 63), strings.Repeat("d", 30)}, ".")
	dotted223 := dotted222 + "e"

	if err := ValidateBucketRoutingConfigWithQueues(
		StorageProviderGCS,
		"primary-bkt",
		"local-bkt",
		map[string]string{"us-central1-a": "zonal-a-bkt"},
		map[string]string{"team-a/q1": "queue-a-bkt", "q2": dotted222},
		[]string{"retired-bkt"},
		[]string{"peer-ro-bkt"},
	); err != nil {
		t.Fatalf("valid config failed: %v", err)
	}

	cases := []struct {
		name     string
		provider string
		byQueue  map[string]string
		retired  []string
		allowed  []string
		wantSub  string
	}{
		{
			name:     "s3_rejected",
			provider: StorageProviderS3,
			byQueue:  map[string]string{"q1": "queue-a-bkt"},
			wantSub:  "not supported with storage provider",
		},
		{
			name:     "overlap_allowed",
			provider: StorageProviderGCS,
			byQueue:  map[string]string{"q1": "peer-ro-bkt"},
			allowed:  []string{"peer-ro-bkt"},
			wantSub:  "bucketsByQueue and allowedBuckets",
		},
		{
			name:     "overlap_retired",
			provider: StorageProviderGCS,
			byQueue:  map[string]string{"q1": "retired-bkt"},
			retired:  []string{"retired-bkt"},
			wantSub:  "must not also be configured as a writable bucket",
		},
		{
			name:     "bucket_too_long_223",
			provider: StorageProviderGCS,
			byQueue:  map[string]string{"q1": dotted223},
			wantSub:  "between 3 and 222",
		},
		{
			name:     "bucket_double_dot",
			provider: StorageProviderGCS,
			byQueue:  map[string]string{"q1": "bad..bucket"},
			wantSub:  "consecutive dots",
		},
		{
			name:     "bad_key",
			provider: StorageProviderGCS,
			byQueue:  map[string]string{"a/b/c": "queue-a-bkt"},
			wantSub:  "invalid queue key",
		},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			err := ValidateBucketRoutingConfigWithQueues(tc.provider, "primary-bkt", "local-bkt", nil, tc.byQueue, tc.retired, tc.allowed)
			if err == nil || !strings.Contains(err.Error(), tc.wantSub) {
				t.Fatalf("err = %v, want substring %q", err, tc.wantSub)
			}
		})
	}
}
