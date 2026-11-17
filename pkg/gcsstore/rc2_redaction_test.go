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
	"errors"
	"net/url"
	"strings"
	"testing"
)

func TestRC2RedactURLErrorScrubsQueryParameters(t *testing.T) {
	rawErr := &url.Error{
		Op:  "Post",
		URL: "https://storage.googleapis.com/upload/storage/v1/b/test-bkt/o?uploadType=resumable&upload_id=secret-session-token-12345",
		Err: context.DeadlineExceeded,
	}

	got := redactURLError(rawErr)
	if got == nil {
		t.Fatalf("expected non-nil error")
	}
	if strings.Contains(got.Error(), "secret-session-token-12345") || strings.Contains(got.Error(), "upload_id=") {
		t.Fatalf("expected query parameters redacted from error string, got: %s", got.Error())
	}
	if !strings.Contains(got.Error(), "?<redacted>") {
		t.Fatalf("expected ?<redacted> marker in scrubbed URL error, got: %s", got.Error())
	}
	if !errors.Is(got, context.DeadlineExceeded) {
		t.Fatalf("expected errors.Is(context.DeadlineExceeded) preserved after redaction")
	}

	var nilWatchdog *stallWatchdog
	norm := nilWatchdog.NormalizeError(rawErr)
	if strings.Contains(norm.Error(), "secret-session-token-12345") {
		t.Fatalf("expected NormalizeError to redact query string even when watchdog is nil, got: %s", norm.Error())
	}
}
