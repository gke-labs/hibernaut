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
	"net"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/go-logr/logr"
)

func TestRapidZonal429QuotaFastFailAndSentinel(t *testing.T) {
	t.Run("xml_put_rapid_zonal_bytes_fast_fails_without_retry", func(t *testing.T) {
		ResetXMLBucketCacheForTest()
		defer ResetXMLBucketCacheForTest()

		var hits atomic.Int64
		srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			hits.Add(1)
			w.Header().Set("Retry-After", "3")
			w.WriteHeader(http.StatusTooManyRequests)
			_, _ = w.Write([]byte(`<Error><Code>TooManyRequests</Code><Message>Quota exceeded for quota metric 'rapid_zonal_bytes' and limit 'Rapid storage class bytes per project per zone'.</Message></Error>`))
		}))
		defer srv.Close()

		c := NewClient("rapid-quota-bucket", "snap")
		c.BaseURL = srv.URL
		c.AllowLoopbackEndpointForTest = true
		c.Protocol = GCSProtocolXML
		c.RetryMaxAttempts = 12
		c.RetryBaseDelay = 200 * time.Millisecond
		c.tokenPtr.Store(&tokenState{cachedToken: "test-gcs-token", tokenExpiry: time.Now().Add(time.Hour)})

		start := time.Now()
		_, err := c.uploadBytesWithCRC(context.Background(), "snap/snap-1/trainer/files/pstree.img", []byte("payload"), "application/octet-stream")
		elapsed := time.Since(start)
		if err == nil {
			t.Fatal("expected quota error, got nil")
		}
		if !errors.Is(err, ErrSnapshotQuotaExhausted) || !IsQuotaExhausted(err) {
			t.Fatalf("expected ErrSnapshotQuotaExhausted / IsQuotaExhausted, got %v", err)
		}
		if got := hits.Load(); got != 1 {
			t.Fatalf("expected fast-fail with exactly 1 HTTP attempt (no 12x retry), got %d", got)
		}
		if elapsed > 2*time.Second {
			t.Fatalf("expected fast-fail well under 2s, took %v", elapsed)
		}
	})

	t.Run("json_upload_rapid_storage_class_byte_fast_fails", func(t *testing.T) {
		var hits atomic.Int64
		srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			hits.Add(1)
			w.WriteHeader(http.StatusTooManyRequests)
			_, _ = w.Write([]byte(`{"error":{"code":429,"message":"Rapid storage class byte quota exhausted in zone us-central1-a"}}`))
		}))
		defer srv.Close()

		c := NewClient("rapid-json-bucket", "snap")
		c.BaseURL = srv.URL
		c.AllowLoopbackEndpointForTest = true
		c.Protocol = GCSProtocolJSON
		c.RetryMaxAttempts = 8
		c.tokenPtr.Store(&tokenState{cachedToken: "test-gcs-token", tokenExpiry: time.Now().Add(time.Hour)})

		_, err := c.uploadBytesWithCRC(context.Background(), "snap/snap-1/trainer/files/manifest.yaml", []byte("data"), "application/octet-stream")
		if !IsQuotaExhausted(err) {
			t.Fatalf("expected IsQuotaExhausted(err)=true, got %v", err)
		}
		if got := hits.Load(); got != 1 {
			t.Fatalf("expected 1 attempt without retry, got %d", got)
		}
	})

	t.Run("transient_429_rate_limit_still_retries_and_not_quota_exhausted", func(t *testing.T) {
		for _, tc := range []struct {
			name string
			body string
		}{
			{name: "generic_rate_limit", body: "Too Many Requests: transient rateLimitExceeded"},
			{name: "rapid_per_minute_request_quota_without_byte", body: "Rapid storage per-minute request quota exceeded"},
		} {
			t.Run(tc.name, func(t *testing.T) {
				statusErr := &gcsHTTPStatusError{
					Op:         "upload",
					ObjectName: "obj",
					StatusCode: http.StatusTooManyRequests,
					Body:       tc.body,
				}
				if IsQuotaExhausted(statusErr) {
					t.Fatalf("transient 429 %q must not match IsQuotaExhausted", tc.body)
				}
				retry, reason, _ := classifyGCSRetry(context.Background(), statusErr, 10*time.Millisecond)
				if !retry || reason != "rate_limited" {
					t.Fatalf("expected transient 429 %q to retry with reason=rate_limited, got retry=%v reason=%q", tc.body, retry, reason)
				}
			})
		}
	})

	t.Run("quota_exhausted_setFirstErr_closes_abortCh_and_pageserver_conns_preserving_firstErr", func(t *testing.T) {
		ln, err := net.Listen("tcp", "127.0.0.1:0")
		if err != nil {
			t.Fatalf("listen: %v", err)
		}
		ps := newDirectPageServer(ln, 0)
		clientConn, serverConn := net.Pipe()
		defer clientConn.Close()
		defer serverConn.Close()
		ps.registerConn(serverConn, true)

		sessionCtx, sessionCancel := context.WithCancel(context.Background())
		defer sessionCancel()
		sess := &PipelinedUploadSession{
			sessionCtx:    sessionCtx,
			sessionCancel: sessionCancel,
			abortCh:       make(chan struct{}),
			pageSrv:       ps,
		}

		readDone := make(chan error, 1)
		go func() {
			var buf [8]byte
			_, rErr := clientConn.Read(buf[:])
			readDone <- rErr
		}()

		quotaErr := &gcsHTTPStatusError{
			Op:         "upload",
			ObjectName: "obj",
			StatusCode: http.StatusTooManyRequests,
			Body:       "Quota exceeded for rapid_zonal_bytes",
		}
		sess.setFirstErr(quotaErr)

		if !IsQuotaExhausted(sess.FirstErr()) {
			t.Fatalf("expected FirstErr to preserve quota exhaustion error, got %v", sess.FirstErr())
		}
		select {
		case <-sess.abortCh:
		case <-time.After(time.Second):
			t.Fatal("expected setFirstErr(quota) to close abortCh immediately")
		}
		select {
		case <-sessionCtx.Done():
		case <-time.After(time.Second):
			t.Fatal("expected setFirstErr(quota) to cancel sessionCtx immediately")
		}
		select {
		case rErr := <-readDone:
			if rErr == nil {
				t.Fatal("expected active page-server connection to close with error")
			}
		case <-time.After(2 * time.Second):
			t.Fatal("timed out waiting for page-server connection to close on quota exhaustion")
		}
		// Secondary errors after quota abort must never overwrite FirstErr.
		sess.setFirstErr(errors.New("connection closed"))
		if !IsQuotaExhausted(sess.FirstErr()) {
			t.Fatalf("expected FirstErr to remain quota exhaustion error, got %v", sess.FirstErr())
		}
	})

	t.Run("pipelined_upload_session_fast_fails_on_rapid_429", func(t *testing.T) {
		ResetXMLBucketCacheForTest()
		defer ResetXMLBucketCacheForTest()

		var putHits atomic.Int64
		srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			if r.Method == http.MethodPut {
				putHits.Add(1)
				w.WriteHeader(http.StatusTooManyRequests)
				_, _ = w.Write([]byte(`<Error><Code>TooManyRequests</Code><Message>rapid_zonal_bytes quota exceeded</Message></Error>`))
				return
			}
			w.WriteHeader(http.StatusOK)
		}))
		defer srv.Close()

		baseDir := t.TempDir()
		contentUID := "snap-quota-pipe"
		ctrDir := filepath.Join(baseDir, "artifacts", contentUID, "containers", "trainer")
		if err := os.MkdirAll(ctrDir, 0o755); err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(filepath.Join(ctrDir, "manifest.yaml"), []byte("version: 1\n"), 0o600); err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(filepath.Join(ctrDir, "pstree.img"), []byte("pstree"), 0o600); err != nil {
			t.Fatal(err)
		}

		c := NewClient("rapid-pipe-bucket", "snap")
		c.BaseURL = srv.URL
		c.AllowLoopbackEndpointForTest = true
		c.Protocol = GCSProtocolXML
		c.Concurrency = 4
		c.RetryMaxAttempts = 12
		c.tokenPtr.Store(&tokenState{cachedToken: "test-gcs-token", tokenExpiry: time.Now().Add(time.Hour)})

		sess, err := c.StartPipelinedUpload(context.Background(), baseDir, contentUID, "trainer", logr.Discard())
		if err != nil {
			t.Fatalf("StartPipelinedUpload: %v", err)
		}
		start := time.Now()
		_, err = sess.Finish(context.Background())
		elapsed := time.Since(start)
		if !IsQuotaExhausted(err) {
			t.Fatalf("expected PipelinedUploadSession.Finish to return quota error, got %v", err)
		}
		if !IsQuotaExhausted(sess.FirstErr()) {
			t.Fatalf("expected sess.FirstErr() to carry quota error, got %v", sess.FirstErr())
		}
		if elapsed > 3*time.Second {
			t.Fatalf("expected pipelined upload to fast-fail quickly, took %v", elapsed)
		}
		if got := putHits.Load(); got > 8 {
			t.Fatalf("expected bounded PUT attempts without 12x retry storm, got %d", got)
		}
	})
}

func TestMarkBucketUsesGCSXMLLogsOncePerClientBucket(t *testing.T) {
	ResetXMLBucketCacheForTest()
	defer ResetXMLBucketCacheForTest()

	var logMu sync.Mutex
	loggedBuckets := make(map[string]int)
	SetXMLTransitionLogger(func(bucket, _ string) {
		logMu.Lock()
		loggedBuckets[bucket]++
		logMu.Unlock()
	})
	defer SetXMLTransitionLogger(nil)

	c := NewClient("zonal-bucket-a", "snap")
	independentSameBucket := NewClient("zonal-bucket-a", "snap")
	cloneSameBucket := c.WithNamespace("ns-1")
	cloneOtherBucket := c.WithBucket("zonal-bucket-b")

	var wg sync.WaitGroup
	for i := 0; i < 32; i++ {
		wg.Add(3)
		go func() {
			defer wg.Done()
			c.markBucketUsesGCSXML()
		}()
		go func() {
			defer wg.Done()
			cloneSameBucket.markBucketUsesGCSXML()
		}()
		go func() {
			defer wg.Done()
			independentSameBucket.markBucketUsesGCSXML()
		}()
	}
	wg.Wait()

	for i := 0; i < 8; i++ {
		cloneOtherBucket.markBucketUsesGCSXML()
	}

	// Struct literal client without xmlBuckets map still logs once per process/bucket.
	bareClient := &Client{Bucket: "zonal-bucket-bare"}
	bareClient2 := &Client{Bucket: "zonal-bucket-bare"}
	for i := 0; i < 8; i++ {
		bareClient.markBucketUsesGCSXML()
		bareClient2.markBucketUsesGCSXML()
	}

	logMu.Lock()
	defer logMu.Unlock()
	if got := loggedBuckets["zonal-bucket-a"]; got != 1 {
		t.Fatalf("expected exactly 1 XML transition INFO log for zonal-bucket-a across concurrent independent clients, got %d", got)
	}
	if got := loggedBuckets["zonal-bucket-b"]; got != 1 {
		t.Fatalf("expected exactly 1 XML transition INFO log for zonal-bucket-b, got %d", got)
	}
	if got := loggedBuckets["zonal-bucket-bare"]; got != 1 {
		t.Fatalf("expected exactly 1 XML transition INFO log for bare struct clients, got %d", got)
	}
}

func TestPostTransferFreeOSMemoryLifecycle(t *testing.T) {
	postTransferFreeOSMemoryMu.Lock()
	origMin := postTransferFreeOSMinBytes
	origFn := postTransferFreeOSMemoryFn
	postTransferFreeOSMinBytes = 1024
	var calls atomic.Int64
	calledCh := make(chan struct{}, 8)
	postTransferFreeOSMemoryFn = func() {
		calls.Add(1)
		select {
		case calledCh <- struct{}{}:
		default:
		}
	}
	postTransferFreeOSMemoryMu.Unlock()

	activeLargeTransfers.Store(0)
	pendingFreeOSMemoryBytes.Store(0)
	t.Cleanup(func() {
		postTransferFreeOSMemoryMu.Lock()
		postTransferFreeOSMinBytes = origMin
		postTransferFreeOSMemoryFn = origFn
		postTransferFreeOSMemoryMu.Unlock()
		activeLargeTransfers.Store(0)
		pendingFreeOSMemoryBytes.Store(0)
	})

	// Below threshold transfer does not trigger FreeOSMemory.
	beginLargeTransfer()
	endLargeTransfer(512)
	select {
	case <-calledCh:
		t.Fatal("unexpected FreeOSMemory call below byte threshold")
	case <-time.After(50 * time.Millisecond):
	}
	pendingFreeOSMemoryBytes.Store(0)

	// Concurrent transfers: finishing first transfer while second is active must not call FreeOSMemory.
	beginLargeTransfer()
	beginLargeTransfer()
	endLargeTransfer(4096)
	select {
	case <-calledCh:
		t.Fatal("unexpected FreeOSMemory call while another large transfer is active")
	case <-time.After(50 * time.Millisecond):
	}
	if got := calls.Load(); got != 0 {
		t.Fatalf("expected 0 FreeOSMemory calls while active transfer remains, got %d", got)
	}

	// Finishing last active transfer triggers FreeOSMemory asynchronously once.
	endLargeTransfer(4096)
	select {
	case <-calledCh:
	case <-time.After(2 * time.Second):
		t.Fatal("timed out waiting for post-transfer FreeOSMemory")
	}
	if got := calls.Load(); got != 1 {
		t.Fatalf("expected 1 FreeOSMemory call after all transfers finished, got %d", got)
	}
}
