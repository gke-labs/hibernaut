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
	"fmt"
	"os"
	"path/filepath"
	"sync/atomic"
	"testing"
	"time"

	"github.com/go-logr/logr"
	"golang.org/x/sys/unix"

	"github.com/ai-dynamo/snapshot/agent/pkg/nsmount"
)

func TestStagingHeadroomErrorAndSettleRetry(t *testing.T) {
	const (
		gib       = int64(1024 * 1024 * 1024)
		blockSize = int64(4096)
	)

	writeMeminfo := func(path string, totalBytes, availBytes int64) {
		t.Helper()
		content := fmt.Sprintf("MemTotal:       %d kB\nMemAvailable:   %d kB\n", totalBytes/1024, availBytes/1024)
		if err := os.WriteFile(path, []byte(content), 0o644); err != nil {
			t.Fatal(err)
		}
	}

	if got := tmpfsSettleRetryThreshold(100 * gib); got != 4*gib {
		t.Fatalf("threshold(100 GiB) = %d, want 4 GiB", got)
	}
	if got := tmpfsSettleRetryThreshold(500 * gib); got != 10*gib {
		t.Fatalf("threshold(500 GiB) = %d, want 10 GiB (2%%)", got)
	}

	t.Run("small MemAvailable shortfall succeeds on retry", func(t *testing.T) {
		origStatfs := statfsStagingFn
		origBackoffs := stagingSettleRetryBackoffs
		t.Cleanup(func() {
			statfsStagingFn = origStatfs
			stagingSettleRetryBackoffs = origBackoffs
		})
		stagingSettleRetryBackoffs = []time.Duration{time.Millisecond, time.Millisecond, time.Millisecond}

		tmpfsDir := filepath.Join(t.TempDir(), "tmpfs")
		if err := os.MkdirAll(tmpfsDir, 0o755); err != nil {
			t.Fatal(err)
		}
		memPath := filepath.Join(t.TempDir(), "meminfo")
		// MemTotal=128 GiB -> ramReserve=4 GiB (min(4 GiB, 5%)).
		// Request=20 GiB -> Needed=24 GiB. Initially 22 GiB -> Shortfall=2 GiB (<= 4 GiB).
		writeMeminfo(memPath, 128*gib, 22*gib)

		var calls atomic.Int32
		statfsStagingFn = func(path string, buf *unix.Statfs_t) error {
			n := calls.Add(1)
			if n == 3 {
				writeMeminfo(memPath, 128*gib, 30*gib)
			}
			*buf = unix.Statfs_t{
				Type:   unix.TMPFS_MAGIC,
				Bsize:  blockSize,
				Blocks: uint64((100 * gib) / blockSize),
				Bavail: uint64((80 * gib) / blockSize),
			}
			return nil
		}

		res, err := reserveStagingWithSettleRetry(context.Background(), tmpfsDir, memPath, 20*gib, logr.Discard())
		if err != nil {
			t.Fatalf("expected retry to succeed after MemAvailable recovered, got %v", err)
		}
		res.Release()
		if got := calls.Load(); got != 3 {
			t.Fatalf("expected 3 statfs/reserve calls (1 initial + 2 retries), got %d", got)
		}
	})

	t.Run("typed error reports exact shortfall and huge shortfall skips retry", func(t *testing.T) {
		origStatfs := statfsStagingFn
		origBackoffs := stagingSettleRetryBackoffs
		t.Cleanup(func() {
			statfsStagingFn = origStatfs
			stagingSettleRetryBackoffs = origBackoffs
		})
		stagingSettleRetryBackoffs = []time.Duration{5 * time.Second, 5 * time.Second}

		tmpfsDir := filepath.Join(t.TempDir(), "tmpfs")
		if err := os.MkdirAll(tmpfsDir, 0o755); err != nil {
			t.Fatal(err)
		}
		memPath := filepath.Join(t.TempDir(), "meminfo")
		// MemTotal=128 GiB -> ramReserve=4 GiB. Request=30 GiB -> Needed=34 GiB.
		// Available=20 GiB -> Shortfall=14 GiB (> max(4 GiB, 2% of 100 GiB)=4 GiB).
		writeMeminfo(memPath, 128*gib, 20*gib)

		var calls atomic.Int32
		statfsStagingFn = func(path string, buf *unix.Statfs_t) error {
			calls.Add(1)
			*buf = unix.Statfs_t{
				Type:   unix.TMPFS_MAGIC,
				Bsize:  blockSize,
				Blocks: uint64((100 * gib) / blockSize),
				Bavail: uint64((80 * gib) / blockSize),
			}
			return nil
		}

		start := time.Now()
		_, err := reserveStagingWithSettleRetry(context.Background(), tmpfsDir, memPath, 30*gib, logr.Discard())
		elapsed := time.Since(start)
		if err == nil {
			t.Fatal("expected StagingHeadroomError")
		}
		var hrErr *StagingHeadroomError
		if !errors.As(err, &hrErr) {
			t.Fatalf("expected *StagingHeadroomError, got %T: %v", err, err)
		}
		if hrErr.Needed != 34*gib || hrErr.Available != 20*gib || hrErr.Shortfall != 14*gib || !hrErr.IsTmpfs {
			t.Fatalf("unexpected StagingHeadroomError fields: %+v", hrErr)
		}
		if calls.Load() != 1 {
			t.Fatalf("expected huge shortfall to skip retry (1 call), got %d", calls.Load())
		}
		if elapsed >= time.Second {
			t.Fatalf("expected immediate return on huge shortfall, took %s", elapsed)
		}
	})

	t.Run("2 percent threshold applies on large tmpfs volume", func(t *testing.T) {
		origStatfs := statfsStagingFn
		origBackoffs := stagingSettleRetryBackoffs
		t.Cleanup(func() {
			statfsStagingFn = origStatfs
			stagingSettleRetryBackoffs = origBackoffs
		})
		stagingSettleRetryBackoffs = []time.Duration{time.Millisecond}

		tmpfsDir := filepath.Join(t.TempDir(), "tmpfs")
		if err := os.MkdirAll(tmpfsDir, 0o755); err != nil {
			t.Fatal(err)
		}
		memPath := filepath.Join(t.TempDir(), "meminfo")
		writeMeminfo(memPath, 1024*gib, 900*gib)
		// VolumeTotal=500 GiB -> 2% threshold=10 GiB. Shortfall=8 GiB should retry.
		var calls atomic.Int32
		statfsStagingFn = func(path string, buf *unix.Statfs_t) error {
			n := calls.Add(1)
			avail := 100 * gib
			if n >= 2 {
				avail = 120 * gib
			}
			*buf = unix.Statfs_t{
				Type:   unix.TMPFS_MAGIC,
				Bsize:  blockSize,
				Blocks: uint64((500 * gib) / blockSize),
				Bavail: uint64(avail / blockSize),
			}
			return nil
		}

		res, err := reserveStagingWithSettleRetry(context.Background(), tmpfsDir, memPath, 108*gib, logr.Discard())
		if err != nil {
			t.Fatalf("expected 8 GiB shortfall on 500 GiB tmpfs to succeed on retry, got %v", err)
		}
		res.Release()
		if calls.Load() != 2 {
			t.Fatalf("expected 2 calls, got %d", calls.Load())
		}
	})

	t.Run("context cancel aborts retry without spilling to ephemeral disk", func(t *testing.T) {
		t.Setenv("GCE_ACCESS_TOKEN", "fake-unit-test-token")
		origStatfs := statfsStagingFn
		origBackoffs := stagingSettleRetryBackoffs
		origBind := bindMountDirFn
		t.Cleanup(func() {
			statfsStagingFn = origStatfs
			stagingSettleRetryBackoffs = origBackoffs
			bindMountDirFn = origBind
		})
		stagingSettleRetryBackoffs = []time.Duration{10 * time.Second}

		var bindCalled atomic.Bool
		bindMountDirFn = func(src, dst string) error {
			bindCalled.Store(true)
			return nil
		}

		tmpfsDir := filepath.Join(t.TempDir(), "tmpfs")
		ephemDir := filepath.Join(t.TempDir(), "ephem")
		if err := os.MkdirAll(tmpfsDir, 0o755); err != nil {
			t.Fatal(err)
		}
		if err := os.MkdirAll(ephemDir, 0o700); err != nil {
			t.Fatal(err)
		}
		statfsStagingFn = func(path string, buf *unix.Statfs_t) error {
			if filepath.Clean(path) == filepath.Clean(tmpfsDir) {
				*buf = unix.Statfs_t{
					Type:   unix.TMPFS_MAGIC,
					Bsize:  blockSize,
					Blocks: uint64((100 * gib) / blockSize),
					Bavail: 1, // tiny shortfall (< 4 GiB)
				}
				return nil
			}
			*buf = unix.Statfs_t{
				Type:   0xef53,
				Bsize:  blockSize,
				Blocks: uint64((100 * gib) / blockSize),
				Bavail: uint64((90 * gib) / blockSize),
			}
			return nil
		}

		f := newFaultInjectingGCSServer(t)
		c := NewClient("test-bkt", "hibernaut")
		c.RequireSignedManifests = false
		c.BaseURL = f.srv.URL
		c.ChunkSize = 256 * 1024
		c.EphemeralStagingBasePath = ephemDir

		seedRoot := t.TempDir()
		snapID := "01bb-snap-settle-cancel"
		seedDir, _ := nsmount.ResolveArtifactPath(seedRoot, snapID, "trainer")
		if err := os.MkdirAll(filepath.Join(seedDir, "checkpoint"), 0o755); err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(filepath.Join(seedDir, "manifest.yaml"), []byte("artifact:\n  contentUID: "+snapID+"\n  containerName: trainer\n"), 0o644); err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(filepath.Join(seedDir, "pstree.img"), []byte("pstree"), 0o644); err != nil {
			t.Fatal(err)
		}
		payload := make([]byte, 512*1024)
		for i := range payload {
			payload[i] = byte(i*13 + 3)
		}
		if err := os.WriteFile(filepath.Join(seedDir, "checkpoint", "pages-1.img"), payload, 0o644); err != nil {
			t.Fatal(err)
		}
		upSess, err := c.StartPipelinedUpload(context.Background(), seedRoot, snapID, "trainer", logr.Discard())
		if err != nil {
			t.Fatal(err)
		}
		if _, err := upSess.Finish(context.Background()); err != nil {
			t.Fatal(err)
		}

		dlCtx, cancel := context.WithTimeout(context.Background(), 50*time.Millisecond)
		defer cancel()
		_, dlErr := c.DownloadSnapshot(dlCtx, tmpfsDir, snapID, "trainer", logr.Discard())
		if !errors.Is(dlErr, context.DeadlineExceeded) {
			t.Fatalf("expected context.DeadlineExceeded on canceled retry, got %v", dlErr)
		}
		if bindCalled.Load() {
			t.Fatal("expected ephemeral spillover bind-mount NOT to be invoked after ctx cancel")
		}
	})
}

func TestSnapshotURINamespaceIsolation(t *testing.T) {
	plain := NewClient("bkt", "hibernaut")
	plain.NamespaceIsolation = false
	plain.Namespace = "ml-team"
	if got := plain.SnapshotURI("gs", "snap-1"); got != "gs://bkt/hibernaut/snap-1" {
		t.Fatalf("non-isolated URI = %q, want gs://bkt/hibernaut/snap-1", got)
	}

	iso := NewClient("bkt", "hibernaut")
	iso.NamespaceIsolation = true
	iso.Namespace = "ml-team"
	if got := iso.SnapshotURI("gs", "snap-1"); got != "gs://bkt/hibernaut/ns/ml-team/snap-1" {
		t.Fatalf("isolated URI = %q, want gs://bkt/hibernaut/ns/ml-team/snap-1", got)
	}

	isoNoPrefix := NewClient("bkt", "")
	isoNoPrefix.NamespaceIsolation = true
	isoNoPrefix.Namespace = "ml-team"
	if got := isoNoPrefix.SnapshotURI("s3", "snap-2"); got != "s3://bkt/ns/ml-team/snap-2" {
		t.Fatalf("isolated no-prefix URI = %q, want s3://bkt/ns/ml-team/snap-2", got)
	}
}
