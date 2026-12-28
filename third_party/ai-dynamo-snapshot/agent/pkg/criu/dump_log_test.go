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

package criu

import (
	"os"
	"path/filepath"
	"strings"
	"testing"
)

func TestReadOrphanEpollSkipLinesStreaming(t *testing.T) {
	dir := t.TempDir()

	// Missing and empty files return zero summary.
	if got := readOrphanEpollSkipLines(filepath.Join(dir, "missing.log"), 5); got.total != 0 || len(got.sample) != 0 {
		t.Fatalf("missing file: got %+v", got)
	}
	empty := filepath.Join(dir, "empty.log")
	if err := os.WriteFile(empty, nil, 0o600); err != nil {
		t.Fatal(err)
	}
	if got := readOrphanEpollSkipLines(empty, 5); got.total != 0 || len(got.sample) != 0 {
		t.Fatalf("empty file: got %+v", got)
	}

	// Build a log with a normal match, a >128 KiB line whose needle straddles the
	// 64 KiB ReadSlice buffer boundary, a non-matching >128 KiB line, and a
	// trailing match without a final newline.
	p := filepath.Join(dir, "dump.log")
	f, err := os.Create(p)
	if err != nil {
		t.Fatal(err)
	}
	line1 := "  (00.1) epoll: skipping orphaned target fd=48  \n"
	if _, err := f.WriteString(line1); err != nil {
		t.Fatal(err)
	}
	// Position the needle across the 64 KiB chunk boundary after line1.
	padLen := orphanEpollReadBufSize - len(line1) - 10
	if _, err := f.WriteString(strings.Repeat("x", padLen) + orphanEpollSkipNeedle + strings.Repeat("y", 100*1024) + "\n"); err != nil {
		t.Fatal(err)
	}
	if _, err := f.WriteString(strings.Repeat("z", 140*1024) + "\n"); err != nil {
		t.Fatal(err)
	}
	if _, err := f.WriteString("epoll: skipping orphaned target fd=99"); err != nil {
		t.Fatal(err)
	}
	if err := f.Close(); err != nil {
		t.Fatal(err)
	}

	got := readOrphanEpollSkipLines(p, 2)
	if got.total != 3 {
		t.Fatalf("expected total=3, got %d (samples=%v)", got.total, got.sample)
	}
	if len(got.sample) != 2 {
		t.Fatalf("expected 2 samples, got %d", len(got.sample))
	}
	if got.sample[0] != "(00.1) epoll: skipping orphaned target fd=48" {
		t.Fatalf("unexpected sample[0]: %q", got.sample[0])
	}
	if !strings.HasSuffix(got.sample[1], "...<truncated>") || len(got.sample[1]) > orphanEpollSampleMaxBytes+len("...<truncated>") {
		t.Fatalf("expected truncated bounded sample[1], len=%d", len(got.sample[1]))
	}
}

func TestReadLogTailBoundedReadAt(t *testing.T) {
	dir := t.TempDir()

	if got := readLogTail(filepath.Join(dir, "missing.log")); !strings.HasPrefix(got, "failed to read dump log:") {
		t.Fatalf("expected error prefix for missing file, got %q", got)
	}

	empty := filepath.Join(dir, "empty.log")
	if err := os.WriteFile(empty, nil, 0o600); err != nil {
		t.Fatal(err)
	}
	if got := readLogTail(empty); got != "" {
		t.Fatalf("expected empty string, got %q", got)
	}

	exact := filepath.Join(dir, "exact.log")
	exactBody := strings.Repeat("a", dumpLogTailMaxSize)
	if err := os.WriteFile(exact, []byte(exactBody), 0o600); err != nil {
		t.Fatal(err)
	}
	if got := readLogTail(exact); got != exactBody {
		t.Fatalf("expected exact %d bytes without truncation prefix, got len=%d", dumpLogTailMaxSize, len(got))
	}

	// Sparse 64 MiB file: ReadAt reads only the final 16 KiB without allocating 64 MiB.
	large := filepath.Join(dir, "large.log")
	f, err := os.Create(large)
	if err != nil {
		t.Fatal(err)
	}
	const prefixSize = 64 << 20
	if err := f.Truncate(prefixSize); err != nil {
		t.Fatal(err)
	}
	tail := strings.Repeat("b", dumpLogTailMaxSize-4) + "END\n"
	if _, err := f.WriteAt([]byte(tail), prefixSize); err != nil {
		t.Fatal(err)
	}
	if err := f.Close(); err != nil {
		t.Fatal(err)
	}
	want := "...<truncated>...\n" + tail
	if got := readLogTail(large); got != want {
		t.Fatalf("unexpected tail: len=%d want=%d", len(got), len(want))
	}
}

func envLookup(env []string, key string) (string, bool) {
	prefix := key + "="
	var val string
	found := false
	for _, kv := range env {
		if strings.HasPrefix(kv, prefix) {
			val = strings.TrimPrefix(kv, prefix)
			found = true
		}
	}
	return val, found
}

func TestBuildDumpEnvFastGzipPathAndTrust(t *testing.T) {
	root := t.TempDir()
	binDir := filepath.Join(root, "criu-bin")
	if err := os.Mkdir(binDir, 0o755); err != nil {
		t.Fatal(err)
	}
	if err := os.Chmod(binDir, 0o755); err != nil {
		t.Fatal(err)
	}
	gzipPath := filepath.Join(binDir, "gzip")
	if err := os.WriteFile(gzipPath, []byte("#!/bin/sh\n"), 0o755); err != nil {
		t.Fatal(err)
	}
	if err := os.Chmod(gzipPath, 0o755); err != nil {
		t.Fatal(err)
	}

	// Trusted dir is prepended once and SkipOrphanEpoll is still stripped/set cleanly.
	base := []string{"PATH=/usr/bin:/bin", SkipOrphanEpollEnvVar + "=1", "FOO=bar"}
	got := buildDumpEnvWithFastGzipDir(base, false, binDir)
	if p, _ := envLookup(got, "PATH"); p != binDir+":/usr/bin:/bin" {
		t.Fatalf("unexpected PATH: %q", p)
	}
	if _, ok := envLookup(got, SkipOrphanEpollEnvVar); ok {
		t.Fatalf("expected %s stripped", SkipOrphanEpollEnvVar)
	}
	got2 := buildDumpEnvWithFastGzipDir(got, true, binDir)
	if p, _ := envLookup(got2, "PATH"); p != binDir+":/usr/bin:/bin" {
		t.Fatalf("expected idempotent PATH prepend, got %q", p)
	}
	if v, ok := envLookup(got2, SkipOrphanEpollEnvVar); !ok || v != "1" {
		t.Fatalf("expected %s=1, got (%q, %v)", SkipOrphanEpollEnvVar, v, ok)
	}

	// Missing PATH gets binDir + fallbackDumpPath.
	noPath := buildDumpEnvWithFastGzipDir([]string{"FOO=bar"}, false, binDir)
	if p, _ := envLookup(noPath, "PATH"); p != binDir+":"+fallbackDumpPath {
		t.Fatalf("unexpected fallback PATH: %q", p)
	}

	// Opt-out values leave PATH untouched.
	for _, off := range []string{"false", "0", "off", "NO"} {
		disabled := buildDumpEnvWithFastGzipDir([]string{"PATH=/usr/bin:/bin", FastTmpfsGzipEnvVar + "=" + off}, false, binDir)
		if p, _ := envLookup(disabled, "PATH"); p != "/usr/bin:/bin" {
			t.Fatalf("opt-out %q modified PATH: %q", off, p)
		}
	}

	// Missing dir, relative dir, group-writable binary, non-exec binary, and symlink are rejected.
	if p, _ := envLookup(buildDumpEnvWithFastGzipDir(base, false, filepath.Join(root, "absent")), "PATH"); p != "/usr/bin:/bin" {
		t.Fatalf("absent dir modified PATH: %q", p)
	}
	if isTrustedFastGzipDir("relative/bin") {
		t.Fatal("relative dir must not be trusted")
	}
	if isTrustedFastGzipDir(binDir+"/") || isTrustedFastGzipDir(binDir+"/.") {
		t.Fatal("unclean dir path must not be trusted")
	}
	colonDir := filepath.Join(root, "criu"+string(os.PathListSeparator)+"bin")
	if err := os.Mkdir(colonDir, 0o755); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(colonDir, "gzip"), []byte("#!/bin/sh\n"), 0o755); err != nil {
		t.Fatal(err)
	}
	if isTrustedFastGzipDir(colonDir) {
		t.Fatal("dir containing path list separator must not be trusted")
	}
	for _, bit := range []os.FileMode{os.ModeSetuid, os.ModeSetgid} {
		if err := os.Chmod(gzipPath, 0o755|bit); err != nil {
			t.Fatal(err)
		}
		if isTrustedFastGzipDir(binDir) {
			t.Fatalf("gzip with mode bit %v must not be trusted", bit)
		}
	}
	if err := os.Chmod(gzipPath, 0o755); err != nil {
		t.Fatal(err)
	}
	if err := os.Chmod(binDir, 0o755|os.ModeSetgid); err != nil {
		t.Fatal(err)
	}
	if isTrustedFastGzipDir(binDir) {
		t.Fatal("setgid dir must not be trusted")
	}
	if err := os.Chmod(binDir, 0o755); err != nil {
		t.Fatal(err)
	}
	if err := os.Chmod(gzipPath, 0o775); err != nil {
		t.Fatal(err)
	}
	if isTrustedFastGzipDir(binDir) {
		t.Fatal("group-writable gzip must not be trusted")
	}
	if err := os.Chmod(gzipPath, 0o644); err != nil {
		t.Fatal(err)
	}
	if isTrustedFastGzipDir(binDir) {
		t.Fatal("non-executable gzip must not be trusted")
	}
	if err := os.Remove(gzipPath); err != nil {
		t.Fatal(err)
	}
	realBin := filepath.Join(root, "real-gzip")
	if err := os.WriteFile(realBin, []byte("#!/bin/sh\n"), 0o755); err != nil {
		t.Fatal(err)
	}
	if err := os.Symlink(realBin, gzipPath); err != nil {
		t.Fatal(err)
	}
	if isTrustedFastGzipDir(binDir) {
		t.Fatal("symlink gzip must not be trusted")
	}
}
