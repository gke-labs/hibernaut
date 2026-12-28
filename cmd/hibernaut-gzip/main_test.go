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

package main

import (
	"bytes"
	stdgzip "compress/gzip"
	"context"
	"crypto/sha256"
	"errors"
	"fmt"
	"io"
	"math/rand/v2"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"syscall"
	"testing"
	"time"

	"github.com/klauspost/compress/gzip"
	"golang.org/x/sys/unix"

	snapshotruntime "github.com/ai-dynamo/snapshot/agent/pkg/runtime"
)

func TestParseCLIArgsAndResolveWorkers(t *testing.T) {
	cases := []struct {
		args []string
		want cliOptions
	}{
		{nil, cliOptions{level: gzip.BestSpeed}},
		{[]string{"-c", "-n", "-f", "-q", "-"}, cliOptions{level: gzip.BestSpeed}},
		{[]string{"-d"}, cliOptions{decompress: true, level: gzip.BestSpeed}},
		{[]string{"-dc"}, cliOptions{decompress: true, level: gzip.BestSpeed}},
		{[]string{"--decompress", "--stdout"}, cliOptions{decompress: true, level: gzip.BestSpeed}},
		{[]string{"-df"}, cliOptions{delegate: true}},
		{[]string{"-fd"}, cliOptions{delegate: true}},
		{[]string{"-d", "-f"}, cliOptions{delegate: true}},
		{[]string{"-f", "-d"}, cliOptions{delegate: true}},
		{[]string{"--decompress", "--force"}, cliOptions{delegate: true}},
		{[]string{"--force", "--uncompress"}, cliOptions{delegate: true}},
		{[]string{"-6n"}, cliOptions{level: 6}},
		{[]string{"--best"}, cliOptions{level: gzip.BestCompression}},
		{[]string{"--fast"}, cliOptions{level: gzip.BestSpeed}},
		{[]string{"--version"}, cliOptions{showVersion: true, level: gzip.BestSpeed}},
		{[]string{"-V"}, cliOptions{showVersion: true, level: gzip.BestSpeed}},
		{[]string{"file.tar"}, cliOptions{delegate: true}},
		{[]string{"-", "-"}, cliOptions{delegate: true}},
		{[]string{"-t"}, cliOptions{delegate: true}},
		{[]string{"--rsyncable"}, cliOptions{delegate: true}},
		{[]string{"--"}, cliOptions{delegate: true}},
	}
	for _, tc := range cases {
		got := parseCLIArgs(tc.args)
		if got != tc.want {
			t.Errorf("parseCLIArgs(%v) = %+v, want %+v", tc.args, got, tc.want)
		}
	}

	if got := resolveWorkers("", 0); got != 1 {
		t.Errorf("resolveWorkers empty/0 = %d, want 1", got)
	}
	if got := resolveWorkers("", 4); got != 4 {
		t.Errorf("resolveWorkers empty/4 = %d, want 4", got)
	}
	if got := resolveWorkers("", 64); got != defaultMaxWorkers {
		t.Errorf("resolveWorkers empty/64 = %d, want %d", got, defaultMaxWorkers)
	}
	if got := resolveWorkers("12", 4); got != 12 {
		t.Errorf("resolveWorkers 12/4 = %d, want 12", got)
	}
	if got := resolveWorkers("999", 4); got != maxAllowedWorkers {
		t.Errorf("resolveWorkers 999/4 = %d, want %d", got, maxAllowedWorkers)
	}
	if got := resolveWorkers("invalid", 6); got != 6 {
		t.Errorf("resolveWorkers invalid/6 = %d, want 6", got)
	}
}

func makeDeterministicPayload(size int, seed uint64) []byte {
	if size == 0 {
		return nil
	}
	rng := rand.New(rand.NewPCG(seed, seed^0x9e3779b97f4a7c15))
	out := make([]byte, size)
	// Alternate compressible, zero, and pseudo-random 4 KiB slices so every
	// block boundary exercises mixed deflate modes and strict ordering.
	const stripe = 4096
	for off := 0; off < size; off += stripe {
		end := min(off+stripe, size)
		switch (off / stripe) % 3 {
		case 0:
			// leave zero
		case 1:
			tag := fmt.Sprintf("block-%08d-repeatable-record|", off/stripe)
			for i := off; i < end; i++ {
				out[i] = tag[(i-off)%len(tag)]
			}
		case 2:
			for i := off; i < end; i++ {
				out[i] = byte(rng.Uint64())
			}
		}
	}
	return out
}

func countGzipMembers(t *testing.T, compressed []byte) int {
	t.Helper()
	br := bytes.NewReader(compressed)
	gr, err := stdgzip.NewReader(br)
	if err != nil {
		t.Fatalf("stdgzip.NewReader: %v", err)
	}
	defer func() { _ = gr.Close() }()
	members := 0
	for {
		gr.Multistream(false)
		if _, err := io.Copy(io.Discard, gr); err != nil {
			t.Fatalf("read member %d: %v", members, err)
		}
		members++
		err = gr.Reset(br)
		if errors.Is(err, io.EOF) {
			return members
		}
		if err != nil {
			t.Fatalf("reset after member %d: %v", members, err)
		}
	}
}

func TestCompressStreamRoundTripAndBoundaries(t *testing.T) {
	const block = 128 * 1024
	sizes := []int{
		0,
		1,
		10 * 1024,
		smallReadBytes - 1,
		smallReadBytes,
		smallReadBytes + 1,
		block - 1,
		block,
		block + 1,
		block*7 + 31337,
	}
	for _, workers := range []int{1, 2, 4, 8} {
		for _, sz := range sizes {
			src := makeDeterministicPayload(sz, uint64(sz+workers*17))
			var compressed bytes.Buffer
			err := compressStream(bytes.NewReader(src), &compressed, compressConfig{
				blockSize: block,
				workers:   workers,
				level:     gzip.BestSpeed,
			})
			if err != nil {
				t.Fatalf("workers=%d size=%d compress: %v", workers, sz, err)
			}

			// Verify standard library compress/gzip (used by nsrestore) decodes cleanly.
			gr, err := stdgzip.NewReader(bytes.NewReader(compressed.Bytes()))
			if err != nil {
				t.Fatalf("workers=%d size=%d stdgzip open: %v", workers, sz, err)
			}
			got, err := io.ReadAll(gr)
			if err != nil {
				t.Fatalf("workers=%d size=%d stdgzip read: %v", workers, sz, err)
			}
			if err := gr.Close(); err != nil {
				t.Fatalf("workers=%d size=%d stdgzip close: %v", workers, sz, err)
			}
			if !bytes.Equal(got, src) {
				t.Fatalf("workers=%d size=%d stdgzip mismatch (got %d bytes)", workers, sz, len(got))
			}

			// Verify our own decompressStream matches identically.
			var dec bytes.Buffer
			if err := decompressStream(bytes.NewReader(compressed.Bytes()), &dec); err != nil {
				t.Fatalf("workers=%d size=%d decompressStream: %v", workers, sz, err)
			}
			if !bytes.Equal(dec.Bytes(), src) {
				t.Fatalf("workers=%d size=%d decompressStream mismatch", workers, sz)
			}

			members := countGzipMembers(t, compressed.Bytes())
			if sz < block || workers == 1 {
				if members != 1 {
					t.Fatalf("workers=%d size=%d expected 1 gzip member, got %d", workers, sz, members)
				}
			} else {
				wantMembers := (sz + block - 1) / block
				if members != wantMembers {
					t.Fatalf("workers=%d size=%d expected %d gzip members, got %d", workers, sz, wantMembers, members)
				}
			}
		}
	}
}

type failingReader struct {
	remaining int
	err       error
}

func (r *failingReader) Read(p []byte) (int, error) {
	if r.remaining <= 0 {
		return 0, r.err
	}
	n := min(len(p), r.remaining)
	for i := range n {
		p[i] = byte(i)
	}
	r.remaining -= n
	return n, nil
}

type failingWriter struct {
	limit   int
	written int
	err     error
}

func (w *failingWriter) Write(p []byte) (int, error) {
	if w.written+len(p) > w.limit {
		return 0, w.err
	}
	w.written += len(p)
	return len(p), nil
}

func TestCompressStreamErrorPropagation(t *testing.T) {
	boomRead := errors.New("boom read")
	var out bytes.Buffer
	err := compressStream(&failingReader{remaining: 500 * 1024, err: boomRead}, &out, compressConfig{
		blockSize: 128 * 1024,
		workers:   4,
		level:     gzip.BestSpeed,
	})
	if !errors.Is(err, boomRead) {
		t.Fatalf("expected %v, got %v", boomRead, err)
	}

	boomWrite := errors.New("boom write")
	src := makeDeterministicPayload(2*1024*1024, 42)
	err = compressStream(bytes.NewReader(src), &failingWriter{limit: 100, err: boomWrite}, compressConfig{
		blockSize: 128 * 1024,
		workers:   4,
		level:     gzip.BestSpeed,
	})
	if !errors.Is(err, boomWrite) {
		t.Fatalf("expected %v, got %v", boomWrite, err)
	}

	if err := compressStream(bytes.NewReader(nil), &out, compressConfig{blockSize: 1024, workers: 2, level: 99}); err == nil {
		t.Fatal("expected error for invalid compression level")
	}

	// Explicit io.ErrUnexpectedEOF is preserved in probe, first-block, and parallel paths,
	// and a partial errored block is never enqueued as an extra gzip member.
	for _, rem := range []int{100, smallReadBytes + 100, 128*1024 + 50} {
		var buf bytes.Buffer
		uErr := compressStream(&failingReader{remaining: rem, err: io.ErrUnexpectedEOF}, &buf, compressConfig{
			blockSize: 128 * 1024,
			workers:   2,
			level:     gzip.BestSpeed,
		})
		if !errors.Is(uErr, io.ErrUnexpectedEOF) {
			t.Fatalf("rem=%d: expected io.ErrUnexpectedEOF, got %v", rem, uErr)
		}
		if rem > 128*1024 && buf.Len() > 0 {
			if m := countGzipMembers(t, buf.Bytes()); m > 1 {
				t.Fatalf("rem=%d: expected partial errored 2nd block not enqueued, got %d members", rem, m)
			}
		}
	}

	// Error returned alongside a full (n == len(buf), err) read is preserved.
	fullErr := errors.New("full-read boom")
	var fullOut bytes.Buffer
	if fErr := compressStream(&fullWithErrReader{err: fullErr}, &fullOut, compressConfig{
		blockSize: 1024,
		workers:   2,
		level:     gzip.BestSpeed,
	}); !errors.Is(fErr, fullErr) {
		t.Fatalf("expected full-read error %v, got %v", fullErr, fErr)
	}

	// Serial read error must not emit a finalized valid gzip stream.
	var serialOut bytes.Buffer
	if sErr := compressSerial(make([]byte, 1024), &failingReader{remaining: 512 * 1024, err: boomRead}, &serialOut, gzip.BestSpeed, make([]byte, 32*1024)); !errors.Is(sErr, boomRead) {
		t.Fatalf("expected serial read error %v, got %v", boomRead, sErr)
	}
	if serialOut.Len() > 0 {
		if gr, gErr := stdgzip.NewReader(bytes.NewReader(serialOut.Bytes())); gErr == nil {
			if _, rErr := io.ReadAll(gr); rErr == nil {
				t.Fatal("expected serial output after read error to lack a valid gzip trailer")
			}
		}
	}

	// Library onWriteErr unblocks an idle io.PipeReader and preserves the original ENOSPC.
	pr, pw := io.Pipe()
	defer func() { _ = pw.Close() }()
	errCh := make(chan error, 1)
	go func() {
		errCh <- compressStream(pr, &failingWriter{limit: 0, err: syscall.ENOSPC}, compressConfig{
			blockSize: 64 * 1024,
			workers:   2,
			level:     gzip.BestSpeed,
			onWriteErr: func(error) {
				_ = pr.CloseWithError(io.ErrClosedPipe)
			},
		})
	}()
	if _, wErr := pw.Write(make([]byte, 64*1024)); wErr != nil {
		t.Fatalf("write first block to pipe: %v", wErr)
	}
	select {
	case gotErr := <-errCh:
		if !errors.Is(gotErr, syscall.ENOSPC) {
			t.Fatalf("expected original ENOSPC, got %v", gotErr)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("compressStream hung on idle pipe after write error")
	}
}

type fullWithErrReader struct {
	err error
}

func (r *fullWithErrReader) Read(p []byte) (int, error) {
	return len(p), r.err
}

func TestFindSystemGzipAndRunDelegation(t *testing.T) {
	dir := t.TempDir()
	selfBin := filepath.Join(dir, "self-gzip")
	sysBin := filepath.Join(dir, "sys-gzip")
	nonExec := filepath.Join(dir, "nonexec-gzip")
	if err := os.WriteFile(selfBin, []byte("x"), 0o755); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(nonExec, []byte("x"), 0o644); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(sysBin, []byte("y"), 0o755); err != nil {
		t.Fatal(err)
	}
	got, err := findSystemGzip([]string{selfBin, nonExec, filepath.Join(dir, "missing"), sysBin}, selfBin)
	if err != nil || got != sysBin {
		t.Fatalf("findSystemGzip = (%q, %v), want (%q, nil)", got, err, sysBin)
	}
	if _, err := findSystemGzip([]string{selfBin}, selfBin); err == nil {
		t.Fatal("expected error when only self binary is present")
	}
	// Missing selfPath falls back to /proc/self/exe and still skips the running binary.
	exePath, err := os.Executable()
	if err != nil {
		t.Fatal(err)
	}
	if _, err := findSystemGzip([]string{exePath}, filepath.Join(dir, "missing-self")); err == nil {
		t.Fatal("expected /proc/self/exe fallback to skip running executable")
	}
	if got, err := findSystemGzip([]string{exePath, sysBin}, ""); err != nil || got != sysBin {
		t.Fatalf("expected /proc/self/exe fallback to pick sysBin, got (%q, %v)", got, err)
	}
	// Replaced executable path: both the running procSelfExe inode and the new selfPath inode are skipped.
	replacedSelf := filepath.Join(dir, "replaced-self-gzip")
	if err := os.WriteFile(replacedSelf, []byte("z"), 0o755); err != nil {
		t.Fatal(err)
	}
	if _, err := findSystemGzipWithFallback([]string{selfBin, replacedSelf}, replacedSelf, selfBin); err == nil {
		t.Fatal("expected both replaced selfPath and procSelfExe inodes to be skipped")
	}
	if got, err := findSystemGzipWithFallback([]string{selfBin, replacedSelf, sysBin}, replacedSelf, selfBin); err != nil || got != sysBin {
		t.Fatalf("expected sysBin after skipping replaced selfPath and procSelfExe, got (%q, %v)", got, err)
	}
	// Unverifiable self identity fails closed even when a candidate exists.
	if _, err := findSystemGzipWithFallback([]string{sysBin}, filepath.Join(dir, "missing-self"), filepath.Join(dir, "missing-proc")); err == nil {
		t.Fatal("expected fail-closed error when self identity cannot be verified")
	}
	// Delegated env strips all preexisting HIBERNAUT_GZIP_DELEGATED= entries before appending =1.
	dedupEnv := buildDelegatedEnv([]string{
		"PATH=/usr/bin",
		delegatedEnvVar + "=0",
		delegatedEnvVar + "_OTHER=keep",
		delegatedEnvVar + "=",
		delegatedEnvVar + "=1",
	})
	wantEnv := []string{"PATH=/usr/bin", delegatedEnvVar + "_OTHER=keep", delegatedEnvVar + "=1"}
	if strings.Join(dedupEnv, "\x00") != strings.Join(wantEnv, "\x00") {
		t.Fatalf("buildDelegatedEnv = %v, want %v", dedupEnv, wantEnv)
	}
	// One-hop env guard refuses recursive delegation.
	t.Setenv(delegatedEnvVar, "1")
	if err := execSystemGzip([]string{"-t"}); err == nil || !strings.Contains(err.Error(), "recursive") {
		t.Fatalf("expected recursive delegation refusal, got %v", err)
	}

	var delegated []string
	if err := run([]string{"-t", "foo.gz"}, bytes.NewReader(nil), io.Discard, "", func(a []string) error {
		delegated = append([]string(nil), a...)
		return nil
	}); err != nil {
		t.Fatalf("run delegate: %v", err)
	}
	if strings.Join(delegated, " ") != "-t foo.gz" {
		t.Fatalf("unexpected delegated args: %v", delegated)
	}

	var ver bytes.Buffer
	if err := run([]string{"--version"}, bytes.NewReader(nil), &ver, "", nil); err != nil {
		t.Fatalf("run --version: %v", err)
	}
	if !strings.HasPrefix(ver.String(), "hibernaut-gzip ") {
		t.Fatalf("unexpected version output: %q", ver.String())
	}
}

func TestGNUTarCRIUTmpfsRoundTripWithExtractHelper(t *testing.T) {
	tarPath, err := exec.LookPath("tar")
	if err != nil {
		t.Skip("GNU tar not found on PATH")
	}
	dir := t.TempDir()
	binDir := filepath.Join(dir, "bin")
	srcDir := filepath.Join(dir, "src")
	dstDir := filepath.Join(dir, "dst")
	for _, d := range []string{binDir, srcDir, dstDir} {
		if err := os.MkdirAll(d, 0o755); err != nil {
			t.Fatal(err)
		}
	}

	gzipBin := filepath.Join(binDir, "gzip")
	buildCmd := exec.Command("go", "build", "-o", gzipBin, ".")
	if out, bErr := buildCmd.CombinedOutput(); bErr != nil {
		t.Fatalf("build hibernaut-gzip: %v\n%s", bErr, out)
	}

	// Create a >3 MiB dense file (spans multiple 1 MiB gzip members), a sparse
	// file, a symlink, and a setuid file (must be stripped by ExtractCRIUTmpfsArchiveAtFD).
	dense := makeDeterministicPayload(3*1024*1024+50000, 12345)
	if err := os.WriteFile(filepath.Join(srcDir, "dense.bin"), dense, 0o640); err != nil {
		t.Fatal(err)
	}
	sf, err := os.Create(filepath.Join(srcDir, "sparse.bin"))
	if err != nil {
		t.Fatal(err)
	}
	if err := sf.Truncate(4 * 1024 * 1024); err != nil {
		t.Fatal(err)
	}
	if _, err := sf.WriteAt([]byte("HEAD"), 0); err != nil {
		t.Fatal(err)
	}
	if _, err := sf.WriteAt([]byte("TAIL"), 4*1024*1024-4); err != nil {
		t.Fatal(err)
	}
	if err := sf.Close(); err != nil {
		t.Fatal(err)
	}
	if err := os.Symlink("dense.bin", filepath.Join(srcDir, "link.bin")); err != nil {
		t.Fatal(err)
	}
	suidPath := filepath.Join(srcDir, "suid.sh")
	if err := os.WriteFile(suidPath, []byte("#!/bin/sh\n"), 0o755); err != nil {
		t.Fatal(err)
	}
	if err := os.Chmod(suidPath, 0o755|os.ModeSetuid); err != nil {
		t.Fatal(err)
	}

	srcFD, err := os.Open(srcDir)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = srcFD.Close() }()

	var archive bytes.Buffer
	var stderr bytes.Buffer
	// Exact argv used by CRIU criu/filesystems.c:tmpfs_dump.
	cmd := exec.Command(
		tarPath,
		"--create", "--gzip", "--no-unquote", "--no-wildcards",
		"--one-file-system", "--check-links", "--preserve-permissions",
		"--sparse", "--numeric-owner", "--directory", "/proc/self/fd/0", ".",
	)
	cmd.Stdin = srcFD
	cmd.Stdout = &archive
	cmd.Stderr = &stderr
	env := make([]string, 0, len(os.Environ())+2)
	for _, kv := range os.Environ() {
		if strings.HasPrefix(kv, "PATH=") || strings.HasPrefix(kv, workersEnvVar+"=") {
			continue
		}
		env = append(env, kv)
	}
	env = append(env, "PATH="+binDir+string(os.PathListSeparator)+os.Getenv("PATH"), workersEnvVar+"=4")
	cmd.Env = env
	if err := cmd.Run(); err != nil {
		t.Fatalf("tar --create --gzip failed: %v (stderr=%s)", err, stderr.String())
	}

	// Confirm GNU tar actually invoked our parallel gzip (multiple RFC 1952 members).
	if members := countGzipMembers(t, archive.Bytes()); members < 3 {
		t.Fatalf("expected >= 3 concatenated gzip members from hibernaut-gzip, got %d", members)
	}

	dstFD, err := unix.Open(dstDir, unix.O_RDONLY|unix.O_DIRECTORY|unix.O_NOFOLLOW|unix.O_CLOEXEC, 0)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = unix.Close(dstFD) }()
	if err := snapshotruntime.ExtractCRIUTmpfsArchiveAtFD(dstFD, bytes.NewReader(archive.Bytes())); err != nil {
		t.Fatalf("ExtractCRIUTmpfsArchiveAtFD: %v", err)
	}

	gotDense, err := os.ReadFile(filepath.Join(dstDir, "dense.bin"))
	if err != nil {
		t.Fatal(err)
	}
	if sha256.Sum256(gotDense) != sha256.Sum256(dense) {
		t.Fatal("extracted dense.bin SHA-256 mismatch")
	}
	gotSparse, err := os.ReadFile(filepath.Join(dstDir, "sparse.bin"))
	if err != nil {
		t.Fatal(err)
	}
	if len(gotSparse) != 4*1024*1024 || string(gotSparse[:4]) != "HEAD" || string(gotSparse[len(gotSparse)-4:]) != "TAIL" {
		t.Fatalf("extracted sparse.bin mismatch (len=%d)", len(gotSparse))
	}
	target, err := os.Readlink(filepath.Join(dstDir, "link.bin"))
	if err != nil || target != "dense.bin" {
		t.Fatalf("extracted link.bin = (%q, %v), want dense.bin", target, err)
	}
	suidInfo, err := os.Lstat(filepath.Join(dstDir, "suid.sh"))
	if err != nil {
		t.Fatal(err)
	}
	if suidInfo.Mode()&os.ModeSetuid != 0 {
		t.Fatalf("expected setuid stripped on extracted suid.sh, mode=%v", suidInfo.Mode())
	}

	// Also verify GNU tar -xzf with the system gzip decodes the same archive.
	sysDst := filepath.Join(dir, "sys-dst")
	if err := os.MkdirAll(sysDst, 0o755); err != nil {
		t.Fatal(err)
	}
	untar := exec.Command(tarPath, "--extract", "--gzip", "--directory", sysDst)
	untar.Stdin = bytes.NewReader(archive.Bytes())
	if out, uErr := untar.CombinedOutput(); uErr != nil {
		t.Fatalf("system tar -xzf failed: %v\n%s", uErr, out)
	}
	sysDense, err := os.ReadFile(filepath.Join(sysDst, "dense.bin"))
	if err != nil || sha256.Sum256(sysDense) != sha256.Sum256(dense) {
		t.Fatalf("system tar -xzf dense.bin mismatch (err=%v)", err)
	}

	// CLI must fail fast with ENOSPC (not hang) when stdout is /dev/full and
	// stdin is a real idle, still-open pipe after delivering one full block.
	t.Run("dev_full_idle_pipe_enospc", func(t *testing.T) {
		devFull, fErr := os.OpenFile("/dev/full", os.O_WRONLY, 0)
		if fErr != nil {
			t.Skipf("cannot open /dev/full: %v", fErr)
		}
		defer func() { _ = devFull.Close() }()
		inR, inW, pErr := os.Pipe()
		if pErr != nil {
			t.Fatal(pErr)
		}
		defer func() { _ = inW.Close() }()
		ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		var fullStderr bytes.Buffer
		fullCmd := exec.CommandContext(ctx, gzipBin)
		fullCmd.Stdin = inR
		fullCmd.Stdout = devFull
		fullCmd.Stderr = &fullStderr
		fullCmd.Env = append(os.Environ(), workersEnvVar+"=2")
		if sErr := fullCmd.Start(); sErr != nil {
			_ = inR.Close()
			t.Fatal(sErr)
		}
		_ = inR.Close()
		if _, wErr := inW.Write(make([]byte, defaultBlockSize)); wErr != nil {
			t.Fatalf("write 1 MiB to idle pipe: %v", wErr)
		}
		// Keep inW intentionally open and idle while waiting for exit.
		waitErr := fullCmd.Wait()
		if ctx.Err() != nil {
			t.Fatalf("hibernaut-gzip hung on idle stdin pipe writing to /dev/full (stderr=%q)", fullStderr.String())
		}
		if waitErr == nil || !strings.Contains(strings.ToLower(fullStderr.String()), "no space left on device") {
			t.Fatalf("expected ENOSPC failure on /dev/full, got err=%v stderr=%q", waitErr, fullStderr.String())
		}
	})

	// CLI must also exit promptly on a closed stdout pipe (EPIPE/SIGPIPE) with idle stdin.
	{
		inR, inW, pErr := os.Pipe()
		if pErr != nil {
			t.Fatal(pErr)
		}
		defer func() { _ = inW.Close() }()
		outR, outW, pErr := os.Pipe()
		if pErr != nil {
			t.Fatal(pErr)
		}
		_ = outR.Close()
		ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		pipeCmd := exec.CommandContext(ctx, gzipBin)
		pipeCmd.Stdin = inR
		pipeCmd.Stdout = outW
		pipeCmd.Env = append(os.Environ(), workersEnvVar+"=2")
		if sErr := pipeCmd.Start(); sErr != nil {
			_ = inR.Close()
			_ = outW.Close()
			t.Fatal(sErr)
		}
		_ = inR.Close()
		_ = outW.Close()
		if _, wErr := inW.Write(make([]byte, defaultBlockSize)); wErr != nil {
			t.Fatalf("write 1 MiB to idle pipe (EPIPE): %v", wErr)
		}
		waitErr := pipeCmd.Wait()
		if ctx.Err() != nil || waitErr == nil {
			t.Fatalf("expected prompt non-zero exit on closed stdout pipe, got ctxErr=%v err=%v", ctx.Err(), waitErr)
		}
	}
}
