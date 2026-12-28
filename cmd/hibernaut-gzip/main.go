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

// Command hibernaut-gzip is a fast, bounded-memory, RFC 1952-compatible gzip
// stream filter invoked by GNU tar during CRIU tmpfs dumps (such as /dev/shm).
//
// Inputs up to one block (1 MiB) are compressed inline as a single gzip member
// on the calling goroutine. Larger streams are split into fixed-size blocks and
// compressed concurrently into concatenated RFC 1952 gzip members, which every
// standard gzip reader (including GNU gzip and Go's compress/gzip with default
// multistream mode) decodes transparently. Unsupported flags or positional file
// arguments are delegated directly to the system gzip binary.
package main

import (
	"bufio"
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	"os"
	"runtime"
	"strconv"
	"strings"
	"sync"
	"syscall"

	"github.com/klauspost/compress/gzip"

	"github.com/gke-labs/hibernaut/pkg/buildinfo"
)

const (
	smallReadBytes    = 64 * 1024
	defaultBlockSize  = 1 * 1024 * 1024
	defaultMaxWorkers = 8
	maxAllowedWorkers = 32
	defaultLevel      = gzip.BestSpeed
	workersEnvVar     = "HIBERNAUT_TMPFS_GZIP_WORKERS"
	delegatedEnvVar   = "HIBERNAUT_GZIP_DELEGATED"
	decompressBufSize = 256 * 1024
)

var systemGzipCandidates = []string{"/usr/bin/gzip", "/bin/gzip"}

type cliOptions struct {
	decompress  bool
	showVersion bool
	level       int
	delegate    bool
}

type compressConfig struct {
	blockSize  int
	workers    int
	level      int
	onWriteErr func(error)
}

func parseCLIArgs(args []string) cliOptions {
	opts := cliOptions{level: defaultLevel}
	sawStdin := false
	sawForce := false
	for _, arg := range args {
		switch arg {
		case "-":
			if sawStdin {
				return cliOptions{delegate: true}
			}
			sawStdin = true
		case "--stdout", "--to-stdout", "--no-name", "--quiet", "--silent":
		case "--force":
			sawForce = true
		case "--decompress", "--uncompress":
			opts.decompress = true
		case "--fast":
			opts.level = gzip.BestSpeed
		case "--best":
			opts.level = gzip.BestCompression
		case "--version":
			opts.showVersion = true
		default:
			if !strings.HasPrefix(arg, "-") || strings.HasPrefix(arg, "--") || len(arg) < 2 {
				return cliOptions{delegate: true}
			}
			for i := 1; i < len(arg); i++ {
				ch := arg[i]
				switch {
				case ch == 'c' || ch == 'n' || ch == 'q':
				case ch == 'f':
					sawForce = true
				case ch == 'd':
					opts.decompress = true
				case ch == 'V':
					opts.showVersion = true
				case ch >= '1' && ch <= '9':
					opts.level = int(ch - '0')
				default:
					return cliOptions{delegate: true}
				}
			}
		}
	}
	// GNU gzip -df passes non-gzip stdin through unchanged; delegate to preserve it.
	if opts.decompress && sawForce {
		return cliOptions{delegate: true}
	}
	return opts
}

func resolveWorkers(envVal string, procs int) int {
	if raw := strings.TrimSpace(envVal); raw != "" {
		if n, err := strconv.Atoi(raw); err == nil && n > 0 {
			return min(n, maxAllowedWorkers)
		}
	}
	return max(1, min(procs, defaultMaxWorkers))
}

func writeAll(w io.Writer, p []byte) error {
	for len(p) > 0 {
		n, err := w.Write(p)
		if err != nil {
			return err
		}
		if n <= 0 {
			return io.ErrShortWrite
		}
		p = p[n:]
	}
	return nil
}

func compressSingle(data []byte, w io.Writer, level int) error {
	var out bytes.Buffer
	out.Grow(len(data) + len(data)/64 + 256)
	gw, err := gzip.NewWriterLevel(&out, level)
	if err != nil {
		return err
	}
	if len(data) > 0 {
		if _, err := gw.Write(data); err != nil {
			_ = gw.Close()
			return err
		}
	}
	if err := gw.Close(); err != nil {
		return err
	}
	return writeAll(w, out.Bytes())
}

// readBlock reads until buf is full or r returns an error. Unlike io.ReadFull,
// it preserves non-EOF errors returned alongside n == len(buf) and never
// conflates a short read ending at io.EOF with an explicit io.ErrUnexpectedEOF.
func readBlock(r io.Reader, buf []byte) (int, error) {
	const maxEmptyReads = 100
	total := 0
	empty := 0
	for total < len(buf) {
		n, err := r.Read(buf[total:])
		if n > 0 {
			total += n
			empty = 0
		}
		if err != nil {
			return total, err
		}
		if n == 0 {
			empty++
			if empty >= maxEmptyReads {
				return total, io.ErrNoProgress
			}
		}
	}
	return total, nil
}

func compressSerial(first []byte, r io.Reader, w io.Writer, level int, scratch []byte) error {
	bw := bufio.NewWriterSize(w, decompressBufSize)
	gw, err := gzip.NewWriterLevel(bw, level)
	if err != nil {
		return err
	}
	if len(first) > 0 {
		if _, err := gw.Write(first); err != nil {
			return err
		}
	}
	// Do not call gw.Close() after a read/write error so a truncated stream
	// never receives a finalized gzip trailer.
	if _, err := io.CopyBuffer(gw, r, scratch); err != nil {
		return err
	}
	if err := gw.Close(); err != nil {
		return err
	}
	return bw.Flush()
}

type blockJob struct {
	raw    []byte
	rawPtr *[]byte
	outBuf *bytes.Buffer
	err    error
	done   chan struct{}
}

func compressStream(r io.Reader, w io.Writer, cfg compressConfig) error {
	blockSize := cfg.blockSize
	if blockSize <= 0 {
		blockSize = defaultBlockSize
	}
	workers := cfg.workers
	if workers <= 0 {
		workers = 1
	}
	level := cfg.level
	if level < gzip.HuffmanOnly || level > gzip.BestCompression {
		return fmt.Errorf("invalid gzip compression level %d", level)
	}

	// Fast path for empty and tiny streams (such as an empty /dev/shm tar
	// archive, typically 10 KiB) without allocating a full 1 MiB block or
	// spawning worker goroutines.
	probeCap := min(smallReadBytes, blockSize)
	probe := make([]byte, probeCap)
	n, err := readBlock(r, probe)
	if errors.Is(err, io.EOF) {
		return compressSingle(probe[:n], w, level)
	}
	if err != nil {
		return err
	}

	var firstBuf []byte
	if probeCap == blockSize {
		firstBuf = probe
	} else {
		firstBuf = make([]byte, blockSize)
		copy(firstBuf, probe[:n])
		m, rErr := readBlock(r, firstBuf[n:])
		if errors.Is(rErr, io.EOF) {
			return compressSingle(firstBuf[:n+m], w, level)
		}
		if rErr != nil {
			return rErr
		}
	}

	if workers == 1 {
		return compressSerial(firstBuf, r, w, level, firstBuf)
	}

	maxOutCap := blockSize + blockSize/32 + 4096
	rawPool := sync.Pool{
		New: func() any {
			b := make([]byte, blockSize)
			return &b
		},
	}
	outPool := sync.Pool{
		New: func() any {
			return bytes.NewBuffer(make([]byte, 0, blockSize+blockSize/64+1024))
		},
	}

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	// Bound in-flight blocks via sem so neither jobs nor results can ever block
	// once a slot is acquired; the writer releases sem only after <-job.done,
	// guaranteeing the worker has already dequeued the job from jobs.
	queueCap := workers * 2
	sem := make(chan struct{}, queueCap)
	jobs := make(chan *blockJob, queueCap)
	results := make(chan *blockJob, queueCap)

	var workerWG sync.WaitGroup
	for range workers {
		workerWG.Add(1)
		go func() {
			defer workerWG.Done()
			gw, initErr := gzip.NewWriterLevel(nil, level)
			for job := range jobs {
				if ctx.Err() != nil {
					job.err = ctx.Err()
					rawPool.Put(job.rawPtr)
					close(job.done)
					continue
				}
				if initErr != nil {
					job.err = initErr
					rawPool.Put(job.rawPtr)
					close(job.done)
					cancel()
					continue
				}
				out := outPool.Get().(*bytes.Buffer)
				out.Reset()
				gw.Reset(out)
				_, wErr := gw.Write(job.raw)
				cErr := gw.Close()
				rawPool.Put(job.rawPtr)
				if wErr != nil {
					job.err = wErr
					if out.Cap() <= maxOutCap {
						outPool.Put(out)
					}
					close(job.done)
					cancel()
					continue
				}
				if cErr != nil {
					job.err = cErr
					if out.Cap() <= maxOutCap {
						outPool.Put(out)
					}
					close(job.done)
					cancel()
					continue
				}
				job.outBuf = out
				close(job.done)
			}
		}()
	}

	var writeErr error
	writerDone := make(chan struct{})
	go func() {
		defer close(writerDone)
		for job := range results {
			<-job.done
			if writeErr == nil {
				if job.err != nil {
					writeErr = job.err
					cancel()
				} else if err := writeAll(w, job.outBuf.Bytes()); err != nil {
					writeErr = err
					cancel()
				}
				if writeErr != nil && !errors.Is(writeErr, context.Canceled) && cfg.onWriteErr != nil {
					cfg.onWriteErr(writeErr)
				}
			}
			if job.outBuf != nil && job.outBuf.Cap() <= maxOutCap {
				job.outBuf.Reset()
				outPool.Put(job.outBuf)
			}
			<-sem
		}
	}()

	enqueue := func(raw []byte, rawPtr *[]byte) bool {
		select {
		case sem <- struct{}{}:
		case <-ctx.Done():
			rawPool.Put(rawPtr)
			return false
		}
		job := &blockJob{
			raw:    raw,
			rawPtr: rawPtr,
			done:   make(chan struct{}),
		}
		results <- job
		jobs <- job
		return true
	}

	var readErr error
	firstPtr := &firstBuf
	if enqueue(firstBuf, firstPtr) {
		for ctx.Err() == nil {
			bufPtr := rawPool.Get().(*[]byte)
			buf := (*bufPtr)[:blockSize]
			rn, rErr := readBlock(r, buf)
			if rErr != nil && !errors.Is(rErr, io.EOF) {
				rawPool.Put(bufPtr)
				readErr = rErr
				cancel()
				break
			}
			if rn > 0 {
				if !enqueue(buf[:rn], bufPtr) {
					break
				}
			} else {
				rawPool.Put(bufPtr)
			}
			if errors.Is(rErr, io.EOF) {
				break
			}
		}
	}

	close(jobs)
	close(results)
	workerWG.Wait()
	<-writerDone

	if writeErr != nil && !errors.Is(writeErr, context.Canceled) {
		return writeErr
	}
	if readErr != nil {
		return readErr
	}
	return writeErr
}

func decompressStream(r io.Reader, w io.Writer) error {
	br := bufio.NewReaderSize(r, decompressBufSize)
	gr, err := gzip.NewReader(br)
	if err != nil {
		return err
	}
	defer func() {
		_ = gr.Close()
	}()
	bw := bufio.NewWriterSize(w, decompressBufSize)
	buf := make([]byte, decompressBufSize)
	if _, err := io.CopyBuffer(bw, gr, buf); err != nil {
		return err
	}
	if err := gr.Close(); err != nil {
		return err
	}
	return bw.Flush()
}

func findSystemGzip(candidates []string, selfPath string) (string, error) {
	return findSystemGzipWithFallback(candidates, selfPath, "/proc/self/exe")
}

func findSystemGzipWithFallback(candidates []string, selfPath, procSelfExe string) (string, error) {
	var selfInfo, procInfo os.FileInfo
	if selfPath != "" {
		selfInfo, _ = os.Stat(selfPath)
	}
	if procSelfExe != "" {
		procInfo, _ = os.Stat(procSelfExe)
	}
	if selfInfo == nil && procInfo == nil {
		return "", errors.New("cannot verify own executable identity for system gzip delegation")
	}
	for _, cand := range candidates {
		info, err := os.Stat(cand)
		if err != nil || !info.Mode().IsRegular() || info.Mode().Perm()&0o111 == 0 {
			continue
		}
		if (selfInfo != nil && os.SameFile(selfInfo, info)) || (procInfo != nil && os.SameFile(procInfo, info)) {
			continue
		}
		return cand, nil
	}
	return "", errors.New("no system gzip binary found for delegation")
}

func run(args []string, stdin io.Reader, stdout io.Writer, workersEnv string, delegateFn func([]string) error) error {
	return runWithWriteErr(args, stdin, stdout, workersEnv, delegateFn, nil)
}

func runWithWriteErr(args []string, stdin io.Reader, stdout io.Writer, workersEnv string, delegateFn func([]string) error, onWriteErr func(error)) error {
	opts := parseCLIArgs(args)
	if opts.delegate {
		return delegateFn(args)
	}
	if opts.showVersion {
		_, err := fmt.Fprintln(stdout, buildinfo.Summary("hibernaut-gzip"))
		return err
	}
	if opts.decompress {
		return decompressStream(stdin, stdout)
	}
	cfg := compressConfig{
		blockSize:  defaultBlockSize,
		workers:    resolveWorkers(workersEnv, runtime.GOMAXPROCS(0)),
		level:      opts.level,
		onWriteErr: onWriteErr,
	}
	return compressStream(stdin, stdout, cfg)
}

func buildDelegatedEnv(base []string) []string {
	prefix := delegatedEnvVar + "="
	env := make([]string, 0, len(base)+1)
	for _, entry := range base {
		if strings.HasPrefix(entry, prefix) {
			continue
		}
		env = append(env, entry)
	}
	return append(env, delegatedEnvVar+"=1")
}

func execSystemGzip(args []string) error {
	if os.Getenv(delegatedEnvVar) == "1" {
		return errors.New("refusing recursive system gzip delegation")
	}
	selfPath, _ := os.Executable()
	target, err := findSystemGzip(systemGzipCandidates, selfPath)
	if err != nil {
		return err
	}
	argv := append([]string{target}, args...)
	env := buildDelegatedEnv(os.Environ())
	return syscall.Exec(target, argv, env)
}

func main() {
	// An inherited blocking stdin pipe cannot reliably be interrupted by
	// SetReadDeadline or Close on Linux, so exit immediately once the writer
	// reports a fatal write error (preserving the original ENOSPC/EPIPE).
	var exitOnce sync.Once
	fatalExit := func(err error) {
		exitOnce.Do(func() {
			fmt.Fprintf(os.Stderr, "hibernaut-gzip: %v\n", err)
			os.Exit(1)
		})
	}
	if err := runWithWriteErr(os.Args[1:], os.Stdin, os.Stdout, os.Getenv(workersEnvVar), execSystemGzip, fatalExit); err != nil {
		fatalExit(err)
	}
}
