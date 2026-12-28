// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// Modifications Copyright 2026 Google LLC
// SPDX-License-Identifier: Apache-2.0

package criu

import (
	"bufio"
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	"os"
	"os/exec"
	"path/filepath"
	"runtime"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"syscall"
	"time"

	criurpc "github.com/checkpoint-restore/go-criu/v8/rpc"
	"github.com/go-logr/logr"
	"golang.org/x/sys/unix"
	"google.golang.org/protobuf/proto"

	snapshotruntime "github.com/ai-dynamo/snapshot/agent/pkg/runtime"
	"github.com/ai-dynamo/snapshot/agent/pkg/types"
)

const (
	dumpLogFilename               = "dump.log"
	criuConfFilename              = "criu.conf"
	dumpLogTailMaxSize            = 16 * 1024
	orphanEpollReadBufSize        = 64 * 1024
	orphanEpollSampleMaxBytes     = 1024
	orphanEpollSkipNeedle         = "skipping orphaned target"
	defaultSeizeFreezeSafetyBound = 10 * time.Second
	defaultSeizePollInterval      = 2 * time.Millisecond

	// SkipOrphanEpollEnvVar opts a single per-dump criu swrk subprocess into
	// skipping orphaned epoll targets no longer open in the owning process.
	SkipOrphanEpollEnvVar = "HIBERNAUT_SKIP_ORPHAN_EPOLL"

	// FastTmpfsGzipEnvVar disables prepending the agent-bundled parallel gzip
	// directory to the criu swrk dump PATH when set to false, 0, off, or no.
	FastTmpfsGzipEnvVar = "HIBERNAUT_FAST_TMPFS_GZIP"

	defaultFastGzipBinDir = "/usr/local/libexec/hibernaut-criu-bin"
	fallbackDumpPath      = "/usr/local/sbin:/usr/local/bin:/usr/sbin:/usr/bin:/sbin:/bin"
)

// SeizeBarrierThawOptions coordinates agent-managed cgroup.freeze=1 across the
// handoff between CuInterpose ptrace detach and CRIU's collect_pstree() seize
// loop when CRIU's single --freeze-cgroup option cannot cover multi-hop or
// multi-slice hierarchies (such as nested or sibling workload sub-cgroups). As soon as
// CRIU has PTRACE_SEIZE'd all threads in DumpTreeTIDs (TracerPid != 0), the
// frozen cgroups are thawed to "0" so CRIU's parasite compel_infect threads can
// execute without deadlocking in the kernel cgroup refrigerator.
type SeizeBarrierThawOptions struct {
	HostProcRoot     string
	DumpTreeTIDs     map[int][]int
	FrozenCgroupDirs []string
	MaxFreezeWait    time.Duration
	PollInterval     time.Duration
}

// DumpRunOptions configures process-execution, FD inheritance, and seize-thaw
// behavior for ExecuteDumpWithOptions.
type DumpRunOptions struct {
	// PageServerFile, when non-nil, is passed to CRIU via cmd.ExtraFiles (child
	// FD 4) while keeping FD_CLOEXEC set in the parent Go process.
	PageServerFile *os.File
	// SeizeThaw, when non-nil, unfreezes FrozenCgroupDirs once CRIU has seized
	// every thread in DumpTreeTIDs.
	SeizeThaw *SeizeBarrierThawOptions
	// SkipOrphanEpoll sets HIBERNAUT_SKIP_ORPHAN_EPOLL=1 exclusively on the
	// spawned criu swrk subprocess for this dump (default false, stripped if
	// present in the parent environment).
	SkipOrphanEpoll bool
}

// BuildDumpOptions creates CRIU options from the container snapshot and settings.
// It also writes the criu.conf file for options that cannot be passed via RPC.
// The ImagesDirFd is left unset - ExecuteDump opens it at dump time.
func BuildDumpOptions(
	state *types.CheckpointContainerSnapshot,
	settings *types.CRIUSettings,
	checkpointDir string,
	log logr.Logger,
) (*criurpc.CriuOpts, error) {
	var maskedPaths []string
	if state.OCISpec != nil && state.OCISpec.Linux != nil {
		maskedPaths = state.OCISpec.Linux.MaskedPaths
	}

	externalized, skipped := snapshotruntime.BuildMountPolicyWithActiveGPUs(state.Mounts, state.RootFS, maskedPaths, state.GPUDevicePaths)
	log.V(1).Info("Resolved mount policy for CRIU dump",
		"externalized_count", len(externalized),
		"skipped_count", len(skipped),
	)

	criuOpts := &criurpc.CriuOpts{
		Pid:     proto.Int32(int32(state.PID)),
		Root:    proto.String(state.RootFS),
		LogFile: proto.String(dumpLogFilename),
		// The dump always terminates the source process. Leaving it running is
		// not a supported mode (a CUDA-locked source is never resumed), and the
		// operator treats the source's death as the expected outcome of a
		// successful capture.
		LeaveRunning: proto.Bool(false),
		// Always externalize network namespace
		External:    []string{fmt.Sprintf("net[%d]:extNetNs", state.NetNSInode)},
		NetworkLock: criurpc.CriuNetworkLockMethod_SKIP.Enum(),
	}
	criuOpts.ExtMnt = toExtMountMaps(externalized)
	criuOpts.SkipMnt = skipped

	if state.HostCgroupPath != "" {
		criuOpts.FreezeCgroup = proto.String(state.HostCgroupPath)
	}

	if settings == nil {
		return criuOpts, nil
	}

	if err := applyCommonSettings(criuOpts, settings); err != nil {
		return nil, err
	}

	// Dump-only options
	criuOpts.OrphanPtsMaster = proto.Bool(settings.OrphanPtsMaster)
	criuOpts.ExtMasters = proto.Bool(settings.ExtMasters)
	criuOpts.AutoDedup = proto.Bool(settings.AutoDedup)
	criuOpts.LazyPages = proto.Bool(settings.LazyPages)

	if settings.GhostLimit > 0 {
		criuOpts.GhostLimit = proto.Uint32(settings.GhostLimit)
	}

	// Write criu.conf for options that cannot be passed via RPC.
	if confContent := buildCRIUConf(settings); confContent != "" {
		confPath := filepath.Join(checkpointDir, criuConfFilename)
		if err := os.WriteFile(confPath, []byte(confContent), 0644); err != nil {
			return nil, fmt.Errorf("failed to write criu.conf: %w", err)
		}
		criuOpts.ConfigFile = proto.String(confPath)
	}

	return criuOpts, nil
}

// ExecuteDump opens the image directory FD, runs the CRIU dump, and cleans up.
func ExecuteDump(
	criuOpts *criurpc.CriuOpts,
	checkpointDir string,
	settings *types.CRIUSettings,
	log logr.Logger,
) (time.Duration, error) {
	return ExecuteDumpWithOptions(context.Background(), criuOpts, checkpointDir, settings, nil, log)
}

// ExecuteDumpWithOptions spawns `criu swrk` in a dedicated process group bound
// to ctx (SIGKILLing the process group immediately on ctx cancellation), passes
// inherited FDs via cmd.ExtraFiles so parent FDs keep FD_CLOEXEC set, and runs
// the optional SeizeBarrierThawOptions watcher for multi-cgroup hierarchies.
func ExecuteDumpWithOptions(
	ctx context.Context,
	criuOpts *criurpc.CriuOpts,
	checkpointDir string,
	settings *types.CRIUSettings,
	runOpts *DumpRunOptions,
	log logr.Logger,
) (time.Duration, error) {
	if ctx == nil {
		ctx = context.Background()
	}

	var thawOnce sync.Once
	thawFrozenCgroups := func(reason string, waited time.Duration) {
		if runOpts == nil || runOpts.SeizeThaw == nil || len(runOpts.SeizeThaw.FrozenCgroupDirs) == 0 {
			return
		}
		thawOnce.Do(func() {
			thawCgroupDirs(runOpts.SeizeThaw.FrozenCgroupDirs, reason, waited, log)
		})
	}
	defer thawFrozenCgroups("dump_exit", 0)

	criuPath := "criu"
	if settings != nil && strings.TrimSpace(settings.BinaryPath) != "" {
		if _, err := os.Stat(settings.BinaryPath); err != nil {
			return 0, fmt.Errorf("criu binary not found at %s: %w", settings.BinaryPath, err)
		}
		criuPath = settings.BinaryPath
	}

	imageDir, err := os.Open(checkpointDir)
	if err != nil {
		return 0, fmt.Errorf("failed to open image directory: %w", err)
	}
	defer imageDir.Close()

	opts := criuOpts.CloneVT()
	if opts == nil {
		opts = &criurpc.CriuOpts{}
	}
	// CRIU swrk resolves req->images_dir_fd via /proc/<peer_pid>/fd/<fd> in the
	// RPC client process (criu/cr-service.c:309), NOT via criu swrk's child FD
	// table. Keep FD_CLOEXEC set on imageDir in the parent Go process and pass
	// imageDir.Fd() directly.
	//
	// By contrast, req->ps->fd IS consumed directly as an inherited child socket
	// FD inside criu swrk (criu/cr-service.c:568, criu/page-xfer.c:1478):
	//   ExtraFiles[0] -> child FD 3: criu swrk SEQPACKET RPC socket
	//   ExtraFiles[1] -> child FD 4: optional page-server socket
	opts.ImagesDirFd = proto.Int32(int32(imageDir.Fd()))

	var pageServerExtra *os.File
	if runOpts != nil && runOpts.PageServerFile != nil {
		pageServerExtra = runOpts.PageServerFile
		opts.Ps = &criurpc.CriuPageServerInfo{
			Fd: proto.Int32(4),
		}
	} else if ps := criuOpts.GetPs(); ps != nil && ps.Fd != nil && ps.GetFd() >= 0 {
		// Backward-compatible path for direct callers passing a raw FD in CriuOpts.Ps.
		if err := ClearCloexec(uintptr(ps.GetFd())); err != nil {
			return 0, fmt.Errorf("failed to prepare page-server fd for CRIU dump: %w", err)
		}
	}
	// Preserve caller visibility of ImagesDirFd for existing callers/tests.
	criuOpts.ImagesDirFd = opts.ImagesDirFd

	criuDumpStart := time.Now()
	dumpErr := runCRIUSwrkDump(ctx, criuPath, opts, pageServerExtra, runOpts, thawFrozenCgroups, log)
	runtime.KeepAlive(imageDir)
	runtime.KeepAlive(pageServerExtra)
	if dumpErr != nil {
		dumpDuration := time.Since(criuDumpStart)
		dumpLogPath := filepath.Join(checkpointDir, dumpLogFilename)
		log.Error(dumpErr, "CRIU dump failed",
			"duration", dumpDuration,
			"checkpoint_dir", checkpointDir,
			"dump_log_path", dumpLogPath,
			"skip_mnt", criuOpts.GetSkipMnt(),
			"dump_log_tail", readLogTail(dumpLogPath),
		)
		return 0, fmt.Errorf("CRIU dump failed: %w", dumpErr)
	}

	criuDumpDuration := time.Since(criuDumpStart)
	if runOpts != nil && runOpts.SkipOrphanEpoll {
		if skipped := readOrphanEpollSkipLines(filepath.Join(checkpointDir, dumpLogFilename), 16); skipped.total > 0 {
			log.Info("CRIU skipped orphaned epoll targets during dump",
				"count", skipped.total,
				"sample", skipped.sample,
			)
		}
	}
	log.Info("CRIU dump completed", "duration", criuDumpDuration)
	return criuDumpDuration, nil
}

func runCRIUSwrkDump(
	ctx context.Context,
	criuPath string,
	opts *criurpc.CriuOpts,
	pageServerExtra *os.File,
	runOpts *DumpRunOptions,
	thawFn func(reason string, waited time.Duration),
	log logr.Logger,
) (retErr error) {
	if err := ctx.Err(); err != nil {
		return err
	}

	fds, err := unix.Socketpair(unix.AF_LOCAL, unix.SOCK_SEQPACKET|unix.SOCK_CLOEXEC, 0)
	if err != nil {
		return fmt.Errorf("socketpair for criu swrk: %w", err)
	}
	cln := os.NewFile(uintptr(fds[0]), "criu-swrk-cln")
	srv := os.NewFile(uintptr(fds[1]), "criu-swrk-srv")
	defer func() {
		if cln != nil {
			_ = cln.Close()
		}
	}()

	extraFiles := []*os.File{srv}
	if pageServerExtra != nil {
		extraFiles = append(extraFiles, pageServerExtra)
	}

	// #nosec G204 -- criuPath comes from trusted operator settings / container bundle.
	cmd := exec.Command(criuPath, "swrk", "3")
	cmd.Env = buildDumpEnv(os.Environ(), runOpts != nil && runOpts.SkipOrphanEpoll)
	cmd.ExtraFiles = extraFiles
	cmd.SysProcAttr = &syscall.SysProcAttr{Setpgid: true}

	if err := cmd.Start(); err != nil {
		_ = srv.Close()
		return fmt.Errorf("start criu swrk: %w", err)
	}
	_ = srv.Close()

	var canceled atomic.Bool
	stopCancel := context.AfterFunc(ctx, func() {
		canceled.Store(true)
		_ = cln.SetDeadline(time.Now())
		if cmd.Process != nil && cmd.Process.Pid > 0 {
			_ = syscall.Kill(-cmd.Process.Pid, syscall.SIGKILL)
		}
	})
	defer stopCancel()

	var watcherDone chan struct{}
	var watcherWG sync.WaitGroup
	if runOpts != nil && runOpts.SeizeThaw != nil && len(runOpts.SeizeThaw.FrozenCgroupDirs) > 0 {
		watcherDone = make(chan struct{})
		watcherWG.Add(1)
		go func(st *SeizeBarrierThawOptions) {
			defer watcherWG.Done()
			watchCRIUPtraceSeizeAndThaw(ctx, watcherDone, st, thawFn, log)
		}(runOpts.SeizeThaw)
	}
	defer func() {
		if watcherDone != nil {
			close(watcherDone)
			watcherWG.Wait()
		}
		if cln != nil {
			_ = cln.Close()
			cln = nil
		}
		waitErr := cmd.Wait()
		if canceled.Load() {
			if ctxErr := ctx.Err(); ctxErr != nil {
				retErr = fmt.Errorf("CRIU dump canceled: %w", ctxErr)
				return
			}
		}
		if waitErr != nil {
			retErr = errors.Join(retErr, fmt.Errorf("criu swrk failed: %w", waitErr))
		}
	}()

	reqType := criurpc.CriuReqType_DUMP
	req := criurpc.CriuReq{
		Type: &reqType,
		Opts: opts,
	}
	respB := make([]byte, 2*4096)
	for {
		reqB, err := req.MarshalVT()
		if err != nil {
			return fmt.Errorf("marshal CRIU dump request: %w", err)
		}
		if _, err := cln.Write(reqB); err != nil {
			if canceled.Load() && ctx.Err() != nil {
				return ctx.Err()
			}
			return err
		}
		n, err := cln.Read(respB)
		if err != nil {
			if canceled.Load() && ctx.Err() != nil {
				return ctx.Err()
			}
			return err
		}
		var resp criurpc.CriuResp
		if err := resp.UnmarshalVT(respB[:n]); err != nil {
			return fmt.Errorf("unmarshal CRIU dump response: %w", err)
		}
		if !resp.GetSuccess() {
			return fmt.Errorf("operation failed (msg:%s err:%d)", resp.GetCrErrmsg(), resp.GetCrErrno())
		}
		respType := resp.GetType()
		if respType != criurpc.CriuReqType_NOTIFY {
			if respType != reqType {
				return fmt.Errorf("unexpected CRIU RPC response %v", respType)
			}
			return nil
		}
		notifyOK := true
		req = criurpc.CriuReq{
			Type:          &respType,
			NotifySuccess: &notifyOK,
		}
	}
}

func watchCRIUPtraceSeizeAndThaw(
	ctx context.Context,
	done <-chan struct{},
	st *SeizeBarrierThawOptions,
	thawFn func(reason string, waited time.Duration),
	log logr.Logger,
) {
	procRoot := st.HostProcRoot
	if procRoot == "" {
		procRoot = snapshotruntime.HostProcPath
	}
	maxWait := st.MaxFreezeWait
	if maxWait <= 0 {
		maxWait = defaultSeizeFreezeSafetyBound
	}
	poll := st.PollInterval
	if poll <= 0 {
		poll = defaultSeizePollInterval
	}

	start := time.Now()
	ticker := time.NewTicker(poll)
	defer ticker.Stop()

	for {
		if allDumpTreeTIDsSeized(procRoot, st.DumpTreeTIDs) {
			thawFn("all_tids_seized", time.Since(start))
			return
		}
		if time.Since(start) >= maxWait {
			log.Info("CRIU seize-barrier freeze reached safety cap; thawing cgroups so compel parasite can proceed",
				"waited", time.Since(start), "cgroup_count", len(st.FrozenCgroupDirs))
			thawFn("max_freeze_wait_safety_cap", time.Since(start))
			return
		}
		select {
		case <-done:
			return
		case <-ctx.Done():
			return
		case <-ticker.C:
		}
	}
}

func allDumpTreeTIDsSeized(procRoot string, dumpTreeTIDs map[int][]int) bool {
	if len(dumpTreeTIDs) == 0 {
		return false
	}
	seizedCount := 0
	for pid, initialTIDs := range dumpTreeTIDs {
		seenTIDs := make(map[int]struct{}, len(initialTIDs)+4)
		for _, tid := range initialTIDs {
			if tid > 0 {
				seenTIDs[tid] = struct{}{}
			}
		}
		if entries, err := os.ReadDir(filepath.Join(procRoot, strconv.Itoa(pid), "task")); err == nil {
			for _, entry := range entries {
				if tid, convErr := strconv.Atoi(entry.Name()); convErr == nil && tid > 0 {
					seenTIDs[tid] = struct{}{}
				}
			}
		}
		for tid := range seenTIDs {
			tracerPID, alive, ok := readThreadTracerPID(procRoot, pid, tid)
			if !alive {
				continue
			}
			if !ok || tracerPID <= 0 {
				return false
			}
			seizedCount++
		}
	}
	return seizedCount > 0
}

func readThreadTracerPID(procRoot string, pid, tid int) (tracerPID int, alive bool, ok bool) {
	statusPath := filepath.Join(procRoot, strconv.Itoa(pid), "task", strconv.Itoa(tid), "status")
	raw, err := os.ReadFile(statusPath)
	if err != nil {
		if errors.Is(err, os.ErrNotExist) || errors.Is(err, unix.ESRCH) {
			return 0, false, true
		}
		fallbackPath := filepath.Join(procRoot, strconv.Itoa(tid), "status")
		raw, err = os.ReadFile(fallbackPath)
		if err != nil {
			if errors.Is(err, os.ErrNotExist) || errors.Is(err, unix.ESRCH) {
				return 0, false, true
			}
			return 0, true, false
		}
	}
	for line := range strings.Lines(string(raw)) {
		if !strings.HasPrefix(line, "TracerPid:") {
			continue
		}
		fields := strings.Fields(line)
		if len(fields) < 2 {
			return 0, true, false
		}
		v, convErr := strconv.Atoi(fields[1])
		if convErr != nil {
			return 0, true, false
		}
		return v, true, true
	}
	return 0, true, false
}

func thawCgroupDirs(dirs []string, reason string, waited time.Duration, log logr.Logger) {
	// Thaw deepest children after or alongside parents: in cgroup v2, parent
	// freeze=0 lets self-frozen descendants thaw once their own cgroup.freeze=0
	// is written, so writing every recorded path clears self-freeze on all levels.
	for _, dir := range dirs {
		if dir == "" {
			continue
		}
		freezeFile := filepath.Join(dir, "cgroup.freeze")
		if err := os.WriteFile(freezeFile, []byte("0"), 0o644); err != nil && !errors.Is(err, os.ErrNotExist) {
			log.V(1).Info("Failed to thaw agent-frozen cgroup directory", "path", freezeFile, "reason", reason, "error", err)
		}
	}
	log.Info("Thawed agent-frozen cgroups for CRIU dump",
		"reason", reason,
		"waited", waited,
		"cgroup_count", len(dirs),
	)
}

type orphanEpollSkipSummary struct {
	total  int
	sample []string
}

func readOrphanEpollSkipLines(path string, maxSample int) orphanEpollSkipSummary {
	f, err := os.Open(path)
	if err != nil {
		return orphanEpollSkipSummary{}
	}
	defer f.Close()

	needle := []byte(orphanEpollSkipNeedle)
	keepTail := len(needle) - 1
	reader := bufio.NewReaderSize(f, orphanEpollReadBufSize)
	var (
		out             orphanEpollSkipSummary
		carry           []byte
		sampleBuf       []byte
		sampleTruncated bool
		lineMatched     bool
		lineHasData     bool
	)
	flushLine := func() {
		if lineHasData && lineMatched {
			out.total++
			if len(out.sample) < maxSample {
				s := strings.TrimSpace(string(sampleBuf))
				if sampleTruncated {
					s += "...<truncated>"
				}
				out.sample = append(out.sample, s)
			}
		}
		carry = carry[:0]
		sampleBuf = sampleBuf[:0]
		sampleTruncated = false
		lineMatched = false
		lineHasData = false
	}

	for {
		frag, rErr := reader.ReadSlice('\n')
		if len(frag) > 0 {
			lineHasData = true
			if !lineMatched {
				if len(carry) > 0 {
					prefixLen := min(len(frag), keepTail)
					window := make([]byte, len(carry)+prefixLen)
					copy(window, carry)
					copy(window[len(carry):], frag[:prefixLen])
					if bytes.Contains(window, needle) {
						lineMatched = true
					}
				}
				if !lineMatched && bytes.Contains(frag, needle) {
					lineMatched = true
				}
				if !lineMatched && keepTail > 0 {
					if len(frag) >= keepTail {
						carry = append(carry[:0], frag[len(frag)-keepTail:]...)
					} else {
						combined := append(carry, frag...)
						if len(combined) > keepTail {
							combined = combined[len(combined)-keepTail:]
						}
						carry = append([]byte(nil), combined...)
					}
				}
			}
			if len(out.sample) < maxSample && !sampleTruncated {
				trimmed := bytes.TrimRight(frag, "\r\n")
				rem := orphanEpollSampleMaxBytes - len(sampleBuf)
				if len(trimmed) <= rem {
					sampleBuf = append(sampleBuf, trimmed...)
				} else {
					if rem > 0 {
						sampleBuf = append(sampleBuf, trimmed[:rem]...)
					}
					sampleTruncated = true
				}
			}
		}
		if errors.Is(rErr, bufio.ErrBufferFull) {
			continue
		}
		if rErr == nil {
			flushLine()
			continue
		}
		if errors.Is(rErr, io.EOF) {
			flushLine()
		}
		break
	}
	return out
}

func readLogTail(path string) string {
	f, err := os.Open(path)
	if err != nil {
		return fmt.Sprintf("failed to read dump log: %v", err)
	}
	defer f.Close()
	info, err := f.Stat()
	if err != nil {
		return fmt.Sprintf("failed to read dump log: %v", err)
	}
	size := info.Size()
	if size <= 0 {
		return ""
	}
	truncated := size > dumpLogTailMaxSize
	offset := int64(0)
	readLen := int(size)
	if truncated {
		offset = size - dumpLogTailMaxSize
		readLen = dumpLogTailMaxSize
	}
	buf := make([]byte, readLen)
	n, err := f.ReadAt(buf, offset)
	if err != nil && !errors.Is(err, io.EOF) {
		return fmt.Sprintf("failed to read dump log: %v", err)
	}
	if !truncated {
		return string(buf[:n])
	}
	return "...<truncated>...\n" + string(buf[:n])
}

func buildDumpEnv(base []string, skipOrphanEpoll bool) []string {
	return buildDumpEnvWithFastGzipDir(base, skipOrphanEpoll, defaultFastGzipBinDir)
}

func isFastTmpfsGzipEnabled(env []string) bool {
	prefix := FastTmpfsGzipEnvVar + "="
	enabled := true
	for _, kv := range env {
		if !strings.HasPrefix(kv, prefix) {
			continue
		}
		switch strings.ToLower(strings.TrimSpace(strings.TrimPrefix(kv, prefix))) {
		case "false", "0", "off", "no":
			enabled = false
		default:
			enabled = true
		}
	}
	return enabled
}

func isTrustedFastGzipDir(dir string) bool {
	if dir == "" || !filepath.IsAbs(dir) || filepath.Clean(dir) != dir || strings.Contains(dir, string(os.PathListSeparator)) {
		return false
	}
	dirInfo, err := os.Lstat(dir)
	if err != nil || !dirInfo.Mode().IsDir() || dirInfo.Mode().Perm()&0o022 != 0 || dirInfo.Mode()&(os.ModeSetuid|os.ModeSetgid) != 0 {
		return false
	}
	euid := uint32(os.Geteuid())
	if st, ok := dirInfo.Sys().(*syscall.Stat_t); !ok || (st.Uid != 0 && st.Uid != euid) {
		return false
	}
	binInfo, err := os.Lstat(filepath.Join(dir, "gzip"))
	if err != nil || !binInfo.Mode().IsRegular() || binInfo.Mode().Perm()&0o022 != 0 || binInfo.Mode().Perm()&0o111 == 0 || binInfo.Mode()&(os.ModeSetuid|os.ModeSetgid) != 0 {
		return false
	}
	if st, ok := binInfo.Sys().(*syscall.Stat_t); !ok || (st.Uid != 0 && st.Uid != euid) {
		return false
	}
	return true
}

func prependPathEntry(dir, cur string) string {
	if cur == "" {
		return dir + string(os.PathListSeparator) + fallbackDumpPath
	}
	first, _, _ := strings.Cut(cur, string(os.PathListSeparator))
	if first == dir {
		return cur
	}
	return dir + string(os.PathListSeparator) + cur
}

func buildDumpEnvWithFastGzipDir(base []string, skipOrphanEpoll bool, fastGzipDir string) []string {
	prefix := SkipOrphanEpollEnvVar + "="
	prependGzip := isFastTmpfsGzipEnabled(base) && isTrustedFastGzipDir(fastGzipDir)
	env := make([]string, 0, len(base)+2)
	sawPath := false
	for _, kv := range base {
		if strings.HasPrefix(kv, prefix) {
			continue
		}
		if prependGzip && strings.HasPrefix(kv, "PATH=") {
			sawPath = true
			env = append(env, "PATH="+prependPathEntry(fastGzipDir, strings.TrimPrefix(kv, "PATH=")))
			continue
		}
		env = append(env, kv)
	}
	if prependGzip && !sawPath {
		env = append(env, "PATH="+prependPathEntry(fastGzipDir, ""))
	}
	if skipOrphanEpoll {
		env = append(env, prefix+"1")
	}
	return env
}

func buildCRIUConf(c *types.CRIUSettings) string {
	if c == nil {
		return ""
	}
	var content string
	if c.LibDir != "" {
		content += "libdir " + c.LibDir + "\n"
	}
	if c.AllowUprobes {
		content += "allow-uprobes\n"
	}
	if c.SkipInFlight {
		content += "skip-in-flight\n"
	}
	return content
}
