// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// Modifications Copyright 2026 Google LLC
// SPDX-License-Identifier: Apache-2.0

package main

import (
	"context"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"os"
	"os/signal"
	"strings"

	"github.com/ai-dynamo/snapshot/agent/internal/pagebroker"
	"github.com/go-logr/logr"
	"golang.org/x/sys/unix"

	"github.com/ai-dynamo/snapshot/agent/pkg/executor"
	"github.com/ai-dynamo/snapshot/agent/pkg/logging"
	"github.com/ai-dynamo/snapshot/agent/pkg/nsmount"
	snapshotruntime "github.com/ai-dynamo/snapshot/agent/pkg/runtime"
	"github.com/ai-dynamo/snapshot/agent/pkg/types"
	"github.com/ai-dynamo/snapshot/api/compat"
)

func main() {
	// Logs go to stderr so stdout is reserved for the structured result.
	log := logging.ConfigureLogger("stderr").WithName("nsrestore")

	fixupRestoredProc := flag.Bool("fixup-restored-proc", false, "Align /proc mount with the restored workload PID namespace")
	checkpointPath := flag.String("checkpoint-path", "", "Path to checkpoint directory")
	var customStorage customStorageFlags
	flag.IntVar(&customStorage.pageBrokerSocketDirectoryFD, "pagebroker-socket-directory-fd", -1, "Inherited PageBroker socket directory")
	flag.IntVar(&customStorage.hostProcFD, "host-proc-fd", -1, "Inherited host proc directory for PID resolution")
	flag.IntVar(&customStorage.executionFD, "pagebroker-execution-fd", -1, "Inherited PageBroker execution socket")
	flag.IntVar(&customStorage.brokerProcessFD, "pagebroker-process-fd", -1, "Inherited PageBroker pidfd")
	flag.IntVar(&customStorage.cancelFD, "cancel-fd", -1, "Inherited cancellation pipe")
	flag.StringVar(&customStorage.pageBrokerSocketName, "pagebroker-socket-name", "", "PageBroker control socket name")
	flag.StringVar(&customStorage.gpuContext, "gpu-context", "", "GPU context JSON")
	flag.StringVar(&customStorage.pageBrokerTransactionID, "pagebroker-transaction", "", "PageBroker storage transaction")
	cudaDeviceMap := flag.String("cuda-device-map", "", "CUDA device map for cuda-checkpoint-helper restore")
	expectedLibCUDADevIno := flag.String("expected-libcuda-dev-ino", "", "Expected <dev>:<ino> of host libcuda.so.1 for CUDA restore")
	gpuMountAliases := flag.String("gpu-mount-aliases", "{}", "Checkpoint path to destination GPU path JSON")
	verifiedEmptyDirMounts := flag.String("verified-emptydir-mounts", "", "Host-verified replacement emptyDir mounts JSON")
	cgroupRoot := flag.String("cgroup-root", "", "CRIU cgroup root remap path")
	lsmProfile := flag.String("lsm-profile", "", "CRIU lsm_profile for the restored processes")
	targetPodIP := flag.String("target-pod-ip", "", "Restore pod IP for CRIU TCP socket remapping")
	targetPodIPs := flag.String("target-pod-ips", "", "Comma-separated restore pod IPs (IPv4 and/or IPv6) for CRIU TCP socket remapping")
	bundleDir := flag.String("bundle-dir", nsmount.SnapshotBinSrc, "Path where the agent binary bundle resides in this namespace")
	autoDedup := flag.Bool("auto-dedup", false, "Enable CRIU --auto-dedup to punch holes in pages-*.img during restore")
	deferredResume := flag.Bool("deferred-resume", false, "Leave restored processes in TASK_STOPPED after restore completes")
	cudaPhaseNotifyFD := flag.Int("cuda-phase-notify-fd", -1, "Inherited pipe FD to coordinate host CUDA restore phase")
	cudaPhaseAckFD := flag.Int("cuda-phase-ack-fd", -1, "Inherited pipe FD to receive host CUDA restore phase ack")
	hostCgroupFD := flag.Int("host-cgroup-fd", -1, "Inherited host /sys/fs/cgroup directory FD for container cgroup freeze/kill")
	stagingMntNsFD := flag.Int("staging-mntns-fd", -1, "Inherited unshared staging clone FD of the target container mount namespace")
	placeholderMntNsFD := flag.Int("placeholder-mntns-fd", -1, "Inherited placeholder PID 1 mount namespace FD for post-restore /dev/shm and GPU mount sync")
	extractCRIUTmpfsFD := flag.Int("extract-criu-tmpfs-fd", -1, "Extract gzip-compressed CRIU tmpfs archive from stdin strictly beneath this open directory FD")
	flag.Parse()

	if *extractCRIUTmpfsFD >= 0 {
		if *extractCRIUTmpfsFD < minimumInheritedDescriptor {
			fatal(log, nil, fmt.Sprintf("--extract-criu-tmpfs-fd must be >= %d", minimumInheritedDescriptor))
		}
		unix.CloseOnExec(*extractCRIUTmpfsFD)
		if err := snapshotruntime.ExtractCRIUTmpfsArchiveAtFD(*extractCRIUTmpfsFD, os.Stdin); err != nil {
			fatal(log, err, "failed to extract CRIU tmpfs archive")
		}
		return
	}

	var hostCgroupFile *os.File
	if *hostCgroupFD >= 0 {
		if *hostCgroupFD < minimumInheritedDescriptor {
			fatal(log, nil, fmt.Sprintf("--host-cgroup-fd must be >= %d", minimumInheritedDescriptor))
		}
		var cgSt unix.Stat_t
		if err := unix.Fstat(*hostCgroupFD, &cgSt); err != nil {
			fatal(log, err, "stat host cgroup directory descriptor")
		}
		if cgSt.Mode&unix.S_IFMT != unix.S_IFDIR {
			fatal(log, nil, fmt.Sprintf("--host-cgroup-fd %d is not a directory", *hostCgroupFD))
		}
		unix.CloseOnExec(*hostCgroupFD)
		hostCgroupFile = os.NewFile(uintptr(*hostCgroupFD), "host-cgroup")
		defer hostCgroupFile.Close()
	}

	var stagingMntNsFile *os.File
	if *stagingMntNsFD >= 0 {
		if *stagingMntNsFD < minimumInheritedDescriptor {
			fatal(log, nil, fmt.Sprintf("--staging-mntns-fd must be >= %d", minimumInheritedDescriptor))
		}
		var st unix.Stat_t
		if err := unix.Fstat(*stagingMntNsFD, &st); err != nil {
			fatal(log, err, "stat staging mount namespace descriptor")
		}
		unix.CloseOnExec(*stagingMntNsFD)
		stagingMntNsFile = os.NewFile(uintptr(*stagingMntNsFD), "staging-mntns")
		defer stagingMntNsFile.Close()
	}

	var placeholderMntNsFile *os.File
	if *placeholderMntNsFD >= 0 {
		if *placeholderMntNsFD < minimumInheritedDescriptor {
			fatal(log, nil, fmt.Sprintf("--placeholder-mntns-fd must be >= %d", minimumInheritedDescriptor))
		}
		var st unix.Stat_t
		if err := unix.Fstat(*placeholderMntNsFD, &st); err != nil {
			fatal(log, err, "stat placeholder mount namespace descriptor")
		}
		unix.CloseOnExec(*placeholderMntNsFD)
		placeholderMntNsFile = os.NewFile(uintptr(*placeholderMntNsFD), "placeholder-mntns")
		defer placeholderMntNsFile.Close()
	}

	sigCtx, stopSignals := nsrestoreSignalContext()
	defer stopSignals()

	if *fixupRestoredProc {
		if code := runFixupRestoredProc(sigCtx, snapshotruntime.FixupRestoredProcOptions{
			CgroupRoot:    *cgroupRoot,
			HostCgroup:    hostCgroupFile,
			HostCgroupDir: snapshotruntime.HostCgroupPath,
			FreezeTimeout: snapshotruntime.DefaultCgroupFreezeTimeout,
		}, log); code != 0 {
			os.Exit(code)
		}
		return
	}

	if *checkpointPath == "" {
		fatal(log, nil, "--checkpoint-path is required")
	}
	if stagingMntNsFile == nil {
		fatal(log, nil, fmt.Sprintf("--staging-mntns-fd (>= %d) is required for restore", minimumInheritedDescriptor))
	}

	for _, key := range []string{"GLIBC_TUNABLES", "LD_PRELOAD", "LD_AUDIT", "LD_LIBRARY_PATH"} {
		if err := os.Unsetenv(key); err != nil {
			fatal(log, err, "failed to scrub loader environment")
		}
	}
	if err := os.Setenv("PATH", "/usr/sbin:/usr/bin:/sbin:/bin"); err != nil {
		fatal(log, err, "failed to scrub PATH")
	}

	opts := executor.RestoreOptions{
		CheckpointPath:        *checkpointPath,
		CUDADeviceMap:         *cudaDeviceMap,
		ExpectedLibCUDADevIno: *expectedLibCUDADevIno,
		CgroupRoot:            *cgroupRoot,
		HostCgroup:            hostCgroupFile,
		StagingMntNS:          stagingMntNsFile,
		PlaceholderMntNS:      placeholderMntNsFile,
		LSMProfile:            *lsmProfile,
		TargetPodIP:           *targetPodIP,
		TargetPodIPs:          parseCSVPodIPs(*targetPodIPs),
		BundleDir:             *bundleDir,
		AutoDedup:             *autoDedup,
		DeferredResume:        *deferredResume,
	}

	var err error
	opts.CustomStorageExecution, opts.HostProc, err = parseCustomStorageOptions(flag.CommandLine, customStorage)
	if err != nil {
		fatal(log, err, "invalid CustomStorage options")
	}
	ctx := logr.NewContext(sigCtx, log)
	if opts.CustomStorageExecution != nil {
		defer opts.CustomStorageExecution.Close()
		defer opts.HostProc.Close()
		var cancel context.CancelFunc
		ctx, cancel = cancellationContext(ctx, os.NewFile(uintptr(customStorage.cancelFD), "restore-cancellation"))
		defer cancel()
	}

	if err := json.Unmarshal([]byte(*gpuMountAliases), &opts.GPUMountAliases); err != nil {
		fatal(log, err, "invalid GPU device paths")
	}
	if *verifiedEmptyDirMounts != "" {
		opts.VerifiedEmptyDirMounts = make([]types.VerifiedEmptyDirMount, 0)
		if err := json.Unmarshal([]byte(*verifiedEmptyDirMounts), &opts.VerifiedEmptyDirMounts); err != nil {
			fatal(log, err, "invalid verified emptyDir mounts")
		}
	}
	if *cudaPhaseNotifyFD >= 0 || *cudaPhaseAckFD >= 0 {
		ipcClient, closePhaseFiles, pErr := parseCUDAPhaseHookOptions(*cudaPhaseNotifyFD, *cudaPhaseAckFD)
		if pErr != nil {
			fatal(log, pErr, "invalid CUDA phase IPC options")
		}
		defer closePhaseFiles()
		opts.HostCUDAIPC = ipcClient
	}
	result, err := executor.RestoreInNamespace(ctx, opts, log)
	if err != nil {
		// The host agent reads the cause from stdout; stderr only reaches its logs.
		res := executor.RestoreInNamespaceResult{Error: err.Error()}
		var incompatErr *compat.IncompatibleError
		if errors.As(err, &incompatErr) {
			res.Incompatible = incompatErr
		}
		_ = json.NewEncoder(os.Stdout).Encode(res)
		fatal(log, err, "restore failed")
	}
	if err := json.NewEncoder(os.Stdout).Encode(result); err != nil {
		fatal(log, err, "Failed to write restore result")
	}
}

func parseCSVPodIPs(raw string) []string {
	if strings.TrimSpace(raw) == "" {
		return nil
	}
	var out []string
	for _, part := range strings.Split(raw, ",") {
		if trimmed := strings.TrimSpace(part); trimmed != "" {
			out = append(out, trimmed)
		}
	}
	if len(out) == 0 {
		return nil
	}
	return out
}

func nsrestoreSignalContext() (context.Context, context.CancelFunc) {
	return signal.NotifyContext(context.Background(), unix.SIGTERM, unix.SIGINT)
}

func cancellationContext(ctx context.Context, file *os.File) (context.Context, context.CancelFunc) {
	ctx, cancel := context.WithCancel(ctx)
	stopClose := context.AfterFunc(ctx, func() {
		_ = file.Close()
	})
	go func() {
		var data [1]byte
		_, _ = file.Read(data[:])
		cancel()
	}()
	return ctx, func() {
		stopClose()
		_ = file.Close()
		cancel()
	}
}

const minimumInheritedDescriptor = 3

type customStorageFlags struct {
	pageBrokerSocketDirectoryFD int
	hostProcFD                  int
	executionFD                 int
	cancelFD                    int
	brokerProcessFD             int
	pageBrokerSocketName        string
	gpuContext                  string
	pageBrokerTransactionID     string
}

type inheritedDescriptor struct {
	name string
	fd   int
	kind uint32
}

func validateInheritedDescriptors(descriptors []inheritedDescriptor) error {
	for _, descriptor := range descriptors {
		var info unix.Stat_t
		if err := unix.Fstat(descriptor.fd, &info); err != nil {
			return fmt.Errorf("stat %s descriptor: %w", descriptor.name, err)
		}
		if info.Mode&unix.S_IFMT != descriptor.kind {
			return fmt.Errorf("invalid %s descriptor type", descriptor.name)
		}
		unix.CloseOnExec(descriptor.fd)
	}
	return nil
}

func parseCustomStorageOptions(flags *flag.FlagSet, input customStorageFlags) (*pagebroker.CustomStorageExecution, *os.File, error) {
	supplied := false
	flags.Visit(func(option *flag.Flag) {
		switch option.Name {
		case "pagebroker-process-fd", "pagebroker-socket-directory-fd", "host-proc-fd", "pagebroker-execution-fd", "cancel-fd", "pagebroker-socket-name", "gpu-context", "pagebroker-transaction":
			supplied = true
		}
	})
	if !supplied {
		return nil, nil, nil
	}
	if input.pageBrokerSocketDirectoryFD < minimumInheritedDescriptor || input.hostProcFD < minimumInheritedDescriptor ||
		input.executionFD < minimumInheritedDescriptor || input.cancelFD < minimumInheritedDescriptor || input.brokerProcessFD < minimumInheritedDescriptor ||
		input.pageBrokerSocketName == "" || input.pageBrokerTransactionID == "" || input.gpuContext == "" {
		return nil, nil, fmt.Errorf("CustomStorage requires socket and host proc directories, an execution socket, a cancellation pipe, a broker pidfd, a socket name, a transaction ID, and GPU context")
	}
	if err := validateInheritedDescriptors([]inheritedDescriptor{
		{"PageBroker socket directory", input.pageBrokerSocketDirectoryFD, unix.S_IFDIR},
		{"host proc directory", input.hostProcFD, unix.S_IFDIR},
		{"PageBroker execution socket", input.executionFD, unix.S_IFSOCK},
		{"cancellation pipe", input.cancelFD, unix.S_IFIFO},
	}); err != nil {
		return nil, nil, err
	}
	// Signal 0 validates the descriptor. EINVAL is expected when the broker is
	// outside our PID namespace. Polling that pidfd still observes its exit.
	if err := unix.PidfdSendSignal(input.brokerProcessFD, 0, nil, 0); err != nil &&
		!errors.Is(err, unix.ESRCH) && !errors.Is(err, unix.EPERM) && !errors.Is(err, unix.EINVAL) {
		return nil, nil, fmt.Errorf("invalid PageBroker process descriptor: %w", err)
	}
	unix.CloseOnExec(input.brokerProcessFD)
	gpuContext := new(pagebroker.GpuContext)
	if err := json.Unmarshal([]byte(input.gpuContext), gpuContext); err != nil {
		return nil, nil, fmt.Errorf("decode GPU context: %w", err)
	}
	execution := &pagebroker.CustomStorageExecution{
		SocketDirectory: os.NewFile(uintptr(input.pageBrokerSocketDirectoryFD), "pagebroker-socket-directory"),
		Socket:          os.NewFile(uintptr(input.executionFD), "pagebroker-execution"),
		BrokerProcess:   os.NewFile(uintptr(input.brokerProcessFD), "pagebroker-process"),
		SocketName:      input.pageBrokerSocketName,
		GPUContext:      gpuContext,
		TransactionID:   input.pageBrokerTransactionID,
	}
	return execution, os.NewFile(uintptr(input.hostProcFD), "host-proc"), nil
}

var fixupRestoredProcFunc = snapshotruntime.FixupRestoredProcWithOptions

func runFixupRestoredProc(ctx context.Context, opts snapshotruntime.FixupRestoredProcOptions, log logr.Logger) int {
	err := fixupRestoredProcFunc(ctx, opts, log)
	if err == nil {
		return 0
	}
	if errors.Is(err, snapshotruntime.ErrRestoredProcGone) {
		log.Info("Restored workload process exited during /proc alignment", "error", err.Error())
		return snapshotruntime.ExitCodeRestoredProcGone
	}
	log.Error(err, "failed to align restored /proc mount")
	return 1
}

func fatal(log logr.Logger, err error, msg string) {
	if err != nil {
		log.Error(err, msg)
	} else {
		log.Info(msg)
	}
	os.Exit(1)
}

func parseCUDAPhaseHookOptions(notifyFD, ackFD int) (*executor.HostCUDARestoreClient, func(), error) {
	if notifyFD < minimumInheritedDescriptor || ackFD < minimumInheritedDescriptor || notifyFD == ackFD {
		return nil, nil, fmt.Errorf("CUDA phase IPC requires distinct notify and ack pipe descriptors >= %d", minimumInheritedDescriptor)
	}
	if err := validateInheritedDescriptors([]inheritedDescriptor{
		{"CUDA phase notify pipe", notifyFD, unix.S_IFIFO},
		{"CUDA phase ack pipe", ackFD, unix.S_IFIFO},
	}); err != nil {
		return nil, nil, err
	}
	notifyFile := os.NewFile(uintptr(notifyFD), "cuda-phase-notify")
	ackFile := os.NewFile(uintptr(ackFD), "cuda-phase-ack")
	closeAll := func() {
		_ = notifyFile.Close()
		_ = ackFile.Close()
	}
	return executor.NewHostCUDARestoreClient(notifyFile, ackFile), closeAll, nil
}
