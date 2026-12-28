// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// Modifications Copyright 2026 Google LLC
// SPDX-License-Identifier: Apache-2.0

package criu

import (
	"crypto/sha256"
	"encoding/binary"
	"encoding/hex"
	"errors"
	"fmt"
	"net/netip"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"sync"

	"github.com/checkpoint-restore/go-criu/v8/crit"
	"github.com/checkpoint-restore/go-criu/v8/crit/images/fdinfo"
	"github.com/checkpoint-restore/go-criu/v8/crit/images/mm"
	"github.com/checkpoint-restore/go-criu/v8/crit/images/regfile"
	sk_inet "github.com/checkpoint-restore/go-criu/v8/crit/images/sk-inet"
	sk_unix "github.com/checkpoint-restore/go-criu/v8/crit/images/sk-unix"
	"golang.org/x/sys/unix"
	"google.golang.org/protobuf/proto"
)

const (
	filesImageFilename            = "files.img"
	placeholderMountNamespacePath = "/proc/self/ns/mnt"
	criuUnixSocketUflagExternal   = 1 << 0
	linuxUnixSocketStateListen    = 10
	linuxUnixSocketStateClose     = 7
	linuxTCPStateEstablished      = 1
	linuxTCPStateSynSent          = 2
	linuxTCPStateFinWait1         = 4
	linuxTCPStateFinWait2         = 5
	linuxTCPStateClose            = 7
	linuxTCPStateCloseWait        = 8
	linuxTCPStateLastAck          = 9
	linuxTCPStateListen           = 10
	linuxTCPStateClosing          = 11
)

type tcpPortRewrite struct {
	socket *sk_inet.InetSkEntry
	peers  []*sk_inet.InetSkEntry
	port   uint32
}

type mountFilesImageFunc func(checkpointPath, replacementFilesImagePath string) (func() error, error)
type mountImageFileFunc func(checkpointPath, imageFilename, replacementImagePath string) (func() error, error)

type rewrittenImage struct {
	filename string
	image    *crit.CriuImage
}

func prepareRestoreImageDir(checkpointPath, scratchDir string) (string, func() error, error) {
	// The placeholder mount namespace remains container-specific with shareProcessNamespace.
	var stat unix.Stat_t
	if err := unix.Stat(placeholderMountNamespacePath, &stat); err != nil {
		return "", nil, fmt.Errorf("failed to stat placeholder mount namespace at %s: %w", placeholderMountNamespacePath, err)
	}
	return prepareRestoreImageDirForRestoreID(checkpointPath, stat.Ino, scratchDir)
}

func prepareWritableCarriersDir(imageDirPath string) (func() error, error) {
	carriersPath := filepath.Join(imageDirPath, "carriers")
	info, err := os.Lstat(carriersPath)
	if err != nil {
		if os.IsNotExist(err) {
			return nil, nil
		}
		return nil, fmt.Errorf("stat sidecar carriers dir %s: %w", carriersPath, err)
	}
	if !info.IsDir() {
		return nil, nil
	}
	return mountPageImageWritable(imageDirPath, "carriers")
}

func prepareWritablePageImagesForAutoDedup(imageDirPath string) (func() error, error) {
	dirEntries, err := os.ReadDir(imageDirPath)
	if err != nil {
		return nil, fmt.Errorf("list checkpoint image dir %s: %w", imageDirPath, err)
	}
	var cleanups []func() error
	rollback := func() {
		for i := len(cleanups) - 1; i >= 0; i-- {
			_ = cleanups[i]()
		}
	}
	for _, entry := range dirEntries {
		if entry.IsDir() {
			continue
		}
		name := entry.Name()
		if !strings.HasPrefix(name, "pages-") || !strings.HasSuffix(name, ".img") {
			continue
		}
		info, infoErr := entry.Info()
		if infoErr != nil || !info.Mode().IsRegular() {
			continue
		}
		cleanup, mErr := mountPageImageWritable(imageDirPath, name)
		if mErr != nil {
			rollback()
			return nil, mErr
		}
		cleanups = append(cleanups, cleanup)
	}
	return joinImageCleanups(cleanups), nil
}

func prepareRestoreImageDirForRestoreID(checkpointPath string, restoreID uint64, scratchDir string) (string, func() error, error) {
	return prepareRestoreImageDirForRestoreIDWithImageMount(
		checkpointPath,
		restoreID,
		scratchDir,
		mountImageFile,
	)
}

func prepareRestoreImageDirForRestoreIDWithMount(
	checkpointPath string,
	restoreID uint64,
	scratchDir string,
	mountReplacement mountFilesImageFunc,
) (string, func() error, error) {
	return prepareRestoreImageDirForRestoreIDWithImageMount(
		checkpointPath,
		restoreID,
		scratchDir,
		func(cp, _, repl string) (func() error, error) {
			return mountReplacement(cp, repl)
		},
	)
}

func prepareRestoreImageDirForRestoreIDWithImageMount(
	checkpointPath string,
	restoreID uint64,
	scratchDir string,
	mountReplacement mountImageFileFunc,
) (string, func() error, error) {
	return prepareRestoreImageDirForRestoreIDWithImageMountGang(checkpointPath, restoreID, scratchDir, mountReplacement, nil)
}

func prepareRestoreImageDirForRestoreIDWithImageMountGang(
	checkpointPath string,
	restoreID uint64,
	scratchDir string,
	mountReplacement mountImageFileFunc,
	gangFilter *GangSocketFilter,
) (string, func() error, error) {
	checkpointPath, err := filepath.Abs(checkpointPath)
	if err != nil {
		return "", nil, fmt.Errorf("failed to resolve checkpoint path: %w", err)
	}

	image, err := decodeFilesImage(checkpointPath)
	if err != nil {
		return "", nil, err
	}
	reservationFDs, filesRewritten, err := rewriteSocketMetadataGang(image, restoreID, gangFilter)
	if err != nil {
		return "", nil, err
	}
	rewrittenMMImages, exeAddedToFiles, err := rewriteOPathExeMetadata(checkpointPath, image)
	if err != nil {
		closeFDs(reservationFDs)
		return "", nil, err
	}
	if exeAddedToFiles {
		filesRewritten = true
	}
	if !filesRewritten && len(rewrittenMMImages) == 0 {
		closeFDs(reservationFDs)
		return checkpointPath, func() error { return nil }, nil
	}

	var toMount []rewrittenImage
	if filesRewritten {
		toMount = append(toMount, rewrittenImage{
			filename: filesImageFilename,
			image:    image,
		})
	}
	toMount = append(toMount, rewrittenMMImages...)

	var cleanups []func() error
	rollback := func() {
		for i := len(cleanups) - 1; i >= 0; i-- {
			_ = cleanups[i]()
		}
		closeFDs(reservationFDs)
	}

	for _, item := range toMount {
		replacementPath, err := encodeReplacementImage(item.filename, item.image, scratchDir)
		if err != nil {
			rollback()
			return "", nil, err
		}
		cleanup, err := mountReplacementImageFile(checkpointPath, item.filename, replacementPath, mountReplacement)
		if err != nil {
			rollback()
			return "", nil, err
		}
		cleanups = append(cleanups, cleanup)
	}

	return checkpointPath, restoreImageCleanup(reservationFDs, joinImageCleanups(cleanups)), nil
}

func decodeFilesImage(checkpointPath string) (*crit.CriuImage, error) {
	return decodeImage(checkpointPath, filesImageFilename, &fdinfo.FileEntry{})
}

// decodeImage decodes the CRIU image named filename in checkpointPath. Only a
// regular file is read; a symlink in its place is refused.
func decodeImage(checkpointPath, filename string, entryType proto.Message) (*crit.CriuImage, error) {
	path := filepath.Join(checkpointPath, filename)
	fd, err := unix.Open(path, unix.O_RDONLY|unix.O_CLOEXEC|unix.O_NOFOLLOW, 0)
	if err != nil {
		return nil, fmt.Errorf("failed to open %s: %w", filename, err)
	}
	imageFile := os.NewFile(uintptr(fd), path)
	info, err := imageFile.Stat()
	if err != nil {
		_ = imageFile.Close()
		return nil, fmt.Errorf("failed to stat %s: %w", filename, err)
	}
	if !info.Mode().IsRegular() {
		_ = imageFile.Close()
		return nil, fmt.Errorf("%s is not a regular file", filename)
	}
	image, decodeErr := crit.New(imageFile, nil, "", false, false).Decode(entryType)
	closeErr := imageFile.Close()
	if decodeErr != nil {
		return nil, fmt.Errorf("failed to decode %s: %w", filename, decodeErr)
	}
	if closeErr != nil {
		return nil, fmt.Errorf("failed to close %s: %w", filename, closeErr)
	}
	return image, nil
}

// rewriteSocketMetadata gives each clone private socket identities while
// preserving listeners. The caller owns the returned reservation descriptors.
func rewriteSocketMetadata(image *crit.CriuImage, restoreID uint64) ([]int, bool, error) {
	return rewriteSocketMetadataGang(image, restoreID, nil)
}

func rewriteSocketMetadataGang(image *crit.CriuImage, restoreID uint64, gangFilter *GangSocketFilter) ([]int, bool, error) {
	for i, entry := range image.Entries {
		fileEntry, ok := entry.Message.(*fdinfo.FileEntry)
		if !ok {
			return nil, false, fmt.Errorf("unexpected %s entry %d type %T", filesImageFilename, i, entry.Message)
		}
		if fileEntry.GetType() == fdinfo.FdTypes_INETSK && fileEntry.Isk != nil {
			switch fileEntry.Isk.GetFamily() {
			case uint32(unix.AF_INET6):
				if len(fileEntry.Isk.SrcAddr) != 4 || len(fileEntry.Isk.DstAddr) != 4 {
					return nil, false, fmt.Errorf("INET6 socket entry %d has invalid address length (src=%d, dst=%d; want 4)", i, len(fileEntry.Isk.SrcAddr), len(fileEntry.Isk.DstAddr))
				}
			case uint32(unix.AF_INET):
				if len(fileEntry.Isk.SrcAddr) < 1 || len(fileEntry.Isk.DstAddr) < 1 {
					return nil, false, fmt.Errorf("INET socket entry %d has invalid address length (src=%d, dst=%d; want >= 1)", i, len(fileEntry.Isk.SrcAddr), len(fileEntry.Isk.DstAddr))
				}
			}
		}
	}

	tcpRewrites, tcpDisconnects, forbiddenPorts := planTCPPortRewritesGang(image, gangFilter)
	var reservationFDs []int
	for i := range tcpRewrites {
		port, reservationFD, err := reserveDualStackTCPPort(forbiddenPorts)
		if err != nil {
			closeFDs(reservationFDs)
			return nil, false, fmt.Errorf("failed to reserve replacement TCP port: %w", err)
		}
		tcpRewrites[i].port = port
		reservationFDs = append(reservationFDs, reservationFD)
		forbiddenPorts[port] = struct{}{}
	}

	unixSockets := make(map[uint32]*sk_unix.UnixSkEntry)
	for i, entry := range image.Entries {
		fileEntry, ok := entry.Message.(*fdinfo.FileEntry)
		if !ok {
			closeFDs(reservationFDs)
			return nil, false, fmt.Errorf("unexpected %s entry %d type %T", filesImageFilename, i, entry.Message)
		}
		if fileEntry.GetType() == fdinfo.FdTypes_UNIXSK && fileEntry.Usk != nil {
			socket := fileEntry.Usk
			if socket.Ino == nil {
				closeFDs(reservationFDs)
				return nil, false, fmt.Errorf("UNIX socket entry %d is missing inode metadata", i)
			}
			if _, ok := unixSockets[socket.GetIno()]; ok {
				closeFDs(reservationFDs)
				return nil, false, fmt.Errorf("duplicate UNIX socket inode %d", socket.GetIno())
			}
			unixSockets[socket.GetIno()] = socket
		}
	}

	rewritten := false
	for _, socket := range unixSockets {
		// CRIU uses external entries as connection targets; it does not bind them.
		if !isBoundAbstractUnixSocket(socket) || isExternalUnixSocket(socket) {
			continue
		}
		if socket.Peer == nil {
			closeFDs(reservationFDs)
			return nil, false, fmt.Errorf("bound abstract UNIX socket is missing peer metadata")
		}
		if peer := socket.GetPeer(); peer != 0 {
			if _, ok := unixSockets[peer]; !ok {
				closeFDs(reservationFDs)
				return nil, false, fmt.Errorf(
					"bound abstract UNIX socket inode %d has unresolved peer inode %d",
					socket.GetIno(),
					peer,
				)
			}
		}
		if rewriteCloneConflictingUnixSocketAddress(socket, restoreID) {
			rewritten = true
		}
	}
	for _, rewrite := range tcpRewrites {
		*rewrite.socket.SrcPort = rewrite.port
		for _, peer := range rewrite.peers {
			*peer.DstPort = rewrite.port
		}
		rewritten = true
	}
	for _, socket := range tcpDisconnects {
		// A remote peer cannot follow a cloned connection to its new tuple.
		// Preserve the FD, but restore it as an unconnected TCP socket.
		*socket.State = linuxTCPStateClose
		*socket.SrcPort = 0
		*socket.DstPort = 0
		clear(socket.SrcAddr)
		clear(socket.DstAddr)
		rewritten = true
	}
	return reservationFDs, rewritten, nil
}

// rewriteOPathExeMetadata ensures every mm-*.img exe_file_id references a
// readable (non-O_PATH) RegFileEntry in files.img. When a process holds an open
// O_PATH descriptor to its own binary (for example a long-running supervisor
// or worker daemon), CRIU's dump_task_exe_link deduplicates mm_entry.exe_file_id onto
// the O_PATH RegFileEntry. On restore, Linux prctl(PR_SET_MM, PR_SET_MM_MAP)
// rejects O_PATH descriptors with EBADF (-9). Re-pointing exe_file_id at an
// existing readable RegFileEntry (such as the executable VMA entry) or a cloned
// O_RDONLY RegFileEntry preserves the open O_PATH descriptor in fdinfo-*.img
// while giving PR_SET_MM_MAP a valid readable descriptor.
func rewriteOPathExeMetadata(checkpointPath string, filesImage *crit.CriuImage) ([]rewrittenImage, bool, error) {
	regFiles := make(map[uint32]*regfile.RegFileEntry)
	var regFileIDs []uint32
	var maxFileID uint32
	hasOPathReg := false

	for i, entry := range filesImage.Entries {
		fileEntry, ok := entry.Message.(*fdinfo.FileEntry)
		if !ok {
			return nil, false, fmt.Errorf("unexpected %s entry %d type %T", filesImageFilename, i, entry.Message)
		}
		if id := fileEntry.GetId(); id > maxFileID {
			maxFileID = id
		}
		if fileEntry.GetType() == fdinfo.FdTypes_REG && fileEntry.Reg != nil {
			id := fileEntry.Reg.GetId()
			if id > maxFileID {
				maxFileID = id
			}
			regFiles[id] = fileEntry.Reg
			regFileIDs = append(regFileIDs, id)
			if isOPathRegFile(fileEntry.Reg) {
				hasOPathReg = true
			}
		}
	}
	if !hasOPathReg {
		return nil, false, nil
	}
	slices.Sort(regFileIDs)

	dirEntries, err := os.ReadDir(checkpointPath)
	if err != nil {
		return nil, false, fmt.Errorf("failed to list checkpoint directory %s: %w", checkpointPath, err)
	}

	resolvedExeIDs := make(map[uint32]uint32)
	var rewrittenMM []rewrittenImage
	filesRewritten := false

	for _, dirEntry := range dirEntries {
		if dirEntry.IsDir() {
			continue
		}
		name := dirEntry.Name()
		if !strings.HasPrefix(name, "mm-") || !strings.HasSuffix(name, ".img") {
			continue
		}
		mmImage, err := decodeImage(checkpointPath, name, &mm.MmEntry{})
		if err != nil {
			return nil, false, err
		}

		mmChanged := false
		for i, entry := range mmImage.Entries {
			mmEntry, ok := entry.Message.(*mm.MmEntry)
			if !ok {
				return nil, false, fmt.Errorf("unexpected %s entry %d type %T", name, i, entry.Message)
			}
			if mmEntry.ExeFileId == nil {
				continue
			}
			exeID := mmEntry.GetExeFileId()
			exeReg := regFiles[exeID]
			if !isOPathRegFile(exeReg) {
				continue
			}

			replacementID, found := resolvedExeIDs[exeID]
			if !found {
				for _, vma := range mmEntry.GetVmas() {
					if vma.Shmid == nil {
						continue
					}
					candidateID := uint32(vma.GetShmid())
					if uint64(candidateID) != vma.GetShmid() {
						continue
					}
					if isReadableMatchingRegFile(regFiles[candidateID], exeReg) {
						replacementID = candidateID
						found = true
						break
					}
				}
			}
			if !found {
				for _, candidateID := range regFileIDs {
					if isReadableMatchingRegFile(regFiles[candidateID], exeReg) {
						replacementID = candidateID
						found = true
						break
					}
				}
			}
			if !found {
				maxFileID++
				replacementID = maxFileID
				clonedReg := proto.Clone(exeReg).(*regfile.RegFileEntry)
				clonedReg.Id = proto.Uint32(replacementID)
				cleanedFlags := exeReg.GetFlags() &^ (uint32(unix.O_PATH) | uint32(unix.O_ACCMODE))
				clonedReg.Flags = proto.Uint32(cleanedFlags)
				clonedReg.Pos = proto.Uint64(0)
				filesImage.Entries = append(filesImage.Entries, &crit.CriuEntry{
					Message: &fdinfo.FileEntry{
						Type: fdinfo.FdTypes_REG.Enum(),
						Id:   proto.Uint32(replacementID),
						Reg:  clonedReg,
					},
				})
				regFiles[replacementID] = clonedReg
				regFileIDs = append(regFileIDs, replacementID)
				filesRewritten = true
			}

			resolvedExeIDs[exeID] = replacementID
			mmEntry.ExeFileId = proto.Uint32(replacementID)
			mmChanged = true
		}

		if mmChanged {
			rewrittenMM = append(rewrittenMM, rewrittenImage{
				filename: name,
				image:    mmImage,
			})
		}
	}

	return rewrittenMM, filesRewritten, nil
}

func isOPathRegFile(reg *regfile.RegFileEntry) bool {
	return reg != nil && reg.GetFlags()&uint32(unix.O_PATH) != 0
}

func isReadableMatchingRegFile(candidate, target *regfile.RegFileEntry) bool {
	return candidate != nil &&
		target != nil &&
		candidate.GetFlags()&(uint32(unix.O_PATH)|uint32(unix.O_ACCMODE)) == uint32(unix.O_RDONLY) &&
		candidate.GetMntId() == target.GetMntId() &&
		candidate.GetName() == target.GetName() &&
		candidate.GetExt() == target.GetExt() &&
		slices.Equal(candidate.GetBuildId(), target.GetBuildId())
}

func encodeReplacementImage(imageFilename string, image *crit.CriuImage, scratchDir string) (string, error) {
	prefix := strings.TrimSuffix(imageFilename, ".img")
	tempFile, err := os.CreateTemp(scratchDir, fmt.Sprintf(".dynamo-criu-%s-*.img", prefix))
	if err != nil {
		return "", fmt.Errorf("failed to create private %s: %w", imageFilename, err)
	}
	path := tempFile.Name()
	if err := crit.New(nil, tempFile, "", false, false).Encode(image); err != nil {
		_ = tempFile.Close()
		_ = os.Remove(path)
		return "", fmt.Errorf("failed to encode private %s: %w", imageFilename, err)
	}
	if err := tempFile.Close(); err != nil {
		_ = os.Remove(path)
		return "", fmt.Errorf("failed to close private %s: %w", imageFilename, err)
	}
	return path, nil
}

func mountReplacementImageFile(
	checkpointPath string,
	imageFilename string,
	replacementImagePath string,
	mountReplacement mountImageFileFunc,
) (func() error, error) {
	removeImageView, err := mountReplacement(checkpointPath, imageFilename, replacementImagePath)
	if err != nil {
		_ = os.Remove(replacementImagePath)
		return nil, fmt.Errorf("failed to mount private %s: %w", imageFilename, err)
	}
	if err := os.Remove(replacementImagePath); err != nil {
		cleanupErr := removeImageView()
		if cleanupErr != nil {
			return nil, fmt.Errorf("failed to unlink mounted private %s: %w (cleanup failed: %v)", imageFilename, err, cleanupErr)
		}
		return nil, fmt.Errorf("failed to unlink mounted private %s: %w", imageFilename, err)
	}
	return removeImageView, nil
}

func joinImageCleanups(cleanups []func() error) func() error {
	return func() error {
		var errs []error
		for i := len(cleanups) - 1; i >= 0; i-- {
			if err := cleanups[i](); err != nil {
				errs = append(errs, err)
			}
		}
		return errors.Join(errs...)
	}
}

func restoreImageCleanup(reservationFDs []int, removeImageView func() error) func() error {
	var once sync.Once
	var cleanupErr error
	return func() error {
		once.Do(func() {
			closeFDs(reservationFDs)
			cleanupErr = removeImageView()
		})
		return cleanupErr
	}
}

func planTCPPortRewrites(image *crit.CriuImage) (
	[]tcpPortRewrite,
	[]*sk_inet.InetSkEntry,
	map[uint32]struct{},
) {
	return planTCPPortRewritesGang(image, nil)
}

func planTCPPortRewritesGang(image *crit.CriuImage, gangFilter *GangSocketFilter) (
	[]tcpPortRewrite,
	[]*sk_inet.InetSkEntry,
	map[uint32]struct{},
) {
	var sockets []*sk_inet.InetSkEntry
	forbiddenPorts := make(map[uint32]struct{})

	for _, entry := range image.Entries {
		file, ok := entry.Message.(*fdinfo.FileEntry)
		if !ok || file.GetType() != fdinfo.FdTypes_INETSK || file.Isk == nil {
			continue
		}
		sockets = append(sockets, file.Isk)
		if port := file.Isk.GetSrcPort(); port != 0 {
			forbiddenPorts[port] = struct{}{}
		}
		if port := file.Isk.GetDstPort(); port != 0 {
			forbiddenPorts[port] = struct{}{}
		}
	}

	var rewrites []tcpPortRewrite
	var disconnects []*sk_inet.InetSkEntry
	// Keep listener ports stable. Only rewrite connections whose reciprocal
	// endpoint is also in the image, so both halves retain a valid TCP tuple.
	// Also disconnect unpaired transient/half-closed TCP sockets dumped under
	// tcpEstablished=true so CRIU restores them as unconnected TCP_CLOSE (7).
	for _, socket := range sockets {
		if !isConnectedTCP(socket) || !hasSupportedTCPAddresses(socket) {
			continue
		}
		rewrite := tcpPortRewrite{socket: socket}
		for _, peer := range sockets {
			if reciprocalTCPPair(socket, peer) {
				rewrite.peers = append(rewrite.peers, peer)
			}
		}
		if len(rewrite.peers) == 0 {
			if !gangFilter.ShouldPreserve(socket) {
				disconnects = append(disconnects, socket)
			}
		} else if len(rewrite.peers) == 1 &&
			isEstablishedTCP(socket) &&
			isEstablishedTCP(rewrite.peers[0]) &&
			!hasTCPListener(socket, sockets) {
			rewrites = append(rewrites, rewrite)
		}
	}
	return rewrites, disconnects, forbiddenPorts
}

func isTCPSocket(socket *sk_inet.InetSkEntry) bool {
	return socket != nil &&
		socket.SrcPort != nil &&
		socket.DstPort != nil &&
		socket.NsId != nil &&
		(socket.GetFamily() == uint32(unix.AF_INET) ||
			socket.GetFamily() == uint32(unix.AF_INET6)) &&
		socket.GetType() == uint32(unix.SOCK_STREAM) &&
		socket.GetProto() == uint32(unix.IPPROTO_TCP)
}

func isEstablishedTCP(socket *sk_inet.InetSkEntry) bool {
	return isTCPSocket(socket) &&
		socket.State != nil &&
		socket.GetState() == linuxTCPStateEstablished &&
		socket.GetSrcPort() > 0 &&
		socket.GetDstPort() > 0
}

func isTransientConnectedTCP(socket *sk_inet.InetSkEntry) bool {
	if !isTCPSocket(socket) || socket.State == nil || socket.GetDstPort() == 0 {
		return false
	}
	state := socket.GetState()
	if socket.GetSrcPort() == 0 && state != linuxTCPStateClose {
		return false
	}
	switch state {
	case linuxTCPStateSynSent,
		linuxTCPStateFinWait1,
		linuxTCPStateFinWait2,
		linuxTCPStateClose,
		linuxTCPStateCloseWait,
		linuxTCPStateLastAck,
		linuxTCPStateClosing:
		return true
	default:
		return false
	}
}

func isConnectedTCP(socket *sk_inet.InetSkEntry) bool {
	return isEstablishedTCP(socket) || isTransientConnectedTCP(socket)
}

func reciprocalTCPPair(a, b *sk_inet.InetSkEntry) bool {
	aSrc, aSrcOK := normalizedIPAddress(a.GetFamily(), a.SrcAddr)
	aDst, aDstOK := normalizedIPAddress(a.GetFamily(), a.DstAddr)
	bSrc, bSrcOK := normalizedIPAddress(b.GetFamily(), b.SrcAddr)
	bDst, bDstOK := normalizedIPAddress(b.GetFamily(), b.DstAddr)
	return a != b &&
		isConnectedTCP(a) &&
		isConnectedTCP(b) &&
		aSrcOK && aDstOK && bSrcOK && bDstOK &&
		a.GetNsId() == b.GetNsId() &&
		a.GetSrcPort() == b.GetDstPort() &&
		a.GetDstPort() == b.GetSrcPort() &&
		aSrc == bDst &&
		aDst == bSrc
}

func hasSupportedTCPAddresses(socket *sk_inet.InetSkEntry) bool {
	_, srcOK := normalizedIPAddress(socket.GetFamily(), socket.SrcAddr)
	_, dstOK := normalizedIPAddress(socket.GetFamily(), socket.DstAddr)
	return srcOK && dstOK
}

func normalizedIPAddress(family uint32, words []uint32) (netip.Addr, bool) {
	switch family {
	case unix.AF_INET:
		if len(words) != 1 {
			return netip.Addr{}, false
		}
		var address [4]byte
		binary.LittleEndian.PutUint32(address[:], words[0])
		return netip.AddrFrom4(address), true
	case unix.AF_INET6:
		if len(words) != 4 {
			return netip.Addr{}, false
		}
		var address [16]byte
		for i, word := range words {
			binary.LittleEndian.PutUint32(address[i*4:], word)
		}
		return netip.AddrFrom16(address).Unmap(), true
	default:
		return netip.Addr{}, false
	}
}

func hasTCPListener(
	endpoint *sk_inet.InetSkEntry,
	sockets []*sk_inet.InetSkEntry,
) bool {
	for _, socket := range sockets {
		if !isTCPSocket(socket) ||
			socket.GetState() != linuxTCPStateListen ||
			socket.GetFamily() != endpoint.GetFamily() ||
			socket.GetNsId() != endpoint.GetNsId() ||
			socket.GetSrcPort() != endpoint.GetSrcPort() ||
			socket.GetDstPort() != 0 {
			continue
		}
		return true
	}
	return false
}

func reserveDualStackTCPPort(forbidden map[uint32]struct{}) (uint32, int, error) {
	var rejected []int
	defer func() {
		for _, fd := range rejected {
			_ = unix.Close(fd)
		}
	}()

	for {
		fd, err := unix.Socket(unix.AF_INET6, unix.SOCK_STREAM|unix.SOCK_CLOEXEC, unix.IPPROTO_TCP)
		if err != nil {
			return 0, -1, err
		}
		if err := unix.SetsockoptInt(fd, unix.IPPROTO_IPV6, unix.IPV6_V6ONLY, 0); err != nil {
			_ = unix.Close(fd)
			return 0, -1, err
		}
		if err := unix.Bind(fd, &unix.SockaddrInet6{}); err != nil {
			_ = unix.Close(fd)
			return 0, -1, err
		}

		boundAddress, err := unix.Getsockname(fd)
		if err != nil {
			_ = unix.Close(fd)
			return 0, -1, err
		}
		address, ok := boundAddress.(*unix.SockaddrInet6)
		if !ok {
			_ = unix.Close(fd)
			return 0, -1, fmt.Errorf("unexpected bound socket address %T", boundAddress)
		}
		port := uint32(address.Port)
		if port == 0 || port > 65535 {
			_ = unix.Close(fd)
			return 0, -1, fmt.Errorf("kernel selected invalid TCP port %d", port)
		}
		if _, exists := forbidden[port]; exists {
			// Keep the bind until selection finishes so port 0 cannot immediately
			// return the same forbidden port.
			rejected = append(rejected, fd)
			continue
		}
		if err := unix.SetsockoptInt(fd, unix.SOL_SOCKET, unix.SO_REUSEADDR, 1); err != nil {
			_ = unix.Close(fd)
			return 0, -1, err
		}
		return port, fd, nil
	}
}

func closeFDs(fds []int) {
	for _, fd := range fds {
		_ = unix.Close(fd)
	}
}

func rewriteCloneConflictingUnixSocketAddress(entry *sk_unix.UnixSkEntry, restoreID uint64) bool {
	if !isBoundAbstractUnixSocket(entry) || isExternalUnixSocket(entry) {
		return false
	}

	input := make([]byte, 8+len(entry.Name))
	binary.BigEndian.PutUint64(input, restoreID)
	copy(input[8:], entry.Name)
	digest := sha256.Sum256(input)
	entry.Name = hex.AppendEncode([]byte("\x00dynamo-"), digest[:])
	return true
}

func isBoundAbstractUnixSocket(entry *sk_unix.UnixSkEntry) bool {
	return entry != nil && len(entry.Name) > 0 && entry.Name[0] == 0
}

func isExternalUnixSocket(entry *sk_unix.UnixSkEntry) bool {
	return entry != nil && entry.GetUflags()&criuUnixSocketUflagExternal != 0
}
