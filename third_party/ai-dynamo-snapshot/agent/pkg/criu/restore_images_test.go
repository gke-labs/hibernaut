// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// Modifications Copyright 2026 Google LLC
// SPDX-License-Identifier: Apache-2.0

package criu

import (
	"bytes"
	"errors"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"testing"

	"github.com/checkpoint-restore/go-criu/v8/crit"
	"github.com/checkpoint-restore/go-criu/v8/crit/images/fdinfo"
	"github.com/checkpoint-restore/go-criu/v8/crit/images/fown"
	"github.com/checkpoint-restore/go-criu/v8/crit/images/mm"
	"github.com/checkpoint-restore/go-criu/v8/crit/images/regfile"
	sk_inet "github.com/checkpoint-restore/go-criu/v8/crit/images/sk-inet"
	sk_opts "github.com/checkpoint-restore/go-criu/v8/crit/images/sk-opts"
	sk_unix "github.com/checkpoint-restore/go-criu/v8/crit/images/sk-unix"
	"github.com/checkpoint-restore/go-criu/v8/crit/images/vma"
	criurpc "github.com/checkpoint-restore/go-criu/v8/rpc"
	"github.com/go-logr/logr/testr"
	"golang.org/x/sys/unix"
	"google.golang.org/protobuf/proto"

	"github.com/ai-dynamo/snapshot/agent/pkg/types"
)

func TestRewriteSocketMetadataRewritesInternalUnixSocketPair(t *testing.T) {
	first := newUnixSocketEntry(1, []byte("\x00first"), 101, unix.SOCK_DGRAM, linuxTCPStateEstablished)
	second := newUnixSocketEntry(2, []byte("\x00second"), 102, unix.SOCK_DGRAM, linuxTCPStateEstablished)
	first.Usk.Peer = proto.Uint32(second.Usk.GetIno())
	second.Usk.Peer = proto.Uint32(first.Usk.GetIno())
	image := &crit.CriuImage{
		Entries: []*crit.CriuEntry{
			{Message: first},
			{Message: second},
		},
	}

	reservationFDs, rewritten, err := rewriteSocketMetadata(image, 987654321)
	if err != nil {
		t.Fatalf("rewrite socket metadata: %v", err)
	}
	closeFDs(reservationFDs)
	if !rewritten {
		t.Fatal("connected abstract UNIX socket pair was not rewritten")
	}
	for i, entry := range []*fdinfo.FileEntry{first, second} {
		if !bytes.HasPrefix(entry.Usk.Name, []byte("\x00dynamo-")) {
			t.Fatalf("endpoint %d address = %q, want Dynamo abstract address", i, entry.Usk.Name)
		}
	}
	if bytes.Equal(first.Usk.Name, second.Usk.Name) {
		t.Fatal("distinct connected UNIX socket addresses were rewritten to the same address")
	}
	if got := first.Usk.GetPeer(); got != second.Usk.GetIno() {
		t.Fatalf("first peer inode = %d, want %d", got, second.Usk.GetIno())
	}
	if got := second.Usk.GetPeer(); got != first.Usk.GetIno() {
		t.Fatalf("second peer inode = %d, want %d", got, first.Usk.GetIno())
	}
}

func TestRewriteSocketMetadataPreservesExternalUnixSocketPeer(t *testing.T) {
	client := newUnixSocketEntry(1, []byte("\x00client"), 101, unix.SOCK_DGRAM, linuxTCPStateEstablished)
	external := newUnixSocketEntry(2, []byte("\x00external"), 4242, unix.SOCK_DGRAM, linuxUnixSocketStateListen)
	client.Usk.Peer = proto.Uint32(external.Usk.GetIno())
	external.Usk.Uflags = proto.Uint32(criuUnixSocketUflagExternal)
	image := &crit.CriuImage{
		Entries: []*crit.CriuEntry{{Message: client}, {Message: external}},
	}

	reservationFDs, rewritten, err := rewriteSocketMetadata(image, 987654321)
	if err != nil {
		t.Fatalf("rewrite socket metadata: %v", err)
	}
	closeFDs(reservationFDs)
	if !rewritten {
		t.Fatal("client address was not rewritten")
	}
	if !bytes.HasPrefix(client.Usk.Name, []byte("\x00dynamo-")) {
		t.Fatalf("client address = %q, want Dynamo abstract address", client.Usk.Name)
	}
	if got, want := external.Usk.Name, []byte("\x00external"); !bytes.Equal(got, want) {
		t.Fatalf("external address = %q, want %q", got, want)
	}
}

func TestRewriteSocketMetadataRejectsMissingUnixSocketPeer(t *testing.T) {
	entry := newUnixSocketEntry(1, []byte("\x00client"), 101, unix.SOCK_DGRAM, linuxTCPStateEstablished)
	entry.Usk.Peer = proto.Uint32(4242)
	image := &crit.CriuImage{Entries: []*crit.CriuEntry{{Message: entry}}}

	reservationFDs, rewritten, err := rewriteSocketMetadata(image, 987654321)
	if err == nil || !strings.Contains(err.Error(), "unresolved peer inode 4242") {
		t.Fatalf("rewrite socket metadata error = %v", err)
	}
	if rewritten || reservationFDs != nil {
		t.Fatalf("rewrite result = (%v, %v), want no reservations or rewrite", reservationFDs, rewritten)
	}
}

func TestRewriteSocketMetadataRejectsMissingUnixSocketInode(t *testing.T) {
	entry := newUnixSocketEntry(1, []byte("\x00client"), 101, unix.SOCK_DGRAM, linuxTCPStateEstablished)
	entry.Usk.Ino = nil

	_, _, err := rewriteSocketMetadata(&crit.CriuImage{
		Entries: []*crit.CriuEntry{{Message: entry}},
	}, 987654321)
	if err == nil || !strings.Contains(err.Error(), "missing inode metadata") {
		t.Fatalf("rewrite socket metadata error = %v", err)
	}
}

func TestRewriteCloneConflictingUnixSocketAddressSkipsUnbound(t *testing.T) {
	entry := newUnixSocketEntry(1, nil, 101, unix.SOCK_DGRAM, linuxUnixSocketStateClose)
	if rewriteCloneConflictingUnixSocketAddress(entry.Usk, 987654321) {
		t.Fatal("empty address must not be rewritten")
	}

	entry.Usk.Name = []byte{0}
	if !rewriteCloneConflictingUnixSocketAddress(entry.Usk, 987654321) {
		t.Fatal("bound bare-NUL abstract address was not rewritten")
	}
}

func TestPrepareRestoreImageDirRewritesObservedSocketTopology(t *testing.T) {
	checkpointPath := t.TempDir()
	entries := observedSocketTopology()
	canonical := writeFilesImage(t, checkpointPath, entries)

	mounter := &capturingFilesImageMounter{}
	imageDir, cleanup, err := prepareRestoreImageDirForRestoreIDWithMount(
		checkpointPath,
		987654321,
		t.TempDir(),
		mounter.mount,
	)
	if err != nil {
		t.Fatalf("prepare restore image directory: %v", err)
	}
	if imageDir != checkpointPath {
		t.Fatalf("image directory = %q, want checkpoint %q", imageDir, checkpointPath)
	}

	capturedImages := mounter.capturedImages()
	if len(capturedImages) != 1 {
		t.Fatalf("captured files images = %d, want 1", len(capturedImages))
	}
	restored := decodeFilesImageEntries(t, capturedImages[0])
	if got := restored[0].Usk.Name; !bytes.HasPrefix(got, []byte("\x00dynamo-")) {
		t.Fatalf("CUDA listener address = %q, want Dynamo abstract address", got)
	}
	for _, index := range []int{2, 3} {
		if got := restored[index].Usk.Name; !bytes.HasPrefix(got, []byte("\x00dynamo-")) {
			t.Fatalf("abstract datagram address %d = %q, want Dynamo abstract address", index, got)
		}
	}
	if bytes.Equal(restored[2].Usk.Name, restored[3].Usk.Name) {
		t.Fatal("distinct NCCL datagram addresses were rewritten to the same address")
	}
	clientPort := restored[5].Isk.GetSrcPort()
	if clientPort == entries[5].Isk.GetSrcPort() {
		t.Fatalf("TCP client port was not rewritten")
	}
	if got := restored[6].Isk.GetDstPort(); got != clientPort {
		t.Fatalf("TCP server peer port = %d, want %d", got, clientPort)
	}
	dualStackClientPort := restored[9].Isk.GetSrcPort()
	if dualStackClientPort == entries[9].Isk.GetSrcPort() {
		t.Fatalf("dual-stack TCP client port was not rewritten")
	}
	if got := restored[10].Isk.GetDstPort(); got != dualStackClientPort {
		t.Fatalf("dual-stack TCP server peer port = %d, want %d", got, dualStackClientPort)
	}
	if outbound := restored[7].Isk; outbound.GetState() != linuxTCPStateClose ||
		outbound.GetSrcPort() != 0 ||
		outbound.GetDstPort() != 0 {
		t.Fatalf("outbound TCP socket was not disconnected: %v", outbound)
	}
	for i, original := range entries {
		want := proto.Clone(original).(*fdinfo.FileEntry)
		switch i {
		case 0:
			want.Usk.Name = restored[i].Usk.Name
		case 2, 3:
			want.Usk.Name = restored[i].Usk.Name
		case 5:
			want.Isk.SrcPort = proto.Uint32(clientPort)
		case 6:
			want.Isk.DstPort = proto.Uint32(clientPort)
		case 7:
			want.Isk.State = proto.Uint32(linuxTCPStateClose)
			want.Isk.SrcPort = proto.Uint32(0)
			want.Isk.DstPort = proto.Uint32(0)
			clear(want.Isk.SrcAddr)
			clear(want.Isk.DstAddr)
		case 9:
			want.Isk.SrcPort = proto.Uint32(dualStackClientPort)
		case 10:
			want.Isk.DstPort = proto.Uint32(dualStackClientPort)
		}
		if !proto.Equal(restored[i], want) {
			t.Errorf("restore entry %d changed unexpectedly:\n got: %v\nwant: %v", i, restored[i], want)
		}
	}

	gotCanonical, err := os.ReadFile(filepath.Join(checkpointPath, filesImageFilename))
	if err != nil {
		t.Fatalf("read canonical image: %v", err)
	}
	if !bytes.Equal(gotCanonical, canonical) {
		t.Fatal("canonical files.img was modified")
	}
	if err := cleanup(); err != nil {
		t.Fatalf("cleanup restore image directory: %v", err)
	}
	if err := cleanup(); err != nil {
		t.Fatalf("second cleanup restore image directory: %v", err)
	}
	if mounter.cleanupCalls != 1 {
		t.Fatalf("mount cleanup calls = %d, want 1", mounter.cleanupCalls)
	}
}

func TestPrepareRestoreImageDirWithoutRewritesUsesCheckpointDirectly(t *testing.T) {
	checkpointPath := t.TempDir()
	writeFilesImage(t, checkpointPath, []*fdinfo.FileEntry{
		newUnixSocketEntry(1, []byte("/tmp/non-conflicting.sock\x00"), 101, unix.SOCK_STREAM, linuxUnixSocketStateListen),
	})
	mounter := &capturingFilesImageMounter{}

	imageDir, cleanup, err := prepareRestoreImageDirForRestoreIDWithMount(
		checkpointPath,
		987654321,
		t.TempDir(),
		mounter.mount,
	)
	if err != nil {
		t.Fatalf("prepare restore image directory: %v", err)
	}
	if imageDir != checkpointPath {
		t.Fatalf("image directory = %q, want original checkpoint %q", imageDir, checkpointPath)
	}
	if err := cleanup(); err != nil {
		t.Fatalf("cleanup no-op image view: %v", err)
	}
	if len(mounter.capturedImages()) != 0 {
		t.Fatalf("mounted replacement images = %d, want 0", len(mounter.capturedImages()))
	}
}

func TestDecodeFilesImageRejectsSymlink(t *testing.T) {
	checkpointPath := t.TempDir()
	realCheckpointPath := t.TempDir()
	writeFilesImage(t, realCheckpointPath, []*fdinfo.FileEntry{
		newUnixSocketEntry(1, []byte("/tmp/socket\x00"), 101, unix.SOCK_STREAM, linuxUnixSocketStateListen),
	})
	if err := os.Symlink(
		filepath.Join(realCheckpointPath, filesImageFilename),
		filepath.Join(checkpointPath, filesImageFilename),
	); err != nil {
		t.Fatal(err)
	}
	if _, err := decodeFilesImage(checkpointPath); err == nil {
		t.Fatal("expected files.img symlink to be rejected")
	}
}

func TestRewriteSocketMetadataRejectsUnexpectedEntryTypes(t *testing.T) {
	image := &crit.CriuImage{
		Entries: []*crit.CriuEntry{{Message: &sk_unix.UnixSkEntry{}}},
	}
	reservationFDs, rewritten, err := rewriteSocketMetadata(image, 987654321)
	if err == nil || !strings.Contains(err.Error(), "unexpected files.img entry 0 type") {
		t.Fatalf("rewrite socket metadata error = %v", err)
	}
	if rewritten || reservationFDs != nil {
		t.Fatalf("rewrite result = (%v, %v), want no reservations or rewrite", reservationFDs, rewritten)
	}
}

func TestPrepareRestoreImageDirConcurrentRewriteMetadataIsIndependent(t *testing.T) {
	checkpointPath := t.TempDir()
	writeFilesImage(t, checkpointPath, observedSocketTopology())

	type result struct {
		path    string
		cleanup func() error
		err     error
	}
	mounter := &capturingFilesImageMounter{}
	results := make(chan result, 2)
	var wait sync.WaitGroup
	for _, restoreID := range []uint64{111, 222} {
		wait.Add(1)
		go func() {
			defer wait.Done()
			path, cleanup, err := prepareRestoreImageDirForRestoreIDWithMount(
				checkpointPath,
				restoreID,
				t.TempDir(),
				mounter.mount,
			)
			results <- result{path: path, cleanup: cleanup, err: err}
		}()
	}
	wait.Wait()
	close(results)

	for result := range results {
		if result.err != nil {
			t.Fatalf("prepare restore image directory: %v", result.err)
		}
		cleanup := result.cleanup
		t.Cleanup(func() {
			if err := cleanup(); err != nil {
				t.Errorf("cleanup restore image directory: %v", err)
			}
		})
		if result.path != checkpointPath {
			t.Fatalf("image directory = %q, want checkpoint %q", result.path, checkpointPath)
		}
	}

	addresses := make(map[string]struct{})
	ports := make(map[uint32]struct{})
	for _, capturedImage := range mounter.capturedImages() {
		entries := decodeFilesImageEntries(t, capturedImage)
		addresses[string(entries[0].Usk.Name)] = struct{}{}
		ports[entries[5].Isk.GetSrcPort()] = struct{}{}
	}
	if len(addresses) != 2 {
		t.Fatalf("concurrent restores used %d CUDA socket addresses, want 2", len(addresses))
	}
	if len(ports) != 2 {
		t.Fatalf("concurrent restores used %d TCP client ports, want 2", len(ports))
	}
}

type capturingFilesImageMounter struct {
	mu sync.Mutex

	images       [][]byte
	cleanupCalls int
}

func (m *capturingFilesImageMounter) mount(
	_ string,
	replacementFilesImagePath string,
) (func() error, error) {
	data, err := os.ReadFile(replacementFilesImagePath)
	if err != nil {
		return nil, err
	}
	m.mu.Lock()
	m.images = append(m.images, data)
	m.mu.Unlock()
	cleanup := func() error {
		m.mu.Lock()
		defer m.mu.Unlock()
		m.cleanupCalls++
		return nil
	}
	return cleanup, nil
}

func (m *capturingFilesImageMounter) capturedImages() [][]byte {
	m.mu.Lock()
	defer m.mu.Unlock()
	return append([][]byte(nil), m.images...)
}

func observedSocketTopology() []*fdinfo.FileEntry {
	wildcard := []uint32{0, 0, 0, 0}
	podAddress := []uint32{0, 0, 0xffff0000, 0x0100007f}
	podIPv4Address := []uint32{0x0100007f}
	remoteIPv4Address := []uint32{0x66d95434}
	listener := newTCPSocketEntry(5, 105, 52103, 0, linuxTCPStateListen, wildcard, wildcard)
	client := newTCPSocketEntry(6, 106, 46730, 52103, linuxTCPStateEstablished, podAddress, podAddress)
	server := newTCPSocketEntry(7, 107, 52103, 46730, linuxTCPStateEstablished, podAddress, podAddress)
	outbound := newTCPSocketEntry(8, 108, 45336, 443, linuxTCPStateEstablished, podIPv4Address, remoteIPv4Address)
	outbound.Isk.Family = proto.Uint32(unix.AF_INET)
	outbound.Isk.V6Only = nil
	dualStackListener := newTCPSocketEntry(9, 109, 53103, 0, linuxTCPStateListen, wildcard, wildcard)
	dualStackClient := newTCPSocketEntry(10, 110, 47730, 53103, linuxTCPStateEstablished, podIPv4Address, podIPv4Address)
	dualStackClient.Isk.Family = proto.Uint32(unix.AF_INET)
	dualStackClient.Isk.V6Only = nil
	dualStackServer := newTCPSocketEntry(11, 111, 53103, 47730, linuxTCPStateEstablished, podAddress, podAddress)
	return []*fdinfo.FileEntry{
		newUnixSocketEntry(1, []byte("\x00cuda-uvmfd-4026554902-1195\x00"), 101, unix.SOCK_SEQPACKET, linuxUnixSocketStateListen),
		newUnixSocketEntry(2, []byte("/tmp/4c85f2c6-ea0e-45cb-b7ee-fd519aba82d0\x00"), 102, unix.SOCK_STREAM, linuxUnixSocketStateListen),
		newUnixSocketEntry(3, paddedUnixSocketName("\x00tmp/nccl-socket-2-fe65a3cdb8ee726d"), 103, unix.SOCK_DGRAM, linuxUnixSocketStateClose),
		newUnixSocketEntry(4, []byte("\x00e587b"), 104, unix.SOCK_DGRAM, linuxUnixSocketStateClose),
		listener,
		client,
		server,
		outbound,
		dualStackListener,
		dualStackClient,
		dualStackServer,
	}
}

func paddedUnixSocketName(name string) []byte {
	result := make([]byte, 108)
	copy(result, name)
	return result
}

func newUnixSocketEntry(id uint32, name []byte, inode uint32, socketType int, state uint32) *fdinfo.FileEntry {
	zero32 := uint32(0)
	zero64 := uint64(0)
	return &fdinfo.FileEntry{
		Type: fdinfo.FdTypes_UNIXSK.Enum(),
		Id:   proto.Uint32(id),
		Usk: &sk_unix.UnixSkEntry{
			Id:      proto.Uint32(id),
			Ino:     proto.Uint32(inode),
			Type:    proto.Uint32(uint32(socketType)),
			State:   proto.Uint32(state),
			Flags:   &zero32,
			Uflags:  &zero32,
			Backlog: &zero32,
			Peer:    &zero32,
			Fown: &fown.FownEntry{
				Uid:     &zero32,
				Euid:    &zero32,
				Signum:  &zero32,
				PidType: &zero32,
				Pid:     &zero32,
			},
			Opts: &sk_opts.SkOptsEntry{
				SoSndbuf:     &zero32,
				SoRcvbuf:     &zero32,
				SoSndTmoSec:  &zero64,
				SoSndTmoUsec: &zero64,
				SoRcvTmoSec:  &zero64,
				SoRcvTmoUsec: &zero64,
			},
			Name: name,
			NsId: proto.Uint32(9),
		},
	}
}

func newTCPSocketEntry(
	id, inode, srcPort, dstPort, state uint32,
	srcAddr, dstAddr []uint32,
) *fdinfo.FileEntry {
	socketMetadata := newUnixSocketEntry(id, nil, inode, unix.SOCK_STREAM, state).Usk
	return &fdinfo.FileEntry{
		Type: fdinfo.FdTypes_INETSK.Enum(),
		Id:   proto.Uint32(id),
		Isk: &sk_inet.InetSkEntry{
			Id:      proto.Uint32(id),
			Ino:     proto.Uint32(inode),
			Family:  proto.Uint32(unix.AF_INET6),
			Type:    proto.Uint32(unix.SOCK_STREAM),
			Proto:   proto.Uint32(unix.IPPROTO_TCP),
			State:   proto.Uint32(state),
			SrcPort: proto.Uint32(srcPort),
			DstPort: proto.Uint32(dstPort),
			SrcAddr: srcAddr,
			DstAddr: dstAddr,
			Flags:   socketMetadata.Flags,
			Backlog: socketMetadata.Backlog,
			Fown:    socketMetadata.Fown,
			Opts:    socketMetadata.Opts,
			V6Only:  proto.Bool(false),
			NsId:    proto.Uint32(9),
		},
	}
}

func writeFilesImage(t *testing.T, dir string, entries []*fdinfo.FileEntry) []byte {
	t.Helper()
	file, err := os.Create(filepath.Join(dir, filesImageFilename))
	if err != nil {
		t.Fatalf("create files image: %v", err)
	}
	imageEntries := make([]*crit.CriuEntry, len(entries))
	for i, entry := range entries {
		imageEntries[i] = &crit.CriuEntry{Message: entry}
	}
	image := &crit.CriuImage{
		Magic:     "FILES",
		Entries:   imageEntries,
		EntryType: &fdinfo.FileEntry{},
	}
	if err := crit.New(nil, file, "", false, false).Encode(image); err != nil {
		_ = file.Close()
		t.Fatalf("encode files image: %v", err)
	}
	if err := file.Close(); err != nil {
		t.Fatalf("close files image: %v", err)
	}
	data, err := os.ReadFile(file.Name())
	if err != nil {
		t.Fatalf("read files image: %v", err)
	}
	return data
}

func decodeFilesImageEntries(t *testing.T, data []byte) []*fdinfo.FileEntry {
	t.Helper()
	path := filepath.Join(t.TempDir(), filesImageFilename)
	if err := os.WriteFile(path, data, 0600); err != nil {
		t.Fatalf("write captured files image: %v", err)
	}
	file, err := os.Open(path)
	if err != nil {
		t.Fatalf("open captured files image: %v", err)
	}
	defer func() {
		if err := file.Close(); err != nil {
			t.Errorf("close captured files image: %v", err)
		}
	}()
	image, err := crit.New(file, nil, "", false, false).Decode(&fdinfo.FileEntry{})
	if err != nil {
		t.Fatalf("decode files image: %v", err)
	}
	entries := make([]*fdinfo.FileEntry, len(image.Entries))
	for i, entry := range image.Entries {
		entries[i] = entry.Message.(*fdinfo.FileEntry)
	}
	return entries
}

func TestPrepareRestoreImageDirRewritesOPathExeUsingExistingReadableEntry(t *testing.T) {
	checkpointPath := t.TempDir()
	buildIDDaemon := []uint32{2208648080, 942653457, 3654452568, 1654880169, 108921172}
	buildIDSupervisor := []uint32{1165107961, 3562334166, 2025058920, 3760247640, 1055935857}

	canonicalFiles := writeFilesImage(t, checkpointPath, []*fdinfo.FileEntry{
		newTestRegFileEntryWithFlags(1, 0, 3317, "/usr/bin/python3.12", []uint32{111, 222}),
		newTestRegFileEntryWithFlags(0x41, 0, 3317, "/usr/sbin/worker-daemon", buildIDDaemon),
		newTestRegFileEntryWithFlags(0x7f, uint32(unix.O_PATH), 3317, "/usr/sbin/worker-daemon", buildIDDaemon),
		newTestRegFileEntryWithFlags(0x96, 0, 3317, "/usr/sbin/task-supervisor", buildIDSupervisor),
		newTestRegFileEntryWithFlags(0x9e, uint32(unix.O_PATH), 3317, "/usr/sbin/task-supervisor", buildIDSupervisor),
	})
	canonicalMM40 := writeMMImage(t, checkpointPath, "mm-40.img", 0x7f, []uint64{0x41})
	canonicalMM83 := writeMMImage(t, checkpointPath, "mm-83.img", 0x9e, []uint64{0x96})
	canonicalMM92 := writeMMImage(t, checkpointPath, "mm-92.img", 1, []uint64{1})

	mounter := &capturingImageMapMounter{}
	imageDir, cleanup, err := prepareRestoreImageDirForRestoreIDWithImageMount(
		checkpointPath,
		987654321,
		t.TempDir(),
		mounter.mount,
	)
	if err != nil {
		t.Fatalf("prepare restore image directory: %v", err)
	}
	if imageDir != checkpointPath {
		t.Fatalf("image directory = %q, want %q", imageDir, checkpointPath)
	}

	captured := mounter.capturedMap()
	if _, filesMounted := captured[filesImageFilename]; filesMounted {
		t.Fatalf("files.img was unexpectedly rewritten when readable VMA entries already existed")
	}
	if _, pyMounted := captured["mm-92.img"]; pyMounted {
		t.Fatalf("mm-92.img was unexpectedly rewritten when exe_file_id was already readable")
	}
	if len(captured) != 2 {
		t.Fatalf("mounted replacement images = %d, want 2 (mm-40.img and mm-83.img)", len(captured))
	}

	mm40 := decodeMMImageEntry(t, captured["mm-40.img"])
	if got := mm40.GetExeFileId(); got != 0x41 {
		t.Fatalf("mm-40.img exe_file_id = 0x%x, want 0x41", got)
	}
	mm83 := decodeMMImageEntry(t, captured["mm-83.img"])
	if got := mm83.GetExeFileId(); got != 0x96 {
		t.Fatalf("mm-83.img exe_file_id = 0x%x, want 0x96", got)
	}

	for name, wantBytes := range map[string][]byte{
		filesImageFilename: canonicalFiles,
		"mm-40.img":        canonicalMM40,
		"mm-83.img":        canonicalMM83,
		"mm-92.img":        canonicalMM92,
	} {
		gotBytes, err := os.ReadFile(filepath.Join(checkpointPath, name))
		if err != nil {
			t.Fatalf("read canonical %s: %v", name, err)
		}
		if !bytes.Equal(gotBytes, wantBytes) {
			t.Fatalf("canonical %s on disk was modified", name)
		}
	}

	if err := cleanup(); err != nil {
		t.Fatalf("cleanup restore image directory: %v", err)
	}
	if len(mounter.unmounted) != 2 || mounter.unmounted[0] != "mm-83.img" || mounter.unmounted[1] != "mm-40.img" {
		t.Fatalf("unmounted order = %v, want [mm-83.img mm-40.img]", mounter.unmounted)
	}
}

func TestPrepareRestoreImageDirClonesOPathExeWhenNoReadableEntryExists(t *testing.T) {
	checkpointPath := t.TempDir()
	buildID := []uint32{2208648080, 942653457}
	opathEntry := newTestRegFileEntryWithFlags(0x7f, uint32(unix.O_PATH|unix.O_LARGEFILE), 3317, "/usr/sbin/worker-daemon", buildID)
	opathEntry.Reg.Pos = proto.Uint64(4096)

	writeFilesImage(t, checkpointPath, []*fdinfo.FileEntry{opathEntry})
	writeMMImage(t, checkpointPath, "mm-40.img", 0x7f, nil)

	mounter := &capturingImageMapMounter{}
	_, cleanup, err := prepareRestoreImageDirForRestoreIDWithImageMount(
		checkpointPath,
		987654321,
		t.TempDir(),
		mounter.mount,
	)
	if err != nil {
		t.Fatalf("prepare restore image directory: %v", err)
	}
	defer func() {
		if err := cleanup(); err != nil {
			t.Errorf("cleanup: %v", err)
		}
	}()

	captured := mounter.capturedMap()
	if len(captured) != 2 {
		t.Fatalf("mounted replacement images = %d, want 2 (files.img and mm-40.img)", len(captured))
	}

	filesEntries := decodeFilesImageEntries(t, captured[filesImageFilename])
	if len(filesEntries) != 2 {
		t.Fatalf("files.img entries = %d, want 2", len(filesEntries))
	}
	// Original O_PATH entry must remain intact for open FD restoration in fdinfo-*.img.
	if got := filesEntries[0].Reg.GetFlags(); got != uint32(unix.O_PATH|unix.O_LARGEFILE) {
		t.Fatalf("original O_PATH regfile flags = 0x%x, want 0x%x", got, uint32(unix.O_PATH|unix.O_LARGEFILE))
	}
	cloned := filesEntries[1].Reg
	if cloned.GetId() != 0x80 {
		t.Fatalf("cloned regfile id = 0x%x, want 0x80", cloned.GetId())
	}
	if cloned.GetFlags() != uint32(unix.O_LARGEFILE) {
		t.Fatalf("cloned regfile flags = 0x%x, want 0x%x (O_PATH stripped)", cloned.GetFlags(), uint32(unix.O_LARGEFILE))
	}
	if cloned.GetPos() != 0 {
		t.Fatalf("cloned regfile pos = %d, want 0", cloned.GetPos())
	}
	if cloned.GetName() != "/usr/sbin/worker-daemon" || cloned.GetMntId() != 3317 {
		t.Fatalf("cloned regfile = (%q, mnt=%d), want (/usr/sbin/worker-daemon, 3317)", cloned.GetName(), cloned.GetMntId())
	}

	mm40 := decodeMMImageEntry(t, captured["mm-40.img"])
	if got := mm40.GetExeFileId(); got != 0x80 {
		t.Fatalf("mm-40.img exe_file_id = 0x%x, want 0x80", got)
	}
}

type capturingImageMapMounter struct {
	mu        sync.Mutex
	images    map[string][]byte
	unmounted []string
}

func (m *capturingImageMapMounter) mount(
	_ string,
	imageFilename string,
	replacementPath string,
) (func() error, error) {
	data, err := os.ReadFile(replacementPath)
	if err != nil {
		return nil, err
	}
	m.mu.Lock()
	if m.images == nil {
		m.images = make(map[string][]byte)
	}
	m.images[imageFilename] = data
	m.mu.Unlock()
	return func() error {
		m.mu.Lock()
		defer m.mu.Unlock()
		m.unmounted = append(m.unmounted, imageFilename)
		return nil
	}, nil
}

func (m *capturingImageMapMounter) capturedMap() map[string][]byte {
	m.mu.Lock()
	defer m.mu.Unlock()
	out := make(map[string][]byte, len(m.images))
	for k, v := range m.images {
		out[k] = v
	}
	return out
}

func newTestRegFileEntryWithFlags(id, flags uint32, mntID int32, name string, buildID []uint32) *fdinfo.FileEntry {
	zero32 := uint32(0)
	zero64 := uint64(0)
	return &fdinfo.FileEntry{
		Type: fdinfo.FdTypes_REG.Enum(),
		Id:   proto.Uint32(id),
		Reg: &regfile.RegFileEntry{
			Id:      proto.Uint32(id),
			Flags:   proto.Uint32(flags),
			Pos:     &zero64,
			MntId:   proto.Int32(mntID),
			Name:    proto.String(name),
			Size:    proto.Uint64(237208),
			Mode:    proto.Uint32(0o100755),
			BuildId: buildID,
			Fown: &fown.FownEntry{
				Uid:     &zero32,
				Euid:    &zero32,
				Signum:  &zero32,
				PidType: &zero32,
				Pid:     &zero32,
			},
		},
	}
}

func writeMMImage(t *testing.T, dir, filename string, exeFileID uint32, vmaShmIDs []uint64) []byte {
	t.Helper()
	var vmas []*vma.VmaEntry
	for i, shmid := range vmaShmIDs {
		start := uint64(0x50000000 + i*0x10000)
		end := start + 0x4000
		vmas = append(vmas, &vma.VmaEntry{
			Start:  proto.Uint64(start),
			End:    proto.Uint64(end),
			Pgoff:  proto.Uint64(0),
			Shmid:  proto.Uint64(shmid),
			Prot:   proto.Uint32(5),
			Flags:  proto.Uint32(2),
			Status: proto.Uint32(0x40041),
			Fd:     proto.Int64(-1),
		})
	}
	zero64 := uint64(0)
	entry := &mm.MmEntry{
		MmStartCode:  &zero64,
		MmEndCode:    &zero64,
		MmStartData:  &zero64,
		MmEndData:    &zero64,
		MmStartStack: &zero64,
		MmStartBrk:   &zero64,
		MmBrk:        &zero64,
		MmArgStart:   &zero64,
		MmArgEnd:     &zero64,
		MmEnvStart:   &zero64,
		MmEnvEnd:     &zero64,
		ExeFileId:    proto.Uint32(exeFileID),
		Vmas:         vmas,
	}
	path := filepath.Join(dir, filename)
	file, err := os.Create(path)
	if err != nil {
		t.Fatalf("create %s: %v", filename, err)
	}
	image := &crit.CriuImage{
		Magic:     "MM",
		Entries:   []*crit.CriuEntry{{Message: entry}},
		EntryType: &mm.MmEntry{},
	}
	if err := crit.New(nil, file, "", false, false).Encode(image); err != nil {
		_ = file.Close()
		t.Fatalf("encode %s: %v", filename, err)
	}
	if err := file.Close(); err != nil {
		t.Fatalf("close %s: %v", filename, err)
	}
	data, err := os.ReadFile(path)
	if err != nil {
		t.Fatalf("read %s: %v", filename, err)
	}
	return data
}

func decodeMMImageEntry(t *testing.T, data []byte) *mm.MmEntry {
	t.Helper()
	path := filepath.Join(t.TempDir(), "mm-1.img")
	if err := os.WriteFile(path, data, 0o600); err != nil {
		t.Fatalf("write captured mm image: %v", err)
	}
	file, err := os.Open(path)
	if err != nil {
		t.Fatalf("open captured mm image: %v", err)
	}
	defer func() {
		if err := file.Close(); err != nil {
			t.Errorf("close captured mm image: %v", err)
		}
	}()
	image, err := crit.New(file, nil, "", false, false).Decode(&mm.MmEntry{})
	if err != nil {
		t.Fatalf("decode mm image: %v", err)
	}
	if len(image.Entries) != 1 {
		t.Fatalf("mm image entries = %d, want 1", len(image.Entries))
	}
	return image.Entries[0].Message.(*mm.MmEntry)
}

func TestPrepareRestoreImageDirRealSnap16Fixture(t *testing.T) {
	fixtureDir := os.Getenv("SNAP16_FIXTURE_DIR")
	if fixtureDir == "" {
		t.Skip("set SNAP16_FIXTURE_DIR to run against a real O_PATH exe checkpoint fixture")
	}
	workCopy := t.TempDir()
	entries, err := os.ReadDir(fixtureDir)
	if err != nil {
		t.Fatalf("read fixture dir: %v", err)
	}
	for _, entry := range entries {
		if entry.IsDir() {
			continue
		}
		data, err := os.ReadFile(filepath.Join(fixtureDir, entry.Name()))
		if err != nil {
			t.Fatalf("read %s: %v", entry.Name(), err)
		}
		if err := os.WriteFile(filepath.Join(workCopy, entry.Name()), data, 0o600); err != nil {
			t.Fatalf("write %s: %v", entry.Name(), err)
		}
	}

	mounter := &capturingImageMapMounter{}
	_, cleanup, err := prepareRestoreImageDirForRestoreIDWithImageMount(
		workCopy,
		424242,
		t.TempDir(),
		mounter.mount,
	)
	if err != nil {
		t.Fatalf("prepare restore image directory on snap16: %v", err)
	}
	defer func() {
		if err := cleanup(); err != nil {
			t.Errorf("cleanup: %v", err)
		}
	}()

	captured := mounter.capturedMap()
	for _, mmName := range []string{"mm-40.img", "mm-83.img"} {
		raw, ok := captured[mmName]
		if !ok {
			t.Fatalf("expected %s to be rewritten and mounted, got keys %v", mmName, len(captured))
		}
		entry := decodeMMImageEntry(t, raw)
		t.Logf("%s rewritten exe_file_id = 0x%x (%d)", mmName, entry.GetExeFileId(), entry.GetExeFileId())
	}
	if got := decodeMMImageEntry(t, captured["mm-40.img"]).GetExeFileId(); got != 0x41 {
		t.Fatalf("snap16 mm-40.img exe_file_id = 0x%x, want 0x41", got)
	}
	if got := decodeMMImageEntry(t, captured["mm-83.img"]).GetExeFileId(); got != 0x96 {
		t.Fatalf("snap16 mm-83.img exe_file_id = 0x%x, want 0x96", got)
	}
}

func TestExecuteRestoreAutoDedupFallbackChecksMemAvailable(t *testing.T) {
	origMeminfo := procMeminfoPath
	origPreparePages := prepareWritablePageImagesFunc
	t.Cleanup(func() {
		procMeminfoPath = origMeminfo
		prepareWritablePageImagesFunc = origPreparePages
	})

	checkpointDir := t.TempDir()
	writeFilesImage(t, checkpointDir, []*fdinfo.FileEntry{
		newUnixSocketEntry(1, []byte("/tmp/non-conflicting.sock\x00"), 101, unix.SOCK_STREAM, linuxUnixSocketStateListen),
	})
	// Create two pages-*.img files totaling 8 MiB.
	if err := os.WriteFile(filepath.Join(checkpointDir, "pages-1.img"), make([]byte, 5*1024*1024), 0o600); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(checkpointDir, "pages-2.img"), make([]byte, 3*1024*1024), 0o600); err != nil {
		t.Fatal(err)
	}

	prepareWritablePageImagesFunc = func(string) (func() error, error) {
		return nil, errors.New("operation not permitted")
	}

	t.Run("insufficient MemAvailable fails fast before invoking CRIU", func(t *testing.T) {
		meminfo := filepath.Join(t.TempDir(), "meminfo")
		// 4096 kB = 4 MiB < 8 MiB pages-*.img total.
		if err := os.WriteFile(meminfo, []byte("MemTotal:       16384 kB\nMemAvailable:    4096 kB\n"), 0o644); err != nil {
			t.Fatal(err)
		}
		procMeminfoPath = meminfo

		workDir := t.TempDir()
		m := &types.CheckpointManifest{
			CRIUDump: types.CRIUDumpManifest{
				CRIU: types.CRIUSettings{WorkDir: workDir},
			},
		}
		opts := &criurpc.CriuOpts{AutoDedup: proto.Bool(true)}
		_, _, _, _, err := ExecuteRestore(opts, m, checkpointDir, t.TempDir(), nil, testr.New(t))
		if err == nil || !strings.Contains(err.Error(), "cannot continue CRIU restore without --auto-dedup") || !strings.Contains(err.Error(), "MemAvailable") {
			t.Fatalf("ExecuteRestore() error = %v, want fast-fail MemAvailable OOM guard error", err)
		}
	})

	t.Run("sufficient MemAvailable clears AutoDedup and continues to bundle check", func(t *testing.T) {
		meminfo := filepath.Join(t.TempDir(), "meminfo")
		// 32768 kB = 32 MiB > 8 MiB pages-*.img total.
		if err := os.WriteFile(meminfo, []byte("MemTotal:       65536 kB\nMemAvailable:   32768 kB\n"), 0o644); err != nil {
			t.Fatal(err)
		}
		procMeminfoPath = meminfo

		workDir := t.TempDir()
		// Plant a symlink at criu-restore.conf to also verify non-symlink-following replacement and cleanup.
		protectedTarget := filepath.Join(t.TempDir(), "protected.txt")
		if err := os.WriteFile(protectedTarget, []byte("keep-intact"), 0o600); err != nil {
			t.Fatal(err)
		}
		if err := os.Symlink(protectedTarget, filepath.Join(workDir, "criu-restore.conf")); err != nil {
			t.Fatal(err)
		}

		m := &types.CheckpointManifest{
			CRIUDump: types.CRIUDumpManifest{
				CRIU: types.CRIUSettings{WorkDir: workDir},
			},
		}
		opts := &criurpc.CriuOpts{AutoDedup: proto.Bool(true)}
		emptyBundle := t.TempDir()
		_, _, _, _, err := ExecuteRestore(opts, m, checkpointDir, emptyBundle, nil, testr.New(t))
		if err == nil || !strings.Contains(err.Error(), "criu binary not found in injected bundle") {
			t.Fatalf("ExecuteRestore() error = %v, want progression past AutoDedup check to bundledCRIUPath", err)
		}
		if opts.GetAutoDedup() {
			t.Fatal("expected AutoDedup to be disabled after writable remount fallback with ample MemAvailable")
		}
		gotProtected, err := os.ReadFile(protectedTarget)
		if err != nil || string(gotProtected) != "keep-intact" {
			t.Fatalf("protected symlink target modified: %q (%v)", gotProtected, err)
		}
		// ExecuteRestore uses a sealed memfd for criu-restore.conf and never
		// touches or creates files inside container-writable workDir.
		info, err := os.Lstat(filepath.Join(workDir, "criu-restore.conf"))
		if err != nil || info.Mode()&os.ModeSymlink == 0 {
			t.Fatalf("expected planted symlink in workDir to never be opened or replaced, got info=%v err=%v", info, err)
		}
	})

	t.Run("unreadable meminfo fails closed instead of risking host OOM", func(t *testing.T) {
		procMeminfoPath = filepath.Join(t.TempDir(), "missing-meminfo")
		workDir := t.TempDir()
		m := &types.CheckpointManifest{
			CRIUDump: types.CRIUDumpManifest{
				CRIU: types.CRIUSettings{WorkDir: workDir},
			},
		}
		opts := &criurpc.CriuOpts{AutoDedup: proto.Bool(true)}
		_, _, _, _, err := ExecuteRestore(opts, m, checkpointDir, t.TempDir(), nil, testr.New(t))
		if err == nil || !strings.Contains(err.Error(), "cannot continue CRIU restore without --auto-dedup") {
			t.Fatalf("ExecuteRestore() error = %v, want fail-closed unreadable meminfo error", err)
		}
	})
}

func TestRewriteSocketMetadataDisconnectsUnpairedNonEstablishedTCP(t *testing.T) {
	transientStates := []struct {
		name  string
		state uint32
	}{
		{"SYN_SENT", linuxTCPStateSynSent},
		{"FIN_WAIT1", linuxTCPStateFinWait1},
		{"FIN_WAIT2", linuxTCPStateFinWait2},
		{"CLOSE_WAIT", linuxTCPStateCloseWait},
		{"LAST_ACK", linuxTCPStateLastAck},
		{"CLOSING", linuxTCPStateClosing},
	}

	for _, tc := range transientStates {
		t.Run("unpaired_"+tc.name, func(t *testing.T) {
			v4 := newTCPSocketEntry(1, 101, 41000, 443, tc.state, []uint32{0x0100000a}, []uint32{0x08080808})
			v4.Isk.Family = proto.Uint32(unix.AF_INET)
			v4.Isk.V6Only = nil
			v6 := newTCPSocketEntry(2, 102, 41001, 443, tc.state, []uint32{0x000000fd, 0, 0, 0x01000000}, []uint32{0x000000fd, 0, 0, 0x02000000})

			image := &crit.CriuImage{
				Entries: []*crit.CriuEntry{{Message: v4}, {Message: v6}},
			}
			fds, rewritten, err := rewriteSocketMetadata(image, 42)
			if err != nil {
				t.Fatalf("rewriteSocketMetadata: %v", err)
			}
			closeFDs(fds)
			if !rewritten {
				t.Fatalf("expected unpaired %s sockets to be rewritten", tc.name)
			}
			for _, entry := range []*fdinfo.FileEntry{v4, v6} {
				if entry.Isk.GetState() != linuxTCPStateClose {
					t.Errorf("id=%d state=%d, want %d (TCP_CLOSE)", entry.GetId(), entry.Isk.GetState(), linuxTCPStateClose)
				}
				if entry.Isk.GetSrcPort() != 0 || entry.Isk.GetDstPort() != 0 {
					t.Errorf("id=%d ports=(%d,%d), want (0,0)", entry.GetId(), entry.Isk.GetSrcPort(), entry.Isk.GetDstPort())
				}
				for _, w := range append(append([]uint32(nil), entry.Isk.SrcAddr...), entry.Isk.DstAddr...) {
					if w != 0 {
						t.Errorf("id=%d address word not zeroed: %x", entry.GetId(), w)
					}
				}
			}
		})
	}

	t.Run("paired_half_closed_and_listen_preserved", func(t *testing.T) {
		lo := []uint32{0x0100007f}
		a := newTCPSocketEntry(1, 201, 50000, 8080, linuxTCPStateFinWait2, lo, lo)
		a.Isk.Family = proto.Uint32(unix.AF_INET)
		a.Isk.V6Only = nil
		b := newTCPSocketEntry(2, 202, 8080, 50000, linuxTCPStateCloseWait, lo, lo)
		b.Isk.Family = proto.Uint32(unix.AF_INET)
		b.Isk.V6Only = nil
		listener := newTCPSocketEntry(3, 203, 8080, 0, linuxTCPStateListen, []uint32{0}, []uint32{0})
		listener.Isk.Family = proto.Uint32(unix.AF_INET)
		listener.Isk.V6Only = nil
		closed := newTCPSocketEntry(4, 204, 0, 0, linuxTCPStateClose, []uint32{0}, []uint32{0})
		closed.Isk.Family = proto.Uint32(unix.AF_INET)
		closed.Isk.V6Only = nil

		image := &crit.CriuImage{
			Entries: []*crit.CriuEntry{{Message: a}, {Message: b}, {Message: listener}, {Message: closed}},
		}
		fds, rewritten, err := rewriteSocketMetadata(image, 42)
		if err != nil {
			t.Fatalf("rewriteSocketMetadata: %v", err)
		}
		closeFDs(fds)
		if rewritten {
			t.Fatalf("expected paired half-closed, listen, and closed sockets to remain untouched")
		}
		if a.Isk.GetState() != linuxTCPStateFinWait2 || b.Isk.GetState() != linuxTCPStateCloseWait {
			t.Fatalf("paired half-closed states changed: a=%d b=%d", a.Isk.GetState(), b.Isk.GetState())
		}
		if listener.Isk.GetState() != linuxTCPStateListen || listener.Isk.GetSrcPort() != 8080 {
			t.Fatalf("listener changed: %+v", listener.Isk)
		}
	})

	t.Run("tcp_close_with_dst_port_scrubbed_and_bound_only_preserved", func(t *testing.T) {
		unpairedClosed := newTCPSocketEntry(10, 301, 42000, 443, linuxTCPStateClose, []uint32{0x0100000a}, []uint32{0x08080808})
		unpairedClosed.Isk.Family = proto.Uint32(unix.AF_INET)
		unpairedClosed.Isk.V6Only = nil
		boundOnlyClosed := newTCPSocketEntry(11, 302, 8080, 0, linuxTCPStateClose, []uint32{0x0100000a}, []uint32{0})
		boundOnlyClosed.Isk.Family = proto.Uint32(unix.AF_INET)
		boundOnlyClosed.Isk.V6Only = nil
		lo := []uint32{0x0100007f}
		pairedClosedA := newTCPSocketEntry(12, 303, 51000, 8081, linuxTCPStateClose, lo, lo)
		pairedClosedA.Isk.Family = proto.Uint32(unix.AF_INET)
		pairedClosedA.Isk.V6Only = nil
		pairedClosedB := newTCPSocketEntry(13, 304, 8081, 51000, linuxTCPStateClose, lo, lo)
		pairedClosedB.Isk.Family = proto.Uint32(unix.AF_INET)
		pairedClosedB.Isk.V6Only = nil

		image := &crit.CriuImage{
			Entries: []*crit.CriuEntry{
				{Message: unpairedClosed},
				{Message: boundOnlyClosed},
				{Message: pairedClosedA},
				{Message: pairedClosedB},
			},
		}
		fds, rewritten, err := rewriteSocketMetadata(image, 42)
		if err != nil {
			t.Fatalf("rewriteSocketMetadata: %v", err)
		}
		closeFDs(fds)
		if !rewritten {
			t.Fatal("expected unpaired TCP_CLOSE with dst_port=443 rewritten")
		}
		if unpairedClosed.Isk.GetState() != linuxTCPStateClose || unpairedClosed.Isk.GetSrcPort() != 0 || unpairedClosed.Isk.GetDstPort() != 0 || unpairedClosed.Isk.SrcAddr[0] != 0 || unpairedClosed.Isk.DstAddr[0] != 0 {
			t.Fatalf("expected unpaired TCP_CLOSE dst_port=443 scrubbed to 0/0, got %+v", unpairedClosed.Isk)
		}
		if boundOnlyClosed.Isk.GetSrcPort() != 8080 || boundOnlyClosed.Isk.GetDstPort() != 0 || boundOnlyClosed.Isk.SrcAddr[0] != 0x0100000a {
			t.Fatalf("expected bound-only TCP_CLOSE dst_port=0 preserved, got %+v", boundOnlyClosed.Isk)
		}
		if pairedClosedA.Isk.GetDstPort() != 8081 || pairedClosedB.Isk.GetDstPort() != 51000 {
			t.Fatalf("expected paired loopback TCP_CLOSE preserved, got a=%+v b=%+v", pairedClosedA.Isk, pairedClosedB.Isk)
		}
	})

	t.Run("asymmetric_established_fin_wait1_pair_preserved", func(t *testing.T) {
		lo := []uint32{0x0100007f}
		est := newTCPSocketEntry(20, 401, 52000, 9000, linuxTCPStateEstablished, lo, lo)
		est.Isk.Family = proto.Uint32(unix.AF_INET)
		est.Isk.V6Only = nil
		fw1 := newTCPSocketEntry(21, 402, 9000, 52000, linuxTCPStateFinWait1, lo, lo)
		fw1.Isk.Family = proto.Uint32(unix.AF_INET)
		fw1.Isk.V6Only = nil

		image := &crit.CriuImage{
			Entries: []*crit.CriuEntry{{Message: est}, {Message: fw1}},
		}
		fds, rewritten, err := rewriteSocketMetadata(image, 42)
		if err != nil {
			t.Fatalf("rewriteSocketMetadata: %v", err)
		}
		closeFDs(fds)
		if rewritten {
			t.Fatal("expected asymmetric ESTABLISHED/FIN_WAIT1 intra-pod pair preserved untouched")
		}
		if est.Isk.GetState() != linuxTCPStateEstablished || fw1.Isk.GetState() != linuxTCPStateFinWait1 {
			t.Fatalf("unexpected states: est=%d fw1=%d", est.Isk.GetState(), fw1.Isk.GetState())
		}
	})
}

func TestRewriteSocketMetadataRejectsInvalidInetAddrLengths(t *testing.T) {
	cases := []struct {
		name   string
		family uint32
		src    []uint32
		dst    []uint32
	}{
		{"v6_short_src", uint32(unix.AF_INET6), []uint32{1, 2}, []uint32{1, 2, 3, 4}},
		{"v6_short_dst", uint32(unix.AF_INET6), []uint32{1, 2, 3, 4}, []uint32{1}},
		{"v6_long_src", uint32(unix.AF_INET6), []uint32{1, 2, 3, 4, 5}, []uint32{1, 2, 3, 4}},
		{"v4_empty_src", uint32(unix.AF_INET), nil, []uint32{1}},
		{"v4_empty_dst", uint32(unix.AF_INET), []uint32{1}, nil},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			ent := newTCPSocketEntry(1, 100, 1234, 443, linuxTCPStateEstablished, tc.src, tc.dst)
			ent.Isk.Family = proto.Uint32(tc.family)
			ent.Isk.SrcAddr = tc.src
			ent.Isk.DstAddr = tc.dst
			fds, _, err := rewriteSocketMetadata(&crit.CriuImage{Entries: []*crit.CriuEntry{{Message: ent}}}, 7)
			closeFDs(fds)
			if err == nil {
				t.Fatalf("expected error for invalid %s address lengths, got nil", tc.name)
			}
		})
	}
}
