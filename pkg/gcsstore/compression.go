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
	"crypto/sha256"
	"encoding/binary"
	"encoding/hex"
	"errors"
	"fmt"
	"hash/crc32"
	"io"
	"io/fs"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"sync/atomic"
	"syscall"

	"github.com/klauspost/compress/zstd"
	"golang.org/x/sys/unix"

	"github.com/ai-dynamo/snapshot/agent/pkg/nsmount"
)

const (
	ChunkEncodingRaw  = "raw"
	ChunkEncodingZstd = "zst"
	ChunkEncodingZero = "zero"

	// compressionMinChunkBytes skips zstd framing overhead for tiny tail chunks.
	compressionMinChunkBytes = 4096
	// compressionProbeThresholdBytes enables the 4-window 256 KiB compressibility probe
	// before compressing large (>= 512 KiB) chunks so dense BF16/FP8 GPU weight chunks
	// bypass compression in microseconds without allocating a full-chunk buffer.
	compressionProbeThresholdBytes = 512 * 1024
	compressionProbeWindowBytes    = 64 * 1024
	compressionProbeWindowCount    = 4
	compressionProbeTotalBytes     = compressionProbeWindowBytes * compressionProbeWindowCount
	// compressionProbeMinSavingsPct requires at least 5% reduction on the 256 KiB sample
	// before running full-chunk zstd compression.
	compressionProbeMaxRatioPct = 95
	// compressionCommitMaxRatioPct commits a .zst chunk only when compressed size is at
	// most 92% of raw size (>= 8% wire savings), avoiding decompression work on marginal wins.
	compressionCommitMaxRatioPct = 92

	// downloadWorkerBufSize is the per-worker userspace pwrite64 scratch buffer size used
	// during parallel restore downloads (right-sized to 4 MiB matching downloadWriteBlockSize
	// so 224 concurrent workers save ~2.6 GiB of host RAM while full-chunk dlPool buffers
	// remain sized to chunkSize where full-chunk verification is required).
	downloadWorkerBufSize = downloadWriteBlockSize
)

var (
	zeroCRCBlock [64 * 1024]byte

	smallChunkZeroCRCOnce   sync.Once
	smallChunkZeroCRCVal    uint32
	defaultChunkZeroCRCOnce sync.Once
	defaultChunkZeroCRCVal  uint32
	largeChunkZeroCRCOnce   sync.Once
	largeChunkZeroCRCVal    uint32

	smallChunkZeroSHAOnce   sync.Once
	smallChunkZeroSHAVal    string
	defaultChunkZeroSHAOnce sync.Once
	defaultChunkZeroSHAVal  string
	largeChunkZeroSHAOnce   sync.Once
	largeChunkZeroSHAVal    string

	zstdEncoderPool = sync.Pool{
		New: func() any {
			enc, err := zstd.NewWriter(nil,
				zstd.WithEncoderLevel(zstd.SpeedFastest),
				zstd.WithEncoderConcurrency(1),
				zstd.WithZeroFrames(true),
			)
			if err != nil {
				panic(fmt.Sprintf("initialize zstd encoder: %v", err))
			}
			return enc
		},
	}

	zstdDecoderPool = sync.Pool{
		New: func() any {
			dec, err := zstd.NewReader(nil,
				zstd.WithDecoderConcurrency(1),
				zstd.WithDecoderMaxWindow(32<<20),
				zstd.WithDecoderMaxMemory(512*1024*1024),
			)
			if err != nil {
				panic(fmt.Sprintf("initialize zstd decoder: %v", err))
			}
			return dec
		},
	}

	probeSamplePool = sync.Pool{
		New: func() any {
			b := make([]byte, compressionProbeTotalBytes)
			return &b
		},
	}

	probeCompressedPool = sync.Pool{
		New: func() any {
			b := make([]byte, 0, zstdMaxEncodedLen(compressionProbeTotalBytes))
			return &b
		},
	}

	bindMountDirFn = func(src, dst string) error {
		return unix.Mount(src, dst, "", unix.MS_BIND, "")
	}

	unmountDetachDirFn = func(target string) error {
		if !isLinuxMountPoint(target) {
			return nil
		}
		err := unix.Unmount(target, unix.MNT_DETACH)
		if err != nil && (errors.Is(err, unix.EINVAL) || errors.Is(err, unix.ENOENT)) {
			return nil
		}
		return err
	}
)

func isLinuxMountPoint(target string) bool {
	clean := filepath.Clean(target)
	if clean == "" || clean == "." || clean == "/" {
		return clean == "/"
	}
	var stx unix.Statx_t
	if err := unix.Statx(unix.AT_FDCWD, clean, unix.AT_SYMLINK_NOFOLLOW, unix.STATX_BASIC_STATS|unix.STATX_MNT_ID, &stx); err != nil {
		return false
	}
	if stx.Attributes_mask&unix.STATX_ATTR_MOUNT_ROOT != 0 {
		return stx.Attributes&unix.STATX_ATTR_MOUNT_ROOT != 0
	}
	parent := filepath.Dir(clean)
	var parentStx unix.Statx_t
	if err := unix.Statx(unix.AT_FDCWD, parent, unix.AT_SYMLINK_NOFOLLOW, unix.STATX_BASIC_STATS|unix.STATX_MNT_ID, &parentStx); err == nil {
		if stx.Mask&unix.STATX_MNT_ID != 0 && parentStx.Mask&unix.STATX_MNT_ID != 0 {
			return stx.Mnt_id != parentStx.Mnt_id
		}
	}
	var st, parentSt unix.Stat_t
	if unix.Lstat(clean, &st) == nil && unix.Lstat(parent, &parentSt) == nil {
		return st.Dev != parentSt.Dev
	}
	return false
}

func zstdMaxEncodedLen(rawLen int) int {
	// Zstd worst-case expansion bound: src + (src >> 7) + 512.
	return rawLen + (rawLen >> 7) + 512
}

// compressedSlabCapacity returns the backing slice capacity allocated for a compressed
// payload of length n when using the size-classed slab pools (or exact n when maxBudget
// is positive and smaller than the smallest fitting slab class, or n > 68 MiB).
func compressedSlabCapacity(n int, maxBudget int64) int {
	if n <= 0 {
		return 0
	}
	var slabCap int
	switch {
	case n <= compressedSlab8MiB:
		slabCap = compressedSlab8MiB
	case n <= compressedSlab16MiB:
		slabCap = compressedSlab16MiB
	case n <= compressedSlab32MiB:
		slabCap = compressedSlab32MiB
	case n <= compressedSlab68MiB:
		slabCap = compressedSlab68MiB
	default:
		return n
	}
	if maxBudget > 0 && int64(slabCap) > maxBudget {
		return n
	}
	return slabCap
}

// slabFence atomically fences pooled compressed upload slabs so concurrent callers or
// transport teardowns can never double-release a backing slice to sync.Pool.
type slabFence struct {
	released atomic.Bool
	pool     *sync.Pool
	ptr      *[]byte
	slab     []byte
	slabCap  int
}

func (f *slabFence) Release() bool {
	if f == nil {
		return false
	}
	if !f.released.CompareAndSwap(false, true) {
		return false
	}
	if f.pool != nil && f.ptr != nil {
		*f.ptr = f.slab[:f.slabCap]
		f.pool.Put(f.ptr)
		compressedSlabReturns.Add(1)
	}
	return true
}

func (f *slabFence) Released() bool {
	if f == nil {
		return true
	}
	return f.released.Load()
}

// isAllZeroBytes checks whether b consists solely of 0x00 bytes using an unrolled
// 64-bit word scan in safe Go (no unsafe pointer arithmetic).
func isAllZeroBytes(b []byte) bool {
	n := len(b)
	if n == 0 {
		return false
	}
	i := 0
	for ; i+64 <= n; i += 64 {
		w0 := binary.LittleEndian.Uint64(b[i : i+8])
		w1 := binary.LittleEndian.Uint64(b[i+8 : i+16])
		w2 := binary.LittleEndian.Uint64(b[i+16 : i+24])
		w3 := binary.LittleEndian.Uint64(b[i+24 : i+32])
		w4 := binary.LittleEndian.Uint64(b[i+32 : i+40])
		w5 := binary.LittleEndian.Uint64(b[i+40 : i+48])
		w6 := binary.LittleEndian.Uint64(b[i+48 : i+56])
		w7 := binary.LittleEndian.Uint64(b[i+56 : i+64])
		if (w0 | w1 | w2 | w3 | w4 | w5 | w6 | w7) != 0 {
			return false
		}
	}
	for ; i+8 <= n; i += 8 {
		if binary.LittleEndian.Uint64(b[i:i+8]) != 0 {
			return false
		}
	}
	for ; i < n; i++ {
		if b[i] != 0 {
			return false
		}
	}
	return true
}

// zeroChunkCRC32C returns the Castagnoli CRC32C of length zero bytes.
func zeroChunkCRC32C(length int64) uint32 {
	if length <= 0 {
		return 0
	}
	switch length {
	case 32 * 1024 * 1024:
		smallChunkZeroCRCOnce.Do(func() {
			smallChunkZeroCRCVal = computeZeroChunkCRC32C(32 * 1024 * 1024)
		})
		return smallChunkZeroCRCVal
	case DefaultChunkSize:
		defaultChunkZeroCRCOnce.Do(func() {
			defaultChunkZeroCRCVal = computeZeroChunkCRC32C(DefaultChunkSize)
		})
		return defaultChunkZeroCRCVal
	case 128 * 1024 * 1024:
		largeChunkZeroCRCOnce.Do(func() {
			largeChunkZeroCRCVal = computeZeroChunkCRC32C(128 * 1024 * 1024)
		})
		return largeChunkZeroCRCVal
	default:
		return computeZeroChunkCRC32C(length)
	}
}

func computeZeroChunkCRC32C(length int64) uint32 {
	var sum uint32
	rem := length
	blockLen := int64(len(zeroCRCBlock))
	for rem > 0 {
		step := min(rem, blockLen)
		sum = crc32.Update(sum, castagnoliTable, zeroCRCBlock[:step])
		rem -= step
	}
	return sum
}

// probeSliceCompressible samples 4 evenly spaced 64 KiB windows (256 KiB total) across src
// and returns true if zstd SpeedFastest shrinks the sample by at least 5%.
func probeSliceCompressible(src []byte) bool {
	if len(src) < compressionProbeThresholdBytes {
		return true
	}
	samplePtr := probeSamplePool.Get().(*[]byte)
	sample := (*samplePtr)[:compressionProbeTotalBytes]
	defer probeSamplePool.Put(samplePtr)

	span := len(src) - compressionProbeWindowBytes
	for w := 0; w < compressionProbeWindowCount; w++ {
		off := int((int64(span) * int64(w)) / int64(compressionProbeWindowCount-1))
		copy(sample[w*compressionProbeWindowBytes:(w+1)*compressionProbeWindowBytes], src[off:off+compressionProbeWindowBytes])
	}
	return isSampleCompressible(sample)
}

// probeFileSectionCompressible samples 4 evenly spaced 64 KiB windows (256 KiB total)
// from [offset, offset+length) in f without reading the full chunk into RAM.
// It returns (compressible, err).
func probeFileSectionCompressible(f *os.File, offset, length int64) (bool, error) {
	if length < compressionProbeThresholdBytes {
		return true, nil
	}
	samplePtr := probeSamplePool.Get().(*[]byte)
	sample := (*samplePtr)[:compressionProbeTotalBytes]
	defer probeSamplePool.Put(samplePtr)

	span := length - compressionProbeWindowBytes
	for w := 0; w < compressionProbeWindowCount; w++ {
		winOff := offset + (span*int64(w))/int64(compressionProbeWindowCount-1)
		dst := sample[w*compressionProbeWindowBytes : (w+1)*compressionProbeWindowBytes]
		if _, err := f.ReadAt(dst, winOff); err != nil && !errors.Is(err, io.EOF) {
			return false, err
		}
	}
	return isSampleCompressible(sample), nil
}

func isSampleCompressible(sample []byte) bool {
	if isAllZeroBytes(sample) {
		return true
	}
	dstPtr := probeCompressedPool.Get().(*[]byte)
	dst := (*dstPtr)[:0]
	defer func() {
		*dstPtr = dst[:0]
		probeCompressedPool.Put(dstPtr)
	}()

	enc := zstdEncoderPool.Get().(*zstd.Encoder)
	compressed := enc.EncodeAll(sample, dst)
	zstdEncoderPool.Put(enc)
	dst = compressed

	maxAllowed := (len(sample) * compressionProbeMaxRatioPct) / 100
	return len(compressed) <= maxAllowed
}

func compressChunkIfBeneficial(src []byte, dstBuf []byte) ([]byte, bool) {
	if len(src) < compressionMinChunkBytes {
		return nil, false
	}
	if !probeSliceCompressible(src) {
		return nil, false
	}
	return compressPreprobedChunkIfBeneficial(src, dstBuf)
}

func compressPreprobedChunkIfBeneficial(src []byte, dstBuf []byte) ([]byte, bool) {
	if len(src) < compressionMinChunkBytes {
		return nil, false
	}
	needCap := zstdMaxEncodedLen(len(src))
	if cap(dstBuf) < needCap {
		dstBuf = make([]byte, 0, needCap)
	} else {
		dstBuf = dstBuf[:0]
	}
	enc := zstdEncoderPool.Get().(*zstd.Encoder)
	compressed := enc.EncodeAll(src, dstBuf)
	zstdEncoderPool.Put(enc)

	maxAllowed := (len(src) * compressionCommitMaxRatioPct) / 100
	if len(compressed) <= maxAllowed {
		return compressed, true
	}
	return compressed[:0], false
}

func chunkEncodingAt(e FileEntry, part int) string {
	if part >= 0 && part < len(e.ChunkEncodings) {
		switch e.ChunkEncodings[part] {
		case ChunkEncodingZstd:
			return ChunkEncodingZstd
		case ChunkEncodingZero:
			return ChunkEncodingZero
		case ChunkEncodingRaw, "":
			return ChunkEncodingRaw
		}
	}
	return ChunkEncodingRaw
}

func chunkObjectNameForEncoding(baseChunkObj, encoding string) string {
	if encoding == ChunkEncodingZstd {
		return baseChunkObj + ".zst"
	}
	return baseChunkObj
}

func snapshotZeroChunkBytes(idx SnapshotIndex) int64 {
	if idx.ChunkSize <= 0 {
		return 0
	}
	var zeroBytes int64
	for _, entry := range idx.Files {
		if (!entry.Chunked && entry.Chunks <= 1) || len(entry.ChunkEncodings) == 0 {
			continue
		}
		for part := 0; part < entry.Chunks && part < len(entry.ChunkEncodings); part++ {
			if entry.ChunkEncodings[part] == ChunkEncodingZero {
				off := int64(part) * idx.ChunkSize
				expLen := min(idx.ChunkSize, max(int64(0), entry.Size-off))
				zeroBytes += expLen
			}
		}
	}
	return zeroBytes
}

// CleanupSnapshotArtifactRoot detaches any ephemeral disk spillover bind mounts under
// <localBasePath>/artifacts/<contentUID> and deletes the snapshot's staging directories
// from both localBasePath and ephemeralBasePath.
func CleanupSnapshotArtifactRoot(localBasePath, ephemeralBasePath, contentUID string) {
	contentUID = strings.TrimSpace(contentUID)
	if contentUID == "" || strings.Contains(contentUID, "/") || strings.Contains(contentUID, "..") {
		return
	}
	if strings.TrimSpace(localBasePath) != "" {
		snapRoot := filepath.Join(localBasePath, "artifacts", contentUID)
		unmountFailed := false
		containersDir := filepath.Join(snapRoot, "containers")
		if ctrs, err := os.ReadDir(containersDir); err == nil {
			for _, ctr := range ctrs {
				if unmountDetachDirFn(filepath.Join(containersDir, ctr.Name())) != nil {
					unmountFailed = true
				}
			}
		}
		if entries, err := os.ReadDir(snapRoot); err == nil {
			for _, ent := range entries {
				if unmountDetachDirFn(filepath.Join(snapRoot, ent.Name())) != nil {
					unmountFailed = true
				}
			}
		}
		if unmountDetachDirFn(snapRoot) != nil {
			unmountFailed = true
		}
		if !unmountFailed {
			_ = os.RemoveAll(snapRoot)
		}
	}
	if strings.TrimSpace(ephemeralBasePath) != "" && filepath.Clean(ephemeralBasePath) != filepath.Clean(localBasePath) {
		ephSnapRoot := filepath.Join(ephemeralBasePath, "artifacts", contentUID)
		_ = os.RemoveAll(ephSnapRoot)
	}
}

// CleanupContainerArtifact detaches any bind mount on <localBasePath>/artifacts/<contentUID>/<containerName>
// and removes that container's local and ephemeral staging directories.
func CleanupContainerArtifact(localBasePath, ephemeralBasePath, contentUID, containerName string) {
	if localDir, err := nsmount.ResolveArtifactPath(localBasePath, contentUID, containerName); err == nil {
		if unmountDetachDirFn(localDir) == nil {
			_ = os.RemoveAll(localDir)
		}
	}
	if strings.TrimSpace(ephemeralBasePath) != "" && filepath.Clean(ephemeralBasePath) != filepath.Clean(localBasePath) {
		if ephDir, err := nsmount.ResolveArtifactPath(ephemeralBasePath, contentUID, containerName); err == nil {
			_ = os.RemoveAll(ephDir)
		}
	}
}

func zeroChunkSHA256(length int64) string {
	if length <= 0 {
		sum := sha256.Sum256(nil)
		return hex.EncodeToString(sum[:])
	}
	switch length {
	case 32 * 1024 * 1024:
		smallChunkZeroSHAOnce.Do(func() {
			smallChunkZeroSHAVal = computeZeroChunkSHA256(32 * 1024 * 1024)
		})
		return smallChunkZeroSHAVal
	case DefaultChunkSize:
		defaultChunkZeroSHAOnce.Do(func() {
			defaultChunkZeroSHAVal = computeZeroChunkSHA256(DefaultChunkSize)
		})
		return defaultChunkZeroSHAVal
	case 128 * 1024 * 1024:
		largeChunkZeroSHAOnce.Do(func() {
			largeChunkZeroSHAVal = computeZeroChunkSHA256(128 * 1024 * 1024)
		})
		return largeChunkZeroSHAVal
	default:
		return computeZeroChunkSHA256(length)
	}
}

func computeZeroChunkSHA256(length int64) string {
	h := sha256.New()
	rem := length
	blockLen := int64(len(zeroCRCBlock))
	for rem > 0 {
		step := min(rem, blockLen)
		_, _ = h.Write(zeroCRCBlock[:step])
		rem -= step
	}
	return hex.EncodeToString(h.Sum(nil))
}

func isLocalNonRetryableFSError(err error) bool {
	if err == nil {
		return false
	}
	return errors.Is(err, syscall.ENOSPC) ||
		errors.Is(err, syscall.EROFS) ||
		errors.Is(err, syscall.EACCES) ||
		errors.Is(err, syscall.EPERM) ||
		errors.Is(err, os.ErrPermission)
}

func validateSnapshotRelPath(relPath string) (string, error) {
	if relPath == "" {
		return "", fmt.Errorf("empty snapshot relative path")
	}
	if strings.ContainsRune(relPath, 0) || strings.Contains(relPath, "\\") {
		return "", fmt.Errorf("invalid characters in snapshot relative path %q", relPath)
	}
	if strings.HasPrefix(relPath, "/") || relPath == "." || relPath == ".." {
		return "", fmt.Errorf("non-local snapshot relative path %q", relPath)
	}
	native := filepath.FromSlash(relPath)
	if !filepath.IsLocal(native) {
		return "", fmt.Errorf("snapshot relative path %q escapes staging root", relPath)
	}
	cleanedSlash := filepath.ToSlash(filepath.Clean(native))
	if cleanedSlash != relPath || cleanedSlash == "." || cleanedSlash == ".." {
		return "", fmt.Errorf("non-canonical snapshot relative path %q", relPath)
	}
	return cleanedSlash, nil
}

// unmountAndRemoveExistingLocalDir detaches any bind mounts on localDir (or direct
// subdirectories) before removing localDir so promotion or clean download never
// traverses destructively across an active mountpoint.
func unmountAndRemoveExistingLocalDir(localDir string) error {
	info, err := os.Lstat(localDir)
	if err != nil {
		if os.IsNotExist(err) {
			return nil
		}
		return err
	}
	if err := unmountDetachDirFn(localDir); err != nil {
		return fmt.Errorf("unmount existing staging directory %s: %w", localDir, err)
	}
	// Re-stat after unmount in case unmountDetachDirFn unlinked a mock symlink mount.
	info, err = os.Lstat(localDir)
	if err != nil {
		if os.IsNotExist(err) {
			return nil
		}
		return err
	}
	if info.Mode()&os.ModeSymlink != 0 {
		return os.Remove(localDir)
	}
	if info.IsDir() {
		if entries, rErr := os.ReadDir(localDir); rErr == nil {
			for _, ent := range entries {
				if ent.IsDir() {
					subPath := filepath.Join(localDir, ent.Name())
					if uErr := unmountDetachDirFn(subPath); uErr != nil {
						return fmt.Errorf("unmount staging subpath %s: %w", subPath, uErr)
					}
				}
			}
		}
	}
	return os.RemoveAll(localDir)
}

// pruneUnindexedSnapshotFiles walks root (confined to localDir) and removes any
// file, symlink, or directory not listed in files (or ancestor directories of files)
// so unverified pre-staged objects from LiveTail can never survive into CRIU restore.
func pruneUnindexedSnapshotFiles(root *os.Root, files []FileEntry) error {
	allowedFiles := make(map[string]bool, len(files))
	allowedDirs := map[string]bool{".": true}
	for _, entry := range files {
		cleanRel, err := validateSnapshotRelPath(entry.RelPath)
		if err != nil {
			return err
		}
		allowedFiles[cleanRel] = true
		for dir := filepath.ToSlash(filepath.Dir(filepath.FromSlash(cleanRel))); dir != "." && dir != "" && dir != "/"; dir = filepath.ToSlash(filepath.Dir(filepath.FromSlash(dir))) {
			allowedDirs[dir] = true
		}
	}

	var filesToRemove []string
	var dirsToRemove []string
	err := fs.WalkDir(root.FS(), ".", func(rel string, d fs.DirEntry, walkErr error) error {
		if walkErr != nil {
			return walkErr
		}
		if rel == "." {
			return nil
		}
		if d.IsDir() {
			if !allowedDirs[rel] {
				dirsToRemove = append(dirsToRemove, filepath.FromSlash(rel))
			}
			return nil
		}
		if d.Type()&fs.ModeSymlink != 0 || !allowedFiles[rel] {
			filesToRemove = append(filesToRemove, filepath.FromSlash(rel))
		}
		return nil
	})
	if err != nil {
		return err
	}
	for _, fRel := range filesToRemove {
		if rErr := root.Remove(fRel); rErr != nil && !os.IsNotExist(rErr) {
			return fmt.Errorf("prune unindexed snapshot file %q: %w", fRel, rErr)
		}
	}
	for i := len(dirsToRemove) - 1; i >= 0; i-- {
		dRel := dirsToRemove[i]
		if rErr := root.Remove(dRel); rErr != nil && !os.IsNotExist(rErr) {
			return fmt.Errorf("prune unindexed snapshot directory %q: %w", dRel, rErr)
		}
	}
	return nil
}
