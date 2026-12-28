// Copyright 2026 Google LLC
// SPDX-License-Identifier: Apache-2.0

package runtime

import (
	"archive/tar"
	"bufio"
	"bytes"
	"compress/gzip"
	"errors"
	"fmt"
	"io"
	"os"
	"slices"
	"strconv"
	"strings"
	"time"

	"golang.org/x/sys/unix"
)

const (
	strictTmpfsResolveFlags = unix.RESOLVE_BENEATH | unix.RESOLVE_NO_SYMLINKS | unix.RESOLVE_NO_MAGICLINKS
	tarBlockSize            = 512
	maxTarMetaPayloadBytes  = 8 << 20
	maxPAX10MapBytes        = 16 << 20
	maxSparseExtents        = 1 << 20
	maxGNUExtensionBlocks   = 65536
)

type tmpfsArchivedDirMeta struct {
	rel     string
	rawMode uint32
	uid     int
	gid     int
	xattrs  map[string][]byte
	atime   time.Time
	mtime   time.Time
}

type tmpfsSparseExtent struct {
	offset int64
	length int64
}

type rawTarEntryHeader struct {
	name          string
	linkname      string
	mode          int64
	uid           int
	gid           int
	size          int64
	typeflag      byte
	devmajor      int64
	devminor      int64
	atime         time.Time
	mtime         time.Time
	paxRecords    map[string]string
	isSparse      bool
	realSize      int64
	sparseExtents []tmpfsSparseExtent
	isPAX10Sparse bool
}

func isZeroBytes(b []byte) bool {
	for _, v := range b {
		if v != 0 {
			return false
		}
	}
	return true
}

func parseTarCString(b []byte) string {
	if idx := bytes.IndexByte(b, 0); idx >= 0 {
		return string(b[:idx])
	}
	return string(b)
}

func parseTarNumeric(b []byte) (int64, error) {
	if len(b) == 0 {
		return 0, nil
	}
	// GNU base-256 binary encoding (used for >= 8 GiB sizes and sparse offsets).
	if b[0]&0x80 != 0 {
		inv := byte(0x00)
		if b[0]&0x40 != 0 {
			inv = 0xff
		}
		var x uint64
		for i, c := range b {
			c ^= inv
			if i == 0 {
				c &= 0x7f
			}
			if (x >> 56) > 0 {
				return 0, fmt.Errorf("tar base-256 numeric overflow")
			}
			x = (x << 8) | uint64(c)
		}
		if (x >> 63) > 0 {
			return 0, fmt.Errorf("tar base-256 signed numeric overflow")
		}
		if inv == 0xff {
			return ^int64(x), nil
		}
		return int64(x), nil
	}

	s := strings.TrimLeft(string(b), " \x00")
	if idx := strings.IndexByte(s, 0); idx >= 0 {
		s = s[:idx]
	}
	s = strings.TrimSpace(s)
	if s == "" {
		return 0, nil
	}
	return strconv.ParseInt(s, 8, 64)
}

func verifyTarHeaderChecksum(blk *[tarBlockSize]byte) error {
	want, err := parseTarNumeric(blk[148:156])
	if err != nil {
		return fmt.Errorf("invalid tar header checksum field: %w", err)
	}
	var unsignedSum int64
	var signedSum int64
	for i, b := range blk {
		if i >= 148 && i < 156 {
			unsignedSum += ' '
			signedSum += ' '
			continue
		}
		unsignedSum += int64(b)
		signedSum += int64(int8(b))
	}
	if want != unsignedSum && want != signedSum {
		return fmt.Errorf("tar header checksum mismatch: got %d, want %d", want, unsignedSum)
	}
	return nil
}

func tarPaddingBytes(n int64) int64 {
	if rem := n % tarBlockSize; rem != 0 {
		return tarBlockSize - rem
	}
	return 0
}

func discardExact(r io.Reader, n int64) error {
	if n <= 0 {
		return nil
	}
	copied, err := io.CopyN(io.Discard, r, n)
	if err != nil {
		if errors.Is(err, io.EOF) {
			return io.ErrUnexpectedEOF
		}
		return err
	}
	if copied != n {
		return io.ErrUnexpectedEOF
	}
	return nil
}

func readSmallTarPayload(r io.Reader, size int64, maxBytes int64) ([]byte, error) {
	if size < 0 || size > maxBytes {
		return nil, fmt.Errorf("invalid tar metadata payload size %d (max %d)", size, maxBytes)
	}
	buf := make([]byte, size)
	if _, err := io.ReadFull(r, buf); err != nil {
		if errors.Is(err, io.EOF) {
			return nil, io.ErrUnexpectedEOF
		}
		return nil, err
	}
	if err := discardExact(r, tarPaddingBytes(size)); err != nil {
		return nil, err
	}
	return buf, nil
}

func parsePAXRecords(data []byte) (map[string]string, []tmpfsSparseExtent, error) {
	records := make(map[string]string)
	var sparse00 []tmpfsSparseExtent
	var pendingOffset int64
	hasPendingOffset := false

	for len(data) > 0 {
		sp := bytes.IndexByte(data, ' ')
		if sp <= 0 {
			return nil, nil, fmt.Errorf("malformed PAX record length prefix")
		}
		recLen, err := strconv.Atoi(string(data[:sp]))
		if err != nil || recLen <= sp+1 || recLen > len(data) {
			return nil, nil, fmt.Errorf("invalid PAX record length %q", string(data[:sp]))
		}
		rec := data[sp+1 : recLen]
		data = data[recLen:]
		if len(rec) == 0 || rec[len(rec)-1] != '\n' {
			return nil, nil, fmt.Errorf("PAX record missing trailing newline")
		}
		kv := string(rec[:len(rec)-1])
		eq := strings.IndexByte(kv, '=')
		if eq <= 0 {
			return nil, nil, fmt.Errorf("PAX record missing '=' separator")
		}
		key := kv[:eq]
		val := kv[eq+1:]
		records[key] = val

		switch key {
		case "GNU.sparse.offset":
			off, oErr := strconv.ParseInt(val, 10, 64)
			if oErr != nil || off < 0 {
				return nil, nil, fmt.Errorf("invalid PAX GNU.sparse.offset %q: %w", val, oErr)
			}
			pendingOffset = off
			hasPendingOffset = true
		case "GNU.sparse.numbytes":
			if !hasPendingOffset {
				return nil, nil, fmt.Errorf("PAX GNU.sparse.numbytes without preceding GNU.sparse.offset")
			}
			nb, nErr := strconv.ParseInt(val, 10, 64)
			if nErr != nil || nb < 0 {
				return nil, nil, fmt.Errorf("invalid PAX GNU.sparse.numbytes %q: %w", val, nErr)
			}
			sparse00 = append(sparse00, tmpfsSparseExtent{offset: pendingOffset, length: nb})
			hasPendingOffset = false
		}
	}
	if hasPendingOffset {
		return nil, nil, fmt.Errorf("dangling PAX GNU.sparse.offset without GNU.sparse.numbytes")
	}
	return records, sparse00, nil
}

func parsePAXTimestamp(raw string) (time.Time, error) {
	s := strings.TrimSpace(raw)
	if s == "" {
		return time.Time{}, fmt.Errorf("empty PAX timestamp")
	}
	neg := false
	if strings.HasPrefix(s, "-") {
		neg = true
		s = s[1:]
	}
	secStr, fracStr, hasDot := strings.Cut(s, ".")
	sec, err := strconv.ParseInt(secStr, 10, 64)
	if err != nil {
		return time.Time{}, err
	}
	var nsec int64
	if hasDot && fracStr != "" {
		if len(fracStr) > 9 {
			fracStr = fracStr[:9]
		} else if len(fracStr) < 9 {
			fracStr += strings.Repeat("0", 9-len(fracStr))
		}
		nsec, err = strconv.ParseInt(fracStr, 10, 64)
		if err != nil {
			return time.Time{}, err
		}
	}
	if neg {
		sec = -sec
		if nsec > 0 {
			sec--
			nsec = 1_000_000_000 - nsec
		}
	}
	return time.Unix(sec, nsec), nil
}

func parsePAXSparseMapString(raw string) ([]tmpfsSparseExtent, error) {
	trimmed := strings.TrimSpace(raw)
	if trimmed == "" {
		return nil, nil
	}
	parts := strings.Split(trimmed, ",")
	if len(parts)%2 != 0 {
		return nil, fmt.Errorf("odd number of fields (%d) in GNU.sparse.map", len(parts))
	}
	if len(parts)/2 > maxSparseExtents {
		return nil, fmt.Errorf("GNU.sparse.map extent count %d exceeds limit", len(parts)/2)
	}
	extents := make([]tmpfsSparseExtent, 0, len(parts)/2)
	for i := 0; i < len(parts); i += 2 {
		off, oErr := strconv.ParseInt(parts[i], 10, 64)
		if oErr != nil || off < 0 {
			return nil, fmt.Errorf("invalid GNU.sparse.map offset %q: %w", parts[i], oErr)
		}
		nb, nErr := strconv.ParseInt(parts[i+1], 10, 64)
		if nErr != nil || nb < 0 {
			return nil, fmt.Errorf("invalid GNU.sparse.map length %q: %w", parts[i+1], nErr)
		}
		extents = append(extents, tmpfsSparseExtent{offset: off, length: nb})
	}
	return extents, nil
}

func readPAX10SparseMapFromPayload(r *bufio.Reader, totalPayloadSize int64) ([]tmpfsSparseExtent, int64, error) {
	var consumed int64
	readLine := func() (string, error) {
		var lineBuf []byte
		for {
			if consumed >= totalPayloadSize || consumed >= maxPAX10MapBytes {
				return "", fmt.Errorf("PAX 1.0 sparse map exceeds payload or maximum header bound")
			}
			b, err := r.ReadByte()
			if err != nil {
				if errors.Is(err, io.EOF) {
					return "", io.ErrUnexpectedEOF
				}
				return "", err
			}
			consumed++
			if b == '\n' {
				return string(lineBuf), nil
			}
			lineBuf = append(lineBuf, b)
		}
	}

	countStr, err := readLine()
	if err != nil {
		return nil, 0, fmt.Errorf("read PAX 1.0 sparse extent count: %w", err)
	}
	numExtents, err := strconv.ParseInt(countStr, 10, 64)
	if err != nil || numExtents < 0 || numExtents > maxSparseExtents {
		return nil, 0, fmt.Errorf("invalid PAX 1.0 sparse extent count %q", countStr)
	}
	extents := make([]tmpfsSparseExtent, 0, numExtents)
	for range numExtents {
		offStr, oErr := readLine()
		if oErr != nil {
			return nil, 0, fmt.Errorf("read PAX 1.0 sparse offset: %w", oErr)
		}
		lenStr, lErr := readLine()
		if lErr != nil {
			return nil, 0, fmt.Errorf("read PAX 1.0 sparse length: %w", lErr)
		}
		off, pErr := strconv.ParseInt(offStr, 10, 64)
		if pErr != nil || off < 0 {
			return nil, 0, fmt.Errorf("invalid PAX 1.0 sparse offset %q", offStr)
		}
		nb, nErr := strconv.ParseInt(lenStr, 10, 64)
		if nErr != nil || nb < 0 {
			return nil, 0, fmt.Errorf("invalid PAX 1.0 sparse length %q", lenStr)
		}
		extents = append(extents, tmpfsSparseExtent{offset: off, length: nb})
	}

	pad := tarPaddingBytes(consumed)
	if consumed+pad > totalPayloadSize {
		return nil, 0, fmt.Errorf("PAX 1.0 sparse map padding (%d+%d) exceeds entry size %d", consumed, pad, totalPayloadSize)
	}
	if err := discardExact(r, pad); err != nil {
		return nil, 0, fmt.Errorf("discard PAX 1.0 sparse map padding: %w", err)
	}
	return extents, totalPayloadSize - (consumed + pad), nil
}

func appendGNUSparseDescriptors(dst []tmpfsSparseExtent, raw []byte, maxCount int) ([]tmpfsSparseExtent, error) {
	for i := range maxCount {
		slot := raw[i*24 : (i+1)*24]
		if isZeroBytes(slot) {
			break
		}
		off, oErr := parseTarNumeric(slot[0:12])
		if oErr != nil || off < 0 {
			return nil, fmt.Errorf("invalid GNU sparse offset: %w", oErr)
		}
		nb, nErr := parseTarNumeric(slot[12:24])
		if nErr != nil || nb < 0 {
			return nil, fmt.Errorf("invalid GNU sparse numbytes: %w", nErr)
		}
		if len(dst) >= maxSparseExtents {
			return nil, fmt.Errorf("GNU sparse extent count exceeds limit %d", maxSparseExtents)
		}
		dst = append(dst, tmpfsSparseExtent{offset: off, length: nb})
	}
	return dst, nil
}

func readOldGNUSparseHeader(r *bufio.Reader, hdrBlk *[tarBlockSize]byte) ([]tmpfsSparseExtent, int64, error) {
	realSize, err := parseTarNumeric(hdrBlk[483:495])
	if err != nil || realSize < 0 {
		return nil, 0, fmt.Errorf("invalid GNU sparse realsize: %w", err)
	}
	extents, err := appendGNUSparseDescriptors(nil, hdrBlk[386:482], 4)
	if err != nil {
		return nil, 0, err
	}
	isExtended := hdrBlk[482] != 0
	extBlocks := 0
	var extBlk [tarBlockSize]byte
	for isExtended {
		extBlocks++
		if extBlocks > maxGNUExtensionBlocks {
			return nil, 0, fmt.Errorf("GNU sparse extension blocks exceed limit %d", maxGNUExtensionBlocks)
		}
		if _, err := io.ReadFull(r, extBlk[:]); err != nil {
			if errors.Is(err, io.EOF) {
				return nil, 0, io.ErrUnexpectedEOF
			}
			return nil, 0, fmt.Errorf("read GNU sparse extension block: %w", err)
		}
		extents, err = appendGNUSparseDescriptors(extents, extBlk[0:504], 21)
		if err != nil {
			return nil, 0, err
		}
		isExtended = extBlk[504] != 0
	}
	return extents, realSize, nil
}

func nextRawTarEntry(r *bufio.Reader, globalPAX map[string]string) (*rawTarEntryHeader, error) {
	var (
		nextPAX         map[string]string
		nextPAXSparse00 []tmpfsSparseExtent
		nextLongName    string
		hasNextLongName bool
		nextLongLink    string
		hasNextLongLink bool
		blk             [tarBlockSize]byte
		zeroEOFBlocks   int
	)

	for {
		_, err := io.ReadFull(r, blk[:])
		if errors.Is(err, io.EOF) {
			// Require the full two-block (1024-byte) GNU tar EOF marker so a stream
			// truncated cleanly between concatenated gzip members (or between the two
			// zero blocks) is rejected, and keep reading to io.EOF so gzip verifies
			// the final CRC32/ISIZE trailer.
			if zeroEOFBlocks < 2 || len(nextPAX) > 0 || hasNextLongName || hasNextLongLink {
				return nil, io.ErrUnexpectedEOF
			}
			return nil, io.EOF
		}
		if err != nil {
			if errors.Is(err, io.ErrUnexpectedEOF) {
				return nil, io.ErrUnexpectedEOF
			}
			return nil, err
		}
		if isZeroBytes(blk[:]) {
			if len(nextPAX) > 0 || hasNextLongName || hasNextLongLink {
				return nil, io.ErrUnexpectedEOF
			}
			zeroEOFBlocks++
			continue
		}
		if zeroEOFBlocks > 0 {
			return nil, fmt.Errorf("unexpected non-zero trailing data after %d zero tar EOF block(s)", zeroEOFBlocks)
		}
		if err := verifyTarHeaderChecksum(&blk); err != nil {
			return nil, err
		}

		size, err := parseTarNumeric(blk[124:136])
		if err != nil || size < 0 {
			return nil, fmt.Errorf("invalid tar entry size: %w", err)
		}
		tf := blk[156]
		if tf == 0 {
			tf = tar.TypeReg
		}

		switch tf {
		case tar.TypeGNULongName:
			payload, pErr := readSmallTarPayload(r, size, maxTarMetaPayloadBytes)
			if pErr != nil {
				return nil, fmt.Errorf("read GNU long name: %w", pErr)
			}
			nextLongName = strings.TrimRight(string(payload), "\x00")
			hasNextLongName = true
			continue

		case tar.TypeGNULongLink:
			payload, pErr := readSmallTarPayload(r, size, maxTarMetaPayloadBytes)
			if pErr != nil {
				return nil, fmt.Errorf("read GNU long link: %w", pErr)
			}
			nextLongLink = strings.TrimRight(string(payload), "\x00")
			hasNextLongLink = true
			continue

		case tar.TypeXHeader:
			payload, pErr := readSmallTarPayload(r, size, maxTarMetaPayloadBytes)
			if pErr != nil {
				return nil, fmt.Errorf("read PAX header: %w", pErr)
			}
			recs, sp00, rErr := parsePAXRecords(payload)
			if rErr != nil {
				return nil, rErr
			}
			if nextPAX == nil {
				nextPAX = recs
			} else {
				for k, v := range recs {
					nextPAX[k] = v
				}
			}
			if len(sp00) > 0 {
				nextPAXSparse00 = append(nextPAXSparse00, sp00...)
			}
			continue

		case tar.TypeXGlobalHeader:
			payload, pErr := readSmallTarPayload(r, size, maxTarMetaPayloadBytes)
			if pErr != nil {
				return nil, fmt.Errorf("read PAX global header: %w", pErr)
			}
			recs, _, rErr := parsePAXRecords(payload)
			if rErr != nil {
				return nil, rErr
			}
			for k, v := range recs {
				if strings.HasPrefix(k, "GNU.sparse.") || k == "path" || k == "linkpath" || k == "size" {
					continue
				}
				if v == "" {
					delete(globalPAX, k)
				} else {
					globalPAX[k] = v
				}
			}
			continue
		}

		mode, err := parseTarNumeric(blk[100:108])
		if err != nil {
			return nil, fmt.Errorf("invalid tar mode: %w", err)
		}
		uid64, err := parseTarNumeric(blk[108:116])
		if err != nil {
			return nil, fmt.Errorf("invalid tar uid: %w", err)
		}
		gid64, err := parseTarNumeric(blk[116:124])
		if err != nil {
			return nil, fmt.Errorf("invalid tar gid: %w", err)
		}
		mtimeSec, err := parseTarNumeric(blk[136:148])
		if err != nil {
			return nil, fmt.Errorf("invalid tar mtime: %w", err)
		}
		devmajor, _ := parseTarNumeric(blk[329:337])
		devminor, _ := parseTarNumeric(blk[337:345])

		name := parseTarCString(blk[0:100])
		// USTAR magic has NUL at offset 262 ("ustar\x00"), whereas old-GNU has "ustar  \x00".
		if string(blk[257:263]) == "ustar\x00" && tf != tar.TypeGNUSparse {
			if prefix := parseTarCString(blk[345:500]); prefix != "" {
				if name != "" {
					name = prefix + "/" + name
				} else {
					name = prefix
				}
			}
		}
		linkname := parseTarCString(blk[157:257])

		var mergedPAX map[string]string
		if len(globalPAX) > 0 || len(nextPAX) > 0 {
			mergedPAX = make(map[string]string, len(globalPAX)+len(nextPAX))
			for k, v := range globalPAX {
				mergedPAX[k] = v
			}
			for k, v := range nextPAX {
				if v == "" && k != "GNU.sparse.map" {
					delete(mergedPAX, k)
				} else {
					mergedPAX[k] = v
				}
			}
		}

		var atime time.Time
		mtime := time.Unix(mtimeSec, 0)
		if string(blk[257:265]) == "ustar  \x00" && !isZeroBytes(blk[345:357]) {
			if atSec, aErr := parseTarNumeric(blk[345:357]); aErr == nil && atSec != 0 {
				atime = time.Unix(atSec, 0)
			}
		}

		if len(mergedPAX) > 0 {
			if v, ok := mergedPAX["path"]; ok && v != "" {
				name = v
			}
			if v, ok := mergedPAX["linkpath"]; ok && v != "" {
				linkname = v
			}
			if v, ok := mergedPAX["uid"]; ok && v != "" {
				u, uErr := strconv.ParseInt(v, 10, 64)
				if uErr != nil {
					return nil, fmt.Errorf("invalid PAX uid %q: %w", v, uErr)
				}
				uid64 = u
			}
			if v, ok := mergedPAX["gid"]; ok && v != "" {
				g, gErr := strconv.ParseInt(v, 10, 64)
				if gErr != nil {
					return nil, fmt.Errorf("invalid PAX gid %q: %w", v, gErr)
				}
				gid64 = g
			}
			if v, ok := mergedPAX["size"]; ok && v != "" {
				sz, sErr := strconv.ParseInt(v, 10, 64)
				if sErr != nil || sz < 0 {
					return nil, fmt.Errorf("invalid PAX size %q: %w", v, sErr)
				}
				size = sz
			}
			if v, ok := mergedPAX["mtime"]; ok && v != "" {
				t, tErr := parsePAXTimestamp(v)
				if tErr != nil {
					return nil, fmt.Errorf("invalid PAX mtime %q: %w", v, tErr)
				}
				mtime = t
			}
			if v, ok := mergedPAX["atime"]; ok && v != "" {
				t, tErr := parsePAXTimestamp(v)
				if tErr != nil {
					return nil, fmt.Errorf("invalid PAX atime %q: %w", v, tErr)
				}
				atime = t
			}
		}

		if hasNextLongName {
			name = nextLongName
		}
		if hasNextLongLink {
			linkname = nextLongLink
		}
		// GNU.sparse.name holds the real target path when GNU tar synthesizes a
		// placeholder GNUSparseFile.xxx path in USTAR/PAX "path".
		if len(mergedPAX) > 0 {
			if sparseName := mergedPAX["GNU.sparse.name"]; sparseName != "" {
				name = sparseName
			}
		}

		entry := &rawTarEntryHeader{
			name:       name,
			linkname:   linkname,
			mode:       mode,
			uid:        int(uid64),
			gid:        int(gid64),
			size:       size,
			typeflag:   tf,
			devmajor:   devmajor,
			devminor:   devminor,
			atime:      atime,
			mtime:      mtime,
			paxRecords: mergedPAX,
		}

		if tf == tar.TypeGNUSparse {
			extents, realSz, sErr := readOldGNUSparseHeader(r, &blk)
			if sErr != nil {
				return nil, sErr
			}
			entry.isSparse = true
			entry.realSize = realSz
			entry.sparseExtents = extents
			return entry, nil
		}

		if len(mergedPAX) > 0 && (tf == tar.TypeReg || tf == tar.TypeRegA) {
			major := mergedPAX["GNU.sparse.major"]
			minor := mergedPAX["GNU.sparse.minor"]
			realStr, hasRealSize := mergedPAX["GNU.sparse.realsize"]
			if !hasRealSize || realStr == "" {
				realStr, hasRealSize = mergedPAX["GNU.sparse.size"]
			}
			_, hasMap := mergedPAX["GNU.sparse.map"]
			if major == "1" && minor == "0" {
				if !hasRealSize {
					return nil, fmt.Errorf("PAX 1.0 sparse entry %q missing GNU.sparse.realsize", name)
				}
				realSz, rErr := strconv.ParseInt(realStr, 10, 64)
				if rErr != nil || realSz < 0 {
					return nil, fmt.Errorf("invalid PAX 1.0 GNU.sparse.realsize %q: %w", realStr, rErr)
				}
				entry.isSparse = true
				entry.isPAX10Sparse = true
				entry.realSize = realSz
			} else if hasRealSize && (hasMap || len(nextPAXSparse00) > 0 || major == "0") {
				realSz, rErr := strconv.ParseInt(realStr, 10, 64)
				if rErr != nil || realSz < 0 {
					return nil, fmt.Errorf("invalid PAX 0.x GNU.sparse.realsize %q: %w", realStr, rErr)
				}
				entry.isSparse = true
				entry.realSize = realSz
				if hasMap {
					exts, mErr := parsePAXSparseMapString(mergedPAX["GNU.sparse.map"])
					if mErr != nil {
						return nil, mErr
					}
					entry.sparseExtents = exts
				} else {
					entry.sparseExtents = nextPAXSparse00
				}
			}
		}

		return entry, nil
	}
}

func writeExtentDataHoleAware(fd int, r io.Reader, length int64, buf []byte) error {
	if length <= 0 {
		return nil
	}
	var pendingSeek int64
	var totalProcessed int64
	for totalProcessed < length {
		want := min(int64(len(buf)), length-totalProcessed)
		n, readErr := io.ReadFull(r, buf[:want])
		if readErr != nil && !errors.Is(readErr, io.EOF) && !errors.Is(readErr, io.ErrUnexpectedEOF) {
			return readErr
		}
		if n == 0 {
			return io.ErrUnexpectedEOF
		}
		chunk := buf[:n]
		totalProcessed += int64(n)

		writeStart := -1
		flushWrite := func(end int) error {
			if writeStart < 0 {
				return nil
			}
			if pendingSeek > 0 {
				if _, sErr := unix.Seek(fd, pendingSeek, io.SeekCurrent); sErr != nil {
					return sErr
				}
				pendingSeek = 0
			}
			if wErr := writeFullFD(fd, chunk[writeStart:end]); wErr != nil {
				return wErr
			}
			writeStart = -1
			return nil
		}

		offset := 0
		for offset+sparseZeroHoleChunkBytes <= len(chunk) {
			block := chunk[offset : offset+sparseZeroHoleChunkBytes]
			if isAllZeroBlock(block) {
				if err := flushWrite(offset); err != nil {
					return err
				}
				pendingSeek += sparseZeroHoleChunkBytes
			} else if writeStart < 0 {
				writeStart = offset
			}
			offset += sparseZeroHoleChunkBytes
		}
		if offset < len(chunk) {
			tail := chunk[offset:]
			if totalProcessed == length && writeStart < 0 && isAllZeroBlock(tail) {
				pendingSeek += int64(len(tail))
			} else if writeStart < 0 {
				writeStart = offset
			}
		}
		if err := flushWrite(len(chunk)); err != nil {
			return err
		}
		if errors.Is(readErr, io.EOF) || errors.Is(readErr, io.ErrUnexpectedEOF) {
			if totalProcessed < length {
				return io.ErrUnexpectedEOF
			}
			break
		}
	}
	return nil
}

func writeSparseTarEntryToFD(
	fd int,
	r *bufio.Reader,
	hdr *rawTarEntryHeader,
	copyBuf []byte,
) error {
	extents := hdr.sparseExtents
	physicalBytes := hdr.size
	if hdr.isPAX10Sparse {
		var err error
		extents, physicalBytes, err = readPAX10SparseMapFromPayload(r, hdr.size)
		if err != nil {
			return err
		}
	}

	if hdr.realSize < 0 || physicalBytes < 0 {
		return fmt.Errorf("negative sparse file size (realsize=%d physical=%d)", hdr.realSize, physicalBytes)
	}
	var prevEnd int64
	var sumLen int64
	for _, ext := range extents {
		if ext.offset < 0 || ext.length < 0 || ext.offset > hdr.realSize || ext.length > hdr.realSize-ext.offset {
			return fmt.Errorf("sparse extent out of bounds (offset=%d length=%d realsize=%d)", ext.offset, ext.length, hdr.realSize)
		}
		if ext.offset < prevEnd {
			return fmt.Errorf("overlapping or out-of-order sparse extent at offset %d < %d", ext.offset, prevEnd)
		}
		prevEnd = ext.offset + ext.length
		if sumLen > physicalBytes-ext.length {
			return fmt.Errorf("sparse extents exceed stored payload size %d", physicalBytes)
		}
		sumLen += ext.length
	}
	if sumLen != physicalBytes {
		return fmt.Errorf("sparse extent sum %d does not match stored payload size %d", sumLen, physicalBytes)
	}

	if hdr.realSize > 0 {
		if err := unix.Ftruncate(fd, hdr.realSize); err != nil {
			return fmt.Errorf("ftruncate sparse file to %d: %w", hdr.realSize, err)
		}
	}

	for _, ext := range extents {
		if ext.length == 0 {
			continue
		}
		if _, err := unix.Seek(fd, ext.offset, io.SeekStart); err != nil {
			return fmt.Errorf("seek sparse extent offset %d: %w", ext.offset, err)
		}
		if err := writeExtentDataHoleAware(fd, r, ext.length, copyBuf); err != nil {
			return err
		}
	}
	return discardExact(r, tarPaddingBytes(hdr.size))
}

func extractTmpfsPAXXattrs(pax map[string]string) map[string][]byte {
	if len(pax) == 0 {
		return nil
	}
	var out map[string][]byte
	for k, v := range pax {
		attr, ok := strings.CutPrefix(k, "SCHILY.xattr.")
		if !ok || attr == "" {
			continue
		}
		if attr == "security.capability" || strings.HasPrefix(attr, "user.overlay.") {
			continue
		}
		if out == nil {
			out = make(map[string][]byte, 2)
		}
		out[attr] = []byte(v)
	}
	return out
}

func applyTmpfsFDXattrs(fd int, xattrs map[string][]byte) error {
	for attr, val := range xattrs {
		if attr == "security.capability" {
			continue
		}
		if err := unix.Fsetxattr(fd, attr, val, 0); err != nil {
			if errors.Is(err, unix.ENOTSUP) || errors.Is(err, unix.EOPNOTSUPP) {
				continue
			}
			if os.Geteuid() != 0 && errors.Is(err, unix.EPERM) {
				continue
			}
			return fmt.Errorf("set xattr %s: %w", attr, err)
		}
	}
	return nil
}

func openStrictDirBeneathFD(dirFD int, rel string) (int, error) {
	target := rel
	if target == "" {
		target = "."
	}
	return unix.Openat2(dirFD, target, &unix.OpenHow{
		Flags:   unix.O_RDONLY | unix.O_DIRECTORY | unix.O_NOFOLLOW | unix.O_CLOEXEC,
		Resolve: strictTmpfsResolveFlags,
	})
}

func ensureTmpfsParentBeneathFD(dirFD int, rel string, tempUnlocked map[string]uint32) (int, string, error) {
	idx := strings.LastIndexByte(rel, '/')
	if idx < 0 {
		pfd, err := openStrictDirBeneathFD(dirFD, ".")
		if err != nil {
			return -1, "", err
		}
		return pfd, rel, nil
	}
	parentRel := rel[:idx]
	baseName := rel[idx+1:]

	if pfd, err := openStrictDirBeneathFD(dirFD, parentRel); err == nil {
		unlockTmpfsDirForNonRoot(pfd, parentRel, tempUnlocked)
		return pfd, baseName, nil
	} else if !errors.Is(err, unix.ENOENT) {
		return -1, "", fmt.Errorf("resolve parent %s: %w", parentRel, err)
	}

	parts := strings.Split(parentRel, "/")
	curFD, err := openStrictDirBeneathFD(dirFD, ".")
	if err != nil {
		return -1, "", err
	}
	for i, seg := range parts {
		prefix := strings.Join(parts[:i+1], "/")
		nextFD, openErr := openStrictDirBeneathFD(curFD, seg)
		if openErr != nil {
			if !errors.Is(openErr, unix.ENOENT) {
				_ = unix.Close(curFD)
				return -1, "", fmt.Errorf("resolve directory %s: %w", prefix, openErr)
			}
			if mkErr := unix.Mkdirat(curFD, seg, 0o755); mkErr != nil && !errors.Is(mkErr, unix.EEXIST) {
				_ = unix.Close(curFD)
				return -1, "", fmt.Errorf("mkdir %s: %w", prefix, mkErr)
			}
			nextFD, openErr = openStrictDirBeneathFD(curFD, seg)
			if openErr != nil {
				_ = unix.Close(curFD)
				return -1, "", fmt.Errorf("open created directory %s: %w", prefix, openErr)
			}
		} else {
			unlockTmpfsDirForNonRoot(nextFD, prefix, tempUnlocked)
		}
		_ = unix.Close(curFD)
		curFD = nextFD
	}
	return curFD, baseName, nil
}

func unlockTmpfsDirForNonRoot(fd int, rel string, tempUnlocked map[string]uint32) {
	if os.Geteuid() == 0 || rel == "" || rel == "." {
		return
	}
	var st unix.Stat_t
	if err := unix.Fstat(fd, &st); err != nil {
		return
	}
	origRaw := st.Mode & 0o1777
	if origRaw&0o700 == 0o700 {
		return
	}
	if unix.Fchmod(fd, origRaw|0o700) == nil {
		if _, exists := tempUnlocked[rel]; !exists {
			tempUnlocked[rel] = origRaw
		}
	}
}

func unlinkExistingNonDirBeneathFD(parentFD int, baseName, rel string) error {
	var st unix.Stat_t
	if err := unix.Fstatat(parentFD, baseName, &st, unix.AT_SYMLINK_NOFOLLOW); err != nil {
		if errors.Is(err, unix.ENOENT) {
			return nil
		}
		return fmt.Errorf("lstat %s: %w", rel, err)
	}
	if st.Mode&unix.S_IFMT == unix.S_IFDIR {
		return fmt.Errorf("cannot overwrite existing directory %s with non-directory entry", rel)
	}
	if err := unix.Unlinkat(parentFD, baseName, 0); err != nil && !errors.Is(err, unix.ENOENT) {
		return fmt.Errorf("unlink %s: %w", rel, err)
	}
	return nil
}

// ExtractCRIUTmpfsArchiveAtFD reads a gzip-compressed GNU/PAX tar archive (such
// as CRIU's tmpfs-dev-*.tar.gz.img) from r and extracts all entries strictly
// beneath the open directory descriptor dirFD using openat2 with
// RESOLVE_BENEATH | RESOLVE_NO_SYMLINKS | RESOLVE_NO_MAGICLINKS.
// Sparse entries (old-GNU 'S', PAX 1.0, and PAX 0.0/0.1) materialize only their
// physical extents without reading logical zero regions, and setuid/setgid bits
// are stripped across all extracted entries.
func ExtractCRIUTmpfsArchiveAtFD(dirFD int, r io.Reader) error {
	if dirFD < 0 {
		return fmt.Errorf("invalid tmpfs directory descriptor %d", dirFD)
	}
	var rootSt unix.Stat_t
	if err := unix.Fstat(dirFD, &rootSt); err != nil {
		return fmt.Errorf("stat tmpfs directory descriptor %d: %w", dirFD, err)
	}
	if rootSt.Mode&unix.S_IFMT != unix.S_IFDIR {
		return fmt.Errorf("tmpfs target descriptor %d is not a directory (mode=%#o)", dirFD, rootSt.Mode)
	}

	gz, err := gzip.NewReader(r)
	if err != nil {
		return fmt.Errorf("open gzip stream for CRIU tmpfs archive: %w", err)
	}
	defer gz.Close()

	br := bufio.NewReaderSize(gz, tarReaderBufferBytes)
	globalPAX := make(map[string]string)
	copyBuf := make([]byte, tarExtractBufferBytes)
	dirIndex := make(map[string]int)
	var dirs []tmpfsArchivedDirMeta
	var rootMeta *tmpfsArchivedDirMeta
	tempUnlocked := make(map[string]uint32)

	for {
		hdr, nextErr := nextRawTarEntry(br, globalPAX)
		if errors.Is(nextErr, io.EOF) {
			break
		}
		if nextErr != nil {
			return fmt.Errorf("read CRIU tmpfs tar header: %w", nextErr)
		}

		trimmedRaw := strings.TrimSpace(hdr.name)
		if strings.HasPrefix(trimmedRaw, "/") {
			return fmt.Errorf("refusing absolute tar member path %q in CRIU tmpfs archive", hdr.name)
		}
		rel, isRoot, relErr := cleanTarMemberRelPath(hdr.name)
		if relErr != nil {
			return relErr
		}
		if isRoot {
			if hdr.typeflag == tar.TypeDir {
				if hdr.size > 0 {
					if dErr := discardExact(br, hdr.size+tarPaddingBytes(hdr.size)); dErr != nil {
						return dErr
					}
				}
				rootMeta = &tmpfsArchivedDirMeta{
					rel:     ".",
					rawMode: uint32(hdr.mode) & 0o1777,
					uid:     hdr.uid,
					gid:     hdr.gid,
					xattrs:  extractTmpfsPAXXattrs(hdr.paxRecords),
					atime:   hdr.atime,
					mtime:   hdr.mtime,
				}
				continue
			}
			return fmt.Errorf("refusing non-directory root entry %q (type=%q) in CRIU tmpfs archive", hdr.name, hdr.typeflag)
		}

		parentFD, baseName, pErr := ensureTmpfsParentBeneathFD(dirFD, rel, tempUnlocked)
		if pErr != nil {
			return pErr
		}

		stepErr := func() error {
			defer unix.Close(parentFD)

			switch hdr.typeflag {
			case tar.TypeDir:
				if hdr.size > 0 {
					if dErr := discardExact(br, hdr.size+tarPaddingBytes(hdr.size)); dErr != nil {
						return dErr
					}
				}
				meta := tmpfsArchivedDirMeta{
					rel:     rel,
					rawMode: uint32(hdr.mode) & 0o1777,
					uid:     hdr.uid,
					gid:     hdr.gid,
					xattrs:  extractTmpfsPAXXattrs(hdr.paxRecords),
					atime:   hdr.atime,
					mtime:   hdr.mtime,
				}
				if idx, exists := dirIndex[rel]; exists {
					dirs[idx] = meta
				} else {
					dirIndex[rel] = len(dirs)
					dirs = append(dirs, meta)
				}
				if mkErr := unix.Mkdirat(parentFD, baseName, 0o755); mkErr != nil {
					if !errors.Is(mkErr, unix.EEXIST) {
						return fmt.Errorf("mkdir %s: %w", rel, mkErr)
					}
					subFD, oErr := openStrictDirBeneathFD(parentFD, baseName)
					if oErr != nil {
						return fmt.Errorf("existing entry at directory path %s is not a real directory: %w", rel, oErr)
					}
					unlockTmpfsDirForNonRoot(subFD, rel, tempUnlocked)
					_ = unix.Close(subFD)
				}
				return nil

			case tar.TypeReg, tar.TypeRegA, tar.TypeGNUSparse:
				if uErr := unlinkExistingNonDirBeneathFD(parentFD, baseName, rel); uErr != nil {
					return uErr
				}
				fd, oErr := unix.Openat2(parentFD, baseName, &unix.OpenHow{
					Flags:   unix.O_WRONLY | unix.O_CREAT | unix.O_EXCL | unix.O_NOFOLLOW | unix.O_CLOEXEC,
					Mode:    0o600,
					Resolve: strictTmpfsResolveFlags,
				})
				if oErr != nil {
					return fmt.Errorf("create regular file %s: %w", rel, oErr)
				}
				if hdr.isSparse {
					if wErr := writeSparseTarEntryToFD(fd, br, hdr, copyBuf); wErr != nil {
						_ = unix.Close(fd)
						return fmt.Errorf("write sparse %s: %w", rel, wErr)
					}
				} else {
					lr := &io.LimitedReader{R: br, N: hdr.size}
					if wErr := writeTarFileContentSparse(fd, lr, hdr.size, copyBuf); wErr != nil {
						_ = unix.Close(fd)
						return fmt.Errorf("write %s: %w", rel, wErr)
					}
					if lr.N != 0 {
						_ = unix.Close(fd)
						return fmt.Errorf("short read on %s (%d bytes unread)", rel, lr.N)
					}
					if dErr := discardExact(br, tarPaddingBytes(hdr.size)); dErr != nil {
						_ = unix.Close(fd)
						return fmt.Errorf("read padding for %s: %w", rel, dErr)
					}
				}
				if cErr := applyFDChown(fd, hdr.uid, hdr.gid); cErr != nil {
					_ = unix.Close(fd)
					return fmt.Errorf("chown %s: %w", rel, cErr)
				}
				if xErr := applyTmpfsFDXattrs(fd, extractTmpfsPAXXattrs(hdr.paxRecords)); xErr != nil {
					_ = unix.Close(fd)
					return fmt.Errorf("%s: %w", rel, xErr)
				}
				if mErr := unix.Fchmod(fd, uint32(hdr.mode)&0o0777); mErr != nil {
					_ = unix.Close(fd)
					return fmt.Errorf("chmod %s: %w", rel, mErr)
				}
				if closeErr := unix.Close(fd); closeErr != nil {
					return fmt.Errorf("close %s: %w", rel, closeErr)
				}
				applyAtTimes(parentFD, baseName, hdr.atime, hdr.mtime)
				return nil

			case tar.TypeSymlink:
				if hdr.size > 0 {
					if dErr := discardExact(br, hdr.size+tarPaddingBytes(hdr.size)); dErr != nil {
						return dErr
					}
				}
				if uErr := unlinkExistingNonDirBeneathFD(parentFD, baseName, rel); uErr != nil {
					return uErr
				}
				if sErr := unix.Symlinkat(hdr.linkname, parentFD, baseName); sErr != nil {
					return fmt.Errorf("symlink %s -> %s: %w", rel, hdr.linkname, sErr)
				}
				if cErr := applyAtChownNoFollow(parentFD, baseName, hdr.uid, hdr.gid); cErr != nil {
					return fmt.Errorf("lchown %s: %w", rel, cErr)
				}
				applyAtTimes(parentFD, baseName, hdr.atime, hdr.mtime)
				return nil

			case tar.TypeLink:
				if hdr.size > 0 {
					if dErr := discardExact(br, hdr.size+tarPaddingBytes(hdr.size)); dErr != nil {
						return dErr
					}
				}
				if strings.HasPrefix(strings.TrimSpace(hdr.linkname), "/") {
					return fmt.Errorf("refusing absolute hardlink target %q for %s", hdr.linkname, rel)
				}
				linkRel, linkIsRoot, linkErr := cleanTarMemberRelPath(hdr.linkname)
				if linkErr != nil || linkIsRoot {
					return fmt.Errorf("invalid hardlink target %q for %s", hdr.linkname, rel)
				}
				targetFD, tErr := unix.Openat2(dirFD, linkRel, &unix.OpenHow{
					Flags:   unix.O_PATH | unix.O_NOFOLLOW | unix.O_CLOEXEC,
					Resolve: strictTmpfsResolveFlags,
				})
				if tErr != nil {
					return fmt.Errorf("open hardlink target %s for %s: %w", linkRel, rel, tErr)
				}
				var targetSt unix.Stat_t
				fstatErr := unix.Fstat(targetFD, &targetSt)
				_ = unix.Close(targetFD)
				if fstatErr != nil {
					return fmt.Errorf("stat hardlink target %s for %s: %w", linkRel, rel, fstatErr)
				}
				if targetSt.Mode&unix.S_IFMT == unix.S_IFDIR {
					return fmt.Errorf("refusing hardlink %s to directory %s", rel, linkRel)
				}
				if targetSt.Mode&unix.S_IFMT == unix.S_IFLNK {
					return fmt.Errorf("refusing hardlink %s to symlink %s", rel, linkRel)
				}

				srcParentRel := "."
				srcBase := linkRel
				if idx := strings.LastIndexByte(linkRel, '/'); idx >= 0 {
					srcParentRel = linkRel[:idx]
					srcBase = linkRel[idx+1:]
				}
				srcParentFD, spErr := openStrictDirBeneathFD(dirFD, srcParentRel)
				if spErr != nil {
					return fmt.Errorf("open hardlink target parent %s for %s: %w", srcParentRel, rel, spErr)
				}
				defer unix.Close(srcParentFD)

				var checkSt unix.Stat_t
				if stErr := unix.Fstatat(srcParentFD, srcBase, &checkSt, unix.AT_SYMLINK_NOFOLLOW); stErr != nil {
					return fmt.Errorf("lstat hardlink target %s for %s: %w", linkRel, rel, stErr)
				}
				if checkSt.Dev != targetSt.Dev || checkSt.Ino != targetSt.Ino {
					return fmt.Errorf("hardlink target %s changed inode during extraction", linkRel)
				}

				var existingSt unix.Stat_t
				if unix.Fstatat(parentFD, baseName, &existingSt, unix.AT_SYMLINK_NOFOLLOW) == nil &&
					existingSt.Dev == targetSt.Dev && existingSt.Ino == targetSt.Ino {
					return nil
				}
				if uErr := unlinkExistingNonDirBeneathFD(parentFD, baseName, rel); uErr != nil {
					return uErr
				}
				if lErr := unix.Linkat(srcParentFD, srcBase, parentFD, baseName, 0); lErr != nil {
					return fmt.Errorf("hardlink %s -> %s: %w", rel, linkRel, lErr)
				}
				return nil

			case tar.TypeFifo:
				if hdr.size > 0 {
					if dErr := discardExact(br, hdr.size+tarPaddingBytes(hdr.size)); dErr != nil {
						return dErr
					}
				}
				if uErr := unlinkExistingNonDirBeneathFD(parentFD, baseName, rel); uErr != nil {
					return uErr
				}
				if fErr := unix.Mkfifoat(parentFD, baseName, 0o600); fErr != nil {
					return fmt.Errorf("mkfifo %s: %w", rel, fErr)
				}
				fifoFD, oErr := unix.Openat2(parentFD, baseName, &unix.OpenHow{
					Flags:   unix.O_RDWR | unix.O_NONBLOCK | unix.O_NOFOLLOW | unix.O_CLOEXEC,
					Resolve: strictTmpfsResolveFlags,
				})
				if oErr != nil {
					return fmt.Errorf("open fifo %s: %w", rel, oErr)
				}
				var fifoSt unix.Stat_t
				if stErr := unix.Fstat(fifoFD, &fifoSt); stErr != nil || fifoSt.Mode&unix.S_IFMT != unix.S_IFIFO {
					_ = unix.Close(fifoFD)
					return fmt.Errorf("created entry %s is not a FIFO", rel)
				}
				if cErr := applyFDChown(fifoFD, hdr.uid, hdr.gid); cErr != nil {
					_ = unix.Close(fifoFD)
					return fmt.Errorf("chown fifo %s: %w", rel, cErr)
				}
				if xErr := applyTmpfsFDXattrs(fifoFD, extractTmpfsPAXXattrs(hdr.paxRecords)); xErr != nil {
					_ = unix.Close(fifoFD)
					return fmt.Errorf("xattr fifo %s: %w", rel, xErr)
				}
				if mErr := unix.Fchmod(fifoFD, uint32(hdr.mode)&0o0777); mErr != nil {
					_ = unix.Close(fifoFD)
					return fmt.Errorf("chmod fifo %s: %w", rel, mErr)
				}
				_ = unix.Close(fifoFD)
				applyAtTimes(parentFD, baseName, hdr.atime, hdr.mtime)
				return nil

			case tar.TypeBlock, tar.TypeChar:
				return fmt.Errorf("refusing device node %s (type=%q %d:%d) in CRIU tmpfs archive", rel, hdr.typeflag, hdr.devmajor, hdr.devminor)

			default:
				return fmt.Errorf("unsupported tar entry type %q (%d) for %s in CRIU tmpfs archive", hdr.typeflag, hdr.typeflag, rel)
			}
		}()
		if stepErr != nil {
			return stepErr
		}
	}

	for unlockedRel, origMode := range tempUnlocked {
		if _, inArchive := dirIndex[unlockedRel]; !inArchive {
			dirs = append(dirs, tmpfsArchivedDirMeta{
				rel:     unlockedRel,
				rawMode: origMode & 0o1777,
				uid:     -1,
				gid:     -1,
			})
		}
	}

	slices.SortFunc(dirs, func(a, b tmpfsArchivedDirMeta) int {
		if da, db := strings.Count(a.rel, "/"), strings.Count(b.rel, "/"); da != db {
			return db - da
		}
		return strings.Compare(a.rel, b.rel)
	})

	for _, d := range dirs {
		subFD, oErr := openStrictDirBeneathFD(dirFD, d.rel)
		if oErr != nil {
			return fmt.Errorf("open directory %s for metadata replay: %w", d.rel, oErr)
		}
		if d.uid >= 0 || d.gid >= 0 {
			if cErr := applyFDChown(subFD, d.uid, d.gid); cErr != nil {
				_ = unix.Close(subFD)
				return fmt.Errorf("chown directory %s: %w", d.rel, cErr)
			}
		}
		if len(d.xattrs) > 0 {
			if xErr := applyTmpfsFDXattrs(subFD, d.xattrs); xErr != nil {
				_ = unix.Close(subFD)
				return fmt.Errorf("xattr directory %s: %w", d.rel, xErr)
			}
		}
		if mErr := unix.Fchmod(subFD, d.rawMode&0o1777); mErr != nil {
			_ = unix.Close(subFD)
			return fmt.Errorf("chmod directory %s: %w", d.rel, mErr)
		}
		_ = unix.Close(subFD)

		parentRel := "."
		baseName := d.rel
		if idx := strings.LastIndexByte(d.rel, '/'); idx >= 0 {
			parentRel = d.rel[:idx]
			baseName = d.rel[idx+1:]
		}
		pfd, pErr := openStrictDirBeneathFD(dirFD, parentRel)
		if pErr != nil {
			return fmt.Errorf("open parent directory %s for timestamp replay: %w", parentRel, pErr)
		}
		applyAtTimes(pfd, baseName, d.atime, d.mtime)
		_ = unix.Close(pfd)
	}

	if rootMeta != nil {
		if rootMeta.uid >= 0 || rootMeta.gid >= 0 {
			_ = applyFDChown(dirFD, rootMeta.uid, rootMeta.gid)
		}
		if len(rootMeta.xattrs) > 0 {
			_ = applyTmpfsFDXattrs(dirFD, rootMeta.xattrs)
		}
		_ = unix.Fchmod(dirFD, rootMeta.rawMode&0o1777)
		applyAtTimes(dirFD, ".", rootMeta.atime, rootMeta.mtime)
	}

	return nil
}
