// Copyright 2026 Google LLC
// SPDX-License-Identifier: Apache-2.0

package runtime

import (
	"archive/tar"
	"bytes"
	"compress/gzip"
	"errors"
	"fmt"
	"io"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"syscall"
	"testing"
	"time"

	"golang.org/x/sys/unix"
)

func openDirFDForTest(t *testing.T, dir string) int {
	t.Helper()
	fd, err := unix.Open(dir, unix.O_RDONLY|unix.O_DIRECTORY|unix.O_NOFOLLOW|unix.O_CLOEXEC, 0)
	if err != nil {
		t.Fatalf("open directory %s: %v", dir, err)
	}
	t.Cleanup(func() { _ = unix.Close(fd) })
	return fd
}

func buildGzipTarForTest(t *testing.T, writeEntries func(tw *tar.Writer)) *bytes.Buffer {
	t.Helper()
	var buf bytes.Buffer
	gz := gzip.NewWriter(&buf)
	tw := tar.NewWriter(gz)
	writeEntries(tw)
	if err := tw.Close(); err != nil {
		t.Fatalf("close tar writer: %v", err)
	}
	if err := gz.Close(); err != nil {
		t.Fatalf("close gzip writer: %v", err)
	}
	return &buf
}

// TestExtractCRIUTmpfsArchiveAtFDRealGNUTar exercises ExtractCRIUTmpfsArchiveAtFD
// against a real GNU tar archive produced with the exact flags CRIU uses in
// criu/filesystems.c:tmpfs_dump:
//
//	tar --create --gzip --no-unquote --no-wildcards --one-file-system \
//	    --check-links --preserve-permissions --sparse --numeric-owner \
//	    --directory <src> .
func TestExtractCRIUTmpfsArchiveAtFDRealGNUTar(t *testing.T) {
	tarPath, err := exec.LookPath("tar")
	if err != nil {
		t.Skip("GNU tar not found on PATH")
	}

	srcDir := t.TempDir()
	dstDir := t.TempDir()

	// 1. Subdirectory with sticky bit (01775 -> preserved on directories).
	shmSub := filepath.Join(srcDir, "shm-work")
	if err := os.MkdirAll(shmSub, 0o755); err != nil {
		t.Fatal(err)
	}
	if err := unix.Chmod(shmSub, 0o1775); err != nil {
		t.Fatal(err)
	}

	// 2. Genuine sparse file (16 MiB logical, two 4 KiB islands) to verify holes stay sparse.
	const sparseSize = 16 << 20
	sparseSrc := filepath.Join(shmSub, "model-kv.sparse")
	sf, err := os.OpenFile(sparseSrc, os.O_CREATE|os.O_RDWR|os.O_TRUNC, 0o640)
	if err != nil {
		t.Fatal(err)
	}
	islandA := bytes.Repeat([]byte("A"), 4096)
	islandB := bytes.Repeat([]byte("Z"), 4096)
	if _, err := sf.WriteAt(islandA, 0); err != nil {
		t.Fatal(err)
	}
	if _, err := sf.WriteAt(islandB, sparseSize-4096); err != nil {
		t.Fatal(err)
	}
	if err := sf.Close(); err != nil {
		t.Fatal(err)
	}

	// 3. Regular file + hardlink + special permission bits + user.* xattr + mtime.
	origFile := filepath.Join(shmSub, "shared.bin")
	origPayload := []byte("criu-tmpfs-payload-v14\n")
	if err := os.WriteFile(origFile, origPayload, 0o600); err != nil {
		t.Fatal(err)
	}
	if err := unix.Chmod(origFile, 0o1644); err != nil {
		t.Fatal(err)
	}
	hasUserXattr := unix.Lsetxattr(origFile, "user.criu.test", []byte("tmpfs-xattr-ok"), 0) == nil
	fixedMtime := time.Date(2026, 5, 10, 12, 34, 56, 0, time.UTC)
	if err := os.Chtimes(origFile, fixedMtime, fixedMtime); err != nil {
		t.Fatal(err)
	}
	hardlinkFile := filepath.Join(shmSub, "shared-hardlink.bin")
	if err := os.Link(origFile, hardlinkFile); err != nil {
		t.Fatal(err)
	}

	// 4. Symlink (dangling absolute target to verify Symlinkat never follows it).
	symlinkFile := filepath.Join(shmSub, "dangling.sock.link")
	if err := os.Symlink("/nonexistent/outside/target", symlinkFile); err != nil {
		t.Fatal(err)
	}

	// 5. Named pipe (FIFO).
	fifoFile := filepath.Join(shmSub, "ipc.fifo")
	if err := unix.Mkfifo(fifoFile, 0o660); err != nil {
		t.Fatal(err)
	}
	if err := unix.Chmod(fifoFile, 0o660); err != nil {
		t.Fatal(err)
	}

	// 6. Read-only directory containing a child file, with fixed directory mtime.
	roDir := filepath.Join(srcDir, "readonly-sub")
	if err := os.MkdirAll(roDir, 0o755); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(roDir, "nested.txt"), []byte("inside-ro\n"), 0o444); err != nil {
		t.Fatal(err)
	}
	roDirMtime := time.Date(2025, 11, 20, 8, 15, 0, 0, time.UTC)
	if err := os.Chtimes(roDir, roDirMtime, roDirMtime); err != nil {
		t.Fatal(err)
	}
	if err := unix.Chmod(roDir, 0o555); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = unix.Chmod(roDir, 0o755) })

	archivePath := filepath.Join(t.TempDir(), "tmpfs-dev-99.tar.gz.img")
	tarArgs := []string{
		"--create",
		"--gzip",
		"--no-unquote",
		"--no-wildcards",
		"--one-file-system",
		"--check-links",
		"--preserve-permissions",
		"--sparse",
		"--numeric-owner",
	}
	if hasUserXattr {
		tarArgs = append(tarArgs, "--xattrs")
	}
	tarArgs = append(tarArgs, "--file", archivePath, "--directory", srcDir, ".")

	if out, err := exec.Command(tarPath, tarArgs...).CombinedOutput(); err != nil {
		t.Fatalf("GNU tar create failed: %v\n%s", err, out)
	}

	archiveFile, err := os.Open(archivePath)
	if err != nil {
		t.Fatal(err)
	}
	defer archiveFile.Close()

	dstFD := openDirFDForTest(t, dstDir)
	if err := ExtractCRIUTmpfsArchiveAtFD(dstFD, archiveFile); err != nil {
		t.Fatalf("ExtractCRIUTmpfsArchiveAtFD: %v", err)
	}
	t.Cleanup(func() { _ = unix.Chmod(filepath.Join(dstDir, "readonly-sub"), 0o755) })

	// Verify sticky directory mode.
	var shmSt unix.Stat_t
	if err := unix.Lstat(filepath.Join(dstDir, "shm-work"), &shmSt); err != nil {
		t.Fatal(err)
	}
	if got := shmSt.Mode & 0o7777; got != 0o1775 {
		t.Fatalf("shm-work mode = %04o, want 01775", got)
	}

	// Verify sparse file logical size vs physical block allocation and content.
	var sparseSt unix.Stat_t
	dstSparse := filepath.Join(dstDir, "shm-work/model-kv.sparse")
	if err := unix.Lstat(dstSparse, &sparseSt); err != nil {
		t.Fatal(err)
	}
	if sparseSt.Size != sparseSize {
		t.Fatalf("sparse size = %d, want %d", sparseSt.Size, sparseSize)
	}
	if allocated := sparseSt.Blocks * 512; allocated >= sparseSize/4 {
		t.Fatalf("sparse file inflated on extraction: allocated=%d bytes for logical=%d bytes", allocated, sparseSize)
	}
	gotSparse, err := os.ReadFile(dstSparse)
	if err != nil {
		t.Fatal(err)
	}
	if !bytes.Equal(gotSparse[:4096], islandA) || !bytes.Equal(gotSparse[sparseSize-4096:], islandB) {
		t.Fatal("sparse island contents corrupted")
	}
	if !bytes.Equal(gotSparse[4096:8192], make([]byte, 4096)) {
		t.Fatal("sparse zero region non-zero")
	}

	// Verify regular file + hardlink share inode, mode (& 0o0777 strips special bits), mtime, and user.* xattr.
	var origSt, hlSt unix.Stat_t
	dstOrig := filepath.Join(dstDir, "shm-work/shared.bin")
	dstHL := filepath.Join(dstDir, "shm-work/shared-hardlink.bin")
	if err := unix.Lstat(dstOrig, &origSt); err != nil {
		t.Fatal(err)
	}
	if err := unix.Lstat(dstHL, &hlSt); err != nil {
		t.Fatal(err)
	}
	if origSt.Ino != hlSt.Ino || origSt.Nlink < 2 {
		t.Fatalf("hardlink broken: orig=(ino=%d nlink=%d) hl=(ino=%d)", origSt.Ino, origSt.Nlink, hlSt.Ino)
	}
	if got := origSt.Mode & 0o7777; got != 0o0644 {
		t.Fatalf("shared.bin mode = %04o, want 00644", got)
	}
	if origSt.Mtim.Sec != fixedMtime.Unix() {
		t.Fatalf("shared.bin mtime = %d, want %d", origSt.Mtim.Sec, fixedMtime.Unix())
	}
	if hasUserXattr {
		xbuf := make([]byte, 64)
		n, xErr := unix.Lgetxattr(dstOrig, "user.criu.test", xbuf)
		if xErr != nil && !errors.Is(xErr, unix.ENOTSUP) {
			t.Fatalf("get user.criu.test: %v", xErr)
		} else if xErr == nil && string(xbuf[:n]) != "tmpfs-xattr-ok" {
			t.Fatalf("user.criu.test = %q, want tmpfs-xattr-ok", string(xbuf[:n]))
		}
	}

	// Verify symlink preserved verbatim without target resolution.
	linkTarget, err := os.Readlink(filepath.Join(dstDir, "shm-work/dangling.sock.link"))
	if err != nil || linkTarget != "/nonexistent/outside/target" {
		t.Fatalf("readlink = %q (%v), want /nonexistent/outside/target", linkTarget, err)
	}

	// Verify FIFO type and permissions.
	var fifoSt unix.Stat_t
	if err := unix.Lstat(filepath.Join(dstDir, "shm-work/ipc.fifo"), &fifoSt); err != nil {
		t.Fatal(err)
	}
	if fifoSt.Mode&unix.S_IFMT != unix.S_IFIFO || fifoSt.Mode&0o7777 != 0o0660 {
		t.Fatalf("fifo stat mode = %#o, want S_IFIFO|0660", fifoSt.Mode)
	}

	// Verify read-only directory mode and reverse-depth mtime preservation.
	var roSt unix.Stat_t
	if err := unix.Lstat(filepath.Join(dstDir, "readonly-sub"), &roSt); err != nil {
		t.Fatal(err)
	}
	if got := roSt.Mode & 0o7777; got != 0o0555 {
		t.Fatalf("readonly-sub mode = %04o, want 0555", got)
	}
	if roSt.Mtim.Sec != roDirMtime.Unix() {
		t.Fatalf("readonly-sub mtime = %d, want %d (reverse-depth mtime replay failed)", roSt.Mtim.Sec, roDirMtime.Unix())
	}
}

// TestExtractCRIUTmpfsArchiveAtFDAdversarialConfinement verifies
// traversal paths, absolute paths, 1-level & 2-level nested symlink escapes,
// pre-existing symlink escapes, symlink hardlink escapes, device nodes,
// setuid/setgid privilege bits, and security.capability xattrs are strictly
// blocked or scrubbed when extracting untrusted or attacker-mutated tmpfs archives.
func TestExtractCRIUTmpfsArchiveAtFDAdversarialConfinement(t *testing.T) {
	outsideDir := t.TempDir()
	outsideCanary := filepath.Join(outsideDir, "host-secret.txt")
	if err := os.WriteFile(outsideCanary, []byte("untouched"), 0o600); err != nil {
		t.Fatal(err)
	}

	t.Run("rejects dotdot traversal member", func(t *testing.T) {
		dstFD := openDirFDForTest(t, t.TempDir())
		archive := buildGzipTarForTest(t, func(tw *tar.Writer) {
			_ = tw.WriteHeader(&tar.Header{
				Name:     "../escaped.txt",
				Typeflag: tar.TypeReg,
				Mode:     0o644,
				Size:     4,
			})
			_, _ = tw.Write([]byte("pwn\n"))
		})
		if err := ExtractCRIUTmpfsArchiveAtFD(dstFD, archive); err == nil {
			t.Fatal("expected dotdot traversal member to fail")
		}
	})

	t.Run("rejects absolute path member", func(t *testing.T) {
		dstFD := openDirFDForTest(t, t.TempDir())
		archive := buildGzipTarForTest(t, func(tw *tar.Writer) {
			_ = tw.WriteHeader(&tar.Header{
				Name:     "/etc/pwned",
				Typeflag: tar.TypeReg,
				Mode:     0o644,
				Size:     4,
			})
			_, _ = tw.Write([]byte("pwn\n"))
		})
		if err := ExtractCRIUTmpfsArchiveAtFD(dstFD, archive); err == nil || !strings.Contains(err.Error(), "refusing absolute") {
			t.Fatalf("expected absolute path rejection, got %v", err)
		}
	})

	t.Run("rejects symlink parent escape via RESOLVE_BENEATH and RESOLVE_NO_SYMLINKS", func(t *testing.T) {
		dstDir := t.TempDir()
		dstFD := openDirFDForTest(t, dstDir)
		archive := buildGzipTarForTest(t, func(tw *tar.Writer) {
			_ = tw.WriteHeader(&tar.Header{
				Name:     "./escape-dir",
				Typeflag: tar.TypeSymlink,
				Linkname: outsideDir,
				Mode:     0o777,
			})
			_ = tw.WriteHeader(&tar.Header{
				Name:     "./escape-dir/host-secret.txt",
				Typeflag: tar.TypeReg,
				Mode:     0o644,
				Size:     7,
			})
			_, _ = tw.Write([]byte("hijack\n"))
		})
		if err := ExtractCRIUTmpfsArchiveAtFD(dstFD, archive); err == nil {
			t.Fatal("expected write through symlinked parent directory to fail closed")
		}
		got, err := os.ReadFile(outsideCanary)
		if err != nil || string(got) != "untouched" {
			t.Fatalf("outside canary modified: %q (%v)", got, err)
		}
	})

	t.Run("rejects 2-level nested symlink and pre-existing symlink escapes that O_NOFOLLOW alone misses", func(t *testing.T) {
		baseParent := t.TempDir()
		dstDir := filepath.Join(baseParent, "dst")
		siblingOutside := filepath.Join(baseParent, "outside-nested")
		if err := os.MkdirAll(dstDir, 0o755); err != nil {
			t.Fatal(err)
		}
		if err := os.MkdirAll(filepath.Join(siblingOutside, "sub"), 0o755); err != nil {
			t.Fatal(err)
		}

		// Case 1: Archive creates a/b -> ../.. (pointing to baseParent) and then
		// writes a/b/outside-nested/escaped.txt (2-level intermediate symlink in parentRel!).
		dstFD := openDirFDForTest(t, dstDir)
		nestedArchive := buildGzipTarForTest(t, func(tw *tar.Writer) {
			_ = tw.WriteHeader(&tar.Header{
				Name:     "./a",
				Typeflag: tar.TypeDir,
				Mode:     0o755,
			})
			_ = tw.WriteHeader(&tar.Header{
				Name:     "./a/b",
				Typeflag: tar.TypeSymlink,
				Linkname: "../..",
				Mode:     0o777,
			})
			_ = tw.WriteHeader(&tar.Header{
				Name:     "./a/b/outside-nested/escaped.txt",
				Typeflag: tar.TypeReg,
				Mode:     0o644,
				Size:     8,
			})
			_, _ = tw.Write([]byte("escaped\n"))
		})
		if err := ExtractCRIUTmpfsArchiveAtFD(dstFD, nestedArchive); err == nil {
			t.Fatal("expected 2-level nested symlink escape a/b/outside-nested/escaped.txt to fail closed")
		}
		if _, stErr := os.Stat(filepath.Join(siblingOutside, "escaped.txt")); !os.IsNotExist(stErr) {
			t.Fatalf("2-level symlink escape wrote outside dstDir: %v", stErr)
		}

		// Non-vacuity proof: if strictTmpfsResolveFlags were 0, openat2 with O_NOFOLLOW
		// alone on parentRel="a/b/outside-nested" SUCCEEDS because O_NOFOLLOW only inspects
		// the final path component ("outside-nested", a real directory) and follows the
		// intermediate symlink "a/b" right out of dstDir!
		unconfinedParentFD, uErr := unix.Openat2(dstFD, "a/b/outside-nested", &unix.OpenHow{
			Flags:   unix.O_RDONLY | unix.O_DIRECTORY | unix.O_NOFOLLOW | unix.O_CLOEXEC,
			Resolve: 0,
		})
		if uErr != nil {
			t.Fatalf("control openat2(Resolve=0) unexpectedly failed on 2-level intermediate symlink: %v", uErr)
		}
		_ = unix.Close(unconfinedParentFD)

		// Whereas openStrictDirBeneathFD (Resolve: strictTmpfsResolveFlags) rejects it!
		if strictFD, sErr := openStrictDirBeneathFD(dstFD, "a/b/outside-nested"); sErr == nil {
			_ = unix.Close(strictFD)
			t.Fatal("openStrictDirBeneathFD unexpectedly allowed 2-level symlink escape")
		}

		// Case 2: Pre-existing symlink in destination directory pointing outside + 2-level write.
		dstDir2 := filepath.Join(baseParent, "dst-preexisting")
		if err := os.MkdirAll(dstDir2, 0o755); err != nil {
			t.Fatal(err)
		}
		if err := os.Symlink(siblingOutside, filepath.Join(dstDir2, "prelink")); err != nil {
			t.Fatal(err)
		}
		dstFD2 := openDirFDForTest(t, dstDir2)
		prelinkArchive := buildGzipTarForTest(t, func(tw *tar.Writer) {
			_ = tw.WriteHeader(&tar.Header{
				Name:     "./prelink/sub/escaped2.txt",
				Typeflag: tar.TypeReg,
				Mode:     0o644,
				Size:     8,
			})
			_, _ = tw.Write([]byte("escaped\n"))
		})
		if err := ExtractCRIUTmpfsArchiveAtFD(dstFD2, prelinkArchive); err == nil {
			t.Fatal("expected write through pre-existing 2-level symlink to fail closed")
		}
		if _, stErr := os.Stat(filepath.Join(siblingOutside, "sub", "escaped2.txt")); !os.IsNotExist(stErr) {
			t.Fatalf("pre-existing symlink escape wrote outside dstDir2: %v", stErr)
		}

		// Case 3: Dotdot via symlinked parent ("sub/escape/..").
		dotdotSymArchive := buildGzipTarForTest(t, func(tw *tar.Writer) {
			_ = tw.WriteHeader(&tar.Header{
				Name:     "./sub/escape/../outside.txt",
				Typeflag: tar.TypeReg,
				Mode:     0o644,
				Size:     4,
			})
			_, _ = tw.Write([]byte("pwn\n"))
		})
		if err := ExtractCRIUTmpfsArchiveAtFD(dstFD2, dotdotSymArchive); err == nil {
			t.Fatal("expected dotdot component in archive path to fail closed")
		}
	})

	t.Run("strips setuid and setgid bits on regular files directories and fifos", func(t *testing.T) {
		dstDir := t.TempDir()
		dstFD := openDirFDForTest(t, dstDir)
		payload := []byte("exec-payload\n")
		archive := buildGzipTarForTest(t, func(tw *tar.Writer) {
			_ = tw.WriteHeader(&tar.Header{
				Name:     "./suid-sgid-dir",
				Typeflag: tar.TypeDir,
				Mode:     0o6775, // setuid + setgid -> must become 00775
			})
			_ = tw.WriteHeader(&tar.Header{
				Name:     "./sticky-suid-sgid-dir",
				Typeflag: tar.TypeDir,
				Mode:     0o7775, // sticky + setuid + setgid -> must become 01775
			})
			_ = tw.WriteHeader(&tar.Header{
				Name:     "./suid-sgid-dir/suid.bin",
				Typeflag: tar.TypeReg,
				Mode:     0o6755, // setuid + setgid -> must become 00755
				Size:     int64(len(payload)),
			})
			_, _ = tw.Write(payload)
			_ = tw.WriteHeader(&tar.Header{
				Name:     "./suid-sgid-dir/suid.fifo",
				Typeflag: tar.TypeFifo,
				Mode:     0o6640, // setuid + setgid -> must become 00640
			})
		})
		if err := ExtractCRIUTmpfsArchiveAtFD(dstFD, archive); err != nil {
			t.Fatalf("ExtractCRIUTmpfsArchiveAtFD: %v", err)
		}

		var dirSt, stickyDirSt, fileSt, fifoSt unix.Stat_t
		if err := unix.Lstat(filepath.Join(dstDir, "suid-sgid-dir"), &dirSt); err != nil {
			t.Fatal(err)
		}
		if got := dirSt.Mode & 0o7777; got != 0o0775 {
			t.Fatalf("suid-sgid-dir mode = %04o, want 00775", got)
		}
		if err := unix.Lstat(filepath.Join(dstDir, "sticky-suid-sgid-dir"), &stickyDirSt); err != nil {
			t.Fatal(err)
		}
		if got := stickyDirSt.Mode & 0o7777; got != 0o1775 {
			t.Fatalf("sticky-suid-sgid-dir mode = %04o, want 01775", got)
		}
		if err := unix.Lstat(filepath.Join(dstDir, "suid-sgid-dir/suid.bin"), &fileSt); err != nil {
			t.Fatal(err)
		}
		if got := fileSt.Mode & 0o7777; got != 0o0755 {
			t.Fatalf("suid.bin mode = %04o, want 00755", got)
		}
		if err := unix.Lstat(filepath.Join(dstDir, "suid-sgid-dir/suid.fifo"), &fifoSt); err != nil {
			t.Fatal(err)
		}
		if got := fifoSt.Mode & 0o7777; got != 0o0640 {
			t.Fatalf("suid.fifo mode = %04o, want 00640", got)
		}
	})

	t.Run("rejects hardlink targeting symlink or traversal", func(t *testing.T) {
		dstDir := t.TempDir()
		dstFD := openDirFDForTest(t, dstDir)
		archive := buildGzipTarForTest(t, func(tw *tar.Writer) {
			_ = tw.WriteHeader(&tar.Header{
				Name:     "./sym-outside",
				Typeflag: tar.TypeSymlink,
				Linkname: outsideCanary,
				Mode:     0o777,
			})
			_ = tw.WriteHeader(&tar.Header{
				Name:     "./hl-via-sym",
				Typeflag: tar.TypeLink,
				Linkname: "./sym-outside",
			})
		})
		if err := ExtractCRIUTmpfsArchiveAtFD(dstFD, archive); err == nil {
			t.Fatal("expected hardlink targeting symlink to fail closed under RESOLVE_NO_SYMLINKS")
		}
	})

	t.Run("rejects character and block device nodes including 0:0 char device", func(t *testing.T) {
		for _, tc := range []struct {
			name     string
			typeflag byte
			major    int64
			minor    int64
		}{
			{"char-zero-zero", tar.TypeChar, 0, 0},
			{"char-dev-mem", tar.TypeChar, 1, 1},
			{"block-sda", tar.TypeBlock, 8, 0},
		} {
			t.Run(tc.name, func(t *testing.T) {
				dstFD := openDirFDForTest(t, t.TempDir())
				archive := buildGzipTarForTest(t, func(tw *tar.Writer) {
					_ = tw.WriteHeader(&tar.Header{
						Name:     "./devnode",
						Typeflag: tc.typeflag,
						Mode:     0o666,
						Devmajor: tc.major,
						Devminor: tc.minor,
					})
				})
				err := ExtractCRIUTmpfsArchiveAtFD(dstFD, archive)
				if err == nil || !strings.Contains(err.Error(), "refusing device node") {
					t.Fatalf("expected device node rejection for %s, got %v", tc.name, err)
				}
			})
		}
	})

	t.Run("skips security.capability xattr and strips setuid setgid in userns", func(t *testing.T) {
		if os.Getenv("HIBERNAUT_TEST_TMPFS_USERNS") == "1" {
			mntDir := t.TempDir()
			if err := unix.Mount("tmpfs", mntDir, "tmpfs", 0, "size=32m,mode=1777"); err != nil {
				t.Fatalf("mount tmpfs in userns: %v", err)
			}
			defer unix.Unmount(mntDir, unix.MNT_DETACH)

			mntFD := openDirFDForTest(t, mntDir)
			payload := []byte("bin")
			archive := buildGzipTarForTest(t, func(tw *tar.Writer) {
				_ = tw.WriteHeader(&tar.Header{
					Name:     "./shm-dir",
					Typeflag: tar.TypeDir,
					Mode:     0o7775,
					Uid:      0,
					Gid:      0,
				})
				_ = tw.WriteHeader(&tar.Header{
					Name:       "./shm-dir/special.bin",
					Typeflag:   tar.TypeReg,
					Mode:       0o6755,
					Uid:        0,
					Gid:        0,
					Size:       int64(len(payload)),
					Format:     tar.FormatPAX,
					PAXRecords: map[string]string{"SCHILY.xattr.security.capability": string(capNetRawXattr)},
				})
				_, _ = tw.Write(payload)
			})
			if err := ExtractCRIUTmpfsArchiveAtFD(mntFD, archive); err != nil {
				t.Fatalf("ExtractCRIUTmpfsArchiveAtFD in tmpfs userns: %v", err)
			}
			var dirSt, st unix.Stat_t
			if err := unix.Lstat(filepath.Join(mntDir, "shm-dir"), &dirSt); err != nil {
				t.Fatal(err)
			}
			if got := dirSt.Mode & 0o7777; got != 0o1775 {
				t.Fatalf("tmpfs dir mode = %04o, want 01775 (sticky kept, suid/sgid stripped)", got)
			}
			restored := filepath.Join(mntDir, "shm-dir/special.bin")
			if err := unix.Lstat(restored, &st); err != nil {
				t.Fatal(err)
			}
			if got := st.Mode & 0o7777; got != 0o0755 {
				t.Fatalf("tmpfs file mode = %04o, want 00755 (suid/sgid stripped)", got)
			}
			buf := make([]byte, 64)
			if _, xErr := unix.Lgetxattr(restored, "security.capability", buf); xErr == nil {
				t.Fatal("security.capability must never be restored onto tmpfs")
			}
			fmt.Println("TMPFS_USERNS_ASSERTIONS_EXECUTED=1")
			return
		}
		if os.Geteuid() != 0 {
			cmd := exec.Command(os.Args[0], "-test.run=^TestExtractCRIUTmpfsArchiveAtFDAdversarialConfinement/skips_security.capability_xattr_and_strips_setuid_setgid_in_userns$", "-test.v")
			cmd.Env = append(os.Environ(), "HIBERNAUT_TEST_TMPFS_USERNS=1")
			cmd.SysProcAttr = &syscall.SysProcAttr{
				Cloneflags:  syscall.CLONE_NEWUSER | syscall.CLONE_NEWNS,
				UidMappings: []syscall.SysProcIDMap{{ContainerID: 0, HostID: os.Getuid(), Size: 1}},
				GidMappings: []syscall.SysProcIDMap{{ContainerID: 0, HostID: os.Getgid(), Size: 1}},
			}
			out, err := cmd.CombinedOutput()
			if errors.Is(err, syscall.EPERM) || strings.Contains(string(out), "operation not permitted") {
				t.Skipf("unprivileged userns unavailable: %v (%s)", err, out)
			}
			if err != nil {
				t.Fatalf("userns child failed: %v\n%s", err, out)
			}
			if !strings.Contains(string(out), "TMPFS_USERNS_ASSERTIONS_EXECUTED=1") {
				t.Fatalf("userns child exited 0 without running assertions:\n%s", out)
			}
			return
		}
	})

	t.Run("rejects non-directory target descriptor", func(t *testing.T) {
		f, err := os.CreateTemp(t.TempDir(), "not-a-dir-*")
		if err != nil {
			t.Fatal(err)
		}
		defer f.Close()
		archive := buildGzipTarForTest(t, func(tw *tar.Writer) {})
		if err := ExtractCRIUTmpfsArchiveAtFD(int(f.Fd()), archive); err == nil || !strings.Contains(err.Error(), "not a directory") {
			t.Fatalf("expected non-directory FD error, got %v", err)
		}
	})
}

func TestScattered4KiBStrideSparseNoBlockInflation(t *testing.T) {
	const (
		logicalSize = 16 << 20 // 16 MiB logical
		stride      = 64 << 10 // 64 KiB stride (4 KiB non-zero + 60 KiB hole)
		pageSize    = 4096
		numIslands  = logicalSize / stride // 256 islands * 4 KiB = 1 MiB, or use 64 islands across 4 MiB / 16 MiB
	)
	// Build a 16 MiB sparse file with 64 scattered 4 KiB pages at 64 KiB stride (first 4 MiB)
	// plus trailing hole up to 16 MiB = 256 KiB physical data.
	const activeIslands = 64
	srcDir := t.TempDir()
	srcFile := filepath.Join(srcDir, "scattered.shm")
	sf, err := os.OpenFile(srcFile, os.O_CREATE|os.O_RDWR|os.O_TRUNC, 0o600)
	if err != nil {
		t.Fatal(err)
	}
	if err := sf.Truncate(logicalSize); err != nil {
		t.Fatal(err)
	}
	for i := range activeIslands {
		page := bytes.Repeat([]byte{byte(i + 1)}, pageSize)
		if _, err := sf.WriteAt(page, int64(i*stride)); err != nil {
			t.Fatal(err)
		}
	}
	if err := sf.Close(); err != nil {
		t.Fatal(err)
	}

	verifyExtractedScattered := func(t *testing.T, restoredPath string) {
		t.Helper()
		var st unix.Stat_t
		if err := unix.Lstat(restoredPath, &st); err != nil {
			t.Fatal(err)
		}
		if st.Size != logicalSize {
			t.Fatalf("logical size = %d, want %d", st.Size, logicalSize)
		}
		// 64 * 4 KiB = 256 KiB actual data; must allocate <= 512 KiB (whereas old 64 KiB
		// chunking inflated 16x to 4 MiB!).
		allocated := st.Blocks * 512
		if allocated > 512*1024 {
			t.Fatalf("scattered 4 KiB pages inflated on disk: allocated=%d bytes (> 512 KiB) for 256 KiB data", allocated)
		}
		rf, err := os.Open(restoredPath)
		if err != nil {
			t.Fatal(err)
		}
		defer rf.Close()
		buf := make([]byte, pageSize)
		zeroPage := make([]byte, pageSize)
		for i := range activeIslands {
			off := int64(i * stride)
			if _, err := rf.ReadAt(buf, off); err != nil {
				t.Fatalf("read island %d: %v", i, err)
			}
			if !bytes.Equal(buf, bytes.Repeat([]byte{byte(i + 1)}, pageSize)) {
				t.Fatalf("island %d corrupted at offset %d", i, off)
			}
			if _, err := rf.ReadAt(buf, off+pageSize); err != nil {
				t.Fatalf("read hole after island %d: %v", i, err)
			}
			if !bytes.Equal(buf, zeroPage) {
				t.Fatalf("hole after island %d non-zero", i)
			}
		}
	}

	t.Run("plain TypeReg stream uses 4 KiB hole granularity", func(t *testing.T) {
		rawData, err := os.ReadFile(srcFile)
		if err != nil {
			t.Fatal(err)
		}
		archive := buildGzipTarForTest(t, func(tw *tar.Writer) {
			_ = tw.WriteHeader(&tar.Header{
				Name:     "./scattered.shm",
				Typeflag: tar.TypeReg,
				Mode:     0o600,
				Size:     int64(len(rawData)),
			})
			_, _ = tw.Write(rawData)
		})
		dstDir := t.TempDir()
		if err := ExtractCRIUTmpfsArchiveAtFD(openDirFDForTest(t, dstDir), archive); err != nil {
			t.Fatalf("ExtractCRIUTmpfsArchiveAtFD(TypeReg): %v", err)
		}
		verifyExtractedScattered(t, filepath.Join(dstDir, "scattered.shm"))
	})

	if tarPath, lookErr := exec.LookPath("tar"); lookErr == nil {
		for _, tc := range []struct {
			name string
			args []string
		}{
			{name: "gnu", args: []string{"--format=gnu"}},
			{name: "posix-1.0", args: []string{"--format=posix", "--sparse-version=1.0"}},
			{name: "posix-0.1", args: []string{"--format=posix", "--sparse-version=0.1"}},
			{name: "posix-0.0", args: []string{"--format=posix", "--sparse-version=0.0"}},
		} {
			t.Run("GNU tar --sparse "+tc.name, func(t *testing.T) {
				archivePath := filepath.Join(t.TempDir(), fmt.Sprintf("scattered-%s.tar.gz", tc.name))
				cmdArgs := []string{"--create", "--gzip", "--sparse"}
				cmdArgs = append(cmdArgs, tc.args...)
				cmdArgs = append(cmdArgs, "--file", archivePath, "--directory", srcDir, ".")
				out, err := exec.Command(tarPath, cmdArgs...).CombinedOutput()
				if err != nil {
					t.Fatalf("tar %v failed: %v\n%s", tc.args, err, out)
				}
				af, err := os.Open(archivePath)
				if err != nil {
					t.Fatal(err)
				}
				defer af.Close()
				dstDir := t.TempDir()
				if err := ExtractCRIUTmpfsArchiveAtFD(openDirFDForTest(t, dstDir), af); err != nil {
					t.Fatalf("ExtractCRIUTmpfsArchiveAtFD(%s): %v", tc.name, err)
				}
				verifyExtractedScattered(t, filepath.Join(dstDir, "scattered.shm"))
			})
		}
	}
}

func TestExtract32GiBSparseGNUTarUnder500ms(t *testing.T) {
	tarPath, err := exec.LookPath("tar")
	if err != nil {
		t.Skip("GNU tar not found on PATH")
	}

	const size32GiB = int64(32) << 30
	srcDir := t.TempDir()
	srcSparse := filepath.Join(srcDir, "nccl-ring-32g.shm")
	sf, err := os.OpenFile(srcSparse, os.O_CREATE|os.O_RDWR|os.O_TRUNC, 0o600)
	if err != nil {
		t.Fatal(err)
	}
	headIsland := bytes.Repeat([]byte("H"), 4096)
	tailIsland := bytes.Repeat([]byte("T"), 4096)
	if _, err := sf.WriteAt(headIsland, 0); err != nil {
		t.Fatal(err)
	}
	if _, err := sf.WriteAt(tailIsland, size32GiB-4096); err != nil {
		t.Fatal(err)
	}
	if err := sf.Close(); err != nil {
		t.Fatal(err)
	}

	for _, format := range []string{"gnu", "posix"} {
		t.Run("format="+format, func(t *testing.T) {
			archivePath := filepath.Join(t.TempDir(), fmt.Sprintf("sparse32g-%s.tar.gz", format))
			out, err := exec.Command(
				tarPath,
				"--create",
				"--gzip",
				"--sparse",
				"--format="+format,
				"--file", archivePath,
				"--directory", srcDir,
				".",
			).CombinedOutput()
			if err != nil {
				t.Fatalf("GNU tar 32 GiB --format=%s create failed: %v\n%s", format, err, out)
			}

			af, err := os.Open(archivePath)
			if err != nil {
				t.Fatal(err)
			}
			defer af.Close()

			dstDir := t.TempDir()
			dstFD := openDirFDForTest(t, dstDir)
			start := time.Now()
			if err := ExtractCRIUTmpfsArchiveAtFD(dstFD, af); err != nil {
				t.Fatalf("ExtractCRIUTmpfsArchiveAtFD 32 GiB (%s): %v", format, err)
			}
			dur := time.Since(start)
			if dur >= 500*time.Millisecond {
				t.Fatalf("32 GiB sparse extraction (%s) took %v, want < 500ms", format, dur)
			}

			restoredPath := filepath.Join(dstDir, "nccl-ring-32g.shm")
			var st unix.Stat_t
			if err := unix.Lstat(restoredPath, &st); err != nil {
				t.Fatal(err)
			}
			if st.Size != size32GiB {
				t.Fatalf("restored 32 GiB size = %d, want %d", st.Size, size32GiB)
			}
			if allocated := st.Blocks * 512; allocated >= 1<<20 {
				t.Fatalf("restored 32 GiB allocated = %d bytes, want < 1 MiB", allocated)
			}

			rf, err := os.Open(restoredPath)
			if err != nil {
				t.Fatal(err)
			}
			defer rf.Close()
			gotHead := make([]byte, 4096)
			gotMid := make([]byte, 4096)
			gotTail := make([]byte, 4096)
			if _, err := rf.ReadAt(gotHead, 0); err != nil || !bytes.Equal(gotHead, headIsland) {
				t.Fatalf("32 GiB head island mismatch (err=%v)", err)
			}
			if _, err := rf.ReadAt(gotMid, 16<<30); err != nil || !bytes.Equal(gotMid, make([]byte, 4096)) {
				t.Fatalf("32 GiB mid hole mismatch (err=%v)", err)
			}
			if _, err := rf.ReadAt(gotTail, size32GiB-4096); err != nil || !bytes.Equal(gotTail, tailIsland) {
				t.Fatalf("32 GiB tail island mismatch (err=%v)", err)
			}
		})
	}
}

func TestExtractCRIUTmpfsArchiveAtFDEOFAndMultistreamIntegrity(t *testing.T) {
	gzipMember := func(t *testing.T, raw []byte) []byte {
		t.Helper()
		var buf bytes.Buffer
		gw := gzip.NewWriter(&buf)
		if _, err := gw.Write(raw); err != nil {
			t.Fatal(err)
		}
		if err := gw.Close(); err != nil {
			t.Fatal(err)
		}
		return buf.Bytes()
	}

	// Build a tar stream whose first entry (512-byte header + payload) ends at
	// the exact 1 MiB member boundary, followed by the 1024-byte EOF marker.
	const oneMiB = 1 << 20
	var rawTar bytes.Buffer
	tw := tar.NewWriter(&rawTar)
	payload := bytes.Repeat([]byte("A"), oneMiB-tarBlockSize)
	if err := tw.WriteHeader(&tar.Header{
		Name:     "exact.bin",
		Mode:     0o644,
		Size:     int64(len(payload)),
		Typeflag: tar.TypeReg,
		Format:   tar.FormatGNU,
	}); err != nil {
		t.Fatal(err)
	}
	if _, err := tw.Write(payload); err != nil {
		t.Fatal(err)
	}
	if err := tw.Flush(); err != nil {
		t.Fatal(err)
	}
	if rawTar.Len() != oneMiB {
		t.Fatalf("expected first tar entry to end at exact 1 MiB, got %d", rawTar.Len())
	}
	if err := tw.Close(); err != nil {
		t.Fatal(err)
	}
	full := rawTar.Bytes()
	if len(full) != oneMiB+2*tarBlockSize {
		t.Fatalf("expected 1 MiB + 1024-byte EOF marker, got %d", len(full))
	}

	m1 := gzipMember(t, full[:oneMiB])
	m2 := gzipMember(t, full[oneMiB:])

	extract := func(t *testing.T, archive []byte) error {
		t.Helper()
		fd := openDirFDForTest(t, t.TempDir())
		return ExtractCRIUTmpfsArchiveAtFD(fd, bytes.NewReader(archive))
	}

	// Valid concatenated 2-member archive (plus extra trailing zero padding) succeeds.
	if err := extract(t, append(bytes.Clone(m1), m2...)); err != nil {
		t.Fatalf("valid 2-member archive failed: %v", err)
	}
	paddedEOF := gzipMember(t, make([]byte, 4*tarBlockSize))
	if err := extract(t, append(bytes.Clone(m1), paddedEOF...)); err != nil {
		t.Fatalf("valid 2-member archive with trailing zero padding failed: %v", err)
	}

	// Truncated at exact 1 MiB member boundary (0 zero EOF blocks) returns ErrUnexpectedEOF.
	if err := extract(t, m1); !errors.Is(err, io.ErrUnexpectedEOF) {
		t.Fatalf("truncated at 1 MiB boundary: got %v, want io.ErrUnexpectedEOF", err)
	}

	// Truncated between the two zero EOF blocks (only 1 zero block) returns ErrUnexpectedEOF.
	oneZero := gzipMember(t, make([]byte, tarBlockSize))
	if err := extract(t, append(bytes.Clone(m1), oneZero...)); !errors.Is(err, io.ErrUnexpectedEOF) {
		t.Fatalf("single zero EOF block: got %v, want io.ErrUnexpectedEOF", err)
	}

	// Truncated gzip trailer (missing final 4 bytes of ISIZE/CRC32) fails.
	truncTrailer := append(bytes.Clone(m1), m2[:len(m2)-4]...)
	if err := extract(t, truncTrailer); !errors.Is(err, io.ErrUnexpectedEOF) {
		t.Fatalf("truncated gzip trailer: got %v, want io.ErrUnexpectedEOF", err)
	}

	// Corrupted 2nd member CRC32 (even when 2nd member carries only EOF zero blocks) fails.
	badCRC := bytes.Clone(m2)
	badCRC[len(badCRC)-8] ^= 0xff
	if err := extract(t, append(bytes.Clone(m1), badCRC...)); !errors.Is(err, gzip.ErrChecksum) {
		t.Fatalf("corrupted 2nd member CRC: got %v, want gzip.ErrChecksum", err)
	}

	// Unexpected non-zero trailing block after zero EOF blocks is rejected.
	trailing := make([]byte, 3*tarBlockSize)
	trailing[2*tarBlockSize] = 0x42
	if err := extract(t, append(bytes.Clone(m1), gzipMember(t, trailing)...)); err == nil || !strings.Contains(err.Error(), "non-zero trailing data") {
		t.Fatalf("non-zero trailing block: got %v, want non-zero trailing data error", err)
	}
}
