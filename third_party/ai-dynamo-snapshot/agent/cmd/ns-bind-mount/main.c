/*
 * SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
 * Modifications Copyright 2026 Google LLC
 * SPDX-License-Identifier: Apache-2.0
 *
 * ns-bind-mount installs and removes the fixed mounts used by restore:
 *
 *   mount-bundle-fd <namespace-fd> [--verify-snapshot-cuda]
 *   mount-snapshot-cuda-fd <namespace-fd>
 *   mount-checkpoint-fd <namespace-fd> <checkpoint-path>
 *   mount-pagebroker-fd <namespace-fd> <staging-path>
 *   unmount-bundle-fd <namespace-fd> [created] [locked_tmp]
 *   unmount-snapshot-cuda-fd <namespace-fd> [created] [locked_tmp]
 *   unmount-checkpoint-fd <namespace-fd> [created] [locked_tmp]
 *   unmount-pagebroker-fd <namespace-fd> [created] [locked_tmp]
 *
 * The caller pins the target mount namespace and passes its descriptor through
 * ExtraFiles. Bundle, snapshot-cuda, and checkpoint policy is deliberately fixed
 * here: callers cannot select arbitrary host sources, container destinations, or
 * attributes.
 */

#define _GNU_SOURCE
#include <errno.h>
#include <fcntl.h>
#include <limits.h>
#include <linux/openat2.h>
#include <sched.h>
#include <stdint.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <sys/mount.h>
#include <sys/stat.h>
#include <sys/syscall.h>
#include <unistd.h>

#ifndef __NR_open_tree
#define __NR_open_tree 428
#endif
#ifndef __NR_move_mount
#define __NR_move_mount 429
#endif
#ifndef __NR_openat2
#define __NR_openat2 437
#endif
#ifndef __NR_mount_setattr
#define __NR_mount_setattr 442
#endif

#ifndef UMOUNT_NOFOLLOW
#define UMOUNT_NOFOLLOW 8
#endif

#ifndef OPEN_TREE_CLONE
#define OPEN_TREE_CLONE 1
#endif
#ifndef MOVE_MOUNT_F_EMPTY_PATH
#define MOVE_MOUNT_F_EMPTY_PATH 0x00000004
#endif
#ifndef MOVE_MOUNT_T_EMPTY_PATH
#define MOVE_MOUNT_T_EMPTY_PATH 0x00000040
#endif

#ifndef MOUNT_ATTR_RDONLY
#define MOUNT_ATTR_RDONLY 0x00000001
#define MOUNT_ATTR_NOSUID 0x00000002
#define MOUNT_ATTR_NODEV 0x00000004
struct mount_attr {
  uint64_t attr_set;
  uint64_t attr_clr;
  uint64_t propagation;
  uint64_t userns_fd;
};
#endif
#ifndef MOUNT_ATTR_NOEXEC
#define MOUNT_ATTR_NOEXEC 0x00000008
#endif

#ifndef STATX_BASIC_STATS
#define STATX_BASIC_STATS 0x000007ffU
#endif
#ifndef STATX_MNT_ID
#define STATX_MNT_ID 0x00001000U
#endif
#ifndef STATX_ATTR_MOUNT_ROOT
#define STATX_ATTR_MOUNT_ROOT 0x00002000ULL
#endif

#define BUNDLE_SOURCE "/snapshot-binaries"
#define BUNDLE_CHILD_NAME "snapshot-binaries"
#define SNAPSHOT_CUDA_SOURCE BUNDLE_SOURCE "/snapshot-cuda"
/* CRIU reopens library mappings at their capture-time paths; must equal
 * podcontract.CuInterposeMountPath ("/tmp/snapshot-cuda"). */
#define SNAPSHOT_CUDA_CHILD_NAME "snapshot-cuda"
#define CHECKPOINT_ROOT "/checkpoints"
#define CHECKPOINT_CHILD_NAME "checkpoint"
#define PAGEBROKER_RESTORE_ROOT "/pagebroker/staging/restore"
#define PAGEBROKER_CHILD_NAME "pagebroker"

#define STRICT_RESOLVE_FLAGS \
  (RESOLVE_IN_ROOT | RESOLVE_NO_SYMLINKS | RESOLVE_NO_MAGICLINKS)

static int
sys_openat2(int dirfd, const char* pathname, struct open_how* how)
{
  return (int)syscall(__NR_openat2, dirfd, pathname, how, sizeof(*how));
}

static int
open_strict_dir_in_root(int root_fd, const char* rel_path)
{
  struct open_how how;
  memset(&how, 0, sizeof(how));
  how.flags = O_RDONLY | O_DIRECTORY | O_CLOEXEC;
  how.resolve = STRICT_RESOLVE_FLAGS;
  return sys_openat2(root_fd, rel_path, &how);
}

static int
parse_fd(const char* value)
{
  char* end;
  long fd = strtol(value, &end, 10);
  if (*end != '\0' || fd < 0 || fd > INT_MAX) {
    fprintf(stderr, "invalid namespace fd: %s\n", value);
    return -1;
  }
  return (int)fd;
}

static int
is_portable_path_char(char value)
{
  return (value >= 'a' && value <= 'z') || (value >= 'A' && value <= 'Z') ||
         (value >= '0' && value <= '9') || value == '_' || value == '-' || value == '.';
}

/* The Go caller constructs this path from validated single path elements. This
 * second check keeps the privileged helper safe if that caller regresses. */
static int
check_storage_path(const char* value, const char* root)
{
  size_t root_len = strlen(root);
  if (strncmp(value, root, root_len) != 0 || value[root_len] != '/') {
    fprintf(stderr, "storage path must be below %s: %s\n", root, value);
    return -1;
  }

  const char* component = value + root_len + 1;
  for (const char* p = component;; p++) {
    if (*p != '/' && *p != '\0') {
      if (!is_portable_path_char(*p)) {
        fprintf(stderr, "storage path contains unsupported character: %s\n", value);
        return -1;
      }
      continue;
    }

    size_t len = (size_t)(p - component);
    if (len == 0 || (len == 1 && component[0] == '.') ||
        (len == 2 && component[0] == '.' && component[1] == '.')) {
      fprintf(stderr, "storage path contains an empty or traversing component: %s\n", value);
      return -1;
    }
    if (*p == '\0')
      return 0;
    component = p + 1;
  }
}

static int
check_checkpoint_path(const char* value)
{
  return check_storage_path(value, CHECKPOINT_ROOT);
}

static int
check_pagebroker_path(const char* value)
{
  return check_storage_path(value, PAGEBROKER_RESTORE_ROOT);
}

/* Returns 1 if dir_fd is a mount root relative to parent_fd, 0 if not, -1 on error. */
static int
is_fd_mount_root(int parent_fd, int dir_fd)
{
  struct statx stx_dir;
  memset(&stx_dir, 0, sizeof(stx_dir));
  if (statx(dir_fd, "", AT_EMPTY_PATH | AT_SYMLINK_NOFOLLOW,
            STATX_BASIC_STATS | STATX_MNT_ID, &stx_dir) < 0) {
    fprintf(stderr, "statx target directory fd: %s\n", strerror(errno));
    return -1;
  }
  if (stx_dir.stx_attributes_mask & STATX_ATTR_MOUNT_ROOT)
    return (stx_dir.stx_attributes & STATX_ATTR_MOUNT_ROOT) ? 1 : 0;

  struct statx stx_parent;
  memset(&stx_parent, 0, sizeof(stx_parent));
  if (statx(parent_fd, "", AT_EMPTY_PATH | AT_SYMLINK_NOFOLLOW,
            STATX_BASIC_STATS | STATX_MNT_ID, &stx_parent) < 0) {
    fprintf(stderr, "statx parent directory fd: %s\n", strerror(errno));
    return -1;
  }
  if ((stx_dir.stx_mask & STATX_MNT_ID) && (stx_parent.stx_mask & STATX_MNT_ID))
    return (stx_dir.stx_mnt_id != stx_parent.stx_mnt_id) ? 1 : 0;

  return (stx_dir.stx_dev_major != stx_parent.stx_dev_major ||
          stx_dir.stx_dev_minor != stx_parent.stx_dev_minor)
             ? 1
             : 0;
}

static int
ensure_strict_tmp_dir(int root_fd)
{
  int tmp_fd = open_strict_dir_in_root(root_fd, "tmp");
  if (tmp_fd >= 0)
    return tmp_fd;

  if (errno != ENOENT) {
    fprintf(stderr, "openat2 /tmp: %s\n", strerror(errno));
    return -1;
  }

  int created_tmp = 0;
  if (mkdirat(root_fd, "tmp", 01777) == 0) {
    created_tmp = 1;
  } else if (errno != EEXIST) {
    fprintf(stderr, "mkdirat /tmp: %s\n", strerror(errno));
    return -1;
  }

  tmp_fd = open_strict_dir_in_root(root_fd, "tmp");
  if (tmp_fd < 0) {
    fprintf(stderr, "re-open /tmp after mkdirat: %s\n", strerror(errno));
    return -1;
  }
  if (created_tmp && fchmod(tmp_fd, 01777) < 0) {
    fprintf(stderr, "fchmod /tmp 01777: %s\n", strerror(errno));
    close(tmp_fd);
    return -1;
  }
  return tmp_fd;
}

static int
verify_mounted_dir_in_root(
    int root_fd,
    int parent_fd,
    const char* rel_path,
    const struct stat* expected_st)
{
  int fd = open_strict_dir_in_root(root_fd, rel_path);
  if (fd < 0) {
    fprintf(stderr, "verify openat2 /%s: %s\n", rel_path, strerror(errno));
    return -1;
  }
  struct stat got_st;
  if (fstat(fd, &got_st) < 0) {
    fprintf(stderr, "verify fstat /%s: %s\n", rel_path, strerror(errno));
    close(fd);
    return -1;
  }
  int mr = is_fd_mount_root(parent_fd, fd);
  close(fd);
  if (mr != 1) {
    fprintf(stderr, "verify /%s is not an active mount root\n", rel_path);
    return -1;
  }
  if (got_st.st_dev != expected_st->st_dev || got_st.st_ino != expected_st->st_ino) {
    fprintf(
        stderr,
        "verify /%s (dev=%llu ino=%llu) does not match expected host source (dev=%llu ino=%llu)\n",
        rel_path,
        (unsigned long long)got_st.st_dev,
        (unsigned long long)got_st.st_ino,
        (unsigned long long)expected_st->st_dev,
        (unsigned long long)expected_st->st_ino);
    return -1;
  }
  return 0;
}

static void
restore_cwd_best_effort(int fd)
{
  if (fd >= 0 && fchdir(fd) < 0) {
    /* Best-effort cwd restoration during error unwind. */
  }
}

static void
unwind_locked_tmp(int root_fd, int* tmp_fd_ptr)
{
  if (*tmp_fd_ptr >= 0) {
    close(*tmp_fd_ptr);
    *tmp_fd_ptr = -1;
  }
  if (root_fd >= 0 && fchdir(root_fd) == 0) {
    if (umount2("tmp", MNT_DETACH | UMOUNT_NOFOLLOW) < 0) {
      /* Best-effort unmount during error unwind. */
    }
  }
}

static int
install_mount(
    int ns_fd,
    const char* src,
    const char* child_name,
    uint64_t attributes,
    int lock_tmp,
    int verify_snapshot_cuda)
{
  struct stat expected_cuda_st;
  memset(&expected_cuda_st, 0, sizeof(expected_cuda_st));
  if (verify_snapshot_cuda) {
    int cuda_src_fd = open(SNAPSHOT_CUDA_SOURCE, O_RDONLY | O_DIRECTORY | O_NOFOLLOW | O_CLOEXEC);
    if (cuda_src_fd < 0) {
      fprintf(stderr, "open %s: %s\n", SNAPSHOT_CUDA_SOURCE, strerror(errno));
      return 1;
    }
    if (fstat(cuda_src_fd, &expected_cuda_st) < 0) {
      fprintf(stderr, "fstat %s: %s\n", SNAPSHOT_CUDA_SOURCE, strerror(errno));
      close(cuda_src_fd);
      return 1;
    }
    close(cuda_src_fd);
  }

  int proc_fd_dir = -1;
  if (lock_tmp) {
    proc_fd_dir = open("/proc/self/fd", O_RDONLY | O_DIRECTORY | O_CLOEXEC);
    if (proc_fd_dir < 0) {
      fprintf(stderr, "open /proc/self/fd: %s\n", strerror(errno));
      return 1;
    }
  }

  int tree_fd = (int)syscall(
      __NR_open_tree,
      AT_FDCWD,
      src,
      OPEN_TREE_CLONE | O_CLOEXEC);
  if (tree_fd < 0) {
    fprintf(stderr, "open_tree %s: %s\n", src, strerror(errno));
    if (proc_fd_dir >= 0)
      close(proc_fd_dir);
    return 1;
  }

  struct stat expected_src_st;
  if (fstat(tree_fd, &expected_src_st) < 0) {
    fprintf(stderr, "fstat open_tree %s: %s\n", src, strerror(errno));
    close(tree_fd);
    if (proc_fd_dir >= 0)
      close(proc_fd_dir);
    return 1;
  }

  struct mount_attr attr = {.attr_set = attributes};
  if (syscall(__NR_mount_setattr, tree_fd, "", AT_EMPTY_PATH, &attr, sizeof attr) < 0) {
    fprintf(stderr, "mount_setattr %s: %s\n", src, strerror(errno));
    close(tree_fd);
    if (proc_fd_dir >= 0)
      close(proc_fd_dir);
    return 1;
  }

  if (setns(ns_fd, CLONE_NEWNS) < 0) {
    fprintf(stderr, "setns fd %d: %s\n", ns_fd, strerror(errno));
    close(tree_fd);
    if (proc_fd_dir >= 0)
      close(proc_fd_dir);
    return 1;
  }

  int root_fd = open("/", O_RDONLY | O_DIRECTORY | O_CLOEXEC);
  if (root_fd < 0) {
    fprintf(stderr, "open /: %s\n", strerror(errno));
    close(tree_fd);
    if (proc_fd_dir >= 0)
      close(proc_fd_dir);
    return 1;
  }

  int tmp_fd = ensure_strict_tmp_dir(root_fd);
  if (tmp_fd < 0) {
    close(root_fd);
    close(tree_fd);
    if (proc_fd_dir >= 0)
      close(proc_fd_dir);
    return 1;
  }

  int did_lock_tmp = 0;
  if (lock_tmp) {
    int already_mount_root = is_fd_mount_root(root_fd, tmp_fd);
    if (already_mount_root < 0) {
      close(tmp_fd);
      close(root_fd);
      close(tree_fd);
      close(proc_fd_dir);
      return 1;
    }
    if (already_mount_root == 0) {
      struct stat orig_tmp_st;
      if (fstat(tmp_fd, &orig_tmp_st) < 0) {
        fprintf(stderr, "fstat /tmp before self-bind: %s\n", strerror(errno));
        close(tmp_fd);
        close(root_fd);
        close(tree_fd);
        close(proc_fd_dir);
        return 1;
      }

      char fd_rel[32];
      snprintf(fd_rel, sizeof(fd_rel), "%d", tmp_fd);
      if (fchdir(proc_fd_dir) < 0) {
        fprintf(stderr, "fchdir host /proc/self/fd: %s\n", strerror(errno));
        close(tmp_fd);
        close(root_fd);
        close(tree_fd);
        close(proc_fd_dir);
        return 1;
      }
      if (mount(fd_rel, fd_rel, NULL, MS_BIND | MS_REC, NULL) < 0) {
        fprintf(stderr, "self-bind /tmp: %s\n", strerror(errno));
        restore_cwd_best_effort(root_fd);
        close(tmp_fd);
        close(root_fd);
        close(tree_fd);
        close(proc_fd_dir);
        return 1;
      }
      if (fchdir(root_fd) < 0) {
        fprintf(stderr, "fchdir / after self-bind /tmp: %s\n", strerror(errno));
        if (fchdir(proc_fd_dir) == 0)
          (void)umount2(fd_rel, MNT_DETACH);
        close(tmp_fd);
        close(root_fd);
        close(tree_fd);
        close(proc_fd_dir);
        return 1;
      }

      int locked_tmp_fd = open_strict_dir_in_root(root_fd, "tmp");
      if (locked_tmp_fd < 0) {
        fprintf(stderr, "re-open self-bound /tmp: %s\n", strerror(errno));
        if (fchdir(proc_fd_dir) == 0) {
          (void)umount2(fd_rel, MNT_DETACH);
          restore_cwd_best_effort(root_fd);
        }
        close(tmp_fd);
        close(root_fd);
        close(tree_fd);
        close(proc_fd_dir);
        return 1;
      }

      struct stat locked_tmp_st;
      int locked_is_root = is_fd_mount_root(root_fd, locked_tmp_fd);
      if (locked_is_root != 1 || fstat(locked_tmp_fd, &locked_tmp_st) < 0 ||
          locked_tmp_st.st_dev != orig_tmp_st.st_dev ||
          locked_tmp_st.st_ino != orig_tmp_st.st_ino) {
        fprintf(stderr, "concurrent /tmp rename detected during self-bind lock\n");
        close(locked_tmp_fd);
        if (fchdir(proc_fd_dir) == 0) {
          (void)umount2(fd_rel, MNT_DETACH);
          restore_cwd_best_effort(root_fd);
        }
        close(tmp_fd);
        close(root_fd);
        close(tree_fd);
        close(proc_fd_dir);
        return 1;
      }

      char locked_rel[32];
      snprintf(locked_rel, sizeof(locked_rel), "%d", locked_tmp_fd);
      if (fchdir(proc_fd_dir) < 0 ||
          mount(NULL, locked_rel, NULL, MS_REC | MS_PRIVATE, NULL) < 0) {
        fprintf(stderr, "mark self-bound /tmp MS_PRIVATE: %s\n", strerror(errno));
        restore_cwd_best_effort(root_fd);
        close(locked_tmp_fd);
        close(tmp_fd);
        (void)umount2("tmp", MNT_DETACH | UMOUNT_NOFOLLOW);
        close(root_fd);
        close(tree_fd);
        close(proc_fd_dir);
        return 1;
      }
      if (fchdir(root_fd) < 0) {
        fprintf(stderr, "fchdir / after MS_PRIVATE /tmp: %s\n", strerror(errno));
        if (fchdir(proc_fd_dir) == 0)
          (void)umount2(locked_rel, MNT_DETACH);
        close(locked_tmp_fd);
        close(tmp_fd);
        close(root_fd);
        close(tree_fd);
        close(proc_fd_dir);
        return 1;
      }
      close(tmp_fd);
      tmp_fd = locked_tmp_fd;
      did_lock_tmp = 1;
    }
    close(proc_fd_dir);
    proc_fd_dir = -1;

    /* CRITICAL RACE CLOSURE: /tmp is now confirmed to be a mount root so kernel
     * d_mountpoint("/tmp") rejects rename("/tmp", ...) with EBUSY. Verify any
     * pre-mounted /tmp/snapshot-cuda matches host SNAPSHOT_CUDA_SOURCE. */
    if (verify_snapshot_cuda) {
      if (verify_mounted_dir_in_root(
              root_fd,
              tmp_fd,
              "tmp/" SNAPSHOT_CUDA_CHILD_NAME,
              &expected_cuda_st) < 0) {
        if (did_lock_tmp)
          unwind_locked_tmp(root_fd, &tmp_fd);
        if (tmp_fd >= 0)
          close(tmp_fd);
        close(root_fd);
        close(tree_fd);
        return 1;
      }
    }
  }

  int created = 0;
  if (mkdirat(tmp_fd, child_name, 0700) == 0) {
    created = 1;
  } else if (errno != EEXIST) {
    fprintf(stderr, "mkdirat /tmp/%s: %s\n", child_name, strerror(errno));
    if (did_lock_tmp)
      unwind_locked_tmp(root_fd, &tmp_fd);
    if (tmp_fd >= 0)
      close(tmp_fd);
    close(root_fd);
    close(tree_fd);
    return 1;
  }

  char rel_dst[128];
  int n = snprintf(rel_dst, sizeof(rel_dst), "tmp/%s", child_name);
  if (n < 0 || (size_t)n >= sizeof(rel_dst)) {
    fprintf(stderr, "destination path overflow: %s\n", child_name);
    if (created)
      (void)unlinkat(tmp_fd, child_name, AT_REMOVEDIR);
    if (did_lock_tmp)
      unwind_locked_tmp(root_fd, &tmp_fd);
    if (tmp_fd >= 0)
      close(tmp_fd);
    close(root_fd);
    close(tree_fd);
    return 1;
  }

  int dst_fd = open_strict_dir_in_root(root_fd, rel_dst);
  if (dst_fd < 0) {
    fprintf(stderr, "openat2 /%s: %s\n", rel_dst, strerror(errno));
    if (created)
      (void)unlinkat(tmp_fd, child_name, AT_REMOVEDIR);
    if (did_lock_tmp)
      unwind_locked_tmp(root_fd, &tmp_fd);
    if (tmp_fd >= 0)
      close(tmp_fd);
    close(root_fd);
    close(tree_fd);
    return 1;
  }

  if (syscall(
          __NR_move_mount,
          tree_fd,
          "",
          dst_fd,
          "",
          MOVE_MOUNT_F_EMPTY_PATH | MOVE_MOUNT_T_EMPTY_PATH) < 0) {
    fprintf(stderr, "move_mount -> /%s: %s\n", rel_dst, strerror(errno));
    close(dst_fd);
    close(tree_fd);
    if (created)
      (void)unlinkat(tmp_fd, child_name, AT_REMOVEDIR);
    if (did_lock_tmp)
      unwind_locked_tmp(root_fd, &tmp_fd);
    if (tmp_fd >= 0)
      close(tmp_fd);
    close(root_fd);
    return 1;
  }
  close(tree_fd);

  if (verify_mounted_dir_in_root(root_fd, tmp_fd, rel_dst, &expected_src_st) < 0) {
    if (fchdir(dst_fd) == 0) {
      (void)umount2(".", MNT_DETACH);
      restore_cwd_best_effort(root_fd);
    } else if (fchdir(tmp_fd) == 0) {
      (void)umount2(child_name, MNT_DETACH | UMOUNT_NOFOLLOW);
      restore_cwd_best_effort(root_fd);
    }
    close(dst_fd);
    if (created)
      (void)unlinkat(tmp_fd, child_name, AT_REMOVEDIR);
    if (did_lock_tmp)
      unwind_locked_tmp(root_fd, &tmp_fd);
    if (tmp_fd >= 0)
      close(tmp_fd);
    close(root_fd);
    return 1;
  }
  close(dst_fd);

  close(tmp_fd);
  close(root_fd);
  printf("created_dst=%d\n", created);
  if (did_lock_tmp)
    printf("locked_tmp=1\n");
  return 0;
}

static int
remove_mount(int ns_fd, const char* child_name, int created, int locked_tmp)
{
  if (setns(ns_fd, CLONE_NEWNS) < 0) {
    fprintf(stderr, "setns fd %d: %s\n", ns_fd, strerror(errno));
    return 1;
  }

  int root_fd = open("/", O_RDONLY | O_DIRECTORY | O_CLOEXEC);
  if (root_fd < 0) {
    fprintf(stderr, "open /: %s\n", strerror(errno));
    return 1;
  }

  int tmp_fd = open_strict_dir_in_root(root_fd, "tmp");
  if (tmp_fd < 0) {
    if (errno == ENOENT) {
      close(root_fd);
      return 0;
    }
    fprintf(stderr, "openat2 /tmp for unmount: %s\n", strerror(errno));
    close(root_fd);
    return 1;
  }

  if (fchdir(tmp_fd) < 0) {
    fprintf(stderr, "fchdir /tmp for unmount: %s\n", strerror(errno));
    close(tmp_fd);
    close(root_fd);
    return 1;
  }
  if (umount2(child_name, MNT_DETACH | UMOUNT_NOFOLLOW) < 0 && errno != ENOENT && errno != EINVAL) {
    fprintf(stderr, "umount2 /tmp/%s: %s\n", child_name, strerror(errno));
    restore_cwd_best_effort(root_fd);
    close(tmp_fd);
    close(root_fd);
    return 1;
  }
  if (created)
    (void)unlinkat(tmp_fd, child_name, AT_REMOVEDIR);

  if (fchdir(root_fd) < 0) {
    fprintf(stderr, "fchdir / after child unmount: %s\n", strerror(errno));
    close(tmp_fd);
    close(root_fd);
    return 1;
  }
  close(tmp_fd);

  if (locked_tmp) {
    if (umount2("tmp", MNT_DETACH | UMOUNT_NOFOLLOW) < 0 && errno != ENOENT && errno != EINVAL) {
      fprintf(stderr, "umount2 /tmp lock: %s\n", strerror(errno));
      close(root_fd);
      return 1;
    }
  }

  close(root_fd);
  return 0;
}

static int
mount_bundle(int argc, char* argv[])
{
  if (argc != 3 && argc != 4) {
    fprintf(stderr, "usage: ns-bind-mount mount-bundle-fd <namespace-fd> [--verify-snapshot-cuda]\n");
    return 1;
  }
  int verify_snapshot_cuda = 0;
  if (argc == 4) {
    if (strcmp(argv[3], "--verify-snapshot-cuda") != 0) {
      fprintf(stderr, "usage: ns-bind-mount mount-bundle-fd <namespace-fd> [--verify-snapshot-cuda]\n");
      return 1;
    }
    verify_snapshot_cuda = 1;
  }
  int ns_fd = parse_fd(argv[2]);
  if (ns_fd < 0)
    return 1;
  return install_mount(
      ns_fd,
      BUNDLE_SOURCE,
      BUNDLE_CHILD_NAME,
      MOUNT_ATTR_RDONLY | MOUNT_ATTR_NOSUID | MOUNT_ATTR_NODEV,
      1,
      verify_snapshot_cuda);
}

static int
mount_snapshot_cuda(int argc, char* argv[])
{
  if (argc != 3) {
    fprintf(stderr, "usage: ns-bind-mount mount-snapshot-cuda-fd <namespace-fd>\n");
    return 1;
  }
  int ns_fd = parse_fd(argv[2]);
  if (ns_fd < 0)
    return 1;
  /* Do not self-bind /tmp as a mount root when mounting
   * /tmp/snapshot-cuda into PlaceholderMntNS or ColdRestart containers so
   * workload rename()/link() calls across /tmp do not fail with EXDEV. */
  return install_mount(
      ns_fd,
      SNAPSHOT_CUDA_SOURCE,
      SNAPSHOT_CUDA_CHILD_NAME,
      MOUNT_ATTR_RDONLY | MOUNT_ATTR_NOSUID | MOUNT_ATTR_NODEV,
      0,
      0);
}

static int
mount_checkpoint(int argc, char* argv[])
{
  if (argc != 4) {
    fprintf(stderr, "usage: ns-bind-mount mount-checkpoint-fd <namespace-fd> <checkpoint-path>\n");
    return 1;
  }
  int ns_fd = parse_fd(argv[2]);
  if (ns_fd < 0 || check_checkpoint_path(argv[3]) < 0)
    return 1;
  return install_mount(
      ns_fd,
      argv[3],
      CHECKPOINT_CHILD_NAME,
      MOUNT_ATTR_RDONLY | MOUNT_ATTR_NOSUID | MOUNT_ATTR_NODEV | MOUNT_ATTR_NOEXEC,
      0,
      0);
}

static int
mount_pagebroker(int argc, char* argv[])
{
  if (argc != 4) {
    fprintf(stderr, "usage: ns-bind-mount mount-pagebroker-fd <namespace-fd> <staging-path>\n");
    return 1;
  }
  int ns_fd = parse_fd(argv[2]);
  if (ns_fd < 0 || check_pagebroker_path(argv[3]) < 0)
    return 1;
  return install_mount(
      ns_fd,
      argv[3],
      PAGEBROKER_CHILD_NAME,
      MOUNT_ATTR_RDONLY | MOUNT_ATTR_NOSUID | MOUNT_ATTR_NODEV | MOUNT_ATTR_NOEXEC,
      0,
      0);
}

static int
unmount_bundle(int argc, char* argv[])
{
  const char* usage =
      "usage: ns-bind-mount unmount-bundle-fd <namespace-fd> [created] [locked_tmp]";
  if (argc < 3 || argc > 5) {
    fprintf(stderr, "%s\n", usage);
    return 1;
  }
  int ns_fd = parse_fd(argv[2]);
  if (ns_fd < 0)
    return 1;
  int created = 0;
  int locked_tmp = 0;
  for (int i = 3; i < argc; i++) {
    if (strcmp(argv[i], "created") == 0 && !created) {
      created = 1;
    } else if (strcmp(argv[i], "locked_tmp") == 0 && !locked_tmp) {
      locked_tmp = 1;
    } else {
      fprintf(stderr, "%s\n", usage);
      return 1;
    }
  }
  return remove_mount(ns_fd, BUNDLE_CHILD_NAME, created, locked_tmp);
}

static int
unmount_role(int argc, char* argv[], const char* child_name, const char* usage)
{
  if (argc < 3 || argc > 5) {
    fprintf(stderr, "%s\n", usage);
    return 1;
  }
  int ns_fd = parse_fd(argv[2]);
  if (ns_fd < 0)
    return 1;
  int created = 0;
  int locked_tmp = 0;
  for (int i = 3; i < argc; i++) {
    if (strcmp(argv[i], "created") == 0 && !created) {
      created = 1;
    } else if (strcmp(argv[i], "locked_tmp") == 0 && !locked_tmp) {
      locked_tmp = 1;
    } else {
      fprintf(stderr, "%s\n", usage);
      return 1;
    }
  }
  return remove_mount(ns_fd, child_name, created, locked_tmp);
}

int
main(int argc, char* argv[])
{
  if (argc < 2) {
    fprintf(stderr, "missing role command\n");
    return 1;
  }
  if (strcmp(argv[1], "mount-bundle-fd") == 0)
    return mount_bundle(argc, argv);
  if (strcmp(argv[1], "mount-snapshot-cuda-fd") == 0)
    return mount_snapshot_cuda(argc, argv);
  if (strcmp(argv[1], "mount-checkpoint-fd") == 0)
    return mount_checkpoint(argc, argv);
  if (strcmp(argv[1], "mount-pagebroker-fd") == 0)
    return mount_pagebroker(argc, argv);
  if (strcmp(argv[1], "unmount-bundle-fd") == 0)
    return unmount_bundle(argc, argv);
  if (strcmp(argv[1], "unmount-snapshot-cuda-fd") == 0)
    return unmount_role(
        argc,
        argv,
        SNAPSHOT_CUDA_CHILD_NAME,
        "usage: ns-bind-mount unmount-snapshot-cuda-fd <namespace-fd> [created] [locked_tmp]");
  if (strcmp(argv[1], "unmount-checkpoint-fd") == 0)
    return unmount_role(
        argc,
        argv,
        CHECKPOINT_CHILD_NAME,
        "usage: ns-bind-mount unmount-checkpoint-fd <namespace-fd> [created] [locked_tmp]");
  if (strcmp(argv[1], "unmount-pagebroker-fd") == 0)
    return unmount_role(
        argc,
        argv,
        PAGEBROKER_CHILD_NAME,
        "usage: ns-bind-mount unmount-pagebroker-fd <namespace-fd> [created] [locked_tmp]");

  fprintf(stderr, "unknown role command: %s\n", argv[1]);
  return 1;
}
