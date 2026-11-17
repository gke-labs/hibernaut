/*
 * Copyright 2026 Google LLC
 * SPDX-License-Identifier: Apache-2.0
 *
 * criu-agent-nsenter enters pre-opened target container UTS, IPC, network, and
 * PID namespaces while keeping the caller's read-only hibernaut-agent root
 * filesystem ("/") inside a private MS_SLAVE mount namespace clone. When
 * --target-mnt-ns-fd is supplied, it also creates an unshared staging clone of
 * that mount namespace (preserving external mount peer groups for CRIU mount-v2)
 * at the same descriptor number before entering the target PID namespace.
 */

#define _GNU_SOURCE
#include <errno.h>
#include <fcntl.h>
#include <limits.h>
#include <linux/capability.h>
#include <sched.h>
#include <signal.h>
#include <stdint.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <sys/mount.h>
#include <sys/prctl.h>
#include <sys/socket.h>
#include <sys/stat.h>
#include <sys/syscall.h>
#include <sys/types.h>
#include <sys/wait.h>
#include <unistd.h>

extern char** environ;

#ifndef AT_EMPTY_PATH
#define AT_EMPTY_PATH 0x1000
#endif
#ifndef PR_CAP_AMBIENT
#define PR_CAP_AMBIENT 47
#endif
#ifndef PR_CAP_AMBIENT_CLEAR_ALL
#define PR_CAP_AMBIENT_CLEAR_ALL 4
#endif

#ifndef UMOUNT_NOFOLLOW
#define UMOUNT_NOFOLLOW 8
#endif
#ifndef FSOPEN_CLOEXEC
#define FSOPEN_CLOEXEC 0x00000001
#endif
#ifndef FSCONFIG_CMD_CREATE
#define FSCONFIG_CMD_CREATE 6
#endif
#ifndef FSMOUNT_CLOEXEC
#define FSMOUNT_CLOEXEC 0x00000001
#endif
#ifndef MOUNT_ATTR_RDONLY
#define MOUNT_ATTR_RDONLY 0x00000001
#endif
#ifndef MOUNT_ATTR_NOSUID
#define MOUNT_ATTR_NOSUID 0x00000002
#endif
#ifndef MOUNT_ATTR_NODEV
#define MOUNT_ATTR_NODEV 0x00000004
#endif
#ifndef MOUNT_ATTR_NOEXEC
#define MOUNT_ATTR_NOEXEC 0x00000008
#endif
#ifndef MOVE_MOUNT_F_EMPTY_PATH
#define MOVE_MOUNT_F_EMPTY_PATH 0x00000004
#endif

static volatile sig_atomic_t g_child_pid = 0;

static void
forward_signal(int sig)
{
  pid_t pid = (pid_t)g_child_pid;
  if (pid > 0) {
    (void)kill(pid, sig);
  }
}

static int
print_usage(FILE* stream)
{
  return fprintf(
             stream,
             "Usage: criu-agent-nsenter [options] -- <prog> [args...]\n"
             "  --pid-ns-fd <fd>         Target PID namespace FD\n"
             "  --uts-ns-fd <fd>         Target UTS namespace FD\n"
             "  --ipc-ns-fd <fd>         Target IPC namespace FD\n"
             "  --net-ns-fd <fd>         Target network namespace FD\n"
             "  --target-mnt-ns-fd <fd>  Target mount namespace FD (replaced in place with unshared staging clone)\n"
             "  --mnt-ns-fd <fd>         Enter target mount namespace directly in child\n"
             "  --root-fd <fd>           chroot + chdir(\"/\") into target directory FD in child\n"
             "  --drop-caps              Drop dangerous capabilities and set PR_SET_NO_NEW_PRIVS before exec\n"
             "  --keep-guard-cap-until-prctl  Retain CAP_SYS_PTRACE across execve when --drop-caps is set\n"
             "  --exec-fd <fd>           Pinned executable FD to execveat/fexecve\n") < 0
             ? 1
             : 0;
}

static int
parse_fd_arg(const char* raw, int* out_fd)
{
  char* end = NULL;
  long val;

  if (raw == NULL || raw[0] == '\0') {
    return -1;
  }
  errno = 0;
  val = strtol(raw, &end, 10);
  if (errno != 0 || end == raw || *end != '\0' || val < 0 || val > INT_MAX) {
    return -1;
  }
  *out_fd = (int)val;
  return 0;
}

static int
send_fd(int sock, int fd_to_send)
{
  struct msghdr msg;
  struct iovec iov;
  char payload = 'M';
  union {
    char buf[CMSG_SPACE(sizeof(int))];
    struct cmsghdr align;
  } ctrl;
  struct cmsghdr* cmsg;

  memset(&msg, 0, sizeof(msg));
  memset(&ctrl, 0, sizeof(ctrl));

  iov.iov_base = &payload;
  iov.iov_len = 1;
  msg.msg_iov = &iov;
  msg.msg_iovlen = 1;
  msg.msg_control = ctrl.buf;
  msg.msg_controllen = sizeof(ctrl.buf);

  cmsg = CMSG_FIRSTHDR(&msg);
  cmsg->cmsg_level = SOL_SOCKET;
  cmsg->cmsg_type = SCM_RIGHTS;
  cmsg->cmsg_len = CMSG_LEN(sizeof(int));
  memcpy(CMSG_DATA(cmsg), &fd_to_send, sizeof(int));

  for (;;) {
    ssize_t n = sendmsg(sock, &msg, MSG_NOSIGNAL);
    if (n == 1) {
      return 0;
    }
    if (n < 0 && errno == EINTR) {
      continue;
    }
    return -1;
  }
}

static int
recv_fd(int sock)
{
  struct msghdr msg;
  struct iovec iov;
  char payload = '\0';
  union {
    char buf[CMSG_SPACE(sizeof(int))];
    struct cmsghdr align;
  } ctrl;
  struct cmsghdr* cmsg;
  int received_fd = -1;

  memset(&msg, 0, sizeof(msg));
  memset(&ctrl, 0, sizeof(ctrl));

  iov.iov_base = &payload;
  iov.iov_len = 1;
  msg.msg_iov = &iov;
  msg.msg_iovlen = 1;
  msg.msg_control = ctrl.buf;
  msg.msg_controllen = sizeof(ctrl.buf);

  for (;;) {
    ssize_t n = recvmsg(sock, &msg, MSG_CMSG_CLOEXEC);
    if (n < 0) {
      if (errno == EINTR) {
        continue;
      }
      return -1;
    }
    if (n == 0) {
      return -1;
    }
    break;
  }

  for (cmsg = CMSG_FIRSTHDR(&msg); cmsg != NULL; cmsg = CMSG_NXTHDR(&msg, cmsg)) {
    if (cmsg->cmsg_level == SOL_SOCKET &&
        cmsg->cmsg_type == SCM_RIGHTS &&
        cmsg->cmsg_len == CMSG_LEN(sizeof(int))) {
      memcpy(&received_fd, CMSG_DATA(cmsg), sizeof(int));
      break;
    }
  }
  return received_fd;
}

static int
clone_staging_mntns_in_place(int target_mnt_fd)
{
  struct stat orig_st;
  struct stat staged_st;
  int sv[2];
  pid_t pid;
  int status = 0;
  int staged_fd = -1;

  if (fstat(target_mnt_fd, &orig_st) < 0) {
    fprintf(stderr, "criu-agent-nsenter: fstat target mntns fd %d: %s\n",
            target_mnt_fd, strerror(errno));
    return -1;
  }
  if (socketpair(AF_UNIX, SOCK_DGRAM | SOCK_CLOEXEC, 0, sv) < 0) {
    fprintf(stderr, "criu-agent-nsenter: socketpair: %s\n", strerror(errno));
    return -1;
  }

  pid = fork();
  if (pid < 0) {
    fprintf(stderr, "criu-agent-nsenter: fork staging mntns helper: %s\n", strerror(errno));
    (void)close(sv[0]);
    (void)close(sv[1]);
    return -1;
  }

  if (pid == 0) {
    int proc_ns_dir;
    int new_mnt_fd;

    (void)close(sv[0]);
    /* Pin /proc/self/ns in the caller's trusted /proc before switching mntns. */
    proc_ns_dir = open("/proc/self/ns", O_RDONLY | O_DIRECTORY | O_CLOEXEC);
    if (proc_ns_dir < 0) {
      fprintf(stderr, "criu-agent-nsenter: open /proc/self/ns: %s\n", strerror(errno));
      _exit(1);
    }
    if (setns(target_mnt_fd, CLONE_NEWNS) < 0) {
      fprintf(stderr, "criu-agent-nsenter: setns target mntns fd %d: %s\n",
              target_mnt_fd, strerror(errno));
      _exit(1);
    }
    /*
     * Unshare a staging mount namespace without changing "/" propagation to
     * MS_PRIVATE: CRIU mount-v2 requires external mounts in the target mntns
     * to retain containerd's shared/slave peer-group metadata.
     */
    if (unshare(CLONE_NEWNS) < 0) {
      fprintf(stderr, "criu-agent-nsenter: unshare staging mntns: %s\n", strerror(errno));
      _exit(1);
    }
    new_mnt_fd = openat(proc_ns_dir, "mnt", O_RDONLY | O_CLOEXEC);
    if (new_mnt_fd < 0) {
      fprintf(stderr, "criu-agent-nsenter: openat staged mntns: %s\n", strerror(errno));
      _exit(1);
    }
    (void)close(proc_ns_dir);
    if (send_fd(sv[1], new_mnt_fd) < 0) {
      fprintf(stderr, "criu-agent-nsenter: send staged mntns fd: %s\n", strerror(errno));
      (void)close(new_mnt_fd);
      _exit(1);
    }
    (void)close(new_mnt_fd);
    (void)close(sv[1]);
    _exit(0);
  }

  (void)close(sv[1]);
  staged_fd = recv_fd(sv[0]);
  (void)close(sv[0]);

  while (waitpid(pid, &status, 0) < 0) {
    if (errno == EINTR) {
      continue;
    }
    fprintf(stderr, "criu-agent-nsenter: waitpid staging helper: %s\n", strerror(errno));
    if (staged_fd >= 0) {
      (void)close(staged_fd);
    }
    return -1;
  }
  if (!WIFEXITED(status) || WEXITSTATUS(status) != 0 || staged_fd < 0) {
    fprintf(stderr, "criu-agent-nsenter: staging mntns helper failed (status=%d fd=%d)\n",
            status, staged_fd);
    if (staged_fd >= 0) {
      (void)close(staged_fd);
    }
    return -1;
  }

  if (fstat(staged_fd, &staged_st) < 0) {
    fprintf(stderr, "criu-agent-nsenter: fstat staged mntns fd: %s\n", strerror(errno));
    (void)close(staged_fd);
    return -1;
  }
  if (staged_st.st_dev == orig_st.st_dev && staged_st.st_ino == orig_st.st_ino) {
    fprintf(stderr, "criu-agent-nsenter: staged mntns inode matches placeholder mntns\n");
    (void)close(staged_fd);
    return -1;
  }

  if (staged_fd != target_mnt_fd) {
    if (dup2(staged_fd, target_mnt_fd) < 0) {
      fprintf(stderr, "criu-agent-nsenter: dup2 staged mntns onto fd %d: %s\n",
              target_mnt_fd, strerror(errno));
      (void)close(staged_fd);
      return -1;
    }
    (void)close(staged_fd);
  } else if (fcntl(target_mnt_fd, F_SETFD, 0) < 0) {
    fprintf(stderr, "criu-agent-nsenter: clear FD_CLOEXEC on fd %d: %s\n",
            target_mnt_fd, strerror(errno));
    return -1;
  }

  return 0;
}

static int
fd_in_keep_set(int fd, const int* keep_fds, size_t keep_count)
{
  for (size_t i = 0; i < keep_count; ++i) {
    if (keep_fds[i] >= 0 && fd == keep_fds[i]) {
      return 1;
    }
  }
  return 0;
}

static int
enter_and_close_ns(int fd, int nstype, const char* label, const int* keep_fds, size_t keep_count)
{
  if (fd < 0) {
    return 0;
  }
  if (setns(fd, nstype) < 0) {
    fprintf(stderr, "criu-agent-nsenter: setns %s (fd %d): %s\n",
            label, fd, strerror(errno));
    return -1;
  }
  if (!fd_in_keep_set(fd, keep_fds, keep_count)) {
    (void)close(fd);
  }
  return 0;
}

static int
drop_caps_and_set_no_new_privs(int keep_guard_cap_until_prctl)
{
  /*
   * Retain CAP_DAC_OVERRIDE so root-invoked cuinterpose-coordinator can
   * connect to non-root 0600 workload sockets inside /tmp while dropping
   * CAP_DAC_READ_SEARCH (blocking open_by_handle_at), CAP_SYS_ADMIN,
   * CAP_SYS_MODULE, CAP_SYS_RAWIO, CAP_SYS_BOOT, CAP_MAC_ADMIN,
   * CAP_NET_ADMIN, CAP_SETUID, CAP_SETGID, CAP_SETPCAP, and other host
   * capabilities. When keep_guard_cap_until_prctl is set, also retain
   * CAP_SYS_PTRACE across execveat/fexecve so kernel ptrace_may_access
   * blocks container-root ptrace/procfs access during the post-execve
   * dumpable=1 window until cuinterpose-coordinator sets PR_SET_DUMPABLE=0
   * and drops CAP_SYS_PTRACE itself.
   */
  uint64_t keep_mask = (1ULL << CAP_DAC_OVERRIDE);
  struct __user_cap_header_struct hdr;
  struct __user_cap_data_struct data[2];

  if (keep_guard_cap_until_prctl) {
    keep_mask |= (1ULL << CAP_SYS_PTRACE);
  }

  (void)prctl(PR_CAP_AMBIENT, PR_CAP_AMBIENT_CLEAR_ALL, 0, 0, 0);

  for (int cap = 0; cap < 64; ++cap) {
    if ((keep_mask >> cap) & 1ULL) {
      continue;
    }
    if (prctl(PR_CAPBSET_READ, cap, 0, 0, 0) < 0) {
      if (errno == EINVAL) {
        break;
      }
      continue;
    }
    if (prctl(PR_CAPBSET_DROP, cap, 0, 0, 0) < 0 && errno != EPERM && errno != EINVAL) {
      fprintf(stderr, "criu-agent-nsenter: PR_CAPBSET_DROP(%d): %s\n",
              cap, strerror(errno));
      return -1;
    }
  }

  memset(&hdr, 0, sizeof(hdr));
  memset(data, 0, sizeof(data));
  hdr.version = _LINUX_CAPABILITY_VERSION_3;
  hdr.pid = 0;
  if (syscall(SYS_capget, &hdr, data) < 0) {
    fprintf(stderr, "criu-agent-nsenter: capget: %s\n", strerror(errno));
    return -1;
  }

  data[0].permitted &= (uint32_t)(keep_mask & 0xffffffffU);
  data[0].effective &= (uint32_t)(keep_mask & 0xffffffffU);
  data[0].inheritable = 0;
  data[1].permitted = 0;
  data[1].effective = 0;
  data[1].inheritable = 0;
  if (syscall(SYS_capset, &hdr, data) < 0) {
    fprintf(stderr, "criu-agent-nsenter: capset: %s\n", strerror(errno));
    return -1;
  }

  if (prctl(PR_SET_NO_NEW_PRIVS, 1, 0, 0, 0) < 0) {
    fprintf(stderr, "criu-agent-nsenter: PR_SET_NO_NEW_PRIVS: %s\n", strerror(errno));
    return -1;
  }
  return 0;
}

static int
mount_target_proc(void)
{
  int fsfd = -1;
  int mntfd = -1;

  (void)mount(NULL, "/proc", NULL, MS_REC | MS_PRIVATE, NULL);

#if defined(__NR_fsopen) && defined(__NR_fsconfig) && defined(__NR_fsmount) && defined(__NR_move_mount)
  fsfd = (int)syscall(__NR_fsopen, "proc", FSOPEN_CLOEXEC);
  if (fsfd >= 0) {
    if (syscall(__NR_fsconfig, fsfd, FSCONFIG_CMD_CREATE, NULL, NULL, 0) == 0) {
      mntfd = (int)syscall(__NR_fsmount, fsfd, FSMOUNT_CLOEXEC,
                           MOUNT_ATTR_NOSUID | MOUNT_ATTR_NODEV | MOUNT_ATTR_NOEXEC);
    }
    (void)close(fsfd);
  }
  if (mntfd >= 0) {
    (void)umount2("/proc", MNT_DETACH | UMOUNT_NOFOLLOW);
    if (syscall(__NR_move_mount, mntfd, "", AT_FDCWD, "/proc", MOVE_MOUNT_F_EMPTY_PATH) == 0) {
      (void)close(mntfd);
      return 0;
    }
    (void)close(mntfd);
  }
#endif

  /* Fallback: mount fresh procfs directly over private /proc while old /proc is still visible. */
  if (mount("proc", "/proc", "proc", MS_NOSUID | MS_NODEV | MS_NOEXEC, NULL) < 0) {
    return -1;
  }
  return 0;
}

int
main(int argc, char** argv)
{
  int pid_ns_fd = -1;
  int uts_ns_fd = -1;
  int ipc_ns_fd = -1;
  int net_ns_fd = -1;
  int target_mnt_ns_fd = -1;
  int mnt_ns_fd = -1;
  int root_fd = -1;
  int drop_caps = 0;
  int keep_guard_cap_until_prctl = 0;
  int exec_fd = -1;
  int opt_idx = 1;
  sigset_t block_mask;
  sigset_t orig_mask;
  struct sigaction sa;
  pid_t child;
  int status = 0;
  static const int forwarded_sigs[] = {SIGTERM, SIGINT, SIGHUP, SIGQUIT};

  while (opt_idx < argc) {
    const char* arg = argv[opt_idx];
    if (strcmp(arg, "--") == 0) {
      ++opt_idx;
      break;
    }
    if (strcmp(arg, "--help") == 0 || strcmp(arg, "-h") == 0) {
      return print_usage(stdout);
    }
    if (strcmp(arg, "--drop-caps") == 0) {
      drop_caps = 1;
      ++opt_idx;
      continue;
    }
    if (strcmp(arg, "--keep-guard-cap-until-prctl") == 0) {
      keep_guard_cap_until_prctl = 1;
      ++opt_idx;
      continue;
    }
    if (strncmp(arg, "--", 2) != 0) {
      break;
    }
    if (opt_idx + 1 >= argc) {
      return print_usage(stderr);
    }
    if (strcmp(arg, "--pid-ns-fd") == 0) {
      if (parse_fd_arg(argv[++opt_idx], &pid_ns_fd) < 0) {
        return print_usage(stderr);
      }
    } else if (strcmp(arg, "--uts-ns-fd") == 0) {
      if (parse_fd_arg(argv[++opt_idx], &uts_ns_fd) < 0) {
        return print_usage(stderr);
      }
    } else if (strcmp(arg, "--ipc-ns-fd") == 0) {
      if (parse_fd_arg(argv[++opt_idx], &ipc_ns_fd) < 0) {
        return print_usage(stderr);
      }
    } else if (strcmp(arg, "--net-ns-fd") == 0) {
      if (parse_fd_arg(argv[++opt_idx], &net_ns_fd) < 0) {
        return print_usage(stderr);
      }
    } else if (strcmp(arg, "--target-mnt-ns-fd") == 0) {
      if (parse_fd_arg(argv[++opt_idx], &target_mnt_ns_fd) < 0) {
        return print_usage(stderr);
      }
    } else if (strcmp(arg, "--mnt-ns-fd") == 0) {
      if (parse_fd_arg(argv[++opt_idx], &mnt_ns_fd) < 0) {
        return print_usage(stderr);
      }
    } else if (strcmp(arg, "--root-fd") == 0) {
      if (parse_fd_arg(argv[++opt_idx], &root_fd) < 0) {
        return print_usage(stderr);
      }
    } else if (strcmp(arg, "--exec-fd") == 0) {
      if (parse_fd_arg(argv[++opt_idx], &exec_fd) < 0) {
        return print_usage(stderr);
      }
    } else {
      return print_usage(stderr);
    }
    ++opt_idx;
  }

  if (opt_idx >= argc || (target_mnt_ns_fd >= 0 && mnt_ns_fd >= 0)) {
    return print_usage(stderr);
  }

  if (exec_fd >= 0) {
    struct stat st;
    if (fstat(exec_fd, &st) < 0) {
      fprintf(stderr, "criu-agent-nsenter: fstat exec fd %d: %s\n",
              exec_fd, strerror(errno));
      return 126;
    }
    if (!S_ISREG(st.st_mode)) {
      fprintf(stderr, "criu-agent-nsenter: exec fd %d is not a regular file\n", exec_fd);
      return 126;
    }
  }

  if (root_fd >= 0) {
    struct stat rst;
    if (fstat(root_fd, &rst) < 0) {
      fprintf(stderr, "criu-agent-nsenter: fstat root fd %d: %s\n",
              root_fd, strerror(errno));
      return 126;
    }
    if (!S_ISDIR(rst.st_mode)) {
      fprintf(stderr, "criu-agent-nsenter: root fd %d is not a directory\n", root_fd);
      return 126;
    }
  }

  if (target_mnt_ns_fd >= 0) {
    if (clone_staging_mntns_in_place(target_mnt_ns_fd) < 0) {
      return 126;
    }
  }

  {
    const int keep_fds[4] = {target_mnt_ns_fd, mnt_ns_fd, root_fd, exec_fd};
    if (enter_and_close_ns(uts_ns_fd, CLONE_NEWUTS, "uts", keep_fds, 4) < 0 ||
        enter_and_close_ns(ipc_ns_fd, CLONE_NEWIPC, "ipc", keep_fds, 4) < 0 ||
        enter_and_close_ns(net_ns_fd, CLONE_NEWNET, "net", keep_fds, 4) < 0 ||
        enter_and_close_ns(pid_ns_fd, CLONE_NEWPID, "pid", keep_fds, 4) < 0) {
      return 126;
    }
  }

  sigemptyset(&block_mask);
  for (size_t i = 0; i < sizeof(forwarded_sigs) / sizeof(forwarded_sigs[0]); ++i) {
    sigaddset(&block_mask, forwarded_sigs[i]);
  }
  if (sigprocmask(SIG_BLOCK, &block_mask, &orig_mask) < 0) {
    fprintf(stderr, "criu-agent-nsenter: sigprocmask: %s\n", strerror(errno));
    return 126;
  }

  child = fork();
  if (child < 0) {
    fprintf(stderr, "criu-agent-nsenter: fork child: %s\n", strerror(errno));
    return 126;
  }

  if (child == 0) {
    struct sigaction dflt_sa;
    memset(&dflt_sa, 0, sizeof(dflt_sa));
    dflt_sa.sa_handler = SIG_DFL;
    sigemptyset(&dflt_sa.sa_mask);
    for (size_t i = 0; i < sizeof(forwarded_sigs) / sizeof(forwarded_sigs[0]); ++i) {
      (void)sigaction(forwarded_sigs[i], &dflt_sa, NULL);
    }
    (void)sigprocmask(SIG_SETMASK, &orig_mask, NULL);

    if (mnt_ns_fd >= 0) {
      if (setns(mnt_ns_fd, CLONE_NEWNS) < 0) {
        fprintf(stderr, "criu-agent-nsenter: setns mnt (fd %d): %s\n",
                mnt_ns_fd, strerror(errno));
        _exit(126);
      }
      if (mnt_ns_fd != root_fd && mnt_ns_fd != exec_fd) {
        (void)close(mnt_ns_fd);
      }
      if (root_fd >= 0) {
        if (fchdir(root_fd) < 0 || chroot(".") < 0 || chdir("/") < 0) {
          fprintf(stderr, "criu-agent-nsenter: chroot root fd %d: %s\n",
                  root_fd, strerror(errno));
          _exit(126);
        }
        if (root_fd != exec_fd) {
          (void)close(root_fd);
        }
      }
    } else {
      if (unshare(CLONE_NEWNS) < 0) {
        fprintf(stderr, "criu-agent-nsenter: unshare agent mntns: %s\n", strerror(errno));
        _exit(126);
      }
      if (mount(NULL, "/", NULL, MS_REC | MS_SLAVE, NULL) < 0) {
        fprintf(stderr, "criu-agent-nsenter: mount / MS_REC|MS_SLAVE: %s\n", strerror(errno));
        _exit(126);
      }

      /* Isolate inherited host /proc and attach fresh target pidns procfs. */
      if (mount_target_proc() < 0) {
        fprintf(stderr, "criu-agent-nsenter: mount /proc: %s\n", strerror(errno));
        _exit(126);
      }
    }

    if (drop_caps) {
      if (drop_caps_and_set_no_new_privs(keep_guard_cap_until_prctl) < 0) {
        _exit(126);
      }
    }

    if (exec_fd >= 0) {
      unsigned char magic[4] = {0, 0, 0, 0};
      int cloexec_flag = FD_CLOEXEC;
      ssize_t n = pread(exec_fd, magic, sizeof(magic), 0);
      if (n >= 2 && magic[0] == '#' && magic[1] == '!') {
        cloexec_flag = 0;
      }
      if (fcntl(exec_fd, F_SETFD, cloexec_flag) < 0) {
        fprintf(stderr, "criu-agent-nsenter: fcntl F_SETFD on exec fd %d: %s\n",
                exec_fd, strerror(errno));
        _exit(126);
      }
#ifdef __NR_execveat
      (void)syscall(__NR_execveat, exec_fd, "", &argv[opt_idx], environ, AT_EMPTY_PATH);
#endif
      fexecve(exec_fd, &argv[opt_idx], environ);
      fprintf(stderr, "criu-agent-nsenter: fexecve fd %d (%s): %s\n",
              exec_fd, argv[opt_idx], strerror(errno));
      _exit(127);
    }

    execve(argv[opt_idx], &argv[opt_idx], environ);
    fprintf(stderr, "criu-agent-nsenter: execve %s: %s\n",
            argv[opt_idx], strerror(errno));
    _exit(127);
  }

  g_child_pid = child;
  if (exec_fd >= 0) {
    (void)close(exec_fd);
  }
  if (target_mnt_ns_fd >= 0) {
    (void)close(target_mnt_ns_fd);
  }
  if (mnt_ns_fd >= 0) {
    (void)close(mnt_ns_fd);
  }
  if (root_fd >= 0) {
    (void)close(root_fd);
  }

  memset(&sa, 0, sizeof(sa));
  sa.sa_handler = forward_signal;
  sigemptyset(&sa.sa_mask);
  sa.sa_flags = SA_RESTART;
  for (size_t i = 0; i < sizeof(forwarded_sigs) / sizeof(forwarded_sigs[0]); ++i) {
    (void)sigaction(forwarded_sigs[i], &sa, NULL);
  }
  (void)sigprocmask(SIG_SETMASK, &orig_mask, NULL);

  while (waitpid(child, &status, 0) < 0) {
    if (errno == EINTR) {
      continue;
    }
    fprintf(stderr, "criu-agent-nsenter: waitpid child %d: %s\n",
            (int)child, strerror(errno));
    return 126;
  }

  if (WIFEXITED(status)) {
    return WEXITSTATUS(status);
  }
  if (WIFSIGNALED(status)) {
    return 128 + WTERMSIG(status);
  }
  return 1;
}
