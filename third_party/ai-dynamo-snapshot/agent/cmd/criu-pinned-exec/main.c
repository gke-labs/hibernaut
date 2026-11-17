/*
 * Copyright 2026 Google LLC
 * SPDX-License-Identifier: Apache-2.0
 *
 * criu-pinned-exec is a tiny static wrapper invoked via /proc/self/fd/<wrapperFD>
 * by go-criu during nsrestore. It validates inherited regular-file descriptors
 * for the bundled glibc dynamic loader (default FD 4) and bundled criu binary
 * (default FD 5), closes the wrapper FD (default FD 3), marks the loader FD
 * FD_CLOEXEC so the kernel closes it after mapping ld-linux, and execs:
 *
 *   /proc/self/fd/<loaderFD> \
 *     --inhibit-cache \
 *     --inhibit-rpath "" \
 *     --library-path /snapshot-binaries/libc:/snapshot-binaries/lib \
 *     /proc/self/fd/<criuFD> <criu-args...>
 */

#define _GNU_SOURCE
#include <errno.h>
#include <fcntl.h>
#include <limits.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <sys/stat.h>
#include <unistd.h>

extern char** environ;

#define DEFAULT_WRAPPER_FD 3
#define DEFAULT_LOADER_FD 4
#define DEFAULT_CRIU_FD 5
#define BUNDLED_CRIU_LIBRARY_PATH "/snapshot-binaries/libc:/snapshot-binaries/lib"

static int
parse_nonneg_fd(const char* s, const char** next, char sep)
{
  char* end = NULL;
  long v = strtol(s, &end, 10);
  if (end == s || *end != sep || v < 0 || v > INT_MAX)
    return -1;
  if (next != NULL)
    *next = end + 1;
  return (int)v;
}

static int
resolve_pinned_fds(int* wrapper_fd, int* loader_fd, int* criu_fd)
{
  const char* override = getenv("HIBERNAUT_CRIU_PINNED_FDS");
  if (override == NULL || override[0] == '\0') {
    *wrapper_fd = DEFAULT_WRAPPER_FD;
    *loader_fd = DEFAULT_LOADER_FD;
    *criu_fd = DEFAULT_CRIU_FD;
    return 0;
  }

  const char* p = override;
  int w = parse_nonneg_fd(p, &p, ':');
  if (w < 0)
    return -1;
  int l = parse_nonneg_fd(p, &p, ':');
  if (l < 0)
    return -1;
  int c = parse_nonneg_fd(p, NULL, '\0');
  if (c < 0)
    return -1;
  if (l == c)
    return -1;

  *wrapper_fd = w;
  *loader_fd = l;
  *criu_fd = c;
  return 0;
}

static int
validate_regular_fd(int fd, const char* label)
{
  struct stat st;
  if (fstat(fd, &st) < 0) {
    fprintf(stderr, "criu-pinned-exec: fstat %s fd %d: %s\n", label, fd, strerror(errno));
    return -1;
  }
  if (!S_ISREG(st.st_mode)) {
    fprintf(stderr, "criu-pinned-exec: %s fd %d is not a regular file\n", label, fd);
    return -1;
  }
  return 0;
}

int
main(int argc, char* argv[])
{
  int wrapper_fd = DEFAULT_WRAPPER_FD;
  int loader_fd = DEFAULT_LOADER_FD;
  int criu_fd = DEFAULT_CRIU_FD;
  if (resolve_pinned_fds(&wrapper_fd, &loader_fd, &criu_fd) < 0) {
    fprintf(stderr, "criu-pinned-exec: invalid HIBERNAUT_CRIU_PINNED_FDS\n");
    return 126;
  }

  if (validate_regular_fd(loader_fd, "bundled ld-linux") < 0 ||
      validate_regular_fd(criu_fd, "bundled criu") < 0)
    return 126;

  if (wrapper_fd >= 3 && wrapper_fd != loader_fd && wrapper_fd != criu_fd)
    (void)close(wrapper_fd);

  if (fcntl(loader_fd, F_SETFD, FD_CLOEXEC) < 0) {
    fprintf(stderr, "criu-pinned-exec: set FD_CLOEXEC on loader fd %d: %s\n",
            loader_fd, strerror(errno));
    return 126;
  }
  if (fcntl(criu_fd, F_SETFD, 0) < 0) {
    fprintf(stderr, "criu-pinned-exec: clear FD_CLOEXEC on criu fd %d: %s\n",
            criu_fd, strerror(errno));
    return 126;
  }

  char loader_path[64];
  char criu_path[64];
  snprintf(loader_path, sizeof(loader_path), "/proc/self/fd/%d", loader_fd);
  snprintf(criu_path, sizeof(criu_path), "/proc/self/fd/%d", criu_fd);

  size_t total_args = (size_t)argc + 7U;
  char** new_argv = calloc(total_args, sizeof(char*));
  if (new_argv == NULL) {
    fprintf(stderr, "criu-pinned-exec: calloc failed\n");
    return 126;
  }

  char empty_arg[] = "";
  char opt_inhibit_cache[] = "--inhibit-cache";
  char opt_inhibit_rpath[] = "--inhibit-rpath";
  char opt_library_path[] = "--library-path";
  char val_library_path[] = BUNDLED_CRIU_LIBRARY_PATH;

  new_argv[0] = loader_path;
  new_argv[1] = opt_inhibit_cache;
  new_argv[2] = opt_inhibit_rpath;
  new_argv[3] = empty_arg;
  new_argv[4] = opt_library_path;
  new_argv[5] = val_library_path;
  new_argv[6] = criu_path;
  for (int i = 1; i < argc; i++)
    new_argv[6 + i] = argv[i];
  new_argv[6 + argc] = NULL;

  execve(loader_path, new_argv, environ);
  fprintf(stderr, "criu-pinned-exec: execve %s -> %s: %s\n",
          loader_path, criu_path, strerror(errno));
  free(new_argv);
  return 127;
}
