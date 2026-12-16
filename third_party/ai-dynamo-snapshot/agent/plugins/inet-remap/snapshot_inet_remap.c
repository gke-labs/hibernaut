// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// Modifications Copyright 2026 Google LLC
// SPDX-License-Identifier: Apache-2.0

#include <arpa/inet.h>
#include <errno.h>
#include <netinet/in.h>
#include <stdbool.h>
#include <stdint.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>

#include "criu-plugin.h"

#define SNAPSHOT_INET_REMAP_ENV "SNAPSHOT_CRIU_INET_REMAP_FILE"
#define SNAPSHOT_INET_REMAP_MAX 256
#define log_error(fmt, ...) fprintf(stderr, "snapshot inet remap: " fmt, ##__VA_ARGS__)
#define log_info(fmt, ...) fprintf(stderr, "snapshot inet remap: " fmt, ##__VA_ARGS__)

_Static_assert(INET6_ADDRSTRLEN >= 46, "INET6_ADDRSTRLEN must hold 45-char IPv6 address plus NUL");

struct inet_remap_entry {
  int family;
  uint8_t old_addr[16];
  uint8_t new_addr[16];
};

static const uint8_t v4_mapped_v6_prefix[12] = {0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0xff, 0xff};

static struct inet_remap_entry remaps[SNAPSHOT_INET_REMAP_MAX];
static size_t remap_count;

static char*
trim(char* s)
{
  char* end;

  while (*s == ' ' || *s == '\t' || *s == '\n' || *s == '\r') s++;
  if (*s == '\0')
    return s;

  end = s + strlen(s) - 1;
  while (end > s && (*end == ' ' || *end == '\t' || *end == '\n' || *end == '\r')) *end-- = '\0';

  return s;
}

static int
parse_ip_addr(const char* text, int* family_out, uint8_t addr_out[16])
{
  memset(addr_out, 0, 16);
  if (inet_pton(AF_INET, text, addr_out) == 1) {
    *family_out = AF_INET;
    return 0;
  }
  if (inet_pton(AF_INET6, text, addr_out) == 1) {
    if (memcmp(addr_out, v4_mapped_v6_prefix, sizeof(v4_mapped_v6_prefix)) == 0) {
      memmove(addr_out, addr_out + 12, 4);
      memset(addr_out + 4, 0, 12);
      *family_out = AF_INET;
    } else {
      *family_out = AF_INET6;
    }
    return 0;
  }
  return -1;
}

static int
parse_mapping_line(const char* path, unsigned int line_no, char* line)
{
  char old_ip[INET6_ADDRSTRLEN];
  char new_ip[INET6_ADDRSTRLEN];
  uint8_t old_addr[16];
  uint8_t new_addr[16];
  int old_family = AF_UNSPEC;
  int new_family = AF_UNSPEC;
  int old_end = 0;
  int new_end = 0;
  char extra = '\0';
  int matched;

  line = trim(line);
  if (line[0] == '\0' || line[0] == '#')
    return 0;

  memset(old_ip, 0, sizeof(old_ip));
  memset(new_ip, 0, sizeof(new_ip));
  matched = sscanf(line, "%45s%n %45s%n %c", old_ip, &old_end, new_ip, &new_end, &extra);
  old_ip[sizeof(old_ip) - 1] = '\0';
  new_ip[sizeof(new_ip) - 1] = '\0';
  if (matched != 2 || old_end <= 0 || new_end <= old_end ||
      (line[old_end] != ' ' && line[old_end] != '\t') || line[new_end] != '\0') {
    log_error("invalid line %u in %s\n", line_no, path);
    return -1;
  }

  if (remap_count == SNAPSHOT_INET_REMAP_MAX) {
    log_error("too many mappings in %s, max %u\n", path, SNAPSHOT_INET_REMAP_MAX);
    return -1;
  }

  if (parse_ip_addr(old_ip, &old_family, old_addr) != 0) {
    log_error("invalid old IP address %s in %s:%u\n", old_ip, path, line_no);
    return -1;
  }
  if (parse_ip_addr(new_ip, &new_family, new_addr) != 0) {
    log_error("invalid new IP address %s in %s:%u\n", new_ip, path, line_no);
    return -1;
  }
  if (old_family != new_family) {
    log_error("address family mismatch between %s and %s in %s:%u\n", old_ip, new_ip, path, line_no);
    return -1;
  }

  remaps[remap_count].family = old_family;
  memcpy(remaps[remap_count].old_addr, old_addr, sizeof(old_addr));
  memcpy(remaps[remap_count].new_addr, new_addr, sizeof(new_addr));
  remap_count++;
  return 0;
}

static int
load_remap_file(const char* path)
{
  FILE* file;
  char line[256];
  unsigned int line_no = 0;

  file = fopen(path, "r");
  if (file == NULL) {
    log_error("failed to open %s: %s\n", path, strerror(errno));
    return -1;
  }

  while (fgets(line, sizeof(line), file) != NULL) {
    line_no++;
    if (strchr(line, '\n') == NULL && !feof(file)) {
      log_error("line %u in %s is too long\n", line_no, path);
      fclose(file);
      return -1;
    }
    if (parse_mapping_line(path, line_no, line) != 0) {
      fclose(file);
      return -1;
    }
  }

  if (ferror(file)) {
    log_error("failed while reading %s\n", path);
    fclose(file);
    return -1;
  }

  fclose(file);
  log_info("loaded %zu mapping(s) from %s\n", remap_count, path);
  return 0;
}

static int
snapshot_inet_remap_init(int stage)
{
  const char* path;

  remap_count = 0;
  if (stage != CR_PLUGIN_STAGE__RESTORE)
    return 0;

  path = getenv(SNAPSHOT_INET_REMAP_ENV);
  if (path == NULL || path[0] == '\0')
    return 0;

  return load_remap_file(path);
}

static void
snapshot_inet_remap_exit(int stage, int ret)
{
  (void)stage;
  (void)ret;
  remap_count = 0;
}

static bool
rewrite_addr(int family, uint8_t* addr, size_t addr_len)
{
  size_t i;

  for (i = 0; i < remap_count; i++) {
    if (remaps[i].family != family)
      continue;
    if (memcmp(addr, remaps[i].old_addr, addr_len) != 0)
      continue;

    memcpy(addr, remaps[i].new_addr, addr_len);
    return true;
  }

  return false;
}

static bool
rewrite_v6_addr(uint32_t* addr)
{
  uint8_t* bytes = (uint8_t*)addr;

  if (memcmp(bytes, v4_mapped_v6_prefix, sizeof(v4_mapped_v6_prefix)) == 0)
    return rewrite_addr(AF_INET, bytes + 12, 4);

  return rewrite_addr(AF_INET6, bytes, 16);
}

static int
snapshot_update_inetsk(uint32_t family, uint32_t state, uint32_t* src_ip, uint32_t* dst_ip)
{
  bool changed = false;

  (void)state;

  if (remap_count == 0 || src_ip == NULL || dst_ip == NULL)
    return -ENOTSUP;

  if (family == AF_INET) {
    changed |= rewrite_addr(AF_INET, (uint8_t*)src_ip, 4);
    changed |= rewrite_addr(AF_INET, (uint8_t*)dst_ip, 4);
  } else if (family == AF_INET6) {
    changed |= rewrite_v6_addr(src_ip);
    changed |= rewrite_v6_addr(dst_ip);
  } else {
    return -ENOTSUP;
  }

  if (!changed)
    return -ENOTSUP;

  return 0;
}

cr_plugin_desc_t CR_PLUGIN_DESC = {
    .name = "snapshot_inet_remap",
    .init = snapshot_inet_remap_init,
    .exit = snapshot_inet_remap_exit,
    .version = CRIU_PLUGIN_VERSION,
    .max_hooks = CR_PLUGIN_HOOK__MAX,
    .hooks =
        {
            [CR_PLUGIN_HOOK__UPDATE_INETSK] = snapshot_update_inetsk,
        },
};
