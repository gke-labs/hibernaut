#!/bin/sh
# Copyright 2026 Google LLC
#
# Licensed under the Apache License, Version 2.0 (the "License");
# you may not use this file except in compliance with the License.
# You may obtain a copy of the License at
#
#     https://www.apache.org/licenses/LICENSE-2.0
#
# Unless required by applicable law or agreed to in writing, software
# distributed under the License is distributed on an "AS IS" BASIS,
# WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
# See the License for the specific language governing permissions and
# limitations under the License.

set -eu

TMPFS_PCT="${TMPFS_SIZE_PERCENT:-85}"
TMPFS_HUGE_ENABLED="${HIBERNAUT_TMPFS_HUGEPAGES:-true}"
TMPFS_HUGE_MODE="${TMPFS_HUGE_MODE:-always}"

TMPFS_OPTS="size=${TMPFS_PCT}%,mode=0700"
case "${TMPFS_HUGE_ENABLED}" in
  1|true|TRUE|yes|YES|on|ON)
    TMPFS_OPTS="size=${TMPFS_PCT}%,mode=0700,huge=${TMPFS_HUGE_MODE}"
    ;;
esac

if ! df -T /checkpoints 2>/dev/null | grep -q tmpfs; then
  if ! mount -t tmpfs -o "${TMPFS_OPTS}" tmpfs /checkpoints 2>/dev/null; then
    mount -t tmpfs -o "size=${TMPFS_PCT}%,mode=0700" tmpfs /checkpoints
  fi
else
  if ! mount -o "remount,${TMPFS_OPTS}" /checkpoints 2>/dev/null; then
    mount -o "remount,size=${TMPFS_PCT}%,mode=0700" /checkpoints
  fi
fi
chmod 0700 /checkpoints 2>/dev/null || true

mkdir -p /run/snapshot /var/criu-work 2>/dev/null || true
rm -f /run/criu.kdat /var/run/criu.kdat 2>/dev/null || true
ln -sfn /snapshot-binaries /tmp/snapshot-binaries

exec /usr/local/bin/hibernaut-agent "$@"
