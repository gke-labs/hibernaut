#!/usr/bin/env bash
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
#
# Reclaims unused preinstalled toolchains on GitHub-hosted Ubuntu runners and
# relocates Docker's data-root (including docker-container BuildKit volumes)
# onto /mnt when /mnt offers more free space than the root filesystem.

set -euo pipefail

df -h / /tmp /mnt || true

sudo rm -rf \
  /usr/share/dotnet \
  /usr/local/lib/android \
  /opt/ghc \
  /usr/local/.ghcup \
  /usr/share/swift \
  /usr/local/share/boost \
  /usr/share/miniconda
sudo apt-get clean || true

if [[ -d /mnt ]]; then
  root_gb="$(df -BG --output=avail / | tail -n 1 | tr -dc '0-9')"
  mnt_gb="$(df -BG --output=avail /mnt | tail -n 1 | tr -dc '0-9')"
  if [[ "${mnt_gb:-0}" -ge 25 ]] && [[ "${mnt_gb:-0}" -gt "${root_gb:-0}" ]]; then
    echo "Relocating Docker data-root to /mnt/docker-data (mnt=${mnt_gb}G, root=${root_gb}G)"
    sudo systemctl stop docker.service docker.socket
    sudo mkdir -p /mnt/docker-data /mnt/buildx-tmp /etc/docker
    sudo chmod 1777 /mnt/buildx-tmp
    sudo python3 -B - <<'PY'
import json
import pathlib

cfg_path = pathlib.Path("/etc/docker/daemon.json")
data = {}
if cfg_path.is_file():
    raw = cfg_path.read_text(encoding="utf-8").strip()
    if raw:
        data = json.loads(raw)
data["data-root"] = "/mnt/docker-data"
cfg_path.write_text(json.dumps(data, indent=2, sort_keys=True) + "\n", encoding="utf-8")
PY
    sudo systemctl start docker.socket docker.service
    actual_root="$(docker info --format '{{.DockerRootDir}}')"
    echo "Active DockerRootDir: ${actual_root}"
    if [[ "${actual_root}" != "/mnt/docker-data" ]]; then
      echo "ERROR: expected DockerRootDir=/mnt/docker-data, got '${actual_root}'" >&2
      exit 1
    fi
    if [[ -n "${GITHUB_ENV:-}" ]]; then
      echo "TMPDIR=/mnt/buildx-tmp" >> "${GITHUB_ENV}"
    fi
  else
    echo "Keeping default Docker data-root (mnt=${mnt_gb:-0}G, root=${root_gb:-0}G)"
  fi
fi

df -h / /tmp /mnt || true
