#!/usr/bin/env bash
# Use an isolated VFS daemon: hosted CI's nested overlayfs mount is unsupported.
# This changes image storage only; memory/CPU admission is unchanged.
set -euo pipefail
run_root=$(mktemp -d /tmp/smplcache-docker.XXXXXXXX)
privilege=()
if test "$(id -u)" != 0; then privilege=(sudo -n); fi
export DOCKER_HOST="unix://${run_root}/docker.sock"
cleanup() {
  if test -f "$run_root/docker.pid"; then
    "${privilege[@]}" kill "$(cat "$run_root/docker.pid")" || true
  fi
  cat "$run_root/daemon.log"
}
trap cleanup EXIT
"${privilege[@]}" dockerd --host "$DOCKER_HOST" \
  --data-root "$run_root/data" --exec-root "$run_root/exec" \
  --pidfile "$run_root/docker.pid" --storage-driver vfs \
  --feature containerd-snapshotter=false --iptables=false --bridge=none \
  >"$run_root/daemon.log" 2>&1 &
for attempt in $(seq 1 30); do
  if docker info >/dev/null 2>&1; then break; fi
  sleep 1
done
docker info --format 'Storage={{.Driver}} Cgroup={{.CgroupVersion}} Driver={{.CgroupDriver}}'
bash scripts/ci/probe.sh
