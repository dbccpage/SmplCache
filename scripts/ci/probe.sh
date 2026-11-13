#!/usr/bin/env bash
# Cheap admission check shared by hosted CI and the full Linux runner.
set -euo pipefail
test "$(uname -s)" = Linux
command -v node >/dev/null
command -v docker >/dev/null
node --version
docker version --format '{{.Server.Version}}'
probe="smplcache-limits-$$"
trap 'docker rm -f "$probe" >/dev/null 2>&1 || true' EXIT
# A requested limit is insufficient evidence: read the limits in the container.
actual=$(docker run --name "$probe" --rm --memory 512m --cpus 1 alpine:3.22 sh -ec '
  if test -f /sys/fs/cgroup/memory.max; then
    cat /sys/fs/cgroup/memory.max
    cat /sys/fs/cgroup/cpu.max
  else
    cat /sys/fs/cgroup/memory/memory.limit_in_bytes
    printf "%s %s\n" "$(cat /sys/fs/cgroup/cpu/cpu.cfs_quota_us)" "$(cat /sys/fs/cgroup/cpu/cpu.cfs_period_us)"
  fi')
printf '%s\n' "$actual"
test "$actual" = $'536870912\n100000 100000'
printf 'PASS: Docker enforces 512 MiB and one CPU. This is a capability probe, not a release gate.\n'
