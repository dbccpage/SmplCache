#!/usr/bin/env bash
# Only run inside a fresh, task-owned Ubuntu 24.04 VM.
set -euo pipefail
test "$(id -u)" = 0
export DEBIAN_FRONTEND=noninteractive
source "$(dirname "${BASH_SOURCE[0]}")/apt-lock-retry.sh"
apt_with_lock_retry update
apt_with_lock_retry install -y ca-certificates curl git sudo python3 python3-venv libatomic1 xz-utils
# Cloud images may already provide Docker CE/containerd.io. Installing Ubuntu's
# docker.io alongside it conflicts with containerd.io. The capability probe
# below the bootstrap still verifies the running daemon and enforced limits.
if ! command -v docker >/dev/null 2>&1; then
  apt_with_lock_retry install -y docker.io
fi
node_version=v22.23.5
node_archive="node-${node_version}-linux-x64.tar.xz"
mkdir -p /opt/smplcache-node
curl --fail --location --retry 3 --connect-timeout 20 --max-time 300 "https://nodejs.org/dist/${node_version}/${node_archive}" -o "/tmp/${node_archive}"
curl --fail --location --retry 3 --connect-timeout 20 --max-time 300 "https://nodejs.org/dist/${node_version}/SHASUMS256.txt" -o /tmp/node-shasums
(cd /tmp && grep " ${node_archive}$" node-shasums | sha256sum --check --strict)
tar -xJf "/tmp/${node_archive}" -C /opt/smplcache-node --strip-components=1
ln -s /opt/smplcache-node/bin/node /usr/local/bin/node
ln -s /opt/smplcache-node/bin/npm /usr/local/bin/npm
ln -s /opt/smplcache-node/bin/npx /usr/local/bin/npx
python3 -m venv /opt/smplcache-ci-tools
/opt/smplcache-ci-tools/bin/pip install -r /root/source/scripts/ci/requirements.txt
printf 'Bootstrap complete\n'
