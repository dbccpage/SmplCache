import { Sandbox } from '@vercel/sandbox';
import { assertSha } from './policy.mjs';

// Fixed controller code executes here; no repository code runs with cloud credentials.
export async function transferDemo(job) {
  assertSha(job.sha);
  if (!/^[a-z0-9]{5,32}$/.test(job.workspaceId)) throw new Error('Invalid worker');
  const remote = `set -euo pipefail
. /etc/os-release
test "$ID" = ubuntu && test "$VERSION_ID" = 24.04
test ! -e /root/source
mkdir -p /root/demo
touch /root/smplcache-demo-owned
git clone /tmp/smplcache-source.bundle /root/source
git -C /root/source checkout --detach ${job.sha}
systemd-run --unit=smplcache-demo-prepare --property=RuntimeMaxSec=1200 --property=KillMode=control-group --property=StandardOutput=append:/root/demo/prepare.log --property=StandardError=append:/root/demo/prepare.log bash /root/source/demo/hiring/host.sh prepare`;
  const sandbox = await Sandbox.create({ persistent: false, runtime: 'node22', resources: { vcpus: 1 }, timeout: 240_000 });
  try {
    const script = `set -euo pipefail
command -v ssh >/dev/null || sudo dnf install -y openssh-clients
mkdir -p /tmp/demo-controller
cd /tmp/demo-controller
curl -fsSL --max-time 60 https://github.com/brevdev/brev-cli/releases/download/v0.6.337/brev-cli_0.6.337_linux_amd64.tar.gz -o brev.tar.gz
printf '99bf8383618903ab411a91605a43b2e2f5a333781860bd6743ba44bfc4920d4f  brev.tar.gz\\n' | sha256sum -c -
tar -xzf brev.tar.gz
export PATH=/tmp/demo-controller:$PATH
git init source
cd source
git config core.hooksPath /dev/null
export GIT_CONFIG_COUNT=1 GIT_CONFIG_KEY_0=http.https://github.com/.extraheader
export GIT_CONFIG_VALUE_0="AUTHORIZATION: basic $(printf 'x-access-token:%s' "$GITHUB_CI_TOKEN" | base64 -w0)"
git fetch https://github.com/dbccpage/smplcache.git ${job.sha}
unset GIT_CONFIG_COUNT GIT_CONFIG_KEY_0 GIT_CONFIG_VALUE_0 GITHUB_CI_TOKEN
git checkout --detach ${job.sha}
git bundle create /tmp/smplcache-source.bundle HEAD
test "$(stat -c %s /tmp/smplcache-source.bundle)" -le 67108864
brev refresh
brev copy /tmp/smplcache-source.bundle ${job.workspaceId}:/tmp/smplcache-source.bundle
brev exec ${job.workspaceId} 'printf ${Buffer.from(remote).toString('base64')} | base64 -d | sudo bash'`;
    const result = await sandbox.runCommand({ cmd: 'bash', args: ['-lc', script],
      env: { BREV_API_KEY: process.env.BREV_API_KEY, GITHUB_CI_TOKEN: process.env.GITHUB_CI_TOKEN } });
    if (result.exitCode !== 0) throw new Error('Trusted demo transfer failed');
  } finally { await sandbox.stop(); }
}
