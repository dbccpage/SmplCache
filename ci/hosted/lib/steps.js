import { Sandbox } from '@vercel/sandbox';
import { put } from '@vercel/blob';
import { start } from 'workflow/api';
import { FatalError } from 'workflow';
import { createHash, randomUUID } from 'node:crypto';
import { reserve, finish } from './policy.mjs';
import { mutateState, jobFor, patchJob } from './state.mjs';
import { brev, verifyRequest, report, workspace, createWorker } from './providers.mjs';
import { connection, exec, download, verifyArchive } from './worker.mjs';
import { cleanupWorkflow } from './workflows.js';
import { sanitizeDiagnostics } from './diagnostics.mjs';
import { buildReady } from './readiness.mjs';

export async function reserveStep(request) {
  'use step';
  console.log('Checking CI admission', request.sha);
  const workflowHash = await verifyRequest(request);
  const result = await mutateState(state => reserve(state, { ...request, workflowHash }, Date.now()));
  if ((result.result === 'existing' && result.job.id === request.id) || result.result === 'reserved') {
    const job = result.job;
    const watchdog = await start(cleanupWorkflow, [job.sha, job.id, job.cleanupAt]);
    await patchJob(job.sha, job.id, { watchdogRunId: watchdog.runId });
    await report(job, 'pending', 'Full Linux qualification reserved; disposable worker starting');
    return { result: 'reserved' };
  }
  if (result.result === 'storage') await report(request, 'error', 'CI evidence storage budget exhausted; no worker created');
  if (result.result === 'budget') await report(request, 'error', 'Monthly CI compute budget exhausted; no worker created');
  return { result: result.result };
}

export async function queueTimeoutStep(request) {
  'use step';
  await report(request, 'error', 'CI queue deadline exceeded; no worker created');
}

export async function provisionStep(sha, id) {
  'use step';
  console.log('Provisioning disposable CPU worker', sha);
  const job = await jobFor(sha, id);
  if (job.finished || Date.now() >= job.deadline) throw new FatalError('Job expired before provisioning');
  await verifyRequest(job);
  const existing = await workspace(job);
  if (existing) {
    await patchJob(sha, id, { workspaceId: existing.id });
    return;
  }
  if (job.provisionedAt) throw new FatalError('Ambiguous previous creation; watchdog must reconcile it');
  await patchJob(sha, id, { provisionedAt: Date.now(), state: 'provisioning' });
  const created = await createWorker(job);
  if (!created?.id || created.name !== job.instanceName) throw new FatalError('Unexpected creation response');
  await patchJob(sha, id, { workspaceId: created.id });
}
provisionStep.maxRetries = 0;

export async function readyStep(sha, id) {
  'use step';
  const job = await jobFor(sha, id);
  if (job.finished || Date.now() >= job.deadline) throw new FatalError('Worker readiness deadline exceeded');
  const ws = await workspace(job);
  if (!ws || /FAIL|ERROR|DELET|STOP/.test(ws.status)) throw new FatalError('Worker is missing or failed');
  const detail = await brev(`/api/workspaces/${ws.id}`);
  let ready;
  try { ready = buildReady(detail); }
  catch (error) { throw new FatalError(error.message); }
  console.log('Worker readiness', sha, ws.status, ready ? 'build-complete' : 'waiting-for-provider-build');
  return ready;
}

export async function launchStep(sha, id) {
  'use step';
  console.log('Transferring immutable source and starting the release gate', sha);
  const job = await jobFor(sha, id);
  if (job.finished || Date.now() >= job.deadline || !/^[a-z0-9]{5,32}$/.test(job.workspaceId)) throw new FatalError('Invalid active worker');
  // Only trusted controller commands execute in this sandbox. Repository code
  // executes exclusively on the disposable Brev worker, without these secrets.
  const sandbox = await Sandbox.create({ persistent: false, runtime: 'node22', resources: { vcpus: 1 }, timeout: 240_000 });
  try {
    const remote = `set -euo pipefail
. /etc/os-release
test "$ID" = ubuntu && test "$VERSION_ID" = 24.04
test ! -e /root/source
mkdir -p /root/ci-run
git clone /tmp/smplcache-source.bundle /root/source
git -C /root/source checkout --detach ${sha}
cat > /root/ci-run/run.sh <<'RUN'
#!/bin/bash
set +e
bash /root/source/scripts/ci/bootstrap.sh && PATH=/opt/smplcache-ci-tools/bin:$PATH python /root/source/scripts/ci/run_linux.py --disposable-host --output /root/ci-run/evidence
result=$?
printf '%s\\n' "$result" > /root/ci-run/exit-code
exit "$result"
RUN
systemd-run --unit=smplcache-release --property=RuntimeMaxSec=7200 --property=KillMode=control-group --property=StandardOutput=append:/root/ci-run/console.log --property=StandardError=append:/root/ci-run/console.log bash /root/ci-run/run.sh`;
    const script = `set -euo pipefail
command -v ssh >/dev/null || sudo dnf install -y openssh-clients
mkdir -p /tmp/smplcache-controller
cd /tmp/smplcache-controller
curl -fsSL --max-time 60 https://github.com/brevdev/brev-cli/releases/download/v0.6.337/brev-cli_0.6.337_linux_amd64.tar.gz -o brev.tar.gz
printf '99bf8383618903ab411a91605a43b2e2f5a333781860bd6743ba44bfc4920d4f  brev.tar.gz\\n' | sha256sum -c -
tar -xzf brev.tar.gz
export PATH=/tmp/smplcache-controller:$PATH
git init source
cd source
git config core.hooksPath /dev/null
export GIT_CONFIG_COUNT=1
export GIT_CONFIG_KEY_0=http.https://github.com/.extraheader
export GIT_CONFIG_VALUE_0="AUTHORIZATION: basic $(printf 'x-access-token:%s' "$GITHUB_CI_TOKEN" | base64 -w0)"
git fetch https://github.com/dbccpage/smplcache.git ${sha}
unset GIT_CONFIG_COUNT GIT_CONFIG_KEY_0 GIT_CONFIG_VALUE_0 GITHUB_CI_TOKEN
git checkout --detach ${sha}
git bundle create /tmp/smplcache-source.bundle HEAD
test "$(stat -c %s /tmp/smplcache-source.bundle)" -le 67108864
brev refresh
brev copy /tmp/smplcache-source.bundle ${job.workspaceId}:/tmp/smplcache-source.bundle
brev exec ${job.workspaceId} 'printf ${Buffer.from(remote).toString('base64')} | base64 -d | sudo bash'`;
    const result = await sandbox.runCommand({ cmd: 'bash', args: ['-lc', script],
      env: { BREV_API_KEY: process.env.BREV_API_KEY, GITHUB_CI_TOKEN: process.env.GITHUB_CI_TOKEN } });
    // Nonpersistent Sandbox command logs disappear on stop. Retain them first.
    const log = sanitizeDiagnostics(`exit=${result.exitCode}\n${await result.stdout()}\n${await result.stderr()}`);
    const digest = createHash('sha256').update(log).digest('hex');
    const saved = await put(`diagnostics/${id}/${digest}.log`, log,
      { access: 'private', addRandomSuffix: false, allowOverwrite: true, contentType: 'text/plain' });
    await patchJob(sha, id, { launchLog: saved.pathname,
      evidenceArtifacts: { [digest]: { path: saved.pathname, bytes: log.length } }, evidenceBytes: log.length });
    if (result.exitCode !== 0) throw new FatalError('Trusted worker launch failed; private launch diagnostics retained');
  } finally { await sandbox.stop(); }
  // Pin the worker's first SSH host key before any subsequent polling or collection.
  const client = await connection(await jobFor(sha, id));
  client.end();
  await patchJob(sha, id, { state: 'running' });
}
launchStep.maxRetries = 0;

export async function pollStep(sha, id) {
  'use step';
  const job = await jobFor(sha, id);
  if (job.finished || Date.now() >= job.deadline) throw new FatalError('Full Linux run deadline exceeded');
  const client = await connection(job);
  try {
    // Successful transient units may be unloaded before the next poll. The
    // wrapper's exit marker survives that garbage collection and is verified
    // again (including its value) when the evidence archive is collected.
    const status = await exec(client, 'if sudo test -f /root/ci-run/exit-code; then printf completed; else sudo systemctl show smplcache-release --property=ActiveState --value; fi');
    if (status.code !== 0) throw new Error('Cannot read worker service state');
    const state = status.output.trim();
    console.log('Release service state', sha, state);
    if (!['active', 'activating', 'deactivating', 'inactive', 'failed', 'completed'].includes(state)) throw new Error('Unknown service state');
    return ['inactive', 'failed', 'completed'].includes(state);
  } finally { client.end(); }
}

export async function collectStep(sha, id) {
  'use step';
  console.log('Retaining and verifying release evidence', sha);
  const job = await jobFor(sha, id);
  if (job.finished) return false;
  const client = await connection(job);
  try {
    // Stop any remaining task processes before taking a stable evidence archive.
    const prepared = await exec(client, 'sudo systemctl kill --kill-whom=all --signal=SIGKILL smplcache-release 2>/dev/null || true; sudo tar -czf /tmp/smplcache-evidence.tar.gz -C /root/ci-run . && sudo chmod 644 /tmp/smplcache-evidence.tar.gz');
    if (prepared.code !== 0) throw new Error('Evidence archive could not be created');
    const archive = await download(client, '/tmp/smplcache-evidence.tar.gz');
    const digest = createHash('sha256').update(archive).digest('hex');
    const evidence = await put(`evidence/${id}/${digest}.tar.gz`, archive, { access: 'private', addRandomSuffix: false, allowOverwrite: true, contentType: 'application/gzip' });
    const artifacts = { ...job.evidenceArtifacts, [digest]: { path: evidence.pathname, bytes: archive.length } };
    await patchJob(sha, id, { evidencePath: evidence.pathname, evidenceSha256: digest,
      evidenceArtifacts: artifacts, evidenceBytes: Object.values(artifacts).reduce((sum, item) => sum + item.bytes, 0) });
    try {
      const verified = await verifyArchive(archive, job);
      await patchJob(sha, id, { qualified: true, evidenceEntries: verified.entries });
      return true;
    } catch (error) {
      await patchJob(sha, id, { qualified: false, verificationError: error.message });
      return false;
    }
  } finally { client.end(); }
}

collectStep.maxRetries = 0;

export async function cleanupStep(sha, id, forced = false) {
  'use step';
  console.log('Reconciling disposable-worker deletion', sha);
  let job = await jobFor(sha, id);
  if (job.finished) return true;
  const ws = await workspace(job);
  if (ws) {
    if (!job.workspaceId) job = await patchJob(sha, id, { workspaceId: ws.id });
    await brev(`/api/workspaces/${ws.id}`, null, 'DELETE');
    return false;
  }
  // An ambiguous create can become visible after the failed HTTP call. Allow a
  // reconciliation window before declaring an absent worker safely removed.
  if (job.provisionedAt && Date.now() < job.provisionedAt + 10 * 60_000 && !job.workspaceId) return false;
  const success = !forced && job.qualified === true && Date.now() < job.cleanupAt;
  const lease = randomUUID();
  const reporting = await mutateState(state => {
    if (state.jobs[sha]?.id !== id) throw new Error('Cleanup identity changed');
    const current = state.jobs[sha];
    if (current.finished || current.reportLeaseUntil > Date.now()) return null;
    current.cleanupOutcome ??= success ? 'passed' : 'failed';
    current.reportLease = lease;
    current.reportLeaseUntil = Date.now() + 60_000;
    return current;
  });
  if (!reporting) return false;
  await report(reporting, reporting.cleanupOutcome === 'passed' ? 'success' : 'failure', reporting.cleanupOutcome === 'passed'
    ? 'Full Linux gate passed; evidence retained; disposable worker deleted'
    : 'Full Linux qualification failed or timed out; worker deletion verified');
  await mutateState(state => {
    const current = state.jobs[sha];
    if (current?.id !== id || current.reportLease !== lease) throw new Error('Cleanup reporting lease changed');
    return finish(state, sha, Date.now(), current.cleanupOutcome, true);
  });
  return true;
}
cleanupStep.maxRetries = 8;
