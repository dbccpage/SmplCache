import { start } from 'workflow/api';
import { FatalError } from 'workflow';
import { randomBytes } from 'node:crypto';
import { put } from '@vercel/blob';
import { reserveDemo, finishDemo } from './demo-policy.mjs';
import { readState, mutateState } from './state.mjs';
import { demoJob, patchDemo } from './demo-state.mjs';
import { workspace, brev, createWorker } from './providers.mjs';
import { connection, exec } from './worker.mjs';
import { buildReady } from './readiness.mjs';
import { transferDemo } from './demo-transfer.mjs';
import { sanitizeDiagnostics } from './diagnostics.mjs';
import { demoCleanupWorkflow } from './demo-workflows.js';

export async function demoReserveStep(request) {
  'use step';
  const admission = await mutateState(state => reserveDemo(state, request, process.env.DEMO_SOURCE_SHA, Date.now()));
  if (!['reserved', 'existing'].includes(admission.result) || admission.job.finished) return false;
  const job = admission.job;
  // The watchdog must exist before any provider creation call.
  const watchdog = await start(demoCleanupWorkflow, [job.id, job.cleanupAt]);
  await patchDemo(job.sha, job.id, { watchdogRunId: watchdog.runId });
  return true;
}

export async function demoProvisionStep(id) {
  'use step';
  let job = await demoJob(id);
  if (job.finished || job.stopRequested || Date.now() >= job.deadline) throw new FatalError('Demo expired');
  const ws = await workspace(job);
  if (ws) { await patchDemo(job.sha, id, { workspaceId: ws.id }); return; }
  if (job.provisionedAt) throw new FatalError('Ambiguous demo creation');
  job = await patchDemo(job.sha, id, { provisionedAt: Date.now(), state: 'provisioning' });
  const created = await createWorker(job);
  if (!created?.id || created.name !== job.instanceName) throw new FatalError('Unexpected demo creation');
  await patchDemo(job.sha, id, { workspaceId: created.id });
}
demoProvisionStep.maxRetries = 0;

export async function demoReadyStep(id) {
  'use step';
  const job = await demoJob(id);
  if (job.finished || job.stopRequested || Date.now() >= job.deadline) throw new FatalError('Demo expired');
  const ws = await workspace(job);
  if (!ws || /FAIL|ERROR|DELET|STOP/.test(ws.status)) throw new FatalError('Demo worker unavailable');
  return buildReady(await brev(`/api/workspaces/${ws.id}`));
}

export async function demoLaunchStep(id) {
  'use step';
  const job = await demoJob(id);
  if (job.finished || job.stopRequested || Date.now() >= job.deadline) throw new FatalError('Demo expired');
  await transferDemo(job);
  const client = await connection(job, patchDemo);
  client.end();
  await patchDemo(job.sha, id, { state: 'preparing', command: { id: randomBytes(8).toString('hex'), amount: job.amount }, runPending: true });
}
demoLaunchStep.maxRetries = 0;

export async function demoPollStep(id) {
  'use step';
  let job = await demoJob(id);
  if (job.finished || job.stopRequested || Date.now() >= job.deadline) return true;
  const client = await connection(job, patchDemo);
  try {
    if (job.state === 'preparing') {
      const probe = await exec(client, 'if sudo test -f /root/demo/ready; then printf ready; else sudo systemctl show smplcache-demo-prepare --property=ActiveState --value; fi');
      if (probe.code !== 0) throw new Error('Cannot inspect preparation');
      if (probe.output.trim() !== 'ready') {
        if (!['active', 'activating'].includes(probe.output.trim())) throw new FatalError('Database preparation failed');
        return false;
      }
      job = await patchDemo(job.sha, id, { state: 'ready' });
    }
    if (job.command) {
      const command = job.command;
      if (!/^[a-f0-9]{16}$/.test(command.id) || !/^\d{1,5}(\.\d{1,2})?$/.test(command.amount)) throw new FatalError('Invalid queued command');
      // systemd and the immutable run directory make a retried launch idempotent.
      const launched = await exec(client, `if sudo test -d /root/demo/runs/${command.id} || sudo systemctl is-active --quiet smplcache-demo-${command.id}; then exit 0; fi; sudo systemd-run --unit=smplcache-demo-${command.id} --property=RuntimeMaxSec=180 --property=KillMode=control-group --property=MemoryMax=512M --property=CPUQuota=100% --property=StandardOutput=append:/root/demo/run.log --property=StandardError=append:/root/demo/run.log flock -n /root/demo/run.lock bash /root/source/demo/hiring/host.sh run ${command.amount} ${command.id}`);
      if (launched.code !== 0) throw new FatalError('Walkthrough launch failed');
      job = await patchDemo(job.sha, id, { command: null, runId: command.id, runStarted: Date.now(), report: null });
    }
    if (job.runId) {
      if (!/^[a-f0-9]{16}$/.test(job.runId)) throw new FatalError('Invalid report identity');
      const read = await exec(client, `sudo cat /root/demo/runs/${job.runId}/report.json 2>/dev/null`);
      if (read.code === 0) {
        if (Buffer.byteLength(read.output) > 256 * 1024) throw new FatalError('Demo report exceeds bound');
        const report = JSON.parse(read.output);
        if (report.version !== 1 || report.commit !== job.sha || !['running', 'passed', 'failed'].includes(report.status) || !Array.isArray(report.steps))
          throw new FatalError('Invalid demo evidence');
        let retained = null;
        if (report.status !== 'running' && job.retainedRunId !== job.runId) {
          const saved = await put(`demo-evidence/${id}/${job.runId}.json`, read.output,
            { access: 'private', addRandomSuffix: false, allowOverwrite: true, contentType: 'application/json' });
          retained = { path: saved.pathname, bytes: Buffer.byteLength(read.output), sha: job.sha };
        }
        await mutateState(state => {
          if (retained) {
            state.demoArtifacts ??= {};
            state.demoArtifacts[`${id}/${job.runId}`] = retained;
          }
          if (state.demo?.id !== id || state.demo.finished || state.demo.command || state.demo.runId !== job.runId) return;
          Object.assign(state.demo, { report, updatedAt: Date.now(), runPending: report.status === 'running' });
          if (retained) state.demo.retainedRunId = job.runId;
          if (report.status === 'passed') state.demoRecording = report;
        });
      }
      if (job.runPending && Date.now() - job.runStarted > 210_000) {
        const current = await demoJob(id);
        if (current.runPending) throw new FatalError('Walkthrough execution deadline exceeded');
      }
    }
    return false;
  } finally { client.end(); }
}

export async function demoErrorStep(id) {
  'use step';
  const job = await demoJob(id);
  if (job.finished) return;
  try {
    const client = await connection(job, patchDemo);
    try {
      const result = await exec(client, 'sudo tail -c 65536 /root/demo/prepare.log 2>/dev/null; sudo tail -c 65536 /root/demo/run.log 2>/dev/null');
      const log = sanitizeDiagnostics(result.output);
      const saved = await put(`demo-evidence/${id}/failure.log`, log,
        { access: 'private', addRandomSuffix: false, allowOverwrite: true, contentType: 'text/plain' });
      await mutateState(state => {
        state.demoArtifacts ??= {};
        state.demoArtifacts[`${id}/failure`] = { path: saved.pathname, bytes: log.length, sha: job.sha };
      });
    } finally { client.end(); }
  } catch { /* Diagnostics must never prevent independent cleanup. */ }
  await patchDemo(job.sha, id, { error: 'Hosted walkthrough failed; worker cleanup is running.', stopRequested: true });
}

export async function demoCleanupStep(id) {
  'use step';
  // An old watchdog must not delete a newer demonstration.
  const current = (await readState()).state.demo;
  if (current?.id !== id || current.finished) return true;
  const job = await patchDemo(current.sha, id, { state: 'stopping', stopRequested: true });
  const ws = await workspace(job);
  if (ws) {
    if (!job.workspaceId) await patchDemo(job.sha, id, { workspaceId: ws.id });
    await brev(`/api/workspaces/${ws.id}`, null, 'DELETE');
    return false;
  }
  if (job.provisionedAt && !job.workspaceId && Date.now() < job.provisionedAt + 10 * 60_000) return false;
  await mutateState(state => finishDemo(state, id, Date.now(), true));
  return true;
}
