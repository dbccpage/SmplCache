import { createHash } from 'node:crypto';
import { ORG, TYPE, CLOUD, DISK_GIB, RATE_CEILING, REPO, CONTEXT, assertSha, sameRepository } from './policy.mjs';

const BASE = 'https://brevapi.us-west-2-prod.control-plane.brev.dev';
export async function brev(path, body, method = body ? 'POST' : 'GET', publicApi = false) {
  const key = process.env.BREV_API_KEY;
  if (!key) throw new Error('Brev credential unavailable');
  const response = await fetch(`${publicApi ? 'https://api.brev.dev' : BASE}${path}`, {
    method, headers: { Authorization: `Bearer ${key}`, 'Content-Type': 'application/json' },
    ...(body ? { body: JSON.stringify(body) } : {}), signal: AbortSignal.timeout(25_000),
  });
  if (response.status === 404) return null;
  if (!response.ok) throw new Error(`Brev request failed (${response.status})`);
  const text = await response.text();
  return text ? JSON.parse(text) : null;
}

export async function github(path, body) {
  const token = process.env.GITHUB_CI_TOKEN;
  if (!token) throw new Error('GitHub CI credential unavailable');
  const response = await fetch(`https://api.github.com/repos/${REPO}${path}`, {
    method: body ? 'POST' : 'GET',
    headers: { Authorization: `Bearer ${token}`, Accept: 'application/vnd.github+json',
      'X-GitHub-Api-Version': '2022-11-28', 'User-Agent': 'smplcache-ci-controller' },
    ...(body ? { body: JSON.stringify(body) } : {}), signal: AbortSignal.timeout(25_000),
  });
  if (!response.ok) throw new Error(`GitHub request failed (${response.status})`);
  return response.json();
}

export async function verifyRequest(request) {
  assertSha(request.sha);
  if (request.pr) {
    const pr = await github(`/pulls/${request.pr}`);
    if (pr.state !== 'open' || pr.draft || !sameRepository(pr.head.repo?.full_name) || pr.head.sha !== request.sha) {
      throw new Error('Pull request head changed or is ineligible');
    }
  } else {
    const branch = await github('/branches/main');
    if (branch.commit.sha !== request.sha) throw new Error('Main head changed');
  }
  const file = await github(`/contents/.github/workflows/test.yml?ref=${request.sha}`);
  if (file.encoding !== 'base64') throw new Error('Workflow content unavailable');
  return createHash('sha256').update(Buffer.from(file.content, 'base64')).digest('hex');
}

export async function report(job, state, description) {
  const url = `https://vercel.com/dbccpages-projects/smplcache-ci-controller/workflows/runs/${job.runId}`;
  await github(`/statuses/${assertSha(job.sha)}`, { state, context: CONTEXT, description: description.slice(0, 140), target_url: url });
}

export async function workspace(job) {
  const candidates = await brev(`/api/organizations/${ORG}/workspaces`);
  const matches = candidates.filter(item => item.name === job.instanceName);
  if (matches.length > 1) throw new Error('Ambiguous workspace identity');
  const found = matches[0] ?? null;
  if (found && (found.organizationId !== ORG || found.instanceType !== TYPE || found.diskStorage !== `${DISK_GIB}Gi` ||
      (job.workspaceId && found.id !== job.workspaceId))) throw new Error('Workspace ownership mismatch');
  return found;
}

export async function price() {
  const catalog = await brev('/devplaneapi.v1.InstanceService/ListOrganizationAvailableInstanceTypes', {
    organizationId: ORG, options: { includeCpu: true, includeUnavailable: false,
      includePreemptible: false, uniqueInstanceType: true, skipAccessFilter: false },
  }, 'POST', true);
  const candidate = catalog.items.find(item => item.type === TYPE && item.cloudCredId === CLOUD);
  const disk = candidate?.supportedStorage?.find(item => item.type === 'network-ssd');
  if (candidate?.basePrice?.currency !== 'USD' || disk?.pricePerGbHr?.currency !== 'USD') throw new Error('Price unavailable');
  const hourly = Number(candidate.basePrice.amount) + DISK_GIB * Number(disk.pricePerGbHr.amount);
  if (!Number.isFinite(hourly) || hourly <= 0 || hourly > RATE_CEILING) throw new Error('Price exceeds admission ceiling');
  return hourly;
}

export async function createWorker(job) {
  await price();
  return brev(`/api/organizations/${ORG}/workspaces`, {
    name: job.instanceName, description: `Disposable smplcache CI ${job.id}`,
    cloudCredId: CLOUD, instanceType: TYPE, diskStorage: `${DISK_GIB}Gi`,
    workspaceClassId: '2x8', workspaceTemplateId: '4nbb4lg2s', workspaceVersion: 'v1',
    isStoppable: false, launchJupyterOnStart: false, vmBuild: { forceJupyterInstall: false },
    reposV1: {}, execsV1: {}, portMappings: {}, baseImage: '',
    labels: { managedBy: 'smplcache-ci-controller', runId: job.id, repository: REPO, expires: String(job.cleanupAt) },
  });
}
