import { sleep, getWorkflowMetadata } from 'workflow';
import { reserveStep, provisionStep, readyStep, launchStep, pollStep, collectStep, cleanupStep, queueTimeoutStep } from './steps.js';

export async function releaseWorkflow(request) {
  'use workflow';
  const { workflowRunId } = getWorkflowMetadata();
  const input = { ...request, runId: workflowRunId };
  let admitted = false;
  for (let attempt = 0; attempt < 90; attempt++) {
    const admission = await reserveStep(input);
    if (admission.result === 'reserved') { admitted = true; break; }
    if (admission.result !== 'busy') return admission.result;
    await sleep('2m');
  }
  if (!admitted) { await queueTimeoutStep(input); return 'queue-timeout'; }
  console.log('Starting full Linux qualification', request.sha);
  try {
    await provisionStep(request.sha, request.id);
    while (!(await readyStep(request.sha, request.id))) await sleep('30s');
    await launchStep(request.sha, request.id);
    while (!(await pollStep(request.sha, request.id))) await sleep('2m');
    await collectStep(request.sha, request.id);
  } catch (error) {
    console.error('Release attempt failed', request.sha, String(error));
    try { await collectStep(request.sha, request.id); } catch { console.error('Partial evidence collection failed', request.sha); }
  } finally {
    for (let attempt = 0; attempt < 30; attempt++) {
      if (await cleanupStep(request.sha, request.id)) return 'complete';
      await sleep('30s');
    }
    throw new Error('Deletion remains unconfirmed; admission stays closed');
  }
}

export async function cleanupWorkflow(sha, id, cleanupAt) {
  'use workflow';
  await sleep(new Date(cleanupAt));
  console.log('Independent worker deadline reconciliation', sha);
  try { await collectStep(sha, id); }
  catch { console.error('Worker evidence unavailable during independent cleanup', sha); }
  for (let attempt = 0; attempt < 120; attempt++) {
    if (await cleanupStep(sha, id, true)) return;
    await sleep('1m');
  }
  throw new Error('Worker deletion could not be confirmed; manual recovery required');
}
