import { sleep, getWorkflowMetadata } from 'workflow';
import { demoReserveStep, demoProvisionStep, demoReadyStep, demoLaunchStep, demoPollStep, demoCleanupStep, demoErrorStep } from './demo-steps.js';

export async function demoWorkflow(request) {
  'use workflow';
  const { workflowRunId } = getWorkflowMetadata();
  if (!(await demoReserveStep({ ...request, ownerRunId: workflowRunId }))) return 'not-admitted';
  try {
    await demoProvisionStep(request.id);
    while (!(await demoReadyStep(request.id))) await sleep('30s');
    await demoLaunchStep(request.id);
    while (!(await demoPollStep(request.id))) await sleep('15s');
  } catch {
    await demoErrorStep(request.id);
  } finally {
    for (let attempt = 0; attempt < 60; attempt++) {
      if (await demoCleanupStep(request.id)) return 'deleted';
      await sleep('30s');
    }
    throw new Error('Demo deletion unconfirmed; admission stays closed');
  }
}

export async function demoCleanupWorkflow(id, cleanupAt) {
  'use workflow';
  await sleep(new Date(cleanupAt));
  for (let attempt = 0; attempt < 120; attempt++) {
    if (await demoCleanupStep(id)) return;
    await sleep('1m');
  }
  throw new Error('Demo deletion needs manual reconciliation');
}
