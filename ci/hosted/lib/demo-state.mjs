import { readState, mutateState } from './state.mjs';
export async function demoJob(id) {
  const job = (await readState()).state.demo;
  if (job?.id !== id) throw new Error('Unknown demo');
  return job;
}
export async function patchDemo(_sha, id, patch) {
  return mutateState(state => {
    if (state.demo?.id !== id || state.demo.finished) throw new Error('Demo is no longer active');
    if (patch.sshFingerprint && state.demo.sshFingerprint && patch.sshFingerprint !== state.demo.sshFingerprint)
      throw new Error('SSH identity changed');
    Object.assign(state.demo, patch, { updatedAt: Date.now() });
    return state.demo;
  });
}
