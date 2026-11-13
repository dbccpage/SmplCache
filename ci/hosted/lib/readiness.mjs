// Brev's legacy workspace status can be RUNNING while its environment-build
// task is still installing Docker over SSH. SSH reachability is not readiness.
export function buildReady(workspace) {
  const builds = (workspace?.environment?.tasks ?? [])
    .filter(task => task.name === 'environment-build');
  if (!builds.length) return false;
  const latest = builds.reduce((a, b) => {
    const seconds = Number(b.create_time?.seconds ?? 0) - Number(a.create_time?.seconds ?? 0);
    return seconds > 0 || (seconds === 0 && Number(b.create_time?.nanos ?? 0) > Number(a.create_time?.nanos ?? 0)) ? b : a;
  });
  if (['failed', 'canceled'].includes(latest.status)) throw new Error('Provider environment build failed');
  return workspace.status === 'RUNNING' && latest.status === 'succeeded';
}
