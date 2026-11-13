import { withWorkflow } from 'workflow/next';
export default withWorkflow({
  serverExternalPackages: ['ssh2'],
  poweredByHeader: false,
  turbopack: { root: import.meta.dirname },
});
