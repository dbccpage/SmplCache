export function sanitizeDiagnostics(text, env = process.env) {
  const values = Object.entries(env).filter(([key, value]) =>
    /TOKEN|SECRET|API_KEY/.test(key) && typeof value === 'string' && value.length >= 8).map(([, value]) => value);
  if (env.GITHUB_CI_TOKEN) values.push(Buffer.from(`x-access-token:${env.GITHUB_CI_TOKEN}`).toString('base64'));
  for (const value of values) text = text.replaceAll(value, '[REDACTED]');
  return Buffer.from(text).subarray(0, 2 * 1024 * 1024);
}
