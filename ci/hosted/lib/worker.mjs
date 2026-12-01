import ssh2 from 'ssh2';
import { createHash } from 'node:crypto';
import { isIP } from 'node:net';
import { gunzipSync } from 'node:zlib';
import tar from 'tar-stream';
import { brev, workspace } from './providers.mjs';
import { patchJob } from './state.mjs';
import { validateSummary } from './policy.mjs';

export function allowedSshHost(host) {
  if (typeof host !== 'string') return false;
  if (/^[a-z0-9.-]+\.brev\.nvidia\.com$/.test(host)) return true;
  // Brev also returns a worker's direct public IPv4 address before relay setup.
  if (isIP(host) !== 4) return false;
  const [a, b, c] = host.split('.').map(Number);
  return a !== 0 && a !== 10 && a !== 127 && a < 224 &&
    !(a === 100 && b >= 64 && b <= 127) && !(a === 169 && b === 254) &&
    !(a === 172 && b >= 16 && b <= 31) && !(a === 192 && b === 168) &&
    !(a === 192 && b === 0) && !(a === 198 && [18, 19].includes(b)) &&
    !(a === 198 && b === 51 && c === 100) && !(a === 203 && b === 0 && c === 113);
}

export async function connection(job, persistFingerprint = patchJob) {
  const ws = await workspace(job);
  if (!ws || ws.status !== 'RUNNING' || !allowedSshHost(ws.dns) ||
      ws.sshUser !== 'ubuntu' || !Number.isInteger(ws.sshPort) || ws.sshPort < 1 || ws.sshPort > 65535) {
    throw new Error('Worker SSH identity is unavailable');
  }
  const keys = await brev('/api/me/keys');
  const client = new ssh2.Client();
  let fingerprint;
  await new Promise((resolve, reject) => {
    client.once('ready', resolve).once('error', reject).connect({
      host: ws.dns, port: ws.sshPort, username: ws.sshUser, privateKey: keys.privateKey,
      readyTimeout: 20_000, hostHash: 'sha256',
      hostVerifier: hash => { fingerprint = hash; return !job.sshFingerprint || job.sshFingerprint === hash; },
    });
  });
  try {
    if (!job.sshFingerprint) await persistFingerprint(job.sha, job.id, { sshFingerprint: fingerprint });
  } catch (error) { client.end(); throw error; }
  return client;
}

export async function exec(client, command, timeout = 60_000) {
  return new Promise((resolve, reject) => {
    const timer = setTimeout(() => { client.destroy(); reject(new Error('SSH command deadline exceeded')); }, timeout);
    client.exec(command, (error, stream) => {
      if (error) { clearTimeout(timer); reject(error); return; }
      let output = '', size = 0;
      const receive = data => {
        size += data.length;
        if (size > 2 * 1024 * 1024) { stream.close(); clearTimeout(timer); reject(new Error('SSH output exceeds bound')); return; }
        output += data.toString();
      };
      stream.on('data', receive);
      stream.stderr.on('data', receive);
      stream.once('error', error => { clearTimeout(timer); reject(error); });
      stream.once('close', code => { clearTimeout(timer); resolve({ code, output }); });
    });
  });
}

export async function download(client, path) {
  return new Promise((resolve, reject) => {
    const timer = setTimeout(() => { client.destroy(); reject(new Error('Evidence download timed out')); }, 90_000);
    client.sftp((error, sftp) => {
      if (error) { clearTimeout(timer); reject(error); return; }
      const chunks = []; let size = 0;
      const stream = sftp.createReadStream(path);
      stream.on('data', chunk => {
        size += chunk.length;
        if (size > 32 * 1024 * 1024) stream.destroy(new Error('Evidence exceeds 32 MiB limit'));
        else chunks.push(chunk);
      });
      stream.once('error', error => { clearTimeout(timer); reject(error); });
      stream.once('end', () => { clearTimeout(timer); resolve(Buffer.concat(chunks)); });
    });
  });
}

export async function verifyArchive(archive, job) {
  const unpacked = gunzipSync(archive, { maxOutputLength: 128 * 1024 * 1024 });
  const extract = tar.extract();
  const files = new Map(); let count = 0;
  await new Promise((resolve, reject) => {
    extract.on('entry', (header, stream, next) => {
      const name = header.name.replace(/^\.\//, '');
      if (++count > 5000 || name.includes('..') || name.startsWith('/') ||
          !['file', 'directory'].includes(header.type)) { reject(new Error('Unsafe evidence archive')); extract.destroy(); return; }
      const chunks = [];
      stream.on('data', chunk => chunks.push(chunk));
      stream.on('end', () => {
        if (header.type === 'file') {
          if (files.has(name)) { reject(new Error('Duplicate archive entry')); extract.destroy(); return; }
          files.set(name, Buffer.concat(chunks));
        }
        next();
      });
      stream.on('error', reject);
    });
    extract.on('finish', resolve).on('error', reject);
    extract.end(unpacked);
  });
  const manifest = JSON.parse(files.get('evidence/sha256.json')?.toString() ?? 'null');
  if (!manifest || typeof manifest !== 'object' || Array.isArray(manifest)) throw new Error('Missing evidence manifest');
  for (const [name, expected] of Object.entries(manifest)) {
    const data = files.get(`evidence/${name}`);
    if (!data || createHash('sha256').update(data).digest('hex') !== expected) throw new Error('Evidence digest mismatch');
  }
  for (const name of files.keys()) {
    if (name.startsWith('evidence/') && name !== 'evidence/sha256.json' && !Object.hasOwn(manifest, name.slice(9))) {
      throw new Error('Unmanifested evidence file');
    }
  }
  const summary = JSON.parse(files.get('evidence/summary.json')?.toString() ?? 'null');
  if (!summary) throw new Error('Missing release summary');
  validateSummary(summary, job.sha, job.workflowHash);
  if (files.get('exit-code')?.toString().trim() !== '0') throw new Error('Worker service did not finish successfully');
  return { summary, sha256: createHash('sha256').update(archive).digest('hex'), entries: files.size };
}
