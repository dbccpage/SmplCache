# Hosted full Linux CI

This dedicated Vercel Workflow controller provisions one disposable Brev CPU VM,
executes the exact commit's full `scripts/ci/run_linux.py` release gate, retains
private evidence, deletes the VM, and reports `smplcache/full-linux` on GitHub.
It does not dispatch GitHub Actions and does not require a running laptop.

The implementation requires an end-to-end qualification before enabling the
repository webhook. A Vercel build or Docker capability probe alone is not that
qualification. See `docs/linux_ci.md` for the release gate and its allowed skips.

## Trust and isolation

- Deploy this directory from reviewed source. Do not connect automatic controller
  deployments to pull requests. Changes to the controller require a deliberate
  deployment after review; jobs execute repository code only on disposable VMs.
- GitHub webhook requests require an HMAC over the raw body. Eligible events are
  main pushes and open, non-draft, same-repository pull requests. Forks require
  separate review and are not automatically executed.
- The controller verifies the current GitHub head before reserving and creating
  a worker. It fetches the immutable SHA using a scoped token in a short-lived
  Vercel Sandbox and transfers a Git bundle. Neither GitHub nor Brev credentials
  are copied to the test VM. SSH keys stay in the controller. First use pins the
  worker's SSH host fingerprint; later connections require the same fingerprint.
  Launch waits for Brev's latest environment-build task to succeed; the legacy
  RUNNING status alone can precede Docker installation and is not sufficient.
  Brev relay names and public IPv4 addresses are supported; private/local
  addresses are rejected. The trusted sandbox explicitly installs its SSH client.
- The worker runs as root and may execute destructive database tests. It must be
  freshly provisioned, exclusively owned and disconnected from production data.
- Evidence is bounded, privately stored, hashed, and checked against the requested
  SHA and workflow digest. Missing matrix groups, unsuccessful process exit,
  cleanup failures, unsafe tar entries and digest mismatches cannot pass.

## Deployment and secrets

Use Node 22 and the checked-in lockfile:

```sh
npm ci --ignore-scripts --no-audit --no-fund
npm audit --omit=dev
npm test
npm run build
vercel link --project smplcache-ci-controller --scope dbccpages-projects
```

The lockfile overrides vulnerable transitive CLI configuration/authentication
packages and minimatch with patched versions. Keep these overrides until the
upstream dependency constraints admit the fixes; validate build and runtime
compatibility when removing them. The canonical Linux gate includes the audit.

The dedicated project must have OIDC enabled for Vercel Sandbox. Connect a
**private** Blob store, which supplies `BLOB_READ_WRITE_TOKEN`. Configure these
encrypted environment variables for the intended deployment environments:

| Variable | Scope |
| --- | --- |
| `BREV_API_KEY` | Read/write in the designated CI organization |
| `GITHUB_CI_TOKEN` | Only `dbccpage/smplcache`: Contents read, Pull requests read, Commit statuses read/write |
| `GITHUB_WEBHOOK_SECRET` | Random 32-byte webhook signing secret |
| `CI_ADMIN_TOKEN` | Separate random 32-byte administrative bearer token |

Never put values in source, shell history, PRs, logs or worker environment
variables. Use Vercel's encrypted variables or ignored local environment files.
Deploy a preview, verify it, then deliberately deploy production with `vercel
--prod`. The first Vercel deployment automatically becomes production; keep the
webhook disconnected until validation is complete. Do not upgrade billing plans
or enable paid GitHub capacity as a fallback.

Configure a GitHub repository webhook for `push` and `pull_request`, JSON content,
TLS verification enabled, and `https://smplcache-ci-controller.vercel.app/api/github`.
Use the matching signing secret. The production alias must accept webhook traffic;
preview deployments should remain protected. The route itself always verifies
the signature. Set the required status context only after a real full run passes.

## Admission, cost and failure handling

The private `controller/state.json` Blob is a compare-and-swap ledger. Reads bypass
caches; writes require the previous ETag. Concurrent requests cannot independently
reserve the same budget or provision multiple workers. Storage/network errors
close admission. Never overwrite this ledger or clear an active entry to unblock
a run while a worker may still exist.

The selected Brev type is `cpu-e2.4vcpu-16gb` on `brev-nebius-prod` with 100 GiB
network SSD. The observed quote on November 12, 2026 was $0.1608/hour including
disk. Each creation rechecks the quote against a $0.18/hour ceiling. No GPU,
larger instance, other cloud or GCP fallback is allowed. Each attempt reserves
$0.54; a conservative elapsed-time charge is settled only after deletion is
verified. Admission stops at $16 per UTC month, leaving $4 of the requested $20
target for other usage/taxes. Record manual pilot usage in this ledger too.

This is an admission budget, **not a provider-enforced billing cap**. A provider
outage, expired credential, depleted Vercel allowance or failed deletion can keep
a VM billing. The `expires` label is metadata, not a Brev TTL. The independent
cleanup workflow runs after 135 minutes and retries deletion for up to two hours;
it shares Vercel availability with the controller. The VM service has a two-hour
runtime limit, which stops tests but does not delete the VM or its disk. Inspect
Brev billing and resource inventory after any unresolved cleanup failure.

Only one worker is admitted. Busy requests wait up to three hours. Duplicate
deliveries reuse the existing attempt; tests are not automatically rerun to get
a pass. Explicit retries are allowed only after a failed attempt has finished
and deletion has been verified. Previous evidence and charges remain in history.
Evidence downloads are limited to 32 MiB per collection; new admissions stop
before retained archives exceed the conservative 256 MiB storage allowance.
Archive retention is indefinite until reviewed maintenance; no silent eviction.
Launch diagnostics are redacted and saved privately before the controller sandbox
is stopped. Independent cleanup attempts to retain partial worker evidence too;
if the worker is unreachable, it logs that limitation and still proceeds with
deletion rather than leaving an indefinitely billable resource.

## Operations

All administrative routes require `Authorization: Bearer <CI_ADMIN_TOKEN>`:

| Route | Operation |
| --- | --- |
| `GET /api/status` | Private ledger, current worker, attempt history and monthly accounting |
| `POST /api/run` | JSON `{ "sha": "<40-hex-current-head>", "pr": 67 }`; omit `pr` for main |
| `POST /api/run` with `"retry": true` | Deliberate retry of a failed, fully cleaned-up attempt |
| `POST /api/reconcile` | JSON `{ "sha": "...", "id": "<attempt-id>" }`; force cleanup of that exact attempt |

Vercel's Workflow dashboard contains durable run and cleanup run IDs. The ledger
contains the private evidence pathname and SHA256. Download it with the Blob SDK
using the store credential and verify the digest before local inspection. Do not
publish private logs or issue a public Blob URL.

If creation times out, the controller searches only the attempt's unique name,
checks organization, instance type, disk size and persisted ID, and refuses an
ambiguous match. It does not automatically repeat an ambiguous create. Cleanup
does not release admission until Brev confirms the named worker is absent.
If recovery is necessary, inspect that exact worker, retain available evidence,
then call `/api/reconcile`; never use `brev delete --all`. An old cleanup workflow
cannot delete a newer retry's worker.

Rotate credentials in Vercel and redeploy before expiry. Do not revoke the Brev
key while workers still need deletion. If a key is already invalid, replace it
and invoke reconciliation. Disable the webhook before retiring the controller,
verify there are no live workers, then archive the ledger and evidence.

Official references: [Brev CI/CD](https://docs.nvidia.com/brev/guides/ci-cd),
[Workflow pricing](https://vercel.com/docs/workflows/pricing),
[Blob SDK](https://vercel.com/docs/vercel-blob/using-blob-sdk).
