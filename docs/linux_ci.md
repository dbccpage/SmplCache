# Linux validation without paid GitHub Actions

The release gate is a clean, committed checkout on an exclusively owned,
disposable Linux VM. The runner executes the shell steps and service definitions
in `.github/workflows/test.yml`; it does not dispatch GitHub Actions. Changes to
that workflow remain changes to the release gate. Unsupported job/step syntax
fails closed and must be implemented in the runner before use.

## Windows: one command

Requirements: working WSL2, PowerShell 7, outbound package-registry access,
15 GiB free disk, and approximately 4 GiB RAM available to WSL. Commit the change
first, then run from the repository:

```powershell
./scripts/ci/run-wsl.ps1
```

The wrapper downloads a SHA256-pinned Ubuntu 24.04 base, imports a uniquely named
WSL2 distro, installs Docker and Node, transfers only Git HEAD, and runs all four
Python jobs plus the native gate. It does not modify existing distros or global
WSL configuration. `-Jobs 2` reduces concurrent Python jobs. The default overall
deadline is 120 minutes; `-TimeoutMinutes` changes it explicitly.

For a quick infrastructure test only:

```powershell
./scripts/ci/run-wsl.ps1 -ProbeOnly
```

Evidence is exported to `.review-results/linux-ci/<run-id>/evidence.tar.gz` with
its SHA256. The wrapper verifies the registered distro's exact name and backing
path before unregistering it. If export or ownership verification fails, it
retains the distro and reports the problem so evidence is not destroyed. An
external process kill or host shutdown can also leave a distro: inspect its
registry backing path and export `/root/evidence` before manually removing only
that `SmplcacheCI-<run-id>` instance. Never use a blanket WSL cleanup command.

## Other Linux hosts

Use a **fresh disposable Ubuntu 24.04 x86_64 VM**, not a production server or a
shared Docker daemon. Tests restart databases, migrate Redis slots, and use fixed
localhost ports. The runner refuses an already populated Docker daemon, but
cannot prevent another actor from using the host concurrently.

Clone the exact commit into `/root/source`, review it, and run as root:

```bash
bash /root/source/scripts/ci/bootstrap.sh
# Start dockerd using the VM's service manager, or a persistent foreground session.
export PATH=/opt/smplcache-ci-tools/bin:$PATH
python /root/source/scripts/ci/run_linux.py \
  --disposable-host --output /root/evidence
```

Copy the evidence directory off the VM before deleting it. No GitHub or production
credentials are needed inside the runner. Unreviewed repository code executes as
root in this disposable environment; never attach production networks or secrets.

## What a pass means

- A real container reports the enforced 512 MiB memory limit and one-CPU quota.
- Python 3.10, 3.11, 3.12, and 3.13 each pass formatting, typing, SQL-claim checks,
  pytest, and a clean installed CLI smoke test. Node is mandatory for frontend tests.
- The Python 3.12 publication/recovery mutation gate passes.
- PostgreSQL, MySQL, SQL Server, Redis, and MongoDB live tests pass.
- Production native tests pass, including the bounded nonroot worker and live
  Redis slot migration. The hardened demo image and Chromium browser checks pass.
- Every JUnit skip matches an explicit test identity and reason in
  `scripts/ci/expected-skips.json`. This allows only existing Python API differences
  and the two documented container-node process-loss limitations. Required native
  tests cannot be satisfied by a skip.

`summary.json` records the source commit, workflow SHA256, scope, outcome, and test
counts. Stage JSON/logs, JUnit files, resolved Python packages, mutation evidence,
and Docker image metadata are retained. `sha256.json` inventories evidence files.
Failed attempts must remain separate from later runs; no automatic retry converts
failure into success. A probe pass explicitly has scope `probe`, not `release`.

Bootstrap inputs (Ubuntu, Node, uv, PyYAML, Turborepo) are pinned. Application
dependency ranges and Docker tags remain those declared by the project; their
resolved versions/digests are recorded rather than represented as bit-reproducible
builds. Review dependency updates and qualification scope before a release.

## Hosted Vercel CI

The dedicated `dbccpages-projects/smplcache-ci` project connects the private
`dbccpage/smplcache` repository. Automatic app deployments are disabled in
`vercel.json`. The initial hosted task is `ci:docker-capability`, with one CPU,
no task cache, and a 180-second process deadline. Bootstrap also requests one CPU.
It tests the actual hosted Docker limits before the expensive native gate is
considered compatible. It is deliberately named as a capability check, not a
release check. The full release gate remains the Linux runner above.

After linking the project, authorized maintainers can inspect runs with:

```bash
vercel ci list --scope dbccpages-projects --non-interactive
vercel ci inspect <run-id> --scope dbccpages-projects --non-interactive
vercel ci logs <run-id> --scope dbccpages-projects --non-interactive
```

Vercel CI is a beta service; the documented Hobby allowance is 200 CPU minutes
per month, including bootstrap time. A full matrix can consume a substantial
part of that allowance. Do not upgrade a plan or silently switch to paid GitHub
Actions. Expand hosted checks only after compatibility, runtime, and cost are
measured. The prior Vercel Sandbox environment did not enforce our required nested
memory limit; Sandbox results do not establish Vercel CI compatibility.

References: [Vercel CI](https://vercel.com/docs/ci),
[configuration](https://vercel.com/docs/ci/configuration),
[Docker images](https://vercel.com/docs/ci/image), and
[pricing](https://vercel.com/docs/ci/pricing).
