# Hosted database walkthrough

Entry point: `https://smplcache.anomalon.com/hiring/`. The existing Render web
service serves the presentation; a Vercel Workflow owns a disposable Brev CPU
worker. Nothing requires Docker on the presenter's computer.

## Presentation (five to eight minutes)

1. Open the page before the meeting. Expand Presenter controls, enter the
   presenter key and start the hosted lab. Allow several minutes for provisioning,
   image pulls and database readiness. The first run starts automatically.
2. Explain the problem: a write does not necessarily invalidate an aggregate,
   but missing evidence must never become a guessed cached answer.
3. Navigate from the aligned snapshot to the unrelated-column update (preserve)
   and amount update (repair). Show cache and independently queried SQL side by
   side. Change the amount and run again to demonstrate actual database work.
4. Show rollback, cross-tenant refusal and the missing Redis mirror. Explain the
   explicit origin fallback and reconstruction from PostgreSQL's durable state.
5. Show the injected exception after durable publication. A fresh worker session
   recovers without applying the delta twice. This is not an OS-crash test.
6. Move to SQL Server: actual T-SQL and SQL verification, with scripted before/after
   replay. Incomplete replay withholds the cached result. Do not claim native SQL
   Server CDC capture or parity with the PostgreSQL production integration.
7. Save the JSON evidence. Point to its commit, input, server versions and results.
   Stop the worker and wait for deletion confirmation. Saved steps remain viewable
   and are explicitly marked as recorded evidence.

Suggested introduction: “I built a bounded SQL cache-maintenance engine. This
demo shows the cases where it can preserve or repair an answer, and the cases
where it refuses. My focus was the database correctness boundary: transactions,
authorization, source evidence, durable publication and recovery.”

## Operator configuration

- Vercel `smplcache-ci-controller`: `DEMO_SOURCE_SHA` is an explicitly reviewed,
  immutable repository commit; `DEMO_PROXY_TOKEN` is a new demo-only secret.
- Render `smplcache-live`: `SMPLCACHE_DEMO_PROXY_TOKEN` matches that secret;
  `SMPLCACHE_DEMO_PRESENTER_TOKEN` is a different randomly generated secret.
- Presenter key is stored in the owner's Git-ignored `.env.local` and the Render
  secret configuration. It is never bundled into JavaScript. Enter it into the
  password field; the browser holds it only in memory. “Forget key” clears it.
- Render environment values are managed through the service's secret settings.
  Blueprint omission preserves them; never put literal values in `render.yaml`.
- Existing Brev and GitHub credentials stay in the Vercel controller and its
  trusted transfer sandbox. Repository code executes only on the disposable VM.
  Database passwords are generated inside the VM. Database ports bind loopback.

Start/run/stop are bounded commands, not arbitrary SQL or shell access. Public
GET requests return only demo status and synthetic evidence. Render caches reads
for ten seconds; it does not contact the worker directly. The controller polls
every fifteen seconds while active. Evidence display is therefore delayed.

## Limits, costs and recovery

The shared CI ledger admits one worker at a time, reserves two hours at the
existing $0.18/hour ceiling and refuses admission above its $16 monthly compute
budget. Actual provider charges and non-compute platform quotas still need review;
the ledger is an admission estimate, not a billing API. No paid tier is enabled.
The session deadline is sixty minutes from admission, including setup. An
independent durable workflow starts cleanup at sixty-five minutes even if the
main workflow fails. Deletion confirmation, not a successful DELETE request,
releases the reservation. Provider deletion can take several minutes.

PostgreSQL has 2 GiB, Redis 256 MiB and SQL Server 4 GiB container limits. The
scenario process has a 512 MiB memory limit, one-CPU quota and three-minute
execution limit. SQL Server Developer is only used for this non-production
demonstration. Images are version-tagged; image IDs and resource configuration
are recorded on the worker. Registry tag drift remains possible between sessions.

If a run fails, keep its report and inspect the private workflow logs. Do not
present the last successful recording as the failed run's result. A stopped or
failed worker cannot serve new cached values through this presentation API.
If deletion is unconfirmed, inspect the workspace by its exact recorded name and
ID; do not clear ledger admission or delete unrelated Brev workspaces.

## Verification and review boundary

Unit tests cover amount validation, evidence redaction, presenter authentication,
proxy behavior, budget sharing, duplicate admission and deletion accounting.
The full Linux gate executes the walkthrough twice against disposable native
PostgreSQL, Redis and SQL Server, including a zero amount. Existing native,
publication, recovery, tenant and resource-limit gates remain required.

Release receipts and a successful hosted rehearsal must be added before declaring
the hiring epic complete. Jeremy's database review and personal rehearsal are
human acceptance steps, not something an automated test can claim to perform.
