# Engineering expectations

Treat smplcache as production software. Favor correctness, clear operational
boundaries, and reproducible evidence over broad claims or a merely green badge.

- Preserve publication, recovery, isolation, security, and resource-limit gates.
  Fix the cause of a failing check; do not weaken it to obtain a pass.
- Add focused regression coverage for behavioral fixes. Review failure paths,
  concurrency, compatibility, and rollback implications when relevant.
- Use `docs/linux_ci.md` for Linux validation. Do not use paid GitHub Actions.
  Native database tests are destructive: use a fresh disposable Linux host.
- Tie evidence to the tested commit. Report skipped, missing, or blocked checks
  explicitly. A capability probe is not a release qualification.
- Keep secrets out of source, logs, artifacts, and pull requests. CI jobs execute
  repository code and must not receive production credentials.
- Review changes and retain failure evidence before retrying. Never merge on a
  partial check set presented as a full release gate.
- Production readiness is an engineering objective, not a certification or an
  endorsement by any company. Preserve the documented product limitations.
