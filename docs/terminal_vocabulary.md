# Terminal vocabulary

SmplCache retains its four existing DecisionKind values. This table relates the
action vocabulary to the BQNF fermion-sign gate; it does not transfer a proof
between domains or authorize a SQL repair from a BQNF label alone.

| BQNF terminal | BQNF action | SmplCache decision | Required SQL interpretation |
| --- | --- | --- | --- |
| Positivity | Preserve | PRESERVE | Independently certify that this cached result is unchanged. |
| DeterminantalPositivity | Preserve | PRESERVE | Same action; determinant hypotheses are not SQL evidence. |
| ExactCancellation | Repair | REPAIR | Execute a supported exact delta with complete evidence and required retained state. |
| OpenGaugeObstruction | Quarantine | INVALIDATE | Evict and give an explicit reason; obtain a source reread. |
| OpenSignObstruction | Quarantine | INVALIDATE | Evict and give an explicit reason; do not guess a repair. |
| Refused | Refuse | UNSUPPORTED | Refuse the unadmitted shape/evidence profile explicitly. |

The source mapping was read at
[`simplex-normal-forms` commit e7320e8](https://github.com/dbccpage/simplex-normal-forms/blob/e7320e8286ae761a2475ddbdccdfdd98ff9c75f8/normal_forms/domain/bqnf_fsign.py#L149).
That repository was not modified. No new DecisionKind or runtime BQNF dependency
is added. Quarantine and INVALIDATE are a comparison of recovery actions, not
identical mathematical predicates. SQL repair still requires the named oracle
evidence and source/state assumptions listed in `sql_coverage.md`.

An exported certificate records an actual decision and its evidence metadata.
Verifying its hash chain checks the exported record sequence; it does not prove
the decision's mathematics or authenticate the producer. See `certificate_exports.md`.
