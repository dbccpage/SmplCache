# Row-local SQL admission (phase 1)

The single-table extractor admits nested AND/OR/NOT, column/literal comparisons,
IN/NOT IN with literal lists, BETWEEN, IS NULL/IS NOT NULL and Boolean/NULL
constants. The join extractor retains its earlier conjunction fragment.
`Predicate(terms=...)` and `Predicate.from_eq(...)` remain valid. New expressions
are available from `smplcache.predicates`; construct `Predicate(expression=...)`.
The legacy `.terms` view raises for an expression it cannot represent, rather
than silently discarding OR/NOT. Every expression contributes its columns to
the query dependency and evidence sets.

For each group, the retained state is `(s, n, r)`: the sum of non-NULL aggregate
inputs, their count, and the number of WHERE-admitted rows. An aggregate-local
condition changes the input contributing to `s` and `n`; it does not change `r`.
Inserts add a row's state vector, deletes subtract it, and updates subtract the
old vector before adding the new one, possibly in another group. By induction on
complete valid row events, this preserves the same three sufficient statistics
as a fresh scan. A grouped result exists iff `r > 0`; SUM is NULL iff `n = 0`.
The implementation's evidence checks and arithmetic are additional obligations
to this algebraic argument, exercised by the differential tests below.

The evaluator carries TRUE/FALSE/UNKNOWN until WHERE admits only TRUE. Negating
UNKNOWN keeps UNKNOWN. IN can be TRUE despite another NULL list element;
NOT IN with a NULL list element never passes WHERE. Values must have compatible
types; floats, non-finite Decimal values and implicit numeric/text coercion are
not admitted. This is a typed SQL fragment, not an implementation of every
database's implicit conversion or collation rules. Comparisons retain the
existing binary-text contract.

The delta invariant is unchanged: subtract the old row's admitted contribution,
add the new row's contribution, and preserve the row count that determines group
existence. Only complete admitted images and types permit REPAIR. Missing old
predicate evidence on a potentially affected extended predicate returns
`old_image_incomplete`. Existing security-column invalidation remains in force.

## Aggregate-local conditions

Admitted forms are SUM(CASE WHEN p THEN column-or-exact-number ELSE 0 END),
COUNT(CASE WHEN p THEN 1 END), and PostgreSQL SUM/COUNT/COUNT(*)/AVG FILTER.
One aggregate per query remains the boundary. The aggregate filter is stored
separately from WHERE: a row can keep a group alive while contributing zero or
NULL to its aggregate. SUM CASE ELSE 0 and SUM FILTER therefore have different
empty-contribution results. Arbitrary CASE, nested CASE, extra WHEN arms and
unverified aggregate expressions remain refused.

COUNT(*) FILTER uses a filtered constant input to COUNT, while the separate
unfiltered row count tracks group existence. Initial population and maintenance
share the contribution rule; cold rebuild and replay render the same admitted
meaning. Integer/Decimal sums preserve small signed contributions. AVG retains
the existing Decimal division contract; nonterminating quotients are not claimed
to have exact finite decimal representations.

PostgreSQL FILTER and ILIKE are rejected in the T-SQL extractor with named native
syntax boundaries. T-SQL supports the admitted CASE forms and LIKE under a
declared profile. Parsing a translated syntax does not establish native support.

## Text and cast boundaries

LIKE requires explicit `parse_sql(..., text_profile="ascii_binary")` or
`text_profile="ascii_ci"`. The caller must establish that the source column's
type/collation has the chosen behavior. These flags govern LIKE, not every
comparison in the query. ASCII values only, no NUL, `%`/`_` wildcards and explicit
single-character escape rules are supported. ILIKE uses ASCII case folding.
Out-of-profile seed/change evidence is refused or invalidated. Cold rebuild
validates this evidence before publishing state, which currently costs a scan.

The native tests use PostgreSQL TEXT with C collation and SQL Server NVARCHAR
with Latin1_General_100_BIN2. Other locales, nondeterministic collations, SQL
Server VARCHAR trailing-blank behavior and bracket wildcard classes are not
covered. PostgreSQL's default backslash escape is retained; SQL Server and
SQLite have no default escape. Trailing escapes are refused. These boundaries
follow the documented [PostgreSQL matching rules](https://www.postgresql.org/docs/current/functions-matching.html)
and [SQL Server matching rules](https://learn.microsoft.com/en-us/sql/t-sql/language-elements/like-transact-sql?view=sql-server-ver17).

Only range-checked integer literal casts to SMALLINT/INT/BIGINT are admitted.
Column casts, overflow, locale/time-dependent casts, functions and other targets
remain `cast_semantics_unverified` or the extractor's explicit node refusal.

## Evidence

`tests/test_predicate_expansion.py::test_operator_stream_oracle` runs 1,000
Hypothesis examples per operator variant (24 variants), with NULL-heavy grouped
and ungrouped initial states and random INSERT/UPDATE/DELETE streams. Each state
is compared to independently executed SQLite SQL after every event. No new
REPAIR path is justified by the production evaluator serving as its own oracle.

Additional cases check all three-valued truth tables, dependency completeness,
escape behavior, type/profile refusal, both dialect parsers, SQLite/DuckDB cold
rebuilds, replay SQL, disappearing groups, and exact Decimal cancellation.
Live CI also executes native PostgreSQL/SQL Server queries under the profiles
above. The bounded mutation campaign adds seven SQL faults to the eleven
publication/recovery faults. These are scoped checks, not exhaustive proof.

Six previously rejected examples are retained verbatim in
`tests/corpus/must_accept_phase1.sql` and tested for admission in both parsers.
Their old rejection slots now contain unsupported neighboring expressions;
the existing rejection assertions remain active. This is a deliberate admission
change, not removal of failing cases without replacement evidence.


## Cold reconstruction boundary

Extended row-local predicates and aggregate-local CASE/FILTER read source rows
and apply the admitted type-strict contribution evaluator, for both aggregates
and extrema.
They do not delegate predicate coercion or exact Decimal literals to a backend
SQL expression. This adds an O(source-row-count) scan to these cold rebuilds.
Legacy comparison conjunctions retain their SQL fast paths only when retained
seed/write type evidence is compatible and numeric literals survive the backend
storage profile exactly; otherwise they refuse or use the exact row fallback.
Unfiltered grouped aggregation and extrema keep their SQL fast paths.
The SQLite Decimal sum accumulator uses the kernel's context-independent addition.

The adapter refuses `substrate_decimal_not_exactly_representable` before seeding
or applying a Decimal row that would be rounded by SQLite NUMERIC or DuckDB
DECIMAL(38,10) storage. This is a conservative source-storage admission boundary,
not recovery of precision already lost in an external database. The regression
suite covers high-precision conditional literals, mixed-type and float predicate
refusals, source-storage rounding, and sums beyond the active Decimal context.


For exact row reconstruction, SQLite booleans are restored only from retained,
unambiguous boolean source-type evidence. Integers are not guessed to be
booleans, mixed relevant type evidence is refused, and unrelated columns do
not impose extra type requirements. This preserves boolean IN/CASE without
admitting integer/boolean coercion. Context templates must be bound before
cold row access.
