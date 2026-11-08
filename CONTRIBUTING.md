# Contributing & Repository Governance

SmplCache is **source-available proprietary software** (Copyright (c) 2026 Jeremy H. Carroll, All Rights Reserved). The repository is publicly visible on GitHub for technical inspection, verification, and automated continuous integration (CI), while remaining 100% private intellectual property. See [LICENSE](LICENSE) for full terms.

External pull requests are not accepted without a signed Contributor License Agreement (CLA) transferring all copyright and intellectual property rights to Jeremy H. Carroll.

## The Professional Bar
Every change in this repository must adhere to these invariants:

1. **No silent under-invalidation**: If a SQL shape intersects a CDC write, and the required repair evidence is not present, the engine must emit an `invalidate` or `unsupported` decision.
2. **No repair claim without evidence**: Theorem 7 specifies the exact CDC evidence required to repair aggregates. Validate that required evidence is present before applying deltas.
3. **No unsupported SQL feature quietly accepted**: If the `extractor` encounters a construct outside the admitted SQL fragment, it must explicitly reject it.

## Claim Discipline
We do not make heuristic guesses and call them optimizations. We compute boundaries and certify them.
Every feature must be accompanied by tests that explicitly check both its positive behavior and its refusal boundaries.

## Development Setup
```bash
python -m venv .venv
source .venv/bin/activate
pip install -e ".[dev,demo,numpy,duckdb]"
pytest
black --check .
mypy smplcache demo
```
