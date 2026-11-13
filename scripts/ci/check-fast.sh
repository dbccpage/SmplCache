#!/usr/bin/env bash
# Hosted feedback checks. The complete release gate is run_linux.py.
set -euo pipefail
export OPENBLAS_NUM_THREADS=1 OMP_NUM_THREADS=1
if ! python3 -c 'import ensurepip' >/dev/null 2>&1; then
  apt-get update
  DEBIAN_FRONTEND=noninteractive apt-get install -y python3-venv
fi
python3 -m venv .ci-venv
export PATH="$PWD/.ci-venv/bin:$PATH"
python -m pip install -e '.[dev,demo,numpy,duckdb]'
black --check .
python -m mypy smplcache demo scripts/check_sql_coverage.py scripts/qualify_read_contention.py
python scripts/check_sql_coverage.py
mkdir -p .review-results/vercel-fast
git rev-parse HEAD > .review-results/vercel-fast/commit.txt
python -m pip freeze > .review-results/vercel-fast/dependencies.txt
python -m pytest tests/test_ci_bootstrap.py tests/test_linux_ci_runner.py tests/test_read_contention_qualification.py tests/test_production_cluster_admission.py -q -ra --junitxml=.review-results/vercel-fast/junit.xml
python - <<'PY'
import sys
from pathlib import Path
sys.path.insert(0, 'scripts/ci')
from run_linux import validate_junit
print(validate_junit(Path('.review-results/vercel-fast/junit.xml'), {}))
PY
echo 'PASS: hosted fast checks. Full release validation still requires the Linux runner.'
