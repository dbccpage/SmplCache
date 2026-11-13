#!/usr/bin/env bash
# Exclusively owned disposable Brev VM. Never run on a workstation/shared host.
set -euo pipefail
test "$(id -u)" = 0
test -f /root/smplcache-demo-owned
cd /root/source
mkdir -p /root/demo
umask 077
case "${1:-}" in
  prepare)
    . scripts/ci/apt-lock-retry.sh
    export DEBIAN_FRONTEND=noninteractive
    apt_with_lock_retry update
    apt_with_lock_retry install -y python3-venv ca-certificates
    if ! command -v docker >/dev/null; then apt_with_lock_retry install -y docker.io; fi
    systemctl start docker
    python3 -m venv /root/demo/venv
    /root/demo/venv/bin/pip install '.[production]' 'pymssql>=2.2.11'
    /root/demo/venv/bin/python - <<'PY'
import secrets
from pathlib import Path
pg, ms = secrets.token_hex(24), 'Aa1!' + secrets.token_hex(24)
Path('/root/demo/database.env').write_text(
    f"export SMPL_DEMO_PG_DSN='host=127.0.0.1 port=5432 dbname=postgres user=postgres password={pg}'\n"
    f"export POSTGRES_PASSWORD='{pg}'\nexport SMPL_DEMO_MSSQL_PASSWORD='{ms}'\n"
    "export SMPL_DEMO_REDIS_URL='redis://127.0.0.1:6379/0'\n"
    "export SMPL_DEMO_MSSQL_HOST='127.0.0.1'\nexport SMPL_DEMO_DISPOSABLE=1\n"
)
PY
    . /root/demo/database.env
    docker build -f demo/hiring/postgres.Dockerfile -t smplcache-hiring-postgres .
    docker run -d --name smplcache-hiring-pg --memory 2g --cpus 1 --pids-limit 256 \
      -p 127.0.0.1:5432:5432 -e POSTGRES_PASSWORD smplcache-hiring-postgres \
      -c wal_level=logical -c max_replication_slots=10 -c max_wal_senders=10 -c output_plugin_libraries=wal2json
    docker run -d --name smplcache-hiring-redis --memory 256m --cpus 0.5 --pids-limit 64 \
      -p 127.0.0.1:6379:6379 redis:7-alpine redis-server --maxmemory 128mb --maxmemory-policy noeviction
    export MSSQL_SA_PASSWORD="$SMPL_DEMO_MSSQL_PASSWORD"
    docker run -d --name smplcache-hiring-mssql --memory 4g --cpus 2 --pids-limit 1024 \
      -p 127.0.0.1:1433:1433 -e ACCEPT_EULA=Y -e MSSQL_PID=Developer -e MSSQL_SA_PASSWORD \
      mcr.microsoft.com/mssql/server:2022-latest
    /root/demo/venv/bin/python - <<'PY'
import os, time
import psycopg, pymssql, redis
for attempt in range(90):
    try:
        with psycopg.connect(os.environ['SMPL_DEMO_PG_DSN'], connect_timeout=3) as c:
            assert c.execute('SHOW wal_level').fetchone()[0] == 'logical'
        c = pymssql.connect(server='127.0.0.1', user='sa', password=os.environ['SMPL_DEMO_MSSQL_PASSWORD'], database='tempdb', login_timeout=3)
        c.close()
        assert redis.Redis.from_url(os.environ['SMPL_DEMO_REDIS_URL'], socket_timeout=3).ping()
        break
    except Exception:
        if attempt == 89: raise RuntimeError('Database readiness deadline exceeded') from None
        time.sleep(2)
PY
    docker inspect smplcache-hiring-pg smplcache-hiring-redis smplcache-hiring-mssql \
      --format '{{.Name}} {{.Image}} memory={{.HostConfig.Memory}} cpus={{.HostConfig.NanoCpus}}' > /root/demo/images.txt
    touch /root/demo/ready
    ;;
  run)
    test -f /root/demo/ready
    [[ "$2" =~ ^[0-9]{1,5}(\.[0-9]{1,2})?$ ]]
    [[ "$3" =~ ^[a-f0-9]{16}$ ]]
    . /root/demo/database.env
    export SMPLCACHE_COMMIT="$(git rev-parse HEAD)"
    export SMPL_DEMO_IMAGE_RECEIPT=/root/demo/images.txt
    # Per-run paths are immutable; the stable pointer exposes the latest report.
    printf '%s' "$3" > /root/demo/current
    /root/demo/venv/bin/python -m demo.hiring.run --amount "$2" --output "/root/demo/runs/$3"
    ;;
  *) exit 2 ;;
esac
