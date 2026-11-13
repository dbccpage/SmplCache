"""Exercise boot-time package lock handling without touching a real package manager."""

import os
from pathlib import Path
import subprocess
import sys

import pytest


@pytest.mark.skipif(
    sys.platform != "linux", reason="Bootstrap shell tests require Linux"
)
@pytest.mark.parametrize("mode,code,calls", [("lock", 0, 3), ("permanent", 37, 1)])
def test_bootstrap_retries_only_package_lock_contention(tmp_path, mode, code, calls):
    helper = Path(__file__).resolve().parents[1] / "scripts/ci/apt-lock-retry.sh"
    fake_apt = tmp_path / "apt-get"
    fake_apt.write_text("""#!/bin/bash
count=0
if test -f "$APT_TEST_COUNT"; then read -r count < "$APT_TEST_COUNT"; fi
count=$((count + 1))
printf '%s\\n' "$count" > "$APT_TEST_COUNT"
if test "$APT_TEST_MODE" = permanent; then
  echo 'E: package unavailable'
  exit 37
fi
if test "$count" -lt 3; then
  echo 'E: Could not get lock /var/lib/apt/lists/lock. It is held by process 1190 (apt-get)'
  exit 100
fi
echo 'Package manager succeeded'
""")
    fake_apt.chmod(0o755)
    fake_sleep = tmp_path / "sleep"
    fake_sleep.write_text("#!/bin/bash\nexit 0\n")
    fake_sleep.chmod(0o755)
    count_file = tmp_path / "calls"
    result = subprocess.run(
        ["bash", "-c", 'source "$1"; apt_with_lock_retry update', "test", str(helper)],
        env={
            **os.environ,
            "PATH": f"{tmp_path}:{os.environ['PATH']}",
            "APT_TEST_MODE": mode,
            "APT_TEST_COUNT": str(count_file),
        },
        text=True,
        capture_output=True,
        timeout=10,
    )
    assert result.returncode == code, result.stdout + result.stderr
    assert int(count_file.read_text()) == calls
