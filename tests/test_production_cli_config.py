# License: Proprietary — All Rights Reserved (Source-Available for Non-Commercial Evaluation Only).
# Copyright: Copyright 2026 Jeremy Carroll
"""The CLI configuration admits ``max_coalesce`` (review P2-5)."""

import json
from pathlib import Path

import pytest

from smplcache.production import ProductionError
from smplcache.production_cli import DEFAULT_MAX_COALESCE, configuration

EXAMPLE = Path(__file__).resolve().parents[1] / "examples/production.postgres.json"


def _write(tmp_path, **changes):
    config = json.loads(EXAMPLE.read_text(encoding="utf-8"))
    config.update(changes)
    path = tmp_path / "config.json"
    path.write_text(json.dumps(config), encoding="utf-8")
    return path


def test_max_coalesce_is_optional_and_defaults_to_coalesced():
    assert "max_coalesce" not in configuration(EXAMPLE)
    assert DEFAULT_MAX_COALESCE == 64


@pytest.mark.parametrize("value", [1, 64, 1024])
def test_max_coalesce_is_admitted(tmp_path, value):
    assert configuration(_write(tmp_path, max_coalesce=value))["max_coalesce"] == value


@pytest.mark.parametrize("value", [0, 1025, True, "1", 1.0])
def test_invalid_max_coalesce_is_refused(tmp_path, value):
    with pytest.raises(ProductionError, match="invalid_configuration_max_coalesce"):
        configuration(_write(tmp_path, max_coalesce=value))


def test_unknown_fields_are_still_refused(tmp_path):
    with pytest.raises(ProductionError, match="invalid_configuration_fields"):
        configuration(_write(tmp_path, coalesce=1))


def test_max_slot_lag_bytes_is_optional_and_admitted(tmp_path):
    assert "max_slot_lag_bytes" not in configuration(EXAMPLE)
    config = configuration(_write(tmp_path, max_slot_lag_bytes=64 * 1024 * 1024))
    assert config["max_slot_lag_bytes"] == 64 * 1024 * 1024


@pytest.mark.parametrize("value", [0, -1, 1.5, True, "1073741824", None])
def test_invalid_max_slot_lag_bytes_is_refused(tmp_path, value):
    with pytest.raises(
        ProductionError, match="invalid_configuration_max_slot_lag_bytes"
    ):
        configuration(_write(tmp_path, max_slot_lag_bytes=value))


@pytest.mark.parametrize("configured", [None, 12345])
def test_max_slot_lag_bytes_reaches_the_source(tmp_path, monkeypatch, configured):
    import smplcache.production_cli as cli

    seen = {}

    class Stop(Exception):
        pass

    def source(*args, **kwargs):
        seen.update(kwargs)
        raise Stop

    monkeypatch.setattr(cli, "PostgresSource", source)
    monkeypatch.setenv("SMPL_PG_DSN", "dsn")
    changes = {} if configured is None else {"max_slot_lag_bytes": configured}
    with pytest.raises(Stop):
        cli.prepare(configuration(_write(tmp_path, **changes)))
    assert seen["max_slot_lag_bytes"] == (
        cli.DEFAULT_MAX_SLOT_LAG_BYTES if configured is None else configured
    )


def test_check_reports_the_namespaces_blocking_the_pool_cutover(
    tmp_path, monkeypatch, capsys
):
    import json

    import smplcache.production_cli as cli
    from smplcache.production import Identity, Limits

    closed = []

    class Authority:
        limits = Limits()

        def cutover_blockers(self):
            return ["old-a", "old-b"]

        def close(self):
            closed.append("authority")

    class Closable:
        def close(self):
            closed.append("closable")

    class Mirror:
        client = Closable()

    class Source(Closable):
        # ``check`` also arms the numeric guard from the live schema (PR #61).
        def validate_catalog(self, catalog, schema):
            assert schema == "s"
            catalog.armed = True

        def backend_start_visible(self):
            return True

    class Catalog:
        armed = False

        def numeric_report(self):
            assert self.armed
            return {"numeric_columns": {}, "warnings": []}

    identity = Identity("pg", "1:1:1", "slot", "q", "s", "sec", "bin")
    monkeypatch.setattr(
        cli,
        "prepare",
        lambda config: (Source(), Catalog(), identity, Authority(), Mirror()),
    )
    assert cli.main(["check", "--config", str(_write(tmp_path))]) == 0
    out = json.loads(capsys.readouterr().out)
    assert out["control_origin_cutover_blockers"] == ["old-a", "old-b"]
    # Both reports are in one ``check`` output.
    assert out["numeric_columns"] == {} and out["warnings"] == []
    assert out["dsn_role_sees_all_backend_start"] is True
