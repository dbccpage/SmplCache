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
