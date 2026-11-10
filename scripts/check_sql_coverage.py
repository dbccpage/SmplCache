# License: Proprietary — All Rights Reserved (Source-Available for Non-Commercial Evaluation Only).
# Copyright: Copyright 2026 Jeremy Carroll
"""Check declared SQL coverage against test definitions and executable admission.

This does not run property campaigns or native services. Test execution evidence
belongs to a particular validated commit, not to the presence of a test name.
"""

from __future__ import annotations

import argparse
import ast
import importlib
import inspect
import json
from pathlib import Path
import re
import sys
from typing import Any

ROOT = Path(__file__).resolve().parents[1]
START = "<!-- sql-coverage:begin -->"
END = "<!-- sql-coverage:end -->"
APIS = {
    "parse_sql",
    "parse_join_sql",
    "parse_set_sql",
    "parse_window_sql",
    "parse_recursive_sql",
}


class CoverageError(ValueError):
    pass


def require(condition: Any, message: str) -> None:
    if not condition:
        raise CoverageError(message)


def unique_object(pairs: list[tuple[str, Any]]) -> dict[str, Any]:
    result: dict[str, Any] = {}
    for key, value in pairs:
        require(key not in result, f"duplicate JSON field: {key}")
        result[key] = value
    return result


def load_manifest(root: Path = ROOT) -> dict[str, Any]:
    return json.loads(
        (root / "docs/sql_coverage.json").read_text(encoding="utf-8"),
        object_pairs_hook=unique_object,
        parse_constant=lambda value: (_ for _ in ()).throw(
            CoverageError(f"non-finite JSON value: {value}")
        ),
    )


def fields(value: Any, expected: set[str], label: str) -> None:
    require(
        type(value) is dict and set(value) == expected, f"{label}: unexpected fields"
    )


def nonempty(value: Any, label: str) -> None:
    require(isinstance(value, str) and bool(value.strip()), f"{label}: empty text")


def local_file(root: Path, value: str) -> Path:
    require(
        isinstance(value, str) and "\\" not in value, "use repository-relative paths"
    )
    path = (root / value).resolve()
    require(path.is_relative_to(root.resolve()), f"path outside repository: {value}")
    require(
        not Path(value).is_absolute() and ".." not in Path(value).parts,
        f"invalid path: {value}",
    )
    require(path.is_file(), f"missing file: {value}")
    return path


def check_evidence(root: Path, spec: dict[str, Any]) -> None:
    fields(spec, {"nodeid", "kind", "examples", "variants", "scope"}, "evidence")
    nonempty(spec["scope"], "evidence scope")
    nonempty(spec["nodeid"], "evidence nodeid")
    nonempty(spec["kind"], "evidence kind")
    require(spec["kind"] in {"property", "unit", "native"}, "unknown evidence kind")
    require(
        type(spec["examples"]) is int and spec["examples"] >= 0,
        "invalid example budget",
    )
    require(
        type(spec["variants"]) is int and spec["variants"] > 0, "invalid variant count"
    )
    parts = spec["nodeid"].split("::")
    require(
        len(parts) == 2, f"expected a file::test_function reference: {spec['nodeid']}"
    )
    filename, name = parts
    require(
        filename.startswith("tests/") and filename.endswith(".py"),
        "evidence must name a test file",
    )
    require(
        name.isidentifier() and name.startswith("test_"),
        "evidence must name a test function",
    )
    path = local_file(root, filename)
    module = importlib.import_module(filename[:-3].replace("/", "."))
    if module.__file__ is None:
        raise CoverageError(f"test module has no source file: {filename}")
    require(
        Path(module.__file__).resolve() == path,
        f"import resolved outside this checkout: {filename}",
    )
    function = getattr(module, name, None)
    require(
        inspect.isfunction(function) and function.__module__ == module.__name__,
        f"unresolved test: {spec['nodeid']}",
    )
    require(
        getattr(module, "__test__", True) and getattr(function, "__test__", True),
        f"disabled test is not coverage evidence: {spec['nodeid']}",
    )

    marks = list(getattr(function, "pytestmark", []))
    module_marks = getattr(module, "pytestmark", [])
    if not isinstance(module_marks, list):
        module_marks = [module_marks]
    require(
        not any(
            mark.name in {"skip", "skipif", "xfail"} for mark in marks + module_marks
        ),
        f"marked test is not coverage evidence: {spec['nodeid']}",
    )
    variants = 1
    for mark in marks + module_marks:
        if mark.name == "parametrize":
            values = mark.args[1] if len(mark.args) > 1 else mark.kwargs["argvalues"]
            require(
                hasattr(values, "__len__") and len(values) > 0,
                "unbounded/empty test parametrization",
            )
            for value in values:
                require(
                    not any(
                        m.name in {"skip", "skipif", "xfail"}
                        for m in getattr(value, "marks", ())
                    ),
                    "marked test variant is not coverage evidence",
                )
            variants *= len(values)
    require(
        variants == spec["variants"],
        f"variant count drift: {spec['nodeid']} ({variants} != {spec['variants']})",
    )

    from hypothesis import Phase, is_hypothesis_test, settings

    if spec["kind"] == "property":
        require(
            is_hypothesis_test(function), f"not a Hypothesis property: {spec['nodeid']}"
        )
        # Hypothesis exposes no public per-function settings accessor. Fail closed
        # if its decorator metadata changes, rather than inventing an example count.
        configured = getattr(function, "_hypothesis_internal_use_settings", None)
        if not isinstance(configured, settings):
            raise CoverageError("Hypothesis settings metadata unavailable")
        require(
            Phase.generate in configured.phases,
            f"property generation disabled: {spec['nodeid']}",
        )
        require(
            configured.max_examples == spec["examples"] and spec["examples"] > 0,
            f"example budget drift: {spec['nodeid']} ({configured.max_examples} != {spec['examples']})",
        )
    else:
        require(
            spec["examples"] == 0 and not is_hypothesis_test(function),
            "property budgets require property evidence",
        )


def check_manifest(manifest: dict[str, Any], root: Path = ROOT) -> dict[str, int]:
    fields(manifest, {"version", "evidence", "features"}, "manifest")
    require(
        type(manifest["version"]) is int and manifest["version"] == 1,
        "unknown coverage version",
    )
    require(
        type(manifest["evidence"]) is dict and manifest["evidence"],
        "missing evidence registry",
    )
    require(
        type(manifest["features"]) is list and manifest["features"],
        "missing feature rows",
    )
    for key, spec in manifest["evidence"].items():
        require(re.fullmatch(r"[a-z][a-z0-9_]*", key), "invalid evidence identifier")
        check_evidence(root, spec)

    import smplcache

    names: set[str] = set()
    references: set[str] = set()
    cases = 0
    strings: dict[str, set[str]] = {}
    for row in manifest["features"]:
        fields(
            row,
            {
                "id",
                "feature",
                "phase",
                "api",
                "dialects",
                "profile",
                "extract",
                "preserve",
                "repair",
                "invalidate",
                "limits",
                "contract",
                "evidence",
                "reasons",
                "cases",
            },
            "feature",
        )
        require(
            isinstance(row["id"], str) and re.fullmatch(r"[a-z][a-z0-9_]*", row["id"]),
            "invalid feature identifier",
        )
        require(row["id"] not in names, f"duplicate feature: {row['id']}")
        names.add(row["id"])
        require(type(row["phase"]) is int and 0 <= row["phase"] <= 7, "invalid phase")
        for key in ("feature", "profile", "limits"):
            nonempty(row[key], key)
        local_file(root, row["contract"])
        require(
            row["extract"] in {"admitted", "separate API", "event adapter", "rejected"},
            "invalid extraction status",
        )
        for key in ("preserve", "repair", "invalidate"):
            require(type(row[key]) is bool, f"{key} must be a boolean")
        if row["extract"] == "rejected":
            require(
                not any(row[k] for k in ("preserve", "repair", "invalidate")),
                "rejected syntax cannot claim maintenance",
            )
        require(
            type(row["evidence"]) is list and row["evidence"], "feature has no evidence"
        )
        require(
            all(isinstance(ref, str) for ref in row["evidence"]),
            "invalid evidence reference",
        )
        require(
            len(set(row["evidence"])) == len(row["evidence"]),
            "duplicate feature evidence",
        )
        for ref in row["evidence"]:
            require(ref in manifest["evidence"], f"unresolved evidence: {ref}")
            references.add(ref)
        properties = [
            manifest["evidence"][ref]
            for ref in row["evidence"]
            if manifest["evidence"][ref]["kind"] == "property"
        ]
        if row["repair"]:
            require(properties, f"REPAIR requires property evidence: {row['id']}")
            if row["phase"] > 0:
                require(
                    any(p["examples"] >= 1000 for p in properties),
                    f"new REPAIR requires 1,000-example evidence: {row['id']}",
                )
        require(
            type(row["reasons"]) is list and row["reasons"],
            "feature has no reason codes",
        )
        for reason in row["reasons"]:
            fields(reason, {"code", "source"}, "reason")
            nonempty(reason["code"], "reason code")
            source = local_file(root, reason["source"])
            require(
                source.suffix == ".py" and reason["source"].startswith("smplcache/"),
                "reason needs an owning Python source",
            )
            if reason["source"] not in strings:
                strings[reason["source"]] = {
                    n.value
                    for n in ast.walk(ast.parse(source.read_text(encoding="utf-8")))
                    if isinstance(n, ast.Constant) and isinstance(n.value, str)
                }
            require(
                reason["code"] in strings[reason["source"]],
                f"reason code drift: {reason['code']}",
            )
        require(
            type(row["dialects"]) is list and row["dialects"],
            "missing dialect/profile scope",
        )
        require(len(set(row["dialects"])) == len(row["dialects"]), "duplicate dialect")
        require(
            set(row["dialects"]) <= {"postgres", "tsql", "sqlite", "decoded CDC"},
            "unknown dialect",
        )
        require(type(row["cases"]) is list, "invalid admission cases")
        if row["api"] is None:
            require(
                row["extract"] == "event adapter"
                and not row["cases"]
                and row["dialects"] == ["decoded CDC"],
                "only event adapters omit SQL admission",
            )
            continue
        require(row["api"] in APIS, "unknown admission API")
        require(row["cases"], "SQL feature needs executable admission cases")
        tested: set[str] = set()
        positive: set[str] = set()
        refused = False
        for case in row["cases"]:
            fields(
                case,
                {"sql", "dialect", "options", "supported", "reason"},
                "admission case",
            )
            nonempty(case["sql"], "SQL")
            require(
                case["dialect"] in row["dialects"],
                "case dialect outside declared scope",
            )
            require(
                type(case["options"]) is dict and "dialect" not in case["options"],
                "invalid admission options",
            )
            require(
                type(case["supported"]) is bool and isinstance(case["reason"], str),
                "invalid expected admission",
            )
            require(
                case["supported"] == (case["reason"] == ""),
                "refused cases need a named reason",
            )
            result = getattr(smplcache, row["api"])(
                case["sql"], dialect=case["dialect"], **case["options"]
            )
            require(
                result.is_supported == case["supported"]
                and result.reason == case["reason"],
                f"admission drift in {row['id']}: {case['sql']} -> {result.is_supported}/{result.reason}",
            )
            tested.add(case["dialect"])
            if case["supported"]:
                require(result.shape is not None, "admitted SQL has no shape")
                positive.add(case["dialect"])
            else:
                refused = True
            cases += 1
        require(
            tested == set(row["dialects"]) and refused,
            "each SQL feature needs dialect coverage and a refusal neighbor",
        )
        if row["extract"] == "rejected":
            require(not positive, "rejected row admits a query")
        else:
            require(
                positive == set(row["dialects"]),
                "each declared dialect needs a positive example",
            )
    require(references == set(manifest["evidence"]), "unused evidence entry")
    return {
        "features": len(names),
        "evidence": len(references),
        "admission_cases": cases,
    }


def render_table(manifest: dict[str, Any]) -> str:
    def cell(value: str) -> str:
        return value.replace("|", "&#124;").replace("\n", " ")

    lines = [
        START,
        "| Feature / API | Dialects and admitted profile | Extract | PRESERVE | REPAIR | INVALIDATE | Limits and evidence |",
        "| --- | --- | --- | --- | --- | --- | --- |",
    ]
    for row in manifest["features"]:
        evidence = []
        for ref in row["evidence"]:
            spec = manifest["evidence"][ref]
            path, name = spec["nodeid"].split("::")
            label = (
                f"{spec['examples']:,} × {spec['variants']} configured"
                if spec["kind"] == "property"
                else spec["kind"]
            )
            evidence.append(f"[`{name}`](../{path}) ({label})")
        reasons = ", ".join(f"`{reason['code']}`" for reason in row["reasons"])
        cols = [
            f"{row['feature']}<br>`{row['api'] or 'decoded events'}`",
            f"{', '.join(row['dialects'])}: {row['profile']}",
            row["extract"],
            *(
                "yes" if row[key] else "no"
                for key in ("preserve", "repair", "invalidate")
            ),
            f"{row['limits']} [Contract]({row['contract'].removeprefix('docs/')}).<br>{reasons}.<br>"
            + "; ".join(evidence),
        ]
        lines.append("| " + " | ".join(cell(c) for c in cols) + " |")
    lines.append(END)
    return "\n".join(lines)


def sync_markdown(
    manifest: dict[str, Any], root: Path = ROOT, *, write: bool = False
) -> None:
    path = root / "docs/sql_coverage.md"
    text = path.read_text(encoding="utf-8")
    require(
        text.count(START) == 1 and text.count(END) == 1,
        "coverage table markers missing/duplicated",
    )
    start, end = text.index(START), text.index(END) + len(END)
    require(start < end - len(END), "coverage table markers reversed")
    expected = render_table(manifest)
    if write:
        path.write_text(
            text[:start] + expected + text[end:], encoding="utf-8", newline="\n"
        )
    else:
        require(
            text[start:end] == expected,
            "coverage Markdown drift; run --write after reviewing the manifest",
        )


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument(
        "--write",
        action="store_true",
        help="regenerate only the marked Markdown table after validation",
    )
    args = parser.parse_args(argv)
    try:
        manifest = load_manifest()
        summary = check_manifest(manifest)
        sync_markdown(manifest, write=args.write)
    except (
        CoverageError,
        ValueError,
        TypeError,
        KeyError,
        OSError,
        ImportError,
    ) as exc:
        print(f"SQL coverage check failed: {exc}", file=sys.stderr)
        return 1
    print(
        f"SQL coverage checked: {summary['features']} features, {summary['evidence']} evidence references, {summary['admission_cases']} admission cases."
    )
    print(
        "Property budgets were inspected; property campaigns and native services were not executed by this command."
    )
    return 0


if __name__ == "__main__":
    sys.path.insert(0, str(ROOT))
    raise SystemExit(main())
