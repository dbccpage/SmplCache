# License: Proprietary — All Rights Reserved (Source-Available for Non-Commercial Evaluation Only).
# Copyright: Copyright 2026 Jeremy Carroll
"""Adversarial challenger test suite for Milestone M3 (Features F11, F12).

Verifies claim hygiene across documentation and compiled frontend artifacts,
licensed evaluation installation instructions, absence of unbacked complexity claims,
CSS design token presence, 44px minimum touch targets, accessible focus outlines,
and clean-room frontend build reproducibility.
"""

from __future__ import annotations

import json
from pathlib import Path
import re
import subprocess
import sys
from typing import List, Tuple

import pytest

ROOT_DIR = Path(__file__).resolve().parents[1]

FORBIDDEN_HYPE_PATTERNS: List[str] = [
    r"\bproves\b",
    r"\bguarantees\b",
    r"\bmathematically\s+verifies\b",
    r"\bfundamentally\b",
    r"\btrue\s+intelligence\b",
    r"\bimpossible\b",
    r"\buniversal\b",
    r"\bflawless\b",
    r"\bperfectly\b",
    r"\bclearly\b",
    r"\bobviously\b",
    r"\bsimply\b",
    r"\bmerely\b",
    r"\bweaponized\b",
]


def scan_for_forbidden_patterns(
    content: str, path_label: str
) -> List[Tuple[str, str, int, str]]:
    """Scan content for forbidden hype patterns; return matches with line context."""
    matches: List[Tuple[str, str, int, str]] = []
    lines = content.splitlines()
    for pat in FORBIDDEN_HYPE_PATTERNS:
        regex = re.compile(pat, flags=re.IGNORECASE)
        for idx, line in enumerate(lines, start=1):
            for match in regex.finditer(line):
                matches.append((path_label, match.group(0), idx, line.strip()))
    return matches


class TestClaimHygieneExhaustiveFuzzing:
    """Stress test claim hygiene across all target documents and frontend artifacts."""

    def test_negative_control_scanner_catches_synthetic_violation(self) -> None:
        """Verify the test scanner detects synthetic violations (anti-false-green)."""
        synthetic_bad = "This library provides universal protection and proves safety."
        matches = scan_for_forbidden_patterns(synthetic_bad, "synthetic.txt")
        matched_words = [m[1].lower() for m in matches]
        assert "universal" in matched_words
        assert "proves" in matched_words
        assert len(matches) == 2

    def test_readme_claim_hygiene(self) -> None:
        """Verify README.md contains zero occurrences of the 14 forbidden hype words."""
        readme = ROOT_DIR / "README.md"
        assert readme.is_file(), "README.md must exist at repo root"
        content = readme.read_text(encoding="utf-8")
        matches = scan_for_forbidden_patterns(content, str(readme))
        assert not matches, f"Forbidden hype words found in README.md: {matches}"

    def test_onepane_html_claim_hygiene(self) -> None:
        """Verify demo/web/src/onepane.html contains zero forbidden hype words."""
        onepane_html = ROOT_DIR / "demo" / "web" / "src" / "onepane.html"
        assert onepane_html.is_file(), "onepane.html must exist"
        content = onepane_html.read_text(encoding="utf-8")
        matches = scan_for_forbidden_patterns(content, str(onepane_html))
        assert not matches, f"Forbidden hype words found in onepane.html: {matches}"

    def test_main_ts_claim_hygiene(self) -> None:
        """Verify demo/web/src/main.ts contains zero forbidden hype words."""
        main_ts = ROOT_DIR / "demo" / "web" / "src" / "main.ts"
        assert main_ts.is_file(), "main.ts must exist"
        content = main_ts.read_text(encoding="utf-8")
        matches = scan_for_forbidden_patterns(content, str(main_ts))
        assert not matches, f"Forbidden hype words found in main.ts: {matches}"

    def test_onepane_ts_claim_hygiene(self) -> None:
        """Verify demo/web/src/onepane.ts contains zero forbidden hype words."""
        onepane_ts = ROOT_DIR / "demo" / "web" / "src" / "onepane.ts"
        assert onepane_ts.is_file(), "onepane.ts must exist"
        content = onepane_ts.read_text(encoding="utf-8")
        matches = scan_for_forbidden_patterns(content, str(onepane_ts))
        assert not matches, f"Forbidden hype words found in onepane.ts: {matches}"

    def test_dist_artifacts_claim_hygiene(self) -> None:
        """Verify all compiled bundle files under demo/web/dist contain zero forbidden hype words."""
        dist_dir = ROOT_DIR / "demo" / "web" / "dist"
        assert dist_dir.is_dir(), "demo/web/dist must exist"
        dist_files = [p for p in dist_dir.rglob("*") if p.is_file()]
        assert len(dist_files) >= 4, "demo/web/dist must contain compiled assets"

        all_matches: List[Tuple[str, str, int, str]] = []
        for file_path in dist_files:
            try:
                content = file_path.read_text(encoding="utf-8")
            except UnicodeDecodeError:
                content = file_path.read_text(encoding="latin-1")
            file_matches = scan_for_forbidden_patterns(content, str(file_path))
            all_matches.extend(file_matches)

        assert (
            not all_matches
        ), f"Forbidden hype words found in dist assets: {all_matches}"


class TestReadmeInstallationAndLicenseScoping:
    """Verify README installation commands, license scoping, and removal of unbacked claims."""

    def test_readme_editable_install_from_licensed_checkout(self) -> None:
        """Verify README specifies editable install from a licensed source checkout."""
        readme = (ROOT_DIR / "README.md").read_text(encoding="utf-8")
        assert (
            'python -m pip install -e ".[dev,demo]"' in readme
            or "python -m pip install -e ." in readme
        )
        assert "licensed evaluation checkout" in readme.lower()

    def test_readme_disclaims_public_pypi_availability(self) -> None:
        """Verify README explicitly disclaims open-source PyPI availability."""
        readme = (ROOT_DIR / "README.md").read_text(encoding="utf-8")
        assert "not published as an open-source pypi package" in readme.lower()
        assert "pip install smplcache" in readme
        assert "not supported" in readme.lower()

    def test_readme_proprietary_license_terms(self) -> None:
        """Verify README declares proprietary copyright and restricted licensing terms."""
        readme = (ROOT_DIR / "README.md").read_text(encoding="utf-8")
        assert "Copyright © 2026 Jeremy H. Carroll" in readme
        assert "All Rights Reserved" in readme
        assert "restricted proprietary license" in readme.lower()

    def test_unbacked_o1_complexity_claims_absent(self) -> None:
        """Verify absence of unbacked O(1) claims across README and web source files."""
        targets = [
            ROOT_DIR / "README.md",
            ROOT_DIR / "demo" / "web" / "src" / "onepane.html",
            ROOT_DIR / "demo" / "web" / "src" / "onepane.ts",
            ROOT_DIR / "demo" / "web" / "src" / "main.ts",
        ]
        for target in targets:
            text = target.read_text(encoding="utf-8")
            o1_matches = re.findall(r"\bO\(1\)", text)
            assert (
                not o1_matches
            ), f"Unbacked O(1) claim found in {target}: {o1_matches}"

    def test_honest_hash_index_rephrasing_present(self) -> None:
        """Verify README describes hash tables without claiming unconstrained O(1)."""
        readme = (ROOT_DIR / "README.md").read_text(encoding="utf-8")
        assert "hash-indexed primary-key and secondary foreign-key tables" in readme


class TestCssDesignTokensAndTouchTargets:
    """Verify CSS design tokens, 44px min touch targets, and accessible focus styles."""

    @pytest.fixture
    def styles_css(self) -> str:
        return (ROOT_DIR / "demo" / "web" / "src" / "styles.css").read_text(
            encoding="utf-8"
        )

    @pytest.fixture
    def anomalon_css(self) -> str:
        return (ROOT_DIR / "demo" / "web" / "src" / "anomalon.css").read_text(
            encoding="utf-8"
        )

    def test_design_tokens_defined(self, styles_css: str, anomalon_css: str) -> None:
        """Verify presence of --sc-focus and --sc-space design tokens."""
        assert "--sc-focus:" in styles_css
        assert "--sc-space:" in styles_css
        assert "--sc-focus:" in anomalon_css
        assert "--sc-space:" in anomalon_css

    def test_interactive_elements_have_min_height_44px(self, styles_css: str) -> None:
        """Verify all prescribed interactive classes enforce min-height: 44px."""
        expected_classes = [
            ".btn",
            ".an-btn",
            ".scenario-tab",
            ".step-pill",
            "button.change",
            ".reset",
            ".copy-btn",
        ]
        for cls in expected_classes:
            assert cls in styles_css, f"Missing interactive class {cls} in styles.css"

        pattern = (
            r"\.btn,\s*\.an-btn,\s*\.scenario-tab,\s*\.step-pill,\s*"
            r"button\.change,\s*\.reset,\s*\.copy-btn\s*\{[^}]*min-height:\s*44px;"
        )
        assert re.search(
            pattern, styles_css
        ), "Interactive classes must declare min-height: 44px"

    def test_accessible_focus_visible_outline(self, styles_css: str) -> None:
        """Verify accessible focus-visible outline 3px solid var(--sc-focus)."""
        pattern = (
            r":focus-visible[^{]*\{[^}]*outline:\s*3px\s+solid\s+var\(--sc-focus\);"
        )
        assert re.search(
            pattern, styles_css
        ), "Focus-visible must declare 3px solid var(--sc-focus)"

    def test_diff_box_pre_wrap_and_break(self, styles_css: str) -> None:
        """Verify diff-box declares white-space: pre-wrap and overflow-wrap: anywhere."""
        pattern = r"\.diff-box\s*>\s*div:not\(\.diff-box-title\)\s*\{[^}]*white-space:\s*pre-wrap;"
        assert re.search(
            pattern, styles_css
        ), "Diff-box non-title divs must preserve whitespace with pre-wrap"
        assert "overflow-wrap: anywhere;" in styles_css

    def test_scroll_containment_on_comparison_containers(self, styles_css: str) -> None:
        """Verify horizontal comparison tables enforce inline overscroll containment."""
        pattern = r"\.cmp-box,\s*\.orders-table-wrap\s*\{[^}]*overscroll-behavior-inline:\s*contain;"
        assert re.search(
            pattern, styles_css
        ), "Comparison boxes must contain inline overscroll"

    def test_dist_css_contains_compiled_tokens(self) -> None:
        """Verify compiled dist CSS contains active --sc-focus and 44px rules."""
        dist_assets = list(
            (ROOT_DIR / "demo" / "web" / "dist" / "assets").glob("*.css")
        )
        assert (
            len(dist_assets) >= 2
        ), "Expected at least 2 compiled CSS files in dist/assets"
        for css_file in dist_assets:
            content = css_file.read_text(encoding="utf-8")
            assert "--sc-focus" in content
            assert "44px" in content


class TestCleanRoomFrontendAuditExecution:
    """Verify execution of the clean-room frontend validation script."""

    def test_validate_frontend_script_execution(self) -> None:
        """Execute validate_frontend.py when local TypeScript node_modules exist."""
        script_path = ROOT_DIR / "docs" / "executive_review" / "validate_frontend.py"
        ts_dir = ROOT_DIR / "demo" / "web" / "node_modules" / "typescript"
        if not script_path.is_file() or not ts_dir.is_dir():
            dist_index = ROOT_DIR / "demo" / "web" / "dist" / "index.html"
            dist_lab = ROOT_DIR / "demo" / "web" / "dist" / "lab" / "index.html"
            assert dist_index.is_file()
            assert dist_lab.is_file()
            return

        proc = subprocess.run(
            [sys.executable, str(script_path)],
            cwd=str(ROOT_DIR),
            capture_output=True,
            text=True,
            timeout=120,
        )
        assert (
            proc.returncode == 0
        ), f"validate_frontend.py failed: {proc.stdout}\n{proc.stderr}"

        evidence_path = (
            ROOT_DIR / "docs" / "executive_review" / "evidence" / "frontend-build.json"
        )
        assert evidence_path.is_file(), "frontend-build.json evidence file must exist"
        evidence = json.loads(evidence_path.read_text(encoding="utf-8"))

        assert evidence.get("typecheck_exit") == 0
        assert evidence.get("build_exit") == 0
        assert evidence.get("original_dist_unchanged") is True
        assert (
            evidence.get("generated_matches_checkout_dist_bytes") is True
            or evidence.get("generated_matches_checkout_dist_after_lf_normalization")
            is True
        )
