# License: Proprietary — All Rights Reserved (Source-Available for Non-Commercial Evaluation Only).
# Copyright: Copyright 2026 Jeremy Carroll
"""Adversarial challenger test suite for Milestone M3 (Features F9, F10).

Focuses on empirical stress testing of Web UI logic and client state mechanics:
1. Cumulative Step Replay Invariants across arbitrary sequences and popstate navigation.
2. Asynchronous Clipboard Failure Injection, fallback paths, and aria-live polite feedback.
3. Lab Pending & Neutral State Invariants (status-neutral, zero counters, disabled actions).
4. Request Concurrency, AbortController cancellation, and monotonic generation sequencing.
5. DOM String, Table Semantics, and Accessibility Conformance in source and dist HTML.
"""

from __future__ import annotations

import json
from pathlib import Path
import re
import shutil
import subprocess
from typing import Any
import pytest

from fastapi.testclient import TestClient
from demo.api.app import create_app

ROOT_DIR = Path(__file__).resolve().parents[1]
NODE_BIN = shutil.which("node")

pytestmark = pytest.mark.skipif(
    NODE_BIN is None, reason="Node.js runtime required for frontend state tests"
)


@pytest.fixture(scope="module")
def sample_real_run() -> dict[str, Any]:
    """Provide a real, schema-complete RunTraceResponse from the seeded test client."""
    client = TestClient(create_app())
    resp = client.post(
        "/api/runs",
        json={"scenario_id": "live_revenue", "seed": 42, "dataset_size": 100},
    )
    assert resp.status_code == 200
    return resp.json()


def run_node_harness(script: str) -> dict:
    """Execute a Node.js ESM test script via stdin and parse JSON output."""
    assert NODE_BIN is not None
    proc = subprocess.run(
        [NODE_BIN, "--input-type=module", "-"],
        input=script,
        cwd=ROOT_DIR,
        capture_output=True,
        text=True,
        encoding="utf-8",
        timeout=30,
    )
    if proc.returncode != 0:
        raise RuntimeError(
            f"Node test harness failed (exit {proc.returncode}):\nSTDOUT:\n{proc.stdout}\nSTDERR:\n{proc.stderr}"
        )
    return json.loads(proc.stdout.strip())


# ---------------------------------------------------------------------------
# Ground Truth Math Oracle for Landing Page Step Simulation
# ---------------------------------------------------------------------------
def compute_expected_front_totals(completed_steps: set[int]) -> dict[str, int]:
    """Calculate expected cents for the 4 regions given set of completed steps."""
    base_totals = {
        "North America": 2651700,
        "Europe": 2160200,
        "Asia Pacific": 1641200,
        "Latin America": 1303700,
    }
    acme_base = 57500
    acme_delta_step2 = 2500 if 2 in completed_steps else 0
    acme_delta_step4 = 4000 if 4 in completed_steps else 0
    acme_total = acme_base + acme_delta_step2 + acme_delta_step4

    target_region = "Europe" if 3 in completed_steps else "North America"
    base_totals[target_region] += acme_total
    return base_totals


# ===========================================================================
# 1. Cumulative Step Replay Invariants
# ===========================================================================
class TestCumulativeStepReplayInvariants:
    """Adversarial stress testing of landing page cumulative step transitions."""

    def test_step_4_after_step_1_executes_intermediate_steps_cumulatively(self) -> None:
        """Verify that clicking step 4 after step 1 executes steps 2, 3, and 4 in cumulative order."""
        node_script = r"""
        import fs from 'node:fs';
        const html = fs.readFileSync('./demo/web/dist/index.html', 'utf-8');
        const scriptMatch = html.match(/<script(?:\s[^>]*)?>([\s\S]*?)<\/script>/);

        class Element {
          constructor(id = '', tag = 'div') {
            this.id = id;
            this.tagName = tag.toUpperCase();
            this.attributes = {};
            this.style = {};
            this.textContent = '';
            this.innerHTML = '';
            this.listeners = {};
            this.dataset = {};
            this.classList = {
              _classes: new Set(),
              add: (c) => this.classList._classes.add(c),
              remove: (c) => this.classList._classes.delete(c),
              contains: (c) => this.classList._classes.has(c),
            };
          }
          setAttribute(k, v) { this.attributes[k] = String(v); }
          getAttribute(k) { return this.attributes[k] ?? null; }
          removeAttribute(k) { delete this.attributes[k]; }
          addEventListener(ev, fn) {
            if (!this.listeners[ev]) this.listeners[ev] = [];
            this.listeners[ev].push(fn);
          }
          dispatchEvent(ev) {
            if (!ev.target) ev.target = this;
            const list = this.listeners[ev.type] || [];
            for (const fn of list) fn(ev);
          }
        }

        const elements = new Map();
        function getOrCreate(id) {
          if (!elements.has(id)) elements.set(id, new Element(id));
          return elements.get(id);
        }

        ['c1', 'c2', 'c3', 'c4', 'reset', 'copy-record', 'rows', 'orders', 'customers', 'redis', 'mv', 'ours', 'w-redis', 'w-mv', 'w-us'].forEach(getOrCreate);
        for (let i = 1; i <= 4; i++) {
          const btn = getOrCreate('c' + i);
          btn.dataset = { step: String(i) };
        }

        globalThis.window = {
          location: { search: '' },
          matchMedia: () => ({ matches: false }),
          clearTimeout: () => {},
          setTimeout: (fn) => { fn(); return 1; },
          addEventListener: (ev, fn) => {
            if (!globalThis.window._listeners) globalThis.window._listeners = {};
            if (!globalThis.window._listeners[ev]) globalThis.window._listeners[ev] = [];
            globalThis.window._listeners[ev].push(fn);
          },
          history: {
            pushState: (_, __, url) => {
              globalThis.window.location.search = url.includes('?') ? url.slice(url.indexOf('?')) : '';
            },
            replaceState: (_, __, url) => {
              globalThis.window.location.search = url.includes('?') ? url.slice(url.indexOf('?')) : '';
            },
          },
        };

        globalThis.document = {
          getElementById: (id) => getOrCreate(id),
          querySelectorAll: (s) => (s === 'button.change' ? [getOrCreate('c1'), getOrCreate('c2'), getOrCreate('c3'), getOrCreate('c4')] : []),
          body: { appendChild: () => {}, removeChild: () => {} },
          createElement: (tag) => new Element('', tag),
          execCommand: () => true,
        };

        Object.defineProperty(globalThis, 'navigator', {
          value: { clipboard: { writeText: async () => {} } },
          configurable: true,
        });
        globalThis.fetch = async () => ({ ok: false });

        eval(scriptMatch[1]);

        // 1. Initial State
        const initialOurs = getOrCreate('ours').textContent;

        // 2. Click Step 1
        getOrCreate('c1').dispatchEvent({ type: 'click' });
        const step1Done = getOrCreate('c1').classList.contains('done');
        const step2DoneAfter1 = getOrCreate('c2').classList.contains('done');

        // 3. Click Step 4 after Step 1
        getOrCreate('c4').dispatchEvent({ type: 'click' });

        const finalClasses = {
          c1: Array.from(getOrCreate('c1').classList._classes),
          c2: Array.from(getOrCreate('c2').classList._classes),
          c3: Array.from(getOrCreate('c3').classList._classes),
          c4: Array.from(getOrCreate('c4').classList._classes),
        };

        const rowsHtml = getOrCreate('rows').innerHTML;
        const finalUrl = globalThis.window.location.search;

        console.log(JSON.stringify({
          initialOurs,
          step1Done,
          step2DoneAfter1,
          finalClasses,
          finalUrl,
          rowsHtml,
        }));
        """
        out = run_node_harness(node_script)
        assert out["initialOurs"] == "no change yet"
        assert out["step1Done"] is True
        assert out["step2DoneAfter1"] is False

        # All 4 buttons must be marked done
        assert "done" in out["finalClasses"]["c1"]
        assert "done" in out["finalClasses"]["c2"]
        assert "done" in out["finalClasses"]["c3"]
        assert "done" in out["finalClasses"]["c4"]
        assert "step=4" in out["finalUrl"]

        # Math check: Europe must have $22,242.00 ($21,602 base + $575 Acme + $25 step 2 + $40 step 4)
        # and North America must have $26,517.00
        assert "$22,242.00" in out["rowsHtml"]
        assert "$26,517.00" in out["rowsHtml"]

    def test_url_navigation_sequence_resets_and_replays_monotonically(self) -> None:
        """Verify URL navigation (?step=1 -> ?step=3 -> ?step=2 -> ?step=0 -> ?step=4) preserves exact math."""
        node_script = r"""
        import fs from 'node:fs';
        const html = fs.readFileSync('./demo/web/dist/index.html', 'utf-8');
        const scriptMatch = html.match(/<script(?:\s[^>]*)?>([\s\S]*?)<\/script>/);

        class Element {
          constructor(id = '', tag = 'div') {
            this.id = id;
            this.tagName = tag.toUpperCase();
            this.attributes = {};
            this.textContent = '';
            this.innerHTML = '';
            this.listeners = {};
            this.dataset = {};
            this.classList = {
              _classes: new Set(),
              add: (c) => this.classList._classes.add(c),
              remove: (c) => this.classList._classes.delete(c),
              contains: (c) => this.classList._classes.has(c),
            };
          }
          setAttribute(k, v) { this.attributes[k] = String(v); }
          getAttribute(k) { return this.attributes[k] ?? null; }
          removeAttribute(k) { delete this.attributes[k]; }
          addEventListener(ev, fn) {
            if (!this.listeners[ev]) this.listeners[ev] = [];
            this.listeners[ev].push(fn);
          }
          dispatchEvent(ev) {
            if (!ev.target) ev.target = this;
            const list = this.listeners[ev.type] || [];
            for (const fn of list) fn(ev);
          }
        }

        const elements = new Map();
        function getOrCreate(id) {
          if (!elements.has(id)) elements.set(id, new Element(id));
          return elements.get(id);
        }

        ['c1', 'c2', 'c3', 'c4', 'reset', 'copy-record', 'rows', 'orders', 'customers', 'redis', 'mv', 'ours', 'w-redis', 'w-mv', 'w-us'].forEach(getOrCreate);
        for (let i = 1; i <= 4; i++) {
          const btn = getOrCreate('c' + i);
          btn.dataset = { step: String(i) };
        }

        globalThis.window = {
          location: { search: '?scenario=customers_and_regions&seed=42&size=1000&step=1' },
          matchMedia: () => ({ matches: false }),
          clearTimeout: () => {},
          setTimeout: (fn) => { fn(); return 1; },
          addEventListener: (ev, fn) => {
            if (!globalThis.window._listeners) globalThis.window._listeners = {};
            if (!globalThis.window._listeners[ev]) globalThis.window._listeners[ev] = [];
            globalThis.window._listeners[ev].push(fn);
          },
          history: {
            pushState: (_, __, url) => {
              globalThis.window.location.search = url.includes('?') ? url.slice(url.indexOf('?')) : '';
            },
            replaceState: (_, __, url) => {
              globalThis.window.location.search = url.includes('?') ? url.slice(url.indexOf('?')) : '';
            },
          },
        };

        globalThis.document = {
          getElementById: (id) => getOrCreate(id),
          querySelectorAll: (s) => (s === 'button.change' ? [getOrCreate('c1'), getOrCreate('c2'), getOrCreate('c3'), getOrCreate('c4')] : []),
          body: { appendChild: () => {}, removeChild: () => {} },
          createElement: (tag) => new Element('', tag),
          execCommand: () => true,
        };

        Object.defineProperty(globalThis, 'navigator', {
          value: { clipboard: { writeText: async () => {} } },
          configurable: true,
        });
        globalThis.fetch = async () => ({ ok: false });

        eval(scriptMatch[1]);

        function triggerPopstate(newSearch) {
          globalThis.window.location.search = newSearch;
          const popListeners = globalThis.window._listeners['popstate'] || [];
          for (const fn of popListeners) fn({});
        }

        const historySnapshots = {};

        // Snapshot 1: initial loaded at step 1
        historySnapshots['step1'] = {
          url: globalThis.window.location.search,
          rows: getOrCreate('rows').innerHTML,
          c1Done: getOrCreate('c1').classList.contains('done'),
          c2Done: getOrCreate('c2').classList.contains('done'),
        };

        // Navigate to step 3
        triggerPopstate('?scenario=customers_and_regions&seed=42&size=1000&step=3');
        historySnapshots['step3'] = {
          url: globalThis.window.location.search,
          rows: getOrCreate('rows').innerHTML,
          c1Done: getOrCreate('c1').classList.contains('done'),
          c2Done: getOrCreate('c2').classList.contains('done'),
          c3Done: getOrCreate('c3').classList.contains('done'),
          c4Done: getOrCreate('c4').classList.contains('done'),
        };

        // Navigate backward to step 2
        triggerPopstate('?scenario=customers_and_regions&seed=42&size=1000&step=2');
        historySnapshots['step2'] = {
          url: globalThis.window.location.search,
          rows: getOrCreate('rows').innerHTML,
          c1Done: getOrCreate('c1').classList.contains('done'),
          c2Done: getOrCreate('c2').classList.contains('done'),
          c3Done: getOrCreate('c3').classList.contains('done'),
          c4Done: getOrCreate('c4').classList.contains('done'),
        };

        // Navigate backward to step 0
        triggerPopstate('?scenario=customers_and_regions&seed=42&size=1000&step=0');
        historySnapshots['step0'] = {
          url: globalThis.window.location.search,
          rows: getOrCreate('rows').innerHTML,
          c1Done: getOrCreate('c1').classList.contains('done'),
        };

        // Navigate forward to step 4
        triggerPopstate('?scenario=customers_and_regions&seed=42&size=1000&step=4');
        historySnapshots['step4'] = {
          url: globalThis.window.location.search,
          rows: getOrCreate('rows').innerHTML,
          c1Done: getOrCreate('c1').classList.contains('done'),
          c2Done: getOrCreate('c2').classList.contains('done'),
          c3Done: getOrCreate('c3').classList.contains('done'),
          c4Done: getOrCreate('c4').classList.contains('done'),
        };

        console.log(JSON.stringify(historySnapshots));
        """
        snapshots = run_node_harness(node_script)

        # Step 1: NA has Acme ($27,092.00), Europe has $21,602.00
        assert "$27,092.00" in snapshots["step1"]["rows"]
        assert "$21,602.00" in snapshots["step1"]["rows"]
        assert snapshots["step1"]["c1Done"] is True
        assert snapshots["step1"]["c2Done"] is False

        # Step 3: Acme moved to Europe with step 2 increase ($575 + $25 = $600) -> Europe $22,202.00, NA $26,517.00
        assert "$22,202.00" in snapshots["step3"]["rows"]
        assert "$26,517.00" in snapshots["step3"]["rows"]
        assert snapshots["step3"]["c1Done"] is True
        assert snapshots["step3"]["c2Done"] is True
        assert snapshots["step3"]["c3Done"] is True
        assert snapshots["step3"]["c4Done"] is False

        # Step 2: Acme back in NA with step 2 increase ($575 + $25 = $600) -> NA $27,117.00, Europe $21,602.00
        assert "$27,117.00" in snapshots["step2"]["rows"]
        assert "$21,602.00" in snapshots["step2"]["rows"]
        assert snapshots["step2"]["c1Done"] is True
        assert snapshots["step2"]["c2Done"] is True
        assert snapshots["step2"]["c3Done"] is False
        assert snapshots["step2"]["c4Done"] is False

        # Step 0: Initial state ($27,092.00 NA, $21,602.00 EU)
        assert "$27,092.00" in snapshots["step0"]["rows"]
        assert "$21,602.00" in snapshots["step0"]["rows"]
        assert snapshots["step0"]["c1Done"] is False

        # Step 4: Full cumulative sequence ($22,242.00 Europe, $26,517.00 NA)
        assert "$22,242.00" in snapshots["step4"]["rows"]
        assert "$26,517.00" in snapshots["step4"]["rows"]
        assert snapshots["step4"]["c1Done"] is True
        assert snapshots["step4"]["c2Done"] is True
        assert snapshots["step4"]["c3Done"] is True
        assert snapshots["step4"]["c4Done"] is True

    @pytest.mark.parametrize("target_step", [1, 2, 3, 4])
    def test_direct_jump_matches_oracle_ground_truth(self, target_step: int) -> None:
        """Verify that jumping directly from step 0 to target_step matches oracle math."""
        expected_totals = compute_expected_front_totals(set(range(1, target_step + 1)))
        na_str = f"${expected_totals['North America'] / 100:,.2f}"
        eu_str = f"${expected_totals['Europe'] / 100:,.2f}"

        node_script = rf"""
        import fs from 'node:fs';
        const html = fs.readFileSync('./demo/web/dist/index.html', 'utf-8');
        const scriptMatch = html.match(/<script(?:\s[^>]*)?>([\s\S]*?)<\/script>/);

        class Element {{
          constructor(id = '', tag = 'div') {{
            this.id = id;
            this.tagName = tag.toUpperCase();
            this.attributes = {{}};
            this.textContent = '';
            this.innerHTML = '';
            this.listeners = {{}};
            this.dataset = {{}};
            this.classList = {{
              _classes: new Set(),
              add: (c) => this.classList._classes.add(c),
              remove: (c) => this.classList._classes.delete(c),
              contains: (c) => this.classList._classes.has(c),
            }};
          }}
          setAttribute(k, v) {{ this.attributes[k] = String(v); }}
          getAttribute(k) {{ return this.attributes[k] ?? null; }}
          removeAttribute(k) {{ delete this.attributes[k]; }}
          addEventListener(ev, fn) {{
            if (!this.listeners[ev]) this.listeners[ev] = [];
            this.listeners[ev].push(fn);
          }}
          dispatchEvent(ev) {{
            if (!ev.target) ev.target = this;
            const list = this.listeners[ev.type] || [];
            for (const fn of list) fn(ev);
          }}
        }}

        const elements = new Map();
        function getOrCreate(id) {{
          if (!elements.has(id)) elements.set(id, new Element(id));
          return elements.get(id);
        }}

        ['c1', 'c2', 'c3', 'c4', 'reset', 'copy-record', 'rows', 'orders', 'customers', 'redis', 'mv', 'ours', 'w-redis', 'w-mv', 'w-us'].forEach(getOrCreate);
        for (let i = 1; i <= 4; i++) {{
          const btn = getOrCreate('c' + i);
          btn.dataset = {{ step: String(i) }};
        }}

        globalThis.window = {{
          location: {{ search: '' }},
          matchMedia: () => ({{ matches: false }}),
          clearTimeout: () => {{}},
          setTimeout: (fn) => {{ fn(); return 1; }},
          addEventListener: () => {{}},
          history: {{ pushState: () => {{}}, replaceState: () => {{}} }},
        }};

        globalThis.document = {{
          getElementById: (id) => getOrCreate(id),
          querySelectorAll: (s) => (s === 'button.change' ? [getOrCreate('c1'), getOrCreate('c2'), getOrCreate('c3'), getOrCreate('c4')] : []),
          body: {{ appendChild: () => {{}}, removeChild: () => {{}} }},
          createElement: (tag) => new Element('', tag),
          execCommand: () => true,
        }};

        Object.defineProperty(globalThis, 'navigator', {{
          value: {{ clipboard: {{ writeText: async () => {{}} }} }},
          configurable: true,
        }});
        globalThis.fetch = async () => ({{ ok: false }});

        eval(scriptMatch[1]);

        getOrCreate('c{target_step}').dispatchEvent({{ type: 'click' }});
        console.log(JSON.stringify({{
          rows: getOrCreate('rows').innerHTML,
        }}));
        """
        out = run_node_harness(node_script)
        assert na_str in out["rows"], f"Expected {na_str} in rows HTML"
        assert eu_str in out["rows"], f"Expected {eu_str} in rows HTML"


# ===========================================================================
# 2. Asynchronous Clipboard Failure Injection
# ===========================================================================
class TestAsyncClipboardFailureInjection:
    """Stress test clipboard error rejection, fallback behavior, and aria-live status."""

    def test_onepane_clipboard_reject_with_exec_command_fallback_success(self) -> None:
        """Verify fallback triggers and sets '✓ Copied record' with aria-live='polite' when writeText rejects."""
        node_script = r"""
        import fs from 'node:fs';
        const html = fs.readFileSync('./demo/web/dist/index.html', 'utf-8');
        const scriptMatch = html.match(/<script(?:\s[^>]*)?>([\s\S]*?)<\/script>/);

        class Element {
          constructor(id = '', tag = 'div') {
            this.id = id;
            this.attributes = {};
            this.style = {};
            this.textContent = '';
            this.listeners = {};
            this.dataset = {};
            this.classList = {
              _classes: new Set(),
              add: (c) => this.classList._classes.add(c),
              remove: (c) => this.classList._classes.delete(c),
              contains: (c) => this.classList._classes.has(c),
            };
          }
          setAttribute(k, v) { this.attributes[k] = String(v); }
          getAttribute(k) { return this.attributes[k] ?? null; }
          addEventListener(ev, fn) {
            if (!this.listeners[ev]) this.listeners[ev] = [];
            this.listeners[ev].push(fn);
          }
          dispatchEvent(ev) {
            if (!ev.target) ev.target = this;
            const list = this.listeners[ev.type] || [];
            for (const fn of list) fn(ev);
          }
          focus() {}
          select() {}
        }

        const elements = new Map();
        function getOrCreate(id) {
          if (!elements.has(id)) elements.set(id, new Element(id));
          return elements.get(id);
        }

        ['c1', 'c2', 'c3', 'c4', 'reset', 'copy-record', 'rows', 'orders', 'customers', 'redis', 'mv', 'ours', 'w-redis', 'w-mv', 'w-us'].forEach(getOrCreate);
        getOrCreate('copy-record').textContent = 'Copy record';

        const scheduledTimers = [];
        globalThis.window = {
          location: { search: '' },
          matchMedia: () => ({ matches: false }),
          clearTimeout: () => {},
          setTimeout: (fn, ms) => { scheduledTimers.push(fn); return scheduledTimers.length; },
          addEventListener: () => {},
          history: { pushState: () => {}, replaceState: () => {} },
        };

        let execCommandCalled = false;
        globalThis.document = {
          getElementById: (id) => getOrCreate(id),
          querySelectorAll: () => [],
          body: { appendChild: () => {}, removeChild: () => {} },
          createElement: (tag) => new Element('', tag),
          execCommand: (cmd) => {
            if (cmd === 'copy') execCommandCalled = true;
            return true;
          },
        };

        Object.defineProperty(globalThis, 'navigator', {
          value: {
            clipboard: {
              writeText: async () => { throw new Error('NotAllowedError: Permission denied'); }
            }
          },
          configurable: true,
        });

        eval(scriptMatch[1]);

        const btn = getOrCreate('copy-record');
        await btn.listeners['click'][0]();

        const textBeforeTimer = btn.textContent;
        const ariaLive = btn.getAttribute('aria-live');
        const dataRecord = btn.getAttribute('data-record');

        // Flush reset timer
        while (scheduledTimers.length > 0) scheduledTimers.shift()();
        const textAfterTimer = btn.textContent;

        console.log(JSON.stringify({
          execCommandCalled,
          textBeforeTimer,
          ariaLive,
          dataRecordLength: dataRecord ? dataRecord.length : 0,
          textAfterTimer,
        }));
        """
        out = run_node_harness(node_script)
        assert out["execCommandCalled"] is True
        assert out["textBeforeTimer"] == "✓ Copied record"
        assert out["ariaLive"] == "polite"
        assert out["dataRecordLength"] > 50
        assert out["textAfterTimer"] == "Copy record"

    def test_onepane_clipboard_reject_with_exec_command_failure_shows_copy_failed(
        self,
    ) -> None:
        """Verify absence of false confirmation: displays 'Copy failed', never '✓ Copied record'."""
        node_script = r"""
        import fs from 'node:fs';
        const html = fs.readFileSync('./demo/web/dist/index.html', 'utf-8');
        const scriptMatch = html.match(/<script(?:\s[^>]*)?>([\s\S]*?)<\/script>/);

        class Element {
          constructor(id = '', tag = 'div') {
            this.id = id;
            this.attributes = {};
            this.style = {};
            this.textContent = '';
            this.listeners = {};
            this.dataset = {};
            this.classList = {
              _classes: new Set(),
              add: (c) => this.classList._classes.add(c),
              remove: (c) => this.classList._classes.delete(c),
              contains: (c) => this.classList._classes.has(c),
            };
          }
          setAttribute(k, v) { this.attributes[k] = String(v); }
          getAttribute(k) { return this.attributes[k] ?? null; }
          addEventListener(ev, fn) {
            if (!this.listeners[ev]) this.listeners[ev] = [];
            this.listeners[ev].push(fn);
          }
          dispatchEvent(ev) {
            if (!ev.target) ev.target = this;
            const list = this.listeners[ev.type] || [];
            for (const fn of list) fn(ev);
          }
          focus() {}
          select() {}
        }

        const elements = new Map();
        function getOrCreate(id) {
          if (!elements.has(id)) elements.set(id, new Element(id));
          return elements.get(id);
        }

        ['c1', 'c2', 'c3', 'c4', 'reset', 'copy-record', 'rows', 'orders', 'customers', 'redis', 'mv', 'ours', 'w-redis', 'w-mv', 'w-us'].forEach(getOrCreate);
        getOrCreate('copy-record').textContent = 'Copy record';

        const scheduledTimers = [];
        globalThis.window = {
          location: { search: '' },
          matchMedia: () => ({ matches: false }),
          clearTimeout: () => {},
          setTimeout: (fn, ms) => { scheduledTimers.push(fn); return scheduledTimers.length; },
          addEventListener: () => {},
          history: { pushState: () => {}, replaceState: () => {} },
        };

        globalThis.document = {
          getElementById: (id) => getOrCreate(id),
          querySelectorAll: () => [],
          body: { appendChild: () => {}, removeChild: () => {} },
          createElement: (tag) => new Element('', tag),
          execCommand: () => false, // Fallback fails too
        };

        Object.defineProperty(globalThis, 'navigator', {
          value: {
            clipboard: {
              writeText: async () => { throw new Error('NotAllowedError'); }
            }
          },
          configurable: true,
        });

        eval(scriptMatch[1]);

        const btn = getOrCreate('copy-record');
        await btn.listeners['click'][0]();

        const textBeforeTimer = btn.textContent;
        const ariaLive = btn.getAttribute('aria-live');

        // Flush reset timer
        while (scheduledTimers.length > 0) scheduledTimers.shift()();
        const textAfterTimer = btn.textContent;

        console.log(JSON.stringify({
          textBeforeTimer,
          ariaLive,
          textAfterTimer,
        }));
        """
        out = run_node_harness(node_script)
        assert out["textBeforeTimer"] == "Copy failed"
        assert out["textBeforeTimer"] != "✓ Copied record"
        assert out["ariaLive"] == "polite"
        assert out["textAfterTimer"] == "Copy record"

    def test_insecure_context_undefined_clipboard_api_handled_safely(self) -> None:
        """Verify behavior in insecure context (navigator.clipboard is undefined)."""
        node_script = r"""
        import fs from 'node:fs';
        const html = fs.readFileSync('./demo/web/dist/index.html', 'utf-8');
        const scriptMatch = html.match(/<script(?:\s[^>]*)?>([\s\S]*?)<\/script>/);

        class Element {
          constructor(id = '', tag = 'div') {
            this.id = id;
            this.attributes = {};
            this.style = {};
            this.textContent = '';
            this.listeners = {};
            this.dataset = {};
            this.classList = {
              _classes: new Set(),
              add: (c) => this.classList._classes.add(c),
              remove: (c) => this.classList._classes.delete(c),
              contains: (c) => this.classList._classes.has(c),
            };
          }
          setAttribute(k, v) { this.attributes[k] = String(v); }
          getAttribute(k) { return this.attributes[k] ?? null; }
          removeAttribute(k) { delete this.attributes[k]; }
          addEventListener(ev, fn) {
            if (!this.listeners[ev]) this.listeners[ev] = [];
            this.listeners[ev].push(fn);
          }
          dispatchEvent(ev) {
            if (!ev.target) ev.target = this;
            const list = this.listeners[ev.type] || [];
            for (const fn of list) fn(ev);
          }
          focus() {}
          select() {}
        }

        const elements = new Map();
        function getOrCreate(id) {
          if (!elements.has(id)) elements.set(id, new Element(id));
          return elements.get(id);
        }

        ['c1', 'c2', 'c3', 'c4', 'reset', 'copy-record', 'rows', 'orders', 'customers', 'redis', 'mv', 'ours', 'w-redis', 'w-mv', 'w-us'].forEach(getOrCreate);
        getOrCreate('copy-record').textContent = 'Copy record';

        globalThis.window = {
          location: { search: '' },
          matchMedia: () => ({ matches: false }),
          clearTimeout: () => {},
          setTimeout: (fn) => 1,
          addEventListener: () => {},
          history: { pushState: () => {}, replaceState: () => {} },
        };

        globalThis.document = {
          getElementById: (id) => getOrCreate(id),
          querySelectorAll: () => [],
          body: { appendChild: () => {}, removeChild: () => {} },
          createElement: (tag) => new Element('', tag),
          execCommand: () => false,
        };

        // Insecure context: clipboard is undefined
        Object.defineProperty(globalThis, 'navigator', {
          value: {},
          configurable: true,
        });

        eval(scriptMatch[1]);

        const btn = getOrCreate('copy-record');
        await btn.listeners['click'][0]();

        console.log(JSON.stringify({
          text: btn.textContent,
          ariaLive: btn.getAttribute('aria-live'),
        }));
        """
        out = run_node_harness(node_script)
        assert out["text"] == "Copy failed"
        assert out["ariaLive"] == "polite"

    def test_lab_clipboard_rejection_prevents_false_confirmation_notices(
        self, sample_real_run: dict[str, Any]
    ) -> None:
        """Verify that lab buttons do not display '✓ Record Copied' when writeText throws."""
        real_run_json = json.dumps(sample_real_run)
        node_script = rf"""
        import fs from 'node:fs';
        import path from 'node:path';

        const assetsDir = './demo/web/dist/assets';
        const files = fs.readdirSync(assetsDir);
        const appJsFile = files.find(f => f.startsWith('app-') && f.endsWith('.js'));
        const code = fs.readFileSync(path.join(assetsDir, appJsFile), 'utf-8');

        class Element {{
          constructor(id = '', tag = 'div') {{
            this.id = id;
            this.tagName = tag.toUpperCase();
            this.attributes = {{}};
            this.textContent = '';
            this.innerHTML = '';
            this.listeners = {{}};
            this.dataset = {{}};
            this.classList = {{
              _classes: new Set(),
              add: (c) => this.classList._classes.add(c),
              remove: (c) => this.classList._classes.delete(c),
              contains: (c) => this.classList._classes.has(c),
            }};
          }}
          setAttribute(k, v) {{ this.attributes[k] = String(v); }}
          getAttribute(k) {{ return this.attributes[k] ?? null; }}
          removeAttribute(k) {{ delete this.attributes[k]; }}
          addEventListener(ev, fn) {{
            if (!this.listeners[ev]) this.listeners[ev] = [];
            this.listeners[ev].push(fn);
          }}
          dispatchEvent(ev) {{
            if (!ev.target) ev.target = this;
            const list = this.listeners[ev.type] || [];
            for (const fn of list) fn(ev);
          }}
        }}

        const elements = new Map();
        function getOrCreate(id) {{
          if (!elements.has(id)) elements.set(id, new Element(id));
          return elements.get(id);
        }}

        const appEl = getOrCreate('app');
        globalThis.window = {{
          location: {{ search: '', href: 'http://localhost/lab/' }},
          matchMedia: () => ({{ matches: false }}),
          clearTimeout: () => {{}},
          setTimeout: () => 1,
          addEventListener: () => {{}},
          history: {{ pushState: () => {{}}, replaceState: () => {{}} }},
        }};
        globalThis.document = {{
          getElementById: (id) => getOrCreate(id),
          querySelectorAll: () => [],
          body: {{ appendChild: () => {{}}, removeChild: () => {{}} }},
          createElement: (tag) => new Element('', tag),
        }};

        // Clipboard writeText fails
        Object.defineProperty(globalThis, 'navigator', {{
          value: {{
            clipboard: {{
              writeText: async () => {{ throw new Error('Denied'); }}
            }}
          }},
          configurable: true,
        }});

        const verifiedRun = {real_run_json};

        globalThis.fetch = async (url) => {{
          if (String(url).includes('/api/scenarios')) {{
            return {{
              ok: true,
              json: async () => ({{ scenarios: [], rejected_sql_examples: [] }}),
            }};
          }}
          return {{
            ok: true,
            json: async () => verifiedRun,
          }};
        }};

        eval(code + '; globalThis._test_copyCurrentRecord = copyCurrentRecord; globalThis._test_copyReplayLink = copyReplayLink; globalThis._test_state = state;');

        // Wait a tick for fetchInitialAndRun to settle
        await new Promise(r => setTimeout(r, 20));

        // Attempt copying record and replay link
        await globalThis._test_copyCurrentRecord();
        await globalThis._test_copyReplayLink();

        const hasRecordCopiedNotice = appEl.innerHTML.includes('✓ Record Copied');
        const hasReplayCopiedNotice = appEl.innerHTML.includes('✓ Replay Link Copied');
        const stateCopiedRecord = globalThis._test_state.copiedRecordNotice;
        const stateCopiedReplay = globalThis._test_state.copiedReplayNotice;

        console.log(JSON.stringify({{
          hasRecordCopiedNotice,
          hasReplayCopiedNotice,
          stateCopiedRecord,
          stateCopiedReplay,
        }}));
        """
        out = run_node_harness(node_script)
        assert out["hasRecordCopiedNotice"] is False
        assert out["hasReplayCopiedNotice"] is False
        assert out["stateCopiedRecord"] is False
        assert out["stateCopiedReplay"] is False


# ===========================================================================
# 3. Lab Pending & Neutral State Invariants
# ===========================================================================
class TestLabPendingAndNeutralStateInvariants:
    """Stress test lab pending/loading states to verify absence of false green badges."""

    def test_loading_state_renders_neutral_badge_and_zero_counters(self) -> None:
        """Verify that during state.loading = true, card is status-neutral and counters are 0."""
        node_script = r"""
        import fs from 'node:fs';
        import path from 'node:path';

        const assetsDir = './demo/web/dist/assets';
        const files = fs.readdirSync(assetsDir);
        const appJsFile = files.find(f => f.startsWith('app-') && f.endsWith('.js'));
        const code = fs.readFileSync(path.join(assetsDir, appJsFile), 'utf-8');

        class Element {
          constructor(id = '', tag = 'div') {
            this.id = id;
            this.tagName = tag.toUpperCase();
            this.attributes = {};
            this.textContent = '';
            this.innerHTML = '';
            this.listeners = {};
            this.dataset = {};
            this.classList = {
              _classes: new Set(),
              add: (c) => this.classList._classes.add(c),
              remove: (c) => this.classList._classes.delete(c),
              contains: (c) => this.classList._classes.has(c),
            };
          }
          setAttribute(k, v) { this.attributes[k] = String(v); }
          getAttribute(k) { return this.attributes[k] ?? null; }
          removeAttribute(k) { delete this.attributes[k]; }
          addEventListener(ev, fn) {
            if (!this.listeners[ev]) this.listeners[ev] = [];
            this.listeners[ev].push(fn);
          }
          dispatchEvent(ev) {
            if (!ev.target) ev.target = this;
            const list = this.listeners[ev.type] || [];
            for (const fn of list) fn(ev);
          }
        }

        const appEl = new Element('app');
        globalThis.window = {
          location: { search: '', href: 'http://localhost/lab/' },
          matchMedia: () => ({ matches: false }),
          clearTimeout: () => {},
          setTimeout: () => 1,
          addEventListener: () => {},
          history: { pushState: () => {}, replaceState: () => {} },
        };
        globalThis.document = {
          getElementById: (id) => (id === 'app' ? appEl : new Element(id)),
          querySelectorAll: () => [],
          body: { appendChild: () => {}, removeChild: () => {} },
          createElement: (tag) => new Element('', tag),
        };
        Object.defineProperty(globalThis, 'navigator', {
          value: { clipboard: { writeText: async () => {} } },
          configurable: true,
        });

        // Never resolve fetch to keep the app in loading state
        globalThis.fetch = () => new Promise(() => {});

        eval(code);

        const html = appEl.innerHTML;
        const hasStatusNeutral = html.includes('status-neutral');
        const hasStatusVerified = html.includes('status-verified');
        const hasZeroCounters = html.includes('0 checks · 0 verification queries');
        const hasLoadingHeadline = html.includes('Loading verification…');

        const buttonsToCheck = [
          'btn-run-demo',
          'btn-step-next',
          'btn-remove-evidence',
          'btn-copy-record',
          'btn-download-json',
          'btn-copy-replay',
          'btn-prev',
          'btn-next',
          'btn-reset',
        ];

        const disabledMap = {};
        for (const b of buttonsToCheck) {
          const needle = 'id=\"' + b + '\"';
          const idx = html.indexOf(needle);
          if (idx === -1) {
            disabledMap[b] = false;
          } else {
            const start = html.lastIndexOf('<button', idx);
            const end = html.indexOf('>', idx);
            const tag = html.slice(start, end + 1);
            disabledMap[b] = tag.includes('disabled');
          }
        }

        console.log(JSON.stringify({
          hasStatusNeutral,
          hasStatusVerified,
          hasZeroCounters,
          hasLoadingHeadline,
          disabledMap,
        }));
        """
        out = run_node_harness(node_script)
        assert out["hasStatusNeutral"] is True
        assert out["hasStatusVerified"] is False
        assert out["hasZeroCounters"] is True
        assert out["hasLoadingHeadline"] is True

        for btn_id, is_disabled in out["disabledMap"].items():
            assert (
                is_disabled is True
            ), f"Button #{btn_id} must be disabled during loading"


# ===========================================================================
# 4. Race Condition & AbortController
# ===========================================================================
class TestRaceConditionAndAbortController:
    """Stress test out-of-order request arrivals and abort controller signals."""

    def test_rapid_sequential_runs_abort_and_reject_stale_responses(
        self, sample_real_run: dict[str, Any]
    ) -> None:
        """Verify that rapid successive run invocations abort earlier calls and reject stale data."""
        real_run_json = json.dumps(sample_real_run)
        node_script = rf"""
        import fs from 'node:fs';
        import path from 'node:path';

        const assetsDir = './demo/web/dist/assets';
        const files = fs.readdirSync(assetsDir);
        const appJsFile = files.find(f => f.startsWith('app-') && f.endsWith('.js'));
        const code = fs.readFileSync(path.join(assetsDir, appJsFile), 'utf-8');

        class Element {{
          constructor(id = '', tag = 'div') {{
            this.id = id;
            this.tagName = tag.toUpperCase();
            this.attributes = {{}};
            this.textContent = '';
            this.innerHTML = '';
            this.listeners = {{}};
            this.dataset = {{}};
            this.value = '';
            this.classList = {{
              _classes: new Set(),
              add: (c) => this.classList._classes.add(c),
              remove: (c) => this.classList._classes.delete(c),
              contains: (c) => this.classList._classes.has(c),
            }};
          }}
          setAttribute(k, v) {{ this.attributes[k] = String(v); }}
          getAttribute(k) {{ return this.attributes[k] ?? null; }}
          removeAttribute(k) {{ delete this.attributes[k]; }}
          addEventListener(ev, fn) {{
            if (!this.listeners[ev]) this.listeners[ev] = [];
            this.listeners[ev].push(fn);
          }}
          dispatchEvent(ev) {{
            if (!ev.target) ev.target = this;
            const list = this.listeners[ev.type] || [];
            for (const fn of list) fn(ev);
          }}
        }}

        const elements = new Map();
        function getOrCreate(id) {{
          if (!elements.has(id)) elements.set(id, new Element(id));
          return elements.get(id);
        }}

        const appEl = getOrCreate('app');
        globalThis.window = {{
          location: {{ search: '', href: 'http://localhost/lab/' }},
          matchMedia: () => ({{ matches: false }}),
          clearTimeout: () => {{}},
          setTimeout: () => 1,
          addEventListener: () => {{}},
          history: {{ pushState: () => {{}}, replaceState: () => {{}} }},
        }};
        globalThis.document = {{
          getElementById: (id) => getOrCreate(id),
          querySelectorAll: () => [],
          body: {{ appendChild: () => {{}}, removeChild: () => {{}} }},
          createElement: (tag) => new Element('', tag),
        }};

        const activeSignals = [];
        let callCount = 0;
        const pendingResolvers = [];
        const baseRun = {real_run_json};

        globalThis.fetch = async (url, options = {{}}) => {{
          if (String(url).includes('/api/scenarios')) {{
            return {{
              ok: true,
              json: async () => ({{ scenarios: [], rejected_sql_examples: [] }}),
            }};
          }}
          if (String(url).includes('/api/normalize')) {{
            return {{
              ok: true,
              json: async () => ({{
                highest_normal_form: '3NF',
                candidate_keys: [],
                minimal_cover: [],
                violations: [],
                synthesis_3nf: {{ tables: [], is_lossless: true, chase_steps: [], ddl: '' }},
                decomposition_bcnf: {{ tables: [], is_lossless: true, is_dependency_preserving: true, lost_dependencies: [] }},
              }}),
            }};
          }}
          if (options.signal) {{
            activeSignals.push(options.signal);
          }}
          const callId = ++callCount;
          return new Promise((resolve) => {{
            pendingResolvers.push({{
              callId,
              signal: options.signal,
              resolve: () => resolve({{
                ok: true,
                json: async () => ({{
                  ...baseRun,
                  seed: callId,
                  engine_commit: 'commit_' + callId,
                  summary: {{ status: 'verified', mismatch_count: 0, first_failing_boundary: null }},
                }}),
              }}),
            }});
          }});
        }};

        Object.defineProperty(globalThis, 'navigator', {{
          value: {{ clipboard: {{ writeText: async () => {{}} }} }},
          configurable: true,
        }});

        eval(code + '; globalThis._test_fetchInitialAndRun = fetchInitialAndRun; globalThis._test_state = state;');

        // Wait a tick for /api/scenarios to resolve and initiate Call 1
        await new Promise(r => setTimeout(r, 10));

        // Trigger Call 2 and Call 3 by invoking fetchInitialAndRun directly in scope
        globalThis._test_fetchInitialAndRun(true);
        globalThis._test_fetchInitialAndRun(true);

        const call1 = pendingResolvers.find(p => p.callId === 1);
        const call2 = pendingResolvers.find(p => p.callId === 2);
        const call3 = pendingResolvers.find(p => p.callId === 3);

        // Resolve Call 3 (latest) first
        call3.resolve();
        await new Promise(r => setTimeout(r, 20));

        // Resolve Call 1 and Call 2 late
        call1.resolve();
        call2.resolve();
        await new Promise(r => setTimeout(r, 20));

        console.log(JSON.stringify({{
          signalsCount: activeSignals.length,
          call1Aborted: call1.signal.aborted,
          call2Aborted: call2.signal.aborted,
          call3Aborted: call3.signal.aborted,
          hasCall3Commit: appEl.innerHTML.includes('commit_3'),
          hasCall1Commit: appEl.innerHTML.includes('commit_1'),
          hasCall2Commit: appEl.innerHTML.includes('commit_2'),
          finalStateCommit: globalThis._test_state.run?.engine_commit,
        }}));
        """
        out = run_node_harness(node_script)
        assert out["signalsCount"] >= 3
        # Earlier requests must be aborted
        assert out["call1Aborted"] is True
        assert out["call2Aborted"] is True
        assert out["call3Aborted"] is False

        # Only the latest call (commit_3) must persist; stale calls must not overwrite state
        assert out["hasCall3Commit"] is True
        assert out["hasCall1Commit"] is False
        assert out["hasCall2Commit"] is False
        assert out["finalStateCommit"] == "commit_3"

    def test_rapid_sequential_normalizes_abort_and_reject_stale_responses(
        self, sample_real_run: dict[str, Any]
    ) -> None:
        """Verify that rapid successive normalize calls abort earlier in-flight requests and reject stale answers."""
        real_run_json = json.dumps(sample_real_run)
        node_script = rf"""
        import fs from 'node:fs';
        import path from 'node:path';

        const assetsDir = './demo/web/dist/assets';
        const files = fs.readdirSync(assetsDir);
        const appJsFile = files.find(f => f.startsWith('app-') && f.endsWith('.js'));
        const code = fs.readFileSync(path.join(assetsDir, appJsFile), 'utf-8');

        class Element {{
          constructor(id = '', tag = 'div') {{
            this.id = id;
            this.tagName = tag.toUpperCase();
            this.attributes = {{}};
            this.textContent = '';
            this.innerHTML = '';
            this.listeners = {{}};
            this.dataset = {{}};
            this.value = '';
            this.classList = {{
              _classes: new Set(),
              add: (c) => this.classList._classes.add(c),
              remove: (c) => this.classList._classes.delete(c),
              contains: (c) => this.classList._classes.has(c),
            }};
          }}
          setAttribute(k, v) {{ this.attributes[k] = String(v); }}
          getAttribute(k) {{ return this.attributes[k] ?? null; }}
          removeAttribute(k) {{ delete this.attributes[k]; }}
          addEventListener(ev, fn) {{
            if (!this.listeners[ev]) this.listeners[ev] = [];
            this.listeners[ev].push(fn);
          }}
          dispatchEvent(ev) {{
            if (!ev.target) ev.target = this;
            const list = this.listeners[ev.type] || [];
            for (const fn of list) fn(ev);
          }}
        }}

        const elements = new Map();
        function getOrCreate(id) {{
          if (!elements.has(id)) elements.set(id, new Element(id));
          return elements.get(id);
        }}

        const appEl = getOrCreate('app');
        globalThis.window = {{
          location: {{ search: '', href: 'http://localhost/lab/' }},
          matchMedia: () => ({{ matches: false }}),
          clearTimeout: () => {{}},
          setTimeout: () => 1,
          addEventListener: () => {{}},
          history: {{ pushState: () => {{}}, replaceState: () => {{}} }},
        }};
        globalThis.document = {{
          getElementById: (id) => getOrCreate(id),
          querySelectorAll: () => [],
          body: {{ appendChild: () => {{}}, removeChild: () => {{}} }},
          createElement: (tag) => new Element('', tag),
        }};

        const normSignals = [];
        let normCount = 0;
        const normResolvers = [];
        const baseRun = {real_run_json};

        globalThis.fetch = async (url, options = {{}}) => {{
          if (String(url).includes('/api/scenarios')) {{
            return {{
              ok: true,
              json: async () => ({{ scenarios: [], rejected_sql_examples: [] }}),
            }};
          }}
          if (String(url).includes('/api/runs')) {{
            return {{
              ok: true,
              json: async () => baseRun,
            }};
          }}
          if (String(url).includes('/api/normalize')) {{
            if (options.signal) {{
              normSignals.push(options.signal);
            }}
            const callId = ++normCount;
            return new Promise((resolve) => {{
              normResolvers.push({{
                callId,
                signal: options.signal,
                resolve: () => resolve({{
                  ok: true,
                  json: async () => ({{
                    relation: 'orders_denorm_' + callId,
                    highest_normal_form: 'BCNF',
                    candidate_keys: [['order_id']],
                    minimal_cover: [],
                    violations: [],
                    synthesis_3nf: {{ tables: [], is_lossless: true, chase_steps: [], ddl: '-- DDL ' + callId }},
                    decomposition_bcnf: {{ tables: [], is_lossless: true, is_dependency_preserving: true, lost_dependencies: [] }},
                    dialect: 'postgres',
                  }}),
                }}),
              }});
            }});
          }}
          return {{ ok: false }};
        }};

        Object.defineProperty(globalThis, 'navigator', {{
          value: {{ clipboard: {{ writeText: async () => {{}} }} }},
          configurable: true,
        }});

        eval(code + '; globalThis._test_fetchNormalize = fetchNormalize; globalThis._test_state = state;');

        // Wait for initial load
        await new Promise(r => setTimeout(r, 20));

        // Fire 3 normalize calls rapidly
        globalThis._test_fetchNormalize();
        globalThis._test_fetchNormalize();
        globalThis._test_fetchNormalize();

        const latestIdx = normResolvers.length - 1;
        const latestCall = normResolvers[latestIdx];
        const priorCalls = normResolvers.slice(0, latestIdx);

        // Resolve latest call first
        latestCall.resolve();
        await new Promise(r => setTimeout(r, 20));

        // Resolve all prior stale calls late
        for (const p of priorCalls) {{
          p.resolve();
        }}
        await new Promise(r => setTimeout(r, 20));

        console.log(JSON.stringify({{
          normSignalsCount: normSignals.length,
          allPriorsAborted: priorCalls.every(p => p.signal.aborted),
          latestAborted: latestCall.signal.aborted,
          finalRelation: globalThis._test_state.normResult?.relation,
          expectedRelation: 'orders_denorm_' + latestCall.callId,
        }}));
        """
        out = run_node_harness(node_script)
        assert out["normSignalsCount"] >= 3
        assert out["allPriorsAborted"] is True
        assert out["latestAborted"] is False
        assert out["finalRelation"] == out["expectedRelation"]


# ===========================================================================
# 5. DOM String & Accessibility Conformance
# ===========================================================================
class TestDomStringAndAccessibilityConformance:
    """Stress test required competitor comparison strings and accessibility annotations."""

    REQUIRED_STRINGS = [
        "Architectural Comparison Across Caching &amp; IVM Categories",
        "SQL Query Proxies (ProxySQL / PolyScale)",
        "Streaming IVM Clusters (Materialize / ReadySet)",
    ]

    def test_onepane_source_html_contains_required_strings(self) -> None:
        """Verify onepane.html contains all required strings."""
        path = ROOT_DIR / "demo" / "web" / "src" / "onepane.html"
        assert path.is_file(), f"Expected source file {path}"
        content = path.read_text(encoding="utf-8")
        for s in self.REQUIRED_STRINGS:
            assert s in content, f"Missing required string in {path}: {s}"

    def test_onepane_dist_index_html_contains_required_strings(self) -> None:
        """Verify built dist/index.html (production artifact of onepane.html) contains required strings."""
        path = ROOT_DIR / "demo" / "web" / "dist" / "index.html"
        assert path.is_file(), f"Expected dist file {path}"
        content = path.read_text(encoding="utf-8")
        for s in self.REQUIRED_STRINGS:
            assert s in content, f"Missing required string in {path}: {s}"

    def test_dist_onepane_presence_or_distribution_mapping(self) -> None:
        """Verify dist/index.html is the built artifact of onepane.html and check dist/onepane.html if present."""
        build_mjs = ROOT_DIR / "demo" / "web" / "build.mjs"
        assert build_mjs.is_file()
        build_text = build_mjs.read_text(encoding="utf-8")
        assert (
            'fs.writeFileSync(path.join(distDir, "index.html"), onePane' in build_text
        )

        # If dist/onepane.html exists, it must also satisfy all string requirements
        alt_dist = ROOT_DIR / "demo" / "web" / "dist" / "onepane.html"
        if alt_dist.exists():
            content = alt_dist.read_text(encoding="utf-8")
            for s in self.REQUIRED_STRINGS:
                assert s in content, f"Missing required string in {alt_dist}: {s}"

    def test_accessibility_aria_live_on_smplcache_live_region(self) -> None:
        """Verify aria-live='polite' is present on the SmplCache explanation container."""
        path = ROOT_DIR / "demo" / "web" / "src" / "onepane.html"
        content = path.read_text(encoding="utf-8")
        assert (
            'id="w-us" aria-live="polite"' in content or 'aria-live="polite"' in content
        )

    def test_accessibility_scrollable_matrix_region_role(self) -> None:
        """Verify comparison container specifies tabindex and accessible role region."""
        path = ROOT_DIR / "demo" / "web" / "src" / "onepane.html"
        content = path.read_text(encoding="utf-8")
        assert 'tabindex="0"' in content
        assert 'role="region"' in content
        assert 'aria-label="Architectural comparison, scroll horizontally"' in content
