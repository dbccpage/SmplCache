import {
  buildBoundaryChangeSql,
  buildScreenUrlSearch,
  decisionKindToMove,
  formatCentsUsd,
  formatFixInPlaceArithmetic,
  formatPlainTextRecord,
  parseScreenUrlState,
  syncScreenUrlState,
  type ReplayRecordInput,
} from "./moves";
import type {
  BoundaryTrace,
  CumulativeCounters,
  NormalizeResponse,
  RunTraceResponse,
  SampleOrderRow,
  ScenarioId,
  ScenariosMetadataResponse,
} from "./types";

interface AppState {
  metadata: ScenariosMetadataResponse | null;
  run: RunTraceResponse | null;
  scenarioId: ScenarioId;
  seed: number;
  datasetSize: number;
  auxMaxTotalRows: number | null;
  currentStepIndex: number; // 0 = initial state, 1..N = boundaries[index - 1]
  isPlaying: boolean;
  inspectorTab: "certificate" | "sql" | "normalizer" | "architecture";
  normPresetId: "orders_2nf_lift" | "supplier_bcnf_split";
  normDialect: "postgres" | "mssql";
  normResult: NormalizeResponse | null;
  normLoading: boolean;
  normError: string | null;
  loading: boolean;
  error: string | null;
  copiedReplayNotice: boolean;
  copiedRecordNotice: boolean;
}

const state: AppState = {
  metadata: null,
  run: null,
  scenarioId: "live_revenue",
  seed: 42,
  datasetSize: 1000,
  auxMaxTotalRows: null,
  currentStepIndex: 1,
  isPlaying: false,
  inspectorTab: "certificate",
  normPresetId: "orders_2nf_lift",
  normDialect: "postgres",
  normResult: null,
  normLoading: false,
  normError: null,
  loading: true,
  error: null,
  copiedReplayNotice: false,
  copiedRecordNotice: false,
};

let runGeneration = 0;
let runAbortController: AbortController | null = null;
let normGeneration = 0;
let normAbortController: AbortController | null = null;

let playbackTimer: number | null = null;
const STEP_INTERVAL_MS = 7200; // ~50 seconds across 7 steps for the 60-second demo

function formatCents(cents: number | null | undefined): string {
  if (cents === null || cents === undefined) {
    return "Withheld (Stale)";
  }
  return formatCentsUsd(cents);
}

function escapeHtml(raw: unknown): string {
  const s = String(raw ?? "");
  return s
    .replace(/&/g, "&amp;")
    .replace(/</g, "&lt;")
    .replace(/>/g, "&gt;")
    .replace(/"/g, "&quot;")
    .replace(/'/g, "&#39;");
}

function parseUrlParams(): void {
  const parsed = parseScreenUrlState(window.location.search, {
    scenario: "live_revenue",
    seed: 42,
    size: 1000,
    step: 1,
    maxStep: 10,
  });
  state.scenarioId = parsed.scenario;
  state.seed = parsed.seed;
  state.datasetSize = parsed.size;
  state.currentStepIndex = parsed.step;
  state.auxMaxTotalRows = parsed.cap;
}

function syncUrlParams(): void {
  syncScreenUrlState({
    scenario: state.scenarioId,
    seed: state.seed,
    size: state.datasetSize,
    step: state.currentStepIndex,
    cap: state.auxMaxTotalRows,
  });
}

function stopPlayback(): void {
  state.isPlaying = false;
  if (playbackTimer !== null) {
    window.clearInterval(playbackTimer);
    playbackTimer = null;
  }
}

function startPlayback(): void {
  if (!state.run) return;
  stopPlayback();
  const maxStep = state.run.boundaries.length;
  if (state.currentStepIndex >= maxStep) {
    state.currentStepIndex = 1;
  } else if (state.currentStepIndex === 0) {
    state.currentStepIndex = 1;
  }
  state.isPlaying = true;
  syncUrlParams();
  renderApp();

  playbackTimer = window.setInterval(() => {
    if (!state.run) {
      stopPlayback();
      return;
    }
    const totalSteps = state.run.boundaries.length;
    const currentBoundary =
      state.currentStepIndex > 0
        ? state.run.boundaries[state.currentStepIndex - 1]
        : null;
    if (currentBoundary && !currentBoundary.oracle_match) {
      stopPlayback();
      renderApp();
      return;
    }
    if (state.currentStepIndex < totalSteps) {
      state.currentStepIndex += 1;
      syncUrlParams();
      renderApp();
    } else {
      stopPlayback();
      renderApp();
    }
  }, STEP_INTERVAL_MS);
}

async function fetchInitialAndRun(preserveStep = false): Promise<void> {
  stopPlayback();
  const thisGen = ++runGeneration;
  if (runAbortController) {
    runAbortController.abort();
  }
  runAbortController = new AbortController();
  const signal = runAbortController.signal;

  state.run = null;
  state.loading = true;
  state.error = null;
  renderApp();

  try {
    if (!state.metadata) {
      const metaResp = await fetch("/api/scenarios", { signal });
      if (!metaResp.ok) {
        throw new Error(`Failed to load /api/scenarios (${metaResp.status})`);
      }
      state.metadata = (await metaResp.json()) as ScenariosMetadataResponse;
    }

    const runResp = await fetch("/api/runs", {
      method: "POST",
      headers: { "Content-Type": "application/json" },
      body: JSON.stringify({
        scenario_id: state.scenarioId,
        seed: state.seed,
        dataset_size: state.datasetSize,
        aux_max_total_rows:
          state.scenarioId === "customers_and_regions"
            ? state.auxMaxTotalRows
            : null,
      }),
      signal,
    });

    if (!runResp.ok) {
      const errBody = await runResp.json().catch(() => ({}));
      throw new Error(
        errBody.detail || `Run request failed with HTTP ${runResp.status}`
      );
    }

    const trace = (await runResp.json()) as RunTraceResponse;
    if (thisGen !== runGeneration) return;

    state.run = trace;
    if (!preserveStep) {
      state.currentStepIndex = 1;
    } else {
      state.currentStepIndex = Math.min(
        state.currentStepIndex,
        trace.boundaries.length
      );
    }
    state.loading = false;
    if (!state.normResult) {
      void fetchNormalize();
    }
    syncUrlParams();
    renderApp();
  } catch (err) {
    if (signal.aborted || thisGen !== runGeneration) return;
    state.loading = false;
    state.error = err instanceof Error ? err.message : String(err);
    renderApp();
  }
}

async function fetchNormalize(): Promise<void> {
  const thisNormGen = ++normGeneration;
  if (normAbortController) {
    normAbortController.abort();
  }
  normAbortController = new AbortController();
  const signal = normAbortController.signal;

  state.normLoading = true;
  state.normError = null;
  renderApp();

  try {
    const resp = await fetch("/api/normalize", {
      method: "POST",
      headers: { "Content-Type": "application/json" },
      body: JSON.stringify({
        preset_id: state.normPresetId,
        dialect: state.normDialect,
      }),
      signal,
    });

    if (thisNormGen !== normGeneration) return;

    if (!resp.ok) {
      const errBody = await resp.json().catch(() => ({}));
      state.normResult = null;
      state.normError =
        errBody.detail || `Normalization request failed with HTTP ${resp.status}`;
    } else {
      state.normResult = (await resp.json()) as NormalizeResponse;
      state.normError = null;
    }
  } catch (err) {
    if (signal.aborted || thisNormGen !== normGeneration) return;
    state.normResult = null;
    state.normError = err instanceof Error ? err.message : String(err);
  } finally {
    if (thisNormGen === normGeneration) {
      state.normLoading = false;
      renderApp();
    }
  }
}

function getActiveBoundary(): BoundaryTrace | null {
  if (!state.run || state.currentStepIndex <= 0) {
    return null;
  }
  return (
    state.run.boundaries[
      Math.min(state.currentStepIndex - 1, state.run.boundaries.length - 1)
    ] ?? null
  );
}

function getActiveCounters(): CumulativeCounters {
  const b = getActiveBoundary();
  if (b) {
    return b.cumulative_counters;
  }
  return {
    baseline_recomputations: 0,
    baseline_source_queries: 0,
    smplcache_rebuilds: 0,
    smplcache_source_queries: 0,
    full_result_recomputations_avoided: 0,
    full_result_recomputations_avoided_pct: null,
    source_queries_avoided: 0,
    source_queries_avoided_pct: null,
    preserve_count: 0,
    repair_count: 0,
    invalidate_count: 0,
    unsupported_count: 0,
    oracle_checks: 0,
    oracle_queries: 0,
    mismatch_count: 0,
  };
}

function renderDecisionBadge(boundary: BoundaryTrace | null): string {
  if (!boundary) {
    return `<span class="decision-badge badge-preserve">● Initial Seeded Snapshot</span>`;
  }
  if (boundary.ui_badge === "Mismatch") {
    return `<span class="decision-badge badge-mismatch">✕ Mismatch Detected</span>`;
  }
  const move = decisionKindToMove(boundary.decision_kind);
  if (move === "KEEP") {
    return `<span class="decision-badge badge-preserve">✓ KEEP (${escapeHtml(boundary.reason_code)})</span>`;
  }
  if (move === "FIX IN PLACE") {
    return `<span class="decision-badge badge-repair">⚡ FIX IN PLACE (${escapeHtml(boundary.reason_code)})</span>`;
  }
  return `<span class="decision-badge badge-invalidate">↻ REREAD (${escapeHtml(boundary.reason_code)})</span>`;
}

function getPreviousTotals(): Record<string, number> | null {
  if (!state.run) return null;
  if (state.currentStepIndex <= 1) {
    return state.run.initial_state.oracle_result_cents;
  }
  const prev = state.run.boundaries[state.currentStepIndex - 2];
  return prev ? prev.oracle_result_cents : state.run.initial_state.oracle_result_cents;
}

function getActiveArithmetic(boundary: BoundaryTrace | null): string | undefined {
  if (!boundary || decisionKindToMove(boundary.decision_kind) !== "FIX IN PLACE") {
    return undefined;
  }
  const beforeTotals = getPreviousTotals();
  const afterTotals = boundary.smplcache_result_cents ?? boundary.oracle_result_cents;
  if (!beforeTotals || !afterTotals) return undefined;
  return formatFixInPlaceArithmetic({
    beforeTotals,
    afterTotals,
    beforeImage: boundary.before_image,
    afterImage: boundary.after_image,
  });
}

function getActiveRecordText(): string {
  const boundary = getActiveBoundary();
  const beforeTotals = getPreviousTotals();
  const afterTotals = boundary
    ? boundary.smplcache_result_cents ?? boundary.oracle_result_cents
    : state.run?.initial_state.smplcache_result_cents ?? null;
  const move = boundary ? decisionKindToMove(boundary.decision_kind) : "INITIAL";
  const arith = getActiveArithmetic(boundary);
  const input: ReplayRecordInput = {
    scenario: state.scenarioId,
    seed: state.seed,
    size: state.datasetSize,
    step: state.currentStepIndex,
    changeSql: buildBoundaryChangeSql(boundary),
    move,
    reasonCode: boundary ? boundary.reason_code : "initial_snapshot",
    arithmeticSummary: arith,
    beforeTotals,
    afterTotals,
  };
  return formatPlainTextRecord(input);
}

async function copyCurrentRecord(): Promise<void> {
  const text = getActiveRecordText();
  try {
    if (!navigator.clipboard || !navigator.clipboard.writeText) {
      throw new Error("Clipboard API unavailable");
    }
    await navigator.clipboard.writeText(text);
    state.copiedRecordNotice = true;
    renderApp();
    window.setTimeout(() => {
      state.copiedRecordNotice = false;
      renderApp();
    }, 2200);
  } catch {
    // Clipboard write access rejected
  }
}

function renderGroupBars(
  groups: Record<string, number> | null,
  isBaseline: boolean
): string {
  if (!groups) {
    return `<div class="withheld-notice">Stale cached value withheld until snapshot rebuild completes.</div>`;
  }
  const entries = Object.entries(groups);
  const maxVal = Math.max(1, ...entries.map(([, v]) => v));
  return `<div class="group-rows">
    ${entries
      .map(([name, cents]) => {
        const pct = Math.max(4, Math.min(100, Math.round((cents / maxVal) * 100)));
        return `<div class="group-row">
          <div class="group-row-top">
            <span class="group-name">${escapeHtml(name)}</span>
            <span class="group-amount">${formatCents(cents)}</span>
          </div>
          <div class="bar-track">
            <div class="bar-fill ${isBaseline ? "baseline-fill" : ""}" style="width: ${pct}%"></div>
          </div>
        </div>`;
      })
      .join("")}
  </div>`;
}

function renderSampleOrders(
  orders: SampleOrderRow[],
  highlightedId: number | null
): string {
  return `<div class="orders-table-wrap">
    <table class="orders-table" aria-label="Sample committed orders in SQLite">
      <thead>
        <tr>
          <th>Order</th>
          <th>Region</th>
          <th>Status</th>
          <th>Amount</th>
          <th>Delivery Note</th>
        </tr>
      </thead>
      <tbody>
        ${orders
          .map((row) => {
            const isHighlighted = highlightedId === row.id;
            const statusClass =
              row.status === "paid"
                ? "status-paid"
                : row.status === "pending"
                  ? "status-pending"
                  : "status-refunded";
            const displayRegion =
              state.scenarioId === "customers_and_regions"
                ? row.joined_region_name || row.region
                : row.region;
            return `<tr class="${isHighlighted ? "highlighted-row" : ""}">
              <td><strong>#${row.id}</strong></td>
              <td>${escapeHtml(displayRegion)}</td>
              <td><span class="status-pill ${statusClass}">${escapeHtml(row.status)}</span></td>
              <td style="font-family: var(--font-mono); font-weight: 600;">${formatCents(row.amount_cents)}</td>
              <td style="color: var(--text-secondary);">${escapeHtml(row.notes)}</td>
            </tr>`;
          })
          .join("")}
      </tbody>
    </table>
  </div>`;
}

function downloadRunReport(): void {
  if (!state.run) return;
  const blob = new Blob([JSON.stringify(state.run, null, 2)], {
    type: "application/json",
  });
  const url = URL.createObjectURL(blob);
  const a = document.createElement("a");
  a.href = url;
  a.download = `smplcache-run-${state.run.scenario_id}-seed${state.run.seed}-${state.run.engine_commit}.json`;
  document.body.appendChild(a);
  a.click();
  document.body.removeChild(a);
  URL.revokeObjectURL(url);
}

async function copyReplayLink(): Promise<void> {
  syncUrlParams();
  try {
    if (!navigator.clipboard || !navigator.clipboard.writeText) {
      throw new Error("Clipboard API unavailable");
    }
    await navigator.clipboard.writeText(window.location.href);
    state.copiedReplayNotice = true;
    renderApp();
    window.setTimeout(() => {
      state.copiedReplayNotice = false;
      renderApp();
    }, 2200);
  } catch {
    // Clipboard write access rejected
  }
}

function jumpToRemoveEvidence(): void {
  stopPlayback();
  if (!state.run) return;
  const missingIdx = state.run.boundaries.findIndex(
    (b) => b.reason_code === "missing_evidence_for_repair"
  );
  if (missingIdx >= 0) {
    state.currentStepIndex = missingIdx + 1;
    syncUrlParams();
    renderApp();
  } else {
    state.scenarioId = "missing_evidence";
    state.currentStepIndex = 2;
    void fetchInitialAndRun(true);
  }
}

function renderApp(): void {
  const root = document.getElementById("app");
  if (!root) return;

  const run = state.run;
  const boundary = getActiveBoundary();
  const counters = getActiveCounters();
  const maxSteps = run ? run.boundaries.length : 7;

  const smplResult = boundary
    ? boundary.smplcache_result_cents
    : run?.initial_state.smplcache_result_cents ?? null;
  const baseResult = boundary
    ? boundary.baseline_result_cents
    : run?.initial_state.baseline_result_cents ?? null;
  const totalFormatted = boundary
    ? boundary.total_revenue_formatted
    : run?.initial_state.total_revenue_formatted ?? "$0.00";
  const sampleOrders = boundary
    ? boundary.sample_orders
    : run?.initial_state.sample_orders ?? [];
  const auxInfo = boundary
    ? boundary.aux_telemetry
    : run?.initial_state.aux_telemetry ?? null;

  const isNeutral = state.loading || !run || Boolean(state.error);
  const isMismatch =
    !isNeutral &&
    ((boundary && !boundary.oracle_match) ||
      run?.summary.status === "mismatch");
  const isWithheld =
    !isNeutral && boundary?.freshness_state === "invalidated_withheld";

  let statusCardClass = "status-neutral";
  let statusHeadline = "Loading verification…";
  let statusSub =
    "Awaiting server verification trace · 0 checks · 0 verification queries";

  if (state.error) {
    statusCardClass = "status-neutral";
    statusHeadline = "No verification result available for this selection";
    statusSub =
      "We couldn't load a verified run. Retry or explore the illustrated example.";
  } else if (isNeutral) {
    statusCardClass = "status-neutral";
    statusHeadline = "Loading verification…";
    statusSub =
      "Awaiting server verification trace · 0 checks · 0 verification queries";
  } else if (isMismatch) {
    statusCardClass = "status-mismatch";
    statusHeadline = `✕ Mismatch detected at boundary ${run?.summary.first_failing_boundary}`;
    statusSub = `Scoped to this seeded synthetic run · ${counters.oracle_queries} verification queries`;
  } else if (isWithheld) {
    statusCardClass = "status-withheld";
    statusHeadline = `↻ Cache invalidated — stale answer withheld`;
    statusSub = `Scoped to this seeded synthetic run · ${counters.oracle_queries} verification queries`;
  } else {
    statusCardClass = "status-verified";
    statusHeadline = `✓ 0 mismatches in ${counters.oracle_checks} checked boundaries`;
    statusSub = `Scoped to this seeded synthetic run · ${counters.oracle_queries} verification queries`;
  }

  const recompPct =
    counters.full_result_recomputations_avoided_pct !== null
      ? ` (${counters.full_result_recomputations_avoided_pct}% of baseline)`
      : "";

  const srcAvoided = counters.source_queries_avoided;
  const srcAvoidedNote =
    srcAvoided < 0
      ? `3-table join rebuilds read 3 source tables vs. 1 baseline query`
      : `Baseline: ${counters.baseline_source_queries} vs. SmplCache: ${counters.smplcache_source_queries}`;

  const overviewHref = `/${buildScreenUrlSearch({
    scenario: state.scenarioId,
    seed: state.seed,
    size: state.datasetSize,
    step: state.currentStepIndex,
    cap: state.auxMaxTotalRows,
  })}`;
  const activeArithmetic = getActiveArithmetic(boundary);
  const activeRecordText = getActiveRecordText();
  const activeMove = boundary ? decisionKindToMove(boundary.decision_kind) : null;

  root.innerHTML = `
    <header class="an-header">
      <div class="an-header__in">
        <a class="an-brand" href="https://anomalon.com/"><svg viewBox="0 0 22 22" aria-hidden="true"><rect x="1" y="1" width="20" height="20" rx="4" fill="none" stroke="currentColor" stroke-width="1.6"/><path d="M6 15.5 11 6l5 9.5" fill="none" stroke="currentColor" stroke-width="1.6" stroke-linejoin="round"/><circle cx="11" cy="12.6" r="1.7" fill="var(--an-accent)"/></svg>Anomalon <span class="an-brand__tool">/ SmplCache Live</span></a>
        <nav class="an-nav an-nav--inline" aria-label="Site">
          <a href="${escapeHtml(overviewHref)}">Overview</a>
          <a href="https://github.com/dbccpage/smplcache" target="_blank" rel="noopener noreferrer">Source</a>
          <a href="https://anomalon.com/">All tools</a>
        </nav>
      </div>
    </header>
    <div class="app-shell">

      <section class="hero-banner" aria-labelledby="hero-heading">
        <div class="hero-copy">
          <h1 id="hero-heading">Change the data. Keep the answer correct.</h1>
          <p>
            SmplCache makes one of three moves per change — <strong>KEEP</strong>, <strong>FIX IN PLACE</strong>, or <strong>REREAD</strong> —
            and checks every result against a native SQLite database.
          </p>
        </div>
        <div class="hero-actions">
          <button id="btn-run-demo" class="btn btn-primary" type="button" ${state.loading || !run ? "disabled" : ""}>
            ${state.isPlaying ? "⏸ Pause 60s Demo" : "▶ Run the 60-second demo"}
          </button>
          <button id="btn-step-next" class="btn" type="button" ${state.loading || !run || state.currentStepIndex >= maxSteps ? "disabled" : ""}>
            Step through ▶
          </button>
          <button id="btn-remove-evidence" class="btn btn-warning" type="button" ${state.loading || !run ? "disabled" : ""}>
            Remove required evidence
          </button>
          <button id="btn-copy-record" class="btn btn-sm" type="button" data-record="${escapeHtml(activeRecordText)}" ${state.loading || !run ? "disabled" : ""}>
            ${state.copiedRecordNotice ? "✓ Record Copied" : "Copy record"}
          </button>
          <button id="btn-inspect-sql" class="btn btn-sm" type="button">
            Inspect the SQL
          </button>
          <button id="btn-download-json" class="btn btn-sm" type="button" ${state.loading || !run ? "disabled" : ""}>
            Download JSON Report
          </button>
          <button id="btn-copy-replay" class="btn btn-sm" type="button" ${state.loading || !run ? "disabled" : ""}>
            ${state.copiedReplayNotice ? "✓ Replay Link Copied" : "Copy Replay URL"}
          </button>
        </div>
      </section>

      ${
        state.error
          ? `<div class="panel-card" style="margin-top:0.85rem; border-color: var(--accent-red); color: var(--an-bad);">
              <strong>Execution Error:</strong> ${escapeHtml(state.error)}
            </div>`
          : ""
      }

      <!-- Onboarding Callout: Explaining SQLite Oracle & Cache Correctness -->
      <aside class="an-callout sc-onboarding" aria-label="How to use this lab">
        <p>
          Start with <strong>Step through</strong> for one committed change at a time,
          then try <strong>Remove required evidence</strong>. The SQLite counter records
          independent verification queries, including initialization. Those reads are excluded
          from the two policies' query counts. Results apply to this seeded run.
        </p>
      </aside>

      <!-- Evidence & Correctness Strip -->
      <section class="evidence-strip" aria-label="Live verification and work counters">
        <div class="strip-card ${statusCardClass}">
          <span class="strip-label">Independent Native SQLite Check</span>
          <div class="strip-value">${escapeHtml(statusHeadline)}</div>
          <div class="strip-sub">${escapeHtml(statusSub)}</div>
        </div>
        <div class="strip-card">
          <span class="strip-label">Full Recomputations Avoided</span>
          <div class="strip-value">${counters.full_result_recomputations_avoided}${escapeHtml(recompPct)}</div>
          <div class="strip-sub">Baseline: ${counters.baseline_recomputations} full runs · SmplCache: ${counters.smplcache_rebuilds} rereads</div>
        </div>
        <div class="strip-card">
          <span class="strip-label">Source Table Queries Avoided</span>
          <div class="strip-value" style="${srcAvoided < 0 ? "color: var(--accent-amber);" : ""}">${srcAvoided}</div>
          <div class="strip-sub">${escapeHtml(srcAvoidedNote)}</div>
        </div>
        <div class="strip-card">
          <span class="strip-label">SmplCache Moves</span>
          <div class="strip-value">
            ${counters.preserve_count} KEEP · ${counters.repair_count} FIX IN PLACE · ${counters.invalidate_count} REREAD
          </div>
          <div class="strip-sub">Changed col not in query / Add difference / Read again</div>
        </div>
        <div class="strip-card">
          <span class="strip-label">Step Progress</span>
          <div class="strip-value">
            Step ${state.currentStepIndex} of ${maxSteps}
          </div>
          <div class="strip-sub">${escapeHtml(run?.config.dataset_size ?? 1000)} seeded orders (seed ${escapeHtml(state.seed)})</div>
        </div>
      </section>

      <!-- Scenario & Playback Controls -->
      <section class="controls-bar" aria-label="Scenario and step controls">
        <div class="controls-row">
          <div class="scenario-tabs" role="tablist" aria-label="Scenario selection">
            <button type="button" role="tab" aria-selected="${state.scenarioId === "live_revenue"}" class="scenario-tab ${state.scenarioId === "live_revenue" ? "active" : ""}" data-scenario="live_revenue">
              1. Live revenue (Single-table SUM)
            </button>
            <button type="button" role="tab" aria-selected="${state.scenarioId === "customers_and_regions"}" class="scenario-tab ${state.scenarioId === "customers_and_regions" ? "active" : ""}" data-scenario="customers_and_regions">
              2. Customers &amp; regions (3-table JOIN &amp; capacity)
            </button>
            <button type="button" role="tab" aria-selected="${state.scenarioId === "missing_evidence"}" class="scenario-tab ${state.scenarioId === "missing_evidence" ? "active" : ""}" data-scenario="missing_evidence">
              3. Missing evidence (WAL latching &amp; recovery)
            </button>
          </div>

          <div class="playback-group">
            <button id="btn-prev" class="btn btn-sm" type="button" ${state.loading || !run || state.currentStepIndex <= 0 ? "disabled" : ""}>
              ◀ Prev
            </button>
            <button id="btn-next" class="btn btn-sm" type="button" ${state.loading || !run || state.currentStepIndex >= maxSteps ? "disabled" : ""}>
              Next ▶
            </button>
            <button id="btn-reset" class="btn btn-sm" type="button" ${state.loading || !run ? "disabled" : ""}>
              ↺ Reset
            </button>
          </div>

          <div class="param-controls">
            <label>
              Orders:
              <select id="select-dataset-size" aria-label="Dataset size">
                ${[100, 500, 1000, 2500]
                  .map(
                    (sz) =>
                      `<option value="${sz}" ${state.datasetSize === sz ? "selected" : ""}>${sz.toLocaleString()} rows</option>`
                  )
                  .join("")}
              </select>
            </label>
            <label>
              Seed:
              <input id="input-seed" type="number" min="1" max="999999" value="${state.seed}" style="width: 78px;" aria-label="Random seed" />
            </label>
            ${
              state.scenarioId === "customers_and_regions"
                ? `<label>
                    Lookup Row Limit:
                    <select id="select-aux-cap" aria-label="Cached join lookup row limit">
                      <option value="none" ${state.auxMaxTotalRows === null ? "selected" : ""}>Unbounded (All rows)</option>
                      <option value="1500" ${state.auxMaxTotalRows === 1500 ? "selected" : ""}>1,500 rows (Fits 1k)</option>
                      <option value="250" ${state.auxMaxTotalRows === 250 ? "selected" : ""}>250 rows (Tight)</option>
                      <option value="60" ${state.auxMaxTotalRows === 60 ? "selected" : ""}>60 rows (Trigger eviction)</option>
                    </select>
                  </label>`
                : ""
            }
          </div>
        </div>

        <!-- Step Jump Pills (Permitted Mutations) -->
        <div class="step-pills" role="navigation" aria-label="Committed boundary steps">
          <button type="button" class="step-pill ${state.currentStepIndex === 0 ? "active" : ""}" data-step="0">
            0. Initial Snapshot
          </button>
          ${(run?.boundaries ?? [])
            .map(
              (b) => `
              <button type="button" class="step-pill ${state.currentStepIndex === b.boundary_index ? "active" : ""}" data-step="${b.boundary_index}">
                ${b.step_number}. ${escapeHtml(b.action_label)} (${escapeHtml(decisionKindToMove(b.decision_kind))})
              </button>
            `
            )
            .join("")}
        </div>
      </section>

      <!-- Main Comparison Workspace -->
      <main class="workspace-grid">
        <!-- Left Column: Current Event + Side-by-Side Results -->
        <div class="panel-card">
          <div class="panel-header">
            <h2 class="panel-title">
              ${
                boundary
                  ? `Step ${boundary.step_number} of ${maxSteps}: ${escapeHtml(boundary.title)}`
                  : `Step 0: Initial Seeded Database Snapshot`
              }
            </h2>
            ${renderDecisionBadge(boundary)}
          </div>

          <div class="event-banner">
            <div style="display:flex; justify-content:space-between; flex-wrap:wrap; gap:0.5rem; font-size:0.78rem; color:var(--text-muted);">
              <span>Table written: <strong style="color:var(--text-bright); font-family:var(--font-mono);">${escapeHtml(boundary?.table_written ?? "orders (seed)")}</strong></span>
              <span>Operation: <strong style="color:var(--text-bright); font-family:var(--font-mono);">${escapeHtml(boundary?.operation ?? "INITIAL_SEED")}</strong></span>
              <span>Delta impact: <strong style="color:var(--accent-emerald);">${escapeHtml(boundary?.delta_summary ?? "Initial parity verified")}</strong></span>
            </div>

            <div class="event-reason-box">
              <strong>Move &amp; Reason${boundary ? ` (<code>${escapeHtml(boundary.reason_code)}</code>)` : ""}:</strong>
              ${
                activeMove &&
                boundary &&
                !boundary.plain_language_reason.startsWith(activeMove)
                  ? `<strong style="margin-right:0.35rem;">${escapeHtml(activeMove)}</strong> — `
                  : ""
              }${escapeHtml(
                boundary?.plain_language_reason ??
                  "Both Baseline and SmplCache are seeded from the same initial SQLite snapshot. Zero post-initialization queries have run yet."
              )}
              ${
                activeArithmetic
                  ? `<div style="margin-top:0.35rem; font-family:var(--font-mono); font-size:0.8rem; color:var(--text-bright);">
                      <strong>Arithmetic:</strong> ${escapeHtml(activeArithmetic)}
                    </div>`
                  : ""
              }
              <div style="margin-top:0.3rem; font-size:0.82rem; color:var(--text-muted);">
                ${escapeHtml(boundary?.narration ?? "")}
              </div>
            </div>

            ${
              boundary?.stale_value_withheld
                ? `<div class="withheld-notice" role="status">
                    <strong>Stale Cache Withheld Before Rebuild:</strong>
                    When this event arrived without complete repair evidence, SmplCache immediately marked the cached result invalid
                    (<code>pre_rebuild_result: null</code>), refused to serve or repair the stale total, executed
                    <strong>${boundary.boundary_counters.smplcache_source_queries} source snapshot query(s)</strong> at committed boundary
                    <code>b0${boundary.boundary_index}</code>, and verified the rebuilt answer against SQLite.
                  </div>`
                : ""
            }

            ${
              boundary
                ? `<div class="diff-grid">
                    <div class="diff-box">
                      <div class="diff-box-title">CDC Before Image (old)</div>
                      <div>${
                        boundary.before_image
                          ? escapeHtml(JSON.stringify(boundary.before_image, null, 2))
                          : "null (INSERT / none)"
                      }</div>
                    </div>
                    <div class="diff-box">
                      <div class="diff-box-title">CDC After Image (new)</div>
                      <div>${
                        boundary.after_image
                          ? escapeHtml(JSON.stringify(boundary.after_image, null, 2))
                          : "null (DELETE / none)"
                      }</div>
                    </div>
                  </div>`
                : ""
            }
          </div>

          <!-- Side-by-Side SmplCache vs. Baseline -->
          <div class="comparison-grid">
            <div class="policy-box smplcache-box ${isWithheld ? "withheld-mode" : ""}">
              <div class="policy-header">
                <div>
                  <div class="policy-name">SmplCache</div>
                  <div class="policy-sub">
                    ${
                      boundary
                        ? `This boundary: ${boundary.boundary_counters.smplcache_source_queries} source queries (${boundary.boundary_counters.smplcache_rebuilds} rebuilds)`
                        : `Initialized from snapshot`
                    }
                  </div>
                </div>
                <span class="commit-tag" style="color: ${
                  isMismatch
                    ? "var(--accent-red)"
                    : isWithheld
                      ? "var(--accent-amber)"
                      : "var(--accent-emerald)"
                };">
                  ${escapeHtml(boundary?.freshness_state ?? "initial_verified")}
                </span>
              </div>
              <div class="total-money">
                <span>${escapeHtml(totalFormatted)}</span>
                ${
                  boundary
                    ? `<span class="delta-tag">${escapeHtml(boundary.delta_summary)}</span>`
                    : ""
                }
              </div>
              ${renderGroupBars(smplResult, false)}
            </div>

            <div class="policy-box">
              <div class="policy-header">
                <div>
                  <div class="policy-name">Baseline (Table Invalidation)</div>
                  <div class="policy-sub">
                    ${
                      boundary
                        ? `This boundary: ${boundary.boundary_counters.baseline_source_queries} full SQL query on read`
                        : `Initialized from snapshot`
                    }
                  </div>
                </div>
                <span class="commit-tag">table-flush policy</span>
              </div>
              <div class="total-money">
                <span>${escapeHtml(totalFormatted)}</span>
              </div>
              ${renderGroupBars(baseResult, true)}
            </div>
          </div>
        </div>

        <!-- Right Column: Measured Work Counters + Live Sample Orders -->
        <div style="display:flex; flex-direction:column; gap:0.9rem;">
          <div class="panel-card">
            <div class="panel-header">
              <h2 class="panel-title">Measured Work &amp; Verification Counters</h2>
              <span class="commit-tag">Seed ${escapeHtml(state.seed)}</span>
            </div>
            <div class="metrics-list">
              <div class="metric-tile" title="${escapeHtml(run?.counter_definitions.baseline_recomputations ?? "")}">
                <div class="metric-tile-label">Baseline Recomputations</div>
                <div class="metric-tile-val">${counters.baseline_recomputations}</div>
                <div class="metric-tile-note">${counters.baseline_source_queries} SQL queries after init</div>
              </div>
              <div class="metric-tile" title="${escapeHtml(run?.counter_definitions.smplcache_rebuilds ?? "")}">
                <div class="metric-tile-label">SmplCache Rebuilds</div>
                <div class="metric-tile-val">${counters.smplcache_rebuilds}</div>
                <div class="metric-tile-note">${counters.smplcache_source_queries} source table reads</div>
              </div>
              <div class="metric-tile" title="${escapeHtml(run?.counter_definitions.oracle_queries ?? "")}">
                <div class="metric-tile-label">Independent SQLite Checks</div>
                <div class="metric-tile-val">${counters.oracle_checks} / ${counters.oracle_checks}</div>
                <div class="metric-tile-note">${counters.mismatch_count} mismatches (excluded from policy counts)</div>
              </div>
              <div class="metric-tile" title="${escapeHtml(run?.counter_definitions.initialization_queries ?? "")}">
                <div class="metric-tile-label">Initialization Queries</div>
                <div class="metric-tile-val">${run?.initial_state.initialization_queries ?? 2}</div>
                <div class="metric-tile-note">Boundary 0 setup reads</div>
              </div>
            </div>

            ${
              auxInfo
                ? `<div class="event-banner" style="margin-bottom:0;">
                    <div style="display:flex; justify-content:space-between; align-items:center; margin-bottom:0.3rem;">
                      <strong style="font-size:0.82rem;">Cached Join Lookup Rows</strong>
                      <span class="commit-tag">
                        ${auxInfo.resident_aux_rows} / ${auxInfo.aux_max_total_rows ?? "∞"} rows
                      </span>
                    </div>
                    <div style="font-size:0.76rem; color:var(--text-secondary);">
                      Evicted keys tracked: <strong>${auxInfo.evicted_aux_keys_count ?? 0}</strong>
                      ${
                        auxInfo.affected_fanout_count !== undefined &&
                        auxInfo.affected_fanout_count !== null
                          ? ` · Customer #1 fanout repaired: <strong>${auxInfo.affected_fanout_count} paid orders</strong>`
                          : ""
                      }
                    </div>
                    <div style="font-size:0.72rem; color:var(--text-muted); margin-top:0.3rem;">
                      Note: Limit counts resident lookup rows kept in memory for joins. Indexes, eviction tombstones,
                      frequency counters, and output groups also consume memory; row capacity is not a total RAM limit.
                    </div>
                  </div>`
                : ""
            }
          </div>

          <div class="panel-card">
            <div class="panel-header">
              <h2 class="panel-title">Committed SQLite Sample Rows (Orders #101–#107)</h2>
              <span class="commit-tag">Highlighted = active mutation</span>
            </div>
            ${renderSampleOrders(sampleOrders, boundary?.highlighted_order_id ?? null)}
          </div>
        </div>
      </main>

      <!-- Progressive Disclosure Inspector -->
      <section id="inspector-section" class="inspector-section panel-card" aria-label="Engineering evidence and SQL shape inspector">
        <div class="inspector-tabs" role="tablist" aria-label="Engineering inspector tabs">
          <button type="button" role="tab" aria-selected="${state.inspectorTab === "certificate"}" class="scenario-tab ${state.inspectorTab === "certificate" ? "active" : ""}" data-inspector="certificate">
            Decision Certificate &amp; Query Log
          </button>
          <button type="button" role="tab" aria-selected="${state.inspectorTab === "sql"}" class="scenario-tab ${state.inspectorTab === "sql" ? "active" : ""}" data-inspector="sql">
            Inspect the SQL &amp; AST Allowlist Rejections
          </button>
          <button type="button" role="tab" aria-selected="${state.inspectorTab === "normalizer"}" class="scenario-tab ${state.inspectorTab === "normalizer" ? "active" : ""}" data-inspector="normalizer">
            Schema Normalizer &amp; Doctor (3NF/BCNF + Tableau Chase)
          </button>
          <button type="button" role="tab" aria-selected="${state.inspectorTab === "architecture"}" class="scenario-tab ${state.inspectorTab === "architecture" ? "active" : ""}" data-inspector="architecture">
            Architecture, Timings &amp; Scoped Claims
          </button>
        </div>

        ${
          state.inspectorTab === "certificate"
            ? `<div class="inspector-grid">
                <div>
                  <h3 class="panel-title" style="margin-bottom:0.45rem;">Machine-Readable Decision Certificate</h3>
                  <pre class="code-block">${escapeHtml(
                    JSON.stringify(
                      boundary?.certificate ?? {
                        note: "Step 0 (Initial Seed). Step forward to inspect per-event certificates.",
                      },
                      null,
                      2
                    )
                  )}</pre>
                </div>
                <div>
                  <h3 class="panel-title" style="margin-bottom:0.45rem;">
                    Instrumented SQLite Query Log (Total: ${run?.query_log.length ?? 0} queries)
                  </h3>
                  <pre class="code-block">${escapeHtml(
                    JSON.stringify(
                      (run?.query_log ?? []).filter(
                        (q) => q.boundary_index === state.currentStepIndex
                      ),
                      null,
                      2
                    )
                  )}</pre>
                  <div style="font-size:0.75rem; color:var(--text-muted); margin-top:0.35rem;">
                    Canonical Run Hash (SHA-256): <code>${escapeHtml(run?.canonical_hash ?? "")}</code>
                  </div>
                </div>
              </div>`
            : ""
        }

        ${
          state.inspectorTab === "sql"
            ? `<div>
                <div class="inspector-grid">
                  <div>
                    <h3 class="panel-title" style="margin-bottom:0.45rem;">Admitted Scenario SQL</h3>
                    <pre class="code-block">${escapeHtml(run?.sql ?? "")}</pre>
                  </div>
                  <div>
                    <h3 class="panel-title" style="margin-bottom:0.45rem;">Extracted Shape &amp; Required Evidence</h3>
                    <pre class="code-block">${escapeHtml(JSON.stringify(run?.shape ?? {}, null, 2))}</pre>
                  </div>
                </div>
                <h3 class="panel-title" style="margin-top:0.9rem;">
                  Fail-Closed SQL AST Allowlist: Live Rejection Examples (via <code>parse_sql</code> / <code>parse_join_sql</code>)
                </h3>
                <p style="font-size:0.82rem; color:var(--text-secondary); margin:0.2rem 0 0.5rem;">
                  SmplCache never guesses on SQL constructs outside its supported single-block SELECT-FROM-JOIN-WHERE-GROUP BY subset.
                  The queries below are evaluated through the real parser on the server:
                </p>
                <div class="rejected-list">
                  ${(state.metadata?.rejected_sql_examples ?? [])
                    .map(
                      (ex) => `<div class="rejected-card">
                        <div style="display:flex; justify-content:space-between; align-items:center; gap:0.4rem; margin-bottom:0.35rem;">
                          <strong style="font-size:0.82rem;">${escapeHtml(ex.label)}</strong>
                          <span class="decision-badge badge-unsupported" style="font-size:0.7rem; padding:0.12rem 0.5rem;">
                            Rejected: ${escapeHtml(ex.rejection_reason)}
                          </span>
                        </div>
                        <pre class="code-block" style="margin-bottom:0.4rem; padding:0.45rem;">${escapeHtml(ex.sql)}</pre>
                        <div style="font-size:0.76rem; color:var(--text-secondary);">${escapeHtml(ex.explanation)}</div>
                      </div>`
                    )
                    .join("")}
                </div>
              </div>`
            : ""
        }

        ${
          state.inspectorTab === "normalizer"
            ? `<div>
                <div style="display:flex; flex-wrap:wrap; align-items:center; gap:0.75rem; margin-bottom:0.75rem;">
                  <label class="control-label">
                    Schema Preset
                    <select id="select-norm-preset" class="control-select" aria-label="Schema preset">
                      <option value="orders_2nf_lift" ${state.normPresetId === "orders_2nf_lift" ? "selected" : ""}>E-Commerce Orders &amp; Customers (2NF → 3NF/BCNF Lift)</option>
                      <option value="supplier_bcnf_split" ${state.normPresetId === "supplier_bcnf_split" ? "selected" : ""}>Supplier-Part-Warehouse (3NF vs BCNF Tradeoff)</option>
                    </select>
                  </label>
                  <label class="control-label">
                    SQL Dialect
                    <select id="select-norm-dialect" class="control-select" aria-label="SQL dialect">
                      <option value="postgres" ${state.normDialect === "postgres" ? "selected" : ""}>PostgreSQL 16</option>
                      <option value="mssql" ${state.normDialect === "mssql" ? "selected" : ""}>SQL Server 2022 (T-SQL)</option>
                    </select>
                  </label>
                  ${
                    state.normResult
                      ? `<span class="decision-badge badge-keep" style="font-size:0.75rem;">
                          Current NF: ${escapeHtml(state.normResult.highest_normal_form)} · Tableau Chase: ${state.normResult.synthesis_3nf.is_lossless ? "Lossless (Checked)" : "Lossy"}
                        </span>`
                      : ""
                  }
                </div>
                ${
                  state.normLoading
                    ? `<div class="code-block">Evaluating functional dependency closure, Bernstein 3NF synthesis, Tsou-Fischer BCNF decomposition, and Tableau Chase...</div>`
                    : state.normError
                      ? `<div class="panel-card" style="border-color: var(--accent-red); color: var(--an-bad); padding: 1rem;">
                          <strong>Normalization Error:</strong> ${escapeHtml(state.normError)}
                          <div style="margin-top:0.6rem;"><button class="btn btn-sm" id="btn-retry-norm" type="button">Retry Normalization</button></div>
                        </div>`
                      : !state.normResult
                        ? `<div class="code-block">Evaluating functional dependency closure, Bernstein 3NF synthesis, Tsou-Fischer BCNF decomposition, and Tableau Chase...</div>`
                        : `<div class="inspector-grid">
                        <div>
                          <h3 class="panel-title" style="margin-bottom:0.45rem;">Candidate Keys, Minimal Cover &amp; 3NF/BCNF Decomposition</h3>
                          <pre class="code-block">${escapeHtml(
                            JSON.stringify(
                              {
                                relation: state.normResult.relation,
                                highest_normal_form: state.normResult.highest_normal_form,
                                candidate_keys: state.normResult.candidate_keys,
                                minimal_cover: state.normResult.minimal_cover,
                                violations: state.normResult.violations,
                                synthesis_3nf: {
                                  tables: state.normResult.synthesis_3nf.tables,
                                  is_lossless: state.normResult.synthesis_3nf.is_lossless,
                                  chase_steps: state.normResult.synthesis_3nf.chase_steps,
                                },
                                decomposition_bcnf: {
                                  tables: state.normResult.decomposition_bcnf.tables,
                                  is_lossless: state.normResult.decomposition_bcnf.is_lossless,
                                  is_dependency_preserving:
                                    state.normResult.decomposition_bcnf.is_dependency_preserving,
                                  lost_dependencies:
                                    state.normResult.decomposition_bcnf.lost_dependencies,
                                },
                                lossy_comparison: state.normResult.lossy_comparison,
                                doctor: state.normResult.doctor,
                              },
                              null,
                              2
                            )
                          )}</pre>
                        </div>
                        <div>
                          <h3 class="panel-title" style="margin-bottom:0.45rem;">Generated ${state.normResult.dialect === "mssql" ? "SQL Server 2022" : "PostgreSQL 16"} Migration DDL (with FK Covering Indexes)</h3>
                          <pre class="code-block">${escapeHtml(state.normResult.synthesis_3nf.ddl)}</pre>
                        </div>
                      </div>`
                }
              </div>`
            : ""
        }

        ${
          state.inspectorTab === "architecture"
            ? `<div class="inspector-grid">
                <div>
                  <h3 class="panel-title" style="margin-bottom:0.45rem;">How SmplCache Evaluates Every Committed Write</h3>
                  <div class="code-block" style="line-height:1.65;">
1. <strong>Parse SQL Shape (AST Allowlist)</strong>
   Decompose admitted SELECT..FROM..[JOIN]..WHERE..GROUP BY into dependency set &amp; required log columns.
2. <strong>Dependency Intersection Check</strong>
   If modified columns are outside the query dependency set (e.g. <code>orders.notes</code>), emit <strong>KEEP</strong> (0 DB queries).
3. <strong>Evidence Completeness Check</strong>
   Verify required columns are present in both <code>old</code> and <code>new</code> row images (and foreign-key lookup rows are resident in memory).
4. <strong>In-Place Delta Repair or Fail-Closed Reread</strong>
   • Sufficient evidence → <strong>FIX IN PLACE</strong> by adding the difference to group sum &amp; count (0 DB queries).
   • Missing/evicted evidence → <strong>REREAD</strong>, withhold stale cache, and reread from the committed source snapshot.
5. <strong>Independent Native SQLite Verification</strong>
   Every step in this demo is checked against native SQLite integer <code>SUM(amount_cents)</code>.
                  </div>
                </div>
                <div>
                  <h3 class="panel-title" style="margin-bottom:0.45rem;">Scoped Engineering Claims &amp; Boundaries</h3>
                  <div class="code-block" style="line-height:1.55;">
<strong>1. What this demo supports:</strong>
${escapeHtml(run?.claim_hygiene.what_it_supports ?? "")}

<strong>2. What this demo does not support:</strong>
${escapeHtml(run?.claim_hygiene.what_it_does_not_support ?? "")}

<strong>3. Narrowest defensible claim:</strong>
${escapeHtml(run?.claim_hygiene.narrowest_defensible_claim ?? "")}

<strong>4. Next test needed:</strong>
${escapeHtml(run?.claim_hygiene.next_test_needed ?? "")}

<strong>Server Monotonic Timings (Separated):</strong>
• Seed &amp; Init: ${run?.timings_ms.seed_and_init_ms ?? 0} ms
• Policy Execution: ${run?.timings_ms.policy_execution_ms ?? 0} ms
• Oracle Verification Overhead: ${run?.timings_ms.oracle_verification_ms ?? 0} ms
• Note: ${escapeHtml(run?.timings_ms.workload_note ?? "")}
                  </div>
                </div>
              </div>
              <div style="margin-top:0.9rem;">
                <h3 class="panel-title" style="margin-bottom:0.45rem;">Architecture Choices for a Repeated SQL Result</h3>
                <p style="font-size:0.82rem; color:var(--text-secondary); margin:0.2rem 0 0.5rem;">
                  These are architectural patterns, not measured vendor benchmarks. Product behavior varies by query, configuration and deployment.
                </p>
                <div class="orders-table-wrap" tabindex="0" role="region" aria-label="Architecture comparison, scroll horizontally">
                  <table class="orders-table" aria-label="Architectural comparison matrix">
                    <thead>
                      <tr>
                        <th>Question</th>
                        <th>Application-Managed Cache-Aside</th>
                        <th>Native Materialized/Indexed Views</th>
                        <th>Streaming/Incremental Query Systems</th>
                        <th>SmplCache Today</th>
                      </tr>
                    </thead>
                    <tbody>
                      <tr>
                        <td><strong>Who decides when a result changes?</strong></td>
                        <td>Application invalidation and/or TTL policy</td>
                        <td>Database refresh/maintenance mechanism</td>
                        <td>Supported query dataflow/replication mechanism</td>
                        <td>Dependency/evidence checks for admitted shapes</td>
                      </tr>
                      <tr>
                        <td><strong>Can this result change incrementally?</strong></td>
                        <td>Possible with application-specific logic</td>
                        <td>Depends on database and view type</td>
                        <td>Yes for supported queries/configurations</td>
                        <td>Yes for supported aggregates/joins when evidence and state suffice</td>
                      </tr>
                      <tr>
                        <td><strong>What state is retained?</strong></td>
                        <td>Keys/values and application metadata</td>
                        <td>Database-managed structures</td>
                        <td>System-managed state; limits/eviction depend on product</td>
                        <td>Output groups plus auxiliary rows, indexes, tombstones and frequency metadata; auxiliary row cap is not a total RAM cap</td>
                      </tr>
                      <tr>
                        <td><strong>What happens if required change evidence is missing?</strong></td>
                        <td>Integration must define its policy</td>
                        <td>Database-specific</td>
                        <td>Source/product-specific</td>
                        <td>Refuse repair and invalidate; integration must withhold/rebuild at a consistent boundary</td>
                      </tr>
                      <tr>
                        <td><strong>Schema advice</strong></td>
                        <td>Separate tools or application work</td>
                        <td>Database tooling</td>
                        <td>Product-specific tooling</td>
                        <td>Declared-FD normalization, chase checks and advisory DDL</td>
                      </tr>
                      <tr>
                        <td><strong>Best evaluation</strong></td>
                        <td>Measure your app policy</td>
                        <td>Measure write/refresh cost and SQL coverage</td>
                        <td>Measure supported-query freshness/resource behavior</td>
                        <td>Replay the real workload, compare with source SQL, test refusal/recovery and memory</td>
                      </tr>
                    </tbody>
                  </table>
                </div>
              </div>`
            : ""
        }
      </section>

      <footer class="footer-section">
        <div>
          Anomalon · SmplCache Live · Proprietary (All Rights Reserved) · Numbers and query counts are for this demo only, not a benchmark ·
          <span class="commit-tag" title="Engine & App Git Revision">commit: ${escapeHtml(run?.engine_commit ?? "unavailable")}</span>
        </div>
        <div style="display:flex; gap:1rem; flex-wrap:wrap;">
          <a href="https://github.com/dbccpage/smplcache" target="_blank" rel="noopener noreferrer">Source</a>
          <a href="https://github.com/dbccpage/smplcache/blob/main/docs/reviews/pr7_review.md" target="_blank" rel="noopener noreferrer">PR #7 review</a>
          <a href="https://github.com/dbccpage/smplcache/blob/main/docs/mvp_smplcache_anomalon.md" target="_blank" rel="noopener noreferrer">MVP specification</a>
          <a href="/api/scenarios" target="_blank" rel="noopener noreferrer">/api/scenarios</a>
          <a href="/healthz" target="_blank" rel="noopener noreferrer">/healthz</a>
          <a href="https://anomalon.com/about/">About</a>
          <a href="https://anomalon.com/contact/">Contact</a>
        </div>
      </footer>
    </div>
  `;

  bindEvents();
}

function bindEvents(): void {
  document.getElementById("btn-run-demo")?.addEventListener("click", () => {
    if (state.isPlaying) {
      stopPlayback();
      renderApp();
    } else {
      startPlayback();
    }
  });

  document.getElementById("btn-step-next")?.addEventListener("click", () => {
    stopPlayback();
    if (state.run && state.currentStepIndex < state.run.boundaries.length) {
      state.currentStepIndex += 1;
      syncUrlParams();
      renderApp();
    }
  });

  document.getElementById("btn-prev")?.addEventListener("click", () => {
    stopPlayback();
    if (state.currentStepIndex > 0) {
      state.currentStepIndex -= 1;
      syncUrlParams();
      renderApp();
    }
  });

  document.getElementById("btn-next")?.addEventListener("click", () => {
    stopPlayback();
    if (state.run && state.currentStepIndex < state.run.boundaries.length) {
      state.currentStepIndex += 1;
      syncUrlParams();
      renderApp();
    }
  });

  document.getElementById("btn-reset")?.addEventListener("click", () => {
    stopPlayback();
    state.currentStepIndex = 0;
    syncUrlParams();
    renderApp();
  });

  document
    .getElementById("btn-remove-evidence")
    ?.addEventListener("click", () => {
      jumpToRemoveEvidence();
    });

  document.getElementById("btn-copy-record")?.addEventListener("click", () => {
    void copyCurrentRecord();
  });

  document.getElementById("btn-retry-norm")?.addEventListener("click", () => {
    void fetchNormalize();
  });

  document.getElementById("btn-inspect-sql")?.addEventListener("click", () => {
    state.inspectorTab = "sql";
    renderApp();
    document
      .getElementById("inspector-section")
      ?.scrollIntoView({ behavior: "smooth" });
  });

  document
    .getElementById("btn-download-json")
    ?.addEventListener("click", () => {
      downloadRunReport();
    });

  document.getElementById("btn-copy-replay")?.addEventListener("click", () => {
    void copyReplayLink();
  });

  document.querySelectorAll<HTMLElement>("[data-scenario]").forEach((btn) => {
    btn.addEventListener("click", () => {
      const target = btn.getAttribute("data-scenario") as ScenarioId | null;
      if (target && target !== state.scenarioId) {
        state.scenarioId = target;
        state.currentStepIndex = 1;
        void fetchInitialAndRun(false);
      }
    });
  });

  document.querySelectorAll<HTMLElement>("[data-step]").forEach((btn) => {
    btn.addEventListener("click", () => {
      stopPlayback();
      const s = Number(btn.getAttribute("data-step"));
      if (Number.isInteger(s)) {
        state.currentStepIndex = s;
        syncUrlParams();
        renderApp();
      }
    });
  });

  document.querySelectorAll<HTMLElement>("[data-inspector]").forEach((btn) => {
    btn.addEventListener("click", () => {
      const tab = btn.getAttribute("data-inspector") as
        | "certificate"
        | "sql"
        | "normalizer"
        | "architecture"
        | null;
      if (tab) {
        state.inspectorTab = tab;
        if (tab === "normalizer" && !state.normResult && !state.normLoading) {
          void fetchNormalize();
        } else {
          renderApp();
        }
      }
    });
  });

  const normPresetSel = document.getElementById(
    "select-norm-preset"
  ) as HTMLSelectElement | null;
  normPresetSel?.addEventListener("change", () => {
    const val = normPresetSel.value;
    if (val === "orders_2nf_lift" || val === "supplier_bcnf_split") {
      state.normPresetId = val;
      void fetchNormalize();
    }
  });

  const normDialectSel = document.getElementById(
    "select-norm-dialect"
  ) as HTMLSelectElement | null;
  normDialectSel?.addEventListener("change", () => {
    const val = normDialectSel.value;
    if (val === "postgres" || val === "mssql") {
      state.normDialect = val;
      void fetchNormalize();
    }
  });

  const sizeSel = document.getElementById(
    "select-dataset-size"
  ) as HTMLSelectElement | null;
  sizeSel?.addEventListener("change", () => {
    const val = Number(sizeSel.value);
    if ([100, 500, 1000, 2500].includes(val)) {
      state.datasetSize = val;
      void fetchInitialAndRun(true);
    }
  });

  const seedInput = document.getElementById(
    "input-seed"
  ) as HTMLInputElement | null;
  seedInput?.addEventListener("change", () => {
    const val = Math.max(1, Math.min(999999, Number(seedInput.value) || 42));
    state.seed = val;
    void fetchInitialAndRun(true);
  });

  const capSel = document.getElementById(
    "select-aux-cap"
  ) as HTMLSelectElement | null;
  capSel?.addEventListener("change", () => {
    const raw = capSel.value;
    state.auxMaxTotalRows = raw === "none" ? null : Number(raw);
    void fetchInitialAndRun(true);
  });
}

window.addEventListener("keydown", (ev) => {
  const tag = (ev.target as HTMLElement | null)?.tagName?.toLowerCase();
  if (tag === "input" || tag === "select" || tag === "textarea") return;
  if (ev.key === "ArrowRight") {
    ev.preventDefault();
    stopPlayback();
    if (state.run && state.currentStepIndex < state.run.boundaries.length) {
      state.currentStepIndex += 1;
      syncUrlParams();
      renderApp();
    }
  } else if (ev.key === "ArrowLeft") {
    ev.preventDefault();
    stopPlayback();
    if (state.currentStepIndex > 0) {
      state.currentStepIndex -= 1;
      syncUrlParams();
      renderApp();
    }
  }
});

parseUrlParams();
void fetchInitialAndRun(true);
