'use strict';
const $ = id => document.getElementById(id);
let snapshot = null, selected = 0, follow = true, pending = false;
const text = (tag, value, className) => { const el = document.createElement(tag); el.textContent = String(value); if (className) el.className = className; return el; };
function renderStep() {
  const report = snapshot?.report, steps = report?.steps ?? [];
  selected = Math.max(0, Math.min(selected, steps.length - 1));
  $('previous').disabled = selected === 0; $('next').disabled = selected >= steps.length - 1;
  $('download').disabled = !report;
  if (!steps.length) {
    $('step-title').textContent = report?.status === 'running' ? 'Running the database walkthrough' : 'Waiting for a recorded run';
    $('step-count').textContent = ''; $('timeline').replaceChildren();
    $('step').replaceChildren(text('p', report?.status === 'running' ? 'The hosted worker has not published a verified step yet.' : 'No walkthrough evidence is available for this run.'));
    return;
  }
  const step = steps[selected], view = $('step'); view.replaceChildren();
  $('step-title').textContent = step.title; $('step-count').textContent = `${selected + 1} / ${steps.length}`;
  view.append(text('span', step.decision ?? 'verified', `decision ${step.decision ?? ''}`));
  view.append(text('p', step.database + (step.capture ? ' · ' + step.capture : ''), 'facts'));
  if (step.sql) view.append(text('pre', step.sql));
  if (step.values) {
    const table = document.createElement('table'), head = document.createElement('tr');
    for (const title of ['Tenant', 'Cached answer', 'Independent SQL', 'Comparison']) head.append(text('th', title));
    const thead = document.createElement('thead'); thead.append(head); table.append(thead);
    const body = document.createElement('tbody');
    for (const value of step.values) { const row = document.createElement('tr'); for (const v of [value.tenant, value.cache, value.origin, value.matches ? 'Matches' : 'Mismatch']) row.append(text('td', v)); body.append(row); }
    table.append(body); view.append(table);
  }
  for (const [key, label] of Object.entries({cache_value:'Cached answer', cached_value:'Cached answer', origin_value:'Independent SQL', authorized_origin_value:'Explicit origin fallback', reason:'Reason', generation:'Generation', offset:'WAL boundary', oracle_queries:'Verification queries', fault:'Injected fault'})) {
    if (Object.hasOwn(step, key)) view.append(text('p', `${label}: ${step[key] === null ? 'withheld — no cached value served' : step[key]}`, 'facts'));
  }
  $('timeline').replaceChildren();
  steps.forEach((item, i) => { const li = document.createElement('li'), button = text('button', item.title); button.setAttribute('aria-current', String(i === selected)); button.onclick = () => { selected = i; follow = false; renderStep(); }; li.append(button); $('timeline').append(li); });
}
function render() {
  const s = snapshot, report = s?.report;
  $('state').textContent = s.live ? 'Hosted worker online' : `Worker ${s.state}`;
  $('state').className = 'badge' + (s.live ? ' live' : '');
  $('deadline').textContent = s.deadline && !s.deletionVerified ? `Session deadline ${new Date(s.deadline).toLocaleTimeString()}` : '';
  $('notice').textContent = s.error ?? (report ? `${s.live && s.reportMode === 'session' ? 'Current hosted session' : 'Saved evidence — not a live run'} · ${report.status} · ${new Date(report.started_at).toLocaleString()}` : 'No run yet. The presenter can start a disposable hosted lab.');
  $('start').disabled = pending || !s.deletionVerified && s.state !== 'offline';
  $('run').disabled = pending || !s.live || s.runPending;
  $('stop').disabled = pending || s.state === 'offline' || s.state === 'stopping';
  if (report) {
    $('pg-version').textContent = report.services?.postgres ?? 'PostgreSQL version not yet recorded';
    $('redis-version').textContent = report.services?.redis ? `Redis ${report.services.redis}` : 'Redis version not yet recorded';
    $('provenance').textContent = `Evidence ${report.run_id} · Source ${report.commit} · Amount ${report.amount} · ${report.status}`;
    if (follow) selected = Math.max(0, report.steps.length - 1);
  }
  renderStep();
}
async function refresh() {
  try {
    const response = await fetch('/api/hiring', {cache:'no-store'});
    if (!response.ok) throw new Error('Hosted lab status is unavailable. The SQL lab remains available.');
    snapshot = await response.json(); render();
  } catch (error) { $('state').textContent = 'Status unavailable'; $('state').className = 'badge'; $('notice').textContent = error.message; }
}
async function command(action) {
  if (pending) return;
  if (!$('key').value) { $('notice').textContent = 'Enter your presenter key first.'; $('key').focus(); return; }
  const amount = $('amount').value;
  if (!/^\d{1,5}(\.\d{1,2})?$/.test(amount) || Number(amount) > 10000) { $('notice').textContent = 'Use an amount from 0 to 10000 with at most two decimal places.'; return; }
  pending = true; if (snapshot) render();
  try {
    const id = action === 'start' ? Array.from(crypto.getRandomValues(new Uint8Array(8)), n => n.toString(16).padStart(2,'0')).join('') : snapshot?.id;
    const response = await fetch('/api/hiring', {method:'POST', headers:{'Content-Type':'application/json', Authorization:`Bearer ${$('key').value}`}, body:JSON.stringify({action,id,amount})});
    if (!response.ok) throw new Error(response.status === 401 ? 'Presenter key was not accepted.' : 'Command was not accepted. The worker may be busy or unavailable.');
    $('notice').textContent = action === 'start' ? 'Starting hosted databases. Setup takes several minutes; this page can stay open.' : 'Command accepted. Waiting for the hosted worker.';
    follow = true;
  } catch (error) { $('notice').textContent = error.message; }
  finally { pending = false; }
}
$('refresh').onclick = refresh;
for (const action of ['start','run','stop']) $(action).onclick = () => command(action);
$('forget').onclick = () => { $('key').value = ''; $('notice').textContent = 'Presenter key cleared from this tab.'; };
$('previous').onclick = () => { selected--; follow = false; renderStep(); };
$('next').onclick = () => { selected++; follow = false; renderStep(); };
$('latest').onclick = () => { follow = true; render(); };
$('download').onclick = () => {
  if (!snapshot?.report) return;
  const url = URL.createObjectURL(new Blob([JSON.stringify(snapshot.report,null,2)], {type:'application/json'}));
  const link = document.createElement('a'); link.href = url; link.download = `smplcache-${snapshot.report.run_id}.json`; link.click(); URL.revokeObjectURL(url);
};
refresh(); setInterval(() => { if (!document.hidden && !pending) refresh(); }, 15000);
