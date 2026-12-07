// Repairs: what every repair round found and fixed.

import { api, ago, capital, every, html, icon, joinWords, mount, plural, toast, when } from './lib.js';

// repairClause says what a round did, as a clause: "made 5 new copies".
export function repairClause(r) {
  const did = [];
  if (r.copies_made) did.push(`made ${plural(r.copies_made, 'new copy', 'new copies')}`);
  if (r.garbage_deleted) did.push(`removed ${plural(r.garbage_deleted, 'unused copy', 'unused copies')}`);
  if (r.copies_found) did.push(`found ${plural(r.copies_found, 'unlisted copy', 'unlisted copies')}`);
  if (did.length) return joinWords(did);
  return `checked ${plural(r.chunks_checked, 'chunk', 'chunks')} and found nothing to fix`;
}

export const repairSentence = (r) => capital(repairClause(r)) + '.';

export async function runRepair(button, after) {
  const label = button.innerHTML;
  button.disabled = true;
  button.textContent = 'Repairing…';
  try {
    const rep = await api.repair();
    toast(repairSentence(rep));
    await after?.(rep);
  } catch (e) {
    toast(e.message, 'error');
  } finally {
    button.disabled = false;
    button.innerHTML = label;
  }
}

export function render(main) {
  let alive = true;
  let names = {};
  mount(main, html`
    <div class="view">
      <div class="head-row">
        <div>
          <h1 class="title">Repairs</h1>
          <p class="lede" data-role="lede">Coffer checks every node on a schedule, puts back copies that went missing, and removes copies no file uses.</p>
        </div>
        <button class="btn btn-primary" type="button" data-role="repair">${icon('repair')}Run repair now</button>
      </div>
      <section class="panel" data-role="list" aria-live="polite"><div class="skeleton sk-block"></div></section>
    </div>`);
  const list = main.querySelector('[data-role="list"]');

  async function load() {
    try {
      const [reps, st] = await Promise.all([api.repairs(), api.status()]);
      if (!alive) return;
      names = Object.fromEntries(st.nodes.map((n, i) => [n.url, `Node ${i + 1}`]));
      if (st.repair_every) {
        mount(main.querySelector('[data-role="lede"]'), `Coffer checks every node ${every(st.repair_every)}, puts back copies that went missing, and removes copies no file uses. Rounds that change nothing aren't listed.`);
      }
      draw(reps);
    } catch (e) {
      if (alive) mount(list, html`<div class="banner" role="alert">${icon('alert')}<span>${e.message}</span></div>`);
    }
  }

  function draw(reps) {
    if (!reps.length) {
      mount(list, html`<div class="empty">${icon('repair')}<h2 class="section-title">Nothing has needed repair yet</h2><p>Rounds that fix something, and any you run yourself, appear here.</p></div>`);
      return;
    }
    mount(list, html`<ol class="timeline" role="list">${reps.map(event)}</ol>`);
  }

  function event(r) {
    const bad = (r.lost?.length || 0) > 0;
    const meta = [`Checked ${plural(r.chunks_checked, 'chunk', 'chunks')}`, `Took ${r.took}`];
    if (r.copies_missing) meta.push(`Noticed ${plural(r.copies_missing, 'lost copy', 'lost copies')}`);
    if (r.nodes_down?.length) meta.push(`Offline: ${joinWords(r.nodes_down.map((u) => names[u] || u))}`);
    if (r.still_under_replicated) meta.push(`${plural(r.still_under_replicated, 'chunk', 'chunks')} still short of a copy`);
    if (r.unavailable?.length) meta.push(`${plural(r.unavailable.length, 'chunk', 'chunks')} only on offline nodes`);
    if (r.gc_skipped) meta.push('Cleanup waited for uploads to finish');
    const sentence = bad
      ? `${plural(r.lost.length, 'chunk has', 'chunks have')} no copy anywhere. Files using ${r.lost.length === 1 ? 'it' : 'them'} can't be recovered.`
      : repairSentence(r);
    return html`
      <li class="event ${bad ? 'is-bad' : ''}">
        <div>
          <time datetime="${r.at}">${ago(r.at)}</time>
          <div class="when-sub">${when(r.at)}</div>
          <div class="when-sub">${r.trigger === 'manual' ? 'Run by you' : 'Scheduled'}</div>
        </div>
        <div class="event-what">
          <p class="event-sentence">${sentence}</p>
          <div class="event-meta">${meta.map((m) => html`<span>${m}</span>`)}</div>
        </div>
      </li>`;
  }

  main.querySelector('[data-role="repair"]').onclick = (e) => runRepair(e.currentTarget, load);
  load();
  const timer = setInterval(() => { if (!document.hidden) load(); }, 10000);
  return () => { alive = false; clearInterval(timer); };
}
