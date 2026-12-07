// Overview: the system's health in one sentence, each node as a drawer of
// deposit boxes, the numbers that matter, and live traffic.

import { api, bytes, every, ago, html, icon, mount, num, plural, rate } from './lib.js';
import { runRepair, repairClause } from './repairs.js';

const BOXES = 32; // each node's drawer: one box per 1/32 of its limit

export function render(main) {
  let alive = true;
  let timers = [];
  let lastOK = 0; // when the gateway last answered

  mount(main, html`
    <div class="view">
      <section class="hero" data-role="hero">
        <div data-role="hero-text" aria-live="polite">
          <div class="skeleton sk-title"></div>
          <div class="skeleton sk-line"></div>
        </div>
        <div class="hero-actions">
          <a class="btn" href="#/files">${icon('folder')}Browse files</a>
          <button class="btn btn-primary" type="button" data-role="repair">${icon('repair')}Run repair now</button>
        </div>
      </section>
      <div data-role="banner"></div>
      <section class="vault-wrap" data-role="nodes" aria-labelledby="nodes-title">
        <h2 class="sr-only" id="nodes-title">Storage nodes</h2>
        <div class="vault" data-role="vault">
          ${[0, 1, 2].map(() => html`<div class="panel skeleton sk-block"></div>`)}
        </div>
      </section>
      <section class="panel facts-wrap" data-role="totals-panel" aria-label="Totals"><dl class="facts" data-role="facts"></dl></section>
      <section class="panel" data-role="traffic" aria-labelledby="traffic-title">
        <div class="panel-head">
          <h2 class="section-title" id="traffic-title">Traffic in the last 2 minutes</h2>
          <div class="traffic-legend" data-role="legend"></div>
        </div>
        <div class="panel-body">
          <div class="chart-box">
            <span class="chart-y top" data-role="y-top"></span>
            <span class="chart-y bottom" aria-hidden="true">0</span>
            <svg class="chart" data-role="chart" viewBox="0 0 600 150" preserveAspectRatio="none" role="img" aria-label="Upload and download speed over the last two minutes"></svg>
            <p class="chart-idle" data-role="idle" hidden>No uploads or downloads in the last 2 minutes.</p>
          </div>
          <div class="chart-x" aria-hidden="true"><span>2 min ago</span><span>now</span></div>
          <p class="totals" data-role="totals"></p>
        </div>
      </section>
    </div>`);

  const $ = (role) => main.querySelector(`[data-role="${role}"]`);

  // stale marks everything below the headline as old news (or not).
  const stale = (on) => ['nodes', 'totals-panel', 'traffic'].forEach((r) => $(r).classList.toggle('is-stale', on));

  async function loadStatus() {
    try {
      const st = await api.status();
      if (!alive) return;
      lastOK = Date.now();
      stale(false);
      mount($('banner'), '');
      drawHero($('hero'), $('hero-text'), st);
      const vault = $('vault');
      vault.dataset.cols = columns(st.nodes.length);
      mount(vault, html`${st.nodes.map((n, i) => drawer(n, i))}`);
      vault.style.setProperty('--cols', vault.dataset.cols);
      mount($('facts'), facts(st));
    } catch (e) {
      if (!alive) return;
      if (e.status === 0) {
        // The gateway is gone: say so, and keep the last figures only as
        // a faded record, so nothing old passes for current.
        drawUnreachable($('hero'), $('hero-text'), lastOK);
        if (lastOK) stale(true);
        mount($('banner'), '');
      } else {
        mount($('banner'), html`<div class="banner" role="alert">${icon('alert')}<span>${e.message}</span></div>`);
      }
    }
  }

  async function loadMetrics() {
    try {
      const m = await api.metrics();
      if (!alive) return;
      drawTraffic(main, m);
    } catch { /* the headline already explains */ }
  }

  $('repair').onclick = (e) => runRepair(e.currentTarget, loadStatus);

  const poll = (fn, ms) => {
    fn();
    timers.push(setInterval(() => { if (!document.hidden) fn(); }, ms));
  };
  poll(loadStatus, 5000);
  poll(loadMetrics, 2000);

  return () => {
    alive = false;
    timers.forEach(clearInterval);
    timers = [];
  };
}

// ---------- the headline ----------

const nodeName = (i) => `Node ${i + 1}`;

function headline(st) {
  const total = st.nodes.length;
  const down = st.nodes.map((n, i) => (n.up ? null : nodeName(i))).filter(Boolean);
  const R = st.replicas;

  if (st.nodes_up === 0) {
    return { warn: true, title: "Coffer can't reach any storage node.", sub: "Files can't be read or written until a node is back online." };
  }
  if (st.unavailable_chunks > 0) {
    const n = st.unavailable_chunks;
    return {
      warn: true,
      title: `${plural(n, 'chunk has', 'chunks have')} no reachable copy.`,
      sub: `Files that use ${n === 1 ? 'it' : 'them'} can't be downloaded until ${down.join(' or ') || 'the node holding them'} is back online.`,
    };
  }
  if (down.length) {
    const short = st.under_replicated_chunks;
    return {
      warn: true,
      title: `${down.join(' and ')} ${down.length === 1 ? 'is' : 'are'} offline. Every file is still readable.`,
      sub: short
        ? `${plural(short, 'chunk is', 'chunks are')} down to fewer than ${R} copies. Repair restores them when the node returns.`
        : 'No file depended on it.',
    };
  }
  if (st.under_replicated_chunks > 0) {
    const n = st.under_replicated_chunks;
    return {
      warn: true,
      title: `${plural(n, 'chunk is', 'chunks are')} short of a copy.`,
      sub: `Repair runs ${every(st.repair_every) || 'on a schedule'} and will restore ${n === 1 ? 'it' : 'them'}. Run it now to fix ${n === 1 ? 'it' : 'them'} right away.`,
    };
  }
  if (st.objects === 0) {
    return {
      warn: false,
      title: 'Your coffer is empty.',
      sub: html`All ${total} nodes are online and ready. Upload files in Files, or point any S3 tool at <code>${location.origin}</code>.`,
    };
  }
  return {
    warn: false,
    title: `Every chunk has all ${R} copies.`,
    sub: `${plural(st.objects, 'file', 'files')} in ${plural(st.buckets, 'bucket', 'buckets')}, ${bytes(st.logical_bytes)} in total. All ${total} nodes are online.`,
  };
}

function drawUnreachable(hero, el, lastOK) {
  hero.classList.add('is-warn');
  mount(el, html`
    <h1 class="title">Coffer isn't answering.</h1>
    <p class="lede hero-sub">The console can't reach the gateway at <code>${location.origin}</code>. If you stopped it, start it again with <code>./coffer dev</code>. This page reconnects by itself.</p>
    <p class="small faint hero-sub">${lastOK ? `The figures below are from ${ago(new Date(lastOK).toISOString())}.` : 'Trying again every few seconds.'}</p>`);
}

function drawHero(hero, el, st) {
  const h = headline(st);
  hero.classList.toggle('is-warn', h.warn);
  const last = st.last_repair;
  const repairLine = st.repair_every
    ? `Repair runs ${every(st.repair_every)}.` + (last ? ` The last recorded round, ${ago(last.at)}, ${repairClause(last)}.` : '')
    : 'Automatic repair is off.';
  mount(el, html`
    <h1 class="title">${h.title}</h1>
    <p class="lede hero-sub">${h.sub}</p>
    <p class="small faint hero-sub">${repairLine}</p>`);
}

// ---------- nodes ----------

// columns keeps nodes in even rows: 3 in a row, 4 in a row, 5 as 3 + 2.
function columns(n) {
  if (n <= 4) return n;
  return Math.ceil(n / Math.ceil(n / 4));
}

function hostOf(url) {
  try { return new URL(url).host; } catch { return url; }
}

function drawer(n, i) {
  const cap = n.limit > 0 ? n.limit : n.used + n.free;
  const filled = n.up && cap > 0 ? Math.min(BOXES, Math.ceil((n.used / cap) * BOXES)) : 0;
  const boxes = Array.from({ length: BOXES }, (_, k) => html`<span class="box ${k < filled ? 'on' : ''}"></span>`);
  return html`
    <article class="panel drawer-node ${n.up ? '' : 'is-down'}" aria-labelledby="node-${i}">
      <div class="node-head">
        <div>
          <h3 class="node-name" id="node-${i}">${nodeName(i)}</h3>
          <div class="node-url">${hostOf(n.url)}</div>
        </div>
        <span class="pill ${n.up ? 'pill-ok' : 'pill-bad'}">${n.up ? 'Online' : 'Offline'}</span>
      </div>
      <div class="boxes" role="img" aria-label="${n.up ? `${bytes(n.used)} of ${bytes(cap)} used` : 'Offline'}">${boxes}</div>
      ${n.up
        ? html`<dl class="node-facts">
            <dt>Used</dt><dd>${bytes(n.used)} of ${bytes(cap)}</dd>
            <dt>Chunks</dt><dd>${num(n.chunks)}</dd>
            <dt>Drive free</dt><dd>${bytes(n.free)}</dd>
            <dt>Always keeps free</dt><dd>${n.min_free ? bytes(n.min_free) : 'No guard'}</dd>
          </dl>`
        : html`<p class="small muted">Coffer can't reach this node. Its copies count again as soon as it answers.</p>`}
    </article>`;
}

// ---------- totals ----------

function facts(st) {
  // Savings can only be measured when every node can be asked what it holds.
  const allUp = st.nodes_up === st.nodes.length;
  const saved = Math.max(0, st.logical_bytes * st.replicas - st.physical_bytes);
  const savedText = !allUp ? '—' : saved >= 1024 ? bytes(saved) : 'None yet';
  const savedNote = allUp ? 'identical chunks are stored once' : 'measured when every node is online';
  return html`
    <div class="fact"><dt>Files</dt><dd>${num(st.objects)}</dd><dd class="note">in ${plural(st.buckets, 'bucket', 'buckets')}</dd></div>
    <div class="fact"><dt>Stored</dt><dd>${bytes(st.logical_bytes)}</dd><dd class="note">${plural(st.chunks, 'chunk', 'chunks')} of up to ${bytes(st.chunk_size)}</dd></div>
    <div class="fact"><dt>On disk</dt><dd>${bytes(st.physical_bytes)}</dd><dd class="note">${allUp ? `${st.replicas} copies of every chunk` : 'on the nodes that are online'}</dd></div>
    <div class="fact"><dt>Saved by deduplication</dt><dd>${savedText}</dd><dd class="note">${savedNote}</dd></div>`;
}

// ---------- traffic ----------

// The gateway keeps the last 2 minutes in 2-second slots, so the chart is
// full as soon as the page opens.
function drawTraffic(root, m) {
  const $ = (role) => root.querySelector(`[data-role="${role}"]`);
  const samples = m.recent || [];
  const W = 600;
  const H = 150;
  const n = samples.length;
  const peak = Math.max(0, ...samples.map((s) => Math.max(s.in, s.out)));
  const top = niceTop(peak);
  const x = (i) => (n > 1 ? (i / (n - 1)) * W : W);
  const y = (v) => H - 1 - (v / top) * (H - 6);
  const line = (key) => samples.map((s, i) => `${i ? 'L' : 'M'}${x(i).toFixed(1)} ${y(s[key]).toFixed(1)}`).join(' ');

  let body = `<line class="base" x1="0" x2="${W}" y1="${H - 0.5}" y2="${H - 0.5}" vector-effect="non-scaling-stroke"/>`;
  if (peak > 0 && n > 1) {
    // gridlines at the top of the scale and halfway
    body += [0, 0.5].map((f) => `<line class="grid" x1="0" x2="${W}" y1="${(5 + (H - 6) * f).toFixed(1)}" y2="${(5 + (H - 6) * f).toFixed(1)}" vector-effect="non-scaling-stroke"/>`).join('');
    const inLine = line('in');
    body += `<path class="area-in" d="${inLine} L${W} ${H} L0 ${H} Z"/>`;
    body += `<path class="line-out" d="${line('out')}" vector-effect="non-scaling-stroke"/>`;
    body += `<path class="line-in" d="${inLine}" vector-effect="non-scaling-stroke"/>`;
  }
  $('chart').innerHTML = body; // built only from numbers above
  $('idle').hidden = peak > 0;
  mount($('y-top'), peak > 0 ? rate(top) : '');

  const cur = samples[n - 1] || { in: 0, out: 0 };
  mount($('legend'), html`
    <span><i class="swatch swatch-in"></i>Uploads <b>${rate(cur.in)}</b></span>
    <span><i class="swatch swatch-out"></i>Downloads <b>${rate(cur.out)}</b></span>
    <span>Peak <b>${rate(peak)}</b></span>`);
  const up = m.uptime_seconds < 3600 ? `${Math.max(1, Math.round(m.uptime_seconds / 60))} min` : `${(m.uptime_seconds / 3600).toFixed(1)} h`;
  mount($('totals'), html`Since the gateway started ${up} ago: ${bytes(m.bytes_in)} received, ${bytes(m.bytes_out)} sent, ${plural(m.requests, 'request', 'requests')}, ${plural(m.errors, 'error', 'errors')}.`);
}

// niceTop rounds the chart's top up to a round number in the peak's unit,
// so the scale label reads cleanly ("200 MB/s", not "187 MB/s").
function niceTop(peak) {
  if (peak <= 0) return 1024;
  const units = [1, 1024, 1024 ** 2, 1024 ** 3];
  const unit = units.filter((u) => peak >= u).pop();
  const v = peak / unit;
  const pow = 10 ** Math.floor(Math.log10(v));
  const step = [1, 1.5, 2, 3, 5, 7.5, 10].find((f) => f * pow >= v * 1.08) * pow;
  return step * unit;
}
