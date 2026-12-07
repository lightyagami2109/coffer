// The inspector: one file, chunk by chunk, with where every copy lives.

import { api, ask, bytes, copyText, html, icon, mount, num, objectPath, plural, toast, when } from './lib.js';

let open = null; // { panel, scrim, trigger, onKey }

export function closeInspector() {
  if (!open) return;
  const { panel, scrim, trigger, onKey } = open;
  open = null;
  document.removeEventListener('keydown', onKey, true);
  panel.remove();
  scrim.remove();
  if (trigger?.isConnected) trigger.focus();
}

const LABEL = { ok: 'copy stored', missing: 'copy missing', down: 'node offline' };

export async function openInspector(bucket, key, trigger, { onDeleted } = {}) {
  closeInspector();
  const name = key.split('/').pop();
  const scrim = document.createElement('div');
  scrim.className = 'scrim';
  const panel = document.createElement('aside');
  panel.className = 'inspector';
  panel.setAttribute('role', 'dialog');
  panel.setAttribute('aria-modal', 'true');
  panel.setAttribute('aria-labelledby', 'inspector-title');
  document.body.append(scrim, panel);

  const onKey = (e) => {
    if (e.key === 'Escape' && !document.querySelector('dialog[open]')) { e.preventDefault(); closeInspector(); }
    if (e.key === 'Tab') trapFocus(panel, e);
  };
  document.addEventListener('keydown', onKey, true);
  open = { panel, scrim, trigger, onKey };
  scrim.onclick = closeInspector;

  mount(panel, html`
    ${header(name, bucket, key)}
    <div class="inspector-body"><div class="skeleton sk-block"></div></div>`);
  panel.querySelector('[data-action="close"]').focus();

  let o;
  try {
    o = await api.object(bucket, key);
  } catch (e) {
    if (open?.panel !== panel) return;
    mount(panel, html`${header(name, bucket, key)}<div class="inspector-body"><div class="banner" role="alert">${icon('alert')}<span>${e.message}</span></div></div>`);
    wire(panel, bucket, key, onDeleted);
    return;
  }
  if (open?.panel !== panel) return; // closed while loading

  mount(panel, html`
    ${header(name, bucket, key)}
    <div class="inspector-body">
      ${preview(o, bucket, key, name)}
      <dl class="kv">
        <dt>Size</dt><dd>${bytes(o.size)}${o.size >= 1024 ? html` <span class="faint">(${num(o.size)} bytes)</span>` : ''}</dd>
        <dt>Type</dt><dd>${o.content_type}</dd>
        <dt>Modified</dt><dd>${when(o.modified)}</dd>
        <dt>ETag</dt><dd class="mono">${o.etag}</dd>
      </dl>
      <section aria-labelledby="map-title">
        <h3 class="section-title" id="map-title">Where the copies live</h3>
        <p class="map-summary small">${summary(o)}</p>
        ${o.chunks.length ? map(o) : ''}
        ${o.chunks.length ? html`<div class="legend" aria-hidden="true">
          <span><i class="cell cell-ok"></i>Copy stored</span>
          <span><i class="cell cell-missing"></i>Missing</span>
          <span><i class="cell cell-down"></i>On an offline node</span>
        </div>` : ''}
      </section>
    </div>
    <footer class="inspector-foot">
      <a class="btn btn-primary" href="${api.downloadURL(bucket, key)}" download>${icon('download')}Download</a>
      <button class="btn" type="button" data-action="copy-uri">${icon('copy')}Copy S3 URI</button>
      <button class="btn btn-quiet" type="button" data-action="delete">${icon('trash')}Delete</button>
    </footer>`);
  wire(panel, bucket, key, onDeleted);
  panel.querySelector('[data-action="close"]').focus();
  loadText(panel, o, bucket, key);

  // The one orchestrated moment: the boxes fill in, chunk by chunk.
  const grid = panel.querySelector('.revealing');
  if (grid) requestAnimationFrame(() => requestAnimationFrame(() => grid.classList.remove('revealing')));
}

function header(name, bucket, key) {
  return html`
    <header class="inspector-head">
      <div class="grow">
        <h2 class="title" id="inspector-title">${name}</h2>
        <p class="path mono">s3://${bucket}/${key}</p>
      </div>
      <button class="btn btn-quiet btn-icon" type="button" data-action="close" aria-label="Close">${icon('close')}</button>
    </header>`;
}

function wire(panel, bucket, key, onDeleted) {
  panel.onclick = async (e) => {
    const t = e.target.closest('[data-action]');
    if (!t) return;
    if (t.dataset.action === 'close') closeInspector();
    if (t.dataset.action === 'copy-uri') copyText(`s3://${bucket}/${key}`, 'the S3 URI');
    if (t.dataset.action === 'delete') {
      const name = key.split('/').pop();
      const ok = await ask({
        title: `Delete ${name}?`,
        body: html`<p>Chunks no other file uses are removed from the nodes at the next repair. This can't be undone.</p>`,
        confirm: 'Delete',
        danger: true,
        onConfirm: () => api.deleteObject(bucket, key),
      });
      if (ok) {
        toast(`Deleted ${name}`);
        closeInspector();
        onDeleted?.();
      }
    }
  };
}

function preview(o, bucket, key, name) {
  const src = objectPath(bucket, key);
  if (o.content_type.startsWith('image/') && o.size <= 25 << 20) {
    return html`<div class="preview"><img src="${src}" alt="Preview of ${name}"></div>`;
  }
  if (o.content_type.startsWith('video/') && o.size <= 300 << 20) {
    return html`<div class="preview"><video src="${src}" controls preload="metadata"></video></div>`;
  }
  if (isText(o) && o.size > 0) {
    return html`<div class="preview"><pre data-role="text">Loading…</pre></div>`;
  }
  return '';
}

const isText = (o) => o.content_type.startsWith('text/') || /json|xml|javascript|yaml|csv/.test(o.content_type) ||
  /\.(txt|md|csv|log|json|ya?ml|go|js|ts|py|sh)$/i.test(o.key);

async function loadText(panel, o, bucket, key) {
  const pre = panel.querySelector('[data-role="text"]');
  if (!pre) return;
  try {
    const res = await fetch(objectPath(bucket, key), { headers: { Range: 'bytes=0-8191' } });
    const text = await res.text();
    pre.textContent = text + (o.size > 8192 ? '\n…' : '');
  } catch {
    pre.textContent = "Couldn't load a preview.";
  }
}

function summary(o) {
  const n = o.chunks.length;
  if (!n) return 'This file is empty, so there is nothing to store.';
  let missing = 0;
  let down = 0;
  for (const c of o.chunks) for (const s of c.copies) { if (s === 'missing') missing++; if (s === 'down') down++; }
  const R = o.replicas;
  const base = `${plural(n, 'chunk', 'chunks')} of up to ${bytes(o.chunk_size)}, each meant to be on ${R} nodes.`;
  const wanted = n * R;
  const extra = [];
  if (missing && missing <= wanted) extra.push(`${plural(missing, 'copy is', 'copies are')} missing; repair puts ${missing === 1 ? 'it' : 'them'} back.`);
  if (down) extra.push(`${plural(down, 'copy is', 'copies are')} on an offline node.`);
  return [base, ...extra].join(' ');
}

function map(o) {
  const nodes = o.nodes.map((u, i) => ({ label: `Node ${i + 1}`, up: o.nodes_up[i], host: hostOf(u) }));
  if (o.chunks.length <= 24) {
    return html`
      <div class="map revealing" data-nodes="${nodes.length}" role="table" aria-label="Chunks and their copies">
        <div class="map-row map-head" role="row">
          <span role="columnheader">Chunk</span><span role="columnheader">Fingerprint</span><span class="size" role="columnheader">Size</span>
          ${nodes.map((n) => html`<span class="map-node ${n.up ? '' : 'is-down'}" role="columnheader">${n.label}<small>${n.up ? n.host : 'offline'}</small></span>`)}
        </div>
        ${o.chunks.map((c) => html`
          <div class="map-row" role="row">
            <span class="faint" role="cell">${c.index + 1}</span>
            <span class="hash" role="cell" title="SHA-256 ${c.hash}">${c.hash.slice(0, 20)}</span>
            <span class="size" role="cell">${bytes(c.size)}</span>
            ${c.copies.map((s, j) => html`<span class="cell cell-${s}" role="cell" data-i="${c.index * nodes.length + j}" aria-label="${nodes[j].label}: ${LABEL[s]}"></span>`)}
          </div>`)}
      </div>`;
  }
  // Big files: one strip per node, one box per chunk, in file order.
  const n = o.chunks.length;
  return html`
    <div class="strips revealing" role="list" aria-label="${plural(n, 'chunk', 'chunks')} by node">
      ${nodes.map((nd, j) => {
        const ok = o.chunks.filter((c) => c.copies[j] === 'ok').length;
        return html`
          <div class="strip" role="listitem" aria-label="${nd.label}: ${ok} of ${n} chunks stored">
            <span class="strip-label ${nd.up ? '' : 'is-down'}">${nd.label}<small>${nd.up ? nd.host : 'offline'}</small></span>
            <span class="strip-cells">${o.chunks.map((c) => html`<span class="cell cell-${c.copies[j]}" data-i="${Math.round((c.index * 50) / n) + j * 4}" title="Chunk ${c.index + 1}: ${LABEL[c.copies[j]]}"></span>`)}</span>
            <span class="strip-count">${ok} of ${n}</span>
          </div>`;
      })}
    </div>`;
}

// The node's port is enough to tell nodes on one machine apart.
function hostOf(url) {
  try {
    const u = new URL(url);
    return ['localhost', '127.0.0.1', '[::1]'].includes(u.hostname) ? `:${u.port}` : u.host;
  } catch { return url; }
}

function trapFocus(panel, e) {
  const items = [...panel.querySelectorAll('a[href], button:not([disabled]), video, [tabindex]:not([tabindex="-1"])')];
  if (!items.length) return;
  const first = items[0];
  const last = items[items.length - 1];
  if (e.shiftKey && document.activeElement === first) { e.preventDefault(); last.focus(); }
  else if (!e.shiftKey && document.activeElement === last) { e.preventDefault(); first.focus(); }
  else if (!panel.contains(document.activeElement)) { e.preventDefault(); first.focus(); }
}
