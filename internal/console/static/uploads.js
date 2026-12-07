// The upload tray: three uploads at a time, with progress, speed, and cancel.

import { api, bytes, html, icon, mount, plural, rate, toast } from './lib.js';

const tray = document.getElementById('tray');
const MAX_ACTIVE = 3;
let items = [];
const queue = [];
let active = 0;
let seq = 0;
let hideTimer = 0;

export const uploads = {
  // add queues files; each entry is { file, path } where path may contain
  // folders (from a dropped folder).
  add(bucket, prefix, entries) {
    clearTimeout(hideTimer);
    const batch = entries.map(({ file, path }) => (
      { id: ++seq, bucket, key: prefix + path, name: path, size: file.size, file, loaded: 0, state: 'waiting', started: 0, cancel: null, error: '' }));
    items.push(...batch);
    draw();
    // Check the space first, so a file that can't fit fails at once with
    // a clear reason instead of after most of it was sent.
    roomLeft().then((room) => {
      let planned = 0;
      let refused = 0;
      for (const item of batch) {
        if (item.state !== 'waiting') continue; // canceled meanwhile
        if (room !== null && planned + item.size > room) {
          item.state = 'error';
          item.file = null;
          item.error = `Not enough space: this file is ${bytes(item.size)}, and the nodes can take about ${bytes(Math.max(0, room - planned))} more.`;
          refused++;
          continue;
        }
        planned += item.size;
        queue.push(item);
      }
      if (refused) toast(`${plural(refused, "file doesn't", "files don't")} fit in the space left on the nodes.`, 'error');
      draw();
      pump();
      settle();
    });
  },
};

// roomLeft is how much more Coffer can take right now, or null if it can't
// tell. An upload is accepted once write_quorum nodes hold a copy, so the
// node with the quorum-th most room decides. (Deduplication can make a
// file need less space than its size; this check doesn't count on it.)
async function roomLeft() {
  let st;
  try { st = await api.status(); } catch { return null; }
  const room = st.nodes.filter((n) => n.up).map((n) => {
    const byLimit = n.limit > 0 ? n.limit - n.used : Infinity;
    const byDisk = n.free - (n.min_free || 0);
    return Math.max(0, Math.min(byLimit, byDisk));
  }).sort((a, b) => b - a);
  const q = Math.min(st.write_quorum, room.length);
  return q ? room[q - 1] : 0;
}

function pump() {
  while (active < MAX_ACTIVE && queue.length) start(queue.shift());
}

function start(item) {
  active++;
  item.state = 'uploading';
  item.started = performance.now();
  const { done, cancel } = api.upload(item.bucket, item.key, item.file, (loaded) => {
    item.loaded = loaded;
    progress(item);
  });
  item.cancel = cancel;
  draw();
  done
    .then(() => {
      item.state = 'done';
      item.loaded = item.size;
      window.dispatchEvent(new CustomEvent('coffer:uploaded', { detail: { bucket: item.bucket, key: item.key } }));
    })
    .catch((e) => {
      item.state = e.code === 'Aborted' ? 'canceled' : 'error';
      item.error = e.message;
      if (item.state === 'error') toast(`${item.name}: ${e.message}`, 'error');
    })
    .finally(() => {
      active--;
      item.file = null;
      draw();
      pump();
      settle();
    });
}

function cancelItem(id) {
  const item = items.find((i) => i.id === id);
  if (!item) return;
  if (item.state === 'waiting') {
    const at = queue.indexOf(item);
    if (at >= 0) queue.splice(at, 1);
    item.state = 'canceled';
    item.file = null;
    draw();
    settle();
  } else if (item.state === 'uploading') {
    item.cancel();
  }
}

// settle hides the tray a few seconds after everything finished cleanly.
function settle() {
  if (items.some((i) => i.state === 'waiting' || i.state === 'uploading')) return;
  if (items.some((i) => i.state === 'error')) return; // leave errors visible
  hideTimer = setTimeout(() => { items = []; draw(); }, 5000);
}

function meta(item) {
  switch (item.state) {
    case 'waiting': return `Waiting, ${bytes(item.size)}`;
    case 'uploading': {
      const secs = (performance.now() - item.started) / 1000;
      return `${bytes(item.loaded)} of ${bytes(item.size)}, ${rate(secs > 0.2 ? item.loaded / secs : 0)}`;
    }
    case 'done': return `Uploaded to ${item.bucket}`;
    case 'canceled': return 'Canceled';
    default: return item.error;
  }
}

const pct = (item) => (item.state === 'done' ? 100 : item.size ? Math.round((item.loaded / item.size) * 100) : 0);

function draw() {
  if (!items.length) { tray.hidden = true; return; }
  tray.hidden = false;
  const running = items.filter((i) => i.state === 'waiting' || i.state === 'uploading').length;
  const failed = items.filter((i) => i.state === 'error').length;
  const done = items.filter((i) => i.state === 'done').length;
  const head = running
    ? `Uploading ${plural(running, 'file', 'files')}`
    : failed
      ? (done ? `${done} uploaded, ${failed} failed` : `${plural(failed, 'upload', 'uploads')} failed`)
      : `Uploaded ${plural(done, 'file', 'files')}`;
  mount(tray, html`
    <div class="tray-head">
      <span>${head}</span>
      <button class="btn btn-quiet btn-icon btn-small" type="button" data-action="close-tray" aria-label="${running ? 'Hide uploads' : 'Clear finished uploads'}">${icon('close')}</button>
    </div>
    <div class="tray-list">
      ${items.map((it) => html`
        <div class="upload is-${it.state}" data-id="${it.id}">
          <div class="upload-top">
            <span class="upload-name" title="${it.bucket}/${it.key}">${it.name}</span>
            ${it.state === 'waiting' || it.state === 'uploading'
              ? html`<button class="btn btn-quiet btn-icon btn-small" type="button" data-action="cancel" data-id="${it.id}" aria-label="Cancel ${it.name}">${icon('close')}</button>`
              : ''}
          </div>
          <div class="meter" role="progressbar" aria-label="${it.name}" aria-valuemin="0" aria-valuemax="100" aria-valuenow="${pct(it)}"><i data-pct="${pct(it)}"></i></div>
          <div class="upload-meta">${meta(it)}</div>
        </div>`)}
    </div>`);
}

// progress updates one row in place, so buttons keep their focus.
let frame = 0;
const dirty = new Set();
function progress(item) {
  dirty.add(item);
  if (frame) return;
  frame = requestAnimationFrame(() => {
    frame = 0;
    for (const it of dirty) {
      const row = tray.querySelector(`.upload[data-id="${it.id}"]`);
      if (!row) continue;
      const p = pct(it);
      row.querySelector('.meter i').style.setProperty('--pct', p);
      row.querySelector('.meter').setAttribute('aria-valuenow', p);
      row.querySelector('.upload-meta').textContent = meta(it);
    }
    dirty.clear();
  });
}

tray.onclick = (e) => {
  const t = e.target.closest('[data-action]');
  if (!t) return;
  if (t.dataset.action === 'cancel') cancelItem(Number(t.dataset.id));
  if (t.dataset.action === 'close-tray') {
    const running = items.some((i) => i.state === 'waiting' || i.state === 'uploading');
    if (running) tray.hidden = true;
    else { items = []; draw(); }
  }
};
