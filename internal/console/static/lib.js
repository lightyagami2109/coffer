// Shared helpers: safe HTML, the API client, formatting, icons, toasts,
// and dialogs. No outside libraries.

// ---------- safe HTML ----------
// Every value put into html`…` is escaped unless it is wrapped in raw().
// File names come from users, so this is what stops a file called
// <img onerror=…> from running code in the console.

export class Raw {
  constructor(s) { this.s = s; }
  toString() { return this.s; }
}
export const raw = (s) => new Raw(s);

const ESC = { '&': '&amp;', '<': '&lt;', '>': '&gt;', '"': '&quot;', "'": '&#39;' };
export const esc = (s) => String(s).replace(/[&<>"']/g, (c) => ESC[c]);

function part(v) {
  if (v === null || v === undefined || v === false) return '';
  if (v instanceof Raw) return v.s;
  if (Array.isArray(v)) return v.map(part).join('');
  return esc(v);
}

export function html(strings, ...values) {
  let out = strings[0];
  for (let i = 0; i < values.length; i++) out += part(values[i]) + strings[i + 1];
  return new Raw(out);
}

// mount replaces an element's content. The console's security policy
// forbids inline style attributes, so sizes travel in data attributes and
// are applied here as CSS variables.
export function mount(el, content) {
  el.innerHTML = content instanceof Raw ? content.s : esc(content);
  paint(el);
}

export function paint(root) {
  root.querySelectorAll('[data-pct]').forEach((el) => el.style.setProperty('--pct', el.dataset.pct));
  root.querySelectorAll('[data-i]').forEach((el) => el.style.setProperty('--i', el.dataset.i));
  root.querySelectorAll('[data-nodes]').forEach((el) => el.style.setProperty('--nodes', el.dataset.nodes));
  root.querySelectorAll('[data-cols]').forEach((el) => el.style.setProperty('--cols', el.dataset.cols));
}

// ---------- API ----------

export class ApiError extends Error {
  constructor(message, status, code) {
    super(message);
    this.status = status;
    this.code = code;
  }
}

async function toError(res) {
  const text = await res.text().catch(() => '');
  if (text.trim().startsWith('<')) {
    const doc = new DOMParser().parseFromString(text, 'application/xml');
    const code = doc.querySelector('Code')?.textContent;
    const message = doc.querySelector('Message')?.textContent;
    if (code) return new ApiError(message || code, res.status, code);
  }
  try {
    const j = JSON.parse(text);
    if (j.error) return new ApiError(j.error, res.status, 'Error');
  } catch { /* not JSON */ }
  return new ApiError(`Coffer answered ${res.status} ${res.statusText}.`, res.status, 'HTTP');
}

async function request(method, url, { body, headers } = {}) {
  let res;
  try {
    res = await fetch(url, { method, body, headers, cache: 'no-store' });
  } catch {
    throw new ApiError("Can't reach Coffer. Check that the gateway is still running.", 0, 'Network');
  }
  if (!res.ok) throw await toError(res);
  return res;
}

const getJSON = async (url) => (await request('GET', url)).json();
const qs = (o) => new URLSearchParams(Object.entries(o).filter(([, v]) => v !== undefined && v !== '' && v !== false)).toString();

// objectPath builds /bucket/key with every path segment escaped.
export const objectPath = (bucket, key = '') =>
  '/' + encodeURIComponent(bucket) + (key ? '/' + key.split('/').map(encodeURIComponent).join('/') : '');

export const api = {
  status: () => getJSON('/_coffer/status'),
  metrics: () => getJSON('/_coffer/metrics'),
  buckets: () => getJSON('/_coffer/buckets'),
  browse: (bucket, prefix = '', after = '', recursive = false) =>
    getJSON('/_coffer/browse?' + qs({ bucket, prefix, after, recursive: recursive ? '1' : '' })),
  object: (bucket, key) => getJSON('/_coffer/object?' + qs({ bucket, key })),
  repairs: () => getJSON('/_coffer/repairs'),
  repair: async () => (await request('POST', '/_coffer/repair')).json(),

  // Everything that changes data goes through the S3 API itself.
  createBucket: (name) => request('PUT', objectPath(name)),
  deleteBucket: (name) => request('DELETE', objectPath(name)),
  createFolder: (bucket, key) => request('PUT', objectPath(bucket, key), { body: '' }),
  deleteObject: (bucket, key) => request('DELETE', objectPath(bucket, key)),

  async deleteObjects(bucket, keys) {
    for (let i = 0; i < keys.length; i += 1000) {
      const batch = keys.slice(i, i + 1000);
      const body = '<Delete><Quiet>true</Quiet>' +
        batch.map((k) => `<Object><Key>${esc(k)}</Key></Object>`).join('') + '</Delete>';
      const res = await request('POST', objectPath(bucket) + '?delete', { body, headers: { 'Content-Type': 'application/xml' } });
      const doc = new DOMParser().parseFromString(await res.text(), 'application/xml');
      const failed = doc.querySelector('Error > Message');
      if (failed) throw new ApiError(failed.textContent, 500, 'DeleteFailed');
    }
  },

  // listAll returns every key under a prefix, across pages.
  async listAll(bucket, prefix) {
    const keys = [];
    let after = '';
    for (;;) {
      const page = await api.browse(bucket, prefix, after, true);
      keys.push(...page.objects.map((o) => o.key));
      if (!page.truncated) return keys;
      after = page.next;
    }
  },

  downloadURL(bucket, key) {
    const name = key.split('/').pop() || 'download';
    const ascii = name.replace(/[^\x20-\x7e]/g, '_').replace(/["\\]/g, '_');
    const disposition = `attachment; filename="${ascii}"; filename*=UTF-8''${encodeURIComponent(name)}`;
    return objectPath(bucket, key) + '?' + qs({ 'response-content-disposition': disposition });
  },

  // upload sends one file with progress reports. Returns { done, cancel }.
  upload(bucket, key, file, onProgress) {
    const xhr = new XMLHttpRequest();
    const done = new Promise((resolve, reject) => {
      xhr.upload.onprogress = (e) => onProgress(e.loaded, e.lengthComputable ? e.total : file.size);
      xhr.onload = async () => {
        if (xhr.status >= 200 && xhr.status < 300) return resolve();
        reject(await toError(new Response(xhr.responseText, { status: xhr.status, statusText: xhr.statusText })));
      };
      xhr.onerror = () => reject(new ApiError('The upload was cut off. Check that Coffer is still running.', 0, 'Network'));
      xhr.onabort = () => reject(new ApiError('Upload canceled.', 0, 'Aborted'));
    });
    xhr.open('PUT', objectPath(bucket, key));
    xhr.setRequestHeader('Content-Type', file.type || 'application/octet-stream');
    xhr.send(file);
    return { done, cancel: () => xhr.abort() };
  },
};

// ---------- formatting ----------

export function bytes(n) {
  if (n === null || n === undefined) return '—';
  const units = ['B', 'KB', 'MB', 'GB', 'TB'];
  let v = n;
  let i = 0;
  while (v >= 1024 && i < units.length - 1) { v /= 1024; i++; }
  if (i === 0) return `${v} B`;
  // 8 MB, 1.5 GB, 230 MB: one decimal only where it says something.
  return `${v < 9.95 ? v.toFixed(1).replace(/\.0$/, '') : Math.round(v)} ${units[i]}`;
}

export const rate = (bps) => (bps < 1 ? '0 B/s' : bytes(bps) + '/s');
export const num = (n) => new Intl.NumberFormat().format(n);
export const plural = (n, one, many) => `${num(n)} ${n === 1 ? one : many}`;

export function when(date) {
  return new Intl.DateTimeFormat(undefined, { day: 'numeric', month: 'short', year: 'numeric', hour: '2-digit', minute: '2-digit' }).format(new Date(date));
}

export function ago(date) {
  const s = Math.round((Date.now() - new Date(date).getTime()) / 1000);
  if (s < 5) return 'just now';
  if (s < 60) return `${s} s ago`;
  if (s < 3600) return `${Math.floor(s / 60)} min ago`;
  if (s < 86400) return `${Math.floor(s / 3600)} h ago`;
  return when(date);
}

// every turns a Go duration ("1m0s", "30s", "5m0s") into words.
export function every(d) {
  if (!d) return '';
  const m = /^(?:(\d+)h)?(?:(\d+)m)?(?:(\d+(?:\.\d+)?)s)?$/.exec(d);
  if (!m) return `every ${d}`;
  const secs = (+(m[1] || 0)) * 3600 + (+(m[2] || 0)) * 60 + Math.round(+(m[3] || 0));
  if (secs % 3600 === 0) return secs === 3600 ? 'every hour' : `every ${secs / 3600} hours`;
  if (secs % 60 === 0) return secs === 60 ? 'every minute' : `every ${secs / 60} minutes`;
  return `every ${secs} seconds`;
}

export function joinWords(parts) {
  if (parts.length <= 1) return parts.join('');
  return parts.slice(0, -1).join(', ') + ' and ' + parts[parts.length - 1];
}

export const capital = (s) => s.charAt(0).toUpperCase() + s.slice(1);

// ---------- icons ----------

const PATHS = {
  bucket: '<ellipse cx="12" cy="6" rx="7" ry="2.5"/><path d="M5 6v12c0 1.4 3.1 2.5 7 2.5s7-1.1 7-2.5V6"/><path d="M5 12c0 1.4 3.1 2.5 7 2.5s7-1.1 7-2.5"/>',
  folder: '<path d="M3 7.5A1.5 1.5 0 0 1 4.5 6H9l2 2h8.5A1.5 1.5 0 0 1 21 9.5v8a1.5 1.5 0 0 1-1.5 1.5h-15A1.5 1.5 0 0 1 3 17.5z"/>',
  folderPlus: '<path d="M3 7.5A1.5 1.5 0 0 1 4.5 6H9l2 2h8.5A1.5 1.5 0 0 1 21 9.5v8a1.5 1.5 0 0 1-1.5 1.5h-15A1.5 1.5 0 0 1 3 17.5z"/><path d="M12 11v5M9.5 13.5h5"/>',
  file: '<path d="M14 3H7a2 2 0 0 0-2 2v14a2 2 0 0 0 2 2h10a2 2 0 0 0 2-2V8z"/><path d="M14 3v5h5"/>',
  image: '<rect x="3.5" y="4.5" width="17" height="15" rx="2"/><circle cx="9" cy="10" r="1.6"/><path d="M20.5 15.5l-4.5-4.5L5 20"/>',
  video: '<rect x="3" y="5.5" width="13" height="13" rx="2"/><path d="M16 10l5-3v10l-5-3"/>',
  text: '<path d="M14 3H7a2 2 0 0 0-2 2v14a2 2 0 0 0 2 2h10a2 2 0 0 0 2-2V8z"/><path d="M14 3v5h5M9 13h6M9 16.5h4"/>',
  upload: '<path d="M12 15.5V4"/><path d="M7 9l5-5 5 5"/><path d="M4 15.5v3a1.5 1.5 0 0 0 1.5 1.5h13a1.5 1.5 0 0 0 1.5-1.5v-3"/>',
  download: '<path d="M12 4v11.5"/><path d="M7 10.5l5 5 5-5"/><path d="M4 15.5v3a1.5 1.5 0 0 0 1.5 1.5h13a1.5 1.5 0 0 0 1.5-1.5v-3"/>',
  trash: '<path d="M4 7h16"/><path d="M9.5 7V4.5h5V7"/><path d="M6.5 7l1 13h9l1-13"/>',
  close: '<path d="M6 6l12 12M18 6L6 18"/>',
  plus: '<path d="M12 5v14M5 12h14"/>',
  search: '<circle cx="11" cy="11" r="6.5"/><path d="M20 20l-4.2-4.2"/>',
  sun: '<circle cx="12" cy="12" r="4"/><path d="M12 2.5v2M12 19.5v2M4.9 4.9l1.4 1.4M17.7 17.7l1.4 1.4M2.5 12h2M19.5 12h2M4.9 19.1l1.4-1.4M17.7 6.3l1.4-1.4"/>',
  moon: '<path d="M20 14.5A8 8 0 1 1 9.5 4a6.5 6.5 0 0 0 10.5 10.5z"/>',
  auto: '<circle cx="12" cy="12" r="8"/><path d="M12 4a8 8 0 0 1 0 16z" fill="currentColor"/>',
  copy: '<rect x="9" y="9" width="11" height="11" rx="2"/><path d="M5 15V5a1 1 0 0 1 1-1h10"/>',
  check: '<path d="M5 12.5l4.5 4.5L19 7.5"/>',
  alert: '<path d="M12 3.5l9 16H3z"/><path d="M12 10v4"/><path d="M12 17h.01"/>',
  repair: '<path d="M19.5 11a7.5 7.5 0 0 0-13.6-4.3L4.5 8.3"/><path d="M4.5 4.5v3.8h3.8"/><path d="M4.5 13a7.5 7.5 0 0 0 13.6 4.3l1.4-1.6"/><path d="M19.5 19.5v-3.8h-3.8"/>',
  grid: '<rect x="4" y="4" width="7" height="7" rx="1"/><rect x="13" y="4" width="7" height="7" rx="1"/><rect x="4" y="13" width="7" height="7" rx="1"/><rect x="13" y="13" width="7" height="7" rx="1"/>',
  chest: '<path d="M3 9.5V8a4 3.2 0 0 1 4-3.2h10A4 3.2 0 0 1 21 8v1.5"/><rect x="3" y="9.5" width="18" height="10.5" rx="1.5"/><path d="M7 4.9V20M17 4.9V20"/><rect x="10" y="8" width="4" height="5" rx="0.8" fill="currentColor"/>',
};

export function icon(name, cls = '') {
  return raw(`<svg class="${cls}" viewBox="0 0 24 24" fill="none" stroke="currentColor" stroke-width="1.7" stroke-linecap="round" stroke-linejoin="round" aria-hidden="true">${PATHS[name]}</svg>`);
}

export function fileIcon(type = '', key = '') {
  if (type.startsWith('image/')) return icon('image');
  if (type.startsWith('video/')) return icon('video');
  if (type.startsWith('text/') || /json|xml|javascript/.test(type) || /\.(md|txt|csv|log)$/i.test(key)) return icon('text');
  return icon('file');
}

// ---------- toasts ----------

export function toast(message, kind = 'ok') {
  const region = document.querySelector('.toasts');
  const el = document.createElement('div');
  el.className = `toast toast-${kind}`;
  mount(el, html`${icon(kind === 'error' ? 'alert' : 'check')}<span>${message}</span>`);
  region.append(el);
  setTimeout(() => {
    el.classList.add('leaving');
    setTimeout(() => el.remove(), 220);
  }, kind === 'error' ? 7000 : 3200);
}

// ---------- dialogs ----------

// ask shows a dialog with a form. onConfirm receives the form's values and
// may throw: the error is shown inside the dialog, which stays open.
// Resolves true when confirmed, false when canceled.
export function ask({ title, body, confirm, danger = false, onConfirm, validate }) {
  const dlg = document.getElementById('dialog');
  mount(dlg, html`
    <form method="dialog" novalidate>
      <div class="dialog-body">
        <h2 class="title" id="dialog-title">${title}</h2>
        ${body}
        <p class="hint error" data-role="error" hidden></p>
      </div>
      <div class="dialog-foot">
        <button class="btn" type="button" data-role="cancel">Cancel</button>
        <button class="btn ${danger ? 'btn-danger' : 'btn-primary'}" type="submit" data-role="confirm">${confirm}</button>
      </div>
    </form>`);
  dlg.setAttribute('aria-labelledby', 'dialog-title');
  const form = dlg.querySelector('form');
  const errorEl = dlg.querySelector('[data-role="error"]');
  const confirmBtn = dlg.querySelector('[data-role="confirm"]');

  return new Promise((resolve) => {
    const finish = (ok) => { dlg.close(); resolve(ok); };
    dlg.querySelector('[data-role="cancel"]').onclick = () => finish(false);
    dlg.oncancel = (e) => { e.preventDefault(); finish(false); };
    const check = () => {
      const problem = validate ? validate(new FormData(form)) : '';
      confirmBtn.disabled = Boolean(problem);
      return problem;
    };
    // Explain a problem as soon as there is something to judge.
    form.oninput = () => {
      const problem = check();
      const typed = [...form.querySelectorAll('input')].some((i) => i.value !== '');
      errorEl.textContent = problem;
      errorEl.hidden = !problem || !typed;
    };
    form.onsubmit = async (e) => {
      e.preventDefault();
      if (check()) return;
      confirmBtn.disabled = true;
      const label = confirmBtn.textContent;
      confirmBtn.textContent = 'Working…';
      try {
        await onConfirm?.(new FormData(form));
        finish(true);
      } catch (err) {
        errorEl.textContent = err.message;
        errorEl.hidden = false;
        confirmBtn.textContent = label;
        confirmBtn.disabled = false;
      }
    };
    check();
    dlg.showModal();
    (dlg.querySelector('input') || confirmBtn).focus();
  });
}

export async function copyText(text, what) {
  try {
    await navigator.clipboard.writeText(text);
    toast(`Copied ${what}`);
  } catch {
    toast(`Couldn't copy. Select the text and copy it yourself: ${text}`, 'error');
  }
}
