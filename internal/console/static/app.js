// The console's entry point: routing, theme, and keyboard shortcuts.

import { copyText, html, icon, mount } from './lib.js';
import * as overview from './overview.js';
import * as files from './files.js';
import * as repairs from './repairs.js';
import { closeInspector } from './inspector.js';

const main = document.getElementById('main');
let cleanup = null;
let firstRoute = true;

function segments() {
  return location.hash.replace(/^#\/?/, '').split('/').map((s) => {
    try { return decodeURIComponent(s); } catch { return s; }
  });
}

function route() {
  cleanup?.();
  cleanup = null;
  closeInspector();
  const segs = segments();
  const view = segs[0] || 'overview';

  document.querySelectorAll('[data-nav]').forEach((a) => {
    if (a.dataset.nav === view) a.setAttribute('aria-current', 'page');
    else a.removeAttribute('aria-current');
  });

  if (view === 'files') {
    const bucket = segs[1] || '';
    const prefix = segs.slice(2).filter(Boolean).join('/');
    document.title = bucket ? `${prefix ? prefix.split('/').pop() : bucket} | Coffer` : 'Files | Coffer';
    cleanup = files.render(main, bucket, prefix);
  } else if (view === 'repairs') {
    document.title = 'Repairs | Coffer';
    cleanup = repairs.render(main);
  } else {
    document.title = 'Coffer';
    cleanup = overview.render(main);
  }
  if (!firstRoute) main.focus({ preventScroll: true });
  firstRoute = false;
  window.scrollTo(0, 0);
}

// ---------- theme: follows the system unless the person picks one ----------

const THEMES = ['auto', 'light', 'dark'];
const LABELS = { auto: 'Theme: system', light: 'Theme: light', dark: 'Theme: dark' };
const ICONS = { auto: 'auto', light: 'sun', dark: 'moon' };
const themeBtn = document.getElementById('theme');

function setTheme(t) {
  document.documentElement.dataset.theme = t;
  mount(themeBtn, html`${icon(ICONS[t])}<span>${LABELS[t]}</span>`);
  themeBtn.setAttribute('aria-label', `${LABELS[t]}. Switch theme`);
  try { localStorage.setItem('coffer-theme', t); } catch { /* storage may be unavailable */ }
}

let saved = 'auto';
try { saved = localStorage.getItem('coffer-theme') || 'auto'; } catch { /* ignore */ }
setTheme(THEMES.includes(saved) ? saved : 'auto');
themeBtn.onclick = () => {
  const t = document.documentElement.dataset.theme;
  setTheme(THEMES[(THEMES.indexOf(t) + 1) % THEMES.length]);
};

// ---------- endpoint ----------

document.getElementById('endpoint').textContent = location.origin;
document.getElementById('copy-endpoint').onclick = () => copyText(location.origin, 'the S3 endpoint');

// ---------- shortcuts: "/" filters, "u" uploads ----------

document.addEventListener('keydown', (e) => {
  if (e.metaKey || e.ctrlKey || e.altKey) return;
  const typing = e.target.closest('input, textarea, select, [contenteditable="true"]');
  if (typing || document.querySelector('dialog[open]')) return;
  if (e.key === '/') {
    const search = document.querySelector('[data-role="search"]');
    if (search) { e.preventDefault(); search.focus(); }
  } else if (e.key === 'u') {
    document.querySelector('[data-role="upload"]')?.click();
  }
});

window.addEventListener('hashchange', route);
route();
