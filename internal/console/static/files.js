// Files: buckets, folders, uploads, downloads, and deleting.

import { api, ago, ask, bytes, fileIcon, html, icon, joinWords, mount, num, plural, raw, toast, when } from './lib.js';
import { openInspector } from './inspector.js';
import { uploads } from './uploads.js';

const BUCKET_NAME = /^[a-z0-9][a-z0-9.-]{1,61}[a-z0-9]$/;

export function filesHref(bucket = '', prefix = '') {
  if (!bucket) return '#/files';
  const segs = prefix.split('/').filter(Boolean).map(encodeURIComponent);
  return `#/files/${encodeURIComponent(bucket)}${segs.length ? '/' + segs.join('/') : ''}`;
}

export function render(main, bucket, prefix) {
  if (!bucket) return renderBuckets(main);
  return renderFolder(main, bucket, prefix ? prefix.replace(/\/?$/, '/') : '');
}

function errorPanel(e) {
  return html`<div class="banner" role="alert">${icon('alert')}<span class="grow">${e.message}</span><button class="btn btn-small" type="button" data-action="retry">Try again</button></div>`;
}

// ---------- buckets ----------

function renderBuckets(main) {
  let alive = true;
  mount(main, html`
    <div class="view">
      <div class="head-row">
        <div>
          <h1 class="title">Files</h1>
          <p class="lede">Buckets are the top-level folders of your coffer. Every file in them is cut into chunks and kept on several nodes.</p>
        </div>
        <button class="btn btn-primary" type="button" data-action="new-bucket">${icon('plus')}New bucket</button>
      </div>
      <section class="panel table-wrap" data-role="list"><div class="skeleton sk-block"></div></section>
    </div>`);
  const list = main.querySelector('[data-role="list"]');

  async function load() {
    try {
      const buckets = await api.buckets();
      if (alive) draw(buckets);
    } catch (e) {
      if (alive) mount(list, errorPanel(e));
    }
  }

  function draw(buckets) {
    if (!buckets.length) {
      mount(list, html`
        <div class="empty">${icon('chest')}
          <h2 class="section-title">No buckets yet</h2>
          <p>Create a bucket to start storing files. Any S3 tool can use it too.</p>
          <button class="btn btn-primary" type="button" data-action="new-bucket">${icon('plus')}New bucket</button>
        </div>`);
      return;
    }
    mount(list, html`
      <table class="list">
        <thead><tr><th scope="col">Name</th><th scope="col" class="num">Files</th><th scope="col" class="num">Size</th><th scope="col" class="hide-sm">Created</th><th scope="col" class="actions"><span class="sr-only">Actions</span></th></tr></thead>
        <tbody>${buckets.map((b) => html`
          <tr>
            <td><div class="name">${icon('bucket', 'folder-icon')}<a href="${filesHref(b.name)}">${b.name}</a></div></td>
            <td class="num">${num(b.objects)}</td>
            <td class="num">${bytes(b.bytes)}</td>
            <td class="hide-sm muted">${when(b.created)}</td>
            <td class="actions"><button class="btn btn-quiet btn-icon" type="button" data-action="delete-bucket" data-name="${b.name}" aria-label="Delete bucket ${b.name}">${icon('trash')}</button></td>
          </tr>`)}
        </tbody>
      </table>`);
  }

  main.onclick = (e) => {
    const t = e.target.closest('[data-action]');
    if (t?.dataset.action === 'new-bucket') newBucket();
    if (t?.dataset.action === 'retry') load();
    if (t?.dataset.action === 'delete-bucket') deleteBucket(t.dataset.name, load);
  };
  load();
  return () => { alive = false; main.onclick = null; };
}

async function newBucket() {
  let name = '';
  const ok = await ask({
    title: 'New bucket',
    body: html`
      <div class="field">
        <label for="bucket-name">Name</label>
        <input class="input" id="bucket-name" name="name" autocomplete="off" spellcheck="false" placeholder="holiday-photos">
        <p class="hint">3 to 63 characters: lowercase letters, numbers, dots and hyphens. A bucket can't be renamed later.</p>
      </div>`,
    confirm: 'Create bucket',
    validate: (f) => {
      const v = String(f.get('name')).trim();
      if (!v) return 'Enter a name.';
      return BUCKET_NAME.test(v) && !v.includes('..') ? '' : 'Use 3 to 63 lowercase letters, numbers, dots or hyphens, starting and ending with a letter or number.';
    },
    onConfirm: async (f) => {
      name = String(f.get('name')).trim();
      await api.createBucket(name);
    },
  });
  if (ok) {
    toast(`Created bucket ${name}`);
    location.hash = filesHref(name);
  }
}

async function deleteBucket(name, after) {
  let count = 0;
  const ok = await ask({
    title: `Delete bucket ${name}?`,
    body: html`
      <p>Every file in it is deleted too. Chunks no other file uses are removed from the nodes at the next repair. This can't be undone.</p>
      <div class="field">
        <label for="confirm-name">Type <b>${name}</b> to confirm</label>
        <input class="input" id="confirm-name" name="confirm" autocomplete="off" spellcheck="false">
      </div>`,
    confirm: 'Delete bucket',
    danger: true,
    validate: (f) => (f.get('confirm') === name ? '' : 'Type the bucket name exactly as shown.'),
    onConfirm: async () => {
      const keys = await api.listAll(name, '');
      count = keys.length;
      if (keys.length) await api.deleteObjects(name, keys);
      await api.deleteBucket(name);
    },
  });
  if (ok) {
    toast(count ? `Deleted bucket ${name} and ${plural(count, 'file', 'files')}` : `Deleted bucket ${name}`);
    after();
  }
}

// ---------- one folder ----------

function renderFolder(main, bucket, prefix) {
  let alive = true;
  let folders = [];
  let objects = [];
  let next = '';
  let replicas = 3;
  let filter = '';
  let missing = false;
  const selected = new Set(); // keys; folders end with "/"

  const parts = prefix.split('/').filter(Boolean);
  const here = parts.length ? parts[parts.length - 1] : bucket;
  const crumbs = [html`<a href="#/files">Files</a>`];
  [bucket, ...parts].forEach((p, i, all) => {
    crumbs.push(html`<span class="sep" aria-hidden="true">/</span>`);
    if (i === all.length - 1) crumbs.push(html`<span aria-current="page">${p}</span>`);
    else crumbs.push(html`<a href="${filesHref(bucket, parts.slice(0, i).join('/'))}">${p}</a>`);
  });

  mount(main, html`
    <div class="view">
      <nav class="crumbs" aria-label="Location">${crumbs}</nav>
      <div class="head-row">
        <div>
          <h1 class="title">${here}</h1>
          <p class="count" data-role="count">&nbsp;</p>
        </div>
        <div class="toolbar">
          <label class="search">
            <span class="sr-only">Filter this folder</span>${icon('search')}
            <input class="input" data-role="search" type="search" placeholder="Filter this folder" autocomplete="off" spellcheck="false">
            <span class="kbd" aria-hidden="true">/</span>
          </label>
          <button class="btn" type="button" data-action="new-folder">${icon('folderPlus')}New folder</button>
          <button class="btn btn-primary" type="button" data-action="upload" data-role="upload">${icon('upload')}Upload</button>
          <input type="file" multiple hidden data-role="file-input">
        </div>
      </div>
      <div class="selection" data-role="selection" hidden></div>
      <section class="panel table-wrap" data-role="list" aria-label="Contents of ${here}"><div class="skeleton sk-block"></div></section>
    </div>`);

  const $ = (role) => main.querySelector(`[data-role="${role}"]`);
  const list = $('list');
  const fileInput = $('file-input');

  async function load(more = false) {
    try {
      const page = await api.browse(bucket, prefix, more ? next : '');
      if (!alive) return;
      replicas = page.replicas;
      const objs = page.objects.filter((o) => o.key !== prefix); // the folder's own marker
      folders = more ? folders.concat(page.folders) : page.folders;
      objects = more ? objects.concat(objs) : objs;
      next = page.truncated ? page.next : '';
      missing = false;
      draw();
    } catch (e) {
      if (!alive) return;
      missing = e.status === 404;
      mount(list, missing
        ? html`<div class="empty">${icon('bucket')}<h2 class="section-title">There's no bucket called ${bucket}</h2><p>It may have been deleted.</p><a class="btn" href="#/files">See all buckets</a></div>`
        : errorPanel(e));
    }
  }

  const nameOf = (key) => key.slice(prefix.length).replace(/\/$/, '');

  function draw() {
    const q = filter.toLowerCase();
    const fs = folders.filter((f) => nameOf(f).toLowerCase().includes(q));
    const os = objects.filter((o) => nameOf(o.key).toLowerCase().includes(q));
    drawSelection();

    if (!folders.length && !objects.length) {
      mount($('count'), 'Empty');
      mount(list, html`
        <div class="empty">${icon('upload')}
          <h2 class="section-title">This ${prefix ? 'folder' : 'bucket'} is empty</h2>
          <p>Drop files or folders anywhere on this page, or choose them from your computer.</p>
          <button class="btn btn-primary" type="button" data-action="upload">${icon('upload')}Upload files</button>
        </div>`);
      return;
    }
    if (!fs.length && !os.length) {
      mount(list, html`<div class="empty"><h2 class="section-title">Nothing here matches “${filter}”</h2><p>The filter only looks at this folder's names.</p></div>`);
      return;
    }
    const total = objects.reduce((sum, o) => sum + o.size, 0);
    const summary = [];
    if (folders.length) summary.push(plural(folders.length, 'folder', 'folders'));
    if (objects.length) summary.push(`${plural(objects.length, 'file', 'files')}${next ? ' so far' : ''}, ${bytes(total)}`);
    mount($('count'), summary.join(' and '));
    const visible = [...fs, ...os.map((o) => o.key)];
    const allOn = visible.length > 0 && visible.every((k) => selected.has(k));
    mount(list, html`
      <table class="list">
        <thead><tr>
          <th scope="col" class="check"><input type="checkbox" data-action="select-all" aria-label="Select everything shown" ${allOn ? raw('checked') : ''}></th>
          <th scope="col">Name</th>
          <th scope="col" class="num">Size</th>
          <th scope="col" class="hide-sm">Modified</th>
          <th scope="col" class="hide-sm">Copies</th>
          <th scope="col" class="actions"><span class="sr-only">Actions</span></th>
        </tr></thead>
        <tbody>
          ${fs.map((f) => folderRow(f))}
          ${os.map((o) => objectRow(o))}
        </tbody>
      </table>
      ${next ? html`<div class="more"><button class="btn" type="button" data-action="more">Show more</button></div>` : ''}`);
  }

  function folderRow(f) {
    const name = nameOf(f);
    const on = selected.has(f);
    return html`
      <tr class="${on ? 'is-selected' : ''}">
        <td class="check"><input type="checkbox" data-action="select" data-key="${f}" aria-label="Select folder ${name}" ${on ? raw('checked') : ''}></td>
        <td><div class="name">${icon('folder', 'folder-icon')}<a href="${filesHref(bucket, f)}">${name}</a></div></td>
        <td class="num faint">—</td>
        <td class="hide-sm"></td>
        <td class="hide-sm"></td>
        <td class="actions"><button class="btn btn-quiet btn-icon" type="button" data-action="delete-one" data-key="${f}" aria-label="Delete folder ${name}">${icon('trash')}</button></td>
      </tr>`;
  }

  function objectRow(o) {
    const name = nameOf(o.key);
    const on = selected.has(o.key);
    const boxes = Array.from({ length: replicas }, (_, i) => html`<i class="${i < o.copies ? '' : 'gap'}"></i>`);
    return html`
      <tr class="${on ? 'is-selected' : ''}">
        <td class="check"><input type="checkbox" data-action="select" data-key="${o.key}" aria-label="Select ${name}" ${on ? raw('checked') : ''}></td>
        <td><div class="name">${fileIcon(o.content_type, o.key)}<button type="button" data-action="inspect" data-key="${o.key}" title="${name}">${name}</button></div></td>
        <td class="num">${bytes(o.size)}</td>
        <td class="hide-sm muted" title="${when(o.modified)}">${ago(o.modified)}</td>
        <td class="hide-sm"><span class="copies" title="${o.copies} of ${replicas} copies on online nodes">${boxes}</span><span class="sr-only">${o.copies} of ${replicas} copies</span></td>
        <td class="actions">
          <a class="btn btn-quiet btn-icon" href="${api.downloadURL(bucket, o.key)}" download aria-label="Download ${name}">${icon('download')}</a>
          <button class="btn btn-quiet btn-icon" type="button" data-action="delete-one" data-key="${o.key}" aria-label="Delete ${name}">${icon('trash')}</button>
        </td>
      </tr>`;
  }

  function drawSelection() {
    const bar = $('selection');
    bar.hidden = selected.size === 0;
    if (!selected.size) return;
    mount(bar, html`
      <span>${num(selected.size)} selected</span>
      <button class="btn btn-small" type="button" data-action="clear">Clear</button>
      <button class="btn btn-small btn-danger" type="button" data-action="delete-selected">${icon('trash')}Delete</button>`);
  }

  async function deleteKeys(keys) {
    const dirs = keys.filter((k) => k.endsWith('/'));
    const files = keys.filter((k) => !k.endsWith('/'));
    const what = joinWords([
      files.length ? plural(files.length, 'file', 'files') : '',
      dirs.length ? plural(dirs.length, 'folder', 'folders') : '',
    ].filter(Boolean));
    const single = keys.length === 1 ? nameOf(keys[0]) : '';
    let deleted = 0;
    const ok = await ask({
      title: single ? `Delete ${single}?` : `Delete ${what}?`,
      body: html`<p>${dirs.length ? 'Folders are deleted with everything inside them. ' : ''}Chunks no other file uses are removed from the nodes at the next repair. This can't be undone.</p>`,
      confirm: 'Delete',
      danger: true,
      onConfirm: async () => {
        const all = [...files];
        for (const d of dirs) all.push(...(await api.listAll(bucket, d)));
        if (all.length) await api.deleteObjects(bucket, all);
        deleted = all.length;
      },
    });
    if (!ok) return;
    toast(`Deleted ${plural(deleted, 'file', 'files')}`);
    keys.forEach((k) => selected.delete(k));
    load();
  }

  async function newFolder() {
    let made = '';
    const ok = await ask({
      title: 'New folder',
      body: html`
        <div class="field">
          <label for="folder-name">Name</label>
          <input class="input" id="folder-name" name="name" autocomplete="off" spellcheck="false" placeholder="invoices">
          <p class="hint">Creates the folder inside ${prefix ? nameOf(prefix.slice(0, -1)) || here : bucket}.</p>
        </div>`,
      confirm: 'Create folder',
      validate: (f) => {
        const v = String(f.get('name')).trim().replace(/^\/+|\/+$/g, '');
        if (!v) return 'Enter a name.';
        return v.split('/').some((s) => s === '' || s === '.' || s === '..') ? 'Folder names can’t be empty, “.” or “..”.' : '';
      },
      onConfirm: async (f) => {
        made = String(f.get('name')).trim().replace(/^\/+|\/+$/g, '');
        await api.createFolder(bucket, prefix + made + '/');
      },
    });
    if (ok) {
      toast(`Created folder ${made}`);
      load();
    }
  }

  // ---------- events ----------

  main.onclick = (e) => {
    const t = e.target.closest('[data-action]');
    if (!t) return;
    const key = t.dataset.key;
    switch (t.dataset.action) {
      case 'upload': fileInput.click(); break;
      case 'new-folder': newFolder(); break;
      case 'inspect': openInspector(bucket, key, t, { onDeleted: () => load() }); break;
      case 'delete-one': deleteKeys([key]); break;
      case 'delete-selected': deleteKeys([...selected]); break;
      case 'clear': selected.clear(); draw(); break;
      case 'more': load(true); break;
      case 'retry': load(); break;
      default: break;
    }
  };
  main.onchange = (e) => {
    const t = e.target;
    if (t.dataset.action === 'select') {
      if (t.checked) selected.add(t.dataset.key);
      else selected.delete(t.dataset.key);
      t.closest('tr').classList.toggle('is-selected', t.checked);
      drawSelection();
    } else if (t.dataset.action === 'select-all') {
      const q = filter.toLowerCase();
      const keys = [...folders, ...objects.map((o) => o.key)].filter((k) => nameOf(k).toLowerCase().includes(q));
      keys.forEach((k) => (t.checked ? selected.add(k) : selected.delete(k)));
      draw();
    } else if (t === fileInput && fileInput.files.length) {
      uploads.add(bucket, prefix, [...fileInput.files].map((file) => ({ file, path: file.name })));
      fileInput.value = '';
    }
  };
  $('search').oninput = (e) => { filter = e.target.value; draw(); };

  // Drag and drop, including whole folders.
  let depth = 0;
  let zone = null;
  const hasFiles = (e) => [...(e.dataTransfer?.types || [])].includes('Files');
  main.ondragenter = (e) => {
    if (!hasFiles(e) || missing) return;
    e.preventDefault();
    depth++;
    if (!zone) {
      zone = document.createElement('div');
      zone.className = 'dropzone';
      mount(zone, html`${icon('upload')}<span>Drop to upload to ${bucket}/${prefix}</span>`);
      list.append(zone);
    }
  };
  main.ondragover = (e) => { if (hasFiles(e)) e.preventDefault(); };
  main.ondragleave = () => {
    depth = Math.max(0, depth - 1);
    if (!depth && zone) { zone.remove(); zone = null; }
  };
  main.ondrop = async (e) => {
    if (!hasFiles(e)) return;
    e.preventDefault();
    depth = 0;
    zone?.remove();
    zone = null;
    if (missing) return;
    const entries = await droppedFiles(e.dataTransfer);
    if (entries.length) uploads.add(bucket, prefix, entries);
  };

  // Refresh when an upload into this folder finishes.
  let refresh = 0;
  const onUploaded = (e) => {
    if (e.detail.bucket !== bucket || !e.detail.key.startsWith(prefix)) return;
    clearTimeout(refresh);
    refresh = setTimeout(() => alive && load(), 350);
  };
  window.addEventListener('coffer:uploaded', onUploaded);
  const onChanged = () => alive && load();
  window.addEventListener('coffer:changed', onChanged);

  load();
  return () => {
    alive = false;
    clearTimeout(refresh);
    window.removeEventListener('coffer:uploaded', onUploaded);
    window.removeEventListener('coffer:changed', onChanged);
    main.onclick = main.onchange = main.ondragenter = main.ondragover = main.ondragleave = main.ondrop = null;
  };
}

// droppedFiles turns a drop into { file, path } pairs, walking dropped folders.
async function droppedFiles(dt) {
  const entries = [...dt.items].map((it) => it.webkitGetAsEntry?.()).filter(Boolean);
  if (!entries.length) return [...dt.files].map((file) => ({ file, path: file.name }));
  const out = [];
  const walk = async (entry, path) => {
    if (entry.isFile) {
      const file = await new Promise((res, rej) => entry.file(res, rej));
      out.push({ file, path: path + file.name });
    } else if (entry.isDirectory) {
      const reader = entry.createReader();
      for (;;) {
        const batch = await new Promise((res, rej) => reader.readEntries(res, rej));
        if (!batch.length) break;
        for (const child of batch) await walk(child, `${path}${entry.name}/`);
      }
    }
  };
  for (const entry of entries) await walk(entry, '');
  return out;
}
