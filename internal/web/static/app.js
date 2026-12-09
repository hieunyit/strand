// Strand web console. Live numbers arrive over Server-Sent Events and are updated in place (data-bind);
// the whole content is re-fetched only for structural changes. No libraries.
(function () {
  'use strict';
  // Format an instant for UTC+7 charts and date inputs without using the browser timezone.
  window.strandLocalISO = function (value) {
    if (value === null || value === undefined || value === '') { return ''; }
    var ms = new Date(value).getTime();
    return isFinite(ms) ? new Date(ms + 7 * 60 * 60 * 1000).toISOString().slice(0, 19) : '';
  };
  var content = document.getElementById('content');
  if (!content) { return; }
  var csrfMeta = document.querySelector('meta[name="csrf-token"]');
  var csrf = csrfMeta ? csrfMeta.getAttribute('content') : '';
  var seconds = parseInt(content.getAttribute('data-refresh') || '0', 10);
  var busy = false;
  var onSwap = []; // called after a structural refresh replaced #content (the live module re-attaches)

  // SSH host form: the account select shows the "new account" fields (or the host's own credentials) only
  // when chosen; hidden groups are disabled so their fields are not submitted.
  document.addEventListener('change', function (ev) {
    var field = ev.target;
    if (field.hasAttribute && field.hasAttribute('data-ssh-account-select') && field.form) {
      field.form.querySelectorAll('[data-ssh-account]').forEach(function (group) {
        group.hidden = group.disabled = group.getAttribute('data-ssh-account') !== field.value;
      });
      return;
    }
    if (field.name === 'account_auth_mode' && field.form) {
      field.form.querySelectorAll('[data-account-mode]').forEach(function (group) {
        var on = group.getAttribute('data-account-mode') === field.value;
        group.hidden = !on;
        // A group inside a hidden "new account" block stays disabled.
        var outer = group.parentElement && group.parentElement.closest('[data-ssh-account]');
        group.disabled = !on || !!(outer && outer.disabled);
      });
    }
  });
  document.addEventListener('change', function (ev) {
    var field = ev.target;
    if (field.name !== 'profile_auth_mode' || !field.form || !field.form.hasAttribute('data-ssh-auth-form')) { return; }
    field.form.querySelectorAll('[data-ssh-mode]').forEach(function (group) {
      group.hidden = group.disabled = group.getAttribute('data-ssh-mode') !== field.value;
    });
  });

  var mobileMenu = document.getElementById('mobile-nav-toggle');
  var mobileNav = document.getElementById('main-nav');
  if (mobileMenu && mobileNav) {
    var narrowNav = window.matchMedia('(max-width: 1000px)');
    function setMobileNav(open) {
      mobileMenu.setAttribute('aria-expanded', String(open));
      mobileNav.hidden = narrowNav.matches && !open;
    }
    function sizeNav() {
      mobileMenu.hidden = !narrowNav.matches;
      setMobileNav(false);
    }
    mobileMenu.addEventListener('click', function () { setMobileNav(mobileNav.hidden); });
    mobileNav.addEventListener('keydown', function (ev) {
      if (ev.key === 'Escape' && narrowNav.matches) { setMobileNav(false); mobileMenu.focus(); }
    });
    narrowNav.addEventListener('change', sizeNav);
    sizeNav();
  }
  var narrowDetail = window.matchMedia('(max-width: 1200px)');
  function updateProperties() {
    var properties = document.querySelector('[data-responsive-properties]');
    if (properties) { properties.open = !narrowDetail.matches; }
  }
  narrowDetail.addEventListener('change', updateProperties);
  updateProperties();

  // Same-origin fetch that always carries the session cookie and the CSRF header (for POST).
  function api(method, url, body) {
    var opts = { method: method, credentials: 'same-origin', headers: { 'X-CSRF-Token': csrf } };
    if (body !== undefined) {
      opts.headers['Content-Type'] = 'application/json';
      opts.body = JSON.stringify(body);
    }
    return fetch(url, opts);
  }
  window.strandApi = api;

  // Sidebar groups collapse; the state is remembered per browser (storage may be unavailable: ignore).
  (function () {
    var KEY = 'strand.nav.collapsed';
    var collapsed = {};
    try { collapsed = JSON.parse(window.localStorage.getItem(KEY) || '{}') || {}; } catch (e) { collapsed = {}; }
    Array.prototype.forEach.call(document.querySelectorAll('.navgroup'), function (g) {
      var id = g.getAttribute('data-navgroup'), btn = g.querySelector('.navbtn'), items = g.querySelector('.navitems');
      if (!btn || !items) { return; }
      function set(open) { btn.setAttribute('aria-expanded', open ? 'true' : 'false'); items.hidden = !open; }
      // A group holding the current page always starts open.
      set(!collapsed[id] || !!items.querySelector('[aria-current="page"]'));
      btn.addEventListener('click', function () {
        var open = btn.getAttribute('aria-expanded') !== 'true';
        set(open);
        if (open) { delete collapsed[id]; } else { collapsed[id] = true; }
        try { window.localStorage.setItem(KEY, JSON.stringify(collapsed)); } catch (e) { /* private mode */ }
      });
    });
  })();

  // A refresh must not wipe a form the operator is typing in or a dialog that is open.
  function editing() {
    var a = document.activeElement;
    if (a && content.contains(a) && /^(INPUT|SELECT|TEXTAREA)$/.test(a.tagName)) { return true; }
    if (document.querySelector('dialog[open]')) { return true; }
    var envEdit = document.getElementById('env-edit-mode');
    if (envEdit && !envEdit.hidden) { return true; }
    return !!content.querySelector('form[data-dirty]');
  }

  // Trạng thái giao diện phải giữ qua mỗi lần tự làm mới (thay #content): vị trí cuộn của trang và của các
  // khung cuộn (log, danh sách bảng...), <details> đang mở, ô tích / giá trị người dùng đã đổi. Không có bước
  // này, mỗi 5 giây bảng và log "nhảy" về đầu, mục mở bị đóng, lựa chọn bị mất.
  function keyOf(el, i) { return el.id ? '#' + el.id : el.tagName + ':' + i; }
  function scrollables() {
    var out = [];
    content.querySelectorAll('*').forEach(function (el) {
      if (el.scrollHeight > el.clientHeight + 1 || el.scrollWidth > el.clientWidth + 1) {
        var cs = getComputedStyle(el);
        if (/(auto|scroll)/.test(cs.overflow + cs.overflowY + cs.overflowX)) { out.push(el); }
      }
    });
    return out;
  }
  function saveState() {
    var st = { y: window.scrollY, x: window.scrollX, scroll: {}, open: {}, checks: {}, values: {} };
    scrollables().forEach(function (el, i) {
      st.scroll[keyOf(el, i)] = { top: el.scrollTop, left: el.scrollLeft, bottom: el.scrollTop + el.clientHeight >= el.scrollHeight - 4 };
    });
    content.querySelectorAll('details').forEach(function (el, i) { st.open[keyOf(el, i)] = el.open; });
    content.querySelectorAll('input[name], select[name], textarea[name]').forEach(function (el) {
      var k = (el.form && el.form.getAttribute('data-action') || '') + '|' + el.name;
      if (el.type === 'checkbox' || el.type === 'radio') {
        if (el.checked !== el.defaultChecked) { st.checks[k + '|' + el.value] = el.checked; }
      } else if (el.type !== 'hidden' && el.type !== 'password' && el.value !== el.defaultValue) {
        st.values[k] = el.value;
      }
    });
    return st;
  }
  function restoreState(st) {
    content.querySelectorAll('details').forEach(function (el, i) {
      var k = keyOf(el, i);
      if (k in st.open) { el.open = st.open[k]; }
    });
    content.querySelectorAll('input[name], select[name], textarea[name]').forEach(function (el) {
      var k = (el.form && el.form.getAttribute('data-action') || '') + '|' + el.name;
      if (el.type === 'checkbox' || el.type === 'radio') {
        if ((k + '|' + el.value) in st.checks) { el.checked = st.checks[k + '|' + el.value]; }
      } else if (k in st.values) {
        el.value = st.values[k];
      }
    });
    scrollables().forEach(function (el, i) {
      var s = st.scroll[keyOf(el, i)];
      if (!s) { return; }
      // Đang ở cuối (log đang chạy) thì bám cuối; không thì giữ đúng vị trí cũ.
      el.scrollTop = s.bottom && el.classList.contains('log') ? el.scrollHeight : s.top;
      el.scrollLeft = s.left;
    });
    window.scrollTo(st.x, st.y);
  }
  // Người dùng đang bôi đen chữ trong nội dung: không thay DOM (mất vùng chọn).
  function selecting() {
    var sel = window.getSelection && window.getSelection();
    return !!(sel && !sel.isCollapsed && sel.anchorNode && content.contains(sel.anchorNode));
  }

  var seq = 0, lastFresh = null;
  function refresh(force) {
    if (busy || document.hidden || (force !== true && (editing() || selecting()))) { return; }
    busy = true;
    var mine = ++seq, where = location.pathname + location.search;
    fetch(location.href, { credentials: 'same-origin', headers: { 'X-Requested-With': 'fetch' } })
      .then(function (r) {
        if (r.redirected && /\/login/.test(r.url)) { location.href = '/login'; return null; }
        if (r.status === 401) { location.href = '/login'; return null; }
        // Server chuyển hướng sang trang khác: không đổ nội dung trang khác vào tab hiện tại.
        if (r.redirected && new URL(r.url).pathname !== location.pathname) { return null; }
        return r.ok ? r.text() : null;
      })
      .then(function (html) {
        // Bỏ kết quả cũ: đã có lần làm mới mới hơn, hoặc người dùng đã sang tab/trang khác.
        if (!html || mine !== seq || where !== location.pathname + location.search) { return; }
        var doc = new DOMParser().parseFromString(html, 'text/html');
        var fresh = doc.getElementById('content');
        if (!fresh || fresh.innerHTML === lastFresh) { return; }
        // A proxy may serve another tab's HTML without an HTTP redirect. Bind
        // the server's active tab to the requested path before replacing content.
        var activeTab = fresh.querySelector('nav.tabs a.active, #pipeline-tab-help [aria-current=page]');
        if (activeTab && new URL(activeTab.getAttribute('href'), location.href).pathname !== location.pathname) { return; }
        if (force !== true && (editing() || selecting())) { return; }
        var st = saveState();
        content.innerHTML = fresh.innerHTML;
        lastFresh = fresh.innerHTML;
        restoreState(st);
        applyList();
        applyTables();
        onSwap.forEach(function (f) { f(); });
      })
      .catch(function () {
        // Transient error: keep the old content but say that it is stale.
        var a = document.getElementById('asof');
        if (a && !a.classList.contains('stale')) { a.classList.add('stale'); a.appendChild(document.createTextNode(' \u00b7 refresh failed, showing older data')); }
      })
      .then(function () { busy = false; });
  }

  // ---- list tables (pipelines, jobs): client-side search, engine/kind, state and pipeline filters, sort.
  // The filters live in the query string (shareable links) and survive the periodic refresh. ----
  var FILTERS = [['q', 'pl-filter'], ['kind', 'pl-kind'], ['state', 'pl-state'], ['pipeline', 'pl-pipeline'], ['tags', 'pl-tags']];
  var listState = { sort: '', dir: 1, q: '', kind: '', state: '', pipeline: '', tags: '' };
  (function () {
    var qs = new URLSearchParams(location.search);
    FILTERS.forEach(function (f) { if (qs.get(f[0])) { listState[f[0]] = qs.get(f[0]); } });
    var s = qs.get('sort');
    if (s === 'lag' || s === 'rate') { listState.sort = s; listState.dir = -1; }
    else if (s === 'name' || s === 'sev') { listState.sort = s; listState.dir = 1; }
  })();
  function listTable() { return document.querySelector('#pipeline-table, table[data-filterable]'); }
  // Mirror the active filters into the address bar (no new history entry).
  function syncListURL() {
    if (!window.history || !history.replaceState) { return; }
    var qs = new URLSearchParams();
    FILTERS.forEach(function (f) { if (listState[f[0]]) { qs.set(f[0], listState[f[0]]); } });
    if (listState.sort) { qs.set('sort', listState.sort); }
    var str = qs.toString();
    try { history.replaceState(null, '', location.pathname + (str ? '?' + str : '')); } catch (e) { /* sandboxed frame */ }
  }
  function applyList() {
    var table = listTable();
    if (!table) { return; }
    var body = table.tBodies[0];
    var rows = Array.prototype.slice.call(body.querySelectorAll('tr[data-name]'));
    FILTERS.forEach(function (f) {
      var el = document.getElementById(f[1]);
      if (el && el.value !== listState[f[0]]) { el.value = listState[f[0]]; }
      if (el && el.tagName === 'SELECT') { el.classList.toggle('is-set', !!listState[f[0]]); }
    });
    if (listState.sort) {
      var key = listState.sort, dir = listState.dir;
      rows.sort(function (a, b) {
        var x, y;
        if (key === 'name') { x = a.getAttribute('data-name'); y = b.getAttribute('data-name'); return dir * x.localeCompare(y); }
        x = parseFloat(a.getAttribute('data-' + key)); y = parseFloat(b.getAttribute('data-' + key));
        if (x !== y) { return dir * (x - y); }
        return a.getAttribute('data-name').localeCompare(b.getAttribute('data-name'));
      });
      var anchor = body.querySelector('tr.nomatch');
      rows.forEach(function (r) { body.insertBefore(r, anchor); });
    }
    var q = listState.q.trim().toLowerCase(), shown = 0;
    var tags = listState.tags.toLowerCase().split(/[\s,]+/).filter(Boolean);
    rows.forEach(function (r) {
      var kinds = (r.getAttribute('data-kinds') || '').split(/\s+/);
      var ok = (!listState.state || r.getAttribute('data-state') === listState.state) &&
        (!listState.kind || kinds.indexOf(listState.kind) >= 0) &&
        (!listState.pipeline || r.getAttribute('data-pipeline') === listState.pipeline) &&
        tags.every(function (tag) { return (r.dataset.tags || '').split(' ').includes(tag); }) &&
        (!q || (r.textContent + ' ' + (r.dataset.endpoints || '') + ' ' + (r.dataset.searchCommand || '')).toLowerCase().includes(q));
      r.hidden = !ok;
      if (ok) { shown++; }
    });
    var nm = body.querySelector('tr.nomatch');
    if (nm) { nm.hidden = !(rows.length > 0 && shown === 0); }
    var active = !!(listState.q || listState.kind || listState.state || listState.pipeline || listState.tags);
    var cnt = document.getElementById('pl-count');
    var noun = table.id === 'jobs-table' ? ' jobs' : ' pipelines';
    if (cnt) { cnt.textContent = active ? shown + ' of ' + rows.length + ' shown' : rows.length + noun; }
    var clr = document.getElementById('pl-clear');
    if (clr) { clr.hidden = !active; }
    Array.prototype.forEach.call(table.querySelectorAll('th[aria-sort]'), function (th) {
      var b = th.querySelector('.sortbtn');
      th.setAttribute('aria-sort', b && b.getAttribute('data-sort') === listState.sort ? (listState.dir > 0 ? 'ascending' : 'descending') : 'none');
    });
    document.dispatchEvent(new CustomEvent('strand:list-applied'));
  }
  document.addEventListener('click', function (ev) {
    var c = ev.target && ev.target.closest && ev.target.closest('#pl-clear');
    if (c) {
      FILTERS.forEach(function (f) { listState[f[0]] = ''; });
      applyList(); syncListURL();
      return;
    }
    var b = ev.target && ev.target.closest && ev.target.closest('.sortbtn');
    if (!b || !listTable() || !listTable().contains(b)) { return; }
    var k = b.getAttribute('data-sort');
    if (listState.sort === k) { listState.dir = -listState.dir; }
    else { listState.sort = k; listState.dir = (k === 'lag' || k === 'rate') ? -1 : 1; }
    applyList(); syncListURL();
  });
  document.addEventListener('input', function (ev) {
    if (!ev.target) { return; }
    if (ev.target.id === 'pl-filter') { listState.q = ev.target.value; applyList(); syncListURL(); }
    if (ev.target.id === 'pl-tags') { listState.tags = ev.target.value; applyList(); syncListURL(); }
  });
  document.addEventListener('change', function (ev) {
    var id = ev.target && ev.target.id;
    FILTERS.forEach(function (f) { if (id === f[1] && id !== 'pl-filter') { listState[f[0]] = ev.target.value; applyList(); syncListURL(); } });
  });
  applyList();

  // ---- Tables tab: status chips, search and sort; survive the periodic refresh (the state lives here, not in the DOM) ----
  var tblState = { f: 'all', q: '', sort: 'ord', dir: 1, since: '', rows: '' };
  // tblDefaultDir: the direction a sort starts with (largest/newest first for the measures), as on the server.
  function tblDefaultDir(k) { return (k === 'pct' || k === 'rows' || k === 'last' || k === 'changes') ? -1 : 1; }
  var SINCE = { '5m': 300, '15m': 900, '1h': 3600, '6h': 21600, '24h': 86400, '7d': 604800 };
  // tblSince: the "Last sync" filter of one row (data-last: Unix ms of the last CDC change, -1 none).
  function tblSince(r, now) {
    var f = tblState.since;
    if (!f) { return true; }
    var last = parseFloat(r.getAttribute('data-last'));
    if (isNaN(last)) { last = -1; }
    if (f === 'none') { return last < 0; }
    if (f === 'idle24h') { return last < 0 || now - last > 86400000; }
    if (f === 'quiet') { return r.getAttribute('data-quiet') === '1'; } // the server's quiet-table rule
    return last >= 0 && SINCE[f] !== undefined && now - last <= SINCE[f] * 1000;
  }
  // tblRows: the "Rows" filter ("min-max", either side optional) on data-rows.
  function tblRows(r) {
    var f = tblState.rows;
    if (!f) { return true; }
    var parts = f.split('-'), n = parseFloat(r.getAttribute('data-rows')) || 0;
    var lo = parts[0] === '' ? 0 : parseFloat(parts[0]), hi = parts[1] === '' || parts[1] === undefined ? Infinity : parseFloat(parts[1]);
    return n >= lo && n <= hi;
  }
  function applyTables() {
    var table = document.getElementById('tables-table');
    if (!table) { return; }
    // Paged list (many tables): the server filters, sorts and pages; nothing to do here.
    if (table.hasAttribute('data-paged')) { return; }
    var body = table.tBodies[0];
    var rows = Array.prototype.slice.call(body.querySelectorAll('tr[data-table]'));
    var qEl = document.getElementById('tb-filter'), sEl = document.getElementById('tb-sort');
    var siEl = document.getElementById('tb-since'), rEl = document.getElementById('tb-rows');
    if (qEl && qEl.value !== tblState.q) { qEl.value = tblState.q; }
    if (sEl && sEl.value !== tblState.sort) { sEl.value = tblState.sort; }
    if (siEl && siEl.value !== tblState.since) { siEl.value = tblState.since; }
    if (rEl && rEl.value !== tblState.rows) { rEl.value = tblState.rows; }
    // Tables without a value (no ETA, no change recorded: -1) stay at the end in both directions.
    var key = tblState.sort, dir = tblState.dir;
    rows.sort(function (a, b) {
      var x, y, oa = parseFloat(a.getAttribute('data-ord')), ob = parseFloat(b.getAttribute('data-ord'));
      if (key === 'name') { return dir * a.getAttribute('data-table').localeCompare(b.getAttribute('data-table')); }
      if (key === 'ord') { return dir * (oa - ob); }
      x = parseFloat(a.getAttribute('data-' + key)); y = parseFloat(b.getAttribute('data-' + key));
      if (key === 'eta' || key === 'last') {
        var xn = !(x >= 0) || (key === 'eta' && x === 0), yn = !(y >= 0) || (key === 'eta' && y === 0);
        if (xn !== yn) { return xn ? 1 : -1; }
      }
      if (x !== y) { return dir * (x < y ? -1 : 1); }
      return oa - ob;
    });
    Array.prototype.forEach.call(table.querySelectorAll('th[aria-sort]'), function (th) {
      var b = th.querySelector('[data-tsort]');
      th.setAttribute('aria-sort', b && b.getAttribute('data-tsort') === key ? (dir > 0 ? 'ascending' : 'descending') : 'none');
    });
    var anchor = body.querySelector('tr.nomatch');
    rows.forEach(function (r) { body.insertBefore(r, anchor); });
    var q = tblState.q.trim().toLowerCase(), shown = 0, now = Date.now() + (window.strandSkew || 0);
    rows.forEach(function (r) {
      var ok = (tblState.f === 'all' || r.getAttribute('data-state') === tblState.f) &&
        (!q || r.getAttribute('data-table').toLowerCase().indexOf(q) >= 0) && tblSince(r, now) && tblRows(r);
      r.hidden = !ok;
      if (ok) { shown++; }
    });
    var nm = body.querySelector('tr.nomatch');
    if (nm) { nm.hidden = !(rows.length > 0 && shown === 0); }
    tblCSVHref();
    var cnt = document.getElementById('tb-count');
    if (cnt) { cnt.textContent = (tblState.f !== 'all' || q || tblState.since || tblState.rows) ? shown + ' of ' + rows.length + ' shown' : rows.length + ' tables'; }
    Array.prototype.forEach.call(document.querySelectorAll('[data-tfilter]'), function (c) {
      c.setAttribute('aria-pressed', c.getAttribute('data-tfilter') === tblState.f ? 'true' : 'false');
    });
  }
  // tblCSVHref: the "Export CSV" link of the inline list carries the filters and the sort shown in the browser
  // (same parameters as the paged list: tq, tstate, tsince, trows, tsort, tdir).
  function tblCSVHref() {
    var a = document.getElementById('tb-csv'), base = a && a.getAttribute('data-csv-base');
    if (!base) { return; }
    var p = [], add = function (k, v) { if (v) { p.push(k + '=' + encodeURIComponent(v)); } };
    add('tq', tblState.q.trim()); add('tstate', tblState.f === 'all' ? '' : tblState.f); add('tsince', tblState.since); add('trows', tblState.rows);
    add('tsort', tblState.sort === 'ord' ? '' : tblState.sort);
    if (tblState.dir !== tblDefaultDir(tblState.sort)) { add('tdir', tblState.dir > 0 ? 'asc' : 'desc'); }
    a.setAttribute('href', base + (p.length ? '?' + p.join('&') : ''));
  }
  document.addEventListener('click', function (ev) {
    var t = ev.target && ev.target.closest ? ev.target : null;
    if (!t) { return; }
    var chip = t.closest('[data-tfilter]');
    if (chip) {
      var f = chip.getAttribute('data-tfilter');
      tblState.f = (tblState.f === f && f !== 'all') ? 'all' : f; // a second click on the active chip clears it
      applyTables();
    } else if (t.closest('button[data-tsort]')) { // inline list: a header click sorts, a second click reverses
      var k = t.closest('button[data-tsort]').getAttribute('data-tsort');
      if (tblState.sort === k) { tblState.dir = -tblState.dir; } else { tblState.sort = k; tblState.dir = tblDefaultDir(k); }
      applyTables();
    } else if (t.closest('#tb-clear')) {
      tblState.f = 'all'; tblState.q = ''; tblState.since = ''; tblState.rows = ''; applyTables();
    }
  });
  document.addEventListener('input', function (ev) {
    if (ev.target && ev.target.id === 'tb-filter') { tblState.q = ev.target.value; applyTables(); }
  });
  document.addEventListener('change', function (ev) {
    if (ev.target && ev.target.id === 'tb-sort') { tblState.sort = ev.target.value; tblState.dir = tblDefaultDir(ev.target.value); applyTables(); }
    if (ev.target && ev.target.id === 'tb-psort') { var pd = document.getElementById('tb-pdir'); if (pd) { pd.remove(); } }
    if (ev.target && ev.target.id === 'tb-since') { tblState.since = ev.target.value; applyTables(); }
    if (ev.target && ev.target.id === 'tb-rows') { tblState.rows = ev.target.value; applyTables(); }
    if (ev.target && (ev.target.id === 'tb-psort' || ev.target.id === 'tb-psince' || ev.target.id === 'tb-prows') && ev.target.form) { ev.target.form.submit(); }
  });
  applyTables();

  // ---- colour theme: auto (system) -> light -> dark. Signed in, the choice is saved on the account
  // (PUT /api/v2/account/preferences) and the server renders it; it is also kept in localStorage for the
  // sign-in page. theme.js applies it before first paint.
  var themeBtn = document.getElementById('theme-toggle');
  var root = document.documentElement;
  function currentTheme() {
    var p = root.getAttribute('data-theme-pref');
    if (p === 'auto' || p === 'light' || p === 'dark') { return p; }
    var t = null;
    try { t = localStorage.getItem('strand-theme'); } catch (e) { t = null; }
    return t === 'light' || t === 'dark' ? t : 'auto';
  }
  function paintTheme(t) {
    if (t === 'auto') { root.removeAttribute('data-theme'); } else { root.setAttribute('data-theme', t); }
    if (!themeBtn) { return; }
    var label = { auto: 'Auto', light: 'Light', dark: 'Dark' }[t];
    var use = themeBtn.querySelector('use'), txt = themeBtn.querySelector('.tlabel');
    if (use) { use.setAttribute('href', '/static/icons.svg#i-' + { auto: 'auto', light: 'sun', dark: 'moon' }[t]); }
    if (txt) { txt.textContent = label; }
    themeBtn.setAttribute('aria-label', 'Colour theme: ' + label.toLowerCase() + (t === 'auto' ? ' (follows the system)' : '') + '. Click to change.');
  }
  function saveTheme(t) {
    try { if (t === 'auto') { localStorage.removeItem('strand-theme'); } else { localStorage.setItem('strand-theme', t); } } catch (e) { /* storage blocked */ }
    if (!root.hasAttribute('data-theme-pref')) { return; }
    root.setAttribute('data-theme-pref', t);
    var meta = document.querySelector('meta[name="csrf-token"]');
    fetch('/api/v2/account/preferences', {
      method: 'PUT', credentials: 'same-origin',
      headers: { 'Content-Type': 'application/json', 'X-CSRF-Token': meta ? meta.content : '' },
      body: JSON.stringify({ theme: t })
    }).catch(function () { /* offline: the choice stays for this page and in this browser */ });
  }
  if (themeBtn) {
    themeBtn.addEventListener('click', function () {
      var next = { auto: 'light', light: 'dark', dark: 'auto' }[currentTheme()];
      paintTheme(next);
      saveTheme(next);
    });
  }
  paintTheme(currentTheme());

  // User menu: close on outside click or Escape.
  document.addEventListener('click', function (ev) {
    var um = document.getElementById('usermenu');
    if (um && um.open && !um.contains(ev.target)) { um.open = false; }
  });
  // Row overflow menus (<details class="rowmenu">): one open at a time; close on outside click or Escape.
  document.addEventListener('click', function (ev) {
    document.querySelectorAll('details.rowmenu[open]').forEach(function (d) { if (!d.contains(ev.target)) { d.open = false; } });
  });
  document.addEventListener('keydown', function (ev) {
    if (ev.key !== 'Escape') { return; }
    document.querySelectorAll('details.rowmenu[open]').forEach(function (d) { d.open = false; var s = d.querySelector('summary'); if (s && d.contains(document.activeElement)) { s.focus(); } });
  });
  document.addEventListener('keydown', function (ev) {
    var um = document.getElementById('usermenu');
    if (ev.key === 'Escape' && um && um.open) { um.open = false; var s = um.querySelector('summary'); if (s) { s.focus(); } }
  });

  // Arrow keys / Home / End move between the page sections (tabs).
  document.addEventListener('keydown', function (ev) {
    var el = ev.target;
    if (!el || !el.closest) { return; }
    var tabNav = el.closest('[role=tablist]');
    if (!tabNav) { return; }
    if (el.tagName !== 'A' && el.getAttribute('role') !== 'tab' && !el.classList.contains('tab')) { return; }
    var links = Array.prototype.slice.call(tabNav.querySelectorAll('a, button, [role="tab"], .tab'));
    var i = links.indexOf(el), n = -1;
    if (ev.key === 'ArrowRight') { n = (i + 1) % links.length; }
    else if (ev.key === 'ArrowLeft') { n = (i - 1 + links.length) % links.length; }
    else if (ev.key === 'Home') { n = 0; }
    else if (ev.key === 'End') { n = links.length - 1; }
    if (n >= 0) {
      ev.preventDefault();
      links[n].focus();
      if (links[n].tagName === 'BUTTON' || (links[n].hasAttribute('role') && links[n].getAttribute('role') === 'tab' && !links[n].href)) {
        links[n].click();
      }
    }
  });

  // Client-side in-page tab switching for tabs specifying data-tab-target
  document.addEventListener('click', function (ev) {
    var tab = ev.target.closest('nav.tabs [data-tab-target]');
    if (!tab) return;
    var target = tab.getAttribute('data-tab-target');
    if (!target) return;
    ev.preventDefault();
    var nav = tab.closest('nav.tabs');
    if (nav) {
      nav.querySelectorAll('[data-tab-target]').forEach(function (t) {
        t.classList.remove('active');
        t.setAttribute('aria-selected', 'false');
      });
      tab.classList.add('active');
      tab.setAttribute('aria-selected', 'true');
    }
    document.querySelectorAll('[data-tab-content]').forEach(function (section) {
      if (section.getAttribute('data-tab-content') === target) {
        section.hidden = false;
      } else {
        section.hidden = true;
      }
    });
  });

  if (seconds > 0) { setInterval(refresh, seconds * 1000); }
  // Hooks for /static/live.js (the SSE client): structural refresh, re-attach after a swap, table filters.
  window.strandConsole = { refresh: refresh, onSwap: onSwap, applyTables: applyTables, applyList: applyList, editing: editing, selecting: selecting, toast: toast, confirm: confirmDialog };

  // Helper that renders standard API {error, fields} into an inline alert + field errors.
  function renderApiErrors(container, res) {
    if (!container) return;
    var oldAlert = container.querySelector('.alert-error');
    if (oldAlert) { oldAlert.remove(); }
    container.querySelectorAll('.field-error').forEach(function (el) {
      el.textContent = '';
      el.hidden = true;
    });
    if (!res) return;
    var errText = res.error || (typeof res === 'string' ? res : '');
    if (errText) {
      var alert = document.createElement('div');
      alert.className = 'alert alert-error';
      alert.setAttribute('role', 'alert');
      alert.textContent = errText;
      container.insertBefore(alert, container.firstChild);
    }
    if (res.fields && typeof res.fields === 'object') {
      Object.keys(res.fields).forEach(function (field) {
        var input = container.querySelector('[name="' + field + '"]');
        if (input) {
          var fieldWrap = input.closest('.field, .form-field') || input.parentElement;
          var errSpan = fieldWrap ? fieldWrap.querySelector('.field-error') : null;
          if (!errSpan && fieldWrap) {
            errSpan = document.createElement('span');
            errSpan.className = 'field-error';
            fieldWrap.appendChild(errSpan);
          }
          if (errSpan) {
            errSpan.textContent = res.fields[field];
            errSpan.hidden = false;
          }
        }
      });
    }
  }
  window.strandRenderApiErrors = renderApiErrors;

  // ---- toast and confirmation dialog (no inline script: everything is wired here) ----
  var toastEl = document.getElementById('toast');
  var toastTimer = null;
  // A notice left by the previous page (e.g. "pipeline created") before it navigated here.
  function showFlash() {
    var raw = null;
    try { raw = sessionStorage.getItem('strand-flash'); sessionStorage.removeItem('strand-flash'); } catch (e) { return; }
    if (!raw) { return; }
    try { var f = JSON.parse(raw); if (f && f.msg) { toast(String(f.msg), !!f.ok); } } catch (e) { /* ignore */ }
  }
  // Success toasts hide after 4 s; an error stays until it is dismissed (button, click or Esc).
  function toast(msg, ok) {
    if (!toastEl) { return; }
    toastEl.textContent = msg;
    toastEl.className = 'toast ' + (ok ? 'ok' : 'bad');
    toastEl.setAttribute('role', ok ? 'status' : 'alert');
    var x = document.createElement('button');
    x.type = 'button'; x.className = 'iconbtn toast-close'; x.setAttribute('aria-label', 'Dismiss notification');
    x.innerHTML = '<svg class="ic" aria-hidden="true" focusable="false"><use href="/static/icons.svg#i-close"/></svg>';
    x.addEventListener('click', function (ev) { ev.stopPropagation(); toastEl.hidden = true; clearTimeout(toastTimer); });
    toastEl.appendChild(x);
    toastEl.hidden = false;
    clearTimeout(toastTimer);
    if (ok) { toastTimer = setTimeout(function () { toastEl.hidden = true; }, 4000); }
  }

  showFlash();
  if (toastEl) { toastEl.addEventListener('click', function () { if (toastEl.classList.contains('ok')) { toastEl.hidden = true; } }); }
  document.addEventListener('keydown', function (ev) {
    if (ev.key === 'Escape' && toastEl && !toastEl.hidden && !document.querySelector('dialog[open]')) { toastEl.hidden = true; }
  });
  var dlg = document.getElementById('confirm');
  function confirmDialog(message, retype, opts) {
    opts = opts || {};
    return new Promise(function (resolve) {
      if (!dlg || typeof dlg.showModal !== 'function') { resolve(window.confirm(message)); return; }
      var msg = document.getElementById('confirm-msg');
      var box = document.getElementById('confirm-retype');
      var nameEl = document.getElementById('confirm-name');
      var input = document.getElementById('confirm-input');
      var ok = document.getElementById('confirm-ok');
      var cancel = document.getElementById('confirm-cancel');
      var form = document.getElementById('confirm-form');
      var opener = document.activeElement;
      var titleEl = document.getElementById('confirm-title');
      if (titleEl) { titleEl.textContent = opts.title || (opts.danger ? 'Confirm irreversible action' : 'Confirm action'); }
      ok.textContent = opts.ok || 'Confirm';
      ok.classList.toggle('danger', opts.danger === undefined ? !!retype : opts.danger);
      msg.textContent = message;
      input.value = '';
      box.hidden = !retype;
      nameEl.textContent = retype || '';
      ok.disabled = !!retype;
      function onInput() { ok.disabled = !!retype && input.value !== retype; }
      function onSubmit(e) { if (retype && input.value !== retype) { e.preventDefault(); } }
      function onCancel() { dlg.close('cancel'); }
      // Keep Tab inside the dialog (showModal also makes the page inert; this covers browsers that let focus reach the UI).
      function onKey(e) {
        if (e.key !== 'Tab') { return; }
        var f = Array.prototype.filter.call(dlg.querySelectorAll('button, input, [href], select, textarea'), function (x) { return !x.disabled && !x.hidden && !x.closest('[hidden]'); });
        if (!f.length) { return; }
        var first = f[0], last = f[f.length - 1];
        if (e.shiftKey && document.activeElement === first) { e.preventDefault(); last.focus(); }
        else if (!e.shiftKey && document.activeElement === last) { e.preventDefault(); first.focus(); }
      }
      function onClose() {
        dlg.removeEventListener('keydown', onKey);
        if (opener && opener.focus && document.contains(opener)) { try { opener.focus(); } catch (e) { /* element gone */ } }
        input.removeEventListener('input', onInput);
        form.removeEventListener('submit', onSubmit);
        cancel.removeEventListener('click', onCancel);
        dlg.removeEventListener('close', onClose);
        resolve(dlg.returnValue === 'ok' ? (retype ? input.value : true) : false);
      }
      input.addEventListener('input', onInput);
      form.addEventListener('submit', onSubmit);
      cancel.addEventListener('click', onCancel);
      dlg.addEventListener('close', onClose);
      dlg.addEventListener('keydown', onKey);
      dlg.returnValue = '';
      dlg.showModal();
      if (retype) { input.focus(); } else { cancel.focus(); }
    });
  }

  window.strandConfirm = confirmDialog;
  window.strandToast = toast;

  // Forms with class "act": data-action, data-pipeline, optional data-confirm and data-retype (pipeline name).
  function collect(form) {
    var body = {};
    Array.prototype.forEach.call(form.elements, function (el) {
      if (!el.name || el.disabled) { return; }
      if (el.type === 'checkbox' || el.type === 'radio') {
        if (!el.checked) { return; }
      }
      var v = (el.value || '').trim();
      if (v === '') { return; }
      body[el.name] = body[el.name] ? body[el.name] + ',' + v : v;
    });
    return body;
  }

  function runAction(form, body, action) {
    action = action || form.getAttribute('data-action');
    var url = '/api/v1/pipelines/' + encodeURIComponent(form.getAttribute('data-pipeline')) + '/actions/' + encodeURIComponent(action);
    var buttons = Array.prototype.filter.call(form.querySelectorAll('button'), function (b) { return !b.disabled; });
    Array.prototype.forEach.call(buttons, function (b) { b.disabled = true; });
    form.setAttribute('aria-busy', 'true');
    toast('Running ' + action + '...', true);
    api('POST', url, body).then(function (r) {
      return r.json().then(function (j) { return { status: r.status, j: j }; }, function () { return { status: r.status, j: {} }; });
    }).then(function (res) {
      if (res.status === 401) { location.href = '/login'; return; }
      if (res.status >= 200 && res.status < 300) {
        form.removeAttribute('data-dirty');
        if (res.j.job_id && !form.hasAttribute('data-stay')) { location.href = '/jobs/' + res.j.job_id; return; }
        // Add tables: open the Tables tab on the rows of the tables just added (state and seed progress).
        var started = action === 'snapshot-add' && res.j.data && res.j.data.started;
        if (started && started.length) {
          location.href = '/pipelines/' + encodeURIComponent(form.getAttribute('data-pipeline')) + '/tables?focus=' + encodeURIComponent(started.join(','));
          return;
        }
        toast(action + ': ' + (res.j.message || 'ok'), true);
        if (action === 'delete') {
          setTimeout(function () { location.href = '/'; }, 1000);
          return;
        }
        setTimeout(function () { refresh(true); }, 1500);
      } else {
        renderApiErrors(form, res.j);
        toast(action + ' failed (' + res.status + '): ' + (res.j.error || 'error'), false);
      }
    }).catch(function (e) {
      toast(action + ' failed: ' + e, false);
    }).then(function () {
      form.removeAttribute('aria-busy');
      Array.prototype.forEach.call(buttons, function (b) { b.disabled = false; });
    });
  }

  document.addEventListener('submit', function (ev) {
    var form = ev.target;
    if (!form) { return; }
    var confirmUser = form.getAttribute('data-confirm-user');
    if (confirmUser) {
      ev.preventDefault();
      confirmDialog('Delete user ' + confirmUser + '? This action cannot be undone.', confirmUser, { title: 'Delete user', ok: 'Delete user', danger: true }).then(function (res) {
        if (!res) { return; }
        form.removeAttribute('data-confirm-user');
        form.submit();
      });
      return;
    }
    var plain = form.getAttribute && form.getAttribute('data-confirm-plain');
    if (plain) {
      ev.preventDefault();
      confirmDialog(plain, null, { title: form.getAttribute('data-confirm-title') || 'Confirm', ok: form.getAttribute('data-confirm-label') || 'OK', danger: true }).then(function (res) {
        if (!res) { return; }
        form.removeAttribute('data-confirm-plain');
        form.submit();
      });
      return;
    }
    if (!form.classList || !form.classList.contains('act')) { return; }
    if (form.id === 'new-pipeline-form' || !form.getAttribute('data-pipeline')) { return; }
    ev.preventDefault();
    var body = collect(form);
    // A form may have several submit buttons, each its own action (data-do) with its own dialogs.
    var src = ev.submitter && ev.submitter.hasAttribute('data-do') ? ev.submitter : form;
    var act = src === form ? null : src.getAttribute('data-do');
    var message = src.getAttribute('data-confirm');
    if (!message) { runAction(form, body, act); return; }
    var retype = src.getAttribute('data-retype') || '';
    var opts = {};
    var action = act || form.getAttribute('data-action');
    if (src.hasAttribute('data-confirm-title')) { opts.title = src.getAttribute('data-confirm-title'); }
    if (src.hasAttribute('data-confirm-label')) { opts.ok = src.getAttribute('data-confirm-label'); }
    if (src.hasAttribute('data-confirm-danger') || action === 'stop') { opts.danger = src.getAttribute('data-confirm-danger') === 'true'; }
    confirmDialog(message, retype, opts).then(function (res) {
      if (!res) { return; }
      if (retype) { body.confirm_name = retype; }
      // Failover: a second, separate dialog that must be retyped again.
      var msg2 = src.getAttribute('data-confirm2');
      if (!msg2) { runAction(form, body, act); return; }
      confirmDialog(msg2, retype).then(function (res2) {
        if (!res2) { return; }
        body.confirm_name2 = retype;
        runAction(form, body, act);
      });
    });
  });

  // Buttons with data-fill-form/name/value copy a suggested value into a form field (promote decision).
  document.addEventListener('click', function (ev) {
    var b = ev.target && ev.target.closest && ev.target.closest('[data-fill-form]');
    if (!b) { return; }
    var f = document.getElementById(b.getAttribute('data-fill-form'));
    var el = f && f.elements[b.getAttribute('data-fill-name')];
    if (!el) { return; }
    el.value = b.getAttribute('data-fill-value') || '';
    f.setAttribute('data-dirty', '1');
    el.focus();
    toast('Suggested values copied into ' + b.getAttribute('data-fill-name'), true);
  });

  document.addEventListener('input', function (ev) {
    var form = ev.target && ev.target.form;
    if (form) { form.setAttribute('data-dirty', '1'); }
  });
  document.addEventListener('change', function (ev) {
    var form = ev.target && ev.target.form;
    if (form) { form.setAttribute('data-dirty', '1'); }
  });

  // Filter only the lines currently loaded, using the same controls for job and pipeline logs.
  var rawLogs = new WeakMap();
  function logLevel(line) {
    var value;
    var text = line.trimStart();
    if (text.startsWith('{')) {
      try { value = JSON.parse(text).level; } catch (e) { /* unstructured output */ }
    }
    if (!value) {
      var match = /(?:^|\s)level="?([a-z]+)\b/i.exec(text) ||
        /^(?:\d{4}-\d{2}-\d{2}[T ][^ ]+\s+)?\[?(error|warn(?:ing)?|info|debug|fatal|panic|notice)\]?(?:[ :\[]|$)/i.exec(text);
      value = match && match[1];
    }
    var level = String(value || '').toUpperCase();
    if (level === 'WARNING') { return 'WARN'; }
    if (level === 'FATAL' || level === 'PANIC') { return 'ERROR'; }
    if (level === 'NOTICE') { return 'INFO'; }
    return ['ERROR', 'WARN', 'INFO', 'DEBUG'].includes(level) ? level : 'UNKNOWN';
  }
  function paintLog(pre, raw) {
    if (!pre) { return; }
    if (raw !== undefined) { rawLogs.set(pre, raw); }
    else if (!rawLogs.has(pre)) { rawLogs.set(pre, pre.textContent); }
    var queryInput = document.getElementById('log-query'), levelSelect = document.getElementById('log-level');
    if (!queryInput || !levelSelect) { if (raw !== undefined) { pre.textContent = raw; } return; }
    var query = queryInput.value.trim().toLowerCase(), level = levelSelect.value;
    var count = document.getElementById('log-match-count');
    var all = rawLogs.get(pre);
    var text = all;
    if (query || level) {
      var lines = all === '(no log lines)' || !all ? [] : all.replace(/\n$/, '').split('\n');
      var matches = lines.filter(function (line) {
        return (!level || logLevel(line) === level) && (!query || line.toLowerCase().includes(query));
      });
      text = matches.length ? matches.join('\n') + '\n' : 'No matching log lines';
      var status = matches.length + ' of ' + lines.length + ' loaded lines';
      if (count.textContent !== status) { count.textContent = status; }
    } else if (count.textContent) {
      count.textContent = '';
    }
    if (pre.textContent !== text) { pre.textContent = text; }
  }
  window.strandConsole.paintLog = paintLog;
  window.strandConsole.rawLog = function (pre) { return rawLogs.has(pre) ? rawLogs.get(pre) : pre.textContent; };
  document.addEventListener('input', function (ev) {
    if (ev.target.id === 'log-query') { paintLog(document.querySelector('[data-raw-log]')); }
  });
  document.addEventListener('change', function (ev) {
    if (ev.target.id === 'log-level') { paintLog(document.querySelector('[data-raw-log]')); }
  });

  // ---- live job output: poll the offset endpoint until the job ends ----
  var out = document.getElementById('joboutput');
  if (out) {
    var jobId = out.getAttribute('data-job');
    var offset = parseInt(out.getAttribute('data-offset') || '0', 10);
    var wasRunning = out.getAttribute('data-running') === 'true';
    var poll = function () {
      fetch('/api/v1/jobs/' + encodeURIComponent(jobId) + '/output?offset=' + offset, { credentials: 'same-origin' })
        .then(function (r) { if (r.status === 401) { location.href = '/login'; return null; } return r.ok ? r.json() : null; })
        .then(function (j) {
          if (!j) { setTimeout(poll, 3000); return; }
          if (j.data) {
            var stick = out.scrollTop + out.clientHeight >= out.scrollHeight - 20;
            paintLog(out, window.strandConsole.rawLog(out) + j.data);
            if (stick) { out.scrollTop = out.scrollHeight; }
          }
          offset = j.offset;
          if (j.running) { setTimeout(poll, 1000); } else if (wasRunning) { location.reload(); }
        })
        .catch(function () { setTimeout(poll, 3000); });
    };
    if (wasRunning) { setTimeout(poll, 800); }
  }

  // ---- Config editing and .env (M5) ----
  document.addEventListener('click', function (ev) {
    var t = ev.target;
    if (!t) return;
    if (t.id === 'tuning-btn-diff' || t.id === 'tuning-btn-save') {
      var tform = document.getElementById('tuning-form');
      var tp = tform ? tform.getAttribute('data-pipeline') : '';
      if (!tp) return;
      var dry = t.id === 'tuning-btn-diff';
      var body = {
        dry_run: dry,
        restart: !dry && !!(document.getElementById('tuning-restart') || {}).checked,
        force: !dry && !!(document.getElementById('tuning-force') || {}).checked
      };
      // Only the fields the operator changed: an untouched field keeps the file's value as written (a value
      // the form would spell differently, an ${VAR}, or a change made elsewhere since the page loaded).
      Array.prototype.forEach.call(tform.querySelectorAll('[data-tuning]'), function (el) {
        var v = el.value.trim();
        if (v !== (el.getAttribute('data-orig') || '').trim()) {
          body[el.getAttribute('data-tuning')] = v; // rỗng = bỏ khóa (về mặc định)
        }
      });
      body.base_revision = tform.getAttribute('data-revision') || '';
      Array.prototype.forEach.call(tform.querySelectorAll('[data-error-for]'), function (el) { el.hidden = true; el.textContent = ''; });
      Array.prototype.forEach.call(tform.querySelectorAll('[aria-invalid]'), function (el) { el.removeAttribute('aria-invalid'); });
      var rbox = document.getElementById('tuning-result');
      var rtitle = document.getElementById('tuning-result-title');
      var rbody = document.getElementById('tuning-changes');
      var rout = document.getElementById('tuning-validate-output');
      function shown(v) { return v === '' || v == null ? '(default)' : v; }
      toast(dry ? 'Checking...' : 'Saving settings...', true);
      api('POST', '/api/v1/pipelines/' + encodeURIComponent(tp) + '/tuning', body)
        .then(function (r) { return r.json().then(function (j) { return { ok: r.ok, j: j }; }); })
        .then(function (res) {
          if (!res.ok) {
            var fields = res.j.fields || {};
            var first = null;
            Object.keys(fields).forEach(function (k) {
              var er = tform.querySelector('[data-error-for="' + k + '"]');
              var inp = tform.querySelector('[data-tuning="' + k + '"]');
              if (er) { er.textContent = fields[k]; er.hidden = false; }
              if (inp) { inp.setAttribute('aria-invalid', 'true'); first = first || inp; }
            });
            if (first) { first.focus(); }
            if (rbox && rout && !Object.keys(fields).length) {
              rbox.hidden = false; rtitle.textContent = 'Not saved'; rbody.innerHTML = '';
              rout.hidden = false; rout.textContent = res.j.error || 'error';
            }
            toast(Object.keys(fields).length ? 'Some values are not valid' : (res.j.error || 'error'), false);
            return;
          }
          var ch = res.j.changes || [];
          if (rbox) {
            rbox.hidden = false;
            rtitle.textContent = ch.length ? (dry ? 'Changes to save' : 'Saved changes') : 'No changes';
            rbody.innerHTML = ch.map(function (c) {
              return '<tr><td>' + escHtml(c.section + ': ' + c.label) + '</td><td class="mono">' + escHtml(shown(c.before)) + '</td><td class="mono">' + escHtml(shown(c.after)) + '</td></tr>';
            }).join('');
            var failed = res.j.valid === false || (!dry && res.j.output && res.j.ok === false);
            rout.hidden = !res.j.output;
            rout.textContent = res.j.output ? ((failed ? 'Validation failed:\n' : 'Validation:\n') + res.j.output) : '';
          }
          if (dry) {
            toast(res.j.valid === false ? 'Validation failed: see the details below the form' : (ch.length ? 'Validation passed' : 'No changes'), res.j.valid !== false);
          } else {
            toast(res.j.message || 'Saved', true);
            tform.removeAttribute('data-dirty');
            if (res.j.changed && res.j.changed.length) setTimeout(function () { location.reload(); }, 2000);
          }
        })
        .catch(function (err) { toast('Tuning error: ' + err, false); });
    } else if (t.id === 'env-btn-save') {
      var form = document.getElementById('env-edit-form');
      var p = form ? form.getAttribute('data-pipeline') : '';
      if (!p) return;
      var entries = {};
      var inputs = form.querySelectorAll('input[data-key]');
      Array.prototype.forEach.call(inputs, function (inp) {
        var k = inp.getAttribute('data-key');
        var v = inp.value;
        entries[k] = v;
      });
      var newK = document.getElementById('env-new-key');
      var newV = document.getElementById('env-new-val');
      if (newK && newV && newK.value.trim()) {
        entries[newK.value.trim()] = newV.value;
      }
      toast('Saving credentials…', true);
      api('POST', '/api/v1/pipelines/' + encodeURIComponent(p) + '/env', { entries: entries })
        .then(function (r) { return r.json().then(function (j) { return { ok: r.ok, j: j }; }); })
        .then(function (res) {
          if (res.ok) {
            toast('Credentials saved.', true);
            setTimeout(function () { location.reload(); }, 1200);
          } else {
            toast('Could not save credentials: ' + (res.j.error || 'error'), false);
          }
        })
        .catch(function (err) { toast('Could not save credentials: ' + err, false); });
    }
  });

  // ---- New pipeline form handler (M5) ----
  function escHtml(x) {
    return String(x == null ? '' : x).replace(/&/g, '&amp;').replace(/</g, '&lt;').replace(/>/g, '&gt;').replace(/"/g, '&quot;');
  }
  // Form tạo pipeline: chỉ hiện ô hợp với cặp engine; ô bị ẩn thì disabled nên không được gửi.
  function npSetup(form) {
    var from = document.getElementById('np-from'), to = document.getElementById('np-to');
    if (!from || !to) return;
    function engineOf(v) { return v === 'postgres' ? 'postgres' : (v === 'mongodb' ? 'mongodb' : 'mysql'); }
    // cond: "src:a,b" hoặc "dst:x", nhiều điều kiện nối bằng ";" phải cùng đúng ("src:mysql;dst:postgres").
    function matches(cond, src, dst) {
      return cond.split(';').every(function (c) {
        var kv = c.split(':'), vals = kv[1].split(',');
        return vals.indexOf(kv[0] === 'src' ? src : dst) >= 0;
      });
    }
    function setPort(el, eng) {
      if (el && !el.dataset.touched && el.dataset[eng]) el.value = el.dataset[eng];
    }
    ['np-src-port', 'np-dst-port'].forEach(function (id) {
      var el = document.getElementById(id);
      if (el) el.addEventListener('input', function () { el.dataset.touched = '1'; });
    });
    function val(name) {
      var el = form.querySelector('[name="' + name + '"]:not([disabled])');
      return el ? el.value.trim() : '';
    }
    function preview() {
      var src = from.value, out = document.getElementById('np-preview');
      if (!out) return;
      var inc = val('include'), exc = val('exclude'), what;
      if (src === 'mongodb') {
        var mdbs = val('source_database').split(',').map(function (x) { return x.trim(); }).filter(Boolean);
        what = (inc || ((mdbs.length ? mdbs.map(function (d) { return d + '.*'; }).join(', ') : '?.*') + ' (every collection)')) + (exc ? '  except ' + exc : '') +
          (mdbs.length > 1 ? '  ->  MongoDB databases of the same names' : '  ->  MongoDB database ' + (val('target_mongo_database') || mdbs[0] || '?'));
        out.textContent = what;
        return;
      }
      if (inc) {
        what = inc;
      } else if (src === 'postgres') {
        what = (val('schema') || 'public') + '.* (every table in schema ' + (val('schema') || 'public') + ' of database ' + (val('database') || '?') + ')';
      } else {
        var dbs = val('database').split(',').map(function (x) { return x.trim(); }).filter(Boolean);
        what = dbs.length ? dbs.map(function (d) { return d === '*' ? '*.* (all databases)' : d + '.*'; }).join(', ') : '(enter a database)';
      }
      if (exc) what += '  except ' + exc;
      var dst = to.value;
      if (dst === 'postgres') {
        var tdb = val('target_pg_database') || (src === 'postgres' ? val('database') : (val('database').split(',')[0] || '').trim());
        what += (tdb && tdb !== '*') ? '  ->  PostgreSQL database ' + tdb : '  ->  PostgreSQL: enter the Target database in step 3';
      } else {
        what += '  ->  MySQL (same database names; checkpoint in ' + (val('target_database') || 'strand') + ')';
      }
      out.textContent = what;
    }
    function apply() {
      var src = from.value;
      // Cặp được hỗ trợ: PG chỉ sang PG, MariaDB chỉ sang MySQL.
      var firstOK = null;
      Array.prototype.forEach.call(to.options, function (o) {
        var ok = (o.dataset.from || '').split(' ').indexOf(src) >= 0;
        o.disabled = !ok; o.hidden = !ok;
        if (ok && !firstOK) firstOK = o;
      });
      if (to.selectedOptions[0] && to.selectedOptions[0].disabled && firstOK) to.value = firstOK.value;
      var note = document.getElementById('np-pair-note');
      if (note) note.textContent = src === 'postgres' ? 'PostgreSQL can only be copied to PostgreSQL.' : (src === 'mariadb' ? 'MariaDB can only be copied to MySQL.' : (src === 'mongodb' ? 'MongoDB can only be copied to MongoDB.' : ''));
      var dst = to.value;
      form.querySelectorAll('[data-when]').forEach(function (el) {
        var on = matches(el.dataset.when, src, dst);
        el.hidden = !on;
        el.querySelectorAll('input, select, textarea').forEach(function (i) { i.disabled = !on; });
      });
      setPort(document.getElementById('np-src-port'), engineOf(src));
      setPort(document.getElementById('np-dst-port'), engineOf(dst));
      var ns = src === 'postgres' ? 'schema' : 'db';
      if (src === 'mongodb') ns = 'db';
      form.querySelectorAll('.np-ns').forEach(function (e) { e.textContent = ns; });
      var exInc = document.getElementById('np-include-ex'), exExc = document.getElementById('np-exclude-ex');
      var pre = src === 'postgres' ? (val('schema') || 'public') : (src === 'mongodb' ? ((val('source_database').split(',')[0] || '').trim() || 'db') : ((val('database').split(',')[0] || 'shop').trim().replace('*', 'shop')));
      if (exInc) exInc.textContent = pre + '.orders, ' + pre + '.customers';
      if (exExc) exExc.textContent = pre + '.log_*, ' + pre + '.tmp_*';
      preview();
    }
    from.addEventListener('change', apply);
    to.addEventListener('change', apply);
    form.addEventListener('input', function (ev) { if (ev.target !== from && ev.target !== to) apply(); });
    apply();
  }
  function pipelineSSH(form, side) {
    function val(key) {
      var input = form.querySelector('[name="' + side + '_ssh_' + key + '"]:not([disabled])');
      return input ? input.value.trim() : '';
    }
    var profile = val('profile');
    if (profile) { return {profile: profile}; }
    var host = val('host'), port = val('port'), user = val('user'), identity = val('identity_file');
    if (!host && !port && !user && !identity) { return null; }
    return {host: host, port: port ? Number(port) : 0, user: user, identity_file: identity};
  }
  window.strandPipelineSSH = pipelineSSH;

  var newPipeForm = document.getElementById('new-pipeline-form');
  if (newPipeForm) {
    npSetup(newPipeForm);
    var listDBButton = document.getElementById('np-list-databases');
    if (listDBButton) listDBButton.addEventListener('click', function () {
      var status = document.getElementById('np-database-list-status');
      var box = document.getElementById('np-database-list');
      var field = document.getElementById('np-database');
      var value = function (name) { var el = newPipeForm.querySelector('[name="' + name + '"]'); return el ? el.value.trim() : ''; };
      listDBButton.disabled = true;
      if (status) status.textContent = ' Connecting to source…';
      var body = {from: value('from'), host: value('source_host'), port: Number(value('source_port')), user: value('source_user'), password: value('source_password')};
      if (value('from') !== 'mongodb') { body.tls_mode = value('source_sql_tls'); }
      var ssh = pipelineSSH(newPipeForm, 'source');
      if (ssh) { body.ssh_tunnel = ssh; }
      api('POST', '/api/v1/source/databases', body)
        .then(function (r) { return r.json().then(function (j) { if (!r.ok) throw new Error(j.error || 'Could not list databases'); return j; }); })
        .then(function (data) {
          if (!box || !field) return;
          box.innerHTML = '';
          if (!data.databases || !data.databases.length) { if (status) status.textContent = ' No accessible user databases found.'; box.hidden = true; return; }
          data.databases.forEach(function (name, index) {
            var label = document.createElement('label'); label.className = 'np-db-option';
            var cb = document.createElement('input'); cb.type = 'checkbox'; cb.value = name;
            cb.id = 'np-db-option-' + index;
            cb.checked = field.value.split(',').map(function (x) { return x.trim(); }).indexOf(name) >= 0;
            var text = document.createElement('span'); text.textContent = name;
            label.htmlFor = cb.id;
            label.appendChild(cb); label.appendChild(text);
            box.appendChild(label);
          });
          var actions = document.createElement('button'); actions.type = 'button'; actions.className = 'btn'; actions.textContent = 'Use selected databases';
          actions.addEventListener('click', function () {
            var selected = Array.prototype.map.call(box.querySelectorAll('input[type="checkbox"]:checked'), function (cb) { return cb.value; });
            field.value = selected.join(', '); field.dispatchEvent(new Event('input', {bubbles:true}));
            if (status) status.textContent = selected.length ? ' Applied ' + selected.length + ' database(s).' : ' Choose at least one database.';
          });
          box.appendChild(actions); box.hidden = false;
          if (status) status.textContent = ' Select one or more databases.';
        })
        .catch(function (err) { if (status) status.textContent = ' ' + err.message; })
        .finally(function () { listDBButton.disabled = false; });
    });
    // "List source databases" for PostgreSQL (pick one) and MongoDB (data-list-multi: pick several, like the MySQL list above).
    Array.prototype.forEach.call(newPipeForm.querySelectorAll('[data-list-databases]'), function (btn) {
      btn.addEventListener('click', function () {
        var id = btn.getAttribute('data-list-databases'), eng = btn.getAttribute('data-list-engine');
        var field = document.getElementById(id);
        var status = newPipeForm.querySelector('[data-list-status="' + id + '"]');
        var box = newPipeForm.querySelector('[data-list-box="' + id + '"]');
        var value = function (name) { var el = newPipeForm.querySelector('[name="' + name + '"]:not([disabled])'); return el ? el.value.trim() : ''; };
        var body = {from: eng, host: value('source_host'), port: Number(value('source_port')), user: value('source_user')};
        var pw = newPipeForm.querySelector('[name="source_password"]');
        body.password = pw ? pw.value : '';
        if (eng === 'mongodb') {
          body.auth_db = value('source_auth_db'); body.replica_set = value('source_replica_set');
          var tls = newPipeForm.querySelector('[name="source_tls"]');
          body.tls = !!(tls && tls.checked);
        } else {
          body.tls_mode = value('source_sql_tls');
        }
        var ssh = pipelineSSH(newPipeForm, 'source');
        if (ssh) { body.ssh_tunnel = ssh; }
        btn.disabled = true;
        if (status) status.textContent = 'Connecting to source…';
        api('POST', '/api/v1/source/databases', body)
          .then(function (r) { return r.json().then(function (j) { if (!r.ok) throw new Error(j.error || 'Could not list databases'); return j; }); })
          .then(function (data) {
            if (!box || !field) return;
            box.textContent = '';
            var dbs = data.databases || [];
            if (!dbs.length) { box.hidden = true; if (status) status.textContent = 'No user databases found on the source.'; return; }
            var multi = btn.getAttribute('data-list-multi') === 'true';
            var chosen = function () { return field.value.split(',').map(function (x) { return x.trim(); }).filter(Boolean); };
            dbs.forEach(function (name) {
              var b = document.createElement('button');
              var on0 = multi ? chosen().indexOf(name) >= 0 : field.value.trim() === name;
              b.type = 'button'; b.className = 'chip' + (on0 ? ' active' : ''); b.textContent = name;
              b.setAttribute('aria-pressed', on0 ? 'true' : 'false');
              b.addEventListener('click', function () {
                if (multi) {
                  var cur = chosen(), at = cur.indexOf(name);
                  if (at >= 0) { cur.splice(at, 1); } else { cur.push(name); }
                  field.value = cur.join(', '); field.dispatchEvent(new Event('input', {bubbles: true}));
                  var on = cur.indexOf(name) >= 0; b.classList.toggle('active', on); b.setAttribute('aria-pressed', on ? 'true' : 'false');
                  if (status) status.textContent = cur.length ? 'Selected ' + cur.join(', ') + '.' : 'Choose at least one database.';
                  return;
                }
                field.value = name; field.dispatchEvent(new Event('input', {bubbles: true}));
                Array.prototype.forEach.call(box.querySelectorAll('.chip'), function (c) {
                  var on = c === b; c.classList.toggle('active', on); c.setAttribute('aria-pressed', on ? 'true' : 'false');
                });
                if (status) status.textContent = 'Selected ' + name + '.';
              });
              box.appendChild(b);
            });
            box.hidden = false;
            if (status) status.textContent = dbs.length + ' database(s) on the source: ' + (multi ? 'pick one or more.' : 'pick one.');
          })
          .catch(function (err) { if (status) status.textContent = err.message; })
          .finally(function () { btn.disabled = false; });
      });
    });
    newPipeForm.addEventListener('submit', function (ev) {
      ev.preventDefault();
      if (newPipeForm.getAttribute('aria-busy') === 'true') { return; } // a create is already running
      var wz = window.strandWizard;
      if (wz && !wz.validateAll()) { return; }
      var btn = document.getElementById('btn-create-pipeline');
      if (wz) { wz.busy(true); } else if (btn) { btn.disabled = true; }
      toast('Creating and validating pipeline...', true);
      var payload = {};
      var fd = new FormData(newPipeForm);
      fd.forEach(function (v, k) {
        if (/^(source|target)_ssh_/.test(k)) { return; }
        var str = (v || '').trim();
        if (str !== '') {
          if (k === 'source_port' || k === 'target_port' || k === 'workers' || k === 'server_id' ||
              k === 'iops_soft' || k === 'iops_hard' || k === 'chunk_rows' || k === 'max_parallel') {
            payload[k] = parseInt(str, 10);
          } else if (k === 'breaker_max_ratio') {
            payload[k] = parseFloat(str);
          } else if (k === 'include' || k === 'exclude' || k === 'databases' || k === 'windows') {
            // API nhận mảng chuỗi: tách theo dấu phẩy
            payload[k] = str.split(',').map(function (x) { return x.trim(); }).filter(Boolean);
          } else if (k === 'overwrite' || k === 'overwrite_target' || k === 'auto_seed' || k === 'source_tls' || k === 'target_tls') {
            payload[k] = v === 'true' || v === '1' || v === 'on';
          } else {
            payload[k] = str;
          }
        }
      });
      ['source', 'target'].forEach(function (side) {
        var ssh = pipelineSSH(newPipeForm, side);
        if (ssh) { payload[side + '_ssh_tunnel'] = ssh; }
      });
      if (newPipeForm.getAttribute('data-allow-overwrite') === payload.name) {
        payload.overwrite = true;
      }
      api('POST', '/api/v1/pipelines', payload)
        .then(function (r) { return r.json().then(function (j) { return { ok: r.ok, status: r.status, j: j }; }); })
        .then(function (res) {
          var resBox = document.getElementById('new-pipeline-result');
          var resBody = document.getElementById('result-body');
          if (resBox && resBody) {
            resBox.hidden = false;
            if (res.ok) {
              if (res.j.ok) {
                newPipeForm.removeAttribute('data-allow-overwrite');
                var owBox = document.getElementById('np-overwrite');
                if (owBox) owBox.checked = false;
              } else {
                newPipeForm.setAttribute('data-allow-overwrite', res.j.pipeline);
                var owBox = document.getElementById('np-overwrite');
                if (owBox) owBox.checked = true;
              }
              var vPass = res.j.validate && res.j.validate.exit_code === 0;
              var planGenerated = res.j.plan && res.j.plan.exit_code === 0;
              var html = '';
              if (!res.j.ok) {
                // Tạo file xong nhưng validate lỗi: báo rõ, không cho Start ngay.
                html += '<p class="err"><b>Validation failed.</b> ' + escHtml(res.j.message || '') + '</p>';
              }
              html += '<p><span class="badge ' + (vPass ? 'st-synced' : 'st-failed') + '">Validate: ' + (vPass ? 'PASS' : 'FAIL') + '</span> ';
              html += '<span class="badge ' + (planGenerated ? 'st-info' : 'st-failed') + '">Plan: ' + (planGenerated ? 'Generated' : 'FAIL') + '</span></p>';
              html += '<h4>Validate Output</h4><pre class="code">' + escHtml(res.j.validate ? res.j.validate.output : '') + '</pre>';
              html += '<h4>Plan Output</h4><pre class="code">' + escHtml(res.j.plan ? res.j.plan.output : '') + '</pre>';
              if (!res.j.ok) {
                // validate stops at the first problem; doctor lists all of them, each with a fix.
                html += '<h4>Every problem (strand doctor)</h4><div data-doctor-result="' + escHtml(res.j.pipeline) + '" aria-live="polite"></div>';
              }
              html += '<div class="mt14">';
              if (res.j.ok) {
                html += '<form class="act inline" data-action="start" data-pipeline="' + escHtml(res.j.pipeline) + '">';
                html += '<button class="btn primary" type="submit">Start ' + escHtml(res.j.pipeline) + ' now</button></form> ';
              }
              html += '<a href="/pipelines/' + encodeURIComponent(res.j.pipeline) + (res.j.ok ? '' : '/config') + '" class="btn">' + (res.j.ok ? 'Go to pipeline' : 'Fix in Config tab') + '</a>';
              html += '</div>';
              resBody.innerHTML = html;
              newPipeForm.dispatchEvent(new CustomEvent('pipeline-created'));
              if (!res.j.ok) { runDoctor(res.j.pipeline); }
              if (res.j.ok) {
                // Open the new pipeline; its page shows the notice and the Start button.
                // It opens on the Jobs tab, where strand doctor runs once (?doctor=1): validate passing does not
                // mean sync start-up will (binlog/WAL settings, row keys, foreign keys, non-empty target tables).
                try { sessionStorage.setItem('strand-flash', JSON.stringify({msg: 'Pipeline ' + res.j.pipeline + ' created: validate passed. strand doctor is checking it now; start it when no blocking problem is left.', ok: true})); } catch (e) { /* private mode */ }
                window.location.assign('/pipelines/' + encodeURIComponent(res.j.pipeline) + '/jobs?doctor=1#doctor');
                return;
              }
              toast('Pipeline created but validation FAILED: fix it before Start', false);
            } else {
              var errHtml = '<p class="err">Error: ' + escHtml(res.j.error || 'Failed to create pipeline') + '</p>';
              if (res.status === 409) {
                errHtml += '<p class="mt10"><button type="button" class="btn warning" id="btn-force-overwrite">Overwrite &amp; recreate "' + escHtml(payload.name || '') + '"</button></p>';
              }
              resBody.innerHTML = errHtml;
              if (wz) { wz.showApiError(res.j); }
              var forceBtn = document.getElementById('btn-force-overwrite');
              if (forceBtn) {
                forceBtn.addEventListener('click', function () {
                  newPipeForm.setAttribute('data-allow-overwrite', payload.name);
                  var owBox = document.getElementById('np-overwrite');
                  if (owBox) owBox.checked = true;
                  btn.click();
                });
              }
              toast('Creation failed: ' + (res.j.error || 'error'), false);
            }
          }
        })
        .catch(function (err) { toast('Error: ' + err, false); })
        .then(function () { if (wz) { wz.busy(false); } else if (btn) { btn.disabled = false; } });
    });
    // A successful create leaves nothing to lose: drop the dirty mark so leaving the page does not ask.
    newPipeForm.addEventListener('pipeline-created', function () {
      newPipeForm.removeAttribute('data-dirty');
      newPipeForm.hidden = true;
      var stp = document.getElementById('np-stepper');
      if (stp) { stp.hidden = true; }
      var box = document.getElementById('new-pipeline-result');
      if (box && box.scrollIntoView) { box.scrollIntoView({ block: 'start' }); }
    });
  }

  // Click to copy data attributes
  document.addEventListener('click', function (ev) {
    var btn = ev.target && ev.target.closest && ev.target.closest('[data-copy], [data-copy-from]');
    if (btn) {
      ev.preventDefault();
      var source = btn.getAttribute('data-copy-from');
      var element = source && document.getElementById(source);
      var val = element ? element.textContent : btn.getAttribute('data-copy');
      if (val && navigator.clipboard && navigator.clipboard.writeText) {
        navigator.clipboard.writeText(val).then(function () {
          toast('Copied to clipboard', true);
        }).catch(function () { toast('Clipboard unavailable. Select the text to copy it.', false); });
      } else if (val) { toast('Clipboard unavailable. Select the text to copy it.', false); }
    }
  });

  function updateLogWrap() {
    var toggle = document.getElementById('log-wrap');
    var log = document.getElementById('logtail');
    if (toggle && log) { log.classList.toggle('wrapcode', toggle.checked); }
  }
  document.addEventListener('change', function (ev) {
    if (ev.target.id === 'log-wrap') { updateLogWrap(); }
  });
  onSwap.push(updateLogWrap);

  // ---- Previous versions of the config (Config tab): Compare = dry run (validate, list the settings a
  // restore changes), Restore = confirm, then write through the normal save path and reload. ----
  document.addEventListener('click', function (ev) {
    var b = ev.target && ev.target.closest && ev.target.closest('[data-version-check],[data-version-restore]');
    if (!b) { return; }
    var card = document.getElementById('config-versions');
    if (!card) { return; }
    ev.preventDefault();
    var restore = b.hasAttribute('data-version-restore');
    var id = b.getAttribute(restore ? 'data-version-restore' : 'data-version-check');
    if (restore && !window.confirm('Restore the configuration saved at ' + b.closest('tr').cells[0].textContent.trim() + '? The current configuration is kept as a previous version.')) { return; }
    var body = {
      dry_run: !restore,
      restart: restore && !!(document.getElementById('version-restart') || {}).checked,
      base_revision: card.getAttribute('data-revision') || ''
    };
    var box = document.getElementById('version-result');
    var title = document.getElementById('version-result-title');
    var rows = document.getElementById('version-changes');
    var other = document.getElementById('version-other');
    var out = document.getElementById('version-validate-output');
    function shown(v) { return v === '' || v == null ? '(default)' : v; }
    toast(restore ? 'Restoring...' : 'Checking...', true);
    api('POST', '/api/v1/pipelines/' + encodeURIComponent(card.getAttribute('data-pipeline')) + '/config/versions/' + encodeURIComponent(id) + '/restore', body)
      .then(function (r) { return r.json().then(function (j) { return { ok: r.ok, j: j }; }); })
      .then(function (res) {
        box.hidden = false;
        if (!res.ok) {
          title.textContent = 'Not restored'; rows.innerHTML = ''; other.hidden = true;
          out.hidden = false; out.textContent = res.j.error || 'error';
          toast(res.j.error || 'error', false);
          return;
        }
        var ch = res.j.changes || [];
        title.textContent = restore ? 'Restored' : (ch.length || res.j.other_changes ? 'A restore would change' : 'Same settings as now');
        rows.innerHTML = ch.map(function (c) {
          return '<tr><td>' + escHtml(c.section + ': ' + c.label) + '</td><td class="mono">' + escHtml(shown(c.before)) + '</td><td class="mono">' + escHtml(shown(c.after)) + '</td></tr>';
        }).join('');
        other.hidden = !res.j.other_changes;
        other.textContent = res.j.other_changes ? res.j.other_changes + ' other setting(s) not shown in the form also differ.' : '';
        out.hidden = !res.j.output;
        out.textContent = res.j.output ? ((res.j.valid === false ? 'Validation failed:\n' : 'Validation:\n') + res.j.output) : '';
        toast(res.j.message || 'Done', res.j.valid !== false);
        if (restore) { setTimeout(function () { location.reload(); }, 2000); }
      })
      .catch(function (err) { toast('Restore error: ' + err, false); });
  });

  // ---- Doctor (preflight): POST /api/v1/pipelines/{name}/doctor runs `strand doctor --json` and lists every
  // problem. The result lives here (not in the DOM) so the periodic refresh, which replaces #content, does
  // not wipe it: every [data-doctor-result="<pipeline>"] is re-rendered after a swap. ----
  var doctorRuns = {};
  function doctorHTML(st) {
    if (st.running) { return '<p class="muted">Running strand doctor&hellip; (up to a minute)</p>'; }
    if (st.err) { return '<p class="err">Doctor could not run: ' + escHtml(st.err) + '</p>'; }
    var r = st.res || {}, sum = r.summary || {}, list = r.findings || [];
    var html = '<p class="doctor-summary">';
    html += r.ok ? '<span class="badge ok">No blocking problems</span> ' : '<span class="badge bad">' + (sum.errors || 0) + ' blocking problem(s)</span> ';
    if (sum.warnings) { html += '<span class="badge warn">' + sum.warnings + ' warning(s)</span> '; }
    if (sum.info) { html += '<span class="badge info">' + sum.info + ' note(s)</span> '; }
    html += '<span class="muted">' + (r.duration_ms != null ? (r.duration_ms / 1000).toFixed(1) + ' s' : '') + (st.at ? ', ' + escHtml(st.at) : '') + '</span></p>';
    if (r.timed_out) { html += '<p class="warnbox">Doctor stopped before finishing: the source or target did not answer in time.</p>'; }
    if (!list.length) { return html + '<p class="muted">No problems found. Sync preflight should pass.</p>'; }
    html += '<div class="tablewrap"><table class="data-table grid doctor-findings"><caption class="sr-only">Problems found by strand doctor</caption>';
    html += '<thead><tr><th scope="col">Severity</th><th scope="col">Problem</th><th scope="col">Object</th><th scope="col">How to fix</th></tr></thead><tbody>';
    list.forEach(function (f) {
      var cls = f.severity === 'error' ? 'bad' : (f.severity === 'warning' ? 'warn' : 'info');
      html += '<tr data-severity="' + escHtml(f.severity) + '"><td><span class="badge ' + cls + '">' + escHtml(f.severity) + '</span></td>';
      html += '<td class="wrap">' + escHtml(f.message) + '<div class="muted"><code>' + escHtml(f.code) + '</code></div></td>';
      html += '<td class="wrap">' + (f.object ? '<code>' + escHtml(f.object) + '</code>' : '') + '</td>';
      html += '<td class="wrap">' + (f.fix ? '<code class="wrap">' + escHtml(f.fix) + '</code>' : '<span class="muted">-</span>') + '</td></tr>';
    });
    return html + '</tbody></table></div>';
  }
  function renderDoctor() {
    Array.prototype.forEach.call(document.querySelectorAll('[data-doctor-result]'), function (el) {
      var st = doctorRuns[el.getAttribute('data-doctor-result')];
      if (st) { el.innerHTML = doctorHTML(st); }
    });
    Array.prototype.forEach.call(document.querySelectorAll('[data-doctor-run]'), function (b) {
      var st = doctorRuns[b.getAttribute('data-doctor-run')];
      b.disabled = !!(st && st.running);
    });
  }
  function runDoctor(name) {
    if (!name || (doctorRuns[name] && doctorRuns[name].running)) { return; }
    doctorRuns[name] = { running: true };
    renderDoctor();
    api('POST', '/api/v1/pipelines/' + encodeURIComponent(name) + '/doctor')
      .then(function (r) { return r.json().then(function (j) { return { ok: r.ok, status: r.status, j: j }; }, function () { return { ok: false, status: r.status, j: {} }; }); })
      .then(function (res) {
        doctorRuns[name] = res.ok ? { res: res.j, at: new Date().toLocaleTimeString() } : { err: (res.j && res.j.error) || ('HTTP ' + res.status) };
      })
      .catch(function (err) { doctorRuns[name] = { err: String(err) }; })
      .then(renderDoctor);
  }
  document.addEventListener('click', function (ev) {
    var b = ev.target && ev.target.closest && ev.target.closest('[data-doctor-run]');
    if (b) { ev.preventDefault(); runDoctor(b.getAttribute('data-doctor-run')); }
  });
  onSwap.push(renderDoctor);
  // /pipelines/<name>/jobs?doctor=1 (the Doctor button of the pipeline head, the New pipeline wizard): run once.
  (function () {
    if (!/[?&]doctor=1(&|$)/.test(location.search)) { return; }
    var el = document.querySelector('[data-doctor-result]');
    if (!el) { return; }
    try { history.replaceState(null, '', location.pathname + location.search.replace(/([?&])doctor=1(&|$)/, function (m, a, b) { return b ? a : ''; }) + location.hash); } catch (e) { /* ignore */ }
    runDoctor(el.getAttribute('data-doctor-result'));
    if (el.scrollIntoView) { el.closest('section') ? el.closest('section').scrollIntoView() : el.scrollIntoView(); }
  })();

  // /pipelines/<name>/tables?focus=a.b,c.d (after Add tables): highlight and scroll to those rows. On a paged
  // list where they are not on this page, search for the first one.
  (function () {
    var m = /[?&]focus=([^&]*)/.exec(location.search);
    var tbl = document.getElementById('tables-table');
    if (!m || !tbl) { return; }
    var names = decodeURIComponent(m[1]).split(',').filter(Boolean);
    var rows = [];
    Array.prototype.forEach.call(tbl.querySelectorAll('tr[data-table]'), function (tr) {
      if (names.indexOf(tr.getAttribute('data-table')) >= 0) { rows.push(tr); }
    });
    if (!rows.length) {
      if (tbl.hasAttribute('data-paged') && names.length && !/[?&]tq=/.test(location.search)) {
        location.replace(location.pathname + '?tq=' + encodeURIComponent(names[0]) + '&focus=' + encodeURIComponent(names.join(',')));
      }
      return;
    }
    rows.forEach(function (tr) { tr.classList.add('is-focus'); });
    if (rows[0].scrollIntoView) { rows[0].scrollIntoView({ block: 'center' }); }
    toast('Added ' + rows.length + ' table' + (rows.length > 1 ? 's' : '') + ' to the pipeline: their copy progress is shown here.', true);
  })();

  // Unsaved changes: leaving a page with a dirty form[data-guard] asks first. The periodic refresh never
  // replaces such a form (editing() above).
  window.addEventListener('beforeunload', function (ev) {
    if (document.querySelector('form[data-guard][data-dirty]')) { ev.preventDefault(); ev.returnValue = ''; }
  });
})();
