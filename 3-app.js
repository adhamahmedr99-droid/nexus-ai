(() => {
'use strict';
const CFG = window.NX_CONFIG;
const sb = supabase.createClient(CFG.SUPABASE_URL, CFG.SUPABASE_ANON_KEY, { auth: { persistSession: true, autoRefreshToken: true, storageKey: 'nexus-auth' } });
const INGEST_URL = CFG.SUPABASE_URL + '/rest/v1/rpc/nexus_ingest';
const $ = (s, r = document) => r.querySelector(s);
const esc = s => String(s ?? '').replace(/[&<>"']/g, c => ({ '&': '&amp;', '<': '&lt;', '>': '&gt;', '"': '&quot;', "'": '&#39;' }[c]));
const ic = (n, cls = '') => `<svg class="ic ${cls}" viewBox="0 0 24 24">${(window.NX_ICONS || {})[n] || ''}</svg>`;
const STATUS = {
  new: ['New', 'circle-dot'], pending: ['Pending', 'hourglass'], assigned: ['Assigned', 'users'], in_progress: ['In Progress', 'loader-circle'],
  waiting: ['Waiting for Input', 'clock'], paused: ['Paused', 'pause'], completed: ['Completed', 'circle-check'], failed: ['Failed', 'circle-x'], cancelled: ['Cancelled', 'ban']
};
const STATUS_KEYS = Object.keys(STATUS);
const PENDING_SET = ['new', 'pending', 'assigned', 'waiting'];
const PRIOS = ['low', 'medium', 'high', 'urgent'];
const stBadge = s => `<span class="st ${s}">${ic(STATUS[s]?.[1] || 'circle-dot')}${STATUS[s]?.[0] || esc(s)}</span>`;
const prBadge = p => `<span class="pr ${p}">${esc((p || 'medium')[0].toUpperCase() + (p || 'medium').slice(1))}</span>`;
const fmtT = d => d ? new Date(d).toLocaleString([], { month: 'short', day: 'numeric', hour: '2-digit', minute: '2-digit' }) : '-';
const fmtTS = d => d ? new Date(d).toLocaleTimeString([], { hour: '2-digit', minute: '2-digit', second: '2-digit' }) : '-';
const ago = d => { if (!d) return 'never'; const s = Math.max(0, (Date.now() - new Date(d)) / 1000); if (s < 45) return 'just now'; if (s < 3600) return Math.round(s / 60) + 'm ago'; if (s < 86400) return Math.round(s / 3600) + 'h ago'; return Math.round(s / 86400) + 'd ago'; };
const uuid = () => (crypto.randomUUID ? crypto.randomUUID() : 'xxxxxxxx-xxxx-4xxx-yxxx-xxxxxxxxxxxx'.replace(/[xy]/g, c => { const r = Math.random() * 16 | 0; return (c === 'x' ? r : (r & 3 | 8)).toString(16); }));
const debounce = (f, ms) => { let t; return (...a) => { clearTimeout(t); t = setTimeout(() => f(...a), ms); }; };

// ---------- state ----------
const CACHE_KEY = 'nx_cache_v1', QUEUE_KEY = 'nx_queue_v1', PREF_KEY = 'nx_prefs_v1';
const S = {
  session: null, tasks: [], events: [], deliverables: [], notifs: [], agents: [], integ: [], templates: [],
  route: 'overview', open: [], focus: null, win: {}, rt: 'off', online: navigator.onLine, loaded: false, syncAt: null, syncState: 'idle',
  f: { q: '', status: '', agent: '', prio: '', from: '', to: '', errors: false, archived: false, tab: 'tasks' }, cal: new Date(), calSel: null,
  prefs: Object.assign({ important: false, browserNotif: false, threshold: 30, showDemo: false }, JSON.parse(localStorage.getItem(PREF_KEY) || '{}')),
  queue: JSON.parse(localStorage.getItem(QUEUE_KEY) || '[]'), search: '', drawer: false, installEvt: null, newToken: null
};
const savePrefs = () => localStorage.setItem(PREF_KEY, JSON.stringify(S.prefs));
const saveQueue = () => localStorage.setItem(QUEUE_KEY, JSON.stringify(S.queue));
function saveCache() {
  try { localStorage.setItem(CACHE_KEY, JSON.stringify({ tasks: S.tasks, events: S.events.slice(0, 800), deliverables: S.deliverables, notifs: S.notifs.slice(0, 200), agents: S.agents, integ: S.integ, templates: S.templates, at: Date.now() })); } catch (e) {}
}
function loadCache() { try { const c = JSON.parse(localStorage.getItem(CACHE_KEY) || 'null'); if (c) { Object.assign(S, { tasks: c.tasks, events: c.events, deliverables: c.deliverables, notifs: c.notifs, agents: c.agents, integ: c.integ, templates: c.templates, syncAt: c.at }); return true; } } catch (e) {} return false; }

// ---------- data ----------
const TABLES = { tasks: ['nexus_tasks', 'updated_at', false, 2000], events: ['nexus_events', 'at', false, 1500], deliverables: ['nexus_deliverables', 'created_at', false, 1000], notifs: ['nexus_notifications', 'created_at', false, 300], agents: ['nexus_agents', 'created_at', true, 100], integ: ['nexus_integrations', 'created_at', true, 20], templates: ['nexus_templates', 'created_at', true, 100] };
async function fetchTable(key) {
  const [tbl, ord, asc, lim] = TABLES[key];
  const { data, error } = await sb.from(tbl).select(key==='integ'?'id,name,verified,last_event_at,events_received,last_error,created_at':'*').order(ord, { ascending: asc }).limit(lim);
  if (error) throw error;
  return data;
}
async function loadAll(silent) {
  if (!S.session) return;
  S.syncState = 'syncing';
  try {
    const keys = Object.keys(TABLES);
    const res = await Promise.all(keys.map(fetchTable));
    const before = new Set(S.notifs.map(n => n.id));
    keys.forEach((k, i) => S[k] = res[i]);
    S.loaded = true; S.syncAt = Date.now(); S.syncState = 'ok';
    saveCache();
    if (S._notifSeen) S.notifs.filter(n => !before.has(n.id) && !n.read).forEach(popNotif); else S._notifSeen = true;
    checkDisconnect();
  } catch (e) { S.syncState = 'error'; S.syncErr = e.message || String(e); if (!silent) toast('Sync failed', S.syncErr, 'err'); }
  renderAll();
}
const reload = debounce(k => { if (!S.session) return; (k ? Promise.all(k.map(async x => { try { const d = await fetchTable(x); const before = new Set(S.notifs.map(n => n.id)); S[x] = d; if (x === 'notifs') S.notifs.filter(n => !before.has(n.id) && !n.read).forEach(popNotif); } catch (e) {} })) : Promise.resolve()).then(() => { S.syncAt = Date.now(); S.syncState = 'ok'; saveCache(); checkDisconnect(); renderAll(); }); }, 350);
const TBLKEY = Object.fromEntries(Object.entries(TABLES).map(([k, v]) => [v[0], k]));
let channel = null, pollT = null;
function startRealtime() {
  stopRealtime();
  channel = sb.channel('nexus-live');
  Object.keys(TBLKEY).forEach(t => channel.on('postgres_changes', { event: '*', schema: 'public', table: t }, p => { if (p.table === 'nexus_events') reload(['events', 'tasks']); else reload([TBLKEY[p.table]]); if (p.table === 'nexus_tasks' || p.table === 'nexus_events' || p.table === 'nexus_integrations') reload(['tasks', 'events', 'agents', 'integ']); }));
  channel.subscribe(st => { S.rt = st === 'SUBSCRIBED' ? 'live' : (st === 'CHANNEL_ERROR' || st === 'TIMED_OUT' ? 'error' : 'connecting'); renderTop(); });
  clearInterval(pollT); pollT = setInterval(() => { if (S.session && navigator.onLine && !document.hidden) loadAll(true); }, 20000);
}
function stopRealtime() { if (channel) { sb.removeChannel(channel); channel = null; } clearInterval(pollT); S.rt = 'off'; }

// writes: optimistic + queue
async function write(table, op, data, id) {
  const key = TBLKEY[table];
  if (op === 'insert') { data.id = data.id || uuid(); S[key] = [data, ...S[key]]; }
  if (op === 'update') S[key] = S[key].map(r => r.id === id ? { ...r, ...data } : r);
  if (op === 'delete') S[key] = S[key].filter(r => r.id !== id);
  saveCache(); renderAll();
  const job = { table, op, data, id };
  if (!navigator.onLine) { S.queue.push(job); saveQueue(); renderTop(); return { queued: true }; }
  const r = await runJob(job);
  if (r.error) { if (isNetErr(r.error)) { S.queue.push(job); saveQueue(); renderTop(); return { queued: true }; } toast('Save failed', r.error.message, 'err'); reload([key]); }
  return r;
}
const isNetErr = e => /fetch|network|load failed/i.test(e.message || '');
async function runJob(j) {
  const q = sb.from(j.table);
  if (j.op === 'insert') return await q.insert(j.data);
  if (j.op === 'update') return await q.update(j.data).eq('id', j.id);
  if (j.op === 'delete') return await q.delete().eq('id', j.id);
}
async function flushQueue() {
  if (!S.queue.length || !navigator.onLine || !S.session) return;
  const q = S.queue; S.queue = []; saveQueue();
  let failed = [];
  for (const j of q) { const r = await runJob(j); if (r.error && isNetErr(r.error)) failed.push(j); else if (r.error) toast('Sync conflict', r.error.message, 'err'); }
  S.queue = failed; saveQueue();
  if (!failed.length) toast('Back online', q.length + ' offline change(s) synced', 'ok');
  loadAll(true);
}
async function logEvent(taskId, event, message) { return write('nexus_events', 'insert', { task_id: taskId, event, message, source: 'app', payload: {}, at: new Date().toISOString() }); }
async function notify(taskId, kind, title, body, important) { return write('nexus_notifications', 'insert', { task_id: taskId, kind, title, body, important: !!important, read: false, created_at: new Date().toISOString() }); }

// ---------- derived ----------
const vis = t => S.prefs.showDemo || !t.is_demo;
const tasksV = () => S.tasks.filter(vis);
const liveTasks = () => tasksV().filter(t => !t.archived);
const agentName = id => (S.agents.find(a => a.id === id)?.name) || (id ? id[0].toUpperCase() + id.slice(1) : 'Unassigned');
const taskById = id => S.tasks.find(t => t.id === id);
const instinctInteg = () => S.integ.find(i => i.id === 'instinct');
function connState() {
  const i = instinctInteg();
  if (!i || !i.verified || !i.events_received) return { k: 'none', label: 'Not connected', detail: 'Waiting for the first verified event', cls: '' };
  const mins = (Date.now() - new Date(i.last_event_at)) / 60000;
  if (mins <= S.prefs.threshold) return { k: 'ok', label: 'Connected', detail: 'Last event ' + ago(i.last_event_at), cls: 'ok' };
  return { k: 'stale', label: 'No signal', detail: 'Last event ' + ago(i.last_event_at), cls: 'warn' };
}
function checkDisconnect() {
  const c = connState(); const a = S.agents.find(x => x.id === 'instinct');
  if (c.k === 'stale' && a && !a.connection_notified) {
    write('nexus_agents', 'update', { connection_notified: true }, a.id);
    notify(null, 'agent_disconnected', 'Agent connection lost: ' + a.name, 'No event received since ' + fmtT(instinctInteg().last_event_at), true);
  }
}
function popNotif(n) {
  if (S.prefs.important && !n.important) return;
  toast(n.title, n.body, n.important ? 'err' : '', () => { n.task_id && openTask(n.task_id); });
  if (S.prefs.browserNotif && 'Notification' in window && Notification.permission === 'granted' && document.hidden) { try { new Notification(n.title, { body: n.body, icon: 'icons/icon-192.png' }); } catch (e) {} }
}
function toast(title, body, cls = '', onclick) {
  const el = document.createElement('div'); el.className = 'toast ' + cls; el.innerHTML = `<b>${esc(title)}</b><span>${esc(body || '')}</span>`;
  el.onclick = () => { el.remove(); onclick && onclick(); }; $('#toasts').appendChild(el); setTimeout(() => el.remove(), 6000);
}
const unread = () => S.notifs.filter(n => !n.read && (!S.prefs.important || n.important) && (!n.task_id || !taskById(n.task_id) || vis(taskById(n.task_id)))).length;

// ---------- routing ----------
const NAV = [['overview', 'Overview', 'layout-dashboard'], ['tasks', 'All Tasks', 'list-checks'], ['progress', 'In Progress', 'loader-circle'], ['completed', 'Completed', 'circle-check'], ['pending', 'Pending', 'hourglass'], ['kanban', 'Kanban Board', 'columns-3'], ['calendar', 'Calendar', 'calendar'], ['agents', 'Agents', 'bot'], ['history', 'Activity History', 'history'], ['integrations', 'Integrations', 'plug'], ['notifications', 'Notifications', 'bell'], ['settings', 'Settings', 'settings']];
const TITLES = Object.fromEntries(NAV.map(n => [n[0], n[1]]));
function parseHash() {
  const h = location.hash.replace(/^#\/?/, '');
  const [r, a] = h.split('/');
  if (r === 'task' && a) return { route: 'solo', id: a };
  return { route: NAV.some(n => n[0] === r) ? r : 'overview' };
}
function go(r) { location.hash = '#/' + r; S.drawer = false; }
window.addEventListener('hashchange', () => { const p = parseHash(); S.route = p.route; S.soloId = p.id; renderAll(); const v = $('.view'); if (v) v.scrollTop = 0; });

// ---------- shell ----------
function renderAll() {
  if (!S.session) return renderLogin();
  if (S.route === 'solo') return renderSolo();
  if (!$('.shell')) buildShell();
  renderSide(); renderTop(); renderView(); renderWindows();
}
function buildShell() {
  $('#app').innerHTML = `<div class="shell"><aside class="side" id="side"></aside><div class="main"><div id="offline"></div><header class="top" id="top"></header><div class="view" id="view"></div></div></div><nav class="bnav" id="bnav"></nav><div id="drawer-root"></div>`;
}
function navLinks() {
  const n = unread();
  return NAV.map(([k, l, i]) => `<a href="#/${k}" class="${S.route === k ? 'on' : ''}" data-nav="${k}">${ic(i)}<span>${l}</span>${k === 'notifications' && n ? `<span class="badge">${n}</span>` : ''}</a>`).join('');
}
function renderSide() {
  $('#side').innerHTML = `<div class="brand"><div class="logo">${ic('zap')}</div>NEXUS AI</div><nav class="nav">${navLinks().replace(/(<a href="#\/(tasks|agents|integrations)")/g, m => m)}</nav>
  <div class="side-foot">${S.installEvt ? `<button class="btn sm" id="btn-install" style="margin-bottom:10px">${ic('download')}Install app</button><br>` : ''}${esc(S.session.user.email)}<br><a href="#" id="btn-logout">Sign out</a></div>`;
  const b = $('#bnav'); const n = unread();
  b.innerHTML = [['overview', 'Home', 'layout-dashboard'], ['tasks', 'Tasks', 'list-checks'], ['agents', 'Agents', 'bot'], ['notifications', 'Alerts', 'bell']].map(([k, l, i]) => `<a href="#/${k}" class="${S.route === k ? 'on' : ''}">${ic(i)}<span>${l}</span>${k === 'notifications' && n ? `<span class="badge">${n}</span>` : ''}</a>`).join('') + `<button id="btn-more">${ic('menu')}<span>More</span></button>`;
  const d = $('#drawer-root');
  d.innerHTML = S.drawer ? `<div class="drawer-bg" id="drawer-bg"></div><div class="drawer"><div class="brand" style="padding:4px 8px 14px"><div class="logo">${ic('zap')}</div>NEXUS AI</div><nav class="nav">${navLinks()}</nav><div class="side-foot">${S.installEvt ? `<button class="btn sm" id="btn-install2" style="margin-bottom:10px">${ic('download')}Install app</button><br>` : ''}${esc(S.session.user.email)}<br><a href="#" id="btn-logout2">Sign out</a></div></div>` : '';
}
let clockT = null;
function renderTop() {
  const top = $('#top'); if (!top) return;
  const c = connState();
  const live = S.rt === 'live' && S.online;
  const off = !S.online;
  $('#offline').innerHTML = off ? `<div class="offline-bar">Offline. Showing saved data${S.queue.length ? `. ${S.queue.length} change(s) will sync when you reconnect` : ''}.</div>` : '';
  top.innerHTML = `<button class="btn ico only-m" id="btn-menu" aria-label="Menu">${ic('menu')}</button>
  <div class="brand hide-m"><div class="logo">${ic('zap')}</div></div>
  <h2>${esc(S.route === 'overview' ? 'Dashboard' : TITLES[S.route] || '')}</h2>
  <div class="grow"></div>
  <span class="pill hide-m" title="${esc(c.detail)}"><span class="dot ${c.cls}"></span>Instinct: ${c.label}</span>
  <span class="pill" title="Realtime channel: ${S.rt}"><span class="dot ${live ? 'live' : (off ? 'err' : 'warn')}"></span>${live ? 'Live' : (off ? 'Offline' : 'Polling')}</span>
  <div class="clock hide-m" id="clock"></div>
  <button class="btn pri" id="btn-new">${ic('plus')}<span class="hide-m">New Task</span></button>
  <a class="btn ico" href="#/settings" aria-label="Settings">${ic('settings')}</a>`;
  tickClock(); clearInterval(clockT); clockT = setInterval(tickClock, 1000);
}
function tickClock() { const c = $('#clock'); if (!c) return; const d = new Date(); c.innerHTML = d.toLocaleTimeString([], { hour: '2-digit', minute: '2-digit' }) + '<br>' + d.toLocaleDateString([], { weekday: 'short', month: 'short', day: 'numeric', year: 'numeric' }); }
function renderLogin(msg) {
  $('#app').innerHTML = `<div class="login"><form class="login-card" id="login-form"><div class="brand"><div class="logo">${ic('zap')}</div>NEXUS AI</div><h1>Sign in</h1><p>Agent Command Center</p>
  <label class="f"><span>Email</span><input type="email" id="lg-email" autocomplete="username" required value="${esc(CFG.OWNER_EMAIL)}"></label>
  <label class="f"><span>Password</span><input type="password" id="lg-pass" autocomplete="current-password" required></label>
  <div class="small" style="color:var(--err);min-height:18px;margin-bottom:8px" id="lg-err">${esc(msg || '')}</div>
  <button class="btn pri" style="width:100%;justify-content:center" type="submit">Sign in</button></form></div>`;
}

// ---------- views ----------
function spark(vals, color = 'var(--ac2)') {
  const w = 120, h = 30, max = Math.max(1, ...vals), step = w / (vals.length - 1);
  const pts = vals.map((v, i) => `${(i * step).toFixed(1)},${(h - 3 - (v / max) * (h - 8)).toFixed(1)}`).join(' ');
  return `<svg class="spark" viewBox="0 0 ${w} ${h}" preserveAspectRatio="none"><polyline points="${pts}" fill="none" stroke="${color}" stroke-width="1.8" stroke-linejoin="round" stroke-linecap="round"/><polyline points="0,${h} ${pts} ${w},${h}" fill="${color}" opacity=".08" stroke="none"/></svg>`;
}
function daily(items, dateKey, n = 14) {
  const out = Array(n).fill(0), now = new Date(); now.setHours(23, 59, 59, 999);
  items.forEach(i => { const d = i[dateKey]; if (!d) return; const k = Math.floor((now - new Date(d)) / 864e5); if (k >= 0 && k < n) out[n - 1 - k]++; });
  return out;
}
function viewIsEditing() { const a = document.activeElement; return a && $('#view') && $('#view').contains(a) && /INPUT|TEXTAREA|SELECT/.test(a.tagName); }
function renderView(force) {
  const v = $('#view'); if (!v) return;
  if (!force && viewIsEditing()) { if ($('#tl')) fillList(); return; }
  const r = S.route, top = v.scrollTop;
  let html = '';
  if (!S.loaded && !S.tasks.length) html = `<div class="empty">${ic('loader-circle', 'spin')}<div>Loading</div></div>`;
  else if (r === 'overview') html = vOverview();
  else if (r === 'tasks') html = vTaskList('All Tasks', 'Every active task from all agents.', () => liveTasks());
  else if (r === 'progress') html = vTaskList('In Progress', 'Tasks the agent is working on right now.', () => liveTasks().filter(t => t.status === 'in_progress' || t.status === 'paused'));
  else if (r === 'completed') html = vTaskList('Completed', 'Finished tasks.', () => liveTasks().filter(t => t.status === 'completed'));
  else if (r === 'pending') html = vTaskList('Pending', 'New, assigned and waiting tasks.', () => liveTasks().filter(t => PENDING_SET.includes(t.status)));
  else if (r === 'kanban') html = vKanban();
  else if (r === 'calendar') html = vCalendar();
  else if (r === 'agents') html = vAgents();
  else if (r === 'history') html = vHistory();
  else if (r === 'integrations') html = vIntegrations();
  else if (r === 'notifications') html = vNotifs();
  else if (r === 'settings') html = vSettings();
  v.innerHTML = `<div class="wrap">${html}</div>`; v.scrollTop = top;
  if ($('#tl')) fillList();
}
function vOverview() {
  const T = liveTasks(), c = s => T.filter(t => t.status === s).length;
  const done = c('completed'), fail = c('failed'), rate = done + fail ? Math.round(done / (done + fail) * 100) : null;
  const inprog = T.filter(t => t.status === 'in_progress'), pend = T.filter(t => PENDING_SET.includes(t.status));
  const cards = [
    ['Total Tasks', T.length, 'list-checks', daily(T, 'created_at'), 'tasks', ''],
    ['In Progress', inprog.length, 'loader-circle', daily(inprog, 'updated_at'), 'progress', 'var(--info)'],
    ['Completed', done, 'circle-check', daily(T.filter(t => t.status === 'completed'), 'completed_at'), 'completed', 'var(--ok)'],
    ['Pending', pend.length, 'hourglass', daily(pend, 'created_at'), 'pending', 'var(--warn)'],
    ['Failed', fail, 'circle-x', daily(T.filter(t => t.status === 'failed'), 'completed_at'), 'history', 'var(--err)'],
    ['Success Rate', rate === null ? '-' : rate + '%', 'chart-column', daily(T.filter(t => t.status === 'completed'), 'completed_at'), 'history', 'var(--ac2)']
  ];
  const ev = S.events.filter(e => { const t = taskById(e.task_id); return !t || (vis(t) && !t.archived); }).slice(0, 14);
  const attn = T.filter(t => t.status === 'waiting' || t.status === 'failed').slice(0, 5);
  const c0 = connState();
  return `<div class="grid stats">${cards.map(([l, n, i, d, r, col]) => `<div class="card stat" data-go="${r}"><div class="l">${ic(i)}${l}</div><div class="n">${n}</div>${spark(d, col || undefined)}</div>`).join('')}</div>
  <div class="small muted" style="margin:6px 2px 16px">Sparklines show the last 14 days.</div>
  ${!T.length ? `<div class="card empty">${ic('inbox')}<div><b>No tasks yet</b></div><div class="small">Tasks appear here automatically when Instinct sends events. ${c0.k === 'none' ? 'Connect Instinct in Integrations.' : ''}</div><div style="margin-top:12px"><button class="btn pri" data-act="new">${ic('plus')}New Task</button> <a class="btn" href="#/integrations">${ic('plug')}Integrations</a></div></div>` : ''}
  <div class="grid cols2">
  <div class="grid" style="align-content:start">
   ${attn.length ? `<div class="card"><h3>${ic('alert-triangle')}Needs attention</h3><div class="list">${attn.map(taskRow).join('')}</div></div>` : ''}
   <div class="card"><h3>${ic('loader-circle')}Running now</h3>${inprog.length ? `<div class="list">${inprog.slice(0, 8).map(taskRow).join('')}</div>` : `<div class="empty small">Nothing is running.</div>`}</div>
  </div>
  <div class="card"><h3>${ic('activity')}Recent Activity</h3>${ev.length ? `<div class="list">${ev.map(evRow).join('')}</div>` : `<div class="empty small">No activity yet.</div>`}</div></div>`;
}
function evRow(e) {
  const t = taskById(e.task_id);
  return `<div class="item" ${t ? `data-open="${t.id}"` : ''}><div class="grow"><div class="trunc">${esc(e.message || e.event)}</div><div class="meta"><span>${esc(t ? t.title : 'System')}</span><span>${ago(e.at)}</span></div></div></div>`;
}
function taskRow(t) {
  const cls = t.status === 'completed' ? 'ok' : t.status === 'failed' ? 'err' : '';
  return `<div class="item" data-open="${t.id}"><div class="grow"><div class="row wrap-r"><span class="t trunc">${t.pinned ? ic('pin') + ' ' : ''}${esc(t.title)}</span>${t.is_demo ? '<span class="demo">DEMO</span>' : ''}</div>
  <div class="meta">${stBadge(t.status)}${prBadge(t.priority)}<span>${ic('bot')} ${esc(agentName(t.agent_id))}</span><span>${ago(t.updated_at)}</span>${(t.tags || []).slice(0, 3).map(x => `<span class="tag">${esc(x)}</span>`).join('')}</div>
  ${t.stage && t.status === 'in_progress' ? `<div class="small muted trunc" style="margin-top:3px">${esc(t.stage)}</div>` : ''}</div>
  <div style="width:84px"><div class="small muted" style="text-align:right">${t.progress || 0}%</div><div class="prog ${cls}"><i style="width:${t.progress || 0}%"></i></div></div></div>`;
}
function filterTasks(base) {
  const f = S.f, q = f.q.toLowerCase();
  let r = base().filter(t => (!f.status || t.status === f.status) && (!f.agent || t.agent_id === f.agent) && (!f.prio || t.priority === f.prio)
    && (!q || (t.title + ' ' + t.description + ' ' + (t.tags || []).join(' ')).toLowerCase().includes(q))
    && (!f.from || new Date(t.created_at) >= new Date(f.from)) && (!f.to || new Date(t.created_at) <= new Date(f.to + 'T23:59:59')));
  if (f.errors) r = r.filter(t => t.status === 'failed' || t.error);
  return r.sort((a, b) => (b.pinned - a.pinned) || (new Date(b.updated_at) - new Date(a.updated_at)));
}
let listBase = null;
function toolbar(extra = '', showStatus = true) {
  const f = S.f;
  return `<div class="toolbar"><input class="search" type="search" id="f-q" placeholder="Search tasks" value="${esc(f.q)}">
  ${showStatus ? `<select id="f-status"><option value="">All statuses</option>${STATUS_KEYS.map(k => `<option value="${k}" ${f.status === k ? 'selected' : ''}>${STATUS[k][0]}</option>`).join('')}</select>` : ''}
  <select id="f-agent"><option value="">All agents</option>${agentOptions(f.agent)}</select>
  <select id="f-prio"><option value="">Any priority</option>${PRIOS.map(p => `<option value="${p}" ${f.prio === p ? 'selected' : ''}>${p[0].toUpperCase() + p.slice(1)}</option>`).join('')}</select>${extra}</div>`;
}
const agentIds = () => [...new Set([...S.agents.map(a => a.id), 'instinct'])];
const agentOptions = sel => agentIds().map(id => `<option value="${esc(id)}" ${sel === id ? 'selected' : ''}>${esc(agentName(id))}</option>`).join('');
function vTaskList(title, sub, base) {
  listBase = base;
  return `<h1 class="pg">${title}</h1><p class="sub">${sub}</p>${toolbar('', !(S.route === 'completed' || S.route === 'progress'))}<div class="card" style="padding:0"><div id="tl" class="list"></div></div>`;
}
function fillList() {
  const el = $('#tl'); if (!el || !listBase) return;
  const r = filterTasks(listBase);
  el.innerHTML = r.length ? r.map(taskRow).join('') : `<div class="empty">${ic('inbox')}<div>No tasks match.</div></div>`;
}
function vKanban() {
  const T = liveTasks(); const f = S.f;
  const q = f.q.toLowerCase();
  const list = T.filter(t => (!q || t.title.toLowerCase().includes(q)));
  return `<h1 class="pg">Kanban Board</h1><p class="sub">Tasks grouped by status.</p><div class="toolbar"><input class="search" type="search" id="f-q-k" placeholder="Search tasks" value="${esc(f.q)}"></div>
  <div class="kanban">${STATUS_KEYS.map(s => { const items = list.filter(t => t.status === s).sort((a, b) => b.pinned - a.pinned || new Date(b.updated_at) - new Date(a.updated_at)); return `<div class="kcol"><h4><span>${STATUS[s][0]}</span><span>${items.length}</span></h4>${items.map(t => `<div class="kcard" data-open="${t.id}"><div class="t" style="font-weight:500;margin-bottom:6px">${t.pinned ? ic('pin') + ' ' : ''}${esc(t.title)}</div><div class="row small muted" style="gap:6px;margin-bottom:8px">${prBadge(t.priority)}<span class="trunc">${esc(agentName(t.agent_id))}</span>${t.is_demo ? '<span class="demo">DEMO</span>' : ''}</div><div class="prog"><i style="width:${t.progress || 0}%"></i></div></div>`).join('') || '<div class="small muted" style="padding:6px">Empty</div>'}</div>`; }).join('')}</div>`;
}
function vCalendar() {
  const d = new Date(S.cal.getFullYear(), S.cal.getMonth(), 1), first = (d.getDay() + 6) % 7; // week starts Monday
  const start = new Date(d); start.setDate(1 - first);
  const T = liveTasks(); const days = [];
  for (let i = 0; i < 42; i++) { const x = new Date(start); x.setDate(start.getDate() + i); days.push(x); }
  const key = x => x.getFullYear() + '-' + (x.getMonth() + 1) + '-' + x.getDate();
  const byDay = {}; T.forEach(t => { [['created_at', t], ['completed_at', t]].forEach(([k]) => { if (t[k]) { const kk = key(new Date(t[k])); (byDay[kk] = byDay[kk] || []).push(t); } }); });
  const todayK = key(new Date());
  const sel = S.calSel && byDay[S.calSel] ? [...new Map(byDay[S.calSel].map(t => [t.id, t])).values()] : [];
  return `<div class="row" style="margin-bottom:14px"><h1 class="pg grow" style="margin:0">${d.toLocaleDateString([], { month: 'long', year: 'numeric' })}</h1><button class="btn ico" data-act="cal-prev">${ic('chevron-left')}</button><button class="btn sm" data-act="cal-today">Today</button><button class="btn ico" data-act="cal-next">${ic('chevron-right')}</button></div>
  <div class="cal">${['Mon', 'Tue', 'Wed', 'Thu', 'Fri', 'Sat', 'Sun'].map(x => `<div class="h">${x}</div>`).join('')}${days.map(x => { const k = key(x), ts = [...new Map((byDay[k] || []).map(t => [t.id, t])).values()]; return `<div class="d ${x.getMonth() !== d.getMonth() ? 'o' : ''} ${k === todayK ? 'today' : ''} ${S.calSel === k ? 'sel' : ''}" data-day="${k}"><b>${x.getDate()}</b>${ts.slice(0, 3).map(t => `<span class="ev ${t.status}">${esc(t.title)}</span>`).join('')}${ts.length > 3 ? `<span class="small muted">+${ts.length - 3}</span>` : ''}</div>`; }).join('')}</div>
  <p class="small muted">A task shows on the day it was created and the day it finished.</p>
  ${S.calSel ? `<div class="card" style="padding:0;margin-top:10px"><div class="list">${sel.length ? sel.map(taskRow).join('') : '<div class="empty small">No tasks on this day.</div>'}</div></div>` : ''}`;
}
function vAgents() {
  const ags = S.agents;
  const T = tasksV();
  return `<h1 class="pg">AI Agents</h1><p class="sub">Agents appear here when they send their first event. Other agents can use the same ingest endpoint with a different agent id.</p>
  ${!ags.length ? `<div class="card empty">${ic('bot')}<div><b>No agents connected yet</b></div><div class="small">Instinct will show up after its first verified event.</div><div style="margin-top:12px"><a class="btn pri" href="#/integrations">${ic('plug')}Open Integrations</a></div></div>` : ''}
  <div class="grid" style="grid-template-columns:repeat(auto-fill,minmax(300px,1fr))">${ags.map(a => {
    const mine = T.filter(t => t.agent_id === a.id), cur = mine.filter(t => t.status === 'in_progress'), dn = mine.filter(t => t.status === 'completed');
    const mins = a.last_seen ? (Date.now() - new Date(a.last_seen)) / 60000 : null;
    const st = mins === null ? ['Not connected', ''] : mins <= S.prefs.threshold ? ['Connected', 'ok'] : ['No signal', 'warn'];
    return `<div class="card"><div class="row"><div class="logo">${ic('bot')}</div><div class="grow"><div style="font-weight:600">${esc(a.name)}</div><div class="small muted">${esc(a.type || 'AI Agent')}</div></div><span class="pill"><span class="dot ${st[1]}"></span>${st[0]}</span></div>
    <dl class="kv" style="margin:14px 0"><dt>Status</dt><dd>${cur.length ? stBadge('in_progress') : '<span class="muted">Idle</span>'}</dd><dt>Current tasks</dt><dd>${cur.length}</dd><dt>Completed</dt><dd>${dn.length}</dd><dt>Total tasks</dt><dd>${mine.length}</dd><dt>Last activity</dt><dd>${a.last_seen ? ago(a.last_seen) + ' <span class="muted small">(' + fmtT(a.last_seen) + ')</span>' : 'never'}</dd></dl>
    <div class="small muted" style="margin-bottom:6px">Skills</div><div class="row wrap-r" style="gap:6px">${(a.skills || []).length ? a.skills.map(s => `<span class="tag">${esc(s)}</span>`).join('') : '<span class="small muted">Not reported by the agent</span>'}</div>
    ${cur.length ? `<div class="list" style="margin-top:12px;border-top:1px solid var(--bd)">${cur.slice(0, 3).map(taskRow).join('')}</div>` : ''}</div>`;
  }).join('')}</div>`;
}
function vHistory() {
  const f = S.f;
  listBase = histBase;
  const evs = S.events.filter(e => { const t = taskById(e.task_id); return (!t || vis(t)) && (!f.q || (e.message || '').toLowerCase().includes(f.q.toLowerCase()) || (t && t.title.toLowerCase().includes(f.q.toLowerCase()))) && (!f.from || new Date(e.at) >= new Date(f.from)) && (!f.to || new Date(e.at) <= new Date(f.to + 'T23:59:59')) && (!f.errors || e.event === 'task_failed'); });
  return `<div class="row" style="margin-bottom:6px"><h1 class="pg grow" style="margin:0">Activity History</h1><button class="btn sm" data-act="export-csv">${ic('download')}CSV</button><button class="btn sm" data-act="export-pdf">${ic('file-text')}PDF</button></div><p class="sub">Permanent record of tasks and events, stored in the database.</p>
  <div class="row" style="margin-bottom:12px;gap:6px"><button class="btn sm ${f.tab === 'tasks' ? 'pri' : ''}" data-act="htab-tasks">Tasks</button><button class="btn sm ${f.tab === 'events' ? 'pri' : ''}" data-act="htab-events">Event log</button></div>
  ${toolbar(`<input type="date" id="f-from" value="${esc(f.from)}" title="From"><input type="date" id="f-to" value="${esc(f.to)}" title="To"><label class="pill" style="cursor:pointer"><input type="checkbox" id="f-err" ${f.errors ? 'checked' : ''} style="width:auto"> Errors only</label><label class="pill" style="cursor:pointer"><input type="checkbox" id="f-arch" ${f.archived ? 'checked' : ''} style="width:auto"> Include archived</label>`, f.tab === 'tasks')}
  ${f.tab === 'tasks' ? `<div class="card" style="padding:0"><div id="tl" class="list"></div></div>` : `<div class="card" style="padding:0"><div class="list">${evs.slice(0, 300).map(e => { const t = taskById(e.task_id); return `<div class="item" ${t ? `data-open="${t.id}"` : ''}><div class="grow"><div>${esc(e.message || e.event)}</div><div class="meta"><span class="tag">${esc(e.event)}</span><span>${esc(t ? t.title : 'System')}</span><span>${fmtT(e.at)}</span></div></div></div>`; }).join('') || '<div class="empty">No events.</div>'}</div></div>`}`;
}
const histBase = () => S.f.archived ? tasksV() : liveTasks();

function vNotifs() {
  const list = S.notifs.filter(n => (!S.prefs.important || n.important) && (!n.task_id || !taskById(n.task_id) || vis(taskById(n.task_id))));
  const ico = { task_started: 'play', task_completed: 'circle-check', task_failed: 'circle-x', task_waiting: 'clock', task_paused: 'pause', deliverable_created: 'file', agent_disconnected: 'wifi-off' };
  return `<div class="row" style="margin-bottom:6px"><h1 class="pg grow" style="margin:0">Notifications</h1><button class="btn sm" data-act="read-all">${ic('check')}Mark all read</button></div>
  <p class="sub">${S.prefs.important ? 'Showing important only (failures, waiting for input, completions, lost connection).' : 'Showing everything.'} <a href="#/settings">Change</a></p>
  <div class="card" style="padding:0"><div class="list">${list.map(n => `<div class="item" data-notif="${n.id}" ${n.task_id ? `data-open="${n.task_id}"` : ''}><span style="color:${n.important ? 'var(--warn)' : 'var(--mu)'}">${ic(ico[n.kind] || 'bell')}</span><div class="grow"><div style="${n.read ? 'color:var(--mu)' : 'font-weight:600'}">${esc(n.title)}</div><div class="meta"><span class="trunc">${esc(n.body)}</span><span>${ago(n.created_at)}</span></div></div>${n.read ? '' : '<span class="dot ok"></span>'}</div>`).join('') || `<div class="empty">${ic('bell')}<div>No notifications.</div></div>`}</div></div>`;
}

function vIntegrations() {
  const c = connState(), i = instinctInteg(), a = S.agents.find(x => x.id === 'instinct');
  const sync = S.rt === 'live' ? 'Realtime channel subscribed' : S.online ? 'Polling every 20s (realtime not subscribed)' : 'Offline, using saved data';
  const sample = JSON.stringify({ p_token: '<NEXUS_INGEST_TOKEN>', p_event: 'task_progress', p_payload: { task_id: 'your-task-id', title: 'Task title', progress: 40, stage: 'Analyzing', message: 'Reading the sources' } }, null, 2);
  const curl = `curl -X POST '${INGEST_URL}' \\\n  -H 'apikey: ${CFG.SUPABASE_ANON_KEY}' \\\n  -H 'Authorization: Bearer ${CFG.SUPABASE_ANON_KEY}' \\\n  -H 'Content-Type: application/json' \\\n  -d '${JSON.stringify({ p_token: '<NEXUS_INGEST_TOKEN>', p_event: 'task_started', p_payload: { task_id: 'demo-1', title: 'Example task', priority: 'high', remaining: ['Collect data', 'Write report'] } })}'`;
  return `<h1 class="pg">Integrations</h1><p class="sub">The connection state below is computed from real events received by the server. It is never set by hand.</p>
  <div class="card" style="margin-bottom:12px"><div class="row" style="margin-bottom:14px"><div class="logo">${ic('bot')}</div><div class="grow"><div style="font-weight:600">Instinct</div><div class="small muted">HTTP event ingest (webhook style)</div></div><span class="pill"><span class="dot ${c.cls}"></span>${c.label}</span></div>
  <dl class="kv"><dt>Connection</dt><dd>${esc(c.detail)}</dd><dt>Last event</dt><dd>${i && i.last_event_at ? fmtT(i.last_event_at) + ' (' + ago(i.last_event_at) + ')' : 'none yet'}</dd><dt>Events received</dt><dd>${i ? i.events_received : 0}</dd><dt>Verified</dt><dd>${i && i.verified ? 'Yes, a valid event with the token was received' : 'No. Becomes yes after the first event with a valid token.'}</dd><dt>Data sync</dt><dd>${esc(sync)}${S.syncAt ? ' · last sync ' + ago(S.syncAt) : ''}${S.syncState === 'error' ? ' · <span style="color:var(--err)">' + esc(S.syncErr || 'error') + '</span>' : ''}</dd><dt>Agent seen</dt><dd>${a ? ago(a.last_seen) : 'never'}</dd></dl>
  <div class="row wrap-r" style="margin-top:14px"><button class="btn" data-act="test-conn">${ic('shield-check')}Test connection</button><button class="btn" data-act="reconnect">${ic('refresh-cw')}Reconnect</button><button class="btn dng" data-act="rotate">${ic('key-round')}Rotate token</button></div></div>
  <div class="card" style="margin-bottom:12px"><h3>${ic('terminal')}Ingest endpoint</h3>
  <dl class="kv"><dt>URL</dt><dd class="mono small" style="word-break:break-all">${esc(INGEST_URL)} <button class="btn sm" data-copy="${esc(INGEST_URL)}">${ic('copy')}</button></dd><dt>Method</dt><dd>POST, JSON body</dd><dt>Headers</dt><dd class="small">apikey and Authorization: Bearer with the project anon key (public by design), Content-Type: application/json</dd><dt>Auth</dt><dd class="small">Secret ingest token in the body field <span class="mono">p_token</span>. Only its SHA-256 hash is stored. The token never appears in this app.</dd></dl>
  <div class="small muted" style="margin:14px 0 6px">Events</div><div class="row wrap-r" style="gap:6px">${['task_created', 'task_started', 'task_progress', 'task_step_completed', 'task_waiting', 'task_paused', 'task_completed', 'task_failed', 'task_cancelled', 'deliverable_created', 'heartbeat'].map(e => `<span class="tag mono">${e}</span>`).join('')}</div>
  <div class="small muted" style="margin:14px 0 6px">Body</div><pre class="code">${esc(sample)}</pre>
  <div class="small muted" style="margin:14px 0 6px">Payload fields (all optional except task_id)</div><pre class="code">task_id (string, required, your own stable id)
title, description, priority (low|medium|high|urgent), stage, notes, tags[]
progress (0-100), message, error, at (ISO time)
remaining: ["step", ...]   step: {"name": "..."} or "name"
deliverable: {"name": "report.pdf", "kind": "file", "url": "https://...", "content": "text"}
agent: {"id": "instinct", "name": "Instinct", "type": "...", "skills": ["..."]}
demo: true  (marks the task as demo data)</pre>
  <div class="small muted" style="margin:14px 0 6px">Example</div><pre class="code">${esc(curl)}</pre></div>
  <div class="card"><h3>${ic('plug')}Adapters</h3><div class="list">
   <div class="item" style="cursor:default"><div class="grow"><b>HTTP event ingest</b><div class="small muted">Active. Used by Instinct to push task events.</div></div><span class="pill"><span class="dot ${c.cls}"></span>${c.label}</span></div>
   <div class="item" style="cursor:default"><div class="grow"><b>Instinct public API</b><div class="small muted">Not available. Instinct has no documented public API.</div></div><span class="pill">Unavailable</span></div>
   <div class="item" style="cursor:default"><div class="grow"><b>MCP server</b><div class="small muted">Not available. Instinct does not expose one.</div></div><span class="pill">Unavailable</span></div>
   <div class="item" style="cursor:default"><div class="grow"><b>Task control commands (pause, resume, cancel, retry)</b><div class="small muted">Not available. Instinct has no inbound control channel, so these buttons are hidden for agent tasks.</div></div><span class="pill">Unavailable</span></div>
   <div class="item" style="cursor:default"><div class="grow"><b>Other agents</b><div class="small muted">Any agent can send events to the same endpoint with its own agent id.</div></div><span class="pill">Extensible</span></div></div></div>`;
}
function vSettings() {
  const p = S.prefs;
  return `<h1 class="pg">Settings</h1><p class="sub">Preferences are saved on this device.</p><div class="grid" style="grid-template-columns:repeat(auto-fit,minmax(320px,1fr))">
  <div class="card"><h3>${ic('bell')}Notifications</h3>
   <label class="sw"><div><div>Important only</div><div class="small muted">Failures, waiting for input, completions, lost connection</div></div><input type="checkbox" data-pref="important" ${p.important ? 'checked' : ''}></label>
   <label class="sw"><div><div>Browser notifications</div><div class="small muted">Shown while the app is open in the background. Closed-app push is not supported.</div></div><input type="checkbox" data-pref="browserNotif" ${p.browserNotif ? 'checked' : ''}></label>
   <label class="f" style="margin-top:10px"><span>Mark agent as disconnected after (minutes without events)</span><input type="number" min="1" max="1440" data-prefn="threshold" value="${p.threshold}"></label></div>
  <div class="card"><h3>${ic('database')}Data</h3>
   <label class="sw"><div><div>Show demo data</div><div class="small muted">Demo tasks are labeled DEMO</div></div><input type="checkbox" data-pref="showDemo" ${p.showDemo ? 'checked' : ''}></label>
   <div class="row wrap-r" style="margin-top:12px"><button class="btn" data-act="demo-load">${ic('sparkles')}Load demo tasks</button><button class="btn dng" data-act="demo-clear">${ic('trash-2')}Remove demo data</button></div>
   <div class="row wrap-r" style="margin-top:12px"><button class="btn" data-act="backup">${ic('download')}Download JSON backup</button></div>
   <div class="small muted" style="margin-top:8px">Everything is stored in the database. The backup downloads all tasks, events, deliverables and notifications.</div></div>
  <div class="card"><h3>${ic('layers')}Task templates</h3>${S.templates.map(t => `<div class="sw"><div><div>${esc(t.name)}</div><div class="small muted">${esc(t.title)} · ${esc(t.priority)}</div></div><div class="row"><button class="btn sm" data-act="tpl-use" data-id="${t.id}">Use</button><button class="btn sm ico dng" data-act="tpl-del" data-id="${t.id}">${ic('trash-2')}</button></div></div>`).join('') || '<div class="small muted">No templates yet.</div>'}<div style="margin-top:12px"><button class="btn" data-act="tpl-new">${ic('plus')}New template</button></div></div>
  <div class="card"><h3>${ic('smartphone')}App</h3><div class="small muted" style="margin-bottom:10px">Signed in as ${esc(S.session.user.email)}</div>
   <div class="row wrap-r">${S.installEvt ? `<button class="btn pri" id="btn-install3">${ic('download')}Install app</button>` : ''}<button class="btn" data-act="logout">${ic('log-out')}Sign out</button></div>
   <div class="small muted" style="margin-top:10px">Android (Chrome): menu, Install app. Windows/macOS (Chrome or Edge): install icon in the address bar. iPhone (Safari): Share, Add to Home Screen.</div></div></div>`;
}

// ---------- task windows ----------
const WTABS = [['overview', 'Overview', 'info'], ['timeline', 'Timeline', 'git-branch'], ['steps', 'Steps', 'list-checks'], ['logs', 'Live Logs', 'terminal'], ['files', 'Deliverables', 'paperclip'], ['notes', 'Notes', 'notebook-pen']];
const isMobile = () => window.innerWidth < 900;
let zTop = 50;
function openTask(id) {
  if (!taskById(id)) return;
  if (!S.open.includes(id)) S.open.push(id);
  const w = S.win[id] = S.win[id] || { tab: 'overview', min: false };
  if (!w.x) { const n = S.open.length - 1, W = window.innerWidth, H = window.innerHeight; w.w = Math.min(580, W - 40); w.h = Math.min(680, H - 100); w.x = Math.max(10, Math.min(W - w.w - 10, 280 + n * 32)); w.y = Math.max(10, 70 + n * 28); }
  w.min = false; S.focus = id; w.z = ++zTop; renderWindows(true);
}
function closeTask(id) { S.open = S.open.filter(x => x !== id); if (S.focus === id) S.focus = S.open[S.open.length - 1] || null; $('#win-' + id)?.remove(); renderWindows(true); }
function winTitle(t) { return `<span class="ttl trunc">${esc(t.title)}</span>`; }
function winSig(t, w) { return [t.updated_at, t.pinned, t.archived, w.tab, S.events.filter(e => e.task_id === t.id).length, S.deliverables.filter(d => d.task_id === t.id).length, S.agents.length].join('|'); }
function renderWindows(force) {
  const root = $('#windows'); if (!root) return;
  if (!S.session || S.route === 'solo') { root.innerHTML = ''; return; }
  const mob = isMobile();
  S.open.forEach(id => {
    const t = taskById(id); if (!t) { S.open = S.open.filter(x => x !== id); $('#win-' + id)?.remove(); return; }
    const w = S.win[id]; let el = $('#win-' + id);
    if (!el) { el = document.createElement('div'); el.className = 'win'; el.id = 'win-' + id; el.dataset.id = id; root.insertBefore(el, $('.dock', root)); }
    el.style.left = w.x + 'px'; el.style.top = w.y + 'px'; el.style.width = w.w + 'px'; el.style.height = w.h + 'px'; el.style.zIndex = w.z || 50;
    const hidden = w.min || (mob && S.focus !== id);
    el.classList.toggle('min', hidden);
    const sig = winSig(t, w);
    if (force || el.dataset.sig !== sig) {
      const typing = el.contains(document.activeElement) && /TEXTAREA|INPUT/.test(document.activeElement.tagName);
      if (typing && !force) return;
      const lg = el.querySelector('.logs'); const nearBottom = !lg || lg.scrollHeight - lg.scrollTop - lg.clientHeight < 40;
      const bodyTop = el.querySelector('.win-b')?.scrollTop || 0;
      el.dataset.sig = sig; el.innerHTML = winInner(t, w);
      const b = el.querySelector('.win-b'); if (b) b.scrollTop = bodyTop;
      const lg2 = el.querySelector('.logs'); if (lg2 && nearBottom) lg2.scrollTop = lg2.scrollHeight;
    }
  });
  let dock = $('.dock', root); if (!dock) { dock = document.createElement('div'); dock.className = 'dock'; root.appendChild(dock); }
  dock.innerHTML = S.open.map(id => { const t = taskById(id); if (!t) return ''; const w = S.win[id]; return `<div class="chip ${S.focus === id && !w.min ? 'on' : ''}" data-wfocus="${id}"><span class="dot ${t.status === 'in_progress' ? 'live' : t.status === 'failed' ? 'err' : t.status === 'completed' ? 'ok' : ''}"></span><span class="trunc">${esc(t.title)}</span><button class="x" data-wclose="${id}" aria-label="Close">${ic('x')}</button></div>`; }).join('');
}
function winInner(t, w) { return `<div class="win-h" data-drag="${t.id}">${stBadge(t.status)}${winTitle(t)}<button class="btn sm ico hide-m" data-wpop="${t.id}" title="Open in its own browser window">${ic('external-link')}</button><button class="btn sm ico hide-m" data-wmin="${t.id}" title="Minimize">${ic('minimize-2')}</button><button class="btn sm ico" data-wclose="${t.id}" title="Close">${ic('x')}</button></div>${winTabs(t, w)}<div class="win-b">${winBody(t, w.tab)}</div>`; }
function winTabs(t, w) { return `<div class="win-tabs">${WTABS.map(([k, l, i]) => `<button class="${w.tab === k ? 'on' : ''}" data-wtab="${k}" data-id="${t.id}">${ic(i)}${l}</button>`).join('')}</div>`; }
function renderSolo() {
  const t = taskById(S.soloId); const app = $('#app');
  if (!t) { app.innerHTML = `<div class="empty" style="padding-top:20vh">${S.loaded ? 'Task not found.' : ic('loader-circle', 'spin') + '<div>Loading</div>'} <div style="margin-top:12px"><a class="btn" href="#/tasks">Back to NEXUS</a></div></div>`; return; }
  const w = S.win[t.id] = S.win[t.id] || { tab: 'overview', min: false };
  const typing = app.contains(document.activeElement) && /TEXTAREA|INPUT/.test(document.activeElement.tagName); if (typing) return;
  app.innerHTML = `<div class="solo-win win" style="position:static;width:100%;height:100%;border-radius:0;min-height:0;display:flex" data-id="${t.id}">${winInner(t, w).replace(/<button class="btn sm ico[^>]*data-wpop[\s\S]*?<\/button>/, '').replace(/<button class="btn sm ico[^>]*data-wmin[\s\S]*?<\/button>/, '').replace(/<button class="btn sm ico" data-wclose[\s\S]*?<\/button>/, `<a class="btn sm" href="#/tasks">NEXUS</a>`)}</div>`;
}
function ringCls(t) { return t.status === 'completed' ? 'ok' : t.status === 'failed' ? 'err' : ''; }
function winBody(t, tab) {
  const evs = S.events.filter(e => e.task_id === t.id).sort((a, b) => new Date(a.at) - new Date(b.at));
  const dels = S.deliverables.filter(d => d.task_id === t.id).sort((a, b) => new Date(b.created_at) - new Date(a.created_at));
  const rem = (t.remaining || []).map(x => typeof x === 'string' ? x : x.name || JSON.stringify(x));
  const first = evs[0];
  if (tab === 'overview') return `<div class="row" style="gap:16px;margin-bottom:16px"><div class="ring ${ringCls(t)}" style="--p:${t.progress || 0}"><b>${t.progress || 0}%</b></div><div class="grow"><div style="font-size:16px;font-weight:600">${esc(t.title)} ${t.is_demo ? '<span class="demo">DEMO</span>' : ''}</div><div class="row wrap-r" style="margin-top:6px;gap:6px">${stBadge(t.status)}${prBadge(t.priority)}${(t.tags || []).map(x => `<span class="tag">${esc(x)}</span>`).join('')}</div></div></div>
  ${t.description ? `<p style="margin:0 0 14px;white-space:pre-wrap">${esc(t.description)}</p>` : ''}
  <dl class="kv"><dt>Agent</dt><dd>${esc(agentName(t.agent_id))}</dd><dt>Current stage</dt><dd>${esc(t.stage || '-')}</dd><dt>Started</dt><dd>${fmtT(t.started_at || first?.at)}</dd><dt>Created</dt><dd>${fmtT(t.created_at)}</dd><dt>Last update</dt><dd>${fmtT(t.updated_at)} <span class="muted small">(${ago(t.updated_at)})</span></dd>${t.completed_at ? `<dt>Finished</dt><dd>${fmtT(t.completed_at)}</dd>` : ''}<dt>Source</dt><dd>${t.source === 'instinct' ? 'Reported by agent' : t.source === 'demo' ? 'Demo data' : 'Created in this app'}</dd></dl>
  ${t.error ? `<div class="card" style="margin-top:14px;border-color:rgba(248,113,113,.4)"><h3 style="color:var(--err)">${ic('alert-triangle')}Error</h3><div class="small" style="white-space:pre-wrap">${esc(t.error)}</div></div>` : ''}
  ${t.notes ? `<div class="card" style="margin-top:14px"><h3>${ic('info')}Agent notes</h3><div class="small" style="white-space:pre-wrap">${esc(t.notes)}</div></div>` : ''}
  <div style="margin-top:16px"><div class="small muted" style="margin-bottom:8px">Task controls</div><div class="row wrap-r" style="gap:6px">${controls(t)}</div>${t.source === 'instinct' ? `<div class="small muted" style="margin-top:8px">Pause, Resume, Cancel and Retry are hidden: Instinct has no control channel, so the app cannot make it act.</div>` : ''}</div>`;
  if (tab === 'timeline') return evs.length ? `<ul class="tl">${evs.map((e, i) => `<li class="${esc(e.event)} ${i === evs.length - 1 ? 'last' : ''}"><div>${esc(e.message || e.event)}</div><div class="small muted">${fmtT(e.at)} · <span class="mono">${esc(e.event)}</span>${e.source === 'app' ? ' · app' : ''}</div></li>`).join('')}</ul>` : `<div class="empty small">No events recorded.</div>`;
  if (tab === 'steps') { const done = t.steps || []; return `<div class="small muted" style="margin-bottom:6px">Completed (${done.length})</div><ul class="steps">${done.map(s => `<li><span class="ok">${ic('circle-check')}</span><div class="grow">${esc(s.name || s)}<div class="small muted">${s.at ? fmtT(s.at) : ''}</div></div></li>`).join('') || '<li class="muted small">None yet.</li>'}</ul>
   <div class="small muted" style="margin:16px 0 6px">Remaining (${rem.length})</div><ul class="steps">${t.status === 'in_progress' && t.stage ? `<li><span style="color:var(--info)">${ic('loader-circle', 'spin')}</span><div class="grow"><b>In progress:</b> ${esc(t.stage)}</div></li>` : ''}${rem.map(s => `<li><span class="muted">${ic('circle-dot')}</span><div class="grow">${esc(s)}</div></li>`).join('') || '<li class="muted small">Nothing remaining reported.</li>'}</ul>`; }
  if (tab === 'logs') return `<div class="logs mono">${evs.map(e => `<div class="${esc(e.event)}"><span class="ts">${fmtTS(e.at)}</span><span class="ev">${esc(e.event)}</span><span>${esc(e.message || '')}</span></div>`).join('') || '<span class="muted">No log lines.</span>'}</div><div class="small muted" style="margin-top:8px">Updates stream in live while this window is open.</div>`;
  if (tab === 'files') return `<div class="row" style="margin-bottom:12px"><div class="grow small muted">Files and outputs for this task.</div><label class="btn sm" style="cursor:pointer">${ic('upload')}Attach file<input type="file" multiple hidden data-upload="${t.id}"></label></div>
   <div class="list">${dels.map(d => `<div class="item" style="cursor:default"><span class="muted">${ic(d.kind === 'attachment' ? 'paperclip' : 'file-text')}</span><div class="grow"><div class="trunc">${esc(d.name)}</div><div class="small muted">${esc(d.kind)} · ${fmtT(d.created_at)}</div></div><button class="btn sm" data-prev="${d.id}">${ic('eye')}</button><button class="btn sm" data-dl="${d.id}">${ic('download')}</button><button class="btn sm ico dng" data-deldel="${d.id}">${ic('trash-2')}</button></div>`).join('') || '<div class="empty small">No files yet.</div>'}</div>`;
  if (tab === 'notes') return `<label class="f"><span>Personal notes (saved when you leave the field)</span><textarea data-notes="${t.id}" rows="8" placeholder="Write notes about this task">${esc(t.personal_notes || '')}</textarea></label>`;
  return '';
}
function controls(t) {
  const b = (a, l, i, cls = '') => `<button class="btn sm ${cls}" data-cstatus="${a}" data-id="${t.id}">${ic(i)}${l}</button>`;
  let h = '';
  if (t.source !== 'instinct') {
    const s = t.status;
    if (['new', 'pending', 'assigned'].includes(s)) h += b('in_progress', 'Start', 'play') + b('cancelled', 'Cancel', 'ban', 'dng');
    if (s === 'in_progress') h += b('paused', 'Pause', 'pause') + b('completed', 'Complete', 'circle-check') + b('cancelled', 'Cancel', 'ban', 'dng');
    if (s === 'waiting' || s === 'paused') h += b('in_progress', 'Resume', 'play') + b('cancelled', 'Cancel', 'ban', 'dng');
    if (s === 'failed' || s === 'cancelled') h += b('pending', 'Retry', 'rotate-ccw');
  }
  h += `<button class="btn sm" data-act="edit" data-id="${t.id}">${ic('pencil')}Edit Task</button><button class="btn sm" data-act="pin" data-id="${t.id}">${ic('pin')}${t.pinned ? 'Unpin' : 'Pin'}</button><button class="btn sm" data-act="archive" data-id="${t.id}">${ic('archive')}${t.archived ? 'Unarchive' : 'Archive'}</button><button class="btn sm dng" data-act="delete" data-id="${t.id}">${ic('trash-2')}Delete</button>`;
  return h;
}

// ---------- modals & actions ----------
function modal(html, wide) { $('#modal-root').innerHTML = `<div class="modal-bg" id="mbg"><div class="modal ${wide ? 'wide' : ''}">${html}</div></div>`; const f = $('#modal-root input[type=text],#modal-root textarea'); if (f && !isMobile()) f.focus(); }
function closeModal() { $('#modal-root').innerHTML = ''; }
function taskForm(t, tpl) {
  const v = t || tpl || {}; const manual = !t || t.source !== 'instinct';
  const tpls = !t && S.templates.length ? `<label class="f"><span>Template</span><select id="tf-tpl"><option value="">None</option>${S.templates.map(x => `<option value="${x.id}">${esc(x.name)}</option>`).join('')}</select></label>` : '';
  modal(`<h3>${t ? 'Edit Task' : 'New Task'}</h3><form id="task-form" data-id="${t ? t.id : ''}">${tpls}
   <label class="f"><span>Task name</span><input type="text" id="tf-title" required value="${esc(v.title || '')}"></label>
   <label class="f"><span>Description</span><textarea id="tf-desc">${esc(v.description || '')}</textarea></label>
   <div class="grid" style="grid-template-columns:1fr 1fr"><label class="f"><span>Agent</span><select id="tf-agent">${agentOptions(t ? t.agent_id : 'instinct')}</select></label>
   <label class="f"><span>Priority</span><select id="tf-prio">${PRIOS.map(p => `<option value="${p}" ${(v.priority || 'medium') === p ? 'selected' : ''}>${p[0].toUpperCase() + p.slice(1)}</option>`).join('')}</select></label></div>
   <label class="f"><span>Tags (comma separated)</span><input type="text" id="tf-tags" value="${esc((v.tags || []).join(', '))}"></label>
   ${t && manual ? `<div class="grid" style="grid-template-columns:1fr 1fr"><label class="f"><span>Progress %</span><input type="number" min="0" max="100" id="tf-prog" value="${t.progress || 0}"></label><label class="f"><span>Current stage</span><input type="text" id="tf-stage" value="${esc(t.stage || '')}"></label></div>` : ''}
   ${manual ? `<label class="f"><span>Remaining steps (one per line)</span><textarea id="tf-rem">${esc(((t && t.remaining) || []).map(x => typeof x === 'string' ? x : x.name).join('\n'))}</textarea></label>` : ''}
   ${!t ? `<div class="small muted" style="margin-bottom:10px">This task is tracked in the app. Instinct is not notified automatically; tell it about the task separately.</div>` : ''}
   <div class="acts"><button type="button" class="btn" data-act="close">Cancel</button><button class="btn pri" type="submit">${t ? 'Save' : 'Create task'}</button></div></form>`);
}
function tplForm() {
  modal(`<h3>New template</h3><form id="tpl-form"><label class="f"><span>Template name</span><input type="text" id="tp-name" required></label><label class="f"><span>Task name</span><input type="text" id="tp-title" required></label><label class="f"><span>Description</span><textarea id="tp-desc"></textarea></label><div class="grid" style="grid-template-columns:1fr 1fr"><label class="f"><span>Priority</span><select id="tp-prio">${PRIOS.map(p => `<option value="${p}" ${p === 'medium' ? 'selected' : ''}>${p[0].toUpperCase() + p.slice(1)}</option>`).join('')}</select></label><label class="f"><span>Tags</span><input type="text" id="tp-tags"></label></div><div class="acts"><button type="button" class="btn" data-act="close">Cancel</button><button class="btn pri" type="submit">Save</button></div></form>`);
}
const splitTags = s => (s || '').split(',').map(x => x.trim()).filter(Boolean);
async function setStatus(id, s) {
  const t = taskById(id); if (!t) return; const now = new Date().toISOString();
  const patch = { status: s, updated_at: now };
  if (s === 'in_progress') patch.started_at = t.started_at || now;
  if (s === 'completed') { patch.progress = 100; patch.completed_at = now; patch.remaining = []; }
  if (s === 'cancelled') patch.completed_at = now;
  if (s === 'pending') { patch.progress = 0; patch.error = ''; patch.completed_at = null; }
  await write('nexus_tasks', 'update', patch, id);
  const lbl = { in_progress: t.status === 'paused' || t.status === 'waiting' ? 'Resumed' : 'Started', paused: 'Paused', completed: 'Completed', cancelled: 'Cancelled', pending: 'Retry queued' }[s];
  await logEvent(id, 'app_' + s, lbl + ' from the app');
  if (s === 'completed') notify(id, 'task_completed', 'Task completed: ' + t.title, 'Marked completed in the app', true);
  if (s === 'in_progress' && t.status !== 'paused' && t.status !== 'waiting') notify(id, 'task_started', 'Task started: ' + t.title, 'Started from the app', false);
}
async function loadDemo() {
  const now = Date.now(), mk = (title, status, prog, stage, pr, tags, steps, rem, ageM, err) => {
    const id = uuid(), c = new Date(now - ageM * 60000).toISOString();
    return { t: { id, external_id: 'demo-' + id.slice(0, 8), title, description: 'Demo task for trying the interface. Not real work.', agent_id: 'instinct', priority: pr, status, progress: prog, stage, steps: steps.map((s, i) => ({ name: s, at: new Date(now - (ageM - i * 3) * 60000).toISOString() })), remaining: rem, tags: [...tags, 'demo'], is_demo: true, source: 'demo', created_at: c, updated_at: new Date(now - Math.max(1, ageM - 20) * 60000).toISOString(), started_at: status === 'new' ? null : c, completed_at: ['completed', 'failed'].includes(status) ? new Date(now - 60000).toISOString() : null, error: err || '' }, ev: [['task_created', 'Task created'], ...steps.map(s => ['task_step_completed', 'Step completed: ' + s])].map(([e, m], i) => ({ task_id: id, event: e, message: m, payload: {}, source: 'demo', at: new Date(now - (ageM - i * 3) * 60000).toISOString() })) };
  };
  const items = [
    mk('Demo: Research competitors', 'in_progress', 55, 'Comparing pricing pages', 'high', ['research'], ['Collected sources', 'Extracted pricing'], ['Compare plans', 'Write summary'], 90),
    mk('Demo: Draft weekly report', 'completed', 100, 'Done', 'medium', ['report'], ['Gathered data', 'Wrote draft', 'Formatted'], [], 300),
    mk('Demo: Book venue', 'failed', 40, 'Contacting venue', 'urgent', ['booking'], ['Found venues'], ['Confirm date'], 200, 'Venue site returned an error during checkout.'),
    mk('Demo: Confirm budget', 'waiting', 70, 'Waiting for your approval', 'high', ['finance'], ['Prepared options'], ['Apply choice'], 40),
    mk('Demo: Organize inbox', 'new', 0, '', 'low', ['email'], [], ['Sort', 'Label'], 10)
  ];
  for (const it of items) { await write('nexus_tasks', 'insert', it.t); for (const e of it.ev) await write('nexus_events', 'insert', e); }
  S.prefs.showDemo = true; savePrefs(); toast('Demo data loaded', 'Marked DEMO everywhere', 'ok');
}
async function clearDemo() {
  const { error } = await sb.from('nexus_tasks').delete().eq('is_demo', true);
  if (error) return toast('Failed', error.message, 'err');
  S.tasks = S.tasks.filter(t => !t.is_demo); toast('Demo data removed', '', 'ok'); loadAll(true);
}
function download(name, text, type = 'text/plain') { const a = document.createElement('a'); a.href = URL.createObjectURL(new Blob([text], { type })); a.download = name; document.body.appendChild(a); a.click(); a.remove(); }
function exportCSV() {
  const rows = filterTasks(histBase); const q = v => '"' + String(v ?? '').replace(/"/g, '""') + '"';
  const head = ['id', 'title', 'status', 'priority', 'agent', 'progress', 'stage', 'tags', 'created_at', 'updated_at', 'completed_at', 'error'];
  download('nexus-tasks.csv', '\ufeff' + head.join(',') + '\n' + rows.map(t => [t.external_id || t.id, t.title, t.status, t.priority, agentName(t.agent_id), t.progress, t.stage, (t.tags || []).join(';'), t.created_at, t.updated_at, t.completed_at, t.error].map(q).join(',')).join('\n'), 'text/csv');
}
function exportPDF() {
  const rows = filterTasks(histBase), T = liveTasks(); const done = T.filter(t => t.status === 'completed').length, fail = T.filter(t => t.status === 'failed').length;
  const w = window.open('', '_blank'); if (!w) return toast('Popup blocked', 'Allow popups to export the PDF', 'err');
  w.document.write(`<html><head><title>NEXUS AI report</title><style>body{font:12px system-ui;margin:24px;color:#111}h1{font-size:18px}table{border-collapse:collapse;width:100%}td,th{border:1px solid #ccc;padding:5px 7px;text-align:left;vertical-align:top}th{background:#eee}</style></head><body><h1>NEXUS AI - Task report</h1><p>Generated ${new Date().toLocaleString()} · ${rows.length} task(s) · Completed ${done} · Failed ${fail}</p><table><tr><th>Task</th><th>Status</th><th>Priority</th><th>Agent</th><th>Progress</th><th>Created</th><th>Updated</th></tr>${rows.map(t => `<tr><td>${esc(t.title)}${t.error ? '<br><i>' + esc(t.error) + '</i>' : ''}</td><td>${STATUS[t.status]?.[0]}</td><td>${esc(t.priority)}</td><td>${esc(agentName(t.agent_id))}</td><td>${t.progress}%</td><td>${fmtT(t.created_at)}</td><td>${fmtT(t.updated_at)}</td></tr>`).join('')}</table><script>setTimeout(()=>print(),300)<\/script></body></html>`); w.document.close();
}
async function fileUrl(d) { const { data, error } = await sb.storage.from('nexus-files').createSignedUrl(d.storage_path, 300); if (error) { toast('File error', error.message, 'err'); return null; } return data.signedUrl; }
async function previewDel(d) {
  let body = '';
  if (d.content) body = `<pre class="code">${esc(d.content)}</pre>`;
  else { const u = d.storage_path ? await fileUrl(d) : d.url; if (!u) return; body = /\.(png|jpe?g|gif|webp|svg)(\?|$)/i.test(d.name + ' ' + u) ? `<img src="${esc(u)}" style="max-width:100%;border-radius:8px">` : /\.pdf(\?|$)/i.test(d.name + ' ' + u) ? `<iframe src="${esc(u)}" style="width:100%;height:60vh;border:0;border-radius:8px;background:#fff"></iframe>` : `<p><a href="${esc(u)}" target="_blank" rel="noopener">Open ${esc(d.name)}</a></p>`; }
  modal(`<h3>${esc(d.name)}</h3>${body}<div class="acts"><button class="btn" data-act="close">Close</button></div>`, true);
}
async function dlDel(d) { if (d.content) return download(d.name, d.content); const u = d.storage_path ? await fileUrl(d) : d.url; if (u) window.open(u, '_blank', 'noopener'); }
async function uploadFiles(taskId, files) {
  if (!navigator.onLine) return toast('Offline', 'Attach files when you are online', 'err');
  for (const f of files) {
    if (f.size > 25 * 1024 * 1024) { toast('Too large', f.name + ' is over 25 MB', 'err'); continue; }
    const path = `${taskId}/${uuid()}-${f.name.replace(/[^\w.\-]+/g, '_')}`;
    const { error } = await sb.storage.from('nexus-files').upload(path, f, { contentType: f.type || 'application/octet-stream' });
    if (error) { toast('Upload failed', error.message, 'err'); continue; }
    await write('nexus_deliverables', 'insert', { task_id: taskId, name: f.name, kind: 'attachment', storage_path: path, created_at: new Date().toISOString() });
    await logEvent(taskId, 'app_attachment', 'Attached file: ' + f.name);
  }
}
async function testConn() {
  const out = []; const ok = (l, d, g = true) => out.push([g, l, d]);
  modal(`<h3>Test connection</h3><div class="empty">${ic('loader-circle', 'spin')}<div>Testing</div></div>`);
  try { const { error } = await sb.from('nexus_integrations').select('id').limit(1); ok('Database reachable', error ? error.message : 'Authenticated read succeeded', !error); } catch (e) { ok('Database reachable', e.message, false); }
  try { const r = await fetch(INGEST_URL, { method: 'POST', headers: { apikey: CFG.SUPABASE_ANON_KEY, Authorization: 'Bearer ' + CFG.SUPABASE_ANON_KEY, 'Content-Type': 'application/json' }, body: JSON.stringify({ p_token: 'connection-test', p_event: 'heartbeat', p_payload: {} }) }); ok('Ingest endpoint live', r.status === 401 ? 'Endpoint answered and rejected an invalid token (HTTP 401), as expected' : 'Unexpected HTTP ' + r.status, r.status === 401); } catch (e) { ok('Ingest endpoint live', e.message, false); }
  ok('Realtime channel', S.rt === 'live' ? 'Subscribed' : 'Not subscribed (status: ' + S.rt + ')', S.rt === 'live');
  await loadAll(true); const c = connState();
  ok('Agent verified', c.k === 'none' ? 'No valid event from Instinct received yet' : c.detail, c.k === 'ok');
  modal(`<h3>Test connection</h3><div class="list">${out.map(([g, l, d]) => `<div class="item" style="cursor:default"><span style="color:${g ? 'var(--ok)' : 'var(--err)'}">${ic(g ? 'circle-check' : 'circle-x')}</span><div class="grow"><div>${l}</div><div class="small muted">${esc(d)}</div></div></div>`).join('')}</div><div class="acts"><button class="btn" data-act="close">Close</button></div>`);
}
async function reconnect() { toast('Reconnecting', '', ''); startRealtime(); await loadAll(); toast('Reconnected', 'Data refreshed', 'ok'); }
function rotateConfirm() { modal(`<h3>Rotate ingest token</h3><p class="muted">This creates a new token and invalidates the current one. Anything pushing events with the old token will be rejected until it uses the new one. The new token is shown once.</p><div class="acts"><button class="btn" data-act="close">Cancel</button><button class="btn dng" data-act="rotate-go">Rotate</button></div>`); }
async function rotateGo() {
  const { data, error } = await sb.rpc('nexus_rotate_token', { p_integration: 'instinct' });
  if (error) return modal(`<h3>Failed</h3><p>${esc(error.message)}</p><div class="acts"><button class="btn" data-act="close">Close</button></div>`);
  modal(`<h3>New ingest token</h3><p class="muted small">Copy it now. It will not be shown again.</p><pre class="code" id="newtok">${esc(data)}</pre><div class="acts"><button class="btn" data-copy="${esc(data)}">${ic('copy')}Copy</button><button class="btn pri" data-act="close">Done</button></div>`); loadAll(true);
}

// ---------- events ----------
document.addEventListener('click', async e => {
  const el = e.target.closest('[data-open],[data-go],[data-act],[data-wtab],[data-wclose],[data-wmin],[data-wpop],[data-wfocus],[data-cstatus],[data-day],[data-prev],[data-dl],[data-deldel],[data-copy],[data-notif],#btn-new,#btn-more,#btn-menu,#drawer-bg,#btn-logout,#btn-logout2,#btn-install,#btn-install2,#btn-install3,#mbg');
  if (!el) return;
  const d = el.dataset;
  if (el.id === 'mbg') { if (e.target === el) closeModal(); return; }
  if (el.id === 'btn-new') return taskForm();
  if (el.id === 'btn-more' || el.id === 'btn-menu') { S.drawer = true; return renderSide(); }
  if (el.id === 'drawer-bg') { S.drawer = false; return renderSide(); }
  if (/btn-logout/.test(el.id)) { e.preventDefault(); return doLogout(); }
  if (/btn-install/.test(el.id)) { S.installEvt.prompt(); S.installEvt = null; return renderAll(); }
  if (d.copy) { try { await navigator.clipboard.writeText(d.copy); toast('Copied', '', 'ok'); } catch (x) { toast('Copy failed', 'Select and copy manually', 'err'); } return; }
  if (d.wclose) { e.stopPropagation(); return closeTask(d.wclose); }
  if (d.wmin) { S.win[d.wmin].min = true; return renderWindows(true); }
  if (d.wpop) { const id = d.wpop; closeTask(id); window.open(location.pathname + '#/task/' + id, 'nx-' + id, 'popup,width=520,height=760'); return; }
  if (d.wfocus) { const w = S.win[d.wfocus]; if (S.focus === d.wfocus && !w.min && !isMobile()) w.min = true; else { w.min = false; S.focus = d.wfocus; w.z = ++zTop; } return renderWindows(true); }
  if (d.wtab) { const w = S.win[d.id] = S.win[d.id] || { tab: 'overview' }; w.tab = d.wtab; return S.route === 'solo' ? renderSolo() : renderWindows(true); }
  if (d.cstatus) { return setStatus(d.id, d.cstatus); }
  if (d.open) { if (d.notif) write('nexus_notifications', 'update', { read: true }, d.notif); return openTask(d.open); }
  if (d.go) return go(d.go);
  if (d.day) { S.calSel = S.calSel === d.day ? null : d.day; return renderView(true); }
  if (d.prev) return previewDel(S.deliverables.find(x => x.id === d.prev));
  if (d.dl) return dlDel(S.deliverables.find(x => x.id === d.dl));
  if (d.deldel) { if (confirm('Delete this file?')) { const f = S.deliverables.find(x => x.id === d.deldel); if (f.storage_path) sb.storage.from('nexus-files').remove([f.storage_path]); write('nexus_deliverables', 'delete', null, d.deldel); } return; }
  if (d.notif) { write('nexus_notifications', 'update', { read: true }, d.notif); if (d.open) return; return; }
  const a = d.act; if (!a) return;
  const id = d.id, t = id && taskById(id);
  switch (a) {
    case 'close': return closeModal();
    case 'new': return taskForm();
    case 'edit': return taskForm(t);
    case 'pin': return write('nexus_tasks', 'update', { pinned: !t.pinned, updated_at: new Date().toISOString() }, id);
    case 'archive': await write('nexus_tasks', 'update', { archived: !t.archived, updated_at: new Date().toISOString() }, id); if (!t.archived) toast('Archived', 'Find it in Activity History with "Include archived"', ''); return;
    case 'delete': if (confirm('Delete this task and its history permanently?')) { closeTask(id); await write('nexus_tasks', 'delete', null, id); } return;
    case 'cal-prev': S.cal = new Date(S.cal.getFullYear(), S.cal.getMonth() - 1, 1); return renderView(true);
    case 'cal-next': S.cal = new Date(S.cal.getFullYear(), S.cal.getMonth() + 1, 1); return renderView(true);
    case 'cal-today': S.cal = new Date(); return renderView(true);
    case 'htab-tasks': S.f.tab = 'tasks'; return renderView(true);
    case 'htab-events': S.f.tab = 'events'; return renderView(true);
    case 'export-csv': return exportCSV();
    case 'export-pdf': return exportPDF();
    case 'read-all': S.notifs.filter(n => !n.read).forEach(n => write('nexus_notifications', 'update', { read: true }, n.id)); return;
    case 'test-conn': return testConn();
    case 'reconnect': return reconnect();
    case 'rotate': return rotateConfirm();
    case 'rotate-go': return rotateGo();
    case 'demo-load': return loadDemo();
    case 'demo-clear': return clearDemo();
    case 'backup': return download('nexus-backup-' + new Date().toISOString().slice(0, 10) + '.json', JSON.stringify({ exported_at: new Date().toISOString(), tasks: S.tasks, events: S.events, deliverables: S.deliverables, notifications: S.notifs, agents: S.agents, templates: S.templates }, null, 2), 'application/json');
    case 'tpl-new': return tplForm();
    case 'tpl-del': return write('nexus_templates', 'delete', null, id);
    case 'tpl-use': return taskForm(null, S.templates.find(x => x.id === id));
    case 'logout': return doLogout();
  }
});
document.addEventListener('submit', async e => {
  e.preventDefault();
  if (e.target.id === 'login-form') {
    const btn = e.target.querySelector('button'); btn.disabled = true;
    const { error } = await sb.auth.signInWithPassword({ email: $('#lg-email').value.trim(), password: $('#lg-pass').value });
    if (error) { renderLogin(error.message); }
    return;
  }
  if (e.target.id === 'task-form') {
    const id = e.target.dataset.id, now = new Date().toISOString();
    const base = { title: $('#tf-title').value.trim(), description: $('#tf-desc').value, agent_id: $('#tf-agent').value, priority: $('#tf-prio').value, tags: splitTags($('#tf-tags').value), updated_at: now };
    const rem = $('#tf-rem') ? $('#tf-rem').value.split('\n').map(x => x.trim()).filter(Boolean) : null;
    if (id) { const p = { ...base }; if (rem) p.remaining = rem; if ($('#tf-prog')) { p.progress = Math.max(0, Math.min(100, +$('#tf-prog').value || 0)); p.stage = $('#tf-stage').value; } closeModal(); await write('nexus_tasks', 'update', p, id); await logEvent(id, 'app_edited', 'Task edited in the app'); }
    else { const tid = uuid(); closeModal(); await write('nexus_tasks', 'insert', { id: tid, ...base, status: 'new', progress: 0, steps: [], remaining: rem || [], source: 'manual', created_at: now, is_demo: false }); await logEvent(tid, 'task_created', 'Task created in the app'); openTask(tid); }
    return;
  }
  if (e.target.id === 'tpl-form') { closeModal(); await write('nexus_templates', 'insert', { name: $('#tp-name').value.trim(), title: $('#tp-title').value.trim(), description: $('#tp-desc').value, priority: $('#tp-prio').value, tags: splitTags($('#tp-tags').value), created_at: new Date().toISOString() }); }
});
document.addEventListener('input', e => {
  const t = e.target;
  if (t.id === 'f-q' || t.id === 'f-q-k') { S.f.q = t.value; if (S.route === 'kanban') renderView(true), $('#f-q-k').focus(), $('#f-q-k').setSelectionRange(99, 99); else if (S.route === 'history' && S.f.tab === 'events') renderView(true), $('#f-q').focus(), $('#f-q').setSelectionRange(99, 99); else fillList(); }
});
document.addEventListener('change', async e => {
  const t = e.target;
  const map = { 'f-status': 'status', 'f-agent': 'agent', 'f-prio': 'prio', 'f-from': 'from', 'f-to': 'to' };
  if (map[t.id]) { S.f[map[t.id]] = t.value; return S.route === 'history' && S.f.tab === 'events' ? renderView(true) : fillList(); }
  if (t.id === 'f-err') { S.f.errors = t.checked; return S.route === 'history' && S.f.tab === 'events' ? renderView(true) : fillList(); }
  if (t.id === 'f-arch') { S.f.archived = t.checked; return fillList(); }
  if (t.id === 'tf-tpl') { const tp = S.templates.find(x => x.id === t.value); if (tp) { $('#tf-title').value = tp.title; $('#tf-desc').value = tp.description || ''; $('#tf-prio').value = tp.priority; $('#tf-tags').value = (tp.tags || []).join(', '); } return; }
  if (t.dataset.pref) { S.prefs[t.dataset.pref] = t.checked; savePrefs(); if (t.dataset.pref === 'browserNotif' && t.checked && 'Notification' in window) { const r = await Notification.requestPermission(); if (r !== 'granted') { S.prefs.browserNotif = false; savePrefs(); toast('Permission denied', 'Browser notifications are blocked', 'err'); } } return renderAll(); }
  if (t.dataset.prefn) { S.prefs[t.dataset.prefn] = Math.max(1, +t.value || 30); savePrefs(); return; }
  if (t.dataset.upload) { await uploadFiles(t.dataset.upload, [...t.files]); t.value = ''; return; }
});
document.addEventListener('focusout', e => { const t = e.target; if (t.dataset && t.dataset.notes) { const task = taskById(t.dataset.notes); if (task && task.personal_notes !== t.value) write('nexus_tasks', 'update', { personal_notes: t.value }, task.id); } });
// window dragging (desktop)
let drag = null;
document.addEventListener('pointerdown', e => {
  const h = e.target.closest('[data-drag]'); const win = h && h.closest('.win');
  if (!h || !win || isMobile() || e.target.closest('button,a') || S.route === 'solo') { const w2 = e.target.closest('.win'); if (w2 && w2.dataset.id && S.win[w2.dataset.id] && S.route !== 'solo') { S.focus = w2.dataset.id; S.win[S.focus].z = ++zTop; w2.style.zIndex = zTop; } return; }
  const id = win.dataset.id, w = S.win[id]; S.focus = id; w.z = ++zTop; win.style.zIndex = w.z; drag = { id, win, dx: e.clientX - w.x, dy: e.clientY - w.y }; h.setPointerCapture(e.pointerId);
});
document.addEventListener('pointermove', e => { if (!drag) return; const w = S.win[drag.id]; w.x = Math.max(-200, Math.min(window.innerWidth - 80, e.clientX - drag.dx)); w.y = Math.max(0, Math.min(window.innerHeight - 40, e.clientY - drag.dy)); drag.win.style.left = w.x + 'px'; drag.win.style.top = w.y + 'px'; });
document.addEventListener('pointerup', () => { drag = null; });
window.addEventListener('resize', debounce(() => renderWindows(true), 200));
window.addEventListener('online', () => { S.online = true; renderTop(); flushQueue(); startRealtime(); loadAll(true); });
window.addEventListener('offline', () => { S.online = false; renderTop(); });
window.addEventListener('beforeinstallprompt', e => { e.preventDefault(); S.installEvt = e; if (S.session) renderAll(); });
document.addEventListener('keydown', e => { if (e.key === 'Escape') closeModal(); });
document.addEventListener('visibilitychange', () => { if (!document.hidden && S.session && navigator.onLine) loadAll(true); });

// ---------- auth & boot ----------
async function doLogout() { stopRealtime(); await sb.auth.signOut(); localStorage.removeItem(CACHE_KEY); S.tasks = S.events = S.deliverables = S.notifs = S.agents = S.integ = S.templates = []; S.open = []; S.loaded = false; S.session = null; $('#windows').innerHTML = ''; renderLogin(); }
async function onSession(session) {
  const was = !!S.session; S.session = session;
  if (!session) { stopRealtime(); renderLogin(); return; }
  if (session.user.email !== CFG.OWNER_EMAIL) { await sb.auth.signOut(); S.session = null; return renderLogin('This account is not allowed here.'); }
  if (was) return;
  const p = parseHash(); S.route = p.route; S.soloId = p.id;
  loadCache(); renderAll();
  await flushQueue(); await loadAll(); startRealtime();
}
async function boot() {
  if ('serviceWorker' in navigator) navigator.serviceWorker.register('sw.js').catch(() => {});
  const p = parseHash(); S.route = p.route; S.soloId = p.id;
  sb.auth.onAuthStateChange((ev, s) => { if (ev === 'SIGNED_OUT') onSession(null); else if (s && (ev === 'SIGNED_IN' || ev === 'INITIAL_SESSION')) onSession(s); });
  const { data } = await sb.auth.getSession();
  if (!data.session) renderLogin(); else onSession(data.session);
  setTimeout(() => $('#splash')?.classList.add('hide'), 700); setTimeout(() => $('#splash')?.remove(), 1300);
}
window.NX = { S, sb, loadAll };
boot();
})();
