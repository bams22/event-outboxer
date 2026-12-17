import {configuration, client} from './api.js';
import {icon} from './icons.js';
import {button, dashboard, date, el, eventDetails, eventList, filters, localDate, tool, workers} from './views.js';
import {batchAction, bulkType, closeAction, singleAction} from './actions.js';
import {relayView} from './relay.js';
import {jobsView} from './jobs.js';

const $ = selector => document.querySelector(selector);
const welcome = $('#welcome');
const login = $('#login');
const workspace = $('#workspace');
const content = $('#content');
const pageHeader = $('#page-header');
const notice = $('#notice');
const username = $('#username');
const secret = $('#secret');
const lookup = $('#uuid');
const relayLink = $('nav a[href="#relay"]');
const screens = {
  dashboard: 'Dashboard', events: 'Events', disabled: 'Disabled', archive: 'Archive',
  relay: 'Stream Relay', workers: 'Workers'
};
const uuid = /^[a-f\d]{8}-(?:[a-f\d]{4}-){3}[a-f\d]{12}$/i;
let config, session, current, timer, lists;
let automatic = true;
let revision = 0;

for (const node of document.querySelectorAll('[data-icon]')) node.replaceChildren(icon(node.dataset.icon));

function setTheme(dark) {
  document.documentElement.dataset.theme = dark ? 'dark' : 'light';
  const label = dark ? 'Switch to light theme' : 'Switch to dark theme';
  $('#theme').replaceChildren(icon(dark ? 'sun' : 'moon'));
  $('#theme').setAttribute('aria-label', label);
  $('#theme').title = label;
}
setTheme(matchMedia('(prefers-color-scheme: dark)').matches);
$('#theme').onclick = () => setTheme(document.documentElement.dataset.theme !== 'dark');

function menu(open) {
  workspace.classList.toggle('expanded', open);
  $('#menu').setAttribute('aria-expanded', String(open));
}
$('#menu').onclick = () => menu(!workspace.classList.contains('expanded'));
$('#surface').addEventListener('click', event => {
  if (!event.target.closest('#menu')) menu(false);
});

function setVisibility(visible) {
  const field = config.mode === 'BASIC' ? 'password' : 'token';
  secret.type = visible ? 'text' : 'password';
  $('#reveal').replaceChildren(icon(visible ? 'eyeOff' : 'eye'));
  $('#reveal').setAttribute('aria-label', (visible ? 'Hide ' : 'Show ') + field);
}
$('#reveal').onclick = () => setVisibility(secret.type === 'password');

function loginError(message) {
  $('#login-error').textContent = message;
  $('#login-error').hidden = !message;
}

function endSession(message = '') {
  revision++;
  if (session) history.replaceState(null, '', location.pathname);
  document.title = 'Event Outboxer';
  session?.close();
  session = null;
  relayLink.hidden = true;
  lists = {};
  current = null;
  clearTimeout(timer);
  closeAction();
  content.replaceChildren();
  pageHeader.replaceChildren();
  notice.replaceChildren();
  lookup.value = '';
  menu(false);
  workspace.hidden = true;
  welcome.hidden = false;
  login.reset();
  setVisibility(false);
  login.querySelector('[type=submit]').disabled = false;
  loginError(message);
  (username.disabled ? secret : username).focus();
}
$('#logout').onclick = () => endSession();
window.addEventListener('pagehide', () => { if (config) endSession(); });

login.onsubmit = async event => {
  event.preventDefault();
  if (session) return;
  loginError('');
  login.querySelector('[type=submit]').disabled = true;
  const api = client(config, username.value, secret.value);
  login.reset();
  setVisibility(false);
  session = {
    get:api.get, close:api.close, signal:api.signal,
    async post(path, body) {
      try { return await api.post(path, body); }
      catch (error) {
        if (error.status === 401 && session?.get === api.get) endSession(error.message);
        throw error;
      }
    }
  };
  try {
    const snapshot = await api.get('/overview');
    if (session?.get !== api.get) return;
    relayLink.hidden = snapshot.relayEnabled !== true;
    if (!relayLink.hidden && snapshot.relayBulkEnabled === true) {
      session.bulk = {defaultRate:snapshot.relayDefaultRate,maxRate:snapshot.relayMaxRate};
    }
    lists = {};
    welcome.hidden = true;
    workspace.hidden = false;
    navigate(snapshot);
  } catch (error) {
    if (session?.get === api.get) endSession(error.message);
  }
};

configuration().then(settings => {
  config = settings;
  const basic = config.mode === 'BASIC';
  document.querySelectorAll('[data-service]').forEach(node => {node.textContent = config.applicationName;});
  $('#username-field').hidden = !basic;
  username.disabled = !basic;
  username.required = basic;
  $('#secret-label').textContent = basic ? 'Password' : 'Access token';
  $('#auth-name').textContent = basic ? 'Basic authentication' : 'Application token';
  login.hidden = false;
  $('#privacy').hidden = false;
  endSession();
}).catch(() => {
  document.querySelector('.login-panel .service').hidden = true;
  loginError('Could not load the admin configuration. Check your connection and reload.');
});

function go(hash) {
  if (location.hash === '#' + hash) navigate();
  else location.hash = hash;
}

function openEvents(status, type = '') {
  const view = status === 'DISABLED' ? 'disabled' : 'events';
  lists[view] = {params:{status,type}, cursors:[]};
  go(view);
}

function showEvent(id, archive) {
  if (uuid.test(id)) go(`${current.view}/${archive ? 'archive' : 'event'}/${id}`);
}

lookup.oninput = () => lookup.setCustomValidity('');
$('#lookup').onsubmit = event => {
  event.preventDefault();
  const id = lookup.value.trim();
  if (!uuid.test(id)) {
    lookup.setCustomValidity('Enter an event UUID.');
    lookup.reportValidity();
    return;
  }
  lookup.value = '';
  showEvent(id, current.view === 'archive');
};
document.addEventListener('keydown', event => {
  if (workspace.hidden || $('#action').open) return;
  if (event.key === 'Escape') menu(false);
  if (event.key === '/' && !event.target.matches('input,select,textarea')) {
    event.preventDefault();
    lookup.focus();
  }
});

function message(text, error = false) {
  notice.hidden = !text;
  notice.className = error ? 'error' : 'success';
  notice.replaceChildren(icon(error ? 'alert' : 'check'), el('span',{},text),
    tool('Dismiss','cross', () => {notice.hidden = true;}));
}

function navigate(snapshot, success) {
  if (!session || workspace.hidden) return;
  const [name, ...parts] = location.hash.slice(1).split('/');
  const view = Object.hasOwn(screens, name) && !(name === 'relay' && relayLink.hidden) ? name : 'dashboard';
  const jobs = view === 'relay' && session.bulk && parts[0] === 'jobs';
  const jobId = jobs && uuid.test(parts[1]) ? parts[1] : null;
  const [source,id] = jobId ? parts.slice(2) : parts;
  const details = (source === 'event' || source === 'archive') && uuid.test(id);
  current = {view, id:details ? id : null, archive:source === 'archive', jobId};
  if (jobs && !details) current.jobs = jobsView(session,jobId,lists.jobs ??= {},load);
  menu(false);
  closeAction();
  for (const link of document.querySelectorAll('nav a')) {
    if (link.hash === '#' + view) link.setAttribute('aria-current','page');
    else link.removeAttribute('aria-current');
  }
  const title = details ? 'Event details' : jobs ? (jobId ? 'Republish job' : 'Bulk jobs') : screens[view];
  document.title = title + ' · Event Outboxer';
  const actions = el('div', {class:'buttons'});
  const header = el('div',{class:'heading'},
    el('div',{},el('h1',{},title), el('small',{id:'stamp'})), actions);
  pageHeader.replaceChildren(header);
  if (details || jobs) {
    const target = jobId ? 'relay/jobs' + (details ? '/' + jobId : '') : view;
    const label = jobId ? (details ? 'job' : 'bulk jobs') : screens[view].toLowerCase();
    pageHeader.prepend(button('Back to ' + label,'left',() => go(target),'back'));
  } else if (view === 'relay' && session.bulk) {
    actions.append(button('Bulk jobs','layers',() => go('relay/jobs')));
  }
  if (!details && ['dashboard','workers'].includes(view)) {
    const toggle = el('input',{type:'checkbox',role:'switch',checked:automatic, change:event => {
      automatic = event.target.checked;
      schedule();
    }});
    actions.append(el('label',{class:'auto'},toggle,'Auto-refresh · 10s'));
  }
  if (!details && ['events','disabled','archive'].includes(view)) {
    const state = lists[view] ??= {params:{},cursors:[]};
    pageHeader.append(filters(view, state.params, params => {
      lists[view] = {params,cursors:[]};
      navigate();
    }));
    if (view !== 'events') {
      const archive = view === 'archive';
      const batch = purge => batchAction(session, archive, purge, state.params, () => {
        state.cursors = [];
        load();
      });
      actions.append(button('Purge', 'trash', () => batch(true),'destructive'),
        button(archive ? 'Replay batch' : 'Re-enable batch', archive?'replay':'play', () => batch(false),'primary'));
    }
  }
  if (details || jobs || view !== 'relay') actions.append(tool('Refresh', 'refresh', () => {message(''); load();}));
  message(success || '');
  content.replaceChildren(el('div',{class:'loading'},'Loading…'));
  window.scrollTo(0,0);
  $('main').focus({preventScroll:true});
  load(snapshot);
}
window.addEventListener('hashchange', () => navigate());

function schedule() {
  clearTimeout(timer);
  if (document.hidden || !current || current.id) return;
  if (current.jobs?.polling()) {
    timer = setTimeout(() => $('#action').open ? schedule() : load(),2000);
  } else if (automatic && ['dashboard','workers'].includes(current.view)) {
    timer = setTimeout(() => load(), 10000);
  }
}
document.addEventListener('visibilitychange', schedule);

async function load(snapshot) {
  const pass = ++revision;
  clearTimeout(timer);
  const {view,id,archive} = current;
  const refresh = $('button[aria-label="Refresh"]');
  if (refresh) refresh.disabled = true;
  pageHeader.querySelectorAll('.primary,.destructive').forEach(button => {button.disabled = true;});
  content.setAttribute('aria-busy','true');
  try {
    const data = await read(view, id, archive, snapshot);
    if (pass !== revision) return;
    pageHeader.querySelectorAll('.primary,.destructive').forEach(button => {button.disabled = !!data.unavailable;});
    if (id) {
      const previous = pageHeader.querySelector('.primary');
      previous?.remove();
      if (view !== 'relay' && data.item.eventType !== bulkType
          && ['DISABLED','ARCHIVED'].includes(data.item.status)) {
        const replay = data.item.status === 'ARCHIVED';
        const start = () => singleAction(session, data.item, result => {
          history.replaceState(null,'','#' + view);
          navigate(null, result);
        });
        refresh.before(button(replay ? 'Replay' : 'Re-enable',replay?'replay':'play',start,'primary'));
      }
    }
    if (current.jobs) data.nodes = [current.jobs.render(data)];
    $('#stamp').textContent = data.stamp || 'Updated ' + date(new Date());
    // Keep live controls mounted during polling, including a rate the operator is editing.
    if (content.firstChild !== data.nodes[0]) content.replaceChildren(...data.nodes);
    if (notice.className === 'error') message('');
  } catch (error) {
    if (pass !== revision) return;
    if (error.status === 401) return endSession(error.message);
    content.replaceChildren();
    $('#stamp').textContent = 'Could not load data';
    message(error.message, true);
  } finally {
    if (pass === revision) {
      content.removeAttribute('aria-busy');
      if (refresh) refresh.disabled = false;
      schedule();
    }
  }
}

async function read(view, id, archive, snapshot) {
  if (id) {
    const {get} = session;
    const fromJob = current.jobId;
    const lookup = archived => get((archived ? '/archive/' : '/events/') + id);
    const item = await lookup(archive).catch(error => {
      // Delivery and archival are recorded independently. The ID can move between requests.
      if (fromJob && error.status === 404) return lookup(!archive);
      throw error;
    });
    return {nodes:eventDetails(item), item};
  }
  if (view === 'dashboard') {
    const [stats, pending] = await Promise.all([snapshot || session.get('/overview'), session.get('/pending-types')]);
    return {nodes:dashboard(stats, pending.types, openEvents), stamp:'Snapshot ' + date(stats.takenAt)};
  }
  if (view === 'workers') return {nodes:[workers(await session.get('/workers'))]};
  if (current.jobs) return current.jobs.read();
  if (view === 'relay') {
    // Keep filters and the confirmed batch in this session when opening a source or a queued copy.
    return {nodes:[lists.relay ??= relayView(session)], stamp:'Find messages by exact output binding.'};
  }
  const {params,cursors} = lists[view];
  const query = {type:params.type, cursor:cursors.at(-1), limit:50};
  const isArchive = view === 'archive';
  if (isArchive) {
    query.archivedAfter = localDate(params.after);
    query.archivedBefore = localDate(params.before);
  } else query.status = view === 'disabled' ? 'DISABLED' : params.status || 'PENDING';
  const page = await session.get(isArchive ? '/archive' : '/events',query);
  const back = cursors.length ? () => {cursors.pop(); load();} : null;
  const next = cursor => {cursors.push(cursor); load();};
  return {nodes:[eventList(view, page, back, next, showEvent)], unavailable:isArchive && !page.available};
}
