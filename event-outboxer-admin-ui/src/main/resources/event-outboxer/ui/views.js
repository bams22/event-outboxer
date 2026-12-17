import {icon} from './icons.js';

// All server values are inserted as text nodes, including errors and JSON payloads.
export function el(tag, attrs, ...children) {
  const node = document.createElement(tag);
  for (const [key, val] of Object.entries(attrs || {})) {
    if (typeof val === 'function') node.addEventListener(key, val);
    else if (val != null && val !== false) node.setAttribute(key, val === true ? '' : val);
  }
  node.append(...children.flat().filter(c => c != null));
  return node;
}

export function button(text, symbol, click, cls = '') {
  return el('button', {type:'button', class:cls, click}, symbol && icon(symbol), text);
}

export function tool(text, symbol, click) {
  return el('button', {type:'button', title:text, 'aria-label':text, class:'icon', click}, icon(symbol));
}

export function field(text, attrs) {
  return el('label', {}, text, el('input', attrs));
}

export function localDate(value) {
  return value ? new Date(value).toISOString() : undefined;
}

const dates = new Intl.DateTimeFormat('en-GB', {
  day:'2-digit', month:'short', year:'numeric', hour:'2-digit', minute:'2-digit', second:'2-digit'
});
const counts = new Intl.NumberFormat('en-US');
export const number = n => counts.format(n ?? 0);
export const date = value => value == null || value === '' ? '—' : dates.format(new Date(value));
export const time = value => el('time', {title:value}, date(value));
const titleCase = text => text[0] + text.slice(1).toLowerCase();

function duration(ms) {
  if (ms == null) return '—';
  if (ms < 1000) return Math.max(0,ms) + ' ms';
  const s = Math.floor(ms / 1000);
  if (s < 60) return s + 's';
  const m = Math.floor(s / 60);
  if (m < 60) return `${m}m ${s % 60}s`;
  const h = Math.floor(m / 60);
  if (h < 24) return `${h}h ${m % 60}m`;
  return `${Math.floor(h / 24)}d ${h % 24}h`;
}

function status(label, tone) {
  return el('span', {class:'badge ' + tone}, label);
}

export function eventStatus(value) {
  return status(titleCase(value), value.toLowerCase());
}

export function table(columns, rows) {
  return el('div', {class:'scroll'}, el('table', {},
    el('thead', {}, el('tr', {}, columns.map(c => el('th', {scope:'col'}, c)))),
    el('tbody', {}, rows.map(row => el('tr', {}, row.map((cell, index) =>
      el('td', {'data-column':columns[index]}, cell)))))));
}

export function empty(symbol, title, message) {
  return el('div', {class:'empty'}, icon(symbol), el('h3', {}, title), el('p', {}, message));
}

function stat(key, label, symbol, count, text, click) {
  return el('button', {class:'stat ' + key, type:'button', click},
    el('span', {class:'stat-label'}, el('span', {class:'tile'}, icon(symbol)), label, icon('next')),
    el('strong', {}, number(count)), el('small', {}, text));
}

export function dashboard(snapshot, types = [], openEvents) {
  const {totalPending, totalProcessing, totalDisabled, oldestPendingRunAt, oldestClaimedAt, takenAt} = snapshot;
  const age = instant => Date.parse(takenAt) - Date.parse(instant);
  const stats = el('div', {class:'stats'},
    stat('pending', 'Pending', 'time', totalPending,
      !oldestPendingRunAt ? 'No scheduled events' : age(oldestPendingRunAt) < 0 ?
        'Next in ' + duration(-age(oldestPendingRunAt)) : 'Oldest due ' + duration(age(oldestPendingRunAt)) + ' ago',
      () => openEvents('PENDING')),
    stat('processing', 'Processing', 'activity', totalProcessing,
      oldestClaimedAt ? 'Oldest claim ' + duration(age(oldestClaimedAt)) + ' ago' : 'No active claims',
      () => openEvents('PROCESSING')),
    stat('disabled', 'Disabled', 'pause', totalDisabled,
      totalDisabled ? 'Needs attention' : 'No disabled events', () => openEvents('DISABLED')));
  const rows = [...types].sort((a,b) => b.pending - a.pending).map(t => [
    button(t.eventType, null, () => openEvents('PENDING', t.eventType), 'link code'),
    el('span', {class:'quantity'}, number(t.pending),
      el('progress', {value:t.pending, max:Math.max(totalPending ?? 0, t.pending), 'aria-label':'Share of pending events'})),
    time(t.oldestPendingRunAt),
    el('span', {class:t.overdueMillis > 0 ? 'late' : ''}, duration(t.overdueMillis)),
    t.hasLocalPoller == null ? status('Unknown','muted') : t.hasLocalPoller ?
      status('Active','active') : status('Missing','warning')
  ]);
  return [stats, el('section', {class:'card'},
    el('div', {class:'card-title'}, el('h2', {}, 'Pending by type'), el('span',{class:'counter'},number(rows.length))),
    rows.length ? table(['Event type','Pending','Earliest run','Overdue','Local poller'], rows)
      : empty('check', 'Queue is clear', 'No events are waiting to be processed.'),
    types.some(t => t.hasLocalPoller === false) ?
      el('p', {class:'footnote'}, icon('alert'), 'A missing local poller may be active on another instance.') : null)];
}

export function workers({workers = [], available}) {
  if (!available) return empty('server', 'Workers unavailable', 'No worker registry is configured.');
  if (!workers.length) return empty('server', 'No registered workers', 'Workers appear when an engine registers.');
  return el('section',{class:'card'}, table(['Worker ID','Host','PID','Started','Last heartbeat','State'],
    workers.map(w => [el('span',{class:'code'},w.id), w.host, w.pid ?? '—', time(w.startedAt),
      time(w.lastHeartbeat), w.gracefulStop == null ? status('Unknown','muted') :
        w.gracefulStop ? status('Stopping','warning') : status('Registered','active')])));
}

export function filters(view, current, apply) {
  const form = el('form',{class:'filters'});
  if (view === 'events') {
    const select = el('select', {name:'status'}, ['PENDING','PROCESSING','DISABLED'].map(s =>
      el('option', {value:s, selected:current.status === s}, titleCase(s))));
    form.append(el('label', {}, 'Status', select));
  }
  form.append(field('Event type',{name:'type', value:current.type || '', placeholder:'All types', maxlength:128}));
  if (view === 'archive') {
    form.append(field('Archived after',{type:'datetime-local', name:'after', value:current.after}),
      field('Archived before',{type:'datetime-local', name:'before', value:current.before}));
  }
  form.append(el('button',{type:'submit'},icon('filter'),'Apply filters'),
    button('Reset', null, () => apply({}), 'subtle'));
  form.addEventListener('submit', event => {
    event.preventDefault();
    const values = Object.fromEntries(new FormData(form));
    if (values.after && values.before && values.after >= values.before) {
      const end = form.elements.before;
      end.setCustomValidity('Choose a time after the start of the window.');
      end.reportValidity();
      end.setCustomValidity('');
      return;
    }
    apply(values);
  });
  return form;
}

export function eventList(view, page, back, next, details) {
  const archive = view === 'archive';
  const disabled = view === 'disabled';
  if (archive && !page.available) {
    return empty('archive', 'Archive listing unavailable', 'This storage adapter does not provide an archive list.');
  }
  const columns = ['Event type', 'Status', 'Attempts', 'Created',
    ...(disabled ? ['Disabled at', 'Last failure'] : [archive ? 'Archived' : 'Scheduled']), ''];
  const rows = (page.events ?? []).map(item => {
    const show = () => details(item.id, archive);
    return [
      el('div', {class:'event-ref'}, button(item.eventType, null, show, 'link code'),
        el('small', {class:'code'}, item.id)),
      eventStatus(item.status), number(item.attempts), time(item.createdAt),
      ...(disabled ? [time(item.disabledAt), el('span',{class:'reason'},item.lastFailReason || '—')]
        : [time(archive ? item.archivedAt : item.runAt)]),
      tool('Open ' + item.id, 'next', show)
    ];
  });
  const previous = tool('Previous page', 'left', back);
  const forward = tool('Next page', 'right', () => next(page.nextCursor));
  previous.disabled = !back;
  forward.disabled = !page.nextCursor;
  return el('section',{class:disabled ? 'card disabled-events' : 'card'},
    rows.length ? table(columns, rows) :
      empty(archive ? 'archive' : 'layers','No events found', back ? 'End of results.' : 'Try a different filter or refresh the list.'),
    el('div',{class:'pagination'}, `${rows.length} event${rows.length === 1 ? '' : 's'} on this page`, previous, forward));
}

function copyButton(value) {
  return tool('Copy', 'copy', async event => {
    const btn = event.currentTarget;
    try {
      await navigator.clipboard.writeText(value);
      btn.replaceChildren(icon('check'));
    } catch {
      btn.textContent = 'Copy failed';
    }
    setTimeout(() => btn.replaceChildren(icon('copy')), 1800);
  });
}

// Format the original JSON tokens without rounding large integer IDs or altering string escapes.
function pretty(text) {
  if (text.length > 200000) return text;
  try { JSON.parse(text); } catch { return text; }
  let depth = 0, out = '', previous = '';
  const line = () => '\n' + '  '.repeat(Math.min(depth, 32));
  for (const match of text.matchAll(/"(?:\\.|[^"\\])*"|[{}[\],:]|[^\s{}[\],:"]+/g)) {
    const token = match[0];
    const closing = token === ']' || token === '}';
    const opened = previous === '[' || previous === '{';
    if (closing) depth--;
    if ((closing && !opened) || (opened && !closing) || previous === ',') out += line();
    out += token === ':' ? ': ' : token;
    if (token === '[' || token === '{') depth++;
    previous = token;
  }
  return out;
}

function inspect(title, text, binary = false) {
  return el('section', {class:'card inspect'},
    el('div',{class:'card-title'}, el('h2',{},title), copyButton(text)),
    el('pre',{},binary ? text : pretty(text)));
}

export function eventDetails(item) {
  const archived = item.status === 'ARCHIVED';
  const lifecycle = item.status === 'DISABLED' ? [['Disabled at',time(item.disabledAt)]] : [
    [archived?'Archived by':'Claimed by',archived?item.archivedBy:item.claimedBy],
    [archived?'Archived':'Claimed',time(archived?item.archivedAt:item.claimedAt)]
  ];
  const fields = [
    ['Attempts',item.attempts],['Priority',item.priority],['Created',time(item.createdAt)],
    ['Scheduled',time(item.runAt)],...lifecycle,
    ['Deduplication key',item.dedupKey],['Payload format',item.payloadFormat],['Payload class',item.payloadClass]
  ];
  return [
    el('section',{class:'card details'},
      el('div',{class:'card-title'},el('h2',{class:'code'},item.eventType),eventStatus(item.status)),
      el('div',{class:'uuid code'},item.id,copyButton(item.id)),
      el('dl', {}, fields.map(([label, value]) => el('div',{},el('dt',{},label),el('dd',{},value ?? '—')))),
      item.lastFailReason ? el('div',{class:'failure'},el('strong',{},'Last failure'),el('p',{},item.lastFailReason)) : null),
    inspect(item.payloadBase64 == null ? 'Payload' : 'Payload · Base64',
      item.payloadBase64 ?? item.payload ?? '', item.payloadBase64 != null),
    inspect('Trace context',JSON.stringify(item.traceContext || {}))
  ];
}
