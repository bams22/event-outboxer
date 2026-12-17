import {closeAction} from './actions.js';
import {icon} from './icons.js';
import {button, date, el, empty, eventStatus, field, table, time, tool} from './views.js';

const zone = Intl.DateTimeFormat().resolvedOptions().timeZone;
const unverified = 'Unverified route. A custom sender decides whether this binding can be delivered.';
const day = 24 * 60 * 60 * 1000;

function localMinute(instant) {
  const date = new Date(instant);
  return new Date(instant - date.getTimezoneOffset() * 60000).toISOString().slice(0,16);
}

function offset(instant) {
  const minutes = -new Date(instant).getTimezoneOffset();
  const two = n => String(n).padStart(2,'0');
  return 'UTC' + (minutes < 0 ? '-' : '+') + two(Math.floor(Math.abs(minutes) / 60)) + ':' + two(Math.abs(minutes) % 60);
}

function boundary(label, name, initial) {
  const control = field(label,{name,required:true,type:'datetime-local',value:localMinute(initial)});
  const input = control.querySelector('input');
  const select = el('select',{name:name + 'Instant','aria-label':label + ' UTC offset'});
  const hint = el('span',{});
  function update() {
    // Date chooses the first occurrence of a repeated local time and shifts a missing time forward.
    const first = Date.parse(input.value);
    const instants = [];
    if (Number.isFinite(first) && localMinute(first) === input.value) {
      instants.push(first);
      const shift = new Date(first + day).getTimezoneOffset() - new Date(first).getTimezoneOffset();
      const second = first + shift * 60000;
      if (shift > 0 && localMinute(second) === input.value) instants.push(second);
    }
    const missing = input.value && !instants.length;
    input.setCustomValidity(missing ? 'This local time does not exist in ' + zone + '.' : '');
    const preferred = select.selectedOptions[0]?.textContent ?? offset(initial);
    select.replaceChildren(...instants.map(instant =>
      el('option',{value:new Date(instant).toISOString(),selected:offset(instant) === preferred},offset(instant))));
    select.hidden = instants.length < 2;
    hint.textContent = missing ? 'Invalid time' : instants.length === 1 ? offset(first) : '';
  }
  update();
  input.oninput = update;
  return {control,offset:el('span',{class:'relay-offset'},label + (name === 'from' ? ' inclusive ' : ' exclusive '),hint,select)};
}

function searchForm() {
  const until = Math.ceil(Date.now() / 60000) * 60000;
  const start = boundary('From','from',until - 3600000);
  const end = boundary('Until','until',until);
  const source = el('select', {name:'source','aria-label':'Source'},
    el('option',{value:'ARCHIVED'},'Archive'), el('option',{value:'PENDING'},'Pending'),
    el('option',{value:'PROCESSING'},'Processing'), el('option',{value:'DISABLED'},'Disabled'));
  const match = el('select',{name:'match','aria-label':'Match'},
    el('option',{value:'text'},'Text'), el('option',{value:'json'},'JSON scalar'));
  const clock = el('span',{});
  const describeTime = () => {
    clock.textContent = source.value === 'ARCHIVED' ? 'Archived at' : 'Created at';
  };
  describeTime();
  source.onchange = describeTime;
  return el('form',{class:'card relay-search',method:'post',autocomplete:'off',spellcheck:'false'},
    el('label',{},'Source',source),
    field('Binding',{name:'binding',required:true,placeholder:'orders-out-0'}),
    start.control,end.control,
    el('small',{class:'relay-clock'},el('span',{},icon('time'),clock,' · ' + zone),start.offset,end.offset),
    field('Field',{name:'path',placeholder:'Optional · order.packageUuid'}),
    field('Equals',{name:'value',placeholder:'Exact value'}),
    el('label',{},'Match',match),
    el('button',{type:'submit',class:'primary'},icon('search'),'Search'),
    el('small',{class:'relay-help'},'Use a path like packages[0].uuid or a JSON Pointer. Text is case-sensitive. ',
      'Choose JSON scalar for numbers, booleans or null.'));
}

function readFilter(form) {
  const {binding,source,fromInstant:from,untilInstant:until,path,value,match} = Object.fromEntries(new FormData(form));
  const filter = {binding,source,from,until};
  const invalid = (name,message) => {
    const input = form.elements[name];
    input.setCustomValidity(message);
    input.reportValidity();
    input.setCustomValidity('');
  };
  if (!binding.trim()) return invalid('binding','Enter the exact output binding.');
  if (filter.from >= filter.until) return invalid('until','Choose a time after the start of the window.');
  const jsonValue = match === 'json';
  if (!path && !value && !jsonValue) return filter;
  if (!path.trim()) return invalid('path','Enter the field to match.');
  if (jsonValue) {
    const scalar = /^(?:true|false|null|-?(?:0|[1-9]\d*)(?:\.\d+)?(?:[eE][+-]?\d+)?)$/;
    if (!scalar.test(value.trim())) return invalid('value','Enter a JSON number, true, false or null.');
  }
  // Keep the text intact, including empty strings, whitespace and large integer IDs.
  return {...filter,path,value,jsonValue};
}

function link(id, archive) {
  const source = archive ? 'archive' : 'event';
  return el('a',{class:'link code',href:'#relay/' + source + '/' + encodeURIComponent(id)},id);
}

function warning(text) {
  return el('p',{class:'footnote relay-warning'},icon('alert'),text);
}

function preview(filter, page, back, next, publish, bulk) {
  const {messages = [], route, inspected = 0, skipped = 0} = page;
  const archive = filter.source === 'ARCHIVED';
  const canPublish = archive && ['ALLOWED','UNVERIFIED'].includes(route);
  const checks = messages.map(row => el('input',{type:'checkbox','aria-label':'Select ' + row.id,
    disabled:row.coalesced || !row.archivedAt,change:update}));
  const all = el('input',{type:'checkbox',change:() => {
    checks.forEach((box,i) => {
      if (!all.checked || !messages[i].originalEventId) box.checked = all.checked && !box.disabled;
    });
    update();
  }});
  const selected = () => messages.filter((row,i) => !checks[i].disabled && checks[i].checked);
  const label = el('span', {});
  const republish = button(label,'send',() => {
    const selection = selected().map(({id,archivedAt}) => ({id,archivedAt}));
    confirmBatch(filter,selection,route,publish);
  },'primary');
  function update() {
    const count = selected().length;
    const eligible = checks.filter((box,i) => !box.disabled && !messages[i].originalEventId);
    all.disabled = !eligible.length && !count;
    all.checked = count > 0 && eligible.every(box => box.checked);
    all.indeterminate = count > 0 && !all.checked;
    label.textContent = 'Republish selected (' + count + ')';
    republish.disabled = !count || count > 100;
  }
  update();
  const rows = messages.map((row,i) => [
    el('div',{class:'relay-id'},canPublish ? checks[i] : null,
      el('div',{},link(row.id,archive),row.originalEventId ?
        el('small',{},'Reported origin ',el('span',{class:'code'},row.originalEventId)) : null)),
    el('div',{class:'relay-key'},el('span',{class:'code'},row.key ?? '—'),el('small',{},row.contentType)),
    ...(archive ? [time(row.archivedAt)] : []),time(row.createdAt),
    row.coalesced ? el('div',{},el('span',{class:'badge warning'},'Coalesced'),
      el('small',{},'Skipped before delivery')) : eventStatus(filter.source)
  ]);
  const previous = tool('Previous page','left',back);
  const forward = tool('Next page','right',next);
  previous.disabled = !back;
  forward.disabled = !next;
  const columns = ['Event ID','Message key',...(archive ? ['Archived at'] : []),'Created at','State'];
  return el('section',{class:'card relay-preview'},
    el('div',{class:'card-title'},el('h2',{},'Messages'),el('span',{class:'counter'},rows.length),
      el('small',{role:'status'},inspected + ' inspected · ' + skipped + ' skipped')),
    !page.archiveEnabled && archive ? warning('Archiving is off. Completed messages that were never archived cannot be recovered.') : null,
    archive && !canPublish ? warning('This binding is outside the acknowledged bindings. Republish is unavailable.') : null,
    archive && route === 'UNVERIFIED' ? warning(unverified) : null,
    canPublish && (rows.length || bulk) ? el('div',{class:'relay-actions'},
      rows.length ? el('label',{},all,'Select page') : null,
      messages.some(row => row.originalEventId) ? el('small',{},'Select messages with a reported origin individually.') : null,
      el('div',{class:'buttons'},rows.length ? republish : null,bulk ?
        button('Republish all matching','layers',() => confirmBatch(filter,null,route,publish)) : null)) : null,
    rows.length ? table(columns,rows) : empty('search','No matches on this page',
      next ? 'Continue to scan more messages in this window.' : 'Try a different binding, window or field.'),
    el('div',{class:'pagination'},next ? 'More messages to scan' : 'End of results',previous,forward));
}

function requestId() {
  if (crypto.randomUUID) return crypto.randomUUID();
  // getRandomValues is also available on HTTP origins without randomUUID.
  const bytes = crypto.getRandomValues(new Uint8Array(16));
  bytes[6] = (bytes[6] & 15) | 64;
  bytes[8] = (bytes[8] & 63) | 128;
  return Array.from(bytes,(b,i) => ([4,6,8,10].includes(i) ? '-' : '') + b.toString(16).padStart(2,'0')).join('');
}

export function relaySummary(filter, showBinding = true) {
  const {binding,from,until,path,value,jsonValue} = filter;
  return el('dl',{class:'selection relay-summary'},
      showBinding ? el('div',{},el('dt',{},'Binding'),el('dd',{class:'code'},binding)) : null,
      el('div',{},el('dt',{},'Archived at · ' + zone),
        el('dd',{},'From ' + date(from) + ' ' + offset(from) + ' inclusive',el('br',{}),
          'Until ' + date(until) + ' ' + offset(until) + ' exclusive')),
      el('div',{},el('dt',{},'Field filter'),
        el('dd',{class:'code'},path ? path + ' = ' + (jsonValue ? value : JSON.stringify(value)) : 'Any field')));
}

function confirmBatch(filter, selection, route, publish) {
  const dialog = document.querySelector('#action');
  const count = selection?.length;
  const confirm = button(selection ? 'Confirm republish' : 'Prepare list',selection ? 'send' : 'layers',() => {
    closeAction();
    publish({filter,selection:selection ?? undefined,requestId:requestId()});
  },'primary');
  dialog.replaceChildren(
    el('h2',{id:'action-title'},selection ? 'Republish ' + count + (count === 1 ? ' message?' : ' messages?') : 'Prepare a bulk job?'),
    el('p',{},selection ? 'Each copy gets a new event ID. The original stays in the archive.' :
      'Scan every page of the archive for matching originals. Coalesced messages and reported copies are excluded.'),
    relaySummary(filter),
    el('p',{},selection ? 'All current subscribers may process these messages again. Changes to the binding configuration can change the recipients.' :
      'You can leave this page. Review the final count and rate in Bulk jobs before starting delivery.'),
    ...(route === 'UNVERIFIED' ? [warning(unverified)] : []),
    el('div',{class:'buttons'},button('Cancel',null,closeAction),confirm));
  dialog.oncancel = closeAction;
  dialog.showModal();
}

function receipt(copies, next) {
  return el('section',{class:'card relay-receipt'},
    el('div',{class:'card-title'},icon('check'),el('h2',{},'Queued'),el('span',{class:'counter'},copies.length),
      el('small',{},'The relay will deliver these events asynchronously.')),
    table(['Source event','New event'],copies.map(copy => [link(copy.sourceId,true),link(copy.eventId,false)])),
    next ? el('div',{class:'pagination'},'More messages to scan',tool('Next page','right',next)) : null);
}

export function relayView(session) {
  const form = searchForm();
  const submit = form.querySelector('button');
  const results = el('div',{class:'relay-results'});
  let retryTimer;
  session.signal.addEventListener('abort', () => clearTimeout(retryTimer), {once:true});
  const clear = () => {
    clearTimeout(retryTimer);
    form.inert = false;
    submit.disabled = false;
    results.replaceChildren();
  };
  const error = message => el('div',{class:'failure',role:'alert'},message);

  async function publish(request, next, started = Date.now()) {
    clearTimeout(retryTimer);
    form.inert = true;
    const bulk = !request.selection;
    results.replaceChildren(el('div',{class:'loading',role:'status'},bulk ? 'Preparing a list…' : 'Queuing messages…'));
    try {
      if (bulk) {
        const job = await session.post('/relay/jobs',request);
        if (!job.id) throw new Error('Missing job ID.');
        const href = '#relay/jobs/' + encodeURIComponent(job.id);
        form.inert = false;
        results.replaceChildren(el('a',{class:'link',href},'Open bulk job'));
        if (results.isConnected && !session.signal.aborted) location.hash = href;
        return;
      }
      const {copies} = await session.post('/relay/republish',request);
      if (copies?.length !== request.selection.length) throw new Error('Incomplete receipt.');
      results.replaceChildren(receipt(copies,next));
      form.inert = false;
    } catch (e) {
      if (session.signal.aborted) return;
      if (e.status >= 400 && e.status < 500 && e.status !== 408) {
        results.replaceChildren(error(e.message + (bulk ? ' Review Bulk jobs before preparing another list.' :
          ' Search again to review the current messages.')));
        form.inert = false;
      } else {
        const deadline = started + 7 * day;
        const note = el('p',{},'Retry the same request before ' + date(deadline) + ' ' + offset(deadline) +
          '. The seven-day window starts with the first attempt.');
        const retry = button('Retry same request','refresh',() => {
          // A suspended tab may resume after the deadline, before its timer runs.
          if (Date.now() >= deadline) expire();
          else publish(request,next,started);
        },'primary');
        function expire() {
          retry.disabled = true;
          note.textContent = 'The retry window has expired. Verify the outcome before requesting new copies.';
        }
        const remaining = deadline - Date.now();
        if (remaining <= 0) expire();
        else retryTimer = setTimeout(expire,remaining);
        results.replaceChildren(el('section',{class:'card relay-retry',role:'alert'},
          el('h2',{},'Outcome unknown'),
          el('p',{},bulk ? 'The server may have prepared the list. Delivery requires confirmation.' :
            'The server may have queued the copies.'),note,
          el('small',{class:'code'},request.requestId),
          el('div',{class:'buttons'},button('Dismiss',null,clear),retry)));
      }
    }
    results.querySelector('button, a')?.focus();
  }

  async function search(filter, cursors = []) {
    const loading = el('div',{class:'loading',role:'status'},'Searching…');
    submit.disabled = true;
    results.replaceChildren(loading);
    try {
      const page = await session.post('/relay/search',{filter,limit:50,cursor:cursors.at(-1)});
      // Editing the filter drops the old preview, including an outstanding search.
      if (!loading.parentNode) return;
      const back = cursors.length ? () => search(filter,cursors.slice(0,-1)) : null;
      const next = page.nextCursor ? () => search(filter,[...cursors,page.nextCursor]) : null;
      results.replaceChildren(preview(filter,page,back,next,request => publish(request,next),session.bulk));
    } catch (e) {
      if (loading.parentNode) results.replaceChildren(error(e.message));
    } finally {
      if (!results.querySelector('.loading')) submit.disabled = false;
    }
  }

  form.oninput = clear;
  form.onsubmit = event => {
    event.preventDefault();
    const filter = readFilter(form);
    if (filter) search(filter);
  };
  return el('div',{class:'relay'},form,results);
}
