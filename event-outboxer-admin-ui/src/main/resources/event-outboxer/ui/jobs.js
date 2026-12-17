import {closeAction} from './actions.js';
import {relaySummary} from './relay.js';
import {button, el, empty, eventStatus, field, number, table, time, tool} from './views.js';

const endpoint = '/relay/jobs';
const terminal = job => ['COMPLETED','CANCELLED','FAILED'].includes(job.status);
const itemStates = ['SELECTED','QUEUED','ACKNOWLEDGED','FAILED','UNKNOWN','SKIPPED'];

function totals(job) {
  const {queued = 0, acknowledged = 0, failed = 0, unknown = 0, skipped = 0, selected = 0} = job;
  const settled = acknowledged + failed + unknown;
  return {outstanding:queued - settled,remaining:selected - queued - skipped,done:settled + skipped};
}

function duration(seconds) {
  const value = Math.ceil(seconds);
  const hours = Math.floor(value / 3600);
  const minutes = Math.floor(value / 60) % 60;
  return [hours && hours + 'h',minutes && minutes + 'm',(value % 60 || !value) && value % 60 + 's']
    .filter(Boolean).join(' ');
}

function progress(job) {
  const {done} = totals(job);
  const total = job.selected || 0;
  const percent = total && done === total ? 100 : Math.min(99,Math.round(done * 100 / (total || 1)));
  const bar = el('progress',{'aria-label':'Job progress'});
  if (job.status === 'PREPARING') return el('div',{class:'job-progress'},bar,'Scanning');
  bar.max = total || 1;
  bar.value = done;
  return el('div',{class:'job-progress'},bar,percent + '%');
}

function counts(entries) {
  return el('dl',{class:'job-counts'},entries.map(([label,count])=>
    el('div',{},el('dt',{},label),el('dd',{},number(count)))));
}

function summary(job) {
  const {outstanding,remaining} = totals(job);
  const preparing = job.status === 'PREPARING';
  const review = preparing || job.status === 'READY';
  const metrics = review ? [
    ['Inspected',job.inspected],['Excluded',job.excluded],[preparing?'Matched so far':'Selected',job.selected]
  ] : [
    ['Selected',job.selected],['Acknowledged',job.acknowledged],['Awaiting result',outstanding],
    [terminal(job) || job.status === 'CANCELLING'?'Unsent':'To queue',remaining],
    ['Failed',job.failed],['Unknown',job.unknown],['Skipped',job.skipped]
  ];
  const finishing = !outstanding && (job.status === 'CANCELLING' || (job.status === 'RUNNING' && !remaining));
  const note = finishing ? 'Waiting for outbox finalization. Confirmed copies may still be in the queue.' : {
    PREPARING:'Scanning the archive in the background. You can return to Bulk jobs later to review the list.',
    READY:job.selected ? 'Review the selection and rate. Delivery starts only after confirmation.' : 'No eligible originals matched the filter.',
    PAUSED:'New sends are paused. Calls already in progress may still finish.',
    CANCELLING:'No more copies will be created. Queued copies continue at the configured rate.',
    CANCELLED:'Cancelled. No more copies will be created.'
  }[job.status];
  return el('div',{class:'job-summary'},
    el('div',{class:'card-title'},el('h2',{class:'code'},job.filter.binding),eventStatus(job.status),
      !review ? el('small',{},number(job.rate) + ' msg/s') : null,
      el('small',{class:'job-created'},'Created ',time(job.createdAt))),
    el('div',{class:'job-id code'},job.id),
    relaySummary(job.filter,false),
    job.error ? el('p',{class:'failure',role:'alert'},job.error) : null,
    note ? el('p',{class:'job-note'},note) : null,
    preparing || !review ? progress(job) : null,counts(metrics));
}

// Estimate the working pace from completed items observed in this tab. A pause,
// rate change or a long gap invalidates the sample.
function pace() {
  let observations = [];
  return job => {
    const now = performance.now();
    const previous = observations.at(-1);
    if (job.status !== 'RUNNING' || !previous || previous.rate !== job.rate || now - previous.time > 10000) observations = [];
    if (job.status !== 'RUNNING') return;
    observations.push({time:now,done:totals(job).done,rate:job.rate});
    observations = observations.slice(-6);
    const start = observations[0];
    const elapsed = (now - start.time) / 1000;
    if (elapsed >= 1) return (totals(job).done - start.done) / elapsed;
  };
}

function confirm(job, action, rate, submit) {
  const dialog = document.querySelector('#action');
  const {outstanding} = totals(job);
  const draining = ['RUNNING','PAUSED'].includes(job.status);
  const [title,label,description] = {
    start:['Start this job?','Confirm start','Each original stays in the archive. All current subscribers may process its copy again. The current binding determines the recipients.'],
    pause:['Pause delivery?','Confirm pause','Sending will pause across all workers. Calls already in progress may finish.'],
    resume:['Resume delivery?','Confirm resume','Workers will continue sending queued and remaining copies.'],
    rate:['Change the rate?','Confirm rate','This limit applies across all workers for the binding, including retries.'],
    cancel:['Cancel this job?','Confirm cancellation',draining ?
      'At the last update, ' + number(outstanding) + (outstanding === 1 ? ' copy was' : ' copies were') +
      ' awaiting a result. Queued deliveries continue at the configured rate, even if paused. Confirmed copies may still be finishing in the outbox.' :
      'Discard this selection. No messages will be sent.']
  }[action];
  const back = button('Cancel',null,closeAction);
  const apply = button(label,null,async () => {
    back.disabled = apply.disabled = true;
    await submit();
    if (apply.isConnected) closeAction();
  },action === 'cancel' ? 'danger' : 'primary');
  dialog.replaceChildren(el('h2',{id:'action-title'},title),el('p',{},description),relaySummary(job.filter),
    el('p',{},el('strong',{},number(job.selected) + ' selected · ' + number(rate ?? job.rate) + ' msg/s')),
    el('div',{class:'buttons'},back,apply));
  dialog.oncancel = event => {
    event.preventDefault();
    if (!back.disabled) closeAction();
  };
  dialog.showModal();
}

function controls(session, change) {
  const node = el('div',{class:'job-controls'});
  const estimate = el('small',{});
  const max = session.bulk.maxRate;
  const rate = field('Messages per second',{type:'number',min:1,max,step:1,required:true,autocomplete:'off'});
  const input = rate.querySelector('input');
  const plan = el('div',{class:'job-estimate'},estimate,el('small',{},'Limit ' + number(max) + ' msg/s'));
  let job, speed;
  function updateEstimate() {
    const {remaining,outstanding} = totals(job);
    const count = remaining + outstanding;
    const value = input.valueAsNumber;
    if (!input.validity.valid) estimate.textContent = 'Enter a whole number from 1 to ' + max + '.';
    else if (job.status === 'RUNNING' && value === job.rate && speed != null) {
      estimate.textContent = speed ? duration(count / speed) + ' left at ' + number(Math.round(speed * 10) / 10) + ' msg/s' :
        'Waiting for progress';
    } else estimate.textContent = 'At least ' + duration(count / value) + ' at this rate';
  }
  input.oninput = updateEstimate;
  function ask(action, value) {
    const snapshot = job;
    confirm(snapshot,action,value,() => change(snapshot,action,value));
  }
  function display(job) {
    const actions = el('div',{class:'buttons'});
    if (job.status === 'RUNNING') actions.append(button('Pause','pause',() => ask('pause')));
    if (job.status === 'PAUSED') actions.append(button('Resume','play',() => ask('resume'),'primary'));
    actions.append(button('Cancel job','cross',() => ask('cancel'),'destructive'));
    const start = job.status === 'READY';
    if (job.status === 'PREPARING' || (start && !job.selected)) return [actions];
    const form = el('form',{method:'post',autocomplete:'off'},
      rate,el('button',{type:'submit',class:start?'primary':''},start?'Start job':'Apply rate'),plan);
    form.onsubmit = event => {
      event.preventDefault();
      ask(start?'start':'rate',input.valueAsNumber);
    };
    return [form,actions];
  }
  function update(next, measured) {
    const editable = !terminal(next) && next.status !== 'CANCELLING';
    const changed = job?.status !== next.status || job?.rate !== next.rate;
    job = next;
    speed = measured;
    node.hidden = !editable;
    if (!editable) return;
    if (changed) {
      input.value = job.rate || session.bulk.defaultRate;
      node.replaceChildren(...display(job));
    }
    updateEstimate();
  }
  return {node,update};
}

function pager(page, next, refresh) {
  const back = tool('Previous page','left',() => change(false));
  const forward = tool('Next page','right',() => change(true));
  function change(advance) {
    back.disabled = forward.disabled = true;
    if (advance) page.cursors.push(next);
    else page.cursors.pop();
    refresh();
  }
  back.disabled = !page.cursors.length;
  forward.disabled = !next;
  return el('div',{class:'pagination'},'Page ' + (page.cursors.length + 1),back,forward);
}

function listTable(jobs) {
  return jobs.length ? table(['Binding','Status','Progress','Selected','Rate','Created'],jobs.map(job=>[
    el('a',{class:'link code',href:'#relay/jobs/'+encodeURIComponent(job.id)},job.filter.binding),
    eventStatus(job.status),progress(job),number(job.selected),number(job.rate)+' msg/s',time(job.createdAt)
  ])) : empty('layers','No jobs on this page','Search the archive in Stream Relay to prepare a bulk job.');
}

function itemsTable(jobId,items) {
  const link = (id,archived) => el('a',{class:'link code',
    href:'#relay/jobs/' + jobId + (archived?'/archive/':'/event/') + encodeURIComponent(id)},id);
  return items.length ? table(['Original event','Archived at','New event','Status'],items.map(row=>[
    link(row.sourceId,true),time(row.archivedAt),
    row.eventId ? link(row.eventId,row.status === 'ACKNOWLEDGED') : '—',eventStatus(row.status)
  ])) : empty('layers','No events on this page','Try a different status or return to an earlier page.');
}

export function jobsView(session,id,state,refresh) {
  const root = el('div',{class:'jobs'});
  const path = id ? endpoint + '/' + id : endpoint;
  const title = el('div',{class:'card-title'},el('h2',{},id?'Events':'Republish jobs'));
  const rows = el('div',{});
  const page = id ? (state.items?.id === id ? state.items : state.items = {id,cursors:[]}) :
    (state.list ??= {cursors:[]});
  let polling = true;
  const options = () => ({limit:id ? 50 : 20,cursor:page.cursors.at(-1),status:page.status});
  function renderRows(table, next) {
    const focused = rows.querySelector('a:focus');
    rows.replaceChildren(table,pager(page,next,refresh));
    if (focused) {
      const key = focused.hash.split('/').at(-1);
      rows.querySelectorAll('a').forEach(link => {
        if (link.hash.endsWith('/' + key)) link.focus({preventScroll:true});
      });
    }
  }
  if (!id) {
    root.append(el('section',{class:'card'},title,rows));
    return {
      read:() => session.get(path,options()),
      render({jobs = [],nextCursor}) {
        polling = jobs.some(job => !terminal(job));
        renderRows(listTable(jobs),nextCursor);
        return root;
      },
      polling:() => polling
    };
  }
  const status = el('select',{'aria-label':'Item status',change:event=>{
    page.status = event.target.value;
    page.cursors = [];
    refresh();
  }},el('option',{value:''},'All statuses'),itemStates.map(value=>
    el('option',{value,selected:value===page.status},value[0] + value.slice(1).toLowerCase())));
  title.append(status);
  const error = el('div',{class:'failure',role:'alert',hidden:true});
  const metrics = el('div',{});
  const observed = pace();
  const commands = controls(session,async (job,action,rate) => {
    error.hidden = true;
    try {
      await session.post(path + '/' + action,{version:job.version ?? 0,rate});
    } catch (e) {
      if (!root.isConnected) return;
      error.replaceChildren(el('span',{},e.message));
      error.hidden = false;
    }
    if (root.isConnected) await refresh();
  });
  const items = el('section',{class:'card job-items'},title,rows);
  root.append(error,el('section',{class:'card'},metrics,commands.node,
    el('p',{class:'footnote'},'Acknowledged means the sender confirmed delivery. Subscribers may still be processing messages.')),items);
  return {
    async read() {
      const job = await session.get(path);
      const data = job.status === 'PREPARING' ? null : await session.get(path + '/items',options());
      return {job,page:data};
    },
    render({job,page:data}) {
      polling = !terminal(job);
      metrics.replaceChildren(summary(job));
      commands.update(job,observed(job));
      items.hidden = !data;
      if (data) renderRows(itemsTable(id,data.items ?? []),data.nextCursor);
      return root;
    },
    polling:() => polling
  };
}
