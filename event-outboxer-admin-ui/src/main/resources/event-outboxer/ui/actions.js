import {button, el, field, localDate} from './views.js';

const dialog = document.querySelector('#action');
export const bulkType = 'outboxer-stream-relay-bulk';

export function closeAction() {
  dialog.close();
  dialog.replaceChildren();
}

function operation(name, description, path, inputs, success, danger = false) {
  const title = el('h2', {id:'action-title'}, name);
  const error = el('p', {role:'alert', hidden:true});
  const cancel = button('Cancel', null, closeAction);
  const submit = el('button', {class:danger?'danger':'primary', type:'submit'}, 'Confirm ' + name.toLowerCase());
  const form = el('form', {method:'post'}, title, el('p', {}, description), inputs, error,
    el('div', {class:'buttons'}, cancel, submit));
  if (danger) {
    submit.disabled = true;
    form.elements.confirm.addEventListener('input', () => {
      submit.disabled = form.elements.confirm.value !== 'DELETE';
    });
  }
  dialog.replaceChildren(form);
  if (!dialog.open) dialog.showModal();
  dialog.oncancel = event => {
    event.preventDefault();
    if (!cancel.disabled) closeAction();
  };

  return (session, request) => {
    form.onsubmit = async event => {
      event.preventDefault();
      if (submit.disabled || cancel.disabled) return;
      const fields = Object.fromEntries(new FormData(form));
      if (danger && fields.confirm !== 'DELETE') return;
      error.hidden = true;
      try {
        const body = request(fields);
        for (const control of form.elements) control.disabled = true;
        submit.textContent = 'Submitting…';
        const result = await session.post(path, body);
        if (form.isConnected) success(result, body);
      } catch (e) {
        if (!form.isConnected) return;
        error.textContent = e.message;
        error.hidden = false;
        if (cancel.disabled) {
          // A lost response is ambiguous. Require a new, explicit operation after inspection.
          cancel.disabled = false;
          cancel.textContent = 'Close';
          submit.hidden = true;
        }
      }
    };
  };
}

export function singleAction(session, item, completed) {
  const replay = item.status === 'ARCHIVED';
  const name = replay ? 'Replay' : 'Re-enable';
  const prompt = replay
    ? 'Move this archived event back to the queue? Its handler can run again.'
    : 'Return this disabled event to the queue with a fresh attempt budget?';
  operation(name, prompt, '/events/' + item.id + (replay ? '/replay' : '/reenable'),
    [el('div',{class:'selection code'},item.eventType,el('small',{},item.id))],
    () => {
      closeAction();
      completed(replay ? 'Event returned from the archive.' : 'Event re-enabled.');
    })(session, () => ({}));
}

function outcome(message, next) {
  dialog.oncancel = closeAction;
  dialog.replaceChildren(el('h2',{id:'action-title'},'Batch complete'), el('p',{},message),
    el('div',{class:'buttons'},button('Done',null,closeAction),
      ...(next ? [button('Replay next batch','right',next,'primary')] : [])));
  dialog.querySelector('button').focus();
}

export function batchAction(session, archive, purge, filters, refresh, continuation) {
  const action = purge ? 'Purge' : archive ? 'Replay' : 'Re-enable';
  const path = purge ? '/purge/' + (archive ? 'archive' : 'disabled')
    : archive ? '/events/replay-all' : '/events/reenable-all';
  const message = purge ? (archive
    ? 'Permanently delete archived events before the specified time, across all event types. List filters do not apply.'
    : 'Permanently delete disabled events created before the specified time. This cannot be undone.') :
    archive ? 'Return one batch of archived events to the queue. Their handlers can run again.' :
      'Return one batch of disabled events to the queue with a fresh attempt budget.';
  const inputs = [];
  if (continuation) {
    inputs.push(el('div', {class:'selection'}, `Continue ${continuation.eventType}, up to ${continuation.limit} events in the same time window.`));
  } else {
    if (!purge || !archive) {
      const type = field('Event type', {
        name:'eventType', required:true, placeholder:'Exact event type', value:filters.type || '', maxlength:128
      });
      inputs.push(type);
      if (purge) {
        const all = el('input', {type:'checkbox', name:'allTypes', change:event => {
          type.querySelector('input').disabled = event.target.checked;
        }});
        inputs.push(el('label', {class:'scope'}, all, 'All event types'));
      }
    }
    if (archive && !purge) inputs.push(field('Archived after', {
      name:'after', type:'datetime-local', value:filters.after
    }));
    inputs.push(field(archive ? 'Archived before' : 'Created before', {
      name:'before', type:'datetime-local', required:purge, value:archive ? filters.before : undefined
    }));
    inputs.push(field('Batch limit',{name:'limit',type:'number',min:1,max:1000,required:true,value:100}));
    if (purge) inputs.push(field('Type DELETE to confirm', {
      name:'confirm', placeholder:'DELETE', autocomplete:'off', required:true
    }));
  }
  operation(action, message, path, inputs, (result, body) => {
    if (!purge && archive) {
      outcome(`${result.replayed ?? 0} replayed. ${result.idInUse ?? 0} skipped because the ID is in use.`,
        result.nextCursor && (() => batchAction(session, archive, false, filters, refresh,
          {...body, cursor:result.nextCursor})));
    } else {
      outcome(`${result.count ?? 0} event${result.count === 1 ? '' : 's'} ${purge?'deleted':'re-enabled'}.`);
    }
    refresh();
  }, purge)(session, fields => {
    if (continuation) return continuation;
    // Whitespace can be part of the persisted name. Never broaden a filter implicitly.
    const eventType = fields.allTypes ? undefined : fields.eventType;
    if (!purge && eventType === bulkType) throw new Error('Review these copies in Stream Relay under Bulk jobs.');
    if (!archive && purge && !fields.allTypes && !eventType) throw new Error('Select an event type.');
    const limit = Number(fields.limit);
    const before = localDate(fields.before);
    const after = localDate(fields.after);
    if (before && after && before <= after) throw new Error('The end time must be after the start time.');
    if (purge) return archive ? {archivedBefore:before, limit} : {eventType, olderThan:before, limit};
    return archive ? {eventType, archivedAfter:after, archivedBefore:before, limit} :
      {eventType, createdBefore:before, limit};
  });
}
