// Optional browser contract suite. No JavaScript tooling is required to build the JAR.
const {test, before, after} = require('node:test');
const assert = require('node:assert/strict');
const {join} = require('node:path');
const {existsSync} = require('node:fs');
const {chromium} = require('playwright');

const assets = join(__dirname, '../../main/resources/event-outboxer/ui');
const id = '0f39ffaf-6694-4c7a-90ba-97cf41378353';
const now = '2026-04-20T12:15:00Z';
const item = {
  id, eventType: 'ORDER_CONFIRMED', status: 'DISABLED', attempts: 5, priority: 2,
  createdAt: now, runAt: now, payloadClass: 'com.example.OrderConfirmed',
  payloadFormat: 'json', payload: '{"message":"<img src=x onerror=alert(1)>","id":9007199254740993}',
  lastFailReason: 'Timeout <script>alert(1)</script>', traceContext: {traceId:'order-42'}
};
const archived = {...item, status:'ARCHIVED', archivedAt:now, archivedBy:'worker-a',
  payload:null, payloadBase64:'SGVsbG8=', payloadFormat:'protobuf'};
const overview = {totalPending:42, totalProcessing:5, totalDisabled:1, takenAt:now,
  oldestPendingRunAt:'2026-04-20T12:10:00Z', oldestClaimedAt:'2026-04-20T12:14:30Z'};
const types = ['ORDER_CONFIRMED','EMAIL_NOTIFICATION','PAYMENT_RECEIVED','SHIPMENT_UPDATED'].map(
  (eventType, i) => ({eventType, pending:[24,10,6,2][i], oldestPendingRunAt:now,
    overdueMillis:[300000,2300,0,500][i], hasLocalPoller:[true,false,null,true][i]}));
let browser;
before(async () => {browser = await chromium.launch({executablePath:process.env.CHROMIUM_PATH});});
after(async () => {await browser?.close();});

async function setup(t, mode, headerName = 'Authorization', prefix = 'Bearer', snakeCase = false,
                     timezoneId = 'Asia/Novosibirsk') {
  const page = await browser.newPage({viewport:{width:1366,height:850},timezoneId});
  const errors = [], calls = [], relay = {}, event = {...item};
  t.after(async () => {await page.close(); assert.deepEqual(errors, []);});
  page.setDefaultTimeout(2500);
  page.on('pageerror', e => errors.push(e.message));
  const ui = '/shop/console/';
  const basic = mode === 'BASIC';
  const apiBase = basic ? ui+'api' : '/shop/manage';
  const expected = basic ? 'Basic '+Buffer.from('ops:тест:p').toString('base64') :
    [prefix, 'test-key'].filter(Boolean).join(' ');
  let status;
  await page.context().addCookies([{url:'https://demo.test/', name:'session', value:'host'}]);
  await page.route('**/*', async route => {
    const req = route.request(), url = new URL(req.url()), path = url.pathname;
    const respond = (json, code = 200) => {
      if (snakeCase) {
        json = JSON.parse(JSON.stringify(json).replace(/"([a-zA-Z0-9]+)":/g,
          key => key.replace(/[A-Z]/g, c => '_' + c.toLowerCase())));
      }
      return route.fulfill({status:code,json});
    };
    if (url.origin !== 'https://demo.test') {
      errors.push('Off-origin request');
      return route.abort();
    }
    const headers = await req.allHeaders();
    if (path.startsWith(apiBase+'/')) {
      const key = path.slice(apiBase.length);
      const body = req.postDataJSON();
      calls.push({key, body, query:url.searchParams, method:req.method()});
      if (headers.cookie || url.href.includes('test-key')) errors.push('Credentials leaked');
      if (headers[headerName.toLowerCase()] !== expected) return respond({},401);
      if (status === 'offline') return route.abort();
      if (status) return respond({},status);
      if (req.method() === 'POST') {
        if (basic && (headers['x-outbox-ui'] !== '1' || headers.origin !== url.origin)) return respond({},403);
        if (key === '/relay/search') return respond(relay.page);
        if (key === '/relay/republish') return respond(relay.receipt);
        if (key === '/relay/jobs') return respond(relay.job,202);
        if (key.startsWith(jobPath+'/')) return respond(relay.job,relay.conflict?409:200);
        if (key === '/events/replay-all') return respond({replayed:3,idInUse:1,nextCursor:body.cursor?null:'bulk'});
        return respond(key.endsWith('/replay')?{outcome:'REPLAYED'}:{count:1});
      }
      switch (key) {
        case '/overview': return respond({...overview,relayEnabled:relay.enabled,relayBulkEnabled:relay.bulk,
          relayDefaultRate:50,relayMaxRate:500});
        case '/relay/jobs': return respond(url.searchParams.has('cursor') ? {jobs:[]} : {jobs:[relay.job],nextCursor:'older'});
        case jobPath: return respond(relay.job);
        case jobPath+'/items': return respond(url.searchParams.has('cursor') ?
          {items:[]} : {items:relay.items,nextCursor:'later'});
        case '/pending-types': return respond({types});
        case '/workers': return respond({available:true,workers:[{id:'worker-a',host:'service-01',pid:23,startedAt:now,lastHeartbeat:now,gracefulStop:false}]});
        case '/events': return respond({events:[{...event,status:url.searchParams.get('status')}],nextCursor:null});
        case '/archive': return respond({available:true,events:[archived],nextCursor:url.searchParams.has('cursor')?null:'page2'});
        case '/archive/'+id: return respond({...archived,eventType:relay.type ?? archived.eventType});
        case '/archive/'+copyId: return respond({},404);
        case '/events/'+id: return respond({...event,eventType:relay.type ?? event.eventType});
        case '/events/'+copyId: return respond({...item,id:copyId,status:'PENDING'});
        default: errors.push(key); return respond({},404);
      }
    }
    if (headers[headerName.toLowerCase()]) errors.push('Credentials sent to public route');
    if (path === ui+'config') return respond({applicationName:'order-service',mode,apiBase,headerName,prefix:basic?'Basic':prefix});
    const file = join(assets,path.slice(ui.length)||'index.html');
    if (!path.startsWith(ui) || !existsSync(file)) return route.fulfill({status:404,body:'Missing asset'});
    return route.fulfill({path:file,headers:{'Content-Security-Policy':"default-src 'self'; base-uri 'none'"}});
  });
  const button = name => page.getByRole('button',{name,exact:true});
  const go = name => page.getByRole('navigation').getByText(name,{exact:true}).click();
  const heading = name => page.getByRole('heading',{name,exact:true}).first().waitFor();
  async function login() {
    if (basic) {
      await page.getByLabel('Username',{exact:true}).fill('ops');
      await page.getByLabel('Password',{exact:true}).fill('тест:p');
    } else await page.getByLabel('Access token',{exact:true}).fill('test-key');
    await button('Sign in').click();
    await heading('Dashboard');
    await page.getByText('PAYMENT_RECEIVED',{exact:true}).waitFor();
  }
  await page.goto('https://demo.test'+ui);
  return {page,button,go,heading,login,calls,relay,event,fail:code=>{status=code;}};
}

test('Basic, navigation, cursor isolation, confirmation and safe details', async t => {
  const {page,button,go,login,heading,calls} = await setup(t,'BASIC');
  await login();
  await button('Switch to dark theme').click();
  await button('Switch to light theme').click();
  await go('Workers');
  await page.getByText('service-01').waitFor();
  await go('Events');
  await page.getByLabel('Event type',{exact:true}).fill('ORDER_CONFIRMED');
  await Promise.all([page.waitForResponse(r=>r.url().includes('type=ORDER_CONFIRMED')),button('Apply filters').click()]);
  assert.equal(calls.at(-1).query.get('type'),'ORDER_CONFIRMED');
  await go('Disabled');
  await page.getByRole('main').getByText('ORDER_CONFIRMED',{exact:true}).click();
  await heading('Event details');
  assert.match(await page.locator('main').innerText(),/9007199254740993/);
  assert.equal(await page.locator('main img, main script').count(),0);
  await button('Re-enable').click();
  await button('Cancel').click();
  assert.equal(calls.filter(c=>c.method==='POST').length,0);
  await button('Re-enable').click();
  await button('Confirm re-enable').click();
  await page.locator('dialog[open]').waitFor({state:'hidden'});
  assert.equal(calls.find(c=>c.method==='POST').key,'/events/'+id+'/reenable');
  await go('Archive');
  await button('Next page').click();
  await page.getByRole('main').getByText('ORDER_CONFIRMED',{exact:true}).click();
  await page.getByText('SGVsbG8=',{exact:true}).waitFor();
  assert.equal(calls.at(-1).key,'/archive/'+id);
  assert.equal(calls.at(-2).query.get('cursor'),'page2');
  await button('Replay').click();
  await button('Confirm replay').click();
  await page.locator('dialog[open]').waitFor({state:'hidden'});
  assert.equal(calls.filter(c=>c.method==='POST').at(-1).key,'/events/'+id+'/replay');
  await go('Archive');
  await button('Replay batch').click();
  await page.locator('dialog').getByLabel('Event type',{exact:true}).fill('ORDER_CONFIRMED');
  await button('Confirm replay').click();
  await button('Replay next batch').waitFor();
  assert.equal(calls.filter(c=>c.key==='/events/replay-all').length,1);
  await button('Replay next batch').click();
  await button('Confirm replay').click();
  await button('Done').click();
  assert.equal(calls.filter(c=>c.key==='/events/replay-all').at(-1).body.cursor,'bulk');
  await button('Purge').click();
  assert.match(await page.locator('dialog').innerText(),/all event types/i);
  await page.locator('dialog input[type="datetime-local"]').fill('2026-03-01T10:00');
  assert.ok(await button('Confirm purge').isDisabled());
  await page.locator('dialog input[placeholder="DELETE"]').fill('DELETE');
  await button('Confirm purge').click();
  await button('Done').click();
  assert.equal(calls.filter(c=>c.method==='POST').at(-1).key,'/purge/archive');
  await button('Sign out').click();
  await button('Sign in').waitFor();
  assert.doesNotMatch(await page.locator('body').innerText(),/ORDER_CONFIRMED/);
});

for (const mode of ['BASIC', 'APPLICATION_TOKEN']) {
  test(mode + ' shows the disable time separately from the schedule and accepts older responses', async t => {
    const snake = mode === 'APPLICATION_TOKEN';
    const {page,button,go,login,event} = await setup(t,mode,'Authorization','Bearer',snake);
    event.disabledAt = '2026-04-21T09:34:12.123456Z';
    await login();
    await go('Disabled');
    const open = button('Open ' + id);
    await open.waitFor();
    const disabled = page.locator('td[data-column="Disabled at"]');
    assert.equal(await disabled.count(),1);
    assert.equal(await disabled.locator('time').getAttribute('title'),event.disabledAt);
    assert.match(await disabled.innerText(),/21 Apr 2026.*16:34:12/);
    assert.match(await page.locator('td[data-column="Last failure"]').innerText(),/Timeout/);
    for (const width of [1440,1428,1366,1236,1024,841,670,390,320]) {
      await page.setViewportSize({width,height:844});
      assert.ok(await page.locator('table').evaluate(table=>table.scrollWidth<=table.parentElement.clientWidth),String(width));
    }
    await open.click();
    const field = label => page.locator('dl div').filter({has:page.getByText(label,{exact:true})}).locator('dd');
    assert.equal(await field('Disabled at').locator('time').getAttribute('title'),event.disabledAt);
    assert.equal(await field('Scheduled').locator('time').getAttribute('title'),now);
    assert.ok(await page.evaluate(()=>document.documentElement.scrollWidth <= innerWidth));

    for (const unknown of [undefined, null, '']) {
      event.disabledAt = unknown;
      await button('Back to disabled').click();
      assert.equal(await disabled.innerText(),'—');
      await open.click();
      assert.equal(await field('Disabled at').innerText(),'—');
      assert.ok(await button('Re-enable').isEnabled());
    }
  });
}

test('Disabled purge across all types requires an explicit selection', async t => {
  const {page,button,go,login,calls} = await setup(t,'BASIC');
  await login();
  await go('Disabled');
  await button('Purge').click();
  const dialog = page.locator('dialog');
  await dialog.getByLabel('Created before').fill('2026-03-01T10:00');
  await dialog.getByLabel('Type DELETE to confirm').fill('DELETE');
  await button('Confirm purge').click();
  assert.equal(await dialog.getByLabel('Event type',{exact:true}).isVisible(),true);
  assert.equal(calls.filter(c=>c.method==='POST').length,0);
  await dialog.getByRole('checkbox',{name:'All event types'}).check();
  assert.ok(await dialog.getByLabel('Event type',{exact:true}).isDisabled());
  await button('Confirm purge').click();
  await button('Done').click();
  const purge = calls.find(c=>c.key==='/purge/disabled');
  assert.equal(purge.body.eventType,undefined);
  assert.equal(purge.body.limit,100);
});

test('Empty lists and zero values omitted by the application still show a usable console', async t => {
  const {page,button,go,login,heading} = await setup(t,'BASIC');
  await login();
  await page.route('**/api/**', route => {
    const path = new URL(route.request().url()).pathname;
    const json = path.endsWith('/workers') ? {available:true}
      : path.endsWith('/overview') ? {takenAt:now} : {};
    return route.fulfill({json});
  });
  await button('Refresh').click();
  await heading('Queue is clear');
  assert.equal(await page.locator('.stat strong').first().innerText(),'0');
  await go('Workers');
  await heading('No registered workers');
  await go('Disabled');
  await heading('No events found');
  await button('Purge').click();
  assert.match(await page.locator('dialog').innerText(),/all event types/i);
  await button('Cancel').click();
  await go('Archive');
  await heading('Archive listing unavailable');
  assert.ok(await button('Purge').isDisabled());
  assert.ok(await button('Replay batch').isDisabled());
});

for (const [header,prefix] of [['Authorization','Bearer'], ['X-Auth-Token','']]) {
  test('Application token in '+header+' is not persisted, 403 denies and 401 signs out', async t => {
    const {page,button,login,fail,go} = await setup(t,'APPLICATION_TOKEN',header,prefix);
    await login();
    assert.doesNotMatch(await page.evaluate(()=>JSON.stringify([localStorage,sessionStorage])), /test-key/);
    fail(403);
    await go('Disabled');
    await page.getByText(/Access denied/).first().waitFor();
    fail(401);
    await go('Workers');
    await button('Sign in').waitFor();
    assert.equal(await page.getByLabel('Access token',{exact:true}).inputValue(),'');
    fail(0);
    await login();
    await page.reload();
    await button('Sign in').waitFor();
  });
}

test('Mobile dashboard keeps type names readable and closes the navigation after switching screens', async t => {
  const {page,button,go,login,heading} = await setup(t,'BASIC');
  await page.setViewportSize({width:390,height:844});
  await login();
  const type = page.getByText('EMAIL_NOTIFICATION',{exact:true});
  assert.ok((await type.boundingBox()).height < 36);
  assert.ok(await page.locator('table').evaluate(table => table.clientWidth <= window.innerWidth));
  await button('Toggle navigation').click();
  await go('Workers');
  await heading('Workers');
  assert.equal(await page.getByRole('navigation').isVisible(), false);
});

for (const snakeCase of [false, true]) {
  test('Exact event type for list and purge, snake_case=' + snakeCase, async t => {
    const {page,button,go,login,calls} = await setup(t,'APPLICATION_TOKEN','X-Session','',snakeCase);
    await login();
    await go('Disabled');
    const exact = ' ORDER_CONFIRMED ';
    await page.getByLabel('Event type',{exact:true}).fill(exact);
    await Promise.all([page.waitForResponse(r=>r.url().includes('type=')),button('Apply filters').click()]);
    assert.equal(calls.at(-1).query.get('type'), exact);
    await button('Purge').click();
    await page.locator('dialog input[type="datetime-local"]').fill('2026-03-01T10:00');
    await page.locator('dialog input[placeholder="DELETE"]').fill('DELETE');
    await button('Confirm purge').click();
    await button('Done').click();
    const purge = calls.find(c=>c.key==='/purge/disabled');
    assert.equal(purge.body[snakeCase?'event_type':'eventType'], exact);
    assert.ok(purge.body[snakeCase?'older_than':'olderThan']);
  });
}

const copyId = 'c0d95c26-ab93-4444-9a78-0a443616ba97';
const priorCopyId = 'bd509988-5d6b-4802-928b-4b38376ef9bb';
const coalescedId = '1c000180-4444-4622-9001-ae8a2143d120';
const archivedAt = '2026-04-20T12:23:45.123456Z';
const relayRow = {id,createdAt:now,archivedAt,key:'package-184',contentType:'application/json',coalesced:false};
const relayPage = {messages:[relayRow],inspected:3,skipped:1,route:'ALLOWED',archiveEnabled:true};
const relayFilter = {binding:'orders-out-0',source:'ARCHIVED',from:'2026-04-20T12:00:00.000Z',
  until:'2026-04-20T13:00:00.000Z'};
const jobId = 'c5b067ec-b188-44bd-bdc6-2111c385112f';
const jobPath = '/relay/jobs/'+jobId;
const prepared = {id:jobId,status:'READY',filter:{...relayFilter,path:'orderPackageUuid',value:'9007199254740993',jsonValue:true},
  rate:50, version:2, inspected:1001050, excluded:1050, selected:1000000, createdAt:now, updatedAt:now};
const running = {...prepared,status:'RUNNING',version:3,queued:400010,acknowledged:399996,failed:3,unknown:1,
  skipped:2,startedAt:now};

async function openRelay(t, mode = 'BASIC', mobile = false, bulk = false) {
  const ui = mode === 'BASIC' ? await setup(t,mode) : await setup(t,mode,'X-Session','',true);
  const {page,button,go,login,heading,relay} = ui;
  relay.enabled = true;
  relay.bulk = bulk;
  relay.job = prepared;
  relay.items = [{sourceId:id,archivedAt,status:'SELECTED'}];
  relay.page = relayPage;
  relay.receipt = {copies:[{sourceId:id,eventId:copyId}]};
  if (mobile) await page.setViewportSize({width:390,height:844});
  await login();
  if (mobile) await button('Toggle navigation').click();
  await go('Stream Relay');
  await heading('Stream Relay');
  const field = name => page.getByLabel(name,{exact:true});
  await field('Binding').fill('orders-out-0');
  await field('From').fill('2026-04-20T19:00');
  await field('Until').fill('2026-04-20T20:00');
  return {...ui,field};
}

test('Relay navigation and deep links require the signed-in capability', async t => {
  const {page,login,heading,calls,button,go,relay} = await setup(t,'BASIC');
  relay.enabled = true;
  await login();
  await go('Stream Relay');
  await heading('Stream Relay');
  await button('Sign out').click();
  relay.enabled = false;
  await login();
  assert.equal(await page.getByRole('link',{name:'Stream Relay'}).count(),0);
  await go('Workers');
  await heading('Workers');
  await page.evaluate(() => { location.hash = 'relay'; });
  await page.locator('a[href="#dashboard"][aria-current]').waitFor();
  await heading('Dashboard');
  assert.equal(calls.some(c=>c.key.startsWith('/relay/')),false);
});

for (const mode of ['BASIC','APPLICATION_TOKEN']) {
  test(mode + ' relay confirms only selected sources and retries the same request after a lost response', async t => {
    const {page,button,field,calls,fail,heading,relay} = await openRelay(t,mode);
    if (mode === 'BASIC') await page.evaluate(() => { crypto.randomUUID = undefined; });
    const snake = mode === 'APPLICATION_TOKEN';
    const filter = {...relayFilter,path:'packages[0].uuid',value:'  Package <id>  ',
      [snake?'json_value':'jsonValue']:false};
    relay.page = {...relayPage,inspected:4,route:'UNVERIFIED',archiveEnabled:false,messages:[
      relayRow,{...relayRow,id:priorCopyId,originalEventId:id},{...relayRow,id:coalescedId,coalesced:true}
    ]};
    await field('Field').fill(filter.path);
    await field('Equals').fill(filter.value);
    await button('Search').click();
    await field('Select page').check();
    assert.deepEqual(calls.at(-1).body,{filter,limit:50});
    assert.equal(calls.at(-1).query.size,0);
    assert.ok(await field('Select '+id).isChecked());
    assert.ok(!await field('Select '+priorCopyId).isChecked());
    assert.ok(await field('Select '+coalescedId).isDisabled());
    const preview = await page.locator('main').innerText();
    assert.match(preview,/reported origin/i);
    assert.match(preview,/skipped before delivery/i);
    assert.match(preview,/archiving is off/i);
    assert.match(preview,/unverified/i);
    await field('Select '+priorCopyId).check();
    await button('Republish selected (2)').click();
    const dialog = page.getByRole('dialog');
    const text = await dialog.innerText();
    for (const value of ['2','orders-out-0','Asia/Novosibirsk','19:00','20:00',filter.path,filter.value]) {
      assert.ok(text.includes(value),value);
    }
    assert.match(text,/current subscribers/i);
    assert.match(text,/unverified/i);
    await button('Cancel').click();
    const writes = () => calls.filter(c=>c.key==='/relay/republish');
    assert.equal(writes().length,0);
    await field('Select '+priorCopyId).uncheck();
    await button('Republish selected (1)').click();
    fail('offline');
    await button('Confirm republish').click();
    await button('Retry same request').waitFor();
    assert.equal(writes().length,1);
    const requestId = snake ? 'request_id' : 'requestId';
    const first = writes()[0].body;
    assert.match(first[requestId],/^[0-9a-f]{8}-[0-9a-f]{4}-4[0-9a-f]{3}-[89ab][0-9a-f]{3}-[0-9a-f]{12}$/i);
    assert.deepEqual(first,{filter,[requestId]:first[requestId],selection:[{id,[snake?'archived_at':'archivedAt']:archivedAt}]});
    fail(0);
    await button('Retry same request').click();
    await heading('Queued');
    assert.deepEqual(writes().map(call=>call.body),[first,first]);
    assert.equal(calls.filter(c=>c.key==='/relay/search').length,1);
    await page.getByRole('link',{name:copyId,exact:true}).click();
    await heading('Event details');
    await button('Back to stream relay').click();
    await heading('Queued');
    assert.equal(calls.at(-1).key,'/events/'+copyId);
    await page.getByRole('link',{name:id,exact:true}).first().click();
    await page.getByText('SGVsbG8=',{exact:true}).waitFor();
    assert.equal(calls.at(-1).key,'/archive/'+id);
    await button('Back to stream relay').click();
    await button('Search').click();
    await field('Select page').check();
    await button('Republish selected (1)').click();
    fail(409);
    await button('Confirm republish').click();
    await page.getByText(/changed/i).first().waitFor();
    assert.notEqual(writes().at(-1).body[requestId],first[requestId]);
    assert.equal(await button('Retry same request').count(),0);
    assert.equal(await field('Select page').count(),0);
  });
}

test('Relay scans sparse pages, preserves JSON scalar text and resets selection and cursor on edit', async t => {
  const {page,button,field,calls,relay} = await openRelay(t,'APPLICATION_TOKEN');
  await field('Equals').fill('9007199254740993');
  await button('Search').click();
  assert.equal(calls.filter(c=>c.key==='/relay/search').length,0);
  await field('Field').fill('/order.id');
  await field('Match').selectOption({label:'JSON scalar'});
  relay.page = {nextCursor:'opaque',inspected:500,skipped:31,route:'ALLOWED',archiveEnabled:true};
  await button('Search').click();
  await button('Next page').waitFor();
  assert.match(await page.locator('main').innerText(),/500 inspected.*31 skipped/i);
  const filter = {...relayFilter,path:'/order.id',value:'9007199254740993',json_value:true};
  assert.deepEqual(calls.at(-1).body,{filter,limit:50});
  relay.page = relayPage;
  await button('Next page').click();
  await field('Select page').check();
  assert.deepEqual(calls.at(-1).body,{filter,limit:50,cursor:'opaque'});
  await field('Match').selectOption({label:'Text'});
  await field('Equals').fill('');
  assert.equal(await field('Select page').count(),0);
  await button('Search').click();
  await field('Select page').waitFor();
  assert.deepEqual(calls.at(-1).body,{filter:{...filter,value:'',json_value:false},limit:50});
  assert.ok(!await field('Select page').isChecked());
  assert.doesNotMatch(page.url(),/order.id|9007199254740993/);
  assert.doesNotMatch(await page.evaluate(()=>JSON.stringify([localStorage,sessionStorage])),/9007199254740993/);
});

test('Mobile relay keeps disallowed routes and live messages read-only, with source-specific details', async t => {
  const {page,button,field,calls,relay,heading} = await openRelay(t,'BASIC',true);
  relay.page = {...relayPage,route:'DISALLOWED'};
  await button('Search').click();
  await page.getByText(/acknowledged/i).waitFor();
  assert.equal(await page.getByRole('checkbox').count(),0);
  assert.deepEqual(calls.at(-1).body,{filter:relayFilter,limit:50});
  relay.page = {...relayPage,messages:[{...relayRow,archivedAt:null,key:'<img src=x onerror=alert(1)>'}]};
  await field('Source').selectOption('PENDING');
  await button('Search').click();
  await page.getByText(/<img/).waitFor();
  assert.match(await page.locator('main').innerText(),/created at/i);
  assert.equal(await page.locator('main img, main script').count(),0);
  assert.equal(await page.getByRole('checkbox').count(),0);
  assert.equal(await page.getByRole('button',{name:/Republish/}).count(),0);
  assert.equal(await page.evaluate(()=>document.documentElement.scrollWidth <= innerWidth),true);
  assert.equal(await page.locator('table').evaluate(table=>table.scrollWidth <= table.parentElement.clientWidth),true);
  assert.equal(calls.at(-1).body.filter.source,'PENDING');
  await page.getByRole('link',{name:id,exact:true}).click();
  await heading('Event details');
  await page.getByText('ORDER_CONFIRMED',{exact:true}).waitFor();
  assert.equal(calls.at(-1).key,'/events/'+id);
});

test('Relay confirmation for an allowed binding shows only applicable warnings on mobile and desktop', async t => {
  const {page,button,field,calls} = await openRelay(t);
  await button('Search').click();
  await field('Select page').check();
  for (const width of [1366,390]) {
    await page.setViewportSize({width,height:844});
    await button('Republish selected (1)').click();
    const dialog = page.getByRole('dialog');
    const text = await dialog.innerText();
    assert.match(text,/current subscribers/i);
    assert.doesNotMatch(text,/unverified|\bnull\b|\bundefined\b/i);
    assert.ok(await dialog.evaluate(el=>el.scrollWidth <= el.clientWidth));
    await page.keyboard.press('Escape');
    await dialog.waitFor({state:'hidden'});
  }
  assert.equal(calls.some(c=>c.key==='/relay/republish'),false);
});

test('Relay event IDs remain legible on a narrow tablet with its sidebar open', async t => {
  const {page,button,relay} = await openRelay(t);
  await page.setViewportSize({width:841,height:844});
  relay.page = {...relayPage,messages:[relayRow,{...relayRow,id:coalescedId,coalesced:true}]};
  await button('Search').click();
  const event = page.getByRole('link',{name:id,exact:true});
  assert.ok((await event.boundingBox()).height <= 40);
  assert.ok(await page.locator('table').evaluate(table=>table.scrollWidth <= table.parentElement.clientWidth));
});

async function loseReceipt(t, sleep) {
  const ui = await openRelay(t);
  const {page,button,field,fail} = ui;
  await button('Search').click();
  await field('Select page').check();
  await button('Republish selected (1)').click();
  if (sleep) await page.clock.setFixedTime(new Date(now));
  else await page.clock.install({time:new Date(now)});
  fail('offline');
  await button('Confirm republish').click();
  await button('Retry same request').waitFor();
  return ui;
}

test('A second lost response does not extend the seven-day retry window in an open tab', async t => {
  const {page,button,calls} = await loseReceipt(t,false);
  const day = 86400000;
  await page.clock.fastForward(6 * day);
  await button('Retry same request').click();
  await button('Retry same request').waitFor();
  assert.match(await page.getByRole('alert').innerText(),/27 Apr 2026, 19:15/);
  const attempts = calls.filter(c=>c.key==='/relay/republish');
  assert.equal(attempts.length,2);
  assert.deepEqual(attempts[1].body,attempts[0].body);
  await page.clock.fastForward(day);
  assert.ok(await button('Retry same request').isDisabled());
  assert.match(await page.getByRole('alert').innerText(),/expired/i);
});

test('A late retry click cannot submit an expired request even if the tab timer has not run', async t => {
  const {page,button,calls} = await loseReceipt(t,true);
  await page.clock.setFixedTime(new Date('2026-04-27T12:15:00Z'));
  await button('Retry same request').click();
  await page.getByText(/expired/i).waitFor();
  assert.equal(calls.filter(c=>c.key==='/relay/republish').length,1);
  await button('Dismiss').click();
  assert.ok(await button('Search').isEnabled());
});

async function relayInNewYork(t, instant) {
  const ui = await setup(t,'BASIC','Authorization','Bearer',false,'America/New_York');
  const {page,relay,login,go,heading} = ui;
  await page.clock.setFixedTime(new Date(instant));
  relay.enabled = true;
  relay.page = relayPage;
  await login();
  await go('Stream Relay');
  await heading('Stream Relay');
  const field = name => page.getByLabel(name,{exact:true});
  await field('Binding').fill('orders-out-0');
  return {...ui,field};
}

test('Relay rejects nonexistent local times at either edge of a daylight saving gap', async t => {
  const {button,field,calls} = await relayInNewYork(t,'2026-03-08T07:30:00Z');
  for (const name of ['From','Until']) {
    await field('From').fill('2026-03-08T01:45');
    await field('Until').fill('2026-03-08T04:00');
    await field(name).fill('2026-03-08T02:30');
    await button('Search').click();
    assert.match(await field(name).evaluate(input=>input.validationMessage),/does not exist/i);
  }
  assert.equal(calls.some(c=>c.key==='/relay/search'),false);
  await field('Until').fill('2026-03-08T03:30');
  await button('Search').click();
  await field('Select page').waitFor();
  assert.deepEqual(calls.at(-1).body.filter,{...relayFilter,
    from:'2026-03-08T06:45:00.000Z',until:'2026-03-08T07:30:00.000Z'});
});

test('Relay retains a full default hour across repeated wall times and exposes both actual offsets', async t => {
  const {page,button,field,calls} = await relayInNewYork(t,'2026-11-01T06:30:00Z');
  assert.equal(await field('From').inputValue(),'2026-11-01T01:30');
  assert.equal(await field('Until').inputValue(),'2026-11-01T01:30');
  await button('Search').click();
  await field('Select page').check();
  assert.deepEqual(calls.at(-1).body.filter,{...relayFilter,
    from:'2026-11-01T05:30:00.000Z',until:'2026-11-01T06:30:00.000Z'});
  await button('Republish selected (1)').click();
  assert.match(await page.getByRole('dialog').innerText(),/From .*UTC-04:00.*\nUntil .*UTC-05:00/);
  await button('Cancel').click();
  await field('From').fill('2026-11-01T01:15');
  await field('From UTC offset').selectOption({label:'UTC-05:00'});
  await button('Search').click();
  await field('Select page').waitFor();
  assert.equal(calls.at(-1).body.filter.from,'2026-11-01T06:15:00.000Z');
});

async function bulkSearch(t,mode='BASIC',mobile=false) {
  const ui = await openRelay(t,mode,mobile,true);
  await ui.field('Field').fill('orderPackageUuid');
  await ui.field('Equals').fill('9007199254740993');
  await ui.field('Match').selectOption({label:'JSON scalar'});
  await ui.button('Search').click();
  await ui.button('Republish all matching').waitFor();
  return ui;
}

async function openJob(ui) {
  await ui.button('Bulk jobs').click();
  await ui.heading('Bulk jobs');
  await ui.page.getByRole('link',{name:'orders-out-0',exact:true}).click();
  await ui.heading('Republish job');
  await ui.page.getByText(jobId,{exact:true}).waitFor();
}

test('Bulk actions require an authenticated capability, an archive preview and a permitted route', async t => {
  const {page,button,field,calls,login,go,relay} = await openRelay(t);
  await button('Search').click();
  await field('Select page').waitFor();
  assert.equal(await button('Bulk jobs').count(),0);
  assert.equal(await button('Republish all matching').count(),0);
  await page.evaluate(id=>{location.hash='relay/jobs/'+id;},jobId);
  await button('Sign out').click();
  assert.equal(calls.some(c=>c.key.startsWith('/relay/jobs')),false);
  relay.bulk=true;
  await login();
  await go('Stream Relay');
  await button('Bulk jobs').waitFor();
  await field('Binding').fill('orders-out-0');
  relay.page={...relayPage,route:'DISALLOWED'};
  await button('Search').click();
  await page.getByText(/outside the acknowledged/).waitFor();
  assert.equal(await button('Republish all matching').count(),0);
  relay.page=relayPage;
  await field('Source').selectOption('PENDING');
  await button('Search').click();
  await page.getByRole('link',{name:id,exact:true}).waitFor();
  assert.equal(await button('Republish all matching').count(),0);
  await field('Source').selectOption('ARCHIVED');
  relay.page={...relayPage,messages:[],nextCursor:'more',inspected:500};
  await button('Search').click();
  await button('Republish all matching').waitFor();
  await field('Binding').fill('another-binding');
  assert.equal(await button('Republish all matching').count(),0);
});

for (const mode of ['BASIC','APPLICATION_TOKEN']) {
  test(mode+' bulk preparation freezes the filter, not the page, and waits for explicit start', async t => {
    const {page,button,field,calls,fail,heading,relay} = await bulkSearch(t,mode);
    const dialog = page.getByRole('dialog');
    const writes = () => calls.filter(c=>c.method==='POST' && c.key.startsWith('/relay/jobs'));
    await field('Select page').check();
    await button('Republish all matching').click();
    assert.match(await dialog.innerText(),/orderPackageUuid = 9007199254740993/);
    await button('Cancel').click();
    assert.equal(writes().length,0);
    await button('Republish all matching').click();
    fail('offline');
    await button('Prepare list').click();
    await button('Retry same request').waitFor();
    fail(0);
    relay.job={...prepared,status:'PREPARING',version:0,inspected:500,excluded:1,selected:499};
    await page.clock.install();
    await button('Retry same request').click();
    await heading('Republish job');
    await page.getByText('Preparing',{exact:true}).waitFor();
    assert.equal(writes().length,2);
    const first = writes()[0].body;
    const search = calls.find(c=>c.key==='/relay/search');
    const key = mode==='BASIC'?'requestId':'request_id';
    assert.deepEqual(first,{filter:search.body.filter,[key]:first[key]});
    assert.match(first[key],/^[0-9a-f-]{36}$/);
    assert.deepEqual(writes()[1].body,first);
    assert.equal(await button('Start job').count(),0);
    relay.job=prepared;
    await page.clock.fastForward(2100);
    await button('Start job').waitFor();
    const text=await page.getByRole('main').innerText();
    assert.match(text,/1,000,000/);
    assert.match(text,/5h 33m 20s/);
    assert.match(text,/orderPackageUuid = 9007199254740993/);
    const rate=field('Messages per second');
    assert.equal(await rate.inputValue(),'50');
    for (const invalid of ['0','501','3.5','']) {
      await rate.fill(invalid);
      assert.equal(await rate.evaluate(input=>input.checkValidity()),false);
    }
    await rate.fill('100');
    await page.getByText(/2h 46m 40s/).first().waitFor();
    await button('Start job').click();
    const summary=await dialog.innerText();
    for (const detail of ['orders-out-0','orderPackageUuid','9007199254740993','1,000,000','100 msg/s','19:00','20:00','current subscribers']) {
      assert.ok(summary.includes(detail),detail);
    }
    await button('Cancel').click();
    assert.equal(writes().length,2);
    relay.job={...running,rate:100};
    await button('Start job').click();
    await button('Confirm start').click();
    await button('Pause').waitFor();
    assert.equal(writes().at(-1).key,jobPath+'/start');
    assert.deepEqual(writes().at(-1).body,{version:2,rate:100});
    assert.equal(calls.some(c=>c.key==='/relay/republish'),false);
    assert.doesNotMatch(page.url(),/orders-out|9007199254740993|test-key/);
    assert.doesNotMatch(await page.evaluate(()=>JSON.stringify([localStorage,sessionStorage])),/orders-out|9007199254740993|test-key/);
  });
}

test('Bulk progress preserves edits across polling, version-checks changes and confirms draining on cancel', async t => {
  const ui = await openRelay(t,'BASIC',false,true);
  const {page,button,field,calls,relay} = ui;
  relay.job=running;
  const dialog=page.getByRole('dialog');
  const writes=()=>calls.filter(c=>c.method==='POST');
  await page.clock.install();
  await openJob(ui);
  const text=await page.getByRole('main').innerText();
  assert.match(text,/399,996/);
  assert.match(text,/599,988/);
  assert.match(text,/40%/);
  const rate=field('Messages per second');
  await rate.fill('25');
  relay.job={...running,acknowledged:400006,queued:400020};
  await page.clock.fastForward(2100);
  await page.getByText('400,006',{exact:true}).waitFor();
  assert.equal(await rate.inputValue(),'25');
  assert.ok(await rate.evaluate(node=>document.activeElement===node));
  await button('Apply rate').click();
  assert.match(await dialog.innerText(),/25 msg\/s/);
  relay.job={...running,rate:25,version:4};
  await button('Confirm rate').click();
  await dialog.waitFor({state:'hidden'});
  assert.deepEqual(writes().at(-1).body,{version:3,rate:25});
  await button('Pause').click();
  assert.match(await dialog.innerText(),/in progress|already started/i);
  relay.job={...relay.job,status:'PAUSED',version:5};
  await button('Confirm pause').click();
  await button('Resume').waitFor();
  await button('Resume').click();
  relay.job={...relay.job,status:'RUNNING',version:6};
  await button('Confirm resume').click();
  await button('Pause').waitFor();
  await button('Cancel job').click();
  assert.match(await dialog.innerText(),/10 copies/);
  assert.match(await dialog.innerText(),/still be sent|continue/i);
  await button('Cancel').click();
  assert.equal(writes().length,3);
  await button('Cancel job').click();
  relay.job={...relay.job,status:'CANCELLING',version:7};
  await button('Confirm cancellation').click();
  await page.getByText('Cancelling',{exact:true}).waitFor();
  assert.equal(await button('Pause').count(),0);
  assert.equal(await button('Apply rate').count(),0);
  assert.deepEqual(writes().map(c=>c.key),['rate','pause','resume','cancel'].map(x=>jobPath+'/'+x));
  assert.deepEqual(writes().slice(1).map(c=>c.body),[{version:4},{version:5},{version:6}]);
  relay.job={...relay.job,status:'CANCELLED',version:8,acknowledged:400006};
  await page.clock.fastForward(2100);
  await page.getByText('Cancelled',{exact:true}).waitFor();
  await page.getByText(id,{exact:true}).waitFor();
  const last=calls.length;
  await page.clock.fastForward(6000);
  assert.equal(calls.length,last);
});

test('Bulk outcomes distinguish a sender receipt from outbox finalization', async t => {
  const ui = await openRelay(t,'BASIC',false,true);
  const {relay,page,button} = ui;
  relay.job = {...running,selected:2,queued:2,acknowledged:2,failed:0,unknown:0,skipped:0};
  await openJob(ui);
  const panel = await page.getByRole('main').innerText();
  assert.match(panel,/Awaiting result/);
  assert.doesNotMatch(panel,/In outbox/);
  assert.match(panel,/finaliz/i);
  await button('Cancel job').click();
  const confirmation = await page.getByRole('dialog').innerText();
  assert.match(confirmation,/0 copies were awaiting a result/);
  assert.match(confirmation,/confirmed copies/i);
});

test('Job history and item filters page independently and keep the return link to the job', async t => {
  const {page,button,heading,calls,relay,field}=await openRelay(t,'APPLICATION_TOKEN',false,true);
  relay.job=running;
  relay.items=[{sourceId:id,archivedAt,eventId:copyId,status:'FAILED'}];
  await button('Bulk jobs').click();
  await heading('Bulk jobs');
  await button('Next page').click();
  await button('Previous page').waitFor();
  await page.waitForFunction(()=>!document.querySelector('[aria-label="Previous page"]').disabled);
  assert.equal(calls.at(-1).query.get('cursor'),'older');
  await button('Previous page').click();
  await page.getByRole('link',{name:'orders-out-0',exact:true}).click();
  await heading('Republish job');
  await page.getByRole('link',{name:copyId,exact:true}).waitFor();
  await button('Next page').click();
  await page.waitForFunction(()=>!document.querySelector('[aria-label="Previous page"]').disabled);
  const lastItems=()=>calls.filter(c=>c.key===jobPath+'/items').at(-1);
  assert.equal(lastItems().query.get('cursor'),'later');
  await field('Item status').selectOption('FAILED');
  await page.getByRole('link',{name:copyId,exact:true}).click();
  await heading('Event details');
  assert.equal(calls.at(-1).key,'/events/'+copyId);
  assert.equal(lastItems().query.get('status'),'FAILED');
  assert.equal(lastItems().query.has('cursor'),false);
  await button('Back to job').click();
  await page.getByRole('link',{name:id,exact:true}).click();
  await heading('Event details');
  assert.equal(calls.at(-1).key,'/archive/'+id);
  await button('Back to job').click();
  await page.getByText('Running',{exact:true}).waitFor();
  assert.equal(await field('Item status').inputValue(),'FAILED');
  await button('Back to bulk jobs').click();
  await heading('Bulk jobs');
  await button('Back to stream relay').click();
  await heading('Stream Relay');
});

test('Conflicting actions refresh current state without replay and polling stops when the operator leaves', async t => {
  const ui=await openRelay(t,'BASIC',false,true);
  const {page,button,relay,calls,go,heading}=ui;
  relay.job=running;
  await page.clock.install();
  await openJob(ui);
  await button('Pause').click();
  relay.conflict=true;
  relay.job={...running,version:4,rate:30,status:'PAUSED'};
  await button('Confirm pause').click();
  await button('Resume').waitFor();
  await page.getByRole('alert').getByText(/changed|conflict/i).first().waitFor();
  assert.equal(calls.filter(c=>c.method==='POST').length,1);
  await go('Dashboard');
  await heading('Dashboard');
  const reads=()=>calls.filter(c=>c.key===jobPath).length;
  const before=reads();
  await page.clock.fastForward(8000);
  assert.equal(reads(),before);
  await button('Sign out').click();
  assert.doesNotMatch(await page.locator('body').innerText(),/orders-out-0|9007199254740993/);
});

test('Bulk job views fit small screens and never render operator-supplied filter markup',async t=>{
  const ui=await openRelay(t,'BASIC',true,true);
  const {page,relay,button}=ui;
  relay.job={...running,filter:{...relayFilter,path:'customer.note',value:'<img src=x onerror=alert(1)>'}};
  relay.items=[{sourceId:id,archivedAt,eventId:copyId,status:'ACKNOWLEDGED'}];
  await openJob(ui);
  await page.getByRole('link',{name:copyId,exact:true}).waitFor();
  await page.getByText(/<img/).first().waitFor();
  for (const width of [320,390,670,841,1024,1366]) {
    await page.setViewportSize({width,height:844});
    assert.ok(await page.evaluate(()=>document.documentElement.scrollWidth <= innerWidth),String(width));
    assert.ok(await page.locator('table').evaluate(table=>table.scrollWidth <= table.parentElement.clientWidth),String(width));
    assert.equal(await page.locator('main img, main script').count(),0);
  }
  await button('Sign out').click();
});



test('Bulk copies cannot be replayed or re-enabled outside their job', async t => {
  const {page,button,go,login,heading,calls,relay} = await setup(t,'BASIC');
  relay.type = 'outboxer-stream-relay-bulk';
  await login();
  for (const [view,action] of [['Archive','Replay'],['Disabled','Re-enable']]) {
    await go(view);
    await page.getByRole('main').getByText('ORDER_CONFIRMED',{exact:true}).click();
    await heading('Event details');
    await page.getByText(relay.type,{exact:true}).first().waitFor();
    assert.equal(await button(action).count(),0);
    await go(view);
    await button(action+' batch').click();
    const dialog = page.getByRole('dialog');
    await dialog.getByLabel('Event type',{exact:true}).fill(relay.type);
    await button('Confirm '+action.toLowerCase()).click();
    assert.match(await dialog.innerText(),/Bulk jobs/);
    await button('Cancel').click();
  }
  assert.ok(calls.every(call=>call.method==='GET'));
});

test('Bulk history and copy links stay readable on a tablet',async t=>{
  const {page,button,relay}=await openRelay(t,'BASIC',false,true);
  relay.job=running;
  relay.items=[{sourceId:id,archivedAt,eventId:copyId,status:'ACKNOWLEDGED'}];
  await page.setViewportSize({width:841,height:844});
  await button('Bulk jobs').click();
  const binding=page.getByRole('link',{name:'orders-out-0',exact:true});
  await binding.waitFor();
  assert.ok(await page.locator('table').evaluate(table=>table.scrollWidth<=table.parentElement.clientWidth));
  await binding.click();
  const copy=page.getByRole('link',{name:copyId,exact:true});
  await copy.waitFor();
  assert.ok((await copy.boundingBox()).height<=38);
});



test('Bulk refresh preserves keyboard focus and locates a copy acknowledged before archival', async t => {
  const ui=await openRelay(t,'BASIC',false,true);
  const {page,relay,heading,calls}=ui;
  relay.job=running;
  relay.items=[{sourceId:id,archivedAt,eventId:copyId,status:'ACKNOWLEDGED'}];
  await page.clock.install();
  await openJob(ui);
  const copy=page.getByRole('link',{name:copyId,exact:true});
  await copy.focus();
  relay.job={...running,acknowledged:400002};
  await page.clock.fastForward(2100);
  await page.getByText('400,002',{exact:true}).waitFor();
  assert.ok(await copy.evaluate(node=>document.activeElement===node));
  await page.keyboard.press('Enter');
  await heading('Event details');
  await page.getByText('ORDER_CONFIRMED',{exact:true}).waitFor();
  assert.deepEqual(calls.slice(-2).map(c=>c.key),['/archive/'+copyId,'/events/'+copyId]);
});
