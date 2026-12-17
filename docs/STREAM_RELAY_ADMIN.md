# Find and republish Stream relay messages

Use **Stream Relay** in the [admin UI](modules/event-outboxer-admin-ui.md)
to find messages for one Spring Cloud Stream output in this service's
PostgreSQL outbox. For example, you can find the events for one package
after a subscriber failed to process its order.

Choose the operation by what the subscriber should see.

| Action | What happens to the original | ID on delivery |
|---|---|---|
| **Re-enable** a disabled event | Returns to Pending with fresh attempts | Same ID |
| **Replay** in Archive | Moves back to Pending with its coalescing key | Same ID, so a subscriber may recognize a duplicate |
| **Republish** in Stream Relay | Stays archived. Each selected row gets a separate copy without a coalescing key | New ID for each copy, stable across delivery retries |
| **Republish all matching** in Stream Relay | Keeps each eligible original in the archive and queues copies in small batches at the chosen rate | New ID per copy, stable across delivery retries |

**Check the current destination and subscribers before republishing.**
The archive records a logical binding such as `orders-out-0`. Workers
resolve that name using their current configuration. A remapped binding
can reach different recipients. All current subscribers may repeat side
effects. Subscribers that deduplicate on a business key may still ignore
the copy. You cannot target a single subscriber or override the binding.

## Enable the feature

Use 0.11 or later with the Spring Boot starter, PostgreSQL adapter,
[Stream relay](modules/event-outboxer-relay-spring-cloud-stream.md) and
your binder. Add `event-outboxer-admin-ui` for the console or
`event-outboxer-admin-rest` for HTTP access alone. The console already
includes the REST module.

1. Apply the [PostgreSQL migrations](STORAGE.md#relay-administration-rollout)
   before switching on the feature. Plan for index builds even if you
   leave relay administration off.
2. Verify that every relay worker can send to the intended destination.
   Keep the readers for any older envelope formats you need to search.
   Reserve `outboxer_eventId` and `outboxer_originalEventId` for relay
   metadata. Using either as `message-key-header` prevents admin startup.
3. Enable `event-outboxer.relay.stream.admin.enabled` on the instances
   serving the admin API. It defaults to `false`. The following example
   uses a synchronous Kafka output and an existing application token
   filter with `@EnableMethodSecurity`. Grant operators `OUTBOX_ADMIN`.

```yaml
event-outboxer:
  storage:
    type: postgres
    archive-enabled: true
  relay:
    stream:
      acknowledged-bindings: [orders-out-0]
      admin:
        enabled: true
  admin:
    rest:
      enabled: true
      enforce-authority: true
      required-authority: OUTBOX_ADMIN
    ui:
      enabled: true
      auth:
        mode: APPLICATION_TOKEN
spring:
  cloud:
    stream:
      default-binder: kafka
      bindings:
        orders-out-0:
          destination: orders
      kafka:
        bindings:
          orders-out-0:
            producer:
              sync: true
              configuration:
                acks: all
```

For REST alone, omit `admin.ui`. For a dedicated account, replace the
`event-outboxer.admin` section with the [Basic configuration](modules/event-outboxer-admin-ui.md#basic)
and leave REST disabled. Enabling REST with relay administration requires
an enforced, nonblank authority and active method security on the controller.
Startup fails if these checks are missing. Actuator has no relay routes.

After sign-in, `GET /overview` under the API prefix reports
`relayEnabled`. If false or absent, the console hides **Stream Relay**.
Check the feature flag, the relay and publisher beans, and the version
on each serving instance. The flag alone opens no HTTP endpoint.
Turning `event-outboxer.relay.stream.admin.enabled` off removes the admin
controls. Workers can still run existing jobs and deliver queued copies.
Pause or cancel active jobs before removing the controls.

`event-outboxer.storage.archive-enabled` controls future archive writes
on each worker. The preview reports the serving instance's setting in
`archiveEnabled`. With it off, previously archived messages remain
searchable and eligible for republishing. Completed messages that were
never archived or have already been purged cannot be recovered here.

The starter uses the engine's resolved serializers and the outbox data
source. Applications replacing `EventStore` or `ConnectionSupplier`
must provide compatible `RelayStore` and `RelayTransaction` beans together.
When replacing `OutboxEventPublisher` or `StreamOutboxPublisher`, supply
your own `RelayAdmin` to guarantee that the copies and the receipt commit
together. The built-in PostgreSQL operation uses `READ COMMITTED`. If
calling it directly inside an existing outbox transaction, use that
isolation level so a concurrent retry can see the first receipt.

## Search and confirm

1. Enter the exact, case-sensitive output binding and time range. **From**
   is inclusive and **Until** exclusive. The default window covers the
   last hour, with its end rounded up to a minute. The console shows the
   browser's time zone and each boundary's UTC offset, then sends UTC
   instants. For a repeated local time choose the intended offset.
   Nonexistent local times are rejected. **Archive** uses archive time, which
   records outbox finalization. Subscriber processing time is unknown.
   **Pending**, **Processing** and **Disabled** use creation time and
   support inspection only.
2. Optionally enter a **Field** and **Equals** value. Use the names in
   the stored wire JSON. For `{"packages":[{"uuid":"abc","count":2}]}`,
   match `packages[0].uuid` with `abc` in **Text** mode or
   `packages[0].count` with `2` in **JSON scalar** mode. Open an event
   ID to inspect its payload.
3. Review the current sender's route and the matching rows. **Select
   page** skips rows with a reported origin. Select those individually
   if intended. Rows marked **Coalesced** were swept before delivery and
   cannot be republished. **Republish selected** covers one page of
   up to 50 matches in the console. For a larger selection or a speed
   limit, use a [bulk job](#bulk-jobs). Changing a filter clears the preview.
4. Choose **Republish selected**, check the binding, interval, field and
   count, then confirm. **Queued** means the outbox accepted the copies.
   Follow each new ID to check delivery. Normal retries apply and failed
   messages can end up in **Disabled**. If the outcome is unknown, use
   **Retry same request** before leaving the page.

| Route | Meaning for republishing |
|---|---|
| `ALLOWED` | The built-in Kafka sender lists this output in `acknowledged-bindings`. Check its current destination. |
| `DISALLOWED` | The built-in sender excludes this binding. You can inspect messages only. |
| `UNVERIFIED` | A custom `AcknowledgedStreamSender` controls routing. Check its policy before confirming. The first send can still fail. |

The relay preserves the stored text or bytes, key, content type,
application headers and priority. It sets `outboxer_originalEventId` to
the **immediate** source ID, replacing any earlier value. A valid UUID in
that header is only a hint because the application could have supplied
it. Each copy is due immediately with fresh attempts. The relay writes
the copy's `outboxer_eventId` on every send. Delivery remains
[at least once](adr/0015-at-least-once-semantics.md).

## Bulk jobs

Use **Republish all matching** to prepare a selection across all archive
pages. The manual selection limit of 100 rows per HTTP request does not
apply to bulk jobs.
The job survives closing the tab and restarting the application.
One unfinished job can own a binding within this outbox. A prepared or
paused job keeps its place until you finish or cancel it.

### Enable and roll out

Apply the [relay migrations](STORAGE.md#relay-administration-rollout)
and [core migrations through V016](STORAGE.md#disabled-retention-rollout)
first. Add these settings to the relay configuration on
the workers that will process jobs and the instances serving the admin
API. Keep `admin.enabled: true` on the API instances. Worker-only instances
do not need to expose an HTTP endpoint.

```yaml
event-outboxer:
  relay:
    stream:
      bulk:
        enabled: true
        default-rate: 50
        max-rate: 500
```

Keep the same limits and sender configuration on all participating
instances. Check that at least one worker has bulk processing enabled
and `event-outboxer.publish-only=false`. A publish-only instance can
serve the admin API. The dedicated event type `outboxer-stream-relay-bulk`
has its own poller and handler pool. If you configure a per-type writer
for relay envelopes, [configure it for both types](modules/event-outboxer-relay-spring-cloud-stream.md#search-and-republish).

Check `relayBulkEnabled`, `relayDefaultRate` and `relayMaxRate` in the
authenticated overview. Before disabling the workers or rolling back,
cancel pending selections and let all queued copies finish. Keep the
tables and readers for stored copies. Turning off all bulk workers
leaves unfinished jobs and their outbox rows waiting.

The built-in scheduler requires the default relay publisher,
`RelayJobStore` and `RelayJobStore.Transaction` on the same outbox
data source. For each million matches, budget space for one million
selection rows and their indexes. The job saves no payload snapshots.

### Prepare and start

1. Search the **Archive** with the binding, interval and optional JSON
   filter. Check the current destination. Choose **Republish all matching**
   and confirm **Prepare list**. The worker scans up to 500 candidates at
   a time and stores the original IDs and their exact archive timestamps.
   It creates no copies during preparation.
2. Open **Bulk jobs** to return to the selection. The scan stops at the
   earlier of **Until** and the job's creation time. The archive can
   change between reads. **Selected** is the exact size of the saved
   list when preparation finishes. Rows arriving later never expand a
   ready list. Coalesced messages and rows reporting an original event ID
   are excluded, even if a previous bulk run falls inside the window.
3. In **Ready**, review the count, set the rate and check the estimate.
   Choose **Start job** and confirm. The worker checks every original
   again before copying it. A purged or changed source counts as
   **Skipped**. The remaining items continue.
4. Monitor the job and the subscribers. **Apply rate** changes the speed
   of a running or paused job. **Pause** stops new copies and send permits.
   Already admitted sends may finish. **Resume** uses the current speed
   without catching up on missed permits.

**Cancel job** discards a selection that has not started. After start,
cancellation stops creating new copies and **drains the copies already in
the outbox**, including pending retries. This also applies to a paused
job. The confirmation shows how many copies were awaiting a delivery
result at the last update. Use **Pause** to hold deliveries while
investigating a downstream incident.

### Choose the rate

The limit counts permits to start a send attempt for one binding across
all bulk workers on this outbox. Retries consume the same quota. Ordinary
publications and **Republish selected** have separate delivery paths.
Different bindings can share a destination and add load to the same
subscribers.

| Attempts per second | Estimated time for one million first attempts |
|---:|---:|
| 10 | 27 h 46 min 40 s |
| 50 | 5 h 33 min 20 s |
| 100 | 2 h 46 min 40 s |
| 500 | 33 min 20 s |

These estimates assume continuous delivery. Allow more time for
preparation, sender latency, worker capacity, retries and pauses.
The running estimate uses recent progress in the current tab.

At 50/s, each 100 ms slice of database time admits up to five attempts.
The timing of actual arrivals also depends on network and worker delays.
A job at this rate normally keeps at most ten copies outstanding.
Each batch holds up to one tenth
of the rate rounded up, capped at 100 copies. At most two batches can
be outstanding at a steady rate. Raising the ceiling above 1,000/s
does not increase this batch size. If the broker stalls, the worker
waits for room before creating more. After a rate reduction the old
backlog can exceed the new limit until it drains. Unused permits expire.
The limit controls send attempts only. **Monitor consumer lag or queue
depth separately.** Slow or stopped subscribers can still build a backlog.

### Read the result

The console refreshes active progress every two seconds. Open a job to
inspect individual source IDs and their copy IDs. Filter the items by
status to investigate failures.

| Counter | Meaning |
|---|---|
| `inspected`, `excluded`, `selected` | Archive candidates scanned, candidates left out, and originals added to the list |
| `queued` | Cumulative copies created, including those already finalized |
| `acknowledged` | Sender confirmed delivery to the broker. Subscriber processing is still unknown |
| `failed` | Copy reached Disabled without an acknowledgement |
| `unknown` | Active copy disappeared without a recorded acknowledgement. Verify the outcome before sending again |
| `skipped` | Original no longer eligible when the worker tried to copy it |

**Awaiting result** equals `queued − acknowledged − failed − unknown`.
Unqueued originals remaining equal `selected − queued − skipped`.
A completed job can contain failures or unknown results. Inspect them
before repeating an operation. Generic **Replay** and **Re-enable** are
unavailable for bulk copies. To request another delivery, review the
original and start a fresh operation.

[Automatic cleanup](CONFIGURATION.md#event-outboxerretention) defers
deleting a disabled copy while its job item is `QUEUED`. This gives
the worker time to record `FAILED`, even if a job stays paused past
the retention window. Wait for the outcome before manually purging
disabled copies. Deleting one too early can leave the result `UNKNOWN`.

The worker records the sender acknowledgement before finalizing the
outbox row. A confirmed copy may still appear in the live queue briefly.
A confirmed copy still occupies batch capacity until the engine finishes
processing its row. A worker recovering it can finish without sending
again. A late confirmation corrects a failed or unknown outcome, even
after the job has finished. Refresh the job before deciding to resend.
A crash after a send but before recording confirmation can cause a
repeat delivery with the same copy ID.

If the sender policy disallows a binding or a copy cannot be encoded,
the worker stops creating copies. While previously queued copies
finish, the job shows **Cancelling** with the error. It then becomes
**Failed**. Transient storage failures are retried from the last checkpoint.

The job stores the filter, including its value, in PostgreSQL. Restrict
access accordingly. Job details and items become eligible for incremental
cleanup seven days after completion, cancellation or failure. Active
jobs remain stored. Archive retention runs independently, so a link to
an original or a copy can stop resolving before the job record expires.

## HTTP examples

The examples use the default REST prefix and JSON naming. Send the
application's authentication header on each request, for example
`Authorization: Bearer <token>`. With Basic, use `/outbox-ui/api` as the
prefix and send Basic credentials, a matching `Origin` and
`X-Outbox-UI: 1` on each POST, including search. Requests use
`Content-Type: application/json`. Responses use `Cache-Control: no-store`.
Keep credentials, search values and payloads out of request logs.

### Preview

`POST /outbox-admin/relay/search`

```json
{
  "filter": {
    "source": "ARCHIVED",
    "binding": "orders-out-0",
    "from": "2026-12-15T10:00:00Z",
    "until": "2026-12-15T11:00:00Z",
    "path": "packages[0].uuid",
    "value": "abc"
  },
  "limit": 50
}
```

Use `ARCHIVED`, `PENDING`, `PROCESSING` or `DISABLED`. Supply `path`
and `value` together or omit both. Dotted names, zero-based array indexes
and JSON Pointers work. For a literal key named `order.id` use `/order.id`.
Wildcards and expressions are unsupported.

- `value` is a string. Text comparison preserves case and whitespace.
  To match a number, boolean or null, add `"jsonValue": true` and pass
  a string such as `"2"`, `"true"` or `"null"`. A missing field never
  matches null. Numeric comparison treats `2` and `2.0` as equal.
- Only a field filter parses the inner JSON. Binary bodies, invalid
  JSON and objects with duplicate field names count as skipped with
  such a filter. Omit it to find and copy
  those messages. An unreadable **envelope** is always skipped.

A `200 OK` page contains summaries. Read details via `GET /archive/{id}`
for archived rows or `GET /events/{id}` for live rows under the same prefix.

```json
{
  "messages": [
    {
      "id": "5f41e510-ce78-4b13-981d-8a5024d9f9e4",
      "createdAt": "2026-12-15T10:43:01Z",
      "archivedAt": "2026-12-15T10:43:09.123456Z",
      "key": "package-184",
      "contentType": "application/json",
      "originalEventId": null,
      "coalesced": false
    }
  ],
  "nextCursor": null,
  "inspected": 3,
  "skipped": 1,
  "route": "ALLOWED",
  "archiveEnabled": true
}
```

Results run newest first, with descending UUID as the tie-breaker.
The default limit is 50 matches. You can request 1–100. Each request
inspects at most 500 candidates. **An empty page can have a continuation.**
Pass a non-null `nextCursor` back as `cursor` beside the same `filter`.
It resumes after the last inspected candidate. Stop when no cursor
remains. Start over after changing any filter.

### Confirm a batch

`POST /outbox-admin/relay/republish`

Send the same filter and 1–100 distinct archived IDs. Copy each
`archivedAt` string exactly, including microseconds. Generate a fresh
random `requestId` for each confirmation. The server reads the original
body, headers and binding from storage.

```json
{
  "filter": {
    "source": "ARCHIVED",
    "binding": "orders-out-0",
    "from": "2026-12-15T10:00:00Z",
    "until": "2026-12-15T11:00:00Z",
    "path": "packages[0].uuid",
    "value": "abc"
  },
  "selection": [
    {
      "id": "5f41e510-ce78-4b13-981d-8a5024d9f9e4",
      "archivedAt": "2026-12-15T10:43:09.123456Z"
    }
  ],
  "requestId": "c593612c-4535-45eb-8e44-4dd9aa4d71bc"
}
```

The `200 OK` receipt maps each source to its queued copy. Broker
acknowledgement happens asynchronously.

```json
{
  "copies": [
    {
      "sourceId": "5f41e510-ce78-4b13-981d-8a5024d9f9e4",
      "eventId": "b4837aa5-f56f-41a3-88df-39aa337f8ceb"
    }
  ]
}
```

### Recover from an uncertain result

**Retry the same request, including its UUID.** A concurrent or repeated
submission returns the same committed receipt while it is retained.
Receipts become eligible for cleanup after 168 hours, including across
daylight saving changes. The console keeps the retry action in the
current tab for up to seven days from the first
attempt and shows the deadline. Further attempts do not extend it.
After that, check the queued events and subscriber state before trying again.
A new request ID can queue another batch even when the selection is identical.

| Response | Next step |
|---|---|
| `400` | Correct the filter, time range, cursor, limit or selection. Only archived rows can be republished. |
| `401` or `403` | Check authentication, the REST authority or Basic origin and header checks. |
| `404` | Verify the API prefix and the authenticated `relayEnabled` flag. |
| `409` | Check for a reused request ID, a disallowed binding or an outdated selection. Refresh the preview before confirming a new batch. |

The server locks and rechecks every selected archive row. If any row
has disappeared, has a different archive time, is ineligible or no
longer matches, the entire batch fails. Copies and their receipt commit
together on the outbox data source. See [ADR-0040](adr/0040-stream-relay-admin.md).

### Prepare a bulk job

`POST /outbox-admin/relay/jobs`

Send the archive filter alone with a fresh request ID. There is no page
limit or cursor in this request.

```json
{
  "requestId": "f34ae1a6-9eb3-4fdb-9f4d-6d3bc80d1444",
  "filter": {
    "source": "ARCHIVED",
    "binding": "orders-out-0",
    "from": "2026-12-15T10:00:00Z",
    "until": "2026-12-15T11:00:00Z",
    "path": "packages[0].uuid",
    "value": "abc"
  }
}
```

`202 Accepted` returns the job. The request ID is also the job ID.
If the response is lost, send the same filter and request ID to retrieve
the operation while retained. A conflicting request ID or another open
job on the binding returns `409`. A binding excluded by the current
sender policy also returns `409`.

Read `GET /outbox-admin/relay/jobs/f34ae1a6-9eb3-4fdb-9f4d-6d3bc80d1444`
until preparation ends. An empty selection completes automatically.
Here is an example of a prepared selection awaiting confirmation.

```json
{
  "id": "f34ae1a6-9eb3-4fdb-9f4d-6d3bc80d1444",
  "filter": {
    "source": "ARCHIVED",
    "binding": "orders-out-0",
    "from": "2026-12-15T10:00:00Z",
    "until": "2026-12-15T11:00:00Z",
    "path": "packages[0].uuid",
    "value": "abc",
    "jsonValue": false
  },
  "status": "READY",
  "rate": 50,
  "version": 1,
  "inspected": 120,
  "excluded": 10,
  "selected": 110,
  "queued": 0,
  "acknowledged": 0,
  "failed": 0,
  "unknown": 0,
  "skipped": 0,
  "createdAt": "2026-12-16T08:00:00Z",
  "updatedAt": "2026-12-16T08:00:01Z",
  "startedAt": null,
  "error": null
}
```

### Control a bulk job

After checking the binding, recipients and count, send
`POST /outbox-admin/relay/jobs/f34ae1a6-9eb3-4fdb-9f4d-6d3bc80d1444/start`
with the current `version` and your chosen rate.

```json
{"version": 1, "rate": 50}
```

Each command is a POST under `/outbox-admin/relay/jobs/{id}`.
Successful commands return the updated job with `200 OK`. Always use the
latest control version. Ordinary progress does not change it.
When a worker lowers a running job's rate to a new application ceiling,
the version advances. Reload the job before issuing another command.

| Suffix | Allowed state | Body fields |
|---|---|---|
| `/start` | `READY` | `version`, `rate` |
| `/pause` | `RUNNING` | `version` |
| `/resume` | `PAUSED` | `version` |
| `/rate` | `RUNNING`, `PAUSED` | `version`, `rate` |
| `/cancel` | `PREPARING`, `READY`, `RUNNING`, `PAUSED` | `version` |

Supply whole numbers. Rates run from 1 through `relayMaxRate`.
Invalid inputs return `400`. A missing job or disabled capability returns
`404`. On `409` or a lost response, read the job again and review its
state before issuing any further command. A job in `CANCELLING` drains
its remaining copies before reaching `CANCELLED`. `COMPLETED`,
`CANCELLED` and `FAILED` are terminal. Check `error` for job failures.

### Browse jobs and items

- `GET /outbox-admin/relay/jobs?limit=20` returns `jobs` newest first by
  creation time and ID. The default page size is 20.
- `GET /outbox-admin/relay/jobs/{id}/items?limit=50&status=FAILED` returns
  `items` newest first by original archive time and ID. The default page
  size is 50. Omit `status` for all items or use `SELECTED`, `QUEUED`,
  `ACKNOWLEDGED`, `FAILED`, `UNKNOWN` or `SKIPPED`.

Both endpoints accept limits of 1–100. Pass each non-null `nextCursor`
as the URL-encoded `cursor` on the next GET. Restart paging when changing
the status filter. This page shows one failed copy.

```json
{
  "items": [
    {
      "sourceId": "5f41e510-ce78-4b13-981d-8a5024d9f9e4",
      "archivedAt": "2026-12-15T10:43:09.123456Z",
      "eventId": "7ce0cb13-0827-4b43-adcb-c63bbf37a6cc",
      "status": "FAILED"
    }
  ],
  "nextCursor": null
}
```
