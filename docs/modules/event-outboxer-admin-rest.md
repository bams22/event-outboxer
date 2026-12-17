# event-outboxer-admin-rest

An **opt-in** REST controller on the **application port** over the
`OutboxAdmin` SPI ([ADR-0019](../adr/0019-admin-and-retention-surface.md)).
It supports the operational actions of
[`event-outboxer-admin-actuator`](event-outboxer-admin-actuator.md)
and additional diagnostics for the [admin UI](event-outboxer-admin-ui.md).

| | |
|---|---|
| Coordinates | `io.github.bams22:event-outboxer-admin-rest` |
| Java package | `io.github.bams22.outboxer.admin.rest` |
| Depends on | [`event-outboxer-api`](event-outboxer-api.md), [`event-outboxer-spi`](event-outboxer-spi.md), `spring-webmvc` (`spring-security-core` optional) |
| Enable with | `event-outboxer.admin.rest.enabled: true` (default **false**) |

## What it does

`OutboxAdminController` under the configurable base path
(default `/outbox-admin`):

| Verb + path | Purpose |
|---|---|
| `GET /overview` | Active queue totals (`totalPending`, `totalProcessing`, `totalDisabled`), `oldestPendingRunAt`, `oldestClaimedAt` and `takenAt` from one potentially cached metrics snapshot. `relayEnabled` and `relayBulkEnabled` report local capabilities. `relayDefaultRate` and `relayMaxRate` give the available job settings |
| `GET /workers` | `workers` ordered by ID, including host, PID, start time, last heartbeat and graceful-stop flag. `available=false` when there is no registry |
| `GET /pending-types` | [Pending types](../OBSERVABILITY.md#pending-event-types) with counts, earliest run time, delay and local poller coverage |
| `GET /events?status=DISABLED&type=X&limit=50&cursor=…` | list events (keyset pagination, newest first) |
| `GET /events/{id}` | one event — active store, then archive; 404 when absent |
| `GET /archive?type=X&archivedAfter=…&archivedBefore=…&limit=50&cursor=…` | Archive page with `events` and `nextCursor`. `available=false` when the adapter lacks archive listing |
| `GET /archive/{id}` | Only the archived row, even when an active event has the same UUID. Returns 404 if missing |
| `POST /relay/search` | Search one binding in `[from, until)` with an optional JSON field filter. Up to 100 matches and 500 candidates per page |
| `POST /relay/republish` | Queue copies of 1–100 selected archived relay messages. Each copy gets a new ID. Returns `409` for conflicts |
| `POST /relay/jobs` | Prepare an archive selection with `requestId` and `filter`. Returns `202` and the job |
| `GET /relay/jobs` | Page through jobs newest first with `limit` and `cursor` |
| `GET /relay/jobs/{id}` | Inspect the saved filter, state, rate, control version and progress |
| `GET /relay/jobs/{id}/items` | Page through selected originals and their copy IDs with `limit`, `cursor` and optional `status` |
| `POST /relay/jobs/{id}/{action}` | Use `start`, `pause`, `resume`, `rate` or `cancel` with the current `version`. Supply `rate` for start and rate changes |
| `POST /events/{id}/reenable` | re-enable one `DISABLED` event (fresh attempts budget); 409 when the row exists but is not `DISABLED` |
| `POST /events/reenable-all` body `{"eventType": "X", "createdBefore": …, "limit": 100}` | bulk re-enable |
| `POST /events/{id}/replay` | replay one archived event back into the hot table ([ADR-0033](../adr/0033-archive-dedup-key-and-replay-from-archive.md)); 200 `{"outcome": "REPLAYED"}` (a dedup key never blocks a replay, ADR-0037 — the next claim collapses the replayed row with a live twin), 404 when not in the archive, 409 when the hot table already holds that id (the app re-published the UUID — the live event is the one to look at) |
| `POST /events/replay-all` body `{"eventType": "X", "archivedAfter": …, "archivedBefore": …, "limit": 100, "cursor": …}` | bulk replay from the archive; response `{"replayed": n, "idInUse": n, "nextCursor": "…"}`. Sweep by feeding `nextCursor` back as `cursor` until it comes back null; `idInUse` reports rows that stayed archived and never blocks the walk |
| `POST /purge/disabled` body `{"olderThan": "<instant>", "eventType": …, "limit": 1000}` | purge `DISABLED` events created before `olderThan` |
| `POST /purge/archive` body `{"archivedBefore": "<instant>", "limit": 1000}` | purge archive rows |

Responses are thin records (`EventResponse`, `EventPageResponse`,
`CountResponse`, `ReplayResponse`, `ReplayAllResponse`, …) so the
domain types can evolve without breaking the HTTP contract. Payloads
appear as `payload` (text) or `payloadBase64` (binary), exactly one
set. Event responses also carry `priority`, `traceContext`, `runAt`
and, when present, `dedupKey` and `lastFailReason`. Active rows expose
`claimedBy`, `claimedAt` and the start of the current `DISABLED` period
(`disabledAt`) when available. Treat the response as sensitive.

The event list stays ordered by creation time. Manual bulk re-enable
and purge use creation-time cutoffs independently of
[automatic cleanup](../CONFIGURATION.md#event-outboxerretention).

All archive list parameters are optional. The time bounds are exclusive
ISO-8601 instants. Results are ordered by `(archived_at, id)` descending.
Keep the filters unchanged and pass `nextCursor` back as `cursor` until
it is null. A full page can be followed by an empty page. Replay walks
the archive in ascending order, so start a fresh cursor for replay.

The [relay HTTP examples](../STREAM_RELAY_ADMIN.md#http-examples) show
the separate search filter, preview cursor and confirmation receipt.
Relay operations default to off. With `relayEnabled=false`, authenticated
relay requests return `404`. On a lost republish response, retry the same
request with its original `requestId`.

[Bulk job routes](../STREAM_RELAY_ADMIN.md#prepare-a-bulk-job) also
require `relayBulkEnabled=true` and use the same authority. Reuse
the preparation UUID and filter after an uncertain result. Once the
job is ready, review the exact count and confirm with `start`.
Conflicting commands return `409`. Read the current job before trying
another command. Generic replay and re-enable exclude bulk copies.

A rejected argument — a malformed `cursor`, a non-positive `limit`, a
replay window whose `archivedAfter` is not strictly before
`archivedBefore` — comes back as **400** with the reason in
`{"error": …}`, not as a 500. The handler is scoped to this controller
rather than declared as a `@ControllerAdvice`, so enabling the admin
surface never changes how the host application renders its own
exceptions.

### Security model — the module's headline feature

- Every operation requires the authority named by
  `required-authority` (default `OUTBOX_ADMIN`) on the authenticated
  principal, enforced via `@PreAuthorize` + Spring **method
  security**. The permit name is configuration, not code.
- With [relay administration](../STREAM_RELAY_ADMIN.md) or the
  [UI](event-outboxer-admin-ui.md) active, REST **requires**
  `enforce-authority=true`, a nonblank authority and active
  `@EnableMethodSecurity` on the controller. Startup fails otherwise.
  The UI's separate Basic credentials apply only to its private API.
- For standalone REST without either feature, the API runs unprotected
  when Spring Security is absent. With Spring Security installed and
  method security missing, startup fails unless `enforce-authority: false`
  explicitly disables the check.

## When to use it

- Actuator is not exposed (or policy forbids write operations on it)
  and you need the ops surface on the application port, integrated
  with your app's Spring Security setup.
- Otherwise prefer
  [admin-actuator](event-outboxer-admin-actuator.md) — the management
  port is the safer default home for a write-capable surface.
- Scheduled cleanup does not require either module — see
  `event-outboxer.retention.*`.

## How to configure it

```xml
<dependency>
    <groupId>io.github.bams22</groupId>
    <artifactId>event-outboxer-admin-rest</artifactId>
</dependency>
```

```yaml
event-outboxer:
  admin:
    rest:
      enabled: true                    # default false — a write-capable HTTP surface must be deliberate
      base-path: /outbox-admin         # default
      required-authority: OUTBOX_ADMIN # default
      enforce-authority: true          # required with the UI or relay administration
```

And in your security configuration:

```java
@Configuration
@EnableMethodSecurity                  // required — startup fails without it (see above)
public class SecurityConfig {
    // grant OUTBOX_ADMIN to your ops principals
}
```

The controller registers only in servlet web apps and only when
`OutboxAdmin` + `EventStore` beans exist (wired automatically by the
[PostgreSQL storage adapter](event-outboxer-storage-postgres.md)).

Example calls:

```bash
curl -H "Authorization: Bearer $TOKEN" \
  'https://svc/outbox-admin/events?status=DISABLED&limit=20'

curl -X POST -H "Authorization: Bearer $TOKEN" \
  https://svc/outbox-admin/events/6f9d…/reenable

curl -X POST -H "Authorization: Bearer $TOKEN" \
  -H 'Content-Type: application/json' \
  -d '{"eventType": "ORDER_SYNC", "archivedAfter": "2026-09-03T10:00:00Z", "archivedBefore": "2026-09-03T12:00:00Z"}' \
  https://svc/outbox-admin/events/replay-all
```

## Related

- [event-outboxer-admin-actuator](event-outboxer-admin-actuator.md) — the management-port sibling.
- [CONFIGURATION.md §admin](../CONFIGURATION.md#event-outboxeradminrest-and-the-admin-modules).
- [ADR-0019](../adr/0019-admin-and-retention-surface.md).
