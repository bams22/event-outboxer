# ADR-0033: Archive dedup key + replay from archive

## Status

Accepted. [ADR-0037](0037-claim-time-dedup-coalescing.md) moved
coalescing to claim on 2026-09-07. The 2026-12-16 amendment preserves
the claim version across replay and locks the source archive rows.

## Date

2026-09-03

## Context

The opt-in archive (ADR-0008) raised three operational issues.

- **The dedup key dies at archive time.** The `event_archive` table has
  no `dedup_key` column — ADR-0021 deliberately noted "the key's
  meaning ends when the row leaves PENDING". That is true for the
  *coalescing mechanics*, but it also erases audit data: when
  investigating "why did the sync run once, not three times", the
  archive cannot say which key the executions coalesced under.
- **Re-execution requires hand-written SQL.** Operators sometimes need
  to run an already-processed event again (a handler shipped with a bug
  between 10:00 and 12:00; events "completed" but the work was wrong).
  At-least-once semantics make re-execution legal by contract — handler
  idempotency is already mandatory (ADR-0015) — but the library offered
  no supported path from `event_archive` back to `events`.
- **Late completion can match a replay.** A worker's claim at version
  1 expires. A peer processes version 3 and archives it. Resetting the
  version to zero on replay lets the original worker claim version 1
  again. Its first attempt can now finalize the replay because the
  event id, worker id and version all match (ADR-0014).

## Decision

### 1. Preserve the dedup key and version in the archive

V008 adds a nullable `dedup_key VARCHAR(256)` for audit and replay.
Rows archived before V008 have a null key. Multiple rows can share
a key. `ArchivedEvent.dedupKey()` exposes the stored value.

V010 adds a nullable `version BIGINT`. All three archive paths
(`markProcessed`, `markProcessedAll` and the duplicate sweep in
`claim`) copy the last version from `events`. This includes duplicates
that have already been replayed or retried. The version stays internal
to the adapter. The `ArchivedEvent` record shape is unchanged by V010.

### 2. Replay from archive on the `OutboxAdmin` port

- `replayFromArchive(id)` → `ReplayOutcome {REPLAYED, ID_IN_USE, NOT_FOUND}`.
- `replayAllFromArchive(eventType, archivedAfter?, archivedBefore?,
  limit, after?)` → `ReplayAllResult(replayed, idInUse, next)`.
  The window bounds are exclusive. Bulk replay visits the oldest
  archives first, using `ArchiveCursor(archivedAt, id)` for paging.

Because both window bounds are exclusive, an `archivedAfter` that is not
strictly before `archivedBefore` cannot match a row. That is rejected
with `IllegalArgumentException` rather than answered with zeroed counts:
a UI with its two date pickers swapped would otherwise report "nothing
to replay" for an incident window, and the operator would read that as
"already done".

Replay returns the original id to `PENDING` with `attempts=0`,
`created_at=now()`, `run_at=now()` and
`last_fail_reason='replayed from archive'`. It preserves `priority`,
both payload lanes, `trace_context` and `dedup_key`. Replay advances
the recorded version by one and the next claim increments it again.
A row archived at version 3 therefore returns at version 4, and its
next claim gets version 5. Only rows with an unknown version start at
zero. See the [upgrade procedure](../STORAGE.md#upgrading-an-archive-to-011)
before replaying any such row.

Replay starts a new delivery lifecycle. Resetting `created_at` places
the event among recent rows for `findByStatus` and keeps it outside
manual `purgeDisabled` and `reenableAll` filters for old events. The
original publish time remains readable in the archive until the move.
From 0.11, [automatic retention](0019-admin-and-retention-surface.md)
starts only if the replay enters `DISABLED`, using its new `disabled_at`.

### 3. Single-statement, insert-first CTE

```sql
WITH src AS MATERIALIZED (
    SELECT ..., archived_at, version FROM event_archive WHERE ... FOR UPDATE
), blocked AS (
    SELECT s.id FROM src s WHERE EXISTS (SELECT 1 FROM events e WHERE e.id = s.id)
), ins AS (
    INSERT INTO events (..., attempts, status, created_at, run_at,
                        last_fail_reason, version)
    SELECT ..., 0, 'PENDING', now(), now(), 'replayed from archive',
           COALESCE(version + 1, 0) FROM src
    WHERE id NOT IN (SELECT id FROM blocked)
    RETURNING id
), del AS (
    DELETE FROM event_archive a USING ins WHERE a.id = ins.id RETURNING a.id
)
SELECT (SELECT count(*) FROM src)     AS found,
       (SELECT count(*) FROM ins)     AS inserted,
       (SELECT count(*) FROM blocked) AS id_in_use,
       (SELECT archived_at FROM src ORDER BY archived_at DESC, id DESC LIMIT 1)
                                      AS cursor_archived_at,
       (SELECT id FROM src ORDER BY archived_at DESC, id DESC LIMIT 1) AS cursor_id
```

- **Lock before inserting.** `FOR UPDATE` in `src` prevents a second
  replay from inserting an obsolete version after the first transaction
  has already moved the row. This also covers a fast claim and archive
  under the same id. Replay waits for locks so a rolled-back change
  cannot cause the cursor to skip its row. Retention uses
  `FOR UPDATE SKIP LOCKED` and can revisit the row in a later pass.
- **Materialize the source batch.** The cursor and insert both read
  the same rows. `del` removes only the ids returned by `ins`.
- **Allow repeated keys.** A live `PENDING` twin and other rows with
  the same key in the batch can all coexist. The next claim coalesces
  eligible duplicates up to its sweep limit. With archiving enabled
  they return to the archive marked `coalesced at claim` (ADR-0037).
- **Count live ids.** `blocked` skips ids already in `events` and
  leaves their archive rows in place. A concurrent publication of the
  same id after the statement snapshot can still raise a primary-key
  conflict, rolling back the whole statement.
- **The sweep gets its own index (migration V009).** The bulk query is
  `WHERE event_type = ? [AND archived_at …] ORDER BY archived_at, id
  LIMIT ?`, and neither V002 index serves it: `idx_archive_archived_at`
  has no leading `event_type`, `idx_archive_event_type_created_at` is
  ordered by the wrong column. Unserved, the statement walks the archive
  in `archived_at` order filtering on type — while holding the locks of
  its own INSERT into `events` and DELETE from the archive, and now once
  per cursor batch rather than once in total.
  `idx_archive_event_type_archived_at (event_type, archived_at, id)`
  makes both the ordering and the keyset predicate index-resolvable, so
  a batch stays O(limit). The archive is append-only apart from replay
  and purge, so the write cost is one index maintenance per archived
  row — the same trade V002 already took twice.
- Single replay returns `NOT_FOUND` when `found=0`, `REPLAYED` when
  `inserted=1` and `ID_IN_USE` when `id_in_use=1`. Bulk replay reports
  `inserted` as `replayed` and `id_in_use` as `idInUse`.

### 4. Surfaces

- REST: `POST /events/{id}/replay` (200 with the outcome, 404 when not
  in the archive, 409 for `ID_IN_USE`) and `POST /events/replay-all`. A
  rejected argument — malformed cursor, non-positive limit, dead window
  — is a 400 with the reason, via an `@ExceptionHandler` scoped to the
  controller rather than a `@ControllerAdvice`: an opt-in admin surface
  must not change how the host application renders its own exceptions.
  Actuator needs no equivalent; Spring Boot already maps
  `IllegalArgumentException` out of a `@WriteOperation` to 400.
- Actuator: `action=replay` discriminator on the two existing write
  operations (`POST /{id}` and the bulk `POST`) — Actuator allows one
  `@WriteOperation` per path shape, so the verb is a parameter, the
  same pattern as `purge`'s `target`.
- In-memory adapter has no archive: `NOT_FOUND` / zero counts, same
  carve-out as `findInArchive`/`purgeArchive`.

## Alternatives considered

- **Delete-first CTE.** A skipped insert for a live id must leave
  the archive row intact. Inserting first ensures that the delete
  sees only ids that actually moved.
- **Two statements.** The admin runner leases a connection per
  statement. A single CTE keeps the archive lock, insert and delete
  in one transaction even for autocommit connections.
- **A new token per claim.** A distinct claim token could also prevent
  a late finalize, but it would change the existing finalize contract
  for every adapter. Persisting the version suffices for replay.
- **A unique index on `archive(event_type, dedup_key)`** — impossible
  by definition (the key recurs across processed runs) and an index
  would tax every archiving INSERT for the sake of rare manual
  investigations; the existing `idx_archive_event_type_created_at`
  covers them. Note this rejects an index on the *key*, not on the
  *sweep's* access path — V009 above adds the latter, which the bulk
  query needs on every call rather than during rare lookups.

## Consequences

- **Upgrade before replay.** Starter-managed Flyway applies V010.
  Liquibase users include `outbox-archive-010-version` from the
  archive changelog. Apply the migration before 0.11 accesses the
  archive. The ADR-0028 baseline for installations up to 0.4.0
  remains 7, so V008 through V010 still run.
- **Pause replay during the rolling upgrade.** Existing rows and rows
  written by 0.10 have `version IS NULL`. Their last version cannot be
  reconstructed. Finish restarting all 0.10 JVMs and let every attempt
  from the mixed deployment finish or stop, including attempts on
  0.11. Only then can replay safely use zero for those rows.
- **Follow the cursor to the end of a sweep.** Rows with an id already
  live stay archived, so no counter is a usable loop
  condition. `ReplayAllResult.next()` is the `(archived_at, id)` of the
  last row the batch *considered*, whatever its verdict; feed it back
  as `after` and loop until it is `null`. The keyset is the pair, not
  the instant: archive rows can share an `archived_at`, and a
  timestamp-only cursor would skip whichever tied row the previous
  `LIMIT` cut off. The counters are reporting only.
- **A re-published id is reported, not fatal.** When the application
  re-published an archived event's explicit UUID, that row reports
  `ID_IN_USE` (single) or is counted in `idInUse` (bulk); the archive
  row stays and the live event is the one to look at. REST maps it to
  409.
- **Trace context is copied verbatim** — the replayed execution parents
  to the original trace, same as `reenable`.
- **The two new `OutboxAdmin` methods are `default`, not abstract.**
  Their fallback body is the archive-less answer the Javadoc already
  specifies — validate the arguments, then report `NOT_FOUND` / zero
  counts with a null cursor — so a third-party implementation over a
  store without an archive keeps compiling and inherits the documented
  behaviour instead of restating it. Only an adapter that *has* an
  archive overrides them. Validation lives in the default rather than
  in each adapter so the argument contract holds even where there is
  nothing to search; `AbstractOutboxAdminContractTest` asserts it for
  every implementation.
- Pre-1.0 SPI change: `ArchivedEvent` gains a trailing component (a
  break for the canonical constructor), and the new `ArchiveCursor`
  joins `AdminCursor` in the SPI (tracked in the CHANGELOG).

## Related decisions

- [ADR-0008](0008-three-statuses-plus-optional-archive.md) — the
  archive itself; its single-statement finalize CTE is the atomicity
  precedent the replay statement mirrors (in reverse).
- [ADR-0019](0019-admin-and-retention-surface.md) — the `OutboxAdmin`
  port and the two admin surfaces the replay operations extend.
- [ADR-0037](0037-claim-time-dedup-coalescing.md) — a claim coalesces
  the due rows with the same key, including replays.
- [ADR-0014](0014-optimistic-locking-via-version-field.md) — optimistic
  locking on the live id, worker and version.
- [ADR-0015](0015-at-least-once-semantics.md) — handler idempotency is
  what makes re-execution legal by contract.
- [ADR-0028](0028-starter-managed-flyway-instance.md) — how archive
  migrations reach databases.

## Amendment for 0.11.0

PostgreSQL excludes `outboxer-stream-relay-bulk` from replay by ID
and by type. These copies belong to a [rate-limited job](0041-rate-limited-relay-jobs.md).
An operator can select the original again to request another delivery.
