# Storage: PostgreSQL

This document describes the DB schema for the
`event-outboxer-storage-postgres` adapter, the key SQL queries, and the
migration layout.

## Contents

1. [Overview](#overview)
2. [Table `event_outboxer.events`](#table-event_outboxerevents)
3. [Table `event_outboxer.workers`](#table-event_outboxerworkers)
4. [Optional table `event_outboxer.event_archive`](#optional-table-event_outboxerevent_archive)
5. [Optional table `event_outboxer.entity_locks`](#optional-table-event_outboxerentity_locks)
6. [Migrations (Flyway)](#migrations-flyway)
7. [Key queries](#key-queries)
8. [Operational recommendations](#operational-recommendations)

---

## Overview

The core, archive and lock migrations manage these tables.

- **`event_outboxer.events`** — active events. Mutated on publish / claim /
  finalize / reclaim.
- **`event_outboxer.workers`** — heartbeat table (one row per JVM). Mutated on
  start / heartbeat / graceful_stop / orphan reclaim.
- **`event_outboxer.event_archive`** (opt-in writes) records finalized
  events and coalesced duplicates. Replay and retention remove rows.
- **`event_outboxer.relay_requests`** stores receipts for
  [Stream relay republishing](STREAM_RELAY_ADMIN.md). The archive
  migrations create it alongside `event_archive`.
- **`event_outboxer.relay_jobs`** and **`event_outboxer.relay_job_items`**
  store [bulk jobs](STREAM_RELAY_ADMIN.md#bulk-jobs), the selected IDs
  and their outcomes.
- **`event_outboxer.entity_locks`** (opt-in, `lock.type=postgres-lease`) — lease rows
  of the entity locker (ADR-0022). One row per held (or recently
  expired) business-key lock.

The schema name `event_outboxer` is the default — chosen explicitly so
the library does not conflict with other tables or libraries in a
shared database. Override via `event-outboxer.storage.schema=my_schema` if you
need a different name; see [§Configurable schema name](#configurable-schema-name).

PostgreSQL version: **15+** (partial indexes, JSONB, CTE with UPDATE).

---

## Table `event_outboxer.events`

```sql
CREATE TABLE IF NOT EXISTS event_outboxer.events (
    id               UUID         PRIMARY KEY,
    event_type       VARCHAR(128) NOT NULL,
    payload          JSONB,                 -- text lane (JSON formats); NULL for binary payloads
    payload_binary   BYTEA,                 -- binary lane (ADR-0025); NULL for text payloads
    payload_format   VARCHAR(64)  NOT NULL, -- EventSerializer.format() that wrote the row
    payload_class    VARCHAR(512) NOT NULL,
    priority         SMALLINT     NOT NULL DEFAULT 0,
    attempts         INT          NOT NULL DEFAULT 0,
    status           VARCHAR(16)  NOT NULL,
    created_at       TIMESTAMPTZ  NOT NULL DEFAULT now(),
    run_at           TIMESTAMPTZ  NOT NULL DEFAULT now(),
    claimed_by       VARCHAR(64),
    claimed_at       TIMESTAMPTZ,
    last_fail_reason TEXT,
    trace_context    JSONB,
    version          BIGINT       NOT NULL DEFAULT 0,
    dedup_key        VARCHAR(256),
    disabled_at      TIMESTAMPTZ,

    CONSTRAINT events_status_check
        CHECK (status IN ('PENDING', 'PROCESSING', 'DISABLED')),
    CONSTRAINT events_attempts_nonneg CHECK (attempts >= 0),
    CONSTRAINT events_version_nonneg  CHECK (version >= 0),
    CONSTRAINT events_priority_range  CHECK (priority BETWEEN -32768 AND 32767),
    CONSTRAINT events_processing_has_claim CHECK (
        (status = 'PROCESSING' AND claimed_by IS NOT NULL AND claimed_at IS NOT NULL)
        OR (status <> 'PROCESSING')
    ),
    CONSTRAINT events_payload_exactly_one
        CHECK ((payload IS NULL) <> (payload_binary IS NULL))
);
```

The table is created by `V001` and evolved additively; the dual payload
lane and `payload_format` arrive with `V006__outbox_payload_format.sql`
(ADR-0025).

### Indexes

```sql
-- Hot path: claim query (the most important index)
CREATE INDEX IF NOT EXISTS idx_events_ready
    ON event_outboxer.events (event_type, priority DESC, run_at)
    WHERE status = 'PENDING';

-- Orphan recovery: quickly find events of a dead worker
CREATE INDEX IF NOT EXISTS idx_events_processing_by_worker
    ON event_outboxer.events (claimed_by)
    WHERE status = 'PROCESSING';

-- Watchdog: select PROCESSING events that exceed maxRuntime
CREATE INDEX IF NOT EXISTS idx_events_processing_claimed_at
    ON event_outboxer.events (claimed_at)
    WHERE status = 'PROCESSING';

-- Dedup coalescing (ADR-0037, V004): the claim's duplicate sweep looks up the due PENDING
-- rows of a key here. Plain, not unique — a unique index would arbitrate an ON CONFLICT
-- insert at publish time and collide with every return of a PROCESSING event to PENDING
-- once a twin of its key existed (the design ADR-0037 replaced).
CREATE INDEX IF NOT EXISTS ix_events_pending_dedup_key
    ON event_outboxer.events (event_type, dedup_key)
    WHERE status = 'PENDING' AND dedup_key IS NOT NULL;
```

### Why partial indexes

A partial index is built only on rows matching the `WHERE` filter. Key to
`idx_events_ready`: if the overall table is 10M rows (including DISABLED)
but active PENDING is 1K, the index is 1K entries. Claim runs in
microseconds.

### Field rationale

| Column | Rationale |
|---|---|
| `id UUID` | Generated by the application (not `gen_random_uuid()` DEFAULT) — consistent with the in-memory adapter, no RETURNING needed |
| `event_type VARCHAR(128)` | Margin: real event types are usually 20–40 characters |
| `payload JSONB` | Text lane: JSON payloads stay readable in psql; GIN indexing over payload fields is possible for debugging. NULL when the payload is binary |
| `payload_binary BYTEA` | Binary lane (ADR-0025): non-JSON serializer output stored verbatim, byte-exact, no Base64 bloat. NULL when the payload is textual |
| `payload_format VARCHAR(64)` | Stable `EventSerializer.format()` id recorded at publish time; the dispatcher selects the deserializer by this value, which keeps rolling deploys and format migrations safe |
| `payload_class VARCHAR(512)` | Publish-time Java class FQN, recorded for diagnostics/auditing only. Never used to pick the deserialization target — that is always `EventHandler.payloadType()` (ADR-0003), so renaming or moving a DTO does not break stored events |
| `priority SMALLINT` | Signed (−32768..32767); positive = urgent, negative = background |
| `attempts INT` | Attempt counter including orphan recovery. Re-enable and replay reset it to zero |
| `status VARCHAR(16)` | `'PROCESSING'` is 10 characters, with margin |
| `disabled_at TIMESTAMPTZ` | Start of the current `DISABLED` period. Empty while `PENDING` or `PROCESSING`. [Automatic cleanup](CONFIGURATION.md#event-outboxerretention) uses this timestamp |
| `claimed_by VARCHAR(64)` | WorkerId format: `{hostname}-{pid}-{uuid8}` |
| `last_fail_reason TEXT` | Stack traces; the application trims to ~10 KB so rows do not bloat |
| `trace_context JSONB` | Flat string→string carrier written by the `OutboxTracer` producer span (ADR-0023): `{"traceparent": "00-...", "tracestate": "...", "baggage": "k1=v1,k2=v2"}`. Values are always plain strings (`FlatMapJson` rejects nested objects); the key set follows the configured propagator (`b3`, ...). For a [linked event](CONFIGURATION.md#per-event-tracing) with a nonempty carrier the engine adds `"event_outboxer.propagation": "link"` at publication (ADR-0023). The engine strips the marker before the carrier reaches a tracing adapter or the handler |
| `version BIGINT` | Optimistic locking (see ADR-0014); BIGINT for human-scale durability |

### CHECK `events_processing_has_claim`

Belt-and-suspenders: the DB refuses to create a PROCESSING row without
`claimed_by`/`claimed_at`. Protection against silent corruption caused by
code bugs.

### CHECK `events_payload_exactly_one`

The Java-side invariant of `SerializedPayload` (exactly one of text/bytes)
mirrored into the schema: a row carries its payload in exactly one lane.
Both-NULL and both-set inserts are rejected.

---

## Table `event_outboxer.workers`

```sql
CREATE TABLE IF NOT EXISTS event_outboxer.workers (
    worker_id       VARCHAR(64)  PRIMARY KEY,
    host            VARCHAR(256) NOT NULL,
    pid             INT,
    started_at      TIMESTAMPTZ  NOT NULL DEFAULT now(),
    last_heartbeat  TIMESTAMPTZ  NOT NULL DEFAULT now(),
    graceful_stop   BOOLEAN      NOT NULL DEFAULT FALSE,
    metadata        JSONB
);

-- Orphan detection: fast search for stale workers
CREATE INDEX IF NOT EXISTS idx_workers_heartbeat
    ON event_outboxer.workers (last_heartbeat)
    WHERE graceful_stop = FALSE;
```

The partial index covers workers with `graceful_stop = FALSE`. Recovery
also considers flagged workers immediately, regardless of heartbeat age,
in case a shutdown left claims behind.

See [ADR-0005](adr/0005-workers-heartbeat-table.md).

---

## Optional table `event_outboxer.event_archive`

Starter-managed Flyway always applies the `archive/` migrations.
`event-outboxer.storage.archive-enabled=true` enables writes. Applications
that manage their own schema need the archive migrations for archive
writes, lookups and replay.

```sql
CREATE TABLE IF NOT EXISTS event_outboxer.event_archive (
    id               UUID         PRIMARY KEY,
    event_type       VARCHAR(128) NOT NULL,
    payload          JSONB,                 -- text lane; NULL for binary payloads
    payload_binary   BYTEA,                 -- binary lane (ADR-0025, V007)
    payload_format   VARCHAR(64)  NOT NULL,
    payload_class    VARCHAR(512) NOT NULL,
    priority         SMALLINT     NOT NULL,
    attempts         INT          NOT NULL,
    created_at       TIMESTAMPTZ  NOT NULL,
    run_at           TIMESTAMPTZ  NOT NULL,
    last_fail_reason TEXT,
    trace_context    JSONB,
    archived_at      TIMESTAMPTZ  NOT NULL DEFAULT now(),
    archived_by      VARCHAR(64)  NOT NULL,
    dedup_key        VARCHAR(256),          -- audit copy (ADR-0033, V008); nullable, no index
    version          BIGINT,                -- last version in events (ADR-0033, V010)

    CONSTRAINT event_archive_payload_exactly_one
        CHECK ((payload IS NULL) <> (payload_binary IS NULL))
);

CREATE INDEX IF NOT EXISTS idx_archive_archived_at ON event_outboxer.event_archive (archived_at);
CREATE INDEX IF NOT EXISTS idx_archive_event_type_created_at
    ON event_outboxer.event_archive (event_type, created_at);
-- ADR-0033, V009: the access path of replayAllFromArchive — event_type leads, the
-- (archived_at, id) tail serves both the ORDER BY and the keyset cursor.
CREATE INDEX IF NOT EXISTS idx_archive_event_type_archived_at
    ON event_outboxer.event_archive (event_type, archived_at, id);
```

`status`, `claimed_by` and `claimed_at` belong to the live row.
The archive keeps `dedup_key` for audit and replay. Several rows can
share a key in either table. The archive also keeps `version` so a
replay can continue the sequence of claim versions for that id.

---

## Optional table `event_outboxer.entity_locks`

Backs the lease-based `PgLeaseEntityLocker`
(`event-outboxer.lock.type=postgres-lease`, ADR-0022). Applied only when the
application configures Flyway/Liquibase to include the `lock/`
location. Not needed for `lock.type=noop`, `redis`, or
`postgres-advisory`.

```sql
CREATE TABLE IF NOT EXISTS event_outboxer.entity_locks (
    lock_key     VARCHAR(512) PRIMARY KEY,
    owner_token  VARCHAR(64)  NOT NULL,
    owner_worker VARCHAR(64),
    acquired_at  TIMESTAMPTZ  NOT NULL,
    expires_at   TIMESTAMPTZ  NOT NULL,

    CONSTRAINT entity_locks_expiry_after_acquire CHECK (expires_at > acquired_at)
);
```

No secondary index: the PK serves both acquire and release, and the
table stays tiny (bounded by concurrently held leases plus leases
orphaned by crashes).

Field rationale:

- `lock_key` — the exact string from
  `EventHandler.extractLockKey(payload)` (adapter-validated to ≤ 512
  chars). No hashing — unlike the advisory locker's SHA-256 → bigint
  truncation, keys are exact and human-readable.
- `owner_token` — random UUID minted **per acquisition** (not per
  worker); release is a token-guarded compare-and-delete, so a
  zombie's late `close()` can never release its successor's lease.
- `owner_worker` — informational WorkerId (`claimed_by` format) for
  operator forensics; never used in predicates.
- `expires_at` — the crash-release mechanism. Computed and compared
  **exclusively with the database clock** (`now()`), like
  `workers.last_heartbeat` — application-JVM clock skew cannot extend
  or shorten exclusion.

### Acquire (single autocommit statement)

```sql
INSERT INTO event_outboxer.entity_locks AS l
       (lock_key, owner_token, owner_worker, acquired_at, expires_at)
VALUES ($1, $2, $3, now(), now() + make_interval(secs => $4))
ON CONFLICT (lock_key) DO UPDATE
   SET owner_token  = EXCLUDED.owner_token,
       owner_worker = EXCLUDED.owner_worker,
       acquired_at  = EXCLUDED.acquired_at,
       expires_at   = EXCLUDED.expires_at
   WHERE l.expires_at <= now()
RETURNING lock_key;
```

One row returned = acquired; zero rows = busy (`Optional.empty()` —
never an exception). The `ON CONFLICT` arm takes over expired leases
atomically; concurrent contenders resolve to exactly one winner via
speculative insertion + the EvalPlanQual re-check (verified
empirically on PG 15, including 32-thread stampedes). The connection
is borrowed from the pool **only for this statement** — the returned
`LockHandle` holds `(dataSource, key, token)`, never a `Connection`,
so no connection is pinned during the handler and the statement is
safe behind pgBouncer transaction/statement pooling.

Adapter-side requirements (load-bearing, see ADR-0022 §JDBC contract):
autocommit forced on the borrowed connection (a busy probe takes a
tuple lock that is held until the *transaction* ends — inside a
foreign transaction it would block other contenders and the holder's
release), isolation forced to `READ COMMITTED` with `SQLState 40001`
mapped to busy, `setQueryTimeout(~5s)` (bounds contention waits and
lease shortening; never `SET statement_timeout` — session-sticky under
transaction pooling).

### Release (token-guarded compare-and-delete)

```sql
DELETE FROM event_outboxer.entity_locks
WHERE lock_key = $1 AND owner_token = $2;
```

Runs on a fresh pool borrow (any physical connection — lock state is a
row, not session state). `1` = released; `0` = the lease already
expired and was taken over or swept — logged at debug, not an error
(same semantics as the Redis adapter's compare-and-delete Lua script).

### Sweep (cosmetic garbage collection)

```sql
DELETE FROM event_outboxer.entity_locks WHERE expires_at <= now();
```

Scheduled by the starter every 10 minutes. Correctness never depends
on it: expired rows are overwritten in place by the next acquirer; the
sweep only collects rows of keys that are never contended again. Safe
at any cadence.

### Admin query — live leases

```sql
SELECT lock_key, owner_worker, acquired_at, expires_at
FROM event_outboxer.entity_locks
WHERE expires_at > now()
ORDER BY acquired_at;
```

See [ADR-0022](adr/0022-lease-table-postgres-entity-locker.md) for the
full design: concurrency semantics, crash/zombie analysis, the
per-backend guarantee table, and the rollout path from the advisory
locker.

---

## Migrations (Flyway)

The library ships migrations as classpath resources, deliberately
**outside `db/migration/`** so the application's Flyway instance
(which scans that tree recursively) never sees them (ADR-0028):

```
event-outboxer-storage-postgres/src/main/resources/event-outboxer/migration/
├── core/
│   ├── V001__outbox_core.sql            ← events + workers + indexes
│   ├── V003__outbox_admin_index.sql     ← DISABLED-listing index (ADR-0019)
│   ├── V004__outbox_dedup_key.sql       ← dedup key column + sweep index (ADR-0021, ADR-0037)
│   ├── V006__outbox_payload_format.sql  ← dual payload lane + format (ADR-0025)
│   ├── V011__outbox_relay_search.sql    ← live relay search index (ADR-0040)
│   ├── V013__outbox_bulk_relay_search.sql ← live bulk copy index (ADR-0041)
│   ├── V015__outbox_disabled_at.sql     ← disabled timestamp and trigger (ADR-0019)
│   └── V016__outbox_disabled_retention_indexes.sql ← automatic cleanup indexes (ADR-0019)
└── archive/
    ├── V002__outbox_archive.sql         ← event_archive
    ├── V007__outbox_archive_payload_format.sql ← archive payload lanes (ADR-0025)
    ├── V008__outbox_archive_dedup_key.sql ← archived dedup key (ADR-0033)
    ├── V009__outbox_archive_replay_index.sql ← bulk-replay index (ADR-0033)
    ├── V010__outbox_archive_version.sql ← preserve claim versions on replay (ADR-0033)
    ├── V012__outbox_archive_relay.sql   ← archive relay index and receipts (ADR-0040)
    └── V014__outbox_relay_jobs.sql      ← archived bulk copy index and jobs (ADR-0041)

event-outboxer-lock-postgres-lease/src/main/resources/event-outboxer/migration/
└── lock/
    └── V005__outbox_entity_locks.sql    ← entity_locks (ADR-0022)
```

Version numbers form one shared sequence across the lanes. Each lane
touches only its own tables.

### Relay administration rollout

Starter-managed Flyway applies the following migrations even when
relay administration and archiving are disabled. The feature flags
control runtime access. If you manage the schema yourself, include
**both** locations or both [Liquibase changelogs](#liquibase) before
enabling the feature.

| SQL | Lane | Liquibase changeset | Adds |
|---|---|---|---|
| [V011](../event-outboxer-storage-postgres/src/main/resources/event-outboxer/migration/core/V011__outbox_relay_search.sql) | core | `outbox-core-011-relay-search` | `idx_events_relay_binding` |
| [V012](../event-outboxer-storage-postgres/src/main/resources/event-outboxer/migration/archive/V012__outbox_archive_relay.sql) | archive | `outbox-archive-012-relay` | `idx_archive_relay_binding`, `relay_requests` |
| [V013](../event-outboxer-storage-postgres/src/main/resources/event-outboxer/migration/core/V013__outbox_bulk_relay_search.sql) | core | `outbox-core-013-bulk-relay` | `idx_events_bulk_relay_binding` |
| [V014](../event-outboxer-storage-postgres/src/main/resources/event-outboxer/migration/archive/V014__outbox_relay_jobs.sql) | archive | `outbox-archive-014-bulk-relay` | `idx_archive_bulk_relay_binding`, `relay_jobs`, `relay_job_items` |

For a custom `storage.table-prefix`, adapt the table names in your DDL
including all three relay tables.

**All four scripts use ordinary index builds that can block writes**
to `events` and `event_archive`. Schedule a maintenance window or
precreate the four listed indexes with `CREATE INDEX CONCURRENTLY`
using your usual deployment procedure. Use the same names, schema,
expressions, column order and predicates as the linked migrations.
Verify the definitions and `pg_index.indisvalid` before running migrations.
`IF NOT EXISTS` skips a same-named index even if it is invalid.

Each of the two event tables has one partial index for
`outboxer-stream-relay` and another for `outboxer-stream-relay-bulk`.
Standard `jackson-json` envelopes with a string `binding` use a fixed-size
`md5` lookup key to bound index entry size. The query also checks the
full binding for exact equality. The remaining index columns are
`(status, created_at DESC, id DESC)` for live events and
`(archived_at DESC, id DESC)` for archived events. Other representations
use a null lookup key. The query merges this second range in cursor
order so the relay can decode those envelopes too. The indexes add
work on relay writes. Business fields inside `textPayload` are examined
in the relay only when filtering.

Each manual republish request records a unique `request_id`, a SHA-256 `fingerprint`
of the filter and selection, `created_at` and paired `source_ids` and
`event_ids` arrays. The receipt and all copies commit together. Receipts
survive removal of the source or copy. Each republish transaction can
delete up to 100 receipts older than seven days. If nobody republishes,
older receipts remain until the next request. Archive retention runs
independently.

For [bulk jobs](STREAM_RELAY_ADMIN.md#bulk-jobs), `relay_jobs` stores
the request UUID, **the original filter including its value**, the
scan boundary and cursor, rate, control version, counters and permit
usage. Restrict access to this data. A partial unique index on
`md5(binding)` reserves the binding while `finished_at` is null. A
digest collision can prevent a second job from starting. Due jobs
are polled with `FOR UPDATE SKIP LOCKED`.

Plan disk space for one `relay_job_items` row and its indexes per
selected message. The key is `(job_id, source_id)`. Each row records
the original archive timestamp, item status and, once queued, a unique
copy ID. A partial index tracks queued copies and acknowledged copies
still awaiting finalization. Workers can reconcile these rows without
scanning the entire selection. There is no payload snapshot or foreign key to either event
table. A job never pins an original against retention. The bulk
scheduler removes items in batches of up to 1,000 starting 168 hours
after a job finishes. Each batch commits separately. The worker checks
again after 100 ms while cleanup is making progress and after one minute
when idle. It deletes the parent after the items. Active
jobs stay in place, including those waiting for approval or paused.

### Disabled retention rollout

Apply **both core migrations** before running 0.12, even if automatic
cleanup is off. Live event reads now include `disabled_at`. The starter
applies both migrations on startup. If managing the schema yourself,
use the core Flyway location or [Liquibase changelog](#liquibase).

1. If `event-outboxer.retention.disabled-older-than` is set, remove it
   on **all** old instances first, including publish-only nodes.
   Restart them and wait for processes with the old policy to exit.
   Each engine reads the policy at startup. An older worker still deletes
   by `created_at` and cannot honour type overrides. Keep disabled cleanup
   off throughout a mixed deployment or rollback. Archive retention can
   continue.
2. [V015](../event-outboxer-storage-postgres/src/main/resources/event-outboxer/migration/core/V015__outbox_disabled_at.sql)
   (`outbox-core-015-disabled-at`) gives existing `DISABLED` rows a full
   recovery window from migration time. Their original failure times are
   unknown. Reapplying the script preserves recorded timestamps. A trigger
   records entry into `DISABLED` using the database clock and clears
   `disabled_at` on re-enable, including writes from older instances.
   Disabling leaves the scheduled `run_at` intact.
3. [V016](../event-outboxer-storage-postgres/src/main/resources/event-outboxer/migration/core/V016__outbox_disabled_retention_indexes.sql)
   (`outbox-core-016-disabled-retention-indexes`) adds partial indexes
   on `events` for `status = 'DISABLED'`. `idx_events_disabled_at` covers
   `(disabled_at, id)` and `idx_events_type_disabled_at` covers
   `(event_type, disabled_at, id)`. Plan for locks during the V015 backfill
   and blocked writes during the V016 index builds. If you run migrations
   in stages, you can build both indexes with `CREATE INDEX CONCURRENTLY`
   outside a transaction after V015 commits and before V016. Match the
   script exactly and verify the definitions and `pg_index.indisvalid`.
4. If `relay_job_items` exists and you use separate database roles,
   ensure the application role can read `event_id` and `status` on that
   table. Automatic cleanup checks for bulk copies awaiting an outcome.
   Core-only installations can run without the table.
5. Once all instances run 0.12, apply the same
   [retention settings](CONFIGURATION.md#event-outboxerretention) across
   the fleet. Each pass reads the PostgreSQL clock once for all disabled
   event types. Both timestamps come from the same clock, so a worker
   with a fast application clock cannot shorten a recovery window.

### Upgrading Flyway history from 0.10.0

**Existing Flyway installations need a one-time step before starting
0.11.0**, including installations with archiving disabled. V001–V009 now
tolerate repeated execution. The SQL files have new checksums even
though they produce the same schema. Flyway checks these before it runs
pending migrations. The starter never rewrites those checksums.

Skip this step for a fresh database. For Liquibase, use the updated
[changelogs](#liquibase) directly.

1. Pause archive replay and
   [disabled retention](#disabled-retention-rollout) if applicable.
   Stop migration jobs and prevent
   older instances from restarting during the upgrade. Save a copy of the
   history table, including the original checksums, for rollback.
2. Check the history below against the
   [manual upgrade script](../event-outboxer-storage-postgres/src/main/resources/event-outboxer/upgrade/0.11.0-flyway.sql).
   The default is `event_outboxer.flyway_schema_history`. If your history
   lives elsewhere, change the qualified table name in a copy of the
   script and in this query. The standard lane locations record bare
   filenames. For a custom location, verify any recorded path before
   matching it explicitly in the copy.

   ```sql
   SELECT version, script, checksum, type, success
   FROM event_outboxer.flyway_schema_history
   ORDER BY installed_rank;
   ```

3. Run the script once as the migration role against the intended database.
   From the repository root, with the PostgreSQL connection configured
   for `psql`, the default command is

   ```bash
   psql -X -v ON_ERROR_STOP=1 --single-transaction \
     -f event-outboxer-storage-postgres/src/main/resources/event-outboxer/upgrade/0.11.0-flyway.sql
   ```

   Only successful SQL rows matching the version, script and original
   checksum change. Expect nine updates with all three lanes, eight
   without the lease module, and fewer if some versions were baselined.
   A second run updates zero rows. The script is also packaged at
   `event-outboxer/upgrade/0.11.0-flyway.sql`, outside the migration locations.
4. Plan the [relay index builds](#relay-administration-rollout) and
   [disabled retention rollout](#disabled-retention-rollout) before
   starting the new migrator with validation enabled. The new migrations
   are V011, V013, V015 and V016 in core and V010, V012 and V014 in
   the archive lane.
   If validation still fails, inspect the unmatched migrations. The old
   unique index in V004 from 0.7.0 and earlier needs a separate transition
   ([ADR-0037](adr/0037-claim-time-dedup-coalescing.md)).
   Avoid a blanket repair of unrelated history entries.

### Rolling back to 0.10.0

Stop 0.11.0 migration jobs and keep
[disabled retention](#disabled-retention-rollout) off. Run the
[manual rollback script](../event-outboxer-storage-postgres/src/main/resources/event-outboxer/upgrade/0.11.0-flyway-rollback.sql)
before starting a 0.10.0 migrator. For a custom history table or recorded
script path, use the same adjustments as for the upgrade script.

```bash
psql -X -v ON_ERROR_STOP=1 --single-transaction \
  -f event-outboxer-storage-postgres/src/main/resources/event-outboxer/upgrade/0.11.0-flyway-rollback.sql
```

The script restores the 0.10.0 checksums for matching V001–V009 entries.
A second run updates zero rows. The applied V010–V016 changes and their
history entries are preserved. The starter's default Flyway validation
ignores these as [future migrations](https://documentation.red-gate.com/fd/flyway-ignore-migration-patterns-setting-277579002.html).
Before upgrading to 0.11.0 again, rerun the manual upgrade script.

### Reapplying the SQL

Run the selected lanes in version order. Core and lease migrations create
a missing schema. A role owning an existing schema can run them without
database-level `CREATE`. Tables, indexes and added columns use existence
guards. V006 and V007 check each constraint on its own table
and fill only missing format ids. Reapplying the scripts preserves existing
data, including binary payloads, claim versions and active leases. The
guards assume compatible objects. They cannot correct an incompatible
column or index with the same name. The usual history checks still keep
startup from repeating DDL on every deployment.

### Upgrading an archive to 0.11

1. Pause single and bulk replays. For Flyway, complete the
   [history upgrade](#upgrading-flyway-history-from-0100) first. Apply V010
   before the first 0.11 archive operation. Starter-managed Flyway
   applies it on startup.
   For Liquibase, include `outbox-archive-010-version` from the archive
   changelog. Existing rows keep `NULL` and 0.10 writers can still
   insert rows without specifying a version.
2. Finish the rolling restart of **all** 0.10 JVMs. Drain or stop
   every attempt started during the mixed deployment, including those
   running on 0.11. A 0.10 worker could have archived one of those
   events without recording its version.
3. Resume replay. The first replay of a row with an unknown version
   starts at zero. No migration can recover the original value, so a
   surviving old attempt could otherwise match the new claim. All
   subsequent archives made by 0.11 record the version.

If you roll back to 0.10, pause replay again. That release resets
versions on replay even for rows written by 0.11. Leave the nullable
column in place and repeat the drain before resuming replay on 0.11.

### Starter-managed instance (default)

With `flyway-core` + `flyway-database-postgresql` on the classpath and
`event-outboxer.storage.type=postgres`, the Spring Boot starter runs a
**dedicated Flyway instance** for the outbox schema during context
refresh — nothing to list in `spring.flyway.locations`:

- locations are fixed: core + archive always, lock whenever
  `event-outboxer-lock-postgres-lease` is on the classpath;
- `schemas` = `event-outboxer.storage.schema`: the schema is created
  when missing and stores the outbox history table. Its name is
  `flyway_schema_history` by default and can be set with
  [`event-outboxer.flyway.table`](CONFIGURATION.md#event-outboxerflyway);
- `outOfOrder` is on, so adopting a lane later (adding the lease module
  after core migrations already ran) applies cleanly;
- it connects through the outbox `DataSource` (ADR-0024 resolution),
  or through a dedicated connection when `event-outboxer.flyway.url`
  (+ `user` / `password`) is set — e.g. a role that owns DDL while the
  application role does not;
- the `${eventOutboxerSchema}` placeholder is set automatically.

```yaml
event-outboxer:
  storage:
    type: postgres
  flyway:
    enabled: true                     # default; false = you apply the SQL yourself
    # url: jdbc:postgresql://db:5432/orders   # optional dedicated DDL connection
    # user: outbox_migrator
    # password: ${OUTBOX_MIGRATOR_PASSWORD}
```

Upgrading an installation that applied the outbox migrations through
the application's instance (≤ 0.4.0) is a one-time baseline — see the
CHANGELOG upgrade notes; the starter rethrows a `relation already
exists` failure with the recipe.

### Applying the SQL yourself

Set `event-outboxer.flyway.enabled: false` and point your own Flyway at
the new locations (the starter still feeds the placeholder into the
application instance):

```yaml
event-outboxer:
  flyway:
    enabled: false

spring:
  flyway:
    locations:
      - classpath:db/migration                          # application migrations
      - classpath:event-outboxer/migration/core         # required
      - classpath:event-outboxer/migration/archive      # required for archive or relay administration
      - classpath:event-outboxer/migration/lock         # only with lock.type=postgres-lease
```

The library's versions then share the application's sequence — make
sure your own migrations do not reuse `V001…V016`, and expect an
out-of-order validation failure when adopting a lane after later core
migrations unless `spring.flyway.out-of-order=true`.

### Configurable schema name

The migration SQL uses the Flyway placeholder `${eventOutboxerSchema}`
for the schema; the Spring Boot starter auto-wires it from
`event-outboxer.storage.schema` (default: `event_outboxer` — specific to avoid
clashing with other libraries or application tables). Change the schema
in one place and both the SQL migrations AND the adapter's runtime
queries pick it up:

```yaml
event-outboxer:
  storage:
    schema: my_custom_schema   # or leave unset for event_outboxer
```

Plain-Java users (running Flyway directly, not through the starter)
pass the placeholder themselves:

```java
Flyway.configure()
    .dataSource(dataSource)
    .locations(
        "classpath:event-outboxer/migration/core",
        "classpath:event-outboxer/migration/archive")
    .placeholders(Map.of("eventOutboxerSchema", "event_outboxer"))
    .load()
    .migrate();
```

### Liquibase

A Liquibase changelog that reuses the same SQL files is shipped on
the classpath of `event-outboxer-storage-postgres` (core/archive) and
`event-outboxer-lock-postgres-lease` (lock):

- `classpath:db/changelog/outbox/core/changelog.xml` — core schema.
- `classpath:db/changelog/outbox/archive/changelog.xml` — optional
  archive table, relay request receipts and bulk jobs (ADR-0008, ADR-0040, ADR-0041).
- `classpath:db/changelog/outbox/lock/changelog.xml` — optional
  entity_locks table (see ADR-0022).

The changelogs accept the exact Liquibase checksum versions 8 and 9 of
the original 0.10.0 changesets. Existing entries stay in place. Leave
validation enabled. The changelogs pass SQL files with PostgreSQL
`DO` blocks and the V015 trigger function to the driver intact.

Wire it through the Spring Boot starter:

```yaml
spring:
  liquibase:
    change-log: classpath:db/changelog/outbox/core/changelog.xml
```

The starter auto-feeds `event-outboxer.storage.schema` into the
`eventOutboxerSchema` Liquibase parameter via an
`EnvironmentPostProcessor`
(`OutboxLiquibaseParameterEnvironmentPostProcessor`); user-supplied
`spring.liquibase.parameters.*` entries win on conflict.

Plain-Java Liquibase users pass the parameter themselves:

```java
Liquibase liquibase = new Liquibase(
    "db/changelog/outbox/core/changelog.xml",
    new ClassLoaderResourceAccessor(),
    new JdbcConnection(connection));
liquibase.setChangeLogParameter("eventOutboxerSchema", "event_outboxer");
liquibase.update(new Contexts());
```

---

## Key queries

The adapter does not spell a column list out per statement. The nine
columns set at publish and never updated — `id, event_type, payload,
payload_binary, payload_format, payload_class, priority, trace_context,
dedup_key` — are one constant (`EventRows.IMMUTABLE_COLUMNS`, internal)
that the insert, the lookups, all archive copies, the claim's
`RETURNING` and the replay are built from, in `PostgresEventStore` and
`PostgresOutboxAdmin` alike; the lifecycle columns (`status`, `attempts`,
`run_at`, …) are named per statement because each statement treats them
differently. The listings below show the expanded form.

### Insert (keyed or not)

```sql
INSERT INTO event_outboxer.events (id, event_type, payload, payload_binary, payload_format,
                                   payload_class, priority, trace_context, dedup_key,
                                   status, created_at, run_at)
VALUES (:id, :type, :payload::jsonb, :payload_binary, :payload_format, :payload_class, :priority,
        :trace::jsonb, :dedup_key, 'PENDING', now(), :run_at);

-- Exactly one of :payload / :payload_binary is non-NULL (SerializedPayload lane, ADR-0025).
```

Unconditional, keyed or not (ADR-0037): duplicates of a
`(event_type, dedup_key)` are collapsed by the claim below, never by
the insert. Publishers of one key therefore never wait on each other,
and `publish` always returns the id of the row it wrote. (Until
ADR-0037 the insert carried `ON CONFLICT ... DO NOTHING` against the
V004 partial unique index and pinned the coalesced-into row with
`SELECT ... FOR UPDATE`; that mechanism collided with every return of a
PROCESSING event to PENDING once a twin existed — see ADR-0037.)

### Claim (hot path) with the dedup sweep

One atomic statement locks the batch, sweeps duplicates, claims the
representatives and returns them in the requested order.

```sql
WITH picked AS (                                  -- the batch, locked
    SELECT id, dedup_key, priority, run_at
    FROM event_outboxer.events
    WHERE event_type = :event_type
      AND status     = 'PENDING'
      AND run_at    <= now()
    ORDER BY priority DESC, run_at
    LIMIT :limit
    FOR UPDATE SKIP LOCKED
), keep AS (                                      -- one representative per key
    SELECT DISTINCT ON (dedup_key) id, dedup_key
    FROM picked
    WHERE dedup_key IS NOT NULL
    ORDER BY dedup_key, priority DESC, run_at, id
), dup AS (                                       -- its due duplicates, in and beyond the batch
    SELECT d.id
    FROM event_outboxer.events d
    JOIN keep k ON d.dedup_key = k.dedup_key
    WHERE d.event_type = :event_type
      AND d.status     = 'PENDING'
      AND d.run_at    <= now()
      AND d.id <> k.id
    LIMIT 1000                                    -- CLAIM_DEDUP_SWEEP_CAP
    FOR UPDATE OF d SKIP LOCKED
), gone AS (                                      -- swept: deleted, or archived first
    DELETE FROM event_outboxer.events e USING dup WHERE e.id = dup.id
    RETURNING e.id, e.dedup_key, e.trace_context
    -- archive-enabled: RETURNING the archive copy including e.version with
    -- 'coalesced at claim' AS last_fail_reason, and an `archived AS (INSERT INTO
    -- event_archive (...) SELECT ..., now(), :worker_id FROM gone)`
), swept AS (                                     -- swept rows aggregated once per key
    SELECT dedup_key,
           array_agg(id ORDER BY id)                  AS ids,
           array_agg(trace_context::text ORDER BY id) AS contexts
    FROM gone GROUP BY dedup_key
), claimed AS (
    UPDATE event_outboxer.events e
    SET status      = 'PROCESSING',
        claimed_by  = :worker_id,
        claimed_at  = now(),
        version     = version + 1
    FROM picked
    WHERE e.id = picked.id
      AND (picked.dedup_key IS NULL OR picked.id IN (SELECT id FROM keep))
    RETURNING
        e.id, e.event_type, e.payload, e.payload_binary, e.payload_format,
        e.payload_class, e.priority, e.trace_context, e.dedup_key,
        e.attempts, e.created_at, e.run_at, e.claimed_at, e.version
)
SELECT c.*, s.ids AS coalesced_ids, s.contexts AS coalesced_contexts
FROM claimed c LEFT JOIN swept s ON s.dedup_key = c.dedup_key
ORDER BY c.priority DESC, c.run_at;
```

Optimizations and semantics:
- `FOR UPDATE SKIP LOCKED` — concurrent workers do not block each other,
  in `picked` and in `dup` alike: a duplicate another claim holds is
  skipped, never waited on, so two claims cannot deadlock on each
  other's rows.
- The partial index `idx_events_ready` makes the seek instant;
  `ix_events_pending_dedup_key` makes the sweep one probe per distinct
  key of the batch. Without a key in the batch `keep`, `dup` and `gone`
  are empty and cost nothing measurable.
- `DISTINCT ON` lives in `keep`, not in `picked`: PostgreSQL forbids a
  locking clause together with `DISTINCT`, so the representative is
  elected over the rows `picked` already locked. It is the best row of
  its key by the claim's own order.
- `claimed` updates only keyless rows and the ids elected in `keep`.
  `gone` deletes only duplicates. These sets are disjoint.
- The final `ORDER BY` sorts the returned batch by priority descending
  and then by earliest `run_at`. PostgreSQL can change the order in
  `UPDATE … RETURNING`. Parallel handlers may finish in any order.
- Only committed rows are visible to `dup`, and the sweep precedes the
  handler: every swept publish had committed before the
  representative's handler starts — the ADR-0021 visibility guarantee,
  now without a publisher-side pin. Rows with a future `run_at` are
  never swept; a deferred twin is a separate intent.
- `swept` aggregates the swept rows once per key and the two array
  columns carry them per representative, so the dispatcher can fire
  `onEventCoalesced` and link the consumer span to each swept publish.
  (Correlated `array_agg` subqueries in `RETURNING` ran once per
  returned row and cost ~1.6 ms on a 50-row claim; measured and
  replaced.)
- The sweep removes up to 1,000 duplicates in total per claim. Any
  excess stays `PENDING` for later claims, even within `picked`.
  Each swept id appears once in its representative's `coalesced()`.
- One round trip instead of SELECT-then-UPDATE.

### Heartbeat (O(1))

```sql
UPDATE event_outboxer.workers
SET last_heartbeat = now()
WHERE worker_id = :worker_id;
```

One row, regardless of in-flight event count.

### Orphan recovery

Use the **same `ConnectionSupplier` instance**, schema and prefix for
`PostgresEventStore` and `PostgresWorkerRegistry`. The starter does so by
default. Each tick of `OrphanRecoveryTask` then runs a single PostgreSQL
statement on the database clock.

1. Lock up to `reclaim-batch-size` workers with an expired heartbeat or
   `graceful_stop`, skipping locked workers. Remove these owners and
   return their available `PROCESSING` rows to `PENDING` in the same
   transaction. A concurrent heartbeat that holds a worker lock wins
   this pass.
2. In the same statement snapshot, select up to `reclaim-batch-size`
   claims whose `claimed_at` is older than `dead-threshold` and whose
   owner row is absent. This also runs when the first set is empty.
   The age is measured from the claim. PostgreSQL has no timestamp for
   the disappearance of a worker. For example, an uncommitted claim can
   become visible after a peer has already removed its owner.
3. Both paths use `FOR UPDATE SKIP LOCKED` on events and verify id,
   version, owner and status before changing the row. They reset
   `run_at` to database time, increment `version` and `attempts`, clear
   the claim and record the reason. A skipped row with no worker can
   be reclaimed on a later pass.

The snapshot cannot see a registration committed after the statement
started. Handlers must tolerate redelivery. A different supplier, prefix
or custom registry uses the portable `findDead`, `reclaimOrphans`,
`removeDead` flow. Only co-located adapters can infer a missing owner
from the PostgreSQL workers table.

### Shutdown release

After draining handlers, the engine stops maintenance, runs
`releaseClaimed`, flags `graceful_stop` and deregisters only if
release succeeded. A peer can recover remaining claims from the
flagged or expired worker. If cleanup exceeds `shutdown-timeout`,
the engine interrupts the cleanup thread and returns. Configure pool
acquisition and driver timeouts too. A blocked JDBC call may outlive
the interrupt, and the engine rejects restart while any previous
poller, maintenance task or storage cleanup is still running.

```sql
-- releaseClaimed: bulk return of everything this worker still holds.
-- No attempts increment: queued-but-never-started events never ran.
UPDATE event_outboxer.events
SET status           = 'PENDING',
    claimed_by       = NULL,
    claimed_at       = NULL,
    version          = version + 1,
    last_fail_reason = 'released: worker shutdown',
    run_at           = :now
WHERE claimed_by = :worker_id
  AND status     = 'PROCESSING';
```

### Stale-claim sweep (last line of defence)

The engine only sweeps abandoned claims of its **own** worker.
`PostgresLocalClaimRecovery` reads a bounded batch ordered by
`claimed_at, id`, excluding queued and running ids. It uses
`FOR UPDATE SKIP LOCKED` so a locked event cannot monopolize the batch.
The first statement completes before the engine reserves eligible
attempts in memory. A second statement joins the reserved id/version
pairs using `unnest`, checks worker, status and age again and skips
locked rows. A successful transition increments both attempts and
version. This uses the partial indexes from V001.

The legacy `EventStore.sweepStale` method still permits a global
age-based sweep for direct callers. The engine never invokes it.

### Force reclaim (stuck-handler watchdog)

```sql
UPDATE event_outboxer.events
SET status           = 'PENDING',
    attempts         = attempts + 1,
    last_fail_reason = 'stuck: ' || :reason,
    claimed_by       = NULL,
    claimed_at       = NULL,
    version          = version + 1
WHERE id          = :event_id
  AND claimed_by  = :worker_id
  AND version     = :claimed_version
  AND status      = 'PROCESSING'
RETURNING id;
```

The version check prevents a race: if the handler suddenly woke up and
finalized first, the `version` has already been incremented, and the
force-reclaim does not apply.

### Release (contention / backpressure, no attempts bump)

Used when the engine could not run the handler at all: the entity lock
was busy or errored, the handler executor rejected the dispatch, the
event type has no registered handler (`unknown-handler-policy=SKIP`),
or a finalize call failed transiently. Identical to `markForRetry`
except `attempts` stays untouched — contention and backpressure must
not push an event toward `DISABLED`.

```sql
UPDATE event_outboxer.events
SET status           = 'PENDING',
    claimed_by       = NULL,
    claimed_at       = NULL,
    version          = version + 1,
    last_fail_reason = :reason,
    run_at           = :run_at
WHERE id          = :event_id
  AND version     = :claimed_version
  AND claimed_by  = :worker_id
  AND status      = 'PROCESSING';
```

### Mark processed (success, DELETE)

```sql
DELETE FROM event_outboxer.events
WHERE id = :event_id
  AND version = :claimed_version
  AND claimed_by = :worker_id
  AND status = 'PROCESSING';
```

### Mark processed with archive

One atomic CTE — the guarded `DELETE ... RETURNING` feeds the archive
`INSERT`, so there is no window in which a concurrent version bump
could leave an orphan archive row (which would block every future
`markProcessed` of the same event on the archive PK):

```sql
WITH del AS (
    DELETE FROM event_outboxer.events
    WHERE id = :event_id
      AND version = :claimed_version
      AND claimed_by = :worker_id
      AND status = 'PROCESSING'
    RETURNING id, event_type, payload, payload_binary, payload_format,
              payload_class, priority, trace_context, dedup_key,
              attempts, created_at, run_at, version, last_fail_reason
)
INSERT INTO event_outboxer.event_archive (
    id, event_type, payload, payload_binary, payload_format,
    payload_class, priority, trace_context, dedup_key,
    attempts, created_at, run_at, version, last_fail_reason, archived_at, archived_by
)
SELECT id, event_type, payload, payload_binary, payload_format,
       payload_class, priority, trace_context, dedup_key,
       attempts, created_at, run_at, version, last_fail_reason, now(), :worker_id
FROM del;
```

### Replay from archive (ADR-0033)

PostgreSQL excludes `outboxer-stream-relay-bulk` from generic replay
and re-enable operations. A [bulk job](adr/0041-rate-limited-relay-jobs.md)
controls these copies.

The reverse move — `OutboxAdmin.replayFromArchive` /
`replayAllFromArchive` — is also one atomic CTE, but **insert-first**:
the archive `DELETE` consumes the ids the hot-table `INSERT` actually
returned, so a row that does not move never loses its audit record.

```sql
WITH src AS MATERIALIZED (
    SELECT id, event_type, payload, payload_binary, payload_format,
           payload_class, priority, trace_context, dedup_key,
           archived_at, version
    FROM event_outboxer.event_archive
    WHERE id = :event_id AND event_type <> 'outboxer-stream-relay-bulk'
    -- bulk variant instead:
    --   WHERE event_type = :type AND event_type <> 'outboxer-stream-relay-bulk'
    --     [AND archived_at > :archived_after] [AND archived_at < :archived_before]
    --     [AND (archived_at, id) > (:cursor_archived_at, :cursor_id)]
    --   ORDER BY archived_at, id LIMIT :limit
    FOR UPDATE
), blocked AS (
    SELECT s.id FROM src s
    WHERE EXISTS (SELECT 1 FROM event_outboxer.events e WHERE e.id = s.id)
), ins AS (
    INSERT INTO event_outboxer.events (
        id, event_type, payload, payload_binary, payload_format,
        payload_class, priority, trace_context, dedup_key,
        attempts, status, created_at, run_at, last_fail_reason, version
    )
    SELECT id, event_type, payload, payload_binary, payload_format,
           payload_class, priority, trace_context, dedup_key,
           0, 'PENDING', now(), now(), 'replayed from archive', COALESCE(version + 1, 0)
    FROM src
    WHERE id NOT IN (SELECT id FROM blocked)
    RETURNING id
), del AS (
    DELETE FROM event_outboxer.event_archive a USING ins WHERE a.id = ins.id
    RETURNING a.id
)
SELECT (SELECT count(*) FROM src)     AS found,
       (SELECT count(*) FROM ins)     AS inserted,
       (SELECT count(*) FROM blocked) AS id_in_use,
       (SELECT archived_at FROM src ORDER BY archived_at DESC, id DESC LIMIT 1)
                                      AS cursor_archived_at,
       (SELECT id FROM src ORDER BY archived_at DESC, id DESC LIMIT 1) AS cursor_id;
```

Semantics:

- **Insert-first atomicity.** `del` deletes only ids present in
  `ins`'s `RETURNING`; a row the INSERT skipped is never deleted — the
  archive keeps the audit record structurally, not by ordering luck.
- **A dedup key never blocks a replay** (ADR-0037): the row inserts
  plainly next to a live `PENDING` twin, and the next claim collapses
  the two — with archiving on, the swept one returns to the archive
  marked `coalesced at claim`.
- **An id already live is skipped, not fatal.** A primary-key
  collision — the application re-published the archived event's
  explicit UUID — would abort the entire statement. In a bulk batch
  that means replaying none of the window, forever, since the window
  is deterministic. The `blocked` anti-join excludes those ids before
  the INSERT: `id_in_use` counts them, the archive row stays, and the
  rest of the batch proceeds. A publish of the same id concurrent with
  this statement still raises.
- **`src` locks the archive rows** before inserting. Concurrent replay
  or purge cannot remove and replace a selected row during the move.
  Waiting for a row lock keeps the cursor from skipping a row if its
  owner rolls back. `MATERIALIZED` gives the cursor and the insert
  the same batch.
- **The cursor ends the sweep.** `cursor_archived_at`/`cursor_id` carry
  the last row the batch *considered*, whatever its verdict, so a
  caller looping on it walks past rows that stayed archived instead of
  re-finding them. Keyset on the pair: rows can share an `archived_at`,
  and a timestamp-only cursor would skip whichever tied row the
  previous `LIMIT` cut off.
- **Duplicate keys within one bulk batch** all replay. A claim can
  then coalesce them up to the sweep cap (ADR-0037).
- **Replay advances the version.** A row archived at version 3 returns
  to `PENDING` at 4 and its next claim receives 5. A late finalize
  from the same worker holding version 1 or 3 fails. For legacy rows
  with `NULL`, see [Upgrading an archive to 0.11](#upgrading-an-archive-to-011).
- **A fresh retry budget** starts at `attempts=0`. Both timestamps
  `created_at` and `run_at` become `now()`, and `last_fail_reason`
  becomes `'replayed from archive'`. Payload lanes, `priority`,
  `trace_context` and `dedup_key` are copied verbatim.
- **The bulk `WHERE` is served by `idx_archive_event_type_archived_at`
  (V009)** — `event_type` leading, `(archived_at, id)` following, so
  both the `ORDER BY` and the keyset predicate resolve inside the
  index and a batch stays O(`limit`). The V002 indexes cannot serve
  it: one lacks the leading `event_type`, the other is ordered by
  `created_at`.
- **An impossible window is rejected, not answered.** Both bounds are
  exclusive, so an `archived_after` that is not strictly below
  `archived_before` matches nothing by construction;
  `replayAllFromArchive` throws `IllegalArgumentException` rather than
  returning zeros an operator would read as "already replayed".
- **Creation time resets on replay.** `purgeDisabled`, `reenableAll` and
  `findByStatus` use `created_at`, so a replay appears among recent
  events. Its `disabled_at` starts empty. If it later reaches `DISABLED`,
  automatic cleanup gives it the full recovery window.

### Batch finalize (group commit, ADR-0014 batch form)

The engine batches concurrent `markProcessed` / `markForRetry` calls
into one multi-row statement per flush (group commit — the batch forms
while the previous statement is in flight; on by default via
`event-outboxer.dispatcher.finalize-batching`). Every row keeps its own
optimistic-locking guard; `RETURNING id` reports the per-row verdicts —
an id missing from the result lost the at-least-once race exactly like
a single-row call returning `false`. Batches of size 1 fall back to the
single-row statements above.

```sql
-- markProcessedAll (no archive)
DELETE FROM event_outboxer.events e
USING (VALUES (:id1::uuid, :ver1::bigint), (:id2, :ver2) /* , ... */)
      AS k(id, ver)
WHERE e.id = k.id
  AND e.version = k.ver
  AND e.claimed_by = :worker_id
  AND e.status = 'PROCESSING'
RETURNING e.id;

-- markForRetryAll (per-row reason and run_at)
UPDATE event_outboxer.events e
SET status           = 'PENDING',
    claimed_by       = NULL,
    claimed_at       = NULL,
    attempts         = attempts + 1,
    version          = version + 1,
    last_fail_reason = k.reason,
    run_at           = k.run_at
FROM (VALUES (:id1::uuid, :ver1::bigint, :reason1::text, :run_at1::timestamptz)
      /* , ... */) AS k(id, ver, reason, run_at)
WHERE e.id = k.id
  AND e.version = k.ver
  AND e.claimed_by = :worker_id
  AND e.status = 'PROCESSING'
RETURNING e.id;
```

The archive-mode `markProcessedAll` uses the same atomic CTE shape as
the single-row variant (guarded multi-row `DELETE ... RETURNING`
feeding the archive `INSERT ... RETURNING id`), preserving the
no-orphan-archive-row guarantee.

### Metrics snapshot (cached in the adapter)

```sql
SELECT
    event_type,
    status,
    count(*) as cnt,
    min(created_at) FILTER (WHERE status = 'PENDING') as oldest_pending_created,
    min(run_at) FILTER (WHERE status = 'PENDING') as oldest_pending_run_at
FROM event_outboxer.events
GROUP BY event_type, status;
```

The adapter does not cache the result itself — it delegates to a
`MetricsSnapshotCache` SPI (see §Pluggable metrics cache). The default
cache is per-JVM with `TTL=30s`, configured via
`event-outboxer.storage.metrics-cache-ttl`.

### Pluggable metrics cache

`EventStore.metricsSnapshot()` is the only query that feeds
`/actuator/health/outbox`. On a fleet of 10 pods each pod's local cache
refreshes on its own rhythm, so two scrapes seconds apart can return
different `totalPending` / `oldestPendingRunAt` values depending on
which replica the load balancer picks. Switch the cache to a shared
backend to make every pod return the same snapshot inside a TTL
window.

The cache is selected by `event-outboxer.cache.type`:

| Value    | Behaviour                                                                                                 |
|----------|-----------------------------------------------------------------------------------------------------------|
| `memory` | Default. Per-JVM `AtomicReference` with `TTL` from `event-outboxer.storage.metrics-cache-ttl`. Matches pre-SPI behaviour. |
| `noop`   | No caching. Each `metricsSnapshot()` call hits the database. Simplest for tests; costly at scale.         |
| `redis`  | Redis/KeyDB-backed (requires the `event-outboxer-cache-redis` module and a `StatefulRedisConnection` — starter-managed via `event-outboxer.redis.*` or a user bean, ADR-0027). |

#### Redis cache

```xml
<dependency>
    <groupId>io.github.bams22</groupId>
    <artifactId>event-outboxer-cache-redis</artifactId>
</dependency>
```

```yaml
outbox:
  cache:
    type: redis
    redis:
      key-prefix: "outbox:metrics:"   # optional; default shown
  storage:
    metrics-cache-ttl: 30s             # becomes the Redis key PX expire
```

Point `event-outboxer.redis.uri` (or `.host`) at your Redis and the
starter creates the Lettuce connection itself (ADR-0027), shared with
the Redis entity locker; or supply your own
`StatefulRedisConnection<String, String>` `@Bean` (it wins and makes
the properties inert). Either way the starter wires
`LettuceMetricsSnapshotCache` against the resolved connection. A Redis
outage at runtime is
fail-safe: errors are logged and treated as cache miss, so the health
probe keeps working (each pod just falls back to its own database
query).

#### Bring your own impl

```java
@Bean
public MetricsSnapshotCache myCache(SomeOtherStore store) {
    return new MetricsSnapshotCache() {
        public Optional<OutboxMetricsSnapshot> get() { ... }
        public void put(OutboxMetricsSnapshot s)    { ... }
        public void invalidate()                    { ... }
    };
}
```

Any user-defined `@Bean MetricsSnapshotCache` wins over the autowired
default regardless of `event-outboxer.cache.type`.

---

## Operational recommendations

### Table size

`event_outboxer.events` must not grow unbounded:
- Successful events are deleted (or moved to the archive; see ADR-0008).
- `DISABLED` events stay until re-enabled or purged. Use
  [per-type retention](CONFIGURATION.md#event-outboxerretention) to
  bound the time failed events accumulate.
- PENDING + PROCESSING is the live backlog and should be bounded.

If the table keeps growing, check whether DISABLED is accumulating
(bug-induced) or PROCESSING contains stuck handlers that the watchdog is
not picking up.

### Vacuum / Autovacuum

An active table with frequent UPDATEs requires aggressive autovacuum. Table
level settings:

```sql
ALTER TABLE event_outboxer.events SET (
    autovacuum_vacuum_scale_factor = 0.05,   -- vacuum at 5% dead tuples
    autovacuum_analyze_scale_factor = 0.02,
    autovacuum_vacuum_cost_delay = 0         -- aggressive
);
```

`event_outboxer.entity_locks` (when present) also churns dead tuples on
hot lock keys (UPDATE on takeover, DELETE on release), but the table
is tiny — default autovacuum settings suffice.

### Monitoring

Metrics are emitted through the Micrometer adapter with the prefix
`event_outboxer` (configurable via `event-outboxer.metrics.prefix`). See
[docs/OBSERVABILITY.md §Micrometer metrics reference](OBSERVABILITY.md#micrometer-metrics-reference)
for the full table of counter / timer / summary names with their tags,
firing conditions and interpretation.

### Admin queries

```sql
-- Top event types by backlog
SELECT event_type, count(*)
FROM event_outboxer.events
WHERE status = 'PENDING'
GROUP BY event_type
ORDER BY count DESC;

-- Oldest PENDING
SELECT id, event_type, created_at, run_at, attempts
FROM event_outboxer.events
WHERE status = 'PENDING'
ORDER BY run_at
LIMIT 20;

-- Live workers
SELECT worker_id, host, started_at, last_heartbeat, metadata
FROM event_outboxer.workers
WHERE last_heartbeat > now() - interval '2 minutes'
ORDER BY host;

-- Workers with in-flight events
SELECT w.worker_id, w.host, count(e.id) as in_flight
FROM event_outboxer.workers w
LEFT JOIN event_outboxer.events e
    ON e.claimed_by = w.worker_id AND e.status = 'PROCESSING'
GROUP BY w.worker_id, w.host;

```

### Admin API (preferred over raw SQL)

Investigating and reviving `DISABLED` events, archive lookups,
retention purges and replays no longer require hand-written SQL: the
`OutboxAdmin` SPI port (ADR-0019) exposes `findByStatus` (keyset
pagination), `findInArchive`, `findArchived`, `reenable` / `reenableAll` (back to
`PENDING` with a fresh attempts budget and a correct `version` bump),
`purgeDisabled`, `purgeArchive` and `replayFromArchive` /
`replayAllFromArchive` (archived events back into the hot table for
re-execution, ADR-0033 — see [Replay from
archive](#replay-from-archive-adr-0033) above). Consume it as a Spring
bean or use the [admin endpoints](CONFIGURATION.md#event-outboxeradminrest-and-the-admin-modules).
The [admin UI](modules/event-outboxer-admin-ui.md) and
[REST API](modules/event-outboxer-admin-rest.md) support browsing the
archive in descending `(archived_at, id)` order. PostgreSQL can read
existing archive rows even when `storage.archive-enabled=false` stops
new archive writes. Include the archive table when managing the schema
yourself and using archive operations.

`reenableAll` and `purgeDisabled` apply their manual time filters to
`created_at`. Scheduled cleanup uses `DisabledRetention.purgeExpiredDisabled`
with a per-type cutoff on `disabled_at`. It leaves [bulk relay copies](STREAM_RELAY_ADMIN.md#read-the-result)
in place while their job item is `QUEUED` so the worker can record
the outcome before the row disappears.

These operations and `purgeArchive` lock a bounded batch
with `FOR UPDATE SKIP LOCKED`. A row another transaction is reviving
or replaying stays out of that batch. The update and delete on the live
table also require `status = 'DISABLED'`. A short batch can therefore
leave locked candidates for a later pass.

The admin shares the `MetricsSnapshotCache` with the event store and
invalidates it after every mutation that changed rows, so a re-enable,
purge or replay is visible in `metricsSnapshot()` (backlog gauges,
health) on the next read rather than after `metrics-cache-ttl`.
`purgeArchive` is the exception: the snapshot does not cover the archive.

Three qualifications belong next to that promise:

- **Reach.** The default cache is per-JVM, so the invalidation refreshes
  only the replica that served the admin call; the other pods keep their
  own snapshot for up to the TTL. `event-outboxer.cache.type=redis` puts
  every pod on one entry and makes it fleet-wide.
- **Ordering.** Dropping the entry is not enough on its own — a scrape
  whose aggregate was already running could store its pre-mutation counts
  right afterwards. `MetricsSnapshotCache.put` therefore refuses a
  snapshot whose `takenAt` predates the last invalidation. Inside a caller
  transaction the changed rows become visible at commit, so the Spring
  Boot starter defers the invalidation to after-commit for the admin bean
  it wires; a rollback drops it.
- **Scope.** This is behaviour of the PostgreSQL adapter pair, not of the
  `OutboxAdmin` port: no other implementation is required to invalidate
  anything, and the in-memory admin used by the starter test configuration
  does not.

Migration `V003__outbox_admin_index.sql` backs manual `DISABLED`
listing, re-enable and purge with the following partial index.

```sql
CREATE INDEX IF NOT EXISTS idx_events_disabled_created_at
    ON event_outboxer.events (created_at, id)
    WHERE status = 'DISABLED';
```

---

## Related documents

- [docs/ARCHITECTURE.md](ARCHITECTURE.md)
- [docs/adr/0005-workers-heartbeat-table.md](adr/0005-workers-heartbeat-table.md)
- [docs/adr/0008-three-statuses-plus-optional-archive.md](adr/0008-three-statuses-plus-optional-archive.md)
- [docs/adr/0014-optimistic-locking-via-version-field.md](adr/0014-optimistic-locking-via-version-field.md)
- [docs/adr/0022-lease-table-postgres-entity-locker.md](adr/0022-lease-table-postgres-entity-locker.md)
