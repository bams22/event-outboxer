# Configuration

Full `application.yml` reference for `event-outboxer-spring-boot-starter`
and its optional modules. The starter binds `OutboxProperties` under
`event-outboxer`. The admin and relay modules bind their own settings.

## Contents

1. [Quick start](#quick-start)
2. [Full property tree](#full-property-tree)
3. [Section reference](#section-reference)
4. [Per-type override (thin merge)](#per-type-override-thin-merge)
5. [Invariant validation](#invariant-validation)
6. [Overriding through Java code](#overriding-through-java-code)

---

## Quick start

Minimal configuration for PostgreSQL:

```yaml
event-outboxer:
  storage:
    type: postgres      # required — there is no default (ADR-0020)
```

Everything else comes from the defaults. The outbox schema is migrated
by the starter's own Flyway instance as long as `flyway-core` and
`flyway-database-postgresql` are on the classpath — nothing to add to
`spring.flyway.locations` (see
[`event-outboxer.flyway.*`](#event-outboxerflyway), ADR-0028). To add
the PostgreSQL-backed entity lock, set `event-outboxer.lock.type:
postgres-lease` (its migration is applied automatically); for the
Redis/KeyDB lock, set `event-outboxer.lock.type: redis` and point
`event-outboxer.redis.uri` (or `.host`) at your Redis — the starter
creates the Lettuce connection itself (see
[`event-outboxer.redis.*`](#event-outboxerredis) and
[`event-outboxer.lock.*`](#event-outboxerlock)).

---

## Full property tree

```yaml
event-outboxer:
  enabled: true                      # master switch, default=true
  publish-only: false                # true = no pollers on this instance; EventHandler beans optional (ADR-0029)

  worker:
    id: null                         # override WorkerId; null = {hostname}-{pid}-{uuid8}
    host: null                       # override hostname; null = resolved automatically
    metadata:                        # arbitrary Map<String,String> → event_outboxer.workers.metadata JSONB
      app: my-service
      version: ${git.commit.sha:unknown}

  publisher:
    no-transaction-policy: FAIL      # FAIL | IGNORE

  tracker:                           # OutboxEventTracker (ADR-0038)
    poll-interval: 200ms             # pause between primary-key lookups of await(id, timeout); > 0

  storage:
    type: postgres                   # REQUIRED — no default, no in-memory option (ADR-0020)
    # schema is shared between the adapter (SQL) and the classpath
    # migrations (Flyway ${eventOutboxerSchema} placeholder). Default
    # name is specific to avoid conflicts with other libraries.
    schema: event_outboxer
    table-prefix: ""                 # optional table-name prefix (event_outboxer.<prefix>events)
    archive-enabled: false           # move successful events to the archive table
    metrics-cache-ttl: 30s           # TTL of the metricsSnapshot() cache

  serializer:                        # ADR-0025 — see §Serialization below
    write-format: null               # format that writes new events; null = the only bean, else the
                                     # bean named outboxEventSerializer (Jackson: jackson-json)
    write-format-per-type: {}        # event type → format, e.g. ORDER_CREATED: protobuf

  flyway:                            # starter-managed Flyway instance (ADR-0028); locations are fixed
    enabled: true                    # false = apply the shipped SQL through your own tooling
    table: flyway_schema_history     # history table name inside storage.schema
    url: null                        # dedicated migration connection; null = the outbox DataSource
    user: null                       # with url unset: derive a connection from the outbox DataSource
    password: null
    driver-class-name: null          # null = detected from url
    baseline-on-migrate: false       # one-time upgrade from ≤ 0.4.0 installations (see CHANGELOG)
    baseline-version: "1"            # version recorded by that baseline (7 = everything up to 0.4.0)

  redis:                             # starter-managed Lettuce connection (ADR-0027);
    uri: null                        # full RedisURI; wins over the discrete fields below
    host: null                       # either uri or host activates the managed connection
    port: 6379
    username: null                   # ACL user; requires password
    password: null
    database: 0
    ssl: false
    timeout: null                    # connect/command timeout; null = Lettuce default (60s)
    client-name: null                # CLIENT SETNAME

  lock:
    type: noop                       # noop (default) | postgres-lease | postgres-advisory | redis
    key-prefix: "outbox:lock:"

  cache:
    type: memory                     # memory (default) | redis | noop
    redis:
      key-prefix: "outbox:metrics:"  # shared key namespace when type=redis

  event-types:
    defaults:
      tracing:
        # propagation: auto          # auto | child | link. Omit for built-in relay default (link).
        link-threshold: 1m           # AUTO links only above this scheduled delay
      poll-min-interval: 500ms       # floor of the adaptive poll interval
      poll-max-interval: 10s         # ceiling of the adaptive poll interval
      poll-multiplier: 1.5           # growth factor after an empty poll; must be > 1.0
      claim-batch-size: 10           # events claimed per poll
      claim-min-free: 1              # free in-flight slots the poller waits for before claiming again
      handler-pool-size: 3           # fixed per-type thread pool (core == max, no scaling)
      handler-queue-capacity: 100    # bounded queue; 0 = synchronous handoff (fail fast)
      handler-max-runtime: 5m        # watchdog threshold for a stuck handler
      interrupt-stuck-handler: true  # interrupt the handler thread after force-reclaim
      lock-ttl: 10m                  # entity-lock TTL; must be >= handler-max-runtime (2x recommended)
      lock-wait: 100ms               # bounded wait for a busy entity lock before release (ADR-0035); 0 = one attempt; must be < handler-max-runtime
      failure:                       # retry policy — thin merge like the fields above (ADR-0030)
        strategy: exponential        # exponential (default) | fixed | none
        max-attempts: 10             # then exhausted-action; ignored for strategy none
        exhausted-action: DISABLE    # DISABLE | DELETE
        base-delay: 5s               # exponential: delay before the first retry
        multiplier: 2.0              # exponential: growth per attempt, > 1.0
        max-delay: 1h                # exponential: cap, >= base-delay
        jitter: 0.2                  # exponential: random fraction in [0, 1]
        fixed-delay: 30s             # fixed only
        log-level: WARN              # TRACE..FATAL | OFF (no log line per failure)
    overrides:                       # thin merge: set only the fields you change
      SEND_EMAIL:
        handler-pool-size: 20
        poll-min-interval: 2s
        failure:
          max-attempts: 5            # only this key changes; the rest comes from defaults.failure
          base-delay: 30s
      UPDATE_CACHE:
        handler-pool-size: 30
        poll-min-interval: 500ms
        handler-max-runtime: 1m

  dispatcher:
    unknown-handler-policy: SKIP     # SKIP (default) | DISABLE | FAIL
    unknown-handler-retry-delay: 1m  # reschedule delay when policy=SKIP
    lock-busy-retry-delay: 1s        # reschedule delay when the entity lock is busy
    dispatch-rejected-retry-delay: 1s # reschedule delay when the handler executor is saturated
    finalize-batching: true          # group-commit batching of finalize statements
    finalize-batch-max-size: 128     # cap on rows per flushed finalize statement

  maintenance:
    heartbeat-interval: 5s           # how often the worker refreshes event_outboxer.workers
    dead-threshold: 30s              # heartbeat silence before a worker counts as dead
    orphan-recovery-interval: 30s    # orphan-recovery task period
    watchdog-interval: 10s           # stuck-handler watchdog period
    abandoned-handler-grace: 30s     # after this, a force-reclaimed thread counts as lost
    reclaim-batch-size: 50           # max dead workers processed per orphan-recovery pass
    shutdown-timeout: 30s            # max wait for in-flight handlers on shutdown
    stale-claim-threshold: null      # null = derived: 2 × max handler-max-runtime
    stale-claim-sweep-interval: 5m   # stale-claim sweeper period

  handler-executor:
    type: platform                   # platform | virtual

  metrics:
    # Prefix applied to every Micrometer counter/timer/summary. Default
    # chosen to avoid clashing with other libraries that publish outbox.*.
    prefix: event_outboxer

  tracing:
    # Auto-detection of the OutboxTracer adapters (ADR-0023). false disables
    # both; a user-defined OutboxTracer bean is honoured regardless.
    enabled: true

  health:
    # Merge the outbox indicator into these Actuator health groups. Default
    # empty = no influence on /actuator/health/liveness or /readiness.
    # For k8s rolling restart: [readiness] is the recommended minimum.
    probe-groups: []

  retention:
    archive-older-than: null         # e.g. 30d; null (default) = archive retention off
    disabled-older-than: null        # fallback for types without an override
    disabled-older-than-per-type: {} # exact event type → duration or "off"
    batch-size: 1000                 # rows per DELETE, up to 16 batches per table per pass
    interval: 1h                     # delay between retention passes

  relay:
    stream:                          # requires the event-outboxer-relay-spring-cloud-stream module
      enabled: true                  # kill switch; active when StreamBridge is on the classpath
      acknowledged-bindings: []      # list each synchronous Kafka output when using the built-in sender
      admin:
        enabled: false               # search and republish via authenticated admin APIs
      bulk:
        enabled: false               # run bulk jobs or expose controls with admin.enabled
        default-rate: 50             # attempts per second per binding
        max-rate: 500                # largest operator-selected rate
      message-key-header: kafka_messageKey  # outgoing key header (UTF-8 bytes); empty = no key header
      serialize-per-key: false        # serialize sends sharing (binding, key) via the entity locker
      default-content-type: application/json  # contentType for pre-encoded payloads

  admin:
    rest:                            # requires the event-outboxer-admin-rest module
      enabled: false                 # write-capable HTTP surface — strictly opt-in
      base-path: /outbox-admin
      required-authority: OUTBOX_ADMIN
      enforce-authority: true        # fail startup if @PreAuthorize would be silently ignored
    ui:                              # requires event-outboxer-admin-ui
      enabled: false
      base-path: /outbox-ui
      auth:
        # mode: BASIC                # required when enabled, BASIC or APPLICATION_TOKEN
        # basic:                     # required for BASIC
        #   username: ${OUTBOX_ADMIN_USERNAME}
        #   password: ${OUTBOX_ADMIN_PASSWORD}
        token:                       # used only with APPLICATION_TOKEN
          header-name: Authorization
          prefix: Bearer             # empty string sends only the token
```

---

## Section reference

### `event-outboxer.enabled`

Master switch. `false` — the library does not activate, no beans, no
pollers. Useful for dev/staging environments where the outbox is not
needed.

### `event-outboxer.worker.*`

- `id` — override for the autogenerated WorkerId. By default it is
  generated as `{hostname}-{pid}-{uuid8}`
  (e.g. `api-srv-01-4817-a3f2b1c9`). Typically untouched.
- `host` — explicit hostname stored in the worker registry; resolved
  automatically when unset.
- `metadata` — an arbitrary `Map<String,String>` written to
  `event_outboxer.workers.metadata JSONB` on registration. Useful for
  debugging: application version, git-sha, environment, image tag.

### `event-outboxer.publisher.no-transaction-policy`

Behavior of `OutboxEventPublisher.publish()` when called outside an
active transaction:

- `FAIL` (default) — `NoTransactionException` is thrown. Safe: prevents
  accidentally publishing without atomicity.
- `IGNORE` — writes without a surrounding transaction. Unsafe, for
  tests only.

The Spring publication guard checks only whether an actual Spring transaction is active
on the calling thread (`isActualTransactionActive()`). It does not verify resource enlistment
or inspect transaction-manager internals. `FAIL` prevents publication without a transaction;
it does not detect a transaction using the wrong DataSource.

For local JDBC/JPA transactions, business persistence and the outbox must use the same
DataSource and transaction manager. With JPA, the manager/dialect must expose the transactional
JDBC connection for that DataSource. Selecting an outbox DataSource does not automatically enlist
it in a transaction managed for another resource. Applications with multiple transaction managers
must select the correct manager and verify atomic commit/rollback in integration tests.

### `event-outboxer.tracker.poll-interval`

Default `200ms`; must be positive (startup fails otherwise). The pause
between two primary-key lookups of `OutboxEventTracker.await(id,
timeout)`; the three-argument `await` overrides it per call. The
tracker bean exists on every instance, publish-only included
([ADR-0038](adr/0038-event-tracking-by-id-and-bounded-await.md)).

Each concurrent waiter costs one lookup per interval against the hot
table. A shorter interval only shortens the waiter's reaction time —
the engine still picks the event up on its own poll cadence. With
`event-outboxer.storage.archive-enabled=true` a finished event reads
`ARCHIVED` and `await` returns the archive row; without it, `ABSENT` /
`Completed(archived = null)`. Completion describes the disappearance of an
active row. Coalescing can remove an id even before the representative
starts, and a failure policy can delete an event. Check application
state for confirmation of the business operation.

### `event-outboxer.publish-only`

Default `false`: the engine requires at least one `EventHandler` bean
and otherwise fails at startup with a `FailureAnalyzer` diagnosis —
events persisted by an application that never processes them are
almost always a wiring mistake (handlers outside component scan, wrong
profile, missing `@Component`).

`true` declares the instance **publish-only** (ADR-0029): the engine
registers its worker, runs heartbeat / orphan recovery / retention and
exposes `OutboxEventPublisher`, but starts no pollers; any
`EventHandler` beans present are ignored. Use it for a service that
only emits events, or to run one code base as API nodes
(`publish-only: true`) and worker nodes (`publish-only: false`).

### `event-outboxer.storage.*`

Storage adapter settings.

- `type` — **required, no default** (ADR-0020). The only value is
  `postgres` (requires a `DataSource` bean and the
  `event-outboxer-storage-postgres` dependency; with several
  `DataSource` beans, see
  [Selecting the DataSource](#selecting-the-datasource-outboxdatasource)).
  There is deliberately
  no in-memory option: a silently non-durable outbox would not
  participate in your transactions and would lose events on restart —
  the exact failure this library exists to prevent. An unconfigured
  outbox fails at startup with an actionable message. For tests, see
  [Testing without a database](#testing-without-a-database).
- `schema` — schema name. **Default: `event_outboxer`** — a specific
  name chosen to avoid clashing with other libraries or application
  tables in a shared database. The value is propagated into the
  adapter's SQL, into the starter-managed Flyway instance (`schemas` +
  the `${eventOutboxerSchema}` placeholder, so the history table lives
  in this schema too) and into the application's Flyway/Liquibase
  placeholder for the opt-out path, so changing it once updates all.
- `table-prefix` — optional table prefix (e.g. `v1_` →
  `event_outboxer.v1_events`).
- `archive-enabled` — enables archiving of successful events (ADR-0008).
  The archive table itself is always created by the starter-managed
  migrations. With this flag off, [Stream Relay](STREAM_RELAY_ADMIN.md)
  still reads previously archived messages.
- `metrics-cache-ttl` — TTL applied by the default in-memory cache and
  (when `event-outboxer.cache.type=redis`) as the PX expire on the Redis key.
  Ignored when `event-outboxer.cache.type=noop` or a custom
  `@Bean MetricsSnapshotCache` takes over. An admin mutation that changed
  rows (re-enable, purge of `DISABLED` rows, replay) invalidates the cache,
  so it shows on the next scrape rather than after the TTL. How far that
  reaches depends on the cache: the default in-memory cache is per-JVM, so
  only the replica that served the admin call is refreshed and the others
  keep their own snapshot for up to the TTL; `cache.type=redis` shares one
  entry and makes the invalidation fleet-wide. A mutation performed inside a
  caller transaction invalidates at commit, when its rows become visible,
  not when its statement ran.

### `event-outboxer.flyway.*`

Before upgrading an existing Flyway installation from 0.10.0, run
the [one-time history update](STORAGE.md#upgrading-flyway-history-from-0100).
The starter keeps Flyway validation enabled.

The starter-managed Flyway instance that applies the library's own
schema migrations (ADR-0028). Active when `flyway-core` (+
`flyway-database-postgresql`) and `event-outboxer-storage-postgres`
are on the classpath and `storage.type=postgres`. It is independent of
the application's `spring.flyway.*` instance:

- **locations are fixed** — `classpath:event-outboxer/migration/core`
  and `/archive` always, `/lock` whenever
  `event-outboxer-lock-postgres-lease` is present. They are not read
  from properties and must not be added to `spring.flyway.locations`
  (they live outside `db/migration/` precisely so the application's
  instance never scans them);
- **own history table** — inside `event-outboxer.storage.schema`;
- `outOfOrder` is on: a lane adopted later (the lease module added
  after core migrations ran) applies without a validation error.

Properties:

- `enabled` — default `true`. `false` disables the instance; apply the
  shipped SQL yourself (Flyway with the locations above — the
  `${eventOutboxerSchema}` placeholder is still fed into the
  application's instance — or the Liquibase changelogs under
  `db/changelog/outbox/*`).
- `table` — unqualified name of the outbox history table. The default is
  `flyway_schema_history`. Use a separate table name if both Flyway instances
  share a schema. If outbox migrations have already run, rename the existing
  history table to the new name before starting with the new setting.
- `url` — JDBC URL of a dedicated migration connection, e.g. for a DDL
  role separate from the application role. Default `null`: migrate
  through the outbox `DataSource` (`@OutboxDataSource`-qualified bean,
  else the unique / `@Primary` one — ADR-0024; the transaction-aware
  proxy is unwrapped).
- `user`, `password` — credentials for `url`. With `url` unset, a
  non-null `user` derives a connection from the outbox `DataSource`
  with these credentials (same precedence as `spring.flyway.user`).
- `driver-class-name` — driver for `url`; default detected from the URL.
- `baseline-on-migrate`, `baseline-version` — one-time upgrade from an
  installation that applied the outbox migrations through the
  application's instance (≤ 0.4.0): set `baseline-on-migrate: true`
  and `baseline-version: 7` (the highest outbox migration already
  applied) for one deploy, then remove both. A first start against
  such a schema fails with this recipe in the message. See the
  CHANGELOG upgrade notes.

```yaml
event-outboxer:
  flyway:
    url: jdbc:postgresql://db:5432/orders
    user: outbox_migrator
    password: ${OUTBOX_MIGRATOR_PASSWORD}
```

Flyway 10+ without `flyway-database-postgresql` on the classpath fails
fast at startup naming the artifact.

### `event-outboxer.redis.*`

Starter-managed Lettuce connection (ADR-0027) shared by the Redis
entity locker (`lock.type=redis`) and the Redis metrics cache
(`cache.type=redis`). When `uri` or `host` is set — and the
application defines no `StatefulRedisConnection` bean of its own —
the starter creates a `RedisClient` + `StatefulRedisConnection<String,
String>` at startup, exposes the connection as the bean
`outboxRedisConnection` carrying
[`@OutboxRedisConnection`](#selecting-the-redis-connection-outboxredisconnection),
and closes both on context shutdown (connection first, then client).

- `uri` — full Lettuce `RedisURI`, e.g. `redis://localhost:6379/0` or
  `redis-sentinel://host1,host2/0#mymaster`. **Wins over the discrete
  fields** when both are set (mirrors `spring.data.redis.url`).
- `host` / `port` / `database` / `ssl` — discrete alternative to
  `uri`.
- `username` / `password` — ACL (`AUTH user pass`) when both set;
  password-only `AUTH` when just `password`.
- `timeout` — connect and command timeout; `null` keeps Lettuce's
  60-second default. The connection is opened eagerly, so this also
  bounds how long a down Redis can block application startup.
- `client-name` — reported via `CLIENT SETNAME`.

With `lock.type=redis` and `lock.wakeup=true` (the default) the
starter opens a second, pub/sub connection on the same client — bean
`outboxRedisPubSubConnection`, unqualified, closed first on shutdown —
for the locker's release notifications (ADR-0035).

A user-defined `StatefulRedisConnection` bean always wins: the starter
then creates nothing and these properties are inert. A pub/sub
connection bean is never taken as the command connection, so a plain
connection next to a pub/sub one still resolves. Redis Cluster or
custom `ClientResources` are deliberately not covered — define your
own connection bean for those.

### `event-outboxer.lock.*`

`EntityLocker` selection. There is no classpath auto-detection — the
default is `noop` and other backends are opt-in:

- `type: noop` (**default**) — no business-key locking.
- `type: postgres-lease` — **lease-table locker** (`PgLeaseEntityLocker`,
  ADR-0022): a row in `event_outboxer.entity_locks` per held lock,
  acquire/release as single autocommit statements. Requires
  `event-outboxer-lock-postgres-lease` on the classpath, a `DataSource`
  bean (with several, see
  [Selecting the DataSource](#selecting-the-datasource-outboxdatasource)),
  and migration V005 — applied automatically by the starter-managed
  Flyway instance (ADR-0028; with `event-outboxer.flyway.enabled=false`
  use the location `classpath:event-outboxer/migration/lock` or the
  Liquibase changelog `db/changelog/outbox/lock/changelog.xml`). The
  starter fail-fast probes the table at startup and names the
  migration in the error if it is missing. Holds **no** connection while the handler runs and is
  safe behind pgBouncer transaction pooling. TTL (`lock-ttl`) is
  honoured: crash release ≤ ttl.
- `type: postgres-advisory` — the pre-ADR-0022 session-scoped
  `pg_advisory_lock` locker (`event-outboxer-lock-postgres-advisory` on the
  classpath). Kept for users who want immediate lock
  release on clean process death and accept the costs: one pinned
  pooled connection per held lock (the starter warns when
  `Σ handler-pool-size >= maximum-pool-size` — self-deadlock risk),
  `lock-ttl` ignored, **incompatible with pgBouncer
  transaction/statement pooling**, and after a hard crash (power loss,
  network partition) the lock is held until TCP keepalive reaps the
  backend — hours with Linux defaults.
- `type: redis` — Redis/KeyDB locker; requires
  `event-outboxer-lock-redis` on the classpath and a
  `StatefulRedisConnection<String, String>` — either starter-managed
  via [`event-outboxer.redis.*`](#event-outboxerredis) (ADR-0027) or a
  user-provided bean (with several, see
  [Selecting the Redis connection](#selecting-the-redis-connection-outboxredisconnection)).
  With neither, startup fails fast naming both remedies — `redis` is
  an explicit opt-in, so there is no silent back-off.
- `type: redisson` — Redis/KeyDB locker over a Redisson `RLock`
  (ADR-0036); requires `event-outboxer-lock-redisson` on the classpath
  and a `RedissonClient` bean of the application's own (the starter
  never creates one; with several, see
  [Selecting the Redisson client](#selecting-the-redisson-client-outboxredissonclient)).
  For applications that already run Redisson, or need Cluster /
  Sentinel / master-replica topologies. The bounded `lock-wait` runs
  inside `RLock.tryLock` on Redisson's own pub/sub. Same guarantee
  level as `redis` (TTL honoured, watchdog off, no fencing); different
  key type and prefix, so **never mix the two Redis lockers in one
  fleet**.
- `key-prefix` — prefix for lock keys. Unset = each locker's own
  default: `outbox:lock:` for `redis`, `outbox:rlock:` for `redisson`
  (kept apart on purpose — the two store different value types). The
  PG lockers store/hash the raw key.
- `fair` — `redisson` only, default `false`: use `RFairLock`, which
  grants waiters in arrival order at the price of extra bookkeeping
  per acquisition. The outbox contract promises no per-key ordering.
- `wakeup` — Redis locker only, default `true`: a handler thread
  waiting out the per-type `lock-wait` (ADR-0035) parks on the holder's
  release notification (the release script `PUBLISH`es on
  `<key-prefix>released:<key>`) instead of polling `SET NX PX` every
  2–10 ms, and re-probes every 25 ms as a safety net. Needs a second,
  pub/sub connection: the starter opens `outboxRedisPubSubConnection`
  next to its command connection when `event-outboxer.redis.*` is set;
  with a user-provided connection add a
  `StatefulRedisPubSubConnection<String, String>` bean (qualified with
  `@OutboxRedisConnection` when there are several), or the locker
  polls and says so at INFO. `false` opens no pub/sub connection and
  keeps the polling wait — for Redis proxies that do not forward
  pub/sub. The `redisson` locker waits inside `RLock.tryLock` on its
  own client; `false` makes it poll too. The lease locker always polls:
  its `LISTEN/NOTIFY` variant was built, measured and removed
  (ADR-0022 amendment of 2026-09-05 — no gain, and unusable behind
  pgBouncer transaction pooling).

Upgrade note: before ADR-0022 there was a single `type: postgres`
value (the advisory locker). It was split into `postgres-lease` and
`postgres-advisory`; the old `postgres` value no longer binds —
startup fails listing the valid values, forcing an explicit choice
instead of a silent semantics change. When moving a fleet from
advisory to lease, apply V005 first; during the rolling deploy old
and new pods form disjoint exclusion domains for the rollout window
(see ADR-0022 §Rollout).

#### Running behind pgBouncer

With pgBouncer in **transaction** (or statement) pooling mode:

- Polling, claim, finalize, heartbeat and the `postgres-lease`,
  `redis` and `redisson` lockers are safe — no session state on the
  PostgreSQL side.
- `postgres-advisory` is **not** usable: session-scoped advisory locks
  silently lose mutual exclusion when statements multiplex across
  server connections. Use the lease locker, the Redis locker, or a
  direct/session-pooled connection.
- pgJDBC's server-side prepared statements (`prepareThreshold`,
  default 5) conflict with transaction pooling on pgBouncer < 1.21:
  either set `prepareThreshold=0` on the JDBC URL or run pgBouncer ≥
  1.21 with `max_prepared_statements` enabled. This applies to the
  whole storage adapter, not just locking. (Reasoned guidance, not
  empirically exercised by the library's test suite.)

### `event-outboxer.cache.*`

Backs `EventStore.metricsSnapshot()` caching. See
[docs/STORAGE.md §Pluggable metrics cache](STORAGE.md#pluggable-metrics-cache)
for the motivation (consistent snapshot across pods) and the full
Redis wiring recipe.

- `type` — one of:
  - `memory` (default) — per-JVM `AtomicReference` TTL cache, keyed off
    `event-outboxer.storage.metrics-cache-ttl`.
  - `noop` — caching disabled; every `metricsSnapshot()` call hits the
    database. Useful for tests that need live state.
  - `redis` — shared Redis/KeyDB-backed cache; requires
    `event-outboxer-cache-redis` on the classpath and a
    `StatefulRedisConnection<String, String>` — starter-managed via
    [`event-outboxer.redis.*`](#event-outboxerredis) or a user bean,
    resolved exactly like the Redis locker's (they share one
    connection by design). With neither, startup fails fast.
- `redis.key-prefix` — prefix prepended to the cache key when
  `type=redis`. Default `outbox:metrics:`; the cache writes a single
  key `<key-prefix>snapshot`.

A user-defined `@Bean MetricsSnapshotCache` wins over every autowired
variant regardless of `type`.

### `event-outboxer.event-types.defaults` / `event-outboxer.event-types.overrides.<type>`

Per-event-type engine settings. Defaults apply to every type;
per-type overrides adjust individual fields (see
[thin merge](#per-type-override-thin-merge)).

- `poll-min-interval` / `poll-max-interval` / `poll-multiplier` — the
  adaptive poller starts at the min interval, multiplies the wait by
  `poll-multiplier` after every empty poll, and caps it at the max
  interval; any non-empty poll resets the wait to the minimum. Every
  emitted wait additionally carries a uniform ±10% jitter (not
  configurable) so that a fleet of JVMs deployed together does not
  poll the store in lockstep.
  Note: these intervals bound the pickup latency only for events
  published by *other* JVMs and for delayed events (`runAt` in the
  future). Events published in this JVM wake their poller right after
  the publishing transaction commits, so same-JVM latency is
  milliseconds regardless of the poll intervals (ADR-0006 amendment).
- `claim-batch-size` — how many events to claim per poll.
- `claim-min-free` — free in-flight capacity (`handler-pool-size +
  handler-queue-capacity − in-flight`) the poller waits for before it
  claims again — a low-watermark refill (ADR-0004 amendment). Default
  `1`: claim as soon as a slot frees. A larger value lets the handler
  queue drain to a low watermark and then refills it with one claim
  (`claim-batch-size` permitting), cutting claim statements under
  sustained load from one per handler completion to one per
  `claim-min-free` completions; the executor's capacity wake fires on
  that threshold, and a partial batch that drops free capacity below
  it waits for the threshold again rather than trickling one-row
  claims. Must be within `[1, handler-pool-size +
  handler-queue-capacity]` (validated). With `handler-executor.type:
  platform` keep it at or below `handler-queue-capacity` — above that
  the handler threads idle until the refill (the starter warns); for
  `virtual`, where there is no queue, it deliberately trades in-flight
  concurrency for batching. See
  [Sizing the handler queue](#sizing-the-handler-queue).
- `handler-pool-size`, `handler-queue-capacity` — fixed-size
  executor per event type (`core == max`, no scaling). Their sum is the
  type's **in-flight budget**: the poller claims at most
  `min(claim-batch-size, free capacity)` per poll and stops claiming
  entirely while the budget is exhausted, resuming the moment a handler
  slot frees. A full claimed batch triggers an immediate re-poll, so
  sustained throughput is bounded by the pool and the database — not by
  `claim-batch-size / poll-min-interval`. For
  `handler-executor.type: virtual` the same sum acts as a soft
  in-flight cap (the executor itself is unbounded). A zero
  `handler-queue-capacity` makes dispatch a synchronous handoff. A
  rejected dispatch (rare capacity race) is not lost: the event is
  released back to `PENDING` (without consuming an attempt) and retried
  after `dispatcher.dispatch-rejected-retry-delay`. The queue is a
  *prefetch*, not a buffer — the default 100 suits millisecond
  handlers; for handlers that run seconds, read
  [Sizing the handler queue](#sizing-the-handler-queue) before keeping
  it.
- `handler-max-runtime` — watchdog threshold. A handler running longer
  is force-reclaimed (see ADR-0005).
- `interrupt-stuck-handler` — whether the watchdog also interrupts the
  handler thread it just force-reclaimed (default `true`). The
  reclaimed row is going to reject that handler's finalize anyway
  (ADR-0014), so letting it run only burns a pool slot; the interrupt
  gives the slot back as soon as the handler unwinds. Set to `false`
  for handlers that are not interrupt-safe — for example long database
  work where you would rather rely on `statement_timeout`, since
  `pgjdbc` may close a connection interrupted mid-I/O. Either way, a
  dispatch still running `maintenance.abandoned-handler-grace` after the
  reclaim is reported as abandoned; the callback's `interrupted` flag
  (and the log level) says whether the thread ignored an interrupt or
  was never asked to stop.
- `failure.*` — the retry policy of the type (ADR-0007, ADR-0030):
  `strategy` (`exponential` — the library default — / `fixed` / `none`
  = disable on the first failure), `max-attempts` + `exhausted-action`
  (`DISABLE` / `DELETE`), the exponential knobs `base-delay`,
  `multiplier`, `max-delay`, `jitter`, the `fixed-delay` of the fixed
  strategy, and `log-level` (`OFF` drops the per-failure log line).
  Every key merges independently: a per-type `failure.max-attempts: 5`
  keeps the exponential delays of `defaults.failure` (or of the library
  chain when nothing is set there). Java beans take precedence — see
  [Failure handling](#failure-handling).
- `lock-ttl` — entity-lock TTL passed to `EntityLocker.tryLock()`.
  **Must be `>= handler-max-runtime`** (validated at startup): for
  TTL-honouring lockers (Redis, the PG lease locker) a shorter TTL
  would let the lock expire while a legitimate handler still runs,
  breaking per-key serialization. Default 10m = 2 × the default
  handler budget — keep the 2× margin (the TTL is the crash-release
  mechanism, and the margin covers a zombie handler that outlives its
  force-reclaimed claim; for the lease locker it additionally absorbs
  JVM-vs-DB clock divergence, see ADR-0022 §Clock model). Raising
  `handler-max-runtime` above `lock-ttl` fails startup until
  `lock-ttl` is raised too. See the ADR-0012 amendment for the
  per-backend guarantee table; note that `lock.type=postgres-advisory`
  ignores the TTL and holds one pooled connection per held lock — the
  starter warns when `Σ handler-pool-size >=
  spring.datasource.hikari.maximum-pool-size` (self-deadlock risk;
  does not apply to the default lease locker).
- `lock-wait` — bounded wait for a busy entity lock (ADR-0035). When
  `tryLock` reports the key busy, the handler thread keeps the claimed,
  deserialized event and retries the acquisition for up to this long;
  if the lock is obtained the handler runs as usual, otherwise the
  event takes the busy path unchanged (released with
  `dispatcher.lock-busy-retry-delay`, no attempt consumed). Library
  default `100ms`, set by measurement (see the
  [2026-09-04 lock-wait session](benchmarks/2026-09-04-laptop-lock-wait.md)):
  on 5 ms holds it turned 0.8 busy round trips per event into none and
  raised the drain rate by a third; `0` restores the one-attempt flow of
  ADR-0012. The wait runs inside the in-flight window and spends the
  watchdog's budget, so it **must be `< handler-max-runtime`**
  (validated at startup — a test configuration with a handler budget of
  100 ms or less has to lower `lock-wait` too; the testkit's own
  defaults keep it at `0`). What a waiting thread gives up is other
  events of the type for at most `lock-wait`; what it saves on a
  contended key is two row writes, a trip to the back of the backlog
  and a second deserialization. Size it to the handler's hold time:
  100 ms covers millisecond handlers and gives up quickly on slow ones;
  a larger value chains waiters behind a slow hot key at the price of
  the cool keys' latency, and shows up as a saturated pool and a stalled
  type when overdone. The shipped lockers inherit a polling wait (probe
  every 2–10 ms) except `lock.type=postgres-advisory`, which blocks
  natively under a statement timeout, and `lock.type=redis` with
  `lock.wakeup` (default), which parks on the holder's release
  notification. **Cap the in-flight budget near
  the key count on keyed types with `handler-executor.type: virtual`**:
  there every claimed event dispatches at once, and thousands of
  waiters polling a handful of keys cost more than the round trips the
  wait saves (measured: 89/s → 53/s on the `hot-key` preset with an
  uncapped virtual executor and the lease locker; with the Redis locker
  and its pub/sub wake-up the same cell improves, 142/s → 405/s, at
  ~22 Redis commands per event). Observe the wait through
  `event_outboxer.lock.wait_time{outcome=acquired|busy}`.

#### Sizing the handler queue

`handler-queue-capacity` decides how far ahead a JVM claims. The
poller fills the whole in-flight budget as fast as the store answers
(a full batch re-polls immediately, so 100 events take ~10 claim
round-trips, not 10 poll intervals), and every claimed row is
`PROCESSING` with `claimed_by = this worker` — invisible to every
other instance until this JVM gets to it. Two consequences follow for
handlers that take seconds rather than milliseconds.

**Uneven sharing across instances.** With the defaults (3 threads +
100 queued) and a 10-second handler, one instance grabs 103 events and
needs `103 / 3 × 10s ≈ 5.7 min` to work through them while its peers
idle on an empty `PENDING` set. The worst-case wait of the last queued
event is

```
(handler-pool-size + handler-queue-capacity) / handler-pool-size × t_handler
```

and that is the pickup latency you should expect for the tail of a
burst, whatever the poll intervals say.

**Queued claims.** The registry protects queued and running work from
the local stale-claim sweep. The dispatcher checks ownership before
calling user code. Deep queues still increase pickup latency and keep
work on a single replica, even if a peer is idle.

**Refilling in bulk.** By default (`claim-min-free: 1`) the poller
tops the executor up as soon as a single slot frees, so under sustained
load a deep queue does not save claim statements either — it is one
claim per handler completion, only with more rows hoarded. Set
`claim-min-free` to make the queue a real prefetch: the poller waits
until that many slots are free and refills them with one claim.
`handler-pool-size: 3`, `handler-queue-capacity: 30`, `claim-min-free:
30`, `claim-batch-size: 30` claims once per 30 events instead of once
per event. Size the queue against the acceptable wait for the last item.
Keep `claim-min-free <= handler-queue-capacity` on a platform executor
(the starter warns otherwise) — above that the threads idle while the
poller waits.

Guidance:

- `handler-queue-capacity: 0` — synchronous handoff: the poller claims
  only what a free thread can start right now (`free = handler-pool-size
  − in-flight`). The extra claim round-trip when a slot frees (the
  poller is woken by the executor, it does not wait for the next poll)
  is noise next to a multi-second handler, and events spread evenly
  over the fleet. This is the right setting for slow handlers.
- A queue about the size of the pool keeps threads busy across the
  claim round-trip without prefetching more than ~2× the parallelism.
- The default 100 pays off only for fast handlers, where completions
  land faster than the poller wakes and get claimed together, and the
  queue drains in well under a second.
- A slow-handler type that must not claim one row at a time: a queue of
  N with `claim-min-free: N` and `claim-batch-size: N` — one claim per
  N events, at the price of the hoarding described above.
- Parallelism comes from `handler-pool-size` (mind
  `spring.datasource.hikari.maximum-pool-size`), or from
  `handler-executor.type: virtual` with `handler-pool-size` set to the
  wanted concurrency and `handler-queue-capacity: 0` — for virtual
  threads the sum is only a soft in-flight cap, there is no real pool
  to keep fed.

Rule of thumb: size the queue to the number of events of that type the
pool completes within one poll interval, then check the worst-case
wait above against both your latency target and
`stale-claim-threshold`.

### `event-outboxer.dispatcher.*`

Cross-type dispatcher knobs.

- `unknown-handler-policy` — what to do with a claimed event whose type
  has no registered handler (see ADR-0013): `SKIP` (default —
  reschedule after `unknown-handler-retry-delay` without consuming an
  attempt), `DISABLE` (move to `DISABLED`), `FAIL` (leave the row
  `PROCESSING` as a visible poison-pill marker; it is released back to
  `PENDING` on engine shutdown).
- `unknown-handler-retry-delay` — reschedule delay for `SKIP`.
- `lock-busy-retry-delay` — reschedule delay when the entity lock is
  busy or errored. Lock contention does not consume the attempts
  budget. Note that the released event re-enters the claim order by
  `run_at`, i.e. behind every pending event with an earlier `run_at` —
  under a backlog the real penalty of a busy hit is that queue
  position, not this delay; the per-type `lock-wait` (ADR-0035) is the
  knob that avoids the round trip. With the lease locker (`lock.type=postgres-lease`), expect a burst
  of busy-retries after a JVM crash: orphan recovery returns the dead
  worker's events after ~`dead-threshold` (30s), but the dead holder's
  lease blocks the key until `lock-ttl` expires — at the default 1s
  delay that is up to hundreds of claim → busy → release cycles and
  `onLockAcquisitionFailed` emissions per blocked key. Expected
  behaviour, not an incident; raise this delay to shrink the volume
  (see ADR-0022 §Consequences).
- `dispatch-rejected-retry-delay` — reschedule delay when the per-type
  handler executor rejects a dispatch (pool and queue saturated).
  Backpressure does not consume the attempts budget either.
- `finalize-batching` — group-commit batching of `markProcessed` /
  `markForRetry` statements (ADR-0014, batch form): concurrent
  finalizations coalesce into one multi-row statement. The batch forms
  while the previous statement is in flight — no timers, no added
  latency; waiters wait on their own result, never on the flush lock
  (ADR-0014 amendment of 2026-09-04); an idle engine degrades to plain
  single-row calls. Measured on the benchmark harness: a third fewer
  statements per event, batches of 8–10 rows, and a higher drain rate
  wherever a commit is expensive and the connection pool is ordinary.
  `true` by default. Turn it off when a single JVM must sustain
  several thousand finalizes per second on storage that commits in
  sub-millisecond time, or when a pool large enough for every handler
  thread to commit concurrently is cheaper than the statements saved —
  there one statement per round trip caps the flusher below what
  parallel single-row commits achieve.
- `finalize-batch-max-size` — cap on rows per flushed finalize
  statement (default 128).

### `event-outboxer.maintenance.*`

Maintenance-process parameters.

- `heartbeat-interval` — how often the worker refreshes its
  `event_outboxer.workers` row. The PostgreSQL adapter stamps the
  database clock (`now()`), so worker liveness is immune to
  application-JVM clock skew.
- `dead-threshold` — heartbeat silence before a worker is considered
  dead. **Invariant**: `dead-threshold >= 3 × heartbeat-interval`
  (protection against GC-stall false positives).
- `orphan-recovery-interval` — period of `OrphanRecoveryTask`.
- `watchdog-interval` — period of `WatchdogTask` (also used by the
  engine crash detector).
- `abandoned-handler-grace` — how long a force-reclaimed dispatch may
  keep running before its thread counts as lost (default 30s). Past it
  the watchdog fires `OutboxListener.onHandlerAbandoned` once for that
  dispatch and keeps counting the thread in `handler.abandoned_threads`
  until it finally returns. Logged at ERROR when the handler ignored the
  interrupt, at WARN when the type opted out of being interrupted at all
  (`interrupted=false` on the callback). Size it above the worst-case
  unwind of an interrupt-honouring handler so the alert means "this
  thread is never coming back", not "it is still tidying up".
- `reclaim-batch-size` — maximum number of expired workers per pass.
  PostgreSQL also checks up to this many aged claims with missing
  owners, even if no heartbeat expired. The minimum age for this
  separate check is `dead-threshold`, measured from `claimed_at`.
- `shutdown-timeout` — wait budget for handler drain. Storage cleanup
  has a separate budget of the same length. This is a per-phase limit.
  Configure JDBC connection-acquisition and socket timeouts as well.
  A restart is refused while previous cleanup, polling or maintenance
  is still in progress. See [shutdown](STORAGE.md#shutdown-release).
- `stale-claim-threshold` — minimum age of a local abandoned claim.
  The default is twice the longest handler runtime this instance polls.
  A configured value must exceed every local handler runtime. A
  publish-only node has no implicit threshold. The sweep excludes
  queued and running claims and never applies this timeout to peers.
- `stale-claim-sweep-interval` — cadence of the sweeper (default 5m).

Note on `handler-max-runtime` semantics: since the in-flight bracket
covers the whole dispatch, the budget includes payload deserialization
and entity-lock acquisition, not just `handler.handle()`.

> See [docs/OBSERVABILITY.md](OBSERVABILITY.md) for what these knobs
> look like from the outside — the health endpoint, the Micrometer
> metric list and seven troubleshooting recipes.

### `event-outboxer.handler-executor.type`

- `platform` (default) — `ThreadPoolTaskExecutor` on platform threads.
- `virtual` — virtual-thread-per-task `ExecutorService` wrapped in
  `ContextPropagatingExecutorService`. Pin-free with
  `synchronized`-heavy JDBC drivers thanks to JEP 491.

The switch changes *how many* handlers of a type run at once, not only
what kind of thread runs them. With `platform`, `handler-pool-size`
dispatches execute and the rest of the in-flight budget waits in the
queue; with `virtual` there is no queue, so every claimed event of the
budget (`handler-pool-size + handler-queue-capacity`, 104 by default)
runs the moment it is claimed. Measured with the benchmark harness
([session](benchmarks/2026-09-04-laptop-executors.md)):

- At equal concurrency the two are equal: same throughput, same
  statements and row writes per event. The difference is threads —
  2 000 concurrent blocking handlers cost 2 022 platform threads
  against 45.
- Flipping the switch on an otherwise unchanged configuration raises
  the executing concurrency 26× (4 → 104 per type). For a blocking
  handler that multiplies throughput until the database is the limit,
  and it feeds group commit whole claims: finalize batches of 40–120
  rows instead of 3–10, about 1.05 statements per event instead of
  1.5–2.5.
- Under lock contention the same multiplication lands on the busy
  path: 103 dispatches of a type try a handful of keys at once, and
  every busy hit is two row writes. The `hot-key` preset went from
  237/s to 96/s and from 6.6 to 21 row writes per event. The bounded
  `lock-wait` of ADR-0035 fixes this for a capped executor; on an
  uncapped virtual one it is the single cell where waiting costs more
  than it saves, so cap the in-flight budget as below.

So configure `virtual` deliberately rather than flipping it:
`handler-pool-size` = the concurrency the handler's downstream and
`spring.datasource.hikari.maximum-pool-size` can take,
`handler-queue-capacity: 0`, and for keyed types a concurrency near
the number of keys that are live at once.

### `event-outboxer.metrics.*`

Micrometer listener settings. `MicrometerOutboxListener` registers
automatically when Micrometer and the `event-outboxer-metrics-micrometer`
module are on the classpath and a `MeterRegistry` bean exists.

- `prefix` — prefix applied to every counter / timer / summary
  registered by `MicrometerOutboxListener`. **Default:
  `event_outboxer`** — a specific name chosen to avoid clashing with
  other libraries that publish `outbox.*` metrics. Override when
  multiple outbox instances share a registry or when an organisation
  requires a different namespace. See [docs/OBSERVABILITY.md](OBSERVABILITY.md)
  for the full metric catalogue.

- `distribution-defaults.enabled` — whether the starter applies the SLO
  histogram-bucket defaults shipped with the metrics module
  (`META-INF/event-outboxer/metrics-defaults.yml`) to the
  event-outboxer timers. Applied with the lowest precedence, so any
  `management.metrics.distribution.*` value you set yourself always
  wins. **Default: `true`.**

### `event-outboxer.tracing.*`

Distributed-tracing integration (ADR-0023). A `PRODUCER` span wraps
every event insert and its context is stored with the event; a
`CONSUMER` span restores that context around every handler attempt —
one trace across the outbox hop. The adapter is picked automatically:
`event-outboxer-tracing-micrometer` when Boot's tracing provides
`ObservationRegistry`/`Tracer`/`Propagator` beans, else
`event-outboxer-tracing-otel` when the OpenTelemetry API is present
(OTel Java agent included). The Micrometer adapter instruments through
the Observation API, which has two knock-on effects worth knowing:
it registers four meters under `event-outboxer.metrics.prefix`
(`.publish`, `.publish.active`, `.process`, `.process.active`), and
Boot's `management.observations.enable.*` can no-op it entirely —
spans and stored carrier included — with nothing logged. Remove the
meters with a `MeterFilter`, never with that property. See
[docs/OBSERVABILITY.md §Distributed tracing](OBSERVABILITY.md#distributed-tracing).

- `enabled` — master switch for the adapter auto-detection.
  **Default: `true`.** With no adapter module on the classpath the
  engine uses a zero-cost no-op tracer either way. A user-defined
  `OutboxTracer` bean always wins, regardless of this flag.
- Configure the handler trace under [per-event tracing](#per-event-tracing).
  The starter ignores the removed keys `event-outboxer.tracing.deferred-propagation`
  and `event-outboxer.tracing.link-threshold`. Move the threshold to
  `event-outboxer.event-types.defaults.tracing.link-threshold`. Under
  `event-outboxer.event-types.defaults.tracing`, use `propagation: auto`
  for the old `deferred-propagation: link` behaviour or `propagation: child`
  for the old `deferred-propagation: child` behaviour.

### Per-event tracing

Choose how a handler relates to its publisher. Set `tracing` under
`event-outboxer.event-types.defaults` or `event-outboxer.event-types.overrides.<type>`.
The publisher resolves each field independently, including on publish-only nodes.

| `propagation` | Handler attempts |
|---|---|
| `auto` | Continue the trace unless the scheduled delay strictly exceeds `link-threshold`. |
| `child` | Continue the stored producer trace even for scheduled work. |
| `link` | Start a new trace on every attempt with a span link to the stored producer. |

```yaml
event-outboxer:
  event-types:
    defaults:
      tracing:
        propagation: auto
        link-threshold: 1m
    overrides:
      SEND_EMAIL:
        tracing:
          propagation: link
      UPDATE_ORDER_STATUS:
        tracing:
          propagation: child
      GENERATE_REPORT:
        tracing:
          link-threshold: 10s
      outboxer-stream-relay:
        tracing:
          propagation: link
```

A type override wins over the application default. With no explicit mode,
the Spring Boot relay uses `link` for all bindings and other types use
`auto`. A threshold alone leaves the mode unchanged.

The threshold defaults to `1m` and must be non-negative. In `auto`,
a delay of exactly the threshold stays in the original trace. Even
with `0s`, immediate events stay in that trace. The publisher uses
`runAt - now` once for each event in a batch. Retries, backlog and
configuration changes leave the stored decision intact. See
[distributed tracing](OBSERVABILITY.md#distributed-tracing) for search attributes.

The starter registers `OutboxReceiverTracingObservationHandler` ahead of
Boot's own Micrometer receiver handler. Use the OpenTelemetry bridge
to split traces. Brave keeps the parent and represents links as tags.
Micrometer recognizes W3C `traceparent`, `b3` and `X-B3-*`. Other
formats produce a root span without a link on the OpenTelemetry bridge.

### `event-outboxer.health.*`

Spring Boot Actuator integration.

- `probe-groups` — list of Actuator health groups into which the
  `outbox` indicator is merged. Typical values: `readiness`,
  `liveness`. **Default: empty** (the indicator lives only at
  `/actuator/health/outbox`; probes are unaffected). When set, an
  `EnvironmentPostProcessor` appends `outbox` to
  `management.endpoint.health.group.<name>.include` for each listed
  group, preserving your existing includes and the default
  `<name>State` contributor. See [docs/OBSERVABILITY.md §Kubernetes probes](OBSERVABILITY.md#kubernetes-probes)
  for the tradeoffs between probe-driven pod lifecycle and
  metric-driven alerting.

### `event-outboxer.retention.*`

**Automatic cleanup is off by default.** Choose how long operators have
to investigate and re-enable a failed event. Cleanup permanently deletes
expired `DISABLED` rows without archiving them.

```yaml
event-outboxer:
  retention:
    disabled-older-than: 30d
    disabled-older-than-per-type:
      SEND_EMAIL: 7d
      UPDATE_CACHE: 12h
      CREATE_PAYMENT: 180d
      ORDER_CREATED: "off"
```

- Each override replaces the fallback. In this example, `CREATE_PAYMENT`
  gets 180 days and `ORDER_CREATED` stays until an operator intervenes.
  Remove `disabled-older-than` to clean up only types with a duration
  in the map.
- Use exact, case-sensitive event type names, including types without
  a registered handler. Quote and bracket special keys, for example
  `"[billing.invoice-paid]"`. Supply a positive duration with a unit
  or the quoted string `"off"` for each override.
- To read a value from the environment, keep the exact key in YAML,
  for example `ORDER_CREATED: "${ORDER_RETENTION:off}"`. You can also
  supply the map in `SPRING_APPLICATION_JSON`. Spring normalizes direct
  environment keys, turning `ORDER_CREATED` into `order.created` and
  leaving `ORDER_CREATED` exposed to the fallback. The starter rejects
  direct per-type environment variables at startup.
- A row becomes eligible **after** the full duration since it entered
  `DISABLED` (`disabled_at`). Re-enabling clears the timestamp. A later
  failure that disables the event starts a new window. Manual bulk
  re-enable and purge still filter on `created_at` and ignore these
  settings, including `"off"`.
- `archive-older-than` independently deletes archive rows by `archived_at`.
  It defaults to off.

The engine runs a pass every `interval` (default `1h`). Each pass stops
after a short batch or 16 batches of up to `batch-size` rows (default
1,000) **per table**. All disabled types share one budget. Locked rows
and [bulk copies awaiting a recorded outcome](STREAM_RELAY_ADMIN.md#read-the-result)
can remain past their deadline.

The engine reads these settings at startup. Keep them consistent across
replicas, including publish-only instances. Before extending a window
or exempting a type, stop or restart all processes that still apply
the shorter window. Before upgrading from 0.10.0, follow the
[disabled retention rollout](STORAGE.md#disabled-retention-rollout).
Custom storage adapters need an `OutboxAdmin` that implements
[`DisabledRetention`](modules/event-outboxer-spi.md) for automatic
`DISABLED` cleanup. The starter wires this for PostgreSQL.

### `event-outboxer.relay.stream.*`

Spring Cloud Stream relay (ADR-0032) — requires the
`event-outboxer-relay-spring-cloud-stream` module. When the module and
`StreamBridge` are on the classpath, the auto-configuration registers a
`StreamOutboxPublisher` facade and a built-in relay `EventHandler`
under the reserved event type `outboxer-stream-relay`.

- `enabled` — kill switch for the whole relay (facade, handler,
  encoder). **Default: `true`** — presence of the module is the
  opt-in.

- `acknowledged-bindings` — exact Kafka output names allowed by the
  built-in sender. The default list is empty. The sender requires at
  least one explicitly configured synchronous output and checks the
  same list before republishing. Other binders require a custom
  `AcknowledgedStreamSender`. See the [sender configuration](modules/event-outboxer-relay-spring-cloud-stream.md#delivery-guarantees-and-migration).

- `admin.enabled` — **default `false`**. Enable [relay search and
  republishing](STREAM_RELAY_ADMIN.md) with the relay publisher, handler
  and PostgreSQL [core and archive migrations](STORAGE.md#relay-administration-rollout).
  Enable the admin UI or secured REST separately. The authenticated
  overview reports `relayEnabled`. Archiving new events is a separate
  choice under `event-outboxer.storage.archive-enabled`.

- `bulk.enabled` defaults to `false`. Enable [bulk jobs](STREAM_RELAY_ADMIN.md#bulk-jobs)
  on each participating worker and API instance. Workers register the
  reserved `outboxer-stream-relay-bulk` handler and run preparation,
  enqueue and cleanup tasks. A `publish-only` instance can expose the
  controls but runs no worker tasks. The API also requires `admin.enabled`
  and an authenticated admin surface.

- `bulk.default-rate` defaults to `50` attempts per second. It sets the
  initial speed for newly prepared jobs. Operators confirm the rate at
  start and can change it while running or paused.

- `bulk.max-rate` defaults to `500` attempts per second. Both rates are
  integers with `1 <= default-rate <= max-rate`. Keep settings consistent
  across replicas. After a restart a lower ceiling applies to new permits
  immediately. Workers reduce the stored rate of running and cancelling jobs
  on their next poll. Raising the ceiling keeps the current rate.
  If a paused job exceeds the new ceiling, lower its rate before resuming.
  The limit covers bulk sends and retries for one binding across this
  outbox. Worker capacity, the sender and batching can reduce throughput.

- `message-key-header` — name of the outgoing message header carrying
  the message key, written as UTF-8 bytes. **Default:
  `kafka_messageKey`** — the Kafka binder's record-key header,
  matching its default `ByteArraySerializer` key serializer. Set to an
  empty string to disable the key header entirely and rely on the
  binding's `partitionKeyExpression` instead.

- `serialize-per-key` — when `true`, the handler's `extractLockKey`
  returns `outboxer-stream-relay:<binding>:<key>` for keyed messages.
  Configure a real locker via `event-outboxer.lock.type` (ADR-0012)
  to prevent concurrent deliveries for the same pair. This can reduce
  throughput and does not guarantee FIFO order. **Default: `false`.**

- `default-content-type` — `contentType` stamped on messages whose
  payload was passed pre-encoded (`String`, `byte[]`,
  `SerializedPayload`) without a per-message content type; payloads
  encoded by the `StreamPayloadEncoder` use the encoder's own content
  type. **Default: `application/json`.**

Retry policy, backoff and pool sizing for relay deliveries are tuned
through the regular per-type mechanism:

```yaml
event-outboxer:
  event-types:
    overrides:
      outboxer-stream-relay:
        handler-pool-size: 8
        failure:
          max-attempts: 12
  serializer:
    write-format-per-type:
      outboxer-stream-relay: jackson-json
      outboxer-stream-relay-bulk: jackson-json  # when using bulk jobs
```

If the global write format differs from `jackson-json`, set
`write-format-per-type` for each relay type in use. The relay envelope
is a Java record and requires the Jackson serializer included with the
module.

The handler waits for broker acknowledgement through
`AcknowledgedStreamSender`. The built-in sender checks the Kafka binder,
`producer.sync=true` and binding-level `producer.configuration.acks` at
startup. A custom sender must wait for confirmation before reporting
success. The [complete example](STREAM_RELAY_ADMIN.md#enable-the-feature)
includes the producer and admin settings.

### `event-outboxer.admin.rest.*` and the admin modules

Operational surface over the `OutboxAdmin` SPI port (ADR-0019): list
events by status with keyset pagination, look events up in the
archive, re-enable `DISABLED` events (single or bulk, with a fresh
attempts budget), purge old rows, and replay archived events back into
the hot table for re-execution (single or bulk, ADR-0033). Choose the
module for the port and security model you use.

- **`event-outboxer-admin-actuator`** — Actuator endpoint
  `outboxadmin`. Not exposed by default; expose with
  `management.endpoints.web.exposure.include=outboxadmin` and secure
  it like any other Actuator endpoint. No `event-outboxer.*`
  properties of its own.
- **`event-outboxer-admin-rest`** — REST controller under
  `base-path`. `enabled` defaults to `false`. Every operation requires
  the authority named by `required-authority` on the authenticated
  principal, enforced via `@PreAuthorize` + Spring **method
  security**. When the UI or relay administration is active, enabling
  REST requires `enforce-authority=true`, a nonblank authority and
  `@EnableMethodSecurity` protecting the controller. Startup fails if
  any check is missing. For standalone REST without these features,
  the API runs unprotected if Spring Security is absent. If Spring
  Security is present without method security, startup fails unless
  `enforce-authority: false` explicitly disables the check.

The [REST module](modules/event-outboxer-admin-rest.md) also exposes queue
totals, worker heartbeats, archive pages and archive-specific lookups.

### `event-outboxer.admin.ui.*`

The [admin UI](modules/event-outboxer-admin-ui.md) runs in Spring MVC on
the application port. The table uses paths relative to
`event-outboxer.admin.ui`.

| Property | Default | Meaning |
|---|---|---|
| `enabled` | `false` | Serve the console when the master switch is also on. |
| `base-path` | `/outbox-ui` | Local path without a trailing slash. Keep UI and REST prefixes separate, including their subpaths. |
| `auth.mode` | Required when enabled | Select `BASIC` or `APPLICATION_TOKEN`. No automatic fallback. |
| `auth.basic.username` | Unset | Dedicated administrator for Basic. Must be nonblank and contain no colon. |
| `auth.basic.password` | Unset | Required nonblank password for Basic. Supply it from a deployment secret. |
| `auth.token.header-name` | `Authorization` | Request header consumed by the application's token filter. |
| `auth.token.prefix` | `Bearer` | Scheme followed by one space. Set `""` for a raw token. |

[Basic](modules/event-outboxer-admin-ui.md#basic) checks credentials on
its own API under `<base-path>/api` and leaves the REST switch unchanged.
[Application token](modules/event-outboxer-admin-ui.md#application-token)
requires `event-outboxer.admin.rest.enabled=true`, `enforce-authority=true`
and active method security. The operator enters only the token.
The host authenticates the header, then the controller checks
`event-outboxer.admin.rest.required-authority`.

Both modes allow writes. Use HTTPS in production and follow the
[deployment checks](modules/event-outboxer-admin-ui.md#deployment-checks)
before exposing the routes.

### Testing without a database

In-memory storage exists solely as test infrastructure and is
unreachable through `event-outboxer.*` properties (ADR-0020). In
Spring tests, opt in explicitly:

```java
@SpringBootTest
@Import(OutboxInMemoryTestConfiguration.class)
class MyOutboxTest { ... }
```

with `event-outboxer-storage-inmemory` on the test classpath:

```xml
<dependency>
    <groupId>io.github.bams22</groupId>
    <artifactId>event-outboxer-storage-inmemory</artifactId>
    <scope>test</scope>
</dependency>
```

For plain-Java (non-Spring) tests use the testkit's
`OutboxTestContext`, which wires the in-memory store directly.

### Serialization (`event-outboxer.serializer.*`)

The library ships two serializers: Jackson JSON (`jackson-json`, text
lane, ADR-0011) — **included with the starter** and the zero-config
writer — and Protobuf (`protobuf`, bytes lane, ADR-0026), an opt-in
module that activates when it and `protobuf-java` are on the
classpath. Customise Jackson by providing an `ObjectMapper` bean named
`outboxObjectMapper` (falls back to the primary `ObjectMapper`, then
to library defaults). Customise Protobuf by providing an
`ExtensionRegistryLite` bean or your own `ProtobufEventSerializer`
bean; protobuf payloads must be protoc-generated `Message` classes
(schema-first, ADR-0026). Any other format plugs in via your own
`@Bean EventSerializer`.

The serialization seam itself is format-flexible (ADR-0025): every
registered `EventSerializer` bean is available for **deserialization**
— the dispatcher routes by the `payload_format` recorded on each event
at publish time — while exactly one serializer **writes** new events.
The write serializer resolves as:

1. `event-outboxer.serializer.write-format`, when set (startup fails if
   it matches no registered format);
2. the only registered bean — the zero-config default;
3. the bean named `outboxEventSerializer` — the documented override
   wins even next to extra read-only serializers;
4. otherwise startup fails listing the registered formats.

```yaml
event-outboxer:
  serializer:
    write-format: jackson-json    # default writer (only needed with several serializer beans)
    write-format-per-type:        # per-event-type overrides (ADR-0025 amendment)
      ORDER_CREATED: protobuf     # this type writes protobuf; every other type keeps the default
```

With the starter's Jackson serializer and the protobuf module on the
classpath and no `write-format`, Jackson keeps writing (rule 3 — its
auto-configured bean carries the `outboxEventSerializer` name) and
`protobuf` registers read-only; set `write-format: protobuf` to switch
the writer — the recommended protobuf setup, since Jackson stays
read-only for in-flight JSON events. For a protobuf-only classpath
exclude the Jackson module from the starter; the single bean then
writes with zero config (rule 2):

```xml
<dependency>
    <groupId>io.github.bams22</groupId>
    <artifactId>event-outboxer-spring-boot-starter</artifactId>
    <exclusions>
        <exclusion>
            <groupId>io.github.bams22</groupId>
            <artifactId>event-outboxer-serializer-jackson</artifactId>
        </exclusion>
    </exclusions>
</dependency>
```

Excluding it without another serializer fails startup with a
`FailureAnalyzer` diagnosis (`NoEventSerializersException`) naming the
exclusion, the protobuf module and `write-format`.

`write-format-per-type` maps event types to the format that writes
them instead of the default — each listed format must belong to a
registered serializer bean (startup fails fast otherwise, listing the
registered formats). Deserialization is unaffected: reads always route
by the `payload_format` stored on each event. Plain-Java setups get
the same knob via `OutboxEngineBuilder.writeSerializerOverride(type,
serializer)` (the override serializer is auto-registered for reads),
and the testkit mirrors it on `OutboxTestContext.Builder`.

#### Migrating between payload formats

Because reads route by the stored format, a format migration (e.g.
`jackson-json` → `protobuf`) needs no data rewrite:

1. Register the new serializer bean alongside the old one; keep the old
   format writing (or set `write-format` to the old id).
2. Deploy everywhere — every replica can now read both formats.
3. Switch `write-format` to the new id and deploy again. In-flight
   events written in the old format keep deserializing with the old
   serializer until they drain.
4. Once no old-format events remain (check `payload_format` in the
   events/archive tables), drop the old serializer bean.

For a **gradual migration one event type at a time**, use
`write-format-per-type` instead of flipping the global writer at once:
move a single type to the new format, watch it drain and process
cleanly, then add the next type. Once every type is listed (or you are
confident), switch `write-format` to the new id and drop the map.

An event whose stored format has no registered serializer is not lost:
`OUTBOX-203` routes through the `FailureHandler` chain (retry with
backoff), so a replica that knows the format can pick it up later.

#### DTO evolution and rolling deploys

The library's default `ObjectMapper` is deliberately
evolution-friendly (`FAIL_ON_UNKNOWN_PROPERTIES` disabled): during a
rolling deploy, mixed-version replicas read each other's payloads, and
strictness there would disable events instead of processing them.
With the defaults:

- **Adding a DTO field is safe in both directions.** An outdated
  replica ignores the unknown field; an updated replica reads an old
  payload with the field absent (defaults / `null` — give new fields
  a default value or a nullable type).
- **Removing a field is safe** — old payloads simply carry an ignored
  extra property.
- **Renaming** — use `@JsonAlias("oldName")` on the new component for
  one release, then drop it once pre-rename events are drained.
- **Type changes are not safe**; publish a new event type instead.

If deserialization does fail (a truly incompatible change or corrupt
data), the event is **not** lost: the failure routes through the
`FailureHandler` chain — retried with backoff, `DISABLED` only after
the chain's attempt budget (10 by default) is exhausted, with
`OutboxListener.onEventSerializationError` fired on every failed
attempt. Strict deserialization can be restored by supplying a strict
`@Bean("outboxObjectMapper")`.

### Failure handling

The retry/backoff policy has three sources (ADR-0007, ADR-0030):

- **YAML** — `event-outboxer.event-types.defaults.failure.*` and
  `event-outboxer.event-types.overrides.<TYPE>.failure.*`, thin-merged
  key by key onto the library chain `FailureHandlers.defaults()`
  (logging at WARN → max-attempts 10, then DISABLE → exponential
  backoff 5s ×2 capped at 1h, jitter 0.2). Bad values fail startup
  naming the property (see [Invariant validation](#invariant-validation)).
- **Java beans** — a `FailureHandler` bean annotated
  `@OutboxFailureHandler` (global) or `@OutboxFailureHandler({"A", "B"})`
  (per type); see
  [Custom FailureHandler](#custom-failurehandler-global-or-per-type).
  The pre-ADR-0030 forms — a bean named `outboxDefaultFailureHandler`
  and a `Map<String, FailureHandler<?>>` bean named
  `outboxPerTypeFailureHandlers` — keep working. Two beans claiming the
  same slot fail startup with a diagnosis; a `FailureHandler` bean that
  claims no slot is **not** used and is listed in a startup WARN.
- **The handler itself** — `EventHandler.failureHandler()`.

Precedence — the most specific source wins, and Java beats YAML at
equal specificity:

1. `EventHandler.failureHandler()`;
2. a per-type bean;
3. `overrides.<TYPE>.failure.*`;
4. the global bean;
5. `defaults.failure.*`;
6. `FailureHandlers.defaults()`.

A per-type YAML override always builds its full chain from YAML layers
(override → `defaults.failure` → library) — never from a global Java
bean, which is opaque to the merge.

---

## Per-type override (thin merge)

`event-outboxer.event-types.overrides.<type>` overrides
`event-outboxer.event-types.defaults` **field by field,
independently**. Unset fields in `defaults` fall back to the library
defaults (`EventTypeConfig.defaults()`). For example:

```yaml
event-outboxer:
  event-types:
    defaults:
      poll-min-interval: 250ms
      claim-batch-size: 42
    overrides:
      SEND_EMAIL:
        handler-pool-size: 20   # ONLY this is overridden
```

Effective configuration for `SEND_EMAIL`:
- `handler-pool-size: 20` (override)
- `poll-min-interval: 250ms` (from defaults)
- `claim-batch-size: 42` (from defaults)
- everything else — library defaults.

The merge is performed by the starter when it maps `OutboxProperties`
to the core `EventTypeConfig` objects. The nested `failure.*` group
merges the same way, independently of the other fields: an override
that sets only `failure.max-attempts` keeps every other retry knob of
`defaults.failure` (or of the library chain).

### Event-type names containing a dot

`overrides` is a `Map<String, …>` with a structured value, so Spring
Boot's map binder splits the key on `.`. An event type whose name
contains a dot — say `billing.invoice-paid` — **must** therefore be
written in brackets. Plain YAML quoting does not help: the YAML parser
strips the quotes before the binder ever sees the key.

```yaml
event-outboxer:
  event-types:
    overrides:
      "[billing.invoice-paid]":      # ✅ binds
        handler-pool-size: 8
      "billing.invoice-paid":        # ❌ silently binds nothing
        handler-pool-size: 8
```

There is no validation of override keys against the registered
handlers, so the wrong form fails silently — the type simply keeps
running on `defaults`. `event-outboxer.serializer.write-format-per-type`
has plain string values and tolerates both forms, which makes the
inconsistency easy to miss.

The cheapest fix is to not put a dot in the name in the first place:
a kebab-case name (`billing-invoice-paid`) binds identically whether
written bare, quoted, bracketed or as a flat `.properties` key. That
is why the library's own reserved relay type is
`outboxer-stream-relay` and not `outboxer.stream-relay` (ADR-0032 §2).
Event-type names are persisted natural keys, so this is worth getting
right before the first event is written.

The same key shape applies wherever the value comes from. Library
modules may ship per-type defaults through an
`EnvironmentPostProcessor` registered with `addLast` (the pattern the
Micrometer distribution defaults use); those land in the weakest
property source, and an application setting the same key in its own
config wins field by field — a library default of
`failure.max-attempts` survives while the application overrides only
`handler-pool-size`. Note that per-type pool and polling knobs are
property-only: there is no Java-side customizer for them. What *can*
be replaced from Java is the type's failure handling — a
`@OutboxFailureHandler("outboxer-stream-relay")` bean (ADR-0030), see
[Custom FailureHandler](#custom-failurehandler-global-or-per-type).

---

## Invariant validation

Violations fail fast at startup — the configuration records validate
their invariants in their constructors, so a bad value aborts context
refresh:

| Rule | Where | Why |
|---|---|---|
| `dead-threshold >= 3 × heartbeat-interval` | `MaintenanceConfig` | Protect against GC-stall false positives |
| `poll-min-interval > 0`, `poll-max-interval >= poll-min-interval` | `EventTypeConfig` | Adaptive backoff needs a sane range |
| `poll-multiplier > 1.0` | `EventTypeConfig` | Adaptive backoff needs growth |
| `claim-batch-size > 0`, `handler-pool-size > 0`, `handler-queue-capacity >= 0` | `EventTypeConfig` | Pool is fixed-size and bounded |
| `claim-min-free` in `[1, handler-pool-size + handler-queue-capacity]` | `EventTypeConfig` | A refill threshold above the in-flight budget would never be reached |
| `handler-max-runtime > 0`, `lock-ttl > 0` | `EventTypeConfig` | Sanity |
| `lock-ttl >= handler-max-runtime` | `EventTypeConfig` | A TTL shorter than the handler budget would let the entity lock expire mid-handler (ADR-0012 amendment) |
| `lock-wait >= 0`, `lock-wait < handler-max-runtime` | `EventTypeConfig` | The bounded lock wait spends the watchdog's budget (ADR-0035) |
| `abandoned-handler-grace >= 0` | `MaintenanceConfig` | Sanity |
| retry delays not negative | `DispatcherConfig` | Sanity |
| `failure.max-attempts >= 1`, `failure.base-delay > 0`, `failure.multiplier > 1.0`, `failure.max-delay > 0`, `failure.jitter` in `[0, 1]`, `failure.fixed-delay > 0` | `FailurePolicyFactory` (starter) | Each checked on the layer that sets it — the error names the exact property, e.g. `event-outboxer.event-types.overrides.SEND_EMAIL.failure.multiplier must be > 1.0` |
| `failure.max-delay >= failure.base-delay` | `FailurePolicyFactory` (starter) | Checked on the merged policy; the error names both keys |

---

## Overriding through Java code

Property binding is not enough for complex cases. Override via Spring
beans:

### Selecting the DataSource (`@OutboxDataSource`)

With a single `DataSource` bean nothing is needed — the starter uses
it. With several, mark the one whose database holds the outbox tables
(ADR-0024), mirroring Spring Boot's own `@FlywayDataSource` /
`@BatchDataSource` pattern:

```java
@Bean
@OutboxDataSource
public DataSource ordersDataSource() { ... }   // outbox lives here

@Bean
public DataSource reportingDataSource() { ... }
```

Resolution order — applied identically by the PostgreSQL storage
adapter, both PostgreSQL lockers and the lease-table probe (they share
one database by design):

1. the single bean marked
   `@io.github.bams22.outboxer.spring.OutboxDataSource` — wins even
   when another bean is `@Primary`;
2. otherwise the unique `DataSource` bean, or the `@Primary` one among
   several;
3. otherwise startup fails fast, naming the candidate beans and the
   fix. Two beans carrying the qualifier fail the same way — exactly
   one may.

Notes:

- The storage adapter wraps the resolved `DataSource` in
  `TransactionAwareDataSourceProxy` as always (ADR-0002); the PG
  lockers unwrap such a proxy back to its raw target — their
  acquire/release statements must run autocommit, never inside the
  caller's transaction (ADR-0022).
- Only Java-config beans can carry the qualifier. A `DataSource`
  existing purely through `spring.datasource.*` properties
  participates via the primary/unique rule instead.
- User-defined `ConnectionSupplier` / `EntityLocker` beans still
  override the outbox JDBC wiring entirely.

### Selecting the Redisson client (`@OutboxRedissonClient`)

`event-outboxer.lock.type: redisson` needs a `RedissonClient` bean —
the application's own, typically from `redisson-spring-boot-starter`;
the starter never creates one (ADR-0036). With a single bean nothing
is needed. With several, mark the one the outbox should use:

```java
@Bean
@OutboxRedissonClient
public RedissonClient outboxRedisson(Config config) {
    return Redisson.create(config);
}
```

Resolution mirrors `@OutboxRedisConnection`: the qualified bean wins
(even over an unrelated `@Primary`), else the unique/`@Primary` bean,
else startup fails fast naming the candidates and the fix.

### Selecting the Redis connection (`@OutboxRedisConnection`)

With [`event-outboxer.redis.*`](#event-outboxerredis) set or a single
`StatefulRedisConnection<String, String>` bean, nothing is needed.
With several connection beans, mark the one the outbox should use
(ADR-0027), mirroring `@OutboxDataSource`:

```java
@Bean(destroyMethod = "close")
@OutboxRedisConnection
public StatefulRedisConnection<String, String> outboxRedis(RedisClient client) {
    return client.connect();
}
```

Resolution order — applied identically by the Redis locker and the
Redis metrics cache (they share one connection by design):

1. the single bean marked
   `@io.github.bams22.outboxer.spring.OutboxRedisConnection` — wins
   even when another bean is `@Primary`;
2. otherwise the unique `StatefulRedisConnection` bean, or the
   `@Primary` one among several;
3. otherwise startup fails fast, naming the candidate beans and the
   fix. Two beans carrying the qualifier fail the same way — exactly
   one may.

Notes:

- Any user-defined connection bean disables the starter-managed
  connection entirely — `event-outboxer.redis.*` becomes inert.
- The starter-created connection (bean name `outboxRedisConnection`)
  carries the qualifier itself, so it resolves deterministically even
  next to unrelated user connections.
- User-defined `EntityLocker` / `MetricsSnapshotCache` beans still
  override the outbox Redis wiring entirely.

### Custom ObjectMapper for serialization

```java
@Bean
public ObjectMapper outboxObjectMapper() {
    return JsonMapper.builder()
        .addModule(new JavaTimeModule())
        .addModule(new KotlinModule.Builder().build())
        .build();
}
```

### Custom TaskDecorator for context propagation

```java
@Bean
public TaskDecorator myOutboxTaskDecorator() {
    return runnable -> {
        String tenantId = TenantContext.current();
        return () -> {
            TenantContext.set(tenantId);
            try { runnable.run(); }
            finally { TenantContext.clear(); }
        };
    };
}
```

### Custom FailureHandler (global or per type)

Register the chain with `@OutboxFailureHandler` (ADR-0030). The
builder's terminators (`withExponentialBackoff`, `withFixedDelay`,
`withNoRetry`) return the chain — there is no `build()`:

```java
import org.slf4j.event.Level;
import io.github.bams22.outboxer.api.handle.builtin.MaxRetriesFailureHandler.ExhaustedAction;

@Bean
@OutboxFailureHandler                       // global chain (precedence 4)
FailureHandler<Object> outboxFailures() {
    return FailureHandlers.builder()
        .withLogging(Level.WARN)
        .withMaxAttempts(5, ExhaustedAction.DISABLE)
        .withExponentialBackoff(
            Duration.ofSeconds(30), 2.0, Duration.ofHours(2), 0.2);
}

@Bean
@OutboxFailureHandler({"SEND_EMAIL", "SEND_SMS"})   // per-type chain (precedence 2)
FailureHandler<Object> notificationFailures() {
    return FailureHandlers.builder()
        .withMaxAttempts(20, ExhaustedAction.DELETE)
        .withFixedDelay(Duration.ofMinutes(1));
}
```

Exactly one bean may claim a slot (the global chain, or one event
type); a second claim fails startup naming both beans. The legacy
forms still work: a bean named `outboxDefaultFailureHandler` for the
global chain and a `@Bean("outboxPerTypeFailureHandlers")
Map<String, FailureHandler<?>>` for per-type chains. A `FailureHandler`
bean without the annotation or a legacy name is not registered — the
starter logs a WARN listing such beans (ignore it when the bean is
returned from `EventHandler.failureHandler()`).

### Custom OutboxListener

```java
@Component
public class AuditListener implements OutboxListener {
    private final AuditLogRepository repo;

    @Override
    public void onEventDisabled(EventDisabledInfo info) {
        repo.save(new AuditEntry(
            info.eventId(), "DISABLED", info.reason(), now()));
    }
}
```

### Custom EventHandler.failureHandler()

```java
@Component
public class ValidationHandler implements EventHandler<ValidationPayload> {
    public static final EventType<ValidationPayload> VALIDATE =
        EventType.of("VALIDATE", ValidationPayload.class);

    @Override
    public EventType<ValidationPayload> type() {
        return VALIDATE;
    }

    @Override
    public FailureHandler<ValidationPayload> failureHandler() {
        // validation is not retried
        return new NoRetryFailureHandler<>();
    }
    // ...
}
```

This level wins over every bean and every YAML key (precedence 1).

### Custom OutboxTracer

A user-defined bean replaces both tracing auto-configurations
(ADR-0023) — for a bespoke backend or non-standard span naming:

```java
@Bean
OutboxTracer outboxTracer(OpenTelemetry otel) {
    return new OtelOutboxTracer(otel); // or your own implementation
}
```

---

## Related documents

- [docs/ARCHITECTURE.md](ARCHITECTURE.md) — architectural overview.
- [docs/adr/README.md](adr/README.md) — rationale.


### Acknowledged relay delivery (0.10 migration)

`event-outboxer.relay.stream.acknowledged-bindings` lists allowed outputs for the built-in
Kafka sender. Each requires an explicit Kafka binder, `producer.sync=true`, and binding-level
`producer.configuration.acks=all` (or `1`). Other binders/configurations require an
`AcknowledgedStreamSender` bean. See [relay migration](modules/event-outboxer-relay-spring-cloud-stream.md#delivery-guarantees-and-migration).

Rename `event-outboxer.relay.stream.per-key-ordering` to
`event-outboxer.relay.stream.serialize-per-key` when upgrading. Spring Boot ignores
the old property. If you previously set it to `true`, leaving it unchanged disables
per-key locking.

Stale-claim sweeping is worker-local and excludes queued/running claims. Its threshold no longer
applies to peer workers; orphan recovery handles dead peers. One sweep processes at most
`maintenance.reclaim-batch-size` rows per tick. Retention processes at most 16 batches per table
per tick. Heartbeat uses a dedicated scheduler thread; JDBC pool availability and timeouts still
apply. The existing queue capacity bounds prefetch; queue wait does not consume handler runtime.
