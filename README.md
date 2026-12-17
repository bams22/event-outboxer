# event-outboxer

[![CI](https://github.com/bams22/event-outboxer/actions/workflows/ci.yml/badge.svg?branch=main)](https://github.com/bams22/event-outboxer/actions/workflows/ci.yml)
[![License: Apache 2.0](https://img.shields.io/badge/License-Apache%202.0-blue.svg)](LICENSE)

Embedded transactional outbox for Java 25 / Spring Boot 3.5.6 / PostgreSQL 15.

A library for asynchronous event-driven processing with atomicity guarantees
between business transactions and event persistence. Inspired by
[db-scheduler](https://github.com/kagkarlsson/db-scheduler) and
[jobrunr](https://github.com/jobrunr/jobrunr), but purpose-built for the
Transactional Outbox pattern.

## Key properties

- **Atomicity**: `publish()` participates in the caller's current transaction
  via `TransactionAwareDataSourceProxy`. Business data and events commit or
  roll back together — no inconsistency windows.
- **Storage-agnostic core**: the engine knows nothing about the database;
  the `EventStore` port is implemented in separate modules (PostgreSQL in
  MVP, other backends are pluggable).
- **Per-event-type isolation**: each `EventHandler` gets its own
  `ThreadPoolTaskExecutor` and poller — a slow type cannot block a fast one.
- **Distributed-safe**: `SELECT FOR UPDATE SKIP LOCKED` + optimistic locking
  via a `version` column + heartbeat/lease in a separate `event_outboxer.workers`
  table for detecting crashed workers.
- **Per-entity serialization**: a handler that declares `extractLockKey`
  runs one event per key at a time across the whole fleet, through a
  pluggable `EntityLocker` — a lease table or `pg_advisory_lock` on
  PostgreSQL, Lettuce or Redisson on Redis/KeyDB. A busy key is waited
  out for a bounded `lock-wait` (100 ms by default) before the event
  goes back to the backlog.
- **At-least-once**: handlers must be idempotent. Exponential backoff with
  jitter, attempt limits, DISABLED status for poison events. The
  [PostgreSQL example](examples/spring-boot-postgres/README.md#how-duplicate-delivery-works)
  shows how to commit a deduplication marker and the business write together.
- **Composable failure handling**: `FailureHandler<T>` chain (log →
  max-retries → backoff) — configured per event type in YAML
  (`event-outboxer.event-types.*.failure.*`) or as `@OutboxFailureHandler`
  beans; each handler type may have its own policy.
- **[Per-event tracing](docs/CONFIGURATION.md#per-event-tracing)** lets each
  handler continue the producer trace or start a linked trace per attempt.
  The automatic mode uses the scheduled delay. The Spring Boot stream relay
  defaults to linked traces. Optional adapters support
  OpenTelemetry (`event-outboxer-tracing-otel`, works with the OTel Java
  agent) and Micrometer Tracing (`event-outboxer-tracing-micrometer`),
  both auto-detected by the starter.
- **Track an event by its id**: the id returned by `publish()` is the
  handle — `OutboxEventTracker` offers a status lookup and a bounded,
  database-polled await, on any instance. `Completed` means the active row
  disappeared. A coalesced event can disappear before its representative
  runs. Check business state to confirm success
  ([ADR-0038](docs/adr/0038-event-tracking-by-id-and-bounded-await.md)).
- **[Inspect pending types](docs/OBSERVABILITY.md#pending-event-types)** to
  spot overdue work and see which types this instance polls.
- **[Admin UI](docs/modules/event-outboxer-admin-ui.md)** for Spring MVC
  applications. Inspect events and worker heartbeats, re-enable failed
  events or replay archive entries in a browser.
- **Deep Spring Boot integration**: MDC / tracing / security-context
  propagation via `ContextPropagatingTaskDecorator`, graceful shutdown
  through `SmartLifecycle`.

## Scope

**Fits well for**: atomicity within a single service (or its replicas) —
when you need to save business data and schedule background work atomically.
Examples: "save the order and send the confirmation email", "update the user
and invalidate the cache", splitting heavy calculations into background
steps.

**Not suitable for**: cross-service messaging. If an event must reach another
service, use a broker (Kafka, RabbitMQ); the library provides an integration
point via a handler that publishes to the broker — shipped ready-made as
[`event-outboxer-relay-spring-cloud-stream`](docs/modules/event-outboxer-relay-spring-cloud-stream.md)
for Spring Cloud Stream binders. Shared DB between services
is an anti-pattern and is explicitly not supported.

## Quick start

```xml
<dependencyManagement>
    <dependencies>
        <dependency>
            <groupId>io.github.bams22</groupId>
            <artifactId>event-outboxer-bom</artifactId>
            <version>${outboxer.version}</version>
            <type>pom</type>
            <scope>import</scope>
        </dependency>
    </dependencies>
</dependencyManagement>

<dependencies>
    <dependency>
        <groupId>io.github.bams22</groupId>
        <artifactId>event-outboxer-spring-boot-starter</artifactId>
    </dependency>
    <dependency>
        <groupId>io.github.bams22</groupId>
        <artifactId>event-outboxer-storage-postgres</artifactId>
    </dependency>
    <dependency>
        <groupId>io.github.bams22</groupId>
        <artifactId>event-outboxer-lock-postgres-lease</artifactId>
    </dependency>
</dependencies>
```

```yaml
# application.yml
event-outboxer:
  storage:
    type: postgres          # required — there is no default (ADR-0020)
  lock:
    type: postgres-lease    # only if handlers use extractLockKey; default is noop
```

JSON via Jackson comes with the starter — nothing to add for
serialization; for Protobuf see
[`event-outboxer-serializer-protobuf`](docs/modules/event-outboxer-serializer-protobuf.md).

The locker above is needed only when a handler declares
`extractLockKey(...)` — `lock.type` defaults to `noop`. On PostgreSQL the
recommended choice is the lease table
([`-lock-postgres-lease`](docs/modules/event-outboxer-lock-postgres-lease.md):
pgBouncer-safe, no pinned connections, TTL honoured);
[`-lock-postgres-advisory`](docs/modules/event-outboxer-lock-postgres-advisory.md)
trades those for immediate release on a clean crash. A fleet that
coordinates through Redis/KeyDB takes either
[`-lock-redis`](docs/modules/event-outboxer-lock-redis.md) (Lettuce,
`SET NX PX` with a fencing-token release) or
[`-lock-redisson`](docs/modules/event-outboxer-lock-redisson.md), which
takes an `RLock` on the `RedissonClient` the application already runs —
its topologies, its connection management. Pick one per fleet: two
backends do not see each other's keys.

With `flyway-core` and `flyway-database-postgresql` on the classpath the
starter migrates the outbox schema through **its own Flyway instance**
(ADR-0028): every shipped migration is applied automatically, the
history table lives inside `event_outboxer`, and nothing has to be
added to `spring.flyway.locations`. Point it at a dedicated DDL role
with `event-outboxer.flyway.url` / `user` / `password` if the
application role must not own DDL.

**Transaction boundary.** Use the same transaction manager and
`DataSource` for the business write and the outbox. With multiple
managers, name the right one on `@Transactional` and test that both rows
disappear on rollback. The `FAIL` guard only checks for an active Spring
transaction. A separate auto-commit connection can still persist the
event after the business write rolls back. See [ADR-0002](docs/adr/0002-participate-in-client-transaction.md).

**Upgrading from 0.10.0.** Existing Flyway installations need the
[one-time checksum update](docs/STORAGE.md#upgrading-flyway-history-from-0100)
before starting 0.11, even with archiving disabled. Liquibase accepts
the original checksums. If using the archive, pause replay, apply V010
and drain attempts from both versions before resuming replay. See the
[archive upgrade procedure](docs/STORAGE.md#upgrading-an-archive-to-011).
**Upgrading to 0.12.** Plan the [V011–V014 index builds](docs/STORAGE.md#relay-administration-rollout)
and [V015–V016 disabled retention rollout](docs/STORAGE.md#disabled-retention-rollout)
before deployment. Both can block writes even with the features off.
Pause automatic `DISABLED` cleanup on all older instances first. After
the upgrade, [set recovery windows per type](docs/CONFIGURATION.md#event-outboxerretention).

```java
@Service
@RequiredArgsConstructor
public class OrderService {
    private final OrderRepository orderRepository;
    private final OutboxEventPublisher publisher;

    @Transactional
    public void createOrder(CreateOrderCommand cmd) {
        Order order = orderRepository.save(Order.from(cmd));
        publisher.publish(
            SendOrderConfirmationHandler.SEND_ORDER_CONFIRMATION,   // typed key: name + payload class
            new SendOrderConfirmationPayload(order.id(), order.email())
        );
        // if the transaction rolls back, the event is NOT persisted
    }
}

@Component
@RequiredArgsConstructor
public class SendOrderConfirmationHandler
        implements EventHandler<SendOrderConfirmationPayload> {

    public static final EventType<SendOrderConfirmationPayload> SEND_ORDER_CONFIRMATION =
        EventType.of("SEND_ORDER_CONFIRMATION", SendOrderConfirmationPayload.class);

    private final EmailService emailService;

    @Override public EventType<SendOrderConfirmationPayload> type() { return SEND_ORDER_CONFIRMATION; }

    @Override
    public EventOutcome handle(EventContext ctx, SendOrderConfirmationPayload p) {
        emailService.send(p.email(), "Order " + p.orderId() + " confirmed");
        return EventOutcome.success();
    }
}
```

**What `handle()` may return.** `EventOutcome` is sealed with four
cases:

- `success()` — done; the row is deleted (or archived when the archive
  is enabled).
- `skip(reason)` — successful no-op: the handler found the work already
  done through another path. Stored like success, counted separately.
- `retry(reason[, delay][, cause])` — transient, "try again later". The
  failure chain decides whether and when (default
  `Log → MaxRetries(10) → ExponentialBackoff`); an explicit `delay` only
  sets *when* the next attempt runs and still counts toward the attempt
  cap.
- `fail(reason[, cause])` — permanent. No further attempts: the event
  goes to `DISABLED` whatever the chain, for an operator to inspect
  through the admin surface.

An uncaught exception is treated as `retry(ex.getMessage(), ex)` and is
additionally reported as a handler error (listener callback, metric).
Rule of thumb: throw for the unexpected, `retry` for an expected deferral
(rate limit, upstream not ready yet), `fail` for the hopeless.

**Evolving events that are already stored.** Two identifiers are
load-bearing and must never change once events written with them may
exist: the event type name (`EventType.of("SEND_ORDER_CONFIRMATION", …)`,
stored as `event_type`, used to find the handler) and the serializer's
`format()` id (stored as `payload_format`, used to pick the
deserializer). Everything else is free to move:

- **Renaming or moving the payload DTO is safe.** Deserialization always
  targets the class in the handler's `EventType`, never the stored
  `payload_class`; that column is publish-time diagnostics only
  ([ADR-0003](docs/adr/0003-explicit-dto-payload.md),
  [ADR-0025](docs/adr/0025-binary-capable-serializer-spi-and-payload-format.md)).
- **Evolve the DTO additively.** With the default Jackson settings
  ([ADR-0011](docs/adr/0011-jackson-json-only-in-mvp.md)) adding and
  removing fields is tolerated; a renamed field reads as `null`/default
  in old events, and a changed field type fails to parse, so such an
  event travels the failure chain into `DISABLED`. Use the testkit to
  [check saved payloads](docs/TESTING.md#verify-payloads-from-previous-releases)
  against the current handler before deploying a change.

## Versions

> [!WARNING]
> **0.1.0 and 0.2.0 are deprecated — do not use them in new code.**
> Both were published before the architecture settled: they predate the
> binary-capable serializer SPI (ADR-0025), the tracing SPI and its two
> adapters (ADR-0023), the admin surfaces (ADR-0019) and the split of
> the PostgreSQL locker into lease and advisory adapters (ADR-0022).
> Start on **0.3.0** or later.

Maven Central coordinates are immutable, so `0.1.0` and `0.2.0` stay
resolvable forever — they are deprecated by policy, not withdrawn. No
fixes or backports will be published for them; the upgrade path is
`0.3.0`, whose breaking changes are enumerated in
[CHANGELOG.md](CHANGELOG.md).

The project is pre-1.0: minor versions may break API and SPI until
`1.0.0`, and every break is listed under **Breaking** in the changelog.

### Retired coordinates

| Removed in | Artifact | Replacement |
|------------|----------|-------------|
| 0.3.0 | `event-outboxer-lock-postgres` | `event-outboxer-lock-postgres-advisory` (same `pg_advisory_lock` semantics, renamed) |

`event-outboxer-lock-postgres` still publishes as a *relocation stub*:
depending on it resolves `-advisory` automatically and prints a build
warning naming the replacement. The stub is not part of
`event-outboxer-bom` — switch the coordinate explicitly.

The relocation targets `-advisory` because it preserves behaviour. The
new PostgreSQL default is the lease-table locker
`event-outboxer-lock-postgres-lease`
([ADR-0022](docs/adr/0022-lease-table-postgres-entity-locker.md)) —
moving to it means applying migration V005 and setting
`event-outboxer.lock.type: postgres-lease`, so it is a deliberate
migration rather than a coordinate swap.

## Admin UI

From 0.12, add `io.github.bams22:event-outboxer-admin-ui` to a Spring MVC
application using the outbox BOM. The UI is disabled by default.
Choose a [dedicated Basic account](docs/modules/event-outboxer-admin-ui.md#basic)
or [application token](docs/modules/event-outboxer-admin-ui.md#application-token),
then open `/outbox-ui/` on the application port. Both modes allow writes
and access to event payloads. Use HTTPS in production.

For Spring Cloud Stream, [enable Stream Relay](docs/STREAM_RELAY_ADMIN.md)
to find messages by binding, time and a JSON field. Republish creates
new outbox IDs and leaves the originals archived. Check the current
destination first. All current subscribers can process the copies.
For larger selections, prepare a [bulk job](docs/STREAM_RELAY_ADMIN.md#bulk-jobs)
across all archive pages, check the exact count and confirm a rate.
Operators can pause the job or change its speed while it runs.

Try the `admin-ui` profile in the
[PostgreSQL example](examples/spring-boot-postgres/README.md).

## Observability at a glance

When Spring Boot Actuator is on the classpath, the starter auto-wires
a health endpoint at `GET /actuator/health/outbox` (engine state +
backlog totals + worker id) and — when a `MeterRegistry` bean is
present — a full set of Micrometer counters / timers / summaries
prefixed `event_outboxer.*` (per-`event_type` tags on every signal),
plus an `event_outboxer.engine.state{state=...}` gauge for
metric-based alerting. For k8s deployments that probe only
`/actuator/health/liveness` and `/actuator/health/readiness`, opt in
to probe integration with `event-outboxer.health.probe-groups: [readiness]`
so rolling restarts drain in-flight handlers automatically. Both the
DB schema (`event_outboxer` by default) and the metric prefix are
configurable via `event-outboxer.storage.schema` and `event-outboxer.metrics.prefix`
so the library never clashes with siblings in the same deployment.
See [docs/OBSERVABILITY.md](docs/OBSERVABILITY.md) for the field-level
health reference, the metrics catalogue, the k8s probe playbook and
seven troubleshooting recipes.

## Documentation

- [Architecture](docs/ARCHITECTURE.md) — overview, module layout,
  key components and data flows.
- [Module reference](docs/modules/README.md) — one page per Maven
  module: purpose, when to use it, how to configure it.
- [Configuration](docs/CONFIGURATION.md) — full `application.yml`
  reference.
- [Storage: PostgreSQL](docs/STORAGE.md) — database schema, key queries,
  migrations.
- [Observability](docs/OBSERVABILITY.md) — health indicator, Micrometer
  metrics table, `OutboxListener` callback catalogue, troubleshooting
  playbook.
- [Testing](docs/TESTING.md) — using `event-outboxer-testkit` to write
  deterministic handler tests without Testcontainers.
- [Glossary](docs/GLOSSARY.md) — definitions (event, claim, lease,
  orphan, etc.).
- [Architecture Decision Records](docs/adr/README.md) — rationale for
  every significant design decision.
- [Artifacts](ARTIFACTS.md) — module matrix: which jars to add for
  each use case, compatibility, coordinates.
- [Changelog](CHANGELOG.md) — release notes.

## Example

A runnable Spring Boot 3 + PostgreSQL example lives at
[`examples/spring-boot-postgres/`](examples/spring-boot-postgres/). One
`docker compose up` and `mvn spring-boot:run` is enough — see its
[README](examples/spring-boot-postgres/README.md) for the full walkthrough.

## References and inspiration

- [db-scheduler](https://github.com/kagkarlsson/db-scheduler) — minimalist
  job scheduler (single-table design, polished polling, excellent test
  helpers).
- [jobrunr](https://github.com/jobrunr/jobrunr) — rich job framework
  (built-in dashboard, state machine, listener pattern).

## License

See [LICENSE](LICENSE).
