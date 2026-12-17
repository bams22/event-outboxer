# event-outboxer-api

The public API — the only module application code should program
against. Publisher, handler and listener contracts, the failure-handler
chain, domain value objects and the exception hierarchy. No Spring, no
Jackson, no JDBC; the leaf of the dependency graph.

| | |
|---|---|
| Coordinates | `io.github.bams22:event-outboxer-api` |
| Java packages | `io.github.bams22.outboxer.api.*`, `…outboxer.domain.*`, `…outboxer.domain.exception.*` |
| Depends on | `slf4j-api`, `jspecify` (compile-scope, transitive by design — ADR-0018) |
| Who adds it | Usually nobody directly — it arrives transitively via the starter or core |

## Why it exists

Splitting the contracts from the engine keeps the surface applications
compile against small and stable: your handlers and publishers depend
on interfaces and records only, while the engine
([core](event-outboxer-core.md)) and adapters evolve behind them.
Every public package is `@NullMarked` (JSpecify), so downstream
nullness checkers work out of the box.

## What it contains

### Publishing (`api.publish`)

- **`EventType<T>`** (`domain`) — the typed key shared by producer and
  handler ([ADR-0031](../adr/0031-typed-event-key.md)): `EventType.of("SEND_EMAIL", SendEmailPayload.class)`
  carries the stable `event_type` name (≤ 128 characters) and the payload
  class; declare it once as a constant. `EventType.untyped(name)` is the
  escape hatch for producers that only know the name at runtime.
- **`OutboxEventPublisher`** — the entry point you inject and call:
  - `<T> UUID publish(EventType<T> type, T payload)`
  - `<T> UUID publish(EventType<T> type, T payload, Instant runAt)` — delayed events
  - `<T> UUID publish(EventType<T> type, T payload, PublishOptions options)`
  - `List<UUID> publishAll(Collection<? extends PublishRequest<?>> requests)` — fail-fast,
    all-or-nothing; result ids match request order (`PublishRequest.of(type, payload[, options])`).

  A payload that is not an instance of `type.payloadType()` is rejected
  with `PublishValidationException` — reachable only by defeating generics.

  Contract: `publish` **participates in the caller's current
  transaction** ([ADR-0002](../adr/0002-participate-in-client-transaction.md))
  — rollback means the event is never persisted. Outside a transaction
  the `no-transaction-policy` applies (`FAIL` throws
  `NoTransactionException`; `IGNORE` writes anyway — tests only).
- **`PublishOptions`** (record + builder) — optional per-call tuning:
  `runAt` (delay), `priority`, `traceContext` (explicit override),
  `coalescingKey`. Set `coalescingKey` to combine replaceable work.
  Each publish inserts a row and returns its own id. The claim collapses
  due `PENDING` rows with the same `(eventType, coalescingKey)` into one handler
  run — the swept events are reported through
  `OutboxListener.onEventCoalesced`
  ([ADR-0037](../adr/0037-claim-time-dedup-coalescing.md)). A publish
  with a future `runAt` is a separate intent and is never collapsed
  before it is due. This is **not** exactly-once — handlers stay
  idempotent. There is
  deliberately no `lockKey` option: lock keys are derived at handle
  time by the handler ([ADR-0012](../adr/0012-extract-lock-key-on-handler.md)).
- **`PublishRequest`** (record + builder) — one entry of a `publishAll` batch.

### Handling (`api.handle`)

- **`EventHandler<T>`** — the main interface you implement:

  ```java
  @Component
  public class SendEmailHandler implements EventHandler<SendEmailPayload> {
      public static final EventType<SendEmailPayload> SEND_EMAIL =
          EventType.of("SEND_EMAIL", SendEmailPayload.class);   // reused by publisher.publish(SEND_EMAIL, ...)

      @Override public EventType<SendEmailPayload> type() { return SEND_EMAIL; }

      @Override
      public EventOutcome handle(EventContext ctx, SendEmailPayload payload) {
          mailer.send(payload.email());
          return EventOutcome.success();
      }

      @Override
      public String extractLockKey(SendEmailPayload p) {   // optional, default null
          return "customer:" + p.email();                  // serialize per business key
      }
  }
  ```

  Contracts: `type().name()` is a stable natural key in the database —
  never rename it once events exist. **Handlers must be idempotent**
  (at-least-once, [ADR-0015](../adr/0015-at-least-once-semantics.md)).
  An uncaught exception is treated as
  `EventOutcome.Retry(e.getMessage(), null, e)` — no need to wrap
  everything in try/catch. `failureHandler()` (default `null`) lets a
  handler carry its own retry policy, winning over per-type and global
  configuration.
- **`EventContext`** (record) — metadata passed to `handle`: `eventId`,
  `eventType`, `attempt` (1-based), `createdAt`, `claimedAt`,
  `workerId`, `traceContext`. Never carries the payload.
- **`EventOutcome`** (sealed) — exactly four results:

  | Outcome | Meaning |
  |---|---|
  | `success()` | done; event is deleted (or archived) |
  | `retry(reason[, delay][, cause])` | transient failure; chain (or the explicit delay) picks the delay |
  | `fail(reason[, cause])` | permanent failure; straight to `DISABLED`, no retries |
  | `skip(reason)` | successful no-op (idempotency short-circuit); stored like success, reported separately |

  The static factories are the idiomatic way to produce an outcome; the
  records (`Success`, `Retry`, `Fail`, `Skip`) stay public for pattern
  matching.

- **`FailureHandler<T>`** / **`FailureContext<T>`** / **`FailureDecision`**
  — the chain-of-responsibility that turns a failure into
  `RetryAt` / `Disable` / `Delete`
  ([ADR-0007](../adr/0007-failure-handler-chain-of-responsibility.md)).
  Resolution order: handler's own → per-type → global default.
  Implementations must be thread-safe and must *not* fire listener
  callbacks — the engine emits them after the decision is persisted.

### Built-in failure handlers (`api.handle.builtin`)

`FailureHandlers.defaults()` =
`Log(WARN) → MaxRetries(10, DISABLE) → ExponentialBackoff(5s, ×2.0, cap 1h, jitter 0.2)`.
Build custom chains fluently:

```java
FailureHandler<PaymentPayload> fh = FailureHandlers.<PaymentPayload>builder()
    .withLogging(Level.WARN)                 // org.slf4j.event.Level
    .withMaxAttempts(5, MaxRetriesFailureHandler.ExhaustedAction.DISABLE)
    .withExponentialBackoff(Duration.ofSeconds(30), 2.0, Duration.ofHours(2), 0.2);
    // the terminator (withExponentialBackoff / withFixedDelay / withNoRetry)
    // returns the chain — there is no build()
```

With the Spring Boot starter the same knobs are available as YAML
(`event-outboxer.event-types.*.failure.*`) and beans are registered
with `@OutboxFailureHandler` (ADR-0030).

Notes: an explicit `EventOutcome.Fail` bypasses the retry budget and
finalizes immediately; `Retry.delayOverride` wins over any computed
backoff; `NoRetryFailureHandler` disables on first failure (useful for
validation-style handlers).

### Tracking (`api.track`)

**`OutboxEventTracker`** — read-only view of an event by the id
`publish()` returned
([ADR-0038](../adr/0038-event-tracking-by-id-and-bounded-await.md)):

- `state(id)` → `TrackedState`: `PENDING` / `PROCESSING` / `DISABLED`
  for a hot-table row, `ARCHIVED` for an archive row, `ABSENT` for
  neither — processed with the archive off, never committed, purged,
  or unknown; the library cannot tell which.
- `await(id, timeout[, pollInterval])` → sealed `AwaitResult`:
  `Completed(eventId, @Nullable archived)`, `Disabled(event)` or
  `TimedOut(eventId, lastSeen, waited)`. Polls the row by primary key;
  bounded by `timeout`.

Call `await` **after** the publishing transaction commits — inside it
the row is invisible to the engine, and the starter's tracker throws
`AwaitInTransactionException` rather than wait out the timeout. No
handler result value is ever stored: write it to your own table keyed
by `EventContext.eventId()`. `Completed` means the active lookup found
no row. Deletion by policy and coalescing can also produce this result.
Use the business key and processing revision for coalesced tasks.

### Observability (`api.observer`)

**`OutboxListener`** — 26 callbacks, all default no-ops, each with its
own immutable `*Info` record: event lifecycle (`onEventPublished`,
`onEventClaimed`, `onEventProcessed`, `onEventRetryScheduled`,
`onEventDisabled`, `onEventDeleted`, `onEventSkipped`), polling
(`onPollCompleted`, `onPollerSaturated`), failures (`onHandlerError`,
`onUnknownEventType`, `onEventSerializationError`, `onStorageError`,
`onDispatchRejected`), locking (`onLockAcquisitionFailed`,
`onLockReleaseFailed`), worker lifecycle (`onWorkerRegistered`,
`onWorkerGracefulStop`, `onWorkerDeregistered`, `onHeartbeatFailed`),
recovery (`onOrphansReclaimed`, `onStuckHandlerReclaimed`,
`onHandlerAbandoned`), maintenance (`onStaleClaimsSwept`,
`onRetentionPurged`) and `onEngineCrashed` (fatal — the engine does not
self-recover).

Contracts: callbacks run on poller / worker / maintenance threads —
implementations must be thread-safe and fast (offload long work); the
engine isolates listener exceptions, they never affect event
processing. The full callback catalogue with payloads is in
[OBSERVABILITY.md](../OBSERVABILITY.md#outboxlistener-callback-catalogue).

### Domain model (`domain`)

| Type | Role |
|---|---|
| `Event` | full read projection (admin/API views), including `status`, `attempts`, `version`, `dedupKey` and nullable `disabledAt` for the current `DISABLED` period |
| `PendingEvent` | what the publisher writes — payload already serialized, `payloadFormat` recorded |
| `ClaimedEvent` | what the dispatcher processes; carries `claimedVersion` for optimistic locking ([ADR-0014](../adr/0014-optimistic-locking-via-version-field.md)) |
| `ArchivedEvent` | row in the opt-in archive ([ADR-0008](../adr/0008-three-statuses-plus-optional-archive.md)) |
| `EventStatus` | `PENDING` / `PROCESSING` / `DISABLED` |
| `SerializedPayload` | text *or* bytes lane, exactly one set ([ADR-0025](../adr/0025-binary-capable-serializer-spi-and-payload-format.md)); `toString()` never leaks payload content |
| `WorkerId`, `WorkerInfo` | worker identity (`{hostname}-{pid}-{uuid8}`) and registration metadata |

`payloadClass` on the event records is diagnostics only — the
deserialization target is always `EventHandler.payloadType()`.

### Exceptions (`domain.exception`)

All unchecked, rooted at `OutboxException`; operational exceptions
carry an `OUTBOX-XXX` code constant:

| Branch | Codes | Notes |
|---|---|---|
| `PublishException` → `PublishValidationException`, `PublishSerializationException`, `NoTransactionException`, `PublishFailedException` | 101–104 | what `publish()` can throw; catching `PublishException` is enough to roll back |
| `HandleException` → `UnknownEventTypeException`, `PayloadDeserializationException`, `UnknownPayloadFormatException` | 201–203 | engine-side; never thrown back to application code — routed through the failure chain |
| `StorageException` → `EventStoreException`, `WorkerRegistryException` | 302–303 | adapters must wrap native errors into these; OCC conflicts are `false` returns, not exceptions |
| `LockException` → `LockAcquisitionException`, `LockReleaseException` | 401–402 | "busy" is `Optional.empty()`, not an exception |
| `ConfigurationException` → `DuplicateHandlerException`, `InvalidEventTypeConfigException`, `InvariantViolationException`, `NoEventHandlersException`, `NoEventSerializersException` | — | fail-fast at startup |
| `EngineLifecycleException` → `EngineNotStartedException` | — | lifecycle misuse |
| `TrackingException` → `AwaitInTransactionException`, `AwaitInterruptedException` | 501–502 | `OutboxEventTracker.await` inside a transaction / interrupted (flag restored) |

## When to use it

You consume it, always — through the starter or core. Add it
*directly* only if a module of yours (say, a shared `contracts` jar
holding payload DTOs and `EventHandler` implementations) must compile
against the outbox API without dragging the engine in.

## How to use it well

- Payloads are **explicit DTOs** — records with stable field names;
  no lambdas, no method references
  ([ADR-0003](../adr/0003-explicit-dto-payload.md)). Give new fields
  defaults, use `@JsonAlias` for renames, never change a field's type
  (publish a new event type instead) — see
  [CONFIGURATION.md §DTO evolution](../CONFIGURATION.md#dto-evolution-and-rolling-deploys).
- Return `Fail` for permanent errors (a 404 that will never heal),
  `Retry` for transient ones, `Skip` when idempotency detects the work
  is already done — the distinction feeds separate metrics.
- Use `extractLockKey` when events for the same business entity must
  not run concurrently across the fleet; requires configuring an
  [`EntityLocker`](../CONFIGURATION.md#event-outboxerlock) (default `noop`).

## Related

- [SPI module](event-outboxer-spi.md) — the adapter-facing ports.
- [OBSERVABILITY.md](../OBSERVABILITY.md) — listener callback catalogue.
- ADRs: [0003](../adr/0003-explicit-dto-payload.md), [0007](../adr/0007-failure-handler-chain-of-responsibility.md), [0012](../adr/0012-extract-lock-key-on-handler.md), [0013](../adr/0013-outbox-listener-for-observability.md), [0015](../adr/0015-at-least-once-semantics.md), [0018](../adr/0018-jspecify-for-nullness.md), [0021](../adr/0021-dedup-key-single-inflight-per-key.md).
