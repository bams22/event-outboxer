# Testing handlers with `event-outboxer-testkit`

`event-outboxer-testkit` is a test-scope library that provides
deterministic, single-threaded control over the outbox engine. It is
what the library uses to test itself; application authors get the
same tools for their own handler tests — no Testcontainers, no
`@SpringBootTest`, no timing hacks.

## Add the dependency

```xml
<dependency>
    <groupId>io.github.bams22</groupId>
    <artifactId>event-outboxer-testkit</artifactId>
    <scope>test</scope>
</dependency>
```

The testkit brings JUnit 5, AssertJ, the in-memory storage adapter and
the Jackson serializer transitively — nothing else to wire.

## One-minute quick start

```java
@ExtendWith(OutboxExtension.class)
class OrderHandlerTest {

  static final EventType<EmailRequest> SEND_EMAIL = EventType.of("SEND_EMAIL", EmailRequest.class);

  @Test
  void sendsConfirmationEmail(OutboxTestContext outbox) {
    // publish (typed key — the same constant a handler would return from type())
    outbox.publisher().publish(SEND_EMAIL, new EmailRequest("me@x.io"));

    // process synchronously on the current thread
    int dispatched = outbox.manualEngine().tick();
    assertThat(dispatched).isEqualTo(1);

    // assert the state
    assertThatStore(outbox.eventStore()).hasTotalPending(0);
    assertThat(outbox.recording().processed()).hasSize(1);
  }
}
```

The extension injects a fresh `OutboxTestContext` per test. Default
wiring: in-memory store, in-memory worker registry, noop locker,
Jackson serializer, `SettableClock.atSystemNow()`, empty handler set,
`no-transaction-policy=IGNORE`, `RecordingOutboxListener` pre-attached.

## Components

### `OutboxTestContext` — builder + facade

The extension uses the default builder. If you need handlers or
custom configuration, build a context yourself and skip the extension
(or stop auto-wiring and customise via `@BeforeEach`):

```java
OutboxTestContext outbox = OutboxTestContext.builder()
    .handler(new SendEmailHandler(mockMailer))
    .defaultEventTypeConfig(
        EventTypeConfig.defaults().toBuilder()
            .handlerMaxRuntime(Duration.ofMillis(50))
            .lockWait(Duration.ZERO)   // a budget below the 100 ms default wait needs this (ADR-0035)
            .build())
    .clock(SettableClock.atEpoch())
    .build();
```

Every collaborator the engine uses is exposed on the context so your
assertions can reach it: `eventStore()`, `workerRegistry()`,
`entityLocker()`, `clock()`, `publisher()`, `tracker()`,
`manualEngine()`, `recording()` (the `RecordingOutboxListener`),
`workerInfo()`.

`tracker()` is an `OutboxEventTracker` over the context's store
([ADR-0038](adr/0038-event-tracking-by-id-and-bounded-await.md)).
The testkit has no archive, so a processed event reads
`TrackedState.ABSENT` and `await` returns `Completed` with
`archived() == null`.

### `SettableClock`

A thread-safe mutable `Clock`. Used by every collaborator in the
context so you can time-travel without `Thread.sleep`.

```java
outbox.clock().advance(Duration.ofSeconds(10));
outbox.clock().set(Instant.parse("2026-05-01T12:00:00Z"));
```

### `ManualEngine`

Synchronous step-through driver. Unlike `OutboxEngine`, nothing runs
on background threads — every `tick()` call claims + dispatches a
batch on the calling thread, deterministically.

| Method | What it does |
|---|---|
| `tick()` | Claim + dispatch for every registered type; returns total dispatched. |
| `tick(type, batchSize)` | Claim + dispatch only for one type. |
| `tickHeartbeat()` | One heartbeat write. |
| `tickOrphanRecovery()` | One orphan-recovery pass. |
| `tickWatchdog()` | One watchdog pass — force-reclaims in-flight entries past `handlerMaxRuntime`. |

### `RecordingOutboxListener`

Captures every one of the 28 `OutboxListener` callbacks into
`CopyOnWriteArrayList`s keyed by type. Snapshot any list to assert on
the full sequence of events the engine emitted:

```java
assertThat(outbox.recording().published()).hasSize(1);
assertThat(outbox.recording().retryScheduled())
    .singleElement()
    .satisfies(info -> assertThat(info.attempts()).isEqualTo(1));
```

See the [OutboxListener callback catalogue](OBSERVABILITY.md#outboxlistener-callback-catalogue)
for the full list of accessor methods.

### `EventAssertions` — AssertJ entry point

```java
import static io.github.bams22.outboxer.testkit.assertions.EventAssertions.assertThatStore;

assertThatStore(outbox.eventStore())
    .hasEvent(id)
    .withStatus(EventStatus.PROCESSING)
    .withAttempts(0)
    .withLastFailReason("transient");

assertThatStore(outbox.eventStore())
    .hasNoEvent(otherId)
    .hasTotalPending(0)
    .hasTotalDisabled(1);
```

### Verify payloads from previous releases

Keep a sample of each persisted payload together with its original
format id. Use the same read registry as the new deployment. Check
required fields explicitly, because missing fields can deserialize
to null or a primitive default.

```java
EventAssertions.assertPayloadCompatible(
        orderHandler,
        serializers,
        "jackson-json",
        SerializedPayload.ofText("{\"orderId\":\"ord-7\"}"),
        order -> assertThat(order.orderId()).isEqualTo("ord-7"));
```

The assertion uses `orderHandler.payloadType()` without running the
handler. Use `SerializedPayload.ofBytes(...)` for a binary fixture.
The [PostgreSQL example](../examples/spring-boot-postgres/README.md)
also tests concurrent deliveries, a rolled-back business insert and
replay with the same event id.

## Three recipe patterns

### Recipe 1 — verify handler runs on Success

```java
@Test
void handlerRunsOnce(OutboxTestContext outbox) {
  AtomicInteger invocations = new AtomicInteger();
  OutboxTestContext ctx =
      OutboxTestContext.builder()
          .handler(simpleHandler(ORDER, p -> {      // ORDER = EventType.of("ORDER", OrderCreated.class)
            invocations.incrementAndGet();
            return EventOutcome.success();
          }))
          .build();

  UUID id = ctx.publisher().publish(ORDER, new OrderCreated("o-1"));
  ctx.manualEngine().tick();

  assertThat(invocations).hasValue(1);
  assertThatStore(ctx.eventStore()).hasNoEvent(id);
}
```

### Recipe 2 — verify retry-then-disable after N attempts

This exercises the `FailureHandler` chain end-to-end. The handler
always throws; after `max-attempts` the chain switches from `RetryAt`
to `Disable`. Advance the clock between ticks so each retry becomes
eligible.

```java
@Test
void disabledAfterThreeAttempts() {
  OutboxTestContext ctx =
      OutboxTestContext.builder()
          .defaultFailureHandler(
              FailureHandlers.<Object>builder()
                  .withMaxAttempts(3, MaxRetriesFailureHandler.ExhaustedAction.DISABLE)
                  .withFixedDelay(Duration.ofSeconds(1)))
          .handler(simpleHandler(FLAKY, p -> {      // FLAKY = EventType.of("FLAKY", String.class)
            throw new RuntimeException("nope");
          }))
          .clock(SettableClock.atEpoch())
          .build();

  UUID id = ctx.publisher().publish(FLAKY, "payload");

  for (int i = 0; i < 3; i++) {
    ctx.manualEngine().tick();              // attempt
    ctx.clock().advance(Duration.ofSeconds(2));
  }

  assertThatStore(ctx.eventStore())
      .hasEvent(id)
      .withStatus(EventStatus.DISABLED)
      .withAttempts(3);
  assertThat(ctx.recording().retryScheduled()).hasSize(2);
  assertThat(ctx.recording().disabled()).hasSize(1);
}
```

### Recipe 3 — verify watchdog force-reclaims a stuck handler

```java
@Test
void watchdogReclaimsStuckHandler() {
  EventTypeConfig fastDeadline =
      EventTypeConfig.defaults().toBuilder()
          .handlerMaxRuntime(Duration.ofSeconds(1))
          .build();

  // A handler that never returns — simulate with a latch in your real code.
  OutboxTestContext ctx =
      OutboxTestContext.builder()
          .defaultEventTypeConfig(fastDeadline)
          .handler(simpleHandler(SLOW, p -> EventOutcome.success()))
          .clock(SettableClock.atEpoch())
          .build();

  // Run tick() on a separate thread in your real test; here we simulate by
  // registering the in-flight record directly and advancing time past the deadline.
  ctx.clock().advance(Duration.ofSeconds(5));
  ctx.manualEngine().tickWatchdog();

  assertThat(ctx.recording().stuckReclaimed()).isNotEmpty();
}
```

In production tests the "stuck" handler is typically blocked on a
`CountDownLatch` acquired in another thread; the pattern above is the
declarative shape of the assertion.

## Interop with `@SpringBootTest`

`OutboxTestContext` is Spring-free. For integration tests that boot
the full Spring context (for example, to exercise
`@Transactional publish()`), use `@SpringBootTest` with
Testcontainers instead — the starter auto-configures the same
collaborators your application sees in production, and you assert via
the injected `OutboxEventPublisher`, `EventStore` etc. directly. See
`event-outboxer-spring-boot-starter/src/test/java/io/github/bams22/outboxer/spring/PostgresStarterIT.java`
for a worked example.

To wait for an event the running engine processes in the background,
inject the `OutboxEventTracker` bean instead of `Thread.sleep` or a
hand-rolled poll of `EventStore.findById`. Publish in a transaction
that **commits** (a `@Transactional` service method, not a
`@Transactional` test method — the row is invisible to the engine until
commit, and `await` inside a transaction throws
`AwaitInTransactionException`), then wait:

```java
@Autowired OrderService orders;          // @Transactional placeOrder(...) returns the event id
@Autowired OutboxEventTracker tracker;

@Test
void orderPlacedIsProcessed() {
    UUID id = orders.placeOrder(new Order("ord-1"));

    assertThat(tracker.await(id, Duration.ofSeconds(10)))
        .isInstanceOf(AwaitResult.Completed.class);
}
```

`Disabled` tells you the handler gave up (with `lastFailReason`),
`TimedOut` that nothing finished in time — so a failing test says which.
Lower `event-outboxer.tracker.poll-interval` and the event types'
`poll-min-interval` / `poll-max-interval` in test properties to keep
such tests fast. `PostgresTrackerITBase` in the starter's tests is a
worked example.

## Admin UI checks

The [admin UI](modules/event-outboxer-admin-ui.md) ships its assets in the
JAR. The normal Maven build needs only the Java toolchain. To run the
servlet tests, including integration with a host security configuration,
run this command from the repository root.

```bash
./mvnw -B -ntp -pl event-outboxer-admin-ui -am verify -P it
```

The optional [browser suite](../event-outboxer-admin-ui/src/test/browser/admin-ui.test.cjs)
uses Playwright with Chromium and fixture responses. It checks the
sign-in form, token headers, event navigation and confirmation dialogs.
[Stream Relay](STREAM_RELAY_ADMIN.md) cases cover feature visibility,
empty pages with a continuation and retrying the same confirmation after
a lost response. [Bulk job](STREAM_RELAY_ADMIN.md#bulk-jobs) cases
cover preparation and confirmation, rate changes, pausing and draining,
stale controls, polling, item pages and mobile layouts. These tests run
without contacting a real service.
With Node.js available, use a temporary directory for the test dependency.

```bash
tools=$(mktemp -d)
npm install --prefix "$tools" playwright
"$tools/node_modules/.bin/playwright" install chromium
NODE_PATH="$tools/node_modules" node --test event-outboxer-admin-ui/src/test/browser/admin-ui.test.cjs
```

To use an existing compatible Chromium executable, skip the browser
installation and set `CHROMIUM_PATH` to its absolute path.

## Bulk relay jobs

`BulkRelayClusterIT` starts two worker contexts and a publish-only admin
against the same PostgreSQL database. The test suspends delivery, restarts
both workers with a paused job and verifies the IDs after resuming.
`PostgresRelayJobStoreIT` checks the shared permit budget with a controlled
database clock, including concurrent claims and retries.

Run the storage test below after installing the reactor locally to exercise
a million matching originals. It loads a disposable archive, builds the
selection in pages of 500, verifies that no copy was enqueued before
confirmation and checks a bounded cleanup transaction. The test measures
storage work only. It does not publish to a broker.

```bash
./mvnw -B -ntp -pl event-outboxer-storage-postgres -P it verify \
  -Dit.test=PostgresRelayJobStoreIT#largeSelectionsUseBoundedReadsAndRetainTheOriginalArchiveTime \
  -Doutboxer.test.bulk.rows=1000000
```

## Related documents

- [docs/OBSERVABILITY.md](OBSERVABILITY.md) — what the engine emits at
  runtime; test these signals by asserting on `recording()`.
- [docs/CONFIGURATION.md](CONFIGURATION.md) — property reference; every
  setter on the builder maps to a `event-outboxer.*` property.
