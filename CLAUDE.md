# CLAUDE.md

Guidance for Claude Code (claude.ai/code) when working in this repository.

## Project overview

`event-outboxer` is an open-source Java library implementing the
**Transactional Outbox** pattern for modern Spring Boot services. It is
an embedded, per-service outbox (not a cross-service shared-DB bridge —
see [ADR-0001](docs/adr/0001-local-embedded-outbox-scope.md)).

Architecture is fully designed before implementation — see
[docs/](docs/) and the 41 ADRs in [docs/adr/](docs/adr/). Treat the
ADRs as the source of truth: if implementation must deviate from an
ADR, amend the ADR in the same PR.

## Stack

- **Java 25 baseline (LTS)** — `maven.compiler.release=25`, enforced by
  `maven-enforcer-plugin` (`requireJavaVersion [25,)`). Virtual threads
  (`event-outboxer.handler-executor.type=virtual`) work natively and
  are pin-free thanks to JEP 491. See
  [ADR-0017](docs/adr/0017-java-25-and-spring-boot-3-5-baseline.md).
- **Spring Boot 3.5.6** pinned via `spring-boot-dependencies` BOM
  (source of truth for Spring, Jackson, Micrometer, SLF4J, Logback
  versions).
- **Maven 3.9+**.
- PostgreSQL 15+, KeyDB 6 / Redis 7 (adapter-level).
- JUnit 5 + AssertJ + Testcontainers for testing.

## Module layout (22 published modules + 1 relocation stub + 1 unpublished harness)

```
event-outboxer (parent pom)
├── event-outboxer-bom                     versions-only BOM for consumers
├── event-outboxer-api                     public API: publisher, tracker, handler, listener, domain, exceptions
├── event-outboxer-spi                     ports for adapters (EventStore, WorkerRegistry, ...)
├── event-outboxer-core                    engine (NO Spring dependency, enforced by banned-deps)
├── event-outboxer-storage-inmemory        TEST infrastructure: contract tests, testkit, @Import test config (ADR-0020)
├── event-outboxer-storage-postgres        PostgreSQL adapter (plain JDBC + ConnectionSupplier SPI)
├── event-outboxer-serializer-jackson      Jackson EventSerializer + JacksonObjectMapperFactory
├── event-outboxer-serializer-protobuf     Protobuf EventSerializer (schema-first Message payloads, ADR-0026)
├── event-outboxer-lock-postgres-advisory  pg_advisory_lock EntityLocker (postgres-advisory opt-out)
├── event-outboxer-lock-postgres-lease     lease-table EntityLocker — PostgreSQL default (ADR-0022)
├── event-outboxer-lock-postgres           pom-only relocation stub → -lock-postgres-advisory (retired coordinate, no code)
├── event-outboxer-lock-redis              Redis/KeyDB EntityLocker (Lettuce)
├── event-outboxer-lock-redisson           Redis/KeyDB EntityLocker over a Redisson RLock (ADR-0036)
├── event-outboxer-cache-redis             Redis/KeyDB MetricsSnapshotCache (Lettuce)
├── event-outboxer-metrics-micrometer      MicrometerOutboxListener
├── event-outboxer-tracing-otel            OpenTelemetry OutboxTracer (ADR-0023)
├── event-outboxer-tracing-micrometer      Micrometer Tracing OutboxTracer (ADR-0023)
├── event-outboxer-relay-spring-cloud-stream  StreamOutboxPublisher, relay handler and optional administration (ADR-0032, ADR-0040)
├── event-outboxer-admin-actuator          Actuator endpoint over OutboxAdmin SPI
├── event-outboxer-admin-rest              opt-in REST controller over OutboxAdmin SPI
├── event-outboxer-admin-ui                opt-in Spring MVC console over shared admin operations (ADR-0039)
├── event-outboxer-testkit                 SettableClock, ManualEngine, assertions
├── event-outboxer-spring-boot-starter     autoconfiguration + SmartLifecycle + TX integration
└── event-outboxer-benchmark               NEVER PUBLISHED: load/invariant harness over the starter + PG (ADR-0034)
```

Java package layout mirrors modules 1-to-1 under
`io.github.bams22.outboxer.*` — see
[ADR-0016](docs/adr/0016-maven-module-structure.md).

## Commands

Always invoke Maven through the bundled wrapper (`./mvnw`). The wrapper
is pinned to Maven 3.9.12 in `.mvn/wrapper/maven-wrapper.properties`;
it downloads the distribution automatically on first use and caches
it under `~/.m2/wrapper`. Do NOT use a system-installed `mvn` — the
wrapper guarantees everyone (including CI) runs the exact same Maven.

Build (unit tests only):
```
./mvnw -B -ntp clean verify
```

Build with integration tests (requires Docker for Testcontainers):
```
./mvnw -B -ntp clean verify -P it
```

Per-module:
```
./mvnw -pl event-outboxer-core verify
./mvnw -pl event-outboxer-storage-postgres -P it verify
```

Benchmark / invariant harness (ADR-0034; needs Docker unless
`--bench.jdbc-url` points at a database; numbers are never a CI gate):
```
./mvnw -B -ntp -pl event-outboxer-benchmark -P bench -DskipTests package
java -jar event-outboxer-benchmark/target/event-outboxer-benchmark-*-exec.jar --bench.scenario=throughput
```

Auto-fix formatting (Google Java Format via Spotless; `spotless:check`
runs in the default build):
```
./mvnw -B -ntp spotless:apply
```

Release dry-run — builds and signs everything the release would upload,
without contacting Sonatype (needs the GPG key unlocked; add
`-Dgpg.skip=true` to check only the artifact shape). There is no local
staging directory: `central-publishing-maven-plugin` takes over `deploy`
entirely, so `-DaltDeploymentRepository` does not work. See
[RELEASING.md](RELEASING.md):
```
./mvnw -B -ntp -Prelease clean verify -Drevision=X.Y.Z -DskipTests
```

## Invariants — do not break

These are enforced by tests, CI and `maven-enforcer-plugin`. Any change
that conflicts with one must be discussed with the user and captured
in a new or amended ADR.

1. **`event-outboxer-core` must not depend on Spring.** Enforced by
   `bannedDependencies` rule. Core uses only `-api`, `-spi`, SLF4J.
2. **Adapters must not depend on `event-outboxer-core`.** Only on
   `-api` and `-spi` plus their target dependency.
3. **`OutboxEventPublisher.publish()` must participate in the caller's
   transaction.** In the PG adapter this is achieved via the
   `ConnectionSupplier` SPI port; the Spring starter wires it to
   `DataSourceUtils.getConnection(ds)` on a
   `TransactionAwareDataSourceProxy`. See
   [ADR-0002](docs/adr/0002-participate-in-client-transaction.md).
4. **Payload is always an explicit DTO.** No lambda serialization (ASM
   tricks), no method references. See
   [ADR-0003](docs/adr/0003-explicit-dto-payload.md).
5. **Handlers must be idempotent.** We offer at-least-once. See
   [ADR-0015](docs/adr/0015-at-least-once-semantics.md).
6. **Optimistic locking via `version`.** Every state-changing operation
   increments it; finalize operations check
   `WHERE version = :claimedVersion AND claimed_by = :workerId`. See
   [ADR-0014](docs/adr/0014-optimistic-locking-via-version-field.md).
7. **Per-event-type isolation.** Each `EventHandler` gets its own
   `ThreadPoolTaskExecutor`, its own poller, its own claim query. See
   [ADR-0004](docs/adr/0004-per-event-type-worker-isolation.md).
8. **Heartbeat lives in a separate `event_outboxer.workers` table** — O(1) per
   JVM, not per in-flight event. See
   [ADR-0005](docs/adr/0005-workers-heartbeat-table.md).
9. **Spring appears only in `event-outboxer-spring-boot-starter`, the
   three admin modules (`-admin-actuator`, `-admin-rest`, `-admin-ui`) and the
   Spring Cloud Stream relay (`-relay-spring-cloud-stream`)** —
   autoconfiguration, TransactionAwareDataSourceProxy,
   `ThreadPoolTaskExecutor` with `ContextPropagatingTaskDecorator`;
   the admin and relay modules are Spring-integration surfaces by
   nature (ADR-0019, ADR-0032, ADR-0039). Core and storage/lock adapters stay
   Spring-free. See
   [ADR-0009](docs/adr/0009-spring-task-executor-in-starter.md).

## Code style

- **Multi-line Javadoc only.** Never `/** Single line. */`. Always:
  ```java
  /**
   * Description.
   */
  ```
  google-java-format folds short Javadoc back onto one line, which used
  to make this rule unenforceable; Spotless now runs it with
  `<formatJavadoc>false</formatJavadoc>`, so Javadoc is left exactly as
  written. Files untouched since that change still carry legacy
  single-line Javadoc — fix them as you pass through, not in a sweep.
- **Lombok allowed**: `@Builder`, `@AllArgsConstructor`,
  `@NoArgsConstructor`, `@RequiredArgsConstructor` — prefer these over
  hand-written constructors/builders.
- **Logging.** Use Lombok's `@Slf4j` in library and benchmark modules.
  Use `@Slf4j(topic = "...")` for a custom logger name.
- **Builders instead of wide constructors.** Wiring classes (publisher,
  dispatcher, pollers, maintenance tasks) put `@Builder` on a *private*
  validating constructor: required collaborators `requireNonNull(x, "x
  must not be null")`, `null` optional parameters get their default
  substituted in the constructor (constructor-level `@Builder` has no
  `@Builder.Default`), optional parameters are `@Nullable` in the
  signature, and the class Javadoc carries a "Construction" paragraph
  listing required vs defaulted. Parameter names become the public
  builder methods — no abbreviations. Records use class-level
  `@Builder` plus compact-constructor validation. `OutboxEngine` itself
  is assembled only by `OutboxEngineBuilder`.
- **Google Java Format** via Spotless (`mvn spotless:apply` to fix).
- **Multi-line pom element values** (description, etc.) are expected —
  Spotless `sortPom` formats them.
- **Apache-2.0 header** at the top of every `.java` file (convention
  aligned with Spring/jobrunr/db-scheduler); only `.java`, not xml/yml/
  md/sql.

## Nullness conventions (JSpecify, ADR-0018)

- Every public package has a `package-info.java` with
  `@org.jspecify.annotations.NullMarked` — references are non-null by
  default inside that package.
- Use `@org.jspecify.annotations.Nullable` at the type-use site only
  where a value can legitimately be `null` from a consumer's
  perspective.
- Do NOT add `@NonNull` — it is the default inside `@NullMarked`.
- The dependency is declared as compile-scope in `event-outboxer-api`
  and is transitive to downstream users.
- `Objects.requireNonNull(...)` in compact constructors stays — the
  annotations are static guidance, not runtime validation.

## Where to find things

- **Architecture overview**: [docs/ARCHITECTURE.md](docs/ARCHITECTURE.md)
- **All application.yml properties**:
  [docs/CONFIGURATION.md](docs/CONFIGURATION.md)
- **PostgreSQL schema and SQL**: [docs/STORAGE.md](docs/STORAGE.md)
- **Terminology**: [docs/GLOSSARY.md](docs/GLOSSARY.md)
- **Rationale for every design decision**:
  [docs/adr/README.md](docs/adr/README.md) (41 ADRs)
- **Implementation roadmap (phases P0–P10)**: see the plan file noted
  in the user's plan tooling.

## Scope — what this library is NOT

- NOT a cross-service messaging bridge. For that, use a broker (Kafka,
  RabbitMQ) and have the user's `EventHandler` publish to it.
  [ADR-0001](docs/adr/0001-local-embedded-outbox-scope.md).
- NOT exactly-once. It is at-least-once; handler idempotency is the
  user's responsibility.
  [ADR-0015](docs/adr/0015-at-least-once-semantics.md).
- NOT request-reply. `publish()` returns the event id; `OutboxEventTracker`
  can look up its state or wait, bounded, for it to be finalised, but no
  handler result value is ever stored or returned.
  [ADR-0038](docs/adr/0038-event-tracking-by-id-and-bounded-await.md).
- NOT a standalone job scheduler à la jobrunr. The optional admin UI
  manages stored outbox events. Lambda capture and cron are out of scope.

## Publication

Artifacts publish to Maven Central under `groupId = io.github.bams22`
via the Sonatype Central Publishing portal (new path, not legacy
OSSRH). GPG signing is required on release.
