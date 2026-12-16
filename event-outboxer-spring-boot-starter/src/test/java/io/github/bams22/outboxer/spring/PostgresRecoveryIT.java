/*
 * Copyright the event-outboxer authors.
 *
 * Licensed under the Apache License, Version 2.0 (the "License");
 * you may not use this file except in compliance with the License.
 * You may obtain a copy of the License at
 *
 *     https://www.apache.org/licenses/LICENSE-2.0
 */
package io.github.bams22.outboxer.spring;

import static org.assertj.core.api.Assertions.assertThat;

import io.github.bams22.outboxer.api.observer.OrphansReclaimedInfo;
import io.github.bams22.outboxer.api.observer.OutboxListener;
import io.github.bams22.outboxer.core.dispatch.DispatchHandle;
import io.github.bams22.outboxer.core.dispatch.InFlightRegistry;
import io.github.bams22.outboxer.core.maintenance.OrphanRecoveryTask;
import io.github.bams22.outboxer.domain.*;
import io.github.bams22.outboxer.spi.ClaimRequest;
import io.github.bams22.outboxer.spi.Clock;
import io.github.bams22.outboxer.spi.ConnectionSupplier;
import io.github.bams22.outboxer.spi.MetricsSnapshotCache;
import io.github.bams22.outboxer.storage.postgres.*;
import java.sql.Connection;
import java.sql.SQLException;
import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;
import org.flywaydb.core.Flyway;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;
import org.testcontainers.containers.PostgreSQLContainer;
import org.testcontainers.junit.jupiter.Container;
import org.testcontainers.junit.jupiter.Testcontainers;

@Testcontainers
class PostgresRecoveryIT {
    @Container
    static final PostgreSQLContainer<?> DATABASE = new PostgreSQLContainer<>("postgres:15");

    private static final PostgresStorageProperties PROPS = PostgresStorageProperties.defaults();
    private static final WorkerId OWNER = new WorkerId("owner");
    private static final ClaimRequest REQUEST = new ClaimRequest("ORPHAN", OWNER, 1);

    @BeforeAll
    static void migrate() {
        Flyway.configure()
                .dataSource(DATABASE.getJdbcUrl(), DATABASE.getUsername(), DATABASE.getPassword())
                .locations("classpath:event-outboxer/migration/core")
                .placeholders(Map.of("eventOutboxerSchema", PROPS.schema()))
                .load()
                .migrate();
    }

    private final ConnectionSupplier connections =
            new ConnectionSupplier() {
                public Connection get() throws SQLException {
                    return DATABASE.createConnection("");
                }

                public void release(Connection connection) throws SQLException {
                    connection.close();
                }
            };
    private final PostgresWorkerRegistry workers = new PostgresWorkerRegistry(connections, PROPS);
    private final PostgresEventStore store = store(connections);

    private static PostgresEventStore store(ConnectionSupplier supplier) {
        return new PostgresEventStore(supplier, PROPS, Clock.system(), MetricsSnapshotCache.noop());
    }

    @Test
    void blockedSweepDoesNotBlockAnotherTypesDispatch() throws Exception {
        var registry = new InFlightRegistry();
        var entered = new CompletableFuture<Void>();
        var resume = new CompletableFuture<Void>();
        var delayed =
                store(
                        new ConnectionSupplier() {
                            public Connection get() throws SQLException {
                                entered.complete(null);
                                resume.join();
                                return connections.get();
                            }

                            public void release(Connection connection) throws SQLException {
                                connections.release(connection);
                            }
                        });
        try (var pool = Executors.newVirtualThreadPerTaskExecutor()) {
            var sweep =
                    pool.submit(
                            () ->
                                    registry.sweepAbandoned(
                                            delayed, Duration.ofMinutes(5), 10, OWNER));
            try {
                entered.get(5, TimeUnit.SECONDS);
                var other =
                        pool.submit(
                                () ->
                                        registry.register(
                                                new InFlightRegistry.Entry(
                                                        UUID.randomUUID(),
                                                        "OTHER",
                                                        OWNER,
                                                        1,
                                                        Instant.now(),
                                                        new DispatchHandle(
                                                                Thread.currentThread()))));
                other.get(2, TimeUnit.SECONDS);
                assertThat(registry.countByType("OTHER")).isOne();
            } finally {
                resume.complete(null);
            }
            assertThat(sweep.get(5, TimeUnit.SECONDS)).isZero();
        }
    }

    @Test
    void recoveryIncludesLateCommitsButRespectsFreshAndReregisteredOwners() throws Exception {
        var notices = new ArrayList<OrphansReclaimedInfo>();
        var task =
                OrphanRecoveryTask.builder()
                        .registry(workers)
                        .store(store)
                        .listener(
                                new OutboxListener() {
                                    public void onOrphansReclaimed(OrphansReclaimedInfo info) {
                                        notices.add(info);
                                    }
                                })
                        .build();
        var owner = WorkerInfo.builder().id(OWNER).host("worker").metadata(Map.of()).build();
        workers.register(owner);
        var event =
                PendingEvent.builder()
                        .id(UUID.randomUUID())
                        .eventType("ORPHAN")
                        .payload(SerializedPayload.ofText("42"))
                        .payloadClass(Integer.class.getName())
                        .payloadFormat("json")
                        .runAt(Instant.EPOCH)
                        .traceContext(Map.of())
                        .build();
        store.save(event);
        try (var connection = connections.get();
                var sql = connection.createStatement()) {
            sql.executeUpdate(
                    "UPDATE event_outboxer.workers SET last_heartbeat=now()-interval '2 hours'");
            connection.setAutoCommit(false);
            var pendingTx =
                    new ConnectionSupplier() {
                        public Connection get() {
                            return connection;
                        }

                        public void release(Connection ignored) {}
                    };
            var claim = store(pendingTx).claim(REQUEST).getFirst();
            task.run();
            assertThat(workers.findById(OWNER)).isEmpty();
            connection.commit();
            connection.setAutoCommit(true);
            task.run();
            assertThat(store.ownsClaim(event.id(), OWNER, claim.claimedVersion())).isTrue();
            sql.executeUpdate(
                    "UPDATE event_outboxer.events SET claimed_at=now()-interval '2 hours'");
            workers.register(owner);
            task.run();
            assertThat(store.ownsClaim(event.id(), OWNER, claim.claimedVersion())).isTrue();
            workers.deregister(OWNER);
            task.run();
            var recovered = store.findById(event.id()).orElseThrow();
            assertThat(recovered.status()).isEqualTo(EventStatus.PENDING);
            assertThat(recovered.attempts()).isEqualTo(1);
            assertThat(recovered.version()).isEqualTo(claim.claimedVersion() + 1);
            assertThat(store.markProcessed(claim.id(), OWNER, claim.claimedVersion())).isFalse();
            assertThat(notices)
                    .containsExactly(
                            new OrphansReclaimedInfo(List.of(OWNER), 0),
                            new OrphansReclaimedInfo(List.of(), 1));
        }
    }
}
