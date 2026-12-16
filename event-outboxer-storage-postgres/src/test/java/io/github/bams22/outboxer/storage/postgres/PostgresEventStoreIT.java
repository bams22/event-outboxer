/*
 * Copyright the event-outboxer authors.
 *
 * Licensed under the Apache License, Version 2.0 (the "License");
 * you may not use this file except in compliance with the License.
 * You may obtain a copy of the License at
 *
 *     https://www.apache.org/licenses/LICENSE-2.0
 */
package io.github.bams22.outboxer.storage.postgres;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import io.github.bams22.outboxer.domain.ClaimedEvent;
import io.github.bams22.outboxer.domain.PendingEvent;
import io.github.bams22.outboxer.domain.WorkerInfo;
import io.github.bams22.outboxer.spi.ClaimRequest;
import io.github.bams22.outboxer.spi.Clock;
import io.github.bams22.outboxer.spi.EventStore;
import io.github.bams22.outboxer.spi.MetricsSnapshotCache;
import io.github.bams22.outboxer.spi.contracts.AbstractEventStoreContractTest;
import java.sql.Connection;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.sql.Statement;
import java.sql.Timestamp;
import java.time.Duration;
import java.time.Instant;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.UUID;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;
import java.util.stream.IntStream;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

class PostgresEventStoreIT extends AbstractEventStoreContractTest {

    private PostgresEventStore eventStore;

    @BeforeEach
    void truncateBetweenTests() {
        PostgresTestEnvironment.truncate();
    }

    @Override
    protected EventStore newStore() {
        // Tests want every metricsSnapshot() call to reflect the current store state, so use
        // noop() to bypass the TTL cache entirely.
        this.eventStore =
                new PostgresEventStore(
                        PostgresTestEnvironment.connectionSupplier(),
                        PostgresStorageProperties.defaults(),
                        Clock.system(),
                        MetricsSnapshotCache.noop());
        return eventStore;
    }

    @Override
    protected void backdateClaim(UUID id, Instant at) {
        String sql =
                "UPDATE "
                        + PostgresTestEnvironment.SCHEMA
                        + ".events SET claimed_at = ? WHERE id = ?";
        try (Connection conn = PostgresTestEnvironment.dataSource().getConnection();
                PreparedStatement ps = conn.prepareStatement(sql)) {
            ps.setTimestamp(1, Timestamp.from(at));
            ps.setObject(2, id);
            ps.executeUpdate();
        } catch (SQLException e) {
            throw new IllegalStateException("failed to backdate claim for " + id, e);
        }
    }

    @ParameterizedTest
    @ValueSource(booleans = {false, true})
    void claimReturnsTheWholeBatchInPriorityThenRunAtOrder(boolean preferMergeJoin)
            throws SQLException {
        Instant base = Instant.now().minusSeconds(60);
        // Groups of four tie on priority. Within a group the oldest event is due first.
        var ordered =
                IntStream.range(0, 200)
                        .mapToObj(
                                i ->
                                        pending(
                                                EVENT_TYPE_A,
                                                "p" + i,
                                                base.plusSeconds(i % 4),
                                                (short) (50 - i / 4)))
                        .toList();
        store.saveAll(ordered.reversed());

        try (Connection tx = PostgresTestEnvironment.dataSource().getConnection();
                Statement st = tx.createStatement()) {
            tx.setAutoCommit(false);
            if (preferMergeJoin) {
                st.execute("SET LOCAL enable_nestloop = off");
                st.execute("SET LOCAL enable_hashjoin = off");
            }
            var inTx =
                    new PostgresEventStore(
                            PostgresTestEnvironment.connectionSupplier(tx),
                            PostgresStorageProperties.defaults(),
                            Clock.system(),
                            MetricsSnapshotCache.noop());
            var claimed = inTx.claim(new ClaimRequest(EVENT_TYPE_A, WORKER_1, 100));
            assertThat(claimed)
                    .extracting(ClaimedEvent::id)
                    .containsExactlyElementsOf(
                            ordered.stream().limit(100).map(PendingEvent::id).toList());
            tx.rollback();
        }
    }

    @Test
    void oldestLockedCandidateDoesNotStarveOtherLocalClaims() throws Exception {
        var ids = twoAgedClaims();
        try (var connection = PostgresTestEnvironment.dataSource().getConnection()) {
            lockClaim(connection, ids.getFirst());
            assertThat(store.sweepStaleOwned(Duration.ofSeconds(30), 1, WORKER_1, Set.of()))
                    .isOne();
            assertThat(store.findById(ids.getLast()).orElseThrow().claimedBy()).isNull();
            connection.rollback();
        }
    }

    @Test
    void expiringOwnersSkipLockedClaimsAndOrphanPassRecoversThemLater() throws Exception {
        var supplier = PostgresTestEnvironment.connectionSupplier();
        var props = PostgresStorageProperties.defaults();
        var workers = new PostgresWorkerRegistry(supplier, props);
        workers.register(WorkerInfo.builder().id(WORKER_1).host("host").metadata(Map.of()).build());
        var paired =
                new PostgresEventStore(
                        supplier, props, Clock.system(), MetricsSnapshotCache.noop());
        var ids = twoAgedClaims();
        workers.markGracefulStop(WORKER_1);
        var age = Duration.ofSeconds(30);
        try (var connection = PostgresTestEnvironment.dataSource().getConnection();
                var exec = Executors.newVirtualThreadPerTaskExecutor()) {
            lockClaim(connection, ids.getFirst());
            try {
                var pass = exec.submit(() -> workers.recoverOrphans(paired, age, 10).orElseThrow());
                assertThat(pass.get(3, TimeUnit.SECONDS).reclaimed()).isOne();
                assertThat(store.findById(ids.getLast()).orElseThrow().claimedBy()).isNull();
            } finally {
                connection.rollback();
            }
        }
        assertThat(workers.recoverOrphans(paired, age, 10).orElseThrow().missingOwners()).isOne();
    }

    private List<UUID> twoAgedClaims() {
        store.save(pending(EVENT_TYPE_A, "older", Instant.EPOCH));
        store.save(pending(EVENT_TYPE_A, "newer", Instant.EPOCH));
        var ids =
                store.claim(new ClaimRequest(EVENT_TYPE_A, WORKER_1, 2)).stream()
                        .map(ClaimedEvent::id)
                        .toList();
        backdateClaim(ids.getFirst(), Instant.EPOCH);
        backdateClaim(ids.getLast(), Instant.EPOCH.plusSeconds(5));
        return ids;
    }

    private static void lockClaim(Connection connection, UUID id) throws SQLException {
        connection.setAutoCommit(false);
        try (var ps =
                connection.prepareStatement(
                        "SELECT id FROM event_outboxer.events WHERE id = ? FOR UPDATE")) {
            ps.setObject(1, id);
            try (var rows = ps.executeQuery()) {
                assertThat(rows.next()).isTrue();
            }
        }
    }

    @Test
    void staleCandidateCannotRequeueANewAttemptEvenIfItIsOldEnough() {
        var age = Duration.ofMinutes(1);
        store.save(pending(EVENT_TYPE_A, "old", Instant.EPOCH));
        var request = new ClaimRequest(EVENT_TYPE_A, WORKER_1, 1);
        var old = store.claim(request).getFirst();
        backdateClaim(old.id(), Instant.EPOCH);
        var recovery = store.localClaimRecovery().orElseThrow();
        var selected = recovery.find(age, 1, WORKER_1, Set.of());
        assertThat(selected).hasSize(1);
        assertThat(store.forceReclaim(old.id(), WORKER_1, old.claimedVersion(), Instant.EPOCH))
                .isTrue();
        var fresh = store.claim(request).getFirst();
        backdateClaim(old.id(), Instant.EPOCH);
        assertThat(recovery.reclaim(age, WORKER_1, selected)).isZero();
        assertThat(store.ownsClaim(old.id(), WORKER_1, fresh.claimedVersion())).isTrue();
    }

    @Test
    void missingOwnerRecoveryIsBoundedAndRequiresALocalRegistryPair() {
        var age = Duration.ofMinutes(1);
        var supplier = PostgresTestEnvironment.connectionSupplier();
        var properties = PostgresStorageProperties.defaults();
        var workers = new PostgresWorkerRegistry(supplier, properties);
        var paired =
                new PostgresEventStore(
                        supplier, properties, Clock.system(), MetricsSnapshotCache.noop());
        store.save(pending(EVENT_TYPE_A, "one", Instant.EPOCH));
        store.save(pending(EVENT_TYPE_A, "two", Instant.EPOCH));
        var claims = store.claim(new ClaimRequest(EVENT_TYPE_A, WORKER_1, 2));
        claims.forEach(c -> backdateClaim(c.id(), Instant.EPOCH));
        assertThat(workers.recoverOrphans(store, age, 1)).isEmpty();
        var unrelated =
                new PostgresWorkerRegistry(
                        supplier, properties.toBuilder().tablePrefix("other_").build());
        assertThat(unrelated.recoverOrphans(paired, age, 1)).isEmpty();
        assertThat(workers.recoverOrphans(paired, age, 1).orElseThrow().missingOwners()).isOne();
        assertThat(workers.recoverOrphans(paired, age, 1).orElseThrow().missingOwners()).isOne();
        assertThat(workers.recoverOrphans(paired, age, 1).orElseThrow().missingOwners()).isZero();
    }

    // ---------------------------------------------------------------------------------------------
    // PG-specific: dual payload lane (ADR-0025)
    // ---------------------------------------------------------------------------------------------

    @Test
    @DisplayName("text save fills payload (JSONB), binary save fills payload_binary (BYTEA)")
    void payloadLandsInExactlyOneColumnPerLane() throws SQLException {
        PendingEvent text = pending(EVENT_TYPE_A, "lane-check", Instant.now());
        PendingEvent binary = pendingBinary(EVENT_TYPE_B, binaryPayloadFixture(), Instant.now());
        store.save(text);
        store.save(binary);

        assertThat(lane(text.id())).isEqualTo("text");
        assertThat(lane(binary.id())).isEqualTo("binary");
    }

    @Test
    @DisplayName("events_payload_exactly_one CHECK rejects both-null and both-set direct inserts")
    void checkConstraintEnforcesExactlyOneLane() {
        String bothNull = rawInsert("NULL", "NULL");
        String bothSet = rawInsert("'\"x\"'::jsonb", "'\\x00ff'::bytea");

        assertThatThrownBy(() -> execute(bothNull))
                .isInstanceOf(SQLException.class)
                .hasMessageContaining("events_payload_exactly_one");
        assertThatThrownBy(() -> execute(bothSet))
                .isInstanceOf(SQLException.class)
                .hasMessageContaining("events_payload_exactly_one");
    }

    private static String rawInsert(String payloadExpr, String payloadBinaryExpr) {
        return "INSERT INTO "
                + PostgresTestEnvironment.SCHEMA
                + ".events (id, event_type, payload, payload_binary, payload_format, payload_class,"
                + " status) VALUES ('"
                + UUID.randomUUID()
                + "', 'RAW', "
                + payloadExpr
                + ", "
                + payloadBinaryExpr
                + ", 'test-json', 'java.lang.String', 'PENDING')";
    }

    private static String lane(UUID id) throws SQLException {
        String sql =
                "SELECT (payload IS NOT NULL) AS has_text, (payload_binary IS NOT NULL) AS has_bin"
                        + " FROM "
                        + PostgresTestEnvironment.SCHEMA
                        + ".events WHERE id = '"
                        + id
                        + "'";
        try (Connection conn = PostgresTestEnvironment.dataSource().getConnection();
                Statement st = conn.createStatement();
                ResultSet rs = st.executeQuery(sql)) {
            rs.next();
            boolean hasText = rs.getBoolean("has_text");
            boolean hasBin = rs.getBoolean("has_bin");
            if (hasText == hasBin) {
                return "both-or-neither";
            }
            return hasText ? "text" : "binary";
        }
    }

    private static void execute(String sql) throws SQLException {
        try (Connection conn = PostgresTestEnvironment.dataSource().getConnection();
                Statement st = conn.createStatement()) {
            st.execute(sql);
        }
    }
}
