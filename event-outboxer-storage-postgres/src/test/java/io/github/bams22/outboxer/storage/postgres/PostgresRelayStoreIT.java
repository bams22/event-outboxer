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

import static io.github.bams22.outboxer.storage.postgres.PostgresTestEnvironment.connectionSupplier;
import static io.github.bams22.outboxer.storage.postgres.PostgresTestEnvironment.dataSource;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.junit.jupiter.api.Assertions.fail;

import io.github.bams22.outboxer.spi.RelayAdmin.Conflict;
import io.github.bams22.outboxer.spi.RelayAdmin.Copy;
import io.github.bams22.outboxer.spi.RelayAdmin.Cursor;
import io.github.bams22.outboxer.spi.RelayAdmin.Source;
import io.github.bams22.outboxer.spi.RelayStore.Candidate;
import java.sql.Connection;
import java.sql.SQLException;
import java.sql.Timestamp;
import java.time.Instant;
import java.util.List;
import java.util.UUID;
import java.util.stream.Collectors;
import java.util.stream.Stream;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

class PostgresRelayStoreIT {
    private static final Instant FROM = Instant.parse("2026-01-01T10:00:00Z");
    private static final Instant TIE = Instant.parse("2026-01-01T10:00:01.123456Z");
    private static final Instant UNTIL = FROM.plusSeconds(60);
    private static final String ENVELOPE =
            """
            {"binding":"orders","textPayload":"not JSON"}
            """;
    private static final String DIGEST = "af".repeat(32);
    private final PostgresRelayStore store =
            new PostgresRelayStore(connectionSupplier(), PostgresStorageProperties.defaults());

    @BeforeEach
    void truncate() {
        PostgresTestEnvironment.truncate();
    }

    @Test
    void searchMergesTiedArchiveRowsAcrossBothScansAndPreservesTheExactCursor()
            throws SQLException {
        archive(1, FROM, ENVELOPE);
        archive(2, TIE, ENVELOPE);
        archive(3, TIE, "{\"Binding\":\"orders\"}");
        archive(4, TIE, "{\"binding\":\"Orders\"}");
        archive(5, TIE, ENVELOPE);
        archive(6, UNTIL, ENVELOPE);
        archive(7, FROM.minusSeconds(1), ENVELOPE);
        execute("UPDATE event_outboxer.event_archive SET event_type = 'other' WHERE id = ?", id(5));
        execute(
                "UPDATE event_outboxer.event_archive SET last_fail_reason = 'coalesced at claim'"
                        + " WHERE id = ?",
                id(2));

        assertThat(store.archiveEnabled()).isFalse();
        var first = store.candidates("orders", Source.ARCHIVED, FROM, UNTIL, null, 1);
        assertThat(first).extracting(Candidate::id).containsExactly(id(3));
        assertThat(first.getFirst().cursor().time()).isEqualTo(TIE);
        var next =
                store.candidates(
                        "orders", Source.ARCHIVED, FROM, UNTIL, first.getFirst().cursor(), 10);
        assertThat(next).extracting(Candidate::id).containsExactly(id(2), id(1));
        assertThat(next.getFirst().coalesced()).isTrue();
        assertThat(next.getLast().coalesced()).isFalse();
        assertThat(next.getFirst().priority()).isEqualTo((short) 42);
        assertThat(next.getFirst().createdAt()).isBefore(FROM);
        assertThat(next.getFirst().payload().requireText()).contains("not JSON");
    }

    @Test
    void bulkCopiesMergeWithRegularRelayRowsForSearchAndManualRepublish() throws SQLException {
        archive(1, TIE, ENVELOPE);
        archive(2, TIE, ENVELOPE);
        archive(3, TIE, "{\"Binding\":\"orders\"}");
        execute(
                "UPDATE event_outboxer.event_archive SET event_type = 'outboxer-stream-relay-bulk'"
                        + " WHERE id <> ?",
                id(2));
        var first = store.candidates("orders", Source.ARCHIVED, FROM, UNTIL, null, 2);
        assertThat(first).extracting(Candidate::id).containsExactly(id(3), id(2));
        assertThat(
                        store.candidates(
                                "orders",
                                Source.ARCHIVED,
                                FROM,
                                UNTIL,
                                first.getLast().cursor(),
                                2))
                .extracting(Candidate::id)
                .containsExactly(id(1));
        try (var conn = dataSource().getConnection()) {
            assertThat(inTransaction(conn).lock(List.of(id(1))))
                    .extracting(Candidate::id)
                    .containsExactly(id(1));
            conn.rollback();
        }
    }

    @Test
    void halfOpenWindowPreservesSubMicrosecondBoundaries() throws SQLException {
        archive(1, FROM, ENVELOPE);
        archive(2, TIE, ENVELOPE);
        assertThat(
                        store.candidates(
                                "orders",
                                Source.ARCHIVED,
                                FROM.plusNanos(1),
                                TIE.plusNanos(1),
                                null,
                                10))
                .extracting(Candidate::id)
                .containsExactly(id(2));
        var between = new Cursor(TIE.plusNanos(1), id(1));
        assertThat(store.candidates("orders", Source.ARCHIVED, FROM, UNTIL, between, 10))
                .extracting(Candidate::id)
                .containsExactly(id(2), id(1));
    }

    @Test
    void legacySerializersAndMalformedBindingStayAvailableForRelaySideInspection()
            throws SQLException {
        archive(1, TIE, "{\"binding\":\"elsewhere\"}");
        execute("UPDATE event_outboxer.event_archive SET payload_format = 'legacy'");
        archive(2, TIE, "{\"binding\":false}");
        archive(3, TIE, "{\"binding\":null}");
        archive(4, TIE, "{}");
        execute(
                "UPDATE event_outboxer.event_archive SET payload = NULL, payload_binary = ?,"
                        + " payload_format = 'binary' WHERE id = ?",
                new byte[] {1, 2},
                id(4));
        var page = store.candidates("orders", Source.ARCHIVED, FROM, UNTIL, null, 10);
        assertThat(page).extracting(Candidate::id).containsExactly(id(4), id(3), id(2), id(1));
        assertThat(page.getFirst().payload().requireBytes()).containsExactly(1, 2);
        assertThat(page.getLast().payloadFormat()).isEqualTo("legacy");
    }

    @Test
    void largeBindingsDoNotExceedTheBtreeEntryLimit() throws SQLException {
        String binding =
                Stream.generate(UUID::randomUUID)
                        .limit(200)
                        .map(UUID::toString)
                        .collect(Collectors.joining());
        archive(1, TIE, "{\"binding\":\"" + binding + "\"}");
        assertThat(store.candidates(binding, Source.ARCHIVED, FROM, UNTIL, null, 10))
                .extracting(Candidate::id)
                .containsExactly(id(1));
    }

    @Test
    void liveSearchFiltersByStateAndCreationTime() throws SQLException {
        execute(
                """
                INSERT INTO event_outboxer.events
                    (id, event_type, payload, payload_class, payload_format, status, created_at, claimed_by, claimed_at)
                SELECT gen_random_uuid(), 'outboxer-stream-relay', ?::jsonb, 'Envelope', 'jackson-json',
                       state, t, 'owner', now()
                FROM unnest(ARRAY['PENDING', 'PROCESSING', 'DISABLED']) state
                CROSS JOIN unnest(ARRAY[?::timestamptz, ?::timestamptz]) t
                """,
                ENVELOPE,
                Timestamp.from(FROM),
                Timestamp.from(UNTIL));
        for (var source : List.of(Source.PENDING, Source.PROCESSING, Source.DISABLED)) {
            var page = store.candidates("orders", source, FROM, UNTIL, null, 10);
            assertThat(page)
                    .singleElement()
                    .satisfies(
                            row -> {
                                assertThat(row.archivedAt()).isNull();
                                assertThat(row.createdAt()).isEqualTo(FROM);
                            });
        }
    }

    @Test
    void relayIndexesServeBothBranchesOfTheKeysetQuery() throws SQLException {
        execute(
                """
                INSERT INTO event_outboxer.events
                    (id, event_type, payload, payload_class, payload_format, status, created_at)
                SELECT gen_random_uuid(),
                       CASE WHEN i % 5 = 0 THEN 'other' ELSE relay_type END,
                       CASE WHEN i % 103 = 0 THEN '{}'::jsonb
                            WHEN i % 101 = 0 THEN '{"binding":"orders"}'::jsonb
                            ELSE jsonb_build_object('binding', 'stream-' || (i % 107)) END,
                       'Envelope', 'jackson-json', 'PENDING', ?::timestamptz + i * interval '1 ms'
                FROM generate_series(1, 20000) i
                CROSS JOIN unnest(ARRAY['outboxer-stream-relay', 'outboxer-stream-relay-bulk']) relay_type
                """,
                Timestamp.from(FROM));
        execute(
                """
                INSERT INTO event_outboxer.event_archive
                    (id, event_type, payload, payload_class, payload_format, priority, attempts,
                     created_at, run_at, archived_by, archived_at)
                SELECT id, event_type, payload, payload_class, payload_format, priority, attempts,
                       created_at, run_at, 'owner', created_at
                FROM event_outboxer.events
                """);
        execute("ANALYZE event_outboxer.events");
        execute("ANALYZE event_outboxer.event_archive");
        for (var source : List.of(Source.PENDING, Source.ARCHIVED)) {
            var search =
                    new PostgresRelayStore.Search(
                            "orders",
                            source,
                            FROM,
                            UNTIL,
                            new Cursor(FROM.plusSeconds(18), id(1)),
                            25);
            String sql = search.sql(new SchemaResolver(PostgresStorageProperties.defaults()));
            try (var conn = dataSource().getConnection();
                    var ps =
                            conn.prepareStatement(
                                    "EXPLAIN (ANALYZE, BUFFERS, TIMING OFF) " + sql)) {
                search.bind(ps);
                StringBuilder plan = new StringBuilder();
                try (var rows = ps.executeQuery()) {
                    while (rows.next()) {
                        plan.append(rows.getString(1)).append('\n');
                    }
                }
                String index =
                        source == Source.ARCHIVED
                                ? "idx_archive_relay_binding"
                                : "idx_events_relay_binding";
                for (String name : List.of(index, index.replace("_relay_", "_bulk_relay_"))) {
                    assertThat(
                                    plan.toString()
                                            .lines()
                                            .filter(
                                                    line ->
                                                            line.contains(
                                                                    "Index Scan using " + name)))
                            .as("%s", plan)
                            .hasSize(2);
                }
            }
        }
    }

    @Test
    void locksOnlyRelayOriginalsInIdOrderUntilTheCallerEndsTheTransaction() throws SQLException {
        archive(1, TIE, ENVELOPE);
        archive(2, TIE, ENVELOPE);
        archive(3, TIE, ENVELOPE);
        execute("UPDATE event_outboxer.event_archive SET event_type = 'other' WHERE id = ?", id(3));
        try (var conn = dataSource().getConnection()) {
            var tx = inTransaction(conn);
            assertThat(tx.archiveEnabled()).isTrue();
            assertThat(tx.lock(List.of(id(3), id(2), id(4), id(1))))
                    .extracting(Candidate::id)
                    .containsExactly(id(1), id(2));
            try (var other = dataSource().getConnection();
                    var st = other.createStatement();
                    var rows =
                            st.executeQuery(
                                    "SELECT id FROM event_outboxer.event_archive FOR UPDATE SKIP"
                                            + " LOCKED")) {
                assertThat(rows.next()).isTrue();
                assertThat(rows.getObject(1)).isEqualTo(id(3));
                assertThat(rows.next()).isFalse();
            }
            conn.rollback();
        }
    }

    @Test
    void receiptAndLocksRequireAnActiveTransaction() {
        assertThatThrownBy(() -> store.lock(List.of(id(1))))
                .isInstanceOf(IllegalStateException.class);
        assertThatThrownBy(
                        () ->
                                store.once(
                                        id(1),
                                        DIGEST,
                                        () -> fail("Enqueued outside a transaction")))
                .isInstanceOf(IllegalStateException.class);
    }

    @Test
    void receiptReservationNeedsAFreshSnapshotAfterAConcurrentCommit() throws SQLException {
        try (var conn = dataSource().getConnection()) {
            conn.setTransactionIsolation(java.sql.Connection.TRANSACTION_REPEATABLE_READ);
            var tx = inTransaction(conn);
            assertThatThrownBy(() -> tx.once(id(1), DIGEST, () -> List.of(new Copy(id(2), id(3)))))
                    .isInstanceOf(IllegalStateException.class)
                    .hasMessageContaining("READ COMMITTED");
        }
    }

    @Test
    void rejectsRawValuesBeforeTheyCanEnterTheRequestLedger() throws SQLException {
        try (var conn = dataSource().getConnection()) {
            var tx = inTransaction(conn);
            assertThatThrownBy(
                            () -> tx.once(id(1), "plain text", () -> fail("Invalid fingerprint")))
                    .isInstanceOf(IllegalArgumentException.class)
                    .hasNoCause();
        }
    }

    @Test
    void concurrentDuplicateObservesTheCommittedReceiptInOriginalOrder() throws Exception {
        var copies = List.of(new Copy(id(2), id(22)), new Copy(id(1), id(11)));
        try (var conn = dataSource().getConnection()) {
            var tx = inTransaction(conn);
            assertThat(tx.once(id(1), DIGEST, () -> copies)).isEqualTo(copies);
            var retry =
                    PostgresTestEnvironment.overlap(
                            conn,
                            true,
                            second -> {
                                var result =
                                        inTransaction(second)
                                                .once(id(1), DIGEST, () -> fail("Enqueued twice"));
                                second.commit();
                                return result;
                            });
            assertThat(retry).isEqualTo(copies);
            assertThatThrownBy(
                            () -> tx.once(id(1), "ab".repeat(32), () -> fail("Reused request ID")))
                    .isInstanceOf(Conflict.class);
        }
    }

    @Test
    void rolledBackRequestsCanBeRetried() throws SQLException {
        try (var conn = dataSource().getConnection()) {
            var tx = inTransaction(conn);
            tx.once(id(1), DIGEST, () -> List.of(new Copy(id(2), id(11))));
            conn.rollback();
            var copies = List.of(new Copy(id(2), id(22)));
            assertThat(tx.once(id(1), DIGEST, () -> copies)).isEqualTo(copies);
            conn.commit();
        }
    }

    @Test
    void springClockChangeCannotExpireAReceiptBeforeTheUiRetryDeadline() throws SQLException {
        try (var conn = dataSource().getConnection();
                var st = conn.createStatement()) {
            var tx = inTransaction(conn);
            try {
                // Freeze now() for this transaction just after the missing local hour.
                st.execute("SET LOCAL TIME ZONE 'America/New_York'");
                st.execute("SET LOCAL search_path TO event_outboxer, pg_catalog");
                st.execute(
                        """
                        CREATE FUNCTION event_outboxer.now() RETURNS timestamptz LANGUAGE sql STABLE
                        AS $$ SELECT timestamptz '2026-03-10 12:00:00-04' $$
                        """);
                var copies = List.of(new Copy(id(2), id(22)));
                tx.once(id(1), DIGEST, () -> copies);
                st.execute(
                        """
                        UPDATE event_outboxer.relay_requests
                        SET created_at = now() - interval '167 hours 30 minutes'
                        """);
                assertThat(
                                tx.once(
                                        id(1),
                                        DIGEST,
                                        () -> fail("Queued before the 168-hour deadline")))
                        .isEqualTo(copies);
            } finally {
                conn.rollback();
            }
        }
    }

    @Test
    void cleanupIsBoundedAndNeverDropsRecentReceipts() throws SQLException {
        execute(
                """
                INSERT INTO event_outboxer.relay_requests (request_id, fingerprint, created_at)
                SELECT gen_random_uuid(), ?, now() - interval '8 days' FROM generate_series(1, 101)
                UNION ALL SELECT gen_random_uuid(), ?, now() - interval '6 days'
                """,
                DIGEST,
                DIGEST);
        try (var conn = dataSource().getConnection()) {
            inTransaction(conn).once(id(1), DIGEST, () -> List.of(new Copy(id(2), id(22))));
            try (var st = conn.createStatement();
                    var rows =
                            st.executeQuery(
                                    """
                                    SELECT count(*), count(*) FILTER (WHERE created_at < now() - interval '168 hours')
                                    FROM event_outboxer.relay_requests
                                    """)) {
                assertThat(rows.next()).isTrue();
                assertThat(rows.getInt(1)).isEqualTo(3);
                assertThat(rows.getInt(2)).isOne();
            }
            conn.commit();
        }
    }

    private static PostgresRelayStore inTransaction(Connection connection) throws SQLException {
        connection.setAutoCommit(false);
        var properties =
                PostgresStorageProperties.defaults().toBuilder().archiveEnabled(true).build();
        return new PostgresRelayStore(connectionSupplier(connection), properties);
    }

    private static UUID id(int number) {
        return new UUID(0, number);
    }

    private static void archive(int number, Instant time, String payload) throws SQLException {
        execute(
                """
                INSERT INTO event_outboxer.event_archive
                    (id, event_type, payload, payload_class, payload_format, priority, attempts,
                     created_at, run_at, archived_by, archived_at)
                VALUES (?, 'outboxer-stream-relay', ?::jsonb, 'Envelope', 'jackson-json', 42, 0,
                        ?, now(), 'owner', ?)
                """,
                id(number),
                payload,
                Timestamp.from(FROM.minusSeconds(20)),
                Timestamp.from(time));
    }

    private static void execute(String sql, Object... parameters) throws SQLException {
        try (var conn = dataSource().getConnection();
                var st = conn.prepareStatement(sql)) {
            for (int i = 0; i < parameters.length; i++) {
                st.setObject(i + 1, parameters[i]);
            }
            st.executeUpdate();
        }
    }
}
