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

import io.github.bams22.outboxer.spi.DisabledRetentionPolicy;
import io.github.bams22.outboxer.spi.MetricsSnapshotCache;
import java.sql.Connection;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.sql.Statement;
import java.sql.Timestamp;
import java.time.Instant;
import java.util.Map;
import java.util.UUID;
import org.flywaydb.core.Flyway;
import org.jspecify.annotations.Nullable;
import org.junit.jupiter.api.Test;

class FlywayMigrationIT {

    private static final String SCHEMA = PostgresTestEnvironment.SCHEMA;

    @Test
    void tablesAndPartialIndexesExist() throws Exception {
        try (Connection conn = PostgresTestEnvironment.dataSource().getConnection();
                Statement st = conn.createStatement()) {
            assertTableExists(st, SCHEMA, "events");
            assertTableExists(st, SCHEMA, "workers");
            assertTableExists(st, SCHEMA, "event_archive");
            assertColumnExists(st, "event_archive", "dedup_key");
            assertColumnExists(st, "events", "disabled_at");
            assertIndexExists(st, "idx_events_disabled_at");
            assertIndexExists(st, "idx_events_type_disabled_at");
            assertIndexExists(st, "idx_events_ready");
            assertIndexExists(st, "idx_events_processing_by_worker");
            assertIndexExists(st, "idx_events_processing_claimed_at");
            assertIndexExists(st, "idx_workers_heartbeat");
            assertIndexExists(st, "idx_archive_event_type_archived_at");
            // ADR-0037: V004 creates a plain partial dedup index; there is no unique one.
            assertIndexExists(st, "ix_events_pending_dedup_key");
            assertIndexAbsent(st, "uq_events_pending_dedup_key");
        }
    }

    @Test
    void legacyWritersStartANewWindowOnlyOnEntryIntoDisabled() throws Exception {
        try (Connection conn = PostgresTestEnvironment.dataSource().getConnection();
                Statement st = conn.createStatement()) {
            conn.setAutoCommit(false);
            assertColumnExists(st, "events", "disabled_at");
            Timestamp first;
            UUID id;
            try (ResultSet rs =
                    st.executeQuery(
                            """
                            INSERT INTO event_outboxer.events
                                (id, event_type, payload, payload_class, payload_format, status)
                            VALUES (gen_random_uuid(), 'legacy', '{}', 'Json', 'jackson-json', 'DISABLED')
                            RETURNING id, disabled_at, now()
                            """)) {
                assertThat(rs.next()).isTrue();
                id = rs.getObject(1, UUID.class);
                first = rs.getTimestamp(2);
                assertThat(first).isAfter(rs.getTimestamp(3));
            }
            try (var update =
                    conn.prepareStatement(
                            "UPDATE event_outboxer.events SET status = ? WHERE id = ? RETURNING"
                                    + " disabled_at")) {
                update.setObject(2, id);
                assertThat(updateStatus(update, "DISABLED")).isEqualTo(first);
                assertThat(updateStatus(update, "PENDING")).isNull();
                assertThat(updateStatus(update, "DISABLED")).isAfter(first);
            }
            conn.rollback();
        }
    }

    private static @Nullable Timestamp updateStatus(PreparedStatement update, String status)
            throws SQLException {
        update.setString(1, status);
        try (var rs = update.executeQuery()) {
            assertThat(rs.next()).isTrue();
            return rs.getTimestamp(1);
        }
    }

    @Test
    void automaticRetentionWorksWithOnlyCoreMigrations() throws Exception {
        String schema = "retention_core";
        Flyway.configure()
                .dataSource(PostgresTestEnvironment.dataSource())
                .schemas(schema)
                .locations("classpath:event-outboxer/migration/core")
                .placeholders(Map.of("eventOutboxerSchema", schema))
                .load()
                .migrate();
        try (var conn = PostgresTestEnvironment.dataSource().getConnection();
                var st = conn.createStatement()) {
            st.execute(
                    """
                    INSERT INTO retention_core.events
                        (id, event_type, payload, payload_class, payload_format, status)
                    VALUES (gen_random_uuid(), 'legacy', '{}', 'Json', 'jackson-json', 'DISABLED')
                    """);
        }
        var admin =
                new PostgresOutboxAdmin(
                        PostgresTestEnvironment.connectionSupplier(),
                        PostgresStorageProperties.defaults().toBuilder().schema(schema).build(),
                        MetricsSnapshotCache.noop());
        var policy = new DisabledRetentionPolicy(Instant.parse("2100-01-01T00:00:00Z"), Map.of());
        assertThat(admin.purgeExpiredDisabled(policy, 1)).isOne();
    }

    @Test
    void flywaySkipsVersionsAlreadyRecordedInHistory() {
        Flyway flyway =
                Flyway.configure()
                        .dataSource(PostgresTestEnvironment.dataSource())
                        .locations(
                                "classpath:event-outboxer/migration/core",
                                "classpath:event-outboxer/migration/archive")
                        .placeholders(Map.of("eventOutboxerSchema", SCHEMA))
                        .load();

        // The shared environment already applied the migrations.
        assertThat(flyway.migrate().migrationsExecuted).isZero();
    }

    private static void assertTableExists(Statement st, String schema, String table)
            throws Exception {
        try (ResultSet rs =
                st.executeQuery(
                        "SELECT 1 FROM information_schema.tables WHERE table_schema = '"
                                + schema
                                + "' AND table_name = '"
                                + table
                                + "'")) {
            assertThat(rs.next()).as("table %s.%s must exist", schema, table).isTrue();
        }
    }

    private static void assertColumnExists(Statement st, String table, String column)
            throws Exception {
        try (ResultSet rs =
                st.executeQuery(
                        "SELECT 1 FROM information_schema.columns WHERE table_schema = '"
                                + SCHEMA
                                + "' AND table_name = '"
                                + table
                                + "' AND column_name = '"
                                + column
                                + "'")) {
            assertThat(rs.next()).as("column %s.%s must exist", table, column).isTrue();
        }
    }

    private static void assertIndexAbsent(Statement st, String indexName) throws Exception {
        try (ResultSet rs =
                st.executeQuery(
                        "SELECT 1 FROM pg_indexes WHERE schemaname = '"
                                + SCHEMA
                                + "' AND indexname = '"
                                + indexName
                                + "'")) {
            assertThat(rs.next()).as("index %s must not exist", indexName).isFalse();
        }
    }

    private static void assertIndexExists(Statement st, String indexName) throws Exception {
        try (ResultSet rs =
                st.executeQuery(
                        "SELECT 1 FROM pg_indexes WHERE schemaname = '"
                                + SCHEMA
                                + "' AND indexname = '"
                                + indexName
                                + "'")) {
            assertThat(rs.next()).as("index %s must exist", indexName).isTrue();
        }
    }
}
