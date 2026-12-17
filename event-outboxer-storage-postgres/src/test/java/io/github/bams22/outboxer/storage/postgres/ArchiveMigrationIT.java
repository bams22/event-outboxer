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

import io.github.bams22.outboxer.spi.Clock;
import io.github.bams22.outboxer.spi.MetricsSnapshotCache;
import io.github.bams22.outboxer.spi.OutboxAdmin.ReplayOutcome;
import java.sql.Connection;
import java.sql.SQLException;
import java.util.Map;
import java.util.UUID;
import liquibase.Contexts;
import liquibase.LabelExpression;
import liquibase.Liquibase;
import liquibase.database.jvm.JdbcConnection;
import liquibase.resource.ClassLoaderResourceAccessor;
import org.flywaydb.core.Flyway;
import org.flywaydb.core.api.MigrationVersion;
import org.junit.jupiter.api.Test;

class ArchiveMigrationIT {

    @Test
    void flywayUpgradeKeepsLegacyRowsReplayable() throws SQLException {
        String schema = "archive_upgrade";
        var config =
                Flyway.configure()
                        .dataSource(PostgresTestEnvironment.dataSource())
                        .schemas(schema)
                        .locations(
                                "classpath:event-outboxer/migration/core",
                                "classpath:event-outboxer/migration/archive")
                        .placeholders(Map.of("eventOutboxerSchema", schema));
        config.target("9").load().migrate();
        UUID id = UUID.randomUUID();
        try (Connection conn = PostgresTestEnvironment.dataSource().getConnection();
                var insert =
                        conn.prepareStatement(
                                """
                                INSERT INTO archive_upgrade.event_archive
                                    (id, event_type, payload, payload_class, payload_format, priority,
                                     attempts, created_at, run_at, archived_by)
                                VALUES (?, 'legacy', '{}', 'Legacy', 'test-json', 0, 3, now(), now(), 'old')
                                """)) {
            insert.setObject(1, id);
            assertThat(insert.executeUpdate()).isOne();
        }

        config.target(MigrationVersion.LATEST).load().migrate();
        assertNullableArchiveVersion(schema);
        assertRelayObjects(schema);
        var properties =
                PostgresStorageProperties.defaults().toBuilder()
                        .schema(schema)
                        .archiveEnabled(true)
                        .build();
        var connections = PostgresTestEnvironment.connectionSupplier();
        var admin = new PostgresOutboxAdmin(connections, properties, MetricsSnapshotCache.noop());
        var store =
                new PostgresEventStore(
                        connections, properties, Clock.system(), MetricsSnapshotCache.noop());
        assertThat(admin.replayFromArchive(id)).isEqualTo(ReplayOutcome.REPLAYED);
        assertThat(store.findById(id).orElseThrow().version()).isZero();
    }

    @Test
    void liquibaseMigratesTheConfiguredArchiveSchema() throws Exception {
        String schema = "archive_liquibase";
        for (String location : new String[] {"core", "archive"}) {
            try (Connection conn = PostgresTestEnvironment.dataSource().getConnection();
                    var resources = new ClassLoaderResourceAccessor();
                    var liquibase =
                            new Liquibase(
                                    "db/changelog/outbox/" + location + "/changelog.xml",
                                    resources,
                                    new JdbcConnection(conn))) {
                liquibase.setChangeLogParameter("eventOutboxerSchema", schema);
                liquibase.update(new Contexts(), new LabelExpression());
            }
        }
        assertNullableArchiveVersion(schema);
        assertRelayObjects(schema);
    }

    private static void assertRelayObjects(String schema) throws SQLException {
        try (Connection conn = PostgresTestEnvironment.dataSource().getConnection();
                var query = conn.prepareStatement("SELECT to_regclass(?)")) {
            for (String name :
                    new String[] {
                        "idx_events_relay_binding",
                        "idx_archive_relay_binding",
                        "relay_requests",
                        "idx_relay_requests_created_at",
                        "idx_events_bulk_relay_binding",
                        "idx_archive_bulk_relay_binding",
                        "relay_jobs",
                        "relay_job_items",
                        "uq_relay_jobs_active_binding",
                        "idx_relay_job_items_outstanding",
                        "idx_relay_job_items_by_status"
                    }) {
                query.setString(1, schema + "." + name);
                try (var row = query.executeQuery()) {
                    assertThat(row.next()).isTrue();
                    assertThat(row.getString(1)).as("%s.%s", schema, name).isNotNull();
                }
            }
        }
    }

    private static void assertNullableArchiveVersion(String schema) throws SQLException {
        try (Connection conn = PostgresTestEnvironment.dataSource().getConnection();
                var query =
                        conn.prepareStatement(
                                """
                                SELECT data_type, is_nullable FROM information_schema.columns
                                WHERE table_schema = ? AND table_name = 'event_archive' AND column_name = 'version'
                                """)) {
            query.setString(1, schema);
            try (var row = query.executeQuery()) {
                assertThat(row.next()).as("%s.event_archive.version", schema).isTrue();
                assertThat(row.getString("data_type")).isEqualTo("bigint");
                assertThat(row.getString("is_nullable")).isEqualTo("YES");
            }
        }
    }
}
