/*
 * Copyright the event-outboxer authors.
 *
 * Licensed under the Apache License, Version 2.0 (the "License");
 * you may not use this file except in compliance with the License.
 * You may obtain a copy of the License at
 *
 *     https://www.apache.org/licenses/LICENSE-2.0
 */
package io.github.bams22.outboxer.spring.flyway;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import com.zaxxer.hikari.HikariDataSource;
import java.nio.charset.StandardCharsets;
import java.sql.SQLException;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import javax.sql.DataSource;
import liquibase.Contexts;
import liquibase.LabelExpression;
import liquibase.Liquibase;
import liquibase.database.jvm.JdbcConnection;
import liquibase.resource.ClassLoaderResourceAccessor;
import org.flywaydb.core.Flyway;
import org.flywaydb.core.api.MigrationVersion;
import org.flywaydb.core.api.configuration.FluentConfiguration;
import org.flywaydb.core.api.exception.FlywayValidateException;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import org.springframework.boot.autoconfigure.AutoConfigurations;
import org.springframework.boot.test.context.runner.ApplicationContextRunner;
import org.springframework.core.io.ClassPathResource;
import org.springframework.jdbc.datasource.DelegatingDataSource;
import org.testcontainers.containers.PostgreSQLContainer;
import org.testcontainers.junit.jupiter.Container;
import org.testcontainers.junit.jupiter.Testcontainers;

/**
 * Upgrade path from installations that applied the outbox migrations through the application's
 * Flyway instance (history in {@code public.flyway_schema_history}, ≤ 0.4.0) to the starter-managed
 * instance (ADR-0028): the first boot fails with the baseline recipe, the documented one-time
 * baseline records the existing objects <em>and still applies the migrations the running jar adds
 * on top of them</em>, and later boots need nothing.
 *
 * <p>The fixture is frozen at the 0.4.0 migration set (V001…V007) rather than migrated with the
 * current one. Migrating with the current set would leave nothing for the upgrade to apply, and the
 * baseline assertions would hold for any baseline version — including one high enough to skip the
 * newest migration, the failure this test exists to catch.
 */
@Testcontainers
class OutboxFlywayUpgradeIT {

    @Container
    static PostgreSQLContainer<?> POSTGRES =
            new PostgreSQLContainer<>("postgres:15")
                    .withDatabaseName("outboxer")
                    .withUsername("outboxer")
                    .withPassword("outboxer");

    /**
     * Highest outbox migration a ≤ 0.4.0 install applied.
     */
    private static final String LEGACY_HIGHEST_VERSION = "7";

    static HikariDataSource dataSource;

    @BeforeAll
    static void legacyInstall() throws SQLException {
        dataSource = new HikariDataSource();
        dataSource.setJdbcUrl(POSTGRES.getJdbcUrl());
        dataSource.setUsername(POSTGRES.getUsername());
        dataSource.setPassword(POSTGRES.getPassword());
        dataSource.setMaximumPoolSize(4);

        // What a ≤ 0.4.0 deployment left behind: the outbox migrations that shipped back then
        // (V001…V007) recorded in the application's own history table, tables present in
        // event_outboxer. target=7 freezes the fixture there — everything the running jar adds on
        // top (V008–V016) must be left for the upgrade to apply.
        Flyway.configure()
                .dataSource(dataSource)
                .locations(
                        OutboxFlywayLocations.CORE,
                        OutboxFlywayLocations.ARCHIVE,
                        OutboxFlywayLocations.LOCK)
                .target(MigrationVersion.fromVersion(LEGACY_HIGHEST_VERSION))
                .placeholders(Map.of("eventOutboxerSchema", "event_outboxer"))
                .load()
                .migrate();

        assertThat(archiveColumns()).doesNotContain("dedup_key", "version");
    }

    @AfterAll
    static void close() {
        dataSource.close();
    }

    private static FluentConfiguration migrations(String schema) {
        return Flyway.configure()
                .dataSource(dataSource)
                .locations(
                        OutboxFlywayLocations.CORE,
                        OutboxFlywayLocations.ARCHIVE,
                        OutboxFlywayLocations.LOCK)
                .schemas(schema)
                .placeholders(Map.of("eventOutboxerSchema", schema));
    }

    @Test
    void preProvisionedSchemaRequiresNoCreatePrivilegeOnTheDatabase() throws SQLException {
        try (var conn = dataSource.getConnection();
                var st = conn.createStatement()) {
            st.execute("CREATE ROLE schema_owner");
            st.execute("CREATE SCHEMA provided AUTHORIZATION schema_owner");
        }
        // SET ROLE belongs to fresh migration connections, outside the shared test pool.
        var flyway =
                migrations("provided")
                        .dataSource(
                                POSTGRES.getJdbcUrl(),
                                POSTGRES.getUsername(),
                                POSTGRES.getPassword())
                        .initSql("SET ROLE schema_owner")
                        .load();
        assertThat(flyway.migrate().migrationsExecuted).isEqualTo(16);
    }

    @Test
    void manualChecksumUpgradeOnlyAcceptsReleasedScripts() throws Exception {
        String schema = "checksum_outbox";
        var config = migrations(schema);
        config.target("9").load().migrate();
        // Recreate the checksums in an installation of 0.10.0, including the optional lease lane.
        try (var conn = dataSource.getConnection();
                var st = conn.createStatement()) {
            assertThat(
                            st.executeUpdate(
                                    """
                                    UPDATE checksum_outbox.flyway_schema_history
                                    SET checksum = (ARRAY[816058464, -1689026511, 1768941152, -979104087,
                                        852237924, -2068661923, 1078980535, 1785112549, 1269824569])[version::int]
                                    WHERE type = 'SQL'
                                    """))
                    .isEqualTo(9);
        }
        var current = config.target(MigrationVersion.LATEST).load();
        assertThatThrownBy(current::migrate).isInstanceOf(FlywayValidateException.class);
        var upgrade =
                new ClassPathResource("event-outboxer/upgrade/0.11.0-flyway.sql")
                        .getContentAsString(StandardCharsets.UTF_8)
                        .replace(
                                "event_outboxer.flyway_schema_history",
                                schema + ".flyway_schema_history");
        try (var conn = dataSource.getConnection();
                var st = conn.createStatement()) {
            assertThat(st.executeUpdate(upgrade)).isEqualTo(9);
            assertThat(st.executeUpdate(upgrade)).isZero();
        }
        assertThat(current.migrate().migrationsExecuted).isEqualTo(7);
        current.validate();

        // The pre-coalescing V004, application migrations, failed attempts and baselines
        // must never be treated as an applied 0.10.0 script.
        try (var conn = dataSource.getConnection();
                var st = conn.createStatement()) {
            st.executeUpdate(
                    """
                    UPDATE checksum_outbox.flyway_schema_history SET checksum = -441136437 WHERE version = '004';
                    UPDATE checksum_outbox.flyway_schema_history SET checksum = 816058464, script = 'V001__orders.sql' WHERE version = '001';
                    UPDATE checksum_outbox.flyway_schema_history SET checksum = -1689026511, success = false WHERE version = '002';
                    UPDATE checksum_outbox.flyway_schema_history SET checksum = 1768941152, type = 'BASELINE' WHERE version = '003';
                    """);
            assertThat(st.executeUpdate(upgrade)).isZero();
        }
        assertThatThrownBy(current::validate).isInstanceOf(FlywayValidateException.class);
    }

    @Test
    void replayAllScriptsWithIndependentHistoriesPreservesDataAndConstraints() throws Exception {
        String schema = "replay_outbox";
        var config = migrations(schema);
        config.target("5").load().migrate();
        try (var conn = dataSource.getConnection();
                var st = conn.createStatement()) {
            st.execute(
                    """
                    -- Resume partially applied payload migrations in this schema only.
                    ALTER TABLE replay_outbox.events ADD COLUMN payload_format VARCHAR(64);
                    ALTER TABLE replay_outbox.event_archive ADD COLUMN payload_binary BYTEA;
                    INSERT INTO replay_outbox.workers (worker_id, host) VALUES ('old', 'test');
                    INSERT INTO replay_outbox.events (id, event_type, payload, payload_class, status)
                    VALUES (gen_random_uuid(), 'A', '{}', 'Json', 'PENDING');
                    INSERT INTO replay_outbox.events
                        (id, event_type, payload, payload_class, status, created_at, run_at)
                    VALUES (gen_random_uuid(), 'FAILED', '{}', 'Json', 'DISABLED', '2000-01-01', '2001-01-01');
                    INSERT INTO replay_outbox.event_archive
                        (id, event_type, payload, payload_class, priority, attempts, created_at, run_at, archived_by)
                    VALUES (gen_random_uuid(), 'A', '{}', 'Json', 0, 1, now(), now(), 'old');
                    INSERT INTO replay_outbox.entity_locks (lock_key, owner_token, acquired_at, expires_at)
                    VALUES ('order', 'owner', now(), now() + interval '1 hour');
                    """);
        }
        config.target(MigrationVersion.LATEST).load().migrate();
        assertThat(
                        OutboxFlywayIT.strings(
                                dataSource,
                                """
                                SELECT payload_format FROM replay_outbox.events
                                UNION ALL SELECT payload_format FROM replay_outbox.event_archive
                                """))
                .containsExactly("jackson-json", "jackson-json", "jackson-json");
        assertThat(
                        OutboxFlywayIT.strings(
                                dataSource,
                                """
                                SELECT event_type FROM replay_outbox.events
                                WHERE (status = 'PENDING' AND disabled_at IS NULL)
                                   OR (status = 'DISABLED' AND run_at = '2001-01-01'
                                        AND disabled_at BETWEEN (SELECT started_at FROM replay_outbox.workers WHERE worker_id = 'old')
                                                            AND clock_timestamp())
                                ORDER BY event_type
                                """))
                .containsExactly("A", "FAILED");
        try (var conn = dataSource.getConnection();
                var st = conn.createStatement()) {
            st.execute(
                    """
                    INSERT INTO replay_outbox.events
                        (id, event_type, payload_binary, payload_format, payload_class, status, version, dedup_key)
                    VALUES (gen_random_uuid(), 'B', 'bytes', 'protobuf', 'Bytes', 'PENDING', 12, 'key');
                    INSERT INTO replay_outbox.event_archive
                        (id, event_type, payload_binary, payload_format, payload_class, priority,
                         attempts, created_at, run_at, archived_by, version, dedup_key)
                    VALUES (gen_random_uuid(), 'B', 'bytes', 'protobuf', 'Bytes', 0, 3, now(), now(), 'old', 17, 'key');
                    INSERT INTO replay_outbox.relay_jobs
                        (id,binding,requested_from,requested_until,json_value,scan_until,rate,selected,inspected)
                    VALUES (gen_random_uuid(),'orders','2026-01-01T00:00:00Z','2026-01-02T00:00:00Z',false,now(),50,1,1);
                    INSERT INTO replay_outbox.relay_job_items (job_id,source_id,archived_at)
                    SELECT id,gen_random_uuid(),now() FROM replay_outbox.relay_jobs;
                    """);
        }

        var original = snapshot();
        assertThat(original)
                .anyMatch(row -> row.startsWith("events_payload_exactly_one:"))
                .anyMatch(row -> row.startsWith("event_archive_payload_exactly_one:"));
        // Force actual execution of every script. A second migrate() with the original
        // history table would only check the recorded checksums.
        var replay =
                config.table("replay_history").baselineOnMigrate(true).baselineVersion("0").load();
        assertThat(replay.migrate().migrationsExecuted).isEqualTo(16);
        assertThat(snapshot()).isEqualTo(original);
        for (String lane : List.of("core", "archive", "lock")) {
            try (var conn = dataSource.getConnection();
                    var resources = new ClassLoaderResourceAccessor();
                    var liquibase =
                            new Liquibase(
                                    "db/changelog/outbox/" + lane + "/changelog.xml",
                                    resources,
                                    new JdbcConnection(conn))) {
                liquibase.setChangeLogParameter("eventOutboxerSchema", schema);
                liquibase.update(new Contexts(), new LabelExpression());
            }
        }
        assertThat(
                        OutboxFlywayIT.strings(
                                dataSource, "SELECT count(*) FROM public.databasechangelog"))
                .containsExactly("16");
        assertThat(snapshot()).isEqualTo(original);
    }

    private static List<String> snapshot() throws SQLException {
        return OutboxFlywayIT.strings(
                dataSource,
                """
                SELECT to_jsonb(e)::text FROM replay_outbox.events e
                UNION ALL SELECT to_jsonb(a)::text FROM replay_outbox.event_archive a
                UNION ALL SELECT to_jsonb(l)::text FROM replay_outbox.entity_locks l
                UNION ALL SELECT to_jsonb(w)::text FROM replay_outbox.workers w
                UNION ALL SELECT to_jsonb(j)::text FROM replay_outbox.relay_jobs j
                UNION ALL SELECT to_jsonb(i)::text FROM replay_outbox.relay_job_items i
                UNION ALL SELECT 'func:' || xmin::text FROM pg_proc
                    WHERE oid = 'replay_outbox.set_event_disabled_at()'::regprocedure
                UNION ALL SELECT 'trigger:' || xmin::text FROM pg_trigger
                    WHERE tgrelid = 'replay_outbox.events'::regclass AND tgname = 'events_set_disabled_at'
                UNION ALL SELECT conname || ':' || oid FROM pg_constraint
                    WHERE connamespace = 'replay_outbox'::regnamespace
                      AND conrelid IN ('replay_outbox.events'::regclass, 'replay_outbox.event_archive'::regclass,
                                       'replay_outbox.entity_locks'::regclass, 'replay_outbox.workers'::regclass,
                                       'replay_outbox.relay_jobs'::regclass,'replay_outbox.relay_job_items'::regclass)
                UNION ALL SELECT indexrelid::text FROM pg_index
                    WHERE indrelid IN ('replay_outbox.events'::regclass, 'replay_outbox.event_archive'::regclass,
                                       'replay_outbox.entity_locks'::regclass, 'replay_outbox.workers'::regclass,
                                       'replay_outbox.relay_jobs'::regclass,'replay_outbox.relay_job_items'::regclass)
                ORDER BY 1
                """);
    }

    @Test
    @DisplayName("first boot explains the baseline; baseline once; subsequent boots are clean")
    void upgradeRecipe() {
        ApplicationContextRunner runner =
                new ApplicationContextRunner()
                        .withConfiguration(
                                AutoConfigurations.of(OutboxFlywayAutoConfiguration.class))
                        // Wrapped so the runner's context close does not shut the shared pool
                        // (Spring infers close() as the destroy method of a HikariDataSource).
                        .withBean(
                                "dataSource",
                                DataSource.class,
                                () -> new DelegatingDataSource(dataSource))
                        .withPropertyValues("event-outboxer.storage.type=postgres");

        runner.run(
                ctx -> {
                    assertThat(ctx).hasFailed();
                    assertThat(ctx.getStartupFailure())
                            .hasStackTraceContaining(
                                    "event-outboxer.flyway.baseline-on-migrate=true")
                            .hasStackTraceContaining("event-outboxer.flyway.baseline-version");
                });

        // Baseline at the highest migration the legacy install actually applied, never higher:
        // Flyway treats everything at or below the baseline as done, so baselining at 8 here would
        // skip V008 forever and break every archive-mode markProcessed at runtime.
        runner.withPropertyValues(
                        "event-outboxer.flyway.baseline-on-migrate=true",
                        "event-outboxer.flyway.baseline-version=" + LEGACY_HIGHEST_VERSION)
                .run(
                        ctx -> {
                            assertThat(ctx).hasNotFailed();
                            assertThat(history())
                                    .containsExactly(
                                            Map.of("version", "7", "type", "BASELINE"),
                                            // Flyway records an applied migration under the
                                            // version as written in its filename ("008"); the
                                            // BASELINE row carries the configured property value.
                                            Map.of("version", "008", "type", "SQL"),
                                            Map.of("version", "009", "type", "SQL"),
                                            Map.of("version", "010", "type", "SQL"),
                                            Map.of("version", "011", "type", "SQL"),
                                            Map.of("version", "012", "type", "SQL"),
                                            Map.of("version", "013", "type", "SQL"),
                                            Map.of("version", "014", "type", "SQL"),
                                            Map.of("version", "015", "type", "SQL"),
                                            Map.of("version", "016", "type", "SQL"));
                            // The whole point of the recipe: the migration the running jar needs
                            // is applied on top of the baseline, not hidden by it.
                            assertThat(archiveColumns()).contains("dedup_key", "version");
                        });

        runner.run(
                ctx -> {
                    assertThat(ctx).hasNotFailed();
                    assertThat(history()).hasSize(10);
                });
    }

    private static List<String> archiveColumns() throws SQLException {
        return OutboxFlywayIT.strings(
                dataSource,
                "SELECT column_name FROM information_schema.columns WHERE table_schema ="
                        + " 'event_outboxer' AND table_name = 'event_archive'");
    }

    private static List<Map<String, String>> history() throws SQLException {
        var entries = new ArrayList<Map<String, String>>();
        try (var connection = dataSource.getConnection();
                var statement = connection.createStatement();
                var rows =
                        statement.executeQuery(
                                "SELECT version, type FROM event_outboxer.flyway_schema_history"
                                        + " ORDER BY installed_rank")) {
            while (rows.next()) {
                entries.add(Map.of("version", rows.getString(1), "type", rows.getString(2)));
            }
        }
        return entries;
    }
}
