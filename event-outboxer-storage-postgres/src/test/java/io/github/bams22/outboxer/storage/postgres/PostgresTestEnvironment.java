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

import com.zaxxer.hikari.HikariConfig;
import com.zaxxer.hikari.HikariDataSource;
import io.github.bams22.outboxer.spi.ConnectionSupplier;
import io.github.bams22.outboxer.storage.postgres.internal.OutboxJdbcRunner.ConnectionCallback;
import java.sql.Connection;
import java.sql.SQLException;
import java.sql.Statement;
import java.util.Map;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;
import javax.sql.DataSource;
import org.flywaydb.core.Flyway;
import org.postgresql.PGConnection;
import org.testcontainers.containers.PostgreSQLContainer;

/**
 * Shared Testcontainers + HikariCP + Flyway bootstrap for PostgreSQL integration tests. One
 * container per JVM — the singleton pattern amortises the ~2 s container startup across every IT
 * class in this module (JUnit 5's static {@code @Container} gives per-class lifecycle; a shared
 * singleton is noticeably faster).
 */
public final class PostgresTestEnvironment {

    /**
     * Must match the default in {@code PostgresStorageProperties.defaults()}.
     */
    public static final String SCHEMA = "event_outboxer";

    private static final PostgreSQLContainer<?> CONTAINER;
    private static final HikariDataSource DATA_SOURCE;

    static {
        CONTAINER =
                new PostgreSQLContainer<>("postgres:15")
                        .withDatabaseName("outboxer")
                        .withUsername("outboxer")
                        .withPassword("outboxer");
        CONTAINER.start();
        Runtime.getRuntime()
                .addShutdownHook(new Thread(CONTAINER::stop, "pg-testcontainer-shutdown"));

        HikariConfig cfg = new HikariConfig();
        cfg.setJdbcUrl(CONTAINER.getJdbcUrl());
        cfg.setUsername(CONTAINER.getUsername());
        cfg.setPassword(CONTAINER.getPassword());
        cfg.setMaximumPoolSize(16);
        DATA_SOURCE = new HikariDataSource(cfg);

        Flyway.configure()
                .dataSource(DATA_SOURCE)
                .locations(
                        "classpath:event-outboxer/migration/core",
                        "classpath:event-outboxer/migration/archive")
                .placeholders(Map.of("eventOutboxerSchema", SCHEMA))
                .load()
                .migrate();
    }

    private PostgresTestEnvironment() {}

    public static DataSource dataSource() {
        return DATA_SOURCE;
    }

    /**
     * Simple {@link ConnectionSupplier} that leases a pool connection per call and closes it on
     * release.
     */
    public static ConnectionSupplier connectionSupplier() {
        return new ConnectionSupplier() {
            @Override
            public Connection get() throws SQLException {
                return DATA_SOURCE.getConnection();
            }

            @Override
            public void release(Connection connection) throws SQLException {
                if (connection != null && !connection.isClosed()) {
                    connection.close();
                }
            }
        };
    }

    /**
     * Shares one test-owned connection across calls in a transaction.
     */
    static ConnectionSupplier connectionSupplier(Connection connection) {
        return new ConnectionSupplier() {
            @Override
            public Connection get() {
                return connection;
            }

            @Override
            public void release(Connection ignored) {
                // The caller owns the transaction and connection.
            }
        };
    }

    /**
     * Commit only when the second session has finished or is waiting on the first. Checking
     * the lock graph avoids relying on the two statements happening to overlap in time.
     */
    static <T> T overlap(Connection first, boolean shouldBlock, ConnectionCallback<T> action)
            throws Exception {
        try (Connection second = DATA_SOURCE.getConnection();
                var check =
                        first.prepareStatement(
                                "SELECT pg_backend_pid() = ANY(pg_blocking_pids(?))");
                var executor = Executors.newVirtualThreadPerTaskExecutor()) {
            check.setInt(1, second.unwrap(PGConnection.class).getBackendPID());
            var result = executor.submit(() -> action.run(second));
            boolean blocked = false;
            try {
                long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(10);
                while (!result.isDone() && !blocked) {
                    if (System.nanoTime() - deadline >= 0) {
                        throw new AssertionError("Second session never reached the locked row");
                    }
                    try (var rows = check.executeQuery()) {
                        rows.next();
                        blocked = rows.getBoolean(1);
                    }
                }
            } finally {
                first.commit();
            }
            T value = result.get(10, TimeUnit.SECONDS);
            assertThat(blocked).as("second session waited on the first").isEqualTo(shouldBlock);
            return value;
        }
    }

    /**
     * Wipe outbox tables between tests for isolation.
     */
    public static void truncate() {
        try (Connection conn = DATA_SOURCE.getConnection();
                Statement st = conn.createStatement()) {
            st.execute(
                    "TRUNCATE TABLE "
                            + SCHEMA
                            + ".events, "
                            + SCHEMA
                            + ".workers RESTART IDENTITY");
            st.execute(
                    "TRUNCATE TABLE "
                            + SCHEMA
                            + ".event_archive, "
                            + SCHEMA
                            + ".relay_requests, "
                            + SCHEMA
                            + ".relay_jobs, "
                            + SCHEMA
                            + ".relay_job_items RESTART IDENTITY");
        } catch (SQLException e) {
            throw new IllegalStateException("failed to truncate outbox tables", e);
        }
    }
}
