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

import io.github.bams22.outboxer.domain.exception.EventStoreException;
import io.github.bams22.outboxer.spi.ConnectionSupplier;
import io.github.bams22.outboxer.storage.postgres.internal.OutboxJdbcRunner;
import io.github.bams22.outboxer.storage.postgres.internal.OutboxJdbcRunner.ResultSetMapper;
import java.sql.Connection;
import java.sql.PreparedStatement;
import java.sql.SQLException;
import java.sql.Timestamp;
import java.time.Instant;
import java.util.List;
import java.util.Optional;
import java.util.UUID;
import org.jspecify.annotations.Nullable;

/**
 * Short, transaction-bound JDBC operations shared by job management and admission.
 * The caller commits each unit of work. PostgreSQL array parameters keep each chunk
 * a single statement regardless of its size.
 */
final class RelayJobSql {
    private final OutboxJdbcRunner jdbc;

    RelayJobSql(ConnectionSupplier connections) {
        jdbc = new OutboxJdbcRunner(connections);
    }

    <T> Optional<T> one(String sql, ResultSetMapper<T> mapper, @Nullable Object... args) {
        return query(sql, mapper, false, args);
    }

    // Validate isolation once per unit of work, on the initial row lock or reservation.
    // Later statements must see a concurrent request's committed counters and outcome.
    <T> Optional<T> reserve(String sql, ResultSetMapper<T> mapper, @Nullable Object... args) {
        return query(sql, mapper, true, args);
    }

    private <T> Optional<T> query(
            String sql, ResultSetMapper<T> mapper, boolean first, @Nullable Object[] args) {
        try {
            return jdbc.queryOne(
                    sql,
                    ps -> {
                        bind(ps, args);
                        if (first
                                && ps.getConnection().getTransactionIsolation()
                                        != Connection.TRANSACTION_READ_COMMITTED) {
                            throw new IllegalStateException(
                                    "Relay jobs require a READ COMMITTED transaction");
                        }
                    },
                    mapper);
        } catch (SQLException e) {
            throw new EventStoreException("Reading relay job failed", e);
        }
    }

    <T> List<T> list(String sql, ResultSetMapper<T> mapper, @Nullable Object... args) {
        try {
            return jdbc.queryList(sql, ps -> bind(ps, args), mapper);
        } catch (SQLException e) {
            throw new EventStoreException("Listing relay job rows failed", e);
        }
    }

    int update(String sql, @Nullable Object... args) {
        try {
            return jdbc.update(sql, ps -> bind(ps, args));
        } catch (SQLException e) {
            throw new EventStoreException("Updating relay job failed", e);
        }
    }

    private static void bind(PreparedStatement ps, @Nullable Object[] args) throws SQLException {
        var connection = ps.getConnection();
        if (connection.getAutoCommit()) {
            throw new IllegalStateException(
                    "Relay jobs require a transaction on the outbox data source");
        }
        for (int i = 0; i < args.length; i++) {
            Object value =
                    switch (args[i]) {
                        case Instant time -> Timestamp.from(time);
                        case UUID[] ids -> connection.createArrayOf("uuid", ids);
                        case Instant[] times -> connection.createArrayOf("timestamptz", times);
                        case Enum<?> state -> state.name();
                        case null, default -> args[i];
                    };
            ps.setObject(i + 1, value);
        }
    }
}
