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

import io.github.bams22.outboxer.domain.WorkerId;
import io.github.bams22.outboxer.domain.exception.EventStoreException;
import io.github.bams22.outboxer.spi.LocalClaimRecovery;
import io.github.bams22.outboxer.storage.postgres.internal.OutboxJdbcRunner;
import java.sql.SQLException;
import java.time.Duration;
import java.util.List;
import java.util.Set;
import java.util.UUID;

/**
 * Local sweeper with an optimistic boundary between candidate selection and guarded recovery.
 * Both statements use database time. A slow connection cannot block unrelated dispatches.
 */
final class PostgresLocalClaimRecovery implements LocalClaimRecovery {
    private final OutboxJdbcRunner jdbc;
    private final String select;
    private final String update;

    PostgresLocalClaimRecovery(OutboxJdbcRunner jdbc, SchemaResolver tables) {
        this.jdbc = jdbc;
        select =
                """
                SELECT id, version FROM %s
                WHERE status = 'PROCESSING' AND claimed_by = ?
                    AND claimed_at < now() - make_interval(secs => ?)
                    AND NOT (id = ANY(?))
                ORDER BY claimed_at, id LIMIT ? FOR UPDATE SKIP LOCKED
                """
                        .formatted(tables.events());
        update =
                """
                WITH candidates AS (
                    SELECT e.id, e.version FROM %1$s e
                    JOIN unnest(?::uuid[], ?::bigint[]) AS c(id, version)
                        ON e.id = c.id AND e.version = c.version
                    WHERE e.status = 'PROCESSING' AND e.claimed_by = ?
                        AND e.claimed_at < now() - make_interval(secs => ?)
                    FOR UPDATE OF e SKIP LOCKED
                )
                UPDATE %1$s e SET status = 'PENDING', claimed_by = NULL, claimed_at = NULL,
                    attempts = attempts + 1, version = e.version + 1, run_at = now(),
                    last_fail_reason = 'swept: abandoned local claim'
                FROM candidates c WHERE e.id = c.id AND e.version = c.version
                """
                        .formatted(tables.events());
    }

    @Override
    public List<Candidate> find(
            Duration threshold, int limit, WorkerId worker, Set<UUID> protectedIds) {
        if (limit <= 0) throw new IllegalArgumentException("limit must be positive");
        try {
            return jdbc.queryList(
                    select,
                    ps -> {
                        ps.setString(1, worker.value());
                        ps.setDouble(2, threshold.toMillis() / 1000.0);
                        ps.setObject(3, protectedIds.toArray(UUID[]::new));
                        ps.setInt(4, limit);
                    },
                    rs -> new Candidate(rs.getObject(1, UUID.class), rs.getLong(2)));
        } catch (SQLException ex) {
            throw new EventStoreException("select abandoned claims failed", ex);
        }
    }

    @Override
    public int reclaim(Duration threshold, WorkerId worker, List<Candidate> candidates) {
        if (candidates.isEmpty()) return 0;
        try {
            return jdbc.update(
                    update,
                    ps -> {
                        ps.setObject(
                                1, candidates.stream().map(Candidate::id).toArray(UUID[]::new));
                        ps.setObject(
                                2, candidates.stream().mapToLong(Candidate::version).toArray());
                        ps.setString(3, worker.value());
                        ps.setDouble(4, threshold.toMillis() / 1000.0);
                    });
        } catch (SQLException ex) {
            throw new EventStoreException("reclaim abandoned claims failed", ex);
        }
    }
}
