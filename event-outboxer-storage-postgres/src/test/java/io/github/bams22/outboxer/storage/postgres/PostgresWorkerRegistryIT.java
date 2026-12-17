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

import io.github.bams22.outboxer.domain.WorkerId;
import io.github.bams22.outboxer.spi.WorkerRegistry;
import io.github.bams22.outboxer.spi.WorkerStatus;
import io.github.bams22.outboxer.spi.contracts.AbstractWorkerRegistryContractTest;
import java.sql.Connection;
import java.sql.PreparedStatement;
import java.sql.SQLException;
import java.sql.Timestamp;
import java.time.Instant;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

class PostgresWorkerRegistryIT extends AbstractWorkerRegistryContractTest {

    @BeforeEach
    void truncateBetweenTests() {
        PostgresTestEnvironment.truncate();
    }

    @Override
    protected WorkerRegistry newRegistry() {
        return new PostgresWorkerRegistry(
                PostgresTestEnvironment.connectionSupplier(), PostgresStorageProperties.defaults());
    }

    @Test
    void diagnosticsFollowDatabaseHeartbeatAndGracefulStop() {
        WorkerId id = new WorkerId("live");
        registry.register(workerInfo(id, "host"));
        var info = registry.findById(id).orElseThrow();
        Instant stale = Instant.parse("2020-01-01T12:00:00Z");
        backdateHeartbeat(id, stale);
        assertThat(registry.findAllStatus()).containsExactly(new WorkerStatus(info, stale, false));

        registry.heartbeat(id, Instant.EPOCH);
        registry.markGracefulStop(id);
        var stopping = registry.findAllStatus().getFirst();
        assertThat(stopping.lastHeartbeat()).isAfter(stale);
        assertThat(stopping.gracefulStop()).isTrue();
    }

    /**
     * The PG adapter stamps heartbeats with the database clock and ignores the {@code at} argument,
     * so staleness has to be injected with a direct UPDATE.
     */
    @Override
    protected void backdateHeartbeat(WorkerId id, Instant at) {
        String sql =
                "UPDATE "
                        + PostgresTestEnvironment.SCHEMA
                        + ".workers SET last_heartbeat = ? WHERE worker_id = ?";
        try (Connection conn = PostgresTestEnvironment.dataSource().getConnection();
                PreparedStatement ps = conn.prepareStatement(sql)) {
            ps.setTimestamp(1, Timestamp.from(at));
            ps.setString(2, id.value());
            ps.executeUpdate();
        } catch (SQLException e) {
            throw new IllegalStateException("failed to backdate heartbeat for " + id, e);
        }
    }
}
