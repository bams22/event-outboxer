/*
 * Copyright the event-outboxer authors.
 *
 * Licensed under the Apache License, Version 2.0 (the "License");
 * you may not use this file except in compliance with the License.
 * You may obtain a copy of the License at
 *
 *     https://www.apache.org/licenses/LICENSE-2.0
 */
package io.github.bams22.outboxer.storage.inmemory;

import static org.assertj.core.api.Assertions.assertThat;

import io.github.bams22.outboxer.domain.WorkerId;
import io.github.bams22.outboxer.spi.WorkerRegistry;
import io.github.bams22.outboxer.spi.WorkerStatus;
import io.github.bams22.outboxer.spi.contracts.AbstractWorkerRegistryContractTest;
import java.time.Instant;
import org.junit.jupiter.api.Test;

class InMemoryWorkerRegistryTest extends AbstractWorkerRegistryContractTest {

    @Override
    protected WorkerRegistry newRegistry() {
        return new InMemoryWorkerRegistry();
    }

    @Test
    void diagnosticsReadHeartbeatAndStopFlagTogether() {
        WorkerId id = new WorkerId("live");
        var info = workerInfo(id, "host");
        Instant heartbeat = Instant.parse("2026-01-01T12:00:00Z");
        registry.register(info);
        registry.heartbeat(id, heartbeat);
        assertThat(registry.findAllStatus())
                .containsExactly(new WorkerStatus(info, heartbeat, false));
        registry.markGracefulStop(id);
        assertThat(registry.findAllStatus())
                .containsExactly(new WorkerStatus(info, heartbeat, true));
    }
}
