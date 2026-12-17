/*
 * Copyright the event-outboxer authors.
 *
 * Licensed under the Apache License, Version 2.0 (the "License");
 * you may not use this file except in compliance with the License.
 * You may obtain a copy of the License at
 *
 *     https://www.apache.org/licenses/LICENSE-2.0
 */
package io.github.bams22.outboxer.spi;

import io.github.bams22.outboxer.domain.WorkerInfo;
import java.time.Instant;
import java.util.Objects;
import org.jspecify.annotations.Nullable;

/**
 * Registration and liveness data observed together for one worker.
 *
 * @param info registration details
 * @param lastHeartbeat most recent heartbeat in registry time, or null when unavailable
 * @param gracefulStop whether shutdown was requested, or null when unavailable
 */
public record WorkerStatus(
        WorkerInfo info, @Nullable Instant lastHeartbeat, @Nullable Boolean gracefulStop) {
    public WorkerStatus {
        Objects.requireNonNull(info, "info must not be null");
    }
}
