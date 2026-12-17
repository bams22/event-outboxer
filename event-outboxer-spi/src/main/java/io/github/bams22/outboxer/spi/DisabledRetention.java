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

import java.time.Instant;

/**
 * Optional capability of an {@link OutboxAdmin} that records when each event entered
 * {@code DISABLED}. The maintenance task requires it for automatic disabled-event cleanup.
 */
public interface DisabledRetention {
    /**
     * Read the clock that stamps transitions to {@code DISABLED}, once per cleanup pass.
     * Adapters using the engine clock can reuse the engine's sample.
     *
     * @param engineTime time at the beginning of the maintenance pass
     * @return the reference time for all disabled-event cutoffs
     */
    default Instant disabledRetentionTime(Instant engineTime) {
        return engineTime;
    }

    /**
     * Delete up to {@code limit} expired disabled events across all event types in one batch.
     * Apply the policy and verify the current status atomically with deletion, skipping rows
     * another operator is changing. Events without a disabling time are always retained.
     *
     * @param policy cutoffs for the current maintenance pass
     * @param limit positive maximum number of rows
     * @return the number of rows deleted
     */
    int purgeExpiredDisabled(DisabledRetentionPolicy policy, int limit);
}
