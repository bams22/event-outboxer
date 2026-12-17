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

import io.github.bams22.outboxer.domain.WorkerId;
import io.github.bams22.outboxer.domain.exception.EventStoreException;
import java.time.Instant;
import java.util.UUID;

/**
 * Guarded writes that complete one dispatch attempt. A negative verdict means another
 * attempt owns the row now. Decorators can limit their scope to these writes.
 */
public interface EventFinalizer {
    /**
     * Finalize success, skip or policy deletion. Delete the row from the active store (or move it to the
     * archive table if the archive feature is enabled — see ADR-0008).
     *
     * <p>Guarded by {@code WHERE id = :id AND version = :claimedVersion AND claimed_by =
     * :workerId}. Returns {@code false} if the row was already taken over by orphan recovery or
     * another force-reclaim.
     *
     * @throws EventStoreException if the SQL fails
     */
    boolean markProcessed(UUID id, WorkerId workerId, long claimedVersion);

    /**
     * Finalize a failed handler run scheduled for retry: update the row back to {@code PENDING},
     * clear {@code claimed_by}/{@code claimed_at}, bump {@code attempts} and {@code version},
     * record {@code reason} and the new {@code runAt}.
     *
     * <p>Guarded by {@code WHERE id = :id AND version = :claimedVersion AND claimed_by =
     * :workerId}.
     *
     * @throws EventStoreException if the SQL fails
     */
    boolean markForRetry(
            UUID id, WorkerId workerId, long claimedVersion, String reason, Instant runAt);

    /**
     * Finalize a run that exhausted its retry budget or returned explicit {@code Fail}.
     * Set {@code DISABLED}, clear the claim, advance {@code version} and record {@code reason}.
     * Stores supporting {@link DisabledRetention} must also record the transition time atomically
     * and preserve the scheduled {@code runAt}.
     *
     * <p>Guarded by {@code WHERE id = :id AND version = :claimedVersion AND claimed_by =
     * :workerId}.
     *
     * @throws EventStoreException if the SQL fails
     */
    boolean markDisabled(UUID id, WorkerId workerId, long claimedVersion, String reason);
}
