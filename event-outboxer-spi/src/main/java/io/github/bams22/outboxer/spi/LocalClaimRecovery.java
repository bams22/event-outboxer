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
import java.time.Duration;
import java.util.List;
import java.util.Set;
import java.util.UUID;

/**
 * Optional two-phase local sweep for stores with blocking I/O. The engine protects queued and
 * running work between selection and update. A store must still check version and ownership.
 */
public interface LocalClaimRecovery {
    /**
     * A snapshot of one attempt belonging to the requested worker.
     *
     * @param id event id
     * @param version version at selection time
     */
    record Candidate(UUID id, long version) {}

    /**
     * Find up to {@code limit} aged PROCESSING claims owned by this worker. Exclude protected
     * ids before applying the limit to prevent starvation. No locks may span the two calls.
     */
    List<Candidate> find(Duration threshold, int limit, WorkerId worker, Set<UUID> protectedIds);

    /**
     * Requeue only candidates still matching id, version, owner, age and PROCESSING status.
     * Return the number of transitions. Never include a claim outside the supplied set.
     */
    int reclaim(Duration threshold, WorkerId worker, List<Candidate> candidates);
}
