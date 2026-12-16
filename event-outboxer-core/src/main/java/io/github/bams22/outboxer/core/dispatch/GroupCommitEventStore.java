/*
 * Copyright the event-outboxer authors.
 *
 * Licensed under the Apache License, Version 2.0 (the "License");
 * you may not use this file except in compliance with the License.
 * You may obtain a copy of the License at
 *
 *     https://www.apache.org/licenses/LICENSE-2.0
 */
package io.github.bams22.outboxer.core.dispatch;

import io.github.bams22.outboxer.domain.ClaimedEvent;
import io.github.bams22.outboxer.domain.Event;
import io.github.bams22.outboxer.domain.PendingEvent;
import io.github.bams22.outboxer.domain.WorkerId;
import io.github.bams22.outboxer.spi.ClaimRequest;
import io.github.bams22.outboxer.spi.EventFinalizer;
import io.github.bams22.outboxer.spi.EventStore;
import io.github.bams22.outboxer.spi.EventStore.ProcessedMark;
import io.github.bams22.outboxer.spi.EventStore.RetryMark;
import io.github.bams22.outboxer.spi.LocalClaimRecovery;
import io.github.bams22.outboxer.spi.OutboxMetricsSnapshot;
import java.time.Duration;
import java.time.Instant;
import java.util.List;
import java.util.Optional;
import java.util.Set;
import java.util.UUID;

/**
 * Compatibility facade for callers decorating an entire store. The engine only decorates
 * finalization, leaving all other operations on the original store.
 */
public final class GroupCommitEventStore implements EventStore {
    private final EventStore delegate;
    private final EventFinalizer finalizer;

    public GroupCommitEventStore(EventStore delegate, WorkerId workerId, int maxBatchSize) {
        this.delegate = delegate;
        finalizer = new GroupCommitFinalizer(delegate, workerId, maxBatchSize);
    }

    @Override
    public boolean markProcessed(UUID id, WorkerId workerId, long claimedVersion) {
        return finalizer.markProcessed(id, workerId, claimedVersion);
    }

    @Override
    public boolean markForRetry(
            UUID id, WorkerId workerId, long claimedVersion, String reason, Instant runAt) {
        return finalizer.markForRetry(id, workerId, claimedVersion, reason, runAt);
    }

    @Override
    public Optional<LocalClaimRecovery> localClaimRecovery() {
        return delegate.localClaimRecovery();
    }

    // ---------------------------------------------------------------------------------------------
    // pass-through
    // ---------------------------------------------------------------------------------------------

    @Override
    public void save(PendingEvent event) {
        delegate.save(event);
    }

    @Override
    public void saveAll(List<PendingEvent> events) {
        delegate.saveAll(events);
    }

    @Override
    public List<ClaimedEvent> claim(ClaimRequest request) {
        return delegate.claim(request);
    }

    @Override
    public Set<UUID> markProcessedAll(List<ProcessedMark> marks, WorkerId workerId) {
        return delegate.markProcessedAll(marks, workerId);
    }

    @Override
    public Set<UUID> markForRetryAll(List<RetryMark> marks, WorkerId workerId) {
        return delegate.markForRetryAll(marks, workerId);
    }

    @Override
    public boolean markDisabled(UUID id, WorkerId workerId, long claimedVersion, String reason) {
        return delegate.markDisabled(id, workerId, claimedVersion, reason);
    }

    @Override
    public boolean release(
            UUID id, WorkerId workerId, long claimedVersion, String reason, Instant runAt) {
        return delegate.release(id, workerId, claimedVersion, reason, runAt);
    }

    @Override
    public int releaseClaimed(WorkerId workerId, Instant now) {
        return delegate.releaseClaimed(workerId, now);
    }

    @Override
    public boolean forceReclaim(UUID id, WorkerId workerId, long claimedVersion, Instant runAt) {
        return delegate.forceReclaim(id, workerId, claimedVersion, runAt);
    }

    @Override
    public boolean ownsClaim(UUID id, WorkerId workerId, long version) {
        return delegate.ownsClaim(id, workerId, version);
    }

    @Override
    public int sweepStaleOwned(
            Duration olderThan, int limit, WorkerId workerId, Set<UUID> protectedIds) {
        return delegate.sweepStaleOwned(olderThan, limit, workerId, protectedIds);
    }

    @Override
    public int sweepStale(Duration olderThan, int limit) {
        return delegate.sweepStale(olderThan, limit);
    }

    @Override
    public int reclaimOrphans(List<WorkerId> deadWorkers, Instant now) {
        return delegate.reclaimOrphans(deadWorkers, now);
    }

    @Override
    public Optional<Event> findById(UUID id) {
        return delegate.findById(id);
    }

    @Override
    public OutboxMetricsSnapshot metricsSnapshot() {
        return delegate.metricsSnapshot();
    }
}
