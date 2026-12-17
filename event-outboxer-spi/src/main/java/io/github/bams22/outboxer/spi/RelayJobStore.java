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
import io.github.bams22.outboxer.spi.RelayJobs.Action;
import io.github.bams22.outboxer.spi.RelayJobs.Item;
import io.github.bams22.outboxer.spi.RelayJobs.ItemStatus;
import io.github.bams22.outboxer.spi.RelayJobs.Job;
import java.time.Instant;
import java.util.List;
import java.util.UUID;
import java.util.function.Supplier;
import org.jspecify.annotations.Nullable;

/**
 * Durable queue of confirmed selections, shared across every relay worker for an outbox.
 * Call each operation inside a short transaction. Poll, select and write progress together.
 */
public interface RelayJobStore {
    /**
     * Create a job exactly once for this request ID during the retention period.
     */
    Job prepare(RelayAdmin.Filter filter, UUID requestId, int rate);

    /**
     * Apply a validated operation or throw {@link RelayAdmin.Conflict} for a stale view.
     */
    Job command(UUID id, long version, Action action, @Nullable Integer rate);

    /**
     * Retrieve a job by request ID.
     */
    Job job(UUID id);

    /**
     * Read a descending page of jobs by creation time and ID.
     */
    List<Job> jobs(int limit, RelayAdmin.@Nullable Cursor after);

    /**
     * Read a descending page of items by archive time and ID.
     */
    List<Item> items(
            UUID jobId, int limit, RelayAdmin.@Nullable Cursor after, @Nullable ItemStatus status);

    /**
     * Lock a due job until transaction end, reconciling outstanding copies when necessary.
     */
    @Nullable Work poll(int maxRate);

    /**
     * Poll without a local override of the persisted ceiling.
     */
    default @Nullable Work poll() {
        return poll(Integer.MAX_VALUE);
    }

    /**
     * Checkpoint one chunk atomically. A null cursor closes preparation.
     */
    void append(
            UUID jobId,
            RelayAdmin.@Nullable Cursor cursor,
            int inspected,
            List<RelayAdmin.Selection> matches);

    /**
     * Pick a bounded list of originals from the locked job.
     */
    List<RelayAdmin.Selection> next(UUID jobId, int limit);

    /**
     * Record the current transaction's new IDs and stale originals.
     */
    void enqueued(UUID jobId, List<RelayAdmin.Copy> copies, List<UUID> skipped);

    /**
     * Fail a job on an unrecoverable error if the operator did not intervene.
     */
    void fail(UUID jobId, long version, String reason);

    /**
     * Remove a bounded number of expired records.
     */
    int cleanup();

    /**
     * Check claim ownership and atomically spend one permit from the binding's current quota.
     */
    Permit permit(
            UUID eventId, WorkerId workerId, long claimedVersion, String binding, int maxRate);

    /**
     * Check a claim using the persisted rate without a local override.
     */
    default Permit permit(UUID eventId, WorkerId workerId, long claimedVersion, String binding) {
        return permit(eventId, workerId, claimedVersion, binding, Integer.MAX_VALUE);
    }

    /**
     * Idempotently persist a sender confirmation before outbox finalization.
     */
    void acknowledge(UUID eventId);

    /**
     * One locked slice of work.
     * @param job counters and filter
     * @param cursor last inspected candidate during preparation
     * @param until frozen exclusive upper bound
     * @param finalizing acknowledged copies that still occupy space in the active queue
     */
    record Work(Job job, RelayAdmin.@Nullable Cursor cursor, Instant until, int finalizing) {
        /**
         * A slice with no pending outbox finalizations.
         */
        public Work(Job job, RelayAdmin.@Nullable Cursor cursor, Instant until) {
            this(job, cursor, until, 0);
        }
    }

    /**
     * Decision for one individual attempt, including retries.
     */
    enum Permit {
        ALLOW,
        ACKNOWLEDGED,
        DEFER,
        STOP,
        PAUSED
    }

    /**
     * Runs a short transaction on the data source shared by the job and the publisher.
     */
    interface Transaction {
        /**
         * Commit only on normal completion, allowing null for an idle poll.
         */
        <T extends @Nullable Object> T execute(Supplier<T> action);
    }
}
