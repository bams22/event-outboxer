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
import java.util.List;
import java.util.UUID;
import org.jspecify.annotations.Nullable;

/**
 * Optional operator controls for durable, confirmed relay batches.
 * A job owns its binding through the last outstanding copy.
 */
public interface RelayJobs {
    /**
     * Initial attempts per second suggested by the application.
     */
    int defaultRate();

    /**
     * Application ceiling for the attempts per second on one binding.
     */
    int maxRate();

    /**
     * Begin collecting originals, or return the existing job for this request.
     */
    Job prepare(RelayAdmin.Filter filter, UUID requestId);

    /**
     * Change a job only if its control version matches the operator's preview.
     */
    Job command(UUID id, long version, Action action, @Nullable Integer rate);

    /**
     * Get one job or throw {@link java.util.NoSuchElementException}.
     */
    Job job(UUID id);

    /**
     * List jobs by descending creation time and ID. The cursor is exclusive.
     */
    List<Job> jobs(int limit, RelayAdmin.@Nullable Cursor after);

    /**
     * List job members by descending original archive time and ID, optionally by status.
     */
    List<Item> items(
            UUID jobId, int limit, RelayAdmin.@Nullable Cursor after, @Nullable ItemStatus status);

    /**
     * Lifecycle of a confirmed selection. Cancellation drains outstanding copies.
     */
    enum Status {
        PREPARING,
        READY,
        RUNNING,
        PAUSED,
        CANCELLING,
        CANCELLED,
        COMPLETED,
        FAILED
    }

    /**
     * Operator state transitions.
     */
    enum Action {
        START,
        PAUSE,
        RESUME,
        RATE,
        CANCEL
    }

    /**
     * Acknowledgement is the sender's confirmation. Missing evidence is reported as unknown.
     */
    enum ItemStatus {
        SELECTED,
        QUEUED,
        ACKNOWLEDGED,
        FAILED,
        UNKNOWN,
        SKIPPED
    }

    /**
     * One original and, after enqueue, its new outbox ID.
     * @param sourceId archived original
     * @param archivedAt exact timestamp used for revalidation
     * @param eventId fresh copy ID when queued
     * @param status current outcome
     */
    record Item(UUID sourceId, Instant archivedAt, @Nullable UUID eventId, ItemStatus status) {}

    /**
     * Durable counters for one republish operation.
     * @param id request ID and job identity
     * @param filter archive search as requested
     * @param status current lifecycle state
     * @param rate requested attempts per second
     * @param version control revision independent of progress
     * @param inspected candidates examined during preparation
     * @param excluded candidates omitted from the selection
     * @param selected original IDs collected so far
     * @param queued total copies created, including completed ones
     * @param acknowledged copies confirmed by the sender
     * @param failed copies disabled without an acknowledgement
     * @param unknown missing copies without an acknowledgement
     * @param skipped originals no longer eligible at enqueue time
     * @param createdAt start of preparation
     * @param updatedAt latest update
     * @param startedAt time of confirmation, when confirmed
     * @param error description of a preparation or enqueue failure, when applicable
     */
    record Job(
            UUID id,
            RelayAdmin.Filter filter,
            Status status,
            int rate,
            long version,
            long inspected,
            long excluded,
            long selected,
            long queued,
            long acknowledged,
            long failed,
            long unknown,
            long skipped,
            Instant createdAt,
            Instant updatedAt,
            @Nullable Instant startedAt,
            @Nullable String error) {
        /**
         * Room for this 100 ms pass. On a rate decrease wait for the existing excess to drain.
         */
        public int capacity() {
            return capacity(0);
        }

        /**
         * Include confirmed copies still waiting for the engine to finish the outbox write.
         * @param finalizing number of acknowledged copies still active in the queue
         * @return maximum number of new copies for this pass
         */
        public int capacity(int finalizing) {
            int batch = Math.min(100, 1 + (rate - 1) / 10);
            long outstanding = queued - acknowledged - failed - unknown + finalizing;
            return (int) Math.max(0, Math.min(batch, 2L * batch - outstanding));
        }
    }

    /**
     * Reject stale input shapes before attempting a command.
     */
    static void validateCommand(long version, Action action, @Nullable Integer rate, int maxRate) {
        if (version < 0 || action == null)
            throw new IllegalArgumentException("Expected a version and action");
        if (action == Action.START || action == Action.RATE) {
            if (rate == null || rate < 1 || rate > maxRate)
                throw new IllegalArgumentException("Expected a rate between 1 and " + maxRate);
        } else if (rate != null) {
            throw new IllegalArgumentException("Only start and rate accept a speed");
        }
    }
}
