/*
 * Copyright the event-outboxer authors.
 *
 * Licensed under the Apache License, Version 2.0 (the "License");
 * you may not use this file except in compliance with the License.
 * You may obtain a copy of the License at
 *
 *     https://www.apache.org/licenses/LICENSE-2.0
 */
package io.github.bams22.outboxer.relay.stream;

import static java.util.Objects.requireNonNull;

import io.github.bams22.outboxer.domain.exception.PublishSerializationException;
import io.github.bams22.outboxer.spi.RelayAdmin;
import io.github.bams22.outboxer.spi.RelayAdmin.Selection;
import io.github.bams22.outboxer.spi.RelayJobStore;
import io.github.bams22.outboxer.spi.RelayJobs;
import java.util.List;
import lombok.Builder;
import lombok.extern.slf4j.Slf4j;

/**
 * One short database transaction per pass. The job row serializes preparation, creation of
 * outbox copies and operator commands across all replicas. No state lives in the scheduler.
 *
 * <p>Construction requires the job store, its transaction boundary, archive reader,
 * relay publisher and the local rate ceiling.
 */
@Slf4j
final class BulkRelayWorker {
    private final RelayJobStore jobs;
    private final RelayJobStore.Transaction transactions;
    private final RelayArchive archive;
    private final DefaultStreamOutboxPublisher publisher;
    private final int maxRate;

    @Builder
    private BulkRelayWorker(
            RelayJobStore jobs,
            RelayJobStore.Transaction transactions,
            RelayArchive archive,
            DefaultStreamOutboxPublisher publisher,
            int maxRate) {
        this.jobs = requireNonNull(jobs, "jobs must not be null");
        this.transactions = requireNonNull(transactions, "transactions must not be null");
        this.archive = requireNonNull(archive, "archive must not be null");
        this.publisher = requireNonNull(publisher, "publisher must not be null");
        if (maxRate < 1) throw new IllegalArgumentException("Expected a positive rate ceiling");
        this.maxRate = maxRate;
    }

    boolean step() {
        try {
            return transactions.execute(
                    () -> {
                        var work = jobs.poll(maxRate);
                        if (work == null) return false;
                        var job = work.job();
                        try {
                            switch (job.status()) {
                                case PREPARING -> scan(work);
                                case RUNNING -> enqueue(job, work.finalizing());
                                default ->
                                        throw new IllegalStateException(
                                                "Unexpected relay job state");
                            }
                            return true;
                        } catch (IllegalArgumentException
                                | RelayAdmin.Conflict
                                | PublishSerializationException permanent) {
                            throw new InvalidJob(job, permanent);
                        }
                    });
        } catch (InvalidJob failure) {
            // The previous transaction is rolled back, including any partially published copies.
            var job = failure.job;
            String reason =
                    failure.getCause() instanceof RelayAdmin.Conflict
                            ? "The sender no longer permits this binding"
                            : "Cannot read the filter or encode the archived envelope";
            log.warn("Cannot continue relay job {}: {}", job.id(), reason);
            transactions.execute(
                    () -> {
                        jobs.fail(job.id(), job.version(), reason);
                        return null;
                    });
            return false;
        }
    }

    boolean cleanup() {
        return transactions.execute(jobs::cleanup) > 0;
    }

    private void scan(RelayJobStore.Work work) {
        var job = work.job();
        var filter = job.filter();
        if (!filter.from().isBefore(work.until())) {
            jobs.append(job.id(), null, 0, List.of());
            return;
        }
        var frozen =
                new RelayAdmin.Filter(
                        filter.source(),
                        filter.binding(),
                        filter.from(),
                        work.until(),
                        filter.path(),
                        filter.value(),
                        filter.jsonValue());
        var page = archive.search(frozen, RelayArchive.MAX_INSPECTED, work.cursor());
        var matches =
                page.messages().stream()
                        .filter(row -> !row.coalesced() && row.originalEventId() == null)
                        .map(row -> new Selection(row.id(), row.archivedAt()))
                        .toList();
        jobs.append(job.id(), page.nextCursor(), page.inspected(), matches);
    }

    private void enqueue(RelayJobs.Job job, int finalizing) {
        int capacity = job.capacity(finalizing);
        if (capacity == 0) return;
        List<Selection> selected = jobs.next(job.id(), capacity);
        if (selected.isEmpty()) return;
        var filter = job.filter();
        var eligible = archive.eligible(filter, RelayJsonFilter.compile(filter), selected, true);
        var skipped =
                selected.stream()
                        .map(Selection::id)
                        .filter(id -> !eligible.containsKey(id))
                        .toList();
        List<RelayAdmin.Copy> copies =
                eligible.isEmpty()
                        ? List.of()
                        : RelayArchive.copies(
                                List.copyOf(eligible.keySet()),
                                publisher.publishAll(BulkRelayHandler.TYPE, eligible.values()));
        jobs.enqueued(job.id(), copies, skipped);
    }

    private static final class InvalidJob extends RuntimeException {
        private final RelayJobs.Job job;

        InvalidJob(RelayJobs.Job job, RuntimeException cause) {
            super(cause);
            this.job = job;
        }
    }
}
