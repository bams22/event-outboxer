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

import io.github.bams22.outboxer.spi.RelayAdmin;
import io.github.bams22.outboxer.spi.RelayJobStore;
import io.github.bams22.outboxer.spi.RelayJobs;
import java.util.List;
import java.util.NoSuchElementException;
import java.util.UUID;
import lombok.Builder;
import org.jspecify.annotations.Nullable;

/**
 * Validates operator commands independently of HTTP authentication and serialization.
 *
 * <p>Construction requires a job store, transaction boundary, archive reader
 * and the application limits.
 */
final class DefaultRelayJobs implements RelayJobs {
    private final RelayJobStore store;
    private final RelayJobStore.Transaction transactions;
    private final RelayArchive archive;
    private final StreamRelayProperties.Bulk limits;

    @Builder
    private DefaultRelayJobs(
            RelayJobStore store,
            RelayJobStore.Transaction transactions,
            RelayArchive archive,
            StreamRelayProperties.Bulk limits) {
        this.store = requireNonNull(store, "store must not be null");
        this.transactions = requireNonNull(transactions, "transactions must not be null");
        this.archive = requireNonNull(archive, "archive must not be null");
        this.limits = requireNonNull(limits, "limits must not be null");
    }

    @Override
    public int defaultRate() {
        return limits.getDefaultRate();
    }

    @Override
    public int maxRate() {
        return limits.getMaxRate();
    }

    @Override
    public Job prepare(RelayAdmin.Filter filter, UUID requestId) {
        if (requestId == null || filter == null || filter.source() != RelayAdmin.Source.ARCHIVED)
            throw new IllegalArgumentException("Expected an archive filter and request ID");
        RelayJsonFilter.compile(filter);
        try {
            archive.checkRoute(filter.binding());
        } catch (RelayAdmin.Conflict disallowed) {
            // A retry can recover a lost response even if the sender policy has since changed.
            // Starting or resuming delivery still requires a currently allowed binding.
            try {
                var existing = job(requestId);
                if (existing.filter().equals(filter)) return existing;
            } catch (NoSuchElementException missing) {
                throw disallowed;
            }
            throw disallowed;
        }
        return transactions.execute(() -> store.prepare(filter, requestId, defaultRate()));
    }

    @Override
    public Job command(UUID id, long version, Action action, @Nullable Integer rate) {
        RelayJobs.validateCommand(version, action, rate, maxRate());
        return transactions.execute(
                () -> {
                    if (action == Action.START || action == Action.RESUME) {
                        var job = store.job(id);
                        archive.checkRoute(job.filter().binding());
                        if (action == Action.RESUME && job.rate() > maxRate())
                            throw new RelayAdmin.Conflict(
                                    "Reduce the rate to the current maximum before resuming");
                    }
                    return store.command(id, version, action, rate);
                });
    }

    @Override
    public Job job(UUID id) {
        return transactions.execute(() -> store.job(id));
    }

    @Override
    public List<Job> jobs(int limit, RelayAdmin.@Nullable Cursor after) {
        checkLimit(limit);
        return transactions.execute(() -> store.jobs(limit, after));
    }

    @Override
    public List<Item> items(
            UUID jobId, int limit, RelayAdmin.@Nullable Cursor after, @Nullable ItemStatus status) {
        checkLimit(limit);
        return transactions.execute(() -> store.items(jobId, limit, after, status));
    }

    private static void checkLimit(int limit) {
        if (limit < 1 || limit > 101)
            throw new IllegalArgumentException("Invalid relay job page size");
    }
}
