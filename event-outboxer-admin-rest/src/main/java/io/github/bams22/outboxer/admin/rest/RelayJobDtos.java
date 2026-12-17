/*
 * Copyright the event-outboxer authors.
 *
 * Licensed under the Apache License, Version 2.0 (the "License");
 * you may not use this file except in compliance with the License.
 * You may obtain a copy of the License at
 *
 *     https://www.apache.org/licenses/LICENSE-2.0
 */
package io.github.bams22.outboxer.admin.rest;

import io.github.bams22.outboxer.spi.RelayAdmin;
import io.github.bams22.outboxer.spi.RelayJobs;
import io.swagger.v3.oas.annotations.media.Schema;
import java.math.BigInteger;
import java.util.List;
import java.util.UUID;
import org.jspecify.annotations.Nullable;

@Schema(description = "HTTP contracts for bulk relay jobs")
public final class RelayJobDtos {
    private RelayJobDtos() {}

    @Schema(description = "Prepare a bulk relay operation without publishing any messages")
    public record Prepare(
            @Schema(
                            description = "Archive selection criteria",
                            requiredMode = Schema.RequiredMode.REQUIRED)
                    RelayDtos.@Nullable Filter filter,
            @Schema(
                            description = "Idempotency key for this preparation",
                            requiredMode = Schema.RequiredMode.REQUIRED)
                    @Nullable UUID requestId) {}

    @Schema(description = "Apply a command to the observed job version")
    public record Command(
            @Schema(
                            description = "Version from the most recent response",
                            type = "integer",
                            format = "int64",
                            minimum = "0",
                            requiredMode = Schema.RequiredMode.REQUIRED)
                    @Nullable Number version,
            @Schema(
                            description = "Messages per second, required for start and rate",
                            type = "integer",
                            format = "int32",
                            minimum = "1")
                    @Nullable Number rate) {

        long requiredVersion() {
            return integer(version, "version");
        }

        @Nullable Integer integerRate() {
            if (rate == null) return null;
            long value = integer(rate, "rate");
            if (value < Integer.MIN_VALUE || value > Integer.MAX_VALUE) {
                throw new IllegalArgumentException("rate exceeds the supported integer range");
            }
            return (int) value;
        }

        private static long integer(@Nullable Number value, String field) {
            if (value instanceof Integer
                    || value instanceof Long
                    || value instanceof Short
                    || value instanceof Byte) {
                return value.longValue();
            }
            if (value instanceof BigInteger big && big.bitLength() <= 63) {
                return big.longValue();
            }
            throw new IllegalArgumentException(field + " must be an integer");
        }
    }

    @Schema(description = "Bulk relay operation and its current progress")
    public record Job(
            @Schema(description = "Job ID") UUID id,
            @Schema(description = "Effective archive filter") RelayDtos.Filter filter,
            @Schema(description = "Lifecycle state") RelayJobs.Status status,
            @Schema(description = "Configured messages per second") int rate,
            @Schema(description = "Version for optimistic command checks") long version,
            @Schema(description = "Archive candidates inspected during preparation") long inspected,
            @Schema(description = "Ineligible or non-matching candidates") long excluded,
            @Schema(description = "Number of originals in the prepared selection") long selected,
            @Schema(description = "Total copies created in the outbox") long queued,
            @Schema(description = "Copies confirmed by the sender") long acknowledged,
            @Schema(description = "Copies that reached terminal failure") long failed,
            @Schema(description = "Copies with an unknown delivery result") long unknown,
            @Schema(description = "Selected originals that became unavailable") long skipped,
            @Schema(description = "Preparation request time", format = "date-time")
                    String createdAt,
            @Schema(description = "Most recent persisted job update", format = "date-time")
                    String updatedAt,
            @Schema(description = "Time the job started sending copies", format = "date-time")
                    @Nullable String startedAt,
            @Schema(description = "Reason the job failed") @Nullable String error) {

        static Job from(RelayJobs.Job job) {
            RelayAdmin.Filter filter = job.filter();
            return new Job(
                    job.id(),
                    new RelayDtos.Filter(
                            filter.source(),
                            filter.binding(),
                            filter.from().toString(),
                            filter.until().toString(),
                            filter.path(),
                            filter.value(),
                            filter.jsonValue()),
                    job.status(),
                    job.rate(),
                    job.version(),
                    job.inspected(),
                    job.excluded(),
                    job.selected(),
                    job.queued(),
                    job.acknowledged(),
                    job.failed(),
                    job.unknown(),
                    job.skipped(),
                    job.createdAt().toString(),
                    job.updatedAt().toString(),
                    job.startedAt() == null ? null : job.startedAt().toString(),
                    job.error());
        }
    }

    @Schema(description = "A page of bulk relay jobs")
    public record JobsPage(
            @Schema(description = "Jobs ordered by creation time and ID, newest first")
                    List<Job> jobs,
            @Schema(description = "Continuation of this list") @Nullable String nextCursor) {

        static JobsPage from(List<RelayJobs.Job> jobs, int limit) {
            List<RelayJobs.Job> page = jobs.subList(0, Math.min(jobs.size(), limit));
            String nextCursor =
                    jobs.size() <= limit
                            ? null
                            : page.getLast().createdAt() + "_" + page.getLast().id();
            return new JobsPage(page.stream().map(Job::from).toList(), nextCursor);
        }
    }

    @Schema(description = "An original selected for the bulk job")
    public record Item(
            @Schema(description = "Original outbox event ID") UUID sourceId,
            @Schema(description = "Archive time of the original", format = "date-time")
                    String archivedAt,
            @Schema(description = "New outbox event ID once enqueued") @Nullable UUID eventId,
            @Schema(description = "State of this selected original or its copy")
                    RelayJobs.ItemStatus status) {

        static Item from(RelayJobs.Item item) {
            return new Item(
                    item.sourceId(), item.archivedAt().toString(), item.eventId(), item.status());
        }
    }

    @Schema(description = "A page of relay job items")
    public record ItemsPage(
            @Schema(description = "Selected originals ordered by archive time and ID, newest first")
                    List<Item> items,
            @Schema(description = "Continuation of this job and status query")
                    @Nullable String nextCursor) {

        static ItemsPage from(List<RelayJobs.Item> items, int limit) {
            List<RelayJobs.Item> page = items.subList(0, Math.min(items.size(), limit));
            String nextCursor =
                    items.size() <= limit
                            ? null
                            : page.getLast().archivedAt() + "_" + page.getLast().sourceId();
            return new ItemsPage(page.stream().map(Item::from).toList(), nextCursor);
        }
    }
}
