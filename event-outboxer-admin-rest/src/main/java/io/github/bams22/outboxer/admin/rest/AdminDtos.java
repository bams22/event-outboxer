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

import io.github.bams22.outboxer.domain.ArchivedEvent;
import io.github.bams22.outboxer.domain.Event;
import io.github.bams22.outboxer.domain.SerializedPayload;
import io.github.bams22.outboxer.spi.AdminCursor;
import io.github.bams22.outboxer.spi.ArchiveCursor;
import io.github.bams22.outboxer.spi.OutboxMetricsSnapshot;
import io.github.bams22.outboxer.spi.RelayJobs;
import io.github.bams22.outboxer.spi.WorkerStatus;
import io.swagger.v3.oas.annotations.media.Schema;
import java.time.Instant;
import java.time.format.DateTimeParseException;
import java.util.Base64;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import java.util.function.BiFunction;
import org.jspecify.annotations.Nullable;

/**
 * Wire DTOs of the admin REST API. Thin records on purpose: the domain types stay free to evolve
 * without turning refactorings into breaking API changes.
 */
public final class AdminDtos {

    private AdminDtos() {}

    public record EventResponse(
            @Schema(description = "Unique identifier") UUID id,
            @Schema(description = "Persisted event type") String eventType,
            @Schema(description = "Event state") String status,
            @Schema(description = "Processing attempts consumed") int attempts,
            @Schema(description = "Original publication time", format = "date-time")
                    Instant createdAt,
            @Schema(description = "Scheduled processing time", format = "date-time") Instant runAt,
            @Schema(description = "Last recorded failure or lifecycle reason")
                    @Nullable String lastFailReason,
            @Schema(description = "Identifier of the serialization format") String payloadFormat,
            @Schema(description = "Fully qualified name of the published DTO class")
                    String payloadClass,
            @Schema(description = "Text payload when stored in a text format")
                    @Nullable String payload,
            @Schema(description = "Base64 payload when stored in a binary format")
                    @Nullable String payloadBase64,
            @Schema(description = "Deduplication key when coalescing applies")
                    @Nullable String dedupKey,
            @Schema(description = "Configured processing priority") short priority,
            @Schema(description = "Trace context captured at publication")
                    Map<String, String> traceContext,
            @Schema(description = "Identifier of the worker owning the active claim")
                    @Nullable String claimedBy,
            @Schema(description = "Time the active claim was acquired", format = "date-time")
                    @Nullable String claimedAt,
            @Schema(
                            description =
                                    "Time the event entered its current DISABLED state, when known",
                            format = "date-time",
                            nullable = true)
                    @Nullable String disabledAt) {

        public EventResponse(
                UUID id,
                String eventType,
                String status,
                int attempts,
                Instant createdAt,
                Instant runAt,
                @Nullable String lastFailReason,
                String payloadFormat,
                String payloadClass,
                @Nullable String payload,
                @Nullable String payloadBase64,
                @Nullable String dedupKey,
                short priority,
                Map<String, String> traceContext,
                @Nullable String claimedBy,
                @Nullable String claimedAt) {
            this(
                    id,
                    eventType,
                    status,
                    attempts,
                    createdAt,
                    runAt,
                    lastFailReason,
                    payloadFormat,
                    payloadClass,
                    payload,
                    payloadBase64,
                    dedupKey,
                    priority,
                    traceContext,
                    claimedBy,
                    claimedAt,
                    null);
        }

        public EventResponse(
                UUID id,
                String eventType,
                String status,
                int attempts,
                Instant createdAt,
                Instant runAt,
                @Nullable String lastFailReason,
                String payloadFormat,
                String payloadClass,
                @Nullable String payload,
                @Nullable String payloadBase64,
                @Nullable String dedupKey) {
            this(
                    id,
                    eventType,
                    status,
                    attempts,
                    createdAt,
                    runAt,
                    lastFailReason,
                    payloadFormat,
                    payloadClass,
                    payload,
                    payloadBase64,
                    dedupKey,
                    (short) 0,
                    Map.of(),
                    null,
                    null);
        }

        static EventResponse from(Event e) {
            return new EventResponse(
                    e.id(),
                    e.eventType(),
                    e.status().name(),
                    e.attempts(),
                    e.createdAt(),
                    e.runAt(),
                    e.lastFailReason(),
                    e.payloadFormat(),
                    e.payloadClass(),
                    e.payload().text(),
                    base64(e.payload()),
                    e.dedupKey(),
                    e.priority(),
                    e.traceContext(),
                    e.claimedBy() == null ? null : e.claimedBy().value(),
                    iso(e.claimedAt()),
                    iso(e.disabledAt()));
        }
    }

    public record ArchivedEventResponse(
            @Schema(description = "Unique identifier") UUID id,
            @Schema(description = "Persisted event type") String eventType,
            @Schema(description = "Event state") String status,
            @Schema(description = "Processing attempts consumed") int attempts,
            @Schema(description = "Original publication time", format = "date-time")
                    Instant createdAt,
            @Schema(description = "Time the event entered the archive", format = "date-time")
                    Instant archivedAt,
            @Schema(description = "Identifier of the worker that archived the event")
                    String archivedBy,
            @Schema(description = "Identifier of the serialization format") String payloadFormat,
            @Schema(description = "Fully qualified name of the published DTO class")
                    String payloadClass,
            @Schema(description = "Text payload when stored in a text format")
                    @Nullable String payload,
            @Schema(description = "Base64 payload when stored in a binary format")
                    @Nullable String payloadBase64,
            @Schema(description = "Deduplication key when coalescing applies")
                    @Nullable String dedupKey,
            @Schema(description = "Configured processing priority") short priority,
            @Schema(description = "Trace context captured at publication")
                    Map<String, String> traceContext,
            @Schema(description = "Scheduled processing time", format = "date-time")
                    @Nullable String runAt,
            @Schema(description = "Last recorded failure or lifecycle reason")
                    @Nullable String lastFailReason) {

        public ArchivedEventResponse(
                UUID id,
                String eventType,
                String status,
                int attempts,
                Instant createdAt,
                Instant archivedAt,
                String archivedBy,
                String payloadFormat,
                String payloadClass,
                @Nullable String payload,
                @Nullable String payloadBase64,
                @Nullable String dedupKey) {
            this(
                    id,
                    eventType,
                    status,
                    attempts,
                    createdAt,
                    archivedAt,
                    archivedBy,
                    payloadFormat,
                    payloadClass,
                    payload,
                    payloadBase64,
                    dedupKey,
                    (short) 0,
                    Map.of(),
                    null,
                    null);
        }

        static ArchivedEventResponse from(ArchivedEvent e) {
            return new ArchivedEventResponse(
                    e.id(),
                    e.eventType(),
                    "ARCHIVED",
                    e.attempts(),
                    e.createdAt(),
                    e.archivedAt(),
                    e.archivedBy(),
                    e.payloadFormat(),
                    e.payloadClass(),
                    e.payload().text(),
                    base64(e.payload()),
                    e.dedupKey(),
                    e.priority(),
                    e.traceContext(),
                    iso(e.runAt()),
                    e.lastFailReason());
        }
    }

    private static @Nullable String base64(SerializedPayload payload) {
        byte[] bytes = payload.bytes();
        return bytes != null ? Base64.getEncoder().encodeToString(bytes) : null;
    }

    public record EventPageResponse(
            @Schema(description = "Events on this page") List<EventResponse> events,
            @Schema(description = "Opaque cursor for continuing the current query")
                    @Nullable String nextCursor) {

        static EventPageResponse of(List<Event> page, int requestedLimit) {
            List<EventResponse> items = page.stream().map(EventResponse::from).toList();
            String next = page.size() < requestedLimit ? null : encodeCursor(page.getLast());
            return new EventPageResponse(items, next);
        }
    }

    public record ArchivePageResponse(
            @Schema(description = "Events on this page") List<ArchivedEventResponse> events,
            @Schema(description = "Opaque cursor for continuing the current query")
                    @Nullable String nextCursor,
            @Schema(description = "Whether the adapter supplies these data") boolean available) {

        static ArchivePageResponse of(List<ArchivedEvent> page, int requestedLimit) {
            List<ArchivedEventResponse> items =
                    page.stream().map(ArchivedEventResponse::from).toList();
            String next =
                    page.size() < requestedLimit
                            ? null
                            : encodeArchiveCursor(
                                    new ArchiveCursor(
                                            page.getLast().archivedAt(), page.getLast().id()));
            return new ArchivePageResponse(items, next, true);
        }
    }

    public record OverviewResponse(
            @Schema(description = "Number of pending events") long totalPending,
            @Schema(description = "Number of events being processed") long totalProcessing,
            @Schema(description = "Number of disabled events") long totalDisabled,
            @Schema(
                            description = "Earliest scheduled time among pending events",
                            format = "date-time")
                    @Nullable String oldestPendingRunAt,
            @Schema(
                            description = "Earliest claim time among processing events",
                            format = "date-time")
                    @Nullable String oldestClaimedAt,
            @Schema(description = "Time the metrics snapshot was taken", format = "date-time")
                    String takenAt,
            @Schema(description = "Stream relay administration is available") boolean relayEnabled,
            @Schema(description = "Bulk relay administration is available")
                    boolean relayBulkEnabled,
            @Schema(description = "Default bulk relay messages per second when available")
                    @Nullable Integer relayDefaultRate,
            @Schema(description = "Maximum bulk relay messages per second when available")
                    @Nullable Integer relayMaxRate) {

        public OverviewResponse(
                long totalPending,
                long totalProcessing,
                long totalDisabled,
                @Nullable String oldestPendingRunAt,
                @Nullable String oldestClaimedAt,
                String takenAt) {
            this(
                    totalPending,
                    totalProcessing,
                    totalDisabled,
                    oldestPendingRunAt,
                    oldestClaimedAt,
                    takenAt,
                    false);
        }

        public OverviewResponse(
                long totalPending,
                long totalProcessing,
                long totalDisabled,
                @Nullable String oldestPendingRunAt,
                @Nullable String oldestClaimedAt,
                String takenAt,
                boolean relayEnabled) {
            this(
                    totalPending,
                    totalProcessing,
                    totalDisabled,
                    oldestPendingRunAt,
                    oldestClaimedAt,
                    takenAt,
                    relayEnabled,
                    false,
                    null,
                    null);
        }

        static OverviewResponse from(
                OutboxMetricsSnapshot snapshot, boolean relayEnabled, @Nullable RelayJobs jobs) {
            return new OverviewResponse(
                    snapshot.totalPending(),
                    snapshot.totalProcessing(),
                    snapshot.totalDisabled(),
                    iso(snapshot.oldestPendingRunAt()),
                    iso(snapshot.oldestClaimedAt()),
                    snapshot.takenAt().toString(),
                    relayEnabled,
                    jobs != null,
                    jobs == null ? null : jobs.defaultRate(),
                    jobs == null ? null : jobs.maxRate());
        }
    }

    public record WorkersResponse(
            @Schema(description = "Workers registered in the current store")
                    List<WorkerResponse> workers,
            @Schema(description = "Whether the adapter supplies these data") boolean available) {}

    public record WorkerResponse(
            @Schema(description = "Unique identifier") String id,
            @Schema(description = "Worker host name") String host,
            @Schema(description = "Operating system process ID") @Nullable Integer pid,
            @Schema(description = "Time the worker started", format = "date-time")
                    @Nullable String startedAt,
            @Schema(description = "Most recent recorded worker heartbeat", format = "date-time")
                    @Nullable String lastHeartbeat,
            @Schema(description = "Whether the worker has requested graceful shutdown")
                    @Nullable Boolean gracefulStop) {

        static WorkerResponse from(WorkerStatus status) {
            var info = status.info();
            return new WorkerResponse(
                    info.id().value(),
                    info.host(),
                    info.pid(),
                    iso(info.startedAt()),
                    iso(status.lastHeartbeat()),
                    status.gracefulStop());
        }
    }

    private static @Nullable String iso(@Nullable Instant instant) {
        return instant == null ? null : instant.toString();
    }

    public record ReenableAllRequest(
            @Schema(description = "Persisted event type") @Nullable String eventType,
            @Schema(
                            description = "Exclusive upper bound for the event creation time",
                            format = "date-time")
                    @Nullable Instant createdBefore,
            @Schema(description = "Maximum number of rows to affect") @Nullable Integer limit) {

        int limitOrDefault() {
            return limit == null ? 100 : limit;
        }
    }

    public record PurgeDisabledRequest(
            @Schema(
                            description =
                                    "Exclusive upper bound for the disabled event creation time",
                            format = "date-time")
                    @Nullable Instant olderThan,
            @Schema(description = "Persisted event type") @Nullable String eventType,
            @Schema(description = "Maximum number of rows to affect") @Nullable Integer limit) {

        int limitOrDefault() {
            return limit == null ? 1000 : limit;
        }
    }

    public record PurgeArchiveRequest(
            @Schema(
                            description = "Exclusive upper bound for the archive timestamp",
                            format = "date-time")
                    @Nullable Instant archivedBefore,
            @Schema(description = "Maximum number of rows to affect") @Nullable Integer limit) {

        int limitOrDefault() {
            return limit == null ? 1000 : limit;
        }
    }

    public record ReplayAllRequest(
            @Schema(description = "Persisted event type") @Nullable String eventType,
            @Schema(
                            description = "Exclusive lower bound for the archive timestamp",
                            format = "date-time")
                    @Nullable Instant archivedAfter,
            @Schema(
                            description = "Exclusive upper bound for the archive timestamp",
                            format = "date-time")
                    @Nullable Instant archivedBefore,
            @Schema(description = "Maximum number of rows to affect") @Nullable Integer limit,
            @Schema(description = "Opaque cursor returned by the previous replay batch")
                    @Nullable String cursor) {

        int limitOrDefault() {
            return limit == null ? 100 : limit;
        }
    }

    public record ReplayResponse(
            @Schema(description = "Result of the replay operation") String outcome) {}

    public record ReplayAllResponse(
            @Schema(description = "Number of rows moved out of the archive") int replayed,
            @Schema(description = "Number of archive rows retained because the ID is active")
                    int idInUse,
            @Schema(description = "Opaque cursor for continuing the current query")
                    @Nullable String nextCursor) {}

    public record CountResponse(@Schema(description = "Number of affected rows") int count) {}

    public record ErrorResponse(
            @Schema(description = "Reason the request could not be completed") String error) {}

    /**
     * Opaque page cursor: {@code <iso-instant>_<uuid>} of the last row of the previous page. Full
     * ISO precision — millisecond truncation would make the strict keyset comparison skip rows.
     */
    static @Nullable AdminCursor decodeCursor(@Nullable String cursor) {
        return decodeCursor(cursor, AdminCursor::new);
    }

    static String encodeCursor(Event last) {
        return last.createdAt() + "_" + last.id();
    }

    /**
     * Decode the compound sorting key used by the archive.
     */
    static @Nullable ArchiveCursor decodeArchiveCursor(@Nullable String cursor) {
        return decodeCursor(cursor, ArchiveCursor::new);
    }

    static <T> @Nullable T decodeCursor(
            @Nullable String cursor, BiFunction<Instant, UUID, T> constructor) {
        if (cursor == null || cursor.isBlank()) {
            return null;
        }
        int sep = cursor.indexOf('_');
        if (sep <= 0) {
            throw new IllegalArgumentException("malformed cursor");
        }
        try {
            return constructor.apply(
                    Instant.parse(cursor.substring(0, sep)),
                    UUID.fromString(cursor.substring(sep + 1)));
        } catch (DateTimeParseException | IllegalArgumentException ex) {
            throw new IllegalArgumentException("malformed cursor", ex);
        }
    }

    static @Nullable String encodeArchiveCursor(@Nullable ArchiveCursor cursor) {
        return cursor == null ? null : cursor.archivedAt() + "_" + cursor.id();
    }
}
