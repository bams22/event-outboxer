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

import io.github.bams22.outboxer.admin.rest.AdminDtos.ArchivePageResponse;
import io.github.bams22.outboxer.admin.rest.AdminDtos.ArchivedEventResponse;
import io.github.bams22.outboxer.admin.rest.AdminDtos.CountResponse;
import io.github.bams22.outboxer.admin.rest.AdminDtos.EventPageResponse;
import io.github.bams22.outboxer.admin.rest.AdminDtos.EventResponse;
import io.github.bams22.outboxer.admin.rest.AdminDtos.OverviewResponse;
import io.github.bams22.outboxer.admin.rest.AdminDtos.PurgeArchiveRequest;
import io.github.bams22.outboxer.admin.rest.AdminDtos.PurgeDisabledRequest;
import io.github.bams22.outboxer.admin.rest.AdminDtos.ReenableAllRequest;
import io.github.bams22.outboxer.admin.rest.AdminDtos.ReplayAllRequest;
import io.github.bams22.outboxer.admin.rest.AdminDtos.ReplayAllResponse;
import io.github.bams22.outboxer.admin.rest.AdminDtos.ReplayResponse;
import io.github.bams22.outboxer.admin.rest.AdminDtos.WorkerResponse;
import io.github.bams22.outboxer.admin.rest.AdminDtos.WorkersResponse;
import io.github.bams22.outboxer.domain.ArchivedEvent;
import io.github.bams22.outboxer.domain.Event;
import io.github.bams22.outboxer.domain.EventStatus;
import io.github.bams22.outboxer.spi.EventStore;
import io.github.bams22.outboxer.spi.OutboxAdmin;
import io.github.bams22.outboxer.spi.OutboxAdmin.ReplayAllResult;
import io.github.bams22.outboxer.spi.OutboxAdmin.ReplayOutcome;
import io.github.bams22.outboxer.spi.OutboxDiagnostics;
import io.github.bams22.outboxer.spi.RelayAdmin;
import io.github.bams22.outboxer.spi.RelayJobs;
import io.github.bams22.outboxer.spi.WorkerRegistry;
import java.time.Instant;
import java.util.Comparator;
import java.util.List;
import java.util.Map;
import java.util.NoSuchElementException;
import java.util.Objects;
import java.util.Optional;
import java.util.UUID;
import java.util.function.Function;
import org.jspecify.annotations.Nullable;
import org.springframework.http.HttpStatus;
import org.springframework.http.ResponseEntity;

/**
 * Shared operations for the admin HTTP surfaces. Each caller is responsible for authenticating
 * and authorizing its requests before invoking these methods.
 */
public final class AdminOperations {

    private final OutboxAdmin admin;
    private final EventStore store;
    private final OutboxDiagnostics diagnostics;
    private final @Nullable WorkerRegistry workers;
    private final @Nullable RelayAdmin relay;
    private final @Nullable RelayJobs relayJobs;

    public AdminOperations(
            OutboxAdmin admin,
            EventStore store,
            @Nullable OutboxDiagnostics diagnostics,
            @Nullable WorkerRegistry workers) {
        this(admin, store, diagnostics, workers, null);
    }

    public AdminOperations(
            OutboxAdmin admin,
            EventStore store,
            @Nullable OutboxDiagnostics diagnostics,
            @Nullable WorkerRegistry workers,
            @Nullable RelayAdmin relay) {
        this(admin, store, diagnostics, workers, relay, null);
    }

    public AdminOperations(
            OutboxAdmin admin,
            EventStore store,
            @Nullable OutboxDiagnostics diagnostics,
            @Nullable WorkerRegistry workers,
            @Nullable RelayAdmin relay,
            @Nullable RelayJobs relayJobs) {
        this.relay = relay;
        this.relayJobs = relayJobs;
        this.admin = Objects.requireNonNull(admin, "admin must not be null");
        this.store = Objects.requireNonNull(store, "store must not be null");
        this.diagnostics =
                diagnostics == null
                        ? () -> OutboxDiagnostics.pendingTypes(store.metricsSnapshot(), null)
                        : diagnostics;
        this.workers = workers;
    }

    AdminOperations withServices(
            @Nullable OutboxDiagnostics diagnostics,
            @Nullable WorkerRegistry workers,
            @Nullable RelayAdmin relay,
            @Nullable RelayJobs relayJobs) {
        return new AdminOperations(admin, store, diagnostics, workers, relay, relayJobs);
    }

    /**
     * Page of active events at the requested status, newest first.
     */
    public EventPageResponse events(
            EventStatus status, @Nullable String type, int limit, @Nullable String cursor) {
        requirePositiveLimit(limit);
        List<Event> page = admin.findByStatus(status, type, limit, AdminDtos.decodeCursor(cursor));
        return EventPageResponse.of(page, limit);
    }

    /**
     * Backlog including types with no local poller.
     */
    public Map<String, List<OutboxDiagnostics.PendingType>> pendingTypes() {
        return Map.of("types", diagnostics.pendingTypes());
    }

    /**
     * Single event from the active table or archive.
     */
    public ResponseEntity<Object> event(UUID id) {
        Optional<Event> active = store.findById(id);
        if (active.isPresent()) {
            return ResponseEntity.ok(EventResponse.from(active.get()));
        }
        return archivedEvent(id);
    }

    /**
     * Read a specific archive record even if the ID is also present in the active table.
     */
    public ResponseEntity<Object> archivedEvent(UUID id) {
        return admin.findInArchive(id)
                .<Object>map(ArchivedEventResponse::from)
                .map(ResponseEntity::ok)
                .orElseGet(() -> ResponseEntity.notFound().build());
    }

    /**
     * Re-enable one DISABLED event. Returns 200 on success, 404 for unknown IDs and 409 when the
     * event has a different status.
     */
    public ResponseEntity<Object> reenable(UUID id) {
        if (admin.reenable(id)) {
            return ResponseEntity.ok(new CountResponse(1));
        }
        return store.findById(id).isPresent()
                ? ResponseEntity.status(409)
                        .body(new AdminDtos.ErrorResponse("event is not DISABLED"))
                : ResponseEntity.notFound().build();
    }

    /**
     * Bulk re-enable for one event type.
     */
    public CountResponse reenableAll(ReenableAllRequest request) {
        String eventType = requireEventType(request.eventType());
        int limit = requirePositiveLimit(request.limitOrDefault());
        return new CountResponse(admin.reenableAll(eventType, request.createdBefore(), limit));
    }

    /**
     * Replay one archived event (ADR-0033). Returns 200 on replay, 404 for unknown archive IDs and
     * 409 when an active event already uses the same ID.
     */
    public ResponseEntity<Object> replay(UUID id) {
        ReplayOutcome outcome = admin.replayFromArchive(id);
        return switch (outcome) {
            case NOT_FOUND -> ResponseEntity.notFound().build();
            case ID_IN_USE ->
                    ResponseEntity.status(409)
                            .body(
                                    new AdminDtos.ErrorResponse(
                                            "an event with this id is already in the outbox"));
            case REPLAYED -> ResponseEntity.ok(new ReplayResponse(outcome.name()));
        };
    }

    /**
     * Bulk replay of archived events of one type, optionally bounded to an archived_at window.
     * Continue by passing {@code nextCursor} back as {@code cursor} until it comes back null.
     */
    public ReplayAllResponse replayAll(ReplayAllRequest request) {
        String eventType = requireEventType(request.eventType());
        int limit = requirePositiveLimit(request.limitOrDefault());
        validateArchiveWindow(request.archivedAfter(), request.archivedBefore());
        ReplayAllResult result =
                admin.replayAllFromArchive(
                        eventType,
                        request.archivedAfter(),
                        request.archivedBefore(),
                        limit,
                        AdminDtos.decodeArchiveCursor(request.cursor()));
        return new ReplayAllResponse(
                result.replayed(), result.idInUse(), AdminDtos.encodeArchiveCursor(result.next()));
    }

    /**
     * Delete old DISABLED rows.
     */
    public CountResponse purgeDisabled(PurgeDisabledRequest request) {
        Instant olderThan = request.olderThan();
        if (olderThan == null) {
            throw new IllegalArgumentException("olderThan is required");
        }
        return new CountResponse(
                admin.purgeDisabled(
                        request.eventType(),
                        olderThan,
                        requirePositiveLimit(request.limitOrDefault())));
    }

    /**
     * Delete old archive rows.
     */
    public CountResponse purgeArchive(PurgeArchiveRequest request) {
        Instant archivedBefore = request.archivedBefore();
        if (archivedBefore == null) {
            throw new IllegalArgumentException("archivedBefore is required");
        }
        return new CountResponse(
                admin.purgeArchive(archivedBefore, requirePositiveLimit(request.limitOrDefault())));
    }

    /**
     * Read aggregate totals and timestamps from one store snapshot.
     */
    public OverviewResponse overview() {
        return OverviewResponse.from(store.metricsSnapshot(), relay != null, relayJobs);
    }

    /**
     * Preview relay messages using a bounded inspection window.
     */
    public ResponseEntity<RelayDtos.Page> searchRelay(RelayDtos.Search request) {
        if (relay == null) return ResponseEntity.notFound().build();
        int limit = request.limit() == null ? 50 : request.limit();
        if (request.filter() == null || limit < 1 || limit > 100) {
            throw new IllegalArgumentException(
                    "Expected a search filter and a limit between 1 and 100");
        }
        return ResponseEntity.ok(
                RelayDtos.Page.from(
                        relay.search(
                                request.filter().toFilter(),
                                limit,
                                AdminDtos.decodeCursor(request.cursor(), RelayAdmin.Cursor::new))));
    }

    /**
     * Enqueue the exact preview selection, preserving the original archive records.
     */
    public ResponseEntity<RelayDtos.Receipt> republish(RelayDtos.Republish request) {
        if (relay == null) return ResponseEntity.notFound().build();
        if (request.filter() == null)
            throw new IllegalArgumentException("Expected the original filter");
        try {
            return ResponseEntity.ok(
                    RelayDtos.Receipt.from(
                            relay.republish(
                                    request.filter().toFilter(),
                                    request.originals(),
                                    request.requestId())));
        } catch (RelayAdmin.Conflict conflict) {
            return ResponseEntity.status(409).build();
        }
    }

    /**
     * Schedule background preparation and return its job record.
     */
    public ResponseEntity<RelayJobDtos.Job> prepareRelayJob(RelayJobDtos.Prepare request) {
        return jobResponse(
                HttpStatus.ACCEPTED,
                jobs -> {
                    if (request.filter() == null || request.requestId() == null) {
                        throw new IllegalArgumentException(
                                "Expected an archive filter and requestId");
                    }
                    var filter = request.filter().toFilter();
                    if (filter.source() != RelayAdmin.Source.ARCHIVED) {
                        throw new IllegalArgumentException(
                                "Bulk relay jobs require an archive filter");
                    }
                    return RelayJobDtos.Job.from(jobs.prepare(filter, request.requestId()));
                });
    }

    /**
     * Read a bounded page of bulk jobs, including their progress.
     */
    public ResponseEntity<RelayJobDtos.JobsPage> relayJobs(int limit, @Nullable String cursor) {
        return jobResponse(
                HttpStatus.OK,
                jobs ->
                        RelayJobDtos.JobsPage.from(
                                jobs.jobs(
                                        lookAheadLimit(limit),
                                        AdminDtos.decodeCursor(cursor, RelayAdmin.Cursor::new)),
                                limit));
    }

    /**
     * Read one bulk job's latest status.
     */
    public ResponseEntity<RelayJobDtos.Job> relayJob(UUID id) {
        return jobResponse(HttpStatus.OK, jobs -> RelayJobDtos.Job.from(jobs.job(id)));
    }

    /**
     * Read a bounded page of the originals selected for a job.
     */
    public ResponseEntity<RelayJobDtos.ItemsPage> relayJobItems(
            UUID id, int limit, @Nullable String cursor, @Nullable String status) {
        return jobResponse(
                HttpStatus.OK,
                jobs ->
                        RelayJobDtos.ItemsPage.from(
                                jobs.items(
                                        id,
                                        lookAheadLimit(limit),
                                        AdminDtos.decodeCursor(cursor, RelayAdmin.Cursor::new),
                                        status == null
                                                ? null
                                                : RelayJobs.ItemStatus.valueOf(status)),
                                limit));
    }

    /**
     * Apply a bulk job command at the client's observed version.
     */
    public ResponseEntity<RelayJobDtos.Job> commandRelayJob(
            UUID id, RelayJobs.Action action, RelayJobDtos.Command request) {
        return jobResponse(
                HttpStatus.OK,
                jobs -> {
                    long version = request.requiredVersion();
                    Integer rate = request.integerRate();
                    RelayJobs.validateCommand(version, action, rate, jobs.maxRate());
                    return RelayJobDtos.Job.from(jobs.command(id, version, action, rate));
                });
    }

    private static int lookAheadLimit(int limit) {
        if (limit < 1 || limit > 100) {
            throw new IllegalArgumentException("limit must be between 1 and 100");
        }
        return limit + 1;
    }

    private <T> ResponseEntity<T> jobResponse(
            HttpStatus success, Function<RelayJobs, T> operation) {
        if (relayJobs == null) return ResponseEntity.notFound().build();
        try {
            return ResponseEntity.status(success).body(operation.apply(relayJobs));
        } catch (NoSuchElementException missing) {
            return ResponseEntity.notFound().build();
        } catch (RelayAdmin.Conflict conflict) {
            return ResponseEntity.status(HttpStatus.CONFLICT).build();
        }
    }

    /**
     * Return registered workers and any heartbeat information supplied by their registry.
     */
    public WorkersResponse workers() {
        if (workers == null) {
            return new WorkersResponse(List.of(), false);
        }
        List<WorkerResponse> result =
                workers.findAllStatus().stream()
                        .map(WorkerResponse::from)
                        .sorted(Comparator.comparing(WorkerResponse::id))
                        .toList();
        return new WorkersResponse(result, true);
    }

    /**
     * Page through the archive newest first. The cursor is scoped to this query and order.
     */
    public ArchivePageResponse archive(
            @Nullable String type,
            @Nullable Instant archivedAfter,
            @Nullable Instant archivedBefore,
            int limit,
            @Nullable String cursor) {
        requirePositiveLimit(limit);
        validateArchiveWindow(archivedAfter, archivedBefore);
        var after = AdminDtos.decodeArchiveCursor(cursor);
        if (!admin.supportsArchiveListing()) {
            return new ArchivePageResponse(List.of(), null, false);
        }
        List<ArchivedEvent> page =
                admin.findArchived(type, archivedAfter, archivedBefore, limit, after);
        return ArchivePageResponse.of(page, limit);
    }

    private static int requirePositiveLimit(int limit) {
        if (limit <= 0) {
            throw new IllegalArgumentException("limit must be positive");
        }
        return limit;
    }

    private static String requireEventType(@Nullable String eventType) {
        if (eventType == null || eventType.isBlank()) {
            throw new IllegalArgumentException("eventType is required");
        }
        return eventType;
    }

    private static void validateArchiveWindow(
            @Nullable Instant archivedAfter, @Nullable Instant archivedBefore) {
        if (archivedAfter != null
                && archivedBefore != null
                && !archivedAfter.isBefore(archivedBefore)) {
            throw new IllegalArgumentException(
                    "archivedAfter must be strictly before archivedBefore");
        }
    }
}
