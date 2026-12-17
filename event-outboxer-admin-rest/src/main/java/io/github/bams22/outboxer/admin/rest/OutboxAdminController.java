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
import io.github.bams22.outboxer.admin.rest.AdminDtos.CountResponse;
import io.github.bams22.outboxer.admin.rest.AdminDtos.ErrorResponse;
import io.github.bams22.outboxer.admin.rest.AdminDtos.EventPageResponse;
import io.github.bams22.outboxer.admin.rest.AdminDtos.OverviewResponse;
import io.github.bams22.outboxer.admin.rest.AdminDtos.PurgeArchiveRequest;
import io.github.bams22.outboxer.admin.rest.AdminDtos.PurgeDisabledRequest;
import io.github.bams22.outboxer.admin.rest.AdminDtos.ReenableAllRequest;
import io.github.bams22.outboxer.admin.rest.AdminDtos.ReplayAllRequest;
import io.github.bams22.outboxer.admin.rest.AdminDtos.ReplayAllResponse;
import io.github.bams22.outboxer.admin.rest.AdminDtos.WorkersResponse;
import io.github.bams22.outboxer.domain.EventStatus;
import io.github.bams22.outboxer.spi.EventStore;
import io.github.bams22.outboxer.spi.OutboxAdmin;
import io.github.bams22.outboxer.spi.OutboxDiagnostics;
import io.github.bams22.outboxer.spi.RelayAdmin;
import io.github.bams22.outboxer.spi.RelayJobs;
import io.github.bams22.outboxer.spi.WorkerRegistry;
import io.swagger.v3.oas.annotations.Operation;
import io.swagger.v3.oas.annotations.tags.Tag;
import jakarta.servlet.http.HttpServletResponse;
import java.time.Instant;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.UUID;
import org.jspecify.annotations.Nullable;
import org.springframework.beans.factory.ObjectProvider;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.format.annotation.DateTimeFormat;
import org.springframework.http.HttpStatus;
import org.springframework.http.ResponseEntity;
import org.springframework.security.access.prepost.PreAuthorize;
import org.springframework.web.bind.annotation.ExceptionHandler;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.ModelAttribute;
import org.springframework.web.bind.annotation.PathVariable;
import org.springframework.web.bind.annotation.PostMapping;
import org.springframework.web.bind.annotation.RequestBody;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RequestParam;
import org.springframework.web.bind.annotation.ResponseStatus;
import org.springframework.web.bind.annotation.RestController;

@Tag(name = "Outbox administration")
@RestController
@RequestMapping("${event-outboxer.admin.rest.base-path:/outbox-admin}")
@PreAuthorize("hasAuthority(@outboxAdminRestProperties.getRequiredAuthority())")
public class OutboxAdminController {

    private AdminOperations operations;

    public OutboxAdminController(OutboxAdmin admin, EventStore store) {
        this.operations = new AdminOperations(admin, store, null, null);
    }

    /**
     * Protect payloads and trace data when the host uses a custom authentication header
     * and has no cache-control writer of its own.
     */
    @ModelAttribute
    void preventCaching(HttpServletResponse response) {
        response.setHeader("Cache-Control", "no-store");
    }

    @Autowired
    void configureDiagnostics(
            ObjectProvider<OutboxDiagnostics> diagnostics,
            ObjectProvider<WorkerRegistry> workers,
            ObjectProvider<RelayAdmin> relay,
            ObjectProvider<RelayJobs> relayJobs) {
        operations =
                operations.withServices(
                        diagnostics.getIfUnique(),
                        workers.getIfUnique(),
                        relay.getIfAvailable(),
                        relayJobs.getIfAvailable());
    }

    @Operation(summary = "Search messages on one Stream relay binding")
    @PostMapping("/relay/search")
    public ResponseEntity<RelayDtos.Page> searchRelay(@RequestBody RelayDtos.Search request) {
        return operations.searchRelay(request);
    }

    @Operation(summary = "Queue new relay copies of selected archived messages")
    @PostMapping("/relay/republish")
    public ResponseEntity<RelayDtos.Receipt> republish(@RequestBody RelayDtos.Republish request) {
        return operations.republish(request);
    }

    @Operation(summary = "Prepare a bulk relay operation from an archive filter")
    @PostMapping("/relay/jobs")
    public ResponseEntity<RelayJobDtos.Job> prepareRelayJob(
            @RequestBody RelayJobDtos.Prepare request) {
        return operations.prepareRelayJob(request);
    }

    @Operation(summary = "List bulk relay jobs, newest first")
    @GetMapping("/relay/jobs")
    public ResponseEntity<RelayJobDtos.JobsPage> relayJobs(
            @RequestParam(defaultValue = "20") int limit,
            @RequestParam(required = false) @Nullable String cursor) {
        return operations.relayJobs(limit, cursor);
    }

    @Operation(summary = "Read the status and progress of a bulk relay job")
    @GetMapping("/relay/jobs/{id}")
    public ResponseEntity<RelayJobDtos.Job> relayJob(@PathVariable UUID id) {
        return operations.relayJob(id);
    }

    @Operation(summary = "List selected originals and their copy status for one bulk relay job")
    @GetMapping("/relay/jobs/{id}/items")
    public ResponseEntity<RelayJobDtos.ItemsPage> relayJobItems(
            @PathVariable UUID id,
            @RequestParam(defaultValue = "50") int limit,
            @RequestParam(required = false) @Nullable String cursor,
            @RequestParam(required = false) @Nullable String status) {
        return operations.relayJobItems(id, limit, cursor, status);
    }

    @Operation(summary = "Start, pause, resume, change the rate of, or cancel a bulk relay job")
    @PostMapping("/relay/jobs/{id}/{action:start|pause|resume|rate|cancel}")
    public ResponseEntity<RelayJobDtos.Job> commandRelayJob(
            @PathVariable UUID id,
            @PathVariable String action,
            @RequestBody RelayJobDtos.Command request) {
        return operations.commandRelayJob(
                id, RelayJobs.Action.valueOf(action.toUpperCase(Locale.ROOT)), request);
    }

    @Operation(summary = "List active outbox events")
    @GetMapping("/events")
    public EventPageResponse events(
            @RequestParam(defaultValue = "DISABLED") EventStatus status,
            @RequestParam(required = false) @Nullable String type,
            @RequestParam(defaultValue = "50") int limit,
            @RequestParam(required = false) @Nullable String cursor) {
        return operations.events(status, type, limit, cursor);
    }

    @Operation(summary = "Inspect pending event types")
    @GetMapping("/pending-types")
    public Map<String, List<OutboxDiagnostics.PendingType>> pendingTypes() {
        return operations.pendingTypes();
    }

    @Operation(summary = "Find an active or archived event by ID")
    @GetMapping("/events/{id}")
    public ResponseEntity<Object> event(@PathVariable UUID id) {
        return operations.event(id);
    }

    @Operation(summary = "Re-enable a disabled event")
    @PostMapping("/events/{id}/reenable")
    public ResponseEntity<Object> reenable(@PathVariable UUID id) {
        return operations.reenable(id);
    }

    @Operation(summary = "Re-enable disabled events of one type")
    @PostMapping("/events/reenable-all")
    public CountResponse reenableAll(@RequestBody ReenableAllRequest request) {
        return operations.reenableAll(request);
    }

    @Operation(summary = "Replay one archived event")
    @PostMapping("/events/{id}/replay")
    public ResponseEntity<Object> replay(@PathVariable UUID id) {
        return operations.replay(id);
    }

    @Operation(summary = "Replay a page of archived events")
    @PostMapping("/events/replay-all")
    public ReplayAllResponse replayAll(@RequestBody ReplayAllRequest request) {
        return operations.replayAll(request);
    }

    @Operation(summary = "Purge disabled events before a cutoff")
    @PostMapping("/purge/disabled")
    public CountResponse purgeDisabled(@RequestBody PurgeDisabledRequest request) {
        return operations.purgeDisabled(request);
    }

    @Operation(summary = "Purge archived events before a cutoff")
    @PostMapping("/purge/archive")
    public CountResponse purgeArchive(@RequestBody PurgeArchiveRequest request) {
        return operations.purgeArchive(request);
    }

    @Operation(summary = "Read the queue totals and snapshot timestamp")
    @GetMapping("/overview")
    public OverviewResponse overview() {
        return operations.overview();
    }

    @Operation(summary = "List registered workers and their heartbeat status")
    @GetMapping("/workers")
    public WorkersResponse workers() {
        return operations.workers();
    }

    @Operation(summary = "List archived events, newest first")
    @GetMapping("/archive")
    public ArchivePageResponse archive(
            @RequestParam(required = false) @Nullable String type,
            @RequestParam(required = false) @DateTimeFormat(iso = DateTimeFormat.ISO.DATE_TIME)
                    @Nullable Instant archivedAfter,
            @RequestParam(required = false) @DateTimeFormat(iso = DateTimeFormat.ISO.DATE_TIME)
                    @Nullable Instant archivedBefore,
            @RequestParam(defaultValue = "50") int limit,
            @RequestParam(required = false) @Nullable String cursor) {
        return operations.archive(type, archivedAfter, archivedBefore, limit, cursor);
    }

    @Operation(summary = "Read an archive record by ID")
    @GetMapping("/archive/{id}")
    public ResponseEntity<Object> archivedEvent(@PathVariable UUID id) {
        return operations.archivedEvent(id);
    }

    /**
     * A rejected argument is the caller's mistake, not a server fault: a malformed cursor, a
     * non-positive limit, a replay window whose bounds cannot enclose anything. The {@link
     * OutboxAdmin} port signals all of these with {@link IllegalArgumentException}, and without
     * this handler each would surface as a 500 with a stack trace — indistinguishable from the
     * store actually being broken, and unactionable for whoever wrote the request.
     *
     * <p>Scoped to this controller rather than a {@code @ControllerAdvice}: the admin surface is
     * opt-in and must not change how the host application renders its own exceptions.
     *
     * <p>The message is the port's own wording (it never contains request data beyond the values
     * the caller just sent), so echoing it is what makes the 400 useful.
     */
    @ExceptionHandler(IllegalArgumentException.class)
    @ResponseStatus(HttpStatus.BAD_REQUEST)
    public ErrorResponse badRequest(IllegalArgumentException ex) {
        return new ErrorResponse(ex.getMessage() == null ? "invalid request" : ex.getMessage());
    }
}
