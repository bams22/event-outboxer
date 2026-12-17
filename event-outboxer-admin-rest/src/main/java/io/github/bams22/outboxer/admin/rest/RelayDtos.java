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
import io.swagger.v3.oas.annotations.media.Schema;
import java.time.Instant;
import java.time.format.DateTimeParseException;
import java.util.List;
import java.util.UUID;
import org.jspecify.annotations.Nullable;

/**
 * HTTP representation of the relay preview and the confirmed selection.
 */
public final class RelayDtos {
    private RelayDtos() {}

    @Schema(description = "Exact binding and time range, optionally narrowed by a business field")
    public record Filter(
            @Schema(description = "State or archive to search") RelayAdmin.Source source,
            @Schema(description = "Exact saved output name") String binding,
            @Schema(
                            description = "Inclusive start, using archive or creation time",
                            format = "date-time")
                    String from,
            @Schema(description = "Exclusive end", format = "date-time") String until,
            @Schema(description = "Dotted path, indexed path or JSON Pointer")
                    @Nullable String path,
            @Schema(description = "Exact text or encoded scalar literal") @Nullable String value,
            @Schema(description = "Parse the supplied value as a typed JSON scalar")
                    boolean jsonValue) {
        RelayAdmin.Filter toFilter() {
            return new RelayAdmin.Filter(
                    source, binding, instant(from), instant(until), path, value, jsonValue);
        }
    }

    @Schema(description = "Inspect one page of relay candidates")
    public record Search(
            @Schema(description = "Selection criteria") Filter filter,
            @Schema(description = "Maximum matches, default 50", minimum = "1", maximum = "100")
                    @Nullable Integer limit,
            @Schema(description = "Continuation from the same search") @Nullable String cursor) {}

    @Schema(description = "A relay envelope summary without the wire body")
    public record Message(
            @Schema(description = "Outbox ID") UUID id,
            @Schema(description = "Time queued", format = "date-time") String createdAt,
            @Schema(description = "Time archived, when applicable", format = "date-time")
                    @Nullable String archivedAt,
            @Schema(description = "Message key") @Nullable String key,
            @Schema(description = "Wire content type") String contentType,
            @Schema(description = "Reported origin, if present") @Nullable UUID originalEventId,
            @Schema(description = "Swept before dispatch and ineligible for republishing")
                    boolean coalesced) {
        private static Message from(RelayAdmin.Row row) {
            return new Message(
                    row.id(),
                    row.createdAt().toString(),
                    row.archivedAt() == null ? null : row.archivedAt().toString(),
                    row.key(),
                    row.contentType(),
                    row.originalEventId(),
                    row.coalesced());
        }
    }

    @Schema(description = "Bounded search result. An empty page may have a continuation")
    public record Page(
            @Schema(description = "Matching relay messages") List<Message> messages,
            @Schema(description = "Resume after the last inspected row")
                    @Nullable String nextCursor,
            @Schema(description = "Number of candidates examined") int inspected,
            @Schema(description = "Number of unreadable candidates") int skipped,
            @Schema(description = "Whether the current sender accepts this binding")
                    RelayAdmin.Route route,
            @Schema(description = "New deliveries are currently archived") boolean archiveEnabled) {
        static Page from(RelayAdmin.Page page) {
            var next = page.nextCursor();
            return new Page(
                    page.messages().stream().map(Message::from).toList(),
                    next == null ? null : next.time() + "_" + next.id(),
                    page.inspected(),
                    page.skipped(),
                    page.route(),
                    page.archiveEnabled());
        }
    }

    @Schema(description = "One original in the operator's preview")
    public record Selection(
            @Schema(description = "Archived event ID") UUID id,
            @Schema(description = "Exact timestamp as returned by the search", format = "date-time")
                    String archivedAt) {
        private RelayAdmin.Selection toSelection() {
            return new RelayAdmin.Selection(id, instant(archivedAt));
        }
    }

    @Schema(description = "Confirmed batch sent back to the original output")
    public record Republish(
            @Schema(description = "Original preview criteria") Filter filter,
            @Schema(description = "Up to 100 selected archive rows") List<Selection> selection,
            @Schema(description = "Idempotency key for this confirmation, retained for seven days")
                    UUID requestId) {
        List<RelayAdmin.Selection> originals() {
            if (requestId == null
                    || selection == null
                    || selection.isEmpty()
                    || selection.size() > 100
                    || selection.stream().anyMatch(java.util.Objects::isNull)) {
                throw new IllegalArgumentException(
                        "Expected a request ID and 1 to 100 selected archive rows");
            }
            return selection.stream().map(Selection::toSelection).toList();
        }
    }

    @Schema(description = "One newly queued message")
    public record Copy(
            @Schema(description = "Source retained in the archive") UUID sourceId,
            @Schema(description = "Newly allocated outbox ID") UUID eventId) {}

    @Schema(description = "The outbox has accepted the batch. Delivery is asynchronous")
    public record Receipt(@Schema(description = "Source and copy IDs") List<Copy> copies) {
        static Receipt from(List<RelayAdmin.Copy> copies) {
            return new Receipt(
                    copies.stream().map(c -> new Copy(c.sourceId(), c.eventId())).toList());
        }
    }

    private static Instant instant(String value) {
        if (value != null) {
            try {
                return Instant.parse(value);
            } catch (DateTimeParseException ignored) {
                // Do not echo request data in the validation error.
            }
        }
        throw new IllegalArgumentException("Expected an ISO-8601 timestamp with an offset");
    }
}
