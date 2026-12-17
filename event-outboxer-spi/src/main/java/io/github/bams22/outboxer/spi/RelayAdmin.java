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
 * Optional administration of one service's Stream relay. All operations require administrator
 * access at the HTTP boundary. Readers use stored output names and never resolve broker addresses.
 */
public interface RelayAdmin {
    /**
     * Search newest first, resuming after the last inspected candidate even on an empty page.
     */
    Page search(Filter filter, int limit, @Nullable Cursor after);

    /**
     * Enqueue a confirmed batch. Reuse the same request ID only for retries of that exact batch.
     *
     * @throws Conflict if an original changed or the request ID already identifies another batch
     */
    List<Copy> republish(Filter filter, List<Selection> selection, UUID requestId);

    /**
     * Live event state, or the archive of finalized events.
     */
    enum Source {
        ARCHIVED,
        PENDING,
        PROCESSING,
        DISABLED
    }

    /**
     * Whether the current sender explicitly permits the saved output or owns a custom policy.
     */
    enum Route {
        ALLOWED,
        UNVERIFIED,
        DISALLOWED
    }

    /**
     * Search over a single output.
     * @param source state or archive to search
     * @param binding exact stored output binding
     * @param from inclusive creation time for live events, archive time for archived ones
     * @param until exclusive end of the same interval
     * @param path optional path inside the wire JSON
     * @param value exact text or JSON scalar, required with a path
     * @param jsonValue true for a typed JSON scalar instead of plain text
     */
    record Filter(
            Source source,
            String binding,
            Instant from,
            Instant until,
            @Nullable String path,
            @Nullable String value,
            boolean jsonValue) {
        public Filter {
            if (source == null || binding == null || binding.isBlank()) {
                throw new IllegalArgumentException("Source and binding are required");
            }
            if (from == null || until == null || !from.isBefore(until)) {
                throw new IllegalArgumentException("A valid time interval is required");
            }
            if (path == null ? value != null || jsonValue : path.isBlank() || value == null) {
                throw new IllegalArgumentException("A field filter requires both path and value");
            }
        }
    }

    /**
     * Position in a descending search, scoped to the same filter.
     * @param time last inspected creation or archive instant
     * @param id unique tie-breaker at that instant
     */
    record Cursor(Instant time, UUID id) {
        public Cursor {
            if (time == null || id == null)
                throw new IllegalArgumentException("Incomplete relay cursor");
        }
    }

    /**
     * Compact summary without the wire body or application headers.
     * @param id outbox identifier
     * @param createdAt event creation instant
     * @param archivedAt archival instant for completed rows
     * @param key message key, if set
     * @param contentType stored wire type
     * @param originalEventId source ID reported by the origin header, purely informational
     * @param coalesced true for rows swept before dispatch
     */
    record Row(
            UUID id,
            Instant createdAt,
            @Nullable Instant archivedAt,
            @Nullable String key,
            String contentType,
            @Nullable UUID originalEventId,
            boolean coalesced) {}

    /**
     * Search result. A selective filter can produce an empty page with a continuation.
     * @param messages matches in descending time and identifier order
     * @param nextCursor position from which to continue, or null at the end
     * @param inspected number of inspected candidates
     * @param skipped number of candidates that could not be decoded or inspected
     * @param route sender's assessment of the binding
     * @param archiveEnabled whether the store is currently archiving new deliveries
     */
    record Page(
            List<Row> messages,
            @Nullable Cursor nextCursor,
            int inspected,
            int skipped,
            Route route,
            boolean archiveEnabled) {
        public Page {
            messages = List.copyOf(messages);
        }
    }

    /**
     * One original in the operator's confirmed preview.
     * @param id source event identifier
     * @param archivedAt exact archival instant observed in the preview
     */
    record Selection(UUID id, Instant archivedAt) {
        public Selection {
            if (id == null || archivedAt == null)
                throw new IllegalArgumentException("An event ID and archive time are required");
        }
    }

    /**
     * Receipt for a newly queued event. Broker confirmation happens asynchronously.
     * @param sourceId immediate source retained in the archive
     * @param eventId identifier of the queued copy
     */
    record Copy(UUID sourceId, UUID eventId) {}

    /**
     * A stale preview or a request ID already used for a different operation.
     */
    final class Conflict extends IllegalStateException {
        public Conflict(String message) {
            super(message);
        }
    }
}
