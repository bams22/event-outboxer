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

import io.github.bams22.outboxer.domain.SerializedPayload;
import java.time.Instant;
import java.util.List;
import java.util.UUID;
import java.util.function.Supplier;
import org.jspecify.annotations.Nullable;

/**
 * Optional adapter for a relay administration service. The relay owns envelope decoding and
 * business-field matching. The store narrows the candidate window and protects the originals.
 */
public interface RelayStore {
    /**
     * Whether the adapter currently archives newly processed events.
     */
    boolean archiveEnabled();

    /**
     * Return at most limit candidates ordered by descending time and UUID in [from, until).
     * Include rows with an unknown binding representation for relay-side validation.
     */
    List<Candidate> candidates(
            String binding,
            RelayAdmin.Source source,
            Instant from,
            Instant until,
            RelayAdmin.@Nullable Cursor after,
            int limit);

    /**
     * Lock existing relay originals in deterministic order inside the enqueue transaction.
     */
    List<Candidate> lock(List<UUID> ids);

    /**
     * Run the action at most once per retained request ID in the caller's transaction.
     * An identical retry receives the stored receipt. Reuse with a different SHA-256 fingerprint
     * raises {@link RelayAdmin.Conflict}.
     */
    List<RelayAdmin.Copy> once(
            UUID requestId, String fingerprint, Supplier<List<RelayAdmin.Copy>> action);

    /**
     * Stored message envelope with the metadata required for selection and copying.
     * @param id outbox identifier
     * @param createdAt creation time
     * @param archivedAt archival time, absent for live events
     * @param priority original priority
     * @param coalesced true when the event was swept before dispatch
     * @param payloadFormat serializer format for the envelope
     * @param payload serialized envelope
     */
    record Candidate(
            UUID id,
            Instant createdAt,
            @Nullable Instant archivedAt,
            short priority,
            boolean coalesced,
            String payloadFormat,
            SerializedPayload payload) {
        /**
         * Position of this candidate in its source's search order.
         */
        public RelayAdmin.Cursor cursor() {
            return new RelayAdmin.Cursor(archivedAt == null ? createdAt : archivedAt, id);
        }
    }
}
