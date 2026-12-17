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

import static io.github.bams22.outboxer.relay.stream.StreamRelayEventHandler.ORIGINAL_EVENT_ID_HEADER;
import static java.util.Objects.requireNonNull;

import io.github.bams22.outboxer.api.publish.PublishOptions;
import io.github.bams22.outboxer.spi.EventSerializerRegistry;
import io.github.bams22.outboxer.spi.RelayAdmin.Conflict;
import io.github.bams22.outboxer.spi.RelayAdmin.Copy;
import io.github.bams22.outboxer.spi.RelayAdmin.Cursor;
import io.github.bams22.outboxer.spi.RelayAdmin.Filter;
import io.github.bams22.outboxer.spi.RelayAdmin.Page;
import io.github.bams22.outboxer.spi.RelayAdmin.Route;
import io.github.bams22.outboxer.spi.RelayAdmin.Row;
import io.github.bams22.outboxer.spi.RelayAdmin.Selection;
import io.github.bams22.outboxer.spi.RelayStore;
import io.github.bams22.outboxer.spi.RelayStore.Candidate;
import java.time.Instant;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import java.util.function.Function;
import java.util.stream.Collectors;
import org.jspecify.annotations.Nullable;

/**
 * One set of wire, routing and eligibility rules for preview and both republish operations.
 * @param store archive and live queue
 * @param serializers readers used by the dispatcher
 * @param routes policy of the current sender
 */
record RelayArchive(
        RelayStore store, EventSerializerRegistry serializers, Function<String, Route> routes) {
    static final int MAX_INSPECTED = 500;
    private static final int CHUNK_SIZE = 50;

    RelayArchive {
        requireNonNull(store);
        requireNonNull(serializers);
        requireNonNull(routes);
    }

    Page search(Filter filter, int limit, @Nullable Cursor after) {
        RelayJsonFilter json = RelayJsonFilter.compile(filter);
        List<Row> matches = new ArrayList<>(limit);
        Cursor cursor = after;
        int inspected = 0;
        int skipped = 0;
        boolean mayHaveMore = true;
        while (inspected < MAX_INSPECTED && matches.size() < limit && mayHaveMore) {
            int chunkSize = Math.min(CHUNK_SIZE, MAX_INSPECTED - inspected);
            List<Candidate> candidates =
                    store.candidates(
                            filter.binding(),
                            filter.source(),
                            filter.from(),
                            filter.until(),
                            cursor,
                            chunkSize);
            mayHaveMore = candidates.size() == chunkSize;
            for (var candidatesIterator = candidates.iterator(); candidatesIterator.hasNext(); ) {
                Candidate candidate = candidatesIterator.next();
                inspected++;
                cursor = candidate.cursor();
                StreamEnvelope envelope = decode(candidate);
                if (envelope == null) {
                    skipped++;
                    continue;
                }
                if (!filter.binding().equals(envelope.binding())) {
                    continue;
                }
                switch (match(json, envelope)) {
                    case UNREADABLE -> skipped++;
                    case NO -> {}
                    case YES -> matches.add(row(candidate, envelope));
                }
                if (matches.size() == limit) {
                    mayHaveMore |= candidatesIterator.hasNext();
                    break;
                }
            }
        }
        return new Page(
                matches,
                mayHaveMore ? cursor : null,
                inspected,
                skipped,
                routes.apply(filter.binding()),
                store.archiveEnabled());
    }

    void checkRoute(String binding) {
        if (routes.apply(binding) == Route.DISALLOWED) {
            throw new Conflict("The current relay sender does not allow this binding");
        }
    }

    /**
     * Re-read the selected rows under lock. A manual confirmation rejects any missing entry.
     * A long-running job can skip such entries and continue with the rest of the selection.
     */
    Map<UUID, StreamOutboxMessage> eligible(
            Filter filter,
            @Nullable RelayJsonFilter json,
            List<Selection> ordered,
            boolean originalsOnly) {
        checkRoute(filter.binding());
        List<UUID> ids = ordered.stream().map(Selection::id).toList();
        Map<UUID, Candidate> lockedById =
                store.lock(ids).stream()
                        .collect(Collectors.toMap(Candidate::id, Function.identity()));
        Map<UUID, StreamOutboxMessage> messages = new LinkedHashMap<>();
        for (Selection selected : ordered) {
            Candidate candidate = lockedById.get(selected.id());
            Instant archivedAt = selected.archivedAt();
            if (candidate == null
                    || !archivedAt.equals(candidate.archivedAt())
                    || archivedAt.isBefore(filter.from())
                    || !archivedAt.isBefore(filter.until())
                    || candidate.coalesced()) {
                continue;
            }
            StreamEnvelope envelope = decode(candidate);
            if (envelope == null
                    || (originalsOnly
                            && parseOrigin(envelope.headers().get(ORIGINAL_EVENT_ID_HEADER))
                                    != null)
                    || !filter.binding().equals(envelope.binding())
                    || match(json, envelope) != RelayJsonFilter.Match.YES) {
                continue;
            }
            messages.put(candidate.id(), copy(candidate, envelope));
        }

        return messages;
    }

    static List<Copy> copies(List<UUID> ids, List<UUID> published) {
        if (published.size() != ids.size()) {
            throw new IllegalStateException("Relay publisher returned an incomplete batch");
        }
        List<Copy> copies = new ArrayList<>(ids.size());
        for (int index = 0; index < ids.size(); index++) {
            copies.add(new Copy(ids.get(index), requireNonNull(published.get(index))));
        }
        return List.copyOf(copies);
    }

    private @Nullable StreamEnvelope decode(Candidate candidate) {
        try {
            return serializers
                    .require(candidate.payloadFormat())
                    .deserialize(candidate.payload(), StreamEnvelope.class);
        } catch (RuntimeException e) {
            return null;
        }
    }

    private static RelayJsonFilter.Match match(
            @Nullable RelayJsonFilter json, StreamEnvelope envelope) {
        return json == null ? RelayJsonFilter.Match.YES : json.match(envelope.textPayload());
    }

    private static Row row(Candidate candidate, StreamEnvelope envelope) {
        return new Row(
                candidate.id(),
                candidate.createdAt(),
                candidate.archivedAt(),
                envelope.key(),
                envelope.contentType(),
                parseOrigin(envelope.headers().get(ORIGINAL_EVENT_ID_HEADER)),
                candidate.coalesced());
    }

    private static @Nullable UUID parseOrigin(@Nullable String header) {
        if (header == null || header.length() != 36) {
            return null;
        }
        try {
            UUID id = UUID.fromString(header);
            return id.toString().equalsIgnoreCase(header) ? id : null;
        } catch (IllegalArgumentException e) {
            return null;
        }
    }

    private static StreamOutboxMessage copy(Candidate candidate, StreamEnvelope envelope) {
        Map<String, String> headers = new HashMap<>(envelope.headers());
        headers.put(ORIGINAL_EVENT_ID_HEADER, candidate.id().toString());
        String text = envelope.textPayload();
        return StreamOutboxMessage.builder()
                .binding(envelope.binding())
                .key(envelope.key())
                .headers(headers)
                .payload(text != null ? text : requireNonNull(envelope.binaryPayload()))
                .contentType(envelope.contentType())
                .options(PublishOptions.builder().priority(candidate.priority()).build())
                .build();
    }
}
