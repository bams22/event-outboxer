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

import io.github.bams22.outboxer.spi.EventSerializerRegistry;
import io.github.bams22.outboxer.spi.RelayAdmin;
import io.github.bams22.outboxer.spi.RelayStore;
import io.github.bams22.outboxer.spi.RelayTransaction;
import java.io.DataOutputStream;
import java.io.IOException;
import java.io.OutputStream;
import java.security.DigestOutputStream;
import java.security.MessageDigest;
import java.security.NoSuchAlgorithmException;
import java.util.Comparator;
import java.util.HexFormat;
import java.util.List;
import java.util.UUID;
import java.util.function.Function;
import lombok.Builder;
import org.jspecify.annotations.Nullable;

/**
 * Inspects stored relay envelopes and enqueues operator-confirmed copies in the outbox transaction.
 *
 * <p>Construction requires storage, a transaction boundary, the regular relay publisher, the
 * application's event serializers and the current sender's binding policy.
 */
final class DefaultRelayAdmin implements RelayAdmin {
    private static final int MAX_BATCH = 100;

    private final RelayStore store;
    private final RelayTransaction transaction;
    private final StreamOutboxPublisher publisher;
    private final RelayArchive archive;

    @Builder
    private DefaultRelayAdmin(
            RelayStore store,
            RelayTransaction transaction,
            StreamOutboxPublisher publisher,
            EventSerializerRegistry serializers,
            Function<String, Route> routes) {
        this.store = requireNonNull(store, "store must not be null");
        this.transaction = requireNonNull(transaction, "transaction must not be null");
        this.publisher = requireNonNull(publisher, "publisher must not be null");
        this.archive = new RelayArchive(store, serializers, routes);
    }

    @Override
    public Page search(Filter filter, int limit, @Nullable Cursor after) {
        if (limit < 1 || limit > MAX_BATCH) {
            throw new IllegalArgumentException("Relay page size must be between 1 and 100");
        }
        return archive.search(filter, limit, after);
    }

    @Override
    public List<Copy> republish(Filter filter, List<Selection> selection, UUID requestId) {
        if (requestId == null) {
            throw new IllegalArgumentException("A relay request ID is required");
        }
        if (filter.source() != Source.ARCHIVED) {
            throw new IllegalArgumentException("Only archived relay messages can be republished");
        }
        if (selection.isEmpty() || selection.size() > MAX_BATCH) {
            throw new IllegalArgumentException("Select between 1 and 100 archived relay messages");
        }
        List<Selection> ordered =
                selection.stream().sorted(Comparator.comparing(Selection::id)).toList();
        List<UUID> ids = ordered.stream().map(Selection::id).toList();
        if (ids.stream().distinct().count() != ids.size()) {
            throw new IllegalArgumentException("Select each relay message at most once");
        }
        RelayJsonFilter json = RelayJsonFilter.compile(filter);
        String fingerprint = fingerprint(filter, ordered);
        return transaction.execute(
                () ->
                        store.once(
                                requestId, fingerprint, () -> enqueue(filter, json, ordered, ids)));
    }

    private List<Copy> enqueue(
            Filter filter,
            @Nullable RelayJsonFilter json,
            List<Selection> ordered,
            List<UUID> ids) {
        var messages = archive.eligible(filter, json, ordered, false);
        if (messages.size() != ordered.size()) throw staleSelection();
        return RelayArchive.copies(ids, publisher.publishAll(List.copyOf(messages.values())));
    }

    private static Conflict staleSelection() {
        return new Conflict("One or more archived relay messages no longer match the selection");
    }

    private static String fingerprint(Filter filter, List<Selection> ordered) {
        try {
            MessageDigest digest = MessageDigest.getInstance("SHA-256");
            try (var data =
                    new DataOutputStream(
                            new DigestOutputStream(OutputStream.nullOutputStream(), digest))) {
                field(data, "relay-republish-v1");
                field(data, filter.source().name());
                field(data, filter.binding());
                field(data, filter.from().toString());
                field(data, filter.until().toString());
                field(data, filter.path());
                field(data, filter.value());
                data.writeBoolean(filter.jsonValue());
                data.writeInt(ordered.size());
                for (Selection item : ordered) {
                    field(data, item.id().toString());
                    field(data, item.archivedAt().toString());
                }
            }
            return HexFormat.of().formatHex(digest.digest());
        } catch (IOException | NoSuchAlgorithmException e) {
            throw new IllegalStateException("Cannot create relay request fingerprint", e);
        }
    }

    private static void field(DataOutputStream data, @Nullable String value) throws IOException {
        if (value == null) {
            data.writeInt(-1);
        } else {
            data.writeInt(value.length());
            data.writeChars(value);
        }
    }
}
