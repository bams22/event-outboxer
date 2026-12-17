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

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyInt;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.ArgumentMatchers.nullable;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.PropertyNamingStrategies;
import io.github.bams22.outboxer.domain.SerializedPayload;
import io.github.bams22.outboxer.serializer.jackson.JacksonEventSerializer;
import io.github.bams22.outboxer.spi.EventSerializerRegistry;
import io.github.bams22.outboxer.spi.RelayAdmin;
import io.github.bams22.outboxer.spi.RelayAdmin.Conflict;
import io.github.bams22.outboxer.spi.RelayAdmin.Cursor;
import io.github.bams22.outboxer.spi.RelayAdmin.Filter;
import io.github.bams22.outboxer.spi.RelayAdmin.Route;
import io.github.bams22.outboxer.spi.RelayAdmin.Selection;
import io.github.bams22.outboxer.spi.RelayAdmin.Source;
import io.github.bams22.outboxer.spi.RelayStore;
import io.github.bams22.outboxer.spi.RelayStore.Candidate;
import io.github.bams22.outboxer.spi.RelayTransaction;
import java.time.Instant;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import java.util.function.Supplier;
import java.util.stream.IntStream;
import org.jspecify.annotations.Nullable;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;
import org.mockito.ArgumentCaptor;

class DefaultRelayAdminTest {
    private static final Instant FROM = Instant.parse("2026-12-15T10:00:00Z");
    private static final Instant ARCHIVED = Instant.parse("2026-12-15T10:30:00.254831Z");
    private static final Instant UNTIL = Instant.parse("2026-12-15T11:00:00Z");
    private static final String BINDING = "orders-out-0";
    private static final String ORIGIN_HEADER = "outboxer_originalEventId";
    private static final UUID ORIGINAL_ID = UUID.fromString("123e4567-e89b-12d3-a456-426614174000");

    private final RelayStore store = mock(RelayStore.class);
    private final StreamOutboxPublisher publisher = mock(StreamOutboxPublisher.class);
    private final JacksonEventSerializer serializer =
            new JacksonEventSerializer(
                    new ObjectMapper()
                            .setPropertyNamingStrategy(PropertyNamingStrategies.UPPER_CAMEL_CASE));

    private boolean inTransaction;

    private final RelayTransaction transaction =
            action -> {
                inTransaction = true;
                try {
                    return action.get();
                } finally {
                    inTransaction = false;
                }
            };

    private final RelayAdmin admin =
            DefaultRelayAdmin.builder()
                    .store(store)
                    .transaction(transaction)
                    .publisher(publisher)
                    .serializers(EventSerializerRegistry.of(List.of(serializer)))
                    .routes(binding -> binding.equals(BINDING) ? Route.ALLOWED : Route.DISALLOWED)
                    .build();

    @BeforeEach
    void configureReceiptStore() {
        when(store.once(any(), any(), any()))
                .thenAnswer(
                        invocation -> {
                            assertThat(inTransaction).isTrue();
                            return invocation.<Supplier<List<RelayAdmin.Copy>>>getArgument(2).get();
                        });
    }

    @Test
    void nestedStringFilterUsesWireNamesAndSkipsUnreadableCandidates() {
        Candidate matching = row(5, BINDING, "{\"packages\":[{\"OrderUuid\":\"ABC\"}]}", true);
        Candidate differentCase =
                row(4, BINDING, "{\"packages\":[{\"OrderUuid\":\"abc\"}]}", false);
        Candidate otherBinding =
                row(3, "other-out-0", "{\"packages\":[{\"OrderUuid\":\"ABC\"}]}", false);
        Candidate malformed = row(2, BINDING, "not json", false);
        Candidate unreadable =
                new Candidate(
                        id(1),
                        FROM,
                        ARCHIVED,
                        (short) 2,
                        false,
                        "unknown",
                        SerializedPayload.ofText("{}"));
        searchRows(List.of(matching, differentCase, otherBinding, malformed, unreadable));

        var page = admin.search(filter("packages[0].OrderUuid", "ABC", false), 50, null);

        assertThat(page.messages())
                .containsExactly(
                        new RelayAdmin.Row(
                                id(5),
                                FROM,
                                ARCHIVED,
                                "order-17",
                                "application/json",
                                ORIGINAL_ID,
                                true));
        assertThat(page.inspected()).isEqualTo(5);
        assertThat(page.skipped()).isEqualTo(2);
        assertThat(page.nextCursor()).isNull();
        assertThat(page.archiveEnabled()).isFalse();
    }

    @Test
    void duplicateKeysCannotSelectAnAmbiguousBodyForRepublishing() {
        searchRows(List.of(row(1, BINDING, "{\"orderId\":\"A\",\"orderId\":\"B\"}", false)));

        var page = admin.search(filter("orderId", "B", false), 50, null);
        assertThat(page.messages()).isEmpty();
        assertThat(page.skipped()).isOne();
        assertThat(admin.search(filter(null, null, false), 50, null).messages()).hasSize(1);
    }

    @Test
    void pointerMatchesExplicitNullButNotMissingOrText() {
        searchRows(
                List.of(
                        row(3, BINDING, "{\"order.package[0]\": null}", false),
                        row(2, BINDING, "{\"order.package[0]\": \"null\"}", false),
                        row(1, BINDING, "{}", false)));

        assertThat(admin.search(filter("/order.package[0]", "null", true), 50, null).messages())
                .extracting(RelayAdmin.Row::id)
                .containsExactly(id(3));
    }

    @Test
    void sparsePageResumesAfterLastInspectedCandidate() {
        Candidate missing = row(1, BINDING, "{}", false);
        List<Candidate> candidates =
                IntStream.rangeClosed(1, 501)
                        .mapToObj(
                                index ->
                                        new Candidate(
                                                id(502 - index),
                                                FROM,
                                                ARCHIVED,
                                                (short) 2,
                                                false,
                                                missing.payloadFormat(),
                                                missing.payload()))
                        .toList();
        searchRows(candidates);

        var filter = filter("match", "yes", false);
        var page = admin.search(filter, 50, null);

        assertThat(page.messages()).isEmpty();
        assertThat(page.inspected()).isEqualTo(500);
        assertThat(page.nextCursor()).isEqualTo(new Cursor(ARCHIVED, id(2)));
        assertThat(admin.search(filter, 50, page.nextCursor()).inspected()).isEqualTo(1);
    }

    @ParameterizedTest
    @ValueSource(strings = {"order..id", "packages[*].id", "[01]", "/a/~2"})
    void invalidPathIsRejectedBeforeStorage(String path) {
        assertThatThrownBy(() -> admin.search(filter(path, "value", false), 50, null))
                .isInstanceOf(IllegalArgumentException.class);
        verify(store, never()).candidates(any(), any(), any(), any(), any(), anyInt());
    }

    @Test
    void republishBuildsFreshCopiesFromTheLockedSourceInOneTransaction() {
        Candidate binary = row(1, BINDING, new byte[] {1, 2, 3}, false);
        Candidate text = row(2, BINDING, " { \"a\" : 1 } ", false);
        when(store.lock(List.of(id(1), id(2)))).thenReturn(List.of(binary, text));
        when(publisher.publishAll(any()))
                .thenAnswer(
                        invocation -> {
                            assertThat(inTransaction).isTrue();
                            var messages =
                                    new ArrayList<>(
                                            invocation.<List<StreamOutboxMessage>>getArgument(0));
                            assertThat(messages).hasSize(2);
                            assertThat((byte[]) messages.get(0).payload()).containsExactly(1, 2, 3);
                            assertThat(messages.get(1).payload()).isEqualTo(" { \"a\" : 1 } ");
                            assertThat(messages.get(0).binding()).isEqualTo(BINDING);
                            assertThat(messages.get(0).contentType()).isEqualTo("application/json");
                            assertThat(messages.get(0).key()).isEqualTo("order-17");
                            assertThat(messages.get(0).headers())
                                    .containsExactlyInAnyOrderEntriesOf(
                                            Map.of(
                                                    ORIGIN_HEADER,
                                                    id(1).toString(),
                                                    "tenant",
                                                    "main"));
                            assertThat(messages.get(0).options().priority()).isEqualTo((short) 2);
                            assertThat(messages.get(0).options().runAt()).isNull();
                            assertThat(messages.get(0).options().coalescingKey()).isNull();
                            return List.of(id(3), id(4));
                        });
        UUID request = id(5);
        var filter = filter(null, null, false);

        var copies =
                admin.republish(
                        filter,
                        List.of(new Selection(id(2), ARCHIVED), new Selection(id(1), ARCHIVED)),
                        request);

        assertThat(copies)
                .containsExactly(
                        new RelayAdmin.Copy(id(1), id(3)), new RelayAdmin.Copy(id(2), id(4)));
        admin.republish(
                filter,
                List.of(new Selection(id(1), ARCHIVED), new Selection(id(2), ARCHIVED)),
                request);
        var digest = ArgumentCaptor.forClass(String.class);
        verify(store, org.mockito.Mockito.times(2)).once(eq(request), digest.capture(), any());
        assertThat(digest.getAllValues().getFirst()).matches("[0-9a-f]{64}");
        assertThat(digest.getAllValues()).containsOnly(digest.getAllValues().getFirst());
    }

    @Test
    void republishRejectsWholeBatchWhenOneRowWasCoalesced() {
        when(store.lock(List.of(id(1), id(2))))
                .thenReturn(List.of(row(1, BINDING, "{}", false), row(2, BINDING, "{}", true)));

        assertThatThrownBy(
                        () ->
                                admin.republish(
                                        filter(null, null, false),
                                        List.of(
                                                new Selection(id(1), ARCHIVED),
                                                new Selection(id(2), ARCHIVED)),
                                        id(3)))
                .isInstanceOf(Conflict.class);
        verify(publisher, never()).publishAll(any());
    }

    @Test
    void republishRechecksTimestampAndFilterAgainstLockedRow() {
        when(store.lock(List.of(id(1))))
                .thenReturn(List.of(row(1, BINDING, "{\"match\":1}", false)));

        assertThatThrownBy(
                        () ->
                                admin.republish(
                                        filter("match", "2", true),
                                        List.of(new Selection(id(1), ARCHIVED)),
                                        id(3)))
                .isInstanceOf(Conflict.class);
        assertThatThrownBy(
                        () ->
                                admin.republish(
                                        filter("match", "1", true),
                                        List.of(new Selection(id(1), ARCHIVED.minusNanos(1000))),
                                        id(3)))
                .isInstanceOf(Conflict.class);
        verify(publisher, never()).publishAll(any());
    }

    private void searchRows(List<Candidate> rows) {
        when(store.candidates(
                        eq(BINDING),
                        eq(Source.ARCHIVED),
                        eq(FROM),
                        eq(UNTIL),
                        nullable(Cursor.class),
                        anyInt()))
                .thenAnswer(
                        invocation -> {
                            Cursor after = invocation.getArgument(4);
                            int limit = invocation.getArgument(5);
                            return rows.stream()
                                    .filter(
                                            row ->
                                                    after == null
                                                            || row.id().compareTo(after.id()) < 0)
                                    .limit(limit)
                                    .toList();
                        });
    }

    private static Candidate row(int index, String binding, Object payload, boolean coalesced) {
        var envelope =
                StreamEnvelope.builder()
                        .binding(binding)
                        .key("order-17")
                        .contentType("application/json")
                        .headers(Map.of(ORIGIN_HEADER, ORIGINAL_ID.toString(), "tenant", "main"));
        if (payload instanceof byte[] bytes) {
            envelope.binaryPayload(bytes);
        } else {
            envelope.textPayload((String) payload);
        }
        var encoded =
                new JacksonEventSerializer(
                                new ObjectMapper()
                                        .setPropertyNamingStrategy(
                                                PropertyNamingStrategies.UPPER_CAMEL_CASE))
                        .serialize(envelope.build());
        return new Candidate(
                id(index),
                FROM,
                ARCHIVED,
                (short) 2,
                coalesced,
                JacksonEventSerializer.FORMAT,
                encoded);
    }

    private static Filter filter(@Nullable String path, @Nullable String value, boolean jsonValue) {
        return new Filter(Source.ARCHIVED, BINDING, FROM, UNTIL, path, value, jsonValue);
    }

    private static UUID id(int number) {
        return new UUID(0, number);
    }
}
