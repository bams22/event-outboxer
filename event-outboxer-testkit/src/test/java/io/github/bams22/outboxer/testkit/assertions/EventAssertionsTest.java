/*
 * Copyright the event-outboxer authors.
 *
 * Licensed under the Apache License, Version 2.0 (the "License");
 * you may not use this file except in compliance with the License.
 * You may obtain a copy of the License at
 *
 *     https://www.apache.org/licenses/LICENSE-2.0
 */
package io.github.bams22.outboxer.testkit.assertions;

import static io.github.bams22.outboxer.testkit.assertions.EventAssertions.assertPayloadCompatible;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import io.github.bams22.outboxer.api.handle.EventContext;
import io.github.bams22.outboxer.api.handle.EventHandler;
import io.github.bams22.outboxer.api.handle.EventOutcome;
import io.github.bams22.outboxer.domain.EventType;
import io.github.bams22.outboxer.domain.SerializedPayload;
import io.github.bams22.outboxer.domain.exception.PayloadDeserializationException;
import io.github.bams22.outboxer.domain.exception.UnknownPayloadFormatException;
import io.github.bams22.outboxer.serializer.jackson.JacksonEventSerializer;
import io.github.bams22.outboxer.serializer.jackson.JacksonObjectMapperFactory;
import io.github.bams22.outboxer.spi.EventSerializerRegistry;
import java.util.ArrayList;
import java.util.List;
import org.jspecify.annotations.Nullable;
import org.junit.jupiter.api.Test;

class EventAssertionsTest {

    private static final EventSerializerRegistry SERIALIZERS =
            EventSerializerRegistry.of(
                    List.of(new JacksonEventSerializer(JacksonObjectMapperFactory.defaults())));
    private static final SerializedPayload OLD_ORDER =
            SerializedPayload.ofText(
                    """
                    {"orderId":"ord-7","legacyReference":"abc"}
                    """);

    private final List<OrderCreated> handled = new ArrayList<>();
    private final EventHandler<OrderCreated> handler =
            new EventHandler<>() {
                @Override
                public EventType<OrderCreated> type() {
                    return EventType.of("ORDER_CREATED", OrderCreated.class);
                }

                @Override
                public EventOutcome handle(EventContext ctx, OrderCreated payload) {
                    handled.add(payload);
                    return EventOutcome.success();
                }
            };

    @Test
    void checksAnOldSampleAgainstTheCurrentPayloadTypeWithoutInvokingTheHandler() {
        List<OrderCreated> checked = new ArrayList<>();

        assertPayloadCompatible(handler, SERIALIZERS, "jackson-json", OLD_ORDER, checked::add);

        assertThat(checked).containsExactly(new OrderCreated("ord-7", null));
        assertThat(handled).isEmpty();
    }

    @Test
    void missingRequiredFieldFailsTheBusinessCheckEvenWhenJacksonAcceptsTheSample() {
        SerializedPayload missingId = SerializedPayload.ofText("{}");

        assertThatThrownBy(() -> assertOrder("jackson-json", missingId))
                .isInstanceOf(AssertionError.class)
                .hasMessageContaining("orderId");
    }

    @Test
    void unknownStoredFormatCannotFallBackToJackson() {
        assertThatThrownBy(() -> assertOrder("retired-json", OLD_ORDER))
                .isInstanceOf(UnknownPayloadFormatException.class)
                .hasMessageContaining("retired-json");
    }

    @Test
    void malformedSamplePropagatesTheSerializerFailure() {
        assertThatThrownBy(() -> assertOrder("jackson-json", SerializedPayload.ofText("{")))
                .isInstanceOf(PayloadDeserializationException.class);
    }

    @Test
    void jsonNullCannotReachTheBusinessCheckAsAPayload() {
        assertThatThrownBy(() -> assertOrder("jackson-json", SerializedPayload.ofText("null")))
                .isInstanceOf(AssertionError.class);
    }

    private void assertOrder(String format, SerializedPayload sample) {
        assertPayloadCompatible(
                handler,
                SERIALIZERS,
                format,
                sample,
                order -> assertThat(order.orderId()).as("orderId").isNotBlank());
    }

    /**
     * @param orderId required business identifier
     * @param coupon optional field added after the sample was stored
     */
    private record OrderCreated(String orderId, @Nullable String coupon) {}
}
