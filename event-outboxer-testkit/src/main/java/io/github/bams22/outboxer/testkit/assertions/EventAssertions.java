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

import static org.assertj.core.api.Assertions.assertThat;

import io.github.bams22.outboxer.api.handle.EventHandler;
import io.github.bams22.outboxer.domain.SerializedPayload;
import io.github.bams22.outboxer.domain.exception.PayloadDeserializationException;
import io.github.bams22.outboxer.domain.exception.UnknownPayloadFormatException;
import io.github.bams22.outboxer.spi.EventSerializerRegistry;
import io.github.bams22.outboxer.spi.EventStore;
import java.util.Objects;
import java.util.function.Consumer;

/**
 * Entry point for assertions about stored events and payload compatibility.
 */
public final class EventAssertions {

    private EventAssertions() {}

    /**
     * Starts a fluent assertion on the current state of the store.
     */
    public static EventStoreAssert assertThatStore(EventStore store) {
        return new EventStoreAssert(store);
    }

    /**
     * Reads a sample from an earlier release using its stored format and the current handler's
     * payload type, then runs the caller's business assertions. Never invokes the handler.
     *
     * <p>Keep the original sample and format together. Check the fields the handler needs, since
     * a serializer may silently assign defaults to missing fields.
     *
     * <pre>{@code
     * assertPayloadCompatible(orderHandler, serializers, "jackson-json",
     *         SerializedPayload.ofText("{\"orderId\":\"ord-7\"}"),
     *         order -> assertThat(order.orderId()).isEqualTo("ord-7"));
     * }</pre>
     *
     * @param <T> current payload type
     * @param handler current handler for the sample's event type
     * @param serializers registry configured for reads in the new release
     * @param storedFormat format id persisted alongside the sample
     * @param storedPayload original text or bytes
     * @param assertions required checks on the deserialized payload
     * @throws UnknownPayloadFormatException if the stored format has no registered reader
     * @throws PayloadDeserializationException if the reader cannot decode the sample
     * @throws AssertionError if the decoded payload is null or a business assertion fails
     */
    public static <T> void assertPayloadCompatible(
            EventHandler<T> handler,
            EventSerializerRegistry serializers,
            String storedFormat,
            SerializedPayload storedPayload,
            Consumer<? super T> assertions) {
        Objects.requireNonNull(handler, "handler must not be null");
        Objects.requireNonNull(serializers, "serializers must not be null");
        Objects.requireNonNull(storedPayload, "storedPayload must not be null");
        Objects.requireNonNull(assertions, "assertions must not be null");
        T payload =
                serializers.require(storedFormat).deserialize(storedPayload, handler.payloadType());
        assertThat(payload).as("Decoded payload for format %s", storedFormat).isNotNull();
        assertions.accept(payload);
    }
}
