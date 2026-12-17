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

import io.github.bams22.outboxer.api.handle.EventContext;
import io.github.bams22.outboxer.api.handle.EventHandler;
import io.github.bams22.outboxer.api.handle.EventOutcome;
import io.github.bams22.outboxer.domain.EventType;
import java.nio.charset.StandardCharsets;
import java.util.Objects;
import lombok.Builder;
import org.jspecify.annotations.Nullable;
import org.springframework.messaging.Message;
import org.springframework.messaging.MessageHeaders;
import org.springframework.messaging.support.MessageBuilder;

/**
 * The built-in relay handler (ADR-0032): delivers stored {@link StreamEnvelope} events to their
 * Spring Cloud Stream binding through {@code StreamBridge}. Registered automatically by the
 * module's auto-configuration; the engine picks it up like any other {@code EventHandler}, so
 * retries, per-type tuning ({@code event-outboxer.event-types.overrides.outboxer-stream-relay}),
 * tracing and metrics all apply.
 *
 * <p>Header assembly: envelope headers are copied first, then the {@code contentType} header and
 * the configured message-key header are set on top. Relay identity headers are reserved.
 * The key is written as UTF-8 bytes, matching the Kafka binder's default {@code
 * ByteArraySerializer} key serializer.
 *
 * <p>Delivery is idempotent only in the at-least-once sense (ADR-0015): a crash between {@code
 * send} and finalize redelivers the message — consumers must deduplicate.
 *
 * <p>With {@code serializePerKey} enabled, {@link #extractLockKey} groups deliveries by binding
 * and key. Configure a real {@code EntityLocker} via {@code event-outboxer.lock.type} to prevent
 * concurrent deliveries for the same pair (ADR-0012). FIFO order is not guaranteed.
 *
 * <p><b>Construction.</b> {@code StreamRelayEventHandler.builder()} — see the constructor for
 * required collaborators and defaults.
 */
public final class StreamRelayEventHandler implements EventHandler<StreamEnvelope> {

    /**
     * Default message-key header name: {@value} — the Kafka binder's record-key header. Other
     * binders either ignore it or need {@code messageKeyHeader} reconfigured.
     */
    public static final String DEFAULT_MESSAGE_KEY_HEADER = "kafka_messageKey";

    public static final String EVENT_ID_HEADER = "outboxer_eventId";

    /**
     * The immediate archived source of an operator-requested copy.
     */
    public static final String ORIGINAL_EVENT_ID_HEADER = "outboxer_originalEventId";

    private static final String LOCK_KEY_PREFIX = "outboxer-stream-relay:";

    private final AcknowledgedStreamSender acknowledgedSender;
    private final @Nullable String messageKeyHeader;
    private final boolean serializePerKey;

    /**
     * The builder requires an {@code acknowledgedSender}. The {@code messageKeyHeader} defaults
     * to {@link #DEFAULT_MESSAGE_KEY_HEADER}. Leave it blank to disable the key header and rely
     * on the binding's {@code partitionKeyExpression}. The {@code serializePerKey} flag defaults
     * to {@code false}.
     */
    @Builder
    private StreamRelayEventHandler(
            AcknowledgedStreamSender acknowledgedSender,
            @Nullable String messageKeyHeader,
            boolean serializePerKey) {
        this.acknowledgedSender =
                Objects.requireNonNull(
                        acknowledgedSender,
                        "acknowledgedSender must confirm broker delivery before returning true");
        this.messageKeyHeader =
                messageKeyHeader == null
                        ? DEFAULT_MESSAGE_KEY_HEADER
                        : messageKeyHeader.isBlank() ? null : messageKeyHeader;
        this.serializePerKey = serializePerKey;
    }

    @Override
    public EventType<StreamEnvelope> type() {
        return StreamEnvelope.EVENT_TYPE;
    }

    /**
     * The sender actually used for delivery, for administrative binding checks.
     */
    AcknowledgedStreamSender acknowledgedSender() {
        return acknowledgedSender;
    }

    boolean keyShadowsIdentity() {
        return EVENT_ID_HEADER.equals(messageKeyHeader)
                || ORIGINAL_EVENT_ID_HEADER.equals(messageKeyHeader);
    }

    @Override
    public EventOutcome handle(EventContext ctx, StreamEnvelope envelope) {
        Object wirePayload =
                envelope.textPayload() != null ? envelope.textPayload() : envelope.binaryPayload();
        MessageBuilder<Object> messageBuilder =
                MessageBuilder.withPayload(Objects.requireNonNull(wirePayload))
                        .copyHeaders(envelope.headers())
                        .setHeader(EVENT_ID_HEADER, ctx.eventId().toString())
                        .setHeader(MessageHeaders.CONTENT_TYPE, envelope.contentType());
        // A delivery worker can run separately from the admin and have its own configuration.
        if (messageKeyHeader != null && envelope.key() != null && !keyShadowsIdentity()) {
            messageBuilder.setHeader(
                    messageKeyHeader, envelope.key().getBytes(StandardCharsets.UTF_8));
        }
        Message<Object> message = messageBuilder.build();
        boolean sent = acknowledgedSender.sendAndAwait(envelope.binding(), message);
        return sent
                ? EventOutcome.success()
                : EventOutcome.retry(
                        "Acknowledged sender returned false for binding '"
                                + envelope.binding()
                                + "'");
    }

    @Override
    public @Nullable String extractLockKey(StreamEnvelope envelope) {
        return serializePerKey && envelope.key() != null
                ? LOCK_KEY_PREFIX + envelope.binding() + ":" + envelope.key()
                : null;
    }
}
