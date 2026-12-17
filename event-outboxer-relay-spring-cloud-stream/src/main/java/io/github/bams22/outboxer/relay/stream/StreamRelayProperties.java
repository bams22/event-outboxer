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

import lombok.Getter;
import lombok.Setter;
import org.springframework.boot.context.properties.ConfigurationProperties;

/**
 * Configuration for the Spring Cloud Stream relay (ADR-0032), bound from {@code
 * event-outboxer.relay.stream.*}.
 */
@Getter
@Setter
@ConfigurationProperties("event-outboxer.relay.stream")
public class StreamRelayProperties {

    /**
     * Kill switch. The relay activates automatically when the module and {@code StreamBridge} are
     * on the classpath; set to {@code false} to keep the jar without the relay beans.
     */
    private boolean enabled = true;

    /**
     * Opt-in administration of stored relay messages.
     */
    private final Admin admin = new Admin();

    /**
     * Optional bulk delivery worker and operator limits.
     */
    private final Bulk bulk = new Bulk();

    /**
     * Kafka output bindings allowed by the built-in acknowledged sender. Each must explicitly
     * select a Kafka binder and configure producer.sync=true. Other binders require an
     * AcknowledgedStreamSender bean that awaits their publisher confirms.
     */
    private java.util.Set<String> acknowledgedBindings = java.util.Set.of();

    /**
     * Name of the outgoing message header carrying the message key, written as UTF-8 bytes. The
     * default targets the Kafka binder's record-key header; set to an empty string to disable the
     * key header entirely and rely on the binding's {@code partitionKeyExpression} instead.
     */
    private String messageKeyHeader = StreamRelayEventHandler.DEFAULT_MESSAGE_KEY_HEADER;

    /**
     * Serialize relay deliveries that share a (binding, key) pair through the configured entity
     * locker (ADR-0012). Requires a real locker in {@code event-outboxer.lock.type}. This prevents
     * concurrent delivery for the pair without guaranteeing FIFO order.
     */
    private boolean serializePerKey = false;

    /**
     * Content type stamped on messages whose payload was passed pre-encoded ({@code String}, {@code
     * byte[]}, {@code SerializedPayload}) without an explicit per-message content type. Encoded
     * payloads use the encoder's own content type instead.
     */
    private String defaultContentType = StreamPayloadEncoder.DEFAULT_CONTENT_TYPE;

    /**
     * Administration settings for deployments with relay storage and transaction support.
     */
    @Getter
    @Setter
    public static class Admin {
        /**
         * Enable search and republishing for the installed admin surfaces.
         */
        private boolean enabled;
    }

    /**
     * Limits apply independently to the bulk stream of each saved binding.
     */
    @Getter
    @Setter
    public static class Bulk {
        /**
         * Register the isolated handler and enable background processing on worker instances.
         */
        private boolean enabled;

        /**
         * Initial number of bulk delivery attempts per second.
         */
        private int defaultRate = 50;

        /**
         * Largest number of bulk delivery attempts per second an operator may request.
         */
        private int maxRate = 500;

        void validate() {
            if (defaultRate < 1 || maxRate < defaultRate) {
                throw new IllegalArgumentException(
                        "event-outboxer.relay.stream.bulk requires 1 <= default-rate <= max-rate");
            }
        }
    }
}
