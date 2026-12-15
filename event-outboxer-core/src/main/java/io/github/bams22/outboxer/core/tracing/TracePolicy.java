/*
 * Copyright the event-outboxer authors.
 *
 * Licensed under the Apache License, Version 2.0 (the "License");
 * you may not use this file except in compliance with the License.
 * You may obtain a copy of the License at
 *
 *     https://www.apache.org/licenses/LICENSE-2.0
 */
package io.github.bams22.outboxer.core.tracing;

import io.github.bams22.outboxer.spi.OutboxTracer;
import java.time.Duration;
import java.time.Instant;
import java.util.Objects;
import lombok.Builder;

/**
 * Publish-time choice of consumer span for one event type (ADR-0023).
 * Only the resolved decision travels with the event, so retries keep the original choice.
 *
 * @param propagation how to relate the handler to the stored producer context
 * @param linkThreshold non-negative scheduled delay above which AUTO selects a link
 */
@Builder
public record TracePolicy(Mode propagation, Duration linkThreshold) {

    /**
     * Modes available at publish time. Tracing adapters receive only the resolved CHILD or LINK.
     */
    public enum Mode {
        /**
         * Continue the stored trace.
         */
        CHILD,
        /**
         * Start a linked root on every attempt, including immediate events.
         */
        LINK,
        /**
         * Link only when the scheduled delay strictly exceeds the threshold.
         */
        AUTO
    }

    public TracePolicy {
        Objects.requireNonNull(propagation, "propagation must not be null");
        Objects.requireNonNull(linkThreshold, "linkThreshold must not be null");
        if (linkThreshold.isNegative()) {
            throw new IllegalArgumentException(
                    "linkThreshold must not be negative, got " + linkThreshold);
        }
    }

    /**
     * The original setting applies only to deferred events, so its LINK means AUTO.
     */
    public static TracePolicy fromDeferredPropagation(
            OutboxTracer.Propagation deferred, Duration threshold) {
        return new TracePolicy(
                switch (deferred) {
                    case CHILD -> Mode.CHILD;
                    case LINK -> Mode.AUTO;
                },
                threshold);
    }

    /**
     * Whether this publication should carry a link marker.
     */
    public boolean shouldLink(Instant now, Instant runAt) {
        return switch (propagation) {
            case CHILD -> false;
            case LINK -> true;
            case AUTO -> Duration.between(now, runAt).compareTo(linkThreshold) > 0;
        };
    }
}
