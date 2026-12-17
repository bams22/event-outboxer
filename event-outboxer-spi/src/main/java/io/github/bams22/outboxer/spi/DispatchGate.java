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

import io.github.bams22.outboxer.api.handle.EventHandler;
import io.github.bams22.outboxer.domain.ClaimedEvent;
import io.github.bams22.outboxer.domain.WorkerId;
import java.time.Duration;
import java.util.Objects;

/**
 * An optional non-blocking admission check for a handler, after the business key is locked.
 * A failed check is deferred rather than counted as a delivery attempt.
 * @param <T> handler payload
 */
public interface DispatchGate<T> extends EventHandler<T> {
    /**
     * Check whether this exact claim can invoke the handler now.
     */
    Decision admit(ClaimedEvent claim, WorkerId worker, T payload);

    /**
     * Admission decision. Implementations may also recognize an already completed delivery.
     */
    sealed interface Decision permits Result, Defer {}

    /**
     * Invoke the handler, finalize a previously completed delivery, or reject an invalid claim.
     */
    enum Result implements Decision {
        PROCEED,
        COMPLETE,
        REJECT
    }

    /**
     * Return a claim to pending without spending the attempt budget.
     * @param delay minimum time to wait before trying again
     */
    record Defer(Duration delay) implements Decision {
        public Defer {
            if (!Objects.requireNonNull(delay).isPositive()) {
                throw new IllegalArgumentException("Expected a positive delay");
            }
        }
    }
}
