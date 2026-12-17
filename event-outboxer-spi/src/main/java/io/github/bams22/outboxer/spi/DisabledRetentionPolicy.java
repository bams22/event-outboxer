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

import java.time.Instant;
import java.util.Map;
import java.util.Optional;
import lombok.Builder;
import org.jspecify.annotations.Nullable;

/**
 * Immutable, exclusive cutoffs for a single pass of automatic disabled-event cleanup.
 *
 * @param defaultBefore cutoff for unlisted event types, or null to retain all unlisted events
 * @param beforePerType exact type names mapped to their own cutoff or an empty optional to
 *     exempt the type from cleanup even when a default is configured
 */
@Builder
public record DisabledRetentionPolicy(
        @Nullable Instant defaultBefore, Map<String, Optional<Instant>> beforePerType) {

    public DisabledRetentionPolicy {
        beforePerType = Map.copyOf(beforePerType);
    }

    /**
     * Returns whether a currently disabled event has passed its recovery window.
     */
    public boolean expired(String eventType, @Nullable Instant disabledAt) {
        var override = beforePerType.get(eventType);
        var cutoff = override == null ? defaultBefore : override.orElse(null);
        return disabledAt != null && cutoff != null && disabledAt.isBefore(cutoff);
    }
}
