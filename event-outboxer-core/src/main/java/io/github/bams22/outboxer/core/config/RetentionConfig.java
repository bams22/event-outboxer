/*
 * Copyright the event-outboxer authors.
 *
 * Licensed under the Apache License, Version 2.0 (the "License");
 * you may not use this file except in compliance with the License.
 * You may obtain a copy of the License at
 *
 *     https://www.apache.org/licenses/LICENSE-2.0
 */
package io.github.bams22.outboxer.core.config;

import io.github.bams22.outboxer.domain.EventType;
import java.time.Duration;
import java.util.Map;
import java.util.Objects;
import lombok.Builder;
import lombok.Singular;
import org.jspecify.annotations.Nullable;

/**
 * Opt-in retention policy (ADR-0019). A positive archive, default disabled or per-type
 * retention window activates the task on the maintenance scheduler.
 *
 * @param archiveOlderThan archive retention window, or null to leave archive rows alone
 * @param disabledOlderThan time to keep unlisted event types after entering {@code DISABLED},
 *     or null to keep them indefinitely
 * @param batchSize maximum rows deleted per statement across all event types
 * @param interval delay between retention passes
 * @param disabledOlderThanPerType exact type overrides measured from the latest disabling,
 *     with {@link Duration#ZERO} exempting a type from automatic cleanup
 */
@Builder
public record RetentionConfig(
        @Nullable Duration archiveOlderThan,
        @Nullable Duration disabledOlderThan,
        int batchSize,
        Duration interval,
        @Singular("disabledOlderThanForType") Map<String, Duration> disabledOlderThanPerType) {

    /**
     * Configure global retention windows without any type overrides.
     */
    public RetentionConfig(
            @Nullable Duration archiveOlderThan,
            @Nullable Duration disabledOlderThan,
            int batchSize,
            Duration interval) {
        this(archiveOlderThan, disabledOlderThan, batchSize, interval, Map.of());
    }

    public RetentionConfig {
        Objects.requireNonNull(interval, "interval must not be null");
        disabledOlderThanPerType = Map.copyOf(disabledOlderThanPerType);
        disabledOlderThanPerType.forEach(
                (type, age) -> {
                    if (type.isBlank() || type.length() > EventType.MAX_NAME_LENGTH) {
                        throw new IllegalArgumentException(
                                "Invalid disabledOlderThanPerType event type '" + type + "'");
                    }
                    if (age.isNegative()) {
                        throw new IllegalArgumentException(
                                "disabledOlderThanPerType[" + type + "] must be positive or zero");
                    }
                });
        if (batchSize <= 0) {
            throw new IllegalArgumentException("batchSize must be positive, got " + batchSize);
        }
        if (interval.isNegative() || interval.isZero()) {
            throw new IllegalArgumentException("interval must be positive, got " + interval);
        }
        if (archiveOlderThan != null
                && (archiveOlderThan.isNegative() || archiveOlderThan.isZero())) {
            throw new IllegalArgumentException(
                    "archiveOlderThan must be positive, got " + archiveOlderThan);
        }
        if (disabledOlderThan != null
                && (disabledOlderThan.isNegative() || disabledOlderThan.isZero())) {
            throw new IllegalArgumentException(
                    "disabledOlderThan must be positive, got " + disabledOlderThan);
        }
    }

    /**
     * Whether cleanup runs for either table.
     */
    public boolean enabled() {
        return archiveOlderThan != null || disabledEnabled();
    }

    /**
     * Whether at least one disabled event type can expire.
     */
    public boolean disabledEnabled() {
        return disabledOlderThan != null
                || disabledOlderThanPerType.values().stream().anyMatch(Duration::isPositive);
    }

    /**
     * Retention fully off by default.
     */
    public static RetentionConfig disabled() {
        return RetentionConfig.builder()
                .archiveOlderThan(null)
                .disabledOlderThan(null)
                .batchSize(1000)
                .interval(Duration.ofHours(1))
                .build();
    }
}
