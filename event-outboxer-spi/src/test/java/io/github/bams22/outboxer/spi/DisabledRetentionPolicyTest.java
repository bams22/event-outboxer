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

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import java.time.Instant;
import java.util.HashMap;
import java.util.Map;
import java.util.Optional;
import org.junit.jupiter.api.Test;

class DisabledRetentionPolicyTest {
    private static final Instant CUTOFF = Instant.parse("2026-12-01T00:00:00Z");

    @Test
    void overridesReplaceTheFallbackAndNeverExpireMissingTimestampsOrTheBoundary() {
        var policy =
                new DisabledRetentionPolicy(
                        CUTOFF,
                        Map.of(
                                "KEEP", Optional.empty(),
                                "LONG", Optional.of(CUTOFF.minusSeconds(10)),
                                "SHORT", Optional.of(CUTOFF.plusSeconds(10))));
        var justBefore = CUTOFF.minusNanos(1);

        assertThat(policy.expired("OTHER", justBefore)).isTrue();
        assertThat(policy.expired("OTHER", CUTOFF)).isFalse();
        assertThat(policy.expired("OTHER", null)).isFalse();
        assertThat(policy.expired("KEEP", Instant.EPOCH)).isFalse();
        assertThat(policy.expired("keep", justBefore)).isTrue();
        assertThat(policy.expired("LONG", justBefore)).isFalse();
        assertThat(policy.expired("SHORT", CUTOFF)).isTrue();
        assertThat(policy.expired("SHORT", CUTOFF.plusSeconds(10))).isFalse();
    }

    @Test
    void noDefaultProtectsUnlistedTypesAndThePassOwnsItsCutoffs() {
        var overrides = new HashMap<String, Optional<Instant>>();
        overrides.put("A", Optional.of(CUTOFF));
        var policy = new DisabledRetentionPolicy(null, overrides);
        overrides.clear();

        assertThat(policy.expired("A", Instant.EPOCH)).isTrue();
        assertThat(policy.expired("B", Instant.EPOCH)).isFalse();
        assertThatThrownBy(() -> policy.beforePerType().clear())
                .isInstanceOf(UnsupportedOperationException.class);
    }
}
