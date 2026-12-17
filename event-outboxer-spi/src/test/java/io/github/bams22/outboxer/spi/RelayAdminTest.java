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
import static org.assertj.core.api.Assertions.assertThatIllegalArgumentException;

import java.time.Instant;
import java.util.UUID;
import org.junit.jupiter.api.Test;

class RelayAdminTest {
    private static final Instant START = Instant.parse("2026-03-01T10:00:00Z");
    private static final Instant END = START.plusSeconds(5);

    @Test
    void requiresAnExactBindingAndIncreasingWindow() {
        assertThatIllegalArgumentException().isThrownBy(() -> filter(" ", END, null, null, false));
        assertThatIllegalArgumentException()
                .isThrownBy(() -> filter("x", START, null, null, false));
        assertThatIllegalArgumentException()
                .isThrownBy(() -> filter("x", START.minusNanos(1), null, null, false));
        assertThat(filter(" orders ", END, null, null, false).binding()).isEqualTo(" orders ");
    }

    @Test
    void neverWidensAnIncompleteFilter() {
        assertThatIllegalArgumentException().isThrownBy(() -> filter("x", END, "", null, false));
        assertThatIllegalArgumentException().isThrownBy(() -> filter("x", END, null, "v", false));
        assertThatIllegalArgumentException()
                .isThrownBy(() -> filter("x", END, "orderPackageUuid", null, false));
        assertThatIllegalArgumentException().isThrownBy(() -> filter("x", END, null, null, true));
        assertThat(filter("x", END, "orderPackageUuid", "", false).value()).isEmpty();
    }

    @Test
    void incompleteCursorAndSelectionAreRejected() {
        assertThatIllegalArgumentException()
                .isThrownBy(() -> new RelayAdmin.Cursor(null, UUID.randomUUID()));
        assertThatIllegalArgumentException()
                .isThrownBy(() -> new RelayAdmin.Selection(null, START));
    }

    private static RelayAdmin.Filter filter(
            String binding, Instant until, String path, String value, boolean jsonValue) {
        return new RelayAdmin.Filter(
                RelayAdmin.Source.ARCHIVED, binding, START, until, path, value, jsonValue);
    }
}
