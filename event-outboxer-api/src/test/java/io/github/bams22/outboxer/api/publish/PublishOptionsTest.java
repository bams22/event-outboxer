/*
 * Copyright the event-outboxer authors.
 *
 * Licensed under the Apache License, Version 2.0 (the "License");
 * you may not use this file except in compliance with the License.
 * You may obtain a copy of the License at
 *
 *     https://www.apache.org/licenses/LICENSE-2.0
 */
package io.github.bams22.outboxer.api.publish;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import org.junit.jupiter.api.Test;

class PublishOptionsTest {

    @Test
    void acceptsCoalescingKeyAtLengthLimit() {
        String key = "k".repeat(256);
        assertThat(PublishOptions.builder().coalescingKey(key).build().coalescingKey())
                .isEqualTo(key);
    }

    @Test
    void rejectsBlankCoalescingKey() {
        assertThatThrownBy(() -> PublishOptions.builder().coalescingKey(" ").build())
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("coalescingKey");
    }

    @Test
    void rejectsOversizedCoalescingKey() {
        assertThatThrownBy(() -> PublishOptions.builder().coalescingKey("k".repeat(257)).build())
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("coalescingKey");
    }
}
