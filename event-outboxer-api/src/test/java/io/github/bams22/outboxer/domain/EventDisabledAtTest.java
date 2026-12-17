/*
 * Copyright the event-outboxer authors.
 *
 * Licensed under the Apache License, Version 2.0 (the "License");
 * you may not use this file except in compliance with the License.
 * You may obtain a copy of the License at
 *
 *     https://www.apache.org/licenses/LICENSE-2.0
 */
package io.github.bams22.outboxer.domain;

import static org.assertj.core.api.Assertions.assertThat;

import java.time.Instant;
import java.util.Map;
import java.util.UUID;
import org.junit.jupiter.api.Test;

class EventDisabledAtTest {

    @Test
    void legacyConstructorDoesNotInventADisablingTime() {
        var event =
                new Event(
                        UUID.randomUUID(),
                        "SEND_EMAIL",
                        SerializedPayload.ofText("{}"),
                        "json",
                        "Email",
                        (short) 0,
                        1,
                        EventStatus.DISABLED,
                        Instant.EPOCH,
                        Instant.EPOCH,
                        null,
                        null,
                        "failed",
                        Map.of(),
                        1,
                        "key");

        assertThat(event.disabledAt()).isNull();
        assertThat(event.dedupKey()).isEqualTo("key");
    }

    @Test
    void builderKeepsTheScheduledAttemptAndDisablingTimeSeparate() {
        var disabled = Instant.EPOCH.plusSeconds(600);
        var event =
                Event.builder()
                        .id(UUID.randomUUID())
                        .eventType("SEND_EMAIL")
                        .payload(SerializedPayload.ofText("{}"))
                        .payloadFormat("json")
                        .payloadClass("Email")
                        .status(EventStatus.DISABLED)
                        .createdAt(Instant.EPOCH)
                        .runAt(Instant.EPOCH)
                        .traceContext(Map.of())
                        .disabledAt(disabled)
                        .build();

        assertThat(event.disabledAt()).isEqualTo(disabled);
        assertThat(event.runAt()).isEqualTo(Instant.EPOCH);
    }
}
