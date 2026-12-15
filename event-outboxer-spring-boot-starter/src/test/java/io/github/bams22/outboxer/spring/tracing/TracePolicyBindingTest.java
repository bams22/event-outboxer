/*
 * Copyright the event-outboxer authors.
 *
 * Licensed under the Apache License, Version 2.0 (the "License");
 * you may not use this file except in compliance with the License.
 * You may obtain a copy of the License at
 *
 *     https://www.apache.org/licenses/LICENSE-2.0
 */
package io.github.bams22.outboxer.spring.tracing;

import static org.assertj.core.api.Assertions.assertThat;

import io.github.bams22.outboxer.api.publish.OutboxEventPublisher;
import io.github.bams22.outboxer.api.publish.PublishOptions;
import io.github.bams22.outboxer.api.publish.PublishRequest;
import io.github.bams22.outboxer.core.engine.OutboxEngine;
import io.github.bams22.outboxer.domain.EventType;
import io.github.bams22.outboxer.spi.Clock;
import io.github.bams22.outboxer.spi.EventStore;
import io.github.bams22.outboxer.spring.OutboxEngineAutoConfiguration;
import io.github.bams22.outboxer.spring.lock.NoOpLockAutoConfiguration;
import io.github.bams22.outboxer.spring.serializer.JacksonSerializerAutoConfiguration;
import io.github.bams22.outboxer.spring.storage.OutboxInMemoryTestConfiguration;
import java.time.Instant;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;
import org.springframework.boot.autoconfigure.AutoConfigurations;
import org.springframework.boot.test.context.runner.ApplicationContextRunner;

/**
 * Exercise the stored propagation decision without requiring a handler on the publishing node.
 */
class TracePolicyBindingTest {
    private static final Instant NOW = Instant.parse("2026-01-01T00:00:00Z");
    private static final String MARKER = "event_outboxer.propagation";
    private static final String TYPES = "event-outboxer.event-types.";
    private final ApplicationContextRunner runner =
            new ApplicationContextRunner()
                    .withConfiguration(
                            AutoConfigurations.of(
                                    JacksonSerializerAutoConfiguration.class,
                                    NoOpLockAutoConfiguration.class,
                                    OutboxEngineAutoConfiguration.class))
                    .withUserConfiguration(OutboxInMemoryTestConfiguration.class)
                    .withBean(Clock.class, () -> () -> NOW)
                    .withPropertyValues(
                            "event-outboxer.publish-only=true",
                            "event-outboxer.publisher.no-transaction-policy=IGNORE");

    private static PublishRequest<String> request(String type, long seconds) {
        return PublishRequest.of(
                EventType.of(type, String.class),
                "payload",
                PublishOptions.builder()
                        .runAt(seconds == 0 ? null : NOW.plusSeconds(seconds))
                        .traceContext(
                                Map.of(
                                        "traceparent",
                                        "00-aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa-bbbbbbbbbbbbbbbb-01"))
                        .build());
    }

    @Test
    void bothPublishersMergeEachFieldForEveryRequestInAMixedBatch() {
        runner.withPropertyValues(
                        TYPES + "defaults.tracing.propagation=auto",
                        TYPES + "defaults.tracing.link-threshold=10s",
                        TYPES + "overrides.fast.tracing.link-threshold=2s",
                        TYPES + "overrides.send.tracing.propagation=link",
                        TYPES + "overrides.local.tracing.propagation=child")
                .run(
                        ctx -> {
                            EventStore store = ctx.getBean(EventStore.class);
                            for (OutboxEventPublisher publisher :
                                    List.of(
                                            ctx.getBean(OutboxEventPublisher.class),
                                            ctx.getBean(OutboxEngine.class).publisher())) {
                                List<UUID> ids =
                                        publisher.publishAll(
                                                List.of(
                                                        request("send", 0),
                                                        request("local", 100),
                                                        request("other", 10),
                                                        request("other", 11),
                                                        request("fast", 2),
                                                        request("fast", 3)));
                                assertThat(ids)
                                        .extracting(
                                                id ->
                                                        store.findById(id)
                                                                .orElseThrow()
                                                                .traceContext()
                                                                .get(MARKER))
                                        .containsExactly("link", null, null, "link", null, "link");
                            }
                        });
    }

    @Test
    void explicitAutoInheritsDefaultThresholdAndThresholdAloneKeepsDefaultMode() {
        runner.withPropertyValues(
                        TYPES + "defaults.tracing.link-threshold=3s",
                        TYPES + "defaults.tracing.propagation=link",
                        TYPES + "overrides.scheduled.tracing.propagation=auto",
                        TYPES + "overrides.send.tracing.link-threshold=1m")
                .run(
                        ctx -> {
                            EventStore store = ctx.getBean(EventStore.class);
                            List<UUID> ids =
                                    ctx.getBean(OutboxEventPublisher.class)
                                            .publishAll(
                                                    List.of(
                                                            request("scheduled", 3),
                                                            request("scheduled", 4),
                                                            request("send", 0),
                                                            request("other", 0)));
                            assertThat(ids)
                                    .extracting(
                                            id ->
                                                    store.findById(id)
                                                            .orElseThrow()
                                                            .traceContext()
                                                            .get(MARKER))
                                    .containsExactly(null, "link", "link", "link");
                        });
    }

    @ParameterizedTest
    @ValueSource(
            strings = {
                "event-outboxer.tracing.deferred-propagation=child",
                "event-outboxer.tracing.link-threshold=0s"
            })
    void removedGlobalSettingsDoNotChangeTheOneMinuteAutoDefault(String oldSetting) {
        runner.withPropertyValues(oldSetting)
                .run(
                        ctx -> {
                            EventStore store = ctx.getBean(EventStore.class);
                            List<UUID> ids =
                                    ctx.getBean(OutboxEventPublisher.class)
                                            .publishAll(
                                                    List.of(
                                                            request("other", 60),
                                                            request("other", 61)));
                            assertThat(ids)
                                    .extracting(
                                            id ->
                                                    store.findById(id)
                                                            .orElseThrow()
                                                            .traceContext()
                                                            .get(MARKER))
                                    .containsExactly(null, "link");
                        });
    }

    @Test
    void negativeThresholdNamesTheFailingOverride() {
        String key = TYPES + "overrides.bad.tracing.link-threshold";
        runner.withPropertyValues(key + "=-1s")
                .run(
                        ctx -> {
                            assertThat(ctx).hasFailed();
                            assertThat(ctx.getStartupFailure()).hasStackTraceContaining(key);
                        });
    }
}
