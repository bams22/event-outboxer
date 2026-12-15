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

import static org.assertj.core.api.Assertions.assertThat;

import io.github.bams22.outboxer.api.publish.PublishOptions;
import io.github.bams22.outboxer.spi.EventStore;
import io.github.bams22.outboxer.spring.OutboxEngineAutoConfiguration;
import io.github.bams22.outboxer.spring.lock.NoOpLockAutoConfiguration;
import io.github.bams22.outboxer.spring.serializer.JacksonSerializerAutoConfiguration;
import io.github.bams22.outboxer.spring.storage.OutboxInMemoryTestConfiguration;
import java.util.Map;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;
import org.springframework.boot.autoconfigure.AutoConfigurations;
import org.springframework.boot.test.context.runner.ApplicationContextRunner;

/**
 * Read the stored decision on a publisher with no worker that could already have delivered it.
 */
class StreamRelayTracingDefaultsTest {
    private final ApplicationContextRunner runner =
            new ApplicationContextRunner()
                    .withConfiguration(
                            AutoConfigurations.of(
                                    JacksonSerializerAutoConfiguration.class,
                                    NoOpLockAutoConfiguration.class,
                                    OutboxEngineAutoConfiguration.class,
                                    StreamRelayAutoConfiguration.class))
                    .withUserConfiguration(OutboxInMemoryTestConfiguration.class)
                    .withPropertyValues(
                            "event-outboxer.publish-only=true",
                            "event-outboxer.publisher.no-transaction-policy=IGNORE");

    @ParameterizedTest
    @CsvSource({
        "event-outboxer.event-types.defaults.tracing.link-threshold=5s,true",
        "event-outboxer.event-types.overrides.outboxer-stream-relay.tracing.propagation=child,false",
        "event-outboxer.event-types.defaults.tracing.propagation=auto,false",
        "event-outboxer.tracing.deferred-propagation=child,true",
        "event-outboxer.tracing.deferred-propagation=link,true"
    })
    void immediateRelayPublishUsesLinkUnlessAnExplicitModeWins(String setting, boolean linked) {
        runner.withPropertyValues(setting)
                .run(
                        ctx -> {
                            var options =
                                    PublishOptions.builder()
                                            .traceContext(
                                                    Map.of(
                                                            "traceparent",
                                                            "00-aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa-bbbbbbbbbbbbbbbb-01"))
                                            .build();
                            var id =
                                    ctx.getBean(StreamOutboxPublisher.class)
                                            .publish(
                                                    StreamOutboxMessage.builder()
                                                            .binding("trace-out")
                                                            .payload("event")
                                                            .options(options)
                                                            .build());
                            var stored =
                                    ctx.getBean(EventStore.class)
                                            .findById(id)
                                            .orElseThrow()
                                            .traceContext();
                            assertThat(stored.get("event_outboxer.propagation"))
                                    .isEqualTo(linked ? "link" : null);
                        });
    }
}
