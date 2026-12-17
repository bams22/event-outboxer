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
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.PropertyNamingStrategies;
import io.github.bams22.outboxer.api.handle.EventContext;
import io.github.bams22.outboxer.api.publish.OutboxEventPublisher;
import io.github.bams22.outboxer.domain.SerializedPayload;
import io.github.bams22.outboxer.domain.WorkerId;
import io.github.bams22.outboxer.serializer.jackson.JacksonEventSerializer;
import io.github.bams22.outboxer.spi.EventSerializer;
import io.github.bams22.outboxer.spi.RelayAdmin;
import io.github.bams22.outboxer.spi.RelayJobStore;
import io.github.bams22.outboxer.spi.RelayJobs;
import io.github.bams22.outboxer.spi.RelayStore;
import io.github.bams22.outboxer.spi.RelayTransaction;
import java.nio.charset.StandardCharsets;
import java.time.Instant;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import java.util.function.Supplier;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;
import org.mockito.ArgumentCaptor;
import org.springframework.boot.autoconfigure.AutoConfigurations;
import org.springframework.boot.test.context.FilteredClassLoader;
import org.springframework.boot.test.context.runner.ApplicationContextRunner;
import org.springframework.cloud.stream.function.StreamBridge;
import org.springframework.messaging.Message;

class StreamRelayAutoConfigurationTest {

    private final ApplicationContextRunner runner =
            new ApplicationContextRunner()
                    .withConfiguration(AutoConfigurations.of(StreamRelayAutoConfiguration.class))
                    .withPropertyValues(
                            "event-outboxer.relay.stream.acknowledged-bindings=b",
                            "spring.cloud.stream.default-binder=kafka",
                            "spring.cloud.stream.kafka.bindings.b.producer.sync=true",
                            "spring.cloud.stream.kafka.bindings.b.producer.configuration.acks=all");

    private final StreamBridge streamBridge = mock(StreamBridge.class);

    private ApplicationContextRunner withCollaborators() {
        return runner.withBean(StreamBridge.class, () -> streamBridge)
                .withBean(OutboxEventPublisher.class, () -> mock(OutboxEventPublisher.class));
    }

    private ApplicationContextRunner withAdminCollaborators() {
        RelayStore store = mock(RelayStore.class);
        when(store.once(any(), any(), any()))
                .thenAnswer(
                        invocation ->
                                invocation.<Supplier<List<RelayAdmin.Copy>>>getArgument(2).get());
        return withCollaborators()
                .withBean(
                        EventSerializer.class, () -> new JacksonEventSerializer(new ObjectMapper()))
                .withBean(RelayStore.class, () -> store)
                .withBean(RelayTransaction.class, () -> action -> action.get());
    }

    private static RelayAdmin.Filter archivedBinding(String binding) {
        return new RelayAdmin.Filter(
                RelayAdmin.Source.ARCHIVED,
                binding,
                Instant.parse("2026-12-15T10:00:00Z"),
                Instant.parse("2026-12-15T11:00:00Z"),
                null,
                null,
                false);
    }

    private record Payload(String orderId) {}

    private static EventContext context() {
        return EventContext.builder()
                .eventId(UUID.randomUUID())
                .eventType(StreamEnvelope.EVENT_TYPE_NAME)
                .attempt(1)
                .createdAt(Instant.now())
                .claimedAt(Instant.now())
                .workerId(WorkerId.generateDefault())
                .traceContext(Map.of())
                .build();
    }

    private static StreamEnvelope envelope() {
        return StreamEnvelope.builder()
                .binding("b")
                .key("k")
                .contentType("application/json")
                .textPayload("{}")
                .build();
    }

    /**
     * Drives the auto-configured handler through one delivery and returns the message it handed to
     * StreamBridge — the only way to observe that a relay property actually reached the bean rather
     * than merely binding into StreamRelayProperties.
     */
    private Message<?> deliverAndCapture(StreamRelayEventHandler handler) {
        when(streamBridge.send(any(String.class), any())).thenReturn(true);
        handler.handle(context(), envelope());
        ArgumentCaptor<Message<?>> captor = ArgumentCaptor.forClass(Message.class);
        verify(streamBridge).send(eq("b"), captor.capture());
        return captor.getValue();
    }

    @Test
    void masterSwitchDisablesTheRelayEvenWithItsDependenciesPresent() {
        withCollaborators()
                .withPropertyValues("event-outboxer.enabled=false")
                .run(
                        ctx -> {
                            assertThat(ctx).doesNotHaveBean(StreamRelayEventHandler.class);
                            assertThat(ctx).doesNotHaveBean(StreamOutboxPublisher.class);
                        });
    }

    @Test
    void rejectsUnacknowledgedKafkaConfiguration() {
        withCollaborators()
                .withPropertyValues("spring.cloud.stream.kafka.bindings.b.producer.sync=false")
                .run(ctx -> assertThat(ctx).hasFailed());
        withCollaborators()
                .withPropertyValues(
                        "spring.cloud.stream.kafka.bindings.b.producer.configuration.acks=0")
                .run(ctx -> assertThat(ctx).hasFailed());
        withCollaborators()
                .withPropertyValues("spring.cloud.stream.default-binder=rabbit")
                .run(ctx -> assertThat(ctx).hasFailed());
    }

    @Test
    void customConfirmAdapterSupportsOtherBinders() {
        withCollaborators()
                .withPropertyValues("spring.cloud.stream.default-binder=rabbit")
                .withBean(AcknowledgedStreamSender.class, () -> (binding, message) -> true)
                .run(ctx -> assertThat(ctx).hasNotFailed());
    }

    @Test
    void rejectsUnconfiguredDynamicDestination() {
        withCollaborators()
                .run(
                        ctx ->
                                org.assertj.core.api.Assertions.assertThatThrownBy(
                                                () ->
                                                        ctx.getBean(AcknowledgedStreamSender.class)
                                                                .sendAndAwait(
                                                                        "other",
                                                                        new org.springframework
                                                                                .messaging.support
                                                                                .GenericMessage<>(
                                                                                "data")))
                                        .isInstanceOf(IllegalArgumentException.class));
    }

    @Test
    void serializePerKeyPropertyReachesHandler() {
        withCollaborators()
                .withPropertyValues("event-outboxer.relay.stream.serialize-per-key=true")
                .run(
                        ctx ->
                                assertThat(
                                                ctx.getBean(StreamRelayEventHandler.class)
                                                        .extractLockKey(envelope()))
                                        .isEqualTo("outboxer-stream-relay:b:k"));
    }

    @Test
    void allBeansPresentByDefault() {
        withCollaborators()
                .run(
                        ctx -> {
                            assertThat(ctx).hasSingleBean(StreamPayloadEncoder.class);
                            assertThat(ctx).hasSingleBean(StreamRelayEventHandler.class);
                            assertThat(ctx).hasSingleBean(StreamOutboxPublisher.class);
                        });
    }

    @Test
    void explicitlyEnabledAdminRequiresRelayStorageAndTransaction() {
        withCollaborators()
                .withPropertyValues("event-outboxer.relay.stream.admin.enabled=true")
                .run(ctx -> assertThat(ctx).hasFailed());
    }

    @Test
    void adminDoesNotAssumeACustomPublisherParticipatesInTheTransaction() {
        withAdminCollaborators()
                .withPropertyValues("event-outboxer.relay.stream.admin.enabled=true")
                .withBean(StreamOutboxPublisher.class, () -> mock(StreamOutboxPublisher.class))
                .run(
                        ctx -> {
                            assertThat(ctx).hasFailed();
                            assertThat(ctx.getStartupFailure())
                                    .hasStackTraceContaining("StreamOutboxPublisher");
                        });
    }

    @ParameterizedTest
    @ValueSource(strings = {"outboxer_eventId", "outboxer_originalEventId"})
    void adminRejectsAKeyHeaderShadowingCopyMetadata(String header) {
        withAdminCollaborators()
                .withPropertyValues(
                        "event-outboxer.relay.stream.admin.enabled=true",
                        "event-outboxer.relay.stream.message-key-header=" + header)
                .run(
                        ctx -> {
                            assertThat(ctx).hasFailed();
                            assertThat(ctx.getStartupFailure())
                                    .hasStackTraceContaining("message-key-header");
                        });
    }

    @Test
    void bulkIsOptInAndRequiresTheJobStore() {
        withAdminCollaborators()
                .withPropertyValues("event-outboxer.relay.stream.admin.enabled=true")
                .run(ctx -> assertThat(ctx).doesNotHaveBean(RelayJobs.class));
        withAdminCollaborators()
                .withPropertyValues("event-outboxer.relay.stream.bulk.enabled=true")
                .run(ctx -> assertThat(ctx).hasFailed());
    }

    @Test
    void bulkAdminUsesConfiguredRatesAndRejectsDisallowedBindings() {
        var storage = mock(RelayJobStore.class);
        var tx =
                new RelayJobStore.Transaction() {
                    public <T> T execute(Supplier<T> action) {
                        return action.get();
                    }
                };
        var enabled =
                withAdminCollaborators()
                        .withPropertyValues(
                                "event-outboxer.relay.stream.admin.enabled=true",
                                "event-outboxer.relay.stream.bulk.enabled=true",
                                "event-outboxer.publish-only=true")
                        .withBean(RelayJobStore.class, () -> storage)
                        .withBean(RelayJobStore.Transaction.class, () -> tx);
        enabled.run(
                ctx -> {
                    assertThat(ctx).hasSingleBean(RelayJobs.class);
                    var jobs = ctx.getBean(RelayJobs.class);
                    assertThat(jobs.defaultRate()).isEqualTo(50);
                    assertThat(jobs.maxRate()).isEqualTo(500);
                    var removed = archivedBinding("other");
                    var unknownId = UUID.randomUUID();
                    when(storage.job(unknownId)).thenThrow(new java.util.NoSuchElementException());
                    assertThatThrownBy(() -> jobs.prepare(removed, unknownId))
                            .isInstanceOf(RelayAdmin.Conflict.class);
                    var priorId = UUID.randomUUID();
                    var prior = mock(RelayJobs.Job.class);
                    when(prior.filter()).thenReturn(removed);
                    when(storage.job(priorId)).thenReturn(prior);
                    assertThat(jobs.prepare(removed, priorId)).isSameAs(prior);
                    assertThatThrownBy(() -> jobs.prepare(archivedBinding("other-v2"), priorId))
                            .isInstanceOf(RelayAdmin.Conflict.class);
                    assertThatThrownBy(
                                    () ->
                                            jobs.command(
                                                    UUID.randomUUID(),
                                                    1,
                                                    RelayJobs.Action.START,
                                                    501))
                            .isInstanceOf(IllegalArgumentException.class);
                });
        enabled.withPropertyValues(
                        "event-outboxer.relay.stream.bulk.default-rate=5",
                        "event-outboxer.relay.stream.bulk.max-rate=10")
                .run(
                        ctx -> {
                            var jobs = ctx.getBean(RelayJobs.class);
                            assertThat(jobs.defaultRate()).isEqualTo(5);
                            assertThat(jobs.maxRate()).isEqualTo(10);
                        });
        enabled.withPropertyValues("event-outboxer.relay.stream.bulk.max-rate=49")
                .run(ctx -> assertThat(ctx).hasFailed());
    }

    @Test
    void adminDoesNotStartWithoutOptIn() {
        withAdminCollaborators().run(ctx -> assertThat(ctx).doesNotHaveBean(RelayAdmin.class));
    }

    @Test
    void adminUsesTheBuiltInSendersBindingPolicy() {
        withAdminCollaborators()
                .withPropertyValues("event-outboxer.relay.stream.admin.enabled=true")
                .run(
                        ctx -> {
                            RelayAdmin admin = ctx.getBean(RelayAdmin.class);
                            assertThat(admin.search(archivedBinding("b"), 50, null).route())
                                    .isEqualTo(RelayAdmin.Route.ALLOWED);
                            assertThat(admin.search(archivedBinding("other"), 50, null).route())
                                    .isEqualTo(RelayAdmin.Route.DISALLOWED);
                            assertThatThrownBy(
                                            () ->
                                                    admin.republish(
                                                            archivedBinding("other"),
                                                            List.of(
                                                                    new RelayAdmin.Selection(
                                                                            UUID.randomUUID(),
                                                                            Instant.parse(
                                                                                    "2026-12-15T10:30:00Z"))),
                                                            UUID.randomUUID()))
                                    .isInstanceOf(RelayAdmin.Conflict.class);
                        });
    }

    @Test
    void customSenderPolicyIsUnverifiedEvenWhenAnAllowlistIsConfigured() {
        withAdminCollaborators()
                .withPropertyValues("event-outboxer.relay.stream.admin.enabled=true")
                .withBean(AcknowledgedStreamSender.class, () -> (binding, message) -> true)
                .run(
                        ctx -> {
                            RelayAdmin admin = ctx.getBean(RelayAdmin.class);
                            assertThat(admin.search(archivedBinding("b"), 50, null).route())
                                    .isEqualTo(RelayAdmin.Route.UNVERIFIED);
                        });
    }

    @Test
    void removedPerKeyOrderingPropertyDoesNotEnableSerialization() {
        withCollaborators()
                .withPropertyValues("event-outboxer.relay.stream.per-key-ordering=true")
                .run(
                        ctx ->
                                assertThat(
                                                ctx.getBean(StreamRelayEventHandler.class)
                                                        .extractLockKey(envelope()))
                                        .isNull());
    }

    @Test
    void killSwitchDisablesEverything() {
        withCollaborators()
                .withPropertyValues("event-outboxer.relay.stream.enabled=false")
                .run(
                        ctx -> {
                            assertThat(ctx).doesNotHaveBean(StreamPayloadEncoder.class);
                            assertThat(ctx).doesNotHaveBean(StreamRelayEventHandler.class);
                            assertThat(ctx).doesNotHaveBean(StreamOutboxPublisher.class);
                        });
    }

    @Test
    void backsOffWithoutStreamBridgeOnClasspath() {
        runner.withClassLoader(new FilteredClassLoader(StreamBridge.class))
                .withBean(OutboxEventPublisher.class, () -> mock(OutboxEventPublisher.class))
                .run(
                        ctx -> {
                            assertThat(ctx).doesNotHaveBean(StreamPayloadEncoder.class);
                            assertThat(ctx).doesNotHaveBean(StreamOutboxPublisher.class);
                        });
    }

    @Test
    void noStreamBridgeBeanMeansNoHandler() {
        runner.withBean(OutboxEventPublisher.class, () -> mock(OutboxEventPublisher.class))
                .run(
                        ctx -> {
                            assertThat(ctx).doesNotHaveBean(StreamRelayEventHandler.class);
                            assertThat(ctx).hasSingleBean(StreamOutboxPublisher.class);
                        });
    }

    @Test
    void noOutboxEventPublisherBeanMeansNoFacade() {
        runner.withBean(StreamBridge.class, () -> mock(StreamBridge.class))
                .run(
                        ctx -> {
                            assertThat(ctx).doesNotHaveBean(StreamOutboxPublisher.class);
                            assertThat(ctx).hasSingleBean(StreamRelayEventHandler.class);
                        });
    }

    @Test
    void userDefinedBeansWin() {
        StreamPayloadEncoder customEncoder = payload -> SerializedPayload.ofText("custom");
        StreamOutboxPublisher customPublisher = mock(StreamOutboxPublisher.class);

        withCollaborators()
                .withBean("myEncoder", StreamPayloadEncoder.class, () -> customEncoder)
                .withBean("myPublisher", StreamOutboxPublisher.class, () -> customPublisher)
                .run(
                        ctx -> {
                            assertThat(ctx.getBean(StreamPayloadEncoder.class))
                                    .isSameAs(customEncoder);
                            assertThat(ctx.getBean(StreamOutboxPublisher.class))
                                    .isSameAs(customPublisher);
                        });
    }

    @Test
    void outboxObjectMapperQualifiedBeanIsPreferredOverPrimary() {
        ObjectMapper upperCamel =
                new ObjectMapper()
                        .setPropertyNamingStrategy(PropertyNamingStrategies.UPPER_CAMEL_CASE);

        withCollaborators()
                .withBean("plainMapper", ObjectMapper.class, ObjectMapper::new)
                .withBean("outboxObjectMapper", ObjectMapper.class, () -> upperCamel)
                .run(
                        ctx -> {
                            String wire =
                                    ctx.getBean(StreamPayloadEncoder.class)
                                            .encode(new Payload("o-1"))
                                            .requireText();
                            assertThat(wire).contains("\"OrderId\"");
                        });
    }

    @Test
    void primaryObjectMapperIsUsedWhenNoQualifiedBeanExists() {
        ObjectMapper upperCamel =
                new ObjectMapper()
                        .setPropertyNamingStrategy(PropertyNamingStrategies.UPPER_CAMEL_CASE);

        withCollaborators()
                .withBean(ObjectMapper.class, () -> upperCamel)
                .run(
                        ctx -> {
                            String wire =
                                    ctx.getBean(StreamPayloadEncoder.class)
                                            .encode(new Payload("o-1"))
                                            .requireText();
                            assertThat(wire).contains("\"OrderId\"");
                        });
    }

    @Test
    void customKeyHeaderPropertyReachesTheHandler() {
        withCollaborators()
                .withPropertyValues("event-outboxer.relay.stream.message-key-header=myKey")
                .run(
                        ctx -> {
                            Message<?> message =
                                    deliverAndCapture(ctx.getBean(StreamRelayEventHandler.class));

                            assertThat((byte[]) message.getHeaders().get("myKey"))
                                    .isEqualTo("k".getBytes(StandardCharsets.UTF_8));
                            assertThat(message.getHeaders())
                                    .doesNotContainKey(
                                            StreamRelayEventHandler.DEFAULT_MESSAGE_KEY_HEADER);
                        });
    }

    @Test
    void blankKeyHeaderPropertyReachesTheHandler() {
        withCollaborators()
                .withPropertyValues("event-outboxer.relay.stream.message-key-header=")
                .run(
                        ctx -> {
                            Message<?> message =
                                    deliverAndCapture(ctx.getBean(StreamRelayEventHandler.class));

                            assertThat(message.getHeaders())
                                    .doesNotContainKey(
                                            StreamRelayEventHandler.DEFAULT_MESSAGE_KEY_HEADER);
                            assertThat(ctx.getBean(StreamRelayProperties.class))
                                    .extracting(StreamRelayProperties::getMessageKeyHeader)
                                    .isEqualTo("");
                        });
    }

    @Test
    void defaultContentTypePropertyBinds() {
        withCollaborators()
                .withPropertyValues(
                        "event-outboxer.relay.stream.default-content-type=application/xml")
                .run(
                        ctx ->
                                assertThat(
                                                ctx.getBean(StreamRelayProperties.class)
                                                        .getDefaultContentType())
                                        .isEqualTo("application/xml"));
    }
}
