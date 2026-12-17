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
import static org.awaitility.Awaitility.await;

import io.github.bams22.outboxer.spi.RelayAdmin;
import io.github.bams22.outboxer.spi.RelayJobStore;
import io.github.bams22.outboxer.spi.RelayJobs;
import io.github.bams22.outboxer.spi.RelayJobs.Action;
import io.github.bams22.outboxer.spi.RelayJobs.Status;
import java.time.Duration;
import java.time.Instant;
import java.util.UUID;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ConcurrentLinkedQueue;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.stream.IntStream;
import org.junit.jupiter.api.Test;
import org.springframework.boot.WebApplicationType;
import org.springframework.boot.autoconfigure.EnableAutoConfiguration;
import org.springframework.boot.builder.SpringApplicationBuilder;
import org.springframework.cloud.stream.binder.test.TestChannelBinderConfiguration;
import org.springframework.context.ConfigurableApplicationContext;
import org.springframework.context.annotation.Configuration;
import org.springframework.context.annotation.Import;
import org.testcontainers.containers.PostgreSQLContainer;
import org.testcontainers.junit.jupiter.Container;
import org.testcontainers.junit.jupiter.Testcontainers;

/**
 * Two independent engines and a publish-only admin share just a database. The test sender
 * records every attempt during a broker outage, including calls that did not return an ACK.
 */
@Testcontainers
class BulkRelayClusterIT {
    @Container
    static final PostgreSQLContainer<?> DATABASE = new PostgreSQLContainer<>("postgres:15");

    private final AtomicBoolean available = new AtomicBoolean();
    private final ConcurrentLinkedQueue<UUID> attempts = new ConcurrentLinkedQueue<>();
    private final ConcurrentHashMap<UUID, UUID> confirmed = new ConcurrentHashMap<>();

    @Test
    void pauseSurvivesRestartAndRetriesKeepTheirIdsWithoutFillingTheLiveQueue() {
        var request = UUID.randomUUID();
        try (var ops = node("admin", true)) {
            var jobs = ops.getBean(RelayJobs.class);
            var admin = ops.getBean(RelayAdmin.class);
            var filter =
                    new RelayAdmin.Filter(
                            RelayAdmin.Source.ARCHIVED,
                            "orders",
                            Instant.EPOCH,
                            Instant.now().plusSeconds(120),
                            "orderPackageUuid",
                            "target",
                            false);
            RelayJobs.Job paused;
            try (var first = node("first", false);
                    var second = node("second", false)) {
                assertThat(first.getBeansOfType(RelayJobs.class)).isEmpty();
                assertThat(second.getBeansOfType(RelayJobs.class)).isEmpty();
                var publisher = ops.getBean(StreamOutboxPublisher.class);
                var tx = ops.getBean(RelayJobStore.Transaction.class);
                var messages =
                        IntStream.range(0, 40)
                                .mapToObj(
                                        i ->
                                                StreamOutboxMessage.of(
                                                        "orders",
                                                        "item-" + i,
                                                        "{\"orderPackageUuid\":\"target\"}"))
                                .toList();
                tx.execute(() -> publisher.publishAll(messages));
                await().atMost(Duration.ofSeconds(15))
                        .until(() -> admin.search(filter, 50, null).messages().size() == 40);
                jobs.prepare(filter, request);
                await().atMost(Duration.ofSeconds(8))
                        .until(() -> jobs.job(request).status() == Status.READY);
                var ready = jobs.job(request);
                assertThat(ready.selected()).isEqualTo(40);
                jobs.command(request, ready.version(), Action.START, 1);
                await().atMost(Duration.ofSeconds(8))
                        .until(() -> jobs.job(request).queued() == 2 && !attempts.isEmpty());
                paused = jobs.command(request, jobs.job(request).version(), Action.PAUSE, null);
                assertThat(paused.queued()).isEqualTo(2);
                assertThat(paused.acknowledged()).isZero();
                assertThat(attempts.size()).isBetween(1, 2);
            }
            var attempted = java.util.Set.copyOf(attempts);
            available.set(true);
            try (var replacement = node("replacement", false);
                    var peer = node("peer", false)) {
                assertThat(replacement.isActive() && peer.isActive()).isTrue();
                assertThat(jobs.job(request).status()).isEqualTo(Status.PAUSED);
                assertThat(confirmed).isEmpty();
                var adjusted = jobs.command(request, paused.version(), Action.RATE, 50);
                jobs.command(request, adjusted.version(), Action.RESUME, null);
                await().atMost(Duration.ofSeconds(15))
                        .until(() -> jobs.job(request).status() == Status.COMPLETED);
                var completed = jobs.job(request);
                assertThat(completed.queued()).isEqualTo(40);
                assertThat(completed.acknowledged()).isEqualTo(40);
                assertThat(confirmed).hasSize(40);
                assertThat(confirmed.values()).containsAll(attempted).doesNotHaveDuplicates();
                assertThat(jobs.items(request, 50, null, null))
                        .allSatisfy(
                                item ->
                                        assertThat(confirmed.get(item.sourceId()))
                                                .isEqualTo(item.eventId()));
            }
        }
    }

    private ConfigurableApplicationContext node(String id, boolean admin) {
        AcknowledgedStreamSender sender =
                (binding, message) -> {
                    var original =
                            message.getHeaders().get("outboxer_originalEventId", String.class);
                    if (original == null) return true;
                    UUID eventId =
                            UUID.fromString(
                                    message.getHeaders().get("outboxer_eventId", String.class));
                    attempts.add(eventId);
                    if (!available.get()) return false;
                    confirmed.put(UUID.fromString(original), eventId);
                    return true;
                };
        return new SpringApplicationBuilder(App.class)
                .web(WebApplicationType.NONE)
                .initializers(
                        ctx -> ctx.getBeanFactory().registerSingleton("relayTestSender", sender))
                .run(
                        "--spring.datasource.url=" + DATABASE.getJdbcUrl(),
                        "--spring.datasource.username=" + DATABASE.getUsername(),
                        "--spring.datasource.password=" + DATABASE.getPassword(),
                        "--spring.flyway.enabled=false",
                        "--spring.main.banner-mode=off",
                        "--event-outboxer.storage.type=postgres",
                        "--event-outboxer.storage.archive-enabled=true",
                        "--event-outboxer.worker.id=" + id,
                        "--event-outboxer.publish-only=" + admin,
                        "--event-outboxer.relay.stream.admin.enabled=" + admin,
                        "--event-outboxer.relay.stream.bulk.enabled=true",
                        "--event-outboxer.event-types.defaults.poll-min-interval=20ms",
                        "--event-outboxer.event-types.defaults.poll-max-interval=50ms",
                        "--event-outboxer.event-types.defaults.failure.strategy=fixed",
                        "--event-outboxer.event-types.defaults.failure.fixed-delay=300ms");
    }

    @Configuration(proxyBeanMethods = false)
    @EnableAutoConfiguration
    @Import(TestChannelBinderConfiguration.class)
    static class App {}
}
