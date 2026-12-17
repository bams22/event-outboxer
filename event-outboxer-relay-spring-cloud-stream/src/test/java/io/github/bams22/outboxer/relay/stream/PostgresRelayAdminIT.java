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

import static java.nio.charset.StandardCharsets.UTF_8;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.awaitility.Awaitility.await;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.PropertyNamingStrategies;
import com.zaxxer.hikari.HikariDataSource;
import io.github.bams22.outboxer.api.publish.PublishOptions;
import io.github.bams22.outboxer.serializer.jackson.JacksonEventSerializer;
import io.github.bams22.outboxer.spi.EventStore;
import io.github.bams22.outboxer.spi.OutboxAdmin;
import io.github.bams22.outboxer.spi.RelayAdmin;
import io.github.bams22.outboxer.spi.RelayJobStore;
import io.github.bams22.outboxer.spi.RelayJobs;
import io.github.bams22.outboxer.spi.RelayTransaction;
import io.github.bams22.outboxer.spring.OutboxDataSource;
import io.github.bams22.outboxer.spring.serializer.OutboxSerializers;
import java.time.Duration;
import java.time.Instant;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import java.util.concurrent.Executors;
import javax.sql.DataSource;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.SpringBootConfiguration;
import org.springframework.boot.autoconfigure.EnableAutoConfiguration;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.cloud.stream.binder.test.OutputDestination;
import org.springframework.cloud.stream.binder.test.TestChannelBinderConfiguration;
import org.springframework.cloud.stream.function.StreamBridge;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Import;
import org.springframework.context.annotation.Primary;
import org.springframework.jdbc.datasource.DriverManagerDataSource;
import org.springframework.jdbc.support.JdbcTransactionManager;
import org.springframework.test.annotation.DirtiesContext;
import org.springframework.transaction.support.TransactionTemplate;
import org.testcontainers.containers.PostgreSQLContainer;
import org.testcontainers.junit.jupiter.Container;
import org.testcontainers.junit.jupiter.Testcontainers;

/**
 * Two data sources, a real PostgreSQL outbox and the synchronous Stream test binder.
 */
@Testcontainers
@SpringBootTest(
        classes = PostgresRelayAdminIT.App.class,
        properties = {
            "spring.flyway.enabled=false",
            "event-outboxer.storage.type=postgres",
            "event-outboxer.storage.archive-enabled=true",
            "event-outboxer.relay.stream.admin.enabled=true",
            "event-outboxer.relay.stream.bulk.enabled=true",
            "event-outboxer.event-types.defaults.poll-min-interval=20ms",
            "event-outboxer.event-types.defaults.poll-max-interval=50ms"
        })
@Import(TestChannelBinderConfiguration.class)
@DirtiesContext
class PostgresRelayAdminIT {
    @Container
    static final PostgreSQLContainer<?> DATABASE = new PostgreSQLContainer<>("postgres:15");

    private static final String BINDING = "orders-out-0";
    private static final String BODY =
            """
            {"order": {"packageUuid": "parcel-7"}, "large": 9007199254740993}
            """;

    @Autowired StreamOutboxPublisher publisher;
    @Autowired OutboxAdmin archive;
    @Autowired EventStore store;
    @Autowired OutputDestination output;
    @Autowired RelayAdmin admin;

    @Test
    void receiptLookupCanObserveAConcurrentCommitEvenOnARepeatableReadPool(
            @Autowired RelayTransaction transaction) {
        transaction.execute(
                () -> {
                    var connection =
                            org.springframework.jdbc.datasource.DataSourceUtils.getConnection(
                                    dataSource);
                    try {
                        assertThat(connection.getTransactionIsolation())
                                .isEqualTo(java.sql.Connection.TRANSACTION_READ_COMMITTED);
                    } catch (java.sql.SQLException e) {
                        throw new AssertionError(e);
                    } finally {
                        org.springframework.jdbc.datasource.DataSourceUtils.releaseConnection(
                                connection, dataSource);
                    }
                    return List.of();
                });
    }

    @Autowired @OutboxDataSource DataSource dataSource;

    @Test
    void bulkConfirmationUsesTheOutboxDatabaseAndPreservesWireIdentity(
            @Autowired RelayJobs jobs, @Autowired RelayJobStore.Transaction transactions) {
        String binding = "bulk-orders";
        var source =
                transactions.execute(
                        () ->
                                publisher.publish(
                                        StreamOutboxMessage.builder()
                                                .binding(binding)
                                                .key("key")
                                                .payload(BODY)
                                                .headers(Map.of("x-user", "tenant"))
                                                .contentType("application/json")
                                                .build()));
        assertThat(output.receive(5000, binding)).isNotNull();
        await().atMost(Duration.ofSeconds(10))
                .until(() -> archive.findInArchive(source).isPresent());
        var filter =
                new RelayAdmin.Filter(
                        RelayAdmin.Source.ARCHIVED,
                        binding,
                        Instant.EPOCH,
                        Instant.now().plusSeconds(120),
                        "order.packageUuid",
                        "parcel-7",
                        false);
        var id = UUID.randomUUID();
        jobs.prepare(filter, id);
        await().atMost(Duration.ofSeconds(8))
                .until(() -> jobs.job(id).status() == RelayJobs.Status.READY);
        var ready = jobs.prepare(filter, id);
        assertThat(ready.selected()).isOne();
        assertThat(ready.queued()).isZero();
        assertThat(output.receive(150, binding)).isNull();
        jobs.command(id, ready.version(), RelayJobs.Action.START, 50);
        assertThatThrownBy(() -> jobs.command(id, ready.version(), RelayJobs.Action.START, 50))
                .isInstanceOf(RelayAdmin.Conflict.class);
        var delivered = output.receive(7000, binding);
        assertThat(delivered).isNotNull();
        await().atMost(Duration.ofSeconds(8))
                .until(() -> jobs.job(id).status() == RelayJobs.Status.COMPLETED);
        var item = jobs.items(id, 2, null, null).getFirst();
        assertThat(item.status()).isEqualTo(RelayJobs.ItemStatus.ACKNOWLEDGED);
        assertThat(item.sourceId()).isEqualTo(source);
        assertThat(item.eventId()).isNotNull().isNotEqualTo(source);
        assertThat(delivered.getHeaders())
                .containsEntry("outboxer_eventId", item.eventId().toString())
                .containsEntry("outboxer_originalEventId", source.toString())
                .containsEntry("x-user", "tenant");
        assertThat(new String(delivered.getPayload(), UTF_8)).isEqualTo(BODY);
        await().atMost(Duration.ofSeconds(5))
                .until(() -> archive.findInArchive(item.eventId()).isPresent());
        assertThat(admin.search(filter, 10, null).messages())
                .extracting(RelayAdmin.Row::id)
                .containsExactlyInAnyOrder(source, item.eventId());
        assertThat(archive.replayFromArchive(item.eventId()))
                .isNotEqualTo(OutboxAdmin.ReplayOutcome.REPLAYED);
        var second = jobs.prepare(filter, UUID.randomUUID());
        await().atMost(Duration.ofSeconds(8))
                .until(() -> jobs.job(second.id()).status() == RelayJobs.Status.READY);
        assertThat(jobs.job(second.id()).selected()).isOne();
        assertThat(jobs.job(second.id()).excluded()).isOne();
        assertThat(
                        jobs.command(
                                        second.id(),
                                        jobs.job(second.id()).version(),
                                        RelayJobs.Action.CANCEL,
                                        null)
                                .status())
                .isEqualTo(RelayJobs.Status.CANCELLED);
    }

    @Test
    void customDataSourceKeepsTheReceiptAndEveryCopyAtomic() throws Exception {
        var transaction = new TransactionTemplate(new JdbcTransactionManager(dataSource));
        transaction.setIsolationLevel(TransactionTemplate.ISOLATION_READ_COMMITTED);
        var source =
                transaction.execute(
                        tx ->
                                publisher.publish(
                                        StreamOutboxMessage.builder()
                                                .binding(BINDING)
                                                .payload(BODY)
                                                .key("key")
                                                .contentType("application/json")
                                                .headers(Map.of("x-tenant", "shop"))
                                                .options(
                                                        PublishOptions.builder()
                                                                .coalescingKey("same")
                                                                .build())
                                                .build()));
        var delivered = output.receive(5000, BINDING);
        assertThat(delivered).isNotNull();
        assertThat(delivered.getHeaders().get("outboxer_eventId")).isEqualTo(source.toString());
        await().atMost(Duration.ofSeconds(10))
                .until(() -> archive.findInArchive(source).isPresent());
        var original = archive.findInArchive(source).orElseThrow();
        Instant at = original.archivedAt();
        var filter =
                new RelayAdmin.Filter(
                        RelayAdmin.Source.ARCHIVED,
                        BINDING,
                        at,
                        at.plusSeconds(60),
                        "order.packageUuid",
                        "parcel-7",
                        false);
        var page = admin.search(filter, 50, null);
        assertThat(page.messages()).extracting(RelayAdmin.Row::id).containsExactly(source);
        var selection = List.of(new RelayAdmin.Selection(source, at));
        var requestId = UUID.randomUUID();
        UUID rolledBack =
                transaction.execute(
                        tx -> {
                            var copy = admin.republish(filter, selection, requestId).getFirst();
                            assertThat(store.findById(copy.eventId())).isPresent();
                            tx.setRollbackOnly();
                            return copy.eventId();
                        });
        assertThat(store.findById(rolledBack)).isEmpty();
        assertThat(archive.findInArchive(rolledBack)).isEmpty();

        try (var executor = Executors.newVirtualThreadPerTaskExecutor()) {
            var first = executor.submit(() -> admin.republish(filter, selection, requestId));
            var retry = executor.submit(() -> admin.republish(filter, selection, requestId));
            var receipt = first.get(10, java.util.concurrent.TimeUnit.SECONDS);
            assertThat(retry.get(10, java.util.concurrent.TimeUnit.SECONDS)).isEqualTo(receipt);
            var copy = receipt.getFirst();
            assertThat(copy.sourceId()).isEqualTo(source);
            assertThat(copy.eventId()).isNotIn(source, rolledBack);
            var message = output.receive(5000, BINDING);
            assertThat(message).isNotNull();
            assertThat(message.getHeaders().get("outboxer_eventId"))
                    .isEqualTo(copy.eventId().toString());
            assertThat(message.getHeaders().get("outboxer_originalEventId"))
                    .isEqualTo(source.toString());
            assertThat(message.getHeaders().get("x-tenant")).isEqualTo("shop");
            assertThat(new String(message.getPayload(), UTF_8)).isEqualTo(BODY);
            await().atMost(Duration.ofSeconds(10))
                    .until(() -> archive.findInArchive(copy.eventId()).isPresent());
            assertThat(archive.findInArchive(copy.eventId()).orElseThrow().dedupKey()).isNull();
            assertThat(archive.findInArchive(source)).contains(original);
            assertThat(admin.republish(filter, selection, requestId)).isEqualTo(receipt);
            assertThatThrownBy(
                            () ->
                                    admin.republish(
                                            filter,
                                            List.of(
                                                    new RelayAdmin.Selection(
                                                            source, at.plusMillis(1))),
                                            requestId))
                    .isInstanceOf(RelayAdmin.Conflict.class);
            assertThat(admin.search(filter, 50, null).messages())
                    .extracting(RelayAdmin.Row::id)
                    .containsExactlyInAnyOrder(source, copy.eventId());
            assertThat(output.receive(200, BINDING)).isNull();
        }
    }

    @SpringBootConfiguration
    @EnableAutoConfiguration
    static class App {
        @Bean
        OutboxSerializers resolvedEngineSerializers() {
            // This writer is not a standalone EventSerializer bean. Relay search must use the
            // same snake_case envelope fields as the engine, including text_payload.
            var mapper =
                    new ObjectMapper()
                            .setPropertyNamingStrategy(PropertyNamingStrategies.SNAKE_CASE);
            return new OutboxSerializers(new JacksonEventSerializer(mapper), Map.of(), List.of());
        }

        @Bean
        @Primary
        DataSource unrelatedApplicationDatabase() {
            // Any accidental interaction with the primary data source fails.
            return new DriverManagerDataSource();
        }

        @Bean
        @OutboxDataSource
        HikariDataSource outboxDataSource() {
            var outbox = new HikariDataSource();
            outbox.setJdbcUrl(DATABASE.getJdbcUrl());
            outbox.setTransactionIsolation("TRANSACTION_REPEATABLE_READ");
            outbox.setUsername(DATABASE.getUsername());
            outbox.setPassword(DATABASE.getPassword());
            return outbox;
        }

        @Bean
        AcknowledgedStreamSender sender(StreamBridge bridge) {
            return bridge::send;
        }
    }
}
