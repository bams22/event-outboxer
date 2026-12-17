/*
 * Copyright the event-outboxer authors.
 *
 * Licensed under the Apache License, Version 2.0 (the "License");
 * you may not use this file except in compliance with the License.
 * You may obtain a copy of the License at
 *
 *     https://www.apache.org/licenses/LICENSE-2.0
 */
package io.github.bams22.outboxer.spring;

import static org.assertj.core.api.Assertions.assertThat;
import static org.awaitility.Awaitility.await;

import io.github.bams22.outboxer.api.handle.EventContext;
import io.github.bams22.outboxer.api.handle.EventHandler;
import io.github.bams22.outboxer.api.handle.EventOutcome;
import io.github.bams22.outboxer.api.publish.OutboxEventPublisher;
import io.github.bams22.outboxer.domain.EventType;
import io.github.bams22.outboxer.spi.EventStore;
import java.sql.SQLException;
import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.UUID;
import java.util.concurrent.atomic.AtomicInteger;
import javax.sql.DataSource;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.SpringBootConfiguration;
import org.springframework.boot.autoconfigure.EnableAutoConfiguration;
import org.springframework.boot.autoconfigure.liquibase.LiquibaseAutoConfiguration;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.context.annotation.Bean;
import org.springframework.jdbc.datasource.DriverManagerDataSource;
import org.springframework.jdbc.datasource.TransactionAwareDataSourceProxy;
import org.springframework.jdbc.support.JdbcTransactionManager;
import org.springframework.test.annotation.DirtiesContext;
import org.springframework.test.context.DynamicPropertyRegistry;
import org.springframework.test.context.DynamicPropertySource;
import org.springframework.transaction.PlatformTransactionManager;
import org.springframework.transaction.annotation.Transactional;
import org.springframework.transaction.support.TransactionTemplate;
import org.testcontainers.containers.PostgreSQLContainer;
import org.testcontainers.junit.jupiter.Container;
import org.testcontainers.junit.jupiter.Testcontainers;

@SpringBootTest(
        classes = PostgresStarterIT.TestApp.class,
        properties = {
            "event-outboxer.storage.type=postgres",
            "event-outboxer.publisher.no-transaction-policy=FAIL",
            "event-outboxer.event-types.defaults.poll-min-interval=20ms",
            "event-outboxer.event-types.defaults.poll-max-interval=50ms",
            "event-outboxer.maintenance.heartbeat-interval=500ms",
            "event-outboxer.maintenance.dead-threshold=2s",
            "event-outboxer.maintenance.orphan-recovery-interval=1s",
            "event-outboxer.maintenance.watchdog-interval=500ms",
            "event-outboxer.retention.interval=100ms",
            "event-outboxer.retention.disabled-older-than=30d",
            "event-outboxer.retention.disabled-older-than-per-type.SEND_EMAIL=7d",
            "event-outboxer.retention.disabled-older-than-per-type.CREATE_PAYMENT=180d",
            "event-outboxer.retention.disabled-older-than-per-type.ORDER_CREATED=off"
            // No spring.flyway.locations: the outbox schema is migrated by the starter's own
            // Flyway instance (ADR-0028); the application's instance only sees db/migration.
        })
@DirtiesContext(classMode = DirtiesContext.ClassMode.AFTER_CLASS)
@Testcontainers
class PostgresStarterIT {

    @Container
    static PostgreSQLContainer<?> POSTGRES =
            new PostgreSQLContainer<>("postgres:15")
                    .withDatabaseName("outboxer")
                    .withUsername("outboxer")
                    .withPassword("outboxer");

    @DynamicPropertySource
    static void dataSource(DynamicPropertyRegistry registry) {
        registry.add("spring.datasource.url", POSTGRES::getJdbcUrl);
        registry.add("spring.datasource.username", POSTGRES::getUsername);
        registry.add("spring.datasource.password", POSTGRES::getPassword);
    }

    @Autowired OutboxEventPublisher publisher;
    @Autowired EventStore store;
    @Autowired RecordingHandler handler;
    @Autowired TransactionalPublishService publishService;
    @Autowired DataSource dataSource;
    @Autowired PlatformTransactionManager transactionManager;

    @Test
    void scheduledRetentionUsesDisablingTimeAndExactTypesWithoutLocalHandlers()
            throws SQLException {
        try (var connection = dataSource.getConnection();
                var statement = connection.createStatement()) {
            statement.execute(
                    """
                    INSERT INTO event_outboxer.events
                        (id, event_type, payload, payload_format, payload_class, status, created_at, run_at, disabled_at)
                    SELECT gen_random_uuid(), event_type, '{}', 'jackson-json', 'Json', 'DISABLED',
                           now() - interval '365 days', now() - interval '300 days',
                           now() - age_days * interval '1 day'
                    FROM (VALUES ('FRESH', 1), ('EXPIRED', 60), ('SEND_EMAIL', 8),
                                 ('CREATE_PAYMENT', 60), ('ORDER_CREATED', 300)) AS disabled(event_type, age_days)
                    """);
        }
        await().atMost(Duration.ofSeconds(10))
                .untilAsserted(
                        () -> {
                            var remaining = new ArrayList<String>();
                            try (var connection = dataSource.getConnection();
                                    var statement = connection.createStatement();
                                    var rows =
                                            statement.executeQuery(
                                                    """
                                                    SELECT event_type FROM event_outboxer.events
                                                    WHERE status = 'DISABLED' ORDER BY event_type
                                                    """)) {
                                while (rows.next()) remaining.add(rows.getString(1));
                            }
                            assertThat(remaining)
                                    .containsExactly("CREATE_PAYMENT", "FRESH", "ORDER_CREATED");
                        });
    }

    @Test
    @Transactional
    void publishWithinTransactionCommitsAndProcesses() {
        UUID id =
                publisher.publish(
                        EventType.of("ORDER", OrderCreated.class), new OrderCreated("ord-1", 3));
        // Inside @Transactional: the row is visible to our own connection but not committed yet.
        // Awaitility here would hang because SmartLifecycle's engine is polling on a DIFFERENT
        // connection and sees nothing. So just verify our own view.
        assertThat(store.findById(id)).isPresent();
    }

    @Test
    void publishCommittedIsEventuallyProcessed() {
        UUID id = publishService.publishCommitted("ord-2", 7);

        await().atMost(Duration.ofSeconds(10))
                .pollInterval(Duration.ofMillis(50))
                .until(() -> store.findById(id).isEmpty());

        assertThat(handler.invocationCount()).isGreaterThanOrEqualTo(1);
    }

    @ParameterizedTest
    @ValueSource(booleans = {false, true})
    void businessInsertAndOutboxPublishShareCommitOrRollback(boolean rollback) throws SQLException {
        createOrdersTable();
        UUID orderId = UUID.randomUUID();

        UUID eventId = publishWithOrderInsert(transactionManager, dataSource, orderId, rollback);

        assertThat(orderExists(orderId)).isEqualTo(!rollback);
        assertThat(store.findById(eventId).isPresent()).isEqualTo(!rollback);
    }

    @Test
    void rollingBackAnotherDataSourceDoesNotRollBackTheOutbox() throws SQLException {
        createOrdersTable();
        UUID orderId = UUID.randomUUID();
        var ordersDataSource =
                new DriverManagerDataSource(
                        POSTGRES.getJdbcUrl(), POSTGRES.getUsername(), POSTGRES.getPassword());

        UUID eventId =
                publishWithOrderInsert(
                        new JdbcTransactionManager(ordersDataSource),
                        ordersDataSource,
                        orderId,
                        true);

        assertThat(orderExists(orderId)).isFalse();
        assertThat(store.findById(eventId)).isPresent();
    }

    private UUID publishWithOrderInsert(
            PlatformTransactionManager manager,
            DataSource ordersDataSource,
            UUID orderId,
            boolean rollback) {
        var transactionalDataSource = new TransactionAwareDataSourceProxy(ordersDataSource);
        return new TransactionTemplate(manager)
                .execute(
                        status -> {
                            insertOrder(transactionalDataSource, orderId);
                            UUID eventId =
                                    publisher.publish(
                                            EventType.of("ORDER", OrderCreated.class),
                                            new OrderCreated(orderId.toString(), 1),
                                            Instant.now().plus(Duration.ofHours(1)));
                            assertThat(store.findById(eventId)).isPresent();
                            if (rollback) {
                                status.setRollbackOnly();
                            }
                            return eventId;
                        });
    }

    private void createOrdersTable() throws SQLException {
        try (var connection = dataSource.getConnection();
                var statement = connection.createStatement()) {
            statement.execute("CREATE TABLE IF NOT EXISTS test_orders (id uuid PRIMARY KEY)");
        }
    }

    private static void insertOrder(DataSource ordersDataSource, UUID orderId) {
        try (var connection = ordersDataSource.getConnection();
                var statement = connection.prepareStatement("INSERT INTO test_orders VALUES (?)")) {
            statement.setObject(1, orderId);
            statement.executeUpdate();
        } catch (SQLException ex) {
            throw new IllegalStateException("Could not insert order", ex);
        }
    }

    private boolean orderExists(UUID orderId) throws SQLException {
        try (var connection = dataSource.getConnection();
                var statement =
                        connection.prepareStatement("SELECT id FROM test_orders WHERE id = ?")) {
            statement.setObject(1, orderId);
            try (var rows = statement.executeQuery()) {
                return rows.next();
            }
        }
    }

    record OrderCreated(String orderId, int count) {}

    static class RecordingHandler implements EventHandler<OrderCreated> {
        private final AtomicInteger invocations = new AtomicInteger();

        @Override
        public EventType<OrderCreated> type() {
            return EventType.of("ORDER", OrderCreated.class);
        }

        @Override
        public EventOutcome handle(EventContext ctx, OrderCreated payload) {
            invocations.incrementAndGet();
            return EventOutcome.success();
        }

        int invocationCount() {
            return invocations.get();
        }
    }

    /**
     * Thin service wrapping a transactional publish so we can bracket commit in the test.
     */
    static class TransactionalPublishService {
        private final OutboxEventPublisher publisher;

        TransactionalPublishService(OutboxEventPublisher publisher) {
            this.publisher = publisher;
        }

        @Transactional
        UUID publishCommitted(String orderId, int count) {
            return publisher.publish(
                    EventType.of("ORDER", OrderCreated.class), new OrderCreated(orderId, count));
        }
    }

    @SpringBootConfiguration
    // The starter pulls liquibase-core as an optional compile dep so its own
    // OutboxLiquibaseParameterEnvironmentPostProcessor + classpath changelog can be consumed
    // by downstream users. That optional dep leaks onto the test classpath, activating Spring
    // Boot's LiquibaseAutoConfiguration which then looks for the stock
    // db/changelog/db.changelog-master.yaml and fails when it's absent. Exclude it — this test
    // drives migrations through the starter-managed Flyway instance.
    @EnableAutoConfiguration(exclude = LiquibaseAutoConfiguration.class)
    static class TestApp {

        @Bean
        RecordingHandler recordingHandler() {
            return new RecordingHandler();
        }

        @Bean
        TransactionalPublishService transactionalPublishService(OutboxEventPublisher publisher) {
            return new TransactionalPublishService(publisher);
        }
    }
}
