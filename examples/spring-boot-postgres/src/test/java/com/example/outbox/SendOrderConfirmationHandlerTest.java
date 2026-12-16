/*
 * Copyright the event-outboxer authors.
 *
 * Licensed under the Apache License, Version 2.0 (the "License");
 * you may not use this file except in compliance with the License.
 * You may obtain a copy of the License at
 *
 *     https://www.apache.org/licenses/LICENSE-2.0
 */
package com.example.outbox;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.awaitility.Awaitility.await;

import io.github.bams22.outboxer.api.handle.EventContext;
import io.github.bams22.outboxer.api.handle.EventOutcome;
import io.github.bams22.outboxer.api.observer.EventPublishedInfo;
import io.github.bams22.outboxer.api.observer.EventSkippedInfo;
import io.github.bams22.outboxer.api.observer.OutboxListener;
import io.github.bams22.outboxer.domain.WorkerId;
import io.github.bams22.outboxer.spi.OutboxAdmin;
import java.nio.charset.StandardCharsets;
import java.sql.SQLException;
import java.time.Duration;
import java.time.Instant;
import java.util.Map;
import java.util.UUID;
import java.util.concurrent.Executors;
import java.util.concurrent.LinkedBlockingQueue;
import java.util.concurrent.TimeUnit;
import javax.sql.DataSource;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.boot.test.context.TestConfiguration;
import org.springframework.boot.testcontainers.service.connection.ServiceConnection;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Import;
import org.springframework.core.io.ClassPathResource;
import org.springframework.dao.DataIntegrityViolationException;
import org.springframework.jdbc.datasource.TransactionAwareDataSourceProxy;
import org.springframework.test.annotation.DirtiesContext;
import org.springframework.transaction.support.TransactionTemplate;
import org.testcontainers.containers.PostgreSQLContainer;

@SpringBootTest(
    webEnvironment = SpringBootTest.WebEnvironment.NONE,
    properties = {
      "event-outboxer.storage.archive-enabled=true",
      "event-outboxer.event-types.defaults.poll-min-interval=20ms",
      "event-outboxer.event-types.defaults.poll-max-interval=50ms"
    })
@DirtiesContext
class SendOrderConfirmationHandlerTest {

  @TestConfiguration(proxyBeanMethods = false)
  @Import(Deliveries.class)
  static class Config {
    @Bean
    @ServiceConnection
    PostgreSQLContainer<?> postgres() {
      return new PostgreSQLContainer<>("postgres:15");
    }
  }

  static class Deliveries implements OutboxListener {
    final LinkedBlockingQueue<UUID> published = new LinkedBlockingQueue<>();
    final LinkedBlockingQueue<UUID> skipped = new LinkedBlockingQueue<>();

    @Override
    public void onEventPublished(EventPublishedInfo event) {
      published.add(event.eventId());
    }

    @Override
    public void onEventSkipped(EventSkippedInfo event) {
      skipped.add(event.eventId());
    }
  }

  @Autowired private OrderService service;
  @Autowired private OrderRepository orders;
  @Autowired private SendOrderConfirmationHandler handler;
  @Autowired private DataSource dataSource;
  @Autowired private TransactionTemplate transactions;
  @Autowired private OutboxAdmin admin;
  @Autowired private Deliveries deliveries;

  @Test
  void applicationMigrationsPreserveExistingOrdersAndConfirmations() throws Exception {
    UUID eventId = UUID.randomUUID();
    var payload = payload();
    saveOrder(payload);
    handler.handle(context(eventId, "first"), payload);
    try (var conn = dataSource.getConnection(); var statement = conn.createStatement()) {
      for (String script : new String[] {"V001__orders.sql", "V002__order_confirmations.sql"}) {
        var resource = new ClassPathResource("db/migration/" + script);
        statement.execute(resource.getContentAsString(StandardCharsets.UTF_8));
      }
    }
    assertStored(eventId, payload.orderId(), 1);
  }

  @Test
  void concurrentDeliveriesCommitOneRequest() throws Exception {
    UUID eventId = UUID.randomUUID();
    var payload = payload();
    saveOrder(payload);

    // Keep the first insert uncommitted. The other handler must wait on its unique key.
    try (var executor = Executors.newVirtualThreadPerTaskExecutor()) {
      var duplicate =
          transactions.execute(
              status -> {
                assertThat(handler.handle(context(eventId, "first"), payload))
                    .isEqualTo(EventOutcome.success());
                var other =
                    executor.submit(() -> handler.handle(context(eventId, "second"), payload));
                await()
                    .pollInSameThread()
                    .atMost(Duration.ofSeconds(5))
                    .until(() -> other.isDone() || hasWaitingTransaction());
                assertThat(other.isDone()).isFalse();
                return other;
              });
      assertThat(duplicate.get(5, TimeUnit.SECONDS)).isInstanceOf(EventOutcome.Skip.class);
    }
    assertStored(eventId, payload.orderId(), 1);
  }

  @Test
  void failedBusinessInsertRollsBackTheMarkerSoRetryCanSucceed() throws SQLException {
    UUID eventId = UUID.randomUUID();
    var payload = payload();
    // The request references an order that does not exist yet.
    assertThatThrownBy(() -> handler.handle(context(eventId, "first"), payload))
        .isInstanceOf(DataIntegrityViolationException.class);
    assertStored(eventId, payload.orderId(), 0);

    saveOrder(payload);
    assertThat(handler.handle(context(eventId, "retry"), payload))
        .isEqualTo(EventOutcome.success());
    assertStored(eventId, payload.orderId(), 1);
  }

  @Test
  void replayingAnArchivedEventSkipsTheAlreadyCommittedRequest() throws Exception {
    UUID orderId = service.createOrder("customer", "customer@example.com", 1999);
    UUID eventId = deliveries.published.remove();
    await().atMost(Duration.ofSeconds(10)).until(() -> admin.findInArchive(eventId).isPresent());

    assertThat(admin.replayFromArchive(eventId)).isEqualTo(OutboxAdmin.ReplayOutcome.REPLAYED);

    assertThat(deliveries.skipped.poll(10, TimeUnit.SECONDS)).isEqualTo(eventId);
    await().atMost(Duration.ofSeconds(10)).until(() -> admin.findInArchive(eventId).isPresent());
    assertStored(eventId, orderId, 1);
  }

  private static SendOrderConfirmationPayload payload() {
    return new SendOrderConfirmationPayload(UUID.randomUUID(), "customer@example.com", 1999);
  }

  private void saveOrder(SendOrderConfirmationPayload payload) {
    orders.save(
        new Order(
            payload.orderId(), "customer", payload.email(), payload.totalCents(), Instant.now()));
  }

  private static EventContext context(UUID id, String worker) {
    Instant now = Instant.now();
    return EventContext.builder()
        .eventId(id)
        .eventType(SendOrderConfirmationPayload.EVENT_TYPE.name())
        .attempt(1)
        .createdAt(now)
        .claimedAt(now)
        .workerId(new WorkerId(worker))
        .traceContext(Map.of())
        .build();
  }

  private boolean hasWaitingTransaction() throws SQLException {
    try (var conn = new TransactionAwareDataSourceProxy(dataSource).getConnection();
        var st = conn.createStatement();
        var rows =
            st.executeQuery(
                """
                SELECT 1 FROM pg_locks
                WHERE NOT granted AND pg_backend_pid() = ANY(pg_blocking_pids(pid))
                """)) {
      return rows.next();
    }
  }

  private void assertStored(UUID eventId, UUID orderId, int count) throws SQLException {
    try (var conn = dataSource.getConnection();
        var query =
            conn.prepareStatement(
                """
                SELECT (SELECT count(*) FROM handled_confirmations WHERE event_id = ?),
                       (SELECT count(*) FROM confirmation_requests WHERE order_id = ?)
                """)) {
      query.setObject(1, eventId);
      query.setObject(2, orderId);
      try (var rows = query.executeQuery()) {
        rows.next();
        assertThat(rows.getInt(1)).as("event markers").isEqualTo(count);
        assertThat(rows.getInt(2)).as("confirmation requests").isEqualTo(count);
      }
    }
  }
}
