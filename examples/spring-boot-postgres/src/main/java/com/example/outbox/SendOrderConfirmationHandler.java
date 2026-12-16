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

import io.github.bams22.outboxer.api.handle.EventContext;
import io.github.bams22.outboxer.api.handle.EventHandler;
import io.github.bams22.outboxer.api.handle.EventOutcome;
import io.github.bams22.outboxer.domain.EventType;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.jdbc.core.simple.JdbcClient;
import org.springframework.stereotype.Component;
import org.springframework.transaction.annotation.Transactional;

/**
 * Records a confirmation request once per event. The marker and the request commit together.
 * If the worker exits after commit but before finalization, the next delivery finds the marker.
 */
@Component
public class SendOrderConfirmationHandler implements EventHandler<SendOrderConfirmationPayload> {

  private static final Logger log = LoggerFactory.getLogger(SendOrderConfirmationHandler.class);
  private final JdbcClient jdbc;

  public SendOrderConfirmationHandler(JdbcClient jdbc) {
    this.jdbc = jdbc;
  }

  @Override
  public EventType<SendOrderConfirmationPayload> type() {
    return SendOrderConfirmationPayload.EVENT_TYPE; // shared with OrderService.publish(...)
  }

  /**
   * Serialize orders to the same customer: concurrent confirmations for the same address should
   * not race. Returning {@code null} would disable locking for this handler.
   */
  @Override
  public String extractLockKey(SendOrderConfirmationPayload payload) {
    return "customer:" + payload.email();
  }

  @Override
  @Transactional
  public EventOutcome handle(EventContext ctx, SendOrderConfirmationPayload payload) {
    int inserted =
        jdbc.sql(
                """
                INSERT INTO handled_confirmations (event_id) VALUES (:eventId)
                ON CONFLICT (event_id) DO NOTHING
                """)
            .param("eventId", ctx.eventId())
            .update();
    if (inserted == 0) {
      return EventOutcome.skip("confirmation already recorded for this event");
    }

    // Let a failed insert roll back the marker so a retry can do the work.
    jdbc.sql(
            """
            INSERT INTO confirmation_requests (event_id, order_id, email, total_cents)
            VALUES (:eventId, :orderId, :email, :totalCents)
            """)
        .param("eventId", ctx.eventId())
        .param("orderId", payload.orderId())
        .param("email", payload.email())
        .param("totalCents", payload.totalCents())
        .update();
    log.info("queued confirmation for order {} (attempt {})", payload.orderId(), ctx.attempt());
    return EventOutcome.success();
  }
}
