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

import static java.util.Objects.requireNonNull;

import io.github.bams22.outboxer.api.handle.EventContext;
import io.github.bams22.outboxer.api.handle.EventOutcome;
import io.github.bams22.outboxer.domain.ClaimedEvent;
import io.github.bams22.outboxer.domain.EventType;
import io.github.bams22.outboxer.domain.WorkerId;
import io.github.bams22.outboxer.spi.DispatchGate;
import io.github.bams22.outboxer.spi.RelayJobStore;
import java.time.Duration;
import lombok.Builder;
import org.jspecify.annotations.Nullable;

/**
 * An isolated poller and executor for bulk copies. The key lock and wire protocol are shared
 * with the normal relay. Neither the permit nor the receipt transaction wraps broker I/O.
 *
 * <p>Construction requires the ordinary relay handler, job store, transaction boundary
 * and the local rate ceiling.
 */
final class BulkRelayHandler implements DispatchGate<StreamEnvelope> {
    static final EventType<StreamEnvelope> TYPE =
            EventType.of("outboxer-stream-relay-bulk", StreamEnvelope.class);
    private final StreamRelayEventHandler relay;
    private final RelayJobStore jobs;
    private final RelayJobStore.Transaction transactions;
    private final int maxRate;

    @Builder
    private BulkRelayHandler(
            StreamRelayEventHandler relay,
            RelayJobStore jobs,
            RelayJobStore.Transaction transactions,
            int maxRate) {
        this.relay = requireNonNull(relay, "relay must not be null");
        this.jobs = requireNonNull(jobs, "jobs must not be null");
        this.transactions = requireNonNull(transactions, "transactions must not be null");
        if (maxRate < 1) throw new IllegalArgumentException("Expected a positive rate ceiling");
        this.maxRate = maxRate;
    }

    @Override
    public EventType<StreamEnvelope> type() {
        return TYPE;
    }

    @Override
    public @Nullable String extractLockKey(StreamEnvelope envelope) {
        return relay.extractLockKey(envelope);
    }

    @Override
    public Decision admit(ClaimedEvent claim, WorkerId worker, StreamEnvelope envelope) {
        var permit =
                transactions.execute(
                        () ->
                                jobs.permit(
                                        claim.id(),
                                        worker,
                                        claim.claimedVersion(),
                                        envelope.binding(),
                                        maxRate));
        return switch (permit) {
            case ALLOW -> Result.PROCEED;
            case ACKNOWLEDGED -> Result.COMPLETE;
            case STOP -> Result.REJECT;
            case PAUSED -> new Defer(Duration.ofSeconds(2));
            case DEFER -> new Defer(Duration.ofMillis(100));
        };
    }

    @Override
    public EventOutcome handle(EventContext context, StreamEnvelope envelope) {
        EventOutcome outcome = relay.handle(context, envelope);
        if (outcome instanceof EventOutcome.Success) {
            transactions.execute(
                    () -> {
                        jobs.acknowledge(context.eventId());
                        return null;
                    });
        }
        return outcome;
    }
}
