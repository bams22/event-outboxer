/*
 * Copyright the event-outboxer authors.
 *
 * Licensed under the Apache License, Version 2.0 (the "License");
 * you may not use this file except in compliance with the License.
 * You may obtain a copy of the License at
 *
 *     https://www.apache.org/licenses/LICENSE-2.0
 */
package io.github.bams22.outboxer.core.dispatch;

import io.github.bams22.outboxer.api.handle.EventHandler;
import io.github.bams22.outboxer.api.handle.EventOutcome;
import io.github.bams22.outboxer.api.handle.FailureContext;
import io.github.bams22.outboxer.api.handle.FailureDecision;
import io.github.bams22.outboxer.api.handle.FailureHandler;
import io.github.bams22.outboxer.api.observer.EventDeletedInfo;
import io.github.bams22.outboxer.api.observer.EventDisabledInfo;
import io.github.bams22.outboxer.api.observer.EventProcessedInfo;
import io.github.bams22.outboxer.api.observer.EventRetryScheduledInfo;
import io.github.bams22.outboxer.api.observer.EventSkippedInfo;
import io.github.bams22.outboxer.api.observer.OutboxListener;
import io.github.bams22.outboxer.domain.ClaimedEvent;
import io.github.bams22.outboxer.domain.WorkerId;
import io.github.bams22.outboxer.spi.Clock;
import io.github.bams22.outboxer.spi.EventFinalizer;
import java.time.Duration;
import java.time.Instant;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.jspecify.annotations.Nullable;

/**
 * Translates handler outcomes and failure policy decisions into guarded writes. Observers
 * only see a terminal event when the corresponding attempt actually won the update.
 */
@Slf4j
@RequiredArgsConstructor
final class AttemptFinalizer {
    private final EventFinalizer store;
    private final WorkerId workerId;
    private final Clock clock;
    private final OutboxListener listener;
    private final FailureHandlerResolver failureHandlers;

    void routeOutcome(
            ClaimedEvent claimed, EventHandler<?> handler, Object payload, EventOutcome outcome) {
        switch (outcome) {
            case EventOutcome.Success _ -> finaliseSuccess(claimed);
            case EventOutcome.Skip skip -> finaliseSkip(claimed, skip);
            case EventOutcome.Retry retry -> handleRetryOutcome(claimed, handler, payload, retry);
            case EventOutcome.Fail fail -> handleFailOutcome(claimed, handler, payload, fail);
        }
    }

    private void finaliseSuccess(ClaimedEvent claimed) {
        boolean ok = store.markProcessed(claimed.id(), workerId, claimed.claimedVersion());
        if (ok) {
            Duration duration = Duration.between(claimed.claimedAt(), clock.now());
            listener.onEventProcessed(
                    new EventProcessedInfo(
                            claimed.id(), claimed.eventType(), claimed.attempts() + 1, duration));
        } else {
            log.debug(
                    "markProcessed lost race for eventId={} (version bumped by watchdog / orphan"
                            + " recovery)",
                    claimed.id());
        }
    }

    private void finaliseSkip(ClaimedEvent claimed, EventOutcome.Skip skip) {
        boolean ok = store.markProcessed(claimed.id(), workerId, claimed.claimedVersion());
        if (ok) {
            listener.onEventSkipped(
                    new EventSkippedInfo(claimed.id(), claimed.eventType(), skip.reason()));
        }
    }

    void finaliseDisable(
            ClaimedEvent claimed,
            EventDisabledInfo.Trigger trigger,
            String reason,
            @Nullable Throwable cause) {
        boolean ok = store.markDisabled(claimed.id(), workerId, claimed.claimedVersion(), reason);
        if (ok) {
            listener.onEventDisabled(
                    new EventDisabledInfo(
                            claimed.id(),
                            claimed.eventType(),
                            claimed.attempts() + 1,
                            trigger,
                            reason,
                            cause));
        }
    }

    private void handleRetryOutcome(
            ClaimedEvent claimed,
            EventHandler<?> handler,
            Object payload,
            EventOutcome.Retry retry) {
        // A delayOverride does not bypass the chain: the chain still decides *whether* the event
        // is retried (attempt cap, no-retry policy); enforceOutcomeContract applies the override
        // to *when*.
        applyFailureDecision(claimed, handler, payload, retry, retry.cause());
    }

    private void handleFailOutcome(
            ClaimedEvent claimed, EventHandler<?> handler, Object payload, EventOutcome.Fail fail) {
        applyFailureDecision(claimed, handler, payload, fail, fail.cause());
    }

    @SuppressWarnings({"unchecked", "rawtypes"})
    void applyFailureDecision(
            ClaimedEvent claimed,
            EventHandler<?> handler,
            @Nullable Object payload,
            @Nullable EventOutcome outcome,
            @Nullable Throwable cause) {
        FailureHandler fh = failureHandlers.resolve(handler);
        Instant now = clock.now();
        FailureContext ctx =
                new FailureContext(claimed, payload, outcome, cause, claimed.attempts() + 1, now);
        FailureDecision decision;
        EventDisabledInfo.Trigger disableTrigger = EventDisabledInfo.Trigger.FAILURE_DECISION;
        try {
            decision = fh.onFailure(ctx);
        } catch (RuntimeException ex) {
            log.warn("failure handler threw; defaulting to Disable", ex);
            decision = new FailureDecision.Disable("failure handler threw: " + ex);
            disableTrigger = EventDisabledInfo.Trigger.FAILURE_HANDLER_ERROR;
        }
        decision = enforceOutcomeContract(claimed, outcome, decision, now);
        switch (decision) {
            case FailureDecision.RetryAt ra -> applyRetry(claimed, ra.when(), ra.reason(), cause);
            case FailureDecision.Disable d ->
                    finaliseDisable(claimed, disableTrigger, d.reason(), cause);
            case FailureDecision.Delete del -> applyDelete(claimed, del.reason());
        }
    }

    /**
     * Applies the two guarantees {@link EventOutcome} makes to the handler author, independently of
     * how the resolved {@link FailureHandler} chain is composed (ADR-0007, amendment 2026-10-26):
     *
     * <ul>
     *   <li>{@link EventOutcome.Fail} is never retried. A {@code RetryAt} answered for a {@code
     *       Fail} becomes {@code Disable}. {@code MaxRetriesFailureHandler} already finalizes a
     *       {@code Fail} itself and may choose {@code Delete}; this is the backstop for chains
     *       built without it.
     *   <li>{@link EventOutcome.Retry#delayOverride()} sets <em>when</em> the next attempt runs,
     *       not <em>whether</em> it runs: a {@code RetryAt} is re-timed to {@code now +
     *       delayOverride}, while {@code Disable} and {@code Delete} (attempt cap, no-retry
     *       policy) stand.
     * </ul>
     */
    private static FailureDecision enforceOutcomeContract(
            ClaimedEvent claimed,
            @Nullable EventOutcome outcome,
            FailureDecision decision,
            Instant now) {
        if (!(decision instanceof FailureDecision.RetryAt retryAt)) {
            return decision;
        }
        if (outcome instanceof EventOutcome.Fail fail) {
            log.debug(
                    "failure handler answered RetryAt for an explicit Fail on eventId={};"
                            + " disabling instead",
                    claimed.id());
            return new FailureDecision.Disable(fail.reason() + " — explicit Fail");
        }
        if (outcome instanceof EventOutcome.Retry retry) {
            Duration override = retry.delayOverride();
            if (override != null) {
                return new FailureDecision.RetryAt(now.plus(override), retryAt.reason());
            }
        }
        return decision;
    }

    private void applyRetry(
            ClaimedEvent claimed, Instant when, String reason, @Nullable Throwable cause) {
        boolean ok =
                store.markForRetry(claimed.id(), workerId, claimed.claimedVersion(), reason, when);
        if (ok) {
            listener.onEventRetryScheduled(
                    new EventRetryScheduledInfo(
                            claimed.id(),
                            claimed.eventType(),
                            claimed.attempts() + 1,
                            when,
                            EventRetryScheduledInfo.Trigger.FAILURE_DECISION,
                            reason,
                            cause));
        }
    }

    private void applyDelete(ClaimedEvent claimed, String reason) {
        boolean ok = store.markProcessed(claimed.id(), workerId, claimed.claimedVersion());
        if (ok) {
            listener.onEventDeleted(
                    new EventDeletedInfo(
                            claimed.id(), claimed.eventType(), claimed.attempts() + 1, reason));
        }
    }
}
