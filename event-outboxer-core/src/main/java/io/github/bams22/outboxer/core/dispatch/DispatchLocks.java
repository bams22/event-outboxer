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

import io.github.bams22.outboxer.api.observer.EventRetryScheduledInfo;
import io.github.bams22.outboxer.api.observer.LockAcquiredInfo;
import io.github.bams22.outboxer.api.observer.LockAcquisitionInfo;
import io.github.bams22.outboxer.api.observer.LockReleaseInfo;
import io.github.bams22.outboxer.api.observer.LockReleasedInfo;
import io.github.bams22.outboxer.api.observer.OutboxListener;
import io.github.bams22.outboxer.core.config.EventTypeConfig;
import io.github.bams22.outboxer.domain.ClaimedEvent;
import io.github.bams22.outboxer.domain.WorkerId;
import io.github.bams22.outboxer.spi.Clock;
import io.github.bams22.outboxer.spi.EntityLocker;
import io.github.bams22.outboxer.spi.EntityLocker.LockHandle;
import io.github.bams22.outboxer.spi.EventStore;
import java.time.Duration;
import java.time.Instant;
import java.util.Optional;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.jspecify.annotations.Nullable;

/**
 * Acquires and releases the per-key lock. Busy and interrupted waits do not consume a retry.
 */
@Slf4j
@RequiredArgsConstructor
final class DispatchLocks {
    private final EntityLocker locker;
    private final EventStore store;
    private final WorkerId workerId;
    private final Clock clock;
    private final OutboxListener listener;
    private final DispatcherConfig dispatcherConfig;

    /**
     * @param handle acquired lock
     * @param waited time spent waiting for the lock
     * @param acquiredAt start of the hold interval
     */
    record AcquiredLock(LockHandle handle, Duration waited, Instant acquiredAt) {}

    /**
     * Acquire the entity lock for {@code lockKey}, waiting up to the type's {@code lockWait} on a
     * busy key (ADR-0035). Returns the handle, or {@code null} once the event has been put back on
     * the existing busy/error path: released with {@code lockBusyRetryDelay}, no attempt consumed.
     *
     * <p>With {@code lockWait} zero the call is the plain non-blocking {@code tryLock} of ADR-0012;
     * otherwise the bounded overload keeps the claimed, deserialized event on this thread while it
     * retries. The wait ends early on an interrupt, which is what makes the release below delicate:
     * a watchdog interrupt is consumed first (its force-reclaim already invalidated our claimed
     * version, so the release is a harmless no-op), and an interrupt this dispatch did not cause —
     * the executor's {@code shutdownNow()} at the drain deadline — skips the release altogether: an
     * interrupted JDBC call could kill a pooled connection, and the engine's shutdown release of
     * every claim this worker still holds returns the row to {@code PENDING} anyway.
     */
    @Nullable AcquiredLock tryAcquireLock(
            ClaimedEvent claimed, String lockKey, EventTypeConfig cfg, DispatchHandle handle) {
        Instant waitStart = clock.now();
        Optional<LockHandle> held;
        try {
            held =
                    cfg.lockWait().isZero()
                            ? locker.tryLock(lockKey, cfg.lockTtl())
                            : locker.tryLock(lockKey, cfg.lockTtl(), cfg.lockWait());
        } catch (RuntimeException ex) {
            Duration waited = Duration.between(waitStart, clock.now());
            listener.onLockAcquisitionFailed(
                    new LockAcquisitionInfo(
                            claimed.id(),
                            claimed.eventType(),
                            lockKey,
                            LockAcquisitionInfo.Outcome.ERROR,
                            waited,
                            ex));
            if (interruptedBeyondThisDispatch(claimed, lockKey, handle)) {
                return null;
            }
            Instant when = clock.now().plus(dispatcherConfig.lockBusyRetryDelay());
            // release, not markForRetry: the handler never ran, so lock contention or a flaky lock
            // backend must not consume the retry budget (MaxRetriesFailureHandler counts attempts).
            store.release(
                    claimed.id(),
                    workerId,
                    claimed.claimedVersion(),
                    "lock acquisition error: "
                            + (ex.getMessage() != null
                                    ? ex.getMessage()
                                    : ex.getClass().getSimpleName()),
                    when);
            return null;
        }
        Duration waited = Duration.between(waitStart, clock.now());
        if (held.isEmpty()) {
            listener.onLockAcquisitionFailed(
                    new LockAcquisitionInfo(
                            claimed.id(),
                            claimed.eventType(),
                            lockKey,
                            LockAcquisitionInfo.Outcome.BUSY,
                            waited,
                            null));
            if (interruptedBeyondThisDispatch(claimed, lockKey, handle)) {
                return null;
            }
            Instant when = clock.now().plus(dispatcherConfig.lockBusyRetryDelay());
            boolean ok =
                    store.release(
                            claimed.id(),
                            workerId,
                            claimed.claimedVersion(),
                            "lock busy: " + lockKey,
                            when);
            if (ok) {
                listener.onEventRetryScheduled(
                        new EventRetryScheduledInfo(
                                claimed.id(),
                                claimed.eventType(),
                                claimed.attempts() + 1,
                                when,
                                EventRetryScheduledInfo.Trigger.LOCK_BUSY,
                                "lock busy",
                                null));
            }
            return null;
        }
        listener.onLockAcquired(
                new LockAcquiredInfo(claimed.id(), claimed.eventType(), lockKey, waited));
        return new AcquiredLock(held.get(), waited, clock.now());
    }

    /**
     * Clear a watchdog interrupt that landed during lock acquisition and report whether the thread
     * is still interrupted afterwards — an interrupt from outside this dispatch (executor {@code
     * shutdownNow()}), on which no storage call may run. See {@link
     * DispatchHandle#consumeInterrupt}.
     */
    private boolean interruptedBeyondThisDispatch(
            ClaimedEvent claimed, String lockKey, DispatchHandle handle) {
        handle.consumeInterrupt();
        if (!Thread.currentThread().isInterrupted()) {
            return false;
        }
        log.debug(
                "lock acquisition for eventId={} type={} key={} interrupted by executor shutdown;"
                        + " leaving the claim to the shutdown release",
                claimed.id(),
                claimed.eventType(),
                lockKey);
        return true;
    }

    void closeLock(ClaimedEvent claimed, @Nullable String lockKey, @Nullable AcquiredLock lock) {
        if (lock == null) {
            return;
        }
        String key = lockKey != null ? lockKey : "";
        try {
            lock.handle().close();
        } catch (RuntimeException ex) {
            listener.onLockReleaseFailed(
                    new LockReleaseInfo(claimed.id(), claimed.eventType(), key, ex));
            return;
        }
        // Hold time = handler + finalize: the lock is released after routeOutcome. That is the
        // number lock-wait and lock-ttl are sized against.
        listener.onLockReleased(
                new LockReleasedInfo(
                        claimed.id(),
                        claimed.eventType(),
                        key,
                        Duration.between(lock.acquiredAt(), clock.now())));
    }
}
