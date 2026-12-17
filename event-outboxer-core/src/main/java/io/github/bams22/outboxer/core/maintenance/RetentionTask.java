/*
 * Copyright the event-outboxer authors.
 *
 * Licensed under the Apache License, Version 2.0 (the "License");
 * you may not use this file except in compliance with the License.
 * You may obtain a copy of the License at
 *
 *     https://www.apache.org/licenses/LICENSE-2.0
 */
package io.github.bams22.outboxer.core.maintenance;

import io.github.bams22.outboxer.api.observer.OutboxListener;
import io.github.bams22.outboxer.api.observer.RetentionPurgedInfo;
import io.github.bams22.outboxer.core.config.RetentionConfig;
import io.github.bams22.outboxer.spi.Clock;
import io.github.bams22.outboxer.spi.DisabledRetention;
import io.github.bams22.outboxer.spi.DisabledRetentionPolicy;
import io.github.bams22.outboxer.spi.OutboxAdmin;
import java.time.Duration;
import java.time.Instant;
import java.util.HashMap;
import java.util.Objects;
import java.util.Optional;
import java.util.function.IntSupplier;
import lombok.extern.slf4j.Slf4j;
import org.jspecify.annotations.Nullable;

/**
 * Periodic retention pass over the archive table and the accumulated {@code DISABLED} rows
 * (ADR-0019). Scheduled by {@link MaintenanceScheduler} only when at least one threshold of {@link
 * RetentionConfig} is set — retention is strictly opt-in.
 *
 * <p>Each pass runs at most 16 {@code batchSize}-bounded DELETE statements per table, yielding
 * earlier when a batch comes back short. Further backlog is handled on the next tick.
 *
 * <p>A failing archive sweep does not skip the disabled sweep (and vice versa); after both sweeps
 * ran — and any partial progress was reported through {@code onRetentionPurged} — the first failure
 * propagates so the {@link MaintenanceScheduler} wrapper reports the run as failed.
 */
@Slf4j
public final class RetentionTask implements Runnable {

    private final OutboxAdmin admin;
    private final @Nullable DisabledRetention disabledRetention;
    private final OutboxListener listener;
    private final Clock clock;
    private final RetentionConfig config;

    public RetentionTask(
            OutboxAdmin admin, OutboxListener listener, Clock clock, RetentionConfig config) {
        this.admin = Objects.requireNonNull(admin, "admin must not be null");
        this.listener = Objects.requireNonNull(listener, "listener must not be null");
        this.clock = Objects.requireNonNull(clock, "clock must not be null");
        this.config = Objects.requireNonNull(config, "config must not be null");
        if (!config.disabledEnabled()) {
            this.disabledRetention = null;
        } else if (admin instanceof DisabledRetention capable) {
            this.disabledRetention = capable;
        } else {
            throw new IllegalArgumentException(
                    "Automatic cleanup of DISABLED events requires an OutboxAdmin implementing"
                            + " DisabledRetention");
        }
    }

    /**
     * Interval between passes, exposed for the scheduler.
     */
    public Duration interval() {
        return config.interval();
    }

    @Override
    public void run() {
        Instant now = clock.now();
        Sweep archived = Sweep.EMPTY;
        Instant threshold = cutoff(now, config.archiveOlderThan());
        if (threshold != null) {
            archived = sweep("archive", () -> admin.purgeArchive(threshold, config.batchSize()));
        }
        Sweep disabled = sweepDisabled(now);
        if (archived.purged() + disabled.purged() > 0) {
            listener.onRetentionPurged(
                    new RetentionPurgedInfo(archived.purged(), disabled.purged()));
        }
        RuntimeException firstFailure =
                archived.failure() != null ? archived.failure() : disabled.failure();
        if (firstFailure != null) {
            throw firstFailure;
        }
    }

    private Sweep sweepDisabled(Instant passStart) {
        if (disabledRetention == null || Thread.currentThread().isInterrupted()) {
            return Sweep.EMPTY;
        }
        Instant now;
        try {
            now = disabledRetention.disabledRetentionTime(passStart);
        } catch (RuntimeException ex) {
            log.warn("Could not read the retention clock for disabled events", ex);
            return new Sweep(0, ex);
        }
        var overrides = new HashMap<String, Optional<Instant>>();
        config.disabledOlderThanPerType()
                .forEach((type, age) -> overrides.put(type, Optional.ofNullable(cutoff(now, age))));
        var policy =
                new DisabledRetentionPolicy(cutoff(now, config.disabledOlderThan()), overrides);
        return sweep(
                "disabled",
                () -> disabledRetention.purgeExpiredDisabled(policy, config.batchSize()));
    }

    private static @Nullable Instant cutoff(Instant now, @Nullable Duration window) {
        // A window longer than the entire representable past cannot expire any event.
        if (window == null
                || window.isZero()
                || window.compareTo(Duration.between(Instant.MIN, now)) >= 0) {
            return null;
        }
        return now.minus(window);
    }

    private record Sweep(long purged, @Nullable RuntimeException failure) {
        private static final Sweep EMPTY = new Sweep(0, null);
    }

    private Sweep sweep(String what, IntSupplier purgeBatch) {
        long total = 0;
        try {
            // Bound each pass: yield to the scheduler even if the backlog keeps growing.
            for (int batches = 0;
                    batches < 16 && !Thread.currentThread().isInterrupted();
                    batches++) {
                int purged = purgeBatch.getAsInt();
                total += purged;
                if (purged < config.batchSize()) break;
            }
            if (total > 0) {
                log.info("retention: purged {} {} row(s)", total, what);
            }
        } catch (RuntimeException ex) {
            log.warn(
                    "retention sweep of {} failed after {} row(s): {}", what, total, ex.toString());
            return new Sweep(total, ex);
        }
        return new Sweep(total, null);
    }
}
