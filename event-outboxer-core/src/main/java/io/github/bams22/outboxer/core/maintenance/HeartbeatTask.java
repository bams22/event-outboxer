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

import io.github.bams22.outboxer.api.observer.HeartbeatFailedInfo;
import io.github.bams22.outboxer.api.observer.OutboxListener;
import io.github.bams22.outboxer.api.observer.WorkerRegisteredInfo;
import io.github.bams22.outboxer.domain.WorkerInfo;
import io.github.bams22.outboxer.spi.Clock;
import io.github.bams22.outboxer.spi.WorkerRegistry;
import java.time.Instant;
import java.util.Objects;
import lombok.extern.slf4j.Slf4j;
import org.jspecify.annotations.Nullable;

/**
 * Periodic task that writes a fresh heartbeat for the current worker in the {@code
 * event_outboxer.workers} table. One instance per running engine; scheduled by {@link
 * MaintenanceScheduler} at the cadence defined in {@code MaintenanceConfig.heartbeatInterval()}.
 *
 * <p>If the heartbeat reports that the worker row no longer exists — a peer's orphan recovery
 * reaped it during a long GC pause or database outage exceeding the dead threshold — the task
 * re-registers the worker immediately while the engine is active. This restores peer
 * visibility and prevents missing-owner recovery from reclaiming its older work.
 *
 * <p>Failures fire {@code onHeartbeatFailed} and then propagate — the {@link MaintenanceScheduler}
 * wrapper catches them, reports the run as failed, and keeps the schedule alive.
 */
@Slf4j
public final class HeartbeatTask implements Runnable {

    private final WorkerRegistry registry;
    private final WorkerInfo workerInfo;
    private final Clock clock;
    private final OutboxListener listener;

    private volatile @Nullable Instant lastSuccessAt;
    private volatile boolean registrationEnabled = true;

    void allowRegistration(boolean enabled) {
        registrationEnabled = enabled;
    }

    public HeartbeatTask(
            WorkerRegistry registry, WorkerInfo workerInfo, Clock clock, OutboxListener listener) {
        this.registry = Objects.requireNonNull(registry);
        this.workerInfo = Objects.requireNonNull(workerInfo);
        this.clock = Objects.requireNonNull(clock);
        this.listener = Objects.requireNonNull(listener);
    }

    @Override
    public void run() {
        try {
            boolean updated = registry.heartbeat(workerInfo.id(), clock.now());
            if (!updated) {
                if (!registrationEnabled) return;
                log.warn(
                        "heartbeat row not found for worker {} (reaped by peer orphan recovery?) — "
                                + "re-registering",
                        workerInfo.id());
                registry.register(workerInfo);
                listener.onWorkerRegistered(new WorkerRegisteredInfo(workerInfo));
            }
            lastSuccessAt = clock.now();
        } catch (RuntimeException ex) {
            listener.onHeartbeatFailed(new HeartbeatFailedInfo(workerInfo.id(), ex));
            throw ex;
        }
    }

    /**
     * Instant of the last successful heartbeat write (or re-registration); {@code null} until the
     * first success. Read-only seam for the heartbeat-age gauge.
     */
    public @Nullable Instant lastSuccessAt() {
        return lastSuccessAt;
    }
}
