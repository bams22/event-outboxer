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

import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.ScheduledThreadPoolExecutor;
import java.util.concurrent.TimeUnit;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.jspecify.annotations.Nullable;
import org.springframework.context.SmartLifecycle;

/**
 * Single local coordinator. PostgreSQL distributes due jobs among replicas. An idle application
 * checks for work once per second. During a run keep the polling delay below a quota interval.
 */
@Slf4j
@RequiredArgsConstructor
final class RelayJobScheduler implements SmartLifecycle {
    private final BulkRelayWorker worker;
    private volatile @Nullable ScheduledExecutorService executor;

    @Override
    public synchronized void start() {
        if (executor != null) return;
        var loop =
                new ScheduledThreadPoolExecutor(
                        1, Thread.ofPlatform().daemon().name("outbox-relay-jobs").factory());
        loop.setExecuteExistingDelayedTasksAfterShutdownPolicy(false);
        executor = loop;
        loop.execute(new Pass(loop));
        loop.schedule(() -> cleanup(loop), 1, TimeUnit.SECONDS);
    }

    // Let job preparation and operator commands progress between short cleanup transactions.
    private void cleanup(ScheduledExecutorService loop) {
        if (loop != executor) return;
        long delay = TimeUnit.MINUTES.toMillis(1);
        try {
            if (worker.cleanup()) delay = 100;
        } catch (RuntimeException ex) {
            log.warn("Relay job cleanup failed", ex);
        }
        if (loop == executor) loop.schedule(() -> cleanup(loop), delay, TimeUnit.MILLISECONDS);
    }

    @Override
    public synchronized void stop() {
        var running = executor;
        if (running == null) return;
        executor = null;
        running.shutdown();
        try {
            if (!running.awaitTermination(5, TimeUnit.SECONDS)) running.shutdownNow();
        } catch (InterruptedException interrupted) {
            running.shutdownNow();
            Thread.currentThread().interrupt();
        }
    }

    @Override
    public boolean isRunning() {
        return executor != null;
    }

    @RequiredArgsConstructor
    private final class Pass implements Runnable {
        private final ScheduledExecutorService loop;
        private long busyUntil;

        @Override
        public void run() {
            if (loop != executor) return;
            long delay = 1000;
            try {
                if (worker.step()) {
                    busyUntil = System.nanoTime() + TimeUnit.SECONDS.toNanos(2);
                    delay = 0;
                } else if (busyUntil - System.nanoTime() > 0) {
                    delay = 10;
                }
            } catch (RuntimeException ex) {
                log.warn("Relay job pass failed, retrying from the last committed checkpoint", ex);
            }
            if (loop == executor) loop.schedule(this, delay, TimeUnit.MILLISECONDS);
        }
    }
}
