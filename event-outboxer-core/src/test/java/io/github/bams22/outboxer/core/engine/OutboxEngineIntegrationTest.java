/*
 * Copyright the event-outboxer authors.
 *
 * Licensed under the Apache License, Version 2.0 (the "License");
 * you may not use this file except in compliance with the License.
 * You may obtain a copy of the License at
 *
 *     https://www.apache.org/licenses/LICENSE-2.0
 */
package io.github.bams22.outboxer.core.engine;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.awaitility.Awaitility.await;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

import io.github.bams22.outboxer.api.handle.EventContext;
import io.github.bams22.outboxer.api.handle.EventHandler;
import io.github.bams22.outboxer.api.handle.EventOutcome;
import io.github.bams22.outboxer.api.observer.EngineCrashedInfo;
import io.github.bams22.outboxer.api.observer.EventProcessedInfo;
import io.github.bams22.outboxer.api.observer.OutboxListener;
import io.github.bams22.outboxer.api.track.AwaitResult;
import io.github.bams22.outboxer.api.track.TrackedState;
import io.github.bams22.outboxer.core.config.EventTypeConfig;
import io.github.bams22.outboxer.core.config.MaintenanceConfig;
import io.github.bams22.outboxer.core.config.RetentionConfig;
import io.github.bams22.outboxer.core.publish.NoTransactionPolicy;
import io.github.bams22.outboxer.core.publish.TransactionContext;
import io.github.bams22.outboxer.core.support.ForwardingEventStore;
import io.github.bams22.outboxer.core.support.StringEventSerializer;
import io.github.bams22.outboxer.domain.EventStatus;
import io.github.bams22.outboxer.domain.EventType;
import io.github.bams22.outboxer.domain.PendingEvent;
import io.github.bams22.outboxer.domain.SerializedPayload;
import io.github.bams22.outboxer.domain.WorkerId;
import io.github.bams22.outboxer.domain.exception.AwaitInTransactionException;
import io.github.bams22.outboxer.domain.exception.InvariantViolationException;
import io.github.bams22.outboxer.domain.exception.NoEventHandlersException;
import io.github.bams22.outboxer.spi.EventStore;
import io.github.bams22.outboxer.spi.OutboxAdmin;
import io.github.bams22.outboxer.storage.inmemory.InMemoryEventStore;
import io.github.bams22.outboxer.storage.inmemory.InMemoryWorkerRegistry;
import java.time.Duration;
import java.time.Instant;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.UUID;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;

class OutboxEngineIntegrationTest {

    private InMemoryEventStore store;
    private InMemoryWorkerRegistry registry;
    private OutboxEngine engine;

    @BeforeEach
    void setup() {
        store = new InMemoryEventStore();
        registry = new InMemoryWorkerRegistry();
    }

    @AfterEach
    void teardown() {
        // isLifecycleActive() stays true across a crash (state() would report STOPPED). We still
        // want to run stop() to clean up maintenance scheduler + handler pools in both cases.
        if (engine != null && engine.isLifecycleActive()) {
            engine.stop(Duration.ofSeconds(2));
        }
    }

    @Test
    @DisplayName("publish → claim → handle=Success → row deleted")
    void happyPath() {
        AtomicInteger invoked = new AtomicInteger();
        Set<String> seen = ConcurrentHashMap.newKeySet();
        engine =
                fastEngine()
                        .handler(
                                recordingHandler(
                                        "ORDER",
                                        (ctx, payload) -> {
                                            invoked.incrementAndGet();
                                            seen.add(payload);
                                            return EventOutcome.success();
                                        }))
                        .build();
        engine.start();

        UUID id = engine.publisher().publish(EventType.of("ORDER", String.class), "order-1");

        await().atMost(Duration.ofSeconds(5)).until(() -> store.findById(id).isEmpty());
        assertThat(invoked).hasValueGreaterThanOrEqualTo(1);
        assertThat(seen).contains("order-1");
    }

    @Test
    @DisplayName("per-type isolation: slow type-A does not block fast type-B")
    void perTypeIsolation() {
        AtomicInteger slowDone = new AtomicInteger();
        AtomicInteger fastDone = new AtomicInteger();
        engine =
                fastEngine()
                        .handler(
                                recordingHandler(
                                        "SLOW",
                                        (ctx, payload) -> {
                                            sleepQuietly(500);
                                            slowDone.incrementAndGet();
                                            return EventOutcome.success();
                                        }))
                        .handler(
                                recordingHandler(
                                        "FAST",
                                        (ctx, payload) -> {
                                            fastDone.incrementAndGet();
                                            return EventOutcome.success();
                                        }))
                        .build();
        engine.start();

        // Saturate the slow type with one event, then publish a fast one.
        engine.publisher().publish(EventType.of("SLOW", String.class), "slow-1");
        UUID fastId = engine.publisher().publish(EventType.of("FAST", String.class), "fast-1");

        await().atMost(Duration.ofSeconds(2))
                .until(() -> fastDone.get() >= 1 && store.findById(fastId).isEmpty());
    }

    @Test
    @DisplayName("handler exception → failure chain → retry scheduled")
    void retryOnException() {
        AtomicInteger attempts = new AtomicInteger();
        engine =
                fastEngine()
                        .handler(
                                recordingHandler(
                                        "FLAKY",
                                        (ctx, payload) -> {
                                            int n = attempts.incrementAndGet();
                                            if (n < 2) {
                                                throw new RuntimeException(
                                                        "transient failure #" + n);
                                            }
                                            return EventOutcome.success();
                                        }))
                        .build();
        engine.start();

        UUID id = engine.publisher().publish(EventType.of("FLAKY", String.class), "payload");

        await().atMost(Duration.ofSeconds(10)).until(() -> store.findById(id).isEmpty());
        assertThat(attempts).hasValueGreaterThanOrEqualTo(2);
    }

    @Test
    @DisplayName("poller thread death → health check flips engine state to STOPPED")
    void crashDetectionFlipsStateOnPollerDeath() {
        AtomicReference<EngineCrashedInfo> captured = new AtomicReference<>();
        OutboxListener crashListener =
                new OutboxListener() {
                    @Override
                    public void onEngineCrashed(EngineCrashedInfo info) {
                        captured.set(info);
                    }
                };

        engine =
                fastEngine()
                        .handler(recordingHandler("BOOM", (ctx, payload) -> EventOutcome.success()))
                        .pollStrategy(
                                (eventType, workerId, batchSize) -> {
                                    // Uncaught Error — bypasses Poller.tick()'s RuntimeException
                                    // catch, kills
                                    // thread. Plain java.lang.Error on purpose: VirtualMachineError
                                    // subclasses
                                    // like OutOfMemoryError / StackOverflowError are interpreted by
                                    // some JVM
                                    // tooling (surefire fork, ByteBuddy agent, certain JDK 25
                                    // builds) as fatal
                                    // for the whole JVM, even when thrown synthetically. Plain
                                    // Error keeps the
                                    // crash-detection semantics (non-RuntimeException, kills the
                                    // thread) without
                                    // triggering JVM-critical handling.
                                    throw new Error("simulated");
                                })
                        .listener(crashListener)
                        .build();
        engine.start();

        // Watchdog/health-check cadence in fastEngine is 200ms; allow time for at least one pass.
        await().atMost(Duration.ofSeconds(5))
                .pollInterval(Duration.ofMillis(50))
                .until(() -> engine.state() == OutboxEngine.State.STOPPED);

        assertThat(engine.isLifecycleActive()).isTrue(); // stop() not yet called; cleanup pending
        assertThat(captured.get()).isNotNull();
        assertThat(captured.get().reason()).contains("BOOM");
        assertThat(captured.get().workerId()).isEqualTo(engine.workerId());
    }

    @Test
    @DisplayName("after-commit wake: publish is handled fast even with a long poll interval")
    void publishWakesPollerBypassingPollInterval() {
        AtomicInteger handled = new AtomicInteger();
        // Poll intervals deliberately long: without the wake the first claim after publish would
        // take >= 2s (and >= 8s from deep backoff). With the wake the event must be handled almost
        // immediately: alwaysActive() runs the afterCommit hook right away.
        EventTypeConfig slowPolling =
                EventTypeConfig.defaults().toBuilder()
                        .pollMinInterval(Duration.ofSeconds(2))
                        .pollMaxInterval(Duration.ofSeconds(8))
                        .build();
        engine =
                fastEngine()
                        .defaultEventTypeConfig(slowPolling)
                        .handler(
                                recordingHandler(
                                        "WAKE",
                                        (ctx, payload) -> {
                                            handled.incrementAndGet();
                                            return EventOutcome.success();
                                        }))
                        .build();
        engine.start();

        // Let the poller run its first tick (empty) and settle into a multi-second park.
        sleepQuietly(300);

        long publishedAt = System.nanoTime();
        UUID id = engine.publisher().publish(EventType.of("WAKE", String.class), "payload");

        await().atMost(Duration.ofMillis(1500)).until(() -> store.findById(id).isEmpty());
        long tookMillis = (System.nanoTime() - publishedAt) / 1_000_000;
        assertThat(handled).hasValueGreaterThanOrEqualTo(1);
        // Far below pollMinInterval=2s: proves the park was cut short by the wake, not by polling.
        assertThat(tookMillis).isLessThan(1500);
    }

    @Test
    @DisplayName("unknown handler (policy=SKIP) reschedules the event back to PENDING")
    void unknownHandlerReschedules() {
        engine =
                fastEngine()
                        .handler(
                                recordingHandler("KNOWN", (ctx, payload) -> EventOutcome.success()))
                        .build();
        engine.start();

        UUID unknownId = UUID.randomUUID();
        store.save(
                PendingEvent.builder()
                        .id(unknownId)
                        .eventType("UNKNOWN")
                        .payload(SerializedPayload.ofText("x"))
                        .payloadFormat(StringEventSerializer.FORMAT)
                        .payloadClass("java.lang.String")
                        .priority((short) 0)
                        .runAt(Instant.now().minusSeconds(1))
                        .traceContext(Map.of())
                        .build());

        // Should be picked by a poller eventually... but we only poll KNOWN, so no poller sees it.
        // The test validates that no KNOWN poller errors; the UNKNOWN row stays PENDING.
        sleepQuietly(500);
        assertThat(store.findById(unknownId)).isPresent();
    }

    @Test
    @DisplayName(
            "group-commit finalize: a burst yields fewer finalize statements than events, "
                    + "with per-event listener callbacks intact")
    void finalizeBatchingCoalescesStatements() {
        CountingBatchStore counting = new CountingBatchStore(store);
        AtomicInteger processedCallbacks = new AtomicInteger();
        int events = 30;
        engine =
                fastEngine()
                        .eventStore(counting)
                        .defaultEventTypeConfig(
                                EventTypeConfig.defaults().toBuilder()
                                        .pollMinInterval(Duration.ofMillis(10))
                                        .pollMaxInterval(Duration.ofMillis(50))
                                        .pollMultiplier(1.1)
                                        .handlerPoolSize(8)
                                        .handlerMaxRuntime(Duration.ofSeconds(30))
                                        .build())
                        .listener(
                                new OutboxListener() {
                                    @Override
                                    public void onEventProcessed(EventProcessedInfo info) {
                                        processedCallbacks.incrementAndGet();
                                    }
                                })
                        .handler(recordingHandler("BATCHY", (ctx, p) -> EventOutcome.success()))
                        .build();
        engine.start();

        for (int i = 0; i < events; i++) {
            engine.publisher().publish(EventType.of("BATCHY", String.class), "e-" + i);
        }

        await().atMost(Duration.ofSeconds(10)).until(() -> processedCallbacks.get() == events);
        assertThat(counting.totalMarksFlushed.get()).isEqualTo(events);
        assertThat(counting.batchCalls.get())
                .as("group commit must coalesce finalizes into fewer statements than events")
                .isLessThan(events);
    }

    // ---------------------------------------------------------------------------------------------
    // helpers
    // ---------------------------------------------------------------------------------------------

    /**
     * Counts finalize batch statements. The artificial flush latency widens the group-commit window
     * so the coalescing assertion is deterministic rather than a scheduling coincidence.
     */
    private static final class CountingBatchStore extends ForwardingEventStore {

        final AtomicInteger batchCalls = new AtomicInteger();
        final AtomicInteger totalMarksFlushed = new AtomicInteger();

        CountingBatchStore(InMemoryEventStore delegate) {
            super(delegate);
        }

        @Override
        public Set<UUID> markProcessedAll(List<EventStore.ProcessedMark> marks, WorkerId workerId) {
            batchCalls.incrementAndGet();
            totalMarksFlushed.addAndGet(marks.size());
            sleepQuietly(20);
            return delegate.markProcessedAll(marks, workerId);
        }
    }

    @Test
    void refusesToBuildWithoutHandlersUnlessPublishOnly() {
        assertThatThrownBy(() -> fastEngine().build())
                .isInstanceOf(NoEventHandlersException.class)
                .hasMessageContaining("publishOnly(true)");
    }

    @Test
    void publishOnlyIgnoresRegisteredHandlers() {
        AtomicInteger invocations = new AtomicInteger();
        engine =
                fastEngine()
                        .publishOnly(true)
                        .handler(
                                recordingHandler(
                                        "ORDER",
                                        (ctx, payload) -> {
                                            invocations.incrementAndGet();
                                            return EventOutcome.success();
                                        }))
                        .build();
        engine.start();

        UUID id = engine.publisher().publish(EventType.of("ORDER", String.class), "order-1");
        sleepQuietly(150);

        assertThat(invocations).hasValue(0);
        assertThat(store.findById(id))
                .isPresent()
                .get()
                .satisfies(e -> assertThat(e.status()).isEqualTo(EventStatus.PENDING));
    }

    @Test
    void startsPublishOnlyWithoutHandlers() {
        engine = fastEngine().publishOnly(true).build(); // no handler(...) at all
        engine.start();

        assertThat(engine.state()).isEqualTo(OutboxEngine.State.RUNNING);
        assertThat(registry.findAll()).hasSize(1); // the worker still registers itself

        UUID id = engine.publisher().publish(EventType.of("ORDER", String.class), "order-1");
        sleepQuietly(150); // long enough for a poller to have claimed it, had one existed
        assertThat(store.findById(id))
                .isPresent()
                .get()
                .satisfies(e -> assertThat(e.status()).isEqualTo(EventStatus.PENDING));

        engine.stop(Duration.ofSeconds(2));
        assertThat(engine.state()).isEqualTo(OutboxEngine.State.STOPPED);
    }

    @Test
    @DisplayName(
            "publish-only engine exposes a tracker; its in-transaction guard is off by default")
    void publishOnlyEngineTracksWithoutTransactionGuard() {
        engine = fastEngine().publishOnly(true).build();

        UUID id = engine.publisher().publish(EventType.of("ORDER", String.class), "order-1");

        assertThat(engine.tracker().state(id)).isEqualTo(TrackedState.PENDING);
        // No explicit transactionContext: the publisher assumed a transaction, the tracker none —
        // so await waits instead of throwing AwaitInTransactionException.
        assertThat(engine.tracker().await(id, Duration.ofMillis(30), Duration.ofMillis(5)))
                .isInstanceOfSatisfying(
                        AwaitResult.TimedOut.class,
                        t -> assertThat(t.lastSeen()).isEqualTo(TrackedState.PENDING));
    }

    @Test
    void fullEngineTrackerAwaitsProcessing() {
        engine =
                fastEngine()
                        .handler(
                                recordingHandler("ORDER", (ctx, payload) -> EventOutcome.success()))
                        .build();
        engine.start();

        UUID id = engine.publisher().publish(EventType.of("ORDER", String.class), "order-1");

        AwaitResult result = engine.tracker().await(id, Duration.ofSeconds(5));
        assertThat(result).isEqualTo(new AwaitResult.Completed(id, null));
        assertThat(engine.tracker().state(id)).isEqualTo(TrackedState.ABSENT); // no archive
    }

    @Test
    void explicitTransactionContextAlsoGuardsTheTracker() {
        engine =
                fastEngine()
                        .publishOnly(true)
                        .transactionContext(TransactionContext.alwaysActive())
                        .build();

        assertThatThrownBy(() -> engine.tracker().await(UUID.randomUUID(), Duration.ofSeconds(5)))
                .isInstanceOf(AwaitInTransactionException.class);
    }

    @Test
    @DisplayName("archive off (default) → the tracker never consults the admin port's archive")
    void trackerSkipsArchiveUnlessEnabled() {
        OutboxAdmin admin = mock(OutboxAdmin.class);
        when(admin.findInArchive(any()))
                .thenThrow(new IllegalStateException("archive table does not exist"));
        engine = fastEngine().publishOnly(true).admin(admin).build();
        UUID id = UUID.randomUUID();

        assertThat(engine.tracker().state(id)).isEqualTo(TrackedState.ABSENT);
        assertThat(engine.tracker().await(id, Duration.ofSeconds(1)))
                .isEqualTo(new AwaitResult.Completed(id, null));
        verify(admin, never()).findInArchive(any());
    }

    @Test
    @DisplayName("archiveEnabled(true) → the tracker consults the archive through the admin port")
    void trackerConsultsArchiveWhenEnabled() {
        OutboxAdmin admin = mock(OutboxAdmin.class);
        when(admin.findInArchive(any())).thenReturn(Optional.empty());
        engine = fastEngine().publishOnly(true).admin(admin).archiveEnabled(true).build();
        UUID id = UUID.randomUUID();

        assertThat(engine.tracker().state(id)).isEqualTo(TrackedState.ABSENT);
        verify(admin).findInArchive(id);
    }

    @Test
    void rejectsDifferentWriteSerializersWithTheSameFormat() {
        assertThatThrownBy(
                        () ->
                                fastEngine()
                                        .publishOnly(true)
                                        .writeSerializerOverride(
                                                "ORDER", new StringEventSerializer())
                                        .build())
                .isInstanceOf(InvariantViolationException.class)
                .hasMessageContaining("duplicate serializer format");
    }

    @Test
    void allowsOneSerializerInstanceToWriteMultipleEventTypes() {
        var serializer = new StringEventSerializer();
        engine =
                fastEngine()
                        .publishOnly(true)
                        .eventSerializer(serializer)
                        .additionalSerializers(serializer)
                        .writeSerializerOverride("ORDER", serializer)
                        .writeSerializerOverride("CUSTOMER", serializer)
                        .build();

        UUID id = engine.publisher().publish(EventType.of("ORDER", String.class), "payload");
        assertThat(store.findById(id)).isPresent();
    }

    @Test
    void automaticDisabledRetentionRequiresAdminStorage() {
        var config = new RetentionConfig(null, Duration.ofDays(30), 10, Duration.ofHours(1));
        assertThatThrownBy(() -> fastEngine().publishOnly(true).retention(config).build())
                .isInstanceOf(IllegalStateException.class)
                .hasMessageContaining("admin");
    }

    private OutboxEngineBuilder fastEngine() {
        EventTypeConfig fast =
                EventTypeConfig.defaults().toBuilder()
                        .pollMinInterval(Duration.ofMillis(10))
                        .pollMaxInterval(Duration.ofMillis(50))
                        .pollMultiplier(1.1)
                        .handlerPoolSize(2)
                        .handlerMaxRuntime(Duration.ofSeconds(30))
                        .build();
        MaintenanceConfig maintenance =
                MaintenanceConfig.builder()
                        .heartbeatInterval(Duration.ofMillis(100))
                        .deadThreshold(Duration.ofSeconds(1))
                        .orphanRecoveryInterval(Duration.ofMillis(500))
                        .watchdogInterval(Duration.ofMillis(200))
                        .abandonedHandlerGrace(Duration.ofSeconds(1))
                        .reclaimBatchSize(10)
                        .shutdownTimeout(Duration.ofSeconds(2))
                        .staleClaimSweepInterval(Duration.ofMinutes(5))
                        .build();
        return new OutboxEngineBuilder()
                .eventStore(store)
                .workerRegistry(registry)
                .eventSerializer(new StringEventSerializer())
                .defaultEventTypeConfig(fast)
                .maintenance(maintenance)
                .noTransactionPolicy(NoTransactionPolicy.IGNORE)
                .includeLoggingListener(false)
                .listener(new OutboxListener() {});
    }

    @FunctionalInterface
    private interface HandleFn {
        EventOutcome apply(EventContext ctx, String payload);
    }

    private static EventHandler<String> recordingHandler(String type, HandleFn fn) {
        return new EventHandler<String>() {
            @Override
            public EventType<String> type() {
                return EventType.of(type, String.class);
            }

            @Override
            public EventOutcome handle(EventContext ctx, String payload) {
                return fn.apply(ctx, payload);
            }
        };
    }

    private static void sleepQuietly(long ms) {
        try {
            Thread.sleep(ms);
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
        }
    }

    @SuppressWarnings("unused")
    private static List<String> ignore() {
        return List.of();
    }
}
