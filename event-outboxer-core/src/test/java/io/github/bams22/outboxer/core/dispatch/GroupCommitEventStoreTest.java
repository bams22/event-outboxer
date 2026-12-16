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

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import io.github.bams22.outboxer.core.support.ForwardingEventStore;
import io.github.bams22.outboxer.domain.WorkerId;
import io.github.bams22.outboxer.domain.exception.EventStoreException;
import io.github.bams22.outboxer.spi.EventStore;
import io.github.bams22.outboxer.storage.inmemory.InMemoryEventStore;
import java.time.Instant;
import java.util.ArrayList;
import java.util.List;
import java.util.Set;
import java.util.UUID;
import java.util.concurrent.Callable;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ConcurrentLinkedQueue;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;

/**
 * Behaviour of the group-commit finalize decorator: batches form under concurrency, per-row
 * verdicts route back to the right caller, and a delegate failure surfaces to every caller of the
 * failed batch — synchronously, exactly like a direct call would.
 */
class GroupCommitEventStoreTest {

    private static final WorkerId WORKER = new WorkerId("gc-worker");

    @Test
    void twoAttemptsOfTheSameIdReceiveIndependentVerdicts() throws Exception {
        UUID id = UUID.randomUUID();
        CountDownLatch started = new CountDownLatch(1);
        var unblock = new CompletableFuture<Void>();
        var delegate =
                new ForwardingEventStore(new InMemoryEventStore()) {
                    @Override
                    public Set<UUID> markProcessedAll(List<ProcessedMark> marks, WorkerId worker) {
                        started.countDown();
                        unblock.join();
                        return marks.stream()
                                        .anyMatch(m -> m.id().equals(id) && m.claimedVersion() == 3)
                                ? Set.of(id)
                                : Set.of();
                    }
                };
        var store = new GroupCommitEventStore(delegate, WORKER, 128);
        try (var exec = Executors.newVirtualThreadPerTaskExecutor()) {
            var owner = exec.submit(() -> store.markProcessed(UUID.randomUUID(), WORKER, 1));
            try {
                assertThat(started.await(5, TimeUnit.SECONDS)).isTrue();
                var waiting = new ConcurrentLinkedQueue<Thread>();
                var old =
                        exec.submit(
                                () -> {
                                    waiting.add(Thread.currentThread());
                                    return store.markProcessed(id, WORKER, 1);
                                });
                var fresh =
                        exec.submit(
                                () -> {
                                    waiting.add(Thread.currentThread());
                                    return store.markProcessed(id, WORKER, 3);
                                });
                org.awaitility.Awaitility.await()
                        .atMost(5, TimeUnit.SECONDS)
                        .until(
                                () ->
                                        waiting.size() == 2
                                                && waiting.stream()
                                                        .allMatch(
                                                                t ->
                                                                        t.getState()
                                                                                == Thread.State
                                                                                        .WAITING));
                unblock.complete(null);
                assertThat(owner.get(5, TimeUnit.SECONDS)).isFalse();
                assertThat(old.get(5, TimeUnit.SECONDS)).isFalse();
                assertThat(fresh.get(5, TimeUnit.SECONDS)).isTrue();
            } finally {
                unblock.complete(null);
            }
        }
    }

    @Test
    @DisplayName(
            "N concurrent finalizes coalesce into fewer batch statements, all verdicts correct")
    void concurrentFinalizesCoalesce() throws Exception {
        int threads = 16;
        SlowRecordingStore delegate = new SlowRecordingStore(20);
        GroupCommitEventStore store = new GroupCommitEventStore(delegate, WORKER, 128);

        List<UUID> ids = new ArrayList<>();
        for (int i = 0; i < threads; i++) {
            ids.add(UUID.randomUUID());
        }
        delegate.acceptAll(ids);

        List<Boolean> results =
                runConcurrently(threads, i -> store.markProcessed(ids.get(i), WORKER, 1L));

        assertThat(results).hasSize(threads).allMatch(Boolean::booleanValue);
        assertThat(delegate.processedBatchCalls.get())
                .as("group commit must issue fewer statements than events")
                .isLessThan(threads);
        assertThat(delegate.allProcessedMarks()).containsExactlyInAnyOrderElementsOf(ids);
    }

    @Test
    @DisplayName("per-row race verdicts: losers get false while winners in the same batch get true")
    void perRowVerdictsRouteToCallers() throws Exception {
        UUID winner = UUID.randomUUID();
        UUID loser = UUID.randomUUID();
        SlowRecordingStore delegate = new SlowRecordingStore(20);
        delegate.acceptAll(List.of(winner));
        GroupCommitEventStore store = new GroupCommitEventStore(delegate, WORKER, 128);

        List<UUID> ids = List.of(winner, loser);
        List<Boolean> results =
                runConcurrently(2, i -> store.markProcessed(ids.get(i), WORKER, 1L));

        assertThat(results).containsExactly(true, false);
    }

    @Test
    @DisplayName("a delegate failure surfaces to every caller of the failed batch")
    void delegateFailurePropagatesToAllCallers() throws Exception {
        SlowRecordingStore delegate = new SlowRecordingStore(20);
        delegate.failProcessed = true;
        GroupCommitEventStore store = new GroupCommitEventStore(delegate, WORKER, 128);

        ExecutorService exec = Executors.newFixedThreadPool(4);
        try {
            List<Future<Boolean>> futures = new ArrayList<>();
            for (int i = 0; i < 4; i++) {
                UUID id = UUID.randomUUID();
                futures.add(exec.submit(() -> store.markProcessed(id, WORKER, 1L)));
            }
            for (Future<Boolean> f : futures) {
                assertThatThrownBy(f::get).cause().isInstanceOf(EventStoreException.class);
            }
        } finally {
            exec.shutdownNow();
        }
    }

    @Test
    @DisplayName("idle engine: a single finalize flushes immediately as a batch of one")
    void singleCallFlushesImmediately() {
        SlowRecordingStore delegate = new SlowRecordingStore(0);
        UUID id = UUID.randomUUID();
        delegate.acceptAll(List.of(id));
        GroupCommitEventStore store = new GroupCommitEventStore(delegate, WORKER, 128);

        assertThat(store.markProcessed(id, WORKER, 1L)).isTrue();

        assertThat(delegate.processedBatchCalls.get()).isEqualTo(1);
        assertThat(delegate.processedBatchSizes).containsExactly(1);
    }

    @Test
    @DisplayName("processed and retry marks flush through their own batch statements")
    void mixedKindsFlushSeparately() throws Exception {
        SlowRecordingStore delegate = new SlowRecordingStore(20);
        GroupCommitEventStore store = new GroupCommitEventStore(delegate, WORKER, 128);
        UUID processedId = UUID.randomUUID();
        UUID retryId = UUID.randomUUID();
        delegate.acceptAll(List.of(processedId, retryId));

        List<Boolean> results =
                runConcurrently(
                        2,
                        i ->
                                i == 0
                                        ? store.markProcessed(processedId, WORKER, 1L)
                                        : store.markForRetry(
                                                retryId, WORKER, 1L, "boom", Instant.now()));

        assertThat(results).containsExactly(true, true);
        assertThat(delegate.allProcessedMarks()).containsExactly(processedId);
        assertThat(delegate.allRetryMarks()).containsExactly(retryId);
    }

    @Test
    @DisplayName("maxBatchSize caps a single statement; all entries still flush")
    void maxBatchSizeCapsStatementSize() throws Exception {
        int threads = 12;
        SlowRecordingStore delegate = new SlowRecordingStore(30);
        GroupCommitEventStore store = new GroupCommitEventStore(delegate, WORKER, 4);
        List<UUID> ids = new ArrayList<>();
        for (int i = 0; i < threads; i++) {
            ids.add(UUID.randomUUID());
        }
        delegate.acceptAll(ids);

        List<Boolean> results =
                runConcurrently(threads, i -> store.markProcessed(ids.get(i), WORKER, 1L));

        assertThat(results).allMatch(Boolean::booleanValue);
        assertThat(delegate.processedBatchSizes).allMatch(size -> size <= 4);
        assertThat(delegate.allProcessedMarks()).containsExactlyInAnyOrderElementsOf(ids);
    }

    @Test
    @DisplayName(
            "an entry enqueued during a flush is handed off to a waiter, not flushed by the owner")
    void entriesEnqueuedDuringAFlushAreHandedOffAndFlushedByAWaiter() throws Exception {
        BlockingStore delegate = new BlockingStore();
        GroupCommitEventStore store = new GroupCommitEventStore(delegate, WORKER, 128);
        UUID first = UUID.randomUUID();
        UUID second = UUID.randomUUID();
        delegate.acceptAll(List.of(first, second));
        ExecutorService exec = Executors.newFixedThreadPool(2);
        try {
            Future<Boolean> owner = exec.submit(() -> store.markProcessed(first, WORKER, 1));
            assertThat(delegate.entered.await(5, TimeUnit.SECONDS)).isTrue();
            Future<Boolean> waiter = exec.submit(() -> store.markProcessed(second, WORKER, 1));
            // The waiter cannot progress while the owner's statement is in flight.
            assertThatThrownBy(() -> waiter.get(200, TimeUnit.MILLISECONDS))
                    .isInstanceOf(java.util.concurrent.TimeoutException.class);
            delegate.release.countDown();
            assertThat(owner.get(5, TimeUnit.SECONDS)).isTrue();
            assertThat(waiter.get(5, TimeUnit.SECONDS)).isTrue();
        } finally {
            exec.shutdownNow();
        }
        assertThat(delegate.batches).containsExactly(List.of(first), List.of(second));
    }

    @Test
    @DisplayName("every waiter that queued during one flush lands in the next batch together")
    void manyWaitersDuringOneFlushCoalesceIntoTheNextBatch() throws Exception {
        BlockingStore delegate = new BlockingStore();
        GroupCommitEventStore store = new GroupCommitEventStore(delegate, WORKER, 128);
        UUID first = UUID.randomUUID();
        List<UUID> rest = new ArrayList<>();
        for (int i = 0; i < 8; i++) {
            rest.add(UUID.randomUUID());
        }
        delegate.acceptAll(rest);
        delegate.acceptAll(List.of(first));
        ExecutorService exec = Executors.newFixedThreadPool(9);
        try {
            Future<Boolean> owner = exec.submit(() -> store.markProcessed(first, WORKER, 1));
            assertThat(delegate.entered.await(5, TimeUnit.SECONDS)).isTrue();
            List<Future<Boolean>> waiters = new ArrayList<>();
            for (UUID id : rest) {
                waiters.add(exec.submit(() -> store.markProcessed(id, WORKER, 1)));
            }
            // Give the eight waiters time to enqueue behind the in-flight statement.
            Thread.sleep(200);
            delegate.release.countDown();
            assertThat(owner.get(5, TimeUnit.SECONDS)).isTrue();
            for (Future<Boolean> w : waiters) {
                assertThat(w.get(5, TimeUnit.SECONDS)).isTrue();
            }
        } finally {
            exec.shutdownNow();
        }
        // First statement: the owner alone. Second: every waiter in one hand-off batch.
        assertThat(delegate.batches).hasSize(2);
        assertThat(delegate.batches.get(0)).containsExactly(first);
        assertThat(delegate.batches.get(1)).containsExactlyInAnyOrderElementsOf(rest);
    }

    @Test
    @DisplayName("maxBatchSize must be positive")
    void rejectsNonPositiveMaxBatchSize() {
        assertThatThrownBy(() -> new GroupCommitEventStore(new InMemoryEventStore(), WORKER, 0))
                .isInstanceOf(IllegalArgumentException.class);
    }

    @Test
    @DisplayName("a foreign worker id is rejected — the decorator is bound to the engine's worker")
    void rejectsForeignWorker() {
        GroupCommitEventStore store =
                new GroupCommitEventStore(new InMemoryEventStore(), WORKER, 128);

        assertThatThrownBy(() -> store.markProcessed(UUID.randomUUID(), new WorkerId("other"), 1L))
                .isInstanceOf(IllegalArgumentException.class);
    }

    // ---------------------------------------------------------------------------------------------
    // helpers
    // ---------------------------------------------------------------------------------------------

    private interface IndexedCall {
        boolean run(int index);
    }

    /**
     * Runs one call per thread, released simultaneously by a latch, and returns the results in
     * submission order.
     */
    private static List<Boolean> runConcurrently(int threads, IndexedCall call) throws Exception {
        ExecutorService exec = Executors.newFixedThreadPool(threads);
        try {
            CountDownLatch start = new CountDownLatch(1);
            List<Future<Boolean>> futures = new ArrayList<>();
            for (int i = 0; i < threads; i++) {
                int index = i;
                futures.add(
                        exec.submit(
                                (Callable<Boolean>)
                                        () -> {
                                            start.await();
                                            return call.run(index);
                                        }));
            }
            start.countDown();
            List<Boolean> results = new ArrayList<>();
            for (Future<Boolean> f : futures) {
                results.add(f.get(10, TimeUnit.SECONDS));
            }
            return results;
        } finally {
            exec.shutdownNow();
        }
    }

    /**
     * Delegate double whose first batch statement blocks until released, so a test can enqueue
     * callers while an owner is provably inside its flush.
     */
    private static final class BlockingStore extends ForwardingEventStore {
        final CountDownLatch entered = new CountDownLatch(1);
        final CountDownLatch release = new CountDownLatch(1);
        final List<List<UUID>> batches = java.util.Collections.synchronizedList(new ArrayList<>());
        private final Set<UUID> accepted = ConcurrentHashMap.newKeySet();
        private final AtomicInteger calls = new AtomicInteger();

        BlockingStore() {
            super(new InMemoryEventStore());
        }

        void acceptAll(List<UUID> ids) {
            accepted.addAll(ids);
        }

        @Override
        public Set<UUID> markProcessedAll(List<EventStore.ProcessedMark> marks, WorkerId workerId) {
            List<UUID> ids = marks.stream().map(EventStore.ProcessedMark::id).toList();
            batches.add(ids);
            if (calls.getAndIncrement() == 0) {
                entered.countDown();
                try {
                    release.await(10, TimeUnit.SECONDS);
                } catch (InterruptedException e) {
                    Thread.currentThread().interrupt();
                }
            }
            Set<UUID> applied = ConcurrentHashMap.newKeySet();
            for (UUID id : ids) {
                if (accepted.contains(id)) {
                    applied.add(id);
                }
            }
            return applied;
        }
    }

    /**
     * Delegate double: batch calls sleep to widen the group-commit window, record batch sizes and
     * apply marks against a preset accept-set (simulating per-row optimistic-lock verdicts).
     */
    private static final class SlowRecordingStore extends ForwardingEventStore {

        final AtomicInteger processedBatchCalls = new AtomicInteger();
        final ConcurrentLinkedQueue<Integer> processedBatchSizes = new ConcurrentLinkedQueue<>();
        private final ConcurrentLinkedQueue<UUID> processedMarks = new ConcurrentLinkedQueue<>();
        private final ConcurrentLinkedQueue<UUID> retryMarks = new ConcurrentLinkedQueue<>();
        private final Set<UUID> accepted = ConcurrentHashMap.newKeySet();
        private final long sleepMillis;
        volatile boolean failProcessed;

        SlowRecordingStore(long sleepMillis) {
            super(new InMemoryEventStore());
            this.sleepMillis = sleepMillis;
        }

        void acceptAll(List<UUID> ids) {
            accepted.addAll(ids);
        }

        List<UUID> allProcessedMarks() {
            return List.copyOf(processedMarks);
        }

        List<UUID> allRetryMarks() {
            return List.copyOf(retryMarks);
        }

        @Override
        public Set<UUID> markProcessedAll(List<EventStore.ProcessedMark> marks, WorkerId workerId) {
            processedBatchCalls.incrementAndGet();
            processedBatchSizes.add(marks.size());
            sleep();
            if (failProcessed) {
                throw new EventStoreException("batch finalize failed");
            }
            Set<UUID> applied = ConcurrentHashMap.newKeySet();
            for (EventStore.ProcessedMark mark : marks) {
                processedMarks.add(mark.id());
                if (accepted.contains(mark.id())) {
                    applied.add(mark.id());
                }
            }
            return applied;
        }

        @Override
        public Set<UUID> markForRetryAll(List<EventStore.RetryMark> marks, WorkerId workerId) {
            sleep();
            Set<UUID> applied = ConcurrentHashMap.newKeySet();
            for (EventStore.RetryMark mark : marks) {
                retryMarks.add(mark.id());
                if (accepted.contains(mark.id())) {
                    applied.add(mark.id());
                }
            }
            return applied;
        }

        private void sleep() {
            try {
                Thread.sleep(sleepMillis);
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
            }
        }
    }
}
