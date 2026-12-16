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

import io.github.bams22.outboxer.domain.ClaimedEvent;
import io.github.bams22.outboxer.domain.WorkerId;
import io.github.bams22.outboxer.spi.EventStore;
import io.github.bams22.outboxer.spi.LocalClaimRecovery;
import io.github.bams22.outboxer.spi.LocalClaimRecovery.Candidate;
import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.Collection;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Set;
import java.util.UUID;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ConcurrentMap;

/**
 * In-process map of events currently being processed by the dispatcher. The watchdog task walks
 * this registry every {@code watchdogInterval} and force-reclaims any entry whose {@code startedAt}
 * is older than {@code handlerMaxRuntime} — see ADR-0014.
 *
 * <p>A force-reclaimed entry does not simply disappear: the row is back in {@code PENDING}, but the
 * thread that was running the handler is only <em>asked</em> to stop (an interrupt via {@link
 * DispatchHandle}), and code blocked on a socket without a read timeout will ignore that. Such
 * entries move to the <em>abandoned</em> set, where they stay until the dispatch finally returns —
 * which is what {@link #abandonedCount()} exposes as an honest "threads that did not yield" signal.
 *
 * <p>Both sets are keyed per <em>dispatch</em>, not per event id: a force-reclaimed row goes back
 * to {@code PENDING} and is regularly re-claimed by this same JVM while the previous dispatch is
 * still running, so two dispatches of one event id can overlap. Bookkeeping keyed by id alone would
 * let the newer dispatch erase the record of the thread the older one is still burning.
 */
public final class InFlightRegistry {

    private final Set<ClaimedEvent> queued = new HashSet<>();

    public synchronized void queued(ClaimedEvent claim) {
        queued.add(claim);
    }

    public synchronized void dequeued(ClaimedEvent claim) {
        queued.remove(claim);
    }

    public synchronized void clearQueued() {
        queued.clear();
    }

    /**
     * Identity of the exact claim being recovered. A redelivery can reuse both worker and id.
     *
     * @param worker owner of the claim
     * @param id event id
     * @param version version at claim time
     */
    private record Attempt(WorkerId worker, UUID id, long version) {}

    private final Map<Attempt, CompletableFuture<Void>> reservations = new HashMap<>();

    /**
     * Keep blocking selection and guarded updates outside the monitor. Reserve only the selected
     * attempts still absent locally. A dispatch racing this reservation must wait for the verdict
     * before its ownership check. Single-phase adapters retain the synchronized fallback.
     */
    public int sweepAbandoned(EventStore store, Duration threshold, int limit, WorkerId workerId) {
        var recovery = store.localClaimRecovery();
        if (recovery.isEmpty()) {
            synchronized (this) {
                return store.sweepStaleOwned(threshold, limit, workerId, protectedIds());
            }
        }
        LocalClaimRecovery adapter = recovery.get();
        var candidates = adapter.find(threshold, limit, workerId, protectedIds());
        if (candidates.isEmpty()) return 0;
        var completed = new CompletableFuture<Void>();
        List<Candidate> reserved = new ArrayList<>();
        synchronized (this) {
            var protectedNow = protectedIds();
            for (var candidate : candidates) {
                if (protectedNow.contains(candidate.id())) continue;
                var key = new Attempt(workerId, candidate.id(), candidate.version());
                if (reservations.putIfAbsent(key, completed) == null) {
                    reserved.add(candidate);
                }
            }
        }
        if (reserved.isEmpty()) return 0;
        try {
            return adapter.reclaim(threshold, workerId, List.copyOf(reserved));
        } finally {
            synchronized (this) {
                for (var c : reserved) {
                    reservations.remove(new Attempt(workerId, c.id(), c.version()));
                }
            }
            completed.complete(null);
        }
    }

    private synchronized Set<UUID> protectedIds() {
        Set<UUID> ids = new HashSet<>();
        for (Entry entry : entries.values()) ids.add(entry.eventId());
        for (var claim : queued) ids.add(claim.id());
        return ids;
    }

    private final ConcurrentMap<DispatchHandle, Entry> entries = new ConcurrentHashMap<>();
    private final ConcurrentMap<DispatchHandle, Abandoned> abandoned = new ConcurrentHashMap<>();

    /**
     * Register one dispatch, keyed by its handle. A stale queued task cannot replace bookkeeping
     * for a newer attempt of the same event. Re-registering the same dispatch is idempotent.
     */
    public void register(Entry entry) {
        Objects.requireNonNull(entry, "entry must not be null");
        while (true) {
            CompletableFuture<Void> pending;
            synchronized (this) {
                pending =
                        reservations.isEmpty()
                                ? null
                                : reservations.get(
                                        new Attempt(
                                                entry.workerId(),
                                                entry.eventId(),
                                                entry.claimedVersion()));
                if (pending == null) {
                    entries.put(entry.handle(), entry);
                    return;
                }
            }
            pending.join();
        }
    }

    /**
     * Remove all bookkeeping for one finished dispatch — in-flight or already abandoned. No-op if
     * absent. Removes only this dispatch's own records: a newer dispatch of the same event id,
     * started after this one was force-reclaimed, keeps its place in the registry.
     */
    public void unregister(Entry entry) {
        Objects.requireNonNull(entry, "entry must not be null");
        entries.remove(entry.handle(), entry);
        abandoned.remove(entry.handle());
    }

    /**
     * Move an entry the watchdog has just force-reclaimed out of the in-flight set and into the
     * abandoned set. It is no longer a candidate for reclaim (its row belongs to whoever claims it
     * next), but its thread is still running the handler and still holds a slot of the type's
     * handler pool.
     *
     * @param entry the force-reclaimed dispatch
     * @param reclaimedAt clock time of the force-reclaim
     * @param interrupted whether the dispatching thread was interrupted
     */
    public void markAbandoned(Entry entry, Instant reclaimedAt, boolean interrupted) {
        Objects.requireNonNull(entry, "entry must not be null");
        Objects.requireNonNull(reclaimedAt, "reclaimedAt must not be null");
        if (!entries.remove(entry.handle(), entry)) {
            // The dispatch finished between the watchdog's snapshot and this call — nothing leaked.
            return;
        }
        abandoned.put(entry.handle(), new Abandoned(entry, reclaimedAt, interrupted));
        if (!entry.handle().isActive()) {
            // Raced with the dispatch's own cleanup: it deactivated (and possibly ran its
            // unregister, finding nothing here yet) while we were moving it across. No thread is
            // held, so undo — otherwise this entry would inflate the abandoned gauge forever.
            abandoned.remove(entry.handle());
        }
    }

    /** Snapshot of every currently in-flight entry; safe for iteration. */
    public Collection<Entry> snapshot() {
        return entries.values();
    }

    /** Snapshot of every force-reclaimed dispatch whose thread has not returned yet. */
    public Collection<Abandoned> abandonedSnapshot() {
        return abandoned.values();
    }

    /** Number of in-flight events at the time of the call. */
    public int size() {
        return entries.size();
    }

    /**
     * Number of in-flight events of the given type at the time of the call. O(in-flight), which is
     * bounded by the per-type pool budgets — cheap enough for a gauge read on scrape.
     */
    public int countByType(String eventType) {
        Objects.requireNonNull(eventType, "eventType must not be null");
        int count = 0;
        for (Entry entry : entries.values()) {
            if (entry.eventType().equals(eventType)) {
                count++;
            }
        }
        return count;
    }

    /** Number of force-reclaimed dispatches whose thread is still running. */
    public int abandonedCount() {
        return abandoned.size();
    }

    /** Number of force-reclaimed dispatches of the given type whose thread is still running. */
    public int abandonedCountByType(String eventType) {
        Objects.requireNonNull(eventType, "eventType must not be null");
        int count = 0;
        for (Abandoned a : abandoned.values()) {
            if (a.entry().eventType().equals(eventType)) {
                count++;
            }
        }
        return count;
    }

    /**
     * One in-flight record.
     *
     * @param eventId id of the event being processed
     * @param eventType its type
     * @param workerId worker JVM running the handler
     * @param claimedVersion version observed at claim time — echoed to {@code forceReclaim} if the
     *     watchdog fires
     * @param startedAt clock time the dispatcher invoked {@code handler.handle(...)}; used by the
     *     watchdog's staleness check
     * @param handle cancellation handle bound to the dispatching thread
     */
    public record Entry(
            UUID eventId,
            String eventType,
            WorkerId workerId,
            long claimedVersion,
            Instant startedAt,
            DispatchHandle handle) {

        public Entry {
            Objects.requireNonNull(eventId, "eventId must not be null");
            Objects.requireNonNull(eventType, "eventType must not be null");
            Objects.requireNonNull(workerId, "workerId must not be null");
            Objects.requireNonNull(startedAt, "startedAt must not be null");
            Objects.requireNonNull(handle, "handle must not be null");
        }
    }

    /**
     * A dispatch whose row was force-reclaimed while its thread kept running. The {@code reported}
     * flag is flipped by the watchdog the first time the grace period elapses, so a thread that
     * never returns produces exactly one alert instead of one per tick.
     */
    public static final class Abandoned {

        private final Entry entry;
        private final Instant reclaimedAt;
        private final boolean interrupted;
        private volatile boolean reported;

        Abandoned(Entry entry, Instant reclaimedAt, boolean interrupted) {
            this.entry = Objects.requireNonNull(entry, "entry must not be null");
            this.reclaimedAt = Objects.requireNonNull(reclaimedAt, "reclaimedAt must not be null");
            this.interrupted = interrupted;
        }

        public Entry entry() {
            return entry;
        }

        public Instant reclaimedAt() {
            return reclaimedAt;
        }

        /** Whether the dispatching thread was interrupted when the row was force-reclaimed. */
        public boolean interrupted() {
            return interrupted;
        }

        /**
         * Claim the one-shot right to report this dispatch as leaked.
         *
         * @return {@code true} for the first caller only
         */
        public synchronized boolean claimReport() {
            if (reported) {
                return false;
            }
            reported = true;
            return true;
        }
    }
}
