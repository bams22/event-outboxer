/*
 * Copyright the event-outboxer authors.
 *
 * Licensed under the Apache License, Version 2.0 (the "License");
 * you may not use this file except in compliance with the License.
 * You may obtain a copy of the License at
 *
 *     https://www.apache.org/licenses/LICENSE-2.0
 */
package io.github.bams22.outboxer.spi;

import java.time.Duration;
import java.util.Comparator;
import java.util.List;
import java.util.Set;
import org.jspecify.annotations.Nullable;

/**
 * Read-only diagnostics for pending work on one instance. A peer can serve a type even if
 * the local instance has no poller for it.
 */
@FunctionalInterface
public interface OutboxDiagnostics {
    /**
     * List types with at least one pending row, including scheduled work and renamed types.
     * No event payloads are read. Counts and delays refer to the same (possibly cached) snapshot.
     */
    List<PendingType> pendingTypes();

    /**
     * @param eventType persisted event type
     * @param pending number of pending rows, including future work
     * @param oldestPendingRunAt earliest scheduled instant in ISO-8601 UTC, if available
     * @param overdueMillis age of the earliest due row at snapshot time, zero for future work
     * @param hasLocalPoller whether the local engine polls this type, null without an engine
     */
    record PendingType(
            String eventType,
            long pending,
            @Nullable String oldestPendingRunAt,
            @Nullable Long overdueMillis,
            @Nullable Boolean hasLocalPoller) {}

    /**
     * Build the same report for a live engine or a standalone admin surface.
     *
     * @param snapshot one consistent set of counts and timestamps
     * @param localTypes configured poller types, empty on publish-only nodes, null if unknown
     * @return pending rows grouped and sorted by event type
     */
    static List<PendingType> pendingTypes(
            OutboxMetricsSnapshot snapshot, @Nullable Set<String> localTypes) {
        return snapshot.perType().stream()
                .filter(stats -> stats.pending() > 0)
                .sorted(Comparator.comparing(OutboxMetricsSnapshot.EventTypeStats::eventType))
                .map(
                        stats -> {
                            var earliest = stats.oldestPendingRunAt();
                            return new PendingType(
                                    stats.eventType(),
                                    stats.pending(),
                                    earliest == null ? null : earliest.toString(),
                                    earliest == null
                                            ? null
                                            : Math.max(
                                                    0L,
                                                    Duration.between(earliest, snapshot.takenAt())
                                                            .toMillis()),
                                    localTypes == null
                                            ? null
                                            : localTypes.contains(stats.eventType()));
                        })
                .toList();
    }
}
