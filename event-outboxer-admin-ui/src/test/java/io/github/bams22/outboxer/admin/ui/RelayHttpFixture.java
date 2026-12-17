/*
 * Copyright the event-outboxer authors.
 *
 * Licensed under the Apache License, Version 2.0 (the "License");
 * you may not use this file except in compliance with the License.
 * You may obtain a copy of the License at
 *
 *     https://www.apache.org/licenses/LICENSE-2.0
 */
package io.github.bams22.outboxer.admin.ui;

import io.github.bams22.outboxer.spi.RelayAdmin;
import io.github.bams22.outboxer.spi.RelayJobs;
import java.time.Instant;
import java.time.temporal.ChronoUnit;
import java.util.List;
import java.util.NoSuchElementException;
import java.util.UUID;
import org.jspecify.annotations.Nullable;
import org.springframework.boot.test.context.TestConfiguration;
import org.springframework.context.annotation.Bean;

/**
 * Deterministic service for the two HTTP boundaries. Storage and dispatch use separate tests.
 */
@TestConfiguration(proxyBeanMethods = false)
class RelayHttpFixture {
    static final UUID ID = UUID.fromString("e223fc03-939c-48af-a9a2-4179df5d0810");
    static final Instant AT = Instant.parse("2026-03-01T10:00:00.123456Z");
    private static final UUID OLDER_ID = UUID.fromString("6d14afcc-6108-4fe9-adae-5d4c50603ee6");
    static final String FILTER =
            """
            {"source":"ARCHIVED","binding":"orders-out","from":"2026-03-01T10:00:00Z",
            "until":"2026-03-01T11:00:00Z","path":"orderPackageUuid","value":"demo"}
            """;
    static final String SEARCH = "{\"filter\":" + FILTER + "}";
    static final String PREPARE = "{\"requestId\":\"" + ID + "\",\"filter\":" + FILTER + "}";
    static final String COPY =
            """
            {"requestId":"c50cb742-7eef-43ba-ae66-be748eb8d257","filter":%s,
            "selection":[{"id":"%s","archivedAt":"%s"}]}
            """
                    .formatted(FILTER, ID, AT);

    @Bean
    RelayAdmin relayAdmin() {
        return new RelayAdmin() {
            @Override
            public Page search(Filter filter, int limit, Cursor after) {
                if (limit != 50
                        || !filter.binding().equals("orders-out")
                        || !"demo".equals(filter.value())) throw new AssertionError();
                return new Page(
                        List.of(new Row(ID, AT, AT, "k", "application/json", null, false)),
                        new Cursor(AT, ID),
                        1,
                        0,
                        Route.ALLOWED,
                        true);
            }

            @Override
            public List<Copy> republish(Filter filter, List<Selection> selection, UUID requestId) {
                if (!selection.equals(List.of(new Selection(ID, AT))))
                    throw new Conflict("Stale selection");
                return List.of(new Copy(ID, requestId));
            }
        };
    }

    @Bean
    RelayJobs relayJobs() {
        return new RelayJobs() {
            private final RelayAdmin.Filter originalFilter =
                    new RelayAdmin.Filter(
                            RelayAdmin.Source.ARCHIVED,
                            "orders-out",
                            AT.truncatedTo(ChronoUnit.HOURS),
                            AT.truncatedTo(ChronoUnit.HOURS).plusSeconds(3600),
                            "orderPackageUuid",
                            "demo",
                            false);

            @Override
            public int defaultRate() {
                return 42;
            }

            @Override
            public int maxRate() {
                return 200;
            }

            @Override
            public Job prepare(RelayAdmin.Filter filter, UUID requestId) {
                if (!filter.equals(originalFilter))
                    throw new IllegalArgumentException("Invalid filter");
                return entry(requestId, Status.PREPARING, defaultRate(), 0);
            }

            @Override
            public Job command(UUID id, long version, Action action, @Nullable Integer rate) {
                requireId(id);
                if (version != 3) throw new RelayAdmin.Conflict("Stale operation version");
                return entry(
                        id,
                        switch (action) {
                            case START, RESUME, RATE -> Status.RUNNING;
                            case PAUSE -> Status.PAUSED;
                            case CANCEL -> Status.CANCELLING;
                        },
                        rate == null ? defaultRate() : rate,
                        version + 1);
            }

            @Override
            public Job job(UUID id) {
                requireId(id);
                return entry(id, Status.READY, defaultRate(), 3);
            }

            @Override
            public List<Job> jobs(int limit, RelayAdmin.@Nullable Cursor after) {
                if (limit == 1) throw new AssertionError("Expected lookahead");
                Job older = entry(OLDER_ID, Status.COMPLETED, defaultRate(), 0, AT.minusSeconds(1));
                return after == null
                        ? List.of(job(ID), older)
                        : new RelayAdmin.Cursor(AT, ID).equals(after) ? List.of(older) : List.of();
            }

            @Override
            public List<Item> items(
                    UUID jobId,
                    int limit,
                    RelayAdmin.@Nullable Cursor after,
                    @Nullable ItemStatus status) {
                requireId(jobId);
                if (limit == 1) throw new AssertionError("Expected lookahead");
                if (status != null && status != ItemStatus.SELECTED) return List.of();
                Item older = new Item(OLDER_ID, AT.minusNanos(1000), null, ItemStatus.SELECTED);
                return after == null
                        ? List.of(new Item(ID, AT, null, ItemStatus.SELECTED), older)
                        : new RelayAdmin.Cursor(AT, ID).equals(after) ? List.of(older) : List.of();
            }

            private void requireId(UUID id) {
                if (!ID.equals(id)) throw new NoSuchElementException();
            }

            private Job entry(UUID id, Status status, int rate, long version) {
                return entry(id, status, rate, version, AT);
            }

            private Job entry(UUID id, Status status, int rate, long version, Instant createdAt) {
                return new Job(
                        id,
                        originalFilter,
                        status,
                        rate,
                        version,
                        0,
                        0,
                        0,
                        0,
                        0,
                        0,
                        0,
                        0,
                        createdAt,
                        AT,
                        null,
                        null);
            }
        };
    }
}
