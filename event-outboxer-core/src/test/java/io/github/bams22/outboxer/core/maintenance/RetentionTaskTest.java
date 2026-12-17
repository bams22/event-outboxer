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

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import io.github.bams22.outboxer.api.observer.OutboxListener;
import io.github.bams22.outboxer.api.observer.RetentionPurgedInfo;
import io.github.bams22.outboxer.core.config.RetentionConfig;
import io.github.bams22.outboxer.spi.Clock;
import io.github.bams22.outboxer.spi.DisabledRetention;
import io.github.bams22.outboxer.spi.DisabledRetentionPolicy;
import io.github.bams22.outboxer.spi.OutboxAdmin;
import io.github.bams22.outboxer.spi.contracts.support.StubOutboxAdmin;
import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.concurrent.atomic.AtomicInteger;
import org.jspecify.annotations.Nullable;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;

class RetentionTaskTest {

    @Test
    @DisplayName("a pass loops in batches until a short batch, per enabled dimension only")
    void sweepsUntilShortBatch() {
        // 2 full batches of 10 + a short batch of 3 in the archive; disabled retention off.
        AtomicInteger archiveRemaining = new AtomicInteger(23);
        AtomicInteger disabledCalls = new AtomicInteger();
        OutboxAdmin admin =
                new StubOutboxAdmin() {
                    @Override
                    public int purgeArchive(Instant archivedBefore, int limit) {
                        int purged = Math.min(limit, archiveRemaining.get());
                        archiveRemaining.addAndGet(-purged);
                        return purged;
                    }

                    @Override
                    public int purgeDisabled(@Nullable String type, Instant olderThan, int limit) {
                        disabledCalls.incrementAndGet();
                        return 0;
                    }
                };
        List<RetentionPurgedInfo> purgedInfos = new ArrayList<>();
        OutboxListener listener =
                new OutboxListener() {
                    @Override
                    public void onRetentionPurged(RetentionPurgedInfo info) {
                        purgedInfos.add(info);
                    }
                };
        RetentionTask task =
                new RetentionTask(
                        admin,
                        listener,
                        Clock.system(),
                        RetentionConfig.builder()
                                .archiveOlderThan(Duration.ofDays(30))
                                .disabledOlderThan(null)
                                .batchSize(10)
                                .interval(Duration.ofHours(1))
                                .build());

        task.run();

        assertThat(archiveRemaining).hasValue(0);
        assertThat(disabledCalls).hasValue(0);
        assertThat(purgedInfos).containsExactly(new RetentionPurgedInfo(23, 0));
    }

    @Test
    @DisplayName(
            "a failing archive sweep still runs the disabled sweep, reports partial progress, then"
                    + " propagates")
    void sweepFailurePropagatesAfterBothSweeps() {
        AtomicInteger disabledCalls = new AtomicInteger();
        OutboxAdmin admin =
                new RetentionAdmin() {
                    @Override
                    public int purgeArchive(Instant archivedBefore, int limit) {
                        throw new IllegalStateException("archive table missing (simulated)");
                    }

                    @Override
                    public int purgeExpiredDisabled(DisabledRetentionPolicy policy, int limit) {
                        return disabledCalls.incrementAndGet() == 1 ? 4 : 0;
                    }
                };
        List<RetentionPurgedInfo> purgedInfos = new ArrayList<>();
        RetentionTask task =
                new RetentionTask(
                        admin,
                        new OutboxListener() {
                            @Override
                            public void onRetentionPurged(RetentionPurgedInfo info) {
                                purgedInfos.add(info);
                            }
                        },
                        Clock.system(),
                        RetentionConfig.builder()
                                .archiveOlderThan(Duration.ofDays(30))
                                .disabledOlderThan(Duration.ofDays(90))
                                .batchSize(10)
                                .interval(Duration.ofHours(1))
                                .build());

        assertThatThrownBy(task::run)
                .isInstanceOf(IllegalStateException.class)
                .hasMessageContaining("archive table missing");

        assertThat(disabledCalls).hasValue(1);
        assertThat(purgedInfos).containsExactly(new RetentionPurgedInfo(0, 4));
    }

    @Test
    @DisplayName("RetentionConfig.disabled() reports not enabled")
    void disabledConfig() {
        assertThat(RetentionConfig.disabled().enabled()).isFalse();
        assertThat(
                        RetentionConfig.builder()
                                .archiveOlderThan(Duration.ofDays(1))
                                .disabledOlderThan(null)
                                .batchSize(10)
                                .interval(Duration.ofHours(1))
                                .build()
                                .enabled())
                .isTrue();
    }

    @Test
    void oneClockSampleAndOneBudgetForAllTypesPerPass() {
        var start = Instant.parse("2026-12-01T10:00:00Z");
        var reads = new AtomicInteger();
        Clock clock = () -> start.plusSeconds(reads.getAndIncrement());
        var batches = new ArrayList<DisabledRetentionPolicy>();
        var admin =
                new RetentionAdmin() {
                    @Override
                    public int purgeArchive(Instant threshold, int limit) {
                        assertThat(threshold).isEqualTo(start.minus(Duration.ofDays(1)));
                        return 0;
                    }

                    @Override
                    public int purgeExpiredDisabled(DisabledRetentionPolicy policy, int limit) {
                        batches.add(policy);
                        assertThat(limit).isEqualTo(2);
                        return limit;
                    }
                };
        var config =
                RetentionConfig.builder()
                        .disabledOlderThan(Duration.ofDays(30))
                        .archiveOlderThan(Duration.ofDays(1))
                        .disabledOlderThanPerType(
                                Map.of(
                                        "A",
                                        Duration.ofDays(7),
                                        "B",
                                        Duration.ZERO,
                                        "C",
                                        Duration.ofDays(180)))
                        .batchSize(2)
                        .interval(Duration.ofMinutes(30))
                        .build();
        var listener = new RecordingListener();
        new RetentionTask(admin, listener, clock, config).run();

        assertThat(reads).hasValue(1);
        assertThat(batches)
                .hasSize(16)
                .containsOnly(
                        new DisabledRetentionPolicy(
                                start.minus(Duration.ofDays(30)),
                                Map.of(
                                        "A",
                                        Optional.of(start.minus(Duration.ofDays(7))),
                                        "B",
                                        Optional.empty(),
                                        "C",
                                        Optional.of(start.minus(Duration.ofDays(180))))));
        assertThat(listener.reports).containsExactly(new RetentionPurgedInfo(0, 32));
    }

    @Test
    void overrideOnlyActivatesCleanupAndReportsCommittedBatchesOnFailure() {
        var calls = new AtomicInteger();
        var admin =
                new RetentionAdmin() {
                    @Override
                    public int purgeExpiredDisabled(DisabledRetentionPolicy policy, int limit) {
                        assertThat(policy.defaultBefore()).isNull();
                        assertThat(policy.expired("REMOVED_HANDLER", Instant.EPOCH)).isTrue();
                        assertThat(policy.expired("UNLISTED", Instant.EPOCH)).isFalse();
                        if (calls.incrementAndGet() == 2)
                            throw new IllegalStateException("second batch failed");
                        return limit;
                    }
                };
        var overrides = new HashMap<>(Map.of("REMOVED_HANDLER", Duration.ofHours(1)));
        var config = overridesOnly(overrides);
        overrides.clear();
        assertThat(config.enabled()).isTrue();
        var listener = new RecordingListener();
        var task = new RetentionTask(admin, listener, Clock.system(), config);
        assertThatThrownBy(task::run).hasMessage("second batch failed");
        assertThat(listener.reports).containsExactly(new RetentionPurgedInfo(0, 5));
    }

    @Test
    void refusesInvalidOverridesAndNeverUsesTheManualPurgeAsFallback() {
        assertThatThrownBy(() -> overridesOnly(Map.of(" ", Duration.ZERO)))
                .isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> overridesOnly(Map.of("x".repeat(129), Duration.ZERO)))
                .isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> overridesOnly(Map.of("A", Duration.ofSeconds(-1))))
                .isInstanceOf(IllegalArgumentException.class);
        var off = overridesOnly(Map.of("A", Duration.ZERO));
        assertThat(off.enabled()).isFalse();
        new RetentionTask(new StubOutboxAdmin(), new RecordingListener(), Clock.system(), off)
                .run();
        var legacy = new RetentionConfig(null, Duration.ofDays(10), 1, Duration.ofMinutes(1));
        assertThat(legacy.disabledOlderThanPerType()).isEmpty();
        assertThatThrownBy(
                        () ->
                                new RetentionTask(
                                        new StubOutboxAdmin(),
                                        new RecordingListener(),
                                        Clock.system(),
                                        legacy))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("DisabledRetention");
    }

    @Test
    void veryLongWindowsDoNotBlockOtherTypesOrLoseProgressFromTheOtherTable() {
        var forever = Duration.ofSeconds(Long.MAX_VALUE);
        var shortAge = Duration.ofHours(1);
        var reports = new RecordingListener();
        var admin =
                new RetentionAdmin() {
                    @Override
                    public int purgeArchive(Instant before, int limit) {
                        return Instant.EPOCH.isBefore(before) ? 1 : 0;
                    }

                    @Override
                    public int purgeExpiredDisabled(DisabledRetentionPolicy policy, int limit) {
                        assertThat(policy.expired("SHORT", Instant.EPOCH)).isTrue();
                        assertThat(policy.expired("LONG", Instant.EPOCH)).isFalse();
                        assertThat(policy.expired("UNLISTED", Instant.EPOCH)).isFalse();
                        return 1;
                    }
                };
        for (var archiveAge : List.of(shortAge, forever)) {
            var config =
                    new RetentionConfig(
                            archiveAge,
                            forever,
                            10,
                            Duration.ofHours(1),
                            Map.of("LONG", forever, "SHORT", shortAge));
            new RetentionTask(admin, reports, Clock.system(), config).run();
        }
        assertThat(reports.reports)
                .containsExactly(new RetentionPurgedInfo(1, 1), new RetentionPurgedInfo(0, 1));
    }

    @Test
    void usesStorageTimeOnceAcrossBatchesAndStillReportsArchiveWhenTheClockFails() {
        var dbTime = Instant.parse("2026-01-01T00:00:00Z");
        var readings = new AtomicInteger();
        var batches = new AtomicInteger();
        var admin =
                new RetentionAdmin() {
                    @Override
                    public Instant disabledRetentionTime(Instant engineTime) {
                        if (readings.incrementAndGet() > 1)
                            throw new IllegalStateException("database clock unavailable");
                        return dbTime;
                    }

                    @Override
                    public int purgeArchive(Instant before, int limit) {
                        return 1;
                    }

                    @Override
                    public int purgeExpiredDisabled(DisabledRetentionPolicy policy, int limit) {
                        assertThat(policy.defaultBefore())
                                .isEqualTo(dbTime.minus(Duration.ofHours(1)));
                        return batches.incrementAndGet() == 1 ? limit : 0;
                    }
                };
        var listener = new RecordingListener();
        var config =
                new RetentionConfig(
                        Duration.ofDays(30), Duration.ofHours(1), 2, Duration.ofMinutes(5));
        var task =
                new RetentionTask(admin, listener, () -> dbTime.plus(Duration.ofDays(100)), config);
        task.run();
        assertThat(readings).hasValue(1);
        assertThatThrownBy(task::run).hasMessage("database clock unavailable");
        assertThat(batches).hasValue(2);
        assertThat(listener.reports)
                .containsExactly(new RetentionPurgedInfo(1, 2), new RetentionPurgedInfo(1, 0));
    }

    private static RetentionConfig overridesOnly(Map<String, Duration> overrides) {
        return RetentionConfig.builder()
                .disabledOlderThanPerType(overrides)
                .batchSize(5)
                .interval(Duration.ofDays(1))
                .build();
    }

    private abstract static class RetentionAdmin extends StubOutboxAdmin
            implements DisabledRetention {}

    private static final class RecordingListener implements OutboxListener {
        private final List<RetentionPurgedInfo> reports = new ArrayList<>();

        @Override
        public void onRetentionPurged(RetentionPurgedInfo info) {
            reports.add(info);
        }
    }
}
