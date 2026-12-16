/*
 * Copyright the event-outboxer authors.
 *
 * Licensed under the Apache License, Version 2.0 (the "License");
 * you may not use this file except in compliance with the License.
 * You may obtain a copy of the License at
 *
 *     https://www.apache.org/licenses/LICENSE-2.0
 */
package io.github.bams22.outboxer.benchmark.report;

import static org.assertj.core.api.Assertions.assertThat;

import io.github.bams22.outboxer.benchmark.db.StorageState;
import io.github.bams22.outboxer.benchmark.db.TableWrites;
import io.github.bams22.outboxer.benchmark.scenario.PostgresRestart;
import io.github.bams22.outboxer.benchmark.scenario.Scenario;
import io.github.bams22.outboxer.benchmark.verify.ChaosEvent;
import io.github.bams22.outboxer.benchmark.verify.InvariantReport;
import java.time.Duration;
import java.time.Instant;
import java.util.List;
import org.junit.jupiter.api.Test;

class BenchmarkReportTest {

    private static final ChaosEvent KILL =
            new ChaosEvent(
                    ChaosEvent.Kind.WORKER_KILLED, Instant.EPOCH, 1_500, List.of("w0", "w1"), "");
    private static final ChaosEvent RESPAWN =
            new ChaosEvent(
                    ChaosEvent.Kind.WORKER_SPAWNED, Instant.EPOCH, 1_500, List.of("w3", "w4"), "");

    @Test
    void cleanDrainCannotHideAMissedFault() {
        assertThat(drained(Scenario.smoke()).passed()).isTrue();
        assertThat(drained(Scenario.crash()).passed()).isFalse();
        assertThat(drained(Scenario.pgRestart()).passed()).isFalse();
    }

    @Test
    void everyPlannedFaultMustFireAtItsTriggerWithWorkLeft() {
        Scenario crash = Scenario.crash();
        Scenario combined =
                crash.toBuilder()
                        .chaos(
                                crash.chaos().toBuilder()
                                        .postgresRestart(PostgresRestart.FAST)
                                        .postgresRestartAtProgress(0.4)
                                        .build())
                        .build();

        assertThat(drained(combined, KILL, RESPAWN).passed()).isFalse();
        assertThat(drained(combined, KILL, RESPAWN, restart(1_999)).passed()).isFalse();
        assertThat(drained(combined, KILL, RESPAWN, restart(2_000)).passed()).isTrue();
        assertThat(drained(combined, KILL, RESPAWN, restart(5_000)).passed()).isFalse();
    }

    @Test
    void killAndReplacementMustCoverThePlannedNumberOfWorkers() {
        ChaosEvent partialKill =
                new ChaosEvent(
                        ChaosEvent.Kind.WORKER_KILLED, Instant.EPOCH, 1_500, List.of("w0"), "");
        assertThat(drained(Scenario.crash(), partialKill, RESPAWN).passed()).isFalse();
        assertThat(drained(Scenario.crash(), KILL).passed()).isFalse();
        assertThat(drained(Scenario.crash(), KILL, RESPAWN).passed()).isTrue();
    }

    private static ChaosEvent restart(long progress) {
        return new ChaosEvent(
                ChaosEvent.Kind.POSTGRES_RESTARTED, Instant.EPOCH, progress, List.of(), "");
    }

    private static BenchmarkReport drained(Scenario scenario, ChaosEvent... chaos) {
        int events = scenario.events();
        LatencyStats latency = LatencyStats.of(new long[0]);
        return BenchmarkReport.builder()
                .target("event-outboxer")
                .scenario(scenario)
                .environment(BenchmarkReport.Environment.builder().build())
                .startedAt(Instant.EPOCH)
                .finishedAt(Instant.EPOCH.plusSeconds(1))
                .publish(new BenchmarkReport.PublishMetrics(events, Duration.ZERO, 0, latency))
                .processing(
                        new BenchmarkReport.ProcessingMetrics(
                                true,
                                events,
                                events,
                                Duration.ofSeconds(1),
                                events,
                                latency,
                                0,
                                ConcurrencyStats.of(List.of(), null)))
                .database(
                        new BenchmarkReport.DatabaseMetrics(
                                new TableWrites(0, 0, 0), 0, 0, 0, 0, null, null))
                .storage(new StorageState(0, 0))
                .invariants(InvariantReport.builder().published(events).succeeded(events).build())
                .chaos(List.of(chaos))
                .build();
    }
}
