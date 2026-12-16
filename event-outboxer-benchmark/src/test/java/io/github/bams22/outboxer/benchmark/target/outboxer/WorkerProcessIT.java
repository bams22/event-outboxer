/*
 * Copyright the event-outboxer authors.
 *
 * Licensed under the Apache License, Version 2.0 (the "License");
 * you may not use this file except in compliance with the License.
 * You may obtain a copy of the License at
 *
 *     https://www.apache.org/licenses/LICENSE-2.0
 */
package io.github.bams22.outboxer.benchmark.target.outboxer;

import static org.assertj.core.api.Assertions.assertThat;

import io.github.bams22.outboxer.benchmark.BenchmarkOptions;
import io.github.bams22.outboxer.benchmark.BenchmarkRunner;
import io.github.bams22.outboxer.benchmark.db.DatabaseHandle;
import io.github.bams22.outboxer.benchmark.db.PgProbe;
import io.github.bams22.outboxer.benchmark.scenario.Scenario;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Duration;
import java.time.Instant;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

class WorkerProcessIT {

    @Test
    void workerCannotStartPollingBeforeTheDriverReleasesTheFleet(@TempDir Path workDir)
            throws Exception {
        try (DatabaseHandle db =
                DatabaseHandle.testcontainers(BenchmarkOptions.parse().postgresImage())) {
            PgProbe probe = new PgProbe(db.coordinates());
            Path ready = workDir.resolve("worker.ready");
            Path spec = workDir.resolve("worker.json");
            new WorkerSpec(db.coordinates(), null, Scenario.crash(), "worker", ready.toString())
                    .write(spec);
            Process worker =
                    new ProcessBuilder(
                                    Path.of(System.getProperty("java.home"), "bin", "java")
                                            .toString(),
                                    "-cp",
                                    System.getProperty("java.class.path"),
                                    BenchmarkRunner.class.getName(),
                                    BenchmarkRunner.ROLE_ARG + "worker",
                                    BenchmarkRunner.SPEC_ARG + spec)
                            .redirectErrorStream(true)
                            .redirectOutput(workDir.resolve("worker.log").toFile())
                            .start();
            try {
                awaitMarker(worker, ready);
                // The engine registers itself before starting its pollers.
                assertThat(probe.rowCount(OutboxerTarget.SCHEMA + ".workers")).isZero();
                worker.getOutputStream().write(WorkerProcess.START);
                worker.getOutputStream().flush();
                awaitMarker(worker, workDir.resolve("worker.started"));
                assertThat(probe.rowCount(OutboxerTarget.SCHEMA + ".workers")).isOne();
            } finally {
                worker.getOutputStream().close();
                if (!worker.waitFor(Duration.ofSeconds(10))) {
                    worker.destroyForcibly();
                }
            }
        }
    }

    private static void awaitMarker(Process worker, Path marker) throws InterruptedException {
        Instant deadline = Instant.now().plusSeconds(90);
        while (!Files.exists(marker) && Instant.now().isBefore(deadline)) {
            assertThat(worker.waitFor(Duration.ofMillis(50))).as("worker exited early").isFalse();
        }
        assertThat(marker).exists();
    }
}
