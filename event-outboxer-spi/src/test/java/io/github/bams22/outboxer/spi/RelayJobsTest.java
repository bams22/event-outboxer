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

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import java.time.Instant;
import java.util.UUID;
import org.junit.jupiter.api.Test;

class RelayJobsTest {
    @Test
    void capacityIsAtMostOneBatchAndNeverMoreThanTwoBatchesOutstanding() {
        assertThat(job(50, 0, 0).capacity()).isEqualTo(5);
        assertThat(job(50, 8, 0).capacity()).isEqualTo(2);
        assertThat(job(50, 18, 8).capacity()).isZero();
        assertThat(job(50, 18, 9).capacity()).isOne();
        assertThat(job(1, 20, 1).capacity()).isZero();
        assertThat(job(1, 0, 0).capacity()).isOne();
        assertThat(job(500, 0, 0).capacity()).isEqualTo(50);
        assertThat(job(50000, 0, 0).capacity()).isEqualTo(100);
        assertThat(job(50000, 200, 0).capacity()).isZero();
    }

    @Test
    void acknowledgedButStillActiveCopiesOccupyCapacityUntilFinalization() {
        var running = job(50, 20, 15);
        assertThat(running.capacity(5)).isZero();
        assertThat(running.capacity(3)).isEqualTo(2);
        assertThat(running.capacity(0)).isEqualTo(5);
    }

    @Test
    void startAndRateRequireAnExplicitPositiveRateBelowTheConfiguredCeiling() {
        RelayJobs.validateCommand(0, RelayJobs.Action.START, 500, 500);
        RelayJobs.validateCommand(1, RelayJobs.Action.PAUSE, null, 500);
        assertThatThrownBy(() -> RelayJobs.validateCommand(0, RelayJobs.Action.RATE, 501, 500))
                .isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> RelayJobs.validateCommand(0, RelayJobs.Action.START, null, 500))
                .isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> RelayJobs.validateCommand(0, RelayJobs.Action.RESUME, 50, 500))
                .isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> RelayJobs.validateCommand(0, RelayJobs.Action.START, 0, 500))
                .isInstanceOf(IllegalArgumentException.class);
    }

    private static RelayJobs.Job job(int rate, long queued, long acked) {
        Instant now = Instant.EPOCH;
        var filter =
                new RelayAdmin.Filter(
                        RelayAdmin.Source.ARCHIVED,
                        "orders",
                        now,
                        now.plusSeconds(1),
                        null,
                        null,
                        false);
        return new RelayJobs.Job(
                UUID.randomUUID(),
                filter,
                RelayJobs.Status.RUNNING,
                rate,
                1,
                1000,
                0,
                1000,
                queued,
                acked,
                0,
                0,
                0,
                now,
                now,
                now,
                null);
    }
}
