/*
 * Copyright the event-outboxer authors.
 *
 * Licensed under the Apache License, Version 2.0 (the "License");
 * you may not use this file except in compliance with the License.
 * You may obtain a copy of the License at
 *
 *     https://www.apache.org/licenses/LICENSE-2.0
 */
package io.github.bams22.outboxer.storage.postgres;

import static io.github.bams22.outboxer.storage.postgres.PostgresTestEnvironment.connectionSupplier;
import static io.github.bams22.outboxer.storage.postgres.PostgresTestEnvironment.dataSource;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import io.github.bams22.outboxer.domain.WorkerId;
import io.github.bams22.outboxer.spi.Clock;
import io.github.bams22.outboxer.spi.DisabledRetention;
import io.github.bams22.outboxer.spi.DisabledRetentionPolicy;
import io.github.bams22.outboxer.spi.MetricsSnapshotCache;
import io.github.bams22.outboxer.spi.RelayAdmin.Conflict;
import io.github.bams22.outboxer.spi.RelayAdmin.Copy;
import io.github.bams22.outboxer.spi.RelayAdmin.Cursor;
import io.github.bams22.outboxer.spi.RelayAdmin.Filter;
import io.github.bams22.outboxer.spi.RelayAdmin.Selection;
import io.github.bams22.outboxer.spi.RelayAdmin.Source;
import io.github.bams22.outboxer.spi.RelayJobStore;
import io.github.bams22.outboxer.spi.RelayJobStore.Permit;
import io.github.bams22.outboxer.spi.RelayJobs.Action;
import io.github.bams22.outboxer.spi.RelayJobs.Item;
import io.github.bams22.outboxer.spi.RelayJobs.ItemStatus;
import io.github.bams22.outboxer.spi.RelayJobs.Job;
import io.github.bams22.outboxer.spi.RelayJobs.Status;
import java.sql.Connection;
import java.sql.SQLException;
import java.time.Instant;
import java.util.List;
import java.util.Map;
import java.util.NoSuchElementException;
import java.util.UUID;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

class PostgresRelayJobStoreIT {
    private static final UUID JOB = id(1234);
    private static final Instant AT = Instant.parse("2026-01-03T11:00:00.123456Z");
    private static final WorkerId OWNER = new WorkerId("owner");
    private static final Filter FILTER =
            new Filter(
                    Source.ARCHIVED,
                    "orders",
                    AT.minusNanos(7),
                    Instant.parse("2100-01-01T00:00:00Z"),
                    "order.package",
                    "42",
                    true);
    private static final Selection FIRST = new Selection(id(1), AT);
    private static final Selection SECOND = new Selection(id(2), AT);
    private Connection conn;
    private RelayJobStore jobs;

    @BeforeEach
    void openTransaction() throws SQLException {
        PostgresTestEnvironment.truncate();
        conn = dataSource().getConnection();
        jobs = using(conn);
    }

    @AfterEach
    void closeTransaction() throws SQLException {
        conn.rollback();
        conn.close();
    }

    @Test
    void prepareIsIdempotentAcrossSessionsAndReservesOneActiveJobPerBinding() throws Exception {
        var job = jobs.prepare(FILTER, JOB, 50);
        assertThat(job.filter()).isEqualTo(FILTER);
        assertThat(job.status()).isEqualTo(Status.PREPARING);
        var duplicate =
                PostgresTestEnvironment.overlap(
                        conn, true, other -> using(other).prepare(FILTER, JOB, 100));
        assertThat(duplicate).isEqualTo(job);
        var different =
                new Filter(Source.ARCHIVED, "orders", AT, AT.plusSeconds(5), null, null, false);
        assertThatThrownBy(() -> jobs.prepare(different, JOB, 50)).isInstanceOf(Conflict.class);
        assertThatThrownBy(() -> jobs.prepare(FILTER, id(99), 50)).isInstanceOf(Conflict.class);
        assertThat(jobs.command(JOB, job.version(), Action.CANCEL, null).status())
                .isEqualTo(Status.CANCELLED);
        var next = jobs.prepare(FILTER, id(99), 100);
        assertThat(jobs.jobs(1, null)).containsExactly(next);
        assertThat(jobs.jobs(1, new Cursor(next.createdAt(), next.id())))
                .extracting(Job::id)
                .containsExactly(JOB);
    }

    @Test
    void preparationCheckpointsWithItsListAndResumesWithoutBlockingOnAnotherWorker()
            throws Exception {
        jobs.prepare(FILTER, JOB, 50);
        conn.commit();
        var work = jobs.poll();
        assertThat(work.until()).isBefore(FILTER.until());
        assertThat(work.cursor()).isNull();
        jobs.append(JOB, new Cursor(AT, id(2)), 3, List.of(SECOND));
        conn.rollback();
        assertThat(jobs.items(JOB, 10, null, null)).isEmpty();
        var retry = jobs.poll();
        assertThat(retry.cursor()).isNull();
        assertThat(retry.until()).isEqualTo(work.until());
        jobs.append(JOB, new Cursor(AT, id(2)), 3, List.of(SECOND));
        var skipped = PostgresTestEnvironment.overlap(conn, false, other -> using(other).poll());
        assertThat(skipped).isNull();
        assertThat(jobs.poll().cursor()).isEqualTo(new Cursor(AT, id(2)));
        jobs.append(JOB, null, 1, List.of(FIRST));
        assertThat(jobs.poll()).isNull();
        var ready = jobs.job(JOB);
        assertThat(ready.status()).isEqualTo(Status.READY);
        assertThat(ready.inspected()).isEqualTo(4);
        assertThat(ready.selected()).isEqualTo(2);
        assertThat(ready.excluded()).isEqualTo(2);
        assertThat(jobs.items(JOB, 1, null, ItemStatus.SELECTED))
                .extracting(Item::sourceId)
                .containsExactly(id(2));
        assertThat(jobs.items(JOB, 1, new Cursor(AT, id(2)), null))
                .extracting(Item::sourceId)
                .containsExactly(id(1));
        assertThatThrownBy(() -> jobs.command(JOB, ready.version(), Action.PAUSE, null))
                .isInstanceOf(Conflict.class);
        var started = jobs.command(JOB, ready.version(), Action.START, 50);
        assertThat(started.startedAt()).isNotNull();
        assertThatThrownBy(() -> jobs.command(JOB, ready.version(), Action.START, 50))
                .isInstanceOf(Conflict.class);
        assertThat(jobs.poll().job().id()).isEqualTo(JOB);
        assertThat(jobs.next(JOB, 1)).hasSize(1);
    }

    @Test
    void cancellationDrainsExistingCopiesAndPreservesTheConfirmedOutcome() throws SQLException {
        var running = start(50);
        stage(1, 11);
        jobs.enqueued(JOB, List.of(), List.of(id(2)));
        var paused = jobs.command(JOB, running.version(), Action.PAUSE, null);
        assertThat(jobs.poll()).isNull();
        assertThat(permit(11)).isEqualTo(Permit.PAUSED);
        var cancelling = jobs.command(JOB, paused.version(), Action.CANCEL, null);
        assertThat(cancelling.status()).isEqualTo(Status.CANCELLING);
        assertThatThrownBy(() -> jobs.prepare(FILTER, id(99), 50)).isInstanceOf(Conflict.class);
        assertThat(permit(11)).isEqualTo(Permit.ALLOW);
        jobs.acknowledge(id(11));
        jobs.acknowledge(id(11));
        assertThat(permit(11)).isEqualTo(Permit.ACKNOWLEDGED);
        assertThat(jobs.poll()).isNull();
        assertThat(jobs.job(JOB).status()).isEqualTo(Status.CANCELLING);
        assertThat(archive().markProcessed(id(11), OWNER, 1)).isTrue();
        due();
        assertThat(jobs.poll()).isNull();
        var done = jobs.job(JOB);
        assertThat(done.status()).isEqualTo(Status.CANCELLED);
        assertThat(done.skipped()).isOne();
        assertThat(done.queued()).isOne();
        assertThat(done.acknowledged()).isOne();
        assertThat(jobs.items(JOB, 10, null, ItemStatus.SKIPPED))
                .extracting(Item::sourceId)
                .containsExactly(id(2));
        assertThat(jobs.items(JOB, 10, null, ItemStatus.ACKNOWLEDGED))
                .extracting(Item::eventId)
                .containsExactly(id(11));
    }

    @Test
    void staleOrMissingClaimsNeverConsumeAPermitAndSpeedUpdatesDoNotRefillTheSlot()
            throws SQLException {
        start(20);
        stage(1, 11);
        freezeClock();
        assertThat(jobs.permit(id(11), OWNER, 2, "orders")).isEqualTo(Permit.STOP);
        assertThat(jobs.permit(id(11), new WorkerId("other"), 1, "orders")).isEqualTo(Permit.STOP);
        assertThat(jobs.permit(id(11), OWNER, 1, "other")).isEqualTo(Permit.STOP);
        assertThat(permit(99)).isEqualTo(Permit.STOP);
        assertThat(permit(11)).isEqualTo(Permit.ALLOW);
        assertThat(permit(11)).isEqualTo(Permit.ALLOW);
        assertThat(permit(11)).isEqualTo(Permit.DEFER);
        var updated = jobs.command(JOB, jobs.job(JOB).version(), Action.RATE, 30);
        assertThat(permit(11)).isEqualTo(Permit.ALLOW);
        var paused = jobs.command(JOB, updated.version(), Action.PAUSE, null);
        jobs.command(JOB, paused.version(), Action.RESUME, null);
        assertThat(permit(11)).isEqualTo(Permit.DEFER);
        sql("SET LOCAL test.slot = '1000'");
        assertThat(permit(11)).isEqualTo(Permit.ALLOW);
        assertThat(permit(11)).isEqualTo(Permit.ALLOW);
        assertThat(permit(11)).isEqualTo(Permit.ALLOW);
        assertThat(permit(11)).isEqualTo(Permit.DEFER);
    }

    @Test
    void startingAnotherJobForTheSameBindingDoesNotRestoreTheCurrentQuota() throws SQLException {
        var first = start(10);
        stage(1, 11);
        freezeClock();
        assertThat(permit(11)).isEqualTo(Permit.ALLOW);
        jobs.acknowledge(id(11));
        assertThat(archive().markProcessed(id(11), OWNER, 1)).isTrue();
        jobs.command(JOB, first.version(), Action.CANCEL, null);
        var next = id(2);
        jobs.prepare(FILTER, next, 10);
        jobs.append(next, null, 1, List.of(SECOND));
        jobs.command(next, jobs.job(next).version(), Action.START, 10);
        stage(next, 2, 12);
        assertThat(permit(12)).isEqualTo(Permit.DEFER);
        sql("SET LOCAL test.slot = '1'");
        assertThat(permit(12)).isEqualTo(Permit.ALLOW);
    }

    @Test
    void lowerCeilingImmediatelyRestrictsPermitsAndPersistsOnTheNextPass() throws SQLException {
        var running = start(50);
        stage(1, 11);
        freezeClock();
        assertThat(jobs.permit(id(11), OWNER, 1, "orders", 20)).isEqualTo(Permit.ALLOW);
        assertThat(jobs.permit(id(11), OWNER, 1, "orders", 20)).isEqualTo(Permit.ALLOW);
        assertThat(jobs.permit(id(11), OWNER, 1, "orders", 20)).isEqualTo(Permit.DEFER);
        assertThat(jobs.poll(20)).isNull();
        var reduced = jobs.poll(20).job();
        assertThat(reduced.rate()).isEqualTo(20);
        assertThat(reduced.version()).isEqualTo(running.version() + 1);
        assertThat(jobs.job(JOB)).isEqualTo(reduced);
        assertThat(permit(11)).isEqualTo(Permit.DEFER);
        var cancelling = jobs.command(JOB, reduced.version(), Action.CANCEL, null);
        assertThat(jobs.poll(10)).isNull();
        var draining = jobs.job(JOB);
        assertThat(draining.rate()).isEqualTo(10);
        assertThat(draining.version()).isEqualTo(cancelling.version() + 1);
        assertThat(draining.status()).isEqualTo(Status.CANCELLING);
        assertThat(jobs.poll(500)).isNull();
        assertThat(jobs.job(JOB).version()).isEqualTo(draining.version());
        assertThat(jobs.job(JOB).rate()).isEqualTo(10);
    }

    @Test
    void persistingTheCeilingBeforeNewWorkKeepsTheFailureVersionAfterRollback()
            throws SQLException {
        start(50);
        conn.commit();
        assertThat(jobs.poll(20)).isNull();
        conn.commit();
        var next = jobs.poll(20);
        conn.rollback();
        jobs.fail(JOB, next.job().version(), "invalid binding");
        assertThat(jobs.job(JOB).status()).isEqualTo(Status.FAILED);
    }

    @Test
    void workAndPermitsRequireReadCommittedOnTheSameConnection() throws SQLException {
        conn.setTransactionIsolation(Connection.TRANSACTION_REPEATABLE_READ);
        assertThatThrownBy(() -> jobs.prepare(FILTER, JOB, 50))
                .isInstanceOf(IllegalStateException.class)
                .hasMessageContaining("READ COMMITTED");
        conn.setAutoCommit(true);
        assertThatThrownBy(jobs::poll).isInstanceOf(IllegalStateException.class);
        conn.setAutoCommit(false);
    }

    @Test
    void twoWorkersShareTheSameSlotForDistinctCopiesAndRetries() throws Exception {
        start(10);
        stage(1, 11);
        stage(2, 12);
        conn.commit();
        freezeClock();
        conn.commit();
        try {
            sql("SET LOCAL search_path TO event_outboxer,pg_catalog");
            sql("SET LOCAL test.slot = '1'");
            assertThat(permit(11)).isEqualTo(Permit.ALLOW);
            var blocked =
                    PostgresTestEnvironment.overlap(
                            conn,
                            true,
                            other -> {
                                var second = using(other);
                                try (var st = other.createStatement()) {
                                    st.execute(
                                            "SET LOCAL search_path TO event_outboxer,pg_catalog");
                                    st.execute("SET LOCAL test.slot = '1'");
                                }
                                return second.permit(id(12), OWNER, 1, "orders");
                            });
            assertThat(blocked).isEqualTo(Permit.DEFER);
        } finally {
            conn.rollback();
            sql("DROP FUNCTION event_outboxer.clock_timestamp()");
            conn.commit();
        }
    }

    @ParameterizedTest
    @ValueSource(ints = {1, 7, 10, 13, 50, 500})
    void everyFullSecondAdmitsExactlyTheConfiguredNumberWithoutAccumulatingIdleSlots(int rate)
            throws SQLException {
        start(rate);
        stage(1, 11);
        freezeClock();
        for (int second : List.of(0, 1, 1000)) {
            int total = 0;
            for (int tenth = 0; tenth < 10; tenth++) {
                sql("SET LOCAL test.slot='" + (second * 10 + tenth) + "'");
                int count = 0;
                while (permit(11) == Permit.ALLOW) {
                    assertThat(++count).isLessThanOrEqualTo((rate + 9) / 10);
                }
                total += count;
            }
            assertThat(total).isEqualTo(rate);
        }
    }

    @Test
    void enqueueAndItsSourceMappingRollBackTogether() throws SQLException {
        start(50);
        conn.commit();
        stage(1, 11);
        conn.rollback();
        assertThat(jobs.job(JOB).queued()).isZero();
        assertThat(jobs.next(JOB, 10)).containsExactly(FIRST, SECOND);
        assertThat(jobs.items(JOB, 10, null, ItemStatus.QUEUED)).isEmpty();
        stage(1, 12);
        assertThat(permit(11)).isEqualTo(Permit.STOP);
        assertThat(jobs.next(JOB, 10)).containsExactly(SECOND);
    }

    @Test
    void acknowledgedCopiesStillInTheQueueUseSpaceUntilArchivedOrDisabled() throws SQLException {
        jobs.prepare(FILTER, JOB, 10);
        jobs.append(JOB, null, 3, List.of(FIRST, SECOND, new Selection(id(3), AT)));
        var running = jobs.command(JOB, jobs.job(JOB).version(), Action.START, 10);
        stage(1, 11);
        stage(2, 12);
        jobs.acknowledge(id(11));
        jobs.acknowledge(id(12));
        assertThat(archive().markProcessed(id(11), OWNER, 9)).isFalse();
        assertThat(archive().markForRetry(id(12), OWNER, 1, "retry", AT)).isTrue();
        conn.commit();
        assertThat(jobs.poll()).isNull();
        assertThat(jobs.job(JOB).acknowledged()).isEqualTo(2);
        assertThat(permit(11)).isEqualTo(Permit.ACKNOWLEDGED);
        assertThat(archive().markProcessed(id(11), OWNER, 1)).isTrue();
        due();
        var work = jobs.poll();
        assertThat(work.finalizing()).isOne();
        assertThat(work.job().capacity(work.finalizing())).isOne();
        assertThat(jobs.command(JOB, running.version(), Action.CANCEL, null).status())
                .isEqualTo(Status.CANCELLING);
        assertThatThrownBy(() -> jobs.prepare(FILTER, id(99), 50)).isInstanceOf(Conflict.class);
        sql("UPDATE event_outboxer.events SET status='DISABLED'");
        assertThat(jobs.poll()).isNull();
        var done = jobs.job(JOB);
        assertThat(done.status()).isEqualTo(Status.CANCELLED);
        assertThat(done.acknowledged()).isEqualTo(2);
        assertThat(done.failed()).isZero();
    }

    @Test
    void failRechecksRolledBackReconciliationBeforeReleasingTheBinding() throws SQLException {
        var running = start(50);
        stage(1, 11);
        sql("DELETE FROM event_outboxer.events");
        conn.commit();
        assertThat(jobs.poll().job().unknown()).isOne();
        conn.rollback();
        jobs.fail(JOB, running.version(), "invalid binding");
        var failed = jobs.job(JOB);
        assertThat(failed.unknown()).isOne();
        assertThat(failed.status()).isEqualTo(Status.FAILED);
        assertThat(failed.error()).isEqualTo("invalid binding");
    }

    @Test
    void failureDrainsUnfinishedCopiesBeforeReleasingTheBinding() throws SQLException {
        var running = start(50);
        stage(1, 11);
        stage(2, 12);
        jobs.acknowledge(id(11));
        jobs.fail(JOB, running.version(), "invalid binding");
        assertThat(jobs.job(JOB).status()).isEqualTo(Status.CANCELLING);
        assertThat(jobs.poll()).isNull();
        assertThat(permit(11)).isEqualTo(Permit.ACKNOWLEDGED);
        assertThat(permit(12)).isEqualTo(Permit.ALLOW);
        jobs.acknowledge(id(12));
        assertThat(archive().markProcessed(id(12), OWNER, 1)).isTrue();
        due();
        assertThat(jobs.poll()).isNull();
        assertThat(jobs.job(JOB).status()).isEqualTo(Status.CANCELLING);
        assertThat(archive().markProcessed(id(11), OWNER, 1)).isTrue();
        due();
        assertThat(jobs.poll()).isNull();
        var failed = jobs.job(JOB);
        assertThat(failed.status()).isEqualTo(Status.FAILED);
        assertThat(failed.error()).isEqualTo("invalid binding");
        assertThat(failed.acknowledged()).isEqualTo(2);
        assertThat(jobs.prepare(FILTER, id(99), 50).status()).isEqualTo(Status.PREPARING);
    }

    @Test
    void largeSelectionsUseBoundedReadsAndRetainTheOriginalArchiveTime() throws SQLException {
        // Use -Doutboxer.test.bulk.rows=1000000 for the full storage exercise.
        int size = Integer.getInteger("outboxer.test.bulk.rows", 2000);
        sql(
                """
                INSERT INTO event_outboxer.event_archive
                   (id,event_type,payload,payload_class,payload_format,priority,attempts,created_at,run_at,archived_by,archived_at)
                SELECT gen_random_uuid(),'outboxer-stream-relay','{"binding":"orders","textPayload":"{}"}'::jsonb,
                    'Envelope','jackson-json',0,1,now(),now(),'worker',
                    timestamptz '2026-01-03T11:00:00.123456Z'+(n-1)*interval '1 microsecond'
                FROM generate_series(1,%d) n
                """
                        .formatted(size));
        sql("ANALYZE event_outboxer.event_archive");
        var archive =
                new PostgresRelayStore(
                        connectionSupplier(conn), PostgresStorageProperties.defaults());
        var filter =
                new Filter(Source.ARCHIVED, "orders", AT, AT.plusSeconds(86400), null, null, false);
        jobs.prepare(filter, JOB, 50);
        conn.commit();
        int pages = 0;
        while (true) {
            var work = jobs.poll();
            var candidates =
                    archive.candidates(
                            "orders", Source.ARCHIVED, AT, work.until(), work.cursor(), 500);
            var cursor = candidates.size() < 500 ? null : candidates.getLast().cursor();
            var matches =
                    candidates.stream().map(c -> new Selection(c.id(), c.archivedAt())).toList();
            jobs.append(JOB, cursor, candidates.size(), matches);
            conn.commit();
            assertThat(++pages).isLessThanOrEqualTo(size / 500 + 1);
            if (cursor == null) break;
        }
        var ready = jobs.job(JOB);
        assertThat(ready.selected()).isEqualTo(size);
        assertThat(ready.queued()).isZero();
        assertThat(ready.status()).isEqualTo(Status.READY);
        assertThat(jobs.next(JOB, 5))
                .hasSize(5)
                .first()
                .extracting(Selection::archivedAt)
                .isEqualTo(AT);
        jobs.command(JOB, ready.version(), Action.CANCEL, null);
        sql("UPDATE event_outboxer.relay_jobs SET finished_at=now()-interval '169 hours'");
        assertThat(jobs.cleanup()).isEqualTo(1000);
        assertThat(jobs.job(JOB).status()).isEqualTo(Status.CANCELLED);
    }

    @Test
    void automaticRetentionWaitsForReconciliationToRecordFailures() throws SQLException {
        start(50);
        stage(1, 11);
        stage(2, 12);
        sql("UPDATE event_outboxer.events SET status='DISABLED'");
        DisabledRetention retention =
                new PostgresOutboxAdmin(
                        connectionSupplier(conn),
                        PostgresStorageProperties.defaults(),
                        MetricsSnapshotCache.noop());
        var policy = new DisabledRetentionPolicy(Instant.parse("2100-01-01T00:00:00Z"), Map.of());
        assertThat(retention.purgeExpiredDisabled(policy, 10)).isZero();
        assertThat(jobs.poll()).isNull();
        assertThat(jobs.job(JOB).failed()).isEqualTo(2);
        assertThat(jobs.job(JOB).unknown()).isZero();
        assertThat(retention.purgeExpiredDisabled(policy, 10)).isEqualTo(2);
    }

    @Test
    void failuresAndMissingCopiesWithoutConfirmationsAreDistinct() throws SQLException {
        start(50);
        stage(1, 11);
        stage(2, 12);
        sql("DELETE FROM event_outboxer.events WHERE id='" + id(11) + "'");
        sql("UPDATE event_outboxer.events SET status='DISABLED'");
        assertThat(jobs.poll()).isNull();
        var job = jobs.job(JOB);
        assertThat(job.status()).isEqualTo(Status.COMPLETED);
        assertThat(job.failed()).isOne();
        assertThat(job.unknown()).isOne();
        assertThat(job.acknowledged()).isZero();
        assertThat(jobs.items(JOB, 10, null, null))
                .extracting(Item::status)
                .containsExactly(ItemStatus.FAILED, ItemStatus.UNKNOWN);
        jobs.acknowledge(id(11));
        jobs.acknowledge(id(11));
        jobs.acknowledge(id(12));
        jobs.acknowledge(id(12));
        var confirmed = jobs.job(JOB);
        assertThat(confirmed.status()).isEqualTo(Status.COMPLETED);
        assertThat(confirmed.version()).isEqualTo(job.version());
        assertThat(confirmed.failed()).isZero();
        assertThat(confirmed.unknown()).isZero();
        assertThat(confirmed.acknowledged()).isEqualTo(2);
        assertThat(jobs.items(JOB, 10, null, null))
                .extracting(Item::status)
                .containsOnly(ItemStatus.ACKNOWLEDGED);
    }

    @Test
    void cleanupOnlyRemovesTerminalJobsAfterTheRetentionPeriod() throws SQLException {
        var preparing = jobs.prepare(FILTER, JOB, 50);
        jobs.fail(JOB, preparing.version() + 1, "stale error");
        assertThat(jobs.job(JOB).status()).isEqualTo(Status.PREPARING);
        jobs.append(JOB, new Cursor(AT, id(1)), 1, List.of(FIRST));
        jobs.fail(JOB, preparing.version(), "unavailable");
        assertThat(jobs.job(JOB).error()).isEqualTo("unavailable");
        assertThat(jobs.cleanup()).isZero();
        sql("UPDATE event_outboxer.relay_jobs SET finished_at = now() - interval '169 hours'");
        jobs.prepare(FILTER, id(9), 50);
        assertThat(jobs.cleanup()).isPositive();
        jobs.cleanup();
        assertThatThrownBy(() -> jobs.job(JOB)).isInstanceOf(NoSuchElementException.class);
        assertThat(jobs.job(id(9)).status()).isEqualTo(Status.PREPARING);
    }

    private Job start(int rate) {
        jobs.prepare(FILTER, JOB, rate);
        jobs.append(JOB, null, 2, List.of(FIRST, SECOND));
        return jobs.command(JOB, jobs.job(JOB).version(), Action.START, rate);
    }

    private void due() throws SQLException {
        sql("UPDATE event_outboxer.relay_jobs SET next_poll=statement_timestamp()");
    }

    private PostgresEventStore archive() {
        return new PostgresEventStore(
                connectionSupplier(conn),
                PostgresStorageProperties.defaults().toBuilder().archiveEnabled(true).build(),
                Clock.system(),
                MetricsSnapshotCache.noop());
    }

    private void stage(int source, int event) throws SQLException {
        stage(JOB, source, event);
    }

    private void stage(UUID jobId, int source, int event) throws SQLException {
        sql(
                "INSERT INTO event_outboxer.events"
                    + " (id,event_type,payload,payload_class,payload_format,status,claimed_by,claimed_at,version)"
                    + " VALUES ('"
                        + id(event)
                        + "','outboxer-stream-relay-bulk','{}','Envelope','jackson-json','PROCESSING','owner',now(),1)");
        jobs.enqueued(jobId, List.of(new Copy(id(source), id(event))), List.of());
    }

    private void freezeClock() throws SQLException {
        sql("SET LOCAL search_path TO event_outboxer,pg_catalog");
        sql("SET LOCAL test.slot = '0'");
        sql(
                """
                CREATE FUNCTION event_outboxer.clock_timestamp() RETURNS timestamptz LANGUAGE sql STABLE
                AS $$ SELECT timestamptz '2026-02-01 10:00:00Z' + current_setting('test.slot')::int * interval '100 ms' $$
                """);
    }

    private Permit permit(int event) {
        return jobs.permit(id(event), OWNER, 1, "orders");
    }

    private static RelayJobStore using(Connection connection) throws SQLException {
        connection.setAutoCommit(false);
        var supplier = connectionSupplier(connection);
        return new PostgresEventStore(
                        supplier,
                        PostgresStorageProperties.defaults(),
                        Clock.system(),
                        MetricsSnapshotCache.noop())
                .relayJobStore(supplier);
    }

    private void sql(String sql) throws SQLException {
        try (var st = conn.createStatement()) {
            st.execute(sql);
        }
    }

    private static UUID id(int number) {
        return new UUID(0, number);
    }
}
