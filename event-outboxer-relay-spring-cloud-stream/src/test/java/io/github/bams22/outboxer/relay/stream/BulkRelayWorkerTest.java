/*
 * Copyright the event-outboxer authors.
 *
 * Licensed under the Apache License, Version 2.0 (the "License");
 * you may not use this file except in compliance with the License.
 * You may obtain a copy of the License at
 *
 *     https://www.apache.org/licenses/LICENSE-2.0
 */
package io.github.bams22.outboxer.relay.stream;

import static org.assertj.core.api.Assertions.assertThat;
import static org.mockito.ArgumentMatchers.*;
import static org.mockito.Mockito.*;

import com.fasterxml.jackson.databind.ObjectMapper;
import io.github.bams22.outboxer.api.handle.EventContext;
import io.github.bams22.outboxer.api.handle.EventOutcome;
import io.github.bams22.outboxer.api.publish.OutboxEventPublisher;
import io.github.bams22.outboxer.api.publish.PublishRequest;
import io.github.bams22.outboxer.domain.ClaimedEvent;
import io.github.bams22.outboxer.domain.WorkerId;
import io.github.bams22.outboxer.serializer.jackson.JacksonEventSerializer;
import io.github.bams22.outboxer.spi.*;
import java.time.Instant;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import java.util.function.Supplier;
import org.junit.jupiter.api.Test;

class BulkRelayWorkerTest {
    private static final Instant FROM = Instant.parse("2026-12-16T00:00:00Z");
    private static final Instant AT = FROM.plusSeconds(5);
    private static final Instant END = FROM.plusSeconds(10);
    private static final UUID JOB = UUID.randomUUID();
    private static final UUID SOURCE = UUID.randomUUID();
    private static final UUID COPY = UUID.randomUUID();
    private static final RelayAdmin.Filter FILTER =
            new RelayAdmin.Filter(
                    RelayAdmin.Source.ARCHIVED, "orders", FROM, END, "order.id", "one", false);
    private static final RelayAdmin.Selection SELECTED = new RelayAdmin.Selection(SOURCE, AT);
    private final RelayStore archive = mock(RelayStore.class);
    private final RelayJobStore jobs = mock(RelayJobStore.class);
    private final OutboxEventPublisher publisher = mock(OutboxEventPublisher.class);
    private final JacksonEventSerializer serializer =
            new JacksonEventSerializer(new ObjectMapper());
    private boolean active;
    private final RelayJobStore.Transaction tx =
            new RelayJobStore.Transaction() {
                public <T> T execute(Supplier<T> action) {
                    assertThat(active).isFalse();
                    active = true;
                    try {
                        return action.get();
                    } finally {
                        active = false;
                    }
                }
            };
    private final BulkRelayWorker worker =
            BulkRelayWorker.builder()
                    .jobs(jobs)
                    .transactions(tx)
                    .archive(
                            new RelayArchive(
                                    archive,
                                    EventSerializerRegistry.of(List.of(serializer)),
                                    b -> RelayAdmin.Route.ALLOWED))
                    .publisher(
                            DefaultStreamOutboxPublisher.builder()
                                    .outboxEventPublisher(publisher)
                                    .encoder(
                                            payload -> {
                                                throw new AssertionError("Re-encoded wire body");
                                            })
                                    .build())
                    .maxRate(75)
                    .build();

    @Test
    void prepareScansFrozenWindowAndExcludesCopiesAndCoalescedRowsBeforeConfirmation() {
        var work = work(RelayJobs.Status.PREPARING, 0);
        when(jobs.poll(75)).thenReturn(work);
        when(archive.candidates("orders", RelayAdmin.Source.ARCHIVED, FROM, work.until(), null, 50))
                .thenReturn(
                        List.of(
                                candidate(SOURCE, "one", false, false),
                                candidate(UUID.randomUUID(), "two", false, false),
                                candidate(UUID.randomUUID(), "one", true, false),
                                candidate(UUID.randomUUID(), "one", false, true)));
        worker.step();
        verify(jobs).append(JOB, null, 4, List.of(SELECTED));
        verifyNoInteractions(publisher);
    }

    @Test
    void runningJobUsesOnlyRemainingCapacityAndAtomicallyAccountsForMissingOriginals() {
        when(jobs.poll(75)).thenReturn(work(RelayJobs.Status.RUNNING, 8));
        UUID missing = UUID.randomUUID();
        when(jobs.next(JOB, 2))
                .thenReturn(List.of(SELECTED, new RelayAdmin.Selection(missing, AT)));
        when(archive.lock(anyList())).thenReturn(List.of(candidate(SOURCE, "one", false, false)));
        when(publisher.publishAll(any()))
                .thenAnswer(
                        invocation -> {
                            assertThat(active).isTrue();
                            java.util.Collection<PublishRequest<?>> copies =
                                    invocation.getArgument(0);
                            var copy = copies.iterator().next();
                            assertThat(copies).hasSize(1);
                            assertThat(copy.type().name()).isEqualTo("outboxer-stream-relay-bulk");
                            assertThat(copy.options().coalescingKey()).isNull();
                            assertThat(copy.options().priority()).isEqualTo((short) 7);
                            var body = (StreamEnvelope) copy.payload();
                            assertThat(body.textPayload())
                                    .isEqualTo("{\"order\":{\"id\":\"one\"}}");
                            assertThat(body.headers())
                                    .containsEntry("outboxer_originalEventId", SOURCE.toString());
                            return List.of(COPY);
                        });
        doAnswer(
                        invocation -> {
                            assertThat(active).isTrue();
                            return null;
                        })
                .when(jobs)
                .enqueued(any(), any(), any());
        worker.step();
        verify(jobs).enqueued(JOB, List.of(new RelayAdmin.Copy(SOURCE, COPY)), List.of(missing));
    }

    @Test
    void outageFillsAtMostTwoBatches() {
        when(jobs.poll(75)).thenReturn(work(RelayJobs.Status.RUNNING, 10));
        worker.step();
        verify(jobs, never()).next(any(), anyInt());
        verifyNoInteractions(publisher, archive);
    }

    @Test
    void aSlowOutboxFinalizationLimitsTheNextPass() {
        var job =
                new RelayJobs.Job(
                        JOB,
                        FILTER,
                        RelayJobs.Status.RUNNING,
                        50,
                        1,
                        100,
                        0,
                        100,
                        20,
                        15,
                        0,
                        0,
                        0,
                        FROM,
                        FROM,
                        FROM,
                        null);
        when(jobs.poll(75)).thenReturn(new RelayJobStore.Work(job, null, END, 4));
        worker.step();
        verify(jobs).next(JOB, 1);
    }

    @Test
    void cleanupContinuesInShortTransactionsWhileThereIsExpiredWork() {
        when(jobs.cleanup()).thenReturn(1000, 1, 0);
        var scheduler = new RelayJobScheduler(worker);
        try {
            scheduler.start();
            verify(jobs, timeout(4000).times(3)).cleanup();
        } finally {
            scheduler.stop();
        }
        assertThat(scheduler.isRunning()).isFalse();
    }

    @Test
    void workerUsesTheSameLockAndNeverHoldsATransactionWhileSending() {
        var sender = mock(AcknowledgedStreamSender.class);
        var delegate =
                StreamRelayEventHandler.builder()
                        .serializePerKey(true)
                        .acknowledgedSender(sender)
                        .build();
        var handler =
                BulkRelayHandler.builder()
                        .relay(delegate)
                        .jobs(jobs)
                        .transactions(tx)
                        .maxRate(75)
                        .build();
        var envelope =
                StreamEnvelope.builder()
                        .binding("orders")
                        .key("parcel")
                        .textPayload("raw")
                        .contentType("text/plain")
                        .build();
        var claim = mock(ClaimedEvent.class);
        var owner = new WorkerId("instance");
        when(claim.id()).thenReturn(COPY);
        when(claim.claimedVersion()).thenReturn(23L);
        var context = mock(EventContext.class);
        when(context.eventId()).thenReturn(COPY);
        when(jobs.permit(COPY, owner, 23, "orders", 75))
                .thenReturn(
                        RelayJobStore.Permit.DEFER,
                        RelayJobStore.Permit.PAUSED,
                        RelayJobStore.Permit.ALLOW,
                        RelayJobStore.Permit.ACKNOWLEDGED,
                        RelayJobStore.Permit.STOP);
        assertThat(handler.extractLockKey(envelope))
                .isEqualTo(delegate.extractLockKey(envelope))
                .isNotNull();
        assertThat(handler.admit(claim, owner, envelope)).isInstanceOf(DispatchGate.Defer.class);
        assertThat(handler.admit(claim, owner, envelope)).isInstanceOf(DispatchGate.Defer.class);
        assertThat(handler.admit(claim, owner, envelope)).isEqualTo(DispatchGate.Result.PROCEED);
        when(sender.sendAndAwait(eq("orders"), any()))
                .thenAnswer(
                        invocation -> {
                            assertThat(active).isFalse();
                            return false;
                        })
                .thenAnswer(
                        invocation -> {
                            assertThat(active).isFalse();
                            return true;
                        });
        assertThat(handler.handle(context, envelope)).isInstanceOf(EventOutcome.Retry.class);
        verify(jobs, never()).acknowledge(any());
        assertThat(handler.handle(context, envelope)).isInstanceOf(EventOutcome.Success.class);
        verify(jobs).acknowledge(COPY);
        assertThat(handler.admit(claim, owner, envelope)).isEqualTo(DispatchGate.Result.COMPLETE);
        assertThat(handler.admit(claim, owner, envelope)).isEqualTo(DispatchGate.Result.REJECT);
    }

    private static RelayJobStore.Work work(RelayJobs.Status status, int queued) {
        return new RelayJobStore.Work(
                new RelayJobs.Job(
                        JOB, FILTER, status, 50, 1, 100, 0, 100, queued, 0, 0, 0, 0, FROM, FROM,
                        null, null),
                null,
                AT.plusSeconds(2));
    }

    private RelayStore.Candidate candidate(UUID id, String value, boolean swept, boolean copy) {
        var envelope =
                StreamEnvelope.builder()
                        .binding("orders")
                        .key("key")
                        .contentType("application/json")
                        .textPayload("{\"order\":{\"id\":\"" + value + "\"}}")
                        .headers(
                                copy
                                        ? Map.of(
                                                "outboxer_originalEventId",
                                                UUID.randomUUID().toString())
                                        : Map.of())
                        .build();
        return new RelayStore.Candidate(
                id,
                FROM,
                AT,
                (short) 7,
                swept,
                serializer.format(),
                serializer.serialize(envelope));
    }
}
