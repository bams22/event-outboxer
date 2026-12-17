/*
 * Copyright the event-outboxer authors.
 *
 * Licensed under the Apache License, Version 2.0 (the "License");
 * you may not use this file except in compliance with the License.
 * You may obtain a copy of the License at
 *
 *     https://www.apache.org/licenses/LICENSE-2.0
 */
package io.github.bams22.outboxer.storage.inmemory;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatIllegalArgumentException;

import io.github.bams22.outboxer.domain.EventStatus;
import io.github.bams22.outboxer.spi.DisabledRetention;
import io.github.bams22.outboxer.spi.DisabledRetentionPolicy;
import io.github.bams22.outboxer.spi.EventStore;
import io.github.bams22.outboxer.spi.OutboxAdmin;
import io.github.bams22.outboxer.spi.contracts.AbstractOutboxAdminContractTest;
import java.time.Instant;
import java.util.Map;
import java.util.Optional;
import java.util.UUID;
import java.util.concurrent.atomic.AtomicReference;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;

class InMemoryOutboxAdminTest extends AbstractOutboxAdminContractTest {

    private InMemoryEventStore inMemoryStore;

    @Override
    protected EventStore newStore() {
        inMemoryStore = new InMemoryEventStore();
        return inMemoryStore;
    }

    @Override
    protected OutboxAdmin newAdmin() {
        return new InMemoryOutboxAdmin(inMemoryStore);
    }

    @Test
    void everyFailureStartsAFreshWindowIndependentOfCreationAndScheduling() {
        var initial = Instant.now().plusSeconds(60);
        var now = new AtomicReference<>(initial);
        inMemoryStore = new InMemoryEventStore(now::get);
        store = inMemoryStore;
        admin = newAdmin();
        var retention = (DisabledRetention) admin;
        var claim = publishAndClaim(TYPE_A, "a");
        var scheduled = store.findById(claim.id()).orElseThrow().runAt();
        now.set(initial.plusSeconds(3_600));
        var id = disable(claim);
        assertThat(retention.disabledRetentionTime(Instant.MAX)).isEqualTo(now.get());
        var failed = admin.findByStatus(EventStatus.DISABLED, TYPE_A, 1, null).getFirst();
        assertThat(failed.disabledAt()).isEqualTo(now.get());
        assertThat(failed.runAt()).isEqualTo(scheduled);
        assertThat(
                        retention.purgeExpiredDisabled(
                                new DisabledRetentionPolicy(now.get(), Map.of()), 1))
                .isZero();
        assertThat(admin.reenable(id)).isTrue();
        assertThat(store.findById(id).orElseThrow().disabledAt()).isNull();
        now.set(initial.plusSeconds(7_200));
        disable(claimOne(TYPE_A, id));
        assertThat(store.findById(id).orElseThrow().disabledAt()).isEqualTo(now.get());
        assertThat(
                        retention.purgeExpiredDisabled(
                                new DisabledRetentionPolicy(initial.plusSeconds(5_400), Map.of()),
                                1))
                .isZero();
        assertThat(admin.reenableAll(TYPE_A, null, 2)).isOne();
        assertThat(store.findById(id).orElseThrow().disabledAt()).isNull();
        disable(claimOne(TYPE_A, id));
        assertThat(admin.purgeDisabled(TYPE_A, initial.plusSeconds(1), 1)).isOne();
    }

    @Test
    void expiryCombinesTypeOverridesAndBatchLimitAndLeavesActiveRowsAlone() {
        var retention = (DisabledRetention) admin;
        var keep = disable(publishAndClaim(TYPE_A, "keep"));
        disable(publishAndClaim(TYPE_B, "b1"));
        disable(publishAndClaim(TYPE_B, "b2"));
        var processing = publishAndClaim(TYPE_B, "active");
        var cutoff = Instant.now().plusSeconds(60);
        var exceptA = new DisabledRetentionPolicy(cutoff, Map.of(TYPE_A, Optional.empty()));
        var onlyB = new DisabledRetentionPolicy(null, Map.of(TYPE_B, Optional.of(cutoff)));
        assertThatIllegalArgumentException()
                .isThrownBy(() -> retention.purgeExpiredDisabled(exceptA, 0));
        assertThat(retention.purgeExpiredDisabled(exceptA, 1)).isOne();
        assertThat(retention.purgeExpiredDisabled(onlyB, 10)).isOne();
        assertThat(retention.purgeExpiredDisabled(exceptA, 10)).isZero();
        assertThat(store.findById(keep)).isPresent();
        assertThat(store.findById(processing.id())).isPresent();
    }

    @Test
    @DisplayName("no archive in the in-memory adapter: findInArchive empty, purgeArchive zero")
    void archiveOperationsAreNoOps() {
        assertThat(admin.supportsArchiveListing()).isFalse();
        assertThat(admin.findInArchive(UUID.randomUUID())).isEmpty();
        assertThat(admin.purgeArchive(Instant.now().plusSeconds(3600), 100)).isZero();
        assertThat(admin.replayFromArchive(UUID.randomUUID()))
                .isEqualTo(OutboxAdmin.ReplayOutcome.NOT_FOUND);
        assertThat(admin.replayAllFromArchive("ADMIN_A", null, null, 100, null))
                .isEqualTo(new OutboxAdmin.ReplayAllResult(0, 0, null));
    }
}
