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

import static io.github.bams22.outboxer.storage.postgres.PostgresTestEnvironment.overlap;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatIllegalArgumentException;

import io.github.bams22.outboxer.domain.ArchivedEvent;
import io.github.bams22.outboxer.domain.ClaimedEvent;
import io.github.bams22.outboxer.domain.CoalescedEvent;
import io.github.bams22.outboxer.domain.Event;
import io.github.bams22.outboxer.domain.EventStatus;
import io.github.bams22.outboxer.domain.PendingEvent;
import io.github.bams22.outboxer.domain.SerializedPayload;
import io.github.bams22.outboxer.domain.WorkerId;
import io.github.bams22.outboxer.spi.ArchiveCursor;
import io.github.bams22.outboxer.spi.ClaimRequest;
import io.github.bams22.outboxer.spi.Clock;
import io.github.bams22.outboxer.spi.DisabledRetention;
import io.github.bams22.outboxer.spi.DisabledRetentionPolicy;
import io.github.bams22.outboxer.spi.EventStore;
import io.github.bams22.outboxer.spi.MetricsSnapshotCache;
import io.github.bams22.outboxer.spi.OutboxAdmin.ReplayAllResult;
import io.github.bams22.outboxer.spi.OutboxAdmin.ReplayOutcome;
import io.github.bams22.outboxer.spi.OutboxMetricsSnapshot;
import io.github.bams22.outboxer.spi.contracts.AbstractOutboxAdminContractTest;
import java.sql.Connection;
import java.sql.PreparedStatement;
import java.sql.SQLException;
import java.sql.Statement;
import java.sql.Timestamp;
import java.time.Duration;
import java.time.Instant;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.UUID;
import org.jspecify.annotations.Nullable;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

class PostgresOutboxAdminIT extends AbstractOutboxAdminContractTest {

    private PostgresEventStore archiveStore;

    @BeforeEach
    void truncateBetweenTests() {
        PostgresTestEnvironment.truncate();
    }

    @Override
    protected EventStore newStore() {
        return storeWith(MetricsSnapshotCache.noop());
    }

    @Override
    protected PostgresOutboxAdmin newAdmin() {
        return adminWith(MetricsSnapshotCache.noop());
    }

    private static PostgresEventStore storeWith(MetricsSnapshotCache cache) {
        return new PostgresEventStore(
                PostgresTestEnvironment.connectionSupplier(),
                PostgresStorageProperties.defaults(),
                Clock.system(),
                cache);
    }

    private static PostgresOutboxAdmin adminWith(MetricsSnapshotCache cache) {
        return new PostgresOutboxAdmin(
                PostgresTestEnvironment.connectionSupplier(),
                PostgresStorageProperties.defaults(),
                cache);
    }

    @Test
    void expiryUsesTheSameClockAsTheTriggerEvenWhenTheApplicationClockIsAhead() {
        var retention = newAdmin();
        Instant before = retention.disabledRetentionTime(Instant.MAX);
        var id = disable(publishAndClaim(TYPE_A, "clock"));
        Instant after = retention.disabledRetentionTime(Instant.MIN);
        assertThat(store.findById(id).orElseThrow().disabledAt()).isBetween(before, after);
    }

    @Test
    void bothReadersExposeOnlyTheCurrentFailureWindowAndKeepTheSchedule() {
        ClaimedEvent first = publishAndClaim(TYPE_A, "poison");
        Event processing = store.findById(first.id()).orElseThrow();
        assertThat(processing.disabledAt()).isNull();
        UUID id = disable(first);
        Event disabled = store.findById(id).orElseThrow();
        assertThat(disabled.runAt()).isEqualTo(processing.runAt());
        assertThat(disabled.disabledAt()).isAfter(processing.runAt());
        assertThat(admin.findByStatus(EventStatus.DISABLED, TYPE_A, 1, null))
                .containsExactly(disabled);

        assertThat(admin.reenable(id)).isTrue();
        assertThat(store.findById(id).orElseThrow().disabledAt()).isNull();
        disable(claimOne(TYPE_A, id));
        assertThat(store.findById(id).orElseThrow().disabledAt()).isAfter(disabled.disabledAt());
        assertThat(admin.reenableAll(TYPE_A, null, 1)).isOne();
        assertThat(store.findById(id).orElseThrow().disabledAt()).isNull();
    }

    @Test
    void automaticRetentionLeavesTheCreationTimeFilterToManualPurge() throws SQLException {
        Instant at = Instant.parse("2026-01-03T11:00:00.123456Z");
        UUID id = disabledAt(TYPE_A, at);
        var policy = new DisabledRetentionPolicy(at, Map.of());

        assertThat(newAdmin().purgeExpiredDisabled(policy, 1)).isZero();
        assertThat(store.findById(id).orElseThrow().disabledAt()).isEqualTo(at);
        assertThat(admin.purgeDisabled(TYPE_A, at, 1)).isOne();
    }

    @Test
    void automaticRetentionAppliesOverridesBeforeTheLimitAndRefreshesTheBacklog()
            throws SQLException {
        Instant at = Instant.parse("2026-01-03T11:00:00.123456Z");
        UUID exempt = disabledAt("off", at.minusSeconds(30));
        UUID protectedByLongWindow = disabledAt(TYPE_A, at.minusSeconds(10));
        UUID fallback = disabledAt("retired", at.minusSeconds(5));
        UUID shortWindow = disabledAt(TYPE_B, at.plusSeconds(5));
        UUID boundary = disabledAt("retired", at);
        var policy =
                new DisabledRetentionPolicy(
                        at,
                        Map.of(
                                "off",
                                Optional.empty(),
                                TYPE_A,
                                Optional.of(at.minusSeconds(20)),
                                TYPE_B,
                                Optional.of(at.plusSeconds(10))));
        var cache = MetricsSnapshotCache.inMemory(Clock.system(), Duration.ofMinutes(10));
        var cachedStore = storeWith(cache);
        DisabledRetention retention = adminWith(cache);

        assertThat(cachedStore.metricsSnapshot().totalDisabled()).isEqualTo(5);
        assertThat(retention.purgeExpiredDisabled(policy, 1)).isOne();
        assertThat(store.findById(fallback)).isEmpty();
        assertThat(cachedStore.metricsSnapshot().totalDisabled()).isEqualTo(4);
        assertThat(retention.purgeExpiredDisabled(policy, 10)).isOne();
        assertThat(store.findById(shortWindow)).isEmpty();
        assertThat(admin.findByStatus(EventStatus.DISABLED, null, 10, null))
                .extracting(Event::id)
                .containsExactlyInAnyOrder(exempt, protectedByLongWindow, boundary);
        assertThat(retention.purgeExpiredDisabled(policy, 10)).isZero();
    }

    @Test
    void overrideOnlyRetentionUsesExactTypesAndStrictSubMicrosecondCutoffs() throws SQLException {
        Instant at = Instant.parse("2026-01-03T11:00:00.123456Z");
        String type = "order's.result";
        UUID unlisted = disabledAt("ORDER'S.RESULT", at.minusSeconds(1));
        UUID expired = disabledAt(type, at);
        UUID next = disabledAt(type, at.plusNanos(1000));
        var retention = newAdmin();
        var off = new DisabledRetentionPolicy(null, Map.of(type, Optional.empty()));
        var enabled = new DisabledRetentionPolicy(null, Map.of(type, Optional.of(at.plusNanos(1))));

        assertThatIllegalArgumentException()
                .isThrownBy(() -> retention.purgeExpiredDisabled(off, 0));
        assertThat(retention.purgeExpiredDisabled(off, 5)).isZero();
        assertThat(retention.purgeExpiredDisabled(enabled, 5)).isOne();
        assertThat(store.findById(expired)).isEmpty();
        assertThat(admin.findByStatus(EventStatus.DISABLED, null, 10, null))
                .extracting(Event::id)
                .containsExactlyInAnyOrder(unlisted, next);
    }

    @Test
    void cutoffsOutsideTheDatabaseRangeCannotWrapAround() throws SQLException {
        disabledAt(TYPE_A, Instant.parse("2026-01-03T11:00:00Z"));
        var retention = newAdmin();
        var past = new DisabledRetentionPolicy(Instant.MIN, Map.of());
        var future = new DisabledRetentionPolicy(Instant.MAX, Map.of());
        assertThat(retention.purgeExpiredDisabled(past, 1)).isZero();
        assertThat(retention.purgeExpiredDisabled(future, 1)).isOne();
    }

    @Test
    void automaticRetentionSkipsARowBeingReenabledAndFillsTheBatch() throws Exception {
        Instant at = Instant.parse("2026-01-03T11:00:00Z");
        UUID locked = disabledAt(TYPE_A, at.minusSeconds(2));
        UUID free = disabledAt(TYPE_A, at.minusSeconds(1));
        var policy = new DisabledRetentionPolicy(at, Map.of());
        try (Connection operator = PostgresTestEnvironment.dataSource().getConnection()) {
            operator.setAutoCommit(false);
            assertThat(adminOn(operator).reenable(locked)).isTrue();
            int changed =
                    overlap(
                            operator,
                            false,
                            other -> adminOn(other).purgeExpiredDisabled(policy, 1));
            assertThat(changed).isOne();
        }
        assertThat(store.findById(locked).orElseThrow().status()).isEqualTo(EventStatus.PENDING);
        assertThat(store.findById(free)).isEmpty();
    }

    private static UUID disabledAt(String eventType, Instant at) throws SQLException {
        UUID id = UUID.randomUUID();
        try (var conn = PostgresTestEnvironment.dataSource().getConnection();
                var insert =
                        conn.prepareStatement(
                                """
                                INSERT INTO event_outboxer.events
                                    (id, event_type, payload, payload_class, payload_format, status,
                                     created_at, run_at, disabled_at)
                                VALUES (?, ?, '{}', 'Json', 'jackson-json', 'DISABLED',
                                        '2020-01-01', '2020-01-02', ?)
                                """)) {
            insert.setObject(1, id);
            insert.setString(2, eventType);
            insert.setTimestamp(3, Timestamp.from(at));
            assertThat(insert.executeUpdate()).isOne();
        }
        return id;
    }

    @ParameterizedTest
    @ValueSource(booleans = {true, false})
    void disabledSweepsSkipAnUncommittedReenable(boolean purge) throws Exception {
        UUID id = disable(publishAndClaim(TYPE_A, "poison"));
        long disabledVersion = store.findById(id).orElseThrow().version();
        try (Connection operator = PostgresTestEnvironment.dataSource().getConnection()) {
            operator.setAutoCommit(false);
            assertThat(adminOn(operator).reenable(id)).isTrue();
            int changed =
                    overlap(
                            operator,
                            false,
                            other ->
                                    purge
                                            ? adminOn(other)
                                                    .purgeDisabled(
                                                            null, Instant.now().plusSeconds(60), 10)
                                            : adminOn(other).reenableAll(TYPE_A, null, 10));
            assertThat(changed).isZero();
        }
        Event live = store.findById(id).orElseThrow();
        assertThat(live.status()).isEqualTo(EventStatus.PENDING);
        assertThat(live.version()).isEqualTo(disabledVersion + 1);
    }

    @Test
    void staleSweepSkipsAnUncommittedDisable() throws Exception {
        ClaimedEvent claim = publishAndClaim(TYPE_A, "slow");
        try (Connection owner = PostgresTestEnvironment.dataSource().getConnection()) {
            owner.setAutoCommit(false);
            assertThat(
                            storeOn(owner)
                                    .markDisabled(
                                            claim.id(), WORKER, claim.claimedVersion(), "stop"))
                    .isTrue();
            int changed =
                    overlap(owner, false, other -> storeOn(other).sweepStale(Duration.ZERO, 10));
            assertThat(changed).isZero();
        }
        assertThat(store.findById(claim.id()).orElseThrow().status())
                .isEqualTo(EventStatus.DISABLED);
    }

    @Test
    void archiveListingPaginatesNewestFirstThroughTiedTimes() throws SQLException {
        Instant at = Instant.parse("2026-01-01T10:00:00.123456Z");
        UUID lower = new UUID(0, 1);
        UUID higher = new UUID(0, 2);
        UUID oldest = archiveAt(pendingKeyed("oldest", null), at.minusSeconds(1));
        archiveAt(pendingWithId(lower, "lower", null), at);
        archiveAt(pendingWithId(higher, "higher", "order-2"), at);
        UUID newest = archiveAt(pendingKeyed("newest", null), at.plusSeconds(1));

        assertThat(admin.supportsArchiveListing()).isTrue();
        var firstPage = admin.findArchived(null, null, null, 2, null);
        assertThat(firstPage).extracting(ArchivedEvent::id).containsExactly(newest, higher);
        assertThat(firstPage.getLast()).isEqualTo(admin.findInArchive(higher).orElseThrow());
        var cursor = new ArchiveCursor(firstPage.getLast().archivedAt(), higher);
        assertThat(admin.findArchived(null, null, null, 2, cursor))
                .extracting(ArchivedEvent::id)
                .containsExactly(lower, oldest);
        assertThat(countArchiveRows()).isEqualTo(4);
    }

    @Test
    void archiveListingFiltersByTypeAndExclusiveTimeWindow() throws SQLException {
        Instant at = Instant.parse("2026-01-01T10:00:00Z");
        archiveAt(pending(TYPE_A, "before"), at.minusSeconds(1));
        UUID match = archiveAt(pending(TYPE_A, "match"), at);
        archiveAt(pending(TYPE_B, "other"), at);
        archiveAt(pending(TYPE_A, "after"), at.plusSeconds(1));

        assertThat(admin.findArchived(TYPE_A, at.minusSeconds(1), at.plusSeconds(1), 10, null))
                .extracting(ArchivedEvent::id)
                .containsExactly(match);
    }

    @Test
    void archivePurgeSkipsAnUncommittedReplay() throws Exception {
        UUID id = archiveOne("replay", null);
        try (Connection operator = PostgresTestEnvironment.dataSource().getConnection()) {
            operator.setAutoCommit(false);
            assertThat(adminOn(operator).replayFromArchive(id)).isEqualTo(ReplayOutcome.REPLAYED);
            int changed =
                    overlap(
                            operator,
                            false,
                            other ->
                                    adminOn(other).purgeArchive(Instant.now().plusSeconds(60), 10));
            assertThat(changed).isZero();
        }
        assertThat(store.findById(id).orElseThrow().status()).isEqualTo(EventStatus.PENDING);
    }

    @Test
    void concurrentReplayWaitsAndCannotReuseThePreviousArchiveRow() throws Exception {
        UUID id = archiveOne("replay", null);
        try (Connection operator = PostgresTestEnvironment.dataSource().getConnection()) {
            operator.setAutoCommit(false);
            assertThat(adminOn(operator).replayFromArchive(id)).isEqualTo(ReplayOutcome.REPLAYED);
            EventStore inTx = storeOn(operator);
            ClaimedEvent claim = inTx.claim(new ClaimRequest("ARCH_T", WORKER, 1)).getFirst();
            assertThat(inTx.markProcessed(id, WORKER, claim.claimedVersion())).isTrue();

            // The second statement sees the previous archive row in its snapshot. The first
            // transaction replaces that row with a new one under the same id when it commits.
            ReplayAllResult batch =
                    overlap(
                            operator,
                            true,
                            other ->
                                    adminOn(other)
                                            .replayAllFromArchive("ARCH_T", null, null, 10, null));
            assertThat(batch).isEqualTo(new ReplayAllResult(0, 0, null));
        }
        assertThat(store.findById(id)).isEmpty();
        assertThat(admin.findInArchive(id)).isPresent();
    }

    private static PostgresOutboxAdmin adminOn(Connection tx) {
        return new PostgresOutboxAdmin(
                PostgresTestEnvironment.connectionSupplier(tx),
                PostgresStorageProperties.defaults(),
                MetricsSnapshotCache.noop());
    }

    private static PostgresEventStore storeOn(Connection tx) {
        return new PostgresEventStore(
                PostgresTestEnvironment.connectionSupplier(tx),
                PostgresStorageProperties.defaults().toBuilder().archiveEnabled(true).build(),
                Clock.system(),
                MetricsSnapshotCache.noop());
    }

    // ---------------------------------------------------------------------------------------------
    // the metrics snapshot cache shared with the store
    // ---------------------------------------------------------------------------------------------

    @Test
    @DisplayName("reenable() invalidates the metrics snapshot cache it shares with the store")
    void reenable_invalidatesSharedMetricsCache() {
        MetricsSnapshotCache cache =
                MetricsSnapshotCache.inMemory(Clock.system(), Duration.ofMinutes(10));
        PostgresEventStore cachedStore = storeWith(cache);
        PostgresOutboxAdmin cachedAdmin = adminWith(cache);
        UUID id = disable(publishAndClaim(TYPE_A, "poison"));
        // Prime the cache: one DISABLED row, nothing PENDING.
        assertThat(cachedStore.metricsSnapshot().totalDisabled()).isEqualTo(1);
        assertThat(cachedStore.metricsSnapshot().totalPending()).isZero();

        assertThat(cachedAdmin.reenable(id)).isTrue();

        // Well inside the TTL, yet the next read is fresh.
        assertThat(cachedStore.metricsSnapshot().totalPending()).isEqualTo(1);
        assertThat(cachedStore.metricsSnapshot().totalDisabled()).isZero();
    }

    @Test
    @DisplayName("replayFromArchive() invalidates the cache: the replayed row counts at once")
    void replayFromArchive_invalidatesSharedMetricsCache() {
        MetricsSnapshotCache cache =
                MetricsSnapshotCache.inMemory(Clock.system(), Duration.ofMinutes(10));
        PostgresEventStore cachedStore = storeWith(cache);
        PostgresOutboxAdmin cachedAdmin = adminWith(cache);
        UUID id = archiveOne("replay-me", null);
        assertThat(cachedStore.metricsSnapshot().totalPending()).isZero();

        assertThat(cachedAdmin.replayFromArchive(id)).isEqualTo(ReplayOutcome.REPLAYED);

        assertThat(cachedStore.metricsSnapshot().totalPending()).isEqualTo(1);
    }

    @Test
    void bulkCopiesCannotBypassTheirJobThroughGeneralRecoveryCommands() throws SQLException {
        String type = "outboxer-stream-relay-bulk";
        UUID archived = archiveOne("job", null);
        UUID disabled = disable(publishAndClaim(TYPE_A, "failed"));
        try (var conn = PostgresTestEnvironment.dataSource().getConnection();
                var st = conn.createStatement()) {
            st.execute(
                    "UPDATE event_outboxer.events SET event_type = 'outboxer-stream-relay-bulk'");
            st.execute(
                    "UPDATE event_outboxer.event_archive SET event_type ="
                            + " 'outboxer-stream-relay-bulk'");
        }
        assertThat(admin.reenable(disabled)).isFalse();
        assertThat(admin.reenableAll(type, null, 10)).isZero();
        assertThat(admin.replayFromArchive(archived)).isEqualTo(ReplayOutcome.NOT_FOUND);
        assertThat(admin.replayAllFromArchive(type, null, null, 10, null).replayed()).isZero();
        assertThat(admin.findInArchive(archived)).isPresent();
    }

    @Test
    @DisplayName("a mutation that matched nothing leaves the cached snapshot in place")
    void noopMutation_keepsTheCachedSnapshot() {
        MetricsSnapshotCache cache =
                MetricsSnapshotCache.inMemory(Clock.system(), Duration.ofMinutes(10));
        PostgresEventStore cachedStore = storeWith(cache);
        PostgresOutboxAdmin cachedAdmin = adminWith(cache);
        var primed = cachedStore.metricsSnapshot();

        assertThat(cachedAdmin.reenable(UUID.randomUUID())).isFalse();
        assertThat(cachedAdmin.reenableAll(TYPE_A, null, 10)).isZero();
        assertThat(cachedAdmin.purgeDisabled(null, Instant.now(), 10)).isZero();
        assertThat(cachedAdmin.replayFromArchive(UUID.randomUUID()))
                .isEqualTo(ReplayOutcome.NOT_FOUND);

        assertThat(cachedStore.metricsSnapshot()).isSameAs(primed);
    }

    @Test
    @DisplayName("reenableAll() invalidates the cache: the re-enabled rows count at once")
    void reenableAll_invalidatesSharedMetricsCache() {
        MetricsSnapshotCache cache =
                MetricsSnapshotCache.inMemory(Clock.system(), Duration.ofMinutes(10));
        PostgresEventStore cachedStore = storeWith(cache);
        PostgresOutboxAdmin cachedAdmin = adminWith(cache);
        disable(publishAndClaim(TYPE_A, "a1"));
        disable(publishAndClaim(TYPE_A, "a2"));
        assertThat(cachedStore.metricsSnapshot().totalDisabled()).isEqualTo(2);

        assertThat(cachedAdmin.reenableAll(TYPE_A, null, 10)).isEqualTo(2);

        assertThat(cachedStore.metricsSnapshot().totalDisabled()).isZero();
        assertThat(cachedStore.metricsSnapshot().totalPending()).isEqualTo(2);
    }

    @Test
    @DisplayName("purgeDisabled() invalidates the cache: the purged rows stop counting at once")
    void purgeDisabled_invalidatesSharedMetricsCache() {
        MetricsSnapshotCache cache =
                MetricsSnapshotCache.inMemory(Clock.system(), Duration.ofMinutes(10));
        PostgresEventStore cachedStore = storeWith(cache);
        PostgresOutboxAdmin cachedAdmin = adminWith(cache);
        disable(publishAndClaim(TYPE_A, "p1"));
        assertThat(cachedStore.metricsSnapshot().totalDisabled()).isEqualTo(1);

        assertThat(cachedAdmin.purgeDisabled(null, Instant.now().plus(Duration.ofMinutes(1)), 10))
                .isEqualTo(1);

        assertThat(cachedStore.metricsSnapshot().totalDisabled()).isZero();
    }

    @Test
    @DisplayName("replayAllFromArchive() invalidates the cache: the replayed rows count at once")
    void replayAllFromArchive_invalidatesSharedMetricsCache() {
        MetricsSnapshotCache cache =
                MetricsSnapshotCache.inMemory(Clock.system(), Duration.ofMinutes(10));
        PostgresEventStore cachedStore = storeWith(cache);
        PostgresOutboxAdmin cachedAdmin = adminWith(cache);
        archiveOne("r1", null);
        archiveOne("r2", null);
        assertThat(cachedStore.metricsSnapshot().totalPending()).isZero();

        assertThat(cachedAdmin.replayAllFromArchive("ARCH_T", null, null, 100, null).replayed())
                .isEqualTo(2);

        assertThat(cachedStore.metricsSnapshot().totalPending()).isEqualTo(2);
    }

    @Test
    @DisplayName(
            "purgeArchive() deletes rows yet leaves the snapshot: it does not cover the archive")
    void purgeArchive_keepsTheCachedSnapshot() {
        MetricsSnapshotCache cache =
                MetricsSnapshotCache.inMemory(Clock.system(), Duration.ofMinutes(10));
        PostgresEventStore cachedStore = storeWith(cache);
        PostgresOutboxAdmin cachedAdmin = adminWith(cache);
        archiveOne("gone", null);
        OutboxMetricsSnapshot primed = cachedStore.metricsSnapshot();

        assertThat(cachedAdmin.purgeArchive(Instant.now().plus(Duration.ofDays(1)), 100))
                .isEqualTo(1);

        assertThat(cachedStore.metricsSnapshot()).isSameAs(primed);
    }

    @Test
    @DisplayName("a cache that throws does not fail the mutation that already happened")
    void throwingCache_doesNotFailTheMutation() {
        // The SPI forbids it, but a user-supplied @Bean MetricsSnapshotCache is not obliged to
        // obey: the row is already re-enabled, so reporting a failure would send the operator
        // retrying an operation that succeeded.
        PostgresOutboxAdmin cachedAdmin =
                adminWith(
                        new MetricsSnapshotCache() {
                            @Override
                            public Optional<OutboxMetricsSnapshot> get() {
                                return Optional.empty();
                            }

                            @Override
                            public void put(OutboxMetricsSnapshot snapshot) {}

                            @Override
                            public void invalidate() {
                                throw new IllegalStateException("cache backend down");
                            }
                        });
        UUID id = disable(publishAndClaim(TYPE_A, "poison"));

        assertThat(cachedAdmin.reenable(id)).isTrue();

        assertThat(store.findById(id).orElseThrow().status()).isEqualTo(EventStatus.PENDING);
    }

    // ---------------------------------------------------------------------------------------------
    // archive-specific cases (PostgreSQL-only feature, ADR-0008)
    // ---------------------------------------------------------------------------------------------

    @Test
    @DisplayName("findInArchive() returns the archived row after an archive-mode markProcessed")
    void findInArchive_afterArchiveModeFinalize() {
        ClaimedEvent claimed = publishAndClaimArchiveMode("archived-payload");
        assertThat(archiveStore().markProcessed(claimed.id(), WORKER, claimed.claimedVersion()))
                .isTrue();

        Optional<ArchivedEvent> archived = admin.findInArchive(claimed.id());

        assertThat(archived).isPresent();
        assertThat(archived.orElseThrow().eventType()).isEqualTo("ARCH_T");
        assertThat(archived.orElseThrow().archivedBy()).isEqualTo(WORKER.value());
        assertThat(archived.orElseThrow().archivedAt()).isNotNull();
        // Not in the active table any more.
        assertThat(store.findById(claimed.id())).isEmpty();
    }

    @Test
    @DisplayName("purgeArchive() deletes rows archived before the threshold, capped by limit")
    void purgeArchive_respectsThresholdAndLimit() {
        for (int i = 0; i < 4; i++) {
            ClaimedEvent claimed = publishAndClaimArchiveMode("p-" + i);
            assertThat(archiveStore().markProcessed(claimed.id(), WORKER, claimed.claimedVersion()))
                    .isTrue();
        }

        assertThat(admin.purgeArchive(Instant.now().minus(Duration.ofDays(1)), 100)).isZero();
        assertThat(admin.purgeArchive(Instant.now().plus(Duration.ofDays(1)), 3)).isEqualTo(3);
        assertThat(admin.purgeArchive(Instant.now().plus(Duration.ofDays(1)), 100)).isEqualTo(1);
        assertThat(countArchiveRows()).isZero();
    }

    @Test
    @DisplayName("V003 partial index over DISABLED rows exists")
    void disabledIndexExists() {
        try (Connection conn = PostgresTestEnvironment.dataSource().getConnection();
                Statement st = conn.createStatement()) {
            var rs =
                    st.executeQuery(
                            "SELECT indexdef FROM pg_indexes WHERE schemaname = '"
                                    + PostgresTestEnvironment.SCHEMA
                                    + "' AND indexname = 'idx_events_disabled_created_at'");
            assertThat(rs.next()).as("idx_events_disabled_created_at must exist").isTrue();
            assertThat(rs.getString(1)).contains("DISABLED");
        } catch (SQLException e) {
            throw new IllegalStateException(e);
        }
    }

    // ---------------------------------------------------------------------------------------------
    // replay from archive (ADR-0033)
    // ---------------------------------------------------------------------------------------------

    @Test
    @DisplayName("replayFromArchive() moves the row back as a fresh PENDING with fields reset")
    void replayFromArchive_movesRowBackAsFreshPending() {
        UUID id = archiveOne("replay-me", "replay-key");
        // A year-old publish time: had the replay copied created_at instead of stamping it, the
        // row would re-enter the hot table already past every retention and paging threshold that
        // keys on that column — purgeDisabled, reenableAll, findByStatus (ADR-0033).
        backdateArchivedCreatedAt(id, Duration.ofDays(365));
        Instant before = Instant.now().minusSeconds(1);

        assertThat(admin.replayFromArchive(id)).isEqualTo(ReplayOutcome.REPLAYED);

        Event replayed = store.findById(id).orElseThrow();
        assertThat(replayed.status()).isEqualTo(EventStatus.PENDING);
        assertThat(replayed.attempts()).isZero();
        assertThat(replayed.version()).isEqualTo(2);
        assertThat(replayed.claimedBy()).isNull();
        assertThat(replayed.claimedAt()).isNull();
        assertThat(replayed.lastFailReason()).isEqualTo("replayed from archive");
        assertThat(replayed.dedupKey()).isEqualTo("replay-key");
        assertThat(replayed.runAt()).isAfterOrEqualTo(before);
        // The replay is a new lifecycle: created_at is the replay moment, not the year-old
        // publish time it carried in the archive. The archive row itself is gone.
        assertThat(replayed.createdAt()).isAfterOrEqualTo(before);
        assertThat(admin.findInArchive(id)).isEmpty();
        assertThat(countArchiveRows()).isZero();
    }

    @Test
    void replayRejectsLateFinalizationFromTheSameWorker() {
        ClaimedEvent stale = publishAndClaimArchiveMode("slow");
        UUID id = stale.id();
        Instant due = Instant.now().minusSeconds(1);
        assertThat(archiveStore().forceReclaim(id, WORKER, stale.claimedVersion(), due)).isTrue();
        WorkerId other = new WorkerId("replacement");
        ClaimedEvent replacement =
                archiveStore().claim(new ClaimRequest("ARCH_T", other, 1)).getFirst();
        assertThat(archiveStore().markProcessed(id, other, replacement.claimedVersion())).isTrue();

        assertThat(admin.replayFromArchive(id)).isEqualTo(ReplayOutcome.REPLAYED);
        ClaimedEvent current =
                archiveStore().claim(new ClaimRequest("ARCH_T", WORKER, 1)).getFirst();

        assertThat(archiveStore().markProcessed(id, WORKER, stale.claimedVersion())).isFalse();
        assertThat(archiveStore().markDisabled(id, WORKER, stale.claimedVersion(), "late"))
                .isFalse();
        assertThat(archiveStore().markForRetry(id, WORKER, stale.claimedVersion(), "late", due))
                .isFalse();
        assertThat(archiveStore().release(id, WORKER, stale.claimedVersion(), "late", due))
                .isFalse();
        assertThat(archiveStore().forceReclaim(id, WORKER, stale.claimedVersion(), due)).isFalse();
        assertThat(current.claimedVersion()).isEqualTo(replacement.claimedVersion() + 2);
        assertThat(archiveStore().markProcessed(id, WORKER, current.claimedVersion())).isTrue();
    }

    @Test
    @DisplayName("replayFromArchive() keeps a binary payload byte-exact")
    void replayFromArchive_binaryPayloadSurvives() {
        byte[] raw = new byte[] {0x00, (byte) 0xFF, 0x42, 0x00, (byte) 0x80};
        ClaimedEvent claimed =
                claimArchiveMode(
                        PendingEvent.builder()
                                .id(UUID.randomUUID())
                                .eventType("ARCH_T")
                                .payload(SerializedPayload.ofBytes(raw))
                                .payloadFormat("test-binary")
                                .payloadClass("java.lang.String")
                                .priority((short) 0)
                                .runAt(Instant.now().minusSeconds(1))
                                .traceContext(Map.of())
                                .build());
        assertThat(archiveStore().markProcessed(claimed.id(), WORKER, claimed.claimedVersion()))
                .isTrue();

        assertThat(admin.replayFromArchive(claimed.id())).isEqualTo(ReplayOutcome.REPLAYED);

        Event replayed = store.findById(claimed.id()).orElseThrow();
        assertThat(replayed.payload().isText()).isFalse();
        assertThat(replayed.payload().requireBytes()).isEqualTo(raw);
        assertThat(replayed.payloadFormat()).isEqualTo("test-binary");
    }

    @Test
    @DisplayName("replayFromArchive() with an unknown id reports NOT_FOUND")
    void replayFromArchive_unknownId_notFound() {
        assertThat(admin.replayFromArchive(UUID.randomUUID())).isEqualTo(ReplayOutcome.NOT_FOUND);
    }

    @Test
    @DisplayName("replay next to a live PENDING of the same key inserts; the next claim collapses")
    void replayFromArchive_pendingSameKey_insertsAndTheClaimCollapses() {
        UUID archivedId = archiveOne("processed-first", "shared-key");
        // A fresh PENDING event with the same (type, key) is already scheduled.
        var pendingSameKey = pendingKeyed("scheduled-later", "shared-key");
        archiveStore().save(pendingSameKey);

        assertThat(admin.replayFromArchive(archivedId)).isEqualTo(ReplayOutcome.REPLAYED);

        // Both rows are PENDING (ADR-0037: a key never blocks an insert), the archive row moved.
        assertThat(store.findById(archivedId).orElseThrow().status())
                .isEqualTo(EventStatus.PENDING);
        assertThat(admin.findInArchive(archivedId)).isEmpty();
        // The claim keeps the older live row and sweeps the replayed one — back into the archive,
        // since this store archives, marked as coalesced.
        List<ClaimedEvent> claimed = archiveStore().claim(new ClaimRequest("ARCH_T", WORKER, 10));
        assertThat(claimed)
                .singleElement()
                .satisfies(
                        ce -> {
                            assertThat(ce.id()).isEqualTo(pendingSameKey.id());
                            assertThat(ce.coalesced())
                                    .extracting(CoalescedEvent::id)
                                    .containsExactly(archivedId);
                        });
        assertThat(admin.findInArchive(archivedId)).isPresent();
        // The swept row already had a version from its first replay. The next replay must
        // advance it even though the duplicate itself never entered PROCESSING this time.
        assertThat(admin.replayFromArchive(archivedId)).isEqualTo(ReplayOutcome.REPLAYED);
        assertThat(store.findById(archivedId).orElseThrow().version()).isEqualTo(3);
    }

    @Test
    @DisplayName("replayAllFromArchive() replays keyed and keyless rows alike")
    void replayAllFromArchive_replaysKeyedAndKeylessRows() {
        archiveOne("a", "key-a");
        archiveOne("b", "key-b");
        archiveOne("c", null);
        UUID keyed = archiveOne("d", "key-live");
        archiveStore().save(pendingKeyed("live", "key-live"));

        ReplayAllResult result = admin.replayAllFromArchive("ARCH_T", null, null, 100, null);

        assertThat(result.replayed()).isEqualTo(4);
        assertThat(result.idInUse()).isZero();
        assertThat(result.next()).isNotNull();
        assertThat(admin.findInArchive(keyed)).isEmpty();
        assertThat(store.findById(keyed).orElseThrow().status()).isEqualTo(EventStatus.PENDING);
        assertThat(countArchiveRows()).isZero();
    }

    @Test
    @DisplayName("duplicate key inside one bulk batch: both rows replay, the claim collapses them")
    void replayAllFromArchive_intraBatchDuplicateKey() {
        UUID first = archiveOne("first", "dup-key");
        UUID second = archiveOne("second", "dup-key");

        ReplayAllResult result = admin.replayAllFromArchive("ARCH_T", null, null, 100, null);

        assertThat(result.replayed()).isEqualTo(2);
        assertThat(store.findById(first)).isPresent();
        assertThat(store.findById(second)).isPresent();
        assertThat(countArchiveRows()).isZero();
        assertThat(store.claim(new ClaimRequest("ARCH_T", WORKER, 10)))
                .singleElement()
                .satisfies(ce -> assertThat(ce.coalesced()).hasSize(1));
    }

    @Test
    @DisplayName("replayAllFromArchive() respects the archived_at window and the limit")
    void replayAllFromArchive_respectsWindowAndLimit() {
        UUID first = archiveOne("w-1", null);
        UUID second = archiveOne("w-2", null);
        UUID third = archiveOne("w-3", null);
        Instant firstAt = admin.findInArchive(first).orElseThrow().archivedAt();
        Instant thirdAt = admin.findInArchive(third).orElseThrow().archivedAt();

        // Exclusive bounds cut off the first and the third row.
        ReplayAllResult windowed =
                admin.replayAllFromArchive("ARCH_T", firstAt, thirdAt, 100, null);
        assertThat(windowed.replayed()).isEqualTo(1);
        assertThat(store.findById(second)).isPresent();

        // The limit caps how many of the remaining rows are considered.
        ReplayAllResult limited = admin.replayAllFromArchive("ARCH_T", null, null, 1, null);
        assertThat(limited.replayed()).isEqualTo(1);
        assertThat(countArchiveRows()).isEqualTo(1);
    }

    @Test
    @DisplayName("a live id does not abort the batch: that row is counted and the rest replays")
    void replayAllFromArchive_liveIdIsSkippedNotFatal() {
        UUID clean = archiveOne("clean", null);
        UUID collides = archiveOne("collides", null);
        // The application re-published the archived event's explicit UUID; the live row is
        // PROCESSING — a primary-key collision the blocked anti-join must turn into a skipped row.
        ClaimedEvent live = claimArchiveMode(pendingWithId(collides, "republished", null));
        assertThat(live.id()).isEqualTo(collides);

        ReplayAllResult result = admin.replayAllFromArchive("ARCH_T", null, null, 100, null);

        assertThat(result.replayed()).isEqualTo(1);
        assertThat(result.idInUse()).isEqualTo(1);
        // The clean row moved; the colliding one stayed archived and the live event is untouched.
        assertThat(store.findById(clean).orElseThrow().status()).isEqualTo(EventStatus.PENDING);
        assertThat(admin.findInArchive(clean)).isEmpty();
        assertThat(admin.findInArchive(collides)).isPresent();
        assertThat(store.findById(collides).orElseThrow().status())
                .isEqualTo(EventStatus.PROCESSING);
    }

    @Test
    @DisplayName("single replay onto a live id reports ID_IN_USE and keeps the archive row")
    void replayFromArchive_liveId_reportsIdInUse() {
        UUID id = archiveOne("collides", null);
        claimArchiveMode(pendingWithId(id, "republished", null));

        assertThat(admin.replayFromArchive(id)).isEqualTo(ReplayOutcome.ID_IN_USE);

        assertThat(admin.findInArchive(id)).isPresent();
        assertThat(store.findById(id).orElseThrow().status()).isEqualTo(EventStatus.PROCESSING);
    }

    @Test
    @DisplayName("the cursor walks past rows that stay archived, so a sweep terminates")
    void replayAllFromArchive_cursorAdvancesPastRowsThatStay() {
        // A row that cannot move (its id is live) between two that can. Without a cursor the same
        // window would return it forever.
        UUID keyed = archiveOne("keyed", "live-key");
        UUID movable = archiveOne("movable", null);
        UUID collides = archiveOne("collides", null);
        claimArchiveMode(pendingWithId(collides, "republished", null));
        archiveStore().save(pendingKeyed("already-scheduled", "live-key"));

        int replayed = 0;
        int considered = 0;
        int batches = 0;
        ArchiveCursor cursor = null;
        ReplayAllResult batch;
        do {
            batch = admin.replayAllFromArchive("ARCH_T", null, null, 1, cursor);
            cursor = batch.next();
            replayed += batch.replayed();
            considered += batch.replayed() + batch.idInUse();
            batches++;
            assertThat(batches).isLessThan(10); // a stalled sweep must fail, not hang
        } while (cursor != null);

        // Every archive row was visited exactly once across the sweep, one per batch, and the
        // fourth batch came back empty to end it. The keyed row replays next to its live twin
        // (ADR-0037); only the live id stays archived.
        assertThat(considered).isEqualTo(3);
        assertThat(replayed).isEqualTo(2);
        assertThat(batches).isEqualTo(4);
        assertThat(store.findById(movable)).isPresent();
        assertThat(store.findById(keyed)).isPresent();
        assertThat(admin.findInArchive(collides)).isPresent();
    }

    @Test
    @DisplayName("V009 index covers the bulk-replay access path (event_type, archived_at, id)")
    void replayIndexExists() {
        try (Connection conn = PostgresTestEnvironment.dataSource().getConnection();
                Statement st = conn.createStatement()) {
            var rs =
                    st.executeQuery(
                            "SELECT indexdef FROM pg_indexes WHERE schemaname = '"
                                    + PostgresTestEnvironment.SCHEMA
                                    + "' AND indexname = 'idx_archive_event_type_archived_at'");
            assertThat(rs.next()).as("idx_archive_event_type_archived_at must exist").isTrue();
            // Column order is the point of the index, not its mere existence: event_type must lead
            // so the scan starts inside the type, and (archived_at, id) must follow in that order
            // so the ORDER BY and the keyset predicate are both index-resolvable.
            assertThat(rs.getString(1)).contains("(event_type, archived_at, id)");
        } catch (SQLException e) {
            throw new IllegalStateException(e);
        }
    }

    // ---------------------------------------------------------------------------------------------
    // helpers
    // ---------------------------------------------------------------------------------------------

    private UUID archiveAt(PendingEvent pending, Instant at) throws SQLException {
        UUID id = archiveOne(pending);
        String sql =
                "UPDATE "
                        + PostgresTestEnvironment.SCHEMA
                        + ".event_archive SET archived_at = ? WHERE id = ?";
        try (Connection conn = PostgresTestEnvironment.dataSource().getConnection();
                PreparedStatement ps = conn.prepareStatement(sql)) {
            ps.setTimestamp(1, Timestamp.from(at));
            ps.setObject(2, id);
            assertThat(ps.executeUpdate()).isOne();
        }
        return id;
    }

    private UUID archiveOne(String payload, @Nullable String dedupKey) {
        return archiveOne(pendingKeyed(payload, dedupKey));
    }

    private UUID archiveOne(PendingEvent pending) {
        ClaimedEvent claimed = claimArchiveMode(pending);
        assertThat(archiveStore().markProcessed(claimed.id(), WORKER, claimed.claimedVersion()))
                .isTrue();
        return claimed.id();
    }

    private PendingEvent pendingKeyed(String payload, @Nullable String dedupKey) {
        return pendingWithId(UUID.randomUUID(), payload, dedupKey);
    }

    /**
     * A publish that reuses an explicit UUID — how a replayed id ends up live again.
     */
    private PendingEvent pendingWithId(UUID id, String payload, @Nullable String dedupKey) {
        return PendingEvent.builder()
                .id(id)
                .eventType("ARCH_T")
                .payload(SerializedPayload.ofText("\"" + payload + "\""))
                .payloadFormat("test-json")
                .payloadClass("java.lang.String")
                .priority((short) 0)
                .runAt(Instant.now().minusSeconds(1))
                .traceContext(Map.of())
                .dedupKey(dedupKey)
                .build();
    }

    private ClaimedEvent publishAndClaimArchiveMode(String payload) {
        var p = pending("ARCH_T", payload);
        archiveStore().save(p);
        return archiveStore().claim(new ClaimRequest("ARCH_T", WORKER, 10)).stream()
                .filter(ce -> ce.id().equals(p.id()))
                .findFirst()
                .orElseThrow();
    }

    private ClaimedEvent claimArchiveMode(PendingEvent p) {
        archiveStore().save(p);
        return archiveStore().claim(new ClaimRequest(p.eventType(), WORKER, 10)).stream()
                .filter(ce -> ce.id().equals(p.id()))
                .findFirst()
                .orElseThrow();
    }

    private PostgresEventStore archiveStore() {
        if (archiveStore == null) {
            archiveStore =
                    new PostgresEventStore(
                            PostgresTestEnvironment.connectionSupplier(),
                            PostgresStorageProperties.builder()
                                    .schema(PostgresTestEnvironment.SCHEMA)
                                    .tablePrefix("")
                                    .archiveEnabled(true)
                                    .metricsCacheTtl(Duration.ofSeconds(30))
                                    .build(),
                            Clock.system(),
                            MetricsSnapshotCache.noop());
        }
        return archiveStore;
    }

    /**
     * Ages an archived row's {@code created_at} so a copied timestamp would be unmistakable.
     */
    private static void backdateArchivedCreatedAt(UUID id, Duration age) {
        try (Connection conn = PostgresTestEnvironment.dataSource().getConnection();
                Statement st = conn.createStatement()) {
            int updated =
                    st.executeUpdate(
                            "UPDATE "
                                    + PostgresTestEnvironment.SCHEMA
                                    + ".event_archive SET created_at = now() - interval '"
                                    + age.toSeconds()
                                    + " seconds' WHERE id = '"
                                    + id
                                    + "'");
            assertThat(updated).isOne();
        } catch (SQLException e) {
            throw new IllegalStateException(e);
        }
    }

    private static int countArchiveRows() {
        try (Connection conn = PostgresTestEnvironment.dataSource().getConnection();
                Statement st = conn.createStatement()) {
            var rs =
                    st.executeQuery(
                            "SELECT count(*) FROM "
                                    + PostgresTestEnvironment.SCHEMA
                                    + ".event_archive");
            rs.next();
            return rs.getInt(1);
        } catch (SQLException e) {
            throw new IllegalStateException(e);
        }
    }
}
