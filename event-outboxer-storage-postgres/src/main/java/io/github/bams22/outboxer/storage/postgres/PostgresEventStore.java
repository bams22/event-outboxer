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

import static io.github.bams22.outboxer.storage.postgres.internal.EventRows.ARCHIVE_COLUMNS;
import static io.github.bams22.outboxer.storage.postgres.internal.EventRows.ARCHIVE_COPY_COLUMNS;
import static io.github.bams22.outboxer.storage.postgres.internal.EventRows.EVENT_COLUMNS;
import static io.github.bams22.outboxer.storage.postgres.internal.EventRows.IMMUTABLE_COLUMNS;
import static io.github.bams22.outboxer.storage.postgres.internal.EventRows.qualified;

import io.github.bams22.outboxer.domain.ClaimedEvent;
import io.github.bams22.outboxer.domain.CoalescedEvent;
import io.github.bams22.outboxer.domain.Event;
import io.github.bams22.outboxer.domain.PendingEvent;
import io.github.bams22.outboxer.domain.SerializedPayload;
import io.github.bams22.outboxer.domain.WorkerId;
import io.github.bams22.outboxer.domain.exception.EventStoreException;
import io.github.bams22.outboxer.spi.ClaimRequest;
import io.github.bams22.outboxer.spi.Clock;
import io.github.bams22.outboxer.spi.ConnectionSupplier;
import io.github.bams22.outboxer.spi.EventStore;
import io.github.bams22.outboxer.spi.LocalClaimRecovery;
import io.github.bams22.outboxer.spi.MetricsSnapshotCache;
import io.github.bams22.outboxer.spi.OutboxMetricsSnapshot;
import io.github.bams22.outboxer.spi.OutboxMetricsSnapshot.EventTypeStats;
import io.github.bams22.outboxer.storage.postgres.internal.EventRows;
import io.github.bams22.outboxer.storage.postgres.internal.FlatMapJson;
import io.github.bams22.outboxer.storage.postgres.internal.JsonbHandler;
import io.github.bams22.outboxer.storage.postgres.internal.OutboxJdbcRunner;
import io.github.bams22.outboxer.storage.postgres.internal.OutboxJdbcRunner.ParameterBinder;
import java.sql.Array;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.sql.Timestamp;
import java.sql.Types;
import java.time.Instant;
import java.util.ArrayList;
import java.util.Collection;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;
import java.util.Set;
import java.util.UUID;
import org.jspecify.annotations.Nullable;

/**
 * PostgreSQL implementation of {@link EventStore}. Every SQL statement is the one documented in
 * STORAGE.md §Key queries. The adapter is Spring-free: it only consumes a {@link
 * ConnectionSupplier} to participate in the caller's transaction (ADR-0002).
 *
 * <p>Column lists are not spelled out here: the insert, the lookups, the archive copies and the
 * claim's {@code RETURNING} are built from {@link EventRows}, which {@link PostgresOutboxAdmin}
 * shares, so a column is added in one place for both classes.
 */
public final class PostgresEventStore implements EventStore {

    private final ConnectionSupplier connections;
    private final OutboxJdbcRunner jdbc;
    private final SchemaResolver tables;
    private final LocalClaimRecovery localRecovery;
    private final PostgresStorageProperties properties;
    private final Clock clock;

    private final String sqlInsert;
    private final String sqlClaim;
    private final String sqlMarkProcessedNoArchive;
    private final String sqlMarkProcessedWithArchive;
    private final String sqlMarkForRetry;
    private final String sqlRelease;
    private final String sqlReleaseClaimed;
    private final String sqlMarkDisabled;
    private final String sqlForceReclaim;
    private final String sqlSweepStale;
    private final String sqlReclaimOrphans;
    private final String sqlFindById;
    private final String sqlMetrics;

    private final MetricsSnapshotCache metricsCache;

    public PostgresEventStore(
            ConnectionSupplier connections,
            PostgresStorageProperties properties,
            Clock clock,
            MetricsSnapshotCache metricsCache) {
        this.connections = connections;
        this.jdbc =
                new OutboxJdbcRunner(
                        Objects.requireNonNull(connections, "connections must not be null"));
        this.properties = Objects.requireNonNull(properties, "properties must not be null");
        this.clock = Objects.requireNonNull(clock, "clock must not be null");
        this.metricsCache = Objects.requireNonNull(metricsCache, "metricsCache must not be null");
        this.tables = new SchemaResolver(properties);
        this.localRecovery = new PostgresLocalClaimRecovery(jdbc, tables);

        // Unconditional, keyed or not (ADR-0037): duplicates of a dedup key are collapsed by the
        // claim statement, never by the insert. A duplicate primary key still raises normally.
        this.sqlInsert =
                "INSERT INTO "
                        + tables.events()
                        + " ("
                        + IMMUTABLE_COLUMNS
                        + ", status, created_at, run_at) VALUES (?, ?, ?::jsonb, ?, ?, ?, ?,"
                        + " ?::jsonb, ?, 'PENDING', now(), ?)";

        this.sqlClaim = claimSql();

        this.sqlMarkProcessedNoArchive =
                "DELETE FROM "
                        + tables.events()
                        + " WHERE id = ? AND version = ? AND claimed_by = ? AND status ="
                        + " 'PROCESSING'";

        // Single-statement archive finalize: the guarded DELETE and the archive INSERT run as one
        // atomic CTE. A two-statement variant (INSERT ... SELECT, then DELETE) had a race window —
        // if the watchdog / orphan recovery bumped `version` between the two, the committed archive
        // INSERT became an orphan row whose PK blocked every future markProcessed of that event.
        this.sqlMarkProcessedWithArchive =
                "WITH del AS ("
                        + "  DELETE FROM "
                        + tables.events()
                        + "  WHERE id = ? AND version = ? AND claimed_by = ? AND status ="
                        + " 'PROCESSING'  RETURNING "
                        + ARCHIVE_COPY_COLUMNS
                        + ") INSERT INTO "
                        + tables.archive()
                        + " ("
                        + ARCHIVE_COLUMNS
                        + ") SELECT "
                        + ARCHIVE_COPY_COLUMNS
                        + ", now(), ? FROM del";

        this.sqlMarkForRetry =
                "UPDATE "
                        + tables.events()
                        + " SET status = 'PENDING', claimed_by = NULL, claimed_at = NULL, attempts"
                        + " = attempts + 1, version = version + 1, last_fail_reason = ?, run_at = ?"
                        + " WHERE id = ? AND version = ? AND claimed_by = ? AND status ="
                        + " 'PROCESSING'";

        this.sqlRelease =
                "UPDATE "
                        + tables.events()
                        + " SET status = 'PENDING', claimed_by = NULL, claimed_at = NULL, version ="
                        + " version + 1, last_fail_reason = ?, run_at = ? WHERE id = ? AND version"
                        + " = ? AND claimed_by = ? AND status = 'PROCESSING'";

        this.sqlReleaseClaimed =
                "UPDATE "
                        + tables.events()
                        + " SET status = 'PENDING', claimed_by = NULL, claimed_at = NULL, version ="
                        + " version + 1, last_fail_reason = 'released: worker shutdown', run_at = ?"
                        + " WHERE claimed_by = ? AND status = 'PROCESSING'";

        this.sqlMarkDisabled =
                "UPDATE "
                        + tables.events()
                        + " SET status = 'DISABLED', claimed_by = NULL, claimed_at = NULL, version"
                        + " = version + 1, last_fail_reason = ? WHERE id = ? AND version = ? AND"
                        + " claimed_by = ? AND status = 'PROCESSING'";

        this.sqlForceReclaim =
                "UPDATE "
                        + tables.events()
                        + " SET status = 'PENDING', claimed_by = NULL, claimed_at = NULL, attempts"
                        + " = attempts + 1, version = version + 1, last_fail_reason = 'stuck:"
                        + " handler exceeded handlerMaxRuntime', run_at = ? WHERE id = ? AND"
                        + " version = ? AND claimed_by = ? AND status = 'PROCESSING'";

        // Served by idx_events_processing_claimed_at (partial, WHERE status='PROCESSING') — the
        // index V001 created for exactly this scan. DB-clock comparison, consistent with findDead.
        this.sqlSweepStale =
                "WITH candidates AS (SELECT id FROM "
                        + tables.events()
                        + " WHERE status = 'PROCESSING' AND claimed_at < now() - make_interval(secs"
                        + " => ?) ORDER BY claimed_at LIMIT ? FOR UPDATE SKIP LOCKED) UPDATE "
                        + tables.events()
                        + " e SET status = 'PENDING', claimed_by = NULL, claimed_at = NULL, "
                        + "attempts = attempts + 1, version = version + 1, "
                        + "last_fail_reason = 'swept: stale PROCESSING claim', run_at = now() "
                        + "FROM candidates c WHERE e.id = c.id AND e.status = 'PROCESSING'";

        this.sqlReclaimOrphans =
                "UPDATE "
                        + tables.events()
                        + " e SET status = 'PENDING', attempts = attempts + 1, last_fail_reason ="
                        + " 'orphan-recovered: worker ' || e.claimed_by || ' was stale', claimed_by"
                        + " = NULL, claimed_at = NULL, version = version + 1, run_at = ? WHERE"
                        + " e.claimed_by = ANY(?) AND e.status = 'PROCESSING'";

        this.sqlFindById = "SELECT " + EVENT_COLUMNS + " FROM " + tables.events() + " WHERE id = ?";

        this.sqlMetrics =
                "SELECT event_type, status, count(*) AS cnt, "
                        + "min(run_at) FILTER (WHERE status = 'PENDING') AS oldest_pending, "
                        + "min(claimed_at) FILTER (WHERE status = 'PROCESSING') AS oldest_claimed "
                        + "FROM "
                        + tables.events()
                        + " GROUP BY event_type, status";
    }

    /**
     * Upper bound on the due duplicates one claim statement sweeps (ADR-0037). Keeps the
     * statement's latency predictable under a burst on one key — the harness measured ~5 µs per
     * swept row, 5 ms at the cap; whatever is left is swept by the next claim of the type.
     */
    static final int CLAIM_DEDUP_SWEEP_CAP = 1_000;

    /**
     * {@code last_fail_reason} of a swept duplicate in the archive (ADR-0037).
     */
    static final String COALESCED_REASON = "coalesced at claim";

    /**
     * The claim statement (ADR-0014 claim, ADR-0037 coalescing). {@code picked} is the locking CTE.
     * On top of it, {@code keep} elects one representative per dedup key among the picked rows —
     * {@code DISTINCT ON} is legal there because the locking already happened in {@code picked} and
     * a locking clause cannot carry {@code DISTINCT} —, {@code dup} locks every other due PENDING
     * row of those keys, inside the batch and beyond it up to {@link #CLAIM_DEDUP_SWEEP_CAP} rows,
     * skipping rows another worker holds, and {@code gone} deletes them (moving them to the archive
     * first when archiving is on, marked {@code coalesced at claim}). Only keyless rows and
     * representatives enter {@code claimed}. A duplicate beyond the sweep cap stays PENDING
     * even if it is in {@code picked}. The final SELECT attaches the ids and trace contexts
     * aggregated in {@code swept} and restores the requested order, which an UPDATE's
     * {@code RETURNING} need not preserve.
     *
     * <p>Correctness without a publisher-side pin: only committed rows are visible to {@code dup},
     * and the sweep precedes the handler by construction, so every publish that was swept had
     * committed before the representative's handler started — the ADR-0021 visibility guarantee. A
     * publish still in flight is invisible, stays its own row and runs later on its own. Rows with
     * a future {@code run_at} are never swept: a deferred twin is a separate intent.
     */
    private String claimSql() {
        String events = tables.events();
        String gone =
                properties.archiveEnabled()
                        ? "gone AS (DELETE FROM "
                                + events
                                + " e USING dup WHERE e.id = dup.id RETURNING "
                                + qualified("e", IMMUTABLE_COLUMNS)
                                + ", e.attempts, e.created_at, e.run_at, e.version, '"
                                + COALESCED_REASON
                                + "' AS last_fail_reason), archived AS (INSERT INTO "
                                + tables.archive()
                                + " ("
                                + ARCHIVE_COLUMNS
                                + ") SELECT "
                                + ARCHIVE_COPY_COLUMNS
                                + ", now(), ? FROM gone) "
                        : "gone AS (DELETE FROM "
                                + events
                                + " e USING dup WHERE e.id = dup.id RETURNING e.id, e.dedup_key,"
                                + " e.trace_context) ";
        return "WITH picked AS ("
                + "  SELECT id, dedup_key, priority, run_at FROM "
                + events
                + "  WHERE event_type = ? AND status = 'PENDING' AND run_at <= now()"
                + "  ORDER BY priority DESC, run_at"
                + "  LIMIT ?"
                + "  FOR UPDATE SKIP LOCKED"
                + "), keep AS ("
                + "  SELECT DISTINCT ON (dedup_key) id, dedup_key FROM picked"
                + "  WHERE dedup_key IS NOT NULL"
                + "  ORDER BY dedup_key, priority DESC, run_at, id"
                + "), dup AS ("
                + "  SELECT d.id FROM "
                + events
                + " d JOIN keep k ON d.dedup_key = k.dedup_key"
                + "  WHERE d.event_type = ? AND d.status = 'PENDING' AND d.run_at <= now()"
                + "  AND d.id <> k.id"
                + "  LIMIT ?"
                + "  FOR UPDATE OF d SKIP LOCKED"
                + "), "
                + gone
                // One aggregation pass over the swept rows, joined per representative. Correlated
                // array_agg subqueries in RETURNING ran once per returned row (2 x N scans of
                // gone): ~1.6 ms on a 50-row claim, 0.50 -> 1.86 ms mean on the 1 024-key cell.
                + ", swept AS ("
                + "  SELECT dedup_key, array_agg(id ORDER BY id) AS ids,"
                + " array_agg(trace_context::text ORDER BY id) AS contexts FROM gone GROUP BY"
                + " dedup_key"
                + "), claimed AS (UPDATE "
                + events
                + " e SET status = 'PROCESSING', claimed_by = ?, claimed_at = now(),"
                + " version = version + 1 FROM picked WHERE e.id = picked.id"
                + " AND (picked.dedup_key IS NULL OR picked.id IN (SELECT id FROM keep))"
                + " RETURNING "
                + qualified("e", IMMUTABLE_COLUMNS)
                + ", e.attempts, e.created_at, e.run_at, e.claimed_at, e.version)"
                + " SELECT c.*, s.ids AS coalesced_ids, s.contexts AS coalesced_contexts"
                + " FROM claimed c LEFT JOIN swept s ON s.dedup_key = c.dedup_key"
                + " ORDER BY c.priority DESC, c.run_at";
    }

    // ---------------------------------------------------------------------------------------------
    // save / saveAll / findById
    // ---------------------------------------------------------------------------------------------

    @Override
    public void save(PendingEvent event) {
        Objects.requireNonNull(event, "event must not be null");
        try {
            jdbc.update(sqlInsert, ps -> bindPending(ps, event));
        } catch (SQLException ex) {
            throw new EventStoreException("failed to save event " + event.id(), ex);
        }
    }

    @Override
    public void saveAll(List<PendingEvent> events) {
        Objects.requireNonNull(events, "events must not be null");
        if (events.isEmpty()) {
            return;
        }
        try {
            jdbc.doWork(
                    conn -> {
                        try (PreparedStatement ps = conn.prepareStatement(sqlInsert)) {
                            for (PendingEvent pe : events) {
                                bindPending(ps, pe);
                                ps.addBatch();
                            }
                            ps.executeBatch();
                        }
                        return null;
                    });
        } catch (SQLException ex) {
            throw new EventStoreException("failed to saveAll (" + events.size() + " events)", ex);
        }
    }

    @Override
    public Optional<Event> findById(UUID id) {
        Objects.requireNonNull(id, "id must not be null");
        try {
            return jdbc.queryOne(sqlFindById, ps -> ps.setObject(1, id), EventRows::readEvent);
        } catch (SQLException ex) {
            throw new EventStoreException("findById(" + id + ") failed", ex);
        }
    }

    // ---------------------------------------------------------------------------------------------
    // claim
    // ---------------------------------------------------------------------------------------------

    @Override
    public List<ClaimedEvent> claim(ClaimRequest request) {
        Objects.requireNonNull(request, "request must not be null");
        try {
            return jdbc.updateReturning(
                    sqlClaim,
                    ps -> {
                        ps.setString(1, request.eventType());
                        ps.setInt(2, request.limit());
                        ps.setString(3, request.eventType());
                        ps.setInt(4, CLAIM_DEDUP_SWEEP_CAP);
                        int next = 5;
                        if (properties.archiveEnabled()) {
                            ps.setString(next++, request.workerId().value()); // archived_by
                        }
                        ps.setString(next, request.workerId().value()); // claimed_by
                    },
                    PostgresEventStore::readClaimed);
        } catch (SQLException ex) {
            throw new EventStoreException("claim(" + request.eventType() + ") failed", ex);
        }
    }

    // ---------------------------------------------------------------------------------------------
    // finalize operations
    // ---------------------------------------------------------------------------------------------

    @Override
    public boolean markProcessed(UUID id, WorkerId workerId, long claimedVersion) {
        Objects.requireNonNull(id, "id must not be null");
        Objects.requireNonNull(workerId, "workerId must not be null");
        if (!properties.archiveEnabled()) {
            return runFinalize(
                    sqlMarkProcessedNoArchive,
                    ps -> {
                        ps.setObject(1, id);
                        ps.setLong(2, claimedVersion);
                        ps.setString(3, workerId.value());
                    });
        }
        return runFinalize(
                sqlMarkProcessedWithArchive,
                ps -> {
                    ps.setObject(1, id);
                    ps.setLong(2, claimedVersion);
                    ps.setString(3, workerId.value());
                    ps.setString(4, workerId.value());
                });
    }

    @Override
    public boolean markForRetry(
            UUID id, WorkerId workerId, long claimedVersion, String reason, Instant runAt) {
        Objects.requireNonNull(id, "id must not be null");
        Objects.requireNonNull(workerId, "workerId must not be null");
        Objects.requireNonNull(reason, "reason must not be null");
        Objects.requireNonNull(runAt, "runAt must not be null");
        return runFinalize(
                sqlMarkForRetry,
                ps -> {
                    ps.setString(1, trim(reason));
                    ps.setTimestamp(2, Timestamp.from(runAt));
                    ps.setObject(3, id);
                    ps.setLong(4, claimedVersion);
                    ps.setString(5, workerId.value());
                });
    }

    @Override
    public Set<UUID> markProcessedAll(List<ProcessedMark> marks, WorkerId workerId) {
        Objects.requireNonNull(marks, "marks must not be null");
        Objects.requireNonNull(workerId, "workerId must not be null");
        if (marks.isEmpty()) {
            return Set.of();
        }
        if (marks.size() == 1) {
            // Trickle path: reuse the precomputed single-row statement instead of building SQL.
            ProcessedMark mark = marks.getFirst();
            return markProcessed(mark.id(), workerId, mark.claimedVersion())
                    ? Set.of(mark.id())
                    : Set.of();
        }
        boolean archive = properties.archiveEnabled();
        String sql =
                archive
                        ? buildMarkProcessedAllWithArchive(marks.size())
                        : buildMarkProcessedAllNoArchive(marks.size());
        try {
            List<UUID> applied =
                    jdbc.updateReturning(
                            sql,
                            ps -> {
                                int i = 1;
                                for (ProcessedMark mark : marks) {
                                    ps.setObject(i++, mark.id());
                                    ps.setLong(i++, mark.claimedVersion());
                                }
                                ps.setString(i++, workerId.value());
                                if (archive) {
                                    ps.setString(i, workerId.value());
                                }
                            },
                            rs -> (UUID) rs.getObject(1));
            return new HashSet<>(applied);
        } catch (SQLException ex) {
            throw new EventStoreException(
                    "markProcessedAll(" + marks.size() + " events) failed", ex);
        }
    }

    @Override
    public Set<UUID> markForRetryAll(List<RetryMark> marks, WorkerId workerId) {
        Objects.requireNonNull(marks, "marks must not be null");
        Objects.requireNonNull(workerId, "workerId must not be null");
        if (marks.isEmpty()) {
            return Set.of();
        }
        if (marks.size() == 1) {
            RetryMark mark = marks.getFirst();
            return markForRetry(
                            mark.id(), workerId, mark.claimedVersion(), mark.reason(), mark.runAt())
                    ? Set.of(mark.id())
                    : Set.of();
        }
        String sql = buildMarkForRetryAll(marks.size());
        try {
            List<UUID> applied =
                    jdbc.updateReturning(
                            sql,
                            ps -> {
                                int i = 1;
                                for (RetryMark mark : marks) {
                                    ps.setObject(i++, mark.id());
                                    ps.setLong(i++, mark.claimedVersion());
                                    ps.setString(i++, trim(mark.reason()));
                                    ps.setTimestamp(i++, Timestamp.from(mark.runAt()));
                                }
                                ps.setString(i, workerId.value());
                            },
                            rs -> (UUID) rs.getObject(1));
            return new HashSet<>(applied);
        } catch (SQLException ex) {
            throw new EventStoreException(
                    "markForRetryAll(" + marks.size() + " events) failed", ex);
        }
    }

    /**
     * Builds the multi-row form of {@code sqlMarkProcessedNoArchive}: one guarded DELETE joined
     * against a VALUES list, {@code RETURNING id} as the per-row optimistic-locking verdicts
     * (ADR-0014, batch form). The SQL depends on the batch size, so it is built per call.
     */
    private String buildMarkProcessedAllNoArchive(int size) {
        return "DELETE FROM "
                + tables.events()
                + " e USING (VALUES "
                + valuesRows(size, "(?::uuid, ?::bigint)", "(?, ?)")
                + ") AS k(id, ver) "
                + "WHERE e.id = k.id AND e.version = k.ver AND e.claimed_by = ? "
                + "AND e.status = 'PROCESSING' "
                + "RETURNING e.id";
    }

    /**
     * Multi-row form of {@code sqlMarkProcessedWithArchive}: the same single-statement CTE as the
     * single-row variant (guarded DELETE and archive INSERT are atomic — see the race note on
     * {@code sqlMarkProcessedWithArchive}), joined against a VALUES list. {@code RETURNING id} of
     * the INSERT reports exactly the rows that were deleted and archived.
     */
    private String buildMarkProcessedAllWithArchive(int size) {
        return "WITH del AS ("
                + "  DELETE FROM "
                + tables.events()
                + " e USING (VALUES "
                + valuesRows(size, "(?::uuid, ?::bigint)", "(?, ?)")
                + ") AS k(id, ver)   WHERE e.id = k.id AND e.version = k.ver AND e.claimed_by = ?"
                + " AND e.status = 'PROCESSING'  RETURNING "
                + qualified("e", ARCHIVE_COPY_COLUMNS)
                + ") INSERT INTO "
                + tables.archive()
                + " ("
                + ARCHIVE_COLUMNS
                + ") SELECT "
                + ARCHIVE_COPY_COLUMNS
                + ", now(), ? FROM del RETURNING id";
    }

    /**
     * Multi-row form of {@code sqlMarkForRetry}: one guarded UPDATE joined against a VALUES list
     * carrying the per-event {@code reason} and {@code runAt}.
     */
    private String buildMarkForRetryAll(int size) {
        return "UPDATE "
                + tables.events()
                + " e SET status = 'PENDING', claimed_by = NULL, claimed_at = NULL, "
                + "attempts = attempts + 1, version = version + 1, "
                + "last_fail_reason = k.reason, run_at = k.run_at "
                + "FROM (VALUES "
                + valuesRows(size, "(?::uuid, ?::bigint, ?::text, ?::timestamptz)", "(?, ?, ?, ?)")
                + ") AS k(id, ver, reason, run_at) "
                + "WHERE e.id = k.id AND e.version = k.ver AND e.claimed_by = ? "
                + "AND e.status = 'PROCESSING' "
                + "RETURNING e.id";
    }

    /**
     * Renders a VALUES row list: the first row carries explicit type casts (PostgreSQL infers the
     * column types of the whole VALUES list from them), the remaining rows are bare placeholders.
     */
    private static String valuesRows(int size, String firstRow, String nextRow) {
        return firstRow + (", " + nextRow).repeat(size - 1);
    }

    @Override
    public boolean release(
            UUID id, WorkerId workerId, long claimedVersion, String reason, Instant runAt) {
        Objects.requireNonNull(id, "id must not be null");
        Objects.requireNonNull(workerId, "workerId must not be null");
        Objects.requireNonNull(reason, "reason must not be null");
        Objects.requireNonNull(runAt, "runAt must not be null");
        return runFinalize(
                sqlRelease,
                ps -> {
                    ps.setString(1, trim(reason));
                    ps.setTimestamp(2, Timestamp.from(runAt));
                    ps.setObject(3, id);
                    ps.setLong(4, claimedVersion);
                    ps.setString(5, workerId.value());
                });
    }

    @Override
    public int releaseClaimed(WorkerId workerId, Instant now) {
        Objects.requireNonNull(workerId, "workerId must not be null");
        Objects.requireNonNull(now, "now must not be null");
        try {
            return jdbc.update(
                    sqlReleaseClaimed,
                    ps -> {
                        ps.setTimestamp(1, Timestamp.from(now));
                        ps.setString(2, workerId.value());
                    });
        } catch (SQLException ex) {
            throw new EventStoreException("releaseClaimed(" + workerId + ") failed", ex);
        }
    }

    @Override
    public boolean markDisabled(UUID id, WorkerId workerId, long claimedVersion, String reason) {
        Objects.requireNonNull(id, "id must not be null");
        Objects.requireNonNull(workerId, "workerId must not be null");
        Objects.requireNonNull(reason, "reason must not be null");
        return runFinalize(
                sqlMarkDisabled,
                ps -> {
                    ps.setString(1, trim(reason));
                    ps.setObject(2, id);
                    ps.setLong(3, claimedVersion);
                    ps.setString(4, workerId.value());
                });
    }

    @Override
    public boolean forceReclaim(UUID id, WorkerId workerId, long claimedVersion, Instant runAt) {
        Objects.requireNonNull(id, "id must not be null");
        Objects.requireNonNull(workerId, "workerId must not be null");
        Objects.requireNonNull(runAt, "runAt must not be null");
        return runFinalize(
                sqlForceReclaim,
                ps -> {
                    ps.setTimestamp(1, Timestamp.from(runAt));
                    ps.setObject(2, id);
                    ps.setLong(3, claimedVersion);
                    ps.setString(4, workerId.value());
                });
    }

    @Override
    public boolean ownsClaim(UUID id, WorkerId workerId, long version) {
        Objects.requireNonNull(id);
        Objects.requireNonNull(workerId);
        try {
            return jdbc.queryOne(
                            "SELECT 1 FROM "
                                    + tables.events()
                                    + " WHERE id = ? AND claimed_by = ? AND version = ? AND status"
                                    + " = 'PROCESSING'",
                            ps -> {
                                ps.setObject(1, id);
                                ps.setString(2, workerId.value());
                                ps.setLong(3, version);
                            },
                            rs -> true)
                    .orElse(false);
        } catch (SQLException ex) {
            throw new EventStoreException("ownsClaim failed", ex);
        }
    }

    @Override
    public Optional<LocalClaimRecovery> localClaimRecovery() {
        return Optional.of(localRecovery);
    }

    @Override
    public int sweepStaleOwned(
            java.time.Duration olderThan, int limit, WorkerId workerId, Set<UUID> protectedIds) {
        var candidates = localRecovery.find(olderThan, limit, workerId, protectedIds);
        return localRecovery.reclaim(olderThan, workerId, candidates);
    }

    @Override
    public int sweepStale(java.time.Duration olderThan, int limit) {
        Objects.requireNonNull(olderThan, "olderThan must not be null");
        if (limit <= 0) {
            throw new IllegalArgumentException("limit must be positive, got " + limit);
        }
        double thresholdSeconds = olderThan.toMillis() / 1000.0;
        try {
            return jdbc.update(
                    sqlSweepStale,
                    ps -> {
                        ps.setDouble(1, thresholdSeconds);
                        ps.setInt(2, limit);
                    });
        } catch (SQLException ex) {
            throw new EventStoreException("sweepStale failed", ex);
        }
    }

    /**
     * Use this store's exact tables and connections for relay administration. The transaction
     * boundary must bind the same supplier that the publisher uses to insert each copy.
     */
    public PostgresRelayStore relayStore(ConnectionSupplier transactionConnections) {
        requireSharedConnections(transactionConnections);
        return new PostgresRelayStore(connections, properties);
    }

    /**
     * Bind bulk job checkpoints to the same connection that inserts their copies.
     */
    public PostgresRelayJobStore relayJobStore(ConnectionSupplier transactionConnections) {
        requireSharedConnections(transactionConnections);
        return new PostgresRelayJobStore(connections, properties);
    }

    private void requireSharedConnections(ConnectionSupplier transactionConnections) {
        if (connections != transactionConnections) {
            throw new IllegalStateException(
                    "Relay administration and PostgresEventStore must share a ConnectionSupplier");
        }
    }

    boolean sharesWorkers(ConnectionSupplier supplier, SchemaResolver schema) {
        return connections == supplier && tables.workers().equals(schema.workers());
    }

    @Override
    public int reclaimOrphans(List<WorkerId> deadWorkers, Instant now) {
        Objects.requireNonNull(deadWorkers, "deadWorkers must not be null");
        Objects.requireNonNull(now, "now must not be null");
        if (deadWorkers.isEmpty()) {
            return 0;
        }
        String[] ids = deadWorkers.stream().map(WorkerId::value).toArray(String[]::new);
        try {
            // doWork's return is @Nullable only because generic callbacks may return null; this
            // callback always returns an update count.
            Integer reclaimed =
                    jdbc.doWork(
                            conn -> {
                                try (PreparedStatement ps =
                                        conn.prepareStatement(sqlReclaimOrphans)) {
                                    Array arr = conn.createArrayOf("varchar", ids);
                                    try {
                                        ps.setTimestamp(1, Timestamp.from(now));
                                        ps.setArray(2, arr);
                                        return ps.executeUpdate();
                                    } finally {
                                        arr.free();
                                    }
                                }
                            });
            return reclaimed == null ? 0 : reclaimed;
        } catch (SQLException ex) {
            throw new EventStoreException("reclaimOrphans failed", ex);
        }
    }

    // ---------------------------------------------------------------------------------------------
    // metrics
    // ---------------------------------------------------------------------------------------------

    @Override
    public OutboxMetricsSnapshot metricsSnapshot() {
        Optional<OutboxMetricsSnapshot> cached = metricsCache.get();
        if (cached.isPresent()) {
            return cached.get();
        }
        OutboxMetricsSnapshot fresh = computeMetrics(clock.now());
        metricsCache.put(fresh);
        return fresh;
    }

    private OutboxMetricsSnapshot computeMetrics(Instant now) {
        try {
            List<MetricsRow> rows =
                    jdbc.queryList(
                            sqlMetrics,
                            ParameterBinder.EMPTY,
                            rs ->
                                    new MetricsRow(
                                            rs.getString("event_type"),
                                            rs.getString("status"),
                                            rs.getLong("cnt"),
                                            EventRows.instantOrNull(
                                                    rs.getTimestamp("oldest_pending")),
                                            EventRows.instantOrNull(
                                                    rs.getTimestamp("oldest_claimed"))));
            long totalPending = 0;
            long totalProcessing = 0;
            long totalDisabled = 0;
            Instant oldestPending = null;
            Instant oldestClaimed = null;
            Map<String, long[]> perTypeCounts = new HashMap<>();
            Map<String, Instant> perTypeOldestPending = new HashMap<>();
            for (MetricsRow row : rows) {
                long[] counts = perTypeCounts.computeIfAbsent(row.eventType, _ -> new long[3]);
                switch (row.status) {
                    case "PENDING" -> {
                        totalPending += row.cnt;
                        counts[0] += row.cnt;
                        if (row.oldestPending != null) {
                            if (oldestPending == null
                                    || row.oldestPending.isBefore(oldestPending)) {
                                oldestPending = row.oldestPending;
                            }
                            Instant cur = perTypeOldestPending.get(row.eventType);
                            if (cur == null || row.oldestPending.isBefore(cur)) {
                                perTypeOldestPending.put(row.eventType, row.oldestPending);
                            }
                        }
                    }
                    case "PROCESSING" -> {
                        totalProcessing += row.cnt;
                        counts[1] += row.cnt;
                        if (row.oldestClaimed != null) {
                            if (oldestClaimed == null
                                    || row.oldestClaimed.isBefore(oldestClaimed)) {
                                oldestClaimed = row.oldestClaimed;
                            }
                        }
                    }
                    case "DISABLED" -> {
                        totalDisabled += row.cnt;
                        counts[2] += row.cnt;
                    }
                    default -> {
                        // forward-compatible; ignore unknown statuses
                    }
                }
            }
            List<EventTypeStats> perType = new ArrayList<>(perTypeCounts.size());
            for (Map.Entry<String, long[]> e : perTypeCounts.entrySet()) {
                long[] counts = e.getValue();
                perType.add(
                        EventTypeStats.builder()
                                .eventType(e.getKey())
                                .pending(counts[0])
                                .processing(counts[1])
                                .disabled(counts[2])
                                .oldestPendingRunAt(perTypeOldestPending.get(e.getKey()))
                                .build());
            }
            return OutboxMetricsSnapshot.builder()
                    .totalPending(totalPending)
                    .totalProcessing(totalProcessing)
                    .totalDisabled(totalDisabled)
                    .oldestPendingRunAt(oldestPending)
                    .oldestClaimedAt(oldestClaimed)
                    .takenAt(now)
                    .perType(perType)
                    .build();
        } catch (SQLException ex) {
            throw new EventStoreException("metricsSnapshot failed", ex);
        }
    }

    // ---------------------------------------------------------------------------------------------
    // helpers
    // ---------------------------------------------------------------------------------------------

    private boolean runFinalize(String sql, ParameterBinder binder) {
        try {
            return jdbc.update(sql, binder) > 0;
        } catch (SQLException ex) {
            throw new EventStoreException("finalize failed", ex);
        }
    }

    private static void bindPending(PreparedStatement ps, PendingEvent event) throws SQLException {
        SerializedPayload payload = event.payload();
        ps.setObject(1, event.id());
        ps.setString(2, event.eventType());
        // Dual payload lane (ADR-0025): exactly one of payload/payload_binary is non-null,
        // mirroring
        // the events_payload_exactly_one CHECK. The ?::jsonb cast tolerates a Types.OTHER NULL.
        if (payload.isText()) {
            ps.setObject(3, JsonbHandler.jsonb(payload.requireText()));
            ps.setNull(4, Types.BINARY);
        } else {
            ps.setNull(3, Types.OTHER);
            ps.setBytes(4, payload.requireBytes());
        }
        ps.setString(5, event.payloadFormat());
        ps.setString(6, event.payloadClass());
        ps.setShort(7, event.priority());
        // 1-9 follow IMMUTABLE_COLUMNS; run_at is the only bound lifecycle column.
        ps.setObject(8, JsonbHandler.jsonb(FlatMapJson.serialize(event.traceContext())));
        ps.setString(9, event.dedupKey());
        ps.setTimestamp(10, Timestamp.from(event.runAt()));
    }

    private static ClaimedEvent readClaimed(ResultSet rs) throws SQLException {
        return new ClaimedEvent(
                (UUID) rs.getObject("id"),
                rs.getString("event_type"),
                EventRows.readPayload(rs),
                rs.getString("payload_format"),
                rs.getString("payload_class"),
                rs.getShort("priority"),
                rs.getInt("attempts"),
                EventRows.instant(rs.getTimestamp("created_at")),
                EventRows.instant(rs.getTimestamp("claimed_at")),
                EventRows.traceContext(rs.getString("trace_context")),
                rs.getLong("version"),
                rs.getString("dedup_key"),
                readCoalesced(rs));
    }

    /**
     * The duplicates swept for this representative: two parallel arrays ordered by id, ids and
     * their stored carriers as JSON text; both {@code NULL} when nothing was swept.
     */
    private static List<CoalescedEvent> readCoalesced(ResultSet rs) throws SQLException {
        Array idsArray = rs.getArray("coalesced_ids");
        if (idsArray == null) {
            return List.of();
        }
        Array contextsArray = rs.getArray("coalesced_contexts");
        UUID[] ids = (UUID[]) idsArray.getArray();
        String[] contexts =
                contextsArray == null
                        ? new String[ids.length]
                        : (String[]) contextsArray.getArray();
        List<CoalescedEvent> out = new ArrayList<>(ids.length);
        for (int i = 0; i < ids.length; i++) {
            out.add(new CoalescedEvent(ids[i], EventRows.traceContext(contexts[i])));
        }
        return out;
    }

    private static String trim(String reason) {
        final int max = 10_000;
        return reason.length() <= max ? reason : reason.substring(0, max);
    }

    /**
     * Internal row type for the metrics GROUP BY query.
     */
    private record MetricsRow(
            String eventType,
            String status,
            long cnt,
            @Nullable Instant oldestPending,
            @Nullable Instant oldestClaimed) {}

    @SuppressWarnings("unused")
    private static Collection<WorkerId> unused() {
        return List.of();
    }
}
